from __future__ import annotations

import json
import threading
import uuid
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from onco_plan_stream.beam_chunk_intake.contracts import IntakeConfig
from onco_plan_stream.beam_chunk_intake.service import BeamChunkIntakeService
from onco_plan_stream.dose_stream_probe.service import DoseStreamProbe
from onco_plan_stream.dosimetry_fsm.contracts import FsmConfig
from onco_plan_stream.dosimetry_fsm.service import DosimetryProtocolFsm
from onco_plan_stream.early_emit_arbiter.service import EarlyEmitArbiter
from onco_plan_stream.malformed_plan_jail.service import MalformedPlanJail
from onco_plan_stream.oar_dose_guard.service import OarDoseGuard
from onco_plan_stream.review_ledger_wal.contracts import (
    DosimetryProtocol,
    OarRuleSpec,
    SessionStatus,
)
from onco_plan_stream.review_ledger_wal.service import ReviewLedgerWal
from onco_plan_stream.tag_lex_scanner.contracts import ScannerConfig
from onco_plan_stream.tag_lex_scanner.service import TagLexScanner
from onco_plan_stream.utf8_anatomy_decoder.service import Utf8AnatomyDecoder


@dataclass
class _SessionPipeline:
    decoder: Utf8AnatomyDecoder
    scanner: TagLexScanner
    fsm: DosimetryProtocolFsm
    protocol_version: str


class OncoPlanReviewCoordinator:
    """End-to-end coordinator wiring WAL storage, chunk intake, streaming parser, OAR guard, and jail."""

    def __init__(
        self,
        data_dir: str | Path,
        config_path: str | Path | None = None,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        cfg = self._load_service_config(config_path)

        self._ledger = ReviewLedgerWal(self._data_dir / "onco_review_ledger.sqlite3")
        self._ledger.ensure_default_protocol(config_path=config_path)
        self._intake = BeamChunkIntakeService(
            self._ledger,
            IntakeConfig(
                max_session_buffer_bytes=int(cfg.get("max_session_buffer_bytes", 65536)),
                global_buffer_budget_bytes=int(cfg.get("global_buffer_budget_bytes", 2_097_152)),
            ),
        )
        self._guard = OarDoseGuard()
        self._jail = MalformedPlanJail(
            self._ledger,
            ring_capacity=int(cfg.get("quarantine_ring_capacity", 512)),
        )
        self._arbiter = EarlyEmitArbiter(self._ledger, self._guard, self._jail)
        self._probe = DoseStreamProbe(
            max_buffer_bytes=int(cfg.get("max_session_buffer_bytes", 65536))
        )
        self._fsm_cfg = FsmConfig(max_nesting_depth=int(cfg.get("max_nesting_depth", 6)))
        self._scanner_cfg = ScannerConfig(max_token_chars=int(cfg.get("max_token_chars", 8192)))

        self._lock = threading.RLock()
        self._pipelines: dict[str, _SessionPipeline] = {}

    @staticmethod
    def _load_service_config(config_path: str | Path | None) -> dict[str, Any]:
        candidate = Path(config_path) if config_path else Path(__file__).resolve().parents[2] / "config" / "defaults.json"
        if candidate.is_file():
            raw = json.loads(candidate.read_text(encoding="utf-8"))
            svc = raw.get("service")
            if isinstance(svc, dict):
                return svc
        return {}

    @property
    def ledger(self) -> ReviewLedgerWal:
        return self._ledger

    @property
    def probe(self) -> DoseStreamProbe:
        return self._probe

    def health(self) -> dict[str, Any]:
        meta = self._ledger.get_meta_state()
        return {
            "ok": True,
            "service": "onco_plan_stream",
            "active_protocol_version": meta["active_protocol_version"],
            "global_lock_rev": meta["global_lock_rev"],
            "version_epoch": meta["version_epoch"],
            "db_wal_mode": meta["wal_mode"],
            "global_buffered_bytes": self._intake.global_buffered_bytes,
            "active_pipelines": len(self._pipelines),
        }

    def list_protocols(self) -> dict[str, Any]:
        meta = self._ledger.get_meta_state()
        protocols = [proto.to_dict() for proto in self._ledger.list_protocols()]
        return {
            "ok": True,
            "active_protocol_version": meta["active_protocol_version"],
            "global_lock_rev": meta["global_lock_rev"],
            "version_epoch": meta["version_epoch"],
            "protocols": protocols,
        }

    def publish_or_switch_protocol(self, payload: dict[str, Any]) -> dict[str, Any]:
        expected_rev = payload.get("expected_lock_rev")
        expected_int = int(expected_rev) if expected_rev is not None else None
        reason = str(payload.get("reason", "api_protocol_update"))

        with self._lock:
            if "rollback_to" in payload and payload["rollback_to"]:
                target = str(payload["rollback_to"])
                proto, frozen_ids = self._ledger.switch_or_rollback_protocol(
                    target_version=target,
                    expected_lock_rev=expected_int,
                    reason=reason,
                )
            else:
                proto_spec = DosimetryProtocol.from_dict(payload)
                activate = bool(payload.get("activate", True))
                proto, frozen_ids = self._ledger.publish_protocol(
                    proto_spec,
                    activate=activate,
                    expected_lock_rev=expected_int,
                    reason=reason,
                )

            frozen_receipts = self._propagate_freeze(proto.version_id, frozen_ids, reason)
            return {
                "ok": True,
                "protocol": proto.to_dict(),
                "frozen_session_ids": frozen_ids,
                "frozen_half_frame_receipts": [r.to_dict() for r in frozen_receipts],
            }

    def _extract_uncommitted_half_frames(
        self, pipe: _SessionPipeline, reason: str
    ) -> tuple[list[Any], int, int]:
        byte_off = pipe.decoder.byte_offset
        char_off = pipe.decoder.char_offset
        events = list(pipe.fsm.freeze_uncommitted(reason))
        if not events:
            trailing_seg = pipe.decoder.flush()
            trailing_tokens = pipe.scanner.feed_segment(trailing_seg) + pipe.scanner.flush()
            if trailing_tokens:
                events.extend(pipe.fsm.feed_tokens(trailing_tokens))
                events.extend(pipe.fsm.freeze_uncommitted(reason))
        return events, byte_off, char_off

    def _propagate_freeze(
        self, active_version: str, frozen_ids: list[str], reason: str
    ) -> list[Any]:
        intake_frozen = {
            sid: (raw, byte_off)
            for sid, raw, byte_off in self._intake.freeze_stale_sessions(active_version, reason)
        }
        all_receipts: list[Any] = []
        for sid in sorted(set(frozen_ids) | set(intake_frozen.keys())):
            raw_leftover, byte_off = intake_frozen.get(sid, (b"", 0))
            pipe = self._pipelines.pop(sid, None)
            fsm_events = []
            char_off = 0
            proto_ver = active_version
            if pipe is not None:
                proto_ver = pipe.protocol_version
                fsm_events, pipe_byte, char_off = self._extract_uncommitted_half_frames(pipe, reason)
                byte_off = max(byte_off, pipe_byte)
            receipts = self._arbiter.freeze_stale_session_frames(
                session_id=sid,
                protocol_version=proto_ver,
                raw_leftover=raw_leftover,
                fsm_events=fsm_events,
                byte_offset=byte_off,
                char_offset=char_off,
                reason=reason,
            )
            all_receipts.extend(receipts)
        return all_receipts

    def open_session(
        self,
        patient_mrn: str,
        plan_uid: str,
        protocol_version: str | None = None,
        session_id: str | None = None,
        max_buffer_bytes: int | None = None,
    ) -> dict[str, Any]:
        sid = session_id or f"SES-{uuid.uuid4().hex[:10]}"
        with self._lock:
            stats = self._intake.open_session(
                session_id=sid,
                patient_mrn=patient_mrn,
                plan_uid=plan_uid,
                protocol_version=protocol_version,
                max_buffer_bytes=max_buffer_bytes,
            )
            proto = self._ledger.get_protocol(stats.bound_protocol_version)
            self._pipelines[sid] = _SessionPipeline(
                decoder=Utf8AnatomyDecoder(strip_leading_bom=True),
                scanner=TagLexScanner(self._scanner_cfg),
                fsm=DosimetryProtocolFsm(sid, proto, self._fsm_cfg),
                protocol_version=proto.version_id,
            )
            session_rec = self._ledger.get_session(sid)
            return {
                "ok": True,
                "session": session_rec.to_dict(),
                "buffer": stats.to_dict(),
            }

    def feed_chunk(
        self,
        session_id: str,
        chunk: bytes,
        eof: bool = False,
        idempotency_prefix: str = "",
        expected_lock_rev: int | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._intake.ingest_chunk(session_id, chunk, eof=eof)
            drained = self._intake.drain_chunk(session_id)
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                proto = self._ledger.get_protocol(drained.bound_protocol_version)
                pipe = _SessionPipeline(
                    decoder=Utf8AnatomyDecoder(strip_leading_bom=True),
                    scanner=TagLexScanner(self._scanner_cfg),
                    fsm=DosimetryProtocolFsm(session_id, proto, self._fsm_cfg),
                    protocol_version=proto.version_id,
                )
                self._pipelines[session_id] = pipe

            seg = pipe.decoder.feed(drained.data)
            utf8_diags = list(seg.diagnostics)
            tokens = pipe.scanner.feed_segment(seg)
            fsm_events = pipe.fsm.feed_tokens(tokens)

            if drained.eof:
                end_seg = pipe.decoder.flush()
                utf8_diags.extend(end_seg.diagnostics)
                end_tokens = pipe.scanner.feed_segment(end_seg) + pipe.scanner.flush()
                fsm_events.extend(pipe.fsm.feed_tokens(end_tokens))
                fsm_events.extend(pipe.fsm.flush())

            for diag in utf8_diags:
                self._jail.jail_utf8_fault(
                    session_id=session_id,
                    protocol_version=pipe.protocol_version,
                    fault_code=diag.fault_code.value,
                    detail=diag.detail,
                    raw_hex=diag.raw_hex,
                    byte_offset=diag.byte_offset,
                    char_offset=diag.char_offset,
                )

            batch = self._arbiter.process_events(
                session_id=session_id,
                events=fsm_events,
                idempotency_prefix=idempotency_prefix,
                expected_lock_rev=expected_lock_rev,
            )

            if drained.eof:
                self._ledger.close_session(
                    session_id=session_id,
                    byte_watermark=pipe.decoder.byte_offset,
                    char_watermark=pipe.decoder.char_offset,
                )
                self._pipelines.pop(session_id, None)

            session_rec = self._ledger.get_session(session_id)
            return {
                "ok": True,
                "session": session_rec.to_dict(),
                "utf8_diagnostics": [d.to_dict() for d in utf8_diags],
                "arbiter": batch.to_dict(),
            }

    def cancel_session(self, session_id: str, reason: str = "physicist_cancelled") -> dict[str, Any]:
        with self._lock:
            leftover, byte_off = self._intake.freeze_single_session(session_id, reason)
            cancelled = self._ledger.cancel_session(session_id, reason)
            pipe = self._pipelines.pop(session_id, None)
            if pipe is not None:
                fsm_events, pipe_byte, char_off = self._extract_uncommitted_half_frames(pipe, reason)
                byte_off = max(byte_off, pipe_byte)
            else:
                fsm_events = []
                char_off = cancelled.char_watermark
            receipts = self._arbiter.freeze_stale_session_frames(
                session_id=session_id,
                protocol_version=cancelled.bound_protocol_version,
                raw_leftover=leftover,
                fsm_events=fsm_events,
                byte_offset=max(byte_off, cancelled.byte_watermark),
                char_offset=char_off,
                reason=reason,
            )
            return {
                "ok": True,
                "session": cancelled.to_dict(),
                "frozen_receipts": [r.to_dict() for r in receipts],
            }

    def get_session_overview(self, session_id: str) -> dict[str, Any]:
        session_rec = self._ledger.get_session(session_id)
        committed = [ev.to_dict() for ev in self._ledger.list_committed_events(session_id=session_id)]
        quarantined = [q.to_dict() for q in self._ledger.list_quarantine(session_id=session_id)]
        return {
            "ok": True,
            "session": session_rec.to_dict(),
            "committed_events": committed,
            "quarantine_entries": quarantined,
        }

    def list_quarantine(self, session_id: str | None = None, limit: int = 100) -> dict[str, Any]:
        items = [q.to_dict() for q in self._ledger.list_quarantine(session_id=session_id, limit=limit)]
        return {
            "ok": True,
            "count": len(items),
            "entries": items,
        }

    def run_demo(self) -> dict[str, Any]:
        demo_sid = f"DEMO-NPC-{uuid.uuid4().hex[:6]}"
        stale_sid = f"DEMO-STALE-{uuid.uuid4().hex[:6]}"
        self.open_session("MRN-2026-8801", "PLAN-NPC-VMAT-01", session_id=demo_sid)
        self.open_session("MRN-2026-8802", "PLAN-THORAX-02", session_id=stale_sid)

        stream_payload = (
            b"\xef\xbb\xbf"
            + (
                '<rationale stage="oar_review" author="physicist_chen">'
                "鼻咽GTVnx 计划复核：左腮腺平均受量 2550 cGy 达标，重点核验颈段脊髓热点。"
                '<note ref="DVH-A">首次迭代 33 分次</note>'
                "</rationale>"
                '<dose_call id="DC-SAFE-01" action="SET_TARGET_DOSE" target="鼻咽GTVnx" '
                'dose_cgy="6,996" fractions="33" modality="VMAT" gantry_deg="180">'
                '<oar_check organ="脊髓" planned_cgy="4,150" fractions="33" />'
                '<oar_check organ="左腮腺" planned_cgy="2,550" fractions="33" />'
                '<beam id="ARC-1" mu="248.5" angle="181" />'
                "</dose_call>"
                '<dose_call id="DC-OVER-02" action="BOOST_PTV" target="鼻咽GTVnx" '
                'dose_cgy="7,400" fractions="33" modality="VMAT">'
                '<oar_check organ="脊髓" planned_cgy="5,180" fractions="33" />'
                "</dose_call>"
                '<dose_call id="DC-CORRUPT" target="broken'
                '<dose_call id="DC-RECOVER-03" action="ADD_BEAM_ARC" target="鼻咽GTVnx" '
                'dose_cgy="6,600" fractions="33" modality="IMRT">'
                '<oar_check organ="脊髓" planned_cgy="4,280" fractions="33" />'
                "</dose_call>"
            ).encode("utf-8")
        )

        all_receipts: list[dict[str, Any]] = []
        step = 11
        for pos in range(0, len(stream_payload), step):
            is_last = pos + step >= len(stream_payload)
            res = self.feed_chunk(demo_sid, stream_payload[pos : pos + step], eof=is_last)
            all_receipts.extend(res["arbiter"]["receipts"])

        self.feed_chunk(stale_sid, b'<dose_call id="HALF-PENDING" action="SET_TARGET_DOSE" target="lung"', eof=False)
        active_proto = self._ledger.get_active_protocol()
        stricter_ver = f"RTOG-2026.2-{uuid.uuid4().hex[:4]}"
        upgrade_payload = active_proto.to_dict()
        upgrade_payload["version_id"] = stricter_ver
        upgrade_payload["description"] = "Tightened spinal cord safety ceiling"
        updated_rules = [
            rule.to_dict()
            for rule in active_proto.oar_rules
            if rule.organ_key != "spinal_cord"
        ]
        updated_rules.append(
            OarRuleSpec(
                rule_id="OAR-CN-SPINAL-V2",
                organ_key="spinal_cord",
                aliases=("脊髓", "颈段脊髓", "胸段脊髓", "spinal_cord", "cord"),
                region="cns",
                max_point_cgy=Decimal("4200"),
                max_eqd2_cgy=Decimal("4200"),
                alpha_beta_gy=Decimal("2.0"),
                priority=120,
            ).to_dict()
        )
        upgrade_payload["oar_rules"] = updated_rules
        upgrade_payload["reason"] = "demo_protocol_upgrade"
        switch_result = self.publish_or_switch_protocol(upgrade_payload)

        overview = self.get_session_overview(demo_sid)
        stale_overview = self.get_session_overview(stale_sid)
        eq_report = self._probe.verify_three_way_equivalence(stream_payload, seed=9501)

        return {
            "ok": bool(eq_report.ok and stale_overview["session"]["status"] == SessionStatus.FROZEN.value),
            "demo_session_id": demo_sid,
            "stale_session_id": stale_sid,
            "approved_dose_calls": sum(1 for r in all_receipts if r["action"] == "DOSE_PLAN_APPROVED"),
            "overdose_early_intercepts": sum(
                1 for r in all_receipts if r["action"] == "OVERDOSE_EARLY_INTERCEPTED"
            ),
            "early_emitted_rationale_slices": sum(
                1 for r in all_receipts if r["action"] == "EARLY_EMIT_RATIONALE"
            ),
            "quarantined_anomalies": len(overview["quarantine_entries"]),
            "stale_session_frozen": stale_overview["session"]["status"] == SessionStatus.FROZEN.value,
            "frozen_session_ids": switch_result["frozen_session_ids"],
            "three_way_equivalence_ok": eq_report.ok,
            "three_way_digest": eq_report.whole_buffer.digest,
            "active_protocol_version": switch_result["protocol"]["version_id"],
        }

    def close(self) -> None:
        self._ledger.close()
