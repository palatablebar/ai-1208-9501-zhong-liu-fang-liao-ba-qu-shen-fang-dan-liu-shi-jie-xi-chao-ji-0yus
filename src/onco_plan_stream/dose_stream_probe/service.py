from __future__ import annotations

import hashlib
import json
import random
import tempfile
import time
import tracemalloc
from decimal import Decimal
from pathlib import Path

from onco_plan_stream.beam_chunk_intake.contracts import BackpressureOverflowError, IntakeConfig
from onco_plan_stream.beam_chunk_intake.service import BeamChunkIntakeService
from onco_plan_stream.dosimetry_fsm.contracts import FsmConfig
from onco_plan_stream.dosimetry_fsm.service import DosimetryProtocolFsm
from onco_plan_stream.early_emit_arbiter.contracts import ArbiterActionKind
from onco_plan_stream.early_emit_arbiter.service import EarlyEmitArbiter
from onco_plan_stream.malformed_plan_jail.service import MalformedPlanJail
from onco_plan_stream.oar_dose_guard.service import OarDoseGuard
from onco_plan_stream.review_ledger_wal.contracts import DosimetryProtocol, OarRuleSpec
from onco_plan_stream.review_ledger_wal.service import ReviewLedgerWal
from onco_plan_stream.tag_lex_scanner.contracts import ScannerConfig
from onco_plan_stream.tag_lex_scanner.service import TagLexScanner
from onco_plan_stream.utf8_anatomy_decoder.service import Utf8AnatomyDecoder

from .contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    NormalizedEventTuple,
    SplitMode,
    SplitRunSummary,
)

ANATOMY_TARGETS: tuple[str, ...] = (
    "鼻咽GTVnx",
    "左肺上叶PTV-e\u0301",
    "食管中段CTV",
    "直肠系膜PTV1",
    "右侧腮腺旁GTVnd",
)

MODALITIES: tuple[str, ...] = ("VMAT", "IMRT", "TOMO", "PROTON")


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(round((len(ordered) - 1) * pct))
    return ordered[max(0, min(len(ordered) - 1, idx))]


class DoseStreamProbe:
    """Three-way split equivalence verifier, adversarial fuzzer, and memory/throughput benchmark."""

    def __init__(self, max_buffer_bytes: int = 65536) -> None:
        self._max_buffer_bytes = max_buffer_bytes

    def build_clinical_sample_stream(
        self, seed: int, frames: int = 4, include_faults: bool = True
    ) -> bytes:
        rng = random.Random(seed)
        parts: list[bytes] = []
        if seed % 2 == 0:
            parts.append(b"\xef\xbb\xbf")

        for idx in range(frames):
            target = ANATOMY_TARGETS[(seed + idx) % len(ANATOMY_TARGETS)]
            modality = MODALITIES[(seed + idx) % len(MODALITIES)]
            overdose = include_faults and (idx % 3 == 1)
            reirr = "true" if (idx % 4 == 3) else "false"
            cord_dose = "5,150" if overdose else ("3,100" if reirr == "true" else "4,150")
            parotid_dose = "2,550" if reirr == "false" else "1,950"
            target_dose = "6,996" if reirr == "false" else "5,600"

            rationale = (
                f'<rationale stage="dvh_check" author="physicist_{idx}">'
                f'核查靶区 {target} 计划剂量 {target_dose} cGy ☢️。'
                f'<note ref="DVH-{idx}">脊髓拟受量 {cord_dose} cGy &amp; 左腮腺 {parotid_dose} cGy</note>'
                f"</rationale>"
            )
            parts.append(rationale.encode("utf-8"))

            if include_faults and idx == 1:
                parts.append(b"<rationale stage=\"noise\">\x80\xff")
                parts.append("坏字节自愈后继续。".encode("utf-8"))
                parts.append(b"</rationale>")

            dose_call = (
                f'<dose_call id="DC-{seed}-{idx}" action="SET_TARGET_DOSE" '
                f'target="{target} \\"Plan\\"" dose_cgy="{target_dose}" fractions="33" '
                f'modality="{modality}" gantry_deg="180" reirradiation="{reirr}">'
                f'<oar_check organ="脊髓" planned_cgy="{cord_dose}" fractions="33" />'
                f'<oar_check organ="左腮腺" planned_cgy="{parotid_dose}" fractions="33" />'
                f'<beam id="ARC-{idx}" mu="235.5" angle="179" />'
                f"</dose_call>"
            )
            parts.append(dose_call.encode("utf-8"))

            if include_faults and idx == 2:
                parts.append(
                    b"<a1><a2><a3><a4><a5><a6><a7>too_deep</a7></a6></a5></a4></a3></a2></a1>"
                )
                parts.append(
                    f'<dose_call id="DC-BADQUOTE-{seed}" target="unclosed'
                    f'<dose_call id="DC-RECOVER-{seed}" action="ADD_BEAM_ARC" '
                    f'target="鼻咽GTVnx" dose_cgy="6,000" fractions="30" modality="VMAT">'
                    f'<oar_check organ="脊髓" planned_cgy="3,900" fractions="30" />'
                    f"</dose_call>".encode("utf-8")
                )

        if include_faults and seed % 3 == 0:
            parts.append(b'<dose_call id="DC-TRUNC" action="BOOST_PTV" target="\xe8\x84')
        return b"".join(parts)

    def _slice_payload(self, payload: bytes, mode: SplitMode, seed: int) -> list[bytes]:
        if mode == SplitMode.WHOLE_BUFFER:
            return [payload]
        if mode == SplitMode.SINGLE_BYTE:
            return [payload[i : i + 1] for i in range(len(payload))] or [b""]
        rng = random.Random(seed)
        chunks: list[bytes] = []
        pos = 0
        total = len(payload)
        while pos < total:
            step = rng.randint(1, 17)
            chunks.append(payload[pos : pos + step])
            pos += step
        return chunks or [b""]

    def run_isolated_split(
        self,
        payload: bytes,
        mode: SplitMode,
        seed: int = 42,
        max_buffer_bytes: int | None = None,
    ) -> SplitRunSummary:
        chunks = self._slice_payload(payload, mode, seed)
        buf_limit = max(max_buffer_bytes or self._max_buffer_bytes, len(payload) + 128)
        with tempfile.TemporaryDirectory(prefix="onco_probe_") as tmpdir:
            ledger = ReviewLedgerWal(Path(tmpdir) / "probe.sqlite3")
            try:
                proto = ledger.ensure_default_protocol()
                intake = BeamChunkIntakeService(
                    ledger,
                    IntakeConfig(
                        max_session_buffer_bytes=buf_limit,
                        global_buffer_budget_bytes=buf_limit * 2,
                    ),
                )
                decoder = Utf8AnatomyDecoder(strip_leading_bom=True)
                scanner = TagLexScanner(ScannerConfig())
                fsm = DosimetryProtocolFsm("PROBE-EQ", proto, FsmConfig())
                guard = OarDoseGuard()
                jail = MalformedPlanJail(ledger)
                arbiter = EarlyEmitArbiter(ledger, guard, jail)

                intake.open_session("PROBE-EQ", "MRN-PROBE", "PLAN-PROBE", proto.version_id)
                normalized: list[NormalizedEventTuple] = []
                utf8_diags: list[tuple[str, int, int]] = []
                approved = 0
                intercepted = 0
                quarantined = 0
                early_emitted = 0

                for idx, piece in enumerate(chunks):
                    is_last = idx == len(chunks) - 1
                    intake.ingest_chunk("PROBE-EQ", piece, eof=is_last)
                    drained = intake.drain_chunk("PROBE-EQ")
                    seg = decoder.feed(drained.data)
                    for diag in seg.diagnostics:
                        utf8_diags.append((diag.fault_code.value, diag.byte_offset, diag.char_offset))
                    tokens = scanner.feed_segment(seg)
                    fsm_events = fsm.feed_tokens(tokens)
                    if drained.eof:
                        end_seg = decoder.flush()
                        for diag in end_seg.diagnostics:
                            utf8_diags.append((diag.fault_code.value, diag.byte_offset, diag.char_offset))
                        tokens = scanner.feed_segment(end_seg) + scanner.flush()
                        fsm_events.extend(fsm.feed_tokens(tokens))
                        fsm_events.extend(fsm.flush())

                    batch = arbiter.process_events("PROBE-EQ", fsm_events)
                    approved += batch.approved_count
                    intercepted += batch.intercepted_count
                    quarantined += batch.quarantined_count
                    early_emitted += batch.early_emitted_count
                    for receipt in batch.receipts:
                        verdict = str(receipt.payload.get("verdict", receipt.payload.get("category", "")))
                        normalized.append(
                            NormalizedEventTuple(
                                action=receipt.action.value,
                                frame_id=receipt.frame_id,
                                call_id=receipt.call_id,
                                start_byte=receipt.start_byte,
                                end_byte=receipt.end_byte,
                                start_char=receipt.start_char,
                                end_char=receipt.end_char,
                                summary=receipt.summary,
                                verdict=verdict,
                            )
                        )

                stats = intake.get_stats("PROBE-EQ")
                canonical = json.dumps(
                    {
                        "events": [item.to_dict() for item in normalized],
                        "utf8_diags": utf8_diags,
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                )
                digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                return SplitRunSummary(
                    mode=mode,
                    chunk_count=len(chunks),
                    byte_len=len(payload),
                    events=tuple(normalized),
                    utf8_diagnostic_offsets=tuple(utf8_diags),
                    approved_count=approved,
                    intercepted_count=intercepted,
                    quarantined_count=quarantined,
                    early_emitted_count=early_emitted,
                    peak_buffered_bytes=stats.peak_buffered_bytes,
                    digest=digest,
                )
            finally:
                ledger.close()

    def verify_three_way_equivalence(self, payload: bytes, seed: int = 42) -> EquivalenceReport:
        r_single = self.run_isolated_split(payload, SplitMode.SINGLE_BYTE, seed=seed)
        r_random = self.run_isolated_split(payload, SplitMode.RANDOM_CHUNKS, seed=seed)
        r_whole = self.run_isolated_split(payload, SplitMode.WHOLE_BUFFER, seed=seed)

        mismatch = ""
        if r_single.digest != r_whole.digest:
            mismatch = f"SINGLE_BYTE({r_single.digest[:10]}) != WHOLE_BUFFER({r_whole.digest[:10]})"
        elif r_random.digest != r_whole.digest:
            mismatch = f"RANDOM_CHUNKS({r_random.digest[:10]}) != WHOLE_BUFFER({r_whole.digest[:10]})"

        return EquivalenceReport(
            ok=not mismatch,
            seed=seed,
            payload_bytes=len(payload),
            single_byte=r_single,
            random_chunks=r_random,
            whole_buffer=r_whole,
            mismatch_detail=mismatch,
        )

    def run_benchmark(
        self,
        items: int = 600,
        chunk_size: int = 13,
        data_dir: str | Path | None = None,
    ) -> BenchmarkReport:
        count = max(10, items)
        csize = max(1, chunk_size)
        frame_latencies_ms: list[float] = []
        total_bytes = 0
        approved = 0
        intercepted = 0
        early_emitted = 0
        peak_buf = 0

        with tempfile.TemporaryDirectory(prefix="onco_bench_") as tmpdir:
            db_root = Path(data_dir) if data_dir else Path(tmpdir)
            db_root.mkdir(parents=True, exist_ok=True)
            db_file = db_root / f"bench_{int(time.time() * 1000)}.sqlite3"
            ledger = ReviewLedgerWal(db_file)
            tracemalloc.start()
            t0 = time.perf_counter()
            try:
                proto = ledger.ensure_default_protocol()
                intake = BeamChunkIntakeService(
                    ledger,
                    IntakeConfig(
                        max_session_buffer_bytes=self._max_buffer_bytes,
                        global_buffer_budget_bytes=self._max_buffer_bytes * 8,
                    ),
                )
                guard = OarDoseGuard()
                jail = MalformedPlanJail(ledger)
                arbiter = EarlyEmitArbiter(ledger, guard, jail)

                session_id = "BENCH-S01"
                intake.open_session(session_id, "MRN-BENCH", "PLAN-BENCH", proto.version_id)
                decoder = Utf8AnatomyDecoder()
                scanner = TagLexScanner()
                fsm = DosimetryProtocolFsm(session_id, proto)

                for idx in range(count):
                    t_item = time.perf_counter()
                    overdose = (idx % 5 == 0)
                    cord_dose = "4,900" if overdose else "4,100"
                    raw = (
                        f'<rationale stage="bench">核查靶区 鼻咽GTVnx #{idx}。</rationale>'
                        f'<dose_call id="BDC-{idx}" action="SET_TARGET_DOSE" target="鼻咽GTVnx" '
                        f'dose_cgy="6,600" fractions="30" modality="VMAT">'
                        f'<oar_check organ="脊髓" planned_cgy="{cord_dose}" fractions="30" />'
                        f"</dose_call>"
                    ).encode("utf-8")
                    total_bytes += len(raw)
                    for pos in range(0, len(raw), csize):
                        piece = raw[pos : pos + csize]
                        intake.ingest_chunk(session_id, piece, eof=False)
                        drained = intake.drain_chunk(session_id)
                        seg = decoder.feed(drained.data)
                        tokens = scanner.feed_segment(seg)
                        events = fsm.feed_tokens(tokens)
                        if events:
                            batch = arbiter.process_events(session_id, events)
                            approved += batch.approved_count
                            intercepted += batch.intercepted_count
                            early_emitted += batch.early_emitted_count
                    frame_latencies_ms.append((time.perf_counter() - t_item) * 1000.0)

                stats = intake.get_stats(session_id)
                peak_buf = stats.peak_buffered_bytes
            finally:
                wall = max(1e-6, time.perf_counter() - t0)
                _, peak_bytes = tracemalloc.get_traced_memory()
                tracemalloc.stop()
                ledger.close()
                if data_dir is not None and db_file.exists():
                    for suffix in ("", "-wal", "-shm"):
                        cand = Path(f"{db_file}{suffix}")
                        if cand.exists():
                            cand.unlink(missing_ok=True)

        return BenchmarkReport(
            ok=approved > 0 and intercepted > 0 and peak_buf <= self._max_buffer_bytes,
            items=count,
            total_bytes=total_bytes,
            chunk_size=csize,
            wall_seconds=wall,
            frames_per_sec=count / wall,
            mb_per_sec=(total_bytes / (1024.0 * 1024.0)) / wall,
            p50_ms=_percentile(frame_latencies_ms, 0.50),
            p95_ms=_percentile(frame_latencies_ms, 0.95),
            peak_memory_kib=peak_bytes / 1024.0,
            peak_session_buffer_bytes=peak_buf,
            approved_count=approved,
            intercepted_count=intercepted,
            early_emitted_count=early_emitted,
        )

    def _check_backpressure_invariant(self) -> bool:
        with tempfile.TemporaryDirectory(prefix="onco_bp_") as tmpdir:
            ledger = ReviewLedgerWal(Path(tmpdir) / "bp.sqlite3")
            try:
                proto = ledger.ensure_default_protocol()
                intake = BeamChunkIntakeService(
                    ledger,
                    IntakeConfig(max_session_buffer_bytes=128, global_buffer_budget_bytes=512),
                )
                intake.open_session("BP-1", "MRN-BP", "PLAN-BP", proto.version_id)
                try:
                    intake.ingest_chunk("BP-1", b"x" * 200)
                    return False
                except BackpressureOverflowError:
                    return True
            finally:
                ledger.close()

    def _check_rollback_freeze_invariant(self) -> bool:
        with tempfile.TemporaryDirectory(prefix="onco_rb_") as tmpdir:
            ledger = ReviewLedgerWal(Path(tmpdir) / "rb.sqlite3")
            try:
                v1 = ledger.ensure_default_protocol()
                v2 = DosimetryProtocol(
                    version_id="RTOG-2026.2-STRICT",
                    description="Stricter spinal cord ceiling",
                    allowed_actions=v1.allowed_actions,
                    allowed_modalities=v1.allowed_modalities,
                    max_target_dose_cgy=Decimal("7400"),
                    max_single_fraction_cgy=Decimal("1000"),
                    min_fractions=1,
                    max_fractions=40,
                    oar_rules=(
                        OarRuleSpec(
                            rule_id="OAR-STRICT-CORD",
                            organ_key="spinal_cord",
                            aliases=("脊髓", "spinal_cord"),
                            region="cns",
                            max_point_cgy=Decimal("4000"),
                            max_eqd2_cgy=Decimal("4000"),
                            alpha_beta_gy=Decimal("2.0"),
                            priority=120,
                        ),
                    ),
                )
                ledger.create_session("RB-S1", "MRN-RB", "PLAN-RB", v1.version_id)
                _, frozen = ledger.publish_protocol(v2, activate=True, reason="fuzz_upgrade")
                if "RB-S1" not in frozen:
                    return False
                guard = OarDoseGuard()
                jail = MalformedPlanJail(ledger)
                arbiter = EarlyEmitArbiter(ledger, guard, jail)
                fsm = DosimetryProtocolFsm("RB-S1", v1)
                dec = Utf8AnatomyDecoder()
                lex = TagLexScanner()
                raw = b'<dose_call id="STALE-1" action="SET_TARGET_DOSE" target="PTV" dose_cgy="6000" fractions="30" modality="VMAT"/>'
                events = fsm.feed_tokens(lex.feed_segment(dec.feed(raw)))
                batch = arbiter.process_events("RB-S1", events)
                return (
                    batch.approved_count == 0
                    and len(batch.receipts) == 1
                    and batch.receipts[0].action == ArbiterActionKind.DOSE_PLAN_REJECTED
                )
            finally:
                ledger.close()

    def run_fuzz_suite(self, seed: int = 42, iterations: int = 40) -> FuzzReport:
        iters = max(1, iterations)
        eq_passed = 0
        eq_failed = 0
        total_approved = 0
        total_intercepted = 0
        total_quarantined = 0
        total_utf8_repairs = 0
        failures: list[str] = []

        for offset in range(iters):
            case_seed = seed + offset
            payload = self.build_clinical_sample_stream(
                seed=case_seed, frames=3 + (offset % 2), include_faults=True
            )
            eq = self.verify_three_way_equivalence(payload, seed=case_seed)
            if eq.ok:
                eq_passed += 1
            else:
                eq_failed += 1
                if len(failures) < 5:
                    failures.append(f"seed={case_seed}: {eq.mismatch_detail}")
            total_approved += eq.whole_buffer.approved_count
            total_intercepted += eq.whole_buffer.intercepted_count
            total_quarantined += eq.whole_buffer.quarantined_count
            total_utf8_repairs += len(eq.whole_buffer.utf8_diagnostic_offsets)

        bp_ok = self._check_backpressure_invariant()
        rb_ok = self._check_rollback_freeze_invariant()
        invariants = {
            "three_way_split_equivalence": eq_failed == 0,
            "overdose_early_interception_active": total_intercepted > 0,
            "malformed_frame_quarantine_active": total_quarantined > 0,
            "utf8_self_healing_active": total_utf8_repairs > 0,
            "bounded_buffer_backpressure": bp_ok,
            "stale_protocol_rollback_freeze": rb_ok,
        }
        return FuzzReport(
            ok=all(invariants.values()),
            seed=seed,
            iterations=iters,
            equivalence_passed=eq_passed,
            equivalence_failed=eq_failed,
            total_approved=total_approved,
            total_overdose_intercepts=total_intercepted,
            total_quarantined=total_quarantined,
            total_utf8_repairs=total_utf8_repairs,
            invariant_checks=invariants,
            sample_failures=tuple(failures),
        )
