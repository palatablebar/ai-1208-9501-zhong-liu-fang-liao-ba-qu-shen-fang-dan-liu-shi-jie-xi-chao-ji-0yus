from __future__ import annotations

import threading
from collections import deque

from onco_plan_stream.dosimetry_fsm.contracts import (
    FsmAnomaly,
    FsmAnomalyCode,
    PendingDoseCallFrame,
)
from onco_plan_stream.oar_dose_guard.contracts import DoseGuardResult, GuardVerdictKind
from onco_plan_stream.review_ledger_wal.service import ReviewLedgerWal

from .contracts import QuarantineCategory, QuarantineItem, ResyncScanResult

RESYNC_MARKERS: tuple[tuple[bytes, str], ...] = (
    (b"<rationale", "rationale"),
    (b"<dose_call", "dose_call"),
)

ANOMALY_CATEGORY_MAP: dict[FsmAnomalyCode, QuarantineCategory] = {
    FsmAnomalyCode.EXCESSIVE_NESTING_DEPTH: QuarantineCategory.EXCESSIVE_NESTING,
    FsmAnomalyCode.ILLEGAL_NESTED_DOSE_CALL: QuarantineCategory.MALFORMED_SYNTAX,
    FsmAnomalyCode.MISMATCHED_CLOSE_TAG: QuarantineCategory.MALFORMED_SYNTAX,
    FsmAnomalyCode.UNEXPECTED_TAG: QuarantineCategory.MALFORMED_SYNTAX,
    FsmAnomalyCode.LEXER_FAULT: QuarantineCategory.MALFORMED_SYNTAX,
    FsmAnomalyCode.TRUNCATED_EOF_FRAME: QuarantineCategory.TRUNCATED_EOF,
    FsmAnomalyCode.FROZEN_STALE_HALF_FRAME: QuarantineCategory.STALE_VERSION_FROZEN,
}


class MalformedPlanJail:
    """Quarantines malformed frames, overdose intercepts, and frozen half-frames with resync recovery."""

    def __init__(self, ledger: ReviewLedgerWal, ring_capacity: int = 512) -> None:
        self._ledger = ledger
        self._ring: deque[QuarantineItem] = deque(maxlen=max(16, ring_capacity))
        self._lock = threading.RLock()
        self._category_counts: dict[str, int] = {}

    def _store(
        self,
        session_id: str,
        protocol_version: str,
        category: QuarantineCategory,
        reason_code: str,
        detail: str,
        raw_excerpt: str,
        byte_offset: int,
        char_offset: int,
        resync_hint: str,
    ) -> QuarantineItem:
        rec = self._ledger.record_quarantine(
            session_id=session_id,
            protocol_version=protocol_version,
            reason_code=reason_code,
            detail=detail,
            raw_excerpt=raw_excerpt,
            byte_offset=byte_offset,
            char_offset=char_offset,
        )
        item = QuarantineItem(
            entry_id=rec.entry_id,
            session_id=rec.session_id,
            protocol_version=rec.protocol_version,
            category=category,
            reason_code=rec.reason_code,
            detail=rec.detail,
            raw_excerpt=rec.raw_excerpt,
            byte_offset=rec.byte_offset,
            char_offset=rec.char_offset,
            resync_hint=resync_hint,
            created_at=rec.created_at,
        )
        with self._lock:
            self._ring.append(item)
            key = category.value
            self._category_counts[key] = self._category_counts.get(key, 0) + 1
        return item

    def jail_fsm_anomaly(
        self,
        session_id: str,
        protocol_version: str,
        anomaly: FsmAnomaly,
    ) -> QuarantineItem:
        category = ANOMALY_CATEGORY_MAP.get(anomaly.code, QuarantineCategory.MALFORMED_SYNTAX)
        hint = (
            "await_next_top_level_frame"
            if anomaly.code != FsmAnomalyCode.TRUNCATED_EOF_FRAME
            else "eof_discarded_cleanly"
        )
        return self._store(
            session_id=session_id,
            protocol_version=protocol_version,
            category=category,
            reason_code=anomaly.code.value,
            detail=anomaly.detail,
            raw_excerpt=anomaly.raw_excerpt,
            byte_offset=anomaly.byte_offset,
            char_offset=anomaly.char_offset,
            resync_hint=hint,
        )

    def jail_guard_rejection(
        self,
        session_id: str,
        frame: PendingDoseCallFrame,
        result: DoseGuardResult,
    ) -> QuarantineItem:
        if result.verdict == GuardVerdictKind.INTERCEPTED_OVERDOSE:
            category = QuarantineCategory.OVERDOSE_INTERCEPT
        elif result.verdict == GuardVerdictKind.REJECTED_STALE_VERSION:
            category = QuarantineCategory.STALE_VERSION_FROZEN
        else:
            category = QuarantineCategory.POLICY_REJECTED

        detail = " | ".join(result.violations) or result.verdict.value
        excerpt = (
            f"<dose_call id={frame.call_id!r} action={frame.action!r} "
            f"target={frame.target!r} dose_cgy={frame.dose_cgy_raw!r} fx={frame.fractions_raw!r}>"
        )
        return self._store(
            session_id=session_id,
            protocol_version=frame.protocol_version,
            category=category,
            reason_code=result.verdict.value,
            detail=detail,
            raw_excerpt=excerpt,
            byte_offset=frame.start_byte,
            char_offset=frame.start_char,
            resync_hint="stream_intact_ready_for_next_frame",
        )

    def jail_frozen_half_frame(
        self,
        session_id: str,
        protocol_version: str,
        raw_excerpt: str,
        byte_offset: int,
        char_offset: int,
        reason: str,
    ) -> QuarantineItem:
        return self._store(
            session_id=session_id,
            protocol_version=protocol_version,
            category=QuarantineCategory.STALE_VERSION_FROZEN,
            reason_code="FROZEN_UNCOMMITTED_HALF_FRAME",
            detail=reason,
            raw_excerpt=raw_excerpt or "<empty_uncommitted_buffer>",
            byte_offset=byte_offset,
            char_offset=char_offset,
            resync_hint="reopen_session_under_active_protocol",
        )

    def jail_utf8_fault(
        self,
        session_id: str,
        protocol_version: str,
        fault_code: str,
        detail: str,
        raw_hex: str,
        byte_offset: int,
        char_offset: int,
    ) -> QuarantineItem:
        return self._store(
            session_id=session_id,
            protocol_version=protocol_version,
            category=QuarantineCategory.UTF8_CORRUPTION,
            reason_code=fault_code,
            detail=detail,
            raw_excerpt=f"hex:{raw_hex}",
            byte_offset=byte_offset,
            char_offset=char_offset,
            resync_hint="replaced_with_fffd_and_continued",
        )

    def scan_resync_marker(
        self, raw_buffer: bytes | bytearray, start_pos: int = 0
    ) -> ResyncScanResult:
        buf = bytes(raw_buffer)
        search_start = max(0, min(start_pos, len(buf)))
        best_pos: int | None = None
        best_tag = ""
        for marker, tag_name in RESYNC_MARKERS:
            pos = buf.find(marker, search_start)
            if pos != -1 and (best_pos is None or pos < best_pos):
                after = pos + len(marker)
                if after == len(buf) or buf[after : after + 1] in (b" ", b"\t", b"\n", b"\r", b">", b"/"):
                    best_pos = pos
                    best_tag = tag_name
        if best_pos is None:
            return ResyncScanResult(
                found_marker=False,
                marker_tag="",
                next_offset=len(buf),
                discarded_bytes=len(buf) - search_start,
            )
        return ResyncScanResult(
            found_marker=True,
            marker_tag=best_tag,
            next_offset=best_pos,
            discarded_bytes=best_pos - search_start,
        )

    def recent_items(
        self, session_id: str | None = None, limit: int = 100
    ) -> list[QuarantineItem]:
        with self._lock:
            items = list(self._ring)
        if session_id is not None:
            items = [item for item in items if item.session_id == session_id]
        return items[-limit:]

    def count_by_category(self, session_id: str | None = None) -> dict[str, int]:
        if session_id is None:
            with self._lock:
                return dict(self._category_counts)
        counts: dict[str, int] = {}
        for item in self.recent_items(session_id=session_id, limit=10000):
            key = item.category.value
            counts[key] = counts.get(key, 0) + 1
        return counts
