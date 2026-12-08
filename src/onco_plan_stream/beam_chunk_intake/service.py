from __future__ import annotations

import threading
from dataclasses import dataclass

from onco_plan_stream.review_ledger_wal.contracts import (
    ReviewSessionRecord,
    SessionNotFoundError,
    SessionStatus,
)
from onco_plan_stream.review_ledger_wal.service import ReviewLedgerWal

from .contracts import (
    BackpressureOverflowError,
    DrainedChunk,
    GlobalBudgetExceededError,
    IntakeConfig,
    SessionBufferStats,
    SessionFrozenError,
)


class BoundedRingByteWindow:
    """Bounded bytearray window with lazy head compaction to avoid O(N^2) concatenation."""

    def __init__(self, max_bytes: int, compact_ratio: float = 0.5) -> None:
        if max_bytes < 16:
            raise ValueError("max_bytes must be >= 16")
        self._max_bytes = max_bytes
        self._compact_threshold = max(16, int(max_bytes * compact_ratio))
        self._buf = bytearray()
        self._head = 0
        self._peak_live = 0
        self._compactions = 0

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    @property
    def live_bytes(self) -> int:
        return len(self._buf) - self._head

    @property
    def peak_live_bytes(self) -> int:
        return self._peak_live

    @property
    def compaction_count(self) -> int:
        return self._compactions

    def _compact(self) -> None:
        if self._head == 0:
            return
        if self._head >= len(self._buf):
            self._buf.clear()
        else:
            del self._buf[: self._head]
        self._head = 0
        self._compactions += 1

    def can_accept(self, incoming_len: int) -> bool:
        return self.live_bytes + incoming_len <= self._max_bytes

    def append(self, session_id: str, chunk: bytes | bytearray | memoryview) -> int:
        data = bytes(chunk)
        incoming = len(data)
        live = self.live_bytes
        if live + incoming > self._max_bytes:
            raise BackpressureOverflowError(session_id, live, incoming, self._max_bytes)
        if self._head > 0 and len(self._buf) + incoming > self._max_bytes:
            self._compact()
        if incoming > 0:
            self._buf.extend(data)
            new_live = self.live_bytes
            if new_live > self._peak_live:
                self._peak_live = new_live
        return incoming

    def drain(self, max_bytes: int | None = None) -> bytes:
        live = self.live_bytes
        if live == 0:
            return b""
        take = live if max_bytes is None else min(live, max(0, max_bytes))
        end = self._head + take
        out = bytes(self._buf[self._head : end])
        self._head = end
        if self._head >= len(self._buf):
            self._buf.clear()
            self._head = 0
        elif self._head >= self._compact_threshold:
            self._compact()
        return out

    def peek(self, max_bytes: int = 256) -> bytes:
        live = self.live_bytes
        if live == 0:
            return b""
        end = self._head + min(live, max_bytes)
        return bytes(self._buf[self._head : end])

    def clear(self) -> int:
        dropped = self.live_bytes
        self._buf.clear()
        self._head = 0
        return dropped


@dataclass
class _SessionSlot:
    session_id: str
    patient_mrn: str
    plan_uid: str
    bound_protocol_version: str
    window: BoundedRingByteWindow
    status: SessionStatus = SessionStatus.ACTIVE
    total_ingested: int = 0
    total_drained: int = 0
    chunk_count: int = 0
    eof_received: bool = False
    freeze_reason: str = ""
    last_synced_seq: int = -1


class BeamChunkIntakeService:
    """Multi-patient session router enforcing protocol binding and bounded read buffers."""

    def __init__(self, ledger: ReviewLedgerWal, config: IntakeConfig | None = None) -> None:
        self._ledger = ledger
        self._config = config or IntakeConfig()
        self._config.validate()
        self._lock = threading.RLock()
        self._slots: dict[str, _SessionSlot] = {}
        self._global_buffered = 0

    @property
    def config(self) -> IntakeConfig:
        return self._config

    @property
    def global_buffered_bytes(self) -> int:
        with self._lock:
            return self._global_buffered

    def open_session(
        self,
        session_id: str,
        patient_mrn: str,
        plan_uid: str,
        protocol_version: str | None = None,
        max_buffer_bytes: int | None = None,
    ) -> SessionBufferStats:
        with self._lock:
            record: ReviewSessionRecord = self._ledger.create_session(
                session_id=session_id,
                patient_mrn=patient_mrn,
                plan_uid=plan_uid,
                protocol_version=protocol_version,
            )
            cap = max_buffer_bytes or self._config.max_session_buffer_bytes
            window = BoundedRingByteWindow(
                max_bytes=cap,
                compact_ratio=self._config.compact_threshold_ratio,
            )
            slot = _SessionSlot(
                session_id=record.session_id,
                patient_mrn=record.patient_mrn,
                plan_uid=record.plan_uid,
                bound_protocol_version=record.bound_protocol_version,
                window=window,
                status=record.status,
            )
            self._slots[record.session_id] = slot
            return self._build_stats(slot)

    def _get_or_restore_slot(self, session_id: str) -> _SessionSlot:
        slot = self._slots.get(session_id)
        if slot is not None:
            return slot
        record = self._ledger.get_session(session_id)
        window = BoundedRingByteWindow(
            max_bytes=self._config.max_session_buffer_bytes,
            compact_ratio=self._config.compact_threshold_ratio,
        )
        slot = _SessionSlot(
            session_id=record.session_id,
            patient_mrn=record.patient_mrn,
            plan_uid=record.plan_uid,
            bound_protocol_version=record.bound_protocol_version,
            window=window,
            status=record.status,
            total_ingested=record.byte_watermark,
            total_drained=record.byte_watermark,
            freeze_reason=record.freeze_reason,
        )
        self._slots[session_id] = slot
        return slot

    def _sync_slot_status(self, slot: _SessionSlot) -> None:
        cur_seq = self._ledger.state_mutation_seq
        if slot.last_synced_seq == cur_seq:
            return
        record = self._ledger.get_session(slot.session_id)
        slot.status = record.status
        slot.freeze_reason = record.freeze_reason
        active_meta = self._ledger.get_meta_state()
        active_ver = str(active_meta.get("active_protocol_version", ""))
        if (
            slot.status == SessionStatus.ACTIVE
            and active_ver
            and slot.bound_protocol_version != active_ver
        ):
            reason = f"bound_protocol_stale:{slot.bound_protocol_version}!=active:{active_ver}"
            updated = self._ledger.freeze_session(slot.session_id, reason)
            slot.status = updated.status
            slot.freeze_reason = updated.freeze_reason
        slot.last_synced_seq = self._ledger.state_mutation_seq

    def ingest_chunk(
        self,
        session_id: str,
        chunk: bytes | bytearray | memoryview,
        eof: bool = False,
    ) -> SessionBufferStats:
        payload = bytes(chunk)
        with self._lock:
            slot = self._get_or_restore_slot(session_id)
            self._sync_slot_status(slot)
            if slot.status in (SessionStatus.FROZEN, SessionStatus.CANCELLED):
                raise SessionFrozenError(session_id, slot.status, slot.freeze_reason or "session_inactive")
            if slot.status == SessionStatus.CLOSED:
                raise SessionFrozenError(session_id, slot.status, "session_already_closed")

            incoming = len(payload)
            if self._global_buffered + incoming > self._config.global_buffer_budget_bytes:
                self.evict_inactive_sessions()
            if self._global_buffered + incoming > self._config.global_buffer_budget_bytes:
                raise GlobalBudgetExceededError(
                    self._global_buffered, incoming, self._config.global_buffer_budget_bytes
                )
            added = slot.window.append(session_id, payload)
            self._global_buffered += added
            slot.total_ingested += added
            if incoming > 0 or eof:
                slot.chunk_count += 1
            if eof:
                slot.eof_received = True
            return self._build_stats(slot)

    def drain_chunk(self, session_id: str, max_bytes: int | None = None) -> DrainedChunk:
        with self._lock:
            slot = self._get_or_restore_slot(session_id)
            start_byte = slot.total_drained
            data = slot.window.drain(max_bytes=max_bytes)
            drained_len = len(data)
            self._global_buffered = max(0, self._global_buffered - drained_len)
            slot.total_drained += drained_len
            is_eof = slot.eof_received and slot.window.live_bytes == 0
            return DrainedChunk(
                session_id=slot.session_id,
                bound_protocol_version=slot.bound_protocol_version,
                data=data,
                start_byte=start_byte,
                end_byte=slot.total_drained,
                eof=is_eof,
                remaining_buffered_bytes=slot.window.live_bytes,
            )

    def freeze_stale_sessions(
        self, active_protocol_version: str, reason: str
    ) -> list[tuple[str, bytes, int]]:
        frozen_payloads: list[tuple[str, bytes, int]] = []
        with self._lock:
            for slot in self._slots.values():
                if (
                    slot.status == SessionStatus.ACTIVE
                    and slot.bound_protocol_version != active_protocol_version
                ):
                    slot.status = SessionStatus.FROZEN
                    slot.freeze_reason = reason
                    leftover = slot.window.drain()
                    self._global_buffered = max(0, self._global_buffered - len(leftover))
                    frozen_payloads.append((slot.session_id, leftover, slot.total_drained))
        return frozen_payloads

    def freeze_single_session(self, session_id: str, reason: str) -> tuple[bytes, int]:
        with self._lock:
            slot = self._get_or_restore_slot(session_id)
            updated = self._ledger.freeze_session(session_id, reason)
            slot.status = updated.status
            slot.freeze_reason = updated.freeze_reason
            leftover = slot.window.drain()
            self._global_buffered = max(0, self._global_buffered - len(leftover))
            return leftover, slot.total_drained

    def evict_inactive_sessions(self) -> int:
        evicted = 0
        with self._lock:
            remove_ids = [
                sid
                for sid, slot in self._slots.items()
                if slot.status in (SessionStatus.CLOSED, SessionStatus.FROZEN, SessionStatus.CANCELLED)
            ]
            for sid in remove_ids:
                slot = self._slots.pop(sid)
                dropped = slot.window.clear()
                self._global_buffered = max(0, self._global_buffered - dropped)
                evicted += 1
        return evicted

    def get_stats(self, session_id: str) -> SessionBufferStats:
        with self._lock:
            slot = self._get_or_restore_slot(session_id)
            try:
                record = self._ledger.get_session(session_id)
                slot.status = record.status
                slot.freeze_reason = record.freeze_reason
            except SessionNotFoundError:
                pass
            return self._build_stats(slot)

    def list_active_session_ids(self) -> list[str]:
        with self._lock:
            return [
                sid
                for sid, slot in self._slots.items()
                if slot.status == SessionStatus.ACTIVE
            ]

    @staticmethod
    def _build_stats(slot: _SessionSlot) -> SessionBufferStats:
        return SessionBufferStats(
            session_id=slot.session_id,
            patient_mrn=slot.patient_mrn,
            plan_uid=slot.plan_uid,
            bound_protocol_version=slot.bound_protocol_version,
            buffered_bytes=slot.window.live_bytes,
            peak_buffered_bytes=slot.window.peak_live_bytes,
            total_ingested_bytes=slot.total_ingested,
            total_drained_bytes=slot.total_drained,
            chunk_count=slot.chunk_count,
            compaction_count=slot.window.compaction_count,
            status=slot.status,
            eof_received=slot.eof_received,
        )
