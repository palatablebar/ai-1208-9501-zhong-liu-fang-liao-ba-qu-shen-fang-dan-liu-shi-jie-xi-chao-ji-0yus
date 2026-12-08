from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from onco_plan_stream.review_ledger_wal.contracts import SessionStatus


class IntakeError(Exception):
    """Base error raised during streaming beam chunk intake."""


class BackpressureOverflowError(IntakeError):
    """Raised when a session write exceeds its bounded buffer capacity."""

    def __init__(self, session_id: str, buffered: int, incoming: int, limit: int) -> None:
        super().__init__(
            f"session {session_id} buffer overflow: buffered={buffered} + incoming={incoming} > limit={limit}"
        )
        self.session_id = session_id
        self.buffered = buffered
        self.incoming = incoming
        self.limit = limit


class GlobalBudgetExceededError(IntakeError):
    """Raised when aggregate live bytes across all sessions exceed global budget."""

    def __init__(self, current_total: int, incoming: int, global_limit: int) -> None:
        super().__init__(
            f"global buffer budget exceeded: current={current_total} + incoming={incoming} > limit={global_limit}"
        )
        self.current_total = current_total
        self.incoming = incoming
        self.global_limit = global_limit


class SessionFrozenError(IntakeError):
    """Raised when chunks arrive for a frozen, cancelled, or stale-version session."""

    def __init__(self, session_id: str, status: SessionStatus, reason: str) -> None:
        super().__init__(f"session {session_id} is {status.value}: {reason}")
        self.session_id = session_id
        self.status = status
        self.reason = reason


@dataclass(frozen=True)
class IntakeConfig:
    max_session_buffer_bytes: int = 65536
    global_buffer_budget_bytes: int = 2_097_152
    compact_threshold_ratio: float = 0.5
    max_chunk_bytes: int = 65536

    def validate(self) -> None:
        if self.max_session_buffer_bytes < 64:
            raise ValueError("max_session_buffer_bytes must be >= 64")
        if self.global_buffer_budget_bytes < self.max_session_buffer_bytes:
            raise ValueError("global_buffer_budget_bytes must be >= max_session_buffer_bytes")
        if not (0.1 <= self.compact_threshold_ratio <= 0.95):
            raise ValueError("compact_threshold_ratio must be in [0.1, 0.95]")


@dataclass(frozen=True)
class SessionBufferStats:
    session_id: str
    patient_mrn: str
    plan_uid: str
    bound_protocol_version: str
    buffered_bytes: int
    peak_buffered_bytes: int
    total_ingested_bytes: int
    total_drained_bytes: int
    chunk_count: int
    compaction_count: int
    status: SessionStatus
    eof_received: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "patient_mrn": self.patient_mrn,
            "plan_uid": self.plan_uid,
            "bound_protocol_version": self.bound_protocol_version,
            "buffered_bytes": self.buffered_bytes,
            "peak_buffered_bytes": self.peak_buffered_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "total_drained_bytes": self.total_drained_bytes,
            "chunk_count": self.chunk_count,
            "compaction_count": self.compaction_count,
            "status": self.status.value,
            "eof_received": self.eof_received,
        }


@dataclass(frozen=True)
class DrainedChunk:
    session_id: str
    bound_protocol_version: str
    data: bytes
    start_byte: int
    end_byte: int
    eof: bool
    remaining_buffered_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "bound_protocol_version": self.bound_protocol_version,
            "byte_len": len(self.data),
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "eof": self.eof,
            "remaining_buffered_bytes": self.remaining_buffered_bytes,
        }
