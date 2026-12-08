from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class SplitMode(str, Enum):
    SINGLE_BYTE = "SINGLE_BYTE"
    RANDOM_CHUNKS = "RANDOM_CHUNKS"
    WHOLE_BUFFER = "WHOLE_BUFFER"


@dataclass(frozen=True)
class NormalizedEventTuple:
    action: str
    frame_id: str
    call_id: str
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    summary: str
    verdict: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "frame_id": self.frame_id,
            "call_id": self.call_id,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "summary": self.summary,
            "verdict": self.verdict,
        }


@dataclass(frozen=True)
class SplitRunSummary:
    mode: SplitMode
    chunk_count: int
    byte_len: int
    events: tuple[NormalizedEventTuple, ...]
    utf8_diagnostic_offsets: tuple[tuple[str, int, int], ...]
    approved_count: int
    intercepted_count: int
    quarantined_count: int
    early_emitted_count: int
    peak_buffered_bytes: int
    digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode.value,
            "chunk_count": self.chunk_count,
            "byte_len": self.byte_len,
            "event_count": len(self.events),
            "utf8_diagnostic_count": len(self.utf8_diagnostic_offsets),
            "approved_count": self.approved_count,
            "intercepted_count": self.intercepted_count,
            "quarantined_count": self.quarantined_count,
            "early_emitted_count": self.early_emitted_count,
            "peak_buffered_bytes": self.peak_buffered_bytes,
            "digest": self.digest,
        }


@dataclass(frozen=True)
class EquivalenceReport:
    ok: bool
    seed: int
    payload_bytes: int
    single_byte: SplitRunSummary
    random_chunks: SplitRunSummary
    whole_buffer: SplitRunSummary
    mismatch_detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "seed": self.seed,
            "payload_bytes": self.payload_bytes,
            "single_byte": self.single_byte.to_dict(),
            "random_chunks": self.random_chunks.to_dict(),
            "whole_buffer": self.whole_buffer.to_dict(),
            "mismatch_detail": self.mismatch_detail,
        }


@dataclass(frozen=True)
class BenchmarkReport:
    ok: bool
    items: int
    total_bytes: int
    chunk_size: int
    wall_seconds: float
    frames_per_sec: float
    mb_per_sec: float
    p50_ms: float
    p95_ms: float
    peak_memory_kib: float
    peak_session_buffer_bytes: int
    approved_count: int
    intercepted_count: int
    early_emitted_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "items": self.items,
            "total_bytes": self.total_bytes,
            "chunk_size": self.chunk_size,
            "wall_seconds": round(self.wall_seconds, 4),
            "frames_per_sec": round(self.frames_per_sec, 2),
            "mb_per_sec": round(self.mb_per_sec, 4),
            "p50_ms": round(self.p50_ms, 4),
            "p95_ms": round(self.p95_ms, 4),
            "peak_memory_kib": round(self.peak_memory_kib, 2),
            "peak_session_buffer_bytes": self.peak_session_buffer_bytes,
            "approved_count": self.approved_count,
            "intercepted_count": self.intercepted_count,
            "early_emitted_count": self.early_emitted_count,
        }


@dataclass(frozen=True)
class FuzzReport:
    ok: bool
    seed: int
    iterations: int
    equivalence_passed: int
    equivalence_failed: int
    total_approved: int
    total_overdose_intercepts: int
    total_quarantined: int
    total_utf8_repairs: int
    invariant_checks: dict[str, bool]
    sample_failures: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "seed": self.seed,
            "iterations": self.iterations,
            "equivalence_passed": self.equivalence_passed,
            "equivalence_failed": self.equivalence_failed,
            "total_approved": self.total_approved,
            "total_overdose_intercepts": self.total_overdose_intercepts,
            "total_quarantined": self.total_quarantined,
            "total_utf8_repairs": self.total_utf8_repairs,
            "invariant_checks": dict(self.invariant_checks),
            "sample_failures": list(self.sample_failures),
        }
