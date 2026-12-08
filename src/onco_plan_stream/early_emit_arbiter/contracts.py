from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class ArbiterActionKind(str, Enum):
    EARLY_EMIT_RATIONALE = "EARLY_EMIT_RATIONALE"
    FINAL_RATIONALE_COMMITTED = "FINAL_RATIONALE_COMMITTED"
    DOSE_PLAN_APPROVED = "DOSE_PLAN_APPROVED"
    OVERDOSE_EARLY_INTERCEPTED = "OVERDOSE_EARLY_INTERCEPTED"
    DOSE_PLAN_REJECTED = "DOSE_PLAN_REJECTED"
    ANOMALY_QUARANTINED = "ANOMALY_QUARANTINED"
    DUPLICATE_SKIPPED = "DUPLICATE_SKIPPED"
    LOCK_CONFLICT = "LOCK_CONFLICT"


@dataclass(frozen=True)
class ArbiterReceipt:
    action: ArbiterActionKind
    session_id: str
    frame_id: str
    call_id: str
    protocol_version: str
    commit_id: str | None
    quarantine_id: str | None
    idempotency_key: str
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    summary: str
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action.value,
            "session_id": self.session_id,
            "frame_id": self.frame_id,
            "call_id": self.call_id,
            "protocol_version": self.protocol_version,
            "commit_id": self.commit_id,
            "quarantine_id": self.quarantine_id,
            "idempotency_key": self.idempotency_key,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "summary": self.summary,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class ArbiterBatchResult:
    session_id: str
    protocol_version: str
    receipts: tuple[ArbiterReceipt, ...]
    early_emitted_count: int
    approved_count: int
    intercepted_count: int
    quarantined_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "protocol_version": self.protocol_version,
            "early_emitted_count": self.early_emitted_count,
            "approved_count": self.approved_count,
            "intercepted_count": self.intercepted_count,
            "quarantined_count": self.quarantined_count,
            "receipts": [receipt.to_dict() for receipt in self.receipts],
        }
