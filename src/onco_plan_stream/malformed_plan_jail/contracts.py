from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class QuarantineCategory(str, Enum):
    MALFORMED_SYNTAX = "MALFORMED_SYNTAX"
    TRUNCATED_EOF = "TRUNCATED_EOF"
    EXCESSIVE_NESTING = "EXCESSIVE_NESTING"
    OVERDOSE_INTERCEPT = "OVERDOSE_INTERCEPT"
    POLICY_REJECTED = "POLICY_REJECTED"
    STALE_VERSION_FROZEN = "STALE_VERSION_FROZEN"
    UTF8_CORRUPTION = "UTF8_CORRUPTION"


@dataclass(frozen=True)
class QuarantineItem:
    entry_id: str
    session_id: str
    protocol_version: str
    category: QuarantineCategory
    reason_code: str
    detail: str
    raw_excerpt: str
    byte_offset: int
    char_offset: int
    resync_hint: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "session_id": self.session_id,
            "protocol_version": self.protocol_version,
            "category": self.category.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "resync_hint": self.resync_hint,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ResyncScanResult:
    found_marker: bool
    marker_tag: str
    next_offset: int
    discarded_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "found_marker": self.found_marker,
            "marker_tag": self.marker_tag,
            "next_offset": self.next_offset,
            "discarded_bytes": self.discarded_bytes,
        }
