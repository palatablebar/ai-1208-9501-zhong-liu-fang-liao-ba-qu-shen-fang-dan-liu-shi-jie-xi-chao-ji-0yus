from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class Utf8FaultCode(str, Enum):
    ORPHAN_CONTINUATION = "ORPHAN_CONTINUATION"
    INVALID_LEAD_BYTE = "INVALID_LEAD_BYTE"
    OVERLONG_SEQUENCE = "OVERLONG_SEQUENCE"
    SURROGATE_CODEPOINT = "SURROGATE_CODEPOINT"
    TRUNCATED_MULTIBYTE = "TRUNCATED_MULTIBYTE"
    OUT_OF_RANGE_CODEPOINT = "OUT_OF_RANGE_CODEPOINT"
    EOF_TRUNCATED_SEQUENCE = "EOF_TRUNCATED_SEQUENCE"


@dataclass(frozen=True)
class Utf8Diagnostic:
    fault_code: Utf8FaultCode
    byte_offset: int
    char_offset: int
    raw_hex: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "fault_code": self.fault_code.value,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "raw_hex": self.raw_hex,
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class DecodedCharUnit:
    char: str
    char_offset: int
    start_byte: int
    end_byte: int
    was_repaired: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "char": self.char,
            "char_offset": self.char_offset,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "was_repaired": self.was_repaired,
        }


@dataclass(frozen=True)
class DecodedSegment:
    text: str
    units: tuple[DecodedCharUnit, ...]
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    bom_stripped: bool
    diagnostics: tuple[Utf8Diagnostic, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "bom_stripped": self.bom_stripped,
            "diagnostic_count": len(self.diagnostics),
            "diagnostics": [diag.to_dict() for diag in self.diagnostics],
        }


@dataclass(frozen=True)
class DecoderSnapshot:
    byte_offset: int
    char_offset: int
    pending_bytes: int
    bom_stripped: bool
    repaired_count: int
    combining_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "pending_bytes": self.pending_bytes,
            "bom_stripped": self.bom_stripped,
            "repaired_count": self.repaired_count,
            "combining_count": self.combining_count,
        }
