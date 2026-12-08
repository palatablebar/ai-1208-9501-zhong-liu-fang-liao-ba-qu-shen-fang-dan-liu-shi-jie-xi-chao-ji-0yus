from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FsmState(str, Enum):
    IDLE = "IDLE"
    IN_RATIONALE = "IN_RATIONALE"
    IN_RATIONALE_NOTE = "IN_RATIONALE_NOTE"
    IN_DOSE_CALL = "IN_DOSE_CALL"
    IN_DOSE_CHILD = "IN_DOSE_CHILD"
    RECOVERING = "RECOVERING"


class FsmEventKind(str, Enum):
    RATIONALE_DELTA = "RATIONALE_DELTA"
    RATIONALE_COMPLETE = "RATIONALE_COMPLETE"
    DOSE_CALL_CANDIDATE = "DOSE_CALL_CANDIDATE"
    FSM_ANOMALY = "FSM_ANOMALY"


class FsmAnomalyCode(str, Enum):
    EXCESSIVE_NESTING_DEPTH = "EXCESSIVE_NESTING_DEPTH"
    ILLEGAL_NESTED_DOSE_CALL = "ILLEGAL_NESTED_DOSE_CALL"
    MISMATCHED_CLOSE_TAG = "MISMATCHED_CLOSE_TAG"
    UNEXPECTED_TAG = "UNEXPECTED_TAG"
    LEXER_FAULT = "LEXER_FAULT"
    TRUNCATED_EOF_FRAME = "TRUNCATED_EOF_FRAME"
    FROZEN_STALE_HALF_FRAME = "FROZEN_STALE_HALF_FRAME"


@dataclass(frozen=True)
class FsmConfig:
    max_nesting_depth: int = 6
    max_children_per_call: int = 64
    max_rationale_chars: int = 32768


@dataclass(frozen=True)
class OarCheckEntry:
    organ: str
    planned_cgy_raw: str
    fractions_raw: str = ""
    metric: str = "Dmax"

    def to_dict(self) -> dict[str, Any]:
        return {
            "organ": self.organ,
            "planned_cgy_raw": self.planned_cgy_raw,
            "fractions_raw": self.fractions_raw,
            "metric": self.metric,
        }


@dataclass(frozen=True)
class BeamArcEntry:
    beam_id: str
    mu_raw: str
    angle_raw: str
    energy: str = "6MV"

    def to_dict(self) -> dict[str, Any]:
        return {
            "beam_id": self.beam_id,
            "mu_raw": self.mu_raw,
            "angle_raw": self.angle_raw,
            "energy": self.energy,
        }


@dataclass(frozen=True)
class RationaleSegmentFrame:
    frame_id: str
    stage: str
    author: str
    text: str
    note_refs: tuple[str, ...]
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    is_final: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "stage": self.stage,
            "author": self.author,
            "text": self.text,
            "note_refs": list(self.note_refs),
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "is_final": self.is_final,
        }


@dataclass(frozen=True)
class PendingDoseCallFrame:
    frame_id: str
    call_id: str
    action: str
    target: str
    dose_cgy_raw: str
    fractions_raw: str
    modality: str
    gantry_deg_raw: str
    reirradiation: bool
    protocol_version: str
    oar_checks: tuple[OarCheckEntry, ...]
    beams: tuple[BeamArcEntry, ...]
    notes: tuple[str, ...]
    raw_attributes: dict[str, str]
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "call_id": self.call_id,
            "action": self.action,
            "target": self.target,
            "dose_cgy_raw": self.dose_cgy_raw,
            "fractions_raw": self.fractions_raw,
            "modality": self.modality,
            "gantry_deg_raw": self.gantry_deg_raw,
            "reirradiation": self.reirradiation,
            "protocol_version": self.protocol_version,
            "oar_checks": [entry.to_dict() for entry in self.oar_checks],
            "beams": [beam.to_dict() for beam in self.beams],
            "notes": list(self.notes),
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }


@dataclass(frozen=True)
class FsmAnomaly:
    code: FsmAnomalyCode
    detail: str
    raw_excerpt: str
    byte_offset: int
    char_offset: int
    active_tag: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "active_tag": self.active_tag,
        }


@dataclass(frozen=True)
class FsmEvent:
    kind: FsmEventKind
    protocol_version: str
    rationale: RationaleSegmentFrame | None = None
    dose_call: PendingDoseCallFrame | None = None
    anomaly: FsmAnomaly | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "protocol_version": self.protocol_version,
            "rationale": self.rationale.to_dict() if self.rationale else None,
            "dose_call": self.dose_call.to_dict() if self.dose_call else None,
            "anomaly": self.anomaly.to_dict() if self.anomaly else None,
        }
