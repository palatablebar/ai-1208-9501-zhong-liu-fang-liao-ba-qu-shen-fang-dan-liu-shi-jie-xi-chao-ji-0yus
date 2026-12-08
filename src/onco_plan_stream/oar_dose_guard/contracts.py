from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any


class GuardVerdictKind(str, Enum):
    APPROVED = "APPROVED"
    INTERCEPTED_OVERDOSE = "INTERCEPTED_OVERDOSE"
    REJECTED_POLICY = "REJECTED_POLICY"
    REJECTED_SCHEMA = "REJECTED_SCHEMA"
    REJECTED_STALE_VERSION = "REJECTED_STALE_VERSION"


@dataclass(frozen=True)
class RuleConflictTrace:
    organ_label: str
    matched_rule_ids: tuple[str, ...]
    winning_rule_id: str
    effective_point_limit_cgy: Decimal
    effective_eqd2_limit_cgy: Decimal
    reirradiation_applied: bool
    resolution_note: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "organ_label": self.organ_label,
            "matched_rule_ids": list(self.matched_rule_ids),
            "winning_rule_id": self.winning_rule_id,
            "effective_point_limit_cgy": str(self.effective_point_limit_cgy),
            "effective_eqd2_limit_cgy": str(self.effective_eqd2_limit_cgy),
            "reirradiation_applied": self.reirradiation_applied,
            "resolution_note": self.resolution_note,
        }


@dataclass(frozen=True)
class OarEvaluationItem:
    organ_raw: str
    organ_normalized: str
    planned_cgy: Decimal
    fractions: int
    bed_cgy: Decimal
    eqd2_cgy: Decimal
    point_limit_cgy: Decimal
    eqd2_limit_cgy: Decimal
    passed: bool
    violation_reason: str = ""
    conflict_trace: RuleConflictTrace | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "organ_raw": self.organ_raw,
            "organ_normalized": self.organ_normalized,
            "planned_cgy": str(self.planned_cgy),
            "fractions": self.fractions,
            "bed_cgy": str(self.bed_cgy),
            "eqd2_cgy": str(self.eqd2_cgy),
            "point_limit_cgy": str(self.point_limit_cgy),
            "eqd2_limit_cgy": str(self.eqd2_limit_cgy),
            "passed": self.passed,
            "violation_reason": self.violation_reason,
            "conflict_trace": self.conflict_trace.to_dict() if self.conflict_trace else None,
        }


@dataclass(frozen=True)
class DoseGuardResult:
    verdict: GuardVerdictKind
    call_id: str
    frame_id: str
    protocol_version: str
    target_normalized: str
    total_dose_cgy: Decimal | None
    single_fraction_cgy: Decimal | None
    fractions: int
    target_bed_cgy: Decimal | None
    target_eqd2_cgy: Decimal | None
    oar_items: tuple[OarEvaluationItem, ...]
    violations: tuple[str, ...]
    conflict_traces: tuple[RuleConflictTrace, ...]

    @property
    def approved(self) -> bool:
        return self.verdict == GuardVerdictKind.APPROVED

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict": self.verdict.value,
            "approved": self.approved,
            "call_id": self.call_id,
            "frame_id": self.frame_id,
            "protocol_version": self.protocol_version,
            "target_normalized": self.target_normalized,
            "total_dose_cgy": str(self.total_dose_cgy) if self.total_dose_cgy is not None else None,
            "single_fraction_cgy": str(self.single_fraction_cgy) if self.single_fraction_cgy is not None else None,
            "fractions": self.fractions,
            "target_bed_cgy": str(self.target_bed_cgy) if self.target_bed_cgy is not None else None,
            "target_eqd2_cgy": str(self.target_eqd2_cgy) if self.target_eqd2_cgy is not None else None,
            "oar_items": [item.to_dict() for item in self.oar_items],
            "violations": list(self.violations),
            "conflict_traces": [trace.to_dict() for trace in self.conflict_traces],
        }
