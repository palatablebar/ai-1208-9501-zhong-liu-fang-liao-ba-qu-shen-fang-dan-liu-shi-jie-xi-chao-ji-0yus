from __future__ import annotations

import re
import unicodedata
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

from onco_plan_stream.dosimetry_fsm.contracts import OarCheckEntry, PendingDoseCallFrame
from onco_plan_stream.review_ledger_wal.contracts import DosimetryProtocol, OarRuleSpec

from .contracts import (
    DoseGuardResult,
    GuardVerdictKind,
    OarEvaluationItem,
    RuleConflictTrace,
)

QUANT_2 = Decimal("0.01")
TUMOR_ALPHA_BETA_GY = Decimal("10.0")
COMMA_GROUP_RE = re.compile(r"^\d{1,3}(?:,\d{3})+(?:\.\d+)?$")
PLAIN_NUMBER_RE = re.compile(r"^\d+(?:\.\d+)?$")


def _normalize_label(raw: str) -> str:
    return " ".join(unicodedata.normalize("NFC", raw).strip().split())


def parse_dose_cgy(raw: str) -> Decimal:
    """Parse decimal cGy or Gy dose strings including validated thousand separators."""
    text = unicodedata.normalize("NFC", raw).strip()
    if not text:
        raise ValueError("empty dose value")

    lower = text.lower()
    multiplier = Decimal("1")
    num_part = text
    if lower.endswith("cgy"):
        num_part = text[:-3].strip()
    elif lower.endswith("gy"):
        num_part = text[:-2].strip()
        multiplier = Decimal("100")

    if "," in num_part:
        if not COMMA_GROUP_RE.match(num_part):
            raise ValueError(f"malformed thousand-separated dose: {raw!r}")
        num_part = num_part.replace(",", "")
    elif not PLAIN_NUMBER_RE.match(num_part):
        raise ValueError(f"invalid numeric dose: {raw!r}")

    try:
        value = Decimal(num_part) * multiplier
    except InvalidOperation as exc:
        raise ValueError(f"unparseable dose: {raw!r}") from exc

    if not value.is_finite() or value <= Decimal("0"):
        raise ValueError(f"dose must be positive finite number: {raw!r}")
    return value.quantize(QUANT_2, rounding=ROUND_HALF_UP)


def compute_bed_and_eqd2_cgy(
    total_cgy: Decimal, fractions: int, alpha_beta_gy: Decimal
) -> tuple[Decimal, Decimal]:
    """Compute Biologically Effective Dose (BED) and EQD2 in cGy using exact Decimal math."""
    if fractions <= 0:
        raise ValueError("fractions must be positive")
    if alpha_beta_gy <= Decimal("0"):
        raise ValueError("alpha_beta_gy must be positive")

    total_gy = total_cgy / Decimal("100")
    dose_per_fx_gy = total_gy / Decimal(fractions)
    bed_gy = total_gy * (Decimal("1") + dose_per_fx_gy / alpha_beta_gy)
    eqd2_denom = Decimal("1") + (Decimal("2") / alpha_beta_gy)
    eqd2_gy = bed_gy / eqd2_denom
    bed_cgy = (bed_gy * Decimal("100")).quantize(QUANT_2, rounding=ROUND_HALF_UP)
    eqd2_cgy = (eqd2_gy * Decimal("100")).quantize(QUANT_2, rounding=ROUND_HALF_UP)
    return bed_cgy, eqd2_cgy


class OarDoseGuard:
    """Clinical dosimetry guard validating whitelists, OAR limits, BED/EQD2, and rule conflicts."""

    def match_oar_rules(
        self, organ_label: str, protocol: DosimetryProtocol
    ) -> list[OarRuleSpec]:
        norm = _normalize_label(organ_label).lower()
        if not norm:
            return []
        matched: list[OarRuleSpec] = []
        for rule in protocol.oar_rules:
            candidates = {rule.organ_key.lower()} | {
                _normalize_label(alias).lower() for alias in rule.aliases
            }
            if norm in candidates or any(alias and alias in norm for alias in candidates):
                matched.append(rule)
        matched.sort(key=lambda item: (item.max_point_cgy, item.max_eqd2_cgy, -item.priority, item.rule_id))
        return matched

    def resolve_strictest_limit(
        self,
        organ_label: str,
        matched_rules: list[OarRuleSpec],
        reirradiation: bool,
        reirradiation_factor: Decimal,
    ) -> tuple[Decimal, Decimal, Decimal, RuleConflictTrace | None]:
        strictest_point_rule = min(
            matched_rules, key=lambda r: (r.max_point_cgy, -r.priority, r.rule_id)
        )
        strictest_eqd2_rule = min(
            matched_rules, key=lambda r: (r.max_eqd2_cgy, -r.priority, r.rule_id)
        )
        eff_point = strictest_point_rule.max_point_cgy
        eff_eqd2 = strictest_eqd2_rule.max_eqd2_cgy
        alpha_beta = strictest_point_rule.alpha_beta_gy

        if reirradiation:
            eff_point = (eff_point * reirradiation_factor).quantize(QUANT_2, rounding=ROUND_HALF_UP)
            eff_eqd2 = (eff_eqd2 * reirradiation_factor).quantize(QUANT_2, rounding=ROUND_HALF_UP)

        trace: RuleConflictTrace | None = None
        if len(matched_rules) > 1 or reirradiation:
            rule_ids = tuple(rule.rule_id for rule in matched_rules)
            notes: list[str] = []
            if len(matched_rules) > 1:
                notes.append(
                    f"resolved {len(matched_rules)} overlapping rules to strictest ceiling ({strictest_point_rule.rule_id})"
                )
            if reirradiation:
                notes.append(f"re-irradiation factor {reirradiation_factor} applied")
            trace = RuleConflictTrace(
                organ_label=organ_label,
                matched_rule_ids=rule_ids,
                winning_rule_id=strictest_point_rule.rule_id,
                effective_point_limit_cgy=eff_point,
                effective_eqd2_limit_cgy=eff_eqd2,
                reirradiation_applied=reirradiation,
                resolution_note="; ".join(notes),
            )
        return eff_point, eff_eqd2, alpha_beta, trace

    def evaluate_dose_call(
        self,
        frame: PendingDoseCallFrame,
        bound_protocol: DosimetryProtocol,
        active_protocol_version: str | None = None,
    ) -> DoseGuardResult:
        target_norm = _normalize_label(frame.target)
        if active_protocol_version and bound_protocol.version_id != active_protocol_version:
            return DoseGuardResult(
                verdict=GuardVerdictKind.REJECTED_STALE_VERSION,
                call_id=frame.call_id,
                frame_id=frame.frame_id,
                protocol_version=bound_protocol.version_id,
                target_normalized=target_norm,
                total_dose_cgy=None,
                single_fraction_cgy=None,
                fractions=0,
                target_bed_cgy=None,
                target_eqd2_cgy=None,
                oar_items=(),
                violations=(
                    f"stale protocol version {bound_protocol.version_id} != active {active_protocol_version}",
                ),
                conflict_traces=(),
            )

        schema_violations: list[str] = []
        policy_violations: list[str] = []
        overdose_violations: list[str] = []
        conflict_traces: list[RuleConflictTrace] = []
        oar_items: list[OarEvaluationItem] = []

        if not frame.call_id:
            schema_violations.append("missing dose_call id")
        if not target_norm:
            schema_violations.append("missing target anatomy label")
        if frame.action not in bound_protocol.allowed_actions:
            policy_violations.append(
                f"action '{frame.action}' not permitted by protocol {bound_protocol.version_id}"
            )
        if frame.modality not in bound_protocol.allowed_modalities:
            policy_violations.append(
                f"modality '{frame.modality}' not permitted by protocol {bound_protocol.version_id}"
            )

        total_dose_cgy: Decimal | None = None
        single_fx_cgy: Decimal | None = None
        target_bed_cgy: Decimal | None = None
        target_eqd2_cgy: Decimal | None = None
        fractions = 0

        if frame.action != "HOLD_PLAN":
            try:
                total_dose_cgy = parse_dose_cgy(frame.dose_cgy_raw)
            except ValueError as exc:
                schema_violations.append(f"invalid target dose_cgy: {exc}")

            try:
                fractions = int(frame.fractions_raw.replace(",", "").strip())
            except ValueError:
                schema_violations.append(f"invalid fractions integer: {frame.fractions_raw!r}")
                fractions = 0

            if fractions > 0:
                if fractions < bound_protocol.min_fractions or fractions > bound_protocol.max_fractions:
                    policy_violations.append(
                        f"fractions {fractions} outside [{bound_protocol.min_fractions}, {bound_protocol.max_fractions}]"
                    )
            else:
                schema_violations.append("fractions must be >= 1")

            if total_dose_cgy is not None and fractions > 0:
                single_fx_cgy = (total_dose_cgy / Decimal(fractions)).quantize(
                    QUANT_2, rounding=ROUND_HALF_UP
                )
                target_bed_cgy, target_eqd2_cgy = compute_bed_and_eqd2_cgy(
                    total_dose_cgy, fractions, TUMOR_ALPHA_BETA_GY
                )
                effective_target_cap = bound_protocol.max_target_dose_cgy
                if frame.reirradiation:
                    effective_target_cap = (
                        effective_target_cap * bound_protocol.reirradiation_factor
                    ).quantize(QUANT_2, rounding=ROUND_HALF_UP)
                if total_dose_cgy > effective_target_cap:
                    overdose_violations.append(
                        f"target '{target_norm}' total dose {total_dose_cgy} cGy exceeds ceiling {effective_target_cap} cGy"
                    )
                if single_fx_cgy > bound_protocol.max_single_fraction_cgy:
                    overdose_violations.append(
                        f"single fraction dose {single_fx_cgy} cGy exceeds ceiling {bound_protocol.max_single_fraction_cgy} cGy"
                    )

        for beam in frame.beams:
            try:
                mu = Decimal(beam.mu_raw.replace(",", "").strip())
                angle = Decimal(beam.angle_raw.replace(",", "").strip())
                if mu <= Decimal("0") or not mu.is_finite():
                    schema_violations.append(f"beam {beam.beam_id} non-positive MU {beam.mu_raw!r}")
                if angle < Decimal("0") or angle > Decimal("360"):
                    policy_violations.append(f"beam {beam.beam_id} angle {angle} outside [0, 360]")
            except InvalidOperation:
                schema_violations.append(f"beam {beam.beam_id} malformed numeric fields")

        for check in frame.oar_checks:
            self._evaluate_single_oar(
                check=check,
                default_fractions=fractions if fractions > 0 else 1,
                reirradiation=frame.reirradiation,
                protocol=bound_protocol,
                oar_items=oar_items,
                schema_violations=schema_violations,
                overdose_violations=overdose_violations,
                conflict_traces=conflict_traces,
            )

        all_violations = tuple(overdose_violations + policy_violations + schema_violations)
        if overdose_violations:
            verdict = GuardVerdictKind.INTERCEPTED_OVERDOSE
        elif policy_violations:
            verdict = GuardVerdictKind.REJECTED_POLICY
        elif schema_violations:
            verdict = GuardVerdictKind.REJECTED_SCHEMA
        else:
            verdict = GuardVerdictKind.APPROVED

        return DoseGuardResult(
            verdict=verdict,
            call_id=frame.call_id,
            frame_id=frame.frame_id,
            protocol_version=bound_protocol.version_id,
            target_normalized=target_norm,
            total_dose_cgy=total_dose_cgy,
            single_fraction_cgy=single_fx_cgy,
            fractions=fractions,
            target_bed_cgy=target_bed_cgy,
            target_eqd2_cgy=target_eqd2_cgy,
            oar_items=tuple(oar_items),
            violations=all_violations,
            conflict_traces=tuple(conflict_traces),
        )

    def _evaluate_single_oar(
        self,
        check: OarCheckEntry,
        default_fractions: int,
        reirradiation: bool,
        protocol: DosimetryProtocol,
        oar_items: list[OarEvaluationItem],
        schema_violations: list[str],
        overdose_violations: list[str],
        conflict_traces: list[RuleConflictTrace],
    ) -> None:
        organ_norm = _normalize_label(check.organ)
        if not organ_norm:
            schema_violations.append("oar_check missing organ attribute")
            return
        try:
            planned_cgy = parse_dose_cgy(check.planned_cgy_raw)
        except ValueError as exc:
            schema_violations.append(f"oar '{organ_norm}' invalid planned_cgy: {exc}")
            return

        fx = default_fractions
        if check.fractions_raw.strip():
            try:
                fx = int(check.fractions_raw.replace(",", "").strip())
            except ValueError:
                schema_violations.append(f"oar '{organ_norm}' invalid fractions: {check.fractions_raw!r}")
                return
        if fx <= 0:
            schema_violations.append(f"oar '{organ_norm}' fractions must be positive")
            return

        matched = self.match_oar_rules(organ_norm, protocol)
        if not matched:
            schema_violations.append(
                f"unrecognized OAR '{organ_norm}' not mapped in protocol {protocol.version_id}"
            )
            return

        point_limit, eqd2_limit, alpha_beta, trace = self.resolve_strictest_limit(
            organ_label=organ_norm,
            matched_rules=matched,
            reirradiation=reirradiation,
            reirradiation_factor=protocol.reirradiation_factor,
        )
        if trace is not None:
            conflict_traces.append(trace)

        bed_cgy, eqd2_cgy = compute_bed_and_eqd2_cgy(planned_cgy, fx, alpha_beta)
        reasons: list[str] = []
        if planned_cgy > point_limit:
            reasons.append(f"point {planned_cgy} cGy > limit {point_limit} cGy")
        if eqd2_cgy > eqd2_limit:
            reasons.append(f"EQD2 {eqd2_cgy} cGy > limit {eqd2_limit} cGy")

        passed = not reasons
        violation_text = "; ".join(reasons)
        if not passed:
            overdose_violations.append(f"OAR '{organ_norm}' breach: {violation_text}")

        oar_items.append(
            OarEvaluationItem(
                organ_raw=check.organ,
                organ_normalized=organ_norm,
                planned_cgy=planned_cgy,
                fractions=fx,
                bed_cgy=bed_cgy,
                eqd2_cgy=eqd2_cgy,
                point_limit_cgy=point_limit,
                eqd2_limit_cgy=eqd2_limit,
                passed=passed,
                violation_reason=violation_text,
                conflict_trace=trace,
            )
        )
