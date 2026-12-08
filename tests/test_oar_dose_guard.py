from __future__ import annotations

import unittest
from decimal import Decimal

from onco_plan_stream.dosimetry_fsm import BeamArcEntry, OarCheckEntry, PendingDoseCallFrame
from onco_plan_stream.oar_dose_guard import (
    GuardVerdictKind,
    OarDoseGuard,
    compute_bed_and_eqd2_cgy,
    parse_dose_cgy,
)
from onco_plan_stream.review_ledger_wal import load_default_protocol_from_file


def _make_frame(**overrides) -> PendingDoseCallFrame:
    base = {
        "frame_id": "S1:DC:0001",
        "call_id": "DC-001",
        "action": "SET_TARGET_DOSE",
        "target": "鼻咽GTVnx",
        "dose_cgy_raw": "6,996",
        "fractions_raw": "33",
        "modality": "VMAT",
        "gantry_deg_raw": "180",
        "reirradiation": False,
        "protocol_version": "RTOG-2026.1",
        "oar_checks": (OarCheckEntry(organ="脊髓", planned_cgy_raw="4,100", fractions_raw="33"),),
        "beams": (BeamArcEntry(beam_id="ARC-1", mu_raw="240.5", angle_raw="180"),),
        "notes": (),
        "raw_attributes": {},
        "start_byte": 0,
        "end_byte": 120,
        "start_char": 0,
        "end_char": 100,
    }
    base.update(overrides)
    return PendingDoseCallFrame(**base)


class TestOarDoseGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.proto = load_default_protocol_from_file()
        self.guard = OarDoseGuard()

    def test_conflicting_oar_rules_enforce_strictest_limit_and_intercept(self) -> None:
        # "脊髓" matches both OAR-CN-REGION (5400 cGy) and OAR-CN-SPINAL (4500 cGy);
        # 4800 cGy passes the looser CNS region rule but MUST be intercepted by the stricter 4500 cGy rule.
        frame = _make_frame(
            oar_checks=(OarCheckEntry(organ="脊髓", planned_cgy_raw="4,800", fractions_raw="33"),)
        )
        res = self.guard.evaluate_dose_call(frame, self.proto, self.proto.version_id)
        self.assertEqual(res.verdict, GuardVerdictKind.INTERCEPTED_OVERDOSE)
        self.assertEqual(len(res.conflict_traces), 1)
        trace = res.conflict_traces[0]
        self.assertIn("OAR-CN-SPINAL", trace.matched_rule_ids)
        self.assertIn("OAR-CN-REGION", trace.matched_rule_ids)
        self.assertEqual(trace.winning_rule_id, "OAR-CN-SPINAL")
        self.assertEqual(trace.effective_point_limit_cgy, Decimal("4500"))

    def test_reirradiation_tightens_spinal_cord_and_target_ceilings(self) -> None:
        # 4500 * 0.75 = 3375 cGy; 3600 cGy is safe for primary treatment but overdose for re-irradiation
        frame = _make_frame(
            dose_cgy_raw="5,400",
            reirradiation=True,
            oar_checks=(OarCheckEntry(organ="脊髓", planned_cgy_raw="3,600", fractions_raw="27"),),
        )
        res = self.guard.evaluate_dose_call(frame, self.proto, self.proto.version_id)
        self.assertEqual(res.verdict, GuardVerdictKind.INTERCEPTED_OVERDOSE)
        self.assertTrue(res.conflict_traces[0].reirradiation_applied)
        self.assertEqual(res.conflict_traces[0].effective_point_limit_cgy, Decimal("3375.00"))

    def test_decimal_bed_eqd2_and_thousand_separator_parsing(self) -> None:
        self.assertEqual(parse_dose_cgy("6,996"), Decimal("6996.00"))
        self.assertEqual(parse_dose_cgy("45.0 Gy"), Decimal("4500.00"))
        with self.assertRaises(ValueError):
            parse_dose_cgy("6,9")
        with self.assertRaises(ValueError):
            parse_dose_cgy("-100")

        # 6000 cGy in 30 fx (2 Gy/fx) => EQD2 must equal exactly 6000.00 cGy regardless of alpha/beta
        bed, eqd2 = compute_bed_and_eqd2_cgy(Decimal("6000"), 30, Decimal("2.0"))
        self.assertEqual(bed, Decimal("12000.00"))
        self.assertEqual(eqd2, Decimal("6000.00"))

    def test_disallowed_action_and_modality_rejected_by_policy(self) -> None:
        frame = _make_frame(action="DELETE_PLAN", modality="COBALT60")
        res = self.guard.evaluate_dose_call(frame, self.proto, self.proto.version_id)
        self.assertEqual(res.verdict, GuardVerdictKind.REJECTED_POLICY)
        self.assertGreaterEqual(len(res.violations), 2)

    def test_stale_protocol_version_rejected_before_approval(self) -> None:
        frame = _make_frame()
        res = self.guard.evaluate_dose_call(frame, self.proto, active_protocol_version="RTOG-2026.9")
        self.assertEqual(res.verdict, GuardVerdictKind.REJECTED_STALE_VERSION)

    def test_valid_vmat_nasopharyngeal_plan_approved_with_beams(self) -> None:
        frame = _make_frame(
            oar_checks=(
                OarCheckEntry(organ="脊髓", planned_cgy_raw="4,150", fractions_raw="33"),
                OarCheckEntry(organ="左腮腺", planned_cgy_raw="2,550", fractions_raw="33"),
            )
        )
        res = self.guard.evaluate_dose_call(frame, self.proto, self.proto.version_id)
        self.assertEqual(res.verdict, GuardVerdictKind.APPROVED)
        self.assertEqual(res.total_dose_cgy, Decimal("6996.00"))
        self.assertEqual(len(res.oar_items), 2)
        self.assertTrue(all(item.passed for item in res.oar_items))


if __name__ == "__main__":
    unittest.main()
