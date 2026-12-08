from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from onco_plan_stream.dosimetry_fsm import (
    FsmAnomaly,
    FsmAnomalyCode,
    OarCheckEntry,
    PendingDoseCallFrame,
)
from onco_plan_stream.malformed_plan_jail import MalformedPlanJail, QuarantineCategory
from onco_plan_stream.oar_dose_guard import OarDoseGuard
from onco_plan_stream.review_ledger_wal import ReviewLedgerWal


class TestMalformedPlanJail(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_jail_")
        self.ledger = ReviewLedgerWal(Path(self._tmp.name) / "jail.sqlite3")
        self.proto = self.ledger.ensure_default_protocol()
        self.jail = MalformedPlanJail(self.ledger, ring_capacity=20)

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_truncated_eof_half_frame_quarantined_cleanly(self) -> None:
        anomaly = FsmAnomaly(
            code=FsmAnomalyCode.TRUNCATED_EOF_FRAME,
            detail="unclosed <dose_call> at EOF",
            raw_excerpt='<dose_call id="HALF" action="SET_TARGET_DOSE">',
            byte_offset=412,
            char_offset=380,
            active_tag="dose_call",
        )
        item = self.jail.jail_fsm_anomaly("S-EOF", self.proto.version_id, anomaly)
        self.assertEqual(item.category, QuarantineCategory.TRUNCATED_EOF)
        self.assertEqual(item.byte_offset, 412)
        stored = self.ledger.list_quarantine(session_id="S-EOF")
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0].reason_code, "TRUNCATED_EOF_FRAME")

    def test_resync_scanner_finds_next_rationale_or_dose_call_marker(self) -> None:
        corrupted = b"###garbage\xff\x80<broken><dose_call id=\"NEXT\" action=\"HOLD_PLAN\"/>"
        res = self.jail.scan_resync_marker(corrupted, start_pos=0)
        self.assertTrue(res.found_marker)
        self.assertEqual(res.marker_tag, "dose_call")
        self.assertEqual(corrupted[res.next_offset : res.next_offset + 10], b"<dose_call")
        self.assertEqual(res.discarded_bytes, res.next_offset)

    def test_ring_buffer_respects_capacity_while_wal_retains_history(self) -> None:
        for i in range(25):
            self.jail.jail_frozen_half_frame(
                session_id="S-RING",
                protocol_version=self.proto.version_id,
                raw_excerpt=f"<dose_call id='F-{i}'>",
                byte_offset=i * 10,
                char_offset=i * 10,
                reason="rollback",
            )
        self.assertEqual(len(self.jail.recent_items("S-RING", limit=100)), 20)
        self.assertEqual(len(self.ledger.list_quarantine("S-RING", limit=100)), 25)

    def test_overdose_and_policy_rejections_categorized_separately(self) -> None:
        guard = OarDoseGuard()
        od_frame = PendingDoseCallFrame(
            frame_id="F1",
            call_id="OD-1",
            action="SET_TARGET_DOSE",
            target="鼻咽GTVnx",
            dose_cgy_raw="7000",
            fractions_raw="33",
            modality="VMAT",
            gantry_deg_raw="180",
            reirradiation=False,
            protocol_version=self.proto.version_id,
            oar_checks=(OarCheckEntry(organ="脊髓", planned_cgy_raw="5000", fractions_raw="33"),),
            beams=(),
            notes=(),
            raw_attributes={},
            start_byte=0,
            end_byte=100,
            start_char=0,
            end_char=80,
        )
        od_res = guard.evaluate_dose_call(od_frame, self.proto, self.proto.version_id)
        item_od = self.jail.jail_guard_rejection("S-CAT", od_frame, od_res)
        self.assertEqual(item_od.category, QuarantineCategory.OVERDOSE_INTERCEPT)

        pol_frame = PendingDoseCallFrame(
            frame_id="F2",
            call_id="POL-1",
            action="DROP_ALL",
            target="PTV",
            dose_cgy_raw="6000",
            fractions_raw="30",
            modality="VMAT",
            gantry_deg_raw="180",
            reirradiation=False,
            protocol_version=self.proto.version_id,
            oar_checks=(),
            beams=(),
            notes=(),
            raw_attributes={},
            start_byte=100,
            end_byte=180,
            start_char=80,
            end_char=150,
        )
        pol_res = guard.evaluate_dose_call(pol_frame, self.proto, self.proto.version_id)
        item_pol = self.jail.jail_guard_rejection("S-CAT", pol_frame, pol_res)
        self.assertEqual(item_pol.category, QuarantineCategory.POLICY_REJECTED)

        counts = self.jail.count_by_category("S-CAT")
        self.assertEqual(counts["OVERDOSE_INTERCEPT"], 1)
        self.assertEqual(counts["POLICY_REJECTED"], 1)

    def test_frozen_half_frame_and_utf8_fault_recorded_with_offsets(self) -> None:
        item_u = self.jail.jail_utf8_fault(
            session_id="S-U8",
            protocol_version=self.proto.version_id,
            fault_code="ORPHAN_CONTINUATION",
            detail="unexpected 0x80",
            raw_hex="80",
            byte_offset=12,
            char_offset=9,
        )
        self.assertEqual(item_u.category, QuarantineCategory.UTF8_CORRUPTION)
        self.assertEqual(item_u.raw_excerpt, "hex:80")

    def test_resync_scanner_handles_missing_marker_gracefully(self) -> None:
        res = self.jail.scan_resync_marker(b"only plain broken bytes <other>", start_pos=4)
        self.assertFalse(res.found_marker)
        self.assertEqual(res.marker_tag, "")
        self.assertEqual(res.discarded_bytes, len(b"only plain broken bytes <other>") - 4)


if __name__ == "__main__":
    unittest.main()
