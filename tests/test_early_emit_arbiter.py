from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from onco_plan_stream.dosimetry_fsm import DosimetryProtocolFsm
from onco_plan_stream.early_emit_arbiter import ArbiterActionKind, EarlyEmitArbiter
from onco_plan_stream.malformed_plan_jail import MalformedPlanJail
from onco_plan_stream.oar_dose_guard import OarDoseGuard
from onco_plan_stream.review_ledger_wal import (
    DosimetryProtocol,
    ReviewLedgerWal,
    SessionStatus,
)
from onco_plan_stream.tag_lex_scanner import TagLexScanner
from onco_plan_stream.utf8_anatomy_decoder import Utf8AnatomyDecoder


class TestEarlyEmitArbiter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_arbiter_")
        self.ledger = ReviewLedgerWal(Path(self._tmp.name) / "arbiter.sqlite3")
        self.proto = self.ledger.ensure_default_protocol()
        self.guard = OarDoseGuard()
        self.jail = MalformedPlanJail(self.ledger)
        self.arbiter = EarlyEmitArbiter(self.ledger, self.guard, self.jail)

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def _parse(self, session_id: str, raw: bytes, flush: bool = True):
        dec = Utf8AnatomyDecoder()
        lex = TagLexScanner()
        fsm = DosimetryProtocolFsm(session_id, self.proto)
        events = fsm.feed_tokens(lex.feed_segment(dec.feed(raw)))
        if flush:
            events.extend(fsm.feed_tokens(lex.feed_segment(dec.flush()) + lex.flush()))
            events.extend(fsm.flush())
        return events

    def test_protocol_rollback_freezes_stale_session_and_blocks_commit(self) -> None:
        self.ledger.create_session("ARB-STALE", "MRN-1", "PLAN-1", self.proto.version_id)
        v2 = DosimetryProtocol(
            version_id="RTOG-2026.2",
            description="v2 upgrade",
            allowed_actions=self.proto.allowed_actions,
            allowed_modalities=self.proto.allowed_modalities,
            max_target_dose_cgy=Decimal("7400"),
            max_single_fraction_cgy=Decimal("1000"),
            min_fractions=1,
            max_fractions=40,
            oar_rules=self.proto.oar_rules,
        )
        _, frozen_ids = self.ledger.publish_protocol(v2, activate=True, reason="upgrade")
        self.assertIn("ARB-STALE", frozen_ids)

        events = self._parse(
            "ARB-STALE",
            b'<dose_call id="DC-STALE" action="SET_TARGET_DOSE" target="PTV" dose_cgy="6000" fractions="30" modality="VMAT"/>',
        )
        batch = self.arbiter.process_events("ARB-STALE", events)
        self.assertEqual(batch.approved_count, 0)
        self.assertEqual(batch.quarantined_count, 1)
        self.assertEqual(batch.receipts[0].action, ArbiterActionKind.DOSE_PLAN_REJECTED)
        self.assertEqual(len(self.ledger.list_committed_events("ARB-STALE")), 0)
        self.assertEqual(self.ledger.get_session("ARB-STALE").status, SessionStatus.FROZEN)

    def test_rationale_early_emits_before_closing_tag_while_dose_buffers(self) -> None:
        self.ledger.create_session("ARB-EARLY", "MRN-2", "PLAN-2", self.proto.version_id)
        dec = Utf8AnatomyDecoder()
        lex = TagLexScanner()
        fsm = DosimetryProtocolFsm("ARB-EARLY", self.proto)

        part1 = '<rationale stage="check">先确认靶区剂量分布。后续补充'.encode("utf-8")
        ev1 = fsm.feed_tokens(lex.feed_segment(dec.feed(part1)))
        res1 = self.arbiter.process_events("ARB-EARLY", ev1)
        self.assertEqual(res1.early_emitted_count, 1)
        self.assertEqual(res1.receipts[0].action, ArbiterActionKind.EARLY_EMIT_RATIONALE)

        part2 = (
            '</rationale><dose_call id="DC-BUF" action="SET_TARGET_DOSE" target="鼻咽GTVnx" '
            'dose_cgy="6600" fractions="30" modality="VMAT">'
        ).encode("utf-8")
        ev2 = fsm.feed_tokens(lex.feed_segment(dec.feed(part2)))
        res2 = self.arbiter.process_events("ARB-EARLY", ev2)
        self.assertEqual(res2.approved_count, 0)

        part3 = b'<oar_check organ="spinal_cord" planned_cgy="4000" fractions="30" /></dose_call>'
        ev3 = fsm.feed_tokens(lex.feed_segment(dec.feed(part3)))
        res3 = self.arbiter.process_events("ARB-EARLY", ev3)
        self.assertEqual(res3.approved_count, 1)
        self.assertEqual(res3.receipts[0].action, ArbiterActionKind.DOSE_PLAN_APPROVED)

    def test_overdose_dose_call_early_intercepted_and_quarantined(self) -> None:
        self.ledger.create_session("ARB-OD", "MRN-3", "PLAN-3", self.proto.version_id)
        raw = (
            '<dose_call id="DC-OD" action="BOOST_PTV" target="鼻咽GTVnx" dose_cgy="7000" '
            'fractions="33" modality="VMAT">'
            '<oar_check organ="脊髓" planned_cgy="5,100" fractions="33" />'
            "</dose_call>"
        ).encode("utf-8")
        batch = self.arbiter.process_events("ARB-OD", self._parse("ARB-OD", raw))
        self.assertEqual(batch.approved_count, 0)
        self.assertEqual(batch.intercepted_count, 1)
        self.assertEqual(batch.receipts[0].action, ArbiterActionKind.OVERDOSE_EARLY_INTERCEPTED)
        self.assertIsNotNone(batch.receipts[0].quarantine_id)
        self.assertEqual(len(self.ledger.list_committed_events("ARB-OD")), 0)

    def test_idempotent_retry_skips_duplicate_commit(self) -> None:
        self.ledger.create_session("ARB-IDEM", "MRN-4", "PLAN-4", self.proto.version_id)
        raw = (
            b'<dose_call id="DC-SAME" action="SET_TARGET_DOSE" target="PTV" '
            b'dose_cgy="6000" fractions="30" modality="IMRT"/>'
        )
        events = self._parse("ARB-IDEM", raw)
        first = self.arbiter.process_events("ARB-IDEM", events)
        second = self.arbiter.process_events("ARB-IDEM", events)
        self.assertEqual(first.receipts[0].action, ArbiterActionKind.DOSE_PLAN_APPROVED)
        self.assertEqual(second.receipts[0].action, ArbiterActionKind.DUPLICATE_SKIPPED)
        self.assertEqual(first.receipts[0].commit_id, second.receipts[0].commit_id)
        self.assertEqual(len(self.ledger.list_committed_events("ARB-IDEM")), 1)

    def test_optimistic_lock_conflict_reported_without_corrupting_ledger(self) -> None:
        self.ledger.create_session("ARB-LOCK", "MRN-5", "PLAN-5", self.proto.version_id)
        raw = (
            b'<dose_call id="DC-LOCK" action="SET_TARGET_DOSE" target="PTV" '
            b'dose_cgy="6000" fractions="30" modality="IMRT"/>'
        )
        batch = self.arbiter.process_events("ARB-LOCK", self._parse("ARB-LOCK", raw), expected_lock_rev=99)
        self.assertEqual(batch.approved_count, 0)
        self.assertEqual(batch.receipts[0].action, ArbiterActionKind.LOCK_CONFLICT)
        self.assertEqual(len(self.ledger.list_committed_events("ARB-LOCK")), 0)

    def test_quarantined_anomaly_does_not_corrupt_subsequent_valid_dose_call(self) -> None:
        self.ledger.create_session("ARB-RECOVER", "MRN-6", "PLAN-6", self.proto.version_id)
        raw = (
            b'<dose_call id="BROKEN" target="bad'
            b'<dose_call id="DC-CLEAN" action="ADD_BEAM_ARC" target="PTV" '
            b'dose_cgy="6000" fractions="30" modality="VMAT">'
            b'<oar_check organ="heart" planned_cgy="2500" fractions="30" />'
            b"</dose_call>"
        )
        batch = self.arbiter.process_events("ARB-RECOVER", self._parse("ARB-RECOVER", raw))
        actions = [r.action for r in batch.receipts]
        self.assertIn(ArbiterActionKind.ANOMALY_QUARANTINED, actions)
        self.assertIn(ArbiterActionKind.DOSE_PLAN_APPROVED, actions)
        self.assertEqual(len(self.ledger.list_committed_events("ARB-RECOVER")), 1)


if __name__ == "__main__":
    unittest.main()
