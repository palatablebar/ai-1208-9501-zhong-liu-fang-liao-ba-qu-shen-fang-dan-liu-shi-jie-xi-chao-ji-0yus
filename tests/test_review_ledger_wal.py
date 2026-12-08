from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from onco_plan_stream.review_ledger_wal import (
    CommitOutcome,
    DosimetryProtocol,
    OptimisticLockError,
    ReviewLedgerWal,
    SessionStatus,
)


class TestReviewLedgerWal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_wal_")
        self.ledger = ReviewLedgerWal(Path(self._tmp.name) / "wal.sqlite3")
        self.v1 = self.ledger.ensure_default_protocol()

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_optimistic_lock_conflict_and_idempotent_commit_dedup(self) -> None:
        sess = self.ledger.create_session("WAL-S1", "MRN-10", "PLAN-10")
        self.assertEqual(sess.lock_rev, 1)

        r1 = self.ledger.commit_frame_atomic(
            session_id="WAL-S1",
            frame_id="F1",
            idempotency_key="idem-key-001",
            event_kind="DOSE_PLAN_APPROVED",
            payload={"dose": "6600"},
            start_byte=0,
            end_byte=100,
            start_char=0,
            end_char=88,
            expected_lock_rev=1,
        )
        self.assertEqual(r1.outcome, CommitOutcome.COMMITTED)
        self.assertEqual(r1.new_lock_rev, 2)

        # Replay with identical idempotency key deduplicates cleanly
        r_dup = self.ledger.commit_frame_atomic(
            session_id="WAL-S1",
            frame_id="F1",
            idempotency_key="idem-key-001",
            event_kind="DOSE_PLAN_APPROVED",
            payload={"dose": "6600"},
            start_byte=0,
            end_byte=100,
            start_char=0,
            end_char=88,
            expected_lock_rev=1,
        )
        self.assertEqual(r_dup.outcome, CommitOutcome.DUPLICATE_IDEMPOTENT)
        self.assertEqual(r_dup.commit_id, r1.commit_id)

        # Concurrent writer with stale expected_lock_rev=1 is rejected
        r_conflict = self.ledger.commit_frame_atomic(
            session_id="WAL-S1",
            frame_id="F2",
            idempotency_key="idem-key-002",
            event_kind="DOSE_PLAN_APPROVED",
            payload={"dose": "6800"},
            start_byte=100,
            end_byte=200,
            start_char=88,
            end_char=170,
            expected_lock_rev=1,
        )
        self.assertEqual(r_conflict.outcome, CommitOutcome.CONFLICT_LOCK_REV)
        self.assertEqual(len(self.ledger.list_committed_events("WAL-S1")), 1)

    def test_wal_mode_enabled_and_default_protocol_bootstrapped(self) -> None:
        self.assertEqual(self.ledger.get_wal_mode(), "wal")
        active = self.ledger.get_active_protocol()
        self.assertEqual(active.version_id, self.v1.version_id)
        self.assertTrue(active.is_active)

    def test_protocol_publish_and_rollback_freezes_stale_sessions(self) -> None:
        self.ledger.create_session("WAL-V1-S", "MRN-1", "PLAN-1", self.v1.version_id)
        v2 = DosimetryProtocol(
            version_id="RTOG-2026.2",
            description="Revised CNS ceiling",
            allowed_actions=self.v1.allowed_actions,
            allowed_modalities=self.v1.allowed_modalities,
            max_target_dose_cgy=Decimal("7600"),
            max_single_fraction_cgy=Decimal("1000"),
            min_fractions=1,
            max_fractions=40,
            oar_rules=self.v1.oar_rules,
        )
        saved_v2, frozen_on_upgrade = self.ledger.publish_protocol(v2, activate=True)
        self.assertIn("WAL-V1-S", frozen_on_upgrade)
        self.assertEqual(self.ledger.get_session("WAL-V1-S").status, SessionStatus.FROZEN)

        self.ledger.create_session("WAL-V2-S", "MRN-2", "PLAN-2", saved_v2.version_id)
        rolled, frozen_on_rollback = self.ledger.switch_or_rollback_protocol(self.v1.version_id)
        self.assertEqual(rolled.version_id, self.v1.version_id)
        self.assertIn("WAL-V2-S", frozen_on_rollback)
        self.assertEqual(self.ledger.get_session("WAL-V2-S").status, SessionStatus.FROZEN)

    def test_protocol_publish_optimistic_lock_enforced(self) -> None:
        v_bad = DosimetryProtocol(
            version_id="RTOG-BAD-REV",
            description="stale rev write",
            allowed_actions=self.v1.allowed_actions,
            allowed_modalities=self.v1.allowed_modalities,
            max_target_dose_cgy=Decimal("7000"),
            max_single_fraction_cgy=Decimal("1000"),
            min_fractions=1,
            max_fractions=35,
            oar_rules=self.v1.oar_rules,
        )
        with self.assertRaises(OptimisticLockError):
            self.ledger.publish_protocol(v_bad, activate=True, expected_lock_rev=999)

    def test_session_watermark_and_frame_sequence_monotonic(self) -> None:
        self.ledger.create_session("WAL-WM", "MRN-3", "PLAN-3")
        self.ledger.commit_frame_atomic(
            "WAL-WM", "F1", "wm-1", "RATIONALE_COMPLETE", {"t": "a"}, 0, 50, 0, 40
        )
        self.ledger.commit_frame_atomic(
            "WAL-WM", "F2", "wm-2", "DOSE_PLAN_APPROVED", {"t": "b"}, 50, 140, 40, 120
        )
        rec = self.ledger.get_session("WAL-WM")
        self.assertEqual(rec.byte_watermark, 140)
        self.assertEqual(rec.char_watermark, 120)
        self.assertEqual(rec.frame_seq, 2)

    def test_session_cancel_and_close_lifecycle(self) -> None:
        self.ledger.create_session("WAL-CAN", "MRN-4", "PLAN-4")
        cancelled = self.ledger.cancel_session("WAL-CAN", "physicist_retracted")
        self.assertEqual(cancelled.status, SessionStatus.CANCELLED)
        res = self.ledger.commit_frame_atomic(
            "WAL-CAN", "F1", "can-1", "DOSE_PLAN_APPROVED", {}, 0, 20, 0, 20
        )
        self.assertEqual(res.outcome, CommitOutcome.REJECTED_FROZEN_SESSION)

        self.ledger.create_session("WAL-CLS", "MRN-5", "PLAN-5")
        closed = self.ledger.close_session("WAL-CLS", byte_watermark=300, char_watermark=250)
        self.assertEqual(closed.status, SessionStatus.CLOSED)
        self.assertEqual(closed.byte_watermark, 300)


if __name__ == "__main__":
    unittest.main()
