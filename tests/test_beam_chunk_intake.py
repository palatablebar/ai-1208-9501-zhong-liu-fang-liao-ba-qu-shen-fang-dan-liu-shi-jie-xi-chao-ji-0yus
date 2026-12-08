from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from onco_plan_stream.beam_chunk_intake import (
    BackpressureOverflowError,
    BeamChunkIntakeService,
    BoundedRingByteWindow,
    GlobalBudgetExceededError,
    IntakeConfig,
    SessionFrozenError,
)
from onco_plan_stream.review_ledger_wal import ReviewLedgerWal, SessionStatus


class TestBeamChunkIntake(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_intake_")
        self.ledger = ReviewLedgerWal(Path(self._tmp.name) / "intake.sqlite3")
        self.proto = self.ledger.ensure_default_protocol()

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_bounded_buffer_backpressure_and_truncated_eof_quarantine(self) -> None:
        svc = BeamChunkIntakeService(
            self.ledger,
            IntakeConfig(max_session_buffer_bytes=128, global_buffer_budget_bytes=512),
        )
        svc.open_session("S-BP", "MRN-100", "PLAN-100", self.proto.version_id)
        svc.ingest_chunk("S-BP", b"A" * 100)
        with self.assertRaises(BackpressureOverflowError) as ctx:
            svc.ingest_chunk("S-BP", b"B" * 40)
        self.assertEqual(ctx.exception.limit, 128)
        self.assertEqual(ctx.exception.buffered, 100)
        drained = svc.drain_chunk("S-BP", max_bytes=60)
        self.assertEqual(len(drained.data), 60)
        self.assertEqual(drained.remaining_buffered_bytes, 40)
        svc.ingest_chunk("S-BP", b"<dose_call id=\"HALF", eof=True)
        tail = svc.drain_chunk("S-BP")
        self.assertTrue(tail.eof)
        self.assertTrue(tail.data.endswith(b'<dose_call id="HALF'))

    def test_lazy_window_compaction_prevents_unbounded_growth(self) -> None:
        win = BoundedRingByteWindow(max_bytes=128, compact_ratio=0.5)
        for _ in range(30):
            win.append("S-WIN", b"0123456789" * 4)
            out = win.drain(max_bytes=40)
            self.assertEqual(len(out), 40)
        self.assertEqual(win.live_bytes, 0)
        self.assertLessEqual(win.peak_live_bytes, 128)

        win.append("S-WIN", b"x" * 100)
        self.assertEqual(len(win.drain(max_bytes=70)), 70)
        self.assertGreaterEqual(win.compaction_count, 1)
        self.assertEqual(win.live_bytes, 30)

    def test_multi_patient_session_isolation_and_offsets(self) -> None:
        svc = BeamChunkIntakeService(self.ledger)
        svc.open_session("S-P1", "MRN-A", "PLAN-A", self.proto.version_id)
        svc.open_session("S-P2", "MRN-B", "PLAN-B", self.proto.version_id)
        svc.ingest_chunk("S-P1", b"<rationale>A</rationale>")
        svc.ingest_chunk("S-P2", b"<rationale>BBBB</rationale>")

        d1 = svc.drain_chunk("S-P1", max_bytes=10)
        d2 = svc.drain_chunk("S-P2")
        self.assertEqual((d1.start_byte, d1.end_byte), (0, 10))
        self.assertEqual(d2.data, b"<rationale>BBBB</rationale>")
        d1_rest = svc.drain_chunk("S-P1")
        self.assertEqual((d1_rest.start_byte, d1_rest.end_byte), (10, 24))
        self.assertEqual(d1.data + d1_rest.data, b"<rationale>A</rationale>")

    def test_global_buffer_budget_enforced_with_eviction(self) -> None:
        svc = BeamChunkIntakeService(
            self.ledger,
            IntakeConfig(max_session_buffer_bytes=128, global_buffer_budget_bytes=192),
        )
        svc.open_session("S-G1", "MRN-1", "PLAN-1", self.proto.version_id)
        svc.open_session("S-G2", "MRN-2", "PLAN-2", self.proto.version_id)
        svc.ingest_chunk("S-G1", b"1" * 120)
        with self.assertRaises(GlobalBudgetExceededError):
            svc.ingest_chunk("S-G2", b"2" * 100)
        svc.freeze_single_session("S-G1", "manual_evict")
        svc.ingest_chunk("S-G2", b"2" * 100)
        self.assertEqual(svc.global_buffered_bytes, 100)

    def test_frozen_stale_session_blocks_further_chunk_intake(self) -> None:
        svc = BeamChunkIntakeService(self.ledger)
        svc.open_session("S-STALE", "MRN-S", "PLAN-S", self.proto.version_id)
        svc.ingest_chunk("S-STALE", b"<dose_call ")
        leftover, drained = svc.freeze_single_session("S-STALE", "protocol_rollback")
        self.assertEqual(leftover, b"<dose_call ")
        self.assertEqual(drained, 0)
        with self.assertRaises(SessionFrozenError) as ctx:
            svc.ingest_chunk("S-STALE", b'id="1"/>')
        self.assertEqual(ctx.exception.status, SessionStatus.FROZEN)

    def test_session_recovery_from_wal_on_restart(self) -> None:
        svc1 = BeamChunkIntakeService(self.ledger)
        svc1.open_session("S-REC", "MRN-R", "PLAN-R", self.proto.version_id)
        svc2 = BeamChunkIntakeService(self.ledger)
        stats = svc2.ingest_chunk("S-REC", b"<rationale>ok</rationale>")
        self.assertEqual(stats.bound_protocol_version, self.proto.version_id)
        self.assertEqual(stats.buffered_bytes, 25)


if __name__ == "__main__":
    unittest.main()
