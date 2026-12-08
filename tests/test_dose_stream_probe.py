from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from onco_plan_stream.dose_stream_probe import DoseStreamProbe, SplitMode


class TestDoseStreamProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = DoseStreamProbe()

    def test_three_way_split_equivalence_bit_for_bit(self) -> None:
        payload = self.probe.build_clinical_sample_stream(seed=9501, frames=4, include_faults=True)
        report = self.probe.verify_three_way_equivalence(payload, seed=9501)
        self.assertTrue(report.ok, report.mismatch_detail)
        self.assertEqual(report.single_byte.digest, report.whole_buffer.digest)
        self.assertEqual(report.random_chunks.digest, report.whole_buffer.digest)
        self.assertEqual(report.single_byte.events, report.whole_buffer.events)
        self.assertEqual(report.random_chunks.events, report.whole_buffer.events)
        self.assertGreater(report.whole_buffer.approved_count, 0)
        self.assertGreater(report.whole_buffer.intercepted_count, 0)

    def test_three_way_equivalence_on_adversarial_bom_and_bad_utf8(self) -> None:
        payload = (
            b"\xef\xbb\xbf"
            + '<rationale stage="check">鼻咽GTVnx-e\u0301 ☢️ 评估。</rationale>'.encode("utf-8")
            + b"<rationale>\x80\xc0\xaf\xed\xa0\x80</rationale>"
            + '<dose_call id="DC-ADV" action="SET_TARGET_DOSE" target="右侧视神经旁PTV" '
            'dose_cgy="6,600" fractions="30" modality="VMAT">'
            '<oar_check organ="右侧视神经" planned_cgy="5,800" fractions="30" />'
            "</dose_call>".encode("utf-8")
            + b'<dose_call id="EOF-CUT" target="\xe8\x84'
        )
        report = self.probe.verify_three_way_equivalence(payload, seed=77)
        self.assertTrue(report.ok, report.mismatch_detail)
        self.assertEqual(report.whole_buffer.intercepted_count, 1)
        self.assertGreaterEqual(len(report.whole_buffer.utf8_diagnostic_offsets), 3)

    def test_benchmark_reports_latency_throughput_and_bounded_memory(self) -> None:
        with tempfile.TemporaryDirectory(prefix="test_bench_") as tmpdir:
            report = self.probe.run_benchmark(items=120, chunk_size=13, data_dir=Path(tmpdir))
        self.assertTrue(report.ok)
        self.assertEqual(report.items, 120)
        self.assertGreater(report.frames_per_sec, 0.0)
        self.assertGreaterEqual(report.p95_ms, report.p50_ms)
        self.assertGreater(report.peak_memory_kib, 0.0)
        self.assertLessEqual(report.peak_session_buffer_bytes, 65536)

    def test_fuzz_suite_passes_all_invariants(self) -> None:
        report = self.probe.run_fuzz_suite(seed=42, iterations=12)
        self.assertTrue(report.ok, f"failures: {report.sample_failures}, checks: {report.invariant_checks}")
        self.assertEqual(report.equivalence_failed, 0)
        self.assertEqual(report.equivalence_passed, 12)
        self.assertTrue(all(report.invariant_checks.values()))

    def test_sample_stream_generator_deterministic_per_seed(self) -> None:
        a = self.probe.build_clinical_sample_stream(seed=123, frames=3, include_faults=True)
        b = self.probe.build_clinical_sample_stream(seed=123, frames=3, include_faults=True)
        self.assertEqual(a, b)
        self.assertGreater(len(a), 200)

    def test_single_byte_split_preserves_chinese_anatomy_spans(self) -> None:
        payload = (
            b"\xef\xbb\xbf"
            + '<dose_call id="DC-CN" action="SET_TARGET_DOSE" target="鼻咽GTVnx" '
            'dose_cgy="6,996" fractions="33" modality="VMAT">'
            '<oar_check organ="脊髓" planned_cgy="4,100" fractions="33" />'
            "</dose_call>".encode("utf-8")
        )
        summary = self.probe.run_isolated_split(payload, SplitMode.SINGLE_BYTE, seed=1)
        self.assertEqual(summary.approved_count, 1)
        ev = summary.events[0]
        self.assertEqual(ev.start_byte, 3)
        self.assertEqual(ev.start_char, 0)
        self.assertEqual(ev.end_byte, len(payload))


if __name__ == "__main__":
    unittest.main()
