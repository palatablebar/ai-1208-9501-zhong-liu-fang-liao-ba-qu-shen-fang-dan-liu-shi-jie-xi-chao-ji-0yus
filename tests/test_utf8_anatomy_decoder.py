from __future__ import annotations

import unittest

from onco_plan_stream.utf8_anatomy_decoder import (
    Utf8AnatomyDecoder,
    Utf8FaultCode,
    normalize_anatomy_label,
)


class TestUtf8AnatomyDecoder(unittest.TestCase):
    def test_split_cjk_emoji_combining_preserves_char_and_byte_offsets(self) -> None:
        source = "鼻咽GTVnx-e\u0301 ☢️ 左腮腺"
        raw = source.encode("utf-8")

        dec_whole = Utf8AnatomyDecoder()
        seg_whole = dec_whole.feed(raw)
        end_whole = dec_whole.flush()
        units_whole = seg_whole.units + end_whole.units

        dec_byte = Utf8AnatomyDecoder()
        units_byte = []
        for idx in range(len(raw)):
            units_byte.extend(dec_byte.feed(raw[idx : idx + 1]).units)
        units_byte.extend(dec_byte.flush().units)

        self.assertEqual("".join(u.char for u in units_byte), source)
        self.assertEqual(units_byte, list(units_whole))
        self.assertEqual(units_byte[0].char, "鼻")
        self.assertEqual((units_byte[0].start_byte, units_byte[0].end_byte), (0, 3))
        self.assertEqual(units_byte[0].char_offset, 0)
        self.assertEqual(dec_byte.snapshot().combining_count, 1)
        self.assertEqual(normalize_anatomy_label(" 鼻咽  GTVnx-e\u0301 "), "鼻咽 GTVnx-\u00e9")

    def test_bom_stripped_and_invalid_continuation_self_healed(self) -> None:
        raw = b"\xef\xbb\xbf" + "脊髓".encode("utf-8") + b"\x80\xff<dose_call/>"
        dec = Utf8AnatomyDecoder(strip_leading_bom=True)
        seg = dec.feed(raw)
        self.assertTrue(dec.bom_stripped)
        self.assertTrue(seg.bom_stripped)
        self.assertEqual(seg.units[0].char, "脊")
        self.assertEqual(seg.units[0].char_offset, 0)
        self.assertEqual(seg.units[0].start_byte, 3)
        self.assertEqual(seg.text, "脊髓\ufffd\ufffd<dose_call/>")
        self.assertEqual(len(seg.diagnostics), 2)
        self.assertEqual(seg.diagnostics[0].fault_code, Utf8FaultCode.ORPHAN_CONTINUATION)
        self.assertEqual(seg.diagnostics[1].fault_code, Utf8FaultCode.INVALID_LEAD_BYTE)

    def test_split_bom_across_single_bytes_stripped_cleanly(self) -> None:
        raw = b"\xef\xbb\xbf<rationale>ok</rationale>"
        dec = Utf8AnatomyDecoder(strip_leading_bom=True)
        out_units = []
        bom_hits = 0
        for i in range(len(raw)):
            seg = dec.feed(raw[i : i + 1])
            out_units.extend(seg.units)
            if seg.bom_stripped:
                bom_hits += 1
        self.assertEqual(bom_hits, 1)
        self.assertEqual("".join(u.char for u in out_units), "<rationale>ok</rationale>")
        self.assertEqual(out_units[0].char_offset, 0)
        self.assertEqual(out_units[0].start_byte, 3)

    def test_false_bom_prefix_falls_back_without_swallowing_ascii(self) -> None:
        raw = b"\xef\xbb<tag>"
        dec = Utf8AnatomyDecoder(strip_leading_bom=True)
        units = []
        diags = []
        for i in range(len(raw)):
            seg = dec.feed(raw[i : i + 1])
            units.extend(seg.units)
            diags.extend(seg.diagnostics)
        self.assertFalse(dec.bom_stripped)
        self.assertEqual("".join(u.char for u in units), "\ufffd<tag>")
        self.assertEqual(len(diags), 1)
        self.assertEqual(diags[0].fault_code, Utf8FaultCode.TRUNCATED_MULTIBYTE)

    def test_overlong_and_surrogate_sequences_repaired_deterministically(self) -> None:
        raw = b"\xc0\xaf\xed\xa0\x80\xf4\x90\x80\x80OK"
        dec = Utf8AnatomyDecoder()
        seg = dec.feed(raw)
        self.assertTrue(seg.text.endswith("OK"))
        codes = {d.fault_code for d in seg.diagnostics}
        self.assertIn(Utf8FaultCode.OVERLONG_SEQUENCE, codes)
        self.assertIn(Utf8FaultCode.SURROGATE_CODEPOINT, codes)
        self.assertIn(Utf8FaultCode.OUT_OF_RANGE_CODEPOINT, codes)

    def test_eof_truncated_multibyte_emits_diagnostic_and_replacement(self) -> None:
        raw = "脑干".encode("utf-8") + b"\xe8\x84"
        dec = Utf8AnatomyDecoder()
        seg1 = dec.feed(raw)
        seg2 = dec.flush()
        self.assertEqual(seg1.text, "脑干")
        self.assertEqual(seg2.text, "\ufffd")
        self.assertEqual(len(seg2.diagnostics), 1)
        self.assertEqual(seg2.diagnostics[0].fault_code, Utf8FaultCode.EOF_TRUNCATED_SEQUENCE)
        self.assertEqual(seg2.diagnostics[0].byte_offset, 6)


if __name__ == "__main__":
    unittest.main()
