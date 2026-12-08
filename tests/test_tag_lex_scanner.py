from __future__ import annotations

import unittest

from onco_plan_stream.tag_lex_scanner import (
    LexErrorCode,
    LexTokenKind,
    ScannerConfig,
    TagLexScanner,
)
from onco_plan_stream.utf8_anatomy_decoder import Utf8AnatomyDecoder


def _lex_with_step(raw: bytes, step: int, cfg: ScannerConfig | None = None):
    dec = Utf8AnatomyDecoder()
    lex = TagLexScanner(cfg)
    tokens = []
    for pos in range(0, len(raw), step):
        seg = dec.feed(raw[pos : pos + step])
        tokens.extend(lex.feed_segment(seg))
    tokens.extend(lex.feed_segment(dec.flush()))
    tokens.extend(lex.flush())
    return tokens


class TestTagLexScanner(unittest.TestCase):
    def test_single_byte_vs_whole_buffer_token_equivalence(self) -> None:
        raw = (
            '<rationale stage="plan_check">鼻咽GTVnx 剂量确认。第二句说明。</rationale>'
            '<dose_call id="DC-1" target="鼻咽GTVnx" dose_cgy="6,996">'
            '<oar_check organ="脊髓" planned_cgy="4,100" />'
            "</dose_call>"
        ).encode("utf-8")
        toks_1 = _lex_with_step(raw, 1)
        toks_7 = _lex_with_step(raw, 7)
        toks_all = _lex_with_step(raw, len(raw))
        self.assertEqual(toks_1, toks_all)
        self.assertEqual(toks_7, toks_all)

    def test_escaped_quotes_and_xml_entities_across_chunk_splits(self) -> None:
        raw = (
            '<dose_call id="DC-Q" target="Left &amp; Right \\"PTV\\" &lt;boost&gt;" '
            "note='O&#x27;Brien&#39;s margin'>A &amp; B &lt; 4500</dose_call>"
        ).encode("utf-8")
        toks = _lex_with_step(raw, 1)
        start = toks[0]
        self.assertEqual(start.kind, LexTokenKind.START_TAG)
        attrs = start.attr_dict()
        self.assertEqual(attrs["target"], 'Left & Right "PTV" <boost>')
        self.assertEqual(attrs["note"], "O'Brien's margin")
        text_tok = next(t for t in toks if t.kind == LexTokenKind.TEXT)
        self.assertEqual(text_tok.text, "A & B < 4500")

    def test_cjk_anatomy_attribute_values_and_self_closing_tags(self) -> None:
        raw = '<oar_check organ="右侧视神经" planned_cgy="4,950" metric="D0.03cc"/>'.encode("utf-8")
        toks = _lex_with_step(raw, 2)
        self.assertEqual(len(toks), 1)
        self.assertEqual(toks[0].kind, LexTokenKind.SELF_CLOSE_TAG)
        self.assertEqual(toks[0].name, "oar_check")
        self.assertEqual(toks[0].attr_dict()["organ"], "右侧视神经")
        self.assertEqual(toks[0].start_byte, 0)
        self.assertEqual(toks[0].end_byte, len(raw))

    def test_unclosed_attribute_quote_resyncs_to_next_tag(self) -> None:
        raw = b'<dose_call id="BROKEN><dose_call id="GOOD" target="PTV"/>'
        toks = _lex_with_step(raw, 1)
        self.assertEqual(toks[0].kind, LexTokenKind.LEX_ERROR)
        self.assertEqual(toks[0].error_code, LexErrorCode.UNCLOSED_ATTR_QUOTE)
        self.assertEqual(toks[1].kind, LexTokenKind.SELF_CLOSE_TAG)
        self.assertEqual(toks[1].attr_dict()["id"], "GOOD")

    def test_xml_comments_ignored_across_boundaries(self) -> None:
        raw = b"<!-- physicist internal note -- ignored --><rationale>ok</rationale>"
        toks = _lex_with_step(raw, 1)
        kinds = [t.kind for t in toks]
        self.assertEqual(kinds, [LexTokenKind.START_TAG, LexTokenKind.TEXT, LexTokenKind.END_TAG])
        self.assertEqual(toks[1].text, "ok")

    def test_truncated_eof_tag_emits_lex_error_and_token_limit_enforced(self) -> None:
        raw_trunc = b'<dose_call id="HALF" target="spinal'
        toks = _lex_with_step(raw_trunc, 3)
        self.assertEqual(len(toks), 1)
        self.assertEqual(toks[0].kind, LexTokenKind.LEX_ERROR)
        self.assertEqual(toks[0].error_code, LexErrorCode.TRUNCATED_EOF_TOKEN)

        raw_long = b'<dose_call id="' + (b"x" * 80) + b'"/><rationale>ok</rationale>'
        toks_long = _lex_with_step(raw_long, 5, cfg=ScannerConfig(max_token_chars=32))
        self.assertEqual(toks_long[0].kind, LexTokenKind.LEX_ERROR)
        self.assertEqual(toks_long[0].error_code, LexErrorCode.TOKEN_TOO_LONG)
        self.assertTrue(any(t.kind == LexTokenKind.START_TAG and t.name == "rationale" for t in toks_long))


if __name__ == "__main__":
    unittest.main()
