from __future__ import annotations

import unittest

from onco_plan_stream.dosimetry_fsm import (
    DosimetryProtocolFsm,
    FsmAnomalyCode,
    FsmConfig,
    FsmEventKind,
    FsmState,
)
from onco_plan_stream.review_ledger_wal import load_default_protocol_from_file
from onco_plan_stream.tag_lex_scanner import TagLexScanner
from onco_plan_stream.utf8_anatomy_decoder import Utf8AnatomyDecoder


def _run_fsm(raw: bytes, max_depth: int = 6):
    proto = load_default_protocol_from_file()
    dec = Utf8AnatomyDecoder()
    lex = TagLexScanner()
    fsm = DosimetryProtocolFsm("S-FSM", proto, FsmConfig(max_nesting_depth=max_depth))
    events = []
    for i in range(0, len(raw), 3):
        toks = lex.feed_segment(dec.feed(raw[i : i + 3]))
        events.extend(fsm.feed_tokens(toks))
    end_toks = lex.feed_segment(dec.flush()) + lex.flush()
    events.extend(fsm.feed_tokens(end_toks))
    events.extend(fsm.flush())
    return fsm, events


class TestDosimetryFsm(unittest.TestCase):
    def test_excessive_nesting_and_illegal_transition_resyncs_next_frame(self) -> None:
        raw = (
            b"<n1><n2><n3><n4><n5><n6><n7>overflow</n7></n6></n5></n4></n3></n2></n1>"
            b'<dose_call id="OUTER" action="SET_TARGET_DOSE" target="A">'
            b'<dose_call id="INNER_GOOD" action="SET_TARGET_DOSE" target="PTV1" dose_cgy="6000" fractions="30" modality="VMAT"/>'
        )
        fsm, events = _run_fsm(raw, max_depth=6)
        anomaly_codes = [ev.anomaly.code for ev in events if ev.kind == FsmEventKind.FSM_ANOMALY and ev.anomaly]
        self.assertIn(FsmAnomalyCode.EXCESSIVE_NESTING_DEPTH, anomaly_codes)
        self.assertIn(FsmAnomalyCode.ILLEGAL_NESTED_DOSE_CALL, anomaly_codes)
        candidates = [ev.dose_call for ev in events if ev.kind == FsmEventKind.DOSE_CALL_CANDIDATE and ev.dose_call]
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].call_id, "INNER_GOOD")
        self.assertEqual(fsm.state, FsmState.IDLE)

    def test_rationale_incremental_deltas_and_final_frame(self) -> None:
        raw = (
            '<rationale stage="oar" author="dr_lin">'
            '第一句靶区复核。第二句腮腺评估。'
            '<note ref="DVH-7">Dmean=2500cGy</note>'
            "</rationale>"
        ).encode("utf-8")
        _, events = _run_fsm(raw)
        deltas = [ev for ev in events if ev.kind == FsmEventKind.RATIONALE_DELTA]
        finals = [ev for ev in events if ev.kind == FsmEventKind.RATIONALE_COMPLETE]
        self.assertGreaterEqual(len(deltas), 2)
        self.assertEqual(len(finals), 1)
        assert finals[0].rationale is not None
        self.assertEqual(finals[0].rationale.note_refs, ("DVH-7",))
        self.assertIn("第一句靶区复核。", finals[0].rationale.text)

    def test_dose_call_buffers_oar_checks_and_beams_until_close(self) -> None:
        raw = (
            '<dose_call id="DC-10" action="BOOST_PTV" target="鼻咽GTVnx" dose_cgy="7,000" '
            'fractions="33" modality="VMAT" reirradiation="true">'
            '<oar_check organ="脊髓" planned_cgy="3,100" fractions="33" />'
            '<beam id="ARC-1" mu="220" angle="180" />'
            "<note>boost margin 3mm</note>"
            "</dose_call>"
        ).encode("utf-8")
        _, events = _run_fsm(raw)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.DOSE_CALL_CANDIDATE)
        dc = events[0].dose_call
        assert dc is not None
        self.assertTrue(dc.reirradiation)
        self.assertEqual(len(dc.oar_checks), 1)
        self.assertEqual(len(dc.beams), 1)
        self.assertEqual(dc.notes, ("boost margin 3mm",))

    def test_mismatched_close_tag_recovers_for_subsequent_frame(self) -> None:
        raw = (
            '<dose_call id="BAD" action="HOLD_PLAN" target="T1"></rationale>'
            '<rationale stage="after">recovered。</rationale>'
        ).encode("utf-8")
        _, events = _run_fsm(raw)
        codes = [ev.anomaly.code for ev in events if ev.kind == FsmEventKind.FSM_ANOMALY and ev.anomaly]
        self.assertIn(FsmAnomalyCode.MISMATCHED_CLOSE_TAG, codes)
        finals = [ev for ev in events if ev.kind == FsmEventKind.RATIONALE_COMPLETE]
        self.assertEqual(len(finals), 1)
        assert finals[0].rationale is not None
        self.assertEqual(finals[0].rationale.text, "recovered。")

    def test_eof_flush_reports_truncated_unclosed_dose_call(self) -> None:
        raw = b'<dose_call id="TRUNC-1" action="SET_TARGET_DOSE" target="PTV"><oar_check organ="heart" planned_cgy="2000"/>'
        fsm, events = _run_fsm(raw)
        self.assertFalse(fsm.has_open_frame)
        codes = [ev.anomaly.code for ev in events if ev.kind == FsmEventKind.FSM_ANOMALY and ev.anomaly]
        self.assertEqual(codes, [FsmAnomalyCode.TRUNCATED_EOF_FRAME])

    def test_freeze_uncommitted_emits_stale_half_frame_anomaly(self) -> None:
        proto = load_default_protocol_from_file()
        dec = Utf8AnatomyDecoder()
        lex = TagLexScanner()
        fsm = DosimetryProtocolFsm("S-FRZ", proto)
        raw = b'<dose_call id="OPEN" action="SET_TARGET_DOSE" target="lung">'
        fsm.feed_tokens(lex.feed_segment(dec.feed(raw)))
        self.assertTrue(fsm.has_open_frame)
        frozen_events = fsm.freeze_uncommitted("protocol_rollback_v1")
        self.assertFalse(fsm.has_open_frame)
        self.assertEqual(len(frozen_events), 1)
        assert frozen_events[0].anomaly is not None
        self.assertEqual(frozen_events[0].anomaly.code, FsmAnomalyCode.FROZEN_STALE_HALF_FRAME)


if __name__ == "__main__":
    unittest.main()
