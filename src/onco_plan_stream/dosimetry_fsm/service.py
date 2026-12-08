from __future__ import annotations

from dataclasses import dataclass, field

from onco_plan_stream.review_ledger_wal.contracts import DosimetryProtocol
from onco_plan_stream.tag_lex_scanner.contracts import LexToken, LexTokenKind

from .contracts import (
    BeamArcEntry,
    FsmAnomaly,
    FsmAnomalyCode,
    FsmConfig,
    FsmEvent,
    FsmEventKind,
    FsmState,
    OarCheckEntry,
    PendingDoseCallFrame,
    RationaleSegmentFrame,
)

TOP_LEVEL_TAGS = {"rationale", "dose_call"}
DOSE_CHILD_TAGS = {"oar_check", "beam", "note"}
RATIONALE_CHILD_TAGS = {"note", "span"}


def _parse_bool(raw: str) -> bool:
    return raw.strip().lower() in ("true", "1", "yes", "y")


@dataclass
class _RationaleAcc:
    frame_id: str
    stage: str
    author: str
    start_byte: int
    start_char: int
    chunks: list[str] = field(default_factory=list)
    note_refs: list[str] = field(default_factory=list)
    total_chars: int = 0


@dataclass
class _DoseCallAcc:
    frame_id: str
    attrs: dict[str, str]
    start_byte: int
    start_char: int
    oar_checks: list[OarCheckEntry] = field(default_factory=list)
    beams: list[BeamArcEntry] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    child_text: list[str] = field(default_factory=list)
    active_child_tag: str = ""
    active_child_attrs: dict[str, str] = field(default_factory=dict)


class DosimetryProtocolFsm:
    """Nested XML protocol FSM for incremental rationale early-emit and buffered dose_call assembly."""

    def __init__(
        self,
        session_id: str,
        protocol: DosimetryProtocol,
        config: FsmConfig | None = None,
    ) -> None:
        self._session_id = session_id
        self._protocol = protocol
        self._cfg = config or FsmConfig()
        self._state = FsmState.IDLE
        self._tag_stack: list[str] = []
        self._frame_counter = 0
        self._rationale_acc: _RationaleAcc | None = None
        self._dose_acc: _DoseCallAcc | None = None
        self._last_byte = 0
        self._last_char = 0

    @property
    def state(self) -> FsmState:
        return self._state

    @property
    def protocol_version(self) -> str:
        return self._protocol.version_id

    @property
    def depth(self) -> int:
        return len(self._tag_stack)

    @property
    def has_open_frame(self) -> bool:
        return bool(self._tag_stack) or self._rationale_acc is not None or self._dose_acc is not None

    def _next_frame_id(self, prefix: str) -> str:
        self._frame_counter += 1
        return f"{self._session_id}:{prefix}:{self._frame_counter:04d}"

    def _clear_active_frames(self) -> None:
        self._tag_stack.clear()
        self._rationale_acc = None
        self._dose_acc = None

    def _make_anomaly(
        self,
        code: FsmAnomalyCode,
        detail: str,
        raw_excerpt: str,
        byte_offset: int,
        char_offset: int,
        active_tag: str = "",
    ) -> FsmEvent:
        return FsmEvent(
            kind=FsmEventKind.FSM_ANOMALY,
            protocol_version=self._protocol.version_id,
            anomaly=FsmAnomaly(
                code=code,
                detail=detail,
                raw_excerpt=raw_excerpt[:256],
                byte_offset=byte_offset,
                char_offset=char_offset,
                active_tag=active_tag,
            ),
        )

    def feed_tokens(self, tokens: list[LexToken] | tuple[LexToken, ...]) -> list[FsmEvent]:
        events: list[FsmEvent] = []
        for tok in tokens:
            self._last_byte = max(self._last_byte, tok.end_byte)
            self._last_char = max(self._last_char, tok.end_char)
            self._consume_token(tok, events)
        return events

    def flush(self) -> list[FsmEvent]:
        events: list[FsmEvent] = []
        if self.has_open_frame:
            top_tag = self._tag_stack[-1] if self._tag_stack else "unknown"
            excerpt = self._describe_open_frame()
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.TRUNCATED_EOF_FRAME,
                    detail=f"stream reached EOF with unclosed <{top_tag}> frame",
                    raw_excerpt=excerpt,
                    byte_offset=self._last_byte,
                    char_offset=self._last_char,
                    active_tag=top_tag,
                )
            )
            self._clear_active_frames()
            self._state = FsmState.IDLE
        return events

    def freeze_uncommitted(self, reason: str) -> list[FsmEvent]:
        events: list[FsmEvent] = []
        if self.has_open_frame:
            top_tag = self._tag_stack[-1] if self._tag_stack else "unknown"
            excerpt = self._describe_open_frame()
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.FROZEN_STALE_HALF_FRAME,
                    detail=f"uncommitted <{top_tag}> frozen: {reason}",
                    raw_excerpt=excerpt,
                    byte_offset=self._last_byte,
                    char_offset=self._last_char,
                    active_tag=top_tag,
                )
            )
            self._clear_active_frames()
        self._state = FsmState.IDLE
        return events

    def _describe_open_frame(self) -> str:
        if self._dose_acc is not None:
            attrs = " ".join(f'{k}="{v}"' for k, v in sorted(self._dose_acc.attrs.items()))
            return f"<dose_call {attrs}> (oars={len(self._dose_acc.oar_checks)}, beams={len(self._dose_acc.beams)})"
        if self._rationale_acc is not None:
            body = "".join(self._rationale_acc.chunks)[-120:]
            return f"<rationale>{body}"
        return f"stack={'/'.join(self._tag_stack)}"

    def _consume_token(self, tok: LexToken, events: list[FsmEvent]) -> None:
        if tok.kind == LexTokenKind.LEX_ERROR:
            had_open = self.has_open_frame
            active = self._tag_stack[-1] if self._tag_stack else tok.name
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.LEXER_FAULT,
                    detail=f"lexer error {tok.error_code.value if tok.error_code else 'UNKNOWN'}",
                    raw_excerpt=tok.text or f"<{tok.name}>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=active,
                )
            )
            if had_open:
                self._clear_active_frames()
                self._state = FsmState.RECOVERING
            return

        if self._state == FsmState.RECOVERING:
            if tok.kind in (LexTokenKind.START_TAG, LexTokenKind.SELF_CLOSE_TAG) and tok.name in TOP_LEVEL_TAGS:
                self._clear_active_frames()
                self._state = FsmState.IDLE
            else:
                return

        if tok.kind == LexTokenKind.START_TAG:
            self._handle_start_tag(tok, events)
        elif tok.kind == LexTokenKind.SELF_CLOSE_TAG:
            self._handle_self_close_tag(tok, events)
        elif tok.kind == LexTokenKind.END_TAG:
            self._handle_end_tag(tok, events)
        elif tok.kind == LexTokenKind.TEXT:
            self._handle_text(tok, events)

    def _handle_start_tag(self, tok: LexToken, events: list[FsmEvent]) -> None:
        if len(self._tag_stack) + 1 > self._cfg.max_nesting_depth:
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.EXCESSIVE_NESTING_DEPTH,
                    detail=f"tag <{tok.name}> exceeds max_nesting_depth={self._cfg.max_nesting_depth}",
                    raw_excerpt=f"{'/'.join(self._tag_stack)}/{tok.name}",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            self._clear_active_frames()
            self._state = FsmState.RECOVERING
            return

        if self._state == FsmState.IDLE:
            if tok.name == "rationale":
                attrs = tok.attr_dict()
                self._tag_stack.append("rationale")
                self._rationale_acc = _RationaleAcc(
                    frame_id=self._next_frame_id("RAT"),
                    stage=attrs.get("stage", "clinical_review"),
                    author=attrs.get("author", "physicist"),
                    start_byte=tok.start_byte,
                    start_char=tok.start_char,
                )
                self._state = FsmState.IN_RATIONALE
                return
            if tok.name == "dose_call":
                self._tag_stack.append("dose_call")
                self._dose_acc = _DoseCallAcc(
                    frame_id=self._next_frame_id("DC"),
                    attrs=tok.attr_dict(),
                    start_byte=tok.start_byte,
                    start_char=tok.start_char,
                )
                self._state = FsmState.IN_DOSE_CALL
                return
            self._tag_stack.append(tok.name)
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.UNEXPECTED_TAG,
                    detail=f"unexpected top-level tag <{tok.name}>",
                    raw_excerpt=f"<{tok.name}>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            return

        if self._state in (FsmState.IN_RATIONALE, FsmState.IN_RATIONALE_NOTE):
            if tok.name in RATIONALE_CHILD_TAGS:
                self._tag_stack.append(tok.name)
                if self._rationale_acc is not None:
                    ref = tok.attr_dict().get("ref", "")
                    if ref:
                        self._rationale_acc.note_refs.append(ref)
                self._state = FsmState.IN_RATIONALE_NOTE
                return
            if tok.name in TOP_LEVEL_TAGS:
                events.append(
                    self._make_anomaly(
                        code=FsmAnomalyCode.ILLEGAL_NESTED_DOSE_CALL,
                        detail=f"top-level <{tok.name}> opened before </rationale>",
                        raw_excerpt=self._describe_open_frame(),
                        byte_offset=tok.start_byte,
                        char_offset=tok.start_char,
                        active_tag=tok.name,
                    )
                )
                self._clear_active_frames()
                self._state = FsmState.IDLE
                self._handle_start_tag(tok, events)
                return
            self._tag_stack.append(tok.name)
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.UNEXPECTED_TAG,
                    detail=f"unexpected nested tag <{tok.name}> inside rationale",
                    raw_excerpt=f"<{tok.name}>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            return

        if self._state in (FsmState.IN_DOSE_CALL, FsmState.IN_DOSE_CHILD):
            if tok.name == "dose_call":
                events.append(
                    self._make_anomaly(
                        code=FsmAnomalyCode.ILLEGAL_NESTED_DOSE_CALL,
                        detail="nested <dose_call> detected before closing outer frame",
                        raw_excerpt=self._describe_open_frame(),
                        byte_offset=tok.start_byte,
                        char_offset=tok.start_char,
                        active_tag="dose_call",
                    )
                )
                self._clear_active_frames()
                self._state = FsmState.IDLE
                self._handle_start_tag(tok, events)
                return
            if tok.name in DOSE_CHILD_TAGS and self._dose_acc is not None:
                self._tag_stack.append(tok.name)
                self._dose_acc.active_child_tag = tok.name
                self._dose_acc.active_child_attrs = tok.attr_dict()
                self._dose_acc.child_text.clear()
                self._state = FsmState.IN_DOSE_CHILD
                return
            self._tag_stack.append(tok.name)
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.UNEXPECTED_TAG,
                    detail=f"disallowed child <{tok.name}> inside <dose_call>",
                    raw_excerpt=f"<{tok.name}>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            return

    def _handle_self_close_tag(self, tok: LexToken, events: list[FsmEvent]) -> None:
        if self._state != FsmState.IDLE and tok.name in TOP_LEVEL_TAGS:
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.ILLEGAL_NESTED_DOSE_CALL,
                    detail=f"self-closing top-level <{tok.name}/> opened before closing outer frame",
                    raw_excerpt=self._describe_open_frame(),
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            self._clear_active_frames()
            self._state = FsmState.IDLE
            self._handle_self_close_tag(tok, events)
            return

        if self._state == FsmState.IDLE:
            if tok.name == "dose_call":
                acc = _DoseCallAcc(
                    frame_id=self._next_frame_id("DC"),
                    attrs=tok.attr_dict(),
                    start_byte=tok.start_byte,
                    start_char=tok.start_char,
                )
                events.append(self._finalize_dose_call(acc, tok.end_byte, tok.end_char))
                return
            if tok.name == "rationale":
                attrs = tok.attr_dict()
                frame = RationaleSegmentFrame(
                    frame_id=self._next_frame_id("RAT"),
                    stage=attrs.get("stage", "clinical_review"),
                    author=attrs.get("author", "physicist"),
                    text="",
                    note_refs=(),
                    start_byte=tok.start_byte,
                    end_byte=tok.end_byte,
                    start_char=tok.start_char,
                    end_char=tok.end_char,
                    is_final=True,
                )
                events.append(
                    FsmEvent(
                        kind=FsmEventKind.RATIONALE_COMPLETE,
                        protocol_version=self._protocol.version_id,
                        rationale=frame,
                    )
                )
                return
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.UNEXPECTED_TAG,
                    detail=f"unexpected self-closing tag <{tok.name}/>",
                    raw_excerpt=f"<{tok.name}/>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            return

        if self._state == FsmState.IN_DOSE_CALL and self._dose_acc is not None:
            self._attach_dose_child(tok.name, tok.attr_dict(), "", tok, events)
            return

        if self._state in (FsmState.IN_RATIONALE, FsmState.IN_RATIONALE_NOTE) and tok.name in RATIONALE_CHILD_TAGS:
            ref = tok.attr_dict().get("ref", "")
            if ref and self._rationale_acc is not None:
                self._rationale_acc.note_refs.append(ref)
            return

        events.append(
            self._make_anomaly(
                code=FsmAnomalyCode.UNEXPECTED_TAG,
                detail=f"unexpected self-closing <{tok.name}/> in state {self._state.value}",
                raw_excerpt=f"<{tok.name}/>",
                byte_offset=tok.start_byte,
                char_offset=tok.start_char,
                active_tag=tok.name,
            )
        )

    def _attach_dose_child(
        self,
        tag_name: str,
        attrs: dict[str, str],
        inner_text: str,
        tok: LexToken,
        events: list[FsmEvent],
    ) -> None:
        assert self._dose_acc is not None
        total_children = len(self._dose_acc.oar_checks) + len(self._dose_acc.beams) + len(self._dose_acc.notes)
        if total_children >= self._cfg.max_children_per_call:
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.EXCESSIVE_NESTING_DEPTH,
                    detail=f"dose_call exceeded max_children_per_call={self._cfg.max_children_per_call}",
                    raw_excerpt=self._describe_open_frame(),
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tag_name,
                )
            )
            return
        if tag_name == "oar_check":
            self._dose_acc.oar_checks.append(
                OarCheckEntry(
                    organ=attrs.get("organ", ""),
                    planned_cgy_raw=attrs.get("planned_cgy", attrs.get("dose_cgy", "")),
                    fractions_raw=attrs.get("fractions", ""),
                    metric=attrs.get("metric", "Dmax"),
                )
            )
        elif tag_name == "beam":
            self._dose_acc.beams.append(
                BeamArcEntry(
                    beam_id=attrs.get("id", f"B{len(self._dose_acc.beams) + 1}"),
                    mu_raw=attrs.get("mu", "0"),
                    angle_raw=attrs.get("angle", "0"),
                    energy=attrs.get("energy", "6MV"),
                )
            )
        elif tag_name == "note":
            cleaned = inner_text.strip()
            if cleaned:
                self._dose_acc.notes.append(cleaned)
        else:
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.UNEXPECTED_TAG,
                    detail=f"unsupported dose_call child <{tag_name}>",
                    raw_excerpt=f"<{tag_name}>",
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tag_name,
                )
            )

    def _handle_end_tag(self, tok: LexToken, events: list[FsmEvent]) -> None:
        if not self._tag_stack or self._tag_stack[-1] != tok.name:
            expected = self._tag_stack[-1] if self._tag_stack else "NONE"
            events.append(
                self._make_anomaly(
                    code=FsmAnomalyCode.MISMATCHED_CLOSE_TAG,
                    detail=f"closing </{tok.name}> does not match open <{expected}>",
                    raw_excerpt=self._describe_open_frame(),
                    byte_offset=tok.start_byte,
                    char_offset=tok.start_char,
                    active_tag=tok.name,
                )
            )
            self._clear_active_frames()
            self._state = FsmState.IDLE
            return

        self._tag_stack.pop()
        if tok.name == "rationale" and self._rationale_acc is not None:
            acc = self._rationale_acc
            self._rationale_acc = None
            self._state = FsmState.IDLE
            frame = RationaleSegmentFrame(
                frame_id=acc.frame_id,
                stage=acc.stage,
                author=acc.author,
                text="".join(acc.chunks),
                note_refs=tuple(acc.note_refs),
                start_byte=acc.start_byte,
                end_byte=tok.end_byte,
                start_char=acc.start_char,
                end_char=tok.end_char,
                is_final=True,
            )
            events.append(
                FsmEvent(
                    kind=FsmEventKind.RATIONALE_COMPLETE,
                    protocol_version=self._protocol.version_id,
                    rationale=frame,
                )
            )
            return

        if tok.name in RATIONALE_CHILD_TAGS and self._rationale_acc is not None:
            self._state = FsmState.IN_RATIONALE if len(self._tag_stack) == 1 else FsmState.IN_RATIONALE_NOTE
            return

        if tok.name == "dose_call" and self._dose_acc is not None:
            acc = self._dose_acc
            self._dose_acc = None
            self._state = FsmState.IDLE
            events.append(self._finalize_dose_call(acc, tok.end_byte, tok.end_char))
            return

        if tok.name in DOSE_CHILD_TAGS and self._dose_acc is not None:
            child_attrs = dict(self._dose_acc.active_child_attrs)
            child_text = "".join(self._dose_acc.child_text)
            self._dose_acc.active_child_tag = ""
            self._dose_acc.active_child_attrs.clear()
            self._dose_acc.child_text.clear()
            self._attach_dose_child(tok.name, child_attrs, child_text, tok, events)
            self._state = FsmState.IN_DOSE_CALL
            return

        if not self._tag_stack:
            self._state = FsmState.IDLE

    def _handle_text(self, tok: LexToken, events: list[FsmEvent]) -> None:
        if self._state in (FsmState.IN_RATIONALE, FsmState.IN_RATIONALE_NOTE) and self._rationale_acc is not None:
            if not tok.text:
                return
            remaining = self._cfg.max_rationale_chars - self._rationale_acc.total_chars
            if remaining <= 0:
                return
            piece = tok.text[:remaining]
            self._rationale_acc.chunks.append(piece)
            self._rationale_acc.total_chars += len(piece)
            if piece.strip():
                delta_frame = RationaleSegmentFrame(
                    frame_id=self._rationale_acc.frame_id,
                    stage=self._rationale_acc.stage,
                    author=self._rationale_acc.author,
                    text=piece,
                    note_refs=tuple(self._rationale_acc.note_refs),
                    start_byte=tok.start_byte,
                    end_byte=tok.end_byte,
                    start_char=tok.start_char,
                    end_char=tok.end_char,
                    is_final=False,
                )
                events.append(
                    FsmEvent(
                        kind=FsmEventKind.RATIONALE_DELTA,
                        protocol_version=self._protocol.version_id,
                        rationale=delta_frame,
                    )
                )
        elif self._state == FsmState.IN_DOSE_CHILD and self._dose_acc is not None:
            self._dose_acc.child_text.append(tok.text)

    def _finalize_dose_call(self, acc: _DoseCallAcc, end_byte: int, end_char: int) -> FsmEvent:
        attrs = acc.attrs
        call_id = attrs.get("id", acc.frame_id)
        frame = PendingDoseCallFrame(
            frame_id=acc.frame_id,
            call_id=call_id,
            action=attrs.get("action", "").strip().upper(),
            target=attrs.get("target", "").strip(),
            dose_cgy_raw=attrs.get("dose_cgy", "").strip(),
            fractions_raw=attrs.get("fractions", "").strip(),
            modality=attrs.get("modality", "").strip().upper(),
            gantry_deg_raw=attrs.get("gantry_deg", "0").strip(),
            reirradiation=_parse_bool(attrs.get("reirradiation", "false")),
            protocol_version=self._protocol.version_id,
            oar_checks=tuple(acc.oar_checks),
            beams=tuple(acc.beams),
            notes=tuple(acc.notes),
            raw_attributes=dict(attrs),
            start_byte=acc.start_byte,
            end_byte=end_byte,
            start_char=acc.start_char,
            end_char=end_char,
        )
        return FsmEvent(
            kind=FsmEventKind.DOSE_CALL_CANDIDATE,
            protocol_version=self._protocol.version_id,
            dose_call=frame,
        )
