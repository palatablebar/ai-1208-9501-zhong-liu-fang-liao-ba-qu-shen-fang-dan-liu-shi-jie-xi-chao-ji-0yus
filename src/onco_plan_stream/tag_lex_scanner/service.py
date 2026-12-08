from __future__ import annotations

from onco_plan_stream.utf8_anatomy_decoder.contracts import DecodedCharUnit, DecodedSegment

from .contracts import (
    LexErrorCode,
    LexState,
    LexToken,
    LexTokenKind,
    ScannerConfig,
)

NAMED_ENTITIES: dict[str, str] = {
    "lt": "<",
    "gt": ">",
    "amp": "&",
    "quot": '"',
    "apos": "'",
}

ESCAPE_MAP: dict[str, str] = {
    '"': '"',
    "'": "'",
    "\\": "\\",
    "n": "\n",
    "t": "\t",
    "r": "\r",
}


def _is_name_start(ch: str) -> bool:
    return ch.isalpha() or ch == "_"


def _is_name_char(ch: str) -> bool:
    return ch.isalnum() or ch in ("_", "-", ":", ".")


def _decode_entity(body: str) -> str | None:
    if body in NAMED_ENTITIES:
        return NAMED_ENTITIES[body]
    if body.startswith("#x") or body.startswith("#X"):
        hex_part = body[2:]
        if hex_part and len(hex_part) <= 6 and all(c in "0123456789abcdefABCDEF" for c in hex_part):
            val = int(hex_part, 16)
            if 0 < val <= 0x10FFFF and not (0xD800 <= val <= 0xDFFF):
                return chr(val)
    elif body.startswith("#"):
        dec_part = body[1:]
        if dec_part and len(dec_part) <= 7 and dec_part.isdigit():
            val = int(dec_part, 10)
            if 0 < val <= 0x10FFFF and not (0xD800 <= val <= 0xDFFF):
                return chr(val)
    return None


class TagLexScanner:
    """Chunk-boundary-invariant incremental XML lexer with attribute escape and entity handling."""

    def __init__(self, config: ScannerConfig | None = None) -> None:
        self._cfg = config or ScannerConfig()
        self._sentence_breaks = frozenset(self._cfg.sentence_breaks)
        self._max_token_chars = self._cfg.max_token_chars
        self._text_emit_stride = self._cfg.text_emit_stride
        self._state = LexState.DATA
        self._text_chars: list[str] = []
        self._text_start_byte = 0
        self._text_end_byte = 0
        self._text_start_char = 0
        self._text_end_char = 0

        self._entity_buf: list[str] = []
        self._entity_start_byte = 0
        self._entity_start_char = 0

        self._tag_name: list[str] = []
        self._tag_start_byte = 0
        self._tag_start_char = 0
        self._attrs: list[tuple[str, str]] = []
        self._attr_name: list[str] = []
        self._attr_val: list[str] = []
        self._quote_char = '"'
        self._raw_tag_excerpt: list[str] = []
        self._last_byte = 0
        self._last_char = 0

    @property
    def state(self) -> LexState:
        return self._state

    def feed_segment(self, segment: DecodedSegment) -> list[LexToken]:
        tokens: list[LexToken] = []
        step = self._step
        for unit in segment.units:
            step(unit, tokens)
        return tokens

    def feed_units(self, units: list[DecodedCharUnit] | tuple[DecodedCharUnit, ...]) -> list[LexToken]:
        tokens: list[LexToken] = []
        step = self._step
        for unit in units:
            step(unit, tokens)
        return tokens

    def flush(self) -> list[LexToken]:
        tokens: list[LexToken] = []
        if self._state == LexState.TEXT_ENTITY:
            literal = "&" + "".join(self._entity_buf)
            self._append_text(literal, self._entity_start_byte, self._last_byte, self._entity_start_char, self._last_char)
            self._entity_buf.clear()
            self._state = LexState.DATA

        if self._state == LexState.DATA:
            self._flush_text(tokens)
            return tokens

        excerpt = "".join(self._raw_tag_excerpt)[:256]
        tokens.append(
            LexToken(
                kind=LexTokenKind.LEX_ERROR,
                name="".join(self._tag_name).lower(),
                attributes=tuple(self._attrs),
                text=excerpt,
                start_byte=self._tag_start_byte,
                end_byte=self._last_byte,
                start_char=self._tag_start_char,
                end_char=self._last_char,
                error_code=LexErrorCode.TRUNCATED_EOF_TOKEN,
            )
        )
        self._reset_tag_buffers()
        self._state = LexState.DATA
        return tokens

    def _reset_tag_buffers(self) -> None:
        self._tag_name.clear()
        self._attrs.clear()
        self._attr_name.clear()
        self._attr_val.clear()
        self._entity_buf.clear()
        self._raw_tag_excerpt.clear()

    def _append_text(self, text: str, start_b: int, end_b: int, start_c: int, end_c: int) -> None:
        if not self._text_chars:
            self._text_start_byte = start_b
            self._text_start_char = start_c
        self._text_chars.append(text)
        self._text_end_byte = end_b
        self._text_end_char = end_c

    def _flush_text(self, tokens: list[LexToken]) -> None:
        if not self._text_chars:
            return
        body = "".join(self._text_chars)
        tokens.append(
            LexToken(
                kind=LexTokenKind.TEXT,
                name="",
                attributes=(),
                text=body,
                start_byte=self._text_start_byte,
                end_byte=self._text_end_byte,
                start_char=self._text_start_char,
                end_char=self._text_end_char,
            )
        )
        self._text_chars.clear()

    def _emit_lex_error(self, code: LexErrorCode, end_unit: DecodedCharUnit, tokens: list[LexToken]) -> None:
        tokens.append(
            LexToken(
                kind=LexTokenKind.LEX_ERROR,
                name="".join(self._tag_name).lower(),
                attributes=tuple(self._attrs),
                text="".join(self._raw_tag_excerpt)[:256],
                start_byte=self._tag_start_byte,
                end_byte=end_unit.end_byte,
                start_char=self._tag_start_char,
                end_char=end_unit.char_offset + 1,
                error_code=code,
            )
        )
        self._reset_tag_buffers()

    def _begin_tag_open(self, unit: DecodedCharUnit) -> None:
        self._reset_tag_buffers()
        self._tag_start_byte = unit.start_byte
        self._tag_start_char = unit.char_offset
        self._raw_tag_excerpt.append(unit.char)
        self._state = LexState.TAG_OPEN

    def _record_raw(self, ch: str) -> None:
        if len(self._raw_tag_excerpt) < 300:
            self._raw_tag_excerpt.append(ch)

    def _step(self, unit: DecodedCharUnit, tokens: list[LexToken]) -> None:
        ch = unit.char
        self._last_byte = unit.end_byte
        self._last_char = unit.char_offset + 1
        state = self._state

        if state is LexState.DATA:
            if ch == "<":
                if self._text_chars:
                    self._flush_text(tokens)
                self._begin_tag_open(unit)
            elif ch == "&":
                self._entity_buf.clear()
                self._entity_start_byte = unit.start_byte
                self._entity_start_char = unit.char_offset
                self._state = LexState.TEXT_ENTITY
            else:
                if not self._text_chars:
                    self._text_start_byte = unit.start_byte
                    self._text_start_char = unit.char_offset
                self._text_chars.append(ch)
                self._text_end_byte = unit.end_byte
                self._text_end_char = unit.char_offset + 1
                if ch in self._sentence_breaks or len(self._text_chars) >= self._text_emit_stride:
                    self._flush_text(tokens)
            return

        if state is LexState.ATTR_VAL_QUOTED:
            if len(self._raw_tag_excerpt) < 300:
                self._raw_tag_excerpt.append(ch)
            if ch == self._quote_char:
                self._attrs.append(("".join(self._attr_name).lower(), "".join(self._attr_val)))
                self._attr_name.clear()
                self._attr_val.clear()
                self._state = LexState.TAG_SPACE
            elif ch == "\\":
                self._state = LexState.ATTR_VAL_ESCAPE
            elif ch == "&":
                self._entity_buf.clear()
                self._state = LexState.ATTR_VAL_ENTITY
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.UNCLOSED_ATTR_QUOTE, unit, tokens)
                self._begin_tag_open(unit)
            else:
                if len(self._attr_val) >= self._max_token_chars:
                    self._emit_lex_error(LexErrorCode.TOKEN_TOO_LONG, unit, tokens)
                    self._state = LexState.ERROR_RESYNC
                else:
                    self._attr_val.append(ch)
            return

        if state is LexState.ATTR_NAME:
            if len(self._raw_tag_excerpt) < 300:
                self._raw_tag_excerpt.append(ch)
            if ch == "=":
                self._state = LexState.ATTR_EQ
            elif ch.isalnum() or ch in ("_", "-", ":", "."):
                if len(self._attr_name) >= self._max_token_chars:
                    self._emit_lex_error(LexErrorCode.TOKEN_TOO_LONG, unit, tokens)
                    self._state = LexState.ERROR_RESYNC
                else:
                    self._attr_name.append(ch)
            elif ch.isspace():
                self._state = LexState.ATTR_POST_NAME
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.TAG_NAME:
            if len(self._raw_tag_excerpt) < 300:
                self._raw_tag_excerpt.append(ch)
            if ch.isalnum() or ch in ("_", "-", ":", "."):
                if len(self._tag_name) >= self._max_token_chars:
                    self._emit_lex_error(LexErrorCode.TOKEN_TOO_LONG, unit, tokens)
                    self._state = LexState.ERROR_RESYNC
                else:
                    self._tag_name.append(ch)
            elif ch == " " or ch.isspace():
                self._state = LexState.TAG_SPACE
            elif ch == ">":
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.START_TAG,
                        name="".join(self._tag_name).lower(),
                        attributes=(),
                        text="",
                        start_byte=self._tag_start_byte,
                        end_byte=unit.end_byte,
                        start_char=self._tag_start_char,
                        end_char=unit.char_offset + 1,
                    )
                )
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "/":
                self._state = LexState.SELF_CLOSE_GT
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.STRAY_LT_IN_TAG, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.INVALID_TAG_OPEN, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.TAG_SPACE:
            if len(self._raw_tag_excerpt) < 300:
                self._raw_tag_excerpt.append(ch)
            if ch == " " or ch.isspace():
                return
            if ch == ">":
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.START_TAG,
                        name="".join(self._tag_name).lower(),
                        attributes=tuple(self._attrs),
                        text="",
                        start_byte=self._tag_start_byte,
                        end_byte=unit.end_byte,
                        start_char=self._tag_start_char,
                        end_char=unit.char_offset + 1,
                    )
                )
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "/":
                self._state = LexState.SELF_CLOSE_GT
            elif ch.isalpha() or ch == "_":
                self._attr_name = [ch]
                self._attr_val.clear()
                self._state = LexState.ATTR_NAME
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.STRAY_LT_IN_TAG, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.TEXT_ENTITY:
            if ch == ";":
                decoded = _decode_entity("".join(self._entity_buf))
                out = decoded if decoded is not None else "&" + "".join(self._entity_buf) + ";"
                self._entity_buf.clear()
                self._append_text(out, self._entity_start_byte, unit.end_byte, self._entity_start_char, unit.char_offset + 1)
                self._state = LexState.DATA
                if len(self._text_chars) >= self._text_emit_stride:
                    self._flush_text(tokens)
            elif (ch.isalnum() or ch == "#") and len(self._entity_buf) < 12:
                self._entity_buf.append(ch)
            else:
                literal = "&" + "".join(self._entity_buf)
                self._entity_buf.clear()
                self._append_text(literal, self._entity_start_byte, unit.start_byte, self._entity_start_char, unit.char_offset)
                self._state = LexState.DATA
                self._step(unit, tokens)
            return

        self._record_raw(ch)

        if state is LexState.TAG_OPEN:
            if ch == "/":
                self._state = LexState.CLOSE_TAG_NAME
            elif ch == "!":
                self._state = LexState.BANG_DASH_1
            elif _is_name_start(ch):
                self._tag_name.append(ch)
                self._state = LexState.TAG_NAME
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.STRAY_LT_IN_TAG, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.INVALID_TAG_OPEN, unit, tokens)
                self._state = LexState.DATA
            return

        if state is LexState.CLOSE_TAG_NAME:
            if _is_name_char(ch):
                self._tag_name.append(ch)
            elif ch == ">" and self._tag_name:
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.END_TAG,
                        name="".join(self._tag_name).lower(),
                        attributes=(),
                        text="",
                        start_byte=self._tag_start_byte,
                        end_byte=unit.end_byte,
                        start_char=self._tag_start_char,
                        end_char=unit.char_offset + 1,
                    )
                )
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch.isspace() and self._tag_name:
                self._state = LexState.CLOSE_TAG_SPACE
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.MALFORMED_CLOSE_TAG, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.MALFORMED_CLOSE_TAG, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.ATTR_EQ:
            if ch == '"' or ch == "'":
                self._quote_char = ch
                self._attr_val.clear()
                self._state = LexState.ATTR_VAL_QUOTED
            elif ch.isspace():
                return
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.SELF_CLOSE_GT:
            if ch == ">":
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.SELF_CLOSE_TAG,
                        name="".join(self._tag_name).lower(),
                        attributes=tuple(self._attrs),
                        text="",
                        start_byte=self._tag_start_byte,
                        end_byte=unit.end_byte,
                        start_char=self._tag_start_char,
                        end_char=unit.char_offset + 1,
                    )
                )
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.MALFORMED_SELF_CLOSE, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.MALFORMED_SELF_CLOSE, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.BANG_DASH_1:
            if ch == "-":
                self._state = LexState.BANG_DASH_2
            else:
                self._emit_lex_error(LexErrorCode.MALFORMED_COMMENT, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.BANG_DASH_2:
            if ch == "-":
                self._state = LexState.COMMENT_BODY
            else:
                self._emit_lex_error(LexErrorCode.MALFORMED_COMMENT, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.COMMENT_BODY:
            if ch == "-":
                self._state = LexState.COMMENT_END_1
            return

        if state is LexState.COMMENT_END_1:
            if ch == "-":
                self._state = LexState.COMMENT_END_2
            else:
                self._state = LexState.COMMENT_BODY
            return

        if state is LexState.COMMENT_END_2:
            if ch == ">":
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "-":
                self._state = LexState.COMMENT_END_2
            else:
                self._state = LexState.COMMENT_BODY
            return

        if state is LexState.CLOSE_TAG_SPACE:
            if ch.isspace():
                return
            if ch == ">":
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.END_TAG,
                        name="".join(self._tag_name).lower(),
                        attributes=(),
                        text="",
                        start_byte=self._tag_start_byte,
                        end_byte=unit.end_byte,
                        start_char=self._tag_start_char,
                        end_char=unit.char_offset + 1,
                    )
                )
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.MALFORMED_CLOSE_TAG, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.MALFORMED_CLOSE_TAG, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.ATTR_POST_NAME:
            if ch.isspace():
                return
            if ch == "=":
                self._state = LexState.ATTR_EQ
            elif ch == "<":
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._begin_tag_open(unit)
            else:
                self._emit_lex_error(LexErrorCode.ATTR_SYNTAX_ERROR, unit, tokens)
                self._state = LexState.ERROR_RESYNC
            return

        if state is LexState.ATTR_VAL_ESCAPE:
            self._attr_val.append(ESCAPE_MAP.get(ch, ch))
            self._state = LexState.ATTR_VAL_QUOTED
            return

        if state is LexState.ATTR_VAL_ENTITY:
            if ch == ";":
                decoded = _decode_entity("".join(self._entity_buf))
                out = decoded if decoded is not None else "&" + "".join(self._entity_buf) + ";"
                self._entity_buf.clear()
                self._attr_val.append(out)
                self._state = LexState.ATTR_VAL_QUOTED
            elif (ch.isalnum() or ch == "#") and len(self._entity_buf) < 12:
                self._entity_buf.append(ch)
            else:
                self._attr_val.append("&" + "".join(self._entity_buf))
                self._entity_buf.clear()
                self._state = LexState.ATTR_VAL_QUOTED
                self._step(unit, tokens)
            return

        if state is LexState.ERROR_RESYNC:
            if ch == ">":
                self._reset_tag_buffers()
                self._state = LexState.DATA
            elif ch == "<":
                self._begin_tag_open(unit)
