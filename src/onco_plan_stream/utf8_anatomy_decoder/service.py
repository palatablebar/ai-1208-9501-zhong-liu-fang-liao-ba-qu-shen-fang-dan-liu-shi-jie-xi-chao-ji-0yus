from __future__ import annotations

import unicodedata

from .contracts import (
    DecodedCharUnit,
    DecodedSegment,
    DecoderSnapshot,
    Utf8Diagnostic,
    Utf8FaultCode,
)

REPLACEMENT_CHAR = "\ufffd"
UTF8_BOM = (0xEF, 0xBB, 0xBF)


def normalize_anatomy_label(raw_label: str) -> str:
    """Normalize anatomical target/OAR strings without altering semantic characters."""
    nfc = unicodedata.normalize("NFC", raw_label)
    collapsed = " ".join(nfc.strip().split())
    return collapsed


class Utf8AnatomyDecoder:
    """Incremental RFC 3629 UTF-8 decoder with BOM stripping, exact byte/char spans, and self-healing."""

    def __init__(self, strip_leading_bom: bool = True) -> None:
        self._strip_leading_bom = strip_leading_bom
        self._bom_state = 0 if strip_leading_bom else 3
        self._bom_pending: list[tuple[int, int]] = []
        self._bom_stripped = False

        self._seq_bytes: list[int] = []
        self._seq_start_byte = 0
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF

        self._bytes_consumed = 0
        self._char_offset = 0
        self._repaired_count = 0
        self._combining_count = 0

    @property
    def byte_offset(self) -> int:
        return self._bytes_consumed

    @property
    def char_offset(self) -> int:
        return self._char_offset

    @property
    def bom_stripped(self) -> bool:
        return self._bom_stripped

    def snapshot(self) -> DecoderSnapshot:
        return DecoderSnapshot(
            byte_offset=self._bytes_consumed,
            char_offset=self._char_offset,
            pending_bytes=len(self._seq_bytes) + len(self._bom_pending),
            bom_stripped=self._bom_stripped,
            repaired_count=self._repaired_count,
            combining_count=self._combining_count,
        )

    def feed(self, chunk: bytes | bytearray | memoryview) -> DecodedSegment:
        start_byte = self._bytes_consumed
        start_char = self._char_offset
        units: list[DecodedCharUnit] = []
        diagnostics: list[Utf8Diagnostic] = []
        bom_stripped_here = False
        unit_cls = DecodedCharUnit
        append_unit = units.append

        for raw_byte in bytes(chunk):
            pos = self._bytes_consumed
            self._bytes_consumed += 1
            if self._bom_state == 3:
                if self._expected_len == 0 and raw_byte <= 0x7F:
                    c_off = self._char_offset
                    self._char_offset = c_off + 1
                    append_unit(unit_cls(chr(raw_byte), c_off, pos, pos + 1, False))
                    continue
                self._consume_utf8_byte(raw_byte, pos, units, diagnostics)
            else:
                if raw_byte == UTF8_BOM[self._bom_state]:
                    self._bom_pending.append((raw_byte, pos))
                    self._bom_state += 1
                    if self._bom_state == 3:
                        self._bom_pending.clear()
                        self._bom_stripped = True
                        bom_stripped_here = True
                    continue
                deferred = list(self._bom_pending)
                self._bom_pending.clear()
                self._bom_state = 3
                for prev_byte, prev_pos in deferred:
                    self._consume_utf8_byte(prev_byte, prev_pos, units, diagnostics)
                self._consume_utf8_byte(raw_byte, pos, units, diagnostics)

        text = "".join(unit.char for unit in units)
        return DecodedSegment(
            text=text,
            units=tuple(units),
            start_byte=start_byte,
            end_byte=self._bytes_consumed,
            start_char=start_char,
            end_char=self._char_offset,
            bom_stripped=bom_stripped_here,
            diagnostics=tuple(diagnostics),
        )

    def flush(self) -> DecodedSegment:
        start_byte = self._bytes_consumed
        start_char = self._char_offset
        units: list[DecodedCharUnit] = []
        diagnostics: list[Utf8Diagnostic] = []

        if self._bom_state < 3:
            deferred = list(self._bom_pending)
            self._bom_pending.clear()
            self._bom_state = 3
            for prev_byte, prev_pos in deferred:
                self._consume_utf8_byte(prev_byte, prev_pos, units, diagnostics)

        if self._seq_bytes:
            self._emit_repair(
                fault_code=Utf8FaultCode.EOF_TRUNCATED_SEQUENCE,
                start_byte=self._seq_start_byte,
                end_byte=self._bytes_consumed,
                bad_bytes=self._seq_bytes,
                detail=f"truncated {self._expected_len}-byte UTF-8 sequence at EOF",
                units=units,
                diagnostics=diagnostics,
            )
            self._reset_sequence()

        text = "".join(unit.char for unit in units)
        return DecodedSegment(
            text=text,
            units=tuple(units),
            start_byte=start_byte,
            end_byte=self._bytes_consumed,
            start_char=start_char,
            end_char=self._char_offset,
            bom_stripped=False,
            diagnostics=tuple(diagnostics),
        )

    def _reset_sequence(self) -> None:
        self._seq_bytes.clear()
        self._expected_len = 0
        self._lower_bound = 0x80
        self._upper_bound = 0xBF

    def _emit_char(
        self,
        char: str,
        start_byte: int,
        end_byte: int,
        units: list[DecodedCharUnit],
        was_repaired: bool = False,
    ) -> None:
        if unicodedata.combining(char) != 0:
            self._combining_count += 1
        units.append(
            DecodedCharUnit(
                char=char,
                char_offset=self._char_offset,
                start_byte=start_byte,
                end_byte=end_byte,
                was_repaired=was_repaired,
            )
        )
        self._char_offset += 1

    def _emit_repair(
        self,
        fault_code: Utf8FaultCode,
        start_byte: int,
        end_byte: int,
        bad_bytes: list[int],
        detail: str,
        units: list[DecodedCharUnit],
        diagnostics: list[Utf8Diagnostic],
    ) -> None:
        self._repaired_count += 1
        raw_hex = " ".join(f"{b:02x}" for b in bad_bytes)
        diagnostics.append(
            Utf8Diagnostic(
                fault_code=fault_code,
                byte_offset=start_byte,
                char_offset=self._char_offset,
                raw_hex=raw_hex,
                detail=detail,
            )
        )
        self._emit_char(REPLACEMENT_CHAR, start_byte, end_byte, units, was_repaired=True)

    def _classify_bound_violation(self, lead_byte: int, second_byte: int) -> Utf8FaultCode:
        if lead_byte == 0xE0 and second_byte < 0xA0:
            return Utf8FaultCode.OVERLONG_SEQUENCE
        if lead_byte == 0xED and second_byte > 0x9F:
            return Utf8FaultCode.SURROGATE_CODEPOINT
        if lead_byte == 0xF0 and second_byte < 0x90:
            return Utf8FaultCode.OVERLONG_SEQUENCE
        if lead_byte == 0xF4 and second_byte > 0x8F:
            return Utf8FaultCode.OUT_OF_RANGE_CODEPOINT
        return Utf8FaultCode.TRUNCATED_MULTIBYTE

    def _consume_utf8_byte(
        self,
        byte_val: int,
        pos: int,
        units: list[DecodedCharUnit],
        diagnostics: list[Utf8Diagnostic],
    ) -> None:
        if self._expected_len == 0:
            self._start_new_sequence(byte_val, pos, units, diagnostics)
            return

        if self._lower_bound <= byte_val <= self._upper_bound:
            self._seq_bytes.append(byte_val)
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            if len(self._seq_bytes) == self._expected_len:
                codepoint = self._decode_codepoint(self._seq_bytes)
                start_byte = self._seq_start_byte
                self._reset_sequence()
                self._emit_char(chr(codepoint), start_byte, pos + 1, units, was_repaired=False)
            return

        lead_byte = self._seq_bytes[0]
        if len(self._seq_bytes) == 1 and 0x80 <= byte_val <= 0xBF:
            fault = self._classify_bound_violation(lead_byte, byte_val)
            detail = f"invalid second byte 0x{byte_val:02x} for lead 0x{lead_byte:02x}"
        else:
            fault = Utf8FaultCode.TRUNCATED_MULTIBYTE
            detail = f"sequence interrupted before {self._expected_len} bytes completed"

        bad_seq = list(self._seq_bytes)
        bad_start = self._seq_start_byte
        self._reset_sequence()
        self._emit_repair(
            fault_code=fault,
            start_byte=bad_start,
            end_byte=pos,
            bad_bytes=bad_seq,
            detail=detail,
            units=units,
            diagnostics=diagnostics,
        )
        self._start_new_sequence(byte_val, pos, units, diagnostics)

    def _start_new_sequence(
        self,
        byte_val: int,
        pos: int,
        units: list[DecodedCharUnit],
        diagnostics: list[Utf8Diagnostic],
    ) -> None:
        if byte_val <= 0x7F:
            self._emit_char(chr(byte_val), pos, pos + 1, units, was_repaired=False)
            return
        if 0xC2 <= byte_val <= 0xDF:
            self._seq_bytes = [byte_val]
            self._seq_start_byte = pos
            self._expected_len = 2
            self._lower_bound = 0x80
            self._upper_bound = 0xBF
            return
        if 0xE0 <= byte_val <= 0xEF:
            self._seq_bytes = [byte_val]
            self._seq_start_byte = pos
            self._expected_len = 3
            self._lower_bound = 0xA0 if byte_val == 0xE0 else 0x80
            self._upper_bound = 0x9F if byte_val == 0xED else 0xBF
            return
        if 0xF0 <= byte_val <= 0xF4:
            self._seq_bytes = [byte_val]
            self._seq_start_byte = pos
            self._expected_len = 4
            self._lower_bound = 0x90 if byte_val == 0xF0 else 0x80
            self._upper_bound = 0x8F if byte_val == 0xF4 else 0xBF
            return

        if 0x80 <= byte_val <= 0xBF:
            fault = Utf8FaultCode.ORPHAN_CONTINUATION
            detail = f"unexpected continuation byte 0x{byte_val:02x}"
        elif byte_val in (0xC0, 0xC1):
            fault = Utf8FaultCode.OVERLONG_SEQUENCE
            detail = f"overlong 2-byte lead 0x{byte_val:02x}"
        else:
            fault = Utf8FaultCode.INVALID_LEAD_BYTE
            detail = f"illegal UTF-8 lead byte 0x{byte_val:02x}"

        self._emit_repair(
            fault_code=fault,
            start_byte=pos,
            end_byte=pos + 1,
            bad_bytes=[byte_val],
            detail=detail,
            units=units,
            diagnostics=diagnostics,
        )

    @staticmethod
    def _decode_codepoint(seq: list[int]) -> int:
        length = len(seq)
        if length == 2:
            return ((seq[0] & 0x1F) << 6) | (seq[1] & 0x3F)
        if length == 3:
            return ((seq[0] & 0x0F) << 12) | ((seq[1] & 0x3F) << 6) | (seq[2] & 0x3F)
        return (
            ((seq[0] & 0x07) << 18)
            | ((seq[1] & 0x3F) << 12)
            | ((seq[2] & 0x3F) << 6)
            | (seq[3] & 0x3F)
        )
