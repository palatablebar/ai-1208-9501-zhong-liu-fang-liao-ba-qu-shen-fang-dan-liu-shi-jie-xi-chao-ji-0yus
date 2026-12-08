from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class LexTokenKind(str, Enum):
    START_TAG = "START_TAG"
    END_TAG = "END_TAG"
    SELF_CLOSE_TAG = "SELF_CLOSE_TAG"
    TEXT = "TEXT"
    LEX_ERROR = "LEX_ERROR"


class LexState(str, Enum):
    DATA = "DATA"
    TEXT_ENTITY = "TEXT_ENTITY"
    TAG_OPEN = "TAG_OPEN"
    TAG_NAME = "TAG_NAME"
    CLOSE_TAG_NAME = "CLOSE_TAG_NAME"
    CLOSE_TAG_SPACE = "CLOSE_TAG_SPACE"
    TAG_SPACE = "TAG_SPACE"
    ATTR_NAME = "ATTR_NAME"
    ATTR_POST_NAME = "ATTR_POST_NAME"
    ATTR_EQ = "ATTR_EQ"
    ATTR_VAL_QUOTED = "ATTR_VAL_QUOTED"
    ATTR_VAL_ESCAPE = "ATTR_VAL_ESCAPE"
    ATTR_VAL_ENTITY = "ATTR_VAL_ENTITY"
    SELF_CLOSE_GT = "SELF_CLOSE_GT"
    BANG_DASH_1 = "BANG_DASH_1"
    BANG_DASH_2 = "BANG_DASH_2"
    COMMENT_BODY = "COMMENT_BODY"
    COMMENT_END_1 = "COMMENT_END_1"
    COMMENT_END_2 = "COMMENT_END_2"
    ERROR_RESYNC = "ERROR_RESYNC"


class LexErrorCode(str, Enum):
    INVALID_TAG_OPEN = "INVALID_TAG_OPEN"
    STRAY_LT_IN_TAG = "STRAY_LT_IN_TAG"
    MALFORMED_CLOSE_TAG = "MALFORMED_CLOSE_TAG"
    ATTR_SYNTAX_ERROR = "ATTR_SYNTAX_ERROR"
    UNCLOSED_ATTR_QUOTE = "UNCLOSED_ATTR_QUOTE"
    MALFORMED_SELF_CLOSE = "MALFORMED_SELF_CLOSE"
    TOKEN_TOO_LONG = "TOKEN_TOO_LONG"
    TRUNCATED_EOF_TOKEN = "TRUNCATED_EOF_TOKEN"
    MALFORMED_COMMENT = "MALFORMED_COMMENT"


@dataclass(frozen=True)
class ScannerConfig:
    max_token_chars: int = 8192
    text_emit_stride: int = 64
    sentence_breaks: tuple[str, ...] = ("\n", "。", "；", "！", "？")


@dataclass(frozen=True, slots=True)
class LexToken:
    kind: LexTokenKind
    name: str
    attributes: tuple[tuple[str, str], ...]
    text: str
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    error_code: LexErrorCode | None = None

    def attr_dict(self) -> dict[str, str]:
        return dict(self.attributes)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "name": self.name,
            "attributes": dict(self.attributes),
            "text": self.text,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "error_code": self.error_code.value if self.error_code else None,
        }
