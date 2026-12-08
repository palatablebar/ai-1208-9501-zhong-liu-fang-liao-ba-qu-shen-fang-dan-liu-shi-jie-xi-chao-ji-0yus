from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any


class SessionStatus(str, Enum):
    ACTIVE = "ACTIVE"
    FROZEN = "FROZEN"
    CLOSED = "CLOSED"
    CANCELLED = "CANCELLED"


class CommitOutcome(str, Enum):
    COMMITTED = "COMMITTED"
    DUPLICATE_IDEMPOTENT = "DUPLICATE_IDEMPOTENT"
    REJECTED_STALE_VERSION = "REJECTED_STALE_VERSION"
    REJECTED_FROZEN_SESSION = "REJECTED_FROZEN_SESSION"
    CONFLICT_LOCK_REV = "CONFLICT_LOCK_REV"


class LedgerError(Exception):
    """Base error raised by the SQLite WAL review ledger."""


class OptimisticLockError(LedgerError):
    """Raised when an expected optimistic lock revision does not match storage."""


class ProtocolNotFoundError(LedgerError):
    """Raised when a requested dosimetry protocol version is absent."""


class SessionNotFoundError(LedgerError):
    """Raised when a review session identifier cannot be found."""


class StaleProtocolSessionError(LedgerError):
    """Raised when an operation targets a session bound to an inactive protocol."""


@dataclass(frozen=True)
class OarRuleSpec:
    rule_id: str
    organ_key: str
    aliases: tuple[str, ...]
    region: str
    max_point_cgy: Decimal
    max_eqd2_cgy: Decimal
    alpha_beta_gy: Decimal
    priority: int = 100

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "organ_key": self.organ_key,
            "aliases": list(self.aliases),
            "region": self.region,
            "max_point_cgy": str(self.max_point_cgy),
            "max_eqd2_cgy": str(self.max_eqd2_cgy),
            "alpha_beta_gy": str(self.alpha_beta_gy),
            "priority": self.priority,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OarRuleSpec:
        return cls(
            rule_id=str(data["rule_id"]),
            organ_key=str(data["organ_key"]),
            aliases=tuple(str(item) for item in data.get("aliases", ())),
            region=str(data.get("region", "general")),
            max_point_cgy=Decimal(str(data["max_point_cgy"])),
            max_eqd2_cgy=Decimal(str(data["max_eqd2_cgy"])),
            alpha_beta_gy=Decimal(str(data.get("alpha_beta_gy", "3.0"))),
            priority=int(data.get("priority", 100)),
        )


@dataclass(frozen=True)
class DosimetryProtocol:
    version_id: str
    description: str
    allowed_actions: tuple[str, ...]
    allowed_modalities: tuple[str, ...]
    max_target_dose_cgy: Decimal
    max_single_fraction_cgy: Decimal
    min_fractions: int
    max_fractions: int
    oar_rules: tuple[OarRuleSpec, ...]
    reirradiation_factor: Decimal = Decimal("0.75")
    lock_rev: int = 1
    is_active: bool = False
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "version_id": self.version_id,
            "description": self.description,
            "allowed_actions": list(self.allowed_actions),
            "allowed_modalities": list(self.allowed_modalities),
            "max_target_dose_cgy": str(self.max_target_dose_cgy),
            "max_single_fraction_cgy": str(self.max_single_fraction_cgy),
            "min_fractions": self.min_fractions,
            "max_fractions": self.max_fractions,
            "reirradiation_factor": str(self.reirradiation_factor),
            "oar_rules": [rule.to_dict() for rule in self.oar_rules],
            "lock_rev": self.lock_rev,
            "is_active": self.is_active,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        lock_rev: int | None = None,
        is_active: bool | None = None,
        created_at: str | None = None,
    ) -> DosimetryProtocol:
        rules = tuple(OarRuleSpec.from_dict(item) for item in data.get("oar_rules", ()))
        return cls(
            version_id=str(data["version_id"]),
            description=str(data.get("description", "")),
            allowed_actions=tuple(str(item).upper() for item in data.get("allowed_actions", ())),
            allowed_modalities=tuple(str(item).upper() for item in data.get("allowed_modalities", ())),
            max_target_dose_cgy=Decimal(str(data["max_target_dose_cgy"])),
            max_single_fraction_cgy=Decimal(str(data["max_single_fraction_cgy"])),
            min_fractions=int(data.get("min_fractions", 1)),
            max_fractions=int(data.get("max_fractions", 45)),
            oar_rules=rules,
            reirradiation_factor=Decimal(str(data.get("reirradiation_factor", "0.75"))),
            lock_rev=int(data.get("lock_rev", 1)) if lock_rev is None else lock_rev,
            is_active=bool(data.get("is_active", False)) if is_active is None else is_active,
            created_at=str(data.get("created_at", "")) if created_at is None else created_at,
        )


@dataclass(frozen=True)
class ReviewSessionRecord:
    session_id: str
    patient_mrn: str
    plan_uid: str
    bound_protocol_version: str
    version_epoch: int
    status: SessionStatus
    byte_watermark: int
    char_watermark: int
    frame_seq: int
    lock_rev: int
    freeze_reason: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "patient_mrn": self.patient_mrn,
            "plan_uid": self.plan_uid,
            "bound_protocol_version": self.bound_protocol_version,
            "version_epoch": self.version_epoch,
            "status": self.status.value,
            "byte_watermark": self.byte_watermark,
            "char_watermark": self.char_watermark,
            "frame_seq": self.frame_seq,
            "lock_rev": self.lock_rev,
            "freeze_reason": self.freeze_reason,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class CommittedEventRecord:
    commit_id: str
    session_id: str
    frame_id: str
    idempotency_key: str
    event_kind: str
    protocol_version: str
    payload: dict[str, Any]
    start_byte: int
    end_byte: int
    start_char: int
    end_char: int
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "commit_id": self.commit_id,
            "session_id": self.session_id,
            "frame_id": self.frame_id,
            "idempotency_key": self.idempotency_key,
            "event_kind": self.event_kind,
            "protocol_version": self.protocol_version,
            "payload": self.payload,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class QuarantineLedgerRecord:
    entry_id: str
    session_id: str
    protocol_version: str
    reason_code: str
    detail: str
    raw_excerpt: str
    byte_offset: int
    char_offset: int
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "session_id": self.session_id,
            "protocol_version": self.protocol_version,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CommitReceipt:
    outcome: CommitOutcome
    session_id: str
    idempotency_key: str
    commit_id: str | None
    new_lock_rev: int
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome.value,
            "session_id": self.session_id,
            "idempotency_key": self.idempotency_key,
            "commit_id": self.commit_id,
            "new_lock_rev": self.new_lock_rev,
            "detail": self.detail,
        }
