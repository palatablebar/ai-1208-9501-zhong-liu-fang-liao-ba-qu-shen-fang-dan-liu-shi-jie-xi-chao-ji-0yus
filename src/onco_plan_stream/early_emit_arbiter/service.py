from __future__ import annotations

from onco_plan_stream.dosimetry_fsm.contracts import (
    FsmEvent,
    FsmEventKind,
    PendingDoseCallFrame,
    RationaleSegmentFrame,
)
from onco_plan_stream.malformed_plan_jail.service import MalformedPlanJail
from onco_plan_stream.oar_dose_guard.contracts import GuardVerdictKind
from onco_plan_stream.oar_dose_guard.service import OarDoseGuard
from onco_plan_stream.review_ledger_wal.contracts import (
    CommitOutcome,
    DosimetryProtocol,
    ReviewSessionRecord,
    SessionStatus,
)
from onco_plan_stream.review_ledger_wal.service import ReviewLedgerWal

from .contracts import ArbiterActionKind, ArbiterBatchResult, ArbiterReceipt


class EarlyEmitArbiter:
    """Dual-path clinical arbiter: incremental early-emit for rationale vs buffered safety gate for dose_call."""

    def __init__(
        self,
        ledger: ReviewLedgerWal,
        guard: OarDoseGuard,
        jail: MalformedPlanJail,
    ) -> None:
        self._ledger = ledger
        self._guard = guard
        self._jail = jail

    def process_events(
        self,
        session_id: str,
        events: list[FsmEvent] | tuple[FsmEvent, ...],
        idempotency_prefix: str = "",
        expected_lock_rev: int | None = None,
    ) -> ArbiterBatchResult:
        if not events:
            return ArbiterBatchResult(
                session_id=session_id,
                protocol_version="",
                receipts=(),
                early_emitted_count=0,
                approved_count=0,
                intercepted_count=0,
                quarantined_count=0,
            )
        session = self._ledger.get_session(session_id)
        bound_protocol = self._ledger.get_protocol(session.bound_protocol_version)
        meta = self._ledger.get_meta_state()
        active_version = str(meta.get("active_protocol_version", ""))

        receipts: list[ArbiterReceipt] = []
        early_emitted = 0
        approved = 0
        intercepted = 0
        quarantined = 0
        next_expected_rev = expected_lock_rev

        for event in events:
            if event.kind == FsmEventKind.RATIONALE_DELTA and event.rationale is not None:
                receipt = self._handle_rationale_delta(
                    session=session,
                    active_version=active_version,
                    frame=event.rationale,
                )
                receipts.append(receipt)
                if receipt.action == ArbiterActionKind.EARLY_EMIT_RATIONALE:
                    early_emitted += 1
                else:
                    quarantined += 1
                continue

            if event.kind == FsmEventKind.RATIONALE_COMPLETE and event.rationale is not None:
                receipt, next_expected_rev = self._handle_rationale_complete(
                    session=session,
                    frame=event.rationale,
                    idempotency_prefix=idempotency_prefix,
                    expected_lock_rev=next_expected_rev,
                )
                receipts.append(receipt)
                if receipt.action == ArbiterActionKind.ANOMALY_QUARANTINED:
                    quarantined += 1
                continue

            if event.kind == FsmEventKind.DOSE_CALL_CANDIDATE and event.dose_call is not None:
                receipt, next_expected_rev = self._handle_dose_call(
                    session=session,
                    bound_protocol=bound_protocol,
                    active_version=active_version,
                    frame=event.dose_call,
                    idempotency_prefix=idempotency_prefix,
                    expected_lock_rev=next_expected_rev,
                )
                receipts.append(receipt)
                if receipt.action == ArbiterActionKind.DOSE_PLAN_APPROVED:
                    approved += 1
                elif receipt.action == ArbiterActionKind.OVERDOSE_EARLY_INTERCEPTED:
                    intercepted += 1
                    quarantined += 1
                elif receipt.action == ArbiterActionKind.DOSE_PLAN_REJECTED:
                    quarantined += 1
                continue

            if event.kind == FsmEventKind.FSM_ANOMALY and event.anomaly is not None:
                q_item = self._jail.jail_fsm_anomaly(
                    session_id=session_id,
                    protocol_version=session.bound_protocol_version,
                    anomaly=event.anomaly,
                )
                quarantined += 1
                receipts.append(
                    ArbiterReceipt(
                        action=ArbiterActionKind.ANOMALY_QUARANTINED,
                        session_id=session_id,
                        frame_id="",
                        call_id="",
                        protocol_version=session.bound_protocol_version,
                        commit_id=None,
                        quarantine_id=q_item.entry_id,
                        idempotency_key="",
                        start_byte=event.anomaly.byte_offset,
                        end_byte=event.anomaly.byte_offset,
                        start_char=event.anomaly.char_offset,
                        end_char=event.anomaly.char_offset,
                        summary=f"quarantined {event.anomaly.code.value}: {event.anomaly.detail}",
                        payload=q_item.to_dict(),
                    )
                )

        return ArbiterBatchResult(
            session_id=session_id,
            protocol_version=session.bound_protocol_version,
            receipts=tuple(receipts),
            early_emitted_count=early_emitted,
            approved_count=approved,
            intercepted_count=intercepted,
            quarantined_count=quarantined,
        )

    def _handle_rationale_delta(
        self,
        session: ReviewSessionRecord,
        active_version: str,
        frame: RationaleSegmentFrame,
    ) -> ArbiterReceipt:
        if session.status in (SessionStatus.FROZEN, SessionStatus.CANCELLED) or (
            active_version and session.bound_protocol_version != active_version
        ):
            reason = (
                f"stale_rationale_blocked:{session.bound_protocol_version}!=active:{active_version}"
                if active_version and session.bound_protocol_version != active_version
                else f"session_{session.status.value.lower()}"
            )
            q_item = self._jail.jail_frozen_half_frame(
                session_id=session.session_id,
                protocol_version=session.bound_protocol_version,
                raw_excerpt=frame.text,
                byte_offset=frame.start_byte,
                char_offset=frame.start_char,
                reason=reason,
            )
            return ArbiterReceipt(
                action=ArbiterActionKind.ANOMALY_QUARANTINED,
                session_id=session.session_id,
                frame_id=frame.frame_id,
                call_id="",
                protocol_version=session.bound_protocol_version,
                commit_id=None,
                quarantine_id=q_item.entry_id,
                idempotency_key="",
                start_byte=frame.start_byte,
                end_byte=frame.end_byte,
                start_char=frame.start_char,
                end_char=frame.end_char,
                summary=reason,
                payload=q_item.to_dict(),
            )
        return ArbiterReceipt(
            action=ArbiterActionKind.EARLY_EMIT_RATIONALE,
            session_id=session.session_id,
            frame_id=frame.frame_id,
            call_id="",
            protocol_version=session.bound_protocol_version,
            commit_id=None,
            quarantine_id=None,
            idempotency_key="",
            start_byte=frame.start_byte,
            end_byte=frame.end_byte,
            start_char=frame.start_char,
            end_char=frame.end_char,
            summary=frame.text[:80],
            payload=frame.to_dict(),
        )

    def _handle_rationale_complete(
        self,
        session: ReviewSessionRecord,
        frame: RationaleSegmentFrame,
        idempotency_prefix: str,
        expected_lock_rev: int | None,
    ) -> tuple[ArbiterReceipt, int | None]:
        idem_key = f"{idempotency_prefix}{session.session_id}:rat:{frame.start_byte}:{frame.end_byte}"
        commit = self._ledger.commit_frame_atomic(
            session_id=session.session_id,
            frame_id=frame.frame_id,
            idempotency_key=idem_key,
            event_kind="RATIONALE_COMPLETE",
            payload=frame.to_dict(),
            start_byte=frame.start_byte,
            end_byte=frame.end_byte,
            start_char=frame.start_char,
            end_char=frame.end_char,
            expected_lock_rev=expected_lock_rev,
            require_active_version=True,
        )
        next_rev = commit.new_lock_rev if expected_lock_rev is not None else None
        if commit.outcome == CommitOutcome.COMMITTED:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.FINAL_RATIONALE_COMMITTED,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id="",
                    protocol_version=session.bound_protocol_version,
                    commit_id=commit.commit_id,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary="rationale committed to WAL",
                    payload=frame.to_dict(),
                ),
                next_rev,
            )
        if commit.outcome == CommitOutcome.DUPLICATE_IDEMPOTENT:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.DUPLICATE_SKIPPED,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id="",
                    protocol_version=session.bound_protocol_version,
                    commit_id=commit.commit_id,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=commit.detail,
                    payload=commit.to_dict(),
                ),
                next_rev,
            )
        if commit.outcome == CommitOutcome.CONFLICT_LOCK_REV:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.LOCK_CONFLICT,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id="",
                    protocol_version=session.bound_protocol_version,
                    commit_id=None,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=commit.detail,
                    payload=commit.to_dict(),
                ),
                next_rev,
            )
        q_item = self._jail.jail_frozen_half_frame(
            session_id=session.session_id,
            protocol_version=session.bound_protocol_version,
            raw_excerpt=frame.text,
            byte_offset=frame.start_byte,
            char_offset=frame.start_char,
            reason=commit.detail,
        )
        return (
            ArbiterReceipt(
                action=ArbiterActionKind.ANOMALY_QUARANTINED,
                session_id=session.session_id,
                frame_id=frame.frame_id,
                call_id="",
                protocol_version=session.bound_protocol_version,
                commit_id=None,
                quarantine_id=q_item.entry_id,
                idempotency_key=idem_key,
                start_byte=frame.start_byte,
                end_byte=frame.end_byte,
                start_char=frame.start_char,
                end_char=frame.end_char,
                summary=commit.detail,
                payload=q_item.to_dict(),
            ),
            next_rev,
        )

    def _handle_dose_call(
        self,
        session: ReviewSessionRecord,
        bound_protocol: DosimetryProtocol,
        active_version: str,
        frame: PendingDoseCallFrame,
        idempotency_prefix: str,
        expected_lock_rev: int | None,
    ) -> tuple[ArbiterReceipt, int | None]:
        guard_result = self._guard.evaluate_dose_call(
            frame=frame,
            bound_protocol=bound_protocol,
            active_protocol_version=active_version or None,
        )
        idem_key = f"{idempotency_prefix}{session.session_id}:dc:{frame.call_id}:{frame.start_byte}"

        if not guard_result.approved:
            q_item = self._jail.jail_guard_rejection(
                session_id=session.session_id,
                frame=frame,
                result=guard_result,
            )
            action = (
                ArbiterActionKind.OVERDOSE_EARLY_INTERCEPTED
                if guard_result.verdict == GuardVerdictKind.INTERCEPTED_OVERDOSE
                else ArbiterActionKind.DOSE_PLAN_REJECTED
            )
            return (
                ArbiterReceipt(
                    action=action,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id=frame.call_id,
                    protocol_version=bound_protocol.version_id,
                    commit_id=None,
                    quarantine_id=q_item.entry_id,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=" | ".join(guard_result.violations) or guard_result.verdict.value,
                    payload=guard_result.to_dict(),
                ),
                expected_lock_rev,
            )

        commit_payload = {
            "dose_call": frame.to_dict(),
            "guard": guard_result.to_dict(),
        }
        commit = self._ledger.commit_frame_atomic(
            session_id=session.session_id,
            frame_id=frame.frame_id,
            idempotency_key=idem_key,
            event_kind="DOSE_PLAN_APPROVED",
            payload=commit_payload,
            start_byte=frame.start_byte,
            end_byte=frame.end_byte,
            start_char=frame.start_char,
            end_char=frame.end_char,
            expected_lock_rev=expected_lock_rev,
            require_active_version=True,
        )
        next_rev = commit.new_lock_rev if expected_lock_rev is not None else None
        if commit.outcome == CommitOutcome.COMMITTED:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.DOSE_PLAN_APPROVED,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id=frame.call_id,
                    protocol_version=bound_protocol.version_id,
                    commit_id=commit.commit_id,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=f"approved {frame.action} {guard_result.target_normalized} ({guard_result.total_dose_cgy} cGy/{guard_result.fractions}fx)",
                    payload=commit_payload,
                ),
                next_rev,
            )
        if commit.outcome == CommitOutcome.DUPLICATE_IDEMPOTENT:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.DUPLICATE_SKIPPED,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id=frame.call_id,
                    protocol_version=bound_protocol.version_id,
                    commit_id=commit.commit_id,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=commit.detail,
                    payload=commit.to_dict(),
                ),
                next_rev,
            )
        if commit.outcome == CommitOutcome.CONFLICT_LOCK_REV:
            return (
                ArbiterReceipt(
                    action=ArbiterActionKind.LOCK_CONFLICT,
                    session_id=session.session_id,
                    frame_id=frame.frame_id,
                    call_id=frame.call_id,
                    protocol_version=bound_protocol.version_id,
                    commit_id=None,
                    quarantine_id=None,
                    idempotency_key=idem_key,
                    start_byte=frame.start_byte,
                    end_byte=frame.end_byte,
                    start_char=frame.start_char,
                    end_char=frame.end_char,
                    summary=commit.detail,
                    payload=commit.to_dict(),
                ),
                next_rev,
            )
        q_item = self._jail.jail_frozen_half_frame(
            session_id=session.session_id,
            protocol_version=bound_protocol.version_id,
            raw_excerpt=f"<dose_call id={frame.call_id!r} target={frame.target!r}>",
            byte_offset=frame.start_byte,
            char_offset=frame.start_char,
            reason=commit.detail,
        )
        return (
            ArbiterReceipt(
                action=ArbiterActionKind.DOSE_PLAN_REJECTED,
                session_id=session.session_id,
                frame_id=frame.frame_id,
                call_id=frame.call_id,
                protocol_version=bound_protocol.version_id,
                commit_id=None,
                quarantine_id=q_item.entry_id,
                idempotency_key=idem_key,
                start_byte=frame.start_byte,
                end_byte=frame.end_byte,
                start_char=frame.start_char,
                end_char=frame.end_char,
                summary=commit.detail,
                payload=q_item.to_dict(),
            ),
            next_rev,
        )

    def freeze_stale_session_frames(
        self,
        session_id: str,
        protocol_version: str,
        raw_leftover: bytes,
        fsm_events: list[FsmEvent],
        byte_offset: int,
        char_offset: int,
        reason: str,
    ) -> list[ArbiterReceipt]:
        receipts: list[ArbiterReceipt] = []
        for event in fsm_events:
            if event.anomaly is not None:
                q_item = self._jail.jail_fsm_anomaly(
                    session_id=session_id,
                    protocol_version=protocol_version,
                    anomaly=event.anomaly,
                )
                receipts.append(
                    ArbiterReceipt(
                        action=ArbiterActionKind.ANOMALY_QUARANTINED,
                        session_id=session_id,
                        frame_id="",
                        call_id="",
                        protocol_version=protocol_version,
                        commit_id=None,
                        quarantine_id=q_item.entry_id,
                        idempotency_key="",
                        start_byte=event.anomaly.byte_offset,
                        end_byte=event.anomaly.byte_offset,
                        start_char=event.anomaly.char_offset,
                        end_char=event.anomaly.char_offset,
                        summary=event.anomaly.detail,
                        payload=q_item.to_dict(),
                    )
                )
        if raw_leftover:
            excerpt = raw_leftover.decode("utf-8", errors="replace")[:256]
            q_item = self._jail.jail_frozen_half_frame(
                session_id=session_id,
                protocol_version=protocol_version,
                raw_excerpt=excerpt,
                byte_offset=byte_offset,
                char_offset=char_offset,
                reason=reason,
            )
            receipts.append(
                ArbiterReceipt(
                    action=ArbiterActionKind.ANOMALY_QUARANTINED,
                    session_id=session_id,
                    frame_id="",
                    call_id="",
                    protocol_version=protocol_version,
                    commit_id=None,
                    quarantine_id=q_item.entry_id,
                    idempotency_key="",
                    start_byte=byte_offset,
                    end_byte=byte_offset + len(raw_leftover),
                    start_char=char_offset,
                    end_char=char_offset,
                    summary=reason,
                    payload=q_item.to_dict(),
                )
            )
        return receipts
