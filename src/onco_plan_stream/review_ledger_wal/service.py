from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .contracts import (
    CommitOutcome,
    CommitReceipt,
    CommittedEventRecord,
    DosimetryProtocol,
    OarRuleSpec,
    OptimisticLockError,
    ProtocolNotFoundError,
    QuarantineLedgerRecord,
    ReviewSessionRecord,
    SessionNotFoundError,
    SessionStatus,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _builtin_default_protocol() -> DosimetryProtocol:
    return DosimetryProtocol(
        version_id="RTOG-2026.1",
        description="Default radiotherapy dosimetry constraints",
        allowed_actions=("SET_TARGET_DOSE", "BOOST_PTV", "ADJUST_FRACTION", "ADD_BEAM_ARC", "HOLD_PLAN"),
        allowed_modalities=("IMRT", "VMAT", "TOMO", "SBRT", "PROTON"),
        max_target_dose_cgy=Decimal("8000"),
        max_single_fraction_cgy=Decimal("1200"),
        min_fractions=1,
        max_fractions=45,
        reirradiation_factor=Decimal("0.75"),
        oar_rules=(
            OarRuleSpec(
                rule_id="OAR-CN-SPINAL",
                organ_key="spinal_cord",
                aliases=("脊髓", "颈段脊髓", "胸段脊髓", "spinal_cord", "cord"),
                region="cns",
                max_point_cgy=Decimal("4500"),
                max_eqd2_cgy=Decimal("4500"),
                alpha_beta_gy=Decimal("2.0"),
                priority=100,
            ),
            OarRuleSpec(
                rule_id="OAR-CN-REGION",
                organ_key="cns_general",
                aliases=("中枢神经", "脊髓", "脑干", "视交叉"),
                region="cns",
                max_point_cgy=Decimal("5400"),
                max_eqd2_cgy=Decimal("5400"),
                alpha_beta_gy=Decimal("2.0"),
                priority=50,
            ),
            OarRuleSpec(
                rule_id="OAR-CN-BRAINSTEM",
                organ_key="brainstem",
                aliases=("脑干", "brainstem"),
                region="cns",
                max_point_cgy=Decimal("5400"),
                max_eqd2_cgy=Decimal("5400"),
                alpha_beta_gy=Decimal("2.1"),
                priority=100,
            ),
            OarRuleSpec(
                rule_id="OAR-CN-OPTIC",
                organ_key="optic_chiasm",
                aliases=("视交叉", "左侧视神经", "右侧视神经", "optic_chiasm", "optic_nerve"),
                region="cns",
                max_point_cgy=Decimal("5400"),
                max_eqd2_cgy=Decimal("5200"),
                alpha_beta_gy=Decimal("2.0"),
                priority=110,
            ),
            OarRuleSpec(
                rule_id="OAR-HN-PAROTID",
                organ_key="parotid",
                aliases=("腮腺", "左腮腺", "右腮腺", "parotid", "parotid_left", "parotid_right"),
                region="head_neck",
                max_point_cgy=Decimal("3000"),
                max_eqd2_cgy=Decimal("2800"),
                alpha_beta_gy=Decimal("3.0"),
                priority=90,
            ),
            OarRuleSpec(
                rule_id="OAR-TH-HEART",
                organ_key="heart",
                aliases=("心脏", "心包", "heart"),
                region="thorax",
                max_point_cgy=Decimal("4000"),
                max_eqd2_cgy=Decimal("3800"),
                alpha_beta_gy=Decimal("3.0"),
                priority=90,
            ),
            OarRuleSpec(
                rule_id="OAR-TH-LUNG",
                organ_key="lung_bilateral",
                aliases=("双肺", "左肺", "右肺", "lung_bilateral", "lung"),
                region="thorax",
                max_point_cgy=Decimal("2000"),
                max_eqd2_cgy=Decimal("2000"),
                alpha_beta_gy=Decimal("3.0"),
                priority=90,
            ),
        ),
    )


def load_default_protocol_from_file(config_path: str | Path | None = None) -> DosimetryProtocol:
    candidate = Path(config_path) if config_path else Path(__file__).resolve().parents[3] / "config" / "defaults.json"
    if candidate.is_file():
        raw = json.loads(candidate.read_text(encoding="utf-8"))
        proto_cfg = raw.get("default_protocol")
        if isinstance(proto_cfg, dict):
            return DosimetryProtocol.from_dict(proto_cfg)
    return _builtin_default_protocol()


class ReviewLedgerWal:
    """SQLite WAL ledger for dosimetry protocol versions, sessions, and idempotent commits."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._state_mutation_seq = 0
        self._protocol_cache: dict[str, DosimetryProtocol] = {}
        self._conn = sqlite3.connect(
            str(self._db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    @property
    def state_mutation_seq(self) -> int:
        return self._state_mutation_seq

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute("PRAGMA temp_store=MEMORY;")
            cur.execute("PRAGMA foreign_keys=ON;")
            cur.execute("PRAGMA busy_timeout=5000;")
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS protocol_versions (
                    version_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    lock_rev INTEGER NOT NULL,
                    is_active INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS protocol_history (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    action TEXT NOT NULL,
                    from_version TEXT,
                    to_version TEXT NOT NULL,
                    lock_rev INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS review_sessions (
                    session_id TEXT PRIMARY KEY,
                    patient_mrn TEXT NOT NULL,
                    plan_uid TEXT NOT NULL,
                    bound_protocol_version TEXT NOT NULL,
                    version_epoch INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    byte_watermark INTEGER NOT NULL,
                    char_watermark INTEGER NOT NULL,
                    frame_seq INTEGER NOT NULL,
                    lock_rev INTEGER NOT NULL,
                    freeze_reason TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS committed_events (
                    commit_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    frame_id TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    event_kind TEXT NOT NULL,
                    protocol_version TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    start_byte INTEGER NOT NULL,
                    end_byte INTEGER NOT NULL,
                    start_char INTEGER NOT NULL,
                    end_char INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_committed_session
                    ON committed_events(session_id, created_at);
                CREATE TABLE IF NOT EXISTS quarantine_entries (
                    entry_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    protocol_version TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    raw_excerpt TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    char_offset INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_quarantine_session
                    ON quarantine_entries(session_id, created_at);
                """
            )
            cur.execute("BEGIN IMMEDIATE")
            try:
                self._ensure_meta_defaults(cur)
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def _ensure_meta_defaults(self, cur: sqlite3.Cursor) -> None:
        defaults = {
            "active_protocol_version": "",
            "global_lock_rev": "0",
            "version_epoch": "0",
        }
        for key, value in defaults.items():
            cur.execute(
                "INSERT OR IGNORE INTO meta_state(key, value) VALUES (?, ?)",
                (key, value),
            )

    def _read_meta(self, cur: sqlite3.Cursor) -> dict[str, str]:
        rows = cur.execute("SELECT key, value FROM meta_state").fetchall()
        return {str(row["key"]): str(row["value"]) for row in rows}

    def get_wal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def get_meta_state(self) -> dict[str, Any]:
        with self._lock:
            meta = self._read_meta(self._conn.cursor())
            return {
                "active_protocol_version": meta.get("active_protocol_version", ""),
                "global_lock_rev": int(meta.get("global_lock_rev", "0")),
                "version_epoch": int(meta.get("version_epoch", "0")),
                "wal_mode": self.get_wal_mode(),
            }

    def ensure_default_protocol(self, config_path: str | Path | None = None) -> DosimetryProtocol:
        with self._lock:
            meta = self._read_meta(self._conn.cursor())
            active = meta.get("active_protocol_version", "")
            if active:
                return self.get_protocol(active)
            default_proto = load_default_protocol_from_file(config_path)
            saved, _ = self.publish_protocol(default_proto, activate=True, reason="bootstrap")
            return saved

    def publish_protocol(
        self,
        protocol: DosimetryProtocol,
        activate: bool = True,
        expected_lock_rev: int | None = None,
        reason: str = "publish",
    ) -> tuple[DosimetryProtocol, list[str]]:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                meta = self._read_meta(cur)
                global_rev = int(meta["global_lock_rev"])
                epoch = int(meta["version_epoch"])
                prev_active = meta["active_protocol_version"]
                if expected_lock_rev is not None and global_rev != expected_lock_rev:
                    raise OptimisticLockError(
                        f"expected global lock_rev={expected_lock_rev}, actual={global_rev}"
                    )
                next_rev = global_rev + 1
                frozen_ids: list[str] = []
                if activate:
                    epoch += 1
                    cur.execute("UPDATE protocol_versions SET is_active = 0 WHERE is_active = 1")
                    cur.execute(
                        "UPDATE meta_state SET value = ? WHERE key = 'active_protocol_version'",
                        (protocol.version_id,),
                    )
                    cur.execute(
                        "UPDATE meta_state SET value = ? WHERE key = 'version_epoch'",
                        (str(epoch),),
                    )
                    if prev_active and prev_active != protocol.version_id:
                        frozen_ids = self._freeze_stale_sessions_tx(
                            cur, protocol.version_id, f"protocol_switched:{prev_active}->{protocol.version_id}", now
                        )
                cur.execute(
                    "UPDATE meta_state SET value = ? WHERE key = 'global_lock_rev'",
                    (str(next_rev),),
                )
                stored_proto = DosimetryProtocol(
                    version_id=protocol.version_id,
                    description=protocol.description,
                    allowed_actions=protocol.allowed_actions,
                    allowed_modalities=protocol.allowed_modalities,
                    max_target_dose_cgy=protocol.max_target_dose_cgy,
                    max_single_fraction_cgy=protocol.max_single_fraction_cgy,
                    min_fractions=protocol.min_fractions,
                    max_fractions=protocol.max_fractions,
                    oar_rules=protocol.oar_rules,
                    reirradiation_factor=protocol.reirradiation_factor,
                    lock_rev=next_rev,
                    is_active=activate,
                    created_at=now,
                )
                cur.execute(
                    """
                    INSERT INTO protocol_versions(version_id, payload_json, lock_rev, is_active, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(version_id) DO UPDATE SET
                        payload_json=excluded.payload_json,
                        lock_rev=excluded.lock_rev,
                        is_active=excluded.is_active
                    """,
                    (
                        stored_proto.version_id,
                        json.dumps(stored_proto.to_dict(), ensure_ascii=False),
                        next_rev,
                        1 if activate else 0,
                        now,
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO protocol_history(action, from_version, to_version, lock_rev, reason, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    ("PUBLISH_ACTIVATE" if activate else "PUBLISH_STAGED", prev_active, protocol.version_id, next_rev, reason, now),
                )
                cur.execute("COMMIT")
                self._protocol_cache.clear()
                self._state_mutation_seq += 1
                return stored_proto, frozen_ids
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def switch_or_rollback_protocol(
        self,
        target_version: str,
        expected_lock_rev: int | None = None,
        reason: str = "rollback",
    ) -> tuple[DosimetryProtocol, list[str]]:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                meta = self._read_meta(cur)
                global_rev = int(meta["global_lock_rev"])
                epoch = int(meta["version_epoch"])
                prev_active = meta["active_protocol_version"]
                if expected_lock_rev is not None and global_rev != expected_lock_rev:
                    raise OptimisticLockError(
                        f"expected global lock_rev={expected_lock_rev}, actual={global_rev}"
                    )
                row = cur.execute(
                    "SELECT payload_json, created_at FROM protocol_versions WHERE version_id = ?",
                    (target_version,),
                ).fetchone()
                if row is None:
                    raise ProtocolNotFoundError(f"protocol version not found: {target_version}")
                next_rev = global_rev + 1
                next_epoch = epoch + 1
                cur.execute("UPDATE protocol_versions SET is_active = 0 WHERE is_active = 1")
                cur.execute(
                    "UPDATE protocol_versions SET is_active = 1, lock_rev = ? WHERE version_id = ?",
                    (next_rev, target_version),
                )
                cur.execute(
                    "UPDATE meta_state SET value = ? WHERE key = 'active_protocol_version'",
                    (target_version,),
                )
                cur.execute(
                    "UPDATE meta_state SET value = ? WHERE key = 'global_lock_rev'",
                    (str(next_rev),),
                )
                cur.execute(
                    "UPDATE meta_state SET value = ? WHERE key = 'version_epoch'",
                    (str(next_epoch),),
                )
                frozen_ids = self._freeze_stale_sessions_tx(
                    cur, target_version, f"protocol_rollback:{prev_active}->{target_version}:{reason}", now
                )
                cur.execute(
                    """
                    INSERT INTO protocol_history(action, from_version, to_version, lock_rev, reason, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    ("SWITCH_ROLLBACK", prev_active, target_version, next_rev, reason, now),
                )
                cur.execute("COMMIT")
                self._protocol_cache.clear()
                self._state_mutation_seq += 1
                payload = json.loads(str(row["payload_json"]))
                proto = DosimetryProtocol.from_dict(
                    payload, lock_rev=next_rev, is_active=True, created_at=str(row["created_at"])
                )
                return proto, frozen_ids
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def _freeze_stale_sessions_tx(
        self,
        cur: sqlite3.Cursor,
        active_version: str,
        reason: str,
        now: str,
    ) -> list[str]:
        rows = cur.execute(
            """
            SELECT session_id FROM review_sessions
            WHERE status = ? AND bound_protocol_version != ?
            """,
            (SessionStatus.ACTIVE.value, active_version),
        ).fetchall()
        stale_ids = [str(row["session_id"]) for row in rows]
        if stale_ids:
            cur.execute(
                """
                UPDATE review_sessions
                SET status = ?, freeze_reason = ?, lock_rev = lock_rev + 1, updated_at = ?
                WHERE status = ? AND bound_protocol_version != ?
                """,
                (SessionStatus.FROZEN.value, reason, now, SessionStatus.ACTIVE.value, active_version),
            )
        return stale_ids

    def get_protocol(self, version_id: str) -> DosimetryProtocol:
        with self._lock:
            cached = self._protocol_cache.get(version_id)
            if cached is not None:
                return cached
            row = self._conn.execute(
                "SELECT payload_json, lock_rev, is_active, created_at FROM protocol_versions WHERE version_id = ?",
                (version_id,),
            ).fetchone()
            if row is None:
                raise ProtocolNotFoundError(f"protocol version not found: {version_id}")
            data = json.loads(str(row["payload_json"]))
            proto = DosimetryProtocol.from_dict(
                data,
                lock_rev=int(row["lock_rev"]),
                is_active=bool(row["is_active"]),
                created_at=str(row["created_at"]),
            )
            self._protocol_cache[version_id] = proto
            return proto

    def get_active_protocol(self) -> DosimetryProtocol:
        with self._lock:
            meta = self._read_meta(self._conn.cursor())
            active = meta.get("active_protocol_version", "")
            if not active:
                raise ProtocolNotFoundError("no active dosimetry protocol registered")
            return self.get_protocol(active)

    def list_protocols(self) -> list[DosimetryProtocol]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload_json, lock_rev, is_active, created_at FROM protocol_versions ORDER BY created_at ASC"
            ).fetchall()
            result: list[DosimetryProtocol] = []
            for row in rows:
                data = json.loads(str(row["payload_json"]))
                result.append(
                    DosimetryProtocol.from_dict(
                        data,
                        lock_rev=int(row["lock_rev"]),
                        is_active=bool(row["is_active"]),
                        created_at=str(row["created_at"]),
                    )
                )
            return result

    def create_session(
        self,
        session_id: str,
        patient_mrn: str,
        plan_uid: str,
        protocol_version: str | None = None,
    ) -> ReviewSessionRecord:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                meta = self._read_meta(cur)
                target_version = protocol_version or meta.get("active_protocol_version", "")
                if not target_version:
                    raise ProtocolNotFoundError("no protocol available for session creation")
                exists = cur.execute(
                    "SELECT 1 FROM protocol_versions WHERE version_id = ?",
                    (target_version,),
                ).fetchone()
                if exists is None:
                    raise ProtocolNotFoundError(f"unknown protocol version: {target_version}")
                epoch = int(meta["version_epoch"])
                cur.execute(
                    """
                    INSERT INTO review_sessions(
                        session_id, patient_mrn, plan_uid, bound_protocol_version,
                        version_epoch, status, byte_watermark, char_watermark,
                        frame_seq, lock_rev, freeze_reason, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 1, '', ?)
                    """,
                    (
                        session_id,
                        patient_mrn,
                        plan_uid,
                        target_version,
                        epoch,
                        SessionStatus.ACTIVE.value,
                        now,
                    ),
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return self.get_session(session_id)

    def _row_to_session(self, row: sqlite3.Row) -> ReviewSessionRecord:
        return ReviewSessionRecord(
            session_id=str(row["session_id"]),
            patient_mrn=str(row["patient_mrn"]),
            plan_uid=str(row["plan_uid"]),
            bound_protocol_version=str(row["bound_protocol_version"]),
            version_epoch=int(row["version_epoch"]),
            status=SessionStatus(str(row["status"])),
            byte_watermark=int(row["byte_watermark"]),
            char_watermark=int(row["char_watermark"]),
            frame_seq=int(row["frame_seq"]),
            lock_rev=int(row["lock_rev"]),
            freeze_reason=str(row["freeze_reason"]),
            updated_at=str(row["updated_at"]),
        )

    def get_session(self, session_id: str) -> ReviewSessionRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM review_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                raise SessionNotFoundError(f"session not found: {session_id}")
            return self._row_to_session(row)

    def list_sessions(self, status: SessionStatus | None = None) -> list[ReviewSessionRecord]:
        with self._lock:
            if status is None:
                rows = self._conn.execute(
                    "SELECT * FROM review_sessions ORDER BY updated_at DESC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM review_sessions WHERE status = ? ORDER BY updated_at DESC",
                    (status.value,),
                ).fetchall()
            return [self._row_to_session(row) for row in rows]

    def freeze_session(self, session_id: str, reason: str) -> ReviewSessionRecord:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT session_id FROM review_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if row is None:
                    raise SessionNotFoundError(f"session not found: {session_id}")
                cur.execute(
                    """
                    UPDATE review_sessions
                    SET status = ?, freeze_reason = ?, lock_rev = lock_rev + 1, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (SessionStatus.FROZEN.value, reason, now, session_id),
                )
                cur.execute("COMMIT")
                self._state_mutation_seq += 1
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return self.get_session(session_id)

    def cancel_session(self, session_id: str, reason: str) -> ReviewSessionRecord:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT session_id FROM review_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if row is None:
                    raise SessionNotFoundError(f"session not found: {session_id}")
                cur.execute(
                    """
                    UPDATE review_sessions
                    SET status = ?, freeze_reason = ?, lock_rev = lock_rev + 1, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (SessionStatus.CANCELLED.value, reason, now, session_id),
                )
                cur.execute("COMMIT")
                self._state_mutation_seq += 1
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return self.get_session(session_id)

    def close_session(self, session_id: str, byte_watermark: int, char_watermark: int) -> ReviewSessionRecord:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT status, byte_watermark, char_watermark FROM review_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if row is None:
                    raise SessionNotFoundError(f"session not found: {session_id}")
                next_status = row["status"]
                if next_status == SessionStatus.ACTIVE.value:
                    next_status = SessionStatus.CLOSED.value
                cur.execute(
                    """
                    UPDATE review_sessions
                    SET status = ?,
                        byte_watermark = ?,
                        char_watermark = ?,
                        lock_rev = lock_rev + 1,
                        updated_at = ?
                    WHERE session_id = ?
                    """,
                    (
                        next_status,
                        max(int(row["byte_watermark"]), byte_watermark),
                        max(int(row["char_watermark"]), char_watermark),
                        now,
                        session_id,
                    ),
                )
                cur.execute("COMMIT")
                self._state_mutation_seq += 1
            except Exception:
                cur.execute("ROLLBACK")
                raise
            return self.get_session(session_id)

    def commit_frame_atomic(
        self,
        session_id: str,
        frame_id: str,
        idempotency_key: str,
        event_kind: str,
        payload: dict[str, Any],
        start_byte: int,
        end_byte: int,
        start_char: int,
        end_char: int,
        expected_lock_rev: int | None = None,
        require_active_version: bool = True,
    ) -> CommitReceipt:
        now = _utc_now()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                existing = cur.execute(
                    "SELECT commit_id, session_id FROM committed_events WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                sess_row = cur.execute(
                    "SELECT * FROM review_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if sess_row is None:
                    raise SessionNotFoundError(f"session not found: {session_id}")
                sess_lock_rev = int(sess_row["lock_rev"])
                if existing is not None:
                    cur.execute("COMMIT")
                    return CommitReceipt(
                        outcome=CommitOutcome.DUPLICATE_IDEMPOTENT,
                        session_id=session_id,
                        idempotency_key=idempotency_key,
                        commit_id=str(existing["commit_id"]),
                        new_lock_rev=sess_lock_rev,
                        detail="idempotency_key already committed; returning prior receipt",
                    )
                status = SessionStatus(str(sess_row["status"]))
                if status in (SessionStatus.FROZEN, SessionStatus.CANCELLED):
                    cur.execute("COMMIT")
                    return CommitReceipt(
                        outcome=CommitOutcome.REJECTED_FROZEN_SESSION,
                        session_id=session_id,
                        idempotency_key=idempotency_key,
                        commit_id=None,
                        new_lock_rev=sess_lock_rev,
                        detail=f"session is {status.value}: {sess_row['freeze_reason']}",
                    )
                meta = self._read_meta(cur)
                active_version = meta.get("active_protocol_version", "")
                bound_version = str(sess_row["bound_protocol_version"])
                if require_active_version and active_version and bound_version != active_version:
                    reason = f"stale_protocol_version:{bound_version}!=active:{active_version}"
                    cur.execute(
                        """
                        UPDATE review_sessions
                        SET status = ?, freeze_reason = ?, lock_rev = lock_rev + 1, updated_at = ?
                        WHERE session_id = ?
                        """,
                        (SessionStatus.FROZEN.value, reason, now, session_id),
                    )
                    cur.execute("COMMIT")
                    return CommitReceipt(
                        outcome=CommitOutcome.REJECTED_STALE_VERSION,
                        session_id=session_id,
                        idempotency_key=idempotency_key,
                        commit_id=None,
                        new_lock_rev=sess_lock_rev + 1,
                        detail=reason,
                    )
                if expected_lock_rev is not None and sess_lock_rev != expected_lock_rev:
                    cur.execute("COMMIT")
                    return CommitReceipt(
                        outcome=CommitOutcome.CONFLICT_LOCK_REV,
                        session_id=session_id,
                        idempotency_key=idempotency_key,
                        commit_id=None,
                        new_lock_rev=sess_lock_rev,
                        detail=f"optimistic lock conflict: expected {expected_lock_rev}, actual {sess_lock_rev}",
                    )
                commit_id = f"CMT-{uuid.uuid4().hex[:12]}"
                next_lock_rev = sess_lock_rev + 1
                cur.execute(
                    """
                    INSERT INTO committed_events(
                        commit_id, session_id, frame_id, idempotency_key, event_kind,
                        protocol_version, payload_json, start_byte, end_byte,
                        start_char, end_char, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        commit_id,
                        session_id,
                        frame_id,
                        idempotency_key,
                        event_kind,
                        bound_version,
                        json.dumps(payload, ensure_ascii=False),
                        start_byte,
                        end_byte,
                        start_char,
                        end_char,
                        now,
                    ),
                )
                cur.execute(
                    """
                    UPDATE review_sessions
                    SET byte_watermark = ?,
                        char_watermark = ?,
                        frame_seq = frame_seq + 1,
                        lock_rev = ?,
                        updated_at = ?
                    WHERE session_id = ?
                    """,
                    (
                        max(int(sess_row["byte_watermark"]), end_byte),
                        max(int(sess_row["char_watermark"]), end_char),
                        next_lock_rev,
                        now,
                        session_id,
                    ),
                )
                cur.execute("COMMIT")
                return CommitReceipt(
                    outcome=CommitOutcome.COMMITTED,
                    session_id=session_id,
                    idempotency_key=idempotency_key,
                    commit_id=commit_id,
                    new_lock_rev=next_lock_rev,
                    detail="committed",
                )
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def record_quarantine(
        self,
        session_id: str,
        protocol_version: str,
        reason_code: str,
        detail: str,
        raw_excerpt: str,
        byte_offset: int,
        char_offset: int,
    ) -> QuarantineLedgerRecord:
        now = _utc_now()
        entry_id = f"QRN-{uuid.uuid4().hex[:12]}"
        bounded_excerpt = raw_excerpt[:512]
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                cur.execute(
                    """
                    INSERT INTO quarantine_entries(
                        entry_id, session_id, protocol_version, reason_code,
                        detail, raw_excerpt, byte_offset, char_offset, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entry_id,
                        session_id,
                        protocol_version,
                        reason_code,
                        detail,
                        bounded_excerpt,
                        byte_offset,
                        char_offset,
                        now,
                    ),
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
        return QuarantineLedgerRecord(
            entry_id=entry_id,
            session_id=session_id,
            protocol_version=protocol_version,
            reason_code=reason_code,
            detail=detail,
            raw_excerpt=bounded_excerpt,
            byte_offset=byte_offset,
            char_offset=char_offset,
            created_at=now,
        )

    def list_committed_events(
        self, session_id: str | None = None, limit: int = 200
    ) -> list[CommittedEventRecord]:
        with self._lock:
            if session_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM committed_events ORDER BY rowid ASC LIMIT ?",
                    (limit,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM committed_events WHERE session_id = ? ORDER BY rowid ASC LIMIT ?",
                    (session_id, limit),
                ).fetchall()
            return [
                CommittedEventRecord(
                    commit_id=str(row["commit_id"]),
                    session_id=str(row["session_id"]),
                    frame_id=str(row["frame_id"]),
                    idempotency_key=str(row["idempotency_key"]),
                    event_kind=str(row["event_kind"]),
                    protocol_version=str(row["protocol_version"]),
                    payload=json.loads(str(row["payload_json"])),
                    start_byte=int(row["start_byte"]),
                    end_byte=int(row["end_byte"]),
                    start_char=int(row["start_char"]),
                    end_char=int(row["end_char"]),
                    created_at=str(row["created_at"]),
                )
                for row in rows
            ]

    def list_quarantine(
        self, session_id: str | None = None, limit: int = 200
    ) -> list[QuarantineLedgerRecord]:
        with self._lock:
            if session_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_entries ORDER BY rowid ASC LIMIT ?",
                    (limit,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_entries WHERE session_id = ? ORDER BY rowid ASC LIMIT ?",
                    (session_id, limit),
                ).fetchall()
            return [
                QuarantineLedgerRecord(
                    entry_id=str(row["entry_id"]),
                    session_id=str(row["session_id"]),
                    protocol_version=str(row["protocol_version"]),
                    reason_code=str(row["reason_code"]),
                    detail=str(row["detail"]),
                    raw_excerpt=str(row["raw_excerpt"]),
                    byte_offset=int(row["byte_offset"]),
                    char_offset=int(row["char_offset"]),
                    created_at=str(row["created_at"]),
                )
                for row in rows
            ]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
