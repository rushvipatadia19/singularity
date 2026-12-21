#!/usr/bin/env python3
"""Database abstraction layer for AarogyaMarg (SQLite local dev + PostgreSQL production)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


class BaseDbAdapter:
    engine_name: str = "sqlite"

    def init_schema(self) -> None:
        raise NotImplementedError

    def get_meta(self, key: str) -> str | None:
        raise NotImplementedError

    def set_meta(self, key: str, val: str) -> None:
        raise NotImplementedError

    def load_state_json(self) -> str | None:
        raise NotImplementedError

    def persist_snapshot(self, state: dict[str, Any], payload_json: str, now_iso: str) -> None:
        raise NotImplementedError

    def insert_audit_log(self, now_iso: str, ev_type: str, actor: str, message: str, details: dict[str, Any]) -> None:
        raise NotImplementedError

    def fetch_audit_logs(self, limit: int) -> list[dict[str, Any]]:
        raise NotImplementedError

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        raise NotImplementedError

    def upsert_user(
        self,
        email: str,
        role: str,
        full_name: str,
        hospital_id: int | None,
        password_hash: str,
        is_active: bool,
        now_iso: str,
    ) -> dict[str, Any]:
        raise NotImplementedError

    def list_users(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    def revoke_token(self, jti: str, exp: int, now_iso: str) -> None:
        raise NotImplementedError

    def is_token_revoked(self, jti: str, now_epoch: int) -> bool:
        raise NotImplementedError


class SqliteAdapter(BaseDbAdapter):
    engine_name = "sqlite"

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("CREATE TABLE IF NOT EXISTS app_meta (key TEXT PRIMARY KEY, val TEXT NOT NULL)")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS app_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    payload TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS hospitals_tbl (
                    id INTEGER PRIMARY KEY,
                    hospital_code TEXT UNIQUE NOT NULL,
                    icu_total INTEGER NOT NULL CHECK (icu_total >= 0),
                    icu_occupied INTEGER NOT NULL CHECK (icu_occupied >= 0),
                    icu_reserved INTEGER NOT NULL CHECK (icu_reserved >= 0),
                    icu_free INTEGER NOT NULL CHECK (icu_free >= 0),
                    er_total INTEGER NOT NULL CHECK (er_total >= 0),
                    er_occupied INTEGER NOT NULL CHECK (er_occupied >= 0),
                    er_reserved INTEGER NOT NULL CHECK (er_reserved >= 0),
                    er_free INTEGER NOT NULL CHECK (er_free >= 0),
                    vent_total INTEGER NOT NULL CHECK (vent_total >= 0),
                    vent_occupied INTEGER NOT NULL CHECK (vent_occupied >= 0),
                    vent_reserved INTEGER NOT NULL CHECK (vent_reserved >= 0),
                    vent_free INTEGER NOT NULL CHECK (vent_free >= 0),
                    blood_units INTEGER NOT NULL CHECK (blood_units >= 0),
                    readiness_status TEXT NOT NULL,
                    last_updated_at TEXT NOT NULL,
                    updated_by TEXT NOT NULL,
                    data_source TEXT NOT NULL,
                    verification_status TEXT NOT NULL DEFAULT 'SIMULATED',
                    resource_meta_json TEXT NOT NULL DEFAULT '{}',
                    CHECK (icu_occupied + icu_reserved <= icu_total),
                    CHECK (er_occupied + er_reserved <= er_total),
                    CHECK (vent_occupied + vent_reserved <= vent_total)
                )
                """
            )
            # Non-destructive column additions for upgrades from schema v4 -> v5
            cols = {r[1] for r in conn.execute("PRAGMA table_info(hospitals_tbl)").fetchall()}
            if "verification_status" not in cols:
                conn.execute("ALTER TABLE hospitals_tbl ADD COLUMN verification_status TEXT NOT NULL DEFAULT 'SIMULATED'")
            if "resource_meta_json" not in cols:
                conn.execute("ALTER TABLE hospitals_tbl ADD COLUMN resource_meta_json TEXT NOT NULL DEFAULT '{}'")

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ambulances_tbl (
                    code TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    status TEXT NOT NULL,
                    assignment_id INTEGER UNIQUE,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reservations_tbl (
                    id INTEGER PRIMARY KEY,
                    emergency_id INTEGER NOT NULL,
                    assignment_id INTEGER NOT NULL,
                    hospital_id INTEGER NOT NULL,
                    resources_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_res_active_emg_hosp
                ON reservations_tbl (emergency_id, hospital_id)
                WHERE status = 'ACTIVE'
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS audit_logs_tbl (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    time TEXT NOT NULL,
                    ev_type TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    message TEXT NOT NULL,
                    details_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users_tbl (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    email TEXT UNIQUE NOT NULL,
                    role TEXT NOT NULL,
                    full_name TEXT NOT NULL,
                    hospital_id INTEGER NULL,
                    password_hash TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS revoked_tokens_tbl (
                    jti TEXT PRIMARY KEY,
                    expires_at INTEGER NOT NULL,
                    revoked_at TEXT NOT NULL
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_revoked_tokens_exp ON revoked_tokens_tbl (expires_at)")
            conn.commit()
        finally:
            conn.close()

    def get_meta(self, key: str) -> str | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT val FROM app_meta WHERE key = ?", (key,)).fetchone()
            return row[0] if row else None
        finally:
            conn.close()

    def set_meta(self, key: str, val: str) -> None:
        conn = self._connect()
        try:
            conn.execute("INSERT OR REPLACE INTO app_meta (key, val) VALUES (?, ?)", (key, val))
            conn.commit()
        finally:
            conn.close()

    def load_state_json(self) -> str | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT payload FROM app_state WHERE id = 1").fetchone()
            return row[0] if row else None
        finally:
            conn.close()

    def persist_snapshot(self, state: dict[str, Any], payload_json: str, now_iso: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO app_state (id, payload, updated_at)
                VALUES (1, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    payload = excluded.payload,
                    updated_at = excluded.updated_at
                """,
                (payload_json, now_iso),
            )
            for h in state["hospitals"]:
                conn.execute(
                    """
                    INSERT INTO hospitals_tbl (
                        id, hospital_code,
                        icu_total, icu_occupied, icu_reserved, icu_free,
                        er_total, er_occupied, er_reserved, er_free,
                        vent_total, vent_occupied, vent_reserved, vent_free,
                        blood_units, readiness_status, last_updated_at, updated_by, data_source,
                        verification_status, resource_meta_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        icu_total=excluded.icu_total, icu_occupied=excluded.icu_occupied,
                        icu_reserved=excluded.icu_reserved, icu_free=excluded.icu_free,
                        er_total=excluded.er_total, er_occupied=excluded.er_occupied,
                        er_reserved=excluded.er_reserved, er_free=excluded.er_free,
                        vent_total=excluded.vent_total, vent_occupied=excluded.vent_occupied,
                        vent_reserved=excluded.vent_reserved, vent_free=excluded.vent_free,
                        blood_units=excluded.blood_units, readiness_status=excluded.readiness_status,
                        last_updated_at=excluded.last_updated_at, updated_by=excluded.updated_by,
                        data_source=excluded.data_source, verification_status=excluded.verification_status,
                        resource_meta_json=excluded.resource_meta_json
                    """,
                    (
                        h["id"],
                        h["hospitalCode"],
                        h["icuTotal"],
                        h["icuOccupied"],
                        h["icuReserved"],
                        h["icuFree"],
                        h["erBedsTotal"],
                        h["erBedsOccupied"],
                        h["erBedsReserved"],
                        h["erBedsFree"],
                        h["ventTotal"],
                        h["ventOccupied"],
                        h["ventReserved"],
                        h["ventFree"],
                        h["bloodUnits"],
                        h["readinessStatus"],
                        h.get("lastUpdatedAt", now_iso),
                        h.get("updatedBy", "System"),
                        h.get("dataSource", "SIMULATED_SEED"),
                        h.get("verificationStatus", "SIMULATED"),
                        json.dumps(h.get("resourceMeta", {})),
                    ),
                )
            conn.execute("UPDATE ambulances_tbl SET assignment_id = NULL")
            for a in state["ambulances"]:
                conn.execute(
                    """
                    INSERT INTO ambulances_tbl (code, state, status, assignment_id, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(code) DO UPDATE SET
                        state=excluded.state, status=excluded.status,
                        assignment_id=excluded.assignment_id, updated_at=excluded.updated_at
                    """,
                    (a["code"], a["state"], a["status"], a.get("assignmentId"), now_iso),
                )
            conn.execute("DELETE FROM reservations_tbl")
            for res in state.get("reservations", []):
                conn.execute(
                    """
                    INSERT INTO reservations_tbl (
                        id, emergency_id, assignment_id, hospital_id, resources_json,
                        status, expires_at, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        res["id"],
                        res["emergencyId"],
                        res["assignmentId"],
                        res["hospitalId"],
                        json.dumps(res.get("counts", {})),
                        res["status"],
                        res["expiresAt"],
                        res["createdAt"],
                        res.get("updatedAt", now_iso),
                    ),
                )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

    def insert_audit_log(self, now_iso: str, ev_type: str, actor: str, message: str, details: dict[str, Any]) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO audit_logs_tbl (time, ev_type, actor, message, details_json) VALUES (?, ?, ?, ?, ?)",
                (now_iso, ev_type, actor, message, json.dumps(details or {})),
            )
            conn.commit()
        finally:
            conn.close()

    def fetch_audit_logs(self, limit: int) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT id, time, ev_type, actor, message, details_json FROM audit_logs_tbl ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        finally:
            conn.close()
        return [
            {
                "id": r[0],
                "time": r[1],
                "type": r[2],
                "actor": r[3],
                "message": r[4],
                "details": json.loads(r[5] or "{}"),
            }
            for r in rows
        ]

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT id, email, role, full_name, hospital_id, password_hash, is_active, created_at FROM users_tbl WHERE LOWER(email) = LOWER(?)",
                (email.strip(),),
            ).fetchone()
        finally:
            conn.close()
        if not row:
            return None
        return {
            "id": row[0],
            "email": row[1],
            "role": row[2],
            "name": row[3],
            "hospitalId": row[4],
            "passwordHash": row[5],
            "isActive": bool(row[6]),
            "createdAt": row[7],
        }

    def upsert_user(
        self,
        email: str,
        role: str,
        full_name: str,
        hospital_id: int | None,
        password_hash: str,
        is_active: bool,
        now_iso: str,
    ) -> dict[str, Any]:
        norm_email = email.strip().lower()
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO users_tbl (email, role, full_name, hospital_id, password_hash, is_active, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(email) DO UPDATE SET
                    role=excluded.role,
                    full_name=excluded.full_name,
                    hospital_id=excluded.hospital_id,
                    password_hash=excluded.password_hash,
                    is_active=excluded.is_active,
                    updated_at=excluded.updated_at
                """,
                (norm_email, role, full_name, hospital_id, password_hash, 1 if is_active else 0, now_iso, now_iso),
            )
            conn.commit()
        finally:
            conn.close()
        user = self.get_user_by_email(norm_email)
        assert user is not None
        user.pop("passwordHash", None)
        return user

    def list_users(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT id, email, role, full_name, hospital_id, is_active, created_at FROM users_tbl ORDER BY id ASC"
            ).fetchall()
        finally:
            conn.close()
        return [
            {
                "id": r[0],
                "email": r[1],
                "role": r[2],
                "name": r[3],
                "hospitalId": r[4],
                "isActive": bool(r[5]),
                "createdAt": r[6],
            }
            for r in rows
        ]

    def revoke_token(self, jti: str, exp: int, now_iso: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO revoked_tokens_tbl (jti, expires_at, revoked_at) VALUES (?, ?, ?)",
                (jti, int(exp), now_iso),
            )
            conn.execute("DELETE FROM revoked_tokens_tbl WHERE expires_at < ?", (int(exp) - 86400,))
            conn.commit()
        finally:
            conn.close()

    def is_token_revoked(self, jti: str, now_epoch: int) -> bool:
        conn = self._connect()
        try:
            row = conn.execute("SELECT 1 FROM revoked_tokens_tbl WHERE jti = ?", (jti,)).fetchone()
            return row is not None
        finally:
            conn.close()


class PostgresAdapter(BaseDbAdapter):
    """PostgreSQL adapter powered by psycopg v3 for cloud deployment (e.g. Render Postgres)."""

    engine_name = "postgresql"

    def __init__(self, dsn: str, migrations_dir: Path) -> None:
        self.dsn = dsn
        self.migrations_dir = migrations_dir
        try:
            import psycopg  # type: ignore
            self._psycopg = psycopg
        except ImportError as exc:
            raise RuntimeError(
                "PostgreSQL DATABASE_URL detected, but psycopg is not installed. Run `pip install -r requirements.txt`."
            ) from exc

    def _connect(self):
        return self._psycopg.connect(self.dsn, autocommit=False)

    def init_schema(self) -> None:
        sql_files = sorted(self.migrations_dir.glob("*.sql"))
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(4821900)")
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS schema_migrations (
                        version INTEGER PRIMARY KEY,
                        name TEXT NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                )
                cur.execute("SELECT version FROM schema_migrations")
                applied = {row[0] for row in cur.fetchall()}
                for path in sql_files:
                    prefix = path.name.split("_", 1)[0]
                    if not prefix.isdigit():
                        continue
                    ver = int(prefix)
                    if ver in applied:
                        continue
                    cur.execute(path.read_text(encoding="utf-8"))
                    cur.execute(
                        "INSERT INTO schema_migrations (version, name) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                        (ver, path.name),
                    )
            conn.commit()

    def get_meta(self, key: str) -> str | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT val FROM app_meta WHERE key = %s", (key,))
                row = cur.fetchone()
                return row[0] if row else None

    def set_meta(self, key: str, val: str) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO app_meta (key, val) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET val = EXCLUDED.val",
                    (key, val),
                )
            conn.commit()

    def load_state_json(self) -> str | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT payload FROM app_state WHERE id = 1")
                row = cur.fetchone()
                return row[0] if row else None

    def persist_snapshot(self, state: dict[str, Any], payload_json: str, now_iso: str) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(4821901)")
                cur.execute(
                    """
                    INSERT INTO app_state (id, payload, updated_at)
                    VALUES (1, %s, %s)
                    ON CONFLICT (id) DO UPDATE SET
                        payload = EXCLUDED.payload,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (payload_json, now_iso),
                )
                for h in state["hospitals"]:
                    cur.execute(
                        """
                        INSERT INTO hospitals_tbl (
                            id, hospital_code,
                            icu_total, icu_occupied, icu_reserved, icu_free,
                            er_total, er_occupied, er_reserved, er_free,
                            vent_total, vent_occupied, vent_reserved, vent_free,
                            blood_units, readiness_status, last_updated_at, updated_by, data_source,
                            verification_status, resource_meta_json
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (id) DO UPDATE SET
                            icu_total=EXCLUDED.icu_total, icu_occupied=EXCLUDED.icu_occupied,
                            icu_reserved=EXCLUDED.icu_reserved, icu_free=EXCLUDED.icu_free,
                            er_total=EXCLUDED.er_total, er_occupied=EXCLUDED.er_occupied,
                            er_reserved=EXCLUDED.er_reserved, er_free=EXCLUDED.er_free,
                            vent_total=EXCLUDED.vent_total, vent_occupied=EXCLUDED.vent_occupied,
                            vent_reserved=EXCLUDED.vent_reserved, vent_free=EXCLUDED.vent_free,
                            blood_units=EXCLUDED.blood_units, readiness_status=EXCLUDED.readiness_status,
                            last_updated_at=EXCLUDED.last_updated_at, updated_by=EXCLUDED.updated_by,
                            data_source=EXCLUDED.data_source, verification_status=EXCLUDED.verification_status,
                            resource_meta_json=EXCLUDED.resource_meta_json
                        """,
                        (
                            h["id"],
                            h["hospitalCode"],
                            h["icuTotal"],
                            h["icuOccupied"],
                            h["icuReserved"],
                            h["icuFree"],
                            h["erBedsTotal"],
                            h["erBedsOccupied"],
                            h["erBedsReserved"],
                            h["erBedsFree"],
                            h["ventTotal"],
                            h["ventOccupied"],
                            h["ventReserved"],
                            h["ventFree"],
                            h["bloodUnits"],
                            h["readinessStatus"],
                            h.get("lastUpdatedAt", now_iso),
                            h.get("updatedBy", "System"),
                            h.get("dataSource", "SIMULATED_SEED"),
                            h.get("verificationStatus", "SIMULATED"),
                            json.dumps(h.get("resourceMeta", {})),
                        ),
                    )
                cur.execute("UPDATE ambulances_tbl SET assignment_id = NULL")
                for a in state["ambulances"]:
                    cur.execute(
                        """
                        INSERT INTO ambulances_tbl (code, state, status, assignment_id, updated_at)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (code) DO UPDATE SET
                            state=EXCLUDED.state, status=EXCLUDED.status,
                            assignment_id=EXCLUDED.assignment_id, updated_at=EXCLUDED.updated_at
                        """,
                        (a["code"], a["state"], a["status"], a.get("assignmentId"), now_iso),
                    )
                cur.execute("DELETE FROM reservations_tbl")
                for res in state.get("reservations", []):
                    cur.execute(
                        """
                        INSERT INTO reservations_tbl (
                            id, emergency_id, assignment_id, hospital_id, resources_json,
                            status, expires_at, created_at, updated_at
                        ) VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)
                        """,
                        (
                            res["id"],
                            res["emergencyId"],
                            res["assignmentId"],
                            res["hospitalId"],
                            json.dumps(res.get("counts", {})),
                            res["status"],
                            res["expiresAt"],
                            res["createdAt"],
                            res.get("updatedAt", now_iso),
                        ),
                    )
            conn.commit()

    def insert_audit_log(self, now_iso: str, ev_type: str, actor: str, message: str, details: dict[str, Any]) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO audit_logs_tbl (time, ev_type, actor, message, details_json) VALUES (%s, %s, %s, %s, %s::jsonb)",
                    (now_iso, ev_type, actor, message, json.dumps(details or {})),
                )
            conn.commit()

    def fetch_audit_logs(self, limit: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, time::text, ev_type, actor, message, details_json FROM audit_logs_tbl ORDER BY id DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
        return [
            {
                "id": r[0],
                "time": r[1],
                "type": r[2],
                "actor": r[3],
                "message": r[4],
                "details": r[5] if isinstance(r[5], dict) else json.loads(r[5] or "{}"),
            }
            for r in rows
        ]

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, email, role, full_name, hospital_id, password_hash, is_active, created_at::text FROM users_tbl WHERE LOWER(email) = LOWER(%s)",
                    (email.strip(),),
                )
                row = cur.fetchone()
        if not row:
            return None
        return {
            "id": row[0],
            "email": row[1],
            "role": row[2],
            "name": row[3],
            "hospitalId": row[4],
            "passwordHash": row[5],
            "isActive": bool(row[6]),
            "createdAt": row[7],
        }

    def upsert_user(
        self,
        email: str,
        role: str,
        full_name: str,
        hospital_id: int | None,
        password_hash: str,
        is_active: bool,
        now_iso: str,
    ) -> dict[str, Any]:
        norm_email = email.strip().lower()
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users_tbl (email, role, full_name, hospital_id, password_hash, is_active, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (email) DO UPDATE SET
                        role=EXCLUDED.role,
                        full_name=EXCLUDED.full_name,
                        hospital_id=EXCLUDED.hospital_id,
                        password_hash=EXCLUDED.password_hash,
                        is_active=EXCLUDED.is_active,
                        updated_at=EXCLUDED.updated_at
                    """,
                    (norm_email, role, full_name, hospital_id, password_hash, is_active, now_iso, now_iso),
                )
            conn.commit()
        user = self.get_user_by_email(norm_email)
        assert user is not None
        user.pop("passwordHash", None)
        return user

    def list_users(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, email, role, full_name, hospital_id, is_active, created_at::text FROM users_tbl ORDER BY id ASC"
                )
                rows = cur.fetchall()
        return [
            {
                "id": r[0],
                "email": r[1],
                "role": r[2],
                "name": r[3],
                "hospitalId": r[4],
                "isActive": bool(r[5]),
                "createdAt": r[6],
            }
            for r in rows
        ]

    def revoke_token(self, jti: str, exp: int, now_iso: str) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO revoked_tokens_tbl (jti, expires_at, revoked_at) VALUES (%s, %s, %s) ON CONFLICT (jti) DO NOTHING",
                    (jti, int(exp), now_iso),
                )
                cur.execute("DELETE FROM revoked_tokens_tbl WHERE expires_at < %s", (int(exp) - 86400,))
            conn.commit()

    def is_token_revoked(self, jti: str, now_epoch: int) -> bool:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM revoked_tokens_tbl WHERE jti = %s", (jti,))
                return cur.fetchone() is not None


def create_db_adapter(db_path: Path, database_url: str | None = None, migrations_dir: Path | None = None) -> BaseDbAdapter:
    url = (database_url or "").strip()
    if url.startswith(("postgres://", "postgresql://")):
        return PostgresAdapter(url, migrations_dir or (db_path.parent / "migrations"))
    if url.startswith("sqlite:///"):
        resolved = Path(url[len("sqlite:///"):])
        if not resolved.is_absolute():
            resolved = db_path.parent / resolved
        return SqliteAdapter(resolved)
    return SqliteAdapter(db_path)
