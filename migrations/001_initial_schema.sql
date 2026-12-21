-- AarogyaMarg PostgreSQL Migration 001: Core Operational & Auth Schema
-- Run via scripts/migrate_postgres.py (idempotent, non-destructive)

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS app_meta (
    key TEXT PRIMARY KEY,
    val TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS app_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    payload TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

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
    last_updated_at TIMESTAMPTZ NOT NULL,
    updated_by TEXT NOT NULL,
    data_source TEXT NOT NULL,
    CHECK (icu_occupied + icu_reserved <= icu_total),
    CHECK (er_occupied + er_reserved <= er_total),
    CHECK (vent_occupied + vent_reserved <= vent_total)
);

CREATE TABLE IF NOT EXISTS ambulances_tbl (
    code TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    status TEXT NOT NULL,
    assignment_id INTEGER UNIQUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS emergencies_tbl (
    id INTEGER PRIMARY KEY,
    public_id TEXT UNIQUE NOT NULL,
    patient_id TEXT NOT NULL,
    area TEXT NOT NULL,
    lat DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180),
    emergency_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    resources_json JSONB NOT NULL,
    status TEXT NOT NULL,
    ambulance_code TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS assignments_tbl (
    id INTEGER PRIMARY KEY,
    emergency_id INTEGER NOT NULL REFERENCES emergencies_tbl(id),
    hospital_id INTEGER NOT NULL REFERENCES hospitals_tbl(id),
    ambulance_code TEXT NOT NULL REFERENCES ambulances_tbl(code),
    score DOUBLE PRECISION NOT NULL,
    eta_min INTEGER NOT NULL,
    dist_km DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL,
    manual_override BOOLEAN NOT NULL DEFAULT FALSE,
    override_reason TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS prealerts_tbl (
    id INTEGER PRIMARY KEY,
    assignment_id INTEGER NOT NULL REFERENCES assignments_tbl(id),
    hospital_id INTEGER NOT NULL REFERENCES hospitals_tbl(id),
    emergency_id INTEGER NOT NULL REFERENCES emergencies_tbl(id),
    status TEXT NOT NULL,
    eta_min INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS reservations_tbl (
    id INTEGER PRIMARY KEY,
    emergency_id INTEGER NOT NULL,
    assignment_id INTEGER NOT NULL,
    hospital_id INTEGER NOT NULL,
    resources_json JSONB NOT NULL,
    status TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_res_active_emg_hosp
    ON reservations_tbl (emergency_id, hospital_id)
    WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS users_tbl (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('dispatcher', 'ambulance', 'hospital', 'sysadmin')),
    full_name TEXT NOT NULL,
    hospital_id INTEGER NULL REFERENCES hospitals_tbl(id),
    password_hash TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS revoked_tokens_tbl (
    jti TEXT PRIMARY KEY,
    expires_at BIGINT NOT NULL,
    revoked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_revoked_tokens_exp ON revoked_tokens_tbl (expires_at);

CREATE TABLE IF NOT EXISTS audit_logs_tbl (
    id BIGSERIAL PRIMARY KEY,
    time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ev_type TEXT NOT NULL,
    actor TEXT NOT NULL,
    message TEXT NOT NULL,
    details_json JSONB NOT NULL DEFAULT '{}'::jsonb
);
