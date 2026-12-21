-- AarogyaMarg PostgreSQL Migration 002: Hospital & Resource Verification Metadata
-- Run via scripts/migrate_postgres.py (idempotent, non-destructive)

ALTER TABLE hospitals_tbl
    ADD COLUMN IF NOT EXISTS verification_status TEXT NOT NULL DEFAULT 'SIMULATED';

ALTER TABLE hospitals_tbl
    ADD COLUMN IF NOT EXISTS resource_meta_json JSONB NOT NULL DEFAULT '{}'::jsonb;
