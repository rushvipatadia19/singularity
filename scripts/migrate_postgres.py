#!/usr/bin/env python3
"""Idempotent, non-destructive PostgreSQL migration runner for AarogyaMarg.

Usage:
    DATABASE_URL=postgresql://... python scripts/migrate_postgres.py
    python scripts/migrate_postgres.py --dry-run
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
MIGRATIONS_DIR = ROOT_DIR / "migrations"


def list_migrations() -> list[tuple[int, str, Path]]:
    items: list[tuple[int, str, Path]] = []
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        prefix = path.name.split("_", 1)[0]
        if prefix.isdigit():
            items.append((int(prefix), path.name, path))
    return items


def run_migrations(database_url: str, dry_run: bool = False) -> int:
    migrations = list_migrations()
    if not migrations:
        print("No SQL migration files found.")
        return 0

    if dry_run:
        print(f"[DRY-RUN] Discovered {len(migrations)} PostgreSQL migration(s):")
        for ver, name, path in migrations:
            sql = path.read_text(encoding="utf-8")
            print(f"  - {ver:03d}: {name} ({len(sql.splitlines())} lines)")
        return 0

    if not database_url.startswith(("postgres://", "postgresql://")):
        print("ERROR: DATABASE_URL must start with postgresql:// or postgres://", file=sys.stderr)
        return 2

    try:
        import psycopg
    except ImportError:
        print(
            "ERROR: psycopg is not installed. Run `pip install -r requirements.txt` first.",
            file=sys.stderr,
        )
        return 2

    with psycopg.connect(database_url, autocommit=False) as conn:
        with conn.cursor() as cur:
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

            for ver, name, path in migrations:
                if ver in applied:
                    print(f"[SKIP] Migration {ver:03d} ({name}) already applied.")
                    continue
                sql = path.read_text(encoding="utf-8")
                print(f"[APPLY] Migration {ver:03d} ({name})...")
                cur.execute(sql)
                cur.execute(
                    "INSERT INTO schema_migrations (version, name) VALUES (%s, %s) ON CONFLICT (version) DO NOTHING",
                    (ver, name),
                )
        conn.commit()
    print("All PostgreSQL migrations completed safely.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Apply AarogyaMarg PostgreSQL migrations safely.")
    parser.add_argument("--dry-run", action="store_true", help="Validate and list migrations without connecting.")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL", ""), help="PostgreSQL connection URI.")
    args = parser.parse_args()
    return run_migrations(args.database_url, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
