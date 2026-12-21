# AarogyaMarg — Deployment, PostgreSQL Migration & Operations Guide

## 1. Local Development (SQLite)

Zero external pip dependencies are required for local development:

```powershell
# Optional: copy .env.example to .env and customize
copy .env.example .env

# Start backend + static frontend on HOST=0.0.0.0 PORT=8080
python server.py
```

Open `http://127.0.0.1:8080/` (or `http://localhost:8080/`). Local state persists in `arogyamarg_state.db`.

To build the static Vercel bundle locally (`dist/` + `dist/config.js`):
```powershell
python scripts/build_frontend.py
```

---

## 2. Database Setup & PostgreSQL Migrations

AarogyaMarg supports SQLite locally (`DATABASE_URL` unset or `sqlite:///...`) and PostgreSQL in production (`DATABASE_URL=postgresql://...`) via `db_adapter.py`.

### Apply Idempotent PostgreSQL Migrations
```bash
pip install -r requirements.txt
export DATABASE_URL="postgresql://USER:PASSWORD@HOST:5432/aarogyamarg?sslmode=require"

# Preview migrations safely without connecting:
python scripts/migrate_postgres.py --dry-run

# Apply schema migrations 001 and 002 (non-destructive CREATE TABLE/ADD COLUMN IF NOT EXISTS):
python scripts/migrate_postgres.py
```
`server.py` also invokes `PostgresAdapter.init_schema()` safely on startup if `DATABASE_URL` points to PostgreSQL.

### Backup & Restore Instructions

**SQLite (local):**
```powershell
# Safe backup (pause writes or use sqlite3 .backup):
python -c "import sqlite3; s=sqlite3.connect('arogyamarg_state.db'); d=sqlite3.connect('arogyamarg_state.db.backup'); s.backup(d); d.close(); s.close()"

# Restore (stop server first):
copy arogyamarg_state.db.backup arogyamarg_state.db
```

**PostgreSQL (production):**
```bash
# Backup:
pg_dump "$DATABASE_URL" --format=custom --file=aarogyamarg_backup.dump

# Restore (into target empty database):
pg_restore --clean --if-exists --dbname="$DATABASE_URL" aarogyamarg_backup.dump
```

---

## 3. Unified Deployment on Render (Recommended)

`server.py` serves both the static frontend (`/`, `/login`, `/arogyamarg.html`, `/config.js`) and all JSON/SSE APIs from a single Render Web Service. Deploying both on Render ensures same-origin `HttpOnly; SameSite=Lax; Secure` cookies work in every browser without third-party cookie restrictions.

### Exact Render Service Settings
- **Runtime:** Python (`3.12.8` via `.python-version` / `PYTHON_VERSION`)
- **Build Command:** `pip install -r requirements.txt`
- **Start Command:** `python server.py`
- **Health Check Path:** `/health` (supports both `GET` and `HEAD`)
- **Bind Address & Port:** `server.py` binds automatically to `HOST=0.0.0.0` and Render's injected `PORT` env var.

### Required Environment Variables on Render
| Variable | Value / Source | Purpose |
|---|---|---|
| `PYTHON_VERSION` | `3.12.8` | Locks Python 3.12+ for type unions, `zoneinfo`, and `Path.is_relative_to`. |
| `ENV` | `production` | Enables strict `SESSION_SECRET`, HTTPS `Secure` cookies, and persistent-DB enforcement. |
| `HOST` | `0.0.0.0` | Exposes server to Render's reverse proxy. |
| `SESSION_SECRET` | Random 32+ byte secret (`generateValue: true`) | Signs HMAC-SHA256 sessions (never defaults to weak secrets in prod). |
| `DATABASE_URL` | Render PostgreSQL Internal URL | Stores state, hospitals, reservations, users, revoked JTIs, and audit logs persistently. |
| `ALLOW_DEMO_LOGIN` | `"true"` (hackathon/staging) or `"false"` (strict) | Controls access to `demo-2026` 4-role judge demo login. |
| `CORS_ALLOWED_ORIGINS` | `""` (empty if unified on Render; or `https://your-app.vercel.app`) | Allows cross-origin frontend access only if split onto Vercel. |

> **Persistence Safety Guard:** In `ENV=production`, `server.py` **refuses to silently fall back to ephemeral container SQLite**. You must provide either `DATABASE_URL` (`postgresql://...`), a Render Persistent Disk (`SQLITE_DB_PATH=/var/data/arogyamarg_state.db`), or explicitly set `ALLOW_EPHEMERAL_SQLITE=true` if running a non-persistent demo.

### Deploy via Blueprint (`render.yaml`) or Manual Web Service
1. Push the repository to GitHub (never commit `.env`, `.db`, or `.bak` files).
2. In Render Dashboard → **New → Blueprint**, select your repo (reads `render.yaml` to provision `aarogyamarg` + `aarogyamarg-db` Postgres), **or** create a Web Service + Postgres manually with the table settings above.
3. Wait for startup (`init_schema()` automatically applies `migrations/001` & `002` inside a PostgreSQL advisory lock, or run `python scripts/migrate_postgres.py` via Render Shell).
4. Verify `GET https://<your-service>.onrender.com/health` returns `{"ok": true, "dbEngine": "postgresql", ...}` and open `/login` to verify the 4 demo roles.

---

## 4. Frontend Deployment (Vercel)

1. Import the GitHub repository into Vercel.
2. Vercel reads `vercel.json`:
   - **Build Command:** `python3 scripts/build_frontend.py`
   - **Output Directory:** `dist`
3. In Vercel Project Settings → Environment Variables, set:
   - `API_BASE_URL=https://<your-render-service>.onrender.com`
   - Optional: `OSRM_BASE_URL=https://router.project-osrm.org`
4. **Recommended Reverse-Proxy Alternative for Cookies:** Because Safari/Chrome may restrict cross-site `SameSite=None` third-party cookies between `*.vercel.app` and `*.onrender.com`, for seamless session cookies without cross-origin restrictions, either map custom subdomains under the same root domain (e.g. `app.yourdomain.com` + `api.yourdomain.com`) or add `/api/:path*` + `/config.js` Vercel rewrites pointing to your Render URL with `API_BASE_URL` left empty.

---

## 5. Troubleshooting

| Symptom | Cause | Resolution |
|---|---|---|
| Startup error `SESSION_SECRET environment variable is required when ENV=production` | `ENV=production` without valid `SESSION_SECRET` | Generate a 32-byte random hex secret and set `SESSION_SECRET` in Render/host env vars. |
| Startup error `psycopg is not installed` | `DATABASE_URL=postgresql://...` set without installing packages | Run `pip install -r requirements.txt` (includes `psycopg[binary]`). |
| Redirect loop `/arogyamarg.html` -> `/login` on Vercel + Render | Browser blocking third-party cookies across domains | Ensure Render uses HTTPS (`X-Forwarded-Proto: https`), set exact `CORS_ALLOWED_ORIGINS`, or proxy `/api/*` through same-origin domain/Vercel rewrites. |
| Routes show `(Approx. fallback — OSRM unavailable)` | Public `router.project-osrm.org` timed out (>2.2s) or rate-limited | Non-fatal fallback; curved estimate keeps UI responsive with 60s cooldown cache. Configure private OSRM via `OSRM_BASE_URL` if needed. |
| `429 Too Many Requests` on `/api/login` | Brute-force protection triggered (`LOGIN_RATE_LIMIT_MAX`) | Wait `LOGIN_RATE_LIMIT_WINDOW_SEC` (default 60s) or adjust limits via env vars. |
