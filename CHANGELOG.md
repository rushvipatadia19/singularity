# AarogyaMarg Changelog — V1 Stabilization

## Security & Authentication
- Replaced client-trusted role parameters and `sessionStorage` auth with HMAC-SHA256 signed `HttpOnly` session cookies and Bearer tokens (`/api/login`, `/api/logout`, `/api/session`) backed by SQLite-persisted secrets.
- Enforced server-side RBAC, assigned-hospital scoping for `hospital` admins, and role-based patient PII redaction on `/api/state` and `/api/stream`.
- Restricted static file handler strictly to explicit allowed client assets (`index.html`, `login.html`, `arogyamarg.html`, `favicon.ico`) so `.db` and `.py` files cannot be downloaded publicly.

## Matching, Concurrency & Capacity Reliability
- Fixed ineligible/stale dispatch bypass on `POST /api/assignments` with atomic `BEGIN IMMEDIATE` validation.
- Fixed `NO_ELIGIBLE_HOSPITAL` handling (`bestId: None`, explicit blocker state, audited `/intervention` endpoint).
- Added atomic SQLite ambulance allocation (`ambulances_tbl` unique `assignment_id`) and canonical ambulance lifecycle transitions.
- Implemented atomic hospital capacity accounting (`Total`, `Occupied`, `Reserved`, `Free`) with SQLite `CHECK` invariants, concurrent race safety, idempotent `/accept`, TTL expiration, diversion transfer/release, handover conversion, and discharge restoration.
- Switched hospital freshness evaluation to dynamic elapsed UTC time from `lastUpdatedAt` (rejecting missing, invalid, or >2m future timestamps) on both Python and JS.
- Enforced strict integer/boolean/non-finite JSON input checks and contradictory ED status guards (`At Capacity` + `Available` -> `422`).

## Routing, Synchronization & Quality
- Standardized IST (`Asia/Kolkata`) automatic peak-hour traffic logic on backend and frontend.
- Fixed OSRM route caching keys, added coordinate validation, guarded async selection against out-of-order race overwrites, and clearly marked offline curved route fallbacks.
- Separated SSE ambulance telemetry ticks (`event: tick`) from structural `event: state` updates and preserved active hospital editor form drafts across live broadcasts.
- Replaced hardcoded guided demo narration with dynamic live state reporting.
- Added isolated regression test suite (`tests/test_aarogyamarg.py`) and 192-scenario parity benchmark (`tests/benchmark_192.py`).
