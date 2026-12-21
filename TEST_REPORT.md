# AarogyaMarg — Complete Verification & Test Report

**Environment:** Local Windows workspace (`http://0.0.0.0:8080` / `http://127.0.0.1:8080`), Python 3 (`server.py`, `db_adapter.py`), SQLite (`arogyamarg_state.db`), Node.js v24.15.0.  
**Test Isolation:** Automated unit/integration tests run against isolated `tempfile.TemporaryDirectory()` SQLite databases on ephemeral port `0`; the user's `arogyamarg_state.db` was preserved.

---

## 1. Automated Regression Suite (`python -m unittest tests.test_aarogyamarg -v`)

**Result:** **13 / 13 passed (`Ran 13 tests in 5.321s — OK`)**

| Test Method | Verified Behavior | Result |
|---|---|---|
| `test_01_matching_gate_and_ranking` | Mandatory clinical resource gate, ventilator/freshness exclusions, weighted scoring (`60% R · 30% T · 10% D`) | PASS |
| `test_02_freshness_boundaries_and_invalid_timestamps` | Dynamic UTC elapsed check at `29m`, `30m`, `31m`, `95m`, `None`, invalid string, `+15m` future | PASS |
| `test_03_only_unverified_and_no_eligible_hospital` | `NO_ELIGIBLE_HOSPITAL` with `bestId: None`, `UNVERIFIED_ONLY`, audited `/intervention` | PASS |
| `test_04_deterministic_tie_breaking` | Identical deterministic rankings and finite bounded `[0, 1]` scores | PASS |
| `test_05_validation_rejects_bad_inputs` | Rejects malformed JSON, `NaN`, invalid coords/age/resources, fractional/bool/overflow beds, contradictory readiness (`422`) | PASS |
| `test_06_auth_rbac_and_static_allowlist` | Enforces `401`, blocks `/server.py` & `.db` (`404`), hospital scoping (`403`), PII redaction | PASS |
| `test_07_concurrency_and_restart_persistence` | Simultaneous ambulance double-booking (`[201, 409]`), resource-loss review flag, restart persistence | PASS |
| `test_08_frontend_backend_matching_parity` | Headless Node vs Python `match_hospitals()` exact parity across eligibles, `bestId`, and scores | PASS |
| `test_09_health_and_runtime_config_endpoints` | `/health`, `/api/health` (`200`, `dbEngine=sqlite`, no secrets), `/config.js` (no hardcoded demo pin) | PASS |
| `test_10_unique_user_password_hashing_rate_limit_and_revocation` | Per-user `scrypt`/`Argon2id` password hashes (`/api/users`), scoped login, expired token `401`, `/api/logout` `jti` revocation, rate limiting (`429`), `ALLOW_DEMO_LOGIN=False` (`403`) | PASS |
| `test_11_concurrent_hospital_bed_reservation_and_diversion` | Concurrent `/api/prealerts/<id>/accept` race on 1 free ICU bed (`[200, 409]`), diversion release & backup reassignment | PASS |
| `test_12_sse_stream_and_osrm_fallback_resilience` | Authenticated `/api/stream` SSE `event: state` delivery; `getRoadRoute` 2-attempt retry, curved fallback (`FALLBACK_ESTIMATE`), 60s failure cooldown cache | PASS |
| `test_13_ambulance_recommendation_and_full_role_lifecycle` | Capability-aware ambulance recommendation (`AMB-04` ALS Neuro for Stroke), `AUTO` selection skipping `OUT_OF_SERVICE`, crew lifecycle (`AT_PICKUP -> TRANSPORTING -> /arrive -> /complete`), and dispatcher `/cancel` release | PASS |

---

## 2. Benchmark, Build & Migration Dry-Run

- **`python tests/benchmark_192.py`:** Exited `0` — `totalScenarios: 192`, `eligibleRecommendations: 192`, `interventionRequired: 0`, `baselineNearestEligibilityFailures: 41`, `floodRecommendationChanges: 10`, `incorrectExclusions: 0`, `invalidAssignments: 0`, `feBeDiscrepancies: 0`.
- **`python scripts/migrate_postgres.py --dry-run`:** Exited `0` — validated discovery of `001_initial_schema.sql` (`136` lines) and `002_hospital_verification_meta.sql` (`8` lines).
- **`python scripts/build_frontend.py`:** Exited `0` — `Built frontend into dist (apiBase=same-origin)`.
- **`node --check` on inline HTML scripts:** `index.html`, `login.html`, `arogyamarg.html` all `OK`.

---

## 3. Live 4-Role Browser Verification (`http://localhost:8080/`)

- **Dispatcher:** Signed in via `/login` (`demo-2026`); created Stroke/Critical/Dadar emergency with `AUTO` ambulance (`AMB-04` `ALS Neuro & Stroke` recommended at `0.982`); dispatched `EMG-1042` to `Sion Trauma & Emergency Unit (SIMULATED)`; verified dashboard **Cancel** (`EMG-1043` -> `Cancelled`).
- **Ambulance Crew:** Viewed `EMG-1042`, transitioned `EN_ROUTE -> AT_PICKUP -> TRANSPORTING`, and tested `AMB-03` fleet `Mark Out of Service` / `Mark Available`.
- **Hospital Administrator:** Scoped cleanly to `HOSP-08`; confirmed pre-alert, marked patient arrived, and triggered **Discharge / Restore Beds**.
- **System Administrator:** Inspected Operational Statistics & Fleet table, Policy Config, Audit Log, and Provisioned User Accounts table (`POST /api/users`).
- **Responsive & Cleanup:** Checked `390x844` mobile layout (`0` horizontal overflow), verified `0` console errors, reset demo, signed out cleanly, and restored `1440x900` Dispatcher Dashboard (`Live Server SSE`).
