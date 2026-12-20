# AarogyaMarg V1 — Verification & Test Report

**Environment:** Local Windows workspace (`http://127.0.0.1:8080` / `http://localhost:8080`), Python 3 (`server.py`), SQLite (`arogyamarg_state.db`), Node.js v24.15.0 (headless JS syntax & matching parity runner).
**Test Isolation:** All automated tests executed against isolated `tempfile.TemporaryDirectory()` databases on ephemeral port `0` (`tests/test_aarogyamarg.py`) or deterministic in-memory simulations (`tests/benchmark_192.py`). The user's `arogyamarg_state.db` (`237,568` bytes) and pre-V1 backup `arogyamarg_state.db.bak` (`106,496` bytes) were preserved.

---

## 1. Automated Regression Suite (`python -m unittest tests.test_aarogyamarg -v`)

**Result:** **8 / 8 passed (`Ran 8 tests in 2.276s — OK`)**

| Test Method | Verified Behavior | Result |
|---|---|---|
| `test_01_matching_gate_and_ranking` | Mandatory clinical resource gate, exclusion of ventilator-short `HOSP-01`, stale `HOSP-05`, full `HOSP-04`; weighted scoring (`60% R · 30% T · 10% D`); `POST /api/assignments` rejects ineligible hospital (`422`) and allows eligible hospital (`201`) | PASS |
| `test_02_freshness_boundaries_and_invalid_timestamps` | Dynamic UTC elapsed freshness check at `29m` (valid), `30m` (valid), `31m` (unverified), `95m` (unverified), plus missing, non-ISO, and `+15m` future timestamps | PASS |
| `test_03_only_unverified_and_no_eligible_hospital` | Explicit `NO_ELIGIBLE_HOSPITAL` with `bestId: None`, dispatch `422` rejection when only unverified/incomplete hospitals exist, and audited dispatcher `POST /api/emergencies/<id>/intervention` | PASS |
| `test_04_deterministic_tie_breaking` | Identical inputs across shuffled hospital order produce identical deterministic ranked hospital IDs and bounded `[0, 1]` finite scores | PASS |
| `test_05_validation_rejects_bad_inputs` | Rejects out-of-range lat/lng, `NaN`, unknown/duplicate/empty resources, `null`/`>=150` ages (`400`), fractional/boolean/overflow capacity (`999` on `14` total), and contradictory `At Capacity` + `Available` readiness (`422`) | PASS |
| `test_06_auth_rbac_and_static_allowlist` | Enforces `401 UNAUTHORIZED` unauthenticated access; blocks `/server.py`, `/arogyamarg_state.db`, `/README.md`, `/.gitignore` (`404`); enforces role restrictions (`403`), hospital-ID scoping, and PII redaction for `sysadmin` | PASS |
| `test_07_concurrency_and_restart_persistence` | Simultaneous double-booking of `AMB-01` yields one `201` and one `409 AMBULANCE_BUSY`; single-bed race rejects second reservation; server restart preserves reservation invariants and allows clean capacity release | PASS |
| `test_08_frontend_backend_matching_parity` | Compares Python `match_hospitals()` against JS `matchHospitalsLocal()` (loaded directly from `arogyamarg.html`) across eligible set, `bestId`, exclusion lists, rankings, and scores | PASS |

---

## 2. 192-Scenario Synthetic Benchmark & FE/BE Parity (`python tests/benchmark_192.py`)

Evaluated across **8 emergency types × 12 Mumbai areas × 2 monsoon states (`False`, `True`)** at moderate traffic (`1.25x`) using default `60/30/10` weights against an independent clinical eligibility oracle and headless Node `matchHospitalsLocal` runner:

```json
{
  "totalScenarios": 192,
  "eligibleRecommendations": 192,
  "interventionRequired": 0,
  "baselineNearestEligibilityFailures": 41,
  "floodRecommendationChanges": 10,
  "incorrectExclusions": 0,
  "invalidAssignments": 0,
  "feBeDiscrepancies": 0
}
```

- **Baseline comparison:** A naive nearest-hospital baseline failed clinical eligibility in **41 / 192** synthetic scenarios, compared to **0** invalid assignments in AarogyaMarg's clinical-gate matcher.
- **Zero drift:** `feBeDiscrepancies: 0` across all 192 Python vs. browser-JS comparisons.

---

## 3. Inline JavaScript Syntax Validation (`node --check`)

Verified after the final HTML/CSS/JS edit across all three frontend pages:
- `index.html` inline script blocks (`#0`, `#1`): **OK**
- `login.html` inline script block (`#0`): **OK**
- `arogyamarg.html` inline script block (`#0`): **OK**

---

## 4. End-to-End Browser QA Verification (`http://localhost:8080`)

Executed via live browser automation against running `python server.py` (`task-661`):
1. **Landing Page (`/` at `1440x900`):** HTTP 200, intact 3D hero & controls, **0** console errors, **0** failed requests.
2. **Authentication Flow (`/login`):** Role sign-in issued `HttpOnly` session cookie and redirected to `/arogyamarg.html?view=dashboard` showing **Live Server SSE**.
3. **Dispatcher Emergency & Smart Matching:** Submitted Major trauma in Andheri (`AMB-01`) -> ranked 6 eligible hospitals (`Powai Advanced Care Hospital (SIMULATED)` `#1`, score `0.693`), excluded ventilator-short `Andheri Metro Trauma Hospital`, and dispatched `EMG-1042` (`AMB-01`, `5.2 km`, ETA `14 min`).
4. **Hospital Admin Scoping & Rejection/Diversion:** Switching to Hospital Admin scoped to `HOSP-10 · Powai Advanced Care Hospital` (hospital selector locked, `#tab-admin` hidden). Clicking **Reject & Re-route** (`POST /api/prealerts/1/divert`) diverted `EMG-1042` to `Bandra Lifeline Medical Centre (SIMULATED)` (ETA `27 min`).
5. **System Admin, Arrival & Persistence Reload:** System Admin viewed full 12-hospital directory (`HOSP-05 Borivali` flagged `Unverified`, `95m ago`), weight sliders (`60/30/10`), and audit log; marked `EMG-1042` **Arrived** (`AMB-01` returned to `Available`); confirmed persistence across page reload.
6. **Guided Demo Walkthrough:** Ran all 8 steps; narration dynamically reported live winning hospital (`Powai Advanced Care Hospital`, `0.693`), real exclusion reason (`No free ventilator`), and real ETA (`~14 min`).
7. **Responsive, Z-Index & Sign-Out Checks:** Verified sticky header stays above Leaflet map zoom (`+/-`) controls when scrolling at `1440x900`, `.grid2-dash` stacks cleanly at `390x844` with internal `#dash-cases-table` horizontal scrolling and zero page-level horizontal scrollbar, and **Sign out** redirects cleanly to `/login`.
8. **Console & Network:** **0** browser console errors; all interactive API calls returned `HTTP 200` (only expected `net::ERR_ABORTED` on SSE/health requests interrupted by intentional reloads).
