# AarogyaMarg — Smart Ambulance Routing & Hospital Readiness Platform (Mumbai V1)

**The Right Hospital. The Right Route. At the Right Time.**

> **Hackathon Simulation Notice:** All hospital capacity data, specialist schedules, patient records, ambulance locations, and Mumbai traffic/monsoon states in AarogyaMarg are simulated prototype data. This system is not connected to 108 or live hospital networks.

In medical emergencies, taking a patient to the nearest hospital can waste golden-hour minutes if the required ICU bed, ventilator, trauma team, or neurosurgeon is unavailable. **AarogyaMarg** enforces clinical readiness and data freshness as hard eligibility gates before ranking hospitals (`60% Readiness · 30% Travel Time · 10% Distance`), coordinating ambulance dispatch, and sending hospital pre-alerts.

---

## Core Architecture

- **Public 3D Landing Page (`/`, [index.html](file:///c:/Users/Rushvi/OneDrive/Desktop/A/index.html)):** Interactive Three.js architectural Mumbai hero, GSAP storytelling, read-only matching & monsoon previews.
- **Role-Based Sign-In (`/login`, [login.html](file:///c:/Users/Rushvi/OneDrive/Desktop/A/login.html)):** Synthetic demo login issuing HMAC-SHA256 `HttpOnly` session cookies for 4 roles:
  - Emergency Dispatcher
  - Ambulance Crew
  - Hospital Administrator (scoped to assigned hospital)
  - System Administrator (network directory, weights, audit log; patient PII redacted)
- **Operational App (`/arogyamarg.html`):** Central Dispatcher Dashboard, Emergency Registration & Routing (Leaflet + OSRM with approximate fallback), Hospital Pre-Alerts & Capacity Desk, and Network Administration.
- **Hardened Python Backend ([server.py](file:///c:/Users/Rushvi/OneDrive/Desktop/A/server.py)):** Zero-dependency Python 3 server + SQLite (`arogyamarg_state.db`) with `BEGIN IMMEDIATE` atomic locking, resource reservations, dynamic `Asia/Kolkata` traffic & UTC data-freshness validation, and role-filtered Server-Sent Events (`/api/stream`).

---

## Dependencies

- **Backend:** Python 3.10+ standard library (`http.server`, `sqlite3`, `hmac`, `hashlib`, `zoneinfo`, `threading`) — zero pip packages required.
- **Frontend:** Vanilla HTML/CSS/JS; CDN scripts for Leaflet (`1.9.4`), Three.js / GSAP (landing page), Google Fonts (`Inter`, `IBM Plex Mono`), and optional `router.project-osrm.org` driving routes.
- **Testing:** Node.js (used by test harness for headless JS-vs-Python matching parity verification).

---

## Running Locally

```powershell
python server.py
```

Open **http://127.0.0.1:8080/** (or **http://localhost:8080/**) in your browser. Database state persists in `arogyamarg_state.db` (backup stored in `arogyamarg_state.db.bak`).

---

## Running Tests & Benchmark

All tests run against isolated temporary SQLite databases and do **not** modify saved application data:

```powershell
# 1. Automated unittest regression suite (matching, freshness, validation, concurrency, security, parity)
python -m unittest tests.test_aarogyamarg -v

# 2. 192-scenario benchmark & Python/JS parity check
python tests/benchmark_192.py
```

See [DEPLOYMENT.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/DEPLOYMENT.md), [AUDIT_REPORT.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/AUDIT_REPORT.md), [API_CONTRACT.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/API_CONTRACT.md), [TEST_REPORT.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/TEST_REPORT.md), [CHANGELOG.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/CHANGELOG.md), and [KNOWN_LIMITATIONS.md](file:///c:/Users/Rushvi/OneDrive/Desktop/A/KNOWN_LIMITATIONS.md) for deployment, PostgreSQL migrations, API contracts, and test records.
