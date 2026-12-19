# ArogyaMarg — Golden-Hour Ambulance Routing & Hospital Pre-Alert

**The right hospital. The right route. Right now.**

ArogyaMarg is a real-time emergency decision engine for Mumbai that matches patients to the most clinically suitable reachable hospital (rather than blindly routing to the nearest hospital), dispatches ambulances along live routes, and pushes advance pre-alerts to the receiving ER team.

## Features

- **3D Interactive Landing Page (`index.html`)**: Three.js Mumbai digital twin with live server status feed and direct quick-launch links into any dashboard or Auto Demo.
- **Two-Stage Clinical Matching Engine**:
  - **Stage 1 — Clinical Eligibility**: Validates mandatory resources (`ICU Bed`, `Ventilator`, `Trauma Team`, `Cath Lab`, `CT Scan`, `Blood Bank`, specialists, etc.) and flags feeds older than 30 minutes as `UNVERIFIED`.
  - **Stage 2 — Weighted Scoring**: Ranks eligible hospitals using `Score = wR·R + wT·T + wD·D` (default `0.6·R + 0.3·T + 0.1·D`) with Monsoon flood-delay adjustments and live weight tuning.
- **Three Synchronized Dashboards (`arogyamarg.html`)**:
  - **🚑 Ambulance Terminal**: Emergency intake, map pin drop, OSRM road routing (with urban corridor fallback), live ambulance telemetry, and `MM:SS` ETA countdown.
  - **📡 Dispatcher Command**: Citywide Leaflet readiness map, searchable hospital list, clickable case routes, manual reassignment, clinical analytics, and event audit log.
  - **🏥 Hospital ER Feed**: Incoming pre-alerts with resource readiness checklist, `Accept & Prep ER`, `Divert Case` (automatic re-match from ambulance's live position), and live capacity/specialist editor.
- **Zero-Dependency Backend (`server.py`)**: Python 3 standard-library HTTP server with SQLite persistence (`arogyamarg_state.db`), live ambulance route simulation, and Server-Sent Events (`/api/stream`) for multi-tab synchronization (plus automatic `localStorage` + `BroadcastChannel` offline fallback).

## Quick Start

### Prerequisites
- Python 3.10+ (tested on Python 3.14, zero external pip packages required)

### Run Locally

```bash
python server.py
```

Or on Windows, double-click `start.bat`.

Then open:
- **Landing Page:** http://localhost:8080/
- **Ambulance View:** http://localhost:8080/arogyamarg.html?view=ambulance
- **Dispatcher View:** http://localhost:8080/arogyamarg.html?view=dispatch
- **Hospital View:** http://localhost:8080/arogyamarg.html?view=hospital
- **Auto Demo Mode:** http://localhost:8080/arogyamarg.html?demo=1

## Project Structure

```text
.
├── index.html        # 3D Three.js Mumbai landing page
├── arogyamarg.html   # Full prototype UI (Ambulance, Dispatcher, Hospital, Demo Mode)
├── server.py         # Python HTTP + REST API + SQLite + SSE backend
├── start.bat         # Windows one-click server & browser launcher
├── .gitignore
└── README.md
```

## API Endpoints

- `GET /api/health` — Server health check
- `GET /api/state` — Full system state snapshot
- `GET /api/stream` — Server-Sent Events (SSE) live state stream
- `POST /api/match` — Run two-stage hospital matching
- `POST /api/emergencies` — Create emergency & evaluate hospitals
- `POST /api/assignments` — Confirm hospital assignment, dispatch ambulance & send pre-alert
- `POST /api/prealerts/<id>/accept` — Hospital accepts pre-alert
- `POST /api/prealerts/<id>/divert` — Hospital diverts case & triggers re-match
- `POST /api/assignments/<id>/arrive` — Complete patient handover
- `PATCH /api/hospitals/<id>` — Update hospital capacity, specialists, or staleness
- `POST /api/weights` — Update normalized `R`, `T`, `D` scoring weights
- `POST /api/reset` — Reset simulated Mumbai scenario
