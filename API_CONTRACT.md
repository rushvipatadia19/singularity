# AarogyaMarg V1 — HTTP API & Security Contract

All operational endpoints require an authenticated HMAC-SHA256 session (`HttpOnly` cookie `am_session` set by `/api/login` or `Authorization: Bearer <token>` header), except health, login/session endpoints, and the public read-only landing simulation preview `/api/match`.

## 1. Authentication & Session

| Method & Path | Access | Description | Errors |
|---|---|---|---|
| `POST /api/login` | Public | Issues signed session cookie + token for `{role, pass, hospitalId?}`. Demo pin: `demo-2026`. | `400 INVALID_ROLE`, `401 INVALID_CREDENTIALS`, `404 HOSPITAL_NOT_FOUND` |
| `POST /api/logout` | Public | Clears `am_session` cookie. | — |
| `GET /api/session` | Authenticated | Returns `{authenticated: true, user: {role, label, name, email, hospitalId, defaultView}}`. | `401 UNAUTHORIZED` |
| `GET /api/health` | Public | Returns `{ok, service, schemaVersion, time}`. | — |

## 2. Permission Matrix

| Capability / Endpoint | `dispatcher` | `ambulance` | `hospital` | `sysadmin` |
|---|---|---|---|---|
| `GET /api/state` & `GET /api/stream` (SSE) | Full operational state | Masked patient contact | Scoped pre-alerts + masked contact | Redacted `patientName` / `contactNumber` |
| `POST /api/match` | Allowed (public preview) | Allowed | Allowed | Allowed |
| `POST /api/emergencies` | Allowed | Allowed | `403` Denied | Allowed |
| `POST /api/assignments` | Allowed (override allowed) | Allowed (override `403`) | `403` Denied | Allowed (override allowed) |
| `POST /api/emergencies/<id>/intervention` | Allowed | `403` Denied | `403` Denied | Allowed |
| `POST /api/assignments/<id>/arrive` | Allowed | Allowed | Allowed | Allowed |
| `POST /api/assignments/<id>/cancel` | Allowed | `403` Denied | `403` Denied | Allowed |
| `POST /api/assignments/<id>/complete` | Allowed | `403` Denied | Allowed | Allowed |
| `PATCH /api/hospitals/<id>` | `403` Denied | `403` Denied | **Scoped to assigned `hospitalId`** | Allowed (all hospitals) |
| `POST /api/prealerts/<id>/accept\|divert` | Allowed | `403` Denied | **Scoped to assigned `hospitalId`** | Allowed (all hospitals) |
| `POST /api/ambulances/<code>/status` | Allowed | Allowed | `403` Denied | Allowed |
| `POST /api/conditions` | Allowed | Allowed | `403` Denied | Allowed |
| `POST /api/weights` & `POST /api/config` | Allowed | `403` Denied | `403` Denied | Allowed |
| `GET /api/audit` | Allowed | `403` Denied | `403` Denied | Allowed |
| `POST /api/reset` | Allowed | `403` Denied | `403` Denied | Allowed |

## 3. Structured Error Format

All errors return JSON:
```json
{
  "error": "Human-readable actionable explanation",
  "code": "MACHINE_READABLE_CODE",
  "details": {}
}
```
Common status codes: `400` (`INVALID_JSON`, `INVALID_COORDS`, `MISSING_RESOURCES`, `INVALID_RESOURCES`, `DUPLICATE_RESOURCES`, `INVALID_INTEGER`, `INVALID_BOOLEAN`), `401` (`UNAUTHORIZED`), `403` (`HOSPITAL_SCOPE_FORBIDDEN`, `OVERRIDE_FORBIDDEN`, `*_FORBIDDEN`), `404` (`*_NOT_FOUND`), `409` (`AMBULANCE_BUSY`, `CAPACITY_EXHAUSTED`, `EMERGENCY_NOT_ASSIGNABLE`, `INVALID_STATE_TRANSITION`), `422` (`HOSPITAL_INELIGIBLE`, `HOSPITAL_UNAVAILABLE`, `HOSPITAL_DATA_STALE`, `CAPACITY_INVARIANT_VIOLATION`, `CONTRADICTORY_HOSPITAL_STATE`).
