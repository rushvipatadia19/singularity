#!/usr/bin/env python3
"""AarogyaMarg — Hardened Emergency Ambulance Routing & Hospital Readiness Server.

Zero-dependency Python 3 standard-library server providing:
- Static serving for index.html, login.html, arogyamarg.html + friendly 404 page
- SQLite transactional persistence (arogyamarg_state.db) with BEGIN IMMEDIATE locks,
  relational tables for hospitals, ambulances, reservations, and audit logs
- Strict 8-step Smart Hospital Matching Engine (hard clinical eligibility + freshness + 60/30/10 score)
- Atomic ambulance locking (no double-booking) & canonical lifecycle states
- Atomic hospital bed/ventilator reservation lifecycle (reserve, expire, release, transfer, occupy, restore)
- Server-Sent Events (SSE) multi-tab sync
"""

from __future__ import annotations

import base64
import copy
import datetime as dt
import hashlib
import hmac
import json
import math
import mimetypes
import os
import queue
import secrets
import signal
import sqlite3
import sys
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
try:
    from zoneinfo import ZoneInfo
    IST_TZ = ZoneInfo("Asia/Kolkata")
except Exception:
    IST_TZ = dt.timezone(dt.timedelta(hours=5, minutes=30))

from db_adapter import BaseDbAdapter, create_db_adapter

ROOT_DIR = Path(__file__).resolve().parent


def _load_local_dotenv() -> None:
    """Populate environment variables from local .env if present (never overrides host env)."""
    env_file = ROOT_DIR / ".env"
    if not env_file.is_file():
        return
    try:
        for raw_line in env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip()
            if len(val) >= 2 and ((val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")):
                val = val[1:-1]
            if key:
                os.environ.setdefault(key, val)
    except Exception:
        pass


_load_local_dotenv()

DB_PATH = Path(os.environ["SQLITE_DB_PATH"]).expanduser() if os.environ.get("SQLITE_DB_PATH", "").strip() else (ROOT_DIR / "arogyamarg_state.db")
HOST = os.environ.get("HOST", "0.0.0.0").strip() or "0.0.0.0"
PORT = int(os.environ.get("PORT", "8080"))
ENV = os.environ.get("ENV", "development").strip().lower()
ALLOW_EPHEMERAL_SQLITE = os.environ.get("ALLOW_EPHEMERAL_SQLITE", "false").strip().lower() in {"1", "true", "yes", "on"}
SCHEMA_VERSION = 5
DEFAULT_FRESHNESS_THRESHOLD_MIN = 30
DEFAULT_RESERVATION_TTL_SEC = 1200
SESSION_TTL_SEC = max(300, int(os.environ.get("SESSION_TTL_SEC", "86400")))
LOGIN_RATE_LIMIT_MAX = max(3, int(os.environ.get("LOGIN_RATE_LIMIT_MAX", "12")))
LOGIN_RATE_LIMIT_WINDOW_SEC = max(10, int(os.environ.get("LOGIN_RATE_LIMIT_WINDOW_SEC", "60")))
ALLOW_DEMO_LOGIN = os.environ.get("ALLOW_DEMO_LOGIN", "false" if ENV == "production" else "true").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
DEMO_ACCESS_PIN = os.environ.get("DEMO_ACCESS_PIN", "demo-2026")
CORS_ALLOWED_ORIGINS = {o.strip().rstrip("/") for o in os.environ.get("CORS_ALLOWED_ORIGINS", "").split(",") if o.strip()}
OSRM_BASE_URL = os.environ.get("OSRM_BASE_URL", "https://router.project-osrm.org").strip().rstrip("/")

FLOOD_PRONE_AREAS = {"Andheri", "Sion", "Kurla", "Dadar", "Ghatkopar"}

WATERLOGGING_ZONES = [
    {"id": "wl-1", "name": "Andheri Subway Waterlogging", "area": "Andheri", "lat": 19.1197, "lng": 72.8464, "delayMin": 8},
    {"id": "wl-2", "name": "Sion Circle Flooding", "area": "Sion", "lat": 19.0434, "lng": 72.8617, "delayMin": 9},
    {"id": "wl-3", "name": "Hindmata Junction, Dadar", "area": "Dadar", "lat": 19.0079, "lng": 72.8422, "delayMin": 7},
    {"id": "wl-4", "name": "Kurla LBS Marg Low-Lying Stretch", "area": "Kurla", "lat": 19.0726, "lng": 72.8794, "delayMin": 8},
    {"id": "wl-5", "name": "Milan Subway, Santacruz", "area": "Bandra", "lat": 19.0886, "lng": 72.8414, "delayMin": 6},
]

INITIAL_ROAD_CLOSURES = [
    {
        "id": "rc-1",
        "name": "WEH Andheri Flyover Lane Closure",
        "area": "Andheri",
        "lat": 19.1149,
        "lng": 72.8551,
        "active": False,
        "delayMin": 7,
    },
    {
        "id": "rc-2",
        "name": "Sion-Dharavi Link Road Maintenance",
        "area": "Sion",
        "lat": 19.0462,
        "lng": 72.8548,
        "active": False,
        "delayMin": 6,
    },
    {
        "id": "rc-3",
        "name": "Bandra Kurla Connector Diversion",
        "area": "Bandra",
        "lat": 19.0644,
        "lng": 72.8492,
        "active": False,
        "delayMin": 5,
    },
]

RESOURCE_LABELS = {
    "icu_bed": "ICU bed",
    "er_bed": "Emergency bed",
    "cardiologist": "Cardiologist",
    "neurosurgeon": "Neurosurgeon",
    "trauma_team": "Trauma team",
    "ventilator": "Ventilator",
    "blood_bank": "Blood availability",
}

CANONICAL_AMBULANCE_STATES = {
    "AVAILABLE",
    "ASSIGNED",
    "EN_ROUTE",
    "AT_PICKUP",
    "TRANSPORTING",
    "COMPLETED",
    "OUT_OF_SERVICE",
}

AMBULANCE_TRANSITIONS: dict[str, set[str]] = {
    "AVAILABLE": {"ASSIGNED", "EN_ROUTE", "OUT_OF_SERVICE"},
    "ASSIGNED": {"EN_ROUTE", "OUT_OF_SERVICE", "AVAILABLE"},
    "EN_ROUTE": {"AT_PICKUP", "TRANSPORTING", "COMPLETED", "OUT_OF_SERVICE", "AVAILABLE"},
    "AT_PICKUP": {"TRANSPORTING", "COMPLETED", "OUT_OF_SERVICE"},
    "TRANSPORTING": {"COMPLETED", "OUT_OF_SERVICE"},
    "COMPLETED": {"AVAILABLE", "OUT_OF_SERVICE"},
    "OUT_OF_SERVICE": {"AVAILABLE"},
}

VALID_EMERGENCY_TYPES = {
    "Cardiac arrest",
    "Heart attack",
    "Stroke",
    "Major trauma",
    "Road accident",
    "Obstetric emergency",
    "Respiratory emergency",
    "Other",
}

VALID_SEVERITIES = {"Critical", "Serious", "Stable"}

DEMO_ACCOUNTS: dict[str, dict[str, Any]] = {
    "dispatcher": {
        "role": "dispatcher",
        "label": "Emergency Dispatcher",
        "name": "Meera Deshmukh",
        "email": "dispatcher.mumbai@aarogyamarg.demo",
        "defaultView": "dashboard",
    },
    "ambulance": {
        "role": "ambulance",
        "label": "Ambulance Crew",
        "name": "Ramesh Sawant",
        "email": "crew.amb01@aarogyamarg.demo",
        "defaultView": "emergency",
    },
    "hospital": {
        "role": "hospital",
        "label": "Hospital Administrator",
        "name": "Dr. Kavita Kulkarni",
        "email": "admin.hospital@aarogyamarg.demo",
        "defaultView": "hospital",
    },
    "sysadmin": {
        "role": "sysadmin",
        "label": "System Administrator",
        "name": "Platform Ops Admin",
        "email": "sysadmin@aarogyamarg.demo",
        "defaultView": "admin",
    },
}

ALLOWED_STATIC_FILES = {"index.html", "login.html", "arogyamarg.html", "favicon.ico"}


def hash_password(password: str) -> str:
    """Hash user passwords with Argon2id when argon2-cffi is installed, else stdlib scrypt."""
    if not isinstance(password, str) or len(password) < 8:
        raise BadRequestError("Password must be at least 8 characters.", "WEAK_PASSWORD")
    try:
        from argon2 import PasswordHasher  # type: ignore

        return PasswordHasher().hash(password)
    except ImportError:
        salt = secrets.token_bytes(16)
        n, r, p = 16384, 8, 1
        dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=r, p=p, dklen=32)
        salt_b64 = base64.urlsafe_b64encode(salt).decode("ascii").rstrip("=")
        dk_b64 = base64.urlsafe_b64encode(dk).decode("ascii").rstrip("=")
        return f"$scrypt$n={n},r={r},p={p}${salt_b64}${dk_b64}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify user password against Argon2id, bcrypt, or stdlib scrypt hashes."""
    if not password or not stored_hash:
        return False
    try:
        if stored_hash.startswith("$argon2"):
            from argon2 import PasswordHasher  # type: ignore

            return bool(PasswordHasher().verify(stored_hash, password))
        if stored_hash.startswith(("$2a$", "$2b$", "$2y$")):
            import bcrypt  # type: ignore

            return bool(bcrypt.checkpw(password.encode("utf-8"), stored_hash.encode("utf-8")))
        if stored_hash.startswith("$scrypt$"):
            parts = stored_hash.split("$")
            if len(parts) != 5:
                return False
            params = dict(item.split("=", 1) for item in parts[2].split(","))
            n = int(params["n"])
            r = int(params["r"])
            p = int(params["p"])
            salt = base64.urlsafe_b64decode(parts[3] + "=" * (-len(parts[3]) % 4))
            expected = base64.urlsafe_b64decode(parts[4] + "=" * (-len(parts[4]) % 4))
            actual = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=r, p=p, dklen=len(expected))
            return hmac.compare_digest(actual, expected)
    except Exception:
        return False
    return False


class LoginRateLimiter:
    """Sliding-window in-memory rate limiter for authentication attempts."""

    def __init__(self, max_attempts: int = LOGIN_RATE_LIMIT_MAX, window_sec: int = LOGIN_RATE_LIMIT_WINDOW_SEC) -> None:
        self.max_attempts = max_attempts
        self.window_sec = window_sec
        self.lock = threading.Lock()
        self.attempts: dict[str, list[float]] = {}

    def check(self, key: str) -> None:
        now = time.monotonic()
        cutoff = now - self.window_sec
        with self.lock:
            recent = [t for t in self.attempts.get(key, []) if t > cutoff]
            self.attempts[key] = recent
            if len(recent) >= self.max_attempts:
                retry_after = max(1, int(math.ceil(self.window_sec - (now - recent[0]))))
                raise ApiError(
                    "Too many failed authentication attempts. Please wait before trying again.",
                    status=429,
                    code="RATE_LIMITED",
                    details={"retryAfterSec": retry_after},
                )

    def record_failure(self, key: str) -> None:
        now = time.monotonic()
        cutoff = now - self.window_sec
        with self.lock:
            recent = [t for t in self.attempts.get(key, []) if t > cutoff]
            recent.append(now)
            self.attempts[key] = recent

    def reset(self, key: str) -> None:
        with self.lock:
            self.attempts.pop(key, None)


LOGIN_RATE_LIMITER = LoginRateLimiter()

DATA_SOURCES = {
    "SIMULATED_SEED",
    "HOSPITAL_PORTAL",
    "SYSTEM_ADMIN",
    "TELEMETRY_SYNC",
    "API_UPDATE",
}


class ApiError(Exception):
    """Structured HTTP API exception."""

    def __init__(
        self,
        message: str,
        status: int = 400,
        code: str = "BAD_REQUEST",
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.details = details or {}


class BadRequestError(ApiError):
    def __init__(self, message: str, code: str = "BAD_REQUEST", details: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=400, code=code, details=details)


class ForbiddenError(ApiError):
    def __init__(self, message: str, code: str = "FORBIDDEN", details: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=403, code=code, details=details)


class NotFoundError(ApiError):
    def __init__(self, message: str, code: str = "NOT_FOUND", details: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=404, code=code, details=details)


class ConflictError(ApiError):
    def __init__(self, message: str, code: str = "CONFLICT", details: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=409, code=code, details=details)


class UnprocessableError(ApiError):
    def __init__(self, message: str, code: str = "UNPROCESSABLE_ENTITY", details: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=422, code=code, details=details)


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def utc_now_iso(minutes_ago: int = 0, seconds_delta: int = 0) -> str:
    t = utc_now() - dt.timedelta(minutes=minutes_ago) + dt.timedelta(seconds=seconds_delta)
    return t.isoformat()


def parse_iso(iso_str: str | None) -> dt.datetime | None:
    if not iso_str or not isinstance(iso_str, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(iso_str)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return parsed
    except Exception:
        return None


def parse_strict_int(val: Any, field_name: str) -> int:
    """Strictly parse whole integers, rejecting booleans, floats, NaN, and strings with decimals."""
    if isinstance(val, bool) or isinstance(val, float):
        raise BadRequestError(f"{field_name} must be a whole integer.", "INVALID_INTEGER")
    if isinstance(val, int):
        return val
    if isinstance(val, str) and val.strip().lstrip("-").isdigit():
        return int(val.strip())
    raise BadRequestError(f"{field_name} must be a whole integer.", "INVALID_INTEGER")


def compute_stale_min(h: dict[str, Any]) -> int:
    """Compute effective staleness dynamically from authoritative lastUpdatedAt timestamp."""
    ts = parse_iso(h.get("lastUpdatedAt"))
    now = utc_now()
    if ts is None or ts > now + dt.timedelta(minutes=2):
        # Missing, invalid, or implausibly future timestamp must never count as fresh/verified
        return 9999
    return max(0, int((now - ts).total_seconds() // 60))


def sync_hospital_capacity_fields(h: dict[str, Any]) -> None:
    """Enforce capacity invariants: free = total - occupied - reserved."""
    for total_k, free_k, res_k, occ_k in (
        ("icuTotal", "icuFree", "icuReserved", "icuOccupied"),
        ("erBedsTotal", "erBedsFree", "erBedsReserved", "erBedsOccupied"),
        ("ventTotal", "ventFree", "ventReserved", "ventOccupied"),
    ):
        total = max(0, int(h.get(total_k, 0)))
        reserved = max(0, int(h.get(res_k, 0)))
        if occ_k not in h:
            free_raw = max(0, min(total - reserved, int(h.get(free_k, 0))))
            occupied = max(0, total - reserved - free_raw)
        else:
            occupied = max(0, int(h.get(occ_k, 0)))
            if occupied + reserved > total:
                occupied = max(0, total - reserved)
        free = max(0, total - occupied - reserved)
        h[total_k] = total
        h[res_k] = reserved
        h[occ_k] = occupied
        h[free_k] = free
    h["bloodUnits"] = max(0, int(h.get("bloodUnits", 0)))


def compute_verification_status(h: dict[str, Any], stale_min: int, threshold_min: int = DEFAULT_FRESHNESS_THRESHOLD_MIN) -> str:
    """Distinguish VERIFIED, SIMULATED, STALE, and UNVERIFIED readiness explicitly."""
    if compute_stale_min(h) == 9999 or h.get("readinessStatus") == "Unverified":
        return "UNVERIFIED"
    if stale_min > threshold_min:
        return "STALE"
    if h.get("dataSource") == "SIMULATED_SEED":
        return "SIMULATED"
    return "VERIFIED"


def build_resource_meta(
    updated_at: str,
    updated_by: str,
    data_source: str,
    verification_status: str,
    existing: dict[str, Any] | None = None,
    only_keys: set[str] | None = None,
) -> dict[str, Any]:
    meta = copy.deepcopy(existing) if isinstance(existing, dict) else {}
    entry = {
        "lastUpdatedAt": updated_at,
        "updatedBy": updated_by,
        "dataSource": data_source,
        "verificationStatus": verification_status,
    }
    for res_key in ("icu_bed", "er_bed", "ventilator", "blood_bank", "specialists"):
        if only_keys is None or res_key in only_keys or res_key not in meta:
            meta[res_key] = copy.deepcopy(entry)
    return meta


def make_initial_hospitals() -> list[dict[str, Any]]:
    raw = [
        {
            "id": 1,
            "hospitalCode": "HOSP-01",
            "name": "Andheri Metro Trauma Hospital (SIMULATED)",
            "address": "Veera Desai Rd, Andheri West, Mumbai 400053",
            "area": "Andheri",
            "lat": 19.1136,
            "lng": 72.8697,
            "contact": "+91 22 4001 1101",
            "type": "Trauma Centre",
            "icuTotal": 12,
            "icuFree": 3,
            "erBedsTotal": 18,
            "erBedsFree": 5,
            "ventTotal": 8,
            "ventFree": 0,
            "bloodUnits": 18,
            "edStatus": "Busy",
            "readinessStatus": "Partially Available",
            "staleMin": 2,
            "specialists": {"cardiologist": True, "neurosurgeon": False, "trauma_team": True},
        },
        {
            "id": 2,
            "hospitalCode": "HOSP-02",
            "name": "Bandra Lifeline Medical Centre (SIMULATED)",
            "address": "16th Road, Bandra West, Mumbai 400050",
            "area": "Bandra",
            "lat": 19.0596,
            "lng": 72.8295,
            "contact": "+91 22 4001 1102",
            "type": "Multi-Specialty",
            "icuTotal": 14,
            "icuFree": 4,
            "erBedsTotal": 20,
            "erBedsFree": 7,
            "ventTotal": 8,
            "ventFree": 4,
            "bloodUnits": 16,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 1,
            "specialists": {"cardiologist": True, "neurosurgeon": True, "trauma_team": True},
        },
        {
            "id": 3,
            "hospitalCode": "HOSP-03",
            "name": "Juhu Cardiac & Critical Care (SIMULATED)",
            "address": "Juhu Tara Rd, Juhu, Mumbai 400049",
            "area": "Juhu",
            "lat": 19.1075,
            "lng": 72.8263,
            "contact": "+91 22 4001 1103",
            "type": "Cardiac Specialty",
            "icuTotal": 10,
            "icuFree": 2,
            "erBedsTotal": 12,
            "erBedsFree": 4,
            "ventTotal": 5,
            "ventFree": 2,
            "bloodUnits": 10,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 4,
            "specialists": {"cardiologist": True, "neurosurgeon": False, "trauma_team": False},
        },
        {
            "id": 4,
            "hospitalCode": "HOSP-04",
            "name": "Goregaon City Multispeciality (SIMULATED)",
            "address": "SV Road, Goregaon West, Mumbai 400062",
            "area": "Goregaon",
            "lat": 19.1663,
            "lng": 72.8526,
            "contact": "+91 22 4001 1104",
            "type": "Multi-Specialty",
            "icuTotal": 10,
            "icuFree": 0,
            "erBedsTotal": 14,
            "erBedsFree": 0,
            "ventTotal": 5,
            "ventFree": 2,
            "bloodUnits": 8,
            "edStatus": "At Capacity",
            "readinessStatus": "Unavailable",
            "staleMin": 3,
            "specialists": {"cardiologist": True, "neurosurgeon": False, "trauma_team": True},
        },
        {
            "id": 5,
            "hospitalCode": "HOSP-05",
            "name": "Borivali Care General Hospital (SIMULATED)",
            "address": "Chandavarkar Rd, Borivali West, Mumbai 400092",
            "area": "Borivali",
            "lat": 19.2307,
            "lng": 72.8567,
            "contact": "+91 22 4001 1105",
            "type": "General",
            "icuTotal": 6,
            "icuFree": 4,
            "erBedsTotal": 10,
            "erBedsFree": 6,
            "ventTotal": 3,
            "ventFree": 2,
            "bloodUnits": 6,
            "edStatus": "Open",
            "readinessStatus": "Unverified",
            "staleMin": 95,
            "specialists": {"cardiologist": False, "neurosurgeon": False, "trauma_team": False},
        },
        {
            "id": 6,
            "hospitalCode": "HOSP-06",
            "name": "Dadar Medical Institute (SIMULATED)",
            "address": "Dr Annie Besant Rd, Dadar, Mumbai 400028",
            "area": "Dadar",
            "lat": 19.0178,
            "lng": 72.8478,
            "contact": "+91 22 4001 1106",
            "type": "Multi-Specialty",
            "icuTotal": 10,
            "icuFree": 2,
            "erBedsTotal": 16,
            "erBedsFree": 3,
            "ventTotal": 4,
            "ventFree": 1,
            "bloodUnits": 11,
            "edStatus": "Busy",
            "readinessStatus": "Partially Available",
            "staleMin": 5,
            "specialists": {"cardiologist": True, "neurosurgeon": True, "trauma_team": True},
        },
        {
            "id": 7,
            "hospitalCode": "HOSP-07",
            "name": "Parel Neuro & Stroke Centre (SIMULATED)",
            "address": "Dr E Borges Rd, Parel, Mumbai 400012",
            "area": "Lower Parel",
            "lat": 18.9986,
            "lng": 72.8267,
            "contact": "+91 22 4001 1107",
            "type": "Neuro Specialty",
            "icuTotal": 12,
            "icuFree": 4,
            "erBedsTotal": 14,
            "erBedsFree": 5,
            "ventTotal": 6,
            "ventFree": 3,
            "bloodUnits": 14,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 2,
            "specialists": {"cardiologist": False, "neurosurgeon": True, "trauma_team": True},
        },
        {
            "id": 8,
            "hospitalCode": "HOSP-08",
            "name": "Sion Trauma & Emergency Unit (SIMULATED)",
            "address": "Sion Hospital Rd, Sion, Mumbai 400022",
            "area": "Sion",
            "lat": 19.0400,
            "lng": 72.8630,
            "contact": "+91 22 4001 1108",
            "type": "Trauma Centre",
            "icuTotal": 10,
            "icuFree": 4,
            "erBedsTotal": 18,
            "erBedsFree": 6,
            "ventTotal": 6,
            "ventFree": 3,
            "bloodUnits": 15,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 1,
            "specialists": {"cardiologist": False, "neurosurgeon": True, "trauma_team": True},
        },
        {
            "id": 9,
            "hospitalCode": "HOSP-09",
            "name": "Ghatkopar East Emergency Clinic (SIMULATED)",
            "address": "MG Road, Ghatkopar East, Mumbai 400077",
            "area": "Ghatkopar",
            "lat": 19.0868,
            "lng": 72.9081,
            "contact": "+91 22 4001 1109",
            "type": "General",
            "icuTotal": 6,
            "icuFree": 2,
            "erBedsTotal": 10,
            "erBedsFree": 4,
            "ventTotal": 2,
            "ventFree": 0,
            "bloodUnits": 5,
            "edStatus": "Busy",
            "readinessStatus": "Partially Available",
            "staleMin": 6,
            "specialists": {"cardiologist": False, "neurosurgeon": False, "trauma_team": False},
        },
        {
            "id": 10,
            "hospitalCode": "HOSP-10",
            "name": "Powai Advanced Care Hospital (SIMULATED)",
            "address": "Hiranandani Gardens, Powai, Mumbai 400076",
            "area": "Powai",
            "lat": 19.1176,
            "lng": 72.9060,
            "contact": "+91 22 4001 1110",
            "type": "Multi-Specialty",
            "icuTotal": 14,
            "icuFree": 6,
            "erBedsTotal": 22,
            "erBedsFree": 9,
            "ventTotal": 8,
            "ventFree": 5,
            "bloodUnits": 20,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 1,
            "specialists": {"cardiologist": True, "neurosurgeon": True, "trauma_team": True},
        },
        {
            "id": 11,
            "hospitalCode": "HOSP-11",
            "name": "Mulund Critical Care Centre (SIMULATED)",
            "address": "LBS Marg, Mulund West, Mumbai 400080",
            "area": "Mulund",
            "lat": 19.1730,
            "lng": 72.9560,
            "contact": "+91 22 4001 1111",
            "type": "Cardiac Specialty",
            "icuTotal": 10,
            "icuFree": 3,
            "erBedsTotal": 14,
            "erBedsFree": 5,
            "ventTotal": 6,
            "ventFree": 4,
            "bloodUnits": 12,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 3,
            "specialists": {"cardiologist": True, "neurosurgeon": True, "trauma_team": False},
        },
        {
            "id": 12,
            "hospitalCode": "HOSP-12",
            "name": "Colaba South Mumbai Trauma (SIMULATED)",
            "address": "Shahid Bhagat Singh Rd, Colaba, Mumbai 400005",
            "area": "Colaba",
            "lat": 18.9069,
            "lng": 72.8096,
            "contact": "+91 22 4001 1112",
            "type": "Trauma Centre",
            "icuTotal": 8,
            "icuFree": 2,
            "erBedsTotal": 12,
            "erBedsFree": 3,
            "ventTotal": 4,
            "ventFree": 1,
            "bloodUnits": 13,
            "edStatus": "Open",
            "readinessStatus": "Available",
            "staleMin": 4,
            "specialists": {"cardiologist": True, "neurosurgeon": False, "trauma_team": True},
        },
    ]
    for h in raw:
        h["icuReserved"] = 0
        h["erBedsReserved"] = 0
        h["ventReserved"] = 0
        h["lastUpdatedAt"] = utc_now_iso(h["staleMin"])
        h["updatedBy"] = "System Seed"
        h["dataSource"] = "SIMULATED_SEED"
        vstat = compute_verification_status(h, h["staleMin"], DEFAULT_FRESHNESS_THRESHOLD_MIN)
        h["verificationStatus"] = vstat
        h["resourceMeta"] = build_resource_meta(h["lastUpdatedAt"], h["updatedBy"], h["dataSource"], vstat)
        sync_hospital_capacity_fields(h)
    return raw


INITIAL_AMBULANCES: list[dict[str, Any]] = [
    {
        "code": "AMB-01",
        "driver": "Ramesh Sawant",
        "type": "ALS Cardiac & Trauma",
        "baseArea": "Andheri",
        "lat": 19.1136,
        "lng": 72.8697,
        "baseLat": 19.1136,
        "baseLng": 72.8697,
        "status": "Available",
        "state": "AVAILABLE",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
    {
        "code": "AMB-02",
        "driver": "Vikram Patil",
        "type": "ALS Trauma Unit",
        "baseArea": "Bandra",
        "lat": 19.0596,
        "lng": 72.8295,
        "baseLat": 19.0596,
        "baseLng": 72.8295,
        "status": "Available",
        "state": "AVAILABLE",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
    {
        "code": "AMB-03",
        "driver": "Suresh Jadhav",
        "type": "BLS / Obstetric Unit",
        "baseArea": "Kurla",
        "lat": 19.0726,
        "lng": 72.8845,
        "baseLat": 19.0726,
        "baseLng": 72.8845,
        "status": "Available",
        "state": "AVAILABLE",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
    {
        "code": "AMB-04",
        "driver": "Imran Shaikh",
        "type": "ALS Neuro & Stroke",
        "baseArea": "Dadar",
        "lat": 19.0178,
        "lng": 72.8478,
        "baseLat": 19.0178,
        "baseLng": 72.8478,
        "status": "Available",
        "state": "AVAILABLE",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
]


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    x = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(math.sqrt(x))


def road_distance_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    return haversine_km(lat1, lng1, lat2, lng2) * 1.35


def traffic_multiplier(traffic_level: str = "auto") -> tuple[float, str]:
    if traffic_level == "light":
        return 0.9, "Light traffic (0.9x)"
    if traffic_level == "moderate":
        return 1.25, "Moderate congestion (1.25x)"
    if traffic_level == "heavy":
        return 1.55, "Peak-hour heavy congestion (1.55x)"
    h = dt.datetime.now(IST_TZ).hour
    if 8 <= h <= 11 or 17 <= h <= 21:
        return 1.5, "Peak-hour traffic (1.5x, IST)"
    if 0 <= h <= 5:
        return 0.85, "Off-peak night traffic (0.85x, IST)"
    return 1.05, "Normal daytime traffic (1.05x, IST)"


def is_unverified(h: dict[str, Any], threshold_min: int = DEFAULT_FRESHNESS_THRESHOLD_MIN) -> bool:
    return compute_stale_min(h) > threshold_min or h.get("readinessStatus") == "Unverified"


def derive_readiness_status(h: dict[str, Any], threshold_min: int = DEFAULT_FRESHNESS_THRESHOLD_MIN) -> str:
    if compute_stale_min(h) > threshold_min:
        return "Unverified"
    if h.get("edStatus") == "Diverting" or (h.get("icuFree", 0) == 0 and h.get("erBedsFree", 0) == 0):
        return "Unavailable"
    if h.get("icuFree", 0) == 0 or h.get("ventFree", 0) == 0 or h.get("edStatus") in {"Busy", "At Capacity"}:
        return "Partially Available"
    return "Available"


def check_resource(h: dict[str, Any], res: str) -> tuple[bool, str]:
    specs = h.get("specialists", {})
    mapping = {
        "icu_bed": (h.get("icuFree", 0) > 0, "No free ICU bed"),
        "er_bed": (h.get("erBedsFree", 0) > 0, "No free emergency bed"),
        "cardiologist": (bool(specs.get("cardiologist")), "No cardiologist on duty"),
        "neurosurgeon": (bool(specs.get("neurosurgeon")), "No neurosurgeon on duty"),
        "trauma_team": (bool(specs.get("trauma_team")), "No trauma team available"),
        "ventilator": (h.get("ventFree", 0) > 0, "No free ventilator"),
        "blood_bank": (h.get("bloodUnits", 0) > 0, "No blood units available"),
    }
    if res not in mapping:
        return False, f"Unsupported clinical requirement: {res}"
    return mapping[res]


def build_realistic_route(
    origin_lat: float, origin_lng: float, dest_lat: float, dest_lng: float
) -> list[list[float]]:
    steps = 18
    dlat = dest_lat - origin_lat
    dlng = dest_lng - origin_lng
    dist = math.hypot(dlat, dlng) or 1e-6
    perp_lat = -dlng / dist * min(0.008, dist * 0.12)
    perp_lng = dlat / dist * min(0.008, dist * 0.12)
    pts: list[list[float]] = []
    for i in range(steps + 1):
        t = i / steps
        wave = math.sin(t * math.pi) * 0.6 + math.sin(t * math.pi * 2) * 0.25
        lat = origin_lat + dlat * t + perp_lat * wave
        lng = origin_lng + dlng * t + perp_lng * wave
        pts.append([round(lat, 6), round(lng, 6)])
    return pts


def interpolate_route(route: list[list[float]], progress: float) -> tuple[float, float]:
    if not route:
        return 19.076, 72.8777
    if len(route) == 1 or progress <= 0:
        return route[0][0], route[0][1]
    if progress >= 1.0:
        return route[-1][0], route[-1][1]
    scaled = progress * (len(route) - 1)
    idx = min(int(scaled), len(route) - 2)
    frac = scaled - idx
    lat = route[idx][0] + (route[idx + 1][0] - route[idx][0]) * frac
    lng = route[idx][1] + (route[idx + 1][1] - route[idx][1]) * frac
    return round(lat, 6), round(lng, 6)


def recommend_ambulances(
    ambulances: list[dict[str, Any]],
    origin_lat: float,
    origin_lng: float,
    er_type: str = "Major trauma",
    severity: str = "Critical",
    road_conditions: dict[str, Any] | None = None,
    flood_override: bool | None = None,
) -> dict[str, Any]:
    """Evaluate ambulances by availability, capability vs emergency type, priority, distance, and ETA."""
    rc = road_conditions or {}
    t_mult, t_label = traffic_multiplier(rc.get("trafficLevel", "auto"))
    monsoon_on = bool(rc.get("monsoonFlooding", False)) if flood_override is None else bool(flood_override)
    closures = [c for c in rc.get("roadClosures", []) if c.get("active")]
    cap_weight = 0.45 if severity == "Critical" else (0.35 if severity == "Serious" else 0.20)

    def capability_score(amb_type: str) -> tuple[float, str]:
        t = amb_type.lower()
        is_als = "als" in t
        if er_type in {"Cardiac arrest", "Heart attack"}:
            if "cardiac" in t:
                return 1.0, "ALS Cardiac capability match"
            return (0.78, "ALS life-support capability") if is_als else (0.45, "BLS unit (ALS Cardiac preferred)")
        if er_type == "Stroke":
            if "neuro" in t or "stroke" in t:
                return 1.0, "ALS Neuro & Stroke capability match"
            return (0.78, "ALS life-support capability") if is_als else (0.45, "BLS unit (ALS Neuro preferred)")
        if er_type in {"Major trauma", "Road accident"}:
            if "trauma" in t:
                return 1.0, "ALS Trauma capability match"
            return (0.78, "ALS life-support capability") if is_als else (0.45, "BLS unit (ALS Trauma preferred)")
        if er_type == "Obstetric emergency":
            if "obstetric" in t:
                return 1.0, "Obstetric unit capability match"
            return (0.82, "ALS emergency unit") if is_als else (0.70, "Standard BLS support")
        if er_type == "Respiratory emergency":
            return (0.95, "ALS airway/ventilatory support") if is_als else (0.55, "BLS unit (ALS preferred)")
        return (0.95, "ALS emergency support") if is_als else (0.90, "BLS emergency support")

    recs: list[dict[str, Any]] = []
    for a in sorted(ambulances, key=lambda x: x["code"]):
        state_val = a.get("state", "AVAILABLE")
        avail = state_val == "AVAILABLE" and a.get("assignmentId") is None
        dist_km = road_distance_km(float(a["lat"]), float(a["lng"]), origin_lat, origin_lng)
        eta_min = max(2, round(((dist_km / 24.0) * 60.0) * t_mult))
        factors = [t_label]
        if monsoon_on and a.get("baseArea") in FLOOD_PRONE_AREAS:
            eta_min = round(eta_min * 1.25) + 4
            factors.append(f"Monsoon delay in {a.get('baseArea')} (+4m)")
        for c in closures:
            if c.get("area") == a.get("baseArea") or haversine_km(float(a["lat"]), float(a["lng"]), c["lat"], c["lng"]) < 3.5:
                eta_min += int(c.get("delayMin", 5))
                factors.append(f"{c['name']} (+{c.get('delayMin', 5)}m)")

        cap_score, cap_note = capability_score(a.get("type", ""))
        travel_score = max(0.0, 1.0 - eta_min / 60.0)
        score = round(cap_weight * cap_score + (1.0 - cap_weight) * travel_score, 4) if avail else 0.0
        unavail_reason = (
            None
            if avail
            else (
                f"Unit {a['code']} is Out of Service"
                if state_val == "OUT_OF_SERVICE"
                else f"Unit {a['code']} is {state_val} on assignment #{a.get('assignmentId')}"
            )
        )
        recs.append(
            {
                "code": a["code"],
                "type": a.get("type", ""),
                "driver": a.get("driver", ""),
                "baseArea": a.get("baseArea", ""),
                "state": state_val,
                "available": avail,
                "distKm": round(dist_km, 1),
                "etaMin": max(1, int(eta_min)),
                "capabilityScore": cap_score,
                "capabilityNote": cap_note,
                "score": score,
                "factors": factors,
                "unavailableReason": unavail_reason,
            }
        )

    recs.sort(key=lambda r: (not r["available"], -r["score"], r["etaMin"], r["distKm"], r["code"]))
    avail_recs = [r for r in recs if r["available"]]
    if not avail_recs:
        return {
            "bestCode": None,
            "noAmbulanceAvailable": True,
            "recs": recs,
            "explanation": "NO_AMBULANCE_AVAILABLE: All ambulance units are currently assigned or Out of Service. Dispatcher escalation required.",
        }
    best = avail_recs[0]
    return {
        "bestCode": best["code"],
        "noAmbulanceAvailable": False,
        "recs": recs,
        "explanation": (
            f"Recommended {best['code']} ({best['type']}): {best['distKm']} km away (~{best['etaMin']} min to pickup), "
            f"{best['capabilityNote']} for {severity} {er_type} (score {best['score']:.3f})."
        ),
    }


def match_hospitals(
    hospitals: list[dict[str, Any]],
    weights: dict[str, float],
    origin_lat: float,
    origin_lng: float,
    required_resources: list[str],
    road_conditions: dict[str, Any],
    flood_override: bool | None = None,
    excluded_ids: set[int] | None = None,
    freshness_threshold_min: int = DEFAULT_FRESHNESS_THRESHOLD_MIN,
) -> dict[str, Any]:
    """Strict Smart Hospital Matching Engine.

    Clinical eligibility and verified data freshness are hard gates and cannot be
    compensated by travel time, distance, or high numerical scores.
    """
    excluded_ids = excluded_ids or set()
    traffic_level = road_conditions.get("trafficLevel", "auto")
    t_mult, t_label = traffic_multiplier(traffic_level)
    monsoon_on = bool(road_conditions.get("monsoonFlooding", False)) if flood_override is None else bool(flood_override)
    closures = [c for c in road_conditions.get("roadClosures", []) if c.get("active")]

    evaluated: list[dict[str, Any]] = []
    ed_inv_map = {"Open": 1.0, "Busy": 0.65, "At Capacity": 0.25, "Diverting": 0.0}

    for h in hospitals:
        if h["id"] in excluded_ids:
            continue

        stale_min = compute_stale_min(h)
        h_copy = copy.deepcopy(h)
        h_copy["staleMin"] = stale_min

        dist_km = road_distance_km(origin_lat, origin_lng, h["lat"], h["lng"])
        base_eta = max(2.0, (dist_km / 24.0) * 60.0)
        eta_min = round(base_eta * t_mult)

        route_factors = [t_label]
        flood_applied = False
        if monsoon_on and h["area"] in FLOOD_PRONE_AREAS:
            wl_delay = 6
            eta_min = round(eta_min * 1.35) + wl_delay
            flood_applied = True
            route_factors.append(f"Monsoon waterlogging in {h['area']} (+{wl_delay}m & detour)")

        closure_applied = False
        for c in closures:
            if c["area"] == h["area"] or haversine_km(origin_lat, origin_lng, c["lat"], c["lng"]) < 3.5:
                eta_min += int(c.get("delayMin", 6))
                closure_applied = True
                route_factors.append(f"{c['name']} (+{c.get('delayMin', 6)}m)")

        available_res: list[str] = []
        missing_res: list[str] = []
        for r in required_resources:
            ok, reason = check_resource(h, r)
            if ok:
                available_res.append(RESOURCE_LABELS.get(r, r))
            else:
                missing_res.append(reason)

        if h.get("readinessStatus") == "Unavailable" or h.get("edStatus") == "Diverting":
            if "Hospital marked Unavailable / Diverting" not in missing_res:
                missing_res.append("Hospital marked Unavailable / Diverting")

        unverified = stale_min > freshness_threshold_min or h.get("readinessStatus") == "Unverified"
        clinically_eligible = len(missing_res) == 0
        confirmed_eligible = clinically_eligible and (not unverified)

        warnings: list[str] = []
        if unverified:
            warnings.append(
                f"Availability unverified (last updated {stale_min} min ago > {freshness_threshold_min}m policy). Never treated as confirmed."
            )

        icu_ratio = min(h["icuFree"] / h["icuTotal"], 1.0) if h.get("icuTotal", 0) > 0 else 0.0
        er_ratio = min(h["erBedsFree"] / h["erBedsTotal"], 1.0) if h.get("erBedsTotal", 0) > 0 else 0.0
        vent_ratio = min(h["ventFree"] / h["ventTotal"], 1.0) if h.get("ventTotal", 0) > 0 else 0.0
        specs = h.get("specialists", {})
        spec_count = sum(1 for v in specs.values() if v)
        spec_ratio = spec_count / 3.0
        ed_score = ed_inv_map.get(h.get("edStatus", "Open"), 0.6)
        freshness = 0.0 if unverified else 1.0

        readiness_score = max(
            0.0,
            min(
                0.35 * icu_ratio
                + 0.15 * er_ratio
                + 0.25 * vent_ratio
                + 0.15 * spec_ratio
                + 0.05 * ed_score
                + 0.05 * freshness,
                1.0,
            ),
        )
        travel_score = max(0.0, 1.0 - eta_min / 65.0)
        distance_score = max(0.0, 1.0 - dist_km / 40.0)

        total_score = max(
            0.0,
            min(
                weights["readiness"] * readiness_score
                + weights["travel"] * travel_score
                + weights["distance"] * distance_score,
                1.0,
            ),
        )

        evaluated.append(
            {
                "hospital": h_copy,
                "distKm": round(dist_km, 1),
                "etaMin": max(1, int(eta_min)),
                "eligible": clinically_eligible,
                "confirmedEligible": confirmed_eligible,
                "verified": not unverified,
                "stale": unverified,
                "availableResources": available_res,
                "missingResources": missing_res,
                "rejectionReasons": missing_res,
                "warnings": warnings,
                "routeFactors": route_factors,
                "floodApplied": flood_applied,
                "closureApplied": closure_applied,
                "R": round(readiness_score, 4),
                "T": round(travel_score, 4),
                "D": round(distance_score, 4),
                "score": round(total_score, 4),
                "origin": {"lat": origin_lat, "lng": origin_lng},
            }
        )

    evaluated.sort(
        key=lambda item: (
            not item["confirmedEligible"],
            not item["eligible"],
            -item["score"],
        )
    )

    confirmed = [e for e in evaluated if e["confirmedEligible"]]
    unverified_eligible = [e for e in evaluated if e["eligible"] and not e["verified"]]
    nearest = min(evaluated, key=lambda item: item["distKm"]) if evaluated else None

    if confirmed:
        top = confirmed[0]
        if nearest and nearest["hospital"]["id"] != top["hospital"]["id"]:
            why_skipped = (
                ", ".join(nearest["missingResources"])
                if nearest["missingResources"]
                else "unverified availability"
            )
            explanation = (
                f"Bypassed nearest facility ({nearest['hospital']['name']}, {nearest['distKm']} km) due to: {why_skipped}. "
                f"Recommended {top['hospital']['name']} ({top['distKm']} km, ~{top['etaMin']} min) has all required resources confirmed."
            )
        else:
            explanation = (
                f"{top['hospital']['name']} ({top['distKm']} km, ~{top['etaMin']} min) is both nearby and fully ready for every mandatory requirement."
            )
        return {
            "matchStatus": "CONFIRMED_MATCH",
            "recs": evaluated,
            "bestId": top["hospital"]["id"],
            "closestPartialId": top["hospital"]["id"],
            "noEligible": False,
            "requiresIntervention": False,
            "freshnessThresholdMin": freshness_threshold_min,
            "explanation": explanation,
            "message": "Confirmed clinically eligible hospitals found.",
        }

    if unverified_eligible:
        top_u = unverified_eligible[0]
        explanation = (
            f"No hospital with fresh (<={freshness_threshold_min}m) verified availability meets all criteria. "
            f"{top_u['hospital']['name']} meets the resource profile on paper but its status is unverified — dispatcher must confirm by phone before dispatch."
        )
        return {
            "matchStatus": "UNVERIFIED_ONLY",
            "recs": evaluated,
            "bestId": top_u["hospital"]["id"],
            "closestPartialId": top_u["hospital"]["id"],
            "noEligible": False,
            "requiresIntervention": True,
            "freshnessThresholdMin": freshness_threshold_min,
            "explanation": explanation,
            "message": "Only unverified hospitals meet criteria. Dispatcher phone confirmation required.",
        }

    partial_best = sorted(
        evaluated, key=lambda item: (len(item["missingResources"]), -item["R"], item["etaMin"])
    )
    explanation = (
        "NO_ELIGIBLE_HOSPITAL: No hospital currently satisfies all mandatory requirements. "
        "Automated dispatch is blocked; dispatcher intervention is required to stabilize on scene or approve an explicit manual escalation."
    )
    return {
        "matchStatus": "NO_ELIGIBLE_HOSPITAL",
        "recs": evaluated,
        "bestId": None,
        "closestPartialId": partial_best[0]["hospital"]["id"] if partial_best else None,
        "noEligible": True,
        "requiresIntervention": True,
        "freshnessThresholdMin": freshness_threshold_min,
        "explanation": explanation,
        "message": "NO_ELIGIBLE_HOSPITAL: Dispatcher intervention required; no hospital meets all mandatory clinical requirements.",
    }


def _amb_status_display(canon_state: str) -> str:
    if canon_state in {"AVAILABLE", "COMPLETED"}:
        return "Available"
    if canon_state == "OUT_OF_SERVICE":
        return "Out of Service"
    return "En Route"


class AppStateStore:
    """Thread-safe persistent application state backed by SQLite (dev) or PostgreSQL (prod)."""

    def __init__(self, db_path: Path, database_url: str | None = None) -> None:
        self.db_path = db_path
        eff_url = database_url if database_url is not None else (os.environ.get("DATABASE_URL") if db_path == DB_PATH else None)
        is_pg = bool(eff_url and eff_url.strip().startswith(("postgres://", "postgresql://")))
        if ENV == "production" and not is_pg and not os.environ.get("SQLITE_DB_PATH", "").strip() and not ALLOW_EPHEMERAL_SQLITE:
            raise RuntimeError(
                "ENV=production refuses to silently use ephemeral container SQLite storage. "
                "Set DATABASE_URL (PostgreSQL), mount a persistent disk and set SQLITE_DB_PATH, "
                "or set ALLOW_EPHEMERAL_SQLITE=true for temporary demos."
            )
        self.db: BaseDbAdapter = create_db_adapter(db_path, eff_url, ROOT_DIR / "migrations")
        self.db_engine = self.db.engine_name
        self.lock = threading.RLock()
        self.subscribers: list[dict[str, Any]] = []
        self.state: dict[str, Any] = {}
        self.session_secret = b""
        self.revoked_jtis: dict[str, int] = {}
        self._init_db()
        self._load_or_init_secret()
        self._seed_bootstrap_admin()
        self._load_or_seed()

    def _init_db(self) -> None:
        self.db.init_schema()

    def _load_or_init_secret(self) -> None:
        env_secret = (os.environ.get("SESSION_SECRET") or os.environ.get("AAROGYAMARG_SESSION_SECRET") or "").strip()
        if env_secret:
            if ENV == "production" and (
                len(env_secret) < 16 or env_secret == "replace-with-at-least-32-bytes-of-random-hex-secret"
            ):
                raise RuntimeError("SESSION_SECRET must be a strong secret (>=16 chars) in ENV=production.")
            self.session_secret = env_secret.encode("utf-8")
            return
        if ENV == "production":
            raise RuntimeError("SESSION_SECRET environment variable is required when ENV=production.")

        existing = self.db.get_meta("session_secret")
        if existing:
            self.session_secret = existing.encode("utf-8")
        else:
            secret = secrets.token_hex(32)
            self.db.set_meta("session_secret", secret)
            self.session_secret = secret.encode("utf-8")

    def _seed_bootstrap_admin(self) -> None:
        email = os.environ.get("BOOTSTRAP_ADMIN_EMAIL", "").strip().lower()
        pwd = os.environ.get("BOOTSTRAP_ADMIN_PASSWORD", "")
        if email and pwd:
            self.db.upsert_user(
                email=email,
                role="sysadmin",
                full_name=os.environ.get("BOOTSTRAP_ADMIN_NAME", "Bootstrap System Admin").strip() or "Bootstrap System Admin",
                hospital_id=None,
                password_hash=hash_password(pwd),
                is_active=True,
                now_iso=utc_now_iso(),
            )

    def issue_session_token(
        self,
        role: str,
        name: str,
        email: str,
        hospital_id: int | None = None,
        ttl_sec: int = SESSION_TTL_SEC,
        is_demo: bool = True,
        user_id: int | None = None,
    ) -> str:
        now_i = int(time.time())
        payload = {
            "sub": user_id,
            "role": role,
            "name": name,
            "email": email,
            "hospitalId": hospital_id,
            "isDemo": is_demo,
            "iat": now_i,
            "exp": now_i + ttl_sec,
            "jti": secrets.token_hex(12),
        }
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        b64 = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
        sig = hmac.new(self.session_secret, b64.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{b64}.{sig}"

    def revoke_session_token(self, token: str | None) -> None:
        if not token or "." not in token:
            return
        try:
            b64, sig = token.split(".", 1)
            expected = hmac.new(self.session_secret, b64.encode("ascii"), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(sig, expected):
                return
            pad = "=" * (-len(b64) % 4)
            payload = json.loads(base64.urlsafe_b64decode(b64 + pad).decode("utf-8"))
            jti = str(payload.get("jti") or "")
            exp = int(payload.get("exp") or 0)
            if jti:
                with self.lock:
                    self.revoked_jtis[jti] = exp
                self.db.revoke_token(jti, exp, utc_now_iso())
        except Exception:
            return

    def verify_session_token(self, token: str | None) -> dict[str, Any] | None:
        if not token or "." not in token:
            return None
        try:
            b64, sig = token.split(".", 1)
            expected = hmac.new(self.session_secret, b64.encode("ascii"), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(sig, expected):
                return None
            pad = "=" * (-len(b64) % 4)
            payload = json.loads(base64.urlsafe_b64decode(b64 + pad).decode("utf-8"))
            now_i = int(time.time())
            if int(payload.get("exp", 0)) <= now_i:
                return None
            if payload.get("role") not in DEMO_ACCOUNTS:
                return None
            jti = str(payload.get("jti") or "")
            if jti:
                with self.lock:
                    if jti in self.revoked_jtis:
                        return None
                if self.db.is_token_revoked(jti, now_i):
                    with self.lock:
                        self.revoked_jtis[jti] = int(payload.get("exp", 0))
                    return None
            return payload
        except Exception:
            return None

    def authenticate_user_credentials(self, email: str, password: str) -> dict[str, Any]:
        user = self.db.get_user_by_email(email)
        if not user or not user.get("isActive") or not verify_password(password, user.get("passwordHash", "")):
            raise ApiError("Invalid email or password.", status=401, code="INVALID_CREDENTIALS")
        user_out = copy.deepcopy(user)
        user_out.pop("passwordHash", None)
        return user_out

    def upsert_user_account(self, body: dict[str, Any], role: str, actor: str) -> dict[str, Any]:
        if role != "sysadmin":
            raise ForbiddenError("Only System Administrator can manage user accounts.", "USER_ADMIN_FORBIDDEN")
        email = str(body.get("email") or "").strip().lower()
        if "@" not in email or len(email) > 120:
            raise BadRequestError("Valid email address is required.", "INVALID_EMAIL")
        user_role = str(body.get("role") or "").strip().lower()
        if user_role not in DEMO_ACCOUNTS:
            raise BadRequestError("Unsupported role.", "INVALID_ROLE")
        full_name = str(body.get("name") or email.split("@")[0]).strip()[:100]
        hosp_id: int | None = None
        if user_role == "hospital":
            hosp_id = parse_strict_int(body.get("hospitalId"), "hospitalId")
            if not any(h["id"] == hosp_id for h in self.state.get("hospitals", [])):
                raise NotFoundError(f"Assigned Hospital #{hosp_id} not found.", "HOSPITAL_NOT_FOUND")
        password = str(body.get("password") or "")
        pw_hash = hash_password(password)
        is_active = bool(body.get("isActive", True))
        created = self.db.upsert_user(email, user_role, full_name, hosp_id, pw_hash, is_active, utc_now_iso())
        self._add_event_locked("auth", f"User account {email} ({user_role}) provisioned/updated.", actor=actor)
        return created

    def list_user_accounts(self, role: str) -> list[dict[str, Any]]:
        if role != "sysadmin":
            raise ForbiddenError("Only System Administrator can list user accounts.", "USER_ADMIN_FORBIDDEN")
        return self.db.list_users()

    def _default_state(self) -> dict[str, Any]:
        return {
            "schemaVersion": SCHEMA_VERSION,
            "config": {
                "freshnessThresholdMin": DEFAULT_FRESHNESS_THRESHOLD_MIN,
                "reservationTtlSec": DEFAULT_RESERVATION_TTL_SEC,
            },
            "hospitals": make_initial_hospitals(),
            "ambulances": copy.deepcopy(INITIAL_AMBULANCES),
            "weights": {"readiness": 0.6, "travel": 0.3, "distance": 0.1},
            "roadConditions": {
                "trafficLevel": "auto",
                "monsoonFlooding": False,
                "waterloggingZones": copy.deepcopy(WATERLOGGING_ZONES),
                "roadClosures": copy.deepcopy(INITIAL_ROAD_CLOSURES),
            },
            "emergencies": [],
            "assignments": [],
            "prealerts": [],
            "reservations": [],
            "events": [
                {
                    "id": 1,
                    "time": utc_now_iso(),
                    "type": "system",
                    "actor": "System",
                    "message": "AarogyaMarg dispatch server initialized with atomic locks, reservations, and 12 DEMO hospitals.",
                }
            ],
            "alertsSent": 0,
            "simSpeedMultiplier": 4,
        }

    def _migrate_state(self, loaded: dict[str, Any]) -> dict[str, Any]:
        """Upgrade older persisted state to SCHEMA_VERSION 4 without losing data."""
        loaded["schemaVersion"] = SCHEMA_VERSION
        cfg = loaded.setdefault("config", {})
        cfg.setdefault("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN)
        cfg.setdefault("reservationTtlSec", DEFAULT_RESERVATION_TTL_SEC)
        loaded.setdefault("reservations", [])

        threshold = int(cfg.get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
        for h in loaded.get("hospitals", []):
            h.setdefault("updatedBy", "System Seed")
            h.setdefault("dataSource", "SIMULATED_SEED")
            sync_hospital_capacity_fields(h)
            eff = compute_stale_min(h)
            h["staleMin"] = eff
            vstat = compute_verification_status(h, eff, threshold)
            h.setdefault("verificationStatus", vstat)
            h.setdefault("resourceMeta", build_resource_meta(h.get("lastUpdatedAt", utc_now_iso()), h["updatedBy"], h["dataSource"], h["verificationStatus"]))

        for amb in loaded.get("ambulances", []):
            if "state" not in amb:
                if amb.get("status") == "Out of Service":
                    amb["state"] = "OUT_OF_SERVICE"
                elif amb.get("assignmentId") is not None or amb.get("status") == "En Route":
                    amb["state"] = "EN_ROUTE"
                else:
                    amb["state"] = "AVAILABLE"
            amb["status"] = _amb_status_display(amb["state"])
        return loaded

    def _load_or_seed(self) -> None:
        with self.lock:
            raw_json = self.db.load_state_json()
            if raw_json:
                try:
                    loaded = json.loads(raw_json)
                    if isinstance(loaded, dict) and "hospitals" in loaded:
                        self.state = self._migrate_state(loaded)
                        self._persist_locked()
                        return
                except json.JSONDecodeError:
                    pass
            self.state = self._default_state()
            self._persist_locked()

    def _persist_locked(self) -> None:
        """Persist state + relational mirrors inside one atomic database transaction."""
        now = utc_now_iso()
        for h in self.state.get("hospitals", []):
            sync_hospital_capacity_fields(h)
        payload = json.dumps(self.state)
        self.db.persist_snapshot(self.state, payload, now)

    def _add_event_locked(
        self,
        ev_type: str,
        message: str,
        actor: str = "System",
        details: dict[str, Any] | None = None,
    ) -> None:
        now = utc_now_iso()
        events = self.state.setdefault("events", [])
        next_id = (events[-1]["id"] + 1) if events else 1
        events.append(
            {
                "id": next_id,
                "time": now,
                "type": ev_type,
                "actor": actor,
                "message": message,
            }
        )
        if len(events) > 80:
            self.state["events"] = events[-80:]
        try:
            self.db.insert_audit_log(now, ev_type, actor, message, details or {})
        except Exception:
            pass

    def _refresh_hospital_freshness_locked(self) -> bool:
        threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
        changed = False
        for h in self.state["hospitals"]:
            eff = compute_stale_min(h)
            if h.get("staleMin") != eff:
                h["staleMin"] = eff
                changed = True
            if eff > threshold and h.get("readinessStatus") != "Unavailable" and h.get("readinessStatus") != "Unverified":
                h["readinessStatus"] = "Unverified"
                changed = True
            new_vstat = compute_verification_status(h, eff, threshold)
            if h.get("verificationStatus") != new_vstat:
                h["verificationStatus"] = new_vstat
                if isinstance(h.get("resourceMeta"), dict):
                    for rm in h["resourceMeta"].values():
                        if isinstance(rm, dict) and eff > threshold:
                            rm["verificationStatus"] = new_vstat
                changed = True
        return changed

    def _release_or_convert_reservation_locked(
        self,
        res: dict[str, Any],
        new_status: str,
        to_occupied: bool = False,
        actor: str = "System",
    ) -> None:
        if res["status"] != "ACTIVE":
            return
        h = next((x for x in self.state["hospitals"] if x["id"] == res["hospitalId"]), None)
        if h:
            counts = res.get("counts", {})
            icu_n = int(counts.get("icu", 0))
            er_n = int(counts.get("er", 0))
            vent_n = int(counts.get("vent", 0))
            h["icuReserved"] = max(0, int(h.get("icuReserved", 0)) - icu_n)
            h["erBedsReserved"] = max(0, int(h.get("erBedsReserved", 0)) - er_n)
            h["ventReserved"] = max(0, int(h.get("ventReserved", 0)) - vent_n)
            if to_occupied:
                h["icuOccupied"] = min(h["icuTotal"] - h["icuReserved"], int(h.get("icuOccupied", 0)) + icu_n)
                h["erBedsOccupied"] = min(h["erBedsTotal"] - h["erBedsReserved"], int(h.get("erBedsOccupied", 0)) + er_n)
                h["ventOccupied"] = min(h["ventTotal"] - h["ventReserved"], int(h.get("ventOccupied", 0)) + vent_n)
            sync_hospital_capacity_fields(h)
            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
            if h.get("readinessStatus") != "Unavailable" and h.get("edStatus") != "Diverting":
                h["readinessStatus"] = derive_readiness_status(h, threshold)

        res["status"] = new_status
        res["updatedAt"] = utc_now_iso()
        self._add_event_locked(
            "reservation",
            f"Reservation #{res['id']} ({res['emergencyPublicId']} @ HOSP #{res['hospitalId']}) -> {new_status}.",
            actor=actor,
        )

    def _expire_reservations_locked(self) -> bool:
        now = utc_now()
        changed = False
        for res in self.state.get("reservations", []):
            if res["status"] == "ACTIVE":
                exp = parse_iso(res.get("expiresAt"))
                if exp and now >= exp:
                    self._release_or_convert_reservation_locked(res, "EXPIRED", to_occupied=False, actor="TTL Reaper")
                    changed = True
        return changed

    def _release_emergency_reservations_locked(
        self, emergency_id: int, new_status: str = "RELEASED", hospital_id: int | None = None, actor: str = "System"
    ) -> None:
        for res in self.state.get("reservations", []):
            if res["emergencyId"] == emergency_id and res["status"] == "ACTIVE":
                if hospital_id is None or res["hospitalId"] == hospital_id:
                    self._release_or_convert_reservation_locked(res, new_status, to_occupied=False, actor=actor)

    def _filter_state_for_role(
        self, raw_state: dict[str, Any], role: str = "dispatcher", hospital_id: int | None = None
    ) -> dict[str, Any]:
        filtered = copy.deepcopy(raw_state)
        if role == "sysadmin":
            for e in filtered.get("emergencies", []):
                e["patientName"] = "Redacted (System Admin)"
                e["contactNumber"] = "Redacted"
            for p in filtered.get("prealerts", []):
                p["patientName"] = "Redacted"
        elif role == "ambulance":
            for e in filtered.get("emergencies", []):
                if e.get("contactNumber"):
                    e["contactNumber"] = "Masked for crew"
        elif role == "hospital" and hospital_id is not None:
            for e in filtered.get("emergencies", []):
                if e.get("contactNumber"):
                    e["contactNumber"] = "Masked"
            filtered["prealerts"] = [
                p for p in filtered.get("prealerts", []) if p.get("hospitalId") == hospital_id
            ]
        return filtered

    def broadcast_locked(self, event_name: str = "state", tick_only: bool = False) -> None:
        base_snap = self.snapshot_locked()
        dead: list[dict[str, Any]] = []
        if tick_only:
            payload = json.dumps({"ambulances": base_snap.get("ambulances", [])})
            msg = f"event: tick\ndata: {payload}\n\n"
            for sub in self.subscribers:
                try:
                    sub["q"].put_nowait(msg)
                except queue.Full:
                    dead.append(sub)
        else:
            cache_by_scope: dict[tuple[str, int | None], str] = {}
            for sub in self.subscribers:
                key = (sub["role"], sub["hospitalId"])
                if key not in cache_by_scope:
                    f_snap = self._filter_state_for_role(base_snap, sub["role"], sub["hospitalId"])
                    cache_by_scope[key] = f"event: {event_name}\ndata: {json.dumps(f_snap)}\n\n"
                try:
                    sub["q"].put_nowait(cache_by_scope[key])
                except queue.Full:
                    dead.append(sub)
        for sub in dead:
            if sub in self.subscribers:
                self.subscribers.remove(sub)

    def subscribe(self, role: str = "dispatcher", hospital_id: int | None = None) -> dict[str, Any]:
        sub = {"q": queue.Queue(maxsize=32), "role": role, "hospitalId": hospital_id}
        with self.lock:
            self.subscribers.append(sub)
        return sub

    def unsubscribe(self, sub: dict[str, Any]) -> None:
        with self.lock:
            if sub in self.subscribers:
                self.subscribers.remove(sub)

    def snapshot_locked(self) -> dict[str, Any]:
        return copy.deepcopy(self.state)

    def get_state(self, role: str = "dispatcher", hospital_id: int | None = None) -> dict[str, Any]:
        with self.lock:
            changed = self._expire_reservations_locked()
            changed = self._refresh_hospital_freshness_locked() or changed
            if changed:
                self._persist_locked()
            return self._filter_state_for_role(self.snapshot_locked(), role, hospital_id)

    def get_audit_logs(self, limit: int = 100) -> list[dict[str, Any]]:
        return self.db.fetch_audit_logs(max(1, min(limit, 500)))

    def reset(self, actor: str = "System") -> dict[str, Any]:
        with self.lock:
            self.state = self._default_state()
            self._add_event_locked("reset", "Simulated Mumbai dataset reset to initial seed.", actor=actor)
            self._persist_locked()
            self.broadcast_locked()
            return self.snapshot_locked()

    def run_match(self, body: dict[str, Any]) -> dict[str, Any]:
        if "lat" not in body or "lng" not in body:
            raise BadRequestError("Missing lat/lng coordinates for hospital matching", "INVALID_COORDS")
        try:
            lat = float(body["lat"])
            lng = float(body["lng"])
        except (TypeError, ValueError) as exc:
            raise BadRequestError("Invalid numeric lat/lng coordinates", "INVALID_COORDS") from exc
        if not (-90 <= lat <= 90 and -180 <= lng <= 180):
            raise BadRequestError("Coordinates out of geographic range", "INVALID_COORDS")

        with self.lock:
            self._expire_reservations_locked()
            self._refresh_hospital_freshness_locked()
            rc = copy.deepcopy(self.state["roadConditions"])
            if body.get("trafficLevel") in {"auto", "light", "moderate", "heavy"}:
                rc["trafficLevel"] = body["trafficLevel"]
            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
            res = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                lat,
                lng,
                list(body.get("resources", [])),
                rc,
                body.get("floodMode"),
                set(body.get("excludedIds", [])),
                freshness_threshold_min=threshold,
            )
            res["ambulanceRecommendation"] = recommend_ambulances(
                self.state["ambulances"],
                lat,
                lng,
                str(body.get("type") or "Major trauma"),
                str(body.get("severity") or "Critical"),
                rc,
                body.get("floodMode"),
            )
            return res

    def create_emergency(self, body: dict[str, Any], role: str = "dispatcher", actor: str = "Dispatcher") -> dict[str, Any]:
        if role not in {"dispatcher", "ambulance", "sysadmin"}:
            raise ForbiddenError("Hospital Administrator role cannot register incoming ambulance emergencies.", "EMERGENCY_CREATE_FORBIDDEN")
        if "lat" not in body or "lng" not in body or body["lat"] is None or body["lng"] is None or isinstance(body["lat"], bool) or isinstance(body["lng"], bool):
            raise BadRequestError("Valid numeric latitude and longitude are required.", "INVALID_COORDS")
        try:
            lat = float(body["lat"])
            lng = float(body["lng"])
        except (TypeError, ValueError) as exc:
            raise BadRequestError("Invalid numeric latitude/longitude.", "INVALID_COORDS") from exc
        if not (math.isfinite(lat) and math.isfinite(lng)) or not (-90.0 <= lat <= 90.0 and -180.0 <= lng <= 180.0):
            raise BadRequestError("Coordinates must be finite and within [-90..90, -180..180].", "INVALID_COORDS")

        er_type = str(body.get("type") or "Major trauma").strip()
        if er_type not in VALID_EMERGENCY_TYPES:
            raise BadRequestError(f"Unsupported emergency type '{er_type}'.", "INVALID_EMERGENCY_TYPE")

        severity = str(body.get("severity") or "Critical").strip()
        if severity not in VALID_SEVERITIES:
            raise BadRequestError(f"Unsupported severity '{severity}'.", "INVALID_SEVERITY")

        raw_res = body.get("resources")
        if not isinstance(raw_res, list) or not raw_res:
            raise BadRequestError("At least one mandatory clinical resource must be specified.", "MISSING_RESOURCES")
        resources = [str(r) for r in raw_res]
        if any(r not in RESOURCE_LABELS for r in resources):
            raise BadRequestError("Unknown clinical resource identifier.", "INVALID_RESOURCES")
        if len(set(resources)) != len(resources):
            raise BadRequestError("Duplicate clinical resources are not allowed.", "DUPLICATE_RESOURCES")

        age_val: Any = body.get("age", "")
        if age_val not in ("", None):
            age_int = parse_strict_int(age_val, "age")
            if not (0 <= age_int <= 120):
                raise BadRequestError("Patient age must be between 0 and 120.", "INVALID_AGE")
            age_val = age_int

        patient_name = str(body.get("patientName") or "Anonymous (Demo)").strip()
        if len(patient_name) > 120:
            raise BadRequestError("patientName exceeds maximum length (120).", "INVALID_LENGTH")
        contact = str(body.get("contactNumber") or "").strip()
        if len(contact) > 40:
            raise BadRequestError("contactNumber exceeds maximum length (40).", "INVALID_LENGTH")
        loc_note = str(body.get("locationNote") or "").strip()
        if len(loc_note) > 200:
            raise BadRequestError("locationNote exceeds maximum length (200).", "INVALID_LENGTH")

        with self.lock:
            self._expire_reservations_locked()
            self._refresh_hospital_freshness_locked()
            flood_override = body.get("floodMode")
            amb_rec = recommend_ambulances(
                self.state["ambulances"],
                lat,
                lng,
                er_type,
                severity,
                self.state["roadConditions"],
                flood_override,
            )
            raw_amb = str(body.get("ambulance") or "").strip()
            if not raw_amb or raw_amb.upper() == "AUTO":
                amb_code = amb_rec["bestCode"] or (self.state["ambulances"][0]["code"] if self.state["ambulances"] else "AMB-01")
            else:
                amb_code = raw_amb
                if not any(a["code"] == amb_code for a in self.state["ambulances"]):
                    raise NotFoundError(f"Ambulance unit {amb_code} not found.", "AMBULANCE_NOT_FOUND")

            emergencies = self.state["emergencies"]
            er_id = (emergencies[-1]["id"] + 1) if emergencies else 1
            public_id = f"EMG-{1041 + er_id}"
            patient_id = str(body.get("patientId") or f"PAT-{2040 + er_id}")[:40]
            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))

            matching = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                lat,
                lng,
                resources,
                self.state["roadConditions"],
                flood_override,
                freshness_threshold_min=threshold,
            )
            matching["ambulanceRecommendation"] = amb_rec

            er = {
                "id": er_id,
                "publicId": public_id,
                "patientId": patient_id,
                "patientName": patient_name,
                "age": age_val,
                "contactNumber": contact,
                "ambulance": amb_code,
                "locationNote": loc_note,
                "area": str(body.get("area") or "Andheri")[:80],
                "lat": round(lat, 6),
                "lng": round(lng, 6),
                "type": er_type,
                "severity": severity,
                "resources": resources,
                "floodMode": bool(flood_override) if flood_override is not None else self.state["roadConditions"]["monsoonFlooding"],
                "status": "Intervention Required" if matching["noEligible"] else "Requested",
                "createdAt": utc_now_iso(),
                "matchingResult": matching,
            }
            emergencies.append(er)
            self._add_event_locked(
                "emergency",
                f"{public_id} ({er['type']}, {er['severity']}) registered in {er['area']} [{matching['matchStatus']}].",
                actor=actor,
                details={"emergencyId": er_id, "matchStatus": matching["matchStatus"]},
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"emergency": copy.deepcopy(er), "state": self.snapshot_locked()}

    def _assign_ambulance_locked(
        self,
        amb: dict[str, Any],
        assignment_id: int,
        origin_lat: float,
        origin_lng: float,
        hospital: dict[str, Any],
        eta_min: int,
        route_pts: list[list[float]] | None = None,
    ) -> None:
        pts = (
            route_pts
            if route_pts and len(route_pts) >= 2
            else build_realistic_route(origin_lat, origin_lng, hospital["lat"], hospital["lng"])
        )
        total_sec = max(20, int(eta_min * 60))
        amb["state"] = "EN_ROUTE"
        amb["status"] = _amb_status_display("EN_ROUTE")
        amb["assignmentId"] = assignment_id
        amb["route"] = pts
        amb["progress"] = 0.0
        amb["totalSec"] = total_sec
        amb["etaSec"] = total_sec
        amb["lat"] = pts[0][0]
        amb["lng"] = pts[0][1]

    def confirm_assignment(self, body: dict[str, Any], role: str = "dispatcher", actor: str = "Dispatcher") -> dict[str, Any]:
        if role not in {"dispatcher", "ambulance", "sysadmin"}:
            raise ForbiddenError("Hospital Administrator role cannot dispatch ambulances.", "DISPATCH_FORBIDDEN")
        if "emergencyId" not in body or "hospitalId" not in body:
            raise BadRequestError("emergencyId and hospitalId are required.", "MISSING_FIELDS")
        try:
            er_id = int(body["emergencyId"])
            hosp_id = int(body["hospitalId"])
        except (TypeError, ValueError) as exc:
            raise BadRequestError("emergencyId and hospitalId must be integers.", "INVALID_IDS") from exc

        manual_override = bool(body.get("manualOverride", False))
        override_reason = str(body.get("overrideReason") or "").strip()

        with self.lock:
            self._expire_reservations_locked()
            self._refresh_hospital_freshness_locked()

            er = next((e for e in self.state["emergencies"] if e["id"] == er_id), None)
            if not er:
                raise NotFoundError(f"Emergency #{er_id} not found.", "EMERGENCY_NOT_FOUND")
            if er["status"] in {"Arrived", "Cancelled", "Completed"}:
                raise ConflictError(
                    f"Emergency {er['publicId']} is already {er['status']} and cannot be dispatched.",
                    "EMERGENCY_NOT_ASSIGNABLE",
                )

            hosp = next((h for h in self.state["hospitals"] if h["id"] == hosp_id), None)
            if not hosp:
                raise NotFoundError(f"Hospital #{hosp_id} not found.", "HOSPITAL_NOT_FOUND")

            amb_code = str(body.get("ambulance") or er["ambulance"])
            amb = next((a for a in self.state["ambulances"] if a["code"] == amb_code), None)
            if not amb:
                raise NotFoundError(f"Ambulance {amb_code} not found.", "AMBULANCE_NOT_FOUND")

            # Enforce strict atomic ambulance locking (prevent double-booking across emergencies)
            existing_asg_for_amb = (
                next((a for a in self.state["assignments"] if a["id"] == amb.get("assignmentId")), None)
                if amb.get("assignmentId") is not None
                else None
            )
            same_emergency_transfer = existing_asg_for_amb and existing_asg_for_amb["emergencyId"] == er_id
            if not same_emergency_transfer:
                if amb.get("state", "AVAILABLE") != "AVAILABLE" or amb.get("assignmentId") is not None:
                    raise ConflictError(
                        f"Ambulance {amb_code} is currently {amb.get('state')} on assignment #{amb.get('assignmentId')} and cannot be double-booked.",
                        "AMBULANCE_BUSY",
                        {
                            "ambulance": amb_code,
                            "ambulanceState": amb.get("state"),
                            "currentAssignmentId": amb.get("assignmentId"),
                        },
                    )
            er["ambulance"] = amb_code

            # Server-side clinical eligibility, capacity & freshness gate
            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
            match_res = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                er["lat"],
                er["lng"],
                er["resources"],
                self.state["roadConditions"],
                er.get("floodMode"),
                freshness_threshold_min=threshold,
            )
            rec = next((r for r in match_res["recs"] if r["hospital"]["id"] == hosp_id), None)
            if not rec:
                raise NotFoundError("Hospital evaluation missing.", "HOSPITAL_NOT_FOUND")

            if hosp.get("readinessStatus") == "Unavailable" or hosp.get("edStatus") == "Diverting":
                raise UnprocessableError(
                    f"{hosp['name']} is marked {hosp['readinessStatus']} / ED {hosp['edStatus']} and cannot accept dispatches.",
                    "HOSPITAL_UNAVAILABLE",
                    {"hospitalId": hosp_id, "readinessStatus": hosp["readinessStatus"], "edStatus": hosp["edStatus"]},
                )

            if not rec["eligible"]:
                if not manual_override:
                    raise UnprocessableError(
                        f"{hosp['name']} fails mandatory clinical requirements: {', '.join(rec['missingResources'])}.",
                        "HOSPITAL_INELIGIBLE",
                        {"hospitalId": hosp_id, "missingResources": rec["missingResources"]},
                    )
                if role not in {"dispatcher", "sysadmin"}:
                    raise ForbiddenError(
                        "Only Emergency Dispatcher or System Administrator may authorize manual clinical overrides.",
                        "OVERRIDE_FORBIDDEN",
                    )
                if not override_reason:
                    raise BadRequestError("Manual override requires an explicit overrideReason.", "OVERRIDE_REASON_REQUIRED")

            if rec["stale"]:
                if not manual_override:
                    raise UnprocessableError(
                        f"{hosp['name']} data is unverified/stale ({rec['hospital']['staleMin']}m > {threshold}m limit). Phone verification or manual override required.",
                        "HOSPITAL_DATA_STALE",
                        {"hospitalId": hosp_id, "staleMin": rec["hospital"]["staleMin"], "thresholdMin": threshold},
                    )
                if role not in {"dispatcher", "sysadmin"} or not override_reason:
                    raise UnprocessableError(
                        "Overriding stale hospital data requires dispatcher/sysadmin authorization and overrideReason.",
                        "HOSPITAL_DATA_STALE",
                    )

            # Check hospital is not already overcommitted on reservable bed/vent counts
            if not manual_override:
                if "icu_bed" in er["resources"] and hosp["icuFree"] <= 0:
                    raise ConflictError(f"{hosp['name']} has 0 unreserved ICU beds available.", "HOSPITAL_OVERCOMMITTED")
                if "er_bed" in er["resources"] and hosp["erBedsFree"] <= 0:
                    raise ConflictError(f"{hosp['name']} has 0 unreserved ER beds available.", "HOSPITAL_OVERCOMMITTED")
                if "ventilator" in er["resources"] and hosp["ventFree"] <= 0:
                    raise ConflictError(f"{hosp['name']} has 0 unreserved ventilators available.", "HOSPITAL_OVERCOMMITTED")

            # Divert any prior active assignment + release prior reservation held by this same emergency
            for old in self.state["assignments"]:
                if old["emergencyId"] == er_id and old["status"] in {"Pre-alerted", "Accepted"}:
                    old["status"] = "Diverted"
                    old["divertReason"] = "Reassigned to another hospital"
                    self._release_emergency_reservations_locked(er_id, new_status="TRANSFERRED", hospital_id=old["hospitalId"], actor=actor)
                    for pa in self.state["prealerts"]:
                        if pa["assignmentId"] == old["id"] and pa["status"] in {"Pending", "Accepted"}:
                            pa["status"] = "Diverted"

            eta_min = int(body.get("etaMin") or rec["etaMin"])
            dist_km = float(body.get("distKm") or rec["distKm"])
            route_pts = body.get("route")

            asg_id = (self.state["assignments"][-1]["id"] + 1) if self.state["assignments"] else 1
            assignment = {
                "id": asg_id,
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
                "patientId": er["patientId"],
                "hospitalId": hosp["id"],
                "hospitalName": hosp["name"],
                "ambulance": amb_code,
                "score": rec["score"],
                "etaMin": eta_min,
                "distKm": dist_km,
                "status": "Pre-alerted",
                "manualOverride": manual_override,
                "overrideReason": override_reason if manual_override else "",
                "route": route_pts or build_realistic_route(er["lat"], er["lng"], hosp["lat"], hosp["lng"]),
                "createdAt": utc_now_iso(),
            }
            self.state["assignments"].append(assignment)
            er["status"] = "Pre-alerted"

            pa_id = (self.state["prealerts"][-1]["id"] + 1) if self.state["prealerts"] else 1
            prealert = {
                "id": pa_id,
                "assignmentId": asg_id,
                "hospitalId": hosp["id"],
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
                "patientId": er["patientId"],
                "patientName": er.get("patientName", "Anonymous"),
                "age": er.get("age", ""),
                "area": er["area"],
                "emergencyType": er["type"],
                "severity": er["severity"],
                "resources": list(er["resources"]),
                "etaMin": eta_min,
                "ambulance": amb_code,
                "status": "Pending",
                "createdAt": utc_now_iso(),
            }
            self.state["prealerts"].append(prealert)
            self.state["alertsSent"] += 1

            self._assign_ambulance_locked(
                amb,
                asg_id,
                er["lat"],
                er["lng"],
                hosp,
                eta_min,
                assignment["route"],
            )

            ev_msg = (
                f"{amb_code} dispatched for {er['publicId']} -> {hosp['name']} (ETA {eta_min} min, score {rec['score']:.3f})."
            )
            if manual_override:
                ev_msg = f"MANUAL OVERRIDE ({override_reason}): " + ev_msg
            self._add_event_locked("manual_override" if manual_override else "dispatch", ev_msg, actor=actor, details={"assignmentId": asg_id, "hospitalId": hosp_id})
            self._persist_locked()
            self.broadcast_locked()
            return {
                "assignment": assignment,
                "prealert": prealert,
                "state": self.snapshot_locked(),
            }

    def accept_prealert(
        self,
        pa_id: int,
        ttl_sec: int | None = None,
        role: str = "hospital",
        actor: str = "Hospital Administrator",
        session_hospital_id: int | None = None,
    ) -> dict[str, Any]:
        if role not in {"hospital", "sysadmin", "dispatcher"}:
            raise ForbiddenError("Only Hospital Administrator or System Administrator can confirm pre-alerts.", "PREALERT_FORBIDDEN")

        with self.lock:
            self._expire_reservations_locked()
            pa = next((p for p in self.state["prealerts"] if p["id"] == pa_id), None)
            if not pa:
                raise NotFoundError(f"Pre-alert #{pa_id} not found.", "PREALERT_NOT_FOUND")
            if role == "hospital" and session_hospital_id is not None and pa["hospitalId"] != session_hospital_id:
                raise ForbiddenError(
                    f"Hospital Administrator for Hospital #{session_hospital_id} cannot respond for Hospital #{pa['hospitalId']}.",
                    "HOSPITAL_SCOPE_FORBIDDEN",
                )
            if pa["status"] in {"Diverted", "Cancelled", "Arrived"}:
                raise ConflictError(f"Pre-alert #{pa_id} is {pa['status']} and cannot be confirmed.", "PREALERT_NOT_ACTIVE")

            er = next((e for e in self.state["emergencies"] if e["publicId"] == pa["emergencyPublicId"]), None)
            hosp = next((h for h in self.state["hospitals"] if h["id"] == pa["hospitalId"]), None)
            if not hosp or not er:
                raise NotFoundError("Associated hospital or emergency not found.", "NOT_FOUND")

            # Idempotency: do not double-reserve if emergency already holds an ACTIVE reservation at this hospital
            existing_res = next(
                (
                    r
                    for r in self.state.get("reservations", [])
                    if r["emergencyId"] == er["id"] and r["hospitalId"] == hosp["id"] and r["status"] == "ACTIVE"
                ),
                None,
            )
            if pa["status"] == "Accepted" and existing_res:
                return {"prealert": pa, "reservation": existing_res, "idempotent": True, "state": self.snapshot_locked()}

            # Validate capacity atomically before reserving
            req_res = list(pa.get("resources") or er.get("resources") or [])
            counts = {
                "icu": 1 if "icu_bed" in req_res else 0,
                "er": 1 if "er_bed" in req_res else 0,
                "vent": 1 if "ventilator" in req_res else 0,
            }
            if counts["icu"] and (hosp["icuFree"] < 1 or hosp["icuOccupied"] + hosp["icuReserved"] + 1 > hosp["icuTotal"]):
                raise ConflictError(
                    f"{hosp['name']} has insufficient ICU capacity ({hosp['icuFree']} free) to confirm reservation.",
                    "CAPACITY_EXHAUSTED",
                    {"resource": "icu_bed", "hospitalId": hosp["id"]},
                )
            if counts["er"] and (hosp["erBedsFree"] < 1 or hosp["erBedsOccupied"] + hosp["erBedsReserved"] + 1 > hosp["erBedsTotal"]):
                raise ConflictError(
                    f"{hosp['name']} has insufficient ER bed capacity ({hosp['erBedsFree']} free) to confirm reservation.",
                    "CAPACITY_EXHAUSTED",
                    {"resource": "er_bed", "hospitalId": hosp["id"]},
                )
            if counts["vent"] and (hosp["ventFree"] < 1 or hosp["ventOccupied"] + hosp["ventReserved"] + 1 > hosp["ventTotal"]):
                raise ConflictError(
                    f"{hosp['name']} has insufficient ventilators ({hosp['ventFree']} free) to confirm reservation.",
                    "CAPACITY_EXHAUSTED",
                    {"resource": "ventilator", "hospitalId": hosp["id"]},
                )

            if not existing_res:
                hosp["icuReserved"] = int(hosp.get("icuReserved", 0)) + counts["icu"]
                hosp["erBedsReserved"] = int(hosp.get("erBedsReserved", 0)) + counts["er"]
                hosp["ventReserved"] = int(hosp.get("ventReserved", 0)) + counts["vent"]
                sync_hospital_capacity_fields(hosp)
                threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
                hosp["readinessStatus"] = derive_readiness_status(hosp, threshold)

                eff_ttl = max(5, int(ttl_sec if ttl_sec is not None else self.state["config"].get("reservationTtlSec", DEFAULT_RESERVATION_TTL_SEC)))
                res_id = (self.state["reservations"][-1]["id"] + 1) if self.state.get("reservations") else 1
                existing_res = {
                    "id": res_id,
                    "emergencyId": er["id"],
                    "emergencyPublicId": er["publicId"],
                    "assignmentId": pa["assignmentId"],
                    "hospitalId": hosp["id"],
                    "counts": counts,
                    "status": "ACTIVE",
                    "expiresAt": utc_now_iso(seconds_delta=eff_ttl),
                    "createdAt": utc_now_iso(),
                    "updatedAt": utc_now_iso(),
                }
                self.state.setdefault("reservations", []).append(existing_res)

            pa["status"] = "Accepted"
            pa["acceptedAt"] = utc_now_iso()
            asg = next((a for a in self.state["assignments"] if a["id"] == pa["assignmentId"]), None)
            if asg and asg["status"] == "Pre-alerted":
                asg["status"] = "Accepted"
            er["status"] = "Accepted"

            self._add_event_locked(
                "accept",
                f"{hosp['name']} confirmed pre-alert for {pa['emergencyPublicId']} — reserved resources (ICU {hosp['icuFree']} free, {hosp['icuReserved']} reserved).",
                actor=actor,
                details={"reservationId": existing_res["id"], "hospitalId": hosp["id"]},
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"prealert": pa, "reservation": existing_res, "idempotent": False, "state": self.snapshot_locked()}

    def divert_prealert(
        self,
        pa_id: int,
        reason: str = "Rejected / Capacity full",
        role: str = "hospital",
        actor: str = "Hospital Administrator",
        session_hospital_id: int | None = None,
    ) -> dict[str, Any]:
        if role not in {"hospital", "sysadmin", "dispatcher"}:
            raise ForbiddenError("Unauthorized role cannot reject or divert hospital pre-alerts.", "PREALERT_FORBIDDEN")

        with self.lock:
            self._expire_reservations_locked()
            self._refresh_hospital_freshness_locked()
            pa = next((p for p in self.state["prealerts"] if p["id"] == pa_id), None)
            if not pa:
                raise NotFoundError(f"Pre-alert #{pa_id} not found.", "PREALERT_NOT_FOUND")
            if role == "hospital" and session_hospital_id is not None and pa["hospitalId"] != session_hospital_id:
                raise ForbiddenError(
                    f"Hospital Administrator for Hospital #{session_hospital_id} cannot divert pre-alerts for Hospital #{pa['hospitalId']}.",
                    "HOSPITAL_SCOPE_FORBIDDEN",
                )
            if pa["status"] in {"Diverted", "Cancelled", "Arrived"}:
                raise ConflictError(f"Pre-alert #{pa_id} is already {pa['status']}.", "PREALERT_NOT_ACTIVE")
            er = next((e for e in self.state["emergencies"] if e["publicId"] == pa["emergencyPublicId"]), None)
            if not er:
                raise NotFoundError("Emergency not found.", "EMERGENCY_NOT_FOUND")

            now_iso = utc_now_iso()
            old_asg = next((a for a in self.state["assignments"] if a["id"] == pa["assignmentId"]), None)
            if old_asg and old_asg["status"] != "Arrived":
                old_asg["status"] = "Diverted"
                old_asg["divertedAt"] = now_iso
                old_asg["divertReason"] = reason

            pa["status"] = "Diverted"
            pa["divertedAt"] = now_iso
            pa["divertReason"] = reason

            # Release/transfer active reservation held at the diverting hospital
            self._release_emergency_reservations_locked(
                er["id"], new_status="TRANSFERRED", hospital_id=pa["hospitalId"], actor=actor
            )

            amb = next((a for a in self.state["ambulances"] if a["code"] == er["ambulance"]), None)
            origin_lat = amb["lat"] if amb and amb.get("state") in {"EN_ROUTE", "AT_PICKUP", "TRANSPORTING"} else er["lat"]
            origin_lng = amb["lng"] if amb and amb.get("state") in {"EN_ROUTE", "AT_PICKUP", "TRANSPORTING"} else er["lng"]

            diverted_hosp_ids = {
                a["hospitalId"]
                for a in self.state["assignments"]
                if a["emergencyId"] == er["id"] and a["status"] == "Diverted"
            }

            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
            match_res = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                origin_lat,
                origin_lng,
                er["resources"],
                self.state["roadConditions"],
                er.get("floodMode"),
                excluded_ids=diverted_hosp_ids,
                freshness_threshold_min=threshold,
            )

            best = (
                next((r for r in match_res["recs"] if r["hospital"]["id"] == match_res["bestId"]), None)
                if match_res["bestId"] is not None
                else None
            )
            if not best or match_res["noEligible"] or not best["confirmedEligible"]:
                er["status"] = "Intervention Required"
                if amb and amb.get("assignmentId") == pa["assignmentId"]:
                    amb["state"] = "AVAILABLE"
                    amb["status"] = _amb_status_display("AVAILABLE")
                    amb["assignmentId"] = None
                    amb["route"] = []
                self._add_event_locked(
                    "divert_failed",
                    f"{pa['emergencyPublicId']} rejected by hospital #{pa['hospitalId']} ({reason}) — NO_ELIGIBLE_HOSPITAL. Dispatcher intervention required.",
                    actor=actor,
                )
                self._persist_locked()
                self.broadcast_locked()
                return {
                    "diverted": True,
                    "reassigned": False,
                    "matchStatus": match_res["matchStatus"],
                    "message": "NO_ELIGIBLE_HOSPITAL: No alternative confirmed hospital meets mandatory requirements. Dispatcher intervention required.",
                    "state": self.snapshot_locked(),
                }

            hosp = next(h for h in self.state["hospitals"] if h["id"] == best["hospital"]["id"])
            new_asg_id = (self.state["assignments"][-1]["id"] + 1) if self.state["assignments"] else 1
            route_pts = build_realistic_route(origin_lat, origin_lng, hosp["lat"], hosp["lng"])
            new_asg = {
                "id": new_asg_id,
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
                "patientId": er["patientId"],
                "hospitalId": hosp["id"],
                "hospitalName": hosp["name"],
                "ambulance": er["ambulance"],
                "score": best["score"],
                "etaMin": best["etaMin"],
                "distKm": best["distKm"],
                "status": "Pre-alerted",
                "route": route_pts,
                "createdAt": utc_now_iso(),
            }
            self.state["assignments"].append(new_asg)
            er["status"] = "Pre-alerted"

            new_pa_id = (self.state["prealerts"][-1]["id"] + 1) if self.state["prealerts"] else 1
            new_pa = {
                "id": new_pa_id,
                "assignmentId": new_asg_id,
                "hospitalId": hosp["id"],
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
                "patientId": er["patientId"],
                "patientName": er.get("patientName", "Anonymous"),
                "age": er.get("age", ""),
                "area": er["area"],
                "emergencyType": er["type"],
                "severity": er["severity"],
                "resources": list(er["resources"]),
                "etaMin": best["etaMin"],
                "ambulance": er["ambulance"],
                "status": "Pending",
                "createdAt": utc_now_iso(),
            }
            self.state["prealerts"].append(new_pa)
            self.state["alertsSent"] += 1

            if amb:
                self._assign_ambulance_locked(
                    amb,
                    new_asg_id,
                    origin_lat,
                    origin_lng,
                    hosp,
                    best["etaMin"],
                    route_pts,
                )

            self._add_event_locked(
                "divert",
                f"{pa['emergencyPublicId']} diverted ({reason}) -> re-routed to {hosp['name']} (ETA {best['etaMin']} min).",
                actor=actor,
                details={"newAssignmentId": new_asg_id, "hospitalId": hosp["id"]},
            )
            self._persist_locked()
            self.broadcast_locked()
            return {
                "diverted": True,
                "reassigned": True,
                "assignment": new_asg,
                "prealert": new_pa,
                "state": self.snapshot_locked(),
            }

    def arrive_assignment(self, asg_id: int, actor: str = "Crew / Hospital") -> dict[str, Any]:
        with self.lock:
            self._expire_reservations_locked()
            asg = next((a for a in self.state["assignments"] if a["id"] == asg_id), None)
            if not asg:
                raise NotFoundError(f"Assignment #{asg_id} not found.", "ASSIGNMENT_NOT_FOUND")
            if asg["status"] == "Cancelled":
                raise ConflictError("Cancelled assignment cannot be marked Arrived.", "INVALID_STATE_TRANSITION")
            if asg["status"] == "Arrived":
                return {"assignment": asg, "idempotent": True, "state": self.snapshot_locked()}

            asg["status"] = "Arrived"
            asg["arrivedAt"] = utc_now_iso()
            er = next((e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]), None)
            if er:
                er["status"] = "Arrived"
            for pa in self.state["prealerts"]:
                if pa["assignmentId"] == asg_id and pa["status"] in {"Pending", "Accepted"}:
                    pa["status"] = "Arrived"

            # Convert active bed reservation to occupied patient capacity
            for res in self.state.get("reservations", []):
                if res["assignmentId"] == asg_id and res["status"] == "ACTIVE":
                    self._release_or_convert_reservation_locked(
                        res, "CONVERTED_OCCUPIED", to_occupied=True, actor=actor
                    )

            amb = next((a for a in self.state["ambulances"] if a.get("assignmentId") == asg_id), None)
            if amb:
                amb["state"] = "AVAILABLE"
                amb["status"] = _amb_status_display("AVAILABLE")
                amb["assignmentId"] = None
                amb["progress"] = 1.0
                amb["etaSec"] = 0
                amb["route"] = []

            self._add_event_locked(
                "arrived",
                f"{asg['ambulance']} arrived at {asg['hospitalName']} with {asg['emergencyPublicId']}. Handover complete.",
                actor=actor,
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"assignment": asg, "state": self.snapshot_locked()}

    def cancel_assignment(self, asg_id: int, reason: str = "Cancelled by dispatcher", actor: str = "Dispatcher") -> dict[str, Any]:
        with self.lock:
            asg = next((a for a in self.state["assignments"] if a["id"] == asg_id), None)
            if not asg:
                raise NotFoundError(f"Assignment #{asg_id} not found.", "ASSIGNMENT_NOT_FOUND")
            if asg["status"] in {"Cancelled", "Diverted"}:
                return {"assignment": asg, "idempotent": True, "state": self.snapshot_locked()}

            was_arrived = asg["status"] == "Arrived"
            asg["status"] = "Cancelled"
            asg["cancelledAt"] = utc_now_iso()
            asg["cancelReason"] = reason

            er = next((e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]), None)
            if er and er["status"] != "Arrived":
                er["status"] = "Cancelled"
            for pa in self.state["prealerts"]:
                if pa["assignmentId"] == asg_id and pa["status"] in {"Pending", "Accepted"}:
                    pa["status"] = "Cancelled"

            # Restore reserved or occupied capacity if cancelled
            for res in self.state.get("reservations", []):
                if res["assignmentId"] == asg_id:
                    if res["status"] == "ACTIVE":
                        self._release_or_convert_reservation_locked(res, "RELEASED", to_occupied=False, actor=actor)
                    elif res["status"] == "CONVERTED_OCCUPIED" and was_arrived:
                        h = next((x for x in self.state["hospitals"] if x["id"] == res["hospitalId"]), None)
                        if h:
                            counts = res.get("counts", {})
                            h["icuOccupied"] = max(0, h["icuOccupied"] - int(counts.get("icu", 0)))
                            h["erBedsOccupied"] = max(0, h["erBedsOccupied"] - int(counts.get("er", 0)))
                            h["ventOccupied"] = max(0, h["ventOccupied"] - int(counts.get("vent", 0)))
                            sync_hospital_capacity_fields(h)
                            h["readinessStatus"] = derive_readiness_status(
                                h, int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
                            )
                        res["status"] = "RELEASED"
                        res["updatedAt"] = utc_now_iso()

            amb = next((a for a in self.state["ambulances"] if a.get("assignmentId") == asg_id), None)
            if amb:
                amb["state"] = "AVAILABLE"
                amb["status"] = _amb_status_display("AVAILABLE")
                amb["assignmentId"] = None
                amb["route"] = []
                amb["etaSec"] = 0

            self._add_event_locked("cancelled", f"Assignment #{asg_id} ({asg['emergencyPublicId']}) cancelled: {reason}.", actor=actor)
            self._persist_locked()
            self.broadcast_locked()
            return {"assignment": asg, "state": self.snapshot_locked()}

    def complete_or_discharge_assignment(self, asg_id: int, actor: str = "Hospital Administrator") -> dict[str, Any]:
        """Restore occupied hospital resources when patient treatment completes / discharges."""
        with self.lock:
            asg = next((a for a in self.state["assignments"] if a["id"] == asg_id), None)
            if not asg:
                raise NotFoundError(f"Assignment #{asg_id} not found.", "ASSIGNMENT_NOT_FOUND")
            if asg["status"] == "Completed":
                return {"assignment": asg, "idempotent": True, "state": self.snapshot_locked()}

            asg["status"] = "Completed"
            asg["completedAt"] = utc_now_iso()
            er = next((e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]), None)
            if er:
                er["status"] = "Completed"

            for res in self.state.get("reservations", []):
                if res["assignmentId"] == asg_id:
                    if res["status"] == "ACTIVE":
                        self._release_or_convert_reservation_locked(res, "RELEASED", to_occupied=False, actor=actor)
                    elif res["status"] == "CONVERTED_OCCUPIED":
                        h = next((x for x in self.state["hospitals"] if x["id"] == res["hospitalId"]), None)
                        if h:
                            counts = res.get("counts", {})
                            h["icuOccupied"] = max(0, h["icuOccupied"] - int(counts.get("icu", 0)))
                            h["erBedsOccupied"] = max(0, h["erBedsOccupied"] - int(counts.get("er", 0)))
                            h["ventOccupied"] = max(0, h["ventOccupied"] - int(counts.get("vent", 0)))
                            sync_hospital_capacity_fields(h)
                            h["readinessStatus"] = derive_readiness_status(
                                h, int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))
                            )
                        res["status"] = "RELEASED"
                        res["updatedAt"] = utc_now_iso()

            amb = next((a for a in self.state["ambulances"] if a.get("assignmentId") == asg_id), None)
            if amb:
                amb["state"] = "AVAILABLE"
                amb["status"] = _amb_status_display("AVAILABLE")
                amb["assignmentId"] = None
                amb["route"] = []
                amb["etaSec"] = 0

            self._add_event_locked("completed", f"Case {asg['emergencyPublicId']} completed & occupied beds restored at {asg['hospitalName']}.", actor=actor)
            self._persist_locked()
            self.broadcast_locked()
            return {"assignment": asg, "state": self.snapshot_locked()}

    def record_intervention(self, er_id: int, body: dict[str, Any], role: str = "dispatcher", actor: str = "Dispatcher") -> dict[str, Any]:
        if role not in {"dispatcher", "sysadmin"}:
            raise ForbiddenError("Only Emergency Dispatcher or System Administrator can record interventions.", "INTERVENTION_FORBIDDEN")
        note = str(body.get("note") or body.get("reason") or "").strip()
        if not note:
            raise BadRequestError("Intervention note/reason is required.", "MISSING_INTERVENTION_NOTE")
        with self.lock:
            er = next((e for e in self.state["emergencies"] if e["id"] == er_id), None)
            if not er:
                raise NotFoundError(f"Emergency #{er_id} not found.", "EMERGENCY_NOT_FOUND")
            er["interventionNote"] = note
            er["interventionAt"] = utc_now_iso()
            er["interventionBy"] = actor
            self._add_event_locked(
                "intervention",
                f"Dispatcher intervention logged for {er['publicId']}: {note}",
                actor=actor,
                details={"emergencyId": er_id, "note": note},
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"emergency": copy.deepcopy(er), "state": self.snapshot_locked()}

    def update_ambulance_status(self, code: str, body: dict[str, Any], actor: str = "Dispatcher") -> dict[str, Any]:
        target_state = str(body.get("state") or "").upper()
        if target_state not in CANONICAL_AMBULANCE_STATES:
            raise BadRequestError(
                f"Invalid ambulance state '{target_state}'. Allowed: {sorted(CANONICAL_AMBULANCE_STATES)}",
                "INVALID_AMBULANCE_STATE",
            )
        with self.lock:
            amb = next((a for a in self.state["ambulances"] if a["code"] == code), None)
            if not amb:
                raise NotFoundError(f"Ambulance {code} not found.", "AMBULANCE_NOT_FOUND")
            current_state = amb.get("state", "AVAILABLE")
            if target_state == current_state:
                return {"ambulance": copy.deepcopy(amb), "idempotent": True, "state": self.snapshot_locked()}
            allowed = AMBULANCE_TRANSITIONS.get(current_state, set())
            if target_state not in allowed:
                raise ConflictError(
                    f"Cannot transition {code} from {current_state} to {target_state}.",
                    "INVALID_STATE_TRANSITION",
                    {"currentState": current_state, "allowed": sorted(allowed)},
                )
            if target_state in {"AVAILABLE", "OUT_OF_SERVICE", "COMPLETED"} and amb.get("assignmentId") is not None:
                linked = next((a for a in self.state["assignments"] if a["id"] == amb.get("assignmentId")), None)
                if linked and linked["status"] in {"Pre-alerted", "Accepted"}:
                    raise ConflictError(
                        f"Cannot transition {code} to {target_state} while assigned to active assignment #{amb['assignmentId']}. Complete handover or cancel first.",
                        "AMBULANCE_BUSY",
                    )
            amb["state"] = target_state
            amb["status"] = _amb_status_display(target_state)
            if target_state in {"AVAILABLE", "COMPLETED", "OUT_OF_SERVICE"}:
                amb["assignmentId"] = None
                amb["route"] = []
                amb["etaSec"] = 0
            self._add_event_locked("ambulance", f"{code} transitioned {current_state} -> {target_state}.", actor=actor)
            self._persist_locked()
            self.broadcast_locked()
            return {"ambulance": copy.deepcopy(amb), "state": self.snapshot_locked()}

    def update_hospital(
        self,
        hosp_id: int,
        patch: dict[str, Any],
        role: str = "hospital",
        actor: str = "Hospital Administrator",
        session_hospital_id: int | None = None,
    ) -> dict[str, Any]:
        if role not in {"hospital", "sysadmin"}:
            raise ForbiddenError("Only authorized Hospital Administrator or System Administrator can update hospital capacities.", "HOSPITAL_FORBIDDEN")
        if role == "hospital" and session_hospital_id is not None and hosp_id != session_hospital_id:
            raise ForbiddenError(
                f"Hospital Administrator for Hospital #{session_hospital_id} cannot modify Hospital #{hosp_id}.",
                "HOSPITAL_SCOPE_FORBIDDEN",
            )

        with self.lock:
            self._expire_reservations_locked()
            h_orig = next((x for x in self.state["hospitals"] if x["id"] == hosp_id), None)
            if not h_orig:
                raise NotFoundError(f"Hospital #{hosp_id} not found.", "HOSPITAL_NOT_FOUND")

            # Validate atomically against a working copy so failed updates never leave partial edits
            h = copy.deepcopy(h_orig)
            threshold = int(self.state["config"].get("freshnessThresholdMin", DEFAULT_FRESHNESS_THRESHOLD_MIN))

            for total_k, free_k, res_k, occ_k in (
                ("icuTotal", "icuFree", "icuReserved", "icuOccupied"),
                ("erBedsTotal", "erBedsFree", "erBedsReserved", "erBedsOccupied"),
                ("ventTotal", "ventFree", "ventReserved", "ventOccupied"),
            ):
                if free_k in patch:
                    val = parse_strict_int(patch[free_k], free_k)
                    reserved = int(h.get(res_k, 0))
                    total = int(h.get(total_k, 0))
                    if val < 0:
                        raise UnprocessableError(f"{free_k} cannot be negative.", "CAPACITY_INVARIANT_VIOLATION")
                    if val > total - reserved:
                        raise UnprocessableError(
                            f"{free_k}={val} exceeds unreserved capacity ({total} total - {reserved} reserved).",
                            "CAPACITY_INVARIANT_VIOLATION",
                        )
                    h[occ_k] = total - reserved - val
                    h[free_k] = val

            if "bloodUnits" in patch:
                bu = parse_strict_int(patch["bloodUnits"], "bloodUnits")
                if bu < 0:
                    raise UnprocessableError("bloodUnits cannot be negative.", "CAPACITY_INVARIANT_VIOLATION")
                h["bloodUnits"] = bu

            if "edStatus" in patch:
                if patch["edStatus"] not in {"Open", "Busy", "At Capacity", "Diverting"}:
                    raise BadRequestError("Invalid edStatus.", "INVALID_ED_STATUS")
                h["edStatus"] = patch["edStatus"]

            if "specialists" in patch:
                if not isinstance(patch["specialists"], dict):
                    raise BadRequestError("specialists must be an object.", "INVALID_SPECIALISTS")
                for sk, sv in patch["specialists"].items():
                    if sk not in h["specialists"]:
                        raise BadRequestError(f"Unknown specialist '{sk}'.", "INVALID_SPECIALISTS")
                    if not isinstance(sv, bool):
                        raise BadRequestError(f"Specialist '{sk}' availability must be boolean.", "INVALID_BOOLEAN")
                    h["specialists"][sk] = sv

            if "staleMin" in patch:
                sm = parse_strict_int(patch["staleMin"], "staleMin")
                if sm < 0:
                    raise BadRequestError("staleMin cannot be negative.", "INVALID_TIMESTAMP")
                h["staleMin"] = sm
            else:
                h["staleMin"] = 0
            h["lastUpdatedAt"] = utc_now_iso(h["staleMin"])

            src = str(patch.get("dataSource") or ("SYSTEM_ADMIN" if role == "sysadmin" else "HOSPITAL_PORTAL"))
            h["dataSource"] = src if src in DATA_SOURCES else "API_UPDATE"
            h["updatedBy"] = str(patch.get("updatedBy") or actor)[:100]

            sync_hospital_capacity_fields(h)

            if "readinessStatus" in patch:
                rs = patch["readinessStatus"]
                if rs not in {"Available", "Partially Available", "Unavailable", "Unverified"}:
                    raise BadRequestError("Invalid readinessStatus.", "INVALID_READINESS_STATUS")
                if rs == "Available" and (
                    h["edStatus"] in {"At Capacity", "Diverting"} or (h["icuFree"] == 0 and h["erBedsFree"] == 0)
                ):
                    raise UnprocessableError(
                        "Contradictory status: cannot mark Available when ED is At Capacity/Diverting or both ICU and ER beds are 0.",
                        "CONTRADICTORY_HOSPITAL_STATE",
                    )
                h["readinessStatus"] = rs
            else:
                h["readinessStatus"] = derive_readiness_status(h, threshold)

            vstat = compute_verification_status(h, h["staleMin"], threshold)
            h["verificationStatus"] = vstat
            changed_res_keys: set[str] = set()
            if "icuFree" in patch:
                changed_res_keys.add("icu_bed")
            if "erBedsFree" in patch:
                changed_res_keys.add("er_bed")
            if "ventFree" in patch:
                changed_res_keys.add("ventilator")
            if "bloodUnits" in patch:
                changed_res_keys.add("blood_bank")
            if "specialists" in patch:
                changed_res_keys.add("specialists")
            h["resourceMeta"] = build_resource_meta(
                h["lastUpdatedAt"],
                h["updatedBy"],
                h["dataSource"],
                vstat,
                existing=h.get("resourceMeta"),
                only_keys=changed_res_keys if changed_res_keys else None,
            )

            # Commit validated hospital snapshot back into store
            idx = next(i for i, x in enumerate(self.state["hospitals"]) if x["id"] == hosp_id)
            self.state["hospitals"][idx] = h

            self._add_event_locked(
                "hospital",
                f"{h['name']} updated by {h['updatedBy']} ({h['dataSource']}): {h['readinessStatus']} (ICU {h['icuFree']}/{h['icuTotal']}, ER {h['erBedsFree']}/{h['erBedsTotal']}, Vent {h['ventFree']}/{h['ventTotal']}).",
                actor=h["updatedBy"],
                details={"hospitalId": hosp_id, "dataSource": h["dataSource"]},
            )
            self._persist_locked()

            reassigned_count = 0
            if h["readinessStatus"] == "Unavailable" or h["edStatus"] == "Diverting":
                active_pas = [
                    p
                    for p in list(self.state["prealerts"])
                    if p["hospitalId"] == hosp_id and p["status"] in {"Pending", "Accepted"}
                ]
                for pa in active_pas:
                    res = self.divert_prealert(
                        pa["id"],
                        f"{h['name']} became {h['readinessStatus']}",
                        role="sysadmin",
                        actor=h["updatedBy"],
                    )
                    if res.get("reassigned"):
                        reassigned_count += 1
            else:
                # Flag any active assignment whose required resources became unavailable even if partially available
                for asg in self.state["assignments"]:
                    if asg["hospitalId"] == hosp_id and asg["status"] in {"Pre-alerted", "Accepted"}:
                        er = next((e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]), None)
                        if er:
                            missing_now = [check_resource(h, r)[1] for r in er["resources"] if not check_resource(h, r)[0]]
                            asg["reviewRequired"] = bool(missing_now)
                            asg["reviewReason"] = ", ".join(missing_now) if missing_now else ""
                            if missing_now:
                                self._add_event_locked(
                                    "review_required",
                                    f"Active case {asg['emergencyPublicId']} at {h['name']} flagged for review: {', '.join(missing_now)}.",
                                    actor=h["updatedBy"],
                                    details={"assignmentId": asg["id"], "missingResources": missing_now},
                                )
                                self._persist_locked()

            self.broadcast_locked()
            return {
                "hospital": copy.deepcopy(h),
                "reassignedCount": reassigned_count,
                "state": self.snapshot_locked(),
            }

    def update_config(self, body: dict[str, Any], role: str = "sysadmin", actor: str = "System Administrator") -> dict[str, Any]:
        if role not in {"sysadmin", "dispatcher"}:
            raise ForbiddenError("Only System Administrator or Dispatcher may change platform config.", "CONFIG_FORBIDDEN")
        with self.lock:
            cfg = self.state["config"]
            if "freshnessThresholdMin" in body:
                val = int(body["freshnessThresholdMin"])
                if not (1 <= val <= 1440):
                    raise BadRequestError("freshnessThresholdMin must be between 1 and 1440.", "INVALID_CONFIG")
                cfg["freshnessThresholdMin"] = val
            if "reservationTtlSec" in body:
                ttl = int(body["reservationTtlSec"])
                if not (5 <= ttl <= 7200):
                    raise BadRequestError("reservationTtlSec must be between 5 and 7200.", "INVALID_CONFIG")
                cfg["reservationTtlSec"] = ttl
            self._refresh_hospital_freshness_locked()
            self._add_event_locked(
                "config",
                f"Policy config updated: freshnessThreshold={cfg['freshnessThresholdMin']}m, reservationTtl={cfg['reservationTtlSec']}s.",
                actor=actor,
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"config": copy.deepcopy(cfg), "state": self.snapshot_locked()}

    def update_weights(self, body: dict[str, Any], role: str = "sysadmin", actor: str = "System Administrator") -> dict[str, Any]:
        if role not in {"sysadmin", "dispatcher"}:
            raise ForbiddenError("Only System Administrator or Dispatcher can change matching weights.", "WEIGHTS_FORBIDDEN")
        with self.lock:
            r = float(body.get("readiness", 0.6))
            t = float(body.get("travel", 0.3))
            d = float(body.get("distance", 0.1))
            if r < 0 or t < 0 or d < 0:
                raise BadRequestError("Matching weights cannot be negative.", "INVALID_WEIGHTS")
            total = r + t + d
            if total <= 0:
                raise BadRequestError("Weights must sum > 0", "INVALID_WEIGHTS")
            self.state["weights"] = {
                "readiness": round(r / total, 3),
                "travel": round(t / total, 3),
                "distance": round(d / total, 3),
            }
            self._add_event_locked(
                "weights",
                f"Matching weights updated: R={self.state['weights']['readiness']:.0%}, T={self.state['weights']['travel']:.0%}, D={self.state['weights']['distance']:.0%}.",
                actor=actor,
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"weights": self.state["weights"], "state": self.snapshot_locked()}

    def update_conditions(self, body: dict[str, Any], actor: str = "Dispatcher") -> dict[str, Any]:
        with self.lock:
            rc = self.state["roadConditions"]
            if "trafficLevel" in body and body["trafficLevel"] in {"auto", "light", "moderate", "heavy"}:
                rc["trafficLevel"] = body["trafficLevel"]
            if "monsoonFlooding" in body:
                rc["monsoonFlooding"] = bool(body["monsoonFlooding"])
            if "toggleClosureId" in body:
                cid = body["toggleClosureId"]
                for c in rc["roadClosures"]:
                    if c["id"] == cid:
                        c["active"] = not c["active"]
            self._add_event_locked(
                "traffic",
                f"Road conditions updated: traffic={rc['trafficLevel']}, monsoon_flooding={'ON' if rc['monsoonFlooding'] else 'OFF'}.",
                actor=actor,
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"roadConditions": copy.deepcopy(rc), "state": self.snapshot_locked()}

    def tick_simulation(self) -> None:
        with self.lock:
            structural_change = self._expire_reservations_locked()
            structural_change = self._refresh_hospital_freshness_locked() or structural_change
            telemetry_moved = False
            speed = int(self.state.get("simSpeedMultiplier", 4))
            for amb in self.state["ambulances"]:
                if amb.get("state") in {"EN_ROUTE", "TRANSPORTING"} and amb.get("route") and amb.get("totalSec", 0) > 0:
                    step_sec = max(1, speed)
                    amb["etaSec"] = max(0, int(amb["etaSec"]) - step_sec)
                    amb["progress"] = min(1.0, 1.0 - (amb["etaSec"] / float(amb["totalSec"])))
                    lat, lng = interpolate_route(amb["route"], amb["progress"])
                    amb["lat"] = lat
                    amb["lng"] = lng
                    telemetry_moved = True

                    if amb["etaSec"] <= 0 and amb.get("assignmentId") is not None:
                        asg_id = amb["assignmentId"]
                        asg = next((a for a in self.state["assignments"] if a["id"] == asg_id), None)
                        if asg and asg["status"] in {"Pre-alerted", "Accepted"}:
                            asg["status"] = "Arrived"
                            asg["arrivedAt"] = utc_now_iso()
                            er = next((e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]), None)
                            if er:
                                er["status"] = "Arrived"
                            for pa in self.state["prealerts"]:
                                if pa["assignmentId"] == asg_id and pa["status"] in {"Pending", "Accepted"}:
                                    pa["status"] = "Arrived"
                            for res in self.state.get("reservations", []):
                                if res["assignmentId"] == asg_id and res["status"] == "ACTIVE":
                                    self._release_or_convert_reservation_locked(
                                        res, "CONVERTED_OCCUPIED", to_occupied=True, actor="Simulation Arrival"
                                    )
                            amb["state"] = "AVAILABLE"
                            amb["status"] = _amb_status_display("AVAILABLE")
                            amb["assignmentId"] = None
                            self._add_event_locked(
                                "arrived",
                                f"{amb['code']} reached {asg['hospitalName']} with {asg['emergencyPublicId']}.",
                                actor="Simulation",
                            )
                            structural_change = True
            if structural_change or telemetry_moved:
                self._persist_locked()
                self.broadcast_locked(tick_only=(telemetry_moved and not structural_change))


STORE = AppStateStore(DB_PATH)


class ArogyaHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        sys.stderr.write(f"[AarogyaMarg] {self.address_string()} - {format % args}\n")

    def _extract_token(self) -> str | None:
        auth_hdr = self.headers.get("Authorization") or ""
        if auth_hdr.startswith("Bearer "):
            return auth_hdr[7:].strip()
        cookie_hdr = self.headers.get("Cookie")
        if cookie_hdr:
            c = SimpleCookie()
            try:
                c.load(cookie_hdr)
                if "am_session" in c:
                    return c["am_session"].value
            except Exception:
                pass
        return None

    def _authenticate(self) -> dict[str, Any]:
        tok = self._extract_token()
        session = STORE.verify_session_token(tok)
        if not session:
            raise ApiError("Authentication required. Please sign in at /login.", status=401, code="UNAUTHORIZED")
        return session

    def _client_ip(self) -> str:
        xff = (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
        return xff or str(self.client_address[0])

    def _is_secure_request(self) -> bool:
        proto = (self.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip().lower()
        return ENV == "production" or proto == "https"

    def _cors_origin(self) -> str | None:
        origin = (self.headers.get("Origin") or "").strip().rstrip("/")
        if not origin:
            return None
        if "*" in CORS_ALLOWED_ORIGINS or origin in CORS_ALLOWED_ORIGINS:
            return origin
        return None

    def _send_cors_headers(self) -> None:
        origin = self._cors_origin()
        if origin:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Access-Control-Allow-Credentials", "true")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
            self.send_header("Vary", "Origin")

    def _session_cookie_header(self, token: str, max_age: int) -> str:
        secure = self._is_secure_request()
        cross_origin = bool(self._cors_origin())
        samesite = "None" if (cross_origin and secure) else "Lax"
        parts = [
            f"am_session={token}",
            "HttpOnly",
            f"SameSite={samesite}",
            "Path=/",
            f"Max-Age={max_age}",
        ]
        if secure:
            parts.append("Secure")
        return "; ".join(parts)

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self._send_cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path in ("/health", "/api/health"):
            raw = json.dumps(
                {"ok": True, "service": "AarogyaMarg", "schemaVersion": SCHEMA_VERSION, "dbEngine": STORE.db_engine, "time": utc_now_iso()}
            ).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self._send_cors_headers()
            self.end_headers()
            return
        if path == "/config.js":
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.end_headers()
            return
        rel = "/login.html" if path == "/login" else ("/index.html" if path in ("", "/") else path)
        clean = urllib.parse.unquote(rel.lstrip("/"))
        if "/" in clean or "\\" in clean or clean not in ALLOWED_STATIC_FILES or not (ROOT_DIR / clean).is_file():
            self.send_response(HTTPStatus.NOT_FOUND)
            self.end_headers()
            return
        size = (ROOT_DIR / clean).stat().st_size
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(size))
        self.end_headers()

    def _send_json(self, data: Any, status: int = 200, extra_headers: list[tuple[str, str]] | None = None) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self._send_cors_headers()
        if extra_headers:
            for k, v in extra_headers:
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return {}
        if length > 2_000_000:
            raise BadRequestError("Request body too large.", "PAYLOAD_TOO_LARGE")
        raw = self.rfile.read(length)

        def reject_non_finite(const: str) -> Any:
            raise BadRequestError(f"Non-finite numeric constant '{const}' is not allowed in JSON.", "INVALID_JSON")

        try:
            parsed = json.loads(raw.decode("utf-8"), parse_constant=reject_non_finite)
        except ApiError:
            raise
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BadRequestError("Malformed JSON request body.", "INVALID_JSON") from exc
        if not isinstance(parsed, dict):
            raise BadRequestError("JSON payload must be an object.", "INVALID_JSON")
        return parsed

    def _send_not_found_page(self, requested_path: str) -> None:
        html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Page not found | AarogyaMarg</title>
<style>
  body{{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:24px;background:#F4F7FB;color:#102338;font-family:'Inter',-apple-system,Segoe UI,sans-serif}}
  .box{{max-width:460px;background:#FFFFFF;border:1px solid #DCE5F0;border-radius:12px;padding:28px;box-shadow:0 4px 16px rgba(16,35,56,.06)}}
  .code{{font-family:monospace;font-size:12px;color:#0F4C81;font-weight:700;margin-bottom:8px}}
  h1{{font-size:22px;margin:0 0 10px}}
  p{{font-size:14px;color:#5A6E82;line-height:1.6;margin:0 0 20px}}
  .links{{display:flex;gap:10px;flex-wrap:wrap}}
  a{{padding:10px 16px;border-radius:8px;font-size:13px;font-weight:700;text-decoration:none}}
  .primary{{background:#0F4C81;color:#FFFFFF}}
  .secondary{{background:#F4F7FB;color:#102338;border:1px solid #DCE5F0}}
</style>
</head>
<body>
  <div class="box">
    <div class="code">404 / PAGE NOT FOUND</div>
    <h1>This route isn't available.</h1>
    <p>No page exists at <code>{urllib.parse.quote(requested_path)}</code>. Return to the landing page or sign in to open the dispatch platform.</p>
    <div class="links">
      <a class="primary" href="/login">Sign in to AarogyaMarg</a>
      <a class="secondary" href="/">Back to Home</a>
    </div>
  </div>
</body>
</html>""".encode("utf-8")
        self.send_response(HTTPStatus.NOT_FOUND)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.end_headers()
        self.wfile.write(html)

    def _serve_static(self, rel_path: str) -> None:
        if rel_path in ("", "/"):
            rel_path = "/index.html"
        clean = urllib.parse.unquote(rel_path.lstrip("/"))
        # Strictly allow only documented client HTML/icon files; block .db, .py, .bak, dotfiles, .md
        if "/" in clean or "\\" in clean or clean not in ALLOWED_STATIC_FILES:
            self._send_not_found_page(rel_path)
            return
        target = (ROOT_DIR / clean).resolve()
        if not target.is_relative_to(ROOT_DIR) or not target.is_file():
            self._send_not_found_page(rel_path)
            return
        mime, _ = mimetypes.guess_type(str(target))
        data = target.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def _handle_sse(self, session: dict[str, Any]) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self._send_cors_headers()
        self.end_headers()

        role = session["role"]
        hosp_id = session.get("hospitalId")
        sub = STORE.subscribe(role=role, hospital_id=hosp_id)
        try:
            initial = json.dumps(STORE.get_state(role=role, hospital_id=hosp_id))
            self.wfile.write(f"event: state\ndata: {initial}\n\n".encode("utf-8"))
            self.wfile.flush()
            while True:
                try:
                    msg = sub["q"].get(timeout=15)
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            STORE.unsubscribe(sub)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            if path in ("/health", "/api/health"):
                self._send_json(
                    {
                        "ok": True,
                        "service": "AarogyaMarg",
                        "schemaVersion": SCHEMA_VERSION,
                        "dbEngine": STORE.db_engine,
                        "time": utc_now_iso(),
                    }
                )
                return
            if path == "/config.js":
                cfg_raw = (
                    "window.__AAROGYAMARG_CONFIG__ = "
                    + json.dumps({"apiBase": "", "osrmBase": OSRM_BASE_URL, "allowDemoLogin": ALLOW_DEMO_LOGIN})
                    + ";\n"
                ).encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/javascript; charset=utf-8")
                self.send_header("Content-Length", str(len(cfg_raw)))
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                self.wfile.write(cfg_raw)
                return
            if path == "/api/session":
                session = self._authenticate()
                self._send_json({"authenticated": True, "user": session})
                return
            if path == "/api/users":
                session = self._authenticate()
                self._send_json({"users": STORE.list_user_accounts(session["role"])})
                return
            if path == "/api/state":
                session = self._authenticate()
                self._send_json(STORE.get_state(role=session["role"], hospital_id=session.get("hospitalId")))
                return
            if path == "/api/audit":
                session = self._authenticate()
                if session["role"] not in {"sysadmin", "dispatcher"}:
                    raise ForbiddenError("Audit log access requires Dispatcher or System Administrator role.", "AUDIT_FORBIDDEN")
                self._send_json({"audit": STORE.get_audit_logs()})
                return
            if path == "/api/stream":
                session = self._authenticate()
                self._handle_sse(session)
                return
        except ApiError as exc:
            self._send_json({"error": exc.message, "code": exc.code, "details": exc.details}, status=exc.status)
            return

        if path == "/login":
            self._serve_static("/login.html")
            return
        route_views = {
            "/dashboard": "dashboard",
            "/emergencies": "emergency",
            "/matching": "emergency",
            "/tracking": "dashboard",
            "/hospitals": "hospital",
            "/pre-alerts": "hospital",
            "/analytics": "admin",
        }
        if path in route_views:
            q = parsed.query
            sep = "&" if q else ""
            target = f"/arogyamarg.html?view={route_views[path]}{sep}{q}"
            self.send_response(HTTPStatus.FOUND)
            self.send_header("Location", target)
            self.end_headers()
            return
        self._serve_static(path)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
            if path == "/api/login":
                client_ip = self._client_ip()
                email_in = str(body.get("email") or "").strip().lower()
                password_in = str(body.get("password") or "")
                role_in = str(body.get("role") or "").strip().lower()
                rate_key = f"{client_ip}:{email_in or role_in or 'anon'}"
                LOGIN_RATE_LIMITER.check(rate_key)

                # Path A: Unique per-user email + password account authentication
                if "email" in body or "password" in body:
                    if not email_in or not password_in:
                        LOGIN_RATE_LIMITER.record_failure(rate_key)
                        raise BadRequestError("Email and password are required.", "MISSING_CREDENTIALS")
                    try:
                        user_rec = STORE.authenticate_user_credentials(email_in, password_in)
                    except ApiError as auth_err:
                        if auth_err.status == 401:
                            LOGIN_RATE_LIMITER.record_failure(rate_key)
                        raise
                    LOGIN_RATE_LIMITER.reset(rate_key)
                    acct_meta = DEMO_ACCOUNTS[user_rec["role"]]
                    token = STORE.issue_session_token(
                        user_rec["role"],
                        user_rec["name"],
                        user_rec["email"],
                        user_rec.get("hospitalId"),
                        is_demo=False,
                        user_id=user_rec["id"],
                    )
                    cookie_val = self._session_cookie_header(token, SESSION_TTL_SEC)
                    user_obj = {
                        "id": user_rec["id"],
                        "role": user_rec["role"],
                        "label": acct_meta["label"],
                        "name": user_rec["name"],
                        "email": user_rec["email"],
                        "hospitalId": user_rec.get("hospitalId"),
                        "defaultView": acct_meta["defaultView"],
                        "isDemo": False,
                    }
                    self._send_json(
                        {"ok": True, "token": token, "user": user_obj},
                        extra_headers=[("Set-Cookie", cookie_val)],
                    )
                    return

                # Path B: Controlled hackathon/staging demo role login
                if not ALLOW_DEMO_LOGIN:
                    raise ForbiddenError(
                        "Demo role login is disabled in this environment. Sign in with user email and password.",
                        "DEMO_LOGIN_DISABLED",
                    )
                if role_in not in DEMO_ACCOUNTS:
                    LOGIN_RATE_LIMITER.record_failure(rate_key)
                    raise BadRequestError("Unsupported demo role.", "INVALID_ROLE")
                acct = DEMO_ACCOUNTS[role_in]
                pin = str(body.get("pass") or body.get("demoPin") or "")
                if not pin or not hmac.compare_digest(pin, str(DEMO_ACCESS_PIN)):
                    LOGIN_RATE_LIMITER.record_failure(rate_key)
                    raise ApiError("Invalid demo pin.", status=401, code="INVALID_CREDENTIALS")
                hosp_id: int | None = None
                if role_in == "hospital":
                    hosp_id = parse_strict_int(body.get("hospitalId") or 2, "hospitalId")
                    if not any(h["id"] == hosp_id for h in STORE.state.get("hospitals", [])):
                        raise NotFoundError(f"Assigned Hospital #{hosp_id} not found.", "HOSPITAL_NOT_FOUND")
                LOGIN_RATE_LIMITER.reset(rate_key)
                token = STORE.issue_session_token(role_in, acct["name"], acct["email"], hosp_id, is_demo=True)
                cookie_val = self._session_cookie_header(token, SESSION_TTL_SEC)
                user_obj = {
                    "role": role_in,
                    "label": acct["label"],
                    "name": acct["name"],
                    "email": acct["email"],
                    "hospitalId": hosp_id,
                    "defaultView": acct["defaultView"],
                    "isDemo": True,
                }
                self._send_json(
                    {"ok": True, "token": token, "user": user_obj},
                    extra_headers=[("Set-Cookie", cookie_val)],
                )
                return

            if path == "/api/logout":
                tok = self._extract_token()
                STORE.revoke_session_token(tok)
                expired_cookie = self._session_cookie_header("", 0)
                self._send_json(
                    {"ok": True},
                    extra_headers=[("Set-Cookie", expired_cookie)],
                )
                return

            # Public read-only matching preview for the public landing page
            if path == "/api/match":
                self._send_json(STORE.run_match(body))
                return

            # All operational endpoints below require a verified session
            session = self._authenticate()
            role = session["role"]
            actor = f"{session['name']} ({role})"
            hosp_scope = session.get("hospitalId")

            if path == "/api/users":
                created = STORE.upsert_user_account(body, role=role, actor=actor)
                self._send_json({"ok": True, "user": created}, status=201)
                return
            if path == "/api/emergencies":
                self._send_json(STORE.create_emergency(body, role=role, actor=actor), status=201)
                return
            if path.startswith("/api/emergencies/") and path.endswith("/intervention"):
                er_id = int(path.split("/")[3])
                self._send_json(STORE.record_intervention(er_id, body, role=role, actor=actor))
                return
            if path == "/api/assignments":
                self._send_json(STORE.confirm_assignment(body, role=role, actor=actor), status=201)
                return
            if path.startswith("/api/assignments/") and path.endswith("/arrive"):
                asg_id = int(path.split("/")[3])
                self._send_json(STORE.arrive_assignment(asg_id, actor=actor))
                return
            if path.startswith("/api/assignments/") and path.endswith("/cancel"):
                asg_id = int(path.split("/")[3])
                if role not in {"dispatcher", "sysadmin"}:
                    raise ForbiddenError("Only Dispatcher or System Administrator can cancel active assignments.", "CANCEL_FORBIDDEN")
                reason = str(body.get("reason") or "Cancelled by dispatcher")
                self._send_json(STORE.cancel_assignment(asg_id, reason=reason, actor=actor))
                return
            if path.startswith("/api/assignments/") and path.endswith("/complete"):
                asg_id = int(path.split("/")[3])
                if role not in {"hospital", "sysadmin", "dispatcher"}:
                    raise ForbiddenError("Unauthorized role cannot complete/discharge assignment.", "COMPLETE_FORBIDDEN")
                self._send_json(STORE.complete_or_discharge_assignment(asg_id, actor=actor))
                return
            if path.startswith("/api/ambulances/") and path.endswith("/status"):
                if role not in {"dispatcher", "ambulance", "sysadmin"}:
                    raise ForbiddenError("Hospital Administrator cannot change ambulance unit status.", "AMBULANCE_FORBIDDEN")
                code = path.split("/")[3]
                self._send_json(STORE.update_ambulance_status(code, body, actor=actor))
                return
            if path == "/api/weights":
                self._send_json(STORE.update_weights(body, role=role, actor=actor))
                return
            if path == "/api/config":
                self._send_json(STORE.update_config(body, role=role, actor=actor))
                return
            if path == "/api/conditions":
                if role not in {"dispatcher", "ambulance", "sysadmin"}:
                    raise ForbiddenError("Hospital Administrator cannot alter citywide road simulation.", "CONDITIONS_FORBIDDEN")
                self._send_json(STORE.update_conditions(body, actor=actor))
                return
            if path == "/api/reset":
                if role not in {"dispatcher", "sysadmin"}:
                    raise ForbiddenError("Only Emergency Dispatcher or System Administrator can reset simulation state.", "RESET_FORBIDDEN")
                self._send_json(STORE.reset(actor=actor))
                return
            if path.startswith("/api/prealerts/") and path.endswith("/accept"):
                pa_id = int(path.split("/")[3])
                ttl_sec = body.get("ttlSec")
                self._send_json(STORE.accept_prealert(pa_id, ttl_sec=ttl_sec, role=role, actor=actor, session_hospital_id=hosp_scope))
                return
            if path.startswith("/api/prealerts/") and path.endswith("/divert"):
                pa_id = int(path.split("/")[3])
                reason = str(body.get("reason") or "Rejected / Capacity full")
                self._send_json(STORE.divert_prealert(pa_id, reason, role=role, actor=actor, session_hospital_id=hosp_scope))
                return
            self._send_json({"error": "Endpoint not found", "code": "NOT_FOUND"}, status=404)
        except ApiError as exc:
            self._send_json({"error": exc.message, "code": exc.code, "details": exc.details}, status=exc.status)
        except ValueError as exc:
            self._send_json({"error": str(exc), "code": "BAD_REQUEST"}, status=400)
        except Exception as exc:
            self._send_json({"error": str(exc), "code": "INTERNAL_ERROR"}, status=500)

    def do_PATCH(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            session = self._authenticate()
            body = self._read_json()
            if path.startswith("/api/hospitals/"):
                hosp_id = int(path.split("/")[3])
                self._send_json(
                    STORE.update_hospital(
                        hosp_id,
                        body,
                        role=session["role"],
                        actor=f"{session['name']} ({session['role']})",
                        session_hospital_id=session.get("hospitalId"),
                    )
                )
                return
            self._send_json({"error": "Endpoint not found", "code": "NOT_FOUND"}, status=404)
        except ApiError as exc:
            self._send_json({"error": exc.message, "code": exc.code, "details": exc.details}, status=exc.status)
        except ValueError as exc:
            self._send_json({"error": str(exc), "code": "BAD_REQUEST"}, status=400)
        except Exception as exc:
            self._send_json({"error": str(exc), "code": "INTERNAL_ERROR"}, status=500)


def main() -> None:
    stop_event = threading.Event()

    def sim_loop() -> None:
        while not stop_event.is_set():
            time.sleep(1.0)
            try:
                STORE.tick_simulation()
            except Exception as exc:
                sys.stderr.write(f"[AarogyaMarg sim error] {exc}\n")

    sim_thread = threading.Thread(target=sim_loop, daemon=True)
    sim_thread.start()

    server = ThreadingHTTPServer((HOST, PORT), ArogyaHandler)

    def shutdown_handler(signum: int, frame: Any) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    print(f"AarogyaMarg server running at http://{HOST}:{PORT}/ (env={ENV}, db={STORE.db_engine})")
    try:
        server.serve_forever()
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
