#!/usr/bin/env python3
"""ArogyaMarg — Golden-Hour Ambulance Routing & Hospital Pre-Alert Server.

Zero-dependency Python 3 standard-library server providing:
- Static file serving for index.html and arogyamarg.html
- SQLite-backed state persistence (arogyamarg_state.db)
- Two-stage clinical hospital matching engine (Stage 1 eligibility + Stage 2 weighted scoring)
- Real-time ambulance route progression & ETA simulation
- Server-Sent Events (SSE) stream for live multi-tab synchronization
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import math
import mimetypes
import os
import queue
import signal
import sqlite3
import sys
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent
DB_PATH = ROOT_DIR / "arogyamarg_state.db"
PORT = int(os.environ.get("PORT", "8080"))

FLOOD_PRONE_AREAS = {"Kurla", "Sion", "Dadar", "Andheri", "Ghatkopar"}

INITIAL_HOSPITALS: list[dict[str, Any]] = [
    {
        "id": 1,
        "name": "Andheri Metro Trauma Centre",
        "area": "Andheri",
        "lat": 19.1136,
        "lng": 72.8697,
        "type": "Trauma Centre",
        "icuTotal": 12,
        "icuFree": 3,
        "ventTotal": 8,
        "ventFree": 0,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": True,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 18,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": False,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 2,
        "name": "Bandra Lifeline Hospital",
        "area": "Bandra",
        "lat": 19.0596,
        "lng": 72.8295,
        "type": "Multi-specialty",
        "icuTotal": 10,
        "icuFree": 2,
        "ventTotal": 6,
        "ventFree": 4,
        "erLoad": "High",
        "staleMin": 0,
        "cathLab": True,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 12,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": True,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 3,
        "name": "Juhu Heart Institute",
        "area": "Juhu",
        "lat": 19.1075,
        "lng": 72.8263,
        "type": "Cardiac Specialty",
        "icuTotal": 8,
        "icuFree": 1,
        "ventTotal": 4,
        "ventFree": 2,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": True,
        "ctScan": True,
        "burnUnit": False,
        "nicu": False,
        "blood": 8,
        "specialists": {
            "trauma_surgeon": False,
            "cardiologist": True,
            "neurologist": False,
            "obstetrician": False,
            "pediatrician": False,
            "burn_specialist": False,
        },
    },
    {
        "id": 4,
        "name": "Goregaon Multispeciality",
        "area": "Goregaon",
        "lat": 19.1663,
        "lng": 72.8526,
        "type": "Multi-specialty",
        "icuTotal": 10,
        "icuFree": 0,
        "ventTotal": 5,
        "ventFree": 3,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 10,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": False,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 5,
        "name": "Borivali Care Hospital",
        "area": "Borivali",
        "lat": 19.2307,
        "lng": 72.8567,
        "type": "General",
        "icuTotal": 6,
        "icuFree": 4,
        "ventTotal": 3,
        "ventFree": 2,
        "erLoad": "Low",
        "staleMin": 95,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": False,
        "blood": 6,
        "specialists": {
            "trauma_surgeon": False,
            "cardiologist": False,
            "neurologist": False,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 6,
        "name": "Dadar Medical Centre",
        "area": "Dadar",
        "lat": 19.0178,
        "lng": 72.8478,
        "type": "Multi-specialty",
        "icuTotal": 8,
        "icuFree": 2,
        "ventTotal": 4,
        "ventFree": 1,
        "erLoad": "High",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 9,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": True,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 7,
        "name": "Parel Neuro & Stroke Institute",
        "area": "Parel",
        "lat": 18.9986,
        "lng": 72.8267,
        "type": "Neuro Specialty",
        "icuTotal": 10,
        "icuFree": 3,
        "ventTotal": 5,
        "ventFree": 2,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 14,
        "specialists": {
            "trauma_surgeon": False,
            "cardiologist": False,
            "neurologist": True,
            "obstetrician": False,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 8,
        "name": "Sion Trauma & Burns Unit",
        "area": "Sion",
        "lat": 19.0400,
        "lng": 72.8630,
        "type": "Trauma/Burns",
        "icuTotal": 8,
        "icuFree": 4,
        "ventTotal": 6,
        "ventFree": 3,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": True,
        "nicu": False,
        "blood": 7,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": False,
            "neurologist": False,
            "obstetrician": False,
            "pediatrician": False,
            "burn_specialist": True,
        },
    },
    {
        "id": 9,
        "name": "Ghatkopar Emergency Hospital",
        "area": "Ghatkopar",
        "lat": 19.0868,
        "lng": 72.9081,
        "type": "General",
        "icuTotal": 6,
        "icuFree": 2,
        "ventTotal": 2,
        "ventFree": 0,
        "erLoad": "Low",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": False,
        "blood": 5,
        "specialists": {
            "trauma_surgeon": False,
            "cardiologist": False,
            "neurologist": False,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 10,
        "name": "Powai Advanced Care",
        "area": "Powai",
        "lat": 19.1176,
        "lng": 72.9060,
        "type": "Multi-specialty",
        "icuTotal": 12,
        "icuFree": 5,
        "ventTotal": 8,
        "ventFree": 4,
        "erLoad": "Low",
        "staleMin": 0,
        "cathLab": True,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 15,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": True,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 11,
        "name": "Mulund Critical Care Centre",
        "area": "Mulund",
        "lat": 19.1730,
        "lng": 72.9560,
        "type": "Cardiac Specialty",
        "icuTotal": 10,
        "icuFree": 3,
        "ventTotal": 6,
        "ventFree": 4,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": True,
        "ctScan": True,
        "burnUnit": False,
        "nicu": True,
        "blood": 11,
        "specialists": {
            "trauma_surgeon": False,
            "cardiologist": True,
            "neurologist": True,
            "obstetrician": False,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
    {
        "id": 12,
        "name": "Colaba South Mumbai Trauma",
        "area": "Colaba",
        "lat": 18.9069,
        "lng": 72.8096,
        "type": "Trauma Centre",
        "icuTotal": 8,
        "icuFree": 2,
        "ventTotal": 4,
        "ventFree": 1,
        "erLoad": "Medium",
        "staleMin": 0,
        "cathLab": False,
        "ctScan": True,
        "burnUnit": False,
        "nicu": False,
        "blood": 13,
        "specialists": {
            "trauma_surgeon": True,
            "cardiologist": True,
            "neurologist": False,
            "obstetrician": True,
            "pediatrician": True,
            "burn_specialist": False,
        },
    },
]

INITIAL_AMBULANCES: list[dict[str, Any]] = [
    {
        "code": "AMB-01",
        "baseArea": "Andheri",
        "lat": 19.1136,
        "lng": 72.8697,
        "baseLat": 19.1136,
        "baseLng": 72.8697,
        "status": "Available",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
    {
        "code": "AMB-02",
        "baseArea": "Bandra",
        "lat": 19.0596,
        "lng": 72.8295,
        "baseLat": 19.0596,
        "baseLng": 72.8295,
        "status": "Available",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
    {
        "code": "AMB-03",
        "baseArea": "Kurla",
        "lat": 19.0726,
        "lng": 72.8845,
        "baseLat": 19.0726,
        "baseLng": 72.8845,
        "status": "Available",
        "assignmentId": None,
        "route": [],
        "progress": 0.0,
        "etaSec": 0,
        "totalSec": 0,
    },
]


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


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


def traffic_multiplier() -> float:
    h = dt.datetime.now().hour
    if 8 <= h <= 11 or 17 <= h <= 21:
        return 1.5
    if 0 <= h <= 5:
        return 0.8
    return 1.0


def estimate_eta_min(distance_km: float) -> int:
    base = (distance_km / 22.0) * 60.0
    return max(1, round(base * traffic_multiplier()))


def is_stale(hospital: dict[str, Any]) -> bool:
    return (hospital.get("staleMin") or 0) > 30


def resource_available(h: dict[str, Any], res: str) -> tuple[bool, str | None]:
    specs = h.get("specialists", {})
    checks = {
        "icu_bed": (h.get("icuFree", 0) > 0, "No free ICU bed"),
        "ventilator": (h.get("ventFree", 0) > 0, "No free ventilator"),
        "trauma_team": (bool(specs.get("trauma_surgeon")), "No trauma surgeon on duty"),
        "cath_lab": (bool(h.get("cathLab")), "Cath lab unavailable"),
        "ct_scan": (bool(h.get("ctScan")), "CT scan unavailable"),
        "blood_bank": (h.get("blood", 0) > 0, "No blood units available"),
        "neurologist": (bool(specs.get("neurologist")), "No neurologist on duty"),
        "burn_unit": (bool(h.get("burnUnit")), "Burn unit unavailable"),
        "nicu": (bool(h.get("nicu")), "NICU unavailable"),
        "cardiologist": (bool(specs.get("cardiologist")), "No cardiologist on duty"),
        "obstetrician": (bool(specs.get("obstetrician")), "No obstetrician on duty"),
        "pediatrician": (bool(specs.get("pediatrician")), "No pediatrician on duty"),
    }
    if res not in checks:
        return False, "Unknown resource"
    ok, reason = checks[res]
    return ok, None if ok else reason


def build_realistic_route(
    origin_lat: float, origin_lng: float, dest_lat: float, dest_lng: float
) -> list[list[float]]:
    """Build a multi-waypoint urban road-like curve between origin and destination."""
    steps = 18
    dlat = dest_lat - origin_lat
    dlng = dest_lng - origin_lng
    # Perpendicular gentle offset simulating arterial corridor bends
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


def match_hospitals(
    hospitals: list[dict[str, Any]],
    weights: dict[str, float],
    origin_lat: float,
    origin_lng: float,
    required_resources: list[str],
    flood_mode: bool = False,
    excluded_ids: set[int] | None = None,
) -> dict[str, Any]:
    excluded_ids = excluded_ids or set()
    evaluated: list[dict[str, Any]] = []
    er_inv_map = {"Low": 1.0, "Medium": 0.6, "High": 0.3}

    for h in hospitals:
        if h["id"] in excluded_ids:
            continue
        dist_km = road_distance_km(origin_lat, origin_lng, h["lat"], h["lng"])
        eta_min = estimate_eta_min(dist_km)
        flood_applied = False
        if flood_mode and h["area"] in FLOOD_PRONE_AREAS:
            eta_min = round(eta_min * 1.4)
            flood_applied = True

        reasons: list[str] = []
        for r in required_resources:
            ok, reason = resource_available(h, r)
            if not ok and reason:
                reasons.append(reason)

        eligible = len(reasons) == 0
        stale = is_stale(h)
        verified = not stale
        warnings: list[str] = []
        if stale:
            warnings.append(f"Data stale ({h['staleMin']} min old) — unverified")

        icu_ratio = min(h["icuFree"] / h["icuTotal"], 1.0) if h["icuTotal"] > 0 else 0.0
        vent_ratio = min(h["ventFree"] / h["ventTotal"], 1.0) if h["ventTotal"] > 0 else 0.0

        spec_reqs = [
            r
            for r in required_resources
            if r in {"trauma_team", "neurologist", "cardiologist", "obstetrician", "pediatrician"}
        ]
        specs = h.get("specialists", {})
        if spec_reqs:
            sat = 0
            for r in spec_reqs:
                if (
                    (r == "trauma_team" and specs.get("trauma_surgeon"))
                    or (r == "neurologist" and specs.get("neurologist"))
                    or (r == "cardiologist" and specs.get("cardiologist"))
                    or (r == "obstetrician" and specs.get("obstetrician"))
                    or (r == "pediatrician" and specs.get("pediatrician"))
                ):
                    sat += 1
            spec_ratio = sat / len(spec_reqs)
        else:
            total_specs = sum(1 for v in specs.values() if v)
            spec_ratio = min(total_specs / 6.0, 1.0)

        er_inv = er_inv_map.get(h.get("erLoad", "Medium"), 0.6)
        freshness = 0.4 if stale else 1.0

        readiness = max(
            0.0,
            min(
                0.40 * icu_ratio
                + 0.25 * vent_ratio
                + 0.20 * spec_ratio
                + 0.10 * er_inv
                + 0.05 * freshness,
                1.0,
            ),
        )
        travel = max(0.0, 1.0 - eta_min / 60.0)
        distance = max(0.0, 1.0 - dist_km / 40.0)

        score = max(
            0.0,
            min(
                weights["readiness"] * readiness
                + weights["travel"] * travel
                + weights["distance"] * distance,
                1.0,
            ),
        )

        evaluated.append(
            {
                "hospital": copy.deepcopy(h),
                "distKm": round(dist_km, 1),
                "etaMin": eta_min,
                "eligible": eligible,
                "verified": verified,
                "stale": stale,
                "partial": False,
                "rejectionReasons": reasons,
                "warnings": warnings,
                "R": round(readiness, 4),
                "T": round(travel, 4),
                "D": round(distance, 4),
                "score": round(score, 4),
                "floodApplied": flood_applied,
                "origin": {"lat": origin_lat, "lng": origin_lng},
            }
        )

    evaluated.sort(
        key=lambda item: (
            not item["eligible"],
            not item["verified"],
            -item["score"],
        )
    )

    eligible_full = [e for e in evaluated if e["eligible"] and e["verified"]]
    eligible_any = [e for e in evaluated if e["eligible"]]

    if eligible_full:
        return {
            "recs": evaluated,
            "bestId": eligible_full[0]["hospital"]["id"],
            "noEligible": False,
            "message": "Eligible verified hospitals found.",
        }
    if eligible_any:
        for e in eligible_any:
            e["partial"] = True
        return {
            "recs": evaluated,
            "bestId": eligible_any[0]["hospital"]["id"],
            "noEligible": False,
            "message": "Only unverified hospitals eligible — confirm manually.",
        }

    partial_best = sorted(
        evaluated, key=lambda item: (len(item["rejectionReasons"]), -item["R"])
    )
    for e in evaluated:
        e["partial"] = True
    return {
        "recs": evaluated,
        "bestId": partial_best[0]["hospital"]["id"] if partial_best else None,
        "noEligible": True,
        "message": "No facility meets all requirements. Stabilize on scene and consider transfer.",
    }


class AppStateStore:
    """Thread-safe SQLite-backed application state and SSE broadcaster."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.lock = threading.RLock()
        self.subscribers: list[queue.Queue[str]] = []
        self.state: dict[str, Any] = {}
        self._init_db()
        self._load_or_seed()

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS app_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    payload TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def _default_state(self) -> dict[str, Any]:
        return {
            "hospitals": copy.deepcopy(INITIAL_HOSPITALS),
            "ambulances": copy.deepcopy(INITIAL_AMBULANCES),
            "weights": {"readiness": 0.6, "travel": 0.3, "distance": 0.1},
            "emergencies": [],
            "assignments": [],
            "prealerts": [],
            "events": [
                {
                    "id": 1,
                    "time": utc_now_iso(),
                    "type": "system",
                    "message": "ArogyaMarg command server initialized with 12 Mumbai hospitals.",
                }
            ],
            "alertsSent": 0,
            "simSpeedMultiplier": 4,
        }

    def _load_or_seed(self) -> None:
        with self.lock:
            with sqlite3.connect(self.db_path) as conn:
                row = conn.execute(
                    "SELECT payload FROM app_state WHERE id = 1"
                ).fetchone()
            if row:
                try:
                    self.state = json.loads(row[0])
                    return
                except json.JSONDecodeError:
                    pass
            self.state = self._default_state()
            self._persist_locked()

    def _persist_locked(self) -> None:
        payload = json.dumps(self.state)
        now = utc_now_iso()
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO app_state (id, payload, updated_at)
                VALUES (1, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    payload = excluded.payload,
                    updated_at = excluded.updated_at
                """,
                (payload, now),
            )
            conn.commit()

    def _add_event_locked(self, ev_type: str, message: str) -> None:
        events = self.state.setdefault("events", [])
        next_id = (events[-1]["id"] + 1) if events else 1
        events.append(
            {
                "id": next_id,
                "time": utc_now_iso(),
                "type": ev_type,
                "message": message,
            }
        )
        if len(events) > 80:
            self.state["events"] = events[-80:]

    def broadcast_locked(self, event_name: str = "state") -> None:
        snapshot = json.dumps(self.snapshot_locked())
        msg = f"event: {event_name}\ndata: {snapshot}\n\n"
        dead: list[queue.Queue[str]] = []
        for q in self.subscribers:
            try:
                q.put_nowait(msg)
            except queue.Full:
                dead.append(q)
        for q in dead:
            if q in self.subscribers:
                self.subscribers.remove(q)

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self.lock:
            self.subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self.lock:
            if q in self.subscribers:
                self.subscribers.remove(q)

    def snapshot_locked(self) -> dict[str, Any]:
        return copy.deepcopy(self.state)

    def get_state(self) -> dict[str, Any]:
        with self.lock:
            return self.snapshot_locked()

    def reset(self) -> dict[str, Any]:
        with self.lock:
            self.state = self._default_state()
            self._persist_locked()
            self.broadcast_locked()
            return self.snapshot_locked()

    def run_match(self, body: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            return match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                float(body["lat"]),
                float(body["lng"]),
                list(body.get("resources", [])),
                bool(body.get("floodMode", False)),
                set(body.get("excludedIds", [])),
            )

    def create_emergency(self, body: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            emergencies = self.state["emergencies"]
            er_id = (emergencies[-1]["id"] + 1) if emergencies else 1
            public_id = f"E-{1041 + er_id}"
            lat = float(body["lat"])
            lng = float(body["lng"])
            resources = list(body.get("resources", []))
            flood_mode = bool(body.get("floodMode", False))

            matching = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                lat,
                lng,
                resources,
                flood_mode,
            )

            er = {
                "id": er_id,
                "publicId": public_id,
                "ambulance": body.get("ambulance", "AMB-01"),
                "summary": body.get("summary", f"Patient P-{1041 + er_id}"),
                "area": body.get("area", "Mumbai"),
                "lat": lat,
                "lng": lng,
                "type": body.get("type", "Major Trauma"),
                "severity": body.get("severity", "Critical"),
                "resources": resources,
                "floodMode": flood_mode,
                "status": "Requested",
                "createdAt": utc_now_iso(),
                "matchingResult": matching,
            }
            emergencies.append(er)
            self._add_event_locked(
                "emergency",
                f"Emergency {public_id} ({er['type']}, {er['severity']}) created in {er['area']}.",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"emergency": copy.deepcopy(er), "state": self.snapshot_locked()}

    def _assign_ambulance_locked(
        self,
        amb_code: str,
        assignment_id: int,
        origin_lat: float,
        origin_lng: float,
        hospital: dict[str, Any],
        eta_min: int,
        route_pts: list[list[float]] | None = None,
    ) -> None:
        amb = next(
            (a for a in self.state["ambulances"] if a["code"] == amb_code), None
        )
        if not amb:
            return
        pts = (
            route_pts
            if route_pts and len(route_pts) >= 2
            else build_realistic_route(
                origin_lat, origin_lng, hospital["lat"], hospital["lng"]
            )
        )
        total_sec = max(20, int(eta_min * 60))
        amb["status"] = "En Route"
        amb["assignmentId"] = assignment_id
        amb["route"] = pts
        amb["progress"] = 0.0
        amb["totalSec"] = total_sec
        amb["etaSec"] = total_sec
        amb["lat"] = pts[0][0]
        amb["lng"] = pts[0][1]

    def confirm_assignment(self, body: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            er_id = int(body["emergencyId"])
            hosp_id = int(body["hospitalId"])
            er = next((e for e in self.state["emergencies"] if e["id"] == er_id), None)
            if not er:
                raise ValueError("Emergency not found")
            hosp = next((h for h in self.state["hospitals"] if h["id"] == hosp_id), None)
            if not hosp:
                raise ValueError("Hospital not found")

            # Mark any prior active assignment for this emergency as Diverted
            for old in self.state["assignments"]:
                if old["emergencyId"] == er_id and old["status"] in {
                    "Pre-alerted",
                    "Accepted",
                }:
                    old["status"] = "Diverted"
                    for pa in self.state["prealerts"]:
                        if pa["assignmentId"] == old["id"] and pa["status"] == "Pending":
                            pa["status"] = "Diverted"

            match_res = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                er["lat"],
                er["lng"],
                er["resources"],
                bool(er.get("floodMode", False)),
            )
            rec = next(
                (r for r in match_res["recs"] if r["hospital"]["id"] == hosp_id), None
            )
            if not rec:
                raise ValueError("Hospital recommendation not found")

            eta_min = int(body.get("etaMin") or rec["etaMin"])
            dist_km = float(body.get("distKm") or rec["distKm"])
            route_pts = body.get("route")

            asg_id = (
                (self.state["assignments"][-1]["id"] + 1)
                if self.state["assignments"]
                else 1
            )
            assignment = {
                "id": asg_id,
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
                "hospitalId": hosp["id"],
                "hospitalName": hosp["name"],
                "ambulance": er["ambulance"],
                "score": rec["score"],
                "etaMin": eta_min,
                "distKm": dist_km,
                "status": "Pre-alerted",
                "route": route_pts
                or build_realistic_route(
                    er["lat"], er["lng"], hosp["lat"], hosp["lng"]
                ),
                "createdAt": utc_now_iso(),
            }
            self.state["assignments"].append(assignment)
            er["status"] = "Pre-alerted"

            pa_id = (
                (self.state["prealerts"][-1]["id"] + 1)
                if self.state["prealerts"]
                else 1
            )
            prealert = {
                "id": pa_id,
                "assignmentId": asg_id,
                "hospitalId": hosp["id"],
                "emergencyPublicId": er["publicId"],
                "summary": er["summary"],
                "area": er["area"],
                "emergencyType": er["type"],
                "severity": er["severity"],
                "resources": list(er["resources"]),
                "etaMin": eta_min,
                "ambulance": er["ambulance"],
                "status": "Pending",
                "createdAt": utc_now_iso(),
            }
            self.state["prealerts"].append(prealert)
            self.state["alertsSent"] += 1

            self._assign_ambulance_locked(
                er["ambulance"],
                asg_id,
                er["lat"],
                er["lng"],
                hosp,
                eta_min,
                assignment["route"],
            )

            self._add_event_locked(
                "dispatch",
                f"{er['ambulance']} dispatched for {er['publicId']} -> {hosp['name']} (ETA {eta_min} min, score {rec['score']:.3f}).",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {
                "assignment": assignment,
                "prealert": prealert,
                "state": self.snapshot_locked(),
            }

    def accept_prealert(self, pa_id: int) -> dict[str, Any]:
        with self.lock:
            pa = next((p for p in self.state["prealerts"] if p["id"] == pa_id), None)
            if not pa:
                raise ValueError("Pre-alert not found")
            pa["status"] = "Accepted"
            pa["acceptedAt"] = utc_now_iso()
            asg = next(
                (a for a in self.state["assignments"] if a["id"] == pa["assignmentId"]),
                None,
            )
            if asg and asg["status"] == "Pre-alerted":
                asg["status"] = "Accepted"
            er = next(
                (e for e in self.state["emergencies"] if e["publicId"] == pa["emergencyPublicId"]),
                None,
            )
            if er:
                er["status"] = "Accepted"
            hosp = next(
                (h for h in self.state["hospitals"] if h["id"] == pa["hospitalId"]),
                None,
            )
            hosp_name = hosp["name"] if hosp else f"Hospital #{pa['hospitalId']}"
            self._add_event_locked(
                "accept",
                f"{hosp_name} accepted {pa['emergencyPublicId']} — ER team preparing.",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"prealert": pa, "state": self.snapshot_locked()}

    def divert_prealert(self, pa_id: int, reason: str = "Capacity / diversion") -> dict[str, Any]:
        with self.lock:
            pa = next((p for p in self.state["prealerts"] if p["id"] == pa_id), None)
            if not pa:
                raise ValueError("Pre-alert not found")
            er = next(
                (e for e in self.state["emergencies"] if e["publicId"] == pa["emergencyPublicId"]),
                None,
            )
            if not er:
                raise ValueError("Emergency not found")

            old_asg = next(
                (a for a in self.state["assignments"] if a["id"] == pa["assignmentId"]),
                None,
            )
            if old_asg:
                old_asg["status"] = "Diverted"
                old_asg["divertReason"] = reason

            pa["status"] = "Diverted"
            pa["divertReason"] = reason

            # Determine ambulance current coordinates if en route
            amb = next(
                (a for a in self.state["ambulances"] if a["code"] == er["ambulance"]),
                None,
            )
            origin_lat = amb["lat"] if amb and amb["status"] == "En Route" else er["lat"]
            origin_lng = amb["lng"] if amb and amb["status"] == "En Route" else er["lng"]

            # Exclude hospitals that already diverted this emergency
            diverted_hosp_ids = {
                a["hospitalId"]
                for a in self.state["assignments"]
                if a["emergencyId"] == er["id"] and a["status"] == "Diverted"
            }

            match_res = match_hospitals(
                self.state["hospitals"],
                self.state["weights"],
                origin_lat,
                origin_lng,
                er["resources"],
                bool(er.get("floodMode", False)),
                excluded_ids=diverted_hosp_ids,
            )

            best = next(
                (
                    r
                    for r in match_res["recs"]
                    if r["hospital"]["id"] == match_res["bestId"]
                ),
                None,
            )
            if not best or match_res["noEligible"]:
                er["status"] = "Escalated"
                self._add_event_locked(
                    "divert_failed",
                    f"{pa['emergencyPublicId']} diverted by hospital #{pa['hospitalId']} ({reason}) — no eligible alternative!",
                )
                self._persist_locked()
                self.broadcast_locked()
                return {
                    "diverted": True,
                    "reassigned": False,
                    "message": "No alternative eligible hospital available. Escalate to control.",
                    "state": self.snapshot_locked(),
                }

            hosp = best["hospital"]
            new_asg_id = (
                (self.state["assignments"][-1]["id"] + 1)
                if self.state["assignments"]
                else 1
            )
            route_pts = build_realistic_route(
                origin_lat, origin_lng, hosp["lat"], hosp["lng"]
            )
            new_asg = {
                "id": new_asg_id,
                "emergencyId": er["id"],
                "emergencyPublicId": er["publicId"],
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

            new_pa_id = (
                (self.state["prealerts"][-1]["id"] + 1)
                if self.state["prealerts"]
                else 1
            )
            new_pa = {
                "id": new_pa_id,
                "assignmentId": new_asg_id,
                "hospitalId": hosp["id"],
                "emergencyPublicId": er["publicId"],
                "summary": er["summary"],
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

            self._assign_ambulance_locked(
                er["ambulance"],
                new_asg_id,
                origin_lat,
                origin_lng,
                hosp,
                best["etaMin"],
                route_pts,
            )

            self._add_event_locked(
                "divert",
                f"{pa['emergencyPublicId']} diverted ({reason}) -> re-matched to {hosp['name']} (ETA {best['etaMin']} min).",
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

    def arrive_assignment(self, asg_id: int) -> dict[str, Any]:
        with self.lock:
            asg = next((a for a in self.state["assignments"] if a["id"] == asg_id), None)
            if not asg:
                raise ValueError("Assignment not found")
            asg["status"] = "Arrived"
            asg["arrivedAt"] = utc_now_iso()
            er = next(
                (e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]),
                None,
            )
            if er:
                er["status"] = "Arrived"
            for pa in self.state["prealerts"]:
                if pa["assignmentId"] == asg_id and pa["status"] in {"Pending", "Accepted"}:
                    pa["status"] = "Arrived"

            amb = next(
                (a for a in self.state["ambulances"] if a["assignmentId"] == asg_id),
                None,
            )
            if amb:
                amb["status"] = "Available"
                amb["assignmentId"] = None
                amb["progress"] = 1.0
                amb["etaSec"] = 0
                amb["route"] = []

            self._add_event_locked(
                "arrived",
                f"{asg['ambulance']} arrived at {asg['hospitalName']} for {asg['emergencyPublicId']}. Handover complete.",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"assignment": asg, "state": self.snapshot_locked()}

    def update_hospital(self, hosp_id: int, patch: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            h = next((x for x in self.state["hospitals"] if x["id"] == hosp_id), None)
            if not h:
                raise ValueError("Hospital not found")
            for field in ("icuFree", "ventFree", "blood"):
                if field in patch:
                    h[field] = max(0, int(patch[field]))
            if "erLoad" in patch and patch["erLoad"] in {"Low", "Medium", "High"}:
                h["erLoad"] = patch["erLoad"]
            if "staleMin" in patch:
                h["staleMin"] = max(0, int(patch["staleMin"]))
            else:
                h["staleMin"] = 0
            for flag in ("cathLab", "ctScan", "burnUnit", "nicu"):
                if flag in patch:
                    h[flag] = bool(patch[flag])
            if "specialists" in patch and isinstance(patch["specialists"], dict):
                for sk, sv in patch["specialists"].items():
                    if sk in h["specialists"]:
                        h["specialists"][sk] = bool(sv)

            self._add_event_locked(
                "hospital",
                f"{h['name']} updated readiness (ICU {h['icuFree']}/{h['icuTotal']}, Vent {h['ventFree']}/{h['ventTotal']}, ER {h['erLoad']}).",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"hospital": copy.deepcopy(h), "state": self.snapshot_locked()}

    def update_weights(self, body: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            r = float(body.get("readiness", 0.6))
            t = float(body.get("travel", 0.3))
            d = float(body.get("distance", 0.1))
            total = r + t + d
            if total <= 0:
                raise ValueError("Weights must sum > 0")
            self.state["weights"] = {
                "readiness": round(r / total, 3),
                "travel": round(t / total, 3),
                "distance": round(d / total, 3),
            }
            self._add_event_locked(
                "weights",
                f"Matching weights updated: R={self.state['weights']['readiness']:.0%}, T={self.state['weights']['travel']:.0%}, D={self.state['weights']['distance']:.0%}.",
            )
            self._persist_locked()
            self.broadcast_locked()
            return {"weights": self.state["weights"], "state": self.snapshot_locked()}

    def tick_simulation(self) -> None:
        """Advance en-route ambulances smoothly along their routes."""
        with self.lock:
            changed = False
            speed = int(self.state.get("simSpeedMultiplier", 4))
            for amb in self.state["ambulances"]:
                if amb["status"] == "En Route" and amb.get("route") and amb.get("totalSec", 0) > 0:
                    step_sec = max(1, speed)
                    amb["etaSec"] = max(0, int(amb["etaSec"]) - step_sec)
                    amb["progress"] = min(
                        1.0,
                        1.0 - (amb["etaSec"] / float(amb["totalSec"])),
                    )
                    lat, lng = interpolate_route(amb["route"], amb["progress"])
                    amb["lat"] = lat
                    amb["lng"] = lng
                    changed = True

                    if amb["etaSec"] <= 0 and amb["assignmentId"] is not None:
                        asg_id = amb["assignmentId"]
                        asg = next(
                            (a for a in self.state["assignments"] if a["id"] == asg_id),
                            None,
                        )
                        if asg and asg["status"] in {"Pre-alerted", "Accepted"}:
                            asg["status"] = "Arrived"
                            asg["arrivedAt"] = utc_now_iso()
                            er = next(
                                (e for e in self.state["emergencies"] if e["id"] == asg["emergencyId"]),
                                None,
                            )
                            if er:
                                er["status"] = "Arrived"
                            for pa in self.state["prealerts"]:
                                if pa["assignmentId"] == asg_id and pa["status"] in {"Pending", "Accepted"}:
                                    pa["status"] = "Arrived"
                            amb["status"] = "Available"
                            amb["assignmentId"] = None
                            self._add_event_locked(
                                "arrived",
                                f"{amb['code']} arrived at {asg['hospitalName']} for {asg['emergencyPublicId']}.",
                            )
            if changed:
                self._persist_locked()
                self.broadcast_locked()


STORE = AppStateStore(DB_PATH)


class ArogyaHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        # Compact structured logging
        sys.stderr.write(f"[ArogyaMarg] {self.address_string()} - {format % args}\n")

    def _send_json(self, data: Any, status: int = 200) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def _serve_static(self, rel_path: str) -> None:
        if rel_path in ("", "/"):
            rel_path = "/index.html"
        clean = urllib.parse.unquote(rel_path.lstrip("/"))
        target = (ROOT_DIR / clean).resolve()
        if not str(target).startswith(str(ROOT_DIR)) or not target.is_file():
            self._send_json({"error": "Not found"}, status=404)
            return
        mime, _ = mimetypes.guess_type(str(target))
        data = target.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def _handle_sse(self) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()

        q = STORE.subscribe()
        try:
            initial = json.dumps(STORE.get_state())
            self.wfile.write(f"event: state\ndata: {initial}\n\n".encode("utf-8"))
            self.wfile.flush()
            while True:
                try:
                    msg = q.get(timeout=15)
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            STORE.unsubscribe(q)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path == "/api/health":
            self._send_json({"ok": True, "service": "ArogyaMarg", "time": utc_now_iso()})
            return
        if path == "/api/state":
            self._send_json(STORE.get_state())
            return
        if path == "/api/stream":
            self._handle_sse()
            return
        self._serve_static(path)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
            if path == "/api/match":
                self._send_json(STORE.run_match(body))
                return
            if path == "/api/emergencies":
                self._send_json(STORE.create_emergency(body), status=201)
                return
            if path == "/api/assignments":
                self._send_json(STORE.confirm_assignment(body), status=201)
                return
            if path == "/api/weights":
                self._send_json(STORE.update_weights(body))
                return
            if path == "/api/reset":
                self._send_json(STORE.reset())
                return
            if path.startswith("/api/prealerts/") and path.endswith("/accept"):
                pa_id = int(path.split("/")[3])
                self._send_json(STORE.accept_prealert(pa_id))
                return
            if path.startswith("/api/prealerts/") and path.endswith("/divert"):
                pa_id = int(path.split("/")[3])
                reason = str(body.get("reason") or "Capacity / specialist unavailable")
                self._send_json(STORE.divert_prealert(pa_id, reason))
                return
            if path.startswith("/api/assignments/") and path.endswith("/arrive"):
                asg_id = int(path.split("/")[3])
                self._send_json(STORE.arrive_assignment(asg_id))
                return
            self._send_json({"error": "Endpoint not found"}, status=404)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, status=400)
        except Exception as exc:
            self._send_json({"error": str(exc)}, status=500)

    def do_PATCH(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
            if path.startswith("/api/hospitals/"):
                hosp_id = int(path.split("/")[3])
                self._send_json(STORE.update_hospital(hosp_id, body))
                return
            self._send_json({"error": "Endpoint not found"}, status=404)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, status=400)
        except Exception as exc:
            self._send_json({"error": str(exc)}, status=500)


def main() -> None:
    stop_event = threading.Event()

    def sim_loop() -> None:
        while not stop_event.is_set():
            time.sleep(1.0)
            try:
                STORE.tick_simulation()
            except Exception as exc:
                sys.stderr.write(f"[ArogyaMarg sim error] {exc}\n")

    sim_thread = threading.Thread(target=sim_loop, daemon=True)
    sim_thread.start()

    server = ThreadingHTTPServer(("127.0.0.1", PORT), ArogyaHandler)

    def shutdown_handler(signum: int, frame: Any) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    print(f"ArogyaMarg server running at http://127.0.0.1:{PORT}/")
    print(f"Landing page: http://127.0.0.1:{PORT}/index.html")
    print(f"Prototype UI: http://127.0.0.1:{PORT}/arogyamarg.html")
    try:
        server.serve_forever()
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
