#!/usr/bin/env python3
"""Repeatable 192-scenario benchmark (8 emergency types x 12 Mumbai areas x 2 flood modes).

Independently verifies clinical eligibility outside match_hospitals(), executes
moderate traffic with default 60/30/10 weights against a temporary isolated dataset,
and cross-checks Python vs JavaScript matching parity.
"""

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

import server as srv  # noqa: E402

EMERGENCY_TYPES = {
    "Cardiac arrest": ["icu_bed", "er_bed", "cardiologist", "ventilator"],
    "Heart attack": ["icu_bed", "er_bed", "cardiologist"],
    "Stroke": ["icu_bed", "er_bed", "neurosurgeon", "ventilator"],
    "Major trauma": ["icu_bed", "er_bed", "trauma_team", "ventilator", "blood_bank"],
    "Road accident": ["icu_bed", "er_bed", "trauma_team", "blood_bank"],
    "Obstetric emergency": ["er_bed", "icu_bed", "blood_bank"],
    "Respiratory emergency": ["icu_bed", "er_bed", "ventilator"],
    "Other": ["er_bed"],
}

AREAS = {
    "Andheri": (19.1136, 72.8697),
    "Bandra": (19.0596, 72.8295),
    "Dadar": (19.0178, 72.8478),
    "Lower Parel": (18.9986, 72.8267),
    "Sion": (19.0400, 72.8630),
    "Kurla": (19.0726, 72.8845),
    "Powai": (19.1176, 72.9060),
    "Juhu": (19.1075, 72.8263),
    "Ghatkopar": (19.0868, 72.9081),
    "Goregaon": (19.1663, 72.8526),
    "Borivali": (19.2307, 72.8567),
    "Mulund": (19.1730, 72.9560),
}


def independent_eligible(h: dict, reqs: list[str]) -> bool:
    """Independent oracle checking mandatory resource & freshness invariants."""
    if h.get("readinessStatus") in {"Unavailable", "Unverified"} or h.get("edStatus") == "Diverting":
        return False
    if srv.compute_stale_min(h) > 30:
        return False
    s = h.get("specialists", {})
    for r in reqs:
        if r == "icu_bed" and h["icuFree"] <= 0:
            return False
        if r == "er_bed" and h["erBedsFree"] <= 0:
            return False
        if r == "ventilator" and h["ventFree"] <= 0:
            return False
        if r == "blood_bank" and h["bloodUnits"] <= 0:
            return False
        if r == "cardiologist" and not s.get("cardiologist"):
            return False
        if r == "neurosurgeon" and not s.get("neurosurgeon"):
            return False
        if r == "trauma_team" and not s.get("trauma_team"):
            return False
    return True


def run_benchmark() -> dict:
    hospitals = srv.make_initial_hospitals()
    weights = {"readiness": 0.6, "travel": 0.3, "distance": 0.1}
    rc = {"trafficLevel": "moderate", "monsoonFlooding": False, "roadClosures": []}

    total = 0
    eligible_count = 0
    intervention_count = 0
    baseline_nearest_failures = 0
    flood_changes = 0
    incorrect_exclusions = 0
    invalid_assignments = 0

    baseline_winners: dict[tuple[str, str], int | None] = {}

    for flood in (False, True):
        for etype, reqs in EMERGENCY_TYPES.items():
            for area, (lat, lng) in AREAS.items():
                total += 1
                res = srv.match_hospitals(
                    copy.deepcopy(hospitals),
                    weights,
                    lat,
                    lng,
                    reqs,
                    rc,
                    flood_override=flood,
                )
                best_id = res["bestId"]
                if not res["noEligible"] and best_id is not None:
                    eligible_count += 1
                    chosen = next(h for h in hospitals if h["id"] == best_id)
                    if not independent_eligible(chosen, reqs):
                        invalid_assignments += 1
                else:
                    intervention_count += 1

                # Cross-check independent eligibility on every hospital
                for rec in res["recs"]:
                    oracle = independent_eligible(rec["hospital"], reqs)
                    if rec["confirmedEligible"] != oracle:
                        incorrect_exclusions += 1

                # Nearest-hospital eligibility check (baseline = non-flooding 96 runs)
                nearest = min(res["recs"], key=lambda r: r["distKm"])
                if not flood and not nearest["confirmedEligible"]:
                    baseline_nearest_failures += 1

                if not flood:
                    baseline_winners[(etype, area)] = best_id
                elif baseline_winners[(etype, area)] != best_id:
                    flood_changes += 1

    # Compare JS vs Python parity across a sample of 24 diverse runs (all types x 3 key areas x flood? actually sample or all 192!)
    html = (ROOT_DIR / "arogyamarg.html").read_text(encoding="utf-8")
    app_js = re.findall(r"<script[^>]*>([\s\S]*?)</script>", html)[-1]
    js_match_body = app_js[app_js.index("function matchHospitalsLocal"):app_js.index("function saveLocalState")]

    py_pairs = []
    for flood in (False, True):
        for etype, reqs in EMERGENCY_TYPES.items():
            for area, (lat, lng) in AREAS.items():
                py_res = srv.match_hospitals(copy.deepcopy(hospitals), weights, lat, lng, reqs, rc, flood_override=flood)
                py_pairs.append({"etype": etype, "area": area, "flood": flood, "lat": lat, "lng": lng, "reqs": reqs, "pyBest": py_res["bestId"]})

    node_script = f"""
    const RESOURCE_LABELS = {json.dumps(srv.RESOURCE_LABELS)};
    const hospitals = {json.dumps(hospitals)};
    let state = {{ hospitals, weights: {json.dumps(weights)}, roadConditions: {json.dumps(rc)}, config: {{ freshnessThresholdMin: 30 }} }};
    function haversineKm(a,b){{const R=6371,p1=a.lat*Math.PI/180,p2=b.lat*Math.PI/180,dp=(b.lat-a.lat)*Math.PI/180,dl=(b.lng-a.lng)*Math.PI/180;const x=Math.sin(dp/2)**2+Math.cos(p1)*Math.cos(p2)*Math.sin(dl/2)**2;return 2*R*Math.asin(Math.sqrt(x));}}
    function roadDistanceKm(a,b){{return haversineKm(a,b)*1.35;}}
    function trafficProfile(level){{return level==='moderate'?{{mult:1.25,label:'Moderate congestion (1.25x)'}}:{{mult:1.05,label:'Normal'}};}}
    function computeStaleMin(h){{if(!h||!h.lastUpdatedAt)return 9999;const ms=Date.parse(h.lastUpdatedAt);const now=Date.now();if(!Number.isFinite(ms)||ms>now+120000)return 9999;return Math.max(0,Math.floor((now-ms)/60000));}}
    function isUnverified(h){{return computeStaleMin(h)>30||h.readinessStatus==='Unverified';}}
    function checkResourceLocal(h,res){{
      const s=h.specialists||{{}};
      if(res==='icu_bed')return h.icuFree>0?{{ok:true}}:{{ok:false,reason:'No free ICU bed'}};
      if(res==='er_bed')return h.erBedsFree>0?{{ok:true}}:{{ok:false,reason:'No free emergency bed'}};
      if(res==='cardiologist')return s.cardiologist?{{ok:true}}:{{ok:false,reason:'No cardiologist on duty'}};
      if(res==='neurosurgeon')return s.neurosurgeon?{{ok:true}}:{{ok:false,reason:'No neurosurgeon on duty'}};
      if(res==='trauma_team')return s.trauma_team?{{ok:true}}:{{ok:false,reason:'No trauma team available'}};
      if(res==='ventilator')return h.ventFree>0?{{ok:true}}:{{ok:false,reason:'No free ventilator'}};
      if(res==='blood_bank')return h.bloodUnits>0?{{ok:true}}:{{ok:false,reason:'No blood units available'}};
      return {{ok:false,reason:'Missing '+res}};
    }}
    {js_match_body}
    const cases = {json.dumps(py_pairs)};
    let mismatches = 0;
    for (const c of cases) {{
      const jr = matchHospitalsLocal(c.lat, c.lng, c.reqs, c.flood);
      if (jr.bestId !== c.pyBest) mismatches++;
    }}
    console.log(JSON.stringify({{ checked: cases.length, mismatches }}));
    """
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as nf:
        nf.write(node_script)
        tmp_js = nf.name
    try:
        proc = subprocess.run(["node", tmp_js], capture_output=True, text=True)
    finally:
        os.remove(tmp_js)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr)
    parity = json.loads(proc.stdout.strip())

    report = {
        "totalScenarios": total,
        "eligibleRecommendations": eligible_count,
        "interventionRequired": intervention_count,
        "baselineNearestEligibilityFailures": baseline_nearest_failures,
        "floodRecommendationChanges": flood_changes,
        "incorrectExclusions": incorrect_exclusions,
        "invalidAssignments": invalid_assignments,
        "feBeDiscrepancies": parity["mismatches"],
    }
    print(json.dumps(report, indent=2))
    assert total == 192
    assert incorrect_exclusions == 0
    assert invalid_assignments == 0
    assert parity["mismatches"] == 0
    return report


if __name__ == "__main__":
    run_benchmark()
