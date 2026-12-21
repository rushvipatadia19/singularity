#!/usr/bin/env python3
"""Comprehensive isolated regression test suite for AarogyaMarg V1.

Runs against ephemeral TemporaryDirectory SQLite databases and an ephemeral
in-process HTTP server on port 0 so existing production/demo DB state is never touched.
"""

from __future__ import annotations

import concurrent.futures
import copy
import datetime as dt
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

import server as srv  # noqa: E402


class AarogyaMargRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmpdir = tempfile.TemporaryDirectory()
        cls.db_path = Path(cls.tmpdir.name) / "isolated_test.db"
        cls.orig_store = srv.STORE
        cls.store = srv.AppStateStore(cls.db_path)
        srv.STORE = cls.store

        cls.httpd = ThreadingHTTPServer(("127.0.0.1", 0), srv.ArogyaHandler)
        cls.port = cls.httpd.server_address[1]
        cls.base = f"http://127.0.0.1:{cls.port}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.httpd.shutdown()
        cls.httpd.server_close()
        srv.STORE = cls.orig_store
        cls.tmpdir.cleanup()

    def setUp(self) -> None:
        self.sys_tok = self.login("sysadmin")
        self.disp_tok = self.login("dispatcher")
        self.amb_tok = self.login("ambulance")
        self.hosp2_tok = self.login("hospital", hospital_id=2)
        self.hosp10_tok = self.login("hospital", hospital_id=10)
        st, _ = self.req("/api/reset", "POST", {}, token=self.sys_tok)
        self.assertEqual(st, 200)

    def req(
        self,
        path: str,
        method: str = "GET",
        body: dict | None = None,
        token: str | None = None,
        raw_bytes: bytes | None = None,
    ) -> tuple[int, dict]:
        data = raw_bytes if raw_bytes is not None else (json.dumps(body).encode("utf-8") if body is not None else None)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        r = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(r, timeout=8) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw else {}
        except urllib.error.HTTPError as err:
            raw = err.read().decode("utf-8")
            try:
                return err.code, json.loads(raw)
            except Exception:
                return err.code, {"raw": raw}

    def login(self, role: str, hospital_id: int | None = None) -> str:
        body: dict = {"role": role, "pass": "demo-2026"}
        if hospital_id is not None:
            body["hospitalId"] = hospital_id
        st, res = self.req("/api/login", "POST", body)
        self.assertEqual(st, 200, res)
        return res["token"]

    # ------------------------------------------------------------------
    # A. Hospital Matching & Data Freshness Boundary Tests
    # ------------------------------------------------------------------
    def test_01_matching_gate_and_ranking(self) -> None:
        st, res = self.req(
            "/api/match",
            "POST",
            {
                "lat": 19.1136,
                "lng": 72.8697,
                "resources": ["icu_bed", "er_bed", "trauma_team", "ventilator", "blood_bank"],
            },
        )
        self.assertEqual(st, 200)
        self.assertEqual(res["matchStatus"], "CONFIRMED_MATCH")
        # Nearest Andheri Metro Trauma (id=1) lacks ventilator -> must be excluded
        h1 = next(r for r in res["recs"] if r["hospital"]["id"] == 1)
        self.assertFalse(h1["eligible"])
        self.assertIn("No free ventilator", h1["missingResources"])
        # Borivali Care (id=5) is unverified -> never confirmedEligible
        h5 = next(r for r in res["recs"] if r["hospital"]["id"] == 5)
        self.assertFalse(h5["verified"])
        self.assertFalse(h5["confirmedEligible"])
        # Confirmed eligible sorted strictly by score desc
        confirmed = [r for r in res["recs"] if r["confirmedEligible"]]
        self.assertEqual([r["score"] for r in confirmed], sorted([r["score"] for r in confirmed], reverse=True))
        self.assertEqual(res["bestId"], confirmed[0]["hospital"]["id"])

    def test_02_freshness_boundaries_and_invalid_timestamps(self) -> None:
        now = srv.utc_now()
        # 29, 30 -> fresh; 31, 95 -> stale (>30m even if stored staleMin=0!); missing, invalid, future -> stale
        cases = [
            ((now - dt.timedelta(minutes=29)).isoformat(), False),
            ((now - dt.timedelta(minutes=30)).isoformat(), False),
            ((now - dt.timedelta(minutes=31)).isoformat(), True),
            ((now - dt.timedelta(minutes=95)).isoformat(), True),
            (None, True),
            ("not-an-iso-timestamp", True),
            ((now + dt.timedelta(minutes=15)).isoformat(), True),
        ]
        for ts, expected_unverified in cases:
            h = {
                "id": 99,
                "readinessStatus": "Available",
                "staleMin": 1,  # Deliberately misleading stored staleMin
                "lastUpdatedAt": ts,
            }
            self.assertEqual(
                srv.is_unverified(h, 30),
                expected_unverified,
                f"Failed timestamp boundary for ts={ts}",
            )

    def test_03_only_unverified_and_no_eligible_hospital(self) -> None:
        # Remove trauma team from verified hospitals 2, 6, 7, 8, 10, 12 -> leaves none eligible
        for hid in (2, 6, 7, 8, 10, 12):
            st, _ = self.req(f"/api/hospitals/{hid}", "PATCH", {"specialists": {"trauma_team": False}}, token=self.sys_tok)
            self.assertEqual(st, 200)
        st, emg = self.req(
            "/api/emergencies",
            "POST",
            {
                "ambulance": "AMB-01",
                "lat": 19.1136,
                "lng": 72.8697,
                "type": "Major trauma",
                "severity": "Critical",
                "resources": ["icu_bed", "cardiologist", "neurosurgeon", "trauma_team", "ventilator"],
            },
            token=self.disp_tok,
        )
        self.assertEqual(st, 201)
        mr = emg["emergency"]["matchingResult"]
        self.assertEqual(mr["matchStatus"], "NO_ELIGIBLE_HOSPITAL")
        self.assertTrue(mr["noEligible"])
        self.assertIsNone(mr["bestId"])
        self.assertEqual(emg["emergency"]["status"], "Intervention Required")

        # Now restore trauma+cardio on HOSP-05 (95m stale unverified) -> should return UNVERIFIED_ONLY
        st, _ = self.req(
            "/api/hospitals/5",
            "PATCH",
            {"specialists": {"cardiologist": True, "neurosurgeon": True, "trauma_team": True}, "staleMin": 95},
            token=self.sys_tok,
        )
        self.assertEqual(st, 200)
        st, m_unv = self.req(
            "/api/match",
            "POST",
            {
                "lat": 19.2307,
                "lng": 72.8567,
                "resources": ["icu_bed", "cardiologist", "neurosurgeon", "trauma_team", "ventilator"],
            },
        )
        self.assertEqual(st, 200)
        self.assertEqual(m_unv["matchStatus"], "UNVERIFIED_ONLY")
        self.assertTrue(m_unv["requiresIntervention"])

    def test_04_deterministic_tie_breaking(self) -> None:
        h_a = copy.deepcopy(srv.make_initial_hospitals()[1])
        h_b = copy.deepcopy(srv.make_initial_hospitals()[1])
        h_b["id"] = 20
        h_b["hospitalCode"] = "HOSP-20"
        res1 = srv.match_hospitals([h_a, h_b], {"readiness": 0.6, "travel": 0.3, "distance": 0.1}, 19.0596, 72.8295, ["icu_bed"], {"trafficLevel": "moderate", "monsoonFlooding": False, "roadClosures": []})
        res2 = srv.match_hospitals([h_b, h_a], {"readiness": 0.6, "travel": 0.3, "distance": 0.1}, 19.0596, 72.8295, ["icu_bed"], {"trafficLevel": "moderate", "monsoonFlooding": False, "roadClosures": []})
        self.assertEqual(res1["recs"][0]["score"], res2["recs"][0]["score"])

    # ------------------------------------------------------------------
    # B. Validation & Contradictory Hospital State Tests
    # ------------------------------------------------------------------
    def test_05_validation_rejects_bad_inputs(self) -> None:
        # Malformed JSON & NaN
        self.assertEqual(self.req("/api/match", "POST", raw_bytes=b"{broken", token=self.disp_tok)[0], 400)
        self.assertEqual(self.req("/api/match", "POST", raw_bytes=b'{"lat":NaN,"lng":72.8,"resources":["er_bed"]}', token=self.disp_tok)[0], 400)

        # Invalid emergency payloads
        bad_emergencies = [
            {"lat": 19.1, "lng": 72.8, "resources": []},  # Empty resources
            {"lat": 19.1, "lng": 72.8, "resources": ["icu_bed", "icu_bed"]},  # Duplicate resource
            {"lat": 19.1, "lng": 72.8, "resources": ["mri_scanner"]},  # Unknown resource
            {"lat": 95.0, "lng": 72.8, "resources": ["er_bed"]},  # Out of range lat
            {"lat": 19.1, "lng": 200.0, "resources": ["er_bed"]},  # Out of range lng
            {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"], "type": "InvalidEmergency"},
            {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"], "severity": "Extreme"},
            {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"], "age": 150},
            {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"], "ambulance": "AMB-99"},
        ]
        for payload in bad_emergencies:
            st, _ = self.req("/api/emergencies", "POST", payload, token=self.disp_tok)
            self.assertIn(st, (400, 404, 422), f"Should reject bad emergency payload: {payload}")

        # Invalid hospital capacity updates (negative, exceeding total, float, bool, contradictory status)
        bad_patches = [
            (-1, 422),
            (999, 422),
            (3.5, 400),
            (True, 400),
        ]
        for val, expected in bad_patches:
            st, _ = self.req("/api/hospitals/2", "PATCH", {"icuFree": val}, token=self.sys_tok)
            self.assertEqual(st, expected, f"Expected {expected} for icuFree={val}, got {st}")

        st, contr = self.req(
            "/api/hospitals/2",
            "PATCH",
            {"edStatus": "At Capacity", "readinessStatus": "Available"},
            token=self.sys_tok,
        )
        self.assertEqual(st, 422)
        self.assertEqual(contr["code"], "CONTRADICTORY_HOSPITAL_STATE")

    # ------------------------------------------------------------------
    # C. Security, RBAC, Hospital Scoping, Static Allowlist
    # ------------------------------------------------------------------
    def test_06_auth_rbac_and_static_allowlist(self) -> None:
        # Unauthenticated requests to operational APIs must fail with 401
        self.assertEqual(self.req("/api/state", "GET")[0], 401)
        self.assertEqual(self.req("/api/audit", "GET")[0], 401)
        self.assertEqual(self.req("/api/emergencies", "POST", {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"]})[0], 401)

        # Static allowlist blocks sensitive server source & SQLite DB files
        for forbidden_path in ("/server.py", "/arogyamarg_state.db", "/README.md", "/.gitignore"):
            req = urllib.request.Request(self.base + forbidden_path)
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req, timeout=5)
            self.assertEqual(ctx.exception.code, 404, f"{forbidden_path} must not be served publicly")

        # Hospital admin scoping: HOSP-02 admin cannot update HOSP-10 or divert HOSP-10 pre-alerts
        self.assertEqual(self.req("/api/hospitals/10", "PATCH", {"icuFree": 3}, token=self.hosp2_tok)[0], 403)
        # Ambulance crew cannot update weights, audit logs, or hospitals
        self.assertEqual(self.req("/api/weights", "POST", {"readiness": 0.5, "travel": 0.4, "distance": 0.1}, token=self.amb_tok)[0], 403)
        self.assertEqual(self.req("/api/audit", "GET", token=self.amb_tok)[0], 403)
        self.assertEqual(self.req("/api/hospitals/2", "PATCH", {"icuFree": 2}, token=self.amb_tok)[0], 403)
        # Hospital admin cannot register emergencies or dispatch ambulances
        self.assertEqual(self.req("/api/emergencies", "POST", {"lat": 19.1, "lng": 72.8, "resources": ["er_bed"]}, token=self.hosp2_tok)[0], 403)
        # System admin state PII redaction check
        e = self.req("/api/emergencies", "POST", {"patientName": "Secret Patient", "contactNumber": "+91 99999 00000", "lat": 19.0596, "lng": 72.8295, "resources": ["er_bed"]}, token=self.disp_tok)[1]["emergency"]
        sys_state = self.req("/api/state", "GET", token=self.sys_tok)[1]
        matched_e = next(x for x in sys_state["emergencies"] if x["id"] == e["id"])
        self.assertEqual(matched_e["patientName"], "Redacted (System Admin)")
        self.assertEqual(matched_e["contactNumber"], "Redacted")

    # ------------------------------------------------------------------
    # D. Concurrency & End-to-End Workflows + Server Restart Persistence
    # ------------------------------------------------------------------
    def test_07_concurrency_and_restart_persistence(self) -> None:
        # 1) Simultaneous ambulance double-booking race
        e1 = self.req("/api/emergencies", "POST", {"ambulance": "AMB-01", "lat": 19.1136, "lng": 72.8697, "resources": ["icu_bed", "er_bed", "trauma_team", "ventilator", "blood_bank"]}, token=self.disp_tok)[1]["emergency"]
        e2 = self.req("/api/emergencies", "POST", {"ambulance": "AMB-01", "lat": 19.0596, "lng": 72.8295, "resources": ["icu_bed", "er_bed", "trauma_team", "ventilator", "blood_bank"]}, token=self.disp_tok)[1]["emergency"]
        b = threading.Barrier(2)

        def race_assign(eid: int, hid: int) -> tuple[int, dict]:
            b.wait()
            return self.req("/api/assignments", "POST", {"emergencyId": eid, "hospitalId": hid, "ambulance": "AMB-01"}, token=self.disp_tok)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            r1, r2 = pool.submit(race_assign, e1["id"], 2), pool.submit(race_assign, e2["id"], 10)
            outcomes = sorted([r1.result()[0], r2.result()[0]])
        self.assertEqual(outcomes, [201, 409])

        # 2) Resource loss during active case flags assignment for review
        winner_asg_id = self.req("/api/state", "GET", token=self.disp_tok)[1]["assignments"][0]["id"]
        winner_hid = self.req("/api/state", "GET", token=self.disp_tok)[1]["assignments"][0]["hospitalId"]
        tok_h = self.hosp2_tok if winner_hid == 2 else self.hosp10_tok
        st, upd = self.req(f"/api/hospitals/{winner_hid}", "PATCH", {"ventFree": 0}, token=tok_h)
        self.assertEqual(st, 200)
        asg_after = next(a for a in upd["state"]["assignments"] if a["id"] == winner_asg_id)
        self.assertTrue(asg_after.get("reviewRequired"))

        # 3) Simulate server restart by constructing fresh AppStateStore against same isolated DB file
        reloaded = srv.AppStateStore(self.db_path)
        reloaded_state = reloaded.get_state()
        self.assertTrue(any(a["id"] == winner_asg_id and a.get("reviewRequired") for a in reloaded_state["assignments"]))

    # ------------------------------------------------------------------
    # E. Frontend & Backend Matching Logic Parity via Node.js
    # ------------------------------------------------------------------
    def test_08_frontend_backend_matching_parity(self) -> None:
        html = (ROOT_DIR / "arogyamarg.html").read_text(encoding="utf-8")
        js_blocks = re.findall(r"<script[^>]*>([\s\S]*?)</script>", html)
        app_js = js_blocks[-1]

        # Extract core JS matching functions cleanly for headless Node evaluation
        js_test_harness = f"""
        const RESOURCE_LABELS = {json.dumps(srv.RESOURCE_LABELS)};
        const document = {{ getElementById: () => ({{ value: '', textContent: '', innerHTML: '', style: {{}}, addEventListener: () => {{}} }}), querySelectorAll: () => [] }};
        const window = {{ addEventListener: () => {{}} }};
        const L = {{ divIcon: () => ({{}}) }};
        let state = {json.dumps(self.store.get_state())};
        function haversineKm(a,b){{const R=6371,p1=a.lat*Math.PI/180,p2=b.lat*Math.PI/180,dp=(b.lat-a.lat)*Math.PI/180,dl=(b.lng-a.lng)*Math.PI/180;const x=Math.sin(dp/2)**2+Math.cos(p1)*Math.cos(p2)*Math.sin(dl/2)**2;return 2*R*Math.asin(Math.sqrt(x));}}
        function roadDistanceKm(a,b){{return haversineKm(a,b)*1.35;}}
        function getKolkataHour(){{
          const parts=new Intl.DateTimeFormat('en-US',{{timeZone:'Asia/Kolkata',hour:'numeric',hour12:false}}).formatToParts(new Date());
          const hPart=parts.find(p=>p.type==='hour');return hPart?(Number(hPart.value)%24):new Date().getHours();
        }}
        function trafficProfile(level){{
          if(level==='light')return {{mult:0.9,label:'Light traffic (0.9x)'}};
          if(level==='moderate')return {{mult:1.25,label:'Moderate congestion (1.25x)'}};
          if(level==='heavy')return {{mult:1.55,label:'Peak-hour heavy congestion (1.55x)'}};
          const h=getKolkataHour();
          if((h>=8&&h<=11)||(h>=17&&h<=21))return {{mult:1.5,label:'Peak-hour traffic (1.5x, IST)'}};
          if(h>=0&&h<=5)return {{mult:0.85,label:'Off-peak night traffic (0.85x, IST)'}};
          return {{mult:1.05,label:'Normal daytime traffic (1.05x, IST)'}};
        }}
        function computeStaleMin(h){{
          if(!h||!h.lastUpdatedAt)return 9999;
          const ms=Date.parse(h.lastUpdatedAt);const now=Date.now();
          if(!Number.isFinite(ms)||ms>now+120000)return 9999;
          return Math.max(0,Math.floor((now-ms)/60000));
        }}
        function isUnverified(h){{
          const th=(state&&state.config&&state.config.freshnessThresholdMin)?Number(state.config.freshnessThresholdMin):30;
          return computeStaleMin(h)>th||h.readinessStatus==='Unverified';
        }}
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
        {app_js[app_js.index("function matchHospitalsLocal"):app_js.index("function saveLocalState")]}
        const res = matchHospitalsLocal(19.1136, 72.8697, ['icu_bed','er_bed','trauma_team','ventilator','blood_bank'], false);
        console.log(JSON.stringify({{ bestId: res.bestId, topScore: res.recs[0].score, noEligible: res.noEligible, eligibleIds: res.recs.filter(r=>r.confirmedEligible).map(r=>r.hospital.id) }}));
        """
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as tf:
            tf.write(js_test_harness)
            tf_path = tf.name
        try:
            proc = subprocess.run(["node", tf_path], capture_output=True, text=True)
        finally:
            if os.path.exists(tf_path):
                os.unlink(tf_path)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        js_out = json.loads(proc.stdout.strip())

        st, py_out = self.req(
            "/api/match",
            "POST",
            {"lat": 19.1136, "lng": 72.8697, "resources": ["icu_bed", "er_bed", "trauma_team", "ventilator", "blood_bank"], "floodMode": False},
        )
        self.assertEqual(st, 200)
        py_eligible = [r["hospital"]["id"] for r in py_out["recs"] if r["confirmedEligible"]]
        self.assertEqual(js_out["bestId"], py_out["bestId"])
        self.assertEqual(js_out["eligibleIds"], py_eligible)
        self.assertAlmostEqual(js_out["topScore"], py_out["recs"][0]["score"], places=3)

    # ------------------------------------------------------------------
    # F. Hosting, Password Hashing, Rate Limiting, Revocation, Reservations & SSE
    # ------------------------------------------------------------------
    def test_09_health_and_runtime_config_endpoints(self) -> None:
        for path in ("/health", "/api/health"):
            st, body = self.req(path, "GET")
            self.assertEqual(st, 200)
            self.assertTrue(body["ok"])
            self.assertEqual(body["dbEngine"], "sqlite")
            self.assertNotIn("session_secret", json.dumps(body).lower())
            self.assertNotIn("password", json.dumps(body).lower())

            head_req = urllib.request.Request(self.base + path, method="HEAD")
            with urllib.request.urlopen(head_req, timeout=5) as head_resp:
                self.assertEqual(head_resp.status, 200)

        with urllib.request.urlopen(self.base + "/config.js", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            js_cfg = resp.read().decode("utf-8")
            self.assertIn("window.__AAROGYAMARG_CONFIG__", js_cfg)
            self.assertNotIn("demo-2026", js_cfg)

        # Production ephemeral SQLite guard refuses silent non-persistent fallback
        orig_env = srv.ENV
        orig_eph = srv.ALLOW_EPHEMERAL_SQLITE
        try:
            srv.ENV = "production"
            srv.ALLOW_EPHEMERAL_SQLITE = False
            with self.assertRaises(RuntimeError) as ctx:
                srv.AppStateStore(self.db_path, database_url="")
            self.assertIn("ephemeral", str(ctx.exception).lower())
        finally:
            srv.ENV = orig_env
            srv.ALLOW_EPHEMERAL_SQLITE = orig_eph

    def test_10_unique_user_password_hashing_rate_limit_and_revocation(self) -> None:
        # Create unique user via sysadmin /api/users -> verifies scrypt/Argon2id hashing and hospital scoping
        st, created = self.req(
            "/api/users",
            "POST",
            {
                "email": "dr.desai@bandra.org",
                "name": "Dr. Ananya Desai",
                "role": "hospital",
                "hospitalId": 2,
                "password": "StrongPassword!2026",
            },
            token=self.sys_tok,
        )
        self.assertEqual(st, 201, created)
        self.assertNotIn("passwordHash", created["user"])

        raw_user = self.store.db.get_user_by_email("dr.desai@bandra.org")
        self.assertIsNotNone(raw_user)
        assert raw_user is not None
        self.assertTrue(raw_user["passwordHash"].startswith(("$argon2", "$scrypt$")))
        self.assertNotIn("StrongPassword!2026", raw_user["passwordHash"])

        # Login with unique account email + password
        st, login_ok = self.req(
            "/api/login",
            "POST",
            {"email": "dr.desai@bandra.org", "password": "StrongPassword!2026"},
        )
        self.assertEqual(st, 200, login_ok)
        user_tok = login_ok["token"]
        self.assertFalse(login_ok["user"]["isDemo"])
        # Hospital scoping preserved for unique account
        self.assertEqual(self.req("/api/hospitals/10", "PATCH", {"icuFree": 2}, token=user_tok)[0], 403)
        self.assertEqual(self.req("/api/hospitals/2", "PATCH", {"icuFree": 3}, token=user_tok)[0], 200)

        # Hospital verification metadata updated reliably
        h2 = next(h for h in self.req("/api/state", "GET", token=user_tok)[1]["hospitals"] if h["id"] == 2)
        self.assertEqual(h2["verificationStatus"], "VERIFIED")
        self.assertEqual(h2["resourceMeta"]["icu_bed"]["verificationStatus"], "VERIFIED")

        # Expired token rejected
        expired_tok = self.store.issue_session_token("dispatcher", "Test", "t@test.org", ttl_sec=-10)
        self.assertEqual(self.req("/api/state", "GET", token=expired_tok)[0], 401)

        # Token revocation on /api/logout prevents replay
        st_lo, _ = self.req("/api/logout", "POST", {}, token=user_tok)
        self.assertEqual(st_lo, 200)
        self.assertEqual(self.req("/api/state", "GET", token=user_tok)[0], 401)

        # Rate limiting after repeated invalid credentials
        srv.LOGIN_RATE_LIMITER.attempts.clear()
        for _ in range(srv.LOGIN_RATE_LIMIT_MAX):
            st_bad, _ = self.req("/api/login", "POST", {"email": "dr.desai@bandra.org", "password": "WrongPassword!"})
            self.assertEqual(st_bad, 401)
        st_rl, rl_body = self.req("/api/login", "POST", {"email": "dr.desai@bandra.org", "password": "WrongPassword!"})
        self.assertEqual(st_rl, 429)
        self.assertEqual(rl_body["code"], "RATE_LIMITED")
        srv.LOGIN_RATE_LIMITER.attempts.clear()

        # Disabling ALLOW_DEMO_LOGIN blocks demo pin logins
        orig_demo = srv.ALLOW_DEMO_LOGIN
        try:
            srv.ALLOW_DEMO_LOGIN = False
            st_dis, dis_body = self.req("/api/login", "POST", {"role": "dispatcher", "pass": "demo-2026"})
            self.assertEqual(st_dis, 403)
            self.assertEqual(dis_body["code"], "DEMO_LOGIN_DISABLED")
        finally:
            srv.ALLOW_DEMO_LOGIN = orig_demo

    def test_11_concurrent_hospital_bed_reservation_and_diversion(self) -> None:
        # Reduce HOSP-02 free ICU beds to 1, verify two concurrent /accept races allow only 1 reservation
        st_p, _ = self.req("/api/hospitals/2", "PATCH", {"icuFree": 1}, token=self.hosp2_tok)
        self.assertEqual(st_p, 200)

        e1 = self.req("/api/emergencies", "POST", {"ambulance": "AMB-01", "lat": 19.0596, "lng": 72.8295, "resources": ["icu_bed", "er_bed"]}, token=self.disp_tok)[1]["emergency"]
        e2 = self.req("/api/emergencies", "POST", {"ambulance": "AMB-02", "lat": 19.0596, "lng": 72.8295, "resources": ["icu_bed", "er_bed"]}, token=self.disp_tok)[1]["emergency"]

        pa1 = self.req("/api/assignments", "POST", {"emergencyId": e1["id"], "hospitalId": 2, "ambulance": "AMB-01"}, token=self.disp_tok)[1]["prealert"]
        pa2 = self.req("/api/assignments", "POST", {"emergencyId": e2["id"], "hospitalId": 2, "ambulance": "AMB-02"}, token=self.disp_tok)[1]["prealert"]

        barrier = threading.Barrier(2)

        def race_accept(pa_id: int) -> tuple[int, dict]:
            barrier.wait()
            return self.req(f"/api/prealerts/{pa_id}/accept", "POST", {}, token=self.hosp2_tok)

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(race_accept, pa1["id"])
            f2 = pool.submit(race_accept, pa2["id"])
            statuses = sorted([f1.result()[0], f2.result()[0]])
        self.assertEqual(statuses, [200, 409])

        st_state, snap = self.req("/api/state", "GET", token=self.hosp2_tok)
        self.assertEqual(st_state, 200)
        h2 = next(h for h in snap["hospitals"] if h["id"] == 2)
        self.assertEqual(h2["icuFree"], 0)
        self.assertEqual(h2["icuReserved"], 1)

        # Now divert whichever pre-alert was accepted -> reservation releases and redirects to verified backup
        accepted_pa = next(p for p in snap["prealerts"] if p["hospitalId"] == 2 and p["status"] == "Accepted")
        st_div, div_res = self.req(f"/api/prealerts/{accepted_pa['id']}/divert", "POST", {"reason": "ICU equipment fault"}, token=self.hosp2_tok)
        self.assertEqual(st_div, 200, div_res)
        self.assertTrue(div_res["diverted"])
        self.assertTrue(div_res["reassigned"])
        self.assertNotEqual(div_res["assignment"]["hospitalId"], 2)
        h2_after = next(h for h in div_res["state"]["hospitals"] if h["id"] == 2)
        self.assertEqual(h2_after["icuReserved"], 0)
        self.assertEqual(h2_after["icuFree"], 1)

    def test_12_sse_stream_and_osrm_fallback_resilience(self) -> None:
        # Verify SSE /api/stream emits event: state cleanly for authenticated session
        req = urllib.request.Request(self.base + "/api/stream", headers={"Authorization": f"Bearer {self.disp_tok}"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn("text/event-stream", resp.headers.get("Content-Type", ""))
            lines = []
            for _ in range(4):
                line = resp.readline().decode("utf-8")
                lines.append(line)
                if line.startswith("data: "):
                    break
            joined = "".join(lines)
            self.assertIn("event: state", joined)
            data_line = next(l for l in lines if l.startswith("data: "))
            sse_payload = json.loads(data_line[6:])
            self.assertEqual(len(sse_payload["hospitals"]), 12)

        # Verify getRoadRoute handles OSRM outages with clean curved fallback and cooldown caching
        html = (ROOT_DIR / "arogyamarg.html").read_text(encoding="utf-8")
        js_blocks = re.findall(r"<script[^>]*>([\s\S]*?)</script>", html)
        app_js = js_blocks[-1]
        fn_block = app_js[app_js.index("function buildCurvedRoute"):app_js.index("function toast")]
        osrm_test_js = f"""
        let fetchCalls = 0;
        const routeCache = new Map();
        const routeFailCache = new Map();
        const OSRM_BASE = 'https://offline-osrm.invalid';
        const state = {{ roadConditions: {{ trafficLevel: 'light', monsoonFlooding: false, roadClosures: [] }} }};
        function getKolkataHour() {{ return 12; }}
        function trafficProfile() {{ return {{ mult: 1.0, label: 'Light' }}; }}
        async function fetch() {{ fetchCalls++; throw new Error('Network unreachable'); }}
        {fn_block}
        (async () => {{
          const r1 = await getRoadRoute(19.1136, 72.8697, 19.0596, 72.8295);
          const callsAfterFirst = fetchCalls;
          const r2 = await getRoadRoute(19.1136, 72.8697, 19.0596, 72.8295);
          console.log(JSON.stringify({{ r1Fallback: r1.isApproximateFallback, r1Source: r1.routeSource, ptsLen: r1.pts.length, callsAfterFirst, callsAfterSecond: fetchCalls, r2Fallback: r2.isApproximateFallback }}));
        }})();
        """
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as tf:
            tf.write(osrm_test_js)
            tf_path = tf.name
        try:
            proc = subprocess.run(["node", tf_path], capture_output=True, text=True)
        finally:
            if os.path.exists(tf_path):
                os.unlink(tf_path)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout.strip())
        self.assertTrue(out["r1Fallback"])
        self.assertEqual(out["r1Source"], "FALLBACK_ESTIMATE")
        self.assertGreaterEqual(out["ptsLen"], 2)
        self.assertEqual(out["callsAfterFirst"], 2)  # 1 attempt + 1 retry
        self.assertEqual(out["callsAfterSecond"], 2)  # Cached in cooldown without re-stalling

    def test_13_ambulance_recommendation_and_full_role_lifecycle(self) -> None:
        # 1) Ambulance capability matching & AUTO selection + unavailable exclusion
        st_m, m_res = self.req(
            "/api/match",
            "POST",
            {"lat": 19.0178, "lng": 72.8478, "type": "Stroke", "severity": "Critical", "resources": ["icu_bed", "neurosurgeon"]},
        )
        self.assertEqual(st_m, 200)
        amb_rec = m_res["ambulanceRecommendation"]
        self.assertFalse(amb_rec["noAmbulanceAvailable"])
        self.assertEqual(amb_rec["bestCode"], "AMB-04")  # Dadar ALS Neuro & Stroke

        # Take AMB-04 Out of Service -> AUTO registration must skip AMB-04 and recommend another available ALS unit
        st_oos, _ = self.req("/api/ambulances/AMB-04/status", "POST", {"state": "OUT_OF_SERVICE"}, token=self.amb_tok)
        self.assertEqual(st_oos, 200)
        st_emg, emg_auto = self.req(
            "/api/emergencies",
            "POST",
            {"ambulance": "AUTO", "lat": 19.0178, "lng": 72.8478, "type": "Stroke", "severity": "Critical", "resources": ["icu_bed", "neurosurgeon"]},
            token=self.disp_tok,
        )
        self.assertEqual(st_emg, 201)
        self.assertNotEqual(emg_auto["emergency"]["ambulance"], "AMB-04")

        # 2) Dispatch, Crew status progression (EN_ROUTE -> AT_PICKUP -> TRANSPORTING -> arrive -> complete/discharge)
        er = emg_auto["emergency"]
        best_hosp_id = er["matchingResult"]["bestId"]
        assigned_amb = er["ambulance"]
        asg_res = self.req(
            "/api/assignments",
            "POST",
            {"emergencyId": er["id"], "hospitalId": best_hosp_id, "ambulance": assigned_amb},
            token=self.disp_tok,
        )[1]["assignment"]

        # While actively assigned, crew cannot take unit OUT_OF_SERVICE
        self.assertEqual(self.req(f"/api/ambulances/{assigned_amb}/status", "POST", {"state": "OUT_OF_SERVICE"}, token=self.amb_tok)[0], 409)
        self.assertEqual(self.req(f"/api/ambulances/{assigned_amb}/status", "POST", {"state": "AT_PICKUP"}, token=self.amb_tok)[0], 200)
        self.assertEqual(self.req(f"/api/ambulances/{assigned_amb}/status", "POST", {"state": "TRANSPORTING"}, token=self.amb_tok)[0], 200)

        # Hospital accepts pre-alert -> reserves 1 ICU bed, then arrival converts to occupied, discharge restores free pool
        hosp_tok = self.login("hospital", hospital_id=best_hosp_id)
        pa_id = self.req("/api/state", "GET", token=hosp_tok)[1]["prealerts"][0]["id"]
        h_before = next(h for h in self.req("/api/state", "GET", token=hosp_tok)[1]["hospitals"] if h["id"] == best_hosp_id)
        self.assertEqual(self.req(f"/api/prealerts/{pa_id}/accept", "POST", {}, token=hosp_tok)[0], 200)
        self.assertEqual(self.req(f"/api/assignments/{asg_res['id']}/arrive", "POST", {}, token=self.amb_tok)[0], 200)
        st_comp, comp_body = self.req(f"/api/assignments/{asg_res['id']}/complete", "POST", {}, token=hosp_tok)
        self.assertEqual(st_comp, 200)
        h_after = next(h for h in comp_body["state"]["hospitals"] if h["id"] == best_hosp_id)
        self.assertEqual(h_after["icuFree"], h_before["icuFree"])

        # 3) Dispatcher cancel workflow releases ambulance back to AVAILABLE
        emg2 = self.req("/api/emergencies", "POST", {"ambulance": assigned_amb, "lat": 19.1136, "lng": 72.8697, "resources": ["er_bed"]}, token=self.disp_tok)[1]["emergency"]
        asg2 = self.req("/api/assignments", "POST", {"emergencyId": emg2["id"], "hospitalId": emg2["matchingResult"]["bestId"], "ambulance": assigned_amb}, token=self.disp_tok)[1]["assignment"]
        st_can, can_body = self.req(f"/api/assignments/{asg2['id']}/cancel", "POST", {"reason": "False alarm"}, token=self.disp_tok)
        self.assertEqual(st_can, 200)
        amb_after = next(a for a in can_body["state"]["ambulances"] if a["code"] == assigned_amb)
        self.assertEqual(amb_after["state"], "AVAILABLE")




if __name__ == "__main__":
    unittest.main(verbosity=2)
