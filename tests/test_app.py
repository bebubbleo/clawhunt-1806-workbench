import csv, json, os, sys, tempfile, threading, unittest, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from app import (ApiError, STATUSES, TRANSITIONS, Store, make_server, prescreen, sign)

ROOT = os.path.join(os.path.dirname(__file__), "..")
_seq = [0]

def cand(store, status="new", **kw):
    _seq[0] += 1; n = _seq[0]
    d = dict(name_token=f"tok_name_t{n}", phone_token=f"tok_phone_t{n:05d}", birth_ym="1998-05",
             area_text="南山", job_type="rider", has_ebike=True, start_text="immediate",
             experience_text="2y", health_cert="valid", source_channel="test", station_id=1,
             status=status)
    d.update(kw); return store.create_candidate(d)

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(os.path.join(self.tmp.name, "t.db"), seed=True)
    def tearDown(self): self.tmp.cleanup()

class TestStateMachine(Base):
    def test_all_state_pairs(self):
        pairs = ok = rejected = 0
        for frm in STATUSES:
            for to in STATUSES:
                pairs += 1
                c = cand(self.store, status=frm)
                if to in TRANSITIONS[frm]:
                    self.assertEqual(self.store.transition(c["id"], to, reason="r")["status"], to); ok += 1
                else:
                    with self.assertRaises(ApiError) as cm:
                        self.store.transition(c["id"], to, reason="r")
                    self.assertEqual(cm.exception.code, "ILLEGAL_TRANSITION"); rejected += 1
        self.assertEqual(pairs, len(STATUSES) ** 2)
        self.assertEqual(ok + rejected, pairs)
        print(f"\n[state-pairs] total={pairs} allowed={ok} rejected={rejected}")

    def test_happy_path_and_terminal(self):
        c = cand(self.store)
        for to in ["collecting", "complete"]:
            c = self.store.transition(c["id"], to)
        q = self.store.list_quotas(1)[0]
        b = self.store.book(c["id"], q["id"])
        self.assertEqual(self.store.get_candidate(c["id"])["status"], "booked")
        self.store.action(c["id"], "confirm_interview", reason="到场确认")
        self.assertEqual(self.store.transition(c["id"], "hired")["status"], "hired")
        with self.assertRaises(ApiError):
            self.store.transition(c["id"], "new", reason="r")

class TestCandidate(Base):
    def test_contract_fields_masked_and_reveal_once(self):
        c = cand(self.store)
        for f in ["id","name_token","phone_token","birth_ym","area_text","job_type","has_ebike",
                  "start_text","experience_text","health_cert","source_channel","station_id","status"]:
            self.assertIn(f, c)
        self.assertIn("****", c["phone_masked"]); self.assertNotIn("phone", c)
        with self.assertRaises(ApiError) as cm:
            self.store.reveal_phone(c["id"], actor="a", reason="")
        self.assertEqual(cm.exception.code, "REASON_REQUIRED")
        r = self.store.reveal_phone(c["id"], actor="a", reason="电话确认面试")
        self.assertEqual(len(r["phone"]), 11); self.assertTrue(r["shown_once"])
        self.assertNotIn(r["phone"], json.dumps(self.store.get_candidate(c["id"])))
        self.assertTrue(any(a["field"] == "phone_revealed" for a in self.store.audit_trail(c["id"])))

    def test_patch_audit_and_prescreen(self):
        c = cand(self.store)
        self.store.patch_candidate(c["id"], {"area_text": "福田"}, actor="hr", reason="候选人更正")
        trail = self.store.audit_trail(c["id"])
        self.assertTrue(any(a["field"] == "area_text" and a["old_value"] == "南山"
                            and a["new_value"] == "福田" for a in trail))
        with self.assertRaises(ApiError):
            self.store.patch_candidate(c["id"], {"status": "hired"})
        self.assertEqual(prescreen(c)["suggestion"], "pass")
        weak = dict(c, has_ebike=False, health_cert="", experience_text="")
        self.assertIn(prescreen(weak)["suggestion"], ("review", "not_recommended"))

    def test_actions_require_reason(self):
        for action, frm, to in [("confirm_interview", "booked", "interviewed"),
                                ("transfer_manual", "collecting", "manual"),
                                ("mark_unsuitable", "complete", "rejected")]:
            c = cand(self.store, status=frm)
            with self.assertRaises(ApiError) as cm:
                self.store.action(c["id"], action, reason="  ")
            self.assertEqual(cm.exception.code, "REASON_REQUIRED")
            self.assertEqual(self.store.action(c["id"], action, reason="已核实")["status"], to)

class TestImportAllocation(Base):
    def test_csv_100_dedup_and_allocation_rules(self):
        with open(os.path.join(ROOT, "sample_leads.csv"), encoding="utf-8") as f:
            text = f.read()
        rows = list(csv.DictReader(text.splitlines()))
        unique = len({r["phone_token"] for r in rows})
        self.assertEqual((len(rows), unique), (100, 85))
        r = self.store.import_leads_csv(text)
        print(f"\n[import] total={r['total']} inserted={r['inserted']} duplicates={r['duplicates']} rules={r['allocation_rules']}")
        self.assertEqual(r, {"total": 100, "inserted": 85, "duplicates": 15,
                             "allocation_rules": r["allocation_rules"]})
        self.assertEqual(set(r["allocation_rules"]), {"explicit_station", "area_match", "round_robin"})
        leads = self.store.list_leads(); self.assertEqual(len(leads), 85)
        stations = {s["area_text"]: s["id"] for s in self.store.list_stations()}
        for lead in leads:
            self.assertIsNotNone(lead["station_id"]); self.assertIn(lead["assigned_to"],
                ["recruiter-a", "recruiter-b", "recruiter-c"])
            if lead["allocation_rule"] == "area_match":
                self.assertEqual(lead["station_id"], stations[lead["area_text"]])
        rr = [l["station_id"] for l in leads if l["allocation_rule"] == "round_robin"]
        self.assertGreater(len(set(rr)), 1)  # round-robin actually rotates
        r2 = self.store.import_leads_csv(text)  # re-import: all duplicates
        self.assertEqual((r2["inserted"], r2["duplicates"]), (0, 100))

class TestBooking(Base):
    def _quota(self, capacity, day="2099-01-01", t="09:00", sid=1):
        return self.store.create_quota({"station_id": sid, "slot_date": day,
                                        "slot_time": t, "capacity": capacity})
    def test_book_cancel_reschedule_and_full(self):
        q1, q2 = self._quota(1), self._quota(1, t="10:00")
        a, b = cand(self.store, "complete"), cand(self.store, "complete")
        bk = self.store.book(a["id"], q1["id"])
        self.assertEqual(self.store.get_quota(q1["id"])["remaining"], 0)
        with self.assertRaises(ApiError) as cm: self.store.book(b["id"], q1["id"])
        self.assertEqual(cm.exception.code, "QUOTA_FULL")
        bk = self.store.reschedule_booking(bk["id"], q2["id"])
        self.assertEqual((self.store.get_quota(q1["id"])["remaining"],
                          self.store.get_quota(q2["id"])["remaining"]), (1, 0))
        with self.assertRaises(ApiError):  # reschedule into full slot rolls back
            bk2 = self.store.book(b["id"], q1["id"])
            self.store.reschedule_booking(bk2["id"], q2["id"])
        self.assertEqual(self.store.get_booking(bk2["id"])["quota_id"], q1["id"])
        self.store.cancel_booking(bk["id"], reason="候选人取消")
        self.assertEqual(self.store.get_quota(q2["id"])["remaining"], 1)
        self.assertEqual(self.store.get_candidate(a["id"])["status"], "complete")

    def test_recommend_sorted_by_distance_and_remaining(self):
        recs = self.store.recommend_stations(22.533, 113.930)  # at 南山站
        self.assertEqual(recs[0]["name"], "南山站")
        self.assertLessEqual(recs[0]["distance_km"], recs[1]["distance_km"])
        self.assertTrue(all("slots" in r and "remaining" in r for r in recs))
        self.assertTrue(any(s["remaining"] > 0 for s in recs[0]["slots"]))

    def test_concurrency_50_for_last_5(self):
        q = self._quota(5, day="2099-02-01")
        ids = [cand(self.store, "complete")["id"] for _ in range(50)]
        def attempt(cid):
            try: self.store.book(cid, q["id"]); return "ok"
            except ApiError as e: return e.code
        with ThreadPoolExecutor(max_workers=50) as ex:
            results = list(ex.map(attempt, ids))
        print(f"\n[concurrency] attempts=50 success={results.count('ok')} quota_full={results.count('QUOTA_FULL')}")
        self.assertEqual(results.count("ok"), 5)
        self.assertEqual(results.count("QUOTA_FULL"), 45)
        self.assertEqual(self.store.get_quota(q["id"])["booked_count"], 5)

    def test_quota_capacity_floor(self):
        q = self._quota(2, day="2099-03-01")
        self.store.book(cand(self.store, "complete")["id"], q["id"])
        with self.assertRaises(ApiError):
            self.store.update_quota_capacity(q["id"], 0)
        self.assertEqual(self.store.update_quota_capacity(q["id"], 3)["remaining"], 2)

class TestWebhook(Base):
    def test_outbox_retry_hmac_and_idempotent_receiver(self):
        receiver_store = Store(os.path.join(self.tmp.name, "recv.db"))
        handled, calls = [], {"n": 0}
        class Flaky(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                calls["n"] += 1
                if calls["n"] == 1:  # first delivery fails -> must retry
                    self.send_response(500); self.end_headers(); return
                r = receiver_store.process_webhook(
                    body, self.headers.get("X-Signature"),
                    self.headers.get("X-Idempotency-Key"),
                    handler=lambda p: handled.append(p))
                data = json.dumps(r).encode()
                self.send_response(200); self.send_header("Content-Length", str(len(data)))
                self.end_headers(); self.wfile.write(data)
        srv = ThreadingHTTPServer(("127.0.0.1", 0), Flaky)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{srv.server_address[1]}/hook"
            c = cand(self.store)
            self.store.transition(c["id"], "collecting")
            pending = self.store.list_events("pending"); self.assertGreaterEqual(len(pending), 2)
            r1 = self.store.deliver_outbox(url)   # first event 500s, rest delivered
            self.assertEqual(r1["failed_or_retrying"], 1)
            self.assertEqual(len(self.store.list_events("pending")), 1)
            ev = self.store.list_events("pending")[0]
            self.assertEqual(ev["attempts"], 1)
            r2 = self.store.deliver_outbox(url)   # retry succeeds
            self.assertEqual(r2, {"delivered": 1, "failed_or_retrying": 0})
            self.assertEqual(len(self.store.list_events("pending")), 0)
            n_handled = len(handled)
            # duplicate redelivery of an already-processed event: no re-handling
            body = json.dumps({"id": handled[0]["id"], "type": "x", "payload": {}}).encode()
            dup = receiver_store.process_webhook(body, sign("demo-webhook-secret", body),
                                                 handled[0]["id"],
                                                 handler=lambda p: handled.append(p))
            self.assertEqual(dup, {"status": "duplicate", "processed": False})
            self.assertEqual(len(handled), n_handled)
            with self.assertRaises(ApiError) as cm:
                receiver_store.process_webhook(body, "sha256=bad", "k2")
            self.assertEqual(cm.exception.code, "BAD_SIGNATURE")
        finally:
            srv.shutdown(); srv.server_close()

class TestHttp(Base):
    def setUp(self):
        super().setUp()
        self.srv = make_server(self.store, "127.0.0.1", 0)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"
    def tearDown(self): self.srv.shutdown(); self.srv.server_close(); super().tearDown()
    def req(self, method, path, data=None, ctype="application/json"):
        body = None; headers = {}
        if data is not None:
            body = data.encode() if isinstance(data, str) else json.dumps(data).encode()
            headers["Content-Type"] = ctype
        r = urllib.request.Request(self.base + path, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, resp.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    def test_workbench_pages_and_api_e2e(self):
        c = cand(self.store, "complete")
        status, html_body = self.req("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("****", html_body)                      # masked by default
        self.assertIn("HR001", html_body)                     # watermark name·id·date
        self.assertRegex(html_body, r"张三 · HR001 · \d{4}-\d{2}-\d{2}")
        full = self.store.reveal_phone(c["id"], reason="test")["phone"]
        self.assertNotIn(full, html_body)
        status, detail = self.req("GET", f"/candidates/{c['id']}")
        self.assertIn("资格初筛建议", detail); self.assertIn("查看完整手机号理由", detail)
        for path in ["/interviews", "/stations"]:
            self.assertEqual(self.req("GET", path)[0], 200)
        # action without reason -> {code,message} error body
        status, body = self.req("POST", f"/api/v1/candidates/{c['id']}/actions",
                                {"action": "mark_unsuitable", "reason": ""})
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["code"], "REASON_REQUIRED")
        self.assertIn("message", json.loads(body))
        # recommend + book + interview list via API
        status, body = self.req("GET", "/api/v1/stations/recommend?lat=22.533&lng=113.930")
        rec = json.loads(body)["items"][0]; quota_id = rec["slots"][0]["quota_id"]
        status, body = self.req("POST", "/api/v1/bookings",
                                {"candidate_id": c["id"], "quota_id": quota_id})
        self.assertEqual(status, 201)
        status, body = self.req("GET", "/api/v1/interviews")
        self.assertTrue(any(b["candidate_id"] == c["id"] for b in json.loads(body)["items"]))
        # CSV import via API + 404 error shape
        with open(os.path.join(ROOT, "sample_leads.csv"), encoding="utf-8") as f:
            status, body = self.req("POST", "/api/v1/leads/import", f.read(), "text/csv")
        self.assertEqual(json.loads(body)["inserted"], 85)
        status, body = self.req("GET", "/api/v1/nope")
        self.assertEqual((status, json.loads(body)["code"]), (404, "NOT_FOUND"))
        # OpenAPI document covers the main routes
        with open(os.path.join(ROOT, "openapi.yaml"), encoding="utf-8") as f:
            spec = f.read()
        for p in ["/candidates", "/leads/import", "/stations/recommend", "/bookings", "/outbox/deliver"]:
            self.assertIn(p, spec)

if __name__ == "__main__":
    unittest.main(verbosity=2)
