#!/usr/bin/env python3
"""End-to-end demo over HTTP on an ephemeral port with a temp DB.
Import CSV -> recommend station -> book -> confirm interview -> webhook deliver."""
import json, os, sys, tempfile, threading, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from app import Store, make_server

def call(base, method, path, data=None, ctype="application/json"):
    body = None; headers = {}
    if data is not None:
        body = data.encode() if isinstance(data, str) else json.dumps(data).encode()
        headers["Content-Type"] = ctype
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.status, json.loads(r.read())

def main():
    tmp = tempfile.TemporaryDirectory()
    store = Store(os.path.join(tmp.name, "demo.db"), seed=True)
    srv = make_server(store, "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    try:
        with open(os.path.join(os.path.dirname(__file__), "sample_leads.csv"), encoding="utf-8") as f:
            _, r = call(base, "POST", "/api/v1/leads/import", f.read(), "text/csv")
        print("1. CSV import:", r)
        _, r = call(base, "GET", "/api/v1/candidates?status=new")
        cid = r["items"][0]["id"]
        print("2. first candidate (masked):", r["items"][0]["name_token"], r["items"][0]["phone_masked"])
        for to in ("collecting", "complete"):
            _, r = call(base, "POST", f"/api/v1/candidates/{cid}/transition", {"to_status": to})
        print("3. status ->", r["status"])
        _, r = call(base, "GET", "/api/v1/stations/recommend?lat=22.533&lng=113.930")
        top = r["items"][0]
        print("4. recommended:", top["name"], top["distance_km"], "km, remaining", top["remaining"], top["slots"])
        _, r = call(base, "POST", "/api/v1/bookings",
                    {"candidate_id": cid, "quota_id": top["slots"][0]["quota_id"]})
        print("5. booked:", r["slot_date"], r["slot_time"], "at", r["station_name"])
        _, r = call(base, "POST", f"/api/v1/candidates/{cid}/actions",
                    {"action": "confirm_interview", "reason": "候选人已到场(演示)"})
        print("6. interview confirmed, status ->", r["status"])
        _, r = call(base, "POST", "/api/v1/outbox/deliver", {"url": base + "/webhook/mock-receiver"})
        print("7. webhook outbox delivered to mock receiver:", r)
        _, r = call(base, "GET", "/api/v1/events?status=pending")
        print("8. pending events left:", len(r["items"]))
    finally:
        srv.shutdown(); srv.server_close(); tmp.cleanup()

if __name__ == "__main__":
    main()
