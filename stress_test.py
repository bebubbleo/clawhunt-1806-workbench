#!/usr/bin/env python3
"""Concurrency stress: 50 HTTP booking requests race for the last 5 quota slots.
Prints JSON; exits non-zero unless exactly 5 succeed. Uses a temp DB."""
import json, os, sys, tempfile, threading, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from app import Store, make_server

def main():
    tmp = tempfile.TemporaryDirectory()
    store = Store(os.path.join(tmp.name, "stress.db"), seed=True)
    quota = store.create_quota({"station_id": 1, "slot_date": "2099-01-01",
                                "slot_time": "09:00", "capacity": 5})
    ids = [store.create_candidate({
        "name_token": f"tok_name_s{i}", "phone_token": f"tok_phone_s{i:04d}",
        "birth_ym": "1998-01", "area_text": "南山", "job_type": "rider",
        "has_ebike": True, "health_cert": "valid", "source_channel": "stress",
        "station_id": 1, "status": "complete"})["id"] for i in range(50)]
    srv = make_server(store, "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_address[1]}/api/v1/bookings"
    def attempt(cid):
        req = urllib.request.Request(url, method="POST",
            data=json.dumps({"candidate_id": cid, "quota_id": quota["id"]}).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as r: return r.status
        except urllib.error.HTTPError as e: return e.code
    with ThreadPoolExecutor(max_workers=50) as ex:
        codes = list(ex.map(attempt, ids))
    srv.shutdown(); srv.server_close()
    result = {"attempts": 50, "capacity": 5, "success_201": codes.count(201),
              "quota_full_409": codes.count(409),
              "booked_count": store.get_quota(quota["id"])["booked_count"]}
    print(json.dumps(result))
    tmp.cleanup()
    return 0 if result["success_201"] == 5 and result["booked_count"] == 5 else 1

if __name__ == "__main__":
    raise SystemExit(main())
