#!/usr/bin/env python3
"""ClawHunt 1806 demo: rider-recruiting workbench & business service.

Python standard library only (sqlite3 + http.server). Synthetic data only.
Run:  python3 app.py            # http://127.0.0.1:1806/
Env:  PORT, DB_PATH, WEBHOOK_SECRET, OPERATOR_NAME, OPERATOR_ID
"""
import csv, hashlib, hmac, html, io, json, math, os, re, sqlite3, threading, urllib.request, uuid
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

STATUSES = ["new", "collecting", "complete", "booked", "interviewed", "hired", "rejected", "manual"]
TRANSITIONS = {
    "new": {"collecting", "rejected", "manual"},
    "collecting": {"complete", "rejected", "manual"},
    "complete": {"booked", "rejected", "manual"},
    "booked": {"interviewed", "complete", "rejected", "manual"},
    "interviewed": {"hired", "rejected", "manual"},
    "hired": set(),
    "rejected": set(),
    "manual": {"collecting", "complete", "booked", "rejected"},
}
CANDIDATE_FIELDS = ["id", "name_token", "phone_token", "birth_ym", "area_text", "job_type",
                    "has_ebike", "start_text", "experience_text", "health_cert",
                    "source_channel", "station_id", "status"]
EDITABLE = ["birth_ym", "area_text", "job_type", "has_ebike", "start_text",
            "experience_text", "health_cert", "source_channel", "station_id"]
RECRUITERS = ["recruiter-a", "recruiter-b", "recruiter-c"]
OPERATOR = (os.environ.get("OPERATOR_NAME", "张三"), os.environ.get("OPERATOR_ID", "HR001"))
SECRET = os.environ.get("WEBHOOK_SECRET", "demo-webhook-secret")


class ApiError(Exception):
    def __init__(self, code, message, status=400):
        super().__init__(message); self.code, self.message, self.status = code, message, status


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def synthetic_phone(token):
    digits = "".join(str(int(c, 16) % 10) for c in hashlib.sha256(token.encode()).hexdigest()[:8])
    return "138" + digits


def mask_phone(phone):
    return phone[:3] + "****" + phone[-4:] if len(phone) >= 7 else "***"


def haversine_km(lat1, lng1, lat2, lng2):
    p = math.pi / 180
    a = 0.5 - math.cos((lat2 - lat1) * p) / 2 + math.cos(lat1 * p) * math.cos(lat2 * p) * (1 - math.cos((lng2 - lng1) * p)) / 2
    return round(12742 * math.asin(math.sqrt(a)), 2)


def sign(secret, body: bytes):
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def prescreen(c, today=None):
    """Qualification pre-screen suggestion (advisory only, never auto-rejects)."""
    today = today or date.today(); reasons, score = [], 0
    if c.get("has_ebike"): score += 30; reasons.append("有电动车")
    else: reasons.append("无电动车，需确认车辆方案")
    if str(c.get("health_cert", "")).lower() in ("valid", "yes", "true", "有", "有效"):
        score += 30; reasons.append("健康证有效")
    else: reasons.append("健康证缺失/待核验")
    try:
        y, m = map(int, str(c["birth_ym"]).split("-")[:2])
        age = today.year - y - (1 if today.month < m else 0)
        if 18 <= age <= 55: score += 25; reasons.append(f"年龄 {age} 在 18-55")
        else: reasons.append(f"年龄 {age} 不在 18-55")
    except Exception:
        reasons.append("出生年月缺失/格式异常")
    if c.get("experience_text"): score += 15; reasons.append("有经验描述")
    else: reasons.append("无经验描述")
    level = "pass" if score >= 70 else ("review" if score >= 40 else "not_recommended")
    return {"suggestion": level, "score": score, "reasons": reasons}


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS stations(id INTEGER PRIMARY KEY, name TEXT, area_text TEXT, lat REAL, lng REAL, address TEXT);
CREATE TABLE IF NOT EXISTS quotas(id INTEGER PRIMARY KEY, station_id INTEGER REFERENCES stations(id),
  slot_date TEXT, slot_time TEXT, capacity INTEGER, booked_count INTEGER DEFAULT 0,
  UNIQUE(station_id, slot_date, slot_time));
CREATE TABLE IF NOT EXISTS candidates(id INTEGER PRIMARY KEY, name_token TEXT, phone_token TEXT UNIQUE,
  phone_masked TEXT, birth_ym TEXT, area_text TEXT, job_type TEXT, has_ebike INTEGER DEFAULT 0,
  start_text TEXT, experience_text TEXT, health_cert TEXT, source_channel TEXT,
  station_id INTEGER, status TEXT DEFAULT 'new', created_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS leads(id INTEGER PRIMARY KEY, name_token TEXT, phone_token TEXT UNIQUE,
  area_text TEXT, source_channel TEXT, station_id INTEGER, assigned_to TEXT,
  allocation_rule TEXT, candidate_id INTEGER, created_at TEXT);
CREATE TABLE IF NOT EXISTS bookings(id INTEGER PRIMARY KEY, candidate_id INTEGER, station_id INTEGER,
  quota_id INTEGER, status TEXT DEFAULT 'active', created_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS audit_logs(id INTEGER PRIMARY KEY, candidate_id INTEGER, field TEXT,
  old_value TEXT, new_value TEXT, actor TEXT, reason TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, type TEXT, aggregate_id TEXT, payload TEXT,
  status TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0, last_error TEXT,
  created_at TEXT, delivered_at TEXT);
CREATE TABLE IF NOT EXISTS vault(token TEXT PRIMARY KEY, plaintext TEXT, kind TEXT);
CREATE TABLE IF NOT EXISTS processed_webhooks(idempotency_key TEXT PRIMARY KEY, processed_at TEXT);
"""


class Store:
    def __init__(self, path=":memory:", seed=False):
        self.path = path
        self._mem = None
        if path == ":memory:":
            self._mem = self._connect()
            self._mem.executescript(SCHEMA); self._mem.commit()
            self._lock = threading.RLock()
        else:
            c = self._connect(); c.executescript(SCHEMA); c.commit(); c.close()
            self._lock = None
        if seed:
            self.seed()

    def _connect(self):
        c = sqlite3.connect(self.path, timeout=10, isolation_level=None,
                            check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA busy_timeout=10000")
        if self.path != ":memory:":
            c.execute("PRAGMA journal_mode=WAL")
        return c

    def conn(self):
        return self._mem if self._mem is not None else self._connect()

    def _close(self, c):
        if c is not self._mem:
            c.close()

    # -- helpers ---------------------------------------------------------
    def _event(self, c, typ, agg, payload):
        eid = str(uuid.uuid4())
        c.execute("INSERT INTO events(id,type,aggregate_id,payload,created_at) VALUES(?,?,?,?,?)",
                  (eid, typ, str(agg), json.dumps(payload, ensure_ascii=False), now()))
        return eid

    def _audit(self, c, cid, field, old, new, actor, reason=""):
        c.execute("INSERT INTO audit_logs(candidate_id,field,old_value,new_value,actor,reason,created_at)"
                  " VALUES(?,?,?,?,?,?,?)", (cid, field, str(old), str(new), actor, reason, now()))

    def _counter(self, c, key):
        row = c.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
        n = int(row[0]) if row else 0
        c.execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                  (key, str(n + 1)))
        return n

    @staticmethod
    def _cand(row):
        d = {k: row[k] for k in CANDIDATE_FIELDS}
        d["has_ebike"] = bool(d["has_ebike"]); d["phone_masked"] = row["phone_masked"]
        d["created_at"], d["updated_at"] = row["created_at"], row["updated_at"]
        return d

    def seed(self):
        c = self.conn()
        try:
            if c.execute("SELECT COUNT(*) FROM stations").fetchone()[0]:
                return
            c.execute("BEGIN IMMEDIATE")
            stations = [("南山站", "南山", 22.533, 113.930, "合成地址 A"),
                        ("福田站", "福田", 22.541, 114.057, "合成地址 B"),
                        ("龙岗站", "龙岗", 22.720, 114.247, "合成地址 C")]
            for s in stations:
                c.execute("INSERT INTO stations(name,area_text,lat,lng,address) VALUES(?,?,?,?,?)", s)
            d1 = (date.today() + timedelta(days=1)).isoformat()
            d2 = (date.today() + timedelta(days=2)).isoformat()
            for sid in (1, 2, 3):
                for d, t, cap in [(d1, "09:00", 5), (d1, "14:00", 5), (d2, "09:00", 8)]:
                    c.execute("INSERT INTO quotas(station_id,slot_date,slot_time,capacity) VALUES(?,?,?,?)",
                              (sid, d, t, cap))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK"); raise
        finally:
            self._close(c)
        for i in range(1, 7):
            self.create_candidate({
                "name_token": f"tok_name_demo{i}", "phone_token": f"tok_phone_demo{i:04d}",
                "birth_ym": "1998-05", "area_text": ["南山", "福田", "龙岗"][i % 3],
                "job_type": "rider", "has_ebike": i % 2 == 0, "start_text": "immediate",
                "experience_text": "2 years delivery (synthetic)", "health_cert": "valid",
                "source_channel": "demo", "station_id": (i % 3) + 1})

    # -- stations / quotas ------------------------------------------------
    def create_station(self, d):
        c = self.conn()
        try:
            cur = c.execute("INSERT INTO stations(name,area_text,lat,lng,address) VALUES(?,?,?,?,?)",
                            (d["name"], d.get("area_text", ""), float(d["lat"]), float(d["lng"]), d.get("address", "")))
            return self.get_station(cur.lastrowid)
        finally: self._close(c)

    def get_station(self, sid):
        c = self.conn()
        try:
            r = c.execute("SELECT * FROM stations WHERE id=?", (sid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "station not found", 404)
            return dict(r)
        finally: self._close(c)

    def list_stations(self):
        c = self.conn()
        try: return [dict(r) for r in c.execute("SELECT * FROM stations ORDER BY id")]
        finally: self._close(c)

    def create_quota(self, d):
        if int(d["capacity"]) < 0: raise ApiError("VALIDATION", "capacity must be >= 0")
        c = self.conn()
        try:
            self.get_station(int(d["station_id"]))
            cur = c.execute("INSERT INTO quotas(station_id,slot_date,slot_time,capacity) VALUES(?,?,?,?)",
                            (int(d["station_id"]), d["slot_date"], d["slot_time"], int(d["capacity"])))
            return self.get_quota(cur.lastrowid)
        except sqlite3.IntegrityError:
            raise ApiError("CONFLICT", "quota slot already exists", 409)
        finally: self._close(c)

    def get_quota(self, qid):
        c = self.conn()
        try:
            r = c.execute("SELECT *, capacity-booked_count AS remaining FROM quotas WHERE id=?", (qid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "quota not found", 404)
            return dict(r)
        finally: self._close(c)

    def list_quotas(self, station_id=None):
        c = self.conn()
        try:
            q = "SELECT *, capacity-booked_count AS remaining FROM quotas"
            args = ()
            if station_id: q += " WHERE station_id=?"; args = (int(station_id),)
            return [dict(r) for r in c.execute(q + " ORDER BY slot_date,slot_time", args)]
        finally: self._close(c)

    def update_quota_capacity(self, qid, capacity):
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT * FROM quotas WHERE id=?", (qid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "quota not found", 404)
            if int(capacity) < r["booked_count"]:
                raise ApiError("VALIDATION", "capacity below booked_count")
            c.execute("UPDATE quotas SET capacity=? WHERE id=?", (int(capacity), qid))
            c.execute("COMMIT")
            return self.get_quota(qid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    def recommend_stations(self, lat, lng, slot_date=None):
        slot_date = slot_date or (date.today() + timedelta(days=1)).isoformat()
        out = []
        for s in self.list_stations():
            slots = [q for q in self.list_quotas(s["id"]) if q["slot_date"] == slot_date]
            remaining = sum(max(0, q["remaining"]) for q in slots)
            out.append({**s, "distance_km": haversine_km(lat, lng, s["lat"], s["lng"]),
                        "slot_date": slot_date, "remaining": remaining,
                        "slots": [{"quota_id": q["id"], "slot_time": q["slot_time"],
                                   "remaining": max(0, q["remaining"])} for q in slots]})
        out.sort(key=lambda x: (x["remaining"] == 0, x["distance_km"], -x["remaining"]))
        return out

    # -- candidates --------------------------------------------------------
    def create_candidate(self, d):
        for f in ("name_token", "phone_token"):
            if not d.get(f): raise ApiError("VALIDATION", f"{f} required")
        status = d.get("status", "new")
        if status not in STATUSES: raise ApiError("VALIDATION", f"unknown status {status}")
        phone = d.get("phone") or synthetic_phone(d["phone_token"])  # vault mock enrolment
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute("INSERT OR IGNORE INTO vault(token,plaintext,kind) VALUES(?,?, 'phone')",
                      (d["phone_token"], phone))
            cur = c.execute(
                "INSERT INTO candidates(name_token,phone_token,phone_masked,birth_ym,area_text,job_type,"
                "has_ebike,start_text,experience_text,health_cert,source_channel,station_id,status,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (d["name_token"], d["phone_token"], mask_phone(phone), d.get("birth_ym", ""),
                 d.get("area_text", ""), d.get("job_type", "rider"), 1 if d.get("has_ebike") else 0,
                 d.get("start_text", ""), d.get("experience_text", ""), d.get("health_cert", ""),
                 d.get("source_channel", ""), d.get("station_id"), status, now(), now()))
            cid = cur.lastrowid
            self._event(c, "candidate.created", cid, {"candidate_id": cid, "status": status})
            c.execute("COMMIT")
            return self.get_candidate(cid)
        except sqlite3.IntegrityError:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise ApiError("DUPLICATE", "phone_token already exists", 409)
        finally: self._close(c)

    def get_candidate(self, cid):
        c = self.conn()
        try:
            r = c.execute("SELECT * FROM candidates WHERE id=?", (cid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "candidate not found", 404)
            return self._cand(r)
        finally: self._close(c)

    def list_candidates(self, status=None, q=None, station_id=None):
        sql, args = "SELECT * FROM candidates WHERE 1=1", []
        if status: sql += " AND status=?"; args.append(status)
        if station_id: sql += " AND station_id=?"; args.append(int(station_id))
        if q:
            sql += " AND (name_token LIKE ? OR phone_token LIKE ? OR phone_masked LIKE ? OR area_text LIKE ?)"
            args += [f"%{q}%"] * 4
        c = self.conn()
        try: return [self._cand(r) for r in c.execute(sql + " ORDER BY id", args)]
        finally: self._close(c)

    def patch_candidate(self, cid, changes, actor="system", reason=""):
        bad = set(changes) - set(EDITABLE)
        if bad: raise ApiError("VALIDATION", f"fields not editable: {sorted(bad)}")
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT * FROM candidates WHERE id=?", (cid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "candidate not found", 404)
            for k, v in changes.items():
                nv = (1 if v else 0) if k == "has_ebike" else v
                if str(r[k]) != str(nv):
                    c.execute(f"UPDATE candidates SET {k}=?, updated_at=? WHERE id=?", (nv, now(), cid))
                    self._audit(c, cid, k, r[k], nv, actor, reason)
            c.execute("COMMIT")
            return self.get_candidate(cid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    def audit_trail(self, cid):
        c = self.conn()
        try:
            return [dict(r) for r in c.execute(
                "SELECT * FROM audit_logs WHERE candidate_id=? ORDER BY id", (cid,))]
        finally: self._close(c)

    def transition(self, cid, to_status, actor="system", reason=""):
        if to_status not in STATUSES: raise ApiError("VALIDATION", f"unknown status {to_status}")
        if to_status in ("rejected", "manual") and not str(reason).strip():
            raise ApiError("REASON_REQUIRED", "reason required for rejected/manual")
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT * FROM candidates WHERE id=?", (cid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "candidate not found", 404)
            frm = r["status"]
            if to_status not in TRANSITIONS[frm]:
                raise ApiError("ILLEGAL_TRANSITION", f"{frm} -> {to_status} not allowed", 409)
            c.execute("UPDATE candidates SET status=?, updated_at=? WHERE id=?", (to_status, now(), cid))
            self._audit(c, cid, "status", frm, to_status, actor, reason)
            self._event(c, "candidate.status_changed", cid,
                        {"candidate_id": cid, "from": frm, "to": to_status, "reason": reason})
            c.execute("COMMIT")
            return self.get_candidate(cid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    def action(self, cid, action, actor="system", reason=""):
        """Workbench operations; every one requires a reason."""
        if not str(reason).strip():
            raise ApiError("REASON_REQUIRED", "reason required for this operation")
        mapping = {"confirm_interview": "interviewed", "transfer_manual": "manual",
                   "mark_unsuitable": "rejected"}
        if action not in mapping: raise ApiError("VALIDATION", f"unknown action {action}")
        return self.transition(cid, mapping[action], actor=actor, reason=reason)

    def reveal_phone(self, cid, actor="system", reason=""):
        """Vault mock detokenize: reason required, audited, returned once, never stored in candidate view."""
        if not str(reason).strip():
            raise ApiError("REASON_REQUIRED", "reason required to reveal phone")
        cand = self.get_candidate(cid)
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT plaintext FROM vault WHERE token=?", (cand["phone_token"],)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "vault token not found", 404)
            self._audit(c, cid, "phone_revealed", cand["phone_masked"], "detokenized-once", actor, reason)
            self._event(c, "candidate.phone_revealed", cid, {"candidate_id": cid, "actor": actor})
            c.execute("COMMIT")
            return {"candidate_id": cid, "phone": r[0], "shown_once": True}
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    # -- leads import + allocation -----------------------------------------
    def _allocate(self, c, row):
        stations = [dict(r) for r in c.execute("SELECT * FROM stations ORDER BY id")]
        assigned = RECRUITERS[self._counter(c, "rr_recruiter") % len(RECRUITERS)]
        if row.get("station_id"):
            return int(row["station_id"]), assigned, "explicit_station"
        for s in stations:
            if row.get("area_text") and s["area_text"] == row["area_text"]:
                return s["id"], assigned, "area_match"
        if stations:
            return stations[self._counter(c, "rr_station") % len(stations)]["id"], assigned, "round_robin"
        return None, assigned, "round_robin"

    def import_leads_csv(self, text):
        rows = list(csv.DictReader(io.StringIO(text)))
        inserted = duplicates = 0; rules = {}
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            for row in rows:
                token = (row.get("phone_token") or "").strip()
                if not token:
                    duplicates += 1; continue
                if c.execute("SELECT 1 FROM leads WHERE phone_token=?", (token,)).fetchone() or \
                   c.execute("SELECT 1 FROM candidates WHERE phone_token=?", (token,)).fetchone():
                    duplicates += 1; continue
                sid, assigned, rule = self._allocate(c, row)
                rules[rule] = rules.get(rule, 0) + 1
                row = {**row, "station_id": sid}
                phone = synthetic_phone(token)
                c.execute("INSERT OR IGNORE INTO vault(token,plaintext,kind) VALUES(?,?, 'phone')", (token, phone))
                cur = c.execute(
                    "INSERT INTO candidates(name_token,phone_token,phone_masked,birth_ym,area_text,job_type,"
                    "has_ebike,start_text,experience_text,health_cert,source_channel,station_id,status,created_at,updated_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'new',?,?)",
                    (row.get("name_token", ""), token, mask_phone(phone), row.get("birth_ym", ""),
                     row.get("area_text", ""), row.get("job_type", "rider"),
                     1 if str(row.get("has_ebike", "")).lower() in ("1", "true", "yes") else 0,
                     row.get("start_text", ""), row.get("experience_text", ""), row.get("health_cert", ""),
                     row.get("source_channel", "csv_import"), sid, now(), now()))
                cid = cur.lastrowid
                c.execute("INSERT INTO leads(name_token,phone_token,area_text,source_channel,station_id,"
                          "assigned_to,allocation_rule,candidate_id,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                          (row.get("name_token", ""), token, row.get("area_text", ""),
                           row.get("source_channel", "csv_import"), sid, assigned, rule, cid, now()))
                self._event(c, "lead.imported", cid, {"candidate_id": cid, "station_id": sid,
                                                      "assigned_to": assigned, "rule": rule})
                inserted += 1
            c.execute("COMMIT")
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)
        return {"total": len(rows), "inserted": inserted, "duplicates": duplicates,
                "allocation_rules": rules}

    def list_leads(self):
        c = self.conn()
        try: return [dict(r) for r in c.execute("SELECT * FROM leads ORDER BY id")]
        finally: self._close(c)

    # -- bookings (transactional quota) -------------------------------------
    def book(self, candidate_id, quota_id, actor="system"):
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")  # serializes writers: no oversell
            cand = c.execute("SELECT * FROM candidates WHERE id=?", (candidate_id,)).fetchone()
            if not cand: raise ApiError("NOT_FOUND", "candidate not found", 404)
            q = c.execute("SELECT * FROM quotas WHERE id=?", (quota_id,)).fetchone()
            if not q: raise ApiError("NOT_FOUND", "quota not found", 404)
            if cand["status"] not in ("complete", "manual"):
                raise ApiError("ILLEGAL_TRANSITION", f"cannot book from {cand['status']}", 409)
            if c.execute("SELECT 1 FROM bookings WHERE candidate_id=? AND status='active'",
                         (candidate_id,)).fetchone():
                raise ApiError("CONFLICT", "candidate already has active booking", 409)
            if q["booked_count"] >= q["capacity"]:
                raise ApiError("QUOTA_FULL", "quota full", 409)
            c.execute("UPDATE quotas SET booked_count=booked_count+1 WHERE id=? AND booked_count<capacity",
                      (quota_id,))
            cur = c.execute("INSERT INTO bookings(candidate_id,station_id,quota_id,created_at,updated_at)"
                            " VALUES(?,?,?,?,?)", (candidate_id, q["station_id"], quota_id, now(), now()))
            bid = cur.lastrowid
            c.execute("UPDATE candidates SET status='booked', station_id=?, updated_at=? WHERE id=?",
                      (q["station_id"], now(), candidate_id))
            self._audit(c, candidate_id, "status", cand["status"], "booked", actor, f"booking {bid}")
            self._event(c, "booking.created", bid, {"booking_id": bid, "candidate_id": candidate_id,
                                                    "quota_id": quota_id})
            c.execute("COMMIT")
            return self.get_booking(bid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    def get_booking(self, bid):
        c = self.conn()
        try:
            r = c.execute("SELECT b.*, q.slot_date, q.slot_time, s.name AS station_name,"
                          " cd.name_token, cd.phone_masked FROM bookings b"
                          " JOIN quotas q ON q.id=b.quota_id JOIN stations s ON s.id=b.station_id"
                          " JOIN candidates cd ON cd.id=b.candidate_id WHERE b.id=?", (bid,)).fetchone()
            if not r: raise ApiError("NOT_FOUND", "booking not found", 404)
            return dict(r)
        finally: self._close(c)

    def list_bookings(self, status=None):
        c = self.conn()
        try:
            q = ("SELECT b.*, q.slot_date, q.slot_time, s.name AS station_name, cd.name_token,"
                 " cd.phone_masked, cd.status AS candidate_status FROM bookings b"
                 " JOIN quotas q ON q.id=b.quota_id JOIN stations s ON s.id=b.station_id"
                 " JOIN candidates cd ON cd.id=b.candidate_id")
            args = ()
            if status: q += " WHERE b.status=?"; args = (status,)
            return [dict(r) for r in c.execute(q + " ORDER BY q.slot_date,q.slot_time,b.id", args)]
        finally: self._close(c)

    def cancel_booking(self, bid, actor="system", reason=""):
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            b = c.execute("SELECT * FROM bookings WHERE id=?", (bid,)).fetchone()
            if not b: raise ApiError("NOT_FOUND", "booking not found", 404)
            if b["status"] != "active": raise ApiError("CONFLICT", "booking not active", 409)
            c.execute("UPDATE quotas SET booked_count=MAX(0,booked_count-1) WHERE id=?", (b["quota_id"],))
            c.execute("UPDATE bookings SET status='cancelled', updated_at=? WHERE id=?", (now(), bid))
            cand = c.execute("SELECT status FROM candidates WHERE id=?", (b["candidate_id"],)).fetchone()
            if cand and cand[0] == "booked":
                c.execute("UPDATE candidates SET status='complete', updated_at=? WHERE id=?",
                          (now(), b["candidate_id"]))
                self._audit(c, b["candidate_id"], "status", "booked", "complete", actor, reason or "booking cancelled")
            self._event(c, "booking.cancelled", bid, {"booking_id": bid})
            c.execute("COMMIT")
            return self.get_booking(bid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    def reschedule_booking(self, bid, new_quota_id, actor="system"):
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            b = c.execute("SELECT * FROM bookings WHERE id=?", (bid,)).fetchone()
            if not b: raise ApiError("NOT_FOUND", "booking not found", 404)
            if b["status"] != "active": raise ApiError("CONFLICT", "booking not active", 409)
            nq = c.execute("SELECT * FROM quotas WHERE id=?", (new_quota_id,)).fetchone()
            if not nq: raise ApiError("NOT_FOUND", "quota not found", 404)
            if int(new_quota_id) != b["quota_id"]:
                if nq["booked_count"] >= nq["capacity"]:
                    raise ApiError("QUOTA_FULL", "target quota full", 409)
                c.execute("UPDATE quotas SET booked_count=MAX(0,booked_count-1) WHERE id=?", (b["quota_id"],))
                c.execute("UPDATE quotas SET booked_count=booked_count+1 WHERE id=?", (new_quota_id,))
                c.execute("UPDATE bookings SET quota_id=?, station_id=?, updated_at=? WHERE id=?",
                          (new_quota_id, nq["station_id"], now(), bid))
                self._audit(c, b["candidate_id"], "booking_quota", b["quota_id"], new_quota_id, actor, "reschedule")
                self._event(c, "booking.rescheduled", bid, {"booking_id": bid, "quota_id": new_quota_id})
            c.execute("COMMIT")
            return self.get_booking(bid)
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)

    # -- outbox / webhook ----------------------------------------------------
    def list_events(self, status=None):
        c = self.conn()
        try:
            q, args = "SELECT * FROM events", ()
            if status: q += " WHERE status=?"; args = (status,)
            return [dict(r) for r in c.execute(q + " ORDER BY created_at,id", args)]
        finally: self._close(c)

    def deliver_outbox(self, url, secret=SECRET, max_attempts=3, opener=None):
        """Deliver pending events; failures stay pending for retry until max_attempts."""
        opener = opener or (lambda req: urllib.request.urlopen(req, timeout=5))
        delivered = failed = 0
        for ev in self.list_events("pending"):
            body = json.dumps({"id": ev["id"], "type": ev["type"],
                               "aggregate_id": ev["aggregate_id"],
                               "payload": json.loads(ev["payload"])}, ensure_ascii=False).encode()
            req = urllib.request.Request(url, data=body, method="POST", headers={
                "Content-Type": "application/json", "X-Signature": sign(secret, body),
                "X-Idempotency-Key": ev["id"]})
            c = self.conn()
            try:
                with opener(req) as resp:
                    if not (200 <= resp.status < 300):
                        raise RuntimeError(f"HTTP {resp.status}")
                c.execute("UPDATE events SET status='delivered', attempts=attempts+1, delivered_at=? WHERE id=?",
                          (now(), ev["id"])); delivered += 1
            except Exception as e:
                attempts = ev["attempts"] + 1
                status = "failed" if attempts >= max_attempts else "pending"
                c.execute("UPDATE events SET status=?, attempts=?, last_error=? WHERE id=?",
                          (status, attempts, str(e)[:200], ev["id"])); failed += 1
            finally: self._close(c)
        return {"delivered": delivered, "failed_or_retrying": failed}

    def process_webhook(self, body: bytes, signature, idempotency_key, secret=SECRET, handler=None):
        """Receiver side (mock): verify HMAC, dedupe by idempotency key."""
        if not hmac.compare_digest(signature or "", sign(secret, body)):
            raise ApiError("BAD_SIGNATURE", "webhook signature mismatch", 401)
        payload = json.loads(body)
        key = idempotency_key or payload.get("id")
        c = self.conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            if c.execute("SELECT 1 FROM processed_webhooks WHERE idempotency_key=?", (key,)).fetchone():
                c.execute("COMMIT")
                return {"status": "duplicate", "processed": False}
            c.execute("INSERT INTO processed_webhooks VALUES(?,?)", (key, now()))
            c.execute("COMMIT")
        except Exception:
            try: c.execute("ROLLBACK")
            except Exception: pass
            raise
        finally: self._close(c)
        if handler: handler(payload)
        return {"status": "processed", "processed": True}


# -- HTTP layer ---------------------------------------------------------------
def esc(x): return html.escape(str(x if x is not None else ""))

def watermark():
    return (f'<div style="position:fixed;inset:0;pointer-events:none;display:flex;'
            f'align-items:center;justify-content:center;opacity:.13;font-size:42px;'
            f'transform:rotate(-18deg);z-index:9">{esc(OPERATOR[0])} · {esc(OPERATOR[1])} · {date.today().isoformat()}</div>')

def page(title, body):
    return (f"<!doctype html><html lang=zh><head><meta charset=utf-8><title>{esc(title)}</title>"
            "<style>body{font-family:sans-serif;margin:24px}table{border-collapse:collapse}"
            "td,th{border:1px solid #ccc;padding:6px 10px}nav a{margin-right:14px}</style></head><body>"
            f"{watermark()}<nav><a href='/'>候选人</a><a href='/interviews'>面试日程</a>"
            f"<a href='/stations'>站点名额</a></nav><h1>{esc(title)}</h1>{body}</body></html>")


class Handler(BaseHTTPRequestHandler):
    store = None
    def log_message(self, *a): pass

    def _send(self, status, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else body.encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data))); self.end_headers()
        self.wfile.write(data)

    def _json(self, status, obj): self._send(status, json.dumps(obj, ensure_ascii=False))
    def _err(self, e): self._json(e.status, {"code": e.code, "message": e.message})

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def _data(self):
        raw = self._body()
        if "application/x-www-form-urlencoded" in (self.headers.get("Content-Type") or ""):
            return {k: v[0] for k, v in parse_qs(raw.decode()).items()}, raw
        if raw and "text/csv" not in (self.headers.get("Content-Type") or ""):
            try: return json.loads(raw), raw
            except Exception: raise ApiError("VALIDATION", "invalid JSON body")
        return {}, raw

    def do_GET(self): self._route("GET")
    def do_POST(self): self._route("POST")
    def do_PATCH(self): self._route("PATCH")

    def _route(self, method):
        u = urlparse(self.path); path, qs = u.path.rstrip("/") or "/", parse_qs(u.query)
        q = lambda k: qs.get(k, [None])[0]
        s = self.store
        try:
            # ---- HTML workbench ----
            if method == "GET" and path == "/":
                rows = s.list_candidates(status=q("status"), q=q("q"), station_id=q("station_id"))
                opts = "".join(f"<option {'selected' if q('status')==st else ''}>{st}</option>" for st in STATUSES)
                trs = "".join(
                    f"<tr><td>{c['id']}</td><td><a href='/candidates/{c['id']}'>{esc(c['name_token'])}</a></td>"
                    f"<td>{esc(c['phone_masked'])}</td><td>{esc(c['area_text'])}</td><td>{esc(c['job_type'])}</td>"
                    f"<td>{esc(c['status'])}</td><td>{esc(c['station_id'])}</td></tr>" for c in rows)
                body = (f"<form><input name=q value='{esc(q('q') or '')}' placeholder='搜索 token/区域/掩码'>"
                        f"<select name=status><option value=''>全部状态</option>{opts}</select>"
                        f"<button>筛选</button></form><p>共 {len(rows)} 人，手机号默认掩码</p>"
                        f"<table><tr><th>ID</th><th>姓名token</th><th>手机号(掩码)</th><th>区域</th>"
                        f"<th>工种</th><th>状态</th><th>站点</th></tr>{trs}</table>")
                return self._send(200, page("招聘工作台 · 候选人", body), "text/html")
            m = re.fullmatch(r"/candidates/(\d+)", path)
            if method == "GET" and m:
                c = s.get_candidate(int(m.group(1))); pre = prescreen(c)
                fields = "".join(
                    f"<label>{f} <input name={f} value='{esc(c[f])}'></label><br>" for f in EDITABLE)
                audit = "".join(f"<li>{esc(a['created_at'])} {esc(a['actor'])} {esc(a['field'])}: "
                                f"{esc(a['old_value'])} → {esc(a['new_value'])} ({esc(a['reason'])})</li>"
                                for a in s.audit_trail(c["id"]))
                body = (f"<p>{esc(c['name_token'])} · {esc(c['phone_masked'])} · 状态 {esc(c['status'])}</p>"
                        f"<p>资格初筛建议：<b>{esc(pre['suggestion'])}</b> ({pre['score']}) "
                        f"{esc('；'.join(pre['reasons']))}</p>"
                        f"<form method=post action='/candidates/{c['id']}/edit'>{fields}"
                        f"<input name=reason placeholder='修改理由'><button>保存(留痕)</button></form>"
                        f"<form method=post action='/candidates/{c['id']}/action'>"
                        "<select name=action><option value=confirm_interview>确认面试</option>"
                        "<option value=transfer_manual>转人工</option>"
                        "<option value=mark_unsuitable>标记不合适</option></select>"
                        "<input name=reason placeholder='理由(必填)'><button>执行</button></form>"
                        f"<form method=post action='/candidates/{c['id']}/reveal-phone'>"
                        "<input name=reason placeholder='查看完整手机号理由(必填)'>"
                        "<button>经保险箱查看一次</button></form>"
                        f"<h2>操作留痕</h2><ul>{audit}</ul>")
                return self._send(200, page(f"候选人 {c['id']}", body), "text/html")
            m = re.fullmatch(r"/candidates/(\d+)/(edit|action|reveal-phone)", path)
            if method == "POST" and m:
                cid, kind = int(m.group(1)), m.group(2); d, _ = self._data()
                actor = f"{OPERATOR[0]}({OPERATOR[1]})"
                if kind == "edit":
                    changes = {k: d[k] for k in EDITABLE if k in d}
                    if "has_ebike" in changes:
                        changes["has_ebike"] = str(changes["has_ebike"]).lower() in ("1", "true", "yes")
                    if changes.get("station_id") not in (None, ""):
                        changes["station_id"] = int(changes["station_id"])
                    s.patch_candidate(cid, changes, actor=actor, reason=d.get("reason", ""))
                    return self._send(200, page("已保存", f"<p>已保存并留痕。<a href='/candidates/{cid}'>返回详情</a></p>"), "text/html")
                if kind == "action":
                    s.action(cid, d.get("action", ""), actor=actor, reason=d.get("reason", ""))
                    return self._send(200, page("已执行", f"<p>操作完成。<a href='/candidates/{cid}'>返回详情</a></p>"), "text/html")
                r = s.reveal_phone(cid, actor=actor, reason=d.get("reason", ""))
                return self._send(200, page("完整手机号(仅显示一次)",
                    f"<p>{esc(r['phone'])}</p><p>离开本页即不再显示；再次查看需重新填写理由。</p>"), "text/html")
            if method == "GET" and path == "/interviews":
                trs = "".join(f"<tr><td>{esc(b['slot_date'])} {esc(b['slot_time'])}</td>"
                              f"<td>{esc(b['station_name'])}</td><td>{esc(b['name_token'])}</td>"
                              f"<td>{esc(b['phone_masked'])}</td><td>{esc(b['status'])}</td>"
                              f"<td>{esc(b['candidate_status'])}</td></tr>" for b in s.list_bookings())
                return self._send(200, page("面试日程",
                    f"<table><tr><th>时间</th><th>站点</th><th>候选人</th><th>手机号(掩码)</th>"
                    f"<th>预约状态</th><th>候选人状态</th></tr>{trs}</table>"), "text/html")
            if method == "GET" and path == "/stations":
                names = {st["id"]: st["name"] for st in s.list_stations()}
                trs = "".join(f"<tr><td>{esc(names.get(x['station_id']))}</td><td>{esc(x['slot_date'])}</td>"
                              f"<td>{esc(x['slot_time'])}</td><td>{x['capacity']}</td><td>{x['booked_count']}</td>"
                              f"<td>{x['remaining']}</td><td><form method=post action='/stations/quotas/{x['id']}'>"
                              f"<input name=capacity size=3 value='{x['capacity']}'><button>调整名额</button></form></td></tr>"
                              for x in s.list_quotas())
                opts = "".join(f"<option value={st['id']}>{esc(st['name'])}</option>" for st in s.list_stations())
                body = (f"<table><tr><th>站点</th><th>日期</th><th>时段</th><th>名额</th><th>已约</th><th>剩余</th><th></th></tr>{trs}</table>"
                        f"<form method=post action='/stations/quotas'><select name=station_id>{opts}</select>"
                        "<input name=slot_date type=date><input name=slot_time placeholder='09:00'>"
                        "<input name=capacity placeholder='名额'><button>新增名额</button></form>")
                return self._send(200, page("站点名额管理", body), "text/html")
            if method == "POST" and path == "/stations/quotas":
                d, _ = self._data(); s.create_quota(d)
                return self._send(200, page("已新增", "<p><a href='/stations'>返回</a></p>"), "text/html")
            m = re.fullmatch(r"/stations/quotas/(\d+)", path)
            if method == "POST" and m:
                d, _ = self._data(); s.update_quota_capacity(int(m.group(1)), int(d["capacity"]))
                return self._send(200, page("已调整", "<p><a href='/stations'>返回</a></p>"), "text/html")

            # ---- webhook mock receiver ----
            if method == "POST" and path == "/webhook/mock-receiver":
                raw = self._body()
                r = s.process_webhook(raw, self.headers.get("X-Signature"),
                                      self.headers.get("X-Idempotency-Key"))
                return self._json(200, r)

            # ---- JSON API ----
            if path == "/api/v1/health" and method == "GET":
                return self._json(200, {"status": "ok"})
            if path == "/api/v1/candidates" and method == "GET":
                return self._json(200, {"items": s.list_candidates(q("status"), q("q"), q("station_id"))})
            if path == "/api/v1/candidates" and method == "POST":
                d, _ = self._data(); return self._json(201, s.create_candidate(d))
            m = re.fullmatch(r"/api/v1/candidates/(\d+)", path)
            if m and method == "GET": return self._json(200, s.get_candidate(int(m.group(1))))
            if m and method == "PATCH":
                d, _ = self._data()
                return self._json(200, s.patch_candidate(int(m.group(1)), d.get("changes", d),
                                  actor=d.get("actor", "api"), reason=d.get("reason", "")))
            m = re.fullmatch(r"/api/v1/candidates/(\d+)/(transition|actions|reveal-phone|prescreen|audit)", path)
            if m:
                cid, kind = int(m.group(1)), m.group(2)
                if kind == "prescreen" and method == "GET":
                    return self._json(200, prescreen(s.get_candidate(cid)))
                if kind == "audit" and method == "GET":
                    return self._json(200, {"items": s.audit_trail(cid)})
                d, _ = self._data()
                if kind == "transition":
                    return self._json(200, s.transition(cid, d.get("to_status", ""),
                                      d.get("actor", "api"), d.get("reason", "")))
                if kind == "actions":
                    return self._json(200, s.action(cid, d.get("action", ""),
                                      d.get("actor", "api"), d.get("reason", "")))
                if kind == "reveal-phone":
                    return self._json(200, s.reveal_phone(cid, d.get("actor", "api"), d.get("reason", "")))
            if path == "/api/v1/leads/import" and method == "POST":
                d, raw = self._data()
                text = d.get("csv") if isinstance(d, dict) and d.get("csv") else raw.decode()
                return self._json(200, s.import_leads_csv(text))
            if path == "/api/v1/leads" and method == "GET":
                return self._json(200, {"items": s.list_leads()})
            if path == "/api/v1/stations" and method == "GET":
                return self._json(200, {"items": s.list_stations()})
            if path == "/api/v1/stations" and method == "POST":
                d, _ = self._data(); return self._json(201, s.create_station(d))
            if path == "/api/v1/stations/recommend" and method == "GET":
                return self._json(200, {"items": s.recommend_stations(
                    float(q("lat")), float(q("lng")), q("date"))})
            if path == "/api/v1/quotas" and method == "GET":
                return self._json(200, {"items": s.list_quotas(q("station_id"))})
            if path == "/api/v1/quotas" and method == "POST":
                d, _ = self._data(); return self._json(201, s.create_quota(d))
            m = re.fullmatch(r"/api/v1/quotas/(\d+)", path)
            if m and method == "PATCH":
                d, _ = self._data()
                return self._json(200, s.update_quota_capacity(int(m.group(1)), d["capacity"]))
            if path == "/api/v1/bookings" and method == "GET":
                return self._json(200, {"items": s.list_bookings(q("status"))})
            if path == "/api/v1/bookings" and method == "POST":
                d, _ = self._data()
                return self._json(201, s.book(int(d["candidate_id"]), int(d["quota_id"]), d.get("actor", "api")))
            m = re.fullmatch(r"/api/v1/bookings/(\d+)/(cancel|reschedule)", path)
            if m and method == "POST":
                d, _ = self._data()
                if m.group(2) == "cancel":
                    return self._json(200, s.cancel_booking(int(m.group(1)), d.get("actor", "api"), d.get("reason", "")))
                return self._json(200, s.reschedule_booking(int(m.group(1)), int(d["new_quota_id"]), d.get("actor", "api")))
            if path == "/api/v1/interviews" and method == "GET":
                return self._json(200, {"items": s.list_bookings(q("status") or "active")})
            if path == "/api/v1/events" and method == "GET":
                return self._json(200, {"items": s.list_events(q("status"))})
            if path == "/api/v1/outbox/deliver" and method == "POST":
                d, _ = self._data()
                return self._json(200, s.deliver_outbox(d["url"], d.get("secret", SECRET),
                                  int(d.get("max_attempts", 3))))
            raise ApiError("NOT_FOUND", f"no route {method} {path}", 404)
        except ApiError as e:
            self._err(e)
        except (KeyError, ValueError, TypeError) as e:
            self._err(ApiError("VALIDATION", str(e)))
        except Exception as e:
            self._err(ApiError("INTERNAL", str(e), 500))


def make_server(store, host="127.0.0.1", port=1806):
    handler = type("BoundHandler", (Handler,), {"store": store})
    server_cls = type("Server", (ThreadingHTTPServer,),
                      {"daemon_threads": True, "request_queue_size": 128})
    return server_cls((host, port), handler)


def main():
    port = int(os.environ.get("PORT", "1806"))
    store = Store(os.environ.get("DB_PATH", "demo.db"), seed=True)
    print(f"listening on http://127.0.0.1:{port}/  (workbench)  API /api/v1")
    make_server(store, "0.0.0.0", port).serve_forever()


if __name__ == "__main__":
    main()
