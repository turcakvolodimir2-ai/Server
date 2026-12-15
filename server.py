"""AURA FARMING rating server.

Polls the Wargaming Blitz API for the players in nicks.txt (plus anything added
to the players table), computes weekly WN8 and average damage, and serves the
top players as JSON. Only read-only GET endpoints are exposed.

Config (environment variables):
  WG_APP_ID        Wargaming application_id (required)
  WG_HOST          api.wotblitz.eu (default)
  NICKS_FILE       nicks.txt (default: next to this file)
  EXP_FILE         tankexp.json (default: next to this file)
  DB_FILE          rating.db (default: next to this file)
  POLL_BATCH       accounts polled per cycle (default 100)
  POLL_EVERY       seconds between cycles (default 60)
  REQ_DELAY        seconds between API calls (default 0.25)
  RATE_PER_MIN     requests per minute per client IP (default 120)
"""
import json, os, sqlite3, threading, time, datetime as dt
from collections import defaultdict, deque
from zoneinfo import ZoneInfo
import requests
from flask import Flask, jsonify, request

HERE = os.path.dirname(os.path.abspath(__file__))
APP_ID = os.environ.get("WG_APP_ID", "")
HOST = os.environ.get("WG_HOST", "api.wotblitz.eu")
NICKS_FILE = os.environ.get("NICKS_FILE", os.path.join(HERE, "nicks.txt"))
EXP_FILE = os.environ.get("EXP_FILE", os.path.join(HERE, "tankexp.json"))
DB_FILE = os.environ.get("DB_FILE", os.path.join(HERE, "rating.db"))
POLL_BATCH = int(os.environ.get("POLL_BATCH", "100"))
POLL_EVERY = int(os.environ.get("POLL_EVERY", "60"))
REQ_DELAY = float(os.environ.get("REQ_DELAY", "0.25"))
RATE_PER_MIN = int(os.environ.get("RATE_PER_MIN", "120"))
FIELDS = "tank_id,all.battles,all.wins,all.damage_dealt,all.frags,all.survived_battles,all.spotted,all.dropped_capture_points"
BERLIN = ZoneInfo("Europe/Berlin")

app = Flask(__name__)
db_lock = threading.Lock()

# ---------- storage ----------
def db():
    c = sqlite3.connect(DB_FILE, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS players (aid INTEGER PRIMARY KEY, nick TEXT UNIQUE, updated INTEGER);
        CREATE TABLE IF NOT EXISTS pending (nick TEXT PRIMARY KEY, checked INTEGER);
        CREATE TABLE IF NOT EXISTS baseline (period TEXT, aid INTEGER, tank_id INTEGER,
            b REAL, w REAL, d REAL, f REAL, s REAL, c REAL, PRIMARY KEY(period, aid, tank_id));
        CREATE TABLE IF NOT EXISTS results (period TEXT, aid INTEGER, battles REAL, wn8 REAL,
            avg_dmg REAL, updated INTEGER, PRIMARY KEY(period, aid));
        CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
        """)

# ---------- period: Monday 13:00 Europe/Berlin ----------
def period_info(now=None):
    now = now or dt.datetime.now(BERLIN)
    back = now.weekday()
    if back == 0 and now.hour < 13:
        back = 7
    start = (now - dt.timedelta(days=back)).replace(hour=13, minute=0, second=0, microsecond=0)
    return {"key": start.date().isoformat(), "start": start, "end": start + dt.timedelta(days=7)}

# ---------- expected values ----------
with open(EXP_FILE, encoding="utf-8") as f:
    EXP = json.load(f)

def wn8_tank(dl, e):
    b = dl["b"]
    dmg, fr, sp = dl["d"] / b, dl["f"] / b, dl["s"] / b
    de, wr = dl["c"] / b, dl["w"] / b
    exp_def = e["expDef"] if e["expDef"] > 0 else 0.001
    rD, rF, rS = dmg / e["expDmg"], fr / e["expFrag"], sp / e["expSpot"]
    rE, rW = de / exp_def, wr / e["expWinRate"]
    Dc = max(0.0, (rD - 0.22) / 0.78)
    Fc = max(0.0, min(Dc + 0.2, (rF - 0.12) / 0.88))
    Sc = max(0.0, min(Dc + 0.1, (rS - 0.38) / 0.62))
    Ec = max(0.0, min(Dc + 0.1, (rE - 0.10) / 0.90))
    Wc = max(0.0, (rW - 0.71) / 0.29)
    return 980 * Dc + 210 * Dc * Fc + 155 * Fc * Sc + 75 * Ec * Fc + 145 * min(1.8, Wc)

def vals(t):
    a = t.get("all") or {}
    return {"b": a.get("battles", 0) or 0, "w": a.get("wins", 0) or 0, "d": a.get("damage_dealt", 0) or 0,
            "f": a.get("frags", 0) or 0, "s": a.get("spotted", 0) or 0, "c": a.get("dropped_capture_points", 0) or 0}

# ---------- Wargaming API ----------
class ApiError(Exception):
    pass

def wg(path, params):
    params = dict(params, application_id=APP_ID)
    for attempt in range(4):
        r = requests.get(f"https://{HOST}/wotb/{path}", params=params, timeout=12)
        time.sleep(REQ_DELAY)
        j = r.json() if r.content else {}
        if j.get("status") == "ok":
            return j.get("data")
        msg = (j.get("error") or {}).get("message", "")
        if msg == "REQUEST_LIMIT_EXCEEDED":
            time.sleep(2 * (attempt + 1))
            continue
        raise ApiError(msg or "unknown")
    raise ApiError("REQUEST_LIMIT_EXCEEDED")

def resolve_nicks(nicks):
    """Look up account_ids for nicknames (exact match, batches of 20)."""
    found = {}
    for i in range(0, len(nicks), 20):
        chunk = nicks[i:i + 20]
        try:
            data = wg("account/list/", {"search": ",".join(chunk), "type": "exact"}) or []
        except ApiError:
            continue  # keep nothing for this batch; retried next time
        for row in data:
            found[row["nickname"]] = row["account_id"]
    return found

def fetch_tanks(aid):
    data = wg("tanks/stats/", {"account_id": aid, "fields": FIELDS})
    return (data or {}).get(str(aid)) or []

# ---------- background worker ----------
def load_nicks_file():
    if not os.path.exists(NICKS_FILE):
        return []
    with open(NICKS_FILE, encoding="utf-8") as f:
        return [x.strip() for x in f if x.strip()]

def sync_players():
    """Add nicknames from the file that are not yet resolved, retry unresolved ones every 6 hours."""
    now = int(time.time())
    with db_lock, db() as c:
        known = {r["nick"] for r in c.execute("SELECT nick FROM players")}
        checked = {r["nick"]: r["checked"] for r in c.execute("SELECT nick,checked FROM pending")}
    todo = [n for n in load_nicks_file() if n not in known and now - checked.get(n, 0) > 6 * 3600]
    if not todo:
        return
    found = resolve_nicks(todo)
    with db_lock, db() as c:
        for n in todo:
            if n in found:
                aid = found[n]
                c.execute("INSERT OR IGNORE INTO players(aid,nick,updated) VALUES(?,?,0)", (aid, n))
                c.execute("DELETE FROM pending WHERE nick=?", (n,))
            else:
                c.execute("INSERT OR REPLACE INTO pending(nick,checked) VALUES(?,?)", (n, now))

def refresh_nicks_of_known():
    """Pick up nickname changes by account_id (cheap: one call per 100 accounts)."""
    with db_lock, db() as c:
        rows = c.execute("SELECT aid,nick FROM players").fetchall()
    for i in range(0, len(rows), 100):
        chunk = rows[i:i + 100]
        try:
            data = wg("account/info/", {"account_id": ",".join(str(r["aid"]) for r in chunk), "fields": "nickname"}) or {}
        except ApiError:
            continue
        with db_lock, db() as c:
            for r in chunk:
                info = data.get(str(r["aid"]))
                if info and info.get("nickname") and info["nickname"] != r["nick"]:
                    c.execute("UPDATE players SET nick=? WHERE aid=?", (info["nickname"], r["aid"]))

_cursor = 0
def poll_batch():
    global _cursor
    with db_lock, db() as c:
        aids = [r["aid"] for r in c.execute("SELECT aid FROM players ORDER BY aid")]
    if not aids:
        return
    per = period_info()["key"]
    batch = [aids[(_cursor + k) % len(aids)] for k in range(min(POLL_BATCH, len(aids)))]
    _cursor = (_cursor + len(batch)) % len(aids)
    for aid in batch:
        try:
            tanks = fetch_tanks(aid)
        except ApiError:
            continue  # keep last known values; never delete a player on API errors
        now = int(time.time())
        with db_lock, db() as c:
            have = c.execute("SELECT 1 FROM baseline WHERE period=? AND aid=? LIMIT 1", (per, aid)).fetchone()
            if not have:  # first successful poll this period: this is the baseline
                for t in tanks:
                    v = vals(t)
                    c.execute("INSERT OR REPLACE INTO baseline VALUES(?,?,?,?,?,?,?,?,?)",
                              (per, aid, t["tank_id"], v["b"], v["w"], v["d"], v["f"], v["s"], v["c"]))
                c.execute("INSERT OR REPLACE INTO results VALUES(?,?,0,0,0,?)", (per, aid, now))
                continue
            base = {r["tank_id"]: r for r in c.execute("SELECT * FROM baseline WHERE period=? AND aid=?", (per, aid))}
            tot = ws = wb = dsum = 0.0
            for t in tanks:
                v = vals(t)
                bs = base.get(t["tank_id"])
                b0 = dict(b=bs["b"], w=bs["w"], d=bs["d"], f=bs["f"], s=bs["s"], c=bs["c"]) if bs else dict(b=0, w=0, d=0, f=0, s=0, c=0)
                dl = {k: v[k] - b0[k] for k in v}
                if dl["b"] <= 0:
                    continue
                tot += dl["b"]; dsum += dl["d"]
                e = EXP.get(str(t["tank_id"]))
                if e:
                    ws += wn8_tank(dl, e) * dl["b"]; wb += dl["b"]
            c.execute("INSERT OR REPLACE INTO results VALUES(?,?,?,?,?,?)",
                      (per, aid, tot, ws / wb if wb else 0.0, dsum / tot if tot else 0.0, now))

def worker():
    while True:
        try:
            sync_players()
            refresh_nicks_of_known()
            poll_batch()
            with db_lock, db() as c:
                c.execute("INSERT OR REPLACE INTO meta VALUES('last_cycle',?)", (str(int(time.time())),))
        except Exception as ex:  # never let the worker die
            with db_lock, db() as c:
                c.execute("INSERT OR REPLACE INTO meta VALUES('last_error',?)", (str(ex)[:200],))
        time.sleep(POLL_EVERY)

# ---------- HTTP ----------
_hits = defaultdict(deque)
@app.before_request
def rate_limit():
    ip = request.headers.get("CF-Connecting-IP", request.remote_addr)
    now = time.time(); q = _hits[ip]
    while q and now - q[0] > 60: q.popleft()
    if len(q) >= RATE_PER_MIN:
        return jsonify(error="rate_limited"), 429
    q.append(now)

@app.after_request
def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET"
    return resp

@app.get("/api/rating")
def rating():
    mode = "dmg" if request.args.get("mode") == "dmg" else "wn8"
    try:
        limit = max(1, min(100, int(request.args.get("limit", 100))))
    except ValueError:
        limit = 100
    per = period_info()
    with db_lock, db() as c:
        rows = c.execute("""SELECT p.aid, p.nick, r.battles, r.wn8, r.avg_dmg, r.updated
                            FROM players p JOIN results r ON r.aid = p.aid AND r.period = ?
                            WHERE r.battles > 0""", (per["key"],)).fetchall()
        last = c.execute("SELECT v FROM meta WHERE k='last_cycle'").fetchone()
    key = (lambda r: (r["avg_dmg"], r["battles"])) if mode == "dmg" else (lambda r: (r["wn8"], r["battles"]))
    rows = sorted(rows, key=key, reverse=True)[:limit]
    return jsonify(
        mode=mode, period=per["key"],
        period_start=per["start"].isoformat(), period_end=per["end"].isoformat(),
        last_cycle=int(last["v"]) if last else None,
        players=[{"nick": r["nick"], "account_id": r["aid"], "battles": int(r["battles"]),
                  "wn8": round(r["wn8"]), "avg_dmg": round(r["avg_dmg"]), "updated": r["updated"]} for r in rows],
    )

@app.get("/api/health")
def health():
    with db_lock, db() as c:
        n = c.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        p = c.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
    return jsonify(ok=True, players=n, unresolved=p, period=period_info()["key"])

init_db()
_started = False
def start_background():
    global _started
    if _started:
        return
    _started = True
    threading.Thread(target=worker, daemon=True).start()

if os.environ.get("NO_WORKER") != "1":
    start_background()   # also runs when started by gunicorn

if __name__ == "__main__":
    if not APP_ID:
        raise SystemExit("Set WG_APP_ID first")
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", "8080")))
