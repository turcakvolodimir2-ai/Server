"""AURA FARMING rating server.

The weekly rating (wins and average damage) lists everyone who uses the mod and nobody else.
The players in nicks.txt / players.txt are only served as a list (/api/players) for the
top of rating battles, which the mod builds itself.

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
  ADMIN_TOKEN      password for /admin (user list, ban/unban, updates); admin is disabled if empty
  UPD_DIR          where uploaded updates are kept (default: folder "updates" next to DB_FILE)
"""
import base64, hashlib, hmac, json, os, re, sqlite3, threading, time, zlib, datetime as dt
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
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")   # password for /admin (admin is OFF if empty)
FIELDS = "tank_id,all.battles,all.wins,all.damage_dealt,all.frags,all.survived_battles,all.spotted,all.dropped_capture_points"
BERLIN = ZoneInfo("Europe/Berlin")

app = Flask(__name__)
db_lock = threading.Lock()

# ---------- storage ----------
def db():
    c = sqlite3.connect(DB_FILE, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c

_migrated = False
def migrate():
    global _migrated
    if _migrated:
        return
    with db() as c:
        cols = [r["name"] for r in c.execute("PRAGMA table_info(results)")]
        if "wins" not in cols:
            c.execute("ALTER TABLE results ADD COLUMN wins REAL DEFAULT 0")
    _migrated = True

def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS players (aid INTEGER PRIMARY KEY, nick TEXT UNIQUE, updated INTEGER);
        CREATE TABLE IF NOT EXISTS pending (nick TEXT PRIMARY KEY, checked INTEGER);
        CREATE TABLE IF NOT EXISTS baseline (period TEXT, aid INTEGER, tank_id INTEGER,
            b REAL, w REAL, d REAL, f REAL, s REAL, c REAL, PRIMARY KEY(period, aid, tank_id));
        CREATE TABLE IF NOT EXISTS results (period TEXT, aid INTEGER, battles REAL, wn8 REAL,
            avg_dmg REAL, updated INTEGER, wins REAL DEFAULT 0, PRIMARY KEY(period, aid));
        CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS clan_scan (clan_id INTEGER PRIMARY KEY, checked INTEGER, match INTEGER, name TEXT, tag TEXT);
        """)
    migrate()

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
    rD, rF, rS, rE, rW = (min(x, cap) for x, cap in ((rD, 3.0), (rF, 3.0), (rS, 3.0), (rE, 3.0), (rW, 2.0)))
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
def load_players_file():
    """Load the fixed player list (nick<TAB>account_id). Players already in the database are kept."""
    if not os.path.exists(PLAYERS_FILE):
        return 0
    rows = []
    with open(PLAYERS_FILE, encoding="utf-8", errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            if len(parts) == 2 and parts[1].strip().isdigit():
                rows.append((int(parts[1].strip()), parts[0].strip()))
    with db_lock, db() as c:
        for aid, nick in rows:
            c.execute("INSERT OR IGNORE INTO players(aid,nick,updated) VALUES(?,?,0)", (aid, nick))
    return len(rows)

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
    size = max(POLL_BATCH, -(-len(aids) // ROUND_MINUTES))   # ceil(players / minutes per round)
    batch = [aids[(_cursor + k) % len(aids)] for k in range(min(size, len(aids)))]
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
                c.execute("INSERT OR REPLACE INTO results VALUES(?,?,0,0,0,?,0)", (per, aid, now))
                continue
            base = {r["tank_id"]: r for r in c.execute("SELECT * FROM baseline WHERE period=? AND aid=?", (per, aid))}
            tot = ws = wb = dsum = wsum = 0.0
            for t in tanks:
                v = vals(t)
                bs = base.get(t["tank_id"])
                b0 = dict(b=bs["b"], w=bs["w"], d=bs["d"], f=bs["f"], s=bs["s"], c=bs["c"]) if bs else dict(b=0, w=0, d=0, f=0, s=0, c=0)
                if bs is None:
                    # tank not seen before this week: its lifetime totals are NOT this week's stats.
                    # store it as the baseline now and count from here on.
                    c.execute("INSERT OR REPLACE INTO baseline VALUES(?,?,?,?,?,?,?,?,?)",
                              (per, aid, t["tank_id"], v["b"], v["w"], v["d"], v["f"], v["s"], v["c"]))
                    continue
                dl = {k: v[k] - b0[k] for k in v}
                if dl["b"] <= 0 or min(dl.values()) < 0:
                    continue
                # sanity: a single tank's average damage per battle can not be this high; skip the bad sample
                if dl["d"] / dl["b"] > MAX_AVG_DMG:
                    continue
                tot += dl["b"]; dsum += dl["d"]; wsum += dl["w"]
                e = EXP.get(str(t["tank_id"]))
                if e:
                    ws += wn8_tank(dl, e) * dl["b"]; wb += dl["b"]
            c.execute("INSERT OR REPLACE INTO results VALUES(?,?,?,?,?,?,?)",
                      (per, aid, tot, ws / wb if wb else 0.0, dsum / tot if tot else 0.0, now, wsum))


# ---------- clan discovery (Blitz clans API) ----------
CLAN_LIMIT = int(os.environ.get("CLAN_LIMIT", "50"))
DISCOVER_EVERY = int(os.environ.get("DISCOVER_EVERY", str(24 * 3600)))

def _clan_id_of(data, aid):
    """clan_id of a player from the clans/accountinfo response (top level or inside 'clan')."""
    info = (data or {}).get(str(aid)) or {}
    if not isinstance(info, dict):
        return None
    cid = info.get("clan_id")
    if cid is None and isinstance(info.get("clan"), dict):
        cid = info["clan"].get("clan_id")
    return cid

def _clan_members(info):
    """Accept the members field in either a list of dicts or a dict keyed by account_id."""
    out = []
    m = info.get("members")
    if isinstance(m, dict):
        for k, v in m.items():
            nick = (v or {}).get("account_name") or (v or {}).get("nickname") or ""
            out.append((int(k), nick))
    elif isinstance(m, list):
        for v in m:
            if not isinstance(v, dict):
                continue
            aid = v.get("account_id")
            nick = v.get("account_name") or v.get("nickname") or ""
            if aid:
                out.append((int(aid), nick))
    return out

def _list_items(data):
    """Return a list of items whether the response is a list or a dict (keyed by id, or wrapped)."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        vals = list(data.values())
        if vals and all(isinstance(v, dict) for v in vals):
            return vals
        for v in vals:
            if isinstance(v, list):
                return v
    return []

CLAN_CAP = int(os.environ.get("CLAN_CAP", "64"))
MAX_PLAYERS = int(os.environ.get("MAX_PLAYERS", "0"))   # 0 = no limit
DISCOVER_EVERY = int(os.environ.get("DISCOVER_EVERY", str(24 * 3600)))

SCAN_PAGES = int(os.environ.get("SCAN_PAGES", "5"))          # pages of clans/list (100 clans each) to check
SCAN_RECHECK_DAYS = int(os.environ.get("SCAN_RECHECK_DAYS", "7"))
CLAN_KEYWORDS = [k.strip().lower() for k in os.environ.get(
    "CLAN_KEYWORDS", "cup,champions,tournament,турнир,autumn games,winter games,summer games,league,лига,топ,pro").split(",") if k.strip()]

PLAYERS_FILE = os.environ.get("PLAYERS_FILE", os.path.join(HERE, "players.txt"))
DISCOVERY = os.environ.get("DISCOVERY", "0") == "1"
NICKS_SYNC = os.environ.get("NICKS_SYNC", "1") == "1"   # resolve the nicks in nicks.txt to account ids
ROUND_MINUTES = int(os.environ.get("ROUND_MINUTES", "5"))
MIN_BATTLES = int(os.environ.get("MIN_BATTLES", "10"))
MAX_AVG_DMG = int(os.environ.get("MAX_AVG_DMG", "15000"))   # per-tank average damage above this is treated as bad data   # players need at least this many battles in the week to be listed  # one full poll round takes about this long   # off: work only with the fixed player list
RENAME_EVERY = int(os.environ.get("RENAME_EVERY", "3600"))

ANCHORS_FILE = os.environ.get("ANCHORS_FILE", os.path.join(HERE, "anchors.txt"))

def load_anchor_ids():
    """Lines like 'nick/account_id' (or just 'account_id'). Returns account ids of anchor players."""
    if not os.path.exists(ANCHORS_FILE):
        return []
    ids = []
    with open(ANCHORS_FILE, encoding="utf-8") as f:
        for line in f:
            tail = line.strip().split("/")[-1].strip()
            if tail.isdigit():
                ids.append(int(tail))
    return ids

def clan_matches(info):
    """True if the clan looks like a strong/tournament clan: enough members and a keyword in its text."""
    text = " ".join(str(info.get(k) or "") for k in ("description", "name", "tag", "motto")).lower()
    return any(k in text for k in CLAN_KEYWORDS)

def scan_keyword_clans():
    """Check clans from clans/list pages; keep the ones matching the keywords. Results are cached per clan."""
    now = int(time.time())
    recheck = SCAN_RECHECK_DAYS * 86400
    for page in range(1, SCAN_PAGES + 1):
        try:
            page_data = wg("clans/list/", {"limit": 100, "page_no": page}) or []
        except ApiError:
            break
        items = _list_items(page_data)
        if not items:
            break
        for c in items:
            cid = c.get("clan_id") if isinstance(c, dict) else None
            if not cid:
                continue
            with db_lock, db() as db_c:
                row = db_c.execute("SELECT checked FROM clan_scan WHERE clan_id=?", (cid,)).fetchone()
            if row and now - row["checked"] < recheck:
                continue
            try:
                data = wg("clans/info/", {"clan_id": cid}) or {}
            except ApiError:
                continue
            info = data.get(str(cid)) or {}
            with db_lock, db() as db_c:
                db_c.execute("INSERT OR REPLACE INTO clan_scan VALUES(?,?,?,?,?)",
                             (cid, now, 1 if clan_matches(info) else 0, info.get("name"), info.get("tag")))
    with db_lock, db() as db_c:
        return [r["clan_id"] for r in db_c.execute("SELECT clan_id FROM clan_scan WHERE match=1")]

def discover_clan_members():
    """Blitz clans API: clans of anchor players are always included; the rest rotate through clans/list."""
    clans = _list_items(wg("clans/list/", {}) or [])
    anchor_clans = []
    try:
        keyword_clans = scan_keyword_clans()
    except Exception:
        keyword_clans = []
    for kc in keyword_clans:
        if kc not in anchor_clans:
            anchor_clans.append(kc)
    # every manually listed account is also an anchor: its clan is always taken in full
    manual_names = {n.lower() for n in load_nicks_file()}
    with db_lock, db() as c:
        manual_aids = [r["aid"] for r in c.execute("SELECT aid, nick FROM players")
                       if r["nick"] and r["nick"].lower() in manual_names]
    anchor_ids = []
    for aid in load_anchor_ids() + manual_aids:
        if aid not in anchor_ids:
            anchor_ids.append(aid)
    for aid in anchor_ids:
        try:
            data = wg("clans/accountinfo/", {"account_id": aid}) or {}
        except ApiError:
            continue
        cid = _clan_id_of(data, aid)
        if cid and cid not in anchor_clans:
            anchor_clans.append(cid)
    rest = []
    for c in clans:
        cid = c.get("clan_id") if isinstance(c, dict) else None
        if cid and cid not in rest and cid not in anchor_clans:
            rest.append(cid)
    # rotate the other clans: each day take the next slice
    with db_lock, db() as c:
        row = c.execute("SELECT v FROM meta WHERE k='clan_offset'").fetchone()
    offset = int(row["v"]) if row else 0
    room = max(0, CLAN_CAP - len(anchor_clans))
    if rest:
        offset %= len(rest)
        rest = (rest[offset:] + rest[:offset])[:room]
    with db_lock, db() as c:
        c.execute("INSERT OR REPLACE INTO meta VALUES('clan_offset',?)",
                  (str((offset + room) % max(1, len(rest) or 1)),))
    clan_ids = anchor_clans + rest
    added = 0
    sample_keys = None
    for cid in clan_ids:
        try:
            data = wg("clans/info/", {"clan_id": cid, "extra": "members"}) or {}
        except ApiError:
            continue
        info = data.get(str(cid)) or {}
        if sample_keys is None:
            sample_keys = sorted(info.keys())
        members = _clan_members(info)
        with db_lock, db() as c:
            for aid, nick in members:
                if not nick:
                    continue
                if MAX_PLAYERS and c.execute("SELECT COUNT(*) FROM players").fetchone()[0] >= MAX_PLAYERS:
                    break
                cur = c.execute("INSERT OR IGNORE INTO players(aid,nick,updated) VALUES(?,?,0)", (aid, nick))
                added += cur.rowcount
    with db_lock, db() as c:
        c.execute("INSERT OR REPLACE INTO meta VALUES('tournament_discover',?)",
                  (json.dumps({"source": "clans/list", "anchor_clans": anchor_clans, "keyword_clans": len(keyword_clans), "clans_found": len(clans),
                               "clans_used": len(clan_ids), "added": added, "clan_info_keys": sample_keys},
                              ensure_ascii=False),))
        c.execute("INSERT OR REPLACE INTO meta VALUES('last_discover',?)", (str(int(time.time())),))
    return added

_last_rename = 0
def worker():
    global _last_rename
    try:
        load_players_file()
    except Exception as ex:
        with db_lock, db() as c:
            c.execute("INSERT OR REPLACE INTO meta VALUES('last_error',?)", (("players file: " + str(ex))[:200],))
    while True:
        try:
            if NICKS_SYNC:
                sync_players()   # off by default: only the fixed list in players.txt is used
            if time.time() - _last_rename > RENAME_EVERY:
                refresh_nicks_of_known()
                _last_rename = time.time()
            with db_lock, db() as c:
                row = c.execute("SELECT v FROM meta WHERE k='last_discover'").fetchone()
            if DISCOVERY and (not row or time.time() - int(row["v"]) > DISCOVER_EVERY):
                try:
                    discover_clan_members()
                except Exception as ex:  # keep the worker alive; try again tomorrow
                    with db_lock, db() as c:
                        c.execute("INSERT OR REPLACE INTO meta VALUES('tournament_discover',?)", (("error: " + str(ex))[:200],))
                        c.execute("INSERT OR REPLACE INTO meta VALUES('last_discover',?)", (str(int(time.time())),))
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

PAGE_TEMPLATE = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>AURA FARMING — рейтинг WoT Blitz EU</title>
<style>
:root{color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;font-family:system-ui,Segoe UI,Roboto,sans-serif;background:#0b0c10;color:#e6e8ec}
header{padding:14px 16px;display:flex;flex-wrap:wrap;gap:10px;align-items:center;justify-content:space-between;border-bottom:1px solid #22252d}
h1{font-size:20px;margin:0;letter-spacing:1px}
.meta{font-size:12px;color:#9aa3b2}
.tabs{display:flex;gap:6px}
button{background:#22252d;color:#fff;border:0;border-radius:6px;padding:8px 14px;font-weight:700;cursor:pointer;font-size:14px}
button.on{background:#7a3fd0}
main{max-width:900px;margin:0 auto;padding:12px}
.podium{display:flex;align-items:flex-end;gap:8px;margin:10px 0 16px}
.card{flex:1;min-width:0;text-align:center;padding:10px 6px;border-radius:10px;background:#15171d;border:1px solid #2b2d33}
.card img{display:block;margin:0 auto 6px}
.nick{font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.val{font-size:18px;font-weight:800}
.sub{font-size:12px;color:#9aa3b2}
table{width:100%;border-collapse:collapse}
th,td{padding:8px 6px;border-bottom:1px solid #22252d;text-align:right;font-size:14px}
th:first-child,td:first-child{text-align:left;width:36px;color:#9aa3b2}
td.nick{text-align:left;max-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.wn{padding:2px 8px;border-radius:4px}
.wn.hi{background:#6d2d9f;color:#fff}
.err{color:#ff6b6b;font-size:13px;padding:8px 0;min-height:18px}
</style></head>
<body>
<header>
  <h1>AURA FARMING</h1>
  <div class="tabs"><button id="bd" class="on">УРОН</button></div>
  <div class="meta" id="meta">загрузка…</div>
</header>
<main>
  <div id="err" class="err"></div>
  <div id="pod" class="podium"></div>
  <table><thead><tr><th>#</th><th style="text-align:left">Ник</th><th>Бои</th><th>ВР %</th><th id="vh">Ср. урон</th></tr></thead>
  <tbody id="rows"></tbody></table>
</main>
<script>
const MEDAL_IMG=__BADGES__;
const MEDAL=["#f2c14e","#cfd6de","#cd7f4a"];
let mode="dmg", store={wn8:null,dmg:null,meta:null};
const fmt=n=>Math.round(n).toLocaleString("ru-RU").replace(/,/g," ");
const esc=s=>String(s).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
function val(p){return mode==="dmg"?fmt(p.avg_dmg):(function(v){var n=Math.round(v);return '<span class="wn'+(n>=4600?' hi':'')+'">'+fmt(n)+'</span>'})(p.wn8)}
function render(){
  const list=store[mode];
    document.getElementById("bd").classList.toggle("on",mode==="dmg");
  document.getElementById("vh").textContent=mode==="dmg"?"Ср. урон":"WN8";
  if(!list){return}
  const need=(store.meta&&store.meta.min_battles)||0, ok=list.filter(p=>p.battles>=need), low=list.filter(p=>p.battles<need), top=ok.slice(0,100), t3=top.slice(0,3), rest=top.slice(3);
  const order=[1,0,2], sizes=[52,41,34], margins=["-14px","0","10px"];
  let pod='';
  order.forEach(k=>{const p=t3[k];if(!p)return;const c=MEDAL[k];
    pod+='<div class="card" style="border-color:'+c+';margin-top:'+margins[k]+'">'+
      '<img src="'+MEDAL_IMG[k]+'" alt="" style="height:'+sizes[k]+'px;width:auto">'+
      '<div class="nick" style="color:'+c+'">'+esc(p.nick)+'</div>'+
      '<div class="sub" style="color:'+c+'">'+p.battles+' боёв · '+p.winrate+'%</div>'+
      '<div class="val" style="color:'+c+'">'+val(p)+'</div></div>'});
  document.getElementById("pod").innerHTML=pod;
  document.getElementById("rows").innerHTML=rest.map((p,i)=>
    '<tr><td>'+(i+4)+'</td><td class="nick">'+esc(p.nick)+'</td><td>'+p.battles+'</td><td>'+p.winrate+'%</td><td>'+val(p)+'</td></tr>').join("")+
    (low.length?'<tr><td colspan="5" style="text-align:center;color:#9aa3b2;font-size:12px">Ещё не набрали '+need+' боёв за неделю</td></tr>':'')+low.map(p=>
    '<tr style="opacity:.7"><td>·</td><td class="nick">'+esc(p.nick)+'</td><td>'+p.battles+'</td><td>'+(p.battles?p.winrate+'%':'—')+'</td><td>'+(p.battles?val(p):'—')+'</td></tr>').join("");
  const m=store.meta;
  if(m){document.getElementById("meta").textContent="игроки мода: "+m.total+" · неделя с "+new Date(m.period_start).toLocaleDateString("ru-RU")+" 13:00 · обновлено "+(m.last_cycle?new Date(m.last_cycle*1000).toLocaleTimeString("ru-RU"):"сейчас")}
}
async function load(){
  try{
    const a=await fetch("/api/rating?mode=dmg&limit=1000",{cache:"no-store"}).then(r=>r.json());
    store.dmg=a.players; store.meta=a;
    document.getElementById("err").textContent="";
    render();
  }catch(e){document.getElementById("err").textContent="Нет связи с сервером, показаны последние данные"}
}
document.getElementById("bd").onclick=function(){mode="dmg";render()};
load(); setInterval(load,60000);
</script></body></html>"""
PAGE = PAGE_TEMPLATE.replace("__BADGES__", json.dumps(["data:image/png;base64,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", "data:image/png;base64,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", "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAKAAAACgCAYAAACLz2ctAACwwElEQVR42pT9d5QkWXbeCf7eeyZce+hIraqyRFZ1ye5qiW60BNAAGkA39EISBMClAEGQmCGGcxZccs8ulwvOcCl2d8jZAZcEBgQhCAINEKIBtKju0lqmlpGhI1y7qffe/mFm7uYentXNPCdPRoYrc7NrV3z3u98VgGXqjwAQAgBr7YHHLCCyx/OXC8Da/MV3/pM/LMTB301+Pgg79YTC/4vvIwBZ/F32rxSgRPac/P0EyOw5jgJHgpM9z5HgKXCkoKQsdS/9tvnvqy74CnwHPAlKps8VAvqRZS+AIIFYQz9Of9YG+gloC5GG2KT/JgYMYOz4r83+n39Vm5/TGT+P/rXp+xTPnsUeOF8UXl98CDs+n3bqGk8/2c6wkWn7SF/8dYyg8EfO+qXNDO/Am4+PN3vMTr4m/5I2/XfGy2ca44GTUnxMzD7A4gnMn2Kyn5W4w2flRmqnfrZjQ7bZl9DZhc2/lyPTkzUykuwNhRgb1ZwHvkwNz2Sfp+3kzZK/Vsw4Rmunfn8H47MF47N3Ojl20kinb/o7XVdnxufnX0BMncuZl8cWj5IDTuqOBijeyRu9g6HMetbEcds7f+P8pBo7NtzpkzZtQNMHlBuOmHqyKHjESZcxNj4xdfNMe+UwyU5c9gST/SsBY9JXhoklTCAy0AqhE6XGik29X/5Z6h08tS18F5t7NHvnU/yON2f+PWbd3XbyPcSM9532vNM2LcSU23lHZzd61Qz7St/F+XrGZd/Je9kZJ0Z8nRdOPSwL37xoNPYOd+EBA7Jjj5+fnMQU3rdwYaf/1dl7O3IybIvMc1mbhlPljD16/rv8sxMEiYFQQy9KDZHsGIQAYwQGiyl8ngWkFBhjMWbymBAgs+8kmAqdWRphZ92YdoadFdKO6RMvCpdPMPb2xs6+dMWbeXQe3+kmAGzBpO3EJ47fTPKN2csdbTu9KDb9d+pumc4jpmzoYK7BjDAz6w4ufIaZYaPWHgwARa/a9DIvVfB6shDG5VRIF0Bis78m/auzf42xDGJLkqSh2FqIknFep61F5QY98d0tAoGv0lwyv/BiRli2U0Y48fidjG9G3mbtzHR6fFoLxinukDfOihZ3djB2dtgqfBE569eCbyAOzyosZtxl3CGc2KmTILMnm6kTMbMCmvpMUbxQjIsOind1IQ/qxKALRYosGJ4rs9BZeK3JjC/UWZFh0v/HFrpRGo5FMZEXqWEkJv2M2Iy9XzLhCS2unPxuRQ9UPD+unExbBAfTiPyCiumb3k4asJw6N3e8xGJ2QBNTd7f4hsKwRQhReK6dbYC2cJBiutqc9btCzjUzHIuDVZiwB72VLdwvUrxD3ikmk2ZEIUEvnugpj5NXw6NQmD2o7fh3ce7d7Nho88rVyarkJDvhkUlDrrHp8ebGNgpphfe1xfxqylv1kiwkC5AyPc5po8hvFDt1zt/JcQjBxAUTU7n3rPOZn0s7dcPOyhNnedh3dFJitkObXQVPHaCYkbhKMWWYBdddTFTFHc5Q8YBmVcwHig5xMC7bWdCPuGPdMTbaqTu4WO1GWeGQG4IhNcJBBqtEmRfsZ/meI1LIJdLj757nj7LwHrlBIgS+EqOCRhWOyZUpzJMbdV7NGwuBHp8zMX1NxGzYRGSZV7Ewy9OWmTe3nbyJ3qkmsFPwzp29oCg4n4PVsLyj43wHGOVOIddOR307roFmhgvxDrDDVFIzbchi6kLwdap4UwgXKi9CzGTIL3rivIjIvSQiDcGJTQ1OCKgoaIcQmtQ7agOJnoRe8tdr0sfrrsVXNrtoYgLOiE1qaI6cLJKEEBNRoZhS2EKoFTOcRl4KiBlpy6zUSBajWeGEiHfyaO+UNs14sS14DefrFhvfAIY0bc3mGwBu7uTiuUNxkt9lUkyG2WKuJ6fCSfqgncg5hb2z4eZ5oM48Qf6vI9LKV+c4mYQgEWgDkUlh36EBYwVxVpCZgrFMeO0slxSZBeTpiJkBLdnRsVp0EeyfxmSn/j+rkLBMVdt3gGC0nYEn2xkVuP3GygQhZjyr4LLlN1z12kkPN/OTRcFziYPh8E5V9KwnzEoZJNBwv0Gkx467ONMXrnhiRCHfyw1hlL+ZcSjNvWIO1CphMVmy5mdVbJxVENrkhYtAWyg76eukgEGSvo+aipvFFEZOFQfaipmFgZjhuey0URU8pRDvjDwUS2v7Dk+YjUOKg8WKmManbeF623c2QCHu7Gany33xDkYpvl4R/U4tOTHZwTCkFay9w/OsHZf2eQ5lsrs6v7ByRqFU9DjWMsLm8ipxmBlNSWXh1ECoRQqvmNQ7FtMKRKG9ZmHOT1MQRxY/307eCHnbsBAZinn2uCic3UYp5m7FY5iFR4tZ12dWmTsFVdh3RCTs+FyKg7kkd4Bv5NezDSHE7Dea+L+YKOm/Hvg8swc0K9G1k15bTHmGO6HrubEVYQlbKAYoANimEBFyCCSxuUfLfs7yM23GN9wwsXSTNGcbaijJcdVcxPqUgPW+JTJTyf20cdhii28y3MnCmRtfYDFheKNqW9zB00+D/9M5ubjzdbF3aHrYA+mSOOBI7Kw8vvAK+XURvsKZEoXE1E6EUvsOvcmvkyeIrx96DzRFcjypUCUW7zpbCKWiUOzYopcr/KwzQ5suWkzmDU1WraY5X+oN3ezUeJlXC/S4mo71OH+ENAyrAgSUH0teJc95UHPTxxQFyIWp/DA7ySq75UXhfMipy5/fvHbGNUmrbDFhnHcudWenPHYWMaRYdc9AImZ67ncqmyfICDOSV/v1wul/Axnh6wPg6X9UMZco5kBT3ZXc8Ip5pmIS3yw+P8+7dAaHTPQ+7dhAcy9pRXrhrRB42VmMs8rZzbyhyc6hW0gHpDiI8UWZYbsyfV87I1UQgJJionmvZtytxtrJoDL1XXNPZqbP4Ts4BXuH7tUsiOe/9Y98p0A5q7XDf4thiW/AC9qDtKtZ+efo7ioAssUwa6bCgpgBw6QXcRJUL3puUYRnzNhDJnZsUDBunWlrESatUPVU285mnkzK8XHlXRebWUVuaAMtiO34uWIqt8tzV1dOhq5xlWtHHk/coX3ODLLGRB78DmmTEHeAwMTBPNLeyftNpAVi0gC/HsJi7Tt7pTvmj7yTQc3uJ414e1NVl3mH9LHoCaQ4CJbbQljTBUMa5VNy0mhMwdDzMJ4XH06Wf3lK0iz7LC0vIQyIzDvFWch2xDiE5+9LhgeKKQxV5q36qZRh1AEpVOFpeiEmW28FQ5CF34kZjqR40zHV1TgA4RSvmxATj81sBYpvrDtipz3g13tB8S6xzOqBzQY1pyss8Q6GKmactEkwe/IkazsJ9M563ixwVE11GOQUKF7EGsUMz4kE31P4ieFnfuG/4xd++keRykOY1DDy982JC8WbwowqdDvyalKmla3MQvcIfyyEJ/dAAWYniqZZbc0Dla4QacowHUbFN5IiiXfMye0B+Cs/9+Kd3fA3igPaYnuuCODNcs0cbM8U+7YT3s/e4bPuAOMUb4BiW9BmzfqSmqzMjD3IYSu2okTBg448lJ1sAsiC4XoKKr6DHSZ8/Lu/hU987jspbV3kk+9/iECnuWCei2ozrkyLOeQE7So/PyINoUmRmjXDkIoM7/R6iFGhU1KMctH8eMV0hWvHRYIrc0aQOBBO7Qx0L68H7CyGjZ0Nhltr3wH6mMIBZ90JnjxIDChWn6Lgke5Uvdqv19+9Q2JazDuKOJic6opMU/ztrE5AZoyq0GsthvY8bIq8yCkYpSkcpusqVJRw30P385N/7UcZrp3ntavbnPVDPvz+d9MbWpSUOHLSy+oC0J17ZSc7GfnvxQwSQpHpPZFeWCgr8KXNEAA7uvnSY08rbz3BTrcH+vnF/ErMAI7tDE8pDr50zF20BRLEndyptRNsGjkzzyuGthmp2h2Nq1hVFiAAwQz6VQEwHuUa9utjkEXygy0YS5w17NXUMUkx6eZV1lqjCNtkJ84UAeHC9/Ad8F2JMobm3AI/90s/x3DjOm6jRs0XvHl5jQ8fq3H/A/cShwbfkSMPIwveqJjXJVm3oQiCy8IxFYmxZOchzyfzG0cXetydOPWyKdxjR5SyUb5WCMFSjOGlEQ2sYANyOjV6h9RJThFRZhUa45TIZhGuUISId2C0FsHN6Qa1EHduiRUHlFQh1MwMubkHmNUqyz9HiInPKuJ9ogDeF42nmOSrLL8yFnoxIzgnfw9XjS+4YUy5kiKNAp4S+NIiNfytv//XmRP7DIMQtxRhgf12j9s7LX7qg/eyfOwIcZhys3JCgycn2tKjc+fKqS5IgT1ThHJyLp0teJmUYygmOiSySG4oVPlFEH/OhZozmUMzg10jC+ccZlDwmIxCZoLAkvP/xmT8iXy8kL7JWTSoO80s8HUqHTlFBC0mxXLWHSUmc6IDVPuiiYmpu1OAzE66mKqWiyc+B3s9OWaZUODXeSo1MJmd9Jx8oEapgMAgEFryUz//N3j3KZdXn36FI6slujd2WW9p5iouu/v7nL9wkb/2re+nsbKETiyeFCPvLEhp+KOvKiyxGXvl0ffLji1/LDdSY236XQpVvSNsFuoFUtgMjhEzmC8CCoWLmUWfKvwufY490OIrhtli98gUHI6YCnd2Cpyezvfk18VQmN0w/zozLxNM5fwOzy+8EpMV0wFEXhTduJ3Ig8YXID3pIrvT8vA1jQPm3i/KEnxHpsZlKLKhbebtUtC44oyP0ZECk1juu+soHzru8uyXnufIsSWG6zfpdsscOn6KvdAhGfR56sIaO1ub3HVoCWEFnisRGZE1nQ+xE31ra+0oRMupMF28mSVjOpaSYgLETs1rfA4Q06FcjCppR1jaSTomOsZQxQGSafF6mukRixlUfXEH6G1m5SwmkRFJIQc7QI0Sd64V7AzXPA10ioKHKybS7zjNNcHcSOcmrAVHiFFyP4YkxDifFIUcT6bwRn7CHDk5XlkEiXPv7GSH5arx8+qewBUGoy2HqpI//o+/w/7AcriuubXlMrckaNLGuGVutkIWK4q/eOUi2zt7YC1RqCk5aYXqyAxmyeEYYXHkuIfuTt2cgmL6Ykc998lIkhqfFGKiyFnwoe5m3xOLweJnny8OoAKTnZM7AflFgzOzomax7fd1uiLFDpuDfWdceeYQy0zUfTwHxVSLKweAlSyAu1N5nDM1mGMnEltLzUlDWc6lE4UmvWQ842Gzqjb3dNpAlIXg/FidUVjLvGjuOeTYY/qZ21w6tMhc2cdzBXLpMPcdsezc3sdfeojKgkd7ewspDG65itERNd8hclzuu+cUyvN55eXzlGsKZTSuk9KxRuHLjC+WyowjMuP/WyuIjR2lC1IU22ciSzdS40uLj/Qm7WRcRUfYUfuvrydbgXfC8sRUU+BAz3dqVlkUGtZ2ul1XbC8x9X7jIkRMvOF0gjcLyhEzZ1vtKEROV0nFL2amKi1mYF2M7u4UclVC0EtEyijJ8jSVWacUqfGtlNIEO39fUzgbutAHduU44VciC02ZuoEr04q34kucxHDk+CH+9s/8MB8+XmL12DHO3b3IQqPKbrTA6jEfSkvMNWrUon0qjXm6/QARRZyeL/NAU/CjH3uYR999P2FXU/EVUqRYZVmBKwVS2pEyQ5IRImR2TGnRZA9UmnY6Z8yAaZmlK66wGGtHuVkRUcjz21m9WCFmDDDNZl9NdD7sHSAcClEsT6dmZINIW7BOkd2adhbfxt6BUFowVFP4OVcWSAqhtzjmKKYAZZNhW1Vn/AlpjscoxxGILG8TiAz9VDItRJbLgoozvstVXsFmoSdPlCWpEdTctBBQEjxhcUQu16EgNpw6eZh/9I//PtWbzyFdl7PHlzi+YNg3yzSOHKHcLIPyWFms0lQxIuzTWFwm7LUZDEJutBKe+q9/zN//8c/w3o+8h15LU/YUnsrzz+wzR7neuNvgZcWSEiluOR4UExmEJEaGZzPpEEdaXCVIrMDY1NXIKbjB2llUumK3fYpxbd+BkVSA05ICcXdi+Gkib7TMoLmiBOIfFhN+yxQmJ2Zzy+6cC46xJlk4yKLLVEwSOEfPF+MQ5Mrxe6m8Dykm7zZHihFU0o4s3Xj8mKcmPZ2jxjeZq8Ygc24EnoJaSWEjzemTR/gf//7PwJtP8qUnX0EvHOH+ZYPy6+yro5y5t4moLSHmTiAvPsPezetc2uzjNJZAx+y1O3Ssx2a7R33/Ft/zYz/B5n6Lqxdu4VcUxthR1yInJ8gsXKZD6+MbyVV5nihGOF/eukvPkyj0K8RosIhRVS9m8jVFAXY60Ci4g7GJGTninQQDDvSn75D3K0RqgJNGNhlj7RSNyM5IUsUUdpeHipw5krNIpj9LznDfE2CzTb2dEuNMU8i8MkwT+RzjE0KgMp6bYLKaLDnpZ3lqPGReddPHfEdQ9RRJoLnr7pP8o1/+2/Re+gpf+/JTXDaLvO9UiYaracvjLK2UaS4pbOM4onkP7vUvsXPxPDs9y/4wprSwQmtvl8QYuqpKf3+bvYtv8p0/8P304oSLb1+n5Kc3VZ5Lu5nQkTaT4HrenkuLr7RqHkUCWUxv0i+Z5HxBMfZoeRifHDgSI38rplkpYvJ6ihnTjzInSNiDbKJZQPY70fYUgn94B4jmABt5VpU0qwsyi1iQV3Q50TMvBIqestjDNFmPcoTzFaAckT1mC8PeIgvLnhKjwkflRYUaV595pVl20vCGFEhjEYnlgQfv5R/87R9l76k/4qXnX+G2rvLE2QWO1GK8+gpq9S5OHnNg/igcejc4p1Ct1xhefpNO7LK1s0/oVCm7Lt32Hkq6bCUe3Z1Nrr/xGt/2rR9jaAxrG7voRI/uvtgKSiptn0UzCAw289ROVmiMBprEuJjKETdbuDq5Jx0ZRnZzWnLPaA90lYpMGDnlFGQBSmHGcBRiaq5bTHIFx1WyKKYck2ojgoMDLGKqgikCvhOsE3FwGktMaZw0PHh0UfC1TTtRdIxhFJGxie2oCMnDlMh+J0aCP3bUUZAiUx3Iug95aM2LDkeOh8d9CUoJXEciE803feDd3H/vXdy9WKJz4wpXr61xOxTcd9cx7jtcozlXY1A9w6ElH0+3MdqycNdRxF2Psf2//3/5yl8+y6VBidudmEGsOXziGGFrm71+BKUqV67fYKVkWa373HPmGG6jQew1+f3P/ylb+32sEmgrCBIzOpe5zAdZiqHtuFCxham9/CrlF1cKQWimxzZTta/YFgoSIDF2im1dgFqKN8GUnoyZpnLNEoyyB4vPcY45tmBnJlnRFt39ZFIppkiqQhT06Ga12KbyvVDDpY4dNfltIdykd7otGK8dVW0GO9FtyYsRY9MkXEnQSQ5fpM8rO5PzvSVH4Dvp7WMTSzzUlOoVTts9jgRLPPWHX+BGJ6aVKLa7IWvrO5wvC87UNI+95xzPPh1hrr/O4UWf6gfO4N16hmf+8nn+4qlrXIpgJxTY+jzHA83Nm7dxnLT/erufEM95WAurm+t84P67eP2516hWyrjaod9pI4yl6UDPiCxVsPST1PhKKp07CXX6/7yb4YiUFJvDWiYzUFeAKQgw2YIXpVAK2Bn0uWmJuwmncyfxgGkPaqfHZMdWMEJd7KglOpUDcuek0k61bCQHh8xFoRApesU8EU0stKKxKGSRczf6DJEXIVk1mFW6ckbHQDA2OiXTPidCUFFZIaIEviPTfM9akig16rN3n+a7Pvl+fvozT/DCy2/Q397hfY/cg+7tILHcbke8tB3x0FzEAyuSw7LFjajC5n6AQtHa6GL3h/z+Zcu17X0CoQgNzC0tMVy/ATrhkJvwym5CJzLcv+zznefm+anv+xAvXdznX//m02zh8slzRzlx9Ah4ZdphTH8YoRPwXTIQWzDQqVH6zhjHtAXmznQUKcrBHUAtCsNZeQGX9/2FmD18NhpX/UYZT4Vrb+xBYnORqOAwVb3aLGmd6OlOkQUmuH5TA+NjsoAY8c9yTM6MGB9ihMAXgU5VmPYSpAVGys+zKCkmGS6FwV4nq2JNZqxlKXCkRAqDMhYvA8WWl5d5zyP38fF3382x1SaDwYArt9cJ/AZPvXaZe88c5cTqAjd3N/ncxx/lxuVLPHVxj285V6Y7CAi3b9GvLLO1f5Odfc3c8jI7QcytvsVKjTu3yLDTwtWWe+YFr7ego+G9hxzKQnPXkQaXOh6/8utf4iqC5WGXW9ub3LVc5+NnapizS1xvx7x+e5/NjQ3cJCU7CJPmsY6SBEmK843adxkv0GSpislmkYuEDmXT90jyAfecYSOy+eap2eGcHTM9tSdnAMl2GrKZklyRTE/siYlw7ky3R0Q+r5D1R/Ncw9iDrboROVSIrHmdGpYuoNd2FgW7kCpLWRRyFOPmfGZ4OSdRicnmuBLjA/JUKnMGFqst1li0TpPlI4cP8Z5zJ/nmD7yLe84eRuiY21tt3l7bZ67mcO7UEve6p/iXt9f4wtOv8IM//L38+Lcd5t5mmysvxPgK/vByzDcvWVo7Hcx8jRu6gttuoaOQbmxoheA3ylS8Mt2dXc7UBTf7cKkHH1yw/Pi7ytx1cgl9+AH+p996nlf2AparcLLhcrICOhyyI6FSjjk75/LhE4fQ1XM8d2mHV65vEO600UEXIpO2DRVUHEFs0k6JsBYrBAqbqnZloKchJcmmg/AWk9U9MuuNx9YSFvvx9iBtTogxQE5OpbKTc0PCTlL3ZaaHeFBfSMzoIwtpsWaCMTENk9ypfXYnStZMN5690JEHGb5yqvIag8JZwZB5vBx6EAicjMGitUbobLRSQLla48zxwzxwYoHHHnmQB88eIdxbox2EDP1lMBEnFgSrVVBKoaXFGXa4/tY1/sOfXsYpzfPo+97DR771Uaq9dd566iV++F9/jZWkzQcPCbYCAfMrNDqbfOe7j/F/f9XwwutrnLj7GPu7O3hJQNmRPL9n+Oy7lvk/f8+DeNUKf3Ghwxff2OHLL73N/EKNc/OSu2qaU4tl6rUKCkPslBg6JXoRLK8u0d3ZJ4kSQuPTjuHSbpeb2y163TbhMMQaKLvgu4LYSqy1aGMzzZuUGaMtJNYS6rEWTh6VhjqldOkCScLYg2xwPYN+N8sTWjslj2IPspLGRjgqQuw4MZ227nyIRtyZ5Do9kyDvMEiuxBjsTqGVSaUkVSBr5vlknoBXnExM3JG4wiCNIYxhGEOlWuHw4UOcO7XKfSeXOLNSw5eGMBrQo8fbF6/iVz0Oz1c5d6xKTUI0jAmimMrJM1Cus31lk5d7MW90bvHa117j97/wGh/6vcN89Il7SW68yqLo8dQeeI5g0TcM9zqoeo2tboQxklLdozcYMOgFaE9yvmXxBTxxyOVSS/Effu0ZvnZth8BAoAS1xDAsr1I7Ps/igqTGECfpIzC4bsxuErK1NmTolGknhooccsi3nDhRwrn7FMYpcW0/4MZ2m9tbu/T2dykbTckFShKLIk40sbH0Y0s/ySGtMaKQWJtyIkUaJ609WMXWXEGg02hyp4HI6aaFyPHKA6C2uOOAnj2IgtuDBzSj4paFfCG38CKxUoqDA0FFTC9vN+XP81SW2wlLKQOYKw4cqSuWPY1vLJ6n8JrLLJ04wz33n+bulTLNEoTacu3WJu1IMAgN81XF3UfqHDu6RL0CcSKhUcctOSDrDAOXN99Y45kvPsfTz7zIazf26BkYSIEQkieqmtBx+cCjZ7hxe4M/eKuNVJL7G5YFZakvL/LooTJ/dD1kYwCbmzsIoJNAL7GcW3T5sY8/yL//wpuYQcg+gu1I4AlDRYAvoFn1OHpomQdOH+HhoyUOuX0qMsEmCb1+SBBrAm0JpUePEu0woeQp6lWf5arLXceWibUikC7XtvqsXblGuHYZq0M2tcutPmx0E1pRqtgQGTtCBZLCGEI8Gswfd1jy2KqndHNApCF/il5l7RhXJMtL85iachTtSA3M2LEGsRBCjEaZRcEbihm4ipiqtphu/HNQkDtvdxXxq5zd4eYMlDwcy7yHKyg50PAlTUdzvAyfefQYd3/ww9TO3M18wyHcWKcVRKxvd2n1QDma1ZJmpQKuDjFRgFct4S/MU1paQS6fwpYOs/bqRb78p1/h5edf4vK1LTwFHQG7iWRzAFtDw9DCobLkXTVDF59Hz53krfOXqdUr7LYGLDuahq949InHeXYn5rnn30RHIVsRNMsONRLuO3uEC+s9hnsdAiXYDuwIcFcS5jzBomepkmoPztVKnDmyxJm7jvKBexZpmB69/T063T6DMKYfg0+CVJLYr9LXEqSivtjkkXMnOX10kdqJUwT+AvHrr/MH/+HX+N3Xtmlp6GvJILb0YjvSMUzMWPhoDOXksyRj7xObSZisyH4W02JUB6C6DMm1M4jMNm+vCmFzvTaBnXB1ORA8CykfifmIYik9NkiVjRvmxUxRIDwvRvKcLodkXAmOEtRcSVVpVAInVpv80Hd+iG/9mR/EWTxB6ytf4MZuRK/XoeEOqJse8/N1KgxIjGIwCEjCPvX5OUqVKoFosBnXWb94k7e+8iSvv32ZvQhCAS0j6SSCSy3DILE4Cpolh6pjudnSaAEfnYfTKxVuiDl+4ENnCDev8cv/9RaPNOG7332MP94v89VnLjJUEs+xvOfkHLFwafcjrq61CJWgFaXnsCSh6qXYYKQtsU49fd0X3F83VAys9UGXKjx070nuO7XCSsVAdwc9aOMLjXRdypUyc76k0aziVV3ichPbOMXC3AKr73oP3uGjdJ/6bX7tPz3Fbz/5Oq29NlZCz0gSnbqbsTZiWlEPk3HBoQuz0MbmNAI75hxyB52CjN5mmcz3clRjJJaUtyEZycCJgzV3IcubpUM8QQcqGK0SBxNVJ/N0eYimANVIkeokO0DJFfjCUgKOHlri0598P5/+8CmWFuYYRjWqtWXihofv7ODqbWh3MftdggREMkC5Psopkcg5rtzq8dzrt3jmxQvs3bjIPa7Gq8BVK1nrCi7tGfZCS8kRLJYERxuKY02XarnMQHhsBILN7RYbrYB31Q1nmmWe+NaP8aH6Hr/8G8/y1G3Nzz9e4o+2FF+5NGBgLD/5yDxHD6/wX15eJ+p2WAsF/SRdeDNflihhmau4lDGURAJCstG33OpZuoml6QlWffCsxer0Jik35zlyeIUP3nuIexcki6KHTLo0Kw6lsku56nL0gbvhzFlM8y6iTsTWi2+wubnJkuix0YU/eX2Xz3/tDfb3WnguhFaMJgFz75cPvucjAIHOW5yFYX5R5IKKCUUGe4dptaKeT8oIF9OYoLB2itcn7MHRS2M5sKFIFTC7aT4fhck4IabGChmH5hxm8ZXAwXJiZZ7PffuH+a6P3ctcyWVjI0J4PofvO0Ll3vvTJ7d30DtXsfu3cKQDwiMOJDfXBrz08g2+8txbvP72RXr9GMeBShkCo9iPLRt9Q6zhZFNyZsHl/WcWmG/UmG80KNUX2Q49Xrq5zRtXbnFjbYurnRgE/M27Bdd68MRHPsQPHuvy3//Wa2wnCs93+eKVPt/78CL3HVvlPz97haAfsJkI9iM76j3P+4K5suJQw+Nww6HuSZTRREFAK7Bs9g1rfcv6IL3ha66g4Vi8HPxXUG3Mc+/JIzxxdpX3nvA5MR+xfGQeceQQ9vSjKH8O0d0kfO0pLr2xwQvXe1RKJe49VKerXf7kjU3++OnX2d1rp7mYTudSBnpyklHnc8xTnZRZ2N8swaJZwkqiQPcSogD7FQ1wQse3QI2VYhJsNFOzu3IGtSrPGyZUAcSkKE8OICspsYnlWz/0GP/DL/4EpxYE62t92mGXI6dWaCy7UJnH+oexbh0hQ4TpwvotNl+7ylNPvs6zz7zCm5eus9XWuB4kLvS0pB1BJzIYm65nuG/R5YEjDR46tcTJI6ucOXOKzVbElZu7/NnrN/na2ze4tjcgyY656QukUsSx5v2LsNuX/B+/9/18bLHNP/j98/zRxYiffWKO+x57nH/8H58m6fdpGUEnsaPKXxT2hChgzpccm/c5vVRmqSzQSYKjI3qDmI2eZieE7VCyH2gEgjkfGg44xhLHUPbh+MoC773/ON/xiYd55BOPI+77MHRvoV/6U/Zfe41+q0cwNOwlki21gl8q8Z5zp/jKm9v8o//l99jq9lIngiXMpIHzYSibs5AYy8oVjXACuL5DeJ6g8hc8JjM9oJ0UumGGkoEUs8cvDyyaEWPUXInx+J8nx+TUvP1jsjzQlWll9dHTVX7q3StciI/ynofO8sjH70OevBdbuwucCsJtpuT7m69y7c//kC//4Z/z9ItvcWMvwXVhH+hqxX5o2Yssg8RScQTLZXji7iM8sSy4+9QRjhw7Qa1codPv8Nz5m/zBU+d5+mqPPdJ5ilOrC2hrqPsKKQWtQcztvS5hZHioDo5y+anPvZ9ve/cq59f7NBsNfuhX/pz25jb7VtBLbLpzLmsDetLSrPqEiSVKEsLYsDcwY2NcKHP3UolFzyBNSKuvaVmHtZ0B60PoRjYTyBQ0PcGyb2koS9XC8Rp89KHDvOcTn2L18ceoyx2S9ctoq+ibeW7e2uKF8xt88Y0NFqIOTn+DP9yAXmgwpDrX/UznMK+IbUb4SIwdKTAYUtjGHACrx4t4UgHPNLyLqU0hRShmytFNGuABR1sYmDZ2ci43J5cKMSkUlEtGOFkZn0My8x5047H2CVnolcJmSwAFP3HWMlA1KnHAp+5tcvjcPSw9/BjO458j2ou59dv/jBeffJKnLwy4EUBPQieW7AaWrQD6ScpybrpwtOFw30qNw3MVlpZX+ebHzmF0xEtvXOLZN67w1NU2V4YpLWt5zme5VuHs8RWCYR+lJJVyhc4gYH2vR7/fpx1otvsJD1QMR0ouf/+X/wYrp0/yM3/nV3jj/Bo9V9KLDL4Cz5G4ylIvOVR9j4qXfs9BkFByHXoxdIchvUDTDtNLs1pxuHvJZ6nmkuiEfhCTJNAaxvTilHDbj1Mn0XQFRyuCQ2VLVVrmgIoPJ+47x6d/4Lt4+qvP8sJLF1nb2OLSVsDcose5Wsx6BC9s2bHgUqYAmzOGQl0YDbWpQaW5+xjCsaNWncjk4ET2fnZMbLaTSPGEFy2EXCHEuMubM1BmLamTYnaTurhOYMQZKwDNRW9ZccYKT0X6uc4e0xbOLTs8Pq/oiRIfWdXUKy6NUsyDH3qIYbjA/+dffZ6v9gWdWNKPLVuBpR2nX7jiwNG6w2JJcfehOR44fZj5hWU6scPFtV1u3r7Npeu3eLsDnitolH3OLvvMzzXxhKFeq+I6DkEYUin5JNJj0NmnPRgiHY9BInjj6hrtoeGxquX73lXnhUGDp15ZY11KOpHBdwSegvmKhyMtCzUPz/PQSZQSCjwPiSWMEsI4JrGSbqAxQrDeCgkSS1nCobrLsXmfBR/iJKE1TOiGmlBLhrGhH1tinY4xNLyUUDtHwl//9nuQ9VP8P//XPyWppASG0HWp1SqUww6Xe9AO7GjXSWLGBWO+DSBnIMUWEjPWvAlM1kQQgkTb0exwkfxqD+R8dqIHPJkvWhxbmLyfkEOfeokp4nsZjGML8g8yD7tyDL2MdrFlX6Ybp246D81FzzlM0jmN2x3Dad8ysAFfiSynazGNmo945gqHzy1z5PQi7mt7XGprhllvc8mHQxXJ2dUaD55axa/MMfDnuNmL+MKz17hyY40ruwNiYK4MZw/XuOvwIlVHc/LIEv1IsVKThDjs7u7TqFXQwmHQ2mO+4hEb8Hwf0+6w2ihjzYCnO5Z3dQZU9IBbVjCITUr3cgV1X7E6X8WXBleB60iU5zGMNEopXBIiISj5fjq7IQSu41JRgs4woh0a1nox19oxc55gpeYw7yuWag6xNgQxRLEhSCzDOD2v3VjzHedcPvXRJ/j1332WekOybQRhpPF9BzccsBNaOiEjQkK+GSqx6aqJHKWIbUpq8KRFSktiUzZOxZFoY+hFFs8RhXywyCedCrjiHZUHcShwxMQdnlxkvmgLxyqpQa4PUzAZC5WKhw4jdGSpV1OCZZpDZMasJ1cfFA07L0oiA3FouBk4HPI1V/qSJAg5pkEGA3ryCkePHGb10i5CCA7VJKcWKty96LO6skp1YYW+cXn28jqvX3yGa7sdQqAs4fhyhZMLZc6dOoxbbSCTgMVaichYlA0pV+tsr29xZHWJ/U6ffqeFKzJihRA0Sg46cJgru9RK8yz0An7trQGOEgxMKg7kKai4goavEDqiWirhKmgPIsoOVHyXxbkqrXYHpEKiiRONchwUCY2ymxlsgrXQjwztQHN+L8YBliqKE01Fs+KhTMwgBsf16fSGgOCDj52irX3On7+KcgwqFISACEJC17ATZAanxwBzLlGnCgWlyShfXsZGcoRAWkM3sDRrDu968B5efvM8NjEjqbgiG8YyKXFWmDY60Mh1xJ3VXWYrVwnYDBhN26sM3zncqPFLP/s9/Jc/+Uu+9tIVPCzKhcCkhqjEWE3eIEbVde7FfTXOL651DVUliGJD7Ehaw4Th0BBcuspnvueT9Pvb/NGtTSqe4NEjFVZP38f1tuH3v/gGF9a26BgoCTgy79MoexxeqFGr+LznnsM4yqXdD1hdnSeONXGvh/DL7Ox3qPgu/WHEoNvGdxy8ahUlBU07RBuDRlD1JJFwWFElBmHE7kCnSlWOoOIrFmoe9UqZ+ZKg5rt0g4jFeonEQBRHbO3soXHBxFRKLqJUIdFprtcPExBQ9SS1SplWd0BJWRIcgjhhe6jZzD7vg2eWaPqaXq9HpA2PHa7w4W//KBevDBm0Y0KlAI2UUJaWjhYM9ViJoeSmM8qmoLeTz06bbPrQUQLHGoaBxa96fMeHz/Ezn/sIv/uXb/DMS2/huhKrzUgnPJ81SXvBotAdmSXeRuYBOYhY2ztsBBZiymtlzy+5ktvre2y+9Sa/9k//On/25Zf49T/4Ks+9fh3HWCoeDPXYqFNvJzKYxo6095KMqtGLDO1Y4kvLjUAQxIaSq/D3eiSVGp/5/g/zb7/8W7w1sGzt9/Hqt/naKzd5/nZA0xcc8x2W6z53rc5xz9FFupEh0pZGYx50jLQmy8cUncocw3abqNcithLfEfjlCkbHSKvp9kL2Wh0cv0QcxVTrc1SkIBj0OLnaZHEY0e4HaGOplFwWa2USFIkxBHFK53KcdBYzCDTKKyOlixuHVKo1gjDCRAlBbEgSTcWVCN9nGGuiRFP2HFzXIQo1FSVIhKI7SDh24jivn7+MG8bEVnB2tUxpboX1i1+m6YOfCaVrIUhImS8TA+WZIebrxkaa10DZETgYekOL47t87lse4me++/3Mu4ovPXeFP/qvX8B3wBg96pSIgoHJfJN6FrrNCKyZHNOw2JwNMyXKKGZvSJqoTyZUrwx48EdPvsjH3nuGTz1ynI88/MP85dde4Tf+7CWeeXsDE5t0YYsSKTXIjkHaxArC/O7M7sJWYFktpdsofWUJLJQSuP7G28ydrbFSlbzc0lR8FyUszbk6K3sxj55eoF4pU3YlC/UyzUaN7k6bdx1v0m21UDJjeDiWaNAnGAQ4UQi+j+uU0MGAoN+hUqkQRjFRMMCr1Cl5iooy1BaqbG5uEceaRq1Cs+JSdkC6LsIkONJikhDf8Ym0oeo7BFFMnBhcz8dRAquHWNfFMSFWazpBQslzcJ0SSaLpD0MQknrJJYgNJolRWFbnqwRhTFloKo4lGA6oeIKyUCxUXW69fZW/fPE8wodaaDBC4CqBBvpZjloWlv0oNch8r3I6UyNQSiAxhIFFlh2++xMP8le/50Mcq5f44pde5OUXXqOLS2Al2poCLmwn7MUWaDL57hZ7IEMc0bGKtmsnmLGuHAOTBzT+7FhtVFuQVrDTj7m9ucOSvom3cIxPfuhR3nP/Uf70q2/xm195m9ev7xBFFuUImr4k0nYk0BMYqKp0jiPU0IphoZRVW66k7hhqPnT3W7z5ekCUGHoJrPciluMwzYukpVb2qZY8ludruK7iylab+1YbhEYQ6hirFTvtHl5viLIarTWukgijIeqlE3Oug8IgTEy97CMdhQmH9OKE61euYaQiji3DIMSTFhPHDBOQwlCrSDy/RDdMwEQIPDzXwyFikBhia4ijGJwSO50hUZKC5HEU4zgKiyU2FtdJvYivbFpFmxRTbHViaiWPxFpskhA5klgLdBjxxuUdbu22OebCfmSJhUTYSV2abpKSD6QQ+CorgFSK5gWBRXqKT33kQX7qu97P6eU5XnrpAr/7F0+yu7vNyvIijUqZMDGZYdkZY212al1HUZbjIN7nzMz9MpKBtpOU+1xXz0wNqFhAI+gMDddut3jizCrt7Q3219YYao9PP36aD9x/mKcvrPOfv3aZVy6vYyKD74IREqUtMsOckhzEtKkUT9kFIyVCGJoVRUUlnG9LuhHERrDbjwhjQ7OcSgh4jqLqCrY7fU4s1jlaFey0++x2eiw0awwjgxWShu+w2wnAauqNCmt7A2QScGhpnkFf0+v1OT7nMVf22NvZRTVq1M4sMV93ONSsUHdKdFodup0ug0Cz1e4TBUNu7PW4uNshFApcByM9BpHBFQbfdegGCYk2oIfpd5UCTxqkTGGlmu/gyoQo1gipaFRckljTHcYMgzQ9qpU8oiBKCQQxSGkR1nBps89uL6BUTm/gyArqjsBi8OSYKZ2jEK6TsqiVtbiux/vfd5qf/b5v5v7jqzz31Kv8v37999jb36NRK3FoqU61WuJyu0M/znr7ZrLXS0GEsmhTsqBwNt5+JcaU/DGBUEykimbGopJpZXpZaKt0Yrh8c5tBfJxhf4gymmTY4cZbWwi/wYfuOcGHH7mHJ9+8zeefvsiLb19nMIypuOlhOplQkLVppZYIwZIPypMslyzC9dluDWl5y1ibFi7tMM2dGmWH2KTwgBESR0cEQUgn0UgMwi3T63ZRjsfiwhy7rS4Cg+e5GFlGR/uUPYftrR3myg6Pn5jjZFWzcOIM5Qd+hENnV5mrlWB3h603LxDHlsNHQ9bXtqlWK5Q8Hy1gf2ePzfVtbt5c42tXtri4uYmqlFmZq9LtD0EomrUK3UDjWk2SJAxiQ9kTeAL2u0FaOHgSz/MZDIdYY2lWXPpBhLaWuWqJ9iDGUal2YVlahFRsdCK6EXT8jGIlBGVXECf5/HRK3fclxNoyDKFZL/Hh+w/zuW/7KA+fO8XVN9/m3/7zP2RnawO/WqFSKdOKoGaHzC0f4o3z+4QmFQfI1bqsmNTjLi4Ql1O778iOIf/Zme77ItK2WP5ustCiKyoeTNfK0loC4PLaLnvtIf6wR984BHFaqsftdbZurkF1gROn7uf/9kML/PnLS/zBC9d55fouNoxoliGwqf5JaGFgFPc2LbuRxFHQ8BWYGMdNc4mak+YzrX7IQsWnWXbZDSxNHXC06RPrBG0l1XoDJwrZ2A6p1x02d9vs77dZna/S7oes76yxVHUJEoujFMu1EmdWajz63T9M44M/hBD72Jc+z/pf/j7tjXX2tvboDIZ4nssgNKBjjPLRCMqVCgvLR6jW7+bwyRNcuXaTFy7f5sJGhFEOR+bLtHsDrJAYHaOkxFUOJtEsNCoEcZ8w0dQqVRZqPu12FysVUmsskqqnQCiiWGNNGq7nXXA8n06YYICulhhhqDgCV0l6YZJOFmYe0AO8apVvvvcon3rXUR45tcSLl6/y7555CWf9LfYjQWOuyUBL+kGfRsWlpEqc3+yx2xmOZoZMYSI97werzLPlY7Ru1vIyhUmpIklBiYI0x1gpSxxYzVAcMHGkOKB4IKXACoiiiDdudWg2qxyvQRwnBJElsAodh9y+ucb17S4iHHD22GE+cP9h7lmtoxHsDZI0F8pCRL3s8uCKTw/FnGOo+Q4nlkoMSiu8dP4mW0H6hQ5VJM35eS7fbiGkYL5R4djRFdpxOkfSbrWx1nLq2DL9MKHd6XJ4eRFtLMZoGhWXIIqoV32WypKlRokP/ch3s/CRn4Qbf0H8xX9B+5Xn2Fu7Qa/bZ3FpDuOUwK1ScgVuycWItOfrzc2zs3aL1sYaC3WPlUOHcMtV/LBNmFg6Megkpu5LKiUfbaCkDKVKhd1eiCssjbkGYRCw1+pjRJrId4MY13VQUlAp+VhraXW7JCgWPcODxxY531PsbW1RK/sYqSiVS5RdaA8S4gzPq1fLfOThU3zfh87xwPFldCK4/sarvHZtHU9oGiomcqok2hDHIVU3nab7yja8cLtPZxCT5OLqI8EpUdheMP45FxlICqF0RPCzhcF0WxCCnCZz2QMrN9O1pHnFOnK9WR9wf2jxyg3+6KLl1esdPnlvhbrSSGO42k0Qrk9VJVy5fouN69dYOnyYh4+v8sSZFd64tsVvPX2B8xs9So7GwTBfddlAUpVwZLlOs+ZQk4JEulgbESSWSFuUMPRiwzEHqq7kubeu45qEuapPZxBSLvnc3PMZDGNq1QphFLG922JlvpZ6fCAY9FFLdb79x76T5RN3oz//Swy2rtHfj3CSBKe5zO3E4c8u9NjrWcIoIEFxYq7CuaNlDrkROxtb6FhTqtXY3tmj27nF6WPHOfHBx3j2xdf58o0+2nEQQjCMEhIrqHgevTAmjGM8pfCjgChKGGho+i77wwTPVSgBe52IM8vQCSNik+Z/DpZBbEAnSJUOc5UcD8dzUDrONiwpFhs1zh5d5YHjR2jt9XjpxgXm5ICGE1OeO8Kw0+ZmX7M4ZxkkEUMheKMjuTJ0eM/JZcqVDl99awPHSWdKik5L5LJumXqFmZrlnZwRGqdajp0ojmdPOhV1QUbDxiKdN6UgTu1KCGNYKFl+8TP38Dtfu8b/9nyLE7WIbz7uQxzRjQyeE6Fx6IVDGvubvLa2wdzSMs3aHB+89zSCW9ze3WdoBH6lRDPWzPuKuZoLjmRpoUZgZFp9qzEn0cgUsDVJDNpweHWB+WYNsduh5Dmcv7XHXfOCYd+w0QuolD3awwhPCmolD6zhez71ACsn72bwtT9icPtNttuW1abPy705fufJm1y4eJ3t1mAkcKQzRdI/azR54J6jvO/YPKVok8QIrHSozs3T399GdLo8/OA93H1XyG89f4PNToBfKqWDP7FhGITUPElgBO0wHa90pKUdpTd2OVMtH62UyPJ2J5tvCHU63dasOCglKLkOAy1xtGU3EFRqVeZWj1GqlHjq+VfRvT1OHz/EasVhmDhEVqGHAb6rUCSc7yku9BWr9RIfbQYsOgOe3+sWBKbGihg5YwZhx4oWMhXJzNVqJGP9Ggo8UWfS4OyBISJTqDyKM6Amm5hTBUUEbdLq6PyNTW7eWuL9jRaPPVbnC9cj/sVze9xfj3lwyeHGTodGs86K79GPFY6MWLtxnfbgCvW5Zd531xIvu4Inr7dxKlXmjOXYnM/ifBXhCsqeGH2uNpY40Xiui7CagVFEVjJflrR6A1rDhBIxV3baaSKvJVJYTh4/ijIxu50Bnkq7EN90psQ9995H94WvsHvpDUx9mSNH4L++FfCvf/trRL0eWxpaiSDIFtEoAdsaasM27d023TNLfOt7TzJHl24voDcM0yJg2KEuNI9/4GPMnbqHX/jX/4WjZUmYJPSDNEdTSlF1HDbbAfNVH2MsnUCjJAyjBEdJSr7DILFYO65sjYaq66b5lzE0yz494RJZy/pQ0EocFkoe7fUbmLUeTU9wZHWemmvZ60W4JZ/OIKEU9LglfP5y30VIj3ONhIbeI+wZblCi0w8znNZMKcyKUR9ZZr3kPMSakb61HQ+oFwqSwpoGW9AdLlDpZ6x8Go9OihEOOBIUUrCx3+PafkAvjNlZu8Xj/h4fOeqy6y7wh+sut3oGr1Si5kna/YDdXswwEfi+Q3vvNtHGVUQ0xBewcGiF5aU53IUlGksLLBw/hrFqJLATapCOgzYaVwnanT7rOy0a1RLBcMjW5haDIERYzWK9RGsYEgoXjOb2bo84iYm1RemA955ZJOgPCLYv01VNFhzNq9uC/8dvPMdup8ebgeTGMKV8GWuRpHO43cSyFgkuJJJgb4cnX7zCXuSQDAe4jsIveUjHYXdnn7defYPP/vD/gc9+y4fZ3tpPu0EyzQdjKwiThPmqIjCC/X6AROM6EisUwwSM1iPFCM+RSJFCV9WSS9VVGGsINZQrFRZrHp7jEEUJu1s7RIMujuuTWEWsYa8bEEYxolylH4U83fa4ZBdpKlgI9ui39tkLDL7vMUxgECbEI77fWDI4922eTNk5tiBkoArds9HeF1HclGSLkriTPbeoMLo33r6duX4xxX4tCNG0hob1doInBTc6hit7AQtJiyfcfY6VJbe1zx+8ucOrWwOEjtjrJ7SDBMdq6rU6Xr1JNOwTxyHN1WXmlxbAWqq1EmXPR/neCKN0BGht0uFqBJ7n4DuStf0+niM5emiRuWad+WqJVjeg5rlUFBD1aVZd5pp1hhruaVoay0cItq6TBDHlqEcUR/xPv/cq13aG3IwliTFp31cJSo7EdwU1X9LwJXUv7Tb84Y7khSv7PLcW0VyYT3M3YL8f488vErfXefvFl/jY4/chHUmUGHxX0YtSrC8/o1EUoY0hiDWRkUSJJtaaQWzROkm5hbFBG5MpwWpKnqJa8gm1TnPLkofrZvCUpxDKQVqDoyT92KCTCNVo8oUbQ15a66LKNSrdbXo7OyTa4Lg+/TBGOmlHJtT51ncx2osHeVdLkBhBX3OAGVNU65eC8fbF4poGW5DoKMr2FlXtJ6T7Ra7fnLFczLhrkljY2mvRosxyWeAIy14MG+0BTnuLM3RolEtcr93HX+x4SM/h+JwHnk8vgXgwYLGsqDngVmqUqlVKc/OoUpkwGKC8NM9RIgVyozjBkRIrIEkSKpUyQ6Mo15oo1+faRosojmlWHFzXBakIcKiVHHq9Hr1+n+WyQ+KWiTu79IaawTDkWiuh142Y88eahp4jqZcVcxXFasNnoebRKEsaZcliNQ2P1wPY3dokcBoE/QGDIKDZrOJ7Ltt7PZ79yy/Q29kG6bLTizPWkEmrW+HQHUYImwLX9UqJ4TBlfzhKpXQ3Y9L1EQXnEGlBaxgxiBLKnkPZd3H9Eo7jYQFfSoSQGJO25GqO4bpo8lq8xHythu330HtbDIcBRimkSqNKqeSxkTh0Onu4E/voJnu1IlPkUqI4W2wzjqDNYBtb2IEnxhqEthCExQQcMw69uSJT3mbRGV3b2DHFygJaW7SE33n+Fv/sK+ts2jJV38EkBiscHM+hHyXQ6/AdR2IeOTHHi9EcL/U9wjDGjfsYmyCEwMkO0konVXofRkipsDoh0dniFmvxSyXAEicGISW+51BRcGunTWt/n/mKi+s6ONg0P8nCx2AY0As1dZlQKZcg7tNvd9gNHbxKmeWSw7/8K+/mBx9fpmEMUgpqZUWz4nBorsRS3afuC1bna6zOVal6isWyoG8FQb9HPzSgHFzXI0k0W7sdBpGlu7vFtbXbKCkYxJpIG4yxJHFEbxiBlLiui6sEcaKRSo6GwpUUaG3HQ+RCMEygG2qshWGsCRKDBuI4BqvTLewY5hyNS8I+PpfcwwinzONiG9HdozeMUK6L67oIa+kECYly2dc+X7mwx4sbIVqkA+4i03Espmu5HtCCl4m+F3XHGdO+rB3JUqVSLZMKp3ZiwKNQt2RDRgJHpr/J2bD5DHBRqDzWsG8g2Ojwp1HAp+9bpFL36O51GIQaKSXd7pC313ZYilt8U63MtqyxZho07C5+1KMTWYZGEPX7DIYJKgroJW2q1RK9vkaqsQpUnCQMoyQV6jEaEw3Z7QwpKUEsXOqepFqv06z5+IMhe/0QY2AYCxLp0+102E98ygquBg4LdYXT7zKMQmyyz8c/dI7Kcptf/erbSKFZalZTJpBNqM83cf0Sm9s7VF2LIx32rWEYJ2A1iVOm0+6kZ9EYPM8hCiM6dkjJUdyOQjqDiGatmuZMOqBULmO0xhhDrPXo/HvSILyUt+Yoges6aBzm/YTFqovTVVgknX6ALQeUXUsURamhGs1Q+sTzxzi5PA87a8TdffqqwfV2RNVN4eFIw1zV48HlMpe3A15Z60EWbaJ84aPIlt2IMcnAWIsQlp0w/VnKcWFiRuoZooDt2awVN9KDGVOURSazUJRctVnyqLMle8WpOG1SOlVRkFLHlkDC650Y5+11Hlio4niKxTqYvsW1MZvtgGbNJWz3qJsWVlbozy3zVk/QG+zjKYj6PfrdBLtzm705j95+m32xQoxEG3BdQVWZTNBI4DgukVU05+aoS40FBkLhJwm9vmG/N6Q9iHEdh0Q4BOEALxoipGRrp0MYRfhxQi9ONc2COKFaSbBKYOIY4Xt4roMwMZ5Tol4ts7PXSvNPv4yPoRcNGcTQG4REsUUnEaVKje4gJtCW4SCgHXSJkoRIg5QK33PoDgKEgF5/SGJSuWEl0563JwVGawahJtKWklDoxICM8TyBkJJ+mBBEBkel3tQohU40VgjiUhV/+RBq0GV49Q1iAxXfI7SSrfaQpgM1T2KlwrWC19faXO8ZIgvhMCWi6jgZLdfOlyEWOAmp/qMZi6WP224CJeyoW1LEBp0JokwWYydnOe1IpIip/bvWpm8sCioKMpsX+OgT70JFbb7y4g0uuRL2B6y3LQtzJR475LBYlVzeHnC8VCLSht2hAbqcrghCx9IrVej2I7ZvbXCra1no9ljwa/TiCLuQtqBGgnBCgHIBGCSWvc6AsucwdATdYYLvgA0dfM9jmFj8cplapYynYBgMKLkqlVoLNE2VMBgI4mzXadlTXNxt8/kvvs5eHzwTM+j3WW7WsEbT6nSQwrLQqNANElqdLr7rslJPOLFYZrMt2Q/K7HRChIB+GOF6JdrBkM4g1f/rhgmi1absOuAoYpNuWIpNGvLcDOWVysGKtAhxhEdiDFIoYm1xlSWxaXkaaY3RMUZbrNVIR1FzJf2bV3HQLM75+L5Lw7XcHljiWHNypUInspzfiohiTb0kaAewUC/xE5/5Jl65ssfnn3wBqVJavsoljzP8L5f4yFETnZXHNhtaklN0P2NFEYjOQq0QI5MWBajRFFioQtjCHls72seRG6Sr0pYPOxv8i1/+KZ5/9QX+zW8/yeFSwmIZvroW8NaO4n1HPWKdEAmFJCFILJ6r2GoH7LdDgr4mNi6tVpd+N6FhDTe3ugigsaAnlrCUXYnneghr0XFElDjUPegEaZNeeh6LDZf2MKHebOJKy9buPi4pEdREFqkTyhUPhQvG4loIg5BdmvzOi2ugU16dMRojFMPY4EtB1XPoBhZhNUkUUCmV6XQClmo+Z44tst26gSdMuuEySYgTjXFgpxvQjzIJNZOyUbS1GJPSsOKskjXGgpRYY8AYrDVIm635ymY3amWH5bqDNRHGQKQtwzAEqwljjU4S9ttd/IqkUSkTGIEdhFTmylzYj6iVHF7dTrjRilgqCyoerFQl3/fN9/Hxx8+xsR/xn179YtqCHU3B2ZHoeW4zqaL/eD/JhOKBEFhjD8yfO6IAw9iCzP+4uCj42ClRwnx3m7ZjoXAl0sB//tY2X/rjP+H7P3YfH/yl7+fPv/wsX376Ld5z1OWF9YQvXA1o+pKT8wFHfA/HTblyG90wW+YisFazvj9kb6BZqQqkcKjX3NSlZ19Am4xMiUk9ge/ieh5+vU7JxCnfLknoxy7KK7G9u48r0gS9XC1jRIRUiuvbu/z7X32e5YbH3UtlKr7Ltb0Q2b/G+s1trgSCvrbUHDftPuiIUAscqSh7Lht7fXxXYW2CJzQn5ipYt8RwMCDWSRq2kLiOA67PcNhKh3+yczoIE6TjUnHThC/CQRiLsZqFikd3EBIkmqrvYqzEU6lAr7Iaz0l/F8QxRqcydkGkcZUahcxYp8u0fUcQJjF3H2oSS4dbO9u0Q01kYLEkWHAs7757ju/46PsZ9iP+8E+fYb3VZXsQj4RIc+Z0Ljo17gdnYLNg3PHIqHW6IM9rCtuYnEmWvh2JjospRaRpebZc6FBbgc44ZYh0zsBT0NKCp67tcv8zzxMJnwdPHWe+PsdfvniB63u7CAmtyPIfX23z0IrHB4+X0EnMhR5UPIm2mrorCHs9bHmBvTik6iQ4Pc1msEfTk1wx4DhQ9hTaaGJtkMKA1ey2eig02hhcVxFqQVkkOGjmahUSylgDFU/T7jv8u5e77A9SofA3nZRa1tZwspoaxHZoKbsCRwoGw4hqzcX1K0RJSD/oUfEViTaEieZwWfAd3/JekvI8vVaLxCujrSaIU9nWjcjl+s6QKOscuY6DsQI/E0+PEk1iHaqeA8bQGwR4SmJwUiV9DELIbJGNpD1ISEy6KclV6UUOYkPZ0yOpY0dCjEMUxxyar3ChI3nqyi7bgcaXggXX8t4jLp945Cy61OAPn3yT1vpNjqwssBtLukkqD1LkjCaZCmtxylGODKy4ostOMGYmCKlFaVYyUoGZ0HYZb09S+R1QgF3yOyKyKSVLjmTZLBe3+gweX2Ht0mVuvHyZw4eP8JFHz3FkdZ8/e/kib2yF7Au41o65uR9x/7EqJ+ZL7LeH6Q2gNYmGktC02gNqwuP2bp9orkrFk+N5ZalSZrNMPaMrDEEcglfG87J1qcmA0DhUfJdEulxbb1Fx0zHSEIf1oUVIwaYRbGZqVkh4s5/emL6TztjWSw6e69Co17HWcmtvQLNRw1eSVreHsQ6PHXU4ds85nvrqa8RW0I8lSRLTD0Pm5uaY73cYDA2xFdQcQZwkSEeCcIgtxInFCp1uNcdgTJpnJdoQJxptPRwl8VV6s0ZJQrPmY5KEIAFjNWWfdMl2Fgt9JagqzUD4fOFayK29NknWz1/xLJ986ASPnj3O1VubvHnxOSKjWa55WNfn5v5eAYIbS46E2dSjzYWKpjTx7dS6r4kR4IKCxsSwcD7xPmI5MLmgeJqoMJJytUWMEIyEtd0OW70YgSKRJS7e3ODlF57H0SGffPeDfPaD9/DoskNZGcplyVeu9HjyekDLOJQlfOjh+1i561Geff02cZyw1g7ZHUbUKz5GyNEar3Y/QicGX0LJdxhqwfzCMq4jcR3FYqOEFS4WwcrqKsMgplbxmG9UqPqKiqc4vehT98ARBkdkqx9ESokvOQJfSeolRb3s4khBuzek2+uxurxIEsWEwz4LVY95FfGDn3qYnY7l1vnzONU6g8EgHV31HAJVIW61MNmWdkelkErFdyh5LlGc4HkeFU8yjOJUQUxJhnF6sZWUqXa20KPlM3VPkiSGYRSPmwUIkiDgxz/zCY6tLhDElhs9w5PX+9xuBal6g4XvfXiFn/vsh6DU5M+/9iLXrl2hVPIol8okBtqxotULM3WzscZNzohyBKOImToeMQrJxZVilkLftyDd5phieicmZzlz15eLDMrMGtVInsGOSAxq9EHpGKYQ0B7G/O/P3OCDK7DkJ6wnElzF7VvX2IsdvuXTH+eT9x3iz169xqVrt6gI6BvLpX2NF1v+yc/8ADdfeJH/Zc9SLWlWfM1Ks0KjVqXsqJEcxErNxfddIm3oRxZHJAzDTcpSk/gunlMjNA7GaOztdXqDkJLn0B8k7PQi6tUyd5c87Po+pUQipCSKwkxjOW0z+a6k5js4mVEiUta2Dfq4xJQdQdTr8w9+/gf4wAce4/f+19+k3e2SWEXJkTjCkCwe5Q9eWmd7z9DWqbazI8VosGoQhPilCnE4xHcVrlIMolQmKd1trMDodGWFdNILajSNkosRDv3IpEP0DghrGEaWJ84e5eJGh3/7R0/hBhpPCWxseeJUgw8/eDdzjuH67dvcuHCVZklhnRJaWxwitmOHG1e2CLPtP8W1HLkqf44B5j/rUei1oz0yeQnhSktkJheQpHPBRZp0sSVXbBYXBpeKe9hyKpa2aVvMEWO91UFsud6GvrfEfXadexckGx1NYB3A8Nb5t1kcdvnw2VM8cfYon3/uPNf2uhwtJdz90OOcXRa8vnudWlWw3o05Xi+hpOL2dovlhpcuZLFpV8ZRDkjJIIhYKgkqrsPK4iJRGLLf6RPEmrlGnY52KXkJFV/RGSbM1Ws0Kg6tTpejy3Moz2dnd4eBUqk6gOemQkPCUiv5aAulcoWyY9hthZR8KAuJjPr89C/+LT7613+ON/75/4Wbb71MX1VpDSKM1sjV4/zF2y1ubXcJhUiXJ2LwlIuXqQ+ARJgYRwqGkSE2NtspnCrh+55HEifEJvVAVdfSKGXlmOunIHxGDmkNEo6sVGlv78Cgw9mTh9lbX2e5UeLBU8d45HiT3vYG19s7XDYVfM9hqeYz0Ja1dsCeLVFZPoobbjLUAa7KZ4HSZM/JSBA6C3tGiIkdd6pwbfLImK8hEwU6l1OkSc/SfrEz1mnnU/XT4+uj7UWMxW9Wa4qfeO8RXrjg8Bcb23hBm1PzPlEc0wsNhysOL7z0CkmpwV3HDrFUr2DDIX/7r3yavZ1d5suWar3Cre0+3UQwFw1wbYO+8VIwXKbCj4MwwpCGyrlGDUdJBmHMcJh2AiolnyiJCYc9mqtLCBujHIkjNINhghSC+bIiDHs0fI9GrUSiNUJHlHwPRwo29rpI6WF0n90kwBUCHSa877G7+ez3f5y7n/gYV/7N/8z5P/oNvIVVuludFC+bO8KLV3bYu71LnN21rpJ4SuK7Csd1SaIER+i0l6oUwhEM+xEy60J4rpfOEGdKT1JA3YPVqqLpCwKrGATRSPizNYBGs8l8SeOagAcP1Xl5MOC+E/OopMObb9xEGzi8UGGwZ1ny0jHI87shfW+JuZLDiujTs2F2rQt0qhGvLx0ms4LC7pK0KNUz9kwXaX258Th3XKuOKOyIsxPgs8jB6sLiGSHsCAknUz5VDtzc7tDZWeMet0v5+Cqv7c3xyu4mx5Qh6PeJqnVUuUx70Ofa9j5lKfj+H/1elk40eOlPLvPAyTkeObXE5fU+a92ICoaaTlgulylJGABhYqhZM5pF9ZWlF0YMgxDfTQHqhYpLojXWc9jr9LHWUin7VFxDLxwzeqrVKlIGaGw60KQU1mriRPCJx85g2ltEUcxys8E9p1d54NwZHv2OzzLsCb70z/85t998ib5TxzcRhxYrvNj2efKlDTqtHsOsiFNSZPt9JdYkhIlMAWMlMMYwiG02Qywzz5eu9dQmjVSuEvhCc7SShvdK2aWf2HSeOCskEwOHF+ao2h6HFps02vt0Tx3lq6+8yYkmnFlq4oqISHnUnCEbQ8Ubex71Ro35aIjX3iG0TbZ68WjDVa4LKTMugBRiZHw5LqntWNJtvD3VHlDJz2eHndmKHLawkXJSrlcKMfJyebKZy++GSXpySyo1dQ0Mgoj9yGfe7uHsXuKb5hbYmz/Ea2sdButDlqtl6q5hWPLww5hGvc4HPvEYVjkkvRbHHrqL00cCInOddmQJjcTF0iy7OCoFXQeRZslayiolq/YGAYn0aTYb6QzHXDUDyC3IEtFwQKItOIa9wJAYQaVaQbolwt4+niPxylWGcRtjBbHWxMMhDy2X+cn/7u+yffkiXq2O9RsM+gOe/He/yY3XX0Yoy9W+g2NjtnF4dj3gpavrKTkguxrpjmNLyXHSyTdHItGUfQeBZbebIJVDHKd0LEcKBmGE1mlckVJQ9jwc6VAtCYwjWKi57A4sHhrpSHpJOj573+nDLC35LDY1/b0tPv7ow7x54RKhNQzCiHk3YWOouWWr+LV5qr192pt7eNLQaPrUfAdhDTYbVHMySGWssG9HsIvIOx8HRO7tKH80B2A9m4kT2eKwuZ3YE5xPHosC/dqMtpennlHJXClLHFDQHMSw7ARUG3W2ugm7rTZCtLm7UeOy9XlmbcCZskDrmHY/5mOffJTa6SP01nuUS2n7aXPjdqpYaiHRmiSOCNyU8aFNSlP3pcF1IEgEwivTag1xJTQqLr3+kJ7V+H4J5SsSJF7JIdYxTqlOxfVJgh6b+zvM18uEVtBtpeJEVkj2Y8UwTLj05pt88U+ewu2us9EO2N1rUbZ9QiupNJqEwwGYlJW97TTpDW5TlYYgO3Y305DxPQffybmMoFO8JRUFUoIoifE9h2rJpR/ECCFT0XcpsDrBVzAMEypKkljL8nyVnSDGGoNUpN0foOZZFo+ucPhGn925RT726F383pOHuXH5OjUFg+Vl9vpg44RgbwtjNNVSqpPneT6OjhkkRYXb8VqvMQw33g3CzEXWYmK2aFIZJq0ZpjSAD+jpM6XEP5LXzSnpOmPIullJHhkxWjdvhOCFWzvM15ocrblc39MMEkEUtCmHmkceeQC/WudPvvYaGMmxhoXN60jvLvrb+3z17ZfY3mlTdgWu1niVJkkcUvEEJTdV3Qo06Cig4kmu74cMhwH1kkDHIcpxqVV8uoGlMwxYlJqqJ3BcRX8YQxBiwiHdIGG+Xqbb7+Mod1Rc1WoVevGAdmLwK2XccJ8LF84TOhU832On79MoO+hwyEYrpOxISkLwoOrw2PuO0bM+L124xUtXt9mMoORJqh4okQoQdfpD/NS6iKMoZUd7LsYYhlGSMklMKtXrkWKEJc8l1JpBYomtZq5R5eLmAEcIVueqhLs9yiVBsH2drYt9Dh0+QeAt07l9lWMLNV65oDjcWOZdy3M8f/EWm1tdlhoKpRzCWFOrlLg+kDDsoYsSfflGUylGchw2w4FzgqqYYtBbwUyloRHLKt+YPmsD+ng2c7z/etbgcc4LtAWOmCvtaKv5K7dDXl3rEimP5Uq2xQdFZA27rQEfPOpSr5aIUHzgTIPq3iV224Y//o+/y7X9mBe2DMOu5pd++ts5c+Y+Xn/hFSiXubLVpRXBasWyWHO5vBfRjyxzVQ9Xpp2L/UHKtsYalueaqUSwIxhEhn6o8TyHhapLP4zBaErlKkbHdEMo1dLxyE53gMJy15zLybvPst0NcKpzeDJd/tftD7A6FZBMMsp6qx8w6Lbwkx5nThzj1JFl5m2XMIrZ6aWeZhAmlF2JkoJhGGeYoAMiTXIGkRlpCMZR2s6TFo6v1DFxzKIToYAzR+e5tadZ6e7wN//aj6L1kGfO73Co7nJPZYhXqnGz73H+tVew0uXK5j6rbkLS3+P1jSElL2V4N3yF53ls9S3Xd3rshWa0ukEUlA2KlHsx3rMwHjYqbE+V4k46axTHMhnJao15gPmo5aQ6lh1liGM+oDaT61XzQB5mjBXHgdAYnrzcYv60z1ytjEuCMXB1b8jljTbzImLBSdjZ2qO71uY6XV7bN7z7hIAg4hd+4pv48b/xWX71f/i/8qU1yzm/nU2K6dGgtiMsUil8qQHFMJE0GjV6g4Cy1Oy32yipqJRclBQsNqtYHbHeCtIbJmMM94YJjl9lb28fhaFUKtEOYzwH/unvPEMcxvRjTYjk7KLP0TkfX1mWSpIgjDHSZa7m0xlGaARbNy7ilht802P3813zdb54tc+fPv0KtYqH1CmFygqBFg7DYUjZdwkjTbXk0uoN8RxJxXcpuZL9boTrCjqdiLaX4m9bHcP1/T5h3zLY2+Cf/r3P0ev/Oq9dvElw/1GiG9d55qpk49Y6DxxfxkYRW52EfskjMZaGr6iVHCpKsNEJ2OgZSm5abHTi8a5hbSe7ZmMGn50Q4h1zBMd2Zackd/MxztQDZm5UCnFgs5eYkOkVo5jviHHvr7iMTo8wIDEySm3TyS1tYT3Q3NgL0u1AFcVeoFM53Dji9Y0ByxVJrzvk0qDGjfVtVGT4ju/7ND/9Nz7DzrVr/G//vz/mpT3D0TkPqzWbfcNiWTJXcRkmlhv7MUcXK8RG0g1ihDUo0hVXFd/BcTyGUYgxhv3OIM0htUFrw1ArkjhESEUYxTRKDqVymWFscKXmyk7M6zd6bPdCNrsxO92IQXfA3n6X59YC+njM1csslAQmSXAdJ8PzBDoesLWxyamH3stPfv+384U//xKtQYQUkmi0P0Pguw5RnPa1jclHLyXGWrQxxNrw4LE5dna7GGGpKsGRQys8c63Fa+sDlhqKjzxxho88dJRrWxFPv3yZdgQ3Ip+1zR0qjuCNrSFKCfqxoeqlVP21dsLNbkzfQidIe9RxwXUldnK3s82ue+6Q7FR3DMQBxSxrJ0VQs/au+IfFX7oSmk6qVqWkwFgxuTs4o1YndnL0JH8PNxOazCV9pRQkCXzwkbM8ftcSb1/bRXqSrb7maitmMDRYCVYbru6HHC5rIq3ZiErcvLHH/e97nL/5C59Fb17la19+nn/2+1eIJaxUHBwJt7uaZlmxXFaUy4qr+xEVT5AkcToKYAxCGIwBLdy026DSIe9yySfM5km08il76eytkA7NDLYZBBFxlOaSb2wF9IygbwShFSRCsBsLtkJItOHq9pDNbsKxI4tUiRiGEYNIY7RBeT4ol2tvv0mcxDx4bI7Xrm3Ri9K9JfVaBUyC1smIcZ5LHqcztgZr0/UC7z61wq3NXYwQrFQd5ldWefL8bfYHCULBJ86WUX4F093ld97ukEQRSaXJ3s4OVQde20moe4JWYNjtW3aGBqHSXnfDFXz/J97NXgDbrS6uEqNrLQoagmMjExOrXkeIchYOJ3cEi4kSYzwvzKSlD7SY0IuxU2TC4vJCnVFtdPZhpjitZlMFJUdBa32DH/3oY/zDH3iCk02PlYplqe7x4fc/zKX1PoPYsFBx2BpI9oeGdqdDV7n80Lfexfb5q9z80pf40jMX2THjwfhKycUVMIwNUZTgWYO2EMYaROo10htCkVhBdxAAFtdR1Gq1lBVtLEpJfM9jpz0gsi4SzTCI0nVaiaHkOsRGcHyhRMOHsmspuekqhrKbFlqtGIZCsNMNeOa1m3RFOZVj05qooPpV8gTPfuWrPPzBj/N3f/7n2O5EKClTtaswJk7SOWclwXUUrutm+jop4D5fViPv1QkM9ZJDRyv6QYRy4c3bHZ55+i1e/cpz2CDhnkWf8y2NNZq6JzA6RiPYGRhQHt/y4Xen1TmWdx1u8sMfe5SSEuysb6bGZ2ZvQRITywjzscvC32zmd1LWxRb3YWYhmMkixFpLUmgiF9dxioltl4LpJokrxpt18i1IhnT1fKcfYvZuU1eCx84eR+iYfqfHP/3FH2HB1/zJ167x8P0neOTsYTbWtrg9VNx9eonv/cBxfvPXv8TGzXV++/U+t3qpdszRhmKpXmJtbwhSslBNe6Pnd0Lmax6usDhSUvJSVSljUwwtHeRRRFFIEAYImRpcFAxA+VQ8SRINEI6fjT1qLJkei0lSTp3r4AgoORKZgcr5FvhOAq41tHsBK8tNdBhRrdeQOkrxRBz22h28apNPf9sn+dKXv0y/38NzHaKM5+5m45Oe46QMGJ32f4XVHFuosVwv88b1PRwF7z1RY1fWeeXCbawU7A41vpR0trcwpTmWvIQX14eEVtKwIT3tpuLnZYd//GMfR8cRb9/Y4v3nTlCq1nn5wi3eunSV3SAVuBwRC3K0Q0xWxWReTIriiJIYYYKTq6onS+RRCJ6ofgs6v0Vvmn/AhBfM8saJdlxhRXueTUqRQiVLjRLLoseFGxssNat4SnL2cI2PP3KUrbU1RG2On/juJ/jq069zbeDwPe87yt5+whsvvMIL+4o/vtzHARolOFF3WW1WWd/rMTCCBddQrZS40Y5xVKqhZ5D0owTHSUOxK9NcK4ljYg1KKspOOtzk+mWsjvCVoeSXSJAMB4OUp+eXkDZGYKlXSxijKbkCz1GIzBAdJUdqDZuBQCSaQzWHE8s14uGQXpBgkUSJpVLx6e1s0mnv02m1eHu9haMknqPwXCddwi2gH6RD81KIdGzAGM4eXgRjubzZoeELPnL/IV7dU9y4tYV0Ja3Q0u5FLPmat7b6LC0t89ZGF+F6nPUCYt+j1dP8g+96FHTMn7x0nkrJY7cXcPPmbZqeYaAlrcCMlFPzfXL5cLm26YKbw6VUJUKJnJhS4PxlnmqSYiAO/CTtLDHoyTWGWWI5rn9TxaPJzUqyKNchRUG4KPW1joILWz1K9Sp1z/DK5XV2I4MM9tlc3+AXfvbbOFMyrL/1Bg+fO0lloY6UHr/1569zeyj46pU+q2XFynw5veNsqmxacgXDxBIbQ921HKo7KQ6pJEYnYCydQYjrKOqVEs1KCUelY4/VkkfZk4SxYTgIqLipd4sSy7DXo1ZSLMw3MXFAECVI5ZLEMY2youR5YDXzVZeKr6iXJM2ym44HKNiJIRn2cD2HKIoYxJkAp9ZEsebW9h5vX7iCSEK0SWdQRAY+WmMIYovne1nUSZfvGAMVR9Fud6j7cKQMvl9hfa9LzUsjzkPH58FqntmwbO93efrKDtWKm85tCHh02eOXv+/9VIZ7vHVrE5KIG1tt9nf3WW24GBTb3RhkSh7QmQbNdEUbGtiPxyt5D0rdi8L4hp2pO0S+sGiCcW+ZWj4y+SIp7Eiyw4z2zI6Hje2E4OV4ckrKVMJ3vRdTrZRpJwLH86ipiNYgpuwM+KYPn+NXf/9l2oOAd505xpvX9rhyY4f/fFWzFVp+8Xs/zF2LdYaR5XY7QkpYqvnoxKZ7PSLDoYogjjXtQUg/TDCkfL4gDNnvB3SHEWGs8WUaJnuBxpGKktR4IqY3COn0h5R9l7KrMGFvBC91hyGe66REUZ1QLZdT7yctnqOoV3w8BXVfMLSCnUHCILQIL+UaWmNGNHzHcRHJgCDRhImhF2qskMRJgsg4f4k2lNyUtKB1Ogg0X/PZ6fbxFZxsurilCu1WO98kw9/53Dfz3d/8CC+2DG+1YH1jj2PzFVarHs/ejFhcPcrHzzVQyrI7MDQdS7VcIrEpL9FoTd+Mc7xcDCnv+Zss5GoL7bggUJpVqDmXdLR72h7cPV3cliTF1KqtiX1xYlq8XEyxZcQIPpjempnY4k4QQaTTFt6fnd/nza0BVWVZrFU4dvdZkqDP5mabU40+tdVl/sOXb1J3JV989ToX21CSiv/+Ox/GJkMGvTYmWzEfJYZ3HW9QEunus3aQMFdy0bFJK3gkGgfflSm0EsMgStLKPI6REqLYMleW+E66i+1kxXC6YiiRpEVMZn1SqnQeA4GQDvWyixCWQZzStBzHpTcMKbmpiGS9pLjShlYvVcNXIh2aV1KSJJY4SRh0O3SHccYokQyjJNUstOBKibSaRKcTgEFsaFZKeEqgg4SKK3ng5ALbkSTod1mtpksNF8WAb3noGD/8+FE6ieSlPZ0SdRW0EocH7z6CGmwQNw/Tand49O7DKayGZaMVstZN8BSjOY6Rh8tgFyXGMF2696Ug0JI9R+Q9YTuGaaZ3TeetXll0fXZqmr3Y35sEGSdbM7nkQpJhgKqgpCqyx72MzehXm1SO3Ec3lnS7PVqdPrVGA9wGF167ypLoEymH4c5tLmxHbCWSX/zOe/nkQ0sEe7e5+3CTOE6NmWhIs1bDc2A/NNS8lLWMEIRaMF8vUXHyyTEPzxFIm1B2FVq4uE66TqsmE5Y8wYOLZT713nfxvd/xXr714RVWPUMniNEm7Sl7KlVTMCaFZ/L9atZafGkwxuA7KcPaldBNIAhDvHKVODHp+bCGYWyQWIIwJkkSpIAw0inbhWyvbjbkFcQGVym0tpxeadIfpgtq5kouj917hButCBVrlj3JXBlOLkgWag6fe3SVz77/FAnQ2e9y5dY6R04cxra3KM8tMCgv4GnLcS9BhEOq5RKPPvYIpcZcxkFMfaAjs5EGxpNEQkwvnR6v6tKm4BGnNqQe7AaTruoqVijWHlQ3z80vr4KUmNIDzoqPmgudJHfRad6is8c9CQmC7Z19Hn//aR5YuJ8/enWD1559EcckeCfO8fabW6zvDXFd2NhroWPLT3ziAX72W47zn55t8/AhRdvUCNiirwU1EVHyHSoetBPLMNY0PUnNk/SGCSWZ7jDpR5ooSduD1kK7H2KQVF2YryiMEbzrzDI/+vN/jaMf/Xlo/SX2q3/Im08+xZ88e5E/uBITxwHWOkiZzcUql5LvE/UH9IMYKQRlBULIlLVM2qZbKmua9Ro3E0GchIQm7aXGWtAN0zHMXPQz1hlbBkuiwZEylaKTAmnh9JFl1m6s4XuCQw2PI8ePcuvJN3El3BxCFELz8CqLi2UuXbzJjzy8wMWdkJ3ONrVqhVrN4c3zl5HlMi+d36WZtLm+bYndEvccX8Ttb9Pe3cN10rw692KmsJtD5EL11qZOAJEtu7ETHZJJ0dNCfJyaSpIC3rlZV6Bg5zF9pJ4/JcvvFNawunLSoEOTAqutyPDnz7zKKfZY9TTXWzE7m5v8xZdfoq0a9MMIzxHsaslcs8xf+/gRnENnqJbKrCzWub3VGnERW4OYsog5XPewiaUdaFqRZbXuEiUJidbsD2KMTT2RwaIcF8d18ZSgXPIII43nKH76Rz7E0XtOkzzzb7j5q/+KL//Z82yLZd7/+MMc9yI2WiH9KMF3Fb7nISS0+0EKdEvFIDJ4rovEMIhT1fuSJznScKmUagyTVNEg0amiv5cBzFU1bndiU9zRcxVlTxFrQ0kaTBIxV1NUPIe1nRZaCO6aV1zf01y5tUEkYDuw3OrDCy9dIhoMuetd91FzBN96T5MOCr/kM2hts9uP+bNrhtdeepXT84LWICIKQtzeNm9eWSOwZJX3eNupoBDpsguqC9Qqlf2VE+lcsVPC7MVHuQec3o5OpgOTK6MmWVGRe8OJxcNZkREb2A5yUeq8Wzym20gBxlikgptdy0ZgWaDL6zdi3r1aZntnj8BvMjQuNaXxhOaRM/OcLPW5sRNz8a3zrEU7vLGWjKqyQZQw6A04tVTn/NYu7dBS9RIOVR0u7Vg8z0VHBqVSaTJrNaEWCBshrKA7jDCJ5vve5VO1Phf+7b+mMrzO7Y7kyrVdBgmohWM8+Ni7uf78BS5v9zi25DMcDlFKksQJruuma65cmQ2WG3xHpt/VWhqVErFK6WJaKharPlIqdnREGU0v0KMVZlak1Xt/mKBUjioIBJJThxYY9vp0+pbDc4L33LPCW5sxvXYf6QnCwNJO4NlXL+BsvIU8/iCd/YjB+g3mGxWC2KA7PeJ77uHLb68jY00iSzx5NcQXmv2+YDcSqfJCoXDI80BhGTFexnuEs9kQMV7bMLE3yX79BXAyD6NiokIZo3j5kIkd5YQ2i+t2pNiUJ6SOHA+zC+wEYSE26UYkT8LtQcz//LVtIulwa3fIlZ5isaK4vbGD21jARAnCK7Hihexv7PAHX3yN516/xYU9w1bPpAsSsSBdWp0+qws15nxoRZAYw5Ga4lDdpxelM8NpPmoxxqZ9YddBOqkXnPOh4To889w1Xnv+ZV5d06xtDxhYH+NW2Fy7QVVGHClZhqGm1ekTxqmche+59AcB/WGIMJphGJNok2kyp1N6qws1qk6C0amnVI7Ddj9lLvsln41eOhRurSWM0/5vuqmAFBZSkmFouOfYMldu74IDh2qSQ0eP8vSlTYxJBS7DjKf56q0Or98O+NJXXuCVW20ubw+YK2XzxJ7H21GT8xeucXLF5WrXsjvULJclb7dSTWqVNRmS7JrlN7tmnM+byZW/aJOvehXFNdMHpyinNqlbW9AHPCjUO7nxZvzCAjUrN04rMmFqMTHeaW0KQJuR+KUdGWkr1Dy3EVN24PkbA+YaPjbo0Ik1rluirjyqRFzdiXnl7ZvMVwXzJUUnMtQckI4iNHB7v0/VUyzXPdqDhF6oCRPLXUs+e50BQZSKdAss+0EaHnuhJUkiAiOJwpg+FW6vbxKiuLETcHVnQDs0DIKIyEjefONtrt1uESSGyIByJNLz0zadI9Jess722bkKiyBMLKfnBEcPz7Pb7jOIwXNc4iRJxwE8SWgE2wNNkpGBXZX3Ty1+1lTvhzELDZd6ucKl9X3KJcnZpTJ7cZm3L1ymUYYlL2Xi1B3Y7cVs9BJ2+hGRTkWWlKvY6wzwDt3F629f4t4FQdmRPHk9ou4JdqL0khprZ3qt3HqMHavomon+cEHKefba88lZ4YJByZkA4mQZMnaTxRgvxrCMI+1I/Sj/tHyGIEXTLZpM4SmVOqHqCnZ6hqc3DdsDzW+9FaJchei38WpVHBKE1by6bbm1uY/vwotbCb4L/+BHPsWS77M1SOjFIE3CPUcWUBr6WrDdj5j30iQ+JXQahFAsVV0WmzWstZSddGpvzs92acSwPhRc72hCqwiGAZvtkG6oiY1gfZiqPgyjtE9rkoQo0Qgp0+paKay16CTB6BhhLeeWXdzGAttbezSqHkpohlEMwBCHIATXmFRHWYI1NlXFchTGGIzWJInl3Mkj3NpsEcaWuiN57O5VXrjRZ3+vj1aK3a7h04/exV/91Ht5dElwta3TtWndkL1YEWioNubRSYzX28dIyRdvRGhhWR9YeoGh4nuj656vVVBiclPW2PXYEelETss4CzHdcWNiGVLmoURR/F5MZYYjpkMOvRTujKJMbz4CuOynhpbfFYmxqAIGrrJ3c0TKuUsi+MFPfYhf+buf5Yl7lyg7hhoJL64bzm9G3G4NiV1Je6C5sBMShCFPbQi+eCPm57/tXTx8os5+Z8Db+5bbQ7i9ucPRxSorVdjpG1qDmCSKuXvOoTNICGKbbQI39Hs9FAmhdegHEa2h4ZUbLXbbHdr9IWEYsD9I6McWi2FPK758PUxR/0wRKowNWuvsphPESQqrSNJNTXXf4Wjd4TPvP0snqTHYuY3nWLSOMw+csDJf4XNHIyoy3zCQ5tyOTEV8cm093xE8cddRbt68Rb0iuGdBcde99/LCW1eIbNqt2BjA4ZUm9x5fZj/xeGM34WrLstfq0jeCxLpUaiWuXbnGjUBwYU/jYFkoS77l/gX+6d/6DA/dfw+DOJsylIXC4yC7HkcKvGzOQ4pJqd1p4HnWzDmF9q08uJehaIt2Al62WckNY3etBGyG6fZFpyBKnc8AJIYsx0k9SKBTIfPN86/x0JFD/Orf+27+xx/7GI/cfZw5ZWlpuL45xESGjqpxfXdAa2DY6Bk+fHaVTz16ildee4tGVdIOoRfDIIyoyJi7VsoEkcFIyUY35tSci5AKpKQ3CGgHhmFkkI5LexijlGI7hGs7XRKjGcSCbgx7wxgpLW+3DL/3Ro/LHU0nSXVMYmOIYg3GUPa9dELN87IdbJZm2cExCZ999xIf+Mwn2Ly9jo0SBomiHcp0G5PjcLzmYIM+OzqNEHmnITEp3uArQX9oOHfiEPFwyE4roO4pPnj/Khtxle3b6zQrqfFbBXUHksE2slzG8T2u92FjP6Rc9lmolrl+5TbrQ02cWE40K7zn3tN893vO8pGHzvLaG9e48Nrr+E76+TnKkUYrgc5B5swWtIUo04WhMD05c8k5s3u9QswywBmx2xZQcAqEQzuxJ0KM8r5cCdNmfLacG5jrR5dlqrPy1kabP/id3+WZly5zTzPgr3z7A/zij3+Kswt1HCxvXdrh2HKTXmi41DFUyy4/84mT1PwYwgGnl/x0nVcCm0PY221x4tAiLrA7tOxFhkRbzjQUwzA1NmMttbKHtIa5kqKkYCcShEFALzQMtaHkeVhr6YSWaqVCRaQTbU5WZDnZuSiVPJSUOEoRRRECw3zZoZwE3L3k81M/+12040UuPf8cTr1CyVNEWtMPDV61yss3+/zKi4a9SGTLutNzVvVSad5IGzwF773vFP/lufMkSnC6bnn84fv5g6cvstNJiK1kc2CpVH0WSwkLDZejDYd3HW0wsLDWtSwuLrDfCdjux9SE5VsePsPf+74P03SGhGGPP357k68892rWfkvbrCK7lqrQZ8s1nkXGVcyNNBkVJWLSZuxsisHEbhF7QCN67GaLJOsUBBcTMwDW2hEkMzLIbONlHrK1TQFoSSrfrzJp18gIrncta4OEa2+8zKVWCRG0+Nj9Lv/krz7BuTMrvL0TsVhzOTRfI7TwwffczycenmN9AE3d5pHTixigH6fM3a12n4rncN+RMu1eglSSW+2I4003HbQpuVRLPq2hZhgb+mFMEKUK8Bf2DK+vD1hcmCeMIvqJIIgSTi/V+PQjh1l1LVqkbJeSIyl7DkZbwiBgMByiBJxarFAj4szKAv+nf/6PWXj80zz9m7/FAEEo0nA/jC21aomB8Hj7dpc3h9n8dCZ34qq0F2y0JggMj549QrfTZ2tvQMUVfOzcCntxumgmcVPd514Mc40aS2VBU8UY6fPYoRKL9RI1F+4/NM/59R2MEPzcd76Pv/ORZcKd8yyU4Kqe59a1G0SodO8J6TwLIm3dYQs0/KlccGJgrSC3xpTY1SynVrRKWRQeL7bfKOz8GtmunUIRM8NzhKXu5jPDqWvOG/hR5vk8lbbEwsKe4dc2Q46v1Hjt6We4PpwjVBUWzRZ/85sWOVR3efvqFiro4AnBp+8r0zx1ksBUOLTSZL5ewReCQZJSg5CKfnufh06vpssOE4HGEMUx9y367HSHhFGqPq+tQEpFvV7DWtjXgstbXa53DcMo1eDzPYfba7dZXWzyyXPz3F9NyQCxhfYgpj0IiQ04UiGMptPuc8/ROf77f/GPOfvxH+HSv/933Lr8Fm3jMhgGKTnXWtzmIm9e3edyH4aJHSnvg8VRKXXNU4KVmuID95zgyVfO06wKHllxed97H+bPnr9CyWjKrkzzUSHwMAjlcni+xLGjh+j2A+Zcg/A9mmWPre0eP/ahB/m+Bz2ceAfTPMnleIHzr73OoYbDXmBGEEnOdMp3v9hCLjhuSuR6L+mMuC0uObLvYHT2oPHKGePqk29kmRgomWyt2NHGnMSMaQq5or4pbNbspcwoytkKJ8cVrO/12TJlHjruce3VF2nLw6ztxmzfuME3n/Z5Y2OAtYZjDY/jdpu9q2vEcYzuddi5cR3Xpo6/G0E3hl63x7yveORYhVYvZf7easfcv1pFa4iNQcmsyS4V3f4QJQzKEWz0DdF+m1NLNeIwZHegGWrJtSvXOXvyGD/6zffyqSOKU17CIV8z5xh8m3CiZvnO95/kl37yvfzKL/8Qp07fzcu//FN89fO/w2bs0xvG7PYTepHhoXtPc87uEwYRXZ2eJ0+ll9CV6UJq35H0+ppPPXGO7Z19trshc77ghz5xji07z5eefZNKVdJ0YC9MHYaTBFy8coNLN3apVsvc2m6x4GoWG1Uu3Nrm2JFVPnRUsXvrEkfue4RXtiwbly/wwJE6oSwRJXbE88vzs8SOlxKJbAw3F4OShUFJM84C72h0TO2SEQW5NWdWoLYHyasz+TQ5HKMtDPV4ZDO/O9KhJDsCK5Ui2wguUAZ2Y8N/eGqDf/K5e4j1NT7/a79B9chxbrUMwTBONwCVS6xWNd12h5dfvcKXX9nlrLNPaD3uP7bAfcfn+eILlzm3LEkcgbm1xcOnD3Fj+wq9EOo+XN8b8q7VCs/f7rPc8LFJGoIFhnpJMQyhJy1JEPDmhsArl1DDAUa6JDrhlVfe5PCps7znve/n25wBDbrM1xyq9SrHTh3iyIc+jhVzvPiFL/P6v/xpbt2+waYuoXXEMI4plUu4zcN85a1txKDPdpJGiiKEoSREcYIylvuO1Tk8P8dvfP5JTi44PHbE45En3s2v/NpTSK1JtKTpGcqO4NsePsXWzZvc3Bty/tYFmFtlIxQ4OuHoyjxvb3c4OadYv/IGx973KP/qL27zzJee4lvPlKktzPH/fn5z1HWRWREZmTHjvShNOjK+UTTMJFsy4HxWmBVTMyDTK0bSqThxZ07qAUCx4B6LU3Rk5bktKCjZzDv6Wd8zzxf9TGnTCEGvH1LVA8ygzeWNHi/e7OKunmDY3We3k3BosYqxBi8ZMlQ1Xrza5uwCvHI75Lu/69t45HCV//zUFZSbNu7DMMSv1Dmz4HFxo4d0FNudiLsWPYYxtIIEJ9NsRkjq1QpRnNKg3ury/y/svYMsu+47v885996X+nUOkxMmYwAMAhFIgGCAKEZRFINFJa+irZXW0rqsXVdteW1pXd5ylctb1u5aZdqrWrlsSiotqUBJJMEggGZAIuJggEmYPN3TuV+/eNM5/uOc8+55r3tIVCH1dPd7795zf+H7+/6+X+Y3UtCCXdMVeklqKFLA7aVlNtZXSHTAih6lU5qCkRmurwv+9isv8NUv/gUXf/gcby9tspZHrLRiNlVIfXISVZ3izPkFzi61udIzS91RYP00BNRCQUVaRpPS/NJPPsp3XzpLJ+lycDzgd3/hCa60x/nyf3oaXTYkisWW5tjeHfyzX/ooX/7Wy9RLRldal2rcbvRop4p9hw5x4cpNptMGB48e5e+vRzzz7ItM12BspMZ6q8eZpS4pgjgvjlvuOmC7ZuCwW2O/OsiAl44VI4YFOTx5tmHVK4/+Egghf59tFLCGndIHd55E32HdrWtq32nEt2XyeGOZMltz9RB6SvRVSF+4FRPVqkxWBEtrXRY22szt3kl3s81qVzM3PcLmRhNRHqPbbFJTMWl1jl/77CO89crrnLmxytWmYiQy2jRxt8upo/tpb65xdSNntBqw0kp5aN8o51a6lKPQgr3Ge01KyHJzoTtK0+jkLDZzxmolxmshmTbuSGmacm1+jcXbtzn3zjVef/08F946z9VrN2lnPTpENFPNWhoxMzHG4R2TnFlKefHcPAudjC5mfySQJuKFUhAJDF8vlCQ9xSfefQJ6KWfOX2PXZMTH75vlkac+yn/84y9xda1t1iWRXFjV/N4nTjE1UeaNCze5tdqhIjVBFHK7FaPKIxCWufzOIo8+cIzznRFee+kVxmuC2dEy53tVnr3WAGkdAew0I9Pm/ahht1Qh+mqoONKpGEaGB4h9he2HHwWHgl2A4Pfv0C/3D9iwiWF/K0oUbbmbkJhVQmkwQukOn3PWNNSi1DIYhNUaCSRcXE7ZNRJydDak3emxuNZlZHaSC/NNDsyOkMc9srBC3G5yYUnz2U+9h70zJV54+RLNOOXMaorEWNSPRoa3u3Nuihu3N6wLu2mO7poZ4dp6jDTuLcS52QsuhZIoCEhSRSsXdDNFu50SZyCCkCiQ5DKgUo2YmahQLQX0RIgsR+ydrRGGAZuU2D03zeGpGivrMZvLy7x2q818YhzgA1EcvEAIImEmMkIKdpXg9L4pHj52gC9964dMjwc8fniCX/+Vz/Dlp9/g+efPsCICkszgk3PjFX75fQdIkIRJi29dT8h7KUE5YKmVsHPHLs5dvcnuPbtoUOHam2c4Piu5b0Zys5lzdrlDGBoPEgep9Hd6ncqZhZ4iWcBoLuAYXWgPGfF7U+2VY55RtfAaV/fL+tIcvhJ5AbdsVSf3F9a1LtbugqFX67srMch87TOr7YcNpOmQg0hyq5kT5AbyyJKMxUZMfbRMLQoYjwSbKZy51aYV1flvPn2ClY2YpavXkdUKP7jaIlWCyZKmXArJu2127NjJA7tCriw1aSvJSivhyKQpexdaKaVAorU2ygOVMr0sNzK4wuw8NHPY6CkWNzMWmhmdxEAmy11oqYBMCLPuGWsWWjlLmxmq2SRtbPC1Kz2eX9es29rYPYyhhHIk+8TdKDD103gl4meefBdf/+7LIDIOTZX57V98P7eyaf74C3/OLR2gVM56LLjRhQ/fu4df+MAhbq2nlNIWN5o5r9xsM1nRxCJibnqKtRTqlRKr71xidkyg7dTkYsvk1DwvVm5zXTSNrhkJLMvJ6U45+d1ACKqh8TDRQzWeHhC2gqHJHEMSRk6gclsdwYG57zCjwR9aB6IQpcQqVjlGhTvXke23UzsZCYUZ0SEElZIkbufEGq5u5vQy6GiJUDkjWUx1tkatUuNmM+XsJnxod0B2/W3aE/dzazPl5kqLamDSx2JPMlVVxGHI9SvX+M8+9C4my5p/9c3bzIyHfP9qk8ePTNOINeu9jHqlRLkcsdlJkJhJRjfT5F3jR9ex6jwyhWZmUnOmi4euYj9X10aINzQkjsomjJu5PzMNDS+NKJCUAzNnl1nOJz/4GC+cOc/aZpvjcxG/9LF7qe6/j3//B/87eShJukasfCkxkbMeJFy9fIOJ2eM8+//9kKzZoIXhWx4/foCsm6CSmLdvLlIpS+ZXFXMVEIGmlUAl0tQqEZ04JdOCSGpiVTQhoXdwcuXiSmFE085sB+zJbmh+ROO6TYKlr4wwkFa3kgaHWQ0DNuz9RXXhUbO8aGep+jNlzViEWUaSdj4sBVmq+Zn3vYt/+U8+xQM7JdVQEqLIOjHrifHmXWnE7BwPGamVeONmm0d2SPbLFmeXM77x2k3KIuN609Qom6lmx2iJ8bIkSWPWm10mZ2ZYX15ioSsoR4LFRo/33DXBtdUYJYwhoNKq78OrtNllDj0ZWI3BAGMNKZAJSBG0FXSU8VFLtRFsdP4pjicnvdQbSrM1WAoE9UgQd3N+8cMP01lb57W3rnJ8SvLkQ3v4+Oc/w3/4wt/wzsVr9AJJSSguNQUbsZlW3D0TsXZznvVE8OKFedA5C03Nwd2THNi7n+defpuFRodcQyvRzNUCdk+NcnLXKJ94134+99RjXF7qcX1lwwDgioGFo34a9owqZV+MSgxQsu583LZSsAbE7vspWG+V1dru14rtDuBwyy22b8W7ObQyYUWpDTxTlgIZCFi7zb3TNU4dO8SHjtTZNxbxyMMPsWeywvJam4WNmGsbMT9xoMzb810mq4KJIOdaN+TaYoNKKLjY0MxOj1GXGbc3M8qkRFFI3O0gymOMjdVYXdogFgEjJcFGO+Vdh6a4sNi0BsoCLQIjy+sB8xKIwmIhR3oWtg62CPz/lsWhk14NVQ4NyBzZwzlWDgnTjE89eS+jgeQbPzjD4SnBQ8em+I1/9pt85Ssv8+W//h6NKKAeKhIC3lxTnNg1RpqmHBiFbi9hoaO5tNYjSzPWW/DT77mbc5du8uJ8g0ogeezwDn7tqXs4MDvBpMzYNzPOupzg5Zff4rV3bhkPPAs81ywcY5zQRb9cMpCMiTTK74LF4CEQ24Q7sQ0k42OCgUD8fn/JZLvDdwd5re0OrK/963xlFb7hYbHYrrynZz1RrNy4ysXLN+iIGsemNHN1xSeePMqD+2roIOT5yw0mSzl7RkMWmwk7a7CUV7m63EYpweWm5rc/+ThzoeLF6xsgJLtHBI1Ucn1+iX27d/OZeye4ubLBWgK9JKfdSbn/wCQXl7uUSoFxqNRGqsMV2IF0ucFs2pWjsK8Ui+0OpW2u3N8SYU1jDFWrFJgHL7ALPmEgyboZP/PkKUbLVf7umR9yaFpyYneV3/qdn+XspZQvfuH/ZT0KaRv/K56Zz3ni4CS/89mn+Kvnz1GRiiRVyEqNZiem1cqIxkc5vnuKv3ruAnfvmea/+/Sj/NzpEaJahRvnz7JrboyXluDM2be5utKka8dVuY1oCDOKCz3RIddECgpyqr4TvflH/KXvgCcbaQ5RmBUOsxj8KHfHQDt0GJWGcuBsXYsU7SJN6NN9rK7gfFeyr57TXlpkNZxjenyUkbEqU8lNTs6E1ETOV95qcWRPnVvNjABFIkI2mgk602ym8OkHp5mohFyaX+NqMwchGC9pMiSba2scOXacA1GHl6+1oBTQ6GXoXPPAgWmuLm9SLgXUKhVjGI1RTgilsZ0wtglmIcmVGeXITC6ktakILbwSANWSNJFDKTNiA0pSMF6WdFs5n/vgfUzXx/irb73AiRnBkdky/+R3P8tqvoN/+wd/yCIhOZqZMry0COVA8q9/7j0srizxrTO3CKWgLDSUSnTjlGY35yOP38+3X3iLsdlZ/s2nT/DATIPqeI0zN7r0olG+fr7F6vx1EmApEYWBtDblQawK/qdTOhOe0pUb2PlnQg9HtjsduoEsW+RSidhifj2g4zswSrnT6daDdl5SGIGjTPubc3oAaRcW1HSNSo7i+duK8dGQ1bdf4a+e/iEvX4op7bmXhas32CGaPLg75I2bHQ7vGuHSmqYXx8Q5nN80jJDxIKXba/PegzWmqwHnN3JWOopyoEm14q+efZne2G4+fKSGSDPKpYD5RpfLiw2ePDpLq6dYaXbNwdFQicyMdqQUUIkCQ+mXJrKN1sziem5xxFJgDlxJSlvjGTGhkXJAJKAWCUoBlPOcX/7Yg0zVqvzlN37A4SnBsV01fuNXP4SYuZe//8M/olxStLOMNM15ZRkaXcU//eAR5qoJtxtNDo1Co6vpZtDNMpY3Y44e38/SyhpLieK/fnyGfPFtpg4dJNv/GN+/0OHpFy4Srs8zMVZmvq37jga5XZXor9BiqVZ6sK7ve6qKgpyg78gy2MqCHubcu68WCqlDqVZs87uF2HoSBzxDttSJlulhiZxuh6RsdQP73rJ2i66ZKBbaiqcOVagFips3F1ltKJLqJBfmG2Rxl/lmzmglIFWCOE7ZSGC+pzm1d4qPHC6x0pHMiDbjU5OcudWklQlmKgJEgNAZrc0mD953isNBkzOLPaJqibVWj06c866DEyxs9MgsNGNssXTf0RytmRytmhIiy0hzZZa6pehDK3luZEh0bhzWy9Ic5DRTTISCX/3p97G+0eWb332Z4zOCIzvr/NqvPMXEsSf5N//8f2ajscFYVdJMNG81JJdbip84uYtffd9BNrodXnlnFZ20eHPNlAH1siKhzP3HjvK1l87yk4cr7FXLHLjnAd5qTfPlP/sqjYVr7CpnlGtlXl02xt5YzZfMKtrnfW1Hu8PtSbGJ4XpODP6/+BH5Vgz9/DDlfxAHHKLUDMx2xfbpliG/kMADJqUQHqou7D5JQelR9gNjQ34YSNY6mvpIjfcenmZfqcUrb1zm+9c66Kk91EdqJL0ur93qsX/aqFdprVntah7aW+epExMEpRFmRkJ2jFd57sIqm6lmIxXsqSmqpZBI5FxbbvHkY/dxJGjw8s0OQSmkHaesbCY8fniKzU7GYjMxigrC2H1llqWc5Ubvj752n7TDeoHGyHS4GrEUCsJAknQz7pqr81/+zAd5+a3rfOeFs5zcKTk6W+bXf/H9TB59nC/8D/8b528t0ZCSpbbi4qbB+6rA73z8Pp46PcPljYBLl24wPVrh5fkucyMhY2MV7jlxiu++eg7Z6/HAvglqhx7i2Qst/vxLT7OXTT5xokp5dIRXFmOubmYE0pBHUi3s+qUweynClAn0Vyr7Rr6DTGcv0gwRnQeB56FeZQuQzNAs2CljFSd8q/D0cF2oxeAqXj/limKtz1g5CSbLBaLu1v3KUvTVlIQwWoIXlnucnW8Q6Zgwkmy2ely4tkKXiGhmJ6C4vNThvv11Wr2c5Zbi0JhiX9BkdG4365tdrly+xnoqWGybfdwkF0yXFcuxYGOzw5Xb69xz6h5GemucW44p10okac78epcHD80QhQG3G12kNG4A5VAig4Bc6b5pSyUKKQVGQd/JtuVZBkA9CigHoHs5H37kGD//4Xfzd998kUuXr3P/7oBT+2v86u98jpEd9/G//Is/5Lmri2wGARLF9U7Aq+uKioC9E1U+c7zM5Kjgpppl8dIl4rjHy0s5J3eO8sgjj/HaW+9wabHBBx45xZKY5NsvnGHpylV2Twr2TwbcjjP+77NdLjZMuSAss91MoYydRq4tBxCDWChdYHsucAynvmH6fSB+PA44oF4uBAHDs+ChqCbu0MW4dCw0QzPBrcREJ/chhsBsZ+ek9NB/S8HtnuD1FUEngRNzIbPjgqTZ5tbiOtFIlVolot2NOb1/jMu3O4QBTIuY1sYmF5c7LG20QEiubCrmRkOutxTTJcGemqZLQK/X48bKJg8/cA+Hyy0W1tu0dIAQmnPzLU7uHuXAVJ3b611jj2Cr9UBK4xpuZ8dplhUL2HkKCMbKATozygz/+HM/wQMH9vLFv3yazc0NHtgpeeRonf/8n/4yavw+/t1/+6955dYqvXJIhGK6JPn+LcXRHTXWOxlHZqvsjGI2N1q8sZRy4a3LNHLNpQ3Fb37yA5y7tsTr1+d5z+ljXLu1zM2LF5krJdy9K2RuVPDcoubp66ZJE9LR6U23K+XgfU2Vazz0kOKVr/0j+sSDLbT7ITKz5sccooFZ8J0SutWPHrYfEfjyHKJvZmi4YsYYQnsjOykGox8elYttllvCwHSU1ztm9JXmsJhImjksrnVJk4xualY0T+6p88aNDkcnBXGScjMOWG/GRIHg7LrmoeN38fl3HeKrr8/TygVjkSYIAzq9LlfmVzl58jgfOTrKtdtrLPcEY1XJ27dajEQBjx7bxfJmzFozJopMF6yUplYKKIXGTLAkBeVAMFqJqIaSpJNx+uAM/9XnP8LGwiL/z1f+gZ0jKadmJE88so9P/tavsrBY4t//8z/gB4stVrVkRCpCBOduK37z0w/zkcdO8xcvXODkZICMW2zKUc7e2iRMWlzbUDx88gDTE2P86defZ3y0wvnLN1lZa6EjQ0FvJfD2GlxqMqBcm1t2ezXU/QdeWgcnrbfCcYObkmJAHfVOxFPhK5sKcWfIZKAGZJuhcp/Zoq0xzdZmhWErTlEcTyNgWbxBf2nJsS+2s31wXwvRqETTTTTtrmalo1nvauIcU9vFmvn1lNO7awTlkLVGTEVoGrrESiullWhudGBnRfH5J05QJuYHtzqsdnMmIsiFBJVx6cYSu+46xgcPj3Fz/jYLHcFkPeD2Rpdbax0ePTrH3GiFqystu8EmCWSAVjnCYn+V0Cjk16TiU++7nyceuJdvPvM8L795gYf2SN61t8IHP/4A7/7tf8G5567xhf/pf+X1Zs5yJqmFGpXDC4vw8x88xW9+7gP82Vf+gdduNJgpaaoip1WZ4triGs1WgpiY5D2n7uKP/ub7bCrNajshyc0DWw00WkEj1iy0NSozS2CZFhYWK9grmRq0XwicRa8Qnmj9VmWrPvdJiz4g7zOfBvvnIYuPLeWckAPr59qzZvAdMvG9X/Ww1IIeSLF9VVXPksm9gchbZFZ9d6bB+iGQJuJO1sq89+GTnNhRJllfprEek1AiFiXW1hucW2xweaVDBnz+3jrtRNFa7zA6XuZGU9NsJVxswfEpyWfvmSMOKnR7Xb50dpNOu8uJSUEQmG6wLgX333uS07vKvPTamzxzIyETAVIrGl3NPQemmRor89b1NZZaCRplPIRrJbpxQtpTnD40x8eeeJiF+WW+8/2XmKppHpgTPHTfbh7/5c8wfvKDvP5//gl//B/+mstErPcyKqFZrHpnFX77w/fy+Udm+OKrKzzzgzc4tymZLSnu2REiZw7xxpmLzE6O8tTDJ/nzb7zE223NnnqJfdOj7Bgz3nK9dotASkZKITt3jXNpM+S5M5eIkwxlV2aFhZlynJazOXS+FqQ7cO5rzphc663Bx7Fb/MCnf9RIjmLDLRy2aEVsw14VgxZcbGnNhaepILaM6PpYkobMIeCy2L4SNvW6WjdyNC2l+NSJnRw8eoCguUi2dpuFm7eYOHycE4fGuXjuKm8sJPzpc1f4u/MNnjg0Qlyu0lrrMj1eYnnTOKi3Msny2ipjs/sZyTv8yoMT/MfX4I31LnePgwgEiZQ88+JZrh86wIfvfxeHZ87ztXOrXOuFTI/B2eurVMsRDx6c5Eia8eqNDTYTRRL3mKsHfPaTT7Bndo4vPf19lpcWOTwtODFV5vEnjvL+3/wNtNjFs//9v+LvvvMK7xDRTDImq4KFFpzfgC/846c4VV7inV6VK5euMVYL6aznNGLQtUnmF5epVSo8fvo4f/rs68S1KX738UO892id8XSN1XCUrz1/iXoYs3NmGlGbYmbHDJFe4nu5No5FPjwijMO9O2nKs6hUfULpYGMwfP8H94gGVzY0d8jADNin2xpQ33l+t2We5zcg9g3LoerQLTZLL5dLwYBakgRP8HCwjnD2UInKefu1S7z20g/5/sU1VtQIczvnCLpr1KemuWsqJVi9zozM2DtR4ruXW4yNV6mXIlY3u3SVoJGYKcKTh2qMSsVGMMHOsM2B6Ro/vNlhNYGxkukAMyHYaGyw0epw9MTdPLi7TK+xwVJXE5UCAq24cLtFFIU8enQHlUBw7MBufur97+bG/Cpf+uozqKTN/omAoztG+emP3cN7fv2/YOlCl7/+l7/H3796lXPdkE6aM1EVXNgQvLmu+O33H+W3PnGEyuwMf/mDm+zRi9yKK1xd7TFWDqjVq6RJzgcevZe/fu4chw/u5ffeu4sjlRXu2S0Y3bmbp19dRKUJjM1wbrnH61dv8eprF3n+nSViK47iyAY+TU6IgqkuhqLU4LK5vmOH65daYhs4ZltcWfhsGG/sIcSd5QTFtjrAgybEcku9MCzrUBy+4UOtB/BEs6jTEAE3uzCi2rC2wIsXllmKK9xe04wdOEIgFI31TVSnRZ6mnLkVU6uFVCslEqXZjBVCa+6arjFXg8mpGbpJxjs3lihHAVc2c1Z6ZrF7R1VAENDrdXnx3E3U2E7ef/ogO3WDdqdHMw+oRrDcjLmw0GL/3Cj7d+3k6e/+kDPnb7BrQrBjvMajx2f59Z9/nLue+BRPf/Ef+PIf/SHPL8fc6phpSK0W8NKC4lpLcXymzj961xT1dIm1ibt56ZvfZXY04tl3WnQSxYndI0zv2MN9d+3jb599kdnxgJ89IpkqxRy+/17Gjj3Gnzy/wUtvX+XaWovL1+cJ4iaNXsbtTJIHg4YxBRJha3Q7oVL9BlBsISALoQd6Az+YDDQk4sePbsWQcr5ASC0KEvVAKh3O3YMHUHvNxiBm6Es2DPMIpdeRBX7DYaU9Qi+6uqI411AS8NiugPvGcq6va+rjI+wdKXNbj1OdHKOX56xuNGhubvL9q01K5ZBHD46xvNHhpWsdTk0L3jMHG6rM2NQ4V24tkuiA528rmtYS6K5Rwa6aHU1Jjcw0Ezt28aEH7mKXXuW7Zy7z3HxKRwlCFJs94wC1awymaiV2z4zy6Xcf4KM/9SHOLZX4mz/5M14/f4lWFNGOM/ZMVWkm8MyVLu3MhJZPnpzm/bMdTj9wN196s0vz/FtMTkj+jzcV90wLfuEzn+DVdxb52g9e48SOMZ44sZPx8VGULLO40Wb1ymXyziprKYxHsKkFF5uCpY4ZtwVo24AUD72zV/MttobXcn33gyJCDtKw1ICMm95WBV/fMZw5AVR3vIf2P8SPgBKF2BbULrojv+PRg0ClcwFyHa/05seB30l5g8ZAGvWAbgKP7RB8+Ngku6qKazfXObNkFOnXtESVa1QqJXKg0Uuo6pwnj07z6vUG37nS5GePSXSi6IRVelqwvtFhKRbcaBkh83am2VEV3D0l6eUGbE4SxVilxKlTp3jf4VHihYt87c1FLjQNlawkYLIS8tQ9O/jMxx+lvu9evvbtN/nql77EZp7TkwFZrtkzVWO9o/jG5Q5lCzHVo4BP3FVmbx3Yex9ff+YlHtst+IdrGcu6wv/4jz7KK+eu84MLV5jdd5CazllfW2NtdYUo7jIi4PgknJgU3IwDljV871bOes+wzB2s1bX6g2WLA2beLNcnhQxYcflBx2PAKE+wslDJcFty4sdwYrbJocMHUAypImwLQHtcOSH8OV/xtqXYOjUJZHHgfJkP4cm1ak81ydWILkLmyqTmsRD2j8BsTVAJzGHfiBVJDssduNqCIAyphiAVPHh4ipaSnLu+zOmJnJUOUB+h2YnpdnOubmp2TdcQwKWVDqOR4Oi4wcp6uamRWh3NoQM7+dijJzlVa/Ham+f42/NN7jkwyS9+4Bj3P/4+XruR82df/EsuX7pCXg1oJZrJkYC5epnnr/R4s5ExV5XsHitxc73H0cmIh6ZzRg8/yPfOXmUqXqGrIJs4yC88eYqvfPdNvvPWNaamajTbPUqZYrxqfFJ2jpgtwEgoepngpRVlD97gfm6ui5HnSGjm753c1G2F1YbdZLQ3MvAdUH3/Zw8yU3rr2XCNhxpCT+5EUBDbHUC2bMANcvCF8Eduuu8T55mtbyE19GuG4jMO1oWiOLjhEDhdcAkNmTOU0M2cZbxpHkZLwvhwKEEn17Rjo8+svMP+7r11Ds3VeWepSdZu081hdKLKWiNmvqmIQsmDe2rcWm9zfVOTKJirwc6qVQXFKBAoJXjwnuN87PRu2vNX+eAnP0ppZhd//hfP8My3v00zhzwISHLFjvESqx3NG7cTOjnsrMDDR2Z47WaTXi/moUm46+TdvLbQYeH8VfbsqbHz0CmOTkT89Xde5LX1jMC5UNkDEAVGi3o0Ai1N1A6cUJDw5JN1QTjAU6yPpOH/uYdd60JotA+N2ZvoxnUIT37DQjGD/nAOsunrI9zxLOgtax93OIBi6J++qLTwFo/YIulh2cKFXx3CSnOU+ttVhWFxblt9X/7fMEwGz34gi/rF6RcLq74lhKnFOomBVI7tnOD0wTnIYhqJZGmzxZXFJpMyZXKqjiyFLK21Wd3sMjsesNBUdFPNnnrIydkyl1c63Gxr1hOjaXNwVDBespqHShPkMD5W470PHGfH/iM8881v0ljboBUEdFLNbF0yMxLyynzK2+s5tUCwo6T5zEMzLLRCnrt4m3vnQu49eS/fvbzG5vwt7r73BKNj41y/eJkXrywwNjXJ/fun2T1eIVA9Lm0kvHllCZ0lZJlxRndba5UAWqmgp8x1Dz2c1Y9BcW6DhhB92WXn+ZIjyHITKTNl94EZtOcadkjwx6/aPzf6DioJQxHRml0LfeedJUfJKQQFhwFK18aLoamJM6ZzH7LwGdGUAtN9DQy6xaAlRI5haThNGndkS4H1Jragao5g71jI1MgIkxMz7B2P2F9LOXb8Lo7PaERnnRsLG1xd6fCd86s8fTmmh2T/jjFGymVanR55HnNrrUcnhtM7S+yfKnNxqcn5DSP5IYC9I4J9dbMJ5qJhJYBGG8oV0DIkyTJ2jAUIEfDKrZRGakgMOyLFzz08Q3liN3/y9Te4dxf85JNP8J3LLZqdDod27eD1y9e5fvkapw9M8fkP3M3RScFoKWZirMK5tTLfeOkKt27Nk4oSS11z7bppytJmr08Lc7ouhbOV6G+29Zs/nLlkEVxCuyyVaZDoPhlBuwd8G7qe0r5vtOj/bsFggNlaUQ6m6wDB7/tLI8P0KrGNfKAPMuqhWi3oEw+cz4SR6Mi1UQAoB4XHsKN8h9LVJKK/Oyw9vDCwJ7kaFUNxKc33z45W+LmfeJR7jh3iwETEzrpmtCpYXV6iHUxx6PSDjNcUq2tNKmHEwekKiYKLyz02uglzEzVmpyZ49OReajLjxmKb9VixY6JmbE6Vef8rMaz0YKwkGC1BnAu0lKgwIFWaqRFBrSx5e1nx2nJONTQk1X1VxcdPjlIe38VXnj3LU6dn+dlP/jTrSZXNjXW6cZfvv30FncV85uEDfO6RPdx31zi7jx5g9ugR3l6WfPV775D3GoyMjSNLJaq1OkcO7GVm126uL6zQjHPrUGmitLRjNdfYSWebJhwDyXy9FnqMJiGMbzHFLrd/j32+pxyS7x3c3hXbDCFEIeUshpfaRMF53s4hSXhRTnpt/IC4uWXXFt5gg646kT1stdB8Lc4NNFAL7dNpZ8nOIzexZtf06eJFSs+tjUDZSlsoranZjbXRSsBYvYYMS1TLEeOh5uieORJZYqXVpdHN2IhTkiSl2+uxttmk3U3IcsFdO6c5sneKitQ0Oj103qO13uDNhZjVBEbKgrXYGLHMVWDvmOz7IderguWW5uJKTqwF02VBkiqmQ/iFR6aZO3KctUbKyX3TjE7O8NzrV3jh1Tc5O9+gp2Hfod3smxpnvBICitFIEtr58trSbS6s9YiVJM/Me+8lKXGcG8UxaZgtqi8UDiWPY2ns1IRHAtEDAUb1F+YFvVwzHppD3EjMNU90ce2Vt6ap+5MRxxfU22hL+mM1PdA9i4IvILS4E2KzDZgjhhoDd0BEv8vw1zS1F/rNBykFMNI/iPaJpahJaqFVCtW26fBUmRSCSmDSYG4vXiUw+yftFJIUpkqwswZzVaiVobUJzQTaOdQrsJZCJ4V3mrCRb61+d9UrnNo/w107xzg4WSFprvHttxc4vxizkRiWTmLroiPjgsmq5MyywRLrkSBONZMSHjtW55c/+jD7Dh/n7cu3uXljmZffusLZd+a53YONgcVs02QcH4PZqsVRNZSAw5PG/OdaGzZiWEnMNRspGUWFbmZxOuvP65qQ0CtTUi0GUAoHwyibfgvZNfPafvrVfmYURclUeMXofqfsCCmKoiFx9hzap0hrr2aUQujtaj+Gphd6aOfDrSM6QcNIDC209yVevZmg/bdZyC4wQ/dkliyFPbQYVpKb14rzYvm55NYcA7McHXn0foFR5S8JODQpaPVgMoLJiuBmS9PWRjfwVjNnPYWdE6PMTY1S1l06rTarzYSNHvTsJdhZr3By3yz37h2lpFLeurbEyzcarMcgA1egi75h91wIP/XIPj7x/ofIVMTr7yzz7Etvcun6Crdt+JgNYawqGa9XqFQrdDJY3Wiy3knRSOqRUfTaVxXsGzWff7mtWYw18x1MapfQy8y1zZX1X7FZJlH+4MBcU0UhGKq0yRZK443PCvDNLSNJD8LRQ3X/llGELlpV5Z2U3O6aOGVVPJ1B7fcQ2816HeDoqDa5HgQyfRV1t/uaKSiFXjjWRRtftn+e2w8cStecmEVrhdlLzbXRjhmx6Tmw8m7SatZVAnORAyvunani/VRkAd00Em27u+JhSHPoZIKRasSnnjjFUwdH6S7fYKOxwUIz50Y3YCkt0c5yms0Ot9Y6tDMTifbPjPHgoWnqZThzeYnrK202EoiBnSF86ME9PPnoadba8O0fXuD1ty6xmZn3smuixOj4CCOjExyo5ZyYhKNTIRvrba63BZ2wwpmbDV64skGqNOOR+fxhUGSJSEItMp9X2uhQDYw2YqrMn/dyYY1jzK6v0+ypWOHLZlpcS7+ZUMPkAQ8+cQKjShXohvYCkRiy5cCXaR46bMprVpXLllII7YKgR+UrFDFtFNt2Scn7dyCLbhefjzg0OQmFB2hiUqjwhHuwlgU+5JIrzUhY1DGxohDEdMwaTBFdsgfTyUz4kT8CYi2YK2seOjjJvj17eOS+IzSbmzxzocGlxQZLa+s0NtssbMZUA005NGmulxhYYt9ElZP7JhkLcxY3U2anJ/jJR45xa0Pxd997g7eu3iYDqiXThFQDTS838rt7p2rU66Oc2DvDoZ2TzFU1V5Y3efn8Amtrq8w3M3q5GamlFNhnqsznMSLmZkYu0H0B+LHI4H2tzERIiTmIvYy+gKhbG81UMXYNJX0eIRjBd3cP8A2KPLirb92lCyk3xODOsJuEKe0xbLzply/tLAKJFtvMfO+4TOzNcxGDNUQgilGGaygir4FwIbwkDe7ke0c4aAVRbM0pXVDEXDpQ1tKgl2ujO+3sIqyAYt+1x16Q0NK+Igk7JkfZUQ+ZqNdJdMB6LCBP2djYYHmzRdWm9hsd6CkD9sb2JisNMpB0E/No3jVW4tc/95NMTc/yf/2nr/PKlQUEUC8HoBVKa8qy6DSXOnBwFI6OwkYP1hIYH6mgpCDWglo5INA5vSQFEXFztUOijZwdHqhe8kgbTk6t2MUuiikH1EcWvO7l7nsNYXWsbKJrIzHv0U1FhCio+UqbJaXEHtpQCFLtj92KQ6r04CTYNy90B9DBcH7TIgKBduCy9ogFzpor8JqIwFs0GlC/EqaYdi/gFpsLNrR5arXSVqbNHJwwsPWf1v2nyc2QI2EiYaqs74jrgNXgzDKyqk05DDVBTqNasKse8ZFH72apo9jcbNFqtVhYWWc6SqlIcyPGK4JOLnhzXdPNzOFOlBXmodBMPjAecerQLl46dxORKUIN6znsm6vT7iYsNJP+gyc8KQ6tDaa4d1RybFxQCzSNrjIqDTnkSOq1iFAIpibGuWvPLH//4nk2upn1IxmcJkhPu9nd/EgW6XA79QxXb/dV7ofoU+XA3LdMWbV8e+8T+wBr+zA6vZ8tPtPeplKuh+a+dxAuF6H0xv6+i7Ue1INzm2BO4SlTeoBW5Z4Qnxcmbf3m3HOUKr7XpYQk130t4sSGrki6kY/u128O3xJC9N0cYVDiQ/eVW4vmKdMwNVIiiMq0N5uUgVJoCv1aSbIZm9TaTDQrPazw+KAbpEYwVpJ89MHD7Ny9m++9eoHz12/T1a6T1RycqHB4/w5EnnH22iI3mumAII+rp9Pc2NrurBbSH6EwAkJJXviqTE9P0Gh32WjHfYa48iOMDQ6u7Mm2Mwbc5jBKsbXGHx6RBRatyJS5HqXAfE+sCgww1zZM2WDT3zfxKH1FhvOAauey4GJ1KIV288A+p08U8vt9IR7P/8NJr7mw6jKvFIM0/rIsaoFQmsOZ5LpfczjSrfMZ8wkMuY187sD3uzKvyHbysWqIneETHqSALKcvhKmsGoATx/xxfA33//snq7z73iN868VzrPbSLd8rgcmS4MFje1hY3eDNhda2fBAptjLLfXTBacikmT0MwZAFwlBhL8XWxkFsI3ch3N6OLhbHtBb9Zs4Hm7XSFmO1y+pysMHw5ff8WTEDJBPtNTaeAfqwGXopMKetX28NXSyn/eeKS2lb7YJDpvuC1n7NlXtjGYOemxcPhanhMivZW7IpKrddbJ/yo103ZVJDDkbN3WKGqfK4bXrQ0Un5DF9RwATKlgBbDPnEj5aY2PJHQmz9Jd5BVNutLeitWovDaUl6D7qvKqq1HnooBpe+HHbXr7Ns+HM4nBgSA5Bi6+TLlVWRjXzKBhr3gIeyyGCZez9aFDsh3u82kV7bZlNs4ZO665IrjQikAaIdO0Kh7VSjOLHCu6n9SGhfOPTYtJrB9O0+hBx6Bw5HFF6z0nfidnp09smpWOFJVwuauk73RzhaGwqSE9kejlxKayL7fjO1FcNSFCuJhRHL1q7NjP8kaa7uLOCOeS+58nl1up8OXQmRe/7LvjajlMXmYCBcOi5SWmCzjdOoUd5D4APIvsopXp0oh8wHHVTjop2wC2G+m5HyHhJn3Vv0CDZVa9HvrqXflIhCsNRn2nuB0AHRBR1fUtgpCdvOB6LoYhyW4+K+9GS8tD28WLjFvYgbpTnhR6UdSGl+d2IfP2kvulPUd4Vxqg0YLbz1ToGga78WyUG1hVzhYYemARoNbTfrpZBcazOntgKT2h503dfGLhqqUGhmK4K1GHo270iKVCMRTFYEIwEsdI3miptyuClP4S5qwXQrWpkoTehlmpI00MpqDJuJ9jQVC/w1kBbkVbo/DMDWyq5ZTNWwpDJ9hII++iCMm719f/2Hw8FANi07vz+X/fxJWO4FD+X7BQ+JGG1Hdg6HUb1sGCy0CveCrZabUogBsFrZaOSeJlPM247LplnjKm59MfIiQkjMxpwepGvTs49yxZIY4tzcoEzrfs2E66ptWBFao4S5qSXbIY9EUEXQywxAWEA6RoCypwpQ27BBdN/HzAG6udKMRYKyErSywuUSbfzvpkrQSs3r5kqjhTk8obDyF0pTDWGiZNZBI1sTm/dhrkM1Mj8b57ZECXzMzYk9SVKlSe0D5LpaN4M3ErsFwO+aQ1dDB7apzGz5EonBbroUmPlybg+3GChWzYOitBjYgMuHVzn0YAMm+tHYrXDaos6lYO0h1X6NUxBO9ZZxnPAiX1/vTRTtuEunDHDEtFWoL8gKoceqdik7sRSiyKrbV6QjWJrUkdmbFmCwqUwP7hxLbNQUJtKGskhztcB8nsIRXNPOhI2uBjhOVKEU70qKkuXehdKMAYWtZ13adPT3Xl7c2JI0mKK2k566dQOsRpKREDaS4gF00aKZefWa7T5dzRjaaU+sBu8F2sJaynTToQ0czmxSe4MGl0FSrfv7O6nVBlTofgnhuou+8q0ahF2Ui4h2smD5fYWRkQfHucYk8Lpmq8AldMFyKRQO/IbE1StSFEzavoKWhQf6Uq5e0e3WM4uwbBeNvAMurZg3lqXry9+G/TrUqNkH0gh0u7FfalOHw7a0XQktCQcZGcZNKzUkS9ct1yP6aXVf3TicL7Rzerk5QC6VudSY2kLIpZ2yFaKshjAeCRqJpp0XLA/HKnYbgj1liK3TFTNGLEtD6yoFsNjVA/5sblVSog33URjyBBZLda9jmjWDWMR5wWpxU4ti9FW0yQM0Os0W7ZbcWwpL8mI1IvcWyZXeWmNryzsEN2kpuIbKG435D0H/gfJtWF1KFUMKCD6rRg3tbCg9EJ3tRTdEUSmKVsv54UZ2HBRI87T4zYOym/IjoSQSmlTDeNnIn63HriERdDKz3+C4hnVb37US59JeqDC4SUycGxV4POLmRFWSKE2u7KHWECpT40lbDyut++NDrMppLbSzZaWREibLglJmomjXYnmuBtb2oZ2qmEOYA2Nlc0GbqYmQFjLsy7y5vJZkIEJBjnmA3EzdlDeiL/qpQuhmZtpRktoTehL9pNjf77AH14xfrbGknfXmnpuB67AjCUIVs7eMwcbEzXzdZFR6CgtqyGlB+rpA7mGTlsQnGKTXDNPvXedqOkbh1X16QEt4smTe9HKv6GYdX9A3M3ShP5IFbpgpU1yPRKYJyewMOLA3PVOCUJrHu5uZNBQKcwA7mf15L4JGQjNTEf3armGpTC7SVYLifXQyM8qaqQhuNBXlUJDmbgZaNAeOTey6zSgwU40xW00v9yDVuh9JI2nIAGORSdvSjudSJSzjx+yfmIbLkHZHo+L65wpudTRxZmtdWYw/HWwVWEXaqqWqpdrH4gRxpvsHQNl5sgsuufKwWAYjaJHx9EB5VbIPQS/TfbJr5lmrD+CcuhAa8Kdqg02It0wyzOcb1n7OdfEnufZlN0xdtZ4Uv8NFS4eCOzvXXEHuOm47ZjNzTDsfttAAVsI3V4opKehqGIvs6KxqHDhrQSEtEVgCpd+0TFUF9RBud0xh384dO8TUgJWwQDRbKXRSRaIgTQtaUi3wrEy94juQ5s+0hkbqUqv5nCuxTas2tXZyk4oD7Whm5ubFubkxpQAmSjBTNU5TaKPYcKulCIUmKpnIbTKIiWCpMowZhYl8Gq+jFgZpSHNtH2i7DefqvsC36Cq62lx5i2bCZCvfcgNMyu+PAS0TR8viGvkwkLJMbenJ7/nLbqFP/vOdLvvdqdhe5zfwUFZHq5IOUvFWM4VHWHDfU5GmvnJGd1qYmW3JGuIZnw1NGLoQL9hIIJCa9bigCYXCHMJMaXbUzMOxaiNvFGjqJcmeiTJC5ZQjhSYj6xg2dS83HXZqoZzMc4IvS43CdrM2YrqLG0kzncjtyG68ZKJpNzMMFmUPVFWaO5ZYJkueFWBwyf58YPl61dDUk/tGJbVIgpCMlQS1UNDJM1Zj09DkFp+cKJtdilZiTA/dxKKZajuW08XMXgxiqHoAixN2s9Ha7trGxkU1pQqhKn8S5o8pcw157u2Fe/Zu2mPNaL29V1zYB4eH9z76Rbfr0kQfXBX92aNdVpI+sbQocgOvdgykWZsMJYyXoRELTxK2mHq4uW/JLskgoB5YOy9RYGCNWPdxwFRBIy5Cf6pcahSsdzL2jkni3Hh1RKGRLmulBblBe1BSNTDz2kAUtWUzFRZP9Cy3AtPM7K5LVnqaQJjD3NOC0KadUBj4R2bmM2XedY5VMYZIFJQRSCmJlWCmFpho3TPvYzQyjZDQxrmpZ1nQ5dCk4cCSNpy4ZzuDdqoJhckuqR4At4rSSXuUuYHiS1hBgKIvyLWmJDSJJ0jaV1Lrm5DbRmNo/dZny+ihIWZYdCWuPiuoNC5CKaEZ3p0T3hNh4Axd8MKUSTGuVnKhWmuNzgXLPXsj7L5CIExUiizJoSRNagyEYCQq1LLGS6ZGU1pzHVtTCVN3rfTs1MMe1FBAN1Xkec6OasBKR7GZmDS5lA3KSbhmpRSYkaFJ5Qbo1hYMx1PwMos9mlpgMLmRUJEpTS0UqNjAIFglsDSzaTwsIqkpETyFUYvDLXdz6qWA5U5m4Aql6WSm0WilJmqWLCO6FgpK0sBPgU11tchcg0owqFIV2tSXqELFoNi9Fn3SggscudJ9iWaToewESjPgfODIrg6zHJRtHoy0rv0WQ1E4HBZgLaKgGDCu9gzRvQ14PWC/JIbUTnMvCrp6yplXK2+53YX/WJmLV7IA7XjJAswSRkvw/v0lSlJwZimlHJgntJcbZnBJFK7sWpuf34hN1FruKEYj814WO6bezJW2UxcXkSxsZFOdSZeSJDe/I7I2XtJGYIkxHTw4WWJ+MyGUsNYzNK6y9V3r5Q6ct75yoam74lxTDw0YXfgn0x9t9jJNK1H9tBlbU0AtYCQ0D2VgGUQjoWBHFeJMc74BndQEBEfMjTxmT5BbfqMuGsTMw3uNWLnubyIKUSiqZv7SkS7iaWIlTIZXN/OBiYgeZFDgd/1D80y3sOIrZTmRoEAOsqUVgwzYQVipmPHSH9+Ivq2VsiltJCwKcTcXxhuFdTNzOPdUBTvqkiSDOIN6ySD2zcQcpk4Gk4FJA3FmCodurpkowc4RQTfVrHYV7dSm1tx0oiU7a84yU8e5vyqhnQB5oyiHgZYkdnRWRLMNN/0JBD2r3ODGbooi+pgIIo1nSGiahlpooKbxkmCuKtlMDJt50/LhDd4pqEXWaUkIapGgIo09LQJWY2UUxQLzOzPLaDHZw64xOIdOaQDrVA+mRjfxCvvOBrrfid/JhKa/uGQXqfya0dWTjlM5zDTS/ijO7ZUqfCf0ISMaOTgf7HPCKEBpLVyd4alrafrewn5XHXjD8ZJ1UY+CglyZKezoyhi9vDKfIoFqydgK5BaMFhjlgliZQtwtCeVeqtlIYLFrDrsT6vb3W8pBQWB1vD1fMMndvLI0JYEWgm4Kb6+kVEIYLUkiqWlnuo+lle3Iyhz2gs8nhKabW9kMG+3rJWEO4EhIrHI0Wd/QuxYY3xCX+pqpvdGRQGWmmWqkmratDauBiyzmNUtBYccqReFw6fR2sqF5baYHLXaFMGWJ9Ob1Sm8Vo/cNroW3J86ANdugwm64RTlfD9KTtNcg+MNt7UW5XKmBTrpvwWXDOX1Ca6FLIm3n64p7IUxNY0BkMzONJIxE5th2Uk01UkSBqQ17GTR6ioxiPJXkBi9zM9RyANVIst5VLLWNTWkv0yg7U861dUq3kTAUxe+SWy0xCIVZuurv06JpJ4qylKSY5qZelgRSk2uFsjAIONKBg2Y0sU+2UOa6JArWY8VIZDrgtu2ic63NxCMzzZlpLMxJUfZ9G2zOPHSlACp2XzixnayL9L6/c6ogd82CRxpVFhvsg3PegfAPj8tWudYIz1d4WBxpUEnLm5L4B9CXd9PeMonTEvHHNmpIPGgAyNSDgoa+2kxBb9KDJ9wum0tLKhgJDBgb9h3XNeuJAKlt0yPMYVL0n3rfOjawZEvXUWf2QqRaW1KAtVwQBVQRiGKzS9toH3rKXG7nNlUFTQlbw7VTTSdTZmE+d4fAkCIiKY0Jt4YsNTNprUR/BBlYBlGam+g5pmB3PeR2KzfULl00hAqTYsu2FpJAM1FEUpAot2mo+wD5aGQicDuDjr3kidOOwRy+kqSv/ZwITZqbzz44QtPeZtzg1mNfoMNGVuGxqAqW9Fbar2PkhAN8ti1hVQ+oYaHZVrItEFtdFcWQyHnf/tPSskNRFLru4rqfyDVUQ0NtcvPpVqZZ60KsBKEd0/VyE8EqoaASwkbs6Fmi73e7HmvK0kAkoTAAuOuWDaDrTXnsz7qZdSjd2oGZMSub8t3ndbBRYhuaXg4qNsCvs/BKM3PzUrvN5mARaV/L1b5KYZ2foJ0qlNXQiT1qWR8stovosSrgMFe7lwMzsixJWyppTVsXNLBQFZStSJoD4N5faEmZuY2MWheHr19peV2nGtDtGfQF/LEUc69Dv4MIpd8ya09OYXAQLYURAteejtawDK+bD/edw/E9RazDpDRAdN2CsmMR7BoxTUYjLjb6k1yTSzORSJTxZTPLONoqf5r5Zp/0asdEtdBMR+LcHPjUWm8Jb6eiHAhrziwMPumJqGfKpiZrSu3KjK4tIpWNqEKYr0khSEVRe1VCQ6gwptjWDNHim45JXgnM69xu5XQzTTvVJFlxbUNL+JDCAt+W7ZPbhSE1tAZbCaAWSrTQZL1CpMh1/tIzqHFWXYFHNNFicN9XD7KyCpB5G/0gV3Zoy1TqO21uO4obTpe6EJ6U2yqX+5Yl5p1LT9y3L9W7RT/GOqV7Fg4Os4tE8eSYWkwyXRHkuWbZ4WrKsjRcyWk70pLUfRp5qkS/DnKLTrk3EvNNErejphcywpYv5w02c2e0kxdWtBrd74ilMN20YU9bqTQL4YTWny0KBIE9/M7etSQEkTRRPJCQ2GFsaGu3xPITCxfzAiLLlCZLXJS0SlVKE4QwVRWMhIa7GEmDKAyoQ/bVUnWf5S5kQbvya7WtXgt627UFt/4wIFBqT+x2FsPh9hs5utge906nxKdh+cI0W0csRYT0hY+KMY2UxXpm0F+SMWkskKYYv902F3q0LFjrmbTb3+nQBTYWSbFlB8NhWJk2tWI3MxEzH1oxdR+zv8eiRZ+9neSDHEjtSZA5zFDYHRk3kJfCRCWliuWpyNVUHpxVEqbZivPCZT1XJqoF0mzhCaHRqeqnaEdBK0nRB+0VLvobQD3VmtAmxc0UWjl0cj3AqHbRK3EjOvt+nYKWQ0S0FxVz7xzo7RcsKYxYdR+PlWKr46pjZgut+f8BL6Okkq3KeMAAAAAASUVORK5CYII="]))

@app.get("/")
def index():
    return PAGE, 200, {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"}

@app.get("/api/players")
def all_players():
    """Every player in the database: account_id and nickname. Read-only.
    ?format=txt returns one 'nick<TAB>account_id' line per player."""
    with db_lock, db() as c:
        rows = c.execute("SELECT aid, nick FROM players ORDER BY nick COLLATE NOCASE").fetchall()
    if request.args.get("format") == "txt":
        body = "\n".join(f"{r['nick']}\t{r['aid']}" for r in rows) + "\n"
        return body, 200, {"Content-Type": "text/plain; charset=utf-8"}
    return jsonify(count=len(rows), players=[{"nick": r["nick"], "account_id": r["aid"]} for r in rows])

# ---------- mod users + bans ----------
def init_users():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS users (aid INTEGER, iid TEXT, nick TEXT, first_seen INTEGER,
            last_seen INTEGER, hits INTEGER DEFAULT 1, PRIMARY KEY(aid, iid));
        CREATE TABLE IF NOT EXISTS bans (kind TEXT, val TEXT, reason TEXT, ts INTEGER, src TEXT,
            PRIMARY KEY(kind, val));
        CREATE TABLE IF NOT EXISTS noads (aid INTEGER PRIMARY KEY, ts INTEGER);
        CREATE TABLE IF NOT EXISTS verified (aid INTEGER PRIMARY KEY, ts INTEGER);
        """)

@app.get("/api/hello")
def hello():
    """Called by the mod: registers nick + account id + install id, answers {banned: bool, ads: bool}."""
    try:
        aid = int(request.args.get("aid", ""))
    except ValueError:
        return jsonify(banned=False)
    iid = re.sub(r"[^0-9a-zA-Z]", "", request.args.get("iid", ""))[:64]
    nick = (request.args.get("nick", "") or "").strip()[:40]
    if aid <= 0 or aid > 10**12 or not iid:
        return jsonify(banned=False)
    now = int(time.time())
    with db_lock, db() as c:
        if not c.execute("SELECT 1 FROM users WHERE aid=?", (aid,)).fetchone():
            _week_wake.set()
        c.execute("""INSERT INTO users(aid, iid, nick, first_seen, last_seen, hits) VALUES(?,?,?,?,?,1)
                     ON CONFLICT(aid, iid) DO UPDATE SET nick=excluded.nick,
                     last_seen=excluded.last_seen, hits=hits+1""", (aid, iid, nick, now, now))
        ba = c.execute("SELECT 1 FROM bans WHERE kind='aid' AND val=?", (str(aid),)).fetchone()
        bi = c.execute("SELECT 1 FROM bans WHERE kind='iid' AND val=?", (iid,)).fetchone()
        if ba and not bi:   # banned account on a new install -> ban that install too
            c.execute("INSERT OR IGNORE INTO bans(kind,val,reason,ts,src) VALUES('iid',?,?,?,?)",
                      (iid, "linked", now, str(aid)))
        na = c.execute("SELECT 1 FROM noads WHERE aid=?", (aid,)).fetchone()
        ve = c.execute("SELECT 1 FROM verified WHERE aid=?", (aid,)).fetchone()
        born = c.execute("SELECT v FROM meta WHERE k='born'").fetchone()
    return jsonify(banned=bool(ba or bi), ads=not na, verified=bool(ve), born=born["v"] if born else None)

def _admin_ok():
    if not ADMIN_TOKEN:
        return False
    t = request.headers.get("Authorization", "")
    t = t[7:] if t.startswith("Bearer ") else ""
    ok = hmac.compare_digest(t.encode(), ADMIN_TOKEN.encode())
    if not ok:
        time.sleep(1)   # slow down password guessing
    return ok

@app.get("/admin")
def admin_page():
    return ADMIN_PAGE, 200, {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"}

@app.get("/admin/api/users")
def admin_users():
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    with db_lock, db() as c:
        rows = c.execute("""SELECT aid, MIN(first_seen) f, MAX(last_seen) l, SUM(iid NOT LIKE 'old%') installs, SUM(hits) hits,
                (SELECT nick FROM users u2 WHERE u2.aid=u.aid ORDER BY last_seen DESC LIMIT 1) nick
                FROM users u GROUP BY aid ORDER BY l DESC""").fetchall()
        bans = {r["val"]: r for r in c.execute("SELECT val, reason, ts FROM bans WHERE kind='aid'")}
        noads = {r["aid"] for r in c.execute("SELECT aid FROM noads")}
        ver = {r["aid"] for r in c.execute("SELECT aid FROM verified")}
        dev, seat = {}, {}   # newest PC and newest phone of every player; who uses each device now: it may be another account of the same person
        for r in c.execute("SELECT aid, iid, nick, os, ver, code, base, st, stc, last_seen, air, airt, airm, airb, airw, airk, airl, airn, mail, heli, helik, helit, ui, uim FROM users WHERE os IS NOT NULL ORDER BY last_seen DESC"):
            n = seat.setdefault((r["iid"], r["os"]), r)
            if r["os"] not in dev.setdefault(r["aid"], {}):
                dev[r["aid"]][r["os"]] = dict(os=n["os"], ver=n["ver"], code=n["code"] or 0, base=n["base"] or 0, st=n["st"] or "", stc=n["stc"] or 0, last=n["last_seen"], air=n["air"], airt=r["airt"] or 0, airm=r["airm"] or "", airb=n["airb"] or 0, airw=n["airw"] or "",
                                              airk=n["airk"] or 0, airl=n["airl"] or 0, airn=n["airn"] or "", mail=n["mail"], ui=n["ui"] or "", uim=n["uim"] or "", heli=n["heli"], helik=n["helik"] or 0, helit=r["helit"] or 0, alt="" if n["aid"] == r["aid"] else n["nick"] or str(n["aid"]))
        fly = {r["aid"]: r for r in c.execute("SELECT aid, plan, id FROM air_order WHERE id>=?", (int((time.time() - AIR_KEEP) * 1000),))}
        hel = {r["aid"]: r["id"] for r in c.execute("SELECT aid, id FROM heli_order WHERE id>=?", (int((time.time() - AIR_KEEP) * 1000),))}
        upds, mails, pults = _upd_list(c), mail_map(c), pult_map(c)
    out, seen = [], set()
    for r in rows:
        b = bans.get(str(r["aid"])); seen.add(str(r["aid"]))
        out.append(dict(aid=r["aid"], nick=r["nick"], first=r["f"], last=r["l"], installs=r["installs"],
                        hits=r["hits"], banned=bool(b), reason=(b["reason"] if b else ""), ads=r["aid"] not in noads, verified=r["aid"] in ver,
                        dev=sorted(dev.get(r["aid"], {}).values(), key=lambda x: x["os"], reverse=True), fly=(fly[r["aid"]]["plan"] or "0") if r["aid"] in fly else "", fid=fly[r["aid"]]["id"] if r["aid"] in fly else 0, till=fly[r["aid"]]["id"] // 1000 + AIR_KEEP if r["aid"] in fly else 0, mail=bool(mails[r["aid"]]) if r["aid"] in mails else None, pult=pults.get(r["aid"]), hid=hel.get(r["aid"], 0)))
    for v, b in bans.items():   # banned ids that never connected
        if v not in seen:
            out.append(dict(aid=int(v), nick="", first=b["ts"], last=b["ts"], installs=0, hits=0,
                            banned=True, reason=b["reason"], ads=int(v) not in noads, verified=int(v) in ver))
    return jsonify(count=len(out), banned=sum(1 for o in out if o["banned"]), users=out, updates=upds, now=int(time.time()))

@app.post("/admin/api/ban")
def admin_ban():
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    d = request.get_json(silent=True) or {}
    try:
        aid = int(d.get("aid"))
    except (TypeError, ValueError):
        return jsonify(error="bad aid"), 400
    reason = str(d.get("reason", ""))[:200]
    now = int(time.time())
    with db_lock, db() as c:
        c.execute("INSERT OR REPLACE INTO bans(kind,val,reason,ts,src) VALUES('aid',?,?,?,NULL)", (str(aid), reason, now))
        for (iid,) in c.execute("SELECT iid FROM users WHERE aid=?", (aid,)).fetchall():
            c.execute("INSERT OR IGNORE INTO bans(kind,val,reason,ts,src) VALUES('iid',?,?,?,?)",
                      (iid, reason, now, str(aid)))
    return jsonify(ok=True)

@app.post("/admin/api/unban")
def admin_unban():
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    d = request.get_json(silent=True) or {}
    try:
        aid = int(d.get("aid"))
    except (TypeError, ValueError):
        return jsonify(error="bad aid"), 400
    with db_lock, db() as c:
        c.execute("DELETE FROM bans WHERE (kind='aid' AND val=?) OR src=?", (str(aid), str(aid)))
    return jsonify(ok=True)

@app.post("/admin/api/ads")
def admin_ads():
    """Turn the in-battle Telegram ad off / back on for one account."""
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    d = request.get_json(silent=True) or {}
    try:
        aid = int(d.get("aid"))
    except (TypeError, ValueError):
        return jsonify(error="bad aid"), 400
    if not isinstance(d.get("ads"), bool):
        return jsonify(error="bad ads"), 400
    with db_lock, db() as c:
        if d["ads"]:
            c.execute("DELETE FROM noads WHERE aid=?", (aid,))
        else:
            c.execute("INSERT OR REPLACE INTO noads(aid,ts) VALUES(?,?)", (aid, int(time.time())))
    return jsonify(ok=True)

@app.post("/admin/api/verify")
def admin_verify():
    """Give or take away the blue Verified badge of one account."""
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    d = request.get_json(silent=True) or {}
    try:
        aid = int(d.get("aid"))
    except (TypeError, ValueError):
        return jsonify(error="bad aid"), 400
    if not isinstance(d.get("verified"), bool):
        return jsonify(error="bad verified"), 400
    with db_lock, db() as c:
        if d["verified"]:
            c.execute("INSERT OR REPLACE INTO verified(aid,ts) VALUES(?,?)", (aid, int(time.time())))
        else:
            c.execute("DELETE FROM verified WHERE aid=?", (aid,))
    return jsonify(ok=True)

# ---------- ratings (damage, wins, rating battles): only the people who use the mod, and all of them ----------
WEEK_EVERY = int(os.environ.get("WEEK_EVERY", "30"))                    # seconds between updates of the rating
WEEK_ALIVE = int(os.environ.get("WEEK_ALIVE", str(30 * 86400)))         # who has not opened the mod for this long leaves the rating
RANK_MIN = int(os.environ.get("RANK_MIN", "20"))                        # places are given from this many battles a week

_week_wake = threading.Event()                                          # a new player of the mod: count him right away

def init_week():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS mod_week (period TEXT, aid INTEGER, b0 INTEGER, w0 INTEGER, d0 INTEGER,
            b INTEGER, w INTEGER, d INTEGER, updated INTEGER, nick TEXT, PRIMARY KEY(period, aid))""")
        c.execute("CREATE TABLE IF NOT EXISTS mod_rb (aid INTEGER PRIMARY KEY, score INTEGER, cal INTEGER, season INTEGER, battles INTEGER)")

def mod_players(c):
    """Accounts whose mod was seen lately; banned players are left out."""
    rows = c.execute("""SELECT DISTINCT aid FROM users WHERE last_seen >= ?
                        AND CAST(aid AS TEXT) NOT IN (SELECT val FROM bans WHERE kind='aid')""", (int(time.time()) - WEEK_ALIVE,))
    return {r["aid"] for r in rows}

def week_ask(part):
    """Totals of these accounts. One impossible id makes the game refuse the whole request, so then it is asked in halves."""
    try:
        return wg("account/info/", {"account_id": ",".join(map(str, part)), "extra": "statistics.rating",
                                    "fields": "nickname,statistics.all.battles,statistics.all.wins,statistics.all.damage_dealt,"
                                              "statistics.rating.battles,statistics.rating.mm_rating,statistics.rating.calibration_battles_left,"
                                              "statistics.rating.current_season"}) or {}
    except ApiError as ex:
        if "ACCOUNT_ID" not in str(ex) or len(part) < 2:
            return None
        h = len(part) // 2
        a, b = week_ask(part[:h]), week_ask(part[h:])
        return None if a is None and b is None else dict(a or {}, **(b or {}))

def week_cycle():
    """Asks the game for the totals of every mod user (100 accounts per call) and counts what was played since Monday 13:00.
    The first answer of the week, or the first one after the mod was installed, is the starting point."""
    per = period_info()["key"]
    with db_lock, db() as c:
        who = mod_players(c)
    aids, n = sorted(who), 0
    for i in range(0, len(aids), 100):
        part = aids[i:i + 100]
        data = week_ask(part)
        if data is None:
            continue  # keep the last known numbers
        now = int(time.time())
        with db_lock, db() as c:
            for aid in part:
                info = data.get(str(aid)) or {}
                a = (info.get("statistics") or {}).get("all") or {}
                b, w, d, nick = a.get("battles"), a.get("wins"), a.get("damage_dealt"), str(info.get("nickname") or "")[:40]
                if not nick or not all(isinstance(x, int) for x in (b, w, d)):
                    continue   # no such account in this region
                r = c.execute("SELECT * FROM mod_week WHERE period=? AND aid=?", (per, aid)).fetchone()
                if not r:
                    c.execute("INSERT INTO mod_week VALUES(?,?,?,?,?,?,?,?,?,?)", (per, aid, b, w, d, b, w, d, now, nick))
                elif b >= r["b0"]:
                    c.execute("UPDATE mod_week SET b=?, w=?, d=?, updated=?, nick=? WHERE period=? AND aid=?", (b, w, d, now, nick, per, aid))
                q = (info.get("statistics") or {}).get("rating") or {}   # the same points that the game shows: calibration must be over
                rb, cal, mm = int(q.get("battles") or 0), int(q.get("calibration_battles_left") or 0), float(q.get("mm_rating") or 0)
                c.execute("INSERT OR REPLACE INTO mod_rb VALUES(?,?,?,?,?)", (aid, round(mm * 10 + 3000) if rb > 0 and not cal and mm > 0 else 0,
                                                                                  cal if rb > 0 else 0, int(q.get("current_season") or 0), rb))
                n += 1
            c.execute("INSERT OR REPLACE INTO meta VALUES('last_cycle',?)", (str(now),))
    with db_lock, db() as c:   # the last three weeks are enough
        old = [r["period"] for r in c.execute("SELECT DISTINCT period FROM mod_week ORDER BY period DESC")][3:]
        for p in old:
            c.execute("DELETE FROM mod_week WHERE period=?", (p,))
    return n

def week_worker():
    while True:
        try:
            week_cycle()
        except Exception as ex:  # never let the worker die
            with db_lock, db() as c:
                c.execute("INSERT OR REPLACE INTO meta VALUES('last_error',?)", (("week: " + str(ex))[:200],))
        time.sleep(min(3, WEEK_EVERY))
        _week_wake.wait(max(0, WEEK_EVERY - 3))
        _week_wake.clear()

@app.get("/api/rating")
def rating():
    mode = request.args.get("mode") if request.args.get("mode") in ("win", "rb") else "dmg"
    try:
        limit = max(1, min(1000, int(request.args.get("limit", 100))))
    except ValueError:
        limit = 100
    per = period_info()
    with db_lock, db() as c:
        who = mod_players(c)
        got, nicks = {}, {}   # nicks come from the game, not from the mod: a made-up name cannot get in here
        for r in c.execute("SELECT * FROM mod_week ORDER BY period"):
            nicks[r["aid"]] = r["nick"]
            if r["period"] == per["key"]:
                got[r["aid"]] = r
        rbs = {r["aid"]: r for r in c.execute("SELECT * FROM mod_rb") if r["aid"] in who}
        last = c.execute("SELECT v FROM meta WHERE k='last_cycle'").fetchone()
    season = max([r["season"] for r in rbs.values() if r["battles"]] or [0])   # points of a past season do not count
    out = []
    for aid in who & set(nicks):
        r, q = got.get(aid), rbs.get(aid)
        q = q if q and q["season"] == season else None
        n, w, d = (max(0, r["b"] - r["b0"]), max(0, r["w"] - r["w0"]), max(0, r["d"] - r["d0"])) if r else (0, 0, 0)
        out.append({"nick": nicks[aid], "account_id": aid, "battles": n, "wn8": 0, "avg_dmg": round(d / n) if n else 0,
                    "winrate": round(100.0 * min(w, n) / n, 2) if n else 0.0, "updated": r["updated"] if r else 0,
                    "rb": q["score"] if q else 0, "rb_cal": q["cal"] if q else 0})
    val = "winrate" if mode == "win" else "avg_dmg"
    out.sort(key=(lambda p: (p["rb"], p["rb_cal"] > 0, -p["rb_cal"])) if mode == "rb" else
             (lambda p: (p["battles"] >= RANK_MIN, p[val] if p["battles"] >= RANK_MIN else p["battles"], p["battles"], p["avg_dmg"])), reverse=True)
    return jsonify(mode=mode, mod=True, min_battles=RANK_MIN, total=len(out), period=per["key"],
                   period_start=per["start"].isoformat(), period_end=per["end"].isoformat(),
                   last_cycle=int(last["v"]) if last else None, players=out[:limit])

# A restart of a free hosting wipes the files of the server, and with them the starting points of the week. So every mod keeps
# a copy of them, sealed by the server: after a restart the first mod to come gives it back. Nobody but the server can read
# or forge it, because the key is made from ADMIN_TOKEN.
def _snap_key(what):
    return hmac.new(ADMIN_TOKEN.encode(), b"week-copy-2 " + what, hashlib.sha256).digest()

def _snap_mix(data, iv):
    k, out = _snap_key(b"mix"), bytearray()
    for i in range(0, len(data), 32):
        out += bytes(a ^ b for a, b in zip(data[i:i + 32], hmac.new(k, iv + i.to_bytes(8, "big"), hashlib.sha256).digest()))
    return bytes(out)

def _snap_seal(data):
    iv = hmac.new(_snap_key(b"iv"), data, hashlib.sha256).digest()[:16]
    z = iv + _snap_mix(data, iv)
    return base64.urlsafe_b64encode(z + hmac.new(_snap_key(b"sign"), z, hashlib.sha256).digest()).decode()

def _snap_open(text):
    """The sealed data, or None if the text is damaged, foreign or forged."""
    try:
        raw = base64.urlsafe_b64decode(str(text or "").strip().encode())
    except Exception:
        return None
    z, sign = raw[:-32], raw[-32:]
    if len(z) < 16 or not ADMIN_TOKEN or not hmac.compare_digest(sign, hmac.new(_snap_key(b"sign"), z, hashlib.sha256).digest()):
        return None
    return _snap_mix(z[16:], z[:16])

def snap_make(c):
    per = period_info()["key"]
    base = {r["aid"]: [r["b0"], r["w0"], r["d0"], r["nick"]] for r in c.execute("SELECT * FROM mod_week WHERE period=?", (per,))}
    seen = {r["aid"]: [r["n"], r["f"], r["l"]] for r in c.execute("SELECT aid, MAX(nick) n, MIN(first_seen) f, MAX(last_seen) l FROM users GROUP BY aid")}
    rows = [[aid] + seen[aid] + base.get(aid, []) for aid in sorted(mod_players(c))]
    return _snap_seal(zlib.compress(json.dumps({"p": per, "u": rows}, ensure_ascii=False, separators=(",", ":")).encode(), 9))

def snap_take(c, text):
    """Puts the copy back. The start of the week is the smallest total anyone remembers: totals of an account only grow."""
    z = _snap_open(text)
    if z is None:
        return 0
    d = json.loads(zlib.decompressobj().decompress(z, 4 * 1024 * 1024))
    per, n = period_info()["key"], 0
    for r in d.get("u", [])[:20000]:
        aid, nick, first, last = r[:4]
        if not c.execute("SELECT 1 FROM users WHERE aid=?", (aid,)).fetchone():
            c.execute("INSERT INTO users(aid, iid, nick, first_seen, last_seen, hits) VALUES(?,'oldkeep',?,?,?,0)", (aid, nick, first, last))
            n += 1
        if d.get("p") == per and len(r) == 8:
            have = c.execute("SELECT * FROM mod_week WHERE period=? AND aid=?", (per, aid)).fetchone()
            if not have:
                c.execute("INSERT INTO mod_week VALUES(?,?,?,?,?,?,?,?,0,?)", (per, aid, r[4], r[5], r[6], r[4], r[5], r[6], r[7])); n += 1
            elif r[4] < have["b0"]:
                c.execute("UPDATE mod_week SET b0=?, w0=?, d0=? WHERE period=? AND aid=?", (r[4], r[5], r[6], per, aid)); n += 1
    return n

@app.route("/api/keep", methods=["GET", "POST"])
def keep():
    if not ADMIN_TOKEN:
        return jsonify(ok=False)
    iid = re.sub(r"[^0-9a-zA-Z]", "", request.args.get("iid", ""))[:64]
    aid = request.args.get("aid", "")
    with db_lock, db() as c:
        if not aid.isdigit() or len(aid) > 12 or not c.execute("SELECT 1 FROM users WHERE aid=? AND iid=?", (int(aid), iid)).fetchone():
            return jsonify(ok=False)
        n = 0
        if request.method == "POST":
            if (request.content_length or 0) > 1024 * 1024:
                return jsonify(ok=False), 413
            try:
                n = snap_take(c, request.get_data(as_text=True))
            except Exception:
                n = 0
            if n:
                _week_wake.set()
        return jsonify(ok=True, back=n, born=c.execute("SELECT v FROM meta WHERE k='born'").fetchone()["v"], copy=snap_make(c))

# ---------- updates of the mod: the owner uploads a signed file and chooses who gets it ----------
UPD_DIR = os.environ.get("UPD_DIR", os.path.join(os.path.dirname(os.path.abspath(DB_FILE)), "updates"))
UPD_PART = 512 * 1024                                              # the mod downloads in pieces of this size
UPD_MAX = int(os.environ.get("UPD_MAX", str(60 * 1024 * 1024)))   # largest file that can be uploaded
UPD_LINKS = ("t.me", "github.com", "drive.google.com", "disk.yandex.ru", "yadi.sk", "mega.nz", "mediafire.com", "www.mediafire.com")
UPD_OS = ("pc", "apk")
# public half of the owner's key: files signed with any other key are refused here and in the mod itself
UPD_N = int("b17508ed9d3afcbc7b4e21a02cd1b9bde061304b8b128ccfa568a0a66af72ce5ed09d53405aac90edcbabacd911a2b81c846e1125a770ea1926fd9cefead134d3127b6c5653c5dfdf8e01ff18d086a90be05c5ca8a83a84666d4336bc660c86cb50e60386bbfc29b8d0da9fe87d37a58c662c733f5622161b498ffcd7caec61a71b090ffd23e2e3d0226da83c7ae52a0c3899f1b8816a653331c6c7148e2f24a6adc0f690eaceb4690604062ef51604fcdcc00631fe3f40a21f520c514d7a256d7487afaa8aebb6e74c5477ba918de3e7b510c82e2cfcf2fe17ba53c97529c1ad389baa8d15c819df88be489738ea9ca1c392fb1d964f544017e0a6759a40af3", 16)
UPD_E = 65537

def init_updates():
    os.makedirs(UPD_DIR, exist_ok=True)
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS updates (id INTEGER PRIMARY KEY, os TEXT, kind TEXT, ver TEXT, code INTEGER,
            head BLOB, sig BLOB, off INTEGER, size INTEGER, lo INTEGER, hi INTEGER, url TEXT, note TEXT, ts INTEGER,
            everyone INTEGER DEFAULT 0, UNIQUE(os, kind));
        CREATE TABLE IF NOT EXISTS upd_to (id INTEGER, aid INTEGER, yes INTEGER, PRIMARY KEY(id, aid));
        """)
        cols = [r["name"] for r in c.execute("PRAGMA table_info(users)")]
        for name, kind in (("os", "TEXT"), ("ver", "TEXT"), ("code", "INTEGER"), ("base", "INTEGER"), ("st", "TEXT"), ("stc", "INTEGER"), ("sts", "INTEGER")):
            if name not in cols:
                c.execute(f"ALTER TABLE users ADD COLUMN {name} {kind}")
        c.execute("INSERT OR IGNORE INTO meta VALUES('born', ?)", (str(int(time.time() * 1000)),))   # new number = the server lost its data
    for n in os.listdir(UPD_DIR):   # leftovers of interrupted uploads
        if n.startswith("tmp-"):
            try: os.remove(os.path.join(UPD_DIR, n))
            except OSError: pass

def upd_code(kind_os, ver):
    """'1.22.1' -> 12201 for the PC, '28.1' -> 2801 for the phone."""
    m = re.fullmatch(r"v?(\d{1,3})(?:\.(\d{1,2}))?(?:\.(\d{1,2}))?", str(ver or "").strip())
    if not m:
        return 0
    a, b, d = (int(x or 0) for x in m.groups())
    return a * 10000 + b * 100 + d if kind_os == "pc" else a * 100 + b

def _rsa_ok(data, sig):
    k = (UPD_N.bit_length() + 7) // 8
    if len(sig) != k:
        return False
    m = pow(int.from_bytes(sig, "big"), UPD_E, UPD_N).to_bytes(k, "big")
    t = bytes.fromhex("3031300d060960864801650304020105000420") + hashlib.sha256(data).digest()
    return hmac.compare_digest(m, b"\x00\x01" + b"\xff" * (k - len(t) - 3) + b"\x00" + t)

def upd_open(path):
    """Reads and checks an update file: who signed it and whether it arrived in full."""
    with open(path, "rb") as f:
        if f.read(4) != b"BSU1":
            raise ValueError("это не файл обновления мода")
        head = f.read(int.from_bytes(f.read(2), "little"))
        sig = f.read(int.from_bytes(f.read(2), "little"))
        off = f.tell()
        if not _rsa_ok(b"BSU1" + head, sig):
            raise ValueError("файл подписан чужим ключом или испорчен")
        d = json.loads(head)
        sha, size = hashlib.sha256(), 0
        for b in iter(lambda: f.read(1 << 20), b""):
            sha.update(b); size += len(b)
        if size != d["size"] or sha.hexdigest() != d["sha"]:
            raise ValueError("файл загрузился не полностью")
        if d["os"] not in UPD_OS or d["code"] != upd_code(d["os"], d["v"]):
            raise ValueError("в файле странная версия")
    return d, head, sig, off

def upd_file(u):
    return os.path.join(UPD_DIR, f"{int(u['id'])}.bsu")

def upd_for(c, aid, osn, code, base):
    """What this player should get: the owner's choice for the player first, then the choice for everybody."""
    out = {}
    for u in c.execute("SELECT * FROM updates WHERE os=? AND code>?", (osn, code)).fetchall():
        own = c.execute("SELECT yes FROM upd_to WHERE id=? AND aid=?", (u["id"], aid)).fetchone()
        if not (own["yes"] if own else u["everyone"]):
            continue
        if u["kind"] == "link":
            out["link"] = dict(id=u["id"], v=u["ver"], url=u["url"])
        elif u["lo"] <= base <= u["hi"] and os.path.exists(upd_file(u)):
            out["file"] = dict(id=u["id"], head=base64.b64encode(u["head"]).decode(), sig=base64.b64encode(u["sig"]).decode())
    return out

def _int(name, default=0):
    try:
        return int(request.args.get(name, ""))
    except ValueError:
        return default

@app.get("/api/update")
def update_check():
    """Asked by the mod once a minute: tells its version and how the update goes, answers with what to install."""
    aid, osn = _int("aid"), request.args.get("os", "")
    iid = re.sub(r"[^0-9a-zA-Z]", "", request.args.get("iid", ""))[:64]
    if aid <= 0 or aid > 10**12 or not iid or osn not in UPD_OS:
        return jsonify(ok=False)
    ver = re.sub(r"[^0-9.]", "", request.args.get("v", ""))[:12]
    code, base = upd_code(osn, ver), _int("b")
    st = re.sub(r"[^0-9a-z:.]", "", request.args.get("s", ""))[:24]
    nick, now = (request.args.get("nick", "") or "").strip()[:40], int(time.time())
    with db_lock, db() as c:
        c.execute("""INSERT INTO users(aid, iid, nick, first_seen, last_seen, hits, os, ver, code, base, st, stc, sts) VALUES(?,?,?,?,?,1,?,?,?,?,?,?,?)
                     ON CONFLICT(aid, iid) DO UPDATE SET nick=CASE WHEN excluded.nick<>'' THEN excluded.nick ELSE nick END, last_seen=excluded.last_seen,
                     os=excluded.os, ver=excluded.ver, code=excluded.code, base=excluded.base, st=excluded.st, stc=excluded.stc, sts=excluded.sts""",
                  (aid, iid, nick, now, now, osn, ver, code, base, st, _int("sc"), now))
        if c.execute("SELECT 1 FROM bans WHERE (kind='aid' AND val=?) OR (kind='iid' AND val=?)", (str(aid), iid)).fetchone():
            return jsonify(ok=True)
        return jsonify(ok=True, **air_talk(c, aid, iid, now, osn, code), **heli_talk(c, aid, iid, now, osn), **mail_talk(c, aid, iid, now), **upd_for(c, aid, osn, code, base))

@app.get("/api/update/file")
def update_file():
    """One piece of the file. The mod asks for the next piece only outside a battle, so the download can stop at any moment."""
    off = _int("off", -1)
    with db_lock, db() as c:
        u = c.execute("SELECT * FROM updates WHERE id=? AND kind='file'", (_int("id"),)).fetchone()
    if not u or off < 0 or off >= u["size"] or not os.path.exists(upd_file(u)):
        return "", 404
    with open(upd_file(u), "rb") as f:
        f.seek(u["off"] + off)
        b = f.read(UPD_PART)
    return b, 200, {"Content-Type": "application/octet-stream", "Cache-Control": "no-store"}

def _admin_json():
    """(data, None) or (None, answer with the error)"""
    if not _admin_ok():
        return None, (jsonify(error="unauthorized"), 401)
    j = request.get_json(silent=True)
    return (j if isinstance(j, dict) else {}), None

def _upd_put(c, osn, kind, ver, code, **k):
    """One file and one link per platform: a new one replaces the old one, and nobody is chosen for it yet."""
    for r in c.execute("SELECT id, kind FROM updates WHERE os=? AND kind=?", (osn, kind)).fetchall():
        _upd_drop(c, r["id"])
    uid = max(int(time.time() * 1000), (c.execute("SELECT MAX(id) FROM updates").fetchone()[0] or 0) + 1)
    c.execute("""INSERT INTO updates(id, os, kind, ver, code, head, sig, off, size, lo, hi, url, note, ts, everyone) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,0)""",
              (uid, osn, kind, ver, code, k.get("head"), k.get("sig"), k.get("off", 0), k.get("size", 0), k.get("lo", 0), k.get("hi", 0), k.get("url", ""), k.get("note", ""), int(time.time())))
    return uid

def _upd_drop(c, uid):
    c.execute("DELETE FROM updates WHERE id=?", (uid,))
    c.execute("DELETE FROM upd_to WHERE id=?", (uid,))
    try:
        os.remove(upd_file({"id": uid}))
    except OSError:
        pass

@app.post("/admin/api/upd/part")
def admin_upd_part():
    """The file comes in pieces: a phone connection can break, and the web server has a time limit for one request."""
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    t, off = re.sub(r"[^0-9a-z]", "", request.args.get("t", ""))[:24], _int("off", -1)
    if not t or off < 0:
        return jsonify(error="bad piece"), 400
    path = os.path.join(UPD_DIR, "tmp-" + t)
    have = os.path.getsize(path) if os.path.exists(path) else 0
    if off == 0:
        have = 0
    if off != have:
        return jsonify(ok=False, have=have)
    b = request.get_data(cache=False)
    if off + len(b) > UPD_MAX:
        return jsonify(error="файл слишком большой"), 400
    with open(path, "wb" if off == 0 else "ab") as f:
        f.write(b)
    return jsonify(ok=True, have=off + len(b))

@app.post("/admin/api/upd/done")
def admin_upd_done():
    d, bad = _admin_json()
    if bad:
        return bad
    path = os.path.join(UPD_DIR, "tmp-" + re.sub(r"[^0-9a-z]", "", str(d.get("t", "")))[:24])
    if not os.path.isfile(path):
        return jsonify(error="файл не загружен"), 400
    try:
        h, head, sig, off = upd_open(path)
    except (ValueError, KeyError, TypeError, OSError) as ex:
        try: os.remove(path)
        except OSError: pass
        return jsonify(error=str(ex) if isinstance(ex, ValueError) and not isinstance(ex, json.JSONDecodeError) else "файл не читается"), 400
    with db_lock, db() as c:
        uid = _upd_put(c, h["os"], "file", h["v"], h["code"], head=head, sig=sig, off=off, size=h["size"], lo=h["base"][0], hi=h["base"][1], note=str(h.get("note", ""))[:300])
        os.replace(path, upd_file({"id": uid}))
    return jsonify(ok=True, id=uid, os=h["os"], ver=h["v"])

@app.post("/admin/api/upd/link")
def admin_upd_link():
    """A big update (new APK): the mod only shows a button that opens this page."""
    d, bad = _admin_json()
    if bad:
        return bad
    osn, ver, url = str(d.get("os", "")), str(d.get("ver", "")).strip().lstrip("vV"), str(d.get("url", "")).strip()
    code = upd_code(osn, ver)
    m = re.fullmatch(r"https://([a-z0-9.\-]+)/[^\s\"'<>\\]{1,300}", url)
    if osn not in UPD_OS or not code:
        return jsonify(error="версия пишется цифрами, например 29"), 400
    if not m or m.group(1) not in UPD_LINKS:
        return jsonify(error="ссылка должна начинаться с https:// и вести на " + ", ".join(UPD_LINKS[:7])), 400
    with db_lock, db() as c:
        uid = _upd_put(c, osn, "link", ver, code, url=url)
    return jsonify(ok=True, id=uid)

@app.post("/admin/api/upd/send")
def admin_upd_send():
    """{id, aid: number or "all", yes: bool}: who gets this update and who does not."""
    d, bad = _admin_json()
    if bad:
        return bad
    if not isinstance(d.get("yes"), bool) or not isinstance(d.get("id"), int):
        return jsonify(error="bad request"), 400
    with db_lock, db() as c:
        u = c.execute("SELECT * FROM updates WHERE id=?", (d["id"],)).fetchone()
        if not u:
            return jsonify(error="этого обновления уже нет"), 400
        if d.get("aid") == "all":
            c.execute("DELETE FROM upd_to WHERE id=?", (u["id"],))
            c.execute("UPDATE updates SET everyone=? WHERE id=?", (int(d["yes"]), u["id"]))
        elif isinstance(d.get("aid"), int) and d["aid"] > 0:
            if bool(u["everyone"]) == d["yes"]:
                c.execute("DELETE FROM upd_to WHERE id=? AND aid=?", (u["id"], d["aid"]))
            else:
                c.execute("INSERT OR REPLACE INTO upd_to(id, aid, yes) VALUES(?,?,?)", (u["id"], d["aid"], int(d["yes"])))
        else:
            return jsonify(error="bad aid"), 400
    return jsonify(ok=True)

@app.post("/admin/api/upd/drop")
def admin_upd_drop():
    d, bad = _admin_json()
    if bad:
        return bad
    with db_lock, db() as c:
        _upd_drop(c, int(d.get("id") or 0))
    return jsonify(ok=True)

def _upd_list(c):
    out = []
    for u in c.execute("SELECT * FROM updates ORDER BY os DESC, kind").fetchall():
        to = c.execute("SELECT aid, yes FROM upd_to WHERE id=?", (u["id"],)).fetchall()
        out.append(dict(id=u["id"], os=u["os"], kind=u["kind"], ver=u["ver"], code=u["code"], size=u["size"], lo=u["lo"], hi=u["hi"], url=u["url"], note=u["note"], ts=u["ts"],
                        everyone=bool(u["everyone"]), yes=[r["aid"] for r in to if r["yes"]], no=[r["aid"] for r in to if not r["yes"]],
                        have=u["kind"] == "link" or os.path.exists(upd_file(u))))
    return out

@app.get("/admin/api/state")
def admin_state():
    """Everything the owner has set up. The admin page keeps a copy, because free hosting forgets its files after a restart."""
    if not _admin_ok():
        return jsonify(error="unauthorized"), 401
    with db_lock, db() as c:
        t = lambda q: [dict(r) for r in c.execute(q).fetchall()]
        return jsonify(born=c.execute("SELECT v FROM meta WHERE k='born'").fetchone()["v"], updates=_upd_list(c),
                       users=t("SELECT aid, iid, nick, first_seen, last_seen, hits, os, ver, code, base FROM users"), bans=t("SELECT kind, val, reason, ts, src FROM bans"),
                       noads=[r["aid"] for r in t("SELECT aid FROM noads")], verified=[r["aid"] for r in t("SELECT aid FROM verified")], mails=t("SELECT aid, yes FROM mail_hide"), pults=t("SELECT aid, n FROM pult"))

@app.post("/admin/api/restore")
def admin_restore():
    """Puts a saved copy back. Nothing that is already here gets overwritten."""
    d, bad = _admin_json()
    if bad:
        return bad
    now, n = int(time.time()), 0
    num = lambda x, z=None: x if isinstance(x, int) and not isinstance(x, bool) and 0 <= x < 10**15 else z
    L = lambda k, t=dict: [x for x in d[k] if isinstance(x, t)][:20000] if isinstance(d.get(k), list) else []
    with db_lock, db() as c:
        for r in L("users"):
            aid = num(r.get("aid")); iid = re.sub(r"[^0-9a-zA-Z]", "", str(r.get("iid", "")))[:64]
            if not aid or not iid:
                continue
            c.execute("""INSERT INTO users(aid, iid, nick, first_seen, last_seen, hits, os, ver, code, base) VALUES(?,?,?,?,?,?,?,?,?,?)
                         ON CONFLICT(aid, iid) DO UPDATE SET first_seen=MIN(first_seen, excluded.first_seen)""",
                      (aid, iid, str(r.get("nick", ""))[:40], num(r.get("first_seen"), now), num(r.get("last_seen"), now), num(r.get("hits"), 1),
                       r.get("os") if r.get("os") in UPD_OS else None, re.sub(r"[^0-9.]", "", str(r.get("ver") or ""))[:12] or None, num(r.get("code")), num(r.get("base"))))
            n += 1
        for r in L("bans"):
            if r.get("kind") in ("aid", "iid") and re.fullmatch(r"[0-9a-zA-Z]{1,64}", str(r.get("val", ""))):
                c.execute("INSERT OR IGNORE INTO bans(kind,val,reason,ts,src) VALUES(?,?,?,?,?)", (r["kind"], str(r["val"]), str(r.get("reason") or "")[:200], num(r.get("ts"), now), str(r["src"])[:64] if r.get("src") else None))
        for k in ("noads", "verified"):
            for aid in L(k, int):
                if num(aid):
                    c.execute(f"INSERT OR IGNORE INTO {k}(aid, ts) VALUES(?,?)", (aid, now))
        for r in L("mails"):   # what the server has learned from the mods meanwhile gives way to the owner's own copy
            if num(r.get("aid")) and r.get("yes") in (0, 1):
                c.execute("INSERT INTO mail_hide(aid, yes, own, ts) VALUES(?,?,1,?) ON CONFLICT(aid) DO UPDATE SET yes=excluded.yes, own=1 WHERE own=0", (r["aid"], int(r["yes"]), now))
        for r in L("pults"):
            if num(r.get("aid")) and num(r.get("n")) is not None:
                c.execute("INSERT OR IGNORE INTO pult(aid, n) VALUES(?,?)", (r["aid"], r["n"]))
        for u in L("updates"):   # links come back whole; for files the choice of players comes back after the file itself is uploaded again
            if u.get("os") not in UPD_OS or u.get("kind") not in ("file", "link"):
                continue
            have = c.execute("SELECT * FROM updates WHERE os=? AND kind=?", (u["os"], u["kind"])).fetchone()
            if not have and u["kind"] == "link" and re.fullmatch(r"https://[a-z0-9.\-]+/[^\s\"'<>\\]{1,300}", str(u.get("url", ""))) and u["url"].split("/")[2] in UPD_LINKS and upd_code(u["os"], u.get("ver")):
                uid = _upd_put(c, u["os"], "link", str(u["ver"]), upd_code(u["os"], u["ver"]), url=u["url"])
                have = c.execute("SELECT * FROM updates WHERE id=?", (uid,)).fetchone()
            if not have or have["code"] != u.get("code") or have["everyone"] or c.execute("SELECT 1 FROM upd_to WHERE id=?", (have["id"],)).fetchone():
                continue
            c.execute("UPDATE updates SET everyone=? WHERE id=?", (int(bool(u.get("everyone"))), have["id"]))
            for k, yes in (("yes", 1), ("no", 0)):
                for aid in (u[k] if isinstance(u.get(k), list) else [])[:20000]:
                    if num(aid):
                        c.execute("INSERT OR REPLACE INTO upd_to(id, aid, yes) VALUES(?,?,?)", (have["id"], aid, yes))
        if re.fullmatch(r"[0-9]{1,16}", str(d.get("born", ""))):   # the data is the same as before the restart: other browsers of the owner need not offer their copies
            c.execute("UPDATE meta SET v=? WHERE k='born'", (str(d["born"]),))
    return jsonify(ok=True, users=n)


# ---------- the planes with the banner: the owner launches them for a player from the admin page ----------
# PC 1.23.4 and newer: as many planes as the owner wants (up to five), each in its own direction, right in the battle that is being fought.
# The phone does the same since 28.17 (the plane itself came with the APK 28.13). Older PC mods know nothing about the plan and fly one plane in the next battle.
AIR_PLAN = re.compile(r"[0-8]{1,5}")   # one digit for a plane: 0..7 the direction, 8 a circle (air.js, paths)
AIR_WORDS = 12305   # the first PC version that can write the owner's text on the banner instead of the usual one
AIR_PC = 12600      # older PC mods have the old biplane, no gun and no Ukrainian flag: they get the update with the first launch
AIR_CLOTH = re.compile(r"[01]{1,5}")   # one digit for a plane: 0 the banner with fire, 1 the flag of Ukraine; older mods always show the fire
AIR_KIND = re.compile(r"[0-2]{1,5}")   # one digit for a plane: 0 the A-10, 1 the old biplane, 2 the barrel with a pilot
AIR_SMOKE = re.compile(r"(?:[012][0-9]{2}){1,5}")   # three digits for a plane: 0 the banner, 1 coloured smoke, 2 the text written with smoke; then two colours (ink.js), equal ones mean one colour
AIR_SMOKES = 12800   # the first PC version with the smoke
AIR_KINDS = 12700   # the first PC version that has all three; an older one flies its own plane and gets the update with the launch
AIR_VOL = (0, 25, 50, 75, 100)   # how loud the planes are, %; older mods always fly at full volume
AIR_LONG = 60       # the longest text; the mod itself puts up to 32 letters of it on the banner
AIR_APK = 2813   # the plane itself is inside the APK, a small update cannot bring it to an older one
AIR_LIVE_APK = 2817   # the first phone version that flies right in the battle; an older one gets no launches, because its plane would come much later and as if by itself
AIR_KEEP = 3600     # a launch waits for a battle this many seconds, then it is over: what was launched yesterday must not fly today

def init_air():
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS air_order (aid INTEGER PRIMARY KEY, id INTEGER)")
        for table, name, kind in (("users", "air", "TEXT"), ("users", "airt", "INTEGER"), ("users", "airm", "TEXT"), ("users", "airb", "INTEGER"), ("users", "airw", "TEXT"), ("users", "airg", "INTEGER"), ("users", "airk", "INTEGER"), ("users", "airl", "INTEGER"), ("users", "airn", "TEXT"), ("air_order", "plan", "TEXT"), ("air_order", "words", "TEXT"), ("air_order", "vol", "INTEGER"), ("air_order", "cloth", "TEXT"), ("air_order", "kind", "TEXT"), ("air_order", "smoke", "TEXT")):
            if name not in [r["name"] for r in c.execute(f"PRAGMA table_info({table})")]:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")

def air_words(v):
    """Texts for the banners, one for a plane in the order of the plan; an empty one is the usual banner. None: not a list of texts."""
    if v is None:
        return []
    if not isinstance(v, list) or len(v) > 5 or not all(isinstance(x, str) for x in v):
        return None
    out = [" ".join("".join(ch if ch.isprintable() else " " for ch in x).split())[:AIR_LONG] for x in v]
    return out if any(out) else []

def air_drop(c, now):
    """Launches that have found no battle in time are over. The number of a launch is the moment when the owner pressed the button, in milliseconds."""
    c.execute("DELETE FROM air_order WHERE id<?", (int((now - AIR_KEEP) * 1000),))

def air_wait(c, aid, iid, osn, now, table="air_order"):
    """The launch that waits for this device: for the account that is playing, or for another account that was used on this very device and is not playing anywhere else now.
    The owner launches planes for a person, and a person may have two accounts.
    What a player has launched himself flies only on his own account: somebody else may be playing on that computer."""
    o = c.execute(f"SELECT * FROM {table} WHERE aid=?", (aid,)).fetchone()
    if o:
        return o
    for r in c.execute(f"SELECT o.* FROM {table} o JOIN users u ON u.aid=o.aid WHERE u.iid=? AND u.os=? AND o.aid<>? AND COALESCE(o.own,0)=0 ORDER BY o.id DESC", (iid, osn, aid)).fetchall():
        if not c.execute("SELECT 1 FROM users WHERE aid=? AND iid<>? AND last_seen>?", (r["aid"], iid, now - 180)).fetchone():
            return r
    return None

def air_talk(c, aid, iid, now, osn="pc", code=AIR_WORDS):
    """The mod tells how its plane is doing and which launch it has carried out; the answer is the launch that waits for this player."""
    if "air" not in request.args:   # an older mod: it cannot be launched from here
        c.execute("UPDATE users SET air=NULL WHERE aid=? AND iid=?", (aid, iid))
        return {}
    st, where, at, bt = (re.sub(r"[^0-9a-z_]", "", request.args.get(k, ""))[:40] for k in ("air", "airm", "airw", "airb"))
    # the battle the player is in: 0 no battle, -1 it is loading, otherwise when it began
    began = -1 if bt == "l" else now - min(int(bt), 7200) if bt.isdigit() and len(bt) < 6 else 0
    # airg: the launch this device was given; airk: the launch it has confirmed. Without this the admin page would take yesterday's "accepted" for an answer to today's launch
    was = c.execute("SELECT airg FROM users WHERE iid=? AND os=? ORDER BY last_seen DESC, airg DESC", (iid, osn)).fetchone()
    took = was["airg"] or 0 if was and re.fullmatch(r"o|f|w\d*", st) else 0
    c.execute("UPDATE users SET air=?, airb=?, airw=?, airk=? WHERE aid=? AND iid=?", (st, began, at if began else "", took, aid, iid))
    if began:
        c.execute("UPDATE users SET airl=?, airn=CASE WHEN ?<>'' THEN ? ELSE airn END WHERE aid=? AND iid=?", (now, at, at, aid, iid))
    air_drop(c, now)
    o = None if osn == "apk" and code < AIR_LIVE_APK else air_wait(c, aid, iid, osn, now)
    if o and o["id"] == _int("aird"):
        c.execute("DELETE FROM air_order WHERE aid=?", (o["aid"],))
        c.execute("UPDATE users SET airt=?, airm=? WHERE iid=? AND aid IN (?,?)", (now, where, iid, aid, o["aid"]))
        o = None
    c.execute("UPDATE users SET airg=? WHERE iid=? AND os=?", (o["id"] if o else 0, iid, osn))
    return dict(air=dict(id=o["id"], p=o["plan"] or "0", **(dict(t=json.loads(o["words"])) if o["words"] else {}), **({} if o["vol"] in (None, 100) else dict(v=o["vol"])), **(dict(c=o["cloth"]) if o["cloth"] else {}), **(dict(k=o["kind"]) if o["kind"] else {}), **(dict(m=o["smoke"]) if o["smoke"] else {}))) if o else {}

def air_help(c, aid, words, kinds=False, smoke=False, need=0):
    """A player whose mod is too old to be launched (or to show the text) gets the uploaded update together with the launch: it installs itself, then the plane flies."""
    n, last = 0, {}   # newest PC and newest phone, as in the list of players
    for d in c.execute("SELECT os, code, base, air FROM users WHERE aid=? AND os IS NOT NULL ORDER BY last_seen DESC", (aid,)).fetchall():
        last.setdefault(d["os"], d)
    for d in last.values():
        if d["os"] == "apk" and (need or (d["base"] or 0) < AIR_APK):
            continue
        for u in c.execute("SELECT * FROM updates WHERE os=? AND kind='file' AND code>?", (d["os"], d["code"] or 0)).fetchall():
            old = d["air"] is None or d["os"] == "apk" and (d["code"] or 0) < AIR_LIVE_APK or d["os"] == "pc" and (d["code"] or 0) < (need or (AIR_SMOKES if smoke else AIR_KINDS if kinds else AIR_PC))
            if old and u["lo"] <= (d["base"] or 0) <= u["hi"]:
                if u["everyone"]:
                    c.execute("DELETE FROM upd_to WHERE id=? AND aid=?", (u["id"], aid))
                else:
                    c.execute("INSERT OR REPLACE INTO upd_to(id, aid, yes) VALUES(?,?,1)", (u["id"], aid))
                n = 1
    return n

def air_read(d):
    """What to launch: (plan, texts, volume, cloths, kinds, smoke); None: something in it is wrong."""
    plan = d.get("p", "0")
    if not isinstance(plan, str) or not AIR_PLAN.fullmatch(plan):
        return None
    words = air_words(d.get("t"))
    if words is None:
        return None
    words, vol = words[:len(plan)], d.get("v", 100)
    if isinstance(vol, bool) or vol not in AIR_VOL:
        return None
    cloth = d.get("c", "")
    if not isinstance(cloth, str) or cloth and not AIR_CLOTH.fullmatch(cloth):
        return None
    cloth = cloth[:len(plan)].ljust(len(plan), "0")
    kind = d.get("k", "")
    if not isinstance(kind, str) or kind and not AIR_KIND.fullmatch(kind):
        return None
    kind = kind[:len(plan)].ljust(len(plan), "0").rstrip("0") and kind[:len(plan)].ljust(len(plan), "0")
    smoke = d.get("m", "")
    if not isinstance(smoke, str) or smoke and (not AIR_SMOKE.fullmatch(smoke) or len(smoke) != 3 * len(plan)):
        return None
    if not any(smoke[i] != "0" for i in range(0, len(smoke), 3)):
        smoke = ""
    return plan, words, int(vol), cloth, kind, smoke

def air_put(c, who, o, own=0):
    """Launches for these players. own: the player did it himself on his own page (srv_pult.py)."""
    plan, words, vol, cloth, kind, smoke = o
    n = max(int(time.time() * 1000), (c.execute("SELECT MAX(id) FROM air_order").fetchone()[0] or 0) + 1)
    c.executemany("INSERT OR REPLACE INTO air_order(aid, id, plan, words, vol, cloth, kind, smoke, own) VALUES(?,?,?,?,?,?,?,?,?)", [(x, n, plan, json.dumps(words, ensure_ascii=False) if any(words) else None, int(vol), cloth if "1" in cloth else None, kind or None, smoke or None, own) for x in who])
    return n

@app.post("/admin/api/air")
def admin_air():
    """{aid: number or "all", yes: bool, p: plan, t: texts, v: volume, c: cloths, k: kinds of planes, m: smoke}: the planes fly in the battle of this player, now or in the next one within AIR_KEEP; or the launch is called off."""
    d, bad = _admin_json()
    if bad:
        return bad
    aid = d.get("aid")
    if not isinstance(d.get("yes"), bool) or not (aid == "all" or isinstance(aid, int) and not isinstance(aid, bool) and 0 < aid < 10**12):
        return jsonify(error="bad request"), 400
    o = air_read(d)
    if o is None:
        return jsonify(error="bad request"), 400
    with db_lock, db() as c:
        if not d["yes"]:
            c.execute("DELETE FROM air_order" + ("" if aid == "all" else " WHERE aid=?"), () if aid == "all" else (aid,))
            return jsonify(ok=True)
        who = [r["aid"] for r in c.execute("SELECT DISTINCT aid FROM users WHERE CAST(aid AS TEXT) NOT IN (SELECT val FROM bans WHERE kind='aid')")] if aid == "all" else [aid]
        n = air_put(c, who, o)
        upd = sum(air_help(c, x, any(o[1]), bool(o[4]), bool(o[5])) for x in who)
    return jsonify(ok=True, n=len(who), upd=upd, id=n)


# ---------- the e-mail in the settings of the game: the owner hides it for players who stream ----------
# PC 1.23.9 and newer: dots instead of the address. The mod never sees the address itself. The choice covers the whole computer: a second account of the same person must not show its address either.
MAIL_PC = 12309

def init_mail():
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS mail_hide (aid INTEGER PRIMARY KEY, yes INTEGER, own INTEGER, ts INTEGER)")   # own=0: this server lost its data and learned the choice back from the mod
        if "mail" not in [r["name"] for r in c.execute("PRAGMA table_info(users)")]:
            c.execute("ALTER TABLE users ADD COLUMN mail TEXT")
        for name in ("ui", "uim"):   # how the button and the window of the statistics are doing (PC 1.31.0): see uiSay in admin.html
            if name not in [r["name"] for r in c.execute("PRAGMA table_info(users)")]:
                c.execute(f"ALTER TABLE users ADD COLUMN {name} TEXT")

def mail_talk(c, aid, iid, now):
    """The mod tells whether the e-mail is hidden in its game: 0 no, 1 yes, w yes but the game has to be restarted, a/b/x/n it does not work out.
    The answer is the owner's choice. Nothing is known about this computer: no answer, and the mod leaves everything as it is."""
    st = re.sub(r"[^01wabxn]", "", request.args.get("mail", ""))[:1] or None
    c.execute("UPDATE users SET ui=?, uim=? WHERE aid=? AND iid=?", (re.sub(r"[^a-zA-Z0-9.-]", "", request.args.get("ui", ""))[:80], re.sub(r"[^\w .:()'-]", " ", request.args.get("uim", ""))[:90], aid, iid))
    c.execute("UPDATE users SET mail=? WHERE aid=? AND iid=?", (st, aid, iid))
    if st is None:
        return {}
    yes = c.execute("SELECT MAX(yes) FROM mail_hide WHERE aid IN (SELECT aid FROM users WHERE iid=?)", (iid,)).fetchone()[0]
    if yes is None and st != "0":
        yes = 1
        c.execute("INSERT OR REPLACE INTO mail_hide(aid, yes, own, ts) VALUES(?,1,0,?)", (aid, now))
    return {} if yes is None else dict(mail=yes)

def mail_map(c):
    """{aid: 1 the e-mail is hidden on a computer of this player, 0 the owner has shown it again}; players nobody has decided about are absent."""
    own = {r["aid"]: r["yes"] for r in c.execute("SELECT aid, yes FROM mail_hide").fetchall()}
    out, at = dict(own), {}
    if any(own.values()):
        for r in c.execute("SELECT DISTINCT aid, iid FROM users").fetchall():
            at.setdefault(r["iid"], set()).add(r["aid"])
    for s in at.values():
        if any(own.get(x) for x in s):
            out.update((x, 1) for x in s)
    return out

@app.post("/admin/api/mail")
def admin_mail():
    """{aid, yes: bool}: hide the e-mail in the settings of the game of this player, or show it again."""
    d, bad = _admin_json()
    if bad:
        return bad
    aid, yes, now, upd = d.get("aid"), d.get("yes"), int(time.time()), 0
    if not isinstance(yes, bool) or not isinstance(aid, int) or isinstance(aid, bool) or not 0 < aid < 10**12:
        return jsonify(error="bad request"), 400
    with db_lock, db() as c:
        # shown again: on the whole computer, whichever account it was hidden for
        who = [aid] if yes else [aid] + [r["aid"] for r in c.execute("SELECT DISTINCT aid FROM users WHERE aid<>? AND iid IN (SELECT iid FROM users WHERE aid=?) AND aid IN (SELECT aid FROM mail_hide WHERE yes=1)", (aid, aid)).fetchall()]
        c.executemany("INSERT OR REPLACE INTO mail_hide(aid, yes, own, ts) VALUES(?,?,1,?)", [(x, int(yes), now) for x in who])
        # a mod that is too old for this gets the uploaded update at once
        pc = c.execute("SELECT code, base FROM users WHERE aid=? AND os='pc' ORDER BY last_seen DESC", (aid,)).fetchone() if yes else None
        if pc and (pc["code"] or 0) < MAIL_PC:
            for u in c.execute("SELECT * FROM updates WHERE os='pc' AND kind='file' AND code>=?", (MAIL_PC,)).fetchall():
                if u["lo"] <= (pc["base"] or 0) <= u["hi"]:
                    c.execute("DELETE FROM upd_to WHERE id=? AND aid=?" if u["everyone"] else "INSERT OR REPLACE INTO upd_to(id, aid, yes) VALUES(?,?,1)", (u["id"], aid))
                    upd = 1
    return jsonify(ok=True, upd=upd)

# ---------- the helicopter in the hangar: it circles slowly around the tank with a board, the text is written by the owner or by the player on his own page ----------
HELI_PC = 12900   # the first PC version that has it; the phone does not
HELI_LAPS = (1, 3, 5, 10)

def init_heli():
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS heli_order (aid INTEGER PRIMARY KEY, id INTEGER, words TEXT, vol INTEGER, cloth TEXT, laps INTEGER, own INTEGER, kind TEXT)")
        if "kind" not in [r["name"] for r in c.execute("PRAGMA table_info(heli_order)")]:
            c.execute("ALTER TABLE heli_order ADD COLUMN kind TEXT")
        for name, kind in (("heli", "TEXT"), ("helig", "INTEGER"), ("helik", "INTEGER"), ("helit", "INTEGER")):   # helig: the launch this device was given, helik: the one it has confirmed, helit: when the last one flew
            if name not in [r["name"] for r in c.execute("PRAGMA table_info(users)")]:
                c.execute(f"ALTER TABLE users ADD COLUMN {name} {kind}")

def heli_talk(c, aid, iid, now, osn):
    """The mod tells how its helicopter is doing; the answer is the launch that waits for this player."""
    if "heli" not in request.args:
        c.execute("UPDATE users SET heli=NULL WHERE aid=? AND iid=?", (aid, iid))
        return {}
    st = re.sub(r"[^0-9a-z]", "", request.args["heli"])[:20]
    was = c.execute("SELECT helig FROM users WHERE iid=? AND os=? ORDER BY last_seen DESC, helig DESC", (iid, osn)).fetchone()
    c.execute("UPDATE users SET heli=?, helik=? WHERE aid=? AND iid=?", (st, was["helig"] or 0 if was and st in ("o", "w", "f", "scene") else 0, aid, iid))
    c.execute("DELETE FROM heli_order WHERE id<?", (int((now - AIR_KEEP) * 1000),))
    o = air_wait(c, aid, iid, osn, now, "heli_order")
    if o and o["id"] == _int("helid"):
        c.execute("DELETE FROM heli_order WHERE aid=?", (o["aid"],))
        c.execute("UPDATE users SET helit=? WHERE iid=? AND aid IN (?,?)", (now, iid, aid, o["aid"]))
        o = None
    c.execute("UPDATE users SET helig=? WHERE iid=? AND os=?", (o["id"] if o else 0, iid, osn))
    return dict(heli=dict(id=o["id"], t=o["words"] or "", v=o["vol"], c=o["cloth"], n=o["laps"], k=o["kind"] or "1")) if o else {}

def heli_read(d):
    """(text, volume, board, laps, which: 1 green army one, 0 blue and yellow); None: something in it is wrong."""
    t, v, cl, n, k = d.get("t", ""), d.get("v", 100), d.get("c", "0"), d.get("n", 3), d.get("k", "1")
    if not isinstance(t, str) or isinstance(v, bool) or v not in AIR_VOL or cl not in ("0", "1") or k not in ("0", "1") or isinstance(n, bool) or n not in HELI_LAPS:
        return None
    return (air_words([t]) or [""])[0], int(v), cl, int(n), k

def heli_put(c, who, o, own=0):
    n = max(int(time.time() * 1000), (c.execute("SELECT MAX(id) FROM heli_order").fetchone()[0] or 0) + 1)
    c.executemany("INSERT OR REPLACE INTO heli_order(aid, id, words, vol, cloth, laps, kind, own) VALUES(?,?,?,?,?,?,?,?)", [(x, n, *o, own) for x in who])
    return n

@app.post("/admin/api/heli")
def admin_heli():
    """{aid: number or "all", yes: bool, t: text, v: volume, c: board, n: laps, k: which}"""
    d, bad = _admin_json()
    if bad:
        return bad
    aid = d.get("aid")
    if not isinstance(d.get("yes"), bool) or not (aid == "all" or isinstance(aid, int) and not isinstance(aid, bool) and 0 < aid < 10**12):
        return jsonify(error="bad request"), 400
    o = heli_read(d)
    if o is None:
        return jsonify(error="bad request"), 400
    with db_lock, db() as c:
        if not d["yes"]:
            c.execute("DELETE FROM heli_order" + ("" if aid == "all" else " WHERE aid=?"), () if aid == "all" else (aid,))
            return jsonify(ok=True)
        who = [r["aid"] for r in c.execute("SELECT DISTINCT aid FROM users WHERE CAST(aid AS TEXT) NOT IN (SELECT val FROM bans WHERE kind='aid')")] if aid == "all" else [aid]
        n = heli_put(c, who, o)
        upd = sum(air_help(c, x, False, need=HELI_PC) for x in who)
    return jsonify(ok=True, n=len(who), upd=upd, id=n)

@app.post("/my/api/heli")
def my_heli():
    """The same from the player's own page: the key says who it is (srv_pult.py)."""
    d = request.get_json(silent=True)
    if not isinstance(d, dict) or not isinstance(d.get("yes"), bool):
        return jsonify(error="bad request"), 400
    now = int(time.time())
    with db_lock, db() as c:
        aid = pult_who(c)
        if aid is None:
            return jsonify(error="closed"), 403
        if not d["yes"]:
            c.execute("DELETE FROM heli_order WHERE aid=? AND own=1", (aid,))
            return jsonify(ok=True)
        o = heli_read(d)
        if o is None:
            return jsonify(error="bad request"), 400
        if now - (c.execute("SELECT last FROM pult WHERE aid=?", (aid,)).fetchone()["last"] or 0) < PULT_GAP:
            return jsonify(error="soon"), 409
        n = heli_put(c, [aid], o, 1)
        c.execute("UPDATE pult SET last=?, said=? WHERE aid=?", (now, "вертолёт: " + (o[0] or "без текста"), aid))
    return jsonify(ok=True, id=n)

# ---------- a remote of his own for a player (a streamer): he launches planes himself, and only for himself ----------
# The owner gives a link /my#<key>. Which player it belongs to is decided here from the key alone: whatever else the page sends, it cannot reach anybody else.
# The key is made from ADMIN_TOKEN and a random number, so a link that was taken back never works again, and after "Вернуть всё" the links people have still work.
PULT_GAP = 5   # seconds between two launches of one player

def init_pult():
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS pult (aid INTEGER PRIMARY KEY, n INTEGER, last INTEGER, said TEXT)")
        if "own" not in [r["name"] for r in c.execute("PRAGMA table_info(air_order)")]:
            c.execute("ALTER TABLE air_order ADD COLUMN own INTEGER")

def pult_key(aid, n):
    return f"{aid}-" + base64.b32encode(hmac.new(ADMIN_TOKEN.encode(), f"pult {aid} {n}".encode(), hashlib.sha256).digest()).decode()[:26].lower()

def pult_map(c):
    return {r["aid"]: dict(key=pult_key(r["aid"], r["n"]), last=r["last"] or 0, said=r["said"] or "") for r in c.execute("SELECT * FROM pult").fetchall()} if ADMIN_TOKEN else {}

def pult_who(c):
    """The player this key belongs to; None: no such key, it was taken back, or the player is banned."""
    m = re.fullmatch(r"Bearer (([0-9]{1,12})-[a-z2-7]{26})", request.headers.get("Authorization", ""))
    r = c.execute("SELECT aid, n FROM pult WHERE aid=?", (int(m[2]),)).fetchone() if m and ADMIN_TOKEN else None
    if not r or not hmac.compare_digest(m[1].encode(), pult_key(r["aid"], r["n"]).encode()):
        return None
    if c.execute("SELECT 1 FROM bans WHERE kind='aid' AND val=?", (str(r["aid"]),)).fetchone():
        return None
    return r["aid"]

@app.post("/admin/api/pult")
def admin_pult():
    """{aid, yes: bool}: give this player a link to launch planes for himself, or take it back."""
    d, bad = _admin_json()
    if bad:
        return bad
    aid, yes = d.get("aid"), d.get("yes")
    if not isinstance(yes, bool) or not isinstance(aid, int) or isinstance(aid, bool) or not 0 < aid < 10**12:
        return jsonify(error="bad request"), 400
    with db_lock, db() as c:
        if yes:
            c.execute("INSERT OR IGNORE INTO pult(aid, n) VALUES(?,?)", (aid, int.from_bytes(os.urandom(6), "big")))
            return jsonify(ok=True, key=pult_map(c)[aid]["key"])
        c.execute("DELETE FROM pult WHERE aid=?", (aid,))
        c.execute("DELETE FROM heli_order WHERE aid=? AND own=1", (aid,))
        c.execute("DELETE FROM air_order WHERE aid=? AND own=1", (aid,))   # what he has launched and what has not flown yet goes too
    return jsonify(ok=True)

@app.get("/my/api/state")
def my_state():
    with db_lock, db() as c:
        aid = pult_who(c)
        if aid is None:
            return jsonify(error="closed"), 403
        air_drop(c, int(time.time()))
        dev, nick = {}, ""
        for r in c.execute("SELECT * FROM users WHERE aid=? ORDER BY last_seen DESC", (aid,)).fetchall():
            nick = nick or r["nick"] or ""
            if r["os"] and r["os"] not in dev:
                top = c.execute("SELECT aid FROM users WHERE iid=? AND os=? ORDER BY last_seen DESC", (r["iid"], r["os"])).fetchone()
                dev[r["os"]] = dict(os=r["os"], ver=r["ver"], code=r["code"] or 0, base=r["base"] or 0, last=r["last_seen"], air=r["air"], airt=r["airt"] or 0, airm=r["airm"] or "", airb=r["airb"] or 0, airw=r["airw"] or "", airk=r["airk"] or 0, alt=bool(top and top["aid"] != aid), heli=r["heli"], helik=r["helik"] or 0, helit=r["helit"] or 0)
        o = c.execute("SELECT id, own FROM air_order WHERE aid=?", (aid,)).fetchone()
        h = c.execute("SELECT id, own FROM heli_order WHERE aid=?", (aid,)).fetchone()
    return jsonify(hid=h["id"] if h else 0, hown=bool(h and h["own"]), aid=aid, nick=nick, now=int(time.time()), dev=list(dev.values()), fid=o["id"] if o else 0, own=bool(o and o["own"]), till=o["id"] // 1000 + AIR_KEEP if o else 0)

@app.post("/my/api/air")
def my_air():
    """{yes, p, t, v, c, k, m} as in admin_air. There is no player in it: the key says who it is."""
    d = request.get_json(silent=True)
    if not isinstance(d, dict) or not isinstance(d.get("yes"), bool):
        return jsonify(error="bad request"), 400
    now = int(time.time())
    with db_lock, db() as c:
        aid = pult_who(c)
        if aid is None:
            return jsonify(error="closed"), 403
        if not d["yes"]:
            c.execute("DELETE FROM air_order WHERE aid=? AND own=1", (aid,))
            return jsonify(ok=True)
        o = air_read(d)
        if o is None:
            return jsonify(error="bad request"), 400
        if now - (c.execute("SELECT last FROM pult WHERE aid=?", (aid,)).fetchone()["last"] or 0) < PULT_GAP:
            return jsonify(error="soon"), 409
        n = air_put(c, [aid], o, 1)
        c.execute("UPDATE pult SET last=?, said=? WHERE aid=?", (now, " | ".join(x for x in o[1] if x)[:200], aid))
    return jsonify(ok=True, id=n)

_my = []
@app.get("/my")
def my_page():
    """The same window as in the admin page: its look and its planes are cut out of that page, nothing else of it gets here."""
    if not _my:
        cut = lambda a, b: ADMIN_PAGE[ADMIN_PAGE.index(a):ADMIN_PAGE.index(b, ADMIN_PAGE.index(a))]
        page = MY_PAGE
        for k, v in (("%CSS%", cut("<style>", "</style>")[7:]), ("%FB%", cut(' <div id="fs"', ' <div id="fa"')), ("/*%FLY%*/", cut("/* ---- самолёты: сколько и куда", "/* что будет, если нажать сейчас"))):
            page = page.replace(k, v)
        _my.append(page)
    return _my[0], 200, {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store", "Referrer-Policy": "no-referrer", "X-Robots-Tag": "noindex"}

MY_PAGE = r"""<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex">
<title>Мои самолёты</title><style>%CSS%
body{padding:12px 8px}#fb{margin:0 auto}#off{max-width:440px;margin:40px auto;text-align:center;font-size:16px}</style></head><body>
<div id="off">Подключаюсь…</div>
<div id="fb" class="hid"><h2 id="fn"></h2><div class="m">Самолёты и вертолёт прилетят только к вам, видите их только вы.</div>
%FB% <div id="fa" class="line"><button id="fg" class="v">✈ Запустить</button><button id="fk" class="hid">Отменить запуск</button></div></div>
<script>
"use strict";
var K="",S=null;try{K=localStorage.getItem("my_key")||""}catch(e){}
/* ключ из ссылки сразу убираем с экрана: стример мог бы показать его зрителям в строке адреса */
function key(){var h=location.hash.slice(1);if(!/^\d+-[a-z2-7]{26}$/.test(h))return;K=h;try{localStorage.setItem("my_key",K)}catch(e){}history.replaceState(null,"",location.pathname)}
key();window.onhashchange=function(){key();load()};
function $(i){return document.getElementById(i)}
function el(t,x,c){var e=document.createElement(t);if(x!=null)e.textContent=x;if(c)e.className=c;return e}
function hid(i,h){$(i).classList.toggle("hid",!!h)}
function ts(x){return new Date(x*1000).toLocaleTimeString("ru-RU",{hour:"2-digit",minute:"2-digit"})}
function api(p,b){return fetch(p,{method:b?"POST":"GET",headers:{"Authorization":"Bearer "+K,"Content-Type":"application/json"},body:b?JSON.stringify(b):undefined}).then(function(r){return r.json().then(function(j){if(!r.ok||j.error){var e=new Error(j.error==="closed"?"closed":j.error==="soon"?"Прошлый запуск был только что, подождите 5 секунд.":r.status===429?"Слишком часто, подождите минуту.":"Не получилось, попробуйте ещё раз.");throw e}return j})},function(){throw new Error("Сервер не отвечает. Он мог уснуть: подождите минуту.")})}
var FA=1;
/*%FLY%*/
READY=["ПОДПИШИСЬ НА КАНАЛ","СТАВЬ ЛАЙК ♥","ВСЕМ ПРИВЕТ! 🔥","УДАЧИ В БОЮ ★"];
function live(d){return d.os==="pc"?d.code>=12304:d.code>=2817&&d.base>=2813}
function fight(d){if(!d.airb||S.now-d.last>45)return"";return d.airb<0?"загружается бой":"идёт бой"+(d.airw?", "+d.airw:"")}
var BAD={dir:"мод не нашёл папку игры",no:"самолёты выключены у вас в моде",notset:"самолёты ещё не встали: закройте игру секунд на 20 и откройте снова",access:"у мода нет прав на запись в папку игры",busy:"файл игры занят, закройте игру и откройте снова",crash:"самолёты остановлены после вылетов игры"};
function flSay(){if(!S)return;var x,c="",d=S.dev.filter(live).sort(function(a,b){return(fight(b)?1:0)-(fight(a)?1:0)||b.last-a.last})[0],m=FM.slice(0,FP.length).join("");
 if(HM){var pc=heliDev(S.dev),hs=heliSay(pc,S.hid,S.now);if(pc&&pc.alt&&S.now-pc.last<90)hs=["Сейчас мод работает с другим вашим аккаунтом. Эта ссылка только для "+(S.nick||S.aid)+".","bad"];else if(pc&&pc.os==="pc"&&pc.code<12900)hs[0]+=" Попросите обновление у того, кто дал вам эту ссылку.";$("fs").textContent=hs[0];$("fs").className="st "+hs[1];hid("fk",!(S.hid&&S.hown));return}
 hid("fk",!(S.fid&&S.own));
 if(!d){x=S.dev.length?"Мод у вас старый, самолётами он управлять не умеет. Попросите обновление у того, кто дал вам эту ссылку.":"Мод с этого аккаунта ещё не выходил на связь. Откройте BlitzSession и игру.";c="bad"}
 else{var took=S.fid&&d.airk===S.fid,far=S.now-d.last>90,w=S.fid?" Запуск ждёт ещё "+Math.max(1,Math.ceil((S.till-S.now)/60))+" мин.":"",b=fight(d);
  if(d.air&&(BAD[d.air]||!/^(\d+|ready|o|f|w\d*)$/.test(d.air))){x="Сейчас не полетят: "+(BAD[d.air]||"что-то не так с модом, напишите тому, кто дал вам ссылку")+".";c="bad"}
  else if(d.alt&&!far){x="Сейчас мод работает с другим вашим аккаунтом. Эта ссылка только для "+(S.nick||S.aid)+"."+w;c="bad"}
  else if(took&&!far&&d.air==="f"){x="Летят прямо сейчас.";c="ok"}
  else if(took&&!far&&/^w/.test(d.air)){var s=+d.air.slice(1);x=s>6?"Принято. Взлетят примерно через "+s+" с, когда улетят прошлые.":"Принято, сейчас взлетят.";c="ok"}
  else if(S.fid){x=(far?"Запуск ждёт: мод сейчас не на связи.":took?"Мод принял запуск, полетят в бою.":"Запуск отправлен, жду ответа мода…")+w}
  else if(b){x="Сейчас "+b+". Нажмите, и через 5–15 секунд полетят.";c="ok"}
  else x=(far?"Мод сейчас не на связи: откройте BlitzSession и игру. ":"Сейчас вы не в бою. ")+"Запуск подождёт бой до часа.";
  if(!S.fid&&d.airt)x+=" Прошлый запуск долетел в "+ts(d.airt)+".";
  if(d.os!=="pc"&&(/[12]/.test(m)||/[12]/.test(flKinds())||FC.slice(0,FP.length).indexOf("1")>=0))x+=" На телефоне пока летает только кукурузник с обычным полотном.";
  else if(d.os==="pc"&&(/[12]/.test(m)&&d.code<12800||/[12]/.test(flKinds())&&d.code<12700||FC.slice(0,FP.length).indexOf("1")>=0&&d.code<12600))x+=" Ваш мод "+d.ver+" умеет ещё не всё, что вы выбрали: попросите обновление."}
 $("fs").textContent=x;$("fs").className="st "+c}
function fail(e){if(e.message==="closed"){S=null;hid("fb",true);hid("off",false);$("off").textContent=K?"Эта ссылка больше не работает. Попросите новую у того, кто её дал.":"Откройте страницу по своей личной ссылке."}else if(S){$("fs").textContent=e.message;$("fs").className="st bad"}else $("off").textContent=e.message}
function load(){return api("/my/api/state").then(function(j){var first=!S;S=j;if(first){hid("off",true);hid("fb",false);$("fn").textContent="✈ "+(j.nick||j.aid);flDraw()}flSay()}).catch(fail)}
$("fg").onclick=function(){var g=this;g.disabled=true;api(HM?"/my/api/heli":"/my/api/air",HM?flHeli():{yes:true,p:FP,t:FT.slice(0,FP.length),v:FV,c:FC.slice(0,FP.length).join(""),k:flKinds(),m:flSmokes(FP.length)}).then(load).catch(fail).then(function(){setTimeout(function(){g.disabled=false},5000)})};
$("fk").onclick=function(){var g=this;g.disabled=true;api(HM?"/my/api/heli":"/my/api/air",{yes:false}).then(load).catch(fail).then(function(){g.disabled=false})};
load();setInterval(function(){if(!document.hidden)load()},5000);
</script></body></html>"""
ADMIN_PAGE = r"""<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Admin</title><style>
*{box-sizing:border-box}
body{margin:0;background:#15171c;color:#e6e8ec;font:14px/1.4 system-ui,Arial,sans-serif;padding:12px}
input,button,textarea{font:inherit;padding:7px 10px;border-radius:6px;border:1px solid #3a3d46;background:#22252c;color:#fff}
button{cursor:pointer}button:disabled{opacity:.5;cursor:default}.r{background:#b8201c;border-color:#b8201c}.g{background:#2fb35a;border-color:#2fb35a}.v{background:#0a8cf0;border-color:#0a8cf0}
#bar{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.m{color:#8d9199;font-size:12px}.hid{display:none!important}
.box{margin-top:12px;border:1px solid #2b2d33;border-radius:10px;padding:10px;background:#1a1d23}.box h2{margin:0 0 6px;font-size:15px}
.line{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.upd{border-top:1px solid #2b2d33;margin-top:10px;padding-top:10px}.upd b{font-size:15px}.upd .line{margin-top:7px}
#note{margin-top:10px;padding:9px 10px;border-radius:8px;background:#22252c}#note.bad{background:#5a1a18}#note.ok{background:#174a2a}
#old{border-color:#8a6a00;background:#2a2410}textarea{width:100%;height:110px;margin-top:8px}
table{width:100%;border-collapse:collapse;margin-top:10px}td,th{padding:6px 5px;border-bottom:1px solid #2b2d33;text-align:left;vertical-align:middle}
tr.b td{background:#3a1614}.acts{display:grid;gap:4px;min-width:150px}.acts button{width:100%;white-space:nowrap;font-size:12px}.dev{white-space:nowrap}.st{color:#8d9199;font-size:12px;white-space:normal}.st.ok{color:#3ddc63}.st.bad{color:#ff8a80}
@font-face{font-family:rub;src:url(data:font/woff2;base64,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);unicode-range:U+0-24F,U+2000-206F,U+20AC}@font-face{font-family:rub;src:url(data:font/woff2;base64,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);unicode-range:U+0400-04FF,U+2116}
.tx{width:100%;margin-top:6px;padding:10px;font-size:15px}.pl .seg.ct{grid-template-columns:1fr 1fr;gap:6px;margin-top:6px}.pl .seg.ct button{padding:9px 4px;font-size:14px;white-space:nowrap}.pl .seg.kd{grid-template-columns:repeat(3,1fr);gap:6px;margin-top:6px}.pl .seg.kd button{padding:4px 2px 8px;font-size:14px}.kd i.kp{display:block!important;width:100%!important;max-width:150px;aspect-ratio:2/1;height:auto!important;margin:0 auto 2px;border-radius:0!important;background:url(data:image/png;base64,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) 0 0/300% 100% no-repeat}.pl .ct i.sw{width:26px;height:16px;border-radius:3px;margin-right:8px;vertical-align:-3px;display:inline-block;line-height:0}.pl .seg.md{grid-template-columns:repeat(3,1fr);gap:6px;margin-top:6px}.pl .seg.md button{padding:9px 2px;font-size:13px;white-space:nowrap}.cw{margin-top:8px;font-size:12px;color:#9aa3b2}.cw div{display:flex;flex-wrap:wrap;gap:6px;margin-top:4px}.cw button{width:32px;height:32px;padding:0;border-radius:50%;border:2px solid #3a3d46;min-width:0}.cw button.on{border-color:#fff;box-shadow:0 0 0 2px #2fb35a}.cw button.no{width:auto;border-radius:16px;padding:0 10px;font-size:12px}.pv{display:block;width:100%;margin-top:6px}.nt{font-size:12px;color:#ffb52e;margin-top:4px}#fw button{font-size:12px;padding:7px 9px}
#fl{position:fixed;inset:0;z-index:9;background:rgba(6,8,12,.78);display:flex;align-items:flex-start;justify-content:center;overflow:auto;padding:14px 8px}
#fb{width:100%;max-width:440px;background:#1a1d23;border:1px solid #3a3d46;border-radius:14px;padding:14px}#fb h2{margin:0;font-size:17px;overflow-wrap:anywhere}#fb h3{margin:12px 0 6px;font-size:13px;color:#8d9199;font-weight:600}
#fs{margin-top:6px;font-size:13px}#fm{margin:10px auto 0;display:block;width:240px;height:240px}
.seg{display:grid;gap:6px}.seg button{padding:9px 0;font-size:16px}.seg .on{background:#0a8cf0;border-color:#0a8cf0}#fc,#fv,#hv{grid-template-columns:repeat(5,1fr)}#fv button,#hv button{font-size:14px}#hl{grid-template-columns:repeat(4,1fr)}#hm{grid-template-columns:1fr 1fr;margin-top:10px}#hm button{font-size:14px;padding:10px 4px}#hk{grid-template-columns:1fr 1fr}#hk button{font-size:13px;padding:6px}#hk i{display:block;aspect-ratio:2.1;border-radius:8px;margin-bottom:5px;background:url(data:image/jpeg;base64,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) 0 0/200% 100%}#hk button:last-child i{background-position:100% 0}#hw button{font-size:12px;padding:7px 9px}
.pl{margin-top:8px}.pl .seg{grid-template-columns:repeat(9,1fr);gap:4px}.pl .seg button{padding:8px 0;font-size:17px;line-height:1.1}.pl>div:first-child{font-size:13px;margin-bottom:4px}.pl i{display:inline-block;width:19px;height:19px;line-height:19px;border-radius:50%;text-align:center;font-style:normal;font-weight:700;font-size:12px;color:#14161b;margin-right:7px}
#fq button{font-size:13px}#fg{flex:1 1 200px;padding:13px;font-size:16px;font-weight:700}#fa{margin:6px -14px -14px;padding:10px 14px 14px;position:sticky;bottom:-14px;background:#1a1d23;border-radius:0 0 14px 14px}
@media(max-width:820px){
 body{padding:8px}table,tbody{display:block}#t tr{display:block;border:1px solid #2b2d33;border-radius:10px;margin-bottom:10px;padding:10px;background:#1a1d23}#t tr.h{display:none}
 #t tr.b{background:#3a1614}tr.b td{background:none}td{display:block;border:0;padding:2px 0}td.n{font-size:17px;font-weight:700;overflow-wrap:anywhere}td[data-l]:before{content:attr(data-l) ": ";color:#8d9199}
 .acts{grid-template-columns:1fr 1fr;margin-top:8px;gap:6px}.acts button{padding:10px 6px;font-size:13px;white-space:normal}.acts .wide{grid-column:1/3}
 #q{flex:1 1 100%}}
</style></head><body>
<div id="bar"><input id="tok" type="password" placeholder="Admin password" autocomplete="current-password"><button id="go">Login</button>
<input id="q" class="hid" placeholder="Search nick / ID"><input id="mid" class="hid" placeholder="Ban by ID" style="width:130px">
<button id="mb" class="r hid">Ban</button><span id="info" class="m"></span></div>
<div id="note" class="hid"></div>
<div id="old" class="box hid"></div>
<div id="up" class="box hid"><h2>Обновления мода</h2>
 <div class="line"><button id="pick" class="g">Загрузить файл обновления</button><button id="lk">Ссылка на большой APK</button><input id="file" type="file" class="hid"></div>
 <div id="lkf" class="line hid" style="margin-top:8px"><input id="lkv" placeholder="Версия, например 29" style="width:170px"><input id="lku" placeholder="https://t.me/..." style="flex:1 1 200px"><button id="lks" class="g">Сохранить</button></div>
 <div id="ul"></div></div>
<div id="av" class="box hid"><h2>Самолёты в бою</h2>
 <div class="line"><button id="aa" class="v">✈ Самолёты всем</button><button id="ax">Отменить все запуски</button></div>
 <div class="m" style="margin-top:6px">Пока вы не запустили, в бою пусто. Выбираете, сколько самолётов, какой каждый (А-10, кукурузник или бочка с пилотом, с версии 1.27.0), куда он летит, какое у него полотно (огонь или флаг Украины) и что на нём написано: они прилетают издалека прямо в бой, который идёт у игрока, пролетают с полотном, а в конце А-10 разворачиваются, пикируют на его танк и дают очередь рядом с ним (кукурузник и бочка просто пролетают) и улетают. Взлётной полосы и стоящих самолётов с ПК 1.31.0 нет. Попал игрок в самолёт: тот уходит в штопор, проседает и тянет чёрный дым. Не в бою: полетят, когда зайдёт, запуск ждёт его час, потом сгорает. Видит и слышит всё это только этот игрок. Одному: кнопка в его карточке. Летает на ПК с версии 1.23.4 (надписи с 1.23.5), и на телефоне с 28.17, если его целый APK не старше 28.13. Если мод у игрока старый, вместе с запуском ему само уйдёт загруженное выше обновление.</div></div>
<div id="w"><table id="t"></table></div>
<div id="fl" class="hid"><div id="fb"><div class="line" style="justify-content:space-between;flex-wrap:nowrap"><h2 id="fn"></h2><button id="fx">Закрыть</button></div>
 <div id="fs" class="st"></div><div id="hm" class="seg"></div><div id="pb"><svg id="fm" viewBox="0 0 240 240"></svg>
 <h3>Сколько самолётов</h3><div id="fc" class="seg"></div>
 <h3>Громкость звука</h3><div id="fv" class="seg"></div>
 <h3>Куда летит каждый, какое полотно и что на нём написано. Вверх: к врагу, вниз: к игроку</h3><div id="fr"></div>
 <h3>Готовые надписи: в поле, где стоял курсор</h3><div id="fw" class="line"></div>
 <h3>Готовые наборы самолётов</h3><div id="fq" class="line"></div></div>
 <div id="hb" class="hid"><h3>Какой вертолёт</h3><div id="hk" class="seg"></div><h3>Табличка под вертолётом</h3><div class="pl" style="margin:0"><div id="ct5" class="seg ct"></div><input id="tx5" class="tx" maxlength="60"><canvas id="pv5" class="pv hid"></canvas><div id="nt5" class="nt hid"></div></div>
 <h3>Сколько кругов вокруг танка</h3><div id="hl" class="seg"></div>
 <h3>Громкость звука</h3><div id="hv" class="seg"></div>
 <h3>Готовые надписи</h3><div id="hw" class="line"></div></div>
 <div id="fa" class="line"><button id="fg" class="v">✈ Запустить</button><button id="fk">Отменить запуск</button></div></div></div>
<p class="m"><a href="#" id="imp" class="hid" style="color:#8d9199">Вставить список из старой админки</a></p>
<script>
"use strict";
var T=sessionStorage.getItem("adm")||"",D=[],U=[],S=null,NOW=0,OS={pc:"ПК",apk:"Телефон"},busy=false,tm=null;
function $(i){return document.getElementById(i)}
function el(t,x,c){var e=document.createElement(t);if(x!=null)e.textContent=x;if(c)e.className=c;return e}
function hid(i,h){$(i).classList.toggle("hid",!!h)}
function api(p,b,raw){return fetch(p,{method:b!==undefined?"POST":"GET",headers:{"Authorization":"Bearer "+T,"Content-Type":raw?"application/octet-stream":"application/json"},body:b===undefined?undefined:raw?b:JSON.stringify(b)})
 .then(function(r){if(r.status==401)throw new Error("Wrong password");if(r.status==429)throw new Error("Слишком много запросов, подождите минуту");return r.json().then(function(j){if(!r.ok||j.error)throw new Error(j.error||"ошибка "+r.status);return j})})}
function note(x,c){var n=$("note");n.textContent=x||"";n.className=x?(c||""):"hid"}
function err(e){note(e.message==="Failed to fetch"?"Сервер не отвечает, попробуйте ещё раз":e.message,"bad")}
function ts(x){return x?new Date(x*1000).toLocaleString():""}
function mb(n){return(n/1048576).toFixed(1)+" МБ"}
/* ---- вход и список ---- */
function load(){return api("/admin/api/users").then(function(j){D=j.users;U=j.updates||[];NOW=j.now||Math.floor(Date.now()/1000);sessionStorage.setItem("adm",T);["q","mid","mb","up","av","imp"].forEach(function(i){hid(i,false)});
 $("info").textContent=j.count+" users, "+j.banned+" banned";drawUpd();draw();flSay();return copy()}).catch(function(e){$("info").textContent=e.message})}
function sent(u,aid){return u.yes.indexOf(aid)>=0?true:u.no.indexOf(aid)>=0?false:u.everyone}
/* что происходит с обновлением u у игрока на устройстве d */
function how(u,d,on){
 if(d.code>=u.code)return["обновлён",u.kind==="file"&&d.code===u.code?"ok":"ok"];
 if(u.kind==="file"&&(d.base<u.lo||d.base>u.hi))return["нужен новый APK, малое не подойдёт",""];
 if(!on)return["не отправлено",""];if(!u.have)return["файла нет на сервере, загрузите ещё раз","bad"];if(d.st==="off")return["игрок выключил автообновление","bad"];
 if(u.kind==="link")return["видит кнопку «Новая версия»",""];
 if(d.stc===u.code||d.st==="bad"){if(d.st==="ready")return[u.os==="pc"?"скачано, ждёт закрытия игры":"скачано, включится при следующем запуске",""];if(d.st.indexOf("load")===0)return["скачивает "+(+d.st.split(":")[1]||0)+"%",""];
  if(d.st==="fail")return["не запустилось, вернулась прошлая версия","bad"];if(d.st==="bad")return["файл не прошёл проверку","bad"]}
 return["отправлено, ждёт игрока",""]}
/* игрок сейчас в бою? где и сколько идёт */
function fight(d){if(!d||!d.airb||NOW-d.last>45)return"";if(d.airb<0)return"загружается бой"+(d.airw?", "+d.airw:"");var t=Math.max(0,NOW-d.airb);return"идёт бой"+(d.airw?", "+d.airw:"")+", "+Math.floor(t/60)+":"+("0"+t%60).slice(-2)}
function live(d){return!!d&&(d.os==="pc"?d.code>=12304:d.code>=2817&&d.base>=2813)}
function writes(d){return live(d)&&(d.os!=="pc"||d.code>=12305)}
/* до самолёта нужен новый мод: старый ПК о запусках не знает, телефону до 28.17 их не отдаёт сервер, там самолёт прилетал бы позже и как будто сам */
function stale(d){return d.air==null&&!live(d)||d.os==="apk"&&d.code<2817}
/* мод подтвердил именно этот запуск. Без этого вчерашнее «принял» сходило бы за ответ на сегодняшний, хотя компьютер у игрока выключен */
function took(d,u){return!!u.fly&&d.airk===u.fid}
function far(d){return NOW-d.last>90} /* мод давно не на связи */
/* когда мод последний раз видел у игрока бой: если человек играет, а боёв мод не видит, значит, играет он не там, где стоит мод */
function seen(d){return d.airl?" Последний бой мод у него видел "+ts(d.airl)+(d.airn?", "+d.airn:"")+".":" С последнего запуска сервера мод не видел у него ни одного боя."}
function alt(d){return d.alt?" Сейчас он играет с аккаунта "+d.alt+", самолёты прилетят туда.":""}
/* запуск принят, но самолётов ещё нет: чего ждём */
function wait(d,u){var b=fight(d);
 if(far(d))return"Мод принял запуск, но сейчас "+shut(d)+", на связи был "+ts(d.last)+". Полетят, когда он зайдёт в бой."+left(u);
 if(b&&d.airb<0)return"Мод принял запуск, у него как раз загружается бой"+(d.airw?", "+d.airw:"")+". Полетят секунд через 10 после загрузки."+left(u);
 if(b)return"Мод принял запуск. У него "+b+", но в этом бою самолётов нет: "+(d.os==="apk"?"игра не открыла их на этой базе":"мод встал в игру уже после начала боя или пропускает один бой после вылета игры")+". Полетят в следующем."+left(u);
 return"Мод принял запуск. Сейчас он не в бою, полетят, как только зайдёт."+left(u)+seen(d)}
/* запуск отправлен, а мод его ещё не подтвердил */
function asks(d,u){return far(d)?"Запуск отправлен, но мод его ещё не получил: "+shut(d)+", на связи был "+ts(d.last)+". Полетят, когда он зайдёт в бой."+left(u):"Запуск отправлен, жду ответа мода…"+left(u)}
/* у игрока бывает и ПК, и телефон: важен тот, где он сейчас в бою, иначе последний */
/* флаг Украины вместо огня знает мод ПК с 1.26.0; телефон пока показывает обычное полотно */
function paints(d){return d.os==="pc"&&d.code>=12600}
/* новый звук и громкость понимает мод ПК с 1.24.0 и телефон с 28.18 */
function hears(d){return d.os==="pc"?d.code>=12400:d.code>=2818&&d.base>=2818}
function where(u){return(u.dev||[]).filter(live).sort(function(a,b){return(fight(b)?1:0)-(fight(a)?1:0)||b.last-a.last})[0]}
function soon(d){var m=/^w(\d+)$/.exec(d.air||"");return m?+m[1]:0} /* сколько секунд в небе ещё будут прошлые самолёты */
/* сколько минут запуск ещё ждёт боя */
function left(u){return u.till>NOW?" Ждёт ещё "+Math.ceil((u.till-NOW)/60)+" мин.":""}
/* что с самолётом у игрока на устройстве d */
var AIR={dir:"мод не нашёл папку игры",no:"игрок выключил самолёт у себя",notset:"ещё не встал: встанет сам, когда игру закроют хотя бы на 20 секунд",access:"не встал: нет прав на запись в папку игры",busy:"не встал: файл игры занят, мод попробует ещё",other:"не встал: файл базы в игре чужой (другой мод или новая версия игры)",nofile:"не встал: в игре нет файла базы",crash:"остановлен после вылетов игры",nolog:"мод ещё не видит журнал игры",old:"нужен целый APK, малого обновления мало",x32:"на таком телефоне самолёта нет",deaf:"игра у него не открывает самолёты уже второй бой подряд, нужна правка мода"};
function trouble(d){return d.os==="apk"&&d.air==="notset"?"файлы самолётов на телефоне ещё готовятся":AIR[d.air]}
function plane(d,u){var t=d.airt?" Пролетел "+ts(d.airt)+(d.airm?", "+d.airm:"")+".":"";
 if((d.air==null||d.air==="old")&&d.os==="apk"&&d.base<2813)return["✈ "+(u.fly?"запуск ждёт, но ":"")+"в его APK самолёта ещё нет: дайте ему целый новый APK"+(d.air==null?"":"."+t),u.fly?"bad":""];
 var num=/^\d+$/.test(d.air||"");if(stale(d)&&(u.fly||!num)){var p=U.filter(function(x){return x.kind==="file"&&x.os===d.os&&x.code>d.code})[0],fit=p&&p.have&&d.base>=p.lo&&d.base<=p.hi;
  if(!u.fly)return["✈ мод старый"+(fit?": с запуском ему уйдёт "+OS[p.os]+" "+p.ver:p&&p.have?": нужен целый новый APK":": загрузите наверху файл обновления, тогда его можно будет запустить")+(d.air==null?"":"."+t),""];
  return fit&&sent(p,u.aid)?["✈ запуск ждёт: "+(d.os==="apk"?"телефон скачает обновление в ангаре, а включится оно, когда игрок закроет игру и откроет снова. После этого полетят прямо в бою.":"мод обновится сам, когда игрок закроет игру, и самолёт прилетит в первом бою.")+left(u),"ok"]:["✈ запуск ждёт, но мод старый: "+(p&&p.have&&!fit?"нужен целый новый APK":"загрузите файл обновления и отправьте игроку"),"bad"]}
 if(AIR[d.air])return["✈ "+trouble(d)+"."+t,"bad"];if(took(d,u)&&live(d)&&!far(d)){if(d.air==="f")return["✈ летят прямо сейчас"+(d.airw?", "+d.airw:"")+"."+alt(d),"ok"];if(/^w/.test(d.air))return["✈ мод принял запуск, "+(soon(d)>6?"полетят через "+soon(d)+" с, когда улетят прошлые.":"сейчас полетят.")+alt(d),"ok"]}
 if(took(d,u))return["✈ "+(live(d)?wait(d,u)+alt(d):"Мод принял запуск: полетит в ближайшем бою."+left(u))+t,far(d)?"":"ok"];
 if(u.fly)return["✈ "+asks(d,u)+alt(d)+t,""];var b=live(d)?fight(d):"";
 if(!num)return["✈ "+(b?b+". ":"")+"Самолёт ждёт вашего запуска."+t,b||d.airt?"ok":""];
 /* до ПК 1.23.7 и телефона 28.16 мод выпускал самолёт сам, раз в пять боёв */
 return["✈ "+(b?b+". ":"")+"Мод старый: самолёт ещё летает сам, "+(d.air==="0"?"следующий раз в ближайшем бою":"боёв до него: "+d.air)+". Обновите мод, и он полетит только по вашему запуску."+t,"bad"]}
/* e-mail в настройках игры. u.mail: решение владельца (null: он ничего не решал), d.mail: что ответил мод */
var ML={w:["закрыт. Игра у него была открыта, поэтому наверняка после того, как он закроет её и откроет снова","ok"],a:["НЕ закрыт: у мода нет прав на запись в папку игры","bad"],b:["НЕ закрыт: файл игры занят, мод попробует ещё","bad"],x:["НЕ закрыт: в его версии игры страница настроек другая, нужна правка мода","bad"],n:["НЕ закрыт: мод не нашёл папку игры","bad"]};
function mailSay(d,u){if(d.os!=="pc")return u.mail?["✉ на телефоне e-mail пока не закрывается",""]:null;
 if(!u.mail)return u.mail===false&&/^[1w]$/.test(d.mail||"")?["✉ e-mail откроется, "+(far(d)?"когда мод выйдет на связь.":"жду ответа мода…"),""]:null;
 if(d.code<12309){var p=U.filter(function(x){return x.kind==="file"&&x.os==="pc"&&x.code>=12309})[0];return p&&p.have&&sent(p,u.aid)?["✉ e-mail закроется сам, когда поставится обновление: для этого игрок закроет игру.",""]:["✉ e-mail НЕ закрыт: мод старый, нужен ПК 1.23.9. "+(p&&p.have?"Отправьте ему обновление.":"Загрузите наверху файл обновления и отправьте ему."),"bad"]}
 if(d.mail==="1")return["✉ e-mail закрыт точками.","ok"];if(ML[d.mail])return["✉ e-mail "+ML[d.mail][0]+".",ML[d.mail][1]];
 return["✉ e-mail ещё виден: закроется, "+(far(d)?"когда мод выйдет на связь, сейчас "+shut(d)+".":"жду ответа мода…"),""]}
/* кнопка и окно статистики в ангаре: что говорит мод с ПК 1.31.0 */
function uiSay(d){if(d.os!=="pc"||!d.ui||d.ui==="ok")return null;var p=/^part-(.*)$/.exec(d.ui);
 if(p&&p[1]==="gone")return["📊 В игре мода нет: игра обновилась или вернула свои файлы. Пусть поставит мод заново.","bad"];
 if(p)return["📊 "+(/sidebar/.test(p[1])?"Кнопка статистики не открывает окно: файл окна не встал":/menu/.test(p[1])?"Кнопки статистики в игре нет: файл не встал":"Часть мода в игре не встала")+". Мод поставит сам, когда игра будет закрыта хотя бы минуту. ("+p[1]+")","bad"];
 return d.ui==="nodoc"?["📊 Мод не нашёл папку данных игры: окно статистики может не открываться.","bad"]:d.ui==="js"?["📊 Окно статистики сломалось: "+d.uim,"bad"]:d.ui==="new"?["📊 Окно статистики игра ещё не загружала.",""]:null}
function btn(x,c,f){var b=el("button",x,c);b.onclick=function(){b.disabled=true;note("");f().then(load).catch(function(e){b.disabled=false;err(e)})};return b}
/* личная ссылка игрока: он запускает самолёты сам и только себе (srv_pult.py) */
function pult(u,k){var l=location.origin+"/my#"+k,n=$("note"),i=el("input"),b=el("button","Скопировать","g"),r=el("div",null,"line");n.textContent="";n.className="";n.appendChild(el("div","Личная ссылка для "+(u.nick||u.aid)+". По ней он запускает самолёты только себе. Кто получит ссылку, тот и управляет его самолётами, поэтому отправьте её ему лично."));
 i.id="pk";i.readOnly=true;i.value=l;i.style.flex="1 1 200px";r.style.marginTop="8px";b.onclick=function(){var ok=function(){b.textContent="Скопировано ✓"},old=function(){i.select();if(document.execCommand("copy"))ok()};navigator.clipboard?navigator.clipboard.writeText(l).then(ok,old):old()};r.appendChild(i);r.appendChild(b);n.appendChild(r);n.scrollIntoView()}
function draw(){var q=$("q").value.toLowerCase(),t=$("t"),h=el("tr",null,"h");t.textContent="";
 ["Nick","ID","First seen","Last seen","Installs","Status","Версия мода",""].forEach(function(x){h.appendChild(el("th",x))});t.appendChild(h);
 D.filter(function(u){return!q||String(u.aid).indexOf(q)>=0||(u.nick||"").toLowerCase().indexOf(q)>=0}).forEach(function(u){
  var tr=el("tr",null,u.banned?"b":"");
  [["",u.nick||"—","n"],["ID",u.aid],["First seen",ts(u.first)],["Last seen",ts(u.last)],["Installs",u.installs],["Status",u.banned?"BLOCKED"+(u.reason?" ("+u.reason+")":""):"ok"]].forEach(function(x){var d=el("td",x[1],x[2]||"");if(x[0])d.setAttribute("data-l",x[0]);tr.appendChild(d)});
  var dv=el("td"),ac=el("td"),a=el("div",null,"acts"),dev=u.dev||[];
  if(!dev.length)dv.appendChild(el("div",u.installs?"старая, автообновления в ней ещё нет":"","st"));
  dev.forEach(function(d){dv.appendChild(el("div",OS[d.os]+" "+d.ver,"dev"));var w=plane(d,u);dv.appendChild(el("div",w[0],"st "+w[1]));w=mailSay(d,u);if(w)dv.appendChild(el("div",w[0],"st "+w[1]));w=uiSay(d);if(w)dv.appendChild(el("div",w[0],"st "+w[1]))});
  U.forEach(function(p){dev.filter(function(d){return d.os===p.os}).forEach(function(d){var on=sent(p,u.aid),s=how(p,d,on),nm=OS[p.os]+" "+p.ver;
   dv.appendChild(el("div",nm+": "+s[0],"st "+s[1]));if(d.code>=p.code)return;
   a.appendChild(btn(on?nm+": отправлено ✓":"Отправить "+nm,"wide "+(on?"g":""),function(){return api("/admin/api/upd/send",{id:p.id,aid:u.aid,yes:!on})}))})});
  var on=u.ads!==false,vo=!!u.verified;
  a.appendChild(u.banned?btn("Unban","g",function(){return api("/admin/api/unban",{aid:u.aid})}):btn("Ban","r",function(){var r=prompt("Reason (optional) for "+u.nick+" / "+u.aid,"");if(r===null)return Promise.resolve();return api("/admin/api/ban",{aid:u.aid,reason:r})}));
  if(!u.banned&&dev.length){if(u.fly)a.insertBefore(btn("✈ Отменить запуск","wide g",function(){return api("/admin/api/air",{aid:u.aid,yes:false})}),a.firstChild);var fb=el("button","✈ Самолёты и вертолёт","wide v");fb.onclick=function(){flOpen(u.aid)};a.insertBefore(fb,a.firstChild);
   if(!u.pult)a.appendChild(btn("Дать пульт","wide",function(){return api("/admin/api/pult",{aid:u.aid,yes:true}).then(function(j){pult(u,j.key)})}));
   else{var pl=el("button","Пульт: ссылка","g");pl.onclick=function(){pult(u,u.pult.key)};a.appendChild(pl);a.appendChild(btn("Забрать пульт","r",function(){return confirm("Забрать пульт у "+(u.nick||u.aid)+"? Его ссылка сразу перестанет работать.")?api("/admin/api/pult",{aid:u.aid,yes:false}):Promise.resolve()}))}}
  if(u.pult&&u.pult.last)dv.appendChild(el("div","✎ сам запускал: "+ts(u.pult.last)+(u.pult.said?", «"+u.pult.said+"»":""),"st"));
  a.appendChild(btn(on?"Реклама: вкл":"Реклама: выкл",on?"g":"",function(){return api("/admin/api/ads",{aid:u.aid,ads:!on})}));
  var pc=dev.some(function(d){return d.os==="pc"});var hid_=dev.some(function(d){return d.os==="pc"&&/^[1w]$/.test(d.mail||"")});if(pc)a.appendChild(btn(!u.mail?"E-mail: виден":hid_?"E-mail: скрыт ✓":"E-mail: ждёт мод",!u.mail?"":hid_?"g":"v",function(){return api("/admin/api/mail",{aid:u.aid,yes:!u.mail})}));
  a.appendChild(btn(vo?"Verified ✓":"Verified: нет",(vo?"v":"")+(pc?"":" wide"),function(){return api("/admin/api/verify",{aid:u.aid,verified:!vo})}));
  tr.appendChild(dv);ac.appendChild(a);tr.appendChild(ac);t.appendChild(tr)})}
/* ---- самолёты: сколько и куда ---- */
var WORDS = {
  SAME: { 'А': 'A', 'В': 'B', 'С': 'C', 'Е': 'E', 'Н': 'H', 'К': 'K', 'М': 'M', 'О': 'O', 'Р': 'P', 'Т': 'T', 'Х': 'X', 'І': 'I', '–': '-', '—': '-', '−': '-', '`': "'", '´': "'", '‘': "'", '’': "'", 'ʼ': "'", '“': '"', '”': '"', '„': '"', '…': '...', '•': '*', '·': '*', '×': 'X', '÷': ':', '[': '(', ']': ')', '{': '(', '}': ')', '❤': '♥', '💖': '♥', '💛': '♥', '🧡': '♥', '💙': '♥', '⭐': '★', '🌟': '★', '🛩': '✈', '🛫': '✈', '🌶': '🔥' },
  /** текст -> слова из букв, которые есть в атласе: всё заглавными, похожие русские и латинские одним рисунком, чего нет, пропускаем. Не больше nt букв. cut: что-то не влезло */
  clean: function (t, L) {
    var set = Array.from(L.set), out = [], w = [], n = 0, cut = false, put = function () { if (w.length) out.push(w); w = []; };
    Array.from(String(t == null ? '' : t).toUpperCase().normalize('NFC')).forEach(function (c) {
      if (/\s/.test(c)) return put(); var s = WORDS.SAME[c] || c; if (set.indexOf(Array.from(s)[0]) < 0) s = s.normalize('NFD').charAt(0);
      Array.from(s).forEach(function (q) { var i = set.indexOf(q); if (i < 0) return; if (n >= L.nt) { cut = true; return; } w.push(i); n++; });
    }); put(); return { words: out, n: n, cut: cut };
  },
  /** ширина строки из слов, в высотах заглавной, и место каждой буквы от её начала */
  line: function (ws, L, set) {
    var x = 0, at = [], p = -1; ws.forEach(function (w, i) { if (i) { x += L.space * 1.05; p = -1; } w.forEach(function (g) { if (p >= 0) x += L.kern[set[p] + set[g]] || 0; at.push([g, x + L.g[g][0] / 2]); x += L.g[g][0]; p = g; }); }); return { w: x, at: at };
  },
  /** буквы на полотне: [{g: какая, u: вдоль строки от середины полотна (м, вправо), z: по высоте (м), s: высота заглавной (м)}]. Одна, две или три строки: как крупнее */
  layout: function (t, L) {
    var c = WORDS.clean(t, L), set = Array.from(L.set), n = c.words.length, best = null, PAD = .196, LONG = 58.6, HIGH = 9.4, BIG = 6.6;
    var up = function (ws) { return Math.max.apply(null, [0].concat(ws.map(function (w) { return Math.max.apply(null, w.map(function (g) { return L.g[g][4] - PAD - 1.03; })); }))); }, dn = function (ws) { return Math.max.apply(null, [0].concat(ws.map(function (w) { return Math.max.apply(null, w.map(function (g) { return -L.g[g][3] - PAD - .03; })); }))); };
    if (!n) return { at: [], s: 0, lines: 0, n: 0, cut: c.cut };
    var tryIt = function (cuts) { // cuts: с какого слова начинается каждая строка
      var R = cuts.map(function (a, i) { var ws = c.words.slice(a, cuts[i + 1] === undefined ? n : cuts[i + 1]), l = WORDS.line(ws, L, set); l.up = up(ws); l.dn = dn(ws); return l; }), y = [0], h;
      for (var i = 1; i < R.length; i++) y.push(y[i - 1] - 1.27 - Math.max(0, R[i].up - .04) - Math.max(0, R[i - 1].dn - .04));
      h = R[0].up + 1.22 - y[y.length - 1] + R[R.length - 1].dn; var s = Math.min(BIG, HIGH / h, LONG / Math.max.apply(null, R.map(function (l) { return l.w; }))), k = s * (1 - .06 * (R.length - 1));
      if (!best || k > best.k) best = { k: k, s: s, R: R, y: y, mid: (R[0].up - R[R.length - 1].dn + y[y.length - 1]) / 2 };
    };
    tryIt([0]); for (var a = 1; a < n; a++) { tryIt([0, a]); for (var b = a + 1; b < n; b++) tryIt([0, a, b]); }
    var out = []; best.R.forEach(function (l, i) { l.at.forEach(function (q) { out.push({ g: q[0], u: (q[1] - l.w / 2) * best.s, z: (best.y[i] - best.mid) * best.s, s: best.s }); }); });
    return { at: out, s: best.s, lines: best.R.length, n: c.n, cut: c.cut };
  }
};
var INK = {
  MAX: 24, NAMES: ['Белый', 'Жёлтый', 'Голубой', 'Синий', 'Красный', 'Оранжевый', 'Зелёный', 'Фиолетовый', 'Розовый', 'Чёрный'], RGB: ['#f6f7f9', '#ffd800', '#35b4ff', '#1450d8', '#f02222', '#ff8412', '#28c840', '#8f3cf0', '#ff5cb4', '#26282c'],
  /** буквы штрихами, высота заглавной 10: [ширина, штрихи]. Штрих: 0 ломаная x,y,..; 2 дуга cx,cy,rx,ry,от,до градусов; 3 брюшко x,низ,верх,край; 4 точка x,y */
  G: {
    A: [8, [0, 0, 0, 4, 10, 8, 0], [0, 1.4, 3.4, 6.6, 3.4]], 'Б': [7, [0, 6.4, 10, 0, 10, 0, 0], [3, 0, 0, 5.6, 7]], B: [7, [0, 0, 0, 0, 10], [3, 0, 5.3, 10, 6.4], [3, 0, 0, 5.3, 7]], 'Г': [6.4, [0, 0, 0, 0, 10, 6.4, 10]], 'Ґ': [6.4, [0, 0, 0, 0, 10, 6.4, 10, 6.4, 12.4]],
    'Д': [9, [0, 0, -2, 0, 0, 9, 0, 9, -2], [0, 1.4, 0, 3, 10, 7.4, 10, 7.4, 0]], E: [6.4, [0, 6.4, 10, 0, 10, 0, 0, 6.4, 0], [0, 0, 5.2, 5.4, 5.2]], 'Ё': [6.4, [0, 6.4, 10, 0, 10, 0, 0, 6.4, 0], [0, 0, 5.2, 5.4, 5.2], [4, 1.6, 12.6], [4, 4.8, 12.6]], 'Є': [8, [2, 4.6, 5, 4.6, 5, 48, 312], [0, 0, 5.1, 5.2, 5.1]],
    'Ж': [10, [0, 0, 10, 10, 0], [0, 5, 0, 5, 10], [0, 0, 0, 10, 10]], 'З': [7, [2, 3.3, 7.6, 3.2, 2.4, 150, -90], [2, 3.4, 2.6, 3.6, 2.6, 90, -150]], 'И': [7.6, [0, 0, 10, 0, 0, 7.6, 10, 7.6, 0]], 'Й': [7.6, [0, 0, 10, 0, 0, 7.6, 10, 7.6, 0], [2, 3.8, 13.6, 2, 1.4, 200, 340]], I: [1, [0, .5, 0, .5, 10]], 'Ї': [3.4, [0, 1.7, 0, 1.7, 9.6], [4, 0, 12.6], [4, 3.4, 12.6]],
    K: [7, [0, 0, 0, 0, 10], [0, 7, 10, 0, 4.6], [0, 2.4, 6.4, 7, 0]], 'Л': [8, [0, 0, 0, 4, 10, 8, 0]], M: [9.4, [0, 0, 0, .8, 10, 4.7, 2.6, 8.6, 10, 9.4, 0]], H: [7.6, [0, 0, 0, 0, 10], [0, 0, 5.1, 7.6, 5.1], [0, 7.6, 10, 7.6, 0]], O: [9, [2, 4.5, 5, 4.5, 5, 90, 450]], 'П': [7.6, [0, 0, 0, 0, 10, 7.6, 10, 7.6, 0]], P: [6.8, [0, 0, 0, 0, 10], [3, 0, 4.4, 10, 6.8]],
    C: [8, [2, 4.6, 5, 4.6, 5, 46, 314]], T: [8, [0, 0, 10, 8, 10], [0, 4, 10, 4, 0]], 'У': [7.6, [0, 0, 10, 4, 3.8], [0, 7.6, 10, 2.6, 0]], 'Ф': [9.6, [0, 4.8, 0, 4.8, 10.4], [2, 4.8, 5.6, 4.8, 3.1, 90, 450]], X: [7.8, [0, 0, 10, 7.8, 0], [0, 0, 0, 7.8, 10]], 'Ц': [8.8, [0, 0, 10, 0, 0, 8.8, 0, 8.8, -2.2], [0, 7.2, 10, 7.2, 0]], 'Ч': [7, [0, 0, 10, 0, 5, 7, 5], [0, 7, 10, 7, 0]],
    'Ш': [10.4, [0, 0, 10, 0, 0, 10.4, 0, 10.4, 10], [0, 5.2, 10, 5.2, 0]], 'Щ': [11.8, [0, 0, 10, 0, 0, 11.8, 0, 11.8, -2.2], [0, 5.1, 10, 5.1, 0], [0, 10.2, 10, 10.2, 0]], 'Ъ': [8.8, [0, 0, 10, 2.2, 10, 2.2, 0], [3, 2.2, 0, 5.6, 8.8]], 'Ы': [9.6, [0, 0, 0, 0, 10], [3, 0, 0, 5.6, 6.4], [0, 9.6, 10, 9.6, 0]], 'Ь': [6.8, [0, 0, 0, 0, 10], [3, 0, 0, 5.6, 6.8]],
    'Э': [8, [2, 3.4, 5, 4.6, 5, 132, -132], [0, 2.8, 5.1, 8, 5.1]], 'Ю': [11.8, [0, 0, 0, 0, 10], [0, 0, 5.1, 3.4, 5.1], [2, 7.6, 5, 4.2, 5, 90, 450]], 'Я': [7, [0, 7, 0, 7, 10], [3, 7, 4.4, 10, .2], [0, 3.4, 4.4, 0, 0]],
    D: [8, [0, 0, 0, 0, 10], [3, 0, 0, 10, 8]], F: [6.4, [0, 0, 0, 0, 10, 6.4, 10], [0, 0, 5.2, 5.4, 5.2]], G: [9.2, [2, 4.6, 5, 4.6, 5, 46, 360], [0, 9.2, 5, 5.4, 5]], J: [6, [0, 6, 10, 6, 3], [2, 3, 3, 3, 3, 0, -165]], L: [6, [0, 0, 10, 0, 0, 6, 0]], N: [7.6, [0, 0, 0, 0, 10, 7.6, 0, 7.6, 10]], Q: [9.2, [2, 4.5, 5, 4.5, 5, 90, 450], [0, 5.4, 3, 9.2, -1]], R: [7, [0, 0, 0, 0, 10], [3, 0, 4.4, 10, 6.8], [0, 3.2, 4.4, 7, 0]],
    S: [7.2, [2, 3.6, 7.5, 3.4, 2.5, 35, 270], [2, 3.6, 2.5, 3.6, 2.5, 90, -145]], U: [7.6, [0, 0, 10, 0, 3.8], [2, 3.8, 3.8, 3.8, 3.8, 180, 360], [0, 7.6, 3.8, 7.6, 10]], V: [8, [0, 0, 10, 4, 0, 8, 10]], W: [11, [0, 0, 10, 2.8, 0, 5.5, 8, 8.2, 0, 11, 10]], Y: [7.6, [0, 0, 10, 3.8, 5], [0, 7.6, 10, 3.8, 5, 3.8, 0]], Z: [7, [0, 0, 10, 7, 10, 0, 0, 7, 0]],
    0: [7.4, [2, 3.7, 5, 3.7, 5, 90, 450]], 1: [3.4, [0, 0, 7.4, 3.2, 10, 3.2, 0]], 2: [7, [2, 3.4, 6.9, 3.4, 3.1, 165, -32], [0, 6.3, 5.3, 0, 0, 7, 0]], 3: [7, [2, 3.3, 7.6, 3.2, 2.4, 150, -90], [2, 3.4, 2.6, 3.6, 2.6, 90, -150]], 4: [7, [0, 5.2, 0, 5.2, 10, 0, 3.2, 7, 3.2]], 5: [6.8, [0, 6.3, 10, .8, 10, .5, 5.4], [2, 3.2, 3.2, 3.6, 3.2, 140, -145]], 6: [7.2, [2, 3.6, 3.2, 3.6, 3.2, 90, 450], [2, 7.2, 3.2, 7.2, 6.9, 95, 180]], 7: [7, [0, 0, 10, 7, 10, 2.4, 0]],
    8: [7.2, [2, 3.6, 7.6, 3, 2.4, 270, -90], [2, 3.6, 2.6, 3.6, 2.6, 90, 450]], 9: [7.2, [2, 3.6, 6.8, 3.6, 3.2, -90, 270], [2, 0, 6.8, 7.2, 6.9, 0, -85]], '!': [1.6, [0, .8, 10, .8, 3.4], [4, .8, .4]], '?': [6.2, [2, 3, 7.4, 3, 2.6, 170, -90], [0, 3, 4.8, 3, 3.2], [4, 3, .4]], '.': [1.2, [4, .6, .4]], ',': [1.6, [0, 1.2, .8, .2, -1.8]], '-': [4.4, [0, 0, 5, 4.4, 5]], '+': [6, [0, 0, 5, 6, 5], [0, 3, 8, 3, 2]], '=': [5, [0, 0, 6.6, 5, 6.6], [0, 0, 3.4, 5, 3.4]],
    ':': [1.2, [4, .6, 7], [4, .6, 1.4]], '/': [5, [0, 0, 0, 5, 10]], '(': [3, [2, 4, 5, 4, 6, 130, 230]], ')': [3, [2, -1, 5, 4, 6, 50, -50]], "'": [1.2, [0, .8, 10.4, .4, 7.8]], '"': [3.2, [0, .4, 10.4, .4, 7.8], [0, 2.8, 10.4, 2.8, 7.8]], '_': [6, [0, 0, 0, 6, 0]], '#': [7.4, [0, 1.6, 0, 3, 10], [0, 7.4, 6.8, 0, 6.8], [0, 0, 3.2, 7.4, 3.2], [0, 6.2, 10, 4.8, 0]],
    '@': [11, [2, 5.5, 4.6, 5.5, 5.6, -55, -360], [0, 11, 4.6, 8.4, 2.4, 7.9, 7.2], [2, 5.4, 4.6, 2.5, 2.7, 0, 360]], '♥': [10, [0, .5, 6, 5, 0, 9.5, 6], [2, 7.3, 6.9, 2.4, 2.9, -18, 180], [2, 2.7, 6.9, 2.4, 2.9, 0, 198]], '★': [10.4, [0, 2, 0, 5.2, 10, 8.4, 0, 0, 6.2, 10.4, 6.2, 2, 0]]
  },
  /** текст -> строки букв, которые самолёт умеет. n: сколько, cut: не влезло */
  clean: function (t) {
    var out = [], w = '', n = 0, cut = false, put = function () { if (w) out.push(w); w = ''; };
    Array.from(String(t == null ? '' : t).toUpperCase().normalize('NFC')).forEach(function (c) { if (/\s/.test(c)) return put(); var s = WORDS.SAME[c] || c; if (s === '*') s = '★'; if (!INK.G[Array.from(s)[0]]) s = s.normalize('NFD').charAt(0); Array.from(s).forEach(function (q) { if (!INK.G[q]) return; if (n >= INK.MAX) { cut = true; return; } w += q; n++; }); });
    put(); return { words: out, n: n, cut: cut };
  },
  /** штрих -> точки, в тех же единицах */
  points: function (s, x0, y0) {
    var o = [], i, a, b, n; if (s[0] === 0) for (i = 1; i < s.length; i += 2) o.push([s[i] + x0, s[i + 1] + y0]); else if (s[0] === 4) o = [[s[1] - .35 + x0, s[2] + y0], [s[1] + .35 + x0, s[2] + y0]];
    else if (s[0] === 2) { n = Math.max(6, Math.round(Math.abs(s[6] - s[5]) / 12)); for (i = 0; i <= n; i++) { a = (s[5] + (s[6] - s[5]) * i / n) * Math.PI / 180; o.push([s[1] + s[3] * Math.cos(a) + x0, s[2] + s[4] * Math.sin(a) + y0]); } }
    else { b = (s[3] - s[2]) / 2; var g = s[4] > s[1] ? 1 : -1, r = Math.min(b, Math.abs(s[4] - s[1])); o.push([s[1] + x0, s[3] + y0]); for (i = 0; i <= 12; i++) { a = Math.PI / 2 - Math.PI * i / 12; o.push([s[4] - g * r + g * r * Math.cos(a) + x0, s[2] + b + b * Math.sin(a) + y0]); } o.push([s[1] + x0, s[2] + y0]); }
    return o;
  },
  /** буквы по местам: одна строка или две, как крупнее. Ответ в единицах букв (высота 10), ноль в середине: let: [[штрихи точками]], w, h размеры */
  layout: function (t) {
    var c = INK.clean(t), GAP = 3.4, SP = 6.4, LN = 17, best = null, n = c.words.length; if (!n) return { let: [], w: 0, h: 0, n: 0, cut: c.cut };
    var wide = function (ws) { return ws.join(' ').split('').reduce(function (x, q) { return x + (q === ' ' ? SP - GAP : INK.G[q][0] + GAP); }, -GAP); };
    for (var a = 1; a <= n; a++) { var R = a < n ? [c.words.slice(0, a), c.words.slice(a)] : [c.words], w = Math.max.apply(null, R.map(wide)), k = Math.min(400 / w, R.length > 1 ? 3.7 : 5); if (R.length > 1) k *= .92; if (!best || k > best.k) best = { k: k, R: R, w: w }; }
    var out = [], H = (best.R.length - 1) * LN; best.R.forEach(function (ws, i) { var x = -wide(ws) / 2; ws.join(' ').split('').forEach(function (q) { if (q === ' ') { x += SP - GAP; return; } out.push(INK.G[q].slice(1).map(function (s) { return INK.points(s, x, H / 2 - i * LN - 5); })); x += INK.G[q][0] + GAP; }); });
    return { let: out, w: best.w, h: H + 10, n: c.n, cut: c.cut, k: Math.min(400 / best.w, best.R.length > 1 ? 3.7 : 5) };
  }
};
var LET={"set":"ABCDEFGHIJKLMNOPQRSTUVWXYZБГДЁЖЗИЙЛПУФЦЧШЩЪЫЬЭЮЯЇЄҐЎ0123456789.,!?-:;@_/\\+=%&()\"'#*№$€<>«»~|★♥⚡✈🔥","space":0.2674,"g":[[1.0823,-0.28477,1.22039,-0.19588,1.19588],[1.0425,-0.2181,1.26644,-0.19588,1.19588],[1.0396,-0.17365,1.29026,-0.2252,1.2181],[1.051,-0.2181,1.26644,-0.19588,1.19588],[0.9472,-0.2181,1.2252,-0.19588,1.19588],[0.9188,-0.2181,1.20458,-0.19588,1.19588],[1.0709,-0.17365,1.31088,-0.2252,1.2181],[1.0965,-0.2181,1.35922,-0.19588,1.19588],[0.522,-0.2181,0.7819,-0.19588,1.19588],[0.9927,-0.24032,1.24422,-0.2268,1.19588],[1.0126,-0.2181,1.3386,-0.19588,1.19588],[0.886,-0.2181,1.04994,-0.19588,1.19588],[1.216,-0.2181,1.47262,-0.19588,1.19588],[1.051,-0.2181,1.30767,-0.19588,1.19588],[1.0553,-0.17365,1.26964,-0.2252,1.2181],[1.0027,-0.2181,1.24582,-0.19588,1.19588],[1.0553,-0.17365,1.29026,-0.30767,1.2181],[1.0268,-0.19588,1.28866,-0.19588,1.19588],[0.9927,-0.2181,1.20458,-0.2252,1.2181],[0.9572,-0.12921,1.26254,-0.19588,1.19588],[1.0596,-0.17365,1.31088,-0.2268,1.19588],[1.0325,-0.08477,1.33792,-0.19588,1.19588],[1.216,-0.10699,1.51157,-0.19588,1.19588],[1.0496,-0.28477,1.37503,-0.19588,1.19588],[1.0084,-0.08477,1.33792,-0.19588,1.19588],[0.9842,-0.24032,1.24422,-0.19588,1.19588],[0.9557,-0.24032,1.20298,-0.19588,1.19588],[0.8519,-0.24032,1.13081,-0.19588,1.19588],[1.2018,-0.28477,1.40596,-0.40206,1.19588],[0.9472,-0.2181,1.2252,-0.20115,1.55143],[1.6697,-0.24032,1.95556,-0.19588,1.19588],[1.014,-0.19588,1.24742,-0.2252,1.2181],[1.1506,-0.2181,1.40046,-0.19588,1.19588],[1.1506,-0.2181,1.40046,-0.20435,1.50699],[1.152,-0.24032,1.39885,-0.19588,1.19588],[1.098,-0.24032,1.337,-0.19588,1.19588],[0.9927,-0.12921,1.33471,-0.19588,1.19588],[1.4066,-0.17365,1.62016,-0.27194,1.28477],[1.1591,-0.2181,1.35922,-0.40206,1.19588],[1.0553,-0.12921,1.31409,-0.19588,1.19588],[1.4393,-0.2181,1.68912,-0.19588,1.19588],[1.5019,-0.2181,1.68912,-0.40206,1.19588],[1.162,-0.10699,1.33631,-0.19588,1.19588],[1.4891,-0.2181,1.73036,-0.19588,1.19588],[1.0183,-0.2181,1.17365,-0.19588,1.19588],[1.0425,-0.2181,1.24582,-0.2252,1.2181],[1.5787,-0.24032,1.7803,-0.2252,1.2181],[1.0581,-0.24032,1.31638,-0.19588,1.19588],[0.522,-0.2181,0.95716,-0.20115,1.55143],[1.0212,-0.19588,1.26804,-0.2252,1.2181],[0.8676,-0.2181,1.20458,-0.20206,1.39588],[0.9927,-0.12921,1.33471,-0.20435,1.50699],[1.0197,-0.17365,1.2181,-0.2252,1.2181],[0.7879,-0.15143,1.04444,-0.19588,1.19588],[1.0012,-0.2181,1.24582,-0.20458,1.2181],[1.0084,-0.19588,1.24742,-0.2268,1.19588],[1.0724,-0.2181,1.24582,-0.19588,1.19588],[0.9813,-0.2181,1.20458,-0.2268,1.19588],[0.9842,-0.19588,1.19588,-0.2268,1.19588],[0.8889,-0.10699,1.20229,-0.19588,1.19588],[1.0098,-0.19588,1.19588,-0.2252,1.2181],[0.9714,-0.12921,1.24192,-0.20458,1.2181],[0.4409,-0.24032,0.57411,-0.20275,0.52921],[0.448,-0.28477,0.60183,-0.31615,0.52921],[0.4679,-0.2181,0.73036,-0.19588,1.19588],[0.9287,-0.10699,1.20229,-0.20458,1.2181],[0.667,-0.17365,0.84696,0.06231,0.77365],[0.458,-0.2181,0.68912,-0.1984,1.0181],[0.4622,-0.26254,0.71684,-0.3118,1.0181],[1.2174,-0.17365,1.4449,-0.42428,1.17365],[1.0297,-0.26254,1.12921,-0.35991,0.35143],[0.8306,-0.28477,1.15853,-0.33058,1.32921],[0.8007,-0.04032,0.8669,-0.33058,1.32921],[0.8405,-0.19588,1.04124,-0.15716,1.0181],[0.8021,-0.19588,1,-0.09141,0.92921],[1.2587,-0.15143,1.44651,-0.2252,1.2181],[1.1136,-0.19588,1.3299,-0.2252,1.2181],[0.6016,-0.19588,0.90722,-0.44559,1.30699],[0.6002,-0.30699,0.79611,-0.44559,1.30699],[0.7353,-0.08477,1.01833,0.37274,1.2181],[0.3726,-0.08477,0.66781,0.37274,1.2181],[0.9628,-0.17365,1.2181,-0.15945,1.12921],[0.6315,-0.10699,0.89301,0.29187,1.24032],[1.8133,-0.2181,2.01901,-0.19588,1.19588],[1.0155,-0.2181,1.2252,-0.35991,1.35143],[1.1691,-0.17365,1.40367,-0.2252,1.2181],[0.7652,-0.15143,1.02383,-0.2197,1.15143],[0.7652,-0.2181,0.97778,-0.2197,1.15143],[0.8988,-0.15143,1.13723,-0.13333,1.06254],[0.8988,-0.17365,1.13562,-0.13333,1.06254],[0.7808,-0.15143,0.98259,0.0433,0.79588],[0.4139,-0.28477,0.73585,-0.51523,1.48477],[1.18,-0.22588,1.35144,-0.29268,1.32588],[1.18,-0.22588,1.35144,-0.29268,1.32588],[1,-0.22588,1.16588,-0.29268,1.32588],[1.42,-0.22588,1.58856,-0.29268,1.32588],[1.04,-0.22588,1.20711,-0.29268,1.32588]],"kern":{"41":-0.041,"AC":-0.036,"AG":-0.036,"AJ":-0.021,"AO":-0.036,"AQ":-0.036,"AS":-0.024,"AT":-0.104,"AU":-0.038,"AV":-0.095,"AW":-0.055,"AY":-0.135,"A0":-0.021,"A1":-0.067,"A5":-0.014,"A8":-0.016,"A-":-0.027,"A\\":-0.115,"A\"":-0.091,"A'":-0.091,"A*":-0.09,"A«":-0.027,"BA":-0.02,"BV":-0.034,"BW":-0.013,"BX":-0.046,"BY":-0.046,"B/":-0.023,"B\\":-0.041,"B)":-0.024,"CA":-0.017,"CV":-0.034,"CX":-0.046,"CY":-0.037,"C/":-0.027,"C\\":-0.037,"C)":-0.024,"DA":-0.027,"DT":-0.016,"DV":-0.041,"DW":-0.014,"DX":-0.064,"DY":-0.064,"D/":-0.036,"D\\":-0.053,"D)":-0.04,"FA":-0.043,"F.":-0.023,"F,":-0.023,"F/":-0.065,"GA":-0.026,"GV":-0.038,"GX":-0.058,"GY":-0.047,"G/":-0.033,"G\\":-0.041,"G)":-0.03,"JA":-0.02,"J/":-0.037,"KC":-0.05,"KG":-0.05,"KJ":-0.018,"KO":-0.05,"KQ":-0.05,"KS":-0.034,"K1":-0.021,"K-":-0.05,"K«":-0.053,"LC":-0.014,"LG":-0.014,"LO":-0.014,"LQ":-0.014,"LT":-0.141,"LU":-0.017,"LV":-0.127,"LW":-0.044,"LY":-0.141,"L1":-0.107,"L-":-0.014,"L\\":-0.114,"L\"":-0.159,"L'":-0.159,"L*":-0.158,"L«":-0.037,"OA":-0.026,"OT":-0.014,"OV":-0.04,"OW":-0.014,"OX":-0.058,"OY":-0.061,"O/":-0.034,"O\\":-0.051,"O)":-0.036,"PA":-0.061,"PV":-0.04,"PX":-0.082,"PY":-0.038,"P.":-0.055,"P,":-0.055,"P/":-0.082,"P\\":-0.033,"P)":-0.034,"QA":-0.026,"QT":-0.014,"QV":-0.04,"QW":-0.014,"QX":-0.058,"QY":-0.061,"Q/":-0.034,"Q\\":-0.051,"Q)":-0.036,"RJ":-0.016,"RV":-0.037,"RW":-0.014,"RY":-0.051,"R\\":-0.046,"SA":-0.017,"ST":-0.013,"SV":-0.04,"SW":-0.014,"SX":-0.046,"SY":-0.057,"S\\":-0.048,"S)":-0.024,"TA":-0.104,"T4":-0.061,"T.":-0.082,"T,":-0.082,"T-":-0.071,"T/":-0.095,"T*":0.014,"T«":-0.034,"UA":-0.02,"U/":-0.037,"VA":-0.092,"VC":-0.034,"VG":-0.034,"VJ":-0.028,"VO":-0.034,"VQ":-0.034,"VS":-0.034,"V0":-0.023,"V1":-0.02,"V4":-0.053,"V5":-0.024,"V8":-0.024,"V.":-0.071,"V,":-0.071,"V-":-0.044,"V:":-0.021,"V;":-0.021,"V/":-0.105,"V«":-0.033,"WA":-0.036,"W.":-0.024,"W,":-0.024,"W-":-0.013,"W/":-0.04,"XC":-0.055,"XG":-0.055,"XJ":-0.02,"XO":-0.055,"XQ":-0.055,"XS":-0.04,"X0":-0.014,"X1":-0.023,"X-":-0.055,"X«":-0.058,"YA":-0.118,"YC":-0.037,"YG":-0.037,"YJ":-0.023,"YO":-0.037,"YQ":-0.037,"YS":-0.031,"Y0":-0.023,"Y1":-0.02,"Y4":-0.087,"Y5":-0.021,"Y8":-0.023,"Y.":-0.097,"Y,":-0.097,"Y-":-0.07,"Y:":-0.03,"Y;":-0.03,"Y/":-0.119,"Y«":-0.061,"Y»":-0.021,"Z-":-0.02,"Z«":-0.018,"ГЛ":-0.057,"УЛ":-0.064,"УЄ":-0.033,"ЭУ":-0.018,"ЭЎ":-0.018,"ЮУ":-0.018,"ЮЎ":-0.018,"ЎЛ":-0.064,"ЎЄ":-0.033,"0A":-0.016,"0V":-0.028,"0X":-0.014,"0Y":-0.041,"0/":-0.036,"0\\":-0.05,"0)":-0.034,"4T":-0.04,"4V":-0.051,"4Y":-0.054,"4\\":-0.065,"4)":-0.03,"4\"":-0.036,"4'":-0.036,"5V":-0.02,"5/":-0.017,"5\\":-0.023,"8V":-0.036,"8Y":-0.044,"8/":-0.023,"8\\":-0.055,"8)":-0.03,".T":-0.081,".U":-0.016,".V":-0.074,".W":-0.031,".Y":-0.097,".1":-0.091,".\"":-0.142,".'":-0.142,",T":-0.081,",U":-0.016,",V":-0.074,",W":-0.031,",Y":-0.097,",1":-0.091,",\"":-0.142,",'":-0.142,"-A":-0.023,"-T":-0.08,"-V":-0.048,"-W":-0.018,"-X":-0.051,"-Y":-0.075,"-Z":-0.014,"-1":-0.028,"-\"":-0.027,"-'":-0.027,":V":-0.024,":Y":-0.034,";V":-0.024,";Y":-0.034,"/A":-0.108,"/C":-0.036,"/G":-0.036,"/O":-0.036,"/Q":-0.036,"/S":-0.027,"/0":-0.037,"/1":-0.028,"/4":-0.088,"/5":-0.031,"/8":-0.038,"//":-0.348,"\\C":-0.05,"\\G":-0.05,"\\J":-0.026,"\\O":-0.05,"\\Q":-0.05,"\\S":-0.028,"\\T":-0.102,"\\U":-0.051,"\\V":-0.112,"\\W":-0.057,"\\Y":-0.125,"\\0":-0.05,"\\1":-0.1,"\\4":-0.017,"\\5":-0.027,"\\8":-0.038,"\\\\":-0.356,"\\\"":-0.087,"\\'":-0.087,"+1":-0.031,"(C":-0.027,"(G":-0.027,"(O":-0.027,"(Q":-0.027,"(0":-0.018,"(1":-0.027,"(4":-0.063,"(5":-0.016,"(8":-0.016,"((":-0.017,"))":-0.014,"\"A":-0.087,"\"4":-0.038,"\".":-0.114,"\",":-0.114,"\"-":-0.016,"\"/":-0.085,"'A":-0.087,"'4":-0.038,"'.":-0.114,"',":-0.114,"'-":-0.016,"'/":-0.085,"*A":-0.081,"*T":0.016,"«V":-0.02,"«Y":-0.026,"»A":-0.021,"»T":-0.055,"»V":-0.041,"»X":-0.054,"»Y":-0.074,"»\"":-0.02,"»'":-0.02},"d0":400.0,"mid":48,"nt":32,"side":0.13,"seg":3.6666666666666665,"nb":18,"bl":66.0,"bh":10.96};
var VOL=[0,25,50,75,100],FV=100,FA=0,FP="0",FT=["","","","","",""],FC=["0","0","0","0","0","0"],FF=0,FIRE=new Image(),WAY=["↑","↓","→","←","↗","↖","↘","↙","⟲"],SAY=["к врагу","от врага к нему","слева направо","справа налево","к врагу и вправо","к врагу и влево","от врага и вправо","от врага и влево","круг над картой"],VEC=[[0,-1],[0,1],[1,0],[-1,0],[.7,-.7],[-.7,-.7],[.7,.7],[-.7,.7]],COL=["#ffb52e","#4db5ff","#7ee081","#ff8fa8","#c9a0ff"],SETS=[["Один","0"],["Тройка клином","000"],["Крест","0213"],["Звезда","04325"],["Карусель","888"]],READY=["ТУТ МОЖЕТ БЫТЬ ВАША РЕКЛАМА","ПОДПИШИСЬ @DETR1XXXX","С НОВЫМ ГОДОМ! 🔥","УДАЧИ В БОЮ ★"];
try{var ft=JSON.parse(localStorage.getItem("adm_text")||"[]");FT=FT.map(function(x,i){return typeof ft[i]==="string"?ft[i].slice(0,60):""});var fo=localStorage.getItem("adm_cloth")||"";FC=FC.map(function(x,i){return fo.charAt(i)==="1"?"1":"0"})}catch(e){}
FIRE.onload=function(){flBanners()};FIRE.src="data:image/jpeg;base64,/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAwICQsJCAwLCgsODQwOEh4UEhEREiUbHBYeLCcuLisnKyoxN0Y7MTRCNCorPVM+QkhKTk9OLztWXFVMW0ZNTkv/2wBDAQ0ODhIQEiQUFCRLMisyS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0tLS0v/wgARCACSA3ADASIAAhEBAxEB/8QAGgAAAgMBAQAAAAAAAAAAAAAAAAMBAgQFBv/EABgBAQEBAQEAAAAAAAAAAAAAAAABAgME/9oADAMBAAIQAxAAAAHlnLOW+ocsOocsOocsXpnMk6RzZOicwOmcwOmcyTonNk6JzQ6RzQ6RzQ6Uc6ToGGq9A5wnROcL0TFRd5lZNuMy02mCLjoHPK6Bz5NxgDeYA3mAN5gDeYA3GENxhDcYbLsMdTdGINpiDaY4NpiDaYg2GSDYYw2GNi6DLom7Rnrc6jNCaihOlwrLaM0a5ajKWajKGoyyukyvmrClppMxZpMwaTNJojOEBOuUABLVTUExc2tRk26F1z1suzLhAGucAIAEhAABMBMSEF4WszUGXnO01tXWLXU2blUwhFpsoEswFipMAABIQEkAAEkPhuOy6RTWZgLgAS1ZCAAAAAACYAJgC0Qt6TZakwk1mBjU3z1VMTrlUBAAACb12565p2Z8dchenXzACA1+d5IYvWQkSGVtN3rauei41I1it5qkAIzQM5ern125+nBcMrrFS95VQxdyDLSpkmy1hWel3qJp1WJzvbzrLvOIsdOUMU2aoFwtSs1Ba1wu1YstNLzVSJuYmYAiSCQJiV059KufdMzbfGtZkgi6EQFQLkCQmazRElkBKRaoTNQsQLapAAI5dqTpNZi4CRIJgAk1TXPz9GhLHGSNablFoZrn1qtx+T2YaWp6/Hq06J83sxJ6K9TPVhaZNaNc5zPRvjay5sc/Lt5+i2TZTG8Fehg7eY0J1zS0apzvLHQz3FBUWDVxZabTNLY2uelKvsY3zqjlOYjpxm0XmqLtXWCAuGhOOtqPpOmaNKN8IixcwAAx2dZNMOnSyrZs9AmvThNLXJu/Pz6imRrKJvGuVJlixZRNOrSy1o+tzSHJZgksi8zKuGQVJmitqxMBYQSRJBJEjVWvnotqXinIYKba01r0I0eb0cenajpxItXl2qu9NaUtlemKtV0pOUm9+vHPNr6xTfn08u83Tfn1nmdNeuebRbSJRv5kVbjjtxeuXLnHUsfKWY6tXqXz6UtNau3M3NtN80maupHbkvavVlyo25emKRM6wyHbeXbnz1cedYrORvNl0vrDtnPbjcxbOsru/WVOvnzt8RSafQtJhuyvXlSszcsYvRz64KuOnFepmvl2xSxc01GnItKuX0512ZtOdUzvqWJTEVdXeE0vTfKBqkmLXFWZM1Wk0sNGffnSbaVc++U1tuLNwaOfXRBGFJxP2bW1JYm0CXZL7zmsynTknVR8LiZm3wN57ib1yic86zsWmIw07COvHHq1Jx257GM6ZBdM6bo2TzmBG7FrSNePZqOw682bSzprPQV05NoyTO1kD3UOPY0ZpjRk6TJzwWdeXAaE61ZHQTJzNd37cy2qlmWNGfcZlbTWLNU2arRtRbLMlzaUaou2UcemRtY7Y3OyP46zL2Y9rrlWlosXM5XZ98tFUbIz0uzUI0qx1zQyd8B1DPZtK6M6z6L2zbY91sq0ZjlXpz6dlXXdW6W35ccuboVaxPYpquTZh3ZzOV25u3Jbx6TaGYlKTK0HKqNCBKq00o53bzXKaPpdItl1biq7qSv05GcYYOnl1cbWs1bwRzsVZTTIsO/Kj1thqdOjlvCzSRnlsroamMckmrNd3fFnOiWkud6r3dIl5lza060pPQxbmS+5O8TtTo49E16CpnC0i7ZSCUiWIl062F5NtJnls2V1vJlcntldq6Nc87obNatWLZ5+mLFrOsy7NGnOeVHUxLnYNbeIvha7UzE5XKu7PtWZzW0zbMsrjCxjDOjYtrMnane1L6UzOa2leSrMBDbCZMfaz7qK64mk7U7ZzVj6i2Mt2MOHocrXoZLTHOlHLJrqhnKnbF3lYx6ZY0KMRvi64m1z9zK5zObOaVzOZj5XKy8DIZW86L2UMt5ZN44fN3Cdi2M1NEtqzdldxhu4zrOzQ64WjdVzwK3jrzGa5ayU2UEaLa2EYetlsxXbM657PWZ8u+N1EdGM552llmh1dE4LTtwEo2E3yn6ba3j0MpJe1ic89NEtBezFC9rl+bPWXdbDBsjHKvjNM1snCWdOuEuNEZ4nTTGaF16eXZnbOIs3t5Yz145JZvjnmd689aXe3RzJmNdsIvYVzYuOrnxw1qfy7zXTThm51GIm9unlSz0WcmbOmnFWXrr5sWbp58zfXjlFx0mciTrTyBN2rjjXYzYITdOAa6ZzITcc60303cebjuRxIuOuziDXbtwizrp50Z11NPBmzq34xL1Kc4a7ByIudtcY6dKmCJOlHPDo6OIJ6BfFnWOuvlxNdOOZM10zlh2b8Ques7hB3VccO6zz03PIA9nAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD//xAApEAACAgEEAQUBAQEBAAMAAAAAAQIRAxASFCExExUgIkEwMkAEI0Jg/9oACAEBAAEFAvb85wM5wM5wM5wM5wM5wM5wM5wM5wM5wM5wM5wM5wc5wc5wcxwcxwcxwcxwcxwcxwcxwcxwcxwcxwsxwsxwsxwsxwsxwsxwsxwsxwsxwsxwsxw8xw8xw8xw8xw8xw8pw8pw8pw8pw8pw8pw8pxMpxMpxMpxMpxMpxMpxMpxMpxMpxMpxMpxMpxcpxcpxcpxcpxcpxchxchxchxchxchxchxshxshxshxshxshxshxshxshxshxshxshxshx8hx8hx8hx8hx8hx8hx8hx5nHmceZx5noTPQmehM9CZ6Ez0JnoTPQmehM9CZ6Mz0ZnozPRmejM9GZbLZbLZbLZbLZbLG+1Ki2Wy2Wy2WXpZZbLLLLLHZ2WWWdkZUW9G9G2Wy2WWWWWWWWWWWWX8uzsb+Vv5Pp/DulIUx+bO6IDyUKdj7H81pSJfNP+nkUBuKNqK/4vwiP4N9f8ih1VD+PVf38/KPl/wAVokyUXX8fzT02NV8Ikptn4uirQlf9drKescUpDhtG71/NKGvhf9KIRsk6G/nX/C/hHzJ9l/P9hAk6NxL4QxuY8DHGvjGW032eXq9UrJ43tr5Lv40bR9FiLNluORRU3ctfzSJO/g40If8AKhdRelFaV1RRXyr5LSutPzWBY/4YkSmRdp9Fj0j5hFRMskop960zoSNovAol9vSFRHIaskWtaHGtEmNLRIb0UT9eTapTlI7ela/lEehyvRMq1qvH8Ufjjpfx/fHx8f8AAv5N7URibYmyLH9dIdSP/RFtV0Sx9Y4UpY3fpMSpHiJLqB+LSHZtoce2q1/+o13fUfMqKW0g9pdvwu2URfcoUit0T8EiTZei6LtbbNhKNfyx9JdD7KEPSMXIlicV6TGq+PR0eNGvmvPw8I8fwl2tPC3EvtEinujJj7JwcWlbrWTvROiVsUftldz1R4JdqKMsXJCohGjJFohGLPShJzxPG5eRDKs2laJFWen2kZYUeDyMb1Q+iL7l04+ZIr4wjueTHsHFi6Q/PnRJm0h9Iymzc2P7FD0arWzyIrtx+CVtDXdaUS/m0tH/AIoSEhGL/OlL4vXHHt/ZtVqvMe4qDNpLpeRYyPQk2SSiULMyaRWtEZD+FkpUoS3E4KScdoircsEaa0YiZFkkyPZKIsZtQ4mDrJljvWwkPRR78CHQ2oxeNST6F0PvSEFJzxtD0SshjZ6cj0zYh0SiSSqPRFJp44mxqXpo2KLe02ngfyQ+tauOwrWPUfm9KI0oPqUu1R0bKIdo8jk2elQ424YVThZmg46vs27k0kku6bcYOzaNFnTI9lE3tbpqEe8cXveRFxkTjtf6xLdDHFJNWSjKJfUutWRySZ9iTdoSRcRvtPpiTkvUUCX3GR8yRjLNooWQikInOmmP7KSnS6JEVuN1Dd6zfUMO5NJN6betKKPx641cZLoji3G2MDdbgtb0oqxROkTfUelLzX0RiiT84395dFWRibvtOVEMiY5UpJZozhslQk2VJRZATZ6libTjGTJwkirSPAmTl9vJEto3aOV6fmJdOVJSZGdk4nptvZsHiil0hSiOG4lj2j87duOlbiJNaN1ETH2R8s8FssxrpLtE3co7SCHSUhxtx61j5yj8wyUpf6ekYsnFl6ISsjGN+kbDGmiXifTjLqZBW3KhTI9vttWlu0scSu4v7Sj3NkcdkOokF99u4Sok/rEm+1ie7MYzNFOMMsUSkkWOBGNRkxeVFSSWwmyQvJXTjYoG0n5oj2TiRkkmP/K7XjTG1JVtW8u08bIYXdUORLtMeGypIl4RLtES0IcTabPts7xeNpO0O7t3upJ2Tj03S3PTbZ/k/wBLTbux0KPaOrdEYSNrRGy6dNp4Wo/5UfuSwWtm1SIeWul2RjtcYWf5H4kmQjoyX+r+pDybUxRSL0YoSZsZBtLZThj7kv8A4VBjdx3Ktwx96YZ/W7JL6sZG5M8DdjKrTwRuR6Y4yG6WO2ZBKzGqH9lR2KYqabHjskq0kd3KmdXSHA8CIKhdjj2+1Cylo/J6dvbRHxP/ADSqcJEcZKaGyxRsaoxyp7rUYpqTQ+nHG2OMj0pxj/sjGyN77GjEtpKbN/1lEhHrb1srRHQ9p9SQxn7Ebt44/Xx8F9h7cYsm4Yn3JuRjg0bOmo24bCWKizwbLPTZGNCsfhwGiK2q7JEUjNHaN2IujxFf5eiVElahHaeD9aRJSi4rq0iXZEfmfhK1aiT7EOK2zVTlBNLERVCEkPaSdOLtldRVNy7S76SZ0NLSUGnKDKYvqtu4j4Mb6cbPTbIYj00SJR7EJ2oyoSTJxEibIw2xNlihrZR+MiSVTpM9EUXpWlGNEluFF27afmJFEhxYvEl9Yx+/w8i+y29kuzbRCzZ3kjcfTpzh1Q+yKsoq9P3SBLtRVD6JruPQv9S8+SK2xpsdiJocJWkVR+pNm0lElG0UUUbYsaZFu5RtTtC8aUSSFHc1jocCiJsUpWNjl2+xqja729KFCSiR8z7SiUV1RR+bO6puJFdJduIoHp7pKBtoa6ooooXQo7hwp7TYRjtFHqjb20TXW2ijGmbdNpGFKUDabaNpjQ7GndFHooUOlEUSr02CVJoocbUFQ1ZVpxoiqW2xQaJq4zTvaQgk3FNzRRRCK1a02bj06FBlGxG0UeqMiNpQok0bSMKIxGjaOPX4hrqS7iumjaUJG0iumj82EUVo42S6Rss29RJQooojoo9OBtKKKF0dSPSd+mbUlGPW0cRkezJjoXlIrcONEI90ONy2El3RjQ0ShRRRRGBsZt6qiu9pJHgUSiu102japjgbXdDhZKPe02sjBmSJRRGLtR7o2jiKJtKJY7HGiJXU/NbltKFjJR622/LSooURxYtI+JYreyiXmihDRFfXba29rwPsjEo9xge4Yz3GB7jA9wge4wOfjOfjOdjOfjPcYHuMT3CB7hA52M52M52M9wge4xPcYnuMT3GJ7ij3FHuETnxR7jE50D3CJ7gj3BHuCPcUe4I9xR7gjnRPcEe4I9wRzonOic+J7gjno9wPcEc9HPRzkc6Jz0e4HPOec8557ge4HuB7ge4HuB7ge4HPOYhf+6jnnuB7ge4M55z2c9nPZz2c45xz2c45xzmc457OcznHOZzmc05rOczmHMOcznyOdI5rOazms5rOazmyOdI5sjmyObI5sjmyOdP/APX/AP/EACcRAAICAgICAwACAgMAAAAAAAABAhESURAhMUEDICITMFBhUnGh/9oACAEDAQE/AbRaLRaLRaLRaLRaLRaLRaLRcS4n5FGI1FFxLjouOi46LjouOi46LjouOi46PzouOi4aLhouGi4aLhouGi4aE4aIr42fjRcNGPx1bMIei4aMoaMoaMoaFg/X/o8F6MoaMoaMoaMoa5cWuF5Ml4iY5f0YviMX5GRG7Kf9MIKrkSlr+vzzF/n6wjkOEUqGq4UJMarhX5P0SjRVLiMVXZKFcKNjVGLKHS8EbXkk17JysoiJF9UVfjha+qokuuhLijrnr+h+F9XLFUim0OD9i8j6XQ2KKTsfxxZRNMn5Ez4+ySsnDFnxolGxxd9jl2LrspihRhaIwfsrFlEnx032OK8EoVzi2rIRaZN0uKb7MUl2NR9FCRkXfgcRxa4SKKH9ay7IEWyMOP4lfL4ayFFnxquJxyKUST6sz0VkzHsTdlfRx76FDZKFdleyndiXY4xXZ0/RGl0xvFFZHUSx17FGmeVZGKaHBkIUUiXRJKiCHFMdLsq/KJaGqMbFAkz41fRikKP29jVWyEa8nvllGCIxoUXZZnxAl/oocnY7a6FGhDVjl6HZaPJVFIaron2R8dldCiyF33x7GdDfHyMTckYuQ4qqKd0R66KiyKRJ8R8CHMUi74kLwPi78DV8UmWRlkNDSEVXGS8Hkihrixq+xSsb0LpcXXQh0zCjwhT+kpURYiVkVfkjHsl4JKz8xIlFaOrEXozR1wuHTLvh9oVPj5CMqPYkexIvsTJPoVvzwkkN8NnkroTHxHhS9cSkJsUq8mS4kz43x5KP9DJEEmLos8ld/RSSMjNWfyIyiZH8iP5IkpRZmN8XGhfIq7HJMzVC/wCxOhyTFJL2ZxHJP2Wtiktia2ZR2dbPzs62Np+xNL2ZLZau7Mo7G0/ZS2dbKWxNbJYv2fnZktnV+TOOzKOzJbHg/Z0vEhVsyjsuOzrY8X7PzsaX/L/Mf//EACURAAICAgMAAgICAwAAAAAAAAABAhETURASISIxMEEDIEBQcf/aAAgBAgEBPwGp7Knsqeyp7Knsqeyp7Knsqeyp7Knsqeyp7Knsqeyp7Knsqez57Pnsqeyp7Knsqeyp7Knsqeyp7Knsqeyp7Knsqeyp7KnsqWypbKlsqWz5bH3Pls+Wz5FyPkVIqR8j5HyPkVI+R8ub4ZWy6/BfHZfXD/G3oS/M/v8ArJ0KTfLklyzwT5bdid8XxfLFZGKXD/Gn/iVbtlpCkMj7L3hzbFN8RI/XEhOiMrJMUqVimiuLLOxKRdrhcpv7E+eyuiT8Eubbfgr/AHxZXF/j+hjGyX2ZeEIk6F4WTd8RfUctkPWdb+z6LGJ8NC9fgn4Sk78FK+HJJCnYm+JL20L0uj1lHv6L4bdlkplyIiZITYrZf65ssRJ0drHNDjw48teF2SZ+uaVeiXlim6O1jkqKHIiyRCjsJH7LH76UJ0Wy0KTHI7C9EMv0bRL6Ps/Q0RYlxEdIui/SxnqHKyLoS9JfY6PsTofpERJ3/WyMqFQ1R3QyLocvOFwzs0dvC/P7pkWd0Sdl8/8AC+O7I0NjfgyLSHOxSsbK4Qy+LLFI719FllinR2LLLO1llllllnclNM7Flll8WWWWdqLL4s7HYssssUqO45F8WOZ2LLLLOk9GOejHPRjnoxz0Y56Mc9GOejHPRjno6T0dJ6Mc9HSejHPRjno6T0Y56Mc9GOejHPRjnoxz0Y56Mc9GOejHPRjnoxz0Y56MctGKejHPRinoxy0dJaMc9GOWjFLQv45mOZimY5GOZimYpmKZjkYpmKZimYpGKZimY5f7j//EACkQAAEDAwQBBAMBAQEAAAAAAAABETEQIZEgMDJBMwJAUWESIlBxYIH/2gAIAQEABj8ChMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMkJkhMnWSEydZOsnWTrJ1k6ydZOsnWTrJ1k6ydZ3ZJJJJJJJJJUsq7M1nU+7P8ABsr7T9Vttd1tWdF9tz4LqQW/nu+v7/quNV/Z2Fv7l1/gt1sORqsTsX91Yb4FXcm/x7N993o/XsX2LbTLR+tHzR9hyb6b0ZL/AO7tvb3/AIDUd2JctYZaJaj1sXkVX0KtEvpbYtoej7D6H69pbSybFyNq/tPun+CVbXO5c+xx1P1VlH69gm+xIliNb/Nbb7IX/hOferonVyHQZSxO1YvVhELPpSkaL0Q+y66Laf1GUc+6M9ydX7UgtWK3Uf2abaNR6usaPkdBqWXTatkpGq2j8qXTXfS5B1VdPQ0qIulaWrYvSNDJV1pJZdVx/TqtS9iKPrvVq3o1XQdaONT7GWjIXTRaS+lNb6L0tWyF0HY4lvSWIp9qX9RYZaNraltHbl6RRtdo0PouXJ3L1YUvVqLqdSw6QOO4irAzW1pRdLl9P3W23ewlWba/8PreX5qjSmj5QsQQtWQnTcsXLK1YuXLaLbdhvUepFgZFPx+KfaVtGldi9b6L6GpY/YtX0p1W1YP113Ry1bVSjDyh+wyaYqqVZFPyc+9H0Ku5bRfWx96r0/JI7F+N24/pjS5Y/ZHQtpufWhtL90Ry3ZcsNpfQ1LVtSxFbVakF6NBYsPszs32HPWlE3LlraGrA3zSxfauNOt1H9g6n6qJS+l0q9HHrNLe0el9b6303922lBkjcjd/2l9CezfYvsXrGhj8aoq7b9ewcfXFE0X3Y020p7LxLk8S5PEuTxLk8S5PEuTxLk8S5PEuTxLk8a5PGuTxrk8S5PEuTxLk8S5PGuTxrk8a5PGuTxrk4Lk4Lk8a5PGuTguTxqeNcnBcnBTguTguTguTgpwU8anBTgpwU8anBTgpwU4Lk4qcFOCnBTgpwU4KcVOKnFTipxU4qcVOKnFTipxU4qQpxU4KW9KkKQpCkKQpCkKQpCkKQpCkKQpCkKQpCkKQpCkKQpCkKQp2dnZ2Qp2dnZ2dnZ2dnZ2d/9f8A/8QAKRAAAwACAgIBBAMAAwEBAAAAAAERITFBURBhkSBxgfGh4fAwsdHBYP/aAAgBAQABPyH/APJv/e973Oc5znvf/wD/AN73ve/e9znMYxjHCUIQxhCEIRjGMYgAAAABCEIQwhCEIxjGMYQgAAA9Xgh6g9QeoPQHoD0h6Q9IekPWHrD1h6w9a+T0r5PSvk9K+T0L5PQvk9S+T1L5PUvk9S+T1L5PUvk9j5PY+T2Pk9j5PY+T2Pk9j5PY+T2PkTXMPuZGBxRjXfpnsfyex/J7H8nsfyex/JXb+Su38jbi/wDort/JXb+T2Pkrt/JXb+Su38ldv5E12yq4pvsvZ/JXb+Su38ldv5L2fyPvLpmtfyXKffsc0sv5G3w2UbZ7H8nsfJXb+Su38ldv5Km38ldv5K7fyV2/krt/JXb+Su2V2yu2V2yvtlfbK+2V9sr7ZW5Z9zKTiLjkr7ZX2yvtlfbK+2YpSvtlfbK+2V9sTzlszFF2V9sr7ZX2yvtlRXmdjFyzBsZ1lldjSbK5E32yOTQMhGSwN7K+2V9sr7ZX2yvtlfbNsuPQq3sjht/Iq7FfbK+x7xRX2V9lfYhWLjsr7K+/qvlYmxs3iuEJlgYiGhszp/wFhjdd+hS5VR9vpukX38LWLH4TFd+BtnH0z/mqvIYBvp07/wCn/EkmnmT+fNclc68U09rxSlnh4FjHserx9exKP6Fq+t5fmLlnrzhTwrwxjRicePFEjrRQrBiForQeYwMY0W/pfr6k2tOCTej0EuBqceF9QgRrV0M2d842HH4TbRNJ/RUjylpHH0tRx+J9DZJNrD0esISkQx/U1EvYmacWt/8AOhR7EW19C0ZSGNpk/T65I39hLSZiUiDoTP0OunYl2/A2uZ9NlhWTE1L8GNTysgxtt1jsEIYDdfUlTH01LwxNKPwFma1jXlEq0pD9bPshHP0MKXOhesi56KL0TFJi0kcIMpkITyLytMQ1HPo48pUqCuTHr8KvBjhKWeBspU8iVrLjHGvpSvi19OCiGtDdt2xNpqM2xzgxec9fQhWuKbf8C0m5HQ1yfGaU3gk8ImqehJFGKkWyx78p2kYLOxjV0hUxLBcEj7HPJYGVGwlWVdPZJKZJ+BSecmDKyVdCab0JOh2XHjWYElmvCg560ZbH7wQk3sTEV6GcbwNaUaYmZJvz7WDbDA01uoaun9yaNnonlsl4X0x+KM6SpHWbMi3CnhaKU2yxCjyRCb0f0zDQ3fo39S39NJVfS5caHnieUYUZZVUiDfyD5hhGzWvuMraehMgDwuB4Wk/DFiolMIQSKPsRBRycZlqLxWgfK8ULcie8kZDbdFpHvH4SFmhqqMWn2Q3ccoyzETgbsX5G+D1DGzhSn8dkbXk0hRk9mQZZo3Sz4Q5jGrNYHLUGzw2JpJ1W/wADNqjShgUT9iw0RVfXfLJuFRkmdsWsoxw3XlE5rWP5JeV4xrkvN/YauUPXM8ceEJIguIwmF46PCeHj6VTyRfT/ACeGnt/wMkM2VvAnlKbtyNHoTIgjs7DTwx2JDTIJ6J6GHj2MasYr7hVrD7DWieixFJjyngzcEkqSQ2JC1sQPQ6mblVehKJbFqsUevL6H+EApGew1CbhGxqJ+X3ZbeFgxXhCyPm0Z+hjiL00hN7GlKnTZZjy/Gwy1n4GtUO0Id3coRcDZcCRPLFJtnLR+jWXjglCwY59xz35RKMaRixMDYaY1lltIRp/0MMNDVm4iJTYyiw2JbMSPVHUyCePMNUX2QtBSir8eCWRU8GDnXhZH9aVZJ0xCLZ+DEZb4Lz8S8U9S8sb8GVPYyuCIdcDkb84j7hsky/keiNjt1Q027GRNuD5vb7MvwzT/AIDxpTvAo+jz9hWsIOrAtlxK29CLCvx4WhCRGTSnHmjZKCnU4F7qLaTIb30JZFjGjo7jDng7YSM7G3A9qtpE8Nk6WNAK2RBMsVS4Xgzeh54HxtdEWDQs0PyEBNF8zT9iN9EMUMZf6yRWEY9WC7s/Qsc8NYg0ZuEJ28iSyR0UvIUhbOWZKqBzWGKBDNiNowUY14Ymkhsa85RKIywxDhnZmscDhbHaZ7yNK+hNNbXljYx+Dyoki7nBDOi2P2LPkIzVKkJQMp6FUxYXlCzPyEzal0MRohDN0YswDGtYK+xDOGRwmhBT34ifJznQhlgtwg8qYFENOoIMmdI/ENTBnqMV8CHUjWQ3+Q0DNhIYNKNCdgQuB9Uq7XgZ6Du2NNJMiVswEMye/wAhXJ0fsVeGeSTiUo3wz0l9FyyLL2LRLIX3Exgy0MlHmVtFNNyPlyXxtCdPNfBkX1sNe1/BqpiTVmux8KzepnDMMNDMhNoej1uWSm4JqomTkh0t+ILCNhGL/wCwkLVeIYsYlWC5G5hKjMrToaN29jxPMpCc8NjoEMZMIWz7eKspuxsqZFywI2xtmvAdMnhnIZFJPUtIqITLttjwqosMiXpyOkf2JnmOD+NgmTyG9ZtRdLSNEL7iFGtkEmvgf3IzTFYGAbWEPS4ITzkbrXBFPTaOQTouGB2ej4FAg6xnpxM+x9hR3NCZpg6J3S6uioiX85EYsnJR1GbYdiNaGI2LXsv0i6U598jB4HvI3UMTW8sbrJIxN77IeCg+YdjF7ZIeyF5UtkNEy6KyBuNDQEt/9xGTkxYaOxuC0tobYY9E+xoYWziJiSFeFaVv4IuAyyp9CRpvA3lG+RHDTKQxrR5GUre+BTSeIY92Dahpozm3CGzWjKyhXORRBtoK5nB0zi8EmxYZkpsIvbCJ4jUS0JipgpMdEnmUa46LSHD36GGwJCSG21oTHnJIb3x6JJrsxSPIwmllEE4JrkNtrnwJpD4mNeEYBK0U2RS4OJbE14h1HJk05yM5k0BqjCy9mg5EvuNmLGSFF6EGzhiZYtDHhQuQlvDHemrgS1TQ+YTlGUM2HydGGJklrZ3XIxOtC9jRQ2Wj6MwiGn3GYlCtKFoeB/eD0QxQxMOTA9e34UMCaTGWVJNzh5YAu5IILlpvCQ3s9qFRRL7GHLHpfEZMqI4o0WxiC69roSaeR1gYKl4h66EnTyJVIW0yBmQa/KX/AGKaUMqQx2Ml2QTsRL+Qtwlke8j6PQkphYOQjTI6Cb5HptFgll4/uchuS0itkRVCaz6GWnobjWCA7gIGG0XgLyGiE2tM6j83k4dC5oqFJSCg0wZW92NV+jbBZ2XJLW6y6JfkmJN4IqFakFbZYjIlghODlLiMWEviMpdCMxLI5ZJdkpZyKE4Db9iXAPmhHNkZYyHtVowE64HWDa0M2IOhf+UudmTQU0gwZOy6JVtirbY1yqb5EnD9gxKhLAYBQ6UeiwZzEyKJJzstvRYqrOxcFGa0r7MaFfceSPwK1NdrsTm3lfyKl8IWedM6hvu9CitGrTORr5FpMjsOtMyMWu6Q0E5GL1kVJqIMNUOpqNMigxCTtiT+wTvhvIlRsdPY5zNq+DlcDxTUGLezJnyMIJZMvEe42QmbnJolyQrbwJ2xqvSN0eju/AraEPgyDF+I0wNxu/shmd7DMn4Q1Zn7uR2k5DT7zaloSnX2YwWg3CyJ0aCP7mBKvycxePCRPY8QtfZoZteyF2NGciLEsBLl7Oe2MU9R3Adg98JN4OULTxBlpgqC0wbwCEFl6IhA2dDxmBaUs8DSawc5I2UxbgXds5bfaGiJFxkk/IVeZkmXXk6jMOUROARk+Xtjw0NPYRYfjKjUfBijMAx60avfsvse4RVbiE3fSE9mmUZ5Rv7fOivIaMg14FkicCjw2pC8hjO2aTBoU7JygmfcNS8HvuhWsy3tBapcjSTWMiVThBSOKRU8iKjRttBprD0U8GDIrcYE7yhCLW0FivMFp2mTdBcJqUhjNTFdTgeDqZJyMk8iKWBDTaFuosEK7P5huhTdjb0Hc+PIkPsPXVpDG19hRG9FBSJwG2mLAh2PS8/YbSUQn0jZIU5NgaYk07IiGtmg34h3AtHpZIRE0ZGbsFqfR7xdV0JGmZ9o8Cja0MS0M/8AgXxHsW7AT4nHNCsiLJeD2aHX2FUsS9HqPgXwwM8vAdojKQbaNlwJa9mWDj+LG3g0tCG76L6FgNGijsl4HmbCK4ax4rRKtlbNZNmDhMQbt48BlokbzwfCxoYGuB2fQ1l4u0NxpdENF8wWZmdDRLCrZsEIevDQjcGsEVWSe8NgY19jyzDNgiZ1TJEDtO5Fi6PQiLnmadeyK52JG4acRCVpR8A09DnBR2C6rxMMDW49fQj4YpdIcBCGsBdwZMgjOrAmI8lQmzkk0yfCjNjOJogbNVIZyMx8ceIuQSroYKmSQkcmH9AISaZvH4MvLJjZb+gq2wJIiZHoFJaNlsYt8KIaZaH2fgZ7Cz7CSoFskZZCgRb6CB/DHhga7F8qkCTb6BhyS0hM3qg8QuY1IMSotl4Qs0znLZ1SUQQGDB1MihJMmQy8DZKwUrRdXhEK8kUyvh49jJowCzrz4UYL8m3ipIOZjcL1JbQpZH4CEniDe3hTSINYEzhobiEoRRRCZBPKwZFlRirxIkPwVwwK3cjN/wDxeHfqR+teNNu/hfSynGJGvjH68N2/iH6R9FEISNfGP1I/Uj9CP1I/Xj9eG3fxBayvwP0Yb3Xb7o/SD9eP36P14/Tj9eP2KP3yP2iP3yK/+qP3CP2gla+ZGS/zI/YrxKf70fsENrv8iP3CG/fyIh/7I/YIhf8Asif7kT/ciZP5kJVr5kf4NH+DR/g0f4NH+DR/g0f4NFf3Idb+RH7wRovyi/7kV/civ7kfskX/AHI/dI/cI/cI/cIbvf8AEYf1H7hDd/1Cda+ZH+hFfqP8iG7f8BX6hI1/AW/oGz/qErX8A2/0F/oLv/0Ql6X8D/CH+kG/j+B/gR6/4Hp/gX4/gJWv+h/lD/SH+kP9If4Qn+h/pP8A9f8A/9oADAMBAAIAAwAAABD/APPO66uOL/8Azz28vzjdepzCffbTSccSTEMIAhusgDFN6B2sYQCOtAhkv/5v0nAxP/h/rm9dL9PHvO+9/s+vv6pfvnfvvvv/AObWnQ2X776AfT75TO5bBF/jlD7XPWaf2tl0qLtR4ilzjwZdqof/ALew799Fl/Qc3/7bXiymmqxfNJnEHIV8BDO1mpeBrw1L4dRFjhNQIaM7+mZRDyjbIrtamKe9hyKvxCDUKEBsGhLmxYALNGOb1Mc1Yu+Vz+C1Z8o824ng0pVLIl+ZvIpzWIU9F3majjV81QiCE5EUqm3yjqd7iyaqU2xctVcWXeRvqHlKMkbQ4k1t4kfqebAB4bK1Wyp1AXUGW8hXrjhC2pzk8FckEE8WiR0GMCsyBphj8lvLF857J7OgTuf2SRQOnnoR4C5ktmsUlCIxTgfdTsbphM0R9TwdHmwsCdOtT2YfsxAACMhMqdDPH0K5FDsHJwApHAXN+L6Hs4DVPIwV7Trx5bfS2S5//wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP8A/wD/AP/EACkRAQACAQMEAgICAgMAAAAAAAEAESExYeFBkaHREFEgsXGBMPBQwfH/2gAIAQMBAT8Q2JsTYmxNibH+9pseeJs+eJs+eJs+eJs+eJs+eJs+eJs+eJsvfibD34mw9+I1Bp78RQv/AHxOkvfibD34m878Ted+Jvu/E33fib7vxN934m+78Tfd+Jvu/EFdXfiI9XfibzvxN534m878Ted+JvO/E3nfibzvxE6rvxOgp/fEUtW78TJq78SjIP74lpdn++Ij1d+Juu/E3XfibrvxDlt/r+I1pXfibrvxN334m678Td9+PkC0+CNCIYJQWGZt+VXpH6IiQbYxFbiNbjK5cX/gqfQUDQRz/gINaTziI1FuUZy9fwfCWgyxXwbYRVTKhDTEbVeZhJDUdZTdQEtf0iH3OiYipgxcLNRYYWUTR5RgFYltZpSWucRIhkhV8EJaESoSmWYY6DRA6xpgFioqvkAZj+BFv4WCOv4UetDP6whBwGNRERKZTEQtJQxEIBHdPqBdsTlBqT+IjN/Ut1UEHog2KxF/NB81A1TQsNZphbGA1iK0wW8TAHbOlxHKfg+oS8sGhiU2TSiP2+KMcxqZiuehCnQnSh9Saz8WMv0lma6+p0/BULZYixzcoRZdxS14hHT4ZvSEF6kVtFxYRqXDQyujNTFsVKIhFgI7AjGku41WZQDRC6JRpkmpENbxAyuOWLlk/SKEWgzfgDiIrEsPpLRP6iMGgdYhwQTbrC2oqaS0Q1lBtGhqE8JbIJaFgWiIOZkxLioaCKusEdPgbZms/A3ZmWR0IiKUl5g4tn0iHEbrvE1Fw12KGiYFGsMls0QqQO7haGkFhQBY6wAVA1SnIzFgpNBHEG20LsQa4i+ksqPhKqEBpBkixgUlgVjYuUAERu3SWNkYH1LlwUt4nUQ1JpBZCAFLmCakFQm5c0ykwQ1SLjMdgsFUYmaEuIQZlUW6wXf1D6SgwVZqo7JkuF3TEGFMCULmA4lt3MC4i+AJaETYRtojuGVqULqDWNI1RAcVN5VRXQmmlJTKXcbMEdYYiFzBCliKIaBBekBpLGYFZwBgl1iklLSOCyVGmatxNpDUZUDQSxTqQQi+IrSA6R1EyawBQ0gH8/BGRTGnwNeYKwExEpU6NyrMJr9ywJZb6ssCX1SKspaCEZQhbMG9YYZzFGmNQyqJYJeEppA9fiFao/SPQ/DdOY2NSs5h1Mr9zUHw5rgBu4dSH2TKDmX+zzBSrmPv9zSXmGov97TND+/UUpf79RA3TzDVqefUOof36n/oPU3IRR+3qKdHmB6PPqBbR59R6X7epf1efUVN08+pqwfPqdJefU6Q8+ptPPqGQHn1Hpjz6nQHn1Nr59REVXz6i3T59QmE1/fqBLD59TQULP59Q+l59QcifPqbTz6h1B59TPo8+ok0+fUBLDz6ivafPqbHz6ma6+fUbth8+pQ0+fUA9Pn1Ft08+v8AmP/EACYRAAIBAwQDAAMBAQEAAAAAAAABESEx4RBRYZFB0fAgofEwUMH/2gAIAQIBAT8Q43WTjdZON1k43WTjdZOF1k43WTjdZON1k4XWTjdZON1k43WTjdZOB1k4nWTidZKtnWRtPDrIk3h1k4HWTgdZOB1k4HWTgdZOB1k4HWTgdZOB1k4HWTgdZFsOsnA6ycDrJwOsnC6ycLrJwusnC6yNbXWSDyuskbXWSNjrJM4TXWSrDa6yRuXWTkXWTkXWSNy6yOHn9ZEmV11kjcusnIuskbv1kjcus6pHbSiomdWNz/CGjZQ6itoSglf4SPmB5H/nYuIT8Sa2MJgTnRtDYmnbSDUCgSEy6aRkaaRwE5sQkbEm6sg7CeNBw35J0N0IcyyYvo9/xcipljb8FSpX/FLRKrF+CMNwQ7DUKCQkriCC1Jdxkk2zybjRTQeksgikIAzRUYmhVGpoNLDnYocoTRoSTIbYkeNKpStASydGjcEsTOS9yUqC2wMgmRwKiIuIJp20bJRIvxTVB4IRUZIqEFQJ4hqotSNC8jUbDRCElDncWjkW0GoTA1SKiYKWKSEUVZukyIucCStNyKRtHRk+GRqCBFhiiEmvI1iRtVjGW1E01KHuKkpFRwK3EUqj7ITFIzd2MmB26K4grkiJEswYtxNMcBlKERMTBCiuRKXpB5FJNalkhUEhbTSZZ0xtJUuTNXpEMDqNTSljfxLAJWpZJ4GPTA5Y0sIakTSgxs3DRUkNGNHmExORCw9pEXEMaEiwpLqCS48odWF8DqiQ67GOxUbZNIVxYUCNncggnciESVVTG6kkSE5JcMU6CDqERDb0Bm2lYbgU1Bt2EKYohy0TSdRqNbjCYhBFttC7tBWYINwJNVY9CZuNKIIiRTonDHXSJDW7icqkwW4bbUkQS0w5XE4GxQQ2ZFa4pwYkaK5ht1xkEkTLllLoM25Ju5OhIhEticHv1YkCQqZRUQcsjC0FGpWKuRPMkI0OTpoaa86IwQEsCYOZUNqBeI5CCkQTkaim4ITglMkhWNiiMY5XLPwDf/Hs5H69lHD2fKPZ8o9lDD2faPZ8oF8l7OR+vYvovZyP17KuHs+kexfBez6R7G7+PY2fx7En+PZJ/Hs+0C+iF8EP6L2P4I+0Hwj2fKPZ8I9iR/Hsbf49nwj2Uo/8aJL/AIPtAvghJ/gbQh4OI4CnY4jgOA4SdQ0PYOI4hbIkeBs8Cjt/2P/EACkQAQACAgEDAwUBAQEBAQAAAAEAESExQVFh8RBx8CCBkcHRobHhMGD/2gAIAQEAAT8Q8Dnic8bnjc8LnhU8KnjE8YniE8AngE8AniE8QnjE8InhE8InjE8YnjE8AngE8Anik8Unik8Mnhk8Mnjk8cnjk8Engk8Xnis8Xng88Hnh88Pnj88fnj88Png88Xni88Xni88Hnh88fnj88fnh88Pngc8Tnic8Tngc8DnhM8YnjE8InhE8InjE8YniE8QngE8AniE8QnjE8InhE8Injk8Ynik8Engk8Unik8cnhk8Mnhk8cnjk8cngk8Hni88Xni88Pnh88fnj88fng88Hng88ynmU8ynmU8ynmU8ynmU8ylZuM0rqIWC+SpqFUteRRnm082nm082nm0XP3J5dApdvgWJ5ZPLpVr8qeWTyyeWTyyDDZTpWLYLBWA9NzzSeWTyyeWQbX50AdiKLWCYpu9pmFVF7blIF90wy06yy8sUwlseA77os2q+6eWTyyeWRoVby2nlk8snlk8snlk8szyzPLM8szzzPPM88zzzPPMEUJ92UN/mY5IXoVP3PeeeZ55nmGeYZ5hgDtp3meYZ5hnmGeYYiAQuW3EyQBwbL/M8xPMTzE8xEsCmtqYm8neNXLONw9zfeFmVT3gzaUWauWP2Sy1Ne8sIodViWqqbIAVV7xLS35iH9J5CeQnkJ5CeQiHhDtmVBbPeGSD1gFLy7zyE7j8x0hB1yTuPzO4/M7j8zMC6DIp6zuPzO4/P1Kavgo9StAA3TpiAoCsK67EMGDaNRT3uEIsbaf7LCjRUquSXH6EgmzrLpAW3QUfQwVgcg1cq1o+l+taZ131e3oaq6JdlI9/SioqWcQwVuXYvMtadPpUAog6ev/wBrSyF1WoHvcwVi39Dqb29Yf/JDShgfUPrLeWLlZggqKl5PQVVbXSWgwg1foZ24cTROH0g1o8L+oU0zXFJdxTo6sEVHrX1DSNDXDFY0FujR67HPw4636BeoIzoEpiMaSNdt7elkqVi0MhywL2ECUtxz3idtjnvLepcEFNQGdrRcfopjLWb6/UrbKqxFKC+mdxR+Q94FsQADuw7BmuqNiyCi26PQ3MDFjDEqINkszC+hp9BA7ascFxbBRjmsv0OaAOmOYiAibH0UAph0/RRg2usC/wDSgmgxjtFG3Ec/SqHQszH1kNo4P/oXeI9/RI2RPh+IbozcvFegDbVQnZOGbR1WRdnF/UFodesW9hDVqxlJYeJoylBP8lFzT9FDFDa0QW7LtBSMNq4+lnIWsLxGxYnMtHYlchHdJXTv6HVi0uVLYk1iWBVW1jIFi8wAO43klVBQSjPU+haCHu0fSgWZKGOswSgDqv8AY21veVLB95XoEe0sD5s6O8tVxU1plh6Qo+huYiWG6WyhbLWgyK1EHbYNPMAmrHeLDjS1vMQChXjkirBTLuoKOz73qaBcroDgqC0DbERbNysT7wIVYTPHquQYm4ZJQylzu42QqFxxgWApHZB0mdvPBye5MOVLLNk+0AY+yzt9FNXEVEsbolHqibE9/S6FeI5e5FsyS7h8IAbefaYRoL4OJQlm6zZzMkTlXV7zHHriXmOy4WrvFdv/AIABbomYLMVovInPtLgX7w0HUvYyPpc7ZBqYYb3XMuLTxTTcZDQ7t3KKQogXK6RlswWwqAHslAAvHWIglRmIBUpkgQUOyXjDOsclpbg5SiLqWaOCrwzLkm0IQq5iS0TzUFYueEcTJGQS/a94JTPoDWUOL5iijYhgI1xLluiVlsNR7hlC7od43AgZb4OsA4AEyV/7OQjFBRBexmIUOZlwirAr0C85kWA4vmAVOOO8x2joSjpZq4alA9FxSxmV8S1Xx6vYbOnoqgFdo+lYxmWHLUqssEaZhFw7uUxGKekRbDHEF+5llimh0lrXmdceAlwFVNXxKCzkQtgysXiz6LaS8PEMm8i8N/mIrWAuoj09FVar7/SYmUP0XDcTbfMcypijfeZufRe4xFGgGHff12IPIxEvr1hkAcruHFK3V1cHpe4sjBTWP2IKZc7KykblQU1BXI3ohFMqiur7egIRDlDLL0S5qXpAVQ/kgjR7zTODNTWBcoeRlHeOLeTUz+xnlelxlGjuXrNBCaNDZiMtJw94ih25iGnVZlFalPSNYxhDfMWgQfzDB0OB394QJX+kNW3WB3S5QSM0DAswUiMT0MS7HH/IblV4/Z27Tnc7YC6MMfFFpCohBlYNnREvQJjvEpqEScVE1sVRKUSlB1YpKl1rLDhCGrhKKFDde6CEpIvG3eWByJ1a+0cyD9/oov0JmW9VvJef5CO+yHYC8MAoiUBkfvMiBTTGIYGkOIYjGTyekykO8g1KuwsvMOWQtYb9KMj0F8WyjbdBmmynSxKVh1itWpnhlGdPQAkK1S7IKXTV4+goN1guo79A7X6ZDMcysCilntGYr1x6GEgo2YYZAxq2waIlLKcxESpyS6PUDtBIOseis5XqAbRuYHKhKjwW7h4YiALauAi6b6RMZZHURvazlOSDqSXtX9lTeOcowgYU91RhEKXiWPkstqPLM2GIrWT1joA9pLIcJCqNDMdPebpmXtFe8KdS+NXi1Fd5szdQkJZBqkzHEJS2ulxi1liO1uBU2dpxOkTvCnZTELlIDPMUN7TgiQRrlMMsBFU6d1MAEjQDZFgtg/KIN5rcQmPxEplAqCDp5mJuXOVkdGukADVxQHssYghNsqljTEdZqC1uCRaUStkKspLQWxROGALWMuL/ADKMuXAcSxo1TxHBC0ZOssHDHaRvtFgaeRl+d/5hNuQvrLawAGJkXe+RBFyjrMw19ipQAKb31gus0triIvNxwKWjV8RLX7JTslQAyunJLdBro1D3drgYiNehaOKBaVuKzYRlY5tWTMwjKssRasrgQXCvQWm1egXEr1C2FQ49oco4NTaUFBka5jQuy711nKMAyGIlEYgG2Vq/RJpAM5JQ2E9QjGYsYENPqmxZjFQs94f/AEhNS3UV6Xio0E2RYzCzRqBsDtA/wQYgINVnEooKmodxzKlgsBvuL1A3EvVYS+hoXYyuUExSbJfQg0GKNA9HEKWKYbJuFB5CK7riOoKDUJzTYsijU0RVFssp7ZIl8IajShTkj03hlZA2uotZlZrZMlBNrYwdgWp5EIF0kpKbGNU2Rq9puKUFexLg0vtH6ZsSXSccnSdlsITgItacEJhBbM+0CUOo0wM4YszHQPEGvMhwDLmpWindr7Q5Y5gCxuWqP3lnkekLVFZwZQdSzUHOFx1CL2qW+0NTRvmWNX0wzAQqik1+/p5hIPzE4Yd4skejXMOIHRIg70QLgp5TcpArqQAL14xAAydXSXhY7uENPagxUEsepOEr0XBvXMF8y5tyypsjrZ5myByiyrPaCDWBK94JYF9oyqMPMFFUdyK8rFTGpsu3SYgrcldEcNhIrDUEYacO8FjnqKjpLhqrz60oRv8AUZC3WvTTTMVgrsB2bZQAt+WIyLNmY7OXezX+QgeyMpaE0NXLcMVOjlg6uBYEKqq7yMVwU2huV2nBDYxDnNoz9onFbmssaXUbwypinBuYbU0PWBaR94kbIknStwqcDYdZcNYv2i0zm+Js5ZpdQsmneFBgHMPce0IzFc3MUQgr3lznEdumqUwqhwS1GHcZtkxGDhgEHzfMrUfeIwO7mFTYOTtHFKfvBtGSXzFwBjKRMKl1UqJHglFDp55ggO6lrk94RPzADZgOIOYzmF4CvgSgh7NRAx5xLgac20EoMe11eI60pu7lhvFxxgxr6iLg8UUO0eSGQdiEdLpLYbVAGLHkZlsVNPMqhyhNpyYjAsWxEFLdgtlx0IpOqVbqVl9v9TUV1zAoC3XNQkLlMkNZjqJTH5DOe0K4k5S80WN27NQjgXwR0ttL9iXidUfHq1TN+sjkjWfeNirzlU0kE4CAhLoL1KYBOmUzKxGG1qvS1wnvT7QzszhzKh0DvG3pGmWVAHi5MzpvrHVsgNB1ihuUurzC4tRzKCpglG6UTQW+lxxBxzElpd6594sNtYJ1hoXM7jMQo2HKtxVoKRusariLQtKxBTk4HXvA1qdkAPqHLG8dXhK3HGpcC4ghFKXXebNEHqGYG4ltA4vhEUZuUFCWgpXSUe8eGE0ZiW5bMLRU1XMU7EFaMvdlqiaYGSUcRXIy5orcsZo8PK4l7pzEVdalVOS8MEUBcl4yXUaEqQZZtqKhp8QdHMW6C9kpUbziXuyp7RykKOmWjJoigfacYBqV1cC4+MM5BMnYyJVfebnpkFjHNgLXT7IYHOpyhlA2gcfeZQZGWYsnpZ/2bc7Kbiz2p9jiWlLMlkSsbKqn7IBJVswzLckQOWI8HBDVhUXa8RKuRmLvA3HHSy4DhE7EcBhFPtFuH3merYPaWDl3mt1iM6kB3Uwe9eWriAEFfeChYrpzE8QA4pTFK8jD3gvFIEpOL4hCusYy8QwF3UyFm9RJol3S7NJKBQAFHMqb5YGOQLzASAHecwoq6lq7uAAMtZZiJanMqiKdPxLessExot0XUVuAlY5mODqTDOLzUxcFady4BQppz2jg5DcOtLNSzqhko1Essd1lB2dIhio0ZWZNQrPUhQsQmmQ3cQgghfvBkSr55nSpSAcYiIrzXHQ0Ql9BjBp6opylwOFi2B7tZBAvdmJgaQHZVdc/eZg2QdpZqjkXUo29CXqURsHEx4GXkymrWC4BYqWYjURvxcz6ryXx2g1NcHsMuFeBbCx+QyEwjPX0iNdGyY10nULS+soV51KW1czP3nMAwWvEAPZA92She3Wako6mAUMoaZSsxKYOOUbdttYLisV4eTMyplYhmTqlSo0C3bEdbbZRZVRrEySb3RqMjS5eI9Ztw6ho8P8AZalRsWJe90JwQwYoDDNA8VVQgTOuSyEcLTWMkNQnEtWOkCgTNVDFWa5iHC/8QCo74lvFPadVK8QAty8M9o2srIhuohjfGLgjFL7oA0Vhbu4ciF8Z/MQsw6RTLYAk3xFAbLJULi76RRrA8WWI3zE3LiopyvSAYAqnntHJrXpaDZ1Rz1g9AibGDczf+Sx1gWaIsl+Qab95niLszCz7kulIcyGlA3ZB+6gaJameItEWAANNzAS7xMLY7tbhv9hrrLUFe05Urkx8+w0S2TqDqd46vjhNMcUCdsYZRarg7sYxh4xki0F1tOJRcq6soLVCx1oiMXo0LSVK+mWz3jpspuNxLcdZQoQmdMiSwS4uvEc1GG3qvmL0FNFwAQwy6s4DOtophX7VMXDBVcty4MAXbqJY0103higqrx2igeSm4m8YoCFOCcRsYjCsEp6RDu11kYyCZFPtG2iEAZUSw/yYq0EppqPavFB0I0ZtMj3pJuLOyKiHLCxHB/LBZLHMzpQcgsI58R7Mv9jy8xB7QoKdiGcK1GAaag0MPMHAuWusrkBxfECMQOhGOxYWOWFvkeJRQinZLBwvhhMJTyMQVhnEeQY4uqbg0SrBJBGz2SnDY8w1adQPkeblQsJjfuqLyztBqIVOv/UOtkOoyS1FhFxV5alNB+0yygvMam2aIWz4CbxQMBEi5Rrm5a0+KfshBMHBAGgashi7yroJyMBabWRlKR822ontBQCkgmuXKpVgMFYY7atzSIsXSNo6KyljrIG83UphVk6Hr7x7B6hmDNkV+8oFuBGDajLkzATWs6ViF2wvRNyHEL0Rx0hUhb/2NQIdmIlKetwHYErfMEaYaJau69paaLAri7phwOWjDKS+8NUy9plRt/5HNzRA1vQlsGC41T90/FZeJSmMOxMwbzniKG1NXqU2EpiDnt1QaZmE6xu8EDk+8Q10GnrDC41jBgmX1Vsw8kdisDVqukLgtO5SlhShCtFczcgDXWGF+4wpRX37iwFvZP8AJbSsu06QXDfYhLijUTEWQ/dFbAuE1BCzag7Iyqt6l6t1KcLSKBMXtG80quKLw2Xm45w6C7Gbq7NiZI0spN2u1ggNNxyoz2YlEOhNSr3GKykrFrir3UarJlREojrbMAuVdHBLxUBbUurpiu8B0INaHJ1lqitPeFRPVOZ/MjYPeHZLQbesqXfdBBodd53ZIig32htlQOpisrGaKE31injQwtzMd88GOkEJpl0C7ZuYABeiIscDOeYQkAdyxVBkMreGM3LuF+kt4KCKFcG/dxGxZAujJNdg3MwKr5mLqopDb27XyxqFu5FodCBJUffMWaujMsTUUPJHUQVEV5i25vTtL4qzIxBHT+H2iLNMwQLojAFKbhZGRa9UcqsvWURfZUt6RnEcoJWGXiNwWXNBonDEu3bs9o02agVayjEWoYqI6wlUW44mEtGCWGxTOIYiNYIgWYIQAyahQb4vpMdocLqa0X+ohYs1mE1vKlQAo0Q4MOcRdaNXuTHZYS1aylENuXtApDwi0lpn2gj3hKUCLwvUsKlR2QooF5GN4ujENQctdogukwDBUEdVRe1+bHcZWBhISU8EoIjpBrWLcTODqIyBgi0Z0RY26gdwI1FUI1KpdQSWgNPsxemDhOJQPGlIltintORVlcImz+I1zSlgCau46/gziIMEC41xEuKjIghR3Zw60q9Eal5yiXmElFXBqMKgLQaaiqtbTKRcyxzFBSnSJjp6ET/pFNHFRL2WoZTPC6lIA31gl1DLURMTgvE0jSa7yiNworupQtiHtqVbZUlUzHVwch/qLohc9mBobPSNXq4o1UWXkBVcLFLYEFkwhtF8DrLAo1uFgNv4JaEUyt3xUBIN6IJdnJWMpUBntKpjJqXZOP8AsBUhTRWIgcxMUcDmOK++oas53L6bO8avKcS0Y1KbOtxCyCNw79YzmitEaFtaEfUU9NYi6S3tLipBgSK4NegytJfJBgDG3cjoFF4gY51mVeoVvsthi8u2JEEslBtGnrEqAaU9ZQ8CJURB7o4tm4haIazFvS6luxuE23scxgUbZdU74jgC9EcwF6CNChHnMewKM3H2xwQQpxMsuWXg8xkbRIKecAaEYKwOWW0KHUC1ArVRc2DjiBdmdEYsUckKODUx4ymukYGdFw2KxhI3UKZIhaxNEUBbpLQzOGKmM68RNQUBQABrcqzslQFGDDQg9nWUQyJkSANFehyRTVwIKyjN0S8wsqntDMGSFYnVUsYL2YqRFcsN8usbEFjXefrMC8tVEggyAjJZN4YVBvVTAGR5IF19A8Q7lZHg1OoSgwFQ9pEKLLxN5C/cGodzBsCApERr3iI6GWIMsA4la/UWgllKrK+svMYRyMuCnnUEbGyLHMTBKgGZDPLJGGChmrWxRyvER24Nxa4owdo7pdSMlpfQE4mhC6iA4+HiDRC1BABo3GcKOs6/QhgF3ZtWQ6DZwxzmfUibkcNRAvs9oAAqJq+0DEGj9pRcomX6lCA24DUNF2MDLFJW6hinWYiui/tEtTATHFjVf9zZRXWW2VNehVZgWQBVTkmQL1OPR7fRQAZTMWJbfSBKKqzAQTNVKaGswFTnrDpTGoCI5lv7pACHFDG4FlNaiRrqXLw8buDFNcdIj1DUMC2W4ZG1gGMU3DkrGsS2GHtKYUdahaHUIw24p9A1oLe0uIAjq4+JdP4RoYNcSjhpMksQJdSwlag3AHBCbVxiF16qUqRtTtAZfeCfo2Sy0Ei2hZuj3m5cvHEalQeKhmNux7SuIHtqCIiOFKje7iOrntAUUeyXBkcIWLjZANNRRQJn3lL2LFKJiNC6wwbkGvaCtqXPTZERPtEMbNxo90TWNRbH/iLAI6mEWxWyWMQU0SA/lgJQHy6RQpokHr8WA0gkq23+2Y6w+2Z7/wA8A1+HBQAEld/A7QOlnw4mCsPw4i+/w4t/PPF4IAKh8Q/U+AfqfMP1ANfA7T4x+pX8j/Juz8Oketrt/CKN/I9ojSW2WAMJrwQPRfDpF9/K7SnXyO0+AfqfIP1PjX6i3xv8gapmlQiDXy1Hc+V2mGsfT/yirb+LNE5YGUc/+U+RfqeMQEx8rtFG3D8tSwHev/lKvjf5FLWyEWXfLiK7+N2gCgz5cRbfxu0VK+Z7SrQ9P/CC0H4dJ8/8JtfzPafH/CX+J/yKd/E7S1V8T2lvif8AJ8M/Ur0k+HEW/hnOh8NT5Z+p8U/U+KfqfBP1Pmn6lXxP8nyz9T5Z+p88/U3q93+IPQvv/E+KfqLConf+IWgR+Gp5v+IHoM3v+J5n+JuV7v8AEB1+T+Jpn9/4jtfl/iIW/k/iaVff+JtF+/8AE5v9v4gCS9+GoFQT3/idn8/4nb/P+JsG+/8AE85/Ep18ntFm2746RFSh8dIJQB8dJVr4faKbPy/iB6Mvjidn8v4nb+HtDUp8dopt+Xt/+v8A/9k=";try{Promise.all([document.fonts.load("40px rub","ABC"),document.fonts.load("40px rub","ЖЯ№")]).then(flBanners)}catch(e){}
try{if(/^[0-8]{1,5}$/.test(localStorage.getItem("adm_plan")||""))FP=localStorage.getItem("adm_plan");var fv=localStorage.getItem("adm_vol");if(fv&&VOL.indexOf(+fv)>=0)FV=+fv}catch(e){}
function who(aid){return D.filter(function(u){return u.aid===aid})[0]}
function flOpen(aid){FA=aid;var u=who(aid);$("fn").textContent="✈ "+(aid==="all"?"Запуск всем":(u.nick||u.aid));hid("fl",false);document.body.style.overflow="hidden";flDraw();flSay()}
function flClose(){hid("fl",true);document.body.style.overflow="";FA=0}
function flText(k,v){FT[k]=v.slice(0,60);try{localStorage.setItem("adm_text",JSON.stringify(FT))}catch(e){}flBanner(k)}
/* какой самолёт: "0" А-10, "1" кукурузник, "2" бочка */
var KIND=["А-10","Кукурузник","Бочка"],FK=["0","0","0","0","0"];try{var fz=localStorage.getItem("adm_kind")||"";FK=FK.map(function(x,i){return /[12]/.test(fz.charAt(i))?fz.charAt(i):"0"})}catch(e){}
function flKind(k,v){FK[k]=v;try{localStorage.setItem("adm_kind",FK.join(""))}catch(e){}var b=$("kd"+k);if(!b)return;b.textContent="";KIND.forEach(function(x,j){var q=el("button",null,String(j)===v?"on":""),i=el("i",null,"kp");i.style.backgroundPosition=j*50+"% 0";q.appendChild(i);q.appendChild(document.createTextNode(x));q.onclick=function(){flKind(k,String(j));flSay()};b.appendChild(q)})}
function flKinds(){return FK.slice(0,FP.length).join("")}
/* что за самолётом k: FM "0" полотно, "1" цветной дым, "2" надпись дымом; FX два цвета (INK), одинаковые: один */
var MODE=["Полотно","Дым","Надпись дымом"],FM=["0","0","0","0","0","0"],FX=["12","12","12","12","12"];try{var fj=localStorage.getItem("adm_smoke")||"";if(/^([012]\d\d){5}$/.test(fj))for(var fi=0;fi<5;fi++){FM[fi]=fj.charAt(fi*3);FX[fi]=fj.substr(fi*3+1,2)}}catch(e){}
function flSmokes(n){var s="";for(var i=0;i<n;i++)s+=FM[i]+FX[i];return s}
function flMode(k,m,x){var was=FM[k];FM[k]=m;FX[k]=x||FX[k];try{localStorage.setItem("adm_smoke",flSmokes(5))}catch(e){}var b=$("md"+k),c=$("cw"+k);if(!b)return;b.textContent="";MODE.forEach(function(q,j){var z=el("button",q,String(j)===m?"on":"");z.onclick=function(){flMode(k,String(j));flSay()};b.appendChild(z)});
 c.textContent="";hid("cw"+k,m==="0");hid("ct"+k,m!=="0");hid("tx"+k,m==="1");hid("sg"+k,m==="2");if(m!=="0")[0,1].forEach(function(w){var l=el("span",w?"Второй цвет"+(m==="2"?" (низ букв)":""):"Цвет"+(m==="2"?" (верх букв)":"")),d=el("div"),one=FX[k].charAt(0)===FX[k].charAt(1);if(w){var n=el("button","нет","no"+(one?" on":""));n.onclick=function(){flMode(k,m,FX[k].charAt(0)+FX[k].charAt(0));flSay()};d.appendChild(n)}
  INK.RGB.forEach(function(r,j){if(w&&String(j)===FX[k].charAt(0))return;var z=el("button","",(w&&one?"":FX[k].charAt(w)===String(j)?"on":""));z.style.background=r;z.title=INK.NAMES[j];z.setAttribute("aria-label",INK.NAMES[j]);z.onclick=function(){var a=FX[k].charAt(0),b=FX[k].charAt(1);flMode(k,m,w?a+j:j+(a===b||b===String(j)?String(j):b));flSay()};d.appendChild(z)});c.appendChild(l);c.appendChild(d)});
 var t=$("tx"+k);if(t&&m==="2")t.placeholder="Что написать в небе (до "+INK.MAX+" букв)";else if(t)t.placeholder=FC[k]==="1"?"Надпись (пусто: чистый флаг)":"Надпись (пусто: обычное полотно)";var h=$("sy"+k);if(h)h.textContent=m==="2"?"пишет в небе перед игроком":SAY[+FP.charAt(k)];if(was!==m&&$("fm"))$("fm").innerHTML=flMap();flBanner(k)}
/* дым и надпись в небе: те же штрихи, что пройдёт самолёт в игре (INK) */
function flInk(k){var c=$("pv"+k),n=$("nt"+k),m=FM[k],o=m==="2"?INK.layout(FT[k]):null,W=880,H=m==="1"?110:o.let.length&&o.h>12?300:210,x,a=INK.RGB[+FX[k].charAt(0)],b=INK.RGB[+FX[k].charAt(1)];c.className="pv";n.className="nt"+(m==="2"&&(o.cut||!o.let.length)?"":" hid");if(m==="2")n.textContent=o.cut?"Влезает "+INK.MAX+" букв без пробелов, дальше обрезано.":FT[k].trim()?"Таких знаков самолёт не умеет.":"Напишите текст, иначе самолёт пустит просто дым.";
 c.width=W;c.height=H;x=c.getContext("2d");var g=x.createLinearGradient(0,0,0,H);g.addColorStop(0,"#3f86d6");g.addColorStop(1,"#a9d2f3");x.fillStyle=g;x.fillRect(0,0,W,H);x.lineCap=x.lineJoin="round";
 if(!o||!o.let.length){var two=a!==b;[[a,two?-9:0],[b,9]].slice(0,two?2:1).forEach(function(q){for(var i=0;i<60;i++){x.globalAlpha=.55*(1-i/64);x.fillStyle=q[0];x.beginPath();x.arc(W-110-i*12.5,H/2+q[1]*(1+i/40)+Math.sin(i*1.7)*2,5+i*.24,0,7);x.fill()}});x.globalAlpha=1;var i=new Image();x.fillStyle="#20252d";x.beginPath();x.moveTo(W-40,H/2);x.lineTo(W-104,H/2-5);x.lineTo(W-104,H/2+5);x.fill();x.beginPath();x.moveTo(W-66,H/2);x.lineTo(W-92,H/2-26);x.lineTo(W-84,H/2);x.lineTo(W-92,H/2+26);x.fill();return}
 var s=Math.min((W-70)/o.w,(H-60)/(o.h+3)),rows=o.h>12?[8.5,-8.5]:[0];o.let.forEach(function(L){L.forEach(function(P){[[a,1],[b,0]].forEach(function(q){if(a===b&&!q[1])return;x.save();if(a!==b){x.beginPath();rows.forEach(function(r){var y0=H/2-r*s;q[1]?x.rect(0,y0-8.4*s,W,8.4*s):x.rect(0,y0,W,8.5*s)});x.clip()}[[2.1,.45],[1.5,1]].forEach(function(z){x.globalAlpha=z[1];x.lineWidth=z[0]*s;x.strokeStyle=q[0];x.beginPath();P.forEach(function(p,i){x[i?"lineTo":"moveTo"](W/2+p[0]*s,H/2-p[1]*s)});x.stroke()});x.restore()})})})}
/* полотно самолёта k: "0" огонь, "1" флаг Украины */
function flCloth(k,v){FC[k]=v;try{localStorage.setItem("adm_cloth",FC.join(""))}catch(e){}var b=$("ct"+k);if(b){b.textContent="";[["0","Огонь","linear-gradient(90deg,#c40d06,#ff8a10,#ffd23a)"],["1","Флаг Украины","linear-gradient(#0057b7 50%,#ffd700 50%)"]].forEach(function(x){var q=el("button",null,x[0]===v?"on":""),i=el("i",null,"sw");i.style.background=x[2];q.appendChild(i);q.appendChild(document.createTextNode(x[1]));q.onclick=function(){flCloth(k,x[0]);flSay()};b.appendChild(q)})}var t=$("tx"+k);if(t)t.placeholder=v==="1"?"Надпись (пусто: чистый флаг)":"Надпись (пусто: обычное полотно)";flBanner(k)}
function flVol(v){FV=v;try{localStorage.setItem("adm_vol",v)}catch(e){}var b=$("fv");b.textContent="";VOL.forEach(function(x){var q=el("button",x+" %",x===FV?"on":"");q.onclick=function(){flVol(x);flSay()};b.appendChild(q)});var h=$("hv");h.textContent="";VOL.forEach(function(x){var q=el("button",x+" %",x===FV?"on":"");q.onclick=function(){flVol(x);flSay()};h.appendChild(q)})}
function flSet(p){FP=p;try{localStorage.setItem("adm_plan",p)}catch(e){}flDraw()}
function flDraw(){var c=$("fc"),r=$("fr"),q=$("fq"),i;c.textContent=r.textContent=q.textContent="";
 for(i=1;i<=5;i++)(function(n){var b=el("button",n,FP.length===n?"on":"");b.onclick=function(){var p=FP.slice(0,n);while(p.length<n)p+=p.charAt(p.length-1);flSet(p)};c.appendChild(b)})(i);
 FP.split("").forEach(function(x,k){var d=el("div",null,"pl"),h=el("div"),n=el("i",k+1),g=el("div",null,"seg");n.style.background=COL[k];h.appendChild(n);var sy=el("span",SAY[+x]);sy.id="sy"+k;h.appendChild(sy);g.id="sg"+k;d.appendChild(h);
  WAY.forEach(function(w,j){var b=el("button",w,+x===j?"on":"");b.title=SAY[j];b.onclick=function(){flSet(FP.slice(0,k)+j+FP.slice(k+1))};g.appendChild(b)});d.appendChild(g);
  var kd=el("div",null,"seg kd");kd.id="kd"+k;d.appendChild(kd);var md=el("div",null,"seg md"),cw=el("div",null,"cw");md.id="md"+k;cw.id="cw"+k;d.appendChild(md);d.appendChild(cw);var ct=el("div",null,"seg ct"),t=el("input",null,"tx"),cv=el("canvas",null,"pv hid"),nt=el("div",null,"nt hid");t.maxLength=60;ct.id="ct"+k;t.value=FT[k];t.id="tx"+k;cv.id="pv"+k;nt.id="nt"+k;t.oninput=function(){flText(k,t.value)};t.onfocus=function(){FF=k};d.appendChild(ct);d.appendChild(t);d.appendChild(cv);d.appendChild(nt);r.appendChild(d);flKind(k,FK[k]);flCloth(k,FC[k]);flMode(k,FM[k])});flBanners();
 var w=$("fw");w.textContent="";if(FF>=FP.length)FF=0;READY.forEach(function(x){var b=el("button",x);b.onclick=function(){flText(FF,x);$("tx"+FF).value=x};w.appendChild(b)});
 if(FP.length>1){var all=el("button","Эту надпись на все","v");all.onclick=function(){var v=FT[FF];for(var i=0;i<FP.length;i++){flText(i,v);$("tx"+i).value=v}};w.appendChild(all);["1","0"].forEach(function(v){var b=el("button",v==="1"?"Всем флаг Украины":"Всем огонь",v==="1"?"v":"");b.onclick=function(){for(var i=0;i<FP.length;i++)flCloth(i,v);flSay()};w.appendChild(b)});MODE.forEach(function(x,j){var b=el("button","Всем: "+x.toLowerCase());b.onclick=function(){for(var i=0;i<FP.length;i++)flMode(i,String(j),j&&FM[FF]!=="0"?FX[FF]:null);flSay()};w.appendChild(b)});KIND.forEach(function(x,j){var b=el("button","Все: "+x);b.onclick=function(){for(var i=0;i<FP.length;i++)flKind(i,String(j));flSay()};w.appendChild(b)})}var no=el("button","Стереть","g");no.onclick=function(){for(var i=0;i<FP.length;i++){flText(i,"");$("tx"+i).value=""}};w.appendChild(no);
 SETS.forEach(function(x){var b=el("button",x[0],FP===x[1]?"v":"");b.onclick=function(){flSet(x[1])};q.appendChild(b)});
 flVol(FV);$("fm").innerHTML=flMap();flTab(HM)}
/* вертолёт в ангаре (heli.js): кружит вокруг танка с табличкой. Табличка: тот же рисунок, что у полотна, место номер 5 */
var HM=0,HL=3,LAPS=[1,3,5,10],HK="1";try{if(localStorage.getItem("adm_heli")==="0")HK="0";HM=localStorage.getItem("adm_tab")==="1"?1:0;var hl=+localStorage.getItem("adm_laps");if(LAPS.indexOf(hl)>=0)HL=hl}catch(e){}
function flTab(m){HM=m;try{localStorage.setItem("adm_tab",m);localStorage.setItem("adm_laps",HL);localStorage.setItem("adm_heli",HK)}catch(e){}var b=$("hm");b.textContent="";["✈ Самолёты в бою","🚁 Вертолёт в ангаре"].forEach(function(x,j){var q=el("button",x,j===m?"on":"");q.onclick=function(){flTab(j);flSay()};b.appendChild(q)});hid("pb",!!m);hid("hb",!m);$("fg").textContent=m?"🚁 Запустить вертолёт":"✈ Запустить: "+FP.length;
 var l=$("hl"),w=$("hw"),t=$("tx5"),z=$("hk");z.textContent="";[["1","Зелёный военный"],["0","Сине-жёлтый"]].forEach(function(x){var q=el("button",null,x[0]===HK?"on":"");q.appendChild(el("i"));q.appendChild(document.createTextNode(x[1]));q.onclick=function(){HK=x[0];flTab(HM);flSay()};z.appendChild(q)});l.textContent=w.textContent="";LAPS.forEach(function(x){var q=el("button",x,x===HL?"on":"");q.onclick=function(){HL=x;flTab(HM)};l.appendChild(q)});READY.forEach(function(x){var q=el("button",x);q.onclick=function(){flText(5,x);t.value=x};w.appendChild(q)});var no=el("button","Стереть","g");no.onclick=function(){flText(5,"");t.value=""};w.appendChild(no);
 if(document.activeElement!==t)t.value=FT[5];t.oninput=function(){flText(5,t.value)};flCloth(5,FC[5]);t.placeholder="Что написать на табличке"}
function flHeli(){return{yes:true,t:FT[5],v:FV,c:FC[5],n:HL,k:HK}}
/* его ПК: тот, что на связи и новее */
function heliDev(l){return(l||[]).filter(function(q){return q.os==="pc"}).sort(function(a,b){return b.last-a.last||(b.heli?1:0)-(a.heli?1:0)||b.helik-a.helik})[0]||(l||[])[0]}
/* что с вертолётом: d устройство, id ждущий запуск, now сколько времени на сервере */
var HST={dir:"мод не нашёл папку игры",notset:"вертолёт ещё не встал в ангар: встанет, когда игру закроют хотя бы на 20 секунд",other:"в этой версии игры ангар другой, нужна правка мода",nofile:"в игре нет этого ангара",crash:"вертолёт снят: игра дважды закрылась, не дойдя до ангара"};
function heliSay(d,id,now){if(!d||d.os!=="pc")return["Вертолёт пока есть только на ПК.","bad"];if(d.code<12900)return["Вертолёт умеет мод ПК с версии 1.29.0, сейчас стоит "+d.ver+".","bad"];if(HST[d.heli])return["Сейчас не полетит: "+HST[d.heli]+".","bad"];
 var off=now-d.last>90,did=(d.code<13000&&HK==="1"?" Зелёный вертолёт есть с ПК 1.30.0, у него пока "+d.ver+": полетит сине-жёлтый.":"")+(d.helit?" Прошлый раз летал: "+ts(d.helit)+".":"");if(d.heli==="f"&&!off)return[id&&id!==d.helik?"Вертолёт ещё летает, потом полетит следующий.":"Вертолёт сейчас кружит в ангаре.","ok"];
 if(id&&id===d.helik)return[d.heli==="scene"?"Запуск принят, но сейчас открыт другой ангар (взводный или праздничный), там вертолёта нет. Полетит в обычном.":"Запуск принят. Полетит, как только в игре откроется ангар.",off?"":"ok"];
 if(id)return[off?"Запуск ждёт: мод сейчас не на связи. Ждёт до часа.":"Запуск отправлен, жду ответа мода…",""];return[(off?"Мод сейчас не на связи. Запуск подождёт до часа, вертолёт полетит в ангаре.":"Нажмите, и вертолёт прилетит в ангар: сразу или после боя.")+did,off?"":"ok"]}
/* полотно с надписью, как оно будет в игре: та же раскладка (WORDS), тот же шрифт и огонь */
function flBanners(){for(var i=0;i<FP.length;i++)flBanner(i)}
function flBanner(k){var c=$("pv"+k),n=$("nt"+k);if(!c)return;if(FM[k]!=="0")return flInk(k);if(c.height!==146)c.width=0;var o=WORDS.layout(FT[k],LET),W=880,H=146,m=W/LET.bl,x;var ua=FC[k]==="1";c.className="pv"+(o.n||ua?"":" hid");n.className="nt"+(o.cut||(FT[k].trim()&&!o.n)?"":" hid");n.textContent=o.cut?"Влезает "+LET.nt+" букв без пробелов, дальше обрезано.":"Таких знаков в шрифте нет.";if(!o.n&&!ua)return;
 if(c.width!==W){c.width=W;c.height=H}x=c.getContext("2d");x.setTransform(1,0,0,1,0,0);x.clearRect(0,0,W,H);x.save();x.beginPath();x.moveTo(0,0);x.lineTo(W,0);x.lineTo(W-3.1*m,H/2);x.lineTo(W,H);x.lineTo(0,H);x.clip();if(ua)flag(x,W,H);else if(FIRE.complete&&FIRE.naturalWidth)x.drawImage(FIRE,0,0,W,H);else{x.fillStyle="#5a1206";x.fillRect(0,0,W,H)}x.lineJoin=x.lineCap="round";
 x.font="1000px rub";var cap=x.measureText("H").actualBoundingBoxAscent||700,set=Array.from(LET.set);
 o.at.forEach(function(a){var g=set[a.g],s=a.s*m,X=(2.2+LET.bl-4.6)/2*m+a.u*m-LET.g[a.g][0]/2*s,Y=H/2-a.z*m+s/2,ic="★♥⚡✈🔥".indexOf(g)>=0,T=function(f){if(ic){icon(x,g,s);f?x.stroke():x.fill()}else f?x.strokeText(g,0,0):x.fillText(g,0,0)},gr=function(q){var l=x.createLinearGradient(0,-s*1.02,0,s*.02);q.forEach(function(z){l.addColorStop(z[0],z[1])});return l};
  x.save();x.translate(X,Y);x.font=1000*s/cap+"px rub";x.lineWidth=.215*s;x.strokeStyle="#120103";T(1);x.lineWidth=.092*s;x.strokeStyle=gr([[0,"#ffb52e"],[.5,"#ff5a0a"],[1,"#c40d06"]]);T(1);x.lineWidth=.034*s;x.strokeStyle="#2a0402";T(1);x.fillStyle=gr([[0,"#ffffff"],[.42,"#fffbe0"],[.66,"#ffe45c"],[.86,"#ffb01e"],[1,"#ff8a10"]]);T(0);x.restore()});x.restore()}
/* флаг Украины, как на полотне в игре (air/txt.py, ukraine): шов посередине, полотнища, лёгкие складки */
function flag(x,W,H){var i,g;x.fillStyle="#0057b7";x.fillRect(0,0,W,H/2);x.fillStyle="#ffd700";x.fillRect(0,H/2,W,H/2);for(i=0;i<9;i++){g=x.createLinearGradient(i*W/9,0,(i+1)*W/9,0);g.addColorStop(0,"rgba(0,0,0,0)");g.addColorStop(.35,"rgba(255,255,255,.10)");g.addColorStop(.7,"rgba(0,0,0,.10)");g.addColorStop(1,"rgba(0,0,0,0)");x.fillStyle=g;x.fillRect(i*W/9,0,W/9+1,H)}x.fillStyle="rgba(0,0,0,.16)";for(i=1;i<6;i++)x.fillRect(i*W/6-1,0,1.5,H);x.fillRect(0,H/2-.8,W,1.6)}
/* значки свои, те же, что в игре (air/flags/letters.html) */
function icon(x,ch,c){ // своя картинка в квадрате высотой с заглавную: низ на строке, ширина 1
 x.beginPath();var p=(a)=>a.forEach(([u,v],i)=>x[i?'lineTo':'moveTo'](u*c,-v*c));
 if(ch==='★'){for(let i=0;i<10;i++){const a=i*Math.PI/5,r=i%2?.235:.56;x[i?'lineTo':'moveTo']((.55+Math.sin(a)*r)*c,-(.47+Math.cos(a)*r)*c)}}
 else if(ch==='♥'){x.moveTo(.55*c,-.0*c);x.bezierCurveTo(.05*c,-.40*c,-.02*c,-.62*c,.04*c,-.80*c);x.bezierCurveTo(.12*c,-1.04*c,.42*c,-1.06*c,.55*c,-.78*c);x.bezierCurveTo(.68*c,-1.06*c,.98*c,-1.04*c,1.06*c,-.80*c);x.bezierCurveTo(1.12*c,-.62*c,1.05*c,-.40*c,.55*c,0)}
 else if(ch==='⚡')p([[.62,1.06],[.06,.42],[.40,.42],[.22,-.06],[.86,.62],[.50,.62],[.78,1.06]]);
 else if(ch==='✈'){p([[1.32,.50],[1.22,.60],[.86,.61],[.50,1.06],[.36,1.06],[.52,.60],[.24,.58],[.10,.78],[0,.78],[.07,.50],[0,.22],[.10,.22],[.24,.42],[.52,.40],[.36,-.06],[.50,-.06],[.86,.39],[1.22,.40]])}
 else{x.moveTo(.46*c,.02*c);x.bezierCurveTo(.02*c,.0*c,-.06*c,-.42*c,.20*c,-.62*c);x.bezierCurveTo(.22*c,-.50*c,.26*c,-.46*c,.32*c,-.44*c);x.bezierCurveTo(.26*c,-.72*c,.40*c,-.98*c,.64*c,-1.10*c);x.bezierCurveTo(.58*c,-.86*c,.72*c,-.74*c,.82*c,-.60*c);x.bezierCurveTo(1.02*c,-.32*c,.92*c,.02*c,.46*c,.02*c)}
 x.closePath()}
/* карта сверху: внизу игрок, вверху враг; цвета и номера те же, что в списке. Одинаковые летят клином, как и в игре */
function flMap(){var h='<rect x="1" y="1" width="238" height="238" rx="14" fill="#20252d" stroke="#3a3d46"/>',i,had={},cnt={},far=FP.indexOf("8")<0?44:72;for(i=1;i<4;i++)h+='<path d="M'+i*60+' 2V238M2 '+i*60+'H238" stroke="#2b313b"/>';
 h+='<rect x="80" y="6" width="80" height="20" rx="10" fill="#b8201c"/><text x="120" y="20.5" font-size="12" font-weight="700" text-anchor="middle" fill="#fff">враг</text><rect x="80" y="214" width="80" height="20" rx="10" fill="#2fb35a"/><text x="120" y="228.5" font-size="12" font-weight="700" text-anchor="middle" fill="#fff">игрок</text>';
 FP.split("").forEach(function(x){cnt[x]=(cnt[x]||0)+1});
 FP.split("").forEach(function(x,k){var j=had[x]=had[x]===undefined?0:had[x]+1,c=COL[k],w=Math.ceil(j/2),s=(j%2?1:-1)*w,v,X,Y,a;
  if(+x===8){a=j*2*Math.PI/cnt[x];X=120+38*Math.cos(a);Y=120-38*Math.sin(a);h+='<circle cx="120" cy="120" r="38" fill="none" stroke="'+c+'" stroke-width="2" stroke-dasharray="5 5" opacity=".75"/>'+pic(X,Y,-Math.sin(a),-Math.cos(a),c,k+1);return}
  if(FM[k]==="2"){h+='<path d="M60 '+(58+k*9)+'H180" stroke="'+INK.RGB[+FX[k].charAt(0)]+'" stroke-width="7" stroke-linecap="round" stroke-dasharray="9 11"/>'+pic(190,58+k*9,1,0,c,k+1);return}
  v=VEC[+x];X=120-v[1]*s*27-v[0]*w*22;Y=120+v[0]*s*27-v[1]*w*22;h+='<path d="M'+(X-v[0]*82)+' '+(Y-v[1]*82)+'L'+(X+v[0]*82)+' '+(Y+v[1]*82)+'" stroke="'+c+'" stroke-width="2" stroke-dasharray="5 5" opacity=".6"/>'+pic(X+v[0]*(w?0:far),Y+v[1]*(w?0:far),v[0],v[1],c,k+1)});return h}
function pic(x,y,a,b,c,n){var d=Math.atan2(b,a)*180/Math.PI+90;return'<g transform="translate('+x.toFixed(1)+' '+y.toFixed(1)+')"><g transform="rotate('+d.toFixed(0)+')"><path d="M0-15C2.4-12 2.6-8 2.6-4L15 2v3.4L2.6 3 2 10l4.4 3v2.4L0 14l-6.4 1.4V13L-2 10-2.6 3-15 5.4V2L-2.6-4C-2.6-8-2.4-12 0-15z" fill="'+c+'" stroke="#14161b" stroke-width="1"/></g><circle r="6.5" fill="#14161b"/><text y="3.6" font-size="10" font-weight="700" text-anchor="middle" fill="'+c+'">'+n+'</text></g>'}
/* что будет, если нажать сейчас, и что уже происходит */
function flSay(){if(!FA)return;var x="",c="",u=FA==="all"?null:who(FA),d,b;
 if(HM){if(!u){x="Вертолёт полетит в ангаре у всех, у кого ПК 1.29.0 или новее. Запуск ждёт их час, потом сгорает.";hid("fk",!D.some(function(q){return q.hid}))}else{d=heliDev(u.dev);b=heliSay(d,u.hid,NOW);x=b[0]+(d&&d.os==="pc"&&d.code<12900?" Вместе с запуском ему уйдёт и загруженное обновление.":"");c=b[1];hid("fk",!u.hid)}$("fs").textContent=x;$("fs").className="st "+c;return}
 if(!u){var n=0,m=0;D.forEach(function(q){if(q.banned)return;var z=where(q);if(z){m++;if(fight(z))n++}});x="Мод с запуском прямо в бою стоит у игроков: "+m+", сейчас в бою: "+n+". Остальным прилетит, когда они зайдут в бой: запуск ждёт их час, потом сгорает.";hid("fk",!D.some(function(q){return q.fly}))}
 else{d=where(u);b=fight(d);hid("fk",!u.fly);
  if(!d){d=(u.dev||[])[0];x=plane(d,u)[0].slice(2)+(d.os==="pc"?" Здесь работает только один самолёт в следующем бою: сколько и куда, понимает мод ПК с версии 1.23.4.":"")}
  else if(AIR[d.air]){x=trouble(d);c="bad"}
  else if(took(d,u)&&d.air==="f"&&!far(d)){x="Летят прямо сейчас"+(d.airw?", "+d.airw:"")+".";c="ok"}else if(took(d,u)&&/^w/.test(d.air)&&!far(d)){x=soon(d)>6?"Мод принял запуск. Прошлые самолёты ещё в небе или едут по полосе, эти взлетят примерно через "+soon(d)+" с.":"Мод принял запуск, сейчас полетят.";c="ok"}else if(took(d,u)){x=wait(d,u);c=far(d)?"":"ok"}
  else if(u.fly)x=asks(d,u);
  else if(b){x="Сейчас "+b+". Нажмите, и через 5–15 секунд полетят.";c="ok"}
  else x=(far(d)?"Сейчас "+shut(d)+", на связи был "+ts(d.last)+". Полетят, когда он зайдёт в бой: запуск ждёт час.":"Сейчас он не в бою. Полетят, как только зайдёт: запуск ждёт час.")+seen(d);
  x+=alt(d);
  if(live(d)&&!writes(d)&&flWords())x+=" Надписи покажет мод с версии 1.23.5: вместе с запуском ему уйдёт и загруженное обновление.";
  if(live(d)&&!hears(d)&&FV<100)x+=" Громкость "+FV+" % поймёт мод "+(d.os==="pc"?"ПК с версии 1.24.0, у него пока "+d.ver+": вместе с запуском ему уйдёт и загруженное обновление.":"на телефоне с целого APK 28.18, пока звук будет в полную силу.");
  if(live(d)&&!paints(d)&&flFlag())x+=" Флаг Украины покажет мод ПК с версии 1.26.0, "+(d.os==="pc"?"у него пока "+d.ver+": вместе с запуском ему уйдёт и загруженное обновление.":"на телефоне пока полетит обычное полотно.");
  if(live(d)&&/[12]/.test(flKinds())&&!(d.os==="pc"&&d.code>=12700))x+=d.os==="pc"?" Выбирать самолёт умеет мод ПК с версии 1.27.0, у него пока "+d.ver+": вместе с запуском ему уйдёт и загруженное обновление.":" На телефоне пока всегда летит кукурузник.";
  if(live(d)&&/[12]/.test(FM.slice(0,FP.length).join(""))&&!(d.os==="pc"&&d.code>=12800))x+=d.os==="pc"?" Дым и надписи в небе умеет мод ПК с версии 1.28.0, у него пока "+d.ver+": вместе с запуском ему уйдёт и загруженное обновление.":" На телефоне пока вместо дыма полетит обычное полотно.";
  if(!u.fly&&d&&d.airt&&live(d))x+=" Прошлый запуск долетел: "+ts(d.airt)+(d.airm?", "+d.airm:"")+"."}
 $("fs").textContent=x;$("fs").className="st "+c}
function shut(d){return d.os==="apk"?"игра на телефоне у него закрыта":"мод у него не на связи (программа BlitzSession закрыта или нет интернета)"}
function flFlag(){return FC.slice(0,FP.length).indexOf("1")>=0}
function flWords(){return FT.slice(0,FP.length).some(function(t){return t.trim()})}
$("fx").onclick=flClose;$("fl").onclick=function(e){if(e.target===this)flClose()};
$("fg").onclick=function(){var g=this;if(HM){if(FA==="all"&&!confirm("Запустить вертолёт в ангаре всем игрокам?"))return;g.disabled=true;note("");var hb=flHeli();hb.aid=FA;api("/admin/api/heli",hb).then(function(j){if(FA==="all")note("Вертолёт запущен, игроков: "+j.n+".","ok");else if(j.upd)note("Запущено. Мод у него старый, поэтому ему ушло и обновление: поставится само, когда он закроет игру.","ok");return load()}).catch(function(e){$("fs").textContent=e.message;$("fs").className="st bad"}).then(function(){setTimeout(function(){g.disabled=false},2500)});return}
 if(FA==="all"&&!confirm("Запустить всем игрокам, самолётов: "+FP.length+"? Кто за час не зайдёт в бой, у того не полетят. У кого мод старый, тем уйдёт и загруженное обновление."))return;g.disabled=true;note("");
 api("/admin/api/air",{aid:FA,yes:true,p:FP,t:FT.slice(0,FP.length),v:FV,c:FC.slice(0,FP.length).join(""),k:flKinds(),m:flSmokes(FP.length)}).then(function(j){if(FA==="all")note("Запущено, игроков: "+j.n+"."+(j.upd?" Обновление ушло тем, у кого мод старый: "+j.upd+".":""),"ok");else if(j.upd)note("Запущено. Мод у него старый, поэтому ему ушло и обновление: поставится само, когда он закроет игру.","ok");return load()}).catch(function(e){$("fs").textContent=e.message;$("fs").className="st bad"}).then(function(){setTimeout(function(){g.disabled=false},2500)})}; /* двойное нажатие запустило бы вторую волну */
$("fk").onclick=function(){var g=this;g.disabled=true;api(HM?"/admin/api/heli":"/admin/api/air",{aid:FA,yes:false}).then(load).catch(function(e){$("fs").textContent=e.message;$("fs").className="st bad"}).then(function(){g.disabled=false})};
/* ---- обновления ---- */
function drawUpd(){var b=$("ul");b.textContent="";
 if(!U.length)b.appendChild(el("p","Файлов пока нет. Загрузите файл обновления, потом выберите, кому его отправить.","m"));
 U.forEach(function(p){var d=el("div",null,"upd"),n=0,ok=0,all=0;
  D.forEach(function(u){(u.dev||[]).filter(function(x){return x.os===p.os}).forEach(function(x){all++;if(x.code>=p.code)ok++;else if(sent(p,u.aid)&&!u.banned)n++})});
  d.appendChild(el("b",OS[p.os]+" "+p.ver+(p.kind==="link"?" (ссылка)":"")));d.appendChild(el("div",(p.kind==="link"?p.url:mb(p.size))+" · загружено "+ts(p.ts),"m"));if(p.note)d.appendChild(el("div",p.note));
  d.appendChild(el("div","Обновились: "+ok+" из "+all+", ждут: "+n+(p.everyone?". Отправляется всем, и новым игрокам тоже":"")+(p.have?"":". Файл пропал с сервера, загрузите его ещё раз"),"m"));
  var l=el("div",null,"line");
  if(p.everyone||p.yes.length)l.appendChild(btn("Остановить","r",function(){return api("/admin/api/upd/send",{id:p.id,aid:"all",yes:false})}));
  if(!p.everyone)l.appendChild(btn("Отправить всем","g",function(){return confirm("Отправить "+OS[p.os]+" "+p.ver+" всем игрокам?")?api("/admin/api/upd/send",{id:p.id,aid:"all",yes:true}):Promise.resolve()}));
  l.appendChild(btn("Удалить","",function(){return confirm("Удалить "+OS[p.os]+" "+p.ver+" с сервера?")?api("/admin/api/upd/drop",{id:p.id}):Promise.resolve()}));
  d.appendChild(l);b.appendChild(d)})}
var PART=1048576;
function send(f){ // файл уходит частями по мегабайту: связь на телефоне рвётся, и тогда повторяем только одну часть
 var t=Date.now().toString(36)+Math.random().toString(36).slice(2,8),off=0,bad=0;busy=true;$("pick").disabled=true;
 function step(){if(off>=f.size)return api("/admin/api/upd/done",{t:t});note("Загружаю "+f.name+": "+Math.floor(off*100/f.size)+"%");
  return f.slice(off,off+PART).arrayBuffer().then(function(b){return api("/admin/api/upd/part?t="+t+"&off="+off,b,true)}).then(function(j){bad=0;off=j.have},function(e){if(/password|большой/.test(e.message)||++bad>6)throw e;return new Promise(function(r){setTimeout(r,1500*bad)})}).then(step)}
 return step().then(function(j){return keep(j.os,f).then(function(){note(OS[j.os]+" "+j.ver+" загружена. Теперь выберите, кому отправить: кнопка у игрока или «Отправить всем».","ok")})}).catch(err).then(function(){busy=false;$("pick").disabled=false;return load()})}
$("pick").onclick=function(){$("file").value="";$("file").click()};
$("file").onchange=function(){var f=this.files[0];if(f)send(f)};
$("lk").onclick=function(){$("lkf").classList.toggle("hid")};
$("lks").onclick=function(){note("");api("/admin/api/upd/link",{os:"apk",ver:$("lkv").value,url:$("lku").value}).then(function(){hid("lkf",true);$("lkv").value=$("lku").value="";note("Ссылка сохранена. Теперь выберите, кому её показать.","ok");return load()}).catch(err)};
/* ---- копия настроек в этом браузере: бесплатный хостинг после перезапуска забывает свои файлы ---- */
function idb(m,f){return new Promise(function(ok){try{var q=indexedDB.open("adm",1);q.onupgradeneeded=function(){q.result.createObjectStore("f")};q.onerror=function(){ok(null)};q.onsuccess=function(){try{var t=q.result.transaction("f",m),r=f(t.objectStore("f"));t.oncomplete=function(){ok(r&&r.result)};t.onerror=t.onabort=function(){ok(null)}}catch(e){ok(null)}}}catch(e){ok(null)}})}
function keep(os,f){return idb("readwrite",function(s){return s.put(f,os)})}
function saved(){try{return JSON.parse(localStorage.getItem("adm_copy"))}catch(e){return null}}
function rich(s){return s?s.noads.length+s.verified.length+s.bans.length+s.updates.length+(s.pults||[]).length:0}
function copy(){return api("/admin/api/state").then(function(s){S=s;var o=saved();
 if(o&&o.born!==s.born&&rich(o)&&!o.skip){var b=$("old");b.textContent="";hid("old",false);b.appendChild(el("div","Сервер перезапускался и забыл настройки. В этом браузере есть копия: игроков "+new Set(o.users.map(function(u){return u.aid})).size+", Verified "+o.verified.length+", без рекламы "+o.noads.length+", обновлений "+o.updates.length+"."));
  var l=el("div",null,"line");l.style.marginTop="8px";l.appendChild(btn("Вернуть всё","g",function(){return back(o)}));l.appendChild(btn("Не нужно","",function(){localStorage.setItem("adm_copy",JSON.stringify(s));hid("old",true);return Promise.resolve()}));b.appendChild(l);return}
 hid("old",true);localStorage.setItem("adm_copy",JSON.stringify(s))}).catch(function(){})}
function back(o){var fs=o.updates.filter(function(u){return u.kind==="file"}),i=0;
 function next(){if(i>=fs.length)return Promise.resolve();var u=fs[i++];return idb("readonly",function(s){return s.get(u.os)}).then(function(f){if(!f)return;var t=Date.now().toString(36)+"r"+i,off=0;
  function step(){if(off>=f.size)return api("/admin/api/upd/done",{t:t});note("Возвращаю файл "+OS[u.os]+" "+u.ver+": "+Math.floor(off*100/f.size)+"%");return f.slice(off,off+PART).arrayBuffer().then(function(b){return api("/admin/api/upd/part?t="+t+"&off="+off,b,true)}).then(function(j){off=j.have;return step()})}
  return step().catch(function(){})}).then(next)}
 return next().then(function(){return api("/admin/api/restore",o)}).then(function(){hid("old",true);note("Настройки возвращены.","ok")})}
/* список из прежней админки: выделить всю страницу, скопировать и вставить сюда */
function parseOld(x){var o={users:[],noads:[],verified:[],bans:[]},re=/(\S+)\s+(\d{6,12})\s+(\d{1,2}[.\/]\d{1,2}[.\/]\d{4},?\s+\d{1,2}:\d{2}:\d{2}[^\S\n]*(?:[AP]M)?)\s+(\d{1,2}[.\/]\d{1,2}[.\/]\d{4},?\s+\d{1,2}:\d{2}:\d{2}[^\S\n]*(?:[AP]M)?)\s+(\d+)/g,m,L=[];
 function time(s){var a=/(\d+)([.\/])(\d+)[.\/](\d+),?\s+(\d+):(\d+):(\d+)\s*([AP]M)?/.exec(s);if(!a)return 0;var d=+a[1],mo=+a[3],h=+a[5];if(a[2]==="/"&&a[8]||mo>12){var z=d;d=mo;mo=z}if(a[8])h=h%12+(a[8]==="PM"?12:0);return Math.floor(new Date(+a[4],mo-1,d,h,+a[6],+a[7]).getTime()/1000)||0}
 while((m=re.exec(x)))L.push({i:m.index,e:re.lastIndex,n:/Verified:?\s$/.test(x.slice(Math.max(0,m.index-10),m.index))?"":m[1],a:+m[2],f:time(m[3]),l:time(m[4])}); // ника не было: перед номером стоит конец прошлой строки
 L.forEach(function(u,k){var s=x.slice(u.e,k+1<L.length?L[k+1].i:x.length);o.users.push({aid:u.a,iid:"old"+u.a,nick:u.n,first_seen:u.f,last_seen:u.l,hits:1});
  if(/Реклама: выкл/.test(s))o.noads.push(u.a);if(/Verified\s*✓/.test(s))o.verified.push(u.a);var b=/BLOCKED(?:\s*\(([^)]*)\))?/.exec(s);if(b)o.bans.push({kind:"aid",val:String(u.a),reason:b[1]||"",ts:u.l})});return o}
$("imp").onclick=function(e){e.preventDefault();var b=$("old");b.textContent="";hid("old",false);b.appendChild(el("div","Откройте старую админку, выделите всю страницу, скопируйте и вставьте сюда. Вернутся отметки Verified, выключенная реклама и баны."));
 var a=el("textarea"),l=el("div",null,"line");l.style.marginTop="8px";b.appendChild(a);l.appendChild(btn("Вернуть","g",function(){var o=parseOld(a.value);if(!o.users.length)return Promise.reject(new Error("Не нашёл в тексте игроков. Скопируйте страницу целиком."));
  return api("/admin/api/restore",o).then(function(){hid("old",true);note("Готово: игроков "+o.users.length+", Verified "+o.verified.length+", без рекламы "+o.noads.length+", банов "+o.bans.length+".","ok")})}));l.appendChild(btn("Закрыть","",function(){hid("old",true);return Promise.resolve()}));b.appendChild(l);b.scrollIntoView();a.focus()};
/* ---- кнопки сверху ---- */
$("go").onclick=function(){T=$("tok").value;load()};$("tok").onkeydown=function(e){if(e.key==="Enter")$("go").onclick()};
$("q").oninput=draw;
$("aa").onclick=function(){flOpen("all")};
$("ax").onclick=function(){api("/admin/api/air",{aid:"all",yes:false}).then(function(){note("Запуски отменены.","ok");return load()}).catch(err)};
$("mb").onclick=function(){var v=$("mid").value.trim();if(!/^\d+$/.test(v))return;api("/admin/api/ban",{aid:+v,reason:"manual"}).then(function(){$("mid").value="";load()}).catch(err)};
if(T)load();
setInterval(function(){if(T&&D.length&&!busy&&!document.hidden&&$("old").classList.contains("hid")&&!(document.activeElement&&/^(INPUT|TEXTAREA)$/.test(document.activeElement.tagName)&&document.activeElement.value))load()},20000);
setInterval(function(){if(T&&FA&&D.length&&!busy&&!document.hidden)load()},3500); /* окно запуска открыто: следим вживую */
</script></body></html>"""

@app.get("/api/health")
def health():
    with db_lock, db() as c:
        n = c.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        p = c.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
    with db_lock, db() as c:
        disc = c.execute("SELECT v FROM meta WHERE k='tournament_discover'").fetchone()
        cyc = c.execute("SELECT v FROM meta WHERE k='last_cycle'").fetchone()
        err = c.execute("SELECT v FROM meta WHERE k='last_error'").fetchone()
        last_disc = c.execute("SELECT v FROM meta WHERE k='last_discover'").fetchone()
    return jsonify(ok=True, players=n, unresolved=p, period=period_info()["key"],
                   discover=(disc["v"] if disc else None),
                   last_cycle=(int(cyc["v"]) if cyc else None),
                   last_discover=(int(last_disc["v"]) if last_disc else None),
                   last_error=(err["v"] if err else None),
                   server_time=int(time.time()))

init_db()
init_users()
init_updates()
init_air()
init_mail()
init_pult()
init_heli()
init_week()
_started = False
def start_background():
    global _started
    if _started:
        return
    _started = True
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=week_worker, daemon=True).start()

if os.environ.get("NO_WORKER") != "1":
    start_background()   # also runs when started by gunicorn

if __name__ == "__main__":
    if not APP_ID:
        raise SystemExit("Set WG_APP_ID first")
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
