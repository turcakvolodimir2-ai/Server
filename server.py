#!/usr/bin/env python3
"""
Сервер рейтинга WoT Blitz (EU). Только стандартная библиотека Python 3.8+.

Что делает:
  * Берёт ники из nicks.txt (по одному на строку) и ники, которые игроки вводят в моде.
  * Раз в POLL_SECONDS опрашивает API Wargaming, сохраняет статистику.
  * Рейтинг считается за неделю (период начинается в понедельник): разница
    между текущей статистикой и снимком на начало периода.

Запуск:
  export WG_APP_ID=твой_application_id     # developers.wargaming.net
  python3 server.py

API:
  POST /api/register   {"nick": "Reeaznn"}   -> добавить ник (из мода)
  GET  /api/rating?limit=100                  -> рейтинг
  GET  /api/status                            -> состояние сервера
"""
import json, os, re, sqlite3, threading, time, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APP_ID = os.environ.get("WG_APP_ID", "")
API = "https://api.wotblitz.eu/wotb"
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8080"))
DB_PATH = os.environ.get("DB_PATH", "rating.db")
NICKS_FILE = os.environ.get("NICKS_FILE", "nicks.txt")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "30"))  # пауза между циклами (было 600)
MIN_BATTLES = int(os.environ.get("MIN_BATTLES", "10"))  # фильтр: минимум боёв за период
NICK_RE = re.compile(r"^[A-Za-z0-9_]{2,24}$")

db_lock = threading.Lock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
CREATE TABLE IF NOT EXISTS players(
  nick TEXT PRIMARY KEY, account_id INTEGER, source TEXT,
  battles INTEGER, wins INTEGER, damage INTEGER,
  last_battle INTEGER, checked_at INTEGER, unresolved INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS snapshots(
  period TEXT, nick TEXT, battles INTEGER, wins INTEGER, damage INTEGER,
  PRIMARY KEY(period, nick));
""")
state = {"last_cycle": None, "last_error": None, "period": None}


def period_start():
    today = datetime.now(timezone.utc).date()
    return (today - timedelta(days=today.weekday())).isoformat()


def wg(method, **params):
    params["application_id"] = APP_ID
    url = f"{API}/{method}/?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=20) as r:
        data = json.load(r)
    if data.get("status") != "ok":
        raise RuntimeError(str(data.get("error")))
    return data["data"]


def add_nick(nick, source):
    with db_lock:
        db.execute("INSERT OR IGNORE INTO players(nick, source) VALUES(?,?)", (nick, source))
        db.commit()


def load_file():
    if os.path.exists(NICKS_FILE):
        with open(NICKS_FILE, encoding="utf-8") as f:
            for line in f:
                n = line.strip()
                if n:
                    add_nick(n, "file")


def resolve_ids():
    with db_lock:
        rows = db.execute("SELECT nick FROM players WHERE account_id IS NULL AND unresolved<3").fetchall()
    nicks = [r["nick"] for r in rows]
    for i in range(0, len(nicks), 100):
        chunk = nicks[i:i + 100]
        found = {}
        try:
            for item in wg("account/list", search=",".join(chunk), type="exact"):
                found[item["nickname"].lower()] = (item["nickname"], item["account_id"])
        except Exception as e:
            state["last_error"] = f"resolve: {e}"
            continue
        with db_lock:
            for n in chunk:
                hit = found.get(n.lower())
                if hit:
                    db.execute("UPDATE players SET account_id=? WHERE nick=?", (hit[1], n))
                else:
                    db.execute("UPDATE players SET unresolved=unresolved+1 WHERE nick=?", (n,))
            db.commit()


def poll_stats():
    with db_lock:
        rows = db.execute("SELECT nick, account_id FROM players WHERE account_id IS NOT NULL").fetchall()
    by_id = {r["account_id"]: r["nick"] for r in rows}
    ids = list(by_id)
    now = int(time.time())
    period = period_start()
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        try:
            data = wg("account/info", account_id=",".join(map(str, chunk)),
                      fields="last_battle_time,statistics.all.battles,statistics.all.wins,statistics.all.damage_dealt")
        except Exception as e:
            state["last_error"] = f"info: {e}"
            continue
        with db_lock:
            for aid in chunk:
                info = data.get(str(aid))
                if not info:
                    continue
                s = info["statistics"]["all"]
                nick = by_id[aid]
                db.execute("""UPDATE players SET battles=?, wins=?, damage=?, last_battle=?, checked_at=?
                              WHERE nick=?""",
                           (s["battles"], s["wins"], s["damage_dealt"], info["last_battle_time"], now, nick))
                # снимок на начало периода — первое сохранённое значение
                db.execute("INSERT OR IGNORE INTO snapshots VALUES(?,?,?,?,?)",
                           (period, nick, s["battles"], s["wins"], s["damage_dealt"]))
            db.commit()


def poller():
    while True:
        try:
            state["period"] = period_start()
            state["last_error"] = None
            resolve_ids()
            poll_stats()
            state["last_cycle"] = int(time.time())
        except Exception as e:
            state["last_error"] = str(e)
        time.sleep(POLL_SECONDS)


def rating(limit=100, show_all=False):
    period = period_start()
    with db_lock:
        rows = db.execute("""
            SELECT p.nick, p.battles b, p.wins w, p.damage d, s.battles b0, s.wins w0, s.damage d0
            FROM players p JOIN snapshots s ON s.nick=p.nick AND s.period=?
            WHERE p.battles IS NOT NULL""", (period,)).fetchall()
    out = []
    for r in rows:
        nb = r["b"] - r["b0"]
        # статистика считается у всех; в рейтинге видны только игроки с MIN_BATTLES+ боёв
        if nb < 1 or (nb < MIN_BATTLES and not show_all):
            continue
        nw, nd = r["w"] - r["w0"], r["d"] - r["d0"]
        out.append({"nick": r["nick"], "battles": nb,
                    "winrate": round(100 * nw / nb, 2), "avg_damage": round(nd / nb),
                    "qualified": nb >= MIN_BATTLES})
    out.sort(key=lambda x: (-x["winrate"], -x["avg_damage"]))
    for i, x in enumerate(out, 1):
        x["rank"] = i
    return out[:limit]


def status():
    now = int(time.time())
    with db_lock:
        total = db.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        mod = db.execute("SELECT COUNT(*) FROM players WHERE source='mod'").fetchone()[0]
        unres = db.execute("SELECT COUNT(*) FROM players WHERE account_id IS NULL AND unresolved>=3").fetchone()[0]
        waiting = db.execute("SELECT COUNT(*) FROM players WHERE checked_at IS NULL AND account_id IS NOT NULL").fetchone()[0]
        found = db.execute("SELECT COUNT(*) FROM players WHERE account_id IS NOT NULL").fetchone()[0]
        fresh = db.execute("SELECT COUNT(*) FROM players WHERE checked_at>?", (now - 600,)).fetchone()[0]
        oldest = db.execute("SELECT MIN(checked_at) FROM players WHERE checked_at IS NOT NULL").fetchone()[0]
    in_rating = len(rating(100000))
    return {"ok": state["last_error"] is None, "period": state["period"],
            "last_cycle": state["last_cycle"], "last_error": state["last_error"],
            "players": total, "unresolved": unres, "server_time": now,
            "stats": {"found": found, "fresh_10min": fresh, "in_rating": in_rating,
                      "mod_users": mod, "waiting_first_check": waiting,
                      "oldest_check_age": (now - oldest) if oldest else None,
                      "min_battles": MIN_BATTLES}}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self._send(204, {})

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        if u.path == "/api/rating":
            limit = min(int(q.get("limit", ["100"])[0]), 1000)
            show_all = q.get("all", ["0"])[0] == "1"
            self._send(200, {"period": period_start(), "rating": rating(limit, show_all)})
        elif u.path == "/api/status":
            self._send(200, status())
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/api/register":
            return self._send(404, {"error": "not found"})
        try:
            n = int(self.headers.get("Content-Length", "0"))
            nick = json.loads(self.rfile.read(min(n, 1024)))["nick"].strip()
        except Exception:
            return self._send(400, {"error": "bad request"})
        if not NICK_RE.match(nick):
            return self._send(400, {"error": "bad nick"})
        add_nick(nick, "mod")
        self._send(200, {"ok": True, "nick": nick})

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    if not APP_ID:
        raise SystemExit("Задай WG_APP_ID (application_id с developers.wargaming.net)")
    load_file()
    threading.Thread(target=poller, daemon=True).start()
    print(f"Сервер: http://{HOST}:{PORT}  (опрос каждые {POLL_SECONDS} с)")
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
