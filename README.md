# AURA FARMING rating server

Reads players from `nicks.txt`, polls the Wargaming Blitz API (EU) in the background,
computes weekly WN8 and average damage (week starts Monday 13:00 Europe/Berlin), and
serves the top players as JSON.

## Files
- `server.py` — the server
- `tankexp.json` — expected values per tank (from tankavg)
- `nicks.txt` — one nickname per line (add or remove lines; the server picks them up)
- `requirements.txt` — Python packages

## Run on Windows (PowerShell)
```
cd C:\aura-server
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
$env:WG_APP_ID="your_application_id"
python server.py
```
Keep this window open: the server and the background poller run inside it.

## Run on macOS / Linux
```
pip install -r requirements.txt
export WG_APP_ID=your_application_id
python server.py
```
For production you may use `gunicorn -w 1 -b 127.0.0.1:8080 server:app` (one worker only,
because the poller runs inside the process). Not available on Windows.

Check it: http://127.0.0.1:8080/api/health

## Endpoints (read-only, GET)
- `/api/rating?mode=wn8` or `mode=dmg` — top players (max 100)
- `/api/health` — counts and last period

## Making it reachable from the internet
Do not open a router port directly and point it at the laptop. Use a tunnel that
gives you HTTPS without exposing your home IP, for example Cloudflare Tunnel
(`cloudflared tunnel --url http://127.0.0.1:8080`). The laptop must stay on for
the rating to update.

Keep the application ID only on the server. The mod must not contain it.

## Notes
- Players are never removed because the API failed; their last known values stay.
- Requests to the API are spaced out and retried on limit errors.
- Check the Wargaming developer terms before publishing the stats publicly.
