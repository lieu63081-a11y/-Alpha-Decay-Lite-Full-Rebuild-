"""
phone_dashboard.py -- Mobile-friendly local web dashboard for Alpha-Decay Lite.

Runs as an INDEPENDENT process alongside alpha_decay_lite.py.  Same Redis,
same state, coexists safely -- Redis is source of truth; PositionTracker
here is a separate cache that reloads on every render.  Whichever surface
mutates state first wins; the other's next render reflects reality.

Access from any phone browser (no app install required):
    http://<vps-ip>:<DASHBOARD_HTTP_PORT>/?key=<DASHBOARD_SECRET>

Auto-refresh: every DASHBOARD_AUTO_REFRESH_SECONDS (default 5s) via
<meta http-equiv="refresh"> so no JavaScript is required.  Works on
any browser including feature-phone WAP browsers.

Actions supported (POST endpoints, all require ?key= auth):
    /ack/{uuid}          -- ACK a pending alert -> tracked position
    /skip/{uuid}         -- SKIP a pending alert -> log to daily skip list
    /done/{symbol}/{mode}    -- mark tracked position closed
    /hold/{symbol}/{mode}    -- double the exit cooldown
    /mute                -- set Redis alpha:mute flag to "1"
    /unmute              -- set Redis alpha:mute flag to "0"

JSON API for scripting / integration:
    GET /api/state?key=...   -- full state as JSON
    GET /health              -- liveness (no auth needed)

Deployment notes:
    - Bind DASHBOARD_HTTP_HOST=0.0.0.0 to accept LAN connections (needed
      for phone browser on same WiFi to reach a VPS on public IP).
    - Bind 127.0.0.1 if you're fronting with a reverse proxy or a tunnel
      (CloudFlare Tunnel, Tailscale Funnel, ngrok).
    - Auth is a single shared secret via ?key= query param OR
      X-API-Key header.  Bookmark the URL with ?key= embedded and forget.
    - No HTTPS / TLS at this layer -- either bind to localhost + tunnel
      that provides TLS, or run behind a caddy/nginx reverse proxy.
"""

import asyncio
import os
import signal
import sys
import time
from typing import Optional
from html import escape as escape_html

os.environ.setdefault("TZ", "Asia/Kolkata")
if hasattr(time, "tzset"):
    time.tzset()

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    from fastapi import FastAPI, HTTPException, Query, Header
    from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
    import uvicorn
except ImportError as import_error:
    sys.stderr.write(
        f"FATAL: fastapi/uvicorn required for phone_dashboard.py: {import_error}\n"
        f"Install: pip install fastapi 'uvicorn[standard]'\n"
    )
    sys.exit(1)

try:
    import redis.asyncio as redis_async
except ImportError as import_error:
    sys.stderr.write(f"FATAL: redis-py async required: {import_error}\n")
    sys.exit(1)

# Shared position lifecycle module (single source of truth for the
# Redis key layout, TTLs, etc.).  alpha_decay_lite.py imports the same.
from position_tracker import PositionTracker


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------

DASHBOARD_HTTP_HOST = os.getenv("DASHBOARD_HTTP_HOST", "0.0.0.0")
DASHBOARD_HTTP_PORT = int(os.getenv("DASHBOARD_HTTP_PORT", "8100"))
DASHBOARD_SECRET = os.getenv("DASHBOARD_SECRET", "")
DASHBOARD_AUTO_REFRESH_SECONDS = int(
    os.getenv("DASHBOARD_AUTO_REFRESH_SECONDS", "5")
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# System-status Redis keys (must match alpha_decay_lite.py exactly).
REDIS_KEY_HEARTBEAT_PROCESS_A = "alpha:hb:A"
REDIS_KEY_HEARTBEAT_PROCESS_B = "alpha:hb:B"
REDIS_KEY_HEARTBEAT_PROCESS_C = "alpha:hb:C"
REDIS_KEY_HEARTBEAT_DATA_FLOW = "alpha:hb:data"
REDIS_KEY_MUTE_FLAG = "alpha:mute"

if not DASHBOARD_SECRET:
    sys.stderr.write(
        "FATAL: DASHBOARD_SECRET must be set in .env (any non-empty string).\n"
        "Example: DASHBOARD_SECRET=$(openssl rand -hex 16)\n"
    )
    sys.exit(1)


def log_line(message: str) -> None:
    print(
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [phone_dashboard] {message}",
        flush=True,
    )


# --------------------------------------------------------------------------
# Globals set during startup
# --------------------------------------------------------------------------

app = FastAPI(title="Alpha-Decay Lite Dashboard", docs_url=None, redoc_url=None)
_redis_client = None
_position_tracker: Optional[PositionTracker] = None


def _check_auth(
    key_param: Optional[str],
    header_key: Optional[str],
) -> None:
    provided = key_param or header_key
    if provided != DASHBOARD_SECRET:
        raise HTTPException(status_code=401, detail="unauthorized")


def _key_query_string() -> str:
    """Query-string fragment to append to internal redirect URLs."""
    return f"?key={escape_html(DASHBOARD_SECRET)}"


# --------------------------------------------------------------------------
# HTML rendering (mobile-first, no JavaScript)
# --------------------------------------------------------------------------

_CSS_STYLES = """
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI",
         Roboto, sans-serif; margin: 0; padding: 12px;
         background: #1a1a1a; color: #e0e0e0; font-size: 15px;
         line-height: 1.4; }
  .card { background: #2a2a2a; border-radius: 8px; padding: 12px;
          margin-bottom: 10px; }
  .card h2 { margin: 0 0 8px 0; font-size: 13px; color: #4a9eff;
             text-transform: uppercase; letter-spacing: 0.5px; }
  .status { display: flex; justify-content: space-between;
            align-items: center; }
  .row { padding: 10px 0; border-top: 1px solid #3a3a3a; }
  .row:first-of-type { border-top: none; }
  .symbol { font-weight: bold; font-size: 16px; }
  .direction-LONG { color: #4ade80; }
  .direction-SHORT { color: #f87171; }
  .meta { color: #999; font-size: 12px; }
  .health-ok { color: #4ade80; }
  .health-bad { color: #f87171; }
  button, .button { background: #3a3a3a; color: #e0e0e0; border: none;
                    padding: 8px 14px; margin: 6px 4px 0 0;
                    border-radius: 4px; font-size: 14px;
                    cursor: pointer; text-decoration: none;
                    display: inline-block; }
  button:active, .button:active { background: #4a4a4a; }
  .button-primary { background: #2563eb; color: white; }
  .button-danger  { background: #dc2626; color: white; }
  .button-warning { background: #d97706; color: white; }
  .button-success { background: #059669; color: white; }
  .empty { color: #666; font-style: italic; padding: 8px 0; }
  form { display: inline; }
  .footer { color: #666; font-size: 11px; text-align: center;
            margin-top: 20px; padding-bottom: 20px; }
"""


def render_html_page(body_html: str, auto_refresh: bool = True) -> str:
    refresh_meta = (
        f'<meta http-equiv="refresh" content="{DASHBOARD_AUTO_REFRESH_SECONDS}">'
        if auto_refresh
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="theme-color" content="#1a1a1a">
{refresh_meta}
<title>Alpha-Decay Lite</title>
<style>{_CSS_STYLES}</style>
</head>
<body>
{body_html}
<div class="footer">Alpha-Decay Lite v2 &middot; auto-refresh {DASHBOARD_AUTO_REFRESH_SECONDS}s</div>
</body>
</html>
"""


def _format_age(seconds_ago: float) -> str:
    seconds_ago = int(seconds_ago)
    if seconds_ago < 60:
        return f"{seconds_ago}s"
    if seconds_ago < 3600:
        return f"{seconds_ago // 60}m"
    if seconds_ago < 86400:
        hours = seconds_ago // 3600
        minutes = (seconds_ago % 3600) // 60
        return f"{hours}h{minutes:02d}m"
    return f"{seconds_ago // 86400}d"


def render_position_row(record: dict) -> str:
    symbol = escape_html(str(record.get("symbol", "?")))
    mode = escape_html(str(record.get("mode", "?")))
    direction = escape_html(str(record.get("direction", "?")))
    entry_price = float(record.get("entry_price", 0))
    entry_score = float(record.get("entry_score", 0))
    entry_peak = float(record.get("entry_peak", 0))
    entry_ts = float(record.get("timestamp", time.time()))
    age_text = _format_age(time.time() - entry_ts)
    key_qs = _key_query_string()
    return f"""
    <div class="row">
      <div>
        <span class="symbol">{symbol}</span>
        <span class="meta">[{mode}]</span>
        <span class="direction-{direction}">{direction}</span>
        <span class="meta">&middot; age {age_text}</span>
      </div>
      <div class="meta">
        Entry: {entry_price:.2f} @ score {entry_score:+.2f} (peak {entry_peak:+.2f})
      </div>
      <form method="post" action="/done/{symbol}/{mode}{key_qs}">
        <button class="button-success" type="submit">DONE</button>
      </form>
      <form method="post" action="/hold/{symbol}/{mode}{key_qs}">
        <button class="button-warning" type="submit">HOLD MORE</button>
      </form>
    </div>
    """


def render_pending_row(record: dict) -> str:
    symbol = escape_html(str(record.get("symbol", "?")))
    mode = escape_html(str(record.get("mode", "?")))
    direction = escape_html(str(record.get("direction", "?")))
    entry_price = float(record.get("entry_price", 0))
    entry_score = float(record.get("entry_score", 0))
    entry_rvol = float(record.get("entry_rvol", 0))
    alert_uuid = escape_html(str(record.get("uuid", "")))
    ts = float(record.get("timestamp", time.time()))
    age_text = _format_age(time.time() - ts)
    key_qs = _key_query_string()
    return f"""
    <div class="row">
      <div>
        <span class="symbol">{symbol}</span>
        <span class="meta">[{mode}]</span>
        <span class="direction-{direction}">{direction}</span>
        <span class="meta">&middot; {age_text} ago</span>
      </div>
      <div class="meta">
        Price: {entry_price:.2f} &middot; score {entry_score:+.2f}
        &middot; RVOL {entry_rvol:.2f}x
      </div>
      <form method="post" action="/ack/{alert_uuid}{key_qs}">
        <button class="button-primary" type="submit">ACK</button>
      </form>
      <form method="post" action="/skip/{alert_uuid}{key_qs}">
        <button type="submit">SKIP</button>
      </form>
    </div>
    """


async def _read_system_health() -> dict:
    """
    Returns a dict describing whether each subsystem heartbeat is alive.
    Uses EXISTS -- the Redis key auto-expires with TTL, so presence
    means "recently refreshed".
    """
    status = {"data_flow": False, "process_A": False, "process_B": False,
              "process_C": False, "muted": False, "redis_ok": False}
    if _redis_client is None:
        return status
    try:
        status["data_flow"] = bool(await _redis_client.exists(REDIS_KEY_HEARTBEAT_DATA_FLOW))
        status["process_A"] = bool(await _redis_client.exists(REDIS_KEY_HEARTBEAT_PROCESS_A))
        status["process_B"] = bool(await _redis_client.exists(REDIS_KEY_HEARTBEAT_PROCESS_B))
        status["process_C"] = bool(await _redis_client.exists(REDIS_KEY_HEARTBEAT_PROCESS_C))
        mute_value = await _redis_client.get(REDIS_KEY_MUTE_FLAG)
        status["muted"] = mute_value == "1"
        status["redis_ok"] = True
    except Exception as read_error:
        log_line(f"health read failed: {read_error}")
    return status


def render_system_status_card(status: dict) -> str:
    def dot(flag: bool) -> str:
        return '<span class="health-ok">&#9679;</span>' if flag else '<span class="health-bad">&#9679;</span>'

    mute_label = "MUTED" if status["muted"] else "unmuted"
    key_qs = _key_query_string()
    mute_action_html = (
        f'<form method="post" action="/unmute{key_qs}">'
        f'<button class="button-primary" type="submit">UNMUTE</button></form>'
        if status["muted"]
        else f'<form method="post" action="/mute{key_qs}">'
        f'<button class="button-danger" type="submit">MUTE ALL</button></form>'
    )
    return f"""
    <div class="card">
      <div class="status">
        <div><b>Alpha-Decay Lite</b></div>
        <div>{mute_label}</div>
      </div>
      <div class="meta" style="margin-top:8px">
        {dot(status['redis_ok'])} Redis
        &nbsp; {dot(status['data_flow'])} Data flow
        &nbsp; {dot(status['process_A'])} A
        &nbsp; {dot(status['process_B'])} B
        &nbsp; {dot(status['process_C'])} C
      </div>
      <div style="margin-top:6px">{mute_action_html}</div>
    </div>
    """


# --------------------------------------------------------------------------
# Routes
# --------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def dashboard_root(
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)

    # Reload from Redis so we see mutations from the other surface (Telegram).
    await _position_tracker.load_from_redis()
    positions = _position_tracker.list_positions()
    pending_alerts = await _position_tracker.list_pending_alerts()
    skip_log_today = await _position_tracker.get_skip_log_today()
    system_status = await _read_system_health()

    positions_html = (
        "".join(render_position_row(record) for record in positions)
        or '<div class="empty">no active positions</div>'
    )
    pending_html = (
        "".join(render_pending_row(record) for record in pending_alerts)
        or '<div class="empty">no pending alerts</div>'
    )

    # Skip-log preview (last 5, newest first)
    skip_preview = ""
    for entry in reversed(skip_log_today[-5:]):
        skip_symbol = escape_html(str(entry.get("symbol", "?")))
        skip_mode = escape_html(str(entry.get("mode", "?")))
        skip_ts = float(entry.get("timestamp", 0))
        skip_time = escape_html(time.strftime("%H:%M:%S", time.localtime(skip_ts)))
        skip_preview += (
            f'<div class="meta">{skip_time} &middot; {skip_symbol} [{skip_mode}]</div>'
        )
    if not skip_preview:
        skip_preview = '<div class="empty">no skips today</div>'

    body_html = f"""
    {render_system_status_card(system_status)}

    <div class="card">
      <h2>Pending alerts ({len(pending_alerts)})</h2>
      {pending_html}
    </div>

    <div class="card">
      <h2>Active positions ({len(positions)})</h2>
      {positions_html}
    </div>

    <div class="card">
      <h2>Skipped today ({len(skip_log_today)})</h2>
      {skip_preview}
    </div>
    """
    return HTMLResponse(render_html_page(body_html))


# ---- Action endpoints: all POST, all redirect back to / on success ----

def _redirect_home() -> RedirectResponse:
    return RedirectResponse(url=f"/{_key_query_string()}", status_code=303)


@app.post("/ack/{alert_uuid}")
async def action_ack(
    alert_uuid: str,
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    result = await _position_tracker.ack_pending(alert_uuid)
    log_line(f"ACK {alert_uuid[:8]} -> {'ok' if result else 'not-found'}")
    return _redirect_home()


@app.post("/skip/{alert_uuid}")
async def action_skip(
    alert_uuid: str,
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    result = await _position_tracker.skip_pending(alert_uuid)
    log_line(f"SKIP {alert_uuid[:8]} -> {'ok' if result else 'not-found'}")
    return _redirect_home()


@app.post("/done/{symbol}/{mode}")
async def action_done(
    symbol: str,
    mode: str,
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    success = await _position_tracker.mark_position_closed(symbol, mode)
    log_line(f"DONE {symbol}:{mode} -> {'ok' if success else 'redis-error'}")
    return _redirect_home()


@app.post("/hold/{symbol}/{mode}")
async def action_hold(
    symbol: str,
    mode: str,
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    new_ttl = await _position_tracker.double_exit_cooldown(symbol, mode)
    log_line(f"HOLD {symbol}:{mode} -> +{new_ttl}s")
    return _redirect_home()


@app.post("/mute")
async def action_mute(
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    try:
        await _redis_client.set(REDIS_KEY_MUTE_FLAG, "1")
        log_line("MUTE set")
    except Exception as mute_error:
        log_line(f"MUTE set failed: {mute_error}")
    return _redirect_home()


@app.post("/unmute")
async def action_unmute(
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    try:
        await _redis_client.set(REDIS_KEY_MUTE_FLAG, "0")
        log_line("UNMUTE set")
    except Exception as unmute_error:
        log_line(f"UNMUTE set failed: {unmute_error}")
    return _redirect_home()


# ---- JSON API for scripts / integrations ----

@app.get("/api/state")
async def api_state(
    key: Optional[str] = Query(None),
    x_api_key: Optional[str] = Header(None),
):
    _check_auth(key, x_api_key)
    await _position_tracker.load_from_redis()
    positions = _position_tracker.list_positions()
    pending = await _position_tracker.list_pending_alerts()
    skip_today = await _position_tracker.get_skip_log_today()
    status = await _read_system_health()
    return {
        "timestamp": time.time(),
        "system_status": status,
        "positions": positions,
        "pending_alerts": pending,
        "skip_log_today": skip_today,
    }


@app.get("/health")
async def health():
    """Auth-free liveness endpoint (safe to expose to load balancers)."""
    return JSONResponse({"status": "ok"})


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

async def main_async():
    global _redis_client, _position_tracker

    log_line(f"starting on {DASHBOARD_HTTP_HOST}:{DASHBOARD_HTTP_PORT}")
    log_line(
        f"access URL: http://<host-ip>:{DASHBOARD_HTTP_PORT}/?key=<DASHBOARD_SECRET>"
    )

    _redis_client = redis_async.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_keepalive=True,
        health_check_interval=30,
    )
    try:
        await _redis_client.ping()
    except Exception as redis_error:
        log_line(f"FATAL: Redis unreachable at {REDIS_URL}: {redis_error}")
        sys.exit(1)

    _position_tracker = PositionTracker(_redis_client)
    loaded_count = await _position_tracker.load_from_redis()
    log_line(f"loaded {loaded_count} tracked positions from Redis")

    stop_event = asyncio.Event()
    event_loop = asyncio.get_running_loop()
    for shutdown_signal in (signal.SIGTERM, signal.SIGINT):
        try:
            event_loop.add_signal_handler(shutdown_signal, stop_event.set)
        except NotImplementedError:
            pass

    uvicorn_config = uvicorn.Config(
        app=app,
        host=DASHBOARD_HTTP_HOST,
        port=DASHBOARD_HTTP_PORT,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(uvicorn_config)
    server_task = asyncio.create_task(server.serve(), name="uvicorn")

    log_line("ready; waiting for stop signal")
    await stop_event.wait()
    log_line("shutdown requested; stopping server")

    server.should_exit = True
    server_task.cancel()
    try:
        await server_task
    except (asyncio.CancelledError, Exception):
        pass

    try:
        await _redis_client.aclose()
    except Exception as redis_close_error:
        log_line(f"redis aclose error: {redis_close_error}")

    log_line("clean exit")


def main():
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
