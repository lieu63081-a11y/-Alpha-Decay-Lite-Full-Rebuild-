"""
alpha_decay_lite.py -- Signal-only NSE cash equity alerting engine.

Angel One SmartAPI -> per-tick scoring -> Telegram alerts.
No F&O, no derivatives, no automated trading.  User executes manually.

Architecture: 3 processes wired by ZMQ over IPC, launched by a single
top-level launcher that respawns all three together on any single death.

  Angel WS (mode 3) -> data_factory (A) -ticks-> alpha_engine (B) -scores-> broadcaster (C) -> Telegram

Every "MUST" comment attached to a specific line/block below corresponds
to a verified failure mode fixed in an earlier review round.  Do not
"simplify" without re-deriving the failure mode first.

Naming convention: no cryptic one-letter or arbitrary-abbreviation names
anywhere.  Domain acronyms embedded in descriptive names are fine
(daily_vwap, smoothed_ema_score, best_bid_price) but standalone
abbreviations (st, ltp, msg) are not.
"""

# --------------------------------------------------------------------------
# CRITICAL: TZ + tzset MUST happen BEFORE any import that touches time.
# calculate_gap_fade and calculate_session_weight compare IST hour/minute
# via time.localtime(); time.tzset() is Unix-only, so on a wrong-platform
# deployment we would silently use the wrong timezone with no error and
# corrupt every session-window calculation.  Fail fast instead.
# --------------------------------------------------------------------------
import os
import sys

os.environ["TZ"] = "Asia/Kolkata"

import time  # noqa: E402  -- MUST import after TZ is set

if not hasattr(time, "tzset"):
    sys.stderr.write(
        "FATAL: time.tzset() is unavailable on this platform.\n"
        "alpha_decay_lite targets a Linux VPS.  On Windows, setting TZ\n"
        "alone leaves time.localtime() using the wrong timezone with no\n"
        "error, silently corrupting every gap-fade and session-weight\n"
        "check.  Refusing to start.\n"
    )
    # Exit code 3 (== EXIT_CODE_FATAL_CONFIG below) so the launcher's
    # exit-code-aware retry logic treats this as unretryable rather than
    # burning the crash-loop budget on an identical failure.
    sys.exit(3)

time.tzset()

# --------------------------------------------------------------------------
# Standard-library imports (safe to load now that TZ is correct)
# --------------------------------------------------------------------------
import asyncio
import glob
import json
import math
import multiprocessing
import signal
import threading
import traceback
import uuid
from collections import deque
from html import escape as escape_html

# --------------------------------------------------------------------------
# Optional dotenv (production usually uses systemd Environment= directives;
# .env is only for dev).  Not fatal if missing.
# --------------------------------------------------------------------------
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


# --------------------------------------------------------------------------
# Section 4: Configuration Constants
# --------------------------------------------------------------------------

SPREAD_RATIO_MAX = 0.0015                        # 0.15% cap
EMA_TIME_CONSTANT_SECONDS = 1.0                  # tau for calculator #9
COOLDOWN_SECONDS_BY_MODE = {
    "MOMENTUM": 300,
    "MEAN_REVERSION": 45,
    "GAP_FADE": 180,
}
ZMQ_HIGH_WATER_MARK = 10000
LATENCY_WARNING_MS = 100
MUTE_STATUS_CACHE_SECONDS = 1.0
RVOL_WARMUP_SECONDS = 300                        # 5 minutes
RESET_DROP_FRACTION_THRESHOLD = 0.5              # >50% cumvol drop = broker reset, not stale
PEAK_SCORE_HALF_LIFE_SECONDS = 60.0
AUTO_RESTART_AFTER_HOURS = float(os.getenv("AUTO_RESTART_AFTER_HOURS", "20"))
TICK_STARVATION_WATCHDOG_SECONDS = 90
EXIT_CODE_PLANNED_RESTART = 2                    # launcher respawns without penalty
EXIT_CODE_FATAL_CONFIG = 3                       # launcher does NOT retry
PROCESS_HEARTBEAT_TTL_SECONDS = 3
DATA_FLOW_HEARTBEAT_TTL_SECONDS = 5
HEARTBEAT_WRITE_INTERVAL_SECONDS = 1
EXIT_ALERT_SCORE_THRESHOLD = 2.0
EXIT_ALERT_COOLDOWN_SECONDS = 300
TRACKED_POSITION_TTL_SECONDS = 6 * 3600
PENDING_ALERT_TTL_SECONDS = 24 * 3600
MAX_RESTARTS_ALLOWED_PER_WINDOW = 6
RESTART_COUNTING_WINDOW_SECONDS = 3600

# Loop timeouts (must NOT block forever -- see spec section 10)
TICK_POLL_TIMEOUT_MILLISECONDS = 1000
SCORE_RECEIVE_TIMEOUT_SECONDS = 1.0
STATS_PRINT_INTERVAL_SECONDS = 30

# Angel scrip master (public, no auth)
SCRIP_MASTER_URL = os.getenv(
    "SCRIP_MASTER_URL",
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
)

# ZMQ IPC endpoints (local UNIX sockets)
TICK_STREAM_IPC_ENDPOINT = os.getenv("TICK_STREAM_IPC_ENDPOINT", "ipc:///tmp/alpha_decay_ticks.sock")
SCORE_STREAM_IPC_ENDPOINT = os.getenv("SCORE_STREAM_IPC_ENDPOINT", "ipc:///tmp/alpha_decay_scores.sock")

# Trading universe -- MUST .strip() AND filter empty entries.  A plain
# .split(",") without .strip() produces " TCS" from ".env" values with
# spaces after commas (Angel's scrip master has no such entry -- symbol
# silently dropped from the universe).  The empty-string filter guards
# a trailing comma producing a stray "".
TRADING_UNIVERSE = [
    s.strip() for s in os.getenv("UNIVERSE", "RELIANCE,TCS,HDFCBANK").split(",") if s.strip()
]

# Redis
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Manual mute file (fail-safe OR with Redis mute flag -- either alone mutes)
MUTE_FILE = os.getenv("MUTE_FILE_PATH", "/tmp/alpha_decay_mute")

# Angel credentials
ANGEL_API_KEY = os.getenv("ANGEL_API_KEY", "")
ANGEL_CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE", "")
ANGEL_PASSWORD = os.getenv("ANGEL_PASSWORD", "")
ANGEL_TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET", "")
# See diag_bidask.py -- some SDK builds report best_5_buy_data/best_5_sell_data
# swapped.  If a diagnostic run confirms the swap, set this env flag to "1".
ANGEL_BID_ASK_IS_SWAPPED = os.getenv("ANGEL_BID_ASK_IS_SWAPPED", "0") == "1"

# Telegram
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

# Redis key prefixes / conventions
REDIS_KEY_HEARTBEAT_PROCESS_A = "alpha:hb:A"
REDIS_KEY_HEARTBEAT_PROCESS_B = "alpha:hb:B"
REDIS_KEY_HEARTBEAT_PROCESS_C = "alpha:hb:C"
REDIS_KEY_HEARTBEAT_DATA_FLOW = "alpha:hb:data"
REDIS_KEY_MUTE_FLAG = "alpha:mute"


# --------------------------------------------------------------------------
# Section 5: Rolling window infrastructure
# --------------------------------------------------------------------------

class RollingWindowSum:
    """
    Amortized O(1) rolling-window sum, out-of-order-safe.

    MUST .add() on EVERY tick even when value == 0.0.  Eviction only runs
    inside .add() -- skipping it during a quiet stretch leaves stale
    entries from minutes ago still counted as "the last N seconds".
    """

    __slots__ = ("window_seconds", "entries", "running_sum")

    def __init__(self, window_seconds):
        self.window_seconds = window_seconds
        self.entries = deque()          # (timestamp, value), chronological
        self.running_sum = 0.0

    def add(self, timestamp, value):
        # Out-of-order rejection: an anomalous value appended out of
        # order would inflate running_sum for the entire window duration
        # since front-only eviction cannot reach an entry buried behind
        # newer ones by arrival order.  span_seconds() below also
        # assumes the back is the newest -- an out-of-order sample
        # would make it go NEGATIVE for one tick.
        if self.entries and timestamp < self.entries[-1][0]:
            return
        self.entries.append((timestamp, value))
        self.running_sum += value
        eviction_cutoff = timestamp - self.window_seconds
        while self.entries and self.entries[0][0] < eviction_cutoff:
            self.running_sum -= self.entries.popleft()[1]

    def span_seconds(self):
        if len(self.entries) < 2:
            return 0.0
        return self.entries[-1][0] - self.entries[0][0]


def append_price_history_point(price_history, current_timestamp, last_traded_price):
    """
    Out-of-order-rejecting append + 30s-window trim for the plain
    deque-based last_traded_price_history_30s.  The identical pattern
    used inside RollingWindowSum MUST also be applied here because this
    deque is not backed by RollingWindowSum.
    """
    if price_history and current_timestamp < price_history[-1][0]:
        return
    price_history.append((current_timestamp, last_traded_price))
    eviction_cutoff = current_timestamp - 30
    while price_history and price_history[0][0] < eviction_cutoff:
        price_history.popleft()


# --------------------------------------------------------------------------
# Per-symbol runtime state (Process B).
# --------------------------------------------------------------------------

class SymbolState:
    """
    Held per symbol inside Process B.  Reset on any Process B restart --
    this is an accepted trade-off (see spec section 12); rebuilding
    state across restarts adds real complexity for an event that happens
    ~once per trading day (JWT-refresh restart).
    """

    __slots__ = (
        "symbol",
        "volume_sum_last_60_seconds",
        "volume_sum_last_20_minutes",
        "aggressive_signed_volume_30s",
        "aggressive_absolute_volume_30s",
        "last_traded_price_history_30s",
        "last_cumulative_volume",
        "last_traded_price",
        "smoothed_ema_score",
        "last_tick_timestamp",
        "peak_score_amplitude",
    )

    def __init__(self, symbol):
        self.symbol = symbol
        self.volume_sum_last_60_seconds = RollingWindowSum(60)
        self.volume_sum_last_20_minutes = RollingWindowSum(20 * 60)
        self.aggressive_signed_volume_30s = RollingWindowSum(30)
        self.aggressive_absolute_volume_30s = RollingWindowSum(30)
        self.last_traded_price_history_30s = deque()
        # -1 explicitly marks "uninitialized" (see cumulative-volume watermark
        # handling in the tick loop).  A symbol can legitimately start at
        # cumulative volume 0 before its first trade, so 0 cannot be the
        # sentinel.
        self.last_cumulative_volume = -1
        self.last_traded_price = 0.0
        self.smoothed_ema_score = 0.0
        self.last_tick_timestamp = 0.0
        self.peak_score_amplitude = 0.0


# --------------------------------------------------------------------------
# Small shared helpers
# --------------------------------------------------------------------------

def clip(value, minimum, maximum):
    return max(minimum, min(maximum, value))


def is_within_trading_hours(timestamp):
    """
    NSE cash equity continuous session: Mon-Fri 09:15-15:30 IST.

    Deliberately does NOT know about exchange holidays -- a static
    holiday table needs yearly upkeep, and treating a holiday as "market
    closed but watchdog stays quiet" costs nothing (no ticks arrive on a
    holiday regardless).
    """
    local_time = time.localtime(timestamp)
    if local_time.tm_wday >= 5:      # Saturday=5, Sunday=6
        return False
    hour, minute = local_time.tm_hour, local_time.tm_min
    after_open = (hour > 9) or (hour == 9 and minute >= 15)
    before_close = (hour < 15) or (hour == 15 and minute <= 30)
    return after_open and before_close


def format_ist_timestamp(timestamp):
    return time.strftime("%Y-%m-%d %H:%M:%S IST", time.localtime(timestamp))


def log_line(process_label, message):
    """Stderr-only logger -- no external logging deps, safe pre-Redis."""
    sys.stderr.write(
        f"[{format_ist_timestamp(time.time())}] [{process_label}] {message}\n"
    )
    sys.stderr.flush()


def start_heartbeat_thread(redis_client, redis_key, process_label, ttl_seconds):
    """
    Shared helper used by all 3 processes.  Writes a per-process
    liveness heartbeat to Redis once per HEARTBEAT_WRITE_INTERVAL_SECONDS.
    Failures are logged but non-fatal -- the launcher's respawn logic
    handles a truly dead Redis (all three processes will time out their
    heartbeats together and get respawned).
    """

    def heartbeat_loop():
        while True:
            try:
                redis_client.setex(redis_key, ttl_seconds, str(time.time()))
            except Exception as heartbeat_error:
                log_line(process_label, f"heartbeat write failed: {heartbeat_error}")
            time.sleep(HEARTBEAT_WRITE_INTERVAL_SECONDS)

    thread = threading.Thread(
        target=heartbeat_loop,
        name=f"heartbeat-{process_label}",
        daemon=True,
    )
    thread.start()
    return thread


def cleanup_ipc_socket_files():
    """
    UNIX domain sockets used by ZMQ ipc:// are files on disk not
    auto-removed by the kernel on an ungraceful exit (SIGKILL).  The
    next bind() on the same path fails "Address already in use" -- so
    the launcher runs this both at startup (defensive; leftovers from
    a prior crash) AND after every shutdown_all_processes() call.
    """
    for endpoint in (TICK_STREAM_IPC_ENDPOINT, SCORE_STREAM_IPC_ENDPOINT):
        if not endpoint.startswith("ipc://"):
            continue
        socket_path = endpoint[len("ipc://"):]
        for path in glob.glob(socket_path + "*"):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError as unlink_error:
                log_line("launcher", f"IPC cleanup failed for {path}: {unlink_error}")



# ==========================================================================
# Section 6: Process A -- Data Factory (Angel WS -> ZMQ tick publisher)
# ==========================================================================

def download_scrip_master_with_retry():
    """
    Bounded retry (4 attempts, exponential 3s backoff) around the Angel
    scrip master fetch.  A bare requests.get() with zero exception
    handling crashes Process A on ANY transient DNS/network hiccup at
    startup -- indistinguishable from any other crash to the launcher,
    so a few consecutive transient failures burn through the crash-loop
    budget before the network even recovers.  Retry is BOUNDED: a
    persistent outage still raises after 4 attempts and falls back to
    the launcher's crash-loop breaker.
    """
    import requests

    max_attempts = 4
    retry_delay_seconds = 3
    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(SCRIP_MASTER_URL, timeout=60)
            response.raise_for_status()
            return response.json()
        except (requests.exceptions.RequestException, ValueError) as fetch_error:
            last_error = fetch_error
            log_line(
                "A",
                f"scrip master fetch attempt {attempt}/{max_attempts} failed: {fetch_error}",
            )
            if attempt == max_attempts:
                raise
            time.sleep(retry_delay_seconds)
            retry_delay_seconds *= 2
    raise RuntimeError(f"scrip master download unreachable: {last_error}")


def build_symbol_to_token_lookup(scrip_master_entries, universe):
    """
    Angel's NSE cash-equity scrip master lists each symbol with a "-EQ"
    suffix (e.g. "RELIANCE-EQ").  Match on the base symbol so the .env
    UNIVERSE can be written naturally as "RELIANCE,TCS,HDFCBANK".

    Returns {base_symbol: {"token": str, "trading_symbol": str}}.
    """
    lookup = {}
    universe_set = set(universe)
    for entry in scrip_master_entries:
        if entry.get("exch_seg") != "NSE":
            continue
        raw_symbol = entry.get("symbol", "")
        if not raw_symbol.endswith("-EQ"):
            continue
        base_symbol = raw_symbol[: -len("-EQ")]
        if base_symbol in universe_set:
            lookup[base_symbol] = {
                "token": str(entry.get("token")),
                "trading_symbol": raw_symbol,
            }
    return lookup


def login_to_angel_or_fatal_exit():
    """
    Missing/invalid .env credentials, invalid TOTP secret, or a rejected
    Angel login MUST call os._exit(EXIT_CODE_FATAL_CONFIG), NOT sys.exit(1)
    or an unhandled exception.  The launcher special-cases exit code 3
    to stop immediately without retrying -- these errors will not fix
    themselves without a human editing .env, so retrying just burns the
    crash-loop budget on 6 identical failures before giving up anyway.
    """
    try:
        from SmartApi import SmartConnect  # noqa: F401
        import pyotp
    except ImportError as import_error:
        log_line("A", f"FATAL config: SmartApi / pyotp not installed: {import_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    if not (ANGEL_API_KEY and ANGEL_CLIENT_CODE and ANGEL_PASSWORD and ANGEL_TOTP_SECRET):
        log_line(
            "A",
            "FATAL config: one or more Angel credentials missing "
            "(ANGEL_API_KEY / ANGEL_CLIENT_CODE / ANGEL_PASSWORD / ANGEL_TOTP_SECRET)",
        )
        os._exit(EXIT_CODE_FATAL_CONFIG)

    try:
        smart_connect_client = SmartConnect(api_key=ANGEL_API_KEY)
        current_totp_code = pyotp.TOTP(ANGEL_TOTP_SECRET).now()
        session_response = smart_connect_client.generateSession(
            ANGEL_CLIENT_CODE, ANGEL_PASSWORD, current_totp_code
        )
        if not session_response or not session_response.get("status"):
            log_line("A", f"FATAL config: Angel login rejected: {session_response}")
            os._exit(EXIT_CODE_FATAL_CONFIG)
        auth_token = session_response["data"]["jwtToken"]
        feed_token = smart_connect_client.getfeedToken()
    except SystemExit:
        raise
    except Exception as login_error:
        log_line("A", f"FATAL config: Angel login raised: {login_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    return auth_token, feed_token


def build_on_data_callback(
    tick_publisher_socket,
    last_tick_received_at,
    last_data_flow_heartbeat_written_at,
    redis_client,
    token_to_symbol,
    stats_counter,
):
    """
    Build the SDK on_data callback.  Runs on the SmartApi SDK's own
    thread -- MUST NOT let any exception propagate; the SDK's exception
    handling is inconsistent across versions.
    """

    def on_data_callback(_ws, market_data_message):
        now = time.time()
        last_tick_received_at["timestamp"] = now

        # In-callback data-flow heartbeat refresh, throttled to ~1 Hz.
        # MUST be done here IN ADDITION to the background thread --
        # otherwise a market-quiet-then-tick sequence can leave the
        # alpha:hb:data key expired for up to ~1 more second after data
        # has already resumed, incorrectly suppressing a legitimate
        # signal as no_data at exactly the moment ticks return.
        if now - last_data_flow_heartbeat_written_at["timestamp"] >= 1.0:
            try:
                redis_client.setex(
                    REDIS_KEY_HEARTBEAT_DATA_FLOW,
                    DATA_FLOW_HEARTBEAT_TTL_SECONDS,
                    str(now),
                )
                last_data_flow_heartbeat_written_at["timestamp"] = now
            except Exception as heartbeat_write_error:
                log_line("A", f"data-flow heartbeat (in-callback) failed: {heartbeat_write_error}")

        try:
            token_value = str(market_data_message.get("token", ""))
            symbol = token_to_symbol.get(token_value)
            if not symbol:
                return

            # Handle SDK bid/ask-swap up front so downstream code never
            # has to think about it.
            best_5_buy_levels = market_data_message.get("best_5_buy_data") or []
            best_5_sell_levels = market_data_message.get("best_5_sell_data") or []
            if ANGEL_BID_ASK_IS_SWAPPED:
                best_5_buy_levels, best_5_sell_levels = best_5_sell_levels, best_5_buy_levels

            # Every field divided by 100 MUST be null-guarded.  Angel can
            # send JSON null for any field; dict.get(k, default) only
            # returns default when the key is ABSENT -- an explicit
            # null value returns None, and None / 100.0 raises
            # TypeError, crashing this callback on the SDK's own thread.
            # The `(v or 0)` idiom converts both None and 0 to 0.
            tick_data = {
                "symbol": symbol,
                "timestamp": now,
                "last_traded_price": (market_data_message.get("last_traded_price") or 0) / 100.0,
                "daily_vwap": (market_data_message.get("average_traded_price") or 0) / 100.0,
                "open_price": (market_data_message.get("open_price_of_the_day") or 0) / 100.0,
                "previous_close_price": (market_data_message.get("closed_price") or 0) / 100.0,
                "cumulative_day_volume": int(market_data_message.get("volume_trade_for_the_day") or 0),
                "last_traded_quantity": int(market_data_message.get("last_traded_quantity") or 0),
                "total_buy_quantity": int(market_data_message.get("total_buy_quantity") or 0),
                "total_sell_quantity": int(market_data_message.get("total_sell_quantity") or 0),
                # Nested depth null-safety -- .get("price", 0) alone is
                # NOT sufficient here; it only helps when the key is
                # missing, not when it's explicitly null.  This is a
                # distinct spot from the top-level fields above.
                "best_bid_price": (
                    ((best_5_buy_levels[0].get("price") or 0) / 100.0) if best_5_buy_levels else 0.0
                ),
                "best_ask_price": (
                    ((best_5_sell_levels[0].get("price") or 0) / 100.0) if best_5_sell_levels else 0.0
                ),
            }

            tick_publisher_socket.send_string(json.dumps(tick_data))
            stats_counter["ticks_published"] += 1
        except Exception as callback_error:
            log_line(
                "A",
                f"on_data callback error (dropped tick): {callback_error}\n{traceback.format_exc()}",
            )

    return on_data_callback


def start_tick_starvation_watchdog(last_tick_received_at):
    """
    A "zombie" half-open TCP connection leaves connect() never returning
    -- the process stays fully alive to the OS forever, invisible to the
    launcher's process.is_alive() check.  Force-exit if no tick arrives
    for TICK_STARVATION_WATCHDOG_SECONDS during MARKET HOURS.

    The market-hours gate is load-bearing, NOT optional: without it, this
    watchdog misfires every night and weekend (zero ticks for hours is
    normal), forcing pointless restarts that will trip the launcher's
    crash-loop breaker and shut down the ENTIRE system -- a far worse
    outcome than the zombie-connection bug this exists to fix.
    """

    def watchdog_loop():
        while True:
            time.sleep(15)
            if not is_within_trading_hours(time.time()):
                continue
            latest_tick_at = last_tick_received_at["timestamp"]
            if latest_tick_at <= 0:
                continue    # market hours but haven't seen ANY tick yet -- give it time
            silence_seconds = time.time() - latest_tick_at
            if silence_seconds > TICK_STARVATION_WATCHDOG_SECONDS:
                log_line(
                    "A",
                    f"tick starvation: no tick for {silence_seconds:.1f}s during market hours; planned exit",
                )
                # os._exit (not sys.exit) because there is no orderly
                # code path to unwind through while connect() blocks the
                # only thread.  The launcher's respawn IS the recovery.
                os._exit(EXIT_CODE_PLANNED_RESTART)

    thread = threading.Thread(
        target=watchdog_loop,
        name="tick-starvation-watchdog",
        daemon=True,
    )
    thread.start()
    return thread


def start_jwt_refresh_timer():
    """
    Angel JWT expires ~24-28h.  Schedule a planned restart before then
    -- via os._exit, NOT sys.exit or graceful return, because connect()
    blocks the only thread.  Launcher respawn IS the recovery, exactly
    as with the watchdog case.
    """

    def scheduled_planned_exit():
        log_line("A", f"scheduled planned restart after {AUTO_RESTART_AFTER_HOURS}h (JWT refresh)")
        os._exit(EXIT_CODE_PLANNED_RESTART)

    delay_seconds = AUTO_RESTART_AFTER_HOURS * 3600
    timer = threading.Timer(delay_seconds, scheduled_planned_exit)
    timer.daemon = True
    timer.start()
    return timer


def process_a_data_factory_entry_point():
    """
    Process A entrypoint: Angel WebSocket -> ZMQ tick PUB.

    Owns this process's only thread and lets SmartWebSocketV2.connect()
    block it.  Signal handlers call close_connection() to unblock;
    there is NO polling loop below connect() -- that pattern never runs
    since connect() never returns control on its own.
    """
    log_line("A", f"process starting, universe={TRADING_UNIVERSE}")

    # Lazy imports (see comment on process_b/process_c entrypoints).
    try:
        import redis as redis_sync
        import zmq
        from SmartApi.smartWebSocketV2 import SmartWebSocketV2
    except ImportError as import_error:
        log_line("A", f"FATAL config: required package missing: {import_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    # Fresh zmq.Context per process -- MUST never share/fork across
    # processes to avoid inherited socket state.
    zmq_context = zmq.Context()
    tick_publisher_socket = zmq_context.socket(zmq.PUB)
    tick_publisher_socket.setsockopt(zmq.SNDHWM, ZMQ_HIGH_WATER_MARK)
    tick_publisher_socket.setsockopt(zmq.LINGER, 0)   # MUST set before close in shutdown
    tick_publisher_socket.bind(TICK_STREAM_IPC_ENDPOINT)

    # Redis (synchronous is fine for Process A).
    try:
        redis_client = redis_sync.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_keepalive=True,
            health_check_interval=30,
        )
        redis_client.ping()
    except Exception as redis_error:
        log_line("A", f"FATAL config: Redis unreachable at {REDIS_URL}: {redis_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    start_heartbeat_thread(
        redis_client, REDIS_KEY_HEARTBEAT_PROCESS_A, "A", PROCESS_HEARTBEAT_TTL_SECONDS
    )

    # Data-flow heartbeat backup thread -- see spec section 6.5.  The
    # in-callback throttled write is the primary; this is the safety net
    # for the case where the SDK thread is briefly stalled/blocked.
    def data_flow_heartbeat_backup_loop():
        while True:
            try:
                redis_client.setex(
                    REDIS_KEY_HEARTBEAT_DATA_FLOW,
                    DATA_FLOW_HEARTBEAT_TTL_SECONDS,
                    str(time.time()),
                )
            except Exception as write_error:
                log_line("A", f"data-flow heartbeat backup failed: {write_error}")
            time.sleep(HEARTBEAT_WRITE_INTERVAL_SECONDS)

    threading.Thread(
        target=data_flow_heartbeat_backup_loop,
        name="data-flow-heartbeat-backup",
        daemon=True,
    ).start()

    # Scrip master + symbol resolution.
    try:
        scrip_master_entries = download_scrip_master_with_retry()
    except Exception as scrip_master_error:
        # Retry has already run 4x with exponential backoff.  Treat
        # exhaustion as a regular (retryable) process crash -- launcher
        # respawns; if it keeps failing the crash-loop breaker trips.
        # NOT fatal-config: a persistent network outage will self-heal.
        log_line("A", f"scrip master unreachable after retries: {scrip_master_error}")
        sys.exit(1)

    symbol_to_token_lookup = build_symbol_to_token_lookup(scrip_master_entries, TRADING_UNIVERSE)
    resolved_symbols = sorted(symbol_to_token_lookup.keys())
    if not resolved_symbols:
        log_line(
            "A",
            f"FATAL config: no universe symbols resolved from scrip master (universe={TRADING_UNIVERSE})",
        )
        os._exit(EXIT_CODE_FATAL_CONFIG)
    unresolved = sorted(set(TRADING_UNIVERSE) - set(resolved_symbols))
    if unresolved:
        log_line("A", f"WARNING: unresolved symbols dropped from universe: {unresolved}")
    log_line("A", f"resolved {len(resolved_symbols)}/{len(TRADING_UNIVERSE)} symbols: {resolved_symbols}")

    token_to_symbol = {entry["token"]: base for base, entry in symbol_to_token_lookup.items()}

    # Angel login (FATAL_CONFIG on any failure)
    auth_token, feed_token = login_to_angel_or_fatal_exit()

    # Shared mutable state for callbacks/threads.
    last_tick_received_at = {"timestamp": 0.0}
    last_data_flow_heartbeat_written_at = {"timestamp": 0.0}
    stats_counter = {"ticks_published": 0}

    # WebSocket client
    websocket_client = SmartWebSocketV2(auth_token, ANGEL_API_KEY, ANGEL_CLIENT_CODE, feed_token)

    def on_open_callback(_ws):
        # exchangeType 1 = NSE_CM; mode 3 = snap-quote (includes depth)
        token_list_payload = [
            {
                "exchangeType": 1,
                "tokens": [entry["token"] for entry in symbol_to_token_lookup.values()],
            }
        ]
        correlation_id = "alpha_decay_lite"
        try:
            websocket_client.subscribe(correlation_id, 3, token_list_payload)
            log_line("A", f"subscribed {len(resolved_symbols)} tokens in mode 3 (snap-quote)")
        except Exception as subscribe_error:
            log_line("A", f"subscribe failed: {subscribe_error}")

    def on_error_callback(_ws, websocket_error):
        log_line("A", f"websocket error: {websocket_error}")

    def on_close_callback(_ws):
        log_line("A", "websocket closed")

    websocket_client.on_open = on_open_callback
    websocket_client.on_data = build_on_data_callback(
        tick_publisher_socket,
        last_tick_received_at,
        last_data_flow_heartbeat_written_at,
        redis_client,
        token_to_symbol,
        stats_counter,
    )
    websocket_client.on_error = on_error_callback
    websocket_client.on_close = on_close_callback

    # Background threads: watchdog + JWT-refresh timer + stats printer
    start_tick_starvation_watchdog(last_tick_received_at)
    start_jwt_refresh_timer()

    def stats_printer_loop():
        previous_total = 0
        while True:
            time.sleep(STATS_PRINT_INTERVAL_SECONDS)
            current_total = stats_counter["ticks_published"]
            log_line(
                "A",
                f"stats: ticks_published_total={current_total} "
                f"delta_last_{STATS_PRINT_INTERVAL_SECONDS}s={current_total - previous_total}",
            )
            previous_total = current_total

    threading.Thread(target=stats_printer_loop, name="stats-A", daemon=True).start()

    # Shutdown handlers -- MUST call close_connection() to unblock the
    # blocking connect() below.  A `while not stop_requested: sleep(1)`
    # placed after connect() would never run: connect() never returns
    # control back to this thread on its own.
    def handle_stop_signal(_signum, _frame):
        log_line("A", "shutdown signal received; closing websocket to unblock connect()")
        try:
            websocket_client.close_connection()
        except Exception as close_error:
            log_line("A", f"close_connection error during shutdown: {close_error}")

    signal.signal(signal.SIGTERM, handle_stop_signal)
    signal.signal(signal.SIGINT, handle_stop_signal)

    log_line("A", "entering websocket_client.connect() (blocking)")
    try:
        websocket_client.connect()
    except Exception as connect_error:
        log_line("A", f"connect() raised: {connect_error}\n{traceback.format_exc()}")

    # ------------------------------------------------------------------
    # Everything below runs ONLY after connect() returns (i.e. after a
    # shutdown signal called close_connection(), or the SDK gave up).
    # ZMQ teardown: LINGER already set to 0, so close won't block; close
    # every socket BEFORE calling context.term() to avoid the term-hang.
    # ------------------------------------------------------------------
    log_line("A", "connect() returned; tearing down ZMQ")
    try:
        tick_publisher_socket.close()
    except Exception as socket_close_error:
        log_line("A", f"tick_publisher_socket close error: {socket_close_error}")
    try:
        zmq_context.term()
    except Exception as context_term_error:
        log_line("A", f"zmq_context term error: {context_term_error}")
    log_line("A", "clean exit")



# ==========================================================================
# Section 7: The 9 Calculators + score combination + tick-loop helpers
# ==========================================================================

# --------------------------------------------------------------------------
# Calculator #1 -- VWAP distance
# --------------------------------------------------------------------------
def calculate_vwap_distance(tick_data):
    daily_vwap = tick_data.get("daily_vwap", 0.0)
    last_traded_price = tick_data.get("last_traded_price", 0.0)
    if not daily_vwap or not last_traded_price:
        return 0.0
    percent_distance = (last_traded_price - daily_vwap) / daily_vwap * 100.0
    return clip(percent_distance * 5.0, -2.0, 2.0)


# --------------------------------------------------------------------------
# Calculator #2 -- Relative Volume (RVOL)
# --------------------------------------------------------------------------
def calculate_relative_volume(symbol_state):
    """
    Compares the last 60s of volume against a per-minute baseline from
    the preceding 19 minutes (up to whatever ELAPSED baseline actually
    exists).

    MUST NOT hardcode the divisor as 19.0.  At 5-6 minutes elapsed,
    dividing a small accumulated baseline by a fixed 19.0 understates
    baseline_volume_per_minute by ~3-4x, inflating RVOL by the same
    factor -- verified: at 5 minutes of perfectly steady non-spiking
    volume, the fixed-divisor version reported RVOL=4.75 where the true
    value is 1.00, which spuriously satisfies MOMENTUM's rvol >= 1.5
    gate on ordinary volume.
    """
    twenty_minute_window = symbol_state.volume_sum_last_20_minutes
    sixty_second_window = symbol_state.volume_sum_last_60_seconds

    if twenty_minute_window.span_seconds() < RVOL_WARMUP_SECONDS:
        return 1.0  # neutral during warmup

    # The most recent 60s is explicitly excluded from the baseline to
    # avoid self-inclusion bias (the current spike shouldn't inflate its
    # own baseline).
    baseline_volume_sum = max(
        twenty_minute_window.running_sum - sixty_second_window.running_sum, 0.0
    )
    elapsed_baseline_minutes = max(1.0, (twenty_minute_window.span_seconds() - 60) / 60.0)
    baseline_minutes = min(19.0, elapsed_baseline_minutes)
    baseline_volume_per_minute = baseline_volume_sum / baseline_minutes
    return sixty_second_window.running_sum / max(baseline_volume_per_minute, 1.0)


# --------------------------------------------------------------------------
# Calculator #3 -- Aggressive buy pressure (rolling 30s window)
# --------------------------------------------------------------------------
def calculate_aggressive_buy_pressure(symbol_state):
    """
    Uses the rolling 30-second aggressive-signed-volume / -absolute-volume
    windows, NOT a single tick's classification.  A single-tick signal
    is far too noisy on its own.
    """
    gross_aggressive_volume = symbol_state.aggressive_absolute_volume_30s.running_sum
    if gross_aggressive_volume < 100:
        return 0.0
    net_aggressive_volume = symbol_state.aggressive_signed_volume_30s.running_sum
    return clip(net_aggressive_volume / gross_aggressive_volume * 2.0, -2.0, 2.0)


# --------------------------------------------------------------------------
# Calculator #4 -- Absorption (symmetric, trade-classified)
# --------------------------------------------------------------------------
def calculate_absorption(symbol_state, tick_data):
    """
    Detects heavy aggressive flow being absorbed at a flat price.

    Heavy net SELL absorbed with price staying flat -> BULLISH (a buyer
    is sitting on the offer soaking up sell-side aggression).  Heavy net
    BUY absorbed -> BEARISH (a seller trap).
    """
    last_traded_price = tick_data.get("last_traded_price", 0.0)
    price_history = symbol_state.last_traded_price_history_30s

    if len(price_history) < 5 or not last_traded_price:
        return 0.0

    prices_only = [price for _, price in price_history]
    max_price_in_window = max(prices_only)
    min_price_in_window = min(prices_only)
    price_range_ratio = (max_price_in_window - min_price_in_window) / last_traded_price
    if price_range_ratio > 0.001:
        return 0.0    # price not flat enough to call absorption

    if symbol_state.aggressive_signed_volume_30s.span_seconds() < 10:
        return 0.0    # not enough aggressive-flow history

    gross_aggressive_volume = symbol_state.aggressive_absolute_volume_30s.running_sum
    if gross_aggressive_volume < 100:
        return 0.0

    net_to_gross_ratio = (
        symbol_state.aggressive_signed_volume_30s.running_sum / gross_aggressive_volume
    )
    if net_to_gross_ratio < -0.4:
        return 1.5    # heavy net SELL absorbed, flat price -> BULLISH
    if net_to_gross_ratio > 0.4:
        return -1.5   # heavy net BUY absorbed, flat price -> BEARISH trap
    return 0.0


# --------------------------------------------------------------------------
# Calculator #5 -- Book imbalance
# --------------------------------------------------------------------------
def calculate_book_imbalance(tick_data):
    total_buy_quantity = tick_data.get("total_buy_quantity", 0)
    total_sell_quantity = tick_data.get("total_sell_quantity", 0)
    combined_quantity = total_buy_quantity + total_sell_quantity
    if not combined_quantity:
        return 0.0
    return clip(
        (total_buy_quantity - total_sell_quantity) / combined_quantity * 2.0,
        -2.0,
        2.0,
    )


# --------------------------------------------------------------------------
# Calculator #6 -- Spread ratio (filter, gates composite to 0)
# --------------------------------------------------------------------------
def calculate_spread_ratio(tick_data):
    """
    Returns 1.0 (definitely-too-wide) when quote data is missing --
    fail SAFE (gate the score to 0), NOT fail open.
    """
    last_traded_price = tick_data.get("last_traded_price", 0.0)
    best_bid_price = tick_data.get("best_bid_price", 0.0)
    best_ask_price = tick_data.get("best_ask_price", 0.0)
    if last_traded_price and best_bid_price and best_ask_price:
        return (best_ask_price - best_bid_price) / last_traded_price
    return 1.0


# --------------------------------------------------------------------------
# Calculator #7 -- Gap-fade: TWO functions (entry-gate vs. unrestricted metric)
# --------------------------------------------------------------------------
def calculate_gap_fade_unrestricted(tick_data):
    """
    The core gap-fade formula with NO time gating.  Used for:
      - the composite-score path (wrapped by the gated version below);
      - Process C's exit-metric for ALREADY-TRACKED GAP_FADE positions.

    MUST guard on BOTH previous_close_price AND open_price -- otherwise
    (0 - previous_close) / previous_close produces an artificial -100%
    "gap" before the exchange has published an official open, which
    clips to +3.0 and gets treated as a real gap-down signal.
    """
    previous_close_price = tick_data.get("previous_close_price", 0.0)
    open_price = tick_data.get("open_price", 0.0)
    if not previous_close_price or not open_price:
        return 0.0
    gap_percent = (open_price - previous_close_price) / previous_close_price * 100.0
    return clip(-gap_percent, -3.0, 3.0)


def calculate_gap_fade(tick_data):
    """
    ENTRY-only version: returns 0.0 outside the 09:15:00-09:29:59 IST
    window.  This is the one that feeds the composite score and
    determine_signal_modes' GAP_FADE qualification.

    Verified bug this two-function split fixes: using the gated value
    for exits force-exited every open GAP_FADE position at exactly
    9:30:00 daily, since at that moment this function unconditionally
    returns 0.0 which is always <= EXIT_ALERT_SCORE_THRESHOLD, regardless
    of whether the real-world gap has actually closed at all.
    """
    local_time = time.localtime(tick_data["timestamp"])
    if not (local_time.tm_hour == 9 and 15 <= local_time.tm_min < 30):
        return 0.0
    return calculate_gap_fade_unrestricted(tick_data)


# --------------------------------------------------------------------------
# Calculator #8 -- Session weight
# --------------------------------------------------------------------------
def calculate_session_weight(tick_data):
    """
    OPEN_VOL (1.2) MUST start at 09:15, NOT 09:00.  09:00-09:14 is NSE's
    pre-open session, not continuous trading; including it gave pre-open
    ticks the same 1.2x boost as genuine post-open ticks.
    """
    local_time = time.localtime(tick_data["timestamp"])
    hour = local_time.tm_hour
    minute = local_time.tm_min
    if hour == 9 and 15 <= minute < 45:
        return 1.2          # OPEN_VOL
    if (hour == 14 and minute >= 45) or (hour == 15 and minute <= 30):
        return 1.1          # CLOSE_HOUR
    return 0.8              # MID_QUIET (also covers pre-open and after-hours)


# --------------------------------------------------------------------------
# Composite feature score -- combines calculators #1-#8 into a single
# score in [-10, +10] plus the auxiliary values Process C needs.
# --------------------------------------------------------------------------
def compute_feature_score(symbol_state, tick_data):
    """
    Returns a 4-tuple:
      (composite_score, relative_volume,
       gap_fade_raw_score,               # ENTRY-gated (used by mode qualifier)
       gap_fade_raw_score_unrestricted)  # ALWAYS on (used by exit metric)

    The unrestricted gap-fade value is preserved through the spread
    filter (unlike the composite/gated-gap) because Process C's exit
    logic needs it for tracked GAP_FADE positions -- see calculator #7
    docstring and section 8 exit-alert direction.

    relative_volume is also preserved through the spread filter because
    it is an independent downstream gate for MOMENTUM/MEAN_REVERSION
    mode qualification.
    """
    spread_ratio = calculate_spread_ratio(tick_data)
    relative_volume = calculate_relative_volume(symbol_state)
    gap_fade_raw_score_unrestricted = calculate_gap_fade_unrestricted(tick_data)

    if spread_ratio > SPREAD_RATIO_MAX:
        return (0.0, relative_volume, 0.0, gap_fade_raw_score_unrestricted)

    vwap_distance_score = calculate_vwap_distance(tick_data)
    aggressive_buy_score = calculate_aggressive_buy_pressure(symbol_state)
    absorption_score = calculate_absorption(symbol_state, tick_data)
    book_imbalance_score = calculate_book_imbalance(tick_data)
    gap_fade_raw_score = calculate_gap_fade(tick_data)          # ENTRY-gated
    session_weight = calculate_session_weight(tick_data)

    if aggressive_buy_score * absorption_score >= 0:
        # Same sign (or one is zero) -> dampen redundancy so a
        # concurring absorption reading doesn't fully double-count with
        # aggressive-buy pressure pointing the same way.
        combined_flow_score = (
            max(aggressive_buy_score, absorption_score)
            + 0.4 * min(aggressive_buy_score, absorption_score)
        )
    else:
        # Opposite signs -> additive net pressure (they partly cancel).
        combined_flow_score = aggressive_buy_score + absorption_score

    composite_score = clip(
        session_weight
        * (
            2.0 * vwap_distance_score
            + 1.5 * combined_flow_score
            + 1.5 * book_imbalance_score
            + 1.0 * gap_fade_raw_score
        ),
        -10.0,
        10.0,
    )
    return (
        composite_score,
        relative_volume,
        gap_fade_raw_score,
        gap_fade_raw_score_unrestricted,
    )


# --------------------------------------------------------------------------
# Tick-loop helper: cumulative-volume watermark
# --------------------------------------------------------------------------
def compute_delta_volume_and_update_watermark(symbol_state, current_cumulative_volume):
    """
    Distinguish two DIFFERENT real causes of a lower-than-watermark
    cumulative-volume reading -- they need OPPOSITE handling:

      (a) Out-of-order / delayed packet (small drop, bounded by a few
          seconds of plausible trading volume): MUST reject
          (delta = 0, watermark UNCHANGED).  Applying the update anyway
          corrupts the watermark downward and double-counts volume on
          the next in-order tick.

      (b) Genuine broker-side counter reset (a large drop -- some broker
          backends occasionally reset a symbol's cumulative counter
          mid-day): MUST rebase (delta = 0, watermark set to the new
          clamped-non-negative value).  Handling this the same as (a)
          would permanently mute the symbol's volume-derived signals
          for the rest of the day, since the counter would need to
          climb back past its old high-water mark before any future
          tick passed the >= check.

    Threshold: >50% drop of the current watermark -> case (b).
    """
    if symbol_state.last_cumulative_volume < 0:
        # First tick ever for this symbol: seed watermark; do NOT count
        # the whole day's cumulative volume as one instantaneous spike.
        symbol_state.last_cumulative_volume = current_cumulative_volume
        return 0

    if current_cumulative_volume >= symbol_state.last_cumulative_volume:
        delta_volume = current_cumulative_volume - symbol_state.last_cumulative_volume
        symbol_state.last_cumulative_volume = current_cumulative_volume
        return delta_volume

    # Lower than watermark: is this (a) or (b)?
    drop_amount = symbol_state.last_cumulative_volume - current_cumulative_volume
    reset_threshold = symbol_state.last_cumulative_volume * RESET_DROP_FRACTION_THRESHOLD
    looks_like_a_reset = (
        symbol_state.last_cumulative_volume > 0 and drop_amount > reset_threshold
    )
    if looks_like_a_reset:
        # Clamp to >= 0: a malformed/negative cumulative_day_volume
        # rebasing the watermark to a negative value would make the
        # NEXT tick's `< 0` check above misfire as "first tick ever"
        # again, replaying the whole seeding path.
        symbol_state.last_cumulative_volume = max(current_cumulative_volume, 0)
    # Both (a) reject and (b) rebase: this tick contributes 0 volume.
    return 0


# --------------------------------------------------------------------------
# Tick-loop helper: classify a delta-volume as buy/sell/neutral aggressor
# and feed the two 30s aggressive volume windows.
# --------------------------------------------------------------------------
def classify_and_add_aggressive_trade(
    symbol_state,
    current_timestamp,
    delta_volume,
    last_traded_price,
    best_bid_price,
    best_ask_price,
):
    """
    Bid/ask-touch heuristic: a trade at-or-above the ask is buy-aggressor,
    at-or-below the bid is sell-aggressor, in-between is neutral (no
    aggressor identified) and contributes NOTHING to either aggressive
    window -- so absorption/aggressive-buy-pressure ratios reflect
    genuinely aggressive flow only.

    MUST always call .add() on BOTH windows even when the contribution
    is 0 -- eviction only runs inside .add(), so skipping it during
    quiet stretches leaves stale samples counted as "the last 30s".
    """
    signed_contribution = 0.0
    if (
        delta_volume > 0
        and last_traded_price
        and best_bid_price
        and best_ask_price
    ):
        if last_traded_price >= best_ask_price:
            signed_contribution = float(delta_volume)
        elif last_traded_price <= best_bid_price:
            signed_contribution = -float(delta_volume)
        # else: between-touch trade, no aggressor identified -> 0.0
    absolute_contribution = abs(signed_contribution)
    symbol_state.aggressive_signed_volume_30s.add(current_timestamp, signed_contribution)
    symbol_state.aggressive_absolute_volume_30s.add(current_timestamp, absolute_contribution)


# --------------------------------------------------------------------------
# Calculator #9 -- EMA smoother + peak amplitude.  Semantically the last
# step of the tick-loop pipeline (NOT a public "calculate_X" callable);
# factored out here for readability but MUST be called exactly once per
# processed tick, AFTER compute_feature_score.
# --------------------------------------------------------------------------
def update_ema_and_peak_amplitude(symbol_state, raw_composite_score, current_tick_timestamp):
    """
    Peak seed rule (verified fix): on the very first tick ever, peak
    MUST start at 0.0, NOT abs(raw_composite_score).  Market-open ticks
    are frequently anomalous (illiquid opening quote, stale first
    snap-quote); peak is broadcast directly in every Telegram alert as
    if it reflects sustained momentum, so seeding it from a single
    unsmoothed outlier lets one bad opening tick (e.g. spurious +10.0)
    misrepresent peak for over a minute after the smoothed score has
    already normalized.

    Timestamp-forward-only rule: last_tick_timestamp MUST only ever move
    forward.  An out-of-order tick with an earlier timestamp, if allowed
    to regress this field, causes the NEXT in-order tick's delta_time
    to be overstated, distorting both the EMA alpha and the peak decay
    factor (traced: ts=5, out-of-order ts=3, next ts=6 without the max()
    guard would compute delta_time = 6-3 = 3 instead of the correct
    6-5 = 1).
    """
    if symbol_state.last_tick_timestamp == 0:
        symbol_state.smoothed_ema_score = raw_composite_score
        symbol_state.peak_score_amplitude = 0.0
    elif current_tick_timestamp > symbol_state.last_tick_timestamp:
        delta_time_seconds = current_tick_timestamp - symbol_state.last_tick_timestamp
        ema_alpha = 1.0 - math.exp(-delta_time_seconds / EMA_TIME_CONSTANT_SECONDS)
        symbol_state.smoothed_ema_score = (
            ema_alpha * raw_composite_score
            + (1.0 - ema_alpha) * symbol_state.smoothed_ema_score
        )
        peak_decay_factor = math.exp(
            -delta_time_seconds * math.log(2) / PEAK_SCORE_HALF_LIFE_SECONDS
        )
        symbol_state.peak_score_amplitude = max(
            symbol_state.peak_score_amplitude * peak_decay_factor,
            abs(symbol_state.smoothed_ema_score),
        )
    # else (same-timestamp batched/duplicate tick, OR strict past):
    # preserve previous smoothed score & peak unchanged -- do NOT touch.

    symbol_state.last_tick_timestamp = max(
        symbol_state.last_tick_timestamp, current_tick_timestamp
    )



# ==========================================================================
# Section 7 (continued): Process B -- Alpha Engine
# ==========================================================================

def handle_tick_in_alpha_engine(
    tick_data,
    symbol_states,
    score_publisher_socket,
    stats,
):
    """
    Called for every tick received from Process A.  Order of operations
    matters -- the volume windows must be updated BEFORE compute_feature_score
    runs (RVOL/absorption/aggressive-buy read from them), and EMA/peak
    must be updated AFTER (they consume the composite score).
    """
    symbol = tick_data.get("symbol")
    if not symbol:
        return
    current_timestamp = tick_data.get("timestamp", time.time())

    # Latency observation (throttled log so a sustained backlog doesn't
    # flood the console).
    latency_ms = (time.time() - current_timestamp) * 1000.0
    if latency_ms > LATENCY_WARNING_MS:
        now_wall = time.time()
        if now_wall - stats["last_latency_warning_at"] >= 5.0:
            log_line(
                "B",
                f"latency high: {latency_ms:.0f}ms tick_ts_lag for {symbol}",
            )
            stats["last_latency_warning_at"] = now_wall

    if symbol not in symbol_states:
        symbol_states[symbol] = SymbolState(symbol)
    symbol_state = symbol_states[symbol]

    # 1. Cumulative-volume watermark advance -- returns the delta_volume
    #    this tick contributes (0 if first tick, or on stale/reset).
    delta_volume = compute_delta_volume_and_update_watermark(
        symbol_state, tick_data.get("cumulative_day_volume", 0)
    )

    # 2. Feed BOTH volume windows on EVERY tick (even with delta_volume=0)
    #    so that eviction runs and stale entries drop off.  MUST NOT
    #    skip this during a quiet stretch (no new trades) -- otherwise
    #    stale samples from minutes ago keep being counted as "the last
    #    N seconds".
    symbol_state.volume_sum_last_60_seconds.add(current_timestamp, float(delta_volume))
    symbol_state.volume_sum_last_20_minutes.add(current_timestamp, float(delta_volume))

    # 3. Feed the 30s aggressive-volume windows (classify + always .add).
    last_traded_price = tick_data.get("last_traded_price", 0.0)
    best_bid_price = tick_data.get("best_bid_price", 0.0)
    best_ask_price = tick_data.get("best_ask_price", 0.0)
    classify_and_add_aggressive_trade(
        symbol_state,
        current_timestamp,
        delta_volume,
        last_traded_price,
        best_bid_price,
        best_ask_price,
    )

    # 4. Append price history for the absorption calculator (out-of-order
    #    safe, 30s trim).  Skip if this tick has no price.
    if last_traded_price:
        append_price_history_point(
            symbol_state.last_traded_price_history_30s,
            current_timestamp,
            last_traded_price,
        )
        symbol_state.last_traded_price = last_traded_price

    # 5. Composite feature score (returns 4-tuple; see compute_feature_score).
    (
        raw_composite_score,
        relative_volume,
        gap_fade_raw_score,
        gap_fade_raw_score_unrestricted,
    ) = compute_feature_score(symbol_state, tick_data)

    # 6. EMA + peak update (calculator #9).  Semantically inline; called
    #    once per tick, AFTER compute_feature_score.
    update_ema_and_peak_amplitude(symbol_state, raw_composite_score, current_timestamp)

    stats["ticks_processed"] += 1

    # 7. Publish the score message.  We send everything Process C
    #    reasonably needs so it never has to reach back into per-symbol
    #    state (it holds none of its own).  In particular:
    #      - "score" is the SMOOTHED value that gates entry decisions
    #      - "gap" is the ENTRY-gated gap (for mode qualification)
    #      - "gap_unrestricted" is the ALWAYS-ON gap (for tracked-position
    #        exit decisions -- see spec §7 calc #7 and §8 exit direction)
    score_message = {
        "symbol": symbol,
        "timestamp": current_timestamp,
        "score": symbol_state.smoothed_ema_score,
        "raw_composite": raw_composite_score,
        "peak": symbol_state.peak_score_amplitude,
        "rvol": relative_volume,
        "gap": gap_fade_raw_score,
        "gap_unrestricted": gap_fade_raw_score_unrestricted,
        "last_traded_price": symbol_state.last_traded_price,
    }
    try:
        score_publisher_socket.send_string(json.dumps(score_message))
        stats["scores_published"] += 1
    except Exception as publish_error:
        log_line("B", f"score publish failed for {symbol}: {publish_error}")


def process_b_alpha_engine_entry_point():
    """
    Process B entrypoint: ZMQ SUB (ticks) + PUB (scores).  Runs a
    poll-with-timeout loop -- MUST NOT use a plain blocking
    recv_multipart(), because that would never reach the stats
    printer or the stop-signal check while upstream is quiet (market
    closed, Process A down), making a genuine crash indistinguishable
    from expected silence.  See spec section 10.
    """
    log_line("B", "process starting")

    try:
        import redis as redis_sync
        import zmq
    except ImportError as import_error:
        log_line("B", f"FATAL config: required package missing: {import_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    # Fresh ZMQ context per process -- MUST never share/fork.
    zmq_context = zmq.Context()

    tick_subscriber_socket = zmq_context.socket(zmq.SUB)
    tick_subscriber_socket.setsockopt(zmq.RCVHWM, ZMQ_HIGH_WATER_MARK)
    tick_subscriber_socket.setsockopt(zmq.LINGER, 0)
    tick_subscriber_socket.setsockopt_string(zmq.SUBSCRIBE, "")   # accept all
    tick_subscriber_socket.connect(TICK_STREAM_IPC_ENDPOINT)

    score_publisher_socket = zmq_context.socket(zmq.PUB)
    score_publisher_socket.setsockopt(zmq.SNDHWM, ZMQ_HIGH_WATER_MARK)
    score_publisher_socket.setsockopt(zmq.LINGER, 0)
    score_publisher_socket.bind(SCORE_STREAM_IPC_ENDPOINT)

    poller = zmq.Poller()
    poller.register(tick_subscriber_socket, zmq.POLLIN)

    # Redis (heartbeats only)
    try:
        redis_client = redis_sync.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_keepalive=True,
            health_check_interval=30,
        )
        redis_client.ping()
    except Exception as redis_error:
        log_line("B", f"FATAL config: Redis unreachable at {REDIS_URL}: {redis_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    start_heartbeat_thread(
        redis_client, REDIS_KEY_HEARTBEAT_PROCESS_B, "B", PROCESS_HEARTBEAT_TTL_SECONDS
    )

    # Per-symbol state (in-process, reset on any Process B restart --
    # see spec section 12 accepted trade-off).
    symbol_states = {}

    # Stop flag toggled by SIGTERM/SIGINT.  MUST register handlers so
    # process.terminate() from the launcher unblocks the poll and lets
    # this function's finally-block run its ZMQ teardown.
    stop_requested = threading.Event()

    def handle_stop_signal(_signum, _frame):
        log_line("B", "shutdown signal received")
        stop_requested.set()

    signal.signal(signal.SIGTERM, handle_stop_signal)
    signal.signal(signal.SIGINT, handle_stop_signal)

    stats = {
        "ticks_received": 0,
        "ticks_processed": 0,
        "scores_published": 0,
        "last_latency_warning_at": 0.0,
    }
    stats_last_printed_at = time.time()

    log_line(
        "B",
        f"listening for ticks on {TICK_STREAM_IPC_ENDPOINT}, "
        f"publishing scores on {SCORE_STREAM_IPC_ENDPOINT}",
    )

    try:
        while not stop_requested.is_set():
            events = dict(poller.poll(timeout=TICK_POLL_TIMEOUT_MILLISECONDS))

            if tick_subscriber_socket in events:
                # Drain everything currently available in one shot to
                # avoid poll-syscall overhead per tick.  At the target
                # 1-2k ticks/sec aggregate this loop stays milliseconds.
                while True:
                    try:
                        raw_message = tick_subscriber_socket.recv_string(flags=zmq.NOBLOCK)
                    except zmq.Again:
                        break
                    stats["ticks_received"] += 1
                    try:
                        tick_data = json.loads(raw_message)
                    except json.JSONDecodeError as decode_error:
                        log_line("B", f"malformed tick JSON dropped: {decode_error}")
                        continue
                    try:
                        handle_tick_in_alpha_engine(
                            tick_data,
                            symbol_states,
                            score_publisher_socket,
                            stats,
                        )
                    except Exception as tick_processing_error:
                        log_line(
                            "B",
                            f"tick processing error for {tick_data.get('symbol', '?')}: "
                            f"{tick_processing_error}\n{traceback.format_exc()}",
                        )

            # Periodic stats print, checked even during quiet stretches
            # thanks to the poll timeout (see spec section 10 rationale).
            now = time.time()
            if now - stats_last_printed_at >= STATS_PRINT_INTERVAL_SECONDS:
                log_line(
                    "B",
                    f"stats: received={stats['ticks_received']} "
                    f"processed={stats['ticks_processed']} "
                    f"published={stats['scores_published']} "
                    f"symbols={len(symbol_states)}",
                )
                stats_last_printed_at = now
    finally:
        # ZMQ teardown -- LINGER already 0 on both sockets.
        log_line("B", "shutdown: tearing down ZMQ")
        for socket in (tick_subscriber_socket, score_publisher_socket):
            try:
                socket.close()
            except Exception as socket_close_error:
                log_line("B", f"socket close error: {socket_close_error}")
        try:
            zmq_context.term()
        except Exception as context_term_error:
            log_line("B", f"zmq_context term error: {context_term_error}")
        log_line("B", "clean exit")



# ==========================================================================
# Section 8: Process C -- Broadcaster + Telegram Bot
# ==========================================================================

# --------------------------------------------------------------------------
# Signal-mode qualification
# --------------------------------------------------------------------------
def determine_signal_modes(composite_score, relative_volume, gap_fade_raw_score=0.0):
    """
    Return the LIST of qualifying modes for this score (possibly empty,
    possibly containing multiple modes).  NEVER return a single mode --
    two verified bugs this exact shape fixes:

    (1) GAP_FADE must NOT short-circuit and take priority.  An earlier
        version returned early on GAP_FADE match, discarding a
        simultaneously-strong MOMENTUM signal (verified: score=9.5,
        rvol=5.0, gap=2.1 dropped MOMENTUM entirely).  Since GAP_FADE
        is computed independently of the composite score it can
        legitimately co-occur with either other mode.

    (2) No upper bound on MEAN_REVERSION's absolute_score check.  A
        version with `elif 3 <= absolute_score < 8` created a dead zone
        where a strong price move (score=9.5) on low volume (rvol=1.2)
        matched NEITHER branch -- MOMENTUM failed on volume gate,
        MEAN_REVERSION failed on artificial < 8 upper bound -- and the
        signal was silently dropped.  The `elif` alone already makes
        MOMENTUM and MEAN_REVERSION mutually exclusive; no artificial
        extra score-based restriction on the fallback.
    """
    qualifying_modes = []
    if abs(gap_fade_raw_score) >= 2.0:
        qualifying_modes.append("GAP_FADE")
    absolute_score = abs(composite_score)
    if absolute_score >= 8 and relative_volume >= 1.5:
        qualifying_modes.append("MOMENTUM")
    elif absolute_score >= 3 and relative_volume < 2.0:
        qualifying_modes.append("MEAN_REVERSION")
    return qualifying_modes


def determine_entry_direction(mode, composite_score, gap_fade_raw_score_unrestricted):
    """
    - MOMENTUM: with-trend.  Positive composite = bullish reading = LONG.
    - MEAN_REVERSION: counter-trend.  Positive composite = overextended
      up = SHORT (bet on reversion).
    - GAP_FADE: direction comes from the gap's OWN sign, which can
      legitimately differ from the composite score's sign -- this is
      exactly why GAP_FADE needs its own exit metric.  gap_fade_raw is
      `-gap_percent` (see calculator #7); a gap UP produces a negative
      gap_fade value -> SHORT to fade the gap; gap DOWN -> LONG.
    """
    if mode == "GAP_FADE":
        return "LONG" if gap_fade_raw_score_unrestricted > 0 else "SHORT"
    if mode == "MEAN_REVERSION":
        return "SHORT" if composite_score > 0 else "LONG"
    # MOMENTUM (default)
    return "LONG" if composite_score > 0 else "SHORT"


# --------------------------------------------------------------------------
# Suppression / kill-switch evaluator (async, ~1s cached)
# --------------------------------------------------------------------------
class AsyncSuppressionEvaluator:
    """
    Layers 1-3 of the 5-layer suppression stack (layer 4 spread-filter
    is enforced in Process B by gating composite_score to 0; layer 5
    per-(symbol,mode) cooldown is enforced inline in maybe_send_entry_alert).

    Redis mute value MUST be compared with exact string equality `== "1"`,
    NEVER bool(value).  Redis returns strings; bool("0") is True, so a
    "not muted" flag written as the string "0" would be treated as MUTED
    -- the opposite of intended.

    Redis-down MUST count as suppression, NOT fail-open.  If Redis is
    down we cannot check ANY of layers 1/2/3 (all depend on Redis); the
    kill switch must fail SAFE.
    """

    __slots__ = ("redis_client", "mute_file_path", "_cache_result", "_cache_timestamp")

    def __init__(self, redis_client_async, mute_file_path):
        self.redis_client = redis_client_async
        self.mute_file_path = mute_file_path
        self._cache_result = (False, None)
        self._cache_timestamp = 0.0

    async def check(self):
        now = time.time()
        if now - self._cache_timestamp < MUTE_STATUS_CACHE_SECONDS:
            return self._cache_result

        try:
            has_data_flow = await self.redis_client.exists(REDIS_KEY_HEARTBEAT_DATA_FLOW)
            if not has_data_flow:
                self._cache_result = (True, "no_data")
                self._cache_timestamp = now
                return self._cache_result

            has_engine_alive = await self.redis_client.exists(REDIS_KEY_HEARTBEAT_PROCESS_B)
            if not has_engine_alive:
                self._cache_result = (True, "engine_dead")
                self._cache_timestamp = now
                return self._cache_result

            redis_mute_value = await self.redis_client.get(REDIS_KEY_MUTE_FLAG)
            redis_is_muted = redis_mute_value == "1"    # exact string equality; NOT bool()
            file_is_muted = os.path.exists(self.mute_file_path)
            if redis_is_muted or file_is_muted:
                self._cache_result = (True, "muted")
                self._cache_timestamp = now
                return self._cache_result
        except Exception as suppression_check_error:
            log_line(
                "C",
                f"suppression check raised ({suppression_check_error}); "
                f"failing SAFE (suppressing) as redis_down",
            )
            self._cache_result = (True, "redis_down")
            self._cache_timestamp = now
            return self._cache_result

        self._cache_result = (False, None)
        self._cache_timestamp = now
        return self._cache_result


# --------------------------------------------------------------------------
# Alert text formatting (HTML, safe against Telegram markup injection)
# --------------------------------------------------------------------------
def format_entry_alert_html(pending_record):
    mode = escape_html(str(pending_record.get("mode", "")))
    symbol = escape_html(str(pending_record.get("symbol", "")))
    direction = escape_html(str(pending_record.get("direction", "")))
    price = float(pending_record.get("entry_price", 0.0))
    score = float(pending_record.get("entry_score", 0.0))
    peak = float(pending_record.get("entry_peak", 0.0))
    relative_volume = float(pending_record.get("entry_rvol", 0.0))
    gap_unrestricted = float(pending_record.get("entry_gap_unrestricted", 0.0))
    return (
        f"<b>[{mode}] {symbol} {direction}</b>\n"
        f"Price: {price:.2f}\n"
        f"Score: {score:+.2f} (peak {peak:+.2f})\n"
        f"RVOL: {relative_volume:.2f}x\n"
        f"Gap: {gap_unrestricted:+.2f}%\n"
        f"Time: {escape_html(format_ist_timestamp(pending_record.get('timestamp', time.time())))}"
    )


def format_exit_alert_html(symbol, mode, direction, position_record, current_exit_metric, score_message):
    """
    Displays whichever metric actually decided the exit (gap for
    GAP_FADE, composite score otherwise) -- NOT always the composite
    score, which would show a number unrelated to the real decision on
    a GAP_FADE exit.
    """
    mode_escaped = escape_html(mode)
    symbol_escaped = escape_html(symbol)
    direction_escaped = escape_html(direction)
    now_price = float(score_message.get("last_traded_price", 0.0))
    entry_price = float(position_record.get("entry_price", 0.0))
    metric_label = "gap" if mode == "GAP_FADE" else "score"
    entry_metric = (
        float(position_record.get("entry_gap_unrestricted", 0.0))
        if mode == "GAP_FADE"
        else float(position_record.get("entry_score", 0.0))
    )
    threshold_shown = (
        EXIT_ALERT_SCORE_THRESHOLD if direction == "LONG" else -EXIT_ALERT_SCORE_THRESHOLD
    )
    comparison_str = "&le;" if direction == "LONG" else "&ge;"
    return (
        f"<b>[{mode_escaped}] {symbol_escaped} {direction_escaped} -- EXIT SIGNAL</b>\n"
        f"Entry: {entry_price:.2f} ({metric_label} {entry_metric:+.2f})\n"
        f"Now:   {now_price:.2f} ({metric_label} {current_exit_metric:+.2f})\n"
        f"Reason: {metric_label} {current_exit_metric:+.2f} {comparison_str} {threshold_shown:+.2f}\n"
        f"Time: {escape_html(format_ist_timestamp(time.time()))}"
    )


# --------------------------------------------------------------------------
# Load tracked positions from Redis on startup so a Process C restart
# does not lose in-memory awareness of positions the user has ACK'd.
# --------------------------------------------------------------------------
async def load_tracked_positions_from_redis(redis_client_async):
    tracked_positions = {}
    try:
        async for key in redis_client_async.scan_iter(match="alpha:pos:*", count=200):
            raw = await redis_client_async.get(key)
            if not raw:
                continue
            try:
                record = json.loads(raw)
                position_symbol = record.get("symbol")
                position_mode = record.get("mode")
                if position_symbol and position_mode:
                    tracked_positions[(position_symbol, position_mode)] = record
            except (json.JSONDecodeError, KeyError) as parse_error:
                log_line("C", f"skipping malformed position {key}: {parse_error}")
    except Exception as scan_error:
        log_line("C", f"tracked position load failed: {scan_error}; starting empty")
    return tracked_positions


# --------------------------------------------------------------------------
# Entry-alert generation.  Guards against duplicate entry when a
# position is still tracked (spec section 8: "position held longer than
# its own cooldown window").
# --------------------------------------------------------------------------
async def maybe_send_entry_alert(
    symbol,
    mode,
    direction,
    score_message,
    redis_client_async,
    telegram_bot,
    telegram_chat_id,
    is_telegram_available,
    tracked_positions,
):
    """
    Returns True if an entry alert was actually sent, False otherwise.
    """
    # Guard 1: in-memory tracked position for this (symbol, mode).
    # The entry-cooldown check alone is time-based and has NO awareness
    # of whether a position is still open; a position held past its
    # cooldown would otherwise get a duplicate unsolicited entry alert
    # on the next qualifying tick.
    if (symbol, mode) in tracked_positions:
        return False

    # Belt-and-braces: also check Redis (in case in-memory dict got
    # out of sync with Redis, e.g. across a Process C restart before
    # scan_iter finished).
    try:
        if await redis_client_async.exists(f"alpha:pos:{symbol}:{mode}"):
            return False
    except Exception as exists_check_error:
        log_line("C", f"pos-exists check failed for {symbol}:{mode}: {exists_check_error}")
        return False

    # Guard 2: per-(symbol, mode) entry cooldown via SET NX EX.  Redis
    # itself handles the atomic "set if not exists" check.
    cooldown_seconds = COOLDOWN_SECONDS_BY_MODE.get(mode, 300)
    cooldown_key = f"alpha:cd:{symbol}:{mode}"
    try:
        was_set = await redis_client_async.set(
            cooldown_key, str(time.time()), nx=True, ex=cooldown_seconds
        )
    except Exception as cooldown_set_error:
        log_line("C", f"cooldown set failed for {symbol}:{mode}: {cooldown_set_error}")
        return False
    if not was_set:
        return False    # cooldown still active

    # Build pending record.
    alert_uuid = uuid.uuid4().hex[:12]
    pending_record = {
        "uuid": alert_uuid,
        "symbol": symbol,
        "mode": mode,
        "direction": direction,
        "entry_price": float(score_message.get("last_traded_price", 0.0)),
        "entry_score": float(score_message.get("score", 0.0)),
        "entry_peak": float(score_message.get("peak", 0.0)),
        "entry_rvol": float(score_message.get("rvol", 0.0)),
        "entry_gap_unrestricted": float(score_message.get("gap_unrestricted", 0.0)),
        "timestamp": time.time(),
    }

    try:
        await redis_client_async.setex(
            f"alpha:pending:{alert_uuid}",
            PENDING_ALERT_TTL_SECONDS,
            json.dumps(pending_record),
        )
    except Exception as pending_store_error:
        log_line("C", f"pending record store failed for {alert_uuid}: {pending_store_error}")
        return False

    alert_text = format_entry_alert_html(pending_record)

    if is_telegram_available and telegram_bot is not None:
        try:
            from telegram import InlineKeyboardButton, InlineKeyboardMarkup
            reply_markup = InlineKeyboardMarkup([[
                InlineKeyboardButton("ACK", callback_data=f"A|{alert_uuid}"),
                InlineKeyboardButton("SKIP", callback_data=f"S|{alert_uuid}"),
            ]])
            # Wrap in try/except -- a Telegram outage MUST NOT crash or
            # block Process C.  We already committed the pending record
            # + cooldown; if the send fails the alert is effectively
            # dropped but state remains consistent (next qualifying tick
            # after the cooldown will retry).
            await telegram_bot.send_message(
                chat_id=telegram_chat_id,
                text=alert_text,
                parse_mode="HTML",
                reply_markup=reply_markup,
            )
        except Exception as telegram_send_error:
            log_line(
                "C",
                f"telegram entry-alert send failed for {symbol}:{mode}: {telegram_send_error}",
            )
    else:
        # Stub-print fallback.
        print(f"[TG STUB ENTRY] {alert_text}", flush=True)
    return True


# --------------------------------------------------------------------------
# Exit-alert evaluation.  Direction- AND mode-aware (see spec §8).
# --------------------------------------------------------------------------
async def check_exit_conditions_for_symbol(
    symbol,
    score_message,
    tracked_positions,
    redis_client_async,
    telegram_bot,
    telegram_chat_id,
    is_telegram_available,
):
    """
    Returns the number of exit alerts fired (0 or 1 per mode-per-symbol).
    """
    exits_fired = 0
    # Snapshot the items we care about; button handlers may mutate the
    # dict concurrently on ACK/DONE.
    for (position_symbol, position_mode), position_record in list(tracked_positions.items()):
        if position_symbol != symbol:
            continue

        # Choose exit metric per mode.  MUST use gap_unrestricted for
        # GAP_FADE (see calc #7 rationale: gated value returns 0.0 at
        # 9:30 unconditionally, which would false-exit every open
        # GAP_FADE position at exactly 9:30:00 daily).
        if position_mode == "GAP_FADE":
            current_exit_metric = float(score_message.get("gap_unrestricted", 0.0))
        else:
            current_exit_metric = float(score_message.get("score", 0.0))

        direction = position_record.get("direction", "LONG")
        # Direction-aware: LONG exits when metric decays down through
        # +threshold; SHORT exits when metric rises up through -threshold.
        # A plain abs(metric) <= threshold check would miss "reversed
        # hard against the entry direction" -- e.g. LONG entry at +8.5
        # reversing to -6.0 has abs(-6.0)=6.0 which is not <= 2.0, so a
        # naive check never fires despite a strong adverse move.
        if direction == "LONG":
            should_exit = current_exit_metric <= EXIT_ALERT_SCORE_THRESHOLD
        else:
            should_exit = current_exit_metric >= -EXIT_ALERT_SCORE_THRESHOLD

        if not should_exit:
            continue

        # Exit-cooldown gate (per (symbol, mode)).  Prevents re-firing
        # every tick while the metric stays inside the exit band.
        exit_cooldown_key = f"alpha:exitcd:{symbol}:{position_mode}"
        try:
            was_set = await redis_client_async.set(
                exit_cooldown_key,
                str(time.time()),
                nx=True,
                ex=EXIT_ALERT_COOLDOWN_SECONDS,
            )
        except Exception as exit_cooldown_error:
            log_line(
                "C",
                f"exit cooldown set failed for {symbol}:{position_mode}: {exit_cooldown_error}",
            )
            continue
        if not was_set:
            continue

        exit_alert_text = format_exit_alert_html(
            symbol, position_mode, direction, position_record, current_exit_metric, score_message
        )
        if is_telegram_available and telegram_bot is not None:
            try:
                from telegram import InlineKeyboardButton, InlineKeyboardMarkup
                reply_markup = InlineKeyboardMarkup([[
                    InlineKeyboardButton("DONE", callback_data=f"D|{symbol}|{position_mode}"),
                    InlineKeyboardButton("HOLD MORE", callback_data=f"H|{symbol}|{position_mode}"),
                ]])
                await telegram_bot.send_message(
                    chat_id=telegram_chat_id,
                    text=exit_alert_text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            except Exception as telegram_send_error:
                log_line(
                    "C",
                    f"telegram exit-alert send failed for {symbol}:{position_mode}: {telegram_send_error}",
                )
        else:
            print(f"[TG STUB EXIT] {exit_alert_text}", flush=True)
        exits_fired += 1
    return exits_fired


# --------------------------------------------------------------------------
# Telegram callback-query (button-press) handling.
# --------------------------------------------------------------------------
async def _edit_message_after_button(query, appended_html_snippet):
    """
    Every edit_message_text call MUST read message.text_html (HTML-
    escaped) and pass parse_mode="HTML" -- pairing the escaping with
    the matching parse mode so any special characters in the original
    alert text (&, <, >) render correctly instead of as literal
    escaped entities.  Wrapped in try/except so a Telegram outage
    doesn't block Process C.
    """
    try:
        original_html_text = query.message.text_html or ""
        updated_html_text = original_html_text + "\n\n" + appended_html_snippet
        await query.edit_message_text(text=updated_html_text, parse_mode="HTML")
    except Exception as edit_error:
        log_line("C", f"edit_message_text failed: {edit_error}")


async def _handle_entry_ack(query, alert_uuid, redis_client_async, tracked_positions):
    pending_key = f"alpha:pending:{alert_uuid}"
    try:
        pending_raw = await redis_client_async.get(pending_key)
    except Exception as get_error:
        log_line("C", f"ACK: redis get failed for {pending_key}: {get_error}")
        await query.answer("Redis error")
        return
    if not pending_raw:
        await query.answer("Alert expired or already handled")
        return
    try:
        pending_record = json.loads(pending_raw)
    except json.JSONDecodeError:
        await query.answer("Malformed pending record")
        return

    symbol = pending_record["symbol"]
    mode = pending_record["mode"]
    position_key = f"alpha:pos:{symbol}:{mode}"
    try:
        await redis_client_async.setex(
            position_key, TRACKED_POSITION_TTL_SECONDS, json.dumps(pending_record)
        )
        await redis_client_async.delete(pending_key)
    except Exception as write_error:
        log_line("C", f"ACK: redis write failed: {write_error}")
        await query.answer("Redis error")
        return

    tracked_positions[(symbol, mode)] = pending_record
    await query.answer("ACK'd -- position tracked")
    await _edit_message_after_button(query, "<b>ACK'd -- position tracked</b>")


async def _handle_entry_skip(query, alert_uuid, redis_client_async):
    pending_key = f"alpha:pending:{alert_uuid}"
    try:
        pending_raw = await redis_client_async.get(pending_key)
    except Exception as get_error:
        log_line("C", f"SKIP: redis get failed: {get_error}")
        await query.answer("Redis error")
        return
    if not pending_raw:
        await query.answer("Alert expired or already handled")
        return
    try:
        await redis_client_async.delete(pending_key)
        # Log to daily skip list for backtesting (30-day retention).
        today_ist = time.strftime("%Y%m%d", time.localtime())
        skip_list_key = f"alpha:skip:{today_ist}"
        await redis_client_async.rpush(skip_list_key, pending_raw)
        await redis_client_async.expire(skip_list_key, 30 * 86400)
    except Exception as write_error:
        log_line("C", f"SKIP: redis write failed: {write_error}")
        await query.answer("Redis error")
        return

    await query.answer("Skipped")
    await _edit_message_after_button(query, "<b>Skipped</b>")


async def _handle_exit_done(query, symbol, mode, redis_client_async, tracked_positions):
    position_key = f"alpha:pos:{symbol}:{mode}"
    exit_cooldown_key = f"alpha:exitcd:{symbol}:{mode}"
    entry_cooldown_key = f"alpha:cd:{symbol}:{mode}"

    try:
        await redis_client_async.delete(position_key)
        # Re-arm a FRESH entry cooldown for (symbol, mode).  Without this,
        # if the user closes a position after its original cooldown has
        # already naturally expired, the very next qualifying tick would
        # fire an immediate duplicate entry alert for the trade the user
        # just closed.
        cooldown_seconds = COOLDOWN_SECONDS_BY_MODE.get(mode, 300)
        await redis_client_async.setex(
            entry_cooldown_key, cooldown_seconds, str(time.time())
        )
        await redis_client_async.delete(exit_cooldown_key)
    except Exception as write_error:
        log_line("C", f"DONE: redis write failed: {write_error}")
        await query.answer("Redis error")
        return

    tracked_positions.pop((symbol, mode), None)
    await query.answer("Marked DONE")
    await _edit_message_after_button(query, "<b>DONE -- position closed</b>")


async def _handle_exit_hold_more(query, symbol, mode, redis_client_async):
    """
    Doubles the current exit-cooldown TTL.  If none is currently
    active (e.g. user clicks the button hours after the original exit
    alert), start a fresh 2x-default cooldown.
    """
    exit_cooldown_key = f"alpha:exitcd:{symbol}:{mode}"
    try:
        current_ttl = await redis_client_async.ttl(exit_cooldown_key)
        if current_ttl is None or current_ttl <= 0:
            new_ttl_seconds = EXIT_ALERT_COOLDOWN_SECONDS * 2
        else:
            new_ttl_seconds = current_ttl * 2
        await redis_client_async.setex(exit_cooldown_key, new_ttl_seconds, str(time.time()))
    except Exception as write_error:
        log_line("C", f"HOLD_MORE: redis write failed: {write_error}")
        await query.answer("Redis error")
        return

    await query.answer(f"Exit cooldown extended (+{new_ttl_seconds}s)")
    await _edit_message_after_button(
        query, f"<b>HOLD MORE (+{new_ttl_seconds}s)</b>"
    )


async def dispatch_button_press(update, _context, redis_client_async, tracked_positions):
    callback_query = update.callback_query
    if callback_query is None or not callback_query.data:
        return
    parts = callback_query.data.split("|")
    if not parts:
        return
    action = parts[0]
    try:
        if action == "A" and len(parts) == 2:
            await _handle_entry_ack(callback_query, parts[1], redis_client_async, tracked_positions)
        elif action == "S" and len(parts) == 2:
            await _handle_entry_skip(callback_query, parts[1], redis_client_async)
        elif action == "D" and len(parts) == 3:
            await _handle_exit_done(
                callback_query, parts[1], parts[2], redis_client_async, tracked_positions
            )
        elif action == "H" and len(parts) == 3:
            await _handle_exit_hold_more(
                callback_query, parts[1], parts[2], redis_client_async
            )
        else:
            try:
                await callback_query.answer("Unknown action")
            except Exception:
                pass
    except Exception as dispatch_error:
        log_line(
            "C",
            f"button dispatch error for data={callback_query.data}: "
            f"{dispatch_error}\n{traceback.format_exc()}",
        )
        try:
            await callback_query.answer("Error")
        except Exception:
            pass


def _log_periodic_stats_if_due(stats):
    now = time.time()
    elapsed = now - stats["last_stats_printed_at"]
    if elapsed >= STATS_PRINT_INTERVAL_SECONDS:
        delta = stats["scores_received"] - stats["scores_received_at_last_print"]
        # Explicit "no scores received in last Ns" hint so silent
        # stretches are still visible on the console -- see spec §10.
        silence_note = " (no scores received)" if delta == 0 else ""
        log_line(
            "C",
            f"stats: scores_received_total={stats['scores_received']} "
            f"delta_last_{elapsed:.0f}s={delta}{silence_note} "
            f"alerts_sent_total={stats['alerts_sent']} "
            f"exits_sent_total={stats['exits_sent']}",
        )
        stats["last_stats_printed_at"] = now
        stats["scores_received_at_last_print"] = stats["scores_received"]


# --------------------------------------------------------------------------
# Async main + sync entry point for Process C.
# --------------------------------------------------------------------------
async def process_c_broadcaster_async_main():
    log_line("C", "process starting")

    try:
        import redis.asyncio as redis_async
        import zmq
        import zmq.asyncio
    except ImportError as import_error:
        log_line("C", f"FATAL config: required package missing: {import_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    # Telegram fallback detection.  If token/chat_id missing OR the
    # library import fails, disable Telegram entirely and use stdout
    # stubs -- MUST NOT crash Process C in either case.
    is_telegram_available = bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID)
    application = None
    if is_telegram_available:
        try:
            from telegram.ext import Application, CallbackQueryHandler  # noqa: F401
        except ImportError as telegram_import_error:
            log_line(
                "C",
                f"python-telegram-bot import failed; falling back to stdout stubs: {telegram_import_error}",
            )
            is_telegram_available = False
    if not is_telegram_available:
        log_line(
            "C",
            "Telegram DISABLED (missing TELEGRAM_TOKEN/TELEGRAM_CHAT_ID or import failed) -- using stdout stubs",
        )

    # ZMQ: use zmq.asyncio.Context so recv is awaitable and can be
    # wrapped in asyncio.wait_for for the timeout requirement.
    zmq_context = zmq.asyncio.Context()
    score_subscriber_socket = zmq_context.socket(zmq.SUB)
    score_subscriber_socket.setsockopt(zmq.RCVHWM, ZMQ_HIGH_WATER_MARK)
    score_subscriber_socket.setsockopt(zmq.LINGER, 0)
    score_subscriber_socket.setsockopt_string(zmq.SUBSCRIBE, "")
    score_subscriber_socket.connect(SCORE_STREAM_IPC_ENDPOINT)

    # Redis async client -- explicit health_check_interval & keepalive per spec §8.
    try:
        redis_client_async = redis_async.from_url(
            REDIS_URL,
            decode_responses=True,
            health_check_interval=30,
            socket_keepalive=True,
        )
        await redis_client_async.ping()
    except Exception as redis_error:
        log_line("C", f"FATAL config: Redis async unreachable at {REDIS_URL}: {redis_error}")
        os._exit(EXIT_CODE_FATAL_CONFIG)

    tracked_positions = await load_tracked_positions_from_redis(redis_client_async)
    log_line("C", f"loaded {len(tracked_positions)} tracked positions from Redis")

    suppression_evaluator = AsyncSuppressionEvaluator(redis_client_async, MUTE_FILE)

    # Start Telegram Application (in the same event loop).
    telegram_bot = None
    if is_telegram_available:
        from telegram.ext import Application, CallbackQueryHandler
        application = Application.builder().token(TELEGRAM_TOKEN).build()

        async def button_handler_wrapper(update, context):
            await dispatch_button_press(update, context, redis_client_async, tracked_positions)

        application.add_handler(CallbackQueryHandler(button_handler_wrapper))
        try:
            await application.initialize()
            await application.start()
            await application.updater.start_polling()
            telegram_bot = application.bot
            log_line("C", "telegram bot started")
        except Exception as telegram_startup_error:
            log_line(
                "C",
                f"telegram startup failed; falling back to stub mode: {telegram_startup_error}",
            )
            is_telegram_available = False
            application = None
            telegram_bot = None

    # Heartbeat writer (async, uses the same client).
    async def heartbeat_writer_loop():
        while True:
            try:
                await redis_client_async.setex(
                    REDIS_KEY_HEARTBEAT_PROCESS_C,
                    PROCESS_HEARTBEAT_TTL_SECONDS,
                    str(time.time()),
                )
            except Exception as heartbeat_write_error:
                log_line("C", f"heartbeat write failed: {heartbeat_write_error}")
            await asyncio.sleep(HEARTBEAT_WRITE_INTERVAL_SECONDS)

    heartbeat_task = asyncio.create_task(heartbeat_writer_loop())

    # Signal handlers -- see spec §9: MUST register via
    # loop.add_signal_handler wrapped in try/except NotImplementedError.
    stop_requested = asyncio.Event()

    def notify_stop():
        log_line("C", "shutdown signal received")
        stop_requested.set()

    event_loop = asyncio.get_running_loop()
    for shutdown_signal in (signal.SIGTERM, signal.SIGINT):
        try:
            event_loop.add_signal_handler(shutdown_signal, notify_stop)
        except NotImplementedError:
            pass

    stats = {
        "scores_received": 0,
        "scores_received_at_last_print": 0,
        "alerts_sent": 0,
        "exits_sent": 0,
        "last_stats_printed_at": time.time(),
        "last_suppression_reason_logged_at": 0.0,
        "last_suppression_reason": None,
    }

    log_line(
        "C",
        f"listening for scores on {SCORE_STREAM_IPC_ENDPOINT}; telegram_available={is_telegram_available}",
    )

    try:
        while not stop_requested.is_set():
            # Timeout-based receive so we can still poll stop_requested
            # and print stats during long silent stretches.  A plain
            # blocking recv would hide upstream problems.
            try:
                raw_score_message = await asyncio.wait_for(
                    score_subscriber_socket.recv_string(),
                    timeout=SCORE_RECEIVE_TIMEOUT_SECONDS,
                )
            except asyncio.TimeoutError:
                _log_periodic_stats_if_due(stats)
                continue
            except Exception as receive_error:
                log_line("C", f"score recv error: {receive_error}")
                await asyncio.sleep(0.5)
                continue

            stats["scores_received"] += 1
            try:
                score_message = json.loads(raw_score_message)
            except json.JSONDecodeError as decode_error:
                log_line("C", f"malformed score JSON dropped: {decode_error}")
                continue

            # Layer 1-3 suppression check.
            (should_suppress, suppression_reason) = await suppression_evaluator.check()
            if should_suppress:
                now = time.time()
                if (
                    suppression_reason != stats["last_suppression_reason"]
                    or now - stats["last_suppression_reason_logged_at"] > 60
                ):
                    log_line("C", f"suppressing alerts; reason={suppression_reason}")
                    stats["last_suppression_reason"] = suppression_reason
                    stats["last_suppression_reason_logged_at"] = now
                # When suppressed we skip both entry AND exit checks: the
                # incoming score is either from stale/dead upstream or
                # from a muted state where the operator has asked for
                # silence.  Exit checks resume automatically once the
                # suppression clears.
                _log_periodic_stats_if_due(stats)
                continue

            # Clear last_suppression_reason so a resumed-then-recurring
            # suppression logs fresh.
            stats["last_suppression_reason"] = None

            symbol = score_message.get("symbol")
            if not symbol:
                _log_periodic_stats_if_due(stats)
                continue

            composite_score = float(score_message.get("score", 0.0))
            relative_volume = float(score_message.get("rvol", 1.0))
            gap_fade_gated = float(score_message.get("gap", 0.0))
            gap_fade_unrestricted = float(score_message.get("gap_unrestricted", 0.0))

            # ---- Entry alerts ----
            qualifying_modes = determine_signal_modes(
                composite_score, relative_volume, gap_fade_gated
            )
            for mode in qualifying_modes:
                direction = determine_entry_direction(mode, composite_score, gap_fade_unrestricted)
                did_send = await maybe_send_entry_alert(
                    symbol,
                    mode,
                    direction,
                    score_message,
                    redis_client_async,
                    telegram_bot,
                    TELEGRAM_CHAT_ID,
                    is_telegram_available,
                    tracked_positions,
                )
                if did_send:
                    stats["alerts_sent"] += 1

            # ---- Exit alerts on already-tracked positions for this symbol ----
            exits_fired = await check_exit_conditions_for_symbol(
                symbol,
                score_message,
                tracked_positions,
                redis_client_async,
                telegram_bot,
                TELEGRAM_CHAT_ID,
                is_telegram_available,
            )
            stats["exits_sent"] += exits_fired

            _log_periodic_stats_if_due(stats)
    except Exception as loop_error:
        log_line("C", f"broadcaster loop crash: {loop_error}\n{traceback.format_exc()}")
    finally:
        log_line("C", "shutdown: cleaning up")
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except (asyncio.CancelledError, Exception):
            pass

        # Async Redis client MUST be closed via aclose() before the ZMQ
        # teardown below, wrapped in try/except so a Redis-close failure
        # doesn't prevent ZMQ cleanup from running (spec §9).
        try:
            await redis_client_async.aclose()
        except Exception as redis_close_error:
            log_line("C", f"redis async aclose error: {redis_close_error}")

        if application is not None:
            try:
                if application.updater is not None and application.updater.running:
                    await application.updater.stop()
                await application.stop()
                await application.shutdown()
            except Exception as telegram_shutdown_error:
                log_line("C", f"telegram shutdown error: {telegram_shutdown_error}")

        # ZMQ teardown: LINGER=0 already set on the socket.
        try:
            score_subscriber_socket.close()
        except Exception as socket_close_error:
            log_line("C", f"score socket close error: {socket_close_error}")
        try:
            zmq_context.term()
        except Exception as context_term_error:
            log_line("C", f"zmq context term error: {context_term_error}")

        log_line("C", "clean exit")


def process_c_broadcaster_entry_point():
    """Sync entry point (called by multiprocessing.Process)."""
    try:
        asyncio.run(process_c_broadcaster_async_main())
    except KeyboardInterrupt:
        pass



# ==========================================================================
# Section 9: Launcher + shutdown orchestration
# ==========================================================================

def spawn_all_processes():
    """
    Spawn a fresh set of Process objects (A, B, C).  MUST create new
    Process instances every time -- never reuse a dead one.  Returns
    the three processes in the order [A, B, C].
    """
    process_a = multiprocessing.Process(
        target=process_a_data_factory_entry_point,
        name="process-A-data-factory",
    )
    process_b = multiprocessing.Process(
        target=process_b_alpha_engine_entry_point,
        name="process-B-alpha-engine",
    )
    process_c = multiprocessing.Process(
        target=process_c_broadcaster_entry_point,
        name="process-C-broadcaster",
    )
    process_a.start()
    process_b.start()
    process_c.start()
    return [process_a, process_b, process_c]


def shutdown_all_processes(processes, sigterm_grace_seconds=5.0):
    """
    SIGTERM every process, wait up to sigterm_grace_seconds TOTAL for
    graceful exit, then SIGKILL any stragglers and join.

    Sync with spec §9: the grace budget is shared across all processes,
    not per-process (the whole shutdown must complete quickly so the
    respawn is not delayed).
    """
    if not processes:
        return

    log_line("launcher", "SIGTERM to all processes")
    for process in processes:
        if process.is_alive():
            try:
                process.terminate()   # sends SIGTERM on POSIX
            except Exception as terminate_error:
                log_line(
                    "launcher",
                    f"terminate() error for {process.name}: {terminate_error}",
                )

    deadline = time.time() + sigterm_grace_seconds
    for process in processes:
        remaining = max(0.0, deadline - time.time())
        try:
            process.join(timeout=remaining)
        except Exception as join_error:
            log_line("launcher", f"join error for {process.name}: {join_error}")

    for process in processes:
        if process.is_alive():
            log_line("launcher", f"SIGKILL straggler {process.name} (pid={process.pid})")
            try:
                process.kill()
            except Exception as kill_error:
                log_line("launcher", f"kill() error for {process.name}: {kill_error}")
            try:
                process.join(timeout=2.0)
            except Exception as post_kill_join_error:
                log_line(
                    "launcher",
                    f"post-kill join error for {process.name}: {post_kill_join_error}",
                )


def _list_dead_processes(processes):
    return [p for p in processes if not p.is_alive()]


def run_launcher_forever():
    """
    Top-level orchestrator.  Spawns A/B/C; on any single death, shuts
    them all down together and respawns.  Exit-code-aware:
      - EXIT_CODE_FATAL_CONFIG -> stop immediately, no retry, no
        crash-loop counting (won't self-heal without human edit).
      - EXIT_CODE_PLANNED_RESTART -> respawn without penalty (does not
        count toward the crash-loop budget).
      - anything else -> counted; if >6 in an hour, refuse to retry.
    """
    log_line("launcher", f"starting; universe={TRADING_UNIVERSE}")
    log_line(
        "launcher",
        f"crash-loop breaker: max {MAX_RESTARTS_ALLOWED_PER_WINDOW} restarts / "
        f"{RESTART_COUNTING_WINDOW_SECONDS}s",
    )

    # Defensive IPC socket cleanup at startup -- leftovers from a prior
    # ungraceful exit (SIGKILL) would otherwise make the next bind fail
    # "Address already in use".
    cleanup_ipc_socket_files()

    # Launcher's own signal handling: on SIGTERM/SIGINT, tear down the
    # children and exit.
    launcher_stop_requested = threading.Event()

    def handle_launcher_stop_signal(_signum, _frame):
        log_line("launcher", "shutdown signal received")
        launcher_stop_requested.set()

    signal.signal(signal.SIGTERM, handle_launcher_stop_signal)
    signal.signal(signal.SIGINT, handle_launcher_stop_signal)

    restart_timestamps_in_window = deque()
    processes = None

    try:
        while not launcher_stop_requested.is_set():
            log_line("launcher", "spawning all three processes")
            processes = spawn_all_processes()
            log_line(
                "launcher",
                "spawned: " + ", ".join(f"{p.name}(pid={p.pid})" for p in processes),
            )

            # Wait until either a child dies or the launcher is asked to stop.
            while not launcher_stop_requested.is_set():
                if any(not p.is_alive() for p in processes):
                    break
                # 1s polling granularity is fine here.
                time.sleep(1.0)

            if launcher_stop_requested.is_set():
                break

            # Snapshot the exit codes of all currently-dead processes.
            dead_processes_snapshot = _list_dead_processes(processes)
            log_line(
                "launcher",
                "dead process(es) detected: "
                + ", ".join(
                    f"{p.name}(exit={p.exitcode})" for p in dead_processes_snapshot
                ),
            )

            # ---- Priority 1: FATAL_CONFIG trumps everything ----
            fatal_processes = [
                p for p in dead_processes_snapshot if p.exitcode == EXIT_CODE_FATAL_CONFIG
            ]
            if fatal_processes:
                log_line(
                    "launcher",
                    "FATAL_CONFIG exit ("
                    + ", ".join(p.name for p in fatal_processes)
                    + ") -- NOT retrying.  Fix the underlying config (.env, Redis, "
                    + "missing dependencies) and restart the launcher manually.",
                )
                shutdown_all_processes(processes)
                cleanup_ipc_socket_files()
                sys.exit(1)

            # ---- Priority 2: was this exclusively planned restarts? ----
            all_planned = all(
                p.exitcode == EXIT_CODE_PLANNED_RESTART for p in dead_processes_snapshot
            )
            if all_planned:
                log_line(
                    "launcher",
                    "planned restart from "
                    + ", ".join(p.name for p in dead_processes_snapshot)
                    + " -- respawning without penalty",
                )
            else:
                # ---- Otherwise, count toward crash-loop budget ----
                now = time.time()
                restart_timestamps_in_window.append(now)
                eviction_cutoff = now - RESTART_COUNTING_WINDOW_SECONDS
                while restart_timestamps_in_window and restart_timestamps_in_window[0] < eviction_cutoff:
                    restart_timestamps_in_window.popleft()

                if len(restart_timestamps_in_window) > MAX_RESTARTS_ALLOWED_PER_WINDOW:
                    log_line(
                        "launcher",
                        f"CRASH-LOOP BREAKER TRIPPED: "
                        f"{len(restart_timestamps_in_window)} restarts within "
                        f"{RESTART_COUNTING_WINDOW_SECONDS}s (threshold "
                        f"{MAX_RESTARTS_ALLOWED_PER_WINDOW}).  Refusing to retry -- "
                        f"investigate the underlying failure before restarting the launcher.",
                    )
                    shutdown_all_processes(processes)
                    cleanup_ipc_socket_files()
                    sys.exit(1)

                log_line(
                    "launcher",
                    "unplanned exit from "
                    + ", ".join(
                        f"{p.name}(exit={p.exitcode})" for p in dead_processes_snapshot
                    )
                    + f"; restart count in window: "
                    + f"{len(restart_timestamps_in_window)}/"
                    + f"{MAX_RESTARTS_ALLOWED_PER_WINDOW}",
                )

            # In either "all_planned" or "unplanned but within budget"
            # case, tear down the remaining live processes and respawn
            # everything together.  Partial respawn risks orphaned ZMQ
            # connections (see spec §9 rationale).
            shutdown_all_processes(processes)
            cleanup_ipc_socket_files()
            # Loop back to spawn a fresh set.
    finally:
        log_line("launcher", "final shutdown")
        if processes is not None:
            shutdown_all_processes(processes)
        # Post-shutdown IPC cleanup (spec §9: cleanup pass AFTER every
        # shutdown_all_processes call, in addition to the startup pass).
        cleanup_ipc_socket_files()
        log_line("launcher", "goodbye")


# ==========================================================================
# Entry point
# ==========================================================================

if __name__ == "__main__":
    run_launcher_forever()
