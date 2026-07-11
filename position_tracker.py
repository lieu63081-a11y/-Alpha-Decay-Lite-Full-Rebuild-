"""
position_tracker.py -- Position lifecycle management, extracted.

Encapsulates all Redis-backed and in-memory state for signal positions:
  - alpha:pending:{uuid}       -- pending alerts awaiting user ACK/SKIP
  - alpha:pos:{symbol}:{mode}  -- actively tracked positions
  - alpha:cd:{symbol}:{mode}   -- entry cooldowns
  - alpha:exitcd:{symbol}:{mode} -- exit cooldowns
  - alpha:skip:{YYYYMMDD}      -- daily skip log (backtesting)
  - In-memory dict cache of tracked positions for O(1) hot-path lookup

All Redis operations are async.  The in-memory cache is a plain dict --
it MUST only be mutated by the owning event loop (asyncio single-thread
guarantee).  Multiple PositionTracker instances (e.g. broadcaster +
phone dashboard) can point at the same Redis and coexist safely --
Redis is the source of truth; each instance keeps its own cache and
should call .load_from_redis() to reconcile after external mutations.

Load-bearing invariants preserved from spec sections 7-8:

  - Position keys use (symbol, mode) -- NEVER symbol alone.  Two
    concurrent positions for the same symbol under different modes
    (e.g. RELIANCE GAP_FADE + RELIANCE MOMENTUM) must NOT collide.

  - try_create_pending_alert guards against a still-open tracked
    position for that (symbol, mode) BEFORE checking cooldown, so a
    position held past its entry cooldown does not fire a duplicate
    entry alert.

  - mark_position_closed re-arms a FRESH entry cooldown so closing
    a position after its original cooldown expired does not
    immediately fire a duplicate entry alert on the next tick.

  - Exit evaluation is direction-aware (LONG threshold-below, SHORT
    threshold-above) AND mode-aware (GAP_FADE uses gap_unrestricted,
    others use composite score).  A naive abs(metric) <= threshold
    misses "reversed hard against entry direction".

  - GAP_FADE exit uses the ALWAYS-ON gap_unrestricted value, not
    the entry-gated gap value that would spuriously return 0.0 at
    9:30 and force-exit every open GAP_FADE position daily.
"""

import json
import time
import uuid as uuid_module
from typing import Optional


# --------------------------------------------------------------------------
# Constants.  Single source of truth for both alpha_decay_lite.py and
# phone_dashboard.py; both import from here to stay consistent.
# --------------------------------------------------------------------------

COOLDOWN_SECONDS_BY_MODE = {
    "MOMENTUM": 300,
    "MEAN_REVERSION": 45,
    "GAP_FADE": 180,
}
TRACKED_POSITION_TTL_SECONDS = 6 * 3600
PENDING_ALERT_TTL_SECONDS = 24 * 3600
EXIT_ALERT_SCORE_THRESHOLD = 2.0
EXIT_ALERT_COOLDOWN_SECONDS = 300
SKIP_LOG_RETENTION_DAYS = 30

# Redis key prefixes -- also single-source-of-truth.
REDIS_KEY_PENDING_PREFIX = "alpha:pending:"
REDIS_KEY_POSITION_PREFIX = "alpha:pos:"
REDIS_KEY_ENTRY_COOLDOWN_PREFIX = "alpha:cd:"
REDIS_KEY_EXIT_COOLDOWN_PREFIX = "alpha:exitcd:"
REDIS_KEY_SKIP_LOG_PREFIX = "alpha:skip:"


def _pending_key(alert_uuid: str) -> str:
    return f"{REDIS_KEY_PENDING_PREFIX}{alert_uuid}"


def _position_key(symbol: str, mode: str) -> str:
    return f"{REDIS_KEY_POSITION_PREFIX}{symbol}:{mode}"


def _entry_cooldown_key(symbol: str, mode: str) -> str:
    return f"{REDIS_KEY_ENTRY_COOLDOWN_PREFIX}{symbol}:{mode}"


def _exit_cooldown_key(symbol: str, mode: str) -> str:
    return f"{REDIS_KEY_EXIT_COOLDOWN_PREFIX}{symbol}:{mode}"


def _skip_log_key(date_yyyymmdd: str) -> str:
    return f"{REDIS_KEY_SKIP_LOG_PREFIX}{date_yyyymmdd}"


# --------------------------------------------------------------------------
# The tracker class
# --------------------------------------------------------------------------

class PositionTracker:
    """
    All position lifecycle state lives here.  Consumers:
      - alpha_decay_lite Process C broadcaster (creates + reads + mutates)
      - phone_dashboard.py (reads + mutates via HTTP)
      - future CLI helpers
    """

    __slots__ = ("_redis", "_positions_in_memory")

    def __init__(self, redis_client_async):
        self._redis = redis_client_async
        self._positions_in_memory = {}   # (symbol, mode) -> record

    # ----------------------------------------------------------------------
    # Load / reload
    # ----------------------------------------------------------------------
    async def load_from_redis(self) -> int:
        """
        Populate the in-memory cache from Redis.  Called on startup and
        (optionally) periodically to reconcile with external mutations
        (e.g. dashboard user pressed DONE while broadcaster's cache was
        stale).  Returns count of positions loaded.
        """
        self._positions_in_memory.clear()
        try:
            async for key in self._redis.scan_iter(
                match=f"{REDIS_KEY_POSITION_PREFIX}*", count=200
            ):
                raw = await self._redis.get(key)
                if not raw:
                    continue
                try:
                    record = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                symbol = record.get("symbol")
                mode = record.get("mode")
                if symbol and mode:
                    self._positions_in_memory[(symbol, mode)] = record
        except Exception:
            # Best-effort load; caller can retry.  We do NOT raise --
            # a Redis hiccup at startup should not prevent the
            # broadcaster from booting.
            pass
        return len(self._positions_in_memory)

    # ----------------------------------------------------------------------
    # Fast in-memory queries (no Redis round-trip)
    # ----------------------------------------------------------------------
    def has_position(self, symbol: str, mode: str) -> bool:
        return (symbol, mode) in self._positions_in_memory

    def get_position(self, symbol: str, mode: str) -> Optional[dict]:
        return self._positions_in_memory.get((symbol, mode))

    def list_positions(self) -> list:
        """All currently-tracked positions, in insertion order."""
        return list(self._positions_in_memory.values())

    def positions_for_symbol(self, symbol: str) -> list:
        """Returns [(mode, record), ...] for every position of this symbol."""
        return [
            (mode, record)
            for (sym, mode), record in self._positions_in_memory.items()
            if sym == symbol
        ]

    def position_count(self) -> int:
        return len(self._positions_in_memory)

    # ----------------------------------------------------------------------
    # Pending-alert queries (always Redis-hit; no cache)
    # ----------------------------------------------------------------------
    async def list_pending_alerts(self) -> list:
        pending = []
        try:
            async for key in self._redis.scan_iter(
                match=f"{REDIS_KEY_PENDING_PREFIX}*", count=200
            ):
                raw = await self._redis.get(key)
                if not raw:
                    continue
                try:
                    pending.append(json.loads(raw))
                except json.JSONDecodeError:
                    continue
        except Exception:
            pass
        # Sort by timestamp for stable UI ordering
        pending.sort(key=lambda record: record.get("timestamp", 0))
        return pending

    # ----------------------------------------------------------------------
    # try_create_pending_alert -- entry-side gate.  Only place that
    # writes to alpha:pending:{uuid} and alpha:cd:{symbol}:{mode}.
    # ----------------------------------------------------------------------
    async def try_create_pending_alert(
        self, symbol: str, mode: str, direction: str, score_message: dict
    ) -> Optional[dict]:
        """
        Creates a pending-alert record if AND ONLY IF both guards pass:

          Guard 1: no position currently tracked for (symbol, mode).
            The entry-cooldown check alone is time-based and has NO
            awareness of whether a position is still open; a position
            held past its cooldown would otherwise get a duplicate
            unsolicited entry alert on the next qualifying tick.

          Guard 2: entry-cooldown SET NX EX succeeds (Redis atomically
            sets iff key does not exist).

        Returns the pending record (dict) on success, or None if either
        guard blocked, or on any Redis error.
        """
        if self.has_position(symbol, mode):
            return None

        # Belt-and-braces Redis check (in case in-memory cache is stale
        # after a Process C restart while scan_iter was still running).
        try:
            if await self._redis.exists(_position_key(symbol, mode)):
                return None
        except Exception:
            return None

        cooldown_seconds = COOLDOWN_SECONDS_BY_MODE.get(mode, 300)
        try:
            was_set = await self._redis.set(
                _entry_cooldown_key(symbol, mode),
                str(time.time()),
                nx=True,
                ex=cooldown_seconds,
            )
        except Exception:
            return None
        if not was_set:
            return None    # cooldown still active

        alert_uuid = uuid_module.uuid4().hex[:12]
        pending_record = {
            "uuid": alert_uuid,
            "symbol": symbol,
            "mode": mode,
            "direction": direction,
            "entry_price": float(score_message.get("last_traded_price", 0.0)),
            "entry_score": float(score_message.get("score", 0.0)),
            "entry_peak": float(score_message.get("peak", 0.0)),
            "entry_rvol": float(score_message.get("rvol", 0.0)),
            "entry_gap_unrestricted": float(
                score_message.get("gap_unrestricted", 0.0)
            ),
            "timestamp": time.time(),
        }

        try:
            await self._redis.setex(
                _pending_key(alert_uuid),
                PENDING_ALERT_TTL_SECONDS,
                json.dumps(pending_record),
            )
        except Exception:
            return None
        return pending_record

    # ----------------------------------------------------------------------
    # ACK -- promote a pending alert to a tracked position
    # ----------------------------------------------------------------------
    async def ack_pending(self, alert_uuid: str) -> Optional[dict]:
        """
        Move pending -> tracked position.  Returns the position record
        on success, or None if the pending record no longer exists
        (expired via 24h TTL, or already ACK'd from another surface).
        """
        pending_redis_key = _pending_key(alert_uuid)
        try:
            raw = await self._redis.get(pending_redis_key)
        except Exception:
            return None
        if not raw:
            return None
        try:
            record = json.loads(raw)
        except json.JSONDecodeError:
            return None

        symbol = record.get("symbol")
        mode = record.get("mode")
        if not symbol or not mode:
            return None

        try:
            await self._redis.setex(
                _position_key(symbol, mode),
                TRACKED_POSITION_TTL_SECONDS,
                json.dumps(record),
            )
            await self._redis.delete(pending_redis_key)
        except Exception:
            return None

        self._positions_in_memory[(symbol, mode)] = record
        return record

    # ----------------------------------------------------------------------
    # SKIP -- discard pending; log to daily skip list (30d retention)
    # ----------------------------------------------------------------------
    async def skip_pending(self, alert_uuid: str) -> Optional[dict]:
        pending_redis_key = _pending_key(alert_uuid)
        try:
            raw = await self._redis.get(pending_redis_key)
        except Exception:
            return None
        if not raw:
            return None
        try:
            await self._redis.delete(pending_redis_key)
            today_ist = time.strftime("%Y%m%d", time.localtime())
            skip_key = _skip_log_key(today_ist)
            await self._redis.rpush(skip_key, raw)
            await self._redis.expire(skip_key, SKIP_LOG_RETENTION_DAYS * 86400)
        except Exception:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None

    # ----------------------------------------------------------------------
    # DONE -- close a tracked position; re-arm entry cooldown
    # ----------------------------------------------------------------------
    async def mark_position_closed(self, symbol: str, mode: str) -> bool:
        """
        Delete the tracked position AND re-arm a FRESH entry cooldown
        for (symbol, mode).  Without the fresh cooldown, if the user
        closes a position after its original cooldown expired, the very
        next qualifying tick would fire an immediate duplicate entry
        alert for the trade the user just closed.

        Also clears exit-cooldown (irrelevant once position is closed).
        """
        try:
            await self._redis.delete(_position_key(symbol, mode))
            cooldown_seconds = COOLDOWN_SECONDS_BY_MODE.get(mode, 300)
            await self._redis.setex(
                _entry_cooldown_key(symbol, mode),
                cooldown_seconds,
                str(time.time()),
            )
            await self._redis.delete(_exit_cooldown_key(symbol, mode))
        except Exception:
            return False
        self._positions_in_memory.pop((symbol, mode), None)
        return True

    # ----------------------------------------------------------------------
    # HOLD MORE -- double the exit cooldown TTL
    # ----------------------------------------------------------------------
    async def double_exit_cooldown(self, symbol: str, mode: str) -> int:
        """
        Doubles the current exit-cooldown TTL.  If none is currently
        active (e.g. dashboard user clicks button hours after the last
        exit alert), starts a fresh 2x-default cooldown.  Returns the
        new TTL in seconds (0 on failure).
        """
        exit_key = _exit_cooldown_key(symbol, mode)
        try:
            current_ttl = await self._redis.ttl(exit_key)
            if current_ttl is None or current_ttl <= 0:
                new_ttl_seconds = EXIT_ALERT_COOLDOWN_SECONDS * 2
            else:
                new_ttl_seconds = int(current_ttl) * 2
            await self._redis.setex(exit_key, new_ttl_seconds, str(time.time()))
        except Exception:
            return 0
        return new_ttl_seconds

    # ----------------------------------------------------------------------
    # Exit evaluation -- for every tracked position of this symbol,
    # decide whether to fire an exit alert now.
    # ----------------------------------------------------------------------
    async def evaluate_exits_for_symbol(
        self, symbol: str, score_message: dict
    ) -> list:
        """
        Returns a list of dicts, one per position of `symbol` whose
        exit condition is met AND whose exit-cooldown was successfully
        acquired via SET NX EX:

          [{"mode": str, "direction": str, "record": dict,
            "current_metric": float}, ...]

        The exit-cooldown IS ACQUIRED as a side effect for every
        returned entry -- caller MUST fire the alert (or the cooldown
        was wasted, but this is preferred to firing without the
        cooldown gate).

        Direction-awareness: LONG exits when metric decays down through
        +threshold; SHORT exits when metric rises up through -threshold.
        A plain abs(metric) <= threshold check would miss "reversed
        hard against entry direction" cases (e.g. LONG entry at +8.5
        reversing to -6.0 has abs=6.0 which is not <= 2.0).

        Mode-awareness: GAP_FADE uses gap_unrestricted (calc #7's
        always-on version).  Using the entry-gated gap value here
        would false-exit every open GAP_FADE position at exactly
        9:30:00 daily.
        """
        results = []
        for mode, record in self.positions_for_symbol(symbol):
            if mode == "GAP_FADE":
                current_metric = float(score_message.get("gap_unrestricted", 0.0))
            else:
                current_metric = float(score_message.get("score", 0.0))

            direction = record.get("direction", "LONG")
            if direction == "LONG":
                threshold_crossed = current_metric <= EXIT_ALERT_SCORE_THRESHOLD
            else:
                threshold_crossed = current_metric >= -EXIT_ALERT_SCORE_THRESHOLD

            if not threshold_crossed:
                continue

            try:
                was_set = await self._redis.set(
                    _exit_cooldown_key(symbol, mode),
                    str(time.time()),
                    nx=True,
                    ex=EXIT_ALERT_COOLDOWN_SECONDS,
                )
            except Exception:
                continue
            if not was_set:
                continue    # exit alert already fired recently

            results.append({
                "mode": mode,
                "direction": direction,
                "record": record,
                "current_metric": current_metric,
            })
        return results

    # ----------------------------------------------------------------------
    # Skip-log query (for backtesting / dashboard "recent activity")
    # ----------------------------------------------------------------------
    async def get_skip_log_for_date(self, date_yyyymmdd: str) -> list:
        try:
            raw_entries = await self._redis.lrange(
                _skip_log_key(date_yyyymmdd), 0, -1
            )
        except Exception:
            return []
        parsed = []
        for raw in raw_entries:
            try:
                parsed.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
        return parsed

    async def get_skip_log_today(self) -> list:
        today_ist = time.strftime("%Y%m%d", time.localtime())
        return await self.get_skip_log_for_date(today_ist)
