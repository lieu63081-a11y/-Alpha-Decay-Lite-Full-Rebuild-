"""
tick_store_service.py -- Standalone broker-agnostic tick capture service.

Two ingestion paths, both feeding a single batched async write pipeline:

  1. HTTP POST /ingest  (JSON body: a single tick object OR an array
                         of tick objects)
  2. ZMQ SUB tap        (configurable; connects to any local ipc:// or
                         tcp:// endpoint that publishes JSON-string
                         tick messages -- e.g. Alpha-Decay Lite's
                         tick_publisher_socket, or any other producer)

Storage: SQLite with WAL mode, single file on disk.  Reads are served
by a small FastAPI query layer (/ticks, /symbols, /stats, /health).

Broker-agnostic contract:
    A "tick" is any JSON object with at least
        - "symbol"    (non-empty string)
        - "timestamp" (number, seconds since epoch)
    Every other field is stored verbatim in the SQLite `payload` column
    as a JSON string.  Downstream consumers can decode whatever schema
    the producer used.

Designed for cheap single-core VPS boxes: one asyncio process, minimal
deps (fastapi, uvicorn, pyzmq, stdlib sqlite3), tiny memory footprint.
This service is INDEPENDENT of the alpha_decay_lite alerting engine --
do NOT merge its logic in.  See alpha_decay_lite section 11.
"""

import asyncio
import contextlib
import json
import os
import signal
import sqlite3
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

os.environ.setdefault("TZ", "Asia/Kolkata")
if hasattr(time, "tzset"):
    time.tzset()

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    from fastapi import FastAPI, HTTPException, Query, Request
except ImportError as import_error:
    sys.stderr.write(f"FATAL: fastapi missing: {import_error}\n")
    sys.stderr.write("Install with: pip install -r requirements.txt\n")
    sys.exit(1)

try:
    import uvicorn
except ImportError as import_error:
    sys.stderr.write(f"FATAL: uvicorn missing: {import_error}\n")
    sys.exit(1)


# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

SQLITE_DB_PATH = os.getenv(
    "TICK_STORE_DB_PATH", os.path.join(os.getcwd(), "tick_store.sqlite")
)
WRITE_BATCH_SIZE = int(os.getenv("TICK_STORE_WRITE_BATCH_SIZE", "500"))
WRITE_FLUSH_INTERVAL_SECONDS = float(
    os.getenv("TICK_STORE_FLUSH_INTERVAL_SECONDS", "2.0")
)
HTTP_HOST = os.getenv("TICK_STORE_HTTP_HOST", "127.0.0.1")
HTTP_PORT = int(os.getenv("TICK_STORE_HTTP_PORT", "8765"))
ZMQ_TAP_ENDPOINT = os.getenv("TICK_STORE_ZMQ_TAP_ENDPOINT", "")   # empty -> disabled
RETENTION_DAYS = int(os.getenv("TICK_STORE_RETENTION_DAYS", "30"))
RETENTION_CHECK_INTERVAL_SECONDS = int(
    os.getenv("TICK_STORE_RETENTION_INTERVAL_SECONDS", str(3600))
)
QUERY_MAX_LIMIT = int(os.getenv("TICK_STORE_QUERY_MAX_LIMIT", "10000"))
INGEST_QUEUE_MAXSIZE = int(os.getenv("TICK_STORE_INGEST_QUEUE_MAXSIZE", "100000"))


def log_line(message: str) -> None:
    print(
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [tick_store] {message}",
        flush=True,
    )


# --------------------------------------------------------------------------
# SQLite helpers.  We open a fresh connection per batch write / per query
# rather than caching a long-lived connection, because asyncio.to_thread
# may dispatch to different threads and sqlite3 objects are bound to the
# thread that created them.  Connection open is cheap on Linux (a few
# hundred microseconds); at our batch cadence the overhead is
# negligible and this avoids the check_same_thread footgun.
# --------------------------------------------------------------------------


def _init_database_schema() -> None:
    parent_dir = os.path.dirname(os.path.abspath(SQLITE_DB_PATH))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    conn = sqlite3.connect(SQLITE_DB_PATH, timeout=30, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ticks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                timestamp REAL NOT NULL,
                ingested_at REAL NOT NULL,
                payload TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_ticks_symbol_ts ON ticks (symbol, timestamp)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS ix_ticks_ts ON ticks (timestamp)")
    finally:
        conn.close()


def _write_batch_sync(rows: List[Tuple[str, float, float, str]]) -> int:
    if not rows:
        return 0
    conn = sqlite3.connect(SQLITE_DB_PATH, timeout=30, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.executemany(
            "INSERT INTO ticks (symbol, timestamp, ingested_at, payload) VALUES (?, ?, ?, ?)",
            rows,
        )
        return len(rows)
    except sqlite3.Error as db_error:
        log_line(f"sqlite write failed for {len(rows)} rows: {db_error}")
        return 0
    finally:
        conn.close()


def _run_retention_sync() -> int:
    cutoff = time.time() - RETENTION_DAYS * 86400
    conn = sqlite3.connect(SQLITE_DB_PATH, timeout=30, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout = 30000")
        cursor = conn.execute("DELETE FROM ticks WHERE timestamp < ?", (cutoff,))
        deleted_count = cursor.rowcount or 0
        if deleted_count > 0:
            log_line(
                f"retention: deleted {deleted_count} rows older than {RETENTION_DAYS}d"
            )
        return deleted_count
    except sqlite3.Error as db_error:
        log_line(f"retention run failed: {db_error}")
        return 0
    finally:
        conn.close()


def _open_read_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(
        f"file:{SQLITE_DB_PATH}?mode=ro", uri=True, timeout=10
    )
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.row_factory = sqlite3.Row
    return conn


# --------------------------------------------------------------------------
# Broker-agnostic tick validation
# --------------------------------------------------------------------------

def _validate_and_prepare_tick(
    raw_tick: Any,
) -> Optional[Tuple[str, float, float, str]]:
    if not isinstance(raw_tick, dict):
        return None
    symbol = raw_tick.get("symbol")
    timestamp = raw_tick.get("timestamp")
    if not isinstance(symbol, str) or not symbol:
        return None
    try:
        timestamp_float = float(timestamp)
    except (TypeError, ValueError):
        return None
    payload_json = json.dumps(raw_tick, separators=(",", ":"))
    return (symbol, timestamp_float, time.time(), payload_json)


# --------------------------------------------------------------------------
# Async write queue
# --------------------------------------------------------------------------

_write_queue: Optional[asyncio.Queue] = None
_write_task_stats: Dict[str, int] = {"queued": 0, "written": 0, "dropped": 0}


async def _enqueue_ticks(raw_ticks: List[Any]) -> int:
    if _write_queue is None:
        return 0
    accepted = 0
    for raw_tick in raw_ticks:
        prepared = _validate_and_prepare_tick(raw_tick)
        if prepared is None:
            continue
        try:
            _write_queue.put_nowait(prepared)
            _write_task_stats["queued"] += 1
            accepted += 1
        except asyncio.QueueFull:
            _write_task_stats["dropped"] += 1
    return accepted


async def _writer_loop() -> None:
    """
    Batches queued rows and flushes to SQLite whenever the batch reaches
    WRITE_BATCH_SIZE OR WRITE_FLUSH_INTERVAL_SECONDS elapses (whichever
    is first).  On cancellation, flushes any remaining pending rows.
    """
    pending_rows: List[Tuple[str, float, float, str]] = []
    last_flush_at = time.time()
    while True:
        try:
            timeout_remaining = max(
                0.05,
                WRITE_FLUSH_INTERVAL_SECONDS - (time.time() - last_flush_at),
            )
            try:
                assert _write_queue is not None
                row = await asyncio.wait_for(
                    _write_queue.get(), timeout=timeout_remaining
                )
                pending_rows.append(row)
            except asyncio.TimeoutError:
                pass

            now = time.time()
            should_flush = len(pending_rows) >= WRITE_BATCH_SIZE or (
                pending_rows and (now - last_flush_at) >= WRITE_FLUSH_INTERVAL_SECONDS
            )
            if should_flush:
                rows_to_flush = pending_rows
                pending_rows = []
                written_count = await asyncio.to_thread(_write_batch_sync, rows_to_flush)
                _write_task_stats["written"] += written_count
                last_flush_at = now
        except asyncio.CancelledError:
            if pending_rows:
                with contextlib.suppress(Exception):
                    written_count = await asyncio.to_thread(_write_batch_sync, pending_rows)
                    _write_task_stats["written"] += written_count
                pending_rows = []
            raise
        except Exception as writer_error:
            log_line(f"writer loop error: {writer_error}")
            await asyncio.sleep(0.5)


async def _retention_loop() -> None:
    while True:
        try:
            await asyncio.to_thread(_run_retention_sync)
        except Exception as retention_error:
            log_line(f"retention loop error: {retention_error}")
        try:
            await asyncio.sleep(RETENTION_CHECK_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            raise


# --------------------------------------------------------------------------
# Optional ZMQ tap ingestion.  Disabled unless TICK_STORE_ZMQ_TAP_ENDPOINT
# is set.  When enabled, connects a SUB socket to the configured endpoint
# and pushes every received JSON-string message through _enqueue_ticks.
# --------------------------------------------------------------------------

async def _zmq_tap_loop() -> None:
    if not ZMQ_TAP_ENDPOINT:
        return
    try:
        import zmq
        import zmq.asyncio
    except ImportError as import_error:
        log_line(f"ZMQ tap requested but pyzmq missing: {import_error}")
        return

    context = zmq.asyncio.Context()
    subscriber_socket = context.socket(zmq.SUB)
    subscriber_socket.setsockopt(zmq.RCVHWM, 100000)
    subscriber_socket.setsockopt(zmq.LINGER, 0)
    subscriber_socket.setsockopt_string(zmq.SUBSCRIBE, "")
    subscriber_socket.connect(ZMQ_TAP_ENDPOINT)
    log_line(f"ZMQ tap connected to {ZMQ_TAP_ENDPOINT}")

    try:
        while True:
            try:
                raw_message = await asyncio.wait_for(
                    subscriber_socket.recv_string(), timeout=5.0
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                raise
            except Exception as recv_error:
                log_line(f"ZMQ tap recv error: {recv_error}")
                await asyncio.sleep(0.5)
                continue
            try:
                tick_data = json.loads(raw_message)
            except json.JSONDecodeError:
                continue
            await _enqueue_ticks([tick_data])
    except asyncio.CancelledError:
        pass
    finally:
        with contextlib.suppress(Exception):
            subscriber_socket.close()
        with contextlib.suppress(Exception):
            context.term()


# --------------------------------------------------------------------------
# FastAPI app
# --------------------------------------------------------------------------

app = FastAPI(title="tick_store", version="1.0.0")


@app.get("/health")
async def get_health():
    return {"status": "ok", "db_path": SQLITE_DB_PATH}


@app.post("/ingest")
async def post_ingest(request: Request):
    """
    Accept a single tick dict OR a list of tick dicts.  Response
    reports how many were validated and accepted vs. submitted.  A
    submitted tick that fails validation is silently dropped (this is
    a capture service, not a validator -- garbage in, filtered out).
    """
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="request body must be JSON")
    if isinstance(body, dict):
        raw_ticks = [body]
    elif isinstance(body, list):
        raw_ticks = body
    else:
        raise HTTPException(
            status_code=400, detail="body must be a JSON object or array"
        )
    accepted = await _enqueue_ticks(raw_ticks)
    return {"accepted": accepted, "submitted": len(raw_ticks)}


@app.get("/ticks")
async def get_ticks(
    symbol: str = Query(..., description="Symbol (case-sensitive exact match)"),
    start_ts: float = Query(0.0, description="Start timestamp inclusive"),
    end_ts: float = Query(
        0.0, description="End timestamp exclusive; 0 or omitted = now + 1d"
    ),
    limit: int = Query(1000, ge=1, le=QUERY_MAX_LIMIT),
):
    def _run_query():
        conn = _open_read_connection()
        try:
            end_bound = end_ts if end_ts > 0 else time.time() + 86400
            cursor = conn.execute(
                """
                SELECT symbol, timestamp, ingested_at, payload
                FROM ticks
                WHERE symbol = ? AND timestamp >= ? AND timestamp < ?
                ORDER BY timestamp
                LIMIT ?
                """,
                (symbol, start_ts, end_bound, limit),
            )
            rows = cursor.fetchall()
            return [
                {
                    "symbol": row["symbol"],
                    "timestamp": row["timestamp"],
                    "ingested_at": row["ingested_at"],
                    "payload": json.loads(row["payload"]),
                }
                for row in rows
            ]
        finally:
            conn.close()

    result = await asyncio.to_thread(_run_query)
    return {"count": len(result), "ticks": result}


@app.get("/symbols")
async def get_symbols():
    def _run_query():
        conn = _open_read_connection()
        try:
            cursor = conn.execute(
                """
                SELECT symbol, COUNT(*) AS row_count,
                       MIN(timestamp) AS earliest_timestamp,
                       MAX(timestamp) AS latest_timestamp
                FROM ticks
                GROUP BY symbol
                ORDER BY symbol
                """
            )
            return [dict(row) for row in cursor.fetchall()]
        finally:
            conn.close()

    result = await asyncio.to_thread(_run_query)
    return {"symbols": result}


@app.get("/stats")
async def get_stats():
    def _run_query():
        conn = _open_read_connection()
        try:
            cursor = conn.execute("SELECT COUNT(*) AS n FROM ticks")
            row = cursor.fetchone()
            total_rows = row["n"] if row else 0
            try:
                db_size_bytes = os.path.getsize(SQLITE_DB_PATH)
            except OSError:
                db_size_bytes = 0
            return {"total_rows": total_rows, "db_bytes": db_size_bytes}
        finally:
            conn.close()

    result = await asyncio.to_thread(_run_query)
    result["queued_total"] = _write_task_stats["queued"]
    result["written_total"] = _write_task_stats["written"]
    result["dropped_total"] = _write_task_stats["dropped"]
    return result


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

async def main_async() -> None:
    global _write_queue

    log_line(
        f"starting; db={SQLITE_DB_PATH} http={HTTP_HOST}:{HTTP_PORT} "
        f"zmq_tap={ZMQ_TAP_ENDPOINT or '(disabled)'} "
        f"retention={RETENTION_DAYS}d"
    )

    _init_database_schema()
    _write_queue = asyncio.Queue(maxsize=INGEST_QUEUE_MAXSIZE)

    background_tasks: List[asyncio.Task] = []
    background_tasks.append(asyncio.create_task(_writer_loop(), name="writer"))
    background_tasks.append(asyncio.create_task(_retention_loop(), name="retention"))
    if ZMQ_TAP_ENDPOINT:
        background_tasks.append(asyncio.create_task(_zmq_tap_loop(), name="zmq-tap"))

    stop_event = asyncio.Event()
    event_loop = asyncio.get_running_loop()
    for shutdown_signal in (signal.SIGTERM, signal.SIGINT):
        try:
            event_loop.add_signal_handler(shutdown_signal, stop_event.set)
        except NotImplementedError:
            pass

    uvicorn_config = uvicorn.Config(
        app=app,
        host=HTTP_HOST,
        port=HTTP_PORT,
        log_level="warning",
        access_log=False,
    )
    uvicorn_server = uvicorn.Server(uvicorn_config)
    server_task = asyncio.create_task(uvicorn_server.serve(), name="uvicorn")
    background_tasks.append(server_task)

    log_line("all subsystems started; awaiting stop signal")

    await stop_event.wait()
    log_line("stop signal received; shutting down")

    uvicorn_server.should_exit = True

    for task in background_tasks:
        task.cancel()
    for task in background_tasks:
        with contextlib.suppress(Exception, asyncio.CancelledError):
            await task

    log_line("clean exit")


def main() -> None:
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
