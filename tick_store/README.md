# tick_store

Standalone, broker-agnostic tick capture service. Records incoming tick
data to a local SQLite file and serves reads through a small FastAPI
query layer. Designed for cheap single-core VPS boxes.

**This service is independent of `alpha_decay_lite.py`** — it is not
part of the alerting pipeline and does not need to be running for
alerts to fire. Runs it if you want a local historical tick archive
for backtesting, replay, or debugging.

## What counts as a "tick"

Any JSON object with at least:

- `symbol` — non-empty string
- `timestamp` — number (seconds since epoch, float or int)

Every other field is stored verbatim in the SQLite `payload` column as
a JSON string. Downstream consumers can decode whatever schema the
producer used — the store makes no assumptions about broker-specific
field names.

## Install & run

```bash
cd tick_store
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env       # then edit paths / port / retention
python3 tick_store_service.py
```

By default it listens on `127.0.0.1:8765` and writes to
`./tick_store.sqlite` in the working directory.

## Ingest — two paths

### 1. HTTP POST /ingest

```bash
curl -X POST http://127.0.0.1:8765/ingest \
    -H 'Content-Type: application/json' \
    -d '{"symbol":"RELIANCE","timestamp":1720000000.5,"last_traded_price":2500.5}'
```

Or an array in one call:

```bash
curl -X POST http://127.0.0.1:8765/ingest \
    -H 'Content-Type: application/json' \
    -d '[{"symbol":"TCS","timestamp":1720000001.0,"ltp":3800},{"symbol":"INFY","timestamp":1720000001.5,"ltp":1500}]'
```

Response:

```json
{"accepted": 2, "submitted": 2}
```

### 2. ZMQ SUB tap (optional)

Set `TICK_STORE_ZMQ_TAP_ENDPOINT` in `.env`. The service opens a SUB
socket and connects to that endpoint; every JSON-string message it
receives is written the same way as HTTP POSTs.

To tap Alpha-Decay Lite's tick stream, use the same value as its
`TICK_STREAM_IPC_ENDPOINT` (default: `ipc:///tmp/alpha_decay_ticks.sock`).
The tick_store then captures every tick that Process A publishes,
without affecting the alerting pipeline at all.

## Query API

All endpoints return JSON.

| Endpoint | Description |
|---|---|
| `GET /health` | Liveness check |
| `POST /ingest` | Ingest tick(s) — dict or list of dicts |
| `GET /ticks?symbol=X&start_ts=T1&end_ts=T2&limit=N` | Query ticks for one symbol in a time range |
| `GET /symbols` | List known symbols with row counts + earliest/latest timestamps |
| `GET /stats` | Total rows, DB size on disk, cumulative queue/write/drop counters |

Timestamps are seconds since epoch. `end_ts=0` (or omitted) means
"open-ended to the future". `limit` is capped by
`TICK_STORE_QUERY_MAX_LIMIT` (default 10000).

Example:

```bash
curl 'http://127.0.0.1:8765/ticks?symbol=RELIANCE&start_ts=1720000000&limit=5'
```

## Storage layout

Single SQLite file at `TICK_STORE_DB_PATH`. Schema:

```sql
CREATE TABLE ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    timestamp REAL NOT NULL,     -- caller-provided event time
    ingested_at REAL NOT NULL,   -- server-side receive time
    payload TEXT NOT NULL        -- original JSON, verbatim
);
CREATE INDEX ix_ticks_symbol_ts ON ticks (symbol, timestamp);
CREATE INDEX ix_ticks_ts ON ticks (timestamp);
```

WAL mode is enabled so queries can run concurrently with writes without
blocking. Writes are batched (500 rows or 2s, whichever hits first)
to keep fsync overhead low.

## Retention

Rows older than `TICK_STORE_RETENTION_DAYS` are deleted by a background
sweep that runs every `TICK_STORE_RETENTION_INTERVAL_SECONDS`. This is
based on the caller-provided `timestamp` column, not the ingest time.

If you want to keep everything, set retention to a very large value
(e.g. `TICK_STORE_RETENTION_DAYS=36500`). SQLite will grow linearly
with tick volume — plan disk accordingly.

## Operational notes

- Ingest queue overflow (very unlikely at target rates) counts as
  `dropped_total` in `/stats`. Raise `TICK_STORE_INGEST_QUEUE_MAXSIZE`
  if you see non-zero values.
- Ticks with malformed schema (missing `symbol` or `timestamp`) are
  silently dropped and NOT counted as accepted. This is a capture
  service, not a validator.
- Graceful shutdown (SIGTERM / SIGINT / Ctrl-C) flushes any pending
  batch before exit.
- No auth on `/ingest` or the query endpoints. Bind to `127.0.0.1`
  and put a reverse proxy in front if exposing beyond localhost.
