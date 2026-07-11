"""
diag_bidask.py -- Standalone diagnostic for the ANGEL_BID_ASK_IS_SWAPPED
env flag.

Some Angel SmartAPI SDK builds have historically shipped with
best_5_buy_data / best_5_sell_data reporting the OPPOSITE side (i.e. the
"buy" list actually contains asks, and vice versa).  This one-shot
script subscribes to a single NSE cash equity symbol in mode 3
(snap-quote) during market hours, prints several depth snapshots, and
reports whether the labels appear correct or swapped.

Run it during trading hours (Mon-Fri 09:15-15:30 IST).  Outside that
window the depth arrays may be empty or stale and the diagnosis will be
unreliable.

Usage:
    python3 diag_bidask.py

Environment variables:
    ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PASSWORD, ANGEL_TOTP_SECRET
        Same as alpha_decay_lite.py -- required.
    DIAG_SYMBOL   (default "RELIANCE")
    DIAG_TOKEN    (optional; skips scrip-master lookup if provided)
    DIAG_SNAPSHOTS (default 5) -- how many snapshots to collect before
        diagnosing.
    DIAG_TIMEOUT_SECONDS (default 60) -- upper bound; if we haven't
        collected DIAG_SNAPSHOTS snapshots by then, diagnose with what
        we have and exit.

Interpretation of output:
    A correctly-labelled feed has best_5_buy_data[0].price (best bid)
    STRICTLY BELOW best_5_sell_data[0].price (best ask), and typically
    the last traded price sits between them.  If the "buy" side
    consistently reports HIGHER prices than the "sell" side, the SDK
    build has them swapped -- set ANGEL_BID_ASK_IS_SWAPPED=1 in your
    .env.
"""

import os
import sys
import time
import threading

os.environ["TZ"] = "Asia/Kolkata"
if hasattr(time, "tzset"):
    time.tzset()

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


SYMBOL_TO_DIAGNOSE = os.getenv("DIAG_SYMBOL", "RELIANCE").strip().upper()
NUM_SNAPSHOTS_TO_COLLECT = int(os.getenv("DIAG_SNAPSHOTS", "5"))
DIAG_TIMEOUT_SECONDS = float(os.getenv("DIAG_TIMEOUT_SECONDS", "60"))
SCRIP_MASTER_URL = os.getenv(
    "SCRIP_MASTER_URL",
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
)
ANGEL_API_KEY = os.getenv("ANGEL_API_KEY", "")
ANGEL_CLIENT_CODE = os.getenv("ANGEL_CLIENT_CODE", "")
ANGEL_PASSWORD = os.getenv("ANGEL_PASSWORD", "")
ANGEL_TOTP_SECRET = os.getenv("ANGEL_TOTP_SECRET", "")


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def diagnose_snapshots_and_print(collected_snapshots):
    print("")
    print("=" * 68)
    if not collected_snapshots:
        print("NO SNAPSHOTS COLLECTED -- ensure you ran this during market hours")
        print("=" * 68)
        return

    total_count = len(collected_snapshots)
    # A correctly-labelled feed has buy[0].price < sell[0].price.
    wrong_order_count = sum(
        1
        for snap in collected_snapshots
        if snap["best_buy_first_price"] > snap["best_sell_first_price"] > 0
    )
    buy_above_last_traded_price = sum(
        1
        for snap in collected_snapshots
        if snap["best_buy_first_price"] > snap["last_traded_price"] > 0
    )
    sell_below_last_traded_price = sum(
        1
        for snap in collected_snapshots
        if 0 < snap["best_sell_first_price"] < snap["last_traded_price"]
    )

    print(f"symbol                              : {SYMBOL_TO_DIAGNOSE}")
    print(f"snapshots collected                 : {total_count}")
    print(f"buy[0].price > sell[0].price        : {wrong_order_count} / {total_count}")
    print(f"buy[0].price > last_traded_price    : {buy_above_last_traded_price} / {total_count}")
    print(f"sell[0].price < last_traded_price   : {sell_below_last_traded_price} / {total_count}")
    print("")

    majority = max(1, total_count // 2)
    looks_swapped = wrong_order_count >= majority or (
        buy_above_last_traded_price >= majority
        and sell_below_last_traded_price >= majority
    )
    if looks_swapped:
        print(">>> DIAGNOSIS: buy/sell labels look SWAPPED")
        print(">>> Set ANGEL_BID_ASK_IS_SWAPPED=1 in your .env")
    else:
        print(">>> DIAGNOSIS: buy/sell labels look CORRECT (buy=bid, sell=ask)")
        print(">>> Leave ANGEL_BID_ASK_IS_SWAPPED unset (or =0)")
    print("=" * 68)


def main():
    if not (ANGEL_API_KEY and ANGEL_CLIENT_CODE and ANGEL_PASSWORD and ANGEL_TOTP_SECRET):
        print(
            "ERROR: missing one or more Angel credentials in .env "
            "(ANGEL_API_KEY / ANGEL_CLIENT_CODE / ANGEL_PASSWORD / ANGEL_TOTP_SECRET)"
        )
        sys.exit(2)

    try:
        import requests
        import pyotp
        from SmartApi import SmartConnect
        from SmartApi.smartWebSocketV2 import SmartWebSocketV2
    except ImportError as import_error:
        print(f"ERROR: required package missing: {import_error}")
        print("Install requirements: pip install -r requirements.txt")
        sys.exit(2)

    # Resolve token (skip scrip master fetch if DIAG_TOKEN provided).
    diag_token_override = os.getenv("DIAG_TOKEN")
    if diag_token_override:
        resolved_token = str(diag_token_override).strip()
        log(f"using DIAG_TOKEN override: {resolved_token}")
    else:
        log("fetching Angel scrip master ...")
        response = requests.get(SCRIP_MASTER_URL, timeout=60)
        response.raise_for_status()
        scrip_master_entries = response.json()
        resolved_token = None
        target_trading_symbol = f"{SYMBOL_TO_DIAGNOSE}-EQ"
        for entry in scrip_master_entries:
            if entry.get("exch_seg") != "NSE":
                continue
            if entry.get("symbol") == target_trading_symbol:
                resolved_token = str(entry.get("token"))
                break
        if not resolved_token:
            print(
                f"ERROR: could not find NSE token for {target_trading_symbol} "
                f"in scrip master.  Check DIAG_SYMBOL or provide DIAG_TOKEN."
            )
            sys.exit(2)
        log(f"resolved {target_trading_symbol} -> token={resolved_token}")

    # Login
    log("Angel login ...")
    smart_connect_client = SmartConnect(api_key=ANGEL_API_KEY)
    current_totp = pyotp.TOTP(ANGEL_TOTP_SECRET).now()
    session_response = smart_connect_client.generateSession(
        ANGEL_CLIENT_CODE, ANGEL_PASSWORD, current_totp
    )
    if not session_response or not session_response.get("status"):
        print(f"ERROR: login rejected: {session_response}")
        sys.exit(2)
    auth_token = session_response["data"]["jwtToken"]
    feed_token = smart_connect_client.getfeedToken()

    websocket_client = SmartWebSocketV2(
        auth_token, ANGEL_API_KEY, ANGEL_CLIENT_CODE, feed_token
    )
    collected_snapshots = []
    diagnosis_completed = threading.Event()

    def on_open_callback(_ws):
        websocket_client.subscribe(
            "diag-bidask",
            3,
            [{"exchangeType": 1, "tokens": [resolved_token]}],
        )
        log(f"subscribed to {SYMBOL_TO_DIAGNOSE} in mode 3; awaiting depth data ...")

    def on_data_callback(_ws, market_data_message):
        if diagnosis_completed.is_set():
            return
        best_5_buy_levels = market_data_message.get("best_5_buy_data") or []
        best_5_sell_levels = market_data_message.get("best_5_sell_data") or []
        last_traded_price = (
            market_data_message.get("last_traded_price") or 0
        ) / 100.0
        best_buy_first_price = (
            ((best_5_buy_levels[0].get("price") or 0) / 100.0)
            if best_5_buy_levels
            else 0.0
        )
        best_sell_first_price = (
            ((best_5_sell_levels[0].get("price") or 0) / 100.0)
            if best_5_sell_levels
            else 0.0
        )

        if best_buy_first_price == 0.0 and best_sell_first_price == 0.0:
            # No depth in this snapshot; wait for the next one.
            return

        snapshot_index = len(collected_snapshots) + 1
        collected_snapshots.append({
            "last_traded_price": last_traded_price,
            "best_buy_first_price": best_buy_first_price,
            "best_sell_first_price": best_sell_first_price,
        })
        log(
            f"snapshot #{snapshot_index}: "
            f"LTP={last_traded_price:.2f} "
            f"best_5_buy_data[0].price={best_buy_first_price:.2f} "
            f"best_5_sell_data[0].price={best_sell_first_price:.2f}"
        )

        if len(collected_snapshots) >= NUM_SNAPSHOTS_TO_COLLECT:
            diagnosis_completed.set()
            diagnose_snapshots_and_print(collected_snapshots)
            try:
                websocket_client.close_connection()
            except Exception as close_error:
                log(f"close_connection error: {close_error}")

    def on_error_callback(_ws, error):
        log(f"websocket error: {error}")

    def on_close_callback(_ws):
        log("websocket closed")

    websocket_client.on_open = on_open_callback
    websocket_client.on_data = on_data_callback
    websocket_client.on_error = on_error_callback
    websocket_client.on_close = on_close_callback

    def timeout_watchdog():
        # If we haven't collected enough snapshots in DIAG_TIMEOUT_SECONDS,
        # diagnose what we have and force-exit.  Prevents an indefinite
        # hang if the script is run outside market hours or the
        # subscription silently fails.
        time.sleep(DIAG_TIMEOUT_SECONDS)
        if diagnosis_completed.is_set():
            return
        log(
            f"TIMEOUT after {DIAG_TIMEOUT_SECONDS:.0f}s -- "
            f"collected {len(collected_snapshots)} snapshot(s)"
        )
        diagnose_snapshots_and_print(collected_snapshots)
        # os._exit rather than sys.exit -- the SmartWebSocketV2 thread
        # holds this process alive; only os._exit forces the whole
        # process down.
        os._exit(0 if collected_snapshots else 1)

    threading.Thread(target=timeout_watchdog, name="diag-timeout", daemon=True).start()

    log("entering websocket_client.connect() (blocking)")
    try:
        websocket_client.connect()
    except Exception as connect_error:
        log(f"connect() ended: {connect_error}")


if __name__ == "__main__":
    main()
