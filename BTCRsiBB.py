"""
=====================================================================================
Delta Exchange — BTC index EMA(5, 15, 45) Crossover Scanner (1h)
=====================================================================================

Instrument : Bitcoin only — Delta Exchange India BTC index (.DEXBTUSD). Nothing else is scanned.
Data       : Delta Exchange candles API (api.india.delta.exchange /v2/history/candles).
Timeframe  : 60 minutes (set by CANDLE_MINUTES). Only CLOSED candles are used, never the forming one.
Indicators : EMA 5 / 15 / 45 (close). RSI (14, close) is shown in the alert only — it does not filter.

BUY  (on the latest closed 1h candle)
      1. EMA15 was at or below EMA45 on the previous candle and is above it now (fresh cross up)
      2. EMA5 is above EMA15
      Entry = signal candle HIGH       Stop Loss = signal candle LOW

SELL (mirror image)
      1. EMA15 was at or above EMA45 on the previous candle and is below it now (fresh cross down)
      2. EMA5 is below EMA15
      Entry = signal candle LOW        Stop Loss = signal candle HIGH

STATELESS  : no file is read or written. Every run looks at ONLY the latest closed candle
             and alerts only if that candle closed within the last SIGNAL_MAX_AGE_MIN
             minutes. Run it once per candle (every 60 min, just after the close) and each
             candle is alerted exactly once. Do not trigger it more often than that, or the
             same candle can alert twice inside the window. A run delayed past the window
             skips that candle (a late alert is not sent).

Usage
-----
    python BTCRsiBB.py              # normal run — schedule it every 60 min, just after a 1h close
    python BTCRsiBB.py --dry-run    # log the alert instead of sending it
=====================================================================================
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from Indicators.RSI_indicator import calculate_rsi

try:
    from Telegram_Swing import Send_Swing_Telegram_Message
except ImportError:
    def Send_Swing_Telegram_Message(msg):
        print(f"\n--- TELEGRAM ALERT (no sender configured) ---\n{msg}\n")
        return False


# =====================================================================================
# CONFIG
# =====================================================================================

# ---- Data source: Delta Exchange ----
DELTA_BASE_URL = "https://api.india.delta.exchange"    # global site: "https://api.delta.exchange" (symbol BTCUSDT there)
# Bitcoin only. ".DEXBTUSD" = Delta's BTC INDEX price (built from spot markets) — this is the series
# shown on the Delta chart / spot charts. "BTCUSD" = the perpetual contract's own price, which trades a
# few dollars away from the index (about $25 below it when this was checked).
SYMBOL = ".DEXBTUSD"
CANDLES_URL = f"{DELTA_BASE_URL}/v2/history/candles"

# ---- Timeframe: ONE setting, everything else is derived from it ----
CANDLE_MINUTES = 60              # candle size in minutes (if changed, change RESOLUTION below too)
RESOLUTION = "1h"                                      # Delta rejects "60m"; it allows only
                                                       # 5s 1m 3m 5m 15m 30m 1h 2h 4h 6h 1d 1w
CANDLE_SECONDS = CANDLE_MINUTES * 60
TF = f"{CANDLE_MINUTES}m"                              # short label for logs
TIMEFRAME_LABEL = f"{CANDLE_MINUTES} Minutes"          # shown in the Telegram alert
LOOKBACK_DAYS = 30               # ~720 candles at 1h — plenty for RSI to settle, one request

# ---- Indicators (defaults) ----
EMA_FAST = 5
EMA_MID = 15
EMA_SLOW = 45
RSI_LENGTH = 14

# ---- Duplicate control (no state file) ----
# Alert only if the signal candle closed at most this many minutes ago. Keep it BELOW the candle
# size: runs that are one candle apart can then never alert the same candle twice. Raise it to
# tolerate later runs; the cost is a possible duplicate if the scanner is triggered more often.
SIGNAL_MAX_AGE_MIN = 25

# ---- Robustness ----
MIN_CANDLES = 100                # fewer than this -> skip the run (indicators not reliable)
SEND_RETRIES = 3                 # Telegram attempts per alert (nothing is retried across runs)

TIMEZONE = ZoneInfo("Asia/Kolkata")
HTTP_RETRIES = 3

DRY_RUN = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")


# =====================================================================================
# LOGGING (IST timestamps)
# =====================================================================================

class ISTFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, TIMEZONE).strftime("%Y-%m-%d %H:%M:%S IST")


_handler = logging.StreamHandler()
_handler.setFormatter(ISTFormatter("%(asctime)s | %(levelname)s | %(message)s"))
log = logging.getLogger("BTC_EMA")
log.addHandler(_handler)
log.setLevel(os.environ.get("LOG_LEVEL", "INFO").upper())
log.propagate = False


# =====================================================================================
# UTIL
# =====================================================================================

def safe_get(url, params=None, timeout=15, retries=HTTP_RETRIES):
    """requests.get() with retries + backoff. Never raises — returns None on failure."""
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            log.debug(f"GET failed ({attempt}/{retries}) {url}: {e}")
            if attempt < retries:
                time.sleep(attempt)
    return None


def ist(ts):
    return datetime.fromtimestamp(ts, TIMEZONE)


def now_ts():
    return int(time.time())


# =====================================================================================
# DATA
# =====================================================================================

def fetch_closed_candles():
    """CLOSED 1h BTC candles, oldest first, with EMA_fast / EMA_mid / EMA_slow and RSI. None on any problem."""
    now = now_ts()
    params = {"symbol": SYMBOL, "resolution": RESOLUTION,
              "start": now - LOOKBACK_DAYS * 86400, "end": now}
    data = safe_get(CANDLES_URL, params)
    result = data.get("result") if isinstance(data, dict) else None
    if not result:
        return None

    df = pd.DataFrame(result)
    if not {"open", "high", "low", "close", "time"}.issubset(df.columns):
        return None
    for col in ["open", "high", "low", "close", "time"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["open", "high", "low", "close", "time"])

    df["open_ts"] = df["time"].astype("int64")
    df.loc[df["open_ts"] > 10**12, "open_ts"] //= 1000        # ms -> s
    df["close_ts"] = df["open_ts"] + CANDLE_SECONDS
    df = df.drop_duplicates("open_ts").sort_values("open_ts")   # Delta returns NEWEST first
    df = df[df["close_ts"] <= now].reset_index(drop=True)      # drop the forming candle (Delta includes it)

    if len(df) < MIN_CANDLES:
        return None
    for col, span in (("EMA_fast", EMA_FAST), ("EMA_mid", EMA_MID), ("EMA_slow", EMA_SLOW)):
        df[col] = df["close"].ewm(span=span, min_periods=span, adjust=False).mean()
    df = calculate_rsi(df, length=RSI_LENGTH)
    return df


# =====================================================================================
# RULES (pure function — easy to test / backtest)
# =====================================================================================

def detect_signal(df, i):
    """
    "BUY", "SELL" or None for the CLOSED candle at row `i` of `df`.
    A signal needs EMA_mid to cross EMA_slow on this very candle, with EMA_fast on the same side.
    """
    if i < 1:
        return None
    c, p = df.iloc[i], df.iloc[i - 1]

    # the previous candle must be the one right before — no gaps in the data
    if c["open_ts"] - p["open_ts"] != CANDLE_SECONDS:
        return None
    if pd.isna([c["EMA_fast"], c["EMA_mid"], c["EMA_slow"], p["EMA_mid"], p["EMA_slow"]]).any():
        return None

    if p["EMA_mid"] <= p["EMA_slow"] and c["EMA_mid"] > c["EMA_slow"] and c["EMA_fast"] > c["EMA_mid"]:
        return "BUY"
    if p["EMA_mid"] >= p["EMA_slow"] and c["EMA_mid"] < c["EMA_slow"] and c["EMA_fast"] < c["EMA_mid"]:
        return "SELL"
    return None


# =====================================================================================
# ALERT
# =====================================================================================

def build_message(side, candle):
    closed_at = ist(int(candle["close_ts"])).strftime("%Y-%m-%d %H:%M IST")
    if side == "BUY":
        title, signal = "BTC BUY SETUP", f"EMA {EMA_MID} crossed above EMA {EMA_SLOW}"
        entry, sl = float(candle["high"]), float(candle["low"])
        entry_note, sl_note = "Signal Candle High", "Signal Candle Low"
    else:
        title, signal = "BTC SELL SETUP", f"EMA {EMA_MID} crossed below EMA {EMA_SLOW}"
        entry, sl = float(candle["low"]), float(candle["high"])
        entry_note, sl_note = "Signal Candle Low", "Signal Candle High"

    return (
        f"{title}\n\n"
        f"Timeframe: {TIMEFRAME_LABEL}\n"
        f"Signal: {signal}\n"
        f"RSI: {float(candle['RSI']):.2f}\n"
        f"EMA {EMA_FAST} / {EMA_MID} / {EMA_SLOW}: {float(candle['EMA_fast']):,.2f} / "
        f"{float(candle['EMA_mid']):,.2f} / {float(candle['EMA_slow']):,.2f}\n"
        f"Entry: {entry:,.2f} ({entry_note})\n"
        f"Stop Loss: {sl:,.2f} ({sl_note})\n"
        f"Candle Close: {float(candle['close']):,.2f}\n"
        f"Signal Time: {closed_at}"
    )


def send_alert(message):
    if DRY_RUN:
        log.info(f"[DRY RUN] Telegram message not sent:\n{message}")
        return True
    for attempt in range(1, SEND_RETRIES + 1):
        if Send_Swing_Telegram_Message(message):
            return True
        if attempt < SEND_RETRIES:
            time.sleep(attempt * 2)
    return False


# =====================================================================================
# MAIN
# =====================================================================================

def main():
    global DRY_RUN
    parser = argparse.ArgumentParser(description="BTC EMA(5,15,45) crossover 1h scanner")
    parser.add_argument("--dry-run", action="store_true", help="log alerts instead of sending them")
    DRY_RUN = DRY_RUN or parser.parse_args().dry_run

    log.info(f"=== BTC EMA scan started{' [DRY RUN]' if DRY_RUN else ''} ===")

    df = fetch_closed_candles()
    if df is None or df.empty:
        log.error(f"Not enough {TF} BTC candle data (API failure or missing data) — skipped this run.")
        return

    i = len(df) - 1                                   # the latest CLOSED candle only
    candle = df.iloc[i]
    when = ist(int(candle["open_ts"])).strftime("%Y-%m-%d %H:%M")
    age_min = (now_ts() - int(candle["close_ts"])) / 60
    side = detect_signal(df, i)
    log.info(f"{TF} candle {when} IST (closed {age_min:.0f} min ago) | close {float(candle['close']):,.2f} | "
             f"EMA {float(candle['EMA_fast']):,.2f} / {float(candle['EMA_mid']):,.2f} / {float(candle['EMA_slow']):,.2f} | "
             f"RSI {float(candle['RSI']):.2f} | {side or 'no signal'}")
    if not side:
        return

    if age_min > SIGNAL_MAX_AGE_MIN:
        # stateless: an older candle was due on an earlier run — alerting now could repeat it
        log.warning(f"{side} on a candle that closed {age_min:.0f} min ago (limit {SIGNAL_MAX_AGE_MIN} min) "
                    f"— too old, not alerted.")
        return

    if not send_alert(build_message(side, candle)):
        log.error(f"Telegram send FAILED for the {side} at {when} IST after {SEND_RETRIES} attempts.")
        sys.exit(1)                                   # red run in the workflow, so a lost alert is visible
    log.info(f"{side} alert sent for the {when} IST candle.")
    log.info("=== Run complete ===")


if __name__ == "__main__":
    main()
