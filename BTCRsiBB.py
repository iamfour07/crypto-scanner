"""
=====================================================================================
CoinDCX Futures — BTC_USDT RSI(14) + Bollinger Band(20, 2) Breakout Scanner (1H)
=====================================================================================

Instrument : Bitcoin only — B-BTC_USDT. Nothing else is scanned.
Timeframe  : 1 Hour. Only CLOSED candles are used, never the forming one.
Indicators : Bollinger Bands (20, 2, close) and RSI (14, close) — TradingView defaults,
             from the shared Indicators/ package.

BUY  (all must be true for the latest closed 1H candle)
      1. close  >  its upper Bollinger Band
      2. the previous TWO candles each closed  <  their OWN upper band
         (=> this is the first breakout candle)
      3. RSI  >  50
      Entry = breakout candle HIGH     Stop Loss = breakout candle LOW

SELL (mirror image)
      1. close  <  its lower Bollinger Band
      2. the previous TWO candles each closed  >  their OWN lower band
      3. RSI  <  50
      Entry = breakdown candle LOW     Stop Loss = breakdown candle HIGH

Duplicates : BTCSignalState.json (written atomically) remembers the last 1H candle that
             was processed, so a candle is never alerted twice. If Telegram fails the
             candle is NOT marked processed and is retried on the next run (for up to
             MAX_CATCHUP_CANDLES candles, so a late cron run does not miss a signal).

Usage
-----
    python BTCRsiBB.py              # normal run — schedule it hourly, just after a 1H close
    python BTCRsiBB.py --dry-run    # log the alert instead of sending it; state is NOT saved
=====================================================================================
"""

import argparse
import json
import logging
import os
import sys
import tempfile
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from Indicators.RSI_indicator import calculate_rsi
from Indicators.bollinger_band_indicator import calculate_bollinger

try:
    from Telegram_Swing import Send_Swing_Telegram_Message
except ImportError:
    def Send_Swing_Telegram_Message(msg):
        print(f"\n--- TELEGRAM ALERT (no sender configured) ---\n{msg}\n")
        return False


# =====================================================================================
# CONFIG
# =====================================================================================

PAIR = "B-BTC_USDT"
RESOLUTION = "30"                # 1-hour candles
CANDLE_SECONDS = 3600
LOOKBACK_DAYS = 60               # ~720 candles — long enough for RSI to match TradingView

# ---- Indicators (defaults) ----
BB_LENGTH = 20
BB_MULT = 2.0
RSI_LENGTH = 14
RSI_LEVEL = 50                   # BUY needs RSI > 50, SELL needs RSI < 50

# ---- Robustness ----
MIN_CANDLES = 100                # fewer than this -> skip the run (indicators not reliable)
MAX_CATCHUP_CANDLES = 3          # closed candles missed by a late / failed run that are still alerted

STATE_FILE = "BTCSignalState.json"
TIMEZONE = ZoneInfo("Asia/Kolkata")
HTTP_RETRIES = 3

DRY_RUN = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")

CANDLES_URL = "https://public.coindcx.com/market_data/candlesticks"


# =====================================================================================
# LOGGING (IST timestamps)
# =====================================================================================

class ISTFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, TIMEZONE).strftime("%Y-%m-%d %H:%M:%S IST")


_handler = logging.StreamHandler()
_handler.setFormatter(ISTFormatter("%(asctime)s | %(levelname)s | %(message)s"))
log = logging.getLogger("BTC_RSI_BB")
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
# STATE — BTCSignalState.json
# =====================================================================================
#   {
#     "last_processed_ts": <open_ts of the last 1H candle handled>,
#     "last_signal": "BUY" | "SELL" | null,
#     "last_alert": "YYYY-MM-DD HH:MM IST"   (close time of the last alerted candle)
#   }

EMPTY_STATE = {"last_processed_ts": None, "last_signal": None, "last_alert": None}


def load_state():
    """A missing file starts empty. A corrupt file stops the run — never silently overwritten."""
    if not os.path.exists(STATE_FILE):
        return dict(EMPTY_STATE)
    try:
        with open(STATE_FILE) as f:
            data = json.load(f)
    except Exception as e:
        log.error(f"{STATE_FILE} is unreadable ({e}) — fix or delete it. Nothing was changed.")
        sys.exit(1)
    if not isinstance(data, dict):
        log.error(f"{STATE_FILE} is not a JSON object — fix or delete it.")
        sys.exit(1)
    return {**EMPTY_STATE, **data}


def save_state(state):
    """Atomic write: temp file in the same folder, then os.replace()."""
    folder = os.path.dirname(os.path.abspath(STATE_FILE))
    fd, tmp = tempfile.mkstemp(prefix=".btc-", suffix=".json", dir=folder)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(state, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, STATE_FILE)
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


# =====================================================================================
# DATA
# =====================================================================================

def fetch_closed_candles():
    """CLOSED 1H BTC candles, oldest first, with BB_upper / BB_lower and RSI. None on any problem."""
    now = now_ts()
    params = {"pair": PAIR, "from": now - LOOKBACK_DAYS * 86400, "to": now,
              "resolution": RESOLUTION, "pcode": "f"}
    data = safe_get(CANDLES_URL, params)
    if not isinstance(data, dict) or not data.get("data"):
        return None

    df = pd.DataFrame(data["data"])
    if not {"open", "high", "low", "close", "time"}.issubset(df.columns):
        return None
    for col in ["open", "high", "low", "close", "time"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["open", "high", "low", "close", "time"])

    df["open_ts"] = df["time"].astype("int64")
    df.loc[df["open_ts"] > 10**12, "open_ts"] //= 1000        # ms -> s
    df["close_ts"] = df["open_ts"] + CANDLE_SECONDS
    df = df.drop_duplicates("open_ts").sort_values("open_ts")
    df = df[df["close_ts"] <= now].reset_index(drop=True)      # drop the forming candle

    if len(df) < MIN_CANDLES:
        return None
    df = calculate_bollinger(df, length=BB_LENGTH, mult=BB_MULT)
    df = calculate_rsi(df, length=RSI_LENGTH)
    return df


# =====================================================================================
# RULES (pure function — easy to test / backtest)
# =====================================================================================

def detect_signal(df, i):
    """
    "BUY", "SELL" or None for the CLOSED candle at row `i` of `df`.
    Each of the previous two candles is compared with ITS OWN band value.
    """
    if i < 2:
        return None
    c, p1, p2 = df.iloc[i], df.iloc[i - 1], df.iloc[i - 2]

    # the two previous candles must be the two hours right before — no gaps in the data
    if c["open_ts"] - p2["open_ts"] != 2 * CANDLE_SECONDS or c["open_ts"] - p1["open_ts"] != CANDLE_SECONDS:
        return None
    if pd.isna([c["RSI"], c["BB_upper"], c["BB_lower"], p1["BB_upper"], p1["BB_lower"],
                p2["BB_upper"], p2["BB_lower"]]).any():
        return None

    if (c["close"] > c["BB_upper"] and p1["close"] < p1["BB_upper"]
            and p2["close"] < p2["BB_upper"] and c["RSI"] > RSI_LEVEL):
        return "BUY"
    if (c["close"] < c["BB_lower"] and p1["close"] > p1["BB_lower"]
            and p2["close"] > p2["BB_lower"] and c["RSI"] < RSI_LEVEL):
        return "SELL"
    return None


def pending_rows(df, last_processed_ts):
    """
    Row positions of the closed candles still to be processed, oldest first.
    First ever run: only the latest closed candle (no alerts for old history).
    """
    if last_processed_ts is None:
        return [len(df) - 1]
    rows = [i for i in range(len(df)) if int(df.at[i, "open_ts"]) > last_processed_ts]
    if len(rows) > MAX_CATCHUP_CANDLES:
        log.warning(f"{len(rows) - MAX_CATCHUP_CANDLES} older unprocessed candle(s) skipped — "
                    f"only the latest {MAX_CATCHUP_CANDLES} are checked")
        rows = rows[-MAX_CATCHUP_CANDLES:]
    return rows


# =====================================================================================
# ALERT
# =====================================================================================

def build_message(side, candle):
    closed_at = ist(int(candle["close_ts"])).strftime("%Y-%m-%d %H:%M IST")
    if side == "BUY":
        title, signal = "BTC BUY SETUP", "Upper Bollinger Band Breakout"
        entry, sl = float(candle["high"]), float(candle["low"])
        entry_note, sl_note = "Breakout Candle High", "Breakout Candle Low"
    else:
        title, signal = "BTC SELL SETUP", "Lower Bollinger Band Breakdown"
        entry, sl = float(candle["low"]), float(candle["high"])
        entry_note, sl_note = "Breakdown Candle Low", "Breakdown Candle High"

    return (
        f"{title}\n\n"
        f"Timeframe: 1 Hour\n"
        f"Signal: {signal}\n"
        f"RSI: {float(candle['RSI']):.2f}\n"
        f"Entry: {entry:,.2f} ({entry_note})\n"
        f"Stop Loss: {sl:,.2f} ({sl_note})\n"
        f"Candle Close: {float(candle['close']):,.2f}\n"
        f"Signal Time: {closed_at}"
    )


def send_alert(message):
    if DRY_RUN:
        log.info(f"[DRY RUN] Telegram message not sent:\n{message}")
        return True
    return bool(Send_Swing_Telegram_Message(message))


# =====================================================================================
# MAIN
# =====================================================================================

def main():
    global DRY_RUN
    parser = argparse.ArgumentParser(description="BTC_USDT RSI(14) + Bollinger Band(20,2) 1H scanner")
    parser.add_argument("--dry-run", action="store_true",
                        help="log alerts instead of sending them; state is not saved")
    DRY_RUN = DRY_RUN or parser.parse_args().dry_run

    log.info(f"=== BTC RSI+BB scan started{' [DRY RUN]' if DRY_RUN else ''} ===")
    state = load_state()

    df = fetch_closed_candles()
    if df is None or df.empty:
        log.error("Not enough 1H BTC candle data (API failure or missing data) — skipped this run.")
        return

    rows = pending_rows(df, state["last_processed_ts"])
    if not rows:
        log.info(f"1H candle {ist(int(df.iloc[-1]['open_ts'])).strftime('%Y-%m-%d %H:%M')} IST "
                 f"already processed — nothing to do.")
        return

    for i in rows:
        candle = df.iloc[i]
        when = ist(int(candle["open_ts"])).strftime("%Y-%m-%d %H:%M")
        side = detect_signal(df, i)
        log.info(f"1H candle {when} IST | close {float(candle['close']):,.2f} | "
                 f"BB {float(candle['BB_lower']):,.2f} – {float(candle['BB_upper']):,.2f} | "
                 f"RSI {float(candle['RSI']):.2f} | {side or 'no signal'}")

        if side:
            if not send_alert(build_message(side, candle)):
                # candle NOT marked processed -> the same signal is retried next run
                log.warning(f"Telegram send FAILED for the {side} at {when} IST — will retry next run.")
                break
            state.update(last_signal=side,
                         last_alert=ist(int(candle["close_ts"])).strftime("%Y-%m-%d %H:%M IST"))
            log.info(f"{side} alert sent for the {when} IST candle.")
        state["last_processed_ts"] = int(candle["open_ts"])

    if not DRY_RUN:
        save_state(state)
    log.info("=== Run complete ===")


if __name__ == "__main__":
    main()
