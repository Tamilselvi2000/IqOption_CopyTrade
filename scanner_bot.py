"""
scanner_bot.py — scans 6 OTC pairs every minute, detects Order Blocks,
sends Telegram chart alerts, and writes signals to the shared signal file.

Run this process first so that signals.jsonl exists before trader_bot starts.
"""

import configparser
import io
import logging
import os
import statistics
import time
from datetime import datetime, timezone

import requests

from signal_bridge import write_signal

log = logging.getLogger("scanner")

PAIRS = [
    "EURUSD-OTC",
    "GBPUSD-OTC",
    "USDJPY-OTC",
    "EURGBP-OTC",
    "EURJPY-OTC",
    "GBPJPY-OTC",
]
CANDLE_COUNT = 100
TIMEFRAME = 60          # seconds (1-minute candles)
OB_SCORE_THRESHOLD = 4
SCAN_INTERVAL = 60      # seconds between full sweeps
SWING_LOOKBACK = 10     # candles to look back for structural swing
SWING_PIP_TOLERANCE = 0.00050  # 5 pips (for JPY pairs this is adjusted below)


# ── configuration ─────────────────────────────────────────────────────────────

def load_config(path: str = "config.ini") -> configparser.ConfigParser:
    cfg = configparser.ConfigParser()
    if not cfg.read(path):
        raise FileNotFoundError(f"config.ini not found at {path}")
    return cfg


# ── IQ Option connection ───────────────────────────────────────────────────────

def connect_iq(cfg: configparser.ConfigParser):
    from iqoptionapi.stable_api import IQ_Option

    email = cfg["IQ"]["email"]
    password = cfg["IQ"]["password"]
    account_type = cfg["IQ"].get("account_type", "PRACTICE").upper()

    iq = IQ_Option(email, password)

    for attempt in range(1, 4):
        iq.connect()
        time.sleep(2)
        if iq.check_connect():
            log.info("IQ_CONNECT_OK account_type=%s", account_type)
            iq.change_balance(account_type)
            return iq
        log.warning("IQ_CONNECT_FAIL attempt=%d", attempt)
        time.sleep(5)

    raise RuntimeError("Could not connect to IQ Option after 3 attempts")


# ── candle fetching ────────────────────────────────────────────────────────────

def fetch_candles(iq, pair: str, count: int = CANDLE_COUNT) -> list:
    """
    Fetch the last `count` 1-minute candles for `pair` using the polling API.
    Returns a list of candle dicts sorted ascending by 'from' timestamp.
    """
    raw = iq.get_candles(pair, TIMEFRAME, count, time.time())

    if not raw:
        raise RuntimeError(f"get_candles returned empty for {pair}")

    # iqoptionapi may return a list or a dict keyed by timestamp
    if isinstance(raw, dict):
        candles = sorted(raw.values(), key=lambda c: c["from"])
    else:
        candles = sorted(raw, key=lambda c: c["from"])

    if len(candles) < 5:
        raise RuntimeError(f"Insufficient candles for {pair}: got {len(candles)}")

    return candles


# ── OB detection ──────────────────────────────────────────────────────────────

def _body(candle: dict) -> float:
    return abs(candle["close"] - candle["open"])


def _is_bullish_displacement(candles: list, start: int) -> int:
    """Count consecutive bullish (close > open) candles from start."""
    count = 0
    for i in range(start, len(candles)):
        if candles[i]["close"] > candles[i]["open"]:
            count += 1
        else:
            break
    return count


def _is_bearish_displacement(candles: list, start: int) -> int:
    """Count consecutive bearish (close < open) candles from start."""
    count = 0
    for i in range(start, len(candles)):
        if candles[i]["close"] < candles[i]["open"]:
            count += 1
        else:
            break
    return count


def _pip_tolerance(pair: str) -> float:
    """JPY pairs have larger pip values; use a proportionally larger tolerance."""
    return 0.050 if "JPY" in pair else SWING_PIP_TOLERANCE


def detect_ob(candles: list, pair: str = "") -> list:
    """
    Scan candles for qualifying Order Blocks (score >= OB_SCORE_THRESHOLD).

    Returns at most one OB per direction (the most recent qualifying one),
    to prevent signal flooding when multiple OBs exist simultaneously.
    """
    results_by_direction: dict = {}

    n = len(candles)

    for i in range(2, n - 4):
        c = candles[i]
        is_bearish_ob_candidate = c["close"] < c["open"]   # potential bullish OB
        is_bullish_ob_candidate = c["close"] > c["open"]   # potential bearish OB

        for direction, is_ob_candle, disp_fn in [
            ("call", is_bearish_ob_candidate, _is_bullish_displacement),
            ("put",  is_bullish_ob_candidate, _is_bearish_displacement),
        ]:
            if not is_ob_candle:
                continue

            disp_len = disp_fn(candles, i + 1)
            if disp_len < 2:
                continue

            score = 0
            ob_high = max(c["open"], c["close"])
            ob_low = min(c["open"], c["close"])

            # ── Criterion 1: Displacement strength ───────────────────────────
            if disp_len >= 3:
                score += 2
            else:  # == 2
                score += 1

            # ── Criterion 2: OB body >= average body of prior 20 candles ─────
            prior = candles[max(0, i - 20):i]
            if prior:
                avg_body = statistics.mean(_body(cc) for cc in prior)
                if _body(c) >= avg_body:
                    score += 1

            # ── Criterion 3: Unmitigated zone ─────────────────────────────────
            mitigated = False
            for j in range(i + 1, n):
                if candles[j]["low"] <= ob_high and candles[j]["high"] >= ob_low:
                    mitigated = True
                    break
            if not mitigated:
                score += 1

            # ── Criterion 4: FVG / imbalance after OB ─────────────────────────
            if i + 3 < n:
                if direction == "call":
                    if candles[i + 3]["low"] > candles[i + 1]["high"]:
                        score += 1
                else:
                    if candles[i + 3]["high"] < candles[i + 1]["low"]:
                        score += 1

            # ── Criterion 5: Structural swing within 10 candles ───────────────
            tol = _pip_tolerance(pair)
            start_lookback = max(0, i - SWING_LOOKBACK)
            for k in range(start_lookback + 1, i - 1):
                if direction == "call":
                    # Looking for a swing low near ob_low
                    if (candles[k]["low"] < candles[k - 1]["low"] and
                            candles[k]["low"] < candles[k + 1]["low"] and
                            abs(candles[k]["low"] - ob_low) <= tol):
                        score += 1
                        break
                else:
                    # Looking for a swing high near ob_high
                    if (candles[k]["high"] > candles[k - 1]["high"] and
                            candles[k]["high"] > candles[k + 1]["high"] and
                            abs(candles[k]["high"] - ob_high) <= tol):
                        score += 1
                        break

            if score >= OB_SCORE_THRESHOLD:
                ob = {
                    "pair": pair,
                    "direction": direction,
                    "ob_idx": i,
                    "ob_high": ob_high,
                    "ob_low": ob_low,
                    "score": score,
                    "timestamp": int(time.time()),
                    "candle_from": c["from"],
                }
                # Keep only the most recent (highest index) per direction
                if direction not in results_by_direction or i > results_by_direction[direction]["ob_idx"]:
                    results_by_direction[direction] = ob

    return list(results_by_direction.values())


# ── chart generation ──────────────────────────────────────────────────────────

def generate_chart(candles: list, ob: dict, output_path: str) -> str:
    """
    Generate a candlestick chart with the OB zone highlighted.
    Uses mplfinance; falls back silently if import fails.
    """
    try:
        import matplotlib
        matplotlib.use("Agg")  # non-interactive backend for headless servers
        import matplotlib.pyplot as plt
        import matplotlib.patches as mpatches
        import mplfinance as mpf
        import pandas as pd

        timestamps = [datetime.fromtimestamp(c["from"], tz=timezone.utc) for c in candles]
        df = pd.DataFrame(
            {
                "Open":   [c["open"]   for c in candles],
                "High":   [c["high"]   for c in candles],
                "Low":    [c["low"]    for c in candles],
                "Close":  [c["close"]  for c in candles],
                "Volume": [c.get("volume", 0) for c in candles],
            },
            index=pd.DatetimeIndex(timestamps),
        )

        direction = ob["direction"]
        color = "#26a69a" if direction == "call" else "#ef5350"

        fig, axes = mpf.plot(
            df,
            type="candle",
            style="charles",
            title=f"{ob['pair']} | {direction.upper()} | Score: {ob['score']}/6",
            returnfig=True,
            figsize=(14, 6),
        )

        ax = axes[0]
        ob_idx = ob["ob_idx"]
        x_start = ob_idx - 0.5
        x_end = len(candles) - 1 + 0.5
        rect = mpatches.Rectangle(
            (x_start, ob["ob_low"]),
            x_end - x_start,
            ob["ob_high"] - ob["ob_low"],
            linewidth=1,
            edgecolor=color,
            facecolor=color,
            alpha=0.25,
        )
        ax.add_patch(rect)

        fig.savefig(output_path, dpi=100, bbox_inches="tight")
        plt.close(fig)

    except Exception as exc:
        log.warning("generate_chart failed for %s: %s — sending text alert only", ob["pair"], exc)

    return output_path


# ── Telegram alert ─────────────────────────────────────────────────────────────

def send_telegram_alert(token: str, chat_id: str, ob: dict, chart_path: str) -> bool:
    """Send chart image (or a text fallback) to Telegram."""
    ts_str = datetime.fromtimestamp(ob["timestamp"], tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    caption = (
        f"OB Alert\n"
        f"Pair:  {ob['pair']}\n"
        f"Dir:   {ob['direction'].upper()}\n"
        f"Score: {ob['score']}/6\n"
        f"Zone:  {ob['ob_low']:.5f} – {ob['ob_high']:.5f}\n"
        f"Time:  {ts_str}"
    )

    if not token or not chat_id:
        log.info("Telegram not configured — skipping alert for %s", ob["pair"])
        return False

    url_photo = f"https://api.telegram.org/bot{token}/sendPhoto"
    url_msg   = f"https://api.telegram.org/bot{token}/sendMessage"

    try:
        if os.path.exists(chart_path):
            with open(chart_path, "rb") as img:
                resp = requests.post(
                    url_photo,
                    data={"chat_id": chat_id, "caption": caption},
                    files={"photo": img},
                    timeout=10,
                )
        else:
            resp = requests.post(
                url_msg,
                json={"chat_id": chat_id, "text": caption},
                timeout=10,
            )

        if resp.status_code == 200:
            return True

        log.warning("Telegram alert failed: HTTP %d %s", resp.status_code, resp.text[:200])
        return False

    except Exception as exc:
        log.error("Telegram alert error: %s", exc)
        return False


# ── main scan loop ─────────────────────────────────────────────────────────────

def scan_loop(iq, cfg: configparser.ConfigParser) -> None:
    token    = cfg["TELEGRAM"].get("token", "")
    chat_id  = cfg["TELEGRAM"].get("chat_id", "")
    sig_file = cfg["SIGNALS"].get("file", "signals.jsonl")

    log.info("scan_loop started — pairs=%s interval=%ds", PAIRS, SCAN_INTERVAL)

    while True:
        loop_start = time.time()

        # Reconnect guard
        if not iq.check_connect():
            log.warning("IQ connection lost — reconnecting")
            try:
                iq.connect()
                time.sleep(2)
            except Exception as exc:
                log.error("Reconnect failed: %s", exc)

        for pair in PAIRS:
            try:
                candles = fetch_candles(iq, pair)
                obs = detect_ob(candles, pair)

                for ob in obs:
                    chart_path = f"/tmp/ob_chart_{pair.replace('-', '_')}.png"
                    generate_chart(candles, ob, chart_path)
                    send_telegram_alert(token, chat_id, ob, chart_path)

                    signal = {k: ob[k] for k in
                              ("pair", "direction", "ob_high", "ob_low", "score", "timestamp")}
                    write_signal(signal, sig_file)
                    log.info(
                        "SIGNAL_WRITTEN pair=%s dir=%s score=%d ob_high=%.5f ob_low=%.5f",
                        pair, ob["direction"], ob["score"], ob["ob_high"], ob["ob_low"],
                    )

                if not obs:
                    log.debug("NO_OB pair=%s", pair)

            except Exception as exc:
                log.error("scan_loop error pair=%s: %s", pair, exc, exc_info=True)

        elapsed = time.time() - loop_start
        sleep_time = max(0, SCAN_INTERVAL - elapsed)
        log.info("SCAN_CYCLE_DONE elapsed=%.1fs sleeping=%.1fs", elapsed, sleep_time)
        time.sleep(sleep_time)


# ── entry point ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [scanner] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    cfg = load_config()
    iq  = connect_iq(cfg)
    scan_loop(iq, cfg)
