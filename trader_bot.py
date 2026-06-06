"""
trader_bot.py — Bot 2: consumes signals from scanner_bot, places trades.

Pipeline:
  - At startup: subscribe all pairs to candle streams, seek signal bridge to end
    (ignore historical signals).
  - Every minute at HH:MM:00.8:
      1. Synchronously read new signals from the bridge (signal_bridge.read_new_signals)
         BEFORE dispatching pair threads — ensures same-cycle evaluation.
      2. For each new signal: trader.register_ob(ob) — arms a pending evaluator
      3. For each pair (PARALLEL): read streamed candles, run
         trader.process_pair_cycle — this evaluates pending evaluators (deferred:
         wait-for-next-candle) and advances Case B watchers, placing trades inline.

  Deferred evaluation (Q4): a signal registered this cycle is evaluated on the
  SAME cycle if its wait_for_close_after passes (signal written right after the
  candle closed). trader.process_pair_cycle enforces this via the
  wait_for_close_after check inside _evaluate_pending_evaluators.

  Candle data comes from get_realtime_candles (local stream cache) — no polling,
  no WebSocket data-mixing.

Run as its own process / systemd service, SEPARATE from scanner_bot.
Uses its own IQ Option connection (can be the same account).
"""

import os
import sys
import time
import threading
import logging
from datetime import datetime
from typing import Dict, Optional
from logging.handlers import RotatingFileHandler

import pandas as pd

from iqoptionapi.stable_api import IQ_Option

from telegram.ext import Updater, CommandHandler

from dotenv import load_dotenv

import trader
import signal_bridge

load_dotenv()


# ============================================================
# LOGGING
# ============================================================

log = logging.getLogger("trader_bot")
log.setLevel(logging.DEBUG)
log.propagate = False
if not log.handlers:
    fh = RotatingFileHandler("trader_bot.log", maxBytes=5_000_000, backupCount=3)
    fh.setLevel(logging.INFO)
    ch = logging.StreamHandler()
    ch.setLevel(logging.DEBUG)
    fmt = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    fh.setFormatter(fmt)
    ch.setFormatter(fmt)
    log.addHandler(fh)
    log.addHandler(ch)

# Make the trader module log through the same handlers
trader.log = logging.getLogger("trader_bot.trader")
trader.log.setLevel(logging.DEBUG)
trader.log.propagate = False
if not trader.log.handlers:
    trader.log.addHandler(fh)
    trader.log.addHandler(ch)


# ============================================================
# CONFIG
# ============================================================

IQ_EMAIL = os.getenv("IQ_EMAIL")
IQ_PASSWORD = os.getenv("IQ_PASSWORD")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_TRADER_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

missing = [v for v, val in (
    ("IQ_EMAIL", IQ_EMAIL), ("IQ_PASSWORD", IQ_PASSWORD),
    ("TELEGRAM_CHAT_ID", TELEGRAM_CHAT_ID),
) if not val]
if missing:
    raise ValueError(f"Missing environment variables: {', '.join(missing)}")

PAIRS = ["EURUSD-OTC", "GBPUSD-OTC", "USDJPY-OTC",
         "EURGBP-OTC", "EURJPY-OTC", "GBPJPY-OTC"]
TIMEFRAMES = ["1m"]
_TF_SECONDS = {"1m": 60, "5m": 300}
CANDLE_LOOKBACK = int(os.getenv("CANDLE_LOOKBACK", "100"))


# ============================================================
# STATE
# ============================================================

trader_running = False
trader_thread: Optional[threading.Thread] = None
iq: Optional[IQ_Option] = None
updater = None


# ============================================================
# IQ CONNECT + STREAMS
# ============================================================

def iq_connect(email, password, timeout=30):
    client = IQ_Option(email, password)
    try:
        client.connect()
    except Exception as e:
        raise RuntimeError(f"IQ connect failed: {e}")
    start = time.time()
    while not client.check_connect():
        if time.time() - start > timeout:
            raise RuntimeError("IQ connection timed out")
        time.sleep(0.4)
    log.info("Connected to IQ Option")
    return client


def start_candle_streams(iq_client):
    log.info("Starting candle streams...")
    for pair in PAIRS:
        for tf in TIMEFRAMES:
            try:
                iq_client.start_candles_stream(pair, _TF_SECONDS[tf], CANDLE_LOOKBACK)
                log.info(f"Stream started: {pair}/{tf}")
            except Exception as e:
                log.error(f"Failed to start stream {pair}/{tf}: {e}")
    log.info("Waiting 8s for streams to populate...")
    time.sleep(8)
    log.info("Streams ready")


# ============================================================
# TRADER LOOP
# ============================================================

SIGNAL_POLL_INTERVAL_SEC = 2  # how often the background ingest thread checks the bridge


def _ingest_signal(sig) -> None:
    """Convert a bridge signal dict to an OB and register it with the trader."""
    ob = {
        "zone_id": sig["zone_id"],
        "pair": sig["pair"],
        "timeframe": sig["timeframe"],
        "type": sig["type"],
        "top": sig["top"],
        "bottom": sig["bottom"],
        "pivot_idx": sig.get("pivot_idx"),
        "score": sig.get("score", 0.0),
        "signal_time": sig.get("ts"),
    }
    try:
        result = trader.register_ob(ob)
        log.info(f"[{ob['pair']}/{ob['timeframe']}] register_ob "
                 f"{ob['zone_id'][:12]} -> {result}")
    except Exception as e:
        log.error(f"register_ob error: {e}", exc_info=True)


def signal_ingest_loop():
    """
    Background fast loop: polls the signal bridge every couple seconds and
    registers new signals the instant they arrive. Supplements the synchronous
    ingest that runs at the top of each minute cycle — catches signals that
    arrive between cycles so they are registered well before the next evaluation.

    Registration is just bookkeeping (arms a pending evaluator). The actual
    Case A/B evaluation still happens in the minute-aligned trader_loop, on
    the correct candle close, via the wait_for_close_after logic.
    """
    global trader_running
    log.info(f"Signal-ingest thread started (polls every {SIGNAL_POLL_INTERVAL_SEC}s)")
    while trader_running:
        try:
            new_signals = signal_bridge.read_new_signals()
            if new_signals:
                log.info(f"Ingested {len(new_signals)} new signal(s) from bridge")
                for sig in new_signals:
                    _ingest_signal(sig)
        except Exception as e:
            log.error(f"signal_ingest_loop error: {e}", exc_info=True)
        time.sleep(SIGNAL_POLL_INTERVAL_SEC)
    log.info("Signal-ingest thread stopped")


def trader_loop(bot, chat_id, iq_client):
    global trader_running
    log.info("=" * 70)
    log.info("TRADER BOT LOOP STARTED")
    log.info(f"Pairs: {', '.join(PAIRS)}")
    log.info(f"Cycle: every 60s at HH:MM:01.5 | sync+bg signal ingest | same-cycle evaluation")
    log.info("=" * 70)

    # Ignore signals written before we started (prevents trading stale OBs)
    signal_bridge.seek_to_end()
    log.info("Signal bridge offset set to end — ignoring historical signals")

    # Start the background signal-ingest thread (catches inter-cycle arrivals)
    ingest_thread = threading.Thread(
        target=signal_ingest_loop, daemon=True, name="SignalIngest")
    ingest_thread.start()

    last_cleanup = time.time()
    last_connect_check = 0

    while trader_running:
        try:
            now = time.time()
            next_minute = ((int(now) // 60) + 1) * 60
            # Wake at HH:MM:01.5 — 1.5 s after candle close gives the scanner
            # bot (which also wakes at ~HH:MM:00.5) enough time to process OBs
            # and write its signals to the bridge before the sync ingest below
            # reads them. Waking at 0.8 raced the scanner and missed signals,
            # causing evaluation to fall back to the next cycle (one candle late).
            sleep_for = max(0.1, (next_minute + 1.5) - time.time())
            time.sleep(sleep_for)
            if not trader_running:
                break

            cycle_start = time.time()

            # Connection check + stream re-subscribe
            if cycle_start - last_connect_check > 30:
                last_connect_check = cycle_start
                if not iq_client.check_connect():
                    log.warning("IQ disconnected. Reconnecting...")
                    try:
                        iq_client.connect()
                        time.sleep(2)
                        if not iq_client.check_connect():
                            log.error("Reconnect failed; skipping cycle")
                            continue
                        log.info("Reconnected")
                        start_candle_streams(iq_client)
                    except Exception as e:
                        log.error(f"Reconnect error: {e}")
                        continue

            # ===== SYNCHRONOUS SIGNAL INGEST =====
            # Read signals written since last cycle BEFORE dispatching pair threads.
            # This guarantees signals generated at HH:MM:00.5 (scanner cycle) are
            # in _pending_evaluators before the pair processing below runs at
            # HH:MM:00.8, enabling same-cycle (no one-candle lag) evaluation.
            # The background ingest thread handles signals that arrive between
            # cycles (e.g. HH:MM:01 through HH:MM+1:00).
            try:
                new_signals = signal_bridge.read_new_signals()
                if new_signals:
                    log.info(f"[sync ingest] {len(new_signals)} new signal(s)")
                    for sig in new_signals:
                        _ingest_signal(sig)
            except Exception as e:
                log.error(f"sync signal ingest error: {e}", exc_info=True)

            # ===== PARALLEL TRADER CYCLE PER PAIR =====
            # Reads streamed candles, evaluates pending evaluators (same-cycle),
            # advances Case B watchers, places trades inline.
            def process_pair(pair):
                for tf in TIMEFRAMES:
                    try:
                        _trader_process_pair(pair, tf, iq_client, bot, chat_id)
                    except Exception as e:
                        log.error(f"process_pair {pair}/{tf}: {e}", exc_info=True)

            threads = []
            for pair in PAIRS:
                t = threading.Thread(target=process_pair, args=(pair,),
                                     daemon=True, name=f"Trade-{pair}")
                t.start()
                threads.append(t)
            for t in threads:
                t.join(timeout=15)

            if cycle_start - last_cleanup > 300:
                trader.cleanup_traded_zones()
                last_cleanup = cycle_start

            status = trader.get_trader_status()
            log.info(f"Trader cycle done in {time.time() - cycle_start:.2f}s "
                     f"(pending={status['pending_evaluators']} "
                     f"watchers={status['active_watchers']} "
                     f"active_trades={len(status['active_trades'])} "
                     f"traded_zones={status.get('traded_zones', 0)})")

        except Exception as e:
            log.error(f"Critical trader error: {e}", exc_info=True)
            time.sleep(5)

    log.info("TRADER BOT LOOP STOPPED")


def _trader_process_pair(pair, tf, iq_client, bot, chat_id):
    """Read streamed candles for one pair, run the trader cycle.

    Waits (briefly) for the stream to publish the candle that just closed at
    the current minute boundary. Without this, the stream sometimes still has
    the PREVIOUS candle as latest-closed, causing the evaluator to wait an
    extra cycle (one-candle-late entry).
    """
    tf_seconds = _TF_SECONDS[tf]

    # The candle that should be the latest closed right now: the one whose
    # 'from' == (most recent minute boundary - one candle). It closed at the
    # most recent minute boundary.
    now = int(time.time())
    expected_closed_from = ((now // tf_seconds) * tf_seconds) - tf_seconds

    candles = None
    for attempt in range(8):  # up to ~4s of retries (8 x 0.5s)
        try:
            candles_dict = iq_client.get_realtime_candles(pair, tf_seconds)
        except Exception as e:
            log.warning(f"[{pair}/{tf}] get_realtime_candles error: {e}")
            return
        if not candles_dict:
            time.sleep(0.5)
            continue

        snapshot = dict(candles_dict)
        sorted_candles = sorted(snapshot.values(), key=lambda c: c.get("from", 0))
        if len(sorted_candles) < 3:
            time.sleep(0.5)
            continue

        # Find the candle that should be the latest CLOSED one (from == expected).
        # It must exist AND be closed (its from + tf_seconds <= now).
        froms = [int(c.get("from", 0)) for c in sorted_candles]
        if expected_closed_from in froms and (expected_closed_from + tf_seconds) <= int(time.time()):
            candles = sorted_candles
            break

        # Not yet — the just-closed candle hasn't appeared/closed in the stream.
        log.debug(f"[{pair}/{tf}] waiting for closed candle from={expected_closed_from} "
                  f"(stream newest={froms[-1]}), retry {attempt+1}")
        time.sleep(0.5)

    if candles is None:
        log.warning(f"[{pair}/{tf}] stream did not publish closed candle "
                    f"from={expected_closed_from} in time — skipping cycle")
        return

    df = pd.DataFrame(candles)
    df.rename(columns={"min": "low", "max": "high"}, inplace=True)

    trader.process_pair_cycle(pair, tf, df, iq_client, bot, chat_id)


# ============================================================
# TELEGRAM COMMANDS
# ============================================================

def start_command(update, context):
    update.message.reply_text("Trader Bot\n/start_trader /stop_trader /trader_status")


def trader_status_command(update, context):
    try:
        s = trader.get_trader_status()
        lines = [
            "TRADER BOT STATUS",
            f"Running: {bool(trader_thread and trader_thread.is_alive())}",
            f"Trading enabled: {s['trading_enabled']}",
            f"Pending evaluators: {s['pending_evaluators']}",
            f"Case B watchers: {s['active_watchers']}",
            f"Active trades: {len(s['active_trades'])}",
            f"Traded zones: {s.get('traded_zones', 0)}",
            f"Total trades: {s['trade_history_count']}",
            "",
            "Martingale levels:",
        ]
        if s['martingale_levels']:
            for p, lvl in sorted(s['martingale_levels'].items()):
                lines.append(f"  {p}: level {lvl} (${trader.MARTINGALE_AMOUNTS[lvl]})")
        else:
            lines.append("  (all at base $1)")
        if s['recent_trades']:
            lines.append("\nLast 5 trades:")
            for t in s['recent_trades']:
                lines.append(f"  {t['ts'][:19]} {t['pair']} {t['direction'].upper()} "
                             f"${t['amount']} -> {t['outcome']} ({t['profit']:+.2f})")
        update.message.reply_text("\n".join(lines))
    except Exception as e:
        log.error(f"trader_status error: {e}")
        update.message.reply_text(f"Error: {str(e)[:100]}")


def start_trader_cmd(update, context):
    global trader_running, trader_thread, iq
    try:
        if trader_thread and trader_thread.is_alive():
            update.message.reply_text("Trader already running.")
            return
        if not iq or not iq.check_connect():
            update.message.reply_text("IQ not connected.")
            return
        trader_running = True
        chat_id = update.message.chat_id
        update.message.reply_text("Starting candle streams (≈8s)...")
        start_candle_streams(iq)
        trader_thread = threading.Thread(
            target=trader_loop, args=(context.bot, chat_id, iq),
            daemon=False, name="TraderLoop")
        trader_thread.start()
        update.message.reply_text("Trader started.")
        log.info(f"Trader started by {update.message.from_user.id}")
    except Exception as e:
        trader_running = False
        log.error(f"Error starting trader: {e}", exc_info=True)
        update.message.reply_text(f"Error: {str(e)[:100]}")


def stop_trader_cmd(update, context):
    global trader_running, trader_thread
    if not trader_thread or not trader_thread.is_alive():
        update.message.reply_text("Trader not running.")
        return
    trader_running = False
    update.message.reply_text("Stopping trader...")


def error_handler(update, context):
    log.error(f"Update {update} caused error {context.error}", exc_info=context.error)


# ============================================================
# MAIN
# ============================================================

def main():
    global iq, updater
    log.info("TRADER BOT STARTING")
    try:
        iq = iq_connect(IQ_EMAIL, IQ_PASSWORD, timeout=30)
    except Exception as e:
        log.error(f"IQ connect failed: {e}")
        sys.exit(1)

    if not TELEGRAM_BOT_TOKEN:
        log.error("No Telegram token for trader bot "
                  "(set TELEGRAM_TRADER_BOT_TOKEN or TELEGRAM_BOT_TOKEN)")
        sys.exit(1)

    updater = Updater(token=TELEGRAM_BOT_TOKEN, use_context=True)
    dp = updater.dispatcher
    dp.add_handler(CommandHandler('start', start_command))
    dp.add_handler(CommandHandler('trader_status', trader_status_command))
    dp.add_handler(CommandHandler('start_trader', start_trader_cmd))
    dp.add_handler(CommandHandler('stop_trader', stop_trader_cmd))
    dp.add_error_handler(error_handler)

    log.info("TRADER BOT READY")
    updater.start_polling(poll_interval=1.0, timeout=30)
    updater.idle()


if __name__ == "__main__":
    main()
