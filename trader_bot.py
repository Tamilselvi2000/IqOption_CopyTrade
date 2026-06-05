"""
trader_bot.py — reads signals from the shared file, watches live candle streams,
and places trades when Case A or Case B entry rules are satisfied.

Each active signal gets its own daemon WatcherThread. All IQ Option API calls
are serialised through a single iq_lock (the WebSocket is not thread-safe).

Start scanner_bot.py first (it creates signals.jsonl).
"""

import configparser
import logging
import threading
import time

import trader
from signal_bridge import read_new_signals

log = logging.getLogger("trader_bot")

PAIRS = [
    "EURUSD-OTC",
    "GBPUSD-OTC",
    "USDJPY-OTC",
    "EURGBP-OTC",
    "EURJPY-OTC",
    "GBPJPY-OTC",
]

CANDLE_TIMEFRAME = 60       # 1-minute candles in seconds
CANDLE_BUFFER    = 100
POLL_INTERVAL    = 1        # seconds between candle checks inside a watcher
MAIN_POLL        = 2        # seconds between signal-file polls in main loop
ZONE_PURGE_SECS  = 3600     # purge traded zones once per hour


# ── configuration ─────────────────────────────────────────────────────────────

def load_config(path: str = "config.ini") -> configparser.ConfigParser:
    cfg = configparser.ConfigParser()
    if not cfg.read(path):
        raise FileNotFoundError(f"config.ini not found at {path}")
    return cfg


# ── IQ Option connection ───────────────────────────────────────────────────────

def connect_iq(cfg: configparser.ConfigParser):
    from iqoptionapi.stable_api import IQ_Option

    email        = cfg["IQ"]["email"]
    password     = cfg["IQ"]["password"]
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


# ── watcher thread ─────────────────────────────────────────────────────────────

def _fire_trade(signal: dict, iq, iq_lock: threading.Lock,
                cfg: configparser.ConfigParser) -> None:
    """
    Double-check zone, mark it, then place the trade and update martingale.
    Called from inside a WatcherThread.
    """
    pair      = signal["pair"]
    direction = signal["direction"]
    ob_high   = signal["ob_high"]
    ob_low    = signal["ob_low"]
    expiry    = int(cfg["TRADING"].get("expiry_minutes", "3"))

    # Thread-safe double-check (TOCTOU guard)
    if trader.is_zone_traded(pair, ob_high, ob_low):
        log.warning(
            "ZONE_ALREADY_TRADED pair=%s ob_high=%.5f ob_low=%.5f — skip",
            pair, ob_high, ob_low,
        )
        return

    trader.mark_zone_traded(pair, ob_high, ob_low)
    amount = trader.get_trade_amount(pair)

    log.info(
        "FIRE pair=%s dir=%s amount=%.2f ob_high=%.5f ob_low=%.5f score=%d sig_ts=%d",
        pair, direction, amount, ob_high, ob_low, signal["score"], signal["timestamp"],
    )

    success, trade_id = trader.place_trade(iq, iq_lock, pair, direction, amount, expiry, log)

    if not success:
        log.error("TRADE_PLACEMENT_FAILED pair=%s dir=%s — martingale NOT advanced", pair, direction)
        return

    result = trader.wait_trade_result(iq, iq_lock, trade_id, pair, amount, log)
    mg = trader.update_martingale_result(pair, result)

    log.info(
        "MARTINGALE_UPDATE pair=%s result=%s old_step=%d new_step=%d "
        "old_amount=%.2f new_amount=%.2f",
        mg["pair"], mg["result"],
        mg["old_step"], mg["new_step"],
        mg["old_amount"], mg["new_amount"],
    )


def watch_signal(signal: dict, iq, iq_lock: threading.Lock,
                 cfg: configparser.ConfigParser) -> None:
    """
    Daemon thread target: subscribe to candle stream, apply Case A/B rules,
    fire a trade when triggered.  Exits after firing or timing out.
    """
    pair      = signal["pair"]
    direction = signal["direction"]

    log.info(
        "WATCHER_STARTED pair=%s dir=%s score=%d ts=%d",
        pair, direction, signal["score"], signal["timestamp"],
    )

    # Subscribe to candle stream
    try:
        with iq_lock:
            iq.start_candles_stream(pair, CANDLE_TIMEFRAME, CANDLE_BUFFER)
    except Exception as exc:
        log.error("start_candles_stream failed pair=%s: %s", pair, exc)
        return

    # Give the stream a moment to populate
    time.sleep(2)

    case_b_state = {
        "phase": "WATCHING",
        "setup_count": 0,
        "pullback_count": 0,
        "candles_seen": 0,
        "last_evaluated_idx": -1,
    }
    case_a_checked = False   # only evaluate Case A once per closed candle

    try:
        for iteration in range(120):   # hard cap ~2 minutes
            time.sleep(POLL_INTERVAL)

            try:
                with iq_lock:
                    raw = iq.get_realtime_candles(pair, CANDLE_TIMEFRAME)
            except Exception as exc:
                log.debug("get_realtime_candles error pair=%s iter=%d: %s", pair, iteration, exc)
                continue

            if not raw:
                continue

            candles = sorted(raw.values(), key=lambda c: c["from"])
            closed_idx = trader._latest_closed_idx(candles)

            if closed_idx < 1:
                continue

            # ── Case A check ──────────────────────────────────────────────────
            if not case_a_checked or closed_idx != case_b_state["last_evaluated_idx"]:
                if trader.check_case_a(candles, direction, closed_idx):
                    log.info("CASE_A_TRIGGER pair=%s dir=%s closed_idx=%d",
                             pair, direction, closed_idx)
                    _fire_trade(signal, iq, iq_lock, cfg)
                    return
                case_a_checked = True

            # ── Case B check ──────────────────────────────────────────────────
            fire, case_b_state = trader.check_case_b(
                candles, direction, closed_idx, case_b_state
            )

            if fire:
                log.info("CASE_B_TRIGGER pair=%s dir=%s closed_idx=%d phase=%s",
                         pair, direction, closed_idx, case_b_state["phase"])
                _fire_trade(signal, iq, iq_lock, cfg)
                return

            if case_b_state["phase"] in ("FIRED", "TIMEOUT"):
                log.info("WATCH_DONE pair=%s phase=%s candles_seen=%d",
                         pair, case_b_state["phase"], case_b_state["candles_seen"])
                return

    finally:
        try:
            with iq_lock:
                iq.stop_candles_stream(pair, CANDLE_TIMEFRAME)
        except Exception as exc:
            log.debug("stop_candles_stream error pair=%s: %s", pair, exc)

    log.info("WATCHER_EXPIRED pair=%s dir=%s (max iterations reached)", pair, direction)


# ── main loop ──────────────────────────────────────────────────────────────────

def main_loop(iq, cfg: configparser.ConfigParser) -> None:
    sig_file    = cfg["SIGNALS"].get("file", "signals.jsonl")
    offset_file = cfg["SIGNALS"].get("offset_file", "signals.offset")
    base_amount = float(cfg["TRADING"].get("base_amount", "1"))
    expiry      = int(cfg["TRADING"].get("expiry_minutes", "3"))

    # Initialise martingale ladders for all pairs
    for pair in PAIRS:
        trader.init_martingale(pair, base_amount)
    log.info("Martingale initialised — base_amount=%.2f expiry=%dm", base_amount, expiry)

    iq_lock: threading.Lock = threading.Lock()
    active_threads: dict = {}
    last_purge = time.time()

    log.info("main_loop started — polling signals every %ds", MAIN_POLL)

    while True:
        # Prune finished threads
        active_threads = {k: t for k, t in active_threads.items() if t.is_alive()}

        # Periodic zone purge
        if time.time() - last_purge > ZONE_PURGE_SECS:
            removed = trader.purge_old_zones()
            log.info("ZONE_PURGE removed=%d", removed)
            last_purge = time.time()

        # Read new signals
        try:
            signals = read_new_signals(sig_file, offset_file)
        except Exception as exc:
            log.error("read_new_signals error: %s", exc)
            signals = []

        for sig in signals:
            pair = sig.get("pair", "")
            key  = f"{pair}_{sig.get('timestamp', 0)}"

            if key in active_threads:
                log.debug("SIGNAL_DUPLICATE key=%s — already watching", key)
                continue

            if trader.is_zone_traded(pair, sig.get("ob_high", 0), sig.get("ob_low", 0)):
                log.info("SIGNAL_SKIP_TRADED pair=%s ob_high=%.5f ob_low=%.5f",
                         pair, sig.get("ob_high", 0), sig.get("ob_low", 0))
                continue

            t = threading.Thread(
                target=watch_signal,
                args=(sig, iq, iq_lock, cfg),
                name=f"Watcher-{key}",
                daemon=True,
            )
            active_threads[key] = t
            t.start()
            log.info(
                "WATCHER_SPAWNED pair=%s dir=%s score=%d ts=%d",
                pair, sig.get("direction"), sig.get("score"), sig.get("timestamp"),
            )

        # Reconnect guard
        if not iq.check_connect():
            log.warning("IQ connection lost — reconnecting")
            try:
                iq.connect()
                time.sleep(2)
            except Exception as exc:
                log.error("Reconnect failed: %s", exc)

        time.sleep(MAIN_POLL)


# ── entry point ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [trader_bot] %(thread)d %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    cfg = load_config()
    iq  = connect_iq(cfg)
    main_loop(iq, cfg)
