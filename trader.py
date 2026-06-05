"""
trader.py — core trading engine imported by trader_bot.py.

Contains:
  - _latest_closed_idx   : candle-index normalisation (streaming vs polling)
  - check_case_a / check_case_b : entry pattern detection
  - Martingale state management (per-pair, thread-safe)
  - _traded_zones registry (prevents re-entry on the same OB zone)
  - place_trade / wait_trade_result : IQ Option API wrappers
"""

import logging
import threading
import time

log = logging.getLogger(__name__)

# ── martingale ────────────────────────────────────────────────────────────────

_martingale_state: dict = {}   # {pair: {"amount": float, "step": int}}
_martingale_lock = threading.Lock()


def init_martingale(pair: str, base_amount: float) -> None:
    """Initialise (or reset) the martingale ladder for a pair."""
    with _martingale_lock:
        _martingale_state[pair] = {"amount": base_amount, "step": 0, "base": base_amount}


def get_trade_amount(pair: str) -> float:
    """Return current trade amount without advancing the ladder."""
    with _martingale_lock:
        return _martingale_state[pair]["amount"]


def update_martingale_result(pair: str, result: str) -> dict:
    """
    Advance or reset the martingale ladder based on trade outcome.

    Ladder: base → base*2 → base*4 → reset
    Reset on: win, equal, or loss at step 2 (top of ladder).
    """
    with _martingale_lock:
        state = _martingale_state[pair]
        old_step = state["step"]
        old_amount = state["amount"]
        base = state["base"]

        if result in ("win", "equal") or (result == "loose" and old_step >= 2):
            state["step"] = 0
            state["amount"] = base
        elif result == "loose":
            state["step"] += 1
            state["amount"] = base * (2 ** state["step"])

        return {
            "pair": pair,
            "result": result,
            "old_step": old_step,
            "new_step": state["step"],
            "old_amount": old_amount,
            "new_amount": state["amount"],
        }


# ── traded-zone registry ──────────────────────────────────────────────────────

_traded_zones: dict = {}   # {(pair, ob_high_r, ob_low_r): timestamp}
_zones_lock = threading.Lock()


def _zone_key(pair: str, ob_high: float, ob_low: float) -> tuple:
    return (pair, round(ob_high, 5), round(ob_low, 5))


def is_zone_traded(pair: str, ob_high: float, ob_low: float) -> bool:
    with _zones_lock:
        return _zone_key(pair, ob_high, ob_low) in _traded_zones


def mark_zone_traded(pair: str, ob_high: float, ob_low: float) -> None:
    with _zones_lock:
        _traded_zones[_zone_key(pair, ob_high, ob_low)] = time.time()


def purge_old_zones(max_age_seconds: float = 86400.0) -> int:
    """Remove zones older than max_age_seconds. Returns count removed."""
    cutoff = time.time() - max_age_seconds
    with _zones_lock:
        before = len(_traded_zones)
        keys_to_remove = [k for k, ts in _traded_zones.items() if ts < cutoff]
        for k in keys_to_remove:
            del _traded_zones[k]
        return before - len(_traded_zones)


# ── candle helpers ────────────────────────────────────────────────────────────

def _is_green(candle: dict) -> bool:
    return candle["close"] > candle["open"]


def _is_red(candle: dict) -> bool:
    return candle["close"] < candle["open"]


def _latest_closed_idx(candles_list: list) -> int:
    """
    Return the index of the last fully-closed candle in candles_list.

    Each candle covers [from, from+60). Walk backward from the end; the
    first candle whose end-time <= now is the latest closed candle.

    Handles both API layouts transparently:
      - streaming (get_realtime_candles): last entry is the forming candle
      - polling (get_candles): may or may not include the forming candle
    """
    now = time.time()
    for i in range(len(candles_list) - 1, -1, -1):
        candle_end = candles_list[i]["from"] + 60
        if candle_end <= now:
            lag = now - candle_end
            log.debug(
                "_latest_closed_idx: list_len=%d last_from=%d(+60=%d) now=%.3f result=%d lag=%.2fs",
                len(candles_list),
                candles_list[-1]["from"],
                candles_list[-1]["from"] + 60,
                now,
                i,
                lag,
            )
            return i
    return -1


# ── entry pattern detection ───────────────────────────────────────────────────

def check_case_a(candles: list, direction: str, closed_idx: int) -> bool:
    """
    Case A — immediate entry trigger.

    Bullish (call): candle[closed_idx-1] green  AND  candle[closed_idx] red
    Bearish (put):  candle[closed_idx-1] red    AND  candle[closed_idx] green

    Entry is placed on the next candle open (i.e., right after this check fires).
    """
    if closed_idx < 1:
        return False
    c_prev = candles[closed_idx - 1]
    c_curr = candles[closed_idx]

    if direction == "call":
        return _is_green(c_prev) and _is_red(c_curr)
    else:
        return _is_red(c_prev) and _is_green(c_curr)


def check_case_b(candles: list, direction: str, closed_idx: int, state: dict) -> tuple:
    """
    Case B — pullback state machine.

    State keys (caller initialises and owns the dict):
        phase              : "WATCHING" | "PULLBACK" | "FIRED" | "TIMEOUT"
        setup_count        : consecutive setup-color candles seen in WATCHING
        pullback_count     : consecutive pullback candles seen in PULLBACK
        candles_seen       : total candles evaluated (timeout counter)
        last_evaluated_idx : prevents double-counting the same closed candle

    Setup color : call=green, put=red
    Pullback color: call=red,  put=green

    Returns (fire: bool, updated_state: dict).
    fire=True means place trade immediately (next candle open).
    """
    if state["phase"] in ("FIRED", "TIMEOUT"):
        return False, state

    if closed_idx < 0:
        return False, state

    # Skip if we've already evaluated this candle
    if closed_idx == state["last_evaluated_idx"]:
        return False, state

    state["last_evaluated_idx"] = closed_idx
    state["candles_seen"] += 1
    candle = candles[closed_idx]

    if direction == "call":
        is_setup = _is_green(candle)
        is_pullback = _is_red(candle)
    else:
        is_setup = _is_red(candle)
        is_pullback = _is_green(candle)

    if state["candles_seen"] >= 10:
        state["phase"] = "TIMEOUT"
        return False, state

    if state["phase"] == "WATCHING":
        if is_setup:
            state["setup_count"] += 1
        elif is_pullback and state["setup_count"] >= 1:
            state["phase"] = "PULLBACK"
            state["pullback_count"] = 1
        # else: doji or pullback without setup candle yet — stay WATCHING

    elif state["phase"] == "PULLBACK":
        if is_pullback:
            state["pullback_count"] += 1
        elif is_setup:
            # Reversal candle — fire on the next candle's open
            state["phase"] = "FIRED"
            return True, state

    return False, state


# ── IQ Option trade placement ─────────────────────────────────────────────────

def place_trade(iq, iq_lock: threading.Lock, pair: str, direction: str,
                amount: float, expiry_minutes: int, logger=None) -> tuple:
    """
    Place a TURBO binary option via iq.buy().

    Returns (True, trade_id) on success, (False, None) on failure.

    Note: 3-minute expiries are TURBO, not BINARY. iq.buy() with expiry_minutes=3
    submits a turbo option automatically.
    """
    _log = logger or log
    try:
        with iq_lock:
            status, trade_id = iq.buy(amount, pair, direction, expiry_minutes)
        _log.info(
            "PLACE_TRADE pair=%s dir=%s amount=%.2f expiry=%dm status=%s trade_id=%s",
            pair, direction, amount, expiry_minutes, status, trade_id,
        )
        if status:
            return True, trade_id
        return False, None
    except Exception as exc:
        _log.error("PLACE_TRADE_ERROR pair=%s dir=%s amount=%.2f error=%s",
                   pair, direction, amount, exc, exc_info=True)
        return False, None


def wait_trade_result(iq, iq_lock: threading.Lock, trade_id,
                      pair: str, amount: float, logger=None) -> str:
    """
    Poll iq.check_win_v3(trade_id) every 2 seconds until a result arrives.

    Returns 'win' | 'loose' | 'equal', or 'error' after 5-minute timeout.
    The lock is acquired/released per poll to avoid starving watcher threads.
    """
    _log = logger or log
    deadline = time.time() + 300  # 5-minute safety timeout

    while time.time() < deadline:
        try:
            with iq_lock:
                result = iq.check_win_v3(trade_id)
        except Exception as exc:
            _log.warning("check_win_v3 error trade_id=%s error=%s", trade_id, exc)
            time.sleep(2)
            continue

        if result in ("win", "loose", "equal"):
            _log.info(
                "TRADE_RESULT pair=%s trade_id=%s result=%s amount=%.2f",
                pair, trade_id, result, amount,
            )
            return result

        time.sleep(2)

    _log.error("TRADE_RESULT_TIMEOUT pair=%s trade_id=%s", pair, trade_id)
    return "error"
