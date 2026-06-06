"""
trader.py — Order Block trader for IQ Option binary options.

ARCHITECTURE: single-threaded synchronous design.

The scanner (otc.py) calls trader.process_pair_cycle(pair, tf, df, iq, bot, chat_id)
once per minute, just after the new candle closes. That function does ALL trader
work for that pair on that cycle:

  1. Run pending Case A/B evaluators armed in the PREVIOUS cycle
  2. Advance Case B watcher state machines on the new candle
  3. Place trades when conditions match

The scanner also calls trader.register_ob(ob) to queue new OBs as pending
evaluators. Those get evaluated on the NEXT minute's cycle (the "wait for
current candle to complete" rule).

Background threads ARE used for result-watching (one daemon thread per trade)
because they sleep for 3 minutes through expiry. These don't share mutable
state with the main loop except via _trade_lock.
"""

import logging
import math
import threading
import time
from datetime import datetime
from typing import Dict, Optional, Tuple

import pandas as pd

log = logging.getLogger("ob_scanner.trader")

# ============================================================
# CONFIG
# ============================================================

TRADING_ENABLED = True
TRADE_TIMEFRAMES = {"1m"}
EXPIRY_BY_TF = {"1m": 3}

# Martingale: $1 → $2 → $4 → reset. Loss advances; win/tie resets.
MARTINGALE_AMOUNTS = [1, 2, 4]

# Result polling
RESULT_POLL_DELAY_SEC = 1       # buffer after expiry before first poll (was 5)
RESULT_TIMEOUT_SEC = 600
RESULT_POLL_INTERVAL_SEC = 0.5  # how often to poll for the result (was 2)

# Wake up this many seconds before the computed actual expiry to begin polling.
# Keep small — IQ results often appear within 1-2s of expiry.
_RESULT_EARLY_WAKE_SEC = 5

MAX_WATCHERS_PER_PAIR_TF = 50

# Case B phases
PHASE_ABSORBING_SETUP = "absorbing_setup"
PHASE_ABSORBING_PULLBACK = "absorbing_pullback"

# Timeframe -> seconds (for closed-candle verification)
_TF_SEC = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600}


# ============================================================
# STATE (all guarded by _trade_lock)
# ============================================================

_trade_lock = threading.RLock()

_martingale_level: Dict[str, int] = {}              # pair -> level
_pending_watchers: Dict[str, Dict] = {}             # zone_id -> Case B watcher
_pending_evaluators: Dict[str, Dict] = {}           # zone_id -> awaiting next-cycle evaluation
_active_trade: Dict[str, Dict] = {}                 # pair -> active chain
_trade_history: list = []                           # for /trader_status

# zone_id -> walltime when it produced a trade (Case A or Case B trigger).
# Once a zone has traded, it is NEVER re-registered or re-evaluated, even if
# the OB detector keeps finding the same OB in its lookback window.
# TTL-cleaned to bound memory.
_traded_zones: Dict[str, float] = {}
TRADED_ZONE_TTL_SEC = 6 * 3600  # forget a traded zone after 6 hours


# ============================================================
# CANDLE / ZONE / DIRECTION HELPERS
# ============================================================

def _candle_color(row) -> str:
    if row["close"] > row["open"]:
        return "green"
    if row["close"] < row["open"]:
        return "red"
    return "doji"


def _candle_label(row, tf: str) -> str:
    """Format candle for logging."""
    color = _candle_color(row)
    if "from" in row.index:
        ts = int(row["from"])
        clock = datetime.utcfromtimestamp(ts).strftime("%H:%M:%S UTC")
        return f"{clock} ({color}, o={row['open']} c={row['close']})"
    return f"({color}, o={row['open']} c={row['close']})"


def _is_closed(row, tf: str) -> bool:
    """True if this candle's end-time is in the past."""
    if "from" not in row.index:
        return True
    tf_sec = _TF_SEC.get(tf, 60)
    return int(row["from"]) + tf_sec <= int(time.time())


def _latest_closed_idx(df, tf: str) -> int:
    """
    Return the integer position of the latest CLOSED candle in df.

    Handles BOTH data sources:
      - iq.get_candles: includes the still-forming candle at iloc[-1],
        so the latest closed is iloc[-2] (position len-2).
      - get_realtime_candles (streaming): the last entry iloc[-1] is already
        the latest closed candle (no forming candle), so it's position len-1.

    We detect which by checking whether the last row is still forming.
    Returns the position (a positive index) of candle 99.
    """
    n = len(df)
    if n == 0:
        return -1
    last = df.iloc[-1]
    if _is_closed(last, tf):
        return n - 1      # streaming: last row is the latest closed candle
    return n - 2          # polling: last row is forming, use the one before


def _direction_for_ob(ob_type: str) -> str:
    t = ob_type.lower()
    if "bull" in t:
        return "call"
    if "bear" in t:
        return "put"
    raise ValueError(f"Unknown ob_type: {ob_type}")


def _expected_setup_color(ob_type: str) -> str:
    """Bullish OB → green, Bearish OB → red."""
    return "green" if "bull" in ob_type.lower() else "red"


def _expected_pullback_color(ob_type: str) -> str:
    """Bullish OB → red, Bearish OB → green."""
    return "red" if "bull" in ob_type.lower() else "green"


# ============================================================
# PAIR-BUSY / ACTIVE TRADE
# ============================================================

def _is_pair_busy(pair: str) -> bool:
    with _trade_lock:
        return pair in _active_trade


def _release_pair(pair: str, expected_order_id: int) -> None:
    with _trade_lock:
        current = _active_trade.get(pair)
        if current is None:
            return
        if current.get("order_id") != expected_order_id:
            log.warning(f"[{pair}] release race: have "
                        f"{current.get('order_id')}, expected {expected_order_id}")
            return
        del _active_trade[pair]


def _try_place_atomic(iq, pair: str, direction: str, amount: int,
                      expiry: int) -> Tuple[bool, Optional[int]]:
    """Atomically: assert pair not busy, place trade, register as active."""
    with _trade_lock:
        if pair in _active_trade:
            return False, None
        success, order_id = _place_binary_trade(iq, pair, direction, amount, expiry)
        if not success or order_id is None:
            return False, None
        _active_trade[pair] = {
            "order_id": order_id, "direction": direction,
            "started_at": time.time(),
        }
        return True, order_id


def _replace_with_martingale_atomic(iq, pair: str, old_order_id: int,
                                    direction: str, amount: int,
                                    expiry: int) -> Tuple[bool, Optional[int]]:
    """Atomically replace the active trade with its martingale follow-up."""
    with _trade_lock:
        current = _active_trade.get(pair)
        if current is None or current.get("order_id") != old_order_id:
            log.error(f"[{pair}] martingale replace: active_trade mismatch")
            return False, None
        success, new_order_id = _place_binary_trade(iq, pair, direction,
                                                    amount, expiry)
        if not success or new_order_id is None:
            del _active_trade[pair]
            return False, None
        _active_trade[pair] = {
            "order_id": new_order_id, "direction": direction,
            "started_at": time.time(),
        }
        return True, new_order_id


# ============================================================
# MARTINGALE
# ============================================================

def get_next_amount(pair: str) -> int:
    with _trade_lock:
        level = _martingale_level.get(pair, 0)
        if level >= len(MARTINGALE_AMOUNTS):
            level = 0
            _martingale_level[pair] = 0
        return MARTINGALE_AMOUNTS[level]


def _advance_martingale(pair: str, won: bool) -> Tuple[int, int]:
    """Win/tie → 0. Loss → step up, wrap past final."""
    with _trade_lock:
        old = _martingale_level.get(pair, 0)
        if won:
            new = 0
        else:
            new = old + 1
            if new >= len(MARTINGALE_AMOUNTS):
                new = 0
        _martingale_level[pair] = new
        return old, new


# ============================================================
# CASE B WATCHER STATE
# ============================================================

def _register_case_b_watcher(ob: Dict, initial_phase: str) -> None:
    zone_id = ob["zone_id"]
    pair = ob["pair"]
    tf = ob["timeframe"]
    with _trade_lock:
        same_key = [
            (zid, w) for zid, w in _pending_watchers.items()
            if w["pair"] == pair and w["timeframe"] == tf
        ]
        if len(same_key) >= MAX_WATCHERS_PER_PAIR_TF:
            oldest = min(same_key, key=lambda x: x[1]["created_at"])[0]
            _pending_watchers.pop(oldest, None)
            log.warning(f"[{pair}/{tf}] watcher cap, dropped oldest ({oldest[:12]})")
        _pending_watchers[zone_id] = {
            "pair": pair, "timeframe": tf, "ob_type": ob["type"],
            "ob_top": ob["top"], "ob_bottom": ob["bottom"],
            "phase": initial_phase, "created_at": time.time(),
        }
    log.info(f"[{pair}/{tf}] Case B watcher armed for {ob['type']} "
             f"zone {zone_id[:12]} phase={initial_phase}")


def _pop_watcher(zone_id: str) -> Optional[Dict]:
    with _trade_lock:
        return _pending_watchers.pop(zone_id, None)


def get_active_watchers_count() -> int:
    with _trade_lock:
        return len(_pending_watchers)


def get_pending_evaluators_count() -> int:
    with _trade_lock:
        return len(_pending_evaluators)


def cleanup_traded_zones() -> int:
    """Remove traded-zone records older than TRADED_ZONE_TTL_SEC. Returns count."""
    cutoff = time.time() - TRADED_ZONE_TTL_SEC
    with _trade_lock:
        old = [z for z, ts in _traded_zones.items() if ts < cutoff]
        for z in old:
            del _traded_zones[z]
    if old:
        log.info(f"Cleaned up {len(old)} traded-zone records")
    return len(old)


# ============================================================
# LOW-LEVEL TRADE PLACEMENT
# ============================================================

def _place_binary_trade(iq, pair: str, direction: str, amount: int,
                        expiry_minutes: int) -> Tuple[bool, Optional[int]]:
    """
    Place a short-expiry option on IQ.
    Tries iq.buy() first (handles option type + timestamp automatically),
    falls back to buy_by_raw_expirations with "turbo" then "binary".
    """
    last_error = None

    # Attempt 1: iq.buy() — high-level, library handles everything
    try:
        success, order_id = iq.buy(amount, pair, direction, expiry_minutes)
        if success:
            log.info(f"TRADE PLACED [iq.buy] [{pair}] {direction.upper()} "
                     f"${amount} exp={expiry_minutes}m order_id={order_id}")
            return True, order_id
        last_error = f"iq.buy returned False (id={order_id})"
        log.warning(f"[{pair}] iq.buy failed: {last_error} - trying turbo raw")
    except Exception as e:
        last_error = f"iq.buy exception: {e}"
        log.warning(f"[{pair}] {last_error} - trying turbo raw")

    # Attempt 2 & 3: manual timestamp + raw expirations API
    now = int(time.time())
    current_min = (now // 60) * 60
    next_min = current_min + 60
    if next_min - now > 30:
        base_min = next_min
    else:
        base_min = next_min + 60
    expired_ts = base_min + (expiry_minutes - 1) * 60

    log.info(f"[{pair}] computing raw expiry: now={now} "
             f"base_min={base_min} expired_ts={expired_ts}")

    for option_type in ("turbo", "binary"):
        try:
            success, order_id = iq.buy_by_raw_expirations(
                amount, pair, direction, option_type, expired_ts
            )
            if success:
                log.info(f"TRADE PLACED [{option_type}] [{pair}] "
                         f"{direction.upper()} ${amount} exp={expiry_minutes}m "
                         f"order_id={order_id}")
                return True, order_id
            last_error = f"raw [{option_type}] False (id={order_id})"
            log.warning(f"[{pair}] {last_error}")
        except Exception as e:
            last_error = f"raw [{option_type}] exception: {e}"
            log.warning(f"[{pair}] {last_error}")

    log.error(f"TRADE FAILED [{pair}] {direction.upper()} ${amount} "
              f"exp={expiry_minutes}m — all attempts failed. Last: {last_error}")
    return False, None


# ============================================================
# RESULT HANDLING (uses background threads for sleep-through-expiry)
# ============================================================

def _spawn_result_watcher(iq, order_id, pair, tf, direction, amount, expiry,
                          bot, chat_id, trigger_label) -> None:
    t = threading.Thread(
        target=_watch_trade_result,
        args=(iq, order_id, pair, tf, direction, amount, expiry,
              bot, chat_id, trigger_label),
        daemon=True,
        name=f"ResultWatcher-{pair}-{order_id}",
    )
    t.start()


def _watch_trade_result(iq, order_id, pair, tf, direction, amount, expiry,
                        bot, chat_id, trigger_label) -> None:
    """
    Sleep until shortly before the option's actual expiry, then poll quickly
    until the result settles.

    IQ Option aligns expiry to minute boundaries: a trade placed at time T with
    expiry_minutes=N expires at ceil((T + N*60) / 60) * 60 (the next minute
    boundary at or after T + N*60). We compute this explicitly so we wake
    _RESULT_EARLY_WAKE_SEC before the actual expiry rather than the nominal one,
    eliminating the 9-second overshoot caused by the old flat offset.
    """
    started = time.time()

    # Compute IQ's minute-aligned actual expiry. math.ceil handles the case
    # where started + expiry*60 lands exactly on a boundary (no extra minute).
    actual_expiry_ts = math.ceil((started + expiry * 60) / 60) * 60
    initial_sleep = max(1.0, actual_expiry_ts - started - _RESULT_EARLY_WAKE_SEC)
    log.debug(f"[{pair}] result watcher order={order_id} started={started:.0f} "
              f"actual_expiry={actual_expiry_ts:.0f} initial_sleep={initial_sleep:.1f}s")
    time.sleep(initial_sleep)

    profit: Optional[float] = None
    while time.time() - started < RESULT_TIMEOUT_SEC:
        try:
            profit = iq.check_win_v3(order_id)
        except Exception as e:
            log.warning(f"check_win_v3 error for order {order_id}: {e}")
            profit = None
        if profit is not None:
            break
        time.sleep(RESULT_POLL_INTERVAL_SEC)

    _handle_trade_result(iq, pair, tf, direction, amount, expiry,
                         profit, order_id, bot, chat_id, trigger_label)


def _handle_trade_result(iq, pair, tf, direction, amount, expiry,
                         profit: Optional[float], order_id: int,
                         bot, chat_id, trigger_label: str) -> None:
    """
    profit None  → timeout: release pair
    profit > 0   → WIN: reset, release
    profit == 0  → TIE: reset, release
    profit < 0, level<max → LOSS: advance, place follow-up immediately
    profit < 0, level==max → LOSS: reset, release
    """
    if profit is None:
        log.error(f"[{pair}/{tf}] order {order_id} did not settle in "
                  f"{RESULT_TIMEOUT_SEC}s — releasing pair")
        _release_pair(pair, order_id)
        _notify(bot, chat_id, f"⚠️ {pair} order {order_id} did not settle. Released.")
        return

    won = profit > 0
    tie = profit == 0
    outcome = "WIN" if won else ("TIE" if tie else "LOSS")

    with _trade_lock:
        _trade_history.append({
            "pair": pair, "tf": tf, "direction": direction, "amount": amount,
            "profit": profit, "outcome": outcome, "order_id": order_id,
            "trigger": trigger_label, "ts": datetime.now().isoformat(),
        })
        if len(_trade_history) > 500:
            del _trade_history[:100]

    # WIN / TIE: reset and release
    if won or tie:
        old, new = _advance_martingale(pair, won=True)
        _release_pair(pair, order_id)
        log.info(f"[{pair}/{tf}] {outcome} order={order_id} stake=${amount} "
                 f"pnl={profit:+.2f} | martingale {old}->{new} (reset)")
        emoji = "✅" if won else "➖"
        _notify(bot, chat_id,
                f"{emoji} {outcome}\n{pair} | {direction.upper()}\n"
                f"Stake: ${amount} | PnL: {profit:+.2f}\nNext: $1 (reset)")
        return

    # LOSS
    old, new = _advance_martingale(pair, won=False)

    if new == 0:
        # Wrapped — loss at max level, reset
        _release_pair(pair, order_id)
        log.info(f"[{pair}/{tf}] LOSS at max ${amount} order={order_id} "
                 f"pnl={profit:+.2f} | martingale RESET to $1")
        _notify(bot, chat_id,
                f"❌ LOSS at max level\n{pair} | {direction.upper()}\n"
                f"Stake: ${amount} | PnL: {profit:+.2f}\nChain reset to $1")
        return

    # Loss with rungs available — place martingale immediately
    next_amount = MARTINGALE_AMOUNTS[new]
    log.info(f"[{pair}/{tf}] LOSS order={order_id} stake=${amount} "
             f"pnl={profit:+.2f} | martingale {old}->{new} | "
             f"placing ${next_amount} {direction.upper()} immediately")
    _notify(bot, chat_id,
            f"❌ LOSS — placing martingale\n{pair} | {direction.upper()}\n"
            f"Stake: ${amount} → ${next_amount} (level {new})\nPnL: {profit:+.2f}")

    if not TRADING_ENABLED:
        log.info(f"[DRY RUN] would place martingale ${next_amount} on {pair}")
        _release_pair(pair, order_id)
        return

    success, new_order_id = _replace_with_martingale_atomic(
        iq, pair, order_id, direction, next_amount, expiry)
    if not success:
        log.error(f"[{pair}/{tf}] martingale follow-up FAILED. Resetting.")
        with _trade_lock:
            _martingale_level[pair] = 0
        _notify(bot, chat_id, f"⚠️ Martingale follow-up failed on {pair}. Reset to $1.")
        return

    _notify(bot, chat_id,
            f"🎯 MARTINGALE OPENED (level {new})\n{pair} | {direction.upper()}\n"
            f"Stake: ${next_amount} | Expiry: {expiry}m")

    _spawn_result_watcher(iq, new_order_id, pair, tf, direction,
                          next_amount, expiry, bot, chat_id,
                          trigger_label=f"martingale_l{new}")


def _notify(bot, chat_id, text: str) -> None:
    """Safe Telegram send — never raises."""
    if not (bot and chat_id):
        return
    try:
        bot.send_message(chat_id=chat_id, text=text)
    except Exception as e:
        log.warning(f"Telegram notify failed: {e}")


# ============================================================
# TRADE EXECUTION
# ============================================================

def _execute_trade(ob: Dict, iq, bot, chat_id, trigger: str) -> bool:
    """Place a fresh trade for an OB. Returns True if submitted."""
    pair = ob["pair"]
    tf = ob["timeframe"]
    direction = _direction_for_ob(ob["type"])
    expiry = EXPIRY_BY_TF.get(tf)
    if expiry is None:
        log.error(f"No expiry configured for tf={tf}; skip")
        return False

    if not TRADING_ENABLED:
        amount = get_next_amount(pair)
        log.info(f"[DRY RUN] {pair} {direction.upper()} ${amount} "
                 f"exp={expiry}m (trigger={trigger})")
        return False

    if _is_pair_busy(pair):
        log.info(f"[{pair}/{tf}] pair busy, skip {trigger}")
        return False

    amount = get_next_amount(pair)
    success, order_id = _try_place_atomic(iq, pair, direction, amount, expiry)
    if not success:
        return False

    # Mark this zone as traded — it will never be re-registered or re-evaluated.
    zone_id = ob.get("zone_id")
    if zone_id:
        with _trade_lock:
            _traded_zones[zone_id] = time.time()

    _notify(bot, chat_id,
            f"🎯 TRADE OPENED ({trigger})\n"
            f"{pair} | {tf} | {direction.upper()}\n"
            f"Stake: ${amount} | Expiry: {expiry}m\n"
            f"OB: [{ob.get('bottom')}-{ob.get('top')}] "
            f"score={ob.get('score', 0):.2f}")

    _spawn_result_watcher(iq, order_id, pair, tf, direction, amount, expiry,
                          bot, chat_id, trigger)
    return True


# ============================================================
# PUBLIC ENTRY POINTS (called from scan_loop)
# ============================================================

def register_ob(ob: Dict) -> str:
    """
    Called by scan_loop when a new OB is detected (this cycle).
    Registers the OB as a pending evaluator. Evaluation happens on the
    NEXT cycle's process_pair_cycle call.

    Returns:
        "skipped_disabled"     tf not in TRADE_TIMEFRAMES
        "skipped_pair_busy"    pair has active chain
        "skipped_duplicate"    zone_id already pending or watching
        "armed"                queued for next cycle evaluation
        "error"                exception
    """
    try:
        pair = ob["pair"]
        tf = ob["timeframe"]
        zone_id = ob["zone_id"]

        if tf not in TRADE_TIMEFRAMES:
            log.debug(f"[{pair}/{tf}] tf not in TRADE_TIMEFRAMES")
            return "skipped_disabled"

        if _is_pair_busy(pair):
            log.info(f"[{pair}/{tf}] pair has active chain - skip OB {zone_id[:12]}")
            return "skipped_pair_busy"

        with _trade_lock:
            if zone_id in _traded_zones:
                log.debug(f"[{pair}/{tf}] OB {zone_id[:12]} already traded — skip")
                return "skipped_already_traded"
            if zone_id in _pending_evaluators:
                log.debug(f"[{pair}/{tf}] OB {zone_id[:12]} already pending")
                return "skipped_duplicate"
            if zone_id in _pending_watchers:
                log.debug(f"[{pair}/{tf}] OB {zone_id[:12]} already watching")
                return "skipped_duplicate"

            sig_time = ob.get("signal_time") or time.time()
            forming_candle_start = (int(sig_time) // 60) * 60
            # The scanner fires signal_time right after the candle at
            # (forming_candle_start - 60) closes, so forming_candle_start is
            # the start of the candle currently opening — NOT the one that just
            # closed. Setting wait_for_close_after one second before
            # forming_candle_start lets the just-closed candle (whose close_ts
            # == forming_candle_start) satisfy the `close_ts > wait_after` check,
            # enabling same-cycle evaluation and eliminating the one-candle lag.
            wait_close = forming_candle_start - 1
            _pending_evaluators[zone_id] = {
                "ob": dict(ob),
                "wait_for_close_after": wait_close,
                "armed_at_walltime": time.time(),
            }

        log.info(f"[{pair}/{tf}] OB {ob['type']} {zone_id[:12]} REGISTERED - "
                 f"will evaluate next cycle (wait_after={wait_close})")
        return "armed"

    except Exception as e:
        log.error(f"register_ob error: {e}", exc_info=True)
        return "error"


# Backward-compat alias: scanner used to call handle_ob_signal with various
# arg counts. Keep both forms working.
def handle_ob_signal(ob: Dict, iq=None, bot=None, chat_id=None) -> str:
    return register_ob(ob)


def process_pair_cycle(pair: str, tf: str, df: pd.DataFrame, iq,
                       bot=None, chat_id=None) -> int:
    """
    The trader's PER-CYCLE entry point.

    Called by scan_loop ONCE per pair per minute, RIGHT AFTER fetching candles.
    Does ALL trader work for this pair/cycle synchronously:

      1. Run pending evaluators (OBs registered last cycle) — Case A/B decision
      2. Advance Case B watchers on the just-closed candle
      3. Place trades when conditions match

    Trades are placed inline (no background thread), so returning from this
    function means the trade is already submitted to IQ. The result-watcher
    thread is spawned only AFTER the trade is placed (to handle the 3-min
    expiry wait).

    Returns count of trades fired this cycle.
    """
    if tf not in TRADE_TIMEFRAMES:
        return 0
    if df is None or len(df) < 3:
        return 0

    fired = 0
    idx99 = _latest_closed_idx(df, tf)
    if idx99 < 1:
        return 0
    candle_99 = df.iloc[idx99]

    if not _is_closed(candle_99, tf):
        log.warning(f"[{pair}/{tf}] process_pair_cycle: candle 99 not closed: "
                    f"{_candle_label(candle_99, tf)}")
        return 0

    # Step 1: Evaluate pending OBs from previous cycle
    fired += _evaluate_pending_evaluators(pair, tf, df, iq, bot, chat_id)

    # Step 2: Advance Case B watchers
    fired += _advance_case_b_watchers(pair, tf, df, iq, bot, chat_id)

    return fired


def _evaluate_pending_evaluators(pair: str, tf: str, df: pd.DataFrame,
                                 iq, bot, chat_id) -> int:
    """
    For each pending evaluator on this pair/tf whose latest closed candle
    is NEWER than the evaluator's arm time, run Case A/B and:
      - Case A match → place trade immediately
      - Otherwise → register Case B watcher

    Uses candle 99 = latest closed candle, candle 98 = the one before it.
    """
    idx99 = _latest_closed_idx(df, tf)
    if idx99 < 1:
        return 0
    candle_99 = df.iloc[idx99]
    candle_98 = df.iloc[idx99 - 1]

    candle_99_close_ts = (int(candle_99["from"]) + _TF_SEC.get(tf, 60)
                          if "from" in candle_99.index else int(time.time()))

    with _trade_lock:
        relevant = [
            (zid, dict(p)) for zid, p in _pending_evaluators.items()
            if p["ob"]["pair"] == pair and p["ob"]["timeframe"] == tf
        ]

    fired = 0
    for zone_id, p in relevant:
        # Deferred rule: evaluate only once a candle has CLOSED strictly after
        # wait_for_close_after. With wait_for_close_after = forming_candle_start - 1,
        # this passes as soon as the candle that closed at forming_candle_start
        # is in the stream, enabling same-cycle evaluation.
        wait_after = p.get("wait_for_close_after")
        if wait_after is None:
            wait_after = p.get("armed_at_walltime", 0)
        if candle_99_close_ts <= wait_after:
            continue

        with _trade_lock:
            _pending_evaluators.pop(zone_id, None)

        ob = p["ob"]
        ob_type = ob["type"]

        if _is_pair_busy(pair):
            log.info(f"[{pair}/{tf}] evaluator {zone_id[:12]} pair busy - drop")
            continue

        c98 = _candle_color(candle_98)
        c99 = _candle_color(candle_99)
        setup = _expected_setup_color(ob_type)
        pullback = _expected_pullback_color(ob_type)

        log.info(f"[{pair}/{tf}] EVALUATING OB {ob_type} {zone_id[:12]}: "
                 f"candle98={_candle_label(candle_98, tf)} | "
                 f"candle99={_candle_label(candle_99, tf)} | "
                 f"(Case A wants 98={setup}, 99={pullback})")

        # Case A: 98=setup AND 99=pullback → trade NOW
        if c98 == setup and c99 == pullback:
            log.info(f"[{pair}/{tf}] CASE A MATCH for {zone_id[:12]}")
            if _execute_trade(ob, iq, bot, chat_id, trigger="case_a"):
                fired += 1
            continue

        # Otherwise arm a Case B watcher, phase based on 99's color
        if c99 == setup:
            initial_phase = PHASE_ABSORBING_SETUP
        elif c99 == pullback:
            initial_phase = PHASE_ABSORBING_PULLBACK
        else:
            initial_phase = PHASE_ABSORBING_SETUP

        _register_case_b_watcher(ob, initial_phase)

    return fired


def _advance_case_b_watchers(pair: str, tf: str, df: pd.DataFrame,
                             iq, bot, chat_id) -> int:
    """
    Advance Case B watcher state machines based on the latest closed candle.

    Bullish setup color = green, pullback color = red:
      - absorbing_setup:    stays while green/doji; transitions to pullback on red
      - absorbing_pullback: stays while red/doji; FIRES CALL on green

    Mirror for bearish.
    """
    idx99 = _latest_closed_idx(df, tf)
    if idx99 < 0:
        return 0
    candle_99 = df.iloc[idx99]
    new_color = _candle_color(candle_99)

    with _trade_lock:
        relevant = [
            (zid, dict(w)) for zid, w in _pending_watchers.items()
            if w["pair"] == pair and w["timeframe"] == tf
        ]

    fired = 0
    for zone_id, w in relevant:
        ob_type = w["ob_type"]
        setup = _expected_setup_color(ob_type)
        pullback = _expected_pullback_color(ob_type)
        phase = w["phase"]

        if phase == PHASE_ABSORBING_SETUP:
            if new_color == pullback:
                with _trade_lock:
                    if zone_id in _pending_watchers:
                        _pending_watchers[zone_id]["phase"] = PHASE_ABSORBING_PULLBACK
                log.info(f"[{pair}/{tf}] watcher {zone_id[:12]} {ob_type}: "
                         f"setup -> pullback (saw {new_color})")
            continue

        if phase == PHASE_ABSORBING_PULLBACK:
            if new_color == setup:
                if _is_pair_busy(pair):
                    log.info(f"[{pair}/{tf}] watcher {zone_id[:12]} trigger "
                             f"but pair busy — drop")
                    _pop_watcher(zone_id)
                    continue
                popped = _pop_watcher(zone_id)
                if popped is None:
                    continue
                log.info(f"[{pair}/{tf}] CASE B TRIGGER for {ob_type} "
                         f"zone {zone_id[:12]} (pullback -> {new_color})")
                ob_dict = {
                    "zone_id": zone_id, "pair": pair, "timeframe": tf,
                    "type": ob_type, "top": w["ob_top"],
                    "bottom": w["ob_bottom"], "score": 0.0,
                }
                if _execute_trade(ob_dict, iq, bot, chat_id, trigger="case_b"):
                    fired += 1

    return fired


# ============================================================
# STATUS
# ============================================================

def get_trader_status() -> Dict:
    with _trade_lock:
        return {
            "trading_enabled": TRADING_ENABLED,
            "pending_evaluators": len(_pending_evaluators),
            "active_watchers": len(_pending_watchers),
            "active_trades": dict(_active_trade),
            "martingale_levels": dict(_martingale_level),
            "trade_history_count": len(_trade_history),
            "traded_zones": len(_traded_zones),
            "recent_trades": _trade_history[-5:],
        }

# ============================================================
# SIGNAL WATCHER — one thread per OB signal
# ============================================================

# Watcher timeout (minutes). Watcher stops if no trade fires within this time.
WATCHER_TIMEOUT_MINUTES = 30

# How long after candle close before the watcher evaluates (seconds).
# 1.0s gives the stream cache time to update.
WATCHER_CANDLE_OFFSET_SEC = 1.5

# Registry of active watchers (zone_id -> thread). Read-only after spawn.
_active_watchers: Dict[str, threading.Thread] = {}
_watcher_registry_lock = threading.Lock()


def spawn_signal_watcher(ob: Dict, iq, bot=None, chat_id=None) -> bool:
    """
    Spawn a dedicated watcher thread for one OB signal.
    Called from scan_loop right after the Telegram chart is sent.

    Each watcher:
      - Wakes at HH:MM:01 every minute (just after candle close)
      - Evaluates Case A / Case B rules on the just-closed candle
      - Places trade when condition is met
      - Handles martingale chain inline via result-watcher threads
      - Stops after WATCHER_TIMEOUT_MINUTES if no trade fires

    Multiple watchers for the same pair run independently.

    Returns True if watcher was spawned, False if already exists for this zone_id.
    """
    zone_id = ob.get("zone_id", "")
    pair = ob.get("pair", "")
    tf = ob.get("timeframe", "1m")

    if tf not in TRADE_TIMEFRAMES:
        log.debug(f"[{pair}/{tf}] tf not in TRADE_TIMEFRAMES - no watcher")
        return False

    with _watcher_registry_lock:
        existing = _active_watchers.get(zone_id)
        if existing and existing.is_alive():
            log.debug(f"[{pair}/{tf}] watcher already active for {zone_id[:12]}")
            return False
        t = threading.Thread(
            target=_run_signal_watcher,
            args=(ob, iq, bot, chat_id),
            daemon=True,
            name=f"Watcher-{zone_id[:12]}",
        )
        _active_watchers[zone_id] = t

    t.start()
    log.info(f"[{pair}/{tf}] watcher spawned for {ob['type']} {zone_id[:12]} "
             f"(timeout={WATCHER_TIMEOUT_MINUTES}min)")
    return True


def _run_signal_watcher(ob: Dict, iq, bot, chat_id) -> None:
    """
    Background thread: evaluates one OB signal at each candle close.

    State machine:
      INIT          → evaluate at first candle close after spawn:
                        Case A match → TRADE
                        candle 99 == setup color  → ABSORBING_SETUP
                        candle 99 == pullback color → ABSORBING_PULLBACK
                        else (doji) → ABSORBING_SETUP

      ABSORBING_SETUP    → wait for pullback color → ABSORBING_PULLBACK
      ABSORBING_PULLBACK → wait for setup color   → TRADE

    After TRADE, thread exits. If WATCHER_TIMEOUT_MINUTES elapses, thread exits.
    """
    zone_id = ob["zone_id"]
    pair = ob["pair"]
    tf = ob["timeframe"]
    ob_type = ob["type"]
    setup_color = _expected_setup_color(ob_type)
    pullback_color = _expected_pullback_color(ob_type)

    phase = "INIT"
    spawned_at = time.time()
    timeout_sec = WATCHER_TIMEOUT_MINUTES * 60
    candles_evaluated = 0

    log.info(f"[{pair}/{tf}] WATCHER START {zone_id[:12]} type={ob_type}")

    import pandas as pd

    while True:
        # Check timeout
        if time.time() - spawned_at > timeout_sec:
            log.info(f"[{pair}/{tf}] WATCHER TIMEOUT {zone_id[:12]} "
                     f"after {WATCHER_TIMEOUT_MINUTES}min - no trade fired")
            _notify(bot, chat_id,
                    f"Watcher expired\n{pair} | {tf} | {ob_type.upper()}\n"
                    f"No signal in {WATCHER_TIMEOUT_MINUTES}min")
            break

        # Sleep until next candle close (HH:MM:00 + offset)
        now = time.time()
        next_minute = ((int(now) // 60) + 1) * 60
        sleep_until = next_minute + WATCHER_CANDLE_OFFSET_SEC
        sleep_for = max(0.05, sleep_until - time.time())
        log.debug(f"[{pair}/{tf}] watcher {zone_id[:12]} sleeping {sleep_for:.1f}s")
        time.sleep(sleep_for)

        if not _watcher_is_active(zone_id):
            break

        tf_seconds = _TF_SEC.get(tf, 60)

        # The candle that should have just closed: previous minute's start
        now_ts = int(time.time())
        expected_closed_from = ((now_ts // 60) * 60) - 60

        # Read candles from stream cache, with staleness retry.
        # At HH:MM:01 the stream may still hold the previous candle at iloc[-2];
        # retry up to 6 times (3s) until the freshly-closed candle appears.
        df = None
        candle_99 = None
        for attempt in range(6):
            try:
                candles_dict = iq.get_realtime_candles(pair, tf_seconds)
            except Exception as e:
                log.warning(f"[{pair}/{tf}] watcher get_realtime_candles error: {e}")
                time.sleep(0.5)
                continue

            if not candles_dict:
                time.sleep(0.5)
                continue

            snapshot = dict(candles_dict)
            candles = sorted(snapshot.values(), key=lambda c: c.get("from", 0))
            if len(candles) < 3:
                time.sleep(0.5)
                continue

            df = pd.DataFrame(candles)
            df.rename(columns={"min": "low", "max": "high"}, inplace=True)
            candle_99 = df.iloc[-2]
            actual_from = int(candle_99.get("from", 0))

            if actual_from >= expected_closed_from:
                if attempt > 0:
                    log.info(f"[{pair}/{tf}] watcher stream fresh after "
                             f"{attempt} retries")
                break  # fresh data, proceed
            # Stale — wait and retry
            log.debug(f"[{pair}/{tf}] watcher stream stale "
                      f"(got {actual_from}, want {expected_closed_from}), retry {attempt+1}")
            time.sleep(0.5)
        else:
            log.warning(f"[{pair}/{tf}] watcher stream still stale after retries - "
                        f"skipping this candle")
            continue

        if df is None or candle_99 is None:
            continue

        candle_98 = df.iloc[-3]

        if not _is_closed(candle_99, tf):
            log.debug(f"[{pair}/{tf}] watcher: candle 99 not yet closed")
            continue

        c99 = _candle_color(candle_99)
        c98 = _candle_color(candle_98)
        candles_evaluated += 1

        log.info(f"[{pair}/{tf}] WATCHER EVAL {zone_id[:12]} "
                 f"phase={phase} candle98={_candle_label(candle_98, tf)} "
                 f"candle99={_candle_label(candle_99, tf)}")

        # ===== STATE MACHINE =====

        if phase == "INIT":
            # Case A: 98=setup AND 99=pullback -> fire immediately
            if c98 == setup_color and c99 == pullback_color:
                log.info(f"[{pair}/{tf}] WATCHER CASE A -> fire trade")
                _watcher_execute_trade(ob, df, iq, bot, chat_id, trigger="case_a")
                break

            # Set initial Case B phase from candle 99's color
            if c99 == setup_color:
                phase = "ABSORBING_SETUP"
            elif c99 == pullback_color:
                phase = "ABSORBING_PULLBACK"
            else:
                phase = "ABSORBING_SETUP"  # doji -> treat as neutral

            log.info(f"[{pair}/{tf}] WATCHER Case B armed -> phase={phase}")
            continue

        if phase == "ABSORBING_SETUP":
            # Stay while seeing setup color or doji; transition on pullback
            if c99 == pullback_color:
                phase = "ABSORBING_PULLBACK"
                log.info(f"[{pair}/{tf}] WATCHER phase -> ABSORBING_PULLBACK "
                         f"(saw {c99})")
            continue

        if phase == "ABSORBING_PULLBACK":
            # Fire on first setup-color candle after the pullback phase
            if c99 == setup_color:
                log.info(f"[{pair}/{tf}] WATCHER CASE B TRIGGER -> fire trade "
                         f"(pullback -> {c99})")
                _watcher_execute_trade(ob, df, iq, bot, chat_id, trigger="case_b")
                break
            # Still pullback or doji -> stay in pullback phase
            continue

    # Cleanup
    with _watcher_registry_lock:
        _active_watchers.pop(zone_id, None)
    log.info(f"[{pair}/{tf}] WATCHER EXIT {zone_id[:12]} "
             f"(evaluated {candles_evaluated} candles)")


def _watcher_is_active(zone_id: str) -> bool:
    """Check if the watcher should keep running (hasn't been cancelled)."""
    with _watcher_registry_lock:
        t = _active_watchers.get(zone_id)
        return t is not None and t.is_alive()


def _watcher_execute_trade(ob: Dict, df, iq, bot, chat_id, trigger: str) -> None:
    """
    Place a fresh trade from the watcher. If pair is busy (existing chain),
    skip — the existing chain takes priority.
    After placing, spawn a result watcher for martingale handling.
    """
    pair = ob["pair"]
    tf = ob["timeframe"]

    if _is_pair_busy(pair):
        log.info(f"[{pair}/{tf}] watcher trade skipped - pair busy (active chain)")
        return

    direction = _direction_for_ob(ob["type"])
    expiry = EXPIRY_BY_TF.get(tf)
    if expiry is None:
        log.error(f"[{pair}/{tf}] no expiry configured for tf={tf}")
        return

    if not TRADING_ENABLED:
        amount = get_next_amount(pair)
        log.info(f"[DRY RUN] watcher would place {pair} {direction.upper()} "
                 f"${amount} exp={expiry}m (trigger={trigger})")
        return

    amount = get_next_amount(pair)
    success, order_id = _try_place_atomic(iq, pair, direction, amount, expiry)
    if not success:
        log.error(f"[{pair}/{tf}] watcher trade FAILED to place")
        return

    log.info(f"[{pair}/{tf}] WATCHER TRADE PLACED {direction.upper()} "
             f"${amount} exp={expiry}m order_id={order_id} trigger={trigger}")

    _notify(bot, chat_id,
            f"🎯 TRADE OPENED ({trigger})\n"
            f"{pair} | {tf} | {direction.upper()}\n"
            f"Stake: ${amount} | Expiry: {expiry}m\n"
            f"OB: [{ob.get('bottom')}-{ob.get('top')}] "
            f"score={ob.get('score', 0):.2f}")

    _spawn_result_watcher(iq, order_id, pair, tf, direction, amount, expiry,
                          bot, chat_id, trigger_label=trigger)


def get_active_signal_watchers() -> int:
    """Return count of live signal watcher threads."""
    with _watcher_registry_lock:
        return sum(1 for t in _active_watchers.values() if t.is_alive())
