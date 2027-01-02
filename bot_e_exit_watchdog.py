# bots/bot_e_exit_watchdog.py

import os
import json
import math
import time
from datetime import datetime, timezone
from collections import deque
import redis
from dotenv import load_dotenv
from shared.tick_stream import TickStreamReader

load_dotenv()

YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = int(os.getenv("YOUR_PORT", "6379"))
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

STREAM_TICKS = "STREAM_TICKS"
POSITIONS_KEY = "QUEUE_POSITIONS"
QUEUE_SELL = "QUEUE_SELL"

# LP withdrawals at or below this signed SOL amount are treated as rug pulls.
LP_RUG_SOL_THRESHOLD = float(os.getenv("BOT_E_LP_RUG_SOL", "-20.0"))
RUGGED_MINTS = "RUGGED_MINTS"        # Redis SET of mints whose liquidity was pulled
DISCARDED_MINTS = "DISCARDED_MINTS"  # Bot D will not (re)admit mints in this SET
RUGGED_MINTS_TTL_SEC = 3600

# Seconds after entry before density_collapse / sell_pressure may fire.
# Their 5s windows start empty, so the first couple of sells can trip them.
WARMUP_GRACE_SECONDS = 25

# Hard time stop: seconds after entry before a position is fully exited.
# Checked both on tick arrival (ingest_tick) and by wall clock in the main loop.
TIME_STOP_SECONDS = 300

# Drawdown trail off high_water.
# Early in a position (first INITIAL_DRAWDOWN_SECONDS) a wider tolerance is
# allowed so normal early volatility does not force an exit. Once the position
# is older than that, or once it has reached PROFIT_TIGHTEN_PCT profit, the
# tighter trail applies. The profit tightening is latched per position so it
# cannot flip back to the wider tolerance if the price later falls.
INITIAL_DRAWDOWN_SECONDS = 45
INITIAL_DRAWDOWN_PCT = 0.30
TIGHT_DRAWDOWN_PCT = 0.18
PROFIT_TIGHTEN_PCT = 0.20

r = redis.Redis(
    host=YOUR_HOST,
    port=YOUR_PORT,
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True,
)

# ---------------------------------------------------------
# Exit metric state (mirrors DiffMetricState but for sells)
# ---------------------------------------------------------

class ExitMetricState:
    def __init__(self, mint: str, entry_ts: int, entry_price: float | None):
        self.mint = mint
        self.entry_ts = entry_ts
        self.entry_price = entry_price

        # Weighted volume windows (same as Bot X)
        self.win2s = deque()
        self.win3s = deque()
        self.win5s = deque()
        self.win7s = deque()
        self.win10s = deque()

        self.prev_sum2s = 0.0
        self.prev_sum3s = 0.0
        self.prev_sum5s = 0.0
        self.prev_sum7s = 0.0
        self.prev_sum10s = 0.0

        # Price tracking
        self.recent_prices = deque(maxlen=40)
        self.high_water = entry_price   # highest price seen since entry
        # A higher price seen on one evaluated tick; it only raises high_water
        # once the next evaluated tick also prints above high_water.
        self.pending_high = None

        # Buy / sell density
        self.recent_buy_ts = deque(maxlen=40)
        self.recent_sell_ts = deque(maxlen=40)

        self.last_exit_check_ts = 0
        self.partial_done = False   # at most one PARTIAL_EXIT per position
        # Previous evaluated tick's raw price-stop hits (single-print confirmation)
        self.prev_drawdown = False
        self.prev_from_entry_stop = False
        # Latched once high_water reaches +PROFIT_TIGHTEN_PCT over entry.
        self.profit_tightened = False

    def prune(self, window: deque, now_ts: int, seconds: int):
        cutoff = now_ts - seconds
        while window and window[0][0] < cutoff:
            window.popleft()

    def ingest_tick(self, tick: dict) -> dict | None:
        side = tick.get("side")
        ts = tick.get("ts")
        if side not in ("buy", "sell") or ts is None:
            return None

        sol = abs(float(tick.get("sol_amount", 0)))
        weight = min(sol, 30.0) if side == "buy" else min(sol, 12.0)
        val = weight if side == "buy" else -weight

        # Update windows
        for win, secs in [
            (self.win2s, 2), (self.win3s, 3), (self.win5s, 5),
            (self.win7s, 7), (self.win10s, 10)
        ]:
            win.append((ts, val))
            self.prune(win, ts, secs)

        sum2s = sum(v for _, v in self.win2s)
        sum3s = sum(v for _, v in self.win3s)
        sum5s = sum(v for _, v in self.win5s)
        sum7s = sum(v for _, v in self.win7s)
        sum10s = sum(v for _, v in self.win10s)

        diff2s = sum2s - self.prev_sum2s
        diff3s = sum3s - self.prev_sum3s
        diff5s = sum5s - self.prev_sum5s
        diff7s = sum7s - self.prev_sum7s
        diff10s = sum10s - self.prev_sum10s

        self.prev_sum2s = sum2s
        self.prev_sum3s = sum3s
        self.prev_sum5s = sum5s
        self.prev_sum7s = sum7s
        self.prev_sum10s = sum10s

        # Price
        price = tick.get("price")
        if price is not None and price > 0:
            price = float(price)
            self.recent_prices.append((ts, price))
            # 2-tick high-water confirmation: a single bad high print must not
            # inflate high_water and make the next normal ticks look like a drawdown.
            if self.high_water is None:
                self.high_water = price
                self.pending_high = None
            elif price > self.high_water:
                if self.pending_high is not None:
                    # Advance only to the level both ticks agree on, never to an
                    # unconfirmed spike.
                    confirmed = min(self.pending_high, price)
                    self.high_water = max(self.high_water, confirmed)
                    self.pending_high = price if price > self.high_water else None
                else:
                    self.pending_high = price
            else:
                self.pending_high = None

        # Density
        if side == "buy":
            self.recent_buy_ts.append(ts)
        else:
            self.recent_sell_ts.append(ts)

        # keep last 8 s
        while self.recent_buy_ts and self.recent_buy_ts[0] < ts - 8:
            self.recent_buy_ts.popleft()
        while self.recent_sell_ts and self.recent_sell_ts[0] < ts - 8:
            self.recent_sell_ts.popleft()

        buys_5s = sum(1 for t in self.recent_buy_ts if t >= ts - 5)
        sells_5s = sum(1 for t in self.recent_sell_ts if t >= ts - 5)

        # -------------------------------------------------
        # Exit logic
        # -------------------------------------------------
        hold_seconds = ts - self.entry_ts
        age_sec = hold_seconds if hold_seconds > 0 else 0
        warmed_up = age_sec >= WARMUP_GRACE_SECONDS

        # 1. Hard time stop
        time_stop = hold_seconds > TIME_STOP_SECONDS   # 5 minutes

        # 2. Strong sell-side acceleration
        sell_pressure = warmed_up and (
            (diff2s <= -8) or
            (diff3s <= -10) or
            (diff5s <= -12) or
            (sum2s < -10 and diff2s < 0)
        )

        # 3. Density collapse (buys dry up while sells appear)
        density_collapse = warmed_up and (buys_5s <= 1 and sells_5s >= 2)

        # 4. Drawdown from high-water mark
        # high_water only advances on a 2-tick confirmed high, so a single bad
        # high print cannot latch the tighter trail.
        if (not self.profit_tightened) and self.entry_price and self.entry_price > 0 \
                and self.high_water and self.high_water >= self.entry_price * (1 + PROFIT_TIGHTEN_PCT):
            self.profit_tightened = True
        if age_sec < INITIAL_DRAWDOWN_SECONDS and not self.profit_tightened:
            drawdown_limit = INITIAL_DRAWDOWN_PCT   # 30 % off the high in the first 45 s
        else:
            drawdown_limit = TIGHT_DRAWDOWN_PCT     # 18 % off the high after 45 s or once +20 %
        drawdown_now = False
        if self.high_water and price and self.high_water > 0:
            dd = (self.high_water - price) / self.high_water
            if dd >= drawdown_limit:
                drawdown_now = True

        # 5. From entry price (optional hard stop)
        from_entry_now = False
        if self.entry_price and price and self.entry_price > 0:
            if (price - self.entry_price) / self.entry_price <= -0.25:
                from_entry_now = True

        # Require the price stop on two consecutive evaluated ticks so one
        # bad print cannot force an exit.
        drawdown = drawdown_now and self.prev_drawdown
        from_entry_stop = from_entry_now and self.prev_from_entry_stop
        self.prev_drawdown = drawdown_now
        self.prev_from_entry_stop = from_entry_now

        should_full_exit = time_stop or sell_pressure or density_collapse or drawdown or from_entry_stop

        # Simple partial: take some profit if we are nicely up and momentum fades
        should_partial = False
        if (not should_full_exit) and self.entry_price and price:
            pnl_pct = (price - self.entry_price) / self.entry_price
            if (not self.partial_done) and pnl_pct >= 0.35 and (diff3s < 0 or buys_5s <= 1):
                should_partial = True

        return {
            "mint": self.mint,
            "ts": ts,
            "hold_seconds": hold_seconds,
            "diff_2s": diff2s,
            "diff_3s": diff3s,
            "diff_5s": diff5s,
            "sum_2s": sum2s,
            "buys_5s": buys_5s,
            "sells_5s": sells_5s,
            "high_water": self.high_water,
            "current_price": price,
            "time_stop": time_stop,
            "sell_pressure": sell_pressure,
            "density_collapse": density_collapse,
            "drawdown": drawdown,
            "from_entry_stop": from_entry_stop,
            "should_full_exit": should_full_exit,
            "should_partial": should_partial,
        }


# ---------------------------------------------------------
# Helpers
# ---------------------------------------------------------

def load_open_positions():
    positions = []
    for raw in r.lrange(POSITIONS_KEY, 0, -1):
        try:
            positions.append(json.loads(raw))
        except Exception:
            pass
    return positions


def push_sell_signal(mint: str, symbol: str, action: str, reason: str):
    msg = {
        "mint": mint,
        "symbol": symbol,
        "action": action,
        "reason": reason,
        "timestamp": int(time.time()),
        "iso_time": datetime.now(timezone.utc).isoformat(),
    }
    r.lpush(QUEUE_SELL, json.dumps(msg))
    print(f"[Bot E] → {action} pushed for {symbol} ({mint}) | {reason}")


def get_lp_rug_amount(tick: dict) -> float | None:
    """Return the SOL amount if tick is an LP rug pull, regardless of price."""
    if tick.get("type") != "lp_event":
        return None
    value = tick.get("sol_amount")
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        amount = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if math.isfinite(amount) and amount <= LP_RUG_SOL_THRESHOLD:
        return amount
    return None


def blacklist_rugged_mint(mint: str):
    # The exit is pushed first; a blacklist failure must not break the loop.
    try:
        for key in (RUGGED_MINTS, DISCARDED_MINTS):
            r.sadd(key, mint)
            r.expire(key, RUGGED_MINTS_TTL_SEC)
    except Exception as e:
        print(f"[Bot E] Failed to blacklist rugged mint {mint} in Redis: {e}")


# ---------------------------------------------------------
# Main loop
# ---------------------------------------------------------

def run_exit_watchdog():
    print("[Bot E] Flow-based exit watchdog starting...")
    print(f"[Bot E] config: lp_rug_sol={LP_RUG_SOL_THRESHOLD:g} "
          f"(lp_event sol_amount <= {LP_RUG_SOL_THRESHOLD:g} SOL triggers immediate FULL_EXIT)")

    exit_states: dict[str, ExitMetricState] = {}
    rugged_mints: set[str] = set()
    exiting_mints: set[str] = set()          # ← NEW: mints we have already sent FULL_EXIT for
    last_signal_ts: dict[str, int] = {}      # ← NEW: simple per-mint cooldown
    tick_cursor = TickStreamReader("Bot E")  # start at 0-0, like the previous index 0


    while True:
        try:
            # Refresh open positions
            positions = load_open_positions()
            open_mints = {p["mint"] for p in positions if p.get("mint")}

            # Clean up states for closed positions
            for m in list(exit_states.keys()):
                if m not in open_mints:
                    del exit_states[m]
                    last_signal_ts.pop(m, None)

            # FULL_EXIT deletes the state, so exiting_mints must be cleared
            # against the open positions themselves; otherwise a later
            # re-entry of the same mint is ignored forever.
            for m in list(exiting_mints):
                if m not in open_mints:
                    exiting_mints.discard(m)
                    last_signal_ts.pop(m, None)

            # Create state only for brand-new positions
            for pos in positions:
                mint = pos.get("mint")
                if not mint or mint in exit_states or mint in exiting_mints:
                    continue

                entry_ts = int(pos.get("timestamp", time.time()))
                sol_in = float(pos.get("sol_in", 0))
                tokens = float(pos.get("tokens_in", 0)) or (
                    pos.get("amount_out", 0) / (10 ** pos.get("decimals", 6))
                )
                entry_price = (sol_in / tokens) if tokens > 0 else None

                exit_states[mint] = ExitMetricState(mint, entry_ts, entry_price)
                print(f"[Bot E] Tracking new position → {mint}")

            def exit_rugged_position(mint):
                # The buy may have been recorded after this cycle's snapshot.
                pos = next((p for p in positions if p.get("mint") == mint), None)
                if pos is None:
                    pos = next((p for p in load_open_positions() if p.get("mint") == mint), None)
                if pos is None or mint in exiting_mints:
                    return
                push_sell_signal(mint, pos.get("symbol", "UNKNOWN"), "FULL_EXIT", "lp_rug_pull")
                exiting_mints.add(mint)
                last_signal_ts[mint] = int(time.time())
                exit_states.pop(mint, None)

            # A position opened after its mint was rugged (or an exit that failed
            # to queue) must still exit immediately, even if no further ticks arrive.
            for mint in list(exit_states):
                if mint in rugged_mints and mint not in exiting_mints:
                    exit_rugged_position(mint)

            # Process new ticks
            for raw in tick_cursor.iter_available(r):
                if not raw:
                    continue

                try:
                    tick = json.loads(raw)
                except Exception:
                    continue

                if tick.get("type") == "lp_event":
                    rug_mint = tick.get("mint")
                    rug_amount = get_lp_rug_amount(tick)
                    if isinstance(rug_mint, str) and rug_mint and rug_amount is not None:
                        rugged_mints.add(rug_mint)
                        print(f"[Bot E] LP RUG detected → {rug_mint} | sol_amount={rug_amount:g}")
                        try:
                            exit_rugged_position(rug_mint)
                        finally:
                            blacklist_rugged_mint(rug_mint)
                    continue

                if tick.get("type") != "swap_tick":
                    continue

                mint = tick.get("mint")
                if mint not in exit_states or mint in exiting_mints:
                    continue

                # Simple cooldown (8 seconds)
                now = int(time.time())
                if now - last_signal_ts.get(mint, 0) < 8:
                    continue

                state = exit_states[mint]
                result = state.ingest_tick(tick)
                if result is None:
                    continue

                symbol = next(
                    (p.get("symbol", "UNKNOWN") for p in positions if p.get("mint") == mint),
                    "UNKNOWN"
                )

                if result["should_full_exit"]:
                    reason_parts = []
                    if result["time_stop"]:
                        reason_parts.append("time_stop")
                    if result["sell_pressure"]:
                        reason_parts.append("sell_pressure")
                    if result["density_collapse"]:
                        reason_parts.append("density_collapse")
                    if result["drawdown"]:
                        reason_parts.append("drawdown")
                    if result["from_entry_stop"]:
                        reason_parts.append("from_entry_stop")

                    push_sell_signal(mint, symbol, "FULL_EXIT", "+".join(reason_parts))
                    exiting_mints.add(mint)               # ← prevent further signals
                    last_signal_ts[mint] = now
                    del exit_states[mint]

                elif result["should_partial"]:
                    push_sell_signal(mint, symbol, "PARTIAL_EXIT", "profit_take_momentum_fade")
                    state.partial_done = True
                    last_signal_ts[mint] = now

            # Wall-clock time stop: the tick-driven check above only runs when a
            # new swap tick arrives for the mint, so a position whose mint goes
            # quiet would otherwise stay open forever. This fires FULL_EXIT
            # time_stop once TIME_STOP_SECONDS have passed since entry even with
            # no ticks. It is a hard stop, so it does not wait on the 8s
            # per-mint signal cooldown.
            now = int(time.time())
            for mint, state in list(exit_states.items()):
                if mint in exiting_mints:
                    continue
                if now - state.entry_ts > TIME_STOP_SECONDS:
                    symbol = next(
                        (p.get("symbol", "UNKNOWN") for p in positions if p.get("mint") == mint),
                        "UNKNOWN"
                    )
                    push_sell_signal(mint, symbol, "FULL_EXIT", "time_stop")
                    exiting_mints.add(mint)
                    last_signal_ts[mint] = now
                    del exit_states[mint]

            time.sleep(0.15)

        except Exception as e:
            print(f"[Bot E] Error: {e}")
            time.sleep(1)


if __name__ == "__main__":
    run_exit_watchdog()
