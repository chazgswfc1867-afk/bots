# bots/bot_x-diff-metric_engine.py

import os
import json
import time
import redis
from collections import deque
from dotenv import load_dotenv
from shared.tick_stream import TickStreamReader

load_dotenv()

YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = int(os.getenv("YOUR_PORT", "6379"))
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

STREAM_TICKS = "STREAM_TICKS"
STREAM_DIFF_TICKS = "STREAM_DIFF_TICKS"
STREAM_DIFF_METRIC = "QUEUE_BUY"

# Per-mint cooldown after a buy signal, in seconds (was 12). A mint cannot
# re-signal until more than this many seconds have passed since its last buy signal.
SIGNAL_COOLDOWN_SEC = 300

# ---------------------------------------------------------
# Shadow / logging-only metrics (observational; never affect signal_buy)
# ---------------------------------------------------------
def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default

# Single-wallet concentration: flag when the largest buyer wallet accounts for
# more than this share of the buy SOL in the last 5s.
SINGLE_WALLET_CONCENTRATION_SOFT_THRESHOLD = _env_float("SINGLE_WALLET_CONCENTRATION_THRESHOLD", 0.75)
# Logging-only. Kept False on purpose: the concentration flag never blocks a signal.
SINGLE_WALLET_CONCENTRATION_ENFORCE = False

# Thin-book flag: observational only, set when the median price impact per SOL
# over the last 10s is at least this many percent per SOL.
THIN_BOOK_IMPACT_THRESHOLD = 15.0

# Launch-minute filter: block a buy signal when the token is <= 60s old and buy SOL
# in the last 5s is above this level. On gb57 delayed-entry replay this cut launch-minute
# ImmDrop from 42% to ~22% and lifted the median from -13.5% to -7.2%; the same direction
# held on delayed replays of gb51-gb54 (prior launch-minute ImmDrop 45% -> 21%).
LAUNCH_FILTER_MAX_AGE_SEC = 60
LAUNCH_FILTER_MAX_BUY_SOL_5S = 8.0
LAUNCH_FILTER_BLOCKED = "LAUNCH_FILTER_BLOCKED"
LAUNCH_FILTER_BLOCKED_MAX = 1000
STREAM_DIFF_TICKS_MAX = 2000   # Bot C reads only the last 200 diff snapshots
TOKEN_METADATA_PREFIX = "TOKEN_METADATA:"
_created_cache: dict[str, float | None] = {}


def token_age_seconds(mint: str, ts: float, tick: dict) -> float | None:
    """Age of the token at ts. Prefer launch_age_s on the tick, else TOKEN_METADATA created/ts."""
    la = tick.get("launch_age_s") if isinstance(tick, dict) else None
    if la is not None:
        try:
            return float(la)
        except (TypeError, ValueError):
            pass
    if mint not in _created_cache:
        created = None
        try:
            meta = r.hgetall(f"{TOKEN_METADATA_PREFIX}{mint}") or {}
            raw = meta.get("created_at") or meta.get("ts")
            if raw not in (None, ""):
                created = float(raw)
        except Exception:
            created = None
        _created_cache[mint] = created
    created = _created_cache.get(mint)
    if created is None:
        return None
    return float(ts) - created


def launch_filter_blocks(mint: str, ts: float, tick: dict, buy_sol_5s: float) -> tuple[bool, float | None]:
    age = token_age_seconds(mint, ts, tick)
    if age is None or age > LAUNCH_FILTER_MAX_AGE_SEC or age < 0:
        return False, age
    return buy_sol_5s > LAUNCH_FILTER_MAX_BUY_SOL_5S, age


SHADOW_KEYS = (
    "unique_buyers_5s", "unique_buyers_10s", "buyer_cohort_5s", "is_two_buyer_cohort",
    "top_buyer_share_5s", "top_buyer_share_10s", "single_wallet_concentrated", "concentration_threshold",
    "bot_w_wallets_buy", "bot_w_buy_ratio",
    "avg_trade_sol_10s", "impact_pct_per_sol_10s", "thin_book_flag",
)


def _median(vals):
    v = sorted(vals)
    n = len(v)
    if n == 0:
        return None
    mid = n // 2
    return v[mid] if n % 2 else (v[mid - 1] + v[mid]) / 2.0


def _fmt_pct(x):
    return "n/a" if x is None else f"{x * 100:.1f}%"


def _fmt_num(x, spec=".3f"):
    return "n/a" if x is None else format(x, spec)


def shadow_log_str(snapshot: dict) -> str:
    return (
        f"ub5s={snapshot['unique_buyers_5s']} ub10s={snapshot['unique_buyers_10s']} "
        f"cohort5s={snapshot['buyer_cohort_5s']} "
        f"top1_5s={_fmt_pct(snapshot['top_buyer_share_5s'])} top1_10s={_fmt_pct(snapshot['top_buyer_share_10s'])} "
        f"conc_flag={snapshot['single_wallet_concentrated']} "
        f"impact10s={_fmt_num(snapshot['impact_pct_per_sol_10s'], '.2f')}%/SOL "
        f"avg_sol10s={_fmt_num(snapshot['avg_trade_sol_10s'])} thin={snapshot['thin_book_flag']}"
    )

r = redis.Redis(
    host=YOUR_HOST,
    port=YOUR_PORT,
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True,
    socket_timeout=5,
    socket_connect_timeout=5,
    socket_keepalive=True,
)

# ---------------------------------------------------------
# Per-mint time-window diff metric state
# ---------------------------------------------------------

class DiffMetricState:
    def __init__(self, mint: str):
        self.mint = mint

        # Weighted volume windows
        self.win2s  = deque()
        self.win3s  = deque()
        self.win5s  = deque()
        self.win7s  = deque()
        self.win10s = deque()

        # New medium windows
        self.win15s = deque()
        self.win30s = deque()

        self.prev_sum2s  = 0.0
        self.prev_sum3s  = 0.0
        self.prev_sum5s  = 0.0
        self.prev_sum7s  = 0.0
        self.prev_sum10s = 0.0
        self.prev_sum15s = 0.0
        self.prev_sum30s = 0.0


        # Price history for guards  (ts, price)
        self.recent_prices = deque(maxlen=50)

        # Recent buy timestamps for density check
        self.recent_buy_ts = deque(maxlen=30)   # last ~30 buys

        # Raw SOL flow for the multi-tick buy-flow clause: (ts, side, sol)
        self.flow5s = deque()

        # Cooldown
        self.last_signal_ts = 0

        # Recent swap tick prices for the 5s price-velocity check: (ts, price or None)
        self.vel_prices = deque()

        # Shadow metrics: recent swap ticks (ts, side, sol, wallet, price or None)
        self.shadow_ticks = deque()

    def prune(self, window: deque, now_ts: int, seconds: int):
        cutoff = now_ts - seconds
        while window and window[0][0] < cutoff:
            window.popleft()

    def ingest_tick(self, tick: dict, wallet_velocity_snapshot: dict | None = None, refresh_wallet=None):
        side = tick.get("side")
        ts   = tick.get("ts")

        if side not in ("buy", "sell") or ts is None:
            return None

        # ---------- Weighting ----------
        sol = abs(float(tick.get("sol_amount", 0)))
        if side == "buy":
            weight = min(sol, 30.0)
        else:
            weight = min(sol, 8.0)

        val = weight if side == "buy" else -weight

        # Append + prune weighted windows
        for win, secs in [
            (self.win2s, 2), (self.win3s, 3), (self.win5s, 5),
            (self.win7s, 7), (self.win10s, 10),
            (self.win15s, 15), (self.win30s, 30)
        ]:
            win.append((ts, val))
            self.prune(win, ts, secs)

        # Current sums & diffs
        sum2s  = sum(v for _, v in self.win2s)
        sum3s  = sum(v for _, v in self.win3s)
        sum5s  = sum(v for _, v in self.win5s)
        sum7s  = sum(v for _, v in self.win7s)
        sum10s = sum(v for _, v in self.win10s)
        sum15s = sum(v for _, v in self.win15s)
        sum30s = sum(v for _, v in self.win30s)

        diff2s  = sum2s  - self.prev_sum2s
        diff3s  = sum3s  - self.prev_sum3s
        diff5s  = sum5s  - self.prev_sum5s
        diff7s  = sum7s  - self.prev_sum7s
        diff10s = sum10s - self.prev_sum10s
        diff15s = sum15s - self.prev_sum15s
        diff30s = sum30s - self.prev_sum30s

        self.prev_sum2s  = sum2s
        self.prev_sum3s  = sum3s
        self.prev_sum5s  = sum5s
        self.prev_sum7s  = sum7s
        self.prev_sum10s = sum10s
        self.prev_sum15s = sum15s
        self.prev_sum30s = sum30s

        # ---------- Price history ----------
        price = tick.get("price")
        if price is not None and price > 0:
            self.recent_prices.append((ts, float(price)))

        # ---------- 5s price velocity ----------
        # Earliest prior swap tick strictly earlier than this tick (ts < t_sig)
        # within [t_sig - 5, t_sig). Ticks sharing this tick's timestamp are skipped.
        # Block only if such a prior tick exists AND velocity <= 0%/s; if there is
        # no prior tick in the window (or a price is missing), allow the signal.
        p_sig = float(price) if price is not None and price > 0 else None
        prev_vel = None
        for t_prev, p_prev in reversed(self.vel_prices):
            if t_prev >= ts:
                continue
            if t_prev < ts - 5:
                break
            prev_vel = (t_prev, p_prev)   # keep going back to the earliest tick in window
        velocity_5s = None
        velocity_ok = True
        if prev_vel is not None:
            t_prev, p_prev = prev_vel
            if p_prev is not None and p_prev > 0 and p_sig is not None:
                velocity_5s = ((p_sig / p_prev) - 1.0) * 100.0 / max(ts - t_prev, 1)
                velocity_ok = velocity_5s > 0.0
        # Record this tick after evaluating it against earlier ticks
        self.vel_prices.append((ts, p_sig))
        while self.vel_prices and self.vel_prices[0][0] < ts - 5:
            self.vel_prices.popleft()

        # ---------- Buy density tracking ----------
        if side == "buy":
            self.recent_buy_ts.append(ts)
            # keep only last 8 seconds
            while self.recent_buy_ts and self.recent_buy_ts[0] < ts - 8:
                self.recent_buy_ts.popleft()

        # ---------- Raw buy/sell SOL over the last 5s ----------
        self.flow5s.append((ts, side, sol))
        while self.flow5s and self.flow5s[0][0] < ts - 5:
            self.flow5s.popleft()

        # =================================================
        # Signal logic  (balanced – more substance required)
        # =================================================


        # Short-window path (temporarily loosened for testing)
        short_signal = (
            (diff2s >= 3 and sum2s >= 4) or
            (diff3s >= 4 and sum3s >= 5) or
            (diff5s >= 5 and sum3s >= 6) or
            (sum2s >= 8 and diff2s > 1)
        )

        # Medium-window path (new – catches the 1-minute scale moves)
        medium_signal = (
            (diff15s >= 12 and sum15s >= 18) or
            (diff30s >= 18 and sum30s >= 25) or
            (sum15s >= 25 and diff15s > 5) or
            (sum30s >= 35 and diff30s > 8)
        )

        # Multi-tick buy-flow path: steady buying (>= 1.8 SOL of buys in 5s,
        # with buys >= 80% of the 5s SOL flow), evaluated on buy ticks only
        buy_flow_signal = False
        buy_sol_5s = sum(x for _, sd, x in self.flow5s if sd == "buy")
        if side == "buy":
            sell_sol_5s = sum(x for _, sd, x in self.flow5s if sd == "sell")
            flow_total_5s = buy_sol_5s + sell_sol_5s
            buy_flow_signal = (
                buy_sol_5s >= 1.8 and
                flow_total_5s > 0 and
                buy_sol_5s / flow_total_5s >= 0.85
            )

        volume_signal = short_signal or medium_signal or buy_flow_signal


        # 2. Wallet-velocity – soft
        unique_buyers_ok = True
        if wallet_velocity_snapshot is not None:
            wallets_buy      = wallet_velocity_snapshot.get("wallets_buy", 0) or 0
            buy_wallet_ratio = wallet_velocity_snapshot.get("buy_wallet_ratio") or 0.0
            if wallets_buy < 2 and buy_wallet_ratio < 0.5:
                unique_buyers_ok = False


        # 3. Price-from-low – tighter anti-extension filter
        price_ok = True
        if len(self.recent_prices) >= 4:
            prices = [p for _, p in self.recent_prices]
            low = min(prices)
            current = prices[-1]
            if low > 0 and (current - low) / low > 0.30:   # relaxed for testing
                price_ok = False


        # 4. Rising – stricter after large recent dumps
        rising_ok = True
        if len(self.recent_prices) >= 6:
            prices = [p for _, p in self.recent_prices]
            recent = prices[-3:]
            earlier = prices[-6:-3]

            # Normal case: newest should not be clearly lower
            if recent[-1] < recent[0] * 0.97:          # was 0.98
                rising_ok = False

            # Extra protection: if we just had a big dump, demand clearer recovery
            max_earlier = max(earlier)
            min_recent = min(recent)
            if max_earlier > 0 and (max_earlier - min_recent) / max_earlier > 0.35:  # was 0.40
                # We just saw >35 % drop – require the latest price to be meaningfully above the low
                if recent[-1] < min_recent * 1.12:     # was 1.08
                    rising_ok = False


        # 5. Density – require real activity
        density_ok = True
        buys_last_5s = sum(1 for t in self.recent_buy_ts if t >= ts - 5)
        if buys_last_5s < 2:                           # relaxed for testing
            density_ok = False


        # 6. Cooldown (per mint, SIGNAL_COOLDOWN_SEC after the last buy signal)
        cooldown_ok = (ts - self.last_signal_ts) > SIGNAL_COOLDOWN_SEC

        # Read current wallet data whenever it can affect a buy decision.
        if refresh_wallet is not None and (
            volume_signal and price_ok and rising_ok and density_ok
            and cooldown_ok and velocity_ok
        ):
            wallet_velocity_snapshot = refresh_wallet()
            unique_buyers_ok = True
            if wallet_velocity_snapshot is not None:
                wallets_buy = wallet_velocity_snapshot.get("wallets_buy", 0) or 0
                buy_wallet_ratio = wallet_velocity_snapshot.get("buy_wallet_ratio") or 0.0
                if wallets_buy < 2 and buy_wallet_ratio < 0.5:
                    unique_buyers_ok = False

        signal_buy = (
            volume_signal and
            unique_buyers_ok and
            price_ok and
            rising_ok and
            density_ok and
            cooldown_ok and
            velocity_ok
        )

        signal_sell = (diff7s <= -10) or (diff10s <= -12)

        if signal_buy:
            self.last_signal_ts = ts

        # ---------- Shadow metrics (logging only; computed after signal_buy) ----------
        shadow = self._shadow_metrics(ts, side, sol, tick, price, wallet_velocity_snapshot)

        snapshot = {
            "type": "diff_metric",
            "mint": self.mint,
            "ts": ts,

            "sum_2s": sum2s, "sum_3s": sum3s, "sum_5s": sum5s,
            "sum_7s": sum7s, "sum_10s": sum10s,
            "sum_15s": sum15s, "sum_30s": sum30s,

            "diff_2s": diff2s, "diff_3s": diff3s, "diff_5s": diff5s,
            "diff_7s": diff7s, "diff_10s": diff10s,
            "diff_15s": diff15s, "diff_30s": diff30s,

            "signal_buy": signal_buy,
            "signal_sell": signal_sell,

            # debugging flags
            "volume_signal":    volume_signal,
            "short_signal": short_signal,
            "medium_signal": medium_signal,
            "unique_buyers_ok": unique_buyers_ok,
            "price_ok":         price_ok,
            "rising_ok":        rising_ok,
            "density_ok":       density_ok,
            "cooldown_ok":      cooldown_ok,
            "buys_last_5s":     buys_last_5s,
            "velocity_ok":      velocity_ok,
            "velocity_5s_pct_per_s": velocity_5s,
            "buy_sol_5s":       buy_sol_5s,
        }
        snapshot.update(shadow)

        return snapshot

    def _shadow_metrics(self, ts, side, sol, tick, price, wallet_velocity_snapshot):
        """Observational metrics over [t - 10s, t]. Never used by signal_buy."""
        try:
            p_ok = None
            try:
                if price is not None and float(price) > 0:
                    p_ok = float(price)
            except (TypeError, ValueError):
                p_ok = None
            self.shadow_ticks.append((ts, side, sol, tick.get("wallet"), p_ok))
            while self.shadow_ticks and self.shadow_ticks[0][0] < ts - 10:
                self.shadow_ticks.popleft()

            win10 = [x for x in self.shadow_ticks if ts - 10 <= x[0] <= ts]
            win5 = [x for x in win10 if x[0] >= ts - 5]

            def buyers(win):
                return {w for _, sd, _, w, _ in win if sd == "buy" and w}

            def top_share(win):
                per = {}
                total = 0.0
                for _, sd, x, w, _ in win:
                    if sd != "buy":
                        continue
                    total += x
                    if w:
                        per[w] = per.get(w, 0.0) + x
                if total <= 0 or not per:
                    return None
                return max(per.values()) / total

            ub5 = len(buyers(win5))
            ub10 = len(buyers(win10))
            cohort = "0" if ub5 == 0 else "1" if ub5 == 1 else "exactly_2" if ub5 == 2 else "3_plus"
            top5 = top_share(win5)
            top10 = top_share(win10)
            concentrated = top5 is not None and top5 > SINGLE_WALLET_CONCENTRATION_SOFT_THRESHOLD

            # Impact proxy: valid positive-price ticks with abs(sol) > 0
            valid = [(x[4], x[2]) for x in win10 if x[4] is not None and x[4] > 0 and x[2] > 0]
            # Drop isolated extreme prints (e.g. dust trades): a tick whose price is
            # >2.5x or <0.4x BOTH neighbours is treated as a bad print.
            if len(valid) >= 3:
                kept = [valid[0]]
                for i in range(1, len(valid) - 1):
                    p_i, p_prev, p_next = valid[i][0], valid[i - 1][0], valid[i + 1][0]
                    hi = p_i > 2.5 * p_prev and p_i > 2.5 * p_next
                    lo = p_i < 0.4 * p_prev and p_i < 0.4 * p_next
                    if not (hi or lo):
                        kept.append(valid[i])
                kept.append(valid[-1])
                valid = kept
            avg_sol = (sum(x for _, x in valid) / len(valid)) if valid else None
            impact = None
            if len(valid) >= 3:
                steps = [abs(valid[i][0] / valid[i - 1][0] - 1.0) * 100.0 / valid[i][1]
                         for i in range(1, len(valid))]
                impact = _median(steps)
            elif len(valid) == 2:
                ps = [valid[0][0], valid[1][0]]
                tot = valid[0][1] + valid[1][1]
                impact = ((max(ps) / min(ps) - 1.0) * 100.0) / tot if tot > 0 else None
            thin = impact is not None and impact >= THIN_BOOK_IMPACT_THRESHOLD

            wv = wallet_velocity_snapshot or {}
            return {
                "unique_buyers_5s": ub5,
                "unique_buyers_10s": ub10,
                "buyer_cohort_5s": cohort,
                "is_two_buyer_cohort": ub5 == 2,
                "top_buyer_share_5s": top5,
                "top_buyer_share_10s": top10,
                "single_wallet_concentrated": concentrated,
                "concentration_threshold": SINGLE_WALLET_CONCENTRATION_SOFT_THRESHOLD,
                "bot_w_wallets_buy": wv.get("wallets_buy"),
                "bot_w_buy_ratio": wv.get("buy_wallet_ratio"),
                "avg_trade_sol_10s": avg_sol,
                "impact_pct_per_sol_10s": impact,
                "thin_book_flag": thin,
            }
        except Exception:
            return {k: None for k in SHADOW_KEYS}


def fetch_latest_wallet_velocity(mint: str, lookback: int = 40):
    raw_list = r.lrange("STREAM_WALLET_VELOCITY", -lookback, -1)
    for raw in reversed(raw_list):
        try:
            snap = json.loads(raw)
        except Exception:
            continue
        if snap.get("mint") == mint and snap.get("type") == "wallet_velocity":
            return snap
    return None


# Reuse the same wallet-velocity window briefly and batch diagnostic snapshot writes.
# Buy signals are still published immediately, after their diagnostic snapshots.
WALLET_CACHE_SEC = 0.10
DIFF_BATCH_SIZE = 20
DIFF_FLUSH_SEC = 0.10
_wallet_cache = None
_wallet_cache_at = 0.0
_pending_diffs = []
_pending_diffs_at = 0.0


class WalletRefreshError(Exception):
    pass


def fetch_cached_wallet_velocity(mint: str, lookback: int = 40, force=False):
    global _wallet_cache, _wallet_cache_at
    now = time.monotonic()
    if force or _wallet_cache is None or now - _wallet_cache_at >= WALLET_CACHE_SEC:
        raw_list = r.lrange("STREAM_WALLET_VELOCITY", -lookback, -1)
        parsed = []
        for raw in reversed(raw_list):
            try:
                parsed.append((True, json.loads(raw)))
            except Exception:
                parsed.append((False, None))
        _wallet_cache = parsed
        _wallet_cache_at = now
    for ok, snap in _wallet_cache:
        if ok and snap.get("mint") == mint and snap.get("type") == "wallet_velocity":
            return snap
    return None


def flush_diff_snapshots():
    global _pending_diffs
    if not _pending_diffs:
        return
    pipe = r.pipeline(transaction=False)
    try:
        pipe.rpush(STREAM_DIFF_TICKS, *_pending_diffs)
        pipe.ltrim(STREAM_DIFF_TICKS, -STREAM_DIFF_TICKS_MAX, -1)
        try:
            results = pipe.execute(raise_on_error=False)
        except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError):
            # Redis may already have applied the write. Do not resend and duplicate it.
            print(f"[Bot X] diff write unconfirmed for {len(_pending_diffs)} snapshots")
            _pending_diffs = []
            raise
    finally:
        pipe.reset()
    push_result, trim_result = results
    # A definite rejected write can be retried without duplicating entries.
    if isinstance(push_result, Exception):
        raise push_result
    _pending_diffs = []
    if isinstance(trim_result, Exception):
        print(f"[Bot X] diff trim error: {trim_result}")


def queue_diff_snapshot(payload):
    global _pending_diffs_at
    if not _pending_diffs:
        _pending_diffs_at = time.monotonic()
    _pending_diffs.append(payload)
    if len(_pending_diffs) > STREAM_DIFF_TICKS_MAX:
        del _pending_diffs[:-STREAM_DIFF_TICKS_MAX]


# ---------------------------------------------------------
# Main loop
# ---------------------------------------------------------

def run_diff_metric_engine():
    print("[Bot X] Time-window diff metric engine starting...")
    print(f"[Bot X] Connecting to Redis at {YOUR_HOST}:{YOUR_PORT}")

    mint_states: dict[str, DiffMetricState] = {}
    tick_cursor = TickStreamReader("Bot X")  # start at 0-0, like the previous index 0

    try:
        _run_diff_loop(mint_states, tick_cursor)
    finally:
        try:
            flush_diff_snapshots()
        except Exception as e:
            print(f"[Bot X] diff flush error on shutdown: {e}")


def _run_diff_loop(mint_states, tick_cursor):
    unprocessed_raw = None
    while True:
        try:
            if _pending_diffs and (
                not tick_cursor.buffer
                or len(_pending_diffs) >= DIFF_BATCH_SIZE
                or time.monotonic() - _pending_diffs_at >= DIFF_FLUSH_SEC
            ):
                flush_diff_snapshots()

            found, raw = tick_cursor.read_one(r)
            if not found:
                time.sleep(0.05)
                continue

            if not raw:
                continue

            try:
                tick = json.loads(raw)
            except json.JSONDecodeError:
                continue

            if tick.get("type") != "swap_tick":
                continue

            mint = tick.get("mint")
            if not mint:
                continue

            state = mint_states.get(mint)
            if state is None:
                state = DiffMetricState(mint)
                mint_states[mint] = state

            # Single ingest only
            unprocessed_raw = raw
            wv_snap = fetch_cached_wallet_velocity(mint)
            saved_state = None

            def refresh_wallet():
                try:
                    return fetch_cached_wallet_velocity(mint, force=True)
                except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError) as e:
                    raise WalletRefreshError() from e

            # Keep a rollback copy so a failed wallet read cannot lose or partly apply a tick.
            saved_state = {
                k: (v.copy() if isinstance(v, deque) else v)
                for k, v in state.__dict__.items()
            }
            try:
                snapshot = state.ingest_tick(
                    tick, wallet_velocity_snapshot=wv_snap, refresh_wallet=refresh_wallet
                )
            except WalletRefreshError as e:
                state.__dict__.update(saved_state)
                raise e.__cause__
            unprocessed_raw = None
            if snapshot is None:
                continue

            # Debug push
            queue_diff_snapshot(json.dumps({
                "mint": mint,
                "ts": snapshot["ts"],
                "diff_2s": snapshot["diff_2s"],
                "diff_3s": snapshot["diff_3s"],
                "diff_5s": snapshot["diff_5s"],
                "diff_7s": snapshot["diff_7s"],
                "diff_10s": snapshot["diff_10s"],
                "diff_15s": snapshot["diff_15s"],
                "diff_30s": snapshot["diff_30s"],
                "volume_signal": snapshot["volume_signal"],
                "short_signal": snapshot["short_signal"],
                "medium_signal": snapshot["medium_signal"],
                "unique_buyers_ok": snapshot["unique_buyers_ok"],
                "price_ok": snapshot["price_ok"],
                "rising_ok": snapshot["rising_ok"],
                "density_ok": snapshot["density_ok"],
                "cooldown_ok": snapshot["cooldown_ok"],
                "buys_last_5s": snapshot["buys_last_5s"],
                "velocity_ok": snapshot["velocity_ok"],
                "velocity_5s_pct_per_s": snapshot["velocity_5s_pct_per_s"],
                # shadow / logging-only metrics
                **{k: snapshot.get(k) for k in SHADOW_KEYS},
            }))

            print(
                f"[Bot X] diff → mint={mint} "
                f"2s={snapshot['diff_2s']:.1f} "
                f"3s={snapshot['diff_3s']:.1f} "
                f"5s={snapshot['diff_5s']:.1f} "
                f"7s={snapshot['diff_7s']:.1f} "
                f"10s={snapshot['diff_10s']:.1f} "
                f"15s={snapshot['diff_15s']:.1f} "
                f"30s={snapshot['diff_30s']:.1f} "
                f"BUY={snapshot['signal_buy']} "
                f"(vol={snapshot['volume_signal']} "
                f"uniq={snapshot['unique_buyers_ok']} "
                f"price={snapshot['price_ok']} "
                f"rise={snapshot['rising_ok']} "
                f"dens={snapshot['density_ok']} "
                f"cd={snapshot['cooldown_ok']} "
                f"vel={snapshot['velocity_ok']} "
                f"vel5s={'n/a' if snapshot['velocity_5s_pct_per_s'] is None else format(snapshot['velocity_5s_pct_per_s'], '+.2f')} "
                f"buys5s={snapshot['buys_last_5s']}) "
                f"[shadow {shadow_log_str(snapshot)}] "
                f"t={snapshot['ts']}"
            )


            # Diagnostic snapshots are capped when the batch is flushed.
            # Make them available to Bot C before publishing a buy signal.
            if snapshot["signal_buy"]:
                flush_diff_snapshots()
                buy_sol_5s = float(snapshot.get("buy_sol_5s") or 0.0)
                blocked, age = launch_filter_blocks(mint, snapshot["ts"], tick, buy_sol_5s)
                if blocked:
                    # Do not start the cooldown: a later launch-minute tick on this mint may pass.
                    state.last_signal_ts = 0 if state.last_signal_ts == snapshot["ts"] else state.last_signal_ts
                    blocked_rec = {
                        "type": "launch_filter_blocked",
                        "mint": mint,
                        "ts": snapshot["ts"],
                        "age_s": None if age is None else round(age, 3),
                        "buy_sol_5s": round(buy_sol_5s, 6),
                        "discovery_source": tick.get("discovery_source"),
                        "reason": "launch_minute_buy_sol_5s",
                        **{k: snapshot.get(k) for k in SHADOW_KEYS},
                    }
                    try:
                        r.rpush(LAUNCH_FILTER_BLOCKED, json.dumps(blocked_rec))
                        r.ltrim(LAUNCH_FILTER_BLOCKED, -LAUNCH_FILTER_BLOCKED_MAX, -1)
                    except Exception as e:
                        print(f"[Bot X] blocked-signal log error: {e}")
                    print(
                        f"[Bot X] LAUNCH_FILTER_BLOCK mint={mint} t={snapshot['ts']} "
                        f"age={'n/a' if age is None else format(age, '.1f')} "
                        f"buy_sol_5s={buy_sol_5s:.3f} src={tick.get('discovery_source')}"
                    )
                    continue
                r.rpush(STREAM_DIFF_METRIC, json.dumps({
                    "type": "buy_signal",
                    "mint": mint,
                    "ts": snapshot["ts"],
                    "reason": "diff_metric",

                    # diffs
                    "diff_2s": snapshot["diff_2s"],
                    "diff_3s": snapshot["diff_3s"],
                    "diff_5s": snapshot["diff_5s"],
                    "diff_7s": snapshot["diff_7s"],
                    "diff_10s": snapshot["diff_10s"],
                    "diff_15s": snapshot["diff_15s"],
                    "diff_30s": snapshot["diff_30s"],


                    # sums
                    "sum_2s": snapshot["sum_2s"],
                    "sum_3s": snapshot["sum_3s"],
                    "sum_5s": snapshot["sum_5s"],
                    "sum_7s": snapshot["sum_7s"],
                    "sum_10s": snapshot["sum_10s"],
                    "sum_15s": snapshot["sum_15s"],
                    "sum_30s": snapshot["sum_30s"],


                    # flags + density
                    "volume_signal": snapshot["volume_signal"],
                    "short_signal": snapshot["short_signal"],
                    "medium_signal": snapshot["medium_signal"],
                    "unique_buyers_ok": snapshot["unique_buyers_ok"],
                    "price_ok": snapshot["price_ok"],
                    "rising_ok": snapshot["rising_ok"],
                    "density_ok": snapshot["density_ok"],
                    "cooldown_ok": snapshot["cooldown_ok"],
                    "buys_last_5s": snapshot["buys_last_5s"],
                    "velocity_ok": snapshot["velocity_ok"],
                    "velocity_5s_pct_per_s": snapshot["velocity_5s_pct_per_s"],
                    # shadow / logging-only metrics (never affect the signal)
                    **{k: snapshot.get(k) for k in SHADOW_KEYS},
                    "concentration_enforce": SINGLE_WALLET_CONCENTRATION_ENFORCE,
                }))
                print(
                    f"[Bot X] BUY SIGNAL → mint={mint} t={snapshot['ts']} "
                    f"vel5s={'n/a' if snapshot['velocity_5s_pct_per_s'] is None else format(snapshot['velocity_5s_pct_per_s'], '+.2f')} "
                    f"[shadow {shadow_log_str(snapshot)}] "
                    f"bot_w_wallets_buy={snapshot.get('bot_w_wallets_buy')} "
                    f"conc_enforce={SINGLE_WALLET_CONCENTRATION_ENFORCE}"
                )


        except Exception as e:
            if unprocessed_raw is not None:
                if isinstance(e, (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError)):
                    # The tick has not changed signal state; retry it after reconnecting.
                    tick_cursor.buffer.appendleft(unprocessed_raw)
                unprocessed_raw = None
            print(f"[Bot X] Error: {e}")
            time.sleep(1)


if __name__ == "__main__":
    run_diff_metric_engine()
