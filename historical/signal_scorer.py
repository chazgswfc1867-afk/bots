# historical/signal_scorer.py

from typing import List, Dict, Any, Optional
from dataclasses import dataclass


@dataclass
class SignalScore:
    signal_ts: int
    signal_price: float
    price_at_signal: float

    # Forward performance
    max_price_after: float
    min_price_after: float
    max_gain_pct: float
    max_drawdown_pct: float
    time_to_max_sec: int
    time_to_max_drawdown_sec: int

    # Early / late context
    move_low: float                 # lowest price in the look-back window
    move_high: float                # highest price in the full window
    pct_into_move: float            # 0.0 = right at the low, 1.0 = at the high
    early_score: str                # "very_early" | "early" | "mid" | "late" | "very_late"

    # Simulated PnL
    entry_sol: float = 0.01
    buy_slippage: float = 0.02      # 2%
    sell_slippage: float = 0.03     # 3%
    simulated_exit_price: float = 0.0
    simulated_pnl_sol: float = 0.0
    simulated_pnl_pct: float = 0.0

    classification: str = "unknown"
    notes: str = ""


class SignalScorer:
    def __init__(
        self,
        look_forward_seconds: int = 300,       # 5 min
        look_back_seconds: int = 600,          # 10 min before signal
        excellent_gain: float = 0.40,
        good_gain: float = 0.15,
        entry_sol: float = 0.01,
        buy_slippage: float = 0.02,
        sell_slippage: float = 0.03,
    ):
        self.look_forward = look_forward_seconds
        self.look_back = look_back_seconds
        self.excellent_gain = excellent_gain
        self.good_gain = good_gain
        self.entry_sol = entry_sol
        self.buy_slippage = buy_slippage
        self.sell_slippage = sell_slippage

    def score_signal(
        self,
        signal: Dict[str, Any],
        candles: List[Dict[str, Any]],
    ) -> SignalScore:
        signal_ts = int(signal["ts"])
        signal_price = float(signal.get("price") or 0)

        closest = self._find_closest_candle(candles, signal_ts)
        price_at_signal = closest["close"] if closest else signal_price

        # ---------- Forward window ----------
        window_end = signal_ts + self.look_forward
        future = [c for c in candles if signal_ts <= c["ts"] <= window_end]
        if not future:
            future = [c for c in candles if c["ts"] >= signal_ts][:3]

        if not future:
            return self._empty_score(signal_ts, signal_price, price_at_signal)

        max_price = max(c["high"] for c in future)
        min_price = min(c["low"] for c in future)

        max_gain = (max_price - price_at_signal) / price_at_signal if price_at_signal > 0 else 0.0
        max_dd = (min_price - price_at_signal) / price_at_signal if price_at_signal > 0 else 0.0

        max_candle = max(future, key=lambda c: c["high"])
        min_candle = min(future, key=lambda c: c["low"])
        time_to_max = max_candle["ts"] - signal_ts
        time_to_dd = min_candle["ts"] - signal_ts

        # ---------- Early / late context ----------
        lookback_start = signal_ts - self.look_back
        recent = [c for c in candles if lookback_start <= c["ts"] <= signal_ts]
        full_window = [c for c in candles if lookback_start <= c["ts"] <= window_end]

        move_low = min(c["low"] for c in recent) if recent else price_at_signal
        move_high = max(c["high"] for c in full_window) if full_window else max_price

        if move_high > move_low:
            pct_into_move = (price_at_signal - move_low) / (move_high - move_low)
        else:
            pct_into_move = 0.0

        early_score = self._early_label(pct_into_move)

        # ---------- Simulated PnL ----------
        # Buy at signal price + buy slippage
        effective_entry = price_at_signal * (1 + self.buy_slippage)

        # Simple exit rule for now: exit at the max price in the forward window
        # (we can later replace this with the real ExitMetricState logic)
        raw_exit = max_price
        effective_exit = raw_exit * (1 - self.sell_slippage)

        tokens_bought = self.entry_sol / effective_entry if effective_entry > 0 else 0
        sol_returned = tokens_bought * effective_exit
        pnl_sol = sol_returned - self.entry_sol
        pnl_pct = pnl_sol / self.entry_sol if self.entry_sol > 0 else 0.0

        # ---------- Classification ----------
        classification, notes = self._classify(max_gain, max_dd, pct_into_move)

        return SignalScore(
            signal_ts=signal_ts,
            signal_price=signal_price,
            price_at_signal=price_at_signal,
            max_price_after=max_price,
            min_price_after=min_price,
            max_gain_pct=max_gain,
            max_drawdown_pct=max_dd,
            time_to_max_sec=time_to_max,
            time_to_max_drawdown_sec=time_to_dd,
            move_low=move_low,
            move_high=move_high,
            pct_into_move=pct_into_move,
            early_score=early_score,
            entry_sol=self.entry_sol,
            buy_slippage=self.buy_slippage,
            sell_slippage=self.sell_slippage,
            simulated_exit_price=effective_exit,
            simulated_pnl_sol=pnl_sol,
            simulated_pnl_pct=pnl_pct,
            classification=classification,
            notes=notes,
        )

    def _early_label(self, pct: float) -> str:
        if pct < 0.15:
            return "very_early"
        if pct < 0.30:
            return "early"
        if pct < 0.60:
            return "mid"
        if pct < 0.80:
            return "late"
        return "very_late"

    def _classify(self, max_gain: float, max_dd: float, pct_into_move: float):
        if pct_into_move > 0.70:
            return "late", f"Already {pct_into_move:.0%} into the move"

        if max_gain >= self.excellent_gain and max_dd > -0.25:
            return "excellent", f"+{max_gain:.1%} with limited drawdown"

        if max_gain >= self.good_gain:
            return "good", f"+{max_gain:.1%} move after entry"

        if max_gain < 0.05 and max_dd < -0.20:
            return "bad", "Little upside + significant drawdown"

        return "neutral", f"Gain {max_gain:.1%}, DD {max_dd:.1%}"

    def _find_closest_candle(self, candles: List[Dict], ts: int) -> Optional[Dict]:
        if not candles:
            return None
        return min(candles, key=lambda c: abs(c["ts"] - ts))

    def _empty_score(self, ts, signal_price, price_at_signal):
        return SignalScore(
            signal_ts=ts,
            signal_price=signal_price,
            price_at_signal=price_at_signal,
            max_price_after=price_at_signal,
            min_price_after=price_at_signal,
            max_gain_pct=0.0,
            max_drawdown_pct=0.0,
            time_to_max_sec=0,
            time_to_max_drawdown_sec=0,
            move_low=price_at_signal,
            move_high=price_at_signal,
            pct_into_move=0.0,
            early_score="unknown",
            classification="unknown",
            notes="No future candles",
        )


def print_score(score: SignalScore):
    print("\n=== Signal Score ===")
    print(f"Timestamp        : {score.signal_ts}")
    print(f"Price at signal  : {score.price_at_signal:.8f}")
    print(f"Max after        : {score.max_price_after:.8f}  (+{score.max_gain_pct:.1%})")
    print(f"Min after        : {score.min_price_after:.8f}  ({score.max_drawdown_pct:.1%})")
    print(f"Time to max      : {score.time_to_max_sec}s")
    print(f"Position in move : {score.pct_into_move:.1%}  →  {score.early_score.upper()}")
    print(f"Simulated PnL    : {score.simulated_pnl_sol:+.5f} SOL  ({score.simulated_pnl_pct:+.1%})")
    print(f"Classification   : {score.classification.upper()}")
    print(f"Notes            : {score.notes}")
