# historical/signal_scorer.py

from typing import List, Dict, Any, Optional
from dataclasses import dataclass


@dataclass
class SignalScore:
    signal_ts: int
    signal_price: float
    price_at_signal: float
    max_price_after: float
    min_price_after: float
    max_gain_pct: float          # highest point after signal vs entry
    max_drawdown_pct: float      # worst drop after signal vs entry
    time_to_max_sec: int         # how long until the peak
    time_to_max_drawdown_sec: int
    classification: str          # "excellent" | "good" | "late" | "bad" | "unknown"
    notes: str


class SignalScorer:
    """
    Evaluates how good a buy signal was relative to the surrounding price action.
    """

    def __init__(
        self,
        look_forward_seconds: int = 300,      # 5 minutes by default
        excellent_gain: float = 0.40,         # +40%
        good_gain: float = 0.15,              # +15%
        late_threshold: float = 0.60,         # if already >60% up from recent low → late
    ):
        self.look_forward = look_forward_seconds
        self.excellent_gain = excellent_gain
        self.good_gain = good_gain
        self.late_threshold = late_threshold

    def score_signal(
        self,
        signal: Dict[str, Any],
        candles: List[Dict[str, Any]],
    ) -> SignalScore:
        """
        signal: one record from ReplayEngine.signals
        candles: the original OHLCV list (sorted by ts)
        """
        signal_ts = signal["ts"]
        signal_price = float(signal.get("price") or 0)

        # Find the candle closest to the signal
        closest_candle = self._find_closest_candle(candles, signal_ts)
        price_at_signal = closest_candle["close"] if closest_candle else signal_price

        # Candles after the signal
        future_candles = [c for c in candles if c["ts"] >= signal_ts]

        if not future_candles:
            return SignalScore(
                signal_ts=signal_ts,
                signal_price=signal_price,
                price_at_signal=price_at_signal,
                max_price_after=price_at_signal,
                min_price_after=price_at_signal,
                max_gain_pct=0.0,
                max_drawdown_pct=0.0,
                time_to_max_sec=0,
                time_to_max_drawdown_sec=0,
                classification="unknown",
                notes="No future candles available",
            )

        # Limit the look-forward window
        window_end = signal_ts + self.look_forward
        window_candles = [c for c in future_candles if c["ts"] <= window_end]
        if not window_candles:
            window_candles = future_candles[:1]

        max_price = max(c["high"] for c in window_candles)
        min_price = min(c["low"] for c in window_candles)

        max_gain_pct = (max_price - price_at_signal) / price_at_signal if price_at_signal > 0 else 0
        max_drawdown_pct = (min_price - price_at_signal) / price_at_signal if price_at_signal > 0 else 0

        # Time to max / min
        max_candle = max(window_candles, key=lambda c: c["high"])
        min_candle = min(window_candles, key=lambda c: c["low"])

        time_to_max = max_candle["ts"] - signal_ts
        time_to_dd = min_candle["ts"] - signal_ts

        # Classification
        classification, notes = self._classify(
            max_gain_pct,
            max_drawdown_pct,
            price_at_signal,
            candles,
            signal_ts,
        )

        return SignalScore(
            signal_ts=signal_ts,
            signal_price=signal_price,
            price_at_signal=price_at_signal,
            max_price_after=max_price,
            min_price_after=min_price,
            max_gain_pct=max_gain_pct,
            max_drawdown_pct=max_drawdown_pct,
            time_to_max_sec=time_to_max,
            time_to_max_drawdown_sec=time_to_dd,
            classification=classification,
            notes=notes,
        )

    def _find_closest_candle(self, candles: List[Dict], ts: int) -> Optional[Dict]:
        if not candles:
            return None
        return min(candles, key=lambda c: abs(c["ts"] - ts))

    def _classify(
        self,
        max_gain: float,
        max_dd: float,
        price_at_signal: float,
        candles: List[Dict],
        signal_ts: int,
    ):
        # Look at recent low before the signal (last 5–10 minutes)
        recent = [c for c in candles if signal_ts - 600 <= c["ts"] <= signal_ts]
        if recent:
            recent_low = min(c["low"] for c in recent)
            already_up = (price_at_signal - recent_low) / recent_low if recent_low > 0 else 0
        else:
            already_up = 0

        if already_up > self.late_threshold:
            return "late", f"Already up {already_up:.1%} from recent low"

        if max_gain >= self.excellent_gain and max_dd > -0.25:
            return "excellent", f"+{max_gain:.1%} with limited drawdown"

        if max_gain >= self.good_gain:
            return "good", f"+{max_gain:.1%} move after entry"

        if max_gain < 0.05 and max_dd < -0.20:
            return "bad", "Little upside and significant drawdown"

        return "neutral", f"Gain {max_gain:.1%}, DD {max_dd:.1%}"


def print_score(score: SignalScore):
    print("\n=== Signal Score ===")
    print(f"Timestamp       : {score.signal_ts}")
    print(f"Signal price    : {score.signal_price:.8f}")
    print(f"Price at signal : {score.price_at_signal:.8f}")
    print(f"Max after       : {score.max_price_after:.8f}  (+{score.max_gain_pct:.1%})")
    print(f"Min after       : {score.min_price_after:.8f}  ({score.max_drawdown_pct:.1%})")
    print(f"Time to max     : {score.time_to_max_sec}s")
    print(f"Classification  : {score.classification.upper()}")
    print(f"Notes           : {score.notes}")
