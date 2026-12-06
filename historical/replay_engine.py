# historical/replay_engine.py

import sys
import os
import time
from typing import List, Dict, Any, Optional
from collections import defaultdict

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from bot_x_diff_metric_engine import DiffMetricState
from signal_scorer import SignalScorer, print_score

class ReplayEngine:
    """
    Feeds historical ticks into DiffMetricState and records every buy signal.
    """

    def __init__(self, mint: str):
        self.mint = mint
        self.state = DiffMetricState(mint)
        self.signals: List[Dict[str, Any]] = []
        self.all_snapshots: List[Dict[str, Any]] = []

    def run(self, ticks: List[Dict[str, Any]], wallet_velocity_snapshots: Optional[Dict[int, dict]] = None):
        """
        ticks: list of swap_tick dicts (sorted by ts)
        wallet_velocity_snapshots: optional dict of {ts: wallet_velocity_snapshot}
                                   (for now we can pass None)
        """
        print(f"[ReplayEngine] Starting replay for {self.mint[:8]}... ({len(ticks)} ticks)")

        for i, tick in enumerate(ticks):
            if tick.get("type") != "swap_tick":
                continue

            # Optional: attach a wallet-velocity snapshot if we have one for this second
            wv_snap = None
            if wallet_velocity_snapshots is not None:
                wv_snap = wallet_velocity_snapshots.get(tick["ts"])

            snapshot = self.state.ingest_tick(tick, wallet_velocity_snapshot=wv_snap)

            if snapshot is None:
                continue

            self.all_snapshots.append(snapshot)

            if snapshot.get("signal_buy"):
                signal_record = {
                    "mint": self.mint,
                    "ts": snapshot["ts"],
                    "price": tick.get("price"),
                    "diff_2s": snapshot.get("diff_2s"),
                    "diff_3s": snapshot.get("diff_3s"),
                    "diff_5s": snapshot.get("diff_5s"),
                    "diff_7s": snapshot.get("diff_7s"),
                    "diff_10s": snapshot.get("diff_10s"),
                    "diff_15s": snapshot.get("diff_15s"),
                    "diff_30s": snapshot.get("diff_30s"),
                    "sum_2s": snapshot.get("sum_2s"),
                    "sum_3s": snapshot.get("sum_3s"),
                    "sum_15s": snapshot.get("sum_15s"),
                    "sum_30s": snapshot.get("sum_30s"),
                    "buys_last_5s": snapshot.get("buys_last_5s"),
                    "volume_signal": snapshot.get("volume_signal"),
                    "short_signal": snapshot.get("short_signal"),
                    "medium_signal": snapshot.get("medium_signal"),
                    "unique_buyers_ok": snapshot.get("unique_buyers_ok"),
                    "price_ok": snapshot.get("price_ok"),
                    "rising_ok": snapshot.get("rising_ok"),
                    "density_ok": snapshot.get("density_ok"),
                    "cooldown_ok": snapshot.get("cooldown_ok"),
                    "tick_index": i,
                }
                self.signals.append(signal_record)

                print(
                    f"[SIGNAL] ts={snapshot['ts']}  "
                    f"price={tick.get('price'):.8f}  "
                    f"short={snapshot.get('short_signal')}  "
                    f"medium={snapshot.get('medium_signal')}  "
                    f"dens={snapshot.get('buys_last_5s')}"
                )

        print(f"[ReplayEngine] Finished. Generated {len(self.signals)} buy signals")
        return self.signals

    def summary(self) -> Dict[str, Any]:
        if not self.signals:
            return {"signals": 0}

        return {
            "signals": len(self.signals),
            "first_signal_ts": self.signals[0]["ts"],
            "last_signal_ts": self.signals[-1]["ts"],
            "short_signals": sum(1 for s in self.signals if s.get("short_signal")),
            "medium_signals": sum(1 for s in self.signals if s.get("medium_signal")),
        }


# ----------------------------------------------------------------------
# Quick test harness
# ----------------------------------------------------------------------
if __name__ == "__main__":
    from token_fetcher import TokenFetcher, TickReconstructor
    import time

    MINT = "2V1VcRwbu9qpdfApnZ8iMwX8dTjZJK8eRy55jR5Upump"  # the one you just tested

    now = int(time.time())
    # Use a wider window if needed – adjust to the actual pump period
    time_from = now - 6 * 3600
    time_to = now

    print("Fetching OHLCV...")
    fetcher = TokenFetcher()
    candles = fetcher.fetch_ohlcv(MINT, time_from, time_to, interval="1m")

    print(f"Got {len(candles)} candles → reconstructing ticks...")
    reconstructor = TickReconstructor(MINT)
    ticks = reconstructor.candles_to_ticks(candles, ticks_per_candle=2)

    print(f"Replaying {len(ticks)} ticks through DiffMetricState...")
    engine = ReplayEngine(MINT)
    signals = engine.run(ticks)

    print("\n=== Replay Summary ===")
    print(engine.summary())

    if signals:
        print("\nFirst few signals:")
        for s in signals[:5]:
            print(f"  ts={s['ts']}  price={s['price']:.8f}  short={s['short_signal']}  medium={s['medium_signal']}")

    scorer = SignalScorer(
        look_forward_seconds=300,
        look_back_seconds=600,
        entry_sol=0.01,
        buy_slippage=0.02,
        sell_slippage=0.03,
    )

    for sig in signals:
        score = scorer.score_signal(sig, candles)
        print_score(score)
