# historical/token_fetcher.py
"""
TokenFetcher + TickReconstructor
Fetches historical OHLCV from Birdeye and turns it into synthetic swap_tick events
that can be fed into DiffMetricState / WalletVelocityState.
"""

import os
import time
import requests
from typing import List, Dict, Optional, Any
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

BIRDEYE_API_KEY = os.getenv("BIRDEYE_API_KEY")
BIRDEYE_BASE = "https://public-api.birdeye.so"


class TokenFetcher:
    """
    Fetches historical OHLCV candles for a given mint from Birdeye.
    Prefers the V3 endpoint (supports 1s / 15s / 30s) and falls back to legacy.
    """

    def __init__(self, api_key: str = None):
        self.api_key = api_key or BIRDEYE_API_KEY
        if not self.api_key:
            raise ValueError("BIRDEYE_API_KEY is required")

        self.headers = {
            "X-API-KEY": self.api_key,
            "x-chain": "solana",
            "accept": "application/json",
        }

    def fetch_ohlcv(
        self,
        mint: str,
        time_from: int,
        time_to: int,
        interval: str = "1m",
        currency: str = "usd",
    ) -> List[Dict[str, Any]]:
        """
        Returns a list of candles sorted by time ascending:
        [
            {
                "ts": 1712345678,          # unix seconds
                "open": 0.0000123,
                "high": 0.0000145,
                "low":  0.0000118,
                "close": 0.0000139,
                "volume": 12345.67,        # token volume (or USD depending on endpoint)
                "volume_usd": 89.12,
            },
            ...
        ]
        """
        # Try V3 first (better intervals)
        candles = self._fetch_v3(mint, time_from, time_to, interval, currency)
        if candles:
            return candles

        # Fallback to legacy
        print(f"[TokenFetcher] V3 failed/empty for {mint[:8]}... falling back to legacy")
        return self._fetch_legacy(mint, time_from, time_to, interval, currency)

    def _fetch_v3(
        self,
        mint: str,
        time_from: int,
        time_to: int,
        interval: str,
        currency: str,
    ) -> List[Dict[str, Any]]:
        url = f"{BIRDEYE_BASE}/defi/v3/ohlcv"
        params = {
            "address": mint,
            "type": interval,
            "time_from": time_from,
            "time_to": time_to,
            "currency": currency,
        }

        try:
            resp = requests.get(url, headers=self.headers, params=params, timeout=20)
            if resp.status_code != 200:
                print(f"[TokenFetcher] V3 HTTP {resp.status_code}: {resp.text[:200]}")
                return []

            data = resp.json()
            items = data.get("data", {}).get("items") or data.get("data") or []
            return self._normalize_candles(items)
        except Exception as e:
            print(f"[TokenFetcher] V3 exception: {e}")
            return []

    def _fetch_legacy(
        self,
        mint: str,
        time_from: int,
        time_to: int,
        interval: str,
        currency: str,
    ) -> List[Dict[str, Any]]:
        url = f"{BIRDEYE_BASE}/defi/ohlcv"
        params = {
            "address": mint,
            "type": interval,
            "time_from": time_from,
            "time_to": time_to,
            "currency": currency,
        }

        try:
            resp = requests.get(url, headers=self.headers, params=params, timeout=20)
            if resp.status_code != 200:
                print(f"[TokenFetcher] Legacy HTTP {resp.status_code}: {resp.text[:200]}")
                return []

            data = resp.json()
            items = data.get("data", {}).get("items") or data.get("data") or []
            return self._normalize_candles(items)
        except Exception as e:
            print(f"[TokenFetcher] Legacy exception: {e}")
            return []

    def _normalize_candles(self, items: List[Dict]) -> List[Dict[str, Any]]:
        candles = []
        for item in items:
            try:
                ts = int(item.get("unixTime") or item.get("t") or item.get("timestamp") or 0)
                if ts == 0:
                    continue

                candle = {
                    "ts": ts,
                    "open": float(item.get("o") or item.get("open") or 0),
                    "high": float(item.get("h") or item.get("high") or 0),
                    "low": float(item.get("l") or item.get("low") or 0),
                    "close": float(item.get("c") or item.get("close") or 0),
                    "volume": float(item.get("v") or item.get("volume") or 0),
                    "volume_usd": float(
                        item.get("v_usd") or item.get("vUsd") or item.get("volume_usd") or 0
                    ),
                }
                candles.append(candle)
            except Exception:
                continue

        # Ensure chronological order
        candles.sort(key=lambda x: x["ts"])
        return candles


class TickReconstructor:
    """
    Turns OHLCV candles into a stream of synthetic swap_tick events
    that match the format expected by DiffMetricState / WalletVelocityState.
    """

    def __init__(self, mint: str):
        self.mint = mint

    def candles_to_ticks(
        self,
        candles: List[Dict[str, Any]],
        ticks_per_candle: int = 3,
        min_sol_per_tick: float = 0.05,
    ) -> List[Dict[str, Any]]:
        """
        Convert each candle into a small number of synthetic buy/sell ticks.

        Simple but effective model for window testing:
        - If close > open  → mostly buy volume
        - If close < open  → mostly sell volume
        - Spread the volume across a few ticks inside the candle window
        """
        ticks = []

        for i, candle in enumerate(candles):
            ts_start = candle["ts"]
            # Assume next candle starts at this + interval (we don't always know the exact interval)
            # For simplicity we place ticks near the end of the candle
            open_p = candle["open"]
            close_p = candle["close"]
            high_p = candle["high"]
            low_p = candle["low"]
            vol = candle["volume"]
            vol_usd = candle.get("volume_usd", 0)

            if open_p <= 0 or close_p <= 0:
                continue

            # Decide dominant side
            if close_p >= open_p:
                buy_ratio = 0.70
            else:
                buy_ratio = 0.30

            # Estimate SOL volume (very rough – better if we have volume_usd)
            # We treat volume as token volume and convert via average price
            avg_price = (open_p + close_p) / 2
            if avg_price <= 0:
                continue

            # Prefer volume_usd if available
            if vol_usd > 0:
                sol_volume_est = vol_usd / 150  # rough SOL price assumption; can be improved
            else:
                # Fallback: assume volume is in tokens
                sol_volume_est = (vol * avg_price) / 150

            sol_volume_est = max(sol_volume_est, min_sol_per_tick)

            buy_sol = sol_volume_est * buy_ratio
            sell_sol = sol_volume_est * (1 - buy_ratio)

            # Create a few ticks inside the candle
            for j in range(ticks_per_candle):
                # Spread timestamps a little
                tick_ts = ts_start + j  # simple 1-second spacing

                # Buy tick
                if buy_sol > 0.01:
                    ticks.append({
                        "type": "swap_tick",
                        "mint": self.mint,
                        "ts": tick_ts,
                        "side": "buy",
                        "sol_amount": round(buy_sol / ticks_per_candle, 6),
                        "price": close_p if j == ticks_per_candle - 1 else (open_p + close_p) / 2,
                        "wallet": f"synthetic_buy_{i}_{j}",
                        "source": "ohlcv_reconstructed",
                    })

                # Sell tick
                if sell_sol > 0.01:
                    ticks.append({
                        "type": "swap_tick",
                        "mint": self.mint,
                        "ts": tick_ts + 1,
                        "side": "sell",
                        "sol_amount": round(sell_sol / ticks_per_candle, 6),
                        "price": close_p if j == ticks_per_candle - 1 else (open_p + close_p) / 2,
                        "wallet": f"synthetic_sell_{i}_{j}",
                        "source": "ohlcv_reconstructed",
                    })

        # Final sort just in case
        ticks.sort(key=lambda x: x["ts"])
        return ticks


# ----------------------------------------------------------------------
# Quick usage example
# ----------------------------------------------------------------------
if __name__ == "__main__":
    # Example: last 2 hours of a token (replace with a real mint)
    MINT = "4p8HC2BvjEzdo1BpBL35Vn1CA9jpuf9nQq1BVFc2pump"  # replace
    now = int(time.time())
    two_hours_ago = now - 2 * 3600

    fetcher = TokenFetcher()
    candles = fetcher.fetch_ohlcv(
        mint=MINT,
        time_from=two_hours_ago,
        time_to=now,
        interval="1m",          # try "1s", "15s", "30s", "1m", "5m"...
    )

    print(f"Fetched {len(candles)} candles")

    reconstructor = TickReconstructor(MINT)
    ticks = reconstructor.candles_to_ticks(candles, ticks_per_candle=2)

    print(f"Generated {len(ticks)} synthetic ticks")
    if ticks:
        print("First tick:", ticks[0])
        print("Last tick :", ticks[-1])
