#!/usr/bin/env python3
"""
historical/tick_vs_ohlcv.py

Compare the swap ticks Bot S captured in Redis (STREAM_TICKS) against Birdeye
OHLCV candles for the same mints and time window, and report coverage % plus
notable gaps.

Birdeye facts this tool relies on (verified against live API responses):
  * /defi/v3/ohlcv supports type = 1s, 15s, 30s, 1m ... (NOT 5s -> HTTP 400).
  * Each candle: unix_time, o/h/l/c (price in the requested currency),
    v (TOKEN volume), v_usd (USD volume), currency.
  * Max 5000 candles per response -> requests are chunked.
  * With currency=native, o/h/l/c are in SOL, so v * close ~= SOL volume.
  * /defi/v3/token/txs returns per-swap records with volume (SOL leg),
    volume_usd, source (pump_amm, pump_dot_fun, raydium, ...), tx_hash, owner.
    Used (optionally) for trade counts, dust (<0.05 SOL) share, non-pump DEX
    routing share and signature-level matching.

STREAM_TICKS entries (Bot S):
  {"type": "swap_tick", "mint", "price" (SOL per token), "token_amount" (signed),
   "sol_amount" (signed fee-payer SOL delta), "side", "wallet", "slot", "ts",
   "signature"}
  Bot S drops swaps with |sol_amount| < 0.05 (sol_too_small) and only listens to
  the pump.fun bonding-curve + pump AMM programs.

Secrets: BIRDEYE_API_KEY / Redis credentials are read from .env and never printed.

Example:
  python historical/tick_vs_ohlcv.py --from-redis --start 1798138000 --end 1798139200 \\
      --bot-s-log /root/run/win3.log --json-out /root/run/compare.json
"""

import argparse
import bisect
import json
import os
import re
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

import redis
import requests
from dotenv import load_dotenv

load_dotenv()
if not os.getenv("BIRDEYE_API_KEY"):
    load_dotenv("/opt/bots/.env")

BIRDEYE_API_KEY = os.getenv("BIRDEYE_API_KEY")
BIRDEYE_BASE = "https://public-api.birdeye.so"
SOL_MINT = "So11111111111111111111111111111111111111112"
PUMP_SOURCES = {"pump_amm", "pump_dot_fun", "pumpfun", "pump.fun", "pump"}

INTERVAL_SECONDS = {
    "1s": 1, "15s": 15, "30s": 30, "1m": 60, "3m": 180, "5m": 300,
    "15m": 900, "30m": 1800, "1h": 3600,
}
FALLBACK_ORDER = ["1s", "15s", "30s", "1m"]
MAX_CANDLES_PER_CALL = 5000

STREAM_TICKS = "STREAM_TICKS"
ACTIVE_TOKENS = "ACTIVE_TOKENS"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def parse_time(value):
    """Unix seconds (int/float string) or ISO-8601 (assumed UTC if no tz)."""
    s = str(value).strip()
    try:
        return int(float(s))
    except ValueError:
        pass
    iso = s.replace("Z", "+00:00")
    dt = datetime.fromisoformat(iso)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def fmt_ts(ts):
    if ts is None:
        return "-"
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%H:%M:%S")


def fmt_num(x, nd=3):
    if x is None:
        return "-"
    if isinstance(x, int):
        return f"{x:,}"
    return f"{x:,.{nd}f}"


def pct(num, den):
    if den is None or den == 0:
        return None
    return 100.0 * num / den


def fmt_pct(p):
    return "-" if p is None else f"{p:.1f}%"


def short(m):
    return m if len(m) <= 14 else f"{m[:8]}…{m[-4:]}"


def kind_of(m):
    return "pump" if m.endswith("pump") else "non-pump"


# ---------------------------------------------------------------------------
# Birdeye client
# ---------------------------------------------------------------------------

class Birdeye:
    def __init__(self, min_delay=0.25, verbose=False):
        if not BIRDEYE_API_KEY:
            raise SystemExit("BIRDEYE_API_KEY is not set (expected in .env)")
        self.headers = {"X-API-KEY": BIRDEYE_API_KEY, "x-chain": "solana", "accept": "application/json"}
        self.min_delay = min_delay
        self.verbose = verbose
        self.calls = 0
        self._last = 0.0

    def get(self, path, params, retries=5):
        for attempt in range(retries):
            wait = self.min_delay - (time.time() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.time()
            self.calls += 1
            try:
                resp = requests.get(BIRDEYE_BASE + path, headers=self.headers, params=params, timeout=25)
            except requests.RequestException as e:
                if attempt == retries - 1:
                    return None, f"request error: {type(e).__name__}"
                time.sleep(1.5 * (attempt + 1))
                continue
            if resp.status_code == 429 or resp.status_code >= 500:
                time.sleep(2.0 * (attempt + 1))
                continue
            try:
                body = resp.json()
            except ValueError:
                body = {"message": resp.text[:200]}
            if resp.status_code != 200:
                return resp.status_code, str(body.get("message") or body)[:200]
            return 200, body
        return 429, "rate limited / retries exhausted"

    def ohlcv(self, mint, start, end, interval, currency):
        """Return (candles, interval_used, notes). Candles sorted ascending, deduped."""
        notes = []
        candidates = [interval] + [i for i in FALLBACK_ORDER if i != interval]
        for iv in candidates:
            status, body = self._ohlcv_probe(mint, start, end, iv, currency)
            if status == 200:
                if iv != interval:
                    notes.append(f"requested interval {interval!r} not supported, using {iv}")
                candles, chunk_notes = self._ohlcv_all(mint, start, end, iv, currency, body)
                notes.extend(chunk_notes)
                return candles, iv, notes
            notes.append(f"interval {iv}: HTTP {status} {body if status != 200 else ''}".strip())
            if status not in (400, 403, 401, 404):
                break
        return [], None, notes

    def _ohlcv_probe(self, mint, start, end, iv, currency):
        step = INTERVAL_SECONDS.get(iv, 60)
        chunk_end = min(end, start + step * (MAX_CANDLES_PER_CALL - 1))
        return self.get("/defi/v3/ohlcv", {
            "address": mint, "type": iv, "time_from": start, "time_to": chunk_end, "currency": currency,
        })

    def _ohlcv_all(self, mint, start, end, iv, currency, first_body):
        step = INTERVAL_SECONDS.get(iv, 60)
        notes = []
        out = {}
        cursor = start
        body = first_body
        guard = 0
        while cursor <= end and guard < 200:
            guard += 1
            chunk_end = min(end, cursor + step * (MAX_CANDLES_PER_CALL - 1))
            if body is None:
                status, body = self.get("/defi/v3/ohlcv", {
                    "address": mint, "type": iv, "time_from": cursor, "time_to": chunk_end,
                    "currency": currency,
                })
                if status != 200:
                    notes.append(f"chunk {fmt_ts(cursor)}-{fmt_ts(chunk_end)} failed: HTTP {status} {body}")
                    break
            data = body.get("data") if isinstance(body, dict) else None
            items = (data.get("items") if isinstance(data, dict) else data) or []
            last_ts = None
            for it in items:
                try:
                    ts = int(it.get("unix_time") or it.get("unixTime"))
                except (TypeError, ValueError):
                    continue
                out[ts] = {
                    "ts": ts,
                    "o": float(it.get("o") or 0), "h": float(it.get("h") or 0),
                    "l": float(it.get("l") or 0), "c": float(it.get("c") or 0),
                    "v": float(it.get("v") or 0),
                    "v_usd": float(it.get("v_usd") or it.get("vUsd") or 0),
                }
                last_ts = ts if last_ts is None else max(last_ts, ts)
            body = None
            if len(items) >= MAX_CANDLES_PER_CALL and last_ts is not None and last_ts < chunk_end:
                cursor = last_ts + step  # hit the 5000 cap -> continue after last candle
            else:
                cursor = chunk_end + step
        candles = [out[k] for k in sorted(out)]
        return candles, notes

    def trades(self, mint, start, end, max_pages=150):
        """All Birdeye swap records for mint with start <= block time <= end."""
        out = {}
        notes = []
        before = end
        offset = 0
        pages = 0
        complete = False
        while pages < max_pages:
            pages += 1
            status, body = self.get("/defi/v3/token/txs", {
                "address": mint, "offset": offset, "limit": 100, "tx_type": "swap",
                "sort_by": "block_unix_time", "sort_type": "desc",
                "after_time": start, "before_time": before,
            })
            if status != 200:
                notes.append(f"trades fetch failed: HTTP {status} {body}")
                break
            data = body.get("data") or {}
            items = data.get("items") or []
            if not items:
                complete = True
                break
            oldest = None
            for x in items:
                t = x.get("block_unix_time")
                if t is None:
                    continue
                t = int(t)
                oldest = t if oldest is None else min(oldest, t)
                if t < start or t > end:
                    continue
                key = (x.get("tx_hash"), x.get("ins_index"), x.get("inner_ins_index"))
                frm, to = x.get("from") or {}, x.get("to") or {}
                tok = None
                sol_leg = None
                for leg in (frm, to):
                    if leg.get("address") == mint:
                        tok = leg.get("ui_amount")
                    if leg.get("address") == SOL_MINT:
                        sol_leg = leg.get("ui_amount")
                vol = x.get("volume")
                out[key] = {
                    "ts": t,
                    "sig": x.get("tx_hash"),
                    "owner": x.get("owner"),
                    "side": x.get("side") or x.get("tx_type"),
                    "source": x.get("source") or "?",
                    "sol": float(sol_leg) if sol_leg is not None else (float(vol) if vol is not None else 0.0),
                    "tokens": float(tok) if tok is not None else 0.0,
                    "usd": float(x.get("volume_usd") or 0.0),
                }
            has_next = data.get("has_next")
            if oldest is not None and oldest < start:
                complete = True
                break
            if not has_next:
                complete = True
                break
            offset += len(items)
            if offset + 100 > 10000:
                # offset cap: re-anchor the window on the oldest trade seen
                if oldest is None or oldest >= before:
                    notes.append("trades pagination stalled at offset cap")
                    break
                before = oldest
                offset = 0
        if not complete and pages >= max_pages:
            notes.append(f"trades fetch stopped at max_pages={max_pages}")
        return sorted(out.values(), key=lambda r: r["ts"]), complete, notes


# ---------------------------------------------------------------------------
# Redis
# ---------------------------------------------------------------------------

def connect_redis():
    return redis.Redis(
        host=os.getenv("YOUR_HOST"),
        port=int(os.getenv("YOUR_PORT", "6379")),
        username="default",
        password=os.getenv("YOUR_PASSWORD"),
        decode_responses=True,
    )


def load_stream_ticks(r, archive=None):
    ticks, lps, bad = [], [], 0
    if archive:
        # Full Bot S JSONL archive; Redis retains only the most recent ticks.
        with open(archive, "r") as f:
            raw_items = [line.rstrip("\n") for line in f if line.strip()]
    else:
        kind = r.type(STREAM_TICKS)
        if isinstance(kind, bytes):
            kind = kind.decode()
        if kind == "stream":
            raw_items = []
            for _, fields in r.xrange(STREAM_TICKS, min="-", max="+"):
                raw = fields.get("data", fields.get(b"data"))
                if raw is None:
                    raise RuntimeError(f"{STREAM_TICKS} contains an entry without a data field")
                raw_items.append(raw.decode() if isinstance(raw, bytes) else raw)
        elif kind in ("list", "none"):
            raw_items = r.lrange(STREAM_TICKS, 0, -1)  # legacy list compatibility
        else:
            raise RuntimeError(f"ERROR: {STREAM_TICKS} has unexpected Redis type '{kind}'")
    for raw in raw_items:
        try:
            t = json.loads(raw)
        except Exception:
            bad += 1
            continue
        if not isinstance(t, dict):
            bad += 1
            continue
        if t.get("type") == "lp_event":
            lps.append(t)
        else:
            ticks.append(t)
    return ticks, lps, bad


def discover_mints(r, ticks):
    mints = []
    for t in ticks:
        m = t.get("mint")
        if m and m not in mints:
            mints.append(m)
    for key in r.scan_iter("TOKEN_METADATA:*"):
        m = key.split("TOKEN_METADATA:", 1)[1]
        if m and m not in mints:
            mints.append(m)
    return mints


def read_metadata(r, mint):
    meta = r.hgetall(f"TOKEN_METADATA:{mint}") or {}
    def as_int(v):
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return None
    return {
        "added_at": as_int(meta.get("added_at")),
        "discarded_at": as_int(meta.get("discarded_at")),
        "ticks": as_int(meta.get("ticks")),
        "sol_volume": meta.get("sol_volume"),
        "active_now": bool(r.sismember(ACTIVE_TOKENS, mint)),
        "raw": meta,
    }


# ---------------------------------------------------------------------------
# Bot S log -> reconnect intervals
# ---------------------------------------------------------------------------

RE_DROP = re.compile(r"WebSocket (closed|error):\s*(.*?)\.?\s*Reconnecting in (\d+)s")
RE_CONFIRM = re.compile(r"Subscription confirmed")
RE_SENT = re.compile(r"Sent subscription")


def parse_bot_s_log(path, end_ts):
    """
    Return list of disconnect intervals. Uses '#RELOG#' marker lines written
    when pipe-pane logging was turned off (epoch seconds) to anchor the log's
    end time; without a marker the file mtime is used.
    """
    if not path or not os.path.exists(path):
        return [], ["bot-s log not found"]
    lines = open(path, errors="replace").read().splitlines()
    anchor = None
    for ln in lines:
        m = re.search(r"#RELOG#\s+(\d+)", ln)
        if m:
            anchor = int(m.group(1))
    notes = []
    if anchor is None:
        anchor = int(os.path.getmtime(path))
        notes.append("no #RELOG# marker; anchored log end on file mtime")
    stats_idx = [i for i, ln in enumerate(lines) if "STATS (last" in ln]
    first_confirm = next((i for i, ln in enumerate(lines) if RE_CONFIRM.search(ln)), None)

    def line_time(i):
        # STATS lines are printed every 30s; interpolate between them.
        if not stats_idx:
            return None
        k = bisect.bisect_right(stats_idx, i) - 1
        if k < 0:
            # before first STATS: first STATS ~30s after subscription confirmed
            base_i = first_confirm if first_confirm is not None else 0
            t_first = anchor - 30.0 * (len(stats_idx) - 1) - 30.0 * (stats_idx[-1] < len(lines) - 1)
            span = max(1, stats_idx[0] - base_i)
            return t_first - 30.0 + 30.0 * (i - base_i) / span
        if k >= len(stats_idx) - 1:
            nxt = len(lines)
            span = max(1, nxt - stats_idx[k])
            t_k = anchor - 30.0 * (len(stats_idx) - 1 - k) - 30.0 * (stats_idx[-1] < len(lines) - 1)
            return t_k + 30.0 * (i - stats_idx[k]) / span
        span = max(1, stats_idx[k + 1] - stats_idx[k])
        t_k = anchor - 30.0 * (len(stats_idx) - 1 - k) - 30.0 * (stats_idx[-1] < len(lines) - 1)
        return t_k + 30.0 * (i - stats_idx[k]) / span

    events = []
    open_drop = None
    confirmed_seen = 0
    for i, ln in enumerate(lines):
        if RE_CONFIRM.search(ln):
            confirmed_seen += 1
            if confirmed_seen > 1 and open_drop is None:
                # silent reconnect (no close/error line logged)
                t = line_time(i)
                events.append({"start": (t - 6) if t else None, "end": t, "reason": "silent reconnect", "delay": None})
            if open_drop is not None:
                open_drop["end"] = line_time(i)
                events.append(open_drop)
                open_drop = None
            continue
        m = RE_DROP.search(ln)
        if m:
            if open_drop is not None:
                events.append(open_drop)
            open_drop = {"start": line_time(i), "end": None, "reason": m.group(2).strip()[:60], "delay": int(m.group(3))}
    if open_drop is not None:
        open_drop["end"] = end_ts
        events.append(open_drop)
    for e in events:
        if e["start"] is not None and e["end"] is None:
            e["end"] = e["start"] + (e["delay"] or 5) + 2
    return events, notes


# ---------------------------------------------------------------------------
# Comparison
# ---------------------------------------------------------------------------

def sol_price_lookup(sol_candles):
    ts_list = [c["ts"] for c in sol_candles]
    closes = [c["c"] for c in sol_candles]

    def price_at(ts):
        if not ts_list:
            return None
        i = bisect.bisect_right(ts_list, ts) - 1
        if i < 0:
            i = 0
        return closes[i]
    return price_at


def in_windows(ts, windows):
    return any(a <= ts <= b for a, b in windows)


def candle_in_windows(c_ts, step, windows):
    c_end = c_ts + step
    return any(c_ts < b and c_end > a for a, b in windows)


def sum_candles(candles, step, windows=None):
    tok = usd = sol = 0.0
    n = 0
    for c in candles:
        if windows is not None and not candle_in_windows(c["ts"], step, windows):
            continue
        n += 1
        tok += c["v"]
        usd += c["v_usd"]
        sol += c["v"] * c["c"]  # native currency: close in SOL/token
    return {"candles": n, "tokens": tok, "usd": usd, "sol": sol}


def sum_ticks(ticks, windows=None, price_at=None):
    n = 0
    sol = tok = usd = 0.0
    buys = sells = 0
    for t in ticks:
        ts = t.get("_ts")
        if windows is not None and not in_windows(ts, windows):
            continue
        n += 1
        s = abs(float(t.get("sol_amount") or 0))
        sol += s
        tok += abs(float(t.get("token_amount") or 0))
        if price_at:
            p = price_at(ts)
            if p:
                usd += s * p
        if t.get("side") == "buy":
            buys += 1
        elif t.get("side") == "sell":
            sells += 1
    return {"ticks": n, "sol": sol, "tokens": tok, "usd": usd, "buys": buys, "sells": sells}


def find_gaps(candles, step, ticks, windows, min_gap, min_gap_sol, reconnects):
    """Contiguous runs inside windows where candles carry volume but no tick was captured."""
    tick_ts = sorted(t["_ts"] for t in ticks)
    gaps = []
    run = None

    def close_run():
        nonlocal run
        if run is None:
            return
        dur = run["end"] - run["start"]
        if dur >= min_gap and run["sol"] >= min_gap_sol:
            gaps.append(run)
        run = None

    for c in candles:
        if not candle_in_windows(c["ts"], step, windows):
            close_run()
            continue
        c_start, c_end = c["ts"], c["ts"] + step
        lo = bisect.bisect_left(tick_ts, c_start)
        hi = bisect.bisect_left(tick_ts, c_end)
        has_tick = hi > lo
        vol_sol = c["v"] * c["c"]
        if c["v"] > 0 and not has_tick:
            if run is None or c_start - run["end"] > step:
                close_run()
                run = {"start": c_start, "end": c_end, "sol": 0.0, "usd": 0.0, "candles": 0}
            run["end"] = c_end
            run["sol"] += vol_sol
            run["usd"] += c["v_usd"]
            run["candles"] += 1
        elif has_tick:
            close_run()
        # empty candle (no volume, no tick) neither extends nor breaks a run
    close_run()
    for g in gaps:
        g["reconnect_overlap"] = []
        for rc in reconnects:
            if rc.get("start") is None:
                continue
            if rc["start"] - 5 <= g["end"] and (rc["end"] or rc["start"]) + 5 >= g["start"]:
                g["reconnect_overlap"].append(rc)
    return gaps


def analyse_mint(mint, args, be, r, all_ticks, start, end, price_at, reconnects):
    res = {"mint": mint, "kind": kind_of(mint), "notes": []}
    meta = read_metadata(r, mint)
    res["meta"] = {k: v for k, v in meta.items() if k != "raw"}

    # active window
    windows = []
    if args.active_windows:
        for part in args.active_windows:
            mm, _, rng = part.partition(":")
            if mm == mint and "-" in rng:
                a, b = rng.split("-", 1)
                windows.append((parse_time(a), parse_time(b)))
    if not windows and meta["added_at"]:
        a = meta["added_at"]
        b = meta["discarded_at"] or end
        windows.append((max(a, start), min(b, end)))
    ticks_m = []
    for t in all_ticks:
        if t.get("mint") != mint:
            continue
        try:
            ts = int(float(t.get("ts")))
        except (TypeError, ValueError):
            continue
        if start <= ts <= end:
            tt = dict(t)
            tt["_ts"] = ts
            ticks_m.append(tt)
    if not windows and ticks_m:
        windows.append((min(t["_ts"] for t in ticks_m), max(t["_ts"] for t in ticks_m)))
        res["notes"].append("active window inferred from first/last captured tick (no TOKEN_METADATA added_at)")
    windows = [(a, b) for a, b in windows if b > a]
    res["active_windows"] = windows

    # OHLCV (native currency -> close price in SOL)
    candles, iv, notes = be.ohlcv(mint, start, end, args.interval, "native")
    res["notes"].extend(notes)
    res["interval"] = iv
    step = INTERVAL_SECONDS.get(iv or "1m", 60)
    candles = [c for c in candles if c["ts"] + step > start and c["ts"] <= end]
    res["ohlcv_full"] = sum_candles(candles, step)
    res["ohlcv_active"] = sum_candles(candles, step, windows) if windows else None

    res["ticks_full"] = sum_ticks(ticks_m, None, price_at)
    res["ticks_active"] = sum_ticks(ticks_m, windows, price_at) if windows else None
    res["captured_sigs"] = {t.get("signature") for t in ticks_m if t.get("signature")}

    res["gaps"] = find_gaps(candles, step, ticks_m, windows, args.min_gap, args.min_gap_sol, reconnects) if windows else []

    # Birdeye trades (optional)
    if args.trades:
        tr, complete, tnotes = be.trades(mint, start, end, args.max_trade_pages)
        res["notes"].extend(tnotes)
        res["trades_complete"] = complete
        dust = args.dust_sol

        def agg(rows):
            out = {
                "count": len(rows),
                "sol": sum(x["sol"] for x in rows),
                "tokens": sum(x["tokens"] for x in rows),
                "usd": sum(x["usd"] for x in rows),
            }
            big = [x for x in rows if x["sol"] >= dust]
            out["count_ge_dust"] = len(big)
            out["sol_ge_dust"] = sum(x["sol"] for x in big)
            out["tokens_ge_dust"] = sum(x["tokens"] for x in big)
            out["count_dust"] = len(rows) - len(big)
            out["sol_dust"] = out["sol"] - out["sol_ge_dust"]
            pump = [x for x in rows if str(x["source"]).lower() in PUMP_SOURCES]
            out["count_pump"] = len(pump)
            out["sol_pump"] = sum(x["sol"] for x in pump)
            out["sources"] = dict(Counter(x["source"] for x in rows).most_common())
            out["sol_by_source"] = {k: round(sum(x["sol"] for x in rows if x["source"] == k), 4)
                                    for k in out["sources"]}
            return out

        res["trades_full"] = agg(tr)
        tr_act = [x for x in tr if in_windows(x["ts"], windows)] if windows else []
        res["trades_active"] = agg(tr_act) if windows else None

        # signature-level matching inside the active window
        cap = res["captured_sigs"]
        by_sig = defaultdict(list)
        for x in tr:
            by_sig[x["sig"]].append(x)
        matched = [s for s in cap if s in by_sig]
        res["sig_match"] = {"captured": len(cap), "matched_in_birdeye": len(matched)}
        missed = []
        for x in tr_act:
            if x["sig"] in cap:
                continue
            missed.append(x)
        res["missed_active"] = {
            "count": len(missed),
            "count_ge_dust": sum(1 for x in missed if x["sol"] >= dust),
            "sol_ge_dust": sum(x["sol"] for x in missed if x["sol"] >= dust),
            "by_source_ge_dust": dict(Counter(x["source"] for x in missed if x["sol"] >= dust).most_common()),
            "dust_count": sum(1 for x in missed if x["sol"] < dust),
        }
        # classify missed >= dust trades in active window
        cls = Counter()
        cls_sol = defaultdict(float)
        for x in missed:
            if x["sol"] < dust:
                continue
            if str(x["source"]).lower() not in PUMP_SOURCES:
                k = f"non-pump venue ({x['source']})"
            elif any(rc.get("start") is not None and rc["start"] - 3 <= x["ts"] <= (rc["end"] or rc["start"]) + 3
                     for rc in reconnects):
                k = "during WS reconnect"
            else:
                k = "pump venue, not captured"
            cls[k] += 1
            cls_sol[k] += x["sol"]
        res["missed_classes"] = {k: {"count": v, "sol": round(cls_sol[k], 4)} for k, v in cls.items()}
        res["_missed_rows"] = sorted([x for x in missed if x["sol"] >= dust], key=lambda x: -x["sol"])[: args.show_missed]
        # gaps: explain with trades
        for g in res["gaps"]:
            gt = [x for x in tr if g["start"] <= x["ts"] < g["end"]]
            g["trades"] = len(gt)
            g["trades_ge_dust"] = sum(1 for x in gt if x["sol"] >= dust)
            g["trade_sources"] = dict(Counter(x["source"] for x in gt).most_common())
            g["trade_sol"] = round(sum(x["sol"] for x in gt), 4)
    return res


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def print_report(results, start, end, reconnects, global_notes, be_calls):
    print("=" * 110)
    print(f"Tick vs OHLCV comparison   window {fmt_ts(start)} – {fmt_ts(end)} UTC "
          f"({start} – {end}, {end - start}s)")
    print("Units: OHLCV v = token volume, v_usd = USD volume, v*close (currency=native) = SOL volume; "
          "ticks: |sol_amount| SOL, |token_amount| tokens")
    for n in global_notes:
        print("note:", n)
    if reconnects:
        print(f"Bot S WS disconnect/reconnect intervals ({len(reconnects)}):")
        for rc in reconnects:
            print(f"   {fmt_ts(rc['start'])} → {fmt_ts(rc['end'])}  {rc['reason']}")
    print("=" * 110)

    hdr = (f"{'mint':<15} {'kind':<8} {'iv':<3} {'cand':>5} | {'OHLCV SOL':>10} {'OHLCV tok':>16} | "
           f"{'ticks':>5} {'tick SOL':>9} {'tick tok':>16} | {'covSOL':>7} {'covTok':>7} || "
           f"{'actSOL':>9} {'aTick':>5} {'aSOL':>8} {'actCovSOL':>9} {'actCovTok':>9}")
    print(hdr)
    print("-" * len(hdr))
    for x in results:
        of, tf = x["ohlcv_full"], x["ticks_full"]
        oa, ta = x.get("ohlcv_active"), x.get("ticks_active")
        row = (f"{short(x['mint']):<15} {x['kind']:<8} {str(x['interval'] or '-'):<3} {of['candles']:>5} | "
               f"{fmt_num(of['sol']):>10} {fmt_num(of['tokens'], 0):>16} | "
               f"{tf['ticks']:>5} {fmt_num(tf['sol']):>9} {fmt_num(tf['tokens'], 0):>16} | "
               f"{fmt_pct(pct(tf['sol'], of['sol'])):>7} {fmt_pct(pct(tf['tokens'], of['tokens'])):>7} || ")
        if oa and ta:
            row += (f"{fmt_num(oa['sol']):>9} {ta['ticks']:>5} {fmt_num(ta['sol']):>8} "
                    f"{fmt_pct(pct(ta['sol'], oa['sol'])):>9} {fmt_pct(pct(ta['tokens'], oa['tokens'])):>9}")
        else:
            row += f"{'(no active window)':>9}"
        print(row)
    print("-" * len(hdr))
    print("covSOL/covTok = captured / OHLCV over the FULL window; actCov* = same restricted to the mint's ACTIVE window")

    for x in results:
        print()
        print(f"### {x['mint']} ({x['kind']})")
        m = x["meta"]
        aw = ", ".join(f"{fmt_ts(a)}–{fmt_ts(b)} ({b - a}s)" for a, b in x["active_windows"]) or "none"
        print(f"  metadata: added_at={fmt_ts(m['added_at'])} discarded_at={fmt_ts(m['discarded_at'])} "
              f"active_now={m['active_now']} meta_ticks={m['ticks']} meta_sol_volume={m['sol_volume']}")
        print(f"  active window(s): {aw}")
        of, tf = x["ohlcv_full"], x["ticks_full"]
        print(f"  FULL   OHLCV[{x['interval']}]: candles={of['candles']} vol={fmt_num(of['sol'])} SOL / "
              f"{fmt_num(of['usd'], 2)} USD / {fmt_num(of['tokens'], 2)} tokens")
        print(f"  FULL   ticks: n={tf['ticks']} (buys={tf['buys']} sells={tf['sells']}) vol={fmt_num(tf['sol'])} SOL / "
              f"{fmt_num(tf['usd'], 2)} USD / {fmt_num(tf['tokens'], 2)} tokens")
        print(f"  FULL   coverage: SOL {fmt_pct(pct(tf['sol'], of['sol']))}, tokens {fmt_pct(pct(tf['tokens'], of['tokens']))}, "
              f"USD {fmt_pct(pct(tf['usd'], of['usd']))}")
        if x.get("ohlcv_active") and x.get("ticks_active"):
            oa, ta = x["ohlcv_active"], x["ticks_active"]
            print(f"  ACTIVE OHLCV: candles={oa['candles']} vol={fmt_num(oa['sol'])} SOL / {fmt_num(oa['usd'], 2)} USD / "
                  f"{fmt_num(oa['tokens'], 2)} tokens")
            print(f"  ACTIVE ticks: n={ta['ticks']} vol={fmt_num(ta['sol'])} SOL / {fmt_num(ta['usd'], 2)} USD / "
                  f"{fmt_num(ta['tokens'], 2)} tokens")
            print(f"  ACTIVE coverage: SOL {fmt_pct(pct(ta['sol'], oa['sol']))}, tokens {fmt_pct(pct(ta['tokens'], oa['tokens']))}, "
                  f"USD {fmt_pct(pct(ta['usd'], oa['usd']))}")
        if "trades_full" in x:
            tfu = x["trades_full"]
            print(f"  Birdeye trades FULL: n={tfu['count']} vol={fmt_num(tfu['sol'])} SOL; "
                  f">=dust n={tfu['count_ge_dust']} ({fmt_num(tfu['sol_ge_dust'])} SOL); "
                  f"dust n={tfu['count_dust']} ({fmt_num(tfu['sol_dust'])} SOL); sources={tfu['sources']}")
            if x.get("trades_active"):
                ta_ = x["trades_active"]
                tax = x["ticks_active"]
                print(f"  Birdeye trades ACTIVE: n={ta_['count']} vol={fmt_num(ta_['sol'])} SOL / {fmt_num(ta_['tokens'], 2)} tokens; "
                      f">=dust n={ta_['count_ge_dust']} ({fmt_num(ta_['sol_ge_dust'])} SOL / {fmt_num(ta_['tokens_ge_dust'], 2)} tokens); "
                      f"dust n={ta_['count_dust']} ({fmt_num(ta_['sol_dust'])} SOL)")
                print(f"  ACTIVE sources: {ta_['sol_by_source']} (SOL by source)")
                print(f"  ACTIVE coverage vs trades>=dust: ticks {fmt_pct(pct(tax['ticks'], ta_['count_ge_dust']))}, "
                      f"SOL {fmt_pct(pct(tax['sol'], ta_['sol_ge_dust']))}, tokens {fmt_pct(pct(tax['tokens'], ta_['tokens_ge_dust']))}")
                print(f"  ACTIVE coverage vs OHLCV using trades: OHLCV SOL {fmt_num(x['ohlcv_active']['sol'])} vs "
                      f"Birdeye trades SOL {fmt_num(ta_['sol'])}")
                sm = x["sig_match"]
                print(f"  signature match: {sm['matched_in_birdeye']}/{sm['captured']} captured signatures found in Birdeye trades")
                ma = x["missed_active"]
                print(f"  Birdeye trades in ACTIVE window NOT captured: {ma['count']} "
                      f"(dust<{x.get('dust', 0.05)} SOL: {ma['dust_count']}; >=dust: {ma['count_ge_dust']} = "
                      f"{fmt_num(ma['sol_ge_dust'])} SOL) by source>=dust={ma['by_source_ge_dust']}")
                if x.get("missed_classes"):
                    print(f"  missed >=dust classification: {x['missed_classes']}")
                for row in x.get("_missed_rows", []):
                    print(f"     missed {fmt_ts(row['ts'])} {row['side']:<4} {row['sol']:.4f} SOL src={row['source']} "
                          f"sig={row['sig'][:20]}…")
        if x["gaps"]:
            print(f"  notable gaps in active window ({len(x['gaps'])}):")
            for g in x["gaps"]:
                extra = ""
                if "trades" in g:
                    extra = f" birdeye_trades={g['trades']} (>=dust {g['trades_ge_dust']}, {g['trade_sol']} SOL) sources={g['trade_sources']}"
                rc = ""
                if g["reconnect_overlap"]:
                    rc = " WS-reconnect overlap: " + "; ".join(
                        f"{fmt_ts(r_['start'])}→{fmt_ts(r_['end'])}" for r_ in g["reconnect_overlap"])
                print(f"     {fmt_ts(g['start'])}–{fmt_ts(g['end'])} ({g['end'] - g['start']}s) "
                      f"OHLCV {fmt_num(g['sol'])} SOL / {fmt_num(g['usd'], 2)} USD, 0 ticks{extra}{rc}")
        else:
            print("  notable gaps in active window: none")
        for n in x["notes"]:
            print("  note:", n)
    print()
    print(f"Birdeye API calls: {be_calls}")


def to_jsonable(obj):
    if isinstance(obj, set):
        return sorted(obj)
    if isinstance(obj, dict):
        return {k: to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(v) for v in obj]
    return obj


def main():
    ap = argparse.ArgumentParser(
        description="Compare STREAM_TICKS (Redis) against Birdeye OHLCV for given mints and a time window.")
    ap.add_argument("--mints", nargs="*", default=[], help="mint addresses (comma-separated and/or repeated)")
    ap.add_argument("--from-redis", action="store_true",
                    help="auto-discover mints from STREAM_TICKS and TOKEN_METADATA:*")
    ap.add_argument("--top", type=int, default=0, help="with --from-redis: keep only the N mints with most ticks")
    ap.add_argument("--start", required=True, help="window start (unix seconds or ISO-8601 UTC)")
    ap.add_argument("--end", required=True, help="window end (unix seconds or ISO-8601 UTC)")
    ap.add_argument("--interval", default="1s", help="Birdeye candle interval (default 1s; 5s is not supported by Birdeye v3)")
    ap.add_argument("--active-windows", nargs="*", default=None,
                    help="override active windows: MINT:START-END ... (default: TOKEN_METADATA added_at/discarded_at)")
    ap.add_argument("--no-trades", dest="trades", action="store_false",
                    help="skip Birdeye per-swap trades (trade counts, dust share, sources, signature matching)")
    ap.add_argument("--max-trade-pages", type=int, default=150, help="max Birdeye trade pages (100 trades each) per mint")
    ap.add_argument("--dust-sol", type=float, default=0.05, help="Bot S minimum SOL threshold (default 0.05)")
    ap.add_argument("--min-gap", type=int, default=20, help="minimum gap length in seconds (default 20)")
    ap.add_argument("--min-gap-sol", type=float, default=0.5, help="minimum OHLCV SOL volume inside a gap (default 0.5)")
    ap.add_argument("--show-missed", type=int, default=8, help="max missed Birdeye trades to list per mint")
    ap.add_argument("--bot-s-log", default=None, help="Bot S log (pipe-pane) to locate WS reconnect intervals")
    ap.add_argument("--json-out", default=None, help="write full results as JSON to this path")
    ap.add_argument("--tick-archive", default=None,
                    help="read full tick history from a Bot S JSONL archive instead of retained Redis ticks")
    args = ap.parse_args()

    start, end = parse_time(args.start), parse_time(args.end)
    if end <= start:
        raise SystemExit("--end must be after --start")

    r = connect_redis()
    all_ticks, lps, bad = load_stream_ticks(r, archive=args.tick_archive)
    global_notes = [f"STREAM_TICKS: {len(all_ticks)} swap ticks, {len(lps)} lp_events, {bad} unparsable"]

    mints = []
    for part in args.mints:
        for m in str(part).split(","):
            m = m.strip()
            if m and m not in mints:
                mints.append(m)
    if args.from_redis:
        counts = Counter(t.get("mint") for t in all_ticks if start <= int(float(t.get("ts") or 0)) <= end)
        discovered = discover_mints(r, all_ticks)
        discovered.sort(key=lambda m: -counts.get(m, 0))
        if args.top:
            discovered = discovered[: args.top]
        for m in discovered:
            if m not in mints:
                mints.append(m)
    if not mints:
        raise SystemExit("no mints given (use --mints or --from-redis)")

    reconnects, lnotes = parse_bot_s_log(args.bot_s_log, end) if args.bot_s_log else ([], [])
    global_notes.extend(lnotes)

    be = Birdeye()
    sol_candles, sol_iv, snotes = be.ohlcv(SOL_MINT, start - 60, end + 60, "1s", "usd")
    price_at = sol_price_lookup(sol_candles)
    if sol_candles:
        ps = [c["c"] for c in sol_candles]
        global_notes.append(f"SOL/USD over window ({sol_iv}): min {min(ps):.3f} max {max(ps):.3f} "
                            f"avg {sum(ps) / len(ps):.3f}")

    results = []
    for m in mints:
        x = analyse_mint(m, args, be, r, all_ticks, start, end, price_at, reconnects)
        x["dust"] = args.dust_sol
        results.append(x)

    print_report(results, start, end, reconnects, global_notes, be.calls)

    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump(to_jsonable({"start": start, "end": end, "reconnects": reconnects,
                                   "notes": global_notes, "results": results}), f, indent=2)
        print(f"JSON written to {args.json_out}")


if __name__ == "__main__":
    main()
