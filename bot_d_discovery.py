import time
import json
import redis
import requests
import os
from dotenv import load_dotenv
from datetime import datetime, timezone

load_dotenv()

# ---------------------------------------
# Config
# ---------------------------------------
BIRDEYE_API_KEY = os.getenv("BIRDEYE_API_KEY")
YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = os.getenv("YOUR_PORT")
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

ACTIVE_TOKENS = "ACTIVE_TOKENS"
STREAM_DISCOVERY = "STREAM_DISCOVERY"
STREAM_TICKS = "STREAM_TICKS"          # Redis LIST (Bot S rpush; Bot X / Bot W read by index)
DISCARDED_MINTS = "DISCARDED_MINTS"    # Redis SET of mints removed from ACTIVE_TOKENS

MAX_AGE_SECONDS = 15 * 60  # 15 minutes
MAX_ACTIVE_TOKENS = 12     # temporary cap – reduce if latency is still high

# Early-discard (quiet mint) settings
EARLY_DISCARD_AFTER_SECONDS = 5 * 60   # mint must have been in ACTIVE_TOKENS for ~5 minutes
EARLY_DISCARD_MIN_TICKS = 4            # fewer than this many ticks -> quiet
EARLY_DISCARD_MIN_SOL_VOLUME = 1.5     # less than this total SOL volume -> quiet
EARLY_DISCARD_CHECK_INTERVAL = 30      # run early-discard check every 30 seconds
TOKEN_METADATA_TTL_SEC = 3600          # TOKEN_METADATA:{mint} expires 1h after last write
DISCARDED_MINTS_TTL_SEC = 3600         # refreshed whenever a mint is discarded
STREAM_DISCOVERY_MAX = 2000            # cap discovery event list (write-only log)

r = redis.Redis(
    host=YOUR_HOST,
    port=int(YOUR_PORT),
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True
)

# ---------------------------------------
# Per-mint tracking (in-memory; mirrored to TOKEN_METADATA:{mint})
# ---------------------------------------
mint_stats = {}        # mint -> {"added_at": int, "ticks": int, "sol_volume": float}
discarded_mints = set()  # in-memory mirror of DISCARDED_MINTS
tick_cursor = 0        # next STREAM_TICKS list index to read (non-destructive)


def ingest_new_ticks():
    """
    Read new STREAM_TICKS entries non-destructively with LRANGE from a tracked
    list index. Bot X and Bot W read the same list by their own indices, so this
    never removes or alters anything they consume.
    """
    global tick_cursor
    try:
        length = r.llen(STREAM_TICKS)
        if length < tick_cursor:
            # list was reset (e.g. Redis flush) -> restart cursor
            tick_cursor = 0
        if length <= tick_cursor:
            return

        items = r.lrange(STREAM_TICKS, tick_cursor, length - 1)
        tick_cursor += len(items)

        for raw in items:
            try:
                tick = json.loads(raw)
            except Exception:
                continue
            if not isinstance(tick, dict) or tick.get("type") != "swap_tick":
                continue
            mint = tick.get("mint")
            if not mint:
                continue

            st = mint_stats.get(mint)
            if st is None:
                st = {"added_at": None, "ticks": 0, "sol_volume": 0.0}
                mint_stats[mint] = st

            try:
                sol = abs(float(tick.get("sol_amount") or 0))
            except (TypeError, ValueError):
                sol = 0.0

            st["ticks"] += 1
            st["sol_volume"] += sol

            key = f"TOKEN_METADATA:{mint}"
            if r.exists(key):
                r.hset(key, mapping={
                    "ticks": st["ticks"],
                    "sol_volume": round(st["sol_volume"], 9),
                })
                r.expire(key, TOKEN_METADATA_TTL_SEC)
    except Exception as e:
        print(f"[Bot D] tick tracking error: {e}")


def get_mint_stats(mint, meta, now):
    st = mint_stats.get(mint)
    if st is None:
        st = {"added_at": None, "ticks": 0, "sol_volume": 0.0}
        try:
            st["ticks"] = int(meta.get("ticks", 0) or 0)
            st["sol_volume"] = float(meta.get("sol_volume", 0) or 0)
        except (TypeError, ValueError):
            pass
        mint_stats[mint] = st

    if not st.get("added_at"):
        try:
            st["added_at"] = int(meta.get("added_at") or 0) or now
        except (TypeError, ValueError):
            st["added_at"] = now
    return st


def mark_discarded(mint):
    discarded_mints.add(mint)
    r.sadd(DISCARDED_MINTS, mint)
    r.expire(DISCARDED_MINTS, DISCARDED_MINTS_TTL_SEC)
    key = f"TOKEN_METADATA:{mint}"
    r.hset(key, "discarded_at", int(time.time()))
    r.expire(key, TOKEN_METADATA_TTL_SEC)

# ---------------------------------------
# Birdeye fetch
# ---------------------------------------

def fetch_new_tokens():
    """
    Fetch tokens 0–15 minutes old from Birdeye and filter for minimum activity.
    """
    now = int(time.time())
    min_recent = now - MAX_AGE_SECONDS
    max_recent = now

    url = "https://public-api.birdeye.so/defi/v3/token/meme/list"
    headers = {"x-api-key": BIRDEYE_API_KEY}

    params = {
        "sort_by": "recent_listing_time",
        "sort_type": "desc",
        "limit": 100,
        "offset": 0,
        "min_recent_listing_time": min_recent,
        "max_recent_listing_time": max_recent
    }

    try:
        resp = requests.get(url, headers=headers, params=params, timeout=10)
        if not resp.ok:
            return []

        items = resp.json().get("data", {}).get("items", [])
        results = []

        for t in items:
            mint = t.get("address")
            # pump suffix filter removed – non-pump mints may now be added to ACTIVE_TOKENS
            if not mint:  # was: if not mint or not mint.endswith("pump"):
                continue

            listed = t.get("recent_listing_time")
            if not listed:
                continue

            age = now - int(listed)
            if age > MAX_AGE_SECONDS:
                continue

            # ---------- Activity filters ----------
            # Using fields present in the Birdeye meme list response
            trade_30m = t.get("trade_30m_count") or 0
            volume_30m = t.get("volume_30m_usd") or 0
            liquidity = t.get("liquidity") or 0

            # Require at least some recent trading activity
            if trade_30m < 8 and volume_30m < 150:
                continue

            # Optional: skip tokens with extremely low liquidity
            if liquidity < 0.5:
                continue

            meme = t.get("meme_info", {}) or {}
            creator = meme.get("creator") or "unknown"

            created_at = meme.get("created_at", {}) or {}
            mint_ts = created_at.get("block_time") or int(listed)

            results.append({
                "mint": mint,
                "creator": creator,
                "ts": int(mint_ts),
            })

        return results

    except Exception as e:
        print(f"[Bot D] fetch error: {e}")
        return []

# ---------------------------------------
# Redis helpers
# ---------------------------------------

def add_active_token(mint, creator, ts):
    added_at = int(time.time())
    r.sadd(ACTIVE_TOKENS, mint)
    meta_key = f"TOKEN_METADATA:{mint}"
    r.hset(meta_key, mapping={
        "mint": mint,
        "creator": creator,
        "ts": ts,
        "added_at": added_at,
        "ticks": 0,
        "sol_volume": 0,
    })
    r.expire(meta_key, TOKEN_METADATA_TTL_SEC)

    # keep any ticks already counted for this mint before it was (re)added
    prev = mint_stats.get(mint) or {}
    mint_stats[mint] = {
        "added_at": added_at,
        "ticks": prev.get("ticks", 0),
        "sol_volume": prev.get("sol_volume", 0.0),
    }

    r.rpush(STREAM_DISCOVERY, json.dumps({
        "type": "new_token",
        "mint": mint,
        "creator": creator,
        "ts": ts
    }))
    r.ltrim(STREAM_DISCOVERY, -STREAM_DISCOVERY_MAX, -1)

def cleanup_old_tokens():
    """Age-based removal – hard backstop."""
    now = int(time.time())
    active = r.smembers(ACTIVE_TOKENS)

    for mint in active:
        meta = r.hgetall(f"TOKEN_METADATA:{mint}")
        if not meta:
            continue

        ts = int(meta.get("ts", 0))
        age = now - ts

        if age > MAX_AGE_SECONDS:
            st = get_mint_stats(mint, meta, now)
            r.srem(ACTIVE_TOKENS, mint)
            mark_discarded(mint)
            print(
                f"[Bot D] AGE DISCARD → {mint} (age={age}s, "
                f"active={now - st['added_at']}s, ticks={st['ticks']}, vol={st['sol_volume']:.3f} SOL)"
            )


def early_discard_quiet_tokens():
    """
    Remove quiet mints early: after a mint has been in ACTIVE_TOKENS for
    ~5 minutes, if it has < 4 ticks AND < 1.5 SOL total volume, drop it so a
    fresher mint can take its place.
    """
    now = int(time.time())
    active = r.smembers(ACTIVE_TOKENS)

    for mint in active:
        meta = r.hgetall(f"TOKEN_METADATA:{mint}")
        if not meta:
            continue

        st = get_mint_stats(mint, meta, now)
        active_for = now - st["added_at"]

        if active_for >= EARLY_DISCARD_AFTER_SECONDS and (
            st["ticks"] < EARLY_DISCARD_MIN_TICKS
            and st["sol_volume"] < EARLY_DISCARD_MIN_SOL_VOLUME
        ):
            r.srem(ACTIVE_TOKENS, mint)
            mark_discarded(mint)
            print(
                f"[Bot D] EARLY DISCARD → {mint} (active={active_for}s, "
                f"ticks={st['ticks']}, vol={st['sol_volume']:.3f} SOL)"
            )


# ---------------------------------------
# Main loop
# ---------------------------------------

def run_discovery():
    print("[Bot D] Birdeye discovery bot started")
    last_early_check = time.time()

    while True:
      try:
        ingest_new_ticks()

        tokens = fetch_new_tokens()

        for t in tokens:
            mint = t["mint"]

            # Skip if we are already at the cap
            if r.scard(ACTIVE_TOKENS) >= MAX_ACTIVE_TOKENS:
                continue

            # Do not re-add mints that were already discarded
            if mint in discarded_mints or r.sismember(DISCARDED_MINTS, mint):
                continue

            if not r.sismember(ACTIVE_TOKENS, mint):
                add_active_token(mint, t["creator"], t["ts"])
                kind = "pump" if mint.endswith("pump") else "non-pump"
                print(f"[Bot D] NEW TOKEN → {mint} ({kind})")

        ingest_new_ticks()
        cleanup_old_tokens()

        if time.time() - last_early_check >= EARLY_DISCARD_CHECK_INTERVAL:
            early_discard_quiet_tokens()
            last_early_check = time.time()

        time.sleep(5)
      except Exception as e:
        # Redis OOM / transient errors must not kill discovery (gb57 crashed here).
        print(f"[Bot D] loop error (continuing): {type(e).__name__}: {e}")
        time.sleep(2)

if __name__ == "__main__":
    run_discovery()
