import time
import json
import redis
import requests
import os
from dotenv import load_dotenv
from shared.tick_stream import TickStreamReader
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
STREAM_TICKS = "STREAM_TICKS"          # Capped Redis STREAM (Bot S xadd; readers use independent stream IDs)
DISCARDED_MINTS = "DISCARDED_MINTS"    # Redis SET of mints removed from ACTIVE_TOKENS

def _env_int(name, default):
    try:
        raw = os.getenv(name)
        return default if raw is None or raw.strip() == "" else int(float(raw.strip()))
    except (TypeError, ValueError):
        print(f"[Bot D] invalid {name}; using default {default}")
        return default


def _env_float(name, default):
    try:
        raw = os.getenv(name)
        return default if raw is None or raw.strip() == "" else float(raw.strip())
    except (TypeError, ValueError):
        print(f"[Bot D] invalid {name}; using default {default}")
        return default


# Post-launch discovery window and quality bar (env-overridable).
# Birdeye /defi/v3/token/meme/list accepts at most 4 filter params per request
# (5 -> HTTP 400 "Maximum 5 concurrently filters"), so the two listing-time bounds
# plus the two most selective quality minimums go server-side and every check is
# re-applied client-side.
MIN_AGE_SECONDS = _env_int("BOT_D_MIN_AGE_SECONDS", 60)          # skip launch-minute mints (age < 60s)
MAX_AGE_SECONDS = _env_int("BOT_D_MAX_AGE_SECONDS", 15 * 60)     # 15 minutes
MAX_ACTIVE_TOKENS = _env_int("BOT_D_MAX_ACTIVE_TOKENS", 50)      # was 12
SORT_BY = (os.getenv("BOT_D_SORT_BY") or "volume_30m_usd").strip() or "volume_30m_usd"
MIN_VOLUME_30M_USD = _env_float("BOT_D_MIN_VOLUME_30M_USD", 5000)
MIN_TRADE_30M_COUNT = _env_int("BOT_D_MIN_TRADE_30M_COUNT", 30)
MIN_HOLDER = _env_int("BOT_D_MIN_HOLDER", 100)
MIN_LIQUIDITY_USD = _env_float("BOT_D_MIN_LIQUIDITY_USD", 0)     # 0 = liquidity not enforced
MIN_MARKET_CAP = _env_float("BOT_D_MIN_MARKET_CAP", 0.0)         # 0 = market cap not enforced
REQUIRE_PUMP_SUFFIX = os.getenv("BOT_D_REQUIRE_PUMP_SUFFIX", "1").strip().lower() not in ("0", "false", "no", "off")
BIRDEYE_MAX_FILTERS = 4
BIRDEYE_PAGE_LIMIT = 100
BIRDEYE_MAX_PAGES = 3

# Early-discard (quiet mint) settings
EARLY_DISCARD_AFTER_SECONDS = 5 * 60   # mint must have been in ACTIVE_TOKENS for ~5 minutes
EARLY_DISCARD_MIN_TICKS = 4            # fewer than this many ticks -> quiet
EARLY_DISCARD_MIN_SOL_VOLUME = 1.5     # less than this total SOL volume -> quiet
EARLY_DISCARD_CHECK_INTERVAL = 30      # run early-discard check every 30 seconds
TOKEN_METADATA_TTL_SEC = 3600          # TOKEN_METADATA:{mint} expires 1h after last write
DISCARDED_MINTS_TTL_SEC = 3600         # refreshed whenever a mint is discarded
STREAM_DISCOVERY_MAX = 500            # cap discovery event list (write-only log)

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
tick_cursor = TickStreamReader("Bot D")  # independent cursor; starts at 0-0


def ingest_new_ticks():
    """
    Read new STREAM_TICKS entries non-destructively with XREAD from a tracked
    stream ID. Other bots read the same stream with their own IDs, so this
    never removes or alters anything they consume.
    """
    try:
        items = tick_cursor.read_all(r)
        if not items:
            return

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

def _num(value):
    """Parse a Birdeye numeric field; None/invalid -> None."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def build_birdeye_params(now, offset=0):
    """
    Build the meme-list query. Always sorts by SORT_BY desc and bounds the listing
    window to [now - MAX_AGE, now - MIN_AGE]. Quality minimums are added server-side
    in priority order (volume, holders, market cap, trades, liquidity) while staying within
    Birdeye's 4-filter limit; anything not sent is still enforced client-side.
    Returns (params, server_side_quality_filters).
    """
    params = {
        "sort_by": SORT_BY,
        "sort_type": "desc",
        "limit": BIRDEYE_PAGE_LIMIT,
        "offset": offset,
        "min_recent_listing_time": now - MAX_AGE_SECONDS,
        "max_recent_listing_time": now - MIN_AGE_SECONDS,
    }
    budget = BIRDEYE_MAX_FILTERS - 2
    sent = []
    for name, value in (
        ("min_volume_30m_usd", MIN_VOLUME_30M_USD),
        ("min_holder", MIN_HOLDER),
        ("min_market_cap", MIN_MARKET_CAP),
        ("min_trade_30m_count", MIN_TRADE_30M_COUNT),
        ("min_liquidity", MIN_LIQUIDITY_USD),
    ):
        if value and value > 0 and len(sent) < budget:
            params[name] = value
            sent.append(name)
    return params, sent


def passes_quality_filters(t, now):
    """Client-side re-check of the listing window and every quality minimum. None-safe."""
    listed = _num(t.get("recent_listing_time"))
    if not listed:
        return False
    age = now - int(listed)
    if age < MIN_AGE_SECONDS or age > MAX_AGE_SECONDS:
        return False
    if (_num(t.get("volume_30m_usd")) or 0) < MIN_VOLUME_30M_USD:
        return False
    if (_num(t.get("trade_30m_count")) or 0) < MIN_TRADE_30M_COUNT:
        return False
    if (_num(t.get("holder")) or 0) < MIN_HOLDER:
        return False
    # Liquidity is only enforced when explicitly configured (> 0): Birdeye reports 0 or
    # near-zero liquidity for many active bonding-curve / freshly graduated mints.
    if MIN_LIQUIDITY_USD > 0 and (_num(t.get("liquidity")) or 0) < MIN_LIQUIDITY_USD:
        return False
    if MIN_MARKET_CAP > 0 and (_num(t.get("market_cap")) or 0.0) < MIN_MARKET_CAP:
        return False
    return True


def fetch_new_tokens():
    """
    Fetch vetted post-launch tokens (MIN_AGE..MAX_AGE seconds old) from Birdeye,
    sorted by SORT_BY desc, passing the volume / trade / holder minimums.
    """
    now = int(time.time())
    url = "https://public-api.birdeye.so/defi/v3/token/meme/list"
    headers = {"x-api-key": BIRDEYE_API_KEY}

    try:
        items = []
        for page in range(BIRDEYE_MAX_PAGES):
            params, _sent = build_birdeye_params(now, offset=page * BIRDEYE_PAGE_LIMIT)
            resp = requests.get(url, headers=headers, params=params, timeout=10)
            if not resp.ok:
                if page == 0:
                    print(f"[Bot D] Birdeye meme list HTTP {resp.status_code}")
                    return []
                break
            page_items = (resp.json().get("data") or {}).get("items") or []
            items.extend(page_items)
            if len(page_items) < BIRDEYE_PAGE_LIMIT:
                break

        results = []
        seen = set()
        for t in items:
            if not isinstance(t, dict):
                continue
            mint = t.get("address")
            if not mint or mint in seen:
                continue
            if REQUIRE_PUMP_SUFFIX and not str(mint).endswith("pump"):
                continue

            if not passes_quality_filters(t, now):
                continue
            seen.add(mint)

            listed = int(_num(t.get("recent_listing_time")))
            meme = t.get("meme_info", {}) or {}
            creator = meme.get("creator") or "unknown"

            created_at = meme.get("created_at", {}) or {}
            mint_ts = created_at.get("block_time") or listed

            results.append({
                "mint": mint,
                "creator": creator,
                "ts": int(mint_ts),
                "listed": listed,
                "volume_30m_usd": _num(t.get("volume_30m_usd")),
                "trade_30m_count": _num(t.get("trade_30m_count")),
                "holder": _num(t.get("holder")),
                "market_cap": _num(t.get("market_cap")),
                "liquidity": _num(t.get("liquidity")),
                "progress_percent": _num(meme.get("progress_percent")),
            })

        return results

    except Exception as e:
        print(f"[Bot D] fetch error: {e}")
        return []

# ---------------------------------------
# Redis helpers
# ---------------------------------------

QUALITY_META_FIELDS = ("volume_30m_usd", "trade_30m_count", "holder", "market_cap", "liquidity", "progress_percent")


def _quality_fields(token):
    """Compact discovery-time quality snapshot (missing values stored as empty string)."""
    out = {}
    for k in QUALITY_META_FIELDS:
        v = token.get(k)
        if v is None:
            out[k] = ""
        elif k in ("trade_30m_count", "holder"):
            out[k] = int(v)
        else:
            out[k] = round(float(v), 4)
    return out


def add_active_token(mint, creator, ts, token=None):
    if REQUIRE_PUMP_SUFFIX and not str(mint).endswith("pump"):
        return
    token = token or {}
    added_at = int(time.time())
    quality = _quality_fields(token)
    r.sadd(ACTIVE_TOKENS, mint)
    meta_key = f"TOKEN_METADATA:{mint}"
    mapping = {
        "mint": mint,
        "creator": creator,
        "ts": ts,
        "added_at": added_at,
        "ticks": 0,
        "sol_volume": 0,
        "discovery_source": "birdeye",
    }
    if token.get("listed"):
        mapping["listed"] = int(token["listed"])
    mapping.update(quality)
    r.hset(meta_key, mapping=mapping)
    r.expire(meta_key, TOKEN_METADATA_TTL_SEC)

    # keep any ticks already counted for this mint before it was (re)added
    prev = mint_stats.get(mint) or {}
    mint_stats[mint] = {
        "added_at": added_at,
        "ticks": prev.get("ticks", 0),
        "sol_volume": prev.get("sol_volume", 0.0),
    }

    event = {
        "type": "new_token",
        "mint": mint,
        "creator": creator,
        "ts": ts,
    }
    event.update(quality)
    r.rpush(STREAM_DISCOVERY, json.dumps(event))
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
    _params, _sent = build_birdeye_params(int(time.time()))
    print(
        f"[Bot D] config: age={MIN_AGE_SECONDS}-{MAX_AGE_SECONDS}s max_active={MAX_ACTIVE_TOKENS} "
        f"sort_by={SORT_BY} desc min_volume_30m_usd={MIN_VOLUME_30M_USD:g} "
        f"min_trade_30m_count={MIN_TRADE_30M_COUNT} min_holder={MIN_HOLDER} "
        f"min_liquidity_usd={MIN_LIQUIDITY_USD:g}{'' if MIN_LIQUIDITY_USD > 0 else ' (not enforced)'} "
        f"min_mcap={('$' + format(MIN_MARKET_CAP, 'g')) if MIN_MARKET_CAP > 0 else 'off'} "
        f"pump_only={'yes' if REQUIRE_PUMP_SUFFIX else 'no'} "
        f"server_filters={','.join(_sent) or 'none'} (all checks re-applied client-side)"
    )
    last_early_check = time.time()

    while True:
      try:
        ingest_new_ticks()

        tokens = fetch_new_tokens()

        for t in tokens:
            mint = t["mint"]

            if REQUIRE_PUMP_SUFFIX and not str(mint).endswith("pump"):
                continue

            # Skip if we are already at the cap
            if r.scard(ACTIVE_TOKENS) >= MAX_ACTIVE_TOKENS:
                continue

            # Do not re-add mints that were already discarded
            if mint in discarded_mints or r.sismember(DISCARDED_MINTS, mint):
                continue

            if not r.sismember(ACTIVE_TOKENS, mint):
                add_active_token(mint, t["creator"], t["ts"], t)
                kind = "pump" if mint.endswith("pump") else "non-pump"
                age = int(time.time()) - int(t.get("listed") or t["ts"])
                print(
                    f"[Bot D] NEW TOKEN → {mint} ({kind}) age={age}s "
                    f"vol30m={(t.get('volume_30m_usd') or 0):.0f} trades30m={int(t.get('trade_30m_count') or 0)} "
                    f"holders={int(t.get('holder') or 0)}"
                )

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
