import os
import re
import time
import json
import asyncio
import websockets
import redis
import ssl
import certifi
from datetime import datetime, timezone
from collections import deque
from dotenv import load_dotenv

ssl_context = ssl.create_default_context(cafile=certifi.where())

load_dotenv()

HELIUS_WS_URL = os.getenv(
    "HELIUS_WS_URL",
    f"wss://mainnet.helius-rpc.com/?api-key={os.getenv('HELIUS_API_KEY')}"
)

YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = int(os.getenv("YOUR_PORT", "6379"))
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

PUMP_AMM_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMP_BONDING_CURVE_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
METEORA_DBC_PROGRAM = "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN"      # Meteora Dynamic Bonding Curve
RAYDIUM_LAUNCHLAB_PROGRAM = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"  # Raydium LaunchLab

SUBSCRIBED_PROGRAMS = [
    PUMP_AMM_PROGRAM,
    PUMP_BONDING_CURVE_PROGRAM,
    METEORA_DBC_PROGRAM,
    RAYDIUM_LAUNCHLAB_PROGRAM,
]

r = redis.Redis(
    host=YOUR_HOST,
    port=int(YOUR_PORT),
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True
)

STREAM_TICKS = "STREAM_TICKS"
ACTIVE_TOKENS = "ACTIVE_TOKENS"

STATS_INTERVAL = 30
MIN_SOL_THRESHOLD = 0.05

SEEN_SIGS = deque(maxlen=2000)
SEEN_SET = set()

NO_PUMP_MINT_SAMPLES = []
MAX_NO_PUMP_SAMPLES = 8


# --- In-memory ACTIVE_TOKENS cache (refreshed by a background task) ---
active_tokens_cache: set = set()
ACTIVE_TOKENS_REFRESH_SEC = 1.5

# --- Async Redis writer queue (batched, non-blocking rpush) ---
tick_write_queue: asyncio.Queue = asyncio.Queue()

# --- Decoupled WebSocket frame queue ---
FRAME_QUEUE_MAXSIZE = 10000
frame_queue: asyncio.Queue = asyncio.Queue(maxsize=FRAME_QUEUE_MAXSIZE)

queue_stats = {
    "dropped_q": 0,        # frames dropped because frame_queue was full (cumulative)
    "max_lag_ms": 0.0,     # max receive->process lag since last STATS
    "last_lag_ms": 0.0,
    "write_errors": 0,
    "ticks_written": 0,
}

def redact_url(url: str) -> str:
    return re.sub(r"api-key=[^&\s'\"]+", "api-key=[REDACTED]", url or "")

def push_tick(msg: dict):
    """Non-blocking: enqueue for the background Redis writer."""
    tick_write_queue.put_nowait(json.dumps(msg))

async def load_active_tokens_once():
    global active_tokens_cache
    members = await asyncio.to_thread(r.smembers, ACTIVE_TOKENS)
    active_tokens_cache = set(members or [])

async def refresh_active_tokens_loop():
    global active_tokens_cache
    while True:
        await asyncio.sleep(ACTIVE_TOKENS_REFRESH_SEC)
        try:
            await load_active_tokens_once()
        except Exception as e:
            print(f"[Bot S] ACTIVE_TOKENS cache refresh error: {e}")

async def redis_writer_loop():
    while True:
        first = await tick_write_queue.get()
        batch = [first]
        while True:
            try:
                batch.append(tick_write_queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        try:
            await asyncio.to_thread(r.rpush, STREAM_TICKS, *batch)
            queue_stats["ticks_written"] += len(batch)
        except Exception as e:
            queue_stats["write_errors"] += 1
            print(f"[Bot S] Redis writer error ({len(batch)} ticks): {e}")


def is_duplicate(sig: str) -> bool:
    if not sig:
        return False
    if sig in SEEN_SET:
        return True
    SEEN_SIGS.append(sig)
    SEEN_SET.add(sig)
    while len(SEEN_SET) > len(SEEN_SIGS):
        SEEN_SET.discard(SEEN_SIGS[0])
    return False

def find_token_deltas(pre: list, post: list) -> list[dict]:
    """Match balances by (accountIndex, mint). No longer requires mint to end with 'pump'."""
    pre_map = {}
    for b in pre:
        key = (b.get("accountIndex"), b.get("mint"))
        pre_map[key] = b

    deltas = []
    seen = set()
    for b in post:
        key = (b.get("accountIndex"), b.get("mint"))
        seen.add(key)
        pre_b = pre_map.get(key)
        pre_amt = float(pre_b["uiTokenAmount"]["uiAmount"] or 0) if pre_b else 0.0
        post_amt = float(b["uiTokenAmount"]["uiAmount"] or 0)
        delta = post_amt - pre_amt
        if delta != 0 and b.get("mint"):
            deltas.append({
                "mint": b.get("mint"),
                "delta": delta,
                "owner": b.get("owner"),
                "accountIndex": b.get("accountIndex"),
            })

    for key, pre_b in pre_map.items():
        if key not in seen:
            pre_amt = float(pre_b["uiTokenAmount"]["uiAmount"] or 0)
            if pre_amt != 0 and pre_b.get("mint"):
                deltas.append({
                    "mint": pre_b.get("mint"),
                    "delta": -pre_amt,
                    "owner": pre_b.get("owner"),
                    "accountIndex": pre_b.get("accountIndex"),
                })
    return deltas

WSOL_MINT = "So11111111111111111111111111111111111111112"
SOL_DELTA_EPSILON = 1e-9   # ignore dust / rounding noise when picking a SOL delta
LP_SOL_THRESHOLD = 50      # abs(sol_amount) above this is treated as an LP event

# Diagnostic: which tier supplied sol_amount (cumulative, printed in STATS)
sol_source_counts = {"wsol": 0, "non_fp_sol": 0, "fp_sol": 0}


def _ui_amount(b: dict) -> float:
    ui = (b or {}).get("uiTokenAmount") or {}
    try:
        if ui.get("uiAmount") is not None:
            return float(ui["uiAmount"])
        if ui.get("uiAmountString") not in (None, ""):
            return float(ui["uiAmountString"])
        if ui.get("amount") is not None:
            return int(ui["amount"]) / (10 ** int(ui.get("decimals", 0)))
    except (TypeError, ValueError):
        pass
    return 0.0


def find_wsol_deltas(pre: list, post: list) -> list[dict]:
    """WSOL token-balance changes, matched by (accountIndex, mint) like find_token_deltas."""
    pre_map = {}
    for b in pre or []:
        if b.get("mint") == WSOL_MINT:
            pre_map[(b.get("accountIndex"), b.get("mint"))] = b

    out = []
    seen = set()
    for b in post or []:
        if b.get("mint") != WSOL_MINT:
            continue
        key = (b.get("accountIndex"), b.get("mint"))
        seen.add(key)
        pre_b = pre_map.get(key)
        delta = _ui_amount(b) - (_ui_amount(pre_b) if pre_b else 0.0)
        if abs(delta) > SOL_DELTA_EPSILON:
            out.append({"delta": delta, "owner": b.get("owner"), "accountIndex": b.get("accountIndex")})

    for key, pre_b in pre_map.items():
        if key not in seen:
            delta = -_ui_amount(pre_b)   # WSOL account closed during the tx
            if abs(delta) > SOL_DELTA_EPSILON:
                out.append({"delta": delta, "owner": pre_b.get("owner"), "accountIndex": pre_b.get("accountIndex")})
    return out


def _account_keys(tx: dict) -> list:
    msg = (tx or {}).get("transaction", {}).get("message", {}) or {}
    return msg.get("accountKeys", []) or []


def _key_str(ak) -> str | None:
    if isinstance(ak, dict):
        return ak.get("pubkey")
    if isinstance(ak, str):
        return ak
    return None


def find_signer(tx: dict) -> str | None:
    for ak in _account_keys(tx):
        if isinstance(ak, dict) and ak.get("signer"):
            return ak.get("pubkey")
    return None


def compute_sol_amount(meta: dict, tx: dict, mint: str, token_deltas: list[dict],
                       signer: str | None) -> tuple[float | None, str | None]:
    """
    Improved SOL amount for a swap, returned in the EXISTING sign convention:
      sol_amount < 0  => trader spent SOL   => buy
      sol_amount > 0  => trader received SOL => sell

    Magnitude (3 tiers):
      1. WSOL token-balance deltas (mint == WSOL_MINT): largest absolute delta.
      2. Largest absolute native-SOL balance change among non-fee-payer accounts (index > 0).
      3. Fee-payer native-SOL delta (postBalances[0] - preBalances[0]) - original logic.

    Sign: pool/vault/curve WSOL or SOL deltas have the OPPOSITE sign of the trader's, so the
    sign is taken from the trader's perspective where possible:
      a. If the chosen tier-1/tier-2 delta belongs to the signer / fee payer, use its own sign
         (same perspective as the fee-payer delta).
      b. Otherwise use the trader's token-delta direction for this mint: trader gained tokens
         => buy => negative; trader lost tokens => sell => positive. If the trader's own token
         account is not identifiable, the pool-side token delta (opposite) is used instead.
      c. Otherwise fall back to the fee-payer SOL delta sign, then to the raw delta sign.
    Tier 3 keeps the original fee-payer sign unchanged.
    """
    pre_sol = meta.get("preBalances", []) or []
    post_sol = meta.get("postBalances", []) or []
    keys = _account_keys(tx)
    fee_payer = _key_str(keys[0]) if keys else None
    user_keys = {k for k in (signer, fee_payer) if k}

    fp_delta = None
    if len(pre_sol) > 0 and len(post_sol) > 0:
        fp_delta = (post_sol[0] - pre_sol[0]) / 1e9

    def trader_sign_from_tokens() -> float | None:
        same_mint = [d for d in token_deltas if d.get("mint") == mint]
        for d in same_mint:                      # trader's own token account
            if d.get("owner") in user_keys and d.get("delta"):
                return -1.0 if d["delta"] > 0 else 1.0
        pool_side = [d for d in same_mint if d.get("owner") not in user_keys and d.get("delta")]
        if pool_side:                            # pool vault: opposite direction to the trader
            d = max(pool_side, key=lambda x: abs(x["delta"]))
            return -1.0 if d["delta"] < 0 else 1.0
        return None

    def orient(magnitude: float, own_sign_delta: float | None) -> float:
        if own_sign_delta is not None:
            return magnitude if own_sign_delta > 0 else -magnitude
        sgn = trader_sign_from_tokens()
        if sgn is None and fp_delta is not None and abs(fp_delta) > SOL_DELTA_EPSILON:
            sgn = 1.0 if fp_delta > 0 else -1.0
        if sgn is None:
            sgn = 1.0
        return sgn * magnitude

    # Tier 1: WSOL token balance changes
    wsol = find_wsol_deltas(meta.get("preTokenBalances", []), meta.get("postTokenBalances", []))
    if wsol:
        best = max(wsol, key=lambda d: abs(d["delta"]))
        user_wsol = [d for d in wsol if d.get("owner") in user_keys]
        own = max(user_wsol, key=lambda d: abs(d["delta"]))["delta"] if user_wsol else None
        return orient(abs(best["delta"]), own), "wsol"

    # Tier 2: largest native SOL change among non-fee-payer accounts
    best_i, best_d = None, 0.0
    n = min(len(pre_sol), len(post_sol))
    for i in range(1, n):
        d = (post_sol[i] - pre_sol[i]) / 1e9
        if abs(d) > abs(best_d):
            best_i, best_d = i, d
    if best_i is not None and abs(best_d) > SOL_DELTA_EPSILON:
        owner_i = _key_str(keys[best_i]) if best_i < len(keys) else None
        own = best_d if (owner_i is not None and owner_i in user_keys) else None
        return orient(abs(best_d), own), "non_fp_sol"

    # Tier 3: original fee-payer delta
    if fp_delta is None:
        return None, None
    return fp_delta, "fp_sol"


def _user_keys(tx: dict, signer: str | None) -> set:
    keys = _account_keys(tx)
    fee_payer = _key_str(keys[0]) if keys else None
    return {k for k in (signer, fee_payer) if k}


def find_trader_swap(meta: dict, tx: dict, mint: str, token_deltas: list[dict],
                    signer: str | None) -> tuple[float, float] | None:
    """
    Look for a swap of `mint` made by the trader (signer / fee payer) inside a transaction whose
    largest SOL/WSOL movement is big enough to look like an LP / migration event.

    Returns (trader_sol_delta, trader_token_delta) when ALL of these hold:
      - the trader owns an account of `mint` whose balance changed (clear active-mint token delta);
      - the trader has their own WSOL token delta, or (no WSOL anywhere in the tx) their own
        native-SOL balance change of at least MIN_SOL_THRESHOLD;
      - SOL and token moved in OPPOSITE directions for the trader (spent SOL & gained tokens = buy,
        gained SOL & spent tokens = sell). Same-direction moves are liquidity add/remove, not a swap.
    Otherwise returns None (the transaction stays an LP event).

    trader_sol_delta uses the trader's own sign: < 0 spent SOL (buy), > 0 received SOL (sell),
    i.e. the existing swap_tick convention.
    """
    user_keys = _user_keys(tx, signer)
    if not user_keys:
        return None

    tok = sum(d["delta"] for d in token_deltas
              if d.get("mint") == mint and d.get("owner") in user_keys and d.get("delta"))
    if abs(tok) <= SOL_DELTA_EPSILON:
        return None

    wsol = find_wsol_deltas(meta.get("preTokenBalances", []), meta.get("postTokenBalances", []))
    user_wsol = [d for d in wsol if d.get("owner") in user_keys]
    sol = None
    if user_wsol:
        sol = sum(d["delta"] for d in user_wsol)
    elif not wsol:
        pre_sol = meta.get("preBalances", []) or []
        post_sol = meta.get("postBalances", []) or []
        keys = _account_keys(tx)
        native = []
        for i in range(min(len(pre_sol), len(post_sol), len(keys))):
            if _key_str(keys[i]) in user_keys:
                native.append((post_sol[i] - pre_sol[i]) / 1e9)
        if native:
            sol = max(native, key=abs)
    if sol is None or abs(sol) < MIN_SOL_THRESHOLD:
        return None

    if (sol < 0) == (tok < 0):
        return None   # same direction => liquidity add/remove by the trader
    return sol, tok



# --- Swap-leg correction from decoded jsonParsed inner transfers ---
# Some pools (e.g. Pump AMM with Token-2022 transfer fees) pay swap fees in the base token to
# separate fee accounts. find_token_deltas returns one entry per changed token account, and the
# first active-mint entry can be a tiny fee receipt instead of the trader's amount, inflating
# price. Same-pool round trips (sell + buy in one tx) also net out in pre/post balances, so the
# recorded SOL/token amounts are only the small net difference. The decoded token transfers in
# the inner instructions, grouped by top-level instruction, give the real per-leg amounts.
FEE_FRAGMENT_RATIO = 0.5   # chosen delta < 50% of the leg's traded amount => it was a fee/side account
swap_leg_fix_counts = {"fee_fix": 0, "rt_fix": 0, "errors": 0}


def _all_account_keys(tx: dict, meta: dict) -> list:
    keys = [_key_str(k) for k in _account_keys(tx)]
    la = (meta or {}).get("loadedAddresses") or {}
    return keys + list(la.get("writable", []) or []) + list(la.get("readonly", []) or [])


def _token_account_map(tx: dict, meta: dict) -> dict:
    """token account pubkey -> (owner, mint, decimals) from pre/post token balances."""
    keys = _all_account_keys(tx, meta)
    m = {}
    for b in (meta.get("preTokenBalances") or []) + (meta.get("postTokenBalances") or []):
        idx = b.get("accountIndex")
        if isinstance(idx, int) and 0 <= idx < len(keys) and keys[idx]:
            dec = ((b.get("uiTokenAmount") or {}).get("decimals"))
            m[keys[idx]] = (b.get("owner"), b.get("mint"), dec)
    return m


def _parsed_token_transfers(tx: dict, meta: dict, acct_map: dict) -> list:
    """Decoded SPL token transfers (top-level and inner) with their outer instruction index.
    Returns dicts {outer, mint, src, dst, amt} with amt in UI units."""
    msg = (tx or {}).get("transaction", {}).get("message", {}) or {}
    res = []

    def add(ix, outer):
        if not isinstance(ix, dict):
            return
        p = ix.get("parsed")
        if not isinstance(p, dict) or p.get("type") not in ("transfer", "transferChecked"):
            return
        inf = p.get("info") or {}
        src, dst = inf.get("source"), inf.get("destination")
        if "tokenAmount" in inf:
            ta = inf.get("tokenAmount") or {}
            try:
                amt = float(ta.get("uiAmountString") if ta.get("uiAmountString") not in (None, "") else ta.get("uiAmount"))
            except (TypeError, ValueError):
                return
            mint = inf.get("mint")
        elif "amount" in inf and "lamports" not in inf:
            # plain SPL transfer: no mint / decimals in the instruction, resolve via balances
            info_acct = acct_map.get(src) or acct_map.get(dst)
            if not info_acct or info_acct[2] is None:
                return
            try:
                amt = int(inf.get("amount")) / (10 ** int(info_acct[2]))
            except (TypeError, ValueError):
                return
            mint = info_acct[1]
        else:
            return   # system transfer or unrecognised
        res.append({"outer": outer, "mint": mint, "src": src, "dst": dst, "amt": amt})

    for i, ix in enumerate(msg.get("instructions") or []):
        add(ix, i)
    for g in meta.get("innerInstructions") or []:
        if not isinstance(g, dict):
            continue
        for ix in g.get("instructions") or []:
            add(ix, g.get("index"))
    return res


def _classify_leg(mt: list, acct_map: dict, vault_owners: set) -> tuple[float, str]:
    """(token_amount, direction) for the mint transfers of one swap leg."""
    srcs = {x["src"] for x in mt}
    if len(srcs) == 1:
        so = (acct_map.get(next(iter(srcs))) or (None,))[0]
        if so is not None and so in vault_owners:
            return max(x["amt"] for x in mt), "buy"     # pool vault pays out base (+ fees)
        return sum(x["amt"] for x in mt), "sell"        # trader pays in base (+ fees)
    return max(x["amt"] for x in mt), "multi"           # router / multi-source


def swap_legs_for(tx: dict, meta: dict, mint: str) -> list:
    """Group decoded transfers of `mint` by top-level instruction into swap legs.
    Each leg: {outer, tok, dir, wsol}. vault owners = owners holding both a WSOL account and a
    `mint` account in this transaction."""
    acct_map = _token_account_map(tx, meta)
    wsol_owners = {o for (o, m, _d) in acct_map.values() if m == WSOL_MINT and o}
    mint_owners = {o for (o, m, _d) in acct_map.values() if m == mint and o}
    vault_owners = wsol_owners & mint_owners

    groups: dict = {}
    wsol_groups: dict = {}
    for x in _parsed_token_transfers(tx, meta, acct_map):
        if x["mint"] == mint:
            groups.setdefault(x["outer"], []).append(x)
        elif x["mint"] == WSOL_MINT:
            wsol_groups.setdefault(x["outer"], []).append(x)
    legs = []
    for o in sorted(groups, key=lambda v: (v is None, v)):
        tok, dirn = _classify_leg(groups[o], acct_map, vault_owners)
        legs.append({"outer": o, "tok": tok, "dir": dirn,
                     "wsol": sum(w["amt"] for w in wsol_groups.get(o, []))})
    return legs


def correct_swap_leg_amounts(tx: dict, meta: dict, mint: str,
                            token_amount: float, sol_amount: float) -> tuple[float, float, str | None]:
    """Correct fee-fragment token deltas and netted round trips on a swap_tick.
    Returns (token_amount, sol_amount, fix) where fix is 'fee_fix', 'rt_fix' or None.
    Any problem (missing/unparsed inner instructions, unexpected shape) leaves values unchanged."""
    try:
        legs = swap_legs_for(tx, meta, mint)
        if not legs:
            return token_amount, sol_amount, None
        dirs = {l["dir"] for l in legs}
        if len(legs) >= 2 and "buy" in dirs and "sell" in dirs and all(l["wsol"] > 0 for l in legs):
            ts = 1.0 if token_amount > 0 else -1.0
            ss = 1.0 if sol_amount > 0 else -1.0
            return ts * sum(l["tok"] for l in legs), ss * sum(l["wsol"] for l in legs), "rt_fix"
        if len(legs) == 1 and legs[0]["tok"] > 0 and abs(token_amount) < FEE_FRAGMENT_RATIO * legs[0]["tok"]:
            ts = 1.0 if token_amount > 0 else -1.0
            return ts * legs[0]["tok"], sol_amount, "fee_fix"
    except Exception:
        swap_leg_fix_counts["errors"] += 1
    return token_amount, sol_amount, None


def pump_curve_transfer_amounts(tx: dict, meta: dict, mint: str):
    """Pair Pump.fun bonding-curve token transfers with native SOL transfers of the curve.
    Returns (signed token amount, signed SOL amount) from the trader's perspective, or None.
    """
    try:
        keys = _all_account_keys(tx, meta)
        if PUMP_BONDING_CURVE_PROGRAM not in keys:
            return None
        acct_map = _token_account_map(tx, meta)
        tokens = [t for t in _parsed_token_transfers(tx, meta, acct_map) if t["mint"] == mint]
        if not tokens:
            return None

        native = []
        msg = tx.get("transaction", {}).get("message", {}) or {}
        instructions = list(enumerate(msg.get("instructions") or []))
        for g in meta.get("innerInstructions") or []:
            instructions += [(g.get("index"), ix) for ix in g.get("instructions") or []]
        for outer, ix in instructions:
            if not isinstance(ix, dict) or (ix.get("program") != "system" and ix.get("programId") != "11111111111111111111111111111111"):
                continue
            p = ix.get("parsed")
            if not isinstance(p, dict) or p.get("type") not in ("transfer", "transferWithSeed"):
                continue
            info = p.get("info") or {}
            native.append((outer, info.get("source"), info.get("destination"), float(info.get("lamports") or 0) / 1e9))

        owners = {}
        for t in tokens:
            for side_key in ("src", "dst"):
                owner = (acct_map.get(t[side_key]) or (None,))[0]
                if owner:
                    owners.setdefault(owner, [])

        candidates = []
        signers = {a.get("pubkey") for a in _account_keys(tx) if isinstance(a, dict) and a.get("signer")}
        if _account_keys(tx):
            signers.add(_key_str(_account_keys(tx)[0]))
        for owner in owners:
            if owner in signers:
                continue
            buy_tok = sell_tok = buy_sol = sell_sol = 0.0
            for outer in {t["outer"] for t in tokens}:
                out_tok = sum(t["amt"] for t in tokens if t["outer"] == outer and (acct_map.get(t["src"]) or (None,))[0] == owner
                              and (acct_map.get(t["dst"]) or (None,))[0] != owner)
                in_tok = sum(t["amt"] for t in tokens if t["outer"] == outer and (acct_map.get(t["dst"]) or (None,))[0] == owner
                             and (acct_map.get(t["src"]) or (None,))[0] != owner)
                sol_in = sum(a for o, s, d, a in native if o == outer and d == owner and s != owner)
                sol_out = sum(a for o, s, d, a in native if o == outer and s == owner and d != owner)
                if out_tok > 0 and sol_in > 0 and in_tok == 0:
                    buy_tok += out_tok
                    buy_sol += sol_in
                elif in_tok > 0 and sol_out > 0 and out_tok == 0:
                    sell_tok += in_tok
                    sell_sol += sol_out
            total_tok = buy_tok + sell_tok
            total_sol = buy_sol + sell_sol
            if total_tok > 0 and total_sol >= MIN_SOL_THRESHOLD and total_sol <= LP_SOL_THRESHOLD:
                if buy_sol >= sell_sol:
                    candidates.append((total_sol, total_tok, -total_sol))
                else:
                    candidates.append((total_sol, -total_tok, total_sol))
        if len(candidates) != 1:
            return None
        _, tok, sol = candidates[0]
        return tok, sol
    except Exception:
        return None


def normalize_pumpfun_swap(event: dict) -> tuple[dict | None, str]:
    signature = event.get("signature")
    if is_duplicate(signature):
        return None, "duplicate_sig"

    tx = event.get("transaction", {})
    meta = tx.get("meta", {})

    slot = event.get("slot")
    ts = event.get("blockTime") or int(datetime.now().timestamp())

    pre = meta.get("preTokenBalances", [])
    post = meta.get("postTokenBalances", [])
    deltas = find_token_deltas(pre, post)

    if not deltas:
        if len(NO_PUMP_MINT_SAMPLES) < MAX_NO_PUMP_SAMPLES:
            sample = {
                "signature": signature,
                "slot": slot,
                "pre_len": len(pre),
                "post_len": len(post),
                "has_meta": bool(meta),
                "log_messages": meta.get("logMessages", [])[:5] if meta else [],
            }
            NO_PUMP_MINT_SAMPLES.append(sample)
            print(f"[Bot S] SAMPLE no_pump_mint #{len(NO_PUMP_MINT_SAMPLES)}: {json.dumps(sample)[:400]}")
        return None, "no_pump_mint"

    delta_info = None
    for d in deltas:
        if d["mint"] in active_tokens_cache:
            delta_info = d
            break

    if not delta_info:
        return None, "not_active_mint"

    mint = delta_info["mint"]
    token_amount = delta_info["delta"]
    wallet = delta_info["owner"]

    if token_amount == 0:
        return None, "zero_token_delta"

    signer = find_signer(tx)
    sol_amount, sol_source = compute_sol_amount(meta, tx, mint, deltas, signer)
    if sol_source:
        sol_source_counts[sol_source] = sol_source_counts.get(sol_source, 0) + 1

    if sol_amount is None:
        return None, "no_sol_delta"

    if abs(sol_amount) > LP_SOL_THRESHOLD:
        # A migration / pool-creation (e.g. MigrateV2 + CreatePool) can be bundled with a real swap
        # of the active mint. If the trader clearly swapped the active mint, emit that swap instead.
        swap = find_trader_swap(meta, tx, mint, deltas, signer)
        if swap is not None and signer:
            sol_amount, token_amount = swap
            side = "buy" if sol_amount < 0 else "sell"
            return {
                "type": "swap_tick",
                "mint": mint,
                "price": abs(sol_amount) / abs(token_amount),
                "token_amount": token_amount,
                "sol_amount": sol_amount,
                "side": side,
                "wallet": signer,
                "slot": slot,
                "ts": ts,
                "signature": signature,
            }, None
        return {
            "type": "lp_event",
            "mint": mint,
            "sol_amount": sol_amount,
            "token_amount": token_amount,
            "wallet": wallet,
            "slot": slot,
            "ts": ts,
            "signature": signature,
            "direction": "add" if sol_amount > 0 else "remove"
        }, None

    if abs(sol_amount) < MIN_SOL_THRESHOLD:
        return None, "sol_too_small"

    # Swap-leg correction (fee-account fragment / same-pool round trip). Falls back to the
    # existing amounts on any problem. Only swap_ticks reach here; lp_events returned above.
    token_amount, sol_amount, leg_fix = correct_swap_leg_amounts(tx, meta, mint, token_amount, sol_amount)
    if leg_fix:
        swap_leg_fix_counts[leg_fix] += 1

    curve = pump_curve_transfer_amounts(tx, meta, mint)
    if curve is not None:
        curve_tok, curve_sol = curve
        # Only replace a materially inconsistent result; retain existing normal ticks.
        current_price = abs(sol_amount) / abs(token_amount) if token_amount != 0 else 0
        curve_price = abs(curve_sol) / abs(curve_tok)
        ratio = current_price / curve_price
        if ratio < 0.8 or ratio > 1.25 or (sol_amount < 0) != (curve_sol < 0):
            token_amount, sol_amount = curve_tok, curve_sol

    price = abs(sol_amount) / abs(token_amount) if token_amount != 0 else None

    trader = signer
    if not trader:
        return None, "no_signer"

    side = "buy" if sol_amount < 0 else "sell"

    tick = {
        "type": "swap_tick",
        "mint": mint,
        "price": price,
        "token_amount": token_amount,
        "sol_amount": sol_amount,
        "side": side,
        "wallet": trader,
        "slot": slot,
        "ts": ts,
        "signature": signature,
    }
    return tick, None

def build_pumpfun_swaps_subscription():
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "transactionSubscribe",
        "params": [
            {
                "vote": False,
                "failed": False,
                "accountInclude": list(SUBSCRIBED_PROGRAMS)
            },
            {
                "commitment": "processed",
                "encoding": "jsonParsed",
                "transactionDetails": "full",
                "showRewards": False,
                "maxSupportedTransactionVersion": 1
            }
        ]
    }



def _close_info(e) -> str:
    parts = []
    for name in ("rcvd", "sent"):
        frame = getattr(e, name, None)
        if frame is not None:
            parts.append(f"{name}_code={getattr(frame, 'code', '?')} {name}_reason={getattr(frame, 'reason', '')!r}")
    return " ".join(parts) or str(e)

def process_frame(raw) -> tuple[int, int, dict]:
    """Parse one raw frame. Returns (raw_notifications_inc, ticks_inc, discard_counts)."""
    discards = {}
    raw_inc = 0
    ticks_inc = 0
    try:
        msg = json.loads(raw)
    except Exception as e:
        print("[Bot S] JSON decode error:", e)
        return 0, 0, discards

    if isinstance(msg, dict) and "error" in msg:
        print("[Bot S] Subscription error:", msg["error"])
        return 0, 0, discards

    if isinstance(msg, dict) and "result" in msg and "id" in msg:
        result = msg["result"]
        if isinstance(result, int):
            print(f"[Bot S] Subscription confirmed, id={result}")
        return 0, 0, discards

    if not isinstance(msg, dict) or msg.get("method") != "transactionNotification":
        return 0, 0, discards

    raw_inc = 1

    params = msg.get("params", {})
    if not isinstance(params, dict):
        discards["bad_params"] = 1
        return raw_inc, 0, discards

    result = params.get("result")
    if not result:
        discards["no_result"] = 1
        return raw_inc, 0, discards

    txs = result if isinstance(result, list) else [result]

    for tx in txs:
        if not isinstance(tx, dict):
            discards["not_dict"] = discards.get("not_dict", 0) + 1
            continue

        tick, reason = normalize_pumpfun_swap(tx)
        if tick:
            push_tick(tick)
            ticks_inc += 1
            print(
                f"[Bot S] tick → mint={tick['mint']} "
                f"side={tick.get('side') or ('lp_' + str(tick.get('direction')))} "
                f"sol={tick['sol_amount']} "
                f"sig={tick['signature']}"
            )
        else:
            discards[reason] = discards.get(reason, 0) + 1
    return raw_inc, ticks_inc, discards

# Processor-side counters (shared with stats printer)
proc_counters = {
    "raw_notifications": 0,
    "ticks_emitted": 0,
    "discard_reasons": {},
}

async def frame_processor_loop():
    """Pulls frames from frame_queue and processes them; never touches the WS reader."""
    n = 0
    while True:
        recv_ts, raw = await frame_queue.get()
        lag_ms = (time.monotonic() - recv_ts) * 1000.0
        queue_stats["last_lag_ms"] = lag_ms
        if lag_ms > queue_stats["max_lag_ms"]:
            queue_stats["max_lag_ms"] = lag_ms
        try:
            raw_inc, ticks_inc, discards = process_frame(raw)
            proc_counters["raw_notifications"] += raw_inc
            proc_counters["ticks_emitted"] += ticks_inc
            dr = proc_counters["discard_reasons"]
            for k, v in discards.items():
                dr[k] = dr.get(k, 0) + v
        except Exception as e:
            print(f"[Bot S] Frame processing error: {e}")
        finally:
            frame_queue.task_done()
        # Yield periodically so the reader task can keep draining the socket
        n += 1
        if n % 50 == 0:
            await asyncio.sleep(0)

async def ws_reader(ws):
    """Dedicated reader: puts raw frames straight into frame_queue without blocking."""
    async for raw in ws:
        try:
            frame_queue.put_nowait((time.monotonic(), raw))
        except asyncio.QueueFull:
            queue_stats["dropped_q"] += 1
            if queue_stats["dropped_q"] % 1000 == 1:
                print(f"[Bot S] frame_queue full; dropped_q={queue_stats['dropped_q']}")

async def print_stats_loop():
    while True:
        await asyncio.sleep(STATS_INTERVAL)
        active_count = len(active_tokens_cache)
        dr = proc_counters["discard_reasons"]
        reasons_str = ", ".join(f"{k}={v}" for k, v in sorted(dr.items())) or "none"
        print(
            f"[Bot S] STATS (last {STATS_INTERVAL}s) → "
            f"raw={proc_counters['raw_notifications']}  ticks={proc_counters['ticks_emitted']}  "
            f"active_mints={active_count}  discards=[{reasons_str}]  "
            f"q={frame_queue.qsize()}  max_lag={queue_stats['max_lag_ms']:.0f}ms  "
            f"dropped_q={queue_stats['dropped_q']}  wq={tick_write_queue.qsize()}  "
            f"written={queue_stats['ticks_written']}  "
            f"sol_src=[wsol={sol_source_counts['wsol']}, non_fp_sol={sol_source_counts['non_fp_sol']}, "
            f"fp_sol={sol_source_counts['fp_sol']}]  "
            f"leg_fix=[fee_fix={swap_leg_fix_counts['fee_fix']}, rt_fix={swap_leg_fix_counts['rt_fix']}, "
            f"errors={swap_leg_fix_counts['errors']}]"
        )
        proc_counters["raw_notifications"] = 0
        proc_counters["ticks_emitted"] = 0
        proc_counters["discard_reasons"] = {}
        queue_stats["max_lag_ms"] = 0.0

async def run_stream_ingester():
    print("[Bot S] Stream ingester starting (no pump suffix filter + v1 + sampler + dedupe + cached ACTIVE_TOKENS + decoupled reader)...")
    print(f"[Bot S] Connecting to Helius WS: {redact_url(HELIUS_WS_URL)}")

    # Warm the ACTIVE_TOKENS cache before subscribing
    try:
        await load_active_tokens_once()
        print(f"[Bot S] ACTIVE_TOKENS cache loaded: {len(active_tokens_cache)} mints")
    except Exception as e:
        print(f"[Bot S] Initial ACTIVE_TOKENS cache load error: {e}")

    bg_tasks = [
        asyncio.create_task(refresh_active_tokens_loop()),
        asyncio.create_task(redis_writer_loop()),
        asyncio.create_task(frame_processor_loop()),
        asyncio.create_task(print_stats_loop()),
    ]

    delay = 5

    while True:
        try:
            async with websockets.connect(
                HELIUS_WS_URL,
                ping_interval=20,
                ping_timeout=40,
                max_size=2**25,
                max_queue=2048,
                ssl=ssl_context
            ) as ws:
                delay = 5

                sub_msg = build_pumpfun_swaps_subscription()
                await ws.send(json.dumps(sub_msg))
                print("[Bot S] Sent subscription for pump AMM + pump bonding curve + Meteora DBC + Raydium LaunchLab programs (tx version 1)")

                await ws_reader(ws)
                print(f"[Bot S] WebSocket reader ended normally (no close exception). Reconnecting in {delay}s...")

        except websockets.exceptions.ConnectionClosedOK as e:
            print(f"[Bot S] WebSocket closed normally: {_close_info(e)}. q={frame_queue.qsize()} Reconnecting in {delay}s...")
        except websockets.exceptions.ConnectionClosedError as e:
            print(f"[Bot S] WebSocket closed: {e} ({_close_info(e)}). q={frame_queue.qsize()} Reconnecting in {delay}s...")
        except Exception as e:
            print(f"[Bot S] WebSocket error: {e}. Reconnecting in {delay}s...")

        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)

if __name__ == "__main__":
    asyncio.run(run_stream_ingester())
