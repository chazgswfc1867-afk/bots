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

    pre_sol = meta.get("preBalances", [])
    post_sol = meta.get("postBalances", [])
    sol_amount = None
    if len(pre_sol) > 0 and len(post_sol) > 0:
        sol_amount = (post_sol[0] - pre_sol[0]) / 1e9

    if sol_amount is None:
        return None, "no_sol_delta"

    if abs(sol_amount) > 50:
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

    price = abs(sol_amount) / abs(token_amount) if token_amount != 0 else None

    message = tx.get("transaction", {}).get("message", {})
    account_keys = message.get("accountKeys", [])
    trader = None
    for ak in account_keys:
        if isinstance(ak, dict) and ak.get("signer"):
            trader = ak.get("pubkey")
            break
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
                "accountInclude": [PUMP_AMM_PROGRAM, PUMP_BONDING_CURVE_PROGRAM]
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
                f"side={tick['side']} "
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
            f"written={queue_stats['ticks_written']}"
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
                print("[Bot S] Sent subscription for AMM + bonding curve programs (tx version 1)")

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
