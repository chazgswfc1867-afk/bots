import os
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

# Signature dedupe (last N signatures)
SEEN_SIGS = deque(maxlen=2000)
SEEN_SET = set()

# Sampler for no_pump_mint
NO_PUMP_MINT_SAMPLES = []
MAX_NO_PUMP_SAMPLES = 8

def push_tick(msg: dict):
    r.rpush(STREAM_TICKS, json.dumps(msg))

def is_duplicate(sig: str) -> bool:
    if not sig:
        return False
    if sig in SEEN_SET:
        return True
    SEEN_SIGS.append(sig)
    SEEN_SET.add(sig)
    # Trim set if deque dropped something
    while len(SEEN_SET) > len(SEEN_SIGS):
        # Shouldn't normally happen, but keep them in sync
        SEEN_SET.discard(SEEN_SIGS[0])
    return False

def find_token_deltas(pre: list, post: list) -> list[dict]:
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
        if delta != 0 and b.get("mint", "").endswith("pump"):
            deltas.append({
                "mint": b.get("mint"),
                "delta": delta,
                "owner": b.get("owner"),
                "accountIndex": b.get("accountIndex"),
            })

    for key, pre_b in pre_map.items():
        if key not in seen:
            pre_amt = float(pre_b["uiTokenAmount"]["uiAmount"] or 0)
            if pre_amt != 0 and pre_b.get("mint", "").endswith("pump"):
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
        # Sample a few raw no_pump_mint payloads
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

    # Find the first delta whose mint is in ACTIVE_TOKENS
    delta_info = None
    for d in deltas:
        if r.sismember(ACTIVE_TOKENS, d["mint"]):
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
                "maxSupportedTransactionVersion": 0
            }
        ]
    }

async def run_stream_ingester():
    print("[Bot S] Stream ingester starting (sampler + dedupe + 0.05 SOL)...")
    print(f"[Bot S] Connecting to Helius WS: {HELIUS_WS_URL}")

    delay = 5

    while True:
        try:
            async with websockets.connect(
                HELIUS_WS_URL,
                ping_interval=20,
                ping_timeout=40,
                max_size=2**25,
                ssl=ssl_context
            ) as ws:
                delay = 5

                raw_notifications = 0
                ticks_emitted = 0
                discard_reasons = {}

                sub_msg = build_pumpfun_swaps_subscription()
                await ws.send(json.dumps(sub_msg))
                print("[Bot S] Sent subscription for AMM + bonding curve programs")

                async def print_stats():
                    nonlocal raw_notifications, ticks_emitted, discard_reasons
                    while True:
                        await asyncio.sleep(STATS_INTERVAL)
                        active_count = r.scard(ACTIVE_TOKENS) if r else 0
                        reasons_str = ", ".join(f"{k}={v}" for k, v in sorted(discard_reasons.items())) or "none"
                        print(
                            f"[Bot S] STATS (last {STATS_INTERVAL}s) → "
                            f"raw={raw_notifications}  ticks={ticks_emitted}  "
                            f"active_mints={active_count}  discards=[{reasons_str}]"
                        )
                        raw_notifications = 0
                        ticks_emitted = 0
                        discard_reasons = {}

                stats_task = asyncio.create_task(print_stats())

                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except Exception as e:
                            print("[Bot S] JSON decode error:", e)
                            continue

                        if isinstance(msg, dict) and "error" in msg:
                            print("[Bot S] Subscription error:", msg["error"])
                            continue

                        if isinstance(msg, dict) and "result" in msg and "id" in msg:
                            result = msg["result"]
                            if isinstance(result, int):
                                print(f"[Bot S] Subscription confirmed, id={result}")
                            continue

                        if msg.get("method") != "transactionNotification":
                            continue

                        raw_notifications += 1

                        params = msg.get("params", {})
                        if not isinstance(params, dict):
                            discard_reasons["bad_params"] = discard_reasons.get("bad_params", 0) + 1
                            continue

                        result = params.get("result")
                        if not result:
                            discard_reasons["no_result"] = discard_reasons.get("no_result", 0) + 1
                            continue

                        txs = result if isinstance(result, list) else [result]

                        for tx in txs:
                            if not isinstance(tx, dict):
                                discard_reasons["not_dict"] = discard_reasons.get("not_dict", 0) + 1
                                continue

                            tick, reason = normalize_pumpfun_swap(tx)
                            if tick:
                                push_tick(tick)
                                ticks_emitted += 1
                                print(
                                    f"[Bot S] tick → mint={tick['mint']} "
                                    f"side={tick['side']} "
                                    f"sol={tick['sol_amount']} "
                                    f"sig={tick['signature']}"
                                )
                            else:
                                discard_reasons[reason] = discard_reasons.get(reason, 0) + 1
                finally:
                    stats_task.cancel()

        except websockets.exceptions.ConnectionClosedError as e:
            print(f"[Bot S] WebSocket closed: {e}. Reconnecting in {delay}s...")
        except Exception as e:
            print(f"[Bot S] WebSocket error: {e}. Reconnecting in {delay}s...")

        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)

if __name__ == "__main__":
    asyncio.run(run_stream_ingester())
