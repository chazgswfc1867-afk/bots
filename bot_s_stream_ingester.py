import os
import json
import asyncio
import websockets
import redis
import ssl
import certifi
from datetime import datetime, timezone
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

# Pump.fun programs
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

def push_tick(msg: dict):
    r.rpush(STREAM_TICKS, json.dumps(msg))

def normalize_pumpfun_swap(event: dict) -> tuple[dict | None, str]:
    """
    Returns (tick_or_none, discard_reason)
    discard_reason is None if a tick is produced.
    """
    tx = event.get("transaction", {})
    meta = tx.get("meta", {})
    message = tx.get("transaction", {})

    account_keys = message.get("message", {}).get("accountKeys", [])
    program_ids = {k.get("pubkey") for k in account_keys if isinstance(k, dict)}

    if PUMP_AMM_PROGRAM not in program_ids and PUMP_BONDING_CURVE_PROGRAM not in program_ids:
        return None, "not_pump_program"

    signature = event.get("signature")
    slot = event.get("slot")
    ts = event.get("blockTime") or int(datetime.now().timestamp())

    pre = meta.get("preTokenBalances", [])
    post = meta.get("postTokenBalances", [])

    mint = None
    token_amount = None
    wallet = None

    for p, q in zip(pre, post):
        m = p.get("mint")
        if m and m.endswith("pump"):
            mint = m
            pre_amt = float(p["uiTokenAmount"]["uiAmount"] or 0)
            post_amt = float(q["uiTokenAmount"]["uiAmount"] or 0)
            token_amount = post_amt - pre_amt
            wallet = p.get("owner")
            break

    if not mint:
        return None, "no_pump_mint"
    if token_amount == 0:
        return None, "zero_token_delta"

    # Filter to active tokens only
    if not r.sismember(ACTIVE_TOKENS, mint):
        return None, "not_active_mint"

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

    if abs(sol_amount) < 0.1:
        return None, "sol_too_small"

    price = abs(sol_amount) / abs(token_amount) if token_amount != 0 else None

    trader = None
    for ak in account_keys:
        if ak.get("signer"):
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
    print("[Bot S] Stream ingester starting (AMM + bonding curve + discard counters)...")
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

                # Counters
                raw_notifications = 0
                ticks_emitted = 0
                discard_reasons = {}

                # Send the subscription (AMM + bonding curve)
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

                        # Capture subscription confirmation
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
