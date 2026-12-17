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
HELIUS_API_KEY = os.getenv("HELIUS_API_KEY")

YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = int(os.getenv("YOUR_PORT", "6379"))
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

PUMP_AMM_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"

r = redis.Redis(
    host=YOUR_HOST,
    port=int(YOUR_PORT),
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True
)

STREAM_TICKS = "STREAM_TICKS"
ACTIVE_TOKENS = "ACTIVE_TOKENS"

ACTIVE_SET_POLL_INTERVAL = 8
STATS_INTERVAL = 30   # print counters every 30 seconds

# -----------------------------
# Helpers
# -----------------------------

def push_tick(msg: dict):
    r.rpush(STREAM_TICKS, json.dumps(msg))


def normalize_pumpfun_swap(event: dict) -> dict | None:
    """
    Normalize pump.fun swap from Enhanced WS.
    Returns the tick dict, or None if discarded.
    """
    tx = event.get("transaction", {})
    meta = tx.get("meta", {})
    message = tx.get("transaction", {})

    account_keys = message.get("message", {}).get("accountKeys", [])
    if not any(k.get("pubkey") == PUMP_AMM_PROGRAM for k in account_keys):
        return None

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

    if not mint or token_amount == 0:
        return None

    # Safety filter
    if not r.sismember(ACTIVE_TOKENS, mint):
        return None

    pre_sol = meta.get("preBalances", [])
    post_sol = meta.get("postBalances", [])

    sol_amount = None
    if len(pre_sol) > 0 and len(post_sol) > 0:
        sol_amount = (post_sol[0] - pre_sol[0]) / 1e9

    if sol_amount is None:
        return None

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
        }

    if abs(sol_amount) < 0.1:
        return None

    price = None
    if token_amount != 0:
        price = abs(sol_amount) / abs(token_amount)

    trader = None
    for ak in account_keys:
        if ak.get("signer"):
            trader = ak.get("pubkey")
            break

    if not trader:
        return None

    side = "buy" if sol_amount < 0 else "sell"
    wallet = trader

    return {
        "type": "swap_tick",
        "mint": mint,
        "price": price,
        "token_amount": token_amount,
        "sol_amount": sol_amount,
        "side": side,
        "wallet": wallet,
        "slot": slot,
        "ts": ts,
        "signature": signature,
    }


def get_active_mints() -> list[str]:
    try:
        return list(r.smembers(ACTIVE_TOKENS))
    except Exception:
        return []


def build_subscription(mints: list[str], sub_id: int = 1) -> dict:
    accounts = list(mints)
    if PUMP_AMM_PROGRAM not in accounts:
        accounts.append(PUMP_AMM_PROGRAM)

    return {
        "jsonrpc": "2.0",
        "id": sub_id,
        "method": "transactionSubscribe",
        "params": [
            {
                "vote": False,
                "failed": False,
                "accountInclude": accounts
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


# -----------------------------
# Main WS loop
# -----------------------------

async def run_stream_ingester():
    print("[Bot S] Stream ingester starting (per-mint subscriptions + counters)...")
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
                current_mints = set()
                subscription_id = None
                next_sub_id = 1

                # Counters
                raw_notifications = 0
                discarded = 0
                ticks_emitted = 0
                last_stats = asyncio.get_event_loop().time()

                async def refresh_subscription():
                    nonlocal current_mints, subscription_id, next_sub_id

                    new_mints = set(get_active_mints())
                    if new_mints == current_mints:
                        return

                    print(f"[Bot S] Active set changed: {len(new_mints)} mints")

                    if subscription_id is not None and isinstance(subscription_id, int):
                        unsub = {
                            "jsonrpc": "2.0",
                            "id": next_sub_id,
                            "method": "transactionUnsubscribe",
                            "params": [subscription_id]
                        }
                        await ws.send(json.dumps(unsub))
                        next_sub_id += 1
                        print(f"[Bot S] Unsubscribed from previous set")

                    sub_msg = build_subscription(list(new_mints), next_sub_id)
                    await ws.send(json.dumps(sub_msg))
                    print(f"[Bot S] Subscribed to {len(new_mints)} mints (id request {next_sub_id})")
                    next_sub_id += 1

                    current_mints = new_mints

                await refresh_subscription()

                async def poll_active_set():
                    while True:
                        await asyncio.sleep(ACTIVE_SET_POLL_INTERVAL)
                        try:
                            await refresh_subscription()
                        except Exception as e:
                            print(f"[Bot S] Refresh error: {e}")

                async def print_stats():
                    nonlocal raw_notifications, discarded, ticks_emitted, last_stats
                    while True:
                        await asyncio.sleep(STATS_INTERVAL)
                        now = asyncio.get_event_loop().time()
                        print(
                            f"[Bot S] STATS (last {STATS_INTERVAL}s) → "
                            f"raw={raw_notifications}  "
                            f"discarded={discarded}  "
                            f"ticks={ticks_emitted}  "
                            f"active_mints={len(current_mints)}"
                        )
                        # reset counters
                        raw_notifications = 0
                        discarded = 0
                        ticks_emitted = 0
                        last_stats = now

                poll_task = asyncio.create_task(poll_active_set())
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

                        # Capture only real subscription IDs (integers)
                        if isinstance(msg, dict) and "result" in msg and "id" in msg:
                            result = msg["result"]
                            if isinstance(result, int):
                                subscription_id = result
                                print(f"[Bot S] Subscription confirmed, id={subscription_id}")
                            continue

                        if msg.get("method") != "transactionNotification":
                            continue

                        raw_notifications += 1

                        params = msg.get("params", {})
                        if not isinstance(params, dict):
                            discarded += 1
                            continue

                        result = params.get("result")
                        if not result:
                            discarded += 1
                            continue

                        txs = result if isinstance(result, list) else [result]

                        for tx in txs:
                            if not isinstance(tx, dict):
                                discarded += 1
                                continue
                            tick = normalize_pumpfun_swap(tx)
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
                                discarded += 1
                finally:
                    poll_task.cancel()
                    stats_task.cancel()

        except websockets.exceptions.ConnectionClosedError as e:
            print(f"[Bot S] WebSocket closed: {e}. Reconnecting in {delay}s...")
        except Exception as e:
            print(f"[Bot S] WebSocket error: {e}. Reconnecting in {delay}s...")

        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


if __name__ == "__main__":
    asyncio.run(run_stream_ingester())
