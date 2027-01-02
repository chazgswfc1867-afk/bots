# bots/bot_f_seller.py

import requests
import redis
import time
from datetime import datetime, timezone
import pandas as pd
import numpy as np
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timezone
import re
import json
import random
import base58
import base64
from base64 import b64decode
from typing import List, Union, Dict, Any, Optional
import os
import csv
import uuid
import sys
from collections import defaultdict

from solders.pubkey import Pubkey
from solders.message import MessageV0
from solders.hash import Hash
from solana.rpc.api import Client
from solana.rpc.async_api import AsyncClient
from solana.rpc.types import TokenAccountOpts
from solana.rpc.commitment import Confirmed
from solana.rpc.types import TxOpts
from solders.transaction import VersionedTransaction
from solders.message import VersionedMessage
from solders.message import MessageV0
from solders.instruction import Instruction, AccountMeta
from solders.keypair import Keypair
from solders.signature import Signature
from solders.address_lookup_table_account import AddressLookupTableAccount
from spl.token.instructions import get_associated_token_address
from spl.token.instructions import close_account, CloseAccountParams
from spl.token.instructions import create_associated_token_account as spl_create_ata
from spl.token._layouts import MINT_LAYOUT
from solana.publickey import PublicKey

from dotenv import load_dotenv
load_dotenv()
from shared.utils import fetch_wallet_velocity, fetch_market_overview, confirm_tx_landed







# ---------------------------------------
# CONFIG
# ---------------------------------------

RPC_URL = os.getenv("RPC_URL", "https://api.mainnet-beta.solana.com")
JUPITER_QUOTE_URL = "https://api.jup.ag/swap/v1/quote"
JUPITER_SWAP_URL = "https://lite-api.jup.ag/swap/v1/swap"
JUPITER_API_KEY = os.getenv("JUPITER_API_KEY")

HELIUS_API_KEY = os.getenv("HELIUS_API_KEY")

YOUR_HOST = os.getenv("YOUR_HOST")
YOUR_PORT = os.getenv("YOUR_PORT")
YOUR_PASSWORD = os.getenv("YOUR_PASSWORD")

TOKEN_2022_PROGRAM_ID = PublicKey("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb")
TOKEN_PROGRAM_ID = PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")

sys.stdout.reconfigure(encoding='utf-8')
sys.stderr.reconfigure(encoding='utf-8')



# Base token (what you spend) and output token (what you buy)
BASE_MINT = os.getenv("BASE_MINT", "So11111111111111111111111111111111111111112")  # SOL
SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "5000"))  # 50%

# Wallet
PRIVATE_KEY = os.getenv("SOLANA_PRIVATE_KEY")  # base58 or seed phrase export
if not PRIVATE_KEY:
    raise RuntimeError("SOLANA_PRIVATE_KEY env var is required for Bot F")
wallet_address = os.getenv("WALLET_ADDRESS")

# You’ll need to adapt this to however you store your key
kp = Keypair.from_base58_string(PRIVATE_KEY)
OWNER_PUBKEY = kp.pubkey()



# Ladder plan for PARTIAL_EXIT (fraction of current position)
PARTIAL_EXIT_FRACTION = float(os.getenv("PARTIAL_EXIT_FRACTION", "0.33"))


# Automatic sell retries (Bot F).
# Total attempts per SELL signal = 1 initial attempt + SELL_MAX_RETRIES retries.
SELL_MAX_RETRIES = int(os.getenv("SELL_MAX_RETRIES", "3"))
SELL_RETRY_DELAY_SECONDS = float(os.getenv("SELL_RETRY_DELAY_SECONDS", "0.75"))
# Slippage widens modestly on each retry: SLIPPAGE_BPS, +step, +2*step, ... capped.
SELL_RETRY_SLIPPAGE_STEP_BPS = int(os.getenv("SELL_RETRY_SLIPPAGE_STEP_BPS", "500"))
SELL_MAX_SLIPPAGE_BPS = int(os.getenv("SELL_MAX_SLIPPAGE_BPS", "9000"))
SELL_URGENT_SLIPPAGE_BPS = int(os.getenv("SELL_URGENT_SLIPPAGE_BPS", "2500"))
SELL_URGENT_SLIPPAGE_BPS = min(SELL_URGENT_SLIPPAGE_BPS, SELL_MAX_SLIPPAGE_BPS)
URGENT_SELL_REASONS = {"from_entry_stop", "lp_rug_pull"}


QUEUE_SELL = "QUEUE_SELL"
POSITIONS_KEY = "QUEUE_POSITIONS"

sol_client = Client(RPC_URL)




# -------------------------
# Logging Setup
# -------------------------
logger = logging.getLogger("trade_logger")
logger.setLevel(logging.INFO)

handler = RotatingFileHandler(
    "trade_activity.log",
    maxBytes=5_000_000,   # 5 MB
    backupCount=3,
    encoding="utf-8"
)

formatter = logging.Formatter(
    "%(asctime)s — %(levelname)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

handler.setFormatter(formatter)
logger.addHandler(handler)



# ---------------------------------------
# Redis Cloud connection
# ---------------------------------------
r = redis.Redis(
    host=YOUR_HOST,
    port=int(YOUR_PORT),
    username="default",
    password=YOUR_PASSWORD,
    decode_responses=True
)


# ---------------------------------------
# Jupiter helpers
# ---------------------------------------


def get_jupiter_quote(input_mint: str, output_mint: str, amount_in: int, slippage_bps: int):
    url = "https://api.jup.ag/swap/v1/quote"

    params = {
        "inputMint": input_mint,
        "outputMint": output_mint,
        "amount": int(amount_in),
        "slippageBps": slippage_bps,
        "swapMode": "ExactIn",
        "restrictIntermediateTokens": "true",
    }

    headers = {"x-api-key": JUPITER_API_KEY}

    resp = requests.get(url, params=params, headers=headers, timeout=10)
    resp.raise_for_status()
    quote_json = resp.json()

    if "routePlan" not in quote_json or not quote_json["routePlan"]:
        raise RuntimeError("No routePlan returned from Jupiter")

    return quote_json





def get_jupiter_swap_tx(quote, user_pubkey: Pubkey):
    url = "https://lite-api.jup.ag/swap/v1/swap"

    payload = {
        "quoteResponse": quote,
        "userPublicKey": str(user_pubkey),
        "wrapUnwrapSOL": True,          # ✅ auto‑unwrap WSOL → SOL
        "skipPreflight": False,
        "commitment": "processed",
        "dynamicComputeUnitLimit": True,
        "dynamicSlippage": True,
        "prioritizationFeeLamports": {
            "priorityLevelWithMaxLamports": {
                "maxLamports": 1_000_000,
                "priorityLevel": "veryHigh",
            }
        },
    }

    headers = {"x-api-key": JUPITER_API_KEY}

    resp = requests.post(url, json=payload, headers=headers, timeout=10)
    resp.raise_for_status()
    data = resp.json()

    tx_b64 = data.get("swapTransaction")
    if not tx_b64:
        raise RuntimeError("No swapTransaction in Jupiter response")

    return tx_b64



def send_signed_tx(base64_tx: str, keypair: Keypair):
    try:
        raw = b64decode(base64_tx)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception as e:
        print(f"[Bot F] Failed to decode Jupiter transaction: {e}")
        return None

    try:
        signed_tx = VersionedTransaction(tx.message, [keypair])
    except Exception as e:
        print(f"[Bot F] Failed to sign Jupiter transaction: {e}")
        return None

    try:
        resp = sol_client.send_raw_transaction(bytes(signed_tx))

        # Handle both object-style and dict-style responses
        if hasattr(resp, "value"):
            sig = resp.value
        elif isinstance(resp, dict):
            sig = resp.get("result") or resp.get("value")
        else:
            sig = str(resp)

        if sig is None:
            print(f"[Bot F] send_raw_transaction returned no signature: {resp}")
            return None

        return str(sig)

    except Exception as e:
        print(f"[Bot F] Failed to send signed transaction: {e}")
        return None



# ---------------------------------------
# Positions helpers
# ---------------------------------------

def load_open_positions() -> List[Dict[str, Any]]:
    positions = []
    raw_list = r.lrange(POSITIONS_KEY, 0, -1)
    for raw in raw_list:
        try:
            positions.append(json.loads(raw))
        except Exception:
            pass
    return positions


def save_open_positions(positions: List[Dict[str, Any]]):
    # Simple rewrite strategy; you can optimize later
    r.delete(POSITIONS_KEY)
    if positions:
        r.rpush(POSITIONS_KEY, *[json.dumps(p) for p in positions])

# ---------------------------------------------------------
# Cross-process lock for QUEUE_POSITIONS.
# Bot C and Bot F both rewrite the whole QUEUE_POSITIONS list
# (delete + rpush). Without a lock, overlapping writes can drop a
# newly bought position or resurrect a sold one.
# ---------------------------------------------------------
POSITIONS_LOCK_KEY = "LOCK_QUEUE_POSITIONS"

class positions_lock:
    def __init__(self, timeout=20.0, ttl_ms=30000):
        self.timeout = timeout
        self.ttl_ms = ttl_ms
        self.token = uuid.uuid4().hex

    def __enter__(self):
        deadline = time.time() + self.timeout
        while True:
            try:
                if r.set(POSITIONS_LOCK_KEY, self.token, nx=True, px=self.ttl_ms):
                    return self
            except Exception as e:
                print(f"[positions_lock] Redis error: {e}")
            if time.time() > deadline:
                # Proceed rather than lose a fill/sell record; log loudly.
                print("[positions_lock] WARNING: timed out waiting for QUEUE_POSITIONS lock; proceeding unlocked")
                self.token = None
                return self
            time.sleep(0.05)

    def __exit__(self, *exc):
        if self.token is None:
            return False
        try:
            if r.get(POSITIONS_LOCK_KEY) == self.token:
                r.delete(POSITIONS_LOCK_KEY)
        except Exception as e:
            print(f"[positions_lock] release error: {e}")
        return False


def confirm_tx_ok(sig: str, attempts: int = 8, delay: float = 1.5):
    """
    Confirm a sent transaction.
    Returns True (landed, no error), False (landed with error), or None (unknown).
    Uses RPC getSignatureStatuses first, then the Helius confirm helper.
    """
    try:
        sig_obj = Signature.from_string(sig)
    except Exception:
        sig_obj = sig
    for _ in range(attempts):
        try:
            resp = sol_client.get_signature_statuses([str(sig)], search_transaction_history=True)
            if isinstance(resp, dict):
                vals = ((resp.get("result") or {}).get("value")) or [None]
                val = vals[0]
                if val is not None:
                    if val.get("err") is not None:
                        return False
                    status = str(val.get("confirmationStatus") or "").lower()
                    if status in ("confirmed", "finalized"):
                        return True
            else:
                val = resp.value[0] if getattr(resp, "value", None) else None
                if val is not None:
                    if val.err is not None:
                        return False
                    status = str(getattr(val, "confirmation_status", "") or "").lower()
                    if "confirmed" in status or "finalized" in status:
                        return True
        except Exception as e:
            print(f"[confirm] RPC status check failed: {e}")
        try:
            if confirm_tx_landed(sig):
                return True
        except Exception:
            pass
        time.sleep(delay)
    return None


def fetch_tx_json(sig: str, attempts: int = 6, delay: float = 1.5):
    """Fetch a confirmed transaction as jsonParsed JSON via RPC (supports v0/v1 txs)."""
    for _ in range(attempts):
        try:
            resp = requests.post(
                RPC_URL,
                json={
                    "jsonrpc": "2.0", "id": 1, "method": "getTransaction",
                    "params": [sig, {"encoding": "jsonParsed", "commitment": "confirmed",
                                     "maxSupportedTransactionVersion": 1}],
                },
                timeout=10,
            )
            res = resp.json().get("result")
            if res:
                return res
        except Exception as e:
            print(f"[tx] getTransaction failed: {e}")
        time.sleep(delay)
    return None


def wallet_sol_delta(tx_json, owner_str):
    """Lamport change of the wallet in this transaction (includes fees/rent)."""
    try:
        keys = tx_json["transaction"]["message"]["accountKeys"]
        idx = None
        for i, k in enumerate(keys):
            pk = k.get("pubkey") if isinstance(k, dict) else k
            if pk == owner_str:
                idx = i
                break
        if idx is None:
            return None
        meta = tx_json["meta"]
        return int(meta["postBalances"][idx]) - int(meta["preBalances"][idx])
    except Exception:
        return None


def wallet_token_delta_raw(tx_json, mint, owner_str):
    """Raw token balance change for (mint, owner) in this transaction, plus decimals."""
    try:
        meta = tx_json["meta"]
        pre = 0
        post = 0
        decimals = None
        for b in meta.get("preTokenBalances") or []:
            if b.get("mint") == mint and b.get("owner") == owner_str:
                pre += int(b["uiTokenAmount"]["amount"])
                decimals = int(b["uiTokenAmount"]["decimals"])
        for b in meta.get("postTokenBalances") or []:
            if b.get("mint") == mint and b.get("owner") == owner_str:
                post += int(b["uiTokenAmount"]["amount"])
                decimals = int(b["uiTokenAmount"]["decimals"])
        return post - pre, decimals
    except Exception:
        return None, None


def sell_slippage_for_attempt(attempt: int, reason: str = "") -> int:
    """Slippage (bps) for a 0-based sell attempt; widens modestly per retry, capped."""
    # Bot E joins simultaneous exit reasons with "+", e.g. "drawdown+from_entry_stop".
    reasons = {part.strip() for part in str(reason or "").split("+")}
    if reasons & URGENT_SELL_REASONS:
        start = min(max(SLIPPAGE_BPS, SELL_URGENT_SLIPPAGE_BPS), SELL_MAX_SLIPPAGE_BPS)
        bps = start + max(0, int(attempt)) * SELL_RETRY_SLIPPAGE_STEP_BPS
        return int(min(bps, SELL_MAX_SLIPPAGE_BPS))
    bps = SLIPPAGE_BPS + max(0, int(attempt)) * SELL_RETRY_SLIPPAGE_STEP_BPS
    cap = max(SLIPPAGE_BPS, SELL_MAX_SLIPPAGE_BPS)
    return int(min(bps, cap))


def get_token_balance_checked(mint: str, owner: str):
    """
    Like get_token_balance_raw_safe, but distinguishes an RPC failure from a
    genuine zero balance. Returns (raw_amount, ok). ok=False means the read failed.
    """
    try:
        owner_pk = Pubkey.from_string(owner)
        mint_pk = Pubkey.from_string(mint)
        resp = sol_client.get_token_accounts_by_owner(
            owner_pk,
            TokenAccountOpts(mint=mint_pk, encoding="jsonParsed")
        )
        if isinstance(resp, dict):
            if resp.get("error"):
                return 0, False
            result = resp.get("result")
            if result is None:
                return 0, False
            accounts = result.get("value", []) or []
        else:
            accounts = getattr(resp, "value", None)
            if accounts is None:
                return 0, False

        total = 0
        for acc in accounts:
            try:
                if isinstance(acc, dict):
                    parsed = acc["account"]["data"]["parsed"]
                else:
                    parsed = acc.account.data.parsed
                total += int(parsed["info"]["tokenAmount"]["amount"])
            except Exception:
                continue
        return total, True
    except Exception as e:
        print(f"[balance] RPC failed: {e}")
        return 0, False


def signature_status_once(sig: str):
    """Single status check: True (landed ok), False (landed with error), None (unknown/not found)."""
    try:
        resp = sol_client.get_signature_statuses([str(sig)], search_transaction_history=True)
        if isinstance(resp, dict):
            vals = ((resp.get("result") or {}).get("value")) or [None]
            val = vals[0]
            if val is None:
                return None
            if val.get("err") is not None:
                return False
            status = str(val.get("confirmationStatus") or "").lower()
            return True if status in ("confirmed", "finalized") else None
        val = resp.value[0] if getattr(resp, "value", None) else None
        if val is None:
            return None
        if val.err is not None:
            return False
        status = str(getattr(val, "confirmation_status", "") or "").lower()
        return True if ("confirmed" in status or "finalized" in status) else None
    except Exception as e:
        print(f"[confirm] RPC status check failed: {e}")
        return None


def find_position_for_mint(positions: List[Dict[str, Any]], mint: str) -> Dict[str, Any] | None:
    for p in positions:
        if p.get("mint") == mint:
            return p
    return None


def remove_position_locked(mint: str) -> bool:
    """
    Remove the position for mint from QUEUE_POSITIONS under the cross-process
    positions lock (re-reading the list inside the lock so a concurrent Bot C
    write is not lost). This is the same locked removal a normal FULL_EXIT uses.
    Returns True if an entry for the mint was present and removed.
    """
    with positions_lock():
        positions = load_open_positions()
        kept = [p for p in positions if p.get("mint") != mint]
        removed = len(kept) != len(positions)
        if removed:
            save_open_positions(kept)
    return removed


def cleanup_zero_balance_position(mint: str, symbol: str, action: str, context: str) -> bool:
    """
    If the on-chain token balance for mint is GENUINELY 0 (the RPC lookup
    succeeded), remove the stale position from QUEUE_POSITIONS.
    An RPC error / failed lookup is never treated as a 0 balance.
    Returns True only when the balance was confirmed 0 (position cleaned up).
    """
    bal, ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))
    if not ok:
        print(f"[Bot F] ⚠️ Could not verify on-chain balance for {symbol} ({context}) — RPC error; not treating as 0")
        return False
    if bal > 0:
        return False
    removed = remove_position_locked(mint)
    print(
        f"[Bot F] 🧹 On-chain token balance for {symbol} ({mint}) is already 0 ({context}) — "
        f"sell already landed on-chain or tokens already gone; stale position "
        f"{'removed from' if removed else 'not present in'} {POSITIONS_KEY} (action={action})"
    )
    logger.info(
        f"[SELL_ZERO_BALANCE_CLEANUP] {symbol} | mint={mint} | action={action} | context={context} | "
        f"onchain_raw=0 | position_removed={removed}"
    )
    return True



def get_token_balance_raw_safe(mint: str, owner: str) -> int:
    """
    Reliable token balance reader for the current server environment.
    Forces jsonParsed encoding and handles both dict / object responses.
    """
    try:
        owner_pk = Pubkey.from_string(owner)
        mint_pk  = Pubkey.from_string(mint)

        resp = sol_client.get_token_accounts_by_owner(
            owner_pk,
            TokenAccountOpts(mint=mint_pk, encoding="jsonParsed")
        )

        # Handle both raw dict and object-style responses
        if isinstance(resp, dict):
            accounts = resp.get("result", {}).get("value", []) or []
        else:
            accounts = getattr(resp, "value", []) or []

        total = 0
        for acc in accounts:
            try:
                if isinstance(acc, dict):
                    parsed = acc["account"]["data"]["parsed"]
                else:
                    parsed = acc.account.data.parsed

                amt = int(parsed["info"]["tokenAmount"]["amount"])
                total += amt
            except Exception:
                continue

        return total

    except Exception as e:
        print(f"[balance] RPC failed: {e}")
        return 0



# ---------------------------------------
# Logging
# ---------------------------------------

def log_execute_this_sell(symbol, mint, amount_in, quote, action, reason):
    print("\n========== Execute This Sell ==========")
    print(f"Token: {symbol} ({mint})")
    print(f"Exit Action: {action}")
    print(f"Reason: {reason}")
    print(f"Token Amount In: {amount_in}")
    print(f"Route Out Amount: {int(quote.get('outAmount', 0))}")
#    print(f"Price Impact: {quote.get('priceImpactPct', 0):.4f}")
    print("=======================================\n")


# ---------------------------------------
# Main loop
# ---------------------------------------

def run_seller():
    print("[Bot F] Seller worker started")
    print(f"[Bot F] config: slippage={SLIPPAGE_BPS} bps "
          f"sell_retry_delay={SELL_RETRY_DELAY_SECONDS:g}s "
          f"sell_urgent_slippage={SELL_URGENT_SLIPPAGE_BPS} bps "
          f"(urgent first attempt={sell_slippage_for_attempt(0, 'lp_rug_pull')} bps; "
          f"reasons={','.join(sorted(URGENT_SELL_REASONS))}) "
          f"sell_max_slippage={SELL_MAX_SLIPPAGE_BPS} bps")

    while True:

        try:
            queue_name, raw = r.brpop(QUEUE_SELL, timeout=30)
        except redis.exceptions.TimeoutError:
            print("[Bot F] Redis timeout — reconnecting…")
            time.sleep(1)
            continue

        if raw is None:
            continue  # no message, loop again

        msg = json.loads(raw)

        mint = msg["mint"]
        symbol = msg.get("symbol", "UNKNOWN")
        action = msg.get("action", "FULL_EXIT")
        reason = msg.get("reason", "")

        print(f"\n[Bot F] → Received SELL signal: {symbol} ({mint}) action={action}")

        positions = load_open_positions()
        pos = find_position_for_mint(positions, mint)

        if not pos:
            print(f"[Bot F] No open position found for {symbol} ({mint}), skipping")
            continue
        pos = dict(pos)


        current_amount = int(pos.get("amount_out") or pos.get("amount_in") or 0)
        if current_amount <= 0:
            print(f"[Bot F] Position for {symbol} has zero amount_out, skipping")
            continue

        if action == "FULL_EXIT":
            amount_to_sell = current_amount
        elif action == "PARTIAL_EXIT":
            amount_to_sell = max(1, int(current_amount * PARTIAL_EXIT_FRACTION))
        else:
            print(f"[Bot F] Unknown action {action}, skipping")
            continue


        # ----------------------------------------------------
        # On-chain balance detection (RPC first, Helius fallback)
        # ----------------------------------------------------
        onchain_raw, onchain_ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))

        if not onchain_ok:
            print(f"[Bot F] ⚠️ Could not read on-chain balance for {symbol} (RPC error) — cannot sell now. Keeping position open.")
            logger.warning(
                f"[SELL_ABORT_BALANCE_RPC_ERROR] {symbol} | mint={mint} | "
                f"recorded_raw={current_amount} | action={action}"
            )
            continue

        if onchain_raw <= 0:
            # Genuine zero balance (lookup succeeded): the tokens are already gone
            # (e.g. an earlier sell landed). Remove the stale position instead of
            # leaving a dead entry in QUEUE_POSITIONS.
            removed = remove_position_locked(mint)
            print(
                f"[Bot F] 🧹 On-chain token balance is already 0 for {symbol} ({mint}) — cannot sell; "
                f"stale position {'removed from' if removed else 'not present in'} {POSITIONS_KEY} (action={action})"
            )
            logger.info(
                f"[SELL_ZERO_BALANCE_CLEANUP] {symbol} | mint={mint} | action={action} | context=initial_check | "
                f"recorded_raw={current_amount} | onchain_raw=0 | position_removed={removed}"
            )
            continue

        # ----------------------------------------------------
        # FULL_EXIT → trust on-chain balance completely
        # PARTIAL_EXIT → clamp to on-chain balance if needed
        # ----------------------------------------------------
        if action == "FULL_EXIT":
            amount_to_sell = onchain_raw

        elif action == "PARTIAL_EXIT":
            # already computed earlier, now clamp if needed
            if amount_to_sell > onchain_raw:
                print(
                    f"[Bot F] ⚠️ Recorded amount ({amount_to_sell}) exceeds on-chain balance "
                    f"({onchain_raw}). Clamping sell size."
                )
                logger.warning(
                    f"[SELL_CLAMP] {symbol} | mint={mint} | "
                    f"recorded_raw={current_amount} | onchain_raw={onchain_raw} | "
                    f"clamped_to={onchain_raw}"
                )
                amount_to_sell = onchain_raw


        # Market data snapshot at execution time (informational only)
        try:
            md = fetch_market_overview(mint) or {}
        except Exception as e:
            print(f"[Bot F] Market overview unavailable for {symbol}: {e}")
            md = {}
        price = md.get("price")
        liquidity = md.get("liquidity")
        v1m = md.get("v1m")
        v5m = md.get("v5m")
        trade1m = md.get("trade1m")
        trade5m = md.get("trade5m")

        # ----------------------------------------------------
        # Sell with automatic retries.
        # The position stays in QUEUE_POSITIONS until a sell is confirmed
        # on-chain (or the on-chain balance is confirmed to be 0 after a
        # submitted tx). Each retry re-checks the on-chain balance and
        # fetches a fresh Jupiter quote.
        # ----------------------------------------------------
        total_attempts = SELL_MAX_RETRIES + 1
        submitted_sigs = []      # signatures of txs we managed to send
        sold = False
        sold_sig = None
        already_gone = False     # balance confirmed 0 after a submitted tx (late landing)
        zero_cleaned = False     # position already removed because on-chain balance was confirmed 0
        last_error = None
        balance_before = onchain_raw

        for attempt in range(total_attempts):
            attempt_no = attempt + 1
            if attempt > 0:
                print(
                    f"[Bot F] 🔁 Retry {attempt}/{SELL_MAX_RETRIES} for {symbol} ({mint}) "
                    f"in {SELL_RETRY_DELAY_SECONDS}s — last error: {last_error}"
                )
                time.sleep(SELL_RETRY_DELAY_SECONDS)

                # Did an earlier submitted tx land late?
                late_ok = None
                for prev_sig in submitted_sigs:
                    st = signature_status_once(prev_sig)
                    if st is True:
                        late_ok = prev_sig
                        break

                bal_now, bal_ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))
                if not bal_ok:
                    last_error = "on-chain balance check failed (RPC)"
                    print(f"[Bot F] ⚠️ Could not read on-chain balance for {symbol} before retry — will retry")
                    continue

                if late_ok is not None:
                    print(f"[Bot F] ✅ Earlier sell tx {late_ok} for {symbol} confirmed late — treating as executed")
                    sold = True
                    sold_sig = late_ok
                    break

                if bal_now <= 0:
                    if submitted_sigs:
                        print(
                            f"[Bot F] ✅ On-chain balance for {symbol} is now 0 after a submitted sell tx "
                            f"— treating the sell as already filled"
                        )
                        already_gone = True
                        sold = True
                        sold_sig = submitted_sigs[-1]
                    else:
                        # No signature was recorded, but the balance is genuinely 0:
                        # an earlier attempt landed anyway (or the tokens are gone).
                        print(
                            f"[Bot F] ✅ On-chain balance for {symbol} is now 0 before retry "
                            f"(no signature was recorded for the earlier attempt) — treating the position as already sold"
                        )
                        already_gone = True
                        sold = True
                        sold_sig = None
                    break

                if action == "PARTIAL_EXIT" and submitted_sigs and bal_now < balance_before:
                    print(
                        f"[Bot F] ✅ Partial sell for {symbol} appears filled late "
                        f"(balance {balance_before} -> {bal_now}) — treating as executed"
                    )
                    sold = True
                    sold_sig = submitted_sigs[-1]
                    onchain_raw = balance_before
                    break

                # Re-size from the fresh on-chain balance.
                balance_before = bal_now
                onchain_raw = bal_now
                if action == "FULL_EXIT":
                    amount_to_sell = bal_now
                elif amount_to_sell > bal_now:
                    amount_to_sell = bal_now

            slippage_bps = sell_slippage_for_attempt(attempt, reason)
            print(f"[Bot F] Sell attempt {attempt_no}/{total_attempts} for {symbol} — amount={amount_to_sell}, slippage={slippage_bps} bps")

            # --- fresh quote ---
            try:
                quote = get_jupiter_quote(
                    input_mint=mint,
                    output_mint=BASE_MINT,
                    amount_in=amount_to_sell,
                    slippage_bps=slippage_bps,
                )
            except requests.exceptions.HTTPError as e:
                status = getattr(e.response, "status_code", None)
                last_error = f"Jupiter quote HTTP {status}"
                print(f"[Bot F] Failed to get Jupiter quote for {symbol} (attempt {attempt_no}): {e}")
                continue
            except Exception as e:
                last_error = f"Jupiter quote error: {e}"
                print(f"[Bot F] Failed to get Jupiter quote for {symbol} (attempt {attempt_no}): {e}")
                continue

            out_raw = quote.get("outAmount", "0")
            try:
                sol_out_est = int(out_raw) / 1e9
            except (ValueError, TypeError):
                sol_out_est = float(out_raw) / 1e9

            sol_in = float(pos.get("sol_in", 0.0))
            pnl_sol_est = sol_out_est - sol_in

            log_execute_this_sell(symbol, mint, amount_to_sell, quote, action, reason)

            print(
                f"[Bot F] On-chain balance check → recorded={current_amount}, "
                f"onchain={onchain_raw}, selling={amount_to_sell}"
            )

            logger.info(
                f"[EXEC_SELL] {symbol} | mint={mint} | price={price} | "
                f"recorded_raw={current_amount} | onchain_raw={onchain_raw} | "
                f"amount_to_sell={amount_to_sell} | action={action} | attempt={attempt_no}/{total_attempts} | "
                f"slippage_bps={slippage_bps} | "
                f"sol_in={sol_in:.8f} | sol_out_est={sol_out_est:.8f} | "
                f"pnl_sol_est={pnl_sol_est:.8f} | liquidity={liquidity} | "
                f"vol_1m={v1m} | vol_5m={v5m} | trades_1m={trade1m} | "
                f"trades_5m={trade5m} | reason={reason}"
            )

            # --- build swap tx ---
            try:
                swap_tx_b64 = get_jupiter_swap_tx(quote, OWNER_PUBKEY)
            except Exception as e:
                last_error = f"Jupiter swap build error: {e}"
                print(f"[Bot F] Failed to get Jupiter swap tx for {symbol} (attempt {attempt_no}): {e}")
                continue

            # --- sign & send ---
            try:
                sig = send_signed_tx(swap_tx_b64, kp)
            except Exception as e:
                sig = None
                print(f"[Bot F] Failed to send swap tx for {symbol} (attempt {attempt_no}): {e}")

            if not sig:
                last_error = "send failed / no signature returned"
                print(f"[Bot F] ❌ Sell FAILED for {symbol} (attempt {attempt_no}) — no signature returned & not updating position")
                # The tx may still have landed despite no signature being returned.
                # Only a successful lookup showing a genuine 0 balance counts.
                if cleanup_zero_balance_position(mint, symbol, action, f"after attempt {attempt_no}: no signature returned"):
                    already_gone = True
                    sold = True
                    sold_sig = submitted_sigs[-1] if submitted_sigs else None
                    zero_cleaned = True
                    break
                continue

            submitted_sigs.append(sig)
            time.sleep(3)

            confirmed = confirm_tx_ok(sig)
            if confirmed is None:
                after_raw, after_ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))
                if after_ok and after_raw < balance_before:
                    print(f"[Bot F] ⚠️ Sell status unknown for tx {sig}, but token balance dropped "
                          f"{balance_before} -> {after_raw} — treating as executed")
                    confirmed = True
            if confirmed is not True:
                state = "FAILED on-chain" if confirmed is False else "NOT confirmed (status unknown)"
                last_error = f"tx {sig} {state}"
                print(f"[Bot F] ❌ Sell {state} — tx {sig} (attempt {attempt_no}) — not updating position")
                if cleanup_zero_balance_position(mint, symbol, action, f"after attempt {attempt_no}: tx {state}"):
                    already_gone = True
                    sold = True
                    sold_sig = sig
                    zero_cleaned = True
                    break
                continue

            sold = True
            sold_sig = sig
            break

        if not sold:
            # Before giving up: if the on-chain balance is genuinely 0, the tokens
            # are gone — remove the stale position instead of keeping it.
            if cleanup_zero_balance_position(mint, symbol, action, "after final attempt, before giving up"):
                already_gone = True
                sold = True
                sold_sig = submitted_sigs[-1] if submitted_sigs else None
                zero_cleaned = True

        if not sold:
            # Retry limit exhausted and tokens still held (or balance unreadable):
            # keep the position and say so loudly.
            held_raw, held_ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))
            held_txt = str(held_raw) if held_ok else "unknown (RPC error)"
            print(
                f"[Bot F] 🛑 SELL GAVE UP for {symbol} ({mint}) after {total_attempts} attempt(s) "
                f"(1 initial + up to {SELL_MAX_RETRIES} retries). Last error: {last_error}. "
                f"On-chain balance: {held_txt}. Position KEPT in {POSITIONS_KEY} — manual action may be required."
            )
            logger.error(
                f"[SELL_GAVE_UP] {symbol} | mint={mint} | action={action} | attempts={total_attempts} | "
                f"submitted_txs={','.join(submitted_sigs) or 'none'} | last_error={last_error} | "
                f"onchain_raw={held_txt} | position_kept=True"
            )
            continue

        sig = sold_sig
        if already_gone:
            print(f"[Bot F] ✅ Sell treated as filled for {symbol} (balance 0 on-chain) — updating position")
            logger.info(
                f"[EXEC_SELL_LATE_FILL] {symbol} | mint={mint} | tx={sig} | action={action}"
            )
        else:
            sell_tx_json = fetch_tx_json(sig) if sig else None
            sell_sol_delta = wallet_sol_delta(sell_tx_json, str(OWNER_PUBKEY)) if sell_tx_json else None
            if sell_sol_delta is not None:
                print(f"[Bot F] Wallet SOL change for sell tx: {sell_sol_delta / 1e9:.9f} SOL (incl. fees/rent)")

            print(f"[Bot F] ✅ Sell executed for {symbol} — tx sig: {sig} & confirmed on-chain — updating position")

            logger.info(
                f"[EXEC_SELL_CONFIRMED] {symbol} | mint={mint} | tx={sig} | "
                f"price={price} | amount_sold={amount_to_sell} | action={action}"
            )

        if zero_cleaned:
            # Position was already removed from QUEUE_POSITIONS by the zero-balance cleanup.
            print(f"[Bot F] Position closed for {symbol} ({mint}) ✅ On-chain balance 0 — stale entry already removed")
            time.sleep(0.2)
            continue

        if action == "FULL_EXIT" or already_gone:
            # ----------------------------------------------------
            # FULL_EXIT → always close the position (locked removal)
            # ----------------------------------------------------
            remove_position_locked(mint)
            print(f"[Bot F] Position closed for {symbol} ({mint}) ✅ Sell confirmed on-chain")
            time.sleep(0.2)
            continue

        # Re-read positions under the lock so a concurrent Bot C write is not lost.
        with positions_lock():
            positions = load_open_positions()
            fresh = find_position_for_mint(positions, mint)
            if fresh is not None:
                pos = fresh

            # PARTIAL_EXIT → update remaining based on on-chain balance
            remaining = onchain_raw - amount_to_sell
            post_raw, post_ok = get_token_balance_checked(mint, str(OWNER_PUBKEY))
            if post_ok:
                remaining = post_raw
            if remaining <= 0:
                positions = [p for p in positions if p.get("mint") != mint]
                print(f"[Bot F] Position closed for {symbol} ({mint})")
            else:
                pos["amount_out"] = remaining
                for i, p in enumerate(positions):
                    if p.get("mint") == mint:
                        positions[i] = pos
                        break
                print(f"[Bot F] Position reduced for {symbol} ({mint}) → remaining: {remaining}")

            save_open_positions(positions)
        time.sleep(0.2)


if __name__ == "__main__":
    run_seller()
