# bots/bot_c_buyer.py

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
from typing import List, Union, Any, Optional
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
from solders.signature import Signature as SoldersSignature
from solders.address_lookup_table_account import AddressLookupTableAccount
from spl.token.instructions import get_associated_token_address
from spl.token.instructions import close_account, CloseAccountParams
from spl.token.instructions import create_associated_token_account as spl_create_ata
from spl.token._layouts import MINT_LAYOUT
from spl.token.constants import TOKEN_PROGRAM_ID
from solana.publickey import PublicKey
from dotenv import load_dotenv
load_dotenv()
from shared.utils import fetch_wallet_velocity, fetch_market_overview, confirm_tx_landed

# ---------------------------------------
# ENV / CONFIG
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

sys.stdout.reconfigure(encoding='utf-8')
sys.stderr.reconfigure(encoding='utf-8')

# Base token (what you spend) and output token (what you buy)
BASE_MINT = os.getenv("BASE_MINT", "So11111111111111111111111111111111111111112")  # SOL
SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "10000"))  # Was 50%, increased to 100%
ONLY_DIRECT_ROUTES = os.getenv("BOT_C_ONLY_DIRECT_ROUTES", "1").strip().lower() not in ("0", "false", "no", "off")

# Wallet
PRIVATE_KEY = os.getenv("SOLANA_PRIVATE_KEY")  # base58 or seed phrase export
if not PRIVATE_KEY:
    raise RuntimeError("SOLANA_PRIVATE_KEY env var is required for Bot C")
wallet_address = os.getenv("WALLET_ADDRESS")

kp = Keypair.from_base58_string(PRIVATE_KEY)
OWNER_PUBKEY = kp.pubkey()

QUEUE_IN = "QUEUE_BUY"
QUEUE_POSITIONS = "QUEUE_POSITIONS"

# Hard cap on SOL spent per buy. BUY_SIZE_SOL may lower this but can never raise it.
MAX_BUY_SOL = 0.01
MAX_BUY_LAMPORTS = 10_000_000


def resolve_buy_lamports():
    raw = os.getenv("BUY_SIZE_SOL", "0.01")
    try:
        sol = float(raw)
    except Exception:
        print(f"[Bot C] BUY_SIZE_SOL={raw!r} is not a number; using {MAX_BUY_SOL} SOL")
        sol = MAX_BUY_SOL
    if not (sol > 0):
        print(f"[Bot C] BUY_SIZE_SOL={sol} is not positive; using {MAX_BUY_SOL} SOL")
        sol = MAX_BUY_SOL
    lamports = int(sol * 1e9)
    if lamports > MAX_BUY_LAMPORTS:
        print(f"[Bot C] BUY_SIZE_SOL={sol} exceeds hard cap {MAX_BUY_SOL} SOL; clamping to cap")
        lamports = MAX_BUY_LAMPORTS
    return max(1, lamports)

sol_client = Client(RPC_URL)

# -------------------------
# Logging Setup
# -------------------------
logger = logging.getLogger("trade_logger")
logger.setLevel(logging.INFO)

handler = RotatingFileHandler(
    "trade_activity.log",
    maxBytes=5_000_000,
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

def load_wallet():
    key = os.getenv("SOLANA_PRIVATE_KEY")
    if not key:
        raise ValueError("Missing SOLANA_PRIVATE_KEY in environment")

    decoded = base58.b58decode(key)
    return Keypair.from_bytes(decoded)


def get_wallet_balance(pubkey, client):
    try:
        response = client.get_balance(pubkey)
        lamports = response.value
        sol = lamports / 1e9
        return sol
    except Exception as e:
        logger.warning(f"Failed to fetch wallet balance: {e}")
        return None


def setup_wallet():
    wallet = load_wallet()
    client = Client("https://api.mainnet-beta.solana.com")
    sol_balance = get_wallet_balance(wallet.pubkey(), client)
    # fetch_sol_price() omitted in this snippet; keep your existing implementation

    return wallet, client, sol_balance


def get_ata(owner_pubkey: str, mint: str, program_id: Pubkey = TOKEN_PROGRAM_ID) -> Pubkey:
    owner = Pubkey.from_string(owner_pubkey)
    mint_pk = Pubkey.from_string(mint)

    # Token‑2022 ATA derivation (manual PDA)
    if program_id == TOKEN_2022_PROGRAM_ID:
        ata, _ = Pubkey.find_program_address(
            [b"ata", owner.to_bytes(), mint_pk.to_bytes()],
            TOKEN_2022_PROGRAM_ID
        )
        return ata

    # Legacy SPL ATA (supported by spl.token version)
    return get_associated_token_address(owner, mint_pk)


def get_jupiter_quote(input_mint: str, output_mint: str, amount_in: int, slippage_bps: int):
    url = JUPITER_QUOTE_URL

    params = {
        "inputMint": input_mint,
        "outputMint": output_mint,
        "amount": int(amount_in),
        "slippageBps": slippage_bps,
        "swapMode": "ExactIn",
        "restrictIntermediateTokens": "true"
    }
    if ONLY_DIRECT_ROUTES:
        params["onlyDirectRoutes"] = "true"

    headers = {
        "x-api-key": JUPITER_API_KEY
    }

    resp = requests.get(url, params=params, headers=headers, timeout=10)

    if resp.status_code == 401:
        raise RuntimeError("Jupiter API key rejected (401 Unauthorized)")

    if not resp.ok:
        raise RuntimeError(f"Jupiter quote failed: {resp.status_code} — {resp.text}")

    quote_json = resp.json()

    if "routePlan" not in quote_json or not quote_json["routePlan"]:
        raise RuntimeError("No routePlan returned from Jupiter")

    return quote_json


def get_jupiter_swap_tx(quote, user_pubkey: Pubkey):
    route = quote
    output_mint = route.get("outputMint")
    if not output_mint:
        raise RuntimeError("Quote missing outputMint")

    existing_ata_address = str(
        get_ata(str(user_pubkey), output_mint)
    )

    payload = {
        "quoteResponse": route,
        "userPublicKey": str(user_pubkey),
        "wrapUnwrapSOL": True,
        "skipPreflight": False,
        "commitment": "processed",

        # Ultra-fast: disable dynamic features
        "dynamicComputeUnitLimit": False,
        "dynamicSlippage": False,

        # Let Jupiter choose best route without extra filtering
        "restrictIntermediateTokens": False,

        # No prioritization fee logic here (you can add static later)
        "prioritizationFeeLamports": None,

        # Exclude existing ATA to avoid extra account creation
        "excludeTokenAccounts": [existing_ata_address],
    }

    resp = requests.post(JUPITER_SWAP_URL, json=payload, timeout=5)
    resp.raise_for_status()
    data = resp.json()

    if "swapTransaction" not in data:
        raise RuntimeError("No swapTransaction in Jupiter response")

    return data["swapTransaction"]  # base64 tx


def send_signed_tx(base64_tx: str, keypair: Keypair):
    try:
        raw = b64decode(base64_tx)
        tx = VersionedTransaction.from_bytes(raw)
    except Exception as e:
        print(f"[Bot C] Failed to decode Jupiter transaction: {e}")
        return None

    try:
        signed_tx = VersionedTransaction(tx.message, [keypair])
    except Exception as e:
        print(f"[Bot C] Failed to sign Jupiter transaction: {e}")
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
            print(f"[Bot C] send_raw_transaction returned no signature: {resp}")
            return None

        return str(sig)

    except Exception as e:
        print(f"[Bot C] Failed to send signed transaction: {e}")
        return None


# ---------------------------------------
# Logging helpers
# ---------------------------------------

def log_execute_this_buy(symbol, mint, amount_base, quote, risk_score, risk_action, msg):
    print("\n========== Execute This Buy ==========")
    print(f"Token: {symbol} ({mint})")
    print(f"Base Spend: {amount_base / 1e9:.4f} SOL")
    print(f"Route Out Amount: {int(quote.get('outAmount', 0))}")
    print(f"Risk Score: {risk_score} | Risk Action: {risk_action}")
    print(f"Date: {datetime.now(timezone.utc).isoformat()}")
    print("======================================\n")


    # ----------------------------------------------------
    # Log the exact trigger values that Bot X sent
    # ----------------------------------------------------
    print("\n========== Pre-Buy Signal Snapshot (exact trigger) ==========")
    print(f"Mint: {mint}")
    print(f"Diff 2s:  {msg.get('diff_2s')}")
    print(f"Diff 3s:  {msg.get('diff_3s')}")
    print(f"Diff 5s:  {msg.get('diff_5s')}")
    print(f"Diff 7s:  {msg.get('diff_7s')}")
    print(f"Diff 10s: {msg.get('diff_10s')}")
    print(f"Diff 15s: {msg.get('diff_15s')}")
    print(f"Diff 30s: {msg.get('diff_30s')}")
    print(f"Sum 2s:   {msg.get('sum_2s')}")
    print(f"Sum 3s:   {msg.get('sum_3s')}")
    print(f"Sum 15s:  {msg.get('sum_15s')}")
    print(f"Sum 30s:  {msg.get('sum_30s')}")
    print(f"Buys last 5s: {msg.get('buys_last_5s')}")
    print(f"Flags → vol={msg.get('volume_signal')} "
          f"short={msg.get('short_signal')} "
          f"medium={msg.get('medium_signal')} "
          f"uniq={msg.get('unique_buyers_ok')} "
          f"price={msg.get('price_ok')} "
          f"rise={msg.get('rising_ok')} "
          f"dens={msg.get('density_ok')} "
          f"cd={msg.get('cooldown_ok')}")
    print(f"Date: {datetime.now(timezone.utc).isoformat()}")
    print("============================================================\n")





# ---------------------------------------
# Helpers
# ---------------------------------------

def get_token_decimals(mint: str) -> int:
    info = sol_client.get_token_supply(mint)
    return int(info["result"]["value"]["decimals"])


def build_position_record(
    symbol,
    mint,
    amount_in_lamports,
    amount_out_raw,
    decimals,
    sig,
    consensus_info,
    risk_score,
    risk_action,
):
    amount_in_sol = amount_in_lamports / 1e9
    tokens_ui = amount_out_raw / (10 ** decimals)

    return {
        "symbol": symbol,
        "mint": mint,
        "base_mint": BASE_MINT,
        "amount_in": amount_in_lamports,
        "amount_out": amount_out_raw,
        "decimals": decimals,
        "sol_in": amount_in_sol,
        "tokens_in": tokens_ui,
        "tx_sig": sig,
        "consensus_info": consensus_info,
        "risk_score": risk_score,
        "risk_action": risk_action,
        "timestamp": int(time.time()),
        "iso_time": datetime.now(timezone.utc).isoformat(),
    }

# ---------------------------------------------------------
# Shared helpers for reading/writing open positions
# ---------------------------------------------------------

def load_open_positions():
    positions = []
    raw_list = r.lrange(QUEUE_POSITIONS, 0, -1)
    for raw in raw_list:
        try:
            positions.append(json.loads(raw))
        except:
            pass
    return positions


def save_open_positions(positions):
    r.delete(QUEUE_POSITIONS)
    for p in positions:
        r.rpush(QUEUE_POSITIONS, json.dumps(p))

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
        sig_obj = str(sig)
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

# ---------------------------------------------------------
# Actual token amount from executed transaction
# ---------------------------------------------------------

def get_actual_token_delta(sig: str, mint: str, owner_str: str):
    """
    Fetch the confirmed transaction and compute the actual token amount
    received for (mint, owner).
    Returns (delta_raw, decimals).
    """

    # Convert signature
    try:
        sig_obj = str(sig)
    except Exception:
        sig_obj = sig

    # Fetch transaction
    try:
        tx = sol_client.get_transaction(sig_obj, encoding="jsonParsed")
    except Exception as e:
        raise RuntimeError(f"RPC get_transaction failed: {e}")

    if tx.value is None:
        return 0, 0

    meta = tx.value.meta
    if meta is None:
        return 0, 0

    pre = meta.pre_token_balances or []
    post = meta.post_token_balances or []

    pre_amt = 0
    post_amt = 0
    decimals = 0

    # Find pre-balance
    for b in pre:
        if b.mint == mint and b.owner == owner_str:
            pre_amt = int(b.ui_token_amount.amount)
            decimals = b.ui_token_amount.decimals

    # Find post-balance
    for b in post:
        if b.mint == mint and b.owner == owner_str:
            post_amt = int(b.ui_token_amount.amount)
            decimals = b.ui_token_amount.decimals

    delta_raw = post_amt - pre_amt
    return delta_raw, decimals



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




def fetch_latest_diff_snapshot(mint: str):
    """
    Fetch the most recent diff snapshot for a given mint from STREAM_DIFF_TICKS.
    Returns dict or None.
    """
    raw_list = r.lrange("STREAM_DIFF_TICKS", -200, -1)  # last 200 entries

    latest = None
    for raw in reversed(raw_list):
        try:
            snap = json.loads(raw)
        except:
            continue

        if snap.get("mint") == mint:
            latest = snap
            break

    return latest



# ---------------------------------------
# Main loop
# ---------------------------------------

def run_buyer():
    print("[Bot C] Buyer worker started")
    print(f"[Bot C] Buy size: {resolve_buy_lamports()} lamports "
          f"({resolve_buy_lamports() / 1e9:.4f} SOL); hard cap {MAX_BUY_LAMPORTS} lamports ({MAX_BUY_SOL} SOL) per buy; "
          f"slippage={SLIPPAGE_BPS} bps; only_direct_routes={'yes' if ONLY_DIRECT_ROUTES else 'no'}")

    while True:

        try:
            queue_name, raw = r.brpop(QUEUE_IN, timeout=30)
        except redis.exceptions.TimeoutError:
            print("[Bot C] Redis timeout — reconnecting…")
            time.sleep(1)
            continue

        if raw is None:
            continue  # no message, loop again

        msg = json.loads(raw)

        symbol = msg.get("symbol", "UNKNOWN")
        mint = msg["mint"]
        consensus_info = msg.get("consensus_info", "")
        risk_score_val = msg.get("risk_score", 0)
        risk_action = msg.get("risk_action", "OK")

        print(f"\n[Bot C] → Received BUY candidate: {symbol} ({mint})")

        if risk_action in ("HALT_BUYS", "SELL_100"):
            print(f"[Bot C] Skipping {symbol} due to risk_action={risk_action}")
            continue

        # Do not buy a mint that is already an open position (no doubling up).
        if any(p.get("mint") == mint for p in load_open_positions()):
            print(f"[Bot C] Skipping {symbol} ({mint}) — already an open position")
            continue

        amount_base_lamports = resolve_buy_lamports()
        amount_base_sol = amount_base_lamports / 1e9
        if amount_base_lamports > MAX_BUY_LAMPORTS:
            print(f"[Bot C] Refusing buy: {amount_base_lamports} lamports exceeds cap {MAX_BUY_LAMPORTS}")
            continue
        print(f"[Bot C] Buy size for this trade: {amount_base_lamports} lamports ({amount_base_sol:.4f} SOL)")

        balance_before_raw = get_token_balance_raw_safe(mint, str(OWNER_PUBKEY))

        # ----------------------------------------------------
        # Jupiter Quote
        # ----------------------------------------------------
        try:
            quote = get_jupiter_quote(
                input_mint=BASE_MINT,
                output_mint=mint,
                amount_in=amount_base_lamports,
                slippage_bps=SLIPPAGE_BPS,
            )
        except Exception as e:
            print(f"[Bot C] Failed to get Jupiter quote for {symbol}: {e}")
            continue

        # ----------------------------------------------------
        # Market Overview
        # ----------------------------------------------------
        md = fetch_market_overview(mint)

        price = md.get("price")
        liquidity = md.get("liquidity")
        v1m = md.get("v1m")
        v5m = md.get("v5m")
        trade1m = md.get("trade1m")
        trade5m = md.get("trade5m")

        logger.info(
            f"[EXEC_BUY] {symbol} | mint={mint} | "
            f"price={price} | spend_sol={amount_base_sol} | "
            f"time={datetime} | "
            f"liquidity={liquidity} | vol_1m={v1m} | vol_5m={v5m} | "
            f"trades_1m={trade1m} | trades_5m={trade5m} | "
            f"risk_score={risk_score_val} | risk_action={risk_action} | "
            f"consensus={consensus_info}"
        )

        log_execute_this_buy(
            symbol,
            mint,
            amount_base_lamports,
            quote,
            risk_score_val,
            risk_action,
            msg
        )

        # ----------------------------------------------------
        # Build Swap TX
        # ----------------------------------------------------
        try:
            swap_tx_b64 = get_jupiter_swap_tx(quote, OWNER_PUBKEY)
        except Exception as e:
            print(f"[Bot C] Failed to get Jupiter swap tx for {symbol}: {e}")
            continue

        # ----------------------------------------------------
        # Execute Swap
        # ----------------------------------------------------
        try:
            sig = send_signed_tx(swap_tx_b64, kp)
        except Exception as e:
            print(f"[Bot C] Failed to send swap tx for {symbol}: {e}")
            continue

        if not sig:
            print(f"[Bot C] Buy FAILED for {symbol} — not recording position")
            continue
 
        time.sleep(3)

        confirmed = confirm_tx_ok(sig)
        if confirmed is False:
            print(f"[Bot C] ❌ Buy FAILED on-chain — tx {sig} — not recording position")
            continue

        balance_after_raw = get_token_balance_raw_safe(mint, str(OWNER_PUBKEY))
        if confirmed is None:
            # Status unknown: only record if tokens actually arrived.
            if balance_after_raw > balance_before_raw:
                print(f"[Bot C] ⚠️ Buy status unknown for tx {sig}, but token balance increased — recording position")
            else:
                print(f"[Bot C] ❌ Buy NOT confirmed — tx {sig} — not recording position")
                continue
        else:
            print(f"[Bot C] ✅ Buy confirmed on-chain — tx {sig} — recording position")


        # ----------------------------------------------------
        # Fetch diff snapshot from Bot X
        # ----------------------------------------------------
        diff_snapshot = fetch_latest_diff_snapshot(mint)

        if diff_snapshot:
            print("\n========== Post-Buy Signal Snapshot ==========")
            print(f"Mint: {mint}")
            print(f"Diff 2s:  {diff_snapshot.get('diff_2s')}")
            print(f"Diff 3s:  {diff_snapshot.get('diff_3s')}")
            print(f"Diff 5s:  {diff_snapshot.get('diff_5s')}")
            print(f"Diff 7s:  {diff_snapshot.get('diff_7s')}")
            print(f"Diff 10s: {diff_snapshot.get('diff_10s')}")
            print(f"Date: {datetime.now(timezone.utc).isoformat()}")
            print("==========================================\n")
        else:
            print("[Bot C] No diff snapshot found for this mint")


        # ----------------------------------------------------
        # Token amount – read real on-chain balance
        # ----------------------------------------------------
        try:
            decimals = get_token_decimals(mint)
        except Exception:
            decimals = 6

        # Tokens actually received by THIS buy: prefer the transaction's own
        # token-balance delta, then the on-chain balance change, then the quote.
        tx_json = fetch_tx_json(sig)
        tx_delta, tx_decimals = wallet_token_delta_raw(tx_json, mint, str(OWNER_PUBKEY)) if tx_json else (None, None)
        if tx_decimals is not None:
            decimals = tx_decimals
        sol_delta_lamports = wallet_sol_delta(tx_json, str(OWNER_PUBKEY)) if tx_json else None

        if tx_delta is not None and tx_delta > 0:
            out_amount_raw = tx_delta
            print(f"[Bot C] Tokens received (tx delta): {out_amount_raw}")
        elif balance_after_raw > balance_before_raw:
            out_amount_raw = balance_after_raw - balance_before_raw
            print(f"[Bot C] Tokens received (balance change): {out_amount_raw}")
        else:
            out_amount_raw = int(quote.get("outAmount", 0))
            print(f"[Bot C] Using Jupiter quote as last resort: {out_amount_raw}")
        if sol_delta_lamports is not None:
            print(f"[Bot C] Wallet SOL change for buy tx: {sol_delta_lamports / 1e9:.9f} SOL (incl. fees/rent)")

        tokens_ui = out_amount_raw / (10 ** decimals)


        # ----------------------------------------------------
        # AGGREGATE MULTIPLE BUYS
        # ----------------------------------------------------
        with positions_lock():
            positions = load_open_positions()
            existing = None

            for p in positions:
                if p.get("mint") == mint:
                    existing = p
                    break

            if existing:
                existing["amount_in"] += amount_base_lamports
                existing["amount_out"] += out_amount_raw
                existing["sol_in"] += amount_base_sol
                existing["tokens_in"] += tokens_ui

                existing["timestamp"] = min(
                    existing.get("timestamp", int(time.time())),
                    int(time.time())
                )

                new_positions = [p for p in positions if p.get("mint") != mint]
                new_positions.append(existing)
                save_open_positions(new_positions)

                print(f"[Bot C] Aggregated BUY for {symbol}: now holding {existing['tokens_in']} tokens")

            else:
                position = build_position_record(
                    symbol=symbol,
                    mint=mint,
                    amount_in_lamports=amount_base_lamports,
                    amount_out_raw=out_amount_raw,
                    decimals=decimals,
                    sig=sig,
                    consensus_info=consensus_info,
                    risk_score=risk_score_val,
                    risk_action=risk_action,
                )

                # Attach diff snapshot
                position["diff_snapshot"] = diff_snapshot
                position["sol_delta_lamports"] = sol_delta_lamports
                tokens_ui_rec = position.get("tokens_in") or 0
                position["entry_price"] = (amount_base_sol / tokens_ui_rec) if tokens_ui_rec > 0 else None
                position["entry_ts"] = position["timestamp"]

                positions.append(position)
                save_open_positions(positions)

                print(f"[Bot C] New position recorded for {symbol}")

        time.sleep(0.2)


if __name__ == "__main__":
    run_buyer()
