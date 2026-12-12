from __future__ import annotations

from typing import Optional, Tuple
import pandas as pd
import config

from broker.base_client import AsyncRestBrokerClient, RestBrokerClient

def is_testnet_env() -> bool:
    return str(config.CHOSEN_API).upper() == "TESTNET"

def is_demo_env() -> bool:
    return str(config.CHOSEN_API).upper() == "DEMO"

def is_live_env() -> bool:
    return str(config.CHOSEN_API).upper() == "LIVE"

def get_api_keys_for_choice() -> Tuple[Optional[str], Optional[str], bool]:
    if is_testnet_env():
        api_key = config.TESTNET_API_KEY
        api_secret = config.TESTNET_API_SECRET
        return api_key, api_secret, True
    elif is_demo_env():
        api_key = config.BROKER_DEMO_API_KEY
        api_secret = config.BROKER_DEMO_API_SECRET
        return api_key, api_secret, False
    elif is_live_env():
        api_key = config.BROKER_API_KEY
        api_secret = config.BROKER_API_SECRET
        return api_key, api_secret, False
    else:
        raise Exception("CHOSEN_API must be one of: TESTNET, DEMO, LIVE!")

async def create_async_client() -> AsyncRestBrokerClient:
    api_key, api_secret, testnet = get_api_keys_for_choice()
    client = await AsyncRestBrokerClient.create(api_key, api_secret, testnet=testnet)
    return client

def create_sync_client() -> RestBrokerClient:
    api_key, api_secret, testnet = get_api_keys_for_choice()
    return RestBrokerClient(api_key, api_secret, testnet=testnet)

async def close_async_client(client: Optional[AsyncRestBrokerClient]):
    if client:
        try:
            await client.close()
        except Exception:
            pass

def close_sync_client(client: Optional[RestBrokerClient]):
    if client:
        try:
            client.close()  # type: ignore
        except Exception:
            pass

async def fetch_account_balances_async(client: Optional[AsyncRestBrokerClient]) -> pd.DataFrame:
    """
    Returns a DataFrame with columns: asset, free, locked, total.
    Uses API when client is provided; in DEMO, falls back to hardcoded balance.
    """
    if is_demo_env() or client is None or not hasattr(client, "get_account_snapshot"):
        balance = float(config.HARDCODED_DEMO_BALANCE)
        return pd.DataFrame([{
            "asset": "USD", "free": balance, "locked": 0.0, "total": balance
        }])

    try:
        acct = await client.get_account_snapshot()
        balances = acct.get("balances", []) or []
        rows = []
        for b in balances:
            try:
                free = float(b.get("free", 0) or 0)
                locked = float(b.get("locked", 0) or 0)
            except Exception:
                free, locked = 0.0, 0.0
            rows.append({
                "asset": b.get("asset"),
                "free": free,
                "locked": locked,
                "total": free + locked,
            })
        return pd.DataFrame(rows)
    except Exception:
        return pd.DataFrame(columns=["asset", "free", "locked", "total"])

async def fetch_quote_balance_async(client: Optional[AsyncRestBrokerClient]) -> dict:
    """
    Convenience helper: returns quote-currency (USD) balance dict {free, locked, total}.
    - DEMO: returns hardcoded demo balance.
    - TESTNET/LIVE: queries API (requires client).
    """
    if is_demo_env() or client is None or not hasattr(client, "get_account_snapshot"):
        total = float(config.HARDCODED_DEMO_BALANCE)
        return {"free": total, "locked": 0.0, "total": total}

    try:
        acct = await client.get_account_snapshot()
        usd = next((b for b in (acct.get("balances") or []) if b.get("asset") == "USD"), None)
        if not usd:
            return {"free": 0.0, "locked": 0.0, "total": 0.0}
        free = float(usd.get("free", 0) or 0)
        locked = float(usd.get("locked", 0) or 0)
        return {"free": free, "locked": locked, "total": free + locked}
    except Exception:
        return {"free": 0.0, "locked": 0.0, "total": 0.0}
