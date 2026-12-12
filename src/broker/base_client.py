# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
# src/broker/base_client.py
"""
Generic broker client abstraction.

Defines the interface every part of this system uses to talk to a trading
venue: fetching historical candles and 24h tickers, placing/cancelling
orders, reading account balances and open positions, and streaming live
prices. Concrete implementations wrap a venue's REST/WebSocket API; the
data-fetching, signal-generation, trading, and backtesting layers depend
only on this interface, never on a specific vendor SDK.

Two flavors are provided:
- `BrokerClient` / `RestBrokerClient`: a synchronous client (used by the
  batch data-fetching layer).
- `AsyncBrokerClient` / `AsyncRestBrokerClient`: an async client (used by
  the live signal/trading loop and the backtester's async data fetches).

Both concrete implementations read connection details from environment
variables (`BROKER_BASE_URL`, `BROKER_WS_URL`) with non-functional
placeholder defaults - there is no real broker wired up here. This is a
showcase of the trading architecture, not a production connector.
"""

from __future__ import annotations

import asyncio
import os
from abc import ABC, abstractmethod
from typing import Any, AsyncIterator, Callable, Dict, List, Optional

try:
    import requests
except ImportError:  # pragma: no cover - requests should normally be present
    requests = None  # type: ignore

try:
    import websockets
except ImportError:  # pragma: no cover - optional, only needed for live streaming
    websockets = None  # type: ignore


DEFAULT_BASE_URL = "https://api.your-broker.example.com"
DEFAULT_WS_URL = "wss://stream.your-broker.example.com"


class BrokerAPIError(Exception):
    """Raised when the broker API returns an error response or a request fails."""

    def __init__(self, message: str, status_code: Optional[int] = None, payload: Any = None):
        super().__init__(message)
        self.status_code = status_code
        self.payload = payload


# ═══════════════════════════════════════════════════════════════════════════════
# Synchronous interface (used by the batch market-data fetcher)
# ═══════════════════════════════════════════════════════════════════════════════

class BrokerClient(ABC):
    """Abstract interface for a trading venue's REST API (synchronous)."""

    @abstractmethod
    def ping(self) -> bool: ...

    @abstractmethod
    def get_candles(self, symbol: str, interval: str, start: Optional[int] = None,
                     end: Optional[int] = None, limit: Optional[int] = None) -> List[list]:
        """Returns raw candle rows: [open_time_ms, open, high, low, close, volume,
        close_time_ms, quote_volume, trade_count, taker_buy_base_volume,
        taker_buy_quote_volume, ignore]."""
        ...

    @abstractmethod
    def get_ticker_24h(self) -> List[dict]:
        """Returns 24h stats per symbol: [{"symbol", "last_price", "price_change_pct",
        "quote_volume"}, ...]."""
        ...

    @abstractmethod
    def get_account_balance(self, quote_ccy: str = "USD") -> float:
        ...

    @abstractmethod
    def get_open_positions(self) -> List[dict]:
        ...

    @abstractmethod
    def place_market_order(self, symbol: str, side: str, quantity: float,
                            reduce_only: bool = False) -> dict:
        ...

    @abstractmethod
    def cancel_order(self, symbol: str, order_id: str) -> dict:
        ...

    @abstractmethod
    def set_leverage(self, symbol: str, leverage: float) -> None:
        ...

    @abstractmethod
    def get_instrument_filters(self, symbol: str) -> dict:
        """Returns {"step_size", "min_qty", "tick_size", "min_notional"}."""
        ...

    @abstractmethod
    def stream_prices(self, symbols: List[str], on_update: Callable[[dict], None]) -> Any:
        ...

    def close(self) -> None:
        pass


class RestBrokerClient(BrokerClient):
    """
    Generic REST implementation of `BrokerClient`, built on plain `requests`.

    Reads connection details from `BROKER_BASE_URL` (falls back to a
    placeholder, non-functional URL). This client is a structural stand-in
    for whatever real venue API a deployment points it at - it is not wired
    to any specific vendor.
    """

    def __init__(self, api_key: Optional[str] = None, api_secret: Optional[str] = None,
                 base_url: Optional[str] = None, testnet: bool = False):
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.base_url = (base_url or os.environ.get("BROKER_BASE_URL", DEFAULT_BASE_URL)).rstrip("/")
        self._session = requests.Session() if requests else None

    def _request(self, method: str, path: str, params: Optional[dict] = None) -> Any:
        if self._session is None:
            raise BrokerAPIError("The 'requests' package is not installed.")
        headers = {"X-API-Key": self.api_key} if self.api_key else {}
        try:
            resp = self._session.request(
                method, f"{self.base_url}{path}", params=params, headers=headers, timeout=15
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            raise BrokerAPIError(f"Broker request failed: {e}") from e

    def ping(self) -> bool:
        try:
            self._request("GET", "/v1/ping")
            return True
        except BrokerAPIError:
            return False

    def get_candles(self, symbol: str, interval: str, start: Optional[int] = None,
                     end: Optional[int] = None, limit: Optional[int] = None) -> List[list]:
        params: Dict[str, Any] = {"symbol": symbol, "interval": interval}
        if start is not None:
            params["start"] = start
        if end is not None:
            params["end"] = end
        if limit is not None:
            params["limit"] = limit
        return self._request("GET", "/v1/candles", params=params) or []

    def get_ticker_24h(self) -> List[dict]:
        return self._request("GET", "/v1/tickers/24h") or []

    def get_account_balance(self, quote_ccy: str = "USD") -> float:
        data = self._request("GET", "/v1/account/balance", params={"quote_ccy": quote_ccy})
        return float((data or {}).get("total", 0.0))

    def get_open_positions(self) -> List[dict]:
        return self._request("GET", "/v1/positions") or []

    def place_market_order(self, symbol: str, side: str, quantity: float,
                            reduce_only: bool = False) -> dict:
        return self._request("POST", "/v1/orders", params={
            "symbol": symbol, "side": side, "type": "MARKET",
            "quantity": quantity, "reduce_only": reduce_only,
        })

    def cancel_order(self, symbol: str, order_id: str) -> dict:
        return self._request("DELETE", f"/v1/orders/{order_id}", params={"symbol": symbol})

    def set_leverage(self, symbol: str, leverage: float) -> None:
        self._request("POST", "/v1/leverage", params={"symbol": symbol, "leverage": leverage})

    def get_instrument_filters(self, symbol: str) -> dict:
        data = self._request("GET", "/v1/instruments/filters", params={"symbol": symbol}) or {}
        return {
            "step_size": data.get("step_size", "0.00000001"),
            "min_qty": data.get("min_qty", "0"),
            "tick_size": data.get("tick_size", "0.00000001"),
            "min_notional": data.get("min_notional", "0"),
        }

    def stream_prices(self, symbols: List[str], on_update: Callable[[dict], None]) -> Any:
        raise NotImplementedError("Use AsyncBrokerClient.stream_candles for live streaming.")

    def close(self) -> None:
        if self._session:
            try:
                self._session.close()
            except Exception:
                pass


# ═══════════════════════════════════════════════════════════════════════════════
# Async interface (used by the live signal/trading loop and async backtests)
# ═══════════════════════════════════════════════════════════════════════════════

class AsyncBrokerClient(ABC):
    """Abstract interface for a trading venue's REST/WebSocket API (async)."""

    @classmethod
    @abstractmethod
    async def create(cls, api_key: Optional[str] = None, api_secret: Optional[str] = None,
                      testnet: bool = False) -> "AsyncBrokerClient":
        ...

    @abstractmethod
    async def close(self) -> None:
        ...

    @abstractmethod
    async def get_account_snapshot(self) -> dict:
        """Returns {"balances": [{"asset", "free", "locked"}, ...]}."""
        ...

    @abstractmethod
    async def get_historical_candles(self, symbol: str, interval: str,
                                      start_str: Optional[str] = None,
                                      end_str: Optional[str] = None,
                                      limit: Optional[int] = None) -> List[list]:
        ...

    @abstractmethod
    async def get_price(self, symbol: str) -> dict:
        """Returns {"symbol", "price"}."""
        ...

    @abstractmethod
    async def get_instrument_filters(self, symbol: str) -> dict:
        ...

    @abstractmethod
    async def place_order(self, symbol: str, side: str, order_type: str, quantity: str) -> dict:
        ...

    @abstractmethod
    async def place_bracket_order(self, symbol: str, side: str, quantity: str, price: str,
                                   stop_price: str, stop_limit_price: str) -> dict:
        """One-cancels-other style bracket order (take-profit + protective stop)."""
        ...

    @abstractmethod
    def stream_candles(self, streams: List[str]) -> AsyncIterator[dict]:
        """Async-iterate live candle updates for the given symbol/interval streams."""
        ...


class AsyncRestBrokerClient(AsyncBrokerClient):
    """
    Generic async implementation of `AsyncBrokerClient`.

    REST calls are made via `requests` on a background thread (no extra async
    HTTP dependency required); live streaming uses `websockets` against
    `BROKER_WS_URL`. Both endpoints are placeholders - there is no real
    broker wired up here, which is expected for this showcase.
    """

    def __init__(self, api_key: Optional[str] = None, api_secret: Optional[str] = None,
                 base_url: Optional[str] = None, ws_url: Optional[str] = None,
                 testnet: bool = False):
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.base_url = (base_url or os.environ.get("BROKER_BASE_URL", DEFAULT_BASE_URL)).rstrip("/")
        self.ws_url = (ws_url or os.environ.get("BROKER_WS_URL", DEFAULT_WS_URL)).rstrip("/")
        self._sync = RestBrokerClient(api_key, api_secret, base_url=self.base_url, testnet=testnet)

    @classmethod
    async def create(cls, api_key: Optional[str] = None, api_secret: Optional[str] = None,
                      testnet: bool = False) -> "AsyncRestBrokerClient":
        return cls(api_key, api_secret, testnet=testnet)

    async def close(self) -> None:
        await asyncio.to_thread(self._sync.close)

    async def get_account_snapshot(self) -> dict:
        def _fetch():
            balances = self._sync._request("GET", "/v1/account/balances") or []
            return {"balances": balances}
        return await asyncio.to_thread(_fetch)

    async def get_historical_candles(self, symbol: str, interval: str,
                                      start_str: Optional[str] = None,
                                      end_str: Optional[str] = None,
                                      limit: Optional[int] = None) -> List[list]:
        return await asyncio.to_thread(
            self._sync.get_candles, symbol, interval, start_str, end_str, limit
        )

    async def get_price(self, symbol: str) -> dict:
        def _fetch():
            data = self._sync._request("GET", "/v1/ticker/price", params={"symbol": symbol}) or {}
            return {"symbol": symbol, "price": data.get("price", 0.0)}
        return await asyncio.to_thread(_fetch)

    async def get_instrument_filters(self, symbol: str) -> dict:
        return await asyncio.to_thread(self._sync.get_instrument_filters, symbol)

    async def place_order(self, symbol: str, side: str, order_type: str, quantity: str) -> dict:
        def _submit():
            return self._sync._request("POST", "/v1/orders", params={
                "symbol": symbol, "side": side, "type": order_type, "quantity": quantity,
            })
        return await asyncio.to_thread(_submit)

    async def place_bracket_order(self, symbol: str, side: str, quantity: str, price: str,
                                   stop_price: str, stop_limit_price: str) -> dict:
        def _submit():
            return self._sync._request("POST", "/v1/orders/bracket", params={
                "symbol": symbol, "side": side, "quantity": quantity,
                "price": price, "stop_price": stop_price, "stop_limit_price": stop_limit_price,
                "stop_time_in_force": "GTC",
            })
        return await asyncio.to_thread(_submit)

    async def stream_candles(self, streams: List[str]) -> AsyncIterator[dict]:
        """
        Async-iterate closed-candle updates for the given stream identifiers
        (e.g. "eurusd@candle_15m"). Connects to BROKER_WS_URL; yields dicts
        shaped {"symbol", "interval", "closed", "t", "o", "h", "l", "c", "v", "q"}.
        """
        if websockets is None:
            raise BrokerAPIError("The 'websockets' package is not installed.")
        url = f"{self.ws_url}/stream?streams={'/'.join(streams)}"
        async with websockets.connect(url) as ws:
            async for raw in ws:
                import json
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                yield msg
