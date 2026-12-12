# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
import asyncio
import math
from datetime import datetime, timezone
from typing import Optional, Dict, Any, Tuple

from broker.base_client import AsyncRestBrokerClient, AsyncBrokerClient
import config
from trader.logger import TraderCSVLogger
from data_paths import get_trades_dir

ACTIVATE_TRADER = bool(config.ACTIVATE_TRADER)

def _resolve_api_env() -> Tuple[str, str, bool]:
    chosen = str(config.CHOSEN_API).upper()
    if chosen == "TESTNET":
        return config.TESTNET_API_KEY, config.TESTNET_API_SECRET, True
    if chosen == "LIVE":
        return config.BROKER_API_KEY, config.BROKER_API_SECRET, False
    return config.TESTNET_API_KEY, config.TESTNET_API_SECRET, True


class ShortTrader:
    """
    SHORT trader (paper on testnet by design).
    - Accepts enriched or legacy signals
    - Simulates shorts and maintains a paper PnL ledger
    - Publishes trade and periodic pnl events

    Shorting is simulated rather than executed live because this instrument
    type does not natively support short positions on this broker - the
    ledger and PnL math mirror a real short so the strategy can still be
    evaluated end-to-end.
    """
    def __init__(self, base_dir: str = None, trade_event_queue: Optional["asyncio.Queue[Dict[str, Any]]"] = None):
        if base_dir is None:
            base_dir = get_trades_dir()
        self._logger = TraderCSVLogger(base_dir=base_dir)
        self._queue: asyncio.Queue = asyncio.Queue()
        self._client: Optional[AsyncBrokerClient] = None  # read-only for price marks
        self._executed_ids = set()
        self._task: Optional[asyncio.Task] = None
        self._trade_event_queue = trade_event_queue
        self._api_key, self._api_secret, self._is_testnet = _resolve_api_env()

        # Paper positions and PnL for shorts
        # positions[symbol] = {"qty": float, "entry": float}
        self._positions: Dict[str, Dict[str, float]] = {}
        self._realized_pnl_usd: float = 0.0
        self._exec_count: int = 0

    async def start(self):
        # Create read-only client for mark prices
        try:
            self._client = await AsyncRestBrokerClient.create(self._api_key or None, self._api_secret or None, testnet=self._is_testnet)
        except Exception:
            self._client = None
        self._task = asyncio.create_task(self._process_loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._client:
            try:
                await self._client.close()
            except Exception:
                pass
        self._logger.stop()

    def submit_signal(self, signal: Dict[str, Any]):
        if not isinstance(signal, dict):
            return
        direction = (signal.get("direction") or "").upper()
        if direction != "SHORT":
            return
        sig_id = str(signal.get("Signal ID") or signal.get("signal_id") or "")
        if not sig_id or sig_id in self._executed_ids:
            return
        self._queue.put_nowait(signal)

    async def _process_loop(self):
        while True:
            signal = await self._queue.get()
            try:
                await self._handle_signal(signal)
            except Exception as e:
                self._logger.log_trade({
                    "mode": "paper",
                    "status": "error",
                    "error_message": str(e),
                    "Signal ID": signal.get("Signal ID") or signal.get("signal_id"),
                    "symbol": signal.get("symbol"),
                })

    async def _handle_signal(self, s: Dict[str, Any]):
        sig_id = str(s.get("Signal ID") or s.get("signal_id") or "")
        symbol = s.get("symbol")
        confidence = float(s.get("score", s.get("confidence", 0.0)) or 0.0)
        entry_price = float(s.get("entry_ref", s.get("entry_price", 0.0)) or 0.0)
        pos_size_usd = float(s.get("amount_usd", s.get("position_size_usd", 0.0)) or 0.0)

        if not sig_id or not symbol or entry_price <= 0:
            return
        if sig_id in self._executed_ids:
            return

        # Signals routed by SignalEngine are already validated (BB proximity + reversal confirmation)
        # No threshold gating here - execute all routed signals

        # Paper SHORT: we "sell" qty at entry, profiting if price falls
        qty = (pos_size_usd / entry_price) if entry_price > 0 else 0.0
        self._add_short(symbol, qty, entry_price)

        row = {
            "mode": "paper",
            "status": "simulated",
            "action": "SHORT",
            "symbol": symbol,
            "Signal ID": sig_id,
            "score": score,
            "quantity": qty,
            "entry_price": entry_price,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "direction": "SHORT",
        }
        self._logger.log_trade(row)
        self._publish_trade_event({
            "event": "trade",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "mode": "paper",
            "status": "simulated",
            "symbol": symbol,
            "side": "SELL",
            "direction": "SHORT",
            "quantity": qty,
            "price": entry_price,
            "Signal ID": sig_id,
        })

        self._executed_ids.add(sig_id)
        self._exec_count += 1
        if self._exec_count % 5 == 0:
            await self._print_pnl_snapshot()

    def _add_short(self, symbol: str, qty: float, entry: float):
        if qty <= 0:
            return
        pos = self._positions.get(symbol)
        if not pos:
            self._positions[symbol] = {"qty": qty, "entry": entry}
            return
        # For simplicity, recalibrate average entry for short positions similar to long averaging
        old_qty = pos["qty"]
        old_entry = pos["entry"]
        new_qty = old_qty + qty
        if new_qty <= 0:
            self._positions.pop(symbol, None)
        else:
            new_entry = (old_entry * old_qty + entry * qty) / new_qty
            pos["qty"] = new_qty
            pos["entry"] = new_entry

    async def _print_pnl_snapshot(self):
        if not self._client or not hasattr(self._client, "get_price"):
            self._publish_pnl_event(0.0, 0.0, 0.0)
            return

        total_unreal = 0.0
        for sym, pos in self._positions.items():
            if pos["qty"] <= 0:
                continue
            try:
                tick = await self._client.get_price(symbol=sym)
                mark = float(tick.get("price", pos["entry"]) or pos["entry"])
                # Short PnL: (entry - mark) * qty
                total_unreal += (pos["entry"] - mark) * pos["qty"]
            except Exception:
                continue

        total_real = self._realized_pnl_usd
        total_pnl = total_real + total_unreal
        print(f"[PnL SHORT] Realized: {total_real:.2f} USD | Unrealized: {total_unreal:.2f} USD | Total: {total_pnl:.2f} USD")
        self._publish_pnl_event(total_real, total_unreal, total_pnl)

    def _publish_pnl_event(self, realized: float, unrealized: float, total: float):
        if self._trade_event_queue is None:
            return
        evt = {
            "event": "pnl",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "realized_usd": realized,
            "unrealized_usd": unrealized,
            "total_usd": total,
            "side": "SHORT",
        }
        try:
            self._trade_event_queue.put_nowait(evt)
        except Exception:
            pass

    def _signal_trade_row(self, s: Dict[str, Any], price: float, amount_usd: float) -> Dict[str, Any]:
        return {
            "Signal ID": s.get("Signal ID") or s.get("signal_id"),
            "symbol": s.get("symbol"),
            "score": s.get("score", s.get("confidence")),
            "grade": s.get("grade", ""),
            "direction": s.get("direction"),
            "entry_ref": price,
            "tp_limit": s.get("tp_limit"),
            "sl_trigger": s.get("sl_trigger"),
            "sl_limit": s.get("sl_limit"),
            "amount_usd": float(amount_usd or 0.0),
            "signal_timestamp": s.get("timestamp"),
        }