# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh

import asyncio
import math
import os
from typing import Dict, Any, Optional, Tuple
from datetime import datetime, timezone

from broker.base_client import AsyncRestBrokerClient, AsyncBrokerClient, BrokerAPIError
from trader.logger import TraderCSVLogger

try:
    import config
except Exception:
    class _Dummy:
        ACTIVATE_TRADER = False
    config = _Dummy()  # type: ignore

# --- Switches ---
ACTIVATE_TRADER: bool = bool(config.ACTIVATE_TRADER)

def _resolve_api_env() -> Tuple[str, str, bool]:
    chosen = str(config.CHOSEN_API).upper()
    if chosen == "TESTNET":
        return config.TESTNET_API_KEY, config.TESTNET_API_SECRET, True
    if chosen == "LIVE":
        return config.BROKER_API_KEY, config.BROKER_API_SECRET, False
    # DEMO -> paper mode, but allow read-only testnet client if keys present
    return config.TESTNET_API_KEY, config.TESTNET_API_SECRET, True


class Trader:
    """
    LONG trader with:
      - Dynamic sizing from signal when provided (position_size_usd), otherwise fallback amount_usd
      - Live execution on testnet when ACTIVATE_TRADER=True
      - Paper simulation otherwise
      - Simple position ledger (per-symbol avg price and qty)
      - PnL snapshot printed and published every 5 executed trades
      - Emits trade events to optional trade_event_queue
    """
    def __init__(
        self,
        *,
        client: Optional[AsyncBrokerClient] = None,
        base_dir: str = os.path.join("data", "trader"),
        trade_event_queue: Optional["asyncio.Queue[Dict[str, Any]]"] = None,
    ):
        self._client: Optional[AsyncBrokerClient] = client
        self._own_client = client is None
        self._queue: "asyncio.Queue[Dict[str, Any]]" = asyncio.Queue()
        self._task: Optional[asyncio.Task] = None
        self._logger = TraderCSVLogger(base_dir=base_dir)
        self._executed_ids: set[str] = set()
        self._symbol_filters_cache: dict[str, dict] = {}
        self._trade_event_queue = trade_event_queue

        # Positions and PnL
        # positions[symbol] = {"qty": float, "avg_price": float}
        self._positions: Dict[str, Dict[str, float]] = {}
        self._realized_pnl_usd: float = 0.0
        self._exec_count: int = 0

        # Cached environment
        self._is_live = ACTIVATE_TRADER
        self._is_testnet = _resolve_api_env()[2]

    async def start(self):
        if self._client is None:
            # Even in paper mode, create a read-only client (testnet) if keys exist, to fetch mark prices for PnL snapshots
            api_key, api_secret, is_testnet = _resolve_api_env()
            try:
                self._client = await AsyncRestBrokerClient.create(api_key or None, api_secret or None, testnet=is_testnet)
                self._own_client = True
            except Exception:
                # No client available; PnL snapshots will be limited
                self._client = None
                self._own_client = False

        if self._task is None:
            self._task = asyncio.create_task(self._process_loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._client and self._own_client:
            try:
                await self._client.close()
            except Exception:
                pass
        try:
            self._logger.stop()
        except Exception:
            pass

    def submit_signal(self, signal: Dict[str, Any]):
        """
        Accepts either an enriched signal (from SignalEngine) or legacy row:
          Required keys (legacy): "Signal ID", "symbol", "score", "direction", "entry_ref", "amount_usd"
          Enriched (preferred): "signal_id", "symbol", "confidence", "direction", "entry_price", "position_size_usd"
        """
        if not isinstance(signal, dict):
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
                    "mode": "live" if self._is_live else "paper",
                    "status": "error",
                    "error_message": str(e),
                    "Signal ID": signal.get("Signal ID") or signal.get("signal_id"),
                    "symbol": signal.get("symbol"),
                })

    async def _handle_signal(self, s: Dict[str, Any]):
        # Normalize fields
        sig_id = str(s.get("Signal ID") or s.get("signal_id") or "")
        symbol = s.get("symbol")
        direction = (s.get("direction") or "").upper()
        confidence = float(s.get("score", s.get("confidence", 0.0)) or 0.0)
        entry_price = float(s.get("entry_ref", s.get("entry_price", 0.0)) or 0.0)
        pos_size_usd = float(s.get("amount_usd", s.get("position_size_usd", 0.0)) or 0.0)

        if not sig_id or not symbol or entry_price <= 0:
            return
        if sig_id in self._executed_ids:
            return

        # Signals routed by SignalEngine are already validated (BB proximity + reversal confirmation)
        # No threshold gating here - execute all routed signals

        # We only execute LONG live, per current safety
        if direction != "LONG":
            self._logger.log_trade({
                "mode": "live" if self._is_live else "paper",
                "status": "skipped",
                "reason": "SHORT not natively supported by this broker instrument type - simulated only",
                **self._signal_trade_row(s, entry_price, pos_size_usd),
            })
            self._executed_ids.add(sig_id)
            return

        if self._is_live and self._client:
            await self._execute_live_long(s, entry_price, pos_size_usd)
        else:
            self._log_paper_trade(s, entry_price, pos_size_usd)

        self._executed_ids.add(sig_id)
        self._exec_count += 1
        if self._exec_count % 5 == 0:
            await self._print_pnl_snapshot()

    def _log_paper_trade(self, s: Dict[str, Any], entry_price: float, pos_size_usd: float):
        symbol = s.get("symbol")
        qty = (pos_size_usd / entry_price) if entry_price > 0 else 0.0
        # Update paper position ledger
        self._add_position(symbol, qty, entry_price)

        row = {
            "mode": "paper",
            "status": "simulated",
            "side": "BUY",
            "quantity": qty,
            "price": entry_price,
            **self._signal_trade_row(s, entry_price, pos_size_usd),
        }
        self._logger.log_trade(row)
        self._publish_trade_event({
            "event": "trade",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "mode": "paper",
            "status": "simulated",
            "symbol": symbol,
            "side": "BUY",
            "direction": "LONG",
            "quantity": qty,
            "price": entry_price,
            "Signal ID": s.get("Signal ID") or s.get("signal_id"),
        })

    async def _execute_live_long(self, s: Dict[str, Any], entry_price: float, pos_size_usd: float):
        symbol = s["symbol"]
        qty = (pos_size_usd / entry_price) if entry_price > 0 else 0.0

        # Round per symbol filters
        qty_rounded, _ = await self._rounded_qty_price(symbol, qty)
        if qty_rounded is None or qty_rounded <= 0:
            self._logger.log_trade({
                "mode": "live",
                "status": "skipped",
                "reason": "qty<=0",
                **self._signal_trade_row(s, entry_price, pos_size_usd),
            })
            return

        try:
            order_resp = await self._client.place_order(
                symbol=symbol, side="BUY", order_type="MARKET", quantity=self._fmt_decimal(qty_rounded)
            )
            fill_status = order_resp.get("status", "submitted")
            # Use filled_qty as actual filled qty if available
            exec_qty = float(order_resp.get("filled_qty", qty_rounded) or qty_rounded)
            cumm_quote = float(order_resp.get("filled_quote_amount", exec_qty * entry_price) or exec_qty * entry_price)
            avg_fill_price = cumm_quote / exec_qty if exec_qty > 0 else entry_price

            # Update position ledger with actual fill
            self._add_position(symbol, exec_qty, avg_fill_price)

            row = {
                "mode": "live",
                "status": "filled" if fill_status in ("FILLED", "PARTIALLY_FILLED") else fill_status,
                "order_id": order_resp.get("order_id"),
                "client_order_id": order_resp.get("client_order_id"),
                "side": "BUY",
                "quantity": exec_qty,
                "price": avg_fill_price,
                **self._signal_trade_row(s, avg_fill_price, pos_size_usd),
            }
            self._logger.log_trade(row)
            self._publish_trade_event({
                "event": "trade",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "mode": "live",
                "status": row["status"],
                "symbol": symbol,
                "side": "BUY",
                "direction": "LONG",
                "quantity": exec_qty,
                "price": avg_fill_price,
                "Signal ID": s.get("Signal ID") or s.get("signal_id"),
            })

            # Optional OCO based on provided TP/SL
            tp = s.get("tp_limit")
            sl = s.get("sl_trigger")
            sl_limit = s.get("sl_limit")
            if tp and sl and sl_limit:
                await self._place_oco_sell(symbol, exec_qty, float(tp), float(sl), float(sl_limit), s)

        except Exception as e:
            self._logger.log_trade({
                "mode": "live",
                "status": "error",
                "error_stage": "market_buy",
                "error_message": str(e),
                **self._signal_trade_row(s, entry_price, pos_size_usd),
            })

    async def _place_oco_sell(self, symbol: str, qty: float, tp: float, sl: float, sl_limit: float, s: Dict[str, Any]):
        try:
            tp_r = await self._round_price(symbol, tp)
            sl_r = await self._round_price(symbol, sl)
            sll_r = await self._round_price(symbol, sl_limit)
            oco_resp = await self._client.place_bracket_order(
                symbol=symbol,
                side="SELL",
                quantity=self._fmt_decimal(qty),
                price=self._fmt_decimal(tp_r),
                stop_price=self._fmt_decimal(sl_r),
                stop_limit_price=self._fmt_decimal(sll_r),
            )
            self._logger.log_trade({
                "mode": "live",
                "status": "submitted",
                "type": "OCO",
                "oco_order_group_id": oco_resp.get("order_group_id"),
                "side": "SELL",
                "quantity": qty,
                "tp_price": tp_r,
                "sl_price": sl_r,
                "sl_limit_price": sll_r,
                **self._signal_trade_row(s, s.get("entry_ref", s.get("entry_price", 0.0)), s.get("amount_usd", s.get("position_size_usd", 0.0))),
            })
        except Exception as e:
            self._logger.log_trade({
                "mode": "live",
                "status": "error",
                "error_stage": "oco_submit",
                "error_message": str(e),
                **self._signal_trade_row(s, s.get("entry_ref", s.get("entry_price", 0.0)), s.get("amount_usd", s.get("position_size_usd", 0.0))),
            })

    # ---------- Positions / PnL ----------

    def _add_position(self, symbol: str, qty: float, price: float):
        if qty <= 0:
            return
        pos = self._positions.get(symbol)
        if not pos:
            self._positions[symbol] = {"qty": qty, "avg_price": price}
            return
        old_qty = pos["qty"]
        old_avg = pos["avg_price"]
        new_qty = old_qty + qty
        if new_qty <= 0:
            # Fully closed (shouldn't happen on BUY path)
            self._positions.pop(symbol, None)
        else:
            new_avg = (old_avg * old_qty + price * qty) / new_qty
            pos["qty"] = new_qty
            pos["avg_price"] = new_avg

    async def _print_pnl_snapshot(self):
        # If no client, cannot fetch marks reliably
        if not self._client or not hasattr(self._client, "get_price"):
            self._publish_pnl_event(0.0, 0.0, 0.0)
            return

        total_unreal = 0.0
        total_cost = 0.0
        for sym, pos in self._positions.items():
            if pos["qty"] <= 0:
                continue
            try:
                tick = await self._client.get_price(symbol=sym)
                mark = float(tick.get("price", pos["avg_price"]) or pos["avg_price"])
                cost = pos["qty"] * pos["avg_price"]
                m2m = pos["qty"] * mark
                total_cost += cost
                total_unreal += (m2m - cost)
            except Exception:
                continue
        total_real = self._realized_pnl_usd
        total_pnl = total_real + total_unreal

        # Console print
        print(f"[PnL] Realized: {total_real:.2f} USD | Unrealized: {total_unreal:.2f} USD | Total: {total_pnl:.2f} USD")

        # Publish event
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
        }
        try:
            self._trade_event_queue.put_nowait(evt)
        except Exception:
            pass

    # ---------- Helpers ----------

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

    async def _rounded_qty_price(self, symbol: str, qty: float) -> Tuple[float, float]:
        filters = await self._get_symbol_filters(symbol)
        if not filters:
            return qty, 0.0
        step_size = float(filters.get("step_size", "0.00000001"))
        min_qty = float(filters.get("min_qty", "0"))
        qty_rounded = self._round_step(qty, step_size)
        if qty_rounded < min_qty:
            return 0.0, 0.0
        return qty_rounded, 0.0

    async def _round_price(self, symbol: str, price: float) -> float:
        filters = await self._get_symbol_filters(symbol)
        tick = float(filters.get("tick_size", "0.00000001")) if filters else 0.00000001
        return self._round_step(price, tick)

    async def _get_symbol_filters(self, symbol: str) -> Optional[dict]:
        if symbol in self._symbol_filters_cache:
            return self._symbol_filters_cache[symbol]
        if not self._client:
            return None
        try:
            filters = await self._client.get_instrument_filters(symbol)
            if not filters:
                return None
            self._symbol_filters_cache[symbol] = filters
            return filters
        except Exception:
            return None

    @staticmethod
    def _round_step(value: float, step: float) -> float:
        if step <= 0:
            return value
        return math.floor(value / step) * step

    @staticmethod
    def _fmt_decimal(value: float) -> str:
        return f"{value:.12f}".rstrip("0").rstrip(".")