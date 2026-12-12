# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
import asyncio
from collections import deque
from datetime import datetime, timezone
from typing import Dict, Deque, List, Optional, Set

import pandas as pd
from broker.base_client import AsyncBrokerClient

import config
from utils.rich_output import print_info, print_error

# ═══════════════════════════════════════════════════════════════════════════════
# Candle Stores - keyed by timeframe from config
# TRADING_CANDLE_INTERVAL: MR evaluation, signal generation, charting
# TRACKING_CANDLE_INTERVAL: BB proximity monitoring, entry timing, MFE/MAE
# ═══════════════════════════════════════════════════════════════════════════════

# Trading interval store (for MR signals)
candle_store_trading: Dict[str, Deque[dict]] = {}

# Tracking interval store (for close monitoring)
candle_store_tracking: Dict[str, Deque[dict]] = {}

# Symbols currently under tracking (BB proximity detected)
symbols_under_tracking: Set[str] = set()

# Get interval values from config (minutes and string format)
TRADING_INTERVAL = str(config.TRADING_CANDLE_INTERVAL)
TRACKING_INTERVAL = str(config.TRACKING_CANDLE_INTERVAL)
TRADING_MINUTES = int(config.TRADING_TIMEFRAME_MINUTES)
TRACKING_MINUTES = int(config.TRACKING_TIMEFRAME_MINUTES)
TRADING_SECONDS = int(config.TRADING_TIMEFRAME_SECONDS)
TRACKING_SECONDS = int(config.TRACKING_TIMEFRAME_SECONDS)

# History lengths (in number of candles)
MAX_TRADING_HISTORY = max(300, int(config.MAX_CANDLE_HISTORY))
MAX_TRACKING_HISTORY = 2 * 60 // TRACKING_MINUTES  # Keep 2 hours of tracking data

# Websocket batch size
WS_BATCH_SIZE = max(10, int(config.MAX_BATCH_SIZE))


def _excluded_quote_list() -> List[str]:
    return [c.upper() for c in config.EXCLUDED_QUOTE_CODES]


def is_pure_excluded_quote_pair(symbol: str) -> bool:

    excluded = _excluded_quote_list()
    sym = symbol.upper()
    # Check trailing excluded quote code first
    for s in excluded:
        if sym.endswith(s):
            base = sym[:-len(s)]
            # If base is also an excluded code (rare), treat as a pure excluded pair.
            for sb in excluded:
                if base == sb:
                    return True
            return False
    # If no trailing excluded code found, assume not a pure excluded pair
    return False


class DataStreams:

    def __init__(self, client: AsyncBrokerClient, symbols: List[str], event_queue: asyncio.Queue):
        self.client = client
        self.symbols = symbols
        self.event_queue = event_queue

        self._active = False
        self._ws_tasks: List[asyncio.Task] = []
        self._tracking_ws_tasks: List[asyncio.Task] = []  # Tasks for tracking interval streams
        self._seed_task: Optional[asyncio.Task] = None
        self._refresh_trading_task: Optional[asyncio.Task] = None
        self._tracking_monitor_task: Optional[asyncio.Task] = None

    async def start(self):
        if self._active:
            return
        self._active = True
        print_info(f"[DataStreams] Starting with {len(self.symbols)} symbols.")
        print_info(f"[DataStreams] Trading interval: {TRADING_INTERVAL}, Tracking interval: {TRACKING_INTERVAL}")

        self._seed_task = asyncio.create_task(self._seed_all())
        await self._open_trading_streams_batched()
        self._refresh_trading_task = asyncio.create_task(self._refresh_trading_loop())
        self._tracking_monitor_task = asyncio.create_task(self._tracking_monitoring_loop())

    async def stop(self):
        self._active = False

        for t in self._ws_tasks:
            t.cancel()
        for t in self._ws_tasks:
            try:
                await t
            except asyncio.CancelledError:
                pass
        self._ws_tasks.clear()

        for t in self._tracking_ws_tasks:
            t.cancel()
        for t in self._tracking_ws_tasks:
            try:
                await t
            except asyncio.CancelledError:
                pass
        self._tracking_ws_tasks.clear()

        if self._seed_task:
            self._seed_task.cancel()
            try:
                await self._seed_task
            except asyncio.CancelledError:
                pass
            self._seed_task = None

        if self._refresh_trading_task:
            self._refresh_trading_task.cancel()
            try:
                await self._refresh_trading_task
            except asyncio.CancelledError:
                pass
            self._refresh_trading_task = None

        if self._tracking_monitor_task:
            self._tracking_monitor_task.cancel()
            try:
                await self._tracking_monitor_task
            except asyncio.CancelledError:
                pass
            self._tracking_monitor_task = None

        # Clear tracking set
        symbols_under_tracking.clear()

        print_info("[DataStreams] Stopped.")
    
    async def start_tracking_monitoring(self, symbol: str):
        """
        Start tracking interval monitoring for a symbol that showed BB proximity.
        This enables close tracking for anticipating band touch and reversal.
        """
        if symbol in symbols_under_tracking:
            return  # Already monitoring
        
        symbols_under_tracking.add(symbol)
        print_info(f"[DataStreams] Starting {TRACKING_INTERVAL} monitoring for {symbol}")
        
        # Seed initial tracking data
        try:
            kl = await self.client.get_historical_candles(
                symbol,
                TRACKING_INTERVAL,
                "2 hours ago UTC",
            )
            norm = self._normalize_rest_candles(kl)
            dq = candle_store_tracking.setdefault(symbol, deque(maxlen=MAX_TRACKING_HISTORY))
            dq.clear()
            dq.extend(norm)
            await self._emit_update(symbol, TRACKING_INTERVAL)
        except Exception as e:
            print_error(f"[DataStreams] Failed to seed {TRACKING_INTERVAL} for {symbol}: {e}")
    
    def stop_tracking_monitoring(self, symbol: str):
        """
        Stop tracking monitoring for a symbol (e.g., when ride condition detected).
        """
        if symbol in symbols_under_tracking:
            symbols_under_tracking.discard(symbol)
            print_info(f"[DataStreams] Stopped {TRACKING_INTERVAL} monitoring for {symbol}")
    
    async def _tracking_monitoring_loop(self):
        """
        Background task that manages tracking interval websocket streams for symbols under monitoring.
        Opens batched streams when symbols are added to monitoring.
        """
        current_monitored: Set[str] = set()

        while self._active:
            try:
                # Check for new symbols to monitor
                new_symbols = symbols_under_tracking - current_monitored

                if new_symbols:
                    # Open tracking streams for new symbols
                    batch_symbols = list(new_symbols)
                    streams = [f"{s.lower()}@candle_{TRACKING_INTERVAL}" for s in batch_symbols]
                    print_info(f"[DataStreams] Opening {TRACKING_INTERVAL} streams for {len(batch_symbols)} symbols...")

                    task = asyncio.create_task(
                        self._run_tracking_batch_listener(streams, batch_symbols)
                    )
                    self._tracking_ws_tasks.append(task)
                    current_monitored.update(new_symbols)

                # Check for symbols to remove from monitoring
                removed = current_monitored - symbols_under_tracking
                if removed:
                    current_monitored -= removed

                await asyncio.sleep(1)  # Check every second

            except asyncio.CancelledError:
                break
            except Exception as e:
                print_error(f"[DataStreams] Tracking monitoring loop error: {e}")
                await asyncio.sleep(5)

    async def _run_tracking_batch_listener(self, streams: List[str], batch_symbols: List[str]):
        """Listen to tracking interval candle streams for symbols under BB proximity monitoring."""
        backoff = 2
        max_backoff = 60

        while self._active:
            # Check if any symbols still need monitoring
            active_symbols = [s for s in batch_symbols if s in symbols_under_tracking]
            if not active_symbols:
                return  # All symbols removed from monitoring

            try:
                async for msg in self.client.stream_candles(streams):
                    if not self._active:
                        break
                    if not msg or not msg.get("closed"):
                        continue
                    symbol = msg.get("symbol")
                    if not symbol or symbol not in symbols_under_tracking:
                        continue

                    backoff = 2
                    dq = candle_store_tracking.setdefault(symbol, deque(maxlen=MAX_TRACKING_HISTORY))
                    row = self._normalize_ws_candle(msg)
                    if dq and dq[-1]["t"] == row["t"]:
                        dq[-1] = row  # Replace same timestamp
                    else:
                        dq.append(row)
                    await self._emit_update(symbol, TRACKING_INTERVAL)

            except asyncio.CancelledError:
                break
            except Exception as e:
                print_error(f"[DataStreams] Tracking socket error: {e}")
                await asyncio.sleep(backoff)
                backoff = min(max_backoff, backoff * 2)

    async def _seed_all(self):
        history_hours = int(config.EVALUATOR_HISTORY_HOURS)
        print_info(f"[DataStreams] Seeding {TRADING_INTERVAL} ({history_hours}h) history...")

        async def seed_symbol(symbol: str):
            try:
                kl = await self.client.get_historical_candles(
                    symbol,
                    TRADING_INTERVAL,
                    f"{history_hours} hours ago UTC",
                )
                norm = self._normalize_rest_candles(kl)
                dq = candle_store_trading.setdefault(symbol, deque(maxlen=MAX_TRADING_HISTORY))
                dq.clear()
                dq.extend(norm)

                await self._emit_update(symbol, TRADING_INTERVAL)
            except Exception as e:
                print_error(f"[DataStreams] Seeding failed for {symbol}: {e}")

        await asyncio.gather(*[seed_symbol(s) for s in self.symbols])
        print_info("[DataStreams] Seeding complete.")

    async def _open_trading_streams_batched(self):
        if not self._active:
            return
        batches = [self.symbols[i:i + WS_BATCH_SIZE] for i in range(0, len(self.symbols), WS_BATCH_SIZE)]
        for idx, batch in enumerate(batches):
            streams = [f"{s.lower()}@candle_{TRADING_INTERVAL}" for s in batch]
            print_info(f"[DataStreams] Opening {TRADING_INTERVAL} batch {idx + 1}/{len(batches)} ({len(streams)} streams)...")
            task = asyncio.create_task(self._run_trading_batch_listener(streams, batch, idx))
            self._ws_tasks.append(task)

    async def _run_trading_batch_listener(self, streams: List[str], batch_symbols: List[str], batch_idx: int):
        backoff = 2
        max_backoff = 60
        while self._active:
            try:
                async for msg in self.client.stream_candles(streams):
                    if not self._active:
                        break
                    if not msg or not msg.get("closed"):
                        continue
                    symbol = msg.get("symbol")
                    if not symbol:
                        continue
                    backoff = 2
                    dq = candle_store_trading.setdefault(symbol, deque(maxlen=MAX_TRADING_HISTORY))
                    row = self._normalize_ws_candle(msg)
                    if dq and dq[-1]["t"] == row["t"]:
                        dq[-1] = row  # replace same timestamp (rare edge)
                    else:
                        dq.append(row)
                    await self._emit_update(symbol, TRADING_INTERVAL)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print_error(f"[DataStreams] Socket error {TRADING_INTERVAL} batch {batch_idx + 1}: {e}")
                await asyncio.sleep(backoff)
                backoff = min(max_backoff, backoff * 2)

    async def _refresh_trading_loop(self):
        while self._active:
            try:
                await self._sleep_until_next_trading_boundary()
                await self.refresh_trading_history_for_symbols(self.symbols, lookback_hours=2)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print_error(f"[DataStreams] Trading refresh error: {e}")
                await asyncio.sleep(10)

    async def refresh_trading_history_for_symbols(self, symbols: List[str], lookback_hours: int = 2):
        async def refresh_symbol(symbol: str):
            try:
                kl = await self.client.get_historical_candles(symbol, TRADING_INTERVAL, f"{lookback_hours} hours ago UTC")
                norm = self._normalize_rest_candles(kl)
                dq = candle_store_trading.setdefault(symbol, deque(maxlen=MAX_TRADING_HISTORY))
                existing = list(dq)
                merged = existing + norm
                seen = set()
                dedup = []
                for r in merged:
                    t = r["t"]
                    if t in seen:
                        continue
                    seen.add(t)
                    dedup.append(r)
                dedup.sort(key=lambda x: x["t"])
                dq.clear()
                dq.extend(dedup[-MAX_TRADING_HISTORY:])
                await self._emit_update(symbol, TRADING_INTERVAL)
            except Exception as e:
                print_error(f"[DataStreams] Trading refresh failed for {symbol}: {e}")

        await asyncio.gather(*[refresh_symbol(s) for s in symbols])

    async def refresh_trading_if_stale(self, max_age_sec: int = 400):
        now = datetime.now(timezone.utc).timestamp()
        for s in self.symbols:
            dq = candle_store_trading.get(s)
            if not dq:
                continue
            last_ms = dq[-1]["t"]
            age = now - (last_ms / 1000.0)
            if age > max_age_sec:
                try:
                    kl = await self.client.get_historical_candles(s, TRADING_INTERVAL, "1 hours ago UTC")
                    norm = self._normalize_rest_candles(kl)
                    if norm:
                        dq.clear()
                        dq.extend(norm[-MAX_TRADING_HISTORY:])
                        print_info(f"[DataStreams] {TRADING_INTERVAL} REST refresh (stale) for {s} age={int(age)}s")
                        await self._emit_update(s, TRADING_INTERVAL)
                except Exception as e:
                    print_error(f"[DataStreams] Trading stale refresh failed for {s}: {e}")

    async def _sleep_until_next_trading_boundary(self):
        """Sleep until the next trading interval boundary."""
        now = datetime.now(timezone.utc)
        minute = now.minute
        second = now.second
        next_boundary = ((minute // TRADING_MINUTES) + 1) * TRADING_MINUTES
        if next_boundary >= 60:
            next_boundary = 0
        delta_min = (next_boundary - minute) % 60
        sleep_sec = delta_min * 60 - second
        if sleep_sec <= 0:
            sleep_sec = TRADING_SECONDS
        await asyncio.sleep(sleep_sec)

    async def _emit_update(self, symbol: str, interval: str):
        evt = {
            "event": "candle_update",
            "symbol": symbol,
            "interval": interval,
            "latest_t": get_latest_ts(symbol, interval),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        try:
            self.event_queue.put_nowait(evt)
        except Exception:
            pass

    @staticmethod
    def _normalize_rest_candles(raw: List[List]) -> List[dict]:
        norm = []
        for r in raw:
            t, o, h, l, c, v, _ct, qav, _nt, tbav, tbqav, *_rest = r[:12]
            norm.append({
                "t": int(t),
                "o": float(o),
                "h": float(h),
                "l": float(l),
                "c": float(c),
                "v": float(v),
                "q": float(qav),
            })
        norm.sort(key=lambda x: x["t"])
        dedup = []
        seen = set()
        for row in norm:
            if row["t"] in seen:
                continue
            seen.add(row["t"])
            dedup.append(row)
        return dedup

    @staticmethod
    def _normalize_ws_candle(k: dict) -> dict:
        return {
            "t": int(k.get("t")),
            "o": float(k.get("o")),
            "h": float(k.get("h")),
            "l": float(k.get("l")),
            "c": float(k.get("c")),
            "v": float(k.get("v")),
            "q": float(k.get("q")),
        }


def _store_for(interval: str) -> Dict[str, Deque[dict]]:
    """Get the appropriate candle store for the given interval."""
    if interval == TRACKING_INTERVAL:
        return candle_store_tracking
    elif interval == TRADING_INTERVAL:
        return candle_store_trading
    else:
        # Default to trading store for unknown intervals
        return candle_store_trading


def get_latest_ts(symbol: str, interval: str) -> Optional[int]:
    store = _store_for(interval)
    dq = store.get(symbol)
    if not dq:
        return None
    return dq[-1]["t"] if dq else None


def is_symbol_under_tracking(symbol: str) -> bool:
    """Check if a symbol is currently under tracking interval monitoring."""
    return symbol in symbols_under_tracking


def build_dataframe(symbol: str, interval: str) -> Optional[pd.DataFrame]:
    store = _store_for(interval)
    if symbol not in store or not store[symbol]:
        return None
    rows = list(store[symbol])
    rows.sort(key=lambda x: x["t"])
    dedup = []
    seen = set()
    for r in rows:
        if r["t"] in seen:
            continue
        seen.add(r["t"])
        dedup.append(r)
    df = pd.DataFrame(dedup)
    if df.empty:
        return None
    df = df.rename(columns={"o": "open", "h": "high", "l": "low",
                            "c": "close", "v": "volume", "q": "quote_asset_volume"})
    df["timestamp"] = pd.to_datetime(df["t"], unit="ms", utc=True)
    return df[["t", "timestamp", "open", "high", "low", "close", "volume", "quote_asset_volume"]].copy()