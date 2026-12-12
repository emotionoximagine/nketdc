# src/backtester/backtest_data_provider.py
"""
Backtest Data Provider (Updated)
Handles historical data ingestion with caching.
"""

import os
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Tuple
import pandas as pd
from broker.base_client import AsyncRestBrokerClient
import asyncio

from backtester.cache_manager import CacheManager
from utils.rich_output import print_info, print_error, print_success
from utils.technical_analysis import add_all_ta_features
import config
from data_paths import get_candles_cache_dir


class BacktestDataProvider:
    """
    Loads and manages historical candle data for backtest sessions.
    - Uses CacheManager to persist data across runs
    - Fetches from REST only if cache miss
    - Serves time-windowed slices to engines
    """

    def __init__(self, cache_dir: str = None):
        if cache_dir is None:
            cache_dir = get_candles_cache_dir()
        self.cache_manager = CacheManager(cache_dir)
        self.data_cache: Dict[str, pd.DataFrame] = {}

    async def load_or_fetch(self, symbol: str, start: datetime, end: datetime,
                            interval: Optional[str] = None) -> Optional[pd.DataFrame]:
        """
        Load all historical candles for a symbol within [start, end].
        First checks cache, then fetches via REST if needed.
        """
        interval = interval or config.TRADING_CANDLE_INTERVAL

        # Try cache first
        cached_df = self.cache_manager.load_from_cache(symbol, start, end, interval)
        if cached_df is not None and not cached_df.empty:
            self.data_cache[symbol] = cached_df
            return cached_df

        # Cache miss - fetch from REST
        print_info(f"[DataProvider] Cache miss for {symbol}. Fetching from broker REST API...")
        df = await self._fetch_rest(symbol, start, end, interval)

        if df is not None and not df.empty:
            # Save to cache for future runs
            self.cache_manager.save_to_cache(symbol, df, start, end, interval, fetched_at=datetime.now(timezone.utc))
            # Optional raw export for reproducibility beyond cache (normalized ordering) only for trading interval
            trading_interval = config.TRADING_CANDLE_INTERVAL
            if interval == trading_interval and bool(config.BACKTEST_EXPORT_RAW_CANDLES):
                try:
                    export_dir = os.path.join("data", "csv", "backtest_results", f"raw_{trading_interval}")
                    os.makedirs(export_dir, exist_ok=True)
                    fname = f"{symbol}_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}_{interval}.csv"
                    out_path = os.path.join(export_dir, fname)
                    df.to_csv(out_path, index=False)
                except Exception as e:
                    print_error(f"[DataProvider] Raw export failed for {symbol}: {e}")
            self.data_cache[symbol] = df
            return df

        return None

    async def _fetch_rest(self, symbol: str, start: datetime, end: datetime, interval: str) -> Optional[pd.DataFrame]:
        """
        Fetch historical candles from the broker REST API.
        """
        try:
            client = AsyncRestBrokerClient()

            # Convert to milliseconds for the broker API
            start_ms = int(start.timestamp() * 1000)
            end_ms = int(end.timestamp() * 1000)

            print_info(f"[DataProvider] Fetching {symbol} from broker REST API ({start.date()} to {end.date()})...")
            candles = await client.get_historical_candles(
                symbol=symbol,
                interval=interval,
                start_str=start_ms,
                end_str=end_ms
            )

            await client.close()

            if not candles:
                print_error(f"[DataProvider] No candles returned for {symbol}")
                return None

            # Normalize candles
            rows = []
            for k in candles:
                t, o, h, l, c, v, _ct, qav, _nt, tbav, tbqav, *_rest = k[:12]
                rows.append({
                    "t": int(t),
                    "o": float(o),
                    "h": float(h),
                    "l": float(l),
                    "c": float(c),
                    "v": float(v),
                    "q": float(qav),
                })

            df = pd.DataFrame(rows)
            df = df.rename(columns={
                "o": "open", "h": "high", "l": "low",
                "c": "close", "v": "volume", "q": "quote_asset_volume"
            })
            df["timestamp"] = pd.to_datetime(df["t"], unit="ms", utc=True)
            df = df.sort_values("timestamp").reset_index(drop=True)

            print_success(f"[DataProvider] Fetched {symbol}: {len(df)} candles")
            return df[["t", "timestamp", "open", "high", "low", "close", "volume", "quote_asset_volume"]].copy()

        except Exception as e:
            print_error(f"[DataProvider] REST fetch failed for {symbol}: {e}")
            return None

    def get_windowed_data(self, df: pd.DataFrame, up_to_timestamp: datetime) -> Optional[pd.DataFrame]:
        """
        Return a slice of the DataFrame with all candles up to and including up_to_timestamp.
        """
        if df is None or df.empty:
            return None

        up_to_ts = up_to_timestamp.replace(tzinfo=timezone.utc)
        sliced = df[df["timestamp"] <= up_to_ts].reset_index(drop=True)

        return sliced if not sliced.empty else None

    def get_session_candles(self, df: pd.DataFrame, day: datetime, session_start_hour: int, session_end_hour: int) -> Optional[pd.DataFrame]:
        """
        Filter candles within a specific session window on a given day.
        """
        if df is None or df.empty:
            return None

        day_start = day.replace(hour=session_start_hour, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        day_end = day.replace(hour=session_end_hour, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)

        if day_end <= day_start:
            day_end += timedelta(days=1)

        session_df = df[
            (df["timestamp"] >= day_start) & (df["timestamp"] <= day_end)
        ].reset_index(drop=True)

        return session_df if not session_df.empty else None

    def print_cache_info(self):
        """Print cache statistics."""
        self.cache_manager.cache_summary()