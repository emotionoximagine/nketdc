# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
# src/backtester/cache_manager.py
"""
Cache Manager for Backtest Data
Handles saving and loading historical candle data to/from CSV.
Avoids repetitive broker REST fetches.
"""

import os
import csv
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
import pandas as pd
from utils.rich_output import print_info, print_error, print_success
from data_paths import get_candles_cache_dir
import config


class CacheManager:
    """
    Manages persistent CSV cache for historical candle data.
    - Saves fetched data to timestamped CSV files
    - Loads from cache if available and valid
    - Tracks cache metadata (symbol, date range, candle count, fetch time)
    """

    def __init__(self, cache_dir: str = None):
        if cache_dir is None:
            cache_dir = get_candles_cache_dir()
        self.cache_dir = cache_dir
        self.metadata_file = os.path.join(cache_dir, "_cache_metadata.csv")
        os.makedirs(cache_dir, exist_ok=True)
        self._ensure_metadata_file()

    def _ensure_metadata_file(self):
        """Create metadata CSV if it doesn't exist."""
        if not os.path.exists(self.metadata_file):
            try:
                with open(self.metadata_file, 'w', newline='') as f:
                    writer = csv.DictWriter(f, fieldnames=[
                        'symbol', 'start_date', 'end_date', 'candle_count',
                        'candle_interval', 'cache_file', 'fetched_at', 'cached_at'
                    ])
                    writer.writeheader()
                print_info(f"[CacheManager] Created metadata file: {self.metadata_file}")
            except Exception as e:
                print_error(f"[CacheManager] Failed to create metadata file: {e}")

    def _get_cache_filename(self, symbol: str, start_date: datetime, end_date: datetime, interval: str) -> str:
        """
        Generate cache filename.
        Format: {symbol}_{start_date}_{end_date}_{interval}_{timestamp}.csv
        """
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        filename = f"{symbol}_{start_str}_{end_str}_{interval}.csv"
        return os.path.join(self.cache_dir, filename)

    def get_cache_file(self, symbol: str, start_date: datetime, end_date: datetime, interval: str = None) -> Optional[str]:
        """
        Check if a valid cache file exists for this symbol/date range/interval.
        Returns cache file path if found (re-uses existing files matching symbol/date/interval).
        If not in metadata, checks filesystem directly for files matching the pattern.
        Returns None if no valid cache found.
        """
        if interval is None:
            interval = str(config.TRADING_CANDLE_INTERVAL)
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")

        # First, check metadata for matching entry
        try:
            if os.path.exists(self.metadata_file):
                df_meta = pd.read_csv(self.metadata_file)
                matches = df_meta[
                    (df_meta['symbol'] == symbol) &
                    (df_meta['start_date'] == start_str) &
                    (df_meta['end_date'] == end_str) &
                    (df_meta['candle_interval'] == interval)
                ]

                if not matches.empty:
                    # Get most recent cache file
                    most_recent = matches.iloc[-1]
                    cache_file = most_recent['cache_file']
                    if os.path.exists(cache_file):
                        print_info(f"[CacheManager] Found cached {symbol} at {cache_file}")
                        return cache_file

        except Exception as e:
            print_error(f"[CacheManager] Error checking metadata: {e}")

        # Fallback: check filesystem directly for matching files (handles old timestamped files)
        try:
            if not os.path.exists(self.cache_dir):
                return None

            # Look for files matching pattern: {symbol}_{start_str}_{end_str}_{interval}[_*].csv
            target_prefix = f"{symbol}_{start_str}_{end_str}_{interval}"
            matching_files = []

            for fname in os.listdir(self.cache_dir):
                if fname.startswith(target_prefix) and fname.endswith('.csv'):
                    fpath = os.path.join(self.cache_dir, fname)
                    if os.path.exists(fpath):
                        matching_files.append((fpath, os.path.getmtime(fpath)))

            if matching_files:
                # Use most recently modified file
                cache_file = max(matching_files, key=lambda x: x[1])[0]
                print_info(f"[CacheManager] Found cached {symbol} at {cache_file}")
                return cache_file

        except Exception as e:
            print_error(f"[CacheManager] Error checking filesystem cache: {e}")

        return None

    def load_from_cache(self, symbol: str, start_date: datetime, end_date: datetime, interval: str = None) -> Optional[pd.DataFrame]:
        """
        Load cached candle data from CSV.
        Returns DataFrame if cache exists and is valid, else None.
        """
        if interval is None:
            interval = str(config.TRADING_CANDLE_INTERVAL)
        cache_file = self.get_cache_file(symbol, start_date, end_date, interval)
        if not cache_file:
            return None

        try:
            df = pd.read_csv(cache_file)
            df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
            df = df.sort_values('timestamp').reset_index(drop=True)
            print_success(f"[CacheManager] Loaded {len(df)} candles for {symbol} from cache")
            return df
        except Exception as e:
            print_error(f"[CacheManager] Failed to load cache for {symbol}: {e}")
            return None

    def save_to_cache(self, symbol: str, df: pd.DataFrame, start_date: datetime, end_date: datetime,
                      interval: str = None, fetched_at: Optional[datetime] = None) -> Tuple[bool, str]:
        """
        Save candle data to CSV cache and update metadata.
        Returns: (success: bool, cache_file_path: str)
        """
        if interval is None:
            interval = str(config.TRADING_CANDLE_INTERVAL)
        if df is None or df.empty:
            print_error(f"[CacheManager] Cannot cache empty DataFrame for {symbol}")
            return False, ""

        try:
            cache_file = self._get_cache_filename(symbol, start_date, end_date, interval)
            start_str = start_date.strftime("%Y%m%d")
            end_str = end_date.strftime("%Y%m%d")
            cached_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            fetched_at_str = fetched_at.strftime("%Y-%m-%d %H:%M:%S UTC") if fetched_at else cached_at

            # Save candles to CSV
            df.to_csv(cache_file, index=False)
            print_success(f"[CacheManager] Cached {len(df)} candles for {symbol} to {cache_file}")

            # Update metadata
            metadata_row = {
                'symbol': symbol,
                'start_date': start_str,
                'end_date': end_str,
                'candle_count': len(df),
                'candle_interval': interval,
                'cache_file': cache_file,
                'fetched_at': fetched_at_str,
                'cached_at': cached_at
            }

            with open(self.metadata_file, 'a', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=[
                    'symbol', 'start_date', 'end_date', 'candle_count',
                    'candle_interval', 'cache_file', 'fetched_at', 'cached_at'
                ])
                writer.writerow(metadata_row)

            print_info(f"[CacheManager] Updated metadata for {symbol}")
            return True, cache_file

        except Exception as e:
            print_error(f"[CacheManager] Failed to cache {symbol}: {e}")
            return False, ""

    def list_cached_symbols(self) -> Dict[str, List[Dict]]:
        """
        List all cached symbols and their details.
        Returns: {symbol: [list of cache entries]}
        """
        try:
            if not os.path.exists(self.metadata_file):
                return {}

            df_meta = pd.read_csv(self.metadata_file)
            result = {}
            for symbol in df_meta['symbol'].unique():
                symbol_entries = df_meta[df_meta['symbol'] == symbol].to_dict('records')
                result[symbol] = symbol_entries
            return result

        except Exception as e:
            print_error(f"[CacheManager] Failed to list cached symbols: {e}")
            return {}

    def cache_summary(self) -> None:
        """Print summary of cached data."""
        try:
            if not os.path.exists(self.metadata_file):
                print_info("[CacheManager] No cache data yet.")
                return

            df_meta = pd.read_csv(self.metadata_file)
            print_success("\n" + "="*100)
            print_success("CACHE SUMMARY")
            print_success("="*100)
            print_success(f"Total cached symbols: {df_meta['symbol'].nunique()}")
            print_success(f"Total cache entries: {len(df_meta)}")
            print_success(f"Total candles cached: {df_meta['candle_count'].sum():,}")

            for symbol in sorted(df_meta['symbol'].unique()):
                symbol_data = df_meta[df_meta['symbol'] == symbol]
                total_candles = symbol_data['candle_count'].sum()
                num_ranges = len(symbol_data)
                print_info(f"  {symbol:12s}: {num_ranges} range(s), {total_candles:,} candles")

            print_success("="*100 + "\n")

        except Exception as e:
            print_error(f"[CacheManager] Cache summary failed: {e}")