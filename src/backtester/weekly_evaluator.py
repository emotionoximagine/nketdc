# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
# src/backtester/weekly_evaluator.py
"""
Weekly Universe and MR Evaluator for Backtest.

THIN WRAPPER that imports all logic from the core engines:
- evaluators.universe_selector: Universe filtering (volume, non-tradable quote exclusion)
- evaluators.mr_evaluator: MR propensity scoring (OU + MEI composite)

Data flow difference from live system:
- Live: Lookback at startup → websockets for real-time updates
- Backtest: Lookback for each week (historical simulation)

Respects config timeframes:
- Uses config.TRADING_CANDLE_INTERVAL for candle data
- Uses config.TRADING_TIMEFRAME_MINUTES for delta_t in OU calculations
- Uses config.EVALUATOR_SHORTLIST_SIZE for shortlist selection
"""

import os
import csv
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Optional, Tuple
import pandas as pd
import numpy as np
from broker.base_client import AsyncRestBrokerClient

# Import core logic from evaluators (NO duplicated logic here)
from evaluators.universe_selector import select_universe
from evaluators.mr_evaluator import compute_mr_propensity

# Import utilities
from utils.rich_output import print_info, print_error, print_success
from data_paths import get_weekly_evals_cache_dir
import config


class WeeklyEvaluator:
    """
    Weekly evaluation wrapper for backtesting.
    
    Uses core engines:
    - select_universe() from universe_selector.py
    - compute_mr_propensity() from mr_evaluator.py
    
    Adds backtest-specific functionality:
    - Fetches historical data for specific week windows
    - Caches results for faster subsequent runs
    - Respects config.TRADING_CANDLE_INTERVAL and config.EVALUATOR_SHORTLIST_SIZE
    """

    def __init__(self, cache_dir: str = None):
        if cache_dir is None:
            cache_dir = get_weekly_evals_cache_dir()
        self.cache_dir = cache_dir
        self.metadata_file = os.path.join(cache_dir, "_weekly_eval_metadata.csv")
        os.makedirs(cache_dir, exist_ok=True)
        self._ensure_metadata_file()
        
        # Store config values for clarity and cache invalidation
        self.trading_interval = str(config.TRADING_CANDLE_INTERVAL)
        self.shortlist_size = int(config.EVALUATOR_SHORTLIST_SIZE)

    def _ensure_metadata_file(self):
        """Create metadata CSV if missing."""
        if not os.path.exists(self.metadata_file):
            try:
                with open(self.metadata_file, 'w', newline='') as f:
                    writer = csv.DictWriter(f, fieldnames=[
                        'week_start_date', 'week_end_date', 'universe_size', 'shortlist_size',
                        'avg_mr_propensity', 'eval_file', 'evaluated_at', 'trading_interval'
                    ])
                    writer.writeheader()
                print_info(f"[WeeklyEvaluator] Created metadata file: {self.metadata_file}")
            except Exception as e:
                print_error(f"[WeeklyEvaluator] Failed to create metadata: {e}")

    def _get_eval_filename(self, week_start: datetime) -> str:
        """Generate evaluation cache filename."""
        week_str = week_start.strftime("%Y%m%d")
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = f"weekly_eval_{week_str}_{ts}.csv"
        return os.path.join(self.cache_dir, filename)

    async def evaluate_week(self, week_start: datetime, week_end: datetime) -> Tuple[List[str], Dict[str, float]]:
        """
        Evaluate universe and MR propensity for a given week.
        
        Flow:
        1. Check cache for existing evaluation
        2. If not cached: get universe via select_universe()
        3. Fetch historical candles for the week
        4. Compute MR propensity via compute_mr_propensity()
        5. Rank and select top N (config.EVALUATOR_SHORTLIST_SIZE)
        6. Cache results
        
        Returns:
            (shortlist_symbols, mr_propensity_dict)
        """
        print_info(f"[WeeklyEvaluator] Evaluating week: {week_start.date()} to {week_end.date()}")
        print_info(f"[WeeklyEvaluator] Using trading interval: {self.trading_interval}")

        # Check cache first
        cached_result = self._load_cached_eval(week_start, week_end)
        if cached_result is not None:
            print_success(f"[WeeklyEvaluator] Loaded cached evaluation for week {week_start.date()}")
            return cached_result

        # Not cached - evaluate fresh using core engines
        print_info("[WeeklyEvaluator] No cache found. Computing fresh evaluation...")

        # Step 1: Get universe using the SAME logic as live system
        try:
            universe = select_universe()
        except Exception as e:
            print_error(f"[WeeklyEvaluator] Universe selection failed: {e}")
            return [], {}

        if not universe:
            print_error("[WeeklyEvaluator] Empty universe from selector")
            return [], {}

        print_info(f"[WeeklyEvaluator] Universe from selector: {len(universe)} symbols")

        # Step 2: Fetch historical candles for the week window
        print_info(f"[WeeklyEvaluator] Fetching {self.trading_interval} candles for week...")
        symbol_data = await self._fetch_week_candles(universe, week_start, week_end)

        if not symbol_data:
            print_error("[WeeklyEvaluator] No data fetched for week")
            return [], {}

        print_success(f"[WeeklyEvaluator] Fetched data for {len(symbol_data)} symbols")

        # Step 3: Compute MR propensity using the SAME logic as live system
        print_info("[WeeklyEvaluator] Computing MR propensity using mr_evaluator...")
        mr_propensity: Dict[str, float] = {}

        for symbol, df in symbol_data.items():
            try:
                # Use the core engine function (respects config timeframes internally)
                propensity = compute_mr_propensity(df, symbol, interval=self.trading_interval)
                if propensity > 0:
                    mr_propensity[symbol] = propensity
            except Exception as e:
                print_error(f"[WeeklyEvaluator] MR compute failed for {symbol}: {e}")

        if not mr_propensity:
            print_error("[WeeklyEvaluator] No valid MR propensity scores computed")
            return [], {}

        # Step 4: Rank and select top N (same logic as live evaluator)
        ranked_symbols = sorted(mr_propensity.keys(), key=lambda s: mr_propensity[s], reverse=True)
        shortlist = ranked_symbols[:self.shortlist_size]

        print_success(
            f"[WeeklyEvaluator] Shortlist: {len(shortlist)}/{len(mr_propensity)} symbols "
            f"(top {self.shortlist_size} by composite score)"
        )

        # Step 5: Cache results
        self._save_eval_cache(week_start, week_end, shortlist, mr_propensity)

        return shortlist, mr_propensity

    async def _fetch_week_candles(
        self, symbols: List[str], week_start: datetime, week_end: datetime
    ) -> Dict[str, pd.DataFrame]:
        """
        Fetch historical candles for the week using config.TRADING_CANDLE_INTERVAL.
        
        Returns DataFrame with standard OHLCV columns expected by mr_evaluator:
        - open, high, low, close, volume (required by compute_mr_propensity)
        """
        result = {}
        client = None

        try:
            client = await AsyncRestBrokerClient.create()
            start_ms = int(week_start.timestamp() * 1000)
            end_ms = int(week_end.timestamp() * 1000)

            for symbol in symbols:
                try:
                    candles = await client.get_historical_candles(
                        symbol=symbol,
                        interval=self.trading_interval,
                        start_str=start_ms,
                        end_str=end_ms
                    )

                    if not candles or len(candles) < 50:
                        # Need minimum data for OU calculation (mr_evaluator requires 50+)
                        continue

                    # Parse to DataFrame with column names expected by mr_evaluator
                    rows = []
                    for k in candles:
                        t, o, h, l, c, v, _ct, qav, *_rest = k[:8]
                        rows.append({
                            "timestamp": pd.to_datetime(int(t), unit="ms", utc=True),
                            "open": float(o),
                            "high": float(h),
                            "low": float(l),
                            "close": float(c),
                            "volume": float(v),
                            "quote_volume": float(qav),
                        })

                    df = pd.DataFrame(rows)
                    df = df.sort_values("timestamp").reset_index(drop=True)
                    result[symbol] = df

                except Exception:
                    # Skip symbols with fetch errors
                    continue

        except Exception as e:
            print_error(f"[WeeklyEvaluator] Client error: {e}")
        finally:
            if client:
                await client.close()

        return result

    def _save_eval_cache(
        self,
        week_start: datetime,
        week_end: datetime,
        shortlist: List[str],
        mr_propensity: Dict[str, float]
    ) -> None:
        """Save weekly evaluation to CSV cache."""
        try:
            eval_file = self._get_eval_filename(week_start)

            # Build evaluation rows
            rows = []
            for symbol in shortlist:
                rows.append({
                    "symbol": symbol,
                    "mr_propensity": round(mr_propensity.get(symbol, 0.0), 6),
                    "in_shortlist": "Yes",
                })

            # Include non-shortlist symbols for reference
            for symbol, propensity in mr_propensity.items():
                if symbol not in shortlist:
                    rows.append({
                        "symbol": symbol,
                        "mr_propensity": round(propensity, 6),
                        "in_shortlist": "No",
                    })

            df_eval = pd.DataFrame(rows)
            df_eval.to_csv(eval_file, index=False)

            # Update metadata
            avg_propensity = np.mean(list(mr_propensity.values())) if mr_propensity else 0.0
            metadata_row = {
                'week_start_date': week_start.strftime("%Y-%m-%d"),
                'week_end_date': week_end.strftime("%Y-%m-%d"),
                'universe_size': len(mr_propensity),
                'shortlist_size': len(shortlist),
                'avg_mr_propensity': round(avg_propensity, 6),
                'eval_file': eval_file,
                'evaluated_at': datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                'trading_interval': self.trading_interval,
            }

            with open(self.metadata_file, 'a', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=[
                    'week_start_date', 'week_end_date', 'universe_size', 'shortlist_size',
                    'avg_mr_propensity', 'eval_file', 'evaluated_at', 'trading_interval'
                ])
                writer.writerow(metadata_row)

            print_success(f"[WeeklyEvaluator] Cached weekly eval to {eval_file}")

        except Exception as e:
            print_error(f"[WeeklyEvaluator] Cache save failed: {e}")

    def _load_cached_eval(
        self, week_start: datetime, week_end: datetime
    ) -> Optional[Tuple[List[str], Dict[str, float]]]:
        """Load cached weekly evaluation if available and valid for current config."""
        try:
            if not os.path.exists(self.metadata_file):
                return None

            df_meta = pd.read_csv(self.metadata_file)
            week_str = week_start.strftime("%Y-%m-%d")

            # Find matching week
            match = df_meta[df_meta['week_start_date'] == week_str]
            if match.empty:
                return None

            # Check for matching interval (invalidate cache if interval changed)
            if 'trading_interval' in match.columns:
                match = match[match['trading_interval'] == self.trading_interval]
                if match.empty:
                    print_info(f"[WeeklyEvaluator] Cache interval mismatch (need {self.trading_interval}), recomputing...")
                    return None

            # Sort by most recent first
            if 'evaluated_at' in match.columns:
                try:
                    match = match.sort_values('evaluated_at', ascending=False)
                except Exception:
                    pass

            # Try each cached entry
            for _, row in match.iterrows():
                eval_file = row.get('eval_file')
                if not isinstance(eval_file, str) or not os.path.exists(eval_file):
                    continue
                if os.path.getsize(eval_file) == 0:
                    continue

                try:
                    df_eval = pd.read_csv(eval_file)
                except Exception:
                    continue

                required_cols = {'symbol', 'mr_propensity', 'in_shortlist'}
                if df_eval.empty or not required_cols.issubset(set(df_eval.columns)):
                    continue

                shortlist = df_eval[df_eval['in_shortlist'] == 'Yes']['symbol'].tolist()
                mr_propensity = dict(zip(df_eval['symbol'], df_eval['mr_propensity']))
                return shortlist, mr_propensity

            return None

        except Exception as e:
            print_error(f"[WeeklyEvaluator] Cache load failed: {e}")
            return None

    def get_week_for_date(self, date: datetime) -> Tuple[datetime, datetime]:
        """Get week start (Monday) and end (Sunday) for a given date."""
        days_since_monday = date.weekday()
        week_start = date - timedelta(days=days_since_monday)
        week_start = week_start.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        week_end = week_start + timedelta(days=7)
        return week_start, week_end

    def print_eval_summary(self) -> None:
        """Print summary of cached evaluations."""
        try:
            if not os.path.exists(self.metadata_file):
                print_info("[WeeklyEvaluator] No cached evaluations yet.")
                return

            df_meta = pd.read_csv(self.metadata_file)
            print_success("\n" + "=" * 100)
            print_success("WEEKLY EVALUATIONS CACHE SUMMARY")
            print_success("=" * 100)
            print_success(f"Total weeks evaluated: {len(df_meta)}")
            print_success(f"Current trading interval: {self.trading_interval}")

            for _, row in df_meta.iterrows():
                interval = row.get('trading_interval', 'N/A')
                shortlist = row.get('shortlist_size', row.get('mr_eval_count', 'N/A'))
                print_info(
                    f"  Week {row['week_start_date']}: "
                    f"Universe={row['universe_size']}, "
                    f"Shortlist={shortlist}, "
                    f"Avg MR={row['avg_mr_propensity']:.4f} "
                    f"[{interval}]"
                )

            print_success("=" * 100 + "\n")

        except Exception as e:
            print_error(f"[WeeklyEvaluator] Summary failed: {e}")