# src/backtester/backtest_runner.py (UPDATED)
"""
Backtest Runner (Updated with Weekly Evaluator)
Uses fresh weekly universe/MR evaluations instead of stale historic data.
"""

import asyncio
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
import pandas as pd
import numpy as np
import os

from backtester import bt_config
from backtester.backtest_data_provider import BacktestDataProvider
from backtester.weekly_evaluator import WeeklyEvaluator
from utils.rich_output import print_info, print_error, print_success, print_warning
from signal_generators.signal_engine import SignalEngine
from signal_generators.data_streams import (
    candle_store_trading,
    candle_store_tracking,
    symbols_under_tracking,
    MAX_TRADING_HISTORY,
    MAX_TRACKING_HISTORY,
    TRADING_INTERVAL,
    TRACKING_INTERVAL,
)
import config


class BacktestDataStreams:
    """
    Mock DataStreams for backtesting.
    Populates tracking candle store from preloaded historical data instead of live websockets.
    """
    
    def __init__(self, symbol_data: Dict[str, Dict[str, pd.DataFrame]], current_time_ref: List[datetime]):
        """
        Args:
            symbol_data: Dict of symbol -> {"trading": df, "tracking": df}
            current_time_ref: Mutable list containing current backtest time [datetime]
        """
        self.symbol_data = symbol_data
        self.current_time_ref = current_time_ref  # Reference to current simulation time
        self._symbol_pointer_tracking: Dict[str, int] = {}
    
    async def start_tracking_monitoring(self, symbol: str):
        """Start tracking monitoring for a symbol - populate tracking store from historical data."""
        if symbol in symbols_under_tracking:
            return
        
        symbols_under_tracking.add(symbol)
        
        # Seed tracking store with data up to current simulation time
        data_pack = self.symbol_data.get(symbol)
        if not data_pack:
            return
        
        df_tracking = data_pack.get("tracking")
        if df_tracking is None or df_tracking.empty:
            return
        
        current_time = self.current_time_ref[0]
        dq = candle_store_tracking.setdefault(symbol, deque(maxlen=MAX_TRACKING_HISTORY))
        dq.clear()
        
        # Add all tracking candles up to current time
        for idx in range(len(df_tracking)):
            row = df_tracking.iloc[idx]
            if row["timestamp"] <= current_time:
                dq.append(self._row_to_store_entry(row))
            else:
                break
        
        self._symbol_pointer_tracking[symbol] = len(dq)
    
    def stop_tracking_monitoring(self, symbol: str):
        """Stop tracking monitoring for a symbol."""
        symbols_under_tracking.discard(symbol)
    
    def update_tracking_stores(self, current_time: datetime) -> bool:
        """Update all tracking stores for symbols under monitoring. Returns True if any updated."""
        updated = False
        for symbol in list(symbols_under_tracking):
            data_pack = self.symbol_data.get(symbol)
            if not data_pack:
                continue
            
            df_tracking = data_pack.get("tracking")
            if df_tracking is None or df_tracking.empty:
                continue
            
            idx = self._symbol_pointer_tracking.get(symbol, 0)
            total = len(df_tracking)
            dq = candle_store_tracking.setdefault(symbol, deque(maxlen=MAX_TRACKING_HISTORY))
            
            while idx < total and df_tracking.iloc[idx]["timestamp"] <= current_time:
                dq.append(self._row_to_store_entry(df_tracking.iloc[idx]))
                idx += 1
                updated = True
            
            self._symbol_pointer_tracking[symbol] = idx
        
        return updated
    
    @staticmethod
    def _row_to_store_entry(row: pd.Series) -> Dict[str, float]:
        return {
            "t": int(row["t"]),
            "o": float(row["open"]),
            "h": float(row["high"]),
            "l": float(row["low"]),
            "c": float(row["close"]),
            "v": float(row["volume"]),
            "q": float(row["quote_asset_volume"]),
        }


class BacktestSignalCollector:
    """Collects signals produced by SignalEngine during backtests."""

    def __init__(self) -> None:
        self._buffer: List[Dict[str, Any]] = []

    def submit_signal(self, signal: Dict[str, Any]) -> None:
        if signal:
            self._buffer.append(signal)

    def drain(self) -> List[Dict[str, Any]]:
        pending = self._buffer
        self._buffer = []
        return pending


class BacktestRunner:
    """
    Executes backtest using historical data with intelligent caching.
    - Uses WeeklyEvaluator to get fresh universe/MR evals for each week
    - Prevents using 6-month-old evaluations on current backtest
    - Supports both trading and tracking timeframes (same as live)
    """

    def __init__(self, universe: List[str]):
        self.universe = universe
        self.data_provider = BacktestDataProvider()
        self.weekly_evaluator = WeeklyEvaluator()
        self.trades: List[Dict] = []
        self.session_results: List[Dict] = []
        self.all_pnls: List[float] = []
        self.symbol_data: Dict[str, Dict[str, pd.DataFrame]] = {}
        self.signal_queue: asyncio.Queue = asyncio.Queue()
        self.signal_collector = BacktestSignalCollector()
        
        # Current simulation time (mutable reference for BacktestDataStreams)
        self._current_time_ref: List[datetime] = [datetime.now(timezone.utc)]
        
        # Mock data streams for tracking timeframe (will be initialized after data load)
        self.backtest_data_streams: Optional[BacktestDataStreams] = None
        
        self.signal_engine = SignalEngine(
            event_queue=self.signal_queue,
            long_trader=self.signal_collector,
            short_trader=None,
            signal_logger=None,
            rebuild_interval_seconds=int(1e9),
            data_streams=None,  # Will be set after data load
        )
        self.current_shortlist: List[str] = []
        self._symbol_pointer_trading: Dict[str, int] = {}
        self.processed_signal_ids: set[str] = set()
        self.interval_minutes = self._interval_to_minutes(config.TRADING_CANDLE_INTERVAL)
        self.tracking_interval_minutes = self._interval_to_minutes(config.TRACKING_CANDLE_INTERVAL)
        os.makedirs(bt_config.BACKTEST_RESULTS_PATH, exist_ok=True)

    async def run(self):
        """Execute full backtest with weekly evaluations."""
        print_info("[Backtester] Starting backtest run with weekly evaluations...")
        print_info(f"[Backtester] Initial universe: {len(self.universe)} symbols")

        sessions_to_run = []
        if bt_config.TRADE_EU:
            sessions_to_run.append(("EU", 8, 16))
        if bt_config.TRADE_US:
            sessions_to_run.append(("US", 16, 24))
        if bt_config.TRADE_OVERLAP:
            sessions_to_run.append(("OVERLAP", 12, 20))

        # Parse backtest period
        start_date = datetime.strptime(
            f"{bt_config.YEAR_BACKTEST}-{bt_config.START_MONTH}",
            "%Y-%m.%d"
        ).replace(tzinfo=timezone.utc)
        end_date = datetime.strptime(
            f"{bt_config.YEAR_BACKTEST}-{bt_config.END_MONTH}",
            "%Y-%m.%d"
        ).replace(tzinfo=timezone.utc)

        workdays = self._generate_workdays(start_date, end_date)
        print_info(f"[Backtester] Workdays in range: {len(workdays)}")

        # Group workdays by week
        weeks = self._group_by_weeks(workdays)
        print_info(f"[Backtester] Number of weeks: {len(weeks)}")
        print_info("")

        # Preload all historical data with caching (both trading and tracking timeframes)
        print_info("[Backtester] Preloading historical candle data (with caching)...\n")
        trading_interval = config.TRADING_CANDLE_INTERVAL
        tracking_interval = config.TRACKING_CANDLE_INTERVAL
        symbol_data: Dict[str, Dict[str, pd.DataFrame]] = {}
        
        for idx, symbol in enumerate(self.universe, 1):
            print_info(f"[Backtester] [{idx}/{len(self.universe)}] {symbol}...")
            
            # Load trading timeframe (e.g., 15m)
            df_trading = await self.data_provider.load_or_fetch(symbol, start_date, end_date, interval=trading_interval)
            if df_trading is None or df_trading.empty:
                print_error(f"[Backtester] Insufficient trading data for {symbol}, skipping")
                continue
            
            # Load tracking timeframe (e.g., 1m) - needed for BB proximity monitoring
            df_tracking = await self.data_provider.load_or_fetch(symbol, start_date, end_date, interval=tracking_interval)
            if df_tracking is None or df_tracking.empty:
                print_warning(f"[Backtester] No tracking data for {symbol}, will use trading-only mode")
                symbol_data[symbol] = {"trading": df_trading, "tracking": None}
            else:
                symbol_data[symbol] = {"trading": df_trading, "tracking": df_tracking}

        self.symbol_data = symbol_data
        
        # Initialize mock data streams for tracking timeframe support
        self.backtest_data_streams = BacktestDataStreams(self.symbol_data, self._current_time_ref)
        self.signal_engine.data_streams = self.backtest_data_streams

        print_success(
            f"\n[Backtester] Loaded candle data for {len(symbol_data)}/{len(self.universe)} symbols"
        )
        print_info(f"[Backtester] Trading interval: {trading_interval}, Tracking interval: {tracking_interval}")
        self.data_provider.print_cache_info()
        print_info("")

        # Run each week with fresh evaluations
        for week_idx, (week_start, week_end, week_days) in enumerate(weeks, 1):
            print_success(f"\n[Backtester] WEEK {week_idx}/{len(weeks)}: {week_start.date()} to {week_end.date()}")
            print_info(f"[Backtester] Evaluating universe for this week...")

            # Get fresh weekly evaluation
            shortlist, mr_propensity = await self.weekly_evaluator.evaluate_week(week_start, week_end)
            if not shortlist:
                print_error(f"[Backtester] No shortlist for week {week_start.date()}, skipping")
                continue

            print_success(f"[Backtester] Weekly shortlist: {len(shortlist)} symbols")

            active_shortlist = self._prepare_week(shortlist)
            if not active_shortlist:
                print_error(f"[Backtester] No usable symbols with cached data for week {week_start.date()}, skipping")
                continue
            week_label = str(week_start.date())

            # Run each session for this week's days
            for session_name, start_hour, end_hour in sessions_to_run:
                print_info(f"\n  [Session {session_name}] ({start_hour:02d}:00–{end_hour:02d}:00 UTC)")
                session_pnls = []
                session_win_count = 0
                session_loss_count = 0
                session_trades_count = 0

                for day in week_days:
                    pnl, trades_count, wins, losses = await self._run_session_day(
                        active_shortlist, day, start_hour, end_hour, session_name, week_label
                    )
                    session_pnls.append(pnl)
                    session_trades_count += trades_count
                    session_win_count += wins
                    session_loss_count += losses

                total_session_pnl = sum(session_pnls)
                avg_session_pnl = np.mean(session_pnls) if session_pnls else 0.0
                win_rate = (session_win_count / (session_win_count + session_loss_count) * 100) \
                    if (session_win_count + session_loss_count) > 0 else 0.0

                result = {
                    "week": f"{week_start.date()}",
                    "session": session_name,
                    "total_pnl": total_session_pnl,
                    "avg_daily_pnl": avg_session_pnl,
                    "total_trades": session_trades_count,
                    "winning_trades": session_win_count,
                    "losing_trades": session_loss_count,
                    "win_rate_pct": win_rate,
                    "num_days": len(week_days),
                    "shortlist_size": len(active_shortlist),
                }
                self.session_results.append(result)

                if bt_config.SHOW_SESSION_SUMMARY:
                    print_success(
                        f"    [Week {week_start.date()}] {session_name}: "
                        f"PNL={total_session_pnl:+.2f} | AvgDaily={avg_session_pnl:+.2f} | "
                        f"Trades={session_trades_count} | WinRate={win_rate:.1f}%"
                    )

            # After finishing all sessions in the week, print consolidated weekly PnL summary
            weekly_total_pnl = sum(r["total_pnl"] for r in self.session_results if r["week"] == str(week_start.date()))
            weekly_total_trades = sum(r["total_trades"] for r in self.session_results if r["week"] == str(week_start.date()))
            print_success(f"\n[Backtester] WEEKLY SUMMARY {week_start.date()}: PNL={weekly_total_pnl:+.2f} | Trades={weekly_total_trades}")

        self.weekly_evaluator.print_eval_summary()
        self._print_summary()
        if bt_config.SAVE_TRADE_DETAILS:
            self._save_trades_csv()
        self._save_session_csv()
        if bt_config.PLOT_EQUITY_CURVE:
            self._plot_equity_curve()

    def _generate_workdays(self, start: datetime, end: datetime) -> List[datetime]:
        """Generate list of workdays."""
        dates = []
        current = start
        while current <= end:
            if not bt_config.INCLUDE_WEEKENDS and current.weekday() >= 5:
                current += timedelta(days=1)
                continue
            dates.append(current)
            current += timedelta(days=1)
        return dates

    def _group_by_weeks(self, dates: List[datetime]) -> List[Tuple[datetime, datetime, List[datetime]]]:
        """Group dates by week (Mon-Sun)."""
        weeks = []
        if not dates:
            return weeks

        current_week_start = None
        current_week_days = []

        for date in dates:
            week_start = date - timedelta(days=date.weekday())
            week_start = week_start.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)

            if current_week_start is None:
                current_week_start = week_start
                current_week_days = [date]
            elif week_start == current_week_start:
                current_week_days.append(date)
            else:
                # Week boundary crossed
                week_end = current_week_start + timedelta(days=7)
                weeks.append((current_week_start, week_end, current_week_days))
                current_week_start = week_start
                current_week_days = [date]

        # Final week
        if current_week_days:
            week_end = current_week_start + timedelta(days=7)
            weeks.append((current_week_start, week_end, current_week_days))

        return weeks

    def _prepare_week(self, shortlist: List[str]) -> List[str]:
        """Filter shortlist to symbols with cached data and reset SignalEngine state."""
        available = [s for s in shortlist if s in self.symbol_data]
        missing = sorted(set(shortlist) - set(available))
        if missing:
            preview = ", ".join(missing[:5])
            if len(missing) > 5:
                preview += ", ..."
            print_warning(f"[Backtester] Missing cached data for {len(missing)} symbols: {preview}")

        self.current_shortlist = available
        self.signal_engine._shortlist = list(available)
        self.signal_engine._last_candle_ts_trading = {}
        self.signal_engine._last_signal_params = {}
        self.signal_engine._proximity_candidates = {}  # Clear proximity candidates
        self.signal_engine._ride_suppressed = set()  # Clear ride suppression
        self.signal_engine._last_rebuild_ts = datetime.now(timezone.utc).timestamp()
        self.signal_collector.drain()
        self.processed_signal_ids = set()

        self._symbol_pointer_trading = {s: 0 for s in available}

        # Clear trading timeframe stores
        for sym in list(candle_store_trading.keys()):
            if sym not in available:
                candle_store_trading.pop(sym, None)

        for sym in available:
            candle_store_trading[sym] = deque(maxlen=MAX_TRADING_HISTORY)

        # Clear tracking timeframe stores and monitoring state
        candle_store_tracking.clear()
        symbols_under_tracking.clear()
        if self.backtest_data_streams:
            self.backtest_data_streams._symbol_pointer_tracking = {}

        return available

    async def _run_session_day(self, shortlist: List[str], day: datetime, start_hour: int,
                               end_hour: int, session_name: str, week_label: str) -> Tuple[float, int, int, int]:
        """Run backtest for a single session/day using shared SignalEngine."""
        session_pnl = 0.0
        trades_count = 0
        win_count = 0
        loss_count = 0
        session_trade_pnls: List[float] = []

        day_start = day.replace(hour=start_hour, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        # Handle hour 24 as midnight of next day
        if end_hour >= 24:
            day_end = day.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=timezone.utc) + timedelta(days=1)
        else:
            day_end = day.replace(hour=end_hour, minute=0, second=0, microsecond=0, tzinfo=timezone.utc)
        if day_end <= day_start:
            day_end += timedelta(days=1)

        current_time = day_start
        step = timedelta(minutes=self.interval_minutes)

        while current_time < day_end:
            # Update current time reference for BacktestDataStreams
            self._current_time_ref[0] = current_time
            
            # Update trading timeframe stores
            new_data = self._update_data_stores_for_time(shortlist, current_time)
            
            # Update tracking timeframe stores for symbols under monitoring
            if self.backtest_data_streams:
                self.backtest_data_streams.update_tracking_stores(current_time)
            
            if not new_data:
                current_time += step
                continue

            await self.signal_engine.batch_scan()
            signals = self.signal_collector.drain()
            if not signals:
                current_time += step
                continue

            for signal_row in signals:
                signal_id = str(signal_row.get("Signal ID") or "")
                if not signal_id or signal_id in self.processed_signal_ids:
                    continue
                self.processed_signal_ids.add(signal_id)

                trade_pnl, trade_record = self._simulate_trade(signal_row, session_name, current_time, week_label)
                if trade_record is None:
                    continue

                session_pnl += trade_pnl
                session_trade_pnls.append(trade_pnl)
                trades_count += 1
                if trade_record["pnl_usd"] > 0:
                    win_count += 1
                elif trade_record["pnl_usd"] < 0:
                    loss_count += 1
                self.trades.append(trade_record)

            current_time += step

        if session_trade_pnls:
            self.all_pnls.extend(session_trade_pnls)

        return session_pnl, trades_count, win_count, loss_count

    def _update_data_stores_for_time(self, symbols: List[str], current_time: datetime) -> bool:
        """Append historical candles up to current_time for all symbols. Returns True if any candle added."""
        new_data = False
        for symbol in symbols:
            if self._update_symbol_store(symbol, current_time):
                new_data = True
        return new_data

    def _update_symbol_store(self, symbol: str, current_time: datetime) -> bool:
        data_pack = self.symbol_data.get(symbol)
        if not data_pack:
            return False

        updated = False

        # Use trading interval data
        df_trading = data_pack.get("trading")
        if df_trading is not None and not df_trading.empty:
            idx = self._symbol_pointer_trading.get(symbol, 0)
            total = len(df_trading)
            dq = candle_store_trading.setdefault(symbol, deque(maxlen=MAX_TRADING_HISTORY))
            while idx < total and df_trading.iloc[idx]["timestamp"] <= current_time:
                dq.append(self._row_to_store_entry(df_trading.iloc[idx]))
                idx += 1
                updated = True
            self._symbol_pointer_trading[symbol] = idx

        return updated

    @staticmethod
    def _row_to_store_entry(row: pd.Series) -> Dict[str, float]:
        return {
            "t": int(row["t"]),
            "o": float(row["open"]),
            "h": float(row["high"]),
            "l": float(row["low"]),
            "c": float(row["close"]),
            "v": float(row["volume"]),
            "q": float(row["quote_asset_volume"]),
        }

    def _simulate_trade(self, signal_row: Dict[str, Any], session_name: str,
                        current_time: datetime, week_label: str) -> Tuple[float, Optional[Dict[str, Any]]]:
        """
        Simulate a trade and record all spec-required fields.
        
        Uses same field names as live signal_engine to ensure backtester
        collects identical pre-trade and post-trade analysis data.
        """
        # Extract fields using NEW signal_engine field names (fail fast if missing)
        symbol = str(signal_row.get("symbol", "")).upper()
        direction = str(signal_row.get("direction", "")).upper()
        entry_price = float(signal_row.get("entry_price", 0.0))
        take_profit = float(signal_row.get("take_profit", 0.0))
        stop_loss = float(signal_row.get("stop_loss", 0.0))
        position_size = float(signal_row.get("position_size_usd", 0.0))

        if not symbol or position_size <= 0 or entry_price <= 0 or take_profit <= 0 or direction not in {"LONG", "SHORT"}:
            return 0.0, None

        fee_rate = bt_config.TRADING_FEE_BPS / 10000.0
        quantity = position_size / entry_price
        entry_fee = position_size * fee_rate
        exit_fee = position_size * fee_rate

        if direction == "LONG":
            pnl_usd = position_size * ((take_profit - entry_price) / entry_price) - entry_fee - exit_fee
            exit_price = take_profit
        else:
            pnl_usd = position_size * ((entry_price - take_profit) / entry_price) - entry_fee - exit_fee
            exit_price = take_profit

        # Build trade record with ALL spec-required fields (matching signal_trade_logger.py)
        trade_record = {
            # Core identification (matches live trader)
            "signal_id": signal_row.get("signal_id"),
            "week": week_label,
            "session": session_name,
            "symbol": symbol,
            "direction": direction,
            "entry_type": signal_row.get("entry_type", ""),
            "timestamp": signal_row.get("timestamp", current_time.isoformat()),
            "evaluated_at": current_time.isoformat(),
            
            # Trade parameters
            "entry_price": entry_price,
            "exit_price": exit_price,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "quantity": quantity,
            "position_size_usd": position_size,
            "confidence": float(signal_row.get("confidence", 0.0)),
            "risk_reward_estimate": float(signal_row.get("risk_reward_estimate", 0.0)),
            
            # Execution results
            "fees_usd": entry_fee + exit_fee,
            "pnl_usd": pnl_usd,
            "pnl_pct": (pnl_usd / position_size) * 100.0 if position_size > 0 else 0.0,
            
            # Bollinger Band metrics (pre-trade analysis)
            "bb_upper": signal_row.get("bb_upper"),
            "bb_lower": signal_row.get("bb_lower"),
            "bb_mid": signal_row.get("bb_mid"),
            "percent_b": signal_row.get("percent_b"),
            "bb_width": signal_row.get("bb_width"),
            "bb_progress": signal_row.get("bb_progress"),
            "band_width_pct": signal_row.get("band_width_pct"),
            
            # Technical indicators (trading timeframe)
            "sma_slope_trading": signal_row.get("sma_slope_trading"),
            "atr_14_trading": signal_row.get("atr_14_trading"),
            "atr_50_trading": signal_row.get("atr_50_trading"),
            "atr_14_tracking": signal_row.get("atr_14_tracking"),
            "z_score": signal_row.get("z_score"),
            "rsi": signal_row.get("rsi"),
            
            # Volume
            "vol_ratio": signal_row.get("vol_ratio"),
            "vol_spike": signal_row.get("vol_spike"),
            
            # Candlestick patterns
            "candlestick_flag": signal_row.get("candlestick_flag"),
            
            # Regime
            "regime_state": signal_row.get("regime_state"),
            "regime_2h": signal_row.get("regime_2h"),
            "regime_8h": signal_row.get("regime_8h"),
            
            # Reversal signals (tracking timeframe entry confirmation)
            "reversal_pattern": signal_row.get("reversal_pattern"),
            "volatility_contraction": signal_row.get("volatility_contraction"),
            "momentum_flip": signal_row.get("momentum_flip"),
            "volume_exhaustion": signal_row.get("volume_exhaustion"),
            
            # Probability/expected move
            "probability_of_reversion": signal_row.get("probability_of_reversion"),
            "expected_move_pct": signal_row.get("expected_move_pct"),
            "distance_from_midline": signal_row.get("distance_from_midline"),
            "distance_outside_band": signal_row.get("distance_outside_band"),
        }

        return pnl_usd, trade_record

    @staticmethod
    def _interval_to_minutes(interval: str) -> int:
        interval = interval.strip().lower()
        if interval.endswith("m"):
            value = int(interval[:-1] or 0)
            return max(1, value)
        if interval.endswith("h"):
            value = int(interval[:-1] or 0)
            return max(1, value * 60)
        if interval.endswith("d"):
            value = int(interval[:-1] or 0)
            return max(1, value * 1440)
        return 1

    def _print_summary(self):
        """Print backtest summary."""
        print_success("\n" + "="*100)
        print_success("BACKTEST SUMMARY (BY WEEK + SESSION)")
        print_success("="*100)

        weeks_summary = {}
        for result in self.session_results:
            week = result["week"]
            if week not in weeks_summary:
                weeks_summary[week] = {"pnl": 0, "trades": 0, "wins": 0}
            weeks_summary[week]["pnl"] += result["total_pnl"]
            weeks_summary[week]["trades"] += result["total_trades"]
            weeks_summary[week]["wins"] += result["winning_trades"]

        for week in sorted(weeks_summary.keys()):
            data = weeks_summary[week]
            print_success(f"Week {week}: PNL={data['pnl']:+.2f}, Trades={data['trades']}, Wins={data['wins']}")

        total_pnl = sum(r["total_pnl"] for r in self.session_results)
        total_trades = sum(r["total_trades"] for r in self.session_results)
        print_success(f"\nTotal: PNL={total_pnl:+.2f} USD | Trades={total_trades}")
        print_success("="*100 + "\n")

    def _save_trades_csv(self):
        """Save trades to CSV with all spec-required fields (matching live signal_trade_logger)."""
        if not self.trades:
            return
        try:
            df_trades = pd.DataFrame(self.trades)
            # Ensure consistent ordering of key columns (matches signal_trade_logger.py spec)
            preferred_cols = [
                # Core identification
                "signal_id",
                "week",
                "session",
                "timestamp",
                "evaluated_at",
                "symbol",
                "direction",
                "entry_type",
                
                # Trade parameters
                "entry_price",
                "exit_price",
                "stop_loss",
                "take_profit",
                "quantity",
                "position_size_usd",
                "confidence",
                "risk_reward_estimate",
                
                # Execution results
                "fees_usd",
                "pnl_usd",
                "pnl_pct",
                
                # Bollinger Band metrics
                "bb_upper",
                "bb_lower",
                "bb_mid",
                "percent_b",
                "bb_width",
                "bb_progress",
                "band_width_pct",
                
                # Technical indicators (trading timeframe)
                "sma_slope_trading",
                "atr_14_trading",
                "atr_50_trading",
                "atr_14_tracking",
                "z_score",
                "rsi",
                
                # Volume
                "vol_ratio",
                "vol_spike",
                
                # Candlestick patterns
                "candlestick_flag",
                
                # Regime
                "regime_state",
                "regime_2h",
                "regime_8h",
                
                # Reversal signals
                "reversal_pattern",
                "volatility_contraction",
                "momentum_flip",
                "volume_exhaustion",
                
                # Probability/expected move
                "probability_of_reversion",
                "expected_move_pct",
                "distance_from_midline",
                "distance_outside_band",
            ]
            for c in preferred_cols:
                if c not in df_trades.columns:
                    df_trades[c] = None
            df_trades = df_trades[preferred_cols + [c for c in df_trades.columns if c not in preferred_cols]]
            df_trades.to_csv(bt_config.BACKTEST_TRADE_LOG, index=False)
            print_info(f"[Backtester] Trades saved to {bt_config.BACKTEST_TRADE_LOG}")
        except Exception as e:
            print_error(f"[Backtester] Trade save failed: {e}")

    def _save_session_csv(self):
        """Save session results to CSV."""
        if not self.session_results:
            return
        try:
            df_sessions = pd.DataFrame(self.session_results)
            df_sessions.to_csv(bt_config.BACKTEST_LOG_FILE, index=False)
            print_info(f"[Backtester] Session results saved to {bt_config.BACKTEST_LOG_FILE}")
        except Exception as e:
            print_error(f"[Backtester] Session save failed: {e}")

    def _plot_equity_curve(self):
        """Plot equity curve."""
        if not self.all_pnls:
            return
        try:
            import matplotlib.pyplot as plt
            cumulative_pnl = np.cumsum(self.all_pnls)
            plt.figure(figsize=(14, 6))
            plt.plot(cumulative_pnl, label="Cumulative PNL (USD)")
            plt.xlabel("Trade #")
            plt.ylabel("Cumulative PNL (USD)")
            plt.title("Backtest Equity Curve")
            plt.legend()
            plt.grid(True, alpha=0.3)
            plot_file = f"{bt_config.BACKTEST_RESULTS_PATH}equity_curve_{int(datetime.now(timezone.utc).timestamp())}.png"
            plt.savefig(plot_file, dpi=100, bbox_inches="tight")
            print_info(f"[Backtester] Equity curve saved to {plot_file}")
            plt.close()
        except ImportError:
            print_error("[Backtester] matplotlib not available")
        except Exception as e:
            print_error(f"[Backtester] Plot failed: {e}")