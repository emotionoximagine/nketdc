# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
# src/backtester/main.py
"""
Entry point for backtester.
Run: python src/backtester/main.py
"""

import sys
import os

if 'src' not in sys.path:
    sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import asyncio
from datetime import datetime, timezone
from backtester import bt_config
from backtester.backtest_runner import BacktestRunner
from evaluators.universe_selector import select_universe
from utils.rich_output import print_info, print_error, print_success
import config


def print_backtest_header():
    """Print distinctive backtest header."""
    print_success("\n" + "=" * 100)
    print_success("BACKTEST SESSION INITIATED")
    print_success("=" * 100)
    print_success(f"[MODE]                    : REST/HISTORICAL (no live streaming)")
    print_success(f"[DATA SOURCE]             : Broker REST API (historical candles)")
    print_success(f"[BACKTEST WINDOW]         : {bt_config.START_MONTH}/{bt_config.YEAR_BACKTEST} to {bt_config.END_MONTH}/{bt_config.YEAR_BACKTEST}")
    print_success(f"[TRADING TIMEFRAME]       : {config.TRADING_TIMEFRAME_MINUTES} minutes ({config.TRADING_CANDLE_INTERVAL})")
    print_success(f"[TRACKING TIMEFRAME]      : {config.TRACKING_TIMEFRAME_MINUTES} minutes ({config.TRACKING_CANDLE_INTERVAL})")
    print_success(f"[STARTING BALANCE]        : {bt_config.STARTING_BALANCE_SESSION:,.2f} USD")
    print_success(f"[TRADING FEE]             : {bt_config.TRADING_FEE_BPS} bps ({bt_config.TRADING_FEE_BPS / 10000 * 100:.3f}%)")

    sessions_list = []
    if bt_config.TRADE_EU:
        sessions_list.append(f"EU (08:00-16:00 UTC)")
    if bt_config.TRADE_US:
        sessions_list.append(f"US (16:00-24:00 UTC)")
    if bt_config.TRADE_OVERLAP:
        sessions_list.append(f"OVERLAP (12:00-20:00 UTC)")

    print_success(f"[TRADING SESSIONS]        : {', '.join(sessions_list)}")
    print_success(f"[INCLUDE WEEKENDS]        : {'Yes' if bt_config.INCLUDE_WEEKENDS else 'No (Mon-Fri only)'}")
    print_success(f"[SAVE TRADE DETAILS]      : {'Yes' if bt_config.SAVE_TRADE_DETAILS else 'No'}")
    print_success(f"[PLOT EQUITY CURVE]       : {'Yes' if bt_config.PLOT_EQUITY_CURVE else 'No'}")
    print_success(f"[OUTPUT PATH]             : {bt_config.BACKTEST_RESULTS_PATH}")
    print_success(f"[RUN TIMESTAMP]           : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
    print_success("=" * 100 + "\n")


def print_system_config():
    """Print live system config."""
    print_info("[System Config] Live engine settings applied to backtest:")
    print_info(f"  - BB_PERIOD               : {config.BBANDS_PERIOD}")
    print_info(f"  - BB_STD_DEV              : {config.BBANDS_STD_DEV}")
    print_info(f"  - BB_TOUCH_THRESHOLD      : {config.BB_TOUCH_THRESHOLD}")
    print_info(f"  - BB_PROXIMITY_MIN        : {config.BB_PROXIMITY_MIN}")
    print_info(f"  - MIN_EXPECTED_MOVE_PCT   : {config.MIN_EXPECTED_MOVE_PCT}%")


async def main():
    """Main async entry point."""
    print_backtest_header()

    print_info("[Backtester] Initializing backtester engine...")
    print_system_config()
    print_info("")

    try:
        universe = select_universe()
        if not universe:
            print_error("[Backtester] Failed to load universe.")
            return
        print_success(f"[Backtester] Universe loaded: {len(universe)} symbols")
    except Exception as e:
        print_error(f"[Backtester] Error loading universe: {e}")
        return

    print_info("[Backtester] Preparing historical data provider...")
    print_info(f"[Backtester] Data source: Broker REST API")
    print_info(f"[Backtester] Time range: {bt_config.START_MONTH}/{bt_config.YEAR_BACKTEST} → {bt_config.END_MONTH}/{bt_config.YEAR_BACKTEST}")
    print_info("")

    try:
        runner = BacktestRunner(universe)
        print_info("[Backtester] Starting backtest run...")
        print_info("[Backtester] Data mode: REST/Historical (no live websocket)")
        print_info("")

        await runner.run()

        print_success("[Backtester] ✓ Backtest complete!")
        print_success(f"[Backtester] Results saved to: {bt_config.BACKTEST_RESULTS_PATH}")

    except KeyboardInterrupt:
        print_error("\n[Backtester] Backtest interrupted by user.")
        return
    except Exception as e:
        print_error(f"[Backtester] Fatal error: {e}")
        import traceback
        traceback.print_exc()
        return


if __name__ == "__main__":
    asyncio.run(main())