# src/backtester/bt_config.py
"""
Backtester configuration.
Controls session windows, date ranges, balance, fees, output paths, and metadata logging.
"""

from datetime import datetime
import os
from data_paths import BACKTEST_RESULTS_DIR

# --- Trading Sessions (choose which to simulate) ---
TRADE_EU = True           # European Session (08:00–16:00 UTC)
TRADE_US = True          # US Session (16:00–24:00 UTC)
TRADE_OVERLAP = False      # Overlap (12:00–20:00 UTC)

# --- Backtest Timeframe ---
YEAR_BACKTEST = 2025
START_MONTH = "05.01"     # DD.MM format
END_MONTH = "10.31"       # DD.MM format

# --- Session Parameters ---
STARTING_BALANCE_SESSION = 10000.0  # USD per session
TRADING_FEE_BPS = 0.1               # Basis points (0.1 = 0.001 = 0.1%)

# --- Backtest Engine Settings ---
timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
BACKTEST_MODE = True
# Note: Backtester uses config.TRADING_TIMEFRAME_MINUTES for stepping interval
BACKTEST_RESULTS_PATH = BACKTEST_RESULTS_DIR + os.sep
BACKTEST_LOG_FILE = os.path.join(BACKTEST_RESULTS_DIR, f"backtest_log_{timestamp}.csv")
BACKTEST_TRADE_LOG = os.path.join(BACKTEST_RESULTS_DIR, f"trades_{timestamp}.csv")

# --- Simulation Behaviour ---
INCLUDE_WEEKENDS = False
SAVE_TRADE_DETAILS = True
PLOT_EQUITY_CURVE = False
SHOW_SESSION_SUMMARY = True

# --- Metadata Controls ---
INCLUDE_REGIME_METADATA = True
INCLUDE_SIGNAL_METADATA = True
VERBOSE = True  # Print detailed logs during backtest

# --- Session time windows (UTC) ---
SESSION_WINDOWS = {
    "EU": {"start": 8, "end": 16},        # 08:00–16:00 UTC
    "US": {"start": 16, "end": 24},       # 16:00–24:00 UTC
    "OVERLAP": {"start": 12, "end": 20},  # 12:00–20:00 UTC
}