# free signals: https://194-242-56-10.sslip.io/m/gh
"""
Centralized CSV and data file path configuration.
All CSV files should be organized under data/csv/ with logical subfolders.

Structure:
  data/csv/
    ├── evaluator_output/      (evaluator scores, universe evaluations)
    ├── logs/
    │   ├── signals/           (signal generation logs)
    │   ├── rest/              (REST API logs)
    │   └── ws/                (WebSocket logs)
    ├── trades/                (trader execution logs)
    ├── backtest_results/      (backtest summary and trade logs)
    └── cache/
        ├── candles/           (historical OHLCV cache)
        └── weekly_evals/      (weekly evaluation cache)
"""

import os
from pathlib import Path

# Base CSV directory
CSV_BASE_DIR = os.path.join("data", "csv")

# Ensure base directory exists
os.makedirs(CSV_BASE_DIR, exist_ok=True)

# ===== EVALUATOR OUTPUT =====
EVALUATOR_OUTPUT_DIR = os.path.join(CSV_BASE_DIR, "evaluator_output")
os.makedirs(EVALUATOR_OUTPUT_DIR, exist_ok=True)

# ===== LOGS =====
LOGS_BASE_DIR = os.path.join(CSV_BASE_DIR, "logs")

# Signal logs
SIGNALS_LOG_DIR = os.path.join(LOGS_BASE_DIR, "signals")
os.makedirs(SIGNALS_LOG_DIR, exist_ok=True)

# API REST logs
REST_LOG_DIR = os.path.join(LOGS_BASE_DIR, "rest")
os.makedirs(REST_LOG_DIR, exist_ok=True)

# WebSocket logs
WS_LOG_DIR = os.path.join(LOGS_BASE_DIR, "ws")
os.makedirs(WS_LOG_DIR, exist_ok=True)

# ===== TRADES =====
TRADES_DIR = os.path.join(CSV_BASE_DIR, "trades")
os.makedirs(TRADES_DIR, exist_ok=True)

# ===== BACKTEST RESULTS =====
BACKTEST_RESULTS_DIR = os.path.join(CSV_BASE_DIR, "backtest_results")
os.makedirs(BACKTEST_RESULTS_DIR, exist_ok=True)

# ===== CACHE =====
CACHE_BASE_DIR = os.path.join(CSV_BASE_DIR, "cache")

# Historical candles cache
CANDLES_CACHE_DIR = os.path.join(CACHE_BASE_DIR, "candles")
os.makedirs(CANDLES_CACHE_DIR, exist_ok=True)

# Weekly evaluations cache
WEEKLY_EVALS_CACHE_DIR = os.path.join(CACHE_BASE_DIR, "weekly_evals")
os.makedirs(WEEKLY_EVALS_CACHE_DIR, exist_ok=True)


# ===== CONVENIENCE FUNCTIONS =====
def get_evaluator_output_dir() -> str:
    """Get evaluator output directory."""
    return EVALUATOR_OUTPUT_DIR


def get_signals_log_dir() -> str:
    """Get signals log directory."""
    return SIGNALS_LOG_DIR


def get_rest_log_dir() -> str:
    """Get REST API log directory."""
    return REST_LOG_DIR


def get_ws_log_dir() -> str:
    """Get WebSocket log directory."""
    return WS_LOG_DIR


def get_trades_dir() -> str:
    """Get trades directory."""
    return TRADES_DIR


def get_backtest_results_dir() -> str:
    """Get backtest results directory."""
    return BACKTEST_RESULTS_DIR


def get_candles_cache_dir() -> str:
    """Get candles cache directory."""
    return CANDLES_CACHE_DIR


def get_weekly_evals_cache_dir() -> str:
    """Get weekly evaluations cache directory."""
    return WEEKLY_EVALS_CACHE_DIR
