# -- Broker API Configuration --

import os

# Keys are loaded from environment variables - never hardcode credentials here.

# Testnet (default)
TESTNET_API_KEY = os.environ.get("BROKER_TESTNET_API_KEY", "")
TESTNET_API_SECRET = os.environ.get("BROKER_TESTNET_API_SECRET", "")

BROKER_DEMO_API_KEY = os.environ.get("BROKER_DEMO_API_KEY", "")
BROKER_DEMO_API_SECRET = os.environ.get("BROKER_DEMO_API_SECRET", "")

# Live
BROKER_API_KEY = os.environ.get("BROKER_API_KEY", "")
BROKER_API_SECRET = os.environ.get("BROKER_API_SECRET", "")

# ═════════════════════════════════════════════════════════════════════════════════════════════════
# TRADING ENVIRONMENT & API SELECTION
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# Environment selection (ONLY these 3 are supported)
# Options: "TESTNET" (live demo trading), "DEMO" (simulated, no execution), "LIVE" (real trading)
CHOSEN_API = "LIVE"

# Enable actual order execution
# True = submit real orders (only works for TESTNET), False = paper mode simulation
ACTIVATE_TRADER = False

PENALIZE_EXCLUDED_QUOTES = True       # If True, reduces signal scores on pairs quoting non-tradable codes


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# ACCOUNT BALANCES (for position sizing & logging - real trading uses live API balances)
# ═════════════════════════════════════════════════════════════════════════════════════════════════

HARDCODED_LIVE_BALANCE = 100_000.0         # Live balance for position sizing
HARDCODED_DEMO_BALANCE = 100_000.0         # Demo balance for position sizing
HARDCODED_TESTNET_BALANCE = 5_000.0        # Broker testnet default, adjust if refilled


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# CANDLE TIMEFRAMES (all timing derives from these base values)
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# Base timeframe definitions (in MINUTES - single source of truth)
TRADING_TIMEFRAME_MINUTES = 15             # Primary: MR evaluation, signal generation, charting
TRACKING_TIMEFRAME_MINUTES = 1             # Secondary: BB proximity monitoring, entry timing, MFE/MAE

# Derived: String format for the broker API (e.g., "15m", "1m")
TRADING_CANDLE_INTERVAL = f"{TRADING_TIMEFRAME_MINUTES}m"
TRACKING_CANDLE_INTERVAL = f"{TRACKING_TIMEFRAME_MINUTES}m"

# Derived: Seconds for time calculations
TRADING_TIMEFRAME_SECONDS = TRADING_TIMEFRAME_MINUTES * 60
TRACKING_TIMEFRAME_SECONDS = TRACKING_TIMEFRAME_MINUTES * 60

# Timing derived from candles (uses base minute values)
SIGNAL_SCAN_INTERVAL_SECONDS = TRADING_TIMEFRAME_SECONDS  # Scan every trading candle close
SHORTLIST_REBUILD_CANDLES = 16              # Rebuild shortlist every N trading candles
SHORTLIST_REBUILD_SECONDS = SHORTLIST_REBUILD_CANDLES * TRADING_TIMEFRAME_SECONDS  # 16 × 15m = 4h


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# TECHNICAL INDICATORS
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# Technical analysis periods
BBANDS_PERIOD = 20                         # Bollinger Bands period
BBANDS_STD_DEV = 2.0                       # Bollinger Bands standard deviations
RSI_PERIOD = 14                            # Relative Strength Index period
Z_SCORE_PERIOD = 20                        # Z-Score calculation period
SMA_PERIOD = 20                            # Simple Moving Average period

# Data history windows
EVALUATOR_HISTORY_HOURS = 48               # Hours of data to fetch for MR evaluation

# Websocket & data stream config
MAX_CANDLE_HISTORY = 200                   # Max candles stored in memory per symbol
MAX_BATCH_SIZE = 10                        # Max symbols per websocket batch


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# UNIVERSE & SYMBOL SELECTION (Stage 1 - Universe Selector)
# ═════════════════════════════════════════════════════════════════════════════════════════════════

UNIVERSE_SIZE = 400                        # Maximum number of symbols in universe
UNIVERSE_MIN_VOLUME_USD = 10_000_000       # Minimum 24h volume: 10M USD (midcap floor)
UNIVERSE_MAX_VOLUME_USD = 100_000_000      # Maximum 24h volume: 100M USD (midcap ceiling)


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# MEAN REVERSION EVALUATION (Stage 2 - MR Evaluator)
# Per spec: Use OU coefficient (θ) + MEI for composite scoring, select Top 75
# ═════════════════════════════════════════════════════════════════════════════════════════════════

EVALUATOR_SHORTLIST_SIZE = 75              # Top N symbols by MR propensity for trading
TIME_TO_EVALS = 1                          # Minutes between universe re-evaluations

# ───────────────────────────────────────────────────────────────
# Ornstein-Uhlenbeck (OU) Model Parameters
# Measures how quickly price snaps back toward statistical mean
# Higher θ = faster correction after deviations = more MR opportunities
# ───────────────────────────────────────────────────────────────

OU_MIN_PHI = 0.01                          # Minimum AR(1) coefficient (reject φ ≤ 0)
OU_MAX_PHI = 0.99                          # Maximum AR(1) coefficient (reject φ ≥ 0.99)
OU_MIN_R_SQUARED = 0.1                     # Minimum R² for valid OU fit
OU_WEIGHT_IN_COMPOSITE = 0.55              # Weight of OU theta in composite MR score (55%)

# ───────────────────────────────────────────────────────────────
# Movement Efficiency Indicator (MEI) Parameters
# Prioritizes assets where movement relative to base price is high
# Naturally down-weights expensive instruments where absolute moves are large but relative profit is small
# ───────────────────────────────────────────────────────────────

MEI_WINDOW_HOURS = 48                      # Window for MEI calculation
MEI_WEIGHT_IN_COMPOSITE = 0.45             # Weight of MEI in composite MR score (45%)


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# SIGNAL ENGINE CONFIGURATION (Stage 3 - Signal Generator)
# Confidence scoring, thresholds, and signal filtering
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# ───────────────────────────────────────────────────────────────
# BB Proximity Thresholds for Tracking Timeframe Monitoring
# ───────────────────────────────────────────────────────────────

BB_PROXIMITY_MIN = 0.85                    # Min BB progress to trigger tracking monitoring (85%)
BB_OVERSHOOT_BONUS_WEIGHT = 0.5            # Confidence bonus weight when price crosses BB (overshoot > 1.0)

# ───────────────────────────────────────────────────────────────
# Signal Entry Thresholds (NEW SPEC - no confidence gating)
# ───────────────────────────────────────────────────────────────

# Signals are routed when: BB proximity >= BB_PROXIMITY_MIN AND reversal confirmation passes
# Confidence is informational metadata, not a gating mechanism
BB_TOUCH_THRESHOLD = 0.85                  # Progress into bands required for signal (0.0-1.0)

# ───────────────────────────────────────────────────────────────
# Reversal Confirmation (tracking timeframe logic)
# ───────────────────────────────────────────────────────────────

REJECTION_ATR_CONTRACTION_THRESHOLD = 0.8  # ATR must shrink to this fraction for reversal
REJECTION_BW_CONTRACTION_THRESHOLD = 0.9   # BB width must shrink for reversal confirmation
MOMENTUM_SMA_PERIOD = 5                    # SMA period for momentum flip detection (tracking bars)
VOLUME_EXHAUSTION_SPIKE_RATIO = 2.0        # Volume spike threshold (times average)
VOLUME_EXHAUSTION_DROP_RATIO = 0.5         # Volume drop after spike (fraction)

# ───────────────────────────────────────────────────────────────
# Ride Suppression (tracking timeframe logic)
# ───────────────────────────────────────────────────────────────

RIDE_MIN_BARS = 3                          # Min consecutive tracking bars pinned at band
RIDE_SLOPE_ALIGNMENT_THRESHOLD = 0.0001    # Slope alignment threshold for ride detection

# ───────────────────────────────────────────────────────────────
# Confidence Score Composition Weights
# These weights control how different factors contribute to the final confidence score
# Higher weights = more influence on the final signal strength
# ───────────────────────────────────────────────────────────────

CONF_BB_PROGRESS_WEIGHT = 3.0              # Base weight for Bollinger Band progress
CONF_BB_OVERSHOOT_WEIGHT = 2.0             # Extra weight when price goes beyond bands
CONF_Z_SCORE_2SD_WEIGHT = 2.0              # Weight for |z| > 2.0 (moderately extreme)
CONF_Z_SCORE_2_5SD_WEIGHT = 1.0            # Weight for |z| > 2.5 (very extreme)
CONF_RSI_EXTREME_WEIGHT = 1.5              # Weight for RSI < 30 (LONG) or > 70 (SHORT)
CONF_DISTANCE_OUTSIDE_WEIGHT = 1.5         # Weight for price outside bands
CONF_VWAP_DIVERGENCE_WEIGHT = 1.0          # Weight for VWAP alignment with direction

# ───────────────────────────────────────────────────────────────
# Probability & Regime Modifiers
# These multiply the confidence based on market conditions
# ───────────────────────────────────────────────────────────────

REVERSION_PROBABILITY_BASE_FACTOR = 0.7    # Baseline factor (70% confidence without probability)
REVERSION_PROBABILITY_FACTOR = 0.3         # Probability boost (adds up to 30%)
REGIME_RANGE_MULTIPLIER = 1.05             # Boost factor for range-bound markets (favorable)
REGIME_TREND_MULTIPLIER = 0.85             # Penalty for trending markets (unfavorable)
EXCLUDED_QUOTE_PENALTY = 0.5               # Multiply confidence by this for excluded-quote pairs

# ───────────────────────────────────────────────────────────────
# Duplicate Signal Suppression
# Prevents re-emission of same signal with minor changes
# ───────────────────────────────────────────────────────────────

MIN_CONF_CHANGE = 0.01                     # Minimum confidence delta to re-emit (0.01 = 1 point)
MIN_PRICE_CHANGE_FRAC = 0.0005             # Minimum price movement fraction (0.05%)
STALE_CANDLE_GRACE_SECONDS = 60            # Grace period before marking candle stale (seconds)

# ───────────────────────────────────────────────────────────────
# Expected Move Validation
# ───────────────────────────────────────────────────────────────

MIN_EXPECTED_MOVE_PCT = 0.10               # Minimum expected TP distance (%) to validate signal


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# TRADE EVALUATION PARAMETERS (Tunable Entry Criteria)
# Controls signal-to-trade conversion with composite scoring
# Final score normalized to 0.0-1.0 scale influences risk/position sizing
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# ───────────────────────────────────────────────────────────────
# SMA Slope Thresholds (15m Trading Timeframe)
# Flat slope = strongest reversal signal, sloped = acceptable with penalty
# ───────────────────────────────────────────────────────────────

SMA_SLOPE_FLAT_THRESHOLD = 0.001          # Slope below this = "flat" (ideal for reversal)
SMA_SLOPE_MAX_ALLOWED = 0.01              # Max slope for trade entry (reject if exceeded)
SMA_SLOPE_PENALTY_FACTOR = 0.5             # Penalty multiplier for non-flat slope (0-1)

# ───────────────────────────────────────────────────────────────
# BB Width Thresholds (Volatility Context)
# Flat/narrow bands = stronger reversal, wide = more risk
# ───────────────────────────────────────────────────────────────

BB_WIDTH_FLAT_THRESHOLD = 0.02             # BB width below this = "flat/narrow" (2%)
BB_WIDTH_PENALTY_FACTOR = 0.3              # Penalty for wide bands (0-1)

# ───────────────────────────────────────────────────────────────
# Expected Move Tuning
# ───────────────────────────────────────────────────────────────

EXPECTED_MOVE_MIN_PCT = 0.10               # Minimum expected move (%) - trades below rejected
EXPECTED_MOVE_IDEAL_PCT = 0.50             # Ideal expected move (%) - full score
EXPECTED_MOVE_WEIGHT = 0.2                 # Weight in composite score (0-1)

# ───────────────────────────────────────────────────────────────
# Reversal Signal Weights (Composite Scoring)
# Each reversal signal contributes to overall trade strength
# ───────────────────────────────────────────────────────────────

REVERSAL_REJECTION_PATTERN_WEIGHT = 0.25   # Pinbar/engulfing at band touch
REVERSAL_VOLATILITY_CONTRACTION_WEIGHT = 0.20  # ATR shrinking after touch
REVERSAL_MOMENTUM_FLIP_WEIGHT = 0.25       # SMA slope reversal on tracking
REVERSAL_VOLUME_EXHAUSTION_WEIGHT = 0.15   # Volume spike then drop
REVERSAL_BB_OVERSHOOT_WEIGHT = 0.15        # Price crossed BB (strong signal)

# ───────────────────────────────────────────────────────────────
# Composite Score Thresholds
# Final score normalized to 0.0-1.0 scale
# ───────────────────────────────────────────────────────────────

TRADE_CONFIDENCE_MIN = 0.4                 # Minimum composite score to route trade (0-1)
TRADE_CONFIDENCE_FULL_ALLOCATION = 0.6     # Score for full position sizing (0-1)

# Score influences:
# - Position size: scales linearly from min to full based on score
# - Risk allocation: higher score = higher allocation %
# - Logged for later analysis and parameter tuning


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# RISK MANAGEMENT CONFIGURATION
# Position sizing, stop loss, take profit calculations
# ═════════════════════════════════════════════════════════════════════════════════════════════════

# ───────────────────────────────────────────────────────────────
# Position Sizing
# ───────────────────────────────────────────────────────────────

RISK_PER_TRADE_PCT = 0.01                  # Risk 1% of account per trade
MAX_POSITION_SIZE_PCT = 0.05               # Maximum 5% of account per position

# ───────────────────────────────────────────────────────────────
# Stop Loss Configuration
# ───────────────────────────────────────────────────────────────

MAX_STOP_LOSS_PCT = 0.02                   # Maximum stop loss distance (2%)
ATR_MULTIPLIER_FOR_STOP = 1.5              # ATR multiplier for stop loss calculation

# ───────────────────────────────────────────────────────────────
# Take Profit Configuration
# ───────────────────────────────────────────────────────────────

RISK_REWARD_RATIO = 1.5                    # Target risk:reward ratio (1.5:1)
TAKE_PROFIT_FRAC_USD = 0.015               # Max TP distance as fraction (1.5%)
MIN_RISK_REWARD_RATIO = 1.2                # Minimum acceptable risk:reward (reject below this)


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# REGIME CLASSIFICATION
# Trend vs Range detection parameters
# ═════════════════════════════════════════════════════════════════════════════════════════════════

REGIME_LOOKBACK_BARS = 96                  # Bars for midline slope calculation
REGIME_TREND_THRESHOLD_SLOPE = 0.0005      # Minimum slope magnitude to classify as trending
REGIME_ADX_THRESHOLD = 25                  # ADX threshold for trend strength (0-100 scale)


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# REVERSION PROBABILITY ANALYSIS
# Historical touch analysis for signal confirmation
# ═════════════════════════════════════════════════════════════════════════════════════════════════

REVERSION_LOOKAHEAD_BARS = 16              # Bars ahead to check reversion success (16 trading candles)
REVERSION_TARGET_PCT = 0.8                 # Target reversion progress (80% back to midline)
REVERSION_MAX_TOUCH_LOOKBACK = 40          # Maximum recent touches to analyze (for efficiency)


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# NON-TRADABLE QUOTE HANDLING
# ═════════════════════════════════════════════════════════════════════════════════════════════════

EXCLUDED_QUOTE_CODES = ["USD", "USDC", "FDUSD", "BUSD", "TUSD", "DAI", "USD"]


# ═════════════════════════════════════════════════════════════════════════════════════════════════
# DATA LOGGING & OUTPUT
# ═════════════════════════════════════════════════════════════════════════════════════════════════

from data_paths import EVALUATOR_OUTPUT_DIR
from datetime import datetime
timestamp = datetime.now().strftime("%H.%M.%d.%m.%y")
EVALUATOR_CSV_PATH = os.path.join(EVALUATOR_OUTPUT_DIR, f"evaluator_output_{timestamp}.csv")
SIGNALS_CSV_PATH = os.path.join(EVALUATOR_OUTPUT_DIR, f"signals_log_{timestamp}.csv")

# ───────────────────────────────────────────────────────────────
# CSV Logging Toggles
# Keep only Universe Selector and MR Evaluator CSVs by default.
# Other CSV logs can be enabled explicitly when needed.
# ───────────────────────────────────────────────────────────────

LIVE_ENABLE_SIGNAL_CSV = False             # Enable signal event CSV logging
LIVE_ENABLE_TRADE_CSV = False              # Enable trade execution CSV logging
LIVE_ENABLE_API_CSV = False                # Enable API response CSV logging
LIVE_ENABLE_ENHANCED_TRADE_LOG = True      # Enable enhanced trade logging (post-trade tracking)
BACKTEST_EXPORT_RAW_CANDLES = True         # Export raw trading interval candles for backtesting

# ───────────────────────────────────────────────────────────────
# XLSX Export & Cache Toggle Configuration
# ───────────────────────────────────────────────────────────────

CACHE_USE_XLSX = False                     # Toggle to store cache as XLSX instead of CSV

# Per-type cache toggles (only apply when CACHE_USE_XLSX=True)
CACHE_XLSX_TRADE_LOGS = True               # Export trade logs as XLSX
CACHE_XLSX_SIGNALS = True                  # Export signal logs as XLSX
CACHE_XLSX_UNIVERSES = True                # Export universe selection as XLSX
CACHE_XLSX_EVALUATOR = True                # Export evaluator output as XLSX
CACHE_XLSX_CANDLES = False                 # Export candle data as XLSX (large files)

# ───────────────────────────────────────────────────────────────
# Weekly Universe Cache
# ───────────────────────────────────────────────────────────────

WEEKLY_UNIVERSE_CACHE_ENABLED = True       # Enable weekly universe caching
WEEKLY_UNIVERSE_CACHE_DIR = "data/cache/weekly_universe"

# ───────────────────────────────────────────────────────────────
# Legacy Support
# ───────────────────────────────────────────────────────────────

DATA_DIR = "data"                          # Legacy data directory support
