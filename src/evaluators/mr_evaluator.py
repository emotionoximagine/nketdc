# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
import pandas as pd
import numpy as np
from datetime import datetime, timezone
from typing import Tuple, Dict, Optional

from data_fetchers.market_data_fetcher import MarketDataFetcher
from data_loggers.csv_logger import CSVLogger
import config
from utils.technical_analysis import add_all_ta_features
from utils.rich_output import print_shortlist_table, print_stage, print_info, print_warning
from data_paths import get_evaluator_output_dir

# ═══════════════════════════════════════════════════════════════════════════════
# Stage 2: Statistical MR Evaluation (OU + MEI based)
# Per spec: Rank by composite of OU theta + MEI, select Top 75
# ═══════════════════════════════════════════════════════════════════════════════

# OU Model parameters
OU_MIN_PHI = float(config.OU_MIN_PHI)                    # Reject φ ≤ 0
OU_MAX_PHI = float(config.OU_MAX_PHI)                    # Reject φ ≥ 0.99
OU_MIN_R_SQUARED = float(config.OU_MIN_R_SQUARED)        # Minimum R² for valid fit
OU_WEIGHT = float(config.OU_WEIGHT_IN_COMPOSITE)         # Weight in composite score

# MEI parameters
MEI_WEIGHT = float(config.MEI_WEIGHT_IN_COMPOSITE)       # Weight in composite score

def _compute_ou_coefficient(df: pd.DataFrame, delta_t: float = 0.25) -> Tuple[Optional[float], Optional[float], bool]:
    """
    Compute Ornstein-Uhlenbeck mean reversion coefficient (θ) using AR(1) fit.
    
    Model: X(t+Δ) = α + φ·X(t) + ε(t)
    Convert AR(1) to OU: θ = -ln(φ) / Δ
    
    Args:
        df: DataFrame with 'close' column (log-prices will be computed)
        delta_t: Time step in hours (derived from config.TRADING_TIMEFRAME_MINUTES)
    
    Returns:
        (theta, r_squared, is_valid): OU coefficient, R², and validity flag
    """
    if df is None or len(df) < 20:
        return None, None, False
    
    try:
        # Use log-prices for OU model
        log_prices = np.log(df['close'].astype(float).values)
        n = len(log_prices)
        
        # AR(1) regression: X(t+1) = α + φ·X(t)
        X_t = log_prices[:-1]
        X_t1 = log_prices[1:]
        
        # Simple linear regression
        n_obs = len(X_t)
        x_mean = np.mean(X_t)
        y_mean = np.mean(X_t1)
        
        numerator = np.sum((X_t - x_mean) * (X_t1 - y_mean))
        denominator = np.sum((X_t - x_mean) ** 2)
        
        if denominator == 0:
            return None, None, False
        
        phi = numerator / denominator
        alpha = y_mean - phi * x_mean
        
        # Calculate R²
        y_pred = alpha + phi * X_t
        ss_res = np.sum((X_t1 - y_pred) ** 2)
        ss_tot = np.sum((X_t1 - y_mean) ** 2)
        r_squared = 1 - (ss_res / ss_tot) if ss_tot > 0 else 0.0
        
        # Validate phi
        if phi <= OU_MIN_PHI or phi >= OU_MAX_PHI:
            return None, r_squared, False
        
        if r_squared < OU_MIN_R_SQUARED:
            return None, r_squared, False
        
        # Convert to OU theta: θ = -ln(φ) / Δt
        theta = -np.log(phi) / delta_t
        
        # Positive theta indicates mean reversion
        return float(theta), float(r_squared), theta > 0
        
    except Exception:
        return None, None, False


def _compute_mei(df: pd.DataFrame) -> float:
    """
    Compute Movement Efficiency Indicator (MEI).
    
    MEI = Price Change / Base Price
    
    Where:
        Price Change = High - Low over the evaluation window
        Base Price = Starting price of the window
    
    Higher MEI → more efficient movement relative to base price → better for MR trades on midcap alts.
    """
    if df is None or len(df) < 2:
        return 0.0
    
    try:
        # Use high-low range over the window
        high_max = df['high'].astype(float).max()
        low_min = df['low'].astype(float).min()
        price_change = high_max - low_min
        
        # Base price is the first close in the window
        base_price = float(df['close'].iloc[0])
        
        if base_price <= 0:
            return 0.0
        
        mei = price_change / base_price
        return float(mei)
        
    except Exception:
        return 0.0


def evaluate_symbols(symbols_to_evaluate: list):
    """
    Stage 2: Statistical MR Potential Evaluation
    
    Per spec: For each asset that passes the liquidity filter (Stage 1), compute:
    1. Ornstein-Uhlenbeck (OU) Mean Reversion Coefficient (θ)
       - Higher θ = faster correction after deviations = more MR opportunities
    2. Movement Efficiency Indicator (MEI)
       - Higher MEI = more efficient movement relative to base price
    
    Composite score = normalized(θ) * OU_WEIGHT + normalized(MEI) * MEI_WEIGHT
    
    Select Top N = 75 assets by composite score.
    """
    print_stage("\n--- Stage 2: Statistical MR Evaluation (OU + MEI) ---")

    if not symbols_to_evaluate:
        print_warning("No symbols provided for evaluation.")
        return []

    fetcher = MarketDataFetcher()
    evaluation_rows = []

    interval = str(config.TRADING_CANDLE_INTERVAL)
    lookback = int(config.EVALUATOR_HISTORY_HOURS)
    shortlist_size = int(config.EVALUATOR_SHORTLIST_SIZE)

    print_info(f"Fetching {lookback}h of {interval} data for {len(symbols_to_evaluate)} symbols...")
    print_info(f"Scoring: OU weight={OU_WEIGHT:.0%}, MEI weight={MEI_WEIGHT:.0%}")

    for i, symbol in enumerate(symbols_to_evaluate):
        if (i + 1) % 25 == 0:
            print_info(f"  Evaluating {symbol} ({i+1}/{len(symbols_to_evaluate)})...")

        df = fetcher.get_historical_candles(
            symbol, interval=interval, lookback_hours=lookback
        )
        if df is None or df.empty or len(df) < 50:
            continue

        # Normalize and ensure needed columns
        needed = ['open', 'high', 'low', 'close', 'volume']
        for col in needed:
            if col not in df.columns:
                try:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
                except Exception:
                    df[col] = np.nan
        df = df.dropna(subset=needed)
        if df.empty:
            continue

        # Compute Ornstein-Uhlenbeck coefficient (θ)
        # Delta_t = trading timeframe in hours (derived from config)
        delta_t = int(config.TRADING_TIMEFRAME_MINUTES) / 60
        ou_theta, ou_r2, ou_valid = _compute_ou_coefficient(df, delta_t=delta_t)
        
        # Skip assets with invalid OU fit (unstable φ, low R², etc.)
        if not ou_valid or ou_theta is None or ou_theta <= 0:
            continue
        
        # Compute Movement Efficiency Indicator (MEI)
        mei = _compute_mei(df)
        
        # Skip assets with zero MEI (no movement)
        if mei <= 0:
            continue

        # Normalize OU theta for scoring
        # Higher θ → faster mean reversion. Typical range 0-10, cap at 10.
        ou_norm = min(1.0, ou_theta / 10.0)
        
        # Normalize MEI for scoring
        # Typical MEI range 0-0.5 for midcap alts, so multiply by 2
        mei_norm = min(1.0, mei * 2.0)

        # Composite score per spec: weighted combination of OU and MEI
        # OU_WEIGHT + MEI_WEIGHT should sum to 1.0 (or less if other factors added later)
        composite = ou_norm * OU_WEIGHT + mei_norm * MEI_WEIGHT
        
        # Normalize to 0-1 scale based on total weight
        total_weight = OU_WEIGHT + MEI_WEIGHT
        if total_weight > 0:
            composite = composite / total_weight

        # Add TA features for additional logging context (not used in scoring)
        df_feat = add_all_ta_features(df)
        last = df_feat.iloc[-1] if df_feat is not None and not df_feat.empty else {}

        evaluation_rows.append({
            "symbol": symbol,
            "composite": float(composite),
            "ou_theta": float(ou_theta),
            "ou_r2": float(ou_r2) if ou_r2 is not None else 0.0,
            "mei": float(mei),
            "ou_norm": float(ou_norm),
            "mei_norm": float(mei_norm),
            # Context fields (for analysis, not scoring)
            "last_z": float(last.get("z_score", 0.0)) if isinstance(last, dict) or hasattr(last, 'get') else 0.0,
            "last_rsi": float(last.get("RSI_14", 50.0)) if isinstance(last, dict) or hasattr(last, 'get') else 50.0,
            "bb_width_pct": float(last.get("BB_WIDTH_PCT", 0.0)) if isinstance(last, dict) or hasattr(last, 'get') else 0.0,
        })

    if not evaluation_rows:
        print_warning("No symbols produced valid OU + MEI scores. Check data quality or OU parameters.")
        return []

    results_df = pd.DataFrame(evaluation_rows).sort_values(by="composite", ascending=False)
    shortlist_df = results_df.head(shortlist_size).reset_index(drop=True)
    shortlisted_symbols = shortlist_df["symbol"].tolist()

    print_info(f"\nQualified: {len(evaluation_rows)}/{len(symbols_to_evaluate)} symbols with valid OU + MEI")

    # Pretty print table with OU and MEI focused columns
    if not shortlist_df.empty:
        display_cols = [
            "symbol", "composite", "ou_theta", "ou_r2", "mei",
            "ou_norm", "mei_norm", "last_z", "last_rsi", "bb_width_pct"
        ]
        display_cols = [c for c in display_cols if c in shortlist_df.columns]
        print_shortlist_table(shortlist_df[display_cols])

    # Persist evaluator output to centralized location
    import os
    evaluator_dir = get_evaluator_output_dir()
    timestamp = datetime.now(timezone.utc).strftime('%H.%M.%d.%m.%y')
    
    # Support XLSX export if enabled
    use_xlsx = bool(config.CACHE_USE_XLSX)
    xlsx_evaluator = bool(config.CACHE_XLSX_EVALUATOR)
    
    if use_xlsx and xlsx_evaluator:
        xlsx_path = os.path.join(evaluator_dir, f"evaluator_output_{timestamp}.xlsx")
        try:
            shortlist_df.to_excel(xlsx_path, index=False)
            print_info(f"\nEvaluator output saved to {xlsx_path}")
        except Exception as e:
            print_warning(f"Failed to save XLSX, falling back to CSV: {e}")
            csv_path = os.path.join(evaluator_dir, f"evaluator_output_{timestamp}.csv")
            logger = CSVLogger(csv_path)
            logger.overwrite_df(shortlist_df)
            print_info(f"\nEvaluator output saved to {csv_path}")
    else:
        csv_path = os.path.join(evaluator_dir, f"evaluator_output_{timestamp}.csv")
        logger = CSVLogger(csv_path)
        logger.overwrite_df(shortlist_df)
        print_info(f"\nEvaluator output saved to {csv_path}")

    return shortlisted_symbols


# --- Propensity for Weekly Evaluator ---
def compute_mr_propensity(df: pd.DataFrame, symbol: str, interval: str = None) -> float:
    """
    Compute a single mean-reversion propensity score for a given dataframe of OHLCV.
    Uses the same OU + MEI composite scoring as evaluate_symbols.
    
    Args:
        df: DataFrame with columns: timestamp, open, high, low, close, volume
        symbol: Symbol name (for logging)
        interval: Candle interval (defaults to config.TRADING_CANDLE_INTERVAL)
    
    Returns:
        Float composite score in [0, 1] range
    """
    if interval is None:
        interval = str(config.TRADING_CANDLE_INTERVAL)
    try:
        if df is None or df.empty or len(df) < 50:
            return 0.0

        # Ensure required columns numeric
        needed = ['open', 'high', 'low', 'close', 'volume']
        for col in needed:
            if col not in df.columns:
                return 0.0
        
        # Make a copy to avoid modifying original
        df_work = df.copy()
        for col in needed:
            df_work[col] = pd.to_numeric(df_work[col], errors="coerce")
        df_work = df_work.dropna(subset=needed)
        if df_work.empty or len(df_work) < 50:
            return 0.0

        # Compute Ornstein-Uhlenbeck coefficient (θ)
        # Parse interval to get delta_t in hours
        if interval.endswith("m"):
            delta_t = int(interval[:-1]) / 60
        else:
            delta_t = 1.0
        ou_theta, ou_r2, ou_valid = _compute_ou_coefficient(df_work, delta_t=delta_t)
        
        # Invalid OU = no MR propensity
        if not ou_valid or ou_theta is None or ou_theta <= 0:
            return 0.0
        
        # Compute Movement Efficiency Indicator (MEI)
        mei = _compute_mei(df_work)
        
        if mei <= 0:
            return 0.0

        # Normalize OU theta (cap at 10)
        ou_norm = min(1.0, ou_theta / 10.0)
        
        # Normalize MEI (typical range 0-0.5, multiply by 2)
        mei_norm = min(1.0, mei * 2.0)

        # Composite score: weighted combination of OU and MEI
        composite = ou_norm * OU_WEIGHT + mei_norm * MEI_WEIGHT
        
        # Normalize to 0-1 scale based on total weight
        total_weight = OU_WEIGHT + MEI_WEIGHT
        if total_weight > 0:
            composite = composite / total_weight
        
        return float(max(0.0, min(1.0, composite)))
    except Exception:
        return 0.0