# free signals: https://194-242-56-10.sslip.io/m/gh
import numpy as np
import pandas as pd
import talib
import config
from typing import Dict, Optional

# Derive bar counts from config (how many tracking bars = N hours)
TRACKING_MINUTES = int(config.TRACKING_TIMEFRAME_MINUTES)
BARS_PER_HOUR = 60 // TRACKING_MINUTES  # Bars per hour based on tracking timeframe
BARS_2H = 2 * 60 // TRACKING_MINUTES    # 120 bars for 2h regime
BARS_8H = 8 * 60 // TRACKING_MINUTES    # 480 bars for 8h regime


def compute_slope(series: pd.Series, window: int) -> float:
    """
    Linear regression slope approximation for last 'window' points.
    Returns slope normalized by price level for comparability.
    """
    if series is None or len(series) < window:
        return 0.0
    y = series.tail(window).values.astype(float)
    x = np.arange(len(y))
    # Simple linear regression: slope = cov(x,y)/var(x)
    denom = np.var(x)
    if denom == 0:
        return 0.0
    slope = np.cov(x, y)[0, 1] / denom
    # Normalize by mean price
    mean_y = np.mean(y)
    if mean_y == 0:
        return 0.0
    return slope / mean_y


def classify_regime(df: pd.DataFrame) -> str:
    """
    Classify regime based on midline slope and optional ADX.
    Returns: "RANGE", "TREND_UP", "TREND_DOWN"
    """
    bb_period = int(config.BBANDS_PERIOD)
    bb_std = float(config.BBANDS_STD_DEV)
    bbm_col = f"BBM_{bb_period}_{bb_std}"
    slope_window = int(config.REGIME_LOOKBACK_BARS)
    slope_threshold = float(config.REGIME_TREND_THRESHOLD_SLOPE)

    if bbm_col not in df.columns or len(df) < slope_window:
        return "RANGE"

    slope = compute_slope(df[bbm_col], slope_window)

    # Optional ADX for trend strength
    high = df["high"].astype(float).values
    low = df["low"].astype(float).values
    close = df["close"].astype(float).values
    adx = talib.ADX(high, low, close, timeperiod=14)
    last_adx = float(adx[-1]) if not np.isnan(adx[-1]) else 0.0
    adx_threshold = float(config.REGIME_ADX_THRESHOLD)

    if abs(slope) < slope_threshold or last_adx < adx_threshold:
        return "RANGE"
    if slope > 0:
        return "TREND_UP"
    else:
        return "TREND_DOWN"


def classify_regime_multi_timeframe(df_tracking: pd.DataFrame) -> Dict[str, str]:
    """
    Classify regime on multiple timeframes using tracking OHLCV data aggregated into 2h and 8h spans.
    
    Uses rolling windows derived from TRACKING_TIMEFRAME_MINUTES:
    - 2h regime: SMA on tracking data (BARS_2H bars = 2 hours)
    - 8h regime: SMA on tracking data (BARS_8H bars = 8 hours)
    
    For each timeframe, compares current close vs SMA and uses ADX for trend strength.
    
    Args:
        df_tracking: Tracking-interval DataFrame with OHLCV data
    
    Returns:
        Dictionary with regime_2h and regime_8h classifications
        Each can be: "ranging", "uptrend", "downtrend"
    """
    result = {
        "regime_2h": "ranging",
        "regime_8h": "ranging",
        "adx_2h": 0.0,
        "adx_8h": 0.0,
    }
    
    if df_tracking is None or len(df_tracking) < BARS_2H:
        return result
    
    close = df_tracking["close"].astype(float).values
    high = df_tracking["high"].astype(float).values
    low = df_tracking["low"].astype(float).values
    
    # 2h regime (BARS_2H tracking bars)
    if len(df_tracking) >= BARS_2H:
        sma_2h = talib.SMA(close, timeperiod=BARS_2H)
        adx_2h = talib.ADX(high, low, close, timeperiod=14)
        
        last_close = float(close[-1])
        last_sma_2h = float(sma_2h[-1]) if not np.isnan(sma_2h[-1]) else last_close
        last_adx_2h = float(adx_2h[-1]) if not np.isnan(adx_2h[-1]) else 0.0
        
        result["adx_2h"] = last_adx_2h
        
        # ADX < 20 means ranging, regardless of SMA comparison
        adx_threshold = float(config.REGIME_ADX_THRESHOLD)
        if last_adx_2h < 20:
            result["regime_2h"] = "ranging"
        elif last_close > last_sma_2h:
            result["regime_2h"] = "uptrend"
        else:
            result["regime_2h"] = "downtrend"
    
    # 8h regime (BARS_8H tracking bars)
    if len(df_tracking) >= BARS_8H:
        sma_8h = talib.SMA(close, timeperiod=BARS_8H)
        
        # For ADX, we aggregate to approximate hourly data
        # Resample tracking data to ~1h (every BARS_PER_HOUR bars) for more meaningful ADX
        n_hourly = len(df_tracking) // BARS_PER_HOUR
        if n_hourly >= 14:
            hourly_high = []
            hourly_low = []
            hourly_close = []
            for i in range(n_hourly):
                start_idx = i * BARS_PER_HOUR
                end_idx = min((i + 1) * BARS_PER_HOUR, len(df_tracking))
                hourly_high.append(np.max(high[start_idx:end_idx]))
                hourly_low.append(np.min(low[start_idx:end_idx]))
                hourly_close.append(close[end_idx - 1])
            
            h_high = np.array(hourly_high)
            h_low = np.array(hourly_low)
            h_close = np.array(hourly_close)
            
            adx_8h = talib.ADX(h_high, h_low, h_close, timeperiod=14)
            last_adx_8h = float(adx_8h[-1]) if not np.isnan(adx_8h[-1]) else 0.0
        else:
            last_adx_8h = 0.0
        
        last_close = float(close[-1])
        last_sma_8h = float(sma_8h[-1]) if not np.isnan(sma_8h[-1]) else last_close
        
        result["adx_8h"] = last_adx_8h
        
        if last_adx_8h < 20:
            result["regime_8h"] = "ranging"
        elif last_close > last_sma_8h:
            result["regime_8h"] = "uptrend"
        else:
            result["regime_8h"] = "downtrend"
    
    return result


def is_favorable_regime_for_mr(regime_2h: str, regime_8h: str) -> bool:
    """
    Determine if the current regime is favorable for mean reversion trades.
    
    Favorable conditions:
    - Ranging on both timeframes (best)
    - Ranging on one, mild trend on other (acceptable)
    
    Unfavorable:
    - Strong trend on both timeframes
    """
    # Both ranging = most favorable
    if regime_2h == "ranging" and regime_8h == "ranging":
        return True
    
    # One ranging = acceptable
    if regime_2h == "ranging" or regime_8h == "ranging":
        return True
    
    # Both trending in same direction = unfavorable
    if regime_2h == regime_8h:
        return False
    
    # Conflicting trends = somewhat favorable (mean reversion may occur)
    return True