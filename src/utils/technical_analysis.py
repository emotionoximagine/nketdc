# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
import pandas as pd
import numpy as np
import talib
import config
from typing import Dict, Optional


def add_all_ta_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Computes technical indicators and engineered features for mean reversion logic.
    Expected columns in df (at minimum): open, high, low, close, volume
    Returns a copy with added columns.
    """
    if df is None or df.empty:
        return df

    out = df.copy()

    # Ensure numeric types
    for col in ("open", "high", "low", "close", "volume"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")

    open_arr = out["open"].astype(float).values
    close = out["close"].astype(float).values
    high = out["high"].astype(float).values
    low = out["low"].astype(float).values
    volume = out["volume"].astype(float).values

    # Core indicators - no fallbacks, config must define all values
    sma_period = int(config.SMA_PERIOD)
    rsi_period = int(config.RSI_PERIOD)
    bb_period = int(config.BBANDS_PERIOD)
    bb_std = float(config.BBANDS_STD_DEV)
    z_period = int(config.Z_SCORE_PERIOD)

    out[f"SMA_{sma_period}"] = talib.SMA(close, timeperiod=sma_period)
    out[f"EMA_{sma_period}"] = talib.EMA(close, timeperiod=sma_period)
    out["RSI_14"] = talib.RSI(close, timeperiod=rsi_period)
    out["ATR_14"] = talib.ATR(high, low, close, timeperiod=14)
    out["ATR_50"] = talib.ATR(high, low, close, timeperiod=50)  # For regime features

    upper, middle, lower = talib.BBANDS(
        close,
        timeperiod=bb_period,
        nbdevup=bb_std,
        nbdevdn=bb_std,
        matype=0,  # SMA
    )
    bbu_col = f"BBU_{bb_period}_{bb_std}"
    bbm_col = f"BBM_{bb_period}_{bb_std}"
    bbl_col = f"BBL_{bb_period}_{bb_std}"
    out[bbu_col], out[bbm_col], out[bbl_col] = upper, middle, lower

    # VWAP (session-cumulative approximation)
    # Typical price = (H+L+C)/3
    tp = (out["high"] + out["low"] + out["close"]) / 3.0
    cum_vp = (tp * out["volume"]).cumsum()
    cum_vol = (out["volume"]).cumsum()
    out["VWAP"] = np.where(cum_vol > 0, cum_vp / cum_vol, np.nan)

    # Z-Score vs SMA
    std_dev = out["close"].rolling(window=max(2, z_period)).std()
    out["z_score"] = (out["close"] - out[f"SMA_{sma_period}"]) / std_dev

    # Volume features
    out["volume_sma"] = out["volume"].rolling(window=20).mean()
    out["volume_surge"] = out["volume"] > (out["volume_sma"] * 2)
    out["vol_ratio"] = np.where(out["volume_sma"] > 0, out["volume"] / out["volume_sma"], 1.0)

    # VWAP divergence (%)
    out["vwap_divergence"] = (out["close"] - out["VWAP"]) / out["close"] * 100.0

    # Bollinger engineering
    out["BB_WIDTH"] = out[bbu_col] - out[bbl_col]
    out["BB_WIDTH_PCT"] = np.where(out[bbm_col] != 0, out["BB_WIDTH"] / out[bbm_col] * 100.0, np.nan)
    
    # %B indicator: (Close - BBL) / (BBU - BBL)
    out["percent_b"] = np.where(
        out["BB_WIDTH"] > 0, 
        (out["close"] - out[bbl_col]) / out["BB_WIDTH"], 
        0.5
    )
    
    # SMA slope calculation (for regime and entry logic)
    slope_window = int(config.MOMENTUM_SMA_PERIOD)
    out["sma_slope"] = (out[bbm_col] - out[bbm_col].shift(slope_window)) / slope_window
    out["sma_slope_normalized"] = out["sma_slope"] / out[bbm_col]  # Normalize by price level

    # Distance from midline (signed, fraction of midline)
    out["distance_from_midline"] = np.where(
        out[bbm_col] != 0, (out["close"] - out[bbm_col]) / out[bbm_col], np.nan
    )

    # Touch flags and outside distance
    touch_lower = (out["low"] <= out[bbl_col]) | (out["close"] <= out[bbl_col])
    touch_upper = (out["high"] >= out[bbu_col]) | (out["close"] >= out[bbu_col])
    out["touch_lower_bb"] = touch_lower.astype(int)
    out["touch_upper_bb"] = touch_upper.astype(int)
    out["outside_lower_close"] = (out["close"] < out[bbl_col]).astype(int)
    out["outside_upper_close"] = (out["close"] > out[bbu_col]).astype(int)

    # Distance outside band (positive when truly outside)
    lower_dist = np.where(out[bbl_col] != 0, (out[bbl_col] - out["close"]) / out[bbl_col], 0.0)
    upper_dist = np.where(out[bbu_col] != 0, (out["close"] - out[bbu_col]) / out[bbu_col], 0.0)
    out["distance_outside_band"] = np.where(
        out["outside_lower_close"] == 1, lower_dist,
        np.where(out["outside_upper_close"] == 1, upper_dist, 0.0)
    )
    
    # Candlestick pattern detection
    out = _add_candlestick_patterns(out)
    
    # ADX for trend strength
    out["ADX_14"] = talib.ADX(high, low, close, timeperiod=14)

    # Clean NaNs from indicator warmups
    out = out.dropna().reset_index(drop=True)
    return out


def _add_candlestick_patterns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add candlestick pattern detection using TA-Lib.
    Detects: pinbar (hammer/shooting star), engulfing
    """
    out = df.copy()
    
    open_arr = out["open"].astype(float).values
    high = out["high"].astype(float).values
    low = out["low"].astype(float).values
    close = out["close"].astype(float).values
    
    # Hammer (bullish pinbar) and Shooting Star (bearish pinbar)
    out["cdl_hammer"] = talib.CDLHAMMER(open_arr, high, low, close)
    out["cdl_shooting_star"] = talib.CDLSHOOTINGSTAR(open_arr, high, low, close)
    out["cdl_inverted_hammer"] = talib.CDLINVERTEDHAMMER(open_arr, high, low, close)
    out["cdl_hanging_man"] = talib.CDLHANGINGMAN(open_arr, high, low, close)
    
    # Engulfing patterns
    out["cdl_engulfing"] = talib.CDLENGULFING(open_arr, high, low, close)
    out["cdl_bullish_engulfing"] = (out["cdl_engulfing"] > 0).astype(int)
    out["cdl_bearish_engulfing"] = (out["cdl_engulfing"] < 0).astype(int)
    
    # Combined pinbar flag (any rejection pattern)
    out["cdl_pinbar_flag"] = (
        (out["cdl_hammer"] != 0) | 
        (out["cdl_shooting_star"] != 0) |
        (out["cdl_inverted_hammer"] != 0) |
        (out["cdl_hanging_man"] != 0)
    ).astype(int)
    
    # Combined rejection pattern (pinbar or engulfing)
    out["cdl_rejection_flag"] = (
        (out["cdl_pinbar_flag"] == 1) |
        (out["cdl_engulfing"] != 0)
    ).astype(int)
    
    return out


def compute_sma_slope(series: pd.Series, window: int = 5) -> float:
    """
    Compute the slope of the last N values in a series.
    Returns normalized slope (slope / mean value).
    """
    if series is None or len(series) < window:
        return 0.0
    
    y = series.tail(window).values.astype(float)
    x = np.arange(len(y))
    
    # Simple linear regression
    denom = np.var(x)
    if denom == 0:
        return 0.0
    
    slope = np.cov(x, y)[0, 1] / denom
    mean_y = np.mean(y)
    
    if mean_y == 0:
        return 0.0
    
    return slope / mean_y


def detect_ride_condition(
    df_tracking: pd.DataFrame, 
    direction: str, 
    min_bars: int,
    trading_bb_lower: float,
    trading_bb_upper: float,
    trading_sma_slope: float
) -> bool:
    """
    Detect if price is "riding" the Bollinger Band (walking along the band).
    
    A ride condition is when:
    - Price stays pinned near the TRADING timeframe band for min_bars consecutive bars
    - TRADING timeframe SMA slope is aligned with the touch direction
    
    Args:
        df_tracking: Tracking timeframe DataFrame (provides close prices only)
        direction: "LONG" (lower band) or "SHORT" (upper band)
        min_bars: Minimum consecutive bars for ride detection
        trading_bb_lower: Trading timeframe BB lower band value
        trading_bb_upper: Trading timeframe BB upper band value
        trading_sma_slope: Trading timeframe normalized SMA slope
    
    Returns:
        True if ride condition detected, False otherwise
    """
    if df_tracking is None or len(df_tracking) < min_bars:
        return False
    
    slope_threshold = float(config.RIDE_SLOPE_ALIGNMENT_THRESHOLD)
    
    # Get recent close prices from tracking timeframe
    recent_closes = df_tracking["close"].tail(min_bars).values
    
    if direction == "LONG":
        # Check if closes are pinned near TRADING timeframe lower band
        pinned = all(close <= trading_bb_lower * 1.01 for close in recent_closes)
        # Slope from TRADING timeframe should be negative (aligned with downward touch)
        slope_aligned = trading_sma_slope < -slope_threshold
        
    else:  # SHORT
        # Check if closes are pinned near TRADING timeframe upper band
        pinned = all(close >= trading_bb_upper * 0.99 for close in recent_closes)
        # Slope from TRADING timeframe should be positive (aligned with upward touch)
        slope_aligned = trading_sma_slope > slope_threshold
    
    return pinned and slope_aligned


def detect_reversal_signals(
    df_tracking: pd.DataFrame, 
    direction: str,
    trading_sma_slope: float
) -> Dict[str, bool]:
    """
    Detect reversal confirmation signals using tracking timeframe data.
    
    BB/SMA decisions use TRADING timeframe values passed in.
    Tracking data provides: price, ATR, volume, candlestick patterns.
    
    Args:
        df_tracking: Tracking timeframe DataFrame with TA features
        direction: "LONG" or "SHORT"
        trading_sma_slope: Normalized SMA slope from TRADING timeframe
    
    Returns:
        Dictionary with reversal signal flags
    """
    result = {
        "rejection_pattern": False,
        "volatility_contraction": False,
        "momentum_flip": False,
        "volume_exhaustion": False,
        "composite_reversal": False,
    }
    
    if df_tracking is None or len(df_tracking) < 10:
        return result
    
    # Get recent bars from tracking data
    recent = df_tracking.tail(10)
    last = recent.iloc[-1]
    
    # 1. Rejection pattern (pinbar, engulfing) - from tracking candlesticks
    result["rejection_pattern"] = bool(last.get("cdl_rejection_flag", 0))
    
    # 2. Volatility contraction (ATR shrinking) - from tracking ATR
    atr_contraction_threshold = float(config.REJECTION_ATR_CONTRACTION_THRESHOLD)
    if len(recent) >= 5:
        recent_atr = recent["ATR_14"].tail(3).mean()
        prior_atr = recent["ATR_14"].head(5).mean()
        if prior_atr > 0:
            result["volatility_contraction"] = (recent_atr / prior_atr) < atr_contraction_threshold
    
    # 3. Momentum flip - use TRADING timeframe SMA slope (not tracking)
    # For long, trading slope should be flat or positive (not strongly negative)
    # For short, trading slope should be flat or negative (not strongly positive)
    slope_threshold = float(config.RIDE_SLOPE_ALIGNMENT_THRESHOLD)
    if direction == "LONG":
        # For long entry, slope should NOT be strongly negative (opposite to ride)
        result["momentum_flip"] = trading_sma_slope > -slope_threshold
    else:
        # For short entry, slope should NOT be strongly positive (opposite to ride)
        result["momentum_flip"] = trading_sma_slope < slope_threshold
    
    # 4. Volume exhaustion (spike followed by drop) - from tracking volume
    vol_spike_ratio = float(config.VOLUME_EXHAUSTION_SPIKE_RATIO)
    vol_drop_ratio = float(config.VOLUME_EXHAUSTION_DROP_RATIO)
    if len(recent) >= 3:
        vol_ratios = recent["vol_ratio"].values
        # Look for spike in previous bar and drop in current bar
        if len(vol_ratios) >= 2:
            had_spike = any(v > vol_spike_ratio for v in vol_ratios[:-1])
            current_drop = vol_ratios[-1] < vol_drop_ratio * np.mean(vol_ratios[:-1])
            result["volume_exhaustion"] = had_spike and current_drop
    
    # Composite: at least 2 of the 4 conditions met
    signals_met = sum([
        result["rejection_pattern"],
        result["volatility_contraction"],
        result["momentum_flip"],
        result["volume_exhaustion"]
    ])
    result["composite_reversal"] = signals_met >= 2
    
    return result


def compute_projected_sma_tp(df_trading: pd.DataFrame, direction: str, entry_price: float) -> float:
    """
    Calculate Take Profit based on projected SMA path.
    
    The TP target is the projected line created by the SMA slope from 
    the current position to a future point.
    
    Args:
        df_trading: Trading timeframe DataFrame with TA features
        direction: "LONG" or "SHORT"
        entry_price: Current entry price
    
    Returns:
        Projected take profit price
    """
    if df_trading is None or len(df_trading) < 5:
        raise ValueError("Insufficient trading timeframe data for SMA TP projection")
    
    bb_period = int(config.BBANDS_PERIOD)
    bb_std = float(config.BBANDS_STD_DEV)
    bbm_col = f"BBM_{bb_period}_{bb_std}"
    
    last = df_trading.iloc[-1]
    current_sma = float(last[bbm_col])
    
    # Get slope and project forward (4 bars on trading timeframe) - required, fail fast
    slope = float(last["sma_slope"])
    projection_bars = 4
    projected_sma = current_sma + (slope * projection_bars)
    
    # TP is between entry and projected SMA midline
    if direction == "LONG":
        # Target is the midline (or slightly beyond)
        tp = max(entry_price * 1.005, projected_sma)  # At least 0.5% profit
    else:
        # For short, target is below entry toward midline
        tp = min(entry_price * 0.995, projected_sma)  # At least 0.5% profit
    
    return tp