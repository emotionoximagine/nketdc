# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
import config
import pandas as pd
import numpy as np
from typing import Dict, Optional


def calculate_risk_parameters(signal_confidence: float,
                              entry_price: float,
                              atr: float,
                              distance_from_midline: float,
                              distance_outside_band: float,
                              probability_of_reversion: float,
                              regime_state: str,
                              band_width_pct: float,
                              atr_tracking: Optional[float] = None,
                              projected_tp: Optional[float] = None):
    """
    Calculate risk parameters for a trade signal.
    
    Args:
        signal_confidence: Signal confidence score
        entry_price: Entry price
        atr: ATR from trading timeframe
        distance_from_midline: Distance from BB midline (fraction)
        distance_outside_band: Distance outside band (fraction)
        probability_of_reversion: Historical probability of reversion
        regime_state: Current regime ("RANGE", "TREND_UP", "TREND_DOWN")
        band_width_pct: Bollinger Band width as percentage
        atr_tracking: Optional ATR from tracking timeframe for tighter stops
        projected_tp: Optional projected take profit from SMA slope
    
    Returns:
        Dictionary with risk parameters or None if trade should be rejected
    """
    # No confidence threshold gating - signal validity checked by SignalEngine
    # (BB proximity + reversal confirmation + ride suppression)

    # Position sizing (REQUIRED - no fallbacks)
    balance = float(config.HARDCODED_TESTNET_BALANCE)
    risk_per_trade_pct = float(config.RISK_PER_TRADE_PCT)
    max_position_size_pct = float(config.MAX_POSITION_SIZE_PCT)
    
    # Calculate logical stop loss
    # Use tracking ATR if available (tighter stops), scaled to trading context
    # Tracking ATR * ratio approximates trading ATR scale
    atr_for_sl = atr_tracking * (config.TRADING_TIMEFRAME_MINUTES / config.TRACKING_TIMEFRAME_MINUTES) if atr_tracking and atr_tracking > 0 else atr
    sl_multiplier = float(config.ATR_MULTIPLIER_FOR_STOP)
    max_sl_pct = float(config.MAX_STOP_LOSS_PCT)
    
    if distance_from_midline < 0:  # LONG
        # Stop below entry, volatility-adjusted
        sl_distance = min(max_sl_pct, sl_multiplier * atr_for_sl / entry_price)
        stop_loss = entry_price * (1 - sl_distance)
    else:  # SHORT  
        sl_distance = min(max_sl_pct, sl_multiplier * atr_for_sl / entry_price)
        stop_loss = entry_price * (1 + sl_distance)
    
    # Calculate position size based on RISK, not allocation
    risk_per_share = abs(entry_price - stop_loss)
    if risk_per_share <= 0:
        return None
        
    risk_amount = balance * risk_per_trade_pct
    shares = risk_amount / risk_per_share
    position_size_usd = shares * entry_price
    
    # Cap position size
    max_position_usd = balance * max_position_size_pct
    position_size_usd = min(position_size_usd, max_position_usd)
    
    # Recalculate actual shares after capping
    shares = position_size_usd / entry_price
    allocation_percent = (position_size_usd / balance) * 100

    # Take profit - use projected SMA path if available, otherwise conservative estimate
    rr_ratio = float(config.RISK_REWARD_RATIO)
    max_tp_frac = float(config.TAKE_PROFIT_FRAC_USD)
    
    if projected_tp is not None and projected_tp > 0:
        # Use projected SMA TP
        take_profit = projected_tp
    else:
        # Fallback: risk-reward based TP
        if distance_from_midline < 0:  # LONG
            tp_distance = min(max_tp_frac, rr_ratio * risk_per_share / entry_price)
            take_profit = entry_price * (1 + tp_distance)
        else:  # SHORT
            tp_distance = min(max_tp_frac, rr_ratio * risk_per_share / entry_price)
            take_profit = entry_price * (1 - tp_distance)

    risk_distance = abs(entry_price - stop_loss)
    reward_distance = abs(take_profit - entry_price)
    risk_reward = reward_distance / risk_distance if risk_distance > 0 else 0.0

    # REJECT poor risk-reward trades
    min_rr = float(config.MIN_RISK_REWARD_RATIO)
    if risk_reward < min_rr:
        return None

    return {
        "allocation_percent": allocation_percent,
        "position_size_usd": position_size_usd,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "expected_reversion_target": take_profit,
        "risk_reward": risk_reward,
    }


def compute_mfe_mae(entry_price: float, highs: np.ndarray, lows: np.ndarray, direction: str) -> Dict[str, float]:
    """
    Compute Maximum Favorable Excursion (MFE) and Maximum Adverse Excursion (MAE).
    
    Args:
        entry_price: Entry price of the trade
        highs: Array of high prices after entry
        lows: Array of low prices after entry
        direction: "LONG" or "SHORT"
    
    Returns:
        Dictionary with MFE and MAE values
    """
    if len(highs) == 0 or len(lows) == 0:
        return {"mfe": 0.0, "mae": 0.0}
    
    if direction == "LONG":
        # MFE: max high - entry (favorable move up)
        mfe = float(np.max(highs) - entry_price)
        # MAE: entry - min low (adverse move down)
        mae = float(entry_price - np.min(lows))
    else:  # SHORT
        # MFE: entry - min low (favorable move down)
        mfe = float(entry_price - np.min(lows))
        # MAE: max high - entry (adverse move up)
        mae = float(np.max(highs) - entry_price)
    
    return {"mfe": mfe, "mae": mae}


def compute_trade_efficiency(pnl: float, holding_time_minutes: int) -> float:
    """
    Compute trade efficiency as PnL per minute.
    
    Args:
        pnl: Profit/loss in USD
        holding_time_minutes: Duration of trade in minutes
    
    Returns:
        Efficiency (USD/minute)
    """
    if holding_time_minutes <= 0:
        return 0.0
    return pnl / holding_time_minutes