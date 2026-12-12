# free signals: https://194-242-56-10.sslip.io/m/gh
import os
from datetime import datetime, timezone
from typing import Dict, Any
from .async_csv_logger import AsyncCSVLogger
from utils.session import get_session_timestamp
from utils.file_cache import timestamped_path
from data_paths import get_signals_log_dir, get_trades_dir
try:
    import config
except Exception:
    class _Cfg:
        LIVE_ENABLE_SIGNAL_CSV = False
        LIVE_ENABLE_TRADE_CSV = False
    config = _Cfg()  # type: ignore


class SignalTradeLogger:
    """
    Creates two session-scoped files:
      - data/csv/logs/signals/signals_{ts}.csv
      - data/csv/trades/trades_{ts}.csv
    """
    def __init__(self, base_dir: str = None):
        if base_dir is None:
            # Use centralized paths
            signals_dir = get_signals_log_dir()
            trades_dir = get_trades_dir()
        else:
            # Legacy support
            signals_dir = os.path.join(base_dir, "signals")
            trades_dir = os.path.join(base_dir, "trades")
        os.makedirs(signals_dir, exist_ok=True)
        os.makedirs(trades_dir, exist_ok=True)
        ts = get_session_timestamp()
        signals_path = timestamped_path(signals_dir, "signals", ts)
        trades_path = timestamped_path(trades_dir, "trades", ts)
        self.signals_logger = AsyncCSVLogger(signals_path, name="Signals")
        self.trades_logger = AsyncCSVLogger(trades_path, name="Trades")

    def log_signal(
        self,
        *,
        signal_id: str,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        position_size_usd: float,
        confidence: float,
        # BB indicators (all required - no fallbacks)
        bb_upper: float,
        bb_lower: float,
        bb_mid: float,
        percent_b: float,
        bb_width: float,
        bb_progress: float,
        # Technical indicators (all required - no fallbacks)
        sma_slope_trading: float,
        atr_14_trading: float,
        atr_50_trading: float,
        atr_14_tracking: float,  # None allowed if not tracking entry
        z_score: float,
        rsi: float,
        # Volume metrics (required)
        vol_ratio: float,
        vol_spike: bool,
        # Candlestick pattern (required)
        candlestick_flag: str,
        # Regime (required)
        regime_2h: str,
        regime_8h: str,
        # Entry type (required)
        entry_type: str,
        # Reversal signals (required for tracking entry)
        reversal_pattern: bool,
        volatility_contraction: bool,
        momentum_flip: bool,
        volume_exhaustion: bool,
        # Extra (required)
        risk_reward: float,
        expected_move_pct: float,
        probability_of_reversion: float,
    ):
        """
        Log signal with all spec-required fields.
        
        Timeframe naming convention:
        - trading: Primary timeframe (config.TRADING_TIMEFRAME_MINUTES)
        - tracking: Secondary timeframe (config.TRACKING_TIMEFRAME_MINUTES)
        
        Per System Features spec:
        - BB metrics: upper, lower, mid, %B, BW
        - SMA slope, ATR (14/50), volatility
        - Candlestick patterns, volume metrics
        - Regime (2h/8h)
        - Entry/SL/TP prices
        """
        if not bool(config.LIVE_ENABLE_SIGNAL_CSV):
            return
        
        row = {
            # Core identification
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "signal_id": signal_id,
            "symbol": symbol,
            "direction": direction,
            "entry_type": entry_type,
            
            # Trade parameters
            "entry_price": entry_price,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "position_size_usd": position_size_usd,
            "confidence": round(confidence, 3),
            "risk_reward": round(risk_reward, 2),
            
            # Bollinger Band metrics
            "BB_upper": round(bb_upper, 6),
            "BB_lower": round(bb_lower, 6),
            "BB_mid": round(bb_mid, 6),
            "percent_b": round(percent_b, 4),
            "BB_width": round(bb_width, 4),
            "bb_progress": round(bb_progress, 4),
            
            # Technical indicators (trading timeframe)
            "sma_slope_trading": round(sma_slope_trading, 8),
            "ATR_14_trading": round(atr_14_trading, 6),
            "ATR_50_trading": round(atr_50_trading, 6),
            "ATR_14_tracking": round(atr_14_tracking, 6),
            "z_score": round(z_score, 4),
            "rsi": round(rsi, 2),
            
            # Volume
            "vol_ratio": round(vol_ratio, 2),
            "vol_spike": vol_spike,
            
            # Candlestick patterns
            "candlestick_flag": candlestick_flag,
            
            # Regime
            "regime_2h": regime_2h,
            "regime_8h": regime_8h,
            
            # Reversal confirmation (tracking timeframe entry)
            "reversal_pattern": reversal_pattern,
            "volatility_contraction": volatility_contraction,
            "momentum_flip": momentum_flip,
            "volume_exhaustion": volume_exhaustion,
            
            # Probability/expected move
            "probability_of_reversion": round(probability_of_reversion, 4),
            "expected_move_pct": round(expected_move_pct, 4),
        }
        
        self.signals_logger.append_row(row)

    def log_trade(self, trade: Dict[str, Any]):
        if not bool(config.LIVE_ENABLE_TRADE_CSV):
            return
        if "timestamp" not in trade:
            trade = {**trade, "timestamp": datetime.now(timezone.utc).isoformat()}
        self.trades_logger.append_row(trade)

    def stop(self):
        self.signals_logger.stop()
        self.trades_logger.stop()