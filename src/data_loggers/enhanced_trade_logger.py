# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""
Enhanced Trade Logger

Comprehensive logging with all fields specified in System Features:
- Symbol, Timestamp, Direction
- Bollinger Bands metrics (BB_upper, BB_lower, BB_mid, %B, BW)
- SMA slope, ATR values
- Volume metrics (Vol_ratio, Vol_spike)
- Candlestick patterns
- Regime features (2h, 8h)
- Trade outcome (entry, exit, MFE, MAE, PnL, efficiency)

Includes post-trade price tracking for outcome determination and MFE/MAE calculation.
"""

import asyncio
import os
from datetime import datetime, timezone
from typing import Dict, Any, Optional, Callable
from dataclasses import dataclass, field
import pandas as pd

try:
    import config
except Exception:
    class _Cfg:
        CACHE_USE_XLSX = False
        CACHE_XLSX_TRADE_LOGS = True
        LIVE_ENABLE_ENHANCED_TRADE_LOG = True
    config = _Cfg()

from data_loggers.async_csv_logger import AsyncCSVLogger
from utils.session import get_session_timestamp
from utils.file_cache import timestamped_path
from data_paths import get_trades_dir


@dataclass
class OpenTrade:
    """
    Represents an open trade being tracked for post-trade price monitoring.
    Tracks MFE/MAE in real-time as tracking candles come in.
    """
    trade_id: str
    symbol: str
    direction: str  # "long" or "short"
    entry_price: float
    entry_timestamp: datetime
    stop_loss: float
    take_profit: float
    position_size_usd: float
    
    # Entry snapshot (indicators at entry time)
    entry_indicators: Dict[str, Any] = field(default_factory=dict)
    entry_regime: Dict[str, Any] = field(default_factory=dict)
    
    # Post-trade tracking
    mfe: float = 0.0  # Maximum Favorable Excursion (in USD price terms)
    mae: float = 0.0  # Maximum Adverse Excursion (in USD price terms)
    highest_price: float = 0.0  # Highest price seen since entry
    lowest_price: float = 0.0   # Lowest price seen since entry
    bars_since_entry: int = 0
    
    # Outcome (filled when trade closes)
    exit_price: Optional[float] = None
    exit_timestamp: Optional[datetime] = None
    outcome: Optional[str] = None  # "win" or "loss"
    pnl_usd: float = 0.0
    
    def __post_init__(self):
        """Initialize tracking bounds."""
        self.highest_price = self.entry_price
        self.lowest_price = self.entry_price
    
    def update_with_candle(self, high: float, low: float, close: float) -> Optional[str]:
        """
        Update MFE/MAE with new tracking candle data.
        
        Returns:
            "tp" if take profit hit, "sl" if stop loss hit, None if still open
        """
        self.bars_since_entry += 1
        
        # Update price extremes
        if high > self.highest_price:
            self.highest_price = high
        if low < self.lowest_price:
            self.lowest_price = low
        
        # Calculate MFE/MAE based on direction
        if self.direction.lower() == "long":
            # For longs: favorable = price going up, adverse = price going down
            self.mfe = max(self.mfe, high - self.entry_price)
            self.mae = min(self.mae, low - self.entry_price)  # Will be negative
            
            # Check TP/SL hit
            if high >= self.take_profit:
                return "tp"
            if low <= self.stop_loss:
                return "sl"
        else:  # short
            # For shorts: favorable = price going down, adverse = price going up
            self.mfe = max(self.mfe, self.entry_price - low)
            self.mae = min(self.mae, self.entry_price - high)  # Will be negative
            
            # Check TP/SL hit (inverted for shorts)
            if low <= self.take_profit:
                return "tp"
            if high >= self.stop_loss:
                return "sl"
        
        return None
    
    def close_trade(self, exit_price: float, outcome: str):
        """
        Close the trade and calculate final PnL.
        
        Args:
            exit_price: Price at which trade closed
            outcome: "win" or "loss"
        """
        self.exit_price = exit_price
        self.exit_timestamp = datetime.now(timezone.utc)
        self.outcome = outcome
        
        # Calculate PnL
        if self.direction.lower() == "long":
            price_change = exit_price - self.entry_price
        else:
            price_change = self.entry_price - exit_price
        
        # PnL in USD (approximate based on position size)
        position_qty = self.position_size_usd / self.entry_price
        self.pnl_usd = price_change * position_qty
    
    @property
    def holding_time_minutes(self) -> int:
        """Calculate holding time in minutes."""
        if self.exit_timestamp:
            delta = self.exit_timestamp - self.entry_timestamp
        else:
            delta = datetime.now(timezone.utc) - self.entry_timestamp
        return int(delta.total_seconds() / 60)
    
    @property
    def efficiency(self) -> float:
        """Calculate efficiency: PnL per minute."""
        minutes = self.holding_time_minutes
        if minutes > 0:
            return self.pnl_usd / minutes
        return 0.0
    
    @property
    def mfe_usd(self) -> float:
        """MFE in USD terms."""
        position_qty = self.position_size_usd / self.entry_price
        return self.mfe * position_qty
    
    @property
    def mae_usd(self) -> float:
        """MAE in USD terms (will be negative)."""
        position_qty = self.position_size_usd / self.entry_price
        return self.mae * position_qty


class TradeTracker:
    """
    Tracks open trades and monitors post-trade price movements.
    Updates MFE/MAE in real-time and determines trade outcomes.
    """
    
    def __init__(self, on_trade_closed: Optional[Callable[[OpenTrade], None]] = None):
        """
        Initialize the trade tracker.
        
        Args:
            on_trade_closed: Callback function when a trade closes (receives OpenTrade)
        """
        self._open_trades: Dict[str, OpenTrade] = {}  # trade_id -> OpenTrade
        self._symbol_trades: Dict[str, set] = {}  # symbol -> set of trade_ids
        self._on_trade_closed = on_trade_closed
        self._lock = asyncio.Lock()
    
    def open_trade(
        self,
        trade_id: str,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        position_size_usd: float,
        indicators: Optional[Dict[str, Any]] = None,
        regime: Optional[Dict[str, Any]] = None,
    ) -> OpenTrade:
        """
        Register a new trade for post-trade tracking.
        
        Returns:
            OpenTrade object for the new trade
        """
        trade = OpenTrade(
            trade_id=trade_id,
            symbol=symbol,
            direction=direction,
            entry_price=entry_price,
            entry_timestamp=datetime.now(timezone.utc),
            stop_loss=stop_loss,
            take_profit=take_profit,
            position_size_usd=position_size_usd,
            entry_indicators=indicators or {},
            entry_regime=regime or {},
        )
        
        self._open_trades[trade_id] = trade
        
        if symbol not in self._symbol_trades:
            self._symbol_trades[symbol] = set()
        self._symbol_trades[symbol].add(trade_id)
        
        return trade
    
    def update_with_candle(self, symbol: str, high: float, low: float, close: float) -> list[OpenTrade]:
        """
        Update all open trades for a symbol with new candle data.
        
        Args:
            symbol: Trading symbol
            high: Candle high
            low: Candle low  
            close: Candle close
            
        Returns:
            List of trades that closed (hit TP or SL)
        """
        closed_trades = []
        
        trade_ids = self._symbol_trades.get(symbol, set()).copy()
        for trade_id in trade_ids:
            trade = self._open_trades.get(trade_id)
            if not trade:
                continue
            
            result = trade.update_with_candle(high, low, close)
            
            if result == "tp":
                # Take profit hit
                exit_price = trade.take_profit
                trade.close_trade(exit_price, "win")
                closed_trades.append(trade)
                self._remove_trade(trade_id, symbol)
                
                if self._on_trade_closed:
                    self._on_trade_closed(trade)
                    
            elif result == "sl":
                # Stop loss hit
                exit_price = trade.stop_loss
                trade.close_trade(exit_price, "loss")
                closed_trades.append(trade)
                self._remove_trade(trade_id, symbol)
                
                if self._on_trade_closed:
                    self._on_trade_closed(trade)
        
        return closed_trades
    
    def _remove_trade(self, trade_id: str, symbol: str):
        """Remove a trade from tracking."""
        self._open_trades.pop(trade_id, None)
        if symbol in self._symbol_trades:
            self._symbol_trades[symbol].discard(trade_id)
            if not self._symbol_trades[symbol]:
                del self._symbol_trades[symbol]
    
    def get_open_trade(self, trade_id: str) -> Optional[OpenTrade]:
        """Get an open trade by ID."""
        return self._open_trades.get(trade_id)
    
    def get_trades_for_symbol(self, symbol: str) -> list[OpenTrade]:
        """Get all open trades for a symbol."""
        trade_ids = self._symbol_trades.get(symbol, set())
        return [self._open_trades[tid] for tid in trade_ids if tid in self._open_trades]
    
    def get_all_open_trades(self) -> list[OpenTrade]:
        """Get all currently open trades."""
        return list(self._open_trades.values())
    
    def get_symbols_with_open_trades(self) -> set[str]:
        """Get all symbols that have open trades."""
        return set(self._symbol_trades.keys())
    
    def force_close_trade(self, trade_id: str, exit_price: float, outcome: str) -> Optional[OpenTrade]:
        """
        Manually close a trade (e.g., for timeout or manual exit).
        
        Args:
            trade_id: Trade ID to close
            exit_price: Exit price
            outcome: "win" or "loss"
            
        Returns:
            The closed OpenTrade, or None if not found
        """
        trade = self._open_trades.get(trade_id)
        if not trade:
            return None
        
        trade.close_trade(exit_price, outcome)
        self._remove_trade(trade_id, trade.symbol)
        
        if self._on_trade_closed:
            self._on_trade_closed(trade)
        
        return trade


class EnhancedTradeLogger:
    """
    Enhanced trade logger that captures all quantifiable OHLCV-based features.
    Logs trades with comprehensive metadata for analysis and optimization.
    """
    
    # Core logging fields as defined in requirements
    CORE_FIELDS = [
        "symbol",
        "timestamp",
        "direction",
    ]
    
    # Indicator fields
    INDICATOR_FIELDS = [
        "BB_upper",
        "BB_lower",
        "BB_mid",
        "percent_b",
        "BB_width",
        "SMA_slope_trading",
        "ATR_14_trading",
        "ATR_50_trading",
        "ATR_14_tracking",
        "Vol_ratio",
        "Vol_spike",
        "candlestick_flag",
    ]
    
    # Regime fields
    REGIME_FIELDS = [
        "regime_2h",
        "regime_8h",
        "adx_2h",
        "adx_8h",
    ]
    
    # Trade outcome fields
    OUTCOME_FIELDS = [
        "entry_price",
        "exit_price",
        "stop_loss",
        "take_profit",
        "outcome",  # "win" or "loss"
        "MFE",
        "MAE",
        "PnL",
        "efficiency",  # PnL per minute
        "holding_time_minutes",
    ]
    
    def __init__(self, base_dir: Optional[str] = None):
        """Initialize the enhanced trade logger."""
        if base_dir is None:
            trades_dir = get_trades_dir()
        else:
            trades_dir = os.path.join(base_dir, "trades")
        
        os.makedirs(trades_dir, exist_ok=True)
        
        ts = get_session_timestamp()
        
        # Determine file extension based on config
        use_xlsx = bool(config.CACHE_USE_XLSX)
        xlsx_trades = bool(config.CACHE_XLSX_TRADE_LOGS)
        
        if use_xlsx and xlsx_trades:
            self.file_path = timestamped_path(trades_dir, "enhanced_trades", ts, ext=".xlsx")
            self._use_xlsx = True
            self._buffer: list[Dict[str, Any]] = []
        else:
            self.file_path = timestamped_path(trades_dir, "enhanced_trades", ts)
            self._use_xlsx = False
            self.logger = AsyncCSVLogger(self.file_path, name="EnhancedTrades")
    
    def log_trade(
        self,
        *,
        symbol: str,
        direction: str,
        entry_price: float,
        exit_price: Optional[float] = None,
        stop_loss: float,
        take_profit: float,
        outcome: Optional[str] = None,
        mfe: float = 0.0,
        mae: float = 0.0,
        pnl: float = 0.0,
        holding_time_minutes: int = 0,
        bb_upper: float = 0.0,
        bb_lower: float = 0.0,
        bb_mid: float = 0.0,
        percent_b: float = 0.0,
        bb_width: float = 0.0,
        sma_slope_trading: float = 0.0,
        atr_14_trading: float = 0.0,
        atr_50_trading: float = 0.0,
        atr_14_tracking: float = 0.0,
        vol_ratio: float = 0.0,
        vol_spike: bool = False,
        candlestick_flag: str = "",
        regime_2h: str = "ranging",
        regime_8h: str = "ranging",
        adx_2h: float = 0.0,
        adx_8h: float = 0.0,
        **extra_fields,
    ):
        """
        Log a trade with comprehensive metadata.
        
        Args:
            symbol: Trading symbol (e.g., "BTC")
            direction: "long" or "short"
            entry_price: Entry price (tracking timeframe close)
            exit_price: Exit price (TP or SL hit)
            stop_loss: Stop loss price
            take_profit: Take profit price
            outcome: "win" (TP before SL) or "loss"
            mfe: Maximum Favorable Excursion
            mae: Maximum Adverse Excursion
            pnl: Profit/Loss in USD
            holding_time_minutes: Duration of trade
            bb_upper: Bollinger Band upper
            bb_lower: Bollinger Band lower
            bb_mid: Bollinger Band middle (SMA)
            percent_b: %B indicator
            bb_width: Bollinger Band width
            sma_slope_trading: SMA slope on trading timeframe
            atr_14_trading: ATR(14) on trading timeframe
            atr_50_trading: ATR(50) on trading timeframe
            atr_14_tracking: ATR(14) on tracking timeframe
            vol_ratio: Volume / SMA(Volume)
            vol_spike: Whether volume spiked
            candlestick_flag: Detected pattern (pinbar, engulfing)
            regime_2h: 2h regime (ranging, uptrend, downtrend)
            regime_8h: 8h regime (ranging, uptrend, downtrend)
            adx_2h: ADX on 2h aggregation
            adx_8h: ADX on 8h aggregation
            **extra_fields: Any additional fields to log
        """
        # Check if logging is enabled
        if not bool(config.LIVE_ENABLE_ENHANCED_TRADE_LOG):
            return
            
        # Calculate efficiency if not provided
        efficiency = 0.0
        if holding_time_minutes > 0:
            efficiency = pnl / holding_time_minutes
        
        row = {
            # Core fields
            "symbol": symbol,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "direction": direction,
            
            # Bollinger Band metrics
            "BB_upper": round(bb_upper, 8),
            "BB_lower": round(bb_lower, 8),
            "BB_mid": round(bb_mid, 8),
            "percent_b": round(percent_b, 4),
            "BB_width": round(bb_width, 8),
            
            # Slope and volatility
            "SMA_slope_trading": round(sma_slope_trading, 8),
            "ATR_14_trading": round(atr_14_trading, 8),
            "ATR_50_trading": round(atr_50_trading, 8),
            "ATR_14_tracking": round(atr_14_tracking, 8),
            
            # Volume metrics
            "Vol_ratio": round(vol_ratio, 4),
            "Vol_spike": int(vol_spike),
            
            # Candlestick pattern
            "candlestick_flag": candlestick_flag,
            
            # Regime features
            "regime_2h": regime_2h,
            "regime_8h": regime_8h,
            "ADX_2h": round(adx_2h, 2),
            "ADX_8h": round(adx_8h, 2),
            
            # Trade outcome
            "entry_price": round(entry_price, 8),
            "exit_price": round(exit_price, 8) if exit_price else None,
            "stop_loss": round(stop_loss, 8),
            "take_profit": round(take_profit, 8),
            "outcome": outcome,
            "MFE": round(mfe, 8),
            "MAE": round(mae, 8),
            "PnL": round(pnl, 8),
            "efficiency": round(efficiency, 6),
            "holding_time_minutes": holding_time_minutes,
        }
        
        # Add extra fields
        row.update(extra_fields)
        
        if self._use_xlsx:
            self._buffer.append(row)
            # Periodically flush to XLSX
            if len(self._buffer) >= 100:
                self._flush_xlsx()
        else:
            self.logger.append_row(row)
    
    def _flush_xlsx(self):
        """Flush buffered trades to XLSX file."""
        if not self._buffer:
            return
        
        try:
            if os.path.exists(self.file_path):
                existing_df = pd.read_excel(self.file_path)
                new_df = pd.DataFrame(self._buffer)
                df = pd.concat([existing_df, new_df], ignore_index=True)
            else:
                df = pd.DataFrame(self._buffer)
            
            df.to_excel(self.file_path, index=False)
            self._buffer.clear()
        except Exception as e:
            print(f"[EnhancedTradeLogger] XLSX flush error: {e}")
    
    def log_entry_signal(
        self,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        indicators: Dict[str, Any],
        regime: Dict[str, Any],
    ):
        """
        Log when a signal is generated (before outcome is known).
        Creates a partial trade record that can be updated later.
        
        Args:
            symbol: Trading symbol
            direction: Trade direction
            entry_price: Entry price
            stop_loss: Stop loss
            take_profit: Take profit
            indicators: Dictionary of indicator values
            regime: Dictionary of regime classifications
        """
        self.log_trade(
            symbol=symbol,
            direction=direction,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            bb_upper=indicators.get("BB_upper", 0.0),
            bb_lower=indicators.get("BB_lower", 0.0),
            bb_mid=indicators.get("BB_mid", 0.0),
            percent_b=indicators.get("percent_b", 0.0),
            bb_width=indicators.get("BB_width", 0.0),
            sma_slope_trading=indicators.get("sma_slope_trading", 0.0),
            atr_14_trading=indicators.get("ATR_14_trading", 0.0),
            atr_50_trading=indicators.get("ATR_50_trading", 0.0),
            atr_14_tracking=indicators.get("ATR_14_tracking", 0.0),
            vol_ratio=indicators.get("vol_ratio", 0.0),
            vol_spike=indicators.get("vol_spike", False),
            candlestick_flag=indicators.get("candlestick_flag", ""),
            regime_2h=regime.get("regime_2h", "ranging"),
            regime_8h=regime.get("regime_8h", "ranging"),
            adx_2h=regime.get("adx_2h", 0.0),
            adx_8h=regime.get("adx_8h", 0.0),
        )
    
    def log_completed_trade(self, trade: "OpenTrade"):
        """
        Log a completed trade from an OpenTrade object.
        This captures the full trade lifecycle including post-trade metrics.
        
        Args:
            trade: OpenTrade object with complete outcome data
        """
        indicators = trade.entry_indicators
        regime = trade.entry_regime
        
        self.log_trade(
            symbol=trade.symbol,
            direction=trade.direction,
            entry_price=trade.entry_price,
            exit_price=trade.exit_price,
            stop_loss=trade.stop_loss,
            take_profit=trade.take_profit,
            outcome=trade.outcome,
            mfe=trade.mfe,
            mae=trade.mae,
            pnl=trade.pnl_usd,
            holding_time_minutes=trade.holding_time_minutes,
            bb_upper=indicators.get("BB_upper", 0.0),
            bb_lower=indicators.get("BB_lower", 0.0),
            bb_mid=indicators.get("BB_mid", 0.0),
            percent_b=indicators.get("percent_b", 0.0),
            bb_width=indicators.get("BB_width", 0.0),
            sma_slope_trading=indicators.get("sma_slope_trading", 0.0),
            atr_14_trading=indicators.get("ATR_14_trading", 0.0),
            atr_50_trading=indicators.get("ATR_50_trading", 0.0),
            atr_14_tracking=indicators.get("ATR_14_tracking", 0.0),
            vol_ratio=indicators.get("vol_ratio", 0.0),
            vol_spike=indicators.get("vol_spike", False),
            candlestick_flag=indicators.get("candlestick_flag", ""),
            regime_2h=regime.get("regime_2h", "ranging"),
            regime_8h=regime.get("regime_8h", "ranging"),
            adx_2h=regime.get("adx_2h", 0.0),
            adx_8h=regime.get("adx_8h", 0.0),
            # Additional post-trade metadata
            trade_id=trade.trade_id,
            entry_timestamp=trade.entry_timestamp.isoformat(),
            exit_timestamp=trade.exit_timestamp.isoformat() if trade.exit_timestamp else None,
            position_size_usd=trade.position_size_usd,
            highest_price=trade.highest_price,
            lowest_price=trade.lowest_price,
            bars_since_entry=trade.bars_since_entry,
            mfe_usd=trade.mfe_usd,
            mae_usd=trade.mae_usd,
        )
    
    def stop(self):
        """Stop the logger and flush any buffered data."""
        if self._use_xlsx:
            self._flush_xlsx()
        else:
            self.logger.stop()


class TradeMonitor:
    """
    Combines TradeTracker and EnhancedTradeLogger for complete trade lifecycle management.
    
    Usage:
        monitor = TradeMonitor()
        
        # When a signal is generated and trade entered:
        trade = monitor.open_trade(
            trade_id="EURUSD-123456",
            symbol="EURUSD",
            direction="long",
            entry_price=1.0850,
            stop_loss=1.0800,
            take_profit=1.0925,
            position_size_usd=100.0,
            indicators={...},
            regime={...}
        )

        # As tracking candles come in, call update:
        closed = monitor.update_with_candle("EURUSD", high=1.0900, low=1.0840, close=1.0880)
        # If closed is not empty, trades hit TP/SL
        
        # When done, stop:
        monitor.stop()
    """
    
    def __init__(self, base_dir: Optional[str] = None):
        """Initialize the trade monitor."""
        self.logger = EnhancedTradeLogger(base_dir=base_dir)
        self.tracker = TradeTracker(on_trade_closed=self._on_trade_closed)
    
    def _on_trade_closed(self, trade: OpenTrade):
        """Callback when a trade closes - logs it."""
        self.logger.log_completed_trade(trade)
    
    def open_trade(
        self,
        trade_id: str,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        position_size_usd: float,
        indicators: Optional[Dict[str, Any]] = None,
        regime: Optional[Dict[str, Any]] = None,
    ) -> OpenTrade:
        """
        Open a new trade for tracking.
        
        Returns:
            OpenTrade object that will be updated with candle data
        """
        return self.tracker.open_trade(
            trade_id=trade_id,
            symbol=symbol,
            direction=direction,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            position_size_usd=position_size_usd,
            indicators=indicators,
            regime=regime,
        )
    
    def update_with_candle(self, symbol: str, high: float, low: float, close: float) -> list[OpenTrade]:
        """
        Update all open trades for a symbol with new tracking candle.
        
        Returns:
            List of trades that closed (automatically logged)
        """
        return self.tracker.update_with_candle(symbol, high, low, close)
    
    def get_open_trades(self) -> list[OpenTrade]:
        """Get all currently open trades."""
        return self.tracker.get_all_open_trades()
    
    def get_symbols_being_tracked(self) -> set[str]:
        """Get symbols with open trades."""
        return self.tracker.get_symbols_with_open_trades()
    
    def force_close(self, trade_id: str, exit_price: float, outcome: str) -> Optional[OpenTrade]:
        """Manually close a trade."""
        return self.tracker.force_close_trade(trade_id, exit_price, outcome)
    
    def stop(self):
        """Stop the monitor and flush logs."""
        self.logger.stop()
