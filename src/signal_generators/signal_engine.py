# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
import asyncio
from datetime import datetime, timezone
from typing import List, Dict, Optional, Set

import pandas as pd
import numpy as np

import config
from utils.technical_analysis import (
    add_all_ta_features, 
    detect_ride_condition, 
    detect_reversal_signals,
    compute_projected_sma_tp
)
from signal_generators.regime import classify_regime, classify_regime_multi_timeframe, is_favorable_regime_for_mr, BARS_8H
from signal_generators.reversion_stats import compute_reversion_probability
from signal_generators.risk_manager import calculate_risk_parameters, compute_mfe_mae, compute_trade_efficiency
from evaluators.mr_evaluator import evaluate_symbols
from utils.rich_output import print_info, print_error, print_signals_table, console
from signal_generators.evals_reporter import EvalsReporter
from signal_generators.data_streams import (
    build_dataframe, 
    get_latest_ts, 
    is_pure_excluded_quote_pair,
    is_symbol_under_tracking,
    symbols_under_tracking,
    TRADING_INTERVAL,
    TRACKING_INTERVAL
)

# Import trade monitor for post-trade tracking
try:
    from data_loggers.enhanced_trade_logger import TradeMonitor
except ImportError:
    TradeMonitor = None


class SignalEngine:
    """
    Enhanced signal engine with:
      - Multi-timeframe analysis (trading for context, tracking for entry)
      - BB proximity detection triggering tracking timeframe monitoring
      - Reversal confirmation on tracking (patterns, volatility, momentum)
      - Ride suppression filter
      - Entry on tracking rejection bar
      - Freshness detection (new vs stale candle)
      - Always-built eval rows (even on stale candles)
      - Signal generation only on new candle
      - Percentage-based expected move gating
      - Duplicate suppression
      - Optional penalty for non-tradable quote pairs
      - Post-trade price tracking for MFE/MAE
      
    Timeframes are config-driven:
      - Trading: config.TRADING_TIMEFRAME_MINUTES (MR evaluation, signals)
      - Tracking: config.TRACKING_TIMEFRAME_MINUTES (entry timing, MFE/MAE)
    """

    def __init__(
        self,
        event_queue: asyncio.Queue,
        long_trader=None,
        short_trader=None,
        signal_logger=None,
        rebuild_interval_seconds: int = 3600,
        evals_reporter: Optional[EvalsReporter] = None,
        data_streams=None,  # Reference to DataStreams for tracking monitoring
        trade_monitor=None,  # Post-trade tracking (TradeMonitor instance)
    ):
        self.event_queue = event_queue
        self.long_trader = long_trader
        self.short_trader = short_trader
        self.signal_logger = signal_logger
        self.rebuild_interval = rebuild_interval_seconds
        self._running = False
        self._shortlist: List[str] = []
        self._last_rebuild_ts = 0.0
        self._loop_task: Optional[asyncio.Task] = None
        self.data_streams = data_streams
        
        # Initialize trade monitor for post-trade tracking
        if trade_monitor is not None:
            self.trade_monitor = trade_monitor
        elif TradeMonitor is not None:
            self.trade_monitor = TradeMonitor()
        else:
            self.trade_monitor = None

        self._evals_reporter = evals_reporter
        self._last_candle_ts_trading: Dict[str, Optional[pd.Timestamp]] = {}
        self._last_candle_ts_tracking: Dict[str, Optional[pd.Timestamp]] = {}
        self._last_signal_params: Dict[str, Dict[str, float]] = {}
        
        # Track symbols with BB proximity (candidates for tracking monitoring)
        self._proximity_candidates: Dict[str, Dict] = {}
        
        # Track ride suppression state per symbol
        self._ride_suppressed: Set[str] = set()

        # Tunables (REQUIRED - no fallbacks)
        self.min_conf_change = float(config.MIN_CONF_CHANGE)
        self.min_price_change_frac = float(config.MIN_PRICE_CHANGE_FRAC)
        self.min_expected_move_pct = float(config.MIN_EXPECTED_MOVE_PCT)
        self.stale_grace_seconds = int(config.STALE_CANDLE_GRACE_SECONDS)
        self.penalize_excluded_quotes = bool(config.PENALIZE_EXCLUDED_QUOTES)
        
        # Multi-timeframe settings
        self.bb_proximity_min = float(config.BB_PROXIMITY_MIN)
        self.bb_overshoot_bonus_weight = float(config.BB_OVERSHOOT_BONUS_WEIGHT)
        self.ride_min_bars = int(config.RIDE_MIN_BARS)

    async def start(self, initial_universe: List[str]):
        if self._running:
            return
        self._running = True
        await self._rebuild_shortlist(initial_universe)
        self._loop_task = asyncio.create_task(self._consume_events())

    async def stop(self):
        self._running = False
        if self._loop_task:
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
            self._loop_task = None
        
        # Stop trade monitor and flush logs
        if self.trade_monitor:
            self.trade_monitor.stop()

    async def _consume_events(self):
        while self._running:
            try:
                evt = await self.event_queue.get()
                if not isinstance(evt, dict):
                    continue
                
                # Handle tracking candle updates for monitored symbols
                if evt.get("event") == "candle_update" and evt.get("interval") == TRACKING_INTERVAL:
                    symbol = evt.get("symbol")
                    
                    # Update trade monitor with tracking candle for MFE/MAE tracking
                    if self.trade_monitor and symbol:
                        candle = evt.get("candle", {})
                        high = float(candle.get("high", 0))
                        low = float(candle.get("low", 0))
                        close = float(candle.get("close", 0))
                        if high > 0 and low > 0:
                            closed_trades = self.trade_monitor.update_with_candle(symbol, high, low, close)
                            for trade in closed_trades:
                                print_info(f"[SignalEngine] Trade closed: {trade.trade_id} {trade.outcome} "
                                          f"PnL={trade.pnl_usd:.2f} USD MFE={trade.mfe:.4f} MAE={trade.mae:.4f}")
                    
                    # Process for reversal entry detection
                    if symbol and symbol in self._proximity_candidates:
                        await self._process_tracking_update(symbol)
                        
            except Exception as e:
                print_error(f"[SignalEngine] Event loop error: {e}")

    async def _process_tracking_update(self, symbol: str):
        """
        Process tracking timeframe update for symbols under close monitoring.
        
        Trading timeframe provides: BB bands, SMA slope (for trade decisions)
        Tracking timeframe provides: latest price, ATR, volume, candlesticks
        """
        if symbol not in self._proximity_candidates:
            return
        
        candidate = self._proximity_candidates[symbol]
        direction = candidate["direction"]  # Required - fail fast
        
        # Get TRADING timeframe data for BB/SMA (trade decisions)
        df_trading = build_dataframe(symbol, TRADING_INTERVAL)
        if df_trading is None or df_trading.empty:
            return
        df_trading_feat = add_all_ta_features(df_trading)
        if df_trading_feat is None or df_trading_feat.empty:
            return
        
        # Get TRACKING timeframe data for price/ATR/volume/patterns
        df_tracking = build_dataframe(symbol, TRACKING_INTERVAL)
        if df_tracking is None or len(df_tracking) < 10:
            return
        df_tracking_feat = add_all_ta_features(df_tracking)
        if df_tracking_feat is None or df_tracking_feat.empty:
            return
        
        # Extract trading timeframe BB/SMA values (required - fail fast)
        bb_period = config.BBANDS_PERIOD
        bb_std = config.BBANDS_STD_DEV
        last_trading = df_trading_feat.iloc[-1]
        trading_bb_lower = float(last_trading[f"BBL_{bb_period}_{bb_std}"])
        trading_bb_upper = float(last_trading[f"BBU_{bb_period}_{bb_std}"])
        trading_sma_slope = float(last_trading["sma_slope_normalized"])
        
        # Check for ride condition using TRADING timeframe BB/SMA
        if detect_ride_condition(
            df_tracking_feat, 
            direction, 
            self.ride_min_bars,
            trading_bb_lower=trading_bb_lower,
            trading_bb_upper=trading_bb_upper,
            trading_sma_slope=trading_sma_slope
        ):
            self._ride_suppressed.add(symbol)
            self._proximity_candidates.pop(symbol, None)
            
            # Stop tracking monitoring
            if self.data_streams:
                self.data_streams.stop_tracking_monitoring(symbol)
            
            print_info(f"[SignalEngine] Ride detected on {symbol}, suppressing fade entry")
            return
        
        # Check for reversal confirmation using TRADING timeframe SMA slope
        reversal_signals = detect_reversal_signals(
            df_tracking_feat, 
            direction,
            trading_sma_slope=trading_sma_slope
        )
        
        if reversal_signals["composite_reversal"]:  # Required field - fail fast
            # Generate entry signal on tracking rejection
            print_info(f"[SignalEngine] Reversal confirmed on {symbol} ({direction})")
            
            # Build signal with tracking entry price
            await self._generate_tracking_entry_signal(symbol, candidate, df_tracking_feat, reversal_signals)

    async def _generate_tracking_entry_signal(self, symbol: str, candidate: Dict, df_tracking: pd.DataFrame, reversal_signals: Dict):
        """
        Generate entry signal based on tracking timeframe reversal confirmation.
        
        Trading timeframe provides: BB bands, SMA, z_score, RSI (trade structure)
        Tracking timeframe provides: entry price (close), ATR, volume, candlesticks
        """
        # Get trading timeframe data for BB/SMA context
        df_trading = build_dataframe(symbol, config.TRADING_CANDLE_INTERVAL)
        if df_trading is None or df_trading.empty:
            return
        
        df_trading_feat = add_all_ta_features(df_trading)
        if df_trading_feat is None or df_trading_feat.empty:
            return
        
        direction = candidate["direction"]  # Required - fail fast
        
        # BB/SMA from TRADING timeframe (trade structure)
        bb_period = config.BBANDS_PERIOD
        bb_std = config.BBANDS_STD_DEV
        
        last_trading = df_trading_feat.iloc[-1]
        sma_slope = float(last_trading["sma_slope_normalized"])  # Required - fail fast
        slope_threshold = float(config.RIDE_SLOPE_ALIGNMENT_THRESHOLD)
        
        # For LONG, slope should be flat or positive (not strongly negative)
        # For SHORT, slope should be flat or negative (not strongly positive)
        if direction == "LONG" and sma_slope < -slope_threshold * 2:
            print_info(f"[SignalEngine] {symbol} LONG rejected: trading slope too negative ({sma_slope:.6f})")
            return
        if direction == "SHORT" and sma_slope > slope_threshold * 2:
            print_info(f"[SignalEngine] {symbol} SHORT rejected: trading slope too positive ({sma_slope:.6f})")
            return
        
        # Entry price from TRACKING timeframe (latest available price)
        last_tracking = df_tracking.iloc[-1]
        entry_price = float(last_tracking["close"])
        
        # Get projected TP from SMA path (trading timeframe)
        projected_tp = compute_projected_sma_tp(df_trading_feat, direction, entry_price)
        
        # ATR from both timeframes - trading for context, tracking for tighter stops
        atr_trading = float(last_trading["ATR_14"])
        atr_tracking = float(last_tracking["ATR_14"])
        
        # Calculate risk parameters with tracking ATR for tighter stops
        risk = calculate_risk_parameters(
            signal_confidence=candidate["confidence"],
            entry_price=entry_price,
            atr=atr_trading,
            distance_from_midline=candidate["distance_mid_frac"],
            distance_outside_band=candidate["distance_outside_frac"],
            probability_of_reversion=candidate["probability"],
            regime_state=candidate["regime"],
            band_width_pct=candidate["band_width_pct"],
            atr_tracking=atr_tracking,
            projected_tp=projected_tp,
        )
        
        if risk is None:
            return
        
        # BB values from TRADING timeframe (trade structure)
        bbu = float(last_trading[f"BBU_{bb_period}_{bb_std}"])
        bbl = float(last_trading[f"BBL_{bb_period}_{bb_std}"])
        bbm = float(last_trading[f"BBM_{bb_period}_{bb_std}"])
        bb_range = max(1e-12, bbu - bbl)
        percent_b = (entry_price - bbl) / bb_range
        
        # Trading timeframe indicators (trade structure)
        atr_50 = float(last_trading["ATR_50"])
        z_score = float(last_trading["z_score"])
        rsi = float(last_trading["RSI_14"])
        
        # Tracking timeframe indicators (market microstructure)
        vol_ratio = float(last_tracking["vol_ratio"])
        
        # Get candlestick flags from tracking timeframe
        candlestick_flag = self._get_candlestick_flag(last_tracking)
        
        # Required regime from candidate - fail fast if missing
        regime_2h = candidate["regime_2h"]
        regime_8h = candidate["regime_8h"]
        
        # Expected move
        expected_move_pct = abs(risk["take_profit"] - entry_price) / max(entry_price, 1e-12) * 100.0
        
        # Build the signal with all spec-required fields
        signal = {
            "signal_id": f"{symbol}-{int(datetime.now(timezone.utc).timestamp())}",
            "symbol": symbol,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "direction": direction,
            "entry_type": "tracking_rejection",  # Entry on tracking timeframe reversal
            "confidence": candidate["confidence"],
            "probability_of_reversion": candidate["probability"],
            
            # BB metrics (spec-required)
            "bb_upper": bbu,
            "bb_lower": bbl,
            "bb_mid": bbm,
            "percent_b": round(percent_b, 4),
            "bb_width": round(bbu - bbl, 6),
            "bb_progress": candidate["bb_progress"],
            "band_width_pct": candidate["band_width_pct"],
            
            # Technical indicators (trading = primary, tracking = monitoring)
            "sma_slope_trading": sma_slope,
            "atr_14_trading": atr_trading,
            "atr_50_trading": atr_50,
            "atr_14_tracking": atr_tracking,
            "z_score": z_score,
            "rsi": rsi,
            
            # Volume (spec-required)
            "vol_ratio": vol_ratio,
            "vol_spike": vol_ratio > 2.0,
            
            # Candlestick patterns (spec-required)
            "candlestick_flag": candlestick_flag,
            
            # Regime (spec-required)
            "regime_state": candidate["regime"],
            "regime_2h": regime_2h,
            "regime_8h": regime_8h,
            
            # Reversal confirmation signals (tracking timeframe specific - required)
            "reversal_pattern": reversal_signals["rejection_pattern"],
            "volatility_contraction": reversal_signals["volatility_contraction"],
            "momentum_flip": reversal_signals["momentum_flip"],
            "volume_exhaustion": reversal_signals["volume_exhaustion"],
            
            # Risk/trade params
            "distance_from_midline": candidate["distance_mid_frac"],
            "distance_outside_band": candidate["distance_outside_frac"],
            "entry_price": entry_price,
            "stop_loss": float(risk["stop_loss"]),
            "take_profit": float(risk["take_profit"]),
            "position_size_usd": float(risk["position_size_usd"]),
            "allocation_percent": float(risk["allocation_percent"]),
            "risk_reward_estimate": float(risk["risk_reward"]),
            "expected_move_pct": expected_move_pct,
        }
        
        # Route to traders - all valid signals are routed (no threshold gating)
        # Signal validity determined by: BB proximity + reversal confirmation + risk validation
        self._route_to_traders(signal)
        
        # Register trade with monitor for post-trade tracking
        if self.trade_monitor:
                # Use signal dict directly for indicators
                indicators = {
                    "BB_upper": signal["bb_upper"],
                    "BB_lower": signal["bb_lower"],
                    "BB_mid": signal["bb_mid"],
                    "percent_b": signal["percent_b"],
                    "BB_width": signal["bb_width"],
                    "sma_slope_trading": signal["sma_slope_trading"],
                    "ATR_14_trading": signal["atr_14_trading"],
                    "ATR_50_trading": signal["atr_50_trading"],
                    "ATR_14_tracking": signal["atr_14_tracking"],
                    "vol_ratio": signal["vol_ratio"],
                    "vol_spike": signal["vol_spike"],
                    "candlestick_flag": signal["candlestick_flag"],
                }
                regime = {
                    "regime_2h": signal["regime_2h"],
                    "regime_8h": signal["regime_8h"],
                    "adx_2h": float(last_trading["ADX_14"]),  # Required - fail fast
                    "adx_8h": None,  # Not available - explicit None
                }
                self.trade_monitor.open_trade(
                    trade_id=signal["signal_id"],
                    symbol=symbol,
                    direction=direction.lower(),
                    entry_price=entry_price,
                    stop_loss=signal["stop_loss"],
                    take_profit=signal["take_profit"],
                    position_size_usd=signal["position_size_usd"],
                    indicators=indicators,
                    regime=regime,
                )
        
        # Remove from proximity candidates and stop monitoring
        self._proximity_candidates.pop(symbol, None)
        if self.data_streams:
            self.data_streams.stop_tracking_monitoring(symbol)
    
    def _get_candlestick_flag(self, candle: pd.Series) -> str:
        """Extract candlestick pattern flag from candle data."""
        flags = []
        if candle.get("hammer", False):
            flags.append("pinbar")
        if candle.get("engulfing", False):
            flags.append("engulfing")
        return ",".join(flags) if flags else ""

    async def _rebuild_shortlist(self, universe_symbols: List[str]):
        if not universe_symbols:
            return
        self._shortlist = evaluate_symbols(universe_symbols)
        self._last_rebuild_ts = datetime.now(timezone.utc).timestamp()
        print_info(f"[SignalEngine] Shortlist size: {len(self._shortlist)}")

    async def batch_scan(self):
        batch_ts = datetime.now(timezone.utc).isoformat()
        now_ts = datetime.now(timezone.utc).timestamp()
        if now_ts - self._last_rebuild_ts >= self.rebuild_interval and self._shortlist:
            print_info("[SignalEngine] Rebuilding shortlist (interval trigger).")
            await self._rebuild_shortlist(self._shortlist)

        if not self._shortlist:
            print_info(f"[{batch_ts}] No symbols in shortlist.")
            return

        bb_touch_thr = float(config.BB_TOUCH_THRESHOLD)

        eval_rows: List[Dict] = []
        display_signals: List[Dict] = []

        counters = {
            "symbols": 0,
            "evals": 0,
            "stale": 0,
            "new_candle": 0,
            "bb_fail": 0,
            "risk_none": 0,
            "expected_move_small": 0,
            "duplicate_suppressed": 0,
            "routed": 0,
            "proximity_tracking_triggered": 0,
            "ride_suppressed": 0,
        }

        for symbol in self._shortlist:
            counters["symbols"] += 1
            try:
                df5 = build_dataframe(symbol, config.TRADING_CANDLE_INTERVAL)
                df15 = build_dataframe(symbol, config.TRADING_CANDLE_INTERVAL)
                if df5 is None or df15 is None or df5.empty or df15.empty:
                    continue

                latest_ts = df5["timestamp"].iloc[-1]
                prev_ts = self._last_candle_ts_trading.get(symbol)
                new_candle = prev_ts is None or latest_ts > prev_ts
                if new_candle:
                    self._last_candle_ts_trading[symbol] = latest_ts
                    counters["new_candle"] += 1
                else:
                    # age check
                    age_sec = (datetime.now(timezone.utc) - latest_ts.to_pydatetime()).total_seconds()
                    if age_sec > (300 + self.stale_grace_seconds):
                        counters["stale"] += 1

                # Build eval snapshot (always)
                basic_eval = self._build_basic_eval(symbol, df5, df15, bb_touch_thr)
                if not basic_eval:
                    continue
                basic_eval["stale"] = not new_candle
                eval_rows.append(basic_eval)
                counters["evals"] += 1
                
                # Check for ride suppression - skip if previously suppressed
                if symbol in self._ride_suppressed:
                    counters["ride_suppressed"] += 1
                    # Clear suppression after price returns inside BB range (< 0.7 proximity)
                    if basic_eval["bb_progress"] < 0.7:  # Required field
                        self._ride_suppressed.discard(symbol)
                    continue

                # Only attempt full signal on new candle
                if not new_candle:
                    continue
                    
                # Required from basic_eval - will KeyError if missing
                bb_progress = basic_eval["bb_progress"]
                direction = basic_eval["direction_candidate"]
                
                # If already in tracking monitoring, skip standard signal processing
                if symbol in self._proximity_candidates:
                    continue
                
                # BB proximity >= 85% -> trigger tracking monitoring
                # No max threshold - overshoot (bb_progress > 1.0) is a POSITIVE signal
                if self.data_streams and bb_progress >= self.bb_proximity_min:
                    # Calculate overshoot bonus (price crossed BB band)
                    overshoot = max(0.0, bb_progress - 1.0)
                    overshoot_bonus = overshoot * self.bb_overshoot_bonus_weight
                    
                    # Start tracking monitoring for close entry timing - all fields required
                    self._proximity_candidates[symbol] = {
                        "direction": direction,
                        "bb_progress": bb_progress,
                        "bb_overshoot": overshoot,
                        "overshoot_bonus": overshoot_bonus,
                        "confidence": basic_eval["composite_score"] + overshoot_bonus,
                        "probability": basic_eval["probability_of_reversion"],
                        "regime": basic_eval["regime_state"],
                        "regime_2h": basic_eval["regime_2h"],
                        "regime_8h": basic_eval["regime_8h"],
                        "distance_mid_frac": basic_eval["distance_mid_frac"],
                        "distance_outside_frac": basic_eval["distance_outside_frac"],
                        "band_width_pct": basic_eval["band_width_pct"],
                        "atr": basic_eval["atr"],
                        "z_score": basic_eval["z_score"],
                        "triggered_at": datetime.now(timezone.utc).isoformat(),
                    }
                    
                    # Start tracking interval monitoring (async task)
                    asyncio.create_task(self.data_streams.start_tracking_monitoring(symbol))
                    print_info(f"[SignalEngine] Started {TRACKING_INTERVAL} monitoring for {symbol} (bb_progress={bb_progress:.2f})")
                    
                    counters["proximity_tracking_triggered"] += 1
                    continue

                sig = self._build_signal(symbol, df5, df15, bb_touch_thr, basic_eval)
                if sig is None:
                    counters["bb_fail"] += 1
                    continue

                # Validate risk & expected move gating
                expected_move_pct = sig.get("expected_move_pct")
                if expected_move_pct is None or expected_move_pct < self.min_expected_move_pct:
                    counters["expected_move_small"] += 1
                    continue

                # Duplicate suppression
                suppress = self._should_suppress_duplicate(symbol, sig)
                if suppress:
                    counters["duplicate_suppressed"] += 1
                    continue
                self._record_signal_params(symbol, sig)

                # Route to traders - all valid signals are routed (no threshold gating)
                # Signal validity is determined by: BB proximity + reversal confirmation + risk validation
                self._route_to_traders(sig)
                counters["routed"] += 1
                display_signals.append(sig)

                # Merge into eval row
                basic_eval.update({
                    "signal_fired": True,
                    "confidence_final": sig["confidence"],
                    "entry_price": sig["entry_price"],
                    "take_profit": sig["take_profit"],
                    "stop_loss": sig["stop_loss"],
                    "risk_reward_estimate": sig["risk_reward_estimate"],
                    "expected_move_pct": sig["expected_move_pct"],
                })

            except Exception as e:
                print_error(f"[SignalEngine] Error processing {symbol}: {e}")

        # Store evals
        if self._evals_reporter:
            self._evals_reporter.on_new_batch(eval_rows, batch_ts)

        # Diagnostics
        print_info(
            f"[BatchSummary {batch_ts}] symbols={counters['symbols']} evals={counters['evals']} "
            f"new_candle={counters['new_candle']} stale={counters['stale']} bb_fail={counters['bb_fail']} "
            f"expected_move_small={counters['expected_move_small']} dup_suppressed={counters['duplicate_suppressed']} "
            f"routed={counters['routed']} prox_tracking={counters['proximity_tracking_triggered']} "
            f"ride_supp={counters['ride_suppressed']}"
        )

        if not display_signals:
            print_info(f"[{batch_ts}] No signals for this batch.")
            return

        rows = [self._to_display_row(s) for s in display_signals]
        console.rule("", style="grey50")
        console.rule("", style="grey50")
        print_signals_table(rows, title="Live Signals (OCO-ready)")
        console.rule("", style="grey50")
        console.rule("", style="grey50")

    def _build_basic_eval(self, symbol: str, df5: pd.DataFrame, df15: pd.DataFrame, bb_touch_thr: float) -> Optional[Dict]:
        feat5 = add_all_ta_features(df5)
        feat15 = add_all_ta_features(df15)
        if feat5.empty or feat15.empty:
            return None
        latest = feat5.iloc[-1]

        # Standard regime from trading timeframe
        regime = classify_regime(feat15)
        probability = compute_reversion_probability(feat15)
        
        # Multi-timeframe regime from tracking data (2h/8h windows)
        df_tracking = build_dataframe(symbol, TRACKING_INTERVAL)
        regime_2h = "ranging"
        regime_8h = "ranging"
        regime_favorable = True
        if df_tracking is not None and len(df_tracking) >= BARS_8H:  # Need 8h of tracking data
            df_tracking_feat = add_all_ta_features(df_tracking)
            if df_tracking_feat is not None and not df_tracking_feat.empty:
                regime_result = classify_regime_multi_timeframe(df_tracking_feat)
                regime_2h = regime_result["regime_2h"]
                regime_8h = regime_result["regime_8h"]
                regime_favorable = is_favorable_regime_for_mr(regime_2h, regime_8h)

        bb_period = config.BBANDS_PERIOD
        bb_std = config.BBANDS_STD_DEV
        bbu = latest[f"BBU_{bb_period}_{bb_std}"]
        bbm = latest[f"BBM_{bb_period}_{bb_std}"]
        bbl = latest[f"BBL_{bb_period}_{bb_std}"]
        close = float(latest["close"])

        denom_lower = max(1e-12, bbm - bbl)
        denom_upper = max(1e-12, bbu - bbm)
        progress_lower = (bbm - close) / denom_lower if close <= bbm else 0.0
        progress_upper = (close - bbm) / denom_upper if close >= bbm else 0.0
        if progress_lower >= progress_upper:
            direction_candidate = "LONG"
            bb_progress = progress_lower
        else:
            direction_candidate = "SHORT"
            bb_progress = progress_upper

        # Required TA indicators - fail fast if missing
        z = float(latest["z_score"])
        rsi = float(latest["RSI_14"])
        vwap_div = float(latest["vwap_divergence"])
        distance_outside = float(latest["distance_outside_band"])
        distance_mid = float(latest["distance_from_midline"])
        band_width_pct = float(latest["BB_WIDTH_PCT"])
        atr = float(latest["ATR_14"])

        composite = 0.0
        if bb_progress >= bb_touch_thr:
            normalized = min(1.0, (bb_progress - bb_touch_thr) / max(1e-12, 1 - bb_touch_thr))
            composite += normalized * config.CONF_BB_PROGRESS_WEIGHT
            if bb_progress > 1.0:
                composite += min(config.CONF_BB_OVERSHOOT_WEIGHT, (bb_progress - 1.0) * 2.0)
        if abs(z) > 2.0:
            composite += config.CONF_Z_SCORE_2SD_WEIGHT
        if abs(z) > 2.5:
            composite += config.CONF_Z_SCORE_2_5SD_WEIGHT
        if direction_candidate == "LONG" and rsi < 30:
            composite += config.CONF_RSI_EXTREME_WEIGHT
        if direction_candidate == "SHORT" and rsi > 70:
            composite += config.CONF_RSI_EXTREME_WEIGHT
        if distance_outside > 0:
            composite += min(config.CONF_DISTANCE_OUTSIDE_WEIGHT, distance_outside * 4)
        if direction_candidate == "LONG" and vwap_div < 0:
            composite += config.CONF_VWAP_DIVERGENCE_WEIGHT
        if direction_candidate == "SHORT" and vwap_div > 0:
            composite += config.CONF_VWAP_DIVERGENCE_WEIGHT

        composite *= (config.REVERSION_PROBABILITY_BASE_FACTOR + config.REVERSION_PROBABILITY_FACTOR * probability)
        if regime == "RANGE":
            composite *= config.REGIME_RANGE_MULTIPLIER
        else:
            composite *= config.REGIME_TREND_MULTIPLIER
            
        # Multi-timeframe regime penalty
        if not regime_favorable:
            composite *= 0.85  # 15% penalty for unfavorable regime alignment

        # Non-tradable quote pair penalty
        if self.penalize_excluded_quotes and is_pure_excluded_quote_pair(symbol):
            composite *= config.EXCLUDED_QUOTE_PENALTY
            
        # Required candlestick pattern flags - fail fast if missing
        hammer = bool(latest.get("cdl_pinbar_flag", 0))
        engulfing = bool(latest.get("cdl_engulfing", 0))
        sma_slope_norm = float(latest["sma_slope_normalized"])

        return {
            "symbol": symbol,
            "direction_candidate": direction_candidate,
            "bb_progress": bb_progress,
            "z_score": z,
            "rsi": rsi,
            "probability_of_reversion": probability,
            "regime_state": regime,
            "regime_2h": regime_2h,
            "regime_8h": regime_8h,
            "regime_favorable": regime_favorable,
            "distance_mid_frac": distance_mid,
            "distance_outside_frac": distance_outside,
            "band_width_pct": band_width_pct,
            "atr": atr,
            "composite_score": round(composite, 6),
            "hammer": hammer,
            "engulfing": engulfing,
            "sma_slope_normalized": sma_slope_norm,
            "signal_fired": False,
            "confidence_final": None,
            "entry_price": None,
            "take_profit": None,
            "stop_loss": None,
            "risk_reward_estimate": None,
            "expected_move_pct": None,
        }

    def _build_signal(self, symbol: str, df5: pd.DataFrame, df15: pd.DataFrame,
                      bb_touch_thr: float, basic_eval: Dict) -> Optional[Dict]:
        # Reuse features (compute again for simplicity & correctness)
        feat5 = add_all_ta_features(df5)
        feat15 = add_all_ta_features(df15)
        if feat5.empty or feat15.empty:
            return None
        latest = feat5.iloc[-1]

        regime = classify_regime(feat15)
        probability = compute_reversion_probability(feat15)

        bb_period = config.BBANDS_PERIOD
        bb_std = config.BBANDS_STD_DEV
        bbu = latest[f"BBU_{bb_period}_{bb_std}"]
        bbm = latest[f"BBM_{bb_period}_{bb_std}"]
        bbl = latest[f"BBL_{bb_period}_{bb_std}"]
        close = float(latest["close"])

        denom_lower = max(1e-12, bbm - bbl)
        denom_upper = max(1e-12, bbu - bbm)
        progress_lower = (bbm - close) / denom_lower if close <= bbm else 0.0
        progress_upper = (close - bbm) / denom_upper if close >= bbm else 0.0

        if progress_lower >= bb_touch_thr and progress_lower >= progress_upper:
            direction = "LONG"
            bb_progress = progress_lower
        elif progress_upper >= bb_touch_thr and progress_upper > progress_lower:
            direction = "SHORT"
            bb_progress = progress_upper
        else:
            return None

        # Required TA indicators - fail fast if missing
        z = float(latest["z_score"])
        rsi = float(latest["RSI_14"])
        vwap_div = float(latest["vwap_divergence"])
        distance_outside = float(latest["distance_outside_band"])
        distance_mid = float(latest["distance_from_midline"])
        band_width_pct = float(latest["BB_WIDTH_PCT"])
        atr = float(latest["ATR_14"])

        confidence = 0.0
        if bb_progress >= bb_touch_thr:
            normalized = min(1.0, (bb_progress - bb_touch_thr) / max(1e-12, 1 - bb_touch_thr))
            confidence += normalized * config.CONF_BB_PROGRESS_WEIGHT
            if bb_progress > 1.0:
                confidence += min(config.CONF_BB_OVERSHOOT_WEIGHT, (bb_progress - 1.0) * 2.0)
        if abs(z) > 2.0:
            confidence += config.CONF_Z_SCORE_2SD_WEIGHT
        if abs(z) > 2.5:
            confidence += config.CONF_Z_SCORE_2_5SD_WEIGHT
        if direction == "LONG" and rsi < 30:
            confidence += config.CONF_RSI_EXTREME_WEIGHT
        if direction == "SHORT" and rsi > 70:
            confidence += config.CONF_RSI_EXTREME_WEIGHT
        if distance_outside > 0:
            confidence += min(config.CONF_DISTANCE_OUTSIDE_WEIGHT, distance_outside * 4)
        if direction == "LONG" and vwap_div < 0:
            confidence += config.CONF_VWAP_DIVERGENCE_WEIGHT
        if direction == "SHORT" and vwap_div > 0:
            confidence += config.CONF_VWAP_DIVERGENCE_WEIGHT

        confidence *= (config.REVERSION_PROBABILITY_BASE_FACTOR + config.REVERSION_PROBABILITY_FACTOR * probability)
        if regime == "RANGE":
            confidence *= config.REGIME_RANGE_MULTIPLIER
        else:
            confidence *= config.REGIME_TREND_MULTIPLIER

        if self.penalize_excluded_quotes and is_pure_excluded_quote_pair(symbol):
            confidence *= config.EXCLUDED_QUOTE_PENALTY

        risk = calculate_risk_parameters(
            signal_confidence=confidence,
            entry_price=close,
            atr=atr,
            distance_from_midline=distance_mid,
            distance_outside_band=distance_outside,
            probability_of_reversion=probability,
            regime_state=regime,
            band_width_pct=band_width_pct
        )
        if risk is None:
            return None

        expected_move_pct = abs(risk["take_profit"] - close) / max(close, 1e-12) * 100.0
        if expected_move_pct < self.min_expected_move_pct:
            return None

        # Compute %B = (Close - BB_lower) / (BB_upper - BB_lower)
        bb_range = max(1e-12, bbu - bbl)
        percent_b = (close - bbl) / bb_range
        
        # Required additional indicators - fail-fast if missing
        sma_slope = float(latest["sma_slope_normalized"])
        atr_50 = float(latest["ATR_50"])
        vol_ratio = float(latest["vol_ratio"])
        
        # Get candlestick flags
        candlestick_flags = []
        if latest.get("cdl_pinbar_flag", 0):
            candlestick_flags.append("pinbar")
        if latest.get("cdl_engulfing", 0):
            candlestick_flags.append("engulfing")
        candlestick_flag = ",".join(candlestick_flags) if candlestick_flags else ""
        
        # Required regime from basic_eval - fail-fast if missing
        regime_2h = basic_eval["regime_2h"]
        regime_8h = basic_eval["regime_8h"]

        return {
            "signal_id": f"{symbol}-{int(datetime.now(timezone.utc).timestamp())}",
            "symbol": symbol,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "direction": direction,
            "entry_type": "trading",  # Standard trading timeframe entry
            "confidence": round(confidence, 3),
            "probability_of_reversion": round(probability, 3),
            
            # BB metrics (spec-required)
            "bb_upper": float(bbu),
            "bb_lower": float(bbl),
            "bb_mid": float(bbm),
            "percent_b": round(percent_b, 4),
            "bb_width": round(float(bbu - bbl), 6),
            "bb_progress": bb_progress,
            "bb_threshold": bb_touch_thr,
            "band_width_pct": band_width_pct,
            
            # Technical indicators (trading = primary timeframe)
            "sma_slope_trading": sma_slope,
            "atr_14_trading": atr,
            "atr_50_trading": atr_50,
            "z_score": z,
            "rsi": rsi,
            "vwap_deviation": vwap_div,
            
            # Volume (spec-required)
            "vol_ratio": vol_ratio,
            "vol_spike": vol_ratio > 2.0,
            
            # Candlestick patterns (spec-required)
            "candlestick_flag": candlestick_flag,
            
            # Regime (spec-required)
            "regime_state": regime,
            "regime_2h": regime_2h,
            "regime_8h": regime_8h,
            
            # Reversal signals (N/A for trading timeframe entry - explicit False)
            "reversal_pattern": False,
            "volatility_contraction": False,
            "momentum_flip": False,
            "volume_exhaustion": False,
            
            # Tracking timeframe ATR (N/A for trading entry)
            "atr_14_tracking": None,
            
            # Risk/trade params
            "distance_from_midline": distance_mid,
            "distance_outside_band": distance_outside,
            "allocation_percent": float(risk["allocation_percent"]),
            "position_size_usd": float(risk["position_size_usd"]),
            "entry_price": close,
            "expected_reversion_target": float(risk["expected_reversion_target"]),
            "stop_loss": float(risk["stop_loss"]),
            "take_profit": float(risk["take_profit"]),
            "risk_reward_estimate": float(risk["risk_reward"]),
            "expected_move_pct": expected_move_pct,
        }

    def _should_suppress_duplicate(self, symbol: str, sig: Dict) -> bool:
        prev = self._last_signal_params.get(symbol)
        params = {
            "entry": sig["entry_price"],
            "sl": sig["stop_loss"],
            "tp": sig["take_profit"],
            "conf": sig["confidence"],
        }
        if not prev:
            return False
        price_change = abs(params["entry"] - prev["entry"]) / max(prev["entry"], 1e-12)
        conf_change = abs(params["conf"] - prev["conf"])
        sl_change = abs(params["sl"] - prev["sl"])
        tp_change = abs(params["tp"] - prev["tp"])
        if price_change < self.min_price_change_frac and conf_change < self.min_conf_change \
           and sl_change <= 1e-9 and tp_change <= 1e-9:
            print_info(f"[SignalEngine] Duplicate suppressed {symbol} (Δprice={price_change:.5f} Δconf={conf_change:.5f}).")
            return True
        return False

    def _record_signal_params(self, symbol: str, sig: Dict):
        self._last_signal_params[symbol] = {
            "entry": sig["entry_price"],
            "sl": sig["stop_loss"],
            "tp": sig["take_profit"],
            "conf": sig["confidence"],
        }

    def _validate_signal(self, s: Dict) -> bool:
        """Validate signal has all required fields - fail fast on missing data."""
        required = ["symbol", "signal_id", "entry_price", "position_size_usd", "confidence"]
        for field in required:
            if field not in s:
                return False
        entry = float(s["entry_price"])
        size = float(s["position_size_usd"])
        conf = float(s["confidence"])
        if entry <= 0 or size <= 0 or conf <= 0:
            return False
        return True

    def _to_display_row(self, s: Dict) -> Dict:
        """Convert signal to display format (pass-through for new spec-compliant format)."""
        # Signal already contains all spec-required fields
        return s

    def _log_signal(self, signal: Dict):
        """Log signal with all spec-required fields."""
        if not self.signal_logger:
            return
        try:
            self.signal_logger.log_signal(
                signal_id=signal["signal_id"],
                symbol=signal["symbol"],
                direction=signal["direction"],
                entry_price=signal["entry_price"],
                stop_loss=signal["stop_loss"],
                take_profit=signal["take_profit"],
                position_size_usd=signal["position_size_usd"],
                confidence=signal["confidence"],
                # BB indicators (required - will KeyError if missing)
                bb_upper=signal["bb_upper"],
                bb_lower=signal["bb_lower"],
                bb_mid=signal["bb_mid"],
                percent_b=signal["percent_b"],
                bb_width=signal["bb_width"],
                bb_progress=signal["bb_progress"],
                # Technical indicators (required - will KeyError if missing)
                sma_slope_trading=signal["sma_slope_trading"],
                atr_14_trading=signal["atr_14_trading"],
                atr_50_trading=signal["atr_50_trading"],
                atr_14_tracking=signal["atr_14_tracking"],
                z_score=signal["z_score"],
                rsi=signal["rsi"],
                # Volume (required)
                vol_ratio=signal["vol_ratio"],
                vol_spike=signal["vol_spike"],
                # Candlestick pattern (required)
                candlestick_flag=signal["candlestick_flag"],
                # Regime (required)
                regime_2h=signal["regime_2h"],
                regime_8h=signal["regime_8h"],
                # Entry type (required)
                entry_type=signal["entry_type"],
                # Reversal signals (required)
                reversal_pattern=signal["reversal_pattern"],
                volatility_contraction=signal["volatility_contraction"],
                momentum_flip=signal["momentum_flip"],
                volume_exhaustion=signal["volume_exhaustion"],
                # Extra (required)
                risk_reward=signal["risk_reward_estimate"],
                expected_move_pct=signal["expected_move_pct"],
                probability_of_reversion=signal["probability_of_reversion"],
            )
        except KeyError as e:
            print_error(f"[SignalEngine] Signal logging failed - missing required field: {e}")
        except Exception as e:
            print_error(f"[SignalEngine] Signal logging failed: {e}")

    def _route_to_traders(self, signal: Dict):
        """Route signal to traders. Signal is already in spec-compliant format."""
        try:
            if signal["direction"] == "LONG" and self.long_trader:
                print_info(f"[SignalEngine] Routing LONG {signal['signal_id']}")
                self.long_trader.submit_signal(signal)
            if signal["direction"] == "SHORT" and self.short_trader:
                print_info(f"[SignalEngine] Routing SHORT {signal['signal_id']}")
                self.short_trader.submit_signal(signal)
        except Exception as e:
            print_error(f"[SignalEngine] Trader routing error: {e}")
        self._log_signal(signal)