# free signals: https://194-242-56-10.sslip.io/m/gh
"""Handles all market data fetching from the broker API, with a 48h cache for REST calls."""

import pandas as pd
from broker.base_client import BrokerAPIError
import sys
import os
from datetime import datetime

# This block allows you to run this file directly and fixes import issues
if 'src' not in sys.path:
    sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import config

# Non-tradable quote codes to exclude - applied early to reduce unnecessary data processing.
# Covers USD-pegged stable quote instruments and fiat cross quotes that aren't part of the
# tradable universe for this strategy.
EXCLUDED_QUOTE_CODES = [
    # USD-pegged quote instruments
    "USD", "USDC", "BUSD", "FDUSD", "TUSD", "USDP", "GUSD", "DAI",
    "USDD", "PYUSD", "USTC", "SUSD", "FRAX", "LUSD", "CRVUSD", "GHO",
    "USDE", "BFUSD", "USD0", "USDJ", "CUSD", "MUSD", "HUSD", "ZUSD",
    # Other fiat currencies
    "EUR", "GBP", "AUD", "BRL", "TRY", "PLN", "RON", "ARS", "BIDR",
    "IDRT", "UAH", "RUB", "NGN", "ZAR", "MXN", "COP", "JPY", "KRW"
]


def _is_excluded_pair(symbol: str) -> bool:
    """Check if symbol quotes in a non-tradable code (base asset check)."""
    if not symbol.endswith("USD"):
        return True  # Only keep USD-quoted pairs
    base = symbol[:-3]
    return base.upper() in EXCLUDED_QUOTE_CODES
from utils.session import get_session_timestamp
from utils.file_cache import find_recent_file_by_prefix, timestamped_path
from data_loggers.api_data_logger import APIDataLogger
from broker.router import create_sync_client

# Cache directories
REST_CACHE_DIR = os.path.join("data", "cache", "rest")
CANDLES_CACHE_DIR = os.path.join(REST_CACHE_DIR, "candles")
TICKER_CACHE_DIR = os.path.join(REST_CACHE_DIR, "tickers")

class MarketDataFetcher:
    """Handles all data fetching from the broker API with 48h cache for REST."""
    def __init__(self, api_logger: APIDataLogger | None = None):
        try:
            self.client = create_sync_client()
            self.client.ping()
            print("Successfully connected to broker API.")
        except BrokerAPIError as e:
            print(f"FATAL: Broker API error on connection: {e}")
            print("Please check your API keys and permissions in config.py.")
            raise
        except Exception as e:
            print(f"FATAL: An unexpected error occurred on connection: {e}")
            raise
        self.api_logger = api_logger or APIDataLogger()

    def get_24hr_ticker_data(self) -> pd.DataFrame:
        """
        Fetches 24-hour ticker statistics for all symbols.
        Uses 48-hour cache if available.
        """
        print("Fetching 24hr ticker data from broker API (48h cache)...")
        # Try cache
        cache_prefix = "tickers_all"
        recent = find_recent_file_by_prefix(TICKER_CACHE_DIR, cache_prefix, within_hours=48)
        if recent:
            print(f"Using cached 24hr tickers: {recent}")
            df = pd.read_csv(recent)
        else:
            try:
                tickers = self.client.get_ticker_24h()
                if not tickers:
                    raise ValueError("Broker API returned NO ticker data. Check API key permissions and network.")
                df = pd.DataFrame(tickers)
                # Save cache
                ts = get_session_timestamp()
                path = timestamped_path(TICKER_CACHE_DIR, cache_prefix, ts)
                os.makedirs(TICKER_CACHE_DIR, exist_ok=True)
                df.to_csv(path, index=False)
                # Log API
                self.api_logger.log_rest_dataframe("get_ticker_24h", "*", "*", {}, df)
            except BrokerAPIError as e:
                print(f"ERROR in get_24hr_ticker_data: {e}")
                raise
            except Exception as e:
                print(f"An unexpected error occurred in get_24hr_ticker_data: {e}")
                raise

        # Early filtering: USD pairs only, exclude non-tradable quotes and leveraged instruments
        initial_count = len(df)
        df = df[df['symbol'].str.endswith('USD')]
        df = df[~df['symbol'].str.contains('UP|DOWN|BULL|BEAR')]
        df = df[~df['symbol'].apply(_is_excluded_pair)]

        # Convert numeric columns
        numeric_cols = ['priceChangePercent', 'quoteVolume']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        df = df.dropna(subset=numeric_cols)

        print(f"Fetched {initial_count} symbols -> {len(df)} tradeable USD pairs (excluded quotes/fiat/leveraged instruments removed)")
        return df

    def get_historical_candles(self, symbol: str, interval: str, lookback_hours: int) -> pd.DataFrame:
        """
        Fetches historical OHLCV data for a given symbol.
        Uses 48-hour cache per (symbol, interval) if available.
        """
        try:
            cache_prefix = f"{symbol}_{interval}"
            recent = find_recent_file_by_prefix(CANDLES_CACHE_DIR, cache_prefix, within_hours=48)
            if recent:
                print(f"[CACHE] Using candles for {symbol} {interval}: {recent}")
                df = pd.read_csv(recent, parse_dates=['timestamp'])
                return df[['timestamp', 'open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']]

            # If no cache, fetch fresh
            limit = int(lookback_hours * (60 / self._interval_to_minutes(interval)))
            candles = self.client.get_candles(symbol, interval, start=f"{lookback_hours} hours ago UTC", limit=limit)
            if not candles:
                print(f"Warning: No candle data returned for {symbol}. It might be a new or delisted instrument.")
                return pd.DataFrame()

            df = pd.DataFrame(candles, columns=[
                'timestamp', 'open', 'high', 'low', 'close', 'volume',
                'close_time', 'quote_asset_volume', 'number_of_trades',
                'taker_buy_base_asset_volume', 'taker_buy_quote_asset_volume', 'ignore'
            ])
            numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']
            df[numeric_cols] = df[numeric_cols].apply(pd.to_numeric, errors='coerce')
            df['timestamp'] = pd.to_datetime(pd.to_numeric(df['timestamp'], errors='coerce'), unit='ms', utc=True)
            # Save cache
            ts = get_session_timestamp()
            path = timestamped_path(CANDLES_CACHE_DIR, cache_prefix, ts)
            os.makedirs(CANDLES_CACHE_DIR, exist_ok=True)
            df[['timestamp', 'open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']].to_csv(path, index=False)
            # Log API rows
            self.api_logger.log_rest_dataframe(
                endpoint="get_historical_candles",
                symbol=symbol,
                interval=interval,
                params={"lookback_hours": lookback_hours, "limit": limit},
                df=df[['timestamp', 'open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']]
            )
            return df[['timestamp', 'open', 'high', 'low', 'close', 'volume', 'quote_asset_volume']]
        except BrokerAPIError as e:
            print(f"ERROR fetching candles for {symbol}: {e}")
            raise
        except Exception as e:
            print(f"An unexpected error occurred while fetching candles for {symbol}: {e}")
            raise

    @staticmethod
    def _interval_to_minutes(interval: str) -> int:
        if interval.endswith('m'): return int(interval[:-1])
        if interval.endswith('h'): return int(interval[:-1]) * 60
        if interval.endswith('d'): return int(interval[:-1]) * 1440
        return 1

# --- To run this file directly for testing ---
if __name__ == "__main__":
    print("\n--- Testing MarketDataFetcher directly ---")
    try:
        api_logger = APIDataLogger()
        fetcher = MarketDataFetcher(api_logger=api_logger)
        print("\n1. Testing get_24hr_ticker_data()...")
        ticker_df = fetcher.get_24hr_ticker_data()
        if not ticker_df.empty:
            print(f"Successfully fetched {len(ticker_df)} tickers.")
            print(ticker_df.head())
        else:
            print("Ticker fetch returned no data, but did not crash (check warnings).")
        print("\n2. Testing get_historical_candles() for EURUSD...")
        candles_df = fetcher.get_historical_candles('EURUSD', config.TRADING_CANDLE_INTERVAL, 2)
        if not candles_df.empty:
            print("Successfully fetched candles for EURUSD.")
            print(candles_df.head())
        else:
            print("Candle fetch returned no data, but did not crash.")
    except Exception as e:
        print(f"\n--- A test failed with an unhandled exception: {e} ---")
        import traceback
        traceback.print_exc()
