# src/evaluators/universe_selector.py
from datetime import datetime, timedelta
from data_fetchers.market_data_fetcher import MarketDataFetcher
import config
from utils.rich_output import print_stage, print_info, print_warning

import sys
import os

# Add parent directory to sys.path to fix imports when running this file directly
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# Note: Non-tradable quote/fiat filtering is now done in market_data_fetcher.py for efficiency


def _is_weekday(dt: datetime) -> bool:
    """Check if the date is a weekday (Monday=0 to Friday=4)."""
    return dt.weekday() < 5


def _get_reference_date() -> datetime:
    """
    Get the reference date for universe selection:
    - If today is Monday, use Friday's data
    - Otherwise, use yesterday's data (day-1)
    - Never use weekend data
    """
    today = datetime.now()
    if today.weekday() == 0:  # Monday
        # Use Friday (3 days ago)
        return today - timedelta(days=3)
    elif today.weekday() == 6:  # Sunday
        # Use Friday (2 days ago)
        return today - timedelta(days=2)
    elif today.weekday() == 5:  # Saturday
        # Use Friday (1 day ago)
        return today - timedelta(days=1)
    else:
        # Use yesterday
        return today - timedelta(days=1)


def select_universe():
    """
    Stage 1: Universe Selection

    Filters instruments based on:
    1. 24h trading volume between 10M and 100M USD (midcap liquidity)
    2. Excludes all non-tradable USD-pegged quote codes
    3. Returns approximately 400 instruments for midcap liquidity
    """
    print_stage("Stage 1: Universe Selection")

    ref_date = _get_reference_date()
    print_info(f"Using reference date: {ref_date.strftime('%Y-%m-%d')} (weekday={ref_date.strftime('%A')})")

    fetcher = MarketDataFetcher()
    ticker_data = fetcher.get_24hr_ticker_data()

    initial_count = len(ticker_data)
    print_info(f"Tradeable symbols from broker: {initial_count} (non-tradable quotes/fiat already excluded)")

    # Volume filter - between MIN and MAX USD (configurable liquidity range)
    min_volume = float(config.UNIVERSE_MIN_VOLUME_USD)  # 10M
    max_volume = float(config.UNIVERSE_MAX_VOLUME_USD)  # 100M

    before_vol = len(ticker_data)
    ticker_data = ticker_data[
        (ticker_data['quoteVolume'] >= min_volume) &
        (ticker_data['quoteVolume'] <= max_volume)
    ]
    after_vol = len(ticker_data)
    print_info(f"After volume filter ({min_volume/1e6:.0f}M-{max_volume/1e6:.0f}M USD): {after_vol} (filtered {before_vol - after_vol})")

    if ticker_data.empty:
        print_warning("No symbols passed the volume filter. Consider adjusting UNIVERSE_MIN/MAX_VOLUME_USD.")
        return []

    # Sort by volume for consistent selection
    ticker_data = ticker_data.sort_values(by='quoteVolume', ascending=False)

    # Limit to UNIVERSE_SIZE if specified
    max_universe = int(config.UNIVERSE_SIZE)
    if len(ticker_data) > max_universe:
        ticker_data = ticker_data.head(max_universe)
        print_info(f"Limited to top {max_universe} by volume")

    symbol_list = ticker_data['symbol'].tolist()

    print_info(f"Final universe size: {len(symbol_list)} symbols")

    return symbol_list
