# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
import os
import sys
import asyncio
import traceback

from evaluators.universe_selector import select_universe
from trader.trader import Trader
from trader.short_trader import ShortTrader
from data_loggers.signal_trade_logger import SignalTradeLogger
from broker.router import create_async_client, close_async_client, fetch_quote_balance_async
from signal_generators.data_streams import DataStreams
from signal_generators.signal_engine import SignalEngine
from signal_generators.evals_reporter import EvalsReporter
import config
from utils.rich_output import print_stage, print_info, print_success, print_error

async def trade_event_monitor(queue: "asyncio.Queue[dict]"):
    total_trades = 0
    long_count = 0
    short_count = 0
    while True:
        evt = await queue.get()
        if not isinstance(evt, dict):
            continue
        if evt.get("event") == "trade":
            total_trades += 1
            direction = (evt.get("direction") or "").upper()
            side = (evt.get("side") or "").upper()
            if direction == "SHORT" or (side == "SELL" and direction != "LONG"):
                short_count += 1
            else:
                long_count += 1
            print_info(
                f"Trade #{total_trades}: {evt.get('symbol')} {evt.get('side')} "
                f"qty={evt.get('quantity')} mode={evt.get('mode')} status={evt.get('status')}"
            )

async def balance_monitor(client, interval_seconds: int):
    from collections import deque
    history = deque(maxlen=3)
    while True:
        bal = await fetch_quote_balance_async(client)
        history.append(round(float(bal.get("total", 0.0) or 0.0), 8))
        vals = list(history)
        prev2 = f"{vals[-3]:.8f}" if len(vals) >= 3 else "-"
        prev1 = f"{vals[-2]:.8f}" if len(vals) >= 2 else "-"
        curr = f"{vals[-1]:.8f}" if len(vals) >= 1 else "-"
        print_info(f"USD balances (prev2 -> prev1 -> current): {prev2} -> {prev1} -> {curr}")
        await asyncio.sleep(interval_seconds)

async def progress_bar_and_batch_scanner(engine: SignalEngine, tot_seconds: int = 300, tick: int = 2):
    """
    Combined progress bar + batch scan trigger.
    - Shows a progress bar updating every 'tick' seconds.
    - When the cycle completes (tot_seconds), runs a batch scan.
    """
    while True:
        start = asyncio.get_event_loop().time()
        while True:
            elapsed = int(asyncio.get_event_loop().time() - start)
            left = tot_seconds - elapsed
            if left < 0:
                break
            bars = int((elapsed / tot_seconds) * 40)
            percent = int((elapsed / tot_seconds) * 100)
            mins, secs = divmod(left, 60)
            barline = f"\r[{('━' * bars).ljust(40)}] {percent:3d}% {mins:02}:{secs:02} until next batch scan"
            print(barline, end='', flush=True)
            await asyncio.sleep(tick)
        # Clear line then run batch scan
        print("\r" + " " * 80, end='\r')
        await engine.batch_scan()


def get_universe_with_cache():
    """
    Get universe with weekly caching support.
    
    Checks for cached universe first, falls back to fresh selection if:
    - No cache exists for current week
    - Cache is invalid or empty
    - Caching is disabled
    """
    from utils.weekly_cache import get_weekly_universe_cache
    
    cache = get_weekly_universe_cache()
    cache_info = cache.get_cache_info()
    
    if cache_info:
        print_info(f"Found universe cache from {cache_info['created_at']} with {cache_info['symbol_count']} symbols")
        cached_universe = cache.get_cached_universe()
        if cached_universe:
            print_success(f"Using cached universe ({len(cached_universe)} symbols)")
            return cached_universe
    
    # Fresh selection
    print_info("No valid cache found, performing fresh universe selection...")
    universe = select_universe()
    
    if universe:
        # Save to cache for the week
        cache.save_universe(universe, metadata={
            "selection_method": "fresh",
            "config": {
                "min_volume": config.UNIVERSE_MIN_VOLUME_USD,
                "max_volume": config.UNIVERSE_MAX_VOLUME_USD,
            }
        })
        print_success(f"Cached universe for the week ({len(universe)} symbols)")
    
    return universe


async def main():
    print_stage("Initializing System")

    # Use cached universe if available
    universe = get_universe_with_cache()
    if not universe:
        print_error("Universe selection failed.")
        return

    trade_event_queue: "asyncio.Queue[dict]" = asyncio.Queue()
    long_trader = Trader(
        trade_event_queue=trade_event_queue,
    )
    short_trader = ShortTrader(
        trade_event_queue=trade_event_queue
    )
    await long_trader.start()
    await short_trader.start()

    monitor_task = asyncio.create_task(trade_event_monitor(trade_event_queue))
    client = await create_async_client()
    balance_task = asyncio.create_task(balance_monitor(client, int(config.SIGNAL_SCAN_INTERVAL_SECONDS)))

    signal_logger = SignalTradeLogger()  # Uses centralized paths
    event_queue: asyncio.Queue = asyncio.Queue()
    data_streams = DataStreams(client, universe, event_queue)
    await data_streams.start()

    # EvalsReporter: prints evaluation snapshots TIME_TO_EVALS minutes after each batch
    evals_reporter = EvalsReporter(delay_minutes=float(config.TIME_TO_EVALS))

    # Rebuild interval derived from config (uses SHORTLIST_REBUILD_SECONDS)
    rebuild_interval = int(config.SHORTLIST_REBUILD_SECONDS)
    
    signal_engine = SignalEngine(
        event_queue=event_queue,
        long_trader=long_trader,
        short_trader=short_trader,
        signal_logger=signal_logger,
        rebuild_interval_seconds=rebuild_interval,
        evals_reporter=evals_reporter,
        data_streams=data_streams,  # Pass reference for tracking monitoring control
    )
    await signal_engine.start(universe)

    # Progress bar + periodic batch scans (aligned to primary candle interval)
    progress_task = asyncio.create_task(
        progress_bar_and_batch_scanner(
            signal_engine,
            int(config.SIGNAL_SCAN_INTERVAL_SECONDS),
            tick=2
        )
    )

    print_success("System started. Listening for live signals... (Ctrl+C ignored)")

    while True:
        await asyncio.sleep(5)

if __name__ == "__main__":
    dirs = ["data_fetchers", "data_loggers", "evaluators", "signal_generators", "utils", "trader", "broker"]
    for d in dirs:
        p = f"{d}/__init__.py"
        if not os.path.exists(p):
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w") as f:
                f.write("")
    if not os.path.exists("__init__.py"):
        with open("__init__.py", "w") as f:
            f.write("")
    asyncio.run(main())