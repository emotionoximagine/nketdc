# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
import os
from datetime import datetime, timezone
import pandas as pd
from .async_csv_logger import AsyncCSVLogger
try:
    import config
except Exception:
    class _Cfg:
        LIVE_ENABLE_API_CSV = False
    config = _Cfg()  # type: ignore
from utils.session import get_session_timestamp
from utils.file_cache import timestamped_path
from data_paths import get_rest_log_dir, get_ws_log_dir

class APIDataLogger:
    """
    Logs all API data:
      - REST responses (tickers, candles) as full rows with meta
      - WebSocket candles (each closed candle event)
    Creates two files per session:
      - data/csv/logs/rest/rest_{ts}.csv
      - data/csv/logs/ws/ws_{ts}.csv
    """
    def __init__(self, base_dir: str = None):
        if base_dir is None:
            # Use centralized paths
            rest_dir = get_rest_log_dir()
            ws_dir = get_ws_log_dir()
        else:
            # Legacy support
            rest_dir = os.path.join(base_dir, "rest")
            ws_dir = os.path.join(base_dir, "ws")
        os.makedirs(rest_dir, exist_ok=True)
        os.makedirs(ws_dir, exist_ok=True)
        ts = get_session_timestamp()
        rest_path = timestamped_path(rest_dir, "rest", ts)
        ws_path = timestamped_path(ws_dir, "ws", ts)
        self.rest_logger = AsyncCSVLogger(rest_path, name="REST")
        self.ws_logger = AsyncCSVLogger(ws_path, name="WS")

    def log_rest_dataframe(self, endpoint: str, symbol: str, interval: str, params: dict, df: pd.DataFrame):
        if not bool(config.LIVE_ENABLE_API_CSV):
            return
        if df is None or df.empty:
            return
        meta = {
            "source": "REST",
            "endpoint": endpoint,
            "symbol": symbol,
            "interval": interval,
            "requested_at": datetime.now(timezone.utc).isoformat(),
        }
        for k, v in (params or {}).items():
            meta[f"param_{k}"] = v
        meta_df = pd.DataFrame([meta])
        meta_df = pd.concat([meta_df] * len(df), ignore_index=True)
        out = pd.concat([meta_df.reset_index(drop=True), df.reset_index(drop=True)], axis=1)
        self.rest_logger.append_df(out)

    def log_ws_candle(self, candle_event: dict):
        if not bool(config.LIVE_ENABLE_API_CSV):
            return
        if not candle_event:
            return
        row = {
            "source": "WS",
            "received_at": datetime.now(timezone.utc).isoformat(),
            "symbol": candle_event.get("s"),
            "interval": candle_event.get("i"),
            "open_time": candle_event.get("t"),
            "close_time": candle_event.get("T"),
            "open": candle_event.get("o"),
            "high": candle_event.get("h"),
            "low": candle_event.get("l"),
            "close": candle_event.get("c"),
            "volume": candle_event.get("v"),
            "is_closed": candle_event.get("x"),
            "quote_volume": candle_event.get("q"),
            "num_trades": candle_event.get("n"),
        }
        self.ws_logger.append_row(row)

    def stop(self):
        self.rest_logger.stop()
        self.ws_logger.stop()