import os
from typing import Dict, Any, List
from datetime import datetime, timezone
import pandas as pd

from data_loggers.async_csv_logger import AsyncCSVLogger
from utils.session import get_session_timestamp
from utils.file_cache import timestamped_path
from data_paths import get_trades_dir
try:
    import config
except Exception:
    class _Cfg:
        LIVE_ENABLE_TRADE_CSV = False
    config = _Cfg()  # type: ignore

class TraderCSVLogger:
    """
    Background CSV logger for trades (live or paper).
    Writes to: data/csv/trades/trades_{session_ts}.csv
    Auto-expands columns for all fields seen, including action, status, responses, margin info.
    """
    def __init__(self, base_dir: str = None):
        if base_dir is None:
            # Use centralized path
            base_dir = get_trades_dir()
        os.makedirs(base_dir, exist_ok=True)
        ts = get_session_timestamp()
        self.filepath = timestamped_path(base_dir, "trades", ts)
        self._logger = AsyncCSVLogger(self.filepath, name="Trader")
        self.columns_seen: set = set()

    def log_trade(self, row: Dict[str, Any]):
        if not bool(config.LIVE_ENABLE_TRADE_CSV):
            return
        # Ensure minimum required fields
        if "timestamp" not in row:
            row["timestamp"] = datetime.now(timezone.utc).isoformat()
        # Add action field if not present (default to LONG or SHORT based on direction or status)
        if "action" not in row:
            if row.get("direction", "").upper() == "SHORT" or row.get("action") == "SHORT":
                row["action"] = "SHORT"
            else:
                row["action"] = "LONG"
        # Record every field name for auto-expanding column set (safe append)
        self.columns_seen.update(row.keys())
        df = pd.DataFrame([row])
        # For better consistency, enforce the columns order: action, status, mode, symbol, Signal ID, etc.
        ordered_cols = [
            "timestamp", "action", "status", "mode", "symbol", "Signal ID",
            "score", "grade", "direction", "quantity", "entry_price", "tp_limit", "sl_trigger", "sl_limit",
            "sell_order_response", "tp_sl_order_response", "order_id", "client_order_id",
            "error", "error_message"
        ]
        # Add any new columns after the known set, keep all columns
        new_cols = [c for c in row.keys() if c not in ordered_cols]
        columns = ordered_cols + new_cols
        # Reindex dataframe, fill NA with blank
        df = df.reindex(columns=columns, fill_value="")
        self._logger.append_df(df)

    def stop(self):
        self._logger.stop()