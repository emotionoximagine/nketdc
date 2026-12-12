# free signals: https://194-242-56-10.sslip.io/m/gh
import os
import queue
import threading
import pandas as pd
from typing import Optional
from datetime import datetime

class AsyncCSVLogger:
    """
    Threaded, non-blocking CSV writer. Appends DataFrames/rows to a session-stamped file.
    - Creates file once with header on first write.
    - Uses a background worker thread and a thread-safe queue.
    - Never blocks algorithmic paths.
    """
    def __init__(self, filepath: str, flush_interval_sec: float = 1.0, name: Optional[str] = None):
        self.filepath = filepath
        os.makedirs(os.path.dirname(self.filepath), exist_ok=True)
        self._q: "queue.Queue[pd.DataFrame]" = queue.Queue()
        self._stop = threading.Event()
        self._flush_interval = flush_interval_sec
        self._header_written = os.path.exists(self.filepath) and os.path.getsize(self.filepath) > 0
        self._name = name or os.path.basename(self.filepath)
        self._worker = threading.Thread(target=self._run, name=f"AsyncCSVLogger-{self._name}", daemon=True)
        self._worker.start()

    def append_df(self, df: pd.DataFrame):
        if df is None or df.empty:
            return
        # Ensure consistent column order by storing columns on first write
        if not self._header_written:
            self._columns = list(df.columns)
        else:
            # Reindex to existing columns, add missing, drop extra
            missing = [c for c in getattr(self, "_columns", list(df.columns)) if c not in df.columns]
            for m in missing:
                df[m] = None
            df = df[getattr(self, "_columns", list(df.columns))]
        self._q.put(df)

    def append_row(self, row_dict: dict):
        self.append_df(pd.DataFrame([row_dict]))

    def _run(self):
        pending: Optional[pd.DataFrame] = None
        while not self._stop.is_set():
            try:
                df = self._q.get(timeout=self._flush_interval)
                if pending is None:
                    pending = df
                else:
                    # Align columns
                    all_cols = list({*pending.columns, *df.columns})
                    pending = pending.reindex(columns=all_cols)
                    df = df.reindex(columns=all_cols)
                    pending = pd.concat([pending, df], ignore_index=True)
            except queue.Empty:
                pass

            if pending is not None and (self._q.empty() or self._stop.is_set()):
                # Write and clear
                mode = "a"
                header = False
                if not self._header_written:
                    header = True
                    self._header_written = True
                pending.to_csv(self.filepath, mode=mode, header=header, index=False)
                pending = None

        # Final drain
        while not self._q.empty():
            df = self._q.get()
            mode = "a"
            header = False
            if not self._header_written:
                header = True
                self._header_written = True
            df.to_csv(self.filepath, mode=mode, header=header, index=False)

    def stop(self):
        self._stop.set()
        self._worker.join(timeout=5)