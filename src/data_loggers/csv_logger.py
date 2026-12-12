# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
# src/data_loggers/csv_logger.py
import pandas as pd
import os
from threading import Lock, Thread
import time

class CSVLogger:
    """
    Handles writing DataFrames to CSV files in a thread-safe manner.
    This can be run in a background thread to avoid blocking main processes.
    """
    def __init__(self, filepath: str):
        self.filepath = filepath
        self.lock = Lock()
        self._ensure_directory_exists()

    def _ensure_directory_exists(self):
        """Creates the directory for the log file if it doesn't exist."""
        dir_name = os.path.dirname(self.filepath)
        if dir_name and not os.path.exists(dir_name):
            os.makedirs(dir_name)
            print(f"Created data directory: {dir_name}")

    def write_header(self, df: pd.DataFrame):
        """Writes the header to the CSV file if it doesn't exist."""
        with self.lock:
            if not os.path.exists(self.filepath):
                df.head(0).to_csv(self.filepath, index=False)

    def append_df(self, df: pd.DataFrame):
        """Appends a DataFrame to the CSV file."""
        with self.lock:
            if not os.path.exists(self.filepath):
                self.write_header(df)
            df.to_csv(self.filepath, mode='a', header=False, index=False)

    def overwrite_df(self, df: pd.DataFrame):
        """Overwrites the entire CSV file with a new DataFrame."""
        with self.lock:
            df.to_csv(self.filepath, index=False)

def background_saver(logger: CSVLogger, df_queue, shutdown_flag):
    """A target function for a background thread that saves data."""
    while not shutdown_flag.is_set():
        if not df_queue.empty():
            df = df_queue.get()
            logger.append_df(df)
        time.sleep(1) # Sleep to avoid busy-waiting