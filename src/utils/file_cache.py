# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
import os
import re
from datetime import datetime, timedelta, timezone
import pandas as pd
from typing import Optional

# Timestamp pattern HH.MM.DD.MM (hour.minute.day.month)
_TS_REGEX = re.compile(r"(\d{2}\.\d{2}\.\d{2}\.\d{2})")

def _parse_ts(ts_str: str) -> Optional[datetime]:
    # Interpret timestamp as UTC in current year
    try:
        now = datetime.now(timezone.utc)
        # Lacks year; assume current year
        dt = datetime.strptime(ts_str, "%H.%M.%d.%m")
        dt = dt.replace(year=now.year)
        # Handle year boundary if parsed month ahead of current (rare edge case)
        if dt > now and (dt - now) > timedelta(days=180):
            dt = dt.replace(year=now.year - 1)
        return dt
    except Exception:
        return None

def find_recent_file_by_prefix(directory: str, prefix: str, within_hours: int) -> Optional[str]:
    """
    Finds the most recent CSV file in `directory` whose name starts with `prefix` and
    contains a timestamp suffix _HH.MM.DD.MM.csv newer than `within_hours`.
    Returns the file path or None.
    """
    if not os.path.isdir(directory):
        return None
    newest_path = None
    newest_dt = None
    now = datetime.now(timezone.utc)
    for name in os.listdir(directory):
        if not name.startswith(prefix) or not name.endswith(".csv"):
            continue
        m = _TS_REGEX.search(name)
        if not m:
            continue
        dt = _parse_ts(m.group(1))
        if not dt:
            continue
        if now - dt <= timedelta(hours=within_hours):
            if newest_dt is None or dt > newest_dt:
                newest_dt = dt
                newest_path = os.path.join(directory, name)
    return newest_path

def load_csv_if_recent(directory: str, prefix: str, within_hours: int) -> Optional[pd.DataFrame]:
    """
    Loads and returns a CSV if a recent one is found by prefix and age; otherwise None.
    """
    path = find_recent_file_by_prefix(directory, prefix, within_hours)
    if path:
        try:
            return pd.read_csv(path)
        except Exception:
            return None
    return None

def timestamped_path(directory: str, base_name: str, session_ts: str) -> str:
    """
    Constructs a path like {directory}/{base_name}_{session_ts}.csv
    """
    os.makedirs(directory, exist_ok=True)
    return os.path.join(directory, f"{base_name}_{session_ts}.csv")