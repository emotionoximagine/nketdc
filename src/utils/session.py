# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
from datetime import datetime, timezone
from threading import Lock

# Session timestamp is fixed at first import and reused globally for all loggers
# Format required: HH.MM.DD.MM (hour.minute.day.month)
# Example: 18.05.05.11  -> 18:05 on 05 Nov
_SESSION_TS = None
_LOCK = Lock()

def get_session_timestamp() -> str:
    global _SESSION_TS
    if _SESSION_TS is None:
        with _LOCK:
            if _SESSION_TS is None:
                _SESSION_TS = datetime.now(timezone.utc).strftime("%H.%M.%d.%m")
    return _SESSION_TS