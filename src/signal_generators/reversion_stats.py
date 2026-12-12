# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
import pandas as pd
import numpy as np
import config

def compute_reversion_probability(df: pd.DataFrame,
                                  lookahead_bars: int = None,
                                  target_pct: float = None) -> float:
    """
    Approximate probability of mean reversion (next lookahead window) based on recent touches.
    Uses LAST N touches (limit to 40 for efficiency).
    """
    if lookahead_bars is None:
        lookahead_bars = int(config.REVERSION_LOOKAHEAD_BARS)
    if target_pct is None:
        target_pct = float(config.REVERSION_TARGET_PCT)
    
    bb_period = int(config.BBANDS_PERIOD)
    bb_std = float(config.BBANDS_STD_DEV)
    bbu_col = f"BBU_{bb_period}_{bb_std}"
    bbm_col = f"BBM_{bb_period}_{bb_std}"
    bbl_col = f"BBL_{bb_period}_{bb_std}"

    needed = [bbu_col, bbm_col, bbl_col, "close", "touch_lower_bb", "touch_upper_bb"]
    if any(col not in df.columns for col in needed):
        return 0.0

    n = len(df)
    if n < 50:
        return 0.0

    touch_mask = (df["touch_lower_bb"] == 1) | (df["touch_upper_bb"] == 1)
    idxs = np.where(touch_mask.values)[0][-int(config.REVERSION_MAX_TOUCH_LOOKBACK):]  # last up to 40 touches
    if len(idxs) == 0:
        return 0.0

    closes = df["close"].values
    mids = df[bbm_col].values
    successes = 0

    for i in idxs:
        if i >= n - 1:
            continue
        entry = closes[i]
        mid = mids[i]
        look_to = min(n - 1, i + lookahead_bars)
        if df["touch_lower_bb"].iloc[i] == 1:
            dist = max(0.0, mid - entry)
            target = entry + target_pct * dist
            window_max = np.nanmax(closes[i+1:look_to+1]) if (i+1) <= look_to else entry
            if window_max >= target:
                successes += 1
        else:
            dist = max(0.0, entry - mid)
            target = entry - target_pct * dist
            window_min = np.nanmin(closes[i+1:look_to+1]) if (i+1) <= look_to else entry
            if window_min <= target:
                successes += 1

    return successes / len(idxs) if len(idxs) > 0 else 0.0