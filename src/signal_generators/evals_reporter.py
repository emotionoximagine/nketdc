import asyncio
from datetime import datetime, timezone
from typing import List, Dict, Optional
from rich.table import Table
from rich import box

from utils.rich_output import console, print_info, print_warning

class EvalsReporter:
    """
    Receives per-batch evaluation snapshots from SignalEngine and
    prints them after a configured delay (TIME_TO_EVALS minutes).
    If a new batch arrives before the delay expires, the old scheduled
    print is cancelled and replaced.
    """

    def __init__(self, delay_minutes: float = 1.0, max_rows: Optional[int] = None):
        self.delay_seconds = delay_minutes * 60.0
        self._pending_task: Optional[asyncio.Task] = None
        self._last_evals: List[Dict] = []
        self._last_batch_ts: Optional[str] = None
        self._max_rows = max_rows  # optional display cap

    def on_new_batch(self, eval_rows: List[Dict], batch_timestamp: str):
        """
        Called by SignalEngine immediately after finishing batch_scan.
        Cancels any pending eval print and schedules a new one.
        """
        # Keep raw
        self._last_evals = eval_rows
        self._last_batch_ts = batch_timestamp

        # Cancel existing schedule
        if self._pending_task and not self._pending_task.done():
            self._pending_task.cancel()

        # Schedule new print
        self._pending_task = asyncio.create_task(self._delayed_print())

    async def _delayed_print(self):
        try:
            print_info("[EvalsReporter] Preparing evals snapshot...")
            await asyncio.sleep(self.delay_seconds)
            if not self._last_evals:
                print_warning("[EvalsReporter] No evals to display.")
                return
            self._print_table(self._last_evals, self._last_batch_ts)
        except asyncio.CancelledError:
            # A new batch arrived; ignore quietly.
            pass
        except Exception as e:
            print_warning(f"[EvalsReporter] Failed to print evals: {e}")

    def _print_table(self, rows: List[Dict], batch_ts: Optional[str]):
        """
        Render the evals table with reduced styling for many columns.
        Each row is a symbol evaluation snapshot (even if no signal fired).
        """
        title_ts = batch_ts or datetime.now(timezone.utc).isoformat()
        table = Table(
            title=f"Evals Snapshot (Batch @ {title_ts})",
            box=box.MINIMAL,
            header_style="bold white",
            show_lines=False
        )

        # Column order (you can adjust as needed)
        columns = [
            "symbol",
            "direction_candidate",
            "bb_progress",
            "z_score",
            "rsi",
            "probability_of_reversion",
            "regime_state",
            "distance_mid_frac",
            "distance_outside_frac",
            "band_width_pct",
            "composite_score",
            "signal_fired",
            "confidence_final",
            "entry_price",
            "take_profit",
            "stop_loss",
            "risk_reward_estimate",
        ]

        # Add columns with lightweight styles
        for col in columns:
            style = "cyan" if col == "symbol" else "dim"
            table.add_column(col, style=style, overflow="fold", justify="right" if col not in ("symbol", "regime_state", "direction_candidate") else "left")

        display_rows = rows
        if self._max_rows is not None:
            display_rows = display_rows[: self._max_rows]

        for r in display_rows:
            table.add_row(*[
                self._fmt(r.get(c))
                for c in columns
            ])

        console.print(table)

    @staticmethod
    def _fmt(val):
        if val is None:
            return ""
        if isinstance(val, float):
            # Tight numeric formatting
            # Heuristic: large percentages vs small decimals
            return f"{val:.4f}"
        return str(val)