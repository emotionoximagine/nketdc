# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
from typing import Iterable, Mapping, Any, List, Dict, Optional
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box

# Optional: config may not exist at import time in some tooling contexts
try:
    import config
except ImportError:
    config = None  # type: ignore

console = Console()


# ========================= Basic Output Helpers ========================= #

def print_stage(text: str):
    console.print(Panel(f"[bold white]{text}[/bold white]", border_style="cyan", expand=False))


def print_info(text: str):
    console.print(f"[bold cyan]{text}[/bold cyan]")


def print_success(text: str):
    console.print(f":white_check_mark: [bold green]{text}[/bold green]")


def print_warning(text: str):
    console.print(Panel(f"[bold yellow]{text}[/bold yellow]", border_style="yellow", expand=False))


def print_error(text: str):
    console.print(Panel(f"[bold red]{text}[/bold red]", border_style="red", expand=False))


def print_batch_start(streams: Iterable[str], batch_label: str = "candle batch"):
    streams = list(streams)
    n = len(streams)
    preview = ", ".join(streams[:4]) + (" ..." if n > 4 else "")
    console.print(f"[cyan]Starting {batch_label} ({n} streams):[/cyan] {preview}")


def print_scan_header(iso_timestamp: str):
    console.print(Panel(f"[bold magenta]Scanning for signals at {iso_timestamp}[/bold magenta]",
                        border_style="magenta", expand=False))


# ========================= Signal Table Rendering ========================= #

# New spec-compliant signal columns
SIGNAL_HEADERS = [
    "Symbol", "Dir", "Conf", "Entry", "TP", "SL", 
    "R:R", "BB%", "Regime", "Pattern", "Size", "Time"
]


def _safe_float(val: Any) -> float:
    try:
        if val is None:
            return 0.0
        if isinstance(val, (int, float)):
            return float(val)
        return float(str(val))
    except Exception:
        return 0.0


def _extract_signal_row(raw: Mapping[str, Any]) -> Dict[str, Any]:
    """
    Extract signal fields from the new spec-compliant signal dict.
    
    Expects signal dict from SignalEngine with fields:
      - signal_id, symbol, direction, confidence
      - entry_price, take_profit, stop_loss
      - risk_reward_estimate, bb_progress
      - regime_2h, regime_8h, candlestick_flag
      - position_size_usd, timestamp
    """
    signal_id = raw.get("signal_id") or raw.get("Signal ID") or ""
    symbol = raw.get("symbol") or ""
    direction = (raw.get("direction") or "").upper()
    
    # Confidence
    confidence = raw.get("confidence") or raw.get("score") or 0.0
    confidence_f = _safe_float(confidence)
    
    # Trade params
    entry = raw.get("entry_price") or raw.get("entry_ref") or 0.0
    tp = raw.get("take_profit") or raw.get("tp_limit") or 0.0
    sl = raw.get("stop_loss") or raw.get("sl_trigger") or 0.0
    rr = raw.get("risk_reward_estimate") or 0.0
    
    # BB progress (0-1+)
    bb_progress = raw.get("bb_progress") or 0.0
    
    # Regime (combine 2h/8h)
    regime_2h = raw.get("regime_2h") or "?"
    regime_8h = raw.get("regime_8h") or "?"
    # Abbreviate: ranging=R, uptrend=U, downtrend=D
    r2 = regime_2h[0].upper() if regime_2h else "?"
    r8 = regime_8h[0].upper() if regime_8h else "?"
    regime_display = f"{r2}/{r8}"
    
    # Candlestick pattern
    pattern = raw.get("candlestick_flag") or ""
    if not pattern:
        # Check individual flags
        patterns = []
        if raw.get("reversal_pattern"):
            patterns.append("rev")
        if raw.get("momentum_flip"):
            patterns.append("mom")
        if raw.get("volume_exhaustion"):
            patterns.append("vol")
        pattern = ",".join(patterns)
    
    # Position size
    size = raw.get("position_size_usd") or raw.get("amount_usd") or 0.0
    
    # Timestamp
    ts = raw.get("timestamp") or ""
    
    return {
        "signal_id": str(signal_id),
        "symbol": str(symbol),
        "direction": direction,
        "confidence": confidence_f,
        "entry": _safe_float(entry),
        "tp": _safe_float(tp),
        "sl": _safe_float(sl),
        "rr": _safe_float(rr),
        "bb_progress": _safe_float(bb_progress),
        "regime": regime_display,
        "pattern": pattern,
        "size": _safe_float(size),
        "timestamp": str(ts),
    }


def _is_valid_row(row: Dict[str, Any]) -> bool:
    """Basic sanity checks to suppress empty/invalid rows."""
    if not row.get("symbol"):
        return False
    if not row.get("signal_id"):
        return False
    if row.get("entry", 0) <= 0:
        return False
    if row.get("size", 0) <= 0:
        return False
    if row.get("direction") not in ("LONG", "SHORT"):
        return False
    if row.get("confidence", 0) <= 0:
        return False
    return True


def print_signals_table(signals: List[Mapping[str, Any]],
                        title: str = "Live Signals",
                        require_valid: bool = True,
                        show_rejected_summary: bool = True):
    """
    Render signals in a spec-compliant table.

    Columns shown:
      - Symbol, Direction, Confidence
      - Entry, TP, SL, Risk:Reward
      - BB Progress (%), Regime (2h/8h), Pattern
      - Size (USD), Time

    Parameters:
      signals: list of signal dicts from SignalEngine
      title: table title
      require_valid: if True, rows failing validation are dropped
      show_rejected_summary: if True, print count of rejected rows
    """
    if not signals:
        print_warning("No Tradable Signal.")
        return

    adapted_rows = []
    rejected = 0
    for raw in signals:
        try:
            row = _extract_signal_row(raw)
            if require_valid and not _is_valid_row(row):
                rejected += 1
                continue
            adapted_rows.append(row)
        except Exception as e:
            rejected += 1
            print_error(f"Signal adaptation error: {e}")

    if not adapted_rows:
        print_warning(f"No Tradable Signal. (Rejected: {rejected})")
        return

    if show_rejected_summary and rejected > 0:
        print_info(f"[SignalEngine] {rejected} raw rows rejected (incomplete/invalid).")

    table = Table(title=title, box=box.MINIMAL, header_style="bold white", show_lines=False)

    # Define columns per spec
    table.add_column("Symbol", style="cyan")
    table.add_column("Dir", justify="center")
    table.add_column("Conf", style="bold magenta", justify="right")
    table.add_column("Entry", justify="right")
    table.add_column("TP", style="green", justify="right")
    table.add_column("SL", style="red", justify="right")
    table.add_column("R:R", style="yellow", justify="right")
    table.add_column("BB%", justify="right")
    table.add_column("Regime", justify="center")
    table.add_column("Pattern", style="dim")
    table.add_column("Size$", justify="right")
    table.add_column("Time", style="dim", justify="center")

    for s in adapted_rows:
        direction = s.get("direction", "")
        direction_color = "green" if direction == "LONG" else ("red" if direction == "SHORT" else "white")
        dir_abbrev = "L" if direction == "LONG" else ("S" if direction == "SHORT" else "?")

        # Timestamp formatting (HH:MM:SS)
        ts_full = s.get("timestamp", "")
        ts_short = ts_full[11:19] if isinstance(ts_full, str) and len(ts_full) >= 19 else ts_full

        # BB progress as percentage
        bb_pct = s.get("bb_progress", 0) * 100

        table.add_row(
            s.get("symbol", ""),
            f"[{direction_color}]{dir_abbrev}[/{direction_color}]",
            f"{s.get('confidence', 0):.2f}",
            f"{s.get('entry', 0):.6f}",
            f"{s.get('tp', 0):.6f}",
            f"{s.get('sl', 0):.6f}",
            f"{s.get('rr', 0):.1f}",
            f"{bb_pct:.0f}%",
            s.get("regime", "?/?"),
            s.get("pattern", "")[:12],  # Truncate long patterns
            f"{s.get('size', 0):.0f}",
            ts_short,
        )

    console.print(table)


# ========================= Shortlist / Evaluation ========================= #

def print_shortlist_table(shortlist_df, title="Top Mean Reversion Candidates"):
    table = Table(title=title, box=box.SIMPLE_HEAVY)
    for col in shortlist_df.columns:
        style = "cyan" if col.lower() in ("symbol",) else ""
        table.add_column(col, style=style)
    for _, row in shortlist_df.iterrows():
        table.add_row(*[str(x) for x in row.values])
    console.print(table)


# ========================= Optional Debug Helpers ========================= #

def print_signal_debug(raw_signal: Mapping[str, Any], prefix: str = "[DEBUG]"):
    """
    Print a raw signal dict (for troubleshooting missing fields).
    """
    console.print(Panel(f"{prefix} Raw Signal:\n{raw_signal}", border_style="blue", expand=False))