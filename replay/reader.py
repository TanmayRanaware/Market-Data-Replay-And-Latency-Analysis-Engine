"""
CSV and binary tick data readers.

Supports ISO 8601 and numeric timestamps; normalizes to epoch seconds.
"""

import csv
import random
from pathlib import Path
from typing import Iterator, Optional
from datetime import datetime

from replay.models import Tick


def parse_timestamp(value: str) -> float:
    """
    Parse timestamp from CSV - supports ISO 8601 and Unix epoch numeric.
    Returns epoch seconds as float.
    """
    value = value.strip()
    # Try numeric first
    try:
        ts = float(value)
        if ts > 1e12:  # Likely milliseconds
            return ts / 1000.0
        return ts
    except ValueError:
        pass

    # Try datetime.fromisoformat (handles most ISO 8601)
    try:
        value_iso = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(value_iso)
        return dt.timestamp()
    except (ValueError, TypeError):
        pass

    # Fallback formats
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    ):
        try:
            dt = datetime.strptime(value[:26], fmt)
            return dt.timestamp()
        except (ValueError, TypeError):
            continue

    raise ValueError(f"Cannot parse timestamp: {value!r}")


def read_csv_ticks(
    path: str | Path,
    ts_column: str = "ts_iso",
    symbol_column: str = "symbol",
    price_column: str = "price",
    size_column: str = "size",
) -> Iterator[Tick]:
    """
    Read ticks from CSV file. Yields Tick objects in order.

    Expected columns: ts_iso (or ts), symbol, price, size
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(str(path))

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        # Auto-detect ts column
        if reader.fieldnames:
            cols = [c.lower() for c in reader.fieldnames]
            if "ts_iso" in cols or "ts" in cols:
                ts_col = "ts_iso" if "ts_iso" in cols else "ts"
            else:
                ts_col = reader.fieldnames[0]

        for i, row in enumerate(reader):
            ts = parse_timestamp(row.get(ts_col, row.get("ts_iso", row.get("ts", "0"))))
            symbol = str(row.get(symbol_column, row.get("symbol", "UNKNOWN")))
            price = float(row.get(price_column, row.get("price", 0)))
            size = int(float(row.get(size_column, row.get("size", 0))))

            yield Tick(ts=ts, symbol=symbol, price=price, size=size, raw_index=i)


def generate_sample_ticks(
    num_ticks: int = 1000,
    symbols: tuple[str, ...] = ("AAPL", "GOOG", "MSFT"),
    base_price: float = 100.0,
    start_ts: Optional[float] = None,
    tick_interval_ms: float = 10.0,
    output_path: Optional[str | Path] = None,
) -> Iterator[Tick]:
    """
    Generate synthetic tick data for testing.

    Returns iterator of Tick; optionally writes to CSV if output_path given.
    """
    import time

    if start_ts is None:
        start_ts = time.time() - (num_ticks * tick_interval_ms / 1000.0)

    rows: list[Tick] = []
    for i in range(num_ticks):
        ts = start_ts + (i * tick_interval_ms / 1000.0)
        symbol = random.choice(symbols)
        price = base_price + random.gauss(0, 0.5)
        size = random.randint(1, 500)

        tick = Tick(ts=ts, symbol=symbol, price=round(price, 2), size=size, raw_index=i)
        if output_path:
            rows.append(tick)

        yield tick

    if output_path and rows:
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ts_iso", "symbol", "price", "size"])
            for tick in rows:
                dt = datetime.utcfromtimestamp(tick.ts).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                w.writerow([dt, tick.symbol, tick.price, tick.size])
