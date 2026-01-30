#!/usr/bin/env python3
"""
Generate sample tick datasets for the Market Data Replay Engine.

Usage:
    python -m tools.convert_csv [--output path] [--ticks N] [--symbols A,B,C]
"""

import argparse
import random
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from replay.reader import generate_sample_ticks


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate sample tick CSV dataset")
    parser.add_argument("--output", "-o", default="sample_data/sample_ticks.csv", help="Output CSV path")
    parser.add_argument("--ticks", "-n", type=int, default=1000, help="Number of ticks to generate")
    parser.add_argument("--symbols", default="AAPL,GOOG,MSFT", help="Comma-separated symbols")
    parser.add_argument("--interval-ms", type=float, default=10.0, help="Tick interval in milliseconds")
    parser.add_argument("--base-price", type=float, default=100.0, help="Base price for ticks")

    args = parser.parse_args()
    symbols = tuple(s.strip() for s in args.symbols.split(","))
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    count = 0
    for _ in generate_sample_ticks(
        num_ticks=args.ticks,
        symbols=symbols,
        base_price=args.base_price,
        tick_interval_ms=args.interval_ms,
        output_path=str(output),
    ):
        count += 1

    print(f"Generated {count} ticks -> {output}")


if __name__ == "__main__":
    main()
