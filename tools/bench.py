#!/usr/bin/env python3
"""
Benchmark runner for Market Data Replay Engine.

Runs replay programmatically, measures p50/p90/p99, throughput, and dropped ticks.
Outputs CSV or human-readable table.
"""

import argparse
import asyncio
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# Add project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def run_benchmark(
    input_path: str,
    num_runs: int = 3,
    speed: float = 10.0,
    backpressure: str = "block",
    consumer: str = "strategy",
    max_queue: int = 1000,
    ticks_limit: int | None = None,
) -> dict:
    """Run replay N times and aggregate results."""
    cmd = [
        sys.executable, "-m", "cli.run_replay",
        "--input", input_path,
        "--speed", str(speed),
        "--backpressure", backpressure,
        "--consumer", consumer,
        "--max-queue", str(max_queue),
    ]
    if ticks_limit:
        cmd.extend(["--ticks", str(ticks_limit)])

    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
        metrics_csv = f.name
    cmd.extend(["--metrics-csv", metrics_csv])

    run_times = []
    for i in range(num_runs):
        start = time.perf_counter()
        result = subprocess.run(cmd, capture_output=True, text=True, cwd=Path(__file__).parent.parent)
        elapsed = time.perf_counter() - start
        run_times.append(elapsed)
        if result.returncode != 0:
            print(result.stderr, file=sys.stderr)
            raise RuntimeError(f"Replay failed: {result.returncode}")

    # Parse output for throughput and metrics
    last_output = result.stdout
    return {
        "runs": num_runs,
        "total_time_sec": sum(run_times),
        "avg_time_sec": sum(run_times) / num_runs,
        "metrics_csv": metrics_csv,
        "output": last_output,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Market Data Replay Engine")
    parser.add_argument("--input", "-i", default="sample_data/sample_ticks.csv")
    parser.add_argument("--runs", "-r", type=int, default=3)
    parser.add_argument("--speed", "-s", type=float, default=10.0)
    parser.add_argument("--backpressure", "-b", default="block")
    parser.add_argument("--consumer", "-m", default="strategy")
    parser.add_argument("--max-queue", type=int, default=1000)
    parser.add_argument("--ticks", "-n", type=int, default=None)
    parser.add_argument("--output-csv", "-o", default=None, help="Write benchmark summary to CSV")

    args = parser.parse_args()

    input_path = Path(args.input)
    if not input_path.exists():
        print(f"Error: {input_path} not found. Run: python -m tools.convert_csv")
        sys.exit(1)

    print("Running benchmark...")
    results = run_benchmark(
        str(input_path),
        num_runs=args.runs,
        speed=args.speed,
        backpressure=args.backpressure,
        consumer=args.consumer,
        max_queue=args.max_queue,
        ticks_limit=args.ticks,
    )

    print("\n" + "=" * 50)
    print("BENCHMARK RESULTS")
    print("=" * 50)
    print(results["output"])
    print(f"Runs: {results['runs']}, Avg time: {results['avg_time_sec']:.2f}s")

    if args.output_csv:
        with open(args.output_csv, "w") as f:
            f.write("runs,avg_time_sec,total_time_sec\n")
            f.write(f"{results['runs']},{results['avg_time_sec']},{results['total_time_sec']}\n")
        print(f"Summary written to {args.output_csv}")


if __name__ == "__main__":
    main()
