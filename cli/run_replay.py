#!/usr/bin/env python3
"""
CLI entrypoint for Market Data Replay Engine.

Usage:
    python -m cli.run_replay --input sample_data/sample_ticks.csv --speed 10
    python -m cli.run_replay -f sample_data/sample_ticks.csv -s 1 --backpressure adaptive
"""

import argparse
import asyncio
import signal
import sys
import time
from pathlib import Path

# Add project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from replay.reader import read_csv_ticks, generate_sample_ticks
from replay.emitter import schedule_with_backpressure
from replay.metrics import LatencyMetrics
from replay.models import ReplayConfig, BackpressureMode, ConsumerMode

from consumers.strategy_stub import StrategyConsumer
from consumers.heavy_consumer import HeavyConsumer


def load_config(path: str | None) -> dict:
    """Load YAML config if available."""
    if not path:
        return {}
    try:
        import yaml
        with open(path) as f:
            return yaml.safe_load(f) or {}
    except Exception:
        return {}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Market Data Replay & Latency Analysis Engine"
    )
    parser.add_argument(
        "--input", "-f",
        default="sample_data/sample_ticks.csv",
        help="Input CSV or path to tick data",
    )
    parser.add_argument(
        "--config", "-c",
        default=None,
        help="Config file (YAML)",
    )
    parser.add_argument(
        "--speed", "-s",
        type=float,
        default=1.0,
        help="Replay speed (1=real-time, 10=10x faster)",
    )
    parser.add_argument(
        "--fixed-rate",
        type=float,
        default=None,
        help="Fixed ticks per second (overrides speed)",
    )
    parser.add_argument(
        "--backpressure", "-b",
        choices=["block", "drop-on-overflow", "adaptive-throttle"],
        default="block",
        help="Backpressure mode",
    )
    parser.add_argument(
        "--consumer", "-m",
        choices=["strategy", "heavy"],
        default="strategy",
        help="Consumer mode",
    )
    parser.add_argument(
        "--max-queue",
        type=int,
        default=10000,
        help="Max queue size",
    )
    parser.add_argument(
        "--ticks", "-n",
        type=int,
        default=None,
        help="Limit number of ticks (for generated data)",
    )
    parser.add_argument(
        "--generate",
        action="store_true",
        help="Generate sample data instead of reading file",
    )
    parser.add_argument(
        "--metrics-csv",
        default=None,
        help="Output metrics to CSV",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Verbose output",
    )
    return parser.parse_args()


def build_config(args: argparse.Namespace) -> ReplayConfig:
    cfg = load_config(args.config)
    repl = cfg.get("replay", {})
    bp = cfg.get("backpressure", {})
    cons = cfg.get("consumer", {})

    return ReplayConfig(
        speed=args.speed or repl.get("speed", 1.0),
        fixed_rate=args.fixed_rate or repl.get("fixed_rate"),
        max_queue=args.max_queue or repl.get("max_queue", 10000),
        backpressure_mode=BackpressureMode(args.backpressure),
        consumer_mode=ConsumerMode(args.consumer),
        processing_delay_ms=cons.get("processing_delay_ms", 0.1),
        order_probability=cons.get("order_probability", 0.1),
        heavy_iterations=cons.get("heavy_iterations", 1000),
        adaptive_high_water=bp.get("adaptive_high_water", 0.8),
        adaptive_low_water=bp.get("adaptive_low_water", 0.4),
        throttle_sleep_ms=bp.get("throttle_sleep_ms", 1.0),
        metrics_csv=args.metrics_csv or cfg.get("output", {}).get("metrics_csv"),
        verbose=args.verbose,
    )


async def run_replay(config: ReplayConfig, tick_source) -> None:
    """Run the replay pipeline."""
    queue: asyncio.Queue = asyncio.Queue(maxsize=config.max_queue)
    metrics = LatencyMetrics()

    if config.consumer_mode == ConsumerMode.STRATEGY:
        consumer = StrategyConsumer(config, metrics)
    else:
        consumer = HeavyConsumer(config, metrics)

    async def producer():
        return await schedule_with_backpressure(tick_source, queue, config)

    consumer_task = asyncio.create_task(consumer.run(queue))
    start = time.perf_counter()

    try:
        scheduled, dropped = await producer()
        # Signal no more items (sentinel)
        await queue.put((None, None))
    except Exception as e:
        if config.verbose:
            print(f"Producer error: {e}")
        raise
    finally:
        consumer.stop()

    processed = await consumer_task
    duration = time.perf_counter() - start

    # Report
    metrics.report_console(
        ticks_processed=processed,
        dropped=dropped,
        duration_sec=duration,
    )

    if config.metrics_csv:
        metrics.report_csv(config.metrics_csv)
        if config.verbose:
            print(f"Metrics written to {config.metrics_csv}")


def main() -> None:
    args = parse_args()
    config = build_config(args)

    if args.generate:
        n = args.ticks or 1000
        tick_source = generate_sample_ticks(num_ticks=n, output_path=None)
        ticks = list(tick_source)
        print(f"Generated {len(ticks)} ticks")
        tick_iter = iter(ticks)
    else:
        path = Path(args.input)
        if not path.exists():
            print(f"Error: {path} not found. Use --generate to create sample data.")
            sys.exit(1)
        tick_iter = read_csv_ticks(path)
        if args.ticks:
            ticks = []
            for i, t in enumerate(tick_iter):
                if i >= args.ticks:
                    break
                ticks.append(t)
            tick_iter = iter(ticks)

    asyncio.run(run_replay(config, tick_iter))


if __name__ == "__main__":
    main()
