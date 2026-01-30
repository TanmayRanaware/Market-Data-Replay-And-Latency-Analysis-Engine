# Market Data Replay & Latency Analysis Engine

An asyncio-based market data replay engine that reads historical tick data, reproduces event timing precisely (wall-clock or time-dilated), supports backpressure-aware emission, and instruments tick-to-strategy and tick-to-order latency with p50/p90/p99 distributions.

## Motivation

Trading infrastructure needs to be tested under realistic market data conditions. This engine lets you:

- **Replay** historical ticks with timestamp-accurate scheduling
- **Measure** end-to-end latency from tick arrival to strategy processing and order emission
- **Stress-test** with configurable backpressure and heavy consumer modes
- **Benchmark** throughput and tail latencies (p50/p90/p99)

## Architecture

```
┌─────────────┐    ┌────────────┐    ┌──────────────┐    ┌─────────────┐
│ CSV/Binary  │───▶│  Scheduler │───▶│ asyncio.Queue│───▶│  Consumer   │
│   Reader    │    │ (timestamp │    │ (backpressure│    │ (strategy / │
└─────────────┘    │  accurate) │    │   aware)     │    │   heavy)    │
                   └────────────┘    └──────────────┘    └──────┬──────┘
                                                                │
                                                                ▼
                                                        ┌──────────────┐
                                                        │   Metrics    │
                                                        │ p50/p90/p99  │
                                                        └──────────────┘
```

## Timestamp-Accurate Scheduling

The scheduler converts file timestamps into a relative timeline:

1. `start_ts` = first tick's timestamp
2. For each tick: `target_offset = (tick.ts - start_ts) / speed`
3. Schedule using `loop.time()` (monotonic) and `asyncio.sleep(delay)`
4. Emit tick when `loop.time()` ≥ target wall-clock time

This preserves inter-tick intervals while supporting speed factors (1x real-time, 10x faster, etc.) and optional fixed-rate mode.

## Backpressure Modes

| Mode | Behavior | When to Use |
|------|----------|-------------|
| **block** (default) | Wait until consumer drains when queue is full | Safe default; preserves all ticks |
| **drop-on-overflow** | Drop ticks when queue is full | When missing ticks is acceptable (e.g. overload protection) |
| **adaptive-throttle** | When queue exceeds high-water mark (80%), slow emission until it drops below low-water (40%) | Balance between throughput and latency; gradually slows instead of blocking or dropping |

## How to Run

### Prerequisites

- Python 3.10+
- `pip install -r requirements.txt`

### Generate Sample Data

```bash
python -m tools.convert_csv --output sample_data/sample_ticks.csv --ticks 1000
```

### Run Replay

```bash
# Basic run (1x speed, block mode, strategy consumer)
python -m cli.run_replay --input sample_data/sample_ticks.csv

# 10x faster, adaptive backpressure, 500 max queue
python -m cli.run_replay --input sample_data/sample_ticks.csv --speed 10 --backpressure adaptive-throttle --max-queue 500

# Heavy consumer (CPU-bound simulation)
python -m cli.run_replay --input sample_data/sample_ticks.csv --consumer heavy --speed 5

# Limit ticks, output metrics to CSV
python -m cli.run_replay --input sample_data/sample_ticks.csv --ticks 500 --metrics-csv metrics.csv
```

### CLI Options

| Flag | Description |
|------|-------------|
| `--input`, `-f` | Input CSV path |
| `--speed`, `-s` | Replay speed (1=real-time, 10=10x faster) |
| `--backpressure`, `-b` | `block` \| `drop-on-overflow` \| `adaptive-throttle` |
| `--consumer`, `-m` | `strategy` \| `heavy` |
| `--max-queue` | Max queue size |
| `--ticks`, `-n` | Limit number of ticks |
| `--generate` | Generate sample data instead of reading |
| `--metrics-csv` | Output metrics to CSV |
| `--config` | YAML config file |

### Run Benchmarks

```bash
python -m tools.bench --input sample_data/sample_ticks.csv --runs 3 --speed 10
```

### Run Tests

```bash
pytest tests/ -v
```

## Interpreting p50/p90/p99

- **tick→consumer_start**: Time from when a tick is enqueued (emitted by scheduler) until the consumer begins processing. Includes queue residence time.
- **tick→order**: Time from tick enqueue to simulated order emission. Measures end-to-end tick-to-action latency.

Lower percentiles (p50) indicate typical latency; higher (p99) indicate tail latency under load. Use these to:

- Compare consumer implementations
- Tune queue size and backpressure
- Identify bottlenecks under heavy load

## Example Output

```
--- Latency Metrics ---
Processed: 999 ticks, Dropped: 0
Throughput: 995 ticks/sec
tick→consumer_start  p50: 0.090 ms  p90: 0.116 ms  p99: 0.156 ms
tick→order           p50: 0.251 ms  p90: 0.287 ms  p99: 0.332 ms
------------------------
```

## Project Structure

```
├── README.md
├── requirements.txt
├── config/
│   └── default.yaml
├── sample_data/
│   └── sample_ticks.csv
├── replay/
│   ├── reader.py       # CSV reader, sample generator
│   ├── scheduler.py    # Timestamp-accurate scheduler
│   ├── emitter.py      # Backpressure-aware emission
│   ├── metrics.py      # Latency instrumentation
│   └── models.py       # Tick, ReplayConfig, etc.
├── consumers/
│   ├── strategy_stub.py
│   └── heavy_consumer.py
├── cli/
│   └── run_replay.py
├── tools/
│   ├── bench.py
│   └── convert_csv.py
└── tests/
    ├── test_scheduler.py
    ├── test_backpressure.py
    ├── test_metrics.py
    └── test_reader.py
```

## Extending

- **Multiple consumers**: Share the queue across several consumer tasks
- **Networked replay**: Replace `asyncio.Queue` with TCP/WebSocket emitter
- **Binary format**: Add a binary reader in `replay/reader.py`
- **Kafka**: Emit ticks to Kafka for distributed consumption

## Design Notes

- Uses `time.perf_counter_ns()` for latency measurements (nanosecond precision)
- `Tick` uses `@dataclass(slots=True)` for minimal allocation
- `asyncio.sleep()` has ~ms granularity on most systems; for microsecond scheduling, consider busy-wait or native extensions
