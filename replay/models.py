"""
Data models for the Market Data Replay Engine.

Uses dataclasses with __slots__ for minimal allocation on hot paths.
"""

from dataclasses import dataclass, field
from typing import Optional, Literal
from enum import Enum


class BackpressureMode(str, Enum):
    """Backpressure handling when queue is full."""

    BLOCK = "block"  # Wait until consumer drains
    DROP = "drop-on-overflow"  # Drop ticks when full
    ADAPTIVE = "adaptive-throttle"  # Gradually slow emission


class ConsumerMode(str, Enum):
    """Consumer processing mode."""

    STRATEGY = "strategy"  # Light processing, optional order emission
    HEAVY = "heavy"  # CPU/IO-bound simulation


@dataclass(slots=True)
class Tick:
    """A single market tick with minimal footprint."""

    ts: float  # Epoch seconds from file
    symbol: str
    price: float
    size: int
    raw_index: int = 0


@dataclass
class ReplayConfig:
    """Configuration for replay session."""

    speed: float = 1.0  # Time dilation (1x, 10x, etc.)
    fixed_rate: Optional[float] = None  # Ticks per second (overrides speed)
    max_queue: int = 10000
    backpressure_mode: BackpressureMode = BackpressureMode.BLOCK
    consumer_mode: ConsumerMode = ConsumerMode.STRATEGY
    processing_delay_ms: float = 0.1
    order_probability: float = 0.1
    heavy_iterations: int = 1000
    adaptive_high_water: float = 0.8
    adaptive_low_water: float = 0.4
    throttle_sleep_ms: float = 1.0
    metrics_csv: Optional[str] = None
    verbose: bool = False


@dataclass(slots=True)
class MetricRecord:
    """Single latency measurement record."""

    tick_index: int
    tick_ts: float
    enqueue_time: float  # perf_counter_ns
    dequeue_time: float
    consume_start_time: float
    order_emit_time: Optional[float] = None  # None if no order
