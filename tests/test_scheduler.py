"""
Tests for timestamp-accurate scheduling.
"""

import asyncio
import time
import pytest
from replay.models import Tick
from replay.scheduler import schedule_ticks


def make_ticks(n: int, interval_sec: float = 0.01, base_ts: float | None = None) -> list[Tick]:
    if base_ts is None:
        base_ts = time.time() - 3600
    return [
        Tick(ts=base_ts + i * interval_sec, symbol="A", price=100.0, size=10, raw_index=i)
        for i in range(n)
    ]


@pytest.mark.asyncio
async def test_scheduler_emits_all_ticks():
    """Scheduler should emit all ticks to the queue."""
    ticks = make_ticks(10, interval_sec=0.001)
    queue: asyncio.Queue = asyncio.Queue()
    scheduled, dropped = await schedule_ticks(iter(ticks), queue, speed=100.0)  # 100x fast
    assert scheduled == 10
    assert dropped == 0
    results = []
    while not queue.empty():
        enqueue_time, tick = await queue.get()
        results.append(tick)
    assert len(results) == 10
    assert results[0].raw_index == 0
    assert results[-1].raw_index == 9


@pytest.mark.asyncio
async def test_scheduler_respects_ordering():
    """Ticks should be emitted in timestamp order."""
    ticks = make_ticks(5, interval_sec=0.001)
    queue: asyncio.Queue = asyncio.Queue()
    await schedule_ticks(iter(ticks), queue, speed=1000.0)
    prev_ts = -1
    while not queue.empty():
        _, tick = await queue.get()
        assert tick.ts >= prev_ts
        prev_ts = tick.ts


@pytest.mark.asyncio
async def test_scheduler_fixed_rate_mode():
    """Fixed-rate mode should emit at constant rate."""
    ticks = make_ticks(5, interval_sec=0.1)
    queue: asyncio.Queue = asyncio.Queue()
    start = time.perf_counter()
    await schedule_ticks(iter(ticks), queue, speed=1.0, fixed_rate=100.0)
    elapsed = time.perf_counter() - start
    # 5 ticks at 100/sec = 0.05s nominal; allow slack
    assert 0.03 <= elapsed <= 0.5
    count = 0
    while not queue.empty():
        await queue.get()
        count += 1
    assert count == 5


@pytest.mark.asyncio
async def test_scheduler_empty_input():
    """Empty input should return zeros."""
    queue: asyncio.Queue = asyncio.Queue()
    scheduled, dropped = await schedule_ticks(iter([]), queue, speed=1.0)
    assert scheduled == 0
    assert dropped == 0
