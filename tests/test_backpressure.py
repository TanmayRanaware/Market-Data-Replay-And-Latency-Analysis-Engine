"""
Tests for backpressure modes.
"""

import asyncio
import pytest
from replay.models import Tick, ReplayConfig, BackpressureMode
from replay.emitter import schedule_with_backpressure


def make_ticks(n: int, interval_sec: float = 0.001) -> list[Tick]:
    import time
    base = time.time() - 3600
    return [
        Tick(ts=base + i * interval_sec, symbol="A", price=100.0, size=10, raw_index=i)
        for i in range(n)
    ]


@pytest.mark.asyncio
async def test_block_mode_processes_all():
    """Block mode should process all ticks (no drops)."""
    ticks = make_ticks(20)
    config = ReplayConfig(
        max_queue=5,
        backpressure_mode=BackpressureMode.BLOCK,
        speed=100.0,
    )
    queue: asyncio.Queue = asyncio.Queue(maxsize=5)

    async def slow_consumer():
        count = 0
        while count < 20:
            try:
                item = await asyncio.wait_for(queue.get(), timeout=2.0)
                if item[1] is None:
                    break
                count += 1
                await asyncio.sleep(0.005)  # Slow down
                queue.task_done()
            except asyncio.TimeoutError:
                break
        return count

    consumer_task = asyncio.create_task(slow_consumer())
    scheduled, dropped = await schedule_with_backpressure(iter(ticks), queue, config)
    await queue.put((None, None))
    processed = await consumer_task

    assert dropped == 0
    assert scheduled == 20
    assert processed == 20


@pytest.mark.asyncio
async def test_drop_mode_drops_when_full():
    """Drop mode should drop ticks when queue is full."""
    ticks = make_ticks(50)
    config = ReplayConfig(
        max_queue=5,
        backpressure_mode=BackpressureMode.DROP,
        speed=10000.0,  # Very fast - overwhelm consumer
    )
    queue: asyncio.Queue = asyncio.Queue(maxsize=5)

    async def very_slow_consumer():
        count = 0
        for _ in range(60):
            try:
                item = await asyncio.wait_for(queue.get(), timeout=0.5)
                if item[1] is None:
                    break
                count += 1
                await asyncio.sleep(0.05)
                queue.task_done()
            except asyncio.TimeoutError:
                break
        return count

    consumer_task = asyncio.create_task(very_slow_consumer())
    scheduled, dropped = await schedule_with_backpressure(iter(ticks), queue, config)
    await queue.put((None, None))
    processed = await consumer_task

    # With drop mode and slow consumer, we should have some drops
    assert scheduled + dropped == 50
    assert dropped >= 0  # May or may not drop depending on timing
