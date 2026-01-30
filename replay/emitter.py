"""
Backpressure-aware tick emission layer.

Wraps queue put with block / drop / adaptive-throttle policies.
"""

import asyncio
import time
from typing import Iterator

from replay.models import Tick, ReplayConfig, BackpressureMode


async def schedule_with_backpressure(
    tick_iter: Iterator[Tick],
    out_queue: asyncio.Queue,
    config: ReplayConfig,
) -> tuple[int, int]:
    """
    Schedule ticks with backpressure policy.

    Returns (ticks_scheduled, ticks_dropped).
    """
    loop = asyncio.get_running_loop()
    ticks_scheduled = 0
    ticks_dropped = 0
    max_queue = config.max_queue
    speed = config.speed
    fixed_rate = config.fixed_rate

    ticks_list = list(tick_iter)
    if not ticks_list:
        return 0, 0

    start_ts = ticks_list[0].ts
    start_wall = loop.time()

    high_water = int(max_queue * config.adaptive_high_water)
    throttle_sleep = config.throttle_sleep_ms / 1000.0

    i = 0
    while i < len(ticks_list):
        tick = ticks_list[i]

        # Adaptive throttle: wait if queue too full
        if config.backpressure_mode == BackpressureMode.ADAPTIVE:
            while out_queue.qsize() >= high_water:
                await asyncio.sleep(throttle_sleep)

        # Compute schedule time
        if fixed_rate and fixed_rate > 0:
            target_wall = start_wall + (i / fixed_rate)
        else:
            target_offset = (tick.ts - start_ts) / speed
            target_wall = start_wall + target_offset

        delay = target_wall - loop.time()
        if delay > 0:
            await asyncio.sleep(delay)

        enqueue_time = time.perf_counter_ns()

        if config.backpressure_mode == BackpressureMode.DROP:
            if out_queue.full():
                ticks_dropped += 1
                i += 1
                continue
            await out_queue.put((enqueue_time, tick))
            ticks_scheduled += 1
        else:
            # BLOCK or ADAPTIVE
            await out_queue.put((enqueue_time, tick))
            ticks_scheduled += 1

        i += 1

    return ticks_scheduled, ticks_dropped


class BackpressureEmitter:
    """
    Emitter that wraps scheduler with backpressure handling.
    Used as a facade for the full pipeline.
    """

    def __init__(self, config: ReplayConfig):
        self.config = config

    async def run(
        self,
        tick_iter: Iterator[Tick],
        out_queue: asyncio.Queue,
    ) -> tuple[int, int]:
        """Run emission; returns (scheduled, dropped)."""
        return await schedule_with_backpressure(tick_iter, out_queue, self.config)
