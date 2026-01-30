"""
Timestamp-accurate tick scheduler.

Uses monotonic clock (loop.time()) for precise scheduling.
Supports speed factor and fixed-rate modes.
"""

import asyncio
from typing import Iterator

from replay.models import Tick


async def schedule_ticks(
    tick_iter: Iterator[Tick],
    out_queue: asyncio.Queue,
    speed: float = 1.0,
    fixed_rate: float | None = None,
) -> tuple[int, int]:
    """
    Schedule ticks onto queue according to their timestamps.

    - speed: time dilation (1.0 = real-time, 10.0 = 10x faster)
    - fixed_rate: if set, emit at this many ticks per second (overrides speed)

    Returns (ticks_scheduled, ticks_dropped).
    """
    loop = asyncio.get_running_loop()
    ticks_scheduled = 0
    ticks_dropped = 0

    ticks_list: list[Tick] = list(tick_iter)
    if not ticks_list:
        return 0, 0

    start_ts = ticks_list[0].ts
    start_wall = loop.time()

    if fixed_rate and fixed_rate > 0:
        # Fixed-rate mode: emit at constant rate
        interval = 1.0 / fixed_rate
        for i, tick in enumerate(ticks_list):
            target_wall = start_wall + (i * interval)
            delay = target_wall - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            await out_queue.put((loop.time(), tick))
            ticks_scheduled += 1
        return ticks_scheduled, 0

    # Timestamp-based mode
    for tick in ticks_list:
        target_offset = (tick.ts - start_ts) / speed
        target_wall = start_wall + target_offset
        delay = target_wall - loop.time()

        if delay > 0:
            await asyncio.sleep(delay)

        await out_queue.put((loop.time(), tick))
        ticks_scheduled += 1

    return ticks_scheduled, ticks_dropped
