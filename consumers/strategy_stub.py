"""
Async strategy stub consumer.

Processes ticks, optionally emits simulated orders.
Records latency metrics.
"""

import asyncio
import random
import time
from typing import Any

from replay.models import Tick, ReplayConfig, ConsumerMode
from replay.metrics import LatencyMetrics


class StrategyConsumer:
    """Lightweight consumer that processes ticks and optionally issues orders."""

    def __init__(self, config: ReplayConfig, metrics: LatencyMetrics):
        self.config = config
        self.metrics = metrics
        self.processed = 0
        self.orders_emitted = 0
        self._stop = asyncio.Event()

    async def run(self, queue: asyncio.Queue) -> int:
        """Consume from queue until stopped. Returns count processed."""
        loop = asyncio.get_running_loop()
        delay_sec = self.config.processing_delay_ms / 1000.0
        order_prob = self.config.order_probability

        while not self._stop.is_set():
            try:
                get_task = asyncio.create_task(queue.get())
                stop_task = asyncio.create_task(self._stop.wait())
                done, _ = await asyncio.wait(
                    [get_task, stop_task],
                    return_when=asyncio.FIRST_COMPLETED,
                    timeout=0.1,
                )

                if stop_task in done and self._stop.is_set():
                    get_task.cancel()
                    break

                if get_task in done:
                    enqueue_time, tick = get_task.result()
                    if tick is None:  # Sentinel
                        break
                else:
                    stop_task.cancel()
                    continue

            except asyncio.CancelledError:
                break

            dequeue_time = time.perf_counter_ns()

            # Simulate processing
            if delay_sec > 0:
                await asyncio.sleep(delay_sec)

            # Record tick→consumer latency
            self.metrics.record_tick_to_consume(tick.ts, enqueue_time, dequeue_time)

            # Optionally emit order
            if random.random() < order_prob:
                order_emit = time.perf_counter_ns()
                self.metrics.record_tick_to_order(tick.ts, enqueue_time, order_emit)
                self.orders_emitted += 1

            self.processed += 1
            queue.task_done()

        return self.processed

    def stop(self) -> None:
        """Signal consumer to stop."""
        self._stop.set()
