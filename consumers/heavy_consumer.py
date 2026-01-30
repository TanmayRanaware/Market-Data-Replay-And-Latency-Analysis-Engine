"""
Heavy consumer: simulates CPU-bound or I/O-bound processing.

Used for stress testing and backpressure demonstration.
"""

import asyncio
import random
import time
from typing import Any

from replay.models import Tick, ReplayConfig
from replay.metrics import LatencyMetrics


def _cpu_work(iterations: int) -> float:
    """Simulate CPU-bound work."""
    x = 0.0
    for _ in range(iterations):
        x += 0.001
        x *= 1.0001
    return x


class HeavyConsumer:
    """Consumer that simulates heavy CPU or I/O work."""

    def __init__(self, config: ReplayConfig, metrics: LatencyMetrics):
        self.config = config
        self.metrics = metrics
        self.processed = 0
        self.orders_emitted = 0
        self._stop = asyncio.Event()
        self._iterations = config.heavy_iterations

    async def run(self, queue: asyncio.Queue) -> int:
        """Consume from queue with heavy processing."""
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

            # CPU-bound work (run in executor to not block event loop excessively)
            await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: _cpu_work(self._iterations),
            )

            if delay_sec > 0:
                await asyncio.sleep(delay_sec)

            self.metrics.record_tick_to_consume(tick.ts, enqueue_time, dequeue_time)

            if random.random() < order_prob:
                order_emit = time.perf_counter_ns()
                self.metrics.record_tick_to_order(tick.ts, enqueue_time, order_emit)
                self.orders_emitted += 1

            self.processed += 1
            queue.task_done()

        return self.processed

    def stop(self) -> None:
        self._stop.set()
