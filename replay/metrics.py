"""
Latency instrumentation and histogram helpers.

Computes tick→consumer_start and tick→order latencies.
Exports p50/p90/p99 and optional CSV.
"""

import time
from dataclasses import dataclass, field
from typing import Optional

try:
    from hdrh.histogram import HdrHistogram
    HAS_HDR = True
except ImportError:
    HAS_HDR = False


@dataclass
class LatencyMetrics:
    """Collects latency samples and computes percentiles."""

    tick_to_consume: list[float] = field(default_factory=list)  # nanoseconds
    tick_to_order: list[float] = field(default_factory=list)
    _base_time: float = 0.0

    def set_base_time(self, t: float) -> None:
        """Set reference time for relative measurements."""
        self._base_time = t

    def record_tick_to_consume(self, tick_ts: float, enqueue_time: float, dequeue_time: float) -> None:
        """
        Record latency from tick (logical) to consumer start.
        Uses dequeue_time - enqueue_time as proxy (both in perf_counter_ns).
        """
        lat_ns = dequeue_time - enqueue_time
        if lat_ns >= 0:
            self.tick_to_consume.append(lat_ns)

    def record_tick_to_order(
        self,
        tick_ts: float,
        enqueue_time: float,
        order_emit_time: float,
    ) -> None:
        """Record latency from tick enqueue to order emission."""
        lat_ns = order_emit_time - enqueue_time
        if lat_ns >= 0:
            self.tick_to_order.append(lat_ns)

    def _percentiles(self, samples: list[float]) -> tuple[float, float, float]:
        """Compute p50, p90, p99 in milliseconds."""
        if not samples:
            return 0.0, 0.0, 0.0

        sorted_s = sorted(samples)
        n = len(sorted_s)

        def p(pct: float) -> float:
            idx = min(int(n * pct / 100) - 1, n - 1)
            idx = max(0, idx)
            return sorted_s[idx] / 1e6  # ns -> ms

        return p(50), p(90), p(99)

    def get_tick_to_consume_stats(self) -> tuple[float, float, float]:
        """Return (p50_ms, p90_ms, p99_ms) for tick→consumer."""
        return self._percentiles(self.tick_to_consume)

    def get_tick_to_order_stats(self) -> tuple[float, float, float]:
        """Return (p50_ms, p90_ms, p99_ms) for tick→order."""
        return self._percentiles(self.tick_to_order)

    def report_console(self, ticks_processed: int, dropped: int = 0, duration_sec: float = 0) -> None:
        """Print metrics to stdout."""
        p50_c, p90_c, p99_c = self.get_tick_to_consume_stats()
        p50_o, p90_o, p99_o = self.get_tick_to_order_stats()

        throughput = ticks_processed / duration_sec if duration_sec > 0 else 0

        print("\n--- Latency Metrics ---")
        print(f"Processed: {ticks_processed} ticks, Dropped: {dropped}")
        if duration_sec > 0:
            print(f"Throughput: {throughput:,.0f} ticks/sec")
        print(f"tick→consumer_start  p50: {p50_c:.3f} ms  p90: {p90_c:.3f} ms  p99: {p99_c:.3f} ms")
        if self.tick_to_order:
            print(f"tick→order           p50: {p50_o:.3f} ms  p90: {p90_o:.3f} ms  p99: {p99_o:.3f} ms")
        print("------------------------")

    def report_csv(self, path: str) -> None:
        """Write summary to CSV."""
        p50_c, p90_c, p99_c = self.get_tick_to_consume_stats()
        p50_o, p90_o, p99_o = self.get_tick_to_order_stats()

        with open(path, "w") as f:
            f.write("metric,p50_ms,p90_ms,p99_ms,count\n")
            f.write(f"tick_to_consumer,{p50_c},{p90_c},{p99_c},{len(self.tick_to_consume)}\n")
            f.write(f"tick_to_order,{p50_o},{p90_o},{p99_o},{len(self.tick_to_order)}\n")
