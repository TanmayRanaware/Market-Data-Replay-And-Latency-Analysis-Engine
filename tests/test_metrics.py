"""
Tests for latency metrics calculation.
"""

import pytest
from replay.metrics import LatencyMetrics


def test_empty_metrics():
    """Empty metrics should return zeros."""
    m = LatencyMetrics()
    p50, p90, p99 = m.get_tick_to_consume_stats()
    assert p50 == 0.0 and p90 == 0.0 and p99 == 0.0


def test_record_and_compute_percentiles():
    """Recorded latencies should produce correct percentiles."""
    m = LatencyMetrics()
    # Simulate ns values: 1, 2, 3, ..., 100
    for i in range(1, 101):
        m.tick_to_consume.append(i * 1e6)  # 1ms to 100ms in ns

    p50, p90, p99 = m.get_tick_to_consume_stats()
    # p50 of 1..100 ≈ 50, p90 ≈ 90, p99 ≈ 99
    assert 45 <= p50 <= 55
    assert 85 <= p90 <= 95
    assert 95 <= p99 <= 105


def test_record_tick_to_consume():
    """record_tick_to_consume should compute enqueue→dequeue delta."""
    m = LatencyMetrics()
    enqueue = 1000
    dequeue = 1500  # 500 ns later
    m.record_tick_to_consume(tick_ts=0.0, enqueue_time=enqueue, dequeue_time=dequeue)
    p50, _, _ = m.get_tick_to_consume_stats()
    assert p50 == 0.0005  # 500 ns = 0.0005 ms


def test_record_tick_to_order():
    """record_tick_to_order should compute enqueue→order delta."""
    m = LatencyMetrics()
    enqueue = 1000
    order_emit = 2000  # 1000 ns = 0.001 ms
    m.record_tick_to_order(tick_ts=0.0, enqueue_time=enqueue, order_emit_time=order_emit)
    p50, _, _ = m.get_tick_to_order_stats()
    assert p50 == 0.001


def test_negative_latency_ignored():
    """Negative latencies should not be recorded."""
    m = LatencyMetrics()
    m.record_tick_to_consume(0.0, enqueue_time=2000, dequeue_time=1000)  # negative
    assert len(m.tick_to_consume) == 0
