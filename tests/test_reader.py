"""
Tests for CSV reader and timestamp parsing.
"""

import tempfile
from pathlib import Path
import pytest
from replay.reader import read_csv_ticks, parse_timestamp, generate_sample_ticks


def test_parse_numeric_timestamp():
    """Numeric timestamps should parse correctly."""
    assert 1700000000.0 <= parse_timestamp("1700000000") <= 1700000001.0
    assert 1700000.0 <= parse_timestamp("1700000.123") <= 1700001.0


def test_parse_iso_timestamp():
    """ISO 8601 timestamps should parse."""
    ts = parse_timestamp("2024-01-15T12:00:00.000Z")
    assert ts > 1700000000  # Approx Jan 2024


def test_read_csv_ticks(tmp_path):
    """CSV reader should yield ticks in order."""
    csv_path = tmp_path / "ticks.csv"
    csv_path.write_text("""ts_iso,symbol,price,size
2024-01-01T00:00:00.000Z,AAPL,100.0,10
2024-01-01T00:00:01.000Z,AAPL,100.1,20
2024-01-01T00:00:02.000Z,GOOG,150.5,5
""")
    ticks = list(read_csv_ticks(csv_path))
    assert len(ticks) == 3
    assert ticks[0].symbol == "AAPL" and ticks[0].price == 100.0
    assert ticks[1].price == 100.1
    assert ticks[2].symbol == "GOOG"


def test_generate_sample_ticks():
    """Generator should produce correct number of ticks."""
    ticks = list(generate_sample_ticks(num_ticks=100, output_path=None))
    assert len(ticks) == 100
    assert all(t.symbol in ("AAPL", "GOOG", "MSFT") for t in ticks)
