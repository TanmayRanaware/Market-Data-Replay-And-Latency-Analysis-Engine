#!/bin/bash
# Demo script for Market Data Replay Engine

set -e
cd "$(dirname "$0")"

echo "=== 1. Generate sample data ==="
python -m tools.convert_csv --output sample_data/sample_ticks.csv --ticks 1000

echo ""
echo "=== 2. Run replay (10x speed, adaptive backpressure) ==="
python -m cli.run_replay --input sample_data/sample_ticks.csv --speed 10 --max-queue 100 --backpressure adaptive-throttle

echo ""
echo "=== 3. Run replay (heavy consumer) ==="
python -m cli.run_replay --input sample_data/sample_ticks.csv --consumer heavy --speed 5 --ticks 200

echo ""
echo "=== 4. Run tests ==="
python -m pytest tests/ -v --tb=short

echo ""
echo "=== Demo complete ==="
