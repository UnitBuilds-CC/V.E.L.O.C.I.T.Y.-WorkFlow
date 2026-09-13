#!/bin/bash
set -e

echo "=== MCP Benchmark Runner ==="

# Start Temporal dev server in background (in-memory, localhost only)
echo "Starting Temporal dev server..."
temporal server start-dev --port 7233 --headless --log-level error &
TEMPORAL_PID=$!

# Wait for Temporal server to accept connections on 127.0.0.1:7233
echo "Waiting for Temporal server..."
for i in $(seq 1 30); do
    if python3 -c "
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.settimeout(2)
try:
    s.connect(('127.0.0.1', 7233))
    s.close()
    sys.exit(0)
except Exception:
    sys.exit(1)
" 2>/dev/null; then
        echo "Temporal server is ready."
        break
    fi
    if [ "$i" -eq 30 ]; then
        echo "ERROR: Temporal server not ready after 30s"
        kill $TEMPORAL_PID 2>/dev/null || true
        exit 1
    fi
    sleep 1
done

# Start Temporal worker in background
echo "Starting Temporal worker..."
TEMPORAL_ADDRESS=127.0.0.1:7233 python /app/temporal_worker.py &
WORKER_PID=$!

# Wait for worker to register with task queue
echo "Waiting for worker to register..."
for i in $(seq 1 15); do
    sleep 1
    if ! kill -0 $WORKER_PID 2>/dev/null; then
        echo "ERROR: Temporal worker crashed!"
        wait $WORKER_PID 2>/dev/null || true
        kill $TEMPORAL_PID 2>/dev/null || true
        exit 1
    fi
done

echo "Worker registered. Starting benchmarks..."

# ── Scenario 1: Micro-benchmark (single-step, minimal payload) ──
echo ""
echo ">>> Scenario 1: Single-step micro-benchmark (bench_echo)"
TEMPORAL_ADDRESS=127.0.0.1:7233 python /app/run_bench.py \
    --configs raw_mcp,velocity_mcp,nmcp_velocity,temporal_mcp \
    --tools bench_echo \
    --iterations 100 \
    --payload-size tiny \
    --output mcp_bench_micro.json

# ── Scenario 2: Realistic I/O tools (simulated DB + API delays) ──
echo ""
echo ">>> Scenario 2: Realistic I/O tools (bench_db_query + bench_api_call)"
TEMPORAL_ADDRESS=127.0.0.1:7233 python /app/run_bench.py \
    --configs raw_mcp,velocity_mcp,nmcp_velocity,temporal_mcp \
    --tools bench_db_query,bench_api_call \
    --iterations 50 \
    --payload-size small \
    --output mcp_bench_realistic.json

# ── Scenario 3: Multi-step pipeline (4 chained tool calls) ──
echo ""
echo ">>> Scenario 3: Multi-step pipeline (DB→API→transform→compose)"
TEMPORAL_ADDRESS=127.0.0.1:7233 python /app/run_bench.py \
    --configs raw_mcp,velocity_mcp,temporal_mcp \
    --tools bench_multi_step \
    --iterations 30 \
    --output mcp_bench_pipeline.json

BENCH_EXIT=$?

# Copy results to mounted volume if available
if [ -d /app/results ]; then
    cp /app/mcp_bench_micro.json /app/results/ 2>/dev/null || true
    cp /app/mcp_bench_realistic.json /app/results/ 2>/dev/null || true
    cp /app/mcp_bench_pipeline.json /app/results/ 2>/dev/null || true
fi

# Cleanup
kill $WORKER_PID 2>/dev/null || true
kill $TEMPORAL_PID 2>/dev/null || true

exit $BENCH_EXIT
