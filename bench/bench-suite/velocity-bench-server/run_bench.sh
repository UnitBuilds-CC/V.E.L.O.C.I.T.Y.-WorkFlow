#!/bin/sh
# Velocity HTTP Benchmark Script
# Benchmarks the echo endpoint with WAL durability

echo "=== Velocity HTTP Benchmark (with WAL Durability) ==="
echo ""
echo "JSON-RPC over HTTP with Velocity workflow engine"
echo "Full WAL durability (start_workflow -> sync_wal -> complete_workflow -> sync_wal)"
echo ""

# Start server in background
/usr/local/bin/velocity-bench-server --bind 0.0.0.0:7234 --direct-execution --sync-steps 0 &
SERVER_PID=$!
sleep 2

echo "Server started, running benchmarks..."
echo ""

# Benchmark echo endpoint (100 iterations)
echo "Benchmarking /bench/echo (100 iterations)..."
START=$(date +%s%N)
SUCCESS=0
for i in $(seq 1 100); do
    RESULT=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:7234/bench/echo \
        -H "Content-Type: application/json" \
        -d '{"input": "test payload for benchmark"}')
    if [ "$RESULT" = "200" ]; then
        SUCCESS=$((SUCCESS + 1))
    fi
done
END=$(date +%s%N)
ELAPSED=$(( (END - START) / 1000000 ))
OPS_PER_SEC=$(echo "scale=0; 100 * 1000 / $ELAPSED" | bc 2>/dev/null || echo "N/A")
MEAN_MS=$(echo "scale=2; $ELAPSED / 100" | bc 2>/dev/null || echo "N/A")
echo "  total: ${ELAPSED}ms"
echo "  mean: ${MEAN_MS}ms"
echo "  throughput: ${OPS_PER_SEC} ops/s"
echo "  success: ${SUCCESS}/100"
echo ""

# Benchmark with individual timing for p50/p99
echo "Benchmarking /bench/echo with per-request timing (100 iterations)..."
LATENCIES=""
SUCCESS=0
for i in $(seq 1 100); do
    S=$(date +%s%N)
    RESULT=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:7234/bench/echo \
        -H "Content-Type: application/json" \
        -d '{"input": "test payload"}')
    E=$(date +%s%N)
    LAT=$(( (E - S) / 1000000 ))
    LATENCIES="$LATENCIES $LAT"
    if [ "$RESULT" = "200" ]; then
        SUCCESS=$((SUCCESS + 1))
    fi
done

# Sort latencies for p50/p99
SORTED=$(echo $LATENCIES | tr ' ' '\n' | sort -n)
P50=$(echo "$SORTED" | sed -n '50p')
P99=$(echo "$SORTED" | sed -n '99p')
echo "  p50: ${P50}ms"
echo "  p99: ${P99}ms"
echo "  success: ${SUCCESS}/100"
echo ""

echo "Benchmark complete!"
echo ""
echo "Key insight: Velocity HTTP has JSON serialization + HTTP overhead + WAL fsync."
echo "Each request goes through: start_workflow -> sync_wal -> complete_workflow -> sync_wal"

kill $SERVER_PID 2>/dev/null
