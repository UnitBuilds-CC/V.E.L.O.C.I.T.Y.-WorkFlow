# Velocity Server vs Temporal — Head-to-Head Benchmark

> **Superseded (August 28, 2026):** A comprehensive 6-engine benchmark with full durability has been completed. See [comprehensive_bench.md](bench_results/comprehensive_bench.md) for the authoritative results.

**Date:** 2026-08-23 12:22:16
**Velocity:** http://localhost:7246 (Rust + axum + WorkflowEngine + WAL)
**Temporal:** http://localhost:8090 (FastAPI + Temporal Worker + PostgreSQL)

## Summary

| Workload | Velocity ops/s | Temporal ops/s | Velocity Ratio | Velocity p50 | Temporal p50 | Latency Ratio |
|----------|---------------|----------------|----------------|--------------|--------------|---------------|
| simple_workflow | 69.3 | 2.2 | 30.9x | 67604�s | 3073655�s | 45x |
| multi_step_100 | 7.0 | 0.2 | 35.7x | 276837�s | 11238504�s | 41x |
| signal_storm_50 | 14.4 | 0.0 | infx | 139645�s | 0�s | 0x |
| activity_scheduling | 90.0 | 0.2 | 479.9x | 25447�s | 11182354�s | 439x |
| stateful_ops | 242.7 | 0.0 | infx | 10532�s | 0�s | 0x |
| payload_1kb | 125.4 | 4.3 | 29.2x | 44970�s | 2132913�s | 47x |
| concurrent_10 | 260.3 | 2.1 | 121.8x | 8742�s | 2256674�s | 258x |
| durable_promise | 180.8 | 2.4 | 74.7x | 14067�s | 2244845�s | 160x |

## Detailed Results

### simple_workflow
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 69.3 | 2.2 |
| p50 latency | 67604�s | 3073655�s |
| p99 latency | 69524�s | 3359796�s |
| p999 latency | 69524�s | 3359796�s |
| mean latency | 53435�s | 2017659�s |
| min latency | 15997�s | 724054�s |
| max latency | 69524�s | 3359796�s |
| success/fail | 10/0 | 10/0 |
| wall time | 0.14s | 4.47s |

### multi_step_100
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 7.0 | 0.2 |
| p50 latency | 276837�s | 11238504�s |
| p99 latency | 297475�s | 11266522�s |
| p999 latency | 297475�s | 11266522�s |
| mean latency | 249493�s | 10241656�s |
| min latency | 147020�s | 9230700�s |
| max latency | 297475�s | 11266522�s |
| success/fail | 4/0 | 4/0 |
| wall time | 0.57s | 20.50s |

### signal_storm_50
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 14.4 | 0.0 |
| p50 latency | 139645�s | 0�s |
| p99 latency | 139895�s | 0�s |
| p999 latency | 139895�s | 0�s |
| mean latency | 138461�s | 0�s |
| min latency | 137039�s | 0�s |
| max latency | 139895�s | 0�s |
| success/fail | 4/0 | 0/4 |
| wall time | 0.28s | 244.14s |

### activity_scheduling
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 90.0 | 0.2 |
| p50 latency | 25447�s | 11182354�s |
| p99 latency | 25684�s | 11185295�s |
| p999 latency | 25684�s | 11185295�s |
| mean latency | 19857�s | 10654722�s |
| min latency | 10658�s | 10101883�s |
| max latency | 25684�s | 11185295�s |
| success/fail | 4/0 | 4/0 |
| wall time | 0.04s | 21.34s |

### stateful_ops
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 242.7 | 0.0 |
| p50 latency | 10532�s | 0�s |
| p99 latency | 13030�s | 0�s |
| p999 latency | 13030�s | 0�s |
| mean latency | 10337�s | 0�s |
| min latency | 8140�s | 0�s |
| max latency | 13030�s | 0�s |
| success/fail | 6/0 | 0/6 |
| wall time | 0.02s | 124.21s |

### payload_1kb
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 125.4 | 4.3 |
| p50 latency | 44970�s | 2132913�s |
| p99 latency | 55669�s | 2137156�s |
| p999 latency | 55669�s | 2137156�s |
| mean latency | 34118�s | 1159432�s |
| min latency | 8970�s | 170487�s |
| max latency | 55669�s | 2137156�s |
| success/fail | 10/0 | 10/0 |
| wall time | 0.08s | 2.33s |

### concurrent_10
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 260.3 | 2.1 |
| p50 latency | 8742�s | 2256674�s |
| p99 latency | 12430�s | 2383474�s |
| p999 latency | 12430�s | 2383474�s |
| mean latency | 8803�s | 1382723�s |
| min latency | 5124�s | 424057�s |
| max latency | 12430�s | 2383474�s |
| success/fail | 6/0 | 6/0 |
| wall time | 0.02s | 2.81s |

### durable_promise
**

| Metric | Velocity | Temporal |
|--------|----------|----------|
| ops/sec | 180.8 | 2.4 |
| p50 latency | 14067�s | 2244845�s |
| p99 latency | 19767�s | 2276320�s |
| p999 latency | 19767�s | 2276320�s |
| mean latency | 12555�s | 1228665�s |
| min latency | 5267�s | 201584�s |
| max latency | 19767�s | 2276320�s |
| success/fail | 6/0 | 6/0 |
| wall time | 0.03s | 2.48s |

## Overall

| Metric | Velocity | Temporal | Ratio |
|--------|----------|----------|-------|
| Avg ops/sec | 123.7 | 1.4 | 86.2x |
| Avg p50 latency | 73480�s | 4016118�s | 55x |
