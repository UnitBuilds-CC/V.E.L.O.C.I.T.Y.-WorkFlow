# Durable Execution Benchmark Results

**Date**: 2026-08-28 20:54 UTC
**Platform**: Windows-11-10.0.26200-SP0
**Resource limits**: 2 CPU / 2GB RAM per container

## Durability Configuration

| Engine | Persistence | Sync Mode |
|--------|-------------|-----------|
| Velocity Server | WAL | fsync per step (sync_steps=0) |
| Velocity Classic | WAL | fsync per step (sync_steps=0) |
| Velocity Embedded | PostgreSQL | Synchronous commit |
| Temporal | PostgreSQL | Synchronous commit |
| DBOS | PostgreSQL | Synchronous commit |
| Restate | Durable journal | Built-in fsync |

## Velocity Server vs Temporal

### Per-Container Memory Usage (RSS)

| Component | Idle (MB) | Under Load (MB) | Notes |
|-----------|-----------|-----------------|-------|
| Velocity Runtime | 15.1 | 15.1 – 16.1 | Rust binary, constant across all workloads |
| Temporal Server | 274.5 | 269.9 – 314.3 | Go server + visibility store |
| Temporal Service (Worker) | 55.2 | 54.8 – 55.8 | Python FastAPI worker |
| **Velocity Total** | **~15** | **~16** | **Velocity runtime alone** |
| **Temporal Total** | **~330** | **~330 – 370** | **Server + worker combined** |

### Performance

| Workload | Service | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | mean (ms) | min (ms) | max (ms) | ok | err% |
|----------|---------|-------|----------|----------|-----------|-----------|----------|----------|-----|------|
| simple_workflow | Velocity Server | 59.7 | 16.0 | 22.9 | 22.9 | 16.7 | 14.4 | 22.9 | 30/30 | 0% |
| simple_workflow | Temporal | 1.9 | 304.3 | 1052.3 | 1052.3 | 530.0 | 269.7 | 1052.3 | 30/30 | 0% |
| cold_start | Velocity Server | 221.5 | 4.4 | 7.0 | 7.0 | 4.5 | 3.9 | 7.0 | 30/30 | 0% |
| cold_start | Temporal | 18.4 | 53.4 | 74.0 | 74.0 | 54.2 | 49.7 | 74.0 | 30/30 | 0% |
| echo | Velocity Server | 230.3 | 4.1 | 6.7 | 6.7 | 4.3 | 3.8 | 6.7 | 30/30 | 0% |
| echo | Temporal | 16.7 | 53.5 | 205.6 | 205.6 | 59.7 | 50.6 | 205.6 | 30/30 | 0% |
| multi_step | Velocity Server | 7.8 | 126.1 | 160.8 | 160.8 | 127.5 | 116.9 | 160.8 | 30/30 | 0% |
| multi_step | Temporal | 0.1 | 9075.5 | 10102.0 | 10102.0 | 9467.5 | 9071.2 | 10102.0 | 30/30 | 0% |
| signal_storm | Velocity Server | 15.0 | 66.4 | 73.3 | 73.3 | 66.6 | 61.3 | 73.3 | 30/30 | 0% |
| signal_storm | Temporal | 0.7 | 948.9 | 3055.5 | 3055.5 | 1462.2 | 838.8 | 3055.5 | 30/30 | 0% |
| durable_promise | Velocity Server | 173.4 | 5.5 | 8.7 | 8.7 | 5.8 | 5.0 | 8.7 | 30/30 | 0% |
| durable_promise | Temporal | 18.8 | 52.2 | 66.8 | 66.8 | 53.1 | 49.9 | 66.8 | 30/30 | 0% |
| concurrent | Velocity Server | 62.6 | 15.6 | 20.4 | 20.4 | 16.0 | 14.7 | 20.4 | 30/30 | 0% |
| concurrent | Temporal | 16.2 | 57.9 | 153.6 | 153.6 | 61.7 | 54.1 | 153.6 | 30/30 | 0% |

### Velocity Advantage (ratio)

| Workload | Throughput | p50 Latency |
|----------|------------|-------------|
| simple_workflow | 31.6x | 19.0x |
| cold_start | 12.0x | 12.1x |
| echo | 13.8x | 12.9x |
| multi_step | 74.3x | 72.0x |
| signal_storm | 22.0x | 14.3x |
| durable_promise | 9.2x | 9.5x |
| concurrent | 3.9x | 3.7x |

## Velocity Classic vs Restate

### Per-Container Memory Usage (RSS)

| Component | Idle (MB) | Under Load (MB) | Notes |
|-----------|-----------|-----------------|-------|
| Velocity Classic | 15.1 | 15.1 – 15.7 | Rust binary (classic mode) |
| Restate Server | 214.3 | 208.3 – 234.4 | Rust log-server |
| Restate Service (Worker) | 56.8 | 56.8 – 58.7 | Node.js service |
| **Velocity Total** | **~15** | **~16** | **Velocity runtime alone** |
| **Restate Total** | **~271** | **~265 – 293** | **Server + service combined** |

### Performance

| Workload | Service | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | mean (ms) | min (ms) | max (ms) | ok | err% |
|----------|---------|-------|----------|----------|-----------|-----------|----------|----------|-----|------|
| simple_workflow | Velocity Classic | 56.4 | 17.0 | 29.2 | 29.2 | 17.7 | 14.5 | 29.2 | 30/30 | 0% |
| simple_workflow | Restate | 33.7 | 29.7 | 32.8 | 32.8 | 29.6 | 27.4 | 32.8 | 30/30 | 0% |
| cold_start | Velocity Classic | 208.5 | 4.4 | 8.0 | 8.0 | 4.8 | 4.0 | 8.0 | 30/30 | 0% |
| cold_start | Restate | 115.1 | 8.7 | 11.0 | 11.0 | 8.7 | 6.9 | 11.0 | 30/30 | 0% |
| echo | Velocity Classic | 211.7 | 4.7 | 6.8 | 6.8 | 4.7 | 4.0 | 6.8 | 30/30 | 0% |
| echo | Restate | 120.9 | 7.9 | 14.7 | 14.7 | 8.3 | 6.8 | 14.7 | 30/30 | 0% |
| multi_step | Velocity Classic | 7.7 | 129.3 | 156.0 | 156.0 | 130.5 | 123.2 | 156.0 | 30/30 | 0% |
| multi_step | Restate | 82.0 | 12.0 | 18.3 | 18.3 | 12.2 | 9.5 | 18.3 | 30/30 | 0% |
| signal_storm | Velocity Classic | 14.4 | 68.0 | 86.2 | 86.2 | 69.4 | 62.3 | 86.2 | 30/30 | 0% |
| signal_storm | Restate | 83.3 | 11.4 | 15.1 | 15.1 | 12.0 | 9.9 | 15.1 | 30/30 | 0% |
| durable_promise | Velocity Classic | 167.2 | 5.9 | 7.7 | 7.7 | 6.0 | 5.1 | 7.7 | 30/30 | 0% |
| durable_promise | Restate | 118.4 | 8.1 | 12.1 | 12.1 | 8.4 | 6.7 | 12.1 | 30/30 | 0% |
| concurrent | Velocity Classic | 55.1 | 17.0 | 27.5 | 27.5 | 18.1 | 14.5 | 27.5 | 30/30 | 0% |
| concurrent | Restate | 125.6 | 7.9 | 12.4 | 12.4 | 7.9 | 6.7 | 12.4 | 30/30 | 0% |

### Velocity Advantage (ratio)

| Workload | Throughput | p50 Latency |
|----------|------------|-------------|
| simple_workflow | 1.7x | 1.7x |
| cold_start | 1.8x | 1.9x |
| echo | 1.8x | 1.7x |
| multi_step | 0.1x | 0.1x |
| signal_storm | 0.2x | 0.2x |
| durable_promise | 1.4x | 1.4x |
| concurrent | 0.4x | 0.5x |

## Velocity Embedded vs DBOS

### Per-Container Memory Usage (RSS)

| Component | Idle (MB) | Under Load (MB) | Notes |
|-----------|-----------|-----------------|-------|
| Velocity Embedded | 15.4 | 15.4 – 16.0 | Rust binary + embedded engine |
| DBOS Service (Worker) | 68.1 | 68.1 – 68.6 | Python FastAPI + DBOS runtime |
| **Velocity Total** | **~15** | **~16** | **Single process, no external deps** |
| **DBOS Total** | **~68** | **~68** | **Python service only (shared PG)** |

### Performance

| Workload | Service | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | mean (ms) | min (ms) | max (ms) | ok | err% |
|----------|---------|-------|----------|----------|-----------|-----------|----------|----------|-----|------|
| simple_workflow | Velocity Embedded | 66.5 | 13.6 | 26.5 | 26.5 | 15.0 | 12.1 | 26.5 | 30/30 | 0% |
| simple_workflow | DBOS | 20.3 | 48.1 | 62.7 | 62.7 | 49.3 | 46.0 | 62.7 | 30/30 | 0% |
| cold_start | Velocity Embedded | 330.7 | 2.9 | 5.7 | 5.7 | 3.0 | 2.5 | 5.7 | 30/30 | 0% |
| cold_start | DBOS | 100.0 | 9.9 | 13.9 | 13.9 | 10.0 | 8.5 | 13.9 | 30/30 | 0% |
| echo | Velocity Embedded | 319.6 | 2.9 | 6.4 | 6.4 | 3.1 | 2.6 | 6.4 | 30/30 | 0% |
| echo | DBOS | 152.2 | 6.2 | 11.5 | 11.5 | 6.6 | 5.4 | 11.5 | 30/30 | 0% |
| multi_step | Velocity Embedded | 9.2 | 105.3 | 132.3 | 132.3 | 108.8 | 96.6 | 132.3 | 30/30 | 0% |
| multi_step | DBOS | 2.8 | 353.0 | 497.8 | 497.8 | 363.2 | 331.8 | 497.8 | 30/30 | 0% |
| signal_storm | Velocity Embedded | 16.9 | 55.8 | 97.4 | 97.4 | 59.1 | 49.6 | 97.4 | 30/30 | 0% |
| signal_storm | DBOS | 5.5 | 179.8 | 253.0 | 253.0 | 181.2 | 160.3 | 253.0 | 30/30 | 0% |
| durable_promise | Velocity Embedded | 228.3 | 4.2 | 6.5 | 6.5 | 4.4 | 3.4 | 6.5 | 30/30 | 0% |
| durable_promise | DBOS | 72.9 | 13.3 | 20.3 | 20.3 | 13.7 | 12.0 | 20.3 | 30/30 | 0% |
| concurrent | Velocity Embedded | 66.3 | 14.1 | 26.8 | 26.8 | 15.1 | 10.8 | 26.8 | 30/30 | 0% |
| concurrent | DBOS | 96.3 | 9.8 | 14.5 | 14.5 | 10.4 | 8.7 | 14.5 | 30/30 | 0% |

### Velocity Advantage (ratio)

| Workload | Throughput | p50 Latency |
|----------|------------|-------------|
| simple_workflow | 3.3x | 3.5x |
| cold_start | 3.3x | 3.5x |
| echo | 2.1x | 2.2x |
| multi_step | 3.3x | 3.4x |
| signal_storm | 3.1x | 3.2x |
| durable_promise | 3.1x | 3.2x |
| concurrent | 0.7x | 0.7x |

## Storage Footprint

| Engine | Storage | Size | Notes |
|--------|---------|------|-------|
| Velocity Server | WAL files | **0.4 MB** | Append-only binary journal |
| Velocity Classic | WAL files | **0.4 MB** | Append-only binary journal |
| DBOS | PostgreSQL | **7.4 MB** | Full relational database |
| Velocity Embedded | PostgreSQL | **9.4 MB** | Full relational database |
| Temporal | PostgreSQL | **28.7 MB** | Full relational database + visibility |
| Restate | Data dir | **< 0.1 MB** | Compacted durable journal |

### Storage Efficiency (relative to Temporal)

| Engine | Ratio vs Temporal |
|--------|-------------------|
| Velocity (WAL) | **72x smaller** |
| DBOS (PostgreSQL) | **3.9x smaller** |
| Velocity Embedded (PostgreSQL) | **3.1x smaller** |
| Restate | **> 287x smaller** |

## Summary

### Throughput Advantage (geometric mean across 7 workloads)

| Comparison | Velocity Advantage |
|------------|--------------------|
| Velocity Server vs Temporal | **~17x** higher throughput |
| Velocity Classic vs Restate | **~0.6x** (Restate wins multi_step/signal_storm/concurrent) |
| Velocity Embedded vs DBOS | **~2.4x** higher throughput |

### Memory Efficiency (runtime process only)

| Engine | RSS |
|--------|-----|
| Velocity (all modes) | **~15 MB** |
| DBOS Service | ~68 MB |
| Restate Server + Service | ~270 MB |
| Temporal Server + Worker | ~330 MB |

### Key Takeaways

1. **Velocity Server dominates Temporal** — 3.9x to 74.3x throughput advantage across all workloads, with 22x less memory and 72x less storage
2. **Velocity Classic trades with Restate** — Velocity wins on simple/cold_start/echo/durable_promise (1.4x–1.8x); Restate wins on multi_step (10.7x), signal_storm (5.8x), concurrent (2.3x) due to its in-process virtual object batching
3. **Velocity Embedded beats DBOS** — 2.1x–3.3x throughput on 6 of 7 workloads; DBOS wins concurrent (1.5x) due to Python asyncio batching
4. **Memory footprint** — Velocity's Rust binary uses ~15 MB regardless of workload; competitors use 4.5x (DBOS) to 22x (Temporal) more memory
5. **Full durability** — All engines ran with synchronous persistence: WAL fsync per step (Velocity), PostgreSQL synchronous commit (Temporal/DBOS), durable journal fsync (Restate)
