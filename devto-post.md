# We Built a Durable Execution Engine in Rust — Here's How It Compares to Temporal, Restate, and DBOS

We spent the last few months building **Velocity Workflow**, a durable execution engine written in Rust. It's a zero-allocation, slab-allocated engine that comes in three flavors — designed to be comparable to Temporal, Restate, and DBOS respectively.

Before you scroll to the comments: **Temporal is battle-tested. We know that.** It powers production systems at major companies, has a mature ecosystem, and has years of real-world hardening under its belt. Velocity is new. We run benchmarks, not battle scars. What follows is honest engineering data, not a sales pitch.

That said — the numbers surprised even us.

---

## Why Build Another One?

The durable execution space has converged on a few patterns: event sourcing, workflow-as-code, and distributed task queues. These work well. But they also carry overhead that matters when you're running millions of short-lived workflows or need predictable latency under load.

We wanted to answer a specific engineering question: **what happens if you build the engine core in Rust with zero-allocation slab allocators, memory-mapped files, and no garbage collector?**

Not "what if we optimize Temporal" or "what if we tune Go's GC." We wanted to start from scratch and see where the architecture naturally lands.

The answer: three deployment flavors, each targeting a different competitor.

| Flavor | Architecture | Comparable To |
|--------|-------------|-------------|
| **Velocity Server** | WAL fsync + optional PostgreSQL, gRPC/VCTP | Temporal |
| **Velocity Binary** (Classic) | HTTP/1.1 JSON + NMCP/shmem+WS | Restate |
| **Velocity Embedded** | In-process Rust + PostgreSQL | DBOS |

All three share the same engine core: `repr(C)` slab allocator, O(1) bitmask delta tracking for state resumption, and a write-ahead log with per-step fsync.

---

## The Architectural Bet: Rust vs Go

The biggest architectural difference between Velocity and Temporal isn't the persistence model or the API — it's the language.

Temporal is written in Go. Go is a great language for distributed systems — fast iteration, simple concurrency model, excellent standard library. But it has two characteristics that matter for a durable execution engine:

1. **Garbage collection.** Even with tuned `GOGC`, Go's GC produces periodic pauses. Under sustained load with thousands of concurrent workflows, these pauses show up in p99 latency.
2. **Heap allocation per workflow.** Temporal represents workflow state as Protobuf objects on the managed heap. Each workflow task requires serialization, deserialization, and GC pressure proportional to event history size.

Rust gives us:

- **No GC.** Zero runtime pauses. Latency is deterministic because there's no collector running in the background.
- **Zero-allocation state resumption.** Workflow state lives in flat memory slabs (`repr(C)` structs). Resuming a workflow after a crash is a pointer cast + bitmask check, not a deserialization loop.
- **Constant memory per workflow.** A `SlabHeader` is 128 bytes regardless of how many steps the workflow has completed. There's no history buffer that grows over time.

This isn't a "Rust is better than Go" argument. Go is the right choice for Temporal's design goals — distributed workers, polyglot SDKs, massive scale. But for a single-node durable execution engine where per-step latency matters, Rust's characteristics map directly to the problem.

---

## The Benchmarks

We ran a comprehensive benchmark comparing all 6 engines (3 Velocity flavors + Temporal + Restate + DBOS) with **full synchronous persistence enabled**:

- Velocity: WAL fsync per step (`sync_steps=0`)
- Temporal: PostgreSQL `synchronous_commit=on`
- DBOS: PostgreSQL `synchronous_commit=on`
- Restate: Durable journal with fsync

**Setup:** All engines containerized in Docker with identical resource limits (2 CPU, 2 GB RAM per container). 7 workloads, 30 iterations each, Docker Desktop on Windows 11.

### Velocity Server vs Temporal

| Workload | Velocity ops/s | Temporal ops/s | Throughput Δ | Velocity p50 | Temporal p50 |
|:---|---:|---:|:---|---:|---:|
| simple_workflow (10 steps) | 59.7 | 1.9 | **31.6x** | 16.0 ms | 304.3 ms |
| cold_start | 221.5 | 18.4 | **12.0x** | 4.4 ms | 53.4 ms |
| echo | 230.3 | 16.7 | **13.8x** | 4.1 ms | 53.5 ms |
| multi_step (50 steps) | 7.8 | 0.1 | **74.3x** | 126.1 ms | 9,075 ms |
| signal_storm | 15.0 | 0.7 | **22.0x** | 66.4 ms | 948.9 ms |
| durable_promise | 173.4 | 18.8 | **9.2x** | 5.5 ms | 52.2 ms |
| concurrent (10 parallel) | 62.6 | 16.2 | **3.9x** | 15.6 ms | 57.9 ms |

**Geometric mean: ~17x throughput advantage, ~17x latency advantage.**

The gap scales with step count because Temporal's per-step cost involves distributed round-trips (event INSERT + task schedule + worker poll + execute + result record + state UPDATE), while Velocity's is a local sequential WAL write. On `multi_step` (50 steps), that compounds to 74x.

### Velocity Classic vs Restate

This one's interesting — **it's not a Velocity win across the board.**

| Workload | Velocity ops/s | Restate ops/s | Winner |
|:---|---:|---:|:---|
| simple_workflow | 56.4 | 33.7 | Velocity 1.7x |
| cold_start | 208.5 | 115.1 | Velocity 1.8x |
| echo | 211.7 | 120.9 | Velocity 1.8x |
| multi_step | 7.7 | 82.0 | **Restate 10.7x** |
| signal_storm | 14.4 | 83.3 | **Restate 5.8x** |
| durable_promise | 167.2 | 118.4 | Velocity 1.4x |
| concurrent | 55.1 | 125.6 | **Restate 2.3x** |

Velocity wins on simple/fast workloads. Restate dominates on multi-step, signal-heavy, and concurrent patterns — because Restate's **virtual object batching** is genuinely excellent for those workloads. It batches multiple state mutations into a single commit, which is a real architectural advantage we don't match in the Classic flavor.

If your workloads are heavily concurrent or signal-driven, Restate is the better choice today.

### Velocity Embedded vs DBOS

| Workload | Velocity ops/s | DBOS ops/s | Throughput Δ |
|:---|---:|---:|:---|
| simple_workflow | 66.5 | 20.3 | **3.3x** |
| cold_start | 330.7 | 100.0 | **3.3x** |
| echo | 319.6 | 152.2 | **2.1x** |
| multi_step | 9.2 | 2.8 | **3.3x** |
| signal_storm | 16.9 | 5.5 | **3.1x** |
| durable_promise | 228.3 | 72.9 | **3.1x** |
| concurrent | 66.3 | 96.3 | **DBOS 1.5x** |

**Geometric mean: ~2.4x throughput advantage.** Velocity wins 6 of 7 workloads. DBOS wins `concurrent` because Python's asyncio batching is surprisingly effective for fan-out patterns.

---

## Memory and Storage

This is where the Rust decision really shows.

### Memory Footprint (containerized, RSS)

| Engine | Memory | Notes |
|--------|--------|-------|
| **Velocity (all modes)** | **~15 MB** | Single Rust binary, constant across all workloads |
| DBOS | ~68 MB | Python service |
| Restate | ~270 MB | Rust server (214 MB) + Node.js service (57 MB) |
| Temporal | ~330 MB | Go server (275 MB) + Python worker (55 MB) |

Velocity uses **22x less memory than Temporal** and **18x less than Restate**. The memory is constant regardless of workload — the slab allocator doesn't grow with workflow count or history size.

On bare-metal (GCE e2-standard-4), the Velocity engine runs in ~5 MB.

### Storage Footprint (after benchmark)

| Engine | Storage | Notes |
|--------|---------|-------|
| Velocity (WAL) | 0.4 MB | Append-only binary journal |
| DBOS (PostgreSQL) | 7.4 MB | Full relational database |
| Temporal (PostgreSQL) | 28.7 MB | Event history + visibility tables |

Velocity's WAL is **72x smaller** than Temporal's PostgreSQL storage for the same workload. This matters for disk I/O, backup times, and operational cost at scale.

---

## Where Temporal Wins (And We Don't Pretend Otherwise)

Let's be direct about what Temporal does better:

| Capability | Temporal | Velocity |
|---|:---|:---|
| Arbitrary worker distribution | Workers on any machine, any language, any datacenter | Steps execute in-process on the engine node |
| Remote task queue routing | Tasks routed to specific worker pools/versions/regions | No remote task routing |
| Multi-node sharded history | History sharded across DB nodes | Single-node history |
| Failure blast radius isolation | Worker crash ≠ server crash | Engine crash = everything stops |
| Cross-cluster failover | Multi-cluster replication with automatic failover | Single-cluster (geo-replication is add-on) |
| Production maturity | Years of production use at scale | New project, benchmarks only |

Temporal's distributed architecture isn't accidental — it's the price they pay for capabilities we genuinely don't match. If you need workers running across datacenters, polyglot worker distribution, or cross-cluster failover, **Temporal is the right choice.**

What Velocity optimizes for is different: single-node, high-throughput, low-latency durable execution where the engine overhead matters. These are different architectural tiers, not the same tier with different implementations.

---

## What These Numbers Actually Mean

**These are infrastructure overhead numbers, not application execution times.** The benchmark steps do zero real work — they return a string. Swapping Temporal for Velocity does NOT make your business logic run faster.

What Velocity reduces is the **engine tax** — the persistence, scheduling, serialization, and network overhead imposed *around* your code:

| Step type | Real work | Temporal overhead | Velocity overhead | Impact |
|---|---|---|---|---|
| API call / DB lookup | ~1ms | ~100ms | ~7ms | 101ms → 8ms |
| 10-step micro-workflow | ~10ms | ~1,000ms | ~70ms | 1,010ms → 80ms |
| 100-step pipeline | ~100ms | ~10,000ms | ~250ms | 10,100ms → 350ms |
| ML inference | ~10s | ~100ms | ~7ms | Negligible |

The advantage matters when infrastructure overhead is a significant fraction of total workflow time — high-throughput micro-workflows, event pipelines, step-heavy orchestrations with light work per step. For compute-heavy workflows (ML, data processing, long-running orchestration), the engine tax is a rounding error and the choice of engine barely matters.

---

## Durability: Where We're Genuinely Stronger

This isn't a tradeoff — Velocity's persistence model is objectively more resilient:

| | Velocity Server | Temporal |
|---|---|---|
| **Primary layer** | WAL file: append + `fsync()` to disk | PostgreSQL: synchronous commit |
| **Secondary layer** | PostgreSQL (async via channel) | None |
| **Independence** | WAL survives PG outages; PG survives WAL corruption | Everything depends on PostgreSQL |
| **Write pattern** | Sequential append (optimal for SSD) | Random INSERT/UPDATE across tables |
| **Recovery** | Step-level: replay only uncompleted steps | Full event history replay from event #1 |

If PostgreSQL becomes unreachable, Temporal workflows stall completely. Velocity's WAL continues absorbing writes and replays to PG when connectivity returns. Both guarantee zero data loss on process crash (fsync), but Velocity's recovery scope is O(uncompleted steps) while Temporal's is O(all events).

---

## The Honest Summary

| | Velocity | Temporal | Restate | DBOS |
|---|---|---|---|---|
| **Language** | Rust | Go | Go + Node.js | Python |
| **Memory** | ~15 MB | ~330 MB | ~270 MB | ~68 MB |
| **Storage** | 0.4 MB (WAL) | 28.7 MB (PG) | < 0.1 MB (journal) | 7.4 MB (PG) |
| **Throughput vs Velocity** | — | 17x slower | Mixed (wins complex workloads) | 2.4x slower |
| **Production maturity** | New | Battle-tested | Growing | New |
| **Distributed workers** | No | Yes | No | No |
| **GC pauses** | None | Yes (Go) | Minimal (Go) | Yes (Python) |

**Velocity is not "better than Temporal."** It's a different architectural tier optimized for different things. Temporal wins on distributed scale, production maturity, and ecosystem. Velocity wins on per-step latency, memory efficiency, storage footprint, and predictable performance under load.

If you're running Temporal in production and it's working for you, there's no urgent reason to switch. If you're evaluating durable execution engines and your workloads are high-throughput, latency-sensitive micro-workflows that can run in-process — we'd love for you to take Velocity for a spin and see how the numbers look on your hardware.

The code is open source: [github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow)

---

*All benchmarks run with full synchronous persistence (WAL fsync, PG synchronous_commit, durable journal fsync). 30 iterations per workload, 7 workloads, 0% error rate across 126 service-workload combinations. Docker Desktop, Windows 11, 2 CPU / 2 GB RAM per container. Full results and reproduction instructions in the repository.*
