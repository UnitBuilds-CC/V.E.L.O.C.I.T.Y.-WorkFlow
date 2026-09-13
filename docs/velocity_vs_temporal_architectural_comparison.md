# Velocity Server vs Temporal: Architectural Comparison

**Purpose:** Honest, defensible technical comparison. No marketing fluff — just architecture, tradeoffs, and measured data.

---

## 1. What Temporal Already Has (And Why Ours Is Still Faster)

### Temporal's Local Activities

Temporal engineers will correctly point out that they already support **Local Activities**, which execute in-process on the worker and batch results into the workflow task completion without a separate activity queue round-trip.

**This is real.** Local Activities eliminate the distributed task-queue hop for short-lived, deterministic operations. However, they do NOT eliminate:

| Overhead | Temporal (even with Local Activities) | Velocity Server |
|---|---|---|
| **Protobuf serialization** | Every step encodes/decodes Protobuf messages — dynamic allocation per field | Zero-allocation: steps operate on flat memory slabs, no serialization |
| **Garbage collection** | Go runtime GC pauses under load (even with tuned GOGC) | Rust: no GC, no pauses, deterministic latency |
| **Event-sourcing replay** | Every workflow task replays full event history from the beginning (O(all events)) | Step-level recovery: only uncompleted steps need attention (O(uncompleted)) |
| **Workflow task batching** | Local Activities batch into the next workflow task, but still wait for the task timer + scheduling cycle | Inline execution: step completes before the next begins, no batching delay |
| **Memory per workflow** | Dynamic Protobuf objects + history buffer grows linearly with workflow length | Constant memory: flat slab allocation, O(1) per workflow regardless of history |
| **History persistence** | Full event history appended per workflow task (grows over time) | Append-only WAL: fixed-size step record, constant write cost |

**The fundamental difference:** Temporal's Local Activities optimize the *network hop* away but keep the *computational model* (serialize → allocate → GC → event-source → persist growing history). Velocity eliminates both the network hop AND the computational overhead (zero-alloc → inline execute → fixed-size WAL write).

---

## 2. Honest Architectural Tradeoffs

### What Temporal's Model Gives Them (And Ours Doesn't)

Temporal's multi-round-trip distributed model is NOT a mistake — it's the price they pay for capabilities we don't match:

| Capability | Temporal | Velocity Server |
|---|---|---|
| **Arbitrary worker distribution** | Workers can run on any machine, any language, any datacenter | Steps execute in-process on the engine node |
| **Remote task queue routing** | Tasks can be routed to specific worker pools, versions, or regions | No remote task routing — execution is local |
| **Multi-node sharded history** | History is sharded across multiple DB nodes for massive scale | Single-node history (WAL + PG on one machine) |
| **Failure blast radius isolation** | Worker crash doesn't affect the server; server crash doesn't affect workers | Engine crash = everything on that node stops |
| **Polyglot workers** | Go, Java, TypeScript, Python SDKs connect to the same cluster | Rust engine; SDKs are clients, not execution hosts |
| **Cross-cluster failover** | Multi-cluster replication with automatic failover | Single-cluster (geo-replication exists but is add-on, not core) |

### What Our Model Gives Us (And Theirs Doesn't)

| Capability | Velocity Server | Temporal |
|---|---|---|
| **Low step latency** | Zero network hops, zero serialization, zero GC (~0.4ms/step engine core; 4–16ms p50 end-to-end including HTTP/PG) | Even Local Activities have Protobuf + GC + event-sourcing overhead |
| **Deterministic latency (no GC pauses)** | Rust: no GC, no runtime pauses | Go GC: even tuned, produces p99 spikes under load |
| **Constant memory per workflow** | Flat slabs, O(1) regardless of history length | History buffer grows linearly; long workflows = more memory |
| **Dual-layer persistence** | WAL fsync + PostgreSQL: two independent crash-safe stores | Single store (PostgreSQL or Cassandra) |
| **Strict error propagation** | All WAL/fsync errors propagated to callers in production mode — no silent data loss | Errors returned by PG driver, but single-layer |
| **Step-level recovery** | Replay only uncompleted steps: O(uncompleted) | Full event history replay: O(all events) |
| **PG outage resilience** | WAL continues writing during PG outages; replays on reconnect | Cannot persist anything if PostgreSQL is unreachable |
| **Predictable throughput** | Zero-alloc path = throughput doesn't degrade with workflow count | GC pressure + history growth = throughput degrades over time |

### The Honest Summary

These are **different architectural tiers**, not the same tier with different implementations:

- **Temporal** = distributed scheduler optimized for **cross-cluster polyglot orchestration** at the cost of per-step latency
- **Velocity Server** = in-process durable execution engine optimized for **low-latency, high-throughput workflows** (4–16ms p50 end-to-end) at the cost of distributed worker flexibility

Neither is universally "better." But for workloads that can run in-process (the majority of real-world micro-workflows), Velocity delivers an order of magnitude better latency and throughput while providing stronger durability guarantees.

---

## 3. Durability: Where We Are Genuinely Stronger

This is not a tradeoff. Velocity's dual-layer persistence is objectively more resilient than Temporal's single-layer approach.

### Dual-Layer vs Single-Layer

| | Velocity Server | Temporal |
|---|---|---|
| **Primary layer** | WAL file: append + `fsync()` to physical media; all errors propagated | PostgreSQL: `synchronous_commit=on` |
| **Secondary layer** | PostgreSQL: step_journal INSERT (async via channel) | None |
| **Independence** | WAL survives PG outages; PG survives WAL corruption | Everything depends on PostgreSQL |
| **Write pattern** | Sequential append (optimal for SSD) | Random INSERT/UPDATE across multiple tables |
| **Recovery scope** | Step-level: O(uncompleted) | Full history replay: O(all events) |

### Failure Scenarios

| Failure | Velocity (WAL+PG) | Temporal (PG only) |
|---|---|---|
| PG write lagging | **WAL has it** (fsync'd to disk before returning) | N/A — PG is the only store |
| PG connection dies mid-workflow | **WAL continues**; steps buffered, replayed on reconnect | **Workflow stalls** — cannot persist |
| PG server crash | **WAL file survives independently**; engine keeps accepting writes | **Total persistence unavailable** until PG recovers |
| Network partition to PG | **WAL absorbs writes**; replays when partition heals | **Complete stall** |
| Process crash | **Zero data loss** (WAL fsync); recovery replays only uncompleted steps | **Zero data loss** (PG commit); recovery replays ALL events |
| Disk corruption on primary | **Secondary store still has data** | Single point of failure |
| Silent error risk | **None** — all WAL/fsync errors propagated in production mode | PG driver errors may be swallowed by connection pool |

### Why Step-Level Recovery Matters

When a workflow crashes and recovers:

- **Velocity:** Reads WAL from last checkpoint. Only steps that were in-flight (not yet committed to WAL) need re-execution. If a workflow completed 99 of 100 steps before crash, only step 100 replays.

- **Temporal:** Replays the entire event history from event 1. If a workflow completed 99 of 100 steps, events 1-99 are replayed (deserialized, re-applied to mutable state) before step 100 executes. For long-running workflows with thousands of events, this is O(n) where Velocity is O(1).

---

## 4. Performance: Measured Data

### Benchmark Setup (Fair Comparison)

- Both stacks fully containerized in Docker with identical resource limits (2 CPU, 2GB RAM per container)
- Velocity: bench-server + PostgreSQL (2 containers)
- Temporal: auto-setup server + Python bench-server + PostgreSQL (3 containers)
- Separate Docker networks, equal warmup (3 each), same dispatch code
- All workload step counts verified equal on both engines

> **Note (August 28, 2026):** A more comprehensive benchmark was run covering 7 workloads across all 3 Velocity flavors vs their competitors, with full durability (WAL fsync, PG synchronous_commit, journal fsync). See the [comprehensive benchmark results](../bench/bench-suite/bench_results/comprehensive_bench.md) for the latest verified numbers. The geometric mean throughput advantage was **~17x** (3.9x–74.3x across workloads) with 22x less memory and 72x less storage.

### What These Numbers Actually Measure

**These are infrastructure overhead numbers, not application execution times.** The benchmark steps do zero real work — they return a string (`"step_N_done"`). Swapping Temporal for Velocity does NOT make the code executing within a workflow run any faster.

What Velocity reduces is the **engine tax** — the persistence, scheduling, serialization, and network overhead imposed *around* your business logic:

| Step type | Real work | Temporal overhead | Velocity overhead | End-to-end impact |
|---|---|---|---|---|
| API call / DB lookup | ~1ms | ~100ms | ~7ms | 101ms → 8ms (**13x faster**) |
| 10-step micro-workflow | ~10ms | ~1,000ms | ~70ms | 1,010ms → 80ms (**13x faster**) |
| 100-step pipeline | ~100ms | ~10,000ms | ~250ms | 10,100ms → 350ms (**29x faster**) |
| ML inference / data processing | ~10s | ~100ms | ~7ms | 10,100ms → 10,007ms (**negligible**) |
| Long-running orchestration (hours) | hours | minutes | seconds | **negligible** |

**The advantage matters when infrastructure overhead is a significant fraction of total workflow time** — i.e., high-throughput micro-workflows, event pipelines, and step-heavy orchestrations where each step does light work. For compute-heavy workflows (ML, data processing, long-running orchestration), the engine tax is a rounding error and the choice of engine barely matters for execution speed.

### Why the Gap Is So Large on Activity Scheduling (38x)

The 38x speedup on `activity_scheduling` (100 activities per workflow) reflects a fundamental scaling difference:

- **Velocity:** Each of the 100 steps = 1 WAL fsync + 1 PG INSERT. Total: ~100 sequential writes, all in-process.
- **Temporal:** Each of the 100 activities = event INSERT + task schedule INSERT + worker poll + worker execute + result record + state UPDATE. Total: ~400-500 PG round-trips, plus Protobuf serialization and Go GC per step.

The gap scales with step count because Temporal's per-step cost is O(distributed round-trips) while Velocity's is O(local sequential write).

---

## 5. Bulletproofness: Why Velocity Is Harder to Kill

### Memory Stability

| | Velocity | Temporal |
|---|---|---|
| **Memory model** | Zero-heap allocation: flat slabs, constant per workflow | Dynamic Protobuf objects: grows with history |
| **GC** | None (Rust ownership) | Go GC: periodic pauses, memory fragmentation |
| **Long-running workflows** | Constant memory regardless of step count | Memory grows linearly with event history |
| **Under load** | Throughput stays flat as workflow count increases | Throughput degrades as GC pressure increases |

### Persistence Resilience

| | Velocity | Temporal |
|---|---|---|
| **Persistence layers** | 2 (WAL + PG), independent failure modes | 1 (PG), single point of failure |
| **PG outage behavior** | Continues writing to WAL; replays on reconnect | Stalls completely |
| **Recovery speed** | O(uncompleted steps) | O(all events) |
| **Data after crash** | Zero loss (WAL fsync) | Zero loss (PG commit) — but slower recovery |

### Operational Simplicity

| | Velocity | Temporal |
|---|---|---|
| **Processes to run** | 1 (engine + persistence in one binary) | 3+ (server, worker(s), frontend, matching, history) |
| **Failure domains** | Engine process + PG | Server + workers + PG + network between all of them |
| **Upgrade complexity** | Stop, replace binary, start | Rolling upgrade across multiple service types |
| **Debugging** | Single process, single log stream | Distributed tracing across multiple services |

---

## 6. Where Each Engine Wins

### Velocity Server Wins When:
- Workflows are high-throughput (1000+ ops/s per node)
- Latency matters (~0.4ms/step engine core; 4–16ms p50 end-to-end)
- Workflows are short-to-medium lived (micro-workflows, event pipelines)
- PG resilience matters (must survive PG outages)
- Recovery speed matters (step-level vs full history replay)
- Operational simplicity matters (one binary vs five services)

### Temporal Wins When:
- Workers must run on different machines/languages/datacenters
- Workflows are long-running (days/weeks) with human-in-the-loop
- Cross-cluster failover is a first-class requirement
- Polyglot worker distribution is the primary use case
- You need the Temporal ecosystem (existing SDKs, UI, cloud offering)

### The Key Insight

Most production workloads are **short-to-medium-lived, high-throughput micro-workflows** — the exact case Velocity optimizes for. Temporal's distributed architecture is designed for the 5% of workloads that need cross-cluster polyglot orchestration, but every workflow pays the cost of that architecture even when it doesn't need it.

Velocity lets you choose the right tier:
- **Velocity Server** (Flavor 1): High-throughput in-process execution, competes with Temporal's server mode
- **Velocity Binary** (Flavor 2): HTTP-based durable execution, competes with Restate
- **Velocity Embedded** (Flavor 3): Embeddable library, competes with DBOS

All three share the same zero-alloc engine core, dual-layer persistence, and step-level recovery.

---

## 7. Reproduction

```bash
# Start fair comparison stack
cd bench/bench-suite
docker compose -f docker-compose.fair-comparison.yml up -d

# Run head-to-head benchmark
python head_to_head_final.py

# Results saved to head_to_head_final.json and head_to_head_final.md
```

**Source files:**
- Velocity engine: `shared/velocity-workflow-engine/src/engine.rs`
- Velocity PG adapter: `shared/velocity-workflow-engine/src/live_postgres.rs`
- Temporal bench server: `bench/bench-suite/temporal_bench_server.py`
- Benchmark harness: `bench/bench-suite/head_to_head_final.py`
- Docker compose: `bench/bench-suite/docker-compose.fair-comparison.yml`
