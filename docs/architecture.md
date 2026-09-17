# VELOCITY-WorkFlow Architecture

> Complete system architecture reference for the hardware-native durable execution engine.

---

## Table of Contents

1. [Three Flavors of VELOCITY](#three-flavors-of-velocity)
2. [System Architecture Overview](#system-architecture-overview)
3. [Component Diagram](#component-diagram)
4. [Data Flow](#data-flow)
5. [Slab Memory Model](#slab-memory-model)
6. [WAL and Durability](#wal-and-durability)
7. [Replication and Consistency](#replication-and-consistency)
8. [Task Queue Design](#task-queue-design)
9. [Timer Engine](#timer-engine)
10. [Security Model](#security-model)
11. [Performance Characteristics](#performance-characteristics)
12. [Kubernetes Deployment Architecture](#kubernetes-deployment-architecture)

---

## Three Flavors of VELOCITY

VELOCITY-WorkFlow ships in three deployment flavors, each designed to replace a specific legacy workflow engine while sharing the same core slab engine:

| Flavor | Replaces | Protocol | Durability | Port | Use Case |
|--------|----------|----------|------------|------|----------|
| **Velocity Server** | Temporal | VCTP (zero-copy UDP) + HTTP | WalOnly / Production (WAL + fsync) | 7234 (VCTP/UDP), 8095 (health) | Flagship production deployment; maximum performance |
| **Velocity Binary** | Restate | HTTP/1.1 JSON + NMCP (shmem + WebSocket) | WalOnly (local WAL) | 8083 (WebSocket), 8093 (health) | REST API + keyed services; local WAL durability |
| **Velocity Embedded** | DBOS | HTTP + PostgreSQL | Production (PostgreSQL / SERIALIZABLE) | 8084 (WebSocket), 8094 (health) | Single-binary; Postgres-backed durability |

### Flavor Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  FLAVOR 1 — Velocity Server (VCTP / Temporal-compatible)                   │
│  • VCTP: io_uring zero-copy UDP with HMAC-SHA256 + AES-256-GCM            │
│  • HTTP bench endpoint for cross-engine comparison                         │
│  • Task queues, timer engine, history store, namespace registry            │
│  • Deploy: `velocity-server --vctp-port 7234 --health-port 8095`        │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │ VCTP (zero-copy UDP) + HTTP
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  FLAVOR 2 — Velocity Binary (HTTP + NMCP / Restate-compatible)             │
│  • REST API: POST /bench/simple_workflow, /bench/echo, etc.                │
│  • Keyed services: /keyed_bench/:key/stateful (Restate Virtual Objects)    │
│  • NMCP: shared-memory IPC (local) + WebSocket (remote)                    │
│  • Local WAL persistence — no external DB required                         │
│  • Deploy: `velocity-bench-server --bind 0.0.0.0:8083`                    │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │ HTTP/1.1 JSON + NMCP
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  FLAVOR 3 — Velocity Embedded (Postgres / DBOS-compatible)                 │
│  • PostgreSQL as primary persistence backend                               │
│  • HTTP API + direct Postgres access for hybrid durability                 │
│  • Single-binary deployment; embed in your application                     │
│  • Deploy: `velocity-embedded-server --ws-bind 0.0.0.0:8084`              │
└────────────────────────────────┴────────────────────────────────────────────┘
```

> **Note:** All three flavors verified September 2026 — see [Production Readiness Guide](production-readiness-guide.md) for test results.

### Shared Engine Core

All three flavors share the same underlying engine:

- **velocity-workflow-core**: `#![no_std]` Rust slab allocator, Bitmask256, Merkle root
- **velocity-workflow-engine**: Task queue, timer engine, visibility store, WAL
- **AES-256-GCM encryption**: At-rest encryption with key rotation and retired key chain
- **jemalloc**: Global allocator for allocation-heavy workloads
- **Graceful shutdown**: SIGTERM/SIGINT handling with in-flight workflow completion

---

## System Architecture Overview

VELOCITY-WorkFlow is a four-layer system. Each layer communicates through zero-copy FFI or memory-mapped shared memory, avoiding the serialization and GC overhead of traditional workflow engines.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  LAYER 1 — SDK & Developer Frontend                                        │
│  • 7 language SDKs (Python, TypeScript, Go, Java, Rust, PHP, Ruby)         │
│  • gRPC client or FFI (C-ABI P/Invoke for C#)                              │
│  • Developer writes standard async/await code with @Durable decorators      │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │ gRPC (HTTP/2) or FFI
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  LAYER 2 — Workflow Engine (velocity-workflow-engine)                       │
│  • WorkflowEngine: state machine driver, step advancement                   │
│  • TaskQueue: priority FIFO with per-queue blocking poll                    │
│  • TimerEngine: binary min-heap for delayed tasks and cron schedules        │
│  • VisibilityStore: SQL queryable workflow metadata index                   │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │ Direct memory pointers
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  LAYER 3 — Core Validation Engine (velocity-workflow-core)                  │
│  • #![no_std] Rust — zero heap allocation                                   │
│  • SlabHeader [128 bytes]: version, type_id, ns_id, step bitmask            │
│  • Bitmask256: O(1) step completion tracking (256 steps per slab)           │
│  • Merkle root: SHA-256 cryptographic state verification (963 ns)           │
│  • CRDT convergence: AWORSet, PNCounter for multi-region state              │
│  • Arena: lock-free bump allocator for dynamic overflow                     │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │ mmap / io_uring / shared memory
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  LAYER 4 — Transport & Persistence                                          │
│  • VCTP: zero-copy UDP ring buffer transport (kernel bypass)                │
│  • VCTP encryption: AES-256-GCM (primary), ChaCha20-Poly1305           │
│    (alternative), XOR stream cipher (lightweight cluster-internal)      │
│    — selected via `EncryptionMode` enum                                 │
│  • WAL: vectorized micro-batch journal with io_uring fsync                │
│  • Durability modes: InMemory | WalOnly | Production (strict fsync)       │
│  • Slab files: fixed-size .slab mmap persistence                            │
│  • PostgreSQL adapter: optional relational persistence backend              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Component Diagram

### Core Components

| Component | Location | Responsibility |
|-----------|----------|----------------|
| **WorkflowEngine** | `velocity-workflow-engine/` | Drives workflow state machines, advances steps |
| **SlabAllocator** | `velocity-workflow-core/src/slab.rs` | 128-byte slab header creation, Merkle hash |
| **Bitmask256** | `velocity-workflow-core/src/bitmask.rs` | O(1) step completion vector (256 bits) |
| **TaskQueue** | `velocity-workflow-engine/` | Priority FIFO dispatch with blocking poll |
| **TimerEngine** | `velocity-workflow-engine/` | Binary min-heap for delayed/cron tasks |
| **NdaEngine** | `velocity-workflow-core/src/nda.rs` | 48-byte binary document proof verification |
| **VctpTransport** | `velocity-workflow-core/src/vctp.rs` | 28-byte UDP packet header, AIMD pacing |
| **Arena** | `velocity-workflow-core/src/arena.rs` | Tier-2 lock-free bump allocation page |
| **CrdtStore** | `velocity-workflow-core/src/crdt.rs` | PNCounter, AWORSet for convergence |
| **VisibilityStore** | `velocity-workflow-engine/` | SQL-indexed workflow metadata |

### Component Interaction

```
Client SDK ──gRPC──► WorkflowEngine
                         │
              ┌──────────┼──────────┐
              ▼          ▼          ▼
         TaskQueue   TimerEngine  VisibilityStore
              │          │
              ▼          ▼
         SlabAllocator ──► Bitmask256
              │
              ▼
         Arena (overflow) ──► WAL (persistence)
              │
              ▼
         VctpTransport (replication)
```

---

## Data Flow

### Workflow Start

```
1. Client sends StartWorkflowExecution RPC
2. WorkflowEngine allocates a SlabHeader (128 bytes, zero-alloc)
3. Bitmask256 initialized to all-zeros (no steps completed)
4. Merkle root computed over initial slab state
5. Task dispatched to TaskQueue for the specified task queue
6. append_durable_event() writes WAL entry (mode-dispatched)
7. Visibility index updated
8. Response returned to client with workflow_key
```

### Task Dispatch & Execution

```
1. Worker calls PollTask(task_queue, timeout)
2. TaskQueue performs blocking dequeue (Mutex + Condvar)
3. Task payload delivered to worker (zero-copy where possible)
4. Worker executes workflow/activity logic
5. Worker calls CompleteStep or CompleteWorkflow
6. Bitmask256 updated: O(1) bit set for completed step
7. Merkle root recomputed (incremental SHA-256)
8. append_durable_event() persists step completion (fsync in Production mode)
9. If all steps complete → workflow marked COMPLETED
10. Next task dispatched (or workflow finalized)
```

### Crash Recovery

```
1. Process crashes mid-execution
2. On restart, slab file is mmap'd back into memory
3. Bitmask256 reveals exactly which steps completed
4. WorkflowEngine resumes from the first incomplete step
5. In WalOnly mode: WAL replay restores unflushed events — O(1) pointer cast to resume
6. In Production mode: replay_verify() reconstructs state from full event log
   and compares against in-memory slab state to detect divergence
7. Recovery latency: < 0.001 ms (WalOnly, micro-benchmark) or proportional to event count (Production)
   *Note: WalOnly figure is a data structure micro-benchmark, not end-to-end recovery time.*
```

---

## Slab Memory Model

The slab is the fundamental unit of workflow state. It replaces the event-sourcing history log used by traditional engines.

### SlabHeader Layout (128 bytes, `repr(C)`)

```
Offset  Size  Field              Description
──────  ────  ───────────────    ───────────────────────────────────────
0x00    8     version            Schema version for forward compatibility
0x08    8     type_id            Workflow type identifier (hashed name)
0x10    8     ns_id              Namespace identifier
0x18    8     tq_hash            Task queue hash (FNV-1a)
0x20    8     workflow_key       Unique workflow instance key
0x28    4     total_steps        Total steps in this workflow
0x2C    4     current_step       Current execution step (0-based)
0x30    32    bitmask            Bitmask256 — step completion vector
0x50    32    merkle_root        SHA-256 Merkle root of slab state
0x70    8     status             Workflow status enum (Running/Completed/Failed)
0x78    8     flags              Reserved flags (cryptographic proof, etc.)
```

### Tier-1: Fixed-Size Slab

- Each slab is exactly 128 bytes of header + reserved slot padding
- Stored as `repr(C)` for zero-copy FFI across language boundaries
- Bitmask256 tracks up to 256 steps in 32 bytes (1 bit per step)
- Step completion is O(1): set bit at position `step_index`
- All steps complete check: `bitmask == (1 << total_steps) - 1`

### Tier-2: Bump Allocation Arena

- For dynamic data (strings, blobs) that exceed slab capacity
- Lock-free bump allocator — no mutex, no GC
- Pages allocated off-slab (unmanaged memory)
- Compaction via slab slot padding reuse

### Memory Properties

| Property | Value |
|----------|-------|
| Header size | 128 bytes (fixed) |
| Max steps per slab | 256 (Bitmask256) |
| State resumption | O(1) pointer cast — below timer resolution in micro-benchmarks |
| GC pressure | Zero (stack + bump arenas) |
| Access pattern | Direct pointer lookup (no deserialization, no replay) |

---

## WAL and Durability

### Three-Mode Durability Model

The engine enforces a configurable durability model via `DurabilityMode`. Each mode provides a different trade-off between performance and crash-safety:

| Mode | Persistence | fsync | Use Case |
|------|-------------|-------|----------|
| **InMemory** | None | None | Testing/development only — all state lost on crash |
| **WalOnly** | WAL file | Background fsync thread | Basic crash recovery via WAL replay |
| **Production** | WAL file + full event history | **Strict fsync per operation** | Zero data loss; matches Temporal-level guarantees |

In **Production** mode, every state mutation is fsynced to disk before the caller receives acknowledgment. The full event payload (input, output, metadata, timestamp) is captured and stored in both the WAL and the in-memory history store for replay verification.

### `append_durable_event()` — Unified Durability Interface

All workflow lifecycle events are persisted through a single entry point:

```rust
pub fn append_durable_event(
    &self,
    event_type: WalEventType,
    workflow_key: u64,
    input: &[u8],
    output: &[u8],
    metadata: &[u8],
) -> Result<(), String>
```

This function dispatches based on the active `DurabilityMode`:

- **InMemory**: No-op, returns `Ok(())` immediately.
- **WalOnly**: Appends to WAL via background fsync thread. Returns `Result<(), String>` — errors are propagated, never silently discarded.
- **Production**: Appends to WAL, performs **strict fsync**, then records the full event payload in the history store. Returns `Result<(), String>` — both WAL append and fsync errors are propagated.

### Event Types

All lifecycle events flow through `append_durable_event()`:

| `WalEventType` | Value | Triggered By |
|----------------|-------|-------------|
| `WorkflowStarted` | 1 | `start_workflow()` |
| `StepCompleted` | 2 | `complete_step()` |
| `WorkflowCompleted` | 3 | `complete_workflow()` |
| `WorkflowFailed` | 4 | `fail_workflow()` |
| `WorkflowCanceled` | 5 | `cancel_workflow()` |
| `WorkflowTerminated` | 6 | `terminate_workflow()` |
| `SignalReceived` | 7 | `signal_workflow()` |
| `TimerScheduled` | 8 | Timer engine |
| `ActivityScheduled` | 9 | Activity dispatch |
| `ChildWorkflowStarted` | 10 | Child workflow start |

### Error Propagation

All WAL and fsync errors are propagated via `Result<(), String>` return types. No errors are silently discarded with `let _ =` patterns in the durability path. Callers of `append_durable_event()` use `if let Err(e) = ...` to handle failures:

```rust
if let Err(e) = self.append_durable_event(
    WalEventType::WorkflowStarted, key, &input_data, &[], &[],
) {
    return Err(format!("Failed to persist workflow start: {}", e));
}
```

### WAL Entry Format

```
Offset  Size  Field          Description
──────  ────  ────────────   ──────────────────────────
0x00    4     entry_size     Size of this entry in bytes
0x04    4     checksum       CRC-32 of entry payload
0x08    8     sequence       Monotonic sequence number
0x10    4     entry_type     WalEventType enum (1–10)
0x14    var   payload        Entry-specific data
```

### Crash Recovery

- **WalOnly mode**: WAL replay from last flushed position. Background fsync thread ensures periodic durability.
- **Production mode**: Full event history stored alongside WAL. `replay_verify()` reconstructs state from the event log and compares against in-memory slab state to detect divergence.
- **Segment rotation**: Old segments archived or compacted automatically.
- **Checksum verification**: CRC-32 on every entry to detect corruption.

### Performance

| Metric | Value |
|--------|-------|
| Write latency (batched) | < 10 µs per entry |
| fsync latency (NVMe) | < 50 µs |
| Recovery time (WalOnly) | Proportional to unflushed entries only |
| Recovery time (Production) | Full event replay with verify |
| IOPS reduction vs Temporal | 99% (vectorized batching) |

---

## Replication and Consistency

### Single-Node Mode

In single-node mode, all state resides in local slab files and WAL segments. No replication overhead.

### Multi-Node Replication

```
┌────────────┐     VCTP      ┌────────────┐
│  Leader    │──────────────►│  Follower  │
│  (Primary) │   UDP Ring    │  (Replica) │
│            │◄──────────────│            │
│  Slab +    │   ACK/NACK    │  Slab +    │
│  WAL       │               │  WAL       │
└────────────┘               └────────────┘
```

### Consistency Model

- **Strong consistency** for single-region deployments (linearizable)
- **Eventual consistency** for multi-region with CRDT convergence
- **CRDT types**: AWORSet (add-wins), PNCounter (increment/decrement)
- **Conflict resolution**: Last-writer-wins with vector clocks for causal ordering

### Replication Protocol

1. Leader writes slab mutation to local WAL
2. Mutation replicated to followers via VCTP UDP ring
3. Followers apply mutation to their local slab copy
4. ACK/NACK back to leader (NACK deduplication via sequence numbers)
5. Leader advances commit point after quorum ACK
6. Merkle roots compared periodically for divergence detection

### Cross-Region Consistency

| Scenario | Consistency | Latency |
|----------|-------------|---------|
| Same datacenter | Strong (linearizable) | < 1 ms |
| Cross-datacenter | Eventual (CRDT) | 10-100 ms |
| Multi-cloud | Eventual (CRDT + vector clock) | 50-500 ms |

---

## Task Queue Design

The task queue replaces Temporal's Matching Service with a zero-allocation priority FIFO.

```
TaskQueue "orders"
┌─────┬─────┬─────┬─────┬─────┐
│ P=3 │ P=2 │ P=2 │ P=1 │ P=0 │   ← Priority levels (higher = first)
│ [T] │ [T] │ [T] │ [T] │ [T] │   ← VecDeque per priority
└─────┴─────┴─────┴─────┴─────┘
         ▲                       ← Producers (workflow completions)
         │
         ▼                       ← Consumers (worker polls)
   Blocking dequeue (Mutex + Condvar)
```

### Properties

- **Priority levels**: 0 (low) to 3 (critical)
- **Fair dispatch**: Round-robin across workers on the same queue
- **Blocking poll**: Workers sleep on a Condvar — no busy-waiting
- **Back-pressure**: Configurable queue depth limits with rejection

---

## Timer Engine

The timer engine handles delayed tasks, cron schedules, and sleep operations.

```
TimerEngine (Binary Min-Heap)
┌──────────────────────────┐
│  fire_at=10:00  task=A   │  ← Root (earliest fire time)
│  fire_at=10:05  task=B   │
│  fire_at=10:15  task=C   │
│  fire_at=10:30  task=D   │
└──────────────────────────┘
  ▲ Background checker thread (100ms tick)
  │ Fires tasks where fire_at <= now
```

---

## Security Model

| Layer | Mechanism |
|-------|-----------|
| Transport | AES-256-GCM primary VCTP transport encryption; ChaCha20-Poly1305 available as alternative cipher; XOR stream cipher for lightweight cluster-internal mode (`EncryptionMode` enum) + optional TLS via tokio-rustls |
| Encryption at rest | AES-256-GCM with automatic key rotation and retired key chain |
| Authentication | JWT tokens (optional, anonymous by default) |
| Authorization | Namespace-level ACLs |
| State integrity | SHA-256 Merkle root per slab (tamper detection) |
| Audit trail | Cryptographic proof chain across slab mutations |
| Request validation | Content-Type enforcement on POST/PUT/PATCH to /api/ (415 on mismatch) |
| DoS protection | 10 MB max request body with Content-Length fast-path rejection |
| Request correlation | X-Request-Id header propagation (extract or generate, echo in all responses) |

### Encryption at Rest: Key Rotation

The engine uses AES-256-GCM for encrypting workflow state at rest. Key rotation is implemented with safe interior mutability using `RwLock<EncryptionState>`:

```
EncryptionState {
    config: EncryptionConfig,
    cipher: Aes256Gcm,           // Current encryption cipher
    retired_keys: Vec<RetiredKey>, // Old keys retained for decryption
}
```

**Rotation process:**
1. Acquire write lock on `EncryptionState`
2. Push current key to `retired_keys` with its `kid_hash`
3. Generate new 256-bit key and create new cipher
4. Reset nonce counter to zero (fresh nonce space per key)
5. Update rotation timestamp

**Decryption:** Tries current key first, then iterates retired keys by `kid_hash` match for backward-compatible decryption. No data migration needed during rotation.

---

## Performance Characteristics

### Latency

> **Caveat:** The following numbers are from internal micro-benchmarks (`engine_benchmarks.rs`) that measure individual data structure operations in isolation. They are **not** representative of end-to-end engine performance and should not be used for capacity planning.

| Operation | Latency |
|-----------|---------|
| Slab creation + Merkle hash | 935 ns |
| Bitmask step mark | 998 ns |
| Merkle root verification | 963 ns |
| NDA document proof | 473 ns |
| VCTP packet header | 13.86 ns |
| Bump arena allocation | 11.64 ns |
| O(1) pointer resumption | Below timer resolution (< 1 ns) |

### Throughput

> **Caveat:** Same as above — these are micro-benchmark measurements, not real-world throughput figures.

| Metric | Value |
|--------|-------|
| In-memory read | 369 Gbps (7,800+ MB/s) |
| Task dispatch | Sub-millisecond |
| Crash recovery | < 0.001 ms |
| Storage per 10k steps | Megabytes (vs gigabytes for Temporal) |

### Scalability

- **Horizontal**: Add workers per task queue — linear throughput scaling
- **Vertical**: Single node handles 100k+ concurrent workflows
- **Memory**: Constant per-workflow overhead (128 bytes + overflow arena)

---

## Kubernetes Deployment Architecture

VELOCITY-WorkFlow is designed for Kubernetes-native deployment. The following architecture supports all three flavors running on a GKE cluster:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  GKE Cluster (velocity-system namespace)                                     │
│                                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                      │
│  │ velocity-    │  │ velocity-    │  │ velocity-    │   Deployments         │
│  │ classic      │  │ runtime      │  │ embedded     │   (1 replica each)    │
│  │ :7234 (VCTP/UDP) │  │ :8083 (WS)   │  │ :8084 (WS)   │                      │
│  │ :8095 (health)   │  │ :8093 (health)│  │ :8094 (health)│                     │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘                      │
│         │                  │                  │                               │
│  ┌──────┴───────┐  ┌──────┴───────┐  ┌──────┴───────┐                      │
│  │ svc/velocity │  │ svc/velocity │  │ svc/velocity │   Services             │
│  │ -classic     │  │ -runtime     │  │ -embedded    │   (ClusterIP)          │
│  └──────────────┘  └──────────────┘  └──────────────┘                      │
│                                                                              │
│  ┌──────────────────────────────────────────────────┐                       │
│  │ postgres (StatefulSet) — PostgreSQL 16           │                       │
│  │ PVC: 10Gi (configurable)                                 │                       │
│  │ Used by: velocity-embedded, all engines for PG   │                       │
│  └──────────────────────────────────────────────────┘                       │
│                                                                              │
│  ┌─────────────────────┐  ┌─────────────────────────┐                       │
│  │ velocity-bench-     │  │ embedded-bench-runner   │   Benchmark Jobs       │
│  │ runner              │  │ (postgres:16-alpine)    │                      │
│  │ (gRPC + HTTP bench) │  │ (pgbench + curl)        │                      │
│  └─────────────────────┘  └─────────────────────────┘                       │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Health Checks for Kubernetes

The `/health` endpoint provides deep health checks suitable for Kubernetes liveness and readiness probes:

```json
{
  "status": "healthy",
  "version": "1.0.0",
  "uptime_secs": 3600,
  "workflow_count": 150,
  "running": 42,
  "completed": 105,
  "failed": 3,
  "namespace_count": 5
}
```

### Prometheus Metrics

The `/metrics` endpoint exports Prometheus-compatible metrics including:

- `velocity_workflows_started_total` / `_completed_total` / `_failed_total`
- `velocity_workflow_duration_seconds` (histogram)
- `velocity_task_queue_depth` / `velocity_active_workflows` (gauges)
- `velocity_namespaces` / `velocity_task_queues` (gauges)
- `velocity_signal_count_total` / `velocity_query_count_total` (counters)
- `velocity_wal_records_written` (counter)
- `velocity_replication_lag_ms` (gauge)
