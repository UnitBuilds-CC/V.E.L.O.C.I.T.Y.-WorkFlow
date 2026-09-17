# V.E.L.O.C.I.T.Y.-WorkFlow

[![CI](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/ci.yml)
[![Benchmark](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/benchmark.yml/badge.svg)](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/benchmark.yml)
[![E2E](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/e2e.yml/badge.svg)](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions/workflows/e2e.yml)
[![Release](https://img.shields.io/github/v/release/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow)](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/releases)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

**V.E.L.O.C.I.T.Y.-WorkFlow** is a durable execution engine and state machine runtime designed as a drop-in replacement for Temporal, Restate, and DBOS. The core engine is written in Rust with a zero-allocation slab allocator; C# Roslyn source generators provide compile-time workflow transpilation; and 7 language SDKs connect over gRPC or HTTP.

---

## Key Features

- **Three deployment flavors** — Server (VCTP/WAL, replaces Temporal), Binary (NMCP/shmem+WS, replaces Restate), Embedded (PostgreSQL/SERIALIZABLE, replaces DBOS)
- **Zero-allocation core** — `repr(C)` slab allocator, O(1) bitmask delta tracking, zero-allocation Rust core crate
- **Production durability** — Three-mode WAL (InMemory/WalOnly/Production), strict fsync per operation, all errors propagated via `Result<(), String>`
- **7 language SDKs** — TypeScript, Python, Go, Java, Rust, PHP, Ruby — all connecting via gRPC to the same server
- **~4 ms p50 hot-path latency** — Echo/cold-start operations at ~4 ms p50 / ~7 ms p99 in full-durability Docker benchmarks (WAL fsync per step); sub-4 ms p99 is achievable only at very low concurrency. See [comprehensive benchmarks](bench/bench-suite/bench_results/comprehensive_bench.md).
- **~15 MB memory footprint** — Rust binary uses ~15 MB containerized (Docker), ~5 MB bare-metal (GCE). 22x less than Temporal (~330 MB), 18x less than Restate (~270 MB), 4.5x less than DBOS (~68 MB)
- **Roslyn source generators** — C# workflows compile directly via `[DurableWorkflow]` attribute with determinism analysis at build time
- **Automatic migration** — `temporal2velocity` CLI transpiles Temporal TypeScript/C# workflows; `velocity-migrate` converts between SDK flavors
- **No external database required** — Core engine persists to memory-mapped `.slab` files with cryptographic SHA-256 Merkle proofs

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│  LANGUAGE SDKs (TypeScript, Python, Go, Java, Rust, PHP, Ruby)     │
│  Connect via VCTP/UDP or gRPC (BenchmarkService proto for benchmarks) or NMCP (Binary)       │
└──────────────────────────────────┬──────────────────────────────────┘
                                   │ gRPC / HTTP
                                   ▼
┌─────────────────────────────────────────────────────────────────────┐
│  VELOCITY SERVER (binary: velocity-server)                          │
│  Production server wrapping WorkflowEngine with gRPC/HTTP API      │
│  • BenchmarkService (38 RPCs)  • Namespace registry                │
│  • Task queue dispatch         • Timer engine                      │
│  • Prometheus /metrics         • Health checks                     │
└──────────────────────────────────┬──────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────┐
│  WORKFLOW ENGINE (velocity-workflow-engine)                         │
│  • Task queue, timer engine, 3-mode WAL (InMemory/WalOnly/Production)│
│  • AES-256-GCM encryption with key rotation (RwLock<EncryptionState>)│
│  • Slab allocator, history store, saga orchestrator                 │
│  • Batch executor, heartbeat tracker, replay engine, worker versioning│
└──────────────────────────────────┬──────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────┐
│  CORE ENGINE (velocity-workflow-core, #![no_std])                   │
│  • 128-byte SlabHeader with SHA-256 Merkle root                    │
│  • Bitmask256 O(1) step completion vector                          │
│  • CRDT convergence (AWORSet, PNCounter) for multi-region          │
│  • 48-byte NDA binary document schema                              │
│  • Lock-free bump allocation arena                                 │
│  • VCTP zero-copy UDP packet header with AIMD pacing               │
│  • C-ABI FFI exports for cross-language embedding                  │
└─────────────────────────────────────────────────────────────────────┘
```

### Three Flavors

| Flavor | Replaces | Protocol | Crate / Package | Status |
|--------|----------|----------|-----------------|--------|
| **Velocity Server** | Temporal | VCTP (zero-copy UDP) + WAL | `velocity-server` (Rust), `@velocity-workflow/server` (TS) | Benchmarked |
| **Velocity Binary** | Restate | NMCP (shmem + WebSocket) + WAL | `velocity-classic-server` (Rust), `@velocity-workflow/binary` (TS) | Benchmarked |
| **Velocity Embedded** | DBOS | PostgreSQL (SERIALIZABLE) | `velocity-embedded` (Rust), `@velocity-workflow/embedded` (TS) | Complete |

All three flavors share the same `velocity-workflow-engine` core. For local development, the `velocity-dev-server` (binary: `velocity-dev`) provides a zero-setup in-memory experience with HTTP API, gRPC, and web UI.

---

## Quick Start

### Development Server (local, in-memory)

```bash
# Start the dev server (in-memory engine, HTTP + gRPC, no dependencies)
cargo run --release -p velocity-dev-server -- --port 7233 --grpc-port 7234

# The dev server is ready when it prints "Listening on ..."
# HTTP API:  http://localhost:7233
# gRPC API:  http://localhost:7234
```

### Production Server (WAL, encryption, slab persistence)

```bash
# Start the production server (real WorkflowEngine)
cargo run --release -p velocity-workflow-server -- --ip 0.0.0.0 --vctp-port 7234

# Production features: WAL persistence, AES-256-GCM encryption,
# slab allocator, Merkle root verification, Prometheus /metrics
```

### Installation (v1.0.0)

**Docker (published image):**
```bash
# Pull the pre-built .NET server image (Rust engine + .NET gRPC/HTTP wrapper)
docker pull unitbuilds/velocity-workflow:1.0.0
docker run -p 5000:5000 -p 50051:50051 -p 50052:50052 unitbuilds/velocity-workflow:1.0.0
# Ports: 5000 (HTTP API), 50051 (gRPC), 50052 (gRPC+TLS)

# Or build from source
docker build -t velocity-server:latest -f server/docker/Dockerfile .
```

**Helm (Kubernetes):**
```bash
# From the published chart repository (recommended)
helm repo add velocity https://unitbuilds-cc.github.io/V.E.L.O.C.I.T.Y.-WorkFlow
helm repo update
helm install velocity velocity/velocity \
    --set postgresql.auth.password=<your-password> \
    --namespace velocity-system --create-namespace

# Or from a local checkout
helm install velocity infra/deploy/helm/velocity/ \
    --set postgresql.auth.password=<your-password> \
    --namespace velocity-system --create-namespace
```

**npm (TypeScript SDK):** *(pending publish — install from source until live)*
```bash
npm install @velocity-workflow/sdk
```

**PyPI (Python SDK):**
```bash
pip install velocity-workflow
```

**Maven (Java SDK):** *(pending publish — install from source until live)*
```xml
<dependency>
  <groupId>io.github.unitbuilds-cc</groupId>
  <artifactId>velocity-sdk-java</artifactId>
  <version>1.0.0</version>
</dependency>
```

**Go:** *(submodule version tag pending — `go get` from source)*
```bash
go get github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go
```

**Cargo (Rust SDK):**
```bash
cargo add velocity-sdk
```

> The published crates are `velocity-sdk`, `velocity-workflow-core`, and `velocity-workflow-engine` (all v1.0.0). The server binaries are distributed via Docker Hub and [GitHub Releases](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/releases/tag/v1.0.0), not `cargo install`.

**Pre-built binaries:** Download from [GitHub Releases](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/releases/tag/v1.0.0) for Linux, macOS, and Windows (amd64 + arm64).

### Using an SDK

**TypeScript:**
```typescript
import { Client } from '@velocity-workflow/sdk';

const client = new Client({ address: 'localhost:7234' });
const handle = await client.startWorkflow({
  workflowId: 'wf-1',
  workflowType: 'myWorkflow',
  taskQueue: 'default',
  input: { name: 'world' },
});
const result = await handle.result();
```

**Python:**
```python
from velocity import Client, ClientOptions, WorkflowOptions

client = Client(ClientOptions(host_port="localhost:7234"))
handle = client.start_workflow(WorkflowOptions(
    workflow_id="wf-1", workflow_type="my_workflow",
    task_queue="default", input_data={"name": "world"},
))
result = handle.result()
```

**Go:**
```go
import velocity "github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go"

client, _ := velocity.NewClient(velocity.ClientOptions{HostPort: "localhost:7234"})
result, err := client.Execute(ctx, velocity.WorkflowOptions{
    WorkflowID: "wf-1", WorkflowType: "myWorkflow",
    TaskQueue: "default", Input: data,
})
```

---

## SDKs

Seven language SDKs connect to the Velocity server over gRPC. Each SDK provides workflow client, worker, signal, and query capabilities.

| Language | Package | Install | Registry status |
|----------|---------|---------|-----------------|
| **Python** | `velocity-workflow` | `pip install velocity-workflow` | ✅ Live on PyPI (v1.0.0) |
| **Rust** | `velocity-sdk` | `cargo add velocity-sdk` | ✅ Live on crates.io (v1.0.0) |
| **TypeScript** | `@velocity-workflow/sdk` | `npm install @velocity-workflow/sdk` | ⏳ Pending npm publish |
| **Go** | `github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go` | `go get github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go` | ⏳ Source (submodule tag pending) |
| **Java** | `io.github.unitbuilds-cc:velocity-sdk-java` | Maven dependency | ⏳ Pending Maven Central |
| **PHP** | `velocity/workflow-sdk` | `composer require velocity/workflow-sdk` | ⏳ Pending Packagist |
| **Ruby** | `velocity_sdk` | `gem install velocity_sdk` | ⏳ Pending RubyGems |

> **Registry status** reflects what is actually installable today. ⏳ items are built and released (source + [GitHub Releases](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/releases/tag/v1.0.0)) but not yet published to their package registry; install from source until then.

### Flavor-Specific SDKs

Additional SDK packages for specific flavor compatibility layers:

| Package | Flavor | Language |
|---------|--------|----------|
| `@velocity-workflow/classic` | Classic (Temporal-compatible) | TypeScript |
| `@velocity-workflow/runtime` | Runtime (Restate-compatible) | TypeScript |
| `@velocity-workflow/embedded` | Embedded (DBOS-compatible) | TypeScript |
| `velocity-runtime` | Runtime (Restate-compatible) | Python 3.10+ |

### Worker Examples

Each SDK ships with ready-to-run worker examples:

| Language | Example | Path |
|----------|---------|------|
| TypeScript | `simple-worker.ts` | `shared/sdk/typescript/examples/simple-worker.ts` |
| Python | `simple_worker.py` | `sdk/python/examples/simple_worker.py` |
| Go | `simple_worker.go` | `shared/sdk/go/examples/simple_worker.go` |
| Java | `SimpleWorker.java` | `server/sdk-java/src/main/java/io/velocity/examples/SimpleWorker.java` |
| Rust | `simple_worker.rs` | `shared/sdk/rust/examples/simple_worker.rs` |
| PHP | `simple_worker.php` | `shared/sdk/php/examples/simple_worker.php` |
| Ruby | `simple_worker.rb` | `shared/sdk/ruby/examples/simple_worker.rb` |

---

## Benchmark Results

### Cloud Benchmark — August 2026 (GCE Production Server)

Measured on **6 dedicated GCE VMs** (e2-standard-4, 4 vCPU, 16GB RAM, us-east1-b, Debian 12) using the **production server** (`velocity-server`) with WAL persistence, AES-256-GCM encryption, and slab allocator. Both Velocity Server and Binary were benchmarked through identical paths.

#### Velocity Server vs Binary — p99 Latency

| Workload | Classic p99 | Runtime p99 | Delta | Runtime Memory |
|:---|---:|---:|---:|---:|
| simple_workflow | 3,701 µs | 3,188 µs | **-14%** | 5.1 MB |
| signal_storm | 4,158 µs | 3,037 µs | **-27%** | 5.1 MB |
| cold_start | 4,534 µs | 4,050 µs | **-11%** | 5.2 MB |

**Key findings:**
- Velocity Binary is **14–27% faster** than Server across all workloads on production hardware
- Memory footprint is **5.1 MB** — suitable for edge and container-constrained environments
- The production engine uses 5-second long-poll for `PollWorkflowTask` (by design for real workflows), making single-client ops/sec artificially low — **p99 latency is the meaningful metric**
- Real-world throughput with concurrent clients is significantly higher than single-client measurements

### Comprehensive Benchmark — 6 Engines, Full Durability (August 2026)

All 6 engines ran with **full synchronous persistence** (WAL fsync per step for Velocity, PostgreSQL synchronous commit for Temporal/DBOS, durable journal fsync for Restate). 30 iterations per workload, 7 workloads, 0% error rate across 126 service-workload combinations. Docker Desktop, Windows 11, 2 CPU / 2 GB RAM per container.

#### Velocity Server vs Temporal

| Workload | Velocity ops/s | Temporal ops/s | Throughput Δ | Velocity p50 | Temporal p50 |
|:---|---:|---:|---:|---:|---:|
| simple_workflow | 59.7 | 1.9 | **31.6x** | 16.0 ms | 304.3 ms |
| cold_start | 221.5 | 18.4 | **12.0x** | 4.4 ms | 53.4 ms |
| echo | 230.3 | 16.7 | **13.8x** | 4.1 ms | 53.5 ms |
| multi_step | 7.8 | 0.1 | **74.3x** | 126.1 ms | 9,075 ms |
| signal_storm | 15.0 | 0.7 | **22.0x** | 66.4 ms | 948.9 ms |
| durable_promise | 173.4 | 18.8 | **9.2x** | 5.5 ms | 52.2 ms |
| concurrent | 62.6 | 16.2 | **3.9x** | 15.6 ms | 57.9 ms |

**Geometric mean: ~17x throughput advantage, ~17x latency advantage.**
Memory: Velocity ~15 MB vs Temporal ~330 MB (22x less). Storage: Velocity WAL 0.4 MB vs Temporal PG 28.7 MB (72x less).

#### Velocity Classic vs Restate

| Workload | Velocity ops/s | Restate ops/s | Winner |
|:---|---:|---:|:---|
| simple_workflow | 56.4 | 33.7 | **Velocity 1.7x** |
| cold_start | 208.5 | 115.1 | **Velocity 1.8x** |
| echo | 211.7 | 120.9 | **Velocity 1.8x** |
| multi_step | 7.7 | 82.0 | Restate 10.7x |
| signal_storm | 14.4 | 83.3 | Restate 5.8x |
| durable_promise | 167.2 | 118.4 | **Velocity 1.4x** |
| concurrent | 55.1 | 125.6 | Restate 2.3x |

Velocity wins on simple/fast workloads; Restate's virtual object batching excels on multi-step/signal/concurrent patterns. Memory: Velocity ~15 MB vs Restate ~270 MB (18x less).

#### Velocity Embedded vs DBOS

| Workload | Velocity ops/s | DBOS ops/s | Throughput Δ |
|:---|---:|---:|:---|
| simple_workflow | 66.5 | 20.3 | **3.3x** |
| cold_start | 330.7 | 100.0 | **3.3x** |
| echo | 319.6 | 152.2 | **2.1x** |
| multi_step | 9.2 | 2.8 | **3.3x** |
| signal_storm | 16.9 | 5.5 | **3.1x** |
| durable_promise | 228.3 | 72.9 | **3.1x** |
| concurrent | 66.3 | 96.3 | DBOS 1.5x |

**Geometric mean: ~2.4x throughput advantage.** Memory: Velocity ~15 MB vs DBOS ~68 MB (4.5x less).

Full results: [`bench/bench-suite/bench_results/comprehensive_bench.md`](bench/bench-suite/bench_results/comprehensive_bench.md)

---

## Production Readiness — Verified September 2026

All three deployment flavors have been hardened and verified through comprehensive testing.

### Test Results

| Test Suite | Result | Details |
|:-----------|:-------|:--------|
| **Engine unit tests** | 3,014 passed | Full workspace: 61 suites, 0 failures |
| **Chaos load tests** | 12/12 passed | Network partition, resource exhaustion, pool capacity |
| **Bootstrap tests** | 49 passed | Server startup, configuration, health probes |
| **Auth E2E tests** | 35 passed | HMAC-SHA256, JWT, RBAC, forged signature rejection |
| **Penetration tests** | 30/30 passed | Auth bypass, JWT, RBAC, REST, rate limiting, transport, DoS |
| **VCTP enforcement** | 46/46 passed | Auth, rate limiting, circuit breaker, constant-time compares |
| **SDK gRPC e2e** | 10/10 passed | Auth, TLS, brute-force throttle |
| **Chaos engineering** | 6/6 phases survived | PG I/O stall, network partition, burst recovery, PG kill |
| **Soak test** | 306,347 workflows | 5-minute sustained load, 0 failures, 1,021 wf/sec avg |
| **DR failover** | PASS | 5,000 workflows at 1,293 wf/s, PG killed, recovered in 1s |
| **K8s integration** | All checks passed | Pods, services, health (HTTP+TLS), metrics, REST API, batch |
| **K8s chaos** | 5/5 scenarios passed | Pod kill, PG kill, scale 1→3, rolling restart, scale down |
| **Supply chain** | 0 advisories | `cargo audit` over 429 locked dependencies |

### Docker Image Hardening

- **Non-root**: runs as `velocity` user (uid=999)
- **Self-signed TLS**: auto-generated at build time via OpenSSL (PFX cert for Kestrel)
- **Health check**: `/health` endpoint on HTTP port, Docker `HEALTHCHECK` directive
- **Three endpoints**: HTTP :5000, gRPC :50051, gRPC+TLS :50052

### Data-Plane Security

Every remote-reachable transport enforces authentication with constant-time comparisons:

| Transport | Auth | Rate Limiting | Audit Events |
|:----------|:-----|:--------------|:-------------|
| **gRPC** | API keys + JWT HS256 | Per-credential token bucket | `grpc_auth_denied`, `grpc_auth_rate_limited` |
| **VCTP/UDP** | API keys + JWT HS256 | Per-client-address token bucket | `vctp_auth_denied` |
| **NMCP WebSocket** | API keys | — | `nmcp_ws_auth_denied` |
| **Dev-server HTTP** | Bearer token (all routes except `/health`) | — | — |
| **.NET admin UI** | JWT on `/api/*` | — | — |
| **Health/metrics HTTP** | Optional `--metrics-token` or full auth | Rate-limited | Audit events when enabled |

**Quick start — hardened server:**
```bash
cargo run --release -p velocity-workflow-server -- \
  --api-keys "prod-key-1,prod-key-2" \
  --jwt-secret "your-hs256-secret" \
  --tls-cert /certs/server.crt --tls-key /certs/server.key \
  --rate-limit-burst 100 --rate-limit-refill 10.0 \
  --audit-enabled --metrics-token "prometheus-token"
```

See [docs/user_guide.md §18](docs/user_guide.md#18-security-hardening) for the full security reference.

### Kubernetes Deployment

Verified on **kind** (Kubernetes v1.36.1) with full Helm chart deployment:
- PostgreSQL StatefulSet with persistent volume
- Server Deployment with liveness/readiness/startup probes
- ClusterIP Service exposing all endpoints
- Pod kill recovery in 5s, PG kill recovery with zero server downtime
- Rolling restart with zero-downtime (3 replicas)
- Scale 1→3→1 with all pods healthy throughout

---

## Architecture Comparison: Velocity vs Temporal

| Aspect | Temporal | VELOCITY-WorkFlow |
|:---|:---|:---|
| **Resumption** | O(N) event replay from history | In-memory state with bitmask delta tracking |
| **Persistence** | Append-only event log (Cassandra/PostgreSQL/MySQL) | `.slab` mmap files with SHA-256 Merkle proofs |
| **Crash Recovery** | Replays event history to reconstruct state | Direct memory-mapped file restore |
| **State Representation** | JSON/Protobuf DTOs on managed heap | `repr(C)` unmanaged slabs (zero-allocation) |
| **Non-Determinism Detection** | Runtime errors in production | Compile-time (Roslyn analyzer build errors) |
| **Cluster Topology** | 4 services (Frontend, History, Matching, Worker) | Single binary or embedded in-process |
| **Backing Database** | Required (Cassandra / PostgreSQL / MySQL) | Zero external DB (`.slab` mmap files) |
| **Local Dev Setup** | Docker Compose + CLI server containers | `cargo run -p velocity-dev-server` (no containers) |
| **Memory Footprint** | ~330 MB (server + worker) | ~15 MB containerized, ~5 MB bare-metal |

---

## C# / .NET Integration

The .NET side of the project provides Roslyn source generators and native interop:

| Project | Target | Description |
|---------|--------|-------------|
| `Velocity.Workflow.Core` | net10.0 | C# structs (`DurableSlabHeader`, `NdaHeader`, `VctpPacketHeader`) with P/Invoke to native Rust via `NativeBridge` |
| `Velocity.Workflow.Generators` | netstandard2.0 | Roslyn incremental source generator — `[DurableWorkflow]` attribute auto-generates state machine runners; `DeterminismAnalyzer` flags non-deterministic API calls at build time |
| `Velocity.Workflow.Server` | net10.0 | C# gRPC+HTTP admin server wrapping the Rust engine via P/Invoke; serves REST API, SSE events, gRPC (WorkflowGrpcService, AdminGrpcService), JWT auth, Prometheus metrics, and TLS on :50052 |

```csharp
using Velocity.Workflow.Core;

[DurableWorkflow(SlabSize = 4096)]
public async Task RunAsync(string orderId, decimal amount)
{
    // Roslyn source generator auto-generates the state machine.
    // Each await becomes a deterministic, retriable slab step.
    await ChargeCardStepAsync(orderId, amount);
    await SendReceiptStepAsync(orderId);
}
```

---

## Migration Tooling

### temporal2velocity (C# CLI)

Transpile Temporal TypeScript/C# workflows and hydrate active event histories:

```bash
# Transpile a Temporal workflow source file
dotnet run --project tools/temporal2velocity -- --src ./MyTemporalWorkflow.ts

# Hydrate active Temporal JSON event history into .slab headers
dotnet run --project tools/temporal2velocity -- --hydrate 1001 25
```

### velocity-migrate (TypeScript CLI)

Convert workflows between Velocity SDK flavors:

```bash
npx @velocity-workflow/migration-toolkit --from temporal --to classic ./workflows/
```

---

## Repository Structure

```
.
├── Velocity.Workflow.slnx                # .NET 10.0 solution (C# core, generators, server, tests)
│
│  ── Rust Crates (Cargo workspace) ──
├── shared/velocity-workflow-core/        # Slab engine, C-ABI FFI, SHA-256 Merkle root
├── shared/velocity-workflow-engine/      # Production engine: WAL, timers, sagas, encryption, task queue
├── server/server/velocity-workflow-server/ # Production gRPC server (binary: velocity-server)
├── binary/dev-server/                    # Dev server, in-memory engine (binary: velocity-dev)
├── shared/velocity-workflow-daemon/      # CLI management tool (binary: velocity)
├── binary/bench/                         # Benchmark harness (velocity-bench, temporal-bridge, velocity-bench-http)
├── binary/server/classic/                # Classic flavor library (Temporal-compatible)
├── embedded/server/embedded/             # Embedded flavor library (DBOS-compatible, Postgres adapter)
├── velocity-test-framework/              # Test framework for workflow unit testing
│
│  ── Language SDKs ──
├── shared/sdk/                           # Shared SDK code (go, java, php, python, ruby, rust, typescript)
├── server/
│   ├── sdk-typescript/                   # @velocity-workflow/sdk (gRPC client)
│   ├── sdk-python/                       # velocity-workflow (gRPC client)
│   ├── sdk-go/                           # github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go
│   ├── sdk-java/                         # io.github.unitbuilds-cc:velocity-sdk-java (Maven)
│   └── velocity-workflow-server/         # Production gRPC server
│
│  ── Flavor-Specific SDKs ──
├── binary/ts-client/                     # @velocity-workflow/classic (Temporal-compatible TS)
├── embedded/ts-client/                   # @velocity-workflow/embedded (DBOS-compatible TS)
├── server/runtime-python/                # velocity-runtime (Restate-compatible Python)
├── server/runtime-typescript/            # @velocity-workflow/runtime (Restate-compatible TS)
│
│  ── Migration & Tooling ──
├── infra/migration-toolkit/              # @velocity-workflow/migration-toolkit (CLI: velocity-migrate)
├── infra/tools/temporal2velocity/        # C# CLI: transpile Temporal workflows + hydrate histories
│
│  ── Infrastructure ──
├── shared/proto/velocity/v1/             # Protobuf definitions (10 .proto files, BenchmarkService)
├── infra/deploy/                         # Dockerfiles, Helm chart, K8s manifests, Kustomize, operator
├── infra/migrations/                     # PostgreSQL schema migrations
├── bench/                                # Benchmark suites (cloud, OMES, prod, head-to-head)
│
│  ── .NET Projects ──
├── server/net/Velocity.Workflow.Core/    # C# blittable structs, NativeBridge P/Invoke
├── server/net/Velocity.Workflow.Generators/ # Roslyn incremental source generators
├── server/net/Velocity.Workflow.Server/  # C# server
├── server/net/tests/                     # Unit tests (Core, Generators, transpiler)
│
│  ── Documentation ──
└── docs/                                 # Documentation (guides, references, runbooks)
```

---

## Deployment

### Docker

```bash
# .NET server (Rust engine + gRPC/HTTP/TLS wrapper)
docker build -t velocity-server:latest -f server/docker/Dockerfile .
docker run -p 5000:5000 -p 50051:50051 -p 50052:50052 velocity-server:latest

# Dev server (Rust, in-memory, no dependencies)
docker build -t velocity-dev -f infra/deploy/Dockerfile.dev-server .
docker run -p 7233:7233 -p 7234:7234 velocity-dev

# Docker Compose (server + PostgreSQL + Prometheus + Grafana)
docker compose up -d
```

### Kubernetes

Full Helm chart, Kustomize overlays (dev/staging/production/HA/multi-region), and a Kubernetes operator are provided in `infra/deploy/`:

```bash
# Helm
helm install velocity infra/deploy/helm/velocity/

# Kustomize
kubectl apply -k infra/deploy/kustomize/overlays/production/

# Operator
kubectl apply -f infra/deploy/operator/crd.yaml
kubectl apply -f infra/deploy/operator/deployment.yaml
```

### Cloud Benchmarks

Run reproducible benchmarks on dedicated GCE VMs:

```bash
# Orchestrate 6 VMs (one per engine)
python cloud-bench/cloud_master.sh setup    # Install Rust, build on all VMs
python cloud-bench/cloud_master.sh bench    # Run all benchmarks
python cloud-bench/cloud_master.sh collect  # Gather results
```

---

## Running Benchmarks Locally

```bash
# 1. Build everything
cargo build --release

# 2. Start the production server (Terminal 1)
cargo run --release -p velocity-workflow-server -- --ip 0.0.0.0 --vctp-port 7234

# 3. Run benchmarks (Terminal 2)
cargo run --release -p velocity-bench-server --bin velocity-bench -- \
    --workloads smoke --engine velocity \
    --velocity-address http://localhost:7234 \
    --output bench_results.md
```

### Benchmark Profiles

| Command | Description |
|---------|-------------|
| `--workloads smoke` | 3 workloads, quick sanity check |
| `--workloads all --profile quick` | 18 workloads, low iterations (~5 min) |
| `--workloads all --profile standard` | 18 workloads, normal iterations (~15 min) |
| `--workloads all --profile stress` | 18 workloads, high iterations (~45 min) |

---

## Documentation

### Getting Started

| Guide | Description |
|-------|-------------|
| [**User Guide**](docs/user_guide.md) | **Complete guide: concepts, SDKs, patterns, testing, production** |
| [Getting Started](docs/getting_started.md) | Installation, first workflow, all 3 flavors |
| [Dev Server Setup](docs/setup_dev_server.md) | One-command local development (HTTP, gRPC, UI) |
| [Architecture](docs/architecture.md) | System design, slab memory model, WAL, security |

### SDK Guides

| SDK | Guide | Transport |
|-----|-------|-----------|
| TypeScript | [sdk_typescript_guide.md](docs/sdk_typescript_guide.md) | gRPC |
| Python | [sdk_python_guide.md](docs/sdk_python_guide.md) | gRPC |
| Go | [sdk_go_guide.md](docs/sdk_go_guide.md) | gRPC |
| Java | [sdk_java_guide.md](docs/sdk_java_guide.md) | gRPC |
| Rust | [sdk_rust_guide.md](docs/sdk_rust_guide.md) | FFI (library) |
| PHP / Ruby | [sdk_guide.md](docs/sdk_guide.md) | gRPC / FFI |
| All SDKs | [sdk_quick_reference.md](docs/sdk_quick_reference.md) | Cheat sheet |

### Deployment & Operations

| Guide | Description |
|-------|-------------|
| [Deployment Guide](docs/deployment_guide.md) | Docker, K8s, Helm, production checklist |
| [Kubernetes Setup](docs/setup_kubernetes.md) | Full K8s deployment with all flavors |
| [Cloud Benchmark](docs/setup_cloud_benchmark.md) | Run benchmarks across GCE VMs or K8s |
| [API Reference](docs/api_reference.md) | gRPC API and SDK method reference |

### Migration

| Guide | Description |
|-------|-------------|
| [From Temporal](docs/migration_from_temporal.md) | API mapping, AST transpiler, strategy |
| [From Restate & DBOS](docs/migration_from_restate_dbos.md) | HTTP and PostgreSQL migration |
| [SDK Development](docs/sdk_development.md) | Build a Velocity SDK for any language |
| [Troubleshooting](docs/troubleshooting.md) | Common issues and FAQ |

---

## System Requirements

| Component | Requirement |
|:---|:---|
| **Rust** | 1.82+ (stable) — for engine, servers, benchmarks |
| **.NET** | 10.0 Preview — for C# Roslyn source generators |
| **Node.js** | 18+ — for TypeScript SDK and tooling |
| **Python** | 3.8+ (SDK client), 3.10+ (Runtime flavor) |
| **Go** | 1.21+ — for Go SDK |
| **Java** | 17+ — for Java SDK |
| **PHP** | 8.1+ — for PHP SDK |
| **Ruby** | 3.1+ — for Ruby SDK |
| **Docker** | Required for Temporal benchmark comparison |
| **PostgreSQL** | 16+ — only for Velocity Embedded flavor |

**Minimum server resources:** 2 vCPU, 4 GB RAM. Production server runs in ~5 MB bare-metal (~15 MB containerized).

---

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Make changes with tests
4. Run the test suite: `cargo test` and `dotnet test`
5. Submit a pull request

For major changes, please open an issue first.

---

## Licensing

V.E.L.O.C.I.T.Y.-WorkFlow is licensed under the **Apache License 2.0**.

| Resource | Link |
|:---|:---|
| **Repository** | [github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow) |
| **Issues** | [GitHub Issues](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/issues) |
| **CI/CD** | [GitHub Actions](https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/actions) |
