# Velocity Workflow — .qoder Documentation

This directory contains AI-optimized documentation for the V.E.L.O.C.I.T.Y. Workflow project.

## Project Structure (Post-Isolation)

```
Velocity-workflow/
├── shared/                    # Core engine (shared by all 3 flavors)
│   ├── velocity-workflow-core/    # Core types, VCTP protocol, Slab engine
│   ├── velocity-workflow-engine/  # Main engine with all persistence adapters
│   ├── velocity-workflow-daemon/  # Background task daemon
│   ├── velocity-nmcp-protocol/    # NMCP binary protocol
│   ├── velocity-server-bootstrap/ # Production server bootstrap + tracing
│   ├── velocity-test-framework/   # Test utilities
│   └── sdk/rust/                  # Rust SDK
│
├── server/                    # Flavor 1: VCTP Server (replaces Temporal)
│   ├── server/velocity-workflow-server/  # VCTP UDP server binary
│   ├── sdk-typescript/          # TypeScript SDK (VCTP transport)
│   ├── sdk-python/              # Python SDK
│   ├── sdk-go/                  # Go SDK (VCTP transport)
│   ├── sdk-java/                # Java SDK
│   ├── runtime-typescript/      # TypeScript runtime
│   ├── runtime-python/          # Python runtime
│   ├── net/                     # .NET implementation + tests
│   └── docker/                  # Dockerfiles
│
├── binary/                    # Flavor 2: HTTP/NMCP Binary (replaces Restate)
│   ├── server/classic/          # Core library crate
│   ├── server/classic-server/   # HTTP/WebSocket/NMCP server binary
│   ├── ts-client/               # TypeScript client
│   ├── http/                    # HTTP layer
│   ├── bench/                   # Benchmark harness (vs competitors)
│   └── dev-server/              # One-command local dev server
│
├── embedded/                  # Flavor 3: PostgreSQL Embedded (replaces DBOS)
│   ├── server/embedded/         # Library crate (embed in your app)
│   ├── server/embedded-server/  # Standalone server binary
│   └── ts-client/               # TypeScript client
│
├── bench/                     # Shared benchmarks
│   ├── bench-suite/             # Rust benchmark suite (prod-bench, velocity-bench-server)
│   ├── cloud-bench/             # Cloud benchmark scripts
│   ├── velocity-bench/          # Cross-language benchmark service
│   └── k8s/                     # Kubernetes benchmark configs
│
├── infra/                     # Infrastructure & tooling
│   ├── deploy/                  # Helm charts, K8s manifests, Kustomize, Dockerfiles
│   ├── migrations/              # PostgreSQL schema migrations (001-006)
│   ├── migration-toolkit/       # TypeScript-based migration toolkit
│   ├── tools/                   # VCTP tools (cli, wireshark, openapi, sidecar), temporal2velocity
│   └── proto/                   # Protocol buffer definitions
│
├── docs/                      # Project-wide documentation
├── omes-migrated-v2/          # OMES benchmark (Velocity)
├── omes-temporal-benchmark/   # OMES benchmark (Temporal comparison)
└── .qoder/                    # This documentation
```

## Test Results (Latest)

### Unit Tests

| Crate | Passed | Failed | Notes |
|-------|--------|--------|-------|
| `velocity-workflow-core` | 41 | 0 | VCTP protocol, Slab engine, Merkle proofs |
| `velocity-workflow-engine` | 2,165+ | 0 | All lib tests passing |
| `velocity-nmcp-protocol` | 49 | 0 | NMCP binary protocol |
| `velocity-server-bootstrap` | 49 | 0 | Bootstrap + tracing |
| `velocity-workflow-daemon` | (included above) | 0 | |
| Flavor crates (all 5) | 41 | 0 | Server, Classic, Classic-server, Embedded, Embedded-server |
| **Total** | **2,312+** | **0** | All tests passing |

### Integration Tests

| Test Suite | Passed | Failed |
|------------|--------|--------|
| Fault injection | ✓ | 0 |
| API hardening | ✓ | 0 |
| Queue processor | ✓ | 0 |
| WAL snapshot | ✓ | 0 |
| Chaos load tests | 12 | 0 |
| Auth E2E (HMAC+JWT+RBAC) | 35 | 0 |
| Bootstrap | 49 | 0 |
| **Total** | **2,298+** | **0** | All tests passing |

### Production Verification (September 2026)

| Test Suite | Result | Details |
|------------|--------|--------|
| Penetration tests | 30/30 | Auth, JWT, RBAC, REST, rate limiting, transport, DoS |
| Chaos engineering | 6/6 phases | PG I/O stall, network partition, burst, PG kill, restart |
| Soak test | 306,347 wf | 5-min sustained, 0 failures, 1,021 wf/sec |
| DR failover | PASS | 5,000 wf at 1,293 wf/s, PG killed, recovered in 1s |
| K8s integration | All pass | Pods, services, health (HTTP+TLS), metrics, REST, batch |
| K8s chaos | 5/5 pass | Pod kill (5s recovery), PG kill, scale 1→3→1, rolling restart |

### Known Issues (Pre-existing)

1. **Timing-sensitive bench tests** (2 flaky): `bench_vctp_dispatch_throughput` and `bench_vctp_authenticated_encryption_overhead` are intermittently flaky under parallel execution but pass individually

## Benchmark Audit — NUMBERS ARE INVALID

**The `engine_benchmarks.rs` suite produces MISLEADING numbers.** After thorough code review, every benchmark is fundamentally flawed. See `/Benchmark Audit` wiki article for full details.

### Why the numbers are wrong

1. **WAL = None**: `WorkflowEngine::new()` creates engine with `wal: None`. ALL persistence is skipped.
2. **No database**: No PostgreSQL connection. Embedded flavor persistence not exercised.
3. **No network I/O**: No HTTP/gRPC/WebSocket/VCTP traffic measured.
4. **No serialization**: Raw `Vec<u8>` payloads, no JSON/protobuf.
5. **No workflow execution**: Only engine API calls, not actual workflow code.
6. **Data structure micro-benchmarks**: Measuring HashMap/BTreeMap/Bitmask256 speed, not engine performance.

### What the benchmarks actually measure

| Benchmark | Actually Measures |
|-----------|------------------|
| workflow_creation (214K ops/s) | DashMap insert + AtomicU64 increment |
| step_completion (2.1M ops/s) | Bitmask256 bit-set + HashMap insert |
| signal_delivery (3.8M ops/s) | SlotVec push into DashMap |
| task_queue_poll (9.4M ops/s) | VecDeque pop |
| timer_schedule (6M ops/s) | BTreeMap insert |

### Realistic performance expectations

Velocity is NOT magic. The workflow code being executed is identical across all engines (Temporal, Restate, DBOS, Velocity). The only difference is infrastructure overhead. Realistic speedup is **at most ~2x** on infrastructure overhead, not 1000x.

| Operation | Realistic Latency (with persistence) |
|-----------|--------------------------------------|
| Workflow start (WAL) | 50-200µs |
| Step completion (WAL) | 20-100µs |
| Signal delivery (WAL) | 30-150µs |
| End-to-end HTTP workflow | 1-10ms |
| Step completion (PostgreSQL) | 1-5ms |

### What needs to be fixed

The benchmark suite needs a complete rewrite to measure:
1. End-to-end HTTP request/response cycle
2. WAL persistence with real file I/O + fsync
3. PostgreSQL round-trips (embedded flavor)
4. Real JSON/protobuf serialization
5. Full workflow lifecycle (start → worker dispatch → execute → complete)
6. Realistic payload sizes (1KB-100KB)
7. Sustained load for 30+ seconds (not 100ms bursts)

See `bench/bench-suite/prod-bench/` for a more realistic (but still incomplete) benchmark approach.

## Flavor Quick Reference

### Flavor 1: Server (VCTP/.NET) — `server/`

| Aspect | Details |
|--------|--------|
| **Replaces** | Temporal |
| **Protocol** | VCTP (UDP, 28-byte header, HMAC-SHA256, replay protection) |
| **Persistence** | WAL (group-commit), optional PostgreSQL |
| **Ports (Rust)** | :7234 (VCTP/UDP), :8095 (health) |
| **Ports (.NET)** | :5000 (HTTP), :50051 (gRPC), :50052 (gRPC+TLS) |
| **Build (Rust)** | `cargo build --release -p velocity-workflow-server` |
| **Build (.NET)** | `docker build -f server/docker/Dockerfile .` |
| **Docker image** | `velocity-server:latest` (non-root, TLS, health check) |
| **SDKs** | TypeScript, Python, Go, Rust, Java (with VCTP transport) |

### Flavor 2: Binary (HTTP/NMCP) — `binary/`

| Aspect | Details |
|--------|---------|
| **Replaces** | Restate |
| **Protocol** | HTTP/1.1 JSON + NMCP (shared memory IPC) |
| **Persistence** | Local WAL (no external DB required) |
| **Ports** | :8083 (WebSocket), :8093 (health) |
| **Build** | `cargo build --release -p velocity-classic-server` |
| **Client** | TypeScript client |

### Flavor 3: Embedded (PostgreSQL) — `embedded/`

| Aspect | Details |
|--------|---------|
| **Replaces** | DBOS |
| **Protocol** | HTTP + PostgreSQL |
| **Persistence** | PostgreSQL (per-step journal, advisory locking) |
| **Ports** | :8084 (WebSocket), :8094 (health) |
| **Build** | `cargo build --release -p velocity-embedded-server` |
| **Client** | TypeScript client |

## Build Commands

```bash
# Build all workspace crates
cargo build --release

# Build specific flavor
cargo build --release -p velocity-workflow-server    # Flavor 1
cargo build --release -p velocity-classic-server     # Flavor 2
cargo build --release -p velocity-embedded-server    # Flavor 3

# Run tests
cargo test -p velocity-workflow-core --lib
cargo test -p velocity-workflow-engine --lib
cargo test -p velocity-workflow-engine --test fault_injection_tests

# Run benchmarks
cargo bench -p velocity-workflow-engine --bench engine_benchmarks

# Clean build artifacts
cargo clean
```

## Documentation Index

### Wiki Documentation

The `repowiki/` folder contains comprehensive documentation:
- `en/content/` — Main documentation pages
- `knowledge/en/` — Knowledge cards (patterns, conventions)
- `en/meta/` — Metadata and indexes

### Helm Chart & K8s

- Helm chart: `infra/deploy/helm/velocity/` (42 templates, 679-line values.yaml)
- Kustomize overlays: `infra/deploy/kustomize/`
- K8s operator: `infra/deploy/operator/`
- Tested with kind (Kubernetes v1.36.1) and Docker Desktop

## For AI Assistants

When working on Velocity:
1. **Identify the flavor** — Check which flavor the task relates to
2. **Read the flavor .qoder** — Each has architecture-specific docs
3. **Shared engine** — Core engine code is in `shared/`
4. **Test before committing** — Run `cargo test -p <crate>` for affected crates
5. **Benchmark impact** — Run `cargo bench` if modifying engine core

## For Developers

1. Start with the root `README.md` and `docs/getting_started.md`
2. Read `docs/architecture.md` for system design
3. Check the knowledge cards for patterns and conventions
4. Run tests before committing
5. See `docs/production-readiness-guide.md` for deployment checklist
