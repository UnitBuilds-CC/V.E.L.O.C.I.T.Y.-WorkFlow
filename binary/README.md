# Velocity Binary — NMCP Server

> **Flavor 2** | Replaces Restate | NMCP (shared memory + WebSocket) + local WAL

Velocity Binary is the no-database deployment mode. Workers talk NMCP
(16-byte framed JSON) over shared memory locally or WebSocket remotely;
state is persisted to a local WAL with per-key exactly-once journals.
HTTP is used only for the health/readiness/metrics endpoint.

## Quick Start

```bash
# Build from workspace root
cargo build --release -p velocity-classic-server

# Run
./target/release/velocity-classic-server

# Dev server (local development)
cargo build --release -p velocity-dev-server
./target/release/velocity-dev
```

## When to Use

- You want a lightweight, no-database deployment
- You're migrating from Restate
- You need keyed stateful services
- You want shared-memory IPC for co-located components

## Components

| Directory | Description |
|-----------|-------------|
| `server/classic/` | Core library crate: NMCP frame router, shmem/WebSocket transports, Temporal-style facade types |
| `server/classic-server/` | NMCP server binary (shmem + WebSocket, WAL, keyed journals, TLS/auth/rate limiting) |
| `ts-client/` | TypeScript client |
| `bench/` | Benchmark harness (vs Temporal, DBOS, Restate) |
| `dev-server/` | One-command local dev server |
