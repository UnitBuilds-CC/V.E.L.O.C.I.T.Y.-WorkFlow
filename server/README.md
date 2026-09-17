# Velocity Server — VCTP Production Server

> **Flavor 1** | Replaces Temporal | VCTP (zero-copy UDP) + HTTP

Velocity Server is the flagship production deployment mode, using VCTP (Verified Confidential Transport Protocol) for maximum throughput with zero-copy UDP RPC and authenticated encryption.

## Quick Start

```bash
# Build from workspace root
cargo build --release -p velocity-workflow-server

# Run standalone
./target/release/velocity-server

# Run with PostgreSQL (multi-instance)
./target/release/velocity-server --postgres "host=localhost port=5432 dbname=velocity user=velocity password=<PASSWORD>"

# Docker
docker compose up velocity-server postgres prometheus grafana
```

## When to Use

- You need maximum throughput and lowest latency
- You're migrating from Temporal
- You want VCTP's zero-copy UDP transport
- You need cryptographic state integrity proofs (Merkle root)

## SDKs

| Language | Directory | Package |
|----------|-----------|---------|
| Go | `sdk-go/` | `github.com/velocity-workflow/sdk-go` |
| Java | `sdk-java/` | `io.github.unitbuilds-cc:velocity-sdk-java` |
| Python | `sdk-python/` | `velocity-workflow` (PyPI) |
| TypeScript | `sdk-typescript/` | `@velocity-workflow/sdk` (npm) |
| .NET | `net/` | NuGet |
| Rust | `../../shared/sdk/rust/` | Library crate |

## Ports

| Port | Protocol |
|------|----------|
| 7234 | VCTP/UDP |
| 5000 | HTTP API |
| 50051 | gRPC (disabled by default) |
