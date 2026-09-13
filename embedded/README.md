# Velocity Embedded — PostgreSQL Durable Execution

> **Flavor 3** | Replaces DBOS | NMCP transport + PostgreSQL

Velocity Embedded is the embeddable library mode with PostgreSQL persistence. Import directly into your application — no separate server process needed. The optional standalone server speaks NMCP (shared memory + WebSocket) with PostgreSQL as the mandatory source of truth.

## Quick Start

```bash
# Build the server from workspace root
cargo build --release -p velocity-embedded-server

# Run (requires PostgreSQL — mandatory for this flavor)
./target/release/velocity-embedded-server --postgres "host=localhost port=5432 dbname=velocity user=velocity password=<PASSWORD>"

# Use as library in your Rust application
# Add to Cargo.toml:
# velocity-embedded = { path = "./server/embedded" }
```

## When to Use

- You want to embed durable execution directly in your application
- You're migrating from DBOS
- You need PostgreSQL as your single source of truth
- You want single-binary deployment simplicity

## Components

| Directory | Description |
|-----------|-------------|
| `server/embedded/` | Library crate (embed in your app): `EmbeddedEngine`, `DurableContext` with journaled steps, durable send/recv, restart recovery |
| `server/embedded-server/` | Standalone NMCP server binary (WAL + mandatory PostgreSQL) |
| `ts-client/` | TypeScript client |
