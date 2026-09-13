# Velocity Embedded Benchmark Server — Rust HTTP server with PostgreSQL
#
# Builds velocity-bench-server configured for Embedded flavor:
# HTTP API on port 18082, PostgreSQL persistence (no WAL).
# This matches the DBOS deployment model.
#
# Build context: repository root (velocity-workflow/)

FROM rust:1.88-slim-bookworm AS builder

RUN apt-get update && \
    apt-get install -y protobuf-compiler pkg-config libssl-dev && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Minimal workspace manifest — preserves relative paths so no sed needed
RUN echo '[workspace]\nmembers = ["shared/velocity-workflow-core", "shared/velocity-workflow-engine", "bench/bench-suite/velocity-bench-server"]\nresolver = "2"\n\n[profile.release]\nopt-level = 2\nlto = false\ncodegen-units = 16\n' > Cargo.toml

COPY shared/velocity-workflow-core/   ./shared/velocity-workflow-core/
COPY shared/velocity-workflow-engine/ ./shared/velocity-workflow-engine/
COPY bench/bench-suite/velocity-bench-server/ ./bench/bench-suite/velocity-bench-server/
COPY infra/migrations/                ./infra/migrations/

RUN cargo build --release -p velocity-bench-server

# ── Runtime image ────────────────────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y curl ca-certificates libssl3 && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/velocity-bench-server /usr/local/bin/

EXPOSE 18082

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=5 \
    CMD curl -f http://localhost:18082/health || exit 1

# Embedded flavor: WAL disabled, PostgreSQL dual persistence
# PG connection configured via environment variables in docker-compose
CMD ["velocity-bench-server", "--bind", "0.0.0.0:18082", "--wal-path", "", "--pg-host", "velocity-postgres", "--pg-port", "5432", "--pg-db", "velocity", "--pg-user", "velocity", "--pg-pass", "velocity_bench"]
