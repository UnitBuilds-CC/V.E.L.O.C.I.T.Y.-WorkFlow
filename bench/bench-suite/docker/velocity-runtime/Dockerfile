# Velocity Runtime Benchmark Server — Rust HTTP server with WAL
#
# Builds velocity-bench-server: HTTP API on port 7234, WAL persistence.
# Uses the REAL WorkflowEngine — same binary as velocity-classic but
# configured for the Server (VCTP) flavor benchmark.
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
    apt-get install -y curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/velocity-bench-server /usr/local/bin/

EXPOSE 7234

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:7234/health || exit 1

# Server flavor benchmark: WAL + optional PG dual persistence
CMD ["velocity-bench-server", "--bind", "0.0.0.0:7234", "--wal-path", "/tmp/velocity-runtime.wal"]
