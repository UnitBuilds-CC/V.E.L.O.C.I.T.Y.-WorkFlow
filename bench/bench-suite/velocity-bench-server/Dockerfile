# Velocity Bench Server Dockerfile
# Real WorkflowEngine + WAL persistence for benchmarking

FROM rust:1.94-bookworm AS builder

WORKDIR /build

# Copy workspace manifests
COPY Cargo.toml Cargo.lock ./
COPY velocity-workflow-core/Cargo.toml velocity-workflow-core/Cargo.toml
COPY velocity-workflow-engine/Cargo.toml velocity-workflow-engine/Cargo.toml
COPY velocity-workflow-daemon/Cargo.toml velocity-workflow-daemon/Cargo.toml
COPY velocity-workflow-server/Cargo.toml velocity-workflow-server/Cargo.toml
COPY velocity-nmcp-protocol/Cargo.toml velocity-nmcp-protocol/Cargo.toml
COPY velocity-server-bootstrap/Cargo.toml velocity-server-bootstrap/Cargo.toml
COPY velocity-bench/Cargo.toml velocity-bench/Cargo.toml
COPY velocity-dev-server/Cargo.toml velocity-dev-server/Cargo.toml
COPY velocity-test-framework/Cargo.toml velocity-test-framework/Cargo.toml
COPY velocity-embedded/Cargo.toml velocity-embedded/Cargo.toml
COPY velocity-embedded-server/Cargo.toml velocity-embedded-server/Cargo.toml
COPY velocity-classic/Cargo.toml velocity-classic/Cargo.toml
COPY velocity-classic-server/Cargo.toml velocity-classic-server/Cargo.toml
COPY bench-suite/prod-bench/Cargo.toml bench-suite/prod-bench/Cargo.toml
COPY bench-suite/velocity-bench-server/Cargo.toml bench-suite/velocity-bench-server/Cargo.toml
COPY sdk/rust/Cargo.toml sdk/rust/Cargo.toml

# Create dummy source files for workspace resolution
RUN mkdir -p velocity-workflow-core/src && echo "pub fn dummy(){}" > velocity-workflow-core/src/lib.rs && \
    mkdir -p velocity-workflow-engine/src && echo "pub fn dummy(){}" > velocity-workflow-engine/src/lib.rs && \
    mkdir -p velocity-workflow-daemon/src && echo "fn main(){}" > velocity-workflow-daemon/src/main.rs && \
    mkdir -p velocity-workflow-server/src && echo "fn main(){}" > velocity-workflow-server/src/main.rs && \
    mkdir -p velocity-nmcp-protocol/src && echo "pub fn dummy(){}" > velocity-nmcp-protocol/src/lib.rs && \
    mkdir -p velocity-server-bootstrap/src && echo "fn main(){}" > velocity-server-bootstrap/src/main.rs && \
    mkdir -p velocity-bench/src && echo "fn main(){}" > velocity-bench/src/main.rs && \
    mkdir -p velocity-dev-server/src && echo "fn main(){}" > velocity-dev-server/src/main.rs && \
    mkdir -p velocity-test-framework/src && echo "pub fn dummy(){}" > velocity-test-framework/src/lib.rs && \
    mkdir -p velocity-embedded/src && echo "pub fn dummy(){}" > velocity-embedded/src/lib.rs && \
    mkdir -p velocity-embedded-server/src && echo "fn main(){}" > velocity-embedded-server/src/main.rs && \
    mkdir -p velocity-classic/src && echo "pub fn dummy(){}" > velocity-classic/src/lib.rs && \
    mkdir -p velocity-classic-server/src && echo "fn main(){}" > velocity-classic-server/src/main.rs && \
    mkdir -p bench-suite/prod-bench/src && echo "fn main(){}" > bench-suite/prod-bench/src/main.rs && \
    mkdir -p bench-suite/velocity-bench-server/src && echo "fn main(){}" > bench-suite/velocity-bench-server/src/main.rs && \
    mkdir -p sdk/rust/src && echo "pub fn dummy(){}" > sdk/rust/src/lib.rs

# Build dependencies (cached layer)
RUN cargo build --release -p velocity-bench-server || true

# Copy actual source code
COPY velocity-workflow-core/ velocity-workflow-core/
COPY velocity-workflow-engine/ velocity-workflow-engine/
COPY bench-suite/velocity-bench-server/ bench-suite/velocity-bench-server/
COPY migrations/ migrations/

# Build the actual binary
RUN cargo build --release -p velocity-bench-server

# Runtime image
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/velocity-bench-server /usr/local/bin/velocity-bench-server

# Default port
EXPOSE 7234

# Run with STRICT durability (per-step fsync) to match Temporal's PostgreSQL synchronous_commit=on
ENTRYPOINT ["/usr/local/bin/velocity-bench-server"]
CMD ["--bind", "0.0.0.0:7234", "--direct-execution", "--sync-steps", "0"]
