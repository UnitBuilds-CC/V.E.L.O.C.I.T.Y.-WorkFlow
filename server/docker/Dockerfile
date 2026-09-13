# =============================================================================
# Multi-stage Dockerfile for Velocity Workflow Server
# Stage 1: Build Rust engine (workspace build)
# Stage 2: Build .NET server (net10.0)
# Stage 3: Minimal runtime image
# =============================================================================

# ── Stage 1: Rust Builder ────────────────────────────────────────────────────
FROM rust:1.88-slim-bookworm AS rust-builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev protobuf-compiler make gcc && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build/rust

# Copy workspace root Cargo.toml
COPY Cargo.toml Cargo.lock ./

# Copy all workspace member Cargo.toml files for dependency caching
# Shared engine crates
COPY shared/velocity-workflow-core/Cargo.toml shared/velocity-workflow-core/Cargo.toml
COPY shared/velocity-workflow-engine/Cargo.toml shared/velocity-workflow-engine/Cargo.toml
COPY shared/velocity-workflow-daemon/Cargo.toml shared/velocity-workflow-daemon/Cargo.toml
COPY shared/velocity-nmcp-protocol/Cargo.toml shared/velocity-nmcp-protocol/Cargo.toml
COPY shared/velocity-server-bootstrap/Cargo.toml shared/velocity-server-bootstrap/Cargo.toml
COPY shared/velocity-test-framework/Cargo.toml shared/velocity-test-framework/Cargo.toml
COPY shared/sdk/rust/Cargo.toml shared/sdk/rust/Cargo.toml
# Flavor 1: Server (VCTP)
COPY server/server/velocity-workflow-server/Cargo.toml server/server/velocity-workflow-server/Cargo.toml
# Flavor 2: Binary (HTTP/NMCP)
COPY binary/server/classic/Cargo.toml binary/server/classic/Cargo.toml
COPY binary/server/classic-server/Cargo.toml binary/server/classic-server/Cargo.toml
COPY binary/bench/Cargo.toml binary/bench/Cargo.toml
COPY binary/dev-server/Cargo.toml binary/dev-server/Cargo.toml
# Flavor 3: Embedded (PostgreSQL)
COPY embedded/server/embedded/Cargo.toml embedded/server/embedded/Cargo.toml
COPY embedded/server/embedded-server/Cargo.toml embedded/server/embedded-server/Cargo.toml
# Benchmark crates
COPY bench/bench-suite/prod-bench/Cargo.toml bench/bench-suite/prod-bench/Cargo.toml
COPY bench/bench-suite/velocity-bench-server/Cargo.toml bench/bench-suite/velocity-bench-server/Cargo.toml
COPY bench/bench-suite/nmcp-bench/Cargo.toml bench/bench-suite/nmcp-bench/Cargo.toml
COPY bench/bench-suite/nmcp-mcp-server/Cargo.toml bench/bench-suite/nmcp-mcp-server/Cargo.toml
COPY bench/bench-suite/nmcp-mcp-bench/Cargo.toml bench/bench-suite/nmcp-mcp-bench/Cargo.toml
COPY bench/bench-suite/nda-mcp-server/Cargo.toml bench/bench-suite/nda-mcp-server/Cargo.toml
COPY bench/bench-suite/nda-mcp-bench/Cargo.toml bench/bench-suite/nda-mcp-bench/Cargo.toml
COPY bench/bench-suite/nda-mcp-durable-server/Cargo.toml bench/bench-suite/nda-mcp-durable-server/Cargo.toml
COPY bench/bench-suite/nda-mcp-durable-bench/Cargo.toml bench/bench-suite/nda-mcp-durable-bench/Cargo.toml

# Create dummy source files to cache dependency builds
RUN mkdir -p shared/velocity-workflow-core/src && echo "pub fn dummy(){}" > shared/velocity-workflow-core/src/lib.rs && \
    mkdir -p shared/velocity-workflow-engine/src && echo "pub fn dummy(){}" > shared/velocity-workflow-engine/src/lib.rs && \
    mkdir -p server/server/velocity-workflow-server/src && echo "fn main(){}" > server/server/velocity-workflow-server/src/main.rs && \
    mkdir -p shared/velocity-workflow-daemon/src && echo "fn main(){}" > shared/velocity-workflow-daemon/src/main.rs && \
    mkdir -p shared/velocity-nmcp-protocol/src && echo "pub fn dummy(){}" > shared/velocity-nmcp-protocol/src/lib.rs && \
    mkdir -p shared/velocity-server-bootstrap/src && echo "pub fn dummy(){}" > shared/velocity-server-bootstrap/src/lib.rs && \
    mkdir -p binary/bench/src && echo "fn main(){}" > binary/bench/src/main.rs && \
    mkdir -p binary/dev-server/src && echo "fn main(){}" > binary/dev-server/src/main.rs && \
    mkdir -p shared/velocity-test-framework/src && echo "pub fn dummy(){}" > shared/velocity-test-framework/src/lib.rs && \
    mkdir -p embedded/server/embedded/src && echo "fn main(){}" > embedded/server/embedded/src/main.rs && \
    mkdir -p embedded/server/embedded-server/src && echo "fn main(){}" > embedded/server/embedded-server/src/main.rs && \
    mkdir -p binary/server/classic/src && echo "fn main(){}" > binary/server/classic/src/main.rs && \
    mkdir -p binary/server/classic-server/src && echo "fn main(){}" > binary/server/classic-server/src/main.rs && \
    mkdir -p bench/bench-suite/prod-bench/src && echo "fn main(){}" > bench/bench-suite/prod-bench/src/main.rs && \
    mkdir -p bench/bench-suite/velocity-bench-server/src && echo "fn main(){}" > bench/bench-suite/velocity-bench-server/src/main.rs && \
    mkdir -p shared/sdk/rust/src && echo "pub fn dummy(){}" > shared/sdk/rust/src/lib.rs && \
    mkdir -p bench/bench-suite/nmcp-bench/src && echo "fn main(){}" > bench/bench-suite/nmcp-bench/src/main.rs && \
    mkdir -p bench/bench-suite/nmcp-mcp-server/src && echo "fn main(){}" > bench/bench-suite/nmcp-mcp-server/src/main.rs && \
    mkdir -p bench/bench-suite/nmcp-mcp-bench/src && echo "fn main(){}" > bench/bench-suite/nmcp-mcp-bench/src/main.rs && \
    mkdir -p bench/bench-suite/nda-mcp-server/src && echo "fn main(){}" > bench/bench-suite/nda-mcp-server/src/main.rs && \
    mkdir -p bench/bench-suite/nda-mcp-bench/src && echo "fn main(){}" > bench/bench-suite/nda-mcp-bench/src/main.rs && \
    mkdir -p bench/bench-suite/nda-mcp-durable-server/src && echo "fn main(){}" > bench/bench-suite/nda-mcp-durable-server/src/main.rs && \
    mkdir -p bench/bench-suite/nda-mcp-durable-bench/src && echo "fn main(){}" > bench/bench-suite/nda-mcp-durable-bench/src/main.rs

# Pre-build dependencies (ignore errors from dummy sources)
RUN cargo build --profile ci -p velocity-workflow-core -p velocity-workflow-engine || true

# Copy actual source and build
COPY shared/ shared/
COPY server/ server/
COPY binary/ binary/
COPY embedded/ embedded/
COPY bench/ bench/
COPY infra/migrations/ infra/migrations/

RUN cargo build --profile ci -p velocity-workflow-core -p velocity-workflow-engine

# ── Stage 2: .NET Builder ────────────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/sdk:10.0-preview AS dotnet-builder

WORKDIR /build/dotnet

# Copy Rust native libraries to the expected location for .NET build
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_core.so \
    /build/dotnet/server/net/Velocity.Workflow.Core/runtimes/linux-x64/native/velocity_workflow_core.so
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_engine.so \
    /build/dotnet/server/net/Velocity.Workflow.Core/runtimes/linux-x64/native/velocity_workflow_engine.so

# Copy .NET solution
COPY server/net/ server/net/
COPY Velocity.Workflow.slnx ./

# Build the server project
RUN dotnet publish server/net/Velocity.Workflow.Server/Velocity.Workflow.Server.csproj \
    -c Release \
    -o /app/publish \
    --no-self-contained \
    -r linux-x64 \
    /p:UseAppHost=false

# ── Stage 3: Runtime ─────────────────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/aspnet:10.0-preview AS runtime

# Patch base OS CVEs and install runtime dependencies
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    curl ca-certificates openssl && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd -r velocity && useradd -r -g velocity -m -s /bin/false velocity && \
    mkdir -p /app/certs && \
    openssl req -x509 -newkey rsa:2048 -keyout /tmp/grpc-key.pem -out /tmp/grpc-cert.pem \
        -days 365 -nodes -subj '/CN=localhost' \
        -addext 'subjectAltName=DNS:localhost,DNS:*.cluster.local,DNS:velocity-server' && \
    openssl pkcs12 -export -out /app/certs/grpc-cert.pfx \
        -inkey /tmp/grpc-key.pem -in /tmp/grpc-cert.pem -passout pass: && \
    rm /tmp/grpc-key.pem /tmp/grpc-cert.pem && \
    chown -R velocity:velocity /app/certs

WORKDIR /app

# Copy published .NET app
COPY --from=dotnet-builder /app/publish .

# Copy native Rust libraries to runtime location (both /app/ for .NET probing and /app/lib/ for LD_LIBRARY_PATH)
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_core.so /app/
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_engine.so /app/
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_core.so /app/lib/
COPY --from=rust-builder /build/rust/target/ci/libvelocity_workflow_engine.so /app/lib/

ENV LD_LIBRARY_PATH="/app/lib"
ENV ASPNETCORE_ENVIRONMENT="Production"

EXPOSE 5000 50051 50052

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=8 \
    CMD curl -f http://localhost:5000/health || exit 1

USER velocity

ENTRYPOINT ["dotnet", "Velocity.Workflow.Server.dll"]
