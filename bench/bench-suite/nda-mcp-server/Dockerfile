# NDA MCP Server Dockerfile (includes both durable and non-durable versions)
FROM rust:1.87-slim AS builder

WORKDIR /build

# Copy entire workspace
COPY . .

# Build both durable and non-durable versions
RUN cargo build --release -p nda-mcp-server -p nda-mcp-bench -p nda-mcp-durable-server -p nda-mcp-durable-bench

# Runtime stage
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy all binaries
COPY --from=builder /build/target/release/nda-mcp-server /app/nda-mcp-server
COPY --from=builder /build/target/release/nda-mcp-bench /app/nda-mcp-bench
COPY --from=builder /build/target/release/nda-mcp-durable-server /app/nda-mcp-durable-server
COPY --from=builder /build/target/release/nda-mcp-durable-bench /app/nda-mcp-durable-bench
COPY bench/bench-suite/nda-mcp-server/run_bench.sh /app/run_bench.sh
COPY bench/bench-suite/nda-mcp-server/run_durable_bench.sh /app/run_durable_bench.sh
RUN chmod +x /app/run_bench.sh /app/run_durable_bench.sh

# Create shmem directory
RUN mkdir -p /dev/shm

CMD ["/app/nda-mcp-durable-server"]
