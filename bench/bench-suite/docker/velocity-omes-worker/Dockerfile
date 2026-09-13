# Velocity OMES Worker — Go worker for the throughput_stress benchmark
#
# Build context: repository root (velocity-workflow/)
#
# Usage:
#   docker build -t velocity-omes-worker:latest -f bench-suite/docker/velocity-omes-worker/Dockerfile .

FROM golang:1.26-bookworm AS builder

WORKDIR /build

# Copy the migrated OMES source
COPY omes-migrated-v2/ ./omes-migrated-v2/

# Copy the Velocity SDK (referenced via go.mod replace)
COPY velocity-sdk-go/ ./velocity-sdk-go/

# Copy the original OMES source (for shared loadgen/kitchensink proto code)
COPY omes-temporal-benchmark/ ./omes-temporal-benchmark/

# Build the worker binary
WORKDIR /build/omes-migrated-v2/workers/go
RUN go build -o /omes-worker ./cmd/worker/

# ── Runtime image ────────────────────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /omes-worker /usr/local/bin/omes-worker

EXPOSE 9090

# Default: run as worker against the bench-server
ENTRYPOINT ["omes-worker", "worker"]
