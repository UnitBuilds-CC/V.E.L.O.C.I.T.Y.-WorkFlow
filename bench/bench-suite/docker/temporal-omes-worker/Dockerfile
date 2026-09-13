# Temporal OMES Worker for fair comparison benchmark
# Matches the Velocity worker container setup
FROM golang:1.26-bookworm AS builder

WORKDIR /build

# Copy the OMES temporal benchmark codebase
COPY omes-temporal-benchmark/ ./omes-temporal-benchmark/

# Build the worker binary
WORKDIR /build/omes-temporal-benchmark/workers/go
RUN go build -o /temporal-omes-worker ./cmd/worker/

# Runtime image
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /temporal-omes-worker /usr/local/bin/temporal-omes-worker

ENTRYPOINT ["temporal-omes-worker"]
CMD ["worker"]
