# Temporal Benchmark Service — FastAPI + Temporal Worker (Containerized)
#
# Wraps a REAL Temporal server with equivalent workloads to velocity-bench-server.
# Each endpoint runs complete Temporal workflows with activities.
#
# Build context: bench-suite/ directory

FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Temporal SDK + FastAPI + dependencies
RUN pip install --no-cache-dir \
    temporalio>=1.31.0 \
    fastapi>=0.115.0 \
    uvicorn[standard]>=0.30.0 \
    protobuf>=5.0.0

# Copy the bench server
COPY temporal_bench_server.py .

# Connect to temporal-server service in docker-compose
ENV TEMPORAL_ADDRESS=temporal-server:7233
ENV TEMPORAL_NAMESPACE=default
ENV TEMPORAL_TASK_QUEUE=bench-task-queue
ENV HTTP_PORT=8090

EXPOSE 8090

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=5 \
    CMD curl -f http://localhost:8090/health || exit 1

CMD ["python", "temporal_bench_server.py"]
