# NDA MCP Temporal Server Dockerfile
FROM python:3.11-slim

WORKDIR /app

# Install dependencies
RUN pip install --no-cache-dir \
    temporalio==1.7.0 \
    asyncio

# Copy server and benchmark
COPY server.py /app/server.py
COPY bench.py /app/bench.py

# Create shmem directory
RUN mkdir -p /dev/shm

CMD ["python", "server.py"]
