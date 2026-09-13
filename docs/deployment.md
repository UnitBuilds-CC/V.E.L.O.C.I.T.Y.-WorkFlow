# VELOCITY-WorkFlow Deployment Reference

> Docker, Kubernetes, and configuration quick reference. For the complete deployment walkthrough including local development, scaling, and disaster recovery, see the [Deployment Guide](deployment_guide.md). Related operational documentation:
> - [Operations Runbooks](ops-runbooks.md) — Incident response procedures (15 runbooks)
> - [Security Audit Checklist](security-audit-checklist.md) — 66-point pre-go-live security review
> - [OTLP Tracing Guide](otlp-tracing-guide.md) — Distributed tracing configuration
> - [WAL Backup Script](../infra/deploy/scripts/wal-backup.sh) — Encrypted WAL backup with S3 support
> - [Production Load Test](../infra/deploy/scripts/vctp-prod-loadtest.sh) — Kubernetes-native VCTP load test

---

## Table of Contents

1. [Deployment Options](#deployment-options)
2. [Docker Deployment](#docker-deployment)
3. [Kubernetes & Helm Deployment](#kubernetes--helm-deployment)
4. [Configuration Guide](#configuration-guide)
5. [Production Checklist](#production-checklist)
6. [Monitoring Setup](#monitoring-setup)
7. [Backup and Recovery](#backup-and-recovery)

---

## Deployment Options

| Option | Best For | Complexity | External Dependencies |
|--------|----------|------------|-----------------------|
| **Velocity Server** (VCTP/WAL) | Temporal migration; maximum gRPC performance | Medium | None |
| **Velocity Binary** (NMCP/shmem+WS) | Restate migration; lightweight HTTP REST | Low | None |
| **Velocity Embedded** (PostgreSQL) | DBOS migration; embedded durability | Medium | PostgreSQL 16+ |
| **Docker** | Staging, small production | Medium | Docker |
| **Docker Compose** | Full stack local dev | Medium | Docker Compose |
| **Kubernetes + Helm** | Production, multi-region | High | K8s cluster |

---

## Docker Deployment

### Quick Start

```bash
# Clone the repository
git clone https://github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow.git
cd VELOCITY-WorkFlow

# Build and start all services
docker compose up -d

# Check status
docker compose ps

# View logs
docker compose logs -f velocity-server
```

### Docker Compose Configuration

The included `docker-compose.yml` provides:

```yaml
services:
  velocity-server:
    build: .
    ports:
      - "50051:50051"   # gRPC
      - "50052:50052"   # gRPC + TLS
      - "5000:5000"     # HTTP API
    environment:
      - VELOCITY_LOG_LEVEL=info
      - VELOCITY_DATA_DIR=/data
      - VELOCITY_MAX_WORKFLOWS=100000
    volumes:
      - velocity-data:/data
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:5000/health"]
      interval: 10s
      timeout: 5s
      retries: 3

  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: velocity
      POSTGRES_USER: velocity
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?POSTGRES_PASSWORD must be set}
    volumes:
      - postgres-data:/var/lib/postgresql/data

volumes:
  velocity-data:
  postgres-data:
```

### Custom Docker Image

```dockerfile
FROM rust:1.88-slim-bookworm AS builder
WORKDIR /build
COPY shared/velocity-workflow-core/ shared/velocity-workflow-core/
COPY shared/velocity-workflow-engine/ shared/velocity-workflow-engine/
COPY server/server/velocity-workflow-server/ server/server/velocity-workflow-server/
COPY Cargo.toml Cargo.lock ./
RUN cargo build --release -p velocity-workflow-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd -r -s /bin/false velocity
COPY --from=builder /build/target/release/velocity-server /usr/local/bin/
USER velocity
EXPOSE 50051 50052 5000
ENTRYPOINT ["velocity-server"]
```

> **Note:** The .NET server Dockerfile at [`server/docker/Dockerfile`](../server/docker/Dockerfile) builds a multi-stage image: Stage 1 compiles the Rust engine shared libraries, Stage 2 publishes the .NET gRPC/HTTP wrapper server, and Stage 3 produces a minimal runtime image containing both the Rust engine and the .NET server.

---

## Kubernetes & Helm Deployment

### Helm Chart Structure

```
infra/deploy/helm/velocity/
├── Chart.yaml
├── values.yaml
├── templates/
│   ├── deployment.yaml
│   ├── service.yaml
│   ├── configmap.yaml
│   ├── hpa.yaml
│   └── pdb.yaml
```

### Install with Helm

```bash
# Add the repository
helm repo add velocity https://charts.velocity-workflow.io
helm repo update

# Install with default values
helm install velocity velocity/velocity-workflow \
  --namespace velocity --create-namespace

# Install with custom values
helm install velocity velocity/velocity-workflow \
  --namespace velocity --create-namespace \
  -f my-values.yaml
```

### Production values.yaml

```yaml
replicaCount: 3

image:
  repository: velocity-server
  tag: "latest"
  pullPolicy: IfNotPresent

resources:
  requests:
    cpu: "4"
    memory: "8Gi"
  limits:
    cpu: "16"
    memory: "64Gi"

persistence:
  enabled: true
  storageClass: "premium-ssd"
  size: 500Gi

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 10
  targetCPUUtilization: 70

service:
  type: ClusterIP
  grpcPort: 50051
  httpPort: 5000

config:
  logLevel: "info"
  maxWorkflows: 500000
  slabSize: 4096
  walSyncPolicy: "batch"
  replication:
    enabled: true
    factor: 3
```

### kubectl Verification

```bash
# Check pod status
kubectl get pods -n velocity

# Check logs
kubectl logs -n velocity deployment/velocity-workflow --tail=100

# Port-forward for local testing
kubectl port-forward -n velocity-system svc/velocity-workflow 50051:50051
```

---

## Configuration Guide

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `VELOCITY_LOG_LEVEL` | `info` | Log level: `trace`, `debug`, `info`, `warn`, `error` |
| `VELOCITY_DATA_DIR` | `./data` | Directory for slab files and WAL segments |
| `VELOCITY_GRPC_PORT` | `7234` | gRPC server listen port (Rust server) |
| `VELOCITY_HTTP_PORT` | `7233` | HTTP API listen port (Rust server) |
| `VELOCITY_MAX_WORKFLOWS` | `100000` | Maximum concurrent workflow instances |
| `VELOCITY_SLAB_SIZE` | `4096` | Default slab size in bytes |
| `VELOCITY_WAL_SYNC_POLICY` | `batch` | WAL sync: `every`, `batch`, `timed` |
| `VELOCITY_WAL_SEGMENT_SIZE` | `4194304` | WAL segment size (4 MB default) |
| `VELOCITY_AUTH_ENABLED` | `false` | Enable JWT authentication |
| `VELOCITY_AUTH_SECRET` | — | JWT signing secret |
| `VELOCITY_REPLICATION_FACTOR` | `1` | Number of replicas (1 = no replication) |
| `VELOCITY_TLS_ENABLED` | `false` | Enable TLS for gRPC transport |
| `VELOCITY_TLS_CERT_PATH` | — | Path to TLS certificate file |
| `VELOCITY_TLS_KEY_PATH` | — | Path to TLS private key file |

> **Note:** `VELOCITY_GRPC_PORT` and `VELOCITY_HTTP_PORT` apply to the **Rust server** (VCTP/WAL flavor, default ports 7233/7234). The **.NET server** uses `ASPNETCORE_URLS` for HTTP port binding and `GRPC__PORT` for gRPC (default ports 5000/50051/50052).

### Configuration File

For complex deployments, use a TOML configuration file:

```toml
[server]
grpc_port = 7234
http_port = 7233
log_level = "info"

[storage]
data_dir = "/data/velocity"
slab_size = 4096
wal_sync_policy = "batch"
wal_segment_size = 4194304

[replication]
enabled = true
factor = 3
peers = ["node2:7234", "node3:7234"]

[auth]
enabled = true
secret = "your-jwt-secret"

[tls]
enabled = true
cert_path = "/etc/velocity/tls/cert.pem"
key_path = "/etc/velocity/tls/key.pem"
```

---

## Production Checklist

### Pre-Deployment

- [ ] Rust toolchain 1.82+ installed and verified
- [ ] .NET 10.0 SDK installed and verified
- [ ] Server binary built in Release mode
- [ ] All unit tests passing (`dotnet test`, `cargo test`)
- [ ] Benchmark suite run to establish baseline latency numbers
- [ ] Crash fuzz harness passed (1000/1000 kills)

### Infrastructure

- [ ] Minimum 16 CPU cores, 64 GB RAM, 1 TB NVMe SSD
- [ ] 10 Gbps network between nodes (for replication)
- [ ] Dedicated disk for slab files (avoid shared storage)
- [ ] NTP synchronized across all nodes
- [ ] Firewall rules: allow gRPC port 7234, HTTP port 7233

### Security

- [ ] JWT authentication enabled (`VELOCITY_AUTH_ENABLED=true`)
- [ ] TLS certificates provisioned and configured
- [ ] Namespace ACLs configured for each team/service
- [ ] Secrets stored in vault (not environment variables)
- [ ] Network policies restrict pod-to-pod communication

### Observability

- [ ] Health check endpoint configured (`/health`)
- [ ] Prometheus metrics endpoint enabled
- [ ] Structured logging (JSON) enabled
- [ ] Alerting rules for error rate, latency, disk usage
- [ ] Distributed tracing integration (OpenTelemetry)

### Data

- [ ] Production durability mode enabled (strict fsync enforced)
- [ ] All WAL/fsync errors propagated (no silent drops)
- [ ] WAL sync policy set to `batch` or `every` (not `timed`)
- [ ] Backup schedule configured (slab files + WAL)
- [ ] Retention policy defined for completed workflows
- [ ] PostgreSQL connection configured (if using relational backend)
- [ ] Disk space monitoring with alerting at 80% capacity

---

## Monitoring Setup

### Prometheus Metrics

The server exposes Prometheus metrics at `http://localhost:5000/metrics` (or `http://localhost:7233/metrics` for the Rust server):

```
# Workflow metrics
velocity_workflows_active          # Current active workflows
velocity_workflows_completed_total # Total completed workflows
velocity_workflows_failed_total    # Total failed workflows

# Task queue metrics
velocity_taskqueue_depth           # Current queue depth per task queue
velocity_taskqueue_poll_total      # Total poll requests
velocity_taskqueue_dispatch_total  # Total tasks dispatched

# Latency metrics
velocity_step_latency_seconds      # Step completion latency histogram
velocity_poll_latency_seconds      # Poll request latency histogram
velocity_recovery_latency_seconds  # Crash recovery latency

# Storage metrics
velocity_slab_allocated_bytes      # Total slab memory allocated
velocity_wal_entries_total         # Total WAL entries written
velocity_wal_segments              # Current WAL segment count
```

### Grafana Dashboard

Import the pre-built dashboard from `infra/deploy/grafana/velocity-workflow.json`:

```bash
# Via Grafana UI
Dashboards → Import → Upload JSON file → infra/deploy/grafana/velocity-workflow.json
```

### Alerting Rules

```yaml
groups:
  - name: velocity-workflow
    rules:
      - alert: HighErrorRate
        expr: rate(velocity_workflows_failed_total[5m]) > 0.05
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Workflow error rate above 5%"

      - alert: TaskQueueBacklog
        expr: velocity_taskqueue_depth > 1000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Task queue depth exceeding 1000"

      - alert: DiskSpaceLow
        expr: (node_filesystem_avail_bytes / node_filesystem_size_bytes) < 0.2
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Disk space below 20% on velocity data volume"
```

---

## Backup and Recovery

### Backup Strategy

#### Slab Files

```bash
# Live backup (slab files are append-only)
rsync -avz /data/velocity/slabs/ /backup/slabs/

# Compressed archive
tar czf velocity-slabs-$(date +%Y%m%d).tar.gz /data/velocity/slabs/
```

#### WAL Segments

```bash
# Backup unflushed WAL segments
rsync -avz /data/velocity/wal/ /backup/wal/
```

#### VCTP Encrypted WAL Backup (Recommended)

For production, use the comprehensive WAL backup script with encryption and verification:

```bash
# Encrypted backup with integrity verification
./infra/deploy/scripts/wal-backup.sh \
  --wal-dir /data/velocity/wal \
  --backup-dir /backups/velocity/wal \
  --encrypt --gpg-key VELOCITY-PROD-KEY \
  --verify --retention 30

# Include slab files for full state backup
./infra/deploy/scripts/wal-backup.sh --include-slabs --encrypt --gpg-key VELOCITY-PROD-KEY --verify

# Upload to S3 for disaster recovery
VELOCITY_S3_BUCKET=velocity-backups ./infra/deploy/scripts/wal-backup.sh --encrypt --gpg-key VELOCITY-PROD-KEY --verify
```

The backup script (`infra/deploy/scripts/wal-backup.sh`) provides:
- **Crash-consistent snapshots** — WAL is append-only, safe to copy while server runs
- **SHA-256 integrity checksums** — every backup includes a CHECKSUMS file
- **AES-256-GPG encryption** — protects data at rest in backup storage
- **S3 upload** — optional remote backup for disaster recovery
- **Automated retention** — configurable cleanup of old backups

#### PostgreSQL (if used)

```bash
pg_dump -U velocity velocity > velocity-db-$(date +%Y%m%d).sql
```

### Automated Backup Script

The Helm backup CronJob (`infra/deploy/helm/velocity/templates/backup-cronjob.yaml`) runs both WAL and PostgreSQL backups:

```bash
# Enable in Helm values
backup:
  enabled: true
  schedule: "0 */6 * * *"    # every 6 hours
  retention: 30               # retain 30 days
  storage:
    enabled: true
    size: 50Gi

# Deploy
helm upgrade velocity ./infra/deploy/helm/velocity --set backup.enabled=true -n velocity-system
```

For standalone or bare-metal deployments, use the cron-based script:

```bash
#!/bin/bash
# /etc/cron.d/velocity-backup
BACKUP_DIR="/backup/velocity/$(date +%Y%m%d)"
mkdir -p "$BACKUP_DIR"

# Slab files
rsync -avz /data/velocity/slabs/ "$BACKUP_DIR/slabs/"

# WAL segments with checksums
rsync -avz /data/velocity/wal/ "$BACKUP_DIR/wal/"
(cd "$BACKUP_DIR/wal" && find . -type f -exec sha256sum {} \; > CHECKSUMS)

# PostgreSQL
pg_dump -U velocity velocity > "$BACKUP_DIR/database.sql"

# Cleanup old backups (retain 30 days)
find /backup/velocity/ -maxdepth 1 -mtime +30 -exec rm -rf {} \;

echo "Backup completed: $BACKUP_DIR"
```

### Recovery Procedure

1. **Stop the server**: `systemctl stop velocity-server`
2. **Restore slab files**: `rsync -avz /backup/slabs/ /data/velocity/slabs/`
3. **Restore WAL segments**: `rsync -avz /backup/wal/ /data/velocity/wal/`
4. **Replay WAL**: The server automatically replays unflushed WAL entries on startup
5. **Verify Merkle roots**: Server validates slab integrity via SHA-256 Merkle proofs
6. **Start the server**: `systemctl start velocity-server`
7. **Verify health**: `curl http://localhost:5000/health` (or `http://localhost:7233/health` for the Rust server)

### Point-in-Time Recovery

For point-in-time recovery, combine slab backups with WAL replay:

1. Restore the most recent slab backup
2. Place WAL segments from after the backup in the WAL directory
3. Start the server — it replays WAL entries to reach the desired point
4. Merkle verification ensures state consistency at every step
