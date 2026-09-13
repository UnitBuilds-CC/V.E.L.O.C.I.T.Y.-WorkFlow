# VELOCITY-WorkFlow Kubernetes Deployment Guide

> Deploy all three flavors on Kubernetes with monitoring, benchmarking, and production hardening.

---

## Table of Contents

1. [Overview](#overview)
2. [Quick Start with kind](#quick-start-with-kind)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Manual Deployment](#manual-deployment)
6. [Helm Chart](#helm-chart)
7. [Running Benchmarks on K8s](#running-benchmarks-on-k8s)
8. [Monitoring](#monitoring)
9. [Scaling](#scaling)
10. [Production Checklist](#production-checklist)

---

## Overview

VELOCITY-WorkFlow deploys natively on Kubernetes with all three flavors running side-by-side. The deployment includes:

- **3 Engine Deployments**: Velocity Server (VCTP), Binary (HTTP), Embedded (Postgres)
- **PostgreSQL StatefulSet**: Shared database for embedded mode and persistence
- **2 Benchmark Jobs**: gRPC+HTTP benchmarks and Embedded (pgbench) benchmarks
- **Prometheus + Grafana**: Monitoring stack

---

## Quick Start with kind

For local testing without a cloud cluster, use [kind](https://kind.sigs.k8s.io/) (Kubernetes in Docker):

```bash
# Create a kind cluster
kind create cluster --name velocity-test --wait 60s

# Build the Docker image
docker build -t velocity-server:latest -f server/docker/Dockerfile .

# Load the image into the kind cluster
kind load docker-image velocity-server:latest --name velocity-test

# Deploy with Helm (use kind-specific values)
helm install velocity infra/deploy/helm/velocity/ \
    -f infra/deploy/helm/velocity/kind-values.yaml \
    --namespace velocity-system --create-namespace

# Verify pods
kubectl get pods -n velocity-system
# Expected: velocity-test-xxx (1/1 Running) + velocity-test-postgresql-0 (1/1 Running)

# Port-forward for local access
kubectl port-forward pod/<velocity-pod-name> 5000:5000 50051:50051 -n velocity-system

# Test health
curl http://localhost:5000/health
```

### kind-specific overrides

The `kind-values.yaml` file disables features that require CRDs or multi-node topology:
- `image.pullPolicy: Never` (use locally loaded images)
- `autoscaling.enabled: false` (no metrics-server in kind)
- `topologySpreadConstraints.enabled: false` (single-node cluster)
- `serviceMonitor.enabled: false` (no Prometheus Operator)
- `monitoring.prometheus.enabled: false`
- `networkPolicy.enabled: false`
- `podSecurityContext.runAsUser: 999` (matches Docker image velocity user uid)

### Chaos testing on kind

```bash
# Kill the server pod — new pod starts in ~5s
kubectl delete pod <velocity-pod> -n velocity-system --grace-period=0 --force

# Kill PostgreSQL — server stays healthy, PG recovers via StatefulSet
kubectl delete pod velocity-test-postgresql-0 -n velocity-system --grace-period=0 --force

# Scale to 3 replicas
kubectl scale deployment velocity-test --replicas=3 -n velocity-system

# Rolling restart (zero downtime with 3 replicas)
kubectl rollout restart deployment velocity-test -n velocity-system

# Cleanup
kind delete cluster --name velocity-test
```

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| kubectl | 1.28+ | Kubernetes CLI |
| Helm | 3.14+ | Package management (optional) |
| GKE / any K8s | 1.28+ | Kubernetes cluster |
| Docker | 24+ | Build container images |

---

## Quick Start

### Using the Automated Script

```bash
# Set your GCP project
export PROJECT_ID=velocity-live-test-001

# Run the K8s benchmark suite
bash cloud-bench/cloud_k8s_bench.sh
```

The script:
1. Creates a GKE cluster (or uses existing)
2. Builds and pushes Docker images
3. Applies K8s manifests (all 3 flavors + PostgreSQL)
4. Runs benchmark Jobs inside the cluster
5. Downloads results

### Manual Quick Start

```bash
# Apply all manifests from infra/deploy/k8s/
kubectl apply -f infra/deploy/k8s/namespace.yaml
kubectl apply -f infra/deploy/k8s/rbac.yaml
kubectl apply -f infra/deploy/k8s/postgres.yaml
kubectl apply -f infra/deploy/k8s/prometheus.yaml

# Wait for PostgreSQL to be ready
kubectl wait --for=condition=ready pod -l app=postgres -n velocity-system --timeout=120s

# Deploy the Velocity server (use the Helm chart or Dockerfiles in infra/deploy/)
helm install velocity ./infra/deploy/helm/velocity \
  --namespace velocity-system --create-namespace \
  --set postgres.password=your_secure_password
```

---

## Manual Deployment

### 1. Create Namespace

```bash
kubectl create namespace velocity-system
```

### 2. Deploy PostgreSQL

```bash
kubectl apply -f infra/deploy/k8s/postgres.yaml
```

Wait for PostgreSQL to be ready:
```bash
kubectl wait --for=condition=ready pod -l app=postgres -n velocity-system --timeout=120s
```

### 3. Deploy All Three Flavors

Use the Helm chart or Dockerfiles in `infra/deploy/` to build and deploy each flavor:

```bash
# Build Docker images for each flavor
docker build -f infra/deploy/Dockerfile.classic-server -t velocity-classic:latest .
docker build -f infra/deploy/Dockerfile.embedded-server -t velocity-embedded:latest .
docker build -f infra/deploy/Dockerfile.production-server -t velocity-server:latest .

# Deploy via Helm (recommended)
helm install velocity ./infra/deploy/helm/velocity \
  --namespace velocity-system --create-namespace \
  --set classic.enabled=true \
  --set runtime.enabled=true \
  --set embedded.enabled=true
```

This creates:
- `velocity-server` Deployment + Service (.NET: HTTP on 5000, gRPC on 50051, VCTP on 50052)
- `velocity-rust` Deployment + Service (Rust: VCTP/UDP on 7234)
- `velocity-classic` Deployment + Service (.NET: HTTP on 5000, NMCP/shmem+WS)
- `velocity-embedded` Deployment + Service (.NET: HTTP on 5000, embedded mode with PostgreSQL)
- `postgres` StatefulSet + Service (PostgreSQL on 5432)

### 4. Verify Deployment

```bash
# Check all pods
kubectl get pods -n velocity-system

# Check health endpoints
# .NET server (Velocity Server)
kubectl port-forward svc/velocity-server 5000:5000 50051:50051 -n velocity-system &
# Rust server
kubectl port-forward svc/velocity-rust 7234:7234 -n velocity-system &

curl http://localhost:5000/health
curl http://localhost:7234/health
```

---

## Helm Chart

```bash
# Install with Helm
helm install velocity ./infra/deploy/helm/velocity \
  --namespace velocity-system --create-namespace \
  --set postgres.password=your_secure_password \
  --set server.replicas=3 \
  --set classic.enabled=true \
  --set runtime.enabled=true \
  --set embedded.enabled=true
```

### Helm Values

```yaml
# values.yaml
server:
  replicas: 3
  resources:
    requests:
      cpu: "4"
      memory: "8Gi"
    limits:
      cpu: "16"
      memory: "32Gi"

classic:
  enabled: true
  grpcPort: 7234

runtime:
  enabled: true
  httpPort: 7233

embedded:
  enabled: true
  httpPort: 7233

postgres:
  password: your_secure_password
  storage: 20Gi
```

---

## Running Benchmarks on K8s

### Benchmark Suite B: Kubernetes

The K8s benchmark suite tests all 3 flavor pairs inside the cluster:

| Benchmark | Velocity | Legacy | Protocol |
|-----------|----------|--------|----------|
| VCTP | Velocity Server | Temporal | VCTP (UDP) |
| HTTP | Velocity Binary | Restate | HTTP |
| Embedded | Velocity Embedded | DBOS | HTTP+Postgres |

### Run the Benchmarks

```bash
# Start the benchmark Jobs
kubectl apply -f cloud-bench/k8s/k8s_bench_manifests.yaml -l app=velocity-system-runner
kubectl apply -f cloud-bench/k8s/k8s_bench_manifests.yaml -l app=embedded-bench-runner

# Monitor progress
kubectl get pods -n velocity-system -l job-name=velocity-system-runner
kubectl get pods -n velocity-system -l job-name=embedded-bench-runner

# View logs
kubectl logs -f job/velocity-system-runner -n velocity-system
kubectl logs -f job/embedded-bench-runner -n velocity-system
```

### Collect Results

```bash
# Download results from benchmark Jobs
mkdir -p results/k8s
kubectl cp "velocity-system/$(kubectl get pods -n velocity-system -l app=velocity-system-runner -o jsonpath='{.items[0].metadata.name}'):results/" results/k8s/grpc_http/
kubectl cp "velocity-system/$(kubectl get pods -n velocity-system -l app=embedded-bench-runner -o jsonpath='{.items[0].metadata.name}'):results/" results/k8s/embedded/
```

---

## Monitoring

### Prometheus Metrics

All three flavors export Prometheus metrics at `/metrics`:

```bash
# Port-forward and scrape
# .NET server metrics
kubectl port-forward svc/velocity-server 5000:5000 -n velocity-system &
curl http://localhost:5000/metrics

# Rust server metrics
kubectl port-forward svc/velocity-rust 7234:7234 -n velocity-system &
curl http://localhost:7234/metrics
```

### Grafana Dashboards

Deploy Grafana with pre-built dashboards:

```bash
kubectl apply -f infra/deploy/helm/velocity/templates/
kubectl port-forward svc/grafana 3000:3000 -n velocity-system &
# Open http://localhost:3000 (admin/admin)
```

### Health Checks

```yaml
# .NET server liveness probe
livenessProbe:
  httpGet:
    path: /health
    port: 5000
  initialDelaySeconds: 5
  periodSeconds: 10

# .NET server readiness probe
readinessProbe:
  httpGet:
    path: /health
    port: 5000
  initialDelaySeconds: 3
  periodSeconds: 5

# Rust server liveness probe
livenessProbe:
  httpGet:
    path: /health
    port: 7234
  initialDelaySeconds: 5
  periodSeconds: 10

# Rust server readiness probe
readinessProbe:
  httpGet:
    path: /health
    port: 7234
  initialDelaySeconds: 3
  periodSeconds: 5
```

---

## Scaling

### Horizontal Scaling

```bash
# Scale engine replicas
kubectl scale deployment velocity-classic --replicas=5 -n velocity-system
kubectl scale deployment velocity-runtime --replicas=5 -n velocity-system
```

### Resource Tuning

```yaml
resources:
  requests:
    cpu: "4"
    memory: "8Gi"
  limits:
    cpu: "16"
    memory: "32Gi"
```

---

## Production Checklist

- [ ] Set PostgreSQL password via Secret (not default)
- [ ] Enable TLS on all engine endpoints
- [ ] Configure resource requests and limits
- [ ] Set up Prometheus alerting rules
- [ ] Configure persistent volume for PostgreSQL
- [ ] Enable network policies
- [ ] Set up log aggregation (JSON structured logs)
- [ ] Configure graceful shutdown (terminationGracePeriodSeconds: 30)
- [ ] Enable encryption at rest (AES-256-GCM key rotation)
- [ ] Set X-Request-Id for request correlation
- [ ] Configure body size limits (10 MB default)
- [ ] Set up backup schedule for PostgreSQL
- [ ] Production durability mode enabled (strict fsync enforced)
- [ ] WAL/fsync error propagation verified in logs
