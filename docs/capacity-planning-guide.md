# Velocity Workflow — Capacity Planning Guide

## Overview

This guide provides sizing recommendations for deploying Velocity Workflow in production based on workload characteristics, throughput requirements, and data retention policies.

## Sizing Matrix

### Single Instance (per pod/container)

| Workload | CPU | Memory | Disk | Throughput |
|----------|-----|--------|------|-----------|
| Light (< 100 wf/sec) | 0.5 cores | 256 MB | 10 GB | ~1,000 wf/sec |
| Medium (100-500 wf/sec) | 1 core | 512 MB | 50 GB | ~2,500 wf/sec |
| Heavy (500-1000 wf/sec) | 2 cores | 1 GB | 100 GB | ~4,300 wf/sec |
| Extreme (> 1000 wf/sec) | 4 cores | 2 GB | 200 GB | ~4,300 wf/sec |

> Note: Single instance throughput caps at ~4,300 wf/sec. For higher throughput, use multiple instances.
>
> **Update (August 2026):** A comprehensive 6-engine benchmark with full durability was completed. Velocity Server showed ~17x throughput advantage over Temporal and ~2.4x over DBOS across 7 workloads. Memory: ~15 MB (Velocity) vs ~330 MB (Temporal) vs ~270 MB (Restate) vs ~68 MB (DBOS). Full results: [`bench/bench-suite/bench_results/comprehensive_bench.md`](../bench/bench-suite/bench_results/comprehensive_bench.md).

### Verified Benchmarks

| Test | Configuration | Result | Source |
|------|--------------|--------|--------|
| Burst (500 wf) | Single instance, plain gRPC | 1,172 wf/sec | GCE e2-standard-4 |
| Concurrent (10×100) | Single instance, plain gRPC | 4,314 wf/sec | GCE e2-standard-4 |
| Sustained (2,000 wf) | Single instance, plain gRPC | 1,285 wf/sec | GCE e2-standard-4 |
| TLS (1,000 wf) | Single instance, TLS gRPC | 947 wf/sec | GCE e2-standard-4 |
| Multi-instance (2×500) | Two instances, concurrent | 4,340 wf/sec combined | GCE e2-standard-4 |
| 6-engine comparison | Docker Desktop, full durability | See comprehensive report | Aug 2026 |

## Memory Sizing

### Formula

```
Memory = Base (128 MB)
       + Active Workflows × 2 KB
       + Workflow History × 0.5 KB per event
       + WAL Buffer (64 MB default)
       + OS/Runtime Overhead (128 MB)
```

### Examples

| Active Workflows | Events/Workflow | Memory Needed |
|-----------------|-----------------|---------------|
| 1,000 | 10 | ~256 MB |
| 10,000 | 50 | ~512 MB |
| 100,000 | 100 | ~2 GB |
| 1,000,000 | 200 | ~16 GB |

### Recommendations

- **Development**: 256 MB
- **Staging**: 512 MB
- **Production (standard)**: 1-2 GB
- **Production (high scale)**: 4-8 GB

## CPU Sizing

### Formula

```
CPU cores = max(
    Throughput / 2000,     # ~2000 wf/sec per core
    Active Workflows / 50000  # Context switching overhead
)
```

### Recommendations

| Scenario | Min Cores | Recommended |
|----------|-----------|-------------|
| Dev/test | 0.5 | 1 |
| Production (low traffic) | 1 | 2 |
| Production (high traffic) | 2 | 4 |
| Production (extreme) | 4 | 8 |

## Disk Sizing

### PostgreSQL Storage

```
Storage = Workflow Records + WAL + Indexes + Overhead

Per workflow:
  - Base record: ~500 bytes
  - Per event: ~200 bytes
  - Indexes: ~100 bytes per event
  - WAL: ~300 bytes per event

Formula:
  Storage = Workflows × (500 + Events × 600) bytes × 1.5 (overhead)
```

### Examples

| Workflows | Events/Workflow | Data Size | With Retention (30d) |
|-----------|----------------|-----------|---------------------|
| 100,000 | 10 | ~1.35 GB | ~1.35 GB |
| 1,000,000 | 50 | ~45 GB | ~15 GB/day → 450 GB |
| 10,000,000 | 100 | ~900 GB | ~120 GB/day → 3.6 TB |

### Disk IOPS

| Workload | Read IOPS | Write IOPS |
|----------|-----------|-----------|
| Light | 100 | 200 |
| Medium | 500 | 1,000 |
| Heavy | 2,000 | 5,000 |
| Extreme | 5,000+ | 10,000+ |

**Recommendation**: Use SSD-backed storage (gp3 for AWS, Premium SSD for Azure).

## Network Sizing

### Bandwidth

```
Per workflow start: ~1 KB request + ~200 bytes response
Per signal: ~500 bytes
Per query: ~200 bytes request + ~1 KB response

Formula:
  Bandwidth = Throughput × Avg Request Size
```

| Throughput | Estimated Bandwidth |
|-----------|-------------------|
| 100 wf/sec | ~100 KB/sec |
| 1,000 wf/sec | ~1 MB/sec |
| 10,000 wf/sec | ~10 MB/sec |

## Horizontal Scaling

### When to Scale Out

Scale out (add instances) when:
- Single instance CPU > 70% sustained
- Single instance throughput approaching 3,000 wf/sec
- Need for geographic distribution
- High availability requirements (min 2 instances)

### Scaling Pattern

```
Instances = ceil(Target Throughput / 3000)

Examples:
  5,000 wf/sec → 2 instances
  15,000 wf/sec → 5 instances
  50,000 wf/sec → 17 instances
```

### Load Balancing

Use round-robin or least-connections load balancing across instances:

```yaml
# Kubernetes Service (load balanced)
apiVersion: v1
kind: Service
metadata:
  name: velocity-grpc
spec:
  selector:
    app: velocity-server
  ports:
  - port: 50051
    protocol: TCP
  type: ClusterIP
---
# For gRPC, use header-based load balancing for better distribution
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  annotations:
    nginx.ingress.kubernetes.io/grpc-backend: "true"
    nginx.ingress.kubernetes.io/load-balance: "round_robin"
```

## PostgreSQL Sizing

### Connection Pool

```
Max Connections = Instances × 20 (per-instance pool)

Recommendation:
  - 1-2 instances: 50 connections
  - 3-5 instances: 100 connections
  - 5-10 instances: 200 connections
```

### PostgreSQL Resources

| Velocity Instances | PG CPU | PG Memory | PG Disk |
|-------------------|--------|-----------|---------|
| 1-2 | 1 core | 2 GB | 50 GB |
| 3-5 | 2 cores | 4 GB | 200 GB |
| 5-10 | 4 cores | 8 GB | 500 GB |
| 10+ | 8 cores | 16 GB | 1 TB |

## Cloud-Specific Recommendations

### AWS

| Component | Service | Size (Standard) | Size (High Scale) |
|-----------|---------|----------------|-------------------|
| Compute | EKS (m6i) | 2× m6i.xlarge | 5× m6i.2xlarge |
| Database | RDS PostgreSQL | db.r6g.large | db.r6g.2xlarge |
| Cache | ElastiCache | cache.r6g.large | cache.r6g.xlarge |
| Storage | EBS gp3 | 100 GB, 3000 IOPS | 1 TB, 10000 IOPS |
| LB | NLB | 1 | 2 (cross-AZ) |

### GCP

| Component | Service | Size (Standard) | Size (High Scale) |
|-----------|---------|----------------|-------------------|
| Compute | GKE (n2) | 2× n2-standard-4 | 5× n2-standard-8 |
| Database | Cloud SQL | db-custom-4-15360 | db-custom-16-61440 |
| Storage | PD SSD | 100 GB | 1 TB |
| LB | Cloud LB | 1 | 2 (multi-region) |

### Azure

| Component | Service | Size (Standard) | Size (High Scale) |
|-----------|---------|----------------|-------------------|
| Compute | AKS (D_v5) | 2× Standard_D4s_v5 | 5× Standard_D8s_v5 |
| Database | Flexible PostgreSQL | GP_Standard_D4ds_v5 | GP_Standard_D16ds_v5 |
| Storage | Managed Disk P30 | 128 GB | P50 (4 TB) |
| LB | Load Balancer | Standard | Standard (HA) |

## Cost Estimation

### AWS (us-east-1, On-Demand, monthly)

| Configuration | Compute | Database | Storage | Total |
|--------------|---------|----------|---------|-------|
| Small (1 instance) | $150 | $130 | $12 | ~$292/mo |
| Medium (3 instances) | $450 | $260 | $50 | ~$760/mo |
| Large (5 instances) | $750 | $520 | $120 | ~$1,390/mo |
| XLarge (10 instances) | $1,500 | $1,040 | $250 | ~$2,790/mo |

### Cost Optimization

- **Reserved Instances**: 40% savings for 1-year commitment
- **Spot Instances**: 60-70% savings for fault-tolerant workloads
- **Graviton/ARM**: 20% savings with better price/performance
- **Auto-scaling**: Scale down during off-peak hours

## Monitoring Capacity

### Key Metrics to Watch

1. **CPU utilization** — Alert at 70%, scale at 80%
2. **Memory usage** — Alert at 75%, OOM risk at 90%
3. **Disk usage** — Alert at 70%, critical at 85%
4. **Disk IOPS** — Alert when approaching provisioned limit
5. **Network throughput** — Alert at 70% of instance limit
6. **Connection count** — Alert at 80% of max_connections
7. **Workflow queue depth** — Alert if growing sustained

### Auto-Scaling Triggers

```yaml
# HPA based on CPU and custom metrics
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: velocity-server
spec:
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Pods
    pods:
      metric:
        name: velocity_workflow_queue_depth
      target:
        type: AverageValue
        averageValue: "1000"
```

---

*Last updated: August 2026*
*Velocity Workflow v1.0 — Capacity Planning Guide*
