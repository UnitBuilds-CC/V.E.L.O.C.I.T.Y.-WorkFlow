# Velocity Workflow — SLA/SLO Definitions

## Service Level Agreement (SLA)

### Availability Target

| Tier | Availability | Max Downtime/Month | Max Downtime/Year |
|------|-------------|-------------------|-------------------|
| Standard | 99.9% | 43.2 minutes | 8.76 hours |
| Premium | 99.95% | 21.6 minutes | 4.38 hours |
| Critical | 99.99% | 4.32 minutes | 52.6 minutes |

### Scope

This SLA applies to the Velocity Workflow gRPC API endpoints:
- **StartWorkflow** — Create new workflow executions
- **SignalWorkflow** — Send signals to running workflows
- **QueryWorkflow** — Query workflow state
- **DescribeWorkflow** — Get workflow details
- **ListWorkflows** — List workflow executions (visibility)

### Exclusions

The following do not count against SLA:
- Scheduled maintenance windows (announced 48h in advance)
- Client-side failures (network, SDK bugs, misconfiguration)
- Third-party dependencies outside Velocity control (cloud provider outages)
- Abuse or usage exceeding rate limits
- Issues in unsupported custom plugins or extensions

---

## Service Level Objectives (SLO)

### 1. Availability SLO

**Target**: 99.9% of gRPC requests return non-5xx over 30-day rolling window.

**Measurement**:
```
Availability = (Total Requests - Error Requests) / Total Requests × 100

Where:
- Total Requests: All gRPC unary calls to Velocity server
- Error Requests: Calls returning HTTP 5xx or gRPC INTERNAL/UNAVAILABLE
- Window: 30-day rolling
```

**Error Budget**: 0.1% = 43.2 minutes/month

### 2. Latency SLO

**Target**: p99 latency < 100ms for StartWorkflow, < 50ms for Signal/Query.

| Operation | p50 Target | p95 Target | p99 Target |
|-----------|-----------|-----------|-----------|
| StartWorkflow | < 10ms | < 50ms | < 100ms |
| SignalWorkflow | < 5ms | < 25ms | < 50ms |
| QueryWorkflow | < 5ms | < 25ms | < 50ms |
| DescribeWorkflow | < 5ms | < 20ms | < 50ms |
| ListWorkflows | < 20ms | < 100ms | < 250ms |

**Measurement**:
- Histogram buckets in Prometheus: `[1, 5, 10, 25, 50, 100, 250, 500, 1000]` ms
- Queried via: `histogram_quantile(0.99, rate(velocity_grpc_request_duration_bucket[5m]))`

### 3. Throughput SLO

**Target**: Single instance handles 1,000 wf/sec sustained without degradation.

| Configuration | Min Throughput | Verified | Source |
|--------------|---------------|----------|--------|
| Single instance (plain gRPC) | 1,000 wf/sec | 4,314 wf/sec | GCE e2-standard-4 |
| Single instance (TLS gRPC) | 800 wf/sec | 947 wf/sec | GCE e2-standard-4 |
| Two instances (combined) | 2,000 wf/sec | 4,340 wf/sec | GCE e2-standard-4 |

> **Note:** Verified numbers are from GCE production benchmarks. A comprehensive 6-engine benchmark (August 2026, Docker Desktop, full durability) confirmed ~17x throughput advantage over Temporal and ~2.4x over DBOS. Memory: ~15 MB Velocity vs ~330 MB Temporal.

### 4. Durability SLO

**Target**: Zero data loss for acknowledged workflows.

- Every workflow StartWorkflow call that returns success MUST be recoverable after crash
- WAL persistence ensures crash recovery within 30 seconds
- PostgreSQL persistence ensures durability across restarts

**Measurement**:
- Start 1000 workflows, kill server, restart, verify all 1000 recoverable
- Target: 100% recovery (zero data loss)

### 5. Recovery SLO

| Scenario | RTO (Recovery Time) | RPO (Recovery Point) |
|----------|---------------------|---------------------|
| Single pod crash | < 30 seconds | Zero data loss |
| PostgreSQL failure | < 5 minutes | < 1 minute of writes |
| Full region failure | < 1 hour | < 6 hours (backup interval) |
| WAL corruption | < 15 minutes | Last successful checkpoint |

---

## Error Budget Policy

### Budget Allocation

| Window | Error Budget | Alert Threshold |
|--------|-------------|-----------------|
| 30-day rolling | 0.1% (43.2 min) | 50% consumed → Warning |
| 7-day rolling | 0.025% (10.8 min) | 75% consumed → Page |

### Budget Exhaustion Actions

When error budget is exhausted:
1. **Freeze deployments** — No new releases until budget recovers
2. **Focus on reliability** — All engineering effort shifts to stability
3. **Post-incident review** — Root cause analysis for any incidents
4. **Budget recovery plan** — Define actions to restore budget

---

## Monitoring & Alerting

### Prometheus Alerts

```yaml
# Availability alert
- alert: HighErrorRate
  expr: |
    sum(rate(grpc_server_handled_total{grpc_code=~"Internal|Unavailable"}[5m]))
    /
    sum(rate(grpc_server_handled_total[5m])) > 0.001
  for: 5m
  labels:
    severity: critical
  annotations:
    summary: "Error rate exceeds 0.1%"

# Latency alert
- alert: HighLatency
  expr: |
    histogram_quantile(0.99,
      sum(rate(velocity_grpc_request_duration_bucket[5m])) by (le)
    ) > 0.1
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "p99 latency exceeds 100ms"

# Throughput drop alert
- alert: LowThroughput
  expr: |
    sum(rate(grpc_server_handled_total[5m])) < 10
  for: 10m
  labels:
    severity: warning
  annotations:
    summary: "Throughput dropped below 10 wf/sec"
```

### Dashboard Panels

1. **Availability**: 1 - (error_rate / total_rate) over 30d
2. **Latency**: p50, p95, p99 for each gRPC method
3. **Throughput**: Requests/sec by method and status code
4. **Error Rate**: 5xx responses / total responses
5. **Resource Usage**: CPU, memory, disk, network per instance

---

## Reporting

### Weekly
- Error budget consumption
- Top 5 latency outliers
- Incident summary

### Monthly
- SLA compliance report
- SLO trend analysis
- Capacity utilization
- Error budget remaining

### Quarterly
- SLA/SLO review and adjustment
- Reliability improvement roadmap
- Capacity planning update

---

*Last updated: August 2026*
*Velocity Workflow v1.0 — SLA/SLO Definitions*
