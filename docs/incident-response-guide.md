# Velocity Workflow Incident Response Guide

## Purpose

This guide provides procedures for responding to production incidents involving the Velocity Workflow server.

## Severity Levels

### P0 - Critical (Response Time: 15 minutes)
- Complete service outage
- Data loss or corruption
- Security breach
- All workflow executions failing

### P1 - High (Response Time: 1 hour)
- Partial service degradation (>50% failure rate)
- Performance degradation (>10x latency increase)
- Authentication/authorization failures
- WAL corruption

### P2 - Medium (Response Time: 4 hours)
- Intermittent failures (<50% failure rate)
- Non-critical feature degradation
- Monitoring gaps
- Certificate expiration warnings

### P3 - Low (Response Time: 1 business day)
- Minor bugs
- Documentation issues
- Non-urgent security patches
- Feature requests

## Common Incident Scenarios

### 1. Server Unhealthy / CrashLoopBackOff

**Symptoms:**
- Kubernetes pod in CrashLoopBackOff
- Health check failures: `GET /health` returning non-200
- Container restarting frequently

**Diagnosis:**
```bash
# Check pod status
kubectl get pods -l app.kubernetes.io/name=velocity
kubectl describe pod <pod-name>

# Check logs
kubectl logs <pod-name> --previous
kubectl logs <pod-name> -f

# Check events
kubectl get events --sort-by='.metadata.creationTimestamp' | grep velocity
```

**Resolution:**
1. Check PostgreSQL connectivity:
   ```bash
   kubectl exec -it <pod-name> -- curl -v postgres://velocity:***@velocity-postgres:5432/velocity
   ```

2. Check WAL integrity:
   ```bash
   kubectl exec -it <pod-name> -- ls -la /app/wal/
   ```

3. Restart pod:
   ```bash
   kubectl rollout restart deployment velocity
   ```

4. If WAL corrupted, restore from backup (see Recovery Procedures)

### 2. High Latency / Performance Degradation

**Symptoms:**
- gRPC response time >1s (normal: <100ms)
- Workflow start rate dropping
- CPU/memory usage >80%

**Diagnosis:**
```bash
# Check metrics
kubectl exec -it <pod-name> -- curl http://localhost:5000/metrics

# Check resource usage
kubectl top pod <pod-name>

# Check PostgreSQL performance
kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "SELECT * FROM pg_stat_activity;"
```

**Resolution:**
1. Scale horizontally:
   ```bash
   kubectl scale deployment velocity --replicas=3
   ```

2. Check for slow queries:
   ```bash
   kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "SELECT query, mean_exec_time FROM pg_stat_statements ORDER BY mean_exec_time DESC LIMIT 10;"
   ```

3. Enable query logging:
   ```bash
   kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "ALTER SYSTEM SET log_min_duration_statement = 1000;"
   ```

### 3. Authentication Failures

**Symptoms:**
- gRPC calls returning UNAUTHENTICATED
- JWT validation errors in logs
- Clients unable to connect

**Diagnosis:**
```bash
# Check logs for JWT errors
kubectl logs <pod-name> | grep -i "JWT\|auth"

# Verify JWT configuration
kubectl get configmap velocity-config -o yaml | grep -A5 JWT
```

**Resolution:**
1. Verify JWT signing key matches:
   ```bash
   # Check server config
   kubectl get secret velocity-secrets -o jsonpath='{.data.JWT__SIGNINGKEY}' | base64 -d
   
   # Compare with client configuration
   ```

2. Check token expiration:
   ```bash
   # Decode JWT (use https://jwt.io or kubectl exec with jq)
   echo "<token>" | cut -d. -f2 | base64 -d | jq .
   ```

3. Rotate JWT secret if compromised:
   ```bash
   kubectl create secret generic velocity-secrets --from-literal=JWT__SIGNINGKEY=$(openssl rand -base64 32) --dry-run=client -o yaml | kubectl apply -f -
   kubectl rollout restart deployment velocity
   ```

### 4. TLS Certificate Issues

**Symptoms:**
- TLS handshake failures
- Certificate expired errors
- Clients unable to establish secure connection

**Diagnosis:**
```bash
# Check certificate expiration
kubectl get secret velocity-tls -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -dates

# Test TLS connection
openssl s_client -connect velocity-server:50052 -servername velocity-server
```

**Resolution:**
1. Rotate certificate:
   ```bash
   # Generate new cert (if using cert-manager)
   kubectl delete certificate velocity-tls
   kubectl apply -f cert-manager-certificate.yaml
   
   # Or manually create new secret
   kubectl create secret tls velocity-tls --cert=new-cert.pem --key=new-key.pem --dry-run=client -o yaml | kubectl apply -f -
   ```

2. Restart pods to pick up new cert:
   ```bash
   kubectl rollout restart deployment velocity
   ```

### 5. WAL Corruption

**Symptoms:**
- Server fails to start
- WAL replay errors in logs
- Workflow state inconsistent

**Diagnosis:**
```bash
# Check WAL files
kubectl exec -it <pod-name> -- ls -la /app/wal/

# Check logs for WAL errors
kubectl logs <pod-name> | grep -i "WAL\|replay"
```

**Resolution:**
1. Stop the server:
   ```bash
   kubectl scale deployment velocity --replicas=0
   ```

2. Backup current WAL:
   ```bash
   kubectl exec -it <pod-name> -- tar czf /tmp/wal-backup.tar.gz /app/wal/
   kubectl cp <pod-name>:/tmp/wal-backup.tar.gz ./wal-backup.tar.gz
   ```

3. Restore from last known good state:
   ```bash
   # Restore PostgreSQL from backup
   kubectl exec -it velocity-postgres-0 -- psql -U velocity < backup.sql
   
   # Clear WAL
   kubectl exec -it <pod-name> -- rm -rf /app/wal/*
   ```

4. Restart server:
   ```bash
   kubectl scale deployment velocity --replicas=2
   ```

## Recovery Procedures

### Database Backup and Restore

**Backup:**
```bash
# Create backup
kubectl exec -it velocity-postgres-0 -- pg_dump -U velocity velocity > backup-$(date +%Y%m%d-%H%M%S).sql

# Verify backup
wc -l backup-*.sql
head -20 backup-*.sql
```

**Restore:**
```bash
# Create restore database
kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "CREATE DATABASE velocity_restore;"

# Restore data
cat backup.sql | kubectl exec -i velocity-postgres-0 -- psql -U velocity velocity_restore

# Verify restore
kubectl exec -it velocity-postgres-0 -- psql -U velocity velocity_restore -c "SELECT COUNT(*) FROM workflow_executions;"

# Swap databases (if needed)
kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "ALTER DATABASE velocity RENAME TO velocity_old;"
kubectl exec -it velocity-postgres-0 -- psql -U velocity -c "ALTER DATABASE velocity_restore RENAME TO velocity;"
```

### WAL Recovery

**Manual WAL Replay:**
```bash
# Stop server
kubectl scale deployment velocity --replicas=0

# Check WAL integrity
kubectl run wal-check --image=velocity-server:latest --rm -it --restart=Never -- ls -la /app/wal/

# Force WAL replay (server does this automatically on startup)
kubectl scale deployment velocity --replicas=2

# Monitor replay
kubectl logs -f deployment/velocity | grep -i "WAL\|replay"
```

## Escalation Matrix

| Severity | Primary | Secondary | Executive |
|----------|---------|-----------|-----------|
| P0 | On-call engineer | Engineering manager | CTO |
| P1 | On-call engineer | Tech lead | VP Engineering |
| P2 | On-call engineer | Team lead | - |
| P3 | Assigned engineer | - | - |

## Communication Templates

### Initial Incident Notification
```
Subject: [P0] Velocity Workflow Service Outage

Status: Investigating
Impact: All workflow executions failing
Started: <timestamp>

We are aware of an issue with the Velocity Workflow service. Our team is actively investigating.

Next update: <15 minutes>
```

### Update Notification
```
Subject: [P0] Velocity Workflow Service Outage - Update

Status: <Investigating | Identified | Monitoring | Resolved>
Impact: <description>
Started: <timestamp>

<What we know>
<What we're doing>
<Expected resolution time>

Next update: <time>
```

### Resolution Notification
```
Subject: [P0] Velocity Workflow Service Outage - Resolved

Status: Resolved
Impact: <duration>
Started: <timestamp>
Resolved: <timestamp>

Root cause: <description>
Resolution: <what was done>
Prevention: <how we'll prevent this in the future>

Post-mortem scheduled: <date>
```

## Post-Incident Review

After every P0/P1 incident, conduct a blameless post-mortem within 5 business days:

1. **Timeline**: Detailed sequence of events
2. **Impact**: Quantify affected workflows, duration, severity
3. **Root Cause**: Technical explanation of what failed
4. **Detection**: How we found out (monitoring, user report, etc.)
5. **Resolution**: Steps taken to fix
6. **Prevention**: Action items to prevent recurrence
7. **Lessons Learned**: What went well, what could improve

## Contact Information

- **On-call**: <phone/email>
- **Engineering manager**: <phone/email>
- **Database team**: <phone/email>
- **Security team**: <phone/email>

## Runbooks

- [Deployment Guide](./deployment.md)
- [Backup Procedures](./backup.md)
- [Monitoring Setup](./monitoring.md)
- [Security Hardening](./security.md)
