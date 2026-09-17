# Velocity Workflow — Production Readiness Guide

## Overview

This guide covers the final steps needed to deploy Velocity Workflow to production, including encryption, secrets management, certificate rotation, disaster recovery, and operational checklists.

---

## 1. Encryption at Rest

### 1.1 PostgreSQL Data Encryption

**Option A: Filesystem-Level Encryption (Recommended for most deployments)**

```bash
# Enable dm-crypt/LUKS on the data volume
# For Kubernetes: use encrypted persistent volumes

# AWS EBS encryption (automatic):
# Enable EBS encryption by default in your AWS account settings
# All new EBS volumes will be encrypted with AWS-managed keys

# GCP Persistent Disk encryption (automatic):
# GCP encrypts all data at rest by default with Google-managed keys
# For customer-managed keys (CMEK):
gcloud compute disks create velocity-data \
  --kms-key=projects/PROJECT/locations/REGION/keyRings/RING/cryptoKeys/KEY
```

**Option B: PostgreSQL pgcrypto Extension**

```sql
-- Enable pgcrypto
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Encrypt sensitive columns
-- Example: encrypt workflow input/output
UPDATE workflow_records
SET input_data = pgp_sym_encrypt(input_data::text, 'encryption_key')::bytea
WHERE input_data IS NOT NULL;
```

**Option C: Transparent Data Encryption (TDE)**

For PostgreSQL 16+, use the `pg_tde` extension:

```sql
-- Install pg_tde (requires server restart)
CREATE EXTENSION IF NOT EXISTS pg_tde;

-- Configure encryption key
SELECT pg_tde_add_database_key_provider_file('file-provider', '/path/to/keyfile');
SELECT pg_tde_set_server_key_using_provider('file-provider', 'master-key');
```

### 1.2 WAL Encryption

WAL (Write-Ahead Log) files contain raw data changes. Encrypt them:

```bash
# PostgreSQL WAL encryption via pgcrypto
# Configure in postgresql.conf:
# wal_level = replica
# archive_mode = on

# For cloud deployments, use encrypted storage for WAL archives
aws s3 cp wal_archive/ s3://velocity-wal-backup/ --sse aws:kms
```

### 1.3 Volume Encryption (Docker)

```yaml
# docker-compose.production.yml
services:
  postgres:
    volumes:
      - type: volume
        source: velocity-data
        target: /var/lib/postgresql/data
        volume:
          # Use encrypted Docker volume
          driver_opts:
            type: luks
            o: encrypt

volumes:
  velocity-data:
    driver: local
    driver_opts:
      type: luks
```

### 1.4 Kubernetes Encrypted Volumes

```yaml
# Encrypted EBS volume (AWS)
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: encrypted-gp3
provisioner: ebs.csi.aws.com
parameters:
  type: gp3
  encrypted: "true"
  kmsKeyId: "arn:aws:kms:us-east-1:123456789:key/your-key-id"
reclaimPolicy: Retain
---
# Or use Sealed Secrets for full-disk encryption
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: velocity-data
spec:
  storageClassName: encrypted-gp3
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 50Gi
```

---

## 2. Secrets Management

### 2.1 Kubernetes Secrets (Built-in)

```bash
# Create secrets manually
kubectl create secret generic velocity-db \
  --from-literal=password='your-strong-password' \
  --from-literal=connection-string='Host=db;Port=5432;Database=velocity;Username=velocity;Password=your-strong-password'

kubectl create secret generic velocity-jwt \
  --from-literal=signing-key='your-256-bit-secret-key-min-32-chars' \
  --from-literal=issuer='velocity-workflow' \
  --from-literal=audience='velocity-workflow-api'

kubectl create secret generic velocity-tls \
  --from-file=tls.crt=/path/to/server.crt \
  --from-file=tls.key=/path/to/server.key
```

### 2.2 Helm Values with External Secrets

```yaml
# values-production.yaml
postgresql:
  auth:
    existingSecret: velocity-db
    existingSecretKey: password

auth:
  jwtIssuer: velocity-workflow
  jwtAudience: velocity-workflow-api
  existingSecret: velocity-jwt
  existingSecretKey: signing-key

tls:
  enabled: true
  secretName: velocity-tls
  certManager:
    enabled: true
    email: admin@velocity.io
    issuer: prod
```

### 2.3 External Secrets Operator (AWS Secrets Manager)

```yaml
# Install External Secrets Operator
# helm install external-secrets external-secrets/external-secrets

apiVersion: external-secrets.io/v1beta1
kind: SecretStore
metadata:
  name: aws-secrets-manager
spec:
  provider:
    aws:
      service: SecretsManager
      region: us-east-1
      auth:
        jwt:
          serviceAccountRef:
            name: velocity-external-secrets
---
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: velocity-db-credentials
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: aws-secrets-manager
    kind: SecretStore
  target:
    name: velocity-db
    creationPolicy: Owner
  data:
    - secretKey: password
      remoteRef:
        key: production/velocity/database
        property: password
---
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: velocity-jwt-signing-key
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: aws-secrets-manager
    kind: SecretStore
  target:
    name: velocity-jwt
    creationPolicy: Owner
  data:
    - secretKey: signing-key
      remoteRef:
        key: production/velocity/jwt
        property: signing_key
```

### 2.4 HashiCorp Vault Integration

```yaml
# Vault Kubernetes auth
apiVersion: external-secrets.io/v1beta1
kind: SecretStore
metadata:
  name: vault-backend
spec:
  provider:
    vault:
      server: "https://vault.example.com"
      path: "velocity"
      version: "v2"
      auth:
        kubernetes:
          mountPath: "kubernetes"
          role: "velocity-role"
          serviceAccountRef:
            name: velocity-vault-sa
---
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: velocity-all-secrets
spec:
  refreshInterval: 15m
  secretStoreRef:
    name: vault-backend
    kind: SecretStore
  target:
    name: velocity-combined-secrets
    creationPolicy: Owner
  data:
    - secretKey: db-password
      remoteRef:
        key: database/credentials
        property: password
    - secretKey: jwt-signing-key
      remoteRef:
        key: jwt/signing-key
        property: key
```

---

## 3. Certificate Rotation

### 3.1 Automatic Rotation with cert-manager

```yaml
# cert-manager automatically handles certificate rotation
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: velocity-tls
  namespace: velocity
spec:
  secretName: velocity-tls
  duration: 2160h    # 90 days
  renewBefore: 360h  # Renew 15 days before expiry
  issuerRef:
    name: letsencrypt-prod
    kind: ClusterIssuer
  dnsNames:
    - velocity.example.com
---
# cert-manager will:
# 1. Monitor certificate expiry
# 2. Request new certificate before expiry
# 3. Update the Kubernetes secret
# 4. Trigger pod rollout via deployment annotation
```

### 3.2 Manual Certificate Rotation

```bash
# Step 1: Generate new certificate
openssl req -x509 -nodes -days 365 \
  -newkey rsa:2048 \
  -keyout tls.key \
  -out tls.crt \
  -subj "/CN=velocity.example.com"

# Step 2: Update Kubernetes secret
kubectl create secret tls velocity-tls \
  --cert=tls.crt \
  --key=tls.key \
  --dry-run=client -o yaml | kubectl apply -f -

# Step 3: Restart pods to pick up new certificate
kubectl rollout restart deployment/velocity-server -n velocity

# Step 4: Verify new certificate
kubectl get secret velocity-tls -n velocity -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -dates
```

### 3.3 gRPC TLS Certificate Rotation

```bash
# For gRPC TLS endpoint (port 50052)
# Generate new PFX certificate
dotnet dev-certs https -ep grpc-cert.pfx -p 'new-password'

# Export PEM for clients
openssl pkcs12 -in grpc-cert.pfx -clcerts -nokeys -out grpc-cert.pem

# Update Kubernetes secret
kubectl create secret generic grpc-tls \
  --from-file=certificate=grpc-cert.pfx \
  --from-literal=password='new-password' \
  --dry-run=client -o yaml | kubectl apply -f -

# Restart server
kubectl rollout restart deployment/velocity-server -n velocity

# Distribute new PEM to clients
# Clients must update their grpc-cert.pem to trust the new certificate
```

### 3.4 Certificate Monitoring

```bash
# Check certificate expiry
kubectl get secret velocity-tls -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -noout -enddate

# Set up Prometheus alert for certificate expiry
# Add to Prometheus rules:
# - alert: CertificateExpiringSoon
#   expr: (x509_cert_not_after{namespace="velocity"} - time()) < 86400 * 15
#   labels:
#     severity: warning
#   annotations:
#     summary: "TLS certificate expires in less than 15 days"
```

---

## 4. Disaster Recovery

### 4.1 Backup Strategy

**Automated PostgreSQL Backups:**

```bash
#!/bin/bash
# /opt/velocity/backup.sh
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_DIR="/backups/velocity"
RETENTION_DAYS=30

# Create backup
docker exec velocity-postgres pg_dump -U velocity -F c velocity > "${BACKUP_DIR}/velocity_${TIMESTAMP}.dump"

# Compress
gzip "${BACKUP_DIR}/velocity_${TIMESTAMP}.dump"

# Upload to S3
aws s3 cp "${BACKUP_DIR}/velocity_${TIMESTAMP}.dump.gz" \
  "s3://velocity-backups/postgres/${TIMESTAMP}.dump.gz" \
  --sse aws:kms

# Clean old local backups
find "${BACKUP_DIR}" -name "*.dump.gz" -mtime +${RETENTION_DAYS} -delete

echo "Backup completed: velocity_${TIMESTAMP}.dump.gz"
```

**Kubernetes CronJob:**

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: velocity-backup
spec:
  schedule: "0 */6 * * *"  # Every 6 hours
  jobTemplate:
    spec:
      template:
        spec:
          containers:
          - name: backup
            image: postgres:16-alpine
            command:
            - /bin/sh
            - -c
            - |
              pg_dump -h velocity-postgresql -U velocity -F c velocity | \
              gzip | \
              aws s3 cp - s3://velocity-backups/${HOSTNAME}/$(date +%Y%m%d_%H%M%S).dump.gz --sse aws:kms
            env:
            - name: PGPASSWORD
              valueFrom:
                secretKeyRef:
                  name: velocity-db
                  key: password
          restartPolicy: OnFailure
```

### 4.2 Restore Procedure

```bash
# Step 1: Stop the Velocity server
kubectl scale deployment/velocity-server --replicas=0 -n velocity

# Step 2: Restore database
aws s3 cp s3://velocity-backups/postgres/20260828_120000.dump.gz - | \
  gunzip | \
  kubectl exec -i velocity-postgresql-0 -n velocity -- \
  pg_restore -U velocity -d velocity --clean --if-exists

# Step 3: Verify restore
kubectl exec velocity-postgresql-0 -n velocity -- \
  psql -U velocity -c "SELECT COUNT(*) FROM workflow_records;"

# Step 4: Restart Velocity server
kubectl scale deployment/velocity-server --replicas=2 -n velocity

# Step 5: Verify health
kubectl rollout status deployment/velocity-server -n velocity
curl -s http://velocity-server:5000/health
```

### 4.3 Cross-Region Replication

**PostgreSQL Streaming Replication:**

```bash
# Primary (us-east-1)
# postgresql.conf
wal_level = replica
max_wal_senders = 10
wal_keep_size = 1GB

# Create replication slot
psql -U velocity -c "SELECT pg_create_physical_replication_slot('replica_west');"

# Standby (us-west-2)
# postgresql.conf
primary_conninfo = 'host=primary.us-east-1.rds.amazonaws.com port=5432 user=replicator password=xxx'
primary_slot_name = 'replica_west'
hot_standby = on
```

**AWS RDS Multi-Region Read Replica:**

```bash
# Create cross-region read replica
aws rds create-db-instance-read-replica \
  --db-instance-identifier velocity-db-replica \
  --source-db-instance-identifier velocity-db-primary \
  --region us-west-2 \
  --kms-key-id arn:aws:kms:us-west-2:123456:key/replica-key

# Promote to primary during failover
aws rds promote-read-replica \
  --db-instance-identifier velocity-db-replica
```

### 4.4 Failover Runbook

**Scenario: Primary Database Failure**

1. **Detect**: Monitoring alerts on database connectivity
2. **Assess**: Check if primary can be recovered
   ```bash
   kubectl describe pod velocity-postgresql-0 -n velocity
   kubectl logs velocity-postgresql-0 -n velocity --tail=50
   ```
3. **Failover** (if primary unrecoverable):
   ```bash
   # Promote replica
   kubectl exec velocity-postgresql-replica-0 -n velocity -- \
     psql -c "SELECT pg_promote();"
   
   # Update connection string
   kubectl patch secret velocity-db -p '{"data":{"connection-string":"<base64-new-connstring>"}}'
   
   # Restart application
   kubectl rollout restart deployment/velocity-server -n velocity
   ```
4. **Verify**: Confirm application health
   ```bash
   kubectl rollout status deployment/velocity-server -n velocity
   curl -s http://velocity-server:5000/health
   ```
5. **Post-incident**: Review logs, update runbook

---

## 5. Production Checklist

### Pre-Deployment

- [ ] PostgreSQL password changed from default
- [ ] JWT signing key is cryptographically random (min 32 chars)
- [ ] TLS certificates from trusted CA (not self-signed)
- [ ] Database backups configured and tested
- [ ] Monitoring/alerting configured (Prometheus, Grafana)
- [ ] Log aggregation configured (ELK, Loki, CloudWatch)
- [ ] Resource limits set (CPU, memory)
- [ ] Horizontal pod autoscaler configured
- [ ] Network policies restrict ingress/egress
- [ ] Pod disruption budgets configured
- [ ] Service accounts follow least privilege
- [ ] Secrets stored in external secret manager (not in values.yaml)
- [ ] Disk encryption enabled for all persistent volumes
- [ ] Database connection uses SSL/TLS

### Deployment

- [ ] Helm chart values reviewed for production
- [ ] Image tag pinned (not `latest`)
- [ ] Rolling update strategy configured
- [ ] Readiness/liveness probes configured
- [ ] Graceful shutdown period configured
- [ ] Multiple replicas deployed (min 2)
- [ ] Pod anti-affinity configured (spread across nodes)

### Post-Deployment

- [ ] Health endpoint returns 200
- [ ] gRPC endpoints responding
- [ ] TLS certificate valid
- [ ] Prometheus metrics endpoint accessible
- [ ] Test workflow execution succeeds
- [ ] Backup job runs successfully
- [ ] Alert notifications working
- [ ] Runbook accessible to on-call team

### Ongoing Operations

- [ ] Weekly: Review backup success
- [ ] Monthly: Test restore procedure
- [ ] Quarterly: Conduct failover drill
- [ ] Quarterly: Review and rotate secrets
- [ ] Quarterly: Update base images for security patches
- [ ] Annually: Review disaster recovery plan
- [ ] Annually: Penetration testing

---

## 6. Performance Tuning

### PostgreSQL

```sql
-- Recommended production settings
ALTER SYSTEM SET shared_buffers = '4GB';          -- 25% of RAM
ALTER SYSTEM SET effective_cache_size = '12GB';   -- 75% of RAM
ALTER SYSTEM SET work_mem = '64MB';
ALTER SYSTEM SET maintenance_work_mem = '2GB';
ALTER SYSTEM SET wal_buffers = '64MB';
ALTER SYSTEM SET max_connections = 200;
ALTER SYSTEM SET checkpoint_completion_target = 0.9;
ALTER SYSTEM SET random_page_cost = 1.1;          -- For SSD storage
SELECT pg_reload_conf();
```

### Velocity Server

```yaml
# values-production.yaml
replicaCount: 3

resources:
  limits:
    cpu: 2000m
    memory: 2Gi
  requests:
    cpu: 500m
    memory: 512Mi

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 10
  targetCPUUtilization: 70
  targetMemoryUtilization: 80
```

---

## 7. Security Hardening

### Container Security

```yaml
# Pod security context
securityContext:
  runAsNonRoot: true
  runAsUser: 1000
  fsGroup: 1000
  seccompProfile:
    type: RuntimeDefault

# Container security context
containerSecurityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop:
      - ALL
```

### Network Security

```yaml
# NetworkPolicy - restrict access
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: velocity-server
spec:
  podSelector:
    matchLabels:
      app: velocity-server
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          name: velocity-clients
    ports:
    - port: 5000   # HTTP (.NET server)
    - port: 50051  # gRPC (.NET server)
    - port: 50052  # gRPC+TLS (.NET server)
    # Add port 7234 if Rust VCTP server is deployed
    # - port: 7234  # VCTP (Rust server)
  egress:
  - to:
    - podSelector:
        matchLabels:
          app: velocity-postgresql
    ports:
    - port: 5432
```

---

## Data-Plane Security — Full Reference

Every remote-reachable transport enforces authentication with constant-time comparisons. This section covers the server flavor (`velocity-workflow-server`) which exposes gRPC, VCTP/UDP, and health HTTP endpoints.

### Server Flavor Security Configuration

```bash
cargo run --release -p velocity-workflow-server -- \
  # Authentication (enforced on gRPC + VCTP/UDP data planes)
  --api-keys "key1,key2" \              # Static API keys (comma-separated)
  --jwt-secret "your-hs256-secret" \    # JWT HS256 validation secret
  --jwt-issuer "velocity-workflow" \    # Expected JWT issuer claim
  --jwt-audience "velocity-workflow-api" \ # Expected JWT audience claim
  
  # TLS / mTLS
  --tls-cert /certs/server.crt \        # TLS certificate PEM
  --tls-key /certs/server.key \         # TLS private key PEM
  --mtls-ca-cert /certs/ca.crt \        # mTLS: require client certs signed by this CA
  
  # Rate Limiting
  --rate-limit-burst 100 \              # Max tokens per client (burst)
  --rate-limit-refill 10.0 \            # Tokens/second refill rate
  
  # Audit & Metrics
  --audit-enabled \                     # Emit velocity_audit events
  --metrics-token "prometheus-bearer"   # Bearer token for /metrics endpoint
```

### Transport Security Matrix

| Transport | Auth | Rate Limiting | Audit Events |
|:----------|:-----|:--------------|:-------------|
| **gRPC** | API keys + JWT HS256 | Per-credential token bucket | `grpc_auth_denied`, `grpc_auth_rate_limited` |
| **VCTP/UDP** | API keys + JWT HS256 | Per-client-address token bucket | `vctp_auth_denied` |
| **NMCP WebSocket** (binary/embedded) | API keys | — | `nmcp_ws_auth_denied` |
| **Health HTTP** | `/metrics` authenticated | Rate-limited | Audit events when enabled |

### Audit Events

When `--audit-enabled` is set, the server emits structured events on the `velocity_audit` target:

- `grpc_auth_denied` — gRPC authentication failure (method, client identity)
- `grpc_auth_rate_limited` — gRPC brute-force throttling (credential key)
- `vctp_auth_denied` — VCTP/UDP authentication failure (method, client address)
- `nmcp_ws_auth_denied` — NMCP WebSocket handshake rejection (remote URI)

Credentials are truncated to 20 characters in audit events to prevent secret leakage.

### SDK Authentication

See [SDK Guide](sdk_guide.md#authentication) for language-specific examples.

---

## Operational Verification — September 2026

### Docker Image Verification
- Non-root: runs as `velocity` user (uid=999, gid=999)
- Self-signed TLS: auto-generated at build time via OpenSSL (PFX format for Kestrel)
- Health check: Docker HEALTHCHECK directive monitors `/health` on HTTP port
- Three endpoints verified: HTTP :5000, gRPC :50051, gRPC+TLS :50052
- Metrics: 20+ Prometheus-format metrics exposed on `/metrics`

### Penetration Testing (30/30 pass)
- Authentication bypass (3/3)
- JWT validation: expiry, claims, forged signatures (5/5)
- RBAC enforcement: role-based method access (4/4)
- REST API security: input validation, auth headers (3/3)
- Information disclosure: stack traces, debug endpoints (2/2)
- Rate limiting: per-credential throttling (3/3)
- Namespace isolation (2/2)
- Input validation: oversized payloads, malformed IDs (3/3)
- Transport security: TLS enforcement, insecure rejection (3/3)
- DoS resistance: connection flooding, slow reads (2/2)

### Chaos Engineering (6/6 phases survived)
- PostgreSQL I/O stall (5s pause): server continued serving requests
- Network partition (3s): gRPC connections dropped, recovered automatically
- Burst after recovery: 500/500 workflows at 1,332 wf/sec
- PostgreSQL hard kill: server stayed healthy, in-memory operations continued
- PostgreSQL restart: server reconnected within 1s
- Final stability: all operations normal after chaos

### Soak Testing
- 306,347 workflows over 300 seconds
- 0 failures, 1,021 wf/sec sustained average
- No memory leaks, no connection exhaustion

### DR Failover
- 5,000 workflows loaded at 1,293 wf/sec
- PostgreSQL killed mid-load
- Server stayed healthy throughout
- Recovery time: 1 second after PG restart
- Post-recovery throughput: 761 wf/sec

### Kubernetes (kind v1.36.1)
- Helm deployment: 42 templates, 679-line values.yaml, renders cleanly
- Pod kill: new pod running in 5s
- PostgreSQL pod kill: server stayed healthy
- Scale 1→3: all pods Ready in 20s
- Rolling restart: zero-downtime across 3 replicas
- Scale 3→1 + batch: 50/50 workflows, 0 failures

---

*Last updated: September 2026*
*Velocity Workflow v1.0 — Production Deployment Guide*
