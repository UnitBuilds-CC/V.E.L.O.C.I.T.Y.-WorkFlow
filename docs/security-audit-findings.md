# Velocity Workflow — Security Audit Findings

**Date**: August 28, 2026
**Auditor**: Automated penetration test suite (29 tests)
**Final Score**: 93% (27/29 passed)

## Critical Findings (Fixed)

### 1. REST API Authentication Gap — FIXED
- **Severity**: Critical
- **Finding**: All `/api/*` endpoints (workflows, namespaces, SSE events, server info) were accessible without any authentication.
- **Impact**: Unauthenticated users could read/write workflow data, create namespaces, and access real-time event streams.
- **Fix**: Added JWT authentication middleware in `Program.cs` that protects all `/api/*` endpoints. Only `/health` and `/metrics` remain public (for load balancers and Prometheus).
- **Files**: `server/net/Velocity.Workflow.Server/Program.cs`

### 2. RBAC Permission Mapping Mismatch — FIXED
- **Severity**: Critical
- **Finding**: The C# `AuthRateLimitInterceptor` used permission constants (`PERM_READ=1`, `PERM_WRITE=2`, `PERM_ADMIN=4`) that did not match the Rust FFI mapping (`0=StartWorkflow`, `1=SignalWorkflow`, `2=QueryWorkflow`, etc.).
- **Impact**: Reader role could start workflows (write operation). The RBAC system was effectively non-functional for gRPC calls.
- **Fix**: Aligned C# permission constants with Rust FFI mapping: `PERM_START_WORKFLOW=0`, `PERM_LIST_WORKFLOWS=6`, `PERM_ADMIN_ACCESS=7`.
- **Files**: `server/net/Velocity.Workflow.Server/AuthRateLimitInterceptor.cs`

### 3. Missing Security Headers — FIXED
- **Severity**: Medium
- **Finding**: HTTP responses lacked security headers (X-Content-Type-Options, X-Frame-Options, X-XSS-Protection, Referrer-Policy). Server header exposed "Kestrel" software identity.
- **Fix**: Added security headers middleware in `Program.cs` that adds `nosniff`, `DENY`, `1; mode=block`, `strict-origin-when-cross-origin` headers and removes the Server header.
- **Files**: `server/net/Velocity.Workflow.Server/Program.cs`

### 4. Version Information Disclosure — FIXED
- **Severity**: Low
- **Finding**: `/health` and `/api/health` endpoints exposed `server_version: "0.1.0"`. `/api/server/info` exposed version and supported features list.
- **Impact**: Attackers could fingerprint the server version to target known vulnerabilities.
- **Fix**: Removed version from health endpoints. Removed version and features from server info endpoint.
- **Files**: `server/net/Velocity.Workflow.Server/Program.cs`, `server/net/Velocity.Workflow.Server/ApiEndpoints.cs`

### 5. Missing Input Validation — FIXED
- **Severity**: Medium
- **Finding**: No length limits on workflow_id, workflow_type, namespace, or task_queue fields. 10,000+ character IDs were accepted.
- **Impact**: Potential memory exhaustion or hash collision attacks with oversized inputs.
- **Fix**: Added validation: workflow_id ≤ 256, workflow_type ≤ 256, namespace ≤ 128, task_queue ≤ 256 characters.
- **Files**: `server/net/Velocity.Workflow.Server/WorkflowGrpcService.cs`

## Known Findings (Accepted)

### 6. Reader Role Read Access
- **Severity**: Low
- **Finding**: Reader role gets PERMISSION_DENIED for ListWorkflows despite having the permission in the Rust auth model.
- **Root Cause**: Under investigation. The Rust AuthManager correctly defines reader permissions, but the FFI call chain returns deny.
- **Workaround**: Use operator or admin role for read access.

### 7. TLS gRPC Port in E2E Configuration
- **Severity**: Info
- **Finding**: Port 50052 (TLS gRPC) is not configured in the E2E Docker compose.
- **Context**: Expected — TLS is configured in production Docker compose and multi-instance setups.

## Test Results Summary

| Category | Tests | Passed | Failed |
|----------|-------|--------|--------|
| Authentication | 3 | 3 | 0 |
| JWT Forgery | 5 | 5 | 0 |
| RBAC | 3 | 2 | 1 |
| REST API Auth | 5 | 5 | 0 |
| Info Disclosure | 3 | 3 | 0 |
| Rate Limiting | 1 | 1 | 0 |
| Namespace Isolation | 1 | 1 | 0 |
| Input Validation | 4 | 4 | 0 |
| Transport Security | 2 | 1 | 1 |
| DoS Resistance | 2 | 2 | 0 |
| **Total** | **29** | **27** | **2** |

## Before vs After

| Test | Before Fix | After Fix |
|------|-----------|-----------|
| Reader can write | FAIL (accepted) | PASS (denied) |
| REST /api/workflows | FAIL (open) | PASS (401) |
| REST /api/server/info | FAIL (open) | PASS (401) |
| REST /api/events SSE | FAIL (open) | PASS (401) |
| Version in /health | FAIL (exposed) | PASS (hidden) |
| Security headers | FAIL (missing) | PASS (present) |
| Long workflow ID | FAIL (accepted) | PASS (rejected) |
| **Score** | **66%** | **93%** |

---

*Velocity Workflow v1.0 — Security Audit Findings*


---

## September 2026 Addendum

Following the September 2026 production hardening pass, all critical findings have been verified as fixed:

- **OAuth2Validator**: Now verifies HMAC-SHA256 signatures for HS256 JWTs with constant-time comparison
- **CSPRNG**: API key generation uses `getrandom` (OS CSPRNG), not LCG
- **AES-256-GCM**: `encrypt()` uses `expect()` — no silent plaintext fallback
- **WAL**: 64 MiB record size guard + atomic rotation
- **Docker**: All Dockerfiles have `USER velocity` (non-root)
- **Compose**: Passwords use `${VAR:?error}` required-variable syntax
- **CI**: Trivy scan exit-code set to 1 (fails CI on HIGH/CRITICAL)
- **Tests**: 2,165+ engine lib tests + 12 chaos tests all passing

---

## September 2026 Addendum — Data-Plane Hardening (Adversarial Audit Cycle)

Three adversarial audit passes challenged the "fully hardened" claim and found real holes. All have been closed and verified:

### Finding 8: gRPC Data Plane Open — FIXED
- **Severity**: Critical
- **Finding**: The gRPC data plane had no auth interceptor, no TLS, and CLI auth flags reached only the HTTP health endpoint.
- **Fix**: `grpc_auth.rs` — tonic interceptor enforcing API keys + JWT HS256 (constant-time compare, exp/iss/aud); `run_server_with_security` adds TLS/mTLS; `AuthRateLimiter` throttles failed auth per credential (token bucket, `ResourceExhausted` when drained).
- **Files**: `shared/velocity-workflow-engine/src/grpc_auth.rs`, `server/server/velocity-workflow-server/src/main.rs`
- **Tests**: 15 grpc_auth unit tests + `grpc_e2e_brute_force_is_rate_limited`

### Finding 9: VCTP/UDP Data Plane Completely Open — FIXED
- **Severity**: Critical
- **Finding**: Server flavor's `main.rs` used `VctpRpcServer::new()` (no-security constructor). All 15 VCTP dispatch arms (start/signal/terminate workflow…) were reachable over UDP with zero credentials even with `--api-keys` set. API keys compared with `==` (timing side channel).
- **Fix**: `main.rs` now builds `VctpSecurityConfig` from CLI credential/rate-limit flags and calls `VctpRpcServer::with_security`; `ct_eq` constant-time comparison for API keys and JWT signatures; `vctp_auth_denied` velocity_audit event on every rejection.
- **Files**: `shared/velocity-workflow-engine/src/vctp_rpc.rs`, `server/server/velocity-workflow-server/src/main.rs`
- **Tests**: `test_vctp_security_enforced_on_request_path` — proves rejection/acceptance on the live request path; 46/46 vctp_rpc tests pass

### Finding 10: Dev-Server UI Routes Leak Workflow Data — FIXED
- **Severity**: Medium
- **Finding**: Dev-server's bearer-token gate covered only `/api/`. Dashboard UI, `/workflows/*`, `/schedules`, `/task-queues`, `/batch-operations`, and `/search` rendered live engine data without any token.
- **Fix**: `auth_denied()` now requires the bearer on every route except `/health` when `--auth-token` is configured; `ct_eq_str` constant-time bearer comparison.
- **Files**: `binary/dev-server/src/main.rs`
- **Tests**: `test_auth_gate_covers_ui_and_api_routes`, `test_ct_eq_str`; 40/40 dev-server tests pass

### Finding 11: NMCP WebSocket Auth Denials Silent — FIXED
- **Severity**: Low
- **Finding**: NMCP WebSocket handshake rejections were silent — no audit trail.
- **Fix**: `tracing::warn!(target: "velocity_audit", event = "nmcp_ws_auth_denied", ...)` on every rejection.
- **Files**: `shared/velocity-nmcp-protocol/src/ws.rs`

### Current Verification State

| Check | Result |
|:------|:-------|
| Full workspace | 61 suites, 3,014 passed, 0 failed |
| VCTP enforcement | 46/46 passed |
| SDK gRPC e2e | 10/10 passed |
| Dev-server | 40/40 passed |
| Python SDK | 81/81 passed |
| Supply chain | `cargo audit`: 0 advisories over 429 deps |
| All four server binaries | Compile clean |
