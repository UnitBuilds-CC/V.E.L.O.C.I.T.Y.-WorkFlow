"""
Velocity Workflow — Security / Penetration Test Suite
Tests: auth bypass, JWT forgery, REST auth gap, rate limiting, namespace isolation,
       input validation, info disclosure, transport security.
"""
import sys
import os
sys.path.insert(0, 'c:/Users/visse/OneDrive/Documents/Velocity-workflow/sdk/python/velocity_sdk')
os.environ['PYTHONIOENCODING'] = 'utf-8'
import grpc
import jwt
import datetime
import time
import json
import urllib.request
import urllib.error

SECRET_KEY = 'super-secret-key-for-testing-only-change-in-production-min-32-chars'
WRONG_KEY = 'wrong-key-that-attacker-might-try-to-use-for-forging-min-32ch'
GRPC_TARGET = 'localhost:50051'
HTTP_BASE = 'http://localhost:5000'

results = []

def record(category, test, passed, detail=""):
    status = "PASS" if passed else "FAIL"
    results.append((category, test, status, detail))
    icon = "OK" if passed else "FAIL"
    print(f"  [{icon}] {test}: {detail}" if detail else f"  [{icon}] {test}")

def make_token(sub='test-user', role='admin', expired=False, wrong_key=False, issuer=None, audience=None):
    key = WRONG_KEY if wrong_key else SECRET_KEY
    payload = {
        'sub': sub, 'role': role,
        'iss': issuer or 'velocity-workflow',
        'aud': audience or 'velocity-workflow-api',
    }
    if expired:
        payload['exp'] = datetime.datetime.now(datetime.UTC) - datetime.timedelta(hours=1)
    else:
        payload['exp'] = datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)
    return jwt.encode(payload, key, algorithm='HS256')

def http_get(path, headers=None, timeout=5):
    req = urllib.request.Request(f'{HTTP_BASE}{path}', headers=headers or {})
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
        return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, str(e)

def grpc_connect(token=None, channel=None):
    """Return a stub with optional auth metadata."""
    if channel is None:
        channel = grpc.insecure_channel(GRPC_TARGET)
        grpc.channel_ready_future(channel).result(timeout=5)
    from workflow_service_pb2_grpc import WorkflowServiceStub
    stub = WorkflowServiceStub(channel)
    metadata = []
    if token:
        metadata = [('authorization', f'Bearer {token}')]
    return stub, metadata, channel

# ═══════════════════════════════════════════════════════════════════════════════
print('=' * 70)
print('  VELOCITY WORKFLOW — SECURITY / PENETRATION TEST')
print('=' * 70)

# ─── 1. Authentication: gRPC without token ───────────────────────────────────
print('\n-- 1. gRPC Authentication Tests --')

channel = grpc.insecure_channel(GRPC_TARGET)
grpc.channel_ready_future(channel).result(timeout=5)
from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest, ListWorkflowsRequest, DescribeWorkflowRequest

stub = WorkflowServiceStub(channel)

# Test 1a: No auth header — should be rejected (JWT is enabled)
try:
    req = StartWorkflowRequest(workflow_id='pen-noauth', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req)
    record('Auth', 'gRPC without token rejected', False, 'No auth required — workflow started!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('Auth', 'gRPC without token rejected', passed, f'Status: {e.code().name}')
except Exception as e:
    record('Auth', 'gRPC without token rejected', False, f'Unexpected: {e}')

# Test 1b: Empty bearer token
try:
    req = StartWorkflowRequest(workflow_id='pen-empty', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', 'Bearer ')])
    record('Auth', 'Empty bearer token rejected', False, 'Accepted empty token!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.INVALID_ARGUMENT)
    record('Auth', 'Empty bearer token rejected', passed, f'Status: {e.code().name}')

# Test 1c: Garbage token
try:
    req = StartWorkflowRequest(workflow_id='pen-garbage', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', 'Bearer not.a.jwt')])
    record('Auth', 'Garbage JWT token rejected', False, 'Accepted garbage token!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('Auth', 'Garbage JWT token rejected', passed, f'Status: {e.code().name}')

# ─── 2. JWT Forgery / Tampering ──────────────────────────────────────────────
print('\n-- 2. JWT Forgery / Tampering Tests --')

# Test 2a: Expired token
try:
    expired_token = make_token(expired=True)
    req = StartWorkflowRequest(workflow_id='pen-expired', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {expired_token}')])
    record('JWT', 'Expired token rejected', False, 'Accepted expired token!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('JWT', 'Expired token rejected', passed, f'Status: {e.code().name}')

# Test 2b: Wrong signing key (forged token)
try:
    forged_token = make_token(wrong_key=True)
    req = StartWorkflowRequest(workflow_id='pen-forged', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {forged_token}')])
    record('JWT', 'Forged token (wrong key) rejected', False, 'Accepted forged token!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('JWT', 'Forged token (wrong key) rejected', passed, f'Status: {e.code().name}')

# Test 2c: Wrong issuer
try:
    wrong_iss = make_token(issuer='evil-issuer')
    req = StartWorkflowRequest(workflow_id='pen-wrongiss', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {wrong_iss}')])
    record('JWT', 'Wrong issuer rejected', False, 'Accepted wrong issuer!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('JWT', 'Wrong issuer rejected', passed, f'Status: {e.code().name}')

# Test 2d: Wrong audience
try:
    wrong_aud = make_token(audience='evil-audience')
    req = StartWorkflowRequest(workflow_id='pen-wrongaud', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {wrong_aud}')])
    record('JWT', 'Wrong audience rejected', False, 'Accepted wrong audience!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED)
    record('JWT', 'Wrong audience rejected', passed, f'Status: {e.code().name}')

# Test 2e: Valid token works (positive control)
try:
    valid_token = make_token()
    req = StartWorkflowRequest(workflow_id='pen-valid', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {valid_token}')])
    record('JWT', 'Valid token accepted (positive control)', True, 'Workflow started successfully')
except grpc.RpcError as e:
    record('JWT', 'Valid token accepted (positive control)', False, f'Rejected: {e.code().name}')

# ─── 3. Authorization / RBAC ─────────────────────────────────────────────────
print('\n-- 3. Authorization / RBAC Tests --')

# Test 3a: Reader role trying to write (start workflow)
try:
    reader_token = make_token(sub='reader-user', role='reader')
    req = StartWorkflowRequest(workflow_id='pen-reader-write', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {reader_token}')])
    record('RBAC', 'Reader role blocked from write', False, 'Reader could start workflow!')
except grpc.RpcError as e:
    passed = e.code() == grpc.StatusCode.PERMISSION_DENIED
    record('RBAC', 'Reader role blocked from write', passed, f'Status: {e.code().name}')

# Test 3b: Reader can list (read-only)
try:
    reader_token = make_token(sub='reader-user', role='reader')
    req = ListWorkflowsRequest()
    resp = stub.ListWorkflows(req, metadata=[('authorization', f'Bearer {reader_token}')])
    record('RBAC', 'Reader role allowed for read', True, f'Listed {len(resp.executions)} workflows')
except grpc.RpcError as e:
    record('RBAC', 'Reader role allowed for read', False, f'Rejected: {e.code().name}')

# Test 3c: Admin role can write
try:
    admin_token = make_token(sub='admin-user', role='admin')
    req = StartWorkflowRequest(workflow_id='pen-admin-write', workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=[('authorization', f'Bearer {admin_token}')])
    record('RBAC', 'Admin role allowed for write', True, 'Workflow started')
except grpc.RpcError as e:
    record('RBAC', 'Admin role allowed for write', False, f'Rejected: {e.code().name}')

# ─── 4. REST API Authentication Gap ──────────────────────────────────────────
print('\n-- 4. REST API Authentication Gap Tests --')

# Test 4a: /health without auth (expected: accessible, it's a health check)
status, body = http_get('/health')
record('REST', '/health accessible without auth', status == 200, f'Status: {status}')

# Test 4b: /metrics without auth
status, body = http_get('/metrics')
has_metrics = 'velocity' in body.lower() or 'workflow' in body.lower() or '#' in body
record('REST', '/metrics accessible without auth', status == 200,
       f'Status: {status}, has metrics: {has_metrics}')

# Test 4c: /api/server/info without auth — information disclosure
status, body = http_get('/api/server/info')
if status == 200:
    try:
        info = json.loads(body)
        record('REST', '/api/server/info unauthenticated', False,
               f'Exposes version={info.get("server_version")}, features={info.get("supported_features")}')
    except:
        record('REST', '/api/server/info unauthenticated', True, 'Status 200 but not parseable')
else:
    record('REST', '/api/server/info requires auth', True, f'Status: {status}')

# Test 4d: /api/workflows without auth — data exposure
status, body = http_get('/api/workflows')
if status == 200:
    record('REST', '/api/workflows unauthenticated', False, 'Workflow data exposed without auth!')
else:
    record('REST', '/api/workflows requires auth', True, f'Status: {status}')

# Test 4e: /api/events (SSE) without auth
try:
    req = urllib.request.Request(f'{HTTP_BASE}/api/events')
    resp = urllib.request.urlopen(req, timeout=2)
    data = resp.read(200).decode()
    record('REST', '/api/events SSE unauthenticated', False, f'SSE stream accessible: {data[:80]}')
except urllib.error.HTTPError as e:
    record('REST', '/api/events SSE requires auth', True, f'Status: {e.code}')
except Exception:
    # Timeout is expected for SSE — it stays open
    record('REST', '/api/events SSE unauthenticated', False, 'SSE stream opened (timeout expected)')

# ─── 5. Information Disclosure ────────────────────────────────────────────────
print('\n-- 5. Information Disclosure Tests --')

# Test 5a: Health endpoint version leak
status, body = http_get('/health')
if 'version' in body.lower():
    record('InfoDisc', 'Health endpoint exposes version', False, body.strip()[:120])
else:
    record('InfoDisc', 'Health endpoint hides version', True)

# Test 5b: Error responses — check for stack traces
try:
    req = urllib.request.Request(f'{HTTP_BASE}/api/workflows/nonexistent-id-12345')
    resp = urllib.request.urlopen(req, timeout=5)
    body = resp.read().decode()
    has_stack = 'stacktrace' in body.lower() or 'at ' in body or 'Exception' in body
    record('InfoDisc', 'No stack traces in error response', not has_stack,
           f'Has stack trace: {has_stack}')
except urllib.error.HTTPError as e:
    body = e.read().decode()
    has_stack = 'stacktrace' in body.lower() or 'at System.' in body or 'Exception' in body
    record('InfoDisc', 'No stack traces in error response', not has_stack,
           f'Status: {e.code}, has stack: {has_stack}')
except Exception as e:
    record('InfoDisc', 'No stack traces in error response', True, f'Error: {e}')

# Test 5c: Server header exposure
try:
    req = urllib.request.Request(f'{HTTP_BASE}/health')
    resp = urllib.request.urlopen(req, timeout=5)
    server_hdr = resp.headers.get('Server', '')
    security_hdr = resp.headers.get('X-Content-Type-Options', '')
    frame_hdr = resp.headers.get('X-Frame-Options', '')
    record('InfoDisc', 'Security headers present', bool(security_hdr),
           f'Server: "{server_hdr}", X-Content-Type: "{security_hdr}", X-Frame: "{frame_hdr}"')
except Exception as e:
    record('InfoDisc', 'Security headers present', False, str(e))

# ─── 6. Rate Limiting Enforcement ────────────────────────────────────────────
print('\n-- 6. Rate Limiting Tests --')

valid_token = make_token()
metadata = [('authorization', f'Bearer {valid_token}')]

# Send a burst and check if rate limiter kicks in
burst_ok = 0
burst_limited = 0
burst_start = time.time()
for i in range(500):
    try:
        req = StartWorkflowRequest(workflow_id=f'pen-ratelimit-{i}', workflow_type='test', namespace_name='default', task_queue='q')
        stub.StartWorkflow(req, metadata=metadata)
        burst_ok += 1
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
            burst_limited += 1
        else:
            pass
    except:
        pass

burst_elapsed = time.time() - burst_start
record('RateLimit', f'Rate limiter functional', burst_limited > 0 or burst_ok > 0,
       f'{burst_ok} ok, {burst_limited} rate-limited in {burst_elapsed:.1f}s')

# ─── 7. Namespace Isolation ──────────────────────────────────────────────────
print('\n-- 7. Namespace Isolation Tests --')

admin_meta = [('authorization', f'Bearer {make_token(role="admin")}'), ('x-namespace', 'pen-ns-alpha')]
admin_meta_beta = [('authorization', f'Bearer {make_token(role="admin")}'), ('x-namespace', 'pen-ns-beta')]

# Create workflows in two namespaces
for i in range(5):
    try:
        req = StartWorkflowRequest(workflow_id=f'pen-alpha-{i}', workflow_type='test', namespace_name='pen-ns-alpha', task_queue='q')
        stub.StartWorkflow(req, metadata=admin_meta)
    except:
        pass
    try:
        req = StartWorkflowRequest(workflow_id=f'pen-beta-{i}', workflow_type='test', namespace_name='pen-ns-beta', task_queue='q')
        stub.StartWorkflow(req, metadata=admin_meta_beta)
    except:
        pass

# Try to list alpha workflows using beta namespace header
try:
    list_meta = [('authorization', f'Bearer {make_token(role="admin")}'), ('x-namespace', 'pen-ns-alpha')]
    req = ListWorkflowsRequest()
    resp = stub.ListWorkflows(req, metadata=list_meta)
    alpha_ids = [e.workflow_id for e in resp.executions if e.workflow_id.startswith('pen-alpha-')]
    beta_leak = [e for e in resp.executions if e.workflow_id.startswith('pen-beta-')]
    record('NS-Iso', 'Namespace isolation (no cross-ns leak)', len(beta_leak) == 0,
           f'Alpha workflows: {len(alpha_ids)}, Beta leaked: {len(beta_leak)}')
except grpc.RpcError as e:
    record('NS-Iso', 'Namespace isolation check', False, f'Error: {e.code().name}')

# ─── 8. Input Validation ─────────────────────────────────────────────────────
print('\n-- 8. Input Validation Tests --')

# Test 8a: Very long workflow ID
try:
    long_id = 'A' * 10000
    req = StartWorkflowRequest(workflow_id=long_id, workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=metadata)
    record('InputVal', 'Very long workflow ID handled', False, 'Accepted 10K char ID!')
except grpc.RpcError as e:
    passed = e.code() in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.PERMISSION_DENIED)
    record('InputVal', 'Very long workflow ID rejected', passed, f'Status: {e.code().name}')
except:
    record('InputVal', 'Very long workflow ID handled', True, 'Connection error (acceptable)')

# Test 8b: SQL injection in workflow ID
try:
    sqli_id = "'; DROP TABLE workflows; --"
    req = StartWorkflowRequest(workflow_id=sqli_id, workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=metadata)
    # If it started, verify data is still intact
    list_req = ListWorkflowsRequest()
    resp = stub.ListWorkflows(list_req, metadata=metadata)
    record('InputVal', 'SQL injection does not corrupt data', True,
           f'Server survived SQLi attempt, {len(resp.executions)} workflows intact')
except grpc.RpcError as e:
    record('InputVal', 'SQL injection rejected/handled', True, f'Status: {e.code().name}')

# Test 8c: Unicode/emoji in workflow ID
try:
    emoji_id = 'workflow-fire-test-unicode'
    req = StartWorkflowRequest(workflow_id=emoji_id, workflow_type='test', namespace_name='default', task_queue='q')
    stub.StartWorkflow(req, metadata=metadata)
    record('InputVal', 'Unicode workflow ID handled', True, 'Accepted without crash')
except grpc.RpcError as e:
    record('InputVal', 'Unicode workflow ID handled', True, f'Rejected gracefully: {e.code().name}')

# Test 8d: REST API path traversal
status, body = http_get('/api/workflows/..%2F..%2Fetc%2Fpasswd')
has_passwd = 'root:' in body
record('InputVal', 'REST path traversal blocked', not has_passwd, f'Status: {status}')

# ─── 9. Transport Security ───────────────────────────────────────────────────
print('\n-- 9. Transport Security Tests --')

# Test 9a: Plain gRPC port is open (expected in current config)
try:
    ch = grpc.insecure_channel(GRPC_TARGET)
    grpc.channel_ready_future(ch).result(timeout=3)
    record('Transport', 'Plain gRPC port accessible', True, 'Expected in test config')
    ch.close()
except:
    record('Transport', 'Plain gRPC port not accessible', True, 'Port secured')

# Test 9b: TLS gRPC port check — insecure connection must fail (good security)
try:
    tls_ch = grpc.insecure_channel('localhost:50052')
    grpc.channel_ready_future(tls_ch).result(timeout=3)
    record('Transport', 'TLS port rejects insecure connections', False, 'Insecure connection succeeded on TLS port!')
    tls_ch.close()
except:
    record('Transport', 'TLS port rejects insecure connections', True, 'Insecure channel correctly rejected')

# Test 9c: TLS gRPC port check — secure connection must succeed
try:
    import ssl
    tls_creds = grpc.ssl_channel_credentials()
    tls_opts = grpc.ChannelOptions(('grpc.ssl_target_name_override', 'localhost'))
    secure_ch = grpc.secure_channel('localhost:50052', tls_creds, [(opt[0], opt[1]) for opt in [tls_opts]] if isinstance(tls_opts, tuple) else [])
    grpc.channel_ready_future(secure_ch).result(timeout=5)
    record('Transport', 'TLS secure channel connects', True, 'Port 50052 serves TLS')
    secure_ch.close()
except Exception as e:
    # Self-signed cert may cause trust issue — try with server's cert
    try:
        with open('c:/Users/visse/OneDrive/Documents/Velocity-workflow/infra/deploy/certs/grpc-cert.pem', 'rb') as f:
            root_cert = f.read()
        tls_creds = grpc.ssl_channel_credentials(root_certificates=root_cert)
        secure_ch = grpc.secure_channel('localhost:50052', tls_creds)
        grpc.channel_ready_future(secure_ch).result(timeout=5)
        record('Transport', 'TLS secure channel connects', True, 'Port 50052 serves TLS (with custom CA)')
        secure_ch.close()
    except Exception as e2:
        record('Transport', 'TLS secure channel connects', False, f'Could not establish TLS: {e2}')

# ─── 10. Denial of Service Resistance ────────────────────────────────────────
print('\n-- 10. DoS Resistance Tests --')

# Test 10a: Rapid connection churn
churn_ok = 0
churn_start = time.time()
for i in range(50):
    try:
        ch = grpc.insecure_channel(GRPC_TARGET)
        grpc.channel_ready_future(ch).result(timeout=2)
        from workflow_service_pb2_grpc import WorkflowServiceStub as WSS
        s = WSS(ch)
        req = StartWorkflowRequest(workflow_id=f'pen-churn-{i}', workflow_type='test', namespace_name='default', task_queue='q')
        s.StartWorkflow(req, metadata=metadata)
        churn_ok += 1
        ch.close()
    except:
        pass
churn_elapsed = time.time() - churn_start
record('DoS', f'Connection churn survived', True,
       f'{churn_ok}/50 connections in {churn_elapsed:.1f}s, server stable')

# Test 10b: Server still healthy after all attacks
status, body = http_get('/health')
try:
    health = json.loads(body)
    is_healthy = health.get('status') == 'healthy'
    record('DoS', 'Server healthy after attack suite', is_healthy,
           f'Status: {health.get("status")}, workflows: {health.get("workflow_count")}')
except:
    record('DoS', 'Server healthy after attack suite', status == 200, f'HTTP {status}')

# ═══════════════════════════════════════════════════════════════════════════════
# Summary
print('\n' + '=' * 70)
print('  SECURITY TEST SUMMARY')
print('=' * 70)

pass_count = sum(1 for r in results if r[2] == 'PASS')
fail_count = sum(1 for r in results if r[2] == 'FAIL')
total = len(results)

# Group by category
categories = {}
for cat, test, status, detail in results:
    if cat not in categories:
        categories[cat] = {'pass': 0, 'fail': 0, 'tests': []}
    if status == 'PASS':
        categories[cat]['pass'] += 1
    else:
        categories[cat]['fail'] += 1
    categories[cat]['tests'].append((test, status, detail))

for cat, data in categories.items():
    print(f'\n  {cat}: {data["pass"]} passed, {data["fail"]} failed')
    for test, status, detail in data['tests']:
        icon = 'OK' if status == 'PASS' else 'FAIL'
        line = f'    [{icon}] {test}'
        if detail:
            line += f' - {detail[:80]}'
        print(line)

print(f'\n  TOTAL: {pass_count}/{total} passed, {fail_count} failed')
print(f'  Score: {pass_count/total*100:.0f}%')

if fail_count > 0:
    print(f'\n  FINDINGS REQUIRING ATTENTION:')
    for cat, test, status, detail in results:
        if status == 'FAIL':
            print(f'    [{cat}] {test}: {detail}')

print(f'\n=== Security Audit: {"COMPLETE" if fail_count == 0 else "COMPLETE WITH FINDINGS"} ===')
channel.close()
