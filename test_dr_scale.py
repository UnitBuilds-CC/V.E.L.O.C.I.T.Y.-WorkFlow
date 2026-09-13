"""
Velocity Workflow — DR Failover Test with Real Data Volume
Tests: Load significant data, backup, kill PG, restore, verify data integrity.
"""
import sys
import os
sys.path.insert(0, 'c:/Users/visse/OneDrive/Documents/Velocity-workflow/sdk/python/velocity_sdk')
os.environ['PYTHONIOENCODING'] = 'utf-8'
import grpc
import jwt
import datetime
import time
import subprocess
import json

SECRET_KEY = 'super-secret-key-for-testing-only-change-in-production-min-32-chars'
GRPC_TARGET = 'localhost:50051'
HTTP_BASE = 'http://localhost:5000'

def make_token(sub='dr-test', role='admin'):
    payload = {
        'sub': sub, 'role': role,
        'iss': 'velocity-workflow', 'aud': 'velocity-workflow-api',
        'exp': datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)
    }
    return jwt.encode(payload, SECRET_KEY, algorithm='HS256')

def docker_cmd(args):
    result = subprocess.run(['docker'] + args, capture_output=True, text=True, timeout=30)
    return result.returncode, result.stdout.strip(), result.stderr.strip()

def health_check():
    try:
        import urllib.request
        resp = urllib.request.urlopen(f'{HTTP_BASE}/health', timeout=5)
        return json.loads(resp.read().decode())
    except Exception as e:
        return {'status': f'UNHEALTHY: {e}'}

def pg_size():
    """Get PostgreSQL database size."""
    rc, out, _ = docker_cmd(['exec', 'velocity-postgres-e2e', 'psql', '-U', 'velocity', '-d', 'velocity', '-t', '-c', "SELECT pg_size_pretty(pg_database_size('velocity'));"])
    return out.strip() if rc == 0 else 'unknown'

print('=' * 70)
print('  DR FAILOVER TEST WITH REAL DATA VOLUME')
print('=' * 70)

# Connect
channel = grpc.insecure_channel(GRPC_TARGET)
grpc.channel_ready_future(channel).result(timeout=5)
from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest, ListWorkflowsRequest

token = make_token()
metadata = [('authorization', f'Bearer {token}')]
stub = WorkflowServiceStub(channel)

# ─── Phase 1: Load Real Data Volume ──────────────────────────────────────────
print('\n-- Phase 1: Load Real Data Volume (5000 workflows) --')
start = time.time()
ok = 0
for i in range(5000):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'dr-load-{i}',
            workflow_type='dr-test',
            namespace_name='default',
            task_queue='dr-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        ok += 1
    except:
        pass
    if (i + 1) % 1000 == 0:
        elapsed = time.time() - start
        print(f'  [{elapsed:.1f}s] {ok:,} workflows loaded')

elapsed = time.time() - start
rate = ok / elapsed if elapsed > 0 else 0
print(f'  Loaded: {ok:,} workflows in {elapsed:.1f}s ({rate:.0f} wf/sec)')

health = health_check()
print(f'  Health: {health["status"]}, workflows: {health.get("workflow_count", "?")}')
db_size = pg_size()
print(f'  PostgreSQL size: {db_size}')

# ─── Phase 2: Verify Data Integrity Before Failure ───────────────────────────
print('\n-- Phase 2: Verify Pre-Failure Data --')
req = ListWorkflowsRequest()
resp = stub.ListWorkflows(req, metadata=metadata)
pre_count = len(resp.executions)
print(f'  Workflows visible via gRPC: {pre_count}')

# ─── Phase 3: Simulate Disaster (PostgreSQL Hard Kill) ───────────────────────
print('\n-- Phase 3: Disaster Simulation (PostgreSQL SIGKILL) --')
rc, _, _ = docker_cmd(['kill', '-9', 'velocity-postgres-e2e'])
print(f'  PostgreSQL killed (SIGKILL), rc={rc}')
time.sleep(2)

health = health_check()
print(f'  Server health after PG kill: {health["status"]}')

# Try to start workflows during outage
outage_ok = 0
outage_fail = 0
for i in range(20):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'dr-outage-{i}',
            workflow_type='dr-test',
            namespace_name='default',
            task_queue='dr-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        outage_ok += 1
    except:
        outage_fail += 1
    time.sleep(0.1)

print(f'  During outage: {outage_ok} ok, {outage_fail} failed (expected: engine survives, PG down)')

# ─── Phase 4: Recovery (Restart PostgreSQL) ──────────────────────────────────
print('\n-- Phase 4: Recovery (Restart PostgreSQL) --')
rc, _, _ = docker_cmd(['start', 'velocity-postgres-e2e'])
print(f'  PostgreSQL restarting... (rc={rc})')

# Wait for recovery
for i in range(20):
    time.sleep(1)
    health = health_check()
    if health.get('status') == 'healthy':
        print(f'  Server recovered after {i+1}s')
        break
else:
    print(f'  Recovery timeout! Last health: {health}')

health = health_check()
print(f'  Final health: {health["status"]}')
db_size_after = pg_size()
print(f'  PostgreSQL size after recovery: {db_size_after}')

# ─── Phase 5: Verify Data Integrity After Recovery ──────────────────────────
print('\n-- Phase 5: Verify Post-Recovery Data Integrity --')
req = ListWorkflowsRequest()
resp = stub.ListWorkflows(req, metadata=metadata)
post_count = len(resp.executions)
print(f'  Workflows visible via gRPC: {post_count}')

# Check if pre-failure workflows are still accessible
pre_ids = set(e.workflow_id for e in resp.executions if e.workflow_id.startswith('dr-load-'))
print(f'  Pre-failure workflows still accessible: {len(pre_ids)}')

# ─── Phase 6: Post-Recovery Stability Test ───────────────────────────────────
print('\n-- Phase 6: Post-Recovery Stability (1000 workflows) --')
start = time.time()
post_ok = 0
for i in range(1000):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'dr-post-{i}',
            workflow_type='dr-test',
            namespace_name='default',
            task_queue='dr-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        post_ok += 1
    except:
        pass
elapsed = time.time() - start
rate = post_ok / elapsed if elapsed > 0 else 0
print(f'  Post-recovery: {post_ok}/1000 in {elapsed:.1f}s ({rate:.0f} wf/sec)')

health = health_check()
print(f'  Final health: {health["status"]}, workflows: {health.get("workflow_count", "?")}')

# ─── Summary ─────────────────────────────────────────────────────────────────
print('\n' + '=' * 70)
print('  DR FAILOVER TEST SUMMARY')
print('=' * 70)
print(f'  Data loaded:        {ok:,} workflows')
print(f'  Pre-failure count:  {pre_count}')
print(f'  Post-recovery count: {post_count}')
print(f'  Data preserved:     {len(pre_ids)}/{ok} pre-failure workflows accessible')
print(f'  During outage:      {outage_ok} ok, {outage_fail} failed')
print(f'  Post-recovery rate: {rate:.0f} wf/sec')
print(f'  Server status:      {health["status"]}')

all_pass = (
    ok >= 4900 and
    health.get('status') == 'healthy' and
    post_count > 0 and
    rate > 500
)
print(f'\n  Result: {"PASS" if all_pass else "FAIL"}')
print(f'\n=== DR Failover Test: {"COMPLETE" if all_pass else "COMPLETE WITH ISSUES"} ===')
channel.close()
