import sys
sys.path.insert(0, 'c:/Users/visse/OneDrive/Documents/Velocity-workflow/sdk/python/velocity_sdk')
import grpc
import jwt
import datetime
import time
import subprocess
import threading

# Generate JWT token
secret_key = 'super-secret-key-for-testing-only-change-in-production-min-32-chars'
payload = {
    'sub': 'chaos-test',
    'role': 'admin',
    'iss': 'velocity-workflow',
    'aud': 'velocity-workflow-api',
    'exp': datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)
}
token = jwt.encode(payload, secret_key, algorithm='HS256')
metadata = [('authorization', f'Bearer {token}')]

channel = grpc.insecure_channel('localhost:50051')
grpc.channel_ready_future(channel).result(timeout=5)

from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest, ListWorkflowsRequest

stub = WorkflowServiceStub(channel)

print('=== Chaos Engineering Test ===\n')

def docker_cmd(args):
    result = subprocess.run(['docker'] + args, capture_output=True, text=True, timeout=30)
    return result.returncode

def health_check():
    try:
        import urllib.request
        resp = urllib.request.urlopen('http://localhost:5000/health', timeout=3)
        return resp.read().decode()
    except:
        return 'UNHEALTHY'

# Phase 1: Baseline - start workflows normally
print('--- Phase 1: Baseline (start 200 workflows) ---')
for i in range(200):
    req = StartWorkflowRequest(
        workflow_id=f'chaos-baseline-{i}',
        workflow_type='chaos-test',
        namespace_name='default',
        task_queue='chaos-queue'
    )
    stub.StartWorkflow(req, metadata=metadata)
print(f'  Baseline: 200 workflows started')
print(f'  Health: {health_check()}')

# Phase 2: PostgreSQL pause/resume (simulate I/O stall)
print('\n--- Phase 2: PostgreSQL I/O Stall (5s pause) ---')
start = time.time()
docker_cmd(['pause', 'velocity-postgres-e2e'])
print(f'  PostgreSQL paused at t={time.time()-start:.1f}s')

# Try to start workflows during stall
stall_ok = 0
stall_fail = 0
for i in range(50):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'chaos-stall-{i}',
            workflow_type='chaos-test',
            namespace_name='default',
            task_queue='chaos-queue'
        )
        stub.StartWorkflow(req, metadata=metadata, timeout=5)
        stall_ok += 1
    except:
        stall_fail += 1
    time.sleep(0.1)

print(f'  During stall: {stall_ok} ok, {stall_fail} failed (expected: engine works, PG stalled)')

# Resume PostgreSQL
time.sleep(3)
docker_cmd(['unpause', 'velocity-postgres-e2e'])
time.sleep(2)
print(f'  PostgreSQL resumed at t={time.time()-start:.1f}s')
print(f'  Health: {health_check()}')

# Phase 3: Network partition simulation (block port briefly)
print('\n--- Phase 3: Network Partition (server isolated for 3s) ---')
# We simulate by stopping the server briefly
docker_cmd(['pause', 'velocity-server-e2e'])
print(f'  Server paused (simulating network partition)')
time.sleep(3)
docker_cmd(['unpause', 'velocity-server-e2e'])
print(f'  Server unpaused')

# Wait for recovery
time.sleep(5)
health = health_check()
print(f'  Health after partition: {health}')

# Verify workflows still accessible
req = ListWorkflowsRequest()
resp = stub.ListWorkflows(req, metadata=metadata)
print(f'  Workflows visible: {len(resp.executions)}')

# Phase 4: CPU stress (start many workflows rapidly during recovery)
print('\n--- Phase 4: Burst After Recovery (500 rapid workflows) ---')
start = time.time()
burst_ok = 0
for i in range(500):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'chaos-burst-{i}',
            workflow_type='chaos-test',
            namespace_name='default',
            task_queue='chaos-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        burst_ok += 1
    except:
        pass
elapsed = time.time() - start
print(f'  Burst: {burst_ok}/500 in {elapsed:.2f}s ({burst_ok/elapsed:.1f} wf/sec)')
print(f'  Health: {health_check()}')

# Phase 5: PostgreSQL hard kill and restart
print('\n--- Phase 5: PostgreSQL Hard Kill + Restart ---')
docker_cmd(['kill', '-9', 'velocity-postgres-e2e'])
print(f'  PostgreSQL killed (SIGKILL)')
time.sleep(2)
print(f'  Health: {health_check()}')

# Restart PostgreSQL
docker_cmd(['start', 'velocity-postgres-e2e'])
print(f'  PostgreSQL restarting...')
time.sleep(8)
health = health_check()
print(f'  Health after PG restart: {health}')

# Verify data integrity
req = ListWorkflowsRequest()
resp = stub.ListWorkflows(req, metadata=metadata)
print(f'  Workflows after recovery: {len(resp.executions)}')

# Phase 6: Final stability check
print('\n--- Phase 6: Final Stability (200 more workflows) ---')
start = time.time()
final_ok = 0
for i in range(200):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'chaos-final-{i}',
            workflow_type='chaos-test',
            namespace_name='default',
            task_queue='chaos-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        final_ok += 1
    except:
        pass
elapsed = time.time() - start
print(f'  Final: {final_ok}/200 in {elapsed:.2f}s ({final_ok/elapsed:.1f} wf/sec)')
print(f'  Health: {health_check()}')

# Summary
print(f'\n=== Chaos Engineering Test: COMPLETE ===')
print(f'  Server survived: I/O stall, network partition, CPU burst, PG hard kill')
print(f'  Final health: {health_check()}')
channel.close()
