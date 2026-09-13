import sys
sys.path.insert(0, 'c:/Users/visse/OneDrive/Documents/Velocity-workflow/sdk/python/velocity_sdk')
import grpc
import jwt
import datetime
import time
import threading

# Generate JWT token
secret_key = 'super-secret-key-for-testing-only-change-in-production-min-32-chars'
payload = {
    'sub': 'tls-soak-test',
    'role': 'admin',
    'iss': 'velocity-workflow',
    'aud': 'velocity-workflow-api',
    'exp': datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=2)
}
token = jwt.encode(payload, secret_key, algorithm='HS256')
metadata = [('authorization', f'Bearer {token}')]

# Load TLS cert
with open('c:/Users/visse/OneDrive/Documents/Velocity-workflow/infra/deploy/certs/grpc-cert.pem', 'rb') as f:
    root_cert = f.read()

tls_creds = grpc.ssl_channel_credentials(root_certificates=root_cert)
tls_channel = grpc.secure_channel('localhost:50052', tls_creds)

from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest, ListWorkflowsRequest

stub = WorkflowServiceStub(tls_channel)

print('=== TLS Heavy Load + Soak Test ===\n')

# Phase 1: TLS Heavy Load - 10,000 workflows
print('--- Phase 1: TLS Heavy Load (10,000 workflows) ---')
start = time.time()
success = 0
failures = 0
for i in range(10000):
    try:
        req = StartWorkflowRequest(
            workflow_id=f'tls-heavy-{i}',
            workflow_type='tls-load-test',
            namespace_name='default',
            task_queue='tls-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        success += 1
        if (i + 1) % 2000 == 0:
            elapsed = time.time() - start
            print(f'  Progress: {i+1}/10000 ({(i+1)/elapsed:.0f} wf/sec)')
    except Exception as e:
        failures += 1
        if failures <= 3:
            print(f'  Error at {i}: {e}')

elapsed = time.time() - start
print(f'\n  Result: {success}/10000 success, {failures} failures')
print(f'  Duration: {elapsed:.2f}s, Rate: {success/elapsed:.1f} wf/sec')

# Phase 2: Soak Test - sustained load for 5 minutes
print('\n--- Phase 2: Soak Test (5 minutes sustained) ---')
soak_results = {'ok': 0, 'fail': 0}
soak_lock = threading.Lock()
stop_flag = threading.Event()

def soak_worker(worker_id):
    local_ok = 0
    local_fail = 0
    i = 0
    while not stop_flag.is_set():
        try:
            req = StartWorkflowRequest(
                workflow_id=f'soak-{worker_id}-{i}',
                workflow_type='soak-test',
                namespace_name='default',
                task_queue='soak-queue'
            )
            stub.StartWorkflow(req, metadata=metadata)
            local_ok += 1
        except:
            local_fail += 1
        i += 1
    with soak_lock:
        soak_results['ok'] += local_ok
        soak_results['fail'] += local_fail

# Start 5 concurrent workers
soak_start = time.time()
threads = [threading.Thread(target=soak_worker, args=(t,)) for t in range(5)]
for t in threads:
    t.start()

# Run for 5 minutes (300 seconds), but check every 30 seconds
for check in range(10):
    time.sleep(30)
    elapsed_soak = time.time() - soak_start
    with soak_lock:
        current_ok = soak_results['ok']
        current_fail = soak_results['fail']
    rate = current_ok / elapsed_soak if elapsed_soak > 0 else 0
    print(f'  [{elapsed_soak:.0f}s] OK: {current_ok}, Fail: {current_fail}, Rate: {rate:.1f} wf/sec')

stop_flag.set()
for t in threads:
    t.join(timeout=5)

soak_elapsed = time.time() - soak_start
print(f'\n  Soak Result: {soak_results["ok"]} ok, {soak_results["fail"]} fail')
print(f'  Duration: {soak_elapsed:.1f}s, Avg Rate: {soak_results["ok"]/soak_elapsed:.1f} wf/sec')

# Phase 3: Verify server health after soak
print('\n--- Phase 3: Post-Soak Health ---')
import urllib.request
try:
    resp = urllib.request.urlopen('http://localhost:5000/health', timeout=5)
    print(f'  Health: {resp.read().decode()}')
except Exception as e:
    print(f'  Health: UNHEALTHY - {e}')

try:
    resp = urllib.request.urlopen('http://localhost:5000/metrics', timeout=5)
    metrics = resp.read().decode()
    for line in metrics.split('\n'):
        if 'workflow' in line.lower() and 'TYPE' in line:
            print(f'  Metric: {line.strip()}')
except Exception as e:
    print(f'  Metrics: unavailable - {e}')

# List total workflows
req = ListWorkflowsRequest()
resp = stub.ListWorkflows(req, metadata=metadata)
print(f'  Total workflows in system: {len(resp.executions)}')

print(f'\n=== TLS Heavy Load + Soak Test: COMPLETE ===')
tls_channel.close()
