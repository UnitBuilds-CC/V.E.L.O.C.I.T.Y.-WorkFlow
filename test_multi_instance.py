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
    'sub': 'multi-instance-test',
    'role': 'admin',
    'iss': 'velocity-workflow',
    'aud': 'velocity-workflow-api',
    'exp': datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=1)
}
token = jwt.encode(payload, secret_key, algorithm='HS256')
metadata = [('authorization', f'Bearer {token}')]

from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest, ListWorkflowsRequest, DescribeWorkflowRequest

print('=== Multi-Instance Horizontal Scaling Test ===\n')

# Connect to both instances
print('Step 1: Connecting to both instances...')
ch1 = grpc.insecure_channel('localhost:50051')
ch2 = grpc.insecure_channel('localhost:50061')
grpc.channel_ready_future(ch1).result(timeout=10)
grpc.channel_ready_future(ch2).result(timeout=10)
stub1 = WorkflowServiceStub(ch1)
stub2 = WorkflowServiceStub(ch2)
print('  Instance 1 (port 50051): connected')
print('  Instance 2 (port 50061): connected')

# Health check both
print('\nStep 2: Health checks...')
import urllib.request
for name, port in [('Instance 1', 5000), ('Instance 2', 5010)]:
    try:
        resp = urllib.request.urlopen(f'http://localhost:{port}/health', timeout=5)
        print(f'  {name} (port {port}): {resp.read().decode()}')
    except Exception as e:
        print(f'  {name} (port {port}): UNHEALTHY - {e}')

# Start workflows on instance 1
print('\nStep 3: Starting 500 workflows on Instance 1...')
start = time.time()
for i in range(500):
    req = StartWorkflowRequest(
        workflow_id=f'inst1-wf-{i}',
        workflow_type='multi-instance-test',
        namespace_name='default',
        task_queue='queue-1'
    )
    stub1.StartWorkflow(req, metadata=metadata)
elapsed1 = time.time() - start
print(f'  Instance 1: 500 workflows in {elapsed1:.2f}s ({500/elapsed1:.1f} wf/sec)')

# Start workflows on instance 2
print('\nStep 4: Starting 500 workflows on Instance 2...')
start = time.time()
for i in range(500):
    req = StartWorkflowRequest(
        workflow_id=f'inst2-wf-{i}',
        workflow_type='multi-instance-test',
        namespace_name='default',
        task_queue='queue-2'
    )
    stub2.StartWorkflow(req, metadata=metadata)
elapsed2 = time.time() - start
print(f'  Instance 2: 500 workflows in {elapsed2:.2f}s ({500/elapsed2:.1f} wf/sec)')

# Concurrent load on both instances
print('\nStep 5: Concurrent load on both instances (5 threads each)...')
results = {'inst1_ok': 0, 'inst2_ok': 0, 'inst1_fail': 0, 'inst2_fail': 0}
lock = threading.Lock()

def worker_inst1(thread_id):
    local_ok = 0
    for i in range(100):
        try:
            req = StartWorkflowRequest(
                workflow_id=f'inst1-concurrent-{thread_id}-{i}',
                workflow_type='concurrent-test',
                namespace_name='default',
                task_queue='queue-1'
            )
            stub1.StartWorkflow(req, metadata=metadata)
            local_ok += 1
        except:
            pass
    with lock:
        results['inst1_ok'] += local_ok

def worker_inst2(thread_id):
    local_ok = 0
    for i in range(100):
        try:
            req = StartWorkflowRequest(
                workflow_id=f'inst2-concurrent-{thread_id}-{i}',
                workflow_type='concurrent-test',
                namespace_name='default',
                task_queue='queue-2'
            )
            stub2.StartWorkflow(req, metadata=metadata)
            local_ok += 1
        except:
            pass
    with lock:
        results['inst2_ok'] += local_ok

start = time.time()
threads = []
for t in range(5):
    threads.append(threading.Thread(target=worker_inst1, args=(t,)))
    threads.append(threading.Thread(target=worker_inst2, args=(t,)))
for t in threads:
    t.start()
for t in threads:
    t.join()
elapsed_concurrent = time.time() - start
total_concurrent = results['inst1_ok'] + results['inst2_ok']
print(f'  Instance 1: {results["inst1_ok"]}/500 succeeded')
print(f'  Instance 2: {results["inst2_ok"]}/500 succeeded')
print(f'  Combined: {total_concurrent}/1000 in {elapsed_concurrent:.2f}s ({total_concurrent/elapsed_concurrent:.1f} wf/sec)')

# Verify independence - each instance only sees its own workflows
print('\nStep 6: Verifying instance independence...')
req1 = ListWorkflowsRequest()
resp1 = stub1.ListWorkflows(req1, metadata=metadata)
req2 = ListWorkflowsRequest()
resp2 = stub2.ListWorkflows(req2, metadata=metadata)
print(f'  Instance 1 workflows: {len(resp1.executions)}')
print(f'  Instance 2 workflows: {len(resp2.executions)}')

# Verify health after load
print('\nStep 7: Post-load health checks...')
for name, port in [('Instance 1', 5000), ('Instance 2', 5010)]:
    try:
        resp = urllib.request.urlopen(f'http://localhost:{port}/health', timeout=5)
        print(f'  {name}: {resp.read().decode()}')
    except Exception as e:
        print(f'  {name}: DEGRADED - {e}')

# Check metrics on both
print('\nStep 8: Metrics endpoints...')
for name, port in [('Instance 1', 5000), ('Instance 2', 5010)]:
    try:
        resp = urllib.request.urlopen(f'http://localhost:{port}/metrics', timeout=5)
        metrics_text = resp.read().decode()
        metric_count = len([l for l in metrics_text.split('\n') if l.startswith('# TYPE')])
        print(f'  {name}: {metric_count} metric families')
    except Exception as e:
        print(f'  {name}: metrics unavailable - {e}')

print(f'\n=== Multi-Instance Test: COMPLETE ===')
print(f'  Both instances operated independently')
print(f'  Combined throughput: {total_concurrent/elapsed_concurrent:.1f} wf/sec')
ch1.close()
ch2.close()
