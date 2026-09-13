import sys
sys.path.insert(0, 'c:/Users/visse/OneDrive/Documents/Velocity-workflow/sdk/python/velocity_sdk')
import grpc
import jwt
import datetime
import time

secret_key = 'super-secret-key-for-testing-only-change-in-production-min-32-chars'
payload = {
    'sub': 'soak-test', 'role': 'admin',
    'iss': 'velocity-workflow', 'aud': 'velocity-workflow-api',
    'exp': datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=2)
}
token = jwt.encode(payload, secret_key, algorithm='HS256')
metadata = [('authorization', f'Bearer {token}')]

channel = grpc.insecure_channel('localhost:50051')
grpc.channel_ready_future(channel).result(timeout=5)

from workflow_service_pb2_grpc import WorkflowServiceStub
from workflow_service_pb2 import StartWorkflowRequest

stub = WorkflowServiceStub(channel)

print('=== Soak Test (5 minutes sustained load) ===\n')

ok = 0
fail = 0
soak_start = time.time()
i = 0

# Run for 5 minutes (300 seconds)
while time.time() - soak_start < 300:
    try:
        req = StartWorkflowRequest(
            workflow_id=f'soak-{i}',
            workflow_type='soak-test',
            namespace_name='default',
            task_queue='soak-queue'
        )
        stub.StartWorkflow(req, metadata=metadata)
        ok += 1
    except:
        fail += 1
    i += 1

    # Print progress every ~1000 workflows
    if (i % 1000) == 0:
        elapsed = time.time() - soak_start
        rate = ok / elapsed if elapsed > 0 else 0
        print(f'  [{elapsed:.0f}s] OK: {ok:,}, Fail: {fail}, Rate: {rate:.1f} wf/sec')

soak_elapsed = time.time() - soak_start
print(f'\n  Total: {ok:,} ok, {fail} fail')
print(f'  Duration: {soak_elapsed:.1f}s')
print(f'  Avg Rate: {ok/soak_elapsed:.1f} wf/sec')

# Health check
import urllib.request
try:
    resp = urllib.request.urlopen('http://localhost:5000/health', timeout=5)
    print(f'  Health: {resp.read().decode()}')
except Exception as e:
    print(f'  Health: UNHEALTHY - {e}')

print(f'\n=== Soak Test: COMPLETE ===')
channel.close()
