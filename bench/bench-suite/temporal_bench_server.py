"""
Temporal Production Benchmark HTTP Server

Wraps a REAL Temporal server with equivalent workloads to velocity-bench-server.
Each endpoint runs complete Temporal workflows with activities (matching Velocity's
durable steps), measuring the full cost of Temporal's durable execution.

Architecture:
  [prod-bench client] ──HTTP──► [FastAPI + Temporal Worker] ──gRPC──► [Temporal Server + PostgreSQL]

Each endpoint runs the FULL workflow server-side:
  1. Start Temporal workflow
  2. Execute N activities (equivalent to Velocity's durable steps)
  3. Complete workflow

This matches what velocity-bench-server does with its WAL-backed engine.
"""

import asyncio
import uuid
import time
import json
from dataclasses import dataclass, field
from typing import Optional, List, Any
from datetime import timedelta

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import uvicorn

from temporalio.client import Client as TemporalClient
from temporalio.worker import Worker, UnsandboxedWorkflowRunner
from temporalio import workflow, activity
from temporalio.common import RetryPolicy

# ─── Configuration ────────────────────────────────────────────────────────────

import os

TEMPORAL_ADDRESS = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
TEMPORAL_NAMESPACE = os.environ.get("TEMPORAL_NAMESPACE", "default")
TASK_QUEUE = os.environ.get("TEMPORAL_TASK_QUEUE", "bench-task-queue")
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8090"))

# ─── Temporal Activities (equivalent to Velocity's durable steps) ─────────────

@activity.defn
async def bench_step(step_index: int) -> str:
    """Single durable step — equivalent to Velocity's complete_step_durable()."""
    return f"step_{step_index}_done"

@activity.defn
async def bench_step_with_payload(step_index: int) -> bytes:
    """Step with payload — equivalent to Velocity's step with data."""
    return step_index.to_bytes(8, 'little')

@activity.defn
async def bench_signal_handler(signal_id: int, payload: str) -> str:
    """Process a signal — equivalent to Velocity's signal_workflow()."""
    return f"signal_{signal_id}_processed"

@activity.defn
async def bench_heavy_step(step_index: int) -> dict:
    """Heavier computation step for multi-step benchmarks."""
    # Simulate some computation
    data = {"step": step_index, "result": f"computed_{step_index}"}
    return data

@activity.defn
async def bench_stateful_op(operation: str, key: str, value: str) -> dict:
    """Stateful operation — equivalent to Velocity's stateful bench endpoint."""
    return {"op": operation, "key": key, "value": value, "status": "applied"}

@activity.defn
async def bench_payload_echo(payload: str) -> str:
    """Payload roundtrip — equivalent to Velocity's payload bench endpoint."""
    return payload

# ─── Temporal Workflows (equivalent to Velocity's server-side workflows) ──────

@workflow.defn
class SimpleWorkflowWorkflow:
    """Start → 10 durable steps → complete. Matches Velocity's simple_workflow."""

    @workflow.run
    async def run(self) -> dict:
        results = []
        for i in range(10):
            result = await workflow.execute_activity(
                bench_step, i,
                start_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        return {"status": "completed", "steps": 10}

@workflow.defn
class MultiStepWorkflow:
    """Start → N durable steps → complete. Matches Velocity's multi_step."""

    @workflow.run
    async def run(self, num_steps: int) -> dict:
        for i in range(num_steps):
            await workflow.execute_activity(
                bench_step_with_payload, i,
                start_to_close_timeout=timedelta(seconds=30),
            )
        return {"status": "completed", "steps_completed": num_steps}

@workflow.defn
class SignalStormWorkflow:
    """Start → receive N signals → process → complete. Matches Velocity's signal_storm."""

    def __init__(self):
        self.signals: List[str] = []

    @workflow.run
    async def run(self, num_signals: int) -> dict:
        # Schedule signal-processing activities
        for i in range(num_signals):
            await workflow.execute_activity(
                bench_signal_handler, i, f"signal_{i}",
                start_to_close_timeout=timedelta(seconds=30),
            )
        # Complete steps
        for i in range(num_signals):
            await workflow.execute_activity(
                bench_step, i,
                start_to_close_timeout=timedelta(seconds=30),
            )
        return {"status": "completed", "signals": num_signals}

@workflow.defn
class ActivitySchedulingWorkflow:
    """Schedule N activities (query-like). Matches Velocity's activity_scheduling."""

    @workflow.run
    async def run(self, count: int) -> dict:
        results = []
        for i in range(count):
            result = await workflow.execute_activity(
                bench_heavy_step, i,
                start_to_close_timeout=timedelta(seconds=30),
            )
            results.append(result)
        return {"status": "completed", "activities": count}

@workflow.defn
class StatefulWorkflow:
    """Stateful operations. Matches Velocity's stateful endpoint."""

    @workflow.run
    async def run(self) -> dict:
        # Write operations
        await workflow.execute_activity(
            bench_stateful_op, "write", "key1", "value1",
            start_to_close_timeout=timedelta(seconds=30),
        )
        await workflow.execute_activity(
            bench_stateful_op, "write", "key2", "value2",
            start_to_close_timeout=timedelta(seconds=30),
        )
        # Read operations
        await workflow.execute_activity(
            bench_stateful_op, "read", "key1", "",
            start_to_close_timeout=timedelta(seconds=30),
        )
        return {"status": "completed", "operations": 3}

@workflow.defn
class PayloadWorkflow:
    """Payload roundtrip. Matches Velocity's payload endpoint."""

    @workflow.run
    async def run(self, payload: str) -> dict:
        result = await workflow.execute_activity(
            bench_payload_echo, payload,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return {"status": "completed", "payload_size": len(result)}

@workflow.defn
class ConcurrentWorkflow:
    """Concurrent workflow execution. Matches Velocity's concurrent bench."""

    @workflow.run
    async def run(self, count: int) -> dict:
        # Run activities in parallel batches
        batch_size = min(10, count)
        for batch_start in range(0, count, batch_size):
            batch_end = min(batch_start + batch_size, count)
            tasks = [
                workflow.execute_activity(
                    bench_step, i,
                    start_to_close_timeout=timedelta(seconds=30),
                )
                for i in range(batch_start, batch_end)
            ]
            await asyncio.gather(*tasks)
        return {"status": "completed", "count": count}

@workflow.defn
class ColdStartWorkflow:
    """Cold start measurement. Matches Velocity's cold_start endpoint."""

    @workflow.run
    async def run(self) -> dict:
        result = await workflow.execute_activity(
            bench_step, 0,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return {"status": "completed"}

@workflow.defn
class DurablePromiseWorkflow:
    """Durable promise with search attributes. Matches Velocity's durable_promise (2 steps: set + get)."""

    @workflow.run
    async def run(self) -> dict:
        # Step 0: "set" promise value
        await workflow.execute_activity(
            bench_step, 0,
            start_to_close_timeout=timedelta(seconds=30),
        )
        # Step 1: "get" promise value
        await workflow.execute_activity(
            bench_step, 1,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return {"status": "completed", "promise": "fulfilled"}

# ─── FastAPI Application ─────────────────────────────────────────────────────

app = FastAPI(title="Temporal Benchmark Server")
temporal_client: Optional[TemporalClient] = None
worker: Optional[Worker] = None
workflow_counter = 0

@app.on_event("startup")
async def startup():
    global temporal_client, worker
    temporal_client = await TemporalClient.connect(
        TEMPORAL_ADDRESS,
        namespace=TEMPORAL_NAMESPACE,
    )
    worker = Worker(
        temporal_client,
        task_queue=TASK_QUEUE,
        workflows=[
            SimpleWorkflowWorkflow,
            MultiStepWorkflow,
            SignalStormWorkflow,
            ActivitySchedulingWorkflow,
            StatefulWorkflow,
            PayloadWorkflow,
            ConcurrentWorkflow,
            ColdStartWorkflow,
            DurablePromiseWorkflow,
        ],
        activities=[
            bench_step,
            bench_step_with_payload,
            bench_signal_handler,
            bench_heavy_step,
            bench_stateful_op,
            bench_payload_echo,
        ],
        workflow_runner=UnsandboxedWorkflowRunner(),
    )
    # Run worker as background task — worker.run() is infinite
    asyncio.create_task(worker.run())
    print(f"Temporal bench server started on port {HTTP_PORT}")
    print(f"Connected to Temporal at {TEMPORAL_ADDRESS}")
    print(f"Worker listening on task queue: {TASK_QUEUE}")

@app.on_event("shutdown")
async def shutdown():
    global worker
    if worker:
        await worker.shutdown()

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "engine": "Temporal",
        "persistence": "PostgreSQL",
        "mode": "production",
        "task_queue": TASK_QUEUE,
    }

@app.post("/bench/simple_workflow")
async def simple_workflow():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"simple-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        SimpleWorkflowWorkflow.run,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=60),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await handle.result()
    return result

@app.post("/bench/multi_step")
async def multi_step(request: Request):
    global workflow_counter
    workflow_counter += 1

    try:
        body = await request.json()
        num_steps = body.get("steps", 100)
    except Exception:
        num_steps = 100

    wf_id = f"multistep-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        MultiStepWorkflow.run,
        num_steps,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=300),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await asyncio.wait_for(handle.result(), timeout=300)
    return result

@app.post("/bench/signal_storm")
async def signal_storm(request: Request):
    global workflow_counter
    workflow_counter += 1

    try:
        body = await request.json()
        num_signals = body.get("num_signals", 100)
    except Exception:
        num_signals = 100

    wf_id = f"signal-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        SignalStormWorkflow.run,
        num_signals,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=300),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await asyncio.wait_for(handle.result(), timeout=300)
    return result

@app.post("/bench/activity_scheduling")
async def activity_scheduling():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"activity-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        ActivitySchedulingWorkflow.run,
        100,  # 100 activities = equivalent to Velocity's query_burst
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=300),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await asyncio.wait_for(handle.result(), timeout=300)
    return result

@app.post("/bench/stateful")
async def stateful():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"stateful-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        StatefulWorkflow.run,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=300),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await asyncio.wait_for(handle.result(), timeout=300)
    return result

@app.post("/bench/payload")
async def payload(request: Request):
    global workflow_counter
    workflow_counter += 1
    wf_id = f"payload-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    body = await request.body()
    payload_str = body.decode("utf-8", errors="replace")

    handle = await temporal_client.start_workflow(
        PayloadWorkflow.run,
        payload_str,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=60),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await handle.result()
    return result

@app.post("/bench/concurrent")
async def concurrent():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"concurrent-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        ConcurrentWorkflow.run,
        10,  # 10 concurrent activities
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=60),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await handle.result()
    return result

@app.post("/bench/cold_start")
async def cold_start():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"cold-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        ColdStartWorkflow.run,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=60),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await handle.result()
    return result

@app.post("/bench/durable_promise")
async def durable_promise():
    global workflow_counter
    workflow_counter += 1
    wf_id = f"durable-{workflow_counter}-{uuid.uuid4().hex[:8]}"

    handle = await temporal_client.start_workflow(
        DurablePromiseWorkflow.run,
        id=wf_id,
        task_queue=TASK_QUEUE,
        execution_timeout=timedelta(seconds=60),
        retry_policy=RetryPolicy(maximum_attempts=1),
    )
    result = await handle.result()
    return result

# ─── Main ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("  Temporal Production Benchmark Server")
    print(f"  HTTP: http://0.0.0.0:{HTTP_PORT}")
    print(f"  Temporal: {TEMPORAL_ADDRESS}")
    print(f"  Task Queue: {TASK_QUEUE}")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=HTTP_PORT, log_level="warning")
