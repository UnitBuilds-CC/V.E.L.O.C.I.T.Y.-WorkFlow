#!/usr/bin/env python3
"""
Temporal Benchmark HTTP Server

Wraps Temporal SDK to expose HTTP endpoints that execute complete workflows,
matching the velocity-bench-server API for fair comparison.

Architecture:
  [prod-bench client] ──HTTP──► [temporal-bench-server] ──► [Temporal Server + PostgreSQL]
"""

import asyncio
import json
import time
from typing import Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import temporalio.client
from temporalio import workflow
from dataclasses import dataclass

# ─── Workflow Definitions ────────────────────────────────────────────────────

@workflow.defn
class SimpleWorkflow:
    @workflow.run
    async def run(self, steps: int) -> str:
        for i in range(steps):
            await workflow.execute_activity(
                simple_step,
                f"step_{i}_done",
                start_to_close_timeout=10,
            )
        return "completed"

@workflow.defn
class MultiStepWorkflow:
    @workflow.run
    async def run(self, steps: int) -> str:
        for i in range(steps):
            await workflow.execute_activity(
                multi_step,
                i.to_bytes(4, 'little'),
                start_to_close_timeout=10,
            )
        return "completed"

@workflow.defn
class SignalStormWorkflow:
    def __init__(self):
        self.signals = []
    
    @workflow.run
    async def run(self, num_signals: int) -> str:
        # Wait for all signals
        while len(self.signals) < num_signals:
            await workflow.wait_condition(lambda: len(self.signals) >= num_signals)
        
        # Complete all steps
        for i in range(num_signals):
            await workflow.execute_activity(
                signal_step,
                i,
                start_to_close_timeout=10,
            )
        return "completed"
    
    @workflow.signal
    async def add_signal(self, payload: bytes):
        self.signals.append(payload)

@workflow.defn
class ColdStartWorkflow:
    @workflow.run
    async def run(self, _: None) -> str:
        await workflow.execute_activity(
            cold_start_step,
            b"cold_start_done",
            start_to_close_timeout=10,
        )
        return "completed"

@workflow.defn
class StatefulWorkflow:
    @workflow.run
    async def run(self, _: None) -> str:
        # Step 0: read state
        await workflow.execute_activity(
            stateful_read,
            b"read_result",
            start_to_close_timeout=10,
        )
        # Step 1: write state
        await workflow.execute_activity(
            stateful_write,
            b"write_result",
            start_to_close_timeout=10,
        )
        return "completed"

@workflow.defn
class ConcurrentWorkflow:
    @workflow.run
    async def run(self, _: None) -> str:
        await workflow.execute_activity(
            concurrent_step,
            b"concurrent_done",
            start_to_close_timeout=10,
        )
        return "completed"

@workflow.defn
class ActivitySchedulingWorkflow:
    @workflow.run
    async def run(self, _: None) -> str:
        for i in range(5):
            await workflow.execute_activity(
                schedule_activity,
                f"activity_{i}".encode(),
                start_to_close_timeout=10,
            )
        return "completed"

# ─── Activity Definitions ────────────────────────────────────────────────────

@activity.defn
async def simple_step(payload: str) -> str:
    return payload

@activity.defn
async def multi_step(payload: bytes) -> bytes:
    return payload

@activity.defn
async def signal_step(step: int) -> None:
    pass

@activity.defn
async def cold_start_step(payload: bytes) -> bytes:
    return payload

@activity.defn
async def stateful_read(payload: bytes) -> bytes:
    return payload

@activity.defn
async def stateful_write(payload: bytes) -> bytes:
    return payload

@activity.defn
async def concurrent_step(payload: bytes) -> bytes:
    return payload

@activity.defn
async def schedule_activity(payload: bytes) -> bytes:
    return payload

# ─── Global State ────────────────────────────────────────────────────────────

temporal_client: Optional[temporalio.client.Client] = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global temporal_client
    temporal_client = await temporalio.client.Client.connect(
        "localhost:7233",
        namespace="default",
    )
    print(f"Connected to Temporal at localhost:7233")
    yield

app = FastAPI(lifespan=lifespan)

# ─── HTTP Endpoints ──────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "engine": "Temporal",
        "mode": "production",
        "persistence": "PostgreSQL",
        "durability": "synchronous",
    }

@app.post("/bench/simple_workflow")
async def simple_workflow():
    start = time.time()
    handle = await temporal_client.start_workflow(
        SimpleWorkflow.run,
        10,  # 10 steps
        id=f"simple-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": 10, "elapsed_ms": elapsed * 1000}

@app.post("/bench/multi_step")
async def multi_step_endpoint(request: Request):
    body = await request.json()
    steps = body.get("steps", 100)
    start = time.time()
    handle = await temporal_client.start_workflow(
        MultiStepWorkflow.run,
        steps,
        id=f"multi-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": steps, "elapsed_ms": elapsed * 1000}

@app.post("/bench/signal_storm")
async def signal_storm(request: Request):
    body = await request.json()
    num_signals = body.get("num_signals", 100)
    start = time.time()
    handle = await temporal_client.start_workflow(
        SignalStormWorkflow.run,
        num_signals,
        id=f"signal-{time.time_ns()}",
        task_queue="bench-queue",
    )
    # Send signals
    for i in range(num_signals):
        await handle.signal(SignalStormWorkflow.add_signal, f"signal_{i}".encode())
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "signals_received": num_signals, "elapsed_ms": elapsed * 1000}

@app.post("/bench/cold_start")
async def cold_start():
    start = time.time()
    handle = await temporal_client.start_workflow(
        ColdStartWorkflow.run,
        None,
        id=f"cold-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": 1, "elapsed_ms": elapsed * 1000}

@app.post("/bench/stateful")
async def stateful():
    start = time.time()
    handle = await temporal_client.start_workflow(
        StatefulWorkflow.run,
        None,
        id=f"stateful-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": 2, "elapsed_ms": elapsed * 1000}

@app.post("/bench/concurrent")
async def concurrent():
    start = time.time()
    handle = await temporal_client.start_workflow(
        ConcurrentWorkflow.run,
        None,
        id=f"concurrent-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": 1, "elapsed_ms": elapsed * 1000}

@app.post("/bench/activity_scheduling")
async def activity_scheduling():
    start = time.time()
    handle = await temporal_client.start_workflow(
        ActivitySchedulingWorkflow.run,
        None,
        id=f"activity-{time.time_ns()}",
        task_queue="bench-queue",
    )
    await handle.result()
    elapsed = time.time() - start
    return {"status": "completed", "steps": 5, "elapsed_ms": elapsed * 1000}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=7235)
