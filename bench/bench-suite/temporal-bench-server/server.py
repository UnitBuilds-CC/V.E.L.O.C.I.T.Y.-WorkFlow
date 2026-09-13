"""
Temporal Benchmark Server - Matches velocity-bench-server API.
"""

import asyncio
import time
from typing import Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
import uvicorn

from temporalio.client import Client
from temporalio.worker import Worker

from workflows import BenchWorkflow, SignalWorkflow, step_activity

# ─── Global State ────────────────────────────────────────────────────────────

client: Optional[Client] = None
worker_task: Optional[asyncio.Task] = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global client, worker_task
    client = await Client.connect("localhost:7233", namespace="default")
    print("Connected to Temporal at localhost:7233")

    worker = Worker(
        client,
        task_queue="bench-queue",
        workflows=[BenchWorkflow, SignalWorkflow],
        activities=[step_activity],
    )
    worker_task = asyncio.create_task(worker.run())
    print("Worker started on bench-queue")
    yield
    await worker.shutdown()

app = FastAPI(lifespan=lifespan)

# ─── Endpoints ───────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok", "engine": "Temporal", "persistence": "PostgreSQL", "durability": "synchronous"}

@app.post("/bench/simple_workflow")
async def simple_workflow():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 10,
        id=f"simple-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 10, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/multi_step")
async def multi_step(request: Request):
    body = await request.json()
    steps = body.get("steps", 100)
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, steps,
        id=f"multi-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": steps, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/signal_storm")
async def signal_storm(request: Request):
    body = await request.json()
    num = body.get("num_signals", 100)
    start = time.time()
    handle = await client.start_workflow(
        SignalWorkflow.run, num,
        id=f"signal-{time.time_ns()}", task_queue="bench-queue",
    )
    for i in range(num):
        await handle.signal(SignalWorkflow.add_signal, f"signal_{i}")
    await handle.result()
    return {"status": "completed", "signals": num, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/cold_start")
async def cold_start():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 1,
        id=f"cold-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 1, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/stateful")
async def stateful():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 2,
        id=f"stateful-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 2, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/query_burst")
async def query_burst():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 5,
        id=f"query-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 5, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/mixed_operations")
async def mixed_operations():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 3,
        id=f"mixed-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 3, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/search_attributes")
async def search_attributes():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 2,
        id=f"search-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 2, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/concurrent")
async def concurrent():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 1,
        id=f"concurrent-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 1, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/activity_scheduling")
async def activity_scheduling():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 5,
        id=f"activity-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 5, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/throughput_ceiling")
async def throughput_ceiling():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 10,
        id=f"throughput-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 10, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/tail_latency")
async def tail_latency():
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 10,
        id=f"tail-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "steps": 10, "elapsed_ms": (time.time() - start) * 1000}

@app.post("/bench/payload")
async def payload(request: Request):
    body = await request.body()
    start = time.time()
    handle = await client.start_workflow(
        BenchWorkflow.run, 1,
        id=f"payload-{time.time_ns()}", task_queue="bench-queue",
    )
    await handle.result()
    return {"status": "completed", "elapsed_ms": (time.time() - start) * 1000, "size": len(body)}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=7235)
