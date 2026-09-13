#!/usr/bin/env python3
"""
Simple Temporal Workflow Benchmark

Measures Temporal event sourcing overhead for simple workflow execution.
Compares directly with Velocity WAL durability overhead.
"""

import asyncio
import time
import statistics
from datetime import timedelta

# Temporal SDK
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker
from temporalio.testing import WorkflowEnvironment

# ─── Temporal Workflow Definitions ──────────────────────────────────────────

@workflow.defn
class SimpleWorkflow:
    """Simple workflow for benchmarking event sourcing overhead."""
    
    @workflow.run
    async def run(self, tool_id: int) -> str:
        """Execute simple activity with full event sourcing."""
        result = await workflow.execute_activity(
            simple_activity,
            tool_id,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return result

@activity.defn
async def simple_activity(tool_id: int) -> str:
    """Simple activity with no simulated I/O (pure overhead measurement)."""
    if tool_id == 0:
        return "echo"
    elif tool_id == 1:
        await asyncio.sleep(0.005)  # 5ms simulated DB query
        return "db_query"
    elif tool_id == 2:
        await asyncio.sleep(0.010)  # 10ms simulated API call
        return "api_call"
    return "unknown"

async def bench_workflow(client: Client, tool_id: int, iterations: int):
    """Benchmark a workflow execution."""
    tool_name = {0: 'tool_echo', 1: 'tool_db_query', 2: 'tool_api_call'}.get(tool_id, 'unknown')
    
    # Warmup
    for i in range(3):
        try:
            handle = await client.start_workflow(
                SimpleWorkflow.run,
                tool_id,
                id=f"warmup-{tool_id}-{i}",
                task_queue='bench-queue',
            )
            await handle.result()
        except:
            pass
    
    # Benchmark
    latencies = []
    successes = 0
    
    for i in range(iterations):
        start = time.perf_counter()
        try:
            handle = await client.start_workflow(
                SimpleWorkflow.run,
                tool_id,
                id=f"bench-{tool_id}-{i}-{int(time.time() * 1000000)}",
                task_queue='bench-queue',
            )
            result = await handle.result()
            successes += 1
        except Exception as e:
            print(f"  Error: {e}")
        latencies.append((time.perf_counter() - start) * 1000)  # ms
    
    # Statistics
    latencies.sort()
    p50 = latencies[len(latencies) // 2]
    p99 = latencies[len(latencies) * 99 // 100]
    mean = statistics.mean(latencies)
    total_sec = sum(latencies) / 1000
    ops_per_sec = iterations / total_sec if total_sec > 0 else 0
    
    print(f"{tool_name} ({iterations} iterations):")
    print(f"  p50:  {p50:.2f}ms")
    print(f"  p99:  {p99:.2f}ms")
    print(f"  mean: {mean:.2f}ms")
    print(f"  throughput: {ops_per_sec:.1f} ops/s")
    print(f"  success: {successes}/{iterations}")
    print()

async def main():
    print("=== Temporal Event Sourcing Benchmark ===\n")
    print("Measuring pure Temporal workflow overhead (in-memory persistence)\n")
    
    # Start in-process Temporal server
    print("Starting in-process Temporal server...")
    env = await WorkflowEnvironment.start_local()
    print("Temporal server started\n")
    
    try:
        # Start worker
        print("Starting Temporal worker...")
        worker = Worker(
            env.client,
            task_queue="bench-queue",
            workflows=[SimpleWorkflow],
            activities=[simple_activity],
        )
        worker_task = asyncio.create_task(worker.run())
        print("Worker started\n")
        
        # Benchmark tool_echo (10 iterations)
        await bench_workflow(env.client, 0, 10)
        
        # Benchmark tool_db_query (10 iterations)
        await bench_workflow(env.client, 1, 10)
        
        # Benchmark tool_api_call (10 iterations)
        await bench_workflow(env.client, 2, 10)
        
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass
        await env.shutdown()
    
    print("Benchmark complete!")

if __name__ == "__main__":
    asyncio.run(main())
