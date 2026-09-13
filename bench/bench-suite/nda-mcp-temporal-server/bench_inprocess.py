#!/usr/bin/env python3
"""
NDA MCP + Temporal Benchmark (In-Process)

Runs Temporal server in-process for benchmarking without Docker.
Compares NDA binary format with Temporal event sourcing durability.
"""

import asyncio
import struct
import time
import statistics
import os
import sys
from datetime import timedelta

# Temporal SDK
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker
from temporalio.testing import WorkflowEnvironment

# Frame types
NDA_TOOL_CALL = 200

# NDA structures (binary format, no JSON)
NDA_TOOL_REQUEST_FMT = '<IIII'  # tool_id, arg_count, payload_offset, payload_len
NDA_TOOL_REQUEST_SIZE = struct.calcsize(NDA_TOOL_REQUEST_FMT)

NDA_TOOL_RESPONSE_FMT = '<III'  # success, result_offset, result_len
NDA_TOOL_RESPONSE_SIZE = struct.calcsize(NDA_TOOL_RESPONSE_FMT)

# ─── Temporal Workflow Definitions ──────────────────────────────────────────

@workflow.defn
class NdaToolWorkflow:
    """Temporal workflow for NDA tool execution with event sourcing durability."""
    
    @workflow.run
    async def run(self, tool_input: dict) -> dict:
        """Execute tool as Temporal activity with full event sourcing."""
        result = await workflow.execute_activity(
            nda_tool_activity,
            tool_input,
            start_to_close_timeout=timedelta(seconds=30),
        )
        return result

@activity.defn
async def nda_tool_activity(tool_input: dict) -> dict:
    """Execute NDA tool with simulated I/O."""
    tool_id = tool_input['tool_id']
    # Convert payload from list to bytes (Temporal serializes bytes as list of ints)
    payload = tool_input['payload']
    if isinstance(payload, list):
        payload = bytes(payload)
    
    if tool_id == 0:
        # tool_echo: zero-copy echo
        return {'success': True, 'result': payload}
    elif tool_id == 1:
        # tool_db_query: simulated DB query (5ms delay)
        await asyncio.sleep(0.005)
        return {'success': True, 'result': simulate_db_query(payload)}
    elif tool_id == 2:
        # tool_api_call: simulated API call (10ms delay)
        await asyncio.sleep(0.010)
        return {'success': True, 'result': simulate_api_call(payload)}
    else:
        return {'success': False, 'result': b'Unknown tool ID'}

def simulate_db_query(payload: bytes) -> bytes:
    """Simulate DB query with binary result."""
    if len(payload) < 8:
        return b'\x00\x00\x00\x00'
    query_len = struct.unpack('<I', payload[0:4])[0]
    if len(payload) < 4 + query_len + 4:
        return b'\x00\x00\x00\x00'
    row_count = struct.unpack('<I', payload[4+query_len:4+query_len+4])[0]
    
    result = struct.pack('<I', row_count)
    for i in range(row_count):
        result += struct.pack('<I', i)
        name = f'user_{i}'.encode()[:16].ljust(16, b'\x00')
        result += name
        result += struct.pack('<Q', i * 100)
        result += struct.pack('<Q', 1700000000 + i)
    return result

def simulate_api_call(payload: bytes) -> bytes:
    """Simulate API call with binary result."""
    if len(payload) < 4:
        return b'\x00\x00\x00\x00'
    url_len = struct.unpack('<I', payload[0:4])[0]
    if len(payload) < 4 + url_len:
        return b'\x00\x00\x00\x00'
    
    result = struct.pack('<I', 200)  # status code
    result += struct.pack('<I', 42)  # content length
    result += struct.pack('<Q', 1700000000)  # timestamp
    return result

# ─── NDA MCP Client (Direct Temporal) ───────────────────────────────────────

class NdaMcpTemporalClient:
    """NDA MCP client that calls Temporal directly."""
    
    def __init__(self, client: Client):
        self.client = client
        self.workflow_counter = 0
    
    async def call(self, tool_id: int, payload: bytes) -> dict:
        """Call a tool via Temporal workflow."""
        self.workflow_counter += 1
        workflow_id = f"nda-tool-{self.workflow_counter}-{int(time.time() * 1000)}"
        
        # Start Temporal workflow (event sourcing)
        handle = await self.client.start_workflow(
            NdaToolWorkflow.run,
            {'tool_id': tool_id, 'payload': payload},
            id=workflow_id,
            task_queue='nda-mcp-temporal-queue',
        )
        
        # Wait for result (full event sourcing durability)
        result = await handle.result()
        return result

async def bench_tool_call(client: NdaMcpTemporalClient, tool_id: int, payload: bytes, iterations: int):
    """Benchmark a tool call."""
    tool_name = {0: 'tool_echo', 1: 'tool_db_query', 2: 'tool_api_call'}.get(tool_id, 'unknown')
    
    # Warmup
    for _ in range(5):
        try:
            await client.call(tool_id, payload)
        except:
            pass
    
    # Benchmark
    latencies = []
    successes = 0
    
    for _ in range(iterations):
        start = time.perf_counter()
        try:
            result = await client.call(tool_id, payload)
            if result.get('success', False):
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
    
    print(f"Benchmarking {tool_name} ({iterations} iterations)...")
    print(f"  p50:  {p50:.2f}ms")
    print(f"  p99:  {p99:.2f}ms")
    print(f"  mean: {mean:.2f}ms")
    print(f"  throughput: {ops_per_sec:.1f} ops/s")
    print(f"  success: {successes}/{iterations}")
    print()

async def main():
    print("=== NDA MCP + Temporal Benchmark (In-Process) ===\n")
    print("NDA binary format with Temporal event sourcing durability\n")
    
    # Start in-process Temporal server
    print("Starting in-process Temporal server...")
    env = await WorkflowEnvironment.start_local()
    print("Temporal server started\n")
    
    try:
        # Start worker
        print("Starting Temporal worker...")
        worker = Worker(
            env.client,
            task_queue="nda-mcp-temporal-queue",
            workflows=[NdaToolWorkflow],
            activities=[nda_tool_activity],
        )
        worker_task = asyncio.create_task(worker.run())
        print("Worker started\n")
        
        # Create client
        client = NdaMcpTemporalClient(env.client)
        
        # Benchmark tool_echo (20 iterations - slower due to Temporal)
        echo_payload = b"test echo payload for temporal benchmark"
        await bench_tool_call(client, 0, echo_payload, 20)
                    
        # Benchmark tool_db_query (10 iterations - slower due to Temporal)
        db_payload = struct.pack('<I', 30)  # query_len
        db_payload += b"SELECT * FROM users WHERE id = ?"  # query (30 bytes)
        db_payload += struct.pack('<I', 10)  # row_count
        await bench_tool_call(client, 1, db_payload, 10)
                    
        # Benchmark tool_api_call (10 iterations - slower due to Temporal)
        api_payload = struct.pack('<I', 30)  # url_len
        api_payload += b"https://api.example.com/data"  # url (30 bytes)
        await bench_tool_call(client, 2, api_payload, 10)
        
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass
        await env.shutdown()
    
    print("Benchmark complete!\n")
    print("Key insight: NDA MCP with Temporal has event sourcing overhead.")
    print("Each tool call goes through: start_workflow -> execute_activity -> complete_workflow")

if __name__ == "__main__":
    asyncio.run(main())
