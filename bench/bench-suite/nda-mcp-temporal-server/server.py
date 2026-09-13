#!/usr/bin/env python3
"""
NDA-based MCP Tool Server with Temporal Durability (Event Sourcing)

A Python MCP server that executes tools using NDA binary format with
full Temporal durability via event sourcing. Each tool call goes through:
  start_workflow -> execute_activity -> complete_workflow

This provides the same durability guarantees as Temporal but with
zero-deserialization NDA binary format for tool arguments/results.

Architecture:
  [NDA MCP Bench] --shmem--> [NDA MCP Temporal Server] --gRPC--> [Temporal Server + PostgreSQL]
"""

import asyncio
import mmap
import os
import struct
import sys
import time
import threading
from typing import Optional

# Temporal SDK
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker

# Frame types
NDA_TOOL_CALL = 200

# NDA structures (binary format, no JSON)
NDA_TOOL_REQUEST_FMT = '<IIII'  # tool_id, arg_count, payload_offset, payload_len
NDA_TOOL_REQUEST_SIZE = struct.calcsize(NDA_TOOL_REQUEST_FMT)

NDA_TOOL_RESPONSE_FMT = '<III'  # success, result_offset, result_len
NDA_TOOL_RESPONSE_SIZE = struct.calcsize(NDA_TOOL_RESPONSE_FMT)

# Shmem configuration
SHMEM_PATH = '/dev/shm/nda-mcp-temporal-server.nmcp'
SHMEM_SIZE = 256 * 1024  # 256KB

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
            start_to_close_timeout=30,
        )
        return result

@activity.defn
async def nda_tool_activity(tool_input: dict) -> dict:
    """Execute NDA tool with simulated I/O."""
    tool_id = tool_input['tool_id']
    payload = tool_input['payload']
    
    if tool_id == 0:
        # tool_echo: zero-copy echo
        return {'success': True, 'result': payload}
    elif tool_id == 1:
        # tool_db_query: simulated DB query (5ms delay)
        await asyncio.sleep(0.005)
        # Parse payload and return binary result
        return {'success': True, 'result': simulate_db_query(payload)}
    elif tool_id == 2:
        # tool_api_call: simulated API call (10ms delay)
        await asyncio.sleep(0.010)
        # Parse payload and return binary result
        return {'success': True, 'result': simulate_api_call(payload)}
    else:
        return {'success': False, 'result': b'Unknown tool ID'}

def simulate_db_query(payload: bytes) -> bytes:
    """Simulate DB query with binary result."""
    if len(payload) < 8:
        return b'\x00\x00\x00\x00'  # error
    query_len = struct.unpack('<I', payload[0:4])[0]
    if len(payload) < 4 + query_len + 4:
        return b'\x00\x00\x00\x00'  # error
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
        return b'\x00\x00\x00\x00'  # error
    url_len = struct.unpack('<I', payload[0:4])[0]
    if len(payload) < 4 + url_len:
        return b'\x00\x00\x00\x00'  # error
    
    result = struct.pack('<I', 200)  # status code
    result += struct.pack('<I', 42)  # content length
    result += struct.pack('<Q', 1700000000)  # timestamp
    return result

# ─── NDA MCP Server (Shared Memory) ─────────────────────────────────────────

class NdaMcpTemporalServer:
    """NDA MCP server with Temporal durability via shared memory."""
    
    def __init__(self, temporal_client: Client):
        self.temporal_client = temporal_client
        self.shmem: Optional[mmap.mmap] = None
        self.shmem_file = None
        self.running = False
        self.workflow_counter = 0
        
    def start(self):
        """Start the NDA MCP server."""
        # Create shared memory using file-based approach (Linux compatible)
        self.shmem_file = open(SHMEM_PATH, 'w+b')
        self.shmem_file.truncate(SHMEM_SIZE)
        self.shmem = mmap.mmap(self.shmem_file.fileno(), SHMEM_SIZE)
        self.shmem.seek(0)
        self.shmem.write(b'\x00' * SHMEM_SIZE)
        
        self.running = True
        print(f"NDA MCP Temporal Server ready!")
        print(f"  Shmem path: {SHMEM_PATH}")
        print(f"  Frame type: NDA_TOOL_CALL ({NDA_TOOL_CALL})")
        print(f"  Durability: Full (Temporal event sourcing)")
        print(f"  Tools:")
        print(f"    - tool_echo (ID: 0) - Zero-copy echo")
        print(f"    - tool_db_query (ID: 1) - Simulated DB query (5ms)")
        print(f"    - tool_api_call (ID: 2) - Simulated API call (10ms)")
        print(f"\nWaiting for connections...\n")
        
        # Main loop
        while self.running:
            self.process_frame()
    
    def process_frame(self):
        """Process a single frame from shared memory."""
        # Read frame header (16 bytes)
        self.shmem.seek(0)
        header = self.shmem.read(16)
        if len(header) < 16:
            time.sleep(0.001)
            return
        
        magic = header[0:4]
        if magic != b'NMCP':
            time.sleep(0.001)
            return
        
        frame_type, payload_len, sequence_id = struct.unpack('<III', header[4:16])
        
        if frame_type != NDA_TOOL_CALL:
            time.sleep(0.001)
            return
        
        # Read payload
        self.shmem.seek(16)
        payload = self.shmem.read(payload_len)
        
        # Parse NDA tool request
        if len(payload) < NDA_TOOL_REQUEST_SIZE:
            return
        
        tool_id, arg_count, payload_offset, tool_payload_len = struct.unpack(
            NDA_TOOL_REQUEST_FMT, payload[:NDA_TOOL_REQUEST_SIZE]
        )
        
        tool_payload = payload[payload_offset:payload_offset + tool_payload_len]
        
        # Execute tool with Temporal durability
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            result = loop.run_until_complete(self.execute_tool_with_temporal(tool_id, tool_payload))
        finally:
            loop.close()
        
        # Build NDA response
        response_payload = self.build_response(result)
        
        # Write response frame
        self.shmem.seek(0)
        response_header = b'NMCP' + struct.pack('<III', frame_type, len(response_payload), sequence_id)
        self.shmem.write(response_header)
        self.shmem.write(response_payload)
        
        # Clear request (signal completion)
        self.shmem.seek(4)
        self.shmem.write(struct.pack('<I', 0))  # Clear frame_type
    
    async def execute_tool_with_temporal(self, tool_id: int, payload: bytes) -> dict:
        """Execute tool with Temporal event sourcing durability."""
        self.workflow_counter += 1
        workflow_id = f"nda-tool-{self.workflow_counter}-{int(time.time() * 1000)}"
        
        # Start Temporal workflow (event sourcing)
        handle = await self.temporal_client.start_workflow(
            NdaToolWorkflow.run,
            {'tool_id': tool_id, 'payload': payload},
            id=workflow_id,
            task_queue='nda-mcp-temporal-queue',
        )
        
        # Wait for result (full event sourcing durability)
        result = await handle.result()
        return result
    
    def build_response(self, result: dict) -> bytes:
        """Build NDA response payload."""
        success = 1 if result.get('success', False) else 0
        result_data = result.get('result', b'')
        
        response = struct.pack(NDA_TOOL_RESPONSE_FMT,
            success,
            NDA_TOOL_RESPONSE_SIZE,  # result_offset
            len(result_data),  # result_len
        )
        response += result_data
        return response
    
    def stop(self):
        """Stop the server."""
        self.running = False
        if self.shmem:
            self.shmem.close()
        if self.shmem_file:
            self.shmem_file.close()

# ─── Main ────────────────────────────────────────────────────────────────────

async def main():
    print("=== NDA-based MCP Tool Server (with Temporal Durability) ===\n")
    print("Pure Python MCP server with NDA binary format")
    print("Full Temporal durability via event sourcing\n")
    
    # Get Temporal address from environment or use default
    temporal_address = os.environ.get('TEMPORAL_ADDRESS', 'localhost:7233')
    print(f"Connecting to Temporal server at {temporal_address}...")
    temporal_client = await Client.connect(
        temporal_address,
        namespace="default",
    )
    print("Connected to Temporal\n")
    
    # Start worker
    print("Starting Temporal worker...")
    worker = Worker(
        temporal_client,
        task_queue="nda-mcp-temporal-queue",
        workflows=[NdaToolWorkflow],
        activities=[nda_tool_activity],
    )
    worker_task = asyncio.create_task(worker.run())
    print("Temporal worker started\n")
    
    # Start NDA MCP server
    server = NdaMcpTemporalServer(temporal_client)
    
    try:
        # Run server in main thread
        server.start()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.stop()
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass

if __name__ == "__main__":
    asyncio.run(main())
