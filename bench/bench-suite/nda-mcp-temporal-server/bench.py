#!/usr/bin/env python3
"""
NDA-based MCP Tool Benchmark (Temporal Durability)

Benchmarks tool execution against the NDA MCP server with Temporal durability.
Uses shared memory IPC with NDA binary format.
"""

import mmap
import struct
import time
import statistics
import os

# Frame types
NDA_TOOL_CALL = 200

# NDA structures
NDA_TOOL_REQUEST_FMT = '<IIII'
NDA_TOOL_REQUEST_SIZE = struct.calcsize(NDA_TOOL_REQUEST_FMT)

NDA_TOOL_RESPONSE_FMT = '<III'
NDA_TOOL_RESPONSE_SIZE = struct.calcsize(NDA_TOOL_RESPONSE_FMT)

SHMEM_PATH = '/dev/shm/nda-mcp-temporal-server.nmcp'

class NdaMcpClient:
    """NDA MCP client for shared memory IPC."""
    
    def __init__(self, shmem_path: str):
        self.shmem_path = shmem_path
        self.shmem: mmap.mmap = None
        self.shmem_file = None
        self.sequence_id = 0
        
    def connect(self):
        """Connect to the NDA MCP server."""
        # Open existing shared memory file (Linux compatible)
        self.shmem_file = open(self.shmem_path, 'r+b')
        self.shmem = mmap.mmap(self.shmem_file.fileno(), 256 * 1024)
        
    def call(self, tool_id: int, payload: bytes) -> dict:
        """Call a tool via shared memory."""
        self.sequence_id += 1
        
        # Build NDA request
        request = struct.pack(NDA_TOOL_REQUEST_FMT,
            tool_id,
            1,  # arg_count
            NDA_TOOL_REQUEST_SIZE,  # payload_offset
            len(payload),  # payload_len
        )
        request += payload
        
        # Build frame
        frame_header = b'NMCP' + struct.pack('<III', NDA_TOOL_CALL, len(request), self.sequence_id)
        frame = frame_header + request
        
        # Write request
        self.shmem.seek(0)
        self.shmem.write(frame)
        
        # Wait for response (poll frame_type)
        timeout = time.time() + 30.0
        while time.time() < timeout:
            self.shmem.seek(4)
            frame_type = struct.unpack('<I', self.shmem.read(4))[0]
            if frame_type == 0:
                # Response ready
                break
            time.sleep(0.0001)
        else:
            raise TimeoutError("No response from server")
        
        # Read response
        self.shmem.seek(0)
        resp_header = self.shmem.read(16)
        magic = resp_header[0:4]
        if magic != b'NMCP':
            raise ValueError("Invalid response magic")
        
        resp_frame_type, resp_payload_len, resp_seq_id = struct.unpack('<III', resp_header[4:16])
        resp_payload = self.shmem.read(resp_payload_len)
        
        # Parse NDA response
        if len(resp_payload) < NDA_TOOL_RESPONSE_SIZE:
            raise ValueError("Response too short")
        
        success, result_offset, result_len = struct.unpack(
            NDA_TOOL_RESPONSE_FMT, resp_payload[:NDA_TOOL_RESPONSE_SIZE]
        )
        result = resp_payload[result_offset:result_offset + result_len]
        
        return {'success': success == 1, 'result': result}
    
    def close(self):
        """Close the connection."""
        if self.shmem:
            self.shmem.close()
        if self.shmem_file:
            self.shmem_file.close()

def bench_tool_call(client: NdaMcpClient, tool_id: int, payload: bytes, iterations: int):
    """Benchmark a tool call."""
    tool_name = {0: 'tool_echo', 1: 'tool_db_query', 2: 'tool_api_call'}.get(tool_id, 'unknown')
    
    # Warmup
    for _ in range(5):
        try:
            client.call(tool_id, payload)
        except:
            pass
    
    # Benchmark
    latencies = []
    successes = 0
    
    for _ in range(iterations):
        start = time.perf_counter()
        try:
            result = client.call(tool_id, payload)
            if result['success']:
                successes += 1
        except Exception as e:
            pass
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
    print(f"  throughput: {ops_per_sec:.0f} ops/s")
    print(f"  success: {successes}/{iterations}")
    print()

def main():
    print("=== NDA-based MCP Tool Benchmark (Temporal Durability) ===\n")
    print("Pure Python tool execution with NDA binary format")
    print("Full Temporal durability (event sourcing via PostgreSQL)\n")
    
    print(f"Connecting to NDA MCP Temporal Server at: {SHMEM_PATH}\n")
    
    client = NdaMcpClient(SHMEM_PATH)
    client.connect()
    
    # Benchmark tool_echo (100 iterations - slower due to Temporal)
    echo_payload = b"test echo payload for temporal benchmark"
    bench_tool_call(client, 0, echo_payload, 100)
    
    # Benchmark tool_db_query (50 iterations - slower due to Temporal)
    db_payload = struct.pack('<I', 30)  # query_len
    db_payload += b"SELECT * FROM users WHERE id = ?"  # query (30 bytes)
    db_payload += struct.pack('<I', 10)  # row_count
    bench_tool_call(client, 1, db_payload, 50)
    
    # Benchmark tool_api_call (50 iterations - slower due to Temporal)
    api_payload = struct.pack('<I', 30)  # url_len
    api_payload += b"https://api.example.com/data"  # url (30 bytes)
    bench_tool_call(client, 2, api_payload, 50)
    
    client.close()
    
    print("Benchmark complete!\n")
    print("Key insight: NDA MCP with Temporal has event sourcing overhead.")
    print("Each tool call goes through: start_workflow -> execute_activity -> complete_workflow")
    print("All events are persisted to PostgreSQL with synchronous_commit=on")

if __name__ == "__main__":
    main()
