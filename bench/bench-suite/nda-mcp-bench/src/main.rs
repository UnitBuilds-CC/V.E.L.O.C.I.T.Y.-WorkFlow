//! NDA-based MCP Tool Benchmark Client
//!
//! Benchmarks MCP tool calls via NMCP binary protocol with NDA tool execution.
//! This is the TRUE NMCP architecture:
//! - Binary frames over shared memory
//! - NDA binary format for tool arguments/results
//! - Zero-deserialization tool execution (pure Rust, no JSON)
//!
//! Comparison:
//! - Raw MCP: JSON-RPC over stdio (no durability)
//! - Velocity HTTP: JSON-RPC over HTTP (durability, JSON parsing)
//! - NMCP MCP: Binary over shmem (durability, JSON parsing)
//! - NDA MCP: Binary over shmem (durability, ZERO deserialization)

use std::time::Instant;
use velocity_nmcp_protocol::NmcpShmemClient;

const NDA_TOOL_CALL: u32 = 200;

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolRequest {
    tool_id: u32,
    arg_count: u32,
    payload_offset: u32,
    payload_len: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolResponse {
    success: u32,
    result_offset: u32,
    result_len: u32,
}

fn bench_tool_call(client: &NmcpShmemClient, tool_id: u32, payload: &[u8], iterations: usize) {
    let tool_name = match tool_id {
        0 => "tool_echo",
        1 => "tool_db_query",
        2 => "tool_api_call",
        _ => "unknown",
    };
    
    println!("Benchmarking {} ({} iterations)...", tool_name, iterations);
    
    // Build NDA request
    let req = NdaToolRequest {
        tool_id,
        arg_count: 1,
        payload_offset: std::mem::size_of::<NdaToolRequest>() as u32,
        payload_len: payload.len() as u32,
    };
    
    let mut request_bytes = Vec::with_capacity(std::mem::size_of::<NdaToolRequest>() + payload.len());
    let req_bytes = unsafe {
        std::slice::from_raw_parts(
            &req as *const NdaToolRequest as *const u8,
            std::mem::size_of::<NdaToolRequest>(),
        )
    };
    request_bytes.extend_from_slice(req_bytes);
    request_bytes.extend_from_slice(payload);
    
    // Warmup
    for _ in 0..10 {
        let _ = client.call(NDA_TOOL_CALL, request_bytes.clone());
    }
    
    // Benchmark
    let mut latencies = Vec::with_capacity(iterations);
    let start = Instant::now();
    
    for _ in 0..iterations {
        let frame_start = Instant::now();
        let response = client.call(NDA_TOOL_CALL, request_bytes.clone());
        let latency = frame_start.elapsed();
        
        match response {
            Ok(resp_frame) => {
                if resp_frame.payload.len() >= std::mem::size_of::<NdaToolResponse>() {
                    let resp: NdaToolResponse = unsafe {
                        std::ptr::read(resp_frame.payload.as_ptr() as *const NdaToolResponse)
                    };
                    if resp.success == 1 {
                        latencies.push(latency);
                    }
                }
            }
            Err(e) => {
                eprintln!("Request error: {}", e);
            }
        }
    }
    
    let total_time = start.elapsed();
    
    if latencies.is_empty() {
        println!("  No successful calls");
        return;
    }
    
    latencies.sort();
    let p50 = latencies[latencies.len() / 2];
    let p99 = latencies[(latencies.len() as f64 * 0.99) as usize];
    let mean = latencies.iter().sum::<std::time::Duration>() / latencies.len() as u32;
    let throughput = latencies.len() as f64 / total_time.as_secs_f64();
    
    println!("  p50:  {:.2}ms", p50.as_secs_f64() * 1000.0);
    println!("  p99:  {:.2}ms", p99.as_secs_f64() * 1000.0);
    println!("  mean: {:.2}ms", mean.as_secs_f64() * 1000.0);
    println!("  throughput: {:.0} ops/s", throughput);
    println!("  success: {}/{}", latencies.len(), iterations);
    println!();
}

fn main() {
    println!("=== NDA-based MCP Tool Benchmark ===\n");
    println!("Pure Rust tool execution with NDA binary format");
    println!("Zero-deserialization tax\n");

    let shmem_path = "/dev/shm/nda-mcp-server.nmcp";
    println!("Connecting to NDA MCP server at: {}\n", shmem_path);
    
    let client = NmcpShmemClient::new(shmem_path.to_string());
    
    // Benchmark tool_echo (zero-copy)
    let echo_payload = b"benchmark test payload for NDA";
    bench_tool_call(&client, 0, echo_payload, 10000);
    
    // Benchmark tool_db_query (simulated 5ms delay)
    let query = b"SELECT * FROM users WHERE active = true";
    let mut db_payload = Vec::new();
    db_payload.extend_from_slice(&(query.len() as u32).to_le_bytes());
    db_payload.extend_from_slice(query);
    db_payload.extend_from_slice(&10u32.to_le_bytes()); // 10 rows
    bench_tool_call(&client, 1, &db_payload, 1000);
    
    // Benchmark tool_api_call (simulated 10ms delay)
    let url = b"https://api.example.com/data";
    let mut api_payload = Vec::new();
    api_payload.extend_from_slice(&(url.len() as u32).to_le_bytes());
    api_payload.extend_from_slice(url);
    api_payload.push(0); // GET method
    bench_tool_call(&client, 2, &api_payload, 1000);
    
    println!("Benchmark complete!");
    println!("\nKey insight: NDA MCP has ZERO deserialization overhead.");
    println!("Tools execute directly in Rust with binary data.");
    println!("No JSON parsing, no child processes, no serialization tax.");
}
