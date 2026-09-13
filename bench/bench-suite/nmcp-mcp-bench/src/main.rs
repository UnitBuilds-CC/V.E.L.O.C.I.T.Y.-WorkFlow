//! NMCP MCP Tool Benchmark Client
//!
//! Benchmarks MCP tool calls via the NMCP binary protocol over shared memory.
//! This provides a true end-to-end comparison:
//! - Raw MCP: JSON-RPC over stdio (no durability)
//! - Velocity HTTP: JSON-RPC over HTTP (durability)
//! - NMCP MCP: Binary protocol over shmem (durability)

use std::time::Instant;
use velocity_nmcp_protocol::NmcpShmemClient;
use serde::{Deserialize, Serialize};

const CALL_MCP_TOOL: u32 = 100;

#[derive(Serialize)]
struct McpToolRequest {
    tool_name: String,
    arguments: serde_json::Value,
}

#[derive(Deserialize)]
struct McpToolResponse {
    success: bool,
    _result: Option<serde_json::Value>,
    error: Option<String>,
}

fn bench_tool_call(client: &NmcpShmemClient, tool_name: &str, arguments: &serde_json::Value, iterations: usize) {
    println!("Benchmarking {} ({} iterations)...", tool_name, iterations);
    
    let request = McpToolRequest {
        tool_name: tool_name.to_string(),
        arguments: arguments.clone(),
    };
    let request_bytes = serde_json::to_vec(&request).unwrap();
    
    // Warmup
    for _ in 0..10 {
        let _ = client.call(CALL_MCP_TOOL, request_bytes.clone());
    }
    
    // Benchmark
    let mut latencies = Vec::with_capacity(iterations);
    let start = Instant::now();
    
    for _i in 0..iterations {
        let frame_start = Instant::now();
        let response = client.call(CALL_MCP_TOOL, request_bytes.clone());
        let latency = frame_start.elapsed();
        
        match response {
            Ok(resp_frame) => {
                let resp: Result<McpToolResponse, _> = serde_json::from_slice(&resp_frame.payload);
                match resp {
                    Ok(r) if r.success => {
                        latencies.push(latency);
                    }
                    Ok(r) => {
                        eprintln!("Tool error: {:?}", r.error);
                    }
                    Err(e) => {
                        eprintln!("Parse error: {}", e);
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
    println!("=== NMCP MCP Tool Benchmark ===\n");

    let shmem_path = "/tmp/nmcp-mcp-server.nmcp";
    println!("Connecting to NMCP MCP server at: {}\n", shmem_path);
    
    let client = NmcpShmemClient::new(shmem_path.to_string());
    
    // Benchmark bench_echo (micro)
    let echo_args = serde_json::json!({
        "text": "benchmark test"
    });
    bench_tool_call(&client, "bench_echo", &echo_args, 1000);
    
    // Benchmark bench_db_query (realistic I/O)
    let db_args = serde_json::json!({
        "query": "SELECT * FROM users WHERE active = true",
        "row_count": 10
    });
    bench_tool_call(&client, "bench_db_query", &db_args, 500);
    
    // Benchmark bench_api_call (realistic I/O)
    let api_args = serde_json::json!({
        "url": "https://api.example.com/data",
        "method": "GET"
    });
    bench_tool_call(&client, "bench_api_call", &api_args, 500);
    
    println!("Benchmark complete!");
}
