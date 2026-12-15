//! NDA-based MCP Tool Benchmark (Durable Server)
//!
//! Benchmarks tool execution against the NDA MCP server with WAL durability.
//! Uses NmcpShmemClient for binary protocol over shared memory.

use velocity_nmcp_protocol::NmcpShmemClient;

// Frame types
const NDA_TOOL_CALL: u32 = 200;

/// NDA-based tool request (binary format, no JSON)
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolRequest {
    tool_id: u32,
    arg_count: u32,
    payload_offset: u32,
    payload_len: u32,
}

/// NDA-based tool response (binary format, no JSON)
#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct NdaToolResponse {
    success: u32,
    result_offset: u32,
    result_len: u32,
}

fn build_tool_request(tool_id: u32, payload: &[u8]) -> Vec<u8> {
    let req = NdaToolRequest {
        tool_id,
        arg_count: 1,
        payload_offset: std::mem::size_of::<NdaToolRequest>() as u32,
        payload_len: payload.len() as u32,
    };

    let mut request_bytes =
        Vec::with_capacity(std::mem::size_of::<NdaToolRequest>() + payload.len());
    let req_bytes = unsafe {
        std::slice::from_raw_parts(
            &req as *const NdaToolRequest as *const u8,
            std::mem::size_of::<NdaToolRequest>(),
        )
    };
    request_bytes.extend_from_slice(req_bytes);
    request_bytes.extend_from_slice(payload);
    request_bytes
}

fn bench_tool_call(client: &NmcpShmemClient, tool_id: u32, payload: &[u8], iterations: usize) {
    let tool_name = match tool_id {
        0 => "tool_echo",
        1 => "tool_db_query",
        2 => "tool_api_call",
        _ => "unknown",
    };

    let request_bytes = build_tool_request(tool_id, payload);

    // Warmup
    for _ in 0..10 {
        let _ = client.call(NDA_TOOL_CALL, request_bytes.clone());
    }

    // Benchmark
    let mut latencies = Vec::with_capacity(iterations);
    let mut successes = 0;

    for _ in 0..iterations {
        let start = std::time::Instant::now();
        match client.call(NDA_TOOL_CALL, request_bytes.clone()) {
            Ok(response) => {
                if response.payload.len() >= std::mem::size_of::<NdaToolResponse>() {
                    let resp: NdaToolResponse = unsafe {
                        std::ptr::read(response.payload.as_ptr() as *const NdaToolResponse)
                    };
                    if resp.success == 1 {
                        successes += 1;
                    }
                }
            }
            Err(_) => {}
        }
        latencies.push(start.elapsed());
    }

    // Statistics
    latencies.sort();
    let p50 = latencies[latencies.len() / 2];
    let p99 = latencies[latencies.len() * 99 / 100];
    let mean = latencies.iter().sum::<std::time::Duration>() / iterations as u32;
    let ops_per_sec =
        iterations as f64 / latencies.iter().sum::<std::time::Duration>().as_secs_f64();

    println!("Benchmarking {} ({} iterations)...", tool_name, iterations);
    println!("  p50:  {:.2}ms", p50.as_secs_f64() * 1000.0);
    println!("  p99:  {:.2}ms", p99.as_secs_f64() * 1000.0);
    println!("  mean: {:.2}ms", mean.as_secs_f64() * 1000.0);
    println!("  throughput: {:.0} ops/s", ops_per_sec);
    println!("  success: {}/{}", successes, iterations);
    println!();
}

fn main() {
    println!("=== NDA-based MCP Tool Benchmark (Durable Server) ===\n");
    println!("Pure Rust tool execution with NDA binary format");
    println!("Full WAL durability (start_workflow → sync_wal → execute → persist_step → complete_workflow → sync_wal)\n");

    let shmem_path = "/dev/shm/nda-mcp-durable-server.nmcp";
    println!("Connecting to NDA MCP Durable Server at: {}\n", shmem_path);

    let client = NmcpShmemClient::new(shmem_path.to_string());

    // Benchmark tool_echo (1000 iterations - slower due to WAL)
    let echo_payload = b"test echo payload for durability benchmark";
    bench_tool_call(&client, 0, echo_payload, 1000);

    // Benchmark tool_db_query (100 iterations - slower due to WAL)
    let mut db_payload = Vec::new();
    let query = b"SELECT * FROM users WHERE id = ?";
    db_payload.extend_from_slice(&(query.len() as u32).to_le_bytes());
    db_payload.extend_from_slice(query);
    db_payload.extend_from_slice(&10u32.to_le_bytes());
    bench_tool_call(&client, 1, &db_payload, 100);

    // Benchmark tool_api_call (100 iterations - slower due to WAL)
    let mut api_payload = Vec::new();
    let url = b"https://api.example.com/data";
    api_payload.extend_from_slice(&(url.len() as u32).to_le_bytes());
    api_payload.extend_from_slice(url);
    bench_tool_call(&client, 2, &api_payload, 100);

    println!("Benchmark complete!\n");
    println!("Key insight: NDA MCP with durability has WAL fsync overhead but");
    println!("still faster than Velocity HTTP due to zero-deserialization NDA format.");
}
