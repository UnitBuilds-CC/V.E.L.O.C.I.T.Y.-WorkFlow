//! NMCP Binary Protocol Benchmark
//!
//! Benchmarks the real NMCP shared memory IPC protocol against
//! the velocity-classic-server (not HTTP JSON-RPC).

use std::time::Instant;
use velocity_classic::nmcp_router::ClassicFrameTypes;
use velocity_nmcp_protocol::NmcpShmemClient;

fn main() {
    println!("=== NMCP Binary Protocol Benchmark ===\n");

    let shmem_path = "/tmp/velocity-classic.nmcp";

    // Connect to the velocity-classic-server via shared memory
    let client = NmcpShmemClient::new(shmem_path.to_string());

    println!("Connected to NMCP server at {}", shmem_path);
    println!();

    // Benchmark 1: Health check (minimal round-trip)
    bench_health_check(&client, 1000);

    // Benchmark 2: START_WORKFLOW (workflow creation)
    bench_start_workflow(&client, 1000);

    // Benchmark 3: SIGNAL_WORKFLOW (signal delivery)
    bench_signal_workflow(&client, 1000);

    // Benchmark 4: QUERY_WORKFLOW (query execution)
    bench_query_workflow(&client, 1000);

    println!("\n=== Benchmark Complete ===");
}

fn bench_health_check(client: &NmcpShmemClient, iterations: usize) {
    println!("--- Health Check ({} iterations) ---", iterations);

    // Warmup
    for _ in 0..10 {
        let _ = client.call(ClassicFrameTypes::HEALTH_CHECK, b"{}".to_vec());
    }

    let mut latencies = Vec::with_capacity(iterations);
    let mut successes = 0;

    for _ in 0..iterations {
        let start = Instant::now();
        match client.call(ClassicFrameTypes::HEALTH_CHECK, b"{}".to_vec()) {
            Ok(_resp) => {
                successes += 1;
                let elapsed = start.elapsed();
                latencies.push(elapsed.as_micros() as f64 / 1000.0); // Convert to ms
            }
            Err(e) => {
                eprintln!("Health check failed: {}", e);
            }
        }
    }

    print_stats("Health Check", &latencies, successes, iterations);
}

fn bench_start_workflow(client: &NmcpShmemClient, iterations: usize) {
    println!("\n--- START_WORKFLOW ({} iterations) ---", iterations);

    let payload = serde_json::json!({
        "workflow_id": "bench-wf-001",
        "workflow_type": "bench_echo",
        "input": {"message": "benchmark test"}
    });
    let _payload_bytes = serde_json::to_vec(&payload).unwrap();

    // Warmup
    for i in 0..10 {
        let p = serde_json::json!({
            "workflow_id": format!("warmup-{}", i),
            "workflow_type": "bench_echo",
            "input": {"message": "warmup"}
        });
        let _ = client.call(
            ClassicFrameTypes::START_WORKFLOW,
            serde_json::to_vec(&p).unwrap(),
        );
    }

    let mut latencies = Vec::with_capacity(iterations);
    let mut successes = 0;

    for i in 0..iterations {
        let p = serde_json::json!({
            "workflow_id": format!("bench-wf-{}", i),
            "workflow_type": "bench_echo",
            "input": {"message": format!("test {}", i)}
        });
        let payload_bytes = serde_json::to_vec(&p).unwrap();

        let start = Instant::now();
        match client.call(ClassicFrameTypes::START_WORKFLOW, payload_bytes) {
            Ok(_) => {
                successes += 1;
                let elapsed = start.elapsed();
                latencies.push(elapsed.as_micros() as f64 / 1000.0);
            }
            Err(e) => {
                eprintln!("START_WORKFLOW failed: {}", e);
            }
        }
    }

    print_stats("START_WORKFLOW", &latencies, successes, iterations);
}

fn bench_signal_workflow(client: &NmcpShmemClient, iterations: usize) {
    println!("\n--- SIGNAL_WORKFLOW ({} iterations) ---", iterations);

    // First, start a workflow to signal
    let wf_id = "signal-test-wf";
    let start_payload = serde_json::json!({
        "workflow_id": wf_id,
        "workflow_type": "bench_echo",
        "input": {"message": "signal test"}
    });

    match client.call(
        ClassicFrameTypes::START_WORKFLOW,
        serde_json::to_vec(&start_payload).unwrap(),
    ) {
        Ok(_) => println!("Started workflow {} for signal test", wf_id),
        Err(e) => {
            eprintln!("Failed to start workflow for signal test: {}", e);
            return;
        }
    }

    let signal_payload = serde_json::json!({
        "workflow_id": wf_id,
        "signal_name": "test_signal",
        "signal_input": {"data": "signal payload"}
    });
    let payload_bytes = serde_json::to_vec(&signal_payload).unwrap();

    // Warmup
    for _ in 0..10 {
        let _ = client.call(ClassicFrameTypes::SIGNAL_WORKFLOW, payload_bytes.clone());
    }

    let mut latencies = Vec::with_capacity(iterations);
    let mut successes = 0;

    for _ in 0..iterations {
        let start = Instant::now();
        match client.call(ClassicFrameTypes::SIGNAL_WORKFLOW, payload_bytes.clone()) {
            Ok(_) => {
                successes += 1;
                let elapsed = start.elapsed();
                latencies.push(elapsed.as_micros() as f64 / 1000.0);
            }
            Err(e) => {
                eprintln!("SIGNAL_WORKFLOW failed: {}", e);
            }
        }
    }

    print_stats("SIGNAL_WORKFLOW", &latencies, successes, iterations);
}

fn bench_query_workflow(client: &NmcpShmemClient, iterations: usize) {
    println!("\n--- QUERY_WORKFLOW ({} iterations) ---", iterations);

    // First, start a workflow to query
    let wf_id = "query-test-wf";
    let start_payload = serde_json::json!({
        "workflow_id": wf_id,
        "workflow_type": "bench_echo",
        "input": {"message": "query test"}
    });

    match client.call(
        ClassicFrameTypes::START_WORKFLOW,
        serde_json::to_vec(&start_payload).unwrap(),
    ) {
        Ok(_) => println!("Started workflow {} for query test", wf_id),
        Err(e) => {
            eprintln!("Failed to start workflow for query test: {}", e);
            return;
        }
    }

    let query_payload = serde_json::json!({
        "workflow_id": wf_id,
        "query_type": "get_status"
    });
    let payload_bytes = serde_json::to_vec(&query_payload).unwrap();

    // Warmup
    for _ in 0..10 {
        let _ = client.call(ClassicFrameTypes::QUERY_WORKFLOW, payload_bytes.clone());
    }

    let mut latencies = Vec::with_capacity(iterations);
    let mut successes = 0;

    for _ in 0..iterations {
        let start = Instant::now();
        match client.call(ClassicFrameTypes::QUERY_WORKFLOW, payload_bytes.clone()) {
            Ok(_) => {
                successes += 1;
                let elapsed = start.elapsed();
                latencies.push(elapsed.as_micros() as f64 / 1000.0);
            }
            Err(e) => {
                eprintln!("QUERY_WORKFLOW failed: {}", e);
            }
        }
    }

    print_stats("QUERY_WORKFLOW", &latencies, successes, iterations);
}

fn print_stats(operation: &str, latencies: &[f64], successes: usize, total: usize) {
    if latencies.is_empty() {
        println!("  No successful operations");
        return;
    }

    let mut sorted = latencies.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let p50 = sorted[sorted.len() / 2];
    let p99 = sorted[(sorted.len() as f64 * 0.99) as usize];
    let mean = latencies.iter().sum::<f64>() / latencies.len() as f64;
    let ops_per_sec = 1000.0 / mean;

    println!("  {}:", operation);
    println!(
        "    p50: {:.3}ms | p99: {:.3}ms | mean: {:.3}ms",
        p50, p99, mean
    );
    println!("    Throughput: {:.1} ops/s", ops_per_sec);
    println!(
        "    Success: {}/{} ({:.1}%)",
        successes,
        total,
        (successes as f64 / total as f64) * 100.0
    );
}
