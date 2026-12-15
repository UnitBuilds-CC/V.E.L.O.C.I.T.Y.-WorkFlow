//! Two-tier decomposed benchmark suite for the velocity-workflow-engine.
//!
//! **Design principle**: measure each layer independently so we can see exactly
//! what's "engine computation" vs "infrastructure overhead."
//!
//! - **Tier 1** — Pure computation (no persistence). Uses `WorkflowEngine::new()`.
//!   This is the floor — the absolute minimum cost of data structure operations.
//!   Labelled honestly as "in-memory computation baseline."
//!
//! - **Tier 2** — Infrastructure overhead layers (incremental). Uses `with_wal()`.
//!   Each sub-tier adds one cost: WAL append, strict fsync, batched fsync,
//!   full lifecycle, signal persistence, WAL recovery.
//!
//! The delta between Tier 1 and Tier 2 for the same operation IS the infrastructure
//! overhead — the cost of durability guarantees.
//!
//! Run with: `cargo bench --bench engine_benchmarks`

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use velocity_workflow_engine::engine::{DurabilityConfig, WorkflowEngine};
use velocity_workflow_engine::namespace::NamespaceConfig;
use velocity_workflow_engine::namespace::NamespaceRegistry;
use velocity_workflow_engine::payload_codec::{CodecChain, XorCodec};
use velocity_workflow_engine::query_handler::QueryRegistry;
use velocity_workflow_engine::search_index::SearchAttributeIndex;
use velocity_workflow_engine::task_queue::{TaskItem, TaskKind, TaskQueue};
use velocity_workflow_engine::timer_engine::TimerEngine;
use velocity_workflow_engine::visibility::SearchAttributeValue;
use velocity_workflow_engine::wal::{read_wal_records, WalEventType, WalRecord, WalWriter};

use velocity_workflow_core::Bitmask256;
use velocity_workflow_core::SlabHeader;

// ─── Benchmark Harness ────────────────────────────────────────────────────────

/// Result of a single benchmark run.
struct BenchResult {
    name: String,
    iterations: usize,
    total_time: Duration,
    ops_per_sec: f64,
    p50_latency: Duration,
    p99_latency: Duration,
}

impl BenchResult {
    fn print_row(&self) {
        println!(
            "  {:<52} | {:>10} | {:>12.0} | {:>10.1?} | {:>10.1?} | {:>10.1?}",
            self.name,
            self.iterations,
            self.ops_per_sec,
            self.p50_latency,
            self.p99_latency,
            self.total_time,
        );
    }
}

/// Run a benchmark: executes `f` for at least `min_duration` or `min_iterations`,
/// collecting per-iteration latencies for percentile calculation.
fn bench(
    name: &str,
    min_iterations: usize,
    min_duration: Duration,
    mut f: impl FnMut(),
) -> BenchResult {
    // Warm-up
    for _ in 0..min_iterations.min(100) {
        f();
        black_box(());
    }

    let mut latencies = Vec::with_capacity(min_iterations.max(10_000));
    let start = Instant::now();

    for _ in 0..min_iterations {
        let iter_start = Instant::now();
        f();
        black_box(());
        latencies.push(iter_start.elapsed());
    }

    // Continue until min_duration is reached
    while start.elapsed() < min_duration {
        let iter_start = Instant::now();
        f();
        black_box(());
        latencies.push(iter_start.elapsed());
    }

    let total_time = start.elapsed();
    let iterations = latencies.len();

    latencies.sort();

    let p50_idx = (iterations as f64 * 0.50) as usize;
    let p99_idx = (iterations as f64 * 0.99) as usize;

    let ops_per_sec = iterations as f64 / total_time.as_secs_f64();

    BenchResult {
        name: name.to_string(),
        iterations,
        total_time,
        ops_per_sec,
        p50_latency: latencies[p50_idx.min(iterations - 1)],
        p99_latency: latencies[p99_idx.min(iterations - 1)],
    }
}

/// Run a benchmark that takes an iteration index (for varying inputs).
fn bench_indexed(
    name: &str,
    min_iterations: usize,
    min_duration: Duration,
    mut f: impl FnMut(usize),
) -> BenchResult {
    // Warm-up
    for i in 0..min_iterations.min(100) {
        f(i);
        black_box(());
    }

    let mut latencies = Vec::with_capacity(min_iterations.max(10_000));
    let start = Instant::now();

    for i in 0..min_iterations {
        let iter_start = Instant::now();
        f(i);
        black_box(());
        latencies.push(iter_start.elapsed());
    }

    while start.elapsed() < min_duration {
        let i = latencies.len();
        let iter_start = Instant::now();
        f(i);
        black_box(());
        latencies.push(iter_start.elapsed());
    }

    let total_time = start.elapsed();
    let iterations = latencies.len();
    latencies.sort();

    let p50_idx = (iterations as f64 * 0.50) as usize;
    let p99_idx = (iterations as f64 * 0.99) as usize;
    let ops_per_sec = iterations as f64 / total_time.as_secs_f64();

    BenchResult {
        name: name.to_string(),
        iterations,
        total_time,
        ops_per_sec,
        p50_latency: latencies[p50_idx.min(iterations - 1)],
        p99_latency: latencies[p99_idx.min(iterations - 1)],
    }
}

/// Helper: create a temp WAL path for benchmarks.
fn bench_wal_path(suffix: &str) -> String {
    let dir = std::env::temp_dir().join(format!("vel_bench_{}_{}", suffix, std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    dir.join(format!("bench_{}.wal", suffix))
        .to_string_lossy()
        .to_string()
}

/// Helper: clean up WAL files.
fn cleanup_wal(path: &str) {
    let _ = std::fs::remove_file(path);
    // Also try to remove the parent dir
    if let Some(parent) = std::path::Path::new(path).parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// TIER 1 — PURE COMPUTATION (no persistence, no network, no serialization)
//
// Uses WorkflowEngine::new() — wal: None, db_adapter: None.
// These measure the IN-MEMORY COMPUTATION FLOOR.
// Labelled as "T1" to make it clear these are NOT engine performance numbers.
// ═══════════════════════════════════════════════════════════════════════════════

fn t1_workflow_creation() -> BenchResult {
    let engine = WorkflowEngine::new();
    let mut counter = 0u64;
    bench(
        "T1 workflow_creation (in-mem, no WAL)",
        5_000,
        Duration::from_millis(200),
        || {
            counter += 1;
            engine.start_workflow(counter, 1, 0, 100, 10, None);
        },
    )
}

fn t1_step_completion() -> BenchResult {
    let engine = WorkflowEngine::new();
    let key = engine.start_workflow(1, 1, 0, 100, 200, None);
    let mut step = 0u32;
    bench(
        "T1 step_completion (in-mem, no WAL)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 200;
            engine.complete_step(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    )
}

fn t1_signal_delivery() -> BenchResult {
    let engine = WorkflowEngine::new();
    let key = engine.start_workflow(1, 1, 0, 100, 10, None);
    let mut sig = 0u64;
    bench(
        "T1 signal_delivery (in-mem, no WAL)",
        10_000,
        Duration::from_millis(200),
        || {
            let _ = engine.signal_workflow(black_box(key), sig % 100, vec![0u8; 1024]);
            sig += 1;
        },
    )
}

fn t1_full_workflow_lifecycle() -> BenchResult {
    let engine = WorkflowEngine::new();
    let mut counter = 0u64;
    bench(
        "T1 full_lifecycle (start+10steps+complete, in-mem)",
        2_000,
        Duration::from_millis(200),
        || {
            counter += 1;
            let key = engine.start_workflow(counter, 1, 0, 100, 10, None);
            for step in 0..10u32 {
                engine.complete_step(key, step, vec![0u8; 1024]);
            }
            let _ = engine.complete_workflow(key, Some(b"done".to_vec()));
        },
    )
}

fn t1_task_queue_enqueue() -> BenchResult {
    let tq = TaskQueue::new();
    let mut counter = 0u64;
    bench(
        "T1 task_queue_enqueue",
        10_000,
        Duration::from_millis(200),
        || {
            let task = TaskItem {
                task_id: 0,
                kind: TaskKind::WorkflowTask,
                workflow_key: counter,
                task_queue_hash: 42,
                step_index: 0,
                activity_name_id: 0,
                attempt: 1,
                priority: 0,
                deadline_ms: 0,
            };
            tq.enqueue(black_box(42), task);
            counter += 1;
        },
    )
}

fn t1_task_queue_poll() -> BenchResult {
    let tq = TaskQueue::new();
    for i in 0..10_000u64 {
        tq.enqueue(
            42,
            TaskItem {
                task_id: 0,
                kind: TaskKind::WorkflowTask,
                workflow_key: i,
                task_queue_hash: 42,
                step_index: 0,
                activity_name_id: 0,
                attempt: 1,
                priority: 0,
                deadline_ms: 0,
            },
        );
    }
    bench(
        "T1 task_queue_poll",
        10_000,
        Duration::from_millis(200),
        || {
            let _ = black_box(tq.try_poll(42));
        },
    )
}

fn t1_timer_schedule() -> BenchResult {
    let te = TimerEngine::new();
    let mut wk = 0u64;
    bench(
        "T1 timer_schedule",
        10_000,
        Duration::from_millis(200),
        || {
            let _ = te.schedule(black_box(wk), Duration::from_secs(60));
            wk += 1;
        },
    )
}

fn t1_query_execution() -> BenchResult {
    let registry = QueryRegistry::new();
    for wk in 1..=100u64 {
        registry.register_handler(
            wk,
            1,
            Box::new(|input| {
                let mut out = input.to_vec();
                out.push(0xFF);
                out
            }),
        );
    }
    let mut wk = 1u64;
    bench(
        "T1 query_execution",
        10_000,
        Duration::from_millis(200),
        || {
            let _ = registry.execute_query(black_box(wk), 1, black_box(&[1, 2, 3, 4]));
            wk = (wk % 100) + 1;
        },
    )
}

fn t1_search_index_write() -> BenchResult {
    let index = SearchAttributeIndex::new();
    let mut wk = 0u64;
    let val = SearchAttributeValue::Keyword("benchmark".to_string());
    bench(
        "T1 search_index_write",
        10_000,
        Duration::from_millis(200),
        || {
            index.index_attribute(black_box(wk), "bench_attr", &val);
            wk += 1;
        },
    )
}

fn t1_search_index_query() -> BenchResult {
    let index = SearchAttributeIndex::new();
    for i in 0..5_000u64 {
        let val = SearchAttributeValue::Integer((i % 100) as i64);
        index.index_attribute(i, "query_attr", &val);
    }
    let query_val = SearchAttributeValue::Integer(42);
    bench(
        "T1 search_index_query",
        5_000,
        Duration::from_millis(200),
        || {
            let _ = index.exact_match("query_attr", &query_val);
        },
    )
}

fn t1_namespace_register() -> BenchResult {
    let registry = NamespaceRegistry::new();
    let mut id = 1000u64;
    bench(
        "T1 namespace_register",
        5_000,
        Duration::from_millis(200),
        || {
            id += 1;
            let config = NamespaceConfig::new(id, format!("bench-ns-{}", id));
            let _ = registry.register(config);
        },
    )
}

fn t1_merkle_compute() -> BenchResult {
    bench_indexed(
        "T1 merkle_compute",
        5_000,
        Duration::from_millis(200),
        |i| {
            let mut slab = SlabHeader::new(1, 1, 256);
            for step in 0..(i % 64) {
                slab.mark_step_completed(step);
            }
            black_box(slab.merkle_root);
        },
    )
}

fn t1_bitmask_operations() -> BenchResult {
    bench_indexed(
        "T1 bitmask_operations",
        10_000,
        Duration::from_millis(200),
        |i| {
            let mut mask = Bitmask256::new();
            for b in 0..32 {
                mask.set_step((i.wrapping_add(b)) % 256);
            }
            black_box(mask.count_completed());
            for b in 0..16 {
                mask.clear_step((i.wrapping_add(b)) % 256);
            }
            black_box(mask.count_completed());
            for b in 0..32 {
                black_box(mask.is_step_set((i.wrapping_add(b)) % 256));
            }
        },
    )
}

fn t1_payload_encode_decode() -> BenchResult {
    let mut chain = CodecChain::new();
    chain.add(Arc::new(XorCodec { key: 0xAB }));
    chain.add(Arc::new(XorCodec { key: 0xCD }));
    let payload = vec![0x42u8; 1024]; // 1 KB payload
    bench(
        "T1 payload_encode_decode (XOR, 1KB)",
        5_000,
        Duration::from_millis(200),
        || {
            let encoded = chain.encode(black_box(&payload)).unwrap();
            let decoded = chain.decode(black_box(&encoded)).unwrap();
            black_box(decoded);
        },
    )
}

// ═══════════════════════════════════════════════════════════════════════════════
// TIER 2 — INFRASTRUCTURE OVERHEAD (persistence layers added incrementally)
//
// Uses WorkflowEngine::with_wal() — WAL persistence enabled.
// Each sub-tier measures the COST OF DURABILITY.
// ═══════════════════════════════════════════════════════════════════════════════

// ─── 2A: WAL Append (background fsync — group commit) ─────────────────────────

fn t2a_workflow_creation_wal() -> BenchResult {
    let wal_path = bench_wal_path("t2a_wf_create");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let mut counter = 0u64;
    let result = bench(
        "T2A workflow_creation (WAL append, no fsync)",
        5_000,
        Duration::from_millis(200),
        || {
            counter += 1;
            engine.start_workflow(counter, 1, 0, 100, 10, None);
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2a_step_completion_wal() -> BenchResult {
    let wal_path = bench_wal_path("t2a_step");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let key = engine.start_workflow(1, 1, 0, 100, 10_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2A step_completion (WAL append, no fsync)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 10_000;
            engine.complete_step(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2a_signal_delivery_wal() -> BenchResult {
    let wal_path = bench_wal_path("t2a_signal");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let key = engine.start_workflow(1, 1, 0, 100, 100_000, None);
    let mut sig = 0u64;
    let result = bench(
        "T2A signal_delivery (WAL append, no fsync)",
        10_000,
        Duration::from_millis(200),
        || {
            let _ = engine.signal_workflow(black_box(key), sig % 100, vec![0u8; 1024]);
            sig += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2a_full_lifecycle_wal() -> BenchResult {
    let wal_path = bench_wal_path("t2a_lifecycle");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let mut counter = 0u64;
    let result = bench(
        "T2A full_lifecycle (start+10steps+complete, WAL)",
        2_000,
        Duration::from_millis(200),
        || {
            counter += 1;
            let key = engine.start_workflow(counter, 1, 0, 100, 10, None);
            for step in 0..10u32 {
                engine.complete_step(key, step, vec![0u8; 1024]);
            }
            let _ = engine.complete_workflow(key, Some(b"done".to_vec()));
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

// ─── 2B: WAL Strict fsync (fsync per operation — matches competitor durability) ─

fn t2b_step_completion_strict_fsync() -> BenchResult {
    let wal_path = bench_wal_path("t2b_step_strict");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let key = engine.start_workflow(1, 1, 0, 100, 5_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2B step_completion (strict fsync per step)",
        2_000,
        Duration::from_millis(500),
        || {
            let s = step % 5_000;
            engine.complete_step_sync(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2b_workflow_creation_strict_fsync() -> BenchResult {
    let wal_path = bench_wal_path("t2b_wf_strict");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
    let mut counter = 0u64;
    let result = bench(
        "T2B workflow_creation (strict fsync per start)",
        1_000,
        Duration::from_millis(500),
        || {
            counter += 1;
            engine.start_workflow(counter, 1, 0, 100, 10, None);
            let _ = engine.sync_wal(); // Force fsync — strict durability
        },
    );
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

// ─── 2C: WAL Batched fsync (DurabilityConfig — amortized fsync) ──────────────

fn t2c_step_completion_batched_100() -> BenchResult {
    let wal_path = bench_wal_path("t2c_step_batch100");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024)
        .expect("WAL open")
        .with_durability_config(DurabilityConfig::batched(100, 10));
    let key = engine.start_workflow(1, 1, 0, 100, 10_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2C step_completion (batched fsync every 100 steps)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 10_000;
            let _ = engine.complete_step_durable(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2c_step_completion_batched_1000() -> BenchResult {
    let wal_path = bench_wal_path("t2c_step_batch1000");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024)
        .expect("WAL open")
        .with_durability_config(DurabilityConfig::batched(1000, 50));
    let key = engine.start_workflow(1, 1, 0, 100, 10_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2C step_completion (batched fsync every 1000 steps)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 10_000;
            let _ = engine.complete_step_durable(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

fn t2c_step_completion_async_only() -> BenchResult {
    let wal_path = bench_wal_path("t2c_step_async");
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024)
        .expect("WAL open")
        .with_durability_config(DurabilityConfig::async_only(100));
    let key = engine.start_workflow(1, 1, 0, 100, 10_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2C step_completion (async_only, bg fsync 100ms)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 10_000;
            let _ = engine.complete_step_durable(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

// ─── 2D: WAL Direct Execution (skip task queue — embedded mode) ───────────────

fn t2d_step_completion_direct_batched() -> BenchResult {
    let wal_path = bench_wal_path("t2d_step_direct");
    let config = DurabilityConfig::batched(100, 10).with_direct_execution();
    let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024)
        .expect("WAL open")
        .with_durability_config(config);
    let key = engine.start_workflow(1, 1, 0, 100, 10_000, None);
    let mut step = 0u32;
    let result = bench(
        "T2D step_completion (direct exec + batched 100)",
        10_000,
        Duration::from_millis(200),
        || {
            let s = step % 10_000;
            let _ = engine.complete_step_durable(black_box(key), black_box(s), vec![0u8; 1024]);
            step += 1;
        },
    );
    let _ = engine.sync_wal();
    engine.shutdown();
    cleanup_wal(&wal_path);
    result
}

// ─── 2E: WAL Raw Append/Read (isolated I/O cost) ─────────────────────────────

fn t2e_wal_raw_append() -> BenchResult {
    let wal_path = bench_wal_path("t2e_raw_append");
    let mut writer = WalWriter::open(std::path::Path::new(&wal_path)).expect("WAL open");
    let record = WalRecord::new(WalEventType::StepCompleted, 1, vec![0u8; 1024]);
    let result = bench(
        "T2E WAL raw append (1KB record, no fsync)",
        10_000,
        Duration::from_millis(200),
        || {
            writer.append(black_box(&record)).unwrap();
        },
    );
    drop(writer);
    cleanup_wal(&wal_path);
    result
}

fn t2e_wal_raw_append_and_fsync() -> BenchResult {
    let wal_path = bench_wal_path("t2e_raw_fsync");
    let mut writer = WalWriter::open(std::path::Path::new(&wal_path)).expect("WAL open");
    let record = WalRecord::new(WalEventType::StepCompleted, 1, vec![0u8; 1024]);
    let result = bench(
        "T2E WAL raw append+fsync (1KB record, per-op fsync)",
        2_000,
        Duration::from_millis(500),
        || {
            writer.append(black_box(&record)).unwrap();
            writer.sync().unwrap();
        },
    );
    drop(writer);
    cleanup_wal(&wal_path);
    result
}

fn t2e_wal_raw_read() -> BenchResult {
    let wal_path = bench_wal_path("t2e_raw_read");
    // Pre-populate WAL with records
    {
        let mut writer = WalWriter::open(std::path::Path::new(&wal_path)).expect("WAL open");
        for i in 0..1000u64 {
            let record = WalRecord::new(WalEventType::StepCompleted, i, vec![0u8; 1024]);
            writer.append(&record).unwrap();
        }
        writer.sync().unwrap();
    }
    let result = bench(
        "T2E WAL raw read (1000 records, 1KB each)",
        1_000,
        Duration::from_millis(200),
        || {
            let records = read_wal_records(black_box(std::path::Path::new(&wal_path))).unwrap();
            black_box(records.len());
        },
    );
    cleanup_wal(&wal_path);
    result
}

// ─── 2F: WAL Recovery (crash → replay) ───────────────────────────────────────

fn t2f_wal_recovery() -> BenchResult {
    let wal_path = bench_wal_path("t2f_recovery");
    // Phase 1: Write workflows + steps to WAL
    let num_workflows = 500u64;
    let steps_per_workflow = 10u32;
    {
        let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
        for i in 0..num_workflows {
            let key = engine.start_workflow(i, 100, 0, 42, steps_per_workflow, None);
            for step in 0..steps_per_workflow {
                engine.complete_step(key, step, vec![0u8; 1024]);
            }
        }
        let _ = engine.sync_wal();
        engine.shutdown();
    }
    // Phase 2: Measure recovery (simulate crash → restart → replay)
    let result = bench(
        "T2F WAL recovery (500 workflows × 10 steps)",
        100,
        Duration::from_millis(200),
        || {
            let engine = WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open");
            let (records, workflows) = engine.recover_from_wal().expect("WAL replay");
            black_box(records);
            black_box(workflows);
            engine.shutdown();
        },
    );
    cleanup_wal(&wal_path);
    result
}

// ─── 2G: Concurrent Workflow Creation with WAL ───────────────────────────────

fn t2g_concurrent_workflow_wal() -> BenchResult {
    let wal_path = bench_wal_path("t2g_concurrent");
    let engine = Arc::new(WorkflowEngine::with_wal(&wal_path, 64 * 1024 * 1024).expect("WAL open"));
    let num_threads = 4;
    let iters_per_thread = 1_000;

    let start = Instant::now();
    let mut handles = Vec::new();

    for t in 0..num_threads {
        let eng = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            for i in 0..iters_per_thread {
                let wf_id = (t * iters_per_thread + i) as u64 + 1;
                eng.start_workflow(wf_id, 1, 0, 100, 10, None);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    let _ = engine.sync_wal();

    let total_time = start.elapsed();
    let total_iters = num_threads * iters_per_thread;
    let ops_per_sec = total_iters as f64 / total_time.as_secs_f64();

    engine.shutdown();
    cleanup_wal(&wal_path);

    BenchResult {
        name: "T2G concurrent_workflow (4 threads, WAL)".to_string(),
        iterations: total_iters,
        total_time,
        ops_per_sec,
        p50_latency: total_time / total_iters as u32,
        p99_latency: total_time / total_iters as u32,
    }
}

// ─── Main ─────────────────────────────────────────────────────────────────────

fn main() {
    println!();
    println!("╔══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╗");
    println!("║                            Velocity Workflow Engine — Two-Tier Decomposed Benchmark Suite                                                   ║");
    println!("╠══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╣");
    println!(
        "║ {:<52} │ {:>10} │ {:>12} │ {:>10} │ {:>10} │ {:>10} ║",
        "Benchmark", "Iterations", "Ops/sec", "p50", "p99", "Total"
    );
    println!("╠══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╣");

    // ── Tier 1: Pure Computation ──────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 1 — PURE COMPUTATION (in-memory, no persistence) — THE FLOOR                                                                            ║");
    println!("║                                                                                                                                                ║");

    let t1_results: Vec<BenchResult> = vec![
        t1_workflow_creation(),
        t1_step_completion(),
        t1_signal_delivery(),
        t1_full_workflow_lifecycle(),
        t1_task_queue_enqueue(),
        t1_task_queue_poll(),
        t1_timer_schedule(),
        t1_query_execution(),
        t1_search_index_write(),
        t1_search_index_query(),
        t1_namespace_register(),
        t1_merkle_compute(),
        t1_bitmask_operations(),
        t1_payload_encode_decode(),
    ];

    for r in &t1_results {
        r.print_row();
    }

    // ── Tier 2A: WAL Append (background fsync) ────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2A — WAL APPEND (group commit, background fsync) — COST OF PERSISTENCE                                                                  ║");
    println!("║                                                                                                                                                ║");

    let t2a_results: Vec<BenchResult> = vec![
        t2a_workflow_creation_wal(),
        t2a_step_completion_wal(),
        t2a_signal_delivery_wal(),
        t2a_full_lifecycle_wal(),
    ];

    for r in &t2a_results {
        r.print_row();
    }

    // ── Tier 2B: WAL Strict fsync ─────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2B — WAL STRICT FSYNC (per-operation fsync) — MATCHES COMPETITOR DURABILITY                                                             ║");
    println!("║                                                                                                                                                ║");

    let t2b_results: Vec<BenchResult> = vec![
        t2b_step_completion_strict_fsync(),
        t2b_workflow_creation_strict_fsync(),
    ];

    for r in &t2b_results {
        r.print_row();
    }

    // ── Tier 2C: WAL Batched fsync ────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2C — WAL BATCHED FSYNC (DurabilityConfig) — AMORTIZED DURABILITY                                                                         ║");
    println!("║                                                                                                                                                ║");

    let t2c_results: Vec<BenchResult> = vec![
        t2c_step_completion_batched_100(),
        t2c_step_completion_batched_1000(),
        t2c_step_completion_async_only(),
    ];

    for r in &t2c_results {
        r.print_row();
    }

    // ── Tier 2D: Direct Execution ─────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2D — DIRECT EXECUTION (skip task queue) — EMBEDDED MODE                                                                                  ║");
    println!("║                                                                                                                                                ║");

    let t2d_results: Vec<BenchResult> = vec![t2d_step_completion_direct_batched()];

    for r in &t2d_results {
        r.print_row();
    }

    // ── Tier 2E: Raw WAL I/O ──────────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2E — RAW WAL I/O (isolated persistence cost)                                                                                            ║");
    println!("║                                                                                                                                                ║");

    let t2e_results: Vec<BenchResult> = vec![
        t2e_wal_raw_append(),
        t2e_wal_raw_append_and_fsync(),
        t2e_wal_raw_read(),
    ];

    for r in &t2e_results {
        r.print_row();
    }

    // ── Tier 2F: WAL Recovery ─────────────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2F — WAL RECOVERY (crash → replay)                                                                                                       ║");
    println!("║                                                                                                                                                ║");

    let t2f_results: Vec<BenchResult> = vec![t2f_wal_recovery()];

    for r in &t2f_results {
        r.print_row();
    }

    // ── Tier 2G: Concurrent with WAL ──────────────────────────────────────────
    println!("║                                                                                                                                                ║");
    println!("║  TIER 2G — CONCURRENT WITH WAL                                                                                                                 ║");
    println!("║                                                                                                                                                ║");

    let t2g_results: Vec<BenchResult> = vec![t2g_concurrent_workflow_wal()];

    for r in &t2g_results {
        r.print_row();
    }

    // ── Summary ───────────────────────────────────────────────────────────────
    let total_benchmarks = t1_results.len()
        + t2a_results.len()
        + t2b_results.len()
        + t2c_results.len()
        + t2d_results.len()
        + t2e_results.len()
        + t2f_results.len()
        + t2g_results.len();

    println!("╚══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!(
        "All benchmarks completed. {} benchmarks executed across 2 tiers ({} computation + {} persistence).",
        total_benchmarks,
        t1_results.len(),
        total_benchmarks - t1_results.len()
    );
    println!();
    println!("DECOMPOSITION GUIDE:");
    println!("  Compare T1 vs T2A for same operation to see cost of WAL append (no fsync).");
    println!("  Compare T2A vs T2B for same operation to see cost of synchronous fsync.");
    println!("  Compare T2B vs T2C for same operation to see savings from batched fsync.");
    println!("  Compare T2C vs T2D for same operation to see savings from direct execution.");
    println!("  T2E isolates raw WAL I/O without any engine overhead.");
    println!("  T2F measures crash recovery speed.");
    println!();
}
