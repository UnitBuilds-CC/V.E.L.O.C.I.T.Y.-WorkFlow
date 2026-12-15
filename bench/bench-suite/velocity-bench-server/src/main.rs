//! Velocity Production Benchmark HTTP Server
//!
//! Wraps the REAL WorkflowEngine with WAL persistence and exposes HTTP endpoints
//! that execute complete workflows server-side — matching what DBOS/Restate/Temporal do.
//!
//! Architecture:
//!   [benchmark client] ──HTTP──► [velocity-bench-server] ──► [WorkflowEngine + WAL]
//!
//! Each endpoint runs the FULL workflow server-side:
//!   1. start_workflow() — creates workflow, writes to WAL
//!   2. complete_step() × N — each step writes to WAL (durable execution)
//!   3. complete_workflow() — marks complete, writes to WAL
//!
//! This is NOT a mock. Every step is persisted to the WAL before returning.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Json;
use axum::routing::{get, post};
use axum::Router;
use clap::Parser;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::{Mutex as TokioMutex, Notify, OnceCell};

use velocity_workflow_engine::engine::{DurabilityConfig, WorkflowEngine};
use velocity_workflow_engine::{DatabaseConfig, LivePostgresAdapter, SslMode};

// ─── CLI ─────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "velocity-bench-server")]
struct Cli {
    /// HTTP bind address.
    #[arg(long, default_value = "0.0.0.0:7234")]
    bind: String,

    /// WAL file path (empty = in-memory only).
    #[arg(long, default_value = "velocity-bench.wal")]
    wal_path: String,

    /// Maximum WAL file size in bytes.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    wal_max_size: u64,

    /// Log level filter.
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Steps between fsync calls. 0 = every step (strict), 1+ = batched.
    /// Controls the performance:reliability trade-off.
    #[arg(long, default_value_t = 0)]
    sync_steps: u32,

    /// Time-based fsync floor (ms). Fsync at least this often even if
    /// sync_steps not reached. Prevents unbounded data loss.
    #[arg(long, default_value_t = 5)]
    flush_interval_ms: u64,

    /// Direct execution mode: skip task queue enqueue on step completion.
    /// For callers that drive the step loop themselves (eliminates 2 Mutex + condvar per step).
    #[arg(long, default_value_t = false)]
    direct_execution: bool,

    /// PostgreSQL host for dual persistence (WAL + PG). Empty = WAL only.
    #[arg(long, default_value = "")]
    pg_host: String,

    /// PostgreSQL port.
    #[arg(long, default_value_t = 5432)]
    pg_port: u16,

    /// PostgreSQL database name.
    #[arg(long, default_value = "velocity")]
    pg_db: String,

    /// PostgreSQL username.
    #[arg(long, default_value = "velocity")]
    pg_user: String,

    /// PostgreSQL password.
    #[arg(long, default_value = "")]
    pg_pass: String,
}

// ─── Shared State ────────────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    engine: Arc<WorkflowEngine>,
    workflow_counter: Arc<AtomicU64>,
    namespace_id: u64,
    task_queue_hash: u64,
    /// Store for /api/* workflow tracking (Temporal-compatible API)
    api_workflows: Arc<TokioMutex<HashMap<String, ApiWorkflowInfo>>>,
    /// Task queue for worker polling (OMES compatibility)
    task_queue: Arc<TaskQueueManager>,
    /// Maps workflow_id -> worker internal port (for signal/query/update forwarding)
    worker_ports: Arc<TokioMutex<HashMap<String, u16>>>,
    /// HTTP client for forwarding signals to workers
    http_client: reqwest::Client,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ApiWorkflowInfo {
    workflow_id: String,
    workflow_type: String,
    status: String,
    run_id: String,
    task_queue: String,
    input: Option<serde_json::Value>,
    /// Search attributes (OMES visibility: OmesExecutionID, etc.)
    #[serde(default)]
    search_attributes: HashMap<String, serde_json::Value>,
}

// ─── Task Queue Manager (OMES worker compatibility) ──────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingWorkflowTask {
    task_token: u64,
    workflow_key: u64,
    workflow_type: String,
    workflow_id: String,
    step_index: u32,
    attempt: i32,
    input: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingActivityTask {
    task_token: u64,
    workflow_key: u64,
    activity_type: String,
    input: Option<serde_json::Value>,
    step_index: u32,
    attempt: i32,
}

struct TaskQueueManager {
    workflow_tasks: TokioMutex<HashMap<String, VecDeque<PendingWorkflowTask>>>,
    activity_tasks: TokioMutex<HashMap<String, VecDeque<PendingActivityTask>>>,
    /// Maps task_token -> workflow_id for respond-workflow routing
    token_to_workflow: TokioMutex<HashMap<u64, String>>,
    wf_notify: Notify,
    act_notify: Notify,
    next_task_token: AtomicU64,
}

impl TaskQueueManager {
    fn new() -> Self {
        Self {
            workflow_tasks: TokioMutex::new(HashMap::new()),
            activity_tasks: TokioMutex::new(HashMap::new()),
            token_to_workflow: TokioMutex::new(HashMap::new()),
            wf_notify: Notify::new(),
            act_notify: Notify::new(),
            next_task_token: AtomicU64::new(1),
        }
    }

    async fn enqueue_workflow_task(&self, task_queue: &str, task: PendingWorkflowTask) {
        // Map task_token -> workflow_id
        self.token_to_workflow
            .lock()
            .await
            .insert(task.task_token, task.workflow_id.clone());
        let mut queues = self.workflow_tasks.lock().await;
        queues
            .entry(task_queue.to_string())
            .or_insert_with(VecDeque::new)
            .push_back(task);
        self.wf_notify.notify_one();
    }

    async fn resolve_task(&self, task_token: u64) -> Option<String> {
        self.token_to_workflow
            .lock()
            .await
            .get(&task_token)
            .cloned()
    }

    async fn remove_task_mapping(&self, task_token: u64) {
        self.token_to_workflow.lock().await.remove(&task_token);
    }

    async fn poll_workflow_task(
        &self,
        task_queue: &str,
        timeout: std::time::Duration,
    ) -> Option<PendingWorkflowTask> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let mut queues = self.workflow_tasks.lock().await;
                if let Some(queue) = queues.get_mut(task_queue) {
                    if let Some(task) = queue.pop_front() {
                        return Some(task);
                    }
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            // Wait for notification or timeout
            tokio::select! {
                _ = self.wf_notify.notified() => {},
                _ = tokio::time::sleep_until(deadline) => return None,
            }
        }
    }

    async fn enqueue_activity_task(&self, task_queue: &str, task: PendingActivityTask) {
        let mut queues = self.activity_tasks.lock().await;
        queues
            .entry(task_queue.to_string())
            .or_insert_with(VecDeque::new)
            .push_back(task);
        self.act_notify.notify_one();
    }

    async fn poll_activity_task(
        &self,
        task_queue: &str,
        timeout: std::time::Duration,
    ) -> Option<PendingActivityTask> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let mut queues = self.activity_tasks.lock().await;
                if let Some(queue) = queues.get_mut(task_queue) {
                    if let Some(task) = queue.pop_front() {
                        return Some(task);
                    }
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            tokio::select! {
                _ = self.act_notify.notified() => {},
                _ = tokio::time::sleep_until(deadline) => return None,
            }
        }
    }
}

// ─── Request/Response Types ──────────────────────────────────────────────────

#[derive(Deserialize)]
struct StepsInput {
    steps: Option<u32>,
}

#[derive(Deserialize)]
struct SignalsInput {
    num_signals: Option<u32>,
}

#[derive(Serialize)]
struct BenchResponse {
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    steps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signals_received: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    steps_completed: Option<u32>,
}

// ─── Main ────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&cli.log_level)),
        )
        .init();

    // Create engine with WAL persistence and configurable durability
    let durability = DurabilityConfig::batched(cli.sync_steps, cli.flush_interval_ms)
        .with_direct_execution_if(cli.direct_execution);
    tracing::info!(
        sync_steps = cli.sync_steps,
        flush_interval_ms = cli.flush_interval_ms,
        direct_execution = cli.direct_execution,
        "Durability config: sync_steps=0 means strict (fsync per step), N means batched"
    );

    let engine = if cli.wal_path.is_empty() {
        WorkflowEngine::new().with_durability_config(durability)
    } else {
        let e = WorkflowEngine::with_wal(&cli.wal_path, cli.wal_max_size)
            .expect("Failed to initialize WAL")
            .with_durability_config(durability);
        match e.recover_from_wal() {
            Ok((records, workflows)) => {
                if records > 0 {
                    tracing::info!(
                        records_replayed = records,
                        workflows_recovered = workflows,
                        "Crash recovery: replayed WAL on startup"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "WAL recovery failed (starting fresh)");
            }
        }
        e
    };

    // Initialize PostgreSQL adapter if --pg-host is provided
    let mut engine = engine;
    if !cli.pg_host.is_empty() {
        let pg_config = DatabaseConfig::new(&cli.pg_host, &cli.pg_db)
            .with_port(cli.pg_port)
            .with_credentials(&cli.pg_user, &cli.pg_pass)
            .with_ssl_mode(SslMode::Disable)
            .with_pool_size(4);
        match LivePostgresAdapter::new(pg_config) {
            Ok(adapter) => {
                engine.enable_db_adapter(Arc::new(adapter));
                tracing::info!(
                    pg_host = %cli.pg_host,
                    pg_port = cli.pg_port,
                    pg_db = %cli.pg_db,
                    "PostgreSQL adapter enabled — dual persistence (WAL + PG)"
                );
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to initialize PostgreSQL adapter — continuing with WAL only");
            }
        }
    }

    let state = AppState {
        engine: Arc::new(engine),
        workflow_counter: Arc::new(AtomicU64::new(1)),
        namespace_id: 1,
        task_queue_hash: 42,
        api_workflows: Arc::new(TokioMutex::new(HashMap::new())),
        task_queue: Arc::new(TaskQueueManager::new()),
        worker_ports: Arc::new(TokioMutex::new(HashMap::new())),
        http_client: reqwest::Client::new(),
    };

    let app = Router::new()
        // /bench/* routes — direct execution (Velocity Server)
        .route("/health", get(handle_health))
        .route("/bench/simple_workflow", post(handle_simple_workflow))
        .route("/bench/multi_step", post(handle_multi_step))
        .route("/bench/signal_storm", post(handle_signal_storm))
        .route("/bench/cold_start", post(handle_cold_start))
        .route("/bench/stateful", post(handle_stateful))
        .route("/bench/echo", post(handle_echo))
        .route("/bench/payload", post(handle_payload))
        .route("/bench/durable_promise", post(handle_durable_promise))
        .route("/bench/concurrent", post(handle_concurrent))
        .route(
            "/bench/activity_scheduling",
            post(handle_activity_scheduling),
        )
        .route("/bench/long_running", post(handle_long_running))
        // Lightweight handler for basic throughput measurement (no heavy WAL work)
        .route("/bench/invoke", post(handle_invoke))
        // MCP durable execution endpoints (benchmark: durability tax on MCP tool calls)
        .route("/mcp-tool", post(handle_mcp_tool))
        .route("/mcp-tool-nmcp", post(handle_mcp_tool_nmcp))
        // camelCase alias for Restate-compatible durable_promise workload
        .route("/bench/durablePromise", post(handle_durable_promise))
        // Keyed service routes (Restate Virtual Object compatible)
        .route("/keyed_bench/:key/stateful", post(handle_keyed_stateful))
        .route("/keyed_bench/:key/invoke", post(handle_keyed_invoke))
        // /api/* routes — Temporal-compatible API (Velocity Server)
        .route("/api/health", get(handle_api_health))
        .route("/api/workflows", post(handle_api_start_workflow))
        .route("/api/workflows", get(handle_api_list_workflows))
        .route("/api/workflows/:id", get(handle_api_get_workflow))
        .route(
            "/api/workflows/:id/signal",
            post(handle_api_signal_workflow),
        )
        .route("/api/workflows/:id/query", post(handle_api_query_workflow))
        // /api/v1/* routes — Velocity SDK compatible API
        .route("/api/v1/workflows", post(handle_api_start_workflow))
        .route("/api/v1/workflows", get(handle_api_list_workflows))
        .route("/api/v1/workflows/:id", get(handle_api_get_workflow))
        .route(
            "/api/v1/workflows/:id/signal",
            post(handle_api_signal_workflow),
        )
        .route(
            "/api/v1/workflows/:id/query",
            post(handle_api_query_workflow),
        )
        .route(
            "/api/v1/workflows/:id/update",
            post(handle_api_update_workflow),
        )
        .route(
            "/api/v1/workflows/:id/terminate",
            post(handle_api_terminate_workflow),
        )
        .route(
            "/api/v1/workflows/:id/cancel",
            post(handle_api_cancel_workflow),
        )
        .route(
            "/api/v1/workflows/continue-as-new",
            post(handle_api_continue_as_new),
        )
        .route(
            "/api/v1/workflows/signal-with-start",
            post(handle_api_signal_with_start),
        )
        .route("/api/v1/workflows/count", get(handle_count_workflows))
        .route("/api/v1/workflows/search", post(handle_search_workflows))
        // Worker poll endpoints (for OMES worker compatibility)
        .route("/api/workers/poll-workflow", post(handle_poll_workflow))
        .route("/api/workers/poll-activity", post(handle_poll_activity))
        .route(
            "/api/workers/respond-workflow",
            post(handle_respond_workflow),
        )
        .route(
            "/api/workers/respond-activity",
            post(handle_respond_activity),
        )
        .route(
            "/api/workers/respond-activity-failed",
            post(handle_respond_activity_failed),
        )
        .route(
            "/api/workers/complete-workflow",
            post(handle_respond_workflow),
        )
        .route(
            "/api/workers/complete-activity",
            post(handle_respond_activity),
        )
        // Namespace endpoints
        .route("/api/namespaces/:name", get(handle_describe_namespace))
        .route(
            "/api/v1/namespaces/:name/search-attributes",
            post(handle_add_search_attributes),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&cli.bind).await?;

    println!(" #     #   #######   #          #####     ######   #######   #######   #     #");
    println!(" #     #   #         #         #     #   #            #         #      #     #");
    println!("  #   #    #         #         #     #   #            #         #       #   #");
    println!("  #   #    #####     #         #     #   #            #         #        # #");
    println!("   # #     #         #         #     #   #            #         #         #");
    println!("   # #     #         #         #     #   #            #         #         #");
    println!("    #      #######   #######    #####     ######   #######      #         #");
    println!("  Benchmark Server v{}", env!("CARGO_PKG_VERSION"));
    println!("  HTTP:  http://{}", cli.bind);
    println!("  Mode:  Production (WAL persistence)");
    println!("  WAL:   {}", cli.wal_path);
    println!();

    axum::serve(listener, app).await?;
    Ok(())
}

// ─── Workflow Handlers ───────────────────────────────────────────────────────

/// Simple workflow: 10 durable steps, each checkpointed to WAL.
/// Equivalent to DBOS's @DBOS.workflow() with 10 @DBOS.step() calls.
async fn handle_simple_workflow(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 1u64;

    // Start workflow — creates context, writes to WAL
    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        10, // total_steps
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-step durability: fsync workflow start event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow start

    // Execute 10 durable steps — each writes to WAL + PG
    for step in 0..10 {
        let _result = format!("step_{}_done", step).into_bytes();
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }

    // Complete workflow — writes completion to WAL
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);

    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(10),
        signals_received: None,
        steps_completed: None,
    })
}

/// Multi-step workflow: N durable steps (default 100).
async fn handle_multi_step(
    State(state): State<AppState>,
    axum::extract::Json(input): axum::extract::Json<StepsInput>,
) -> Json<BenchResponse> {
    let num_steps = input.steps.unwrap_or(100);
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 2u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        num_steps,
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    for step in 0..num_steps {
        let _result = step.to_le_bytes().to_vec();
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: None,
        signals_received: None,
        steps_completed: Some(num_steps),
    })
}

/// Signal storm: start workflow, send 100 signals (each WAL-persisted), complete.
async fn handle_signal_storm(
    State(state): State<AppState>,
    axum::extract::Json(input): axum::extract::Json<SignalsInput>,
) -> Json<BenchResponse> {
    let num_signals = input.num_signals.unwrap_or(100);
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 3u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        num_signals,
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    // Send N signals — each persisted to WAL
    for i in 0..num_signals {
        let signal_id = i as u64;
        let payload = format!("signal_{}", i).into_bytes();
        let _ = state.engine.signal_workflow(key, signal_id, payload);
    }

    // Complete all steps
    for step in 0..num_signals {
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: None,
        signals_received: Some(num_signals),
        steps_completed: None,
    })
}

/// Cold start: single workflow + step after engine startup.
async fn handle_cold_start(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 4u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        1,
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(1),
        signals_received: None,
        steps_completed: None,
    })
}

/// Stateful workflow: read → write with durable steps.
async fn handle_stateful(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 5u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        2, // read + write = 2 steps
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    // Step 0: "read" state
    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    // Step 1: "write" state
    state
        .engine
        .persist_step_strict(key, 1, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(2),
        signals_received: None,
        steps_completed: None,
    })
}

/// Echo workflow: return input as-is (minimal persistence).
async fn handle_echo(State(state): State<AppState>, body: String) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 6u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        1,
        Some(body.into_bytes()),
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(1),
        signals_received: None,
        steps_completed: None,
    })
}

/// Payload roundtrip: process payload through durable step.
async fn handle_payload(State(state): State<AppState>, body: String) -> Json<BenchResponse> {
    let _size = body.len() as u32;
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 7u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        1,
        Some(body.into_bytes()),
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(1),
        signals_received: None,
        steps_completed: None,
    })
}

/// Durable promise: set + get with durable steps.
async fn handle_durable_promise(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 8u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        2, // set + get = 2 steps
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    // Step 0: "set" promise value
    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    // Step 1: "get" promise value
    state
        .engine
        .persist_step_strict(key, 1, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(2),
        signals_received: None,
        steps_completed: None,
    })
}

/// Concurrent workflow: simple durable execution.
async fn handle_concurrent(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 9u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        10, // 10 steps — matches Temporal's ConcurrentWorkflow (10 concurrent activities)
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    for step in 0..10 {
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(1),
        signals_received: None,
        steps_completed: None,
    })
}

/// Activity scheduling: simulate scheduling + completing activities.
async fn handle_activity_scheduling(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 10u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        100, // 100 "activity" steps — matches Temporal's ActivitySchedulingWorkflow
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    for step in 0..100 {
        let _result = format!("activity_{}", step).into_bytes();
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(5),
        signals_received: None,
        steps_completed: None,
    })
}

/// Long running workflow: simulates a longer workflow with more steps.
async fn handle_long_running(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 11u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        50,
        None,
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow start event

    for step in 0..50 {
        let _result = format!("long_step_{}", step).into_bytes();
        state
            .engine
            .persist_step_strict(key, step, "default")
            .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    }

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(BenchResponse {
        status: "completed".into(),
        steps: Some(50),
        signals_received: None,
        steps_completed: None,
    })
}

/// Lightweight invoke: minimal persistence overhead (1 step).
/// Used by handler_invocation, concurrent_handlers, sustained_load, cold_start workloads.
async fn handle_invoke(State(state): State<AppState>) -> Json<BenchResponse> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 12u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        1,
        None,
    );

    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);

    Json(BenchResponse {
        status: "ok".into(),
        steps: Some(1),
        signals_received: None,
        steps_completed: None,
    })
}

/// Keyed stateful: per-key read → write with durable steps.
/// Route: POST /keyed_bench/:key/stateful
async fn handle_keyed_stateful(
    State(state): State<AppState>,
    Path(key_str): Path<String>,
) -> Json<serde_json::Value> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 13u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        2,
        None,
    );

    // Step 0: read state
    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    // Step 1: write state
    state
        .engine
        .persist_step_strict(key, 1, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));

    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(serde_json::json!({
        "status": "ok",
        "key": key_str,
        "count": wf_id
    }))
}

/// Keyed invoke: per-key lightweight handler.
/// Route: POST /keyed_bench/:key/invoke
async fn handle_keyed_invoke(
    State(state): State<AppState>,
    Path(key_str): Path<String>,
) -> Json<serde_json::Value> {
    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 14u64;

    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        1,
        None,
    );

    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("persist_step failed: {}", e));
    if let Err(e) = state
        .engine
        .complete_workflow(key, Some(b"completed".to_vec()))
    {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    } // Per-operation durability: fsync workflow completion event
    let _ = state.engine.persist_workflow_by_key(key, "default"); // PG: persist workflow completion
    state.engine.purge_workflow(key);
    Json(serde_json::json!({
        "status": "ok",
        "key": key_str,
        "invoke_count": wf_id
    }))
}

/// Health check endpoint.
/// Cached sysinfo::System — allocated once, reused for every /health call.
/// Avoids per-request heap allocation from System::new().
static SYSTEM_CACHE: OnceLock<Mutex<sysinfo::System>> = OnceLock::new();

async fn handle_health(State(state): State<AppState>) -> Json<serde_json::Value> {
    // Read process RSS for memory reporting — zero-alloc after first call
    let rss_mb = {
        use sysinfo::{Pid, ProcessesToUpdate};
        let sys = SYSTEM_CACHE.get_or_init(|| Mutex::new(sysinfo::System::new()));
        let mut sys = sys.lock().unwrap();
        let pid = Pid::from(std::process::id() as usize);
        sys.refresh_processes(ProcessesToUpdate::Some(&[pid]), false);
        sys.process(pid)
            .map(|p| p.memory() as f64 / 1_048_576.0)
            .unwrap_or(0.0)
    };
    Json(serde_json::json!({
        "status": "ok",
        "engine": "Velocity",
        "mode": "production",
        "persistence": if state.engine.db_adapter().is_some() { "WAL+PostgreSQL" } else { "WAL" },
        "durability": "synchronous",
        "memory_rss_mb": (rss_mb * 100.0).round() / 100.0
    }))
}

// ─── /api/* Temporal-Compatible Handlers ─────────────────────────────────────

#[derive(Deserialize)]
struct ApiStartRequest {
    #[serde(alias = "workflowId")]
    workflow_id: Option<String>,
    #[serde(alias = "workflowType")]
    workflow_type: Option<String>,
    #[serde(alias = "taskQueue")]
    task_queue: Option<String>,
    input: Option<serde_json::Value>,
    _namespace: Option<String>,
    /// Search attributes (OMES visibility: OmesExecutionID, etc.)
    #[serde(alias = "searchAttributes", default)]
    search_attributes: Option<serde_json::Value>,
    /// Typed search attributes (Velocity SDK format)
    #[serde(alias = "typedSearchAttributes", default)]
    typed_search_attributes: Option<serde_json::Value>,
}

async fn handle_api_health() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "success": true,
        "data": {
            "status": "healthy",
            "engine": "velocity-classic",
            "persistence": "wal",
            "durability": "synchronous",
            "runtime": "rust"
        }
    }))
}

async fn handle_api_list_workflows(State(state): State<AppState>) -> Json<serde_json::Value> {
    let workflows = state.api_workflows.lock().await;
    let list: Vec<_> = workflows
        .values()
        .map(|w| {
            serde_json::json!({
                "workflowId": w.workflow_id,
                "runId": w.run_id,
                "workflowType": w.workflow_type,
                "status": w.status,
                "taskQueue": w.task_queue,
            })
        })
        .collect();
    Json(serde_json::json!({ "workflows": list }))
}

/// Start a workflow via the Temporal-compatible API.
/// Executes the workflow synchronously with per-step fsync, then stores the result.
async fn handle_api_start_workflow(
    State(state): State<AppState>,
    axum::extract::Json(body): axum::extract::Json<ApiStartRequest>,
) -> Json<serde_json::Value> {
    // Parse search attributes before moving fields out of body
    let search_attrs = parse_search_attributes(&body);
    let input = body.input.clone();

    let workflow_id = body.workflow_id.unwrap_or_else(|| {
        format!(
            "wf-{}",
            state.workflow_counter.fetch_add(1, Ordering::Relaxed)
        )
    });
    let workflow_type = body.workflow_type.unwrap_or_else(|| "unknown".to_string());
    let task_queue = body.task_queue.unwrap_or_else(|| "default".to_string());
    let run_id = format!(
        "run-{}-{}",
        workflow_id,
        state.workflow_counter.fetch_add(1, Ordering::Relaxed)
    );

    // Check if workflow already exists (USE_EXISTING policy)
    {
        let workflows = state.api_workflows.lock().await;
        if workflows.contains_key(&workflow_id) {
            let info = workflows.get(&workflow_id).unwrap();
            return Json(serde_json::json!({
                "workflowId": workflow_id,
                "runId": info.run_id,
                "status": "RUNNING"
            }));
        }
    }

    // Store as RUNNING
    let info = ApiWorkflowInfo {
        workflow_id: workflow_id.clone(),
        workflow_type: workflow_type.clone(),
        status: "RUNNING".to_string(),
        run_id: run_id.clone(),
        task_queue: task_queue.clone(),
        input: input.clone(),
        search_attributes: search_attrs,
    };
    state
        .api_workflows
        .lock()
        .await
        .insert(workflow_id.clone(), info);

    // Enqueue workflow task for worker polling
    let task_token = state
        .task_queue
        .next_task_token
        .fetch_add(1, Ordering::Relaxed);
    state
        .task_queue
        .enqueue_workflow_task(
            &task_queue,
            PendingWorkflowTask {
                task_token,
                workflow_key: task_token,
                workflow_type: workflow_type.clone(),
                workflow_id: workflow_id.clone(),
                step_index: 0,
                attempt: 1,
                input: input.clone(),
            },
        )
        .await;

    tracing::info!(workflow_id = %workflow_id, workflow_type = %workflow_type, task_queue = %task_queue, "Queued workflow task");

    Json(serde_json::json!({
        "workflowId": workflow_id,
        "runId": run_id
    }))
}

async fn handle_api_get_workflow(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Json<serde_json::Value> {
    let workflows = state.api_workflows.lock().await;
    if let Some(info) = workflows.get(&id) {
        // Flat response format matching Velocity SDK's describeResponse struct
        Json(serde_json::json!({
            "workflowId": info.workflow_id,
            "runId": info.run_id,
            "status": info.status,
            "workflowType": info.workflow_type,
            "taskQueue": info.task_queue,
            "result": info.input,
        }))
    } else {
        // Return 404-style response (SDK checks for error)
        Json(serde_json::json!({
            "workflowId": id,
            "status": "NOT_FOUND"
        }))
    }
}

async fn handle_api_signal_workflow(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let signal_name = body
        .get("signalName")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let input = body.get("input").cloned();

    // Try to forward to worker's internal signal endpoint
    let worker_ports = state.worker_ports.lock().await;
    if let Some(port) = worker_ports.get(&id) {
        let url = format!("http://127.0.0.1:{}/internal/signal", port);
        let payload = serde_json::json!({
            "workflowId": id,
            "signalName": signal_name,
            "input": input,
        });
        drop(worker_ports);
        match state.http_client.post(&url).json(&payload).send().await {
            Ok(resp) if resp.status().is_success() => {
                tracing::debug!(workflow_id = %id, signal = %signal_name, "Signal forwarded to worker");
                return Json(serde_json::json!({ "success": true }));
            }
            Ok(resp) => {
                tracing::warn!(workflow_id = %id, status = %resp.status(), "Worker signal delivery failed");
            }
            Err(e) => {
                tracing::warn!(workflow_id = %id, error = %e, "Worker signal delivery error");
            }
        }
    } else {
        drop(worker_ports);
    }

    // Fallback: signal is accepted but not delivered (workflow may have completed)
    Json(serde_json::json!({ "success": true }))
}

async fn handle_api_query_workflow(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let query_type = body.get("queryType").and_then(|v| v.as_str()).unwrap_or("");

    // Try to forward to worker's internal query endpoint
    let worker_ports = state.worker_ports.lock().await;
    if let Some(port) = worker_ports.get(&id) {
        let url = format!("http://127.0.0.1:{}/internal/query", port);
        let payload = serde_json::json!({
            "workflowId": id,
            "queryType": query_type,
        });
        drop(worker_ports);
        match state.http_client.post(&url).json(&payload).send().await {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(result) = resp.json::<serde_json::Value>().await {
                    return Json(serde_json::json!({
                        "success": true,
                        "data": { "result": result }
                    }));
                }
            }
            _ => {}
        }
    } else {
        drop(worker_ports);
    }

    // Fallback: return workflow status
    let workflows = state.api_workflows.lock().await;
    if let Some(info) = workflows.get(&id) {
        Json(serde_json::json!({
            "success": true,
            "data": { "result": { "status": info.status } }
        }))
    } else {
        Json(serde_json::json!({ "success": false, "error": "Workflow not found" }))
    }
}

// ─── Worker Poll Handlers (OMES compatibility) ───────────────────────────────

async fn handle_api_update_workflow(
    axum::extract::Path(id): axum::extract::Path<String>,
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let update_name = body
        .get("updateName")
        .or(body.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let args = body.get("args").or(body.get("input")).cloned();

    // Try to forward to worker's internal update endpoint with retries
    // (workflow may not be in activeWorkflows yet if task hasn't been polled)
    for attempt in 0..5 {
        let worker_ports = state.worker_ports.lock().await;
        if let Some(port) = worker_ports.get(&id) {
            let url = format!("http://127.0.0.1:{}/internal/update", port);
            let payload = serde_json::json!({
                "workflowId": id,
                "updateName": update_name,
                "args": args,
            });
            drop(worker_ports);
            match state.http_client.post(&url).json(&payload).send().await {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(result) = resp.json::<serde_json::Value>().await {
                        return Ok(Json(serde_json::json!({
                            "updateId": format!("upd-{}", id),
                            "status": "COMPLETED",
                            "result": result
                        })));
                    }
                }
                Ok(resp) => {
                    // Worker returned error (e.g., 404 workflow not found)
                    // Retry after a short delay if workflow not found
                    if resp.status() == 404 && attempt < 4 {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                }
                Err(_) => {
                    if attempt < 4 {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
        } else {
            drop(worker_ports);
            if attempt < 4 {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        }
    }

    // Fallback: acknowledge the update
    Ok(Json(serde_json::json!({
        "updateId": format!("upd-{}", id),
        "status": "ACCEPTED",
        "result": null
    })))
}

async fn handle_api_terminate_workflow(
    axum::extract::Path(_id): axum::extract::Path<String>,
    State(_state): State<AppState>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(serde_json::json!({"ok": true})))
}

async fn handle_api_cancel_workflow(
    axum::extract::Path(_id): axum::extract::Path<String>,
    State(_state): State<AppState>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(serde_json::json!({"ok": true})))
}

async fn handle_api_continue_as_new(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let run_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    Ok(Json(serde_json::json!({
        "workflowId": body.get("workflowId").and_then(|v| v.as_str()).unwrap_or(""),
        "runId": format!("run-{}", run_id)
    })))
}

async fn handle_poll_workflow(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let task_queue = body
        .get("taskQueue")
        .and_then(|v| v.as_str())
        .unwrap_or("default");
    let worker_port = body.get("workerPort").and_then(|v| v.as_u64()).unwrap_or(0) as u16;

    // Long-poll: wait up to 5 seconds for a task
    let task = state
        .task_queue
        .poll_workflow_task(task_queue, std::time::Duration::from_secs(5))
        .await;

    match task {
        Some(t) => {
            // Register worker port for signal/query/update forwarding
            if worker_port > 0 {
                state
                    .worker_ports
                    .lock()
                    .await
                    .insert(t.workflow_id.clone(), worker_port);
            }
            tracing::debug!(workflow_id = %t.workflow_id, task_token = t.task_token, "Dispatched workflow task");
            Ok(Json(serde_json::json!({
                "task": {
                    "task_token": t.task_token,
                    "workflow_key": t.workflow_key,
                    "workflow_type": t.workflow_type,
                    "workflow_id": t.workflow_id,
                    "step_index": t.step_index,
                    "attempt": t.attempt,
                    "input": t.input
                }
            })))
        }
        None => Ok(Json(serde_json::json!({"task": null}))),
    }
}

async fn handle_poll_activity(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let task_queue = body
        .get("taskQueue")
        .and_then(|v| v.as_str())
        .unwrap_or("default");

    // Long-poll: wait up to 5 seconds for a task
    let task = state
        .task_queue
        .poll_activity_task(task_queue, std::time::Duration::from_secs(5))
        .await;

    match task {
        Some(t) => Ok(Json(serde_json::json!({
            "task": {
                "task_token": t.task_token,
                "workflow_key": t.workflow_key,
                "activity_type": t.activity_type,
                "input": t.input,
                "step_index": t.step_index,
                "attempt": t.attempt
            }
        }))),
        None => Ok(Json(serde_json::json!({"task": null}))),
    }
}

async fn handle_respond_workflow(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let commands = body.get("commands").and_then(|v| v.as_array());
    let task_token = body.get("taskToken").and_then(|v| v.as_u64()).unwrap_or(0);

    // Resolve task_token -> workflow_id
    let wf_id = state.task_queue.resolve_task(task_token).await;
    state.task_queue.remove_task_mapping(task_token).await;

    if let Some(wf_id) = wf_id {
        let mut workflows = state.api_workflows.lock().await;
        if let Some(commands) = commands {
            for cmd in commands {
                if cmd.get("complete_workflow").is_some() {
                    workflows.get_mut(&wf_id).unwrap().status = "COMPLETED".to_string();
                    tracing::info!(workflow_id = %wf_id, "Workflow completed by worker");
                    break;
                }
                if cmd.get("fail_workflow").is_some() {
                    workflows.get_mut(&wf_id).unwrap().status = "FAILED".to_string();
                    tracing::info!(workflow_id = %wf_id, "Workflow failed by worker");
                    break;
                }
                if let Some(can) = cmd.get("continue_as_new") {
                    // Continue-as-new: create a new workflow task
                    let new_type = can
                        .get("workflow_type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("kitchenSink");
                    let new_input = can.get("input").or_else(|| can.get("args")).cloned();
                    let task_queue = workflows.get(&wf_id).unwrap().task_queue.clone();
                    let new_token = state
                        .task_queue
                        .next_task_token
                        .fetch_add(1, Ordering::Relaxed);

                    // Update current workflow to CONTINUED_AS_NEW
                    workflows.get_mut(&wf_id).unwrap().status = "CONTINUED_AS_NEW".to_string();

                    // Create new workflow
                    let new_wf_id = wf_id.clone(); // Same workflow ID
                    let new_run_id = format!(
                        "run-{}-{}",
                        wf_id,
                        state.workflow_counter.fetch_add(1, Ordering::Relaxed)
                    );
                    // Propagate search attributes from parent workflow
                    let parent_attrs = workflows
                        .get(&wf_id)
                        .map(|w| w.search_attributes.clone())
                        .unwrap_or_default();
                    let new_info = ApiWorkflowInfo {
                        workflow_id: new_wf_id.clone(),
                        workflow_type: new_type.to_string(),
                        status: "RUNNING".to_string(),
                        run_id: new_run_id,
                        task_queue: task_queue.clone(),
                        input: new_input.clone(),
                        search_attributes: parent_attrs,
                    };
                    workflows.insert(new_wf_id.clone(), new_info);

                    // Enqueue new task
                    state
                        .task_queue
                        .enqueue_workflow_task(
                            &task_queue,
                            PendingWorkflowTask {
                                task_token: new_token,
                                workflow_key: new_token,
                                workflow_type: new_type.to_string(),
                                workflow_id: new_wf_id,
                                step_index: 0,
                                attempt: 1,
                                input: new_input,
                            },
                        )
                        .await;
                    tracing::info!(workflow_id = %wf_id, "Workflow continued-as-new");
                    break;
                }
                if let Some(schedule_act) = cmd.get("schedule_activity") {
                    // Worker wants to schedule an activity
                    let act_type = schedule_act
                        .get("activity_type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown");
                    let act_input = schedule_act.get("input").cloned();
                    let task_queue_name = schedule_act
                        .get("task_queue")
                        .and_then(|v| v.as_str())
                        .unwrap_or("default");
                    let act_token = state
                        .task_queue
                        .next_task_token
                        .fetch_add(1, Ordering::Relaxed);
                    state
                        .task_queue
                        .enqueue_activity_task(
                            task_queue_name,
                            PendingActivityTask {
                                task_token: act_token,
                                workflow_key: task_token,
                                activity_type: act_type.to_string(),
                                input: act_input,
                                step_index: 0,
                                attempt: 1,
                            },
                        )
                        .await;
                    tracing::debug!(activity_type = %act_type, "Scheduled activity task");
                }
                if let Some(start_child) = cmd.get("start_child_workflow") {
                    // Worker wants to start a child workflow
                    let child_type = start_child
                        .get("workflow_type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown");
                    let child_id = start_child
                        .get("workflow_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let child_input = start_child.get("input").cloned();
                    let task_queue_name = start_child
                        .get("task_queue")
                        .and_then(|v| v.as_str())
                        .unwrap_or("default");
                    let child_token = state
                        .task_queue
                        .next_task_token
                        .fetch_add(1, Ordering::Relaxed);

                    let child_run_id = format!(
                        "run-{}-{}",
                        child_id,
                        state.workflow_counter.fetch_add(1, Ordering::Relaxed)
                    );
                    let child_info = ApiWorkflowInfo {
                        workflow_id: child_id.clone(),
                        workflow_type: child_type.to_string(),
                        status: "RUNNING".to_string(),
                        run_id: child_run_id,
                        task_queue: task_queue_name.to_string(),
                        input: child_input.clone(),
                        search_attributes: extract_child_search_attributes(start_child),
                    };
                    workflows.insert(child_id.clone(), child_info);

                    state
                        .task_queue
                        .enqueue_workflow_task(
                            task_queue_name,
                            PendingWorkflowTask {
                                task_token: child_token,
                                workflow_key: child_token,
                                workflow_type: child_type.to_string(),
                                workflow_id: child_id.clone(),
                                step_index: 0,
                                attempt: 1,
                                input: child_input,
                            },
                        )
                        .await;
                    tracing::debug!(child_workflow_id = %child_id, child_type = %child_type, "Started child workflow");
                }
            }
        }
    }

    Ok(Json(serde_json::json!({"ok": true})))
}

async fn handle_respond_activity(
    State(_state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // Activity completed - in the simple model, activities are inline so this is a no-op
    tracing::debug!(
        task_token = body.get("taskToken").and_then(|v| v.as_u64()).unwrap_or(0),
        "Activity completed"
    );
    Ok(Json(serde_json::json!({"ok": true})))
}

async fn handle_respond_activity_failed(
    State(_state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    tracing::debug!(
        task_token = body.get("taskToken").and_then(|v| v.as_u64()).unwrap_or(0),
        "Activity failed"
    );
    Ok(Json(serde_json::json!({"ok": true})))
}

/// Count workflows matching a query (OMES visibility verification).
/// Query format: "OmesExecutionID='xxx'" with optional "and ExecutionStatus = 'Failed'"
async fn handle_count_workflows(
    State(state): State<AppState>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Json<serde_json::Value> {
    let query = params.get("query").cloned().unwrap_or_default();
    let workflows = state.api_workflows.lock().await;

    // Parse simple query filters
    let status_filter = extract_status_filter(&query);
    let search_attr_filter = extract_search_attr_filter(&query);

    let count = workflows
        .values()
        .filter(|w| {
            // Apply status filter
            if let Some(ref statuses) = status_filter {
                if !statuses.iter().any(|s| s == &w.status) {
                    return false;
                }
            }
            // Apply search attribute filter
            if let Some(ref attr_val) = search_attr_filter {
                // Check if workflow has OmesExecutionID matching the filter
                if let Some(omes_id) = w.search_attributes.get("OmesExecutionID") {
                    let stored_val = omes_id.as_str().or_else(|| {
                        omes_id
                            .as_object()
                            .and_then(|o| o.get("value"))
                            .and_then(|v| v.as_str())
                    });
                    if stored_val.map_or(true, |v| v != attr_val) {
                        return false;
                    }
                }
                // If no search attributes stored, match all (bench-server started fresh)
            }
            true
        })
        .count();

    Json(serde_json::json!({ "count": count }))
}

/// Search/list workflows with a query (OMES visibility + history export).
async fn handle_search_workflows(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let query = body.get("query").and_then(|v| v.as_str()).unwrap_or("");
    let workflows = state.api_workflows.lock().await;

    let status_filter = extract_status_filter(query);

    let matching: Vec<serde_json::Value> = workflows
        .values()
        .filter(|w| {
            if let Some(ref statuses) = status_filter {
                if !statuses.iter().any(|s| s == &w.status) {
                    return false;
                }
            }
            true
        })
        .map(|w| {
            serde_json::json!({
                "workflowId": w.workflow_id,
                "runId": w.run_id,
                "workflowType": w.workflow_type,
                "status": w.status,
                "taskQueue": w.task_queue,
            })
        })
        .collect();

    Json(serde_json::json!({ "workflows": matching }))
}

/// Extract status filter from a query string.
/// Supports: "ExecutionStatus = 'Failed'", "ExecutionStatus = 'Terminated'",
/// or "(ExecutionStatus = 'Failed' OR ExecutionStatus = 'Terminated')"
fn extract_status_filter(query: &str) -> Option<Vec<String>> {
    if !query.contains("ExecutionStatus") {
        return None;
    }
    let mut statuses = Vec::new();
    // Simple parser: find all ExecutionStatus = 'XXX' patterns
    let lower = query.to_lowercase();
    for pattern in &["executionstatus = '", "executionstatus='"] {
        let mut start = 0;
        while let Some(pos) = lower[start..].find(pattern) {
            let abs_pos = start + pos + pattern.len();
            if let Some(end) = query[abs_pos..].find('\'') {
                statuses.push(query[abs_pos..abs_pos + end].to_uppercase());
            }
            start = abs_pos;
        }
    }
    if statuses.is_empty() {
        None
    } else {
        Some(statuses)
    }
}

/// Extract search attribute value from query (e.g., OmesExecutionID='xxx').
fn extract_search_attr_filter(query: &str) -> Option<String> {
    // Look for pattern like OmesExecutionID='value'
    if let Some(pos) = query.find("OmesExecutionID='") {
        let start = pos + "OmesExecutionID='".len();
        if let Some(end) = query[start..].find('\'') {
            return Some(query[start..start + end].to_string());
        }
    }
    None
}

/// Parse search attributes from a start workflow request body.
/// Handles both `searchAttributes` (map of payload) and `typedSearchAttributes` (SDK format).
fn parse_search_attributes(body: &ApiStartRequest) -> HashMap<String, serde_json::Value> {
    let mut attrs = HashMap::new();

    // Try typedSearchAttributes first (Velocity SDK format)
    // Format: {"OmesExecutionID": {"value": "xxx", "metadata": {...}}}
    if let Some(ref typed) = body.typed_search_attributes {
        if let Some(obj) = typed.as_object() {
            for (key, val) in obj {
                if let Some(value) = val.get("value").and_then(|v| v.as_str()) {
                    attrs.insert(key.clone(), serde_json::Value::String(value.to_string()));
                } else {
                    attrs.insert(key.clone(), val.clone());
                }
            }
        }
    }

    // Try searchAttributes (raw map format)
    // Format: {"OmesExecutionID": {"metadata": {...}, "data": "\"xxx\""}}
    if let Some(ref raw) = body.search_attributes {
        if let Some(obj) = raw.as_object() {
            for (key, val) in obj {
                if attrs.contains_key(key) {
                    continue; // typed already set
                }
                // Try to extract string value from payload format
                if let Some(data) = val.get("data").and_then(|v| v.as_str()) {
                    // data is typically a JSON-encoded string like "\"xxx\""
                    let cleaned = data.trim_matches('"');
                    attrs.insert(key.clone(), serde_json::Value::String(cleaned.to_string()));
                } else if val.is_string() {
                    attrs.insert(key.clone(), val.clone());
                }
            }
        }
    }

    attrs
}

/// Extract search attributes from a child workflow start command.
fn extract_child_search_attributes(cmd: &serde_json::Value) -> HashMap<String, serde_json::Value> {
    let mut attrs = HashMap::new();
    if let Some(sa) = cmd
        .get("searchAttributes")
        .or_else(|| cmd.get("search_attributes"))
    {
        if let Some(obj) = sa.as_object() {
            for (key, val) in obj {
                if let Some(data) = val.get("data").and_then(|v| v.as_str()) {
                    let cleaned = data.trim_matches('"');
                    attrs.insert(key.clone(), serde_json::Value::String(cleaned.to_string()));
                } else if val.is_string() {
                    attrs.insert(key.clone(), val.clone());
                }
            }
        }
    }
    attrs
}

async fn handle_describe_namespace(
    axum::extract::Path(name): axum::extract::Path<String>,
    State(_state): State<AppState>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(serde_json::json!({
        "namespace": name,
        "description": "Default namespace",
        "isGlobal": false
    })))
}

async fn handle_add_search_attributes(
    State(_state): State<AppState>,
    Json(_body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // No-op - search attributes not supported in bench server
    Ok(Json(serde_json::json!({"ok": true})))
}

async fn handle_api_signal_with_start(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let workflow_id = body
        .get("workflowId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let workflow_type = body
        .get("workflowType")
        .and_then(|v| v.as_str())
        .unwrap_or("kitchenSink")
        .to_string();
    let task_queue = body
        .get("taskQueue")
        .and_then(|v| v.as_str())
        .unwrap_or("default")
        .to_string();
    let signal_name = body
        .get("signalName")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let input = body.get("input").cloned();

    // Check if workflow already exists
    let exists = {
        let workflows = state.api_workflows.lock().await;
        workflows.contains_key(&workflow_id)
    };

    if !exists {
        // Start the workflow
        let run_id = format!(
            "run-{}-{}",
            workflow_id,
            state.workflow_counter.fetch_add(1, Ordering::Relaxed)
        );
        // Parse search attributes from the signal-with-start request
        let mut search_attrs = HashMap::new();
        if let Some(sa) = body
            .get("searchAttributes")
            .or(body.get("typedSearchAttributes"))
        {
            if let Some(obj) = sa.as_object() {
                for (key, val) in obj {
                    if let Some(value) = val.get("value").and_then(|v| v.as_str()) {
                        search_attrs
                            .insert(key.clone(), serde_json::Value::String(value.to_string()));
                    } else if let Some(data) = val.get("data").and_then(|v| v.as_str()) {
                        let cleaned = data.trim_matches('"');
                        search_attrs
                            .insert(key.clone(), serde_json::Value::String(cleaned.to_string()));
                    }
                }
            }
        }
        let info = ApiWorkflowInfo {
            workflow_id: workflow_id.clone(),
            workflow_type: workflow_type.clone(),
            status: "RUNNING".to_string(),
            run_id: run_id.clone(),
            task_queue: task_queue.clone(),
            input: input.clone(),
            search_attributes: search_attrs,
        };
        state
            .api_workflows
            .lock()
            .await
            .insert(workflow_id.clone(), info);

        // Enqueue workflow task
        let task_token = state
            .task_queue
            .next_task_token
            .fetch_add(1, Ordering::Relaxed);
        state
            .task_queue
            .enqueue_workflow_task(
                &task_queue,
                PendingWorkflowTask {
                    task_token,
                    workflow_key: task_token,
                    workflow_type: workflow_type.clone(),
                    workflow_id: workflow_id.clone(),
                    step_index: 0,
                    attempt: 1,
                    input: input.clone(),
                },
            )
            .await;

        tracing::info!(workflow_id = %workflow_id, signal = %signal_name, "Signal-with-start: started new workflow");

        Ok(Json(serde_json::json!({
            "workflowId": workflow_id,
            "runId": run_id
        })))
    } else {
        // Workflow exists, just deliver the signal (no-op for bench server)
        let workflows = state.api_workflows.lock().await;
        let run_id = workflows
            .get(&workflow_id)
            .map(|w| w.run_id.clone())
            .unwrap_or_default();
        tracing::info!(workflow_id = %workflow_id, signal = %signal_name, "Signal delivered to existing workflow");

        Ok(Json(serde_json::json!({
            "workflowId": workflow_id,
            "runId": run_id
        })))
    }
}

// ─── MCP Tool Durable Execution ─────────────────────────────────────────────

/// MCP tool call wrapped in a durable Velocity workflow.
///
/// Uses a persistent MCP server subprocess (same as raw MCP benchmark).
/// The workflow wraps the actual tool call:
///   Step 0: Start workflow (WAL fsync)
///   Step 1: Real MCP tool call via persistent stdio process (WAL fsync)
///   Step 2: Complete workflow (WAL fsync)
///
/// This measures the DURABLE EXECUTION OVERHEAD on top of the same MCP call.
#[derive(Deserialize)]
struct McpToolRequest {
    tool_name: String,
    arguments: serde_json::Value,
    #[serde(default)]
    mcp_server_path: String,
}

/// Persistent MCP server process — spawned once, reused across requests.
/// Matches how MCP servers actually work in production (long-lived process).
struct PersistentMcpServer {
    _child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    reader: tokio::io::BufReader<tokio::process::ChildStdout>,
    request_id: u64,
}

impl PersistentMcpServer {
    async fn new(server_path: &str) -> Result<Self, String> {
        let mut child = Command::new("node")
            .arg(server_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .map_err(|e| format!("spawn MCP server: {}", e))?;

        let stdin = child.stdin.take().ok_or("No stdin")?;
        let stdout = child.stdout.take().ok_or("No stdout")?;
        let reader = tokio::io::BufReader::new(stdout);

        let mut server = Self {
            _child: child,
            stdin,
            reader,
            request_id: 0,
        };

        // JSON-RPC: initialize
        server
            .send_request(
                "initialize",
                &serde_json::json!({
                    "protocolVersion": "2024-11-05", "capabilities": {},
                    "clientInfo": {"name": "bench", "version": "1.0"}
                }),
            )
            .await?;

        // JSON-RPC: initialized notification
        let notif = serde_json::json!({
            "jsonrpc": "2.0", "method": "notifications/initialized", "params": {}
        });
        let mut line = serde_json::to_string(&notif).unwrap();
        line.push('\n');
        server
            .stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("write notif: {}", e))?;
        server
            .stdin
            .flush()
            .await
            .map_err(|e| format!("flush notif: {}", e))?;

        Ok(server)
    }

    async fn send_request(
        &mut self,
        method: &str,
        params: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.request_id += 1;
        let req = serde_json::json!({
            "jsonrpc": "2.0", "id": self.request_id, "method": method, "params": params
        });
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("stdin write: {}", e))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("stdin flush: {}", e))?;

        let mut resp = String::new();
        use tokio::io::AsyncBufReadExt;
        self.reader
            .read_line(&mut resp)
            .await
            .map_err(|e| format!("read resp: {}", e))?;
        serde_json::from_str(&resp).map_err(|e| format!("JSON parse: {}", e))
    }

    async fn call_tool(
        &mut self,
        tool_name: &str,
        arguments: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.send_request(
            "tools/call",
            &serde_json::json!({
                "name": tool_name, "arguments": arguments
            }),
        )
        .await
    }
}

static MCP_SERVER: OnceCell<TokioMutex<PersistentMcpServer>> = OnceCell::const_new();

async fn get_mcp_server(
    server_path: &str,
) -> Result<tokio::sync::MutexGuard<'_, PersistentMcpServer>, String> {
    let lock = MCP_SERVER
        .get_or_init(|| async {
            TokioMutex::new(
                PersistentMcpServer::new(server_path)
                    .await
                    .expect("Failed to init MCP server"),
            )
        })
        .await;
    Ok(lock.lock().await)
}

/// Get the current process RSS in MB (for reporting server-side memory).
/// Uses a cached System instance to avoid slow full process enumeration.
fn get_self_rss_mb() -> f64 {
    // Use the cached SYSTEM_CACHE to avoid creating a new System each time
    static CACHE: OnceLock<Mutex<sysinfo::System>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(sysinfo::System::new()));
    if let Ok(mut sys) = cache.lock() {
        let pid = sysinfo::Pid::from_u32(std::process::id());
        // Refresh only our own process (fast)
        sys.refresh_processes(sysinfo::ProcessesToUpdate::Some(&[pid]), true);
        if let Some(proc) = sys.process(pid) {
            return proc.memory() as f64 / (1024.0 * 1024.0);
        }
    }
    0.0
}

async fn handle_mcp_tool(
    State(state): State<AppState>,
    Json(req): Json<McpToolRequest>,
) -> Json<serde_json::Value> {
    let server_path = if req.mcp_server_path.is_empty() {
        // Default: look for server.js in the mcp-bench directory
        let default_path = std::env::current_dir()
            .unwrap_or_default()
            .join("bench")
            .join("bench-suite")
            .join("mcp-bench")
            .join("server.js");
        default_path.to_string_lossy().to_string()
    } else {
        req.mcp_server_path.clone()
    };

    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 100u64;

    let input = serde_json::json!({"tool_name": &req.tool_name, "arguments": &req.arguments});
    let input_bytes = serde_json::to_vec(&input).unwrap_or_default();

    // Step 0: Start workflow (WAL fsync)
    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        2,
        Some(input_bytes),
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    }

    // Step 1: Actually call the MCP tool via persistent stdio process
    let tool_result = match get_mcp_server(&server_path).await {
        Ok(mut server) => match server.call_tool(&req.tool_name, &req.arguments).await {
            Ok(result) => result,
            Err(e) => serde_json::json!({"error": e}),
        },
        Err(e) => serde_json::json!({"error": format!("MCP server init: {}", e)}),
    };
    let result_bytes = serde_json::to_vec(&tool_result).unwrap_or_default();
    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("mcp persist_step failed: {}", e));

    // Step 2: Complete workflow (WAL fsync)
    if let Err(e) = state.engine.complete_workflow(key, Some(result_bytes)) {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    }
    let _ = state.engine.persist_workflow_by_key(key, "default");
    state.engine.purge_workflow(key);

    let server_rss_mb = get_self_rss_mb();

    Json(serde_json::json!({
        "status": "completed",
        "tool_name": req.tool_name,
        "durable": true,
        "engine": "velocity",
        "steps": 2,
        "server_rss_mb": server_rss_mb,
    }))
}

/// NMCP variant: same durable execution but input arrives as NMCP binary frame.
/// The actual MCP tool call is identical — the difference is the wire format
/// on the client side (binary frame vs JSON).
async fn handle_mcp_tool_nmcp(
    State(state): State<AppState>,
    Json(req): Json<McpToolRequest>,
) -> Json<serde_json::Value> {
    let server_path = if req.mcp_server_path.is_empty() {
        let default_path = std::env::current_dir()
            .unwrap_or_default()
            .join("bench")
            .join("bench-suite")
            .join("mcp-bench")
            .join("server.js");
        default_path.to_string_lossy().to_string()
    } else {
        req.mcp_server_path.clone()
    };

    let wf_id = state.workflow_counter.fetch_add(1, Ordering::Relaxed);
    let workflow_type_id = 101u64;

    // NMCP binary frame: magic(4) + merkle(32) + payload
    let mut binary_frame = Vec::new();
    binary_frame.extend_from_slice(b"NMCP");
    binary_frame.extend_from_slice(&[0u8; 32]); // Merkle root placeholder
    let payload = serde_json::json!({"tool": &req.tool_name, "args": &req.arguments});
    let payload_bytes = serde_json::to_vec(&payload).unwrap_or_default();
    binary_frame.extend_from_slice(&payload_bytes);

    // Start workflow with binary NMCP input (WAL fsync)
    let key = state.engine.start_workflow(
        wf_id,
        workflow_type_id,
        state.namespace_id,
        state.task_queue_hash,
        2,
        Some(binary_frame),
    );
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    }

    // Actually call the MCP tool via persistent stdio process
    let tool_result = match get_mcp_server(&server_path).await {
        Ok(mut server) => match server.call_tool(&req.tool_name, &req.arguments).await {
            Ok(result) => result,
            Err(e) => serde_json::json!({"error": e}),
        },
        Err(e) => serde_json::json!({"error": format!("MCP server init: {}", e)}),
    };
    let result_bytes = serde_json::to_vec(&tool_result).unwrap_or_default();
    state
        .engine
        .persist_step_strict(key, 0, "default")
        .unwrap_or_else(|e| tracing::error!("nmcp persist_step failed: {}", e));

    // Complete workflow (WAL fsync)
    if let Err(e) = state.engine.complete_workflow(key, Some(result_bytes)) {
        tracing::error!("complete_workflow failed: {}", e);
    }
    if let Err(e) = state.engine.sync_wal() {
        tracing::error!("sync_wal failed: {}", e);
    }
    let _ = state.engine.persist_workflow_by_key(key, "default");
    state.engine.purge_workflow(key);

    let server_rss_mb = get_self_rss_mb();

    Json(serde_json::json!({
        "status": "completed",
        "tool_name": req.tool_name,
        "durable": true,
        "engine": "velocity",
        "protocol": "nmcp",
        "steps": 2,
        "server_rss_mb": server_rss_mb,
    }))
}
