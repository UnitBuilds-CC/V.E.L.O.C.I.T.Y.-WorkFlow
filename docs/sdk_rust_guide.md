# VELOCITY-WorkFlow Rust SDK Guide

> Complete reference for building durable workflows with the native Rust SDK.

---

## Table of Contents

1. [Overview](#overview)
2. [Installation](#installation)
3. [Client Basics](#client-basics)
4. [Workflow Lifecycle](#workflow-lifecycle)
5. [Signals and Queries](#signals-and-queries)
6. [Interceptors](#interceptors)
7. [Error Handling](#error-handling)
8. [Retry Policies](#retry-policies)
9. [Codec Chain](#codec-chain)
10. [Testing](#testing)
11. [Complete Example](#complete-example)

---

## Overview

The VELOCITY Rust SDK provides a zero-allocation, native client that wraps `Arc<WorkflowEngine>` directly. Unlike other SDKs that use gRPC, the Rust SDK communicates via FFI (C-ABI) for maximum performance — no serialization overhead, no network stack.

**Package location:** `shared/sdk/rust/`

### Key Advantages

| Feature | Benefit |
|---------|---------|
| Zero-copy FFI | Direct memory access to slab state |
| `Arc<WorkflowEngine>` | Shared ownership, thread-safe |
| `#![no_std]` compatible core | Works in embedded/bare-metal |
| Interceptor chain | Composable cross-cutting concerns |
| Codec chain | JSON, Binary, Protobuf encoding |

---

## Installation

```toml
# Cargo.toml
[dependencies]
velocity-sdk = { path = "../shared/sdk/rust" }
velocity-workflow-engine = { path = "../shared/velocity-workflow-engine" }
```

```bash
cd shared/sdk/rust
cargo build
```

---

## Client Basics

```rust
use velocity_sdk::VelocityClient;

// Create a new client (owns a WorkflowEngine)
let client = VelocityClient::new();

// Or wrap an existing engine
use std::sync::Arc;
use velocity_workflow_engine::engine::WorkflowEngine;

let engine = Arc::new(WorkflowEngine::new());
let client = VelocityClient::with_engine(engine);
```

### Access the Engine

```rust
let engine = client.engine();
// Use engine directly for low-level operations
```

---

## Workflow Lifecycle

### Start a Workflow

```rust
// Start with explicit parameters
let workflow_key = client.start_workflow(
    1,    // workflow_type_id (hashed name)
    1,    // namespace_id
    42,   // task_queue_hash
    3,    // total_steps
);

assert!(workflow_key > 0);
```

### Start with Input

```rust
let input = b"{\"order_id\": \"ORD-12345\"}".to_vec();
let workflow_key = client.start_workflow_with_input(
    1,    // workflow_type_id
    1,    // namespace_id
    42,   // task_queue_hash
    3,    // total_steps
    input,
);
```

### Complete a Step

```rust
client.complete_step(workflow_key, 0, b"step 0 result".to_vec())?;
client.complete_step(workflow_key, 1, b"step 1 result".to_vec())?;
client.complete_step(workflow_key, 2, b"step 2 result".to_vec())?;
```

### Check Status

```rust
use velocity_workflow_engine::engine::WorkflowStatus;

let status = client.get_status(workflow_key);
assert_eq!(status, WorkflowStatus::Running);

// After completing all steps
let status = client.get_status(workflow_key);
assert_eq!(status, WorkflowStatus::Completed);
```

### Describe a Workflow

```rust
let desc = client.describe_workflow(workflow_key)?;
println!("Status: {:?}", desc.status);
println!("Step: {}/{}", desc.current_step, desc.total_steps);
```

### List All Workflows

```rust
// Returns all active workflow keys from the visibility index
let keys = client.list_workflows();
println!("Active workflows: {:?}", keys);
```

> Internally this calls `visibility().list_all()` on the engine and collects the workflow keys.

### Cancel a Workflow

```rust
client.cancel_workflow(workflow_key);
```

### Shutdown

```rust
client.destroy(); // Flushes WAL, stops timers
```

---

## Worker

The `Worker` polls for tasks and executes registered workflow/activity handlers. It supports two registration modes:

1. **Auto-apply** — trait-based discovery via `register_workflow::<T>()` and `register_activity()`
2. **Manual** — explicit handler registration via `register_workflow_handler()` / `register_activity_handler()`

### Auto-Apply Registration

```rust
use velocity_sdk::auto_apply::{register_workflow, register_activity, WorkflowHandler, WorkflowHandlerContext};

// Define a workflow struct (must implement WorkflowHandler + Default)
struct OrderWorkflow;

impl Default for OrderWorkflow {
    fn default() -> Self { Self }
}

impl WorkflowHandler for OrderWorkflow {
    fn workflow_type() -> &'static str { "OrderWorkflow" }

    fn execute(
        &self,
        ctx: &WorkflowHandlerContext,
        input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(b"completed".to_vec())
    }
}

// Register — requires T: WorkflowHandler + Default
register_workflow::<OrderWorkflow>();

// Register an activity function
register_activity("process_payment", |ctx, input| {
    Ok(b"charged".to_vec())
});
```

### Running the Worker

```rust
use velocity_sdk::worker::{Worker, WorkerOptions};

let worker = Worker::new(WorkerOptions {
    task_queue: "orders".to_string(),
    ..Default::default()
});

// Blocks until shutdown (SIGINT/SIGTERM or worker.shutdown())
worker.run();
```

### WorkerStats

`WorkerStats` tracks runtime metrics. It does **not** derive `Default` — fields are initialised explicitly with `AtomicU64::new(0)`:

```rust
use std::sync::atomic::AtomicU64;
use std::time::Instant;
use velocity_sdk::worker::WorkerStats;

let stats = WorkerStats {
    workflows_started: AtomicU64::new(0),
    workflows_completed: AtomicU64::new(0),
    workflows_failed: AtomicU64::new(0),
    activities_scheduled: AtomicU64::new(0),
    activities_completed: AtomicU64::new(0),
    activities_failed: AtomicU64::new(0),
    tasks_polled: AtomicU64::new(0),
    heartbeats_sent: AtomicU64::new(0),
    start_time: Instant::now(),
};
```

> **Note:** The Worker's `execute_activity()` method was removed (dead code). Activities are dispatched inline in embedded mode via the auto-apply registry.

---

## Signals and Queries

### Signal a Workflow

```rust
let signal_id = 1001;
let payload = b"{\"event\": \"payment-confirmed\"}".to_vec();
client.signal_workflow(workflow_key, signal_id, payload);
```

### Query a Workflow

```rust
let query_id = 2001;
let result = client.query_workflow(workflow_key, query_id)?;
println!("Query result: {:?}", result);
```

---

## Interceptors

The interceptor chain provides composable cross-cutting concerns:

```rust
use velocity_sdk::interceptors::{InterceptorChain, WorkflowInterceptor};

// Add a logging interceptor
client.interceptors_mut().add_workflow(Box::new(LoggingInterceptor));

// Add a metrics interceptor
client.interceptors_mut().add_workflow(Box::new(MetricsInterceptor::new(registry)));
```

### Built-in Interceptors

| Interceptor | Purpose |
|-------------|--------|
| `LoggingInterceptor` | Logs workflow start, signal, complete events |
| `MetricsInterceptor` | Records Prometheus-compatible metrics |

### Custom Interceptor

```rust
use velocity_sdk::interceptors::WorkflowInterceptor;

struct MyInterceptor;

impl WorkflowInterceptor for MyInterceptor {
    fn on_start(&self, workflow_type_id: u64, key: u64) {
        println!("Workflow started: type={}, key={}", workflow_type_id, key);
    }

    fn on_complete(&self, key: u64, _result: &[u8]) {
        println!("Workflow completed: key={}", key);
    }

    fn on_fail(&self, key: u64, error: &str) {
        println!("Workflow failed: key={}, error={}", key, error);
    }
}
```

---

## Error Handling

All fallible operations return `Result<T, VelocityError>`. `VelocityError` is a struct (not an enum) with a `kind: ErrorKind` field, a human-readable `message`, a `retryable` flag, and optional `details` key-value pairs.

### Creating Errors

Errors are constructed via free functions in the `errors` module:

```rust
use velocity_sdk::errors;

// Workflow not found
let err = errors::workflow_not_found(42);

// Internal error
let err = errors::internal("something went wrong");

// Other convenience constructors
let err = errors::workflow_already_completed(42);
let err = errors::connection_failed("localhost:7234");
let err = errors::timeout("describe_workflow", 5000);
let err = errors::rate_limit_exceeded(1000);
let err = errors::authentication_failed("invalid token");
```

### Inspecting Errors

```rust
use velocity_sdk::errors::{VelocityError, ErrorKind};

match client.describe_workflow(invalid_key) {
    Ok(desc) => println!("Status: {:?}", desc.status),
    Err(e) if e.kind == ErrorKind::WorkflowNotFound => {
        eprintln!("Workflow not found: {}", e.message);
    }
    Err(e) if e.kind == ErrorKind::WorkflowAlreadyCompleted => {
        eprintln!("Workflow already completed: {}", e.message);
    }
    Err(e) => eprintln!("Error [{}]: {}", e.code(), e.message),
}
```

### Error Kinds

| ErrorKind | Code | Description |
|-----------|------|-------------|
| `Unknown` | 0 | Uncategorised error |
| `WorkflowNotFound` | 1 | Invalid workflow key |
| `WorkflowAlreadyCompleted` | 2 | Workflow in terminal state |
| `ConnectionFailed` | 3 | Server unreachable |
| `Timeout` | 4 | Operation timed out |
| `RateLimitExceeded` | 5 | Rate limit exceeded |
| `AuthenticationFailed` | 6 | Invalid or missing credentials |
| `Internal` | 7 | Server-side error |

### Retryable Errors

`ErrorKind::is_retryable()` returns `true` for `ConnectionFailed`, `Timeout`, `RateLimitExceeded`, and `Internal`.

---

## Retry Policies

```rust
use velocity_sdk::retry::{RetryPolicy, execute_with_retry};

let policy = RetryPolicy::builder()
    .max_attempts(5)
    .initial_interval_ms(100)
    .backoff_coefficient(2.0)
    .max_interval_ms(30_000)
    .jitter(true)
    .build();

// Use with operations
let result = execute_with_retry(&policy, || {
    client.describe_workflow(workflow_key)
});
```

---

## Codec Chain

The codec chain handles payload encoding/decoding:

```rust
use velocity_sdk::codec::{JsonCodec, BinaryCodec, CodecChain, PayloadCodec};

let chain = CodecChain::new(vec![
    Box::new(JsonCodec),
    Box::new(BinaryCodec),
])?;

// Encode
let encoded = chain.encode(&my_data)?;

// Decode
let decoded = chain.decode(&encoded)?;
```

Individual codecs also expose typed helpers:

```rust
use velocity_sdk::codec::JsonCodec;

let json_codec = JsonCodec;
let bytes = json_codec.encode_value(&my_struct)?;
let value: MyType = json_codec.decode_value(&bytes)?;
```

---

## Migration Tool

The `migrate` module provides utilities for migrating from Temporal, Restate, or DBOS to Velocity. It is a **library crate** (no `fn main()`) — use it from your own binary or build scripts:

```rust
use velocity_sdk::migrate::{detect_framework, scan_rust_files, migrate_file};

// Detect the source framework in a directory
let detection = detect_framework("./src");
println!("Detected: {:?}", detection.framework);

// Scan for Rust source files
let files = scan_rust_files("./src");

// Migrate a single file
let result = migrate_file(&files[0], "temporal");
```

---

## Testing

The SDK includes `TestWorkflowEnvironment` and `MockClient` for unit testing workflows without a running engine:

```rust
use velocity_sdk::testing::TestWorkflowEnvironment;
use velocity_workflow_engine::engine::WorkflowStatus;

#[test]
fn test_workflow_completion() {
    let mut env = TestWorkflowEnvironment::new();
    let key = env.client.start_workflow(1, 1, 42, 2);
    assert!(key > 0);

    env.client.complete_step(key, 0, b"done".to_vec()).unwrap();
    env.client.complete_step(key, 1, b"done".to_vec()).unwrap();

    let status = env.client.get_status(key);
    assert_eq!(status, WorkflowStatus::Completed);
}

#[test]
fn test_signal_delivery() {
    let mut env = TestWorkflowEnvironment::new();
    let key = env.client.start_workflow(1, 1, 42, 3);
    env.client.signal_workflow(key, 1001, b"event".to_vec());

    // Verify signal was delivered
    let desc = env.client.describe_workflow(key).unwrap();
    assert_eq!(desc.status, WorkflowStatus::Running);
}
```

You can also use `MockClient` directly for more granular control:

```rust
use velocity_sdk::testing::MockClient;

let mut mock = MockClient::new();
let key = mock.start_workflow(1, 1, 42, 2);
mock.complete_step(key, 0, b"result".to_vec()).unwrap();
```

---

## Complete Example

```rust
use velocity_sdk::VelocityClient;
use velocity_workflow_engine::engine::WorkflowStatus;

fn main() {
    // Create client
    let client = VelocityClient::new();

    // Start a 3-step workflow
    let input = br#"{"order_id": "ORD-12345"}"#.to_vec();
    let key = client.start_workflow_with_input(
        1,    // workflow type: "order-processing"
        1,    // namespace: "default"
        42,   // task queue: "orders"
        3,    // 3 steps
        input,
    );

    println!("Started workflow: key={}", key);

    // Step 1: Fetch order data
    client.complete_step(key, 0, br#"{"status": "fetched"}"#.to_vec()).unwrap();
    println!("Step 0 complete");

    // Step 2: Charge payment
    client.complete_step(key, 1, br#"{"status": "charged"}"#.to_vec()).unwrap();
    println!("Step 1 complete");

    // Step 3: Send confirmation
    client.complete_step(key, 2, br#"{"status": "confirmed"}"#.to_vec()).unwrap();
    println!("Step 2 complete");

    // Check final status
    let status = client.get_status(key);
    assert_eq!(status, WorkflowStatus::Completed);
    println!("Workflow completed!");

    // Describe the workflow
    let desc = client.describe_workflow(key).unwrap();
    println!("Final: step={}/{}", desc.current_step, desc.total_steps);

    // Cleanup
    client.destroy();
}
```
