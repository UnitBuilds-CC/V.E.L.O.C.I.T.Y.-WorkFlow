//! End-to-end integration test: real gRPC server + networked SDK client/worker.
//!
//! Spawns `grpc_server::run_server` on a local port with a real
//! `WorkflowEngine`, then drives it purely over the network with the SDK's
//! `GrpcClient` and `GrpcWorker`. Validates the full execution loop:
//! start → poll → schedule activity → activity dispatch → complete → re-drive
//! → workflow completion, plus signal fan-in.
//!
//! Run with: `cargo test -p velocity-sdk --features grpc`

#![cfg(feature = "grpc")]

use std::sync::Arc;
use std::time::Duration;

use velocity_sdk::client_grpc::{
    task_queue_hash, GrpcClient, GrpcWorker, StartWorkflowOptions, WorkflowDecision,
};
use velocity_sdk::WorkflowStatus;
use velocity_workflow_engine::engine::WorkflowEngine;
use velocity_workflow_engine::grpc_server;

/// Pick a free TCP port on localhost.
fn pick_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
}

/// Spawn a gRPC server on the given port backed by a fresh engine.
async fn spawn_server(port: u16) -> Arc<WorkflowEngine> {
    let engine = Arc::new(WorkflowEngine::new());
    let server_engine = engine.clone();
    let addr = format!("127.0.0.1:{port}").parse().expect("valid addr");
    tokio::spawn(async move {
        let _ = grpc_server::run_server(server_engine, addr).await;
    });
    engine
}

/// Connect a client, retrying until the server is accepting connections.
async fn connect_client(port: u16) -> GrpcClient {
    let endpoint = format!("http://127.0.0.1:{port}");
    let mut last_err = None;
    for _ in 0..40 {
        match GrpcClient::connect(&endpoint).await {
            Ok(c) => return c,
            Err(e) => {
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    panic!("could not connect to gRPC server: {:?}", last_err);
}

/// Connect a worker, retrying until the server is accepting connections.
async fn connect_worker(port: u16, task_queue: &str) -> GrpcWorker {
    let endpoint = format!("http://127.0.0.1:{port}");
    let mut last_err = None;
    for _ in 0..40 {
        match GrpcWorker::connect(&endpoint, "default", task_queue).await {
            Ok(w) => return w,
            Err(e) => {
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    panic!("could not connect worker to gRPC server: {:?}", last_err);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_activity_loop_completes_workflow() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const WF_TYPE: u64 = 1;
    const ACT_TYPE: u64 = 7;
    let queue = format!("e2e-activity-{}", task_queue_hash("e2e-activity"));

    // Worker: workflow schedules an activity; once ActivityCompleted appears
    // in the replayed history, it completes the workflow.
    let mut worker = connect_worker(port, &queue).await;
    worker.register_workflow(
        WF_TYPE,
        Arc::new(|task| {
            if task
                .history_event_types
                .iter()
                .any(|t| t == "ActivityCompleted")
            {
                vec![WorkflowDecision::Complete(b"done".to_vec())]
            } else {
                vec![WorkflowDecision::ScheduleActivity {
                    activity_type_id: ACT_TYPE,
                    input: b"in".to_vec(),
                }]
            }
        }),
    );
    worker.register_activity(
        ACT_TYPE,
        Arc::new(|task| Ok([task.input.as_slice(), b"-out"].concat())),
    );
    let worker_handle = tokio::spawn(worker.run());

    // Client: start the workflow with a string ID and wait for completion.
    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-order-1".to_string(),
            workflow_type_id: WF_TYPE,
            task_queue: queue.clone(),
            total_steps: 4,
            input: vec![],
        })
        .await
        .expect("start workflow");
    assert_eq!(handle.workflow_id, "e2e-order-1");
    assert_ne!(handle.workflow_key, 0);

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete");
    assert_eq!(status, WorkflowStatus::Completed);

    // History must show the full loop: started → activity scheduled/started/completed → completed.
    let history = client
        .get_history(&handle.workflow_id)
        .await
        .expect("history");
    let types: Vec<String> = history.iter().map(|e| e.event_type.clone()).collect();
    assert!(
        types.iter().any(|t| t == "WorkflowStarted"),
        "types: {types:?}"
    );
    assert!(
        types.iter().any(|t| t == "ActivityScheduled"),
        "types: {types:?}"
    );
    assert!(
        types.iter().any(|t| t == "ActivityCompleted"),
        "types: {types:?}"
    );
    assert!(
        types.iter().any(|t| t == "WorkflowCompleted"),
        "types: {types:?}"
    );

    worker_handle.abort();
    let _ = engine; // engine is kept alive for the duration of the test
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_signal_re_drives_workflow_to_completion() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const WF_TYPE: u64 = 2;
    let queue = format!("e2e-signal-{}", task_queue_hash("e2e-signal"));

    // Worker: completes the workflow only after a signal lands in history.
    let mut worker = connect_worker(port, &queue).await;
    worker.register_workflow(
        WF_TYPE,
        Arc::new(|task| {
            if task
                .history_event_types
                .iter()
                .any(|t| t == "SignalReceived")
            {
                vec![WorkflowDecision::Complete(b"signalled".to_vec())]
            } else {
                vec![] // wait for the signal
            }
        }),
    );
    let worker_handle = tokio::spawn(worker.run());

    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-signal-wf".to_string(),
            workflow_type_id: WF_TYPE,
            task_queue: queue.clone(),
            total_steps: 2,
            input: vec![],
        })
        .await
        .expect("start workflow");

    // Let the worker consume the initial workflow task before signalling.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        client
            .get_status(&handle.workflow_id)
            .await
            .expect("status"),
        WorkflowStatus::Running
    );

    client
        .signal_workflow(&handle.workflow_id, 42, b"go".to_vec())
        .await
        .expect("signal");

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete after signal");
    assert_eq!(status, WorkflowStatus::Completed);

    worker_handle.abort();
    let _ = engine;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_timer_re_drives_workflow_to_completion() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const WF_TYPE: u64 = 3;
    let queue = format!("e2e-timer-{}", task_queue_hash("e2e-timer"));

    // Worker: schedules a short timer on first drive; completes once TimerFired
    // appears in history (timer fire re-drives the workflow task).
    let mut worker = connect_worker(port, &queue).await;
    worker.register_workflow(
        WF_TYPE,
        Arc::new(|task| {
            if task.history_event_types.iter().any(|t| t == "TimerFired") {
                vec![WorkflowDecision::Complete(b"timed".to_vec())]
            } else {
                vec![WorkflowDecision::StartTimer {
                    timer_id: "t1".to_string(),
                    duration: Duration::from_millis(100),
                }]
            }
        }),
    );
    let worker_handle = tokio::spawn(worker.run());

    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-timer-wf".to_string(),
            workflow_type_id: WF_TYPE,
            task_queue: queue.clone(),
            total_steps: 2,
            input: vec![],
        })
        .await
        .expect("start workflow");

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete after timer fires");
    assert_eq!(status, WorkflowStatus::Completed);

    worker_handle.abort();
    let _ = engine;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_child_workflow_round_trip() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const PARENT_TYPE: u64 = 10;
    const CHILD_TYPE: u64 = 11;
    let queue = format!("e2e-child-{}", task_queue_hash("e2e-child"));

    // Worker: parent starts a child and completes once the child's outcome
    // lands in its history; child completes immediately.
    let mut worker = connect_worker(port, &queue).await;
    let child_queue = queue.clone();
    worker.register_workflow(
        PARENT_TYPE,
        Arc::new(move |task| {
            if task
                .history_event_types
                .iter()
                .any(|t| t == "ChildWorkflowCompleted")
            {
                vec![WorkflowDecision::Complete(b"parent-done".to_vec())]
            } else {
                vec![WorkflowDecision::StartChildWorkflow {
                    workflow_id: "e2e-child-1".to_string(),
                    workflow_type_id: CHILD_TYPE,
                    task_queue: child_queue.clone(),
                    total_steps: 2,
                    input: vec![],
                }]
            }
        }),
    );
    worker.register_workflow(
        CHILD_TYPE,
        Arc::new(|_task| vec![WorkflowDecision::Complete(b"child-done".to_vec())]),
    );
    let worker_handle = tokio::spawn(worker.run());

    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-parent-1".to_string(),
            workflow_type_id: PARENT_TYPE,
            task_queue: queue.clone(),
            total_steps: 4,
            input: vec![],
        })
        .await
        .expect("start parent workflow");

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("parent should complete after child completes");
    assert_eq!(status, WorkflowStatus::Completed);

    // Parent history must show the child lifecycle.
    let history = client
        .get_history(&handle.workflow_id)
        .await
        .expect("history");
    let types: Vec<String> = history.iter().map(|e| e.event_type.clone()).collect();
    assert!(
        types.iter().any(|t| t == "ChildWorkflowStarted"),
        "types: {types:?}"
    );
    assert!(
        types.iter().any(|t| t == "ChildWorkflowCompleted"),
        "types: {types:?}"
    );

    // The child itself must be completed.
    assert_eq!(
        client.get_status("e2e-child-1").await.expect("status"),
        WorkflowStatus::Completed
    );

    worker_handle.abort();
    let _ = engine;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_query_delivered_to_worker_and_answered() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const WF_TYPE: u64 = 12;
    const QUERY_NAME: u64 = 99;
    let queue = format!("e2e-query-{}", task_queue_hash("e2e-query"));

    // Worker: workflow stays running; query handler answers synchronously.
    let mut worker = connect_worker(port, &queue).await;
    worker.register_workflow(WF_TYPE, Arc::new(|_task| vec![]));
    worker.register_query(
        QUERY_NAME,
        Arc::new(|q| [b"answer:", q.args.as_slice()].concat()),
    );
    let worker_handle = tokio::spawn(worker.run());

    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-query-wf".to_string(),
            workflow_type_id: WF_TYPE,
            task_queue: queue.clone(),
            total_steps: 2,
            input: vec![],
        })
        .await
        .expect("start workflow");

    // Let the worker consume the initial workflow task before querying.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        client
            .get_status(&handle.workflow_id)
            .await
            .expect("status"),
        WorkflowStatus::Running
    );

    let result = client
        .query_workflow(&handle.workflow_id, QUERY_NAME, b"42".to_vec())
        .await
        .expect("query should be answered by the worker");
    assert_eq!(result, b"answer:42");

    // The workflow must still be running after the query.
    assert_eq!(
        client
            .get_status(&handle.workflow_id)
            .await
            .expect("status"),
        WorkflowStatus::Running
    );

    worker_handle.abort();
    let _ = engine;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_e2e_update_dispatched_to_running_workflow() {
    let port = pick_port();
    let engine = spawn_server(port).await;

    const WF_TYPE: u64 = 13;
    let queue = format!("e2e-update-{}", task_queue_hash("e2e-update"));

    // Worker: completes once the update is observed in history.
    let mut worker = connect_worker(port, &queue).await;
    worker.register_workflow(
        WF_TYPE,
        Arc::new(|task| {
            if task
                .history_event_types
                .iter()
                .any(|t| t == "UpdateReceived")
            {
                vec![WorkflowDecision::Complete(b"updated".to_vec())]
            } else {
                vec![] // wait for the update
            }
        }),
    );
    let worker_handle = tokio::spawn(worker.run());

    let mut client = connect_client(port).await;
    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "e2e-update-wf".to_string(),
            workflow_type_id: WF_TYPE,
            task_queue: queue.clone(),
            total_steps: 2,
            input: vec![],
        })
        .await
        .expect("start workflow");

    // Let the worker consume the initial workflow task before updating.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let update_id = client
        .update_workflow(&handle.workflow_id, "my-update", b"args".to_vec())
        .await
        .expect("update should be accepted");
    assert!(!update_id.is_empty());

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete after update");
    assert_eq!(status, WorkflowStatus::Completed);

    let history = client
        .get_history(&handle.workflow_id)
        .await
        .expect("history");
    let types: Vec<String> = history.iter().map(|e| e.event_type.clone()).collect();
    assert!(
        types.iter().any(|t| t == "UpdateReceived"),
        "types: {types:?}"
    );

    worker_handle.abort();
    let _ = engine;
}

// ─── Data-plane auth ─────────────────────────────────────────────────────────

/// Spawn a gRPC server that requires an API key for every RPC, with
/// brute-force throttling (3 failed attempts per credential, no refill)
/// and denial auditing enabled.
async fn spawn_server_with_auth(port: u16, api_key: &str) -> Arc<WorkflowEngine> {
    let engine = Arc::new(WorkflowEngine::new());
    let server_engine = engine.clone();
    let addr = format!("127.0.0.1:{port}").parse().expect("valid addr");
    let security = velocity_workflow_engine::grpc_auth::GrpcSecurityConfig {
        api_keys: vec![api_key.to_string()],
        rate_limit_burst: 3,
        rate_limit_refill: 0.0,
        audit_enabled: true,
        ..Default::default()
    };
    tokio::spawn(async move {
        let _ = grpc_server::run_server_with_security(server_engine, addr, security, None).await;
    });
    engine
}

/// Wait until the server accepts TCP connections.
async fn wait_for_port(port: u16) {
    for _ in 0..40 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("server on port {port} never came up");
}

#[tokio::test]
async fn grpc_e2e_auth_rejects_unauthenticated_client() {
    let port = pick_port();
    let _engine = spawn_server_with_auth(port, "prod-secret-key").await;
    wait_for_port(port).await;

    let endpoint = format!("http://127.0.0.1:{port}");
    let mut client = GrpcClient::connect(&endpoint).await.expect("connect");
    let err = client
        .register_namespace("default")
        .await
        .expect_err("unauthenticated RPC must be rejected");
    let msg = format!("{err}").to_lowercase();
    assert!(msg.contains("unauthenticated"), "got: {msg}");
}

#[tokio::test]
async fn grpc_e2e_auth_accepts_valid_key_end_to_end() {
    let port = pick_port();
    let _engine = spawn_server_with_auth(port, "prod-secret-key").await;
    wait_for_port(port).await;

    let endpoint = format!("http://127.0.0.1:{port}");

    // A wrong key is rejected by the interceptor.
    let mut bad = GrpcClient::connect_with_auth(&endpoint, "wrong-key")
        .await
        .expect("connect");
    assert!(bad.register_namespace("default").await.is_err());

    // The correct key passes the interceptor for both client and worker RPCs.
    let mut good = GrpcClient::connect_with_auth(&endpoint, "prod-secret-key")
        .await
        .expect("connect");
    good.register_namespace("default")
        .await
        .expect("authorized namespace registration");

    let handle = good
        .start_workflow(StartWorkflowOptions {
            workflow_id: "auth-wf-1".to_string(),
            workflow_type_id: 21,
            task_queue: "auth-queue".to_string(),
            total_steps: 1,
            input: vec![],
        })
        .await
        .expect("start workflow");
    assert!(handle.workflow_key > 0);

    // An authenticated worker completes the workflow over the network.
    let mut worker =
        GrpcWorker::connect_with_auth(&endpoint, "default", "auth-queue", Some("prod-secret-key"))
            .await
            .expect("worker connect");
    worker.register_workflow(
        21,
        Arc::new(|_| vec![WorkflowDecision::Complete(b"ok".to_vec())]),
    );
    let worker_handle = tokio::spawn(async move {
        let _ = worker.run().await;
    });

    let status = good
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete with authed worker");
    assert_eq!(status, WorkflowStatus::Completed);

    worker_handle.abort();
}

#[tokio::test]
async fn grpc_e2e_brute_force_is_rate_limited() {
    let port = pick_port();
    let _engine = spawn_server_with_auth(port, "prod-secret-key").await;
    wait_for_port(port).await;

    let endpoint = format!("http://127.0.0.1:{port}");
    let mut attacker = GrpcClient::connect_with_auth(&endpoint, "wrong-key")
        .await
        .expect("connect");

    // After exhausting the burst bucket, failures become ResourceExhausted.
    let mut throttled = false;
    for _ in 0..6 {
        match attacker.register_namespace("default").await {
            Ok(_) => panic!("wrong key must never be accepted"),
            Err(e) => {
                let msg = format!("{e}");
                if msg.contains("too many") {
                    throttled = true;
                    break;
                }
            }
        }
    }
    assert!(
        throttled,
        "brute force must be throttled after the burst bucket"
    );

    // A valid credential is unaffected by the attacker's throttling.
    let mut legit = GrpcClient::connect_with_auth(&endpoint, "prod-secret-key")
        .await
        .expect("connect");
    legit
        .register_namespace("default")
        .await
        .expect("valid key must still work while attacker is throttled");
}

// ─── Data-plane TLS ──────────────────────────────────────────────────────────

/// Spawn a TLS gRPC server (and optionally require an API key too).
async fn spawn_server_with_tls(
    port: u16,
    cert_pem: &str,
    key_pem: &str,
    api_key: Option<&str>,
) -> Arc<WorkflowEngine> {
    let engine = Arc::new(WorkflowEngine::new());
    let server_engine = engine.clone();
    let addr = format!("127.0.0.1:{port}").parse().expect("valid addr");
    let security = velocity_workflow_engine::grpc_auth::GrpcSecurityConfig {
        api_keys: api_key.map(|k| vec![k.to_string()]).unwrap_or_default(),
        ..Default::default()
    };
    let cert = cert_pem.to_string();
    let key = key_pem.to_string();
    tokio::spawn(async move {
        let tls = grpc_server::GrpcTlsConfig {
            cert_pem: cert,
            key_pem: key,
            client_ca_pem: None,
        };
        let _ =
            grpc_server::run_server_with_security(server_engine, addr, security, Some(tls)).await;
    });
    engine
}

#[tokio::test]
async fn grpc_e2e_tls_end_to_end() {
    // Self-signed cert for localhost + 127.0.0.1 (rcgen).
    let certified =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string()])
            .expect("generate self-signed cert");
    let cert_pem = certified.cert.pem();
    let key_pem = certified.key_pair.serialize_pem();

    let port = pick_port();
    let _engine = spawn_server_with_tls(port, &cert_pem, &key_pem, Some("tls-key")).await;
    wait_for_port(port).await;

    let endpoint = format!("https://localhost:{port}");

    // A plain (no-TLS) client cannot talk to the TLS endpoint.
    let mut plain = GrpcClient::connect_with_auth(format!("http://localhost:{port}"), "tls-key")
        .await
        .expect("tcp connect");
    assert!(
        plain.register_namespace("default").await.is_err(),
        "plaintext connection to a TLS server must fail"
    );

    // TLS client pinned to the self-signed CA, with auth, completes a workflow.
    let mut client = GrpcClient::connect_tls(&endpoint, &cert_pem, "default", Some("tls-key"))
        .await
        .expect("tls connect");
    client
        .register_namespace("default")
        .await
        .expect("authorized namespace registration over TLS");

    let handle = client
        .start_workflow(StartWorkflowOptions {
            workflow_id: "tls-wf-1".to_string(),
            workflow_type_id: 31,
            task_queue: "tls-queue".to_string(),
            total_steps: 1,
            input: vec![],
        })
        .await
        .expect("start workflow over TLS");
    assert!(handle.workflow_key > 0);

    let mut worker = GrpcWorker::connect_tls(
        &endpoint,
        "default",
        "tls-queue",
        Some(cert_pem.as_str()),
        Some("tls-key"),
    )
    .await
    .expect("worker tls connect");
    worker.register_workflow(
        31,
        Arc::new(|_| vec![WorkflowDecision::Complete(b"secure".to_vec())]),
    );
    let worker_handle = tokio::spawn(async move {
        let _ = worker.run().await;
    });

    let status = client
        .wait_for_completion(&handle.workflow_id, Duration::from_secs(15))
        .await
        .expect("workflow should complete over TLS");
    assert_eq!(status, WorkflowStatus::Completed);

    worker_handle.abort();
}
