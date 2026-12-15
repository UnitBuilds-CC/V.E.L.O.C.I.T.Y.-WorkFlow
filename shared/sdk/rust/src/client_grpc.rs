//! Networked gRPC client and worker for the VELOCITY-WorkFlow server.
//!
//! Enabled by the `grpc` feature. Unlike [`crate::client::VelocityClient`] (which
//! links the engine in-process), this module talks to a remote
//! `velocity-server --grpc-port` endpoint over tonic/HTTP2 using the generated
//! `velocity.v1` stubs re-exported by the engine crate.
//!
//! # Example
//!
//! ```rust,no_run
//! # #[cfg(feature = "grpc")]
//! # async fn example() -> Result<(), velocity_sdk::VelocityError> {
//! use velocity_sdk::client_grpc::{GrpcClient, StartWorkflowOptions};
//!
//! let mut client = GrpcClient::connect("http://127.0.0.1:7235").await?;
//! client.register_namespace("default").await?;
//! let handle = client.start_workflow(StartWorkflowOptions {
//!     workflow_id: "order-42".to_string(),
//!     workflow_type_id: 1,
//!     task_queue: "main".to_string(),
//!     total_steps: 4,
//!     input: vec![],
//! }).await?;
//! # Ok(()) }
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tonic::transport::Channel;
use velocity_workflow_engine::engine::WorkflowStatus;
use velocity_workflow_engine::grpc_server::velocity_proto as proto;
use velocity_workflow_engine::grpc_server::velocity_proto::workflow_service_client::WorkflowServiceClient;

use crate::errors::{self, VelocityError};

// ─── Authenticated transport ─────────────────────────────────────────────────

/// Channel wrapper that injects an `Authorization: Bearer <credential>` header
/// into every request, for servers with data-plane auth enabled (API keys or
/// JWT — the server tries the bearer token as an API key first, then as JWT).
#[derive(Clone)]
pub struct AuthedChannel {
    inner: Channel,
    header: Option<tonic::metadata::AsciiMetadataValue>,
}

impl AuthedChannel {
    fn new(channel: Channel, credential: Option<&str>) -> Result<Self, VelocityError> {
        let header = match credential {
            Some(cred) => Some(format!("Bearer {cred}").parse().map_err(|_| {
                VelocityError::new(
                    errors::ErrorKind::Internal,
                    "invalid auth credential".to_string(),
                )
            })?),
            None => None,
        };
        Ok(Self {
            inner: channel,
            header,
        })
    }
}

impl tower_service::Service<http::Request<tonic::body::BoxBody>> for AuthedChannel {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = tonic::transport::Error;
    type Future = <Channel as tower_service::Service<http::Request<tonic::body::BoxBody>>>::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        tower_service::Service::poll_ready(&mut self.inner, cx)
    }

    fn call(&mut self, mut req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        if let Some(value) = &self.header {
            if let Ok(v) = http::HeaderValue::from_str(value.to_str().unwrap_or("")) {
                req.headers_mut().insert(http::header::AUTHORIZATION, v);
            }
        }
        tower_service::Service::call(&mut self.inner, req)
    }
}

/// Establish a channel, optionally pinning TLS trust to a custom CA (PEM).
/// Without a CA, TLS endpoints rely on the system trust store; plain `http://`
/// endpoints ignore the CA.
async fn dial(endpoint: &str, ca_cert_pem: Option<&str>) -> Result<Channel, VelocityError> {
    let mut ep = Channel::from_shared(endpoint.to_string())
        .map_err(|e| VelocityError::new(errors::ErrorKind::Internal, e.to_string()))?;
    if let Some(ca) = ca_cert_pem {
        let cert = tonic::transport::Certificate::from_pem(ca.as_bytes());
        ep = ep
            .tls_config(tonic::transport::ClientTlsConfig::new().ca_certificate(cert))
            .map_err(|e| VelocityError::new(errors::ErrorKind::Internal, e.to_string()))?;
    }
    ep.connect()
        .await
        .map_err(|_| errors::connection_failed(endpoint))
}

// ─── Shared hashing ──────────────────────────────────────────────────────────

/// FNV-1a 64-bit hash — the canonical task-queue hash used by client and
/// worker so both address the same engine-side queue.
pub fn task_queue_hash(name: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn payload(data: Vec<u8>) -> proto::Payload {
    proto::Payload {
        data,
        encoding: 0,
        metadata: HashMap::new(),
    }
}

fn status_from_proto(status: i32) -> WorkflowStatus {
    match proto::WorkflowExecutionStatus::try_from(status) {
        Ok(proto::WorkflowExecutionStatus::Running) => WorkflowStatus::Running,
        Ok(proto::WorkflowExecutionStatus::Completed) => WorkflowStatus::Completed,
        Ok(proto::WorkflowExecutionStatus::Failed) => WorkflowStatus::Failed,
        Ok(proto::WorkflowExecutionStatus::Canceled) => WorkflowStatus::Canceled,
        Ok(proto::WorkflowExecutionStatus::Terminated) => WorkflowStatus::Terminated,
        Ok(proto::WorkflowExecutionStatus::ContinuedAsNew) => WorkflowStatus::ContinuedAsNew,
        Ok(proto::WorkflowExecutionStatus::TimedOut) => WorkflowStatus::TimedOut,
        _ => WorkflowStatus::Void,
    }
}

fn grpc_error(op: &str, e: tonic::Status) -> VelocityError {
    VelocityError::new(errors::ErrorKind::Internal, format!("{op}: {e}"))
        .with_detail("grpc_code", format!("{:?}", e.code()))
}

// ─── Client ──────────────────────────────────────────────────────────────────

/// Options for starting a workflow over gRPC.
#[derive(Debug, Clone)]
pub struct StartWorkflowOptions {
    /// External (string) workflow ID.
    pub workflow_id: String,
    /// Workflow type identifier.
    pub workflow_type_id: u64,
    /// Task queue name workers poll.
    pub task_queue: String,
    /// Number of execution steps for the workflow slab.
    pub total_steps: u32,
    /// Optional input payload.
    pub input: Vec<u8>,
}

/// Handle to a workflow started over gRPC.
#[derive(Debug, Clone)]
pub struct GrpcWorkflowHandle {
    /// External workflow ID.
    pub workflow_id: String,
    /// Engine-assigned opaque key.
    pub workflow_key: u64,
    /// Run ID for this execution attempt.
    pub run_id: String,
}

/// gRPC client for the `WorkflowService` of a remote Velocity server.
#[derive(Clone)]
pub struct GrpcClient {
    inner: WorkflowServiceClient<AuthedChannel>,
    namespace: String,
    identity: String,
}

impl GrpcClient {
    /// Connect to a Velocity gRPC endpoint (e.g. `"http://127.0.0.1:7235"`).
    pub async fn connect(endpoint: impl AsRef<str>) -> Result<Self, VelocityError> {
        Self::connect_with_namespace_and_auth(endpoint, "default", None).await
    }

    /// Connect with a specific namespace.
    pub async fn connect_with_namespace(
        endpoint: impl AsRef<str>,
        namespace: &str,
    ) -> Result<Self, VelocityError> {
        Self::connect_with_namespace_and_auth(endpoint, namespace, None).await
    }

    /// Connect presenting a bearer credential (API key or JWT) on every RPC,
    /// for servers with data-plane auth enabled.
    pub async fn connect_with_auth(
        endpoint: impl AsRef<str>,
        credential: &str,
    ) -> Result<Self, VelocityError> {
        Self::connect_with_namespace_and_auth(endpoint, "default", Some(credential)).await
    }

    /// Connect with a specific namespace and an optional bearer credential.
    pub async fn connect_with_namespace_and_auth(
        endpoint: impl AsRef<str>,
        namespace: &str,
        credential: Option<&str>,
    ) -> Result<Self, VelocityError> {
        let endpoint = endpoint.as_ref().to_string();
        let channel = dial(&endpoint, None).await?;
        let transport = AuthedChannel::new(channel, credential)?;
        Ok(Self {
            inner: WorkflowServiceClient::new(transport),
            namespace: namespace.to_string(),
            identity: format!("velocity-sdk-rust-{}", std::process::id()),
        })
    }

    /// Connect over TLS to an `https://` endpoint, pinning trust to the given
    /// CA certificate (PEM), with an optional bearer credential.
    pub async fn connect_tls(
        endpoint: impl AsRef<str>,
        ca_cert_pem: &str,
        namespace: &str,
        credential: Option<&str>,
    ) -> Result<Self, VelocityError> {
        let endpoint = endpoint.as_ref().to_string();
        let channel = dial(&endpoint, Some(ca_cert_pem)).await?;
        let transport = AuthedChannel::new(channel, credential)?;
        Ok(Self {
            inner: WorkflowServiceClient::new(transport),
            namespace: namespace.to_string(),
            identity: format!("velocity-sdk-rust-{}", std::process::id()),
        })
    }

    /// Namespace this client operates on.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Register a namespace (idempotent on the server side for the same name).
    pub async fn register_namespace(&mut self, name: &str) -> Result<u64, VelocityError> {
        let resp = self
            .inner
            .register_namespace(proto::RegisterNamespaceRequest {
                namespace: name.to_string(),
                ..Default::default()
            })
            .await
            .map_err(|e| grpc_error("register_namespace", e))?;
        Ok(resp.into_inner().namespace_id)
    }

    /// Start a new workflow execution.
    pub async fn start_workflow(
        &mut self,
        opts: StartWorkflowOptions,
    ) -> Result<GrpcWorkflowHandle, VelocityError> {
        let resp = self
            .inner
            .start_workflow_execution(proto::StartWorkflowExecutionRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: opts.workflow_id.clone(),
                    run_id: String::new(),
                }),
                workflow_type: Some(proto::WorkflowType {
                    name: opts.workflow_type_id.to_string(),
                    type_id: opts.workflow_type_id,
                }),
                task_queue: Some(proto::TaskQueue {
                    name: opts.task_queue.clone(),
                    hash: task_queue_hash(&opts.task_queue),
                    kind: 0,
                }),
                input: if opts.input.is_empty() {
                    None
                } else {
                    Some(payload(opts.input))
                },
                identity: self.identity.clone(),
                total_steps: opts.total_steps,
                ..Default::default()
            })
            .await
            .map_err(|e| grpc_error("start_workflow", e))?;
        let resp = resp.into_inner();
        let exec = resp.workflow_execution.unwrap_or_default();
        Ok(GrpcWorkflowHandle {
            workflow_id: exec.workflow_id,
            workflow_key: resp.workflow_key,
            run_id: exec.run_id,
        })
    }

    /// Deliver a signal to a running workflow.
    pub async fn signal_workflow(
        &mut self,
        workflow_id: &str,
        signal_name_id: u64,
        input: Vec<u8>,
    ) -> Result<(), VelocityError> {
        self.inner
            .signal_workflow_execution(proto::SignalWorkflowExecutionRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
                signal_name: String::new(),
                signal_name_id,
                input: if input.is_empty() {
                    None
                } else {
                    Some(payload(input))
                },
                identity: self.identity.clone(),
                ..Default::default()
            })
            .await
            .map_err(|e| grpc_error("signal_workflow", e))?;
        Ok(())
    }

    /// Fetch the current status of a workflow execution.
    pub async fn get_status(&mut self, workflow_id: &str) -> Result<WorkflowStatus, VelocityError> {
        let resp = self
            .inner
            .describe_workflow_execution(proto::DescribeWorkflowExecutionRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
            })
            .await
            .map_err(|e| grpc_error("describe_workflow", e))?;
        let status = resp
            .into_inner()
            .execution_info
            .map(|info| status_from_proto(info.status))
            .unwrap_or(WorkflowStatus::Void);
        Ok(status)
    }

    /// Block until the workflow reaches a terminal status or the timeout
    /// elapses. Returns the final status.
    pub async fn wait_for_completion(
        &mut self,
        workflow_id: &str,
        timeout: Duration,
    ) -> Result<WorkflowStatus, VelocityError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let status = self.get_status(workflow_id).await?;
            if !matches!(status, WorkflowStatus::Running | WorkflowStatus::Void) {
                return Ok(status);
            }
            if std::time::Instant::now() >= deadline {
                return Err(errors::timeout(
                    "wait_for_completion",
                    timeout.as_millis() as u64,
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Fetch the event history for a workflow execution.
    pub async fn get_history(
        &mut self,
        workflow_id: &str,
    ) -> Result<Vec<proto::HistoryEvent>, VelocityError> {
        let resp = self
            .inner
            .get_workflow_execution_history(proto::GetWorkflowExecutionHistoryRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
                ..Default::default()
            })
            .await
            .map_err(|e| grpc_error("get_history", e))?;
        Ok(resp
            .into_inner()
            .history
            .map(|h| h.events)
            .unwrap_or_default())
    }

    /// Run a query against a workflow's worker and wait for the answer.
    ///
    /// The server delivers the query in the workflow's next task; the worker's
    /// registered query handler answers it. Blocks up to the server-side query
    /// deadline (5s) and returns the raw result bytes.
    pub async fn query_workflow(
        &mut self,
        workflow_id: &str,
        query_name_id: u64,
        args: Vec<u8>,
    ) -> Result<Vec<u8>, VelocityError> {
        let resp = self
            .inner
            .query_workflow(proto::QueryWorkflowRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
                query: Some(proto::Query {
                    query_type: String::new(),
                    query_name_id,
                    query_args: if args.is_empty() {
                        None
                    } else {
                        Some(payload(args))
                    },
                    header: None,
                }),
            })
            .await
            .map_err(|e| grpc_error("query_workflow", e))?;
        Ok(resp
            .into_inner()
            .query_result
            .map(|p| p.data)
            .unwrap_or_default())
    }

    /// Deliver an update to a running workflow.
    ///
    /// The update is buffered on the workflow and a workflow task is
    /// scheduled so the worker observes it. Returns the accepted update ID.
    pub async fn update_workflow(
        &mut self,
        workflow_id: &str,
        update_name: &str,
        args: Vec<u8>,
    ) -> Result<String, VelocityError> {
        let resp = self
            .inner
            .update_workflow_execution(proto::UpdateWorkflowExecutionRequest {
                namespace: self.namespace.clone(),
                workflow_execution: Some(proto::WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    run_id: String::new(),
                }),
                update_id: format!("update-{}", workflow_id),
                update_name: update_name.to_string(),
                args: if args.is_empty() {
                    None
                } else {
                    Some(payload(args))
                },
                identity: self.identity.clone(),
                wait_policy: 1, // accepted
            })
            .await
            .map_err(|e| grpc_error("update_workflow", e))?;
        Ok(resp.into_inner().update_id)
    }
}

// ─── Worker ──────────────────────────────────────────────────────────────────

/// A workflow task received from the server.
#[derive(Debug, Clone)]
pub struct GrpcWorkflowTask {
    /// Opaque task token (used when responding).
    pub task_token: u64,
    /// Engine workflow key.
    pub workflow_key: u64,
    /// Workflow type identifier.
    pub workflow_type_id: u64,
    /// Current step index.
    pub step_index: u32,
    /// Attempt number.
    pub attempt: i32,
    /// Event type names from the workflow history (for deterministic replay).
    pub history_event_types: Vec<String>,
    /// Queries the server wants this workflow's worker to answer.
    pub queries: Vec<GrpcPendingQuery>,
}

/// A query delivered inside a workflow task.
#[derive(Debug, Clone)]
pub struct GrpcPendingQuery {
    /// Server-assigned query ID (echoed back with the answer).
    pub query_id: u64,
    /// Query name identifier.
    pub query_name_id: u64,
    /// Query arguments payload.
    pub args: Vec<u8>,
}

/// An activity task received from the server.
#[derive(Debug, Clone)]
pub struct GrpcActivityTask {
    /// Opaque task token.
    pub task_token: u64,
    /// Engine workflow key this activity belongs to.
    pub workflow_key: u64,
    /// Activity type identifier.
    pub activity_type_id: u64,
    /// Input payload.
    pub input: Vec<u8>,
    /// Step index assigned to this activity.
    pub step_index: u32,
    /// Attempt number.
    pub attempt: i32,
}

/// Commands a workflow handler can emit when driven by a workflow task.
#[derive(Debug, Clone)]
pub enum WorkflowDecision {
    /// Complete the workflow with a result payload.
    Complete(Vec<u8>),
    /// Fail the workflow with a reason.
    Fail(String),
    /// Schedule an activity on the same task queue.
    ScheduleActivity {
        activity_type_id: u64,
        input: Vec<u8>,
    },
    /// Start a timer that re-drives the workflow when it fires.
    StartTimer {
        timer_id: String,
        duration: Duration,
    },
    /// Start a child workflow. The parent is re-driven with a
    /// `ChildWorkflowCompleted` history event once the child finishes.
    StartChildWorkflow {
        workflow_id: String,
        workflow_type_id: u64,
        task_queue: String,
        total_steps: u32,
        input: Vec<u8>,
    },
    /// Complete the current run and start a fresh run with new input.
    ContinueAsNew { input: Vec<u8> },
}

/// Handler invoked for each workflow task. Returns the decisions to apply.
pub type WorkflowFn = Arc<dyn Fn(&GrpcWorkflowTask) -> Vec<WorkflowDecision> + Send + Sync>;

/// Handler invoked for each activity task. Returns the result or a failure reason.
pub type ActivityFn = Arc<dyn Fn(&GrpcActivityTask) -> Result<Vec<u8>, String> + Send + Sync>;

/// Handler invoked for each query delivered in a workflow task.
pub type QueryFn = Arc<dyn Fn(&GrpcPendingQuery) -> Vec<u8> + Send + Sync>;

/// Networked worker that polls workflow and activity task queues over gRPC.
pub struct GrpcWorker {
    client: WorkflowServiceClient<AuthedChannel>,
    namespace: String,
    identity: String,
    task_queue: String,
    tq_hash: u64,
    long_poll_ms: i64,
    workflows: HashMap<u64, WorkflowFn>,
    activities: HashMap<u64, ActivityFn>,
    queries: HashMap<u64, QueryFn>,
    shutdown: Arc<AtomicBool>,
}

impl GrpcWorker {
    /// Connect a worker to a Velocity gRPC endpoint.
    pub async fn connect(
        endpoint: impl AsRef<str>,
        namespace: &str,
        task_queue: &str,
    ) -> Result<Self, VelocityError> {
        Self::connect_with_auth(endpoint, namespace, task_queue, None).await
    }

    /// Connect a worker presenting a bearer credential (API key or JWT) on
    /// every RPC, for servers with data-plane auth enabled.
    pub async fn connect_with_auth(
        endpoint: impl AsRef<str>,
        namespace: &str,
        task_queue: &str,
        credential: Option<&str>,
    ) -> Result<Self, VelocityError> {
        Self::connect_tls(endpoint, namespace, task_queue, None, credential).await
    }

    /// Connect a worker over TLS to an `https://` endpoint, pinning trust to
    /// the given CA certificate (PEM), with an optional bearer credential.
    pub async fn connect_tls(
        endpoint: impl AsRef<str>,
        namespace: &str,
        task_queue: &str,
        ca_cert_pem: Option<&str>,
        credential: Option<&str>,
    ) -> Result<Self, VelocityError> {
        let endpoint = endpoint.as_ref().to_string();
        let channel = dial(&endpoint, ca_cert_pem).await?;
        let transport = AuthedChannel::new(channel, credential)?;
        Ok(Self {
            client: WorkflowServiceClient::new(transport),
            namespace: namespace.to_string(),
            identity: format!("velocity-sdk-rust-worker-{}", std::process::id()),
            task_queue: task_queue.to_string(),
            tq_hash: task_queue_hash(task_queue),
            long_poll_ms: 200,
            workflows: HashMap::new(),
            activities: HashMap::new(),
            queries: HashMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Register a workflow handler for a workflow type ID.
    pub fn register_workflow(&mut self, type_id: u64, f: WorkflowFn) {
        self.workflows.insert(type_id, f);
    }

    /// Register an activity handler for an activity type ID.
    pub fn register_activity(&mut self, type_id: u64, f: ActivityFn) {
        self.activities.insert(type_id, f);
    }

    /// Register a query handler for a query name ID.
    pub fn register_query(&mut self, query_name_id: u64, f: QueryFn) {
        self.queries.insert(query_name_id, f);
    }

    /// Request a graceful stop of the run loops.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Whether a stop has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// Run the workflow and activity poll loops until `shutdown()` is called.
    pub async fn run(self) -> Result<(), VelocityError> {
        let wf_client = self.client.clone();
        let wf_ns = self.namespace.clone();
        let wf_identity = self.identity.clone();
        let wf_queue = self.task_queue.clone();
        let wf_hash = self.tq_hash;
        let wf_long_poll = self.long_poll_ms;
        let workflows = self.workflows.clone();
        let wf_queries = self.queries.clone();
        let wf_shutdown = Arc::clone(&self.shutdown);

        let act_client = self.client.clone();
        let act_ns = self.namespace.clone();
        let act_identity = self.identity.clone();
        let act_queue = self.task_queue.clone();
        let act_hash = self.tq_hash;
        let act_long_poll = self.long_poll_ms;
        let activities = self.activities.clone();
        let act_shutdown = Arc::clone(&self.shutdown);

        let wf_handle = tokio::spawn(async move {
            let mut client = wf_client;
            while !wf_shutdown.load(Ordering::SeqCst) {
                let poll = proto::PollWorkflowTaskQueueRequest {
                    namespace: wf_ns.clone(),
                    task_queue: Some(proto::TaskQueue {
                        name: wf_queue.clone(),
                        hash: wf_hash,
                        kind: 0,
                    }),
                    identity: wf_identity.clone(),
                    build_id: String::new(),
                    long_poll_timeout_ms: wf_long_poll,
                };
                let resp = match client.poll_workflow_task_queue(poll).await {
                    Ok(r) => r.into_inner(),
                    Err(_) => continue,
                };
                if resp.task_token == 0 {
                    continue;
                }
                let workflow_type_id = resp.workflow_type.as_ref().map(|t| t.type_id).unwrap_or(0);
                let task = GrpcWorkflowTask {
                    task_token: resp.task_token,
                    workflow_key: resp.workflow_key,
                    workflow_type_id,
                    step_index: resp.step_index,
                    attempt: resp.attempt,
                    history_event_types: resp
                        .history
                        .map(|h| h.events.into_iter().map(|e| e.event_type).collect())
                        .unwrap_or_default(),
                    queries: resp
                        .pending_queries
                        .into_iter()
                        .map(|q| GrpcPendingQuery {
                            query_id: q.query_id,
                            query_name_id: q.query_name_id,
                            args: q.query_args.map(|p| p.data).unwrap_or_default(),
                        })
                        .collect(),
                };
                let Some(handler) = workflows.get(&workflow_type_id) else {
                    // No handler registered for this type — fail the task loudly.
                    let _ = client
                        .respond_workflow_task_completed(proto::RespondWorkflowTaskCompletedRequest {
                            task_token: resp.task_token,
                            identity: wf_identity.clone(),
                            commands: vec![proto::Command {
                                attributes: Some(proto::command::Attributes::FailWorkflow(
                                    proto::FailWorkflowCommandAttributes {
                                        failure: Some(payload(
                                            format!("no handler for workflow type {workflow_type_id}")
                                                .into_bytes(),
                                        )),
                                    },
                                )),
                            }],
                            query_results: HashMap::new(),
                            namespace: wf_ns.clone(),
                        })
                        .await;
                    continue;
                };
                let decisions = handler(&task);
                // Answer any queries delivered with this task.
                let mut query_results = HashMap::new();
                for q in &task.queries {
                    if let Some(qh) = wf_queries.get(&q.query_name_id) {
                        query_results.insert(q.query_id.to_string(), payload(qh(q)));
                    }
                }
                let commands = decisions
                    .into_iter()
                    .map(|d| match d {
                        WorkflowDecision::Complete(result) => proto::Command {
                            attributes: Some(proto::command::Attributes::CompleteWorkflow(
                                proto::CompleteWorkflowCommandAttributes {
                                    result: Some(payload(result)),
                                },
                            )),
                        },
                        WorkflowDecision::Fail(reason) => proto::Command {
                            attributes: Some(proto::command::Attributes::FailWorkflow(
                                proto::FailWorkflowCommandAttributes {
                                    failure: Some(payload(reason.into_bytes())),
                                },
                            )),
                        },
                        WorkflowDecision::ScheduleActivity {
                            activity_type_id,
                            input,
                        } => proto::Command {
                            attributes: Some(proto::command::Attributes::ScheduleActivity(
                                proto::ScheduleActivityCommandAttributes {
                                    activity_type: Some(proto::ActivityType {
                                        name: activity_type_id.to_string(),
                                        type_id: activity_type_id,
                                    }),
                                    activity_id: activity_type_id.to_string(),
                                    task_queue: None,
                                    input: Some(payload(input)),
                                    schedule_to_close_timeout: None,
                                    schedule_to_start_timeout: None,
                                    start_to_close_timeout: None,
                                    heartbeat_timeout: None,
                                    retry_policy: None,
                                },
                            )),
                        },
                        WorkflowDecision::StartTimer { timer_id, duration } => proto::Command {
                            attributes: Some(proto::command::Attributes::StartTimer(
                                proto::StartTimerCommandAttributes {
                                    timer_id,
                                    start_to_fire_timeout: Some(prost_types::Duration {
                                        seconds: duration.as_secs() as i64,
                                        nanos: duration.subsec_nanos() as i32,
                                    }),
                                },
                            )),
                        },
                        WorkflowDecision::StartChildWorkflow {
                            workflow_id,
                            workflow_type_id,
                            task_queue,
                            total_steps,
                            input,
                        } => proto::Command {
                            attributes: Some(proto::command::Attributes::StartChildWorkflow(
                                proto::StartChildWorkflowCommandAttributes {
                                    namespace: wf_ns.clone(),
                                    workflow_id: Some(proto::WorkflowExecution {
                                        workflow_id,
                                        run_id: String::new(),
                                    }),
                                    workflow_type: Some(proto::WorkflowType {
                                        name: workflow_type_id.to_string(),
                                        type_id: workflow_type_id,
                                    }),
                                    task_queue: Some(proto::TaskQueue {
                                        name: task_queue.clone(),
                                        hash: task_queue_hash(&task_queue),
                                        kind: 0,
                                    }),
                                    input: if input.is_empty() {
                                        None
                                    } else {
                                        Some(payload(input))
                                    },
                                    workflow_execution_timeout: None,
                                    workflow_run_timeout: None,
                                    workflow_task_timeout: None,
                                    parent_close_policy: 0,
                                    total_steps,
                                },
                            )),
                        },
                        WorkflowDecision::ContinueAsNew { input } => proto::Command {
                            attributes: Some(proto::command::Attributes::ContinueAsNew(
                                proto::ContinueAsNewCommandAttributes {
                                    workflow_type: None,
                                    task_queue: None,
                                    input: if input.is_empty() {
                                        None
                                    } else {
                                        Some(payload(input))
                                    },
                                    workflow_run_timeout: None,
                                    workflow_task_timeout: None,
                                },
                            )),
                        },
                    })
                    .collect();
                let _ = client
                    .respond_workflow_task_completed(proto::RespondWorkflowTaskCompletedRequest {
                        task_token: resp.task_token,
                        identity: wf_identity.clone(),
                        commands,
                        query_results,
                        namespace: wf_ns.clone(),
                    })
                    .await;
            }
        });

        let act_handle = tokio::spawn(async move {
            let mut client = act_client;
            while !act_shutdown.load(Ordering::SeqCst) {
                let poll = proto::PollActivityTaskQueueRequest {
                    namespace: act_ns.clone(),
                    task_queue: Some(proto::TaskQueue {
                        name: act_queue.clone(),
                        hash: act_hash,
                        kind: 0,
                    }),
                    identity: act_identity.clone(),
                    build_id: String::new(),
                    long_poll_timeout_ms: act_long_poll,
                };
                let resp = match client.poll_activity_task_queue(poll).await {
                    Ok(r) => r.into_inner(),
                    Err(_) => continue,
                };
                if resp.task_token == 0 {
                    continue;
                }
                let activity_type_id = resp.activity_type.as_ref().map(|t| t.type_id).unwrap_or(0);
                let task = GrpcActivityTask {
                    task_token: resp.task_token,
                    workflow_key: resp.workflow_key,
                    activity_type_id,
                    input: resp.input.map(|p| p.data).unwrap_or_default(),
                    step_index: resp.step_index,
                    attempt: resp.attempt,
                };
                let outcome = match activities.get(&activity_type_id) {
                    Some(handler) => handler(&task),
                    None => Err(format!("no handler for activity type {activity_type_id}")),
                };
                match outcome {
                    Ok(result) => {
                        let _ = client
                            .respond_activity_task_completed(
                                proto::RespondActivityTaskCompletedRequest {
                                    task_token: resp.task_token,
                                    result: Some(payload(result)),
                                    identity: act_identity.clone(),
                                    namespace: act_ns.clone(),
                                    workflow_key: resp.workflow_key,
                                    step_index: resp.step_index,
                                },
                            )
                            .await;
                    }
                    Err(reason) => {
                        let _ = client
                            .respond_activity_task_failed(proto::RespondActivityTaskFailedRequest {
                                task_token: resp.task_token,
                                failure: Some(payload(reason.into_bytes())),
                                identity: act_identity.clone(),
                                namespace: act_ns.clone(),
                                workflow_key: resp.workflow_key,
                                step_index: resp.step_index,
                            })
                            .await;
                    }
                }
            }
        });

        let (wf_res, act_res) = tokio::join!(wf_handle, act_handle);
        let _ = wf_res;
        let _ = act_res;
        Ok(())
    }
}
