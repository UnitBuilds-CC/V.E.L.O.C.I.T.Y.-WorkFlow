//! # VELOCITY-WorkFlow Rust SDK
//!
//! Native Rust client for the VELOCITY-WorkFlow engine.
//! Unlike the gRPC-based SDKs (Python, Go, TypeScript, Java), this SDK links
//! directly against `velocity-workflow-engine` as a library — zero network overhead.
//!
//! ## Quick start
//!
//! ```rust,no_run
//! use velocity_sdk::{VelocityClient, WorkflowStatus};
//!
//! let mut client = VelocityClient::new();
//! let key = client.start_workflow(42, 1, 99, 5);
//! client.complete_step(key, 0, b"ok".to_vec());
//! assert_eq!(client.get_status(key), WorkflowStatus::Running);
//! client.destroy();
//! ```

pub mod auto_apply;
pub mod client;
pub mod codec;
pub mod errors;
pub mod interceptors;
pub mod migrate;
pub mod retry;
pub mod testing;
pub mod update;
pub mod worker;

#[cfg(feature = "grpc")]
pub mod client_grpc;

#[cfg(test)]
mod tests;

// ─── Re-exports ──────────────────────────────────────────────────────────────

pub use auto_apply::{
    activity_count, clear_registries, create_workflow, get_activity, register_activity,
    register_workflow, registered_activity_names, registered_workflow_types, workflow_count,
    ActivityHandler, ActivityHandlerContext, WorkflowHandler, WorkflowHandlerContext,
    WorkflowHandlerInstance,
};
pub use client::{VelocityClient, WorkflowDescription, WorkflowHandle};
pub use codec::{BinaryCodec, CodecChain, CodecError, JsonCodec, NullCodec, PayloadCodec};
pub use errors::{ErrorKind, VelocityError};
pub use interceptors::{
    ActivityInterceptor, InterceptorChain, LoggingInterceptor, MetricsInterceptor,
    WorkflowInterceptor,
};
pub use migrate::{detect_framework, migrate_file, scan_rust_files, DetectionResult, FileResult};
pub use retry::{execute_with_retry, execute_with_retry_if, RetryPolicy, RetryPolicyBuilder};
pub use testing::{MockClient, TestWorkflowEnvironment};
pub use update::{UpdateClient, UpdateRequest, UpdateResult, UpdateStatus, UpdateWaitPolicy};
pub use worker::{Worker, WorkerOptions, WorkerStats, WorkerStatsSnapshot};

#[cfg(feature = "grpc")]
pub use client_grpc::{
    task_queue_hash, ActivityFn, GrpcActivityTask, GrpcClient, GrpcWorker, GrpcWorkflowHandle,
    GrpcWorkflowTask, StartWorkflowOptions, WorkflowDecision, WorkflowFn,
};

/// Re-export the engine's WorkflowStatus so consumers don't need a direct dep.
pub use velocity_workflow_engine::WorkflowStatus;

/// Crate version, kept in sync with Cargo.toml.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
