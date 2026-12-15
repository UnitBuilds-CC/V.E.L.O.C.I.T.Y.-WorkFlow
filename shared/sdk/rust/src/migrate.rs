//! Velocity Rust Migration Tool
//!
//! Scans a Rust codebase for Temporal, Restate, or DBOS workflow patterns
//! and converts them to Velocity Rust SDK workflows.
//!
//! Usage:
//!   cargo run --bin velocity-migrate -- --src ./my_project --from temporal
//!   cargo run --bin velocity-migrate -- --detect ./my_project

use std::fs;
use std::path::{Path, PathBuf};

/// A migration pattern with source regex and target replacement.
pub struct MigrationPattern {
    pub _name: &'static str,
    pub source_pattern: &'static str, // simple string match (regex crate optional)
    pub target_template: &'static str,
    pub _source_framework: &'static str,
}

// ─── Temporal → Velocity Patterns ──────────────────────────────────────────

fn temporal_patterns() -> Vec<MigrationPattern> {
    vec![
        // Dependency/import replacements
        MigrationPattern {
            _name: "temporal-dep-tokio",
            source_pattern: "temporal-client",
            target_template: "velocity-sdk",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-use-workflow",
            source_pattern: "use temporal_client::",
            target_template: "use velocity_sdk::",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-use-worker",
            source_pattern: "use temporal_worker::",
            target_template: "use velocity_sdk::worker::",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-use-activity",
            source_pattern: "use temporal_sdk::activity",
            target_template: "use velocity_sdk::activity",
            _source_framework: "temporal",
        },
        // Function signature replacements
        MigrationPattern {
            _name: "temporal-workflow-fn",
            source_pattern: "async fn workflow_fn",
            target_template: "async fn workflow_fn",
            _source_framework: "temporal",
        },
        // Method call replacements
        MigrationPattern {
            _name: "temporal-execute-activity",
            source_pattern: "ctx.execute_activity(",
            target_template: "ctx.execute_activity(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-sleep",
            source_pattern: "tokio::time::sleep(",
            target_template: "ctx.sleep(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-signal",
            source_pattern: "ctx.make_signal_channel(",
            target_template: "ctx.signal_channel(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-side-effect",
            source_pattern: "ctx.side_effect(",
            target_template: "ctx.side_effect(",
            _source_framework: "temporal",
        },
        // Worker/Client
        MigrationPattern {
            _name: "temporal-client-new",
            source_pattern: "Client::new(",
            target_template: "VelocityClient::new(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-worker-new",
            source_pattern: "Worker::new(",
            target_template: "VelocityWorker::new(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-register-workflow",
            source_pattern: "worker.register_workflow(",
            target_template: "worker.register_workflow(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-register-activity",
            source_pattern: "worker.register_activity(",
            target_template: "worker.register_activity(",
            _source_framework: "temporal",
        },
        // Search attributes
        MigrationPattern {
            _name: "temporal-search-attributes",
            source_pattern: "workflow::search_attributes(",
            target_template: "ctx.search_attributes(",
            _source_framework: "temporal",
        },
        // Memo
        MigrationPattern {
            _name: "temporal-memo",
            source_pattern: "workflow::memo(",
            target_template: "ctx.memo(",
            _source_framework: "temporal",
        },
        // Update handler
        MigrationPattern {
            _name: "temporal-update-handler",
            source_pattern: "#[temporal::update]",
            target_template: "#[velocity::update]",
            _source_framework: "temporal",
        },
        // Continue-as-new
        MigrationPattern {
            _name: "temporal-continue-as-new",
            source_pattern: "workflow::continue_as_new(",
            target_template: "ctx.continue_as_new(",
            _source_framework: "temporal",
        },
        // ─── Child Workflow Patterns ─────────────────────────────────────────────
        MigrationPattern {
            _name: "temporal-execute-child-workflow",
            source_pattern: "workflow::execute_child_workflow(",
            target_template: "ctx.execute_child_workflow(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-child-workflow-options",
            source_pattern: "ChildWorkflowOptions::new(",
            target_template: "ChildWorkflowOptions::new(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-child-workflow-future",
            source_pattern: "ChildWorkflowFuture<",
            target_template: "ChildWorkflowFuture<",
            _source_framework: "temporal",
        },
        // ─── Activity Options Patterns ───────────────────────────────────────────
        MigrationPattern {
            _name: "temporal-activity-options",
            source_pattern: "ActivityOptions::new(",
            target_template: "ActivityOptions::new(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-execute-local-activity",
            source_pattern: "workflow::execute_local_activity(",
            target_template: "ctx.execute_local_activity(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-local-activity-options",
            source_pattern: "LocalActivityOptions::new(",
            target_template: "LocalActivityOptions::new(",
            _source_framework: "temporal",
        },
        // ─── Coroutine & Concurrency Patterns ────────────────────────────────────
        MigrationPattern {
            _name: "temporal-tokio-spawn",
            source_pattern: "tokio::spawn(",
            target_template: "ctx.spawn(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-workflow-await",
            source_pattern: "workflow::await(",
            target_template: "ctx.await(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-workflow-await-with-timeout",
            source_pattern: "workflow::await_with_timeout(",
            target_template: "ctx.await_with_timeout(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-future",
            source_pattern: "Future<",
            target_template: "Future<",
            _source_framework: "temporal",
        },
        // ─── Relay/Nexus Operation Patterns ──────────────────────────────────────
        MigrationPattern {
            _name: "temporal-new-nexus-client",
            source_pattern: "workflow::new_nexus_client(",
            target_template: "ctx.new_relay_client(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-nexus-execute-operation",
            source_pattern: "nexus_client.execute_operation(",
            target_template: "relay_client.execute(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-nexus-operation-options",
            source_pattern: "NexusOperationOptions::new(",
            target_template: "RelayOperationOptions::new(",
            _source_framework: "temporal",
        },
        // ─── Activity Context Patterns ───────────────────────────────────────────
        MigrationPattern {
            _name: "temporal-activity-get-info",
            source_pattern: "activity::info(",
            target_template: "ctx.info(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-activity-record-heartbeat",
            source_pattern: "activity::heartbeat(",
            target_template: "ctx.heartbeat(",
            _source_framework: "temporal",
        },
        // ─── Workflow Context Patterns ───────────────────────────────────────────
        MigrationPattern {
            _name: "temporal-workflow-get-info",
            source_pattern: "workflow::info(",
            target_template: "ctx.workflow_info(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-workflow-get-logger",
            source_pattern: "workflow::logger(",
            target_template: "ctx.logger(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-workflow-with-cancel",
            source_pattern: "workflow::with_cancel(",
            target_template: "ctx.with_cancel(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-signal-external-workflow",
            source_pattern: "workflow::signal_external_workflow(",
            target_template: "ctx.signal_external_workflow(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-workflow-get-version",
            source_pattern: "workflow::get_version(",
            target_template: "ctx.get_version(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-upsert-search-attributes",
            source_pattern: "workflow::upsert_search_attributes(",
            target_template: "ctx.upsert_search_attributes(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-upsert-memo",
            source_pattern: "workflow::upsert_memo(",
            target_template: "ctx.upsert_memo(",
            _source_framework: "temporal",
        },
        // ─── Error Handling Patterns ─────────────────────────────────────────────
        MigrationPattern {
            _name: "temporal-new-application-error",
            source_pattern: "ApplicationError::new(",
            target_template: "VelocityApplicationError::new(",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-canceled-error",
            source_pattern: "CanceledError",
            target_template: "VelocityCanceledError",
            _source_framework: "temporal",
        },
        MigrationPattern {
            _name: "temporal-import-nexus-package",
            source_pattern: "use temporal_nexus::",
            target_template: "use velocity_sdk::relay::",
            _source_framework: "temporal",
        },
    ]
}

// ─── Restate → Velocity Patterns ───────────────────────────────────────────

fn restate_patterns() -> Vec<MigrationPattern> {
    vec![
        MigrationPattern {
            _name: "restate-dep",
            source_pattern: "restate-sdk",
            target_template: "velocity-sdk",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-use",
            source_pattern: "use restate_sdk::",
            target_template: "use velocity_sdk::",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-ctx-run",
            source_pattern: "ctx.run(",
            target_template: "ctx.execute_activity(",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-ctx-sleep",
            source_pattern: "ctx.sleep(",
            target_template: "ctx.sleep(",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-ctx-get",
            source_pattern: "ctx.get::<",
            target_template: "ctx.get_state::<",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-ctx-set",
            source_pattern: "ctx.set(",
            target_template: "ctx.set_state(",
            _source_framework: "restate",
        },
        MigrationPattern {
            _name: "restate-service-handler",
            source_pattern: "#[restate::handler]",
            target_template: "#[velocity::workflow]",
            _source_framework: "restate",
        },
        // Idempotency key
        MigrationPattern {
            _name: "restate-idempotency-key",
            source_pattern: "ctx.idempotency_key()",
            target_template: "ctx.idempotency_key()",
            _source_framework: "restate",
        },
        // Service client
        MigrationPattern {
            _name: "restate-service-client",
            source_pattern: "restate::Client::new(",
            target_template: "velocity_sdk::Client::new(",
            _source_framework: "restate",
        },
    ]
}

// ─── DBOS → Velocity Patterns ──────────────────────────────────────────────

fn dbos_patterns() -> Vec<MigrationPattern> {
    vec![
        MigrationPattern {
            _name: "dbos-dep",
            source_pattern: "dbos-sdk",
            target_template: "velocity-sdk",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-use",
            source_pattern: "use dbos::",
            target_template: "use velocity_sdk::",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-workflow-attr",
            source_pattern: "#[dbos::workflow]",
            target_template: "#[velocity::workflow]",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-transaction-attr",
            source_pattern: "#[dbos::transaction]",
            target_template: "#[velocity::activity]",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-sleep",
            source_pattern: "dbos::sleep(",
            target_template: "ctx.sleep(",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-recv",
            source_pattern: "dbos::recv(",
            target_template: "ctx.recv(",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-set-event",
            source_pattern: "dbos::set_event(",
            target_template: "ctx.set_event(",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-get-event",
            source_pattern: "dbos::get_event(",
            target_template: "ctx.get_event(",
            _source_framework: "dbos",
        },
        // Queue operations
        MigrationPattern {
            _name: "dbos-queue-enqueue",
            source_pattern: "dbos::enqueue(",
            target_template: "ctx.enqueue(",
            _source_framework: "dbos",
        },
        MigrationPattern {
            _name: "dbos-queue-dequeue",
            source_pattern: "dbos::dequeue(",
            target_template: "ctx.dequeue(",
            _source_framework: "dbos",
        },
        // HTTP handler
        MigrationPattern {
            _name: "dbos-http-handler",
            source_pattern: "#[dbos::http_handler]",
            target_template: "#[velocity::http_handler]",
            _source_framework: "dbos",
        },
    ]
}

// ─── Inter-Flavor Migration Patterns (Server ↔ Binary ↔ Embedded) ────────────

pub fn inter_flavor_patterns(source: &str, target: &str) -> Vec<MigrationPattern> {
    let key = format!("{}→{}", source, target);
    match key.as_str() {
        "server→binary" => vec![
            MigrationPattern {
                _name: "s2b-import",
                source_pattern: "use velocity_sdk::",
                target_template: "use velocity_sdk::binary::",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-execute-activity",
                source_pattern: "ctx.execute_activity(",
                target_template: "ctx.invoke(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-child-workflow",
                source_pattern: "ctx.execute_child_workflow(",
                target_template: "ctx.invoke(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-get-signal",
                source_pattern: "ctx.get_signal_channel(",
                target_template: "ctx.promise(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-wait-signal",
                source_pattern: "ctx.wait_for_signal(",
                target_template: "ctx.await_condition(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-set-state",
                source_pattern: "ctx.set_state(",
                target_template: "ctx.set(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-get-state",
                source_pattern: "ctx.get_state(",
                target_template: "ctx.get(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2b-relay-client",
                source_pattern: "ctx.new_relay_client(",
                target_template: "ctx.new_service_client(",
                _source_framework: "server",
            },
        ],
        "server→embedded" => vec![
            MigrationPattern {
                _name: "s2e-import",
                source_pattern: "use velocity_sdk::",
                target_template: "use velocity_sdk::embedded::",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2e-execute-activity",
                source_pattern: "ctx.execute_activity(",
                target_template: "ctx.invoke(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2e-child-workflow",
                source_pattern: "ctx.execute_child_workflow(",
                target_template: "ctx.start_child_workflow(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2e-get-signal",
                source_pattern: "ctx.get_signal_channel(",
                target_template: "ctx.await_signal(",
                _source_framework: "server",
            },
            MigrationPattern {
                _name: "s2e-relay-client",
                source_pattern: "ctx.new_relay_client(",
                target_template: "ctx.new_client(",
                _source_framework: "server",
            },
        ],
        "binary→server" => vec![
            MigrationPattern {
                _name: "b2s-import",
                source_pattern: "use velocity_sdk::binary::",
                target_template: "use velocity_sdk::",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2s-invoke",
                source_pattern: "ctx.invoke(",
                target_template: "ctx.execute_activity(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2s-promise",
                source_pattern: "ctx.promise(",
                target_template: "ctx.get_signal_channel(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2s-set",
                source_pattern: "ctx.set(",
                target_template: "ctx.set_state(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2s-get",
                source_pattern: "ctx.get(",
                target_template: "ctx.get_state(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2s-service-client",
                source_pattern: "ctx.new_service_client(",
                target_template: "ctx.new_relay_client(",
                _source_framework: "binary",
            },
        ],
        "binary→embedded" => vec![
            MigrationPattern {
                _name: "b2e-import",
                source_pattern: "use velocity_sdk::binary::",
                target_template: "use velocity_sdk::embedded::",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2e-promise",
                source_pattern: "ctx.promise(",
                target_template: "ctx.await_signal(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2e-set",
                source_pattern: "ctx.set(",
                target_template: "ctx.set_state(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2e-get",
                source_pattern: "ctx.get(",
                target_template: "ctx.get_state(",
                _source_framework: "binary",
            },
            MigrationPattern {
                _name: "b2e-service-client",
                source_pattern: "ctx.new_service_client(",
                target_template: "ctx.new_client(",
                _source_framework: "binary",
            },
        ],
        "embedded→server" => vec![
            MigrationPattern {
                _name: "e2s-import",
                source_pattern: "use velocity_sdk::embedded::",
                target_template: "use velocity_sdk::",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2s-await-signal",
                source_pattern: "ctx.await_signal(",
                target_template: "ctx.get_signal_channel(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2s-child-wf",
                source_pattern: "ctx.start_child_workflow(",
                target_template: "ctx.execute_child_workflow(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2s-client",
                source_pattern: "ctx.new_client(",
                target_template: "ctx.new_relay_client(",
                _source_framework: "embedded",
            },
        ],
        "embedded→binary" => vec![
            MigrationPattern {
                _name: "e2b-import",
                source_pattern: "use velocity_sdk::embedded::",
                target_template: "use velocity_sdk::binary::",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2b-await-signal",
                source_pattern: "ctx.await_signal(",
                target_template: "ctx.promise(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2b-set-state",
                source_pattern: "ctx.set_state(",
                target_template: "ctx.set(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2b-get-state",
                source_pattern: "ctx.get_state(",
                target_template: "ctx.get(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2b-child-wf",
                source_pattern: "ctx.start_child_workflow(",
                target_template: "ctx.invoke(",
                _source_framework: "embedded",
            },
            MigrationPattern {
                _name: "e2b-client",
                source_pattern: "ctx.new_client(",
                target_template: "ctx.new_service_client(",
                _source_framework: "embedded",
            },
        ],
        _ => vec![],
    }
}

// ─── Framework Detection ─────────────────────────────────────────────────────

pub struct DetectionResult {
    pub framework: String,
    pub confidence: f64,
    pub evidence: Vec<String>,
}

pub fn detect_framework(content: &str) -> DetectionResult {
    let mut scores: Vec<(&str, i32, Vec<String>)> = vec![
        ("temporal", 0, vec![]),
        ("restate", 0, vec![]),
        ("dbos", 0, vec![]),
        ("server", 0, vec![]),
        ("binary", 0, vec![]),
        ("embedded", 0, vec![]),
    ];

    // Temporal checks
    if content.contains("temporal-client") || content.contains("temporal_client") {
        scores[0].1 += 3;
        scores[0].2.push("Temporal SDK dependency".into());
    }
    if content.contains("temporal_sdk") {
        scores[0].1 += 2;
        scores[0].2.push("temporal_sdk import".into());
    }
    if content.contains("ctx.execute_activity") {
        scores[0].1 += 1;
        scores[0].2.push("execute_activity call".into());
    }
    if content.contains("workflow::search_attributes")
        || content.contains("workflow::continue_as_new")
    {
        scores[0].1 += 1;
        scores[0].2.push("Temporal advanced workflow API".into());
    }
    if content.contains("#[temporal::update]") {
        scores[0].1 += 1;
        scores[0].2.push("Temporal update handler".into());
    }

    // Restate checks
    if content.contains("restate-sdk") || content.contains("restate_sdk") {
        scores[1].1 += 3;
        scores[1].2.push("Restate SDK dependency".into());
    }
    if content.contains("#[restate::") {
        scores[1].1 += 2;
        scores[1].2.push("Restate attribute".into());
    }
    if content.contains("ctx.run(") {
        scores[1].1 += 1;
        scores[1].2.push("ctx.run() call".into());
    }
    if content.contains("ctx.idempotency_key") || content.contains("restate::Client") {
        scores[1].1 += 1;
        scores[1].2.push("Restate idempotency/client".into());
    }

    // DBOS checks
    if content.contains("dbos-sdk") || content.contains("use dbos::") {
        scores[2].1 += 3;
        scores[2].2.push("DBOS SDK dependency".into());
    }
    if content.contains("#[dbos::") {
        scores[2].1 += 2;
        scores[2].2.push("DBOS attribute".into());
    }
    if content.contains("dbos::sleep") {
        scores[2].1 += 1;
        scores[2].2.push("dbos::sleep call".into());
    }
    if content.contains("dbos::enqueue") || content.contains("#[dbos::http_handler]") {
        scores[2].1 += 1;
        scores[2].2.push("DBOS queue/HTTP handler".into());
    }

    // Velocity Server checks
    if (content.contains("use velocity_sdk::")
        && !content.contains("velocity_sdk::binary")
        && !content.contains("velocity_sdk::embedded"))
        || content.contains("velocity-workflow-sdk")
    {
        scores[3].1 += 3;
        scores[3].2.push("Velocity Server SDK dependency".into());
    }
    if content.contains("ctx.execute_activity(") {
        scores[3].1 += 1;
        scores[3].2.push("ctx.execute_activity() call".into());
    }
    if content.contains("ctx.get_signal_channel(") {
        scores[3].1 += 1;
        scores[3].2.push("ctx.get_signal_channel() call".into());
    }

    // Velocity Binary checks
    if content.contains("velocity_sdk::binary") {
        scores[4].1 += 3;
        scores[4].2.push("Velocity Binary SDK dependency".into());
    }
    if content.contains("ctx.new_service_client(") {
        scores[4].1 += 1;
        scores[4].2.push("ctx.new_service_client() call".into());
    }

    // Velocity Embedded checks
    if content.contains("velocity_sdk::embedded") {
        scores[5].1 += 3;
        scores[5].2.push("Velocity Embedded SDK dependency".into());
    }
    if content.contains("ctx.await_signal(") {
        scores[5].1 += 1;
        scores[5].2.push("ctx.await_signal() call".into());
    }

    // Find best match
    let (best_fw, best_score, best_evidence) = scores
        .iter()
        .max_by_key(|(_, score, _)| *score)
        .map(|(fw, score, ev)| (*fw, *score, ev.clone()))
        .unwrap_or(("temporal", 0, vec![]));

    let total: i32 = scores.iter().map(|(_, s, _)| s).sum();
    let confidence = if total > 0 {
        best_score as f64 / total as f64
    } else {
        0.0
    };

    DetectionResult {
        framework: best_fw.to_string(),
        confidence,
        evidence: best_evidence,
    }
}

// ─── File Migration ──────────────────────────────────────────────────────────

pub struct FileResult {
    pub source_path: String,
    pub success: bool,
    pub error: Option<String>,
    pub detected_framework: String,
    pub transformations: usize,
}

pub fn migrate_file(
    content: &str,
    source_framework: &str,
    target_flavor: &str,
) -> (String, FileResult) {
    let mut result = FileResult {
        source_path: String::new(),
        success: true,
        error: None,
        detected_framework: String::new(),
        transformations: 0,
    };

    let framework = if source_framework == "auto" {
        let detection = detect_framework(content);
        result.detected_framework = detection.framework.clone();
        if detection.confidence < 0.3 {
            result.success = false;
            result.error = Some(format!(
                "Low confidence: {} ({:.2})",
                detection.framework, detection.confidence
            ));
            return (content.to_string(), result);
        }
        detection.framework
    } else {
        result.detected_framework = source_framework.to_string();
        source_framework.to_string()
    };

    // Check if this is an inter-flavor migration
    let velocity_flavors = ["server", "binary", "embedded"];
    if velocity_flavors.contains(&framework.as_str()) && framework != target_flavor {
        let patterns = inter_flavor_patterns(&framework, target_flavor);
        if patterns.is_empty() {
            result.success = false;
            result.error = Some(format!(
                "No inter-flavor patterns: {} → {}",
                framework, target_flavor
            ));
            return (content.to_string(), result);
        }
        let mut migrated = content.to_string();
        let mut count = 0;
        for p in &patterns {
            if migrated.contains(p.source_pattern) {
                migrated = migrated.replace(p.source_pattern, p.target_template);
                count += 1;
            }
        }
        result.transformations = count;
        return (migrated, result);
    }

    let patterns = match framework.as_str() {
        "temporal" => temporal_patterns(),
        "restate" => restate_patterns(),
        "dbos" => dbos_patterns(),
        _ => {
            result.success = false;
            result.error = Some(format!("Unknown framework: {}", framework));
            return (content.to_string(), result);
        }
    };

    let mut migrated = content.to_string();
    let mut count = 0;
    for p in &patterns {
        if migrated.contains(p.source_pattern) {
            migrated = migrated.replace(p.source_pattern, p.target_template);
            count += 1;
        }
    }
    result.transformations = count;

    (migrated, result)
}

// ─── Project Scanner ─────────────────────────────────────────────────────────

const SKIP_DIRS: &[&str] = &["target", ".git", "node_modules"];

pub fn scan_rust_files(root_dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    scan_dir(root_dir, &mut files);
    files
}

fn scan_dir(dir: &Path, files: &mut Vec<PathBuf>) {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(_) => return,
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let name = entry.file_name().to_string_lossy().to_string();
            if SKIP_DIRS.contains(&name.as_str()) {
                continue;
            }
            scan_dir(&path, files);
        } else if path.is_file() {
            if let Some(ext) = path.extension() {
                if ext == "rs" {
                    files.push(path);
                }
            }
        }
    }
}

pub fn has_workflow_content(content: &str) -> bool {
    let indicators = [
        "temporal",
        "restate",
        "dbos",
        "execute_activity",
        "ctx.run(",
        "#[restate::",
        "#[dbos::",
        "velocity_sdk::",
        "velocity_sdk::binary",
        "velocity_sdk::embedded",
    ];
    indicators.iter().any(|i| content.contains(i))
}
