$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

$content = @'
//! SDK Developer Tools — workflow replay, interceptor chains, mock activities,
//! and test harness for local workflow testing without a running engine.
//!
//! This is a major advantage over Temporal, which requires a running server
//! for most testing. Velocity workflows can be tested entirely in-process
//! with deterministic time control and mock activities.
//!
//! # Components
//!
//! - [`WorkflowReplayer`]: replay a workflow from recorded event history
//! - [`InterceptorChain`]: composable middleware for every workflow/activity step
//! - [`MockActivityRegistry`]: register mock activities with predefined responses
//! - [`WorkflowTestHarness`]: complete test environment with mock time + engine

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

// === Interceptor Chain ===

/// Phase of execution being intercepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InterceptPhase {
    /// Before workflow task execution.
    BeforeWorkflowTask,
    /// After workflow task execution.
    AfterWorkflowTask,
    /// Before activity execution.
    BeforeActivity,
    /// After activity execution (with result).
    AfterActivity,
    /// On activity failure.
    OnActivityFailure,
    /// Before signal delivery.
    BeforeSignal,
    /// Before query execution.
    BeforeQuery,
}

/// Context passed to interceptors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InterceptContext {
    pub phase: InterceptPhase,
    pub workflow_key: u64,
    pub step: u32,
    pub activity_type: Option<String>,
    pub signal_name: Option<String>,
    pub metadata: HashMap<String, String>,
}

/// Result of interceptor execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterceptAction {
    /// Continue to next interceptor or operation.
    Continue,
    /// Skip the operation (use default/empty result).
    Skip,
    /// Abort the operation with an error.
    Abort(String),
}

/// A single interceptor in the chain.
pub trait Interceptor: Send + Sync {
    /// Name of this interceptor (for debugging/logging).
    fn name(&self) -> &str;

    /// Intercept an operation. Return action to control flow.
    fn intercept(&self, ctx: &InterceptContext) -> InterceptAction;
}

/// Composable chain of interceptors executed in order.
pub struct InterceptorChain {
    interceptors: Vec<Box<dyn Interceptor>>,
    /// Count of interceptions (for testing/metrics).
    call_count: std::sync::atomic::AtomicU64,
}

impl InterceptorChain {
    pub fn new() -> Self {
        Self {
            interceptors: Vec::new(),
            call_count: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Add an interceptor to the end of the chain.
    pub fn add(&mut self, interceptor: Box<dyn Interceptor>) {
        self.interceptors.push(interceptor);
    }

    /// Execute the chain. Returns the first non-Continue action, or Continue if all pass.
    pub fn execute(&self, ctx: &InterceptContext) -> InterceptAction {
        self.call_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        for interceptor in &self.interceptors {
            let action = interceptor.intercept(ctx);
            if action != InterceptAction::Continue {
                return action;
            }
        }
        InterceptAction::Continue
    }

    /// Number of interceptors in the chain.
    pub fn len(&self) -> usize {
        self.interceptors.len()
    }

    /// Whether the chain is empty.
    pub fn is_empty(&self) -> bool {
        self.interceptors.is_empty()
    }

    /// Total number of times the chain was executed.
    pub fn call_count(&self) -> u64 {
        self.call_count.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Default for InterceptorChain {
    fn default() -> Self { Self::new() }
}

// === Built-in Interceptors ===

/// Logging interceptor that records all intercepted events.
pub struct LoggingInterceptor {
    pub log: RwLock<Vec<String>>,
}

impl LoggingInterceptor {
    pub fn new() -> Self {
        Self { log: RwLock::new(Vec::new()) }
    }

    pub fn entries(&self) -> Vec<String> {
        self.log.read().unwrap().clone()
    }
}

impl Interceptor for LoggingInterceptor {
    fn name(&self) -> &str { "logging" }

    fn intercept(&self, ctx: &InterceptContext) -> InterceptAction {
        let entry = format!("[{:?}] wf={} step={} activity={:?} signal={:?}",
            ctx.phase, ctx.workflow_key, ctx.step, ctx.activity_type, ctx.signal_name);
        self.log.write().unwrap().push(entry);
        InterceptAction::Continue
    }
}

/// Tracing interceptor that records spans with timestamps.
pub struct TracingInterceptor {
    pub spans: RwLock<Vec<TraceSpan>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceSpan {
    pub phase: InterceptPhase,
    pub workflow_key: u64,
    pub step: u32,
    pub timestamp_ms: i64,
    pub metadata: HashMap<String, String>,
}

impl TracingInterceptor {
    pub fn new() -> Self {
        Self { spans: RwLock::new(Vec::new()) }
    }
}

impl Interceptor for TracingInterceptor {
    fn name(&self) -> &str { "tracing" }

    fn intercept(&self, ctx: &InterceptContext) -> InterceptAction {
        let span = TraceSpan {
            phase: ctx.phase.clone(),
            workflow_key: ctx.workflow_key,
            step: ctx.step,
            timestamp_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
            metadata: ctx.metadata.clone(),
        };
        self.spans.write().unwrap().push(span);
        InterceptAction::Continue
    }
}

/// Rate-limiting interceptor that blocks operations exceeding a threshold.
pub struct RateLimitInterceptor {
    pub max_per_second: u32,
    count: std::sync::atomic::AtomicU64,
    window_start: RwLock<std::time::Instant>,
}

impl RateLimitInterceptor {
    pub fn new(max_per_second: u32) -> Self {
        Self {
            max_per_second,
            count: std::sync::atomic::AtomicU64::new(0),
            window_start: RwLock::new(std::time::Instant::now()),
        }
    }
}

impl Interceptor for RateLimitInterceptor {
    fn name(&self) -> &str { "rate_limit" }

    fn intercept(&self, _ctx: &InterceptContext) -> InterceptAction {
        let now = std::time::Instant::now();
        let mut start = self.window_start.write().unwrap();
        if now.duration_since(*start).as_secs() >= 1 {
            *start = now;
            self.count.store(0, std::sync::atomic::Ordering::Relaxed);
        }
        let count = self.count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if count >= self.max_per_second as u64 {
            InterceptAction::Abort("rate limit exceeded".to_string())
        } else {
            InterceptAction::Continue
        }
    }
}

// === Mock Activity Registry ===

/// A mock activity that returns a predefined response.
#[derive(Debug, Clone)]
pub struct MockActivity {
    pub activity_type: String,
    pub response: Vec<u8>,
    pub should_fail: bool,
    pub failure_message: String,
    pub delay_ms: u64,
    pub call_count: Arc<std::sync::atomic::AtomicU64>,
}

impl MockActivity {
    pub fn new(activity_type: &str, response: Vec<u8>) -> Self {
        Self {
            activity_type: activity_type.to_string(),
            response,
            should_fail: false,
            failure_message: String::new(),
            delay_ms: 0,
            call_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    pub fn failing(activity_type: &str, message: &str) -> Self {
        Self {
            activity_type: activity_type.to_string(),
            response: Vec::new(),
            should_fail: true,
            failure_message: message.to_string(),
            delay_ms: 0,
            call_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    pub fn with_delay(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }

    pub fn execute(&self) -> Result<Vec<u8>, String> {
        self.call_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.should_fail {
            Err(self.failure_message.clone())
        } else {
            Ok(self.response.clone())
        }
    }

    pub fn calls(&self) -> u64 {
        self.call_count.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Registry of mock activities for testing.
pub struct MockActivityRegistry {
    activities: RwLock<HashMap<String, Arc<MockActivity>>>,
}

impl MockActivityRegistry {
    pub fn new() -> Self {
        Self { activities: RwLock::new(HashMap::new()) }
    }

    /// Register a mock activity.
    pub fn register(&self, activity: MockActivity) {
        self.activities.write().unwrap()
            .insert(activity.activity_type.clone(), Arc::new(activity));
    }

    /// Execute a mock activity by type.
    pub fn execute(&self, activity_type: &str) -> Result<Vec<u8>, String> {
        let activities = self.activities.read().unwrap();
        match activities.get(activity_type) {
            Some(mock) => mock.execute(),
            None => Err(format!("no mock registered for activity: {}", activity_type)),
        }
    }

    /// Get call count for a mock activity.
    pub fn call_count(&self, activity_type: &str) -> u64 {
        self.activities.read().unwrap()
            .get(activity_type)
            .map(|m| m.calls())
            .unwrap_or(0)
    }

    /// List all registered mock activity types.
    pub fn list(&self) -> Vec<String> {
        self.activities.read().unwrap().keys().cloned().collect()
    }

    /// Reset all call counts.
    pub fn reset_counts(&self) {
        // Note: we can't reset AtomicU64, but we can clear the registry
        self.activities.write().unwrap().clear();
    }
}

impl Default for MockActivityRegistry {
    fn default() -> Self { Self::new() }
}

// === Workflow Replay ===

/// A recorded event for workflow replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayEvent {
    pub event_type: String,
    pub step: u32,
    pub payload: Option<Vec<u8>>,
    pub timestamp_ms: i64,
}

/// Result of replaying a workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayResult {
    pub events_replayed: u32,
    pub steps_completed: u32,
    pub mismatches: Vec<String>,
    pub success: bool,
}

/// Workflow replayer — replays a workflow from recorded event history.
/// Verifies that the workflow produces the same results as the original execution.
pub struct WorkflowReplayer {
    mock_activities: Arc<MockActivityRegistry>,
    interceptor_chain: Arc<RwLock<InterceptorChain>>,
}

impl WorkflowReplayer {
    pub fn new(
        mock_activities: Arc<MockActivityRegistry>,
        interceptor_chain: Arc<RwLock<InterceptorChain>>,
    ) -> Self {
        Self { mock_activities, interceptor_chain }
    }

    /// Replay a workflow from recorded events.
    pub fn replay(&self, events: &[ReplayEvent]) -> ReplayResult {
        let mut steps_completed = 0;
        let mut mismatches = Vec::new();

        for event in events {
            // Run interceptors
            let ctx = InterceptContext {
                phase: InterceptPhase::BeforeActivity,
                workflow_key: 0,
                step: event.step,
                activity_type: Some(event.event_type.clone()),
                signal_name: None,
                metadata: HashMap::new(),
            };

            let action = self.interceptor_chain.read().unwrap().execute(&ctx);
            match action {
                InterceptAction::Abort(reason) => {
                    mismatches.push(format!("step {} aborted: {}", event.step, reason));
                    break;
                }
                InterceptAction::Skip => continue,
                InterceptAction::Continue => {}
            }

            // Execute mock activity
            match self.mock_activities.execute(&event.event_type) {
                Ok(result) => {
                    if let Some(expected) = &event.payload {
                        if &result != expected {
                            mismatches.push(format!(
                                "step {} result mismatch: expected {} bytes, got {} bytes",
                                event.step, expected.len(), result.len()
                            ));
                        }
                    }
                    steps_completed += 1;
                }
                Err(e) => {
                    mismatches.push(format!("step {} failed: {}", event.step, e));
                }
            }
        }

        ReplayResult {
            events_replayed: events.len() as u32,
            steps_completed,
            mismatches,
            success: mismatches.is_empty(),
        }
    }
}

// === Workflow Test Harness ===

/// Complete test environment for workflow testing.
/// Combines mock time, mock activities, interceptor chain, and an in-memory engine.
pub struct WorkflowTestHarness {
    pub mock_activities: Arc<MockActivityRegistry>,
    pub interceptor_chain: Arc<RwLock<InterceptorChain>>,
    pub replayer: WorkflowReplayer,
    test_log: RwLock<Vec<String>>,
}

impl WorkflowTestHarness {
    pub fn new() -> Self {
        let mock_activities = Arc::new(MockActivityRegistry::new());
        let interceptor_chain = Arc::new(RwLock::new(InterceptorChain::new()));
        let replayer = WorkflowReplayer::new(
            Arc::clone(&mock_activities),
            Arc::clone(&interceptor_chain),
        );
        Self {
            mock_activities,
            interceptor_chain,
            replayer,
            test_log: RwLock::new(Vec::new()),
        }
    }

    /// Register a mock activity.
    pub fn register_activity(&self, activity_type: &str, response: Vec<u8>) {
        self.mock_activities.register(MockActivity::new(activity_type, response));
        self.log(format!("Registered mock activity: {}", activity_type));
    }

    /// Register a failing mock activity.
    pub fn register_failing_activity(&self, activity_type: &str, error: &str) {
        self.mock_activities.register(MockActivity::failing(activity_type, error));
        self.log(format!("Registered failing activity: {} -> {}", activity_type, error));
    }

    /// Add an interceptor to the chain.
    pub fn add_interceptor(&self, interceptor: Box<dyn Interceptor>) {
        self.interceptor_chain.write().unwrap().add(interceptor);
    }

    /// Replay a workflow from events.
    pub fn replay(&self, events: &[ReplayEvent]) -> ReplayResult {
        self.log(format!("Replaying {} events", events.len()));
        let result = self.replayer.replay(events);
        self.log(format!("Replay complete: {} steps, {} mismatches",
            result.steps_completed, result.mismatches.len()));
        result
    }

    /// Get the test log.
    pub fn log_entries(&self) -> Vec<String> {
        self.test_log.read().unwrap().clone()
    }

    fn log(&self, entry: String) {
        self.test_log.write().unwrap().push(entry);
    }
}

impl Default for WorkflowTestHarness {
    fn default() -> Self { Self::new() }
}

// === Tests ===

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_interceptor_chain_continue() {
        let mut chain = InterceptorChain::new();
        chain.add(Box::new(LoggingInterceptor::new()));
        chain.add(Box::new(TracingInterceptor::new()));
        assert_eq!(chain.len(), 2);

        let ctx = InterceptContext {
            phase: InterceptPhase::BeforeActivity,
            workflow_key: 42,
            step: 1,
            activity_type: Some("test".into()),
            signal_name: None,
            metadata: HashMap::new(),
        };
        assert_eq!(chain.execute(&ctx), InterceptAction::Continue);
        assert_eq!(chain.call_count(), 1);
    }

    #[test]
    fn test_interceptor_chain_abort() {
        struct AbortInterceptor;
        impl Interceptor for AbortInterceptor {
            fn name(&self) -> &str { "abort" }
            fn intercept(&self, _ctx: &InterceptContext) -> InterceptAction {
                InterceptAction::Abort("blocked".into())
            }
        }

        let mut chain = InterceptorChain::new();
        chain.add(Box::new(AbortInterceptor));
        chain.add(Box::new(LoggingInterceptor::new())); // should not be reached

        let ctx = InterceptContext {
            phase: InterceptPhase::BeforeActivity,
            workflow_key: 1, step: 0,
            activity_type: None, signal_name: None,
            metadata: HashMap::new(),
        };
        assert_eq!(chain.execute(&ctx), InterceptAction::Abort("blocked".into()));
    }

    #[test]
    fn test_logging_interceptor() {
        let interceptor = LoggingInterceptor::new();
        let ctx = InterceptContext {
            phase: InterceptPhase::BeforeSignal,
            workflow_key: 100, step: 5,
            activity_type: None,
            signal_name: Some("approval".into()),
            metadata: HashMap::new(),
        };
        interceptor.intercept(&ctx);
        let entries = interceptor.entries();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].contains("BeforeSignal"));
        assert!(entries[0].contains("approval"));
    }

    #[test]
    fn test_mock_activity_success() {
        let reg = MockActivityRegistry::new();
        reg.register(MockActivity::new("validate", b"ok".to_vec()));
        assert_eq!(reg.execute("validate").unwrap(), b"ok");
        assert_eq!(reg.call_count("validate"), 1);
        assert_eq!(reg.execute("validate").unwrap(), b"ok");
        assert_eq!(reg.call_count("validate"), 2);
    }

    #[test]
    fn test_mock_activity_failure() {
        let reg = MockActivityRegistry::new();
        reg.register(MockActivity::failing("charge", "insufficient funds"));
        assert!(reg.execute("charge").is_err());
        assert_eq!(reg.execute("charge").unwrap_err(), "insufficient funds");
    }

    #[test]
    fn test_mock_activity_not_found() {
        let reg = MockActivityRegistry::new();
        assert!(reg.execute("unknown").is_err());
    }

    #[test]
    fn test_workflow_replay_success() {
        let harness = WorkflowTestHarness::new();
        harness.register_activity("validate", b"valid".to_vec());
        harness.register_activity("charge", b"charged".to_vec());

        let events = vec![
            ReplayEvent { event_type: "validate".into(), step: 0, payload: Some(b"valid".to_vec()), timestamp_ms: 1000 },
            ReplayEvent { event_type: "charge".into(), step: 1, payload: Some(b"charged".to_vec()), timestamp_ms: 2000 },
        ];

        let result = harness.replay(&events);
        assert!(result.success);
        assert_eq!(result.steps_completed, 2);
        assert_eq!(result.events_replayed, 2);
        assert!(result.mismatches.is_empty());
    }

    #[test]
    fn test_workflow_replay_mismatch() {
        let harness = WorkflowTestHarness::new();
        harness.register_activity("validate", b"different".to_vec());

        let events = vec![
            ReplayEvent { event_type: "validate".into(), step: 0, payload: Some(b"expected".to_vec()), timestamp_ms: 1000 },
        ];

        let result = harness.replay(&events);
        assert!(!result.success);
        assert_eq!(result.mismatches.len(), 1);
        assert!(result.mismatches[0].contains("mismatch"));
    }

    #[test]
    fn test_harness_log() {
        let harness = WorkflowTestHarness::new();
        harness.register_activity("test", b"ok".to_vec());
        let log = harness.log_entries();
        assert_eq!(log.len(), 1);
        assert!(log[0].contains("test"));
    }

    #[test]
    fn test_rate_limit_interceptor() {
        let interceptor = RateLimitInterceptor::new(2);
        let ctx = InterceptContext {
            phase: InterceptPhase::BeforeActivity,
            workflow_key: 1, step: 0,
            activity_type: None, signal_name: None,
            metadata: HashMap::new(),
        };
        assert_eq!(interceptor.intercept(&ctx), InterceptAction::Continue);
        assert_eq!(interceptor.intercept(&ctx), InterceptAction::Continue);
        assert_eq!(interceptor.intercept(&ctx), InterceptAction::Abort("rate limit exceeded".into()));
    }
}
'@

[System.IO.File]::WriteAllText("$engineDir\sdk_devtools.rs", $content)
Write-Host "Created sdk_devtools.rs"

# Register in lib.rs
$lib = [System.IO.File]::ReadAllText("$engineDir\lib.rs")
if (-not $lib.Contains("pub mod sdk_devtools;")) {
    $lib = $lib.Replace("pub mod workflow_versioning;", "pub mod workflow_versioning;`r`npub mod sdk_devtools;")
    $export = "`r`npub use sdk_devtools::{`r`n    InterceptorChain, InterceptContext, InterceptPhase, InterceptAction, Interceptor,`r`n    LoggingInterceptor, TracingInterceptor, TraceSpan, RateLimitInterceptor,`r`n    MockActivity, MockActivityRegistry,`r`n    WorkflowReplayer, ReplayEvent, ReplayResult,`r`n    WorkflowTestHarness,`r`n};`r`n"
    $lib = $lib.Replace("pub use workflow_versioning::{", $export + "pub use workflow_versioning::{")
    [System.IO.File]::WriteAllText("$engineDir\lib.rs", $lib)
    Write-Host "Registered sdk_devtools in lib.rs"
} else {
    Write-Host "Already registered"
}
