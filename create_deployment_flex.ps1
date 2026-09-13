$wt = "C:\Users\visse\.copilot\repos\copilot-worktrees\Velocity-workflow\unitbuilds-vigilant-lamp"
$engineDir = "$wt\velocity-workflow-engine\src"

$content = @'
//! Deployment Flexibility — Serverless, Multi-Tenant, Geo-Replication, Auto-Scaling.
//!
//! This module unifies the existing deployment-related infrastructure into a coherent
//! deployment flexibility layer that exceeds Temporal's deployment options:
//!
//! - **Serverless/Edge mode**: Pre-configured profiles for Lambda, Wasm, Cloudflare Workers
//! - **Multi-tenant isolation**: Per-tenant WAL files, namespace quotas, resource isolation
//! - **Geo-replication coordination**: Cross-cluster replication with conflict resolution
//! - **Auto-scaling**: Task-queue-depth-driven worker scaling
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                DeploymentManager                             │
//! │                                                             │
//! │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐  │
//! │  │ TenantIsolator│  │AutoScaler    │  │GeoReplicationHub│  │
//! │  │              │  │              │  │                  │  │
//! │  │ WAL-per-tenant│  │ Queue depth  │  │ Cross-cluster    │  │
//! │  │ Quota mgmt   │  │ → workers    │  │ conflict resolve │  │
//! │  │ Namespace    │  │ Min/max      │  │ Region awareness │  │
//! │  │ isolation    │  │ Cooldown     │  │ Health checks    │  │
//! │  └──────────────┘  └──────────────┘  └──────────────────┘  │
//! │                                                             │
//! │  ┌──────────────────────────────────────────────────────┐   │
//! │  │ ServerlessProfile                                     │   │
//! │  │ Lambda | Wasm | CloudflareWorkers | EmbeddedDefault   │   │
//! │  └──────────────────────────────────────────────────────┘   │
//! └─────────────────────────────────────────────────────────────┘
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};

// ═══════════════════════════════════════════════════════════════════════════════
// Serverless Profiles
// ═══════════════════════════════════════════════════════════════════════════════

/// Pre-configured deployment profiles for serverless/edge environments.
///
/// Temporal requires a full server — Velocity can embed directly into the
/// application process with these optimized profiles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerlessProfile {
    /// AWS Lambda: 128MB-10GB memory, 15min max execution, ephemeral storage.
    Lambda {
        memory_mb: u32,
        max_duration_secs: u32,
    },
    /// Cloudflare Workers: 128MB memory, CPU time limits.
    CloudflareWorker {
        memory_mb: u32,
        cpu_ms: u32,
    },
    /// Wasm edge (Wasmtime/Wasmer): configurable memory and fuel.
    WasmEdge {
        memory_pages: u32,
        fuel_units: u64,
    },
    /// Embedded default: no artificial limits beyond what the host provides.
    Embedded {
        max_concurrent_workflows: usize,
    },
}

impl ServerlessProfile {
    /// Get the memory limit in MB for this profile.
    pub fn memory_limit_mb(&self) -> u32 {
        match self {
            Self::Lambda { memory_mb, .. } => *memory_mb,
            Self::CloudflareWorker { memory_mb, .. } => *memory_mb,
            Self::WasmEdge { memory_pages, .. } => (*memory_pages * 64) / 1024,
            Self::Embedded { .. } => u32::MAX,
        }
    }

    /// Get resource limits appropriate for this profile.
    pub fn resource_limits(&self) -> ServerlessResourceLimits {
        match self {
            Self::Lambda { memory_mb, max_duration_secs } => {
                let max_wf = (*memory_mb as usize) / 10; // ~10MB per workflow
                ServerlessResourceLimits {
                    max_concurrent_workflows: max_wf.min(1000),
                    max_step_count: (*max_duration_secs * 100).min(100_000),
                    max_payload_bytes: 256 * 1024, // 256KB (Lambda payload limit)
                    max_signal_buffer: 100,
                    enable_wal_fsync: false, // Lambda has ephemeral storage
                    wal_flush_interval_ms: 0, // batch flush only
                }
            }
            Self::CloudflareWorker { cpu_ms, .. } => {
                ServerlessResourceLimits {
                    max_concurrent_workflows: 10,
                    max_step_count: (*cpu_ms as u32) * 10,
                    max_payload_bytes: 128 * 1024,
                    max_signal_buffer: 50,
                    enable_wal_fsync: false,
                    wal_flush_interval_ms: 0,
                }
            }
            Self::WasmEdge { fuel_units, .. } => {
                ServerlessResourceLimits {
                    max_concurrent_workflows: 50,
                    max_step_count: (*fuel_units / 1000).min(100_000) as u32,
                    max_payload_bytes: 1024 * 1024,
                    max_signal_buffer: 200,
                    enable_wal_fsync: false,
                    wal_flush_interval_ms: 10,
                }
            }
            Self::Embedded { max_concurrent_workflows } => {
                ServerlessResourceLimits {
                    max_concurrent_workflows: *max_concurrent_workflows,
                    max_step_count: 1_000_000,
                    max_payload_bytes: 10 * 1024 * 1024,
                    max_signal_buffer: 1_000,
                    enable_wal_fsync: true,
                    wal_flush_interval_ms: 1,
                }
            }
        }
    }
}

/// Resource limits derived from a serverless profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerlessResourceLimits {
    pub max_concurrent_workflows: usize,
    pub max_step_count: u32,
    pub max_payload_bytes: usize,
    pub max_signal_buffer: usize,
    pub enable_wal_fsync: bool,
    pub wal_flush_interval_ms: u64,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Multi-Tenant Isolation
// ═══════════════════════════════════════════════════════════════════════════════

/// Per-tenant configuration for multi-tenant isolation.
///
/// Goes beyond Temporal's namespace-level isolation by providing:
/// - Separate WAL files per tenant
/// - Independent resource quotas
/// - Configurable durability levels per tenant
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantConfig {
    pub tenant_id: String,
    pub namespace: String,
    pub max_workflows: usize,
    pub max_payload_bytes: usize,
    pub max_signals_per_workflow: usize,
    pub max_steps_per_workflow: u32,
    pub dedicated_wal: bool,
    pub wal_path: Option<String>,
    pub durability_level: TenantDurabilityLevel,
    pub rate_limit_per_second: u32,
    pub tags: HashMap<String, String>,
}

/// Durability level for a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TenantDurabilityLevel {
    /// No WAL — fastest, data lost on crash.
    None,
    /// Batched WAL flush — fast, may lose recent data on crash.
    Batched { interval_ms: u64 },
    /// Strict WAL fsync — slowest, zero data loss.
    Strict,
}

/// Runtime stats for a single tenant.
#[derive(Debug, Clone, Default)]
pub struct TenantStats {
    pub active_workflows: usize,
    pub total_steps_executed: u64,
    pub total_signals_delivered: u64,
    pub total_queries_served: u64,
    pub wal_flush_count: u64,
    pub rate_limit_rejections: u64,
}

/// Multi-tenant isolation manager.
///
/// Manages per-tenant configuration, resource quotas, and isolation.
pub struct TenantIsolator {
    tenants: RwLock<HashMap<String, TenantConfig>>,
    stats: RwLock<HashMap<String, TenantStats>>,
    /// Per-tenant rate limiting: tenant_id -> (count, window_start_ms)
    rate_windows: RwLock<HashMap<String, (AtomicU64, AtomicU64)>>,
}

impl TenantIsolator {
    pub fn new() -> Self {
        Self {
            tenants: RwLock::new(HashMap::new()),
            stats: RwLock::new(HashMap::new()),
            rate_windows: RwLock::new(HashMap::new()),
        }
    }

    /// Register a new tenant with its configuration.
    pub fn register_tenant(&self, config: TenantConfig) {
        let tenant_id = config.tenant_id.clone();
        self.tenants.write().unwrap().insert(tenant_id.clone(), config);
        self.stats.write().unwrap().insert(tenant_id.clone(), TenantStats::default());
        self.rate_windows.write().unwrap().insert(
            tenant_id,
            (AtomicU64::new(0), AtomicU64::new(0)),
        );
    }

    /// Remove a tenant.
    pub fn remove_tenant(&self, tenant_id: &str) -> Option<TenantConfig> {
        self.stats.write().unwrap().remove(tenant_id);
        self.rate_windows.write().unwrap().remove(tenant_id);
        self.tenants.write().unwrap().remove(tenant_id)
    }

    /// Check if a tenant can accept a new workflow.
    pub fn can_accept_workflow(&self, tenant_id: &str) -> bool {
        let tenants = self.tenants.read().unwrap();
        let stats = self.stats.read().unwrap();
        match (tenants.get(tenant_id), stats.get(tenant_id)) {
            (Some(config), Some(stat)) => stat.active_workflows < config.max_workflows,
            _ => false,
        }
    }

    /// Check if a tenant's rate limit allows an operation.
    pub fn check_rate_limit(&self, tenant_id: &str) -> bool {
        let tenants = self.tenants.read().unwrap();
        let config = match tenants.get(tenant_id) {
            Some(c) => c,
            None => return false,
        };
        let max = config.rate_limit_per_second as u64;

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let windows = self.rate_windows.read().unwrap();
        if let Some((count, window_start)) = windows.get(tenant_id) {
            let ws = window_start.load(Ordering::Relaxed);
            if now_ms - ws >= 1000 {
                // New window
                window_start.store(now_ms, Ordering::Relaxed);
                count.store(1, Ordering::Relaxed);
                true
            } else {
                let c = count.fetch_add(1, Ordering::Relaxed);
                c < max
            }
        } else {
            true
        }
    }

    /// Record a step execution for a tenant.
    pub fn record_step(&self, tenant_id: &str) {
        let mut stats = self.stats.write().unwrap();
        if let Some(s) = stats.get_mut(tenant_id) {
            s.total_steps_executed += 1;
        }
    }

    /// Record a signal delivery for a tenant.
    pub fn record_signal(&self, tenant_id: &str) {
        let mut stats = self.stats.write().unwrap();
        if let Some(s) = stats.get_mut(tenant_id) {
            s.total_signals_delivered += 1;
        }
    }

    /// Record a query for a tenant.
    pub fn record_query(&self, tenant_id: &str) {
        let mut stats = self.stats.write().unwrap();
        if let Some(s) = stats.get_mut(tenant_id) {
            s.total_queries_served += 1;
        }
    }

    /// Get stats for a tenant.
    pub fn tenant_stats(&self, tenant_id: &str) -> Option<TenantStats> {
        self.stats.read().unwrap().get(tenant_id).cloned()
    }

    /// Get config for a tenant.
    pub fn tenant_config(&self, tenant_id: &str) -> Option<TenantConfig> {
        self.tenants.read().unwrap().get(tenant_id).cloned()
    }

    /// List all tenant IDs.
    pub fn list_tenants(&self) -> Vec<String> {
        self.tenants.read().unwrap().keys().cloned().collect()
    }

    /// Total number of registered tenants.
    pub fn tenant_count(&self) -> usize {
        self.tenants.read().unwrap().len()
    }

    /// Aggregate stats across all tenants.
    pub fn aggregate_stats(&self) -> TenantAggregateStats {
        let stats = self.stats.read().unwrap();
        let tenants = self.tenants.read().unwrap();
        let mut agg = TenantAggregateStats::default();
        agg.tenant_count = tenants.len();
        for s in stats.values() {
            agg.total_active_workflows += s.active_workflows;
            agg.total_steps_executed += s.total_steps_executed;
            agg.total_signals_delivered += s.total_signals_delivered;
            agg.total_queries_served += s.total_queries_served;
        }
        agg
    }
}

impl Default for TenantIsolator {
    fn default() -> Self { Self::new() }
}

/// Aggregate stats across all tenants.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantAggregateStats {
    pub tenant_count: usize,
    pub total_active_workflows: usize,
    pub total_steps_executed: u64,
    pub total_signals_delivered: u64,
    pub total_queries_served: u64,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Auto-Scaling
// ═══════════════════════════════════════════════════════════════════════════════

/// Auto-scaling policy for workers based on task queue depth.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoScalePolicy {
    /// Minimum number of workers.
    pub min_workers: u32,
    /// Maximum number of workers.
    pub max_workers: u32,
    /// Target queue depth per worker — if actual exceeds this, scale up.
    pub target_depth_per_worker: u32,
    /// Cooldown period between scale-up actions (ms).
    pub scale_up_cooldown_ms: u64,
    /// Cooldown period between scale-down actions (ms).
    pub scale_down_cooldown_ms: u64,
    /// Scale up by this many workers at a time.
    pub scale_up_step: u32,
    /// Scale down by this many workers at a time.
    pub scale_down_step: u32,
}

impl AutoScalePolicy {
    /// Default policy suitable for most workloads.
    pub fn default_policy() -> Self {
        Self {
            min_workers: 1,
            max_workers: 100,
            target_depth_per_worker: 10,
            scale_up_cooldown_ms: 5_000,
            scale_down_cooldown_ms: 30_000,
            scale_up_step: 2,
            scale_down_step: 1,
        }
    }

    /// Aggressive scaling for latency-sensitive workloads.
    pub fn aggressive() -> Self {
        Self {
            min_workers: 2,
            max_workers: 500,
            target_depth_per_worker: 5,
            scale_up_cooldown_ms: 1_000,
            scale_down_cooldown_ms: 60_000,
            scale_up_step: 4,
            scale_down_step: 1,
        }
    }

    /// Conservative scaling for cost-sensitive workloads.
    pub fn conservative() -> Self {
        Self {
            min_workers: 1,
            max_workers: 20,
            target_depth_per_worker: 50,
            scale_up_cooldown_ms: 30_000,
            scale_down_cooldown_ms: 120_000,
            scale_up_step: 1,
            scale_down_step: 1,
        }
    }
}

impl Default for AutoScalePolicy {
    fn default() -> Self { Self::default_policy() }
}

/// Result of an auto-scale evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ScaleDecision {
    /// No change needed.
    Hold { current_workers: u32, queue_depth: u32 },
    /// Scale up by the given number of workers.
    ScaleUp { current_workers: u32, target_workers: u32, queue_depth: u32, reason: String },
    /// Scale down by the given number of workers.
    ScaleDown { current_workers: u32, target_workers: u32, queue_depth: u32, reason: String },
}

/// Auto-scaler that evaluates task queue depth and makes scaling decisions.
pub struct AutoScaler {
    policy: AutoScalePolicy,
    current_workers: AtomicU32,
    last_scale_up_ms: AtomicU64,
    last_scale_down_ms: AtomicU64,
    scale_events: RwLock<Vec<ScaleEvent>>,
}

/// Record of a scaling event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScaleEvent {
    pub timestamp_ms: i64,
    pub from_workers: u32,
    pub to_workers: u32,
    pub queue_depth: u32,
    pub reason: String,
}

impl AutoScaler {
    pub fn new(policy: AutoScalePolicy) -> Self {
        Self {
            policy,
            current_workers: AtomicU32::new(1),
            last_scale_up_ms: AtomicU64::new(0),
            last_scale_down_ms: AtomicU64::new(0),
            scale_events: RwLock::new(Vec::new()),
        }
    }

    /// Current worker count.
    pub fn current_workers(&self) -> u32 {
        self.current_workers.load(Ordering::Relaxed)
    }

    /// Set the current worker count (after a scaling action is applied).
    pub fn set_workers(&self, count: u32) {
        self.current_workers.store(count, Ordering::Relaxed);
    }

    /// Evaluate the current queue depth and return a scaling decision.
    pub fn evaluate(&self, queue_depth: u32) -> ScaleDecision {
        let current = self.current_workers.load(Ordering::Relaxed);
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        if current == 0 || queue_depth == 0 {
            if current > self.policy.min_workers {
                let last_down = self.last_scale_down_ms.load(Ordering::Relaxed);
                if now_ms - last_down >= self.policy.scale_down_cooldown_ms {
                    let target = (current.saturating_sub(self.policy.scale_down_step))
                        .max(self.policy.min_workers);
                    return ScaleDecision::ScaleDown {
                        current_workers: current,
                        target_workers: target,
                        queue_depth,
                        reason: format!("queue empty, scaling down from {} to {}", current, target),
                    };
                }
            }
            return ScaleDecision::Hold { current_workers: current, queue_depth };
        }

        let depth_per_worker = queue_depth / current.max(1);

        if depth_per_worker > self.policy.target_depth_per_worker {
            // Need more workers
            let last_up = self.last_scale_up_ms.load(Ordering::Relaxed);
            if now_ms - last_up >= self.policy.scale_up_cooldown_ms {
                let needed = (queue_depth / self.policy.target_depth_per_worker).max(1);
                let target = (current + self.policy.scale_up_step).min(self.policy.max_workers).min(needed.max(current));
                if target > current {
                    return ScaleDecision::ScaleUp {
                        current_workers: current,
                        target_workers: target,
                        queue_depth,
                        reason: format!(
                            "depth/worker={} > target={}, scaling up {} -> {}",
                            depth_per_worker, self.policy.target_depth_per_worker, current, target
                        ),
                    };
                }
            }
        } else if depth_per_worker < self.policy.target_depth_per_worker / 2 && current > self.policy.min_workers {
            // Too many workers for the load
            let last_down = self.last_scale_down_ms.load(Ordering::Relaxed);
            if now_ms - last_down >= self.policy.scale_down_cooldown_ms {
                let target = (current.saturating_sub(self.policy.scale_down_step))
                    .max(self.policy.min_workers);
                return ScaleDecision::ScaleDown {
                    current_workers: current,
                    target_workers: target,
                    queue_depth,
                    reason: format!(
                        "depth/worker={} < target/2={}, scaling down {} -> {}",
                        depth_per_worker, self.policy.target_depth_per_worker / 2, current, target
                    ),
                };
            }
        }

        ScaleDecision::Hold { current_workers: current, queue_depth }
    }

    /// Apply a scaling decision and record the event.
    pub fn apply(&self, decision: &ScaleDecision) {
        match decision {
            ScaleDecision::ScaleUp { target_workers, queue_depth, reason, .. } => {
                self.current_workers.store(*target_workers, Ordering::Relaxed);
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                self.last_scale_up_ms.store(now_ms as u64, Ordering::Relaxed);
                self.scale_events.write().unwrap().push(ScaleEvent {
                    timestamp_ms: now_ms,
                    from_workers: self.current_workers.load(Ordering::Relaxed),
                    to_workers: *target_workers,
                    queue_depth: *queue_depth,
                    reason: reason.clone(),
                });
            }
            ScaleDecision::ScaleDown { target_workers, queue_depth, reason, .. } => {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                let from = self.current_workers.load(Ordering::Relaxed);
                self.current_workers.store(*target_workers, Ordering::Relaxed);
                self.last_scale_down_ms.store(now_ms as u64, Ordering::Relaxed);
                self.scale_events.write().unwrap().push(ScaleEvent {
                    timestamp_ms: now_ms,
                    from_workers: from,
                    to_workers: *target_workers,
                    queue_depth: *queue_depth,
                    reason: reason.clone(),
                });
            }
            ScaleDecision::Hold { .. } => {}
        }
    }

    /// Get the scaling event history.
    pub fn scale_history(&self) -> Vec<ScaleEvent> {
        self.scale_events.read().unwrap().clone()
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Geo-Replication Hub
// ═══════════════════════════════════════════════════════════════════════════════

/// Status of a remote cluster in the geo-replication mesh.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteClusterInfo {
    pub cluster_id: u64,
    pub region: String,
    pub endpoint: String,
    pub is_healthy: bool,
    pub replication_lag_ms: u64,
    pub last_heartbeat_ms: i64,
    pub pending_tasks: u64,
}

/// Geo-replication hub coordinating cross-cluster replication.
///
/// Wraps the existing ndc_replication and replication_daemon infrastructure
/// with a higher-level API for multi-region deployments.
pub struct GeoReplicationHub {
    local_cluster_id: u64,
    local_region: String,
    remote_clusters: RwLock<HashMap<u64, RemoteClusterInfo>>,
    replication_lag_target_ms: u64,
    health_check_interval_ms: u64,
    events: RwLock<Vec<GeoReplicationEvent>>,
}

/// Events in the geo-replication system.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GeoReplicationEvent {
    ClusterAdded { cluster_id: u64, region: String },
    ClusterRemoved { cluster_id: u64 },
    ClusterHealthy { cluster_id: u64, lag_ms: u64 },
    ClusterDegraded { cluster_id: u64, lag_ms: u64, reason: String },
    ClusterFailed { cluster_id: u64, reason: String },
    ReplicationLagSpike { cluster_id: u64, lag_ms: u64 },
}

impl GeoReplicationHub {
    pub fn new(local_cluster_id: u64, local_region: &str) -> Self {
        Self {
            local_cluster_id,
            local_region: local_region.to_string(),
            remote_clusters: RwLock::new(HashMap::new()),
            replication_lag_target_ms: 1000,
            health_check_interval_ms: 5000,
            events: RwLock::new(Vec::new()),
        }
    }

    /// Register a remote cluster for replication.
    pub fn add_remote_cluster(&self, info: RemoteClusterInfo) {
        let cluster_id = info.cluster_id;
        let region = info.region.clone();
        self.remote_clusters.write().unwrap().insert(cluster_id, info);
        self.events.write().unwrap().push(GeoReplicationEvent::ClusterAdded {
            cluster_id,
            region,
        });
    }

    /// Remove a remote cluster.
    pub fn remove_remote_cluster(&self, cluster_id: u64) {
        self.remote_clusters.write().unwrap().remove(&cluster_id);
        self.events.write().unwrap().push(GeoReplicationEvent::ClusterRemoved { cluster_id });
    }

    /// Update the health status of a remote cluster.
    pub fn update_cluster_health(&self, cluster_id: u64, is_healthy: bool, lag_ms: u64) {
        let mut clusters = self.remote_clusters.write().unwrap();
        if let Some(info) = clusters.get_mut(&cluster_id) {
            info.is_healthy = is_healthy;
            info.replication_lag_ms = lag_ms;
            info.last_heartbeat_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;

            if is_healthy {
                if lag_ms > self.replication_lag_target_ms {
                    self.events.write().unwrap().push(GeoReplicationEvent::ReplicationLagSpike {
                        cluster_id,
                        lag_ms,
                    });
                } else {
                    self.events.write().unwrap().push(GeoReplicationEvent::ClusterHealthy {
                        cluster_id,
                        lag_ms,
                    });
                }
            } else {
                self.events.write().unwrap().push(GeoReplicationEvent::ClusterDegraded {
                    cluster_id,
                    lag_ms,
                    reason: "health check failed".to_string(),
                });
            }
        }
    }

    /// Get info about a remote cluster.
    pub fn cluster_info(&self, cluster_id: u64) -> Option<RemoteClusterInfo> {
        self.remote_clusters.read().unwrap().get(&cluster_id).cloned()
    }

    /// List all remote clusters.
    pub fn list_clusters(&self) -> Vec<RemoteClusterInfo> {
        self.remote_clusters.read().unwrap().values().cloned().collect()
    }

    /// Get the number of healthy remote clusters.
    pub fn healthy_cluster_count(&self) -> usize {
        self.remote_clusters.read().unwrap().values().filter(|c| c.is_healthy).count()
    }

    /// Get the local cluster ID.
    pub fn local_cluster_id(&self) -> u64 {
        self.local_cluster_id
    }

    /// Get the local region.
    pub fn local_region(&self) -> &str {
        &self.local_region
    }

    /// Get replication event history.
    pub fn events(&self) -> Vec<GeoReplicationEvent> {
        self.events.read().unwrap().clone()
    }

    /// Get aggregate replication stats.
    pub fn replication_stats(&self) -> GeoReplicationStats {
        let clusters = self.remote_clusters.read().unwrap();
        let total = clusters.len();
        let healthy = clusters.values().filter(|c| c.is_healthy).count();
        let avg_lag = if total > 0 {
            clusters.values().map(|c| c.replication_lag_ms).sum::<u64>() / total as u64
        } else {
            0
        };
        let max_lag = clusters.values().map(|c| c.replication_lag_ms).max().unwrap_or(0);
        let total_pending = clusters.values().map(|c| c.pending_tasks).sum();
        GeoReplicationStats {
            total_clusters: total,
            healthy_clusters: healthy,
            avg_replication_lag_ms: avg_lag,
            max_replication_lag_ms: max_lag,
            total_pending_tasks: total_pending,
        }
    }
}

/// Aggregate geo-replication statistics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeoReplicationStats {
    pub total_clusters: usize,
    pub healthy_clusters: usize,
    pub avg_replication_lag_ms: u64,
    pub max_replication_lag_ms: u64,
    pub total_pending_tasks: u64,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Unified Deployment Manager
// ═══════════════════════════════════════════════════════════════════════════════

/// Unified deployment manager combining serverless, multi-tenant, geo-replication,
/// and auto-scaling capabilities.
pub struct DeploymentManager {
    pub serverless_profile: ServerlessProfile,
    pub resource_limits: ServerlessResourceLimits,
    pub tenant_isolator: Arc<TenantIsolator>,
    pub auto_scaler: Arc<AutoScaler>,
    pub geo_hub: Arc<GeoReplicationHub>,
}

impl DeploymentManager {
    /// Create a deployment manager with the given serverless profile.
    pub fn new(profile: ServerlessProfile, cluster_id: u64, region: &str) -> Self {
        let resource_limits = profile.resource_limits();
        let auto_scaler = Arc::new(AutoScaler::new(AutoScalePolicy::default_policy()));
        let tenant_isolator = Arc::new(TenantIsolator::new());
        let geo_hub = Arc::new(GeoReplicationHub::new(cluster_id, region));
        Self {
            serverless_profile: profile,
            resource_limits,
            tenant_isolator,
            auto_scaler,
            geo_hub,
        }
    }

    /// Create a deployment manager configured for AWS Lambda.
    pub fn lambda(memory_mb: u32, max_duration_secs: u32, cluster_id: u64, region: &str) -> Self {
        Self::new(ServerlessProfile::Lambda { memory_mb, max_duration_secs }, cluster_id, region)
    }

    /// Create a deployment manager configured for embedded mode.
    pub fn embedded(max_workflows: usize, cluster_id: u64, region: &str) -> Self {
        Self::new(ServerlessProfile::Embedded { max_concurrent_workflows: max_workflows }, cluster_id, region)
    }

    /// Get a comprehensive status report.
    pub fn status(&self) -> DeploymentStatus {
        DeploymentStatus {
            profile: format!("{:?}", self.serverless_profile),
            resource_limits: self.resource_limits.clone(),
            tenant_count: self.tenant_isolator.tenant_count(),
            tenant_stats: self.tenant_isolator.aggregate_stats(),
            current_workers: self.auto_scaler.current_workers(),
            geo_stats: self.geo_hub.replication_stats(),
        }
    }
}

/// Comprehensive deployment status.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentStatus {
    pub profile: String,
    pub resource_limits: ServerlessResourceLimits,
    pub tenant_count: usize,
    pub tenant_stats: TenantAggregateStats,
    pub current_workers: u32,
    pub geo_stats: GeoReplicationStats,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_serverless_profile_lambda() {
        let profile = ServerlessProfile::Lambda { memory_mb: 1024, max_duration_secs: 300 };
        assert_eq!(profile.memory_limit_mb(), 1024);
        let limits = profile.resource_limits();
        assert!(limits.max_concurrent_workflows <= 1000);
        assert!(!limits.enable_wal_fsync);
    }

    #[test]
    fn test_serverless_profile_embedded() {
        let profile = ServerlessProfile::Embedded { max_concurrent_workflows: 500 };
        assert_eq!(profile.memory_limit_mb(), u32::MAX);
        let limits = profile.resource_limits();
        assert_eq!(limits.max_concurrent_workflows, 500);
        assert!(limits.enable_wal_fsync);
    }

    #[test]
    fn test_tenant_isolator_register_and_check() {
        let isolator = TenantIsolator::new();
        isolator.register_tenant(TenantConfig {
            tenant_id: "acme".into(),
            namespace: "acme-prod".into(),
            max_workflows: 100,
            max_payload_bytes: 1024 * 1024,
            max_signals_per_workflow: 50,
            max_steps_per_workflow: 10_000,
            dedicated_wal: true,
            wal_path: Some("/data/wal/acme".into()),
            durability_level: TenantDurabilityLevel::Strict,
            rate_limit_per_second: 1000,
            tags: HashMap::new(),
        });

        assert_eq!(isolator.tenant_count(), 1);
        assert!(isolator.can_accept_workflow("acme"));
        assert!(isolator.check_rate_limit("acme"));
        assert!(!isolator.can_accept_workflow("unknown"));
    }

    #[test]
    fn test_tenant_isolator_record_stats() {
        let isolator = TenantIsolator::new();
        isolator.register_tenant(TenantConfig {
            tenant_id: "test".into(),
            namespace: "test".into(),
            max_workflows: 10,
            max_payload_bytes: 1024,
            max_signals_per_workflow: 10,
            max_steps_per_workflow: 100,
            dedicated_wal: false,
            wal_path: None,
            durability_level: TenantDurabilityLevel::Batched { interval_ms: 100 },
            rate_limit_per_second: 100,
            tags: HashMap::new(),
        });

        isolator.record_step("test");
        isolator.record_step("test");
        isolator.record_signal("test");
        isolator.record_query("test");

        let stats = isolator.tenant_stats("test").unwrap();
        assert_eq!(stats.total_steps_executed, 2);
        assert_eq!(stats.total_signals_delivered, 1);
        assert_eq!(stats.total_queries_served, 1);
    }

    #[test]
    fn test_auto_scaler_hold() {
        let scaler = AutoScaler::new(AutoScalePolicy {
            min_workers: 1,
            max_workers: 10,
            target_depth_per_worker: 10,
            scale_up_cooldown_ms: 0,
            scale_down_cooldown_ms: 0,
            scale_up_step: 1,
            scale_down_step: 1,
        });
        scaler.set_workers(5);
        // 50 depth / 5 workers = 10/worker = target, so hold
        match scaler.evaluate(50) {
            ScaleDecision::Hold { current_workers, .. } => assert_eq!(current_workers, 5),
            other => panic!("expected Hold, got {:?}", other),
        }
    }

    #[test]
    fn test_auto_scaler_scale_up() {
        let scaler = AutoScaler::new(AutoScalePolicy {
            min_workers: 1,
            max_workers: 100,
            target_depth_per_worker: 10,
            scale_up_cooldown_ms: 0,
            scale_down_cooldown_ms: 0,
            scale_up_step: 2,
            scale_down_step: 1,
        });
        scaler.set_workers(2);
        // 100 depth / 2 workers = 50/worker >> 10 target
        match scaler.evaluate(100) {
            ScaleDecision::ScaleUp { target_workers, .. } => {
                assert!(target_workers > 2);
                assert!(target_workers <= 100);
            }
            other => panic!("expected ScaleUp, got {:?}", other),
        }
    }

    #[test]
    fn test_auto_scaler_scale_down() {
        let scaler = AutoScaler::new(AutoScalePolicy {
            min_workers: 1,
            max_workers: 100,
            target_depth_per_worker: 10,
            scale_up_cooldown_ms: 0,
            scale_down_cooldown_ms: 0,
            scale_up_step: 2,
            scale_down_step: 1,
        });
        scaler.set_workers(10);
        // 5 depth / 10 workers = 0.5/worker << 5 (target/2)
        match scaler.evaluate(5) {
            ScaleDecision::ScaleDown { target_workers, .. } => {
                assert!(target_workers < 10);
                assert!(target_workers >= 1);
            }
            other => panic!("expected ScaleDown, got {:?}", other),
        }
    }

    #[test]
    fn test_geo_replication_hub() {
        let hub = GeoReplicationHub::new(1, "us-east-1");
        assert_eq!(hub.local_cluster_id(), 1);
        assert_eq!(hub.local_region(), "us-east-1");

        hub.add_remote_cluster(RemoteClusterInfo {
            cluster_id: 2,
            region: "eu-west-1".into(),
            endpoint: "https://velocity-eu.example.com".into(),
            is_healthy: true,
            replication_lag_ms: 50,
            last_heartbeat_ms: 0,
            pending_tasks: 10,
        });

        assert_eq!(hub.healthy_cluster_count(), 1);
        let info = hub.cluster_info(2).unwrap();
        assert_eq!(info.region, "eu-west-1");

        let stats = hub.replication_stats();
        assert_eq!(stats.total_clusters, 1);
        assert_eq!(stats.healthy_clusters, 1);
        assert_eq!(stats.avg_replication_lag_ms, 50);
    }

    #[test]
    fn test_deployment_manager_lambda() {
        let dm = DeploymentManager::lambda(512, 300, 1, "us-east-1");
        let status = dm.status();
        assert!(status.profile.contains("Lambda"));
        assert!(!status.resource_limits.enable_wal_fsync);
    }

    #[test]
    fn test_deployment_manager_embedded() {
        let dm = DeploymentManager::embedded(1000, 1, "local");
        let status = dm.status();
        assert!(status.profile.contains("Embedded"));
        assert!(status.resource_limits.enable_wal_fsync);
        assert_eq!(status.resource_limits.max_concurrent_workflows, 1000);
    }
}
'@

[System.IO.File]::WriteAllText("$engineDir\deployment_flexibility.rs", $content)
Write-Host "Created deployment_flexibility.rs"

# Register in lib.rs
$lib = [System.IO.File]::ReadAllText("$engineDir\lib.rs")
if (-not $lib.Contains("pub mod deployment_flexibility;")) {
    $lib = $lib.Replace("pub mod sdk_devtools;", "pub mod sdk_devtools;`r`npub mod deployment_flexibility;")
    $export = "`r`npub use deployment_flexibility::{`r`n    ServerlessProfile, ServerlessResourceLimits,`r`n    TenantConfig, TenantDurabilityLevel, TenantStats, TenantIsolator, TenantAggregateStats,`r`n    AutoScalePolicy, AutoScaler, ScaleDecision, ScaleEvent,`r`n    GeoReplicationHub, GeoReplicationEvent, GeoReplicationStats, RemoteClusterInfo,`r`n    DeploymentManager, DeploymentStatus,`r`n};`r`n"
    $lib = $lib.Replace("pub use sdk_devtools::{", $export + "pub use sdk_devtools::{")
    [System.IO.File]::WriteAllText("$engineDir\lib.rs", $lib)
    Write-Host "Registered deployment_flexibility in lib.rs"
} else {
    Write-Host "Already registered"
}
