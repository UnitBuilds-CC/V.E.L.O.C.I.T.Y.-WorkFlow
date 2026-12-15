//! Replication Manager — multi-cluster replication management.
//!
//! Manages replication between clusters, handles replication tasks,
//! conflict resolution, and replication lag monitoring.

use std::collections::{HashMap, VecDeque};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, RwLock,
};
use std::time::SystemTime;

use crate::keyed_journal::KeyedJournalManager;

// ═══════════════════════════════════════════════════════════════════════════════
// Cluster Replication Config
// ═══════════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
pub struct ClusterReplicationConfig {
    pub cluster_name: String,
    pub cluster_id: u16,
    pub initial_failover_version: i64,
    pub is_global_namespace_enabled: bool,
    pub is_connection_enabled: bool,
}

#[derive(Debug, Clone)]
pub struct ReplicationClusterStatus {
    pub cluster_name: String,
    pub connected: bool,
    pub replication_lag: u64,
    pub last_replication_timestamp: i64,
    pub tasks_pending: u64,
    pub tasks_per_second: f64,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Replication Task
// ═══════════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
pub struct ReplicationTask {
    pub task_id: String,
    pub task_type: ReplicationTaskType,
    pub source_cluster: String,
    pub target_cluster: String,
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub version: i64,
    pub created_at: i64,
    pub status: ReplicationTaskStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationTaskType {
    SyncActivity,
    SyncWorkflowState,
    HistoryReplication,
    NamespaceReplication,
    SyncHsmState,
    BackfillHistory,
    SyncVersionedTransition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationTaskStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
    Retrying,
}

// ═══════════════════════════════════════════════════════════════════════════════
// Replication Stream — bidirectional replication between clusters
// ═══════════════════════════════════════════════════════════════════════════════

pub struct ReplicationStream {
    pub source_cluster: String,
    pub target_cluster: String,
    pub pending_tasks: RwLock<VecDeque<ReplicationTask>>,
    pub completed_tasks: RwLock<Vec<ReplicationTask>>,
    pub connected: AtomicBool,
    pub stats: ReplicationStreamStats,
    /// Optional durable journal for crash recovery.
    /// When set, enqueued tasks are persisted before acknowledgment.
    /// On recovery, unacked tasks are replayed from the journal.
    journal_manager: Option<Arc<KeyedJournalManager>>,
    journal_key: u64,
}

/// Journal op_types for replication log entries.
const OP_ENQUEUE: u8 = 10;
const OP_ACK: u8 = 11;

#[derive(Debug, Default)]
pub struct ReplicationStreamStats {
    pub tasks_sent: AtomicU64,
    pub tasks_received: AtomicU64,
    pub tasks_completed: AtomicU64,
    pub tasks_failed: AtomicU64,
    pub bytes_transferred: AtomicU64,
    pub replication_lag_events: AtomicU64,
}

impl ReplicationStream {
    pub fn new(source: &str, target: &str) -> Self {
        Self {
            source_cluster: source.to_string(),
            target_cluster: target.to_string(),
            pending_tasks: RwLock::new(VecDeque::new()),
            completed_tasks: RwLock::new(Vec::new()),
            connected: AtomicBool::new(true),
            stats: ReplicationStreamStats::default(),
            journal_manager: None,
            journal_key: 0,
        }
    }

    /// Attach a durable journal for crash recovery.
    ///
    /// Once attached, all `enqueue_task()` calls persist the task to the journal
    /// before returning. On restart, call `recover_from_journal()` to replay
    /// unacked tasks.
    pub fn attach_journal(&mut self, journal_manager: Arc<KeyedJournalManager>, journal_key: u64) {
        self.journal_manager = Some(journal_manager);
        self.journal_key = journal_key;
    }

    /// Check if this stream has a durable journal attached.
    pub fn has_durable_journal(&self) -> bool {
        self.journal_manager.is_some()
    }

    /// Recover pending tasks from the durable journal.
    ///
    /// Replays journal entries: enqueue ops add to pending, ack ops remove.
    /// Returns the number of tasks recovered.
    pub fn recover_from_journal(&self) -> std::io::Result<usize> {
        let jm = match &self.journal_manager {
            Some(jm) => jm,
            None => return Ok(0),
        };
        let journal = jm.get_journal(self.journal_key)?;
        let entries = journal.replay()?;

        let mut pending = self
            .pending_tasks
            .write()
            .unwrap_or_else(|e| e.into_inner());

        for entry in &entries {
            match entry.op_type {
                OP_ENQUEUE => {
                    if let Some(task) = decode_replication_task(&entry.input) {
                        pending.push_back(task);
                    }
                }
                OP_ACK => {
                    // Ack: remove the task with this task_id from pending
                    let task_id = String::from_utf8_lossy(&entry.input).to_string();
                    pending.retain(|t| t.task_id != task_id);
                }
                _ => {}
            }
        }

        Ok(pending.len())
    }

    pub fn enqueue_task(&self, task: ReplicationTask) {
        // Persist to journal BEFORE adding to in-memory queue (write-ahead).
        // If journal write fails the task is silently dropped — callers should
        // implement an upper-layer retry or dead-letter mechanism.
        if let Some(ref jm) = self.journal_manager {
            let encoded = encode_replication_task(&task);
            if let Err(e) = jm.append(self.journal_key, OP_ENQUEUE, &encoded, &[]) {
                tracing::error!(
                    "Journal write failed during enqueue_task — task dropped: {}",
                    e
                );
                return;
            }
        }
        self.pending_tasks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(task);
    }

    pub fn process_next(&self) -> Option<ReplicationTask> {
        let mut task = self
            .pending_tasks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()?;
        task.status = ReplicationTaskStatus::Completed;

        // Persist ack to journal (marks task as processed).
        // If journal write fails the ack is lost but the task is still
        // completed in-memory — on recovery the task may be re-delivered.
        if let Some(ref jm) = self.journal_manager {
            if let Err(e) = jm.append(self.journal_key, OP_ACK, task.task_id.as_bytes(), &[]) {
                tracing::error!("Journal write failed during process_next ack: {}", e);
            }
        }

        self.completed_tasks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(task.clone());
        self.stats.tasks_completed.fetch_add(1, Ordering::Relaxed);
        self.stats.tasks_sent.fetch_add(1, Ordering::Relaxed);
        Some(task)
    }

    pub fn pending_count(&self) -> usize {
        self.pending_tasks
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }
    pub fn disconnect(&self) {
        self.connected.store(false, Ordering::Relaxed);
    }
    pub fn reconnect(&self) {
        self.connected.store(true, Ordering::Relaxed);
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Conflict Resolver — resolves replication conflicts
// ═══════════════════════════════════════════════════════════════════════════════

pub struct ConflictResolver {
    pub conflicts: RwLock<Vec<ReplicationConflict>>,
    pub resolution_policy: ConflictResolutionPolicy,
    pub stats: ConflictResolverStats,
}

#[derive(Debug, Clone)]
pub struct ReplicationConflict {
    pub conflict_id: String,
    pub namespace_id: String,
    pub workflow_id: String,
    pub local_version: i64,
    pub remote_version: i64,
    pub local_state: String,
    pub remote_state: String,
    pub detected_at: i64,
    pub resolution: Option<ConflictResolution>,
}

#[derive(Debug, Clone)]
pub enum ConflictResolution {
    LocalWins { reason: String },
    RemoteWins { reason: String },
    Merged { result_state: String },
    ManualIntervention { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictResolutionPolicy {
    LocalWins,
    RemoteWins,
    HighestVersionWins,
    Manual,
}

#[derive(Debug, Default)]
pub struct ConflictResolverStats {
    pub conflicts_detected: AtomicU64,
    pub conflicts_resolved: AtomicU64,
    pub manual_interventions: AtomicU64,
}

impl ConflictResolver {
    pub fn new(policy: ConflictResolutionPolicy) -> Self {
        Self {
            conflicts: RwLock::new(Vec::new()),
            resolution_policy: policy,
            stats: ConflictResolverStats::default(),
        }
    }

    pub fn detect_conflict(
        &self,
        namespace_id: &str,
        workflow_id: &str,
        local_version: i64,
        remote_version: i64,
    ) -> String {
        let conflict_id = format!("conflict-{}", now_millis());
        let conflict = ReplicationConflict {
            conflict_id: conflict_id.clone(),
            namespace_id: namespace_id.to_string(),
            workflow_id: workflow_id.to_string(),
            local_version,
            remote_version,
            local_state: "unknown".into(),
            remote_state: "unknown".into(),
            detected_at: now_millis(),
            resolution: None,
        };
        self.conflicts
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(conflict);
        self.stats
            .conflicts_detected
            .fetch_add(1, Ordering::Relaxed);
        conflict_id
    }

    pub fn resolve_conflict(&self, conflict_id: &str) -> Option<ConflictResolution> {
        let mut conflicts = self.conflicts.write().unwrap_or_else(|e| e.into_inner());
        let conflict = conflicts
            .iter_mut()
            .find(|c| c.conflict_id == conflict_id)?;
        let resolution = match self.resolution_policy {
            ConflictResolutionPolicy::LocalWins => ConflictResolution::LocalWins {
                reason: "Local cluster has priority".into(),
            },
            ConflictResolutionPolicy::RemoteWins => ConflictResolution::RemoteWins {
                reason: "Remote cluster has priority".into(),
            },
            ConflictResolutionPolicy::HighestVersionWins => {
                if conflict.local_version >= conflict.remote_version {
                    ConflictResolution::LocalWins {
                        reason: format!(
                            "local v{} >= remote v{}",
                            conflict.local_version, conflict.remote_version
                        ),
                    }
                } else {
                    ConflictResolution::RemoteWins {
                        reason: format!(
                            "remote v{} > local v{}",
                            conflict.remote_version, conflict.local_version
                        ),
                    }
                }
            }
            ConflictResolutionPolicy::Manual => {
                self.stats
                    .manual_interventions
                    .fetch_add(1, Ordering::Relaxed);
                ConflictResolution::ManualIntervention {
                    reason: "Requires manual resolution".into(),
                }
            }
        };
        conflict.resolution = Some(resolution.clone());
        self.stats
            .conflicts_resolved
            .fetch_add(1, Ordering::Relaxed);
        Some(resolution)
    }

    pub fn unresolved_count(&self) -> usize {
        self.conflicts
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|c| c.resolution.is_none())
            .count()
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Replication Manager — orchestrates all replication
// ═══════════════════════════════════════════════════════════════════════════════

pub struct ReplicationManager {
    pub clusters: RwLock<HashMap<String, ClusterReplicationConfig>>,
    pub streams: RwLock<HashMap<String, Arc<ReplicationStream>>>,
    pub conflict_resolver: Arc<ConflictResolver>,
    pub stats: ReplicationManagerStats,
}

#[derive(Debug, Default)]
pub struct ReplicationManagerStats {
    pub clusters_registered: AtomicU64,
    pub streams_created: AtomicU64,
    pub total_tasks_replicated: AtomicU64,
}

impl ReplicationManager {
    pub fn new() -> Self {
        Self {
            clusters: RwLock::new(HashMap::new()),
            streams: RwLock::new(HashMap::new()),
            conflict_resolver: Arc::new(ConflictResolver::new(
                ConflictResolutionPolicy::HighestVersionWins,
            )),
            stats: ReplicationManagerStats::default(),
        }
    }

    pub fn register_cluster(&self, config: ClusterReplicationConfig) {
        self.clusters
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(config.cluster_name.clone(), config);
        self.stats
            .clusters_registered
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn create_stream(&self, source: &str, target: &str) -> Arc<ReplicationStream> {
        let stream = Arc::new(ReplicationStream::new(source, target));
        let key = format!("{}->{}", source, target);
        self.streams
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, stream.clone());
        self.stats.streams_created.fetch_add(1, Ordering::Relaxed);
        stream
    }

    pub fn replicate_task(&self, task: ReplicationTask) {
        let key = format!("{}->{}", task.source_cluster, task.target_cluster);
        if let Some(stream) = self
            .streams
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            stream.enqueue_task(task);
        }
    }

    pub fn process_replication(&self) -> u64 {
        let streams = self.streams.read().unwrap_or_else(|e| e.into_inner());
        let mut processed = 0u64;
        for stream in streams.values() {
            while let Some(_task) = stream.process_next() {
                processed += 1;
            }
        }
        self.stats
            .total_tasks_replicated
            .fetch_add(processed, Ordering::Relaxed);
        processed
    }

    pub fn cluster_status(&self) -> Vec<ReplicationClusterStatus> {
        let clusters = self.clusters.read().unwrap_or_else(|e| e.into_inner());
        let streams = self.streams.read().unwrap_or_else(|e| e.into_inner());
        clusters
            .values()
            .map(|c| {
                let _stream_key = format!("{}->", c.cluster_name);
                let connected = streams
                    .values()
                    .any(|s| s.source_cluster == c.cluster_name && s.is_connected());
                let lag = streams
                    .values()
                    .filter(|s| s.source_cluster == c.cluster_name)
                    .map(|s| s.pending_count() as u64)
                    .sum();
                ReplicationClusterStatus {
                    cluster_name: c.cluster_name.clone(),
                    connected,
                    replication_lag: lag,
                    last_replication_timestamp: now_millis(),
                    tasks_pending: lag,
                    tasks_per_second: 0.0,
                }
            })
            .collect()
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// ═══════════════════════════════════════════════════════════════════════════════
// Replication Task Serialization
// ═══════════════════════════════════════════════════════════════════════════════

/// Encode a ReplicationTask to bytes for journal storage.
///
/// Format: `[task_type: u8][version: i64][created_at: i64][status: u8]`
/// `[task_id_len: u16][task_id][source_len: u16][source]`
/// `[target_len: u16][target][ns_len: u16][ns][wf_len: u16][wf][run_len: u16][run]`
fn encode_replication_task(task: &ReplicationTask) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);
    buf.push(task.task_type as u8);
    buf.extend_from_slice(&task.version.to_le_bytes());
    buf.extend_from_slice(&task.created_at.to_le_bytes());
    buf.push(task.status as u8);
    write_str(&mut buf, &task.task_id);
    write_str(&mut buf, &task.source_cluster);
    write_str(&mut buf, &task.target_cluster);
    write_str(&mut buf, &task.namespace_id);
    write_str(&mut buf, &task.workflow_id);
    write_str(&mut buf, &task.run_id);
    buf
}

/// Decode a ReplicationTask from bytes. Returns None if data is corrupt.
fn decode_replication_task(data: &[u8]) -> Option<ReplicationTask> {
    if data.len() < 1 + 8 + 8 + 1 {
        return None;
    }
    let mut pos = 0;
    let task_type_byte = data[pos];
    pos += 1;
    let task_type = match task_type_byte {
        0 => ReplicationTaskType::SyncActivity,
        1 => ReplicationTaskType::SyncWorkflowState,
        2 => ReplicationTaskType::HistoryReplication,
        3 => ReplicationTaskType::NamespaceReplication,
        4 => ReplicationTaskType::SyncHsmState,
        5 => ReplicationTaskType::BackfillHistory,
        6 => ReplicationTaskType::SyncVersionedTransition,
        _ => return None,
    };
    let version = i64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let created_at = i64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let status_byte = data[pos];
    pos += 1;
    let status = match status_byte {
        0 => ReplicationTaskStatus::Pending,
        1 => ReplicationTaskStatus::InProgress,
        2 => ReplicationTaskStatus::Completed,
        3 => ReplicationTaskStatus::Failed,
        4 => ReplicationTaskStatus::Retrying,
        _ => return None,
    };
    let task_id = read_str(data, &mut pos)?;
    let source_cluster = read_str(data, &mut pos)?;
    let target_cluster = read_str(data, &mut pos)?;
    let namespace_id = read_str(data, &mut pos)?;
    let workflow_id = read_str(data, &mut pos)?;
    let run_id = read_str(data, &mut pos)?;

    Some(ReplicationTask {
        task_id,
        task_type,
        source_cluster,
        target_cluster,
        namespace_id,
        workflow_id,
        run_id,
        version,
        created_at,
        status,
    })
}

fn write_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u16).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn read_str(data: &[u8], pos: &mut usize) -> Option<String> {
    if *pos + 2 > data.len() {
        return None;
    }
    let len = u16::from_le_bytes(data[*pos..*pos + 2].try_into().ok()?) as usize;
    *pos += 2;
    if *pos + len > data.len() {
        return None;
    }
    let s = String::from_utf8(data[*pos..*pos + len].to_vec()).ok()?;
    *pos += len;
    Some(s)
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replication_stream() {
        let stream = ReplicationStream::new("us-east", "eu-west");
        assert!(stream.is_connected());
        let task = ReplicationTask {
            task_id: "t1".into(),
            task_type: ReplicationTaskType::HistoryReplication,
            source_cluster: "us-east".into(),
            target_cluster: "eu-west".into(),
            namespace_id: "ns1".into(),
            workflow_id: "wf1".into(),
            run_id: "r1".into(),
            version: 1,
            created_at: 0,
            status: ReplicationTaskStatus::Pending,
        };
        stream.enqueue_task(task);
        assert_eq!(stream.pending_count(), 1);
        let processed = stream.process_next();
        assert!(processed.is_some());
        assert_eq!(stream.pending_count(), 0);
    }

    #[test]
    fn test_stream_disconnect_reconnect() {
        let stream = ReplicationStream::new("a", "b");
        stream.disconnect();
        assert!(!stream.is_connected());
        stream.reconnect();
        assert!(stream.is_connected());
    }

    #[test]
    fn test_conflict_resolver_highest_version() {
        let resolver = ConflictResolver::new(ConflictResolutionPolicy::HighestVersionWins);
        let id = resolver.detect_conflict("ns1", "wf1", 5, 3);
        let resolution = resolver.resolve_conflict(&id).unwrap();
        assert!(matches!(resolution, ConflictResolution::LocalWins { .. }));
    }

    #[test]
    fn test_conflict_resolver_remote_wins() {
        let resolver = ConflictResolver::new(ConflictResolutionPolicy::HighestVersionWins);
        let id = resolver.detect_conflict("ns1", "wf1", 2, 10);
        let resolution = resolver.resolve_conflict(&id).unwrap();
        assert!(matches!(resolution, ConflictResolution::RemoteWins { .. }));
    }

    #[test]
    fn test_conflict_resolver_manual() {
        let resolver = ConflictResolver::new(ConflictResolutionPolicy::Manual);
        let id = resolver.detect_conflict("ns1", "wf1", 1, 1);
        let resolution = resolver.resolve_conflict(&id).unwrap();
        assert!(matches!(
            resolution,
            ConflictResolution::ManualIntervention { .. }
        ));
    }

    #[test]
    fn test_replication_manager() {
        let mgr = ReplicationManager::new();
        mgr.register_cluster(ClusterReplicationConfig {
            cluster_name: "us-east".into(),
            cluster_id: 1,
            initial_failover_version: 1,
            is_global_namespace_enabled: true,
            is_connection_enabled: true,
        });
        mgr.register_cluster(ClusterReplicationConfig {
            cluster_name: "eu-west".into(),
            cluster_id: 2,
            initial_failover_version: 2,
            is_global_namespace_enabled: true,
            is_connection_enabled: true,
        });
        let stream = mgr.create_stream("us-east", "eu-west");
        let task = ReplicationTask {
            task_id: "t1".into(),
            task_type: ReplicationTaskType::SyncActivity,
            source_cluster: "us-east".into(),
            target_cluster: "eu-west".into(),
            namespace_id: "ns".into(),
            workflow_id: "wf".into(),
            run_id: "r".into(),
            version: 1,
            created_at: 0,
            status: ReplicationTaskStatus::Pending,
        };
        mgr.replicate_task(task);
        assert_eq!(stream.pending_count(), 1);
        let processed = mgr.process_replication();
        assert_eq!(processed, 1);
    }

    #[test]
    fn test_cluster_status() {
        let mgr = ReplicationManager::new();
        mgr.register_cluster(ClusterReplicationConfig {
            cluster_name: "cluster-a".into(),
            cluster_id: 1,
            initial_failover_version: 1,
            is_global_namespace_enabled: true,
            is_connection_enabled: true,
        });
        let status = mgr.cluster_status();
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].cluster_name, "cluster-a");
    }

    #[test]
    fn test_encode_decode_replication_task() {
        let task = ReplicationTask {
            task_id: "task-42".into(),
            task_type: ReplicationTaskType::HistoryReplication,
            source_cluster: "us-east".into(),
            target_cluster: "eu-west".into(),
            namespace_id: "ns-1".into(),
            workflow_id: "wf-abc".into(),
            run_id: "run-xyz".into(),
            version: 7,
            created_at: 1700000000000,
            status: ReplicationTaskStatus::Pending,
        };
        let encoded = encode_replication_task(&task);
        let decoded = decode_replication_task(&encoded).unwrap();
        assert_eq!(decoded.task_id, "task-42");
        assert_eq!(decoded.task_type, ReplicationTaskType::HistoryReplication);
        assert_eq!(decoded.source_cluster, "us-east");
        assert_eq!(decoded.target_cluster, "eu-west");
        assert_eq!(decoded.namespace_id, "ns-1");
        assert_eq!(decoded.workflow_id, "wf-abc");
        assert_eq!(decoded.run_id, "run-xyz");
        assert_eq!(decoded.version, 7);
        assert_eq!(decoded.created_at, 1700000000000);
        assert_eq!(decoded.status, ReplicationTaskStatus::Pending);
    }

    #[test]
    fn test_durable_replication_stream() {
        let dir = std::env::temp_dir().join("velo_repl_test_durable");
        let _ = std::fs::remove_dir_all(&dir);
        let jm = Arc::new(KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap());

        let mut stream = ReplicationStream::new("us-east", "eu-west");
        stream.attach_journal(jm.clone(), 0xE91);
        assert!(stream.has_durable_journal());

        // Enqueue two tasks
        let task1 = ReplicationTask {
            task_id: "t1".into(),
            task_type: ReplicationTaskType::SyncActivity,
            source_cluster: "us-east".into(),
            target_cluster: "eu-west".into(),
            namespace_id: "ns".into(),
            workflow_id: "wf1".into(),
            run_id: "r1".into(),
            version: 1,
            created_at: 0,
            status: ReplicationTaskStatus::Pending,
        };
        let task2 = ReplicationTask {
            task_id: "t2".into(),
            task_type: ReplicationTaskType::HistoryReplication,
            source_cluster: "us-east".into(),
            target_cluster: "eu-west".into(),
            namespace_id: "ns".into(),
            workflow_id: "wf2".into(),
            run_id: "r2".into(),
            version: 2,
            created_at: 0,
            status: ReplicationTaskStatus::Pending,
        };
        stream.enqueue_task(task1);
        stream.enqueue_task(task2);
        assert_eq!(stream.pending_count(), 2);

        // Process one task (acks it in journal)
        let processed = stream.process_next().unwrap();
        assert_eq!(processed.task_id, "t1");
        assert_eq!(stream.pending_count(), 1);

        // Simulate crash: create a new stream and recover from journal
        let mut recovered_stream = ReplicationStream::new("us-east", "eu-west");
        recovered_stream.attach_journal(jm.clone(), 0xE91);
        let count = recovered_stream.recover_from_journal().unwrap();
        // t1 was enqueued then acked, t2 was enqueued but not acked → 1 recovered
        assert_eq!(count, 1);
        assert_eq!(recovered_stream.pending_count(), 1);
        let pending = recovered_stream
            .pending_tasks
            .read()
            .unwrap_or_else(|e| e.into_inner());
        assert_eq!(pending[0].task_id, "t2");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_no_journal_no_persist() {
        let stream = ReplicationStream::new("a", "b");
        assert!(!stream.has_durable_journal());
        // recover_from_journal should return 0 with no journal
        let count = stream.recover_from_journal().unwrap();
        assert_eq!(count, 0);
    }
}
