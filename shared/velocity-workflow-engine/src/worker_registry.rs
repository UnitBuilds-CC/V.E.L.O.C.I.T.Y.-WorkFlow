//! Worker registry — tracks connected workers, their task queue affinities,
//! heartbeats, health status, capacity, and load metrics.
//! Enables intelligent load-aware task dispatch.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use crate::keyed_journal::KeyedJournalManager;

/// A registered worker with its capabilities and health state.
#[derive(Debug, Clone)]
pub struct WorkerInfo {
    pub worker_id: u64,
    pub address: String,
    pub task_queue_hashes: HashSet<u64>,
    pub capabilities: Vec<String>,
    pub registered_at_ms: u64,
    pub last_heartbeat_ms: u64,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub status: WorkerStatus,
    pub version: String,
    /// Maximum concurrent tasks this worker can handle.
    pub max_concurrent_tasks: u32,
    /// Current number of in-flight tasks.
    pub current_load: u32,
    /// Sticky queue hash for cache affinity (last dispatched queue).
    pub sticky_queue_hash: u64,
    /// Total tasks dispatched to this worker (for load balancing).
    pub total_dispatched: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStatus {
    Active,
    Draining,
    Offline,
    Unhealthy,
}

/// Worker registry managing all connected workers.
///
/// ## Durable Registry
///
/// When a `KeyedJournalManager` is attached via `attach_journal()`, structural
/// changes (register, unregister, status changes) are persisted to the journal.
/// On restart, call `recover_from_journal()` to rebuild the in-memory registry.
///
/// High-frequency data (heartbeats, task counters, load) is intentionally NOT
/// persisted — workers re-establish these on reconnect.
pub struct WorkerRegistry {
    workers: RwLock<HashMap<u64, WorkerInfo>>,
    /// Reverse index: task_queue_hash → set of worker_ids that can handle it
    queue_to_workers: RwLock<HashMap<u64, HashSet<u64>>>,
    next_worker_id: AtomicU64,
    start_time: Instant,
    /// Round-robin counter for load-balanced dispatch.
    #[allow(dead_code)]
    dispatch_counter: AtomicU64,
    /// Optional durable journal for persisting structural changes.
    journal_manager: Option<Arc<KeyedJournalManager>>,
    journal_key: u64,
}

/// Journal op_types for worker registry entries.
const OP_REGISTER: u8 = 20;
const OP_UNREGISTER: u8 = 21;
const OP_STATUS_CHANGE: u8 = 22;

impl WorkerRegistry {
    pub fn new() -> Self {
        Self {
            workers: RwLock::new(HashMap::new()),
            queue_to_workers: RwLock::new(HashMap::new()),
            next_worker_id: AtomicU64::new(1),
            start_time: Instant::now(),
            dispatch_counter: AtomicU64::new(0),
            journal_manager: None,
            journal_key: 0,
        }
    }

    /// Attach a durable journal for persisting structural changes.
    ///
    /// Once attached, register/unregister/status changes are written to the
    /// journal. Call `recover_from_journal()` on startup to rebuild state.
    pub fn attach_journal(&mut self, journal_manager: Arc<KeyedJournalManager>, journal_key: u64) {
        self.journal_manager = Some(journal_manager);
        self.journal_key = journal_key;
    }

    /// Check if a durable journal is attached.
    pub fn has_durable_journal(&self) -> bool {
        self.journal_manager.is_some()
    }

    /// Recover the registry from the durable journal.
    ///
    /// Replays journal entries to rebuild the in-memory worker map.
    /// Returns the number of workers recovered.
    pub fn recover_from_journal(&self) -> std::io::Result<usize> {
        let jm = match &self.journal_manager {
            Some(jm) => jm,
            None => return Ok(0),
        };
        let journal = jm.get_journal(self.journal_key)?;
        let entries = journal.replay()?;

        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        let mut q2w = self
            .queue_to_workers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let mut max_id = 0u64;

        for entry in &entries {
            match entry.op_type {
                OP_REGISTER => {
                    if let Some(info) = decode_worker_info(&entry.input) {
                        if info.worker_id > max_id {
                            max_id = info.worker_id;
                        }
                        // Update reverse index
                        for &h in &info.task_queue_hashes {
                            q2w.entry(h).or_default().insert(info.worker_id);
                        }
                        workers.insert(info.worker_id, info);
                    }
                }
                OP_UNREGISTER => {
                    if entry.input.len() >= 8 {
                        let wid = u64::from_le_bytes(entry.input[..8].try_into().unwrap_or([0; 8]));
                        if let Some(info) = workers.remove(&wid) {
                            for h in &info.task_queue_hashes {
                                if let Some(set) = q2w.get_mut(h) {
                                    set.remove(&wid);
                                    if set.is_empty() {
                                        q2w.remove(h);
                                    }
                                }
                            }
                        }
                    }
                }
                OP_STATUS_CHANGE => {
                    if entry.input.len() >= 9 {
                        let wid = u64::from_le_bytes(entry.input[..8].try_into().unwrap_or([0; 8]));
                        let status_byte = entry.input[8];
                        if let Some(info) = workers.get_mut(&wid) {
                            info.status = match status_byte {
                                0 => WorkerStatus::Active,
                                1 => WorkerStatus::Draining,
                                2 => WorkerStatus::Offline,
                                3 => WorkerStatus::Unhealthy,
                                _ => continue,
                            };
                        }
                    }
                }
                _ => {}
            }
        }

        // Advance the worker ID counter past any recovered IDs
        if max_id > 0 {
            self.next_worker_id.store(max_id + 1, Ordering::Relaxed);
        }

        Ok(workers.len())
    }

    fn now_ms(&self) -> u64 {
        self.start_time.elapsed().as_millis() as u64
    }

    /// Register a new worker with default capacity.
    pub fn register_worker(
        &self,
        address: &str,
        task_queue_hashes: &[u64],
        capabilities: &[String],
        version: &str,
    ) -> u64 {
        self.register_worker_with_capacity(address, task_queue_hashes, capabilities, version, 100)
    }

    /// Register a new worker with explicit max concurrent tasks.
    pub fn register_worker_with_capacity(
        &self,
        address: &str,
        task_queue_hashes: &[u64],
        capabilities: &[String],
        version: &str,
        max_concurrent: u32,
    ) -> u64 {
        let worker_id = self.next_worker_id.fetch_add(1, Ordering::Relaxed);
        let now = self.now_ms();

        let mut tq_hashes = HashSet::new();
        for &h in task_queue_hashes {
            tq_hashes.insert(h);
        }

        let info = WorkerInfo {
            worker_id,
            address: address.to_string(),
            task_queue_hashes: tq_hashes.clone(),
            capabilities: capabilities.to_vec(),
            registered_at_ms: now,
            last_heartbeat_ms: now,
            tasks_completed: 0,
            tasks_failed: 0,
            status: WorkerStatus::Active,
            version: version.to_string(),
            max_concurrent_tasks: max_concurrent,
            current_load: 0,
            sticky_queue_hash: 0,
            total_dispatched: 0,
        };

        self.workers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(worker_id, info.clone());

        // Persist registration to journal
        if let Some(ref jm) = self.journal_manager {
            let encoded = encode_worker_info(&info);
            let _ = jm.append(self.journal_key, OP_REGISTER, &encoded, &[]);
        }

        // Update reverse index
        let mut q2w = self
            .queue_to_workers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        for &h in &tq_hashes {
            q2w.entry(h).or_default().insert(worker_id);
        }

        worker_id
    }

    /// Unregister a worker, removing it from all queue assignments.
    pub fn unregister_worker(&self, worker_id: u64) -> bool {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.remove(&worker_id) {
            // Persist unregistration to journal
            if let Some(ref jm) = self.journal_manager {
                let _ = jm.append(
                    self.journal_key,
                    OP_UNREGISTER,
                    &worker_id.to_le_bytes(),
                    &[],
                );
            }
            // Clean up reverse index
            let mut q2w = self
                .queue_to_workers
                .write()
                .unwrap_or_else(|e| e.into_inner());
            for h in &info.task_queue_hashes {
                if let Some(set) = q2w.get_mut(h) {
                    set.remove(&worker_id);
                    if set.is_empty() {
                        q2w.remove(h);
                    }
                }
            }
            true
        } else {
            false
        }
    }

    /// Record a heartbeat from a worker, keeping it alive.
    pub fn heartbeat(&self, worker_id: u64) -> bool {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.last_heartbeat_ms = self.now_ms();
            if info.status == WorkerStatus::Unhealthy {
                info.status = WorkerStatus::Active;
            }
            true
        } else {
            false
        }
    }

    /// Record a task completion for a worker. Decreases load.
    pub fn record_task_completed(&self, worker_id: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.tasks_completed += 1;
            info.current_load = info.current_load.saturating_sub(1);
        }
    }

    /// Record a task failure for a worker. Decreases load.
    pub fn record_task_failed(&self, worker_id: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.tasks_failed += 1;
            info.current_load = info.current_load.saturating_sub(1);
        }
    }

    /// Record a task dispatch to a worker. Increases load.
    pub fn record_task_dispatched(&self, worker_id: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.current_load += 1;
            info.total_dispatched += 1;
        }
    }

    /// Set worker status (e.g., Draining for graceful shutdown).
    pub fn set_worker_status(&self, worker_id: u64, status: WorkerStatus) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.status = status;
            // Persist status change to journal
            if let Some(ref jm) = self.journal_manager {
                let mut input = Vec::with_capacity(9);
                input.extend_from_slice(&worker_id.to_le_bytes());
                input.push(status as u8);
                let _ = jm.append(self.journal_key, OP_STATUS_CHANGE, &input, &[]);
            }
        }
    }

    /// Add a task queue hash to a worker's capabilities.
    pub fn add_task_queue(&self, worker_id: u64, tq_hash: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.task_queue_hashes.insert(tq_hash);
        }
        let mut q2w = self
            .queue_to_workers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        q2w.entry(tq_hash).or_default().insert(worker_id);
    }

    /// Remove a task queue hash from a worker's capabilities.
    pub fn remove_task_queue(&self, worker_id: u64, tq_hash: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.task_queue_hashes.remove(&tq_hash);
        }
        let mut q2w = self
            .queue_to_workers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(set) = q2w.get_mut(&tq_hash) {
            set.remove(&worker_id);
        }
    }

    /// Get workers that can handle a specific task queue.
    pub fn get_workers_for_queue(&self, tq_hash: u64) -> Vec<u64> {
        let q2w = self
            .queue_to_workers
            .read()
            .unwrap_or_else(|e| e.into_inner());
        q2w.get(&tq_hash)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Get workers with available capacity for a task queue.
    pub fn get_available_workers(&self, tq_hash: u64) -> Vec<u64> {
        let workers = self.workers.read().unwrap_or_else(|e| e.into_inner());
        let q2w = self
            .queue_to_workers
            .read()
            .unwrap_or_else(|e| e.into_inner());
        q2w.get(&tq_hash)
            .map(|set| {
                set.iter()
                    .copied()
                    .filter(|wid| {
                        workers
                            .get(wid)
                            .map(|w| {
                                w.status == WorkerStatus::Active
                                    && w.current_load < w.max_concurrent_tasks
                            })
                            .unwrap_or(false)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Select the best worker for a task using load-aware dispatch.
    /// Prefers: 1) workers with sticky affinity, 2) least-loaded workers, 3) round-robin.
    pub fn select_worker(&self, tq_hash: u64) -> Option<u64> {
        let workers = self.workers.read().unwrap_or_else(|e| e.into_inner());
        let q2w = self
            .queue_to_workers
            .read()
            .unwrap_or_else(|e| e.into_inner());

        let candidates = q2w.get(&tq_hash)?;
        let mut best: Option<(u64, (u32, u64))> = None; // (worker_id, (score_load, total_dispatched))

        for &wid in candidates {
            if let Some(w) = workers.get(&wid) {
                if w.status != WorkerStatus::Active {
                    continue;
                }
                if w.current_load >= w.max_concurrent_tasks {
                    continue;
                }

                // Prefer sticky affinity: 0 penalty if matching, 1 penalty otherwise
                let affinity_penalty = if w.sticky_queue_hash == tq_hash {
                    0u32
                } else {
                    1u32
                };
                let score = (w.current_load + affinity_penalty, w.total_dispatched);

                if best
                    .as_ref()
                    .map_or(true, |(_, best_score)| score < *best_score)
                {
                    best = Some((wid, score));
                }
            }
        }

        best.map(|(wid, _)| wid)
    }

    /// Check if a specific worker has capacity for more tasks.
    pub fn has_capacity(&self, worker_id: u64) -> bool {
        let workers = self.workers.read().unwrap_or_else(|e| e.into_inner());
        workers
            .get(&worker_id)
            .map(|w| w.status == WorkerStatus::Active && w.current_load < w.max_concurrent_tasks)
            .unwrap_or(false)
    }

    /// Drain a worker — stop dispatching new tasks but let in-flight complete.
    pub fn drain_worker(&self, worker_id: u64) -> bool {
        self.set_worker_status(worker_id, WorkerStatus::Draining);
        true
    }

    /// Set sticky queue affinity for a worker.
    pub fn set_sticky_queue(&self, worker_id: u64, tq_hash: u64) {
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        if let Some(info) = workers.get_mut(&worker_id) {
            info.sticky_queue_hash = tq_hash;
        }
    }

    /// Get info for a specific worker.
    pub fn get_worker(&self, worker_id: u64) -> Option<WorkerInfo> {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&worker_id)
            .cloned()
    }

    /// Total number of registered workers.
    pub fn worker_count(&self) -> usize {
        self.workers.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Count of active workers.
    pub fn active_worker_count(&self) -> usize {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|w| w.status == WorkerStatus::Active)
            .count()
    }

    /// Count of draining workers.
    pub fn draining_worker_count(&self) -> usize {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|w| w.status == WorkerStatus::Draining)
            .count()
    }

    /// List all worker IDs.
    pub fn list_worker_ids(&self) -> Vec<u64> {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .copied()
            .collect()
    }

    /// Detect workers that haven't heartbeated within the timeout and mark them unhealthy.
    pub fn detect_stale_workers(&self, timeout_ms: u64) -> Vec<u64> {
        let now = self.now_ms();
        let mut stale = Vec::new();
        let mut workers = self.workers.write().unwrap_or_else(|e| e.into_inner());
        for info in workers.values_mut() {
            if info.status == WorkerStatus::Active
                && now.saturating_sub(info.last_heartbeat_ms) > timeout_ms
            {
                info.status = WorkerStatus::Unhealthy;
                stale.push(info.worker_id);
            }
        }
        stale
    }

    /// Get total tasks completed across all workers.
    pub fn total_tasks_completed(&self) -> u64 {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|w| w.tasks_completed)
            .sum()
    }

    /// Get total tasks failed across all workers.
    pub fn total_tasks_failed(&self) -> u64 {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|w| w.tasks_failed)
            .sum()
    }

    /// Get total current load across all workers.
    pub fn total_current_load(&self) -> u32 {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|w| w.current_load)
            .sum()
    }

    /// Get total capacity across all active workers.
    pub fn total_capacity(&self) -> u32 {
        self.workers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|w| w.status == WorkerStatus::Active)
            .map(|w| w.max_concurrent_tasks.saturating_sub(w.current_load))
            .sum()
    }

    /// Get the average load percentage across all active workers (0-100).
    pub fn average_load_percent(&self) -> u32 {
        let workers = self.workers.read().unwrap_or_else(|e| e.into_inner());
        let active: Vec<_> = workers
            .values()
            .filter(|w| w.status == WorkerStatus::Active && w.max_concurrent_tasks > 0)
            .collect();
        if active.is_empty() {
            return 0;
        }
        let total_pct: u64 = active
            .iter()
            .map(|w| (w.current_load as u64 * 100) / w.max_concurrent_tasks as u64)
            .sum();
        (total_pct / active.len() as u64) as u32
    }
}

impl Default for WorkerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Worker Info Serialization
// ═══════════════════════════════════════════════════════════════════════════════

/// Encode a WorkerInfo to bytes for journal storage.
fn encode_worker_info(info: &WorkerInfo) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);
    buf.extend_from_slice(&info.worker_id.to_le_bytes());
    write_str(&mut buf, &info.address);
    // Task queue hashes
    buf.extend_from_slice(&(info.task_queue_hashes.len() as u16).to_le_bytes());
    for &h in &info.task_queue_hashes {
        buf.extend_from_slice(&h.to_le_bytes());
    }
    // Capabilities
    buf.extend_from_slice(&(info.capabilities.len() as u16).to_le_bytes());
    for cap in &info.capabilities {
        write_str(&mut buf, cap);
    }
    buf.extend_from_slice(&info.registered_at_ms.to_le_bytes());
    buf.extend_from_slice(&info.last_heartbeat_ms.to_le_bytes());
    buf.extend_from_slice(&info.tasks_completed.to_le_bytes());
    buf.extend_from_slice(&info.tasks_failed.to_le_bytes());
    buf.push(info.status as u8);
    write_str(&mut buf, &info.version);
    buf.extend_from_slice(&info.max_concurrent_tasks.to_le_bytes());
    buf.extend_from_slice(&info.current_load.to_le_bytes());
    buf.extend_from_slice(&info.sticky_queue_hash.to_le_bytes());
    buf.extend_from_slice(&info.total_dispatched.to_le_bytes());
    buf
}

/// Decode a WorkerInfo from bytes. Returns None if data is corrupt.
fn decode_worker_info(data: &[u8]) -> Option<WorkerInfo> {
    if data.len() < 8 {
        return None;
    }
    let mut pos = 0;
    let worker_id = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let address = read_str(data, &mut pos)?;

    // Task queue hashes
    if pos + 2 > data.len() {
        return None;
    }
    let tq_count = u16::from_le_bytes(data[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    let mut task_queue_hashes = HashSet::new();
    for _ in 0..tq_count {
        if pos + 8 > data.len() {
            return None;
        }
        let h = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
        pos += 8;
        task_queue_hashes.insert(h);
    }

    // Capabilities
    if pos + 2 > data.len() {
        return None;
    }
    let cap_count = u16::from_le_bytes(data[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    let mut capabilities = Vec::with_capacity(cap_count);
    for _ in 0..cap_count {
        capabilities.push(read_str(data, &mut pos)?);
    }

    if pos + 41 > data.len() {
        return None;
    }
    let registered_at_ms = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let last_heartbeat_ms = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let tasks_completed = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let tasks_failed = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let status_byte = data[pos];
    pos += 1;
    let status = match status_byte {
        0 => WorkerStatus::Active,
        1 => WorkerStatus::Draining,
        2 => WorkerStatus::Offline,
        3 => WorkerStatus::Unhealthy,
        _ => return None,
    };
    let version = read_str(data, &mut pos)?;
    if pos + 20 > data.len() {
        return None;
    }
    let max_concurrent_tasks = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?);
    pos += 4;
    let current_load = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?);
    pos += 4;
    let sticky_queue_hash = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
    pos += 8;
    let total_dispatched = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);

    Some(WorkerInfo {
        worker_id,
        address,
        task_queue_hashes,
        capabilities,
        registered_at_ms,
        last_heartbeat_ms,
        tasks_completed,
        tasks_failed,
        status,
        version,
        max_concurrent_tasks,
        current_load,
        sticky_queue_hash,
        total_dispatched,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_register_and_unregister() {
        let reg = WorkerRegistry::new();
        let wid = reg.register_worker("127.0.0.1:5000", &[42, 43], &["workflow".into()], "1.0");
        assert!(wid > 0);
        assert_eq!(reg.worker_count(), 1);
        assert_eq!(reg.active_worker_count(), 1);

        let info = reg.get_worker(wid).unwrap();
        assert_eq!(info.address, "127.0.0.1:5000");
        assert!(info.task_queue_hashes.contains(&42));

        assert!(reg.unregister_worker(wid));
        assert_eq!(reg.worker_count(), 0);
    }

    #[test]
    fn test_heartbeat_and_stale_detection() {
        let reg = WorkerRegistry::new();
        let wid = reg.register_worker("127.0.0.1:5000", &[10], &[], "1.0");
        assert!(reg.heartbeat(wid));

        // No stale workers immediately
        let stale = reg.detect_stale_workers(1000);
        assert!(stale.is_empty());
    }

    #[test]
    fn test_workers_for_queue() {
        let reg = WorkerRegistry::new();
        let w1 = reg.register_worker("addr1", &[100], &[], "1.0");
        let w2 = reg.register_worker("addr2", &[100, 200], &[], "1.0");
        let _w3 = reg.register_worker("addr3", &[200], &[], "1.0");

        let workers_100 = reg.get_workers_for_queue(100);
        assert_eq!(workers_100.len(), 2);
        assert!(workers_100.contains(&w1));
        assert!(workers_100.contains(&w2));

        let workers_200 = reg.get_workers_for_queue(200);
        assert_eq!(workers_200.len(), 2);

        let workers_300 = reg.get_workers_for_queue(300);
        assert!(workers_300.is_empty());
    }

    #[test]
    fn test_task_counters() {
        let reg = WorkerRegistry::new();
        let wid = reg.register_worker("addr", &[1], &[], "1.0");
        reg.record_task_completed(wid);
        reg.record_task_completed(wid);
        reg.record_task_failed(wid);

        let info = reg.get_worker(wid).unwrap();
        assert_eq!(info.tasks_completed, 2);
        assert_eq!(info.tasks_failed, 1);
        assert_eq!(reg.total_tasks_completed(), 2);
    }

    #[test]
    fn test_capacity_tracking() {
        let reg = WorkerRegistry::new();
        let wid = reg.register_worker_with_capacity("addr", &[1], &[], "1.0", 5);

        assert!(reg.has_capacity(wid));
        // Dispatch 5 tasks
        for _ in 0..5 {
            reg.record_task_dispatched(wid);
        }
        assert!(!reg.has_capacity(wid)); // Full

        // Complete one
        reg.record_task_completed(wid);
        assert!(reg.has_capacity(wid)); // Has room again

        let info = reg.get_worker(wid).unwrap();
        assert_eq!(info.current_load, 4);
    }

    #[test]
    fn test_load_aware_dispatch() {
        let reg = WorkerRegistry::new();
        let w1 = reg.register_worker_with_capacity("addr1", &[100], &[], "1.0", 10);
        let w2 = reg.register_worker_with_capacity("addr2", &[100], &[], "1.0", 10);

        // Load up w1
        for _ in 0..5 {
            reg.record_task_dispatched(w1);
        }
        // w2 has 0 load

        let selected = reg.select_worker(100).unwrap();
        assert_eq!(selected, w2); // Should pick less loaded worker
    }

    #[test]
    fn test_get_available_workers() {
        let reg = WorkerRegistry::new();
        let w1 = reg.register_worker_with_capacity("addr1", &[100], &[], "1.0", 2);
        let _w2 = reg.register_worker_with_capacity("addr2", &[100], &[], "1.0", 1);

        // Fill w2
        reg.record_task_dispatched(_w2);
        reg.record_task_dispatched(_w2); // Wait, max is 1, so this is over capacity

        let available = reg.get_available_workers(100);
        assert!(available.contains(&w1));
        // w2 is at capacity (load=2, max=1)
    }

    #[test]
    fn test_drain_worker() {
        let reg = WorkerRegistry::new();
        let wid = reg.register_worker("addr", &[1], &[], "1.0");
        assert_eq!(reg.active_worker_count(), 1);

        reg.drain_worker(wid);
        assert_eq!(reg.active_worker_count(), 0);
        assert_eq!(reg.draining_worker_count(), 1);

        // Drained worker should not be selected
        assert!(reg.select_worker(1).is_none());
    }

    #[test]
    fn test_sticky_affinity() {
        let reg = WorkerRegistry::new();
        let w1 = reg.register_worker_with_capacity("addr1", &[100], &[], "1.0", 10);
        let _w2 = reg.register_worker_with_capacity("addr2", &[100], &[], "1.0", 10);

        // Set sticky affinity for w1 to queue 100
        reg.set_sticky_queue(w1, 100);

        // Both have 0 load, but w1 has sticky affinity
        let selected = reg.select_worker(100).unwrap();
        assert_eq!(selected, w1);
    }

    #[test]
    fn test_total_load_and_capacity() {
        let reg = WorkerRegistry::new();
        let w1 = reg.register_worker_with_capacity("addr1", &[1], &[], "1.0", 10);
        let w2 = reg.register_worker_with_capacity("addr2", &[2], &[], "1.0", 20);

        reg.record_task_dispatched(w1);
        reg.record_task_dispatched(w1);
        reg.record_task_dispatched(w2);

        assert_eq!(reg.total_current_load(), 3);
        assert_eq!(reg.total_capacity(), 27); // (10-2) + (20-1) = 8 + 19 = 27
    }

    #[test]
    fn test_encode_decode_worker_info() {
        let mut tq = HashSet::new();
        tq.insert(100);
        tq.insert(200);
        let info = WorkerInfo {
            worker_id: 42,
            address: "10.0.0.1:8080".into(),
            task_queue_hashes: tq,
            capabilities: vec!["workflow".into(), "activity".into()],
            registered_at_ms: 1000,
            last_heartbeat_ms: 2000,
            tasks_completed: 50,
            tasks_failed: 2,
            status: WorkerStatus::Active,
            version: "1.2.3".into(),
            max_concurrent_tasks: 10,
            current_load: 3,
            sticky_queue_hash: 100,
            total_dispatched: 55,
        };
        let encoded = encode_worker_info(&info);
        let decoded = decode_worker_info(&encoded).unwrap();
        assert_eq!(decoded.worker_id, 42);
        assert_eq!(decoded.address, "10.0.0.1:8080");
        assert!(decoded.task_queue_hashes.contains(&100));
        assert!(decoded.task_queue_hashes.contains(&200));
        assert_eq!(decoded.capabilities.len(), 2);
        assert_eq!(decoded.status, WorkerStatus::Active);
        assert_eq!(decoded.version, "1.2.3");
        assert_eq!(decoded.max_concurrent_tasks, 10);
        assert_eq!(decoded.current_load, 3);
    }

    #[test]
    fn test_durable_worker_registry() {
        let dir = std::env::temp_dir().join("velo_worker_registry_test");
        let _ = std::fs::remove_dir_all(&dir);
        let jm = Arc::new(KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap());

        // Register workers and persist
        let mut reg = WorkerRegistry::new();
        reg.attach_journal(jm.clone(), 0xAA01);
        assert!(reg.has_durable_journal());

        let w1 = reg.register_worker("addr1", &[100, 200], &["workflow".into()], "1.0");
        let w2 = reg.register_worker("addr2", &[200], &[], "1.0");
        assert_eq!(reg.worker_count(), 2);

        // Unregister w1
        reg.unregister_worker(w1);
        assert_eq!(reg.worker_count(), 1);

        // Change w2 status to Draining
        reg.set_worker_status(w2, WorkerStatus::Draining);

        // Simulate crash: create a new registry and recover
        let recovered = WorkerRegistry::new();
        // Need to attach journal to the new registry — but it's immutable
        // So we use a mutable binding
        let mut recovered = recovered;
        recovered.attach_journal(jm.clone(), 0xAA01);
        let count = recovered.recover_from_journal().unwrap();
        // w1 was registered then unregistered, w2 was registered then set to Draining
        assert_eq!(count, 1);
        assert_eq!(recovered.worker_count(), 1);
        let info = recovered.get_worker(w2).unwrap();
        assert_eq!(info.status, WorkerStatus::Draining);
        assert_eq!(info.address, "addr2");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_no_journal_no_persist() {
        let reg = WorkerRegistry::new();
        assert!(!reg.has_durable_journal());
        let count = reg.recover_from_journal().unwrap();
        assert_eq!(count, 0);
    }
}
