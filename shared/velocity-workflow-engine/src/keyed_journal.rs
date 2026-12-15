//! Per-key durable journal for keyed services.
//!
//! Matches Restate's durability model: each keyed service has its own append-only
//! journal. State mutations are persisted to the journal before acknowledgment.
//! On restart, state is recovered by replaying the journal entries.
//!
//! ## Architecture
//!
//! ```text
//!   ┌─────────────────────────────────────────────┐
//!   │            KeyedJournalManager               │
//!   │  ┌──────────┐ ┌──────────┐ ┌──────────┐    │
//!   │  │ key=0x01 │ │ key=0x02 │ │ key=0x03 │    │
//!   │  │ seq: 42  │ │ seq: 17  │ │ seq: 8   │    │
//!   │  │ [entry]  │ │ [entry]  │ │ [entry]  │    │
//!   │  │ [entry]  │ │ [entry]  │ │ [entry]  │    │
//!   │  │ ...      │ │ ...      │ │ ...      │    │
//!   │  └──────────┘ └──────────┘ └──────────┘    │
//!   └─────────────────────────────────────────────┘
//! ```
//!
//! ## Exactly-Once Semantics
//!
//! Each journal entry has a monotonically increasing sequence number. Before
//! processing a request, the caller checks if the sequence has already been
//! processed (dedup). If so, the cached result is returned. Otherwise, the
//! operation is executed and the result is appended to the journal.
//!
//! ## Flush Policies
//!
//! Two flush policies are supported:
//!
//! - **Strict** (default): fsync after every entry. Maximum durability — a crash
//!   after `append()` returns loses zero entries. This is the safe default.
//!
//! - **Batched**: entries are buffered in memory and fsync'd either when a
//!   threshold is reached (`max_entries`) or a time interval elapses
//!   (`max_interval_ms`). This matches Restate's batching model and gives
//!   significantly higher throughput for multi-step workloads at the cost of
//!   potentially losing up to `max_entries` unflushed entries on crash.
//!
//! The batched policy is **opt-in** — callers must explicitly configure it.
//! The default is always Strict.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

// ─── Journal Entry ────────────────────────────────────────────────────────────

/// A single entry in a per-key journal.
///
/// Format on disk:
/// ```text
/// [sequence: u64][op_type: u8][input_len: u32][input: bytes]
/// [output_len: u32][output: bytes][crc32: u32]
/// ```
#[derive(Debug, Clone)]
pub struct JournalEntry {
    /// Monotonically increasing sequence number for this key.
    pub sequence: u64,
    /// Operation type (0 = state_set, 1 = state_delete, 2 = awakeable, 3 = call).
    pub op_type: u8,
    /// Input payload (e.g., the state value being set).
    pub input: Vec<u8>,
    /// Output payload (e.g., the result of a call).
    pub output: Vec<u8>,
}

impl JournalEntry {
    /// Encode to bytes for disk storage with CRC32 integrity.
    pub fn encode(&self) -> Vec<u8> {
        let total = 8 + 1 + 4 + self.input.len() + 4 + self.output.len() + 4;
        let mut buf = Vec::with_capacity(total);
        buf.extend_from_slice(&self.sequence.to_le_bytes());
        buf.push(self.op_type);
        buf.extend_from_slice(&(self.input.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.input);
        buf.extend_from_slice(&(self.output.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.output);
        // CRC32 over everything before it
        let crc = crc32_fast(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode from bytes. Returns None if data is corrupt.
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < 8 + 1 + 4 + 4 + 4 {
            return None;
        }
        // Verify CRC32 first
        let payload_len = data.len() - 4;
        let stored_crc = u32::from_le_bytes(data[payload_len..].try_into().ok()?);
        let computed_crc = crc32_fast(&data[..payload_len]);
        if stored_crc != computed_crc {
            return None; // Corrupt entry
        }

        let mut pos = 0;
        let sequence = u64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
        pos += 8;
        let op_type = data[pos];
        pos += 1;

        let input_len = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        pos += 4;
        if pos + input_len + 4 > payload_len {
            return None;
        }
        let input = data[pos..pos + input_len].to_vec();
        pos += input_len;

        let output_len = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        pos += 4;
        if pos + output_len > payload_len {
            return None;
        }
        let output = data[pos..pos + output_len].to_vec();

        Some(Self {
            sequence,
            op_type,
            input,
            output,
        })
    }

    /// Size on disk in bytes.
    pub fn disk_size(&self) -> usize {
        8 + 1 + 4 + self.input.len() + 4 + self.output.len() + 4
    }
}

// ─── CRC32 ────────────────────────────────────────────────────────────────────

/// Fast CRC32 (IEEE polynomial) for journal integrity.
fn crc32_fast(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFFFFFF;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB88320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

// ─── Flush Policy ─────────────────────────────────────────────────────────────

/// Controls when journal entries are fsync'd to disk.
///
/// **Strict** (default) is the safe choice: every `append()` fsyncs before
/// returning. A crash loses zero entries.
///
/// **Batched** is the performance choice: entries are buffered and fsync'd in
/// groups. A crash may lose up to `max_entries` unflushed entries. This matches
/// Restate's batching model and is **opt-in**.
#[derive(Debug, Clone)]
pub enum FlushPolicy {
    /// fsync after every entry. Zero data loss on crash.
    Strict,
    /// Buffer entries and fsync in batches.
    ///
    /// - `max_entries`: fsync after this many unflushed entries.
    /// - `max_interval_ms`: fsync if this many milliseconds have elapsed since
    ///   the last fsync, even if `max_entries` hasn't been reached.
    Batched {
        max_entries: usize,
        max_interval_ms: u64,
    },
}

impl Default for FlushPolicy {
    fn default() -> Self {
        FlushPolicy::Strict
    }
}

// ─── Per-Key Journal ─────────────────────────────────────────────────────────

/// Append-only journal for a single keyed service instance.
///
/// Each key has its own journal file. Entries are appended with fsync before
/// returning to the caller, ensuring durability (when using Strict flush
/// policy). With Batched policy, entries are buffered and fsync'd in groups.
pub struct KeyedJournal {
    /// The key this journal belongs to.
    #[allow(dead_code)]
    key: u64,
    /// Current sequence number (next entry gets this + 1).
    next_sequence: AtomicU64,
    /// Buffered writer for the journal file.
    writer: Mutex<BufWriter<File>>,
    /// Path to the journal file.
    path: PathBuf,
    /// Total entries written (for metrics).
    entry_count: AtomicU64,
    /// Flush policy controlling when fsync occurs.
    flush_policy: FlushPolicy,
    /// Number of entries written since last fsync (for Batched policy).
    unflushed_count: AtomicU64,
    /// Time of last fsync (for Batched policy time-based flush).
    last_sync: Mutex<Instant>,
}

impl KeyedJournal {
    /// Open or create a journal for the given key with the default Strict flush policy.
    pub fn open(base_dir: &Path, key: u64) -> std::io::Result<Self> {
        Self::open_with_policy(base_dir, key, FlushPolicy::Strict)
    }

    /// Open or create a journal for the given key with a specific flush policy.
    pub fn open_with_policy(
        base_dir: &Path,
        key: u64,
        flush_policy: FlushPolicy,
    ) -> std::io::Result<Self> {
        let dir = base_dir.join("journals");
        fs::create_dir_all(&dir)?;

        let path = dir.join(format!("key_{:016x}.journal", key));
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        // Determine next sequence by scanning existing entries
        let (next_seq, count) = Self::scan_sequences(&path)?;

        Ok(Self {
            key,
            next_sequence: AtomicU64::new(next_seq),
            writer: Mutex::new(BufWriter::new(file)),
            path,
            entry_count: AtomicU64::new(count),
            flush_policy,
            unflushed_count: AtomicU64::new(0),
            last_sync: Mutex::new(Instant::now()),
        })
    }

    /// Scan existing journal entries to find the highest sequence number.
    fn scan_sequences(path: &Path) -> std::io::Result<(u64, u64)> {
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(_) => return Ok((1, 0)),
        };
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        let mut max_seq = 0u64;
        let mut count = 0u64;
        let mut pos = 0;

        while pos + 13 <= data.len() {
            // Minimum entry: 8 (seq) + 1 (op) + 4 (input_len) = 13 + 4 (output_len) = 17 + 4 (crc)
            let seq = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap_or([0; 8]));
            let input_len = if pos + 12 < data.len() {
                u32::from_le_bytes(data[pos + 9..pos + 13].try_into().unwrap_or([0; 4])) as usize
            } else {
                break;
            };
            if pos + 13 + input_len + 4 > data.len() {
                break;
            }
            let output_len = if pos + 13 + input_len + 4 <= data.len() {
                u32::from_le_bytes(
                    data[pos + 13 + input_len..pos + 13 + input_len + 4]
                        .try_into()
                        .unwrap_or([0; 4]),
                ) as usize
            } else {
                break;
            };
            let entry_size = 8 + 1 + 4 + input_len + 4 + output_len + 4;
            if pos + entry_size > data.len() {
                break;
            }
            if seq > max_seq {
                max_seq = seq;
            }
            count += 1;
            pos += entry_size;
        }

        Ok((max_seq + 1, count))
    }

    /// Append an entry to the journal, respecting the configured flush policy.
    ///
    /// With **Strict** policy (default): fsyncs before returning. Zero data loss.
    /// With **Batched** policy: writes to the buffer and fsyncs only when the
    /// batch threshold is reached or the time interval has elapsed.
    ///
    /// Returns the sequence number assigned to this entry.
    pub fn append(&self, op_type: u8, input: &[u8], output: &[u8]) -> std::io::Result<u64> {
        let seq = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        let entry = JournalEntry {
            sequence: seq,
            op_type,
            input: input.to_vec(),
            output: output.to_vec(),
        };
        let encoded = entry.encode();

        let mut writer = self
            .writer
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "journal lock poisoned"))?;
        writer.write_all(&encoded)?;

        match &self.flush_policy {
            FlushPolicy::Strict => {
                // fsync: ensure the entry is durable before returning
                writer.flush()?;
                writer.get_ref().sync_all()?;
            }
            FlushPolicy::Batched {
                max_entries,
                max_interval_ms,
            } => {
                let unflushed = self.unflushed_count.fetch_add(1, Ordering::Relaxed) + 1;

                // Check if we should fsync based on entry count or time interval
                let count_threshold = unflushed >= *max_entries as u64;
                let time_threshold = if *max_interval_ms > 0 {
                    self.last_sync
                        .lock()
                        .map(|t| t.elapsed().as_millis() as u64 >= *max_interval_ms)
                        .unwrap_or(false)
                } else {
                    false
                };

                if count_threshold || time_threshold {
                    writer.flush()?;
                    writer.get_ref().sync_all()?;
                    self.unflushed_count.store(0, Ordering::Relaxed);
                    if let Ok(mut t) = self.last_sync.lock() {
                        *t = Instant::now();
                    }
                }
            }
        }

        self.entry_count.fetch_add(1, Ordering::Relaxed);
        Ok(seq)
    }

    /// Append an entry without fsync — the entry is written to the OS buffer
    /// but NOT guaranteed durable. Use `sync()` to flush.
    ///
    /// This is the building block for batch commits: call `append_no_sync()`
    /// for each entry, then call `sync()` once to fsync the entire batch.
    ///
    /// **Warning**: if the process crashes between `append_no_sync()` and
    /// `sync()`, the entry may be lost. Only use this when you can tolerate
    /// losing recent entries (e.g., idempotent operations, or when the caller
    /// implements its own recovery).
    pub fn append_no_sync(&self, op_type: u8, input: &[u8], output: &[u8]) -> std::io::Result<u64> {
        let seq = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        let entry = JournalEntry {
            sequence: seq,
            op_type,
            input: input.to_vec(),
            output: output.to_vec(),
        };
        let encoded = entry.encode();

        let mut writer = self
            .writer
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "journal lock poisoned"))?;
        writer.write_all(&encoded)?;
        // Intentionally no flush/sync — caller is responsible for calling sync()

        self.unflushed_count.fetch_add(1, Ordering::Relaxed);
        self.entry_count.fetch_add(1, Ordering::Relaxed);
        Ok(seq)
    }

    /// fsync the journal file, ensuring all buffered entries are durable.
    ///
    /// Call this after a batch of `append_no_sync()` calls to make them durable
    /// in a single fsync (batch commit).
    pub fn sync(&self) -> std::io::Result<()> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "journal lock poisoned"))?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        self.unflushed_count.store(0, Ordering::Relaxed);
        if let Ok(mut t) = self.last_sync.lock() {
            *t = Instant::now();
        }
        Ok(())
    }

    /// Number of entries written since last fsync.
    pub fn unflushed_count(&self) -> u64 {
        self.unflushed_count.load(Ordering::Relaxed)
    }

    /// Milliseconds elapsed since last fsync.
    pub fn last_sync_elapsed_ms(&self) -> Option<u64> {
        self.last_sync
            .lock()
            .ok()
            .map(|t| t.elapsed().as_millis() as u64)
    }

    /// Replay all entries from the journal file.
    pub fn replay(&self) -> std::io::Result<Vec<JournalEntry>> {
        let mut file = File::open(&self.path)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        let mut entries = Vec::new();
        let mut pos = 0;

        while pos < data.len() {
            // Try to decode an entry at this position
            if pos + 17 > data.len() {
                break; // Not enough data for minimum entry
            }
            let input_len =
                u32::from_le_bytes(data[pos + 9..pos + 13].try_into().unwrap_or([0; 4])) as usize;
            if pos + 13 + input_len + 4 > data.len() {
                break;
            }
            let output_len = u32::from_le_bytes(
                data[pos + 13 + input_len..pos + 13 + input_len + 4]
                    .try_into()
                    .unwrap_or([0; 4]),
            ) as usize;
            let entry_size = 8 + 1 + 4 + input_len + 4 + output_len + 4;
            if pos + entry_size > data.len() {
                break;
            }

            if let Some(entry) = JournalEntry::decode(&data[pos..pos + entry_size]) {
                entries.push(entry);
            } else {
                break; // Corrupt entry — stop replay (WAL truncation semantics)
            }
            pos += entry_size;
        }

        Ok(entries)
    }

    /// Current sequence number (next entry will get this).
    pub fn current_sequence(&self) -> u64 {
        self.next_sequence.load(Ordering::Relaxed)
    }

    /// Total entries in this journal.
    pub fn entry_count(&self) -> u64 {
        self.entry_count.load(Ordering::Relaxed)
    }

    /// Truncate the journal (for compaction after snapshot).
    pub fn truncate(&self) -> std::io::Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "journal lock poisoned"))?;
        *writer = BufWriter::new(file);
        self.entry_count.store(0, Ordering::Relaxed);
        self.unflushed_count.store(0, Ordering::Relaxed);
        if let Ok(mut t) = self.last_sync.lock() {
            *t = Instant::now();
        }
        Ok(())
    }
}

// ─── Sequence Dedup ───────────────────────────────────────────────────────────

/// Exactly-once deduplication based on sequence numbers.
///
/// Before processing a request, check if the sequence has been seen before.
/// If so, return the cached result. Otherwise, process and cache the result.
pub struct SequenceDedup {
    /// Map from (key, sequence) → cached result.
    cache: RwLock<HashMap<(u64, u64), Vec<u8>>>,
    /// Maximum cache size (entries beyond this are evicted oldest-first).
    max_entries: usize,
}

impl SequenceDedup {
    pub fn new(max_entries: usize) -> Self {
        Self {
            cache: RwLock::new(HashMap::new()),
            max_entries,
        }
    }

    /// Check if a (key, sequence) has been processed before.
    /// Returns the cached result if found.
    pub fn get(&self, key: u64, sequence: u64) -> Option<Vec<u8>> {
        let cache = self.cache.read().ok()?;
        cache.get(&(key, sequence)).cloned()
    }

    /// Cache the result for a (key, sequence) pair.
    pub fn put(&self, key: u64, sequence: u64, result: Vec<u8>) {
        if let Ok(mut cache) = self.cache.write() {
            // Evict oldest entries if cache is full
            if cache.len() >= self.max_entries {
                // Simple eviction: clear half the cache
                let keys_to_remove: Vec<_> =
                    cache.keys().take(self.max_entries / 2).cloned().collect();
                for k in keys_to_remove {
                    cache.remove(&k);
                }
            }
            cache.insert((key, sequence), result);
        }
    }

    /// Check if a sequence has been seen (without returning the result).
    pub fn contains(&self, key: u64, sequence: u64) -> bool {
        self.cache
            .read()
            .map(|c| c.contains_key(&(key, sequence)))
            .unwrap_or(false)
    }

    /// Number of cached entries.
    pub fn len(&self) -> usize {
        self.cache.read().map(|c| c.len()).unwrap_or(0)
    }
}

// ─── Keyed Journal Manager ────────────────────────────────────────────────────

/// Manages per-key journals for all keyed service instances.
///
/// This is the main entry point for the Binary flavor's durability layer.
/// It creates and manages journal files for each key, provides append with
/// fsync, and supports replay for crash recovery.
///
/// ## Batch Commit
///
/// For higher throughput (at the cost of durability), use `append_batched()`
/// to write entries without fsync, then call `batch_commit()` to fsync all
/// pending entries across all journals in a single operation. This matches
/// Restate's batching model where multiple state mutations are committed
/// together.
///
/// The default `append()` always fsyncs (Strict policy) — batch commit is
/// **opt-in** via `append_batched()`.
pub struct KeyedJournalManager {
    /// Base directory for journal files.
    base_dir: PathBuf,
    /// Open journals, keyed by service key.
    journals: RwLock<HashMap<u64, Arc<KeyedJournal>>>,
    /// Sequence-based dedup cache.
    dedup: SequenceDedup,
    /// Total appends across all keys.
    total_appends: AtomicU64,
    /// Default flush policy for new journals.
    flush_policy: FlushPolicy,
    /// Background auto-flush thread control.
    auto_flush_running: Arc<AtomicBool>,
    auto_flush_handle: Mutex<Option<thread::JoinHandle<()>>>,
}

impl KeyedJournalManager {
    /// Create a new journal manager with the given base directory and default Strict flush policy.
    pub fn new(base_dir: &str, dedup_cache_size: usize) -> std::io::Result<Self> {
        Self::new_with_policy(base_dir, dedup_cache_size, FlushPolicy::Strict)
    }

    /// Create a new journal manager with a specific flush policy.
    ///
    /// The flush policy applies to all journals opened by this manager.
    /// Use `FlushPolicy::Strict` (default) for maximum durability, or
    /// `FlushPolicy::Batched` for higher throughput with opt-in batching.
    pub fn new_with_policy(
        base_dir: &str,
        dedup_cache_size: usize,
        flush_policy: FlushPolicy,
    ) -> std::io::Result<Self> {
        let base_dir = PathBuf::from(base_dir);
        fs::create_dir_all(base_dir.join("journals"))?;

        Ok(Self {
            base_dir,
            journals: RwLock::new(HashMap::new()),
            dedup: SequenceDedup::new(dedup_cache_size),
            total_appends: AtomicU64::new(0),
            flush_policy,
            auto_flush_running: Arc::new(AtomicBool::new(false)),
            auto_flush_handle: Mutex::new(None),
        })
    }

    /// Get or create a journal for the given key.
    pub fn get_journal(&self, key: u64) -> std::io::Result<Arc<KeyedJournal>> {
        // Fast path: journal already open
        if let Ok(journals) = self.journals.read() {
            if let Some(j) = journals.get(&key) {
                return Ok(j.clone());
            }
        }

        // Slow path: open journal with configured flush policy
        let journal = Arc::new(KeyedJournal::open_with_policy(
            &self.base_dir,
            key,
            self.flush_policy.clone(),
        )?);
        if let Ok(mut journals) = self.journals.write() {
            journals.insert(key, journal.clone());
        }
        Ok(journal)
    }

    /// Append an entry to a key's journal with fsync.
    ///
    /// Returns the sequence number assigned to this entry.
    pub fn append(
        &self,
        key: u64,
        op_type: u8,
        input: &[u8],
        output: &[u8],
    ) -> std::io::Result<u64> {
        let journal = self.get_journal(key)?;
        let seq = journal.append(op_type, input, output)?;
        self.total_appends.fetch_add(1, Ordering::Relaxed);
        Ok(seq)
    }

    /// Process a request with exactly-once semantics.
    ///
    /// If the sequence has been seen before, returns the cached result.
    /// Otherwise, calls the provided function, caches the result, and returns it.
    pub fn process_exactly_once<F>(
        &self,
        key: u64,
        sequence: u64,
        op_type: u8,
        input: &[u8],
        execute: F,
    ) -> Result<Vec<u8>, String>
    where
        F: FnOnce() -> Result<Vec<u8>, String>,
    {
        // Check dedup cache first
        if let Some(cached) = self.dedup.get(key, sequence) {
            return Ok(cached);
        }

        // Execute the operation
        let result = execute()?;

        // Persist to journal with fsync
        self.append(key, op_type, input, &result)
            .map_err(|e| format!("Journal append failed: {}", e))?;

        // Cache the result for dedup
        self.dedup.put(key, sequence, result.clone());

        Ok(result)
    }

    // ─── Batch Commit (opt-in, higher throughput) ────────────────────────────

    /// Append an entry without fsync — the entry is buffered but NOT durable
    /// until `batch_commit()` is called.
    ///
    /// This is the performance path: write many entries across multiple keys,
    /// then call `batch_commit()` once to fsync them all. This matches Restate's
    /// batching model where multiple state mutations share a single fsync.
    ///
    /// **Durability warning**: if the process crashes after `append_batched()`
    /// but before `batch_commit()`, those entries may be lost. Only use this
    /// when you can tolerate losing recent uncommitted entries.
    pub fn append_batched(
        &self,
        key: u64,
        op_type: u8,
        input: &[u8],
        output: &[u8],
    ) -> std::io::Result<u64> {
        let journal = self.get_journal(key)?;
        let seq = journal.append_no_sync(op_type, input, output)?;
        self.total_appends.fetch_add(1, Ordering::Relaxed);
        Ok(seq)
    }

    /// fsync all open journals, making all batched entries durable in one operation.
    ///
    /// Call this after a batch of `append_batched()` calls. This is the
    /// "commit" in batch commit — all entries written since the last commit
    /// become durable atomically (one fsync per journal).
    ///
    /// Returns the number of journals that had unflushed entries.
    pub fn batch_commit(&self) -> std::io::Result<usize> {
        let journals = self.journals.read().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::Other, "journals lock poisoned")
        })?;

        let mut synced = 0usize;
        for journal in journals.values() {
            if journal.unflushed_count() > 0 {
                journal.sync()?;
                synced += 1;
            }
        }
        Ok(synced)
    }

    /// Process a request with exactly-once semantics using batched persistence.
    ///
    /// Like `process_exactly_once()`, but writes to the journal without fsync.
    /// The caller is responsible for calling `batch_commit()` to make entries
    /// durable. This gives higher throughput at the cost of potential data loss
    /// on crash.
    pub fn process_exactly_once_batched<F>(
        &self,
        key: u64,
        sequence: u64,
        op_type: u8,
        input: &[u8],
        execute: F,
    ) -> Result<Vec<u8>, String>
    where
        F: FnOnce() -> Result<Vec<u8>, String>,
    {
        // Check dedup cache first
        if let Some(cached) = self.dedup.get(key, sequence) {
            return Ok(cached);
        }

        // Execute the operation
        let result = execute()?;

        // Persist to journal WITHOUT fsync (batched)
        self.append_batched(key, op_type, input, &result)
            .map_err(|e| format!("Journal append failed: {}", e))?;

        // Cache the result for dedup
        self.dedup.put(key, sequence, result.clone());

        Ok(result)
    }

    // ─── Auto-Flush Background Thread ──────────────────────────────────────

    /// Start a background thread that periodically fsyncs journals with
    /// unflushed entries.
    ///
    /// This is a safety net for `FlushPolicy::Batched`: if the caller forgets
    /// to call `batch_commit()`, or if entries are written via `append_no_sync()`
    /// without a subsequent manual `sync()`, this thread ensures they don't sit
    /// in the OS buffer indefinitely.
    ///
    /// The thread wakes every `interval_ms` milliseconds and syncs any journal
    /// that has unflushed entries and whose last sync is older than `max_interval_ms`
    /// from the flush policy. If the flush policy is `Strict`, this is a no-op
    /// (Strict already fsyncs on every append).
    ///
    /// Call `stop_auto_flush()` to cleanly shut down the thread.
    pub fn start_auto_flush(self: &Arc<Self>, interval_ms: u64) {
        // Don't start if already running
        if self.auto_flush_running.swap(true, Ordering::SeqCst) {
            return;
        }

        let running = self.auto_flush_running.clone();
        let manager = Arc::clone(self);
        let interval = Duration::from_millis(interval_ms);

        let handle = thread::Builder::new()
            .name("journal-auto-flush".into())
            .spawn(move || {
                while running.load(Ordering::Relaxed) {
                    thread::sleep(interval);
                    if !running.load(Ordering::Relaxed) {
                        break;
                    }
                    // Sync all journals with unflushed entries
                    let _ = manager.auto_flush_tick();
                }
            })
            .ok(); // best-effort: auto-flush runs on timer, skip if spawn fails

        if let Ok(mut h) = self.auto_flush_handle.lock() {
            *h = handle;
        }
    }

    /// Stop the background auto-flush thread and wait for it to exit.
    pub fn stop_auto_flush(&self) {
        self.auto_flush_running.store(false, Ordering::SeqCst);
        if let Ok(mut h) = self.auto_flush_handle.lock() {
            if let Some(handle) = h.take() {
                let _ = handle.join();
            }
        }
    }

    /// Check if the auto-flush thread is running.
    pub fn is_auto_flush_running(&self) -> bool {
        self.auto_flush_running.load(Ordering::Relaxed)
    }

    /// Internal: one tick of the auto-flush loop.
    /// Syncs any journal with unflushed entries.
    fn auto_flush_tick(&self) -> std::io::Result<usize> {
        if let Ok(journals) = self.journals.read() {
            let mut synced = 0usize;
            for journal in journals.values() {
                if journal.unflushed_count() > 0 {
                    // Check if enough time has elapsed since last sync
                    let should_flush = match &self.flush_policy {
                        FlushPolicy::Strict => false, // Strict already fsyncs
                        FlushPolicy::Batched {
                            max_interval_ms, ..
                        } => {
                            if *max_interval_ms == 0 {
                                // No time-based flush configured; flush anyway as safety net
                                true
                            } else {
                                journal
                                    .last_sync_elapsed_ms()
                                    .map(|elapsed| elapsed >= *max_interval_ms)
                                    .unwrap_or(true)
                            }
                        }
                    };
                    if should_flush {
                        journal.sync()?;
                        synced += 1;
                    }
                }
            }
            Ok(synced)
        } else {
            Ok(0)
        }
    }

    /// Replay all journals and rebuild keyed state.
    ///
    /// Returns a map from key → list of journal entries (in order).
    pub fn replay_all(&self) -> std::io::Result<HashMap<u64, Vec<JournalEntry>>> {
        let mut result = HashMap::new();

        // Scan journal directory for all key files
        let journal_dir = self.base_dir.join("journals");
        if !journal_dir.exists() {
            return Ok(result);
        }

        for entry in fs::read_dir(&journal_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().map_or(false, |e| e == "journal") {
                // Extract key from filename: key_{hex}.journal
                if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                    if let Some(hex_str) = stem.strip_prefix("key_") {
                        if let Ok(key) = u64::from_str_radix(hex_str, 16) {
                            let journal = self.get_journal(key)?;
                            let entries = journal.replay()?;
                            if !entries.is_empty() {
                                result.insert(key, entries);
                            }
                        }
                    }
                }
            }
        }

        Ok(result)
    }

    /// Recover keyed state by replaying journals.
    ///
    /// Calls the provided function for each entry, allowing the caller to
    /// rebuild in-memory state from the journal.
    pub fn recover_state<F>(&self, mut apply: F) -> std::io::Result<(usize, usize)>
    where
        F: FnMut(u64, &JournalEntry),
    {
        let journals = self.replay_all()?;
        let mut total_keys = 0usize;
        let mut total_entries = 0usize;

        for (key, entries) in &journals {
            total_keys += 1;
            for entry in entries {
                apply(*key, entry);
                total_entries += 1;
            }
        }

        Ok((total_keys, total_entries))
    }

    /// Get the dedup cache for external inspection.
    pub fn dedup(&self) -> &SequenceDedup {
        &self.dedup
    }

    /// Total appends across all keys.
    pub fn total_appends(&self) -> u64 {
        self.total_appends.load(Ordering::Relaxed)
    }

    /// Number of open journals.
    pub fn open_journals(&self) -> usize {
        self.journals.read().map(|j| j.len()).unwrap_or(0)
    }

    /// Compact a key's journal by writing a snapshot and truncating.
    ///
    /// The snapshot function should return the current state as bytes.
    /// After compaction, the journal is truncated and a snapshot file is written.
    pub fn compact<F>(&self, key: u64, snapshot: F) -> std::io::Result<()>
    where
        F: FnOnce() -> Vec<u8>,
    {
        let state = snapshot();
        let snapshot_dir = self.base_dir.join("snapshots");
        fs::create_dir_all(&snapshot_dir)?;
        let snapshot_path = snapshot_dir.join(format!("key_{:016x}.snap", key));
        fs::write(&snapshot_path, &state)?;

        // Truncate the journal
        let journal = self.get_journal(key)?;
        journal.truncate()?;

        // Reset sequence counter to 1 (snapshot is the new baseline)
        journal.next_sequence.store(1, Ordering::Relaxed);

        Ok(())
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("velocity_test_{}", name));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_journal_entry_encode_decode() {
        let entry = JournalEntry {
            sequence: 42,
            op_type: 1,
            input: b"hello".to_vec(),
            output: b"world".to_vec(),
        };
        let encoded = entry.encode();
        let decoded = JournalEntry::decode(&encoded).unwrap();
        assert_eq!(decoded.sequence, 42);
        assert_eq!(decoded.op_type, 1);
        assert_eq!(decoded.input, b"hello");
        assert_eq!(decoded.output, b"world");
    }

    #[test]
    fn test_journal_entry_corrupt_detection() {
        let entry = JournalEntry {
            sequence: 1,
            op_type: 0,
            input: b"test".to_vec(),
            output: vec![],
        };
        let mut encoded = entry.encode();
        // Corrupt a byte
        encoded[5] ^= 0xFF;
        assert!(JournalEntry::decode(&encoded).is_none());
    }

    #[test]
    fn test_keyed_journal_append_replay() {
        let dir = temp_dir("journal_append_replay");
        let journal = KeyedJournal::open(&dir, 0x1234).unwrap();

        journal.append(0, b"key1", b"value1").unwrap();
        journal.append(0, b"key2", b"value2").unwrap();
        journal.append(1, b"key3", b"value3").unwrap();

        assert_eq!(journal.current_sequence(), 4);
        assert_eq!(journal.entry_count(), 3);

        let entries = journal.replay().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].sequence, 1);
        assert_eq!(entries[1].sequence, 2);
        assert_eq!(entries[2].sequence, 3);
        assert_eq!(entries[0].input, b"key1");
        assert_eq!(entries[2].op_type, 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_keyed_journal_reopen() {
        let dir = temp_dir("journal_reopen");

        // Write entries, close journal
        {
            let journal = KeyedJournal::open(&dir, 0xABCD).unwrap();
            journal.append(0, b"a", b"b").unwrap();
            journal.append(0, b"c", b"d").unwrap();
            assert_eq!(journal.current_sequence(), 3);
        }

        // Reopen — sequence should continue from where we left off
        let journal = KeyedJournal::open(&dir, 0xABCD).unwrap();
        assert_eq!(journal.current_sequence(), 3);
        let entries = journal.replay().unwrap();
        assert_eq!(entries.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_sequence_dedup() {
        let dedup = SequenceDedup::new(100);
        assert!(!dedup.contains(1, 1));

        dedup.put(1, 1, b"result1".to_vec());
        assert!(dedup.contains(1, 1));
        assert_eq!(dedup.get(1, 1), Some(b"result1".to_vec()));
        assert!(!dedup.contains(1, 2));
        assert!(!dedup.contains(2, 1));
    }

    #[test]
    fn test_keyed_journal_manager() {
        let dir = temp_dir("journal_manager");
        let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 1000).unwrap();

        let seq1 = mgr.append(0x01, 0, b"input1", b"output1").unwrap();
        let seq2 = mgr.append(0x01, 0, b"input2", b"output2").unwrap();
        let seq3 = mgr.append(0x02, 1, b"input3", b"output3").unwrap();

        assert_eq!(seq1, 1);
        assert_eq!(seq2, 2);
        assert_eq!(seq3, 1); // Different key, starts at 1

        assert_eq!(mgr.total_appends(), 3);
        assert_eq!(mgr.open_journals(), 2);

        let all = mgr.replay_all().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[&0x01].len(), 2);
        assert_eq!(all[&0x02].len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_exactly_once_processing() {
        let dir = temp_dir("exactly_once");
        let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 1000).unwrap();

        let call_count = AtomicU64::new(0);

        // First call: should execute
        let result = mgr
            .process_exactly_once(0x01, 1, 0, b"input", || {
                call_count.fetch_add(1, Ordering::Relaxed);
                Ok(b"result".to_vec())
            })
            .unwrap();
        assert_eq!(result, b"result");
        assert_eq!(call_count.load(Ordering::Relaxed), 1);

        // Second call with same (key, sequence): should return cached result
        let result = mgr
            .process_exactly_once(0x01, 1, 0, b"input", || {
                call_count.fetch_add(1, Ordering::Relaxed);
                Ok(b"different_result".to_vec())
            })
            .unwrap();
        assert_eq!(result, b"result"); // Cached!
        assert_eq!(call_count.load(Ordering::Relaxed), 1); // Not called again

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_batch_commit() {
        let dir = temp_dir("batch_commit");
        let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 1000).unwrap();

        // Append batched entries across multiple keys — no fsync yet
        let seq1 = mgr.append_batched(0x01, 0, b"input1", b"output1").unwrap();
        let seq2 = mgr.append_batched(0x01, 0, b"input2", b"output2").unwrap();
        let seq3 = mgr.append_batched(0x02, 1, b"input3", b"output3").unwrap();

        assert_eq!(seq1, 1);
        assert_eq!(seq2, 2);
        assert_eq!(seq3, 1); // Different key, starts at 1

        // Entries are buffered but not yet fsync'd
        let j1 = mgr.get_journal(0x01).unwrap();
        let j2 = mgr.get_journal(0x02).unwrap();
        assert_eq!(j1.unflushed_count(), 2);
        assert_eq!(j2.unflushed_count(), 1);

        // Batch commit — fsync all journals
        let synced = mgr.batch_commit().unwrap();
        assert_eq!(synced, 2); // Two journals had unflushed entries

        // After commit, unflushed counts reset
        assert_eq!(j1.unflushed_count(), 0);
        assert_eq!(j2.unflushed_count(), 0);

        // Entries are still replayable (they were written, just not fsync'd until commit)
        let all = mgr.replay_all().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[&0x01].len(), 2);
        assert_eq!(all[&0x02].len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_batch_commit_noop_when_clean() {
        let dir = temp_dir("batch_commit_noop");
        let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 1000).unwrap();

        // No journals opened yet — batch_commit should be a no-op
        let synced = mgr.batch_commit().unwrap();
        assert_eq!(synced, 0);

        // Strict append (fsyncs immediately)
        mgr.append(0x01, 0, b"a", b"b").unwrap();

        // After strict append, no unflushed entries
        let synced = mgr.batch_commit().unwrap();
        assert_eq!(synced, 0); // Nothing to sync

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_batched_exactly_once() {
        let dir = temp_dir("batched_exactly_once");
        let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 1000).unwrap();

        let call_count = AtomicU64::new(0);

        // Batched processing — entry written but not fsync'd
        let result = mgr
            .process_exactly_once_batched(0x01, 1, 0, b"input", || {
                call_count.fetch_add(1, Ordering::Relaxed);
                Ok(b"batched_result".to_vec())
            })
            .unwrap();
        assert_eq!(result, b"batched_result");
        assert_eq!(call_count.load(Ordering::Relaxed), 1);

        // Dedup still works (result cached)
        let result = mgr
            .process_exactly_once_batched(0x01, 1, 0, b"input", || {
                call_count.fetch_add(1, Ordering::Relaxed);
                Ok(b"different".to_vec())
            })
            .unwrap();
        assert_eq!(result, b"batched_result"); // Cached!
        assert_eq!(call_count.load(Ordering::Relaxed), 1); // Not called again

        // Commit the batch
        mgr.batch_commit().unwrap();

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_flush_policy_batched() {
        let dir = temp_dir("flush_policy_batched");

        // Open journal with batched policy: fsync every 5 entries or 100ms
        let journal = KeyedJournal::open_with_policy(
            &dir,
            0x5678,
            FlushPolicy::Batched {
                max_entries: 5,
                max_interval_ms: 100,
            },
        )
        .unwrap();

        // Write 4 entries — below threshold, no fsync yet
        for i in 0..4 {
            journal.append(0, &[i as u8], b"val").unwrap();
        }
        assert_eq!(journal.unflushed_count(), 4);

        // 5th entry triggers fsync (count threshold)
        journal.append(0, b"trigger", b"val").unwrap();
        assert_eq!(journal.unflushed_count(), 0); // Flushed!

        // Entries are replayable
        let entries = journal.replay().unwrap();
        assert_eq!(entries.len(), 5);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_append_no_sync_and_sync() {
        let dir = temp_dir("no_sync_and_sync");
        let journal = KeyedJournal::open(&dir, 0x9999).unwrap();

        // append_no_sync writes without fsync
        journal.append_no_sync(0, b"a", b"b").unwrap();
        journal.append_no_sync(0, b"c", b"d").unwrap();
        assert_eq!(journal.unflushed_count(), 2);

        // Explicit sync
        journal.sync().unwrap();
        assert_eq!(journal.unflushed_count(), 0);

        // Entries are replayable
        let entries = journal.replay().unwrap();
        assert_eq!(entries.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_auto_flush_timer() {
        let dir = std::env::temp_dir().join("velo_journal_auto_flush_test");
        let _ = fs::remove_dir_all(&dir);

        let mgr = Arc::new(
            KeyedJournalManager::new_with_policy(
                dir.to_str().unwrap(),
                64,
                FlushPolicy::Batched {
                    max_entries: 1000,    // High count threshold — won't trigger
                    max_interval_ms: 200, // 200ms time threshold
                },
            )
            .unwrap(),
        );

        // Write entries via append_batched (no fsync)
        mgr.append_batched(0x01, 0, b"key", b"val").unwrap();
        mgr.append_batched(0x01, 0, b"key2", b"val2").unwrap();

        let journal = mgr.get_journal(0x01).unwrap();
        assert_eq!(journal.unflushed_count(), 2);

        // Start auto-flush with 50ms interval
        mgr.start_auto_flush(50);
        assert!(mgr.is_auto_flush_running());

        // Wait for auto-flush to fire (200ms threshold + margin)
        thread::sleep(Duration::from_millis(400));

        // Auto-flush should have synced the journal
        assert_eq!(journal.unflushed_count(), 0);

        // Entries should be durable now (replayable)
        let entries = journal.replay().unwrap();
        assert_eq!(entries.len(), 2);

        // Stop auto-flush
        mgr.stop_auto_flush();
        assert!(!mgr.is_auto_flush_running());

        // Double-stop is safe
        mgr.stop_auto_flush();

        let _ = fs::remove_dir_all(&dir);
    }

    /// Crash-recovery integration test:
    /// 1. Write entries with Strict fsync (durable)
    /// 2. Drop the manager entirely (simulates process exit)
    /// 3. Reopen from same directory
    /// 4. Verify all entries survive
    #[test]
    fn test_crash_recovery_strict() {
        let dir = std::env::temp_dir().join("velo_journal_crash_recovery_strict");
        let _ = fs::remove_dir_all(&dir);

        // Phase 1: Write entries and "crash" (drop manager)
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            mgr.append(0xAA, 0, b"hello", b"world").unwrap();
            mgr.append(0xAA, 1, b"foo", b"bar").unwrap();
            mgr.append(0xBB, 0, b"other-key", b"other-val").unwrap();
            // Manager is dropped here — simulates process exit
        }

        // Phase 2: Reopen and verify recovery
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();

            // Replay key 0xAA
            let journal_aa = mgr.get_journal(0xAA).unwrap();
            let entries = journal_aa.replay().unwrap();
            assert_eq!(
                entries.len(),
                2,
                "Key 0xAA should have 2 entries after recovery"
            );
            assert_eq!(entries[0].input, b"hello");
            assert_eq!(entries[0].output, b"world");
            assert_eq!(entries[1].input, b"foo");
            assert_eq!(entries[1].output, b"bar");

            // Replay key 0xBB
            let journal_bb = mgr.get_journal(0xBB).unwrap();
            let entries = journal_bb.replay().unwrap();
            assert_eq!(
                entries.len(),
                1,
                "Key 0xBB should have 1 entry after recovery"
            );
            assert_eq!(entries[0].input, b"other-key");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// Crash-recovery with batched writes + auto-flush:
    /// 1. Write entries with Batched policy (no manual commit)
    /// 2. Start auto-flush, wait for it to sync
    /// 3. Drop manager (simulates crash after auto-flush)
    /// 4. Reopen and verify entries survived
    #[test]
    fn test_crash_recovery_batched_with_autoflush() {
        let dir = std::env::temp_dir().join("velo_journal_crash_recovery_batched");
        let _ = fs::remove_dir_all(&dir);

        // Phase 1: Write with batched policy, rely on auto-flush
        {
            let mgr = Arc::new(
                KeyedJournalManager::new_with_policy(
                    dir.to_str().unwrap(),
                    64,
                    FlushPolicy::Batched {
                        max_entries: 10_000,  // Very high — won't trigger from count
                        max_interval_ms: 100, // 100ms time threshold
                    },
                )
                .unwrap(),
            );

            mgr.append_batched(0x01, 0, b"a", b"1").unwrap();
            mgr.append_batched(0x01, 0, b"b", b"2").unwrap();
            mgr.append_batched(0x01, 0, b"c", b"3").unwrap();

            // Start auto-flush and wait for it to sync
            mgr.start_auto_flush(30);
            thread::sleep(Duration::from_millis(300));
            mgr.stop_auto_flush();

            // Drop manager — simulates crash
        }

        // Phase 2: Reopen with Strict policy and verify recovery
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            let journal = mgr.get_journal(0x01).unwrap();
            let entries = journal.replay().unwrap();
            assert_eq!(
                entries.len(),
                3,
                "All 3 batched entries should survive after auto-flush"
            );
            assert_eq!(entries[0].input, b"a");
            assert_eq!(entries[1].input, b"b");
            assert_eq!(entries[2].input, b"c");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// Chaos test: corrupt journal file and verify graceful degradation.
    /// The journal should stop replay at the first corrupt entry (WAL truncation
    /// semantics) and return whatever valid entries precede it.
    #[test]
    fn test_chaos_corrupt_journal_graceful() {
        let dir = std::env::temp_dir().join("velo_journal_chaos_corrupt");
        let _ = fs::remove_dir_all(&dir);

        // Write 3 valid entries
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            mgr.append(0x01, 0, b"entry1", b"val1").unwrap();
            mgr.append(0x01, 1, b"entry2", b"val2").unwrap();
            mgr.append(0x01, 2, b"entry3", b"val3").unwrap();
        }

        // Find the journal file and corrupt it
        let journal_path = dir
            .join("journals")
            .join(format!("key_{:016x}.journal", 0x01));
        let mut data = fs::read(&journal_path).unwrap();
        assert!(!data.is_empty());

        // Corrupt the last 20 bytes (partial corruption of the last entry)
        let corrupt_start = data.len().saturating_sub(20);
        for byte in data.iter_mut().skip(corrupt_start) {
            *byte ^= 0xFF;
        }
        fs::write(&journal_path, &data).unwrap();

        // Reopen and replay — should recover the first 2 entries, stop at corrupt 3rd
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            let journal = mgr.get_journal(0x01).unwrap();
            let entries = journal.replay().unwrap();
            // Should get at least the first 2 entries (the 3rd is corrupt)
            assert!(
                entries.len() >= 2,
                "Should recover at least 2 entries before corruption, got {}",
                entries.len()
            );
            assert_eq!(entries[0].input, b"entry1");
            assert_eq!(entries[1].input, b"entry2");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// Chaos test: truncated journal file (simulates partial disk write).
    #[test]
    fn test_chaos_truncated_journal() {
        let dir = std::env::temp_dir().join("velo_journal_chaos_truncate");
        let _ = fs::remove_dir_all(&dir);

        // Write entries
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            for i in 0..10u64 {
                mgr.append(0x01, 0, format!("key-{}", i).as_bytes(), b"v")
                    .unwrap();
            }
        }

        // Truncate the journal to ~40% of its size
        let journal_path = dir
            .join("journals")
            .join(format!("key_{:016x}.journal", 0x01));
        let data = fs::read(&journal_path).unwrap();
        let truncated_len = data.len() * 2 / 5;
        fs::write(&journal_path, &data[..truncated_len]).unwrap();

        // Reopen and replay — should recover whatever complete entries fit
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            let journal = mgr.get_journal(0x01).unwrap();
            let entries = journal.replay().unwrap();
            // Should get SOME entries (at least 1, fewer than 10)
            assert!(
                !entries.is_empty() && entries.len() < 10,
                "Truncated journal should recover partial entries, got {}",
                entries.len()
            );
            // Entries should have monotonically increasing sequences
            for window in entries.windows(2) {
                assert!(
                    window[0].sequence < window[1].sequence,
                    "Sequences should be strictly increasing"
                );
            }
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// Chaos test: completely empty journal file.
    #[test]
    fn test_chaos_empty_journal() {
        let dir = std::env::temp_dir().join("velo_journal_chaos_empty");
        let _ = fs::remove_dir_all(&dir);

        // Create journal directory and an empty journal file
        let journal_dir = dir.join("journals");
        fs::create_dir_all(&journal_dir).unwrap();
        let journal_path = journal_dir.join(format!("key_{:016x}.journal", 0x01));
        fs::write(&journal_path, b"").unwrap();

        // Reopen and replay — should return 0 entries, no error
        {
            let mgr = KeyedJournalManager::new(dir.to_str().unwrap(), 64).unwrap();
            let journal = mgr.get_journal(0x01).unwrap();
            let entries = journal.replay().unwrap();
            assert_eq!(entries.len(), 0, "Empty journal should replay 0 entries");
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
