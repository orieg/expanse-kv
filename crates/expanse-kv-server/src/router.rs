//! RESP2/RESP3 command router, per-connection state (`MULTI`/`EXEC`, `AUTH`,
//! `HELLO`), and AOF persistence integration (`docs/PRD.md` §4.2, §7 Phase 3).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use expanse_kv_core::resp::{
    encode_array_header, encode_bulk_string, encode_integer, encode_null, encode_null_bulk,
    encode_simple_error, encode_simple_string,
};
use expanse_kv_engine::{
    Engine, EngineError, EngineReader, KeyType, LexBound, ScoreBound, SetOptions,
};
use expanse_kv_persist::aof::{
    AofError, AofWriter, FsyncPolicy, encode_aof_command, is_aof_mutating_command, replay_aof,
    rewrite_aof_atomic_and_open,
};
use expanse_kv_persist::snapshot::{SnapshotRecord, load_snapshot, save_snapshot_atomic};
use expanse_kv_persist::sync_parent_dir;

fn encode_map_header(len: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(format!("%{len}\r\n").as_bytes());
}

fn encode_double(v: f64, out: &mut Vec<u8>) {
    let s = format_score(v);
    out.push(b',');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

use crate::config::ServerConfig;
use crate::metrics::ServerMetrics;

/// Number of cache-line-padded reader stripes in [`StripedTxGate`].
/// Power of two matching the maximum worker thread count so each worker thread
/// touches only its own cache line on the non-exclusive fast path.
const TX_GATE_STRIPES: usize = 32;

#[repr(align(128))]
struct CachePadded<T>(T);

/// Striped reader-writer gate providing linearizable isolation for exclusive
/// operations (`EXEC`, `MSET`, `BGREWRITEAOF`) without cross-core cache-line
/// contention on the single-key fast path.
///
/// Non-exclusive commands acquire the read lock on their worker's own padded
/// stripe. Exclusive operations serialize on `exclusive_lock` and acquire the
/// write lock on every stripe in ascending index order, draining all in-flight
/// commands (including their AOF appends) before proceeding.
pub struct StripedTxGate {
    writers_waiting: CachePadded<AtomicUsize>,
    exclusive_lock: Mutex<()>,
    stripes: [CachePadded<RwLock<()>>; TX_GATE_STRIPES],
}

/// Exclusive write guard returned by [`StripedTxGate::write`].
pub struct TxWriteGuard<'a> {
    gate: &'a StripedTxGate,
    guards: Vec<RwLockWriteGuard<'a, ()>>,
    _exclusive: MutexGuard<'a, ()>,
}

impl Drop for TxWriteGuard<'_> {
    fn drop(&mut self) {
        self.guards.clear();
        self.gate.writers_waiting.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl StripedTxGate {
    /// Creates a new [`StripedTxGate`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            writers_waiting: CachePadded(AtomicUsize::new(0)),
            exclusive_lock: Mutex::new(()),
            stripes: std::array::from_fn(|_| CachePadded(RwLock::new(()))),
        }
    }

    /// Acquires a non-exclusive read guard on the stripe for `worker_stripe`.
    ///
    /// # Panics
    /// Panics if the underlying stripe lock is poisoned.
    #[inline]
    pub fn read(&self, worker_stripe: usize) -> RwLockReadGuard<'_, ()> {
        self.stripes[worker_stripe & (TX_GATE_STRIPES - 1)]
            .0
            .read()
            .expect("tx gate stripe poisoned")
    }

    /// Returns `true` when an exclusive operation (`EXEC`, `MSET`,
    /// `BGREWRITEAOF`) is waiting to acquire all stripes so fast-path batch
    /// loops yield promptly.
    #[inline]
    #[must_use]
    pub fn writer_waiting(&self) -> bool {
        self.writers_waiting.0.load(Ordering::Relaxed) != 0
    }

    /// Acquires an exclusive write guard across all stripes in ascending order.
    ///
    /// # Panics
    /// Panics if the exclusive mutex or any stripe lock is poisoned.
    pub fn write(&self) -> TxWriteGuard<'_> {
        self.writers_waiting.0.fetch_add(1, Ordering::Relaxed);
        let exclusive = self
            .exclusive_lock
            .lock()
            .expect("tx exclusive lock poisoned");
        let mut guards = Vec::with_capacity(TX_GATE_STRIPES);
        for stripe in &self.stripes {
            guards.push(stripe.0.write().expect("tx gate stripe poisoned"));
        }
        TxWriteGuard {
            gate: self,
            guards,
            _exclusive: exclusive,
        }
    }
}

impl Default for StripedTxGate {
    fn default() -> Self {
        Self::new()
    }
}

enum TxGuard<'a> {
    None,
    Read { _guard: RwLockReadGuard<'a, ()> },
    Write { _guard: TxWriteGuard<'a> },
}

/// Number of cache-line-padded per-key AOF ordering stripes.
/// Power of two so `fnv1a_64(key) & (AOF_KEY_STRIPES - 1)` is a single bitmask.
const AOF_KEY_STRIPES: usize = 64;

/// Striped per-key mutex array enforcing exact `apply order == AOF append order`
/// for concurrent single-key and multi-key mutations without serializing writes
/// to distinct keys under the global `aof_mutex`.
///
/// Global deadlock-free lock hierarchy:
/// `tx_gate -> aof_key_locks[0..63] (ascending) -> aof_mutex -> shard mutation_lock`.
pub struct AofKeyGate {
    stripes: [CachePadded<Mutex<()>>; AOF_KEY_STRIPES],
}

enum AofKeyGuard<'a> {
    None,
    Single { _guard: MutexGuard<'a, ()> },
    Multi { _guards: Vec<MutexGuard<'a, ()>> },
}

#[inline]
fn aof_key_stripe(key: &[u8]) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (AOF_KEY_STRIPES - 1)
}

impl AofKeyGate {
    /// Creates a new 64-stripe [`AofKeyGate`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            stripes: std::array::from_fn(|_| CachePadded(Mutex::new(()))),
        }
    }

    #[inline]
    fn lock_single(&self, key: &[u8]) -> AofKeyGuard<'_> {
        let idx = aof_key_stripe(key);
        AofKeyGuard::Single {
            _guard: self.stripes[idx].0.lock().expect("aof key stripe poisoned"),
        }
    }

    fn lock_multi(&self, keys: &[&[u8]]) -> AofKeyGuard<'_> {
        let mut idxs: Vec<usize> = keys.iter().map(|k| aof_key_stripe(k)).collect();
        idxs.sort_unstable();
        idxs.dedup();
        if idxs.len() == 1 {
            return AofKeyGuard::Single {
                _guard: self.stripes[idxs[0]]
                    .0
                    .lock()
                    .expect("aof key stripe poisoned"),
            };
        }
        let mut guards = Vec::with_capacity(idxs.len());
        for idx in idxs {
            guards.push(self.stripes[idx].0.lock().expect("aof key stripe poisoned"));
        }
        AofKeyGuard::Multi { _guards: guards }
    }
}

impl Default for AofKeyGate {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
type AofPreAppendHook = std::sync::Arc<dyn Fn(&[&[u8]]) + Send + Sync>;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AofIoOp {
    Append,
    Flush,
    Sync,
    PostRename,
}

#[cfg(test)]
type AofIoFaultHook =
    std::sync::Arc<dyn Fn(AofIoOp, &std::path::Path, &[u8]) -> Result<(), String> + Send + Sync>;

/// Tracks a buffered, not-yet-flushed AOF write's reply byte range in a
/// connection's outbound `write_buf` so [`ServerState::finalize_batch_aof`]
/// can flush once per pipeline batch and conservatively rewrite any
/// un-flushed write replies to `-ERR AOF append failed: ...` on I/O error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingAofReply {
    /// Start byte offset of this command's reply in `write_buf`.
    pub reply_start: usize,
    /// Exclusive end byte offset of this command's reply in `write_buf`.
    pub reply_end: usize,
    /// 1-based global AOF sequence token assigned to this write (`seq + 1`).
    pub seq_token: u64,
}

const AOF_FAULTED_ERR: &[u8] = b"ERR AOF is in error state; run BGREWRITEAOF to recover";

enum AofLogMode<'a> {
    None,
    Direct,
    InTx(&'a mut (Vec<u8>, u64)),
}

/// Sequenced AOF commit state pairing [`AofWriter`] with a small reorder
/// buffer so mutations execute in parallel across [`AofKeyGate`] stripes while
/// emitting to the single AOF stream in strict pre-visibility global sequence
/// order (preserving both same-key and cross-key causal order, plus coalesced
/// group commit under [`FsyncPolicy::Always`]).
pub struct AofCommitState {
    writer: AofWriter,
    next_emit_seq: u64,
    /// 1-based high-water mark of sequence slots whose frames have been
    /// flushed from `BufWriter` to the OS page cache (or superseded by a
    /// synced `BGREWRITEAOF`).
    flushed_seq: u64,
    pending: BTreeMap<u64, Option<(Vec<u8>, u64)>>,
    waiter_results: BTreeMap<u64, Result<(), String>>,
    /// Latched error state set on the first AOF append, short-write, or fsync
    /// failure so no subsequent command appends past a gap or partial frame.
    /// Cleared only after a successful `BGREWRITEAOF` atomically rewrites and
    /// reopens a clean AOF file.
    faulted: Option<String>,
}

impl AofCommitState {
    fn new(writer: AofWriter) -> Self {
        Self {
            writer,
            next_emit_seq: 0,
            flushed_seq: 0,
            pending: BTreeMap::new(),
            waiter_results: BTreeMap::new(),
            faulted: None,
        }
    }
}

/// RAII sequence ticket issued after acquiring [`AofKeyGate`] and before the
/// engine mutation becomes visible. Dropping an uncommitted ticket skips its
/// sequence slot so concurrent waiters never stall on no-op or errored commands.
struct AofSeqTicket<'a> {
    state: &'a ServerState,
    seq: Option<u64>,
}

impl<'a> AofSeqTicket<'a> {
    #[inline]
    fn none(state: &'a ServerState) -> Self {
        Self { state, seq: None }
    }

    #[inline]
    fn acquire(state: &'a ServerState) -> Self {
        let seq = state.aof_next_seq.fetch_add(1, Ordering::AcqRel);
        Self {
            state,
            seq: Some(seq),
        }
    }

    fn commit(mut self, args: &[&[u8]], encode_buf: &mut Vec<u8>) -> Result<Option<u64>, String> {
        let Some(seq) = self.seq.take() else {
            return Ok(None);
        };
        self.state
            .commit_aof_ordered(seq, Some((args, encode_buf)))?;
        if self.state.aof.is_some() && self.state.aof_fsync != FsyncPolicy::Always {
            Ok(Some(seq + 1))
        } else {
            Ok(None)
        }
    }

    fn commit_raw(mut self, pre_encoded: &[u8], cmd_count: u64) -> Result<Option<u64>, String> {
        let Some(seq) = self.seq.take() else {
            return Ok(None);
        };
        self.state
            .commit_aof_raw_ordered(seq, Some((pre_encoded, cmd_count)))?;
        if self.state.aof.is_some() && self.state.aof_fsync != FsyncPolicy::Always {
            Ok(Some(seq + 1))
        } else {
            Ok(None)
        }
    }
}

impl Drop for AofSeqTicket<'_> {
    fn drop(&mut self) {
        if let Some(seq) = self.seq.take() {
            let _skip = self.state.commit_aof_raw_ordered(seq, None);
        }
    }
}

/// Shared server state accessed concurrently by all client connections.
pub struct ServerState {
    /// Core in-memory `expanse-trie` storage engine.
    pub engine: Engine,
    /// Atomic Prometheus metrics counters.
    pub metrics: ServerMetrics,
    /// Optional password required before executing commands.
    pub requirepass: Option<Vec<u8>>,
    /// Optional sequenced Append-Only File commit state protected by a mutex.
    pub aof: Option<Mutex<AofCommitState>>,
    /// Condition variable waking ordered AOF waiters once their sequence slot
    /// has been emitted (and fsynced under `FsyncPolicy::Always`).
    pub aof_cond: Condvar,
    /// Monotonic pre-visibility sequence counter for ordered AOF emission.
    pub aof_next_seq: AtomicU64,
    /// 1-based high-water mark of sequence slots appended into `AofWriter`'s
    /// user-space `BufWriter` (updated under `aof_mutex` with `Release`).
    pub aof_buffered_seq: AtomicU64,
    /// 1-based high-water mark of sequence slots flushed to the OS page cache
    /// (or superseded by a synced `BGREWRITEAOF`), enabling lock-free
    /// cross-connection flush coalescing and Option (B) read checks.
    pub aof_flushed_seq: AtomicU64,
    /// Fast-path mirror of `AofCommitState::faulted.is_some()`, updated under
    /// `aof_mutex` (`Release`) and checked before mutating commands (`Acquire`)
    /// so writes fail closed once an AOF I/O error occurs until `BGREWRITEAOF`
    /// recovers a clean log.
    pub aof_faulted: AtomicBool,
    /// Configured AOF fsync policy (used when reopening after `BGREWRITEAOF`).
    pub aof_fsync: FsyncPolicy,
    /// Optional snapshot path.
    pub snapshot_path: Option<PathBuf>,
    /// Striped reader-writer gate providing linearizable isolation for
    /// `MULTI`/`EXEC`, `MSET`, `FLUSHDB`, `FLUSHALL`, and `BGREWRITEAOF`.
    pub tx_gate: StripedTxGate,
    /// 64-stripe per-key ordering gate held across engine mutation and AOF
    /// append when AOF logging is enabled.
    pub aof_key_gate: AofKeyGate,
    /// Test-only deterministic hook invoked immediately after
    /// `AofSeqTicket::acquire` and before engine mutation to test per-key
    /// `AofKeyGate` serialization against sequence-inversion races.
    #[cfg(test)]
    aof_pre_apply_hook: Option<AofPreAppendHook>,
    /// Test-only deterministic hook invoked immediately before `append_aof`
    /// to test apply-order vs AOF-append-order races.
    #[cfg(test)]
    aof_pre_append_hook: Option<AofPreAppendHook>,
    /// Test-only fault injector invoked around AOF append and fsync operations
    /// to deterministically test AOF error latching and `BGREWRITEAOF` recovery.
    #[cfg(test)]
    aof_io_fault_hook: Option<AofIoFaultHook>,
}

impl ServerState {
    /// Builds a new [`ServerState`] from `config`, loading any existing binary
    /// snapshot and then replaying any existing AOF file before opening the AOF
    /// for new appends.
    ///
    /// # Errors
    /// Returns an error string if snapshot loading, AOF replay, or opening fails.
    pub fn from_config(config: &ServerConfig) -> Result<Self, String> {
        let temp = Self {
            engine: Engine::new(config.engine),
            metrics: ServerMetrics::default(),
            requirepass: None,
            aof: None,
            aof_cond: Condvar::new(),
            aof_next_seq: AtomicU64::new(0),
            aof_buffered_seq: AtomicU64::new(0),
            aof_flushed_seq: AtomicU64::new(0),
            aof_faulted: AtomicBool::new(false),
            aof_fsync: config.fsync_policy,
            snapshot_path: None,
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
            #[cfg(test)]
            aof_io_fault_hook: None,
        };

        let has_existing_aof = config.aof_path.as_ref().is_some_and(|p| p.exists());

        // Single-source startup recovery (Redis appendonly semantics): when an
        // AOF file exists, it is the complete durability log and supersedes the
        // snapshot so non-idempotent commands (e.g. INCR) are never double-applied.
        if !has_existing_aof
            && let Some(snap_path) = &config.snapshot_path
            && snap_path.exists()
        {
            let _stats = load_snapshot(snap_path, |rec| match rec {
                SnapshotRecord::String {
                    key,
                    value,
                    expiry_ms,
                } => temp
                    .engine
                    .set(
                        &key,
                        &value,
                        SetOptions {
                            expiry_ms,
                            ..SetOptions::default()
                        },
                    )
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                SnapshotRecord::Hash {
                    key,
                    fields,
                    expiry_ms,
                } => {
                    let pairs: Vec<(&[u8], &[u8])> = fields
                        .iter()
                        .map(|(f, v)| (f.as_slice(), v.as_slice()))
                        .collect();
                    temp.engine.hset(&key, &pairs).map_err(|e| e.to_string())?;
                    if let Some(exp) = expiry_ms {
                        let _applied = temp.engine.pexpire_at(&key, exp);
                    }
                    Ok(())
                }
                SnapshotRecord::ZSet {
                    key,
                    entries,
                    expiry_ms,
                } => {
                    let pairs: Vec<(f64, &[u8])> =
                        entries.iter().map(|(s, m)| (*s, m.as_slice())).collect();
                    temp.engine.zadd(&key, &pairs).map_err(|e| e.to_string())?;
                    if let Some(exp) = expiry_ms {
                        let _applied = temp.engine.pexpire_at(&key, exp);
                    }
                    Ok(())
                }
                SnapshotRecord::Bitmap {
                    key,
                    bits,
                    expiry_ms,
                } => {
                    for off in bits {
                        temp.engine
                            .setbit(&key, off, true)
                            .map_err(|e| e.to_string())?;
                    }
                    if let Some(exp) = expiry_ms {
                        let _applied = temp.engine.pexpire_at(&key, exp);
                    }
                    Ok(())
                }
            })
            .map_err(|e| format!("failed to load snapshot `{}`: {e}", snap_path.display()))?;
        }

        let aof = match &config.aof_path {
            Some(path) => {
                if path.exists() {
                    let mut replay_state = ConnState::new(true);
                    let mut sink = Vec::new();
                    let mut reader = temp.engine.reader();
                    let mut cmd_index = 0u64;
                    let mut state_errors = 0u64;
                    let mut first_state_err: Option<(u64, String)> = None;
                    let _stats = replay_aof(path, true, |cmd| {
                        cmd_index += 1;
                        sink.clear();
                        temp.dispatch_direct(cmd, &mut replay_state, &mut reader, &mut sink, false);
                        if sink.starts_with(b"-") {
                            let err_line = sink
                                .split(|&b| b == b'\r' || b == b'\n')
                                .next()
                                .unwrap_or(&sink);
                            match classify_replay_error(err_line) {
                                ReplayErrorKind::Oom => {
                                    return Err(format!(
                                        "replayed AOF command #{cmd_index} exceeded maxmemory (raise --maxmemory to load this AOF): {}",
                                        String::from_utf8_lossy(err_line)
                                    ));
                                }
                                ReplayErrorKind::StateDependent => {
                                    state_errors += 1;
                                    if first_state_err.is_none() {
                                        first_state_err = Some((
                                            cmd_index,
                                            String::from_utf8_lossy(err_line).into_owned(),
                                        ));
                                    }
                                    return Ok(());
                                }
                                ReplayErrorKind::Fatal => {
                                    return Err(format!(
                                        "replayed AOF command #{cmd_index} returned error: {}",
                                        String::from_utf8_lossy(err_line)
                                    ));
                                }
                            }
                        }
                        Ok(())
                    })
                    .map_err(|e| format!("failed to replay AOF `{}`: {e}", path.display()))?;
                    if state_errors > 0
                        && let Some((first_idx, first_msg)) = first_state_err
                    {
                        eprintln!(
                            "WARNING: AOF replay of `{}` skipped {state_errors} state-dependent command error(s) (e.g. after unlogged maxmemory eviction); first at command #{first_idx}: {first_msg}",
                            path.display()
                        );
                    }
                }
                let writer = AofWriter::open(path, config.fsync_policy)
                    .map_err(|e| format!("failed to open AOF `{}`: {e}", path.display()))?;
                Some(Mutex::new(AofCommitState::new(writer)))
            }
            None => None,
        };

        Ok(Self {
            engine: temp.engine,
            metrics: ServerMetrics::default(),
            requirepass: config.requirepass.as_ref().map(|s| s.as_bytes().to_vec()),
            aof,
            aof_cond: Condvar::new(),
            aof_next_seq: AtomicU64::new(0),
            aof_buffered_seq: AtomicU64::new(0),
            aof_flushed_seq: AtomicU64::new(0),
            aof_faulted: AtomicBool::new(false),
            aof_fsync: config.fsync_policy,
            snapshot_path: config.snapshot_path.clone(),
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
            #[cfg(test)]
            aof_io_fault_hook: None,
        })
    }

    /// Periodically flushes and fsyncs buffered AOF writes when
    /// `FsyncPolicy::EverySec` is configured. Latches the AOF fault state on
    /// I/O error so no subsequent writes append past a failed sync.
    pub fn sync_aof_if_dirty(&self) {
        if self.aof_fsync == FsyncPolicy::EverySec
            && let Some(aof_mutex) = &self.aof
            && let Ok(mut guard) = aof_mutex.lock()
            && guard.faulted.is_none()
        {
            #[cfg(test)]
            if let Some(ref hook) = self.aof_io_fault_hook
                && let Err(e) = hook(AofIoOp::Sync, guard.writer.path(), &[])
            {
                let msg = format!("ERR AOF sync failed: {e}");
                guard.faulted = Some(msg);
                self.aof_faulted.store(true, Ordering::Release);
                return;
            }
            match guard.writer.sync_if_dirty() {
                Ok(()) => {
                    guard.flushed_seq = guard.next_emit_seq;
                    self.aof_flushed_seq
                        .store(guard.flushed_seq, Ordering::Release);
                }
                Err(e) => {
                    let msg = format!("ERR AOF sync failed: {e}");
                    guard.faulted = Some(msg);
                    self.aof_faulted.store(true, Ordering::Release);
                }
            }
        }
    }

    /// Saves a CRC64-checksummed binary snapshot atomically to `self.snapshot_path`.
    ///
    /// Uses stateless key-bookmark scans so no reclamation epoch pin is held
    /// across disk I/O (`AGENTS.md` §2.5).
    ///
    /// # Errors
    /// Returns an error string if no snapshot path is configured or writing fails.
    pub fn save_snapshot(&self) -> Result<(), String> {
        let Some(path) = &self.snapshot_path else {
            return Err("ERR snapshot path not configured (--snapshot)".to_string());
        };
        let now_ms = self.engine.now_ms();
        let _stats = save_snapshot_atomic(path, |writer| {
            let mut cursor: Option<Vec<u8>> = None;
            loop {
                let page = self.engine.scan(cursor.as_deref(), b"", 256);
                for key in page.items {
                    let Some(ktype) = self.engine.key_type(&key) else {
                        continue;
                    };
                    let pttl = self.engine.pttl(&key);
                    let expiry_ms = if pttl > 0 {
                        Some(now_ms.saturating_add(pttl as u64))
                    } else {
                        None
                    };
                    let record = match ktype {
                        KeyType::String => {
                            let Ok(Some(value)) = self.engine.get(&key) else {
                                continue;
                            };
                            SnapshotRecord::String {
                                key,
                                value,
                                expiry_ms,
                            }
                        }
                        KeyType::Hash => {
                            let mut fields = Vec::new();
                            let mut hcur: Option<Vec<u8>> = None;
                            while let Ok(hp) = self.engine.hscan(&key, hcur.as_deref(), 256) {
                                fields.extend(hp.items);
                                hcur = hp.next_cursor;
                                if hcur.is_none() {
                                    break;
                                }
                            }
                            SnapshotRecord::Hash {
                                key,
                                fields,
                                expiry_ms,
                            }
                        }
                        KeyType::ZSet => {
                            let Ok(items) = self.engine.zrange_by_rank(&key, 0, -1, false) else {
                                continue;
                            };
                            let entries = items.into_iter().map(|(m, s)| (s, m)).collect();
                            SnapshotRecord::ZSet {
                                key,
                                entries,
                                expiry_ms,
                            }
                        }
                        KeyType::Bitmap => {
                            let Ok(bits) = self.engine.bitmap_set_offsets(&key) else {
                                continue;
                            };
                            SnapshotRecord::Bitmap {
                                key,
                                bits,
                                expiry_ms,
                            }
                        }
                    };
                    writer.write_record(&record)?;
                }
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            Ok(())
        })
        .map_err(|e| format!("ERR snapshot save failed: {e}"))?;
        Ok(())
    }

    /// Rewrites and compacts the configured AOF file atomically using stateless
    /// key-bookmark scans (`AGENTS.md` §2.5), then reopens the live `AofWriter`.
    ///
    /// # Errors
    /// Returns an error string if AOF is not enabled or rewrite fails.
    pub fn rewrite_aof(&self) -> Result<(), String> {
        self.rewrite_aof_inner(false)
    }

    fn rewrite_aof_inner(&self, in_tx: bool) -> Result<(), String> {
        let Some(aof_mutex) = &self.aof else {
            return Err("ERR AOF not configured (--aof)".to_string());
        };
        // Hold exclusive tx_gate (unless already held by EXEC) so concurrent
        // writes cannot race between scan and reopen.
        let _tx_guard = if !in_tx {
            Some(self.tx_gate.write())
        } else {
            None
        };
        let mut guard = aof_mutex
            .lock()
            .map_err(|_| "ERR AOF mutex poisoned".to_string())?;
        let target_path = guard.writer.path().to_path_buf();
        let now_ms = self.engine.now_ms();
        let (_written, new_writer) =
            rewrite_aof_atomic_and_open(&target_path, self.aof_fsync, |sink| {
                let mut cursor: Option<Vec<u8>> = None;
                loop {
                    let page = self.engine.scan(cursor.as_deref(), b"", 256);
                    for key in page.items {
                        let Some(ktype) = self.engine.key_type(&key) else {
                            continue;
                        };
                        let pttl = self.engine.pttl(&key);
                        match ktype {
                            KeyType::String => {
                                if let Some(val) = self.engine.get(&key).map_err(|e| {
                                    AofError::Apply(format!(
                                        "engine read error during AOF rewrite: {e}"
                                    ))
                                })? {
                                    sink.write_command(&[b"SET", &key, &val])?;
                                }
                            }
                            KeyType::Hash => {
                                let mut hcur: Option<Vec<u8>> = None;
                                loop {
                                    let hp = self
                                        .engine
                                        .hscan(&key, hcur.as_deref(), 256)
                                        .map_err(|e| {
                                            AofError::Apply(format!(
                                                "engine hscan error during AOF rewrite: {e}"
                                            ))
                                        })?;
                                    for (f, v) in hp.items {
                                        sink.write_command(&[b"HSET", &key, &f, &v])?;
                                    }
                                    hcur = hp.next_cursor;
                                    if hcur.is_none() {
                                        break;
                                    }
                                }
                            }
                            KeyType::ZSet => {
                                let items = self
                                    .engine
                                    .zrange_by_rank(&key, 0, -1, false)
                                    .map_err(|e| {
                                        AofError::Apply(format!(
                                            "engine zrange error during AOF rewrite: {e}"
                                        ))
                                    })?;
                                for (m, s) in items {
                                    let s_str = format_score(s);
                                    sink.write_command(&[b"ZADD", &key, s_str.as_bytes(), &m])?;
                                }
                            }
                            KeyType::Bitmap => {
                                let bits = self.engine.bitmap_set_offsets(&key).map_err(|e| {
                                    AofError::Apply(format!(
                                        "engine bitmap error during AOF rewrite: {e}"
                                    ))
                                })?;
                                for off in bits {
                                    let off_s = off.to_string();
                                    sink.write_command(&[b"SETBIT", &key, off_s.as_bytes(), b"1"])?;
                                }
                            }
                        }
                        if pttl > 0 {
                            let exp_s = now_ms.saturating_add(pttl as u64).to_string();
                            sink.write_command(&[b"PEXPIREAT", &key, exp_s.as_bytes()])?;
                        }
                    }
                    cursor = page.next_cursor;
                    if cursor.is_none() {
                        break;
                    }
                }
                Ok(())
            })
            .map_err(|e| format!("ERR AOF rewrite failed: {e}"))?;

        // Install the pre-opened replacement writer immediately after rename so
        // `guard.writer` never stays attached to the unlinked old inode.
        guard.writer = new_writer;

        // Fsync the parent directory so the atomic rename is durable across
        // power loss; any post-rename error latches the AOF fault state so
        // subsequent writes never succeed on an unverified log.
        if let Err(e) = sync_parent_dir(&target_path) {
            let msg = format!("ERR AOF rewrite parent-dir sync failed: {e}");
            guard.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }
        #[cfg(test)]
        if let Some(ref hook) = self.aof_io_fault_hook
            && let Err(e) = hook(AofIoOp::PostRename, &target_path, &[])
        {
            let msg = format!("ERR AOF rewrite finalization failed: {e}");
            guard.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }

        // AOF now contains a fresh, complete snapshot of live in-memory state;
        // clear any latched AOF error state and advance `flushed_seq` so
        // concurrent connections whose writes were already applied in memory
        // see them durably covered by the rewritten AOF.
        guard.faulted = None;
        self.aof_faulted.store(false, Ordering::Release);
        guard.flushed_seq = guard.next_emit_seq;
        self.aof_flushed_seq
            .store(guard.flushed_seq, Ordering::Release);
        self.aof_buffered_seq
            .store(guard.next_emit_seq, Ordering::Release);
        Ok(())
    }

    /// Flushes and fsyncs the AOF file during graceful shutdown.
    ///
    /// When the AOF is in a latched fault state, refuses to flush un-flushed
    /// post-fault bytes from `BufWriter` but still calls `sync_data_only()` so
    /// earlier acknowledged writes already in the OS page cache are synced to
    /// disk before returning the latched error.
    ///
    /// # Errors
    /// Returns an error string if the AOF is in a latched error state or if
    /// flushing or fsyncing fails.
    pub fn flush_aof(&self) -> Result<(), String> {
        if let Some(aof_mutex) = &self.aof {
            let mut guard = aof_mutex
                .lock()
                .map_err(|_| "AOF mutex poisoned".to_string())?;
            if let Some(fault) = guard.faulted.clone() {
                // Do not flush post-fault buffered bytes, but still fsync
                // earlier acknowledged data already in the OS page cache.
                let _sync_res = guard.writer.sync_data_only();
                return Err(fault);
            }
            if let Err(e) = guard.writer.flush_and_sync() {
                let msg = format!("AOF flush failed: {e}");
                guard.faulted = Some(msg.clone());
                self.aof_faulted.store(true, Ordering::Release);
                return Err(msg);
            }
            guard.flushed_seq = guard.next_emit_seq;
            self.aof_flushed_seq
                .store(guard.flushed_seq, Ordering::Release);
        }
        Ok(())
    }

    /// Returns the total number of explicit `BufWriter::flush` calls completed
    /// by the active `AofWriter`, or `0` if AOF is disabled.
    #[must_use]
    pub fn aof_flushes_total(&self) -> u64 {
        let Some(aof_mutex) = &self.aof else {
            return 0;
        };
        aof_mutex
            .lock()
            .map(|guard| guard.writer.flushes_total())
            .unwrap_or(0)
    }

    /// Flushes buffered AOF frames to the OS page cache (`write(2)` only)
    /// covering at least `target_seq` (1-based).
    ///
    /// Under `FsyncPolicy::EverySec`, leaves `dirty = true` so the 1 s
    /// background [`Self::sync_aof_if_dirty`] tick performs `sync_data()`
    /// without blocking worker threads on inline `fsync`.
    fn flush_aof_up_to(&self, target_seq: u64) -> Result<(), (String, u64)> {
        let Some(aof_mutex) = &self.aof else {
            return Ok(());
        };
        if target_seq == 0 {
            return Ok(());
        }
        if !self.aof_faulted.load(Ordering::Acquire)
            && self.aof_flushed_seq.load(Ordering::Acquire) >= target_seq
        {
            return Ok(());
        }

        let mut st = aof_mutex
            .lock()
            .map_err(|_| ("ERR AOF mutex poisoned".to_string(), 0))?;
        if st.faulted.is_none() && st.flushed_seq >= target_seq {
            return Ok(());
        }
        if let Some(ref fault) = st.faulted {
            return Err((fault.clone(), st.flushed_seq));
        }

        #[cfg(test)]
        let injected = if let Some(ref hook) = self.aof_io_fault_hook {
            hook(AofIoOp::Flush, st.writer.path(), &[])
        } else {
            Ok(())
        };
        #[cfg(not(test))]
        let injected: Result<(), String> = Ok(());

        let res = injected
            .map_err(|e| format!("ERR AOF append failed: {e}"))
            .and_then(|()| {
                st.writer
                    .flush_to_page_cache()
                    .map_err(|e| format!("ERR AOF append failed: {e}"))
            });

        match res {
            Ok(()) => {
                st.flushed_seq = st.next_emit_seq;
                self.aof_flushed_seq
                    .store(st.flushed_seq, Ordering::Release);
                Ok(())
            }
            Err(msg) => {
                let flushed_before = st.flushed_seq;
                st.faulted = Some(msg.clone());
                self.aof_faulted.store(true, Ordering::Release);
                Err((msg, flushed_before))
            }
        }
    }

    /// Finalizes AOF page-cache durability for a pipelined connection batch
    /// immediately before `write_buf` is written to the client socket.
    ///
    /// - Under `FsyncPolicy::Always` (or AOF disabled): no-op (writes already
    ///   flushed and fsynced in `commit_aof_raw_ordered`).
    /// - Under `FsyncPolicy::EverySec` and `FsyncPolicy::No`:
    ///   - Write or mixed batches issue a `write(2)`-only page-cache flush up
    ///     to `max(max_seq, buffered_seq)` once per batch (`EverySec` `fsync`
    ///     is left to the 1 s background tick); on failure, `aof_faulted`
    ///     latches and every un-flushed non-error reply in
    ///     `conn.pending_aof_replies` (`seq_token > flushed`) is conservatively
    ///     rewritten to `-ERR AOF append failed: ...`, keeping reads,
    ///     already-errored replies, and reply order intact.
    ///   - Read-only batches check `!aof_faulted && aof_flushed_seq <
    ///     aof_buffered_seq` (Option B) and issue a `write(2)`-only flush; if
    ///     that flush fails, `aof_faulted` latches while read replies stay
    ///     intact, and subsequent read-only batches skip `aof_mutex` while
    ///     faulted.
    pub fn finalize_batch_aof(&self, conn: &mut ConnState, write_buf: &mut Vec<u8>) {
        if self.aof.is_none() || self.aof_fsync == FsyncPolicy::Always {
            conn.pending_aof_replies.clear();
            return;
        }

        if conn.pending_aof_replies.is_empty() {
            if !self.aof_faulted.load(Ordering::Acquire) {
                let buffered = self.aof_buffered_seq.load(Ordering::Acquire);
                if buffered > 0 && self.aof_flushed_seq.load(Ordering::Acquire) < buffered {
                    let _res = self.flush_aof_up_to(buffered);
                }
            }
            return;
        }

        let max_seq = conn
            .pending_aof_replies
            .iter()
            .map(|r| r.seq_token)
            .max()
            .unwrap_or(0);
        let buffered = self.aof_buffered_seq.load(Ordering::Acquire);
        let target = max_seq.max(buffered);

        if let Err((err_msg, flushed_seq)) = self.flush_aof_up_to(target) {
            let mut rebuilt = Vec::with_capacity(write_buf.len() + 64);
            let mut cursor = 0usize;
            for entry in &conn.pending_aof_replies {
                if entry.reply_start > cursor {
                    rebuilt.extend_from_slice(&write_buf[cursor..entry.reply_start]);
                }
                let already_error = write_buf.get(entry.reply_start) == Some(&b'-');
                if entry.seq_token <= flushed_seq || already_error {
                    rebuilt.extend_from_slice(&write_buf[entry.reply_start..entry.reply_end]);
                } else {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(err_msg.as_bytes(), &mut rebuilt);
                }
                cursor = entry.reply_end;
            }
            if cursor < write_buf.len() {
                rebuilt.extend_from_slice(&write_buf[cursor..]);
            }
            *write_buf = rebuilt;
        }

        conn.pending_aof_replies.clear();
    }

    /// Dispatches one parsed RESP command using a caller-reused [`EngineReader`],
    /// handling `AUTH`, `MULTI`/`EXEC`, `DISCARD`, AOF logging, and response
    /// encoding into `out`.
    pub fn handle_command(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
    ) {
        if args.is_empty() {
            return;
        }

        let mut cmd_buf = [0u8; 24];
        let cmd = uppercase_stack(args[0], &mut cmd_buf);

        // Commands allowed before AUTH
        if !conn.authenticated && !matches!(cmd, b"AUTH" | b"HELLO" | b"PING" | b"QUIT") {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(b"NOAUTH Authentication required.", out);
            return;
        }

        // Fast-path common read/write commands while holding this worker's
        // StripedTxGate read stripe across both engine execution and AOF append.
        if !conn.in_multi {
            match cmd {
                b"GET" => {
                    if args.len() != 2 {
                        self.err_arity("get", out);
                    } else {
                        let _rg = self.tx_gate.read(conn.worker_stripe);
                        match self
                            .engine
                            .get_with_reader(reader, args[1], |v| encode_bulk_string(v, out))
                        {
                            Ok(Some(())) => {}
                            Ok(None) => encode_nil(conn.resp3, out),
                            Err(e) => self.err_engine(e, out),
                        }
                    }
                    return;
                }
                b"SET" => {
                    let _rg = self.tx_gate.read(conn.worker_stripe);
                    if self.aof_faulted.load(Ordering::Acquire) {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(AOF_FAULTED_ERR, out);
                        return;
                    }
                    let reply_start = out.len();
                    // Hold this key's AOF stripe and assign a pre-visibility
                    // global sequence ticket BEFORE engine mutation so both
                    // same-key apply order and cross-key causal order are
                    // preserved without serializing distinct-key mutations.
                    let _key_guard = if self.aof.is_some() && args.len() >= 2 {
                        self.aof_key_gate.lock_single(args[1])
                    } else {
                        AofKeyGuard::None
                    };
                    let seq_ticket = if self.aof.is_some() {
                        AofSeqTicket::acquire(self)
                    } else {
                        AofSeqTicket::none(self)
                    };
                    #[cfg(test)]
                    if self.aof.is_some()
                        && let Some(ref hook) = self.aof_pre_apply_hook
                    {
                        hook(args);
                    }
                    let mutated = self.handle_set(args, conn.resp3, reader, out, true);
                    if mutated {
                        #[cfg(test)]
                        if let Some(ref hook) = self.aof_pre_append_hook {
                            hook(args);
                        }
                        match seq_ticket.commit(args, &mut conn.aof_encode_buf) {
                            Ok(Some(seq_token)) => {
                                conn.record_pending_aof(reply_start, out.len(), seq_token);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                out.truncate(reply_start);
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(e.as_bytes(), out);
                            }
                        }
                    }
                    return;
                }
                _ => {}
            }
        }

        // Transaction control
        match cmd {
            b"MULTI" => {
                if conn.in_multi {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(b"ERR MULTI calls can not be nested", out);
                } else {
                    conn.in_multi = true;
                    conn.multi_dirty = false;
                    conn.queued.clear();
                    encode_simple_string(b"OK", out);
                }
                return;
            }
            b"DISCARD" => {
                if !conn.in_multi {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(b"ERR DISCARD without MULTI", out);
                } else {
                    conn.in_multi = false;
                    conn.multi_dirty = false;
                    conn.queued.clear();
                    encode_simple_string(b"OK", out);
                }
                return;
            }
            b"EXEC" => {
                if !conn.in_multi {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(b"ERR EXEC without MULTI", out);
                    return;
                }
                conn.in_multi = false;
                if conn.multi_dirty {
                    conn.multi_dirty = false;
                    conn.queued.clear();
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"EXECABORT Transaction discarded because of previous errors.",
                        out,
                    );
                    return;
                }
                let queued = std::mem::take(&mut conn.queued);
                let _tx_guard = self.tx_gate.write();
                if self.aof_faulted.load(Ordering::Acquire)
                    && queued.iter().any(|qcmd| {
                        qcmd.first().is_some_and(|c| {
                            let mut buf = [0u8; 24];
                            is_mutating_command(uppercase_stack(c, &mut buf))
                        })
                    })
                {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(AOF_FAULTED_ERR, out);
                    return;
                }
                let reply_start = out.len();
                let seq_ticket = if self.aof.is_some() {
                    AofSeqTicket::acquire(self)
                } else {
                    AofSeqTicket::none(self)
                };
                let mut tx_aof_sink: (Vec<u8>, u64) = (Vec::new(), 0);

                // Detect persistence commands (`SAVE`, `BGSAVE`, `BGREWRITEAOF`)
                // queued inside `MULTI`: execute them only AFTER the entire
                // transaction commits in memory and AOF (still under
                // `tx_gate.write()`), preserving exact reply order so rewrites
                // and snapshots never split a transaction.
                #[derive(Clone, Copy)]
                enum DeferredAdmin {
                    Save,
                    BgSave,
                    BgRewriteAof,
                }
                let has_deferred_admin = queued.iter().any(|qcmd| {
                    qcmd.first().is_some_and(|c| {
                        let mut buf = [0u8; 24];
                        matches!(
                            uppercase_stack(c, &mut buf),
                            b"SAVE" | b"BGSAVE" | b"BGREWRITEAOF"
                        )
                    })
                });

                if !has_deferred_admin {
                    encode_array_header(queued.len(), out);
                    for qcmd in &queued {
                        let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                        // Buffer mutated commands into `tx_aof_sink` so they commit
                        // atomically inside a single `MULTI ... EXEC` AOF frame.
                        self.dispatch_direct_inner(
                            &refs,
                            conn,
                            reader,
                            out,
                            AofLogMode::InTx(&mut tx_aof_sink),
                        );
                    }
                    if tx_aof_sink.1 > 0 {
                        conn.aof_encode_buf.clear();
                        encode_aof_command(&[b"MULTI"], &mut conn.aof_encode_buf);
                        conn.aof_encode_buf.extend_from_slice(&tx_aof_sink.0);
                        encode_aof_command(&[b"EXEC"], &mut conn.aof_encode_buf);
                        match seq_ticket.commit_raw(&conn.aof_encode_buf, tx_aof_sink.1) {
                            Ok(Some(seq_token)) => {
                                conn.record_pending_aof(reply_start, out.len(), seq_token);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                out.truncate(reply_start);
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(e.as_bytes(), out);
                            }
                        }
                    }
                } else {
                    let mut replies: Vec<Vec<u8>> = vec![Vec::new(); queued.len()];
                    let mut deferred: Vec<(usize, DeferredAdmin)> = Vec::new();
                    for (idx, qcmd) in queued.iter().enumerate() {
                        let admin_op = qcmd.first().and_then(|c| {
                            let mut buf = [0u8; 24];
                            match uppercase_stack(c, &mut buf) {
                                b"SAVE" => Some(DeferredAdmin::Save),
                                b"BGSAVE" => Some(DeferredAdmin::BgSave),
                                b"BGREWRITEAOF" => Some(DeferredAdmin::BgRewriteAof),
                                _ => None,
                            }
                        });
                        if let Some(op) = admin_op {
                            deferred.push((idx, op));
                            continue;
                        }
                        let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                        self.dispatch_direct_inner(
                            &refs,
                            conn,
                            reader,
                            &mut replies[idx],
                            AofLogMode::InTx(&mut tx_aof_sink),
                        );
                    }
                    let mut deferred_seq_token: Option<u64> = None;
                    if tx_aof_sink.1 > 0 {
                        conn.aof_encode_buf.clear();
                        encode_aof_command(&[b"MULTI"], &mut conn.aof_encode_buf);
                        conn.aof_encode_buf.extend_from_slice(&tx_aof_sink.0);
                        encode_aof_command(&[b"EXEC"], &mut conn.aof_encode_buf);
                        match seq_ticket.commit_raw(&conn.aof_encode_buf, tx_aof_sink.1) {
                            Ok(tok) => deferred_seq_token = tok,
                            Err(e) => {
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(e.as_bytes(), out);
                                return;
                            }
                        }
                    } else {
                        drop(seq_ticket);
                    }
                    // Now that the full transaction is committed in memory and
                    // AOF, run deferred persistence commands under the same
                    // `tx_gate.write()` guard and place their replies in the
                    // original slot positions.
                    for (idx, op) in deferred {
                        let slot = &mut replies[idx];
                        match op {
                            DeferredAdmin::Save => match self.save_snapshot() {
                                Ok(()) => encode_simple_string(b"OK", slot),
                                Err(msg) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(msg.as_bytes(), slot);
                                }
                            },
                            DeferredAdmin::BgSave => match self.save_snapshot() {
                                Ok(()) => encode_simple_string(b"Background saving started", slot),
                                Err(msg) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(msg.as_bytes(), slot);
                                }
                            },
                            DeferredAdmin::BgRewriteAof => match self.rewrite_aof_inner(true) {
                                Ok(()) => encode_simple_string(
                                    b"Background append only file rewriting started",
                                    slot,
                                ),
                                Err(msg) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(msg.as_bytes(), slot);
                                }
                            },
                        }
                    }
                    encode_array_header(replies.len(), out);
                    for reply in &replies {
                        out.extend_from_slice(reply);
                    }
                    if let Some(seq_token) = deferred_seq_token {
                        conn.record_pending_aof(reply_start, out.len(), seq_token);
                    }
                }
                return;
            }
            _ => {}
        }

        if conn.in_multi {
            match check_command_arity(cmd, args.len()) {
                CommandArityCheck::Ok => {
                    conn.queued.push(args.iter().map(|s| s.to_vec()).collect());
                    encode_simple_string(b"QUEUED", out);
                }
                CommandArityCheck::WrongArity => {
                    conn.multi_dirty = true;
                    let lower = String::from_utf8_lossy(cmd).to_ascii_lowercase();
                    self.err_arity(&lower, out);
                }
                CommandArityCheck::Unknown => {
                    conn.multi_dirty = true;
                    self.err_unknown_command(args[0], out);
                }
            }
            return;
        }

        self.dispatch_direct(args, conn, reader, out, true);
    }

    /// Commits (or skips, when `payload` is `None`) global sequence slot `seq`
    /// in strict ascending order into the single AOF file.
    ///
    /// Pre-encodes the RESP frame outside `aof_mutex`. When `seq == next_emit_seq`,
    /// writes `seq` plus any contiguous ready entries from `pending`, applies
    /// the configured [`FsyncPolicy`] once for the coalesced batch (group commit
    /// under `FsyncPolicy::Always`), and wakes waiting threads. When
    /// `seq > next_emit_seq`, stashes `seq` in `pending` and waits on
    /// `self.aof_cond` until `seq` has been emitted and synced.
    ///
    /// Global deadlock-free lock hierarchy:
    /// `tx_gate -> aof_key_locks[0..63] (ascending) -> aof_mutex -> shard mutation_lock`.
    /// Because `aof_next_seq` is always acquired *after* `aof_key_locks`, a
    /// thread with a lower sequence number already holds all of its key stripes
    /// and can never block on a higher-sequence thread's key stripes.
    ///
    /// On I/O failure (append, short write, or fsync), `AofCommitState` latches
    /// `faulted` and sets `self.aof_faulted` so no subsequent frame is appended
    /// past the failed command or partial frame. The caller truncates the client
    /// reply and returns an error; the already-applied in-memory mutation is not
    /// rolled back, and subsequent mutating commands are rejected before
    /// modifying memory (while reads and `BGREWRITEAOF` remain available). A
    /// successful `BGREWRITEAOF` atomically rewrites the full live state into a
    /// clean AOF file and clears the fault state; a restart without a prior
    /// rewrite drops the unlogged in-memory change (and truncates any trailing
    /// partial frame cleanly at EOF). Passive/active TTL expiry deletes and
    /// `maxmemory` eviction deletes are not logged to the AOF (TTL expiry is
    /// persisted via absolute `PXAT`/`PEXPIREAT` timestamps; eviction remains
    /// in-memory only).
    fn commit_aof_ordered(
        &self,
        seq: u64,
        payload: Option<(&[&[u8]], &mut Vec<u8>)>,
    ) -> Result<(), String> {
        if self.aof.is_none() {
            return Ok(());
        }
        let encoded_opt: Option<(&[u8], u64)> = if let Some((args, encode_buf)) = payload {
            let rewritten = rewrite_relative_ttl_for_aof(args, self.engine.now_ms());
            encode_buf.clear();
            if let Some(ref owned) = rewritten {
                let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
                encode_aof_command(&refs, encode_buf);
            } else {
                encode_aof_command(args, encode_buf);
            }
            Some((encode_buf.as_slice(), 1))
        } else {
            None
        };
        self.commit_aof_raw_ordered(seq, encoded_opt)
    }

    fn commit_aof_raw_ordered(
        &self,
        seq: u64,
        encoded_opt: Option<(&[u8], u64)>,
    ) -> Result<(), String> {
        let Some(aof_mutex) = &self.aof else {
            return Ok(());
        };

        let mut st = aof_mutex
            .lock()
            .map_err(|_| "ERR AOF mutex poisoned".to_string())?;

        if seq != st.next_emit_seq {
            st.pending
                .insert(seq, encoded_opt.map(|(b, c)| (b.to_vec(), c)));
            while st.next_emit_seq <= seq {
                st = self
                    .aof_cond
                    .wait(st)
                    .map_err(|_| "ERR AOF mutex poisoned".to_string())?;
            }
            return st.waiter_results.remove(&seq).unwrap_or(Ok(()));
        }

        // Fast path: our sequence is next in line. Emit ourselves + drain any
        // contiguous ready waiters in one coalesced batch. Once an I/O fault
        // latches, stop writing immediately so no later frame appends past a
        // gap or partial frame, while still advancing `next_emit_seq` so
        // waiting threads wake cleanly.
        let mut wrote_any = false;
        let mut appended_count = 0u64;
        let append_entry = |st: &mut AofCommitState,
                            bytes: &[u8],
                            cmd_count: u64,
                            wrote_any: &mut bool,
                            appended_count: &mut u64|
         -> Result<(), String> {
            if let Some(ref fault) = st.faulted {
                return Err(fault.clone());
            }
            #[cfg(test)]
            if let Some(ref hook) = self.aof_io_fault_hook
                && let Err(e) = hook(AofIoOp::Append, st.writer.path(), bytes)
            {
                let msg = format!("ERR AOF append failed: {e}");
                st.faulted = Some(msg.clone());
                self.aof_faulted.store(true, Ordering::Release);
                return Err(msg);
            }
            match st.writer.append_raw_buffered(bytes) {
                Ok(()) => {
                    *wrote_any = true;
                    *appended_count += cmd_count;
                    Ok(())
                }
                Err(e) => {
                    let msg = format!("ERR AOF append failed: {e}");
                    st.faulted = Some(msg.clone());
                    self.aof_faulted.store(true, Ordering::Release);
                    Err(msg)
                }
            }
        };

        let mut own_result = if let Some((bytes, count)) = encoded_opt {
            append_entry(&mut st, bytes, count, &mut wrote_any, &mut appended_count)
        } else {
            Ok(())
        };
        st.next_emit_seq = seq + 1;

        let mut drained_seqs: Vec<(u64, bool, Result<(), String>)> = Vec::new();
        loop {
            let cur_seq = st.next_emit_seq;
            let Some(next_payload) = st.pending.remove(&cur_seq) else {
                break;
            };
            let (has_payload, res) = if let Some((bytes, count)) = next_payload {
                (
                    true,
                    append_entry(&mut st, &bytes, count, &mut wrote_any, &mut appended_count),
                )
            } else {
                (false, Ok(()))
            };
            drained_seqs.push((cur_seq, has_payload, res));
            st.next_emit_seq = cur_seq + 1;
        }

        let sync_res = if wrote_any && st.faulted.is_none() {
            if self.aof_fsync == FsyncPolicy::Always {
                #[cfg(test)]
                let injected = if let Some(ref hook) = self.aof_io_fault_hook {
                    hook(AofIoOp::Sync, st.writer.path(), &[])
                        .map_err(|e| format!("ERR AOF append failed: {e}"))
                } else {
                    Ok(())
                };
                #[cfg(not(test))]
                let injected: Result<(), String> = Ok(());

                let res = injected.and_then(|()| {
                    st.writer
                        .apply_fsync_policy()
                        .map_err(|e| format!("ERR AOF append failed: {e}"))
                });
                match res {
                    Ok(()) => {
                        st.flushed_seq = st.next_emit_seq;
                        self.aof_flushed_seq
                            .store(st.flushed_seq, Ordering::Release);
                        self.aof_buffered_seq
                            .store(st.next_emit_seq, Ordering::Release);
                        Ok(())
                    }
                    Err(e) => {
                        st.faulted = Some(e.clone());
                        self.aof_faulted.store(true, Ordering::Release);
                        Err(e)
                    }
                }
            } else {
                // Under `EverySec` and `No`, frames remain in `BufWriter` until
                // `finalize_batch_aof` flushes the entire pipeline batch once
                // before the socket write.
                self.aof_buffered_seq
                    .store(st.next_emit_seq, Ordering::Release);
                Ok(())
            }
        } else if wrote_any {
            // A later entry in this coalesced batch faulted before the batch
            // was flushed to the OS page cache (and fsynced under `Always`);
            // do not acknowledge any un-flushed earlier entries in this batch.
            Err(st
                .faulted
                .clone()
                .unwrap_or_else(|| "ERR AOF append failed".to_string()))
        } else {
            Ok(())
        };

        if appended_count > 0 {
            self.metrics
                .aof_appends_total
                .fetch_add(appended_count, Ordering::Relaxed);
        }

        if encoded_opt.is_some()
            && own_result.is_ok()
            && let Err(ref e) = sync_res
        {
            own_result = Err(e.clone());
        }

        if !drained_seqs.is_empty() {
            for (dseq, has_payload, mut dres) in drained_seqs {
                if has_payload
                    && dres.is_ok()
                    && let Err(ref e) = sync_res
                {
                    dres = Err(e.clone());
                }
                st.waiter_results.insert(dseq, dres);
            }
            self.aof_cond.notify_all();
        }

        own_result
    }

    fn dispatch_direct(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        log_aof: bool,
    ) {
        let mode = if log_aof {
            AofLogMode::Direct
        } else {
            AofLogMode::None
        };
        self.dispatch_direct_inner(args, conn, reader, out, mode);
    }

    fn dispatch_direct_inner(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        mode: AofLogMode<'_>,
    ) {
        let log_aof = !matches!(mode, AofLogMode::None);
        let in_tx = matches!(mode, AofLogMode::InTx(_));
        if args.is_empty() {
            return;
        }
        let reply_start = out.len();
        let mut cmd_buf = [0u8; 24];
        let cmd = uppercase_stack(args[0], &mut cmd_buf);
        // Single-source command & arity check shared with `MULTI` queue-time
        // validation so queued and direct dispatch can never drift.
        match check_command_arity(cmd, args.len()) {
            CommandArityCheck::Ok => {}
            CommandArityCheck::WrongArity => {
                let lower = String::from_utf8_lossy(cmd).to_ascii_lowercase();
                self.err_arity(&lower, out);
                return;
            }
            CommandArityCheck::Unknown => {
                self.err_unknown_command(args[0], out);
                return;
            }
        }
        let mut mutated = false;

        // Acquire tx_gate at most once per call stack (never re-entrantly) and
        // hold it across both the engine operation and the trailing AOF append:
        // - Inside EXEC (`in_tx`), the outer EXEC already holds an exclusive write guard.
        // - `BGREWRITEAOF` acquires its own exclusive write guard in `rewrite_aof_inner`.
        // - `MSET`, `FLUSHDB`, and `FLUSHALL` acquire an exclusive write guard so
        //   multi-key / whole-db mutations stay strictly ordered against every key.
        // - All other commands acquire this worker's cache-padded read stripe.
        let _tx_guard = if in_tx || cmd == b"BGREWRITEAOF" {
            TxGuard::None
        } else if matches!(cmd, b"MSET" | b"FLUSHDB" | b"FLUSHALL") {
            TxGuard::Write {
                _guard: self.tx_gate.write(),
            }
        } else {
            TxGuard::Read {
                _guard: self.tx_gate.read(conn.worker_stripe),
            }
        };

        if log_aof
            && !in_tx
            && self.aof.is_some()
            && is_mutating_command(cmd)
            && self.aof_faulted.load(Ordering::Acquire)
        {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(AOF_FAULTED_ERR, out);
            return;
        }

        // Hold per-key AOF stripe lock(s) across both engine mutation and
        // trailing AOF append when AOF logging is enabled (lock order:
        // tx_gate -> aof_key_locks[0..63] ascending -> aof_mutex).
        // Commands already holding tx_gate.write() (in_tx, MSET, FLUSHDB,
        // FLUSHALL) are globally exclusive and skip per-key stripe locks.
        let _key_guard = if log_aof
            && self.aof.is_some()
            && !in_tx
            && is_mutating_command(cmd)
            && !matches!(cmd, b"MSET" | b"FLUSHDB" | b"FLUSHALL")
            && args.len() >= 2
        {
            if matches!(cmd, b"DEL" | b"UNLINK") && args.len() > 2 {
                self.aof_key_gate.lock_multi(&args[1..])
            } else {
                self.aof_key_gate.lock_single(args[1])
            }
        } else {
            AofKeyGuard::None
        };

        // Acquire pre-visibility global AOF sequence ticket *after* key stripe
        // lock(s) and *before* mutating engine state. Inside `EXEC` (`in_tx`),
        // the outer `EXEC` holds a single sequence ticket for the framed
        // `MULTI ... EXEC` batch.
        let seq_ticket = if log_aof && !in_tx && self.aof.is_some() && is_mutating_command(cmd) {
            AofSeqTicket::acquire(self)
        } else {
            AofSeqTicket::none(self)
        };
        #[cfg(test)]
        if log_aof
            && !in_tx
            && self.aof.is_some()
            && is_mutating_command(cmd)
            && let Some(ref hook) = self.aof_pre_apply_hook
        {
            hook(args);
        }

        match cmd {
            // --- Connection & Server ---
            b"PING" => match args.len() {
                1 => encode_simple_string(b"PONG", out),
                2 => encode_bulk_string(args[1], out),
                _ => self.err_arity("ping", out),
            },
            b"ECHO" => {
                if args.len() != 2 {
                    self.err_arity("echo", out);
                } else {
                    encode_bulk_string(args[1], out);
                }
            }
            b"QUIT" => {
                conn.should_close = true;
                encode_simple_string(b"OK", out);
            }
            b"AUTH" => {
                if args.len() < 2 || args.len() > 3 {
                    self.err_arity("auth", out);
                } else {
                    let supplied = if args.len() == 3 { args[2] } else { args[1] };
                    match &self.requirepass {
                        Some(expected) if constant_time_eq(supplied, expected.as_slice()) => {
                            conn.authenticated = true;
                            encode_simple_string(b"OK", out);
                        }
                        Some(_) => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(b"WRONGPASS invalid password", out);
                        }
                        None => {
                            conn.authenticated = true;
                            encode_simple_string(b"OK", out);
                        }
                    }
                }
            }
            b"HELLO" => {
                self.handle_hello(args, conn, out);
            }
            b"CLIENT" => {
                if args.len() >= 2 {
                    let sub = ascii_upper(args[1]);
                    match sub.as_slice() {
                        b"SETNAME" if args.len() == 3 => {
                            conn.client_name = Some(args[2].to_vec());
                            encode_simple_string(b"OK", out);
                        }
                        b"GETNAME" => match &conn.client_name {
                            Some(name) => encode_bulk_string(name, out),
                            None => encode_nil(conn.resp3, out),
                        },
                        b"ID" => encode_integer(conn.id as i64, out),
                        _ => encode_simple_string(b"OK", out),
                    }
                } else {
                    self.err_arity("client", out);
                }
            }
            b"DBSIZE" => {
                encode_integer(self.engine.dbsize() as i64, out);
            }
            b"FLUSHDB" | b"FLUSHALL" => {
                self.engine.flushdb();
                mutated = true;
                encode_simple_string(b"OK", out);
            }
            b"INFO" => {
                let info = format!(
                    "# Server\r\nredis_version:7.2.0-expanse-kv\r\n\r\n# Keyspace\r\ndb0:keys={}\r\n# Memory\r\nused_memory:{}\r\n",
                    self.engine.dbsize(),
                    self.engine.mem_used()
                );
                encode_bulk_string(info.as_bytes(), out);
            }
            b"SAVE" => {
                if in_tx {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"ERR SAVE cannot be called inside a MULTI/EXEC transaction",
                        out,
                    );
                } else {
                    match self.save_snapshot() {
                        Ok(()) => encode_simple_string(b"OK", out),
                        Err(msg) => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(msg.as_bytes(), out);
                        }
                    }
                }
            }
            b"BGSAVE" => {
                if in_tx {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"ERR BGSAVE cannot be called inside a MULTI/EXEC transaction",
                        out,
                    );
                } else {
                    match self.save_snapshot() {
                        Ok(()) => encode_simple_string(b"Background saving started", out),
                        Err(msg) => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(msg.as_bytes(), out);
                        }
                    }
                }
            }
            b"BGREWRITEAOF" => {
                if in_tx {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"ERR BGREWRITEAOF cannot be called inside a MULTI/EXEC transaction",
                        out,
                    );
                } else {
                    match self.rewrite_aof_inner(false) {
                        Ok(()) => encode_simple_string(
                            b"Background append only file rewriting started",
                            out,
                        ),
                        Err(msg) => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(msg.as_bytes(), out);
                        }
                    }
                }
            }
            b"MEMORY" => {
                if args.len() >= 3 && ascii_upper(args[1]).as_slice() == b"USAGE" {
                    match self.engine.memory_usage(args[2]) {
                        Some(bytes) => encode_integer(bytes as i64, out),
                        None => encode_nil(conn.resp3, out),
                    }
                } else {
                    self.err_syntax(out);
                }
            }
            b"COMMAND" => {
                if args.len() >= 2 && ascii_upper(args[1]).as_slice() == b"DOCS" {
                    if conn.resp3 {
                        encode_map_header(0, out);
                    } else {
                        encode_array_header(0, out);
                    }
                } else {
                    encode_array_header(0, out);
                }
            }

            // --- Strings ---
            b"GET" => {
                if args.len() != 2 {
                    self.err_arity("get", out);
                } else {
                    match self
                        .engine
                        .get_with_reader(reader, args[1], |v| encode_bulk_string(v, out))
                    {
                        Ok(Some(())) => {}
                        Ok(None) => encode_nil(conn.resp3, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"SET" => {
                // Apply strict mutually-exclusive option validation to live
                // client commands (`log_aof == true`) while keeping legacy
                // permissive parsing on AOF replay (`log_aof == false`) so logs
                // written by earlier binaries still load cleanly.
                mutated = self.handle_set(args, conn.resp3, reader, out, log_aof);
            }
            b"MGET" => {
                if args.len() < 2 {
                    self.err_arity("mget", out);
                } else {
                    let keys: Vec<&[u8]> = args[1..].to_vec();
                    let vals = self.engine.mget(&keys);
                    encode_array_header(vals.len(), out);
                    for v in vals {
                        match v {
                            Some(bytes) => encode_bulk_string(&bytes, out),
                            None => encode_nil(conn.resp3, out),
                        }
                    }
                }
            }
            b"MSET" => {
                if args.len() < 3 || ((args.len() - 1) & 1) != 0 {
                    self.err_arity("mset", out);
                } else {
                    let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
                    let mut i = 1;
                    while i + 1 < args.len() {
                        pairs.push((args[i], args[i + 1]));
                        i += 2;
                    }
                    match self.engine.mset(&pairs) {
                        Ok(()) => {
                            mutated = true;
                            encode_simple_string(b"OK", out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"INCR" => {
                if args.len() != 2 {
                    self.err_arity("incr", out);
                } else {
                    match self.engine.incr_by(args[1], 1) {
                        Ok(v) => {
                            mutated = true;
                            encode_integer(v, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"DECR" => {
                if args.len() != 2 {
                    self.err_arity("decr", out);
                } else {
                    match self.engine.incr_by(args[1], -1) {
                        Ok(v) => {
                            mutated = true;
                            encode_integer(v, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"INCRBY" => {
                if args.len() != 3 {
                    self.err_arity("incrby", out);
                } else if let Some(delta) = parse_i64(args[2]) {
                    match self.engine.incr_by(args[1], delta) {
                        Ok(v) => {
                            mutated = true;
                            encode_integer(v, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"DECRBY" => {
                if args.len() != 3 {
                    self.err_arity("decrby", out);
                } else if let Some(delta) = parse_i64(args[2]) {
                    match delta.checked_neg() {
                        Some(neg) => match self.engine.incr_by(args[1], neg) {
                            Ok(v) => {
                                mutated = true;
                                encode_integer(v, out);
                            }
                            Err(e) => self.err_engine(e, out),
                        },
                        None => self.err_engine(EngineError::Overflow, out),
                    }
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"DEL" | b"UNLINK" => {
                if args.len() < 2 {
                    self.err_arity("del", out);
                } else {
                    let removed = self.engine.del(&args[1..]);
                    if removed > 0 {
                        mutated = true;
                    }
                    encode_integer(removed as i64, out);
                }
            }
            b"EXISTS" => {
                if args.len() < 2 {
                    self.err_arity("exists", out);
                } else {
                    let mut count = 0i64;
                    for &k in &args[1..] {
                        if self.engine.exists(k) {
                            count += 1;
                        }
                    }
                    encode_integer(count, out);
                }
            }
            b"TYPE" => {
                if args.len() != 2 {
                    self.err_arity("type", out);
                } else {
                    let name: &[u8] = match self.engine.key_type(args[1]) {
                        None => b"none",
                        Some(KeyType::String) => b"string",
                        Some(KeyType::Hash) => b"hash",
                        Some(KeyType::ZSet) => b"zset",
                        Some(KeyType::Bitmap) => b"string",
                    };
                    encode_simple_string(name, out);
                }
            }
            b"EXPIRE" => {
                if args.len() != 3 {
                    self.err_arity("expire", out);
                } else if let Some(secs) = parse_i64(args[2]) {
                    let target = if secs <= 0 {
                        0
                    } else {
                        self.engine
                            .now_ms()
                            .saturating_add((secs as u64).saturating_mul(1000))
                    };
                    let ok = self.engine.pexpire_at(args[1], target);
                    if ok {
                        mutated = true;
                    }
                    encode_integer(i64::from(ok), out);
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"PEXPIRE" => {
                if args.len() != 3 {
                    self.err_arity("pexpire", out);
                } else if let Some(ms) = parse_i64(args[2]) {
                    let target = if ms <= 0 {
                        0
                    } else {
                        self.engine.now_ms().saturating_add(ms as u64)
                    };
                    let ok = self.engine.pexpire_at(args[1], target);
                    if ok {
                        mutated = true;
                    }
                    encode_integer(i64::from(ok), out);
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"EXPIREAT" => {
                if args.len() != 3 {
                    self.err_arity("expireat", out);
                } else if let Some(ts) = parse_i64(args[2]) {
                    let target = if ts <= 0 {
                        0
                    } else {
                        (ts as u64).saturating_mul(1000)
                    };
                    let ok = self.engine.pexpire_at(args[1], target);
                    if ok {
                        mutated = true;
                    }
                    encode_integer(i64::from(ok), out);
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"PEXPIREAT" => {
                if args.len() != 3 {
                    self.err_arity("pexpireat", out);
                } else if let Some(ts) = parse_i64(args[2]) {
                    let target = if ts <= 0 { 0 } else { ts as u64 };
                    let ok = self.engine.pexpire_at(args[1], target);
                    if ok {
                        mutated = true;
                    }
                    encode_integer(i64::from(ok), out);
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"TTL" => {
                if args.len() != 2 {
                    self.err_arity("ttl", out);
                } else {
                    let pttl = self.engine.pttl(args[1]);
                    let ttl = if pttl < 0 { pttl } else { (pttl + 500) / 1000 };
                    encode_integer(ttl, out);
                }
            }
            b"PTTL" => {
                if args.len() != 2 {
                    self.err_arity("pttl", out);
                } else {
                    encode_integer(self.engine.pttl(args[1]), out);
                }
            }
            b"PERSIST" => {
                if args.len() != 2 {
                    self.err_arity("persist", out);
                } else {
                    let ok = self.engine.persist(args[1]);
                    if ok {
                        mutated = true;
                    }
                    encode_integer(i64::from(ok), out);
                }
            }

            // --- Scans ---
            b"SCAN" => {
                self.handle_scan(args, out);
            }
            b"KEYS" => {
                if args.len() != 2 {
                    self.err_arity("keys", out);
                } else {
                    let prefix = extract_glob_prefix(args[1]);
                    let mut all = Vec::new();
                    let mut cursor: Option<Vec<u8>> = None;
                    loop {
                        let page = self.engine.scan(cursor.as_deref(), prefix, 1024);
                        for k in page.items {
                            if glob_match(args[1], &k) {
                                all.push(k);
                            }
                        }
                        if page.next_cursor.is_none() {
                            break;
                        }
                        cursor = page.next_cursor;
                    }
                    encode_array_header(all.len(), out);
                    for k in &all {
                        encode_bulk_string(k, out);
                    }
                }
            }

            // --- Hashes ---
            b"HSET" => {
                if args.len() < 4 || ((args.len() - 2) & 1) != 0 {
                    self.err_arity("hset", out);
                } else {
                    let mut pairs = Vec::with_capacity((args.len() - 2) / 2);
                    let mut i = 2;
                    while i + 1 < args.len() {
                        pairs.push((args[i], args[i + 1]));
                        i += 2;
                    }
                    match self.engine.hset(args[1], &pairs) {
                        Ok(added) => {
                            mutated = true;
                            encode_integer(added as i64, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"HGET" => {
                if args.len() != 3 {
                    self.err_arity("hget", out);
                } else {
                    match self.engine.hget(args[1], args[2]) {
                        Ok(Some(v)) => encode_bulk_string(&v, out),
                        Ok(None) => encode_nil(conn.resp3, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"HMGET" => {
                if args.len() < 3 {
                    self.err_arity("hmget", out);
                } else {
                    let mut vals = Vec::with_capacity(args.len() - 2);
                    for &field in &args[2..] {
                        match self.engine.hget(args[1], field) {
                            Ok(v) => vals.push(v),
                            Err(e) => {
                                self.err_engine(e, out);
                                return;
                            }
                        }
                    }
                    encode_array_header(vals.len(), out);
                    for v in vals {
                        match v {
                            Some(bytes) => encode_bulk_string(&bytes, out),
                            None => encode_nil(conn.resp3, out),
                        }
                    }
                }
            }
            b"HDEL" => {
                if args.len() < 3 {
                    self.err_arity("hdel", out);
                } else {
                    match self.engine.hdel(args[1], &args[2..]) {
                        Ok(removed) => {
                            if removed > 0 {
                                mutated = true;
                            }
                            encode_integer(removed as i64, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"HEXISTS" => {
                if args.len() != 3 {
                    self.err_arity("hexists", out);
                } else {
                    match self.engine.hget(args[1], args[2]) {
                        Ok(Some(_)) => encode_integer(1, out),
                        Ok(None) => encode_integer(0, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"HLEN" => {
                if args.len() != 2 {
                    self.err_arity("hlen", out);
                } else {
                    match self.engine.hlen(args[1]) {
                        Ok(n) => encode_integer(n as i64, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"HGETALL" => {
                if args.len() != 2 {
                    self.err_arity("hgetall", out);
                } else {
                    let mut all = Vec::new();
                    let mut cursor: Option<Vec<u8>> = None;
                    loop {
                        match self.engine.hscan(args[1], cursor.as_deref(), 1024) {
                            Ok(page) => {
                                all.extend(page.items);
                                if page.next_cursor.is_none() {
                                    break;
                                }
                                cursor = page.next_cursor;
                            }
                            Err(e) => {
                                self.err_engine(e, out);
                                return;
                            }
                        }
                    }
                    if conn.resp3 {
                        encode_map_header(all.len(), out);
                    } else {
                        encode_array_header(all.len() * 2, out);
                    }
                    for (f, v) in &all {
                        encode_bulk_string(f, out);
                        encode_bulk_string(v, out);
                    }
                }
            }
            b"HSCAN" => {
                self.handle_hscan(args, out);
            }

            // --- Sorted Sets ---
            b"ZADD" => {
                if args.len() < 4 || ((args.len() - 2) & 1) != 0 {
                    self.err_arity("zadd", out);
                } else {
                    let mut pairs = Vec::with_capacity((args.len() - 2) / 2);
                    let mut i = 2;
                    while i + 1 < args.len() {
                        match parse_f64(args[i]) {
                            Some(score) => pairs.push((score, args[i + 1])),
                            None => {
                                self.err_engine(EngineError::InvalidScore, out);
                                return;
                            }
                        }
                        i += 2;
                    }
                    match self.engine.zadd(args[1], &pairs) {
                        Ok(added) => {
                            mutated = true;
                            encode_integer(added as i64, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"ZREM" => {
                if args.len() < 3 {
                    self.err_arity("zrem", out);
                } else {
                    match self.engine.zrem(args[1], &args[2..]) {
                        Ok(removed) => {
                            if removed > 0 {
                                mutated = true;
                            }
                            encode_integer(removed as i64, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"ZSCORE" => {
                if args.len() != 3 {
                    self.err_arity("zscore", out);
                } else {
                    match self.engine.zscore(args[1], args[2]) {
                        Ok(Some(s)) => {
                            if conn.resp3 {
                                encode_double(s, out);
                            } else {
                                let formatted = format_score(s);
                                encode_bulk_string(formatted.as_bytes(), out);
                            }
                        }
                        Ok(None) => encode_nil(conn.resp3, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"ZCARD" => {
                if args.len() != 2 {
                    self.err_arity("zcard", out);
                } else {
                    match self.engine.zcard(args[1]) {
                        Ok(n) => encode_integer(n as i64, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"ZRANGE" => {
                self.handle_zrange(args, conn.resp3, false, out);
            }
            b"ZREVRANGE" => {
                self.handle_zrange(args, conn.resp3, true, out);
            }
            b"ZRANGEBYSCORE" => {
                self.handle_zrangebyscore(args, conn.resp3, out);
            }
            b"ZREMRANGEBYSCORE" => {
                if args.len() != 4 {
                    self.err_arity("zremrangebyscore", out);
                } else {
                    let Some(min) = parse_score_bound(args[2]) else {
                        self.err_engine(EngineError::InvalidScore, out);
                        return;
                    };
                    let Some(max) = parse_score_bound(args[3]) else {
                        self.err_engine(EngineError::InvalidScore, out);
                        return;
                    };
                    match self.engine.zremrangebyscore(args[1], &min, &max) {
                        Ok(removed) => {
                            if removed > 0 {
                                mutated = true;
                            }
                            encode_integer(removed as i64, out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }

            // --- Bitmaps ---
            b"SETBIT" => {
                if args.len() != 4 {
                    self.err_arity("setbit", out);
                } else {
                    let Some(offset) = parse_u64(args[2]) else {
                        self.err_engine(EngineError::BitOffsetOutOfRange, out);
                        return;
                    };
                    let bit = match args[3] {
                        b"0" => false,
                        b"1" => true,
                        _ => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(b"ERR bit is not an integer or out of range", out);
                            return;
                        }
                    };
                    match self.engine.setbit(args[1], offset, bit) {
                        Ok(prev) => {
                            mutated = true;
                            encode_integer(i64::from(prev), out);
                        }
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }
            b"GETBIT" => {
                if args.len() != 3 {
                    self.err_arity("getbit", out);
                } else if let Some(offset) = parse_u64(args[2]) {
                    match self.engine.getbit(args[1], offset) {
                        Ok(bit) => encode_integer(i64::from(bit), out),
                        Err(e) => self.err_engine(e, out),
                    }
                } else {
                    self.err_engine(EngineError::BitOffsetOutOfRange, out);
                }
            }
            b"BITCOUNT" => {
                if args.len() != 2 {
                    self.err_arity("bitcount", out);
                } else {
                    match self.engine.bitcount(args[1]) {
                        Ok(count) => encode_integer(count as i64, out),
                        Err(e) => self.err_engine(e, out),
                    }
                }
            }

            _ => {
                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                let safe_cmd: String = args[0]
                    .iter()
                    .take(64)
                    .map(|&b| {
                        if b.is_ascii_graphic() && b != b'\'' {
                            char::from(b)
                        } else {
                            '?'
                        }
                    })
                    .collect();
                let msg = format!("ERR unknown command '{safe_cmd}'");
                encode_simple_error(msg.as_bytes(), out);
            }
        }

        if log_aof && mutated {
            debug_assert!(
                is_mutating_command(cmd),
                "mutating command {:?} must be listed in is_mutating_command",
                String::from_utf8_lossy(cmd)
            );
            if let AofLogMode::InTx(sink) = mode {
                if self.aof.is_some() {
                    let rewritten = rewrite_relative_ttl_for_aof(args, self.engine.now_ms());
                    if let Some(ref owned) = rewritten {
                        let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
                        encode_aof_command(&refs, &mut sink.0);
                    } else {
                        encode_aof_command(args, &mut sink.0);
                    }
                    sink.1 += 1;
                }
            } else {
                #[cfg(test)]
                if let Some(ref hook) = self.aof_pre_append_hook {
                    hook(args);
                }
                match seq_ticket.commit(args, &mut conn.aof_encode_buf) {
                    Ok(Some(seq_token)) => {
                        conn.record_pending_aof(reply_start, out.len(), seq_token);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        out.truncate(reply_start);
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(e.as_bytes(), out);
                    }
                }
            }
        }
    }

    fn handle_hello(&self, args: &[&[u8]], conn: &mut ConnState, out: &mut Vec<u8>) {
        let mut proto = if conn.resp3 { 3u8 } else { 2u8 };
        let mut i = 1usize;
        if i < args.len() {
            match args[i] {
                b"2" => {
                    proto = 2;
                    i += 1;
                }
                b"3" => {
                    proto = 3;
                    i += 1;
                }
                _ => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(b"NOPROTO unsupported protocol version", out);
                    return;
                }
            }
        }
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"AUTH" if i + 2 < args.len() => {
                    let supplied = args[i + 2];
                    if let Some(expected) = &self.requirepass
                        && !constant_time_eq(supplied, expected.as_slice())
                    {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"WRONGPASS invalid password", out);
                        return;
                    }
                    conn.authenticated = true;
                    i += 3;
                }
                b"SETNAME" if i + 1 < args.len() => {
                    conn.client_name = Some(args[i + 1].to_vec());
                    i += 2;
                }
                _ => {
                    self.err_syntax(out);
                    return;
                }
            }
        }
        if !conn.authenticated && self.requirepass.is_some() {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(b"NOAUTH Authentication required.", out);
            return;
        }
        conn.resp3 = proto == 3;
        if conn.resp3 {
            encode_map_header(4, out);
        } else {
            encode_array_header(8, out);
        }
        encode_bulk_string(b"server", out);
        encode_bulk_string(b"expanse-kv", out);
        encode_bulk_string(b"version", out);
        encode_bulk_string(env!("CARGO_PKG_VERSION").as_bytes(), out);
        encode_bulk_string(b"proto", out);
        encode_integer(i64::from(proto), out);
        encode_bulk_string(b"id", out);
        encode_integer(conn.id as i64, out);
    }

    fn handle_set(
        &self,
        args: &[&[u8]],
        resp3: bool,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        strict_validation: bool,
    ) -> bool {
        if args.len() < 3 {
            self.err_arity("set", out);
            return false;
        }
        let mut opts = SetOptions::default();
        let mut ttl_specified = false;
        let mut i = 3usize;
        while i < args.len() {
            let flag = ascii_upper(args[i]);
            match flag.as_slice() {
                b"NX" => opts.nx = true,
                b"XX" => opts.xx = true,
                b"KEEPTTL" => {
                    if strict_validation && ttl_specified {
                        self.err_syntax(out);
                        return false;
                    }
                    ttl_specified = true;
                    opts.keep_ttl = true;
                }
                b"GET" => opts.get_prev = true,
                b"EX" => {
                    if strict_validation && ttl_specified {
                        self.err_syntax(out);
                        return false;
                    }
                    ttl_specified = true;
                    i += 1;
                    let Some(secs) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    if secs <= 0 {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid expire time in 'set' command", out);
                        return false;
                    }
                    opts.expiry_ms = Some(
                        self.engine
                            .now_ms()
                            .saturating_add((secs as u64).saturating_mul(1000)),
                    );
                }
                b"PX" => {
                    if strict_validation && ttl_specified {
                        self.err_syntax(out);
                        return false;
                    }
                    ttl_specified = true;
                    i += 1;
                    let Some(ms) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    if ms <= 0 {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid expire time in 'set' command", out);
                        return false;
                    }
                    opts.expiry_ms = Some(self.engine.now_ms().saturating_add(ms as u64));
                }
                b"EXAT" => {
                    if strict_validation && ttl_specified {
                        self.err_syntax(out);
                        return false;
                    }
                    ttl_specified = true;
                    i += 1;
                    let Some(ts) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    if strict_validation && ts <= 0 {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid expire time in 'set' command", out);
                        return false;
                    }
                    opts.expiry_ms = Some(if ts <= 0 {
                        0
                    } else {
                        (ts as u64).saturating_mul(1000)
                    });
                }
                b"PXAT" => {
                    if strict_validation && ttl_specified {
                        self.err_syntax(out);
                        return false;
                    }
                    ttl_specified = true;
                    i += 1;
                    let Some(ts) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    if strict_validation && ts <= 0 {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid expire time in 'set' command", out);
                        return false;
                    }
                    opts.expiry_ms = Some(if ts <= 0 { 0 } else { ts as u64 });
                }
                _ => {
                    self.err_syntax(out);
                    return false;
                }
            }
            i += 1;
        }
        if strict_validation && opts.nx && opts.xx {
            self.err_syntax(out);
            return false;
        }

        match self.engine.set_with_reader(reader, args[1], args[2], opts) {
            Ok((written, prev)) => {
                if opts.get_prev {
                    match prev {
                        Some(p) => encode_bulk_string(&p, out),
                        None => encode_nil(resp3, out),
                    }
                } else if written {
                    encode_simple_string(b"OK", out);
                } else {
                    encode_nil(resp3, out);
                }
                written
            }
            Err(e) => {
                self.err_engine(e, out);
                false
            }
        }
    }

    fn handle_scan(&self, args: &[&[u8]], out: &mut Vec<u8>) {
        if args.len() < 2 {
            self.err_arity("scan", out);
            return;
        }
        let cursor = match decode_cursor(args[1]) {
            Ok(c) => c,
            Err(()) => {
                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                encode_simple_error(b"ERR invalid cursor", out);
                return;
            }
        };
        let mut pattern: Option<&[u8]> = None;
        let mut count: usize = 10;
        let mut i = 2usize;
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"MATCH" if i + 1 < args.len() => {
                    pattern = Some(args[i + 1]);
                    i += 2;
                }
                b"COUNT" if i + 1 < args.len() => {
                    match parse_u64(args[i + 1]) {
                        Some(n) if n > 0 => count = n.min(10_000) as usize,
                        _ => {
                            self.err_syntax(out);
                            return;
                        }
                    }
                    i += 2;
                }
                _ => {
                    self.err_syntax(out);
                    return;
                }
            }
        }

        let prefix = pattern.map_or(b"".as_slice(), extract_glob_prefix);
        let page = self.engine.scan(cursor.as_deref(), prefix, count);
        let next_cur = encode_cursor(page.next_cursor.as_deref());
        let matched: Vec<Vec<u8>> = match pattern {
            Some(pat) => page
                .items
                .into_iter()
                .filter(|k| glob_match(pat, k))
                .collect(),
            None => page.items,
        };

        encode_array_header(2, out);
        encode_bulk_string(next_cur.as_bytes(), out);
        encode_array_header(matched.len(), out);
        for k in &matched {
            encode_bulk_string(k, out);
        }
    }

    fn handle_hscan(&self, args: &[&[u8]], out: &mut Vec<u8>) {
        if args.len() < 3 {
            self.err_arity("hscan", out);
            return;
        }
        let cursor = match decode_cursor(args[2]) {
            Ok(c) => c,
            Err(()) => {
                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                encode_simple_error(b"ERR invalid cursor", out);
                return;
            }
        };
        let mut pattern: Option<&[u8]> = None;
        let mut count: usize = 10;
        let mut i = 3usize;
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"MATCH" if i + 1 < args.len() => {
                    pattern = Some(args[i + 1]);
                    i += 2;
                }
                b"COUNT" if i + 1 < args.len() => {
                    match parse_u64(args[i + 1]) {
                        Some(n) if n > 0 => count = n.min(10_000) as usize,
                        _ => {
                            self.err_syntax(out);
                            return;
                        }
                    }
                    i += 2;
                }
                _ => {
                    self.err_syntax(out);
                    return;
                }
            }
        }

        match self.engine.hscan(args[1], cursor.as_deref(), count) {
            Ok(page) => {
                let next_cur = encode_cursor(page.next_cursor.as_deref());
                let matched: Vec<(Vec<u8>, Vec<u8>)> = match pattern {
                    Some(pat) => page
                        .items
                        .into_iter()
                        .filter(|(f, _)| glob_match(pat, f))
                        .collect(),
                    None => page.items,
                };
                encode_array_header(2, out);
                encode_bulk_string(next_cur.as_bytes(), out);
                encode_array_header(matched.len() * 2, out);
                for (f, v) in &matched {
                    encode_bulk_string(f, out);
                    encode_bulk_string(v, out);
                }
            }
            Err(e) => self.err_engine(e, out),
        }
    }

    fn handle_zrange(&self, args: &[&[u8]], resp3: bool, default_rev: bool, out: &mut Vec<u8>) {
        if args.len() < 4 {
            self.err_arity("zrange", out);
            return;
        }
        let mut by_score = false;
        let mut by_lex = false;
        let mut rev = default_rev;
        let mut with_scores = false;
        let mut offset = 0usize;
        let mut limit: Option<usize> = None;

        let mut i = 4usize;
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"BYSCORE" => {
                    by_score = true;
                    i += 1;
                }
                b"BYLEX" => {
                    by_lex = true;
                    i += 1;
                }
                b"REV" => {
                    rev = true;
                    i += 1;
                }
                b"WITHSCORES" => {
                    with_scores = true;
                    i += 1;
                }
                b"LIMIT" if i + 2 < args.len() => {
                    let Some(off) = parse_u64(args[i + 1]) else {
                        self.err_syntax(out);
                        return;
                    };
                    let Some(cnt) = parse_i64(args[i + 2]) else {
                        self.err_syntax(out);
                        return;
                    };
                    offset = off as usize;
                    limit = if cnt < 0 { None } else { Some(cnt as usize) };
                    i += 3;
                }
                _ => {
                    self.err_syntax(out);
                    return;
                }
            }
        }

        if by_score && by_lex {
            self.err_syntax(out);
            return;
        }

        if by_lex {
            if with_scores {
                self.err_syntax(out);
                return;
            }
            let (min_raw, max_raw) = if rev {
                (args[3], args[2])
            } else {
                (args[2], args[3])
            };
            let Some(min) = parse_lex_bound(min_raw) else {
                self.err_syntax(out);
                return;
            };
            let Some(max) = parse_lex_bound(max_raw) else {
                self.err_syntax(out);
                return;
            };
            match self
                .engine
                .zrange_by_lex(args[1], &min, &max, rev, offset, limit)
            {
                Ok(members) => {
                    encode_array_header(members.len(), out);
                    for m in &members {
                        encode_bulk_string(m, out);
                    }
                }
                Err(e) => self.err_engine(e, out),
            }
            return;
        }

        let res = if by_score {
            let (min_raw, max_raw) = if rev {
                (args[3], args[2])
            } else {
                (args[2], args[3])
            };
            let Some(min) = parse_score_bound(min_raw) else {
                self.err_engine(EngineError::InvalidScore, out);
                return;
            };
            let Some(max) = parse_score_bound(max_raw) else {
                self.err_engine(EngineError::InvalidScore, out);
                return;
            };
            self.engine
                .zrange_by_score(args[1], &min, &max, rev, offset, limit)
        } else {
            let Some(start) = parse_i64(args[2]) else {
                self.err_engine(EngineError::NotAnInteger, out);
                return;
            };
            let Some(stop) = parse_i64(args[3]) else {
                self.err_engine(EngineError::NotAnInteger, out);
                return;
            };
            self.engine.zrange_by_rank(args[1], start, stop, rev)
        };

        match res {
            Ok(items) => encode_zrange_items(&items, with_scores, resp3, out),
            Err(e) => self.err_engine(e, out),
        }
    }

    fn handle_zrangebyscore(&self, args: &[&[u8]], resp3: bool, out: &mut Vec<u8>) {
        if args.len() < 4 {
            self.err_arity("zrangebyscore", out);
            return;
        }
        let Some(min) = parse_score_bound(args[2]) else {
            self.err_engine(EngineError::InvalidScore, out);
            return;
        };
        let Some(max) = parse_score_bound(args[3]) else {
            self.err_engine(EngineError::InvalidScore, out);
            return;
        };
        let mut with_scores = false;
        let mut offset = 0usize;
        let mut limit: Option<usize> = None;
        let mut i = 4usize;
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"WITHSCORES" => {
                    with_scores = true;
                    i += 1;
                }
                b"LIMIT" if i + 2 < args.len() => {
                    let Some(off) = parse_u64(args[i + 1]) else {
                        self.err_syntax(out);
                        return;
                    };
                    let Some(cnt) = parse_i64(args[i + 2]) else {
                        self.err_syntax(out);
                        return;
                    };
                    offset = off as usize;
                    limit = if cnt < 0 { None } else { Some(cnt as usize) };
                    i += 3;
                }
                _ => {
                    self.err_syntax(out);
                    return;
                }
            }
        }
        match self
            .engine
            .zrange_by_score(args[1], &min, &max, false, offset, limit)
        {
            Ok(items) => encode_zrange_items(&items, with_scores, resp3, out),
            Err(e) => self.err_engine(e, out),
        }
    }

    fn err_arity(&self, cmd: &str, out: &mut Vec<u8>) {
        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        let msg = format!("ERR wrong number of arguments for '{cmd}' command");
        encode_simple_error(msg.as_bytes(), out);
    }

    fn err_syntax(&self, out: &mut Vec<u8>) {
        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        encode_simple_error(b"ERR syntax error", out);
    }

    fn err_engine(&self, err: EngineError, out: &mut Vec<u8>) {
        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        let msg = err.to_string();
        encode_simple_error(msg.as_bytes(), out);
    }

    fn err_unknown_command(&self, raw_cmd: &[u8], out: &mut Vec<u8>) {
        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        let safe_cmd: String = raw_cmd
            .iter()
            .take(64)
            .map(|&b| {
                if b.is_ascii_graphic() && b != b'\'' {
                    char::from(b)
                } else {
                    '?'
                }
            })
            .collect();
        let msg = format!("ERR unknown command '{safe_cmd}'");
        encode_simple_error(msg.as_bytes(), out);
    }
}

/// Per-connection protocol and transaction state.
#[derive(Debug)]
pub struct ConnState {
    /// Connection identifier.
    pub id: u64,
    /// `true` when negotiated to RESP3 via `HELLO 3`.
    pub resp3: bool,
    /// `true` once authenticated (or when no `requirepass` is configured).
    pub authenticated: bool,
    /// `true` between `MULTI` and `EXEC`/`DISCARD`.
    pub in_multi: bool,
    /// `true` if a queue-time error (unknown command or wrong arity) occurred
    /// inside `MULTI`, causing `EXEC` to return `EXECABORT`.
    pub multi_dirty: bool,
    /// Queued commands inside `MULTI`.
    pub queued: Vec<Vec<Vec<u8>>>,
    /// Optional client name set via `CLIENT SETNAME`.
    pub client_name: Option<Vec<u8>>,
    /// Set to `true` after `QUIT` to close the socket cleanly.
    pub should_close: bool,
    /// Worker stripe index used for [`StripedTxGate`] read locks.
    pub worker_stripe: usize,
    /// Reusable buffer for pre-encoding AOF RESP frames outside `aof_mutex`.
    pub aof_encode_buf: Vec<u8>,
    /// Reply byte ranges of buffered AOF writes in the current pipeline batch
    /// awaiting a single page-cache flush before the socket write.
    pub pending_aof_replies: Vec<PendingAofReply>,
}

impl ConnState {
    /// Creates a new connection state.
    #[must_use]
    pub const fn new(authenticated: bool) -> Self {
        Self {
            id: 0,
            resp3: false,
            authenticated,
            in_multi: false,
            multi_dirty: false,
            queued: Vec::new(),
            client_name: None,
            should_close: false,
            worker_stripe: 0,
            aof_encode_buf: Vec::new(),
            pending_aof_replies: Vec::new(),
        }
    }

    #[inline]
    fn record_pending_aof(&mut self, reply_start: usize, reply_end: usize, seq_token: u64) {
        self.pending_aof_replies.push(PendingAofReply {
            reply_start,
            reply_end,
            seq_token,
        });
    }
}

fn encode_nil(resp3: bool, out: &mut Vec<u8>) {
    if resp3 {
        encode_null(out);
    } else {
        encode_null_bulk(out);
    }
}

fn encode_zrange_items(
    items: &[(Vec<u8>, f64)],
    with_scores: bool,
    resp3: bool,
    out: &mut Vec<u8>,
) {
    if with_scores {
        if resp3 {
            encode_array_header(items.len(), out);
            for (member, score) in items {
                encode_array_header(2, out);
                encode_bulk_string(member, out);
                encode_double(*score, out);
            }
        } else {
            encode_array_header(items.len() * 2, out);
            for (member, score) in items {
                encode_bulk_string(member, out);
                let s = format_score(*score);
                encode_bulk_string(s.as_bytes(), out);
            }
        }
    } else {
        encode_array_header(items.len(), out);
        for (member, _) in items {
            encode_bulk_string(member, out);
        }
    }
}

fn format_score(score: f64) -> String {
    if score == f64::INFINITY {
        "inf".to_string()
    } else if score == f64::NEG_INFINITY {
        "-inf".to_string()
    } else {
        format!("{score}")
    }
}

/// Returns `true` for every RESP command that may mutate engine state and
/// therefore requires holding `aof_mutex` across both apply and append when
/// AOF logging is enabled.
#[inline]
fn is_mutating_command(cmd: &[u8]) -> bool {
    is_aof_mutating_command(cmd)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayErrorKind {
    Oom,
    StateDependent,
    Fatal,
}

/// Classifies a RESP error reply produced during AOF replay by matching
/// exhaustively against [`EngineError::ALL`] rather than hardcoded string
/// prefixes.
fn classify_replay_error(err_line: &[u8]) -> ReplayErrorKind {
    let msg = err_line.strip_prefix(b"-").unwrap_or(err_line);
    for err in EngineError::ALL {
        if msg == err.to_string().as_bytes() {
            return match err {
                EngineError::Oom => ReplayErrorKind::Oom,
                other if other.is_state_dependent_replay_error() => ReplayErrorKind::StateDependent,
                _ => ReplayErrorKind::Fatal,
            };
        }
    }
    ReplayErrorKind::Fatal
}

#[inline]
fn uppercase_stack<'a>(bytes: &[u8], buf: &'a mut [u8; 24]) -> &'a [u8] {
    if bytes.len() > buf.len() {
        return b"";
    }
    for (dst, &src) in buf.iter_mut().zip(bytes.iter()) {
        *dst = src.to_ascii_uppercase();
    }
    &buf[..bytes.len()]
}

fn ascii_upper(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().map(u8::to_ascii_uppercase).collect()
}

fn parse_i64(bytes: &[u8]) -> Option<i64> {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.parse::<i64>().ok(),
        Err(_) => None,
    }
}

fn parse_u64(bytes: &[u8]) -> Option<u64> {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.parse::<u64>().ok(),
        Err(_) => None,
    }
}

fn parse_f64(bytes: &[u8]) -> Option<f64> {
    let s = match std::str::from_utf8(bytes) {
        Ok(s) => s,
        Err(_) => return None,
    };
    let lower = s.to_ascii_lowercase();
    let v = match lower.as_str() {
        "inf" | "+inf" => f64::INFINITY,
        "-inf" => f64::NEG_INFINITY,
        _ => match lower.parse::<f64>() {
            Ok(x) => x,
            Err(_) => return None,
        },
    };
    if v.is_nan() { None } else { Some(v) }
}

fn parse_score_bound(bytes: &[u8]) -> Option<ScoreBound> {
    if bytes == b"-inf" || bytes == b"+inf" || bytes == b"inf" {
        return Some(ScoreBound::Unbounded);
    }
    if let Some(rest) = bytes.strip_prefix(b"(") {
        parse_f64(rest).map(ScoreBound::Exclusive)
    } else {
        parse_f64(bytes).map(ScoreBound::Inclusive)
    }
}

/// Encodes a stateless bookmark cursor as hex (`"0"` when scan is complete).
fn encode_cursor(cursor: Option<&[u8]>) -> String {
    match cursor {
        None => "0".to_string(),
        Some(bytes) => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("1:");
            for &b in bytes {
                s.push_str(&format!("{b:02x}"));
            }
            s
        }
    }
}

/// Decodes a `SCAN`/`HSCAN` cursor (`"0"` -> start, `"1:<hex>"` -> bookmark).
fn decode_cursor(raw: &[u8]) -> Result<Option<Vec<u8>>, ()> {
    if raw == b"0" {
        return Ok(None);
    }
    let Some(hex) = raw.strip_prefix(b"1:") else {
        return Err(());
    };
    if (hex.len() & 1) != 0 {
        return Err(());
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let mut i = 0;
    while i < hex.len() {
        let hi = hex_nibble(hex[i])?;
        let lo = hex_nibble(hex[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(Some(out))
}

fn hex_nibble(b: u8) -> Result<u8, ()> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(()),
    }
}

/// Extracts the literal byte prefix before the first glob metacharacter
/// (`*`, `?`, `[`, `\`) so `SCAN MATCH prefix*` uses trie prefix acceleration.
fn extract_glob_prefix(pattern: &[u8]) -> &[u8] {
    for (idx, &b) in pattern.iter().enumerate() {
        if matches!(b, b'*' | b'?' | b'[' | b'\\') {
            return &pattern[..idx];
        }
    }
    pattern
}

/// Constant-time byte-slice equality (does not short-circuit on the first
/// differing byte; compares length and every position).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let ba = if i < a.len() { a[i] } else { 0 };
        let bb = if i < b.len() { b[i] } else { 0 };
        diff |= usize::from(ba ^ bb);
    }
    std::hint::black_box(diff) == 0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandArityCheck {
    Ok,
    WrongArity,
    Unknown,
}

/// Single source of truth for command recognition and argument-count arity,
/// shared by both `MULTI` queue-time validation and `dispatch_direct_inner`.
fn check_command_arity(cmd: &[u8], n: usize) -> CommandArityCheck {
    let arity_ok = match cmd {
        b"PING" => n == 1 || n == 2,
        b"ECHO" | b"GET" | b"INCR" | b"DECR" | b"TYPE" | b"TTL" | b"PTTL" | b"PERSIST"
        | b"KEYS" | b"HLEN" | b"HGETALL" | b"ZCARD" | b"BITCOUNT" => n == 2,
        b"QUIT" | b"HELLO" | b"DBSIZE" | b"FLUSHDB" | b"FLUSHALL" | b"INFO" | b"SAVE"
        | b"BGSAVE" | b"BGREWRITEAOF" | b"MEMORY" | b"COMMAND" => n >= 1,
        b"AUTH" => n == 2 || n == 3,
        b"CLIENT" | b"MGET" | b"DEL" | b"UNLINK" | b"EXISTS" | b"SCAN" => n >= 2,
        b"SET" => n >= 3,
        b"MSET" => n >= 3 && ((n - 1) & 1) == 0,
        b"INCRBY" | b"DECRBY" | b"EXPIRE" | b"PEXPIRE" | b"EXPIREAT" | b"PEXPIREAT" | b"HGET"
        | b"HEXISTS" | b"ZSCORE" | b"GETBIT" => n == 3,
        b"HSET" | b"ZADD" => n >= 4 && ((n - 2) & 1) == 0,
        b"HMGET" | b"HDEL" | b"HSCAN" | b"ZREM" => n >= 3,
        b"ZRANGE" | b"ZREVRANGE" | b"ZRANGEBYSCORE" => n >= 4,
        b"ZREMRANGEBYSCORE" | b"SETBIT" => n == 4,
        _ => return CommandArityCheck::Unknown,
    };
    if arity_ok {
        CommandArityCheck::Ok
    } else {
        CommandArityCheck::WrongArity
    }
}

/// Matches a Redis-style `[...]` character class starting at `pattern[start]`
/// (where `pattern[start] == b'['`) against `byte`, returning
/// `Some((matched, next_pattern_idx))` if a closing `]` exists, or `None` if
/// the class is unclosed.
///
/// Edge cases (see `docs/PRD.md` §4.2 — not yet verified against Valkey):
/// - An immediate `]` after `[` or `[^` is treated as a literal `]` member.
/// - Reversed ranges such as `[z-a]` swap endpoints (`lo.min(hi)..=lo.max(hi)`).
/// - An unclosed `[` returns `None` and does not match.
fn match_char_class(pattern: &[u8], start: usize, byte: u8) -> Option<(bool, usize)> {
    let mut i = start + 1;
    let mut negated = false;
    if i < pattern.len() && pattern[i] == b'^' {
        negated = true;
        i += 1;
    }
    let mut matched = false;
    let mut first = true;
    while i < pattern.len() {
        if pattern[i] == b']' && !first {
            return Some((if negated { !matched } else { matched }, i + 1));
        }
        first = false;
        let lo = if pattern[i] == b'\\' && i + 1 < pattern.len() {
            i += 1;
            let b = pattern[i];
            i += 1;
            b
        } else {
            let b = pattern[i];
            i += 1;
            b
        };
        if i + 1 < pattern.len() && pattern[i] == b'-' && pattern[i + 1] != b']' {
            i += 1; // skip '-'
            let hi = if pattern[i] == b'\\' && i + 1 < pattern.len() {
                i += 1;
                let b = pattern[i];
                i += 1;
                b
            } else {
                let b = pattern[i];
                i += 1;
                b
            };
            let (min_b, max_b) = if lo <= hi { (lo, hi) } else { (hi, lo) };
            if min_b <= byte && byte <= max_b {
                matched = true;
            }
        } else if lo == byte {
            matched = true;
        }
    }
    None
}

/// Redis-compatible glob matcher supporting `*`, `?`, `[...]` character
/// classes (with `^` negation and `a-z` ranges), and `\` backslash escapes.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while t < text.len() {
        if p < pattern.len() && pattern[p] == b'*' {
            star_p = Some(p);
            star_t = t;
            p += 1;
        } else if p < pattern.len() && pattern[p] == b'?' {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == b'\\' {
            if p + 1 < pattern.len() && pattern[p + 1] == text[t] {
                p += 2;
                t += 1;
            } else if let Some(sp) = star_p {
                p = sp + 1;
                star_t += 1;
                t = star_t;
            } else {
                return false;
            }
        } else if p < pattern.len() && pattern[p] == b'[' {
            if let Some((true, next_p)) = match_char_class(pattern, p, text[t]) {
                p = next_p;
                t += 1;
            } else if let Some(sp) = star_p {
                p = sp + 1;
                star_t += 1;
                t = star_t;
            } else {
                return false;
            }
        } else if p < pattern.len() && pattern[p] == text[t] {
            p += 1;
            t += 1;
        } else if let Some(sp) = star_p {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

fn parse_lex_bound(raw: &[u8]) -> Option<LexBound<'_>> {
    match raw {
        b"-" | b"+" => Some(LexBound::Unbounded),
        [b'[', rest @ ..] => Some(LexBound::Inclusive(rest)),
        [b'(', rest @ ..] => Some(LexBound::Exclusive(rest)),
        _ => None,
    }
}

/// Rewrites relative TTL commands (`EXPIRE`, `PEXPIRE`, `SET ... EX/PX`) into
/// absolute millisecond deadlines (`PEXPIREAT`, `SET ... PXAT`) before logging
/// to the AOF so expired keys never resurrect after a server restart.
fn rewrite_relative_ttl_for_aof(args: &[&[u8]], now_ms: u64) -> Option<Vec<Vec<u8>>> {
    if args.len() < 3 {
        return None;
    }
    let mut cmd_buf = [0u8; 24];
    let cmd = uppercase_stack(args[0], &mut cmd_buf);
    match cmd {
        b"EXPIRE" if args.len() == 3 => {
            let secs = parse_i64(args[2])?;
            let abs_ms = if secs <= 0 {
                0
            } else {
                now_ms.saturating_add((secs as u64).saturating_mul(1000))
            };
            Some(vec![
                b"PEXPIREAT".to_vec(),
                args[1].to_vec(),
                abs_ms.to_string().into_bytes(),
            ])
        }
        b"PEXPIRE" if args.len() == 3 => {
            let ms = parse_i64(args[2])?;
            let abs_ms = if ms <= 0 {
                0
            } else {
                now_ms.saturating_add(ms as u64)
            };
            Some(vec![
                b"PEXPIREAT".to_vec(),
                args[1].to_vec(),
                abs_ms.to_string().into_bytes(),
            ])
        }
        b"SET" if args.len() > 3 => {
            let mut changed = false;
            let mut out: Vec<Vec<u8>> = Vec::with_capacity(args.len());
            out.push(args[0].to_vec());
            out.push(args[1].to_vec());
            out.push(args[2].to_vec());
            let mut i = 3usize;
            while i < args.len() {
                let opt = ascii_upper(args[i]);
                if opt.as_slice() == b"EX" && i + 1 < args.len() {
                    if let Some(secs) = parse_i64(args[i + 1]) {
                        let abs_ms = if secs <= 0 {
                            0
                        } else {
                            now_ms.saturating_add((secs as u64).saturating_mul(1000))
                        };
                        out.push(b"PXAT".to_vec());
                        out.push(abs_ms.to_string().into_bytes());
                        changed = true;
                        i += 2;
                        continue;
                    }
                } else if opt.as_slice() == b"PX"
                    && i + 1 < args.len()
                    && let Some(ms) = parse_i64(args[i + 1])
                {
                    let abs_ms = if ms <= 0 {
                        0
                    } else {
                        now_ms.saturating_add(ms as u64)
                    };
                    out.push(b"PXAT".to_vec());
                    out.push(abs_ms.to_string().into_bytes());
                    changed = true;
                    i += 2;
                    continue;
                }
                out.push(args[i].to_vec());
                i += 1;
            }
            if changed { Some(out) } else { None }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn run_race_case(
        case_name: &str,
        seed: Option<(&[u8], &[u8])>,
        cmd_a: Vec<Vec<u8>>,
        cmd_b: Vec<Vec<u8>>,
    ) {
        let tmp_dir = std::env::temp_dir().join(format!(
            "expanse-kv-aof-order-{}-{}",
            std::process::id(),
            case_name
        ));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        if let Some((k, v)) = seed {
            let mut c = ConnState::new(true);
            let mut r = state.engine.reader();
            let mut out = Vec::new();
            state.handle_command(&[b"SET", k, v], &mut c, &mut r, &mut out);
        }

        let a_applied = Arc::new(AtomicBool::new(false));
        let b_finished = Arc::new(AtomicBool::new(false));
        let a_applied_hook = Arc::clone(&a_applied);
        let b_finished_hook = Arc::clone(&b_finished);
        let first_cmd_tag = cmd_a.clone();
        state.aof_pre_append_hook = Some(Arc::new(move |args: &[&[u8]]| {
            let matches_a = args.len() == first_cmd_tag.len()
                && args
                    .iter()
                    .zip(first_cmd_tag.iter())
                    .all(|(a, b)| *a == b.as_slice());
            if matches_a && !a_applied_hook.swap(true, Ordering::SeqCst) {
                for _ in 0..100_000 {
                    if b_finished_hook.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }));

        let state = Arc::new(state);
        let st_a = Arc::clone(&state);
        let st_b = Arc::clone(&state);
        let a_applied_b = Arc::clone(&a_applied);
        let b_finished_b = Arc::clone(&b_finished);

        let t_a = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 0;
            let mut reader = st_a.engine.reader();
            let mut out = Vec::new();
            let refs: Vec<&[u8]> = cmd_a.iter().map(Vec::as_slice).collect();
            st_a.handle_command(&refs, &mut conn, &mut reader, &mut out);
        });

        let t_b = std::thread::spawn(move || {
            while !a_applied_b.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 1;
            let mut reader = st_b.engine.reader();
            let mut out = Vec::new();
            let refs: Vec<&[u8]> = cmd_b.iter().map(Vec::as_slice).collect();
            st_b.handle_command(&refs, &mut conn, &mut reader, &mut out);
            b_finished_b.store(true, Ordering::Release);
        });

        t_a.join().unwrap();
        t_b.join().unwrap();
        state.flush_aof().unwrap();

        let live = state.engine.get(b"k").unwrap();
        drop(state);

        let replayed = ServerState::from_config(&cfg).unwrap();
        let after = replayed.engine.get(b"k").unwrap();
        std::fs::remove_dir_all(&tmp_dir).unwrap();

        assert_eq!(
            after, live,
            "case `{case_name}`: AOF replay state ({after:?}) diverged from live state ({live:?})"
        );
    }

    #[test]
    fn aof_append_order_matches_apply_order_across_concurrent_mutations() {
        // 1. Concurrent SET vs SET on same key
        run_race_case(
            "set_vs_set",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"vA".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"vB".to_vec()],
        );
        // 2. Concurrent SET vs DEL on same key
        run_race_case(
            "set_vs_del",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"alive".to_vec()],
            vec![b"DEL".to_vec(), b"k".to_vec()],
        );
        // 3. Concurrent INCR (read-modify-write) vs SET on same key
        run_race_case(
            "incr_vs_set",
            Some((b"k", b"0")),
            vec![b"INCR".to_vec(), b"k".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"100".to_vec()],
        );
        // 4. Concurrent SET vs PEXPIREAT (immediate expiry) on same key
        run_race_case(
            "set_vs_pexpireat",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"v1".to_vec()],
            vec![b"PEXPIREAT".to_vec(), b"k".to_vec(), b"1".to_vec()],
        );
    }

    #[test]
    fn aof_append_order_matches_apply_order_for_multi_key_commands() {
        // 1. Multi-key DEL (k_other, k) vs concurrent SET k
        run_race_case(
            "multi_del_vs_set",
            Some((b"k", b"init")),
            vec![b"DEL".to_vec(), b"k_other".to_vec(), b"k".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"after_del".to_vec()],
        );
        // 2. Concurrent SET k vs multi-key DEL (k_other, k)
        run_race_case(
            "set_vs_multi_del",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"before_del".to_vec()],
            vec![b"DEL".to_vec(), b"k_other".to_vec(), b"k".to_vec()],
        );
        // 3. MSET (k_other, x, k, v1) vs concurrent SET k v2
        run_race_case(
            "mset_vs_set",
            None,
            vec![
                b"MSET".to_vec(),
                b"k_other".to_vec(),
                b"x".to_vec(),
                b"k".to_vec(),
                b"v1".to_vec(),
            ],
            vec![b"SET".to_vec(), b"k".to_vec(), b"v2".to_vec()],
        );
        // 4. SET k v1 vs concurrent FLUSHDB
        run_race_case(
            "set_vs_flushdb",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"v1".to_vec()],
            vec![b"FLUSHDB".to_vec()],
        );
    }

    #[test]
    fn aof_cross_key_causal_order_preserved_under_concurrent_writes() {
        // Choose two keys guaranteed to land on distinct AOF key stripes.
        let key_a = b"causal_key_a".as_slice();
        let mut key_b_owned = b"causal_key_b_0".to_vec();
        let stripe_a = aof_key_stripe(key_a);
        for i in 0..1000u32 {
            let candidate = format!("causal_key_b_{i}").into_bytes();
            if aof_key_stripe(&candidate) != stripe_a {
                key_b_owned = candidate;
                break;
            }
        }
        assert_ne!(aof_key_stripe(key_a), aof_key_stripe(&key_b_owned));

        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-causal-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let a_applied = Arc::new(AtomicBool::new(false));
        let b_done = Arc::new(AtomicBool::new(false));
        let a_applied_hook = Arc::clone(&a_applied);
        let b_done_hook = Arc::clone(&b_done);
        state.aof_pre_append_hook = Some(Arc::new(move |args: &[&[u8]]| {
            if args.len() == 3 && args[0] == b"SET" && args[1] == key_a {
                a_applied_hook.store(true, Ordering::Release);
                for _ in 0..50_000 {
                    if b_done_hook.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }));

        let state = Arc::new(state);
        let st_a = Arc::clone(&state);
        let st_b = Arc::clone(&state);
        let a_applied_b = Arc::clone(&a_applied);
        let b_done_b = Arc::clone(&b_done);
        let key_b_thread = key_b_owned.clone();

        let t_a = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 0;
            let mut reader = st_a.engine.reader();
            let mut out = Vec::new();
            st_a.handle_command(&[b"SET", key_a, b"1"], &mut conn, &mut reader, &mut out);
            assert_eq!(out, b"+OK\r\n");
        });

        let t_b = std::thread::spawn(move || {
            while !a_applied_b.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 1;
            let mut reader = st_b.engine.reader();
            let mut out = Vec::new();
            // Client 2 reads key_a (sees "1" before Client 1 appends!) then writes key_b.
            st_b.handle_command(&[b"GET", key_a], &mut conn, &mut reader, &mut out);
            assert_eq!(out, b"$1\r\n1\r\n");
            out.clear();
            st_b.handle_command(
                &[b"SET", &key_b_thread, b"1"],
                &mut conn,
                &mut reader,
                &mut out,
            );
            assert_eq!(out, b"+OK\r\n");
            b_done_b.store(true, Ordering::Release);
        });

        t_a.join().unwrap();
        t_b.join().unwrap();
        state.flush_aof().unwrap();
        drop(state);

        let raw = std::fs::read(&aof_path).unwrap();
        let pos_a = raw
            .windows(key_a.len())
            .position(|w| w == key_a)
            .expect("key_a missing from AOF");
        let pos_b = raw
            .windows(key_b_owned.len())
            .position(|w| w == key_b_owned.as_slice())
            .expect("key_b missing from AOF");
        std::fs::remove_dir_all(&tmp_dir).unwrap();

        assert!(
            pos_a < pos_b,
            "cross-key causal violation: key_b (offset {pos_b}) logged before key_a (offset {pos_a})"
        );
    }

    fn run_pre_apply_inversion_case(
        case_name: &str,
        seed: Option<(&[u8], &[u8])>,
        cmd_a: Vec<Vec<u8>>,
        cmd_b: Vec<Vec<u8>>,
    ) {
        let tmp_dir = std::env::temp_dir().join(format!(
            "expanse-kv-aof-pre-apply-{}-{}",
            std::process::id(),
            case_name
        ));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        if let Some((k, v)) = seed {
            let mut c = ConnState::new(true);
            let mut r = state.engine.reader();
            let mut out = Vec::new();
            state.handle_command(&[b"SET", k, v], &mut c, &mut r, &mut out);
        }

        let a_has_ticket = Arc::new(AtomicBool::new(false));
        let b_applied = Arc::new(AtomicBool::new(false));

        let a_has_ticket_hook = Arc::clone(&a_has_ticket);
        let b_applied_wait = Arc::clone(&b_applied);
        let cmd_a_tag = cmd_a.clone();
        state.aof_pre_apply_hook = Some(Arc::new(move |args: &[&[u8]]| {
            let matches_a = args.len() == cmd_a_tag.len()
                && args
                    .iter()
                    .zip(cmd_a_tag.iter())
                    .all(|(a, b)| *a == b.as_slice());
            if matches_a && !a_has_ticket_hook.swap(true, Ordering::SeqCst) {
                for _ in 0..100_000 {
                    if b_applied_wait.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }));

        let b_applied_hook = Arc::clone(&b_applied);
        let cmd_b_tag = cmd_b.clone();
        state.aof_pre_append_hook = Some(Arc::new(move |args: &[&[u8]]| {
            let matches_b = args.len() == cmd_b_tag.len()
                && args
                    .iter()
                    .zip(cmd_b_tag.iter())
                    .all(|(a, b)| *a == b.as_slice());
            if matches_b {
                b_applied_hook.store(true, Ordering::Release);
            }
        }));

        let state = Arc::new(state);
        let st_a = Arc::clone(&state);
        let st_b = Arc::clone(&state);
        let a_has_ticket_b = Arc::clone(&a_has_ticket);

        let t_a = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 0;
            let mut reader = st_a.engine.reader();
            let mut out = Vec::new();
            let refs: Vec<&[u8]> = cmd_a.iter().map(Vec::as_slice).collect();
            st_a.handle_command(&refs, &mut conn, &mut reader, &mut out);
        });

        let t_b = std::thread::spawn(move || {
            while !a_has_ticket_b.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 1;
            let mut reader = st_b.engine.reader();
            let mut out = Vec::new();
            let refs: Vec<&[u8]> = cmd_b.iter().map(Vec::as_slice).collect();
            st_b.handle_command(&refs, &mut conn, &mut reader, &mut out);
        });

        t_a.join().unwrap();
        t_b.join().unwrap();
        state.flush_aof().unwrap();

        let live = state.engine.get(b"k").unwrap();
        drop(state);

        let replayed = ServerState::from_config(&cfg).unwrap();
        let after = replayed.engine.get(b"k").unwrap();
        std::fs::remove_dir_all(&tmp_dir).unwrap();

        assert_eq!(
            after, live,
            "case `{case_name}`: pre-apply sequence inversion diverged AOF replay ({after:?}) from live ({live:?})"
        );
    }

    #[test]
    fn aof_key_gate_prevents_pre_apply_sequence_inversion() {
        // 1. SET fast path vs SET fast path on same key
        run_pre_apply_inversion_case(
            "set_vs_set",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"vA".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"vB".to_vec()],
        );
        // 2. SET fast path vs DEL (dispatch_direct_inner) on same key
        run_pre_apply_inversion_case(
            "set_vs_del",
            None,
            vec![b"SET".to_vec(), b"k".to_vec(), b"alive".to_vec()],
            vec![b"DEL".to_vec(), b"k".to_vec()],
        );
        // 3. DEL (dispatch_direct_inner) vs SET fast path on same key
        run_pre_apply_inversion_case(
            "del_vs_set",
            Some((b"k", b"seed")),
            vec![b"DEL".to_vec(), b"k".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"after_del".to_vec()],
        );
        // 4. INCR (dispatch_direct_inner RMW) vs SET fast path on same key
        run_pre_apply_inversion_case(
            "incr_vs_set",
            Some((b"k", b"0")),
            vec![b"INCR".to_vec(), b"k".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"100".to_vec()],
        );
        // 5. Multi-key DEL (lock_multi) vs SET fast path (lock_single) on shared key
        run_pre_apply_inversion_case(
            "multi_del_vs_set",
            Some((b"k", b"seed")),
            vec![b"DEL".to_vec(), b"k_other".to_vec(), b"k".to_vec()],
            vec![b"SET".to_vec(), b"k".to_vec(), b"after_multi_del".to_vec()],
        );
    }

    fn exec_cmd(state: &ServerState, conn: &mut ConnState, args: &[&[u8]]) -> Vec<u8> {
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        conn.pending_aof_replies.clear();
        state.handle_command(args, conn, &mut reader, &mut out);
        state.finalize_batch_aof(conn, &mut out);
        out
    }

    #[test]
    fn aof_fault_latch_prevents_mid_log_gap_on_append_failure_and_recovers() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "expanse-kv-aof-fault-append-{}",
            std::process::id()
        ));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let fail_next = Arc::new(AtomicBool::new(false));
        let fail_next_hook = Arc::clone(&fail_next);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Append && fail_next_hook.swap(false, Ordering::SeqCst) {
                return Err("injected append error".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k1", b"v1"]),
            b"+OK\r\n"
        );
        let aof_len_before_fault = std::fs::metadata(&aof_path).unwrap().len();

        // Inject append failure on k2.
        fail_next.store(true, Ordering::SeqCst);
        let resp = exec_cmd(&state, &mut conn, &[b"SET", b"k2", b"v2"]);
        assert!(
            resp.starts_with(b"-ERR AOF append failed"),
            "expected append error, got {:?}",
            String::from_utf8_lossy(&resp)
        );
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // Subsequent writes (fast-path SET, dispatch_direct INCR, mutating EXEC)
        // must fail closed before mutating memory and without appending to AOF.
        let r_set = exec_cmd(&state, &mut conn, &[b"SET", b"k3", b"v3"]);
        assert!(
            r_set.starts_with(b"-ERR AOF is in error state"),
            "expected faulted error for SET, got {:?}",
            String::from_utf8_lossy(&r_set)
        );
        let r_incr = exec_cmd(&state, &mut conn, &[b"INCR", b"ctr"]);
        assert!(
            r_incr.starts_with(b"-ERR AOF is in error state"),
            "expected faulted error for INCR, got {:?}",
            String::from_utf8_lossy(&r_incr)
        );
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k4", b"v4"]),
            b"+QUEUED\r\n"
        );
        let r_exec = exec_cmd(&state, &mut conn, &[b"EXEC"]);
        assert!(
            r_exec.starts_with(b"-ERR AOF is in error state"),
            "expected faulted error for mutating EXEC, got {:?}",
            String::from_utf8_lossy(&r_exec)
        );

        assert_eq!(state.engine.get(b"k3").unwrap(), None);
        assert_eq!(state.engine.get(b"ctr").unwrap(), None);
        assert_eq!(state.engine.get(b"k4").unwrap(), None);
        assert_eq!(
            std::fs::metadata(&aof_path).unwrap().len(),
            aof_len_before_fault,
            "no bytes may be appended to AOF after fault latches"
        );

        // Reads and read-only EXEC remain available while faulted.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"k1"]),
            b"$2\r\nv1\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"k2"]),
            b"$2\r\nv2\r\n"
        );
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"k1"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"EXEC"]),
            b"*1\r\n$2\r\nv1\r\n"
        );

        // BGREWRITEAOF rewrites full live state (k1 + k2) and clears the fault.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state.aof_faulted.load(Ordering::Acquire));

        // Writes resume normally after recovery.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k5", b"v5"]),
            b"+OK\r\n"
        );
        state.flush_aof().unwrap();
        drop(state);

        let replayed = ServerState::from_config(&cfg).unwrap();
        assert_eq!(replayed.engine.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(replayed.engine.get(b"k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(replayed.engine.get(b"k3").unwrap(), None);
        assert_eq!(replayed.engine.get(b"k5").unwrap(), Some(b"v5".to_vec()));
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_fault_latch_on_sync_failure_and_everysec_background_sync() {
        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-fault-sync-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();

        // Part A: FsyncPolicy::Always sync failure in commit_aof_ordered
        let aof_always = tmp_dir.join("always.aof");
        let cfg_always = ServerConfig {
            aof_path: Some(aof_always.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg_always).unwrap();
        let fail_sync = Arc::new(AtomicBool::new(false));
        let fail_sync_hook = Arc::clone(&fail_sync);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Sync && fail_sync_hook.swap(false, Ordering::SeqCst) {
                return Err("injected fsync error".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"a", b"1"]),
            b"+OK\r\n"
        );
        fail_sync.store(true, Ordering::SeqCst);
        let resp = exec_cmd(&state, &mut conn, &[b"SET", b"b", b"2"]);
        assert!(resp.starts_with(b"-ERR AOF append failed"));
        assert!(state.aof_faulted.load(Ordering::Acquire));

        let blocked = exec_cmd(&state, &mut conn, &[b"SET", b"c", b"3"]);
        assert!(blocked.starts_with(b"-ERR AOF is in error state"));
        assert_eq!(state.engine.get(b"c").unwrap(), None);

        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state.aof_faulted.load(Ordering::Acquire));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"c", b"3"]),
            b"+OK\r\n"
        );
        drop(state);

        // Part B: FsyncPolicy::EverySec background sync_aof_if_dirty failure
        let aof_everysec = tmp_dir.join("everysec.aof");
        let cfg_everysec = ServerConfig {
            aof_path: Some(aof_everysec),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state_es = ServerState::from_config(&cfg_everysec).unwrap();
        let fail_bg_sync = Arc::new(AtomicBool::new(false));
        let fail_bg_sync_hook = Arc::clone(&fail_bg_sync);
        state_es.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Sync && fail_bg_sync_hook.swap(false, Ordering::SeqCst) {
                return Err("injected background fsync error".to_string());
            }
            Ok(())
        }));

        assert_eq!(
            exec_cmd(&state_es, &mut conn, &[b"SET", b"x", b"1"]),
            b"+OK\r\n"
        );
        fail_bg_sync.store(true, Ordering::SeqCst);
        state_es.sync_aof_if_dirty();
        assert!(state_es.aof_faulted.load(Ordering::Acquire));
        let rejected = exec_cmd(&state_es, &mut conn, &[b"SET", b"y", b"2"]);
        assert!(rejected.starts_with(b"-ERR AOF is in error state"));
        assert_eq!(state_es.engine.get(b"y").unwrap(), None);

        assert_eq!(
            exec_cmd(&state_es, &mut conn, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state_es.aof_faulted.load(Ordering::Acquire));
        assert_eq!(
            exec_cmd(&state_es, &mut conn, &[b"SET", b"y", b"2"]),
            b"+OK\r\n"
        );
        drop(state_es);
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_fault_latch_prevents_mid_log_corruption_after_short_write() {
        use std::io::Write;

        let tmp_dir = std::env::temp_dir().join(format!(
            "expanse-kv-aof-fault-short-write-{}",
            std::process::id()
        ));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let inject_short = Arc::new(AtomicBool::new(false));
        let inject_short_hook = Arc::clone(&inject_short);
        state.aof_io_fault_hook = Some(Arc::new(move |op, path, bytes| {
            if op == AofIoOp::Append && inject_short_hook.swap(false, Ordering::SeqCst) {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(path)
                    .map_err(|e| e.to_string())?;
                // Write a real partial RESP frame to disk before returning error.
                f.write_all(&bytes[..bytes.len() / 2])
                    .map_err(|e| e.to_string())?;
                f.sync_data().map_err(|e| e.to_string())?;
                return Err("injected short write".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k1", b"v1"]),
            b"+OK\r\n"
        );

        // Trigger short write leaving a partial frame at EOF.
        inject_short.store(true, Ordering::SeqCst);
        let r_short = exec_cmd(&state, &mut conn, &[b"SET", b"k2", b"hello_world"]);
        assert!(r_short.starts_with(b"-ERR AOF append failed"));

        // Attempt a subsequent write: without fault latching, this appends valid
        // RESP bytes *after* the partial frame, causing mid-log AofError::Protocol
        // on restart. With fault latching, it is rejected and the partial frame
        // stays cleanly at EOF.
        let r_after = exec_cmd(&state, &mut conn, &[b"SET", b"k3", b"v3"]);
        assert!(r_after.starts_with(b"-ERR AOF is in error state"));
        drop(state);

        // Restart without BGREWRITEAOF must replay cleanly (truncating EOF tail).
        let replayed = ServerState::from_config(&cfg).expect(
            "AOF replay must succeed with partial frame isolated at EOF (no mid-log corruption)",
        );
        assert_eq!(replayed.engine.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(replayed.engine.get(b"k2").unwrap(), None);
        assert_eq!(replayed.engine.get(b"k3").unwrap(), None);
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_fault_latch_halts_in_flight_coalesced_batch_without_deadlock() {
        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-fault-batch-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        // Pick two keys on distinct AOF stripes so both pass pre-check and
        // execute concurrently, forcing seq=1 into `pending` while seq=0 fails.
        let key_a = b"batch_fault_a".as_slice();
        let stripe_a = aof_key_stripe(key_a);
        let mut key_b = b"batch_fault_b_0".to_vec();
        for i in 0..1000u32 {
            let cand = format!("batch_fault_b_{i}").into_bytes();
            if aof_key_stripe(&cand) != stripe_a {
                key_b = cand;
                break;
            }
        }
        assert_ne!(aof_key_stripe(key_a), aof_key_stripe(&key_b));

        let a_applied = Arc::new(AtomicBool::new(false));
        let b_queued = Arc::new(AtomicBool::new(false));
        let a_applied_hook = Arc::clone(&a_applied);
        let b_queued_wait = Arc::clone(&b_queued);
        let b_queued_hook = Arc::clone(&b_queued);
        let key_b_hook = key_b.clone();

        state.aof_pre_append_hook = Some(Arc::new(move |args: &[&[u8]]| {
            if args.len() == 3 && args[1] == key_a {
                a_applied_hook.store(true, Ordering::Release);
                for _ in 0..100_000 {
                    if b_queued_wait.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
            } else if args.len() == 3 && args[1] == key_b_hook.as_slice() {
                b_queued_hook.store(true, Ordering::Release);
            }
        }));

        let append_calls = Arc::new(AtomicUsize::new(0));
        let append_calls_hook = Arc::clone(&append_calls);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Append {
                append_calls_hook.fetch_add(1, Ordering::SeqCst);
                return Err("injected batch append failure".to_string());
            }
            Ok(())
        }));

        let state = Arc::new(state);
        let st_a = Arc::clone(&state);
        let st_b = Arc::clone(&state);
        let a_applied_b = Arc::clone(&a_applied);
        let key_b_t = key_b.clone();

        let t_a = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 0;
            exec_cmd(&st_a, &mut conn, &[b"SET", key_a, b"vA"])
        });
        let t_b = std::thread::spawn(move || {
            while !a_applied_b.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let mut conn = ConnState::new(true);
            conn.worker_stripe = 1;
            exec_cmd(&st_b, &mut conn, &[b"SET", &key_b_t, b"vB"])
        });

        let out_a = t_a.join().unwrap();
        let out_b = t_b.join().unwrap();
        assert!(out_a.starts_with(b"-ERR AOF append failed"));
        assert!(out_b.starts_with(b"-ERR AOF append failed"));
        // Only the first failing append should ever hit the writer; the drained
        // waiter in the same batch must be short-circuited by `st.faulted`.
        assert_eq!(append_calls.load(Ordering::SeqCst), 1);
        assert_eq!(std::fs::metadata(&aof_path).unwrap().len(), 0);

        drop(state);
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_rewrite_post_rename_error_latches_fault_and_blocks_writes_until_recovery() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "expanse-kv-aof-post-rename-fault-{}",
            std::process::id()
        ));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let fail_post_rename = Arc::new(AtomicBool::new(false));
        let fail_post_rename_hook = Arc::clone(&fail_post_rename);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::PostRename && fail_post_rename_hook.swap(false, Ordering::SeqCst) {
                return Err("injected post-rename failure".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"before", b"1"]),
            b"+OK\r\n"
        );

        // Inject a post-rename error during BGREWRITEAOF: must latch fault so
        // subsequent writes cannot silently succeed on an unverified log.
        fail_post_rename.store(true, Ordering::SeqCst);
        let rw_err = exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]);
        assert!(
            rw_err.starts_with(b"-ERR AOF rewrite finalization failed"),
            "expected post-rename error, got {:?}",
            String::from_utf8_lossy(&rw_err)
        );
        assert!(state.aof_faulted.load(Ordering::Acquire));

        let blocked = exec_cmd(&state, &mut conn, &[b"SET", b"acked", b"2"]);
        assert!(
            blocked.starts_with(b"-ERR AOF is in error state"),
            "writes after post-rename failure must be rejected, got {:?}",
            String::from_utf8_lossy(&blocked)
        );
        assert_eq!(state.engine.get(b"acked").unwrap(), None);

        // A clean retry of BGREWRITEAOF clears the fault and resumes writes on
        // the live AOF inode.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state.aof_faulted.load(Ordering::Acquire));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"after", b"3"]),
            b"+OK\r\n"
        );
        state.flush_aof().unwrap();
        drop(state);

        let replayed = ServerState::from_config(&cfg).unwrap();
        assert_eq!(replayed.engine.get(b"before").unwrap(), Some(b"1".to_vec()));
        assert_eq!(replayed.engine.get(b"acked").unwrap(), None);
        assert_eq!(replayed.engine.get(b"after").unwrap(), Some(b"3".to_vec()));
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_multi_exec_framed_atomically_and_truncation_discards_partial_tx() {
        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-multi-exec-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("appendonly.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);

        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"pre", b"1"]),
            b"+OK\r\n"
        );
        let len_after_pre = std::fs::metadata(&aof_path).unwrap().len();

        // Read-only MULTI/EXEC must not write any frames to the AOF.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"pre"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"EXEC"]),
            b"*1\r\n$1\r\n1\r\n"
        );
        assert_eq!(
            std::fs::metadata(&aof_path).unwrap().len(),
            len_after_pre,
            "read-only EXEC must not append to AOF"
        );

        // Mutating MULTI/EXEC must be framed in MULTI ... EXEC in the AOF.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"tx1", b"a"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"pre"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"tx2", b"b"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"EXEC"]),
            b"*3\r\n+OK\r\n$1\r\n1\r\n+OK\r\n"
        );
        state.flush_aof().unwrap();
        drop(state);

        let full_raw = std::fs::read(&aof_path).unwrap();
        let tx_slice = &full_raw[len_after_pre as usize..];
        let mut multi_frame = Vec::new();
        encode_aof_command(&[b"MULTI"], &mut multi_frame);
        let mut exec_frame = Vec::new();
        encode_aof_command(&[b"EXEC"], &mut exec_frame);
        assert!(
            tx_slice.starts_with(&multi_frame),
            "mutating EXEC must start with MULTI frame"
        );
        assert!(
            tx_slice.ends_with(&exec_frame),
            "mutating EXEC must end with EXEC frame"
        );

        // Full replay restores pre + tx1 + tx2.
        let full_replayed = ServerState::from_config(&cfg).unwrap();
        assert_eq!(
            full_replayed.engine.get(b"pre").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            full_replayed.engine.get(b"tx1").unwrap(),
            Some(b"a".to_vec())
        );
        assert_eq!(
            full_replayed.engine.get(b"tx2").unwrap(),
            Some(b"b".to_vec())
        );
        drop(full_replayed);

        // Truncate right after `SET tx1 a` (before `SET tx2 b` and `EXEC`):
        // replay must discard the entire partial transaction.
        let tx2_pos = full_raw
            .windows(3)
            .position(|w| w == b"tx2")
            .expect("tx2 present in AOF");
        let cut_aof = tmp_dir.join("truncated.aof");
        std::fs::write(&cut_aof, &full_raw[..tx2_pos]).unwrap();
        let cut_cfg = ServerConfig {
            aof_path: Some(cut_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let cut_replayed = ServerState::from_config(&cut_cfg).unwrap();
        assert_eq!(
            cut_replayed.engine.get(b"pre").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            cut_replayed.engine.get(b"tx1").unwrap(),
            None,
            "partial transaction must not apply tx1 on truncated replay"
        );
        assert_eq!(cut_replayed.engine.get(b"tx2").unwrap(), None);
        drop(cut_replayed);

        // BGREWRITEAOF and SAVE inside MULTI/EXEC are accepted and deferred
        // until after the full transaction commits in memory and AOF (keeping
        // reply order), so neither the rewritten AOF nor the snapshot sees a
        // split half-transaction.
        let rw_aof = tmp_dir.join("tx-bgrewrite.aof");
        let rw_snap = tmp_dir.join("tx-save.ekv");
        let rw_cfg = ServerConfig {
            aof_path: Some(rw_aof.clone()),
            snapshot_path: Some(rw_snap.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let rw_state = ServerState::from_config(&rw_cfg).unwrap();
        let mut rw_conn = ConnState::new(true);
        assert_eq!(exec_cmd(&rw_state, &mut rw_conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&rw_state, &mut rw_conn, &[b"INCR", b"c"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&rw_state, &mut rw_conn, &[b"BGREWRITEAOF"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&rw_state, &mut rw_conn, &[b"SAVE"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&rw_state, &mut rw_conn, &[b"INCR", b"c"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(
            exec_cmd(&rw_state, &mut rw_conn, &[b"EXEC"]),
            b"*4\r\n:1\r\n+Background append only file rewriting started\r\n+OK\r\n:2\r\n"
        );
        rw_state.flush_aof().unwrap();
        drop(rw_state);

        // Both the rewritten AOF and the snapshot must observe the complete
        // transaction (`c == 2`, not split `c == 1` or double-applied `c == 3`).
        let aof_only_cfg = ServerConfig {
            aof_path: Some(rw_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let rw_replayed = ServerState::from_config(&aof_only_cfg).unwrap();
        assert_eq!(rw_replayed.engine.get(b"c").unwrap(), Some(b"2".to_vec()));
        drop(rw_replayed);

        let snap_only_cfg = ServerConfig {
            snapshot_path: Some(rw_snap),
            ..ServerConfig::default()
        };
        let snap_replayed = ServerState::from_config(&snap_only_cfg).unwrap();
        assert_eq!(snap_replayed.engine.get(b"c").unwrap(), Some(b"2".to_vec()));
        drop(snap_replayed);

        // Pre-#85 backwards-compatibility: a legacy flat AOF without any
        // MULTI/EXEC frames must load identically.
        let legacy_aof = tmp_dir.join("legacy-unframed.aof");
        let mut legacy_raw = Vec::new();
        encode_aof_command(&[b"SET", b"legacy_k1", b"v1"], &mut legacy_raw);
        encode_aof_command(&[b"INCR", b"legacy_ctr"], &mut legacy_raw);
        encode_aof_command(&[b"HSET", b"legacy_h", b"f1", b"hv1"], &mut legacy_raw);
        std::fs::write(&legacy_aof, &legacy_raw).unwrap();
        let legacy_cfg = ServerConfig {
            aof_path: Some(legacy_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let legacy_state = ServerState::from_config(&legacy_cfg).unwrap();
        assert_eq!(
            legacy_state.engine.get(b"legacy_k1").unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            legacy_state.engine.get(b"legacy_ctr").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            legacy_state.engine.hget(b"legacy_h", b"f1").unwrap(),
            Some(b"hv1".to_vec())
        );
        drop(legacy_state);

        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn aof_replay_classifies_structural_oom_and_eviction_state_errors() {
        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-replay-err-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();

        // 1. State-dependent errors (WRONGTYPE / non-integer INCR / i64::MAX
        // overflow) can occur legitimately after an unlogged maxmemory
        // eviction: replay must continue and preserve subsequent commands
        // rather than refusing boot.
        let evict_aof = tmp_dir.join("post-eviction-state-err.aof");
        let mut raw = Vec::new();
        encode_aof_command(&[b"SET", b"k1", b"notanint"], &mut raw);
        encode_aof_command(&[b"HSET", b"k1", b"f", b"v"], &mut raw);
        encode_aof_command(&[b"INCR", b"k1"], &mut raw);
        encode_aof_command(&[b"SET", b"maxctr", b"9223372036854775807"], &mut raw);
        encode_aof_command(&[b"INCR", b"maxctr"], &mut raw);
        encode_aof_command(&[b"SET", b"k2", b"ok"], &mut raw);
        std::fs::write(&evict_aof, &raw).unwrap();
        let evict_cfg = ServerConfig {
            aof_path: Some(evict_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&evict_cfg).expect(
            "AOF replay must continue past state-dependent WRONGTYPE/non-integer/overflow errors after unlogged eviction",
        );
        assert_eq!(replayed.engine.get(b"k2").unwrap(), Some(b"ok".to_vec()));
        drop(replayed);

        // 2. Structural errors (unknown command, wrong arity) must refuse startup.
        let unk_aof = tmp_dir.join("unknown.aof");
        let mut raw2 = Vec::new();
        encode_aof_command(&[b"NO_SUCH_CMD", b"a", b"b"], &mut raw2);
        std::fs::write(&unk_aof, &raw2).unwrap();
        let unk_cfg = ServerConfig {
            aof_path: Some(unk_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let unk_err = ServerState::from_config(&unk_cfg)
            .err()
            .expect("AOF replay must fail on unknown command");
        assert!(
            unk_err.contains("unknown command"),
            "expected unknown command in replay error, got: {unk_err}"
        );

        let arity_aof = tmp_dir.join("arity.aof");
        let mut raw3 = Vec::new();
        encode_aof_command(&[b"SET", b"only_one_arg"], &mut raw3);
        std::fs::write(&arity_aof, &raw3).unwrap();
        let arity_cfg = ServerConfig {
            aof_path: Some(arity_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let arity_err = ServerState::from_config(&arity_cfg)
            .err()
            .expect("AOF replay must fail on wrong-arity command");
        assert!(
            arity_err.contains("wrong number of arguments"),
            "expected arity error, got: {arity_err}"
        );

        // 3. OOM during replay must refuse startup with guidance to raise --maxmemory.
        let oom_aof = tmp_dir.join("oom.aof");
        let mut raw4 = Vec::new();
        let big_val = vec![b'x'; 2048];
        encode_aof_command(&[b"SET", b"big1", &big_val], &mut raw4);
        encode_aof_command(&[b"SET", b"big2", &big_val], &mut raw4);
        std::fs::write(&oom_aof, &raw4).unwrap();
        let mut oom_cfg = ServerConfig {
            aof_path: Some(oom_aof),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        oom_cfg.engine.max_memory = 64;
        let oom_err = ServerState::from_config(&oom_cfg)
            .err()
            .expect("AOF replay must fail loudly on OOM");
        assert!(
            oom_err.contains("--maxmemory"),
            "expected --maxmemory guidance in OOM replay error, got: {oom_err}"
        );

        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn multi_queue_time_errors_abort_exec_with_execabort() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);

        // 1. Unknown command at queue time marks transaction dirty -> EXECABORT.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"a", b"1"]),
            b"+QUEUED\r\n"
        );
        let unk = exec_cmd(&state, &mut conn, &[b"NO_SUCH_CMD", b"x"]);
        assert!(unk.starts_with(b"-ERR unknown command"));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"EXEC"]),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
        assert_eq!(
            state.engine.get(b"a").unwrap(),
            None,
            "EXECABORT must discard previously queued mutations"
        );

        // 2. Wrong-arity command at queue time marks transaction dirty -> EXECABORT.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"b", b"2"]),
            b"+QUEUED\r\n"
        );
        let arity = exec_cmd(&state, &mut conn, &[b"SET", b"only_key"]);
        assert!(arity.starts_with(b"-ERR wrong number of arguments"));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"EXEC"]),
            b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        );
        assert_eq!(state.engine.get(b"b").unwrap(), None);

        // 3. Subsequent clean MULTI/EXEC succeeds after dirty state resets.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"ok", b"yes"]),
            b"+QUEUED\r\n"
        );
        assert_eq!(exec_cmd(&state, &mut conn, &[b"EXEC"]), b"*1\r\n+OK\r\n");
        assert_eq!(state.engine.get(b"ok").unwrap(), Some(b"yes".to_vec()));
    }

    #[test]
    fn glob_match_supports_character_classes_ranges_negation_and_escapes() {
        // Character classes & ranges
        assert!(glob_match(b"h[ae]llo", b"hallo"));
        assert!(glob_match(b"h[ae]llo", b"hello"));
        assert!(!glob_match(b"h[ae]llo", b"hillo"));
        assert!(glob_match(b"key:[0-9][a-f]", b"key:7c"));
        assert!(!glob_match(b"key:[0-9][a-f]", b"key:7g"));

        // Negation
        assert!(glob_match(b"h[^e]llo", b"hallo"));
        assert!(!glob_match(b"h[^e]llo", b"hello"));

        // Backslash escapes (including escaping metacharacters)
        assert!(glob_match(b"a\\*b", b"a*b"));
        assert!(!glob_match(b"a\\*b", b"axxxb"));
        assert!(glob_match(b"a\\?b", b"a?b"));
        assert!(!glob_match(b"a\\?b", b"axb"));
        assert!(glob_match(b"a\\[0\\]", b"a[0]"));
        assert!(glob_match(b"a\\\\b", b"a\\b"));

        // Combined wildcard + class + edge cases (reversed range, immediate ], unclosed [)
        assert!(glob_match(b"user:*:[0-9]", b"user:alice:3"));
        assert!(!glob_match(b"user:*:[0-9]", b"user:alice:x"));
        assert!(glob_match(b"[z-a]", b"m"));
        assert!(glob_match(b"[]a]", b"]"));
        assert!(glob_match(b"[]a]", b"a"));
        assert!(!glob_match(b"bad[abc", b"bada"));
    }

    #[test]
    fn auth_constant_time_eq_handles_equal_prefix_and_length_mismatch() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secret1"));
        assert!(!constant_time_eq(b"secret1", b"secret"));
        assert!(constant_time_eq(b"", b""));
        assert!(!constant_time_eq(b"", b"x"));

        let cfg = ServerConfig {
            requirepass: Some("s3cr3t".to_string()),
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(false);
        let bad = exec_cmd(&state, &mut conn, &[b"AUTH", b"s3cr3X"]);
        assert!(bad.starts_with(b"-WRONGPASS"));
        assert!(!conn.authenticated);
        let ok = exec_cmd(&state, &mut conn, &[b"AUTH", b"s3cr3t"]);
        assert_eq!(ok, b"+OK\r\n");
        assert!(conn.authenticated);
    }

    #[test]
    fn set_option_combinations_nx_xx_get_keepttl_and_mutually_exclusive_errors() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);

        // Mutually exclusive NX + XX -> syntax error
        let nx_xx = exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v", b"NX", b"XX"]);
        assert!(nx_xx.starts_with(b"-ERR syntax error"));

        // Mutually exclusive TTL options -> syntax error
        let ex_px = exec_cmd(
            &state,
            &mut conn,
            &[b"SET", b"k", b"v", b"EX", b"10", b"PX", b"5000"],
        );
        assert!(ex_px.starts_with(b"-ERR syntax error"));
        let ex_keep = exec_cmd(
            &state,
            &mut conn,
            &[b"SET", b"k", b"v", b"EX", b"10", b"KEEPTTL"],
        );
        assert!(ex_keep.starts_with(b"-ERR syntax error"));

        // Non-positive EXAT/PXAT -> invalid expire time
        let bad_exat = exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v", b"EXAT", b"0"]);
        assert!(bad_exat.starts_with(b"-ERR invalid expire time"));
        let bad_pxat = exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v", b"PXAT", b"-5"]);
        assert!(bad_pxat.starts_with(b"-ERR invalid expire time"));

        // NX + GET on missing key sets value and returns nil
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v1", b"NX", b"GET"]),
            b"$-1\r\n"
        );
        // NX + GET on existing key does NOT overwrite and returns old value
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v2", b"NX", b"GET"]),
            b"$2\r\nv1\r\n"
        );
        assert_eq!(state.engine.get(b"k").unwrap(), Some(b"v1".to_vec()));

        // XX + EX + GET overwrites existing key, sets TTL, and returns old value
        assert_eq!(
            exec_cmd(
                &state,
                &mut conn,
                &[b"SET", b"k", b"v2", b"XX", b"EX", b"60", b"GET"]
            ),
            b"$2\r\nv1\r\n"
        );
        assert!(state.engine.pttl(b"k") > 0);

        // XX + KEEPTTL + GET preserves TTL and returns old value
        assert_eq!(
            exec_cmd(
                &state,
                &mut conn,
                &[b"SET", b"k", b"v3", b"XX", b"KEEPTTL", b"GET"]
            ),
            b"$2\r\nv2\r\n"
        );
        assert!(state.engine.pttl(b"k") > 0);
        assert_eq!(state.engine.get(b"k").unwrap(), Some(b"v3".to_vec()));

        // XX on missing key returns nil and does not create key
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"absent", b"v", b"XX"]),
            b"$-1\r\n"
        );
        assert_eq!(state.engine.get(b"absent").unwrap(), None);
    }

    #[test]
    fn legacy_aof_set_option_combinations_replay_cleanly() {
        let tmp_dir =
            std::env::temp_dir().join(format!("expanse-kv-legacy-set-opts-{}", std::process::id()));
        if tmp_dir.exists() {
            std::fs::remove_dir_all(&tmp_dir).unwrap();
        }
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let aof_path = tmp_dir.join("legacy-set-opts.aof");

        let mut raw = Vec::new();
        encode_aof_command(&[b"SET", b"k1", b"v1", b"EX", b"60", b"KEEPTTL"], &mut raw);
        encode_aof_command(
            &[b"SET", b"k2", b"v2", b"EX", b"60", b"PX", b"60000"],
            &mut raw,
        );
        encode_aof_command(&[b"SET", b"k3", b"v3", b"PXAT", b"0"], &mut raw);
        encode_aof_command(&[b"SET", b"k4", b"v4", b"NX", b"GET"], &mut raw);
        encode_aof_command(&[b"SET", b"k5", b"v5", b"XX"], &mut raw);
        std::fs::write(&aof_path, &raw).unwrap();

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg)
            .expect("legacy AOF containing pre-PR-#98 SET option combinations must replay cleanly");
        assert_eq!(state.engine.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(state.engine.get(b"k2").unwrap(), Some(b"v2".to_vec()));
        // k3 had PXAT 0 (already expired), k4 was set via NX GET, k5 XX on missing key was no-op.
        assert_eq!(state.engine.get(b"k3").unwrap(), None);
        assert_eq!(state.engine.get(b"k4").unwrap(), Some(b"v4".to_vec()));
        assert_eq!(state.engine.get(b"k5").unwrap(), None);
        drop(state);
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    #[test]
    fn multi_queue_arity_matches_direct_dispatch_for_all_commands() {
        let all_cmds: &[&[u8]] = &[
            b"PING",
            b"ECHO",
            b"QUIT",
            b"AUTH",
            b"HELLO",
            b"CLIENT",
            b"DBSIZE",
            b"FLUSHDB",
            b"FLUSHALL",
            b"INFO",
            b"SAVE",
            b"BGSAVE",
            b"BGREWRITEAOF",
            b"MEMORY",
            b"COMMAND",
            b"GET",
            b"SET",
            b"MGET",
            b"MSET",
            b"INCR",
            b"DECR",
            b"INCRBY",
            b"DECRBY",
            b"DEL",
            b"UNLINK",
            b"EXISTS",
            b"TYPE",
            b"EXPIRE",
            b"PEXPIRE",
            b"EXPIREAT",
            b"PEXPIREAT",
            b"TTL",
            b"PTTL",
            b"PERSIST",
            b"SCAN",
            b"KEYS",
            b"HSET",
            b"HGET",
            b"HMGET",
            b"HDEL",
            b"HEXISTS",
            b"HLEN",
            b"HGETALL",
            b"HSCAN",
            b"ZADD",
            b"ZREM",
            b"ZSCORE",
            b"ZCARD",
            b"ZRANGE",
            b"ZREVRANGE",
            b"ZRANGEBYSCORE",
            b"ZREMRANGEBYSCORE",
            b"SETBIT",
            b"GETBIT",
            b"BITCOUNT",
            b"UNKNOWN_CMD",
        ];

        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let dummy: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];

        for &cmd in all_cmds {
            for arity in 1..=6usize {
                let mut args: Vec<&[u8]> = Vec::with_capacity(arity);
                args.push(cmd);
                for d in dummy.iter().take(arity - 1) {
                    args.push(d);
                }

                // Direct dispatch
                let mut direct_conn = ConnState::new(true);
                let direct_out = exec_cmd(&state, &mut direct_conn, &args);
                let direct_rejected_arity_or_unknown = direct_out
                    .starts_with(b"-ERR wrong number of arguments")
                    || direct_out.starts_with(b"-ERR unknown command");

                // Inside MULTI
                let mut multi_conn = ConnState::new(true);
                assert_eq!(exec_cmd(&state, &mut multi_conn, &[b"MULTI"]), b"+OK\r\n");
                let queued_out = exec_cmd(&state, &mut multi_conn, &args);
                let multi_queued = queued_out == b"+QUEUED\r\n";

                assert_eq!(
                    multi_queued,
                    !direct_rejected_arity_or_unknown,
                    "MULTI vs direct dispatch disagreement for cmd={} arity={arity}: queued_out={:?}, direct_out={:?}",
                    String::from_utf8_lossy(cmd),
                    String::from_utf8_lossy(&queued_out),
                    String::from_utf8_lossy(&direct_out),
                );
            }
        }
    }

    fn exec_batch(state: &ServerState, conn: &mut ConnState, cmds: &[&[&[u8]]]) -> Vec<u8> {
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        conn.pending_aof_replies.clear();
        for cmd in cmds {
            state.handle_command(cmd, conn, &mut reader, &mut out);
        }
        state.finalize_batch_aof(conn, &mut out);
        out
    }

    fn parse_all_frames(raw: &[u8]) -> Vec<Vec<u8>> {
        use expanse_kv_core::resp::{ParseStatus, parse_frame};
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < raw.len() {
            let ParseStatus::Complete { consumed, .. } = parse_frame(&raw[pos..]).unwrap() else {
                panic!("incomplete RESP frame at offset {pos}");
            };
            out.push(raw[pos..pos + consumed].to_vec());
            pos += consumed;
        }
        out
    }

    #[test]
    fn aof_batch_flush_single_conn_counter_and_option_b_read_only() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicU64;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-cnt-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        for policy in [FsyncPolicy::EverySec, FsyncPolicy::No] {
            let aof_path = dir.join(format!("cnt-{policy:?}.aof"));
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: policy,
                ..ServerConfig::default()
            };
            let mut state = ServerState::from_config(&cfg).unwrap();
            let sync_ops = Arc::new(AtomicU64::new(0));
            let fail_flush = Arc::new(AtomicBool::new(false));
            let sync_ops_hook = Arc::clone(&sync_ops);
            let fail_flush_hook = Arc::clone(&fail_flush);
            state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
                if op == AofIoOp::Sync {
                    sync_ops_hook.fetch_add(1, Ordering::SeqCst);
                }
                if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                    return Err("injected flush error".to_string());
                }
                Ok(())
            }));

            let mut conn = ConnState::new(true);

            // 1. Single-connection pipeline batch of 16 SETs -> EXACTLY 1 flush.
            let mut keys = Vec::new();
            let mut vals = Vec::new();
            for i in 0..16u32 {
                keys.push(format!("k:{i:02}").into_bytes());
                vals.push(format!("v:{i:02}").into_bytes());
            }
            let cmd_slices: Vec<[&[u8]; 3]> = (0..16)
                .map(|i| [b"SET".as_slice(), keys[i].as_slice(), vals[i].as_slice()])
                .collect();
            let cmds: Vec<&[&[u8]]> = cmd_slices.iter().map(|c| c.as_slice()).collect();

            let flushes_before = state.aof_flushes_total();
            let raw = exec_batch(&state, &mut conn, &cmds);
            let frames = parse_all_frames(&raw);
            assert_eq!(frames.len(), 16);
            assert!(frames.iter().all(|f| f == b"+OK\r\n"));
            assert_eq!(
                state.aof_flushes_total() - flushes_before,
                1,
                "policy {policy:?}: 16-write batch must issue exactly 1 flush"
            );
            assert!(
                std::fs::metadata(&aof_path).unwrap().len() > 0,
                "AOF must be flushed to OS page cache immediately after batch finalize"
            );

            // 2. Read-only batch with nothing buffered -> EXACTLY 0 flushes.
            let get_slices: Vec<[&[u8]; 2]> = (0..16)
                .map(|i| [b"GET".as_slice(), keys[i].as_slice()])
                .collect();
            let get_cmds: Vec<&[&[u8]]> = get_slices.iter().map(|c| c.as_slice()).collect();
            let flushes_before_ro = state.aof_flushes_total();
            let ro_raw = exec_batch(&state, &mut conn, &get_cmds);
            let ro_frames = parse_all_frames(&ro_raw);
            assert_eq!(ro_frames.len(), 16);
            assert_eq!(
                state.aof_flushes_total() - flushes_before_ro,
                0,
                "policy {policy:?}: read-only batch with nothing buffered must issue 0 flushes"
            );

            // 3. Option (B) + (iii): Conn B buffers a write (not finalized yet),
            //    Conn A runs a read-only batch -> flushes write(2)-only (NO AofIoOp::Sync).
            let mut conn_b = ConnState::new(true);
            let mut reader_b = state.engine.reader();
            let mut out_b = Vec::new();
            state.handle_command(
                &[b"SET", b"cross:k", b"cross:v"],
                &mut conn_b,
                &mut reader_b,
                &mut out_b,
            );
            assert_eq!(out_b, b"+OK\r\n");

            let sync_before_reader = sync_ops.load(Ordering::SeqCst);
            let flushes_before_reader = state.aof_flushes_total();
            let mut conn_a = ConnState::new(true);
            let a_raw = exec_batch(&state, &mut conn_a, &[&[b"GET", b"cross:k"]]);
            assert_eq!(a_raw, b"$7\r\ncross:v\r\n");
            assert_eq!(
                state.aof_flushes_total() - flushes_before_reader,
                1,
                "Option (B) reader must flush buffered cross-connection write"
            );
            assert_eq!(
                sync_ops.load(Ordering::SeqCst),
                sync_before_reader,
                "Option (B) reader flush must be write(2)-only, never inline fsync"
            );

            // 4. Amendment (a): reader-triggered flush failure latches aof_faulted
            //    while keeping read replies intact.
            let mut out_b2 = Vec::new();
            state.handle_command(
                &[b"SET", b"cross:k2", b"v2"],
                &mut conn_b,
                &mut reader_b,
                &mut out_b2,
            );
            fail_flush.store(true, Ordering::SeqCst);
            let a_raw2 = exec_batch(&state, &mut conn_a, &[&[b"GET", b"cross:k2"]]);
            assert_eq!(
                a_raw2, b"$2\r\nv2\r\n",
                "read reply must remain intact when reader-triggered flush fails"
            );
            assert!(
                state.aof_faulted.load(Ordering::Acquire),
                "aof_faulted must latch on reader-triggered flush failure"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_error_rewrites_unflushed_writes_preserves_reads_and_errors() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-rw-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("rewrite-err.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected EIO".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k0", b"v0"]),
            b"+OK\r\n"
        );

        // Now inject flush failure for a mixed batch:
        // [GET k0, SET k1 v1, GET k1, MULTI, SET k2 v2, EXEC, HSET k1 f v (WRONGTYPE), SET k3 v3]
        fail_flush.store(true, Ordering::SeqCst);
        let raw = exec_batch(
            &state,
            &mut conn,
            &[
                &[b"GET", b"k0"],
                &[b"SET", b"k1", b"v1"],
                &[b"GET", b"k1"],
                &[b"MULTI"],
                &[b"SET", b"k2", b"v2"],
                &[b"EXEC"],
                &[b"HSET", b"k1", b"f", b"v"],
                &[b"SET", b"k3", b"v3"],
            ],
        );
        let frames = parse_all_frames(&raw);
        assert_eq!(frames.len(), 8, "reply count must be preserved");
        assert_eq!(frames[0], b"$2\r\nv0\r\n", "GET k0 must stay intact");
        assert!(
            frames[1].starts_with(b"-ERR AOF append failed"),
            "SET k1 must be rewritten to AOF error, got {:?}",
            String::from_utf8_lossy(&frames[1])
        );
        assert_eq!(frames[2], b"$2\r\nv1\r\n", "GET k1 must stay intact");
        assert_eq!(frames[3], b"+OK\r\n", "MULTI must stay intact");
        assert_eq!(frames[4], b"+QUEUED\r\n", "QUEUED must stay intact");
        assert!(
            frames[5].starts_with(b"-ERR AOF append failed"),
            "EXEC must be rewritten to AOF error, got {:?}",
            String::from_utf8_lossy(&frames[5])
        );
        assert!(
            frames[6].starts_with(b"-WRONGTYPE"),
            "already-errored HSET must stay WRONGTYPE verbatim, got {:?}",
            String::from_utf8_lossy(&frames[6])
        );
        assert!(
            frames[7].starts_with(b"-ERR AOF append failed"),
            "SET k3 must be rewritten to AOF error, got {:?}",
            String::from_utf8_lossy(&frames[7])
        );

        // Fault latch must block subsequent writes before mutating memory.
        let blocked = exec_cmd(&state, &mut conn, &[b"SET", b"after_latch", b"nope"]);
        assert!(blocked.starts_with(b"-ERR AOF is in error state"));
        assert_eq!(state.engine.get(b"after_latch").unwrap(), None);

        // Clear fault and recover via BGREWRITEAOF.
        fail_flush.store(false, Ordering::SeqCst);
        let rw = exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]);
        assert!(rw.starts_with(b"+Background"));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"recovered", b"yes"]),
            b"+OK\r\n"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_concurrent_bgrewriteaof_between_append_and_finalize_and_old_writer_drop() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-e-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("e.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected fault".to_string());
            }
            Ok(())
        }));

        // Conn A appends SET k1 v1 into BufWriter, paused BEFORE finalize_batch_aof.
        let mut conn_a = ConnState::new(true);
        let mut reader_a = state.engine.reader();
        let mut out_a = Vec::new();
        state.handle_command(
            &[b"SET", b"k1", b"v1"],
            &mut conn_a,
            &mut reader_a,
            &mut out_a,
        );
        assert_eq!(out_a, b"+OK\r\n");

        // Trigger a fault on Conn B so aof_faulted latches while old BufWriter still holds bytes.
        fail_flush.store(true, Ordering::SeqCst);
        let mut conn_b = ConnState::new(true);
        let b_err = exec_cmd(&state, &mut conn_b, &[b"SET", b"k_err", b"v_err"]);
        assert!(b_err.starts_with(b"-ERR AOF append failed"));
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // Run BGREWRITEAOF (swaps to new file & drops old BufWriter) while
        // `fail_flush` stays armed so `conn_a` can ONLY succeed via the
        // `flushed_seq` advance performed by `rewrite_aof_inner`.
        state.rewrite_aof().unwrap();
        assert!(!state.aof_faulted.load(Ordering::Acquire));

        // Now Conn A finalizes: k1=v1 is already durably fsynced in the rewritten AOF,
        // so Conn A sees `aof_flushed_seq >= seq` (0 extra flushes even with
        // `fail_flush` armed) and safely keeps +OK.
        let flushes_after_rw = state.aof_flushes_total();
        state.finalize_batch_aof(&mut conn_a, &mut out_a);
        assert_eq!(out_a, b"+OK\r\n");
        assert_eq!(
            state.aof_flushes_total(),
            flushes_after_rw,
            "finalize after BGREWRITEAOF must not issue redundant flush for already-rewritten seq"
        );
        fail_flush.store(false, Ordering::SeqCst);

        // Verify the rewritten AOF file was NOT corrupted by old BufWriter::drop
        // and replays cleanly with k1=v1.
        let aof_bytes = std::fs::read(&aof_path).unwrap();
        let frames = parse_all_frames(&aof_bytes);
        assert!(
            !frames.is_empty(),
            "rewritten AOF must contain valid RESP frames"
        );
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(b"k1").unwrap().as_deref(),
            Some(b"v1".as_slice())
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_clean_shutdown_syncs_acked_data_when_faulted() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-i-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("shutdown-fault.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected ENOSPC".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        // 1. Acknowledge k_acked (flushed to OS page cache).
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"k_acked", b"good"]),
            b"+OK\r\n"
        );
        let len_after_acked = std::fs::metadata(&aof_path).unwrap().len();
        assert!(len_after_acked > 0);

        // 2. Fault on k_unacked (leaves bytes in BufWriter, latches aof_faulted).
        fail_flush.store(true, Ordering::SeqCst);
        let err_reply = exec_cmd(&state, &mut conn, &[b"SET", b"k_unacked", b"bad"]);
        assert!(err_reply.starts_with(b"-ERR AOF append failed"));
        assert_eq!(
            std::fs::metadata(&aof_path).unwrap().len(),
            len_after_acked,
            "failed flush must not have written k_unacked to disk"
        );

        // 3. Clean shutdown (`flush_aof`): returns Err(fault), does NOT flush
        //    k_unacked from BufWriter, but DOES call sync_data_only() on k_acked.
        let shutdown_res = state.flush_aof();
        assert!(shutdown_res.is_err());
        assert_eq!(
            std::fs::metadata(&aof_path).unwrap().len(),
            len_after_acked,
            "shutdown flush_aof while faulted must not flush post-fault BufWriter bytes"
        );

        // Leak/forget would avoid Drop; even after normal drop of state, verify
        // k_acked replays cleanly.
        let aof_before_drop = std::fs::read(&aof_path).unwrap();
        assert!(
            aof_before_drop.windows(7).any(|w| w == b"k_acked"),
            "k_acked must be present in AOF before drop"
        );
        assert!(
            !aof_before_drop.windows(9).any(|w| w == b"k_unacked"),
            "k_unacked must not be flushed by shutdown flush_aof"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_mid_batch_cap_rebased_offsets_on_second_half_fault() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-d-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("cap.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("second-half fault".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        // First half (1024 SETs) flushes cleanly.
        let mut keys1 = Vec::new();
        for i in 0..1024u32 {
            keys1.push(format!("c1:{i:04}").into_bytes());
        }
        let slices1: Vec<[&[u8]; 3]> = keys1
            .iter()
            .map(|k| [b"SET".as_slice(), k.as_slice(), b"v".as_slice()])
            .collect();
        let cmds1: Vec<&[&[u8]]> = slices1.iter().map(|c| c.as_slice()).collect();
        let raw1 = exec_batch(&state, &mut conn, &cmds1);
        let f1 = parse_all_frames(&raw1);
        assert_eq!(f1.len(), 1024);
        assert!(f1.iter().all(|f| f == b"+OK\r\n"));
        assert!(
            conn.pending_aof_replies.is_empty(),
            "pending_aof_replies must be cleared after first-half finalize"
        );

        // Second half (6 SETs) faults on flush: offsets must start at 0 cleanly
        // with no stale offsets from the first half.
        fail_flush.store(true, Ordering::SeqCst);
        let raw2 = exec_batch(
            &state,
            &mut conn,
            &[
                &[b"GET", b"c1:0000"],
                &[b"SET", b"c2:0", b"v"],
                &[b"SET", b"c2:1", b"v"],
                &[b"SET", b"c2:2", b"v"],
                &[b"SET", b"c2:3", b"v"],
                &[b"SET", b"c2:4", b"v"],
            ],
        );
        let f2 = parse_all_frames(&raw2);
        assert_eq!(f2.len(), 6);
        assert_eq!(f2[0], b"$1\r\nv\r\n");
        for (idx, frame) in f2[1..].iter().enumerate() {
            assert!(
                frame.starts_with(b"-ERR AOF append failed"),
                "second-half write {idx} not rewritten cleanly: {:?}",
                String::from_utf8_lossy(frame)
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_deferred_exec_with_save_rewrites_on_flush_fault() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-m3-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m3.aof");
        let snap_path = dir.join("m3.ekvs");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            snapshot_path: Some(snap_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(true));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected deferred-exec flush fault".to_string());
            }
            Ok(())
        }));

        // Deferred EXEC containing SAVE (so BGREWRITEAOF does not run):
        // flush failure MUST rewrite the entire EXEC array reply to -ERR.
        let mut conn = ConnState::new(true);
        let raw = exec_batch(
            &state,
            &mut conn,
            &[&[b"MULTI"], &[b"SET", b"dk", b"dv"], &[b"SAVE"], &[b"EXEC"]],
        );
        let frames = parse_all_frames(&raw);
        assert_eq!(frames.len(), 4);
        assert_eq!(frames[0], b"+OK\r\n");
        assert_eq!(frames[1], b"+QUEUED\r\n");
        assert_eq!(frames[2], b"+QUEUED\r\n");
        assert!(
            frames[3].starts_with(b"-ERR AOF append failed"),
            "deferred EXEC reply must be rewritten to -ERR on flush failure, got {:?}",
            String::from_utf8_lossy(&frames[3])
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_ordinary_mutating_commands_rewritten_on_fault() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-m4-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m4.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected m4 flush fault".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        // Seed keys for DEL and EXPIRE so both actually mutate.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"to_del", b"1"]),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"to_exp", b"1"]),
            b"+OK\r\n"
        );

        // Inject flush fault for a batch exercising every ordinary dispatch_direct_inner
        // mutating path: HSET, DEL, INCR, EXPIRE, ZADD, SETBIT, MSET.
        fail_flush.store(true, Ordering::SeqCst);
        let raw = exec_batch(
            &state,
            &mut conn,
            &[
                &[b"HSET", b"hk", b"f", b"v"],
                &[b"DEL", b"to_del"],
                &[b"INCR", b"ctr"],
                &[b"EXPIRE", b"to_exp", b"60"],
                &[b"ZADD", b"zk", b"1.5", b"m"],
                &[b"SETBIT", b"bk", b"7", b"1"],
                &[b"MSET", b"m1", b"v1", b"m2", b"v2"],
            ],
        );
        let frames = parse_all_frames(&raw);
        assert_eq!(frames.len(), 7, "reply count must match 7 commands");
        for (idx, frame) in frames.iter().enumerate() {
            assert!(
                frame.starts_with(b"-ERR AOF append failed"),
                "ordinary mutating command #{idx} must be rewritten to -ERR on flush fault, got {:?}",
                String::from_utf8_lossy(frame)
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_already_errored_tracked_reply_stays_verbatim_and_uncounted() {
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-m5-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m5.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush {
                return Err("injected m5 fault".to_string());
            }
            Ok(())
        }));

        // Simulate a command that appended AOF frames (so its seq_token is tracked
        // to ensure its frames flush) while replying with an existing error
        // (e.g. partial MSET -OOM): finalize_batch_aof must preserve the -OOM
        // text verbatim and must NOT increment metrics.errors_total.
        let mut conn = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        state.handle_command(&[b"SET", b"k_pre", b"v"], &mut conn, &mut reader, &mut out);
        assert_eq!(conn.pending_aof_replies.len(), 1);
        let seq_tok = conn.pending_aof_replies[0].seq_token;

        // Replace the reply slice with an existing -OOM error while keeping it tracked.
        out.clear();
        let oom_reply = b"-OOM command not allowed when used memory > 'maxmemory'.\r\n";
        out.extend_from_slice(oom_reply);
        conn.pending_aof_replies[0] = PendingAofReply {
            reply_start: 0,
            reply_end: out.len(),
            seq_token: seq_tok,
        };

        let errors_before = state.metrics.errors_total.load(Ordering::Relaxed);
        state.finalize_batch_aof(&mut conn, &mut out);
        assert_eq!(
            out.as_slice(),
            oom_reply.as_slice(),
            "already-errored tracked reply must stay verbatim on flush fault"
        );
        assert_eq!(
            state.metrics.errors_total.load(Ordering::Relaxed),
            errors_before,
            "already-errored tracked reply must not double-count metrics.errors_total"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_batch_flush_cross_conn_pre_latched_fault_and_everysec_dirty_sync() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicU64;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-m8-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m8.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let sync_calls = Arc::new(AtomicU64::new(0));
        let fail_flush_hook = Arc::clone(&fail_flush);
        let sync_calls_hook = Arc::clone(&sync_calls);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Sync {
                sync_calls_hook.fetch_add(1, Ordering::SeqCst);
            }
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected m8 fault".to_string());
            }
            Ok(())
        }));

        // 1. Verify EverySec `sync_aof_if_dirty()` still runs after `flush_to_page_cache`
        //    left `dirty = true`.
        let mut conn_ok = ConnState::new(true);
        assert_eq!(
            exec_cmd(&state, &mut conn_ok, &[b"SET", b"dirty_k", b"1"]),
            b"+OK\r\n"
        );
        let flushes_before_tick = state.aof_flushes_total();
        state.sync_aof_if_dirty();
        assert_eq!(
            sync_calls.load(Ordering::SeqCst),
            1,
            "EverySec sync_aof_if_dirty must run after write(2)-only batch flush"
        );
        assert_eq!(
            state.aof_flushes_total() - flushes_before_tick,
            1,
            "sync_if_dirty must observe dirty == true after flush_to_page_cache"
        );

        // 2. Mutant M8: Conn A appends SET a 1 (buffered, not finalized).
        //    Conn B appends SET b 2 and finalizes with Flush fault -> latches aof_faulted.
        //    Clear fault hook; Conn A then finalizes -> MUST get -ERR (never Ok!).
        let mut conn_a = ConnState::new(true);
        let mut reader_a = state.engine.reader();
        let mut out_a = Vec::new();
        state.handle_command(
            &[b"SET", b"a", b"1"],
            &mut conn_a,
            &mut reader_a,
            &mut out_a,
        );
        assert_eq!(out_a, b"+OK\r\n");

        fail_flush.store(true, Ordering::SeqCst);
        let mut conn_b = ConnState::new(true);
        let b_resp = exec_cmd(&state, &mut conn_b, &[b"SET", b"b", b"2"]);
        assert!(b_resp.starts_with(b"-ERR AOF append failed"));
        assert!(state.aof_faulted.load(Ordering::Acquire));

        fail_flush.store(false, Ordering::SeqCst);
        state.finalize_batch_aof(&mut conn_a, &mut out_a);
        assert!(
            out_a.starts_with(b"-ERR AOF append failed"),
            "Conn A finalizing after Conn B latched fault must receive -ERR, got {:?}",
            String::from_utf8_lossy(&out_a)
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
