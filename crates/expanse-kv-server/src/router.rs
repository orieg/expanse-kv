//! RESP2/RESP3 command router, per-connection state (`MULTI`/`EXEC`, `AUTH`,
//! `HELLO`), and AOF persistence integration (`docs/PRD.md` §4.2, §7 Phase 3).

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use expanse_kv_core::resp::{
    encode_array_header, encode_bulk_string, encode_integer, encode_null, encode_null_bulk,
    encode_simple_error, encode_simple_string,
};
use expanse_kv_engine::{
    Engine, EngineError, EngineReader, EvictionPolicy, KeyType, LexBound, ScoreBound, SetOptions,
};
use expanse_kv_persist::aof::{
    AofError, AofFile, FsyncPolicy, encode_aof_command, is_aof_mutating_command, replay_aof,
    rewrite_aof_atomic_and_open_file,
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

use crate::batch_telemetry;
use crate::config::ServerConfig;
use crate::cursor::{CursorNamespace, CursorTable, InputCursor, parse_input_cursor};
use crate::metrics::ServerMetrics;
use crate::persist_jobs::{BackgroundMode, PersistJobs};

mod background;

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
        let timer = batch_telemetry::WaitTimer::start();
        let guard = self.stripes[worker_stripe & (TX_GATE_STRIPES - 1)]
            .0
            .read()
            .expect("tx gate stripe poisoned");
        batch_telemetry::record_tx_gate_read_wait_ns(timer.elapsed_ns());
        guard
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
        let timer = batch_telemetry::WaitTimer::start();
        self.writers_waiting.0.fetch_add(1, Ordering::Relaxed);
        let exclusive = self
            .exclusive_lock
            .lock()
            .expect("tx exclusive lock poisoned");
        let mut guards = Vec::with_capacity(TX_GATE_STRIPES);
        for stripe in &self.stripes {
            guards.push(stripe.0.write().expect("tx gate stripe poisoned"));
        }
        batch_telemetry::record_tx_gate_write_wait_ns(timer.elapsed_ns());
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
/// to distinct keys under the global AOF locks.
///
/// Global deadlock-free lock hierarchy:
/// `tx_gate -> aof_key_locks[0..63] (ascending) -> io_mutex -> buf_mutex -> shard mutation_lock`.
///
/// Notes:
/// - `commit_aof_raw_ordered` acquires only `buf_mutex` (pure memory, zero
///   syscalls); under `FsyncPolicy::Always`, it releases `buf_mutex` before
///   calling `flush_aof_up_to(..., true)` which acquires `io_mutex -> buf_mutex`.
/// - `flush_aof_up_to`, `sync_aof_if_dirty`, `flush_aof`, and `rewrite_aof_inner`
///   always acquire `io_mutex` before `buf_mutex` and drop `buf_mutex` before
///   issuing `write(2)` or `sync_data()`.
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
        let timer = batch_telemetry::WaitTimer::start();
        let guard = self.stripes[idx].0.lock().expect("aof key stripe poisoned");
        batch_telemetry::record_aof_key_gate_wait_ns(timer.elapsed_ns());
        AofKeyGuard::Single { _guard: guard }
    }

    fn lock_multi(&self, keys: &[&[u8]]) -> AofKeyGuard<'_> {
        let mut idxs: Vec<usize> = keys.iter().map(|k| aof_key_stripe(k)).collect();
        idxs.sort_unstable();
        idxs.dedup();
        let timer = batch_telemetry::WaitTimer::start();
        if idxs.len() == 1 {
            let guard = self.stripes[idxs[0]]
                .0
                .lock()
                .expect("aof key stripe poisoned");
            batch_telemetry::record_aof_key_gate_wait_ns(timer.elapsed_ns());
            return AofKeyGuard::Single { _guard: guard };
        }
        let mut guards = Vec::with_capacity(idxs.len());
        for idx in idxs {
            guards.push(self.stripes[idx].0.lock().expect("aof key stripe poisoned"));
        }
        batch_telemetry::record_aof_key_gate_wait_ns(timer.elapsed_ns());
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
pub(crate) enum AofIoOp {
    Append,
    Flush,
    Sync,
    PostRename,
}

#[cfg(test)]
type AofIoFaultHook =
    std::sync::Arc<dyn Fn(AofIoOp, &std::path::Path, &[u8]) -> Result<(), String> + Send + Sync>;

#[cfg(test)]
type AofEvictAfterPeekHook = std::sync::Arc<dyn Fn(&[u8]) + Send + Sync>;

#[cfg(test)]
type AofBeforeSwapHook = std::sync::Arc<dyn Fn() + Send + Sync>;

const AOF_FAULTED_ERR: &[u8] = b"ERR AOF is in error state; run BGREWRITEAOF to recover";

/// Recorded span of one AOF-mutating command's reply inside a connection's
/// outbound `write_buf` so [`ServerState::finalize_batch_aof`] can rewrite any
/// un-flushed reply (`seq_token > flushed_seq`) to `-ERR` if the batch-end
/// page-cache flush fails (`#93`, `#84`, `#139`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingAofReply {
    /// Byte offset where this command's reply starts in `write_buf`.
    pub reply_start: usize,
    /// Byte offset where this command's reply ends in `write_buf`.
    pub reply_end: usize,
    /// Exclusive AOF sequence token (`seq + 1`) that must reach the OS page
    /// cache before this reply may leave the server.
    pub seq_token: u64,
}

/// Maximum keys per chunked `DEL` AOF frame emitted for eviction deletes so a
/// single RESP array never exceeds parser argument or frame size limits.
const EVICTION_DEL_CHUNK_MAX_KEYS: usize = 128;
const EVICTION_DEL_CHUNK_MAX_BYTES: usize = 64 * 1024;

/// Maximum victims evicted per concurrent eviction attempt under `tx_gate.read()`
/// before retrying the causing command.
const CONCURRENT_EVICT_MAX_VICTIMS_PER_ATTEMPT: usize = 4;

/// Maximum concurrent eviction attempts before falling back to exclusive
/// `dispatch_with_eviction_slow_path` (e.g. for large values or OOM).
const CONCURRENT_EVICT_MAX_ATTEMPTS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetOutcome {
    Mutated,
    NoOp,
    EvictionNeeded,
}

#[inline]
fn is_evicting_command(cmd: &[u8]) -> bool {
    matches!(
        cmd,
        b"SET"
            | b"MSET"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"HSET"
            | b"ZADD"
            | b"SETBIT"
    )
}

/// Encodes `keys` into one or more plain RESP `DEL k1 ... kN` commands bounded
/// by [`EVICTION_DEL_CHUNK_MAX_KEYS`] and [`EVICTION_DEL_CHUNK_MAX_BYTES`],
/// returning the number of `DEL` commands appended to `out`.
fn encode_eviction_dels(keys: &[Vec<u8>], out: &mut Vec<u8>) -> u64 {
    if keys.is_empty() {
        return 0;
    }
    let mut cmds = 0u64;
    let mut chunk: Vec<&[u8]> = Vec::with_capacity(EVICTION_DEL_CHUNK_MAX_KEYS + 1);
    chunk.push(b"DEL");
    let mut chunk_bytes = 0usize;

    for k in keys {
        if chunk.len() > 1
            && (chunk.len() > EVICTION_DEL_CHUNK_MAX_KEYS
                || chunk_bytes.saturating_add(k.len()) > EVICTION_DEL_CHUNK_MAX_BYTES)
        {
            encode_aof_command(&chunk, out);
            cmds += 1;
            chunk.truncate(1);
            chunk_bytes = 0;
        }
        chunk.push(k.as_slice());
        chunk_bytes = chunk_bytes.saturating_add(k.len());
    }
    if chunk.len() > 1 {
        encode_aof_command(&chunk, out);
        cmds += 1;
    }
    cmds
}

/// Encodes a single live key's current in-memory state (`SET`, `HSET`, `ZADD`,
/// `SETBIT`, plus optional `PEXPIREAT`) into `out` as plain RESP commands.
fn encode_key_state_for_aof(
    engine: &Engine,
    key: &[u8],
    now_ms: u64,
    out: &mut Vec<u8>,
) -> Result<u64, String> {
    let Some(ktype) = engine.key_type(key) else {
        return Ok(0);
    };
    let mut cmds = 0u64;
    let pttl = engine.pttl(key);
    match ktype {
        KeyType::String => {
            if let Some(val) = engine
                .get(key)
                .map_err(|e| format!("engine read error encoding key state: {e}"))?
            {
                encode_aof_command(&[b"SET", key, &val], out);
                cmds += 1;
            }
        }
        KeyType::Hash => {
            let mut hcur: Option<Vec<u8>> = None;
            loop {
                let hp = engine
                    .hscan(key, hcur.as_deref(), 256)
                    .map_err(|e| format!("engine hscan error encoding key state: {e}"))?;
                for (f, v) in hp.items {
                    encode_aof_command(&[b"HSET", key, &f, &v], out);
                    cmds += 1;
                }
                hcur = hp.next_cursor;
                if hcur.is_none() {
                    break;
                }
            }
        }
        KeyType::ZSet => {
            let items = engine
                .zrange_by_rank(key, 0, -1, false)
                .map_err(|e| format!("engine zrange error encoding key state: {e}"))?;
            for (m, s) in items {
                let s_str = format_score(s);
                encode_aof_command(&[b"ZADD", key, s_str.as_bytes(), &m], out);
                cmds += 1;
            }
        }
        KeyType::Bitmap => {
            let bits = engine
                .bitmap_set_offsets(key)
                .map_err(|e| format!("engine bitmap error encoding key state: {e}"))?;
            for off in bits {
                let off_s = off.to_string();
                encode_aof_command(&[b"SETBIT", key, off_s.as_bytes(), b"1"], out);
                cmds += 1;
            }
        }
    }
    if pttl > 0 && cmds > 0 {
        let exp_s = now_ms.saturating_add(pttl as u64).to_string();
        encode_aof_command(&[b"PEXPIREAT", key, exp_s.as_bytes()], out);
        cmds += 1;
    }
    Ok(cmds)
}

enum AofLogMode<'a> {
    None,
    Direct,
    InTx(&'a mut (Vec<u8>, u64)),
}

/// In-memory sequenced AOF staging buffer guarded by `buf_mutex` (`ServerState::aof`).
///
/// Pure memory, zero syscalls: workers append pre-encoded RESP frames into
/// `staging` in strict pre-visibility global sequence order without ever
/// executing `write(2)` or `sync_data()` while holding `buf_mutex` (Redesign D,
/// `#139` / `#84`).
pub struct AofBufferState {
    #[cfg(test)]
    path: PathBuf,
    staging: Vec<u8>,
    next_emit_seq: u64,
    pending: BTreeMap<u64, Option<(Vec<u8>, u64, bool)>>,
    waiter_results: BTreeMap<u64, Result<(), String>>,
    /// Latched error state set on the first AOF append, buffer-swap `write(2)`,
    /// short-write, or `sync_data()` failure so no subsequent command appends
    /// past a gap or partial frame. Cleared only after a successful
    /// `BGREWRITEAOF` atomically rewrites and reopens a clean AOF file.
    faulted: Option<String>,
    /// Number of threads currently blocked in `aof_cond.wait(...)` inside
    /// `commit_aof_raw_ordered` or `rewrite_aof_inner`. Guarded by `buf_mutex`
    /// so `notify_all()` is skipped when zero threads are waiting.
    waiters: usize,
}

impl AofBufferState {
    fn new(_path: PathBuf) -> Self {
        Self {
            #[cfg(test)]
            path: _path,
            staging: Vec::with_capacity(256 * 1024),
            next_emit_seq: 0,
            pending: BTreeMap::new(),
            waiter_results: BTreeMap::new(),
            faulted: None,
            waiters: 0,
        }
    }
}

/// Serialized AOF file I/O state guarded by `io_mutex` (`ServerState::aof_io`).
///
/// Holds the unbuffered [`AofFile`], the reusable `flush_buf` swapped with
/// `AofBufferState`'s staging buffer under a brief `buf_mutex` hold, and the exact
/// `flushed_seq` / `synced_seq` watermarks (mirrored atomically on
/// `ServerState` for atomic fast-path follower checks).
///
/// Design notes (`#139`):
/// - A follower blocking on `std::sync::Mutex` (`io_mutex`) stalls its
///   `current_thread` worker during another worker's `write(2)` (same blocking
///   model as prior `aof_mutex`).
/// - `sync_data()` stays under `io_mutex` in this first version.
/// - A short write after the swap leaves a partial frame handled by
///   incomplete-tail discard (`#95`) plus the latched fault (`#93`).
pub struct AofIoState {
    file: AofFile,
    flushed_seq: u64,
    synced_seq: u64,
    flush_buf: Vec<u8>,
}

impl AofIoState {
    fn new(file: AofFile) -> Self {
        Self {
            file,
            flushed_seq: 0,
            synced_seq: 0,
            flush_buf: Vec::with_capacity(256 * 1024),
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

    #[inline]
    fn token(&self) -> Option<u64> {
        self.seq.map(|s| s + 1)
    }

    fn commit(mut self, args: &[&[u8]], encode_buf: &mut Vec<u8>) -> Result<Option<u64>, String> {
        let Some(seq) = self.seq.take() else {
            return Ok(None);
        };
        self.state
            .commit_aof_ordered(seq, Some((args, encode_buf)))?;
        Ok(Some(seq + 1))
    }

    fn commit_raw(mut self, pre_encoded: &[u8], cmd_count: u64) -> Result<Option<u64>, String> {
        let Some(seq) = self.seq.take() else {
            return Ok(None);
        };
        self.state
            .commit_aof_raw_ordered(seq, Some((pre_encoded, cmd_count)), true)?;
        Ok(Some(seq + 1))
    }

    /// Appends `pre_encoded` in strict global sequence order without forcing an
    /// immediate `fdatasync` under [`FsyncPolicy::Always`].
    ///
    /// Used by concurrent eviction (`evict_concurrent_step`) so a victim `DEL`
    /// rides in the AOF staging buffer ahead of the causing write and shares
    /// the causing write's single `fdatasync` under `Always` (or batch-end
    /// `write(2)` under `EverySec`/`No`). If an append error occurs,
    /// `buf.faulted` is latched and `Err` is returned immediately.
    fn commit_raw_buffered(
        mut self,
        pre_encoded: &[u8],
        cmd_count: u64,
    ) -> Result<Option<u64>, String> {
        let Some(seq) = self.seq.take() else {
            return Ok(None);
        };
        self.state
            .commit_aof_raw_ordered(seq, Some((pre_encoded, cmd_count)), false)?;
        Ok(Some(seq + 1))
    }
}

impl Drop for AofSeqTicket<'_> {
    fn drop(&mut self) {
        if let Some(seq) = self.seq.take() {
            batch_telemetry::record_skipped_aof_ticket();
            // Note: under `FsyncPolicy::Always`, if a no-op command already
            // published `seq + 1` to `aof_stripe_last_seq` before skipping its
            // slot here, the first subsequent reader on that stripe will pay
            // one extra `fdatasync` until `aof_synced_seq` advances past it.
            let _skip = self.state.commit_aof_raw_ordered(seq, None, false);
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
    /// Optional in-memory sequenced AOF staging buffer (`buf_mutex`; zero syscalls).
    pub aof: Option<Mutex<AofBufferState>>,
    /// Optional serialized AOF file I/O state (`io_mutex`; `write(2)` / `sync_data()` / rewrite).
    pub aof_io: Option<Mutex<AofIoState>>,
    /// Condition variable waking ordered AOF waiters once their sequence slot
    /// has been emitted into `AofBufferState::staging`.
    pub aof_cond: Condvar,
    /// Monotonic pre-visibility sequence counter for ordered AOF emission.
    pub aof_next_seq: AtomicU64,
    /// Exclusive sequence watermark already written to the OS page cache
    /// (`Release` after `write(2)` succeeds, `Acquire` on atomic follower fast path).
    pub aof_flushed_seq: AtomicU64,
    /// Exclusive sequence watermark already `sync_data()`-durable on disk
    /// (`Release` after `sync_data()` succeeds, `Acquire` on `Always` follower fast path).
    pub aof_synced_seq: AtomicU64,
    /// Fast-path mirror of `AofBufferState::faulted.is_some()`, updated under
    /// `buf_mutex` (`Release`) and checked before mutating commands (`Acquire`)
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
    /// Per-stripe latest AOF sequence token (`seq + 1`, 1-based; `0` = never
    /// written), stored with `Ordering::Release` under `aof_key_gate` (or
    /// `tx_gate.write()`) *before* engine mutation.
    ///
    /// Memory-ordering contract:
    /// - Writer: `aof_stripe_last_seq[s].fetch_max(token, Release)` happens
    ///   before engine shard mutation (`expanse-trie` / slab publication under
    ///   the shard writer mutex with `Release` semantics).
    /// - Reader: engine read (`expanse-trie` optimistic `Acquire` version
    ///   validation or shard lock) happens before
    ///   `aof_stripe_last_seq[s].load(Acquire)`.
    ///
    /// By Release-Acquire transitivity through engine/slab publication, any
    /// reader observing a mutation's value is guaranteed to load `dep >= token`
    /// for that mutation's stripe.
    aof_stripe_last_seq: [CachePadded<AtomicU64>; AOF_KEY_STRIPES],
    /// Bounded server-wide cursor table mapping numeric `u64` (`< 2^63`) wire
    /// IDs to ordered key bookmarks for `SCAN` and `HSCAN`. Leaf lock: never
    /// acquired while holding `aof` or `aof_key_gate`, and never held across
    /// engine calls.
    pub cursors: Mutex<CursorTable>,
    /// Number of times a live command evicted victims on the concurrent
    /// `tx_gate.read()` path (Option D lock-striped eviction).
    pub aof_eviction_concurrent_total: AtomicU64,
    /// Number of times a live command entered the exclusive eviction-logging
    /// slow path (fallback for large values, `MSET`, or OOM).
    pub aof_eviction_slow_path_total: AtomicU64,
    /// Background persistence job state for `BGSAVE` / `BGREWRITEAOF`
    /// (overlap rejection, last status, `INFO persistence` fields; #145).
    pub persist_jobs: Arc<PersistJobs>,
    /// Execution strategy for `BGSAVE` (`--bgsave-mode`).
    pub bgsave_mode: BackgroundMode,
    /// Execution strategy for `BGREWRITEAOF` (`--bgrewriteaof-mode`).
    pub bgrewriteaof_mode: BackgroundMode,
    /// Weak handle to the `Arc` that shares this state, installed by
    /// [`ServerState::install_shared_handle`]. A background `BGREWRITEAOF`
    /// needs it to finalize on its worker thread; without it that command
    /// runs synchronously.
    shared_self: OnceLock<Weak<ServerState>>,
    /// Test-only deterministic hook invoked immediately after
    /// `AofSeqTicket::acquire` and before engine mutation to test per-key
    /// `AofKeyGate` serialization against sequence-inversion races.
    #[cfg(test)]
    aof_pre_apply_hook: Option<AofPreAppendHook>,
    /// Test-only deterministic hook invoked immediately before `append_aof`
    /// to test apply-order vs AOF-append-order races.
    #[cfg(test)]
    aof_pre_append_hook: Option<AofPreAppendHook>,
    /// Test-only deterministic hook invoked in `evict_concurrent_step`
    /// between `peek_eviction_candidate` and `delete_victim_if_unchanged` to
    /// inject stale-pick and stripe-ordering races (`GET`, `SET`, `PERSIST`).
    #[cfg(test)]
    aof_evict_after_peek_hook: Option<AofEvictAfterPeekHook>,
    /// Test-only deterministic hook invoked in `evict_concurrent_step`
    /// immediately after `delete_victim_if_unchanged` returns `true` and
    /// before `commit_raw_buffered` to verify `tx_gate.read()` isolation
    /// against `BGREWRITEAOF`, `MULTI`/`EXEC`, and `MSET`.
    #[cfg(test)]
    aof_evict_after_delete_hook: Option<AofEvictAfterPeekHook>,
    /// Test-only fault injector invoked around AOF append and fsync operations
    /// to deterministically test AOF error latching and `BGREWRITEAOF` recovery.
    #[cfg(test)]
    pub(crate) aof_io_fault_hook: Option<AofIoFaultHook>,
    /// Test-only counter of `aof_cond.notify_all()` calls fired from
    /// `commit_aof_raw_ordered` (asserted zero on uncontended commits).
    #[cfg(test)]
    aof_notify_all_count: AtomicU64,
    /// Test-only hook invoked inside `flush_aof_up_to` after acquiring
    /// `io_mutex` and before swapping `buf_mutex` to deterministically test
    /// leader-follower group commit.
    #[cfg(test)]
    aof_before_swap_hook: Option<AofBeforeSwapHook>,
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
            engine: Engine::with_routing(config.engine, config.shard_routing),
            metrics: ServerMetrics::default(),
            requirepass: None,
            aof: None,
            aof_io: None,
            aof_cond: Condvar::new(),
            aof_next_seq: AtomicU64::new(0),
            aof_flushed_seq: AtomicU64::new(0),
            aof_synced_seq: AtomicU64::new(0),
            aof_faulted: AtomicBool::new(false),
            aof_fsync: config.fsync_policy,
            snapshot_path: None,
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            aof_stripe_last_seq: std::array::from_fn(|_| CachePadded(AtomicU64::new(0))),
            cursors: Mutex::new(CursorTable::new()),
            aof_eviction_concurrent_total: AtomicU64::new(0),
            aof_eviction_slow_path_total: AtomicU64::new(0),
            persist_jobs: PersistJobs::new(),
            bgsave_mode: config.bgsave_mode,
            bgrewriteaof_mode: config.bgrewriteaof_mode,
            shared_self: OnceLock::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
            #[cfg(test)]
            aof_evict_after_peek_hook: None,
            #[cfg(test)]
            aof_evict_after_delete_hook: None,
            #[cfg(test)]
            aof_io_fault_hook: None,
            #[cfg(test)]
            aof_notify_all_count: AtomicU64::new(0),
            #[cfg(test)]
            aof_before_swap_hook: None,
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

        let aof_pair = match &config.aof_path {
            Some(path) => {
                let mut replay_evicted: Vec<Vec<u8>> = Vec::new();
                if path.exists() {
                    let track_evictions = config.engine.max_memory > 0
                        && config.engine.eviction_policy != EvictionPolicy::NoEviction;
                    if track_evictions {
                        temp.engine.enable_eviction_tracking();
                    }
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
                    if track_evictions {
                        replay_evicted = temp.engine.take_tracked_evictions();
                    }
                    if state_errors > 0
                        && let Some((first_idx, first_msg)) = first_state_err
                    {
                        eprintln!(
                            "WARNING: AOF replay of `{}` skipped {state_errors} state-dependent command error(s) (e.g. after unlogged maxmemory eviction); first at command #{first_idx}: {first_msg}",
                            path.display()
                        );
                    }
                }
                let mut aof_file = AofFile::open(path, config.fsync_policy)
                    .map_err(|e| format!("failed to open AOF `{}`: {e}", path.display()))?;

                // Close the two-restart replay gap: if replaying an older log
                // triggered in-memory evictions, reconcile the AOF on disk
                // (and fsync) before accepting any client connections.
                if !replay_evicted.is_empty() {
                    let mut seen = HashSet::with_capacity(replay_evicted.len());
                    let mut absent = Vec::new();
                    let mut rebuilt = Vec::new();
                    for k in replay_evicted {
                        if seen.insert(k.clone()) {
                            if temp.engine.key_type(&k).is_none() {
                                absent.push(k);
                            } else {
                                rebuilt.push(k);
                            }
                        }
                    }
                    let mut reconcile_buf = Vec::new();
                    let _reconcile_del_cmds = encode_eviction_dels(&absent, &mut reconcile_buf);
                    let now_ms = temp.engine.now_ms();
                    for k in &rebuilt {
                        // A key evicted mid-replay and partially rebuilt by
                        // later records still has its pre-eviction fields in
                        // the log; emit an atomic MULTI { DEL k; <live state> }
                        // EXEC so a subsequent restart reproduces exact live
                        // state without reviving stale fields.
                        let mut key_state = Vec::new();
                        let state_cmds =
                            encode_key_state_for_aof(&temp.engine, k, now_ms, &mut key_state)?;
                        encode_aof_command(&[b"MULTI"], &mut reconcile_buf);
                        encode_aof_command(&[b"DEL", k.as_slice()], &mut reconcile_buf);
                        if state_cmds > 0 {
                            reconcile_buf.extend_from_slice(&key_state);
                        }
                        encode_aof_command(&[b"EXEC"], &mut reconcile_buf);
                    }
                    if !reconcile_buf.is_empty() {
                        aof_file
                            .write_all_to_page_cache(&reconcile_buf)
                            .and_then(|()| aof_file.sync_all())
                            .map_err(|e| {
                                format!(
                                    "failed to persist replay eviction reconciliation to AOF `{}`: {e}",
                                    path.display()
                                )
                            })?;
                    }
                }

                // Enable deferred eviction logging for live serving when AOF
                // is active (leaving AOF-off servers on the unchanged inline
                // eviction path with zero extra overhead).
                temp.engine.set_defer_eviction(true);
                Some((
                    Mutex::new(AofBufferState::new(path.clone())),
                    Mutex::new(AofIoState::new(aof_file)),
                ))
            }
            None => None,
        };
        let (aof, aof_io) = match aof_pair {
            Some((buf_m, io_m)) => (Some(buf_m), Some(io_m)),
            None => (None, None),
        };

        Ok(Self {
            engine: temp.engine,
            metrics: ServerMetrics::default(),
            requirepass: config.requirepass.as_ref().map(|s| s.as_bytes().to_vec()),
            aof,
            aof_io,
            aof_cond: Condvar::new(),
            aof_next_seq: AtomicU64::new(0),
            aof_flushed_seq: AtomicU64::new(0),
            aof_synced_seq: AtomicU64::new(0),
            aof_faulted: AtomicBool::new(false),
            aof_fsync: config.fsync_policy,
            snapshot_path: config.snapshot_path.clone(),
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            aof_stripe_last_seq: std::array::from_fn(|_| CachePadded(AtomicU64::new(0))),
            cursors: Mutex::new(CursorTable::new()),
            aof_eviction_concurrent_total: AtomicU64::new(0),
            aof_eviction_slow_path_total: AtomicU64::new(0),
            persist_jobs: PersistJobs::new(),
            bgsave_mode: config.bgsave_mode,
            bgrewriteaof_mode: config.bgrewriteaof_mode,
            shared_self: OnceLock::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
            #[cfg(test)]
            aof_evict_after_peek_hook: None,
            #[cfg(test)]
            aof_evict_after_delete_hook: None,
            #[cfg(test)]
            aof_io_fault_hook: None,
            #[cfg(test)]
            aof_notify_all_count: AtomicU64::new(0),
            #[cfg(test)]
            aof_before_swap_hook: None,
        })
    }

    /// Periodically flushes (and under `FsyncPolicy::EverySec`, fsyncs)
    /// buffered AOF writes.
    ///
    /// - Under `FsyncPolicy::EverySec`: swaps any pending staging bytes into
    ///   the OS page cache and calls `sync_data()` under `io_mutex` when
    ///   `dirty` is set (p99 is reported on every cell so its cost is visible).
    /// - Under `FsyncPolicy::No`: swaps and writes buffered staging bytes to
    ///   the OS page cache (`write(2)` only, no `sync_data()`) when non-empty,
    ///   leaving `dirty` unchanged and advancing `flushed_seq`.
    /// - Under `FsyncPolicy::Always`: no-op (writes already flush and fsync
    ///   before replying).
    ///
    /// Latches the AOF fault state on I/O error so no subsequent writes append
    /// past a failed flush or sync.
    pub fn sync_aof_if_dirty(&self) {
        if self.aof_faulted.load(Ordering::Acquire) {
            return;
        }
        let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) else {
            return;
        };
        match self.aof_fsync {
            FsyncPolicy::EverySec => {
                let Ok(mut io) = io_mutex.lock() else {
                    self.latch_aof_fault(buf_mutex, "ERR AOF I/O mutex poisoned".to_string());
                    return;
                };
                if let Err(msg) = self.swap_and_write_under_io(&mut io, buf_mutex, 0) {
                    self.latch_aof_fault(buf_mutex, msg);
                    return;
                }
                if !io.file.is_dirty() {
                    return;
                }
                #[cfg(test)]
                let injected = if let Some(ref hook) = self.aof_io_fault_hook {
                    hook(AofIoOp::Sync, io.file.path(), &[])
                        .map_err(|e| format!("ERR AOF sync failed: {e}"))
                } else {
                    Ok(())
                };
                #[cfg(not(test))]
                let injected: Result<(), String> = Ok(());

                let res = injected.and_then(|()| {
                    io.file
                        .sync_data_if_dirty()
                        .map_err(|e| format!("ERR AOF sync failed: {e}"))
                });
                match res {
                    Ok(()) => {
                        io.synced_seq = io.flushed_seq;
                        self.aof_synced_seq.store(io.synced_seq, Ordering::Release);
                    }
                    Err(msg) => {
                        self.latch_aof_fault(buf_mutex, msg);
                    }
                }
            }
            FsyncPolicy::No => {
                let Ok(mut io) = io_mutex.lock() else {
                    self.latch_aof_fault(buf_mutex, "ERR AOF I/O mutex poisoned".to_string());
                    return;
                };
                if let Err(msg) = self.swap_and_write_under_io(&mut io, buf_mutex, 0) {
                    self.latch_aof_fault(buf_mutex, msg);
                }
            }
            FsyncPolicy::Always => {}
        }
    }

    fn latch_aof_fault(&self, buf_mutex: &Mutex<AofBufferState>, msg: String) {
        if let Ok(mut buf) = buf_mutex.lock() {
            if buf.faulted.is_none() {
                buf.faulted = Some(msg);
            }
            if buf.waiters > 0 {
                self.aof_cond.notify_all();
            }
        }
        self.aof_faulted.store(true, Ordering::Release);
    }

    /// Swaps `buf.staging` into `io.flush_buf` under a brief `buf_mutex` hold,
    /// releases `buf_mutex`, and writes `io.flush_buf` to the OS page cache
    /// (`write(2)`) while holding only `io_mutex`.
    ///
    /// When `min_emit_seq > 0`, waits on `aof_cond` until `buf.next_emit_seq >=
    /// min_emit_seq` (or a fault latches) before swapping, ensuring that any
    /// pre-visibility ticket already observable in the engine has been staged
    /// into `buf.staging` before `write(2)` runs.
    ///
    /// Lock order: caller holds `io_mutex`; acquires and drops `buf_mutex`
    /// before performing any I/O. Advances `io.flushed_seq` and
    /// `self.aof_flushed_seq` only after `write_all_to_page_cache` succeeds.
    fn swap_and_write_under_io(
        &self,
        io: &mut AofIoState,
        buf_mutex: &Mutex<AofBufferState>,
        min_emit_seq: u64,
    ) -> Result<(), String> {
        io.flush_buf.clear();
        let snap_seq = {
            let buf_timer = batch_telemetry::WaitTimer::start();
            let mut buf = buf_mutex
                .lock()
                .map_err(|_| "ERR AOF buffer mutex poisoned".to_string())?;
            batch_telemetry::record_buf_mutex_wait_ns(buf_timer.elapsed_ns());
            while buf.faulted.is_none() && buf.next_emit_seq < min_emit_seq {
                buf.waiters += 1;
                let cond_timer = batch_telemetry::WaitTimer::start();
                let wait_res = self.aof_cond.wait(buf);
                batch_telemetry::record_aof_cond_wait_ns(cond_timer.elapsed_ns());
                match wait_res {
                    Ok(mut g) => {
                        g.waiters = g.waiters.saturating_sub(1);
                        buf = g;
                    }
                    Err(_) => return Err("ERR AOF buffer mutex poisoned".to_string()),
                }
            }
            if let Some(ref fault) = buf.faulted {
                return Err(fault.clone());
            }
            let snap_seq = buf.next_emit_seq;
            if !buf.staging.is_empty() {
                std::mem::swap(&mut buf.staging, &mut io.flush_buf);
            }
            snap_seq
        };

        if !io.flush_buf.is_empty() {
            #[cfg(test)]
            let injected = if let Some(ref hook) = self.aof_io_fault_hook {
                hook(AofIoOp::Flush, io.file.path(), &io.flush_buf)
                    .map_err(|e| format!("ERR AOF flush failed: {e}"))
            } else {
                Ok(())
            };
            #[cfg(not(test))]
            let injected: Result<(), String> = Ok(());

            let res = injected.and_then(|()| {
                io.file
                    .write_all_to_page_cache(&io.flush_buf)
                    .map_err(|e| format!("ERR AOF flush failed: {e}"))
            });
            io.flush_buf.clear();
            res?;
        }

        if snap_seq > io.flushed_seq {
            io.flushed_seq = snap_seq;
            self.aof_flushed_seq.store(snap_seq, Ordering::Release);
        }
        Ok(())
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
    /// Always synchronous and always inside the `BGREWRITEAOF` job slot, so it
    /// never overlaps a background rewrite.
    ///
    /// # Errors
    /// Returns an error string if AOF is not enabled, if an AOF rewrite job is
    /// already in progress (`ERR Background append only file rewriting already
    /// in progress`), or if the rewrite fails.
    pub fn rewrite_aof(&self) -> Result<(), String> {
        self.run_bgrewriteaof_sync(false)
    }

    fn rewrite_aof_inner(&self, in_tx: bool) -> Result<(), String> {
        let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) else {
            return Err("ERR AOF not configured (--aof)".to_string());
        };
        // Hold exclusive tx_gate (unless already held by EXEC) so concurrent
        // writes cannot race between scan and reopen.
        let _tx_guard = if !in_tx {
            Some(self.tx_gate.write())
        } else {
            None
        };
        // Drain any in-flight AOF sequence tickets that already released
        // `tx_gate` before committing (e.g. the eviction slow path) so they
        // finish emitting before we acquire `io_mutex -> buf_mutex` and swap
        // the underlying AOF file.
        {
            let mut buf = match buf_mutex.lock() {
                Ok(g) => g,
                Err(_) => {
                    self.aof_faulted.store(true, Ordering::Release);
                    return Err("ERR AOF buffer mutex poisoned".to_string());
                }
            };
            while buf.next_emit_seq < self.aof_next_seq.load(Ordering::Acquire) {
                buf.waiters += 1;
                let wait_res = self.aof_cond.wait(buf);
                match wait_res {
                    Ok(mut g) => {
                        g.waiters = g.waiters.saturating_sub(1);
                        buf = g;
                    }
                    Err(_) => {
                        self.aof_faulted.store(true, Ordering::Release);
                        return Err("ERR AOF buffer mutex poisoned".to_string());
                    }
                }
            }
        }
        // Acquire `io_mutex` then `buf_mutex` in strict lock order so no
        // in-flight buffer-swap `write(2)` can race with the file replacement.
        let mut io = match io_mutex.lock() {
            Ok(g) => g,
            Err(_) => {
                let msg = "ERR AOF I/O mutex poisoned".to_string();
                self.latch_aof_fault(buf_mutex, msg.clone());
                return Err(msg);
            }
        };
        let mut buf = match buf_mutex.lock() {
            Ok(g) => g,
            Err(_) => {
                self.aof_faulted.store(true, Ordering::Release);
                return Err("ERR AOF buffer mutex poisoned".to_string());
            }
        };

        let target_path = io.file.path().to_path_buf();
        let now_ms = self.engine.now_ms();
        let (_written, new_file) =
            rewrite_aof_atomic_and_open_file(&target_path, self.aof_fsync, |sink| {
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

        // Install the pre-opened replacement file immediately after rename so
        // `io.file` never stays attached to the unlinked old inode, and clear
        // any stale un-flushed staging bytes superseded by the full live scan.
        io.file = new_file;
        buf.staging.clear();
        io.flush_buf.clear();

        // Fsync the parent directory so the atomic rename is durable across
        // power loss; any post-rename error latches the AOF fault state so
        // subsequent writes never succeed on an unverified log.
        if let Err(e) = sync_parent_dir(&target_path) {
            let msg = format!("ERR AOF rewrite parent-dir sync failed: {e}");
            buf.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }
        #[cfg(test)]
        if let Some(ref hook) = self.aof_io_fault_hook
            && let Err(e) = hook(AofIoOp::PostRename, &target_path, &[])
        {
            let msg = format!("ERR AOF rewrite finalization failed: {e}");
            buf.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }

        // AOF now contains a fresh, complete snapshot of live in-memory state;
        // clear any latched AOF error state and advance flushed/synced
        // watermarks so subsequent writes resume cleanly.
        buf.faulted = None;
        self.aof_faulted.store(false, Ordering::Release);
        io.flushed_seq = buf.next_emit_seq;
        io.synced_seq = buf.next_emit_seq;
        self.aof_flushed_seq
            .store(io.flushed_seq, Ordering::Release);
        self.aof_synced_seq.store(io.synced_seq, Ordering::Release);
        Ok(())
    }

    /// Flushes and fsyncs the AOF file during graceful shutdown.
    ///
    /// # Errors
    /// Returns an error string if the AOF is in a latched error state or if
    /// flushing or fsyncing fails.
    pub fn flush_aof(&self) -> Result<(), String> {
        if let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) {
            let mut io = match io_mutex.lock() {
                Ok(g) => g,
                Err(_) => {
                    let msg = "AOF I/O mutex poisoned".to_string();
                    self.latch_aof_fault(buf_mutex, msg.clone());
                    return Err(msg);
                }
            };
            if let Err(msg) = self.swap_and_write_under_io(&mut io, buf_mutex, 0) {
                self.latch_aof_fault(buf_mutex, msg.clone());
                return Err(msg);
            }
            if let Err(e) = io.file.sync_all() {
                let msg = format!("AOF flush failed: {e}");
                self.latch_aof_fault(buf_mutex, msg.clone());
                return Err(msg);
            }
            io.synced_seq = io.flushed_seq;
            self.aof_synced_seq.store(io.synced_seq, Ordering::Release);
        }
        Ok(())
    }

    #[inline]
    fn record_stripe_seq(&self, stripe: usize, token: u64) {
        self.aof_stripe_last_seq[stripe]
            .0
            .fetch_max(token, Ordering::Release);
    }

    #[inline]
    fn record_key_stripe_seq(&self, key: &[u8], token: u64) {
        self.record_stripe_seq(aof_key_stripe(key), token);
    }

    fn record_all_stripes_seq(&self, token: u64) {
        for slot in &self.aof_stripe_last_seq {
            slot.0.fetch_max(token, Ordering::Release);
        }
    }

    fn record_stripes_for_mutating_cmd(&self, cmd: &[u8], args: &[&[u8]], token: u64) {
        match cmd {
            b"FLUSHDB" | b"FLUSHALL" => self.record_all_stripes_seq(token),
            b"MSET" => {
                for pair in args[1..].chunks(2) {
                    if let Some(k) = pair.first() {
                        self.record_key_stripe_seq(k, token);
                    }
                }
            }
            b"DEL" | b"UNLINK" => {
                for k in &args[1..] {
                    self.record_key_stripe_seq(k, token);
                }
            }
            _ => {
                if let Some(k) = args.get(1) {
                    self.record_key_stripe_seq(k, token);
                }
            }
        }
    }

    #[inline]
    fn aof_visibility_watermark(&self) -> u64 {
        if self.aof_fsync == FsyncPolicy::Always {
            self.aof_synced_seq.load(Ordering::Acquire)
        } else {
            self.aof_flushed_seq.load(Ordering::Acquire)
        }
    }

    /// Computes the per-command AOF visibility dependency (`seq + 1` token, or
    /// `0` for non-key commands) after a read or no-op command executes.
    fn read_aof_dep_for_command(&self, cmd: &[u8], args: &[&[u8]]) -> u64 {
        match cmd {
            b"PING" | b"ECHO" | b"QUIT" | b"AUTH" | b"HELLO" | b"CLIENT" | b"SAVE" | b"BGSAVE"
            | b"BGREWRITEAOF" | b"COMMAND" | b"MULTI" | b"DISCARD" => 0,
            b"MEMORY" => {
                if args.len() >= 3 && args[1].eq_ignore_ascii_case(b"USAGE") {
                    self.aof_stripe_last_seq[aof_key_stripe(args[2])]
                        .0
                        .load(Ordering::Acquire)
                } else {
                    0
                }
            }
            b"DBSIZE" | b"SCAN" | b"KEYS" => self.aof_next_seq.load(Ordering::Acquire),
            // INFO exposes db0:keys= and used_memory when healthy, so flush
            // staged writes before replying. Once aof_faulted is latched, INFO
            // omits keyspace/memory counts and reports aof_faulted:1 with dep 0
            // so operators can still diagnose the fault.
            b"INFO" => {
                if self.aof_faulted.load(Ordering::Acquire) {
                    0
                } else {
                    self.aof_next_seq.load(Ordering::Acquire)
                }
            }
            b"MGET" | b"EXISTS" | b"DEL" | b"UNLINK" => args[1..]
                .iter()
                .map(|k| {
                    self.aof_stripe_last_seq[aof_key_stripe(k)]
                        .0
                        .load(Ordering::Acquire)
                })
                .max()
                .unwrap_or(0),
            b"MSET" => args[1..]
                .chunks(2)
                .filter_map(|p| p.first())
                .map(|k| {
                    self.aof_stripe_last_seq[aof_key_stripe(k)]
                        .0
                        .load(Ordering::Acquire)
                })
                .max()
                .unwrap_or(0),
            _ => args.get(1).map_or(0, |k| {
                self.aof_stripe_last_seq[aof_key_stripe(k)]
                    .0
                    .load(Ordering::Acquire)
            }),
        }
    }

    /// Records a read/no-op reply's AOF visibility dependency only when `dep`
    /// exceeds the already-flushed (or under `Always`, already-synced) watermark.
    ///
    /// Replies with `dep == 0` or `dep <= watermark` require no entry in
    /// `pending_aof_replies`: they stay zero-overhead on the fast path, do not
    /// count against `AOF_BATCH_FLUSH_MAX_PENDING`, and remain available after
    /// an AOF fault on unrelated stripes.
    #[inline]
    fn record_read_aof_dep(
        &self,
        conn: &mut ConnState,
        dep: u64,
        reply_start: usize,
        reply_end: usize,
    ) {
        if self.aof.is_none() || dep == 0 || reply_end <= reply_start {
            return;
        }
        if self.aof_visibility_watermark() >= dep {
            return;
        }
        conn.pending_aof_replies.push(PendingAofReply {
            reply_start,
            reply_end,
            seq_token: dep,
        });
    }

    /// Records a single-key read reply's per-stripe AOF visibility dependency
    /// (called by `server.rs` fast `GET` and `router.rs` `GET`/`SET` no-op paths).
    #[inline]
    pub fn record_key_read_aof_dep(
        &self,
        conn: &mut ConnState,
        key: &[u8],
        reply_start: usize,
        reply_end: usize,
    ) {
        if self.aof.is_none() || reply_end <= reply_start {
            return;
        }
        let dep = self.aof_stripe_last_seq[aof_key_stripe(key)]
            .0
            .load(Ordering::Acquire);
        self.record_read_aof_dep(conn, dep, reply_start, reply_end);
    }

    /// Leader-follower buffer-swap flush ensuring all AOF bytes with sequence
    /// `< target_seq` have reached the OS page cache (`sync_data = false`) or
    /// durable storage (`sync_data = true`, used under `FsyncPolicy::Always`).
    ///
    /// - Atomic fast path (without taking the mutex): returns `Ok(())` immediately if `!aof_faulted`
    ///   and the atomic watermark (`aof_flushed_seq` / `aof_synced_seq`) is
    ///   already `>= target_seq`.
    /// - Slow path (leader-follower group commit): acquires `io_mutex`; if a
    ///   prior leader already advanced `flushed_seq` (and `synced_seq` when
    ///   `sync_data` is true) to `>= target_seq`, skips `write(2)` and returns
    ///   immediately. Otherwise swaps `buf.staging` under a brief `buf_mutex`
    ///   hold, releases `buf_mutex`, and executes `write(2)` (and `sync_data()`
    ///   when requested) holding only `io_mutex`.
    fn flush_aof_up_to(&self, target_seq: u64, sync_data: bool) -> Result<(), (String, u64)> {
        let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) else {
            return Ok(());
        };
        if !self.aof_faulted.load(Ordering::Acquire) {
            let watermark = if sync_data {
                self.aof_synced_seq.load(Ordering::Acquire)
            } else {
                self.aof_flushed_seq.load(Ordering::Acquire)
            };
            if watermark >= target_seq {
                return Ok(());
            }
        }

        let io_timer = batch_telemetry::WaitTimer::start();
        let mut io = match io_mutex.lock() {
            Ok(g) => g,
            Err(_) => {
                let msg = "ERR AOF I/O mutex poisoned".to_string();
                let watermark = if sync_data {
                    self.aof_synced_seq.load(Ordering::Acquire)
                } else {
                    self.aof_flushed_seq.load(Ordering::Acquire)
                };
                self.latch_aof_fault(buf_mutex, msg.clone());
                return Err((msg, watermark));
            }
        };
        batch_telemetry::record_io_mutex_wait_ns(io_timer.elapsed_ns());

        let already_covered = if sync_data {
            io.synced_seq >= target_seq
        } else {
            io.flushed_seq >= target_seq
        };
        if already_covered && !self.aof_faulted.load(Ordering::Acquire) {
            return Ok(());
        }

        #[cfg(test)]
        if let Some(ref hook) = self.aof_before_swap_hook {
            hook();
        }

        if let Err(msg) = self.swap_and_write_under_io(&mut io, buf_mutex, target_seq) {
            let watermark_before = if sync_data {
                io.synced_seq
            } else {
                io.flushed_seq
            };
            self.latch_aof_fault(buf_mutex, msg.clone());
            return Err((msg, watermark_before));
        }

        if sync_data && io.synced_seq < io.flushed_seq {
            #[cfg(test)]
            let injected = if let Some(ref hook) = self.aof_io_fault_hook {
                hook(AofIoOp::Sync, io.file.path(), &[])
                    .map_err(|e| format!("ERR AOF append failed: {e}"))
            } else {
                Ok(())
            };
            #[cfg(not(test))]
            let injected: Result<(), String> = Ok(());

            let res = injected.and_then(|()| {
                io.file
                    .sync_data()
                    .map_err(|e| format!("ERR AOF append failed: {e}"))
            });
            match res {
                Ok(()) => {
                    io.synced_seq = io.flushed_seq;
                    self.aof_synced_seq.store(io.synced_seq, Ordering::Release);
                }
                Err(msg) => {
                    let synced_before = io.synced_seq;
                    self.latch_aof_fault(buf_mutex, msg.clone());
                    return Err((msg, synced_before));
                }
            }
        }

        Ok(())
    }

    /// Flushes (and under `FsyncPolicy::Always`, syncs) all AOF records
    /// depended on by this batch's replies before any reply bytes in
    /// `write_buf` leave the server (both TCP and TLS paths).
    ///
    /// Every reply that depends on an unflushed (or under `Always`, unsynced)
    /// write carries its exact `(reply_start, reply_end, seq_token)` in
    /// `conn.pending_aof_replies`. Replies with `dep == 0` or
    /// `dep <= watermark` are not pushed, so already-flushed reads take a
    /// zero-lock fast path and remain available after an AOF fault on
    /// unrelated stripes (`#93`, `#84`, `#139`).
    pub fn finalize_batch_aof(&self, conn: &mut ConnState, write_buf: &mut Vec<u8>) {
        if self.aof.is_none() || conn.pending_aof_replies.is_empty() {
            conn.pending_aof_replies.clear();
            return;
        }

        let max_seq = conn
            .pending_aof_replies
            .iter()
            .map(|r| r.seq_token)
            .max()
            .unwrap_or(0);
        let sync_data = self.aof_fsync == FsyncPolicy::Always;

        if let Err((err_msg, watermark)) = self.flush_aof_up_to(max_seq, sync_data) {
            let mut rebuilt = Vec::with_capacity(write_buf.len() + 64);
            let mut cursor = 0usize;
            for entry in &conn.pending_aof_replies {
                if entry.reply_start > cursor {
                    rebuilt.extend_from_slice(&write_buf[cursor..entry.reply_start]);
                }
                // Dep-based rewrite: every entry in `pending_aof_replies`
                // depends on `entry.seq_token` (including state-dependent
                // engine errors such as WRONGTYPE / NotAnInteger); rewrite any
                // reply whose dependency exceeds the durable watermark.
                if entry.seq_token <= watermark {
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
        if !conn.authenticated && !matches!(cmd, b"AUTH" | b"HELLO" | b"QUIT") {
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
                        let reply_start = out.len();
                        let _rg = self.tx_gate.read(conn.worker_stripe);
                        match self
                            .engine
                            .get_with_reader(reader, args[1], |v| encode_bulk_string(v, out))
                        {
                            Ok(Some(())) => {
                                self.record_key_read_aof_dep(conn, args[1], reply_start, out.len());
                            }
                            Ok(None) => {
                                encode_nil(conn.resp3, out);
                                self.record_key_read_aof_dep(conn, args[1], reply_start, out.len());
                            }
                            Err(e) => {
                                self.err_engine(e, out);
                                self.record_key_read_aof_dep(conn, args[1], reply_start, out.len());
                            }
                        }
                    }
                    return;
                }
                b"SET" => {
                    let reply_start = out.len();
                    let pending_before = conn.pending_aof_replies.len();
                    let mut outcome = self.dispatch_set_once(args, conn, reader, out);
                    if outcome == SetOutcome::EvictionNeeded {
                        let base_shard =
                            args.get(1).map_or(0, |k| self.engine.shard_idx_for_key(k));
                        let mut last_evict_tok: Option<u64> = None;
                        for attempt in 0..CONCURRENT_EVICT_MAX_ATTEMPTS {
                            out.truncate(reply_start);
                            match self.evict_concurrent_round(
                                base_shard.wrapping_add(attempt),
                                conn.worker_stripe,
                                &mut conn.aof_encode_buf,
                            ) {
                                Ok((true, ev_tok)) => {
                                    if let Some(tok) = ev_tok {
                                        last_evict_tok =
                                            Some(last_evict_tok.map_or(tok, |prev| prev.max(tok)));
                                    }
                                    outcome = self.dispatch_set_once(args, conn, reader, out);
                                    if outcome != SetOutcome::EvictionNeeded {
                                        break;
                                    }
                                }
                                Ok((false, ev_tok)) => {
                                    if let Some(tok) = ev_tok {
                                        last_evict_tok =
                                            Some(last_evict_tok.map_or(tok, |prev| prev.max(tok)));
                                    }
                                    break;
                                }
                                Err(e) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(e.as_bytes(), out);
                                    return;
                                }
                            }
                        }
                        if outcome == SetOutcome::EvictionNeeded {
                            out.truncate(reply_start);
                            self.dispatch_with_eviction_slow_path(args, conn, reader, out);
                        } else if outcome == SetOutcome::NoOp
                            && let Some(ev_tok) = last_evict_tok
                        {
                            // Causing write was a no-op (e.g. SET NX) after a
                            // buffered victim `DEL`; track it so the batch-end
                            // flush pushes the victim DEL and rewrites on error.
                            conn.record_pending_aof(reply_start, out.len(), ev_tok);
                        }
                    }
                    if conn.pending_aof_replies.len() == pending_before
                        && out.len() > reply_start
                        && (out[reply_start] != b'-'
                            || is_engine_state_error_reply(&out[reply_start..]))
                        && let Some(key) = args.get(1)
                    {
                        self.record_key_read_aof_dep(conn, key, reply_start, out.len());
                    }
                    return;
                }
                _ => {}
            }
        }

        // Transaction control
        if args.len() != 1 && matches!(cmd, b"MULTI" | b"DISCARD" | b"EXEC") {
            if cmd == b"EXEC" {
                // A malformed `EXEC` still ends the transaction.
                conn.in_multi = false;
                conn.multi_dirty = false;
                conn.queued.clear();
                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                encode_simple_error(
                    b"EXECABORT Transaction discarded because of: \
                      wrong number of arguments for 'exec' command",
                    out,
                );
            } else {
                conn.multi_dirty = conn.in_multi;
                let lower = String::from_utf8_lossy(cmd).to_ascii_lowercase();
                self.err_arity(&lower, out);
            }
            return;
        }
        match cmd {
            b"MULTI" => {
                if conn.in_multi {
                    // Like any other queue-time error, this aborts the `EXEC`.
                    conn.multi_dirty = true;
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
                let has_mutating = queued.iter().any(|qcmd| {
                    qcmd.first().is_some_and(|c| {
                        let mut buf = [0u8; 24];
                        is_mutating_command(uppercase_stack(c, &mut buf))
                    })
                });
                if self.aof_faulted.load(Ordering::Acquire) && has_mutating {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(AOF_FAULTED_ERR, out);
                    return;
                }
                let reply_start = out.len();
                let seq_ticket = if self.aof.is_some() && has_mutating {
                    let ticket = AofSeqTicket::acquire(self);
                    if let Some(tok) = ticket.token() {
                        self.record_all_stripes_seq(tok);
                    }
                    ticket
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
                        self.evict_before_tx_cmd(&refs, &mut tx_aof_sink);
                        // Buffer mutated commands into `tx_aof_sink` so they commit
                        // atomically inside a single `MULTI ... EXEC` AOF frame.
                        let needs_evict = self.dispatch_direct_inner(
                            &refs,
                            conn,
                            reader,
                            out,
                            AofLogMode::InTx(&mut tx_aof_sink),
                        );
                        debug_assert!(
                            !needs_evict,
                            "pre-eviction under tx_gate.write() must not return EvictionNeeded"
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
                    } else if self.aof.is_some()
                        && out.len() > reply_start
                        && out[reply_start] != b'-'
                    {
                        let max_dep = queued
                            .iter()
                            .filter_map(|qcmd| {
                                let first = qcmd.first()?;
                                let mut buf = [0u8; 24];
                                let qcmd_upper = uppercase_stack(first, &mut buf);
                                let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                                Some(self.read_aof_dep_for_command(qcmd_upper, &refs))
                            })
                            .max()
                            .unwrap_or(0);
                        self.record_read_aof_dep(conn, max_dep, reply_start, out.len());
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
                        self.evict_before_tx_cmd(&refs, &mut tx_aof_sink);
                        let needs_evict = self.dispatch_direct_inner(
                            &refs,
                            conn,
                            reader,
                            &mut replies[idx],
                            AofLogMode::InTx(&mut tx_aof_sink),
                        );
                        debug_assert!(
                            !needs_evict,
                            "pre-eviction under tx_gate.write() must not return EvictionNeeded"
                        );
                    }
                    let mut deferred_seq_token: Option<u64> = None;
                    if tx_aof_sink.1 > 0 {
                        conn.aof_encode_buf.clear();
                        encode_aof_command(&[b"MULTI"], &mut conn.aof_encode_buf);
                        conn.aof_encode_buf.extend_from_slice(&tx_aof_sink.0);
                        encode_aof_command(&[b"EXEC"], &mut conn.aof_encode_buf);
                        match seq_ticket.commit_raw(&conn.aof_encode_buf, tx_aof_sink.1) {
                            Ok(tok) => {
                                deferred_seq_token = tok;
                            }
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
                            DeferredAdmin::Save => match self.run_save() {
                                Ok(()) => encode_simple_string(b"OK", slot),
                                Err(msg) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(msg.as_bytes(), slot);
                                }
                            },
                            DeferredAdmin::BgSave => match self.run_bgsave(true) {
                                Ok(()) => encode_simple_string(b"Background saving started", slot),
                                Err(msg) => {
                                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                    encode_simple_error(msg.as_bytes(), slot);
                                }
                            },
                            DeferredAdmin::BgRewriteAof => match self.run_bgrewriteaof(true) {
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
                    } else if self.aof.is_some()
                        && out.len() > reply_start
                        && out[reply_start] != b'-'
                    {
                        // Note: if a synchronous `BGREWRITEAOF` ran and succeeded in
                        // `deferred`, `rewrite_aof_inner(true)` already flushed and
                        // synced all staged records and advanced `flushed_seq`/`synced_seq`,
                        // so `record_read_aof_dep` takes the zero-lock fast path
                        // (a `background-pit` rewrite has written them to the live
                        // AOF at its switch point).
                        // For `SAVE`/`BGSAVE` with queued reads (e.g. `MULTI; GET k;
                        // SAVE; EXEC`), this flushes the touched stripes before
                        // returning the EXEC reply.
                        let max_dep = queued
                            .iter()
                            .filter_map(|qcmd| {
                                let first = qcmd.first()?;
                                let mut buf = [0u8; 24];
                                let qcmd_upper = uppercase_stack(first, &mut buf);
                                let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                                Some(self.read_aof_dep_for_command(qcmd_upper, &refs))
                            })
                            .max()
                            .unwrap_or(0);
                        self.record_read_aof_dep(conn, max_dep, reply_start, out.len());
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

        let reply_start = out.len();
        let pending_before = conn.pending_aof_replies.len();
        self.dispatch_direct(args, conn, reader, out, true);
        if self.aof.is_some()
            && conn.pending_aof_replies.len() == pending_before
            && out.len() > reply_start
            && (out[reply_start] != b'-' || is_engine_state_error_reply(&out[reply_start..]))
        {
            let dep = self.read_aof_dep_for_command(cmd, args);
            self.record_read_aof_dep(conn, dep, reply_start, out.len());
        }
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
    /// partial frame cleanly at EOF). `maxmemory` eviction deletes are logged
    /// to the AOF as plain RESP `DEL` commands in apply order before the
    /// causing mutation; passive/active TTL expiry deletes remain unlogged
    /// because TTL expiry is persisted via absolute `PXAT`/`PEXPIREAT`
    /// timestamps.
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
        self.commit_aof_raw_ordered(seq, encoded_opt, true)
    }

    fn commit_aof_raw_ordered(
        &self,
        seq: u64,
        encoded_opt: Option<(&[u8], u64)>,
        sync_if_always: bool,
    ) -> Result<(), String> {
        let Some(buf_mutex) = &self.aof else {
            return Ok(());
        };

        let own_result: Result<(), String> = {
            let buf_timer = batch_telemetry::WaitTimer::start();
            let mut st = buf_mutex
                .lock()
                .map_err(|_| "ERR AOF buffer mutex poisoned".to_string())?;
            batch_telemetry::record_buf_mutex_wait_ns(buf_timer.elapsed_ns());

            if seq != st.next_emit_seq {
                st.pending.insert(
                    seq,
                    encoded_opt.map(|(b, c)| (b.to_vec(), c, sync_if_always)),
                );
                while st.next_emit_seq <= seq {
                    st.waiters += 1;
                    let cond_timer = batch_telemetry::WaitTimer::start();
                    let wait_res = self.aof_cond.wait(st);
                    batch_telemetry::record_aof_cond_wait_ns(cond_timer.elapsed_ns());
                    match wait_res {
                        Ok(mut g) => {
                            g.waiters = g.waiters.saturating_sub(1);
                            st = g;
                        }
                        Err(_) => return Err("ERR AOF buffer mutex poisoned".to_string()),
                    }
                }
                st.waiter_results.remove(&seq).unwrap_or(Ok(()))
            } else {
                // Fast path: our sequence is next in line. Append into the
                // in-memory `staging: Vec<u8>` buffer (zero syscalls under
                // `buf_mutex`) and drain any contiguous ready waiters. Once an
                // I/O fault latches, stop appending immediately so no later
                // frame appends past a gap or partial frame, while still
                // advancing `next_emit_seq` so waiting threads wake cleanly.
                let mut appended_count = 0u64;
                let append_entry = |st: &mut AofBufferState,
                                    bytes: &[u8],
                                    cmd_count: u64,
                                    appended_count: &mut u64|
                 -> Result<(), String> {
                    if let Some(ref fault) = st.faulted {
                        return Err(fault.clone());
                    }
                    #[cfg(test)]
                    if let Some(ref hook) = self.aof_io_fault_hook
                        && let Err(e) = hook(AofIoOp::Append, &st.path, bytes)
                    {
                        let msg = format!("ERR AOF append failed: {e}");
                        st.faulted = Some(msg.clone());
                        self.aof_faulted.store(true, Ordering::Release);
                        return Err(msg);
                    }
                    st.staging.extend_from_slice(bytes);
                    *appended_count += cmd_count;
                    Ok(())
                };

                let mut res = if let Some((bytes, count)) = encoded_opt {
                    append_entry(&mut st, bytes, count, &mut appended_count)
                } else {
                    Ok(())
                };
                st.next_emit_seq = seq + 1;

                let mut drained_seqs: Vec<(u64, Result<(), String>)> = Vec::new();
                loop {
                    let cur_seq = st.next_emit_seq;
                    let Some(next_payload) = st.pending.remove(&cur_seq) else {
                        break;
                    };
                    let dres = if let Some((bytes, count, _entry_sync)) = next_payload {
                        append_entry(&mut st, &bytes, count, &mut appended_count)
                    } else {
                        Ok(())
                    };
                    drained_seqs.push((cur_seq, dres));
                    st.next_emit_seq = cur_seq + 1;
                }

                if appended_count > 0 {
                    self.metrics
                        .aof_appends_total
                        .fetch_add(appended_count, Ordering::Relaxed);
                }

                // Under `FsyncPolicy::Always`, if a later entry in this
                // coalesced batch faulted before `Always` sync runs, do not
                // acknowledge un-fsynced earlier entries.
                if self.aof_fsync == FsyncPolicy::Always
                    && let Some(ref fault) = st.faulted
                {
                    if encoded_opt.is_some() && res.is_ok() {
                        res = Err(fault.clone());
                    }
                    for (_dseq, dres) in &mut drained_seqs {
                        if dres.is_ok() {
                            *dres = Err(fault.clone());
                        }
                    }
                }

                if !drained_seqs.is_empty() {
                    for (dseq, dres) in drained_seqs {
                        st.waiter_results.insert(dseq, dres);
                    }
                }
                if st.waiters > 0 {
                    #[cfg(test)]
                    self.aof_notify_all_count.fetch_add(1, Ordering::Relaxed);
                    self.aof_cond.notify_all();
                }
                res
            }
        };

        own_result?;

        // Under `FsyncPolicy::Always`, flush and `sync_data()` via the
        // leader-follower `io_mutex` path after releasing `buf_mutex`.
        // Concurrent writers whose frames were swapped by a prior leader
        // observe `aof_synced_seq >= seq + 1` and skip redundant I/O.
        if self.aof_fsync == FsyncPolicy::Always
            && sync_if_always
            && encoded_opt.is_some()
            && let Err((msg, _)) = self.flush_aof_up_to(seq + 1, true)
        {
            return Err(msg);
        }
        Ok(())
    }

    /// Runs pre-command headroom eviction while `tx_gate.write()` is already
    /// held (inside `MULTI`/`EXEC` or `dispatch_with_eviction_slow_path`),
    /// buffering plain RESP `DEL` commands into `tx_aof_sink` immediately
    /// before the causing command.
    fn evict_before_tx_cmd(&self, args: &[&[u8]], tx_aof_sink: &mut (Vec<u8>, u64)) {
        if self.aof.is_none()
            || args.is_empty()
            || self.engine.max_memory() == 0
            || self.engine.eviction_policy() == EvictionPolicy::NoEviction
            || self.engine.mem_used() <= self.engine.max_memory()
        {
            return;
        }
        let mut cmd_buf = [0u8; 24];
        let cmd = uppercase_stack(args[0], &mut cmd_buf);
        if !is_evicting_command(cmd) {
            return;
        }
        let start_shard = args.get(1).map_or(0, |k| self.engine.shard_idx_for_key(k));
        let (evicted, _res) = self.engine.evict_to_headroom(start_shard);
        if !evicted.is_empty() {
            tx_aof_sink.1 += encode_eviction_dels(&evicted, &mut tx_aof_sink.0);
        }
    }

    /// Exclusive eviction-logging slow path entered when a live AOF-enabled
    /// command hits [`EngineError::EvictionNeeded`] on the concurrent
    /// `tx_gate.read()` path.
    ///
    /// Acquires `tx_gate.write()` (after all read/stripe locks have been
    /// dropped), evicts down to headroom, applies the causing command in
    /// memory, reserves a pre-visibility [`AofSeqTicket`] for `[DEL ...] || [cmd]`,
    /// **drops `tx_gate.write()` BEFORE waiting on `aof_mutex` / `fsync`** so
    /// group commit under `FsyncPolicy::Always` is preserved, and commits both
    /// frames in strict sequence order.
    fn dispatch_with_eviction_slow_path(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
    ) {
        self.aof_eviction_slow_path_total
            .fetch_add(1, Ordering::Relaxed);
        batch_telemetry::record_slow_path_hit();
        let reply_start = out.len();
        let tx_write = self.tx_gate.write();
        if self.aof_faulted.load(Ordering::Acquire) {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(AOF_FAULTED_ERR, out);
            return;
        }
        let mut tx_sink: (Vec<u8>, u64) = (Vec::new(), 0);
        self.evict_before_tx_cmd(args, &mut tx_sink);

        // Acquire the sequence ticket WHILE holding `tx_gate.write()` so every
        // subsequent writer on any evicted key gets a strictly higher sequence
        // number, then release `tx_gate.write()` before committing / fsyncing.
        let seq_ticket = if self.aof.is_some() {
            let ticket = AofSeqTicket::acquire(self);
            if let Some(tok) = ticket.token() {
                self.record_all_stripes_seq(tok);
            }
            ticket
        } else {
            AofSeqTicket::none(self)
        };
        let needs_evict =
            self.dispatch_direct_inner(args, conn, reader, out, AofLogMode::InTx(&mut tx_sink));
        debug_assert!(
            !needs_evict,
            "pre-eviction under tx_gate.write() must not return EvictionNeeded"
        );
        drop(tx_write);

        if tx_sink.1 > 0 {
            #[cfg(test)]
            if let Some(ref hook) = self.aof_pre_append_hook {
                hook(args);
            }
            match seq_ticket.commit_raw(&tx_sink.0, tx_sink.1) {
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

    /// Executes one `SET` attempt under `tx_gate.read()` + single-key
    /// `aof_key_gate` + pre-visibility `AofSeqTicket`.
    fn dispatch_set_once(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
    ) -> SetOutcome {
        let reply_start = out.len();
        let _rg = self.tx_gate.read(conn.worker_stripe);
        if self.aof_faulted.load(Ordering::Acquire) {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(AOF_FAULTED_ERR, out);
            return SetOutcome::NoOp;
        }
        // Hold this key's AOF stripe and assign a pre-visibility global
        // sequence ticket BEFORE engine mutation so both same-key apply order
        // and cross-key causal order are preserved without serializing
        // distinct-key mutations.
        let _key_guard = if self.aof.is_some() && args.len() >= 2 {
            self.aof_key_gate.lock_single(args[1])
        } else {
            AofKeyGuard::None
        };
        let seq_ticket = if self.aof.is_some() {
            let ticket = AofSeqTicket::acquire(self);
            if let Some(tok) = ticket.token()
                && let Some(key) = args.get(1)
            {
                self.record_key_stripe_seq(key, tok);
            }
            ticket
        } else {
            AofSeqTicket::none(self)
        };
        #[cfg(test)]
        if self.aof.is_some()
            && let Some(ref hook) = self.aof_pre_apply_hook
        {
            hook(args);
        }
        let outcome = self.handle_set(args, conn.resp3, reader, out, true);
        if outcome == SetOutcome::Mutated {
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
        outcome
    }

    /// Evicts one victim concurrently under `tx_gate.read()` and appends its
    /// `DEL` record to the AOF buffer in strict sequence order without
    /// triggering an extra `fdatasync` under [`FsyncPolicy::Always`].
    ///
    /// Lock hierarchy (matches module doc):
    /// 1. `tx_gate.read()` -> `shard.mutation_lock` inside
    ///    `peek_eviction_candidate` (dropped before returning), NO `aof_key_gate` held.
    /// 2. `tx_gate.read()` -> `aof_key_gate.lock_single(victim)` ->
    ///    `AofSeqTicket::acquire` -> `shard.mutation_lock` inside
    ///    `delete_victim_if_unchanged` (dropped before returning).
    ///    `aof_key_gate` MUST be acquired BEFORE `AofSeqTicket::acquire`: taking
    ///    the ticket first deadlocks when thread A holds ticket `N` waiting on
    ///    a stripe held by thread B, which holds ticket `N+1` waiting for
    ///    `next_emit_seq == N+1` in `commit_aof_raw_ordered`.
    /// 3. Drop `aof_key_gate` BEFORE `commit_raw_buffered` (`tx_gate.read()` ->
    ///    `aof_mutex`).
    ///
    /// Note on no-op causing writes (e.g. `SET k v NX` when `k` already exists):
    /// a victim `DEL` buffered here is already in the AOF stream in sequence
    /// order and will be flushed/synced by the next durable write (or `EverySec`
    /// tick); if a crash occurs before any subsequent `Always` write, the victim
    /// remains present on replay (consistent with no acknowledged write).
    ///
    /// Returns `Ok(Some(true))` if a victim was deleted and logged,
    /// `Ok(Some(false))` if the peeked candidate was stale (concurrently touched
    /// or replaced), `Ok(None)` if no evictable candidate exists, or `Err(msg)`
    /// if the AOF append faulted (latched; caller MUST NOT apply the causing write).
    fn evict_concurrent_step(
        &self,
        start_shard: usize,
        worker_stripe: usize,
        encode_buf: &mut Vec<u8>,
    ) -> Result<Option<(bool, u64)>, String> {
        let _rg = self.tx_gate.read(worker_stripe);
        if self.aof_faulted.load(Ordering::Acquire) {
            return Err(String::from_utf8_lossy(AOF_FAULTED_ERR).into_owned());
        }
        let Some(candidate) = self.engine.peek_eviction_candidate(start_shard) else {
            return Ok(None);
        };
        #[cfg(test)]
        if let Some(ref hook) = self.aof_evict_after_peek_hook {
            hook(candidate.key());
        }
        let key_guard = self.aof_key_gate.lock_single(candidate.key());
        let seq_ticket = AofSeqTicket::acquire(self);
        if let Some(tok) = seq_ticket.token() {
            self.record_key_stripe_seq(candidate.key(), tok);
        }
        let deleted = self.engine.delete_victim_if_unchanged(&candidate);
        drop(key_guard);
        if !deleted {
            // Stale pick: dropping `seq_ticket` skips its sequence slot cleanly.
            return Ok(Some((false, 0)));
        }
        #[cfg(test)]
        if let Some(ref hook) = self.aof_evict_after_delete_hook {
            hook(candidate.key());
        }
        encode_buf.clear();
        let del_args: [&[u8]; 2] = [b"DEL", candidate.key()];
        encode_aof_command(&del_args, encode_buf);
        let tok = seq_ticket.commit_raw_buffered(encode_buf, 1)?.unwrap_or(0);
        self.aof_eviction_concurrent_total
            .fetch_add(1, Ordering::Relaxed);
        batch_telemetry::record_evict_concurrent_step();
        Ok(Some((true, tok)))
    }

    /// Runs one bounded concurrent eviction round (up to
    /// [`CONCURRENT_EVICT_MAX_VICTIMS_PER_ATTEMPT`] steps), stopping as soon as
    /// `mem_used() <= max_memory`.
    ///
    /// Returns `Ok((true, max_evict_tok))` if memory dropped to or below
    /// `max_memory` or at least one step attempted progress (caller should
    /// retry the causing command), `Ok((false, max_evict_tok))` if no
    /// evictable candidate exists (caller should fall back to
    /// `dispatch_with_eviction_slow_path` / `-OOM`), or `Err(msg)` if AOF
    /// append faulted.
    fn evict_concurrent_round(
        &self,
        start_shard: usize,
        worker_stripe: usize,
        encode_buf: &mut Vec<u8>,
    ) -> Result<(bool, Option<u64>), String> {
        let limit = self.engine.max_memory();
        if limit == 0 || self.engine.eviction_policy() == EvictionPolicy::NoEviction {
            return Ok((false, None));
        }
        let mut made_progress = false;
        let mut max_tok: Option<u64> = None;
        for step in 0..CONCURRENT_EVICT_MAX_VICTIMS_PER_ATTEMPT {
            if self.engine.mem_used() <= limit {
                return Ok((true, max_tok));
            }
            match self.evict_concurrent_step(
                start_shard.wrapping_add(step),
                worker_stripe,
                encode_buf,
            )? {
                Some((true, tok)) => {
                    made_progress = true;
                    if tok > 0 {
                        max_tok = Some(max_tok.map_or(tok, |prev| prev.max(tok)));
                    }
                }
                Some((false, _)) => {
                    // Stale pick; keep scanning within bounded budget.
                }
                None => {
                    return Ok((made_progress || self.engine.mem_used() <= limit, max_tok));
                }
            }
        }
        Ok((made_progress || self.engine.mem_used() <= limit, max_tok))
    }

    fn dispatch_direct(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        log_aof: bool,
    ) {
        let reply_start = out.len();
        let mode = if log_aof {
            AofLogMode::Direct
        } else {
            AofLogMode::None
        };
        if self.dispatch_direct_inner(args, conn, reader, out, mode) {
            // Single-key AOF-enabled commands first attempt bounded concurrent
            // eviction under `tx_gate.read()`; multi-key `MSET` and anything
            // still needing headroom (large values, OOM) fall back to the
            // exclusive `tx_gate.write()` slow path.
            let mut still_needs_evict = true;
            let mut last_evict_tok: Option<u64> = None;
            let pending_before = conn.pending_aof_replies.len();
            if log_aof && self.aof.is_some() && !args.is_empty() {
                let mut cmd_buf = [0u8; 24];
                let cmd = uppercase_stack(args[0], &mut cmd_buf);
                if !matches!(cmd, b"MSET" | b"FLUSHDB" | b"FLUSHALL") {
                    let base_shard = args.get(1).map_or(0, |k| self.engine.shard_idx_for_key(k));
                    for attempt in 0..CONCURRENT_EVICT_MAX_ATTEMPTS {
                        out.truncate(reply_start);
                        match self.evict_concurrent_round(
                            base_shard.wrapping_add(attempt),
                            conn.worker_stripe,
                            &mut conn.aof_encode_buf,
                        ) {
                            Ok((true, ev_tok)) => {
                                if let Some(tok) = ev_tok {
                                    last_evict_tok =
                                        Some(last_evict_tok.map_or(tok, |prev| prev.max(tok)));
                                }
                                still_needs_evict = self.dispatch_direct_inner(
                                    args,
                                    conn,
                                    reader,
                                    out,
                                    AofLogMode::Direct,
                                );
                                if !still_needs_evict {
                                    break;
                                }
                            }
                            Ok((false, ev_tok)) => {
                                if let Some(tok) = ev_tok {
                                    last_evict_tok =
                                        Some(last_evict_tok.map_or(tok, |prev| prev.max(tok)));
                                }
                                break;
                            }
                            Err(e) => {
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(e.as_bytes(), out);
                                return;
                            }
                        }
                    }
                }
            }
            if still_needs_evict {
                out.truncate(reply_start);
                self.dispatch_with_eviction_slow_path(args, conn, reader, out);
            } else if conn.pending_aof_replies.len() == pending_before
                && let Some(ev_tok) = last_evict_tok
            {
                // Causing command completed as a no-op after a buffered victim
                // DEL; track the token so batch-end flush covers it.
                conn.record_pending_aof(reply_start, out.len(), ev_tok);
            }
        }
    }

    fn dispatch_direct_inner(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        mut mode: AofLogMode<'_>,
    ) -> bool {
        let log_aof = !matches!(mode, AofLogMode::None);
        let in_tx = matches!(mode, AofLogMode::InTx(_));
        if args.is_empty() {
            return false;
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
                return false;
            }
            CommandArityCheck::Unknown => {
                self.err_unknown_command(args[0], out);
                return false;
            }
        }
        let mut mutated = false;

        // Acquire tx_gate at most once per call stack (never re-entrantly) and
        // hold it across both the engine operation and the trailing AOF append:
        // - Inside EXEC (`in_tx`), the outer EXEC already holds an exclusive write guard.
        // - `BGREWRITEAOF` acquires its own exclusive write guard in `rewrite_aof_inner`
        //   (or in the background strategy's capture step).
        // - `BGSAVE` under `--bgsave-mode background-pit` acquires its own
        //   exclusive write guard for the point-in-time capture.
        // - `MSET`, `FLUSHDB`, and `FLUSHALL` acquire an exclusive write guard so
        //   multi-key / whole-db mutations stay strictly ordered against every key.
        // - All other commands acquire this worker's cache-padded read stripe.
        let _tx_guard = if in_tx
            || cmd == b"BGREWRITEAOF"
            || (cmd == b"BGSAVE" && self.bgsave_mode == BackgroundMode::BackgroundPit)
        {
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
            return false;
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
            let ticket = AofSeqTicket::acquire(self);
            if let Some(tok) = ticket.token() {
                self.record_stripes_for_mutating_cmd(cmd, args, tok);
            }
            ticket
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
                    let (user_ok, supplied) = if args.len() == 3 {
                        (args[1] == b"default", args[2])
                    } else {
                        (true, args[1])
                    };
                    match &self.requirepass {
                        Some(expected) => {
                            let pass_ok = constant_time_eq(supplied, expected.as_slice());
                            if user_ok && pass_ok {
                                conn.authenticated = true;
                                encode_simple_string(b"OK", out);
                            } else {
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(b"WRONGPASS invalid password", out);
                            }
                        }
                        None if args.len() == 2 => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(
                                b"ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
                                out,
                            );
                        }
                        None => {
                            if user_ok {
                                conn.authenticated = true;
                                encode_simple_string(b"OK", out);
                            } else {
                                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                encode_simple_error(b"WRONGPASS invalid password", out);
                            }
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
            b"FLUSHDB" | b"FLUSHALL"
                if args.len() > 2
                    || (args.len() == 2
                        && !matches!(ascii_upper(args[1]).as_slice(), b"ASYNC" | b"SYNC")) =>
            {
                self.err_syntax(out);
            }
            b"FLUSHDB" | b"FLUSHALL" => {
                self.engine.flushdb();
                mutated = true;
                encode_simple_string(b"OK", out);
            }
            b"INFO" => {
                if self.aof_faulted.load(Ordering::Acquire) {
                    // Faulted AOF: keep INFO available for operator diagnosis
                    // while omitting keyspace/memory counts that could reflect
                    // an unflushed tail.
                    let mut info = String::from(
                        "# Server\r\nredis_version:7.2.0-expanse-kv\r\n\r\n# Persistence\r\naof_enabled:1\r\naof_faulted:1\r\n",
                    );
                    self.persist_jobs.write_info_fields(
                        self.bgsave_mode,
                        self.bgrewriteaof_mode,
                        &mut info,
                    );
                    encode_bulk_string(info.as_bytes(), out);
                } else {
                    let aof_enabled = usize::from(self.aof.is_some());
                    let mut info = format!(
                        "# Server\r\nredis_version:7.2.0-expanse-kv\r\n\r\n# Persistence\r\naof_enabled:{aof_enabled}\r\naof_faulted:0\r\n"
                    );
                    self.persist_jobs.write_info_fields(
                        self.bgsave_mode,
                        self.bgrewriteaof_mode,
                        &mut info,
                    );
                    info.push_str(&format!(
                        "\r\n# Keyspace\r\ndb0:keys={}\r\n# Memory\r\nused_memory:{}\r\n",
                        self.engine.dbsize(),
                        self.engine.mem_used()
                    ));
                    encode_bulk_string(info.as_bytes(), out);
                }
            }
            b"SAVE" => {
                if in_tx {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"ERR SAVE cannot be called inside a MULTI/EXEC transaction",
                        out,
                    );
                } else {
                    match self.run_save() {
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
                    match self.run_bgsave(false) {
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
                    match self.run_bgrewriteaof(false) {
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
                match self.handle_set(args, conn.resp3, reader, out, log_aof) {
                    SetOutcome::Mutated => mutated = true,
                    SetOutcome::NoOp => {}
                    SetOutcome::EvictionNeeded => {
                        if !in_tx && log_aof && self.aof.is_some() {
                            return true;
                        }
                        self.err_engine(EngineError::Oom, out);
                    }
                }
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
                    if log_aof && self.aof.is_some() {
                        // Both plain `MSET` and `MULTI`/`EXEC` already hold
                        // `tx_gate.write()`. Run the per-pair loop in place
                        // without ever releasing `tx_gate.write()` (preventing
                        // torn `MGET` reads) and record any eviction `DEL`s
                        // interleaved with per-pair `SET`s in exact apply order.
                        let mut mset_sink: (Vec<u8>, u64) = (Vec::new(), 0);
                        let mut evicted_any = false;
                        let mut err_out: Option<EngineError> = None;
                        for &(k, v) in &pairs {
                            let before_cmds = mset_sink.1;
                            self.evict_before_tx_cmd(&[b"SET", k], &mut mset_sink);
                            if mset_sink.1 > before_cmds {
                                evicted_any = true;
                                self.aof_eviction_slow_path_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            match self.engine.set(k, v, SetOptions::default()) {
                                Ok(_) => {
                                    encode_aof_command(&[b"SET", k, v], &mut mset_sink.0);
                                    mset_sink.1 += 1;
                                }
                                Err(e) => {
                                    err_out = Some(if e == EngineError::EvictionNeeded {
                                        EngineError::Oom
                                    } else {
                                        e
                                    });
                                    break;
                                }
                            }
                        }
                        if let Some(e) = err_out {
                            self.err_engine(e, out);
                        } else {
                            encode_simple_string(b"OK", out);
                        }
                        if let AofLogMode::InTx(ref mut sink) = mode {
                            if !evicted_any && err_out.is_none() {
                                // Fast path: no evictions and all pairs succeeded;
                                // emit the single compact MSET frame.
                                encode_aof_command(args, &mut sink.0);
                                sink.1 += 1;
                            } else if mset_sink.1 > 0 {
                                // Exact interleaved DEL/SET apply order inside
                                // the enclosing MULTI ... EXEC frame, including
                                // any pairs already applied before a mid-MSET OOM.
                                sink.0.extend_from_slice(&mset_sink.0);
                                sink.1 += mset_sink.1;
                            }
                        } else if !evicted_any && err_out.is_none() {
                            // Plain MSET with no evictions and no error: let the
                            // standard tail commit the compact MSET frame.
                            mutated = true;
                        } else if mset_sink.1 > 0 {
                            // Plain MSET with evictions and/or partial apply:
                            // wrap the interleaved DEL/SET sequence in MULTI...EXEC
                            // so a crash never replays half of it, and drop
                            // `tx_gate.write()` before committing/fsyncing.
                            conn.aof_encode_buf.clear();
                            encode_aof_command(&[b"MULTI"], &mut conn.aof_encode_buf);
                            conn.aof_encode_buf.extend_from_slice(&mset_sink.0);
                            encode_aof_command(&[b"EXEC"], &mut conn.aof_encode_buf);
                            drop(_tx_guard);
                            match seq_ticket.commit_raw(&conn.aof_encode_buf, mset_sink.1) {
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
                            return false;
                        }
                    } else {
                        match self.engine.mset(&pairs) {
                            Ok(()) => {
                                mutated = true;
                                encode_simple_string(b"OK", out);
                            }
                            Err(e) => self.err_engine(
                                if e == EngineError::EvictionNeeded {
                                    EngineError::Oom
                                } else {
                                    e
                                },
                                out,
                            ),
                        }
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
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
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
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
                    }
                }
            }
            b"INCRBY" => {
                if args.len() != 3 {
                    self.err_arity("incrby", out);
                } else if let Some(delta) = expanse_kv_core::int::parse_canonical_i64(args[2]) {
                    match self.engine.incr_by(args[1], delta) {
                        Ok(v) => {
                            mutated = true;
                            encode_integer(v, out);
                        }
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
                    }
                } else {
                    self.err_engine(EngineError::NotAnInteger, out);
                }
            }
            b"DECRBY" => {
                if args.len() != 3 {
                    self.err_arity("decrby", out);
                } else if let Some(delta) = expanse_kv_core::int::parse_canonical_i64(args[2]) {
                    match delta.checked_neg() {
                        Some(neg) => match self.engine.incr_by(args[1], neg) {
                            Ok(v) => {
                                mutated = true;
                                encode_integer(v, out);
                            }
                            Err(EngineError::EvictionNeeded)
                                if !in_tx && log_aof && self.aof.is_some() =>
                            {
                                return true;
                            }
                            Err(e) => self.err_engine(
                                if e == EngineError::EvictionNeeded {
                                    EngineError::Oom
                                } else {
                                    e
                                },
                                out,
                            ),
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
            b"EXPIRE" | b"PEXPIRE" | b"EXPIREAT" | b"PEXPIREAT" => {
                let (name, unit) = match cmd {
                    b"EXPIRE" => ("expire", TtlUnit::Ex),
                    b"PEXPIRE" => ("pexpire", TtlUnit::Px),
                    b"EXPIREAT" => ("expireat", TtlUnit::ExAt),
                    _ => ("pexpireat", TtlUnit::PxAt),
                };
                if args.len() != 3 {
                    self.err_arity(name, out);
                } else if let Some(n) = parse_i64(args[2]) {
                    if let Some(target) = unit.deadline_ms(n, self.engine.now_ms(), log_aof) {
                        let ok = self.engine.pexpire_at(args[1], target);
                        if ok {
                            mutated = true;
                        }
                        encode_integer(i64::from(ok), out);
                    } else {
                        self.err_invalid_expire(name, out);
                    }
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
                self.handle_scan(conn.id, args, out);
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
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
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
                                return false;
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
                                return false;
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
                self.handle_hscan(conn.id, args, out);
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
                                return false;
                            }
                        }
                        i += 2;
                    }
                    match self.engine.zadd(args[1], &pairs) {
                        Ok(added) => {
                            mutated = true;
                            encode_integer(added as i64, out);
                        }
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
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
                        return false;
                    };
                    let Some(max) = parse_score_bound(args[3]) else {
                        self.err_engine(EngineError::InvalidScore, out);
                        return false;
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
                        return false;
                    };
                    let bit = match args[3] {
                        b"0" => false,
                        b"1" => true,
                        _ => {
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(b"ERR bit is not an integer or out of range", out);
                            return false;
                        }
                    };
                    match self.engine.setbit(args[1], offset, bit) {
                        Ok(prev) => {
                            mutated = true;
                            encode_integer(i64::from(prev), out);
                        }
                        Err(EngineError::EvictionNeeded)
                            if !in_tx && log_aof && self.aof.is_some() =>
                        {
                            return true;
                        }
                        Err(e) => self.err_engine(
                            if e == EngineError::EvictionNeeded {
                                EngineError::Oom
                            } else {
                                e
                            },
                            out,
                        ),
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
        false
    }

    fn handle_hello(&self, args: &[&[u8]], conn: &mut ConnState, out: &mut Vec<u8>) {
        let mut proto = if conn.resp3 { 3u8 } else { 2u8 };
        let mut i = 1usize;
        if i < args.len() {
            match expanse_kv_core::int::parse_canonical_i64(args[i]) {
                Some(2) => {
                    proto = 2;
                    i += 1;
                }
                Some(3) => {
                    proto = 3;
                    i += 1;
                }
                Some(_) => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(b"NOPROTO unsupported protocol version", out);
                    return;
                }
                None => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(
                        b"ERR Protocol version is not an integer or out of range",
                        out,
                    );
                    return;
                }
            }
        }
        while i < args.len() {
            let opt = ascii_upper(args[i]);
            match opt.as_slice() {
                b"AUTH" if i + 2 < args.len() => {
                    let user_ok = args[i + 1] == b"default";
                    let supplied = args[i + 2];
                    let pass_ok = match &self.requirepass {
                        Some(expected) => constant_time_eq(supplied, expected.as_slice()),
                        None => true,
                    };
                    if !(user_ok && pass_ok) {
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
    ) -> SetOutcome {
        if args.len() < 3 {
            self.err_arity("set", out);
            return SetOutcome::NoOp;
        }
        let mut opts = SetOptions::default();
        // Repeating one TTL flag is allowed and the last value wins, so the value
        // is validated only once every option is parsed (`docs/PRD.md` §4.2).
        let mut ttl: Option<(TtlUnit, &[u8])> = None;
        let mut i = 3usize;
        while i < args.len() {
            let flag = ascii_upper(args[i]);
            if let Some(ttl_flag) = TtlUnit::parse(&flag) {
                let conflicts = opts.keep_ttl || ttl.is_some_and(|(prev, _)| prev != ttl_flag);
                i += 1;
                let Some(&raw) = args.get(i).filter(|_| !(strict_validation && conflicts)) else {
                    self.err_syntax(out);
                    return SetOutcome::NoOp;
                };
                ttl = Some((ttl_flag, raw));
            } else {
                match flag.as_slice() {
                    b"NX" => opts.nx = true,
                    b"XX" => opts.xx = true,
                    b"GET" => opts.get_prev = true,
                    b"KEEPTTL" if !(strict_validation && ttl.is_some()) => opts.keep_ttl = true,
                    _ => {
                        self.err_syntax(out);
                        return SetOutcome::NoOp;
                    }
                }
            }
            i += 1;
        }
        if strict_validation && opts.nx && opts.xx {
            self.err_syntax(out);
            return SetOutcome::NoOp;
        }
        if let Some((ttl_flag, raw)) = ttl {
            let Some(n) = parse_i64(raw) else {
                self.err_syntax(out);
                return SetOutcome::NoOp;
            };
            let deadline = ttl_flag.deadline_ms(n, self.engine.now_ms(), strict_validation);
            if deadline.is_none() || n <= 0 && (strict_validation || ttl_flag.is_relative()) {
                self.err_invalid_expire("set", out);
                return SetOutcome::NoOp;
            }
            opts.expiry_ms = deadline;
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
                if written {
                    SetOutcome::Mutated
                } else {
                    SetOutcome::NoOp
                }
            }
            Err(EngineError::EvictionNeeded) => SetOutcome::EvictionNeeded,
            Err(e) => {
                self.err_engine(e, out);
                SetOutcome::NoOp
            }
        }
    }

    fn handle_scan(&self, conn_id: u64, args: &[&[u8]], out: &mut Vec<u8>) {
        if args.len() < 2 {
            self.err_arity("scan", out);
            return;
        }
        let parsed_cursor = match parse_input_cursor(args[1]) {
            Ok(c) => c,
            Err(_) => {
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

        let (cursor, prev_cursor_id) = match parsed_cursor {
            InputCursor::Start => (None, None),
            InputCursor::Legacy(bm) => (Some(bm), None),
            InputCursor::Numeric(id) => {
                let resolved = self
                    .cursors
                    .lock()
                    .expect("cursor table poisoned")
                    .resolve(id, &CursorNamespace::Scan);
                match resolved {
                    Ok(bm) => (Some(bm), Some(id)),
                    Err(_) => {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid cursor", out);
                        return;
                    }
                }
            }
        };

        let prefix = pattern.map_or(b"".as_slice(), extract_glob_prefix);
        let page = self.engine.scan(cursor.as_deref(), prefix, count);
        let next_cur = self.cursors.lock().expect("cursor table poisoned").advance(
            conn_id,
            CursorNamespace::Scan,
            prev_cursor_id,
            page.next_cursor,
        );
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

    fn handle_hscan(&self, conn_id: u64, args: &[&[u8]], out: &mut Vec<u8>) {
        if args.len() < 3 {
            self.err_arity("hscan", out);
            return;
        }
        let parsed_cursor = match parse_input_cursor(args[2]) {
            Ok(c) => c,
            Err(_) => {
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

        let ns = CursorNamespace::HScan {
            key: args[1].to_vec(),
        };
        let (cursor, prev_cursor_id) = match parsed_cursor {
            InputCursor::Start => (None, None),
            InputCursor::Legacy(bm) => (Some(bm), None),
            InputCursor::Numeric(id) => {
                let resolved = self
                    .cursors
                    .lock()
                    .expect("cursor table poisoned")
                    .resolve(id, &ns);
                match resolved {
                    Ok(bm) => (Some(bm), Some(id)),
                    Err(_) => {
                        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                        encode_simple_error(b"ERR invalid cursor", out);
                        return;
                    }
                }
            }
        };

        match self.engine.hscan(args[1], cursor.as_deref(), count) {
            Ok(page) => {
                let next_cur = self.cursors.lock().expect("cursor table poisoned").advance(
                    conn_id,
                    ns,
                    prev_cursor_id,
                    page.next_cursor,
                );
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
        let mut saw_limit = false;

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
                    saw_limit = true;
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

        if saw_limit && !by_score && !by_lex {
            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            encode_simple_error(
                b"ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
                out,
            );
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

    fn err_invalid_expire(&self, cmd: &str, out: &mut Vec<u8>) {
        self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        let msg = format!("ERR invalid expire time in '{cmd}' command");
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
    /// Reusable buffer for pre-encoding AOF RESP frames outside `buf_mutex`.
    pub aof_encode_buf: Vec<u8>,
    /// Replies in the current outbound `write_buf` whose AOF frames must be
    /// flushed to the OS page cache before replying (`finalize_batch_aof`).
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

/// Returns `true` if `reply` is a RESP error produced by an [`EngineError`]
/// (e.g. `WRONGTYPE`, non-integer `INCR`, overflow, `OOM`), meaning it depends
/// on engine key state rather than pure syntax/arity/auth/AOF-fault checks.
fn is_engine_state_error_reply(reply: &[u8]) -> bool {
    let Some(rest) = reply.strip_prefix(b"-") else {
        return false;
    };
    let msg = rest.strip_suffix(b"\r\n").unwrap_or(rest);
    EngineError::ALL
        .iter()
        .any(|err| msg == err.to_string().as_bytes())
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
        b"DBSIZE" => n == 1,
        b"QUIT" | b"HELLO" | b"FLUSHDB" | b"FLUSHALL" | b"INFO" | b"SAVE" | b"BGSAVE"
        | b"BGREWRITEAOF" | b"MEMORY" | b"COMMAND" => n >= 1,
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
/// `(matched, next_pattern_idx)`.
///
/// Edge cases, each matching Valkey 8.1 (`docs/PRD.md` §4.2):
/// - The first unescaped `]` that is not a range end closes the class, so `[]`
///   and `[^]` are empty classes: `[]...` matches nothing and `[^]` matches any
///   one byte.
/// - The byte after `x-` is always the range end, taken literally even when it
///   is `]` or `\`: `[a-]` is the unclosed range `]`..=`a`.
/// - Reversed ranges such as `[z-a]` swap endpoints (`lo.min(hi)..=lo.max(hi)`).
/// - An escaped byte is a single member and never starts a range.
/// - An unclosed `[` runs to the end of the pattern, so `bad[abc` matches
///   `bada`, and `bad[` matches nothing.
fn match_char_class(pattern: &[u8], start: usize, byte: u8) -> (bool, usize) {
    let mut i = start + 1;
    let mut negated = false;
    if i < pattern.len() && pattern[i] == b'^' {
        negated = true;
        i += 1;
    }
    let mut matched = false;
    while i < pattern.len() {
        if pattern[i] == b']' {
            return (matched != negated, i + 1);
        }
        if pattern[i] == b'\\' && i + 1 < pattern.len() {
            matched |= pattern[i + 1] == byte;
            i += 2;
        } else if i + 2 < pattern.len() && pattern[i + 1] == b'-' {
            let (lo, hi) = (pattern[i], pattern[i + 2]);
            matched |= (lo.min(hi)..=lo.max(hi)).contains(&byte);
            i += 3;
        } else {
            matched |= pattern[i] == byte;
            i += 1;
        }
    }
    (matched != negated, pattern.len())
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
            // A lone trailing backslash matches itself, as in Valkey 8.1.
            let literal = (p + 1).min(pattern.len() - 1);
            if pattern[literal] == text[t] {
                p = literal + 1;
                t += 1;
            } else if let Some(sp) = star_p {
                p = sp + 1;
                star_t += 1;
                t = star_t;
            } else {
                return false;
            }
        } else if p < pattern.len() && pattern[p] == b'[' {
            if let (true, next_p) = match_char_class(pattern, p, text[t]) {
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

/// Unit and base of an expiry value, named after the `SET` options. The
/// `EXPIRE` command family uses the same four.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TtlUnit {
    Ex,
    Px,
    ExAt,
    PxAt,
}

impl TtlUnit {
    /// Recognizes an already upper-cased `SET` option name.
    fn parse(upper: &[u8]) -> Option<Self> {
        match upper {
            b"EX" => Some(Self::Ex),
            b"PX" => Some(Self::Px),
            b"EXAT" => Some(Self::ExAt),
            b"PXAT" => Some(Self::PxAt),
            _ => None,
        }
    }

    fn is_relative(self) -> bool {
        matches!(self, Self::Ex | Self::Px)
    }

    /// Absolute deadline in Unix milliseconds; `0` (already expired) for a
    /// non-positive value.
    ///
    /// A deadline outside the `i64` range is `None` when `strict` (a live
    /// command, which is rejected). Otherwise it is clamped, so that a log
    /// written before such values were rejected still replays.
    fn deadline_ms(self, value: i64, now_ms: u64, strict: bool) -> Option<u64> {
        let now = i64::try_from(now_ms).unwrap_or(i64::MAX);
        let exact = match self {
            Self::Ex => value.checked_mul(1000).and_then(|ms| ms.checked_add(now)),
            Self::Px => value.checked_add(now),
            Self::ExAt => value.checked_mul(1000),
            Self::PxAt => Some(value),
        };
        if strict && exact.is_none() {
            return None;
        }
        if value <= 0 {
            return Some(0);
        }
        Some(exact.map_or(i64::MAX as u64, |ms| ms.unsigned_abs()))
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
        b"EXPIRE" | b"PEXPIRE" if args.len() == 3 => {
            let unit = if cmd == b"EXPIRE" {
                TtlUnit::Ex
            } else {
                TtlUnit::Px
            };
            let abs_ms = unit.deadline_ms(parse_i64(args[2])?, now_ms, false)?;
            Some(vec![
                b"PEXPIREAT".to_vec(),
                args[1].to_vec(),
                abs_ms.to_string().into_bytes(),
            ])
        }
        b"SET" if args.len() > 3 => {
            // Only the last TTL flag took effect. Superseded ones are dropped
            // because their values were never validated and may not replay.
            let mut out: Vec<Vec<u8>> = args[..3].iter().map(|a| a.to_vec()).collect();
            let mut ttl: Option<(TtlUnit, &[u8])> = None;
            let mut i = 3usize;
            while i < args.len() {
                if let Some(ttl_flag) = TtlUnit::parse(&ascii_upper(args[i])) {
                    i += 1;
                    ttl = Some((ttl_flag, args.get(i)?));
                } else {
                    out.push(args[i].to_vec());
                }
                i += 1;
            }
            let (ttl_flag, raw) = ttl?;
            let abs_ms = ttl_flag.deadline_ms(parse_i64(raw)?, now_ms, false)?;
            out.push(b"PXAT".to_vec());
            out.push(abs_ms.to_string().into_bytes());
            Some(out)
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

        // Reads of already-synced keys and read-only EXEC on them remain
        // available while faulted; reads of the unlogged key fail closed.
        assert_ne!(aof_key_stripe(b"k1"), aof_key_stripe(b"k2"));
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"k1"]),
            b"$2\r\nv1\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"GET", b"k2"]),
            b"-ERR AOF append failed: injected append error\r\n"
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

        // Combined wildcard + class
        assert!(glob_match(b"user:*:[0-9]", b"user:alice:3"));
        assert!(!glob_match(b"user:*:[0-9]", b"user:alice:x"));
    }

    /// The `[...]` edge cases, each pinned against Valkey 8.1 by the
    /// differential harness (`glob_reversed_range`,
    /// `glob_close_bracket_first_in_class`, `glob_unclosed_bracket`,
    /// `glob_range_end_is_literal`, `glob_escape_edge_cases`).
    #[test]
    fn glob_match_bracket_edge_cases_follow_valkey() {
        // A reversed range swaps its endpoints.
        assert!(glob_match(b"[z-a]", b"m"));
        assert!(!glob_match(b"[^z-a]", b"m"));
        assert!(glob_match(b"[^z-a]", b"-"));

        // `]` straight after `[` closes an empty class, which matches nothing.
        assert!(!glob_match(b"[]a]", b"]"));
        assert!(!glob_match(b"[]a]", b"a"));
        assert!(!glob_match(b"[]]", b"]"));
        assert!(!glob_match(b"[]", b""));
        // `[^]` is an empty negated class: any one byte, then the rest is literal.
        assert!(glob_match(b"[^]a]", b"xa]"));
        assert!(!glob_match(b"[^]a]", b"b"));
        assert!(!glob_match(b"[^]a]", b"]"));
        // An escaped `]` is still a class member.
        assert!(glob_match(b"[\\]a]", b"]"));

        // An unclosed `[` takes the rest of the pattern as the class.
        assert!(glob_match(b"bad[abc", b"bada"));
        assert!(glob_match(b"bad[abc", b"badc"));
        assert!(!glob_match(b"bad[abc", b"bad[abc"));
        assert!(!glob_match(b"bad[abc", b"bad"));
        assert!(!glob_match(b"bad[", b"bad"));
        assert!(!glob_match(b"bad[", b"badx"));
        assert!(glob_match(b"bad[^", b"badx"));

        // The byte after `x-` is the range end even when it is `]`, so the
        // class stays open: `[a-]` is `]`..=`a`, without `-`.
        assert!(glob_match(b"[a-]", b"a"));
        assert!(glob_match(b"[a-]", b"]"));
        assert!(glob_match(b"[a-]", b"_"));
        assert!(!glob_match(b"[a-]", b"-"));
        assert!(glob_match(b"[^a-]", b"-"));
        assert!(!glob_match(b"[^a-]", b"]"));
        assert!(glob_match(b"[a-]]", b"]"));
        // A range end is not unescaped: `[a-\]` is `\`..=`a`, then closed.
        assert!(glob_match(b"[a-\\]", b"\\"));
        assert!(!glob_match(b"[a-\\]]", b"]"));
        assert!(glob_match(b"[a-\\]]", b"a]"));
        // An escaped byte is a member, never a range start.
        assert!(glob_match(b"[\\a-c]", b"-"));
        assert!(!glob_match(b"[\\a-c]", b"b"));
        // A leading `-`, and one with nothing after it, are plain members.
        assert!(glob_match(b"[-a]", b"-"));
        assert!(glob_match(b"[a-", b"-"));

        // A lone trailing backslash matches itself.
        assert!(glob_match(b"a\\", b"a\\"));
        assert!(!glob_match(b"a\\", b"a"));
        assert!(glob_match(b"*\\", b"xy\\"));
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
    fn auth_rejects_non_default_username_with_wrongpass() {
        let cfg = ServerConfig {
            requirepass: Some("s3cr3t".to_string()),
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();

        // 3-arg AUTH with non-default username must fail with the exact same
        // -WRONGPASS reply as a bad password (no user-existence leak).
        let mut conn_bad_pass = ConnState::new(false);
        let bad_pass = exec_cmd(&state, &mut conn_bad_pass, &[b"AUTH", b"default", b"wrong"]);
        assert_eq!(bad_pass, b"-WRONGPASS invalid password\r\n");
        assert!(!conn_bad_pass.authenticated);

        let mut conn_bad_user = ConnState::new(false);
        let bad_user = exec_cmd(
            &state,
            &mut conn_bad_user,
            &[b"AUTH", b"someuser", b"s3cr3t"],
        );
        assert_eq!(
            bad_user, bad_pass,
            "non-default username must return identical -WRONGPASS reply"
        );
        assert!(!conn_bad_user.authenticated);

        // HELLO 3 AUTH with non-default username must also fail with -WRONGPASS.
        let mut conn_hello = ConnState::new(false);
        let bad_hello = exec_cmd(
            &state,
            &mut conn_hello,
            &[b"HELLO", b"3", b"AUTH", b"someuser", b"s3cr3t"],
        );
        assert_eq!(bad_hello, bad_pass);
        assert!(!conn_hello.authenticated);

        // AUTH default <right password> succeeds.
        let mut conn_default = ConnState::new(false);
        let ok_default = exec_cmd(&state, &mut conn_default, &[b"AUTH", b"default", b"s3cr3t"]);
        assert_eq!(ok_default, b"+OK\r\n");
        assert!(conn_default.authenticated);

        // 2-arg AUTH <right password> still succeeds.
        let mut conn_2arg = ConnState::new(false);
        let ok_2arg = exec_cmd(&state, &mut conn_2arg, &[b"AUTH", b"s3cr3t"]);
        assert_eq!(ok_2arg, b"+OK\r\n");
        assert!(conn_2arg.authenticated);

        // HELLO 3 AUTH default <right password> still succeeds.
        let ok_hello = exec_cmd(
            &state,
            &mut conn_hello,
            &[b"HELLO", b"3", b"AUTH", b"default", b"s3cr3t"],
        );
        assert!(ok_hello.starts_with(b"%4\r\n"));
        assert!(conn_hello.authenticated);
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
    fn set_repeated_ttl_flag_last_value_wins_and_survives_replay() {
        /// Key, options, and the expected `PTTL` range.
        type Accepted<'a> = (&'a [u8], &'a [&'a [u8]], std::ops::RangeInclusive<i64>);

        let aof_path = std::env::temp_dir().join(format!(
            "expanse-kv-set-repeated-ttl-{}.aof",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&aof_path);
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        // Superseded values are never validated, so `abc` and `0` are accepted.
        let accepted: &[Accepted] = &[
            (
                b"ex_up",
                &[b"EX", b"100", b"ex", b"5000"],
                4_900_000..=5_000_000,
            ),
            (b"ex_down", &[b"EX", b"5000", b"EX", b"100"], 1..=100_000),
            (
                b"px",
                &[b"PX", b"100000", b"NX", b"PX", b"900000"],
                800_000..=900_000,
            ),
            (
                b"junk",
                &[b"EX", b"abc", b"EX", b"5000"],
                4_900_000..=5_000_000,
            ),
            (
                b"zero",
                &[b"EX", b"0", b"EX", b"5000"],
                4_900_000..=5_000_000,
            ),
            (
                b"exat",
                &[b"EXAT", b"abc", b"EXAT", b"4102444800"],
                1_000_000_000..=i64::MAX,
            ),
            (
                b"max",
                &[b"PXAT", b"9223372036854775807"],
                1_000_000_000..=i64::MAX,
            ),
            (b"keep", &[b"KEEPTTL", b"KEEPTTL"], -1..=-1),
        ];
        let rejected: &[&[&[u8]]] = &[
            &[b"EX", b"100", b"EX", b"0"],
            &[b"EX", b"100", b"EX", b"abc"],
            &[b"EX", b"9223372036854775807"],
            &[b"PX", b"9223372036854775807"],
            &[b"EXAT", b"9223372036854775807"],
            &[b"EX", b"100", b"EX"],
            &[b"EX", b"10", b"EX", b"10", b"PX", b"10"],
            &[b"EX", b"10", b"EX", b"10", b"KEEPTTL"],
            &[b"KEEPTTL", b"EX", b"10"],
            &[b"EXAT", b"4102444800", b"EX", b"10"],
        ];
        let check_ttls = |state: &ServerState| {
            for (key, _, want) in accepted {
                let pttl = state.engine.pttl(key);
                assert!(
                    want.contains(&pttl),
                    "{}: pttl {pttl} not in {want:?}",
                    String::from_utf8_lossy(key)
                );
            }
        };

        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        for (key, opts, _) in accepted {
            let cmd = [&[b"SET".as_slice(), key, b"v"], *opts].concat();
            assert_eq!(exec_cmd(&state, &mut conn, &cmd), b"+OK\r\n");
        }
        for opts in rejected {
            let cmd = [&[b"SET".as_slice(), b"bad", b"v"], *opts].concat();
            assert!(exec_cmd(&state, &mut conn, &cmd).starts_with(b"-ERR "));
        }
        assert_eq!(state.engine.get(b"bad").unwrap(), None);
        check_ttls(&state);
        drop(state);

        let replayed = ServerState::from_config(&cfg).expect("the log must replay");
        check_ttls(&replayed);
        drop(replayed);
        std::fs::remove_file(&aof_path).unwrap();
    }

    #[test]
    fn expire_deadline_overflow_is_rejected_and_keeps_the_key() {
        const MAX: &[u8] = b"9223372036854775807";
        const MIN: &[u8] = b"-9223372036854775808";
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);
        for (cmd, value) in [
            (b"EXPIRE".as_slice(), MAX),
            (b"EXPIRE", b"9223372036854775"), // fits only without the current time
            (b"EXPIRE", MIN),
            (b"PEXPIRE", MAX),
            (b"EXPIREAT", MAX),
            (b"EXPIREAT", b"9223372036854776"),
            (b"EXPIREAT", MIN),
        ] {
            exec_cmd(&state, &mut conn, &[b"SET", b"k", b"v"]);
            let reply = exec_cmd(&state, &mut conn, &[cmd, b"k", value]);
            let name = String::from_utf8_lossy(cmd).to_ascii_lowercase();
            assert_eq!(
                String::from_utf8(reply).unwrap(),
                format!("-ERR invalid expire time in '{name}' command\r\n")
            );
            assert_eq!(
                state.engine.pttl(b"k"),
                -1,
                "{name} must not change the key"
            );
        }
        for (cmd, value) in [
            (b"EXPIRE".as_slice(), b"9000000000000000".as_slice()),
            (b"PEXPIRE", b"9000000000000000000"),
            (b"EXPIREAT", b"9223372036854775"),
            (b"PEXPIREAT", MAX),
        ] {
            assert_eq!(exec_cmd(&state, &mut conn, &[cmd, b"k", value]), b":1\r\n");
            assert!(state.engine.pttl(b"k") > 1_000_000_000_000_000);
        }
        // Negative milliseconds never overflow, so the key is deleted.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"PEXPIRE", b"k", MIN]),
            b":1\r\n"
        );
        assert_eq!(state.engine.get(b"k").unwrap(), None);
    }

    #[test]
    fn legacy_aof_with_overflowing_deadlines_replays() {
        const MAX: &[u8] = b"9223372036854775807";
        let aof_path = std::env::temp_dir().join(format!(
            "expanse-kv-legacy-huge-ttl-{}.aof",
            std::process::id()
        ));
        let mut raw = Vec::new();
        encode_aof_command(&[b"SET", b"a", b"v"], &mut raw);
        encode_aof_command(&[b"EXPIREAT", b"a", MAX], &mut raw);
        encode_aof_command(&[b"SET", b"b", b"v", b"EXAT", MAX], &mut raw);
        std::fs::write(&aof_path, &raw).unwrap();
        let state = ServerState::from_config(&ServerConfig {
            aof_path: Some(aof_path.clone()),
            ..ServerConfig::default()
        })
        .expect("deadlines accepted by earlier versions must still replay");
        for key in [b"a", b"b"] {
            assert!(state.engine.pttl(key) > 1_000_000_000_000_000);
        }
        drop(state);
        std::fs::remove_file(&aof_path).unwrap();
    }

    #[test]
    fn transaction_commands_reject_extra_arguments() {
        const EXEC_ARITY: &[u8] = b"-EXECABORT Transaction discarded because of: \
                                    wrong number of arguments for 'exec' command\r\n";
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);
        let mut run = |args: &[&[u8]]| exec_cmd(&state, &mut conn, args);

        // Outside a transaction, nothing is started.
        assert!(run(&[b"MULTI", b"x"]).starts_with(b"-ERR wrong number of arguments"));
        assert!(run(&[b"DISCARD", b"x"]).starts_with(b"-ERR wrong number of arguments"));
        assert_eq!(run(&[b"EXEC", b"x"]), EXEC_ARITY);
        assert_eq!(run(&[b"SET", b"k", b"0"]), b"+OK\r\n");

        // `MULTI x` and `DISCARD x` leave it open and abort its `EXEC`.
        for cmd in [b"MULTI".as_slice(), b"DISCARD"] {
            run(&[b"MULTI"]);
            run(&[b"SET", b"k", b"1"]);
            assert!(run(&[cmd, b"x"]).starts_with(b"-ERR wrong number of arguments"));
            assert_eq!(run(&[b"PING"]), b"+QUEUED\r\n");
            assert!(run(&[b"EXEC"]).starts_with(b"-EXECABORT "));
        }
        // `EXEC x` ends it.
        run(&[b"MULTI"]);
        run(&[b"SET", b"k", b"1"]);
        assert_eq!(run(&[b"EXEC", b"x"]), EXEC_ARITY);
        assert!(run(&[b"EXEC"]).starts_with(b"-ERR EXEC without MULTI"));
        assert_eq!(run(&[b"GET", b"k"]), b"$1\r\n0\r\n");
    }

    #[test]
    fn nested_multi_aborts_the_transaction() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);
        for finish in [b"EXEC".as_slice(), b"DISCARD"] {
            exec_cmd(&state, &mut conn, &[b"MULTI"]);
            exec_cmd(&state, &mut conn, &[b"SET", b"k", b"1"]);
            assert!(exec_cmd(&state, &mut conn, &[b"MULTI"]).starts_with(b"-ERR "));
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", b"k", b"2"]),
                b"+QUEUED\r\n"
            );
            let reply = exec_cmd(&state, &mut conn, &[finish]);
            if finish == b"EXEC" {
                assert!(reply.starts_with(b"-EXECABORT "));
            } else {
                assert_eq!(reply, b"+OK\r\n");
            }
            assert_eq!(state.engine.get(b"k").unwrap(), None);
        }
        // The abort does not leak into the next transaction.
        exec_cmd(&state, &mut conn, &[b"MULTI"]);
        exec_cmd(&state, &mut conn, &[b"SET", b"k", b"3"]);
        assert_eq!(exec_cmd(&state, &mut conn, &[b"EXEC"]), b"*1\r\n+OK\r\n");
        assert_eq!(state.engine.get(b"k").unwrap(), Some(b"3".to_vec()));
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

    fn parse_scan_reply(raw: &[u8]) -> (String, Vec<Vec<u8>>) {
        use expanse_kv_core::resp::{ParseStatus, RespFrame, parse_frame};
        let ParseStatus::Complete { frame, .. } = parse_frame(raw).expect("valid RESP reply")
        else {
            panic!("incomplete RESP frame");
        };
        let RespFrame::Array(top) = frame else {
            panic!(
                "expected 2-element RESP array, got {:?}",
                String::from_utf8_lossy(raw)
            );
        };
        assert_eq!(top.len(), 2);
        let RespFrame::BulkString(cur_bytes) = &top[0] else {
            panic!("expected bulk string cursor");
        };
        let RespFrame::Array(items) = &top[1] else {
            panic!("expected array of items");
        };
        let cur = String::from_utf8(cur_bytes.to_vec()).expect("utf8 cursor");
        let out = items
            .iter()
            .map(|f| match f {
                RespFrame::BulkString(b) => b.to_vec(),
                _ => panic!("expected bulk string item"),
            })
            .collect();
        (cur, out)
    }

    #[test]
    fn scan_and_hscan_numeric_cursors_under_concurrent_inserts_and_deletes() {
        use std::collections::HashSet;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let state = Arc::new(ServerState::from_config(&ServerConfig::default()).unwrap());
        let mut setup_conn = ConnState::new(true);
        setup_conn.id = 1;

        // Stable keys/fields present throughout the entire scan.
        let stable_keys: Vec<Vec<u8>> = (0..120u32)
            .map(|i| format!("stable:k:{i:04}").into_bytes())
            .collect();
        for k in &stable_keys {
            assert_eq!(
                exec_cmd(&state, &mut setup_conn, &[b"SET", k.as_slice(), b"v"]),
                b"+OK\r\n"
            );
        }
        let stable_fields: Vec<Vec<u8>> = (0..120u32)
            .map(|i| format!("stable:f:{i:04}").into_bytes())
            .collect();
        for f in &stable_fields {
            let _ = exec_cmd(
                &state,
                &mut setup_conn,
                &[b"HSET", b"myhash", f.as_slice(), b"hv"],
            );
        }

        let stop = Arc::new(AtomicBool::new(false));
        let st_w = Arc::clone(&state);
        let stop_w = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut wconn = ConnState::new(true);
            wconn.id = 50;
            let mut round = 0u64;
            while !stop_w.load(Ordering::Relaxed) {
                let k = format!("churn:k:{}", round % 64).into_bytes();
                let f = format!("churn:f:{}", round % 64).into_bytes();
                if (round & 1) == 0 {
                    let _ = exec_cmd(&st_w, &mut wconn, &[b"SET", &k, b"v"]);
                    let _ = exec_cmd(&st_w, &mut wconn, &[b"HSET", b"myhash", &f, b"v"]);
                } else {
                    let _ = exec_cmd(&st_w, &mut wconn, &[b"DEL", &k]);
                    let _ = exec_cmd(&st_w, &mut wconn, &[b"HDEL", b"myhash", &f]);
                }
                round += 1;
            }
        });

        // Full SCAN iteration.
        let mut scan_conn = ConnState::new(true);
        scan_conn.id = 2;
        let mut cur = "0".to_string();
        let mut seen_keys = HashSet::new();
        let mut pages = 0usize;
        loop {
            let out = exec_cmd(
                &state,
                &mut scan_conn,
                &[b"SCAN", cur.as_bytes(), b"COUNT", b"5"],
            );
            let (next_cur, items) = parse_scan_reply(&out);
            pages += 1;
            for k in items {
                seen_keys.insert(k);
            }
            if next_cur == "0" {
                break;
            }
            let id: u64 = next_cur.parse().expect("SCAN cursor must be decimal u64");
            assert!(id > 0 && id <= crate::cursor::MAX_CURSOR_ID);
            cur = next_cur;
        }
        assert!(pages > 5);
        for k in &stable_keys {
            assert!(
                seen_keys.contains(k),
                "stable key {:?} missed during concurrent SCAN",
                String::from_utf8_lossy(k)
            );
        }

        // Full HSCAN iteration.
        let mut hcur = "0".to_string();
        let mut seen_fields = HashSet::new();
        let mut hpages = 0usize;
        loop {
            let out = exec_cmd(
                &state,
                &mut scan_conn,
                &[b"HSCAN", b"myhash", hcur.as_bytes(), b"COUNT", b"5"],
            );
            let (next_cur, items) = parse_scan_reply(&out);
            hpages += 1;
            for pair in items.as_chunks::<2>().0 {
                seen_fields.insert(pair[0].clone());
            }
            if next_cur == "0" {
                break;
            }
            let id: u64 = next_cur.parse().expect("HSCAN cursor must be decimal u64");
            assert!(id > 0 && id <= crate::cursor::MAX_CURSOR_ID);
            hcur = next_cur;
        }
        assert!(hpages > 5);
        for f in &stable_fields {
            assert!(
                seen_fields.contains(f),
                "stable field {:?} missed during concurrent HSCAN",
                String::from_utf8_lossy(f)
            );
        }

        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();

        // Accounting returns to zero when all scans finish (no leak).
        let tbl = state.cursors.lock().unwrap();
        assert_eq!(tbl.len(), 0);
        assert_eq!(tbl.total_bytes(), 0);
        assert_eq!(tbl.tracked_conns(), 0);
    }

    #[test]
    fn scan_cursor_wrong_namespace_wrong_key_unknown_and_restart() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn = ConnState::new(true);
        conn.id = 1;
        for i in 0..20u32 {
            let k = format!("k:{i:03}").into_bytes();
            let _ = exec_cmd(&state, &mut conn, &[b"SET", &k, b"v"]);
            let _ = exec_cmd(&state, &mut conn, &[b"HSET", b"h1", &k, b"v"]);
            let _ = exec_cmd(&state, &mut conn, &[b"HSET", b"h2", &k, b"v"]);
        }

        let (scan_cur, _) = parse_scan_reply(&exec_cmd(
            &state,
            &mut conn,
            &[b"SCAN", b"0", b"COUNT", b"2"],
        ));
        let (h1_cur, _) = parse_scan_reply(&exec_cmd(
            &state,
            &mut conn,
            &[b"HSCAN", b"h1", b"0", b"COUNT", b"2"],
        ));
        assert_ne!(scan_cur, "0");
        assert_ne!(h1_cur, "0");

        // Wrong namespace: SCAN cursor in HSCAN, HSCAN cursor in SCAN.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"HSCAN", b"h1", scan_cur.as_bytes()]),
            b"-ERR invalid cursor\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SCAN", h1_cur.as_bytes()]),
            b"-ERR invalid cursor\r\n"
        );
        // Wrong hash key: h1 cursor in h2.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"HSCAN", b"h2", h1_cur.as_bytes()]),
            b"-ERR invalid cursor\r\n"
        );
        // Unknown numeric cursor.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SCAN", b"999999999"]),
            b"-ERR invalid cursor\r\n"
        );
        // Restart (new ServerState with empty CursorTable) rejects pre-restart cursor.
        let restarted = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn2 = ConnState::new(true);
        conn2.id = 1;
        assert_eq!(
            exec_cmd(&restarted, &mut conn2, &[b"SCAN", scan_cur.as_bytes()]),
            b"-ERR invalid cursor\r\n"
        );
    }

    #[test]
    fn scan_cursor_legacy_text_input_cross_conn_resume_and_disconnect() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        let mut conn1 = ConnState::new(true);
        conn1.id = 11;
        for i in 0..15u32 {
            let k = format!("key:{i:02}").into_bytes();
            let _ = exec_cmd(&state, &mut conn1, &[b"SET", &k, b"v"]);
        }

        // Legacy 1:<hex> input is still accepted and returns a numeric next cursor.
        let legacy = crate::cursor::encode_legacy_cursor(b"key:03");
        let (num_cur, items) = parse_scan_reply(&exec_cmd(
            &state,
            &mut conn1,
            &[b"SCAN", legacy.as_bytes(), b"COUNT", b"3"],
        ));
        assert!(!items.is_empty());
        assert_ne!(num_cur, "0");
        let _: u64 = num_cur
            .parse()
            .expect("numeric next cursor after legacy input");

        // Drop conn1 (simulating disconnect) and resume on pooled conn2.
        drop(conn1);
        let mut conn2 = ConnState::new(true);
        conn2.id = 22;
        let (next_cur, items2) = parse_scan_reply(&exec_cmd(
            &state,
            &mut conn2,
            &[b"SCAN", num_cur.as_bytes(), b"COUNT", b"3"],
        ));
        assert!(!items2.is_empty());
        assert_ne!(next_cur, "0");
        {
            let tbl = state.cursors.lock().unwrap();
            assert_eq!(tbl.conn_entries(11), 1);
            assert_eq!(tbl.conn_entries(22), 1);
        }
        // Finish scan on conn2 -> accounting returns to zero.
        let mut cur = next_cur;
        while cur != "0" {
            let (nc, _) = parse_scan_reply(&exec_cmd(
                &state,
                &mut conn2,
                &[b"SCAN", cur.as_bytes(), b"COUNT", b"100"],
            ));
            cur = nc;
        }
        let tbl = state.cursors.lock().unwrap();
        assert_eq!(tbl.len(), 0);
        assert_eq!(tbl.total_bytes(), 0);
        assert_eq!(tbl.tracked_conns(), 0);
    }

    #[test]
    fn scan_cursor_oversized_key_falls_back_to_legacy_and_completes() {
        let state = ServerState::from_config(&ServerConfig::default()).unwrap();
        // Configure a small per-entry limit to exercise the oversized fallback cleanly.
        *state.cursors.lock().unwrap() =
            crate::cursor::CursorTable::with_limits(64, 4096, 32, 1024, 32);

        let mut conn = ConnState::new(true);
        conn.id = 1;
        let _ = exec_cmd(&state, &mut conn, &[b"SET", b"a_short", b"v"]);
        let long_key = vec![b'b'; 48];
        let _ = exec_cmd(&state, &mut conn, &[b"SET", &long_key, b"v"]);
        let _ = exec_cmd(&state, &mut conn, &[b"SET", b"c_short", b"v"]);

        let mut cur = "0".to_string();
        let mut saw_legacy_fallback = false;
        let mut seen = Vec::new();
        loop {
            let (nc, items) = parse_scan_reply(&exec_cmd(
                &state,
                &mut conn,
                &[b"SCAN", cur.as_bytes(), b"COUNT", b"1"],
            ));
            seen.extend(items);
            if nc.starts_with("1:") {
                saw_legacy_fallback = true;
            }
            if nc == "0" {
                break;
            }
            cur = nc;
        }
        assert!(
            saw_legacy_fallback,
            "expected legacy 1:<hex> fallback for oversized key"
        );
        assert!(seen.contains(&b"a_short".to_vec()));
        assert!(seen.contains(&long_key));
        assert!(seen.contains(&b"c_short".to_vec()));
    }

    #[test]
    fn scan_concurrent_scanners_and_multi_exec_no_deadlock_with_tx_gate() {
        use std::sync::Arc;

        let state = Arc::new(ServerState::from_config(&ServerConfig::default()).unwrap());
        let mut init_conn = ConnState::new(true);
        init_conn.id = 1;
        for i in 0..80u32 {
            let k = format!("tx:k:{i:03}").into_bytes();
            let _ = exec_cmd(&state, &mut init_conn, &[b"SET", &k, b"v"]);
        }

        let mut handles = Vec::new();
        // 4 concurrent SCAN/HSCAN threads.
        for t in 0..4u64 {
            let st = Arc::clone(&state);
            handles.push(std::thread::spawn(move || {
                let mut c = ConnState::new(true);
                c.id = 100 + t;
                c.worker_stripe = t as usize;
                for _ in 0..5 {
                    let mut cur = "0".to_string();
                    loop {
                        let (nc, _) = parse_scan_reply(&exec_cmd(
                            &st,
                            &mut c,
                            &[b"SCAN", cur.as_bytes(), b"COUNT", b"4"],
                        ));
                        if nc == "0" {
                            break;
                        }
                        cur = nc;
                    }
                }
            }));
        }
        // 2 concurrent MULTI/EXEC writers acquiring exclusive tx_gate + SCAN inside MULTI.
        for t in 0..2u64 {
            let st = Arc::clone(&state);
            handles.push(std::thread::spawn(move || {
                let mut c = ConnState::new(true);
                c.id = 200 + t;
                c.worker_stripe = (4 + t) as usize;
                for i in 0..30u32 {
                    let k = format!("tx:m:{t}:{i}").into_bytes();
                    assert_eq!(exec_cmd(&st, &mut c, &[b"MULTI"]), b"+OK\r\n");
                    assert_eq!(exec_cmd(&st, &mut c, &[b"SET", &k, b"v"]), b"+QUEUED\r\n");
                    assert_eq!(
                        exec_cmd(&st, &mut c, &[b"SCAN", b"0", b"COUNT", b"5"]),
                        b"+QUEUED\r\n"
                    );
                    let out = exec_cmd(&st, &mut c, &[b"EXEC"]);
                    assert!(out.starts_with(b"*2\r\n"));
                }
            }));
        }
        for h in handles {
            h.join().expect("thread panicked or deadlocked");
        }
    }

    fn snapshot_full_keyspace(
        engine: &expanse_kv_engine::Engine,
    ) -> Vec<(Vec<u8>, String, Vec<u8>)> {
        use expanse_kv_engine::KeyType;

        let mut cursor: Option<Vec<u8>> = None;
        let mut keys: Vec<Vec<u8>> = Vec::new();
        loop {
            let page = engine.scan(cursor.as_deref(), b"", 256);
            keys.extend(page.items);
            if page.next_cursor.is_none() {
                break;
            }
            cursor = page.next_cursor;
        }
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            let Some(ty) = engine.key_type(&k) else {
                continue;
            };
            let ty_str = ty.as_str().to_string();
            let repr = match ty {
                KeyType::String => engine.get(&k).unwrap().unwrap_or_default(),
                KeyType::Hash => {
                    let mut hcursor: Option<Vec<u8>> = None;
                    let mut fields: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                    loop {
                        let page = engine.hscan(&k, hcursor.as_deref(), 256).unwrap();
                        fields.extend(page.items);
                        if page.next_cursor.is_none() {
                            break;
                        }
                        hcursor = page.next_cursor;
                    }
                    fields.sort();
                    let mut b = Vec::new();
                    for (f, v) in fields {
                        b.extend_from_slice(&f);
                        b.push(b'=');
                        b.extend_from_slice(&v);
                        b.push(b';');
                    }
                    b
                }
                KeyType::ZSet => {
                    let members = engine.zrange_by_rank(&k, 0, -1, false).unwrap();
                    let mut b = Vec::new();
                    for (m, s) in members {
                        b.extend_from_slice(&m);
                        b.push(b':');
                        b.extend_from_slice(s.to_bits().to_le_bytes().as_slice());
                        b.push(b';');
                    }
                    b
                }
                KeyType::Bitmap => {
                    let count = engine.bitcount(&k).unwrap();
                    count.to_le_bytes().to_vec()
                }
            };
            out.push((k, ty_str, repr));
        }
        out
    }

    #[test]
    fn aof_logs_evictions_and_replays_identical_state() {
        use expanse_kv_core::resp::{ParseStatus, RespFrame, parse_frame};
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-aof-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        for policy in [EvictionPolicy::AllKeysLru, EvictionPolicy::VolatileTtl] {
            let aof_path = dir.join(format!("evict-{policy:?}.aof"));
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                engine: EngineConfig {
                    max_memory: 24 * 1024,
                    eviction_policy: policy,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let state = ServerState::from_config(&cfg).unwrap();
            let mut conn = ConnState::new(true);

            let val = vec![b'x'; 1024];
            let mut inserted: Vec<Vec<u8>> = Vec::new();
            for i in 0..60u32 {
                let key = format!("k:{i:03}").into_bytes();
                let resp = if policy == EvictionPolicy::VolatileTtl {
                    let ttl = format!("{}", 60_000 + i * 1000).into_bytes();
                    exec_cmd(&state, &mut conn, &[b"SET", &key, &val, b"PX", &ttl])
                } else {
                    exec_cmd(&state, &mut conn, &[b"SET", &key, &val])
                };
                assert_eq!(
                    resp, b"+OK\r\n",
                    "SET failed for {policy:?} i={i}: {resp:?}"
                );
                inserted.push(key);
            }

            // Confirm at least one key was actually evicted.
            let evicted_keys: Vec<Vec<u8>> = inserted
                .iter()
                .filter(|k| state.engine.get(k).unwrap().is_none())
                .cloned()
                .collect();
            assert!(
                !evicted_keys.is_empty(),
                "expected evictions under {policy:?} maxmemory"
            );

            // Reuse an evicted string key as a Hash, and another as a ZSet,
            // plus exercise INCRBY/SETBIT under eviction pressure.
            let reuse_hash = &evicted_keys[0];
            let hresp = exec_cmd(&state, &mut conn, &[b"HSET", reuse_hash, b"f1", b"v1"]);
            assert_eq!(hresp, b":1\r\n", "HSET reuse failed: {hresp:?}");

            if evicted_keys.len() > 1 {
                let reuse_zset = &evicted_keys[1];
                let zresp = exec_cmd(&state, &mut conn, &[b"ZADD", reuse_zset, b"1.5", b"m1"]);
                assert_eq!(zresp, b":1\r\n", "ZADD reuse failed: {zresp:?}");
            }
            if evicted_keys.len() > 2 {
                let reuse_ctr = &evicted_keys[2];
                let iresp = exec_cmd(&state, &mut conn, &[b"INCRBY", reuse_ctr, b"7"]);
                assert_eq!(iresp, b":7\r\n", "INCRBY reuse failed: {iresp:?}");
            }
            if evicted_keys.len() > 3 {
                let reuse_bmp = &evicted_keys[3];
                let bresp = exec_cmd(&state, &mut conn, &[b"SETBIT", reuse_bmp, b"12", b"1"]);
                assert_eq!(bresp, b":0\r\n", "SETBIT reuse failed: {bresp:?}");
            }

            let live_snap = snapshot_full_keyspace(&state.engine);
            drop(state);

            // Verify AOF contains explicit DEL commands.
            let raw_aof = std::fs::read(&aof_path).unwrap();
            assert!(
                raw_aof.windows(7).any(|w| w == b"$3\r\nDEL"),
                "expected DEL frames in AOF for {policy:?}"
            );

            // Replay with max_memory = 0 (noeviction): exact parity with live state.
            let replay_cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            let replayed_snap = snapshot_full_keyspace(&replayed.engine);
            assert_eq!(
                replayed_snap, live_snap,
                "AOF replay diverged from live state for {policy:?}"
            );

            // Mutant / discrimination check: remove all DEL commands from a copy of
            // the AOF and verify replay diverges (ghost keys reappear and/or HSET
            // reuse hits WrongType).
            let mut stripped = Vec::new();
            let mut pos = 0;
            while pos < raw_aof.len() {
                let ParseStatus::Complete { frame, consumed } =
                    parse_frame(&raw_aof[pos..]).unwrap()
                else {
                    break;
                };
                let is_del = matches!(
                    &frame,
                    RespFrame::Array(args)
                        if matches!(args.first(), Some(RespFrame::BulkString(c)) if c.eq_ignore_ascii_case(b"DEL"))
                );
                if !is_del {
                    stripped.extend_from_slice(&raw_aof[pos..pos + consumed]);
                }
                pos += consumed;
            }
            let stripped_path = dir.join(format!("stripped-{policy:?}.aof"));
            std::fs::write(&stripped_path, &stripped).unwrap();
            let stripped_cfg = ServerConfig {
                aof_path: Some(stripped_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let stripped_state = ServerState::from_config(&stripped_cfg).unwrap();
            let stripped_snap = snapshot_full_keyspace(&stripped_state.engine);
            assert_ne!(
                stripped_snap, live_snap,
                "stripped AOF without eviction DELs must diverge from live state"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_eviction_inside_multi_exec_is_logged_and_replayed_atomically() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-multi-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("multi.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 20 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);

        let val = vec![b'm'; 1024];
        for i in 0..16u32 {
            let key = format!("pre:{i:02}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                b"+OK\r\n"
            );
        }

        // Now run a MULTI/EXEC that pushes past maxmemory and triggers eviction inside EXEC.
        assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        for i in 0..20u32 {
            let key = format!("tx:{i:02}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                b"+QUEUED\r\n"
            );
        }
        let exec_resp = exec_cmd(&state, &mut conn, &[b"EXEC"]);
        assert!(
            exec_resp.starts_with(b"*20\r\n"),
            "unexpected EXEC: {exec_resp:?}"
        );

        let live_snap = snapshot_full_keyspace(&state.engine);
        drop(state);

        // Verify replay matches live state exactly.
        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live_snap);

        // Append an incomplete trailing MULTI with a DEL + SET and verify rollback.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&aof_path)
                .unwrap();
            f.write_all(b"*1\r\n$5\r\nMULTI\r\n*2\r\n$3\r\nDEL\r\n$5\r\ntx:19\r\n")
                .unwrap();
        }
        let replayed_trunc = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed_trunc.engine), live_snap);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_eviction_fault_latch_before_and_after_apply() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-fault-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("fault.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 16 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_append = Arc::new(AtomicBool::new(false));
        let fail_append_hook = Arc::clone(&fail_append);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Append && fail_append_hook.load(Ordering::SeqCst) {
                return Err("injected disk full".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        let val = vec![b'f'; 1024];
        for i in 0..14u32 {
            let key = format!("k:{i:02}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                b"+OK\r\n"
            );
        }

        // Inject an AOF I/O fault on the next flush (during an eviction-triggering SET).
        fail_append.store(true, Ordering::SeqCst);

        let mut faulted = false;
        for i in 14..40u32 {
            let key = format!("k:{i:02}").into_bytes();
            let resp = exec_cmd(&state, &mut conn, &[b"SET", &key, &val]);
            if resp.starts_with(b"-ERR AOF append failed") {
                faulted = true;
                break;
            }
        }
        assert!(faulted, "expected AOF append fault during eviction write");

        // Subsequent write MUST be rejected before mutating memory or evicting.
        let snap_after_fault = snapshot_full_keyspace(&state.engine);
        let rejected = exec_cmd(&state, &mut conn, &[b"SET", b"after_fault", &val]);
        assert!(
            rejected.starts_with(b"-ERR AOF is in error state"),
            "expected fault latch rejection, got: {rejected:?}"
        );
        assert_eq!(snapshot_full_keyspace(&state.engine), snap_after_fault);

        // Clear fault hook and recover via BGREWRITEAOF.
        fail_append.store(false, Ordering::SeqCst);
        let rw = exec_cmd(&state, &mut conn, &[b"BGREWRITEAOF"]);
        assert!(
            rw.starts_with(b"+Background"),
            "BGREWRITEAOF failed: {rw:?}"
        );

        // Writes succeed again and replay matches live state.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"post_recovery", b"ok"]),
            b"+OK\r\n"
        );
        let live_snap = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live_snap);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_eviction_concurrent_writers_and_bgrewriteaof_replay_parity() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-conc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        for policy in [FsyncPolicy::EverySec, FsyncPolicy::Always] {
            let aof_path = dir.join(format!("conc-{policy:?}.aof"));
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: policy,
                engine: EngineConfig {
                    max_memory: 32 * 1024,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 4,
                },
                ..ServerConfig::default()
            };
            let state = Arc::new(ServerState::from_config(&cfg).unwrap());
            let stop = Arc::new(AtomicBool::new(false));

            let mut handles = Vec::new();
            let iters = if policy == FsyncPolicy::Always {
                35
            } else {
                120
            };
            for t in 0..4usize {
                let st = Arc::clone(&state);
                handles.push(std::thread::spawn(move || {
                    let mut conn = ConnState::new(true);
                    let val = vec![b'a' + (t as u8); 1024];
                    for i in 0..iters {
                        let key = format!("w{t}:{i:03}").into_bytes();
                        let r = exec_cmd(&st, &mut conn, &[b"SET", &key, &val]);
                        assert_eq!(r, b"+OK\r\n", "concurrent SET failed: {r:?}");
                    }
                }));
            }

            let rw_state = Arc::clone(&state);
            let rw_stop = Arc::clone(&stop);
            let rw_handle = std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                while !rw_stop.load(Ordering::Acquire) {
                    let r = exec_cmd(&rw_state, &mut conn, &[b"BGREWRITEAOF"]);
                    assert!(r.starts_with(b"+Background"), "rewrite failed: {r:?}");
                    std::thread::yield_now();
                }
            });

            for h in handles {
                h.join().unwrap();
            }
            stop.store(true, Ordering::Release);
            rw_handle.join().unwrap();

            assert!(
                state.aof_eviction_concurrent_total.load(Ordering::Relaxed) > 0,
                "expected concurrent Option D eviction invocations under {policy:?}"
            );
            state.flush_aof().unwrap();
            let live_snap = snapshot_full_keyspace(&state.engine);
            drop(state);

            let replay_cfg = ServerConfig {
                aof_path: Some(aof_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 4,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            assert_eq!(
                snapshot_full_keyspace(&replayed.engine),
                live_snap,
                "concurrent eviction + rewrite replay diverged for {policy:?}"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_replay_eviction_reconciliation_handles_absent_and_rebuilt_keys() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-replay-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("replay_reconcile.aof");

        // First, write a large AOF with no maxmemory limit.
        {
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let state = ServerState::from_config(&cfg).unwrap();
            let mut conn = ConnState::new(true);
            let val = vec![b'r'; 1024];
            for i in 0..50u32 {
                let key = format!("rk:{i:02}").into_bytes();
                assert_eq!(
                    exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                    b"+OK\r\n"
                );
            }
            // Rewrite early keys as a Hash at the end so if they were evicted mid-replay
            // and then rebuilt, reconciliation must emit MULTI { DEL k; HSET ... } EXEC.
            for i in 0..5u32 {
                let key = format!("rk:{i:02}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"DEL", &key]), b":1\r\n");
                assert_eq!(
                    exec_cmd(&state, &mut conn, &[b"HSET", &key, b"hf", b"hv"]),
                    b":1\r\n"
                );
            }
        }

        // Now start a server with a smaller max_memory so replay itself evicts keys
        // and reconciles them into the AOF before serving.
        let tight_cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 20 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let tight_state = ServerState::from_config(&tight_cfg).unwrap();
        let tight_snap = snapshot_full_keyspace(&tight_state.engine);
        assert!(
            tight_snap.len() < 50,
            "expected replay under tight maxmemory to evict some keys (got {})",
            tight_snap.len()
        );
        drop(tight_state);

        // Second replay with max_memory = 0 (noeviction): MUST match tight_snap exactly!
        let unlimited_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&unlimited_cfg).unwrap();
        assert_eq!(
            snapshot_full_keyspace(&replayed.engine),
            tight_snap,
            "second replay with unlimited memory must match post-reconciliation state"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_eviction_disabled_when_aof_is_none_and_amortized_when_enabled() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        // 1. Without AOF: defer_eviction is false and slow-path counter stays 0.
        let no_aof_cfg = ServerConfig {
            aof_path: None,
            engine: EngineConfig {
                max_memory: 24 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let no_aof = ServerState::from_config(&no_aof_cfg).unwrap();
        let mut conn = ConnState::new(true);
        let val = vec![b'n'; 1024];
        for i in 0..50u32 {
            let key = format!("na:{i:02}").into_bytes();
            assert_eq!(
                exec_cmd(&no_aof, &mut conn, &[b"SET", &key, &val]),
                b"+OK\r\n"
            );
        }
        assert_eq!(
            no_aof.aof_eviction_concurrent_total.load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            no_aof.aof_eviction_slow_path_total.load(Ordering::Relaxed),
            0
        );

        // 2. With AOF + 256 KiB maxmemory: steady-state 1 KiB SETs must be
        //    handled on the concurrent `tx_gate.read()` path with ZERO
        //    exclusive `tx_gate.write()` slow-path fallbacks, while a large
        //    value exceeding the bounded concurrent budget falls back cleanly.
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-amort-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("amort.aof");
        let aof_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 256 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&aof_cfg).unwrap();
        let mut conn = ConnState::new(true);
        // Fill past 256 KiB, then run 100 steady-state SETs.
        for i in 0..260u32 {
            let key = format!("fill:{i:03}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                b"+OK\r\n"
            );
        }
        let slow_before = state.aof_eviction_slow_path_total.load(Ordering::Relaxed);
        let conc_before = state.aof_eviction_concurrent_total.load(Ordering::Relaxed);
        for i in 0..100u32 {
            let key = format!("steady:{i:03}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &key, &val]),
                b"+OK\r\n"
            );
        }
        let slow_hits = state.aof_eviction_slow_path_total.load(Ordering::Relaxed) - slow_before;
        let conc_hits = state.aof_eviction_concurrent_total.load(Ordering::Relaxed) - conc_before;
        assert_eq!(
            slow_hits, 0,
            "steady-state 1 KiB SETs should evict concurrently without tx_gate.write() slow path"
        );
        assert!(
            conc_hits > 0,
            "expected concurrent Option D evictions over 100 steady 1 KiB SETs"
        );

        // Large-value fallback (> 16 * 1 KiB victims) enters exclusive slow path.
        let big_val = vec![b'B'; 40 * 1024];
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"big:key", &big_val]),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"big:trigger", b"1"]),
            b"+OK\r\n"
        );
        assert!(
            state.aof_eviction_slow_path_total.load(Ordering::Relaxed) > slow_before,
            "oversized insertion exceeding bounded concurrent victim budget must fall back to slow path"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_mset_larger_than_maxmemory_replays_identically_plain_and_in_multi() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-mset-large-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        for in_multi in [false, true] {
            let aof_path = dir.join(format!("mset-large-multi-{in_multi}.aof"));
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                engine: EngineConfig {
                    max_memory: 60 * 1024,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let state = ServerState::from_config(&cfg).unwrap();
            let mut conn = ConnState::new(true);

            // Fill cache to maxmemory first.
            let fill_val = vec![b'f'; 1500];
            for i in 0..50u32 {
                let k = format!("fill:{i:03}").into_bytes();
                assert_eq!(
                    exec_cmd(&state, &mut conn, &[b"SET", &k, &fill_val]),
                    b"+OK\r\n"
                );
            }

            // Build a single 100-pair MSET (150 KB > 60 KB limit) so later pairs
            // in the same MSET evict earlier pairs from the same MSET.
            let mut owned_args: Vec<Vec<u8>> = Vec::with_capacity(1 + 200);
            owned_args.push(b"MSET".to_vec());
            let mset_val = vec![b'm'; 1500];
            for i in 0..100u32 {
                owned_args.push(format!("mk:{i:03}").into_bytes());
                owned_args.push(mset_val.clone());
            }
            let arg_refs: Vec<&[u8]> = owned_args.iter().map(Vec::as_slice).collect();

            if in_multi {
                assert_eq!(exec_cmd(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
                assert_eq!(exec_cmd(&state, &mut conn, &arg_refs), b"+QUEUED\r\n");
                assert_eq!(exec_cmd(&state, &mut conn, &[b"EXEC"]), b"*1\r\n+OK\r\n");
            } else {
                assert_eq!(exec_cmd(&state, &mut conn, &arg_refs), b"+OK\r\n");
            }

            let live_snap = snapshot_full_keyspace(&state.engine);
            assert!(
                live_snap.len() < 100,
                "expected 100-pair 150 KB MSET under 60 KB limit to evict earlier pairs (got {})",
                live_snap.len()
            );
            drop(state);

            // Replay with unlimited memory: must match live_snap identically.
            let replay_cfg = ServerConfig {
                aof_path: Some(aof_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            let replayed_snap = snapshot_full_keyspace(&replayed.engine);
            assert_eq!(
                replayed_snap.len(),
                live_snap.len(),
                "in_multi={in_multi}: replay key count diverged ({} != {})",
                replayed_snap.len(),
                live_snap.len()
            );
            assert_eq!(
                replayed_snap, live_snap,
                "in_multi={in_multi}: MSET replay diverged from live state"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_mset_concurrent_mget_has_zero_torn_reads_under_eviction() {
        use expanse_kv_core::resp::{ParseStatus, RespFrame, parse_frame};
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-mset-torn-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("mset-torn.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 48 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let state = Arc::new(ServerState::from_config(&cfg).unwrap());
        let stop = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::new();
        // 2 MSET writers atomically flipping 4 keys to the same generation tag.
        for w in 0..2u32 {
            let st = Arc::clone(&state);
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for step in 0..250u32 {
                    let tag = format!("w{w}:g{step:04}").into_bytes();
                    let r = exec_cmd(
                        &st,
                        &mut conn,
                        &[
                            b"MSET", b"grp:0", &tag, b"grp:1", &tag, b"grp:2", &tag, b"grp:3", &tag,
                        ],
                    );
                    assert_eq!(r, b"+OK\r\n");
                }
            }));
        }

        // 2 filler writers constantly triggering eviction.
        for f in 0..2u32 {
            let st = Arc::clone(&state);
            let s = Arc::clone(&stop);
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                let val = vec![b'z'; 1024];
                let mut i = 0u32;
                while !s.load(Ordering::Acquire) {
                    let k = format!("pad:{f}:{i:05}").into_bytes();
                    let _ = exec_cmd(&st, &mut conn, &[b"SET", &k, &val]);
                    i = i.wrapping_add(1);
                }
            }));
        }

        // Reader verifying zero torn MGET reads across grp:0..grp:3.
        let r_state = Arc::clone(&state);
        let r_stop = Arc::clone(&stop);
        let reader_handle = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let mut reads = 0usize;
            while !r_stop.load(Ordering::Acquire) {
                let raw = exec_cmd(
                    &r_state,
                    &mut conn,
                    &[b"MGET", b"grp:0", b"grp:1", b"grp:2", b"grp:3"],
                );
                let ParseStatus::Complete {
                    frame: RespFrame::Array(items),
                    ..
                } = parse_frame(&raw).unwrap()
                else {
                    panic!("unexpected MGET reply: {raw:?}");
                };
                let present: Vec<&[u8]> = items
                    .iter()
                    .filter_map(|it| match it {
                        RespFrame::BulkString(b) => Some(*b),
                        _ => None,
                    })
                    .collect();
                if present.len() >= 2 {
                    for w in present.windows(2) {
                        assert_eq!(
                            w[0],
                            w[1],
                            "torn MSET observed via MGET: {:?}",
                            present
                                .iter()
                                .map(|b| String::from_utf8_lossy(b))
                                .collect::<Vec<_>>()
                        );
                    }
                }
                reads += 1;
            }
            reads
        });

        for h in handles.drain(..2) {
            h.join().unwrap();
        }
        stop.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        let reads = reader_handle.join().unwrap();
        assert!(reads > 0, "expected concurrent MGET reads");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_mset_partial_oom_under_volatile_ttl_logs_applied_pairs() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-mset-part-oom-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("part-oom.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 20 * 1024,
                eviction_policy: EvictionPolicy::VolatileTtl,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);

        // Fill most of the 20 KB budget with non-volatile keys (cannot be evicted
        // under volatile-ttl), leaving room for only a few pairs of an MSET.
        let val = vec![b'p'; 1500];
        let mut filled = 0u32;
        for i in 0..20u32 {
            let k = format!("nv:{i:02}").into_bytes();
            let r = exec_cmd(&state, &mut conn, &[b"SET", &k, &val]);
            if r != b"+OK\r\n" {
                break;
            }
            filled += 1;
        }
        // Delete 2 keys so the upcoming 10-pair MSET applies >=2 pairs and then hits OOM.
        assert!(filled >= 2);
        for i in 0..2u32 {
            let k = format!("nv:{i:02}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"DEL", &k]), b":1\r\n");
        }

        let mut owned_args: Vec<Vec<u8>> = vec![b"MSET".to_vec()];
        for i in 0..10u32 {
            owned_args.push(format!("pm:{i:02}").into_bytes());
            owned_args.push(val.clone());
        }
        let arg_refs: Vec<&[u8]> = owned_args.iter().map(Vec::as_slice).collect();
        let resp = exec_cmd(&state, &mut conn, &arg_refs);
        assert!(
            resp.starts_with(b"-OOM"),
            "expected partial MSET to hit -OOM, got {resp:?}"
        );

        let live_snap = snapshot_full_keyspace(&state.engine);
        assert!(
            live_snap.iter().any(|(k, _, _)| k == b"pm:00"),
            "expected early pair pm:00 to have been applied before OOM"
        );
        drop(state);

        // Replay with unlimited memory: MUST match live_snap (early pairs logged!).
        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            snapshot_full_keyspace(&replayed.engine),
            live_snap,
            "partial-OOM MSET replay diverged from live state"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_eviction_slow_path_drain_prevents_bgrewriteaof_duplication() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::atomic::AtomicBool;
        use std::sync::{Arc, Condvar, Mutex};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-m2-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m2.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 20 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state_raw = ServerState::from_config(&cfg).unwrap();

        // Synchronise hook entry and release via Condvar (no hard-coded sleeps).
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let gate_hook = Arc::clone(&gate);
        state_raw.aof_pre_append_hook = Some(Arc::new(move |args: &[&[u8]]| {
            if args.len() == 2 && args[0] == b"INCR" && args[1] == b"m2:ctr" {
                let (lock, cvar) = &*gate_hook;
                let mut g = lock.lock().unwrap();
                g.0 = true;
                cvar.notify_all();
                while !g.1 {
                    g = cvar.wait(g).unwrap();
                }
            }
        }));
        let state = Arc::new(state_raw);

        // Fill cache past max_memory so the next INCR hits the eviction slow path.
        {
            let mut conn = ConnState::new(true);
            let val = vec![b'x'; 1024];
            for i in 0..24u32 {
                let k = format!("pad:{i:02}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            }
            let mut idx = 24u32;
            while state.engine.mem_used() <= state.engine.max_memory() {
                let k = format!("pad:{idx:02}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
                idx += 1;
            }
        }

        // Thread 1: run `INCR m2:ctr` via `dispatch_with_eviction_slow_path`,
        // which applies INCR -> 1 in memory, drops `tx_gate.write()`, and pauses in
        // `aof_pre_append_hook` BEFORE `commit_raw`.
        let st1 = Arc::clone(&state);
        let slow_before = state.aof_eviction_slow_path_total.load(Ordering::Relaxed);
        let t_incr = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let mut reader = st1.engine.reader();
            let mut out = Vec::new();
            st1.dispatch_with_eviction_slow_path(
                &[b"INCR", b"m2:ctr"],
                &mut conn,
                &mut reader,
                &mut out,
            );
            assert_eq!(out, b":1\r\n");
        });

        {
            let (lock, cvar) = &*gate;
            let mut g = lock.lock().unwrap();
            while !g.0 {
                g = cvar.wait(g).unwrap();
            }
        }
        assert!(
            state.aof_eviction_slow_path_total.load(Ordering::Relaxed) > slow_before,
            "INCR must have entered the eviction slow path"
        );

        // Thread 2: run `BGREWRITEAOF` while Thread 1 is paused between
        // `drop(tx_write)` and `commit_raw`. With the `next_emit_seq` drain,
        // `BGREWRITEAOF` MUST block until Thread 1 commits; without the drain
        // (mutant M2), `BGREWRITEAOF` swaps the AOF writer while paused and
        // Thread 1's resumed `commit_raw` duplicates `INCR m2:ctr` onto the new AOF.
        let st2 = Arc::clone(&state);
        let rw_done = Arc::new(AtomicBool::new(false));
        let rw_done_clone = Arc::clone(&rw_done);
        let t_rw = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let r = exec_cmd(&st2, &mut conn, &[b"BGREWRITEAOF"]);
            assert!(r.starts_with(b"+Background"), "BGREWRITEAOF failed: {r:?}");
            rw_done_clone.store(true, Ordering::Release);
        });

        for _ in 0..100_000 {
            if rw_done.load(Ordering::Acquire) {
                break;
            }
            std::thread::yield_now();
        }
        assert!(
            !rw_done.load(Ordering::Acquire),
            "BGREWRITEAOF completed before in-flight slow-path commit drained"
        );

        {
            let (lock, cvar) = &*gate;
            let mut g = lock.lock().unwrap();
            g.1 = true;
            cvar.notify_all();
        }
        t_incr.join().unwrap();
        t_rw.join().unwrap();

        state.flush_aof().unwrap();
        let live_ctr = state.engine.get(b"m2:ctr").unwrap().unwrap();
        assert_eq!(live_ctr, b"1");
        drop(state);

        // Restart at unlimited memory: `m2:ctr` MUST be 1 (neither lost nor duplicated to 2).
        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(b"m2:ctr").unwrap().as_deref(),
            Some(b"1".as_slice()),
            "AOF replay lost or duplicated m2:ctr across BGREWRITEAOF"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_replay_reconciles_evicted_then_partially_rebuilt_hash() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-m3-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m3.aof");

        // 1. Build an AOF at unlimited memory:
        //    - HSET h:target old_f old_v
        //    - Pad with 60 x 1 KiB strings (enough to evict h:target under a 16 KiB limit)
        //    - HSET h:target new_f new_v (NO DEL in between)
        {
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::Always,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let state = ServerState::from_config(&cfg).unwrap();
            let mut conn = ConnState::new(true);
            assert_eq!(
                exec_cmd(
                    &state,
                    &mut conn,
                    &[b"HSET", b"h:target", b"old_f", b"old_v"]
                ),
                b":1\r\n"
            );
            let pad = vec![b'p'; 1024];
            for i in 0..60u32 {
                let k = format!("pad:{i:02}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &pad]), b"+OK\r\n");
            }
            assert_eq!(
                exec_cmd(
                    &state,
                    &mut conn,
                    &[b"HSET", b"h:target", b"new_f", b"new_v"]
                ),
                b":1\r\n"
            );
        }

        // 2. First restart under tight 16 KiB maxmemory: `h:target` is evicted
        //    mid-replay by the 60 KiB of padding, then rebuilt with ONLY `new_f`.
        let tight_cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 16 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let tight_state = ServerState::from_config(&tight_cfg).unwrap();
        assert_eq!(
            tight_state.engine.hget(b"h:target", b"old_f").unwrap(),
            None,
            "h:target old_f must have been evicted mid-replay"
        );
        assert_eq!(
            tight_state
                .engine
                .hget(b"h:target", b"new_f")
                .unwrap()
                .as_deref(),
            Some(b"new_v".as_slice()),
            "h:target new_f must be present after mid-replay rebuild"
        );
        let tight_snap = snapshot_full_keyspace(&tight_state.engine);
        drop(tight_state);

        // 3. Second restart at unlimited memory: `old_f` MUST NOT return!
        let unlimited_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&unlimited_cfg).unwrap();
        assert_eq!(
            replayed.engine.hget(b"h:target", b"old_f").unwrap(),
            None,
            "pre-eviction field old_f returned after second restart (rebuilt-key reconciliation missing)"
        );
        assert_eq!(
            replayed
                .engine
                .hget(b"h:target", b"new_f")
                .unwrap()
                .as_deref(),
            Some(b"new_v".as_slice())
        );
        assert_eq!(snapshot_full_keyspace(&replayed.engine), tight_snap);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_evicting_plain_mset_truncation_is_all_or_nothing() {
        use expanse_kv_core::resp::{ParseStatus, parse_frame};
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-evict-m8-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("m8.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 24 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);

        // Fill cache so the upcoming plain MSET triggers evictions.
        let val = vec![b'f'; 1500];
        for i in 0..20u32 {
            let k = format!("pre:{i:02}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
        }
        let before_snap = snapshot_full_keyspace(&state.engine);
        let before_len = std::fs::metadata(&aof_path).unwrap().len() as usize;

        // Run a plain 10-pair evicting MSET.
        let mut owned_args: Vec<Vec<u8>> = vec![b"MSET".to_vec()];
        let mval = vec![b'm'; 1500];
        for i in 0..10u32 {
            owned_args.push(format!("mk:{i:02}").into_bytes());
            owned_args.push(mval.clone());
        }
        let arg_refs: Vec<&[u8]> = owned_args.iter().map(Vec::as_slice).collect();
        assert_eq!(exec_cmd(&state, &mut conn, &arg_refs), b"+OK\r\n");
        let after_snap = snapshot_full_keyspace(&state.engine);
        drop(state);

        let full_aof = std::fs::read(&aof_path).unwrap();
        assert!(full_aof.len() > before_len);

        // Collect every complete RESP frame boundary strictly inside the MSET tail.
        let mut boundaries = Vec::new();
        let mut pos = before_len;
        while pos < full_aof.len() {
            let ParseStatus::Complete { consumed, .. } = parse_frame(&full_aof[pos..]).unwrap()
            else {
                panic!("incomplete RESP frame at offset {pos}");
            };
            pos += consumed;
            if pos < full_aof.len() {
                boundaries.push(pos);
            }
        }
        assert!(
            boundaries.len() >= 3,
            "expected multi-frame evicting MSET sequence, got {} boundaries",
            boundaries.len()
        );

        // Truncating at ANY intermediate frame boundary MUST replay as exact
        // `before_snap` (or `after_snap`), never a half-applied MSET.
        for (idx, &cut) in boundaries.iter().enumerate() {
            let trunc_path = dir.join(format!("m8-trunc-{idx}.aof"));
            std::fs::write(&trunc_path, &full_aof[..cut]).unwrap();
            let replay_cfg = ServerConfig {
                aof_path: Some(trunc_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            let snap = snapshot_full_keyspace(&replayed.engine);
            assert!(
                snap == before_snap || snap == after_snap,
                "truncation at frame boundary {idx} (offset {cut}/{}) produced half-applied MSET ({} keys vs before={} after={})",
                full_aof.len(),
                snap.len(),
                before_snap.len(),
                after_snap.len(),
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_notify_all_zero_on_uncontended_commits_and_wakes_rewrite_drain() {
        use std::sync::Arc;
        use std::time::Duration;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-notify-gate-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("notify_gate.aof");

        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = Arc::new(ServerState::from_config(&cfg).unwrap());
        let mut conn = ConnState::new(true);

        // 1. Uncontended path: 100 sequential SETs must fire zero notify_all() calls.
        for i in 0..100u32 {
            let k = format!("uncontended:{i:04}").into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &k, b"val"]),
                b"+OK\r\n"
            );
        }
        assert_eq!(
            state.aof_notify_all_count.load(Ordering::Relaxed),
            0,
            "uncontended AOF commits must not call aof_cond.notify_all()"
        );

        // 2. Contended M2 rewrite-drain path: hold an in-flight sequence ticket
        //    while rewrite_aof() waits on aof_cond, then commit and verify
        //    rewrite_aof() wakes promptly with waiters returning to 0.
        let ticket = AofSeqTicket::acquire(&state);
        let st_bg = Arc::clone(&state);
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let res = st_bg.rewrite_aof();
            let _ = tx.send(res);
        });

        // Wait until rewrite_aof_inner is actually blocked inside aof_cond.wait().
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let waiters = state.aof.as_ref().unwrap().lock().unwrap().waiters;
            if waiters > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "rewrite_aof_inner did not enter aof_cond.wait()"
            );
            std::thread::yield_now();
        }

        // Committing the held ticket must wake rewrite_aof_inner.
        let mut buf = Vec::new();
        encode_aof_command(&[b"SET", b"waker", b"1"], &mut buf);
        ticket.commit_raw(&buf, 1).unwrap();

        let rewrite_res = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("rewrite_aof_inner missed wakeup after ticket commit");
        assert!(rewrite_res.is_ok(), "rewrite_aof failed: {rewrite_res:?}");
        handle.join().unwrap();

        assert!(
            state.aof_notify_all_count.load(Ordering::Relaxed) >= 1,
            "expected at least one notify_all() when rewrite_aof_inner was waiting"
        );
        assert_eq!(
            state.aof.as_ref().unwrap().lock().unwrap().waiters,
            0,
            "waiters count leaked after rewrite_aof_inner woke"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_always_single_fdatasync_per_evicting_set() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-sync-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_always.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 16 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let mut state_raw = ServerState::from_config(&cfg).unwrap();
        let sync_calls = Arc::new(AtomicU64::new(0));
        let sync_calls_hook = Arc::clone(&sync_calls);
        state_raw.aof_io_fault_hook = Some(Arc::new(move |op, _, _| {
            if op == AofIoOp::Sync {
                sync_calls_hook.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        }));
        let state = Arc::new(state_raw);

        // Pre-fill past max_memory.
        let val = vec![b'v'; 512];
        {
            let mut conn = ConnState::new(true);
            for i in 0..40u32 {
                let k = format!("pre:{i:03}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            }
        }

        // P=1: 20 evicting SETs MUST trigger EXACTLY 20 fdatasync calls (1 per SET,
        // NOT 2 — victim DEL rides buffered via commit_raw_buffered).
        let syncs_before_p1 = sync_calls.load(Ordering::Relaxed);
        let conc_before_p1 = state.aof_eviction_concurrent_total.load(Ordering::Relaxed);
        {
            let mut conn = ConnState::new(true);
            for i in 0..20u32 {
                let k = format!("p1:{i:03}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            }
        }
        let p1_syncs = sync_calls.load(Ordering::Relaxed) - syncs_before_p1;
        let p1_conc = state.aof_eviction_concurrent_total.load(Ordering::Relaxed) - conc_before_p1;
        assert!(
            p1_conc >= 10,
            "expected concurrent evictions at P=1, got {p1_conc}"
        );
        assert_eq!(
            p1_syncs, 20,
            "P=1 evicting SETs under Always must issue exactly 1 Sync per SET (got {p1_syncs})"
        );

        // P=32: 32 threads x 5 evicting SETs = 160 SETs -> <= 160 Sync calls.
        let syncs_before_p32 = sync_calls.load(Ordering::Relaxed);
        let mut handles = Vec::new();
        for t in 0..32u32 {
            let st = Arc::clone(&state);
            let v = val.clone();
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for i in 0..5u32 {
                    let k = format!("p32:{t:02}:{i:02}").into_bytes();
                    assert_eq!(exec_cmd(&st, &mut conn, &[b"SET", &k, &v]), b"+OK\r\n");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let p32_syncs = sync_calls.load(Ordering::Relaxed) - syncs_before_p32;
        assert!(
            p32_syncs <= 160,
            "P=32 evicting SETs under Always must issue <= 1 Sync per SET (got {p32_syncs})"
        );

        state.flush_aof().unwrap();
        let live = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_victim_del_vs_concurrent_set_and_hset_replay_parity() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-type-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_type.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 16 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let state = Arc::new(ServerState::from_config(&cfg).unwrap());
        let val = vec![b't'; 512];

        // 4 threads mixing SET (strings) and HSET (hashes) on overlapping keys
        // under tight maxmemory so evicted keys are frequently overwritten with
        // a different type.
        let mut handles = Vec::new();
        for t in 0..4u32 {
            let st = Arc::clone(&state);
            let v = val.clone();
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for i in 0..120u32 {
                    let k = format!("hot:{:02}", (t * 17 + i) % 48).into_bytes();
                    if (i + t) % 3 == 0 {
                        let _ = exec_cmd(&st, &mut conn, &[b"HSET", &k, b"f1", &v]);
                    } else {
                        let _ = exec_cmd(&st, &mut conn, &[b"SET", &k, &v]);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(
            state.aof_eviction_concurrent_total.load(Ordering::Relaxed) > 0,
            "expected concurrent evictions during SET/HSET race"
        );
        state.flush_aof().unwrap();
        let live = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_stale_pick_skips_eviction_on_get_set_and_persist() {
        use expanse_kv_engine::{EngineConfig, EvictionCandidate, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Part A: Direct engine stale-pick checks (LRU lru24 advance, inline
        // in-place SET version bump, overflow SET handle change).
        {
            let engine = Engine::new(EngineConfig {
                max_memory: 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            });
            // Inline string (<= 64 B): in-place SET bumps inline SeqLock seq.
            engine
                .set(b"inline_k", b"v1", SetOptions::default())
                .unwrap();
            let cand_inline = engine.peek_eviction_candidate(0).unwrap();
            assert_eq!(cand_inline.key(), b"inline_k");
            // Simulate a GET advancing lru24 by constructing a candidate with
            // stale lru24 (verifying lru24 mismatch rejects delete).
            if let EvictionCandidate::Lru {
                ref key,
                handle,
                lru24,
                version,
            } = cand_inline
            {
                let stale_lru = EvictionCandidate::Lru {
                    key: key.clone(),
                    handle,
                    lru24: lru24.wrapping_sub(1),
                    version,
                };
                assert!(
                    !engine.delete_victim_if_unchanged(&stale_lru),
                    "delete_victim_if_unchanged must reject stale lru24 (concurrent GET)"
                );
            }
            // In-place inline overwrite keeps handle + lru24 same, bumps version.
            engine
                .set(b"inline_k", b"v2", SetOptions::default())
                .unwrap();
            assert!(
                !engine.delete_victim_if_unchanged(&cand_inline),
                "delete_victim_if_unchanged must reject in-place inline SET"
            );
            assert_eq!(
                engine.get(b"inline_k").unwrap().as_deref(),
                Some(b"v2".as_slice())
            );

            // Overflow string (> 64 B): SET allocates new handle.
            let big1 = vec![b'a'; 128];
            let big2 = vec![b'b'; 128];
            engine.del(&[b"inline_k"]);
            engine.set(b"over_k", &big1, SetOptions::default()).unwrap();
            let cand_over = engine.peek_eviction_candidate(0).unwrap();
            engine.set(b"over_k", &big2, SetOptions::default()).unwrap();
            assert!(
                !engine.delete_victim_if_unchanged(&cand_over),
                "delete_victim_if_unchanged must reject overflow SET handle change"
            );
            assert_eq!(
                engine.get(b"over_k").unwrap().as_deref(),
                Some(big2.as_slice())
            );
        }

        // Part B: Router-level hook test under VolatileTtl: PERSIST on the peeked
        // victim between peek_eviction_candidate and delete_victim_if_unchanged
        // must skip eviction and emit NO spurious DEL to the AOF.
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-stale-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("stale_persist.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::VolatileTtl,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state_raw = ServerState::from_config(&cfg).unwrap();
        let persisted_key: Arc<std::sync::Mutex<Option<Vec<u8>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let fired = Arc::new(AtomicBool::new(false));
        let state_slot: Arc<std::sync::Mutex<Option<std::sync::Weak<ServerState>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let persisted_hook = Arc::clone(&persisted_key);
        let fired_hook = Arc::clone(&fired);
        let state_slot_hook = Arc::clone(&state_slot);
        state_raw.aof_evict_after_peek_hook = Some(Arc::new(move |vkey: &[u8]| {
            if !fired_hook.swap(true, Ordering::AcqRel)
                && let Some(weak) = state_slot_hook.lock().unwrap().as_ref()
                && let Some(st) = weak.upgrade()
            {
                let mut c = ConnState::new(true);
                let _ = exec_cmd(&st, &mut c, &[b"PERSIST", vkey]);
                *persisted_hook.lock().unwrap() = Some(vkey.to_vec());
            }
        }));
        let state = Arc::new(state_raw);
        *state_slot.lock().unwrap() = Some(Arc::downgrade(&state));

        let mut conn = ConnState::new(true);
        let val = vec![b'x'; 512];
        for i in 0..5u32 {
            let k = format!("ttl:{i}").into_bytes();
            let px = format!("{}", 60_000 + i * 1_000).into_bytes();
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", &k, &val, b"PX", &px]),
                b"+OK\r\n"
            );
        }
        // Trigger eviction: hook PERSISTs the first peeked victim (`ttl:0`).
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", b"trigger", &val]),
            b"+OK\r\n"
        );
        let pkey = persisted_key
            .lock()
            .unwrap()
            .clone()
            .expect("after-peek hook must have fired");
        // Persisted victim MUST still exist in memory and MUST NOT have a DEL in AOF.
        assert!(
            state.engine.get(&pkey).unwrap().is_some(),
            "persisted victim {:?} was erroneously evicted",
            String::from_utf8_lossy(&pkey)
        );
        state.flush_aof().unwrap();
        let aof_bytes = std::fs::read(&aof_path).unwrap();
        let mut expected_del = Vec::new();
        encode_aof_command(&[b"DEL", &pkey], &mut expected_del);
        assert!(
            !aof_bytes
                .windows(expected_del.len())
                .any(|w| w == expected_del.as_slice()),
            "spurious DEL emitted for stale-picked persisted victim"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_noop_set_nx_after_eviction_and_later_write_durable_in_order() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-nx-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_nx.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        let val = vec![b'n'; 512];
        let mut keys = Vec::new();
        for i in 0..5u32 {
            let k = format!("nx:{i}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            keys.push(k);
        }
        // Pick a key that is currently live so `SET <live> <val> NX` is a no-op
        // after concurrent eviction frees headroom.
        let existing = keys
            .iter()
            .rev()
            .find(|k| state.engine.get(k).unwrap().is_some())
            .unwrap()
            .clone();
        // Force mem_used > max_memory by inserting one more key if needed.
        if state.engine.mem_used() <= state.engine.max_memory() {
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", b"nx:push", &val]),
                b"+OK\r\n"
            );
        }
        let before_live: Vec<Vec<u8>> = keys
            .iter()
            .filter(|k| state.engine.get(k).unwrap().is_some())
            .cloned()
            .collect();
        // `SET existing val NX` returns nil (no-op) after evicting a victim.
        let r = exec_cmd(&state, &mut conn, &[b"SET", &existing, &val, b"NX"]);
        assert_eq!(r, b"$-1\r\n");

        // Find any evicted victim and write a new durable value to it.
        let victim = before_live
            .into_iter()
            .find(|k| state.engine.get(k).unwrap().is_none())
            .unwrap_or_else(|| b"nx:0".to_vec());
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", &victim, b"reborn"]),
            b"+OK\r\n"
        );
        let live = snapshot_full_keyspace(&state.engine);
        drop(state);

        // Replay must see `victim == "reborn"` and exact full-keyspace parity.
        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(&victim).unwrap().as_deref(),
            Some(b"reborn".as_slice())
        );
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_fault_during_victim_del_latches_and_blocks_causing_write() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-fault-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_fault.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_del = Arc::new(AtomicBool::new(false));
        let fail_del_hook = Arc::clone(&fail_del);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _, bytes| {
            if op == AofIoOp::Append
                && fail_del_hook.load(Ordering::Acquire)
                && bytes
                    .windows(5)
                    .any(|w| w == b"$3\r\nDEL\r\n" || w == b"DEL\r\n")
            {
                return Err("injected victim DEL append failure".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        let val = vec![b'f'; 512];
        for i in 0..5u32 {
            let k = format!("flt:{i}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
        }
        assert!(state.engine.mem_used() > state.engine.max_memory());

        // Arm the fault on victim DEL and issue a causing SET.
        fail_del.store(true, Ordering::Release);
        let resp = exec_cmd(&state, &mut conn, &[b"SET", b"must_not_apply", &val]);
        assert!(
            resp.starts_with(b"-ERR AOF append failed"),
            "expected AOF append error on victim DEL fault, got {resp:?}"
        );
        assert!(
            state.aof_faulted.load(Ordering::Acquire),
            "victim DEL fault must latch aof_faulted"
        );
        assert!(
            state.engine.get(b"must_not_apply").unwrap().is_none(),
            "causing SET must NOT be applied when victim DEL append fails"
        );
        // Subsequent writes remain blocked until BGREWRITEAOF.
        let blocked = exec_cmd(&state, &mut conn, &[b"SET", b"later", b"1"]);
        assert!(blocked.starts_with(b"-ERR AOF is in error state"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_cross_shard_eviction_and_large_value_fallback() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-xshard-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_xshard.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 8 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 8,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        let val = vec![b'x'; 512];

        // Fill only shards != 0 so shard 0 stays empty.
        let mut shard0_key = Vec::new();
        for i in 0..200u32 {
            let k = format!("xs:{i:03}").into_bytes();
            if state.engine.shard_idx_for_key(&k) == 0 {
                if shard0_key.is_empty() {
                    shard0_key = k;
                }
                continue;
            }
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            if state.engine.mem_used() > state.engine.max_memory() {
                break;
            }
        }
        assert!(!shard0_key.is_empty());
        let slow_before = state.aof_eviction_slow_path_total.load(Ordering::Relaxed);
        let conc_before = state.aof_eviction_concurrent_total.load(Ordering::Relaxed);
        // SET on empty shard 0 must evict cross-shard concurrently.
        assert_eq!(
            exec_cmd(&state, &mut conn, &[b"SET", &shard0_key, &val]),
            b"+OK\r\n"
        );
        assert!(
            state.aof_eviction_concurrent_total.load(Ordering::Relaxed) > conc_before,
            "expected cross-shard concurrent eviction"
        );
        assert_eq!(
            state.aof_eviction_slow_path_total.load(Ordering::Relaxed),
            slow_before,
            "cross-shard eviction should not require tx_gate.write() slow path"
        );

        // Now test large-value fallback on a 32 KiB cache filled with ~64 x 512 B
        // keys: inserting a 20 KiB value pushes mem_used ~20 KiB over max_memory
        // (> 16 x 512 B concurrent victim budget), forcing the next SET to fall
        // back to `dispatch_with_eviction_slow_path`.
        let aof_path_fb = dir.join("optd_fallback.aof");
        let fb_cfg = ServerConfig {
            aof_path: Some(aof_path_fb.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 32 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let fb_state = ServerState::from_config(&fb_cfg).unwrap();
        let mut fb_conn = ConnState::new(true);
        for i in 0..58u32 {
            let k = format!("fb:{i:03}").into_bytes();
            assert_eq!(
                exec_cmd(&fb_state, &mut fb_conn, &[b"SET", &k, &val]),
                b"+OK\r\n"
            );
        }
        let fb_slow_before = fb_state
            .aof_eviction_slow_path_total
            .load(Ordering::Relaxed);
        let big = vec![b'L'; 20 * 1024];
        assert_eq!(
            exec_cmd(&fb_state, &mut fb_conn, &[b"SET", b"zz:big:1", &big]),
            b"+OK\r\n"
        );
        assert_eq!(
            exec_cmd(&fb_state, &mut fb_conn, &[b"SET", b"zz:big:2", &val]),
            b"+OK\r\n"
        );
        assert!(
            fb_state
                .aof_eviction_slow_path_total
                .load(Ordering::Relaxed)
                > fb_slow_before,
            "large-value eviction exceeding bounded concurrent budget must fall back to slow path"
        );
        fb_state.flush_aof().unwrap();
        let fb_live = snapshot_full_keyspace(&fb_state.engine);
        drop(fb_state);
        let fb_replay_cfg = ServerConfig {
            aof_path: Some(aof_path_fb),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 8,
            },
            ..ServerConfig::default()
        };
        let fb_replayed = ServerState::from_config(&fb_replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&fb_replayed.engine), fb_live);

        state.flush_aof().unwrap();
        let live = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 8,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_concurrent_stress_with_bgrewriteaof_multi_exec_and_mset() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-stress-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_stress.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            engine: EngineConfig {
                max_memory: 16 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let state = Arc::new(ServerState::from_config(&cfg).unwrap());
        let stop = Arc::new(AtomicBool::new(false));
        let val = vec![b's'; 512];

        // 4 concurrent SET writers
        let mut handles = Vec::new();
        for t in 0..4u32 {
            let st = Arc::clone(&state);
            let v = val.clone();
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for i in 0..100u32 {
                    let k = format!("st:{t}:{i:03}").into_bytes();
                    assert_eq!(exec_cmd(&st, &mut conn, &[b"SET", &k, &v]), b"+OK\r\n");
                }
            }));
        }
        // 1 MULTI/EXEC writer
        {
            let st = Arc::clone(&state);
            let v = val.clone();
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for i in 0..30u32 {
                    let k1 = format!("tx:a:{i:02}").into_bytes();
                    let k2 = format!("tx:b:{i:02}").into_bytes();
                    assert_eq!(exec_cmd(&st, &mut conn, &[b"MULTI"]), b"+OK\r\n");
                    assert_eq!(exec_cmd(&st, &mut conn, &[b"SET", &k1, &v]), b"+QUEUED\r\n");
                    assert_eq!(exec_cmd(&st, &mut conn, &[b"SET", &k2, &v]), b"+QUEUED\r\n");
                    let r = exec_cmd(&st, &mut conn, &[b"EXEC"]);
                    assert!(r.starts_with(b"*2\r\n"), "EXEC failed: {r:?}");
                }
            }));
        }
        // 1 MSET writer
        {
            let st = Arc::clone(&state);
            let v = val.clone();
            handles.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                for i in 0..30u32 {
                    let k1 = format!("ms:a:{i:02}").into_bytes();
                    let k2 = format!("ms:b:{i:02}").into_bytes();
                    assert_eq!(
                        exec_cmd(&st, &mut conn, &[b"MSET", &k1, &v, &k2, &v]),
                        b"+OK\r\n"
                    );
                }
            }));
        }
        // 1 BGREWRITEAOF loop
        let st_rw = Arc::clone(&state);
        let stop_rw = Arc::clone(&stop);
        let rw_handle = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            while !stop_rw.load(Ordering::Acquire) {
                let r = exec_cmd(&st_rw, &mut conn, &[b"BGREWRITEAOF"]);
                assert!(r.starts_with(b"+Background"), "BGREWRITEAOF failed: {r:?}");
                std::thread::yield_now();
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        stop.store(true, Ordering::Release);
        rw_handle.join().unwrap();

        assert!(
            state.aof_eviction_concurrent_total.load(Ordering::Relaxed) > 0,
            "expected concurrent evictions under stress"
        );
        state.flush_aof().unwrap();
        let live = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_crash_truncation_at_every_boundary() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-trunc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_trunc.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::Always,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        let val = vec![b'c'; 512];
        for i in 0..8u32 {
            let k = format!("tr:{i}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
        }
        assert!(state.aof_eviction_concurrent_total.load(Ordering::Relaxed) > 0);
        let full_live = snapshot_full_keyspace(&state.engine);
        drop(state);

        let raw = std::fs::read(&aof_path).unwrap();
        assert!(raw.len() > 100);
        // Test truncation at every 17-byte stride plus exact end: every prefix
        // must replay cleanly with zero structural errors (truncating partial
        // trailing frames cleanly at EOF).
        let trunc_path = dir.join("trunc_copy.aof");
        let mut pos = 0usize;
        while pos <= raw.len() {
            std::fs::write(&trunc_path, &raw[..pos]).unwrap();
            let replay_cfg = ServerConfig {
                aof_path: Some(trunc_path.clone()),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg)
                .unwrap_or_else(|e| panic!("truncation at byte {pos}/{} failed: {e}", raw.len()));
            if pos == raw.len() {
                assert_eq!(snapshot_full_keyspace(&replayed.engine), full_live);
            }
            if pos == raw.len() {
                break;
            }
            pos = (pos + 17).min(raw.len());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_victim_stripe_prevents_ticket_apply_inversion() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Condvar, Mutex};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-stripe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("optd_stripe.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state_raw = ServerState::from_config(&cfg).unwrap();

        let target_victim: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        let set_has_ticket = Arc::new((Mutex::new(false), Condvar::new()));
        let evictor_at_stripe = Arc::new(AtomicBool::new(false));
        let evictor_deleted = Arc::new(AtomicBool::new(false));
        let state_slot: Arc<Mutex<Option<std::sync::Weak<ServerState>>>> =
            Arc::new(Mutex::new(None));
        let spawned_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(None));

        // When concurrent SET of the victim has acquired its AofSeqTicket (and
        // stripe) and is about to apply, signal the evictor and wait briefly so
        // an unstriped evictor races ahead, takes a higher ticket, and deletes
        // the victim BEFORE SET applies (inverting AOF order: SET then DEL).
        let tv_apply = Arc::clone(&target_victim);
        let sht_apply = Arc::clone(&set_has_ticket);
        let eas_apply = Arc::clone(&evictor_at_stripe);
        let ed_apply = Arc::clone(&evictor_deleted);
        state_raw.aof_pre_apply_hook = Some(Arc::new(move |args: &[&[u8]]| {
            let is_target = tv_apply.lock().unwrap().as_deref().is_some_and(|v| {
                args.len() >= 3 && args[0] == b"SET" && args[1] == v && args[2] == b"fresh_val"
            });
            if is_target {
                {
                    let (lk, cv) = &*sht_apply;
                    *lk.lock().unwrap() = true;
                    cv.notify_all();
                }
                while !eas_apply.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                for _ in 0..50_000 {
                    if ed_apply.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }));

        let tv_peek = Arc::clone(&target_victim);
        let sht_peek = Arc::clone(&set_has_ticket);
        let eas_peek = Arc::clone(&evictor_at_stripe);
        let ss_peek = Arc::clone(&state_slot);
        let sh_peek = Arc::clone(&spawned_handle);
        state_raw.aof_evict_after_peek_hook = Some(Arc::new(move |vkey: &[u8]| {
            *tv_peek.lock().unwrap() = Some(vkey.to_vec());
            let st = ss_peek.lock().unwrap().as_ref().unwrap().upgrade().unwrap();
            let vk = vkey.to_vec();
            let h = std::thread::spawn(move || {
                let mut c = ConnState::new(true);
                let r = exec_cmd(&st, &mut c, &[b"SET", &vk, b"fresh_val"]);
                assert_eq!(r, b"+OK\r\n");
            });
            *sh_peek.lock().unwrap() = Some(h);
            // Wait until the concurrent SET has acquired its AofSeqTicket.
            let (lk, cv) = &*sht_peek;
            let mut ready = lk.lock().unwrap();
            while !*ready {
                ready = cv.wait(ready).unwrap();
            }
            eas_peek.store(true, Ordering::Release);
        }));

        let ed_del = Arc::clone(&evictor_deleted);
        state_raw.aof_evict_after_delete_hook = Some(Arc::new(move |_: &[u8]| {
            ed_del.store(true, Ordering::Release);
        }));

        let state = Arc::new(state_raw);
        *state_slot.lock().unwrap() = Some(Arc::downgrade(&state));

        // Seed keys (under max_memory so SET fresh_val won't recurse into eviction).
        {
            let mut conn = ConnState::new(true);
            for i in 0..3u32 {
                let k = format!("vs:{i}").into_bytes();
                assert_eq!(
                    exec_cmd(&state, &mut conn, &[b"SET", &k, b"old"]),
                    b"+OK\r\n"
                );
            }
        }

        // Run one concurrent eviction step directly so the after-peek hook races
        // a concurrent SET of the exact peeked victim.
        let mut buf = Vec::new();
        let _ = state.evict_concurrent_step(0, 0, &mut buf).unwrap();
        if let Some(h) = spawned_handle.lock().unwrap().take() {
            h.join().unwrap();
        }

        let vkey = target_victim.lock().unwrap().clone().unwrap();
        state.flush_aof().unwrap();
        let live_val = state.engine.get(&vkey).unwrap();
        assert_eq!(
            live_val.as_deref(),
            Some(b"fresh_val".as_slice()),
            "acknowledged SET on victim must be visible in live memory"
        );
        let live_snap = snapshot_full_keyspace(&state.engine);
        drop(state);

        let replay_cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(&vkey).unwrap().as_deref(),
            Some(b"fresh_val".as_slice()),
            "acknowledged SET on victim was lost on replay (missing victim stripe)"
        );
        assert_eq!(snapshot_full_keyspace(&replayed.engine), live_snap);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_tx_gate_read_blocks_rewrite_exec_and_mset_between_delete_and_append() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Condvar, Mutex};

        for op_kind in ["BGREWRITEAOF", "EXEC_RO", "EXEC", "MSET"] {
            let dir = std::env::temp_dir().join(format!(
                "expanse-kv-optd-txgate-{op_kind}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let aof_path = dir.join("txgate.aof");
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 4096,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let mut state_raw = ServerState::from_config(&cfg).unwrap();
            let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
            let gate_hook = Arc::clone(&gate);
            state_raw.aof_evict_after_delete_hook = Some(Arc::new(move |_: &[u8]| {
                let (lk, cv) = &*gate_hook;
                let mut g = lk.lock().unwrap();
                g.0 = true;
                cv.notify_all();
                while !g.1 {
                    g = cv.wait(g).unwrap();
                }
            }));
            let state = Arc::new(state_raw);

            {
                let mut conn = ConnState::new(true);
                for i in 0..4u32 {
                    let k = format!("tg:{i}").into_bytes();
                    assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, b"v"]), b"+OK\r\n");
                }
            }

            // Thread 1: evict one victim and pause between delete and append.
            let st1 = Arc::clone(&state);
            let t_evict = std::thread::spawn(move || {
                let mut buf = Vec::new();
                let evicted = st1.evict_concurrent_step(0, 0, &mut buf).unwrap();
                assert_eq!(
                    evicted.map(|(deleted, _)| deleted),
                    Some(true),
                    "expected concurrent eviction step to delete a victim"
                );
            });

            {
                let (lk, cv) = &*gate;
                let mut g = lk.lock().unwrap();
                while !g.0 {
                    g = cv.wait(g).unwrap();
                }
            }

            // Thread 2: run exclusive op while evictor is paused between delete and append.
            let st2 = Arc::clone(&state);
            let op_done = Arc::new(AtomicBool::new(false));
            let op_done_t2 = Arc::clone(&op_done);
            let t_op = std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                match op_kind {
                    "BGREWRITEAOF" => {
                        let r = exec_cmd(&st2, &mut conn, &[b"BGREWRITEAOF"]);
                        assert!(r.starts_with(b"+Background"), "BGREWRITEAOF failed: {r:?}");
                    }
                    "EXEC_RO" => {
                        // Read-only MULTI/EXEC acquires `tx_gate.write()` without
                        // acquiring an AofSeqTicket, so only `tx_gate.read()` in
                        // `evict_concurrent_step` blocks it while paused.
                        assert_eq!(exec_cmd(&st2, &mut conn, &[b"MULTI"]), b"+OK\r\n");
                        assert_eq!(
                            exec_cmd(&st2, &mut conn, &[b"GET", b"tg:0"]),
                            b"+QUEUED\r\n"
                        );
                        let r = exec_cmd(&st2, &mut conn, &[b"EXEC"]);
                        assert!(r.starts_with(b"*1\r\n"), "EXEC_RO failed: {r:?}");
                    }
                    "EXEC" => {
                        assert_eq!(exec_cmd(&st2, &mut conn, &[b"MULTI"]), b"+OK\r\n");
                        assert_eq!(
                            exec_cmd(&st2, &mut conn, &[b"SET", b"tx:k", b"1"]),
                            b"+QUEUED\r\n"
                        );
                        let r = exec_cmd(&st2, &mut conn, &[b"EXEC"]);
                        assert!(r.starts_with(b"*1\r\n"), "EXEC failed: {r:?}");
                    }
                    "MSET" => {
                        assert_eq!(
                            exec_cmd(&st2, &mut conn, &[b"MSET", b"ms:1", b"a", b"ms:2", b"b"]),
                            b"+OK\r\n"
                        );
                    }
                    _ => unreachable!(),
                }
                op_done_t2.store(true, Ordering::Release);
            });

            for _ in 0..50_000 {
                if op_done.load(Ordering::Acquire) {
                    break;
                }
                std::thread::yield_now();
            }
            assert!(
                !op_done.load(Ordering::Acquire),
                "{op_kind} bypassed tx_gate.read() while evictor was paused between delete and append"
            );
            // Also verify mutating EXEC / MSET have NOT applied in memory while
            // the evictor holds `tx_gate.read()` (without `tx_gate.read()`, they
            // apply in memory immediately and only later block on `next_emit_seq`).
            if op_kind == "EXEC" {
                assert!(
                    state.engine.get(b"tx:k").unwrap().is_none(),
                    "EXEC applied in memory while evictor held tx_gate.read()"
                );
            } else if op_kind == "MSET" {
                assert!(
                    state.engine.get(b"ms:1").unwrap().is_none(),
                    "MSET applied in memory while evictor held tx_gate.read()"
                );
            }

            {
                let (lk, cv) = &*gate;
                let mut g = lk.lock().unwrap();
                g.1 = true;
                cv.notify_all();
            }
            t_evict.join().unwrap();
            t_op.join().unwrap();

            state.flush_aof().unwrap();
            let live = snapshot_full_keyspace(&state.engine);
            drop(state);

            let replay_cfg = ServerConfig {
                aof_path: Some(aof_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 1,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            assert_eq!(
                snapshot_full_keyspace(&replayed.engine),
                live,
                "{op_kind} replay diverged after concurrent eviction"
            );

            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn aof_option_d_dispatch_direct_fallback_for_hset_incr_zadd_and_setbit() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;

        let cmds: &[(&str, &[&[u8]])] = &[
            ("HSET", &[b"HSET", b"fb:h", b"f1", b"v1"]),
            ("INCR", &[b"INCR", b"fb:i"]),
            ("ZADD", &[b"ZADD", b"fb:z", b"1.5", b"m1"]),
            ("SETBIT", &[b"SETBIT", b"fb:b", b"7", b"1"]),
        ];

        for &(label, cmd) in cmds {
            let dir = std::env::temp_dir().join(format!(
                "expanse-kv-optd-fb-{label}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let aof_path = dir.join("fb.aof");
            let cfg = ServerConfig {
                aof_path: Some(aof_path.clone()),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 32 * 1024,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 4,
                },
                ..ServerConfig::default()
            };
            let state = ServerState::from_config(&cfg).unwrap();
            let mut conn = ConnState::new(true);
            let val = vec![b'x'; 512];
            for i in 0..58u32 {
                let k = format!("pad:{i:03}").into_bytes();
                assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
            }
            // Push mem_used ~20 KiB over max_memory (> 16 x 512 B concurrent budget).
            let big = vec![b'B'; 20 * 1024];
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", b"big:anchor", &big]),
                b"+OK\r\n"
            );

            let slow_before = state.aof_eviction_slow_path_total.load(Ordering::Relaxed);
            let resp = exec_cmd(&state, &mut conn, cmd);
            assert!(
                !resp.is_empty() && resp.starts_with(b":"),
                "{label} must return a valid integer reply via fallback, got {resp:?}"
            );
            assert!(
                state.aof_eviction_slow_path_total.load(Ordering::Relaxed) > slow_before,
                "{label} must fall back to dispatch_with_eviction_slow_path when bounded rounds cannot free headroom"
            );

            state.flush_aof().unwrap();
            let live = snapshot_full_keyspace(&state.engine);
            drop(state);

            let replay_cfg = ServerConfig {
                aof_path: Some(aof_path),
                fsync_policy: FsyncPolicy::No,
                engine: EngineConfig {
                    max_memory: 0,
                    eviction_policy: EvictionPolicy::NoEviction,
                    shards: 4,
                },
                ..ServerConfig::default()
            };
            let replayed = ServerState::from_config(&replay_cfg).unwrap();
            assert_eq!(
                snapshot_full_keyspace(&replayed.engine),
                live,
                "{label} fallback replay diverged"
            );

            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn aof_option_d_evict_step_fault_check_preserves_memory_and_key_count() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        use expanse_kv_persist::aof::FsyncPolicy;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-optd-fcheck-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("fcheck.aof");
        let cfg = ServerConfig {
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            engine: EngineConfig {
                max_memory: 2048,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_next = Arc::new(AtomicBool::new(false));
        let fail_hook = Arc::clone(&fail_next);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _, _| {
            if op == AofIoOp::Append && fail_hook.load(Ordering::Acquire) {
                return Err("injected fault".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        let val = vec![b'a'; 512];
        for i in 0..3u32 {
            let k = format!("fc:{i}").into_bytes();
            assert_eq!(exec_cmd(&state, &mut conn, &[b"SET", &k, &val]), b"+OK\r\n");
        }
        // Latch aof_faulted on the next write.
        fail_next.store(true, Ordering::Release);
        let r = exec_cmd(&state, &mut conn, &[b"SET", b"fc:fault", &val]);
        assert!(r.starts_with(b"-ERR AOF append failed"));
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // Calling evict_concurrent_step with aof_faulted latched MUST fail
        // immediately without deleting any victim (memory & key count unchanged).
        let mem_before = state.engine.mem_used();
        let keys_before = state.engine.dbsize();
        let mut buf = Vec::new();
        let step_res = state.evict_concurrent_step(0, 0, &mut buf);
        assert!(
            step_res.is_err(),
            "evict_concurrent_step must reject when aof_faulted is latched"
        );
        assert_eq!(
            state.engine.mem_used(),
            mem_before,
            "faulted evict_concurrent_step must not alter mem_used"
        );
        assert_eq!(
            state.engine.dbsize(),
            keys_before,
            "faulted evict_concurrent_step must not delete any victim"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aof_option_d_version_check_prevents_stale_eviction_of_updated_hash_zset_and_bitmap() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};

        // 1. Existing Hash field overwrite keeps header_handle and 1s lru24
        //    identical within the same clock tick; ONLY `version` changes.
        {
            let engine = Engine::new(EngineConfig {
                max_memory: 4096,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            });
            engine.hset(b"hkey", &[(b"f1", b"v1")]).unwrap();
            let cand = engine.peek_eviction_candidate(0).unwrap();
            assert_eq!(cand.key(), b"hkey");
            // Update existing field (added == 0, same handle, same lru24 tick).
            assert_eq!(engine.hset(b"hkey", &[(b"f1", b"v2")]).unwrap(), 0);
            assert!(
                !engine.delete_victim_if_unchanged(&cand),
                "stale pick must not evict a Hash updated in-place within the same lru24 tick"
            );
            assert_eq!(
                engine.hget(b"hkey", b"f1").unwrap().as_deref(),
                Some(b"v2".as_slice())
            );
        }

        // 2. Existing ZSet member score update (added == 0, same handle/lru24).
        {
            let engine = Engine::new(EngineConfig {
                max_memory: 4096,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            });
            engine.zadd(b"zkey", &[(1.0, b"m1")]).unwrap();
            let cand = engine.peek_eviction_candidate(0).unwrap();
            assert_eq!(cand.key(), b"zkey");
            assert_eq!(engine.zadd(b"zkey", &[(2.5, b"m1")]).unwrap(), 0);
            assert!(
                !engine.delete_victim_if_unchanged(&cand),
                "stale pick must not evict a ZSet updated in-place within the same lru24 tick"
            );
            assert_eq!(engine.zscore(b"zkey", b"m1").unwrap(), Some(2.5));
        }

        // 3. Existing Bitmap SETBIT (same handle/lru24, even on unchanged bit).
        {
            let engine = Engine::new(EngineConfig {
                max_memory: 4096,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            });
            assert_eq!(engine.setbit(b"bkey", 7, true).unwrap(), 0);
            let cand = engine.peek_eviction_candidate(0).unwrap();
            assert_eq!(cand.key(), b"bkey");
            assert_eq!(engine.setbit(b"bkey", 7, true).unwrap(), 1);
            assert!(
                !engine.delete_victim_if_unchanged(&cand),
                "stale pick must not evict a Bitmap written in-place within the same lru24 tick"
            );
            assert_eq!(engine.getbit(b"bkey", 7).unwrap(), 1);
        }
    }

    #[test]
    fn aof_no_tick_flushes_without_sync_preserves_dirty_and_skips_when_empty() {
        let dir =
            std::env::temp_dir().join(format!("expanse-kv-no-tick-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        let mut out = Vec::new();

        // Tick on empty buffer does not flush.
        state.sync_aof_if_dirty();
        {
            let io = state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.flushes_total(), 0);
            assert_eq!(io.file.syncs_total(), 0);
        }

        // Small write stays in in-memory staging Vec before tick/finalize.
        let mut reader = state.engine.reader();
        state.handle_command(
            &[b"SET", b"tick_k", b"tick_v"],
            &mut conn,
            &mut reader,
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");
        assert_eq!(std::fs::metadata(&aof_path).unwrap().len(), 0);

        // Tick flushes to OS page cache without calling sync_data and without clearing dirty.
        state.sync_aof_if_dirty();
        assert!(
            std::fs::metadata(&aof_path).unwrap().len() > 0,
            "fsync=no tick must flush buffered bytes to OS page cache"
        );
        {
            let io = state.aof_io.as_ref().unwrap().lock().unwrap();
            let buf = state.aof.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.flushes_total(), 1);
            assert_eq!(
                io.file.syncs_total(),
                0,
                "fsync=no tick must never call sync_data"
            );
            assert!(
                io.file.is_dirty(),
                "fsync=no write(2)-only tick must preserve dirty flag"
            );
            assert!(buf.staging.is_empty());
        }

        // Subsequent tick with no new writes is a no-op.
        state.sync_aof_if_dirty();
        {
            let io = state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.flushes_total(), 1);
            assert_eq!(io.file.syncs_total(), 0);
        }

        // Always policy tick remains a no-op (no extra flush or sync).
        let always_path = dir.join("always.aof");
        let always_cfg = ServerConfig {
            port: 0,
            aof_path: Some(always_path),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let always_state = ServerState::from_config(&always_cfg).unwrap();
        let mut always_conn = ConnState::new(true);
        let mut always_reader = always_state.engine.reader();
        out.clear();
        always_state.handle_command(
            &[b"SET", b"ak", b"av"],
            &mut always_conn,
            &mut always_reader,
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");
        let (flushes_before, syncs_before) = {
            let io = always_state.aof_io.as_ref().unwrap().lock().unwrap();
            (io.file.flushes_total(), io.file.syncs_total())
        };
        always_state.sync_aof_if_dirty();
        {
            let io = always_state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.flushes_total(), flushes_before);
            assert_eq!(io.file.syncs_total(), syncs_before);
        }

        // EverySec tick still calls sync_data_if_dirty (syncs_total += 1, clears dirty)
        // and skips when clean.
        let es_path = dir.join("everysec.aof");
        let es_cfg = ServerConfig {
            port: 0,
            aof_path: Some(es_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let es_state = ServerState::from_config(&es_cfg).unwrap();
        let mut es_conn = ConnState::new(true);
        let mut es_reader = es_state.engine.reader();
        es_state.sync_aof_if_dirty();
        {
            let io = es_state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.syncs_total(), 0);
            assert!(!io.file.is_dirty());
        }
        out.clear();
        es_state.handle_command(
            &[b"SET", b"ek", b"ev"],
            &mut es_conn,
            &mut es_reader,
            &mut out,
        );
        assert_eq!(out, b"+OK\r\n");
        es_state.sync_aof_if_dirty();
        {
            let io = es_state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(
                io.file.syncs_total(),
                1,
                "EverySec tick must call sync_data"
            );
            assert!(
                !io.file.is_dirty(),
                "EverySec tick must clear dirty after sync_data"
            );
        }
        es_state.sync_aof_if_dirty();
        {
            let io = es_state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(
                io.file.syncs_total(),
                1,
                "idle EverySec tick on clean writer must not re-sync"
            );
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_no_tick_fault_latches_and_subsequent_tick_skips_when_faulted() {
        let dir =
            std::env::temp_dir().join(format!("expanse-kv-no-tick-fault-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let flush_calls = std::sync::Arc::new(AtomicU64::new(0));
        let flush_calls_hook = std::sync::Arc::clone(&flush_calls);
        state.aof_io_fault_hook = Some(std::sync::Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush {
                flush_calls_hook.fetch_add(1, Ordering::Relaxed);
                return Err("injected ENOSPC on no-tick flush".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        state.handle_command(&[b"SET", b"k1", b"v1"], &mut conn, &mut reader, &mut out);
        assert_eq!(out, b"+OK\r\n");

        // First tick hits injected Flush failure and latches AOF fault.
        state.sync_aof_if_dirty();
        assert_eq!(flush_calls.load(Ordering::Relaxed), 1);
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // Subsequent write is rejected with AOF_FAULTED_ERR.
        out.clear();
        state.handle_command(&[b"SET", b"k2", b"v2"], &mut conn, &mut reader, &mut out);
        assert!(
            std::str::from_utf8(&out)
                .unwrap()
                .contains("ERR AOF is in error state"),
            "expected latched fault error, got {:?}",
            String::from_utf8_lossy(&out)
        );

        // Subsequent tick MUST skip while faulted (must not invoke Flush again).
        state.sync_aof_if_dirty();
        assert_eq!(
            flush_calls.load(Ordering::Relaxed),
            1,
            "tick must not attempt flush while AOF is faulted"
        );

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_no_tick_busy_server_sanity() {
        let dir =
            std::env::temp_dir().join(format!("expanse-kv-no-tick-busy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let state = std::sync::Arc::new(ServerState::from_config(&cfg).unwrap());
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        let tick_state = std::sync::Arc::clone(&state);
        let tick_done = std::sync::Arc::clone(&done);
        let ticker = std::thread::spawn(move || {
            while !tick_done.load(Ordering::Acquire) {
                tick_state.sync_aof_if_dirty();
                std::thread::yield_now();
            }
            tick_state.sync_aof_if_dirty();
        });

        let mut writers = Vec::new();
        for t in 0..4u32 {
            let st = std::sync::Arc::clone(&state);
            writers.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                let mut reader = st.engine.reader();
                let mut out = Vec::new();
                for i in 0..200u32 {
                    let k = format!("busy:{t}:{i}").into_bytes();
                    let v = format!("val:{t}:{i}").into_bytes();
                    out.clear();
                    st.handle_command(&[b"SET", &k, &v], &mut conn, &mut reader, &mut out);
                    assert_eq!(out, b"+OK\r\n");
                }
            }));
        }

        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Release);
        ticker.join().unwrap();

        assert!(!state.aof_faulted.load(Ordering::Acquire));
        {
            let io = state.aof_io.as_ref().unwrap().lock().unwrap();
            let buf = state.aof.as_ref().unwrap().lock().unwrap();
            assert_eq!(io.file.syncs_total(), 0);
            assert!(buf.staging.is_empty());
        }

        let replayed = ServerState::from_config(&cfg).unwrap();
        for t in 0..4u32 {
            for i in 0..200u32 {
                let k = format!("busy:{t}:{i}").into_bytes();
                let v = format!("val:{t}:{i}").into_bytes();
                assert_eq!(
                    replayed.engine.get(&k).unwrap().as_deref(),
                    Some(v.as_slice())
                );
            }
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_short_write_after_swap_leaves_discardable_tail_and_latches_fault() {
        use std::io::Write;

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-short-write-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let inject_short = Arc::new(AtomicBool::new(false));
        let inject_short_hook = Arc::clone(&inject_short);
        state.aof_io_fault_hook = Some(Arc::new(move |op, path, bytes| {
            if op == AofIoOp::Flush && inject_short_hook.swap(false, Ordering::SeqCst) {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(path)
                    .map_err(|e| e.to_string())?;
                // Simulate a post-swap short write(2) leaving a partial RESP
                // frame at EOF after buf_mutex has been released.
                f.write_all(&bytes[..bytes.len() / 2])
                    .map_err(|e| e.to_string())?;
                f.sync_data().map_err(|e| e.to_string())?;
                return Err("injected post-swap short write".to_string());
            }
            Ok(())
        }));

        let mut conn = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        state.handle_command(&[b"SET", b"k1", b"v1"], &mut conn, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn, &mut out);
        assert_eq!(out, b"+OK\r\n");

        // Mixed pipelined batch: read (GET k1), write (SET k2 hello_world),
        // read (PING). Inject a short write during finalize_batch_aof.
        out.clear();
        inject_short.store(true, Ordering::SeqCst);
        state.handle_command(&[b"GET", b"k1"], &mut conn, &mut reader, &mut out);
        state.handle_command(
            &[b"SET", b"k2", b"hello_world"],
            &mut conn,
            &mut reader,
            &mut out,
        );
        state.handle_command(&[b"PING"], &mut conn, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn, &mut out);

        assert_eq!(
            out, b"$2\r\nv1\r\n-ERR AOF flush failed: injected post-swap short write\r\n+PONG\r\n",
            "finalize_batch_aof must preserve read replies and rewrite only unflushed write replies"
        );
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // Subsequent write MUST be rejected by the fault latch so no valid
        // frame can ever be appended behind the partial EOF frame.
        out.clear();
        state.handle_command(&[b"SET", b"k3", b"v3"], &mut conn, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn, &mut out);
        assert!(
            out.starts_with(b"-ERR AOF is in error state"),
            "subsequent write after post-swap short write must fail closed, got {:?}",
            String::from_utf8_lossy(&out)
        );
        drop(reader);
        drop(state);

        // Restart must replay cleanly, discarding only the partial EOF tail.
        let replayed = ServerState::from_config(&cfg).expect(
            "AOF replay must discard the partial post-swap EOF tail without mid-log corruption",
        );
        assert_eq!(replayed.engine.get(b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(replayed.engine.get(b"k2").unwrap(), None);
        assert_eq!(replayed.engine.get(b"k3").unwrap(), None);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_leader_follower_group_commit_skips_redundant_writes() {
        use std::sync::{Condvar, Mutex};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-group-commit-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        // Deterministic leader-follower coordination (zero sleeps):
        // 1. Leader acquires io_mutex and pauses inside aof_before_swap_hook
        //    BEFORE acquiring buf_mutex.
        // 2. 4 followers commit into buf.staging under buf_mutex (proving
        //    buf_mutex is free while io_mutex is held) and then wait to flush.
        // 3. Leader is released, swaps all 5 commands in ONE write(2), and
        //    advances flushed_seq so all 4 followers skip write(2).
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let gate_hook = Arc::clone(&gate);
        let hook_calls_c = Arc::clone(&hook_calls);
        state.aof_before_swap_hook = Some(Arc::new(move || {
            let call_idx = hook_calls_c.fetch_add(1, Ordering::SeqCst);
            if call_idx == 0 {
                let (lock, cv) = &*gate_hook;
                let mut guard = lock.lock().unwrap();
                guard.0 = true; // leader is inside io_mutex, before swap
                cv.notify_all();
                while !guard.1 {
                    guard = cv.wait(guard).unwrap();
                }
            }
        }));

        let state = Arc::new(state);
        let st_leader = Arc::clone(&state);
        let leader = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let mut reader = st_leader.engine.reader();
            let mut out = Vec::new();
            st_leader.handle_command(&[b"SET", b"gc:0", b"v0"], &mut conn, &mut reader, &mut out);
            st_leader.finalize_batch_aof(&mut conn, &mut out);
            out
        });

        // Wait until leader holds io_mutex and is paused before buf_mutex swap.
        {
            let (lock, cv) = &*gate;
            let mut guard = lock.lock().unwrap();
            while !guard.0 {
                guard = cv.wait(guard).unwrap();
            }
        }

        // Spawn 4 followers: each commits under buf_mutex (must not block on
        // leader's io_mutex), signals committed_followers, then enters
        // finalize_batch_aof (blocking on io_mutex).
        let committed_followers = Arc::new((Mutex::new(0usize), Condvar::new()));
        let mut followers = Vec::new();
        for i in 1..=4usize {
            let st_f = Arc::clone(&state);
            let cf = Arc::clone(&committed_followers);
            followers.push(std::thread::spawn(move || {
                let mut conn = ConnState::new(true);
                let mut reader = st_f.engine.reader();
                let mut out = Vec::new();
                let k = format!("gc:{i}").into_bytes();
                let v = format!("v{i}").into_bytes();
                st_f.handle_command(&[b"SET", &k, &v], &mut conn, &mut reader, &mut out);
                {
                    let (lock, cv) = &*cf;
                    let mut n = lock.lock().unwrap();
                    *n += 1;
                    cv.notify_all();
                }
                st_f.finalize_batch_aof(&mut conn, &mut out);
                out
            }));
        }

        // Wait until all 4 followers have staged their AOF bytes into buf.staging.
        {
            let (lock, cv) = &*committed_followers;
            let mut n = lock.lock().unwrap();
            while *n < 4 {
                n = cv.wait(n).unwrap();
            }
        }

        // Release leader so it swaps all 5 commands in one write(2).
        {
            let (lock, cv) = &*gate;
            let mut guard = lock.lock().unwrap();
            guard.1 = true;
            cv.notify_all();
        }

        assert_eq!(leader.join().unwrap(), b"+OK\r\n");
        for f in followers {
            assert_eq!(f.join().unwrap(), b"+OK\r\n");
        }

        // Exactly ONE write(2) covered all 5 connections, and zero fsyncs ran.
        assert_eq!(
            hook_calls.load(Ordering::SeqCst),
            1,
            "followers covered by leader's write(2) must skip the swap/write path"
        );
        {
            let io = state.aof_io.as_ref().unwrap().lock().unwrap();
            assert_eq!(
                io.file.flushes_total(),
                1,
                "expected 1 coalesced write(2) across 5 concurrent writers"
            );
            assert_eq!(io.file.syncs_total(), 0);
        }
        drop(state);

        // Replay must recover all 5 keys cleanly.
        let replayed = ServerState::from_config(&cfg).unwrap();
        for i in 0..=4usize {
            let k = format!("gc:{i}").into_bytes();
            let v = format!("v{i}").into_bytes();
            assert_eq!(
                replayed.engine.get(&k).unwrap().as_deref(),
                Some(v.as_slice())
            );
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_read_before_logged_visibility_flushes_before_reply() {
        use std::sync::{Condvar, Mutex};

        for policy in [FsyncPolicy::EverySec, FsyncPolicy::No] {
            let label = match policy {
                FsyncPolicy::EverySec => "everysec",
                FsyncPolicy::No => "no",
                FsyncPolicy::Always => "always",
            };
            let dir = std::env::temp_dir().join(format!(
                "expanse-kv-redesign-d-read-vis-{label}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let aof_path = dir.join("appendonly.aof");
            let crash_copy = dir.join("crash_snapshot.aof");

            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path.clone()),
                fsync_policy: policy,
                ..ServerConfig::default()
            };

            // 1. Deterministic withheld-flush window (zero sleeps):
            // Conn A stages SET vis:k vis:v (A's finalize_batch_aof is NOT
            // called yet). Conn B runs read-only / no-op commands observing
            // vis:k and calls finalize_batch_aof before its reply leaves.
            // Snapshot AOF immediately on return (exact SIGKILL point): any
            // value Conn B observed MUST already be in the OS page cache.
            {
                let state = ServerState::from_config(&cfg).unwrap();
                let mut conn_a = ConnState::new(true);
                let mut conn_b = ConnState::new(true);
                let mut reader = state.engine.reader();
                let mut out_a = Vec::new();
                let mut out_b = Vec::new();

                state.handle_command(
                    &[b"SET", b"vis:k", b"vis:v"],
                    &mut conn_a,
                    &mut reader,
                    &mut out_a,
                );
                assert_eq!(out_a, b"+OK\r\n");
                // Conn A has NOT called finalize_batch_aof yet; bytes are only
                // in buf.staging.

                state.handle_command(&[b"GET", b"vis:k"], &mut conn_b, &mut reader, &mut out_b);
                state.handle_command(
                    &[b"SET", b"vis:k", b"other", b"NX"],
                    &mut conn_b,
                    &mut reader,
                    &mut out_b,
                );
                state.handle_command(&[b"EXISTS", b"vis:k"], &mut conn_b, &mut reader, &mut out_b);

                state.finalize_batch_aof(&mut conn_b, &mut out_b);
                assert_eq!(out_b, b"$5\r\nvis:v\r\n$-1\r\n:1\r\n");

                // Immediate crash snapshot before Conn A flushes or drops.
                std::fs::copy(&aof_path, &crash_copy).unwrap();

                let replay_cfg = ServerConfig {
                    port: 0,
                    aof_path: Some(crash_copy.clone()),
                    fsync_policy: FsyncPolicy::No,
                    ..ServerConfig::default()
                };
                let replayed = ServerState::from_config(&replay_cfg).unwrap();
                assert_eq!(
                    replayed.engine.get(b"vis:k").unwrap().as_deref(),
                    Some(b"vis:v".as_slice()),
                    "value observed by conn B under {label} must survive immediate crash before conn A flushes"
                );
            }

            // 2. Deterministic hook-gated window (zero sleeps):
            // Conn A is paused inside aof_before_swap_hook (holding io_mutex
            // before write(2)) after staging SET hook:k hook:v. Conn B reads
            // hook:k and calls finalize_batch_aof; Conn B MUST wait for the
            // flush to complete before returning its reply.
            {
                let aof_hook_path = dir.join("hook_vis.aof");
                let hook_cfg = ServerConfig {
                    port: 0,
                    aof_path: Some(aof_hook_path.clone()),
                    fsync_policy: policy,
                    ..ServerConfig::default()
                };
                let mut state = ServerState::from_config(&hook_cfg).unwrap();
                let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
                let gate_hook = Arc::clone(&gate);
                let first_hook = Arc::new(AtomicBool::new(true));
                state.aof_before_swap_hook = Some(Arc::new(move || {
                    if first_hook.swap(false, Ordering::SeqCst) {
                        let (lk, cv) = &*gate_hook;
                        let mut g = lk.lock().unwrap();
                        g.0 = true;
                        cv.notify_all();
                        while !g.1 {
                            g = cv.wait(g).unwrap();
                        }
                    }
                }));
                let state = Arc::new(state);
                let st_a = Arc::clone(&state);
                let t_a = std::thread::spawn(move || {
                    let mut conn_a = ConnState::new(true);
                    let mut reader = st_a.engine.reader();
                    let mut out = Vec::new();
                    st_a.handle_command(
                        &[b"SET", b"hook:k", b"hook:v"],
                        &mut conn_a,
                        &mut reader,
                        &mut out,
                    );
                    st_a.finalize_batch_aof(&mut conn_a, &mut out);
                    out
                });

                // Wait until Conn A is paused inside io_mutex before swap.
                {
                    let (lk, cv) = &*gate;
                    let mut g = lk.lock().unwrap();
                    while !g.0 {
                        g = cv.wait(g).unwrap();
                    }
                }

                // Conn B observes hook:k in memory and attempts finalize_batch_aof.
                // Conn B MUST block on io_mutex until Conn A completes write(2)
                // and advances aof_flushed_seq >= 1 (checked inside t_b right
                // after finalize_batch_aof returns).
                let b_entered = Arc::new((Mutex::new(false), Condvar::new()));
                let b_entered_t = Arc::clone(&b_entered);
                let b_done = Arc::new(AtomicBool::new(false));
                let b_done_t = Arc::clone(&b_done);
                let st_b = Arc::clone(&state);
                let t_b = std::thread::spawn(move || {
                    let mut conn_b = ConnState::new(true);
                    let mut reader = st_b.engine.reader();
                    let mut out = Vec::new();
                    st_b.handle_command(&[b"GET", b"hook:k"], &mut conn_b, &mut reader, &mut out);
                    assert_eq!(out, b"$6\r\nhook:v\r\n");
                    {
                        let (lk, cv) = &*b_entered_t;
                        *lk.lock().unwrap() = true;
                        cv.notify_all();
                    }
                    st_b.finalize_batch_aof(&mut conn_b, &mut out);
                    assert!(
                        st_b.aof_flushed_seq.load(Ordering::Acquire) >= 1,
                        "conn B returned from finalize_batch_aof before aof_flushed_seq >= 1 under {label}"
                    );
                    b_done_t.store(true, Ordering::Release);
                    out
                });

                // Wait until Conn B has observed hook:k and entered finalize_batch_aof.
                {
                    let (lk, cv) = &*b_entered;
                    let mut g = lk.lock().unwrap();
                    while !*g {
                        g = cv.wait(g).unwrap();
                    }
                }
                for _ in 0..256 {
                    std::thread::yield_now();
                }
                assert!(
                    !b_done.load(Ordering::Acquire),
                    "conn B must block in finalize_batch_aof while conn A holds io_mutex before write(2)"
                );

                // Release Conn A so swap + write(2) completes, unblocking Conn B.
                {
                    let (lk, cv) = &*gate;
                    let mut g = lk.lock().unwrap();
                    g.1 = true;
                    cv.notify_all();
                }

                assert_eq!(t_a.join().unwrap(), b"+OK\r\n");
                assert_eq!(t_b.join().unwrap(), b"$6\r\nhook:v\r\n");
                assert!(b_done.load(Ordering::Acquire));

                let replayed = ServerState::from_config(&hook_cfg).unwrap();
                assert_eq!(
                    replayed.engine.get(b"hook:k").unwrap().as_deref(),
                    Some(b"hook:v".as_slice())
                );
            }

            // 3. Fault-latch on read-only batch: if flushing Conn A's staged
            // write fails, Conn B's GET observing that unflushed write MUST be
            // rewritten to -ERR instead of returning unlogged state.
            {
                let aof_err_path = dir.join("err_vis.aof");
                let err_cfg = ServerConfig {
                    port: 0,
                    aof_path: Some(aof_err_path),
                    fsync_policy: policy,
                    ..ServerConfig::default()
                };
                let mut state = ServerState::from_config(&err_cfg).unwrap();
                state.aof_io_fault_hook = Some(Arc::new(|op, _path, _bytes| {
                    if op == AofIoOp::Flush {
                        return Err("injected read-visibility flush failure".to_string());
                    }
                    Ok(())
                }));
                let mut conn_a = ConnState::new(true);
                let mut conn_b = ConnState::new(true);
                let mut reader = state.engine.reader();
                let mut out_a = Vec::new();
                let mut out_b = Vec::new();

                state.handle_command(
                    &[b"SET", b"err:k", b"err:v"],
                    &mut conn_a,
                    &mut reader,
                    &mut out_a,
                );
                state.handle_command(&[b"GET", b"err:k"], &mut conn_b, &mut reader, &mut out_b);
                state.finalize_batch_aof(&mut conn_b, &mut out_b);

                assert!(
                    out_b.starts_with(b"-ERR AOF flush failed:"),
                    "read of unflushed state must fail closed on flush error, got {:?}",
                    String::from_utf8_lossy(&out_b)
                );
                assert!(state.aof_faulted.load(Ordering::Acquire));
            }

            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn aof_redesign_d_poisoned_io_mutex_latches_fault_and_refuses_writes() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-poison-io-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        state.aof_before_swap_hook = Some(Arc::new(|| {
            panic!("intentional panic while holding io_mutex");
        }));
        let state = Arc::new(state);

        // Trigger panic while holding io_mutex to poison it deterministically.
        let st_panic = Arc::clone(&state);
        let join_res = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let mut reader = st_panic.engine.reader();
            let mut out = Vec::new();
            st_panic.handle_command(&[b"SET", b"p:1", b"v1"], &mut conn, &mut reader, &mut out);
            st_panic.finalize_batch_aof(&mut conn, &mut out);
        })
        .join();
        assert!(
            join_res.is_err(),
            "expected thread holding io_mutex to panic"
        );

        // Background tick observing poisoned io_mutex MUST latch aof_faulted.
        state.sync_aof_if_dirty();
        assert!(
            state.aof_faulted.load(Ordering::Acquire),
            "poisoned io_mutex must latch aof_faulted so staging cannot grow unbounded"
        );

        // Subsequent writes MUST be refused immediately.
        let mut conn = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        state.handle_command(&[b"SET", b"p:2", b"v2"], &mut conn, &mut reader, &mut out);
        assert!(
            out.starts_with(b"-ERR AOF is in error state"),
            "writes after io_mutex poison must be refused, got {:?}",
            String::from_utf8_lossy(&out)
        );
        assert_eq!(state.engine.get(b"p:2").unwrap(), None);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_per_stripe_reads_stay_available_after_fault_and_unrelated_writes() {
        for policy in [FsyncPolicy::EverySec, FsyncPolicy::No] {
            let label = match policy {
                FsyncPolicy::EverySec => "everysec",
                FsyncPolicy::No => "no",
                FsyncPolicy::Always => "always",
            };
            let dir = std::env::temp_dir().join(format!(
                "expanse-kv-redesign-d-stripe-fault-{label}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let aof_path = dir.join("appendonly.aof");

            let cfg = ServerConfig {
                port: 0,
                aof_path: Some(aof_path),
                fsync_policy: policy,
                ..ServerConfig::default()
            };
            let mut state = ServerState::from_config(&cfg).unwrap();

            let k_logged = b"stripe_logged_key".as_slice();
            let s_logged = aof_key_stripe(k_logged);
            let mut k_unflushed = b"stripe_unflushed_0".to_vec();
            for i in 0..1000u32 {
                let cand = format!("stripe_unflushed_{i}").into_bytes();
                if aof_key_stripe(&cand) != s_logged {
                    k_unflushed = cand;
                    break;
                }
            }
            assert_ne!(aof_key_stripe(k_logged), aof_key_stripe(&k_unflushed));

            let fail_flush = Arc::new(AtomicBool::new(false));
            let fail_flush_hook = Arc::clone(&fail_flush);
            state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
                if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                    return Err("injected stripe flush error".to_string());
                }
                Ok(())
            }));

            let mut conn_a = ConnState::new(true);
            let mut conn_b = ConnState::new(true);
            let mut reader = state.engine.reader();
            let mut out = Vec::new();

            // 1. Write and flush k_logged (flushes_total == 1).
            state.handle_command(
                &[b"SET", k_logged, b"v1"],
                &mut conn_a,
                &mut reader,
                &mut out,
            );
            state.finalize_batch_aof(&mut conn_a, &mut out);
            assert_eq!(out, b"+OK\r\n");
            let flushes_after_logged = state
                .aof_io
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .file
                .flushes_total();
            assert_eq!(flushes_after_logged, 1);

            // 2. Stage k_unflushed on a distinct stripe WITHOUT flushing.
            out.clear();
            state.handle_command(
                &[b"SET", &k_unflushed, b"v2"],
                &mut conn_a,
                &mut reader,
                &mut out,
            );
            assert_eq!(out, b"+OK\r\n");

            // 3. Conn B reads k_logged + PING: unrelated stripe MUST NOT flush
            //    k_unflushed (zero-lock fast path; flushes_total stays 1).
            let mut out_b = Vec::new();
            state.handle_command(&[b"GET", k_logged], &mut conn_b, &mut reader, &mut out_b);
            state.handle_command(&[b"PING"], &mut conn_b, &mut reader, &mut out_b);
            state.finalize_batch_aof(&mut conn_b, &mut out_b);
            assert_eq!(out_b, b"$2\r\nv1\r\n+PONG\r\n");
            assert_eq!(
                state
                    .aof_io
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .file
                    .flushes_total(),
                1,
                "reading an unrelated already-flushed stripe under {label} must not flush staged writes on another stripe"
            );

            // 4. Fail flush of k_unflushed -> fault latches.
            fail_flush.store(true, Ordering::SeqCst);
            state.finalize_batch_aof(&mut conn_a, &mut out);
            assert!(out.starts_with(b"-ERR AOF flush failed:"));
            assert!(state.aof_faulted.load(Ordering::Acquire));

            // 5. After fault: GET k_logged, PING, INFO, and read-only EXEC on
            //    k_logged remain available; GET k_unflushed fails closed.
            out_b.clear();
            state.handle_command(&[b"GET", k_logged], &mut conn_b, &mut reader, &mut out_b);
            state.handle_command(&[b"PING"], &mut conn_b, &mut reader, &mut out_b);
            state.finalize_batch_aof(&mut conn_b, &mut out_b);
            assert_eq!(
                out_b, b"$2\r\nv1\r\n+PONG\r\n",
                "reads of already-flushed stripes and PING must remain available after fault under {label}"
            );

            out_b.clear();
            state.handle_command(&[b"INFO"], &mut conn_b, &mut reader, &mut out_b);
            state.finalize_batch_aof(&mut conn_b, &mut out_b);
            let info_text = String::from_utf8_lossy(&out_b);
            assert!(
                out_b.starts_with(b"$")
                    && info_text.contains("aof_faulted:1")
                    && !info_text.contains("db0:keys=")
                    && !info_text.contains("used_memory:"),
                "INFO under fault must stay available with aof_faulted:1 and omit unlogged counts under {label}, got {info_text:?}"
            );

            out_b.clear();
            state.handle_command(&[b"MULTI"], &mut conn_b, &mut reader, &mut out_b);
            state.handle_command(&[b"GET", k_logged], &mut conn_b, &mut reader, &mut out_b);
            state.handle_command(&[b"EXEC"], &mut conn_b, &mut reader, &mut out_b);
            state.finalize_batch_aof(&mut conn_b, &mut out_b);
            assert_eq!(out_b, b"+OK\r\n+QUEUED\r\n*1\r\n$2\r\nv1\r\n");

            out_b.clear();
            state.handle_command(
                &[b"GET", &k_unflushed],
                &mut conn_b,
                &mut reader,
                &mut out_b,
            );
            state.finalize_batch_aof(&mut conn_b, &mut out_b);
            assert!(
                out_b.starts_with(b"-ERR AOF flush failed:"),
                "GET on stripe with unflushed write must fail closed after fault under {label}, got {:?}",
                String::from_utf8_lossy(&out_b)
            );

            drop(reader);
            drop(state);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn aof_redesign_d_always_read_waits_for_fsync() {
        use std::sync::{Condvar, Mutex};

        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-always-vis-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let gate_hook = Arc::clone(&gate);
        let first_hook = Arc::new(AtomicBool::new(true));
        state.aof_before_swap_hook = Some(Arc::new(move || {
            if first_hook.swap(false, Ordering::SeqCst) {
                let (lk, cv) = &*gate_hook;
                let mut g = lk.lock().unwrap();
                g.0 = true;
                cv.notify_all();
                while !g.1 {
                    g = cv.wait(g).unwrap();
                }
            }
        }));
        let state = Arc::new(state);

        let st_a = Arc::clone(&state);
        let t_a = std::thread::spawn(move || {
            let mut conn_a = ConnState::new(true);
            let mut reader = st_a.engine.reader();
            let mut out = Vec::new();
            st_a.handle_command(
                &[b"SET", b"sync:k", b"sync:v"],
                &mut conn_a,
                &mut reader,
                &mut out,
            );
            st_a.finalize_batch_aof(&mut conn_a, &mut out);
            out
        });

        // Wait until Conn A has mutated memory and is paused inside io_mutex
        // BEFORE write(2) and sync_data().
        {
            let (lk, cv) = &*gate;
            let mut g = lk.lock().unwrap();
            while !g.0 {
                g = cv.wait(g).unwrap();
            }
        }

        let b_entered = Arc::new((Mutex::new(false), Condvar::new()));
        let b_entered_t = Arc::clone(&b_entered);
        let b_done = Arc::new(AtomicBool::new(false));
        let b_done_t = Arc::clone(&b_done);
        let st_b = Arc::clone(&state);
        let t_b = std::thread::spawn(move || {
            let mut conn_b = ConnState::new(true);
            let mut reader = st_b.engine.reader();
            let mut out = Vec::new();
            st_b.handle_command(&[b"GET", b"sync:k"], &mut conn_b, &mut reader, &mut out);
            assert_eq!(out, b"$6\r\nsync:v\r\n");
            {
                let (lk, cv) = &*b_entered_t;
                *lk.lock().unwrap() = true;
                cv.notify_all();
            }
            st_b.finalize_batch_aof(&mut conn_b, &mut out);
            assert!(
                st_b.aof_synced_seq.load(Ordering::Acquire) >= 1,
                "conn B returned under FsyncPolicy::Always before aof_synced_seq >= 1"
            );
            b_done_t.store(true, Ordering::Release);
            out
        });

        {
            let (lk, cv) = &*b_entered;
            let mut g = lk.lock().unwrap();
            while !*g {
                g = cv.wait(g).unwrap();
            }
        }
        for _ in 0..256 {
            std::thread::yield_now();
        }
        assert!(
            !b_done.load(Ordering::Acquire),
            "conn B must block in finalize_batch_aof until conn A's fdatasync completes"
        );

        {
            let (lk, cv) = &*gate;
            let mut g = lk.lock().unwrap();
            g.1 = true;
            cv.notify_all();
        }

        assert_eq!(t_a.join().unwrap(), b"+OK\r\n");
        assert_eq!(t_b.join().unwrap(), b"$6\r\nsync:v\r\n");
        assert!(b_done.load(Ordering::Acquire));

        drop(state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_error_replies_carry_read_dep_and_rewrite_on_fault() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-err-dep-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");
        let crash_copy = dir.join("crash.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn_a = ConnState::new(true);
        let mut conn_b = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out_a = Vec::new();
        let mut out_b = Vec::new();

        // 1. Conn A stages HSET err_k f v (unflushed). Conn B runs GET err_k
        //    via handle_command -> receives -WRONGTYPE. finalize_batch_aof MUST
        //    flush HSET err_k f v before the error reply leaves.
        state.handle_command(
            &[b"HSET", b"err_k", b"f", b"v"],
            &mut conn_a,
            &mut reader,
            &mut out_a,
        );
        assert_eq!(out_a, b":1\r\n");

        state.handle_command(&[b"GET", b"err_k"], &mut conn_b, &mut reader, &mut out_b);
        assert!(out_b.starts_with(b"-WRONGTYPE"));
        state.finalize_batch_aof(&mut conn_b, &mut out_b);
        assert!(out_b.starts_with(b"-WRONGTYPE"));

        std::fs::copy(&aof_path, &crash_copy).unwrap();
        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(crash_copy),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.hget(b"err_k", b"f").unwrap().as_deref(),
            Some(b"v".as_slice()),
            "HSET observed via -WRONGTYPE must survive immediate crash before conn A flushes"
        );
        drop(reader);
        drop(state);

        // 2. Dep-based rewrite on fault: Conn A stages SET int_k notanint
        //    (unflushed); flush fails; Conn B runs INCR int_k -> engine emits
        //    -ERR value is not an integer, which finalize_batch_aof MUST
        //    rewrite to -ERR AOF flush failed (dep > flushed_seq).
        let aof_err = dir.join("err_rewrite.aof");
        let err_cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_err),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut err_state = ServerState::from_config(&err_cfg).unwrap();
        err_state.aof_io_fault_hook = Some(Arc::new(|op, _path, _bytes| {
            if op == AofIoOp::Flush {
                return Err("injected err-dep flush failure".to_string());
            }
            Ok(())
        }));
        let mut reader2 = err_state.engine.reader();
        let mut ca = ConnState::new(true);
        let mut cb = ConnState::new(true);
        let mut oa = Vec::new();
        let mut ob = Vec::new();
        err_state.handle_command(
            &[b"SET", b"int_k", b"notanint"],
            &mut ca,
            &mut reader2,
            &mut oa,
        );
        err_state.handle_command(&[b"INCR", b"int_k"], &mut cb, &mut reader2, &mut ob);
        assert!(ob.starts_with(b"-ERR value is not an integer"));
        err_state.finalize_batch_aof(&mut cb, &mut ob);
        assert!(
            ob.starts_with(b"-ERR AOF flush failed:"),
            "state-dependent error reply with dep > flushed must rewrite to AOF -ERR on fault, got {:?}",
            String::from_utf8_lossy(&ob)
        );

        drop(reader2);
        drop(err_state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_deferred_admin_exec_with_save_flushes_read_dep() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-exec-save-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");
        let snap_path = dir.join("dump.ekv");
        let crash_copy = dir.join("crash.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            snapshot_path: Some(snap_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn_a = ConnState::new(true);
        let mut conn_b = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out_a = Vec::new();
        let mut out_b = Vec::new();

        // Conn A stages SET save_k save_v without flushing.
        state.handle_command(
            &[b"SET", b"save_k", b"save_v"],
            &mut conn_a,
            &mut reader,
            &mut out_a,
        );
        assert_eq!(out_a, b"+OK\r\n");

        // Conn B runs MULTI; GET save_k; SAVE; EXEC + finalize_batch_aof.
        state.handle_command(&[b"MULTI"], &mut conn_b, &mut reader, &mut out_b);
        state.handle_command(&[b"GET", b"save_k"], &mut conn_b, &mut reader, &mut out_b);
        state.handle_command(&[b"SAVE"], &mut conn_b, &mut reader, &mut out_b);
        state.handle_command(&[b"EXEC"], &mut conn_b, &mut reader, &mut out_b);
        state.finalize_batch_aof(&mut conn_b, &mut out_b);
        assert_eq!(
            out_b,
            b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n$6\r\nsave_v\r\n+OK\r\n"
        );

        // Immediate AOF crash snapshot before Conn A flushes or drops.
        std::fs::copy(&aof_path, &crash_copy).unwrap();
        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(crash_copy),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(b"save_k").unwrap().as_deref(),
            Some(b"save_v".as_slice()),
            "MULTI; GET k; SAVE; EXEC must flush k to AOF before returning"
        );

        drop(reader);
        drop(state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_info_flushes_staged_writes_before_reply() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-info-vis-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");
        let crash_copy = dir.join("crash.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn_a = ConnState::new(true);
        let mut conn_b = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out_a = Vec::new();
        let mut out_b = Vec::new();

        state.handle_command(
            &[b"SET", b"info_k", b"info_v"],
            &mut conn_a,
            &mut reader,
            &mut out_a,
        );
        assert_eq!(out_a, b"+OK\r\n");

        state.handle_command(&[b"INFO"], &mut conn_b, &mut reader, &mut out_b);
        state.finalize_batch_aof(&mut conn_b, &mut out_b);
        assert!(String::from_utf8_lossy(&out_b).contains("keys=1"));

        std::fs::copy(&aof_path, &crash_copy).unwrap();
        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(crash_copy),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(b"info_k").unwrap().as_deref(),
            Some(b"info_v".as_slice()),
            "INFO exposing keys=1 must flush staged writes to AOF before returning"
        );

        drop(reader);
        drop(state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_always_poisoned_io_mutex_uses_synced_watermark() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-always-poison-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::Always,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();

        let panic_on_sync = Arc::new(AtomicBool::new(false));
        let panic_on_sync_hook = Arc::clone(&panic_on_sync);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Sync && panic_on_sync_hook.swap(false, Ordering::SeqCst) {
                panic!(
                    "intentional panic inside AofIoOp::Sync after write(2) and before sync_data()"
                );
            }
            Ok(())
        }));
        let state = Arc::new(state);

        // 1. Write k1 (synced: flushed_seq == 1, synced_seq == 1).
        {
            let mut conn = ConnState::new(true);
            assert_eq!(
                exec_cmd(&state, &mut conn, &[b"SET", b"k1", b"v1"]),
                b"+OK\r\n"
            );
            assert_eq!(state.aof_flushed_seq.load(Ordering::Acquire), 1);
            assert_eq!(state.aof_synced_seq.load(Ordering::Acquire), 1);
        }

        // 2. Write k2: write(2) advances flushed_seq to 2, then panic inside
        //    AofIoOp::Sync poisons io_mutex while synced_seq remains 1.
        panic_on_sync.store(true, Ordering::SeqCst);
        let st_panic = Arc::clone(&state);
        let join_res = std::thread::spawn(move || {
            let mut conn = ConnState::new(true);
            let _ = exec_cmd(&st_panic, &mut conn, &[b"SET", b"k2", b"v2"]);
        })
        .join();
        assert!(join_res.is_err());
        assert_eq!(state.aof_flushed_seq.load(Ordering::Acquire), 2);
        assert_eq!(state.aof_synced_seq.load(Ordering::Acquire), 1);

        // 3. Under FsyncPolicy::Always, GET k2 (dep=2) must NOT pass via
        //    flushed_seq=2; poisoned io_mutex must return synced_seq=1 and
        //    rewrite GET k2 to -ERR AOF I/O mutex poisoned.
        let mut conn_b = ConnState::new(true);
        let out_k2 = exec_cmd(&state, &mut conn_b, &[b"GET", b"k2"]);
        assert!(
            out_k2.starts_with(b"-ERR AOF I/O mutex poisoned"),
            "flushed-but-unsynced key under Always must fail closed on poisoned io_mutex, got {:?}",
            String::from_utf8_lossy(&out_k2)
        );
        assert!(state.aof_faulted.load(Ordering::Acquire));

        drop(state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn aof_redesign_d_info_stays_available_under_fault_without_unlogged_counts() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-redesign-d-info-fault-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut state = ServerState::from_config(&cfg).unwrap();
        let fail_flush = Arc::new(AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected info-fault flush failure".to_string());
            }
            Ok(())
        }));

        let mut conn_a = ConnState::new(true);
        let mut conn_b = ConnState::new(true);
        let mut reader = state.engine.reader();
        let mut out = Vec::new();

        // 1. Flush k1 cleanly; INFO reports aof_faulted:0 and db0:keys=1.
        state.handle_command(&[b"SET", b"k1", b"v1"], &mut conn_a, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn_a, &mut out);
        assert_eq!(out, b"+OK\r\n");

        out.clear();
        state.handle_command(&[b"INFO"], &mut conn_b, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn_b, &mut out);
        let healthy_info = String::from_utf8_lossy(&out);
        assert!(out.starts_with(b"$"));
        assert!(healthy_info.contains("aof_faulted:0"));
        assert!(healthy_info.contains("db0:keys=1"));
        assert!(healthy_info.contains("used_memory:"));

        // 2. Stage k2 and fail flush -> latched fault with unflushed tail.
        out.clear();
        fail_flush.store(true, Ordering::SeqCst);
        state.handle_command(&[b"SET", b"k2", b"v2"], &mut conn_a, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn_a, &mut out);
        assert!(out.starts_with(b"-ERR AOF flush failed:"));
        assert!(state.aof_faulted.load(Ordering::Acquire));

        // 3. INFO stays available (bulk reply), reports aof_faulted:1, and
        //    omits db0:keys= / used_memory: while DBSIZE still fails closed.
        out.clear();
        state.handle_command(&[b"INFO"], &mut conn_b, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn_b, &mut out);
        let fault_info = String::from_utf8_lossy(&out);
        assert!(
            out.starts_with(b"$"),
            "INFO must return a bulk reply during AOF fault, got {fault_info:?}"
        );
        assert!(fault_info.contains("aof_enabled:1"));
        assert!(fault_info.contains("aof_faulted:1"));
        assert!(!fault_info.contains("db0:keys="));
        assert!(!fault_info.contains("used_memory:"));

        out.clear();
        state.handle_command(&[b"DBSIZE"], &mut conn_b, &mut reader, &mut out);
        state.finalize_batch_aof(&mut conn_b, &mut out);
        assert!(
            out.starts_with(b"-ERR AOF flush failed:"),
            "DBSIZE must still fail closed during AOF fault with unflushed tail, got {:?}",
            String::from_utf8_lossy(&out)
        );

        drop(reader);
        drop(state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "diag-batch-telemetry")]
    #[test]
    fn diag_batch_telemetry_records_exact_slow_path_and_nopressure_counts() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-batch-telemetry-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 1. No-pressure SET (maxmemory = 0, AOF enabled): zero slow-path hits,
        // zero concurrent eviction steps, zero skipped AOF tickets.
        let nopressure_cfg = ServerConfig {
            aof_path: Some(dir.join("nopressure.aof")),
            fsync_policy: FsyncPolicy::EverySec,
            engine: EngineConfig {
                max_memory: 0,
                eviction_policy: EvictionPolicy::NoEviction,
                shards: 4,
            },
            ..ServerConfig::default()
        };
        let np_state = ServerState::from_config(&nopressure_cfg).unwrap();
        let mut conn = ConnState::new(true);
        let mut reader = np_state.engine.reader();
        let mut out = Vec::new();

        batch_telemetry::clear_for_test();
        batch_telemetry::begin_batch(0, 1);
        np_state.handle_command(&[b"SET", b"np:k", b"val"], &mut conn, &mut reader, &mut out);
        np_state.finalize_batch_aof(&mut conn, &mut out);
        batch_telemetry::end_batch(1);
        assert_eq!(out, b"+OK\r\n");

        let np_recs = batch_telemetry::take_records_for_test();
        assert_eq!(np_recs.len(), 1);
        assert_eq!(np_recs[0].cmds, 1);
        assert_eq!(np_recs[0].slow_path_hits, 0);
        assert_eq!(np_recs[0].evict_concurrent_steps, 0);
        assert_eq!(np_recs[0].skipped_aof_tickets, 0);
        assert!(np_recs[0].end_ns >= np_recs[0].start_ns);
        drop(reader);
        drop(np_state);

        // 2. Full-cache SET forcing dispatch_with_eviction_slow_path:
        // Fill a 32 KiB cache with small 512 B keys, then insert a 20 KiB value
        // pushing `mem_used` ~20 KiB over `max_memory` (> 16 x 512 B concurrent
        // victim budget), so the next `SET` exhausts concurrent eviction and
        // enters `dispatch_with_eviction_slow_path` exactly once.
        let evict_cfg = ServerConfig {
            aof_path: Some(dir.join("evict.aof")),
            fsync_policy: FsyncPolicy::EverySec,
            engine: EngineConfig {
                max_memory: 32 * 1024,
                eviction_policy: EvictionPolicy::AllKeysLru,
                shards: 1,
            },
            ..ServerConfig::default()
        };
        let ev_state = ServerState::from_config(&evict_cfg).unwrap();
        let mut ev_conn = ConnState::new(true);
        let mut ev_reader = ev_state.engine.reader();
        let mut ev_out = Vec::new();
        let small_val = vec![b'a'; 512];
        for i in 0..80u32 {
            let k = format!("k:{i:03}");
            ev_out.clear();
            ev_state.handle_command(
                &[b"SET", k.as_bytes(), &small_val],
                &mut ev_conn,
                &mut ev_reader,
                &mut ev_out,
            );
            ev_state.finalize_batch_aof(&mut ev_conn, &mut ev_out);
            assert_eq!(ev_out, b"+OK\r\n");
        }
        let big_val = vec![b'b'; 20 * 1024];
        ev_out.clear();
        ev_state.handle_command(
            &[b"SET", b"big:key", &big_val],
            &mut ev_conn,
            &mut ev_reader,
            &mut ev_out,
        );
        ev_state.finalize_batch_aof(&mut ev_conn, &mut ev_out);
        assert_eq!(ev_out, b"+OK\r\n");

        ev_out.clear();
        batch_telemetry::clear_for_test();
        batch_telemetry::begin_batch(0, 2);
        ev_state.handle_command(
            &[b"SET", b"trigger:key", &small_val],
            &mut ev_conn,
            &mut ev_reader,
            &mut ev_out,
        );
        ev_state.finalize_batch_aof(&mut ev_conn, &mut ev_out);
        batch_telemetry::end_batch(1);
        assert_eq!(ev_out, b"+OK\r\n");

        // Dump to NDJSON and parse exact field values (no substring match).
        let parse_u64_field = |line: &str, field: &str| -> u64 {
            let needle = format!("\"{field}\":");
            let start = line
                .find(&needle)
                .unwrap_or_else(|| panic!("missing field {field} in {line}"))
                + needle.len();
            let rest = &line[start..];
            let end = rest.find([',', '}']).unwrap_or(rest.len());
            rest[..end]
                .parse::<u64>()
                .unwrap_or_else(|e| panic!("bad u64 for {field} in {line}: {e}"))
        };

        let dump_path = dir.join("telemetry.ndjson");
        let dumped = batch_telemetry::dump_to_path(&dump_path).unwrap();
        assert_eq!(dumped, 1);
        let raw = std::fs::read_to_string(&dump_path).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 2, "expected 1 batch line + 1 _meta line");
        let rec_line = lines[0];
        let meta_line = lines[1];
        assert_eq!(parse_u64_field(rec_line, "cmds"), 1);
        assert_eq!(parse_u64_field(rec_line, "slow_path_hits"), 1);
        assert_eq!(
            parse_u64_field(rec_line, "evict_concurrent_steps"),
            (CONCURRENT_EVICT_MAX_ATTEMPTS * CONCURRENT_EVICT_MAX_VICTIMS_PER_ATTEMPT) as u64,
            "expected exactly 4 attempts x 4 victims before slow path: {rec_line}"
        );
        assert_eq!(
            parse_u64_field(rec_line, "skipped_aof_tickets"),
            (1 + CONCURRENT_EVICT_MAX_ATTEMPTS) as u64,
            "expected 1 initial + 4 retry skipped AOF tickets before slow path: {rec_line}"
        );
        assert_eq!(
            parse_u64_field(rec_line, "duration_ns"),
            parse_u64_field(rec_line, "end_ns") - parse_u64_field(rec_line, "start_ns")
        );
        assert_eq!(parse_u64_field(meta_line, "written_records"), 1);
        assert_eq!(parse_u64_field(meta_line, "dropped_records"), 0);

        // 3. Deterministic contended wait attribution: holder acquires
        // `tx_gate.write()`, signals readiness, then waits on an atomic
        // handshake until the waiter is entering `tx_gate.read(0)` and holds
        // for 2 ms before releasing; asserts the wait lands in
        // `tx_gate_read_wait_ns` (>= 500 us, proving blocking) while unrelated
        // wait fields remain 0.
        let gate = std::sync::Arc::new(StripedTxGate::new());
        let gate_bg = std::sync::Arc::clone(&gate);
        let waiter_entering = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let waiter_entering_bg = std::sync::Arc::clone(&waiter_entering);
        let (tx_ready, rx_ready) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _wg = gate_bg.write();
            tx_ready.send(()).unwrap();
            while !waiter_entering_bg.load(std::sync::atomic::Ordering::Acquire) {
                std::thread::yield_now();
            }
            let t0 = std::time::Instant::now();
            while t0.elapsed() < std::time::Duration::from_millis(2) {
                std::thread::yield_now();
            }
        });
        rx_ready.recv().unwrap();
        batch_telemetry::clear_for_test();
        batch_telemetry::begin_batch(0, 3);
        waiter_entering.store(true, std::sync::atomic::Ordering::Release);
        let _rg = gate.read(0);
        drop(_rg);
        batch_telemetry::end_batch(1);
        holder.join().unwrap();

        let wait_recs = batch_telemetry::take_records_for_test();
        assert_eq!(wait_recs.len(), 1);
        assert!(
            wait_recs[0].tx_gate_read_wait_ns >= 500_000,
            "expected contended tx_gate_read_wait_ns >= 500 us (25% of 2 ms hold), got {}",
            wait_recs[0].tx_gate_read_wait_ns
        );
        assert_eq!(wait_recs[0].tx_gate_write_wait_ns, 0);
        assert_eq!(wait_recs[0].aof_key_gate_wait_ns, 0);
        assert_eq!(wait_recs[0].buf_mutex_wait_ns, 0);
        assert_eq!(wait_recs[0].aof_cond_wait_ns, 0);
        assert_eq!(wait_recs[0].io_mutex_wait_ns, 0);

        // 4. Deterministic aof_cond vs buf_mutex split: block a thread inside
        // `swap_and_write_under_io`'s `aof_cond.wait(...)` until `buf.waiters`
        // reaches 1, then advance `next_emit_seq` and notify; assert the wait
        // is attributed to `aof_cond_wait_ns` (fails if routed into buf_mutex).
        drop(ev_reader);
        let cond_state = std::sync::Arc::new(ev_state);
        let cond_state_bg = std::sync::Arc::clone(&cond_state);
        let cond_worker = std::thread::spawn(move || {
            let buf_mutex = cond_state_bg.aof.as_ref().expect("aof enabled");
            let mut io_guard = cond_state_bg
                .aof_io
                .as_ref()
                .expect("aof_io enabled")
                .lock()
                .unwrap();
            let target_seq = buf_mutex.lock().unwrap().next_emit_seq + 1;
            batch_telemetry::clear_for_test();
            batch_telemetry::begin_batch(1, 4);
            cond_state_bg
                .swap_and_write_under_io(&mut io_guard, buf_mutex, target_seq)
                .expect("swap_and_write_under_io succeeds after notify");
            batch_telemetry::end_batch(1);
            batch_telemetry::take_records_for_test()
        });
        let buf_mutex = cond_state.aof.as_ref().expect("aof enabled");
        let cond_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let mut g = buf_mutex.lock().unwrap();
            if g.waiters > 0 {
                g.next_emit_seq += 1;
                cond_state.aof_cond.notify_all();
                break;
            }
            drop(g);
            assert!(
                !cond_worker.is_finished(),
                "cond_worker exited before entering aof_cond.wait"
            );
            assert!(
                std::time::Instant::now() < cond_deadline,
                "timed out waiting for cond_worker to enter aof_cond.wait"
            );
            std::thread::yield_now();
        }
        let cond_recs = cond_worker.join().unwrap();
        assert_eq!(cond_recs.len(), 1);
        assert!(
            cond_recs[0].aof_cond_wait_ns > 0,
            "expected aof_cond_wait_ns > 0 when blocked in aof_cond.wait, got {}",
            cond_recs[0].aof_cond_wait_ns
        );
        assert_eq!(cond_recs[0].io_mutex_wait_ns, 0);

        drop(cond_state);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
