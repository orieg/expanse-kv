//! RESP2/RESP3 command router, per-connection state (`MULTI`/`EXEC`, `AUTH`,
//! `HELLO`), and AOF persistence integration (`docs/PRD.md` §4.2, §7 Phase 3).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use expanse_kv_core::resp::{
    encode_array_header, encode_bulk_string, encode_integer, encode_null, encode_null_bulk,
    encode_simple_error, encode_simple_string,
};
use expanse_kv_engine::{
    Engine, EngineError, EngineReader, KeyType, LexBound, ScoreBound, SetOptions,
};
use expanse_kv_persist::aof::{
    AofWriter, FsyncPolicy, encode_aof_command, replay_aof, rewrite_aof_atomic,
};
use expanse_kv_persist::snapshot::{SnapshotRecord, load_snapshot, save_snapshot_atomic};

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

/// Sequenced AOF commit state pairing [`AofWriter`] with a small reorder
/// buffer so mutations execute in parallel across [`AofKeyGate`] stripes while
/// emitting to the single AOF stream in strict pre-visibility global sequence
/// order (preserving both same-key and cross-key causal order, plus coalesced
/// group commit under [`FsyncPolicy::Always`]).
pub struct AofCommitState {
    writer: AofWriter,
    next_emit_seq: u64,
    pending: BTreeMap<u64, Option<Vec<u8>>>,
    waiter_results: BTreeMap<u64, Result<(), String>>,
}

impl AofCommitState {
    fn new(writer: AofWriter) -> Self {
        Self {
            writer,
            next_emit_seq: 0,
            pending: BTreeMap::new(),
            waiter_results: BTreeMap::new(),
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

    fn commit(mut self, args: &[&[u8]], encode_buf: &mut Vec<u8>) -> Result<(), String> {
        let Some(seq) = self.seq.take() else {
            return Ok(());
        };
        self.state.commit_aof_ordered(seq, Some((args, encode_buf)))
    }
}

impl Drop for AofSeqTicket<'_> {
    fn drop(&mut self) {
        if let Some(seq) = self.seq.take() {
            let _skip = self.state.commit_aof_ordered(seq, None);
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
            aof_fsync: config.fsync_policy,
            snapshot_path: None,
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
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
                    let _stats = replay_aof(path, true, |cmd| {
                        sink.clear();
                        temp.dispatch_direct(cmd, &mut replay_state, &mut reader, &mut sink, false);
                        Ok(())
                    })
                    .map_err(|e| format!("failed to replay AOF `{}`: {e}", path.display()))?;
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
            aof_fsync: config.fsync_policy,
            snapshot_path: config.snapshot_path.clone(),
            tx_gate: StripedTxGate::new(),
            aof_key_gate: AofKeyGate::new(),
            #[cfg(test)]
            aof_pre_apply_hook: None,
            #[cfg(test)]
            aof_pre_append_hook: None,
        })
    }

    /// Periodically flushes and fsyncs buffered AOF writes when
    /// `FsyncPolicy::EverySec` is configured.
    pub fn sync_aof_if_dirty(&self) {
        if self.aof_fsync == FsyncPolicy::EverySec
            && let Some(aof_mutex) = &self.aof
            && let Ok(mut guard) = aof_mutex.lock()
        {
            let _sync_res = guard.writer.sync_if_dirty();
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
        let _written = rewrite_aof_atomic(&target_path, |sink| {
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
                            if let Ok(Some(val)) = self.engine.get(&key) {
                                sink.write_command(&[b"SET", &key, &val])?;
                            }
                        }
                        KeyType::Hash => {
                            let mut hcur: Option<Vec<u8>> = None;
                            while let Ok(hp) = self.engine.hscan(&key, hcur.as_deref(), 256) {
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
                            if let Ok(items) = self.engine.zrange_by_rank(&key, 0, -1, false) {
                                for (m, s) in items {
                                    let s_str = format_score(s);
                                    sink.write_command(&[b"ZADD", &key, s_str.as_bytes(), &m])?;
                                }
                            }
                        }
                        KeyType::Bitmap => {
                            if let Ok(bits) = self.engine.bitmap_set_offsets(&key) {
                                for off in bits {
                                    let off_s = off.to_string();
                                    sink.write_command(&[b"SETBIT", &key, off_s.as_bytes(), b"1"])?;
                                }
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

        guard.writer = AofWriter::open(&target_path, self.aof_fsync)
            .map_err(|e| format!("ERR failed to reopen rewritten AOF: {e}"))?;
        Ok(())
    }

    /// Flushes and fsyncs the AOF file during graceful shutdown.
    ///
    /// # Errors
    /// Returns an error string if flushing or fsyncing fails.
    pub fn flush_aof(&self) -> Result<(), String> {
        if let Some(aof_mutex) = &self.aof {
            let mut guard = aof_mutex
                .lock()
                .map_err(|_| "AOF mutex poisoned".to_string())?;
            guard
                .writer
                .flush_and_sync()
                .map_err(|e| format!("AOF flush failed: {e}"))?;
        }
        Ok(())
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
                    let mutated = self.handle_set(args, conn.resp3, reader, out);
                    if mutated {
                        #[cfg(test)]
                        if let Some(ref hook) = self.aof_pre_append_hook {
                            hook(args);
                        }
                        if let Err(e) = seq_ticket.commit(args, &mut conn.aof_encode_buf) {
                            out.truncate(reply_start);
                            self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                            encode_simple_error(e.as_bytes(), out);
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
                let queued = std::mem::take(&mut conn.queued);
                let _tx_guard = self.tx_gate.write();
                encode_array_header(queued.len(), out);
                for qcmd in &queued {
                    let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                    // Pass log_aof=true via dispatch_in_tx (skip nested tx_gate lock).
                    self.dispatch_direct_inner(&refs, conn, reader, out, true, true);
                }
                return;
            }
            _ => {}
        }

        if conn.in_multi {
            conn.queued.push(args.iter().map(|s| s.to_vec()).collect());
            encode_simple_string(b"QUEUED", out);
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
    /// On I/O failure, the caller truncates the client reply and returns an
    /// error; the already-applied in-memory mutation is not rolled back
    /// (append-after-apply semantics; only a successful `BGREWRITEAOF` before
    /// restart repairs the missing AOF command, while a restart without a prior
    /// rewrite drops the unlogged in-memory change permanently). Passive/active
    /// TTL expiry deletes and `maxmemory` eviction deletes are not logged to
    /// the AOF (TTL expiry is persisted via absolute `PXAT`/`PEXPIREAT`
    /// timestamps; eviction remains in-memory only).
    fn commit_aof_ordered(
        &self,
        seq: u64,
        payload: Option<(&[&[u8]], &mut Vec<u8>)>,
    ) -> Result<(), String> {
        let Some(aof_mutex) = &self.aof else {
            return Ok(());
        };
        let encoded_opt: Option<&[u8]> = if let Some((args, encode_buf)) = payload {
            let rewritten = rewrite_relative_ttl_for_aof(args, self.engine.now_ms());
            encode_buf.clear();
            if let Some(ref owned) = rewritten {
                let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
                encode_aof_command(&refs, encode_buf);
            } else {
                encode_aof_command(args, encode_buf);
            }
            Some(encode_buf.as_slice())
        } else {
            None
        };

        let mut st = aof_mutex
            .lock()
            .map_err(|_| "ERR AOF mutex poisoned".to_string())?;

        if seq != st.next_emit_seq {
            st.pending.insert(seq, encoded_opt.map(<[u8]>::to_vec));
            while st.next_emit_seq <= seq {
                st = self
                    .aof_cond
                    .wait(st)
                    .map_err(|_| "ERR AOF mutex poisoned".to_string())?;
            }
            return st.waiter_results.remove(&seq).unwrap_or(Ok(()));
        }

        // Fast path: our sequence is next in line. Emit ourselves + drain any
        // contiguous ready waiters in one coalesced batch.
        let mut wrote_any = false;
        let mut appended_count = 0u64;
        let mut own_result = Ok(());
        if let Some(bytes) = encoded_opt {
            match st.writer.append_raw_buffered(bytes) {
                Ok(()) => {
                    wrote_any = true;
                    appended_count += 1;
                }
                Err(e) => {
                    own_result = Err(format!("ERR AOF append failed: {e}"));
                }
            }
        }
        st.next_emit_seq = seq + 1;

        let mut drained_seqs: Vec<(u64, Result<(), String>)> = Vec::new();
        loop {
            let cur_seq = st.next_emit_seq;
            let Some(next_payload) = st.pending.remove(&cur_seq) else {
                break;
            };
            let res = if let Some(bytes) = next_payload {
                match st.writer.append_raw_buffered(&bytes) {
                    Ok(()) => {
                        wrote_any = true;
                        appended_count += 1;
                        Ok(())
                    }
                    Err(e) => Err(format!("ERR AOF append failed: {e}")),
                }
            } else {
                Ok(())
            };
            drained_seqs.push((cur_seq, res));
            st.next_emit_seq = cur_seq + 1;
        }

        let sync_res = if wrote_any {
            st.writer
                .apply_fsync_policy()
                .map_err(|e| format!("ERR AOF append failed: {e}"))
        } else {
            Ok(())
        };

        if appended_count > 0 {
            self.metrics
                .aof_appends_total
                .fetch_add(appended_count, Ordering::Relaxed);
        }

        if own_result.is_ok()
            && let Err(ref e) = sync_res
        {
            own_result = Err(e.clone());
        }

        if !drained_seqs.is_empty() {
            for (dseq, mut dres) in drained_seqs {
                if dres.is_ok()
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
        self.dispatch_direct_inner(args, conn, reader, out, log_aof, false);
    }

    fn dispatch_direct_inner(
        &self,
        args: &[&[u8]],
        conn: &mut ConnState,
        reader: &mut EngineReader<'_>,
        out: &mut Vec<u8>,
        log_aof: bool,
        in_tx: bool,
    ) {
        if args.is_empty() {
            return;
        }
        let reply_start = out.len();
        let mut cmd_buf = [0u8; 24];
        let cmd = uppercase_stack(args[0], &mut cmd_buf);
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
        // lock(s) and *before* mutating engine state. Dropping an uncommitted
        // ticket automatically skips its slot so waiters never hang.
        let seq_ticket = if log_aof && self.aof.is_some() && is_mutating_command(cmd) {
            AofSeqTicket::acquire(self)
        } else {
            AofSeqTicket::none(self)
        };
        #[cfg(test)]
        if log_aof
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
                        Some(expected) if supplied == expected.as_slice() => {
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
            b"SAVE" => match self.save_snapshot() {
                Ok(()) => encode_simple_string(b"OK", out),
                Err(msg) => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(msg.as_bytes(), out);
                }
            },
            b"BGSAVE" => match self.save_snapshot() {
                Ok(()) => encode_simple_string(b"Background saving started", out),
                Err(msg) => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(msg.as_bytes(), out);
                }
            },
            b"BGREWRITEAOF" => match self.rewrite_aof_inner(in_tx) {
                Ok(()) => {
                    encode_simple_string(b"Background append only file rewriting started", out)
                }
                Err(msg) => {
                    self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    encode_simple_error(msg.as_bytes(), out);
                }
            },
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
                mutated = self.handle_set(args, conn.resp3, reader, out);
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
            #[cfg(test)]
            if let Some(ref hook) = self.aof_pre_append_hook {
                hook(args);
            }
            if let Err(e) = seq_ticket.commit(args, &mut conn.aof_encode_buf) {
                out.truncate(reply_start);
                self.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                encode_simple_error(e.as_bytes(), out);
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
                        && supplied != expected.as_slice()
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
    ) -> bool {
        if args.len() < 3 {
            self.err_arity("set", out);
            return false;
        }
        let mut opts = SetOptions::default();
        let mut i = 3usize;
        while i < args.len() {
            let flag = ascii_upper(args[i]);
            match flag.as_slice() {
                b"NX" => opts.nx = true,
                b"XX" => opts.xx = true,
                b"KEEPTTL" => opts.keep_ttl = true,
                b"GET" => opts.get_prev = true,
                b"EX" => {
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
                    i += 1;
                    let Some(ts) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    opts.expiry_ms = Some(if ts <= 0 {
                        0
                    } else {
                        (ts as u64).saturating_mul(1000)
                    });
                }
                b"PXAT" => {
                    i += 1;
                    let Some(ts) = args.get(i).and_then(|s| parse_i64(s)) else {
                        self.err_syntax(out);
                        return false;
                    };
                    opts.expiry_ms = Some(if ts <= 0 { 0 } else { ts as u64 });
                }
                _ => {
                    self.err_syntax(out);
                    return false;
                }
            }
            i += 1;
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
            queued: Vec::new(),
            client_name: None,
            should_close: false,
            worker_stripe: 0,
            aof_encode_buf: Vec::new(),
        }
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
    matches!(
        cmd,
        b"SET"
            | b"MSET"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"DEL"
            | b"UNLINK"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"PERSIST"
            | b"HSET"
            | b"HDEL"
            | b"ZADD"
            | b"ZREM"
            | b"ZREMRANGEBYSCORE"
            | b"SETBIT"
            | b"FLUSHDB"
            | b"FLUSHALL"
    )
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

/// Simple Redis-compatible `*` / `?` glob matcher.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star_p = Some(p);
            star_t = t;
            p += 1;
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
}
