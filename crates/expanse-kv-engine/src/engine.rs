//! Core in-memory KV engine (`docs/PRD.md` §3, §4.2, §7 Phase 2).

use crate::cursor::{collect_prefix, scan_prefix_batch, scan_range_forward, scan_range_reverse};
use crate::slab::{INLINE_MAX_LEN, KeyType, SlotEntry, SlotPayload, ValueSlab};
use core::fmt;
use expanse_kv_core::key::{
    PREFIX_STRING, decode_hash_field_key, decode_string_key, decode_ttl_key, decode_zset_score_key,
    encode_hash_field_key, encode_hash_prefix, encode_string_key, encode_ttl_key,
    encode_zset_member_key, encode_zset_member_prefix, encode_zset_score_bound,
    encode_zset_score_key, encode_zset_score_prefix,
};
use expanse_trie::domain::escape_encode;
use expanse_trie::strmap::NulFreeStr;
use expanse_trie::sync::{StrReader, SyncExpanseOrderedBytesMap, SyncExpanseSet};

/// Maximum number of items returned by a single `SCAN` or `HSCAN` page,
/// preventing client-controlled `COUNT` values from causing OOM aborts.
pub const MAX_SCAN_COUNT: usize = 10_000;

/// Fast word-at-a-time 64-bit key hash with Murmur3 `fmix64` finalizer avalanche
/// for shard routing (`P` power of 2).
///
/// The finalizer avalanches all 64 bits of the accumulated state (including
/// trailing bytes of 8/16/24-byte keys in the upper bits of the final 8-byte
/// chunk) into the low `shard_mask` bits.
#[inline]
fn shard_for_key(key: &[u8], shard_mask: usize) -> usize {
    if shard_mask == 0 {
        return 0;
    }
    const K: u64 = 0x517c_c1b7_2722_0a95;
    let mut h = (key.len() as u64).wrapping_mul(K);
    let (chunks, rem) = key.as_chunks::<8>();
    for &chunk in chunks {
        h = (h.rotate_left(5) ^ u64::from_le_bytes(chunk)).wrapping_mul(K);
    }
    for &b in rem {
        h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(K);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    (h as usize) & shard_mask
}

/// Reusable optimistic reader handle for [`Engine`].
///
/// Wraps one `StrReader` per shard and carries a reusable stack buffer so
/// hot-path string lookups avoid both heap allocation and per-call 512-byte
/// stack zero-initialization.
pub struct EngineReader<'a> {
    str_readers: Vec<StrReader<'a>>,
    shard_mask: usize,
    escape_buf: [u8; 512],
}

/// SWAR 8-byte-at-a-time check for any byte `<= 0x01` (`0x00` or `0x01`).
#[inline]
fn has_escape_byte(key: &[u8]) -> bool {
    let (chunks, rem) = key.as_chunks::<8>();
    for &chunk in chunks {
        let w = u64::from_ne_bytes(chunk);
        if (w.wrapping_sub(0x0202_0202_0202_0202) & !w & 0x8080_8080_8080_8080) != 0 {
            return true;
        }
    }
    rem.iter().any(|&b| b <= 0x01)
}

/// Escapes `[PREFIX_STRING, key...]` into `out` matching `expanse_trie::domain::escape_encode`
/// (`0x00` -> `[0x01, 0x01]`, `0x01` -> `[0x01, 0x02]`), returning `Some(len)`
/// if it fits in `out` or `None` if `key` is too long for the stack buffer.
#[inline]
fn escape_string_key_into_buf(key: &[u8], out: &mut [u8; 512]) -> Option<usize> {
    if key.len() > 254 {
        return None;
    }
    // PREFIX_STRING == 0x01 escapes to [0x01, 0x02].
    out[0] = 0x01;
    out[1] = 0x02;
    // Fast SWAR scan: 99.99% of keys contain no 0x00 or 0x01 bytes.
    if !has_escape_byte(key) {
        let end = 2 + key.len();
        out[2..end].copy_from_slice(key);
        return Some(end);
    }
    let mut pos = 2usize;
    for &b in key {
        if b <= 0x01 {
            out[pos] = 0x01;
            out[pos + 1] = b + 1;
            pos += 2;
        } else {
            out[pos] = b;
            pos += 1;
        }
    }
    Some(pos)
}

impl<'a> EngineReader<'a> {
    #[inline]
    fn get_string_handle(&mut self, key: &[u8]) -> Option<u64> {
        let sid = shard_for_key(key, self.shard_mask);
        if let Some(len) = escape_string_key_into_buf(key, &mut self.escape_buf) {
            let nfs = NulFreeStr::new(&self.escape_buf[..len]).expect("escaped key has no NUL");
            self.str_readers[sid].get(nfs)
        } else {
            let mut raw = Vec::with_capacity(key.len() + 1);
            encode_string_key(key, &mut raw);
            let escaped = escape_encode(&raw);
            let nfs = NulFreeStr::new(&escaped).expect("escaped key has no NUL");
            self.str_readers[sid].get(nfs)
        }
    }
}
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Memory eviction policy (`docs/PRD.md` §3.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvictionPolicy {
    /// Return [`EngineError::Oom`] on writes when `max_memory` is exceeded.
    #[default]
    NoEviction,
    /// Evict soonest-expiring keys directly from the ordered TTL trie.
    VolatileTtl,
    /// Evict least-recently-used keys using sampled 24-bit LRU timestamps.
    AllKeysLru,
}

/// Candidate victim selected by [`Engine::peek_eviction_candidate`] for
/// concurrent lock-striped eviction under `tx_gate.read()`.
///
/// Carries the exact identity observed at peek time (`handle` + `lru24` +
/// in-place `version` for `allkeys-lru`, or `expiry_ms` for `volatile-ttl`) so
/// [`Engine::delete_victim_if_unchanged`] can skip deletion if a concurrent
/// reader or writer touched, replaced, or persisted the key before its AOF
/// stripe was acquired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvictionCandidate {
    /// Candidate selected under [`EvictionPolicy::AllKeysLru`].
    Lru {
        /// Raw user key bytes.
        key: Vec<u8>,
        /// Slab handle observed at peek time.
        handle: u64,
        /// 24-bit approximate LRU clock timestamp observed at peek time.
        lru24: u32,
        /// In-place mutation version (inline SeqLock seq or overflow version)
        /// observed at peek time.
        version: u64,
    },
    /// Candidate selected under [`EvictionPolicy::VolatileTtl`].
    VolatileTtl {
        /// Raw user key bytes.
        key: Vec<u8>,
        /// Expiration timestamp in Unix milliseconds observed at peek time.
        expiry_ms: u64,
    },
}

impl EvictionCandidate {
    /// Returns the raw user key bytes of this eviction candidate.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Lru { key, .. } | Self::VolatileTtl { key, .. } => key,
        }
    }
}

/// Configuration for [`Engine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineConfig {
    /// Maximum memory budget in bytes (`0` = unbounded).
    pub max_memory: usize,
    /// Eviction policy applied when `max_memory > 0` and memory is exceeded.
    pub eviction_policy: EvictionPolicy,
    /// Configured shard count (`1` per Phase 0 decision `#14`).
    pub shards: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_memory: 0,
            eviction_policy: EvictionPolicy::NoEviction,
            shards: 16,
        }
    }
}

/// Options for [`Engine::set`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetOptions {
    /// Set only if the key does not already exist (`NX`).
    pub nx: bool,
    /// Set only if the key already exists (`XX`).
    pub xx: bool,
    /// Retain any existing TTL (`KEEPTTL`).
    pub keep_ttl: bool,
    /// Return the previous string value before overwriting (`GET`).
    pub get_prev: bool,
    /// Optional absolute expiration timestamp in Unix milliseconds.
    pub expiry_ms: Option<u64>,
}

/// Bound type for `ZRANGE` (`BYSCORE` or `BYLEX`) and `ZREMRANGEBYSCORE`.
#[derive(Debug, Clone, PartialEq)]
pub enum ScoreBound {
    /// Inclusive numeric score bound (`x`).
    Inclusive(f64),
    /// Exclusive numeric score bound (`(x`).
    Exclusive(f64),
    /// Unbounded (`-inf` or `+inf`).
    Unbounded,
}

/// Bound type for `ZRANGE ... BYLEX`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LexBound<'a> {
    /// Inclusive member byte slice (`[member`).
    Inclusive(&'a [u8]),
    /// Exclusive member byte slice (`(member`).
    Exclusive(&'a [u8]),
    /// Unbounded (`-` or `+`).
    Unbounded,
}

/// Options for [`Engine::zrange_by_rank`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZRangeRankOptions {
    /// Reverse order (`REV`).
    pub rev: bool,
    /// Include scores (`WITHSCORES`).
    pub with_scores: bool,
}

/// A `(field, value)` pair yielded by [`Engine::hscan`].
pub type FieldValuePair = (Vec<u8>, Vec<u8>);

/// One page returned by a stateless key-bookmark [`Engine::scan`] or [`Engine::hscan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanPage<T> {
    /// Next bookmark cursor (`None` when the scan reached the end).
    pub next_cursor: Option<Vec<u8>>,
    /// Entries yielded in this batch.
    pub items: Vec<T>,
}

/// Error returned by [`Engine`] operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineError {
    /// Operation against a key holding the wrong kind of value (`WRONGTYPE`).
    WrongType,
    /// Value is not an integer or out of `i64` range (`INCRBY`).
    NotAnInteger,
    /// Arithmetic overflow (`INCRBY`).
    Overflow,
    /// Score is `NaN`.
    InvalidScore,
    /// Memory budget exceeded under [`EvictionPolicy::NoEviction`].
    Oom,
    /// Both `NX` and `XX` were specified on `SET`.
    ConflictingOptions,
    /// Bitmap offset exceeded Redis's 32-bit limit (`2^32 - 1`).
    BitOffsetOutOfRange,
    /// Memory budget exceeded while deferred eviction logging is active;
    /// caller must run [`Engine::evict_to_headroom`] under exclusive write
    /// isolation and log eviction `DEL`s before retrying the mutation.
    EvictionNeeded,
}

impl EngineError {
    /// Complete list of [`EngineError`] variants for exhaustive replay error
    /// classification.
    pub const ALL: [Self; 8] = [
        Self::WrongType,
        Self::NotAnInteger,
        Self::Overflow,
        Self::InvalidScore,
        Self::Oom,
        Self::ConflictingOptions,
        Self::BitOffsetOutOfRange,
        Self::EvictionNeeded,
    ];

    /// Returns `true` for errors that can legitimately occur during AOF replay
    /// after an unlogged `maxmemory` eviction (e.g. a string key evicted and
    /// later overwritten by `HSET` or `INCR`, or an `i64::MAX` counter evicted
    /// and incremented again).
    #[must_use]
    pub const fn is_state_dependent_replay_error(self) -> bool {
        match self {
            Self::WrongType | Self::NotAnInteger | Self::Overflow => true,
            Self::Oom
            | Self::InvalidScore
            | Self::ConflictingOptions
            | Self::BitOffsetOutOfRange
            | Self::EvictionNeeded => false,
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongType => {
                f.write_str("WRONGTYPE Operation against a key holding the wrong kind of value")
            }
            Self::NotAnInteger => f.write_str("ERR value is not an integer or out of range"),
            Self::Overflow => f.write_str("ERR increment or decrement would overflow"),
            Self::InvalidScore => f.write_str("ERR score is not a valid float"),
            Self::Oom => f.write_str("OOM command not allowed when used memory > 'maxmemory'"),
            Self::ConflictingOptions => {
                f.write_str("ERR syntax error: NX and XX are mutually exclusive")
            }
            Self::BitOffsetOutOfRange => {
                f.write_str("ERR bit offset is not an integer or out of range")
            }
            Self::EvictionNeeded => f.write_str("ERR eviction required before mutation"),
        }
    }
}

impl std::error::Error for EngineError {}

/// Maximum number of candidate keys retained per shard for `allkeys-lru`.
const LRU_POOL_CAP: usize = 16;

/// Per-shard rotating key bookmark and bounded eviction candidate pool for
/// `allkeys-lru` (`docs/PRD.md` §3.5).
#[derive(Default)]
struct LruEvictionState {
    /// Encoded string key bookmark where the next 16-key scan resumes.
    cursor: Option<Vec<u8>>,
    /// Candidate `(lru24, raw_key)` pairs sorted ascending by `lru24` (oldest first).
    pool: Vec<(u32, Vec<u8>)>,
}

#[repr(align(64))]
struct EngineShard {
    /// Ordered map for String (`0x01`), Hash (`0x02`), ZSet (`0x03`, `0x04`).
    data: SyncExpanseOrderedBytesMap,
    /// Ordered expiration index for keys owned by this shard: `[expiry_ms_be_u64][key] -> 1`.
    ttl: SyncExpanseOrderedBytesMap,
    /// Coordinates multi-step compound mutations within this shard.
    mutation_lock: Mutex<()>,
    /// Rotating bookmark + candidate pool for `allkeys-lru` eviction (accessed
    /// under `mutation_lock`).
    lru_state: Mutex<LruEvictionState>,
}

impl EngineShard {
    fn new() -> Self {
        Self {
            data: SyncExpanseOrderedBytesMap::new(),
            ttl: SyncExpanseOrderedBytesMap::new(),
            mutation_lock: Mutex::new(()),
            lru_state: Mutex::new(LruEvictionState::default()),
        }
    }
}

/// Multi-threaded, memory-safe in-memory KV engine backed by `expanse-trie`.
pub struct Engine {
    config: EngineConfig,
    /// Power-of-two partitioned `expanse-trie` shards (`P` shards, default 16).
    shards: Box<[EngineShard]>,
    /// `shards.len() - 1` bitmask for fast shard routing.
    shard_mask: usize,
    /// Single shared `SyncExpanseSet` for all sparse bitmaps (`(id << 32) | offset`).
    bitmaps: SyncExpanseSet,
    /// Generational in-memory value slab.
    slab: ValueSlab,
    /// Live logical key count (`DBSIZE`).
    key_count: AtomicU64,
    /// Next unique 32-bit bitmap namespace ID.
    next_bitmap_id: AtomicU32,
    /// Optional deterministic test clock override (`0` = use `SystemTime::now()`).
    clock_override_ms: AtomicU64,
    /// Round-robin starting shard cursor for [`Self::active_expire_cycle`].
    expire_cursor: std::sync::atomic::AtomicUsize,
    /// When `true` (AOF enabled during live serving), mutating commands return
    /// [`EngineError::EvictionNeeded`] instead of evicting inline, allowing the
    /// server router to evict under exclusive `tx_gate` and log eviction `DEL`s
    /// in strict apply order before executing the mutation.
    defer_eviction: std::sync::atomic::AtomicBool,
    /// Fast-path mirror of `replay_evicted.is_some()` so live AOF-off inline
    /// evictions skip acquiring the global `replay_evicted` mutex.
    track_evictions: std::sync::atomic::AtomicBool,
    /// Optional collector recording keys evicted inline during AOF replay
    /// (`None` during normal serving for zero overhead).
    replay_evicted: Mutex<Option<Vec<Vec<u8>>>>,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new(EngineConfig::default())
    }
}

impl Engine {
    /// Creates a new empty engine with `config`.
    #[must_use]
    pub fn new(config: EngineConfig) -> Self {
        let num_shards = config.shards.max(1).next_power_of_two();
        let mut shards = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            shards.push(EngineShard::new());
        }
        Self {
            config,
            shards: shards.into_boxed_slice(),
            shard_mask: num_shards - 1,
            bitmaps: SyncExpanseSet::new(),
            slab: ValueSlab::new(),
            key_count: AtomicU64::new(0),
            next_bitmap_id: AtomicU32::new(1),
            clock_override_ms: AtomicU64::new(0),
            expire_cursor: std::sync::atomic::AtomicUsize::new(0),
            defer_eviction: std::sync::atomic::AtomicBool::new(false),
            track_evictions: std::sync::atomic::AtomicBool::new(false),
            replay_evicted: Mutex::new(None),
        }
    }

    /// Enables or disables deferred eviction mode (used when AOF is active so
    /// the router can log eviction `DEL`s in apply order before the mutation).
    pub fn set_defer_eviction(&self, defer: bool) {
        self.defer_eviction.store(defer, Ordering::Release);
    }

    /// Enables recording of inline-evicted keys (used during AOF replay).
    pub fn enable_eviction_tracking(&self) {
        let mut guard = self
            .replay_evicted
            .lock()
            .expect("replay evicted lock poisoned");
        *guard = Some(Vec::new());
        self.track_evictions.store(true, Ordering::Release);
    }

    /// Disables eviction tracking and returns all recorded evicted keys in order.
    #[must_use]
    pub fn take_tracked_evictions(&self) -> Vec<Vec<u8>> {
        let mut guard = self
            .replay_evicted
            .lock()
            .expect("replay evicted lock poisoned");
        self.track_evictions.store(false, Ordering::Release);
        guard.take().unwrap_or_default()
    }

    /// Configured `maxmemory` limit in bytes (`0` = unbounded).
    #[inline]
    #[must_use]
    pub const fn max_memory(&self) -> usize {
        self.config.max_memory
    }

    /// Configured [`EvictionPolicy`].
    #[inline]
    #[must_use]
    pub const fn eviction_policy(&self) -> EvictionPolicy {
        self.config.eviction_policy
    }

    /// Returns the shard index for `key`.
    #[inline]
    #[must_use]
    pub fn shard_idx_for_key(&self, key: &[u8]) -> usize {
        self.shard_idx(key)
    }

    #[inline]
    fn shard_idx(&self, key: &[u8]) -> usize {
        shard_for_key(key, self.shard_mask)
    }

    #[inline]
    fn shard_for(&self, key: &[u8]) -> &EngineShard {
        &self.shards[self.shard_idx(key)]
    }

    /// Sets a deterministic clock in Unix milliseconds for testing TTL behavior
    /// (`0` restores wall-clock `SystemTime::now()`).
    pub fn set_clock_ms(&self, now_ms: u64) {
        self.clock_override_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Returns current engine time in Unix milliseconds.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        let ov = self.clock_override_ms.load(Ordering::Relaxed);
        if ov != 0 {
            return ov;
        }
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as u64,
            Err(_) => 0,
        }
    }

    #[inline]
    fn lru24_now(&self) -> u32 {
        ((self.now_ms() / 1000) & 0x00FF_FFFF) as u32
    }

    #[inline]
    fn touch_lru_if_enabled(&self, handle: u64) {
        if self.config.max_memory > 0 && self.config.eviction_policy == EvictionPolicy::AllKeysLru {
            self.slab.touch_lru(handle, self.lru24_now());
        }
    }

    /// Total tracked memory in bytes (`expanse-trie` `mem_used()` + `ValueSlab`).
    #[must_use]
    pub fn mem_used(&self) -> usize {
        let mut total = self.bitmaps.mem_used() + self.slab.live_bytes();
        for s in &self.shards {
            total += s.data.mem_used() + s.ttl.mem_used();
        }
        total
    }

    /// Returns a reusable optimistic reader handle for the backing data tries.
    ///
    /// Reusing a reader across a pipelined batch or connection avoids per-op
    /// reader-registry lock contention while holding zero epoch pins when idle
    /// (`AGENTS.md` §2.5).
    #[must_use]
    pub fn reader(&self) -> EngineReader<'_> {
        let str_readers = self
            .shards
            .iter()
            .map(|s| s.data.inner().reader())
            .collect();
        EngineReader {
            str_readers,
            shard_mask: self.shard_mask,
            escape_buf: [0u8; 512],
        }
    }

    /// Returns a reference to shard 0's backing ordered data trie (for Phase 2 diagnostics).
    #[must_use]
    pub fn data_trie(&self) -> &SyncExpanseOrderedBytesMap {
        &self.shards[0].data
    }

    /// Approximate number of live logical keys (`DBSIZE`).
    #[must_use]
    pub fn dbsize(&self) -> u64 {
        self.key_count.load(Ordering::Relaxed)
    }

    /// Removes all keys and resets memory accounting (`FLUSHDB`).
    pub fn flushdb(&self) {
        let _guards: Vec<_> = self
            .shards
            .iter()
            .map(|s| s.mutation_lock.lock().expect("mutation lock poisoned"))
            .collect();
        for s in &self.shards {
            s.data.clear();
            s.ttl.clear();
            let mut lru = s.lru_state.lock().expect("lru state lock poisoned");
            lru.cursor = None;
            lru.pool.clear();
        }
        self.bitmaps.clear();
        self.slab.clear();
        self.key_count.store(0, Ordering::Relaxed);
    }

    /// Approximate memory usage of a single logical key (`MEMORY USAGE`).
    #[must_use]
    pub fn memory_usage(&self, key: &[u8]) -> Option<usize> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let handle = self.shard_for(key).data.reader().get(&kbuf)?;
        let entry = self.slab.get(handle)?;
        if self.is_expired(&entry) {
            return None;
        }
        Some(key.len() + entry.payload.byte_size() + 16)
    }

    #[inline]
    fn is_expired(&self, entry: &SlotEntry) -> bool {
        entry.expiry_ms.is_some_and(|exp| exp <= self.now_ms())
    }

    /// Removes `key` and all its sub-entries (Hash fields, ZSet indices, Bitmap bits, TTL entry).
    /// Caller MUST hold `shard.mutation_lock` for `key`'s shard.
    fn delete_key_locked(&self, key: &[u8]) -> bool {
        let shard = self.shard_for(key);
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = shard.data.remove(&kbuf) else {
            return false;
        };
        self.key_count.fetch_sub(1, Ordering::Relaxed);
        let Some(entry) = self.slab.remove(handle) else {
            return true;
        };
        if let Some(exp) = entry.expiry_ms {
            let mut tbuf = Vec::new();
            encode_ttl_key(exp, key, &mut tbuf);
            shard.ttl.remove(&tbuf);
        }
        match entry.payload {
            SlotPayload::Bytes(_) => {}
            SlotPayload::HashHeader { .. } => {
                let mut pbuf = Vec::new();
                encode_hash_prefix(key, &mut pbuf);
                for (hk, fhandle) in collect_prefix(&shard.data, &pbuf) {
                    shard.data.remove(&hk);
                    self.slab.remove(fhandle);
                }
            }
            SlotPayload::ZSetHeader { .. } => {
                let mut sp = Vec::new();
                encode_zset_score_prefix(key, &mut sp);
                for (zk, _) in collect_prefix(&shard.data, &sp) {
                    shard.data.remove(&zk);
                }
                let mut mp = Vec::new();
                encode_zset_member_prefix(key, &mut mp);
                for (zk, _) in collect_prefix(&shard.data, &mp) {
                    shard.data.remove(&zk);
                }
            }
            SlotPayload::BitmapHeader { id, .. } => {
                let lo = u64::from(id) << 32;
                let hi = (u64::from(id) + 1) << 32;
                let mut cur = self.bitmaps.reader().next_at_or_after(lo);
                while let Some(bit_key) = cur {
                    if bit_key >= hi {
                        break;
                    }
                    self.bitmaps.remove(bit_key);
                    cur = bit_key
                        .checked_add(1)
                        .and_then(|next| self.bitmaps.reader().next_at_or_after(next));
                }
            }
        }
        true
    }

    /// Lazily deletes `key` if expired; returns `true` if the key was expired and removed.
    fn expire_if_needed_locked(&self, key: &[u8]) -> bool {
        let shard = self.shard_for(key);
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = shard.data.reader().get(&kbuf) else {
            return false;
        };
        if ValueSlab::is_inline(handle) {
            return false;
        }
        let expired = self
            .slab
            .with_entry(handle, |e| self.is_expired(e))
            .unwrap_or(false);
        if expired {
            self.delete_key_locked(key);
            true
        } else {
            false
        }
    }

    /// Actively sweeps up to `max_keys` expired entries from the ordered TTL
    /// tries, rotating the starting shard round-robin across calls so shard 0
    /// cannot starve later shards when `max_keys` is reached.
    pub fn active_expire_cycle(&self, max_keys: usize) -> usize {
        let now = self.now_ms();
        let mut expired_count = 0usize;
        let n = self.shards.len();
        let start = self.expire_cursor.fetch_add(1, Ordering::Relaxed) & self.shard_mask;

        for offset in 0..n {
            if expired_count >= max_keys {
                break;
            }
            let shard = &self.shards[(start + offset) & self.shard_mask];
            let _guard = shard.mutation_lock.lock().expect("mutation lock poisoned");
            let mut after: Option<Vec<u8>> = None;

            while expired_count < max_keys {
                let batch = scan_prefix_batch(
                    &shard.ttl,
                    &[],
                    after.as_deref(),
                    (max_keys - expired_count).min(64),
                );
                if batch.is_empty() {
                    break;
                }
                let mut progressed = false;
                for (tk, _) in batch {
                    let Ok((exp_ms, key)) = decode_ttl_key(&tk) else {
                        after = Some(tk);
                        continue;
                    };
                    if exp_ms > now {
                        break;
                    }
                    shard.ttl.remove(&tk);
                    let mut kbuf = Vec::new();
                    encode_string_key(key, &mut kbuf);
                    if let Some(handle) = shard.data.reader().get(&kbuf) {
                        let should_del = self
                            .slab
                            .with_entry(handle, |e| e.expiry_ms.is_some_and(|e_ms| e_ms <= now))
                            .unwrap_or(false);
                        if should_del && self.delete_key_locked(key) {
                            expired_count += 1;
                        }
                    }
                    after = Some(tk);
                    progressed = true;
                }
                if !progressed {
                    break;
                }
            }
        }
        expired_count
    }

    /// Evicts keys across shards starting from `start_shard` down to a small
    /// headroom margin below `max_memory` (`headroom = (limit / 64).min(65_536)`),
    /// returning `(evicted_keys, status)` so the caller can append `DEL` records
    /// to the AOF for every key removed from memory (even if `status` is
    /// `Err(EngineError::Oom)` after exhausting evictable keys).
    ///
    /// Caller MUST hold exclusive write isolation (`tx_gate.write()`) and MUST
    /// NOT hold any shard `mutation_lock`.
    pub fn evict_to_headroom(&self, start_shard: usize) -> (Vec<Vec<u8>>, Result<(), EngineError>) {
        let limit = self.config.max_memory;
        if limit == 0 || self.mem_used() <= limit {
            return (Vec::new(), Ok(()));
        }
        if self.config.eviction_policy == EvictionPolicy::NoEviction {
            return (Vec::new(), Err(EngineError::Oom));
        }
        // Fraction-bounded headroom (at most 1/64 of max_memory, capped at 64 KiB)
        // so tiny max_memory limits never underflow or evict the entire keyspace.
        let headroom = (limit / 64).min(65_536);
        let target = limit.saturating_sub(headroom);
        let mut evicted = Vec::new();
        let n = self.shards.len();

        // Loop passes across all shards until `mem_used() <= target` or a full
        // pass evicts zero keys.
        loop {
            let before_len = evicted.len();
            for offset in 0..n {
                if self.mem_used() <= target {
                    return (evicted, Ok(()));
                }
                let sid = (start_shard + offset) & self.shard_mask;
                let _guard = self.shards[sid]
                    .mutation_lock
                    .lock()
                    .expect("mutation lock poisoned");
                if self
                    .enforce_memory_limit_locked_into(sid, target, Some(&mut evicted))
                    .is_ok()
                    && self.mem_used() <= target
                {
                    return (evicted, Ok(()));
                }
            }
            if self.mem_used() <= target {
                return (evicted, Ok(()));
            }
            if evicted.len() == before_len {
                break;
            }
        }

        if self.mem_used() <= limit {
            (evicted, Ok(()))
        } else {
            (evicted, Err(EngineError::Oom))
        }
    }

    /// Evicts across all shards (starting from `start_shard`) when `max_memory`
    /// is exceeded. Caller MUST NOT hold any shard `mutation_lock`.
    fn enforce_memory_limit_cross_shard(&self, start_shard: usize) -> Result<(), EngineError> {
        let limit = self.config.max_memory;
        if limit == 0 || self.mem_used() <= limit {
            return Ok(());
        }
        if self.config.eviction_policy == EvictionPolicy::NoEviction {
            return Err(EngineError::Oom);
        }
        if self.defer_eviction.load(Ordering::Acquire) {
            return Err(EngineError::EvictionNeeded);
        }
        let n = self.shards.len();
        for offset in 0..n {
            if self.mem_used() <= limit {
                return Ok(());
            }
            let sid = (start_shard + offset) & self.shard_mask;
            let _guard = self.shards[sid]
                .mutation_lock
                .lock()
                .expect("mutation lock poisoned");
            if self
                .enforce_memory_limit_locked_into(sid, limit, None)
                .is_ok()
            {
                return Ok(());
            }
        }
        if self.mem_used() <= limit {
            Ok(())
        } else {
            Err(EngineError::Oom)
        }
    }

    /// Enforces `config.max_memory` according to `config.eviction_policy`.
    /// Caller MUST hold `shard.mutation_lock` for `shard_idx`.
    fn enforce_memory_limit_locked(&self, shard_idx: usize) -> Result<(), EngineError> {
        let limit = self.config.max_memory;
        if limit == 0 || self.mem_used() <= limit {
            return Ok(());
        }
        if self.config.eviction_policy == EvictionPolicy::NoEviction {
            return Err(EngineError::Oom);
        }
        if self.defer_eviction.load(Ordering::Acquire) {
            return Err(EngineError::EvictionNeeded);
        }
        self.enforce_memory_limit_locked_into(shard_idx, limit, None)
    }

    fn record_inline_evicted(&self, key: &[u8], out: &mut Option<&mut Vec<Vec<u8>>>) {
        if let Some(vec) = out.as_deref_mut() {
            vec.push(key.to_vec());
            return;
        }
        if !self.track_evictions.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self
            .replay_evicted
            .lock()
            .expect("replay evicted lock poisoned");
        if let Some(ref mut tracked) = *guard {
            tracked.push(key.to_vec());
        }
    }

    /// Peeks one eviction candidate across shards starting from `start_shard`
    /// without deleting it, for concurrent lock-striped eviction under
    /// `tx_gate.read()`.
    ///
    /// Lock order: acquires each shard's `mutation_lock` in turn and releases
    /// it before returning. Caller MUST NOT hold any `aof_key_gate` stripe or
    /// any shard `mutation_lock`.
    #[must_use]
    pub fn peek_eviction_candidate(&self, start_shard: usize) -> Option<EvictionCandidate> {
        if self.config.max_memory == 0 || self.config.eviction_policy == EvictionPolicy::NoEviction
        {
            return None;
        }
        let n = self.shards.len();
        for offset in 0..n {
            let sid = (start_shard + offset) & self.shard_mask;
            let _guard = self.shards[sid]
                .mutation_lock
                .lock()
                .expect("mutation lock poisoned");
            match self.config.eviction_policy {
                EvictionPolicy::NoEviction => return None,
                EvictionPolicy::VolatileTtl => {
                    let shard = &self.shards[sid];
                    let mut kbuf = Vec::new();
                    for _ in 0..16 {
                        let batch = scan_prefix_batch(&shard.ttl, &[], None, 1);
                        let Some((tk, _)) = batch.into_iter().next() else {
                            break;
                        };
                        let Ok((expiry_ms, key)) = decode_ttl_key(&tk) else {
                            shard.ttl.remove(&tk);
                            continue;
                        };
                        encode_string_key(key, &mut kbuf);
                        let matches = shard.data.reader().get(&kbuf).is_some_and(|handle| {
                            self.slab.with_entry(handle, |e| e.expiry_ms) == Some(Some(expiry_ms))
                        });
                        if matches {
                            return Some(EvictionCandidate::VolatileTtl {
                                key: key.to_vec(),
                                expiry_ms,
                            });
                        }
                        shard.ttl.remove(&tk);
                    }
                }
                EvictionPolicy::AllKeysLru => {
                    if let Some((key, handle, lru24, version)) = self.pick_lru_victim_locked(sid) {
                        return Some(EvictionCandidate::Lru {
                            key,
                            handle,
                            lru24,
                            version,
                        });
                    }
                }
            }
        }
        None
    }

    /// Atomically deletes `candidate` if and only if the key is still present
    /// and unchanged since [`Engine::peek_eviction_candidate`] observed it
    /// (same slab `handle`, `lru24`, and in-place `version` for `allkeys-lru`;
    /// same `expiry_ms` for `volatile-ttl`).
    ///
    /// Note on LRU clock resolution: `lru24` has 1-second resolution, so a
    /// read (`GET`/`HGET`/etc.) within the same 1-second tick as the peek does
    /// not advance `lru24` and cannot be detected here. Every write (`SET`,
    /// `INCR`, `HSET`, `ZADD`, `SETBIT`, `EXPIRE`, `PERSIST`) either allocates
    /// a new `handle` or increments `version` via `ValueSlab::update_entry`,
    /// so any concurrent write between peek and delete is always detected even
    /// within the same 1-second tick.
    ///
    /// Lock order: acquires `candidate.key()`'s shard `mutation_lock` and
    /// releases it before returning. Caller holds `tx_gate.read()` and
    /// `aof_key_gate.lock_single(candidate.key())`, and MUST NOT hold any
    /// shard `mutation_lock`.
    #[must_use]
    pub fn delete_victim_if_unchanged(&self, candidate: &EvictionCandidate) -> bool {
        let key = candidate.key();
        let shard = self.shard_for(key);
        let _guard = shard.mutation_lock.lock().expect("mutation lock poisoned");
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(cur_handle) = shard.data.reader().get(&kbuf) else {
            return false;
        };
        let unchanged = match candidate {
            EvictionCandidate::Lru {
                handle,
                lru24,
                version,
                ..
            } => {
                cur_handle == *handle
                    && self.slab.entry_version(cur_handle) == Some((*lru24, *version))
            }
            EvictionCandidate::VolatileTtl { expiry_ms, .. } => {
                self.slab.with_entry(cur_handle, |e| e.expiry_ms) == Some(Some(*expiry_ms))
            }
        };
        if !unchanged {
            return false;
        }
        self.delete_key_locked(key)
    }

    /// Selects and pops the oldest LRU candidate from `shard_idx`'s rotating
    /// 16-entry pool without deleting it. Caller MUST hold `shard.mutation_lock`.
    fn pick_lru_victim_locked(&self, shard_idx: usize) -> Option<(Vec<u8>, u64, u32, u64)> {
        let shard = &self.shards[shard_idx];
        // Advance the shard's rotating key bookmark by up to 16 keys (wrapping
        // around at the tail) and merge into the bounded 16-entry eviction
        // candidate pool so shared-prefix keyspaces (e.g. `user:%05d`) are
        // swept uniformly without starving suffixes.
        let mut lru_state = shard.lru_state.lock().expect("lru state lock poisoned");
        let mut sample = scan_prefix_batch(
            &shard.data,
            &[PREFIX_STRING],
            lru_state.cursor.as_deref(),
            LRU_POOL_CAP,
        );
        let wrapped = sample.len() < LRU_POOL_CAP;
        if wrapped {
            let wrap = scan_prefix_batch(
                &shard.data,
                &[PREFIX_STRING],
                None,
                LRU_POOL_CAP - sample.len(),
            );
            sample.extend(wrap);
        }
        if sample.is_empty() {
            lru_state.cursor = None;
            lru_state.pool.clear();
            return None;
        }
        lru_state.cursor = if wrapped && sample.len() < LRU_POOL_CAP {
            None
        } else {
            sample.last().map(|(ek, _)| ek.clone())
        };

        // Refresh existing pool entries against live slab timestamps and prune
        // keys that were already deleted.
        let mut kbuf = Vec::new();
        let reader = shard.data.reader();
        let mut refreshed: Vec<(u32, Vec<u8>, u64, u64)> =
            Vec::with_capacity(lru_state.pool.len() + sample.len());
        for (_, raw_key) in lru_state.pool.drain(..) {
            encode_string_key(&raw_key, &mut kbuf);
            if let Some(handle) = reader.get(&kbuf)
                && let Some((lru, ver)) = self.slab.entry_version(handle)
            {
                refreshed.push((lru, raw_key, handle, ver));
            }
        }
        drop(reader);

        // Merge newly sampled candidates, deduplicating by raw key.
        for (ek, handle) in sample {
            let Ok(raw_key) = decode_string_key(&ek) else {
                continue;
            };
            let Some((lru, ver)) = self.slab.entry_version(handle) else {
                continue;
            };
            if let Some(existing) = refreshed
                .iter_mut()
                .find(|(_, k, _, _)| k.as_slice() == raw_key)
            {
                existing.0 = lru;
                existing.2 = handle;
                existing.3 = ver;
            } else {
                refreshed.push((lru, raw_key.to_vec(), handle, ver));
            }
        }
        if refreshed.is_empty() {
            return None;
        }
        refreshed.sort_unstable_by_key(|a| a.0);
        refreshed.truncate(LRU_POOL_CAP);
        let (lru, vkey, handle, ver) = refreshed.remove(0);
        lru_state.pool = refreshed.into_iter().map(|(l, k, _, _)| (l, k)).collect();
        Some((vkey, handle, lru, ver))
    }

    /// Evicts up to 64 keys from `shard_idx` until `mem_used() <= target_mem`.
    /// Caller MUST hold `shard.mutation_lock` for `shard_idx`.
    fn enforce_memory_limit_locked_into(
        &self,
        shard_idx: usize,
        target_mem: usize,
        mut out: Option<&mut Vec<Vec<u8>>>,
    ) -> Result<(), EngineError> {
        let limit = self.config.max_memory;
        if limit == 0 || self.mem_used() <= target_mem {
            return Ok(());
        }
        let shard = &self.shards[shard_idx];
        match self.config.eviction_policy {
            EvictionPolicy::NoEviction => Err(EngineError::Oom),
            EvictionPolicy::VolatileTtl => {
                for _ in 0..64 {
                    if self.mem_used() <= target_mem {
                        return Ok(());
                    }
                    let batch = scan_prefix_batch(&shard.ttl, &[], None, 1);
                    let Some((tk, _)) = batch.into_iter().next() else {
                        return Err(EngineError::Oom);
                    };
                    shard.ttl.remove(&tk);
                    if let Ok((_, key)) = decode_ttl_key(&tk)
                        && self.delete_key_locked(key)
                    {
                        self.record_inline_evicted(key, &mut out);
                    }
                }
                if self.mem_used() <= target_mem {
                    Ok(())
                } else {
                    Err(EngineError::Oom)
                }
            }
            EvictionPolicy::AllKeysLru => {
                for _ in 0..64 {
                    if self.mem_used() <= target_mem {
                        return Ok(());
                    }
                    let Some((vkey, _, _, _)) = self.pick_lru_victim_locked(shard_idx) else {
                        return Err(EngineError::Oom);
                    };
                    if self.delete_key_locked(&vkey) {
                        self.record_inline_evicted(&vkey, &mut out);
                    }
                }
                if self.mem_used() <= target_mem {
                    Ok(())
                } else {
                    Err(EngineError::Oom)
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // String & Generic Key Commands
    // -----------------------------------------------------------------------

    /// `GET key`: optimistic read path (`StrReader::get`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` holds a non-string type.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        let mut reader = self.reader();
        self.get_with_reader(&mut reader, key, |v| v.to_vec())
    }

    /// Zero-copy `GET key` encoding directly into a RESP bulk string in `out`
    /// for inline (`<= 64 B`) strings, falling back to `encode_overflow` for
    /// overflow strings.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` holds a non-string type.
    #[inline]
    pub fn get_resp_with_reader(
        &self,
        reader: &mut EngineReader<'_>,
        key: &[u8],
        out: &mut Vec<u8>,
        encode_overflow: impl FnOnce(&[u8], &mut Vec<u8>),
    ) -> Result<bool, EngineError> {
        let mut encode_opt = Some(encode_overflow);
        for _ in 0..8 {
            let Some(handle) = reader.get_string_handle(key) else {
                return Ok(false);
            };

            if ValueSlab::is_inline(handle) {
                if self.slab.read_inline_string_resp(handle, out).is_some() {
                    self.touch_lru_if_enabled(handle);
                    return Ok(true);
                }
                // Handle was replaced or removed between trie lookup and slab read; retry.
                continue;
            }

            let mut expired = false;
            let res = self.slab.with_entry(handle, |entry| {
                if self.is_expired(entry) {
                    expired = true;
                    return Ok(false);
                }
                match &entry.payload {
                    SlotPayload::Bytes(v) => {
                        if let Some(enc) = encode_opt.take() {
                            enc(v, out);
                        }
                        Ok(true)
                    }
                    _ => Err(EngineError::WrongType),
                }
            });

            if expired {
                let _guard = self
                    .shard_for(key)
                    .mutation_lock
                    .lock()
                    .expect("mutation lock poisoned");
                self.expire_if_needed_locked(key);
                return Ok(false);
            }
            if let Some(r) = res {
                if matches!(r, Ok(true)) {
                    self.touch_lru_if_enabled(handle);
                }
                return r;
            }
            // Stale overflow handle due to concurrent swap; retry.
        }
        Ok(false)
    }

    /// Zero-allocation `GET key` using a caller-reused [`EngineReader`].
    ///
    /// Escapes `[PREFIX_STRING, key...]` onto the stack and calls `f` with a
    /// borrowed slice of the string value directly inside the slab shard read
    /// guard, avoiding per-op key, escape, and value heap allocations.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` holds a non-string type.
    #[inline]
    pub fn get_with_reader<R>(
        &self,
        reader: &mut EngineReader<'_>,
        key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, EngineError> {
        let mut f_opt = Some(f);
        for _ in 0..8 {
            let Some(handle) = reader.get_string_handle(key) else {
                return Ok(None);
            };

            // Optimistic SeqLock inline fast path for <= 64 B non-expiring strings:
            // zero RwLock, zero atomic RMWs, zero heap Vec<u8> indirection.
            if ValueSlab::is_inline(handle) {
                let mut buf = [0u8; INLINE_MAX_LEN];
                if let Some(len) = self.slab.read_inline_string(handle, &mut buf) {
                    self.touch_lru_if_enabled(handle);
                    return Ok(f_opt.take().map(|cb| cb(&buf[..len])));
                }
                // Handle was replaced or removed between trie lookup and slab read; retry.
                continue;
            }

            let mut expired = false;
            let out = self.slab.with_entry(handle, |entry| {
                if self.is_expired(entry) {
                    expired = true;
                    return Ok(None);
                }
                match &entry.payload {
                    SlotPayload::Bytes(v) => Ok(f_opt.take().map(|cb| cb(v))),
                    _ => Err(EngineError::WrongType),
                }
            });

            if expired {
                let _guard = self
                    .shard_for(key)
                    .mutation_lock
                    .lock()
                    .expect("mutation lock poisoned");
                self.expire_if_needed_locked(key);
                return Ok(None);
            }
            if let Some(res) = out {
                if matches!(res, Ok(Some(_))) {
                    self.touch_lru_if_enabled(handle);
                }
                return res;
            }
            // Stale overflow handle due to concurrent swap; retry.
        }
        Ok(None)
    }

    /// `SET key value [NX|XX] [KEEPTTL] [GET] [EX|PX|EXAT|PXAT]`.
    ///
    /// Returns `(written, previous_value_if_get_prev)`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::ConflictingOptions`], [`EngineError::WrongType`]
    /// (when `get_prev` is set on a non-string key), or [`EngineError::Oom`].
    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
        opts: SetOptions,
    ) -> Result<(bool, Option<Vec<u8>>), EngineError> {
        let mut reader = self.reader();
        self.set_with_reader(&mut reader, key, value, opts)
    }

    /// `SET` using a caller-reused [`EngineReader`], with an in-place String
    /// overwrite fast path that avoids trie delete+reinsert and slab churn.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::ConflictingOptions`], [`EngineError::WrongType`],
    /// or [`EngineError::Oom`].
    pub fn set_with_reader(
        &self,
        reader: &mut EngineReader<'_>,
        key: &[u8],
        value: &[u8],
        opts: SetOptions,
    ) -> Result<(bool, Option<Vec<u8>>), EngineError> {
        if opts.nx && opts.xx {
            return Err(EngineError::ConflictingOptions);
        }

        let sid = self.shard_idx(key);
        let shard = &self.shards[sid];

        // Fast path: plain overwrite of an existing non-expiring String key when
        // no max_memory eviction or TTL options are active. Acquires the per-shard
        // mutation_lock so concurrent INCR/DEL cannot race and lose updates.
        if !opts.nx
            && !opts.xx
            && !opts.get_prev
            && opts.expiry_ms.is_none()
            && self.config.max_memory == 0
        {
            let _guard = shard.mutation_lock.lock().expect("mutation lock poisoned");
            if let Some(handle) = reader.get_string_handle(key) {
                if value.len() <= INLINE_MAX_LEN
                    && ValueSlab::is_inline(handle)
                    && self.slab.update_inline_string(handle, value)
                {
                    return Ok((true, None));
                }
                if !ValueSlab::is_inline(handle) {
                    let updated_in_place = self
                        .slab
                        .update_entry(handle, |entry| {
                            if entry.expiry_ms.is_none()
                                && let SlotPayload::Bytes(buf) = &mut entry.payload
                            {
                                buf.clear();
                                buf.extend_from_slice(value);
                                true
                            } else {
                                false
                            }
                        })
                        .unwrap_or(false);
                    if updated_in_place {
                        return Ok((true, None));
                    }
                }
            }
        }

        let mut heap_kbuf = Vec::new();
        let mut stack_kbuf = [0u8; 256];
        let kbuf: &[u8] = if key.len() < 255 {
            stack_kbuf[0] = PREFIX_STRING;
            stack_kbuf[1..=key.len()].copy_from_slice(key);
            &stack_kbuf[..=key.len()]
        } else {
            encode_string_key(key, &mut heap_kbuf);
            &heap_kbuf
        };

        // Enforce memory budget across shards before taking this shard's lock
        // so allkeys-lru / volatile-ttl can evict from any non-empty shard.
        if self.config.max_memory > 0 && self.mem_used() > self.config.max_memory {
            self.enforce_memory_limit_cross_shard(sid)?;
        }

        let _guard = shard.mutation_lock.lock().expect("mutation lock poisoned");
        self.expire_if_needed_locked(key);

        let existing_handle = reader.get_string_handle(key);

        let (prev_val, existing_is_string, existing_old_exp) = match existing_handle {
            Some(h) => {
                if ValueSlab::is_inline(h) {
                    let pv = if opts.get_prev {
                        self.slab.get(h).and_then(|e| match e.payload {
                            SlotPayload::Bytes(v) => Some(v),
                            _ => None,
                        })
                    } else {
                        None
                    };
                    (pv, true, None)
                } else if let Some(entry) = self.slab.get(h) {
                    let is_str = matches!(entry.payload, SlotPayload::Bytes(_));
                    let old_exp = entry.expiry_ms;
                    let pv = if opts.get_prev {
                        match entry.payload {
                            SlotPayload::Bytes(v) => Some(v),
                            _ => return Err(EngineError::WrongType),
                        }
                    } else {
                        None
                    };
                    (pv, is_str, old_exp)
                } else {
                    (None, false, None)
                }
            }
            None => (None, false, None),
        };

        if opts.nx && existing_handle.is_some() {
            return Ok((false, prev_val));
        }
        if opts.xx && existing_handle.is_none() {
            return Ok((false, prev_val));
        }

        let effective_expiry = if opts.keep_ttl {
            existing_old_exp
        } else {
            opts.expiry_ms
        };

        self.enforce_memory_limit_locked(sid)?;

        let handle = if effective_expiry.is_none() && value.len() <= INLINE_MAX_LEN {
            self.slab.insert_inline_string(sid, self.lru24_now(), value)
        } else {
            let entry = SlotEntry {
                lru24: self.lru24_now(),
                expiry_ms: effective_expiry,
                payload: SlotPayload::Bytes(value.to_vec()),
            };
            self.slab.insert(entry)
        };

        if let Some(old_h) = existing_handle
            && existing_is_string
        {
            // Atomic handle swap: publish new handle in the trie BEFORE removing
            // the old slab slot so concurrent GETs never observe a transient nil.
            shard.data.insert(kbuf, handle);
            if let Some(exp) = effective_expiry {
                let mut tbuf = Vec::new();
                encode_ttl_key(exp, key, &mut tbuf);
                shard.ttl.insert(&tbuf, 1);
            }
            if let Some(old_exp) = existing_old_exp
                && Some(old_exp) != effective_expiry
            {
                let mut old_tbuf = Vec::new();
                encode_ttl_key(old_exp, key, &mut old_tbuf);
                shard.ttl.remove(&old_tbuf);
            }
            let _old = self.slab.remove(old_h);
        } else {
            if existing_handle.is_some() {
                self.delete_key_locked(key);
            }
            shard.data.insert(kbuf, handle);
            self.key_count.fetch_add(1, Ordering::Relaxed);
            if let Some(exp) = effective_expiry {
                let mut tbuf = Vec::new();
                encode_ttl_key(exp, key, &mut tbuf);
                shard.ttl.insert(&tbuf, 1);
            }
        }
        Ok((true, prev_val))
    }

    /// `MGET key [key ...]`: returns `None` for missing or non-string keys (Redis semantics).
    #[must_use]
    pub fn mget(&self, keys: &[&[u8]]) -> Vec<Option<Vec<u8>>> {
        keys.iter()
            .map(|k| self.get(k).unwrap_or_default())
            .collect()
    }

    /// `MSET key value [key value ...]`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::Oom`] if memory budget is exceeded.
    pub fn mset(&self, pairs: &[(&[u8], &[u8])]) -> Result<(), EngineError> {
        for &(k, v) in pairs {
            self.set(k, v, SetOptions::default())?;
        }
        Ok(())
    }

    /// `INCRBY key delta` (also serves `INCR`, `DECR`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`], [`EngineError::NotAnInteger`],
    /// [`EngineError::Overflow`], or [`EngineError::Oom`].
    pub fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64, EngineError> {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        self.expire_if_needed_locked(key);

        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let (cur, keep_exp) = match self.shard_for(key).data.reader().get(&kbuf) {
            Some(handle) => {
                let entry = self.slab.get(handle).ok_or(EngineError::NotAnInteger)?;
                match entry.payload {
                    SlotPayload::Bytes(bytes) => {
                        let s =
                            core::str::from_utf8(&bytes).map_err(|_| EngineError::NotAnInteger)?;
                        let v = s.parse::<i64>().map_err(|_| EngineError::NotAnInteger)?;
                        (v, entry.expiry_ms)
                    }
                    _ => return Err(EngineError::WrongType),
                }
            }
            None => (0i64, None),
        };

        let next = cur.checked_add(delta).ok_or(EngineError::Overflow)?;
        self.enforce_memory_limit_locked(self.shard_idx(key))?;

        let next_bytes = next.to_string().into_bytes();
        if let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) {
            self.slab.update_entry(handle, |e| {
                e.lru24 = self.lru24_now();
                e.payload = SlotPayload::Bytes(next_bytes);
            });
        } else {
            let entry = SlotEntry {
                lru24: self.lru24_now(),
                expiry_ms: keep_exp,
                payload: SlotPayload::Bytes(next_bytes),
            };
            let handle = self.slab.insert(entry);
            self.shard_for(key).data.insert(&kbuf, handle);
            self.key_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(next)
    }

    /// `DEL key [key ...]`: deletes keys and returns the number removed.
    pub fn del(&self, keys: &[&[u8]]) -> u64 {
        let mut removed = 0u64;
        for &k in keys {
            let _guard = self
                .shard_for(k)
                .mutation_lock
                .lock()
                .expect("mutation lock poisoned");
            if !self.expire_if_needed_locked(k) && self.delete_key_locked(k) {
                removed += 1;
            }
        }
        removed
    }

    /// `EXISTS key`: returns `true` if `key` exists and is not expired.
    #[must_use]
    pub fn exists(&self, key: &[u8]) -> bool {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return false;
        };
        self.slab
            .with_entry(handle, |e| !self.is_expired(e))
            .unwrap_or(false)
    }

    /// `TYPE key`: returns the logical [`KeyType`], or `None` if absent/expired.
    #[must_use]
    fn key_type_and_handle(&self, key: &[u8]) -> Option<(KeyType, u64)> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let handle = self.shard_for(key).data.reader().get(&kbuf)?;
        let kt = self.slab.with_entry(handle, |e| {
            if self.is_expired(e) {
                None
            } else {
                Some(e.payload.key_type())
            }
        })??;
        Some((kt, handle))
    }

    /// Returns the logical [`KeyType`] of `key`, or `None` if absent or expired.
    #[must_use]
    pub fn key_type(&self, key: &[u8]) -> Option<KeyType> {
        self.key_type_and_handle(key).map(|(kt, _)| kt)
    }

    /// `PEXPIREAT key expiry_ms`: sets an absolute expiration timestamp in Unix ms.
    pub fn pexpire_at(&self, key: &[u8], expiry_ms: u64) -> bool {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        if self.expire_if_needed_locked(key) {
            return false;
        }
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return false;
        };
        if expiry_ms <= self.now_ms() {
            self.delete_key_locked(key);
            return true;
        }
        let old_exp = if ValueSlab::is_inline(handle) {
            // Atomic handle swap: promote into overflow slot and publish in the
            // trie BEFORE removing the inline slot so concurrent GETs never see nil.
            let Some(mut entry) = self.slab.get(handle) else {
                return false;
            };
            entry.expiry_ms = Some(expiry_ms);
            let new_handle = self.slab.insert(entry);
            self.shard_for(key).data.insert(&kbuf, new_handle);
            let _old = self.slab.remove(handle);
            None
        } else {
            self.slab
                .update_entry(handle, |e| {
                    let prev = e.expiry_ms;
                    e.expiry_ms = Some(expiry_ms);
                    prev
                })
                .flatten()
        };
        if let Some(prev) = old_exp {
            let mut old_tbuf = Vec::new();
            encode_ttl_key(prev, key, &mut old_tbuf);
            self.shard_for(key).ttl.remove(&old_tbuf);
        }
        let mut new_tbuf = Vec::new();
        encode_ttl_key(expiry_ms, key, &mut new_tbuf);
        self.shard_for(key).ttl.insert(&new_tbuf, 1);
        true
    }

    /// `PTTL key`: returns remaining TTL in ms, `-1` if no expiry, `-2` if absent/expired.
    #[must_use]
    pub fn pttl(&self, key: &[u8]) -> i64 {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return -2;
        };
        let Some(exp) = self.slab.with_entry(handle, |e| e.expiry_ms) else {
            return -2;
        };
        match exp {
            None => -1,
            Some(exp_ms) => {
                let now = self.now_ms();
                if exp_ms <= now {
                    -2
                } else {
                    (exp_ms - now) as i64
                }
            }
        }
    }

    /// `PERSIST key`: removes expiration from `key`; returns `true` if a TTL was cleared.
    pub fn persist(&self, key: &[u8]) -> bool {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        if self.expire_if_needed_locked(key) {
            return false;
        }
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return false;
        };
        let old_exp = self
            .slab
            .update_entry(handle, |e| e.expiry_ms.take())
            .flatten();
        if let Some(prev) = old_exp {
            let mut tbuf = Vec::new();
            encode_ttl_key(prev, key, &mut tbuf);
            self.shard_for(key).ttl.remove(&tbuf);
            true
        } else {
            false
        }
    }

    /// Stateless bookmark `SCAN`: scans logical keys matching optional `prefix`
    /// starting strictly after `cursor`, yielding up to `count` live keys in
    /// global byte-lexicographical order across all `P` shards.
    ///
    /// Bounds total inspected entries per call (including skipped expired keys)
    /// to `count * 10` clamped to `[64, 2 * MAX_SCAN_COUNT]` so scanning across
    /// a large run of expired keys returns an intermediate cursor (possibly
    /// with an empty or partial `items` list) instead of doing unbounded work
    /// in a single call.
    ///
    /// Never holds a reclamation epoch pin across calls (`AGENTS.md` §2.5).
    #[must_use]
    pub fn scan(&self, cursor: Option<&[u8]>, prefix: &[u8], count: usize) -> ScanPage<Vec<u8>> {
        let count = count.clamp(1, MAX_SCAN_COUNT);
        let mut full_prefix = Vec::with_capacity(1 + prefix.len());
        full_prefix.push(PREFIX_STRING);
        full_prefix.extend_from_slice(prefix);

        let mut cur_after = cursor.map(|c| {
            let mut b = Vec::with_capacity(1 + c.len());
            encode_string_key(c, &mut b);
            b
        });

        if self.shards.len() == 1 {
            let batch = scan_prefix_batch(
                &self.shards[0].data,
                &full_prefix,
                cur_after.as_deref(),
                count.saturating_add(1),
            );
            let has_more = batch.len() > count;
            let mut items = Vec::with_capacity(batch.len().min(count));
            let mut last_raw: Option<Vec<u8>> = None;

            for (ek, handle) in batch.into_iter().take(count) {
                let Ok(raw_key) = decode_string_key(&ek) else {
                    continue;
                };
                last_raw = Some(raw_key.to_vec());
                let live = ValueSlab::is_inline(handle)
                    || self
                        .slab
                        .with_entry(handle, |e| !self.is_expired(e))
                        .unwrap_or(false);
                if live {
                    items.push(raw_key.to_vec());
                }
            }
            return ScanPage {
                next_cursor: if has_more { last_raw } else { None },
                items,
            };
        }

        // P-way stateless merge with bounded per-shard fetch, exact safe
        // cutoff, and a per-call work budget bounding skipped expired entries.
        let p = self.shards.len();
        let per_shard = (count / p).max(8).saturating_mul(2);
        let work_budget = count
            .saturating_mul(10)
            .clamp(64, MAX_SCAN_COUNT.saturating_mul(2));
        let mut items = Vec::with_capacity(count);
        let mut last_raw: Option<Vec<u8>> = None;
        let mut has_more = false;
        let mut inspected = 0usize;

        loop {
            let mut merged: Vec<(Vec<u8>, u64)> = Vec::with_capacity(per_shard * p);
            let mut cutoff: Option<Vec<u8>> = None;
            let mut any_non_exhausted = false;

            for shard in &self.shards {
                let batch =
                    scan_prefix_batch(&shard.data, &full_prefix, cur_after.as_deref(), per_shard);
                if batch.len() == per_shard
                    && let Some((last_ek, _)) = batch.last()
                {
                    any_non_exhausted = true;
                    match &cutoff {
                        None => cutoff = Some(last_ek.clone()),
                        Some(cur_cut) if last_ek < cur_cut => cutoff = Some(last_ek.clone()),
                        _ => {}
                    }
                }
                merged.extend(batch);
            }

            if merged.is_empty() {
                has_more = false;
                break;
            }

            merged.sort_unstable_by(|a, b| a.0.cmp(&b.0));

            let mut reached_limit = false;
            let mut consumed_all_merged = true;
            for (ek, handle) in &merged {
                if let Some(ref cut) = cutoff
                    && ek > cut
                {
                    consumed_all_merged = false;
                    break;
                }
                let Ok(raw_key) = decode_string_key(ek) else {
                    continue;
                };
                if items.len() == count || inspected >= work_budget {
                    has_more = true;
                    reached_limit = true;
                    consumed_all_merged = false;
                    break;
                }
                inspected += 1;
                last_raw = Some(raw_key.to_vec());
                let live = ValueSlab::is_inline(*handle)
                    || self
                        .slab
                        .with_entry(*handle, |e| !self.is_expired(e))
                        .unwrap_or(false);
                if live {
                    items.push(raw_key.to_vec());
                }
            }

            if reached_limit {
                break;
            }
            if !any_non_exhausted && consumed_all_merged {
                has_more = false;
                break;
            }
            if items.len() == count || inspected >= work_budget {
                has_more = any_non_exhausted || !consumed_all_merged;
                break;
            }
            // Advance watermark to the safe cutoff and continue filling up to `count`.
            cur_after = cutoff;
            if cur_after.is_none() {
                has_more = false;
                break;
            }
        }

        ScanPage {
            next_cursor: if has_more { last_raw } else { None },
            items,
        }
    }

    // -----------------------------------------------------------------------
    // Hash Commands (`HSET`, `HGET`, `HMGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HSCAN`)
    // -----------------------------------------------------------------------

    /// `HSET key field value [field value ...]`: returns count of newly added fields.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] or [`EngineError::Oom`].
    pub fn hset(&self, key: &[u8], fields: &[(&[u8], &[u8])]) -> Result<u64, EngineError> {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        self.expire_if_needed_locked(key);
        self.enforce_memory_limit_locked(self.shard_idx(key))?;

        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let header_handle = match self.shard_for(key).data.reader().get(&kbuf) {
            Some(h) => {
                let is_hash = self
                    .slab
                    .with_entry(h, |e| matches!(e.payload, SlotPayload::HashHeader { .. }))
                    .unwrap_or(false);
                if !is_hash {
                    return Err(EngineError::WrongType);
                }
                h
            }
            None => {
                let h = self.slab.insert(SlotEntry {
                    lru24: self.lru24_now(),
                    expiry_ms: None,
                    payload: SlotPayload::HashHeader { len: 0 },
                });
                self.shard_for(key).data.insert(&kbuf, h);
                self.key_count.fetch_add(1, Ordering::Relaxed);
                h
            }
        };

        let mut added = 0u64;
        let mut fbuf = Vec::new();
        for &(field, val) in fields {
            encode_hash_field_key(key, field, &mut fbuf);
            let new_handle = self.slab.insert(SlotEntry {
                lru24: self.lru24_now(),
                expiry_ms: None,
                payload: SlotPayload::Bytes(val.to_vec()),
            });
            if let Some(old_handle) = self.shard_for(key).data.insert(&fbuf, new_handle) {
                self.slab.remove(old_handle);
            } else {
                added += 1;
            }
        }
        let now_lru = self.lru24_now();
        self.slab.update_entry(header_handle, |e| {
            e.lru24 = now_lru;
            if added > 0
                && let SlotPayload::HashHeader { len } = &mut e.payload
            {
                *len += added;
            }
        });
        Ok(added)
    }

    /// `HGET key field`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Hash.
    pub fn hget(&self, key: &[u8], field: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        match self.key_type_and_handle(key) {
            None => return Ok(None),
            Some((KeyType::Hash, header_handle)) => self.touch_lru_if_enabled(header_handle),
            Some(_) => return Err(EngineError::WrongType),
        }
        let mut fbuf = Vec::new();
        encode_hash_field_key(key, field, &mut fbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&fbuf) else {
            return Ok(None);
        };
        Ok(self.slab.get(handle).and_then(|e| match e.payload {
            SlotPayload::Bytes(v) => Some(v),
            _ => None,
        }))
    }

    /// `HDEL key field [field ...]`: returns number of deleted fields (auto-deletes empty Hash).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Hash.
    pub fn hdel(&self, key: &[u8], fields: &[&[u8]]) -> Result<u64, EngineError> {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        if self.expire_if_needed_locked(key) {
            return Ok(0);
        }
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(header_handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let is_hash = self
            .slab
            .with_entry(header_handle, |e| {
                matches!(e.payload, SlotPayload::HashHeader { .. })
            })
            .unwrap_or(false);
        if !is_hash {
            return Err(EngineError::WrongType);
        }

        let mut removed = 0u64;
        let mut fbuf = Vec::new();
        for &field in fields {
            encode_hash_field_key(key, field, &mut fbuf);
            if let Some(old_handle) = self.shard_for(key).data.remove(&fbuf) {
                self.slab.remove(old_handle);
                removed += 1;
            }
        }
        if removed > 0 {
            let remaining = self
                .slab
                .update_entry(header_handle, |e| {
                    if let SlotPayload::HashHeader { len } = &mut e.payload {
                        *len = len.saturating_sub(removed);
                        *len
                    } else {
                        0
                    }
                })
                .unwrap_or(0);
            if remaining == 0 {
                self.delete_key_locked(key);
            }
        }
        Ok(removed)
    }

    /// `HLEN key`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Hash.
    pub fn hlen(&self, key: &[u8]) -> Result<u64, EngineError> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let Some(entry) = self.slab.get(handle) else {
            return Ok(0);
        };
        if self.is_expired(&entry) {
            return Ok(0);
        }
        match entry.payload {
            SlotPayload::HashHeader { len } => {
                self.touch_lru_if_enabled(handle);
                Ok(len)
            }
            _ => Err(EngineError::WrongType),
        }
    }

    /// `HSCAN key cursor count`: stateless bookmark scan of Hash `(field, value)` pairs.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Hash.
    pub fn hscan(
        &self,
        key: &[u8],
        cursor: Option<&[u8]>,
        count: usize,
    ) -> Result<ScanPage<FieldValuePair>, EngineError> {
        let count = count.clamp(1, MAX_SCAN_COUNT);
        match self.key_type_and_handle(key) {
            None => {
                return Ok(ScanPage {
                    next_cursor: None,
                    items: Vec::new(),
                });
            }
            Some((KeyType::Hash, header_handle)) => self.touch_lru_if_enabled(header_handle),
            Some(_) => return Err(EngineError::WrongType),
        }
        let mut prefix = Vec::new();
        encode_hash_prefix(key, &mut prefix);
        let after_encoded = cursor.map(|f| {
            let mut b = Vec::new();
            encode_hash_field_key(key, f, &mut b);
            b
        });
        let batch = scan_prefix_batch(
            &self.shard_for(key).data,
            &prefix,
            after_encoded.as_deref(),
            count.saturating_add(1),
        );
        let has_more = batch.len() > count;
        let mut items = Vec::with_capacity(batch.len().min(count));
        let mut last_field: Option<Vec<u8>> = None;

        for (hk, fhandle) in batch.into_iter().take(count) {
            let Ok((_, field)) = decode_hash_field_key(&hk) else {
                continue;
            };
            last_field = Some(field.to_vec());
            if let Some(SlotPayload::Bytes(v)) = self.slab.get(fhandle).map(|e| e.payload) {
                items.push((field.to_vec(), v));
            }
        }
        Ok(ScanPage {
            next_cursor: if has_more { last_field } else { None },
            items,
        })
    }

    // -----------------------------------------------------------------------
    // Sorted Set Commands (`ZADD`, `ZREM`, `ZSCORE`, `ZCARD`, `ZRANGE`, `ZREMRANGEBYSCORE`)
    // -----------------------------------------------------------------------

    /// `ZADD key score member [score member ...]`: returns count of newly added members.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::InvalidScore`], [`EngineError::WrongType`], or [`EngineError::Oom`].
    pub fn zadd(&self, key: &[u8], members: &[(f64, &[u8])]) -> Result<u64, EngineError> {
        for &(score, _) in members {
            if score.is_nan() {
                return Err(EngineError::InvalidScore);
            }
        }
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        self.expire_if_needed_locked(key);
        self.enforce_memory_limit_locked(self.shard_idx(key))?;

        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let header_handle = match self.shard_for(key).data.reader().get(&kbuf) {
            Some(h) => {
                let is_zset = self
                    .slab
                    .with_entry(h, |e| matches!(e.payload, SlotPayload::ZSetHeader { .. }))
                    .unwrap_or(false);
                if !is_zset {
                    return Err(EngineError::WrongType);
                }
                h
            }
            None => {
                let h = self.slab.insert(SlotEntry {
                    lru24: self.lru24_now(),
                    expiry_ms: None,
                    payload: SlotPayload::ZSetHeader { len: 0 },
                });
                self.shard_for(key).data.insert(&kbuf, h);
                self.key_count.fetch_add(1, Ordering::Relaxed);
                h
            }
        };

        let mut added = 0u64;
        let mut mbuf = Vec::new();
        let mut sbuf = Vec::new();
        for &(raw_score, member) in members {
            let score = if raw_score == 0.0 { 0.0 } else { raw_score };
            encode_zset_member_key(key, member, &mut mbuf);
            if let Some(old_bits) = self.shard_for(key).data.insert(&mbuf, score.to_bits()) {
                let old_score = f64::from_bits(old_bits);
                if old_score.to_bits() != score.to_bits() {
                    encode_zset_score_key(key, old_score, member, &mut sbuf)
                        .map_err(|_| EngineError::InvalidScore)?;
                    self.shard_for(key).data.remove(&sbuf);
                }
            } else {
                added += 1;
            }
            encode_zset_score_key(key, score, member, &mut sbuf)
                .map_err(|_| EngineError::InvalidScore)?;
            self.shard_for(key).data.insert(&sbuf, 1);
        }
        let now_lru = self.lru24_now();
        self.slab.update_entry(header_handle, |e| {
            e.lru24 = now_lru;
            if added > 0
                && let SlotPayload::ZSetHeader { len } = &mut e.payload
            {
                *len += added;
            }
        });
        Ok(added)
    }

    /// `ZSCORE key member`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Sorted Set.
    pub fn zscore(&self, key: &[u8], member: &[u8]) -> Result<Option<f64>, EngineError> {
        match self.key_type_and_handle(key) {
            None => return Ok(None),
            Some((KeyType::ZSet, header_handle)) => self.touch_lru_if_enabled(header_handle),
            Some(_) => return Err(EngineError::WrongType),
        }
        let mut mbuf = Vec::new();
        encode_zset_member_key(key, member, &mut mbuf);
        Ok(self
            .shard_for(key)
            .data
            .reader()
            .get(&mbuf)
            .map(f64::from_bits))
    }

    /// `ZCARD key`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Sorted Set.
    pub fn zcard(&self, key: &[u8]) -> Result<u64, EngineError> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let Some(entry) = self.slab.get(handle) else {
            return Ok(0);
        };
        if self.is_expired(&entry) {
            return Ok(0);
        }
        match entry.payload {
            SlotPayload::ZSetHeader { len } => {
                self.touch_lru_if_enabled(handle);
                Ok(len)
            }
            _ => Err(EngineError::WrongType),
        }
    }

    /// `ZREM key member [member ...]`: returns number of removed members.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Sorted Set.
    pub fn zrem(&self, key: &[u8], members: &[&[u8]]) -> Result<u64, EngineError> {
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        if self.expire_if_needed_locked(key) {
            return Ok(0);
        }
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(header_handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let is_zset = self
            .slab
            .with_entry(header_handle, |e| {
                matches!(e.payload, SlotPayload::ZSetHeader { .. })
            })
            .unwrap_or(false);
        if !is_zset {
            return Err(EngineError::WrongType);
        }

        let mut removed = 0u64;
        let mut mbuf = Vec::new();
        let mut sbuf = Vec::new();
        for &member in members {
            encode_zset_member_key(key, member, &mut mbuf);
            if let Some(old_bits) = self.shard_for(key).data.remove(&mbuf) {
                let old_score = f64::from_bits(old_bits);
                if encode_zset_score_key(key, old_score, member, &mut sbuf).is_ok() {
                    self.shard_for(key).data.remove(&sbuf);
                }
                removed += 1;
            }
        }
        if removed > 0 {
            let remaining = self
                .slab
                .update_entry(header_handle, |e| {
                    if let SlotPayload::ZSetHeader { len } = &mut e.payload {
                        *len = len.saturating_sub(removed);
                        *len
                    } else {
                        0
                    }
                })
                .unwrap_or(0);
            if remaining == 0 {
                self.delete_key_locked(key);
            }
        }
        Ok(removed)
    }

    /// `ZRANGE key start stop [REV]` by rank (supports negative indices like `-1`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a Sorted Set.
    pub fn zrange_by_rank(
        &self,
        key: &[u8],
        start: i64,
        stop: i64,
        rev: bool,
    ) -> Result<Vec<(Vec<u8>, f64)>, EngineError> {
        let card = self.zcard(key)? as i64;
        if card == 0 {
            return Ok(Vec::new());
        }
        let s = if start < 0 {
            (card + start).max(0)
        } else {
            start
        };
        let e = if stop < 0 {
            card + stop
        } else {
            stop.min(card - 1)
        };
        if s > e || s >= card {
            return Ok(Vec::new());
        }
        let offset = s as usize;
        let limit = (e - s + 1) as usize;

        let mut prefix = Vec::new();
        encode_zset_score_prefix(key, &mut prefix);
        let raw = if rev {
            scan_range_reverse(
                &self.shard_for(key).data,
                &prefix,
                None,
                None,
                offset,
                Some(limit),
            )
        } else {
            scan_range_forward(
                &self.shard_for(key).data,
                &prefix,
                None,
                None,
                offset,
                Some(limit),
            )
        };
        Ok(raw
            .into_iter()
            .filter_map(|(k, _)| {
                decode_zset_score_key(&k)
                    .ok()
                    .map(|(_, score, member)| (member.to_vec(), score))
            })
            .collect())
    }

    /// `ZRANGE key min max BYSCORE [REV] [LIMIT offset count]`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] or [`EngineError::InvalidScore`].
    pub fn zrange_by_score(
        &self,
        key: &[u8],
        min: &ScoreBound,
        max: &ScoreBound,
        rev: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, f64)>, EngineError> {
        match self.key_type_and_handle(key) {
            None => return Ok(Vec::new()),
            Some((KeyType::ZSet, header_handle)) => self.touch_lru_if_enabled(header_handle),
            Some(_) => return Err(EngineError::WrongType),
        }

        let mut prefix = Vec::new();
        encode_zset_score_prefix(key, &mut prefix);

        // Compute tight prefix-encoded score bounds in composite key space.
        let mut lo_buf = Vec::new();
        let lo_bound = match min {
            ScoreBound::Unbounded => None,
            ScoreBound::Inclusive(v) => {
                encode_zset_score_bound(key, *v, &mut lo_buf)
                    .map_err(|_| EngineError::InvalidScore)?;
                Some((lo_buf.as_slice(), true))
            }
            ScoreBound::Exclusive(v) => {
                // Next representable f64 above `v` for exclusive lower bound.
                let next_v = next_f64_up(*v)?;
                encode_zset_score_bound(key, next_v, &mut lo_buf)
                    .map_err(|_| EngineError::InvalidScore)?;
                Some((lo_buf.as_slice(), true))
            }
        };

        let mut hi_buf = Vec::new();
        let hi_bound = match max {
            ScoreBound::Unbounded => None,
            ScoreBound::Inclusive(v) => {
                // Any member with score == v has key `[prefix][score(v)][member]`, which is
                // strictly less than `[prefix][score(next_up(v))]`.
                if *v == f64::INFINITY {
                    None
                } else {
                    let next_v = next_f64_up(*v)?;
                    encode_zset_score_bound(key, next_v, &mut hi_buf)
                        .map_err(|_| EngineError::InvalidScore)?;
                    Some((hi_buf.as_slice(), false))
                }
            }
            ScoreBound::Exclusive(v) => {
                encode_zset_score_bound(key, *v, &mut hi_buf)
                    .map_err(|_| EngineError::InvalidScore)?;
                Some((hi_buf.as_slice(), false))
            }
        };

        let raw = if rev {
            scan_range_reverse(
                &self.shard_for(key).data,
                &prefix,
                lo_bound,
                hi_bound,
                offset,
                limit,
            )
        } else {
            scan_range_forward(
                &self.shard_for(key).data,
                &prefix,
                lo_bound,
                hi_bound,
                offset,
                limit,
            )
        };
        Ok(raw
            .into_iter()
            .filter_map(|(k, _)| {
                decode_zset_score_key(&k)
                    .ok()
                    .map(|(_, score, member)| (member.to_vec(), score))
            })
            .collect())
    }

    /// `ZREMRANGEBYSCORE key min max`: removes members in score range and returns count removed.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] or [`EngineError::InvalidScore`].
    pub fn zremrangebyscore(
        &self,
        key: &[u8],
        min: &ScoreBound,
        max: &ScoreBound,
    ) -> Result<u64, EngineError> {
        let targets = self.zrange_by_score(key, min, max, false, 0, None)?;
        if targets.is_empty() {
            return Ok(0);
        }
        let refs: Vec<&[u8]> = targets.iter().map(|(m, _)| m.as_slice()).collect();
        self.zrem(key, &refs)
    }

    // -----------------------------------------------------------------------
    // Sparse Bitmap Commands (`SETBIT`, `GETBIT`, `BITCOUNT`)
    // -----------------------------------------------------------------------

    /// `SETBIT key offset value`: sets bit `offset` (`0..=u32::MAX`) to `value`,
    /// returning the previous bit value (`0` or `1`).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::BitOffsetOutOfRange`], [`EngineError::WrongType`], or [`EngineError::Oom`].
    pub fn setbit(&self, key: &[u8], offset: u64, value: bool) -> Result<u8, EngineError> {
        let off32 = u32::try_from(offset).map_err(|_| EngineError::BitOffsetOutOfRange)?;
        let _guard = self
            .shard_for(key)
            .mutation_lock
            .lock()
            .expect("mutation lock poisoned");
        self.expire_if_needed_locked(key);
        self.enforce_memory_limit_locked(self.shard_idx(key))?;

        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let (header_handle, bitmap_id) = match self.shard_for(key).data.reader().get(&kbuf) {
            Some(h) => {
                let id = self
                    .slab
                    .with_entry(h, |e| match e.payload {
                        SlotPayload::BitmapHeader { id, .. } => Some(id),
                        _ => None,
                    })
                    .flatten()
                    .ok_or(EngineError::WrongType)?;
                (h, id)
            }
            None => {
                let id = self.next_bitmap_id.fetch_add(1, Ordering::Relaxed);
                let h = self.slab.insert(SlotEntry {
                    lru24: self.lru24_now(),
                    expiry_ms: None,
                    payload: SlotPayload::BitmapHeader { id, bit_count: 0 },
                });
                self.shard_for(key).data.insert(&kbuf, h);
                self.key_count.fetch_add(1, Ordering::Relaxed);
                (h, id)
            }
        };

        let now_lru = self.lru24_now();
        let packed = (u64::from(bitmap_id) << 32) | u64::from(off32);
        let prev = if value {
            let inserted = self.bitmaps.insert(packed);
            self.slab.update_entry(header_handle, |e| {
                e.lru24 = now_lru;
                if inserted && let SlotPayload::BitmapHeader { bit_count, .. } = &mut e.payload {
                    *bit_count += 1;
                }
            });
            u8::from(!inserted)
        } else {
            let removed = self.bitmaps.remove(packed);
            self.slab.update_entry(header_handle, |e| {
                e.lru24 = now_lru;
                if removed && let SlotPayload::BitmapHeader { bit_count, .. } = &mut e.payload {
                    *bit_count = bit_count.saturating_sub(1);
                }
            });
            u8::from(removed)
        };
        Ok(prev)
    }

    /// `GETBIT key offset`: optimistic bit lookup via `SyncExpanseSet::reader().contains`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::BitOffsetOutOfRange`] or [`EngineError::WrongType`].
    pub fn getbit(&self, key: &[u8], offset: u64) -> Result<u8, EngineError> {
        let off32 = u32::try_from(offset).map_err(|_| EngineError::BitOffsetOutOfRange)?;
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let Some(entry) = self.slab.get(handle) else {
            return Ok(0);
        };
        if self.is_expired(&entry) {
            return Ok(0);
        }
        let SlotPayload::BitmapHeader { id, .. } = entry.payload else {
            return Err(EngineError::WrongType);
        };
        self.touch_lru_if_enabled(handle);
        let packed = (u64::from(id) << 32) | u64::from(off32);
        Ok(u8::from(self.bitmaps.reader().contains(packed)))
    }

    /// `BITCOUNT key`: returns total number of set bits in `key`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a sparse bitmap.
    pub fn bitcount(&self, key: &[u8]) -> Result<u64, EngineError> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(0);
        };
        let Some(entry) = self.slab.get(handle) else {
            return Ok(0);
        };
        if self.is_expired(&entry) {
            return Ok(0);
        }
        match entry.payload {
            SlotPayload::BitmapHeader { bit_count, .. } => {
                self.touch_lru_if_enabled(handle);
                Ok(bit_count)
            }
            _ => Err(EngineError::WrongType),
        }
    }

    /// Returns all sorted set-bit offsets for a sparse bitmap key (for snapshot
    /// serialization and AOF rewrite).
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` is not a sparse bitmap.
    pub fn bitmap_set_offsets(&self, key: &[u8]) -> Result<Vec<u64>, EngineError> {
        let mut kbuf = Vec::new();
        encode_string_key(key, &mut kbuf);
        let Some(handle) = self.shard_for(key).data.reader().get(&kbuf) else {
            return Ok(Vec::new());
        };
        let Some(entry) = self.slab.get(handle) else {
            return Ok(Vec::new());
        };
        if self.is_expired(&entry) {
            return Ok(Vec::new());
        }
        let SlotPayload::BitmapHeader { id, .. } = entry.payload else {
            return Err(EngineError::WrongType);
        };
        let lo = u64::from(id) << 32;
        let hi = (u64::from(id) + 1) << 32;
        let mut out = Vec::new();
        let reader = self.bitmaps.reader();
        let mut cur = reader.next_at_or_after(lo);
        while let Some(bit_key) = cur {
            if bit_key >= hi {
                break;
            }
            out.push(bit_key & 0xFFFF_FFFF);
            cur = bit_key
                .checked_add(1)
                .and_then(|next| reader.next_at_or_after(next));
        }
        Ok(out)
    }

    /// `ZRANGE key min max BYLEX [REV] [LIMIT offset count]`.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::WrongType`] if `key` holds a non-ZSet type.
    pub fn zrange_by_lex(
        &self,
        key: &[u8],
        min: &LexBound<'_>,
        max: &LexBound<'_>,
        rev: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Vec<u8>>, EngineError> {
        match self.key_type_and_handle(key) {
            None => return Ok(Vec::new()),
            Some((KeyType::ZSet, header_handle)) => self.touch_lru_if_enabled(header_handle),
            Some(_) => return Err(EngineError::WrongType),
        }

        let mut prefix = Vec::new();
        encode_zset_member_prefix(key, &mut prefix);

        let mut lo_buf = Vec::new();
        let lo_bound = match min {
            LexBound::Unbounded => None,
            LexBound::Inclusive(m) => {
                encode_zset_member_key(key, m, &mut lo_buf);
                Some((lo_buf.as_slice(), true))
            }
            LexBound::Exclusive(m) => {
                encode_zset_member_key(key, m, &mut lo_buf);
                Some((lo_buf.as_slice(), false))
            }
        };

        let mut hi_buf = Vec::new();
        let hi_bound = match max {
            LexBound::Unbounded => None,
            LexBound::Inclusive(m) => {
                encode_zset_member_key(key, m, &mut hi_buf);
                Some((hi_buf.as_slice(), true))
            }
            LexBound::Exclusive(m) => {
                encode_zset_member_key(key, m, &mut hi_buf);
                Some((hi_buf.as_slice(), false))
            }
        };

        let raw = if rev {
            scan_range_reverse(
                &self.shard_for(key).data,
                &prefix,
                lo_bound,
                hi_bound,
                offset,
                limit,
            )
        } else {
            scan_range_forward(
                &self.shard_for(key).data,
                &prefix,
                lo_bound,
                hi_bound,
                offset,
                limit,
            )
        };

        let prefix_len = prefix.len();
        Ok(raw
            .into_iter()
            .filter_map(|(k, _)| k.get(prefix_len..).map(<[u8]>::to_vec))
            .collect())
    }
}

/// Returns the smallest `f64` strictly greater than `v` (canonicalizing `-0.0` to `+0.0`).
fn next_f64_up(v: f64) -> Result<f64, EngineError> {
    if v.is_nan() {
        return Err(EngineError::InvalidScore);
    }
    let v = if v == 0.0 { 0.0 } else { v };
    Ok(v.next_up())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strings_incr_ttl_and_scan_work_end_to_end() {
        let eng = Engine::default();
        eng.set_clock_ms(1_000);

        assert_eq!(eng.get(b"k1"), Ok(None));
        assert_eq!(
            eng.set(b"k1", b"hello", SetOptions::default()),
            Ok((true, None))
        );
        assert_eq!(eng.get(b"k1"), Ok(Some(b"hello".to_vec())));
        assert_eq!(eng.dbsize(), 1);

        // NX / XX / GET
        assert_eq!(
            eng.set(
                b"k1",
                b"nope",
                SetOptions {
                    nx: true,
                    get_prev: true,
                    ..SetOptions::default()
                }
            ),
            Ok((false, Some(b"hello".to_vec())))
        );
        assert_eq!(
            eng.set(
                b"k1",
                b"world",
                SetOptions {
                    xx: true,
                    get_prev: true,
                    expiry_ms: Some(2_000),
                    ..SetOptions::default()
                }
            ),
            Ok((true, Some(b"hello".to_vec())))
        );
        assert_eq!(eng.pttl(b"k1"), 1_000);

        // Expiry at t = 2_000
        eng.set_clock_ms(2_000);
        assert_eq!(eng.get(b"k1"), Ok(None));
        assert_eq!(eng.dbsize(), 0);

        // INCRBY
        assert_eq!(eng.incr_by(b"counter", 5), Ok(5));
        assert_eq!(eng.incr_by(b"counter", -2), Ok(3));
        assert_eq!(eng.get(b"counter"), Ok(Some(b"3".to_vec())));

        // Prefix SCAN
        for i in 0..5u8 {
            let k = format!("org:user:{i}");
            let _ = eng
                .set(k.as_bytes(), b"v", SetOptions::default())
                .expect("set");
        }
        let p1 = eng.scan(None, b"org:user:", 2);
        assert_eq!(
            p1.items,
            vec![b"org:user:0".to_vec(), b"org:user:1".to_vec()]
        );
        assert!(p1.next_cursor.is_some());
        let p2 = eng.scan(p1.next_cursor.as_deref(), b"org:user:", 10);
        assert_eq!(
            p2.items,
            vec![
                b"org:user:2".to_vec(),
                b"org:user:3".to_vec(),
                b"org:user:4".to_vec()
            ]
        );
        assert_eq!(p2.next_cursor, None);
    }

    #[test]
    fn hashes_zsets_and_sparse_bitmaps_enforce_types_and_ordering() {
        let eng = Engine::default();

        // Hash
        assert_eq!(eng.hset(b"h1", &[(b"f2", b"v2"), (b"f1", b"v1")]), Ok(2));
        assert_eq!(eng.hlen(b"h1"), Ok(2));
        assert_eq!(eng.hget(b"h1", b"f1"), Ok(Some(b"v1".to_vec())));
        assert_eq!(eng.get(b"h1"), Err(EngineError::WrongType));
        let hs = eng.hscan(b"h1", None, 10).expect("hscan");
        assert_eq!(
            hs.items,
            vec![
                (b"f1".to_vec(), b"v1".to_vec()),
                (b"f2".to_vec(), b"v2".to_vec())
            ]
        );
        assert_eq!(eng.hdel(b"h1", &[b"f1", b"f2"]), Ok(2));
        assert!(!eng.exists(b"h1"));

        // ZSet
        assert_eq!(
            eng.zadd(
                b"z1",
                &[(2.5, b"b"), (-1.0, b"a"), (2.5, b"a2"), (10.0, b"c")]
            ),
            Ok(4)
        );
        assert_eq!(eng.zcard(b"z1"), Ok(4));
        assert_eq!(eng.zscore(b"z1", b"b"), Ok(Some(2.5)));
        assert_eq!(
            eng.zrange_by_rank(b"z1", 0, -1, false),
            Ok(vec![
                (b"a".to_vec(), -1.0),
                (b"a2".to_vec(), 2.5),
                (b"b".to_vec(), 2.5),
                (b"c".to_vec(), 10.0),
            ])
        );
        assert_eq!(
            eng.zrange_by_rank(b"z1", 0, 1, true),
            Ok(vec![(b"c".to_vec(), 10.0), (b"b".to_vec(), 2.5)])
        );
        assert_eq!(
            eng.zrange_by_score(
                b"z1",
                &ScoreBound::Inclusive(0.0),
                &ScoreBound::Exclusive(10.0),
                false,
                0,
                None
            ),
            Ok(vec![(b"a2".to_vec(), 2.5), (b"b".to_vec(), 2.5)])
        );
        assert_eq!(
            eng.zremrangebyscore(
                b"z1",
                &ScoreBound::Inclusive(-1.0),
                &ScoreBound::Inclusive(2.5)
            ),
            Ok(3)
        );
        assert_eq!(eng.zcard(b"z1"), Ok(1));

        // Sparse Bitmap across wide 32-bit offsets
        assert_eq!(eng.setbit(b"bm1", 1_000_000_000, true), Ok(0));
        assert_eq!(eng.setbit(b"bm1", 4_000_000_000, true), Ok(0));
        assert_eq!(eng.setbit(b"bm1", 1_000_000_000, true), Ok(1));
        assert_eq!(eng.getbit(b"bm1", 1_000_000_000), Ok(1));
        assert_eq!(eng.getbit(b"bm1", 42), Ok(0));
        assert_eq!(eng.bitcount(b"bm1"), Ok(2));
        assert_eq!(eng.del(&[b"bm1"]), 1);
        assert_eq!(eng.bitcount(b"bm1"), Ok(0));
    }

    #[test]
    fn active_expiry_and_eviction_policies_work() {
        let eng = Engine::new(EngineConfig {
            max_memory: 0,
            eviction_policy: EvictionPolicy::VolatileTtl,
            shards: 1,
        });
        eng.set_clock_ms(1_000);
        let _ = eng.set(
            b"exp1",
            b"v1",
            SetOptions {
                expiry_ms: Some(1_500),
                ..SetOptions::default()
            },
        );
        let _ = eng.set(
            b"exp2",
            b"v2",
            SetOptions {
                expiry_ms: Some(2_500),
                ..SetOptions::default()
            },
        );
        eng.set_clock_ms(2_000);
        assert_eq!(eng.active_expire_cycle(10), 1);
        assert!(!eng.exists(b"exp1"));
        assert!(eng.exists(b"exp2"));

        // NoEviction returns Oom when budget is exceeded.
        let oom_eng = Engine::new(EngineConfig {
            max_memory: 1,
            eviction_policy: EvictionPolicy::NoEviction,
            shards: 1,
        });
        let _ = oom_eng.set(b"first", b"val", SetOptions::default());
        assert_eq!(
            oom_eng.set(b"second", b"val", SetOptions::default()),
            Err(EngineError::Oom)
        );
    }

    #[test]
    fn peer_review_batch2_concurrent_get_set_pexpireat_and_slab_clear_gens() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering as AOrd};
        use std::thread;

        // 1. P1 #7: ValueSlab::clear must preserve overflow generations so pre-clear
        // handles never alias post-clear entries.
        let slab = ValueSlab::new();
        let big = vec![b'A'; 128];
        let old_h = slab.insert(SlotEntry {
            lru24: 0,
            expiry_ms: None,
            payload: SlotPayload::Bytes(big),
        });
        slab.clear();
        let new_h = slab.insert(SlotEntry {
            lru24: 0,
            expiry_ms: None,
            payload: SlotPayload::Bytes(vec![b'B'; 128]),
        });
        assert_ne!(
            old_h, new_h,
            "pre-clear handle must not alias post-clear handle"
        );
        assert!(
            slab.get(old_h).is_none(),
            "pre-clear handle must resolve to None"
        );
        assert!(slab.get(new_h).is_some());

        // 2. P1 #5: Concurrent GET while SET EX and PEXPIREAT alternate on an
        // always-present key must NEVER return transient None.
        let eng = Arc::new(Engine::default());
        let far_future = eng.now_ms() + 600_000;
        let _ = eng.set(b"hot", b"init", SetOptions::default()).unwrap();
        let stop = Arc::new(AtomicBool::new(false));

        let w_eng = Arc::clone(&eng);
        let w_stop = Arc::clone(&stop);
        let writer = thread::spawn(move || {
            for i in 0..4_000u64 {
                if i % 3 == 0 {
                    let _ = w_eng
                        .set(
                            b"hot",
                            b"with-ttl",
                            SetOptions {
                                expiry_ms: Some(far_future),
                                ..SetOptions::default()
                            },
                        )
                        .unwrap();
                } else if i % 3 == 1 {
                    let _ = w_eng.set(b"hot", b"plain", SetOptions::default()).unwrap();
                } else {
                    let _ = w_eng.pexpire_at(b"hot", far_future + i);
                }
            }
            w_stop.store(true, AOrd::Release);
        });

        let mut nil_reads = 0usize;
        let mut reader = eng.reader();
        while !stop.load(AOrd::Acquire) {
            let res = eng
                .get_with_reader(&mut reader, b"hot", |v| v.len())
                .unwrap();
            if res.is_none() {
                nil_reads += 1;
            }
        }
        writer.join().unwrap();
        assert_eq!(
            nil_reads, 0,
            "concurrent GET must never observe transient nil on an always-present key"
        );
    }

    #[test]
    fn scan_bounds_skipped_expired_entries_and_advances_cursor_exactly_once() {
        for shard_count in [1usize, 8usize] {
            let eng = Engine::new(EngineConfig {
                shards: shard_count,
                ..EngineConfig::default()
            });

            // Insert 5,000 already-expired keys followed lexicographically by
            // 25 live keys.
            let expired_opts = SetOptions {
                expiry_ms: Some(1),
                ..SetOptions::default()
            };
            for i in 0..5_000usize {
                let k = format!("exp:{i:05}");
                let _ = eng.set(k.as_bytes(), b"v", expired_opts).unwrap();
            }
            let mut expected_live = Vec::with_capacity(25);
            for i in 0..25usize {
                let k = format!("z_live:{i:02}").into_bytes();
                let _ = eng.set(&k, b"live", SetOptions::default()).unwrap();
                expected_live.push(k);
            }

            // First SCAN COUNT 10 call MUST stop within the per-call work
            // budget (not scan all 5,000 expired keys to reach `z_live:00`).
            let first = eng.scan(None, b"", 10);
            assert!(
                first.items.is_empty(),
                "shard_count={shard_count}: first SCAN COUNT 10 over 5,000 expired keys must return empty page within work budget, got {} live items",
                first.items.len()
            );
            let first_cur = first
                .next_cursor
                .as_ref()
                .expect("first SCAN must return an advancing intermediate cursor");
            assert!(
                first_cur.starts_with(b"exp:"),
                "shard_count={shard_count}: first cursor should stop inside expired run, got {:?}",
                String::from_utf8_lossy(first_cur)
            );

            // Walk the entire keyspace via repeated SCAN COUNT 10 calls:
            // cursors must strictly advance, multiple pages must be required,
            // and the union of items must equal `expected_live` exactly once.
            let mut collected = Vec::new();
            let mut cursor: Option<Vec<u8>> = None;
            let mut pages = 0usize;
            loop {
                let page = eng.scan(cursor.as_deref(), b"", 10);
                pages += 1;
                collected.extend(page.items);
                match (&cursor, &page.next_cursor) {
                    (Some(prev), Some(next)) => {
                        assert!(
                            next > prev,
                            "shard_count={shard_count}: SCAN cursor failed to strictly advance ({prev:?} -> {next:?})"
                        );
                    }
                    (_, None) => break,
                    (None, Some(_)) => {}
                }
                cursor = page.next_cursor;
                assert!(pages <= 2_000, "SCAN did not terminate");
            }

            assert!(
                pages >= 20,
                "shard_count={shard_count}: expected bounded multi-page traversal over 5,000 expired keys, took only {pages} page(s)"
            );
            assert_eq!(
                collected, expected_live,
                "shard_count={shard_count}: SCAN over expired+live keys must return every live key exactly once in order"
            );
        }
    }

    #[test]
    fn active_expire_cycle_rotates_start_shard_across_calls() {
        let eng = Engine::new(EngineConfig {
            shards: 4,
            ..EngineConfig::default()
        });
        eng.set_clock_ms(10_000);
        // Seed 20 expired keys into every shard so a `max_keys = 1` sweep
        // always stops on its starting shard.
        let mut per_shard_keys: [Vec<Vec<u8>>; 4] = Default::default();
        let mut i = 0usize;
        while per_shard_keys.iter().any(|v| v.len() < 10) {
            let k = format!("rot:{i}").into_bytes();
            let sid = eng.shard_idx(&k);
            if per_shard_keys[sid].len() < 10 {
                let _ = eng
                    .set(
                        &k,
                        b"v",
                        SetOptions {
                            expiry_ms: Some(1_000),
                            ..SetOptions::default()
                        },
                    )
                    .unwrap();
                per_shard_keys[sid].push(k);
            }
            i += 1;
        }

        // Run 4 sweeps with max_keys=1: rotating start shard must expire 1 key
        // from each of the 4 shards (instead of 4 from shard 0 and 0 from 1..3).
        for _ in 0..4 {
            assert_eq!(eng.active_expire_cycle(1), 1);
        }
        for (sid, keys) in per_shard_keys.iter().enumerate() {
            let remaining = keys
                .iter()
                .filter(|k| {
                    let mut enc = Vec::new();
                    encode_string_key(k, &mut enc);
                    eng.shards[sid].data.reader().get(&enc).is_some()
                })
                .count();
            assert_eq!(
                remaining, 9,
                "shard {sid} should have had 1 expired key swept by round-robin rotation, found {remaining} remaining"
            );
        }
    }

    #[test]
    fn lru_eviction_samples_beyond_first_16_and_get_updates_recency() {
        // 1. GET must update lru24 for both inline (<=64B) and overflow (>64B) strings.
        let eng = Engine::new(EngineConfig {
            shards: 1,
            max_memory: 1024 * 1024,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });
        eng.set_clock_ms(100_000);
        let _ = eng
            .set(b"inline_k", b"short", SetOptions::default())
            .unwrap();
        let big = vec![b'B'; 128];
        let _ = eng.set(b"overflow_k", &big, SetOptions::default()).unwrap();

        let lru_before = |k: &[u8]| {
            let mut enc = Vec::new();
            encode_string_key(k, &mut enc);
            let h = eng.shards[0].data.reader().get(&enc).unwrap();
            eng.slab.with_entry(h, |e| e.lru24).unwrap()
        };
        assert_eq!(lru_before(b"inline_k"), 100);
        assert_eq!(lru_before(b"overflow_k"), 100);

        eng.set_clock_ms(250_000);
        assert_eq!(eng.get(b"inline_k").unwrap(), Some(b"short".to_vec()));
        assert_eq!(eng.get(b"overflow_k").unwrap(), Some(big));
        assert_eq!(
            lru_before(b"inline_k"),
            250,
            "GET must update lru24 on inline keys under allkeys-lru"
        );
        assert_eq!(
            lru_before(b"overflow_k"),
            250,
            "GET must update lru24 on overflow keys under allkeys-lru"
        );

        // Also verify HGET, ZSCORE, and GETBIT refresh lru24 on collection headers.
        eng.set_clock_ms(100_000);
        eng.hset(b"hash_k", &[(b"f", b"v")]).unwrap();
        eng.zadd(b"zset_k", &[(1.0, b"m")]).unwrap();
        eng.setbit(b"bm_k", 7, true).unwrap();
        assert_eq!(lru_before(b"hash_k"), 100);
        assert_eq!(lru_before(b"zset_k"), 100);
        assert_eq!(lru_before(b"bm_k"), 100);

        eng.set_clock_ms(250_000);
        assert_eq!(eng.hget(b"hash_k", b"f").unwrap(), Some(b"v".to_vec()));
        assert_eq!(eng.zscore(b"zset_k", b"m").unwrap(), Some(1.0));
        assert_eq!(eng.getbit(b"bm_k", 7).unwrap(), 1);
        assert_eq!(
            lru_before(b"hash_k"),
            250,
            "HGET must update lru24 on hash headers under allkeys-lru"
        );
        assert_eq!(
            lru_before(b"zset_k"),
            250,
            "ZSCORE must update lru24 on zset headers under allkeys-lru"
        );
        assert_eq!(
            lru_before(b"bm_k"),
            250,
            "GETBIT must update lru24 on bitmap headers under allkeys-lru"
        );

        // 2. Shared-prefix keyspace (`user:%05d`, 6,000 x 500 B keys) where a
        // 2-byte random probe wraps to the first 16 entries >99% of the time:
        // per-shard rotating bookmark + 16-entry candidate pool must keep hot
        // eviction share far below random chance (50%) and spread evictions
        // across both halves of the keyspace.
        let eng2 = Engine::new(EngineConfig {
            shards: 16,
            max_memory: 2_800_000,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });
        eng2.set_clock_ms(1_000_000);
        let val = vec![b'V'; 500];
        let total = 6_000usize;
        for i in 0..total {
            let k = format!("user:{i:05}");
            let _ = eng2.set(k.as_bytes(), &val, SetOptions::default()).unwrap();
        }
        // Record which keys survived initial fill (may already have evicted
        // some under max_memory), then refresh half of the survivors (`i % 2 == 0`).
        eng2.set_clock_ms(2_000_000);
        let mut hot_before = Vec::new();
        let mut cold_before = Vec::new();
        for i in 0..total {
            let k = format!("user:{i:05}");
            if i % 2 == 0 {
                if eng2.get(k.as_bytes()).unwrap().is_some() {
                    hot_before.push(i);
                }
            } else if eng2.exists(k.as_bytes()) {
                cold_before.push(i);
            }
        }
        assert!(
            !hot_before.is_empty() && !cold_before.is_empty(),
            "need both hot and cold survivors before eviction stress"
        );

        // Insert 1,200 new keys at t=2000s to force substantial evictions.
        for i in total..(total + 1_200) {
            let k = format!("user:{i:05}");
            let _ = eng2.set(k.as_bytes(), &val, SetOptions::default()).unwrap();
        }

        let hot_evicted = hot_before
            .iter()
            .filter(|&&i| !eng2.exists(format!("user:{i:05}").as_bytes()))
            .count();
        let cold_evicted = cold_before
            .iter()
            .filter(|&&i| !eng2.exists(format!("user:{i:05}").as_bytes()))
            .count();
        let total_evicted = hot_evicted + cold_evicted;
        assert!(
            total_evicted >= 200,
            "expected substantial evictions, got {total_evicted}"
        );
        let hot_share = (hot_evicted as f64) / (total_evicted as f64);
        assert!(
            hot_share < 0.05,
            "expected hot eviction share < 5% (far below 50% random chance), got {:.1}% ({hot_evicted}/{total_evicted})",
            hot_share * 100.0
        );

        // Verify evictions are spread across both the lower (<3000) and upper
        // (>=3000) halves of the shared-prefix keyspace.
        let low_half_evicted = cold_before
            .iter()
            .filter(|&&i| i < total / 2 && !eng2.exists(format!("user:{i:05}").as_bytes()))
            .count();
        let high_half_evicted = cold_before
            .iter()
            .filter(|&&i| i >= total / 2 && !eng2.exists(format!("user:{i:05}").as_bytes()))
            .count();
        assert!(
            low_half_evicted > 50 && high_half_evicted > 50,
            "evictions must span both halves of shared-prefix keyspace (low={low_half_evicted}, high={high_half_evicted})"
        );

        // 3. Contiguous hot/cold split (`user:00000..02999` hot, `user:03000..05999`
        // cold) on shared-prefix keys: eviction pool must still keep hot share
        // well below 50% random chance once the bookmark sweeps into the cold half.
        let eng3 = Engine::new(EngineConfig {
            shards: 16,
            max_memory: 2_200_000,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });
        eng3.set_clock_ms(1_000_000);
        for i in 0..4_000usize {
            let k = format!("user:{i:05}");
            let _ = eng3.set(k.as_bytes(), &val, SetOptions::default()).unwrap();
        }
        eng3.set_clock_ms(2_000_000);
        for i in 0..2_000usize {
            let k = format!("user:{i:05}");
            let _ = eng3.get(k.as_bytes()).unwrap();
        }
        for i in 4_000..5_500usize {
            let k = format!("user:{i:05}");
            let _ = eng3.set(k.as_bytes(), &val, SetOptions::default()).unwrap();
        }
        let hot3_evicted = (0..2_000usize)
            .filter(|&i| !eng3.exists(format!("user:{i:05}").as_bytes()))
            .count();
        let cold3_evicted = (2_000..4_000usize)
            .filter(|&i| !eng3.exists(format!("user:{i:05}").as_bytes()))
            .count();
        let total3 = hot3_evicted + cold3_evicted;
        assert!(total3 >= 200, "expected >=200 evictions, got {total3}");
        let hot3_share = (hot3_evicted as f64) / (total3 as f64);
        assert!(
            hot3_share < 0.30,
            "contiguous hot/cold shared-prefix hot eviction share must stay well below 50%, got {:.1}% ({hot3_evicted}/{total3})",
            hot3_share * 100.0
        );
    }

    /// Binomial(N, 1/P) upper-tail bound at z = 5.0 sigma (Pr[Z > 5] ~ 2.9e-7
    /// per shard; union bound < 1e-3 across all lengths, prefixes, and shards).
    fn max_shard_bound(n: usize, shards: usize) -> usize {
        let mean = (n as f64) / (shards as f64);
        let p = 1.0 / (shards as f64);
        let sigma = ((n as f64) * p * (1.0 - p)).sqrt();
        (mean + 5.0 * sigma).ceil() as usize
    }

    fn assert_balanced<F: Fn(&[u8], usize) -> usize>(
        label: &str,
        keys: &[Vec<u8>],
        shards: usize,
        hasher: F,
    ) {
        let mask = shards - 1;
        let mut counts = vec![0usize; shards];
        for k in keys {
            let s1 = hasher(k, mask);
            let s2 = hasher(k, mask);
            assert_eq!(s1, s2, "{label}: hash must be deterministic");
            assert!(s1 < shards, "{label}: shard index out of bounds");
            counts[s1] += 1;
        }
        let max_c = *counts.iter().max().unwrap();
        let min_c = *counts.iter().min().unwrap();
        let bound = max_shard_bound(keys.len(), shards);
        assert!(
            min_c > 0 && max_c <= bound,
            "{label} (N={}, P={shards}): imbalanced shard distribution {counts:?} (min={min_c}, max={max_c}, bound={bound})",
            keys.len()
        );
    }

    #[test]
    fn shard_for_key_balances_sequential_keys_across_lengths_and_shard_counts() {
        // 1. Named real-world shapes including 8, 16, 24, and 37-byte keys.
        type KeyGen = fn(usize) -> Vec<u8>;
        let shapes: &[(&str, KeyGen)] = &[
            ("plain_8b", |i| format!("{i:08}").into_bytes()),
            ("session_16b", |i| format!("session:{i:08}").into_bytes()),
            ("key_16b", |i| format!("key:{i:012}").into_bytes()),
            ("acct_24b", |i| format!("acct:0000:id:{i:011}").into_bytes()),
            ("user_10b", |i| format!("user:{i:05}").into_bytes()),
            ("bench_37b", |i| {
                format!("org:0000:user:00000000:sess:{i:09}").into_bytes()
            }),
        ];
        for &(name, make_key) in shapes {
            for &n in &[1_000usize, 10_000usize] {
                let keys: Vec<Vec<u8>> = (0..n).map(make_key).collect();
                for &p in &[2usize, 8, 16] {
                    assert_balanced(name, &keys, p, shard_for_key);
                }
            }
        }

        // 2. Exhaustive sweep over key lengths 1..=64 (sequential ASCII digits
        // for len >= 4 / len >= 5, and sequential raw bytes for shorter keys).
        for len in 1usize..=64 {
            for &n in &[1_000usize, 10_000usize] {
                if len < 2 && n > 256 {
                    // Only 256 distinct 1-byte keys exist; check determinism +
                    // all 16 shards covered across the 256 unique 1-byte keys.
                    let keys: Vec<Vec<u8>> = (0u8..=255).map(|b| vec![b]).collect();
                    for &p in &[2usize, 8, 16] {
                        assert_balanced("len_1_all_bytes", &keys, p, shard_for_key);
                    }
                    continue;
                }
                let digits = if n == 1_000 { 4 } else { 5 };
                let keys: Vec<Vec<u8>> = (0..n)
                    .map(|i| {
                        if len >= digits {
                            let prefix_len = len - digits;
                            let mut k = vec![b'k'; prefix_len];
                            if digits == 4 {
                                k.extend_from_slice(format!("{i:04}").as_bytes());
                            } else {
                                k.extend_from_slice(format!("{i:05}").as_bytes());
                            }
                            debug_assert_eq!(k.len(), len);
                            k
                        } else {
                            // Exact `len`-byte big-endian sequential counter (len in 2..=4).
                            let be = (i as u32).to_be_bytes();
                            be[(4 - len)..].to_vec()
                        }
                    })
                    .collect();
                let label = format!("seq_len_{len}");
                for &p in &[2usize, 8, 16] {
                    assert_balanced(&label, &keys, p, shard_for_key);
                }
            }
        }

        // 3. Engine::shard_idx agrees with shard_for_key, and shard_for_key is
        // uncorrelated with FNV-1a 64-bit (used by AofKeyGate's 64 stripes).
        let eng = Engine::new(EngineConfig {
            shards: 16,
            ..EngineConfig::default()
        });
        let mut joint = [[0usize; 64]; 16];
        for i in 0..10_000usize {
            let k = format!("session:{i:08}");
            let sid = eng.shard_idx(k.as_bytes());
            assert_eq!(sid, shard_for_key(k.as_bytes(), 15));
            let mut fnv: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in k.as_bytes() {
                fnv ^= u64::from(b);
                fnv = fnv.wrapping_mul(0x0000_0100_0000_01b3);
            }
            joint[sid][(fnv as usize) & 63] += 1;
        }
        let nonzero_cells = joint.iter().flatten().filter(|&&c| c > 0).count();
        assert!(
            nonzero_cells > 950,
            "shard_for_key and FNV-1a AOF stripe must be uncorrelated (got {nonzero_cells}/1024 non-zero cells)"
        );
    }

    #[test]
    fn legacy_shard_for_key_mutant_fails_on_8_16_24_byte_sequential_keys() {
        // Exact pre-fix hash from main (15964b7) without fmix64 finalizer.
        fn legacy_shard_for_key(key: &[u8], shard_mask: usize) -> usize {
            if shard_mask == 0 {
                return 0;
            }
            const K: u64 = 0x517c_c1b7_2722_0a95;
            let mut h = (key.len() as u64).wrapping_mul(K);
            let (chunks, rem) = key.as_chunks::<8>();
            for &chunk in chunks {
                h = (h.rotate_left(5) ^ u64::from_le_bytes(chunk)).wrapping_mul(K);
            }
            for &b in rem {
                h = (h.rotate_left(5) ^ u64::from(b)).wrapping_mul(K);
            }
            ((h ^ (h >> 32)) as usize) & shard_mask
        }

        let bound = max_shard_bound(1_000, 16);
        for make_key in [
            (|i: usize| format!("{i:08}").into_bytes()) as fn(usize) -> Vec<u8>,
            |i| format!("session:{i:08}").into_bytes(),
            |i| format!("key:{i:012}").into_bytes(),
            |i| format!("acct:0000:id:{i:011}").into_bytes(),
        ] {
            let mut legacy_counts = [0usize; 16];
            let mut new_counts = [0usize; 16];
            for i in 0..1_000usize {
                let k = make_key(i);
                legacy_counts[legacy_shard_for_key(&k, 15)] += 1;
                new_counts[shard_for_key(&k, 15)] += 1;
            }
            let legacy_max = *legacy_counts.iter().max().unwrap();
            let new_max = *new_counts.iter().max().unwrap();
            assert!(
                legacy_max > bound,
                "legacy mutant must fail balance bound {bound}, got max={legacy_max} ({legacy_counts:?})"
            );
            assert!(
                new_max <= bound,
                "new shard_for_key must pass balance bound {bound}, got max={new_max} ({new_counts:?})"
            );
        }
    }
}
