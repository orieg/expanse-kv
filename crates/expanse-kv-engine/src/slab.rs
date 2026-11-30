//! Sharded generational in-memory value slab with optimistic SeqLock inline
//! storage for small (`<= 64 B`) non-expiring strings and exact byte accounting
//! (`docs/PRD.md` §3.5).
//!
//! Handle layout (`u64`):
//! - **Inline tier** (`bit 63 == 1`): `(1 << 63) | (gen_u31 << 32) | idx_u32`
//!   Stored directly inside fixed-size `OnceLock`-backed pages of 4,096
//!   `InlineSlot`s (`80 B` each, zero `Vec<u8>` heap indirection, zero
//!   `RwLock` or atomic RMWs on `GET`).
//! - **Overflow tier** (`bit 63 == 0`): `(shard_u9 << 54) | (gen_u22 << 32) | idx_u32`
//!   Stored in 512 cache-line-padded `RwLock` shards for values `> 64 B`,
//!   expiring strings, and Hash/ZSet/Bitmap headers.
//!
//! Zero `unsafe`.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Mutex, OnceLock, RwLock};

/// Maximum byte length stored in the optimistic SeqLock inline tier.
pub const INLINE_MAX_LEN: usize = 64;

const INLINE_TAG: u64 = 1u64 << 63;
const INLINE_GEN_MASK: u32 = 0x7FFF_FFFF;

const PAGE_SHIFT: usize = 12;
const PAGE_SIZE: usize = 1 << PAGE_SHIFT; // 4,096 slots/page (~320 KiB/page)
const PAGE_MASK: usize = PAGE_SIZE - 1;
const MAX_PAGES: usize = 16_384; // Up to 67,108,864 inline keys
const INLINE_ALLOC_SHARDS: usize = 16;
const WRITE_STRIPES: usize = 256;
const INLINE_LEN_EMPTY: u64 = 0xFF;

const OVERFLOW_SHARDS: usize = 512;
const OVERFLOW_GEN_MASK: u32 = 0x003F_FFFF;

/// Logical Redis key type stored at `[PREFIX_STRING][key]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    /// Redis String (`GET`, `SET`, `INCR`, ...).
    String,
    /// Redis Hash (`HSET`, `HGET`, `HSCAN`, ...).
    Hash,
    /// Redis Sorted Set (`ZADD`, `ZRANGE`, ...).
    ZSet,
    /// Sparse Bitmap (`SETBIT`, `GETBIT`, `BITCOUNT`).
    Bitmap,
}

impl KeyType {
    /// Returns the Redis `TYPE` command string name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Hash => "hash",
            Self::ZSet => "zset",
            Self::Bitmap => "string",
        }
    }
}

/// Payload stored inside a [`ValueSlab`] slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotPayload {
    /// String value bytes (also used for Hash field values).
    Bytes(Vec<u8>),
    /// Logical Hash header tracking field count.
    HashHeader {
        /// Number of fields currently stored in this Hash.
        len: u64,
    },
    /// Logical Sorted Set header tracking member count.
    ZSetHeader {
        /// Number of members currently stored in this Sorted Set.
        len: u64,
    },
    /// Logical Sparse Bitmap header referencing a namespace ID in the shared `SyncExpanseSet`.
    BitmapHeader {
        /// Unique 32-bit namespace ID packed into high 32 bits of `SyncExpanseSet` keys.
        id: u32,
        /// Number of set bits currently stored in this bitmap.
        bit_count: u64,
    },
}

impl SlotPayload {
    /// Returns the logical [`KeyType`] for top-level key headers.
    #[must_use]
    pub const fn key_type(&self) -> KeyType {
        match self {
            Self::Bytes(_) => KeyType::String,
            Self::HashHeader { .. } => KeyType::Hash,
            Self::ZSetHeader { .. } => KeyType::ZSet,
            Self::BitmapHeader { .. } => KeyType::Bitmap,
        }
    }

    /// Approximate heap footprint of this payload in bytes.
    #[must_use]
    pub fn byte_size(&self) -> usize {
        let base = core::mem::size_of::<SlotEntry>();
        match self {
            Self::Bytes(v) => base + v.len(),
            Self::HashHeader { .. } | Self::ZSetHeader { .. } | Self::BitmapHeader { .. } => base,
        }
    }
}

/// Stored metadata + payload for one live entry in [`ValueSlab`].
#[derive(Debug, Clone)]
pub struct SlotEntry {
    /// 24-bit approximate LRU clock (seconds modulo `2^24`).
    pub lru24: u32,
    /// Optional absolute expiration timestamp in Unix milliseconds.
    pub expiry_ms: Option<u64>,
    /// Value payload or collection header.
    pub payload: SlotPayload,
}

// ---------------------------------------------------------------------------
// Optimistic-read SeqLock inline tier (<= 64 B non-expiring strings)
// ---------------------------------------------------------------------------

struct InlineSlot {
    /// Even = stable; odd = writer active.
    seq: AtomicU64,
    /// `(gen_u31 << 32) | (lru24 << 8) | len_u8` (`len_u8 == 0xFF` means free).
    meta: AtomicU64,
    /// Inline 64-byte string payload stored as 8 little-endian `u64` words.
    data: [AtomicU64; 8],
}

impl InlineSlot {
    fn new_empty() -> Self {
        Self {
            seq: AtomicU64::new(0),
            meta: AtomicU64::new(INLINE_LEN_EMPTY),
            data: [
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
            ],
        }
    }

    #[inline]
    fn pack_meta(gen_id: u32, lru24: u32, len: usize) -> u64 {
        (u64::from(gen_id & INLINE_GEN_MASK) << 32)
            | (u64::from(lru24 & 0x00FF_FFFF) << 8)
            | (len as u64 & 0xFF)
    }

    #[inline]
    fn write_bytes_relaxed(&self, bytes: &[u8]) {
        let (chunks, rem) = bytes.as_chunks::<8>();
        for (dst, &chunk) in self.data.iter().zip(chunks) {
            dst.store(u64::from_ne_bytes(chunk), Ordering::Relaxed);
        }
        if !rem.is_empty() {
            let mut chunk = [0u8; 8];
            chunk[..rem.len()].copy_from_slice(rem);
            self.data[chunks.len()].store(u64::from_ne_bytes(chunk), Ordering::Relaxed);
        }
    }

    #[inline]
    fn read_bytes_relaxed(&self, len: usize, out: &mut [u8; INLINE_MAX_LEN]) {
        let words = len.div_ceil(8);
        for (w, src) in self.data.iter().take(words).enumerate() {
            let word = src.load(Ordering::Relaxed).to_ne_bytes();
            let off = w << 3;
            out[off..off + 8].copy_from_slice(&word);
        }
    }
}

struct InlineAllocState {
    free_list: Vec<u32>,
    next_page: usize,
    next_offset: usize,
}

#[repr(align(64))]
struct InlineAllocShard {
    inner: Mutex<InlineAllocState>,
}

#[repr(align(64))]
struct WriteStripe {
    lock: Mutex<()>,
}

struct InlineTier {
    pages: Box<[OnceLock<Box<[InlineSlot]>>]>,
    allocs: Box<[InlineAllocShard]>,
    write_stripes: Box<[WriteStripe]>,
    next_alloc: AtomicUsize,
}

impl InlineTier {
    fn new() -> Self {
        let mut pages = Vec::with_capacity(MAX_PAGES);
        for _ in 0..MAX_PAGES {
            pages.push(OnceLock::new());
        }
        let mut allocs = Vec::with_capacity(INLINE_ALLOC_SHARDS);
        for s in 0..INLINE_ALLOC_SHARDS {
            allocs.push(InlineAllocShard {
                inner: Mutex::new(InlineAllocState {
                    free_list: Vec::new(),
                    next_page: s,
                    next_offset: PAGE_SIZE,
                }),
            });
        }
        let mut write_stripes = Vec::with_capacity(WRITE_STRIPES);
        for _ in 0..WRITE_STRIPES {
            write_stripes.push(WriteStripe {
                lock: Mutex::new(()),
            });
        }
        Self {
            pages: pages.into_boxed_slice(),
            allocs: allocs.into_boxed_slice(),
            write_stripes: write_stripes.into_boxed_slice(),
            next_alloc: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn pack_handle(gen_id: u32, idx: u32) -> u64 {
        INLINE_TAG | (u64::from(gen_id & INLINE_GEN_MASK) << 32) | u64::from(idx)
    }

    #[inline]
    fn unpack_handle(handle: u64) -> (u32, usize) {
        let gen_id = ((handle >> 32) as u32) & INLINE_GEN_MASK;
        let idx = (handle & 0xFFFF_FFFF) as usize;
        (gen_id, idx)
    }

    #[inline]
    fn next_gen(cur: u32) -> u32 {
        let next = cur.wrapping_add(1) & INLINE_GEN_MASK;
        if next == 0 { 1 } else { next }
    }

    #[inline]
    fn get_slot(&self, idx: usize) -> Option<&InlineSlot> {
        let page_idx = idx >> PAGE_SHIFT;
        let page = self.pages.get(page_idx)?.get()?;
        page.get(idx & PAGE_MASK)
    }

    fn alloc_page(lock: &OnceLock<Box<[InlineSlot]>>) {
        lock.get_or_init(|| {
            let mut v = Vec::with_capacity(PAGE_SIZE);
            for _ in 0..PAGE_SIZE {
                v.push(InlineSlot::new_empty());
            }
            v.into_boxed_slice()
        });
    }

    fn insert(&self, alloc_hint: usize, lru24: u32, value: &[u8]) -> u64 {
        debug_assert!(value.len() <= INLINE_MAX_LEN);
        let shard_idx = alloc_hint & (INLINE_ALLOC_SHARDS - 1);
        let mut guard = self.allocs[shard_idx]
            .inner
            .lock()
            .expect("inline alloc lock poisoned");

        let idx = if let Some(reused) = guard.free_list.pop() {
            reused as usize
        } else {
            if guard.next_offset >= PAGE_SIZE {
                let page_idx = guard.next_page;
                assert!(page_idx < MAX_PAGES, "inline slab page capacity exceeded");
                Self::alloc_page(&self.pages[page_idx]);
                guard.next_page += INLINE_ALLOC_SHARDS;
                guard.next_offset = 0;
            }
            let page_idx = guard.next_page - INLINE_ALLOC_SHARDS;
            let slot_idx = (page_idx << PAGE_SHIFT) | guard.next_offset;
            guard.next_offset += 1;
            slot_idx
        };
        drop(guard);

        let _stripe = self.write_stripes[idx & (WRITE_STRIPES - 1)]
            .lock
            .lock()
            .expect("inline write stripe poisoned");
        let slot = self.get_slot(idx).expect("allocated inline slot exists");
        let prev_gen = (slot.meta.load(Ordering::Relaxed) >> 32) as u32;
        let new_gen = Self::next_gen(prev_gen);

        let seq = slot.seq.load(Ordering::Relaxed);
        slot.seq.store(seq.wrapping_add(1), Ordering::Release);
        fence(Ordering::Release);
        slot.write_bytes_relaxed(value);
        slot.meta.store(
            InlineSlot::pack_meta(new_gen, lru24, value.len()),
            Ordering::Relaxed,
        );
        slot.seq.store(seq.wrapping_add(2), Ordering::Release);

        Self::pack_handle(new_gen, u32::try_from(idx).expect("slot idx fits in u32"))
    }

    #[inline]
    fn read_bytes(&self, handle: u64, out: &mut [u8; INLINE_MAX_LEN]) -> Option<(usize, u32)> {
        let (gen_id, idx) = Self::unpack_handle(handle);
        let slot = self.get_slot(idx)?;
        loop {
            let s1 = slot.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let meta = slot.meta.load(Ordering::Relaxed);
            let len = (meta & 0xFF) as usize;
            let slot_gen = (meta >> 32) as u32;
            let lru24 = ((meta >> 8) & 0x00FF_FFFF) as u32;
            if len > INLINE_MAX_LEN || slot_gen != gen_id {
                fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == s1 {
                    return None;
                }
                continue;
            }
            slot.read_bytes_relaxed(len, out);
            fence(Ordering::Acquire);
            if slot.seq.load(Ordering::Relaxed) == s1 {
                return Some((len, lru24));
            }
        }
    }

    #[inline]
    fn touch_lru(&self, handle: u64, now_lru24: u32) {
        let (gen_id, idx) = Self::unpack_handle(handle);
        let Some(slot) = self.get_slot(idx) else {
            return;
        };
        let meta = slot.meta.load(Ordering::Relaxed);
        let len = (meta & 0xFF) as usize;
        let slot_gen = (meta >> 32) as u32;
        let cur_lru = ((meta >> 8) & 0x00FF_FFFF) as u32;
        if len > INLINE_MAX_LEN || slot_gen != gen_id || cur_lru == now_lru24 {
            return;
        }
        let updated = InlineSlot::pack_meta(gen_id, now_lru24, len);
        let _cas = slot
            .meta
            .compare_exchange(meta, updated, Ordering::Relaxed, Ordering::Relaxed);
    }

    #[inline]
    fn read_version(&self, handle: u64) -> Option<(u32, u64)> {
        let (gen_id, idx) = Self::unpack_handle(handle);
        let slot = self.get_slot(idx)?;
        loop {
            let seq1 = slot.seq.load(Ordering::Acquire);
            if seq1 & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let meta = slot.meta.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            let seq2 = slot.seq.load(Ordering::Relaxed);
            if seq1 != seq2 {
                continue;
            }
            let len = (meta & 0xFF) as usize;
            let slot_gen = (meta >> 32) as u32;
            if len > INLINE_MAX_LEN || slot_gen != gen_id {
                return None;
            }
            let lru24 = ((meta >> 8) & 0x00FF_FFFF) as u32;
            return Some((lru24, seq1));
        }
    }

    #[inline]
    fn update_bytes(&self, handle: u64, value: &[u8]) -> Option<(usize, usize)> {
        if value.len() > INLINE_MAX_LEN {
            return None;
        }
        let (gen_id, idx) = Self::unpack_handle(handle);
        let slot = self.get_slot(idx)?;
        let _stripe = self.write_stripes[idx & (WRITE_STRIPES - 1)]
            .lock
            .lock()
            .expect("inline write stripe poisoned");
        let meta = slot.meta.load(Ordering::Relaxed);
        let old_len = (meta & 0xFF) as usize;
        let slot_gen = (meta >> 32) as u32;
        if old_len > INLINE_MAX_LEN || slot_gen != gen_id {
            return None;
        }
        let lru24 = ((meta >> 8) & 0x00FF_FFFF) as u32;
        let seq = slot.seq.load(Ordering::Relaxed);
        slot.seq.store(seq.wrapping_add(1), Ordering::Release);
        fence(Ordering::Release);
        slot.write_bytes_relaxed(value);
        slot.meta.store(
            InlineSlot::pack_meta(gen_id, lru24, value.len()),
            Ordering::Relaxed,
        );
        slot.seq.store(seq.wrapping_add(2), Ordering::Release);
        Some((old_len, value.len()))
    }

    fn remove(&self, handle: u64) -> Option<SlotEntry> {
        let (gen_id, idx) = Self::unpack_handle(handle);
        let slot = self.get_slot(idx)?;
        let _stripe = self.write_stripes[idx & (WRITE_STRIPES - 1)]
            .lock
            .lock()
            .expect("inline write stripe poisoned");
        let meta = slot.meta.load(Ordering::Relaxed);
        let len = (meta & 0xFF) as usize;
        let slot_gen = (meta >> 32) as u32;
        if len > INLINE_MAX_LEN || slot_gen != gen_id {
            return None;
        }
        let lru24 = ((meta >> 8) & 0x00FF_FFFF) as u32;
        let mut buf = [0u8; INLINE_MAX_LEN];
        slot.read_bytes_relaxed(len, &mut buf);

        let new_gen = Self::next_gen(slot_gen);
        let seq = slot.seq.load(Ordering::Relaxed);
        slot.seq.store(seq.wrapping_add(1), Ordering::Release);
        fence(Ordering::Release);
        slot.meta.store(
            (u64::from(new_gen) << 32) | INLINE_LEN_EMPTY,
            Ordering::Relaxed,
        );
        slot.seq.store(seq.wrapping_add(2), Ordering::Release);
        drop(_stripe);

        let alloc_shard = (idx >> PAGE_SHIFT) & (INLINE_ALLOC_SHARDS - 1);
        let mut guard = self.allocs[alloc_shard]
            .inner
            .lock()
            .expect("inline alloc lock poisoned");
        guard.free_list.push(idx as u32);
        drop(guard);

        Some(SlotEntry {
            lru24,
            expiry_ms: None,
            payload: SlotPayload::Bytes(buf[..len].to_vec()),
        })
    }

    fn clear(&self) {
        for alloc in &self.allocs {
            let mut guard = alloc.inner.lock().expect("inline alloc lock poisoned");
            guard.free_list.clear();
            let mut p = guard.next_page;
            while p >= INLINE_ALLOC_SHARDS {
                p -= INLINE_ALLOC_SHARDS;
                if let Some(page) = self.pages[p].get() {
                    let base_idx = p << PAGE_SHIFT;
                    for (off, slot) in page.iter().enumerate() {
                        let idx = base_idx | off;
                        let _stripe = self.write_stripes[idx & (WRITE_STRIPES - 1)]
                            .lock
                            .lock()
                            .expect("inline write stripe poisoned");
                        let meta = slot.meta.load(Ordering::Relaxed);
                        let g = Self::next_gen((meta >> 32) as u32);
                        let seq = slot.seq.load(Ordering::Relaxed);
                        slot.seq.store(seq.wrapping_add(1), Ordering::Release);
                        fence(Ordering::Release);
                        slot.meta
                            .store((u64::from(g) << 32) | INLINE_LEN_EMPTY, Ordering::Relaxed);
                        slot.seq.store(seq.wrapping_add(2), Ordering::Release);
                    }
                }
            }
            guard.next_page = p;
            guard.next_offset = PAGE_SIZE;
        }
    }
}

// ---------------------------------------------------------------------------
// Overflow RwLock slab (> 64 B strings, expiring keys, Hash/ZSet/Bitmap)
// ---------------------------------------------------------------------------

struct SlabSlot {
    generation: u32,
    version: u32,
    entry: Option<SlotEntry>,
}

struct SlabInner {
    slots: Vec<SlabSlot>,
    free_list: Vec<u32>,
}

#[repr(align(64))]
struct SlabShard {
    inner: RwLock<SlabInner>,
}

impl SlabShard {
    fn new() -> Self {
        Self {
            inner: RwLock::new(SlabInner {
                slots: Vec::new(),
                free_list: Vec::new(),
            }),
        }
    }
}

/// Thread-safe generational in-memory value slab with optimistic SeqLock inline
/// storage for small (`<= 64 B`) non-expiring strings and atomic live-byte tracking.
pub struct ValueSlab {
    inline: InlineTier,
    shards: Box<[SlabShard]>,
    next_shard: AtomicUsize,
    live_bytes: AtomicUsize,
}

impl Default for ValueSlab {
    fn default() -> Self {
        Self::new()
    }
}

impl ValueSlab {
    /// Creates an empty value slab.
    #[must_use]
    pub fn new() -> Self {
        let mut shards = Vec::with_capacity(OVERFLOW_SHARDS);
        for _ in 0..OVERFLOW_SHARDS {
            shards.push(SlabShard::new());
        }
        Self {
            inline: InlineTier::new(),
            shards: shards.into_boxed_slice(),
            next_shard: AtomicUsize::new(0),
            live_bytes: AtomicUsize::new(0),
        }
    }

    /// Returns `true` if `handle` points into the optimistic SeqLock inline tier.
    #[inline]
    #[must_use]
    pub const fn is_inline(handle: u64) -> bool {
        (handle & INLINE_TAG) != 0
    }

    #[inline]
    fn pack_overflow_handle(shard: usize, generation: u32, idx: u32) -> u64 {
        ((shard as u64) << 54) | (u64::from(generation & OVERFLOW_GEN_MASK) << 32) | u64::from(idx)
    }

    #[inline]
    fn unpack_overflow_handle(handle: u64) -> (usize, u32, usize) {
        let shard = ((handle >> 54) as usize) & (OVERFLOW_SHARDS - 1);
        let gen_id = ((handle >> 32) as u32) & OVERFLOW_GEN_MASK;
        let idx = (handle & 0xFFFF_FFFF) as usize;
        (shard, gen_id, idx)
    }

    /// Advances an overflow slot's 22-bit generation without wrapping. Once a
    /// slot reaches [`OVERFLOW_GEN_MASK`] it is permanently retired (never
    /// pushed back to `free_list`), preventing ABA handle aliasing.
    #[inline]
    fn next_overflow_generation(cur: u32) -> Option<u32> {
        let next = cur.saturating_add(1);
        if next >= OVERFLOW_GEN_MASK {
            None
        } else {
            Some(next)
        }
    }

    /// Updates the 24-bit LRU timestamp of `handle` when its stored timestamp
    /// differs from `now_lru24`.
    #[inline]
    pub fn touch_lru(&self, handle: u64, now_lru24: u32) {
        if Self::is_inline(handle) {
            self.inline.touch_lru(handle, now_lru24);
            return;
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let needs_update = {
            let guard = self.shards[shard_idx]
                .inner
                .read()
                .expect("value slab lock poisoned");
            guard
                .slots
                .get(idx)
                .filter(|s| s.generation == gen_id)
                .and_then(|s| s.entry.as_ref())
                .is_some_and(|e| e.lru24 != now_lru24)
        };
        if !needs_update {
            return;
        }
        let mut guard = self.shards[shard_idx]
            .inner
            .write()
            .expect("value slab lock poisoned");
        if let Some(slot) = guard.slots.get_mut(idx)
            && slot.generation == gen_id
            && let Some(ref mut entry) = slot.entry
        {
            entry.lru24 = now_lru24;
        }
    }

    /// Inserts a non-expiring `<= 64 B` string directly into the inline SeqLock
    /// tier without allocating a `Vec<u8>`.
    #[inline]
    pub fn insert_inline_string(&self, alloc_hint: usize, lru24: u32, value: &[u8]) -> u64 {
        debug_assert!(value.len() <= INLINE_MAX_LEN);
        let handle = self.inline.insert(alloc_hint, lru24, value);
        self.live_bytes
            .fetch_add(core::mem::size_of::<InlineSlot>(), Ordering::Relaxed);
        handle
    }

    /// Optimistic SeqLock read of an inline string (`handle & INLINE_TAG != 0`)
    /// directly into a RESP2/RESP3 bulk string (`$<len>\r\n<bytes>\r\n`) in `out`,
    /// avoiding intermediate stack buffer zeroing and double copies.
    #[inline]
    pub fn read_inline_string_resp(&self, handle: u64, out: &mut Vec<u8>) -> Option<()> {
        let (gen_id, idx) = InlineTier::unpack_handle(handle);
        let slot = self.inline.get_slot(idx)?;
        let start_len = out.len();
        loop {
            let s1 = slot.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let meta = slot.meta.load(Ordering::Relaxed);
            let len = (meta & 0xFF) as usize;
            let slot_gen = (meta >> 32) as u32;
            if len > INLINE_MAX_LEN || slot_gen != gen_id {
                fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == s1 {
                    return None;
                }
                continue;
            }
            out.truncate(start_len);
            out.reserve(len + 7);
            if len == 64 {
                out.extend_from_slice(b"$64\r\n");
                for src in &slot.data {
                    let word = src.load(Ordering::Relaxed).to_ne_bytes();
                    out.extend_from_slice(&word);
                }
            } else {
                if len < 10 {
                    out.extend_from_slice(&[b'$', b'0' + len as u8, b'\r', b'\n']);
                } else {
                    out.extend_from_slice(&[
                        b'$',
                        b'0' + (len / 10) as u8,
                        b'0' + (len % 10) as u8,
                        b'\r',
                        b'\n',
                    ]);
                }
                let full_words = len >> 3;
                for src in slot.data.iter().take(full_words) {
                    let word = src.load(Ordering::Relaxed).to_ne_bytes();
                    out.extend_from_slice(&word);
                }
                let rem = len & 7;
                if rem > 0 {
                    let word = slot.data[full_words].load(Ordering::Relaxed).to_ne_bytes();
                    out.extend_from_slice(&word[..rem]);
                }
            }
            out.extend_from_slice(b"\r\n");
            fence(Ordering::Acquire);
            if slot.seq.load(Ordering::Relaxed) == s1 {
                return Some(());
            }
        }
    }

    /// Optimistic SeqLock read of an inline string (`handle & INLINE_TAG != 0`)
    /// into `out`, returning `Some(len)` or `None` if stale/freed.
    #[inline]
    pub fn read_inline_string(&self, handle: u64, out: &mut [u8; INLINE_MAX_LEN]) -> Option<usize> {
        self.inline.read_bytes(handle, out).map(|(len, _)| len)
    }

    /// In-place SeqLock overwrite of an inline string (`<= 64 B`), returning
    /// `true` if updated in-place.
    #[inline]
    pub fn update_inline_string(&self, handle: u64, value: &[u8]) -> bool {
        self.inline.update_bytes(handle, value).is_some()
    }

    /// Inserts `entry` into the slab and returns its 64-bit generational handle.
    pub fn insert(&self, entry: SlotEntry) -> u64 {
        if entry.expiry_ms.is_none()
            && let SlotPayload::Bytes(ref v) = entry.payload
            && v.len() <= INLINE_MAX_LEN
        {
            let hint = self.inline.next_alloc.fetch_add(1, Ordering::Relaxed);
            return self.insert_inline_string(hint, entry.lru24, v);
        }

        let bytes = entry.payload.byte_size();
        let shard_idx = self.next_shard.fetch_add(1, Ordering::Relaxed) & (OVERFLOW_SHARDS - 1);
        let mut guard = self.shards[shard_idx]
            .inner
            .write()
            .expect("value slab lock poisoned");
        let handle = if let Some(idx) = guard.free_list.pop() {
            let slot = &mut guard.slots[idx as usize];
            let next_gen = Self::next_overflow_generation(slot.generation)
                .expect("retired slot must not be in free_list");
            slot.generation = next_gen;
            slot.version = 0;
            slot.entry = Some(entry);
            Self::pack_overflow_handle(shard_idx, slot.generation, idx)
        } else {
            let idx = u32::try_from(guard.slots.len()).expect("slab index fits in u32");
            guard.slots.push(SlabSlot {
                generation: 1,
                version: 0,
                entry: Some(entry),
            });
            Self::pack_overflow_handle(shard_idx, 1, idx)
        };
        drop(guard);
        self.live_bytes.fetch_add(bytes, Ordering::Relaxed);
        handle
    }

    /// Clones the live [`SlotEntry`] for `handle`, or returns `None` if stale/freed.
    #[must_use]
    pub fn get(&self, handle: u64) -> Option<SlotEntry> {
        if Self::is_inline(handle) {
            let mut buf = [0u8; INLINE_MAX_LEN];
            let (len, lru24) = self.inline.read_bytes(handle, &mut buf)?;
            return Some(SlotEntry {
                lru24,
                expiry_ms: None,
                payload: SlotPayload::Bytes(buf[..len].to_vec()),
            });
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let guard = self.shards[shard_idx]
            .inner
            .read()
            .expect("value slab lock poisoned");
        let slot = guard.slots.get(idx)?;
        if slot.generation != gen_id {
            return None;
        }
        slot.entry.clone()
    }

    /// Returns `(lru24, version)` for a live `handle` without cloning the
    /// payload, or `None` if the handle is stale/freed.
    ///
    /// `version` changes on every in-place mutation (inline SeqLock overwrite
    /// or overflow `update_entry`), enabling stale-pick detection for
    /// concurrent eviction.
    #[inline]
    #[must_use]
    pub fn entry_version(&self, handle: u64) -> Option<(u32, u64)> {
        if Self::is_inline(handle) {
            return self.inline.read_version(handle);
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let guard = self.shards[shard_idx]
            .inner
            .read()
            .expect("value slab lock poisoned");
        let slot = guard.slots.get(idx)?;
        if slot.generation != gen_id {
            return None;
        }
        let entry = slot.entry.as_ref()?;
        Some((entry.lru24, u64::from(slot.version)))
    }

    /// Runs `f` with a shared reference to the live [`SlotEntry`], returning `None` if stale.
    #[inline]
    pub fn with_entry<R>(&self, handle: u64, f: impl FnOnce(&SlotEntry) -> R) -> Option<R> {
        if Self::is_inline(handle) {
            let entry = self.get(handle)?;
            return Some(f(&entry));
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let guard = self.shards[shard_idx]
            .inner
            .read()
            .expect("value slab lock poisoned");
        let slot = guard.slots.get(idx)?;
        if slot.generation != gen_id {
            return None;
        }
        slot.entry.as_ref().map(f)
    }

    /// Runs `f` with a mutable reference to the live [`SlotEntry`], updating `live_bytes`.
    ///
    /// For inline handles, returns `None` if `f` mutates the entry into a form
    /// that no longer fits in the inline tier (length `> 64 B` or non-`None` expiry).
    pub fn update_entry<R>(&self, handle: u64, f: impl FnOnce(&mut SlotEntry) -> R) -> Option<R> {
        if Self::is_inline(handle) {
            let mut entry = self.get(handle)?;
            let res = f(&mut entry);
            if entry.expiry_ms.is_none()
                && let SlotPayload::Bytes(ref v) = entry.payload
                && v.len() <= INLINE_MAX_LEN
                && self.inline.update_bytes(handle, v).is_some()
            {
                return Some(res);
            }
            return None;
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let mut guard = self.shards[shard_idx]
            .inner
            .write()
            .expect("value slab lock poisoned");
        let slot = guard.slots.get_mut(idx)?;
        if slot.generation != gen_id {
            return None;
        }
        let entry = slot.entry.as_mut()?;
        let before = entry.payload.byte_size();
        let res = f(entry);
        let after = entry.payload.byte_size();
        slot.version = slot.version.wrapping_add(1);
        drop(guard);
        if after >= before {
            self.live_bytes.fetch_add(after - before, Ordering::Relaxed);
        } else {
            self.live_bytes.fetch_sub(before - after, Ordering::Relaxed);
        }
        Some(res)
    }

    /// Removes and returns the [`SlotEntry`] for `handle`, returning `None` if already freed.
    pub fn remove(&self, handle: u64) -> Option<SlotEntry> {
        if Self::is_inline(handle) {
            let old = self.inline.remove(handle)?;
            self.live_bytes
                .fetch_sub(core::mem::size_of::<InlineSlot>(), Ordering::Relaxed);
            return Some(old);
        }
        let (shard_idx, gen_id, idx) = Self::unpack_overflow_handle(handle);
        let mut guard = self.shards[shard_idx]
            .inner
            .write()
            .expect("value slab lock poisoned");
        let slot = guard.slots.get_mut(idx)?;
        if slot.generation != gen_id {
            return None;
        }
        let old = slot.entry.take()?;
        let bytes = old.payload.byte_size();
        if let Some(next_gen) = Self::next_overflow_generation(slot.generation) {
            slot.generation = next_gen;
            if next_gen + 1 < OVERFLOW_GEN_MASK {
                guard.free_list.push(idx as u32);
            }
        } else {
            slot.generation = OVERFLOW_GEN_MASK;
        }
        drop(guard);
        self.live_bytes.fetch_sub(bytes, Ordering::Relaxed);
        Some(old)
    }

    /// Removes all entries from all shards while preserving slot generations
    /// so pre-clear handles can never alias post-clear entries.
    pub fn clear(&self) {
        self.inline.clear();
        for shard in &self.shards {
            let mut guard = shard.inner.write().expect("value slab lock poisoned");
            guard.free_list.clear();
            let len = guard.slots.len();
            for idx in 0..len {
                let slot = &mut guard.slots[idx];
                slot.entry = None;
                if let Some(next_gen) = Self::next_overflow_generation(slot.generation) {
                    slot.generation = next_gen;
                    if next_gen + 1 < OVERFLOW_GEN_MASK {
                        guard.free_list.push(idx as u32);
                    }
                } else {
                    slot.generation = OVERFLOW_GEN_MASK;
                }
            }
        }
        self.live_bytes.store(0, Ordering::Relaxed);
    }

    /// Approximate live bytes currently stored in the slab.
    #[must_use]
    pub fn live_bytes(&self) -> usize {
        self.live_bytes.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_slab_retires_slot_at_max_generation_without_aba_wrap() {
        let slab = ValueSlab::new();
        let h1 = slab.insert(SlotEntry {
            lru24: 1,
            expiry_ms: None,
            payload: SlotPayload::Bytes(vec![b'A'; 128]),
        });
        let (shard_idx, gen1, idx1) = ValueSlab::unpack_overflow_handle(h1);
        assert_eq!(gen1, 1);

        // Fast-forward the slot's generation to the penultimate value before
        // OVERFLOW_GEN_MASK so the next remove retires the slot instead of
        // wrapping back to generation 1.
        {
            let mut guard = slab.shards[shard_idx].inner.write().unwrap();
            guard.slots[idx1].generation = OVERFLOW_GEN_MASK - 1;
        }
        let near_max_handle =
            ValueSlab::pack_overflow_handle(shard_idx, OVERFLOW_GEN_MASK - 1, idx1 as u32);
        assert!(slab.remove(near_max_handle).is_some());

        // Slot must be retired (not returned to free_list), so stale `h1`
        // (gen=1) and `near_max_handle` never alias any future allocation.
        {
            let guard = slab.shards[shard_idx].inner.read().unwrap();
            assert!(
                !guard.free_list.contains(&(idx1 as u32)),
                "slot at OVERFLOW_GEN_MASK must be retired, not pushed back to free_list"
            );
            assert_eq!(guard.slots[idx1].generation, OVERFLOW_GEN_MASK);
        }
        assert!(slab.get(h1).is_none());
        assert!(slab.get(near_max_handle).is_none());
    }
}
