//! `allkeys-lru`: approximate LRU over every key, using the slab's 24-bit LRU
//! clock, a per-shard rotating key bookmark and a bounded candidate pool.

use super::{Popped, ShardView, VictimSelector};
use crate::cursor::scan_prefix_batch;
use crate::engine::EvictionCandidate;
use crate::slab::ValueSlab;
use expanse_kv_core::key::{PREFIX_STRING, decode_string_key, encode_string_key};

/// Maximum number of candidate keys retained per shard, and the number of
/// keys the bookmark advances per selection.
pub(crate) const LRU_POOL_CAP: usize = 16;

/// Per-shard rotating key bookmark and bounded candidate pool.
#[derive(Default)]
pub(crate) struct LruState {
    /// Encoded string key bookmark where the next scan resumes.
    cursor: Option<Vec<u8>>,
    /// Candidate `(lru24, raw_key)` pairs sorted ascending by `lru24` (oldest first).
    pool: Vec<(u32, Vec<u8>)>,
}

impl LruState {
    /// Clears the bookmark and the pool.
    pub(super) fn reset(&mut self) {
        self.cursor = None;
        self.pool.clear();
    }
}

/// A victim chosen from the pool, with the identity observed when it was chosen.
struct Picked {
    key: Vec<u8>,
    handle: u64,
    lru24: u32,
    version: u64,
}

/// Selects the oldest `lru24` among the pool and the next bookmark window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct AllKeysLru;

impl AllKeysLru {
    /// Advances the shard's bookmark by up to [`LRU_POOL_CAP`] keys (wrapping
    /// at the tail), merges them into the pool, and pops the entry with the
    /// oldest `lru24`. Shared-prefix keyspaces (e.g. `user:%05d`) are swept
    /// uniformly without starving suffixes.
    fn pick(view: &ShardView<'_>) -> Option<Picked> {
        let mut guard = view.state.lock().expect("eviction state lock poisoned");
        let state = &mut guard.lru;
        let mut sample = scan_prefix_batch(
            view.data,
            &[PREFIX_STRING],
            state.cursor.as_deref(),
            LRU_POOL_CAP,
        );
        let wrapped = sample.len() < LRU_POOL_CAP;
        if wrapped {
            let wrap = scan_prefix_batch(
                view.data,
                &[PREFIX_STRING],
                None,
                LRU_POOL_CAP - sample.len(),
            );
            sample.extend(wrap);
        }
        if sample.is_empty() {
            state.reset();
            return None;
        }
        state.cursor = if wrapped && sample.len() < LRU_POOL_CAP {
            None
        } else {
            sample.last().map(|(ek, _)| ek.clone())
        };

        // Refresh existing pool entries against live slab timestamps and prune
        // keys that were already deleted.
        let mut kbuf = Vec::new();
        let reader = view.data.reader();
        let mut refreshed: Vec<(u32, Vec<u8>, u64, u64)> =
            Vec::with_capacity(state.pool.len() + sample.len());
        for (_, raw_key) in state.pool.drain(..) {
            encode_string_key(&raw_key, &mut kbuf);
            if let Some(handle) = reader.get(&kbuf)
                && let Some((lru, ver)) = view.slab.entry_version(handle)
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
            let Some((lru, ver)) = view.slab.entry_version(handle) else {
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
        let (lru24, key, handle, version) = refreshed.remove(0);
        state.pool = refreshed.into_iter().map(|(l, k, _, _)| (l, k)).collect();
        Some(Picked {
            key,
            handle,
            lru24,
            version,
        })
    }
}

impl VictimSelector for AllKeysLru {
    #[inline]
    fn evicts(&self) -> bool {
        true
    }

    #[inline]
    fn tracks_lru(&self) -> bool {
        true
    }

    fn peek(&self, view: &ShardView<'_>) -> Option<EvictionCandidate> {
        Self::pick(view).map(|p| EvictionCandidate::Lru {
            key: p.key,
            handle: p.handle,
            lru24: p.lru24,
            version: p.version,
        })
    }

    fn pop<F: FnOnce(&[u8])>(&self, view: &ShardView<'_>, on_victim: F) -> Popped {
        match Self::pick(view) {
            Some(p) => {
                on_victim(&p.key);
                Popped::Victim
            }
            None => Popped::Exhausted,
        }
    }
}

/// Whether the live entry is the same slab handle with the same LRU clock and
/// in-place version observed at peek time.
#[inline]
pub(super) fn unchanged(
    handle: u64,
    lru24: u32,
    version: u64,
    cur_handle: u64,
    slab: &ValueSlab,
) -> bool {
    cur_handle == handle && slab.entry_version(cur_handle) == Some((lru24, version))
}
