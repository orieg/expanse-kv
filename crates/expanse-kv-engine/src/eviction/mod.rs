//! Eviction victim selection (`docs/PRD.md` §3.5).
//!
//! The engine owns memory accounting, the decision to evict, shard locking and
//! the delete itself. This module owns only *which key is the next victim* in
//! one shard. Each policy lives in its own module and implements
//! [`VictimSelector`]; [`Selector::for_policy`] is the one place that maps a
//! configured [`EvictionPolicy`] to its implementation.
//!
//! Dispatch is a closed `enum` with `#[inline]` forwarding, so the selected
//! policy is a `match` on a `Copy` value, never a virtual call.
//!
//! Adding a policy: add a module with a type implementing [`VictimSelector`],
//! a [`Selector`] variant, an arm in each `match` below, a public
//! [`EvictionPolicy`] variant, and an entry in the conformance registry in
//! `conformance.rs`. A policy that needs a new [`EvictionCandidate`] identity
//! also adds an arm to [`candidate_unchanged`].

mod lru;
mod noeviction;
mod volatile_ttl;

#[cfg(test)]
mod conformance;

use crate::engine::{EvictionCandidate, EvictionPolicy};
use crate::slab::ValueSlab;
use expanse_trie::sync::SyncExpanseOrderedBytesMap;
use std::sync::Mutex;

pub(crate) use lru::AllKeysLru;
pub(crate) use noeviction::NoEviction;
pub(crate) use volatile_ttl::VolatileTtl;

/// The parts of one engine shard that victim selection reads and maintains.
///
/// Built by the engine while it holds that shard's `mutation_lock`; every
/// method that receives a view may assume the lock is held.
pub(crate) struct ShardView<'a> {
    /// Ordered data map: string-key headers (`0x01`) and collection entries.
    pub(crate) data: &'a SyncExpanseOrderedBytesMap,
    /// Ordered expiry index: `[expiry_ms_be_u64][key] -> 1`.
    pub(crate) ttl: &'a SyncExpanseOrderedBytesMap,
    /// Value slab shared by all shards (LRU clock, version, expiry).
    pub(crate) slab: &'a ValueSlab,
    /// Policy-owned per-shard state.
    pub(crate) state: &'a Mutex<ShardEvictionState>,
}

/// Per-shard state that eviction policies keep between selections.
#[derive(Default)]
pub(crate) struct ShardEvictionState {
    /// Rotating bookmark and candidate pool for `allkeys-lru`.
    pub(crate) lru: lru::LruState,
}

impl ShardEvictionState {
    /// Forgets all selection state (`FLUSHDB`).
    pub(crate) fn reset(&mut self) {
        self.lru.reset();
    }
}

/// Outcome of popping one victim for inline eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Popped {
    /// A victim was selected and passed to the `on_victim` callback exactly
    /// once.
    Victim,
    /// A selection step that yielded nothing to delete (for example a
    /// malformed index entry that was discarded); the caller may try again.
    Skip,
    /// The shard has no further candidate under this policy.
    Exhausted,
}

/// Contract every eviction policy implements.
///
/// All methods run with the shard's `mutation_lock` held by the caller.
pub(crate) trait VictimSelector {
    /// Whether the policy ever selects a victim. `false` makes every write
    /// over budget fail with `Oom` before any selection is attempted.
    fn evicts(&self) -> bool;

    /// Whether reads must refresh the slab LRU clock for this policy.
    fn tracks_lru(&self) -> bool;

    /// Returns the next victim without deleting it, carrying the identity the
    /// engine re-checks before deleting ([`candidate_unchanged`]). The
    /// returned key exists in `view` at the time of the call.
    fn peek(&self, view: &ShardView<'_>) -> Option<EvictionCandidate>;

    /// Removes the next victim from the policy's own bookkeeping and passes
    /// its raw key to `on_victim`, which performs the delete. The key is
    /// borrowed from the policy's own buffers, so selection adds no copy of
    /// it; `on_victim` is called at most once and only for [`Popped::Victim`].
    fn pop<F: FnOnce(&[u8])>(&self, view: &ShardView<'_>, on_victim: F) -> Popped;
}

/// Configured victim selector; one variant per policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selector {
    /// `noeviction`.
    NoEviction(NoEviction),
    /// `volatile-ttl`.
    VolatileTtl(VolatileTtl),
    /// `allkeys-lru`.
    AllKeysLru(AllKeysLru),
}

impl Selector {
    /// The single mapping from configured policy to implementation.
    #[must_use]
    pub(crate) const fn for_policy(policy: EvictionPolicy) -> Self {
        match policy {
            EvictionPolicy::NoEviction => Self::NoEviction(NoEviction),
            EvictionPolicy::VolatileTtl => Self::VolatileTtl(VolatileTtl),
            EvictionPolicy::AllKeysLru => Self::AllKeysLru(AllKeysLru),
        }
    }
}

impl VictimSelector for Selector {
    #[inline]
    fn evicts(&self) -> bool {
        match self {
            Self::NoEviction(p) => p.evicts(),
            Self::VolatileTtl(p) => p.evicts(),
            Self::AllKeysLru(p) => p.evicts(),
        }
    }

    #[inline]
    fn tracks_lru(&self) -> bool {
        match self {
            Self::NoEviction(p) => p.tracks_lru(),
            Self::VolatileTtl(p) => p.tracks_lru(),
            Self::AllKeysLru(p) => p.tracks_lru(),
        }
    }

    #[inline]
    fn peek(&self, view: &ShardView<'_>) -> Option<EvictionCandidate> {
        match self {
            Self::NoEviction(p) => p.peek(view),
            Self::VolatileTtl(p) => p.peek(view),
            Self::AllKeysLru(p) => p.peek(view),
        }
    }

    #[inline]
    fn pop<F: FnOnce(&[u8])>(&self, view: &ShardView<'_>, on_victim: F) -> Popped {
        match self {
            Self::NoEviction(p) => p.pop(view, on_victim),
            Self::VolatileTtl(p) => p.pop(view, on_victim),
            Self::AllKeysLru(p) => p.pop(view, on_victim),
        }
    }
}

/// Whether the live entry at `cur_handle` still matches the identity recorded
/// in `candidate` at peek time.
#[must_use]
pub(crate) fn candidate_unchanged(
    candidate: &EvictionCandidate,
    cur_handle: u64,
    slab: &ValueSlab,
) -> bool {
    match candidate {
        EvictionCandidate::Lru {
            handle,
            lru24,
            version,
            ..
        } => lru::unchanged(*handle, *lru24, *version, cur_handle, slab),
        EvictionCandidate::VolatileTtl { expiry_ms, .. } => {
            volatile_ttl::unchanged(*expiry_ms, cur_handle, slab)
        }
    }
}
