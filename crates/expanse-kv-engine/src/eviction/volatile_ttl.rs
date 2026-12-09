//! `volatile-ttl`: the soonest-expiring key with a TTL, taken from the head of
//! the shard's ordered expiry index (`[expiry_ms_be_u64][key]`).

use super::{Popped, ShardView, VictimSelector};
use crate::cursor::scan_prefix_batch;
use crate::engine::EvictionCandidate;
use crate::slab::ValueSlab;
use expanse_kv_core::key::{decode_ttl_key, encode_string_key};

/// Maximum stale expiry-index entries discarded by one [`VolatileTtl::peek`].
const PEEK_STALE_BUDGET: usize = 16;

/// Selects the key at the head of the ordered expiry index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct VolatileTtl;

impl VictimSelector for VolatileTtl {
    #[inline]
    fn evicts(&self) -> bool {
        true
    }

    #[inline]
    fn tracks_lru(&self) -> bool {
        false
    }

    /// Returns the head entry whose live key still carries exactly that
    /// expiry, discarding up to [`PEEK_STALE_BUDGET`] stale or malformed
    /// index entries on the way.
    fn peek(&self, view: &ShardView<'_>) -> Option<EvictionCandidate> {
        let mut kbuf = Vec::new();
        for _ in 0..PEEK_STALE_BUDGET {
            let batch = scan_prefix_batch(view.ttl, &[], None, 1);
            let (tk, _) = batch.into_iter().next()?;
            let Ok((expiry_ms, key)) = decode_ttl_key(&tk) else {
                view.ttl.remove(&tk);
                continue;
            };
            encode_string_key(key, &mut kbuf);
            let matches = view.data.reader().get(&kbuf).is_some_and(|handle| {
                view.slab.with_entry(handle, |e| e.expiry_ms) == Some(Some(expiry_ms))
            });
            if matches {
                return Some(EvictionCandidate::VolatileTtl {
                    key: key.to_vec(),
                    expiry_ms,
                });
            }
            view.ttl.remove(&tk);
        }
        None
    }

    /// Removes the head expiry-index entry and passes its key, borrowed from
    /// the index entry, to `on_victim`. A malformed entry is discarded and
    /// reported as [`Popped::Skip`].
    fn pop<F: FnOnce(&[u8])>(&self, view: &ShardView<'_>, on_victim: F) -> Popped {
        let batch = scan_prefix_batch(view.ttl, &[], None, 1);
        let Some((tk, _)) = batch.into_iter().next() else {
            return Popped::Exhausted;
        };
        view.ttl.remove(&tk);
        match decode_ttl_key(&tk) {
            Ok((_, key)) => {
                on_victim(key);
                Popped::Victim
            }
            Err(_) => Popped::Skip,
        }
    }
}

/// Whether the live entry still has the expiry observed at peek time.
#[inline]
pub(super) fn unchanged(expiry_ms: u64, cur_handle: u64, slab: &ValueSlab) -> bool {
    slab.with_entry(cur_handle, |e| e.expiry_ms) == Some(Some(expiry_ms))
}
