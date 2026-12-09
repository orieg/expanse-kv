//! `noeviction`: writes over budget fail; no key is ever selected.

use super::{Popped, ShardView, VictimSelector};
use crate::engine::EvictionCandidate;

/// Never selects a victim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct NoEviction;

impl VictimSelector for NoEviction {
    #[inline]
    fn evicts(&self) -> bool {
        false
    }

    #[inline]
    fn tracks_lru(&self) -> bool {
        false
    }

    #[inline]
    fn peek(&self, _view: &ShardView<'_>) -> Option<EvictionCandidate> {
        None
    }

    #[inline]
    fn pop<F: FnOnce(&[u8])>(&self, _view: &ShardView<'_>, _on_victim: F) -> Popped {
        Popped::Exhausted
    }
}
