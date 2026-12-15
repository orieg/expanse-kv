//! Key-to-shard routing (`docs/PRD.md` §3.4).
//!
//! The engine partitions the keyspace into `P` shards (`P` a power of two).
//! This module owns only *which shard a user key belongs to*. Every engine
//! path that routes a key (point reads and writes, the reusable
//! [`EngineReader`](crate::EngineReader), compound mutations, victim deletion,
//! and the server's eviction start shard through
//! [`Engine::shard_idx_for_key`](crate::Engine::shard_idx_for_key)) goes
//! through `ShardRouter::route`.
//!
//! `ShardRouter::new` is the one place that maps a configured
//! [`ShardRouting`] to its implementation. Dispatch is a `match` on a `Copy`
//! value, never a virtual call.
//!
//! Routing is an in-memory placement decision only. Persisted files (AOF,
//! snapshots) are written from global key order and never record a shard
//! index, so data saved under one policy loads unchanged under another.
//!
//! Adding a policy: add a [`ShardRouting`] variant, its name in
//! [`ShardRouting::ALL`] and [`ShardRouting::name`], and an arm in
//! `ShardRouter::route`. The conformance suite in
//! `tests/shard_routing_conformance.rs` iterates [`ShardRouting::ALL`], so the
//! new policy runs every check without further registration.

use core::fmt;
use core::str::FromStr;

/// Key-to-shard routing policy.
///
/// Selects how a user key maps to one of the engine's `P` shards. The default,
/// [`ShardRouting::Hash`], is the only policy whose distribution is gated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ShardRouting {
    /// Word-at-a-time 64-bit key hash with a Murmur3 `fmix64` finalizer,
    /// masked to the low `log2(P)` bits.
    #[default]
    Hash,
    /// The same word-at-a-time hash without the `fmix64` finalizer, folded as
    /// `h ^ (h >> 32)`: the routing that preceded the finalizer. Ablation
    /// only; it concentrates sequential 8/16/24-byte keys on few shards.
    HashLegacy,
    /// Order-preserving range routing: the first 8 key bytes, zero-padded and
    /// read big-endian, select the shard by their top `log2(P)` bits. Each
    /// shard owns one contiguous byte-lexicographic key range fixed by `P`
    /// alone, so routing needs no data-dependent split points. Ablation only;
    /// keys sharing a leading byte share a shard.
    RangePrefix,
}

impl ShardRouting {
    /// Every routing policy, in declaration order.
    pub const ALL: &'static [Self] = &[Self::Hash, Self::HashLegacy, Self::RangePrefix];

    /// Stable configuration name (`--shard-routing <NAME>`).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::HashLegacy => "hash-legacy",
            Self::RangePrefix => "range-prefix",
        }
    }

    /// Shard index of `key` for an engine configured with `shards` shards.
    ///
    /// `shards` is rounded exactly as the engine rounds it (`0` becomes `1`,
    /// then up to the next power of two), so the result is always below the
    /// engine's real shard count.
    #[must_use]
    pub fn shard_index(self, key: &[u8], shards: usize) -> usize {
        ShardRouter::new(self, shards.max(1).next_power_of_two()).route(key)
    }
}

impl fmt::Display for ShardRouting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Error returned when parsing an unknown [`ShardRouting`] name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownShardRouting(pub String);

impl fmt::Display for UnknownShardRouting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown shard routing `{}` (expected ", self.0)?;
        for (i, r) in ShardRouting::ALL.iter().enumerate() {
            if i > 0 {
                f.write_str(" | ")?;
            }
            f.write_str(r.name())?;
        }
        f.write_str(")")
    }
}

impl std::error::Error for UnknownShardRouting {}

impl FromStr for ShardRouting {
    type Err = UnknownShardRouting;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|r| r.name() == s)
            .ok_or_else(|| UnknownShardRouting(s.to_string()))
    }
}

/// A routing policy bound to a fixed power-of-two shard count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShardRouter {
    policy: ShardRouting,
    /// `P - 1`, with `P` a power of two.
    mask: usize,
    /// `log2(P)`.
    bits: u32,
}

impl ShardRouter {
    /// Binds `policy` to `shards` shards. This is the one selection point
    /// from a configured policy to its implementation.
    ///
    /// # Panics
    /// Panics if `shards` is not a power of two.
    pub(crate) fn new(policy: ShardRouting, shards: usize) -> Self {
        assert!(
            shards.is_power_of_two(),
            "shard count must be a power of two, got {shards}"
        );
        Self {
            policy,
            mask: shards - 1,
            bits: shards.trailing_zeros(),
        }
    }

    /// The bound policy.
    pub(crate) const fn policy(&self) -> ShardRouting {
        self.policy
    }

    /// Shard index of `key`, always `< P`.
    #[inline]
    pub(crate) fn route(&self, key: &[u8]) -> usize {
        match self.policy {
            ShardRouting::Hash => hash_fmix64(key, self.mask),
            ShardRouting::HashLegacy => hash_legacy(key, self.mask),
            ShardRouting::RangePrefix => range_prefix(key, self.bits),
        }
    }
}

/// Fast word-at-a-time 64-bit key hash with Murmur3 `fmix64` finalizer
/// avalanche for shard routing (`P` power of 2).
///
/// The finalizer avalanches all 64 bits of the accumulated state (including
/// trailing bytes of 8/16/24-byte keys in the upper bits of the final 8-byte
/// chunk) into the low `shard_mask` bits.
#[inline]
pub(crate) fn hash_fmix64(key: &[u8], shard_mask: usize) -> usize {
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

/// The shard hash that preceded [`hash_fmix64`]: the same accumulation folded
/// as `h ^ (h >> 32)` with no finalizer.
#[inline]
pub(crate) fn hash_legacy(key: &[u8], shard_mask: usize) -> usize {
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

/// Top `bits` bits of the zero-padded big-endian first 8 bytes of `key`.
///
/// Monotone in byte-lexicographic order: if `a <= b` then
/// `range_prefix(a) <= range_prefix(b)`, because the padded 8-byte prefix of
/// `a` compares no greater than that of `b` (a proper prefix pads with `0x00`,
/// the smallest byte).
#[inline]
pub(crate) fn range_prefix(key: &[u8], bits: u32) -> usize {
    if bits == 0 {
        return 0;
    }
    let mut word = [0u8; 8];
    let n = key.len().min(8);
    word[..n].copy_from_slice(&key[..n]);
    (u64::from_be_bytes(word) >> (64 - bits)) as usize
}
