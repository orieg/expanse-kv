//! In-memory storage engine for `expanse-kv`.
//!
//! Maps strings, hashes, sorted sets, sparse bitmaps and the expiry index onto
//! a bounded set of shared `expanse-trie` maps through the composite key codecs
//! in `expanse-kv-core`. It never allocates one trie per logical collection
//! (`AGENTS.md` §2.2), and a cursor never holds a reclamation pin across a
//! caller's I/O (`AGENTS.md` §2.5).

#![forbid(unsafe_code)]

pub mod cursor;
pub mod engine;
mod eviction;
pub mod routing;
pub mod slab;

pub use engine::{
    Engine, EngineConfig, EngineError, EngineReader, EvictionCandidate, EvictionPolicy, LexBound,
    ScanPage, ScoreBound, SetOptions, ZRangeRankOptions,
};
pub use routing::{ShardRouting, UnknownShardRouting};
pub use slab::KeyType;
