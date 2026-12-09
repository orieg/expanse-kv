//! Characterization of eviction victim order (`docs/PRD.md` §3.5).
//!
//! Pins the exact victim sequence each [`EvictionPolicy`] produces for fixed,
//! deterministic workloads (fixed keys, fixed LRU clock, fixed access order,
//! fixed TTLs) at one shard and at several shards, through every engine entry
//! point that selects victims:
//!
//! - `peek`: [`Engine::peek_eviction_candidate`] followed by
//!   [`Engine::delete_victim_if_unchanged`], drained until no candidate remains;
//! - `inline`: eviction performed inside a write that exceeds `max_memory`,
//!   observed through [`Engine::enable_eviction_tracking`];
//! - `headroom`: [`Engine::evict_to_headroom`] after a deferred write reported
//!   [`EngineError::EvictionNeeded`].
//!
//! The expected sequences were recorded from the implementation that predates
//! the eviction-policy seam. Any change to them is a behaviour change, not a
//! refactor. The `inline` and `headroom` sequences stop when memory falls under
//! the limit, so their length also depends on memory accounting; the memory
//! limit is calibrated from a twin engine that ran the same population.

use expanse_kv_engine::{Engine, EngineConfig, EngineError, EvictionPolicy, SetOptions};

/// Base engine clock in Unix milliseconds.
const BASE_MS: u64 = 1_000_000_000;
/// Number of string keys in the population.
const N_KEYS: u64 = 24;

fn key(i: u64) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

/// Inserts the fixed population and replays the fixed access order.
///
/// Key `k{i}` is written at second `i`, so its LRU timestamp is unique. Every
/// third key carries a TTL whose order is a fixed permutation of the key order.
/// Then a fixed list of keys is read one second apart, which refreshes their
/// LRU timestamps under `allkeys-lru`.
fn populate(eng: &Engine) {
    for i in 0..N_KEYS {
        eng.set_clock_ms(BASE_MS + i * 1_000);
        let expiry_ms = (i % 3 == 0).then(|| BASE_MS + 10_000_000 + ((i * 7) % N_KEYS) * 1_000);
        let value = format!("value-{i:04}");
        let r = eng.set(
            &key(i),
            value.as_bytes(),
            SetOptions {
                expiry_ms,
                ..SetOptions::default()
            },
        );
        assert_eq!(r, Ok((true, None)), "population write {i}");
    }
    eng.set_clock_ms(BASE_MS + 100_000);
    assert_eq!(eng.hset(b"h00", &[(b"f", b"v")]), Ok(1));
    assert_eq!(eng.zadd(b"z00", &[(1.0, b"m")]), Ok(1));
    for (step, i) in [5u64, 17, 2, 11, 0, 23, 8, 14].into_iter().enumerate() {
        eng.set_clock_ms(BASE_MS + 200_000 + step as u64 * 1_000);
        assert!(eng.get(&key(i)).expect("get").is_some(), "access k{i:02}");
    }
    eng.set_clock_ms(BASE_MS + 300_000);
}

fn engine(policy: EvictionPolicy, shards: usize, max_memory: usize) -> Engine {
    Engine::new(EngineConfig {
        max_memory,
        eviction_policy: policy,
        shards,
    })
}

/// Memory used by the population, measured on a twin engine whose limit is
/// never reached.
fn calibrated_limit(policy: EvictionPolicy, shards: usize) -> usize {
    let twin = engine(policy, shards, usize::MAX / 2);
    populate(&twin);
    twin.mem_used()
}

fn as_strings(keys: &[Vec<u8>]) -> Vec<String> {
    keys.iter()
        .map(|k| String::from_utf8(k.clone()).expect("utf8 key"))
        .collect()
}

/// Drains every candidate through peek + conditional delete.
fn peek_sequence(policy: EvictionPolicy, shards: usize) -> Vec<String> {
    let eng = engine(policy, shards, usize::MAX / 2);
    populate(&eng);
    let mut out = Vec::new();
    for attempt in 0..1_000usize {
        let Some(c) = eng.peek_eviction_candidate(attempt % shards) else {
            break;
        };
        assert!(eng.exists(c.key()), "peeked a missing key");
        assert!(eng.delete_victim_if_unchanged(&c), "victim changed");
        out.push(c.key().to_vec());
    }
    as_strings(&out)
}

/// Writes past the limit and records keys evicted inline by the writes.
fn inline_sequence(policy: EvictionPolicy, shards: usize) -> (Vec<String>, Vec<bool>) {
    let limit = calibrated_limit(policy, shards);
    let eng = engine(policy, shards, limit);
    populate(&eng);
    assert_eq!(eng.mem_used(), limit, "population is deterministic");
    eng.enable_eviction_tracking();
    let big = vec![b'x'; 512];
    let mut ok = Vec::new();
    for j in 0..6u64 {
        eng.set_clock_ms(BASE_MS + 400_000 + j * 1_000);
        let k = format!("x{j:02}");
        ok.push(eng.set(k.as_bytes(), &big, SetOptions::default()).is_ok());
    }
    (as_strings(&eng.take_tracked_evictions()), ok)
}

/// Defers eviction, overruns the limit, then evicts to headroom.
fn headroom_sequence(
    policy: EvictionPolicy,
    shards: usize,
    start_shard: usize,
) -> (Vec<String>, Result<(), EngineError>) {
    let limit = calibrated_limit(policy, shards);
    let eng = engine(policy, shards, limit);
    populate(&eng);
    eng.set_defer_eviction(true);
    let big = vec![b'y'; 2_048];
    eng.set_clock_ms(BASE_MS + 500_000);
    assert_eq!(
        eng.set(b"y00", &big, SetOptions::default()),
        Ok((true, None))
    );
    let second = eng.set(b"y01", &big, SetOptions::default());
    let expected_err = if policy == EvictionPolicy::NoEviction {
        EngineError::Oom
    } else {
        EngineError::EvictionNeeded
    };
    assert_eq!(second, Err(expected_err));
    let (keys, status) = eng.evict_to_headroom(start_shard);
    (as_strings(&keys), status)
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| (*x).to_string()).collect()
}

/// Asserts all four entry points for one policy and shard count.
fn check(
    policy: EvictionPolicy,
    shards: usize,
    peek: &[&str],
    inline: (&[&str], [bool; 6]),
    headroom0: (&[&str], Result<(), EngineError>),
    headroom3: (&[&str], Result<(), EngineError>),
) {
    assert_eq!(
        peek_sequence(policy, shards),
        s(peek),
        "peek {policy:?}/{shards}"
    );
    assert_eq!(
        inline_sequence(policy, shards),
        (s(inline.0), inline.1.to_vec()),
        "inline {policy:?}/{shards}"
    );
    assert_eq!(
        headroom_sequence(policy, shards, 0),
        (s(headroom0.0), headroom0.1),
        "headroom from shard 0 {policy:?}/{shards}"
    );
    assert_eq!(
        headroom_sequence(policy, shards, 3),
        (s(headroom3.0), headroom3.1),
        "headroom from shard 3 {policy:?}/{shards}"
    );
}

const NO_WRITES_AFTER_FIRST: [bool; 6] = [true, false, false, false, false, false];

#[test]
fn noeviction_never_selects_a_victim() {
    for shards in [1, 4] {
        check(
            EvictionPolicy::NoEviction,
            shards,
            &[],
            (&[], NO_WRITES_AFTER_FIRST),
            (&[], Err(EngineError::Oom)),
            (&[], Err(EngineError::Oom)),
        );
    }
}

const TTL_ORDER_1: &[&str] = &["k00", "k21", "k18", "k15", "k12", "k09", "k06", "k03"];

#[test]
fn volatile_ttl_one_shard_victim_order() {
    check(
        EvictionPolicy::VolatileTtl,
        1,
        TTL_ORDER_1,
        (TTL_ORDER_1, [true, true, false, false, false, false]),
        (TTL_ORDER_1, Err(EngineError::Oom)),
        (TTL_ORDER_1, Err(EngineError::Oom)),
    );
}

#[test]
fn volatile_ttl_four_shards_victim_order() {
    let per_shard_from_0 = &["k15", "k03", "k06", "k21", "k18", "k12", "k00", "k09"];
    check(
        EvictionPolicy::VolatileTtl,
        4,
        &["k15", "k06", "k21", "k00", "k03", "k18", "k12", "k09"],
        (per_shard_from_0, [true, true, true, false, false, false]),
        (per_shard_from_0, Err(EngineError::Oom)),
        (
            &["k00", "k09", "k15", "k03", "k06", "k21", "k18", "k12"],
            Err(EngineError::Oom),
        ),
    );
}

const LRU_ORDER_1: &[&str] = &[
    "k01", "k03", "k04", "k06", "k07", "k09", "k10", "k12", "k13", "k15", "k16", "k18", "k19",
    "k20", "k21", "k22", "h00", "z00", "k05", "k17", "k02", "k11", "k00", "k23", "k08", "k14",
];

#[test]
fn allkeys_lru_one_shard_victim_order() {
    let mut inline = LRU_ORDER_1.to_vec();
    inline.push("x00");
    let headroom = &LRU_ORDER_1[..22];
    check(
        EvictionPolicy::AllKeysLru,
        1,
        LRU_ORDER_1,
        (&inline, [true; 6]),
        (headroom, Ok(())),
        (headroom, Ok(())),
    );
}

#[test]
fn allkeys_lru_four_shards_victim_order() {
    check(
        EvictionPolicy::AllKeysLru,
        4,
        &[
            "k03", "k06", "k12", "k01", "k04", "k07", "k13", "k09", "k15", "k10", "k18", "k20",
            "k19", "k16", "k21", "k05", "k22", "z00", "h00", "k02", "k17", "k11", "k14", "k00",
            "k08", "k23",
        ],
        (
            &[
                "k03", "k04", "k15", "k19", "k22", "x01", "x02", "k06", "k07", "k10", "k16", "z00",
                "k17", "k11", "k08", "x04",
            ],
            [true; 6],
        ),
        (
            &[
                "k03", "k04", "k15", "k19", "k22", "k06", "k07", "k10", "k16", "z00", "k17", "k11",
                "k08", "k12", "k13", "k18", "k21", "h00",
            ],
            Ok(()),
        ),
        (
            &["k01", "k09", "k20", "k05", "k02", "k00", "k23", "y00"],
            Ok(()),
        ),
    );
}
