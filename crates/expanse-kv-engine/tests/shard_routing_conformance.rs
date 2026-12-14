//! Conformance suite for the [`ShardRouting`] seam (`docs/PRD.md` §3.4).
//!
//! Every policy in [`ShardRouting::ALL`] runs the same checks, through the
//! public seam ([`ShardRouting::shard_index`]) and through an engine built with
//! [`Engine::with_routing`]:
//!
//! - routing is deterministic and every index is `< P` for every supported
//!   `P`, and the engine routes exactly as the seam does;
//! - every key written is reachable by every read path;
//! - `SCAN` returns each key exactly once, in byte order;
//! - multi-key commands are correct when their keys span shards;
//! - TTL expiry and eviction still find their keys in every shard.
//!
//! Distribution balance is gated only for the default policy. The other
//! policies print their measured spread (`cargo test -- --nocapture`) and are
//! never gated on it. A new policy is covered by adding it to
//! [`ShardRouting::ALL`].

use std::collections::BTreeSet;

use expanse_kv_engine::{Engine, EngineConfig, EvictionPolicy, SetOptions, ShardRouting};

/// Configured shard counts exercised by every check that builds an engine.
const ENGINE_SHARDS: [usize; 5] = [1, 2, 4, 16, 64];
/// Power-of-two shard counts exercised by the pure routing checks.
const SEAM_SHARDS: [usize; 9] = [1, 2, 4, 8, 16, 32, 64, 256, 1024];

/// Deterministic SplitMix64 generator.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Distinct keys: edge cases, common ASCII shapes, and random bytes of
/// lengths `0..=40` (`0x00` and `0xFF` included).
fn corpus() -> Vec<Vec<u8>> {
    let mut keys: BTreeSet<Vec<u8>> = BTreeSet::new();
    for k in [
        &b""[..],
        b"\x00",
        b"\x00\x00\x00\x00\x00\x00\x00\x00\x00",
        b"\xff",
        b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
        b"a",
        b"12345678",
    ] {
        keys.insert(k.to_vec());
    }
    for i in 0..300u32 {
        keys.insert(format!("user:{i:05}").into_bytes());
        keys.insert(format!("org:0000:user:00000000:sess:{i:09}").into_bytes());
    }
    let mut rng = SplitMix64(0x5eed);
    while keys.len() < 1_200 {
        let len = (rng.next() % 41) as usize;
        let k: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        keys.insert(k);
    }
    keys.into_iter().collect()
}

fn engine(routing: ShardRouting, shards: usize) -> Engine {
    engine_with(
        routing,
        EngineConfig {
            shards,
            ..EngineConfig::default()
        },
    )
}

fn engine_with(routing: ShardRouting, config: EngineConfig) -> Engine {
    let eng = Engine::with_routing(config, routing);
    assert_eq!(eng.shard_routing(), routing);
    eng
}

#[test]
fn registry_names_round_trip_and_default_is_hash() {
    assert_eq!(ShardRouting::default(), ShardRouting::Hash);
    assert_eq!(ShardRouting::ALL[0], ShardRouting::Hash);
    let names: Vec<&str> = ShardRouting::ALL.iter().map(|r| r.name()).collect();
    assert_eq!(names, ["hash", "hash-legacy", "range-prefix"]);
    for &r in ShardRouting::ALL {
        assert_eq!(r.name().parse::<ShardRouting>(), Ok(r));
        assert_eq!(r.to_string(), r.name());
    }
    let err = "hash2".parse::<ShardRouting>().unwrap_err();
    assert_eq!(
        err.to_string(),
        "unknown shard routing `hash2` (expected hash | hash-legacy | range-prefix)"
    );
    assert_eq!(
        Engine::new(EngineConfig::default()).shard_routing(),
        ShardRouting::Hash
    );
}

#[test]
fn routing_is_deterministic_bounded_and_matches_the_engine() {
    let keys = corpus();
    for &routing in ShardRouting::ALL {
        for p in SEAM_SHARDS {
            let mut used = BTreeSet::new();
            for k in &keys {
                let a = routing.shard_index(k, p);
                assert_eq!(a, routing.shard_index(k, p), "{routing} P={p}");
                assert!(a < p, "{routing} P={p}: index {a} out of range");
                used.insert(a);
            }
            // A non-degenerate policy uses more than one shard on this corpus.
            assert_eq!(used.len() > 1, p > 1, "{routing} P={p}: shards used");
        }
        // Configured counts round exactly as the engine rounds them.
        for (configured, real) in [(0usize, 1usize), (1, 1), (3, 4), (5, 8), (12, 16), (64, 64)] {
            let eng = engine(routing, configured);
            assert_eq!(eng.num_shards(), real, "{routing} shards={configured}");
            for k in &keys {
                let sid = eng.shard_idx_for_key(k);
                assert_eq!(sid, routing.shard_index(k, configured), "{routing}");
                assert_eq!(sid, routing.shard_index(k, real), "{routing}");
                assert!(sid < real);
            }
        }
    }
}

#[test]
fn range_prefix_preserves_byte_order_and_hash_policies_do_not() {
    let keys = corpus(); // sorted
    for p in SEAM_SHARDS {
        let idx: Vec<usize> = keys
            .iter()
            .map(|k| ShardRouting::RangePrefix.shard_index(k, p))
            .collect();
        assert!(
            idx.windows(2).all(|w| w[0] <= w[1]),
            "range-prefix P={p}: shard index must be monotone in key order"
        );
    }
    for routing in [ShardRouting::Hash, ShardRouting::HashLegacy] {
        let idx: Vec<usize> = keys.iter().map(|k| routing.shard_index(k, 16)).collect();
        assert!(
            idx.windows(2).any(|w| w[0] > w[1]),
            "{routing}: expected a non-monotone routing"
        );
    }
}

#[test]
fn alternative_policies_pin_exact_indices() {
    let keys: [&[u8]; 8] = [
        b"",
        b"a",
        b"\xff",
        b"12345678",
        b"session:00000042",
        b"acct:0000:id:00000000042",
        b"\x80",
        b"\x7f\xff\xff\xff\xff\xff\xff\xff\xff",
    ];
    let table: &[(ShardRouting, usize, [usize; 8])] = &[
        (ShardRouting::Hash, 16, [0, 1, 9, 12, 8, 1, 10, 2]),
        (ShardRouting::HashLegacy, 16, [0, 13, 7, 3, 13, 5, 8, 12]),
        (ShardRouting::RangePrefix, 16, [0, 6, 15, 3, 7, 6, 8, 7]),
        (
            ShardRouting::RangePrefix,
            1024,
            [0, 388, 1020, 196, 461, 389, 512, 511],
        ),
    ];
    for &(routing, p, expected) in table {
        let got: Vec<usize> = keys.iter().map(|k| routing.shard_index(k, p)).collect();
        assert_eq!(got, expected, "{routing} P={p}");
    }
}

#[test]
fn every_written_key_is_reachable_by_every_read_path() {
    let keys = corpus();
    for &routing in ShardRouting::ALL {
        for p in ENGINE_SHARDS {
            let eng = engine(routing, p);
            let mut reader = eng.reader();
            for (i, k) in keys.iter().enumerate() {
                let v = format!("v{i}");
                if i % 2 == 0 {
                    eng.set(k, v.as_bytes(), SetOptions::default()).unwrap();
                } else {
                    eng.set_with_reader(&mut reader, k, v.as_bytes(), SetOptions::default())
                        .unwrap();
                }
            }
            assert_eq!(eng.dbsize(), keys.len() as u64);
            let mut reader = eng.reader();
            for (i, k) in keys.iter().enumerate() {
                let v = format!("v{i}").into_bytes();
                assert_eq!(eng.get(k).unwrap(), Some(v.clone()), "{routing} P={p}");
                assert_eq!(
                    eng.get_with_reader(&mut reader, k, <[u8]>::to_vec).unwrap(),
                    Some(v),
                    "{routing} P={p} reader"
                );
                assert!(eng.exists(k));
            }

            // Collections live on their owner key's shard.
            for (i, k) in keys.iter().enumerate().take(64) {
                let mut hk = b"h".to_vec();
                hk.extend_from_slice(k);
                let mut zk = b"z".to_vec();
                zk.extend_from_slice(k);
                let mut bk = b"b".to_vec();
                bk.extend_from_slice(k);
                eng.hset(&hk, &[(b"f", k.as_slice())]).unwrap();
                eng.zadd(&zk, &[(i as f64, k.as_slice())]).unwrap();
                eng.setbit(&bk, i as u64, true).unwrap();
                assert_eq!(eng.hget(&hk, b"f").unwrap(), Some(k.clone()));
                assert_eq!(eng.zscore(&zk, k).unwrap(), Some(i as f64));
                assert_eq!(eng.getbit(&bk, i as u64).unwrap(), 1);
            }
        }
    }
}

fn full_scan(eng: &Engine, prefix: &[u8], count: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let page = eng.scan(cursor.as_deref(), prefix, count);
        out.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            return out;
        }
    }
}

#[test]
fn scan_returns_each_key_exactly_once_in_byte_order() {
    let keys = corpus(); // sorted and distinct
    let user: Vec<Vec<u8>> = keys
        .iter()
        .filter(|k| k.starts_with(b"user:"))
        .cloned()
        .collect();
    assert_eq!(user.len(), 300);
    for &routing in ShardRouting::ALL {
        for p in ENGINE_SHARDS {
            let eng = engine(routing, p);
            // Insert in reverse to rule out insertion-order effects.
            for k in keys.iter().rev() {
                eng.set(k, b"x", SetOptions::default()).unwrap();
            }
            for count in [1usize, 7, 10_000] {
                assert_eq!(
                    full_scan(&eng, b"", count),
                    keys,
                    "{routing} P={p} c={count}"
                );
                assert_eq!(full_scan(&eng, b"user:", count), user, "{routing} P={p}");
            }
        }
    }
}

#[test]
fn multi_key_commands_are_correct_across_shards() {
    for &routing in ShardRouting::ALL {
        for p in ENGINE_SHARDS {
            let eng = engine(routing, p);
            // Leading bytes 0x00, 0x10, ..., 0xF0 reach several shards under
            // every policy.
            let owned: Vec<(Vec<u8>, Vec<u8>)> = (0..16u8)
                .map(|i| (vec![i << 4, b'k', i], vec![b'v', i]))
                .collect();
            let pairs: Vec<(&[u8], &[u8])> = owned
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            let used: BTreeSet<usize> = owned
                .iter()
                .map(|(k, _)| eng.shard_idx_for_key(k))
                .collect();
            assert_eq!(used.len() > 1, p > 1, "{routing} P={p}: keys span shards");

            eng.mset(&pairs).unwrap();
            let all: Vec<&[u8]> = owned.iter().map(|(k, _)| k.as_slice()).collect();
            let got = eng.mget(&all);
            let want: Vec<Option<Vec<u8>>> = owned.iter().map(|(_, v)| Some(v.clone())).collect();
            assert_eq!(got, want, "{routing} P={p}");

            let mixed = eng.mget(&[&owned[3].0, b"missing", &owned[15].0, &owned[3].0]);
            assert_eq!(
                mixed,
                vec![
                    Some(owned[3].1.clone()),
                    None,
                    Some(owned[15].1.clone()),
                    Some(owned[3].1.clone()),
                ]
            );
            let del: Vec<&[u8]> = vec![&owned[0].0, &owned[9].0, b"missing", &owned[0].0];
            assert_eq!(eng.del(&del), 2, "{routing} P={p}");
            assert_eq!(eng.dbsize(), 14);
            assert_eq!(
                eng.mget(&[&owned[0].0, &owned[9].0, &owned[1].0])[..2],
                [None, None]
            );
        }
    }
}

#[test]
fn active_expiry_reaches_every_shard() {
    let keys = corpus();
    for &routing in ShardRouting::ALL {
        for p in ENGINE_SHARDS {
            let eng = engine(routing, p);
            eng.set_clock_ms(1_000_000);
            for (i, k) in keys.iter().enumerate() {
                let opts = SetOptions {
                    expiry_ms: (i % 3 == 0).then_some(1_000_500),
                    ..SetOptions::default()
                };
                eng.set(k, b"v", opts).unwrap();
            }
            let expiring = keys.len().div_ceil(3);
            eng.set_clock_ms(1_001_000);
            let mut removed = 0;
            for _ in 0..(4 * p) {
                removed += eng.active_expire_cycle(usize::MAX);
            }
            assert_eq!(removed, expiring, "{routing} P={p}");
            assert_eq!(eng.dbsize(), (keys.len() - expiring) as u64);
            assert_eq!(full_scan(&eng, b"", 500).len(), keys.len() - expiring);
        }
    }
}

/// Memory used by an unbounded engine holding `keys` with 64-byte values.
fn calibrate(routing: ShardRouting, p: usize, keys: &[Vec<u8>]) -> usize {
    let eng = engine(routing, p);
    for k in keys {
        eng.set(k, &[b'v'; 100], SetOptions::default()).unwrap();
    }
    eng.mem_used()
}

#[test]
fn eviction_finds_victims_in_every_shard_layout() {
    let keys = corpus();
    for &routing in ShardRouting::ALL {
        for p in ENGINE_SHARDS {
            for policy in [EvictionPolicy::AllKeysLru, EvictionPolicy::VolatileTtl] {
                let label = format!("{routing} P={p} {policy:?}");
                let limit = calibrate(routing, p, &keys) / 2;
                let eng = engine_with(
                    routing,
                    EngineConfig {
                        shards: p,
                        max_memory: limit,
                        eviction_policy: policy,
                    },
                );
                eng.enable_eviction_tracking();
                for k in &keys {
                    let opts = SetOptions {
                        expiry_ms: Some(u64::MAX / 2),
                        ..SetOptions::default()
                    };
                    eng.set(k, &[b'v'; 100], opts)
                        .unwrap_or_else(|e| panic!("{label}: SET failed: {e}"));
                }
                let evicted = eng.take_tracked_evictions();
                assert!(
                    !evicted.is_empty(),
                    "{label}: inline eviction found no victim"
                );
                let distinct: BTreeSet<&Vec<u8>> = evicted.iter().collect();
                assert_eq!(distinct.len(), evicted.len(), "{label}: key evicted twice");
                for k in &evicted {
                    assert!(!eng.exists(k), "{label}: evicted key still present");
                }
                assert_eq!(
                    eng.dbsize() + evicted.len() as u64,
                    keys.len() as u64,
                    "{label}"
                );

                // Peek from every start shard finds a live victim while keys remain.
                for start in 0..eng.num_shards() {
                    let c = eng
                        .peek_eviction_candidate(start)
                        .unwrap_or_else(|| panic!("{label}: no candidate from shard {start}"));
                    assert!(eng.exists(c.key()), "{label}");
                }
                // Draining through peek + delete reaches every remaining key.
                let mut drained = 0u64;
                while let Some(c) = eng.peek_eviction_candidate(0) {
                    assert!(eng.delete_victim_if_unchanged(&c), "{label}");
                    drained += 1;
                }
                assert_eq!(drained + evicted.len() as u64, keys.len() as u64, "{label}");
                assert_eq!(eng.dbsize(), 0, "{label}");
            }
        }
    }
}

/// Binomial(N, 1/P) upper-tail bound at 5 sigma.
fn max_shard_bound(n: usize, shards: usize) -> usize {
    let mean = n as f64 / shards as f64;
    let q = 1.0 / shards as f64;
    let sigma = (n as f64 * q * (1.0 - q)).sqrt();
    (mean + 5.0 * sigma).ceil() as usize
}

fn shapes() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let n = 10_000u32;
    vec![
        (
            "user:{i:05}",
            (0..n)
                .map(|i| format!("user:{i:05}").into_bytes())
                .collect(),
        ),
        (
            "{i:08}",
            (0..n).map(|i| format!("{i:08}").into_bytes()).collect(),
        ),
        (
            "session:{i:08}",
            (0..n)
                .map(|i| format!("session:{i:08}").into_bytes())
                .collect(),
        ),
        (
            "org:..:sess:{i:09}",
            (0..n)
                .map(|i| format!("org:0000:user:00000000:sess:{i:09}").into_bytes())
                .collect(),
        ),
        ("random", corpus()),
    ]
}

/// Default policy: every shard is non-empty and none exceeds the 5-sigma
/// binomial bound (per-shard false-alarm probability about `3e-7`).
/// Alternatives: spread printed, never asserted.
#[test]
fn distribution_balance_is_gated_on_the_default_policy_only() {
    for &routing in ShardRouting::ALL {
        for (shape, keys) in shapes() {
            for p in [2usize, 16, 64] {
                let mut counts = vec![0usize; p];
                for k in &keys {
                    counts[routing.shard_index(k, p)] += 1;
                }
                let max = *counts.iter().max().unwrap();
                let min = *counts.iter().min().unwrap();
                let empty = counts.iter().filter(|&&c| c == 0).count();
                let bound = max_shard_bound(keys.len(), p);
                println!(
                    "spread routing={routing} shape={shape} N={} P={p} min={min} max={max} \
                     max/mean={:.2} empty_shards={empty} bound={bound}",
                    keys.len(),
                    max as f64 * p as f64 / keys.len() as f64,
                );
                if routing == ShardRouting::Hash {
                    assert!(
                        min > 0 && max <= bound,
                        "hash {shape} P={p}: {counts:?} exceeds bound {bound}"
                    );
                }
            }
        }
    }
}
