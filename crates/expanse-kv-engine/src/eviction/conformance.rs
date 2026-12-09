//! Conformance suite for the [`VictimSelector`] seam.
//!
//! Every policy in [`REGISTRY`] runs the same checks through both seam entry
//! points (`peek` and `pop`), at one shard and at several shards, on a fixed
//! population whose LRU clocks and expiries are permutations of the key order.
//! A new policy is covered by adding one `(policy, contract)` row to
//! [`REGISTRY`]; a new kind of ordering promise adds a [`Contract`] variant and
//! its check in [`check_contract`].
//!
//! Checks applied to every policy:
//! - a selected key exists at selection time and belongs to the shard asked;
//! - no key is selected twice, and a key deleted outside the policy after
//!   selection started is never selected;
//! - the set of selected keys is exactly the eligible set of the contract.

use super::{Popped, Selector, VictimSelector};
use crate::engine::{Engine, EngineConfig, EvictionPolicy, SetOptions};
use std::collections::BTreeSet;

/// What a registered policy promises about which keys it selects and in what
/// order within one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Contract {
    /// Never selects a key.
    NeverEvicts,
    /// Selects only keys carrying a TTL, soonest expiry first.
    VolatileSoonestExpiryFirst,
    /// Selects any key; oldest LRU clock first among the candidate pool. The
    /// fixture keeps every shard within one pool window, so the order is the
    /// shard's full LRU order.
    AllKeysOldestLruFirst,
}

/// The registration list: one row per policy implementation under test.
const REGISTRY: &[(EvictionPolicy, Contract)] = &[
    (EvictionPolicy::NoEviction, Contract::NeverEvicts),
    (
        EvictionPolicy::VolatileTtl,
        Contract::VolatileSoonestExpiryFirst,
    ),
    (EvictionPolicy::AllKeysLru, Contract::AllKeysOldestLruFirst),
];

/// Seam entry point being exercised.
#[derive(Debug, Clone, Copy)]
enum Path {
    Peek,
    Pop,
}

const BASE_MS: u64 = 2_000_000_000;
const N: u64 = 12;
/// Keys deleted outside the policy once the first victim has been selected.
const EXTERNAL_DELETES: [&[u8]; 4] = [b"c01", b"c02", b"c08", b"hc"];

fn ckey(i: u64) -> Vec<u8> {
    format!("c{i:02}").into_bytes()
}

/// Fixed population. `c{i}` is written at second `(5 i) mod 12`, even keys
/// carry an expiry at offset `(7 i) mod 12`, `hc`/`zc` are newer collection
/// keys without TTL, `c03` is read last (newest LRU clock) and `c04`'s TTL is
/// moved later after insertion.
fn populate(eng: &Engine) {
    for i in 0..N {
        eng.set_clock_ms(BASE_MS + ((i * 5) % N) * 1_000);
        let expiry_ms = (i % 2 == 0).then(|| BASE_MS + 50_000_000 + ((i * 7) % N) * 1_000);
        let r = eng.set(
            &ckey(i),
            b"v",
            SetOptions {
                expiry_ms,
                ..SetOptions::default()
            },
        );
        assert_eq!(r, Ok((true, None)));
    }
    eng.set_clock_ms(BASE_MS + 20_000);
    assert_eq!(eng.hset(b"hc", &[(b"f", b"v")]), Ok(1));
    assert_eq!(eng.zadd(b"zc", &[(1.0, b"m")]), Ok(1));
    assert!(eng.pexpire_at(b"c04", BASE_MS + 60_000_000));
    eng.set_clock_ms(BASE_MS + 30_000);
    assert_eq!(eng.get(b"c03"), Ok(Some(b"v".to_vec())));
    eng.set_clock_ms(BASE_MS + 40_000);
}

fn all_keys() -> BTreeSet<Vec<u8>> {
    let mut keys: BTreeSet<Vec<u8>> = (0..N).map(ckey).collect();
    keys.insert(b"hc".to_vec());
    keys.insert(b"zc".to_vec());
    keys
}

fn ttl_keys() -> BTreeSet<Vec<u8>> {
    (0..N).filter(|i| i % 2 == 0).map(ckey).collect()
}

#[derive(Debug)]
struct Victim {
    key: Vec<u8>,
    shard: usize,
    lru24: u32,
    expiry_ms: Option<u64>,
}

/// Drains every shard through `path`, deleting each victim, and applies
/// [`EXTERNAL_DELETES`] right after the first victim. Returns the victims and
/// the keys removed by the external deletes.
fn drain(eng: &Engine, path: Path) -> (Vec<Victim>, BTreeSet<Vec<u8>>) {
    let mut victims: Vec<Victim> = Vec::new();
    let mut external = BTreeSet::new();
    for sid in 0..eng.shard_count() {
        for _ in 0..1_000 {
            let picked = eng.with_eviction_view(sid, |sel, view| match path {
                Path::Peek => sel.peek(view).map(|c| c.key().to_vec()),
                Path::Pop => loop {
                    let mut key = None;
                    match sel.pop(view, |k| key = Some(k.to_vec())) {
                        Popped::Victim => break key,
                        Popped::Skip => {}
                        Popped::Exhausted => break None,
                    }
                },
            });
            let Some(key) = picked else {
                break;
            };
            let (lru24, expiry_ms) = eng
                .eviction_meta(&key)
                .unwrap_or_else(|| panic!("{path:?} selected missing key {key:?}"));
            assert_eq!(eng.shard_of(&key), sid, "victim from another shard");
            assert_eq!(eng.del(&[&key]), 1);
            victims.push(Victim {
                key,
                shard: sid,
                lru24,
                expiry_ms,
            });
            if victims.len() == 1 {
                for k in EXTERNAL_DELETES {
                    if eng.del(&[k]) == 1 {
                        external.insert(k.to_vec());
                    }
                }
            }
        }
    }
    (victims, external)
}

/// Checks uniqueness, external deletes and per-shard order, and returns
/// `(selected, eligible)` key sets for the caller to compare.
fn check_contract(
    contract: Contract,
    victims: &[Victim],
    external: &BTreeSet<Vec<u8>>,
) -> (BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>) {
    let selected: Vec<Vec<u8>> = victims.iter().map(|v| v.key.clone()).collect();
    let unique: BTreeSet<Vec<u8>> = selected.iter().cloned().collect();
    assert_eq!(unique.len(), selected.len(), "a key was selected twice");
    assert!(
        unique.is_disjoint(external),
        "selected a key deleted outside the policy"
    );
    let eligible = match contract {
        Contract::NeverEvicts => BTreeSet::new(),
        Contract::VolatileSoonestExpiryFirst => ttl_keys(),
        Contract::AllKeysOldestLruFirst => all_keys(),
    };
    let expected: BTreeSet<Vec<u8>> = eligible.difference(external).cloned().collect();

    for pair in victims.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if a.shard != b.shard {
            continue;
        }
        match contract {
            Contract::NeverEvicts => unreachable!("no victims under NeverEvicts"),
            Contract::VolatileSoonestExpiryFirst => {
                let (ea, eb) = (a.expiry_ms.expect("ttl"), b.expiry_ms.expect("ttl"));
                assert!(ea <= eb, "expiry order {:?} then {:?}", a, b);
            }
            Contract::AllKeysOldestLruFirst => {
                assert!(a.lru24 <= b.lru24, "lru order {:?} then {:?}", a, b);
            }
        }
    }
    if contract == Contract::VolatileSoonestExpiryFirst {
        assert!(victims.iter().all(|v| v.expiry_ms.is_some()));
    }
    (unique, expected)
}

fn run(
    policy: EvictionPolicy,
    contract: Contract,
    shards: usize,
    path: Path,
) -> (BTreeSet<Vec<u8>>, BTreeSet<Vec<u8>>) {
    let eng = Engine::new(EngineConfig {
        max_memory: usize::MAX / 2,
        eviction_policy: policy,
        shards,
    });
    populate(&eng);
    let (victims, external) = drain(&eng, path);
    check_contract(contract, &victims, &external)
}

#[test]
fn every_registered_policy_conforms() {
    for &(policy, contract) in REGISTRY {
        for shards in [1, 4] {
            for path in [Path::Peek, Path::Pop] {
                let (selected, eligible) = run(policy, contract, shards, path);
                assert_eq!(
                    selected, eligible,
                    "{policy:?} shards={shards} {path:?}: selected set differs from eligible set"
                );
            }
        }
    }
}

#[test]
fn selector_capabilities_match_contract() {
    for &(policy, contract) in REGISTRY {
        let sel = Selector::for_policy(policy);
        assert_eq!(
            sel.evicts(),
            contract != Contract::NeverEvicts,
            "{policy:?}"
        );
        if contract == Contract::AllKeysOldestLruFirst {
            assert!(
                sel.tracks_lru(),
                "{policy:?} orders by LRU but does not track it"
            );
        }
    }
}

#[test]
fn registry_covers_every_policy() {
    // Exhaustive: a new `EvictionPolicy` variant fails to compile here until
    // it is listed, which is the reminder to add its `REGISTRY` row.
    let all = [
        EvictionPolicy::NoEviction,
        EvictionPolicy::VolatileTtl,
        EvictionPolicy::AllKeysLru,
    ];
    for p in all {
        match p {
            EvictionPolicy::NoEviction
            | EvictionPolicy::VolatileTtl
            | EvictionPolicy::AllKeysLru => {}
        }
        assert!(
            REGISTRY.iter().any(|(r, _)| *r == p),
            "{p:?} not registered"
        );
    }
}

/// The fixture must actually distinguish the orders the contracts check:
/// key order, LRU order and expiry order all differ.
#[test]
fn fixture_orders_are_distinct() {
    let eng = Engine::new(EngineConfig {
        max_memory: usize::MAX / 2,
        eviction_policy: EvictionPolicy::AllKeysLru,
        shards: 1,
    });
    populate(&eng);
    let by = |f: &dyn Fn(u32, Option<u64>) -> u64, keys: BTreeSet<Vec<u8>>| {
        let mut v: Vec<(u64, Vec<u8>)> = keys
            .into_iter()
            .map(|k| {
                let (l, e) = eng.eviction_meta(&k).expect("present");
                (f(l, e), k)
            })
            .collect();
        v.sort();
        v.into_iter().map(|(_, k)| k).collect::<Vec<_>>()
    };
    let key_order: Vec<Vec<u8>> = ttl_keys().into_iter().collect();
    let lru_order = by(&|l, _| u64::from(l), ttl_keys());
    let exp_order = by(&|_, e| e.expect("ttl"), ttl_keys());
    assert_ne!(key_order, lru_order);
    assert_ne!(key_order, exp_order);
    assert_ne!(lru_order, exp_order);
    // The read refreshed `c03` past every write; the moved TTL is the latest.
    let all_lru = by(&|l, _| u64::from(l), all_keys());
    assert_eq!(all_lru.last().map(Vec::as_slice), Some(&b"c03"[..]));
    assert_eq!(exp_order.last().map(Vec::as_slice), Some(&b"c04"[..]));
}
