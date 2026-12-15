//! Characterization of key-to-shard routing (`docs/PRD.md` §3.4).
//!
//! Pins the exact shard index the default engine assigns to a fixed set of
//! keys at several configured shard counts, a digest of the index sequence
//! over a larger population, and the observable command results that depend
//! on routing (`SCAN` completeness and order, `MSET` / `MGET` / `DEL` across
//! shards).
//!
//! The expected values were recorded from the implementation that predates the
//! shard-routing seam. Any change to them is a behaviour change of the default
//! routing, not a refactor: keys would land on different shards, which changes
//! per-shard lock contention and eviction start shards.

use expanse_kv_engine::{Engine, EngineConfig, SetOptions};

/// Fixed keys covering the empty key, single bytes, NUL and `0xFF`, and the
/// 8 / 9 / 16 / 24 / 37-byte lengths that exercise the word-at-a-time loop.
fn fixed_keys() -> Vec<&'static [u8]> {
    vec![
        b"",
        b"a",
        b"\x00",
        b"\xff",
        b"foo",
        b"user:1",
        b"12345678",
        b"123456789",
        b"session:00000042",
        b"acct:0000:id:00000000042",
        b"org:0000:user:00000000:sess:000000042",
        b"bin\x00\x01key",
    ]
}

fn engine(shards: usize) -> Engine {
    Engine::new(EngineConfig {
        shards,
        ..EngineConfig::default()
    })
}

/// FNV-1a 64 over the little-endian shard indices of `key:{0..10_000}`.
fn route_digest(eng: &Engine) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for i in 0..10_000u32 {
        let sid = eng.shard_idx_for_key(format!("key:{i}").as_bytes()) as u64;
        for b in sid.to_le_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    h
}

#[test]
fn default_routing_pins_exact_shard_index_per_key_and_shard_count() {
    // (configured shards, expected index of each fixed key, digest)
    let table: &[(usize, [usize; 12], u64)] = &[
        (1, [0; 12], 0x9b85_a68c_7829_4d25),
        (
            2,
            [0, 1, 0, 1, 1, 1, 0, 1, 0, 1, 1, 0],
            0x1c02_9c51_2e2b_3be4,
        ),
        // A non-power-of-two count rounds up to the next power of two.
        (
            3,
            [0, 1, 0, 1, 1, 3, 0, 3, 0, 1, 3, 2],
            0x6dd8_a232_dddc_5024,
        ),
        (
            4,
            [0, 1, 0, 1, 1, 3, 0, 3, 0, 1, 3, 2],
            0x6dd8_a232_dddc_5024,
        ),
        (
            8,
            [0, 1, 0, 1, 5, 7, 4, 7, 0, 1, 7, 2],
            0x7974_af95_6079_b1a0,
        ),
        (
            16,
            [0, 1, 0, 9, 13, 15, 12, 15, 8, 1, 15, 2],
            0xee9e_9da1_4c12_80a8,
        ),
        (
            64,
            [0, 17, 32, 57, 45, 63, 60, 31, 8, 1, 63, 2],
            0xa6c4_bb7d_2cc1_ce08,
        ),
        (
            1024,
            [0, 657, 864, 121, 173, 447, 892, 671, 968, 449, 255, 386],
            0x1dd9_0edd_7434_387d,
        ),
    ];
    for &(shards, expected, digest) in table {
        let eng = engine(shards);
        let got: Vec<usize> = fixed_keys()
            .iter()
            .map(|k| eng.shard_idx_for_key(k))
            .collect();
        assert_eq!(got, expected, "shards={shards}: per-key shard index");
        assert_eq!(route_digest(&eng), digest, "shards={shards}: route digest");
    }
}

#[test]
fn default_routing_pins_per_shard_population_at_sixteen_shards() {
    let eng = engine(16);
    let mut counts = [0usize; 16];
    for i in 0..10_000u32 {
        counts[eng.shard_idx_for_key(format!("key:{i}").as_bytes())] += 1;
    }
    assert_eq!(
        counts,
        [
            619, 625, 608, 623, 595, 656, 614, 629, 583, 606, 624, 625, 647, 637, 647, 662
        ]
    );
}

/// Mixed key shapes, deliberately inserted out of order.
fn population() -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    for i in (0..200u32).rev() {
        keys.push(format!("user:{i:04}").into_bytes());
        keys.push(format!("sess:{:08}", i * 7919).into_bytes());
    }
    for b in 0u8..=255 {
        if b % 5 == 0 {
            keys.push(vec![b, b'x', b]);
        }
    }
    keys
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
fn scan_returns_every_key_once_in_byte_order_at_every_shard_count() {
    let keys = population();
    let mut sorted = keys.clone();
    sorted.sort();
    let mut user_sorted: Vec<Vec<u8>> = sorted
        .iter()
        .filter(|k| k.starts_with(b"user:"))
        .cloned()
        .collect();
    user_sorted.sort();
    assert_eq!(sorted.len(), 452);
    assert_eq!(user_sorted.len(), 200);

    for shards in [1usize, 2, 4, 16, 64] {
        let eng = engine(shards);
        for k in &keys {
            eng.set(k, k, SetOptions::default()).unwrap();
        }
        for count in [1usize, 7, 1_000] {
            assert_eq!(
                full_scan(&eng, b"", count),
                sorted,
                "shards={shards} count={count}"
            );
            assert_eq!(
                full_scan(&eng, b"user:", count),
                user_sorted,
                "shards={shards} count={count} prefix"
            );
        }
    }
}

#[test]
fn multi_key_commands_span_shards_with_fixed_results() {
    for shards in [1usize, 4, 16] {
        let eng = engine(shards);
        let owned: Vec<(Vec<u8>, Vec<u8>)> = (0..40u32)
            .map(|i| {
                (
                    format!("mk:{i}").into_bytes(),
                    format!("v{}", i * 3).into_bytes(),
                )
            })
            .collect();
        let pairs: Vec<(&[u8], &[u8])> = owned
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        eng.mset(&pairs).unwrap();
        // The 40 keys reach more than one shard whenever there is more than one.
        let used: std::collections::BTreeSet<usize> = owned
            .iter()
            .map(|(k, _)| eng.shard_idx_for_key(k))
            .collect();
        assert_eq!(used.len() > 1, shards > 1, "shards={shards}");

        let got = eng.mget(&[b"mk:0", b"missing", b"mk:39", b"mk:17", b"mk:39"]);
        assert_eq!(
            got,
            vec![
                Some(b"v0".to_vec()),
                None,
                Some(b"v117".to_vec()),
                Some(b"v51".to_vec()),
                Some(b"v117".to_vec()),
            ],
            "shards={shards}"
        );
        // A repeated key is deleted once; a missing key counts zero.
        assert_eq!(
            eng.del(&[b"mk:1", b"mk:2", b"nope", b"mk:1", b"mk:30"]),
            3,
            "shards={shards}"
        );
        assert_eq!(eng.dbsize(), 37, "shards={shards}");
        assert_eq!(
            eng.mget(&[b"mk:1", b"mk:3", b"mk:30"]),
            vec![None, Some(b"v9".to_vec()), None],
            "shards={shards}"
        );
    }
}
