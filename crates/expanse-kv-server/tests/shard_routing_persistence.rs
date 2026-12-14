//! Shard routing never reaches the persisted formats (`docs/PRD.md` §3.4).
//!
//! For every pair of [`ShardRouting`] policies, data saved by a server running
//! one policy (binary snapshot via `SAVE`, compacted AOF via `BGREWRITEAOF`)
//! loads into a server running the other with an identical keyspace. The
//! snapshot and rewritten AOF files are also byte-identical across policies,
//! because both are written in global key order.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use expanse_kv::config::ServerConfig;
use expanse_kv::router::{ConnState, ServerState};
use expanse_kv_engine::{EngineConfig, ShardRouting};

/// Engine clock pinned for deterministic `PTTL` (later than wall-clock time,
/// so keys stay live while files load under the wall clock).
const FIXED_CLOCK_MS: u64 = 1_900_000_000_000;

fn temp_dir(label: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "expanse-kv-routing-{label}-{}-{id}",
        std::process::id()
    ));
    if dir.exists() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn exec(state: &ServerState, args: &[&[u8]]) -> Vec<u8> {
    let mut conn = ConnState::new(true);
    let mut reader = state.engine.reader();
    let mut out = Vec::new();
    state.handle_command(args, &mut conn, &mut reader, &mut out);
    state.finalize_batch_aof(&mut conn, &mut out);
    out
}

fn config(routing: ShardRouting, snapshot: Option<&Path>, aof: Option<&Path>) -> ServerConfig {
    ServerConfig {
        engine: EngineConfig {
            shards: 16,
            ..EngineConfig::default()
        },
        shard_routing: routing,
        snapshot_path: snapshot.map(Path::to_path_buf),
        aof_path: aof.map(Path::to_path_buf),
        ..ServerConfig::default()
    }
}

fn open(cfg: &ServerConfig) -> ServerState {
    let state = ServerState::from_config(cfg).unwrap();
    assert_eq!(state.engine.shard_routing(), cfg.shard_routing);
    state.engine.set_clock_ms(FIXED_CLOCK_MS);
    state
}

/// Every type, TTLs, and keys whose leading bytes spread over several range
/// shards as well as several hash shards.
fn populate(state: &ServerState) {
    for i in 0..60u32 {
        let k = format!("{}key:{i:03}", char::from(b'0' + (i % 75) as u8));
        assert_eq!(exec(state, &[b"SET", k.as_bytes(), b"v"]), b"+OK\r\n");
    }
    assert_eq!(
        exec(state, &[b"SET", b"\x00bin", b"\x00\xff", b"PX", b"500000"]),
        b"+OK\r\n"
    );
    assert_eq!(exec(state, &[b"SET", b"\xffhigh", b"x"]), b"+OK\r\n");
    assert_eq!(exec(state, &[b"INCRBY", b"ctr", b"10"]), b":10\r\n");
    assert_eq!(
        exec(state, &[b"HSET", b"h", b"f1", b"a", b"f2", b"b"]),
        b":2\r\n"
    );
    assert_eq!(
        exec(state, &[b"ZADD", b"z", b"1.5", b"m1", b"-2", b"m2"]),
        b":2\r\n"
    );
    assert_eq!(exec(state, &[b"SETBIT", b"bm", b"77", b"1"]), b":0\r\n");
    assert_eq!(exec(state, &[b"PEXPIRE", b"h", b"900000"]), b":1\r\n");
}

/// Every key with its type, value and TTL, in key order, read through
/// commands.
fn dump(state: &ServerState) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::new();
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let page = state.engine.scan(cursor.as_deref(), b"", 64);
        for key in page.items {
            let mut v = exec(state, &[b"TYPE", &key]);
            let read: Vec<&[u8]> = match v.as_slice() {
                b"+hash\r\n" => vec![b"HGETALL", &key],
                b"+zset\r\n" => vec![b"ZRANGE", &key, b"0", b"-1", b"WITHSCORES"],
                b"+string\r\n" if key == b"bm" => vec![b"BITCOUNT", &key],
                _ => vec![b"GET", &key],
            };
            v.extend(exec(state, &read));
            v.extend(exec(state, &[b"PTTL", &key]));
            out.push((key, v));
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            return out;
        }
    }
}

#[test]
fn snapshot_saved_under_one_routing_loads_identically_under_every_routing() {
    let mut files = Vec::new();
    let mut reference: Option<Vec<(Vec<u8>, Vec<u8>)>> = None;
    for &save in ShardRouting::ALL {
        let dir = temp_dir("snap");
        let path = dir.join("dump.snap");
        let live = open(&config(save, Some(&path), None));
        populate(&live);
        live.save_snapshot().unwrap();
        let expected = dump(&live);
        assert_eq!(expected.len(), 66, "save={save}");
        if let Some(r) = &reference {
            assert_eq!(&expected, r, "save={save}: live keyspace");
        }
        reference = Some(expected.clone());
        files.push(std::fs::read(&path).unwrap());
        drop(live);

        for &load in ShardRouting::ALL {
            let loaded = open(&config(load, Some(&path), None));
            assert_eq!(dump(&loaded), expected, "save={save} load={load}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
    assert!(files[0].len() > 8);
    for (f, &r) in files.iter().zip(ShardRouting::ALL) {
        assert_eq!(f, &files[0], "snapshot bytes differ under {r}");
    }
}

#[test]
fn aof_written_under_one_routing_replays_identically_under_every_routing() {
    let mut files = Vec::new();
    for &save in ShardRouting::ALL {
        let dir = temp_dir("aof");
        let path = dir.join("appendonly.aof");
        let live = open(&config(save, None, Some(&path)));
        populate(&live);
        let expected = dump(&live);

        // The raw command log, then the compacted rewrite.
        for phase in ["log", "rewrite"] {
            if phase == "rewrite" {
                live.rewrite_aof().unwrap();
            }
            let copy = dir.join(format!("{phase}.aof"));
            std::fs::copy(&path, &copy).unwrap();
            for &load in ShardRouting::ALL {
                let loaded = open(&config(load, None, Some(&copy)));
                assert_eq!(
                    dump(&loaded),
                    expected,
                    "save={save} load={load} phase={phase}"
                );
            }
        }
        files.push(std::fs::read(&path).unwrap());
        drop(live);
        std::fs::remove_dir_all(&dir).unwrap();
    }
    assert!(!files[0].is_empty());
    for (f, &r) in files.iter().zip(ShardRouting::ALL) {
        assert_eq!(f, &files[0], "rewritten AOF bytes differ under {r}");
    }
}
