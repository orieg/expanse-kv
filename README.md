# expanse-kv

A memory-safe (`#![forbid(unsafe_code)]`), multi-threaded, in-memory key-value
store and cache that speaks the Redis wire protocol (RESP2 and RESP3 over TCP
and TLS 1.3), indexed by the
[`expanse-trie`](https://github.com/orieg/expanse) radix trie.

> **Status: Phases 0–4 implemented, tested, and measured.**
> The `expanse-kv` server binary, `no_std` RESP2/RESP3 core, 16-shard ordered
> radix-trie engine with optimistic SeqLock inline slab, CRC64 snapshots, and
> crash-safe AOF persistence are implemented and gated by CI.

## Highlights

- **Drop-in RESP2/RESP3 over TCP & TLS 1.3:** Strings, Hashes, Sorted Sets
  (`BYSCORE`, `BYLEX`, `REV`, `LIMIT`), Sparse Bitmaps, TTL expiry & eviction
  (`noeviction`, `volatile-ttl`, `allkeys-lru`), `MULTI`/`EXEC`/`DISCARD`,
  `AUTH`, `SAVE`/`BGSAVE`, `BGREWRITEAOF`, and Prometheus `/metrics`. Passes
  `50/50 (100%)` of the scoped upstream Valkey Tcl compatibility suite
  ([`results/phase3/compat_tcl.md`](results/phase3/compat_tcl.md)).
- **Core-isolated 8-physical-core comparative results**
  *(measured: AMD Ryzen 9 9955HX 16-Core Processor, `N = 1,000,000`
  prefix-structured keys, `64 B` values, `replicates = 5`; full report in
  [`results/phase3/fair_comparative.md`](results/phase3/fair_comparative.md))*:
  - **Memory density (`workload: populate_1m_set`):** `172.5 B/key` (`164.5 MiB`)
    vs 8-shard `Valkey 8.1.12` `272.6 B/key` (`260.0 MiB`) and 8-core
    `Dragonfly v2.1` (`io_uring`) `203.6 B/key` (`194.1 MiB`).
  - **Prefix scan (`workload: prefix_scan`):** `9.481 ms` `[9.117, 10.235]` vs
    8-shard `Valkey` `29.004 ms` `[28.930, 29.059]` and 8-core `Dragonfly`
    `93.592 ms` `[92.911, 94.184]`.
  - **95/5 Zipfian `s=0.99` (`workload: rw95_zipf_c32_p16`):** `12.489 Mops/s`
    `[11.452, 12.953]` (`p99 45.83 us` `[44.97, 46.42]`) vs `Valkey`
    `11.717 Mops/s` `[11.681, 11.745]` (`p99 56.65 us`) and `Dragonfly`
    `5.617 Mops/s` `[5.602, 5.628]` (`p99 128.56 us`).
  - **100% GET uniform (`workload: read100_c32_p64`):** `13.013 Mops/s`
    `[12.887, 13.137]` (`p99 161.68 us` `[161.32, 162.03]`) vs `Valkey`
    `13.461 Mops/s` `[13.409, 13.598]` (`p99 190.79 us`) and `Dragonfly`
    `7.181 Mops/s` `[6.235, 7.941]` (`p99 700.34 us`).
  - **Incumbent winning regime (`workload: populate_1m_set`):** 8-shard
    `Valkey` leads 100% new-key bulk `SET` populate (`9.71 Mops/s` vs
    `expanse-kv` `5.38 Mops/s` and `Dragonfly` `5.43 Mops/s`).
- **Crash-safe persistence:** 1M-command AOF replay (100% CRC64 match), 73/73
  `SIGKILL` tail truncations with zero acknowledged-write loss under
  `fsync=always`, and 64/64 snapshot single-bit corruptions rejected
  ([`results/phase4/persist_gate.md`](results/phase4/persist_gate.md)).

## Quick Start

```bash
# Build and run the server
cargo build --release --bin expanse-kv
./target/release/expanse-kv serve --bind 127.0.0.1 --port 6379 --metrics-port 9121
```

Optional persistence and TLS 1.3 flags:

```bash
./target/release/expanse-kv serve \
  --port 6379 \
  --aof ./data/appendonly.aof --fsync everysec \
  --snapshot ./data/dump.ekvs \
  --tls-cert ./certs/server.pem --tls-key ./certs/server.key
```

## Benchmarking & Verification

```bash
# Run full local CI mirror (fmt, clippy, tests, no_std, docs, discipline)
scripts/gate.sh

# Run the reusable core-isolated equal-core comparative suite (Linux)
scripts/bench_comparative.sh --cores 8 --n-keys 1000000 --replicates 5
```

## Documentation

| If you want to… | Read |
| :--- | :--- |
| Understand the scope, design and phase gates | [`docs/PRD.md`](docs/PRD.md) |
| Work in this repository, as an agent or a person | [`AGENTS.md`](AGENTS.md) |
| Know what CI checks and how the gates are wired | [`docs/CI.md`](docs/CI.md) |
| Inspect the 8-core comparative benchmark report | [`results/phase3/fair_comparative.md`](results/phase3/fair_comparative.md) |
| Inspect upstream Tcl compatibility results | [`results/phase3/compat_tcl.md`](results/phase3/compat_tcl.md) |
| Inspect Phase 4 persistence gate results | [`results/phase4/persist_gate.md`](results/phase4/persist_gate.md) |
| Contribute | [`CONTRIBUTING.md`](CONTRIBUTING.md) |
| Report a vulnerability | [`SECURITY.md`](SECURITY.md) |

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
