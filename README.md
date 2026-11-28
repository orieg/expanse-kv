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
  prefix-structured keys, `64 B` inline + `256 B` overflow values,
  `replicates = 10`, commit `1ae2d5c`; full report in
  [`results/phase3/fair_comparative.md`](results/phase3/fair_comparative.md))*:
  - **Memory density (`workload: populate_1m_set`):** `172.4 B/key` (`164.4 MiB`)
    vs 8-shard `Valkey 8.1.12` `272.6 B/key` (`260.0 MiB`) and 8-core
    `Dragonfly v2.1` (`io_uring`) `203.4 B/key` (`194.0 MiB`).
  - **Prefix scan (`workload: prefix_scan`):** `9.490 ms` `[9.135, 9.940]` vs
    8-shard `Valkey` `28.984 ms` `[28.757, 29.227]` and 8-core `Dragonfly`
    `92.956 ms` `[92.746, 93.329]`.
  - **95/5 Zipfian `s=0.99` routed (`workload: rw95_zipf_c32_p16`):**
    `12.445 Mops/s` `[12.241, 12.626]` (`p99 45.37 us` `[45.22, 45.47]`) vs
    8-shard `Valkey` `2.754 Mops/s` `[2.750, 2.760]` (`p99 323.71 us`) and
    `Dragonfly` `5.577 Mops/s` `[5.501, 5.603]` (`p99 129.43 us`).
  - **100% GET uniform (`workload: read100_c32_p64`):** `12.986 Mops/s`
    `[12.713, 13.155]` (`p99 161.71 us` `[161.47, 161.90]`) vs `Valkey`
    `13.570 Mops/s` `[13.518, 13.623]` (`p99 191.33 us`) and `Dragonfly`
    `8.044 Mops/s` `[7.976, 8.123]` (`p99 377.05 us`).
  - **95/5 overflow `256 B` (`workload: rw95_256b_c32_p16`):** `7.733 Mops/s`
    `[7.671, 7.789]` (`p99 72.67 us` `[72.56, 72.82]`) vs `Valkey`
    `8.396 Mops/s` `[8.356, 8.431]` (`p99 83.90 us`) and `Dragonfly`
    `5.017 Mops/s` `[4.981, 5.066]` (`p99 146.43 us`).
  - **Incumbent winning regime (`workload: populate_1m_set`):** 8-shard
    `Valkey` leads 100% new-key bulk `SET` populate (`9.90 Mops/s` vs
    `expanse-kv` `5.03 Mops/s` and `Dragonfly` `5.43 Mops/s`).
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
