# expanse-kv

A memory-safe (`#![forbid(unsafe_code)]`), multi-threaded, in-memory key-value
store and cache that speaks the Redis wire protocol (RESP2 and RESP3 over TCP
and TLS 1.3), indexed by the
[`expanse-trie`](https://github.com/orieg/expanse) radix trie.

> **Status: Phases 0–4 implemented, tested, and measured.**
> The `expanse-kv` server binary, `no_std` RESP2/RESP3 core, 16-shard ordered
> radix-trie engine with optimistic SeqLock inline slab, CRC64 snapshots, and
> AOF persistence (`always`/`everysec`/`no` fsync policies) are implemented and
> gated by CI.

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
  `replicates = 20` across 4 interleaved arm-order blocks, clean `main` commit
  `68ad966`; pre-registration in
  [`results/phase3/fair_comparative_prereg.md`](results/phase3/fair_comparative_prereg.md),
  full report in
  [`results/phase3/fair_comparative.md`](results/phase3/fair_comparative.md))*:
  - **Memory density (`workload: populate_1m_set` & `10M` sweep):** At `N = 1M`
    (`64 B`), fixed process baselines dominate total RSS: `expanse-kv` `172.3 B/key`
    (`164.4 MiB`) vs 8-shard `Valkey 8.1.12` `272.3 B/key` (`259.7 MiB`) and
    8-core `Dragonfly v2.1` (`io_uring`) `203.5 B/key` (`194.1 MiB`) (`G6 PASS`).
    Across the extended `50k..10M` (`64 B`, single-sample descriptive sweep on
    prefix-structured keys, `8149223`,
    [`results/phase3/zipf_control_and_mem10m.md`](results/phase3/zipf_control_and_mem10m.md)),
    marginal RSS (`1M -> 10M`) is `159.7 B/key` (`expanse-kv`), `165.4 B/key`
    (`Valkey 8`), and `132.5 B/key` (`Dragonfly`), so Dragonfly overtakes
    `expanse-kv` between `1M` and `5M` keys (`139.6` vs `161.0` vs `176.0 B/key`
    at `10M`).
  - **Prefix scan (`workload: prefix_scan`):** `9.587 ms` `[9.368, 9.838]` vs
    8-shard `Valkey` `28.779 ms` `[28.612, 28.946]` (`3.00x` `[2.92, 3.07]`,
    `G4 PASS`) and 8-core `Dragonfly` `93.847 ms` `[93.387, 94.561]` (`9.79x`
    `[9.54, 9.99]`, `G5 PASS`).
  - **95/5 Zipfian `s=0.99` (`workload: rw95_zipf_c32_p16`):** Direct
    `expanse-kv` `12.215 Mops/s` `[12.067, 12.392]` vs `Dragonfly` `5.522 Mops/s`
    `[5.483, 5.569]` (`2.21x` `[2.18, 2.24]`, `G3 PASS`) and 8-shard `Valkey`
    `8.467 Mops/s` `[8.370, 8.591]` (`1.44x` `[1.42, 1.46]`; pre-registered
    `>= 1.50x` gate `G2 FAIL`). In the same-client routed control (`8149223`,
    8-port bounded-channel client, end-to-end latency including channel wait),
    `expanse-kv` measures `11.059 Mops/s` `[10.991, 11.158]` (`p99 346.24 us`
    `[340.15, 351.66]`) vs `Valkey` `8.845 Mops/s` `[8.796, 8.874]`
    (`p99 419.85 us` `[418.09, 422.07]`): `1.25x` `[1.24, 1.26]` (4-block `t`
    `[1.21, 1.29]`). The `expanse_routed / expanse_direct` client-overhead
    diagnostic is `INTERMEDIATE` (`0.90x`, 4-block `t` `[0.83, 0.97]`), with
    co-resident background activity (`10–25%` of a core) noted in the control
    report.
  - **100% GET uniform (`workload: read100_c32_p64`):** `13.011 Mops/s`
    `[12.862, 13.111]` (`p99 161.81 us` `[161.52, 162.08]`) vs `Valkey`
    `13.435 Mops/s` `[13.390, 13.478]` (`0.97x` `[0.96, 0.98]`, `p99 192.60 us`)
    and `Dragonfly` `8.082 Mops/s` `[8.028, 8.137]` (`1.61x` `[1.59, 1.63]`,
    `G1 PASS`).
  - **95/5 overflow `256 B` (`workload: rw95_256b_c32_p16`):** `7.648 Mops/s`
    `[7.595, 7.699]` (`p99 73.63 us` `[73.36, 73.90]`) vs `Valkey`
    `8.346 Mops/s` `[8.291, 8.425]` (`0.92x` `[0.91, 0.92]`, `p99 84.33 us`)
    and `Dragonfly` `4.949 Mops/s` `[4.918, 4.985]` (`1.54x` `[1.53, 1.55]`).
  - **Incumbent winning regime (`workload: populate_1m_set`):** 8-shard
    `Valkey` leads 100% new-key bulk `SET` populate (`9.80 Mops/s` vs
    `expanse-kv` `5.03 Mops/s` and `Dragonfly` `5.43 Mops/s`), uniform
    `100% GET`, and `256 B` overflow throughput.
- **Crash-safe persistence (`fsync=always`):** 1M-command AOF replay (100% CRC64
  match), 73/73 simulated file tail-cut truncations with zero acknowledged-write
  loss under `fsync=always` only, and 64/64 snapshot single-bit corruptions
  rejected ([`results/phase4/persist_gate.md`](results/phase4/persist_gate.md)).
  - **AOF-on write cost (`workload: rw50_c32_p16`, `N = 50,000`, 32C, `P = 16`,
    `n = 20`, measured: AMD Ryzen 9 9955HX 16-Core Processor, `34954a1`;
    [`results/phase4/aof_order_bench.md`](results/phase4/aof_order_bench.md)):**
    `fsync=everysec` measures `4.131 Mops/s` `[4.106, 4.162]` (4-block `t`
    `[4.043, 4.219]`), `1.18x` `[1.17, 1.20]` over PR `#74` (`3.494 Mops/s`) and
    `0.50x` `[0.49, 0.50]` of the racy pre-PR `#74` arm (`8.270 Mops/s`, which
    did not guarantee apply==log order and is not a safe configuration to revert
    to); `fsync=always` measures `11,458.2 ops/s` `[9,651.0, 12,224.0]`
    (`2.31x` `[2.03, 2.62]`, 4-block `t` `[1.50, 3.17]`, over PR `#74` via
    coalesced group commit; block 3 had co-resident CI-runner/network load).
    This buys strict per-key apply==log order across all 21 mutating commands
    and cross-key causal prefix ordering.
  - **Current AOF semantics & Redis differences (full details in
    [`docs/PRD.md`](docs/PRD.md) §4):**
    - **Per-policy durability bounds (differs from Redis/Valkey):** Under
      `fsync=everysec` and `fsync=no`, acknowledged writes wait in a 256 KiB
      user-space `BufWriter` rather than issuing `write(2)` before replying
      (unlike Redis/Valkey). All time bounds below are **best-effort** and
      **void while the AOF is in a latched fault state**:
      - `fsync=always`: zero acknowledged-write loss on process `SIGKILL` or
        power loss (flushes and calls `sync_data()` before replying).
      - `fsync=everysec`: best-effort ~1 s loss window on both process
        `SIGKILL` and power/kernel loss (flushed and synced by the 1 s
        background tick, buffer fill, or 4,096-write 1 s check).
      - `fsync=no`: best-effort ~1 s loss window on process `SIGKILL` (the 1 s
        background tick flushes buffered bytes to the OS page cache via
        `write(2)` without calling `sync_data()`) and OS-managed/unbounded loss
        window on power/kernel loss.
    - A failed AOF append or sync of a write returns an error to that client
      while leaving the in-memory mutation applied; a flush or sync failure in
      the 1 s background tick latches the fault without returning an error to
      earlier acknowledged writes (which may be lost on restart). In both cases
      the AOF latches a faulted state so later writes are rejected before
      modifying memory and cannot append past a gap or partial frame (reads
      remain available; `BGREWRITEAOF` rewrites a clean log and clears the
      fault).
    - `maxmemory` eviction deletes are logged to the AOF as explicit `DEL`
      commands in apply order (since `#105`). Passive/active TTL expiry deletes
      remain unlogged and are reproduced deterministically via absolute
      `PXAT`/`PEXPIREAT` timestamps.
    - Non-empty mutating `MULTI`/`EXEC` transactions are framed in enclosing
      `MULTI` ... `EXEC` records in the AOF; replay discards incomplete
      trailing `MULTI` blocks atomically and rejects nested or stray
      transaction markers.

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

Mutual TLS is opt-in: add `--tls-client-ca ./certs/client-ca.pem` to require a
client certificate signed by that CA, and `--tls-client-auth optional` to also
accept clients that present none.

> **Note:** `--fsync everysec` carries a best-effort ~1 s acknowledged-write
> loss window on both process `SIGKILL` and power loss (void while the AOF is
> faulted). Use `--fsync always` if zero acknowledged-write loss across process
> `SIGKILL` is required.

## Benchmarking & Verification

```bash
# Run full local CI mirror (fmt, clippy, tests, no_std, docs, discipline)
scripts/gate.sh

# Run the reusable core-isolated equal-core comparative suite (Linux)
scripts/bench_comparative.sh --cores 8 --n-keys 1000000 --blocks 4 --reps-per-block 5
```

## Documentation

| If you want to… | Read |
| :--- | :--- |
| Understand the scope, design and phase gates | [`docs/PRD.md`](docs/PRD.md) |
| Work in this repository, as an agent or a person | [`AGENTS.md`](AGENTS.md) |
| Know what CI checks and how the gates are wired | [`docs/CI.md`](docs/CI.md) |
| Inspect the 8-core comparative benchmark report | [`results/phase3/fair_comparative.md`](results/phase3/fair_comparative.md) |
| Inspect the routed Zipf control & 10M memory sweep | [`results/phase3/zipf_control_and_mem10m.md`](results/phase3/zipf_control_and_mem10m.md) |
| Inspect upstream Tcl compatibility results | [`results/phase3/compat_tcl.md`](results/phase3/compat_tcl.md) |
| Inspect Phase 4 persistence gate results | [`results/phase4/persist_gate.md`](results/phase4/persist_gate.md) |
| Inspect AOF ordering throughput benchmark | [`results/phase4/aof_order_bench.md`](results/phase4/aof_order_bench.md) |
| Contribute | [`CONTRIBUTING.md`](CONTRIBUTING.md) |
| Report a vulnerability | [`SECURITY.md`](SECURITY.md) |

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT), at your option.
