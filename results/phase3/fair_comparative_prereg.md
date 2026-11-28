# Pre-Registration: Fair Equal-Core Comparative Suite (v3)

**Status:** LOCKED prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Novelty Tier Claimed:** `Engineering` (measured comparative throughput, tail latency, and memory density on an equal-core server benchmark).  
**Target Binary:** Clean committed `main` HEAD after the harness v3 PR merges (including `StripedTxGate` from PR `#65`). Full 40-char git SHA and binary `sha256` are recorded in `results/phase3/fair_comparative.json`.

---

## 1. Arms & Pinned Comparators (`AGENTS.md` §8.3, §8.9)

All three arms receive **8 dedicated physical server cores** (`--server-cpus 0-7`, CCD 0) while the client driver is pinned to **8 dedicated physical client cores** (`--client-cpus 8-15,24-31`, CCD 1), eliminating client/server CPU and L3 cache contention:

1. **`expanse-kv`**: 1 process, 8 worker threads (`StripedTxGate`, 16-shard `Engine`, inline `ValueSlab` for `<= 64 B` values).
2. **`Valkey 8`**: 8 single-threaded shards (1 shard pinned per physical server core), `--save "" --appendonly no --protected-mode no`, pinned by digest:
   `valkey/valkey@sha256:5032c4dd7abe08d6fd9382054608183e2bf1f7e3895ef619b8784698454325f7`.
3. **`Dragonfly`**: 1 process, `--proactor_threads=8`, `--security-opt seccomp=unconfined --ulimit memlock=-1` (`io_uring` verified in container logs), pinned by digest:
   `docker.dragonflydb.io/dragonflydb/dragonfly@sha256:94891bb22ce2fb0f7a5a3ff1bb3b2fbbc5830e2523293e47723d87fa3e5b1184`.

---

## 2. Experimental Protocol (`AGENTS.md` §8.4, §8.10, §8.11)

- **Sample size & interleaving:** `n = 20` replicates per cell across **4 interleaved arm-order blocks × 5 replicates per block**:
  - Block 0: `expanse -> valkey -> dragonfly`
  - Block 1: `valkey -> dragonfly -> expanse`
  - Block 2: `dragonfly -> expanse -> valkey`
  - Block 3: `expanse -> dragonfly -> valkey`
  Each block starts a fresh server process/container per arm and advances replicate RNG seeds via `--seed-offset`.
- **Host hygiene:** Exclusive host lock (`/run/expanse-bench/expanse-bench.flock`), `loadavg[0] < nproc / 2`, `>= 20 GiB` free disk, and per-arm `loadavg[0]`, top-3 CPU processes, and `cpu0` frequency/governor snapshots recorded in `fair_comparative.json`.
- **Routed Zipfian (`s = 0.99`) parity:** All three arms use **32 total TCP sockets** and **per-write pipeline depth `P = 16`**. For 8-shard Valkey, 4 client groups each hold 1 socket per shard (`4 x 8 = 32` sockets) fed via per-shard bounded channels (`P = 16` batches, no serial barrier across all 8 shards per batch), and `hot_shard_share` is measured and reported.
- **Memory sweep (`AGENTS.md` §8.10):** Fresh-server RSS (`B/key`) across `N in {50_000, 200_000, 500_000, 1_000_000}` at `value_bytes = 64` and `value_bytes in {16, 64, 256}` at `N = 200_000`.
- **Statistical estimator:** Per-arm BCa 95% bootstrap CIs (2,000 resamples) and paired ratio BCa 95% bootstrap CIs (`expanse / comparator`, 2,000 resamples across the 20 replicates).

---

## 3. Pre-Registered Floors & Verdict Rule

A gate **PASSES** iff the **lower bound of its BCa 95% CI >= floor** (`AGENTS.md` §8.4). If the CI straddles the floor, the verdict is **`INTERMEDIATE`**; if the upper bound < floor, the verdict is **`FAIL`**. Thresholds are locked before execution and will not be edited post-hoc.

| Gate | Workload | Floor | Expected Outcome / Falsifier |
| :--- | :--- | :---: | :--- |
| `G1_read100_vs_dragonfly_ge_1.25x` | `read100_c32_p64` (`100% GET`, 32C, `P=64`) | `>= 1.25x` vs Dragonfly (unmeasured target) | Falsified if `StripedTxGate` or trie lookup regresses `expanse-kv` below `1.25x` (unmeasured target) of Dragonfly. |
| `G2_zipf_vs_valkey_ge_1.50x` | `rw95_zipf_c32_p16` (`95/5`, Zipf `s=0.99`, equal-pipeline routed) | `>= 1.50x` vs Valkey (unmeasured target) | Falsified if equal-pipeline `P=16` routing raises Valkey above `expanse-kv / 1.50` (unmeasured target). |
| `G3_zipf_vs_dragonfly_ge_1.50x` | `rw95_zipf_c32_p16` (`95/5`, Zipf `s=0.99`) | `>= 1.50x` vs Dragonfly (unmeasured target) | Falsified if shared-nothing Dragonfly handles hot-key skew within `1.50x` (unmeasured target) of `expanse-kv`. |
| `G4_prefix_scan_vs_valkey_ge_2.00x` | `prefix_scan` (`SCAN MATCH org:0000:* COUNT 100`) | `>= 2.00x` vs Valkey (unmeasured target) | Falsified if trie prefix scan loses its ordered-scan advantage over full-keyspace hash scan. |
| `G5_prefix_scan_vs_dragonfly_ge_5.00x` | `prefix_scan` (`SCAN MATCH org:0000:* COUNT 100`) | `>= 5.00x` vs Dragonfly (unmeasured target) | Falsified if Dragonfly scan latency closes within `5.00x` (unmeasured target) of `expanse-kv`. |
| `G6_rss_1m_lowest` | `N = 1,000,000`, `64 B` values | `expanse-kv < Valkey` and `< Dragonfly` | Falsified if `expanse-kv` RSS/key exceeds either incumbent at `N = 1M`. |

### Disclosed Incumbent-Winning Regimes (`AGENTS.md` §8.3)
- `rw50_c32_p16` (`50/50 GET/SET` uniform): write-heavy hash-table regime where 8-shard Valkey is expected to lead.
- `rw95_256b_c32_p16` (`95/5` uniform, `256 B` overflow values bypassing the `<= 64 B` inline slab): expected to be close to or slightly behind 8-shard Valkey.
- `read100_c32_p64` (`100% GET` uniform, 32C): 8-shard Valkey is expected to match or slightly lead on pure uniform point lookups.
