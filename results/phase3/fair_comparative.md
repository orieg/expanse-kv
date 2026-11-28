# Fair Core-Isolated 8-Core Comparative Benchmark Report (v3)

**Hardware:** AMD Ryzen 9 9955HX 16-Core Processor (32 logical CPUs, 92 GiB RAM, Linux 6.8.0-139-generic)  
**CPU Isolation:** Server pinned to `0-7` (8 physical cores); Client pinned to `8-15,24-31` (8 physical cores)  
**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `0.04`, post = `8.37` (per-arm snapshots + CPU freq recorded in JSON)  
**Design:** `N = 1,000,000` prefix-structured keys, `replicates = 20` (`4` interleaved arm-order blocks × `5` reps), BCa 95% CIs (2,000 resamples)  
**Pre-registration:** [`results/phase3/fair_comparative_prereg.md`](fair_comparative_prereg.md)  
**Provenance:** `(measured: AMD Ryzen 9 9955HX 16-Core Processor, 68ad966)` (`68ad966c4b74d954dd89a8fbc02fafed39a6b084`, `expanse-kv` sha256 `069385055a479c0a...`, tree_dirty=`False`)

## Memory Density & Bulk Populate (`N = 1,000,000`, `64 B` values)

| Arm | Total RSS (MiB) | Bytes / Key | Populate (`100% SET`) | Version / Image Digest |
| :--- | :---: | :---: | :---: | :--- |
| `expanse-kv` (1 proc, 8 workers) | `164.4` | `172.3` | `5.03 Mops/s` (`0.20s`) | ordered radix trie (workload: `populate_1m_set`) |
| `Valkey 8` (8 shards, 1/core) | `259.7` | `272.3` | `9.80 Mops/s` (`0.10s`) | Valkey server v=8.1.12 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=5c66082cc565155f (workload: `populate_1m_set`) |
| `Dragonfly` (1 proc, 8 proactor threads) | `194.1` | `203.5` | `5.43 Mops/s` (`0.18s`) | df-v2.1-1bfc6b18e0e48a9a98c730c25c6c8e788eaf2d85 (io_uring) (workload: `populate_1m_set`) |

## Memory Sweep Across `N` and Value Size (`AGENTS.md` §8.10)

| `N` | Value Bytes | `expanse-kv` (`B/key`) | `Valkey 8` (`B/key`) | `Dragonfly` (`B/key`) |
| :---: | :---: | :---: | :---: | :---: |
| `200,000` | `16` | `222.5` | `606.9` | `360.0` |
| `50,000` | `64` | `340.9` | `2170.6` | `1397.4` |
| `200,000` | `64` | `223.0` | `667.2` | `433.1` |
| `500,000` | `64` | `177.4` | `372.2` | `273.0` |
| `1,000,000` | `64` | `172.2` | `272.1` | `203.6` |
| `200,000` | `256` | `461.5` | `911.0` | `664.1` |

> **Baseline vs. marginal scaling (`AGENTS.md` §8.10):** Fixed process baselines dominate total `B/key` at small `N` (`50k–1M`). In the extended `N = 50k..10M` (`64 B`) sweep on `8149223` ([`zipf_control_and_mem10m.md`](zipf_control_and_mem10m.md)), marginal RSS (`1M -> 10M`) is `159.7 B/key` (`expanse-kv`), `165.4 B/key` (`Valkey 8`), and `132.5 B/key` (`Dragonfly`). Dragonfly's lower marginal cost overtakes `expanse-kv` between `1M` and `5M`, reaching `139.6 B/key` at `10M` vs `expanse-kv` `161.0 B/key` and `Valkey 8` `176.0 B/key`.

## Point-Lookup & Mixed Workloads

| Workload | Arm | QPS Mean (BCa 95% CI) | Batch p50 (`us`) | Batch p99 (`us`, BCa 95% CI) |
| :--- | :--- | :---: | :---: | :---: |
| 100% GET uniform (32 conns, P=64, 64B) | `expanse-kv` (1 proc, 8 workers) | **`13.011 Mops/s`** `[12.862, 13.111]` | `152.15` | `161.81` `[161.52, 162.08]` |
| 100% GET uniform (32 conns, P=64, 64B) | `Valkey 8` (8 shards, 1/core) | **`13.435 Mops/s`** `[13.390, 13.478]` | `147.75` | `192.60` `[191.94, 193.38]` |
| 100% GET uniform (32 conns, P=64, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | **`8.082 Mops/s`** `[8.028, 8.137]` | `242.67` | `375.17` `[373.05, 377.37]` |
| 100% GET uniform (128 conns, P=64, 64B) | `expanse-kv` (1 proc, 8 workers) | **`12.737 Mops/s`** `[12.298, 12.886]` | `622.33` | `790.32` `[641.35, 1236.71]` |
| 100% GET uniform (128 conns, P=64, 64B) | `Valkey 8` (8 shards, 1/core) | **`13.276 Mops/s`** `[13.211, 13.347]` | `536.50` | `1086.57` `[1080.63, 1092.12]` |
| 100% GET uniform (128 conns, P=64, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | **`7.555 Mops/s`** `[7.517, 7.595]` | `1029.71` | `1730.04` `[1718.39, 1740.54]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | **`9.018 Mops/s`** `[8.874, 9.123]` | `54.44` | `61.24` `[60.90, 61.52]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) | **`9.008 Mops/s`** `[8.962, 9.077]` | `55.56` | `77.78` `[77.26, 78.23]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | **`5.391 Mops/s`** `[5.361, 5.423]` | `92.22` | `137.17` `[136.39, 137.86]` |
| 95/5 GET/SET Zipfian s=0.99 equal-pipeline routed (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | **`12.215 Mops/s`** `[12.067, 12.392]` | `39.45` | `46.58` `[46.17, 46.98]` |
| 95/5 GET/SET Zipfian s=0.99 equal-pipeline routed (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) (hot shard `17.8%`) | **`8.467 Mops/s`** `[8.370, 8.591]` | `25.68` | `51.44` `[50.66, 52.08]` |
| 95/5 GET/SET Zipfian s=0.99 equal-pipeline routed (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | **`5.522 Mops/s`** `[5.483, 5.569]` | `75.56` | `130.96` `[129.59, 132.18]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | **`8.826 Mops/s`** `[8.796, 8.861]` | `56.79` | `64.40` `[64.12, 64.65]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) | **`8.783 Mops/s`** `[8.719, 8.873]` | `57.33` | `73.75` `[72.98, 74.34]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | **`5.042 Mops/s`** `[5.009, 5.079]` | `98.47` | `147.23` `[146.25, 148.16]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `expanse-kv` (1 proc, 8 workers) | **`7.648 Mops/s`** `[7.595, 7.699]` | `65.38` | `73.63` `[73.36, 73.90]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `Valkey 8` (8 shards, 1/core) | **`8.346 Mops/s`** `[8.291, 8.425]` | `58.77` | `84.33` `[83.60, 84.84]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `Dragonfly` (1 proc, 8 proactor threads) | **`4.949 Mops/s`** `[4.918, 4.985]` | `100.66` | `148.39` `[147.52, 149.17]` |

## Prefix Scan (`SCAN MATCH org:0000:* COUNT 100`, Full Sweep)

| Arm | Keys Matched | Sweep Latency Mean (BCa 95% CI) | Scan Rate (`keys/s`) |
| :--- | :---: | :---: | :---: |
| `expanse-kv` (1 proc, 8 workers) | `15,625` | **`9.587 ms`** `[9.368, 9.838]` | `1,634,567` |
| `Valkey 8` (8 shards, 1/core) | `15,625` | **`28.779 ms`** `[28.612, 28.946]` | `543,020` |
| `Dragonfly` (1 proc, 8 proactor threads) | `15,625` | **`93.847 ms`** `[93.387, 94.561]` | `166,526` |

## Paired Ratio BCa 95% CIs (`expanse-kv` / Comparator)

| Workload | `expanse-kv / Valkey 8` (BCa 95% CI) | `expanse-kv / Dragonfly` (BCa 95% CI) |
| :--- | :---: | :---: |
| 100% GET uniform (32 conns, P=64, 64B) | `0.97x` `[0.96, 0.98]` | `1.61x` `[1.59, 1.63]` |
| 100% GET uniform (128 conns, P=64, 64B) | `0.96x` `[0.93, 0.97]` | `1.69x` `[1.63, 1.71]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `1.00x` `[0.99, 1.01]` | `1.67x` `[1.65, 1.69]` |
| 95/5 GET/SET Zipfian s=0.99 equal-pipeline routed (32 conns, P=16, 64B) | `1.44x` `[1.42, 1.46]` | `2.21x` `[2.18, 2.24]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `1.00x` `[1.00, 1.01]` | `1.75x` `[1.74, 1.76]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `0.92x` `[0.91, 0.92]` | `1.54x` `[1.53, 1.55]` |
| SCAN MATCH org:0000:* COUNT 100 (full sweep) | `3.00x` `[2.92, 3.07]` | `9.79x` `[9.54, 9.99]` |

## Pre-Registered Gate Verdicts (`AGENTS.md` §8.4, §8.7)

| Gate | Floor | Measured (BCa 95% CI) | Verdict |
| :--- | :---: | :---: | :---: |
| `G1_read100_vs_dragonfly_ge_1.25x` | `>= 1.25x` | `1.61x` `[1.59, 1.63]` | **`PASS`** |
| `G2_zipf_vs_valkey_ge_1.50x` | `>= 1.50x` | `1.44x` `[1.42, 1.46]` | **`FAIL`** |
| `G3_zipf_vs_dragonfly_ge_1.50x` | `>= 1.50x` | `2.21x` `[2.18, 2.24]` | **`PASS`** |
| `G4_prefix_scan_vs_valkey_ge_2.00x` | `>= 2.00x` | `3.00x` `[2.92, 3.07]` | **`PASS`** |
| `G5_prefix_scan_vs_dragonfly_ge_5.00x` | `>= 5.00x` | `9.79x` `[9.54, 9.99]` | **`PASS`** |
| `G6_rss_1m_lowest` | lowest RSS at 1M | `172.3` vs `272.3` / `203.5 B/key` | **`PASS`** |

> **Routed Zipfian control & latency caveat (`8149223`):** In the `68ad966` table above, `Valkey 8` Zipf batch `p50`/`p99` excluded bounded-channel wait time and is not comparable across arms; the `G2 FAIL` verdict stands unchanged. In the dedicated same-client routed control ([`zipf_control_and_mem10m.md`](zipf_control_and_mem10m.md), `n = 20`, end-to-end latency including channel wait), driving `expanse-kv` through the identical 8-port routed client yields `11.059 Mops/s` `[10.991, 11.158]` vs `Valkey 8` `8.845 Mops/s` `[8.796, 8.874]` (`1.25x` `[1.24, 1.26]`, 4-block `t` `[1.21, 1.29]`, end-to-end `p99` `346.24 us` vs `419.85 us`; client-overhead diagnostic `expanse_routed / expanse_direct = 0.90x`, 4-block `t` `[0.83, 0.97]`, verdict `INTERMEDIATE`).
