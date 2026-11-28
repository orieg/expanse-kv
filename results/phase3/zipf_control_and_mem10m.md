# Routed-Client Zipfian Control & 10M Memory Scaling Report

**Hardware:** AMD Ryzen 9 9955HX 16-Core Processor (32 logical CPUs, 92 GiB RAM, Linux 6.8.0-139-generic)  
**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `0.56`, post = `4.64` (per-arm delta CPU + freq snapshots in JSON)  
**Pre-registration:** [`results/phase3/zipf_control_and_mem_prereg.md`](zipf_control_and_mem_prereg.md)  
**Provenance:** `(measured: AMD Ryzen 9 9955HX 16-Core Processor, 8149223)` (`8149223d302fffaf3c00248411d2331e27a0626c`, `expanse-kv` sha256 `069385055a479c0a...`, tree_dirty=`False`)

## 1. Memory Scaling Sweep (`N = 50,000 .. 10,000,000`, `64 B` values)

Fixed process baselines dominate total `B/key` at small `N` (`50k–200k`). Marginal `B/key` (`ΔRSS / ΔN`) isolates true per-key scaling up to the PRD `1e7` target. This sweep is a single sample per `N` on one key shape (`org:0000:user:000000:session:00000000`) and is descriptive rather than a multi-shape/multi-sample gate (`AGENTS.md` §8.10):

| `N` | `expanse-kv` Total (`B/key`) | `Valkey 8` Total (`B/key`) | `Dragonfly` Total (`B/key`) |
| :---: | :---: | :---: | :---: |
| `50,000` | `340.5` (`16.2 MiB`) | `2175.8` (`103.8 MiB`) | `1388.6` (`66.2 MiB`) |
| `200,000` | `222.8` (`42.5 MiB`) | `669.8` (`127.8 MiB`) | `433.0` (`82.6 MiB`) |
| `500,000` | `177.7` (`84.7 MiB`) | `371.2` (`177.0 MiB`) | `273.2` (`130.3 MiB`) |
| `1,000,000` | `172.3` (`164.3 MiB`) | `271.8` (`259.2 MiB`) | `203.6` (`194.1 MiB`) |
| `5,000,000` | `167.8` (`800.4 MiB`) | `190.8` (`909.9 MiB`) | `145.0` (`691.6 MiB`) |
| `10,000,000` | `161.0` (`1535.0 MiB`) | `176.0` (`1678.8 MiB`) | `139.6` (`1331.6 MiB`) |

### Marginal Memory Cost (`ΔRSS / ΔN`, `64 B` values)

| Interval | `expanse-kv` (`B/key`) | `Valkey 8` (`B/key`) | `Dragonfly` (`B/key`) |
| :--- | :---: | :---: | :---: |
| `50k -> 1M` | `163.4` | `171.6` | `141.2` |
| `1M -> 10M` | `159.7` | `165.4` | `132.5` |
| `50k -> 10M` | `160.1` | `166.0` | `133.4` |

## 2. Routed-Client Zipfian Control (`N = 1,000,000`, `s = 0.99`, `32` sockets, `P = 16`, `n = 20`)

Both `expanse_routed` (`16379` repeated 8x) and `valkey_routed` (8 shards) run through the identical 4-group × 8-socket bounded-channel routed client, with end-to-end batch latency including channel wait:

| Arm | QPS Mean (BCa 95% CI) | 4-Block `t` 95% CI | End-to-End Batch p50 (`us`) | End-to-End Batch p99 (`us`, BCa 95% CI) |
| :--- | :---: | :---: | :---: | :---: |
| `expanse-kv` (direct 32-socket client) | **`12.306 Mops/s`** `[11.715, 12.599]` | `[11.405, 13.206]` | `38.60` | `45.98` `[45.80, 46.23]` |
| `expanse-kv` (routed 8-port control, hot bucket `17.8%`) | **`11.059 Mops/s`** `[10.991, 11.158]` | `[10.872, 11.247]` | `29.63` | `346.24` `[340.15, 351.66]` |
| `Valkey 8` (8 shards, routed, hot shard `17.8%`) | **`8.845 Mops/s`** `[8.796, 8.874]` | `[8.730, 8.961]` | `27.49` | `419.85` `[418.09, 422.07]` |

### Paired Throughput Ratios (`workload: rw95_zipf_c32_p16`)

| Comparison | Ratio | BCa 95% CI (`n=20`) | 4-Block `t` 95% CI |
| :--- | :---: | :---: | :---: |
| `expanse_routed / valkey_routed` (same-client routed ratio) | `1.25x` | `[1.24, 1.26]` | `[1.21, 1.29]` |
| `expanse_routed / expanse_direct` (client-overhead check: **`INTERMEDIATE`**, straddles `0.90x`) | `0.90x` | `[0.88, 0.95]` | `[0.83, 0.97]` |
| `expanse_direct / valkey_routed` (unrouted vs routed) | `1.39x` | `[1.32, 1.43]` | `[1.29, 1.49]` |

> **Host-load & diagnostic disclosures (`AGENTS.md` §8.11):**
> - Per-arm `top -bn2` delta snapshots in `zipf_control_and_mem10m.json` recorded co-resident background activity (`10–25%` of a core from CI runner / network services) during blocks 0–3, and two of 20 `expanse_direct` replicates in block 2 dropped to `9.6 Mops/s` (association observed, cause not established; `expanse_direct` is disclosed with this foreign-load caveat).
> - Under the locked pre-registration rule, the 4-block `t` interval for `expanse_routed / expanse_direct` (`[0.83, 0.97]`) straddles `0.90`, yielding verdict **`INTERMEDIATE`**.
> - Direct-arm batch latency has no bounded-channel wait; compare end-to-end latency only between the two routed arms (`expanse_routed` `346.24 us` vs `valkey_routed` `419.85 us`).
