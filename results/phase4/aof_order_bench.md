# AOF Ordering Throughput Benchmark Report (`rw50`, 32C, `P=16`, `N=50k`, `n=20`)

**Hardware:** AMD Ryzen 9 9955HX 16-Core Processor (32 logical CPUs, 92 GiB RAM, Linux 6.8.0-139-generic)  
**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `0.06`, post = `2.29` (per-arm `top -bn2` delta CPU + freq snapshots in JSON)  
**Pre-registration:** [`results/phase4/aof_order_bench_prereg.md`](aof_order_bench_prereg.md)  
**Provenance:** `(measured: AMD Ryzen 9 9955HX 16-Core Processor, 34954a1)` (`34954a16bae9b8c1341b738d53df2bd96fa27f0c`, `expanse-kv` sha256 `1cc9cd2027ab268e...`, tree_dirty=`False`)

## Throughput & Tail Latency by AOF Policy (`workload: rw50_c32_p16`)

| Mode | Arm | QPS Mean (BCa 95% CI) | 4-Block `t` 95% CI | Batch p99 (`us`, BCa 95% CI) |
| :--- | :--- | :---: | :---: | :---: |
| `fsync=everysec` | `pre_pr74` (`8149223`, racy post-mutation append) | **`8.270 Mops/s`** `[8.226, 8.317]` | `[8.179, 8.360]` | `89.95` `[89.33, 90.55]` |
| `fsync=everysec` | `pr74` (`36b5e7f`, global `aof_mutex`) | **`3.494 Mops/s`** `[3.470, 3.519]` | `[3.412, 3.575]` | `219.08` `[215.13, 228.79]` |
| `fsync=everysec` | `striped` (`34954a1`, 64-stripe `AofKeyGate` + global seq + group commit) | **`4.131 Mops/s`** `[4.106, 4.162]` | `[4.043, 4.219]` | `210.37` `[208.78, 211.67]` |
| `fsync=no` | `pre_pr74` (`8149223`, racy post-mutation append) | **`8.229 Mops/s`** `[8.203, 8.268]` | `[8.191, 8.267]` | `91.69` `[90.08, 97.59]` |
| `fsync=no` | `pr74` (`36b5e7f`, global `aof_mutex`) | **`3.572 Mops/s`** `[3.487, 3.614]` | `[3.455, 3.690]` | `215.61` `[208.55, 234.54]` |
| `fsync=no` | `striped` (`34954a1`, 64-stripe `AofKeyGate` + global seq + group commit) | **`4.120 Mops/s`** `[4.098, 4.141]` | `[4.057, 4.183]` | `210.71` `[209.48, 211.64]` |
| `fsync=always` | `pre_pr74` (`8149223`, racy post-mutation append) | **`4,627.6 ops/s`** `[4,110.2, 4,932.7]` | `[3,538.3, 5,717.0]` | `1225777.60` `[995236.82, 1539012.12]` |
| `fsync=always` | `pr74` (`36b5e7f`, global `aof_mutex`) | **`4,950.4 ops/s`** `[4,143.5, 5,162.9]` | `[4,444.8, 5,456.1]` | `1170471.73` `[925458.17, 1615673.90]` |
| `fsync=always` | `striped` (`34954a1`, 64-stripe `AofKeyGate` + global seq + group commit) | **`11,458.2 ops/s`** `[9,651.0, 12,224.0]` | `[7,956.0, 14,960.4]` | `80894.49` `[64423.43, 114788.63]` |
| `fsync=off` | `pre_pr74` (`8149223`, racy post-mutation append) | **`15.309 Mops/s`** `[14.952, 15.471]` | `[15.026, 15.593]` | `39.29` `[39.03, 39.61]` |
| `fsync=off` | `pr74` (`36b5e7f`, global `aof_mutex`) | **`15.284 Mops/s`** `[14.936, 15.467]` | `[15.012, 15.555]` | `39.77` `[39.33, 40.29]` |
| `fsync=off` | `striped` (`34954a1`, 64-stripe `AofKeyGate` + global seq + group commit) | **`15.375 Mops/s`** `[15.234, 15.462]` | `[15.144, 15.606]` | `39.76` `[39.28, 40.55]` |

## Paired Throughput Ratios (`workload: rw50_c32_p16`)

| Mode | `striped / pr74` (BCa 95% CI / 4-Block `t`) | `striped / pre_pr74` (BCa 95% CI / 4-Block `t`) |
| :--- | :---: | :---: |
| `fsync=everysec` | `1.18x` `[1.17, 1.20]` (4-blk `t` `[1.14, 1.23]`) | `0.50x` `[0.49, 0.50]` (4-blk `t` `[0.49, 0.51]`) |
| `fsync=no` | `1.15x` `[1.14, 1.18]` (4-blk `t` `[1.11, 1.20]`) | `0.50x` `[0.50, 0.50]` (4-blk `t` `[0.49, 0.51]`) |
| `fsync=always` | `2.31x` `[2.03, 2.62]` (4-blk `t` `[1.50, 3.17]`) | `2.48x` `[2.27, 2.79]` (4-blk `t` `[1.92, 3.02]`) |
| `fsync=off` | `1.01x` `[0.99, 1.03]` (4-blk `t` `[0.98, 1.03]`) | `1.00x` `[0.99, 1.03]` (4-blk `t` `[0.98, 1.02]`) |
