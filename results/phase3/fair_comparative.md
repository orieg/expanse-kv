# Fair Core-Isolated 8-Core Comparative Benchmark Report

**Hardware:** AMD Ryzen 9 9955HX 16-Core Processor (32 logical CPUs, 92 GiB RAM, Linux 6.8.0-139-generic)  
**CPU Isolation:** Server pinned to `0-7` (8 physical cores); Client pinned to `8-15,24-31` (8 physical cores)  
**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `0.52`, post = `5.52`  
**Dataset:** `N = 1,000,000` prefix-structured keys (`org:0000:user:000000:session:00000000`), `value_bytes = 64`, `replicates = 5`  
**Provenance:** `(measured: AMD Ryzen 9 9955HX 16-Core Processor, 20b435a)`

## Memory Density & Bulk Populate (100% New-Key SET)

| Arm | Total RSS (MiB) | Bytes / Key | Populate (`100% SET`) | Backend / Notes |
| :--- | :---: | :---: | :---: | :--- |
| `expanse-kv` (1 proc, 8 workers) | `164.5` | `172.5` | `5.38 Mops/s` (`0.19s`) | ordered radix trie (workload: `populate_1m_set`) |
| `Valkey 8` (8 shards, 1/core) | `260.0` | `272.6` | `9.71 Mops/s` (`0.10s`) | Valkey server v=8.1.12 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=5c66082cc565155f (workload: `populate_1m_set`) |
| `Dragonfly` (1 proc, 8 proactor threads) | `194.1` | `203.6` | `5.43 Mops/s` (`0.18s`) | io_uring (workload: `populate_1m_set`) |

## Point-Lookup & Mixed Workloads

| Workload | Arm | QPS Mean (BCa 95% CI) | Batch p50 (`us`) | Batch p99 (`us`, BCa 95% CI) |
| :--- | :--- | :---: | :---: | :---: |
| 100% GET uniform (32 conns, P=64) | `expanse-kv` (1 proc, 8 workers) | `13.013 Mops/s` `[12.887, 13.137]` | `151.85` | `161.68` `[161.32, 162.03]` |
| 100% GET uniform (32 conns, P=64) | `Valkey 8` (8 shards, 1/core) | `13.461 Mops/s` `[13.409, 13.598]` | `147.38` | `190.79` `[190.01, 191.48]` |
| 100% GET uniform (32 conns, P=64) | `Dragonfly` (1 proc, 8 proactor threads) | `7.181 Mops/s` `[6.235, 7.941]` | `240.98` | `700.34` `[436.14, 964.54]` |
| 100% GET uniform (128 conns, P=64) | `expanse-kv` (1 proc, 8 workers) | `12.567 Mops/s` `[12.210, 12.915]` | `622.04` | `644.69` `[642.33, 646.36]` |
| 100% GET uniform (128 conns, P=64) | `Valkey 8` (8 shards, 1/core) | `13.433 Mops/s` `[13.380, 13.494]` | `531.46` | `1075.11` `[1072.57, 1077.01]` |
| 100% GET uniform (128 conns, P=64) | `Dragonfly` (1 proc, 8 proactor threads) | `6.564 Mops/s` `[5.711, 7.418]` | `1002.94` | `2794.46` `[1688.53, 3525.36]` |
| 95/5 GET/SET uniform (32 conns, P=16) | `expanse-kv` (1 proc, 8 workers) | `9.006 Mops/s` `[8.521, 9.221]` | `53.64` | `60.91` `[60.41, 61.51]` |
| 95/5 GET/SET uniform (32 conns, P=16) | `Valkey 8` (8 shards, 1/core) | `9.191 Mops/s` `[9.148, 9.218]` | `54.33` | `75.85` `[75.61, 76.15]` |
| 95/5 GET/SET uniform (32 conns, P=16) | `Dragonfly` (1 proc, 8 proactor threads) | `5.457 Mops/s` `[5.432, 5.480]` | `90.95` | `137.00` `[136.09, 138.77]` |
| 95/5 GET/SET Zipfian s=0.99 (32 conns, P=16) | `expanse-kv` (1 proc, 8 workers) | `12.489 Mops/s` `[11.452, 12.953]` | `37.93` | `45.83` `[44.97, 46.42]` |
| 95/5 GET/SET Zipfian s=0.99 (32 conns, P=16) | `Valkey 8` (8 shards, 1/core) | `11.717 Mops/s` `[11.681, 11.745]` | `42.64` | `56.65` `[56.45, 56.84]` |
| 95/5 GET/SET Zipfian s=0.99 (32 conns, P=16) | `Dragonfly` (1 proc, 8 proactor threads) | `5.617 Mops/s` `[5.602, 5.628]` | `74.17` | `128.56` `[128.07, 129.06]` |
| 50/50 GET/SET uniform (32 conns, P=16) | `expanse-kv` (1 proc, 8 workers) | `9.258 Mops/s` `[9.070, 9.388]` | `53.46` | `59.66` `[59.51, 59.95]` |
| 50/50 GET/SET uniform (32 conns, P=16) | `Valkey 8` (8 shards, 1/core) | `9.052 Mops/s` `[9.035, 9.075]` | `55.64` | `71.10` `[70.29, 71.88]` |
| 50/50 GET/SET uniform (32 conns, P=16) | `Dragonfly` (1 proc, 8 proactor threads) | `5.111 Mops/s` `[5.101, 5.122]` | `97.11` | `146.83` `[146.14, 147.40]` |

## Prefix Scan (`SCAN MATCH org:0000:* COUNT 100`, Full Sweep)

| Arm | Keys Matched | Sweep Time Mean (`ms`, BCa 95% CI) | Keys/sec Mean |
| :--- | :---: | :---: | :---: |
| `expanse-kv` (1 proc, 8 workers) | `15625` | `9.481 ms` `[9.117, 10.235]` | `1,653,331` |
| `Valkey 8` (8 shards, 1/core) | `15625` | `29.004 ms` `[28.930, 29.059]` | `538,729` |
| `Dragonfly` (1 proc, 8 proactor threads) | `15625` | `93.592 ms` `[92.911, 94.184]` | `166,957` |
