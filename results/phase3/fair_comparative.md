# Fair Core-Isolated 8-Core Comparative Benchmark Report

**Hardware:** AMD Ryzen 9 9955HX 16-Core Processor (32 logical CPUs, 92 GiB RAM, Linux 6.8.0-139-generic)  
**CPU Isolation:** Server pinned to `0-7` (8 physical cores); Client pinned to `8-15,24-31` (8 physical cores)  
**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `0.06`, post = `7.43`  
**Dataset:** `N = 1,000,000` prefix-structured keys (`org:0000:user:000000:session:00000000`), `value_bytes = 64`, `replicates = 10`  
**Provenance:** `(measured: AMD Ryzen 9 9955HX 16-Core Processor, 1ae2d5c)`

## Memory Density & Bulk Populate (100% New-Key SET)

| Arm | Total RSS (MiB) | Bytes / Key | Populate (`100% SET`) | Backend / Notes |
| :--- | :---: | :---: | :---: | :--- |
| `expanse-kv` (1 proc, 8 workers) | `164.4` | `172.4` | `5.03 Mops/s` (`0.20s`) | ordered radix trie (workload: `populate_1m_set`) |
| `Valkey 8` (8 shards, 1/core) | `260.0` | `272.6` | `9.90 Mops/s` (`0.10s`) | Valkey server v=8.1.12 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=5c66082cc565155f (workload: `populate_1m_set`) |
| `Dragonfly` (1 proc, 8 proactor threads) | `194.0` | `203.4` | `5.43 Mops/s` (`0.18s`) | io_uring (workload: `populate_1m_set`) |

## Point-Lookup & Mixed Workloads

| Workload | Arm | QPS Mean (BCa 95% CI) | Batch p50 (`us`) | Batch p99 (`us`, BCa 95% CI) |
| :--- | :--- | :---: | :---: | :---: |
| 100% GET uniform (32 conns, P=64, 64B) | `expanse-kv` (1 proc, 8 workers) | `12.986 Mops/s` `[12.713, 13.155]` | `152.06` | `161.71` `[161.47, 161.90]` |
| 100% GET uniform (32 conns, P=64, 64B) | `Valkey 8` (8 shards, 1/core) | `13.570 Mops/s` `[13.518, 13.623]` | `146.51` | `191.33` `[190.69, 192.63]` |
| 100% GET uniform (32 conns, P=64, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | `8.044 Mops/s` `[7.976, 8.123]` | `244.50` | `377.05` `[373.90, 379.71]` |
| 100% GET uniform (128 conns, P=64, 64B) | `expanse-kv` (1 proc, 8 workers) | `12.839 Mops/s` `[12.640, 12.967]` | `622.68` | `641.68` `[640.63, 642.90]` |
| 100% GET uniform (128 conns, P=64, 64B) | `Valkey 8` (8 shards, 1/core) | `13.453 Mops/s` `[13.415, 13.538]` | `530.42` | `1073.22` `[1071.15, 1075.24]` |
| 100% GET uniform (128 conns, P=64, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | `7.595 Mops/s` `[7.583, 7.616]` | `1030.02` | `1717.50` `[1710.43, 1724.07]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | `9.236 Mops/s` `[9.089, 9.325]` | `53.64` | `60.45` `[60.31, 60.54]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) | `9.234 Mops/s` `[9.193, 9.275]` | `54.26` | `75.77` `[75.42, 76.07]` |
| 95/5 GET/SET uniform (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | `5.471 Mops/s` `[5.459, 5.479]` | `91.22` | `135.66` `[135.50, 135.87]` |
| 95/5 GET/SET Zipfian s=0.99 routed (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | `12.445 Mops/s` `[12.241, 12.626]` | `38.21` | `45.37` `[45.22, 45.47]` |
| 95/5 GET/SET Zipfian s=0.99 routed (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) | `2.754 Mops/s` `[2.750, 2.760]` | `174.90` | `323.71` `[323.06, 324.27]` |
| 95/5 GET/SET Zipfian s=0.99 routed (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | `5.577 Mops/s` `[5.501, 5.603]` | `74.51` | `129.43` `[128.57, 131.81]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `expanse-kv` (1 proc, 8 workers) | `8.902 Mops/s` `[8.857, 8.942]` | `55.84` | `63.65` `[63.51, 63.78]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `Valkey 8` (8 shards, 1/core) | `8.830 Mops/s` `[8.801, 8.862]` | `57.08` | `73.24` `[72.84, 73.61]` |
| 50/50 GET/SET uniform (32 conns, P=16, 64B) | `Dragonfly` (1 proc, 8 proactor threads) | `5.131 Mops/s` `[5.120, 5.142]` | `97.04` | `145.18` `[144.95, 145.43]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `expanse-kv` (1 proc, 8 workers) | `7.733 Mops/s` `[7.671, 7.789]` | `64.54` | `72.67` `[72.56, 72.82]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `Valkey 8` (8 shards, 1/core) | `8.396 Mops/s` `[8.356, 8.431]` | `57.67` | `83.90` `[83.70, 84.16]` |
| 95/5 GET/SET uniform overflow (32 conns, P=16, 256B) | `Dragonfly` (1 proc, 8 proactor threads) | `5.017 Mops/s` `[4.981, 5.066]` | `98.93` | `146.43` `[145.45, 147.22]` |

## Prefix Scan (`SCAN MATCH org:0000:* COUNT 100`, Full Sweep)

| Arm | Keys Matched | Sweep Time Mean (`ms`, BCa 95% CI) | Keys/sec Mean |
| :--- | :---: | :---: | :---: |
| `expanse-kv` (1 proc, 8 workers) | `15625` | `9.490 ms` `[9.135, 9.940]` | `1,653,818` |
| `Valkey 8` (8 shards, 1/core) | `15625` | `28.984 ms` `[28.757, 29.227]` | `539,185` |
| `Dragonfly` (1 proc, 8 proactor threads) | `15625` | `92.956 ms` `[92.746, 93.329]` | `168,094` |
