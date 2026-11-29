# Page-Cache AOF Batch Flush (`#84` / PR `#94`) Before/After Benchmark

> **Post-run editorial note (added after the run; no new numbers):** This report measures **unmerged PR `#94`** (`e817546`) against `15964b7` and is **descriptive only**. Primary inference is the **4-block paired `t` 95% interval** (the BCa 95% intervals are descriptive). Under `everysec` and `no`, the PR `#94` arm is slower than `before`; the earlier `3–4 Mops/s` pre-registration projection was wrong; and `always` may be limited by the `gp3` volume IOPS cap (not measured). All raw JSON, `strace`, and host-snapshot artifacts in this directory remain byte-identical to the run archive.

**Status:** **`PASS`** (discards: `0/2`)  
**Hardware:** AMD EPYC 9R14 (16 logical CPUs, 31 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, xfs, volume: gp3 3000 IOPS 125 MiB/s baseline)  
**CPU Isolation:** Server `0-7`, Client `8-15`  
**Arms:** `before = 15964b7` vs `after = e817546` (shared client `15964b7`)  
**Pre-registration:** [`results/phase4/aof_page_cache_prereg.md`](aof_page_cache_prereg.md)  

## Throughput & Batch p99 Latency

*(measured: AMD EPYC 9R14 16 logical CPUs, e817546 vs 15964b7)*

| Cell | `before` QPS (BCa 95%) | `after` QPS (BCa 95%) | `after/before` BCa 95% | `after/before` block `t` 95% | `before` p99 (`us`) | `after` p99 (`us`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| rw50 P=16, fsync=everysec | `1.202M` `[1.190, 1.215]` | `0.719M` `[0.715, 0.723]` | `0.598x` `[0.590, 0.607]` | `0.599x` `[0.575, 0.622]` | `525.8` | `879.2` |
| rw50 P=16, fsync=no | `1.356M` `[1.354, 1.357]` | `0.778M` `[0.776, 0.779]` | `0.574x` `[0.573, 0.575]` | `0.574x` `[0.570, 0.578]` | `519.0` | `875.3` |
| rw50 P=16, fsync=always (control; volume IOPS caveat) | `0.002M` `[0.002, 0.002]` | `0.003M` `[0.003, 0.003]` | `1.028x` `[1.021, 1.035]` | `1.028x` `[1.006, 1.050]` (excludes 1.00x) | `281295.7` | `273184.5` |
| rw50 P=16, fsync=off (control) | `8.276M` `[8.239, 8.314]` | `8.263M` `[8.215, 8.307]` | `0.998x` `[0.991, 1.006]` | `0.998x` `[0.992, 1.005]` | `90.9` | `89.8` |
| rw50 P=1, fsync=everysec | `0.599M` `[0.592, 0.607]` | `0.544M` `[0.540, 0.549]` | `0.908x` `[0.894, 0.923]` | `0.908x` `[0.887, 0.930]` | `92.3` | `96.9` |
| rw50 P=1, fsync=no | `0.651M` `[0.647, 0.655]` | `0.573M` `[0.571, 0.575]` | `0.879x` `[0.873, 0.887]` | `0.880x` `[0.862, 0.897]` | `88.5` | `97.5` |

## Dedicated Untimed AOF-fd `write(2)` Syscall Counters (`strace -f -P <aof_path> -c -e trace=write`)

- **Status:** **`PASS`**

*(measured: AMD EPYC 9R14 16 logical CPUs, e817546 vs 15964b7)*

| Arm | Cell | Actual AOF `SET`s | Populate Share | AOF Bytes | AOF-fd `write(2)` Calls | `write(2)` / `SET` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| `before` | `rw50 p16 everysec` | `150,952` | `0.66%` | `19,321,856` | `75` | `0.00050` |
| `before` | `rw50 p1 everysec` | `76,222` | `1.31%` | `9,756,416` | `39` | `0.00051` |
| `after` | `rw50 p16 everysec` | `150,952` | `0.66%` | `19,321,856` | `57,054` | `0.37796` |
| `after` | `rw50 p1 everysec` | `76,222` | `1.31%` | `9,756,416` | `39,572` | `0.51917` |
