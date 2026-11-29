# Pre-Registration: Page-Cache AOF Batch Flush (`#84` / PR `#94`) Throughput & Syscall Benchmark

**Status:** LOCKED prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (measured throughput and `write(2)` syscall-count impact of flushing `BufWriter` to the OS page cache per coalesced commit batch under `fsync=everysec` and `fsync=no`).  
**Scope:** Measure the before/after throughput, batch tail latency, and `write(2)` syscall cost of PR `#94` (`#84`), which flushes `AofWriter`'s user-space `BufWriter` to the OS page cache once per coalesced commit batch before replying under `fsync=everysec` and `fsync=no` (eliminating process-`SIGKILL` acknowledged-write loss while preserving `fsync=always` and `fsync=off` behavior).

---

## Experimental Protocol

- **Arms (pinned SHAs, both built `--release --locked` on the same dedicated host):**
  1. `before` (`15964b7`): `main` baseline prior to PR `#94` (256 KiB user-space `BufWriter` flushed only on buffer fill, `fsync=always`, or `everysec` timer).
  2. `after` (`e817546`): PR `#94` head (flushes `BufWriter` to OS page cache once per coalesced commit batch under `Always`, `EverySec`, and `No`).
- **Primary workload (`P = 16`):** `rw50` (50% `GET` / 50% `SET`, uniform, `N = 50,000`, `64 B` values, `32` connections, `P = 16`, `400,000` ops/replicate for `everysec`/`no`/`off`, `30,000` ops/replicate for `always`).
- **Unpipelined control (`P = 1`):** `rw50` (`N = 50,000`, `64 B` values, `32` connections, `P = 1`, `40,000` ops/replicate) under `fsync=everysec` and `fsync=no` to bound worst-case flush overhead without client pipelining.
- **Modes:** `fsync=everysec`, `fsync=no`, `fsync=always`, and `fsync=off` (AOF disabled regression control) at `P = 16`; `fsync=everysec` and `fsync=no` at `P = 1`.
- **Mechanism counters (`AGENTS.md` §8.13):** Dedicated counted `SET` runs at `P = 16` and `P = 1` under `fsync=everysec` wrapped with `strace -f -c -e trace=write` (or `perf stat -e syscalls:sys_enter_write`) on the server process for both `before` and `after`, reporting `write(2)` syscalls per `SET` and per coalesced commit batch.
- **Sample size & interleaving:** `n = 20` replicates per cell across **4 interleaved arm-order blocks × 5 replicates** (`before/after`, `after/before`, `before/after`, `after/before`), with per-block `--seed-offset` identical across both arms in each block.
- **CPU isolation & host hygiene (`AGENTS.md` §8.11):** Dedicated 16-physical-core x86_64 host (1 vCPU per physical core, no co-resident workloads): server pinned to physical cores `0-7` (`--workers 8`), client pinned to physical cores `8-15`; clean checkouts at exact pinned SHAs; `loadavg[0]`, CPU frequency, and `top -bn2 -d 0.2` snapshots recorded before, between, and after every arm in JSON; raw per-block `reply_length_sum` verified across arms (`AGENTS.md` §8.6).
- **Intervals (`AGENTS.md` §8.4):** Report both per-replicate BCa 95% CIs (`n = 20`, 2,000 resamples) and conservative 4-block `t`-intervals (`df = 3`) for all means and paired `after / before` ratios.

---

## Descriptive Targets & Falsifier (No User-Set Blocking Floor)

No blocking throughput floor was pre-set for `#84`; results are reported descriptively with both BCa 95% and 4-block `t` intervals:
- **`fsync=everysec` and `fsync=no` (`P = 16` and `P = 1`):** Quantify `after / before` throughput ratio and batch `p99` latency delta so the durability-vs-throughput trade-off of eliminating `SIGKILL` write loss is measured before merging PR `#94`.
- **`fsync=always` and `fsync=off` (`P = 16`):** Control arms; expected `after / before` 4-block `t` interval bracketing `1.00x` `(target)`. A statistically significant regression on `fsync=off` or `fsync=always` (upper CI `< 0.95x`) falsifies the assumption that non-target modes are unaffected and blocks merge pending root-cause investigation.
- **Syscall counter check:** Under `after`, `write(2)` count per `SET` must increase over `before` (confirming page-cache flush is active) and remain `< 1.0` per `SET` under pipelined `P = 16` concurrency (confirming commit-batch coalescing).
