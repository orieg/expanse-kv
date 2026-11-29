# Pre-Registration: Page-Cache AOF Batch Flush (`#84` / PR `#94`) Throughput & Syscall Benchmark

**Status:** `DRAFT` (host selection pending; will be updated to `LOCKED` and merged to `main` prior to timed execution per `AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (measured throughput and AOF-fd `write(2)` syscall-count impact of flushing `BufWriter` to the OS page cache per coalesced commit batch under `fsync=everysec` and `fsync=no`).  
**Scope:** Measure the before/after throughput, batch tail latency, and AOF-fd `write(2)` syscall cost of PR `#94` (`#84`), which flushes `AofWriter`'s user-space `BufWriter` to the OS page cache once per coalesced commit batch before replying under `fsync=everysec` and `fsync=no` (eliminating process-`SIGKILL` acknowledged-write loss while leaving `fsync=always` and `fsync=off` semantics unchanged).

---

## Experimental Protocol

- **Server arms (pinned SHAs, both built `--release --locked` on the same host):**
  1. `before` (`15964b7`): `main` baseline prior to PR `#94` (256 KiB user-space `BufWriter` flushed only on buffer fill, `fsync=always`, or `everysec` timer).
  2. `after` (`e817546`): PR `#94` head (flushes `BufWriter` to OS page cache once per coalesced commit batch under `Always`, `EverySec`, and `No`).
- **Client binary (shared across both arms):** Single `fair_comparative_bench` binary built `--release --locked` from pinned SHA `15964b7` and reused identically against both `before` and `after`, so only the server binary differs.
- **Primary workload (`P = 16`):** `rw50` (50% `GET` / 50% `SET`, uniform, `N = 50,000`, `64 B` values, `32` connections, `P = 16`, `400,000` ops/replicate for `everysec`/`no`/`off`, `30,000` ops/replicate for `always`).
- **Unpipelined control (`P = 1`):** `rw50` (`N = 50,000`, `64 B` values, `32` connections, `P = 1`, `40,000` ops/replicate) under `fsync=everysec` and `fsync=no` to bound flush overhead without client pipelining.
- **Modes:** `fsync=everysec`, `fsync=no`, `fsync=always`, and `fsync=off` (AOF disabled regression control) at `P = 16`; `fsync=everysec` and `fsync=no` at `P = 1`.
- **Per-replicate AOF isolation & storage:**
  - Fresh server process and fresh empty AOF file per replicate.
  - AOF auto-rewrite disabled (no background `BGREWRITEAOF` during timed runs).
  - AOF stored on a real block device (not `tmpfs`); block device class and filesystem type recorded in the results JSON/Markdown.
- **Mechanism counters (`AGENTS.md` §8.13, dedicated untimed runs):**
  - Measure `write(2)` syscalls targeting **only the AOF file descriptor** (excluding socket replies): prefer `perf`/`bpf` filtered to the AOF fd if available; otherwise use `strace -f -P <aof_path> -c -e trace=write` (or `strace -f -y -e trace=write` filtered to `<aof_path>`).
  - Run in dedicated **untimed** runs (never inside timed throughput replicates, because `strace` perturbs scheduling and coalescing) with identical op counts for both `before` and `after` at `P = 16` and `P = 1` under `fsync=everysec`.
  - Report total AOF-fd `write(2)` calls and `write(2)` calls per `SET`.
- **Sample size & interleaving:** `n = 20` replicates per cell across **4 interleaved arm-order blocks × 5 replicates** (`before/after`, `after/before`, `before/after`, `after/before`), with identical per-block `--seed-offset` across both arms in each block.
- **Host class, CPU isolation & foreign-load discard rule (`AGENTS.md` §8.11):**
  - Host hardware class (CPU model, core/thread count, memory, kernel, filesystem type, and exact server/client core split) will be filled in when the host is settled prior to locking this document.
  - Record `loadavg[0]`, CPU frequency, and `top -bn2 -d 0.2` process snapshots before, between, and after every arm in JSON, plus verify raw per-block `reply_length_sum` across arms (`AGENTS.md` §8.6).
  - **Pre-registered discard rule:** If free disk on the AOF device drops below `20 GiB`, or if `loadavg[0] >= nproc / 2` or any non-target process exceeds `50%` CPU in a block's pre-, mid-, or post-arm snapshot, discard the entire block immediately by rule (never select blocks after inspecting throughput) and report the discard in the run log.
- **Intervals (`AGENTS.md` §8.4):** Report both per-replicate BCa 95% CIs (`n = 20`, 2,000 resamples) and conservative 4-block `t`-intervals (`df = 3`) for all means and paired `after / before` ratios.

---

## Descriptive Targets & Predictions (No Blocking Floor)

No blocking throughput threshold is pre-set here (`AGENTS.md` §5); all results are reported descriptively with both BCa 95% and 4-block `t` intervals for owner review before any merge decision on PR `#94`:
- **`fsync=everysec` and `fsync=no` (`P = 16` and `P = 1`):** Quantify `after / before` throughput ratio and batch `p99` latency delta so the durability-vs-throughput trade-off of eliminating `SIGKILL` write loss is measured directly.
- **`fsync=always` and `fsync=off` (`P = 16`):** Control modes; report every `after / before` ratio with both BCa 95% and 4-block `t` intervals and explicitly flag any interval excluding `1.00x`.
- **Coalescing prediction (untimed AOF-fd syscall counter):** An uncontended `SET` issues its own AOF `write(2)`, while concurrent writes waiting behind the active `AofCommitState` batch coalesce into a single flush. Pre-registered prediction (not tuned post-hoc): under `after`, AOF-fd `write(2)` calls per `SET` increase over `before` and remain `< 1.0` per `SET` at `P = 16` with 32 concurrent connections; if measured `>= 1.0`, the prediction is reported as refuted rather than adjusted.
