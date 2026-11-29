# Pre-Registration: Page-Cache AOF Batch Flush (`#84` / PR `#94`) Throughput & Syscall Benchmark

**Status:** `DRAFT` (host selection pending; will be updated to `LOCKED` and merged to `main` prior to timed execution per `AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (measured throughput and AOF-fd `write(2)` syscall-count impact of flushing `BufWriter` to the OS page cache per coalesced commit batch under `fsync=everysec` and `fsync=no`).  
**Scope:** Measure the before/after throughput, batch tail latency (`batch_p99_us`, confirmed emitted by `fair_comparative_bench` at `15964b7`), and AOF-fd `write(2)` syscall cost of PR `#94` (`#84`), which flushes `AofWriter`'s user-space `BufWriter` to the OS page cache once per coalesced commit batch before replying under `fsync=everysec` and `fsync=no` (eliminating process-`SIGKILL` acknowledged-write loss while leaving `fsync=always` and `fsync=off` semantics unchanged).

---

## Experimental Protocol

- **Runner script:** [`scripts/bench_aof_page_cache.sh`](../../scripts/bench_aof_page_cache.sh), which starts `expanse-kv serve --bind 127.0.0.1 --port 16389 --workers 8 --aof <aof_path> --fsync <mode>` (omitting `--aof`/`--fsync` for `off`), pins server and client to disjoint physical core sets, enforces the foreign-load discard rule, and verifies per-replicate `reply_length_sum`.
- **Server arms (pinned SHAs, both built `--release --locked` on the same host):**
  1. `before` (`15964b728a0f6655d8271ce461b26946f9e926ea`): `main` baseline prior to PR `#94` (256 KiB user-space `BufWriter` flushed only on buffer fill, `fsync=always`, or `everysec` timer).
  2. `after` (`e81754622a5093a9a1183a8d19f18ba5ac386fc0`): PR `#94` head (flushes `BufWriter` to OS page cache once per coalesced commit batch under `Always`, `EverySec`, and `No`).
- **Client binary (shared across both arms):** Single `fair_comparative_bench` binary built `--release --locked` from pinned SHA `15964b7` and reused identically against both `before` and `after`, so only the server binary differs.
- **Primary workload (`P = 16`):** `rw50` (50% `GET` / 50% `SET`, uniform, `N = 50,000`, `64 B` values, `32` connections, `P = 16`, `400,000` ops/replicate for `everysec`/`no`/`off`, `30,000` ops/replicate for `always`).
- **Unpipelined control (`P = 1`):** `rw50` (`N = 50,000`, `64 B` values, `32` connections, `P = 1`, `40,000` ops/replicate) under `fsync=everysec` and `fsync=no` to bound flush overhead without client pipelining.
- **Modes:** `fsync=everysec`, `fsync=no`, `fsync=always`, and `fsync=off` (AOF disabled control) at `P = 16`; `fsync=everysec` and `fsync=no` at `P = 1`.
- **Per-replicate AOF isolation & storage:**
  - Fresh server process and fresh empty AOF file per replicate.
  - No `BGREWRITEAOF` is ever issued during timed runs (the server at `15964b7` has no automatic AOF rewrite).
  - AOF stored on a real block device (not `tmpfs`); filesystem type and configured block-device IOPS / throughput (e.g. `gp3` baseline `3,000 IOPS`, `125 MiB/s` if run on EBS `gp3`) are recorded in the results JSON/Markdown.
  - **Volume IOPS caveat for `fsync=always`:** On network-attached or IOPS-capped volumes (such as baseline `gp3`), both arms at `fsync=always` may be bottlenecked by the volume IOPS cap, so a ratio near `1.00x` there cannot by itself establish that server CPU cost is unchanged.
- **Mechanism counters (`AGENTS.md` §8.13, dedicated untimed runs):**
  - Measure `write(2)` syscalls targeting **only the AOF file descriptor** (excluding socket replies): `strace -f -P <aof_path> -c -e trace=write` (or `perf`/`bpf` filtered to the AOF fd if available).
  - Run in dedicated **untimed** runs (never inside timed throughput replicates, because `strace` perturbs scheduling and coalescing) with identical op counts (`40,000` ops at `P = 16`, `10,000` ops at `P = 1`) for both `before` and `after` under `fsync=everysec`.
  - Report total AOF-fd `write(2)` calls and `write(2)` calls per `SET`.
- **Sample size & interleaving:** `n = 20` replicates per cell across **4 interleaved arm-order blocks × 5 replicates** (`before/after`, `after/before`, `before/after`, `after/before`), with identical per-replicate `--seed-offset` across both arms.
- **Host class, CPU isolation & foreign-load discard rule (`AGENTS.md` §8.11):**
  - Host hardware class (CPU model, core/thread count, memory, kernel, filesystem type, volume IOPS/throughput, and exact server/client core split) will be filled in when the host is settled prior to locking this document.
  - **Pre-run idle check:** Total `loadavg[0] < nproc / 2` and `>= 20 GiB` free on the AOF device before starting the session.
  - **Per-block foreign-load snapshots:** Record `loadavg[0]`, CPU frequency, free disk, and `top -bn2 -d 0.2` process CPU in pre-, mid-, and post-arm snapshots. `loadavg[0]` is recorded for diagnostics but is NOT a mid/post discard trigger (since the server and client themselves load 16 cores). Discard a block **only** if free disk drops below `20 GiB` or any **foreign** process (explicitly excluding the server PID, client PID, runner script PID, and `top`) exceeds `50%` of one core.
  - **Maximum discards:** Up to `2` discarded blocks total across the campaign. If a 3rd block is discarded, stop immediately, write the report with status `UNRUN`, and exit non-zero (never extend indefinitely or select blocks after seeing throughput).
  - Verify raw per-replicate `reply_length_sum` across arms (`AGENTS.md` §8.6).
- **Intervals (`AGENTS.md` §8.4):** Report both per-replicate BCa 95% CIs (`n = 20`, 2,000 resamples) and conservative 4-block `t`-intervals (`df = 3`) for all means and paired `after / before` ratios.

---

## Descriptive Targets & Predictions (No Blocking Floor)

No blocking throughput threshold is pre-set here (`AGENTS.md` §5); all results are reported descriptively with both BCa 95% and 4-block `t` intervals for owner review before any merge decision on PR `#94`:
- **`fsync=everysec` and `fsync=no` (`P = 16` and `P = 1`):** Quantify `after / before` throughput ratio and `batch_p99_us` latency delta so the durability-vs-throughput trade-off of eliminating `SIGKILL` write loss is measured directly.
- **`fsync=always` and `fsync=off` (`P = 16`):** Control modes; report every `after / before` ratio with both BCa 95% and 4-block `t` intervals and explicitly flag any interval excluding `1.00x` (noting the volume IOPS cap caveat for `fsync=always`).
- **Coalescing prediction (untimed AOF-fd syscall counter):** An uncontended `SET` issues its own AOF `write(2)`, while concurrent writes waiting behind the active `AofCommitState` batch coalesce into a single flush. Pre-registered prediction (not tuned post-hoc): under `after`, AOF-fd `write(2)` calls per `SET` increase over `before` and remain `< 1.0` per `SET` at `P = 16` with 32 concurrent connections; if measured `>= 1.0`, the prediction is reported as refuted rather than adjusted.
