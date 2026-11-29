# Pre-Registration: Striped + Sequenced AOF Ordering Throughput Benchmark

**Status:** LOCKED prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Scope:** Measure AOF-on `rw50` write throughput recovery (and `AOF-off` regression control) of the 64-stripe `AofKeyGate` + pre-visibility global sequence + `fsync=always` group-commit implementation against both pre-PR `#74` (`8149223`) and PR `#74` (`36b5e7f`).

---

## Experimental Protocol

- **Arms (all built `--release --locked` on the same host):**
  1. `pre_pr74` (`8149223`): post-mutation `aof_mutex` (racy, baseline reference).
  2. `pr74` (`36b5e7f`): global `aof_mutex` held across engine mutation and AOF append.
  3. `striped` (clean `main` HEAD after the striped AOF PR merges): 64-stripe `AofKeyGate` + pre-visibility global sequence (`AofCommitState` / `AofSeqTicket`) + off-lock RESP encoding + coalesced group commit under `FsyncPolicy::Always`.
- **Workload:** `rw50` (50% `GET` / 50% `SET`, uniform, `N = 50,000`, `64 B` values, `32` connections, `P = 16`, `400,000` ops/replicate for `everysec`/`no`/`off`, `30,000` ops/replicate for `always`).
- **Modes:** `fsync=everysec`, `fsync=no`, `fsync=always`, and `fsync=off` (AOF disabled regression control).
- **Sample size & interleaving:** `n = 20` replicates per cell across **4 interleaved arm-order blocks × 5 replicates** (`pre_pr74/pr74/striped`, `pr74/striped/pre_pr74`, `striped/pre_pr74/pr74`, `pre_pr74/striped/pr74`).
- **CPU isolation & host hygiene:** Server pinned to `0-7` (8 physical cores), client pinned to `8-15,24-31` (8 physical cores), exclusive `/run/expanse-bench/expanse-bench.flock`, clean committed `main` HEAD, `loadavg[0] < nproc / 2`, `>= 20 GiB` free disk, and per-arm `top -bn2 -d 0.2` delta CPU + `cpu0` frequency snapshots recorded in JSON.
- **Intervals:** Report both per-replicate BCa 95% CIs (`n = 20`, 2,000 resamples) and conservative 4-block `t`-intervals (`df = 3`) for all means and paired ratios (`striped / pr74` and `striped / pre_pr74`).

---

## Descriptive Targets (No User-Set Blocking Floor)

No blocking throughput floor was set by the user; results are reported descriptively with both BCa 95% and 4-block `t` intervals, checking:
- `fsync=everysec` and `fsync=no`: quantify recovery ratio `striped / pr74` (unmeasured target `> 1.0x`) and retention vs `pre_pr74`.
- `fsync=always`: quantify group-commit gain `striped / pr74` (unmeasured target `>= 1.0x`).
- `fsync=off`: verify zero regression (`striped / pr74` 4-block `t` interval bracketing `1.00x`, unmeasured target).
