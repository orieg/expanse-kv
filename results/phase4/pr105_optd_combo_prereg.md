# Pre-Registration: Redesigned PR `#105` (Option D) & PR `#105` + `#106` Combined EC2 Speed Campaign

**Status:** `LOCKED` prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (measured throughput, batch tail latency, and AOF log-byte overhead of redesigned PR `#105` Option D concurrent eviction alone and combined with PR `#106` per-pipeline AOF batch flush on a single isolated host).  
**Scope:** Execute one consolidated, single-instance EC2 campaign measuring:

1. **Sub-campaign A — Steady Eviction & No-Pressure Control (`base`, `p105`, `combo`, 3-arm blocks, 9 cells):** `evict_steady` (`--maxmemory 4194304 --eviction allkeys-lru`, below the `~9 MiB` 50k-key working set) across AOF `off`, `no`, `everysec`, `always` at `P = 16` and `P = 1`, plus a no-pressure control (`--maxmemory 0`, `everysec`, `P = 16`), reporting throughput, batch p99 (`us`), AOF log bytes per `SET` (`aof_bytes / (total_sets_executed + n_keys)`), replicate window (`s`), and `error_replies`.
2. **Sub-campaign B — `combo` vs `base` AOF `rw50` & Mixed Readers (`base`, `combo`, 2-arm blocks, 5 cells):** `rw50` at `maxmemory = 0` across `P = 16` and `P = 1` (`everysec` and `no`), plus the mixed read-only/writer connection cell (`--reader-conns 16` of `32`, `P = 16`, `everysec`).

---

## 1. Pinned Arms, Baseline Choice & Shared Client Binary

All binaries are built `--release --locked` on the same host outside the timed window, **one arm at a time with each arm's `CARGO_TARGET_DIR` deleted immediately after copying the binary** (minimizing peak disk and preventing stale-artifact reuse). Pairwise-distinct server binary SHA-256 verification runs before any timed cell, and all binary digests are recorded in the output JSON:

| Role | Arm ID | Pinned Commit SHA | Description |
| :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `fair_comparative_bench` from merged PR `#109` on `main` (reused identically across every arm and cell) |
| Server baseline | `base` | `da86de540c0bb3099df11869f228c7d38214f78f` | Current `main` (includes merged PR `#113` numeric cursors, PR `#103` `fmix64` shard hash, and PR `#114` results) |
| Server arm A | `p105` | `c448b1c92d2dfe7a48438953f1764381cb44611b` | Redesigned PR `#105` (Option D concurrent lock-striped eviction under `tx_gate.read()`, waiter-gated `notify_all`, `AtomicBool` replay-tracking fast path) rebased on `da86de5` |
| Server arm B | `combo` | `c9fb0fd090d648e0c93ce63c236ee73a119609de` | Branch `feat/pr105-plus-pr106-combo`: PR `#106` (per-pipeline AOF batch flush + Option B reader flush) applied cleanly on top of `c448b1c` |

- **Why `base = da86de5` is the right baseline:** `da86de5` is current `main` (including PR `#113` numeric cursors and PR `#103` `fmix64` hash), so both `p105` and `combo` are measured directly against the exact tree they would merge into.
- **Why `p106` alone is omitted:** `p106` vs `base` was already measured on this hardware class (`results/phase4/pr103_105_106_bench.md`), and Sub-campaign B (`rw50` at `maxmemory = 0`, where eviction never runs) together with `evict_nopressure_p16_everysec` cleanly separate `#105` overhead from `#106` batch-flush overhead without adding a 4th server arm.
- **Internal eviction counters:** `INFO` does not expose `aof_eviction_concurrent_total` or `aof_eviction_slow_path_total`, so they are intentionally omitted (no new endpoint added).

---

## 2. Host Hardware Class & Isolation

- **Host hardware class:** 4th-Gen AMD EPYC (Zen 4, 16 physical cores / 16 vCPUs, SMT off), 32 GiB RAM, Amazon Linux 2023 (`x86_64`, Linux 6.1+), XFS on 80 GiB encrypted `gp3` EBS volume (`3,000 IOPS`, `125 MiB/s` baseline).
- **Instance shutdown timer & detached execution:** `28,800 s` (`shutdown -h +480`). Executed detached on the instance with explicit `HOME=/root` and `TMPDIR` inside the workspace, packaging raw artifacts/logs/report into `<out_prefix>_raw.tar.gz` + `<out_prefix>_raw.sha256` and writing a `DONE` status file with exit code.
- **CPU pinning:** Server pinned to physical cores `0-7`; client pinned to physical cores `8-15`.
- **Runner script:** [`scripts/bench_pr105_optd_combo.sh`](../../scripts/bench_pr105_optd_combo.sh), executed with its committed defaults and no op-count, block, or replicate overrides (only `--out-prefix` set).
- **Storage isolation:** Fresh server process and fresh empty AOF file on the real XFS `gp3` block device (never `tmpfs`) per `(sub-campaign, block, arm, cell)`, deleted immediately after recording `aof_bytes`. No `BGREWRITEAOF` is issued during timed runs.

---

## 3. Cell Matrix, Op-Count Arithmetic & Execution Budget

Every timed cell uses **`n = 20` replicates** across **4 interleaved arm-order blocks × 5 replicates** (3-arm blocks rotate `base/p105/combo, p105/combo/base, combo/base/p105, base/combo/p105`; 2-arm blocks alternate `base/combo, combo/base, base/combo, combo/base`) with identical per-block `--seed-offset` across arms. Every `fsync=everysec` cell is sized for **`>= 5 s` per replicate** at the fastest plausible arm (`base` measured at `161 kops/s` on `evict_p16_everysec` and `137 kops/s` on `evict_p1_everysec` in `results/phase4/pr103_105_106_bench.md`, so `900,000` ops at `P=16` yields `~5.6 s` and `750,000` ops at `P=1` yields `~5.5 s`), with any `everysec` cell whose actual window falls under `5 s` flagged `UNDER_5S` in the report rather than re-run.

### Sub-campaign A — Steady Eviction & No-Pressure Control (`base`, `p105`, `combo`, `N = 50,000`, `64 B` values, `32` conns)

| Cells (9 total) | `maxmemory` | AOF `fsync` | `P` | Ops / rep | Peak AOF / block cell | Window / rep (expected / 20k floor) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `evict_p16_off` | `4 MiB` | `off` | `16` | `750,000` | `0` | `~3.0 s` / `37.5 s` `(projected)` |
| `evict_p16_no` | `4 MiB` | `no` | `16` | `900,000` | `~0.85 GiB` | `~5.5–8.0 s` / `45.0 s` `(projected)` |
| `evict_p16_everysec` | `4 MiB` | `everysec` | `16` | `900,000` | `~0.85 GiB` | `>= 5 s` (`~5.6–8.0 s`) / `45.0 s` `(projected)` |
| `evict_p16_always` | `4 MiB` | `always` | `16` | `15,000` | `~14 MiB` | `~13–27 s` (`gp3` IOPS cap caveat, `(projected)`) |
| `evict_p1_off` | `4 MiB` | `off` | `1` | `500,000` | `0` | `~2.5 s` / `25.0 s` `(projected)` |
| `evict_p1_no` | `4 MiB` | `no` | `1` | `750,000` | `~0.70 GiB` | `~5.3–7.5 s` / `37.5 s` `(projected)` |
| `evict_p1_everysec` | `4 MiB` | `everysec` | `1` | `750,000` | `~0.70 GiB` | `>= 5 s` (`~5.5–7.5 s`) / `37.5 s` `(projected)` |
| `evict_p1_always` | `4 MiB` | `always` | `1` | `15,000` | `~14 MiB` | `~13–28 s` (`gp3` IOPS cap caveat, `(projected)`) |
| `evict_nopressure_p16_everysec` (control) | `0` | `everysec` | `16` | `6,000,000` | `~3.80 GiB` | `>= 5 s` (`~11.6 s` base, `(projected)`) |

### Sub-campaign B — `combo` vs `base` AOF `rw50` & Mixed Readers (`maxmemory = 0`, `N = 50,000`, `64 B` values, `32` conns)

| Cells (5 total) | Workload & Mix | AOF `fsync` | `P` | Ops / rep | Peak AOF / block cell | Projected window / rep |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `rw50_p16_everysec` | `rw50` (32 mixed) | `everysec` | `16` | `7,500,000` | `~2.36 GiB` | `>= 5 s` (`~5.9–8.0 s`, `(projected)`) |
| `rw50_p16_no` | `rw50` (32 mixed) | `no` | `16` | `7,500,000` | `~2.36 GiB` | `~5.5–7.6 s` `(projected)` |
| `rw50_p1_everysec` | `rw50` (32 mixed) | `everysec` | `1` | `3,500,000` | `~1.10 GiB` | `>= 5 s` (`~5.6–6.4 s`, `(projected)`) |
| `rw50_p1_no` | `rw50` (32 mixed) | `no` | `1` | `3,500,000` | `~1.10 GiB` | `~5.3–6.2 s` `(projected)` |
| `rw50_mix16_p16_everysec` | `rw50`, `--reader-conns 16` | `everysec` | `16` | `30,000,000` | `~1.20 GiB` | `stop_on_first_finish` (`NOT_COMPARABLE` checksum, `(projected)`) |

- **Instance shutdown-timer budget (`28,800 s`, `shutdown -h +480`, with `20 kops/s` eviction floor):**
  - 4 `--release --locked` builds (one at a time, target deleted post-build): `~320 s` `(projected)`
  - Sub-campaign A (3 arms × 20 reps = 60 arm-reps/cell): `~4,360 s` expected / **`~16,010 s` at `20 kops/s` eviction floor** (`273M` ops across 6 `off`/`no`/`everysec` cells ÷ `20k` = `13,650 s` + `~1,640 s` for `always` + `~720 s` for `nopressure`, `(projected)`)
  - Sub-campaign B (2 arms × 20 reps = 40 arm-reps/cell): `~1,420 s` `(projected)`
  - Up to 2 block discards headroom: `~1,500 s` `(projected)`
  - **Grand total:** `~7,600 s` expected / **`~19,250 s` at `20 kops/s` worst-case floor** `(projected)`, leaving **`> 9,500 s`** of margin inside the `28,800 s` auto-shutdown timer.
- **`always` volume IOPS caveat:** On baseline `gp3` (`3,000 IOPS`), `fsync=always` may be limited by the volume IOPS cap (not independently measured).

---

## 4. Statistical Inference, Foreign-Load Discard Rule & Fail-Closed Policy

- **Primary inference (`AGENTS.md` §8.4):** Conservative **4-block paired `t` 95% interval (`df = 3`)** over block-level arm ratios. BCa 95% intervals (`2,000` resamples over `n = 20`) are reported descriptively only.
- **Post-build idle check (`AGENTS.md` §8.11):** Wait up to `90 s` until `loadavg[0] < nproc / 2` and verify `>= 20 GiB` free on the AOF block device.
- **Per-block foreign-load discard rule:** Snapshot `loadavg[0]`, CPU frequency, free disk, `foreign_top`, and `kernel_top` before each arm, mid-cell (`0.5 s` after client start), and after each arm. Discard a block only if free disk `< 20 GiB` or any foreign user process exceeds `50%` of one core. At most `2` discards permitted; on a 3rd discard, abort with `Status: UNRUN` and exit non-zero.
- **Fail-closed (`AGENTS.md` §8.1):** Any missing arm JSON, non-zero `error_replies`, unparsed JSON, empty AOF on an AOF-enabled cell, `checksum` mismatch on any comparable cell (13 of 14 cells; `rw50_mix16_p16_everysec` is explicitly `NOT_COMPARABLE` with `error_replies == 0` enforced), or early abort writes `<out_prefix>.json` and `<out_prefix>.md` with **`Status: UNRUN`** before exiting non-zero.

---

## 5. Pre-Lock Linux Dry-Run Disclosure

Prior to locking this pre-registration, `scripts/bench_pr105_optd_combo.sh` was dry-run end-to-end on the exact 4 pinned SHAs (`8beaa16`, `da86de5`, `c448b1c`, `c9fb0fd`) in a 4-core Linux container (`--only all --blocks 1 --reps-per-block 2 --n-keys 2000 --evict-maxmemory 131072` with tiny op counts `512–4,096`, scratch output in gitignored `results/quick/pr105_optd_combo_dryrun.{json,md}`) strictly to verify per-arm build + target deletion, pairwise-distinct server SHA-256 checks, CLI flags, graceful shutdown, AOF bytes/`SET` accounting, p99 extraction, window flagging, and `NOT_COMPARABLE` mix handling. The dry-run finished **`Status: PASS`** (`discards: 0/2`, `error_replies: 0` across all 14 cells, `EXACT_MATCH` on all 13 comparable cells, `NOT_COMPARABLE` on `rw50_mix16_p16_everysec`). Observed dry-run diagnostics (not benchmark results): `evict_steady` AOF bytes/`SET` was `128.0` (`base`) vs `172.2–179.5` (`p105` and `combo`) under eviction, `128.0` across all three arms on `evict_nopressure_p16_everysec`, and `0.0` on AOF `off`.

---

## 6. Descriptive Predictions (No Blocking Floors)

No blocking throughput floor is pre-set (`AGENTS.md` §5); all comparisons are reported descriptively with 4-block `t` (primary) and BCa 95% (descriptive) intervals:

1. **Redesigned PR `#105` (`p105` vs `base`):**
   - Full-cache `evict_steady` (`everysec` and `no`): `p105` achieves **`~0.70–0.85x`** of `base` (unmeasured prediction), with batch p99 near `base`.
   - `evict_p16_always` and `evict_p1_always`: `p105` is not slower than **`0.95x`** of `base` (unmeasured prediction; subject to the `gp3` volume IOPS cap caveat).
   - `evict_nopressure_p16_everysec`: `p105` is near **`1.00x`** of `base` (unmeasured prediction), directly testing the `aof_cond.notify_all()` waiter-gate fix against the earlier `c06c5eb` regression (`0.875x` `[0.866, 0.884]` in `results/phase4/pr103_105_106_bench.md`).
   - AOF-`off` controls (`evict_p16_off`, `evict_p1_off`): `p105` is near **`1.00x`** of `base` (unmeasured prediction), testing the `track_evictions` `AtomicBool` fast path against the earlier `c06c5eb` `0.968x`/`0.975x`.
2. **Combined PR `#105` + `#106` (`combo` vs `base` and `combo` vs `p105`):**
   - Full-cache `evict_steady` at `P=16` (`evict_p16_everysec` and `evict_p16_no`): `combo` achieves **`~0.65–0.80x`** of `base` and **`~0.90–1.00x`** of `p105` (unmeasured predictions; per-pipeline batch flush adds small overhead at `P=16` while preserving zero acknowledged write loss across `SIGKILL`).
   - On `rw50_p16_everysec` and `rw50_p16_no`: `combo` achieves **`~0.75x`** of `base` or better (unmeasured prediction).
   - On `rw50_p1_everysec` and `rw50_p1_no`: `combo` achieves **`~0.85–0.90x`** of `base` (unmeasured prediction, tracking PR `#106`'s measured `0.882x`/`0.858x` at `P=1`).
3. **Honest refutation:** Any prediction contradicted by the measured 4-block `t` 95% intervals is reported as refuted rather than adjusted post-hoc.
