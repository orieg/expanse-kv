# Pre-Registration: `#117` Residual-Cost Diagnosis of PR `#105` Option D

**Status:** `LOCKED` prior to execution (`AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (instrument-backed diagnostic attribution of the two residual slowdowns tracked in `#117`; **no blocking throughput or latency threshold**).  
**Evidence baseline (`READ`):** [`results/phase4/pr105_optd_combo_bench.md`](pr105_optd_combo_bench.md) measured on a 16-physical-core 4th-Gen AMD EPYC (Zen 4, SMT off) host:
1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `fsync = everysec`): `p105 / base = 0.898x` `[0.892, 0.905]` (`+11.36%` wall time/op; AOF `128.0` B/`SET` on both arms; no eviction occurs).
2. Full-cache steady-eviction batch p99 (`--maxmemory 4194304 --eviction allkeys-lru`): `P = 1` `332.8 -> 3,100.9 us` (`no`) and `334.0 -> 3,111.7 us` (`everysec`); `P = 16` `3,526.6 -> 8,824.4 us` (`no`) and `3,571.5 -> 9,011.9 us` (`everysec`).

---

## 1. Pinned Arms (Isolating PR `#105` Without `#118`/`#116`)

Uninstrumented timed/profiling arms isolate PR `#105` (`bf478ef`) directly against its first parent (`19321a0`). Diagnostic counter builds live on separate branches and are run **only** for untimed counter collection (never mixed into timed QPS/p99 measurements):

| Role | Arm ID | Pinned Commit SHA | Branch | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `main` (PR `#109`) | `fair_comparative_bench` |
| Uninstrumented base | `parent` | `19321a0419079754aa5bec50a611375fdd1fbb29` | `main` (`bf478ef^1`) | Exact pre-PR-`#105` tree (for `perf task-clock` & `strace futex`) |
| Uninstrumented PR `#105` | `p105` | `bf478ef0183cd18286e7e1cabfeae0431a803f88` | `main` (PR `#105`) | Exact PR `#105` merge commit (for `perf task-clock`, `strace futex`, and `p105`-vs-`p105` null flamegraph diff) |
| Counter build (base) | `parent_ctr` | `99685a9707a91b9a5df9838692e5dde6a0212939` | `exp/diag-117-19321a0-counters` | Untimed `aof_mutex` / `aof_cond` wait-time counters on `19321a0` (never merged) |
| Counter build (PR `#105`) | `p105_ctr` | `c116b7d1dc1f05f1d35bc2b3bd3f059329c65a87` | `exp/diag-117-bf478ef-counters` | Untimed `aof_eviction_concurrent_total`, `aof_eviction_slow_path_total`, CAS retries, slow-path stall ns, and `aof_mutex` / `aof_cond` wait-time counters on `bf478ef` (never merged) |

---

## 2. Target Cells & Instrumentation Plan

- **Host hardware class:** 16-physical-core 4th-Gen AMD EPYC (Zen 4, SMT off), 30–32 GiB RAM, Amazon Linux 2023, XFS on `gp3` EBS volume (`3,000 IOPS`, `125 MiB/s`), server pinned `0-7`, client pinned `8-15`.
- **Target cells (`N = 50,000`, `64 B` values, `32` conns, `2` recorded replicates per cell at the locked per-repeat op counts, preceded by one unrecorded warmup repeat):**
  1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `fsync = everysec`, `6,000,000` ops/repeat)
  2. `evict_p1_everysec` and `evict_p1_no` (`--maxmemory 4194304 --eviction allkeys-lru`, `P = 1`, `750,000` ops/repeat)
  3. `evict_p16_everysec` and `evict_p16_no` (`--maxmemory 4194304 --eviction allkeys-lru`, `P = 16`, `900,000` ops/repeat)
- **Pre-data amendment (applied prior to any locked diagnostic run; ratified prior to any locked run via PR #125 per `AGENTS.md` §5):** `scripts/diag_pr105_residual.sh` sets `--replicates 2` (at the locked per-repeat op counts above, preceded by `fair_comparative_bench`'s unrecorded warmup repeat) because `fair_comparative_bench @ 8beaa16` (`bca_ci_95`) requires `>= 2` replicates. Any non-locked parameter (`n_keys`, `evict_maxmemory`, `replicates`, per-repeat op counts, or CPU sets) forces `status = "SCRATCH"` and suppresses `H1–H4` verdicts in `scripts/analyze_pr105_diag.py`. Thresholds, falsifiers, and analysis are unchanged.
- **Hardware PMU preflight probe (`UNVERIFIED` on virtualized AMD Zen 4):** Run `perf stat -e cycles,instructions true` once at startup and record `PMU_AVAILABLE=true|false`. Per AWS EC2 Nitro documentation (`UNVERIFIED` on the target instance until probed), virtualized AMD Zen 4 instances typically report `<not supported>` for hardware PMU events; if unavailable, do not infer microarchitectural causes (`AGENTS.md` §8.13).
- **Primary software & in-process instruments (all untimed, fixed op count):**
  1. **Differential `perf record -e task-clock -F 999 -g --call-graph fp`** (uninstrumented `parent` and `p105` built with `RUSTFLAGS="-C force-frame-pointers=yes"`) on `evict_nopressure_p16_everysec` and `evict_p1_everysec`, plus a **`p105` vs `p105` null flamegraph diff** to measure profiler noise floor.
  2. **Untimed `strace -f -c -e futex,write,fdatasync`** on `parent` vs `p105` across `evict_nopressure_p16_everysec` and `evict_p1_everysec`.
  3. **Untimed diagnostic counter runs** (`parent_ctr` vs `p105_ctr`), capturing the `DIAG_117_SUMMARY={...}` stderr JSON emitted on graceful shutdown.

---

## 3. Explicit Hypothesis Falsifiers (`AGENTS.md` §8.13)

Correlation in a profiler is not attribution. Each candidate hypothesis carries an explicit falsifier *(baseline figures `(measured: 16-physical-core 4th-Gen AMD EPYC Zen 4, SMT off, 6a04ccb)`; falsifier cutoffs `(target)`)*:

| Hypothesis | Target Phenomenon | Evaluation Mode | Falsifier & Scope Limit |
| :--- | :--- | :---: | :--- |
| **H1 (`tx_gate.write()` slow-path fallback)** | Full-cache `P=1`/`P=16` batch p99 jump (`333 -> 3,101 us`, `3,527 -> 8,824 us`) | **Automated** (`scripts/analyze_pr105_diag.py`) | **Zero-count falsifier only:** `FALSIFIED` iff `aof_eviction_slow_path_total == 0` across the run. If `> 0`, verdict is `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY` — counter builds record aggregate totals/max without per-batch p99 tail correlation, so magnitude attribution is **UNTESTABLE** by this campaign. |
| **H2 (`evict_concurrent_step` CAS retry churn)** | Full-cache `P=1`/`P=16` batch p99 jump | **Automated** (`scripts/analyze_pr105_diag.py`) | **Zero-count falsifier only:** `FALSIFIED` iff `diag_evict_cas_retries_total == 0` across the run. If `> 0`, verdict is `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY` — aggregate average retry rates cannot adjudicate a `p99` tail jump at `P=16`, so magnitude attribution is **UNTESTABLE** by this campaign. |
| **H3 (`aof_mutex` / `aof_cond` wait contention)** | `evict_nopressure_p16_everysec` `0.898x` (`+11.36%` wall time/op) | **Automated** (`scripts/analyze_pr105_diag.py`) | Wait counters sum across server worker threads; server worker count comes from `std::thread::available_parallelism()` under `taskset -c "$SERVER_CPUS"` (`8` on `0-7`, with actual `/proc/<pid>/status` thread count also recorded). Denominator is `total_worker_wall_ns = elapsed_ns * server_worker_threads`. `FALSIFIED` iff `((p105_wait_ns - parent_wait_ns) / parent_total_worker_wall_ns) < 0.0284` (`< 25%` of the measured `+11.36%` wall-time slowdown); otherwise `CONSISTENT_WITH_H3`. |
| **H4 (per-command CPU overhead in `router.rs`/`engine.rs`)** | `evict_nopressure_p16_everysec` `0.898x` | **Manual** (`perf diff` inspection) | `FALSIFIED` iff differential `task-clock` flamegraph (`p105` vs `parent`) shows no hot-path function delta exceeding the `p105`-vs-`p105_null` diff noise band. Recorded manually from committed `perf diff` outputs. |

---

## 4. Runner, Analyzer & Fail-Closed Policy

- **Runner:** [`scripts/diag_pr105_residual.sh`](../../scripts/diag_pr105_residual.sh) (supports `--dry-run` launching nothing; writes `UNRUN` JSON on any early abort; signals the traced child `expanse-kv` PID in Phase 3 `strace` with a bounded wait and fails loud on missing/unparsed `.strace.txt` summaries).
- **2026-12-02 runner defect note (Run 1 `H4 = UNRUN`):** In locked Run 1, `scripts/diag_pr105_residual.sh` built the frame-pointer `parent` and `p105` servers under distinct filenames (`expanse_parent` and `expanse_p105`), so `perf diff` could not pair user-space symbols between them (`H4` for Run 1 is `UNRUN`). The runner was fixed before a second locked run to place both builds under the same basename (`bins/parent/expanse-kv` and `bins/p105/expanse-kv`) and to fail loud (`UNRUN`) if any `perf diff` pairs zero user-space symbols from the server binary. No thresholds, falsifiers, cells, parameters, or op counts were changed.
- **Automated H1–H3 evaluator:** [`scripts/analyze_pr105_diag.py`](../../scripts/analyze_pr105_diag.py) + [`scripts/test_analyze_pr105_diag.py`](../../scripts/test_analyze_pr105_diag.py).
- **Host load record (`AGENTS.md` §8.11):** Snapshot `loadavg[0]`, `cpu0` frequency, governor, free disk (`>= 20 GiB`), and delta-CPU `foreign_top` (`max_foreign_cpu_pct <= 50%`) before and after each diagnostic run (ignoring both `strace` and its traced child PID in Phase 3). Any dirty host snapshot (`dirty_count > 0`) invalidates the diagnostic run and forces `status = "UNRUN"` in `scripts/analyze_pr105_diag.py`.
- **No threshold:** Verdict is purely diagnostic (`FALSIFIED` / `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY` / `CONSISTENT_WITH_H3` / `MANUAL_PERF_DIFF`, or `UNRUN` on any harness/tool failure).
