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

---

## 5. Results (2026-12-02)

Two locked diagnostic runs were executed on dedicated cloud hosts matching §2 (`AMD EPYC 9R14`, 16 physical cores / 16 vCPU, SMT off, 30 GiB RAM, `Linux 6.18.62-127.181.amzn2023.x86_64`, 80 GiB encrypted `gp3` at 3,000 IOPS / 125 MiB/s, `perf 6.1.190-237.446.amzn2023.x86_64`, `strace 6.12`, `rustc 1.100.1`, `Python 3.9.25`). All text artifacts are committed under [`results/phase4/pr105_residual_diag/run1/`](pr105_residual_diag/run1/) and [`results/phase4/pr105_residual_diag/run2/`](pr105_residual_diag/run2/).

### 5.1 Per-Run Summary & Mechanical Checks

| Field | Locked Run 1 `(measured: AMD EPYC 9R14 16 vCPU, 72eb055)` | Locked Run 2 `(measured: AMD EPYC 9R14 16 vCPU, 517b7e3)` |
| :--- | :--- | :--- |
| Runner commit | `72eb055` | `517b7e3` (PR `#129` `perf diff` pairing fix) |
| Pinned arms | `client=8beaa16`, `parent=19321a0`, `p105=bf478ef`, `parent_ctr=99685a9`, `p105_ctr=c116b7d` | Identical (`client=8beaa16`, `parent=19321a0`, `p105=bf478ef`, `parent_ctr=99685a9`, `p105_ctr=c116b7d`) |
| Runner exit code (`rc`) | `0` | `0` |
| Analyzer status | `COMPLETE` (`non_locked_params=[]`) | `COMPLETE` (`non_locked_params=[]`) |
| Hardware PMU probe | `PMU_AVAILABLE=true` | `PMU_AVAILABLE=true` |
| Host snapshots | `40/40` clean, `0` dirty (`max_loadavg_1m=5.40`, `max_foreign_cpu_pct=0.0`, `min_free_gib=73`) | `40/40` clean, `0` dirty (`max_loadavg_1m=6.45`, `max_foreign_cpu_pct=0.0`, `min_free_gib=73`) |
| Client JSON / error replies | `20/20` files, `0` error replies | `20/20` files, `0` error replies |
| `perf` recordings | `6/6` clean `SIGINT` exit, `0` lost samples | `6/6` clean `SIGINT` exit, `0` lost samples |
| `perf diff` pairing (`expanse-kv`) | Defective (`expanse_parent` vs `expanse_p105`; `0` user-space pairs) | `4/4` PASS (`84`, `106`, `89`, `128` paired symbols) |
| `strace` / counter logs | `4/4` strace summaries, `10/10` counter logs | `4/4` strace summaries, `10/10` counter logs |
| **H1 verdict** | `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY` (all 4 evict cells) | `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY` (all 4 evict cells) |
| **H2 verdict** | `FALSIFIED` (all 4 evict cells; `0` CAS retries) | `FALSIFIED` (all 4 evict cells; `0` CAS retries) |
| **H3 verdict** (`threshold = 0.0284`) | `CONSISTENT_WITH_H3` (`0.1417`) | `CONSISTENT_WITH_H3` (`0.0909`) |
| **H4 verdict** | `UNRUN` (runner binary-naming defect; §4 note) | `NOT_FALSIFIED` (manual reading below) |

### 5.2 H3 (`aof_mutex` / `aof_cond` Wait Contention)

Reported separately as measured without averaging across runs (threshold `0.0284` = 25% of baseline `+11.36%` slowdown):
- **Run 1** `(measured: AMD EPYC 9R14 16 vCPU, 72eb055)`: `wait_delta_share_of_worker_wall = 0.1417` (`0.141665948936916`) -> `CONSISTENT_WITH_H3` ([`run1/pr105_residual_diag.json`](pr105_residual_diag/run1/pr105_residual_diag.json)).
- **Run 2** `(measured: AMD EPYC 9R14 16 vCPU, 517b7e3)`: `wait_delta_share_of_worker_wall = 0.0909` (`0.09094967104349932`) -> `CONSISTENT_WITH_H3` ([`run2/pr105_residual_diag.json`](pr105_residual_diag/run2/pr105_residual_diag.json)).
- **Run-to-run spread:** `0.0909` to `0.1417` (spread `0.0507`); both runs clear the `0.0284` threshold by more than `3x`.

### 5.3 H4 Manual Reading (Run 2; Single-Agent, Not Independently Reviewed)

> **Disclosure:** This H4 reading is a manual, single-agent reading of the committed Run 2 `perf diff` files (`results/phase4/pr105_residual_diag/run2/perf/diff_*.txt`) per §3; it has not been independently peer-reviewed. Run 1 H4 is `UNRUN` due to the binary-naming defect documented in §4.

- **`evict_nopressure_p16_everysec`** `(measured: AMD EPYC 9R14 16 vCPU, 517b7e3)`:
  - Null noise band (`max |delta|` in [`diff_p105_null_evict_nopressure_p16_everysec.txt`](pr105_residual_diag/run2/perf/diff_p105_null_evict_nopressure_p16_everysec.txt)): **`0.10 pp`** (`0.47%` baseline, `+0.10%` on `<expanse_kv::router::AofSeqTicket>::commit`).
  - Rows exceeding `0.10 pp` in [`diff_parent_vs_p105_evict_nopressure_p16_everysec.txt`](pr105_residual_diag/run2/perf/diff_parent_vs_p105_evict_nopressure_p16_everysec.txt) (`16` rows total; top shifts):
    - `[kernel.kallsyms] [k] _raw_spin_unlock_irqrestore`: `11.05%` -> `+3.03 pp`
    - `expanse-kv [.] <expanse_trie::sync::StrReader>::get`: `27.39%` -> `-2.69 pp`
    - `expanse-kv [.] <expanse_kv::router::ServerState>::dispatch_set_once`: no baseline (new in `p105`) -> `+1.40 pp`
    - `expanse-kv [.] <std::sys::sync::mutex::futex::Mutex>::lock_contended`: `9.73%` -> `-0.56 pp`
    - `expanse-kv [.] <expanse_kv::router::ServerState>::commit_aof_raw_ordered`: `2.56%` -> `+0.43 pp`
    - `expanse-kv [.] <expanse_kv::router::ServerState>::handle_command`: `0.62%` -> `-0.42 pp`
    - `[kernel.kallsyms] [k] do_syscall_64`: `3.01%` -> `+0.41 pp`
    - `[kernel.kallsyms] [k] futex_wake`: `0.87%` -> `+0.24 pp`
    - `[kernel.kallsyms] [k] futex_wake_mark`: `0.51%` -> `+0.13 pp`
- **`evict_p1_everysec`** `(measured: AMD EPYC 9R14 16 vCPU, 517b7e3)`:
  - Null noise band (`max |delta|` in [`diff_p105_null_evict_p1_everysec.txt`](pr105_residual_diag/run2/perf/diff_p105_null_evict_p1_everysec.txt)): **`0.19 pp`** (`8.68%` baseline, `+0.19%` on `<expanse_kv::router::ServerState>::evict_concurrent_round`).
  - Top rows exceeding `0.19 pp` in [`diff_parent_vs_p105_evict_p1_everysec.txt`](pr105_residual_diag/run2/perf/diff_parent_vs_p105_evict_p1_everysec.txt) (`22` rows total):
    - `expanse-kv [.] <expanse_kv::router::ServerState>::evict_concurrent_round`: no baseline (new in `p105`) -> `+8.68 pp`
    - `expanse-kv [.] <expanse_kv_engine::engine::Engine>::set_with_reader`: `14.96%` -> `+3.06 pp`
    - `[kernel.kallsyms] [k] _raw_spin_unlock_irqrestore`: `3.99%` -> `+2.96 pp`
    - `expanse-kv [.] <expanse_kv_engine::slab::ValueSlab>::entry_version`: no baseline (new in `p105`) -> `+2.19 pp`
    - `expanse-kv [.] <expanse_kv_engine::engine::Engine>::enforce_memory_limit_locked_into`: no baseline (new in `p105`) -> `+2.00 pp`
    - `expanse-kv [.] <expanse_kv_engine::engine::Engine>::pick_lru_victim_locked`: no baseline (new in `p105`) -> `+1.13 pp`
    - `libc.so.6 [.] syscall`: `0.60%` -> `+0.85 pp`
    - `expanse-kv [.] <std::sys::sync::mutex::futex::Mutex>::lock_contended`: `1.86%` -> `+0.67 pp`
    - `expanse-kv [.] <expanse_kv::router::ServerState>::commit_aof_raw_ordered`: `0.37%` -> `+0.59 pp`
    - `[kernel.kallsyms] [k] do_syscall_64`: `1.22%` -> `+0.49 pp`
    - `expanse-kv [.] <expanse_kv::router::ServerState>::dispatch_set_once`: no baseline (new in `p105`) -> `+0.47 pp`
- **Interpretation & scope limits (`AGENTS.md` §8.13):**
  - Per the §3 falsifier, hot-path function deltas exceed the `p105`-vs-`p105_null` noise band on both cells, so **H4 Run 2 = `NOT_FALSIFIED`**.
  - `dispatch_set_once` and `evict_concurrent_round` (along with `entry_version`, `enforce_memory_limit_locked_into`, and `pick_lru_victim_locked`) exist only in `p105` (no baseline in `parent`), so their deltas are structural refactoring shifts rather than like-for-like changes.
  - This instrument (`perf task-clock` share diffs) cannot separate H4 from H3. On `evict_nopressure_p16_everysec` (the H4-named `0.898x` cell), most of the excess share is kernel lock-release, futex, and syscall time (`_raw_spin_unlock_irqrestore`, `do_syscall_64`, `futex_wake`, `futex_wake_mark`) alongside `commit_aof_raw_ordered`, reflecting lock and wake-up cost on the AOF ordering path rather than extra command-handling CPU. On `evict_p1_everysec`, the excess is dominated by `p105`-only eviction-path functions (`evict_concurrent_round`, `entry_version`, `enforce_memory_limit_locked_into`, `pick_lru_victim_locked`) plus `set_with_reader`, with kernel lock/futex/syscall rows a smaller share; because those eviction functions have no `parent` baseline, this cell's diff does not isolate per-command CPU either. No microarchitectural cause is claimed (`AGENTS.md` §8.13).

### 5.4 Harvest Archive & Raw `perf.data` Provenance (Not Committed)

Raw binary `perf.data` files and harvest tarballs are kept out of git; their verified SHA-256 digests are recorded below and in [`run1/perf_data_manifest.txt`](pr105_residual_diag/run1/perf_data_manifest.txt) / [`run2/perf_data_manifest.txt`](pr105_residual_diag/run2/perf_data_manifest.txt):

- **Run 1 text/folded bundle (`results/quick/locked117_pr105_diag_bundle.tar.gz`):** `62f04473fb038fa0a261c281214e484b621f31e2f356d2978682787d2124a2ff`
- **Run 2 text/folded bundle (`results/quick/locked117_run2_pr105_diag_bundle.tar.gz`):** `c1a147ad59be95ffd2b01f7f27f765d2318b3562daa96fce532cf5a148cc5bcf`
- **Run 2 raw `perf.data` tarball (`results/quick/locked117_run2_perf_data.tar.gz`):** `e56dc15e4623db2b31fccb7e5a981065e411d47eab50b08c39a22757077867e7`
- **Run 2 individual `perf.data` SHA-256 digests (from `run2/perf_data_manifest.txt`):**
  - `parent_evict_nopressure_p16_everysec.perf.data`: `69d6b886da3626fc60b87aa549810b5a44e55d6dd00071123e304c23cffffef0`
  - `p105_evict_nopressure_p16_everysec.perf.data`: `d6db50ea1543a16c4998645a4c4ce6722eec541799ddb15e3ac4d5c5935f5e11`
  - `p105_null_evict_nopressure_p16_everysec.perf.data`: `317da6fcd4948a9230aeb1c5abb8e35355ee2493420e814940085a6caadc616d`
  - `parent_evict_p1_everysec.perf.data`: `257808119069cd1e92515154e1268d7c00d88576a362153423b799c981756cf6`
  - `p105_evict_p1_everysec.perf.data`: `3f871dd4f69e845183627d16588cbdf1d0185756644391adf1af22b4fece1dbd`
  - `p105_null_evict_p1_everysec.perf.data`: `96e8ffcac0f5b2836341d9761a58bc3cab90f898c65597d27deaa0efe93e8199`
