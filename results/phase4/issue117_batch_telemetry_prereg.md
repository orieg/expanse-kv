# Pre-Registration (DRAFT): `#117` Post-Redesign-D Per-Batch Eviction Telemetry & Re-Anchor

**Status:** `DRAFT` (**NOT LOCKED** — arm SHAs pinned below for review; telemetry arm SHA `<TBD at lock>` will be finalized before any EC2 execution; `AGENTS.md` §8.7, §8.8).  
**Novelty tier:** `Engineering` (instrument-backed diagnostic attribution of the two residual slowdowns tracked in `#117` on post-Redesign-D `main`; **no blocking throughput or latency threshold**, **no pass/fail merge gate**).  
**Results path:** Scratch / diagnostic runs write strictly under `results/quick/` (gitignored, `AGENTS.md` §8.5); committed results (if approved by owner) will live under `results/phase4/issue117_batch_telemetry/`.

---

## 1. Context & Prior Evidence (`READ`)

1. Pre-Redesign-D `#117` baseline ([`results/phase4/pr105_optd_combo_bench.md`](pr105_optd_combo_bench.md), `base = da86de5`, `p105 = c448b1c`):
   - `evict_nopressure_p16_everysec`: `0.898x` `[0.892, 0.905]` (`maxmemory = 0`, `P = 16`, `everysec`).
   - Full-cache steady-eviction batch `p99`: `P = 16` `3,526.6 -> 8,824.4 us` (`no`) and `3,571.5 -> 9,011.9 us` (`everysec`); `P = 1` `332.8 -> 3,100.9 us` (`no`) and `334.0 -> 3,111.7 us` (`everysec`).
2. Pre-Redesign-D locked diagnostic runs ([`results/phase4/pr105_residual_diag_prereg.md`](pr105_residual_diag_prereg.md) §5, Run 1 `72eb055` and Run 2 `517b7e3`, `parent = 19321a0` vs `p105 = bf478ef`; historical pre-Redesign-D context only):
   - `H2` (CAS retries): `FALSIFIED` (`0` retries across all 4 eviction cells).
   - `H3` (`aof_mutex`/`aof_cond` wait share on `evict_nopressure_p16_everysec`): `CONSISTENT_WITH_H3` (`0.1417` Run 1, `0.0909` Run 2 vs `0.0284`).
   - `H1` (`tx_gate.write()` slow-path stalls driving eviction `p99`): `UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY`.
   - `H4` (`perf diff` hot-path delta): `NOT_FALSIFIED` (Run 2).
3. Post-Redesign-D anchor ([`results/phase4/aof_redesign_d_prereg.md`](aof_redesign_d_prereg.md) §5, `2b1da44` merged into `main` at `89a56b1`):
   - Redesign D split `aof_mutex` into pure-memory `buf_mutex` + batch-end `io_mutex` (`finalize_batch_aof`) and added 64-stripe `aof_stripe_last_seq`.
   - On `evict_p16_everysec`, Redesign D measured `1.0043 [0.9992, 1.0095]` QPS and `p99 8,452.0 us` vs pre-Redesign-D `8,489.3 us` (`ratio 0.9956`), showing the `P = 16` eviction `p99` gap persists post-Redesign D.

---

## 2. Arms, Matrix, Schedule & Host Hygiene (DRAFT — Not Locked)

| Role | Arm ID | Pinned Commit SHA | Build Flags | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `--release` | `fair_comparative_bench` |
| Pre-`#105` reference | `parent` | `19321a0419079754aa5bec50a611375fdd1fbb29` | `--release` (`-C force-frame-pointers=yes` for `perf`) | Exact parent of PR `#105` (timed + `perf diff`) |
| Current `main` | `main` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | `--release` (`-C force-frame-pointers=yes` for `perf`) | Post-Redesign-D uninstrumented server (timed + `perf diff`) |
| Null control | `main_null` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | `--release` | Equivalence control (`main_null / main` 4-block `t` 95% CI inside `[0.96, 1.04]` `(target)`) + `perf diff` noise band |
| Per-batch telemetry | `main_diag` | `<TBD at lock>` | `--release --features diag-batch-telemetry` | Untimed per-batch NDJSON dump (`EXPANSE_BATCH_TELEMETRY_PATH`); never mixed into timed re-anchor QPS/`p99` |

- **Workload matrix (all 5 `#117` cells; `N = 50,000`, `64 B` values, `32` conns):**
  1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `everysec`, `6,000,000` ops/rep)
  2. `evict_p16_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `no`, `900,000` ops/rep)
  3. `evict_p16_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `everysec`, `900,000` ops/rep)
  4. `evict_p1_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `no`, `750,000` ops/rep)
  5. `evict_p1_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `everysec`, `750,000` ops/rep)
- **Schedule & disjoint seed band:**
  - **Phase A (timed re-anchor):** cell-major, `B = 4` blocks × `3` reps (`12` reps/cell/arm) across `parent`, `main`, `main_null`, `seed_base = 300` (seeds `300..311`, disjoint from v1 `0..19`, v2 `100..139`, Redesign D `200..239`). Raw `fair_comparative_bench` JSONs are written to `timed_raw/<arm>/block_<b>/<cell>.json` and consumed directly by `scripts/analyze_issue117_diag.py --timed-raw-dir` (`AGENTS.md` §8.2; no hand-passed summary ratios). Any cell whose `main_null / main` 4-block `t` 95% CI falls outside `[0.96, 1.04]` `(target)` is marked `INVALID_NULL` and forces `status = "UNRUN"`.
  - **Observer-effect sanity check (separate from Phase A):** a single timed probe of `main_diag` vs `main` on `evict_nopressure_p16_everysec` (`replicates = 2`, `seed_offset = 390`) is recorded in `observer_effect.json` to bound `Instant::now()` + TLS instrumentation overhead. Because H3-new's `~2.8%` `(target)` wait-share floor is close to per-call timer overhead on very short batches, `clocksource` (`/sys/devices/system/clocksource/clocksource0/current_clocksource`, expected `tsc`) is recorded alongside the observer-effect ratio.
  - **Phase B (untimed profiling & per-batch telemetry):**
    1. Same-basename `perf record -e task-clock -F 999 -g --call-graph fp` (`bins/parent/expanse-kv`, `bins/main/expanse-kv`, `bins/main_null/expanse-kv`) + `perf diff` (verified via `scripts/check_perf_diff_pairing.py`) on `evict_nopressure_p16_everysec` and `evict_p16_everysec`.
    2. Untimed `main_diag` (`--features diag-batch-telemetry`) run on all 5 cells: **one fresh server process per cell**, `replicates = 2`, `seed_offset = 400 + cell_idx`, writing NDJSON to `EXPANSE_BATCH_TELEMETRY_PATH` at clean `SIGTERM` shutdown (zero hot-path I/O, zero epoch pins across I/O, `AGENTS.md` §2.5). Runner records each cell's client-execution window (`start_ns`, `end_ns` on `CLOCK_MONOTONIC` / server-relative offset or wall bounds) into `windows.json` and verifies the NDJSON file exists and is non-empty after exit.
- **Host & hygiene (`AGENTS.md` §8.11):** Linux EC2 `c7a.4xlarge` (`AMD EPYC 9R14`, 16 vCPU, 30 GiB RAM, AL2023, `gp3` 3,000 IOPS / 125 MiB/s XFS), server pinned `0-7`, client pinned `8-15`. Pre/mid/post host snapshots (`phase`, `loadavg_1m`, `max_foreign_cpu_pct <= 50%` `(target)`, `free_gib >= 20` `(target)`, pre-run `loadavg_1m <= 8.0` `(target)`, `dirty == false`). Missing or non-numeric fields fail closed (`status = "UNRUN"`).

---

## 3. Instrumentation Scope, Unit Reconciliation & Stated Limits

- **Recorded per-batch fields (`BatchRecord`):** `start_ns`, `end_ns`, `duration_ns` (`== end_ns - start_ns`), `cmds`, `slow_path_hits`, `evict_concurrent_steps`, `skipped_aof_tickets`, `tx_gate_write_wait_ns`, `tx_gate_read_wait_ns`, `buf_mutex_wait_ns`, `aof_cond_wait_ns` (split from `buf_mutex_wait_ns`), `io_mutex_wait_ns`, `aof_key_gate_wait_ns` (`AofKeyGate::lock_single` and `lock_multi`).
- **Buffer cap & truncation fail-closed:** Per-thread buffers pre-reserve `65,536` records with a cap of `4,194,304` records/thread. Overflow increments an atomic `dropped_records` counter emitted in the trailing `{"_meta":true,"written_records":M,"dropped_records":N}` NDJSON record. Any `dropped_records > 0` forces `status = "UNRUN"`.
- **Coverage gap (explicit limit):** Engine-internal `shard.mutation_lock` (inside `expanse-kv-engine`) is not directly timed in `BatchRecord`. Contention there surfaces in Phase B `perf diff` and as unattributed residual (`1 - sum(wait_shares)`).
- **Server-vs-client unit mismatch & reconciliation:** `BatchRecord.duration_ns` measures `dispatch_batch` inside a single server worker task, whereas `fair_comparative_bench`'s `batch_p99_us_mean` measures client-observed round-trip batch latency (TCP/socket scheduling, RESP read/parse, server dispatch, and write flush). For every cell, `analyze_issue117_diag.py` reports a `reconciliation` block containing `server_p99_us`, `sibling_worker_batch_p99_us` (p99 over batches with `tx_gate_read_wait_ns > 0`), `client_batch_p99_us`, and `client_minus_server_p99_us`.
- **No `19321a0` telemetry baseline (explicit limit):** `parent` (`19321a0`) predates `diag-batch-telemetry` and is not backported. `H3-on-new-code` evaluates `main_diag`'s absolute `(buf_mutex_wait_ns + aof_cond_wait_ns + io_mutex_wait_ns) / duration_ns` mean share against `25%` `(target)` of the timed `main / parent` fractional slowdown. Prior `pr105_residual_diag` (`parent_ctr = 99685a9`) is historical pre-Redesign-D context only.

---

## 4. Fixed Per-Batch Correlation Method & Diagnostic Falsifiers (`scripts/analyze_issue117_diag.py`)

For each cell's NDJSON telemetry dump:
1. Exclude zero-command (`cmds == 0`) batches and, when `--windows-json` is provided, exclude batches outside `[start_ns, end_ns]` (warmup/pre-load/teardown). Require `n >= 1000` `(target)` retained batches and `_meta.dropped_records == 0`; fail closed (`status = "UNRUN"`) otherwise.
2. Sort retained batches by `duration_ns` (`== end_ns - start_ns`, checked per record) and define the **p99 tail** as all batches with `duration_ns >= p99_threshold_ns` (tie-inclusive, where `p99_threshold_ns` is the duration at index `n - ceil(0.01 * n)`).
3. Compute **Wilson 95% confidence intervals** (`z = 1.959963984540054`) with stated `(k, n)` for:
   - `p99_slow_path_share` (`slow_path_hits > 0`) vs `all_slow_path_share`.
   - `p99_slow_path_overlap_share` (batch `[start_ns, end_ns]` overlaps any slow-path batch's `[start_ns, end_ns]` across workers) vs `all_slow_path_overlap_share`.
   - `p99_concurrent_evict_share` (`evict_concurrent_steps > 0`) vs `all_concurrent_evict_share`.
   - `p99_skipped_ticket_share` (`skipped_aof_tickets > 0`) vs `all_skipped_ticket_share`.
4. Compute mean and median shares of `duration_ns` in the p99 tail and across all batches for `tx_gate_write_wait_ns`, `tx_gate_read_wait_ns`, `buf_mutex_wait_ns`, `aof_cond_wait_ns`, `io_mutex_wait_ns`, and `aof_key_gate_wait_ns`.

### Diagnostic Verdicts (No Pass/Fail Gate; Diagnostic Thresholds `(target)`)

| Hypothesis | Cell(s) | Falsifier / Classification Rule |
| :--- | :--- | :--- |
| **H1 / H2a** (`tx_gate.write()` slow-path stalls — including victim `tx_gate.read()` stalls — drive eviction p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` (omitted / `null` on `evict_nopressure_p16_everysec`) | **`FALSIFIED`** iff `p99_slow_path_share` Wilson 95% CI upper bound `< 0.05` `(target)` AND `p99_slow_path_overlap_share` upper bound `< 0.05` `(target)` AND p99 median `tx_gate_write_wait_ns / duration_ns < 0.05` `(target)` AND p99 median `tx_gate_read_wait_ns / duration_ns < 0.05` `(target)`. **`CONSISTENT_WITH_H2A`** iff (`p99_slow_path_share` lower bound `> all_slow_path_share` upper bound AND `>= 0.10` `(target)`) OR (`p99_slow_path_overlap_share` lower bound `> all_slow_path_overlap_share` upper bound AND `>= 0.10` `(target)`) OR (p99 median `tx_gate_read_wait_ns / duration_ns >= 0.10` `(target)` AND `p99_slow_path_overlap_share` lower bound `>= 0.05` `(target)`). Else **`INCONCLUSIVE`**. |
| **H2b** (concurrent eviction + skipped `AofSeqTicket` amplification in p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` (omitted / `null` on `evict_nopressure_p16_everysec`) | **`CONSISTENT_WITH_H2B`** iff `p99_concurrent_evict_share` Wilson lower bound `>= 0.50` `(target)` AND `p99_skipped_ticket_share` Wilson lower bound `>= 0.50` `(target)`. **`FALSIFIED`** iff either upper bound `< 0.10` `(target)`. Else **`INCONCLUSIVE`**. |
| **H3-on-new-code** (`buf_mutex` + `aof_cond` + `io_mutex` wait share on no-pressure write-only) | `evict_nopressure_p16_everysec` | Computed directly from `--timed-raw-dir` (`B = 4` paired `t` 95% CI). If `main / parent` 95% CI lower bound `>= 0.96` `(target)`: **`NO_SLOWDOWN_POST_REDESIGN_D`**. Else if mean `(buf_mutex_wait_ns + aof_cond_wait_ns + io_mutex_wait_ns) / duration_ns` `>= 25%` `(target)` of the observed fractional slowdown `(1 / point_ratio - 1)`: **`CONSISTENT_WITH_H3_NEW`**, else **`FALSIFIED`**. |

- **No causal microarchitectural claims (`AGENTS.md` §8.13):** Only directly instrumented lock-wait, path-count, and symbol-diff quantities are reported.
- **Fail closed (`AGENTS.md` §8.1):** Missing/empty/malformed NDJSON, `dropped_records > 0`, `< 1000` `(target)` batches, `INVALID_NULL` in Phase A, dirty host snapshots, or non-finite numbers force `status = "UNRUN"`, emit **zero** hypothesis verdicts (`cells = {}`, `h3_new = null`, `timed_reanchor = null`), and exit non-zero.
