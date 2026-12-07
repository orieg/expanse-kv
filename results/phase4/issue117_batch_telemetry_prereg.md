# Pre-Registration (DRAFT): `#117` Post-Redesign-D Per-Batch Eviction Telemetry & Re-Anchor

**Status:** `DRAFT` (**NOT LOCKED** — arm SHAs pinned below for review; telemetry arm SHA `<TBD at lock>` will be finalized before any EC2 execution; `AGENTS.md` §8.7, §8.8).  
**Novelty tier:** `Engineering` (instrument-backed diagnostic attribution of the two residual slowdowns tracked in `#117` on post-Redesign-D `main`; **no blocking throughput or latency threshold**, **no pass/fail merge gate**).  
**Results path:** Scratch / diagnostic runs write strictly under `results/quick/` (gitignored, `AGENTS.md` §8.5); committed results (if approved by owner) will live under `results/phase4/issue117_batch_telemetry/`.

---

## 1. Context & Prior Evidence (`READ`)

1. Pre-Redesign-D `#117` baseline ([`results/phase4/pr105_optd_combo_bench.md`](pr105_optd_combo_bench.md), `base = da86de5`, `p105 = c448b1c`):
   - `evict_nopressure_p16_everysec`: `0.898x` `[0.892, 0.905]` (`maxmemory = 0`, `P = 16`, `everysec`).
   - Full-cache steady-eviction batch `p99`: `P = 16` `3,526.6 -> 8,824.4 us` (`no`) and `3,571.5 -> 9,011.9 us` (`everysec`); `P = 1` `332.8 -> 3,100.9 us` (`no`) and `334.0 -> 3,111.7 us` (`everysec`).
2. Pre-Redesign-D locked diagnostic runs ([`results/phase4/pr105_residual_diag_prereg.md`](pr105_residual_diag_prereg.md) §5, Run 1 `72eb055` and Run 2 `517b7e3`, `parent = 19321a0` vs `p105 = bf478ef`):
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
| Pre-`#105` reference | `parent` | `19321a0419079754aa5bec50a611375fdd1fbb29` | `--release` | Exact parent of PR `#105` (timed + `perf diff`) |
| Current `main` | `main` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | `--release` | Post-Redesign-D uninstrumented server (timed + `perf diff`) |
| Null control | `main_null` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | `--release` | Equivalence control (`main_null / main` in `[0.96, 1.04]`) + `perf diff` noise band |
| Per-batch telemetry | `main_diag` | `<TBD at lock>` | `--release --features diag-batch-telemetry` | Untimed per-batch NDJSON dump (`EXPANSE_BATCH_TELEMETRY_PATH`); never mixed into timed QPS/`p99` |

- **Workload matrix (all 5 `#117` cells; `N = 50,000`, `64 B` values, `32` conns):**
  1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `everysec`, `6,000,000` ops/rep)
  2. `evict_p16_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `no`, `900,000` ops/rep)
  3. `evict_p16_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `everysec`, `900,000` ops/rep)
  4. `evict_p1_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `no`, `750,000` ops/rep)
  5. `evict_p1_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `everysec`, `750,000` ops/rep)
- **Schedule & disjoint seed band:**
  - **Phase A (timed re-anchor):** cell-major, `B = 4` blocks × `3` reps (`12` reps/cell/arm), `seed_base = 300` (seeds `300..311`, disjoint from v1 `0..19`, v2 `100..139`, Redesign D `200..239`).
  - **Phase B (untimed profiling & per-batch telemetry):**
    1. Same-basename `perf record -e task-clock -F 999 -g --call-graph fp` (`bins/parent/expanse-kv`, `bins/main/expanse-kv`, `bins/main_null/expanse-kv`) + `perf diff` + `perf stat`.
    2. Untimed `main_diag` (`--features diag-batch-telemetry`) run on all 5 cells writing NDJSON to `EXPANSE_BATCH_TELEMETRY_PATH` at clean `SIGTERM` shutdown (zero hot-path I/O, zero epoch pins across I/O, `AGENTS.md` §2.5).
- **Host & hygiene (`AGENTS.md` §8.11):** Linux EC2 `c7a.4xlarge` (`AMD EPYC 9R14`, 16 vCPU, 30 GiB RAM, AL2023, `gp3` 3,000 IOPS / 125 MiB/s XFS), server pinned `0-7`, client pinned `8-15`. Pre/mid/post host snapshots (`dirty_count == 0`, `max_foreign_cpu_pct <= 50%`, `min_free_gib >= 20`). Any dirty snapshot forces `status = "UNRUN"`.

---

## 3. Fixed Per-Batch Correlation Method & Diagnostic Falsifiers (`scripts/analyze_issue117_diag.py`)

For each cell's NDJSON telemetry dump (`n >= 1000` batches; fails loud `UNRUN` otherwise):
1. Sort batches by `duration_ns = end_ns - start_ns` and define the **p99 tail** as the top `ceil(0.01 * n)` batches (`duration_ns >= threshold_p99`).
2. Compute **Wilson 95% confidence intervals** (`z = 1.959963984540054`) with stated `(k, n)` for:
   - `p99_slow_path_share` (`slow_path_hits > 0` in p99 tail) vs `all_slow_path_share` (`slow_path_hits > 0` across all batches).
   - `p99_concurrent_evict_share` (`evict_concurrent_steps > 0` in p99 tail) vs `all_concurrent_evict_share`.
   - `p99_skipped_ticket_share` (`skipped_aof_tickets > 0` in p99 tail) vs `all_skipped_ticket_share`.
3. Compute mean and median shares of `duration_ns` in the p99 tail (and across all batches) for `tx_gate_write_wait_ns`, `tx_gate_read_wait_ns`, `buf_mutex_wait_ns`, and `io_mutex_wait_ns`.

### Diagnostic Verdicts (No Pass/Fail Gate; Diagnostic Thresholds `(target)`)

| Hypothesis | Cell(s) | Falsifier / Classification Rule |
| :--- | :--- | :--- |
| **H1 / H2a** (`tx_gate.write()` slow-path stalls drive eviction p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` | **`FALSIFIED`** iff `p99_slow_path_share` Wilson 95% CI upper bound `< 0.05` AND p99 median `tx_gate_write_wait_ns / duration_ns < 0.05`. **`CONSISTENT_WITH_H2A`** iff `p99_slow_path_share` Wilson lower bound `> all_slow_path_share` upper bound AND `p99_slow_path_share` lower bound `>= 0.10`. Else **`INCONCLUSIVE`**. |
| **H2b** (concurrent eviction + skipped `AofSeqTicket` amplification in p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` | **`CONSISTENT_WITH_H2B`** iff `p99_concurrent_evict_share` Wilson lower bound `>= 0.50` AND `p99_skipped_ticket_share` Wilson lower bound `>= 0.50`. **`FALSIFIED`** iff either upper bound `< 0.10`. Else **`INCONCLUSIVE`**. |
| **H3-on-new-code** (`buf_mutex` + `io_mutex` wait share on no-pressure write-only) | `evict_nopressure_p16_everysec` | If timed `main / parent` 4-block `t` 95% CI lower bound `>= 0.96`: **`NO_SLOWDOWN_POST_REDESIGN_D`**. Else if mean `(buf_mutex_wait_ns + io_mutex_wait_ns) / duration_ns` exceeds `25%` of the observed fractional slowdown `(1 / point_ratio - 1)`: **`CONSISTENT_WITH_H3_NEW`**, else **`FALSIFIED`**. |

- **No causal microarchitectural claims (`AGENTS.md` §8.13):** Only directly instrumented lock-wait, path-count, and symbol-diff quantities are reported.
- **Fail loud (`AGENTS.md` §8.1):** Missing/empty/malformed NDJSON, `< 1000` batches, dirty host snapshots, or non-finite numbers force `status = "UNRUN"` and non-zero exit.
