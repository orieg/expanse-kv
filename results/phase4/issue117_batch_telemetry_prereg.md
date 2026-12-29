# Pre-Registration (LOCKED): `#117` Post-Redesign-D Per-Batch Eviction Telemetry & Re-Anchor

**Status:** `LOCKED` (owner-approved; `AGENTS.md` §8.7, §8.8).  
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

## 2. Arms, Matrix, Schedule & Host Hygiene (LOCKED)

| Role | Arm ID | Pinned Commit SHA | Build Flags | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `--release` | `fair_comparative_bench` |
| Pre-`#105` reference | `parent` | `19321a0419079754aa5bec50a611375fdd1fbb29` | `--release` (`RUSTFLAGS="-C force-frame-pointers=yes"`) | Exact parent of PR `#105` (timed + `perf diff`) |
| Current `main` | `main` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | `--release` (`RUSTFLAGS="-C force-frame-pointers=yes"`) | Post-Redesign-D uninstrumented server (timed + `perf diff`) |
| Null control | `main_null` | `93e22b41e45af6f5f770e426d9910fdca919ba6f` | Byte-identical copy of `main` binary (`bins/main_null/expanse-kv`) | Equivalence control (`main_null / main` 4-block `t` 95% CI inside `[0.96, 1.04]` `(target)`) + `perf diff` noise band |
| Per-batch telemetry | `main_diag` | `62aa604c7e28bc9f9f08cb91d9481a414733d57b` | `--release --features diag-batch-telemetry` (`RUSTFLAGS="-C force-frame-pointers=yes"`) | Untimed per-batch NDJSON dump (`EXPANSE_BATCH_TELEMETRY_PATH`); identical `RUSTFLAGS` to `main` for unconfounded observer-effect check; never mixed into Phase A timed re-anchor |

- **Workload matrix (all 5 `#117` cells; `N = 50,000`, `64 B` values, `32` conns):**
  1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `everysec`, `6,000,000` ops/rep)
  2. `evict_p16_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `no`, `900,000` ops/rep)
  3. `evict_p16_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 16`, `everysec`, `900,000` ops/rep)
  4. `evict_p1_no` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `no`, `750,000` ops/rep)
  5. `evict_p1_everysec` (`maxmemory = 4194304`, `allkeys-lru`, `P = 1`, `everysec`, `750,000` ops/rep)
- **Schedule & disjoint seed band:**
  - **Phase A (timed re-anchor):** cell-major, `B = 4` blocks × `3` reps (`12` reps/cell/arm) across `parent`, `main`, `main_null`, `seed_base = 300` (seeds `300..311`, disjoint from v1 `0..19`, v2 `100..139`, Redesign D `200..239`). Raw `fair_comparative_bench` JSONs are written to `timed_raw/<arm>/block_<b>/<cell>.json` and consumed directly by `scripts/analyze_issue117_diag.py --timed-raw-dir` (`AGENTS.md` §8.2; required for any non-`--scratch` run). Any cell whose `main_null / main` 4-block `t` 95% CI falls outside `[0.96, 1.04]` `(target)` is marked `INVALID_NULL` and forces `status = "UNRUN"`. Because Phase A arms are built with `RUSTFLAGS="-C force-frame-pointers=yes"` (matching Phase B `perf` and `main_diag`), absolute QPS and `p99` are **not** directly comparable to the §1 anchors (`0.898x`, `8,824 us`, Redesign D, which were built without forced frame pointers); the flag is applied symmetrically to `parent` and `main`, though minor differential register-pressure shifts on `main / parent` remain possible and must be noted if `main / parent` diverges from the §1 anchor.
  - **Observer-effect sanity check (separate from Phase A):** `main_diag` vs `main` (built with identical `RUSTFLAGS="-C force-frame-pointers=yes"`) on `evict_nopressure_p16_everysec` (`replicates = 2`, `seed_offset = 390`) writes `observer_effect/{main,main_diag}.json`, parsed by `analyze_issue117_diag.py --observer-dir` into the descriptive `observer_effect` section of the output JSON (no pre-registered pass/fail threshold). Because H3-new's `~2.8%` `(target)` wait-share floor is close to per-call timer overhead on short batches, `clocksource` (`/sys/devices/system/clocksource/clocksource0/current_clocksource`, expected `tsc`) is recorded in every host snapshot; the analyzer mechanically emits a non-gating boolean `observer_overhead_disclosure_required` (`true` iff `qps_ratio_diag_over_main < 0.95` `(target)`), signaling that H3-new and short-batch `P = 1` H2a wait shares must be reported with the measured observer overhead explicitly disclosed alongside the verdict.
  - **Phase B (untimed profiling & per-batch telemetry):**
    1. Same-basename `perf record -e task-clock -F 999 -g --call-graph fp` (`bins/parent/expanse-kv`, `bins/main/expanse-kv`, `bins/main_null/expanse-kv`) + `perf diff` (verified via `scripts/check_perf_diff_pairing.py`) on `evict_nopressure_p16_everysec` and `evict_p16_everysec`.
    2. Untimed `main_diag` (`--features diag-batch-telemetry`) run on all 5 cells: **one fresh server process per cell**, first executing `fair_comparative_bench --populate-only` (outside the telemetry window) so cache-fill slow-path hits and batches are excluded, then recording `[start_unix_ns, end_unix_ns]` into `telemetry/windows.json` around `fair_comparative_bench --skip-populate` (`replicates = 2`, `seed_offset = 400 + cell_idx`, whose 1 unrecorded warmup replicate runs on the already-full cache in the same steady-eviction regime and is intentionally retained in the window). NDJSON is written to `EXPANSE_BATCH_TELEMETRY_PATH` at clean `SIGTERM` shutdown (zero hot-path I/O, zero epoch pins across I/O, `AGENTS.md` §2.5), with `_meta.epoch_unix_ns` anchoring relative batch timestamps for `--windows-json` conversion.
- **Host & hygiene (`AGENTS.md` §8.11):** Linux EC2 `c7a.4xlarge` (`AMD EPYC 9R14`, 16 vCPU, 30 GiB RAM, AL2023, `gp3` 3,000 IOPS / 125 MiB/s XFS), server pinned `0-7`, client pinned `8-15`. Shared thresholds (`max_foreign_cpu_pct = 50.0` `(target)`, `min_free_gib = 20` `(target)`, `max_pre_loadavg_1m = 8.0` `(target)`) are defined once in the runner and passed identically to `snapshot_host` and `analyze_issue117_diag.py`. Snapshots are captured at `pre`, `mid` (between every arm within every block and after every Phase B arm), and `post`. All three phases (`pre`, `mid`, `post`) are required; any dirty snapshot aborts the campaign immediately. `loadavg_1m <= 8.0` `(target)` is enforced on idle `pre` snapshots; `mid` and `post` snapshots run immediately after active 16-vCPU benchmark arms where EWMA `loadavg_1m` reflects the just-finished benchmark rather than foreign load, so `mid`/`post` enforce `max_foreign_cpu_pct <= 50.0%` `(target)` and `free_gib >= 20` `(target)` while still recording `loadavg_1m`.

---

## 3. Instrumentation Scope, Unit Reconciliation & Stated Limits

- **Recorded per-batch fields (`BatchRecord`):** `worker_id`, `conn_id`, `start_ns`, `end_ns`, `duration_ns` (`== end_ns - start_ns`), `cmds`, `slow_path_hits`, `evict_concurrent_steps`, `skipped_aof_tickets`, `tx_gate_write_wait_ns`, `tx_gate_read_wait_ns`, `buf_mutex_wait_ns`, `aof_cond_wait_ns` (split from `buf_mutex_wait_ns`), `io_mutex_wait_ns`, `aof_key_gate_wait_ns` (`AofKeyGate::lock_single` and `lock_multi`).
- **Buffer cap & truncation fail-closed:** Per-thread buffers pre-reserve `65,536` records with a cap of `1,000,000` records/thread (`batch_telemetry.rs:DEFAULT_PER_THREAD_CAP`). Overflow increments an atomic `dropped_records` counter emitted in the trailing `{"_meta":true,"written_records":M,"dropped_records":N,"epoch_unix_ns":E}` NDJSON record. Any `dropped_records > 0` or `written_records != parsed_lines` forces `status = "UNRUN"`.
- **Coverage gap (explicit limit):** Engine-internal `shard.mutation_lock` (inside `expanse-kv-engine`) is not directly timed in `BatchRecord`. Contention there surfaces in Phase B `perf diff` and as unattributed residual (`1 - sum(wait_shares)`).
- **Server-vs-client unit mismatch & reconciliation:** `BatchRecord.duration_ns` measures `process_accum_batch` inside a single server worker task, whereas `fair_comparative_bench`'s `batch_p99_us_mean` measures client-observed round-trip batch latency (TCP/socket scheduling, RESP read/parse, server batch processing, and write flush). For every cell, `analyze_issue117_diag.py` reports a `reconciliation` block containing `server_p99_us`, `sibling_worker_batch_p99_us` (`p99` duration of batches immediately preceding a connection switch on the same worker thread, `prev.conn_id != cur.conn_id`, measuring head-of-line blocking visible to sibling connections sharing a worker), `client_batch_p99_us`, and `client_minus_server_p99_us`.
- **No `19321a0` telemetry baseline (explicit limit):** `parent` (`19321a0`) predates `diag-batch-telemetry` and is not backported. `H3-on-new-code` evaluates `main_diag`'s absolute `(buf_mutex_wait_ns + aof_cond_wait_ns + io_mutex_wait_ns) / duration_ns` mean share against `25%` `(target)` of the timed `main / parent` fractional slowdown. Prior `pr105_residual_diag` (`parent_ctr = 99685a9`) is historical pre-Redesign-D context only.
- **E2E & unit test scope:** `diag_batch_telemetry_server_e2e_dumps_ndjson_on_shutdown` exercises the TCP listener path only (not TLS). In `router::tests::diag_batch_telemetry_records_exact_slow_path_and_nopressure_counts`, the contended `tx_gate.read` sub-check stores its `waiter_entering` handshake immediately before `gate.read(0)`, leaving a residual OS-preemption flake risk if the waiter thread is preempted for `> 1.5 ms` before entering `read(0)`.

---

## 4. Fixed Per-Batch Correlation Method & Diagnostic Falsifiers (`scripts/analyze_issue117_diag.py`)

For each cell's NDJSON telemetry dump:
1. Validate `_meta.written_records == parsed_record_lines`, `_meta.dropped_records == 0`, and `duration_ns == end_ns - start_ns` per record. Exclude zero-command (`cmds == 0`) batches and, when `--windows-json` is provided (must contain an entry for every cell, else fail closed `UNRUN`), convert post-populate `[start_unix_ns, end_unix_ns]` against `_meta.epoch_unix_ns` and exclude cache-fill/teardown batches outside the client window. Require `n >= 1000` `(target)` retained batches; fail closed (`status = "UNRUN"`) otherwise.
2. Sort retained batches by `duration_ns` and define the **p99 tail** as all batches with `duration_ns >= p99_threshold_ns` (tie-inclusive, where `p99_threshold_ns` is the duration at index `n - ceil(0.01 * n)`). Fail loud (`UNRUN`) if `n_p99 > 2 * ceil(0.01 * n)` (degenerate tie inflation).
3. Compute **Wilson 95% confidence intervals** (`z = 1.959963984540054`) with stated `(k, n)` for:
   - `p99_slow_path_share` (`slow_path_hits > 0`) vs `all_slow_path_share`.
   - `p99_slow_path_overlap_share` (`slow_path_hits > 0` OR `[start_ns, end_ns]` overlaps any slow-path batch's `[start_ns, end_ns]`) vs `all_slow_path_overlap_share`.
   - `p99_slow_path_overlap_with_wait_share` (batch satisfies overlap predicate AND `tx_gate_read_wait_ns + tx_gate_write_wait_ns >= 5,000 ns` `(target)` absolute timer-floor guard AND `(tx_gate_read_wait_ns + tx_gate_write_wait_ns) / duration_ns >= 0.05` `(target)`) vs `all_slow_path_overlap_with_wait_share`. Note: on short `P = 1` batches, the `5,000 ns` (`5 us`) `(target)` floor biases toward `INCONCLUSIVE` and cannot produce `FALSIFIED` (because `FALSIFIED` checks `p99_slow_path_overlap_share` and raw median wait shares without the `5 us` floor).
   - `p99_concurrent_evict_share` (`evict_concurrent_steps > 0`) vs `all_concurrent_evict_share`.
   - `p99_skipped_ticket_share` (`skipped_aof_tickets > 0`) vs `all_skipped_ticket_share`.
4. Compute mean and median shares of `duration_ns` in the p99 tail and across all batches for `tx_gate_write_wait_ns`, `tx_gate_read_wait_ns`, `buf_mutex_wait_ns`, `aof_cond_wait_ns`, `io_mutex_wait_ns`, and `aof_key_gate_wait_ns`.

### Diagnostic Verdicts (No Pass/Fail Gate; Diagnostic Thresholds `(target)`)

| Hypothesis | Cell(s) | Falsifier / Classification Rule |
| :--- | :--- | :--- |
| **H1 / H2a** (`tx_gate.write()` slow-path stalls — including victim `tx_gate.read()` stalls — drive eviction p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` (omitted / `null` on `evict_nopressure_p16_everysec`) | **`FALSIFIED`** iff `p99_slow_path_overlap_share` Wilson 95% CI upper bound `< 0.05` `(target)` AND p99 median `tx_gate_write_wait_ns / duration_ns < 0.05` `(target)` AND p99 median `tx_gate_read_wait_ns / duration_ns < 0.05` `(target)`. **`CONSISTENT_WITH_H2A`** iff `slow_path_hits > 0` occurs in retained batches AND (`(p99_slow_path_overlap_with_wait_share` lower bound `> all_slow_path_overlap_with_wait_share` upper bound AND `>= 0.10` `(target)`) OR (`(tx_gate_read_wait_ns` median share `>= 0.10` `(target)` OR `tx_gate_write_wait_ns` median share `>= 0.10` `(target)`) AND `p99_slow_path_overlap_with_wait_share` lower bound `>= 0.05` `(target)`)). Overlap without `tx_gate` wait (`>= 5,000 ns` `(target)` and `>= 5%` `(target)`) is not evidence. Else **`INCONCLUSIVE`**. |
| **H2b** (concurrent eviction + skipped `AofSeqTicket` amplification in p99) | `evict_p16_{no,everysec}`, `evict_p1_{no,everysec}` (omitted / `null` on `evict_nopressure_p16_everysec`) | **`CONSISTENT_WITH_H2B`** iff `p99_concurrent_evict_share` Wilson lower bound `>= 0.50` `(target)` AND `p99_skipped_ticket_share` Wilson lower bound `>= 0.50` `(target)`. **`FALSIFIED`** iff either upper bound `< 0.10` `(target)`. Else **`INCONCLUSIVE`**. |
| **H3-on-new-code** (`buf_mutex` + `aof_cond` + `io_mutex` wait share on no-pressure write-only) | `evict_nopressure_p16_everysec` | Computed directly from `--timed-raw-dir` (`B = 4` paired `t` 95% CI). If `main / parent` 95% CI lower bound `>= 0.96` `(target)`: **`NO_SLOWDOWN_POST_REDESIGN_D`**. Else if mean `(buf_mutex_wait_ns + aof_cond_wait_ns + io_mutex_wait_ns) / duration_ns` `>= 25%` `(target)` of the observed fractional slowdown `(1 / point_ratio - 1)`: **`CONSISTENT_WITH_H3_NEW`**, else **`FALSIFIED`**. |

- **No causal microarchitectural claims (`AGENTS.md` §8.13):** Only directly instrumented lock-wait, path-count, and symbol-diff quantities are reported.
- **Fail closed (`AGENTS.md` §8.1):** Missing/empty/malformed NDJSON, `_meta.written_records` mismatch, `dropped_records > 0`, `< 1000` `(target)` batches, missing `--timed-raw-dir` on non-`--scratch` runs, `INVALID_NULL` in Phase A, missing `pre`/`mid`/`post` host snapshots, dirty host snapshots, or non-finite numbers force `status = "UNRUN"`, emit **zero** hypothesis verdicts (`cells = {}`, `h3_new = null`, `timed_reanchor = null`, `observer_effect = null`), and exit non-zero.

---

## 5. Results (2026-12-09)

- **Status:** `COMPLETE` (`errors: []`, `0` SIGKILL fallbacks, `0` dropped telemetry records across all 5 cells, `785` pre-window `--populate-only` batches excluded per cell; lock commit `50c1b17`, `main_diag` `62aa604`).
- **Hardware & environment:** `AMD EPYC 9R14`, `16 vCPU` (`0-7` server, `8-15` client), `30 GiB RAM`, `Amazon Linux 2023`, `Linux 6.1.190-237.446.amzn2023.x86_64`, `tsc` clocksource, `XFS` on `gp3` (`75 GiB` free), `rustc 1.100.1`, `perf 6.1.190`.
- **Host hygiene (`AGENTS.md` §8.11):** `75 / 75` host snapshots clean (`dirty_count = 0`, `phases_seen = [pre, mid, post]`, `max_loadavg_1m = 6.97`).
- **Artifacts:** [`results/phase4/issue117_batch_telemetry/`](issue117_batch_telemetry/) (`issue117_locked_run.json`, `timed_raw/`, `observer_effect/`, `telemetry/windows.json`, `telemetry/cli_*.json`, `telemetry/pop_*.json`, `telemetry/p99_tail/*.p99.ndjson.gz`, `logs/host_snapshots.jsonl`, `perf/diff_*.txt`, and `SHA256SUMS`).
  - **Reproducibility note:** The committed `telemetry/p99_tail/*.p99.ndjson.gz` files contain the exact tie-inclusive p99-tail records used by the analyzer and can be independently verified via `python3 scripts/analyze_issue117_diag.py --verify-p99-tail-dir results/phase4/issue117_batch_telemetry/telemetry/p99_tail --compare-json results/phase4/issue117_batch_telemetry/issue117_locked_run.json`. All-batch shares (`all_*`) and cross-worker overlap against non-p99 slow-path batches require the full `2.2 GiB` per-batch NDJSONs, which are held out of the repository with their SHA-256 digests recorded in `results/phase4/issue117_batch_telemetry/SHA256SUMS`.

### 5.1 Phase A Timed Re-Anchor (`B = 4 × 3`, seeds `300..311`)

All measurements below are `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`. All `5 / 5` null controls (`main_null / main`) pass `[0.96, 1.04]`.

| Cell | `main_null / main` 95% CI `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)` | Null Status | `main / parent` 95% CI `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)` | Client `p99` `main` vs `parent` (`us`) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)` |
| :--- | :--- | :--- | :--- | :--- |
| `evict_nopressure_p16_everysec` | `0.9914 [0.9631, 1.0196]` | `OK` | `0.8935 [0.8788, 0.9083]` | `1,287.2` vs `1,152.1` |
| `evict_p16_no` | `1.0092 [0.9955, 1.0230]` | `OK` | `0.7012 [0.6947, 0.7077]` | `8,754.9` vs `3,432.7` |
| `evict_p16_everysec` | `0.9990 [0.9866, 1.0114]` | `OK` | `0.7118 [0.7043, 0.7192]` | `8,871.4` vs `3,466.4` |
| `evict_p1_no` | `0.9997 [0.9869, 1.0126]` | `OK` | `0.7341 [0.7274, 0.7407]` | `5,311.1` vs `322.3` |
| `evict_p1_everysec` | `1.0052 [1.0035, 1.0069]` | `OK` | `0.7401 [0.7301, 0.7501]` | `5,338.1` vs `326.2` |

- **Observer-effect check (`evict_nopressure_p16_everysec`, identical `RUSTFLAGS`):** `main_diag / main` QPS ratio `0.9538` (`446,355` vs `467,960` QPS; `observer_overhead_disclosure_required = false`), `p99` ratio `1.0238` (`1,320.7` vs `1,290.0 us`) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`.

### 5.2 Phase B Per-Batch Telemetry Verdicts

All measurements below are `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`.

| Cell | Retained `n` | `srv_p99` vs `cli_p99` (`us`) | `p99_slow_path_overlap_with_wait` 95% CI (vs `all`) | `p99` `tx_gate_read_wait` mean | `p99_conc` / `p99_skip` | Verdicts |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `evict_nopressure_p16_everysec` | `1,124,928` | `403.6` vs `1,287.2` | `0.0000 [0.0000, 0.0003]` (`0.0000`) | `0.0011` | `0.0000` / `0.0000` | `H2a = null`, `H2b = null`, **`H3-new = CONSISTENT_WITH_H3_NEW`** (`combined_aof_wait_share = 0.6373` vs `0.0298` threshold: `aof_cond = 0.4334`, `buf_mutex = 0.1990`, `io_mutex = 0.0049`; `aof_key_gate = 0.0615`) |
| `evict_p16_no` | `168,672` | `5,966.5` vs `8,754.9` | `0.6858 [0.6633, 0.7075]` (`0.1144`) | `0.5585` | `1.0000` / `1.0000` | **`H2a = CONSISTENT_WITH_H2A`**, **`H2b = CONSISTENT_WITH_H2B`** |
| `evict_p16_everysec` | `168,672` | `6,075.4` vs `8,871.4` | `0.6497 [0.6266, 0.6721]` (`0.1171`) | `0.5052` | `0.9864` / `0.9864` | **`H2a = CONSISTENT_WITH_H2A`**, **`H2b = CONSISTENT_WITH_H2B`** |
| `evict_p1_no` | `2,249,952` | `213.0` vs `5,311.1` | `0.5186 [0.5120, 0.5251]` (`0.0084`) | `0.4533` | `0.7138` / `0.7167` | **`H2a = CONSISTENT_WITH_H2A`**, **`H2b = CONSISTENT_WITH_H2B`** |
| `evict_p1_everysec` | `2,249,952` | `216.7` vs `5,338.1` | `0.5410 [0.5345, 0.5475]` (`0.0086`) | `0.4757` | `0.6967` / `0.6998` | **`H2a = CONSISTENT_WITH_H2A`**, **`H2b = CONSISTENT_WITH_H2B`** |

### 5.3 Required Disclosures & Scope Limits (`AGENTS.md` §8.13)

1. **`P = 1` server-vs-client tail gap:** Server batch `p99` is `213–217 us` versus client `p99` `5.31–5.34 ms` `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`; approximately `96%` of the client `p99` tail lies outside measured server batches (`process_accum_batch`) and is not explained by this run. The `CONSISTENT_WITH_H2A` verdict on `evict_p1_{no,everysec}` applies to server batches only.
2. **`P = 16` server-vs-client coverage:** On the two eviction cells (`evict_p16_{no,everysec}`), server batch `p99` covers approximately `68%` of client `p99` (`5.97–6.08 ms` of `8.75–8.87 ms`) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`. On `evict_nopressure_p16_everysec` it covers only approximately `31%` (`403.6 us` of `1,287.2 us`) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`; the remaining `883.6 us` `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)` lies outside measured server batches and is not explained by this run. The `CONSISTENT_WITH_H3_NEW` verdict on that cell applies to server batches only.
3. **`H3-new` baseline limit:** `H3-new` is an absolute wait share on `main_diag` (`buf_mutex + aof_cond + io_mutex = 0.6373`) with no `parent` (`19321a0`) telemetry; it shows where batch wall time is spent on current `main`, not how much PR `#105` added.
4. **Observer-effect overhead:** `qps_ratio_diag_over_main = 0.9538` (`4.6%` instrumentation overhead) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)` sits just above the `0.95` `(target)` disclosure trigger and is disclosed explicitly here alongside the telemetry verdicts.
5. **Forced frame pointers:** All arms (`parent`, `main`, `main_null`, `main_diag`) were built with `RUSTFLAGS="-C force-frame-pointers=yes"`; absolute QPS and `p99` numbers are not directly comparable to the earlier §1 `#117` anchors.
6. **New observation (non-preregistered):** On the four steady-eviction cells, Phase A throughput `main / parent` is `0.70–0.74` (`0.7012` to `0.7401`) `(measured: AMD EPYC 9R14 16 vCPU, 62aa604 / 50c1b17)`. This is reported as an observation rather than a pre-registered hypothesis verdict.
7. **No unmeasured causal claims:** Only directly instrumented lock-wait, path-count, and `perf diff` quantities are reported above (`AGENTS.md` §8.13).
