# Pre-Registration (LOCKED): `#139` / `#84` AOF Buffer-Swap Redesign ("Redesign D") vs `main`

**Status:** `LOCKED` (`AGENTS.md` §5, §8.7, §8.8 commit 2) — locked against `main` `b25b795dfc049ce19451495aecb08336339c81ea` and `redesign_d` `2b1da44f8f93c13c3aa082e7903044a9c198a9b7`. Thresholds, method, sample size, seeds, cells, null band, decision table, and all 10 required `SIGKILL` checks are frozen; EC2 campaign execution requires its own explicit owner decision.  
**Tracking issues:** `#139` (Redesign D), parent `#84` (SIGKILL durability under `everysec` / `no`).  
**Novelty tier:** `Engineering` (leader-follower `Vec<u8>` buffer-swap AOF redesign moving `write(2)` out of `buf_mutex` while preserving zero-loss `SIGKILL` durability under `everysec` and `no`).  
**Step 0 bounds & decision model (merged in `#140` @ `b25b795`):** [`scripts/prereg_bounds.py`](../../scripts/prereg_bounds.py) + reference-pinned tests [`scripts/test_prereg_bounds.py`](../../scripts/test_prereg_bounds.py) (`23/23` passing).  
**Runner & analyzer:** [`scripts/bench_aof_redesign_d.sh`](../../scripts/bench_aof_redesign_d.sh), [`scripts/analyze_aof_redesign_d.py`](../../scripts/analyze_aof_redesign_d.py).  
**Results path:** Committed canonical results will live under `results/phase4/aof_redesign_d/` beside this pre-registration; quick/scratch runs write only to `results/quick/` (gitignored, `AGENTS.md` §8.5).

---

## 1. Motivation, Architecture & Step 0 Sensitivity Table

### 1.1 Measured Motivation (v2 AOF Ablation, `COMPLETE / Case 3 / PROCEED_D`)

Provenance: `(measured: 16-vCPU AMD EPYC 9R14 / c7a.4xlarge, 30 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, encrypted gp3 3000 IOPS / 125 MiB/s XFS, f7cbd5d)` from [`results/phase4/aof_ablation_v2/aof_ablation_v2_bench.json`](aof_ablation_v2/aof_ablation_v2_bench.json):

- Naive reply-path `write(2)` under `aof_mutex` (`arm_c`, `3371adc`) missed both governing targets:
  - `rw50_p16_everysec`: `arm_c / main = 0.778667` `[0.767351, 0.789983]` (target `>= 0.90`)
  - `rw50_mix16_p16_everysec`: `arm_c / main = 0.700080` `[0.689326, 0.710834]` (target `>= 0.85`)
  - `rw50_p16_no` (no `fdatasync`): `arm_c / main = 0.768474` `[0.762943, 0.774006]`
- Confound-free reply-path `write(2)` headroom `(arm_a - arm_c) / main` was `+0.199375` `[0.194156, 0.204595]` (`rw50_p16_everysec`), `+0.266311` `[0.257299, 0.275324]` (`rw50_mix16_p16_everysec`), and `+0.205836` `[0.201168, 0.210505]` (`rw50_p16_no`).
- **`arm_a` is NOT an upper bound for Redesign D:** `arm_a` skips reply-path `write(2)` and violates `SIGKILL` durability; Redesign D executes real `write(2)` before replying while also replacing `BufWriter` under `aof_mutex` with a `Vec<u8>` buffer swap (`buf_mutex` + `io_mutex`) and removing the 256 KiB `BufWriter` auto-flush stall from `buf_mutex`.

### 1.2 Ratified Design Scope (`#139`, Option 1)

- **Lock split:** `buf_mutex` (pure memory, zero syscalls: `staging: Vec<u8>`, `next_emit_seq`, reorder `pending`, `waiter_results`, `faulted`, `waiters`) and `io_mutex` (serializes `write(2)`, `sync_data()`, and `BGREWRITEAOF` file swap, paired with `aof_flushed_seq: AtomicU64`), strict lock order `tx_gate -> aof_key_locks[0..63] -> io_mutex -> buf_mutex`.
- **`sync_data()` placement:** `sync_data()` stays under `io_mutex` in this first version; batch p99 latency is reported on every cell so its tail cost is visible.
- **Confound disclosure (`everysec` vs `no`):** On `everysec` cells, `main` still executes `apply_fsync_policy` inline (`crates/expanse-kv-persist/src/aof.rs:218-229`) whereas `redesign_d` offloads `everysec` `fdatasync` to the 1 s background tick. The third hard gate `rw50_p16_no >= 0.90` performs zero `fdatasync` and isolates the reply-path `write(2)` redesign with no `fdatasync` confound.
- **Read-before-logged visibility:** Before any batch's replies leave the TCP or TLS socket (including read-only and no-op batches such as `GET`, `EXISTS`, `SET NX` nil, `DEL 0`), `finalize_batch_aof` ensures every AOF record depended on by the batch's touched stripe(s) (`aof_stripe_last_seq`, or `aof_next_seq` for whole-keyspace reads `SCAN`/`KEYS`/`DBSIZE`) has completed `write(2)` to the OS page cache (and `sync_data()` under `FsyncPolicy::Always`). When `dep == 0` (non-key commands) or `dep <= watermark`, replies take a zero-lock atomic fast path and remain available after an AOF fault on unrelated stripes; when a touched stripe has an unflushed write, reads wait on `io_mutex` so a client can never observe state that `SIGKILL` could lose. This is included in what the campaign measures (notably on `rw50_mix16_p16_everysec`); the ratified hard-gate thresholds (`0.90` / `0.85` / `0.90`) are unchanged.
- **Design notes:** A follower blocking on `std::sync::Mutex` (`io_mutex`) stalls its `current_thread` worker during another worker's `write(2)` (same blocking model as current `aof_mutex`); a short write after the swap leaves a partial frame handled by incomplete-tail discard (`#95`) plus the latched fault (`#93`); `-ERR`-after-apply is inherited from `main` with its window extending to batch end (`finalize_batch_aof`).

### 1.3 Step 0 Sensitivity Table (Verbatim Output of `python3 scripts/prereg_bounds.py`)

Both `write_syscall_us` (per-batch `write(2)` cost) and `coalesced_batches_per_write` (`k`) are **unmeasured empirical residuals**. The table below reports only the necessary single-server `io_mutex` saturation limit (Kleinrock 1975, Vol. I, Chapter 1: $\rho = \lambda S \le 1$) and does **not** imply a `PASS` prior:

| Hard-Gate Cell | V2 `main` `qps_mean` `(measured: c7a.4xlarge, f7cbd5d)` | `ops_per_batch` Basis | Ratio `(target)` | Required Coalescing @ `write_us = 10 / 20 / 30 us` `(projected)` | `max_write_us` @ `k = 1 / 2 / 4` `(projected)` |
| :--- | :---: | :--- | :---: | :--- | :---: |
| `rw50_p16_everysec` | `1,009,653.7` QPS | 16 (32 writer conns, P=16) | `0.90` | clears with no coalescing (k = 1) / 1.136 / 1.704 | `17.608` / `35.216` / `70.431 us` |
| `rw50_p16_no` | `1,054,406.6` QPS | 16 (32 writer conns, P=16) | `0.90` | clears with no coalescing (k = 1) / 1.186 / 1.779 | `16.860` / `33.721` / `67.442 us` |
| `rw50_mix16_p16_everysec` | `2,306,043.9` QPS | 32 (16 reader + 16 writer conns, P=16) | `0.85` | clears with no coalescing (k = 1) / 1.225 / 1.838 | `16.325` / `32.651` / `65.302 us` |

---

## 2. Arms, Cells, Schedule & Disjoint Seed Band

### 2.1 Arms (`3` Server Arms + Shared Client)

No `arm_c` arm is run: the gate is the within-campaign `redesign_d / main` ratio. All binaries are built `--release --locked` on the same host outside the timed window (one arm at a time with `CARGO_TARGET_DIR` deleted immediately after copying; `main` and `redesign_d` must have distinct binary SHA-256 digests; `main_null` reuses the exact `main` binary).

| Role | Arm ID | Commit SHA | Notes |
| :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `fair_comparative_bench` (same pinned client as v1/v2) |
| Server baseline | `main` | `b25b795dfc049ce19451495aecb08336339c81ea` | Pinned `origin/main` commit at lock |
| Null control | `main_null` | `b25b795dfc049ce19451495aecb08336339c81ea` | Identical `main` binary run as an independent interleaved arm |
| Candidate | `redesign_d` | `2b1da44f8f93c13c3aa082e7903044a9c198a9b7` | Pinned PR `#142` (`perf/aof-redesign-d`) Redesign D Option 1 commit |

### 2.2 Cell Matrix (`6` Cells, Identical to v2)

All 6 cells use `N = 50,000` keys, `64 B` values, `32` connections, server pinned to physical cores `0-7`, client pinned to physical cores `8-15`, fresh server process and fresh empty AOF file on the real XFS block device per `(block, cell, arm)` run (deleted immediately after recording `aof_bytes`):

| Cell | `maxmemory` | AOF `fsync` | `P` | Ops / rep | Role |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `rw50_p16_everysec` | `0` | `everysec` | `16` | `7,500,000` | **Hard gate** (`redesign_d / main >= 0.90`) |
| `rw50_p16_no` | `0` | `no` | `16` | `7,500,000` | **Hard gate** (`redesign_d / main >= 0.90`, zero `fdatasync`) |
| `rw50_mix16_p16_everysec` | `0` | `everysec` | `16` | `30,000,000` | **Hard gate** (`redesign_d / main >= 0.85`; `--reader-conns 16`, `NOT_COMPARABLE` checksum) |
| `rw50_p1_everysec` | `0` | `everysec` | `1` | `3,500,000` | Reported guardrail (non-gated) |
| `rw50_p1_no` | `0` | `no` | `1` | `3,500,000` | Reported guardrail (non-gated) |
| `evict_p16_everysec` | `4,194,304` (`allkeys-lru`) | `everysec` | `16` | `900,000` | Reported guardrail (non-gated; `#105` interaction) |

### 2.3 Cell-Major Schedule & Disjoint Seeds

- **Schedule:** Cell-major interleaving (`block -> cell -> 3 arms`), `B = 8` blocks × `reps_per_block = 5` (`n = 40` replicates per arm/cell, `144` cell-arm runs, `720` replicate measurements). Arm order at `(block, cell_idx)` is sourced directly from `scripts/prereg_bounds.py::redesign_d_arm_order` (never re-derived in bash), cycling all `3! = 6` permutations across the `48` `(block, cell)` slots:
  - Exact `16/16/16` position balance for `main`, `main_null`, and `redesign_d`.
  - Exact `{1: 32, 2: 16}` adjacency-gap parity and `24/24` precedence parity for `main_null` and `redesign_d` relative to `main`.
- **Fresh, pairwise-disjoint seed bands (pinned by unit test in `scripts/test_analyze_aof_redesign_d.py`):**
  - Prior v1 ablation (`results/phase4/aof_ablation_prereg.md`): `seed_base = 0`, `B = 4 × 5` → seeds **`0..19`** (inclusive).
  - Prior v2 ablation (`results/phase4/aof_ablation_v2_prereg.md`): `seed_base = 100`, `B = 8 × 5` → seeds **`100..139`** (inclusive).
  - Redesign D (this pre-registration): **`seed_base = 200`**, `B = 8 × 5` → `--seed-offset (200 + b * 5)` for `b = 0..7`, seeds **`200..239`** (inclusive), strictly disjoint from both v1 and v2.
- **Host-load snapshots & discard policy (`AGENTS.md` §8.11):** Identical to v2 — `pre`, `mid` (`mid_delay_s = 15`), and `post` host snapshots logged to `logs/host_snapshots.jsonl` for every `(arm, block, cell)` run. In-window mid check requires `mid_offset_s >= 15.0 s`, `post_ts - mid_ts >= 1.0 s`, and `client_alive == true` on all `144/144` runs (`mid_fraction` recorded descriptively only). Block discard iff `free_gib < 20` or any foreign user process `> 50%` of one core (`max_discards = 2`; 3rd aborts `UNRUN`).

---

## 3. Pre-Timing `SIGKILL` Correctness Gate (Mandatory, Fail-Closed)

Before **any** timed benchmark cell executes, the runner MUST execute the pre-timing correctness gate against the exact pinned `redesign_d` commit and record its structured result in `sigkill_gate.json` (`{"passed": true, "commit": "<40-hex>", "checks": [...]}`). If `sigkill_gate.json` is missing, malformed, mismatched on commit SHA, or `"passed" != true`, `scripts/analyze_aof_redesign_d.py` short-circuits to **`Case 0 (UNRUN)`** and exits non-zero.

### 3.1 Concrete `SIGKILL` Zero-Loss Specification

- **Workload:** Multi-connection pipelined mutating workload (`>= 4` concurrent TCP clients issuing pipelined `SET`/`INCR`/`DEL` batches with unique tracked keys/values) against a real `expanse-kv` server process writing its AOF to a real filesystem.
- **`fsync` modes:** Both `--fsync everysec` AND `--fsync no`.
- **Kill points:** At least **`6` independent `SIGKILL` kill points** (`>= 3` under `everysec` + `>= 3` under `no`, issued immediately with `0 ms` post-ack wait after clients receive `+OK` / integer replies, plus idle-tick coverage under `no` and eviction coverage across policies).
- **Pass criterion:** After restarting the server against the same AOF file and replaying it, **zero acknowledged writes are missing** (`100%` of acknowledged keys/values present and exact after replay; any trailing partial frame discarded cleanly).

### 3.2 Required Accompanying Durability & Parity Checks (`#139`)

Every required check below is executed by full test path with `-- --exact` against its explicit package and test target (`scripts/bench_aof_redesign_d.sh`), with `cargo test`'s `test result:` summary lines parsed so every check must satisfy `exit_code == 0`, `passed >= 1`, and `failed == 0` (`AGENTS.md` §8.1; a zero-match `cargo test` exit 0 fails closed as `UNRUN`). The analyzer (`scripts/analyze_aof_redesign_d.py::REQUIRED_SIGKILL_GATE_CHECKS`) enforces this exact frozen list:

| Check Name | Package & Target | Exact Test Path (`-- --exact`) | Status on `main` (`b25b795`) |
| :--- | :--- | :--- | :--- |
| `sigkill_zero_acked_write_loss` | `-p expanse-kv --test server_integration` | `sigkill_zero_acked_write_loss_under_everysec_and_no` | **Must be added by Redesign D implementation PR** (`>= 6` immediate `SIGKILL` kill points across `everysec` and `no`, zero acked write loss) |
| `tcp_aof_no_idle_tick_sigkill` | `-p expanse-kv --test server_integration` | `tcp_aof_no_idle_tick_survives_sigkill` | Exists on `main` (`#118` idle-tick durability under `no`) |
| `tcp_aof_eviction_sigkill` | `-p expanse-kv --test server_integration` | `tcp_aof_eviction_sigkill_recovery_across_fsync_policies` | Exists on `main` (`#105` eviction-delete ordering across `SIGKILL`) |
| `aof_fault_latch_append_recovery` | `-p expanse-kv --lib` | `router::tests::aof_fault_latch_prevents_mid_log_gap_on_append_failure_and_recovers` | Exists on `main` (`#93` latched fault on append error + recovery) |
| `aof_fault_latch_sync_everysec` | `-p expanse-kv --lib` | `router::tests::aof_fault_latch_on_sync_failure_and_everysec_background_sync` | Exists on `main` (`#93` latched fault on sync failure + `everysec` tick) |
| `aof_fault_latch_short_write` | `-p expanse-kv --lib` | `router::tests::aof_fault_latch_prevents_mid_log_corruption_after_short_write` | Exists on `main` (`#93` latched fault prevents mid-log corruption after short write) |
| `aof_multi_exec_framing` | `-p expanse-kv --lib` | `router::tests::aof_multi_exec_framed_atomically_and_truncation_discards_partial_tx` | Exists on `main` (`#95` `MULTI`/`EXEC` atomic framing + EOF truncation) |
| `bgrewriteaof_concurrent_incr` | `-p expanse-kv --test server_integration` | `peer_review_bgrewriteaof_vs_concurrent_incr_exact_replay` | Exists on `main` (`BGREWRITEAOF` concurrent writer replay parity) |
| `tls_finalize_batch_aof_parity` | `-p expanse-kv --test server_integration` | `tls_finalize_batch_aof_survives_sigkill` | **Must be added by Redesign D implementation PR** (TLS `handle_resp_conn` batch-end `finalize_batch_aof` parity across `SIGKILL`) |
| `aof_read_before_logged_visibility` | `-p expanse-kv --lib` | `router::tests::aof_redesign_d_read_before_logged_visibility_flushes_before_reply` | **Must be added by Redesign D implementation PR** (read-only / no-op batches flush globally staged AOF records before replying) |

**Locking prerequisite (satisfied at lock):** All three new required tests (`sigkill_zero_acked_write_loss_under_everysec_and_no`, `tls_finalize_batch_aof_survives_sigkill`, and `router::tests::aof_redesign_d_read_before_logged_visibility_flushes_before_reply`) exist and pass on the locked `redesign_d` commit `2b1da44f8f93c13c3aa082e7903044a9c198a9b7` (PR `#142`).

---

## 4. Statistical Inference, Hard Gates, Guardrails, Falsifiers & Decision Table

### 4.1 Primary Statistic & Null Equivalence Control

- **Primary statistic:** Per-cell block ratios `r_b = qps_mean(redesign_d, b) / qps_mean(main, b)` for `b = 0..7`, aggregated via the conservative **8-block paired-`t` 95% confidence interval (`df = 7`, `t_{0.975, 7} = 2.364624`)** computed by `scripts/prereg_bounds.py::block_t_ci95`. Per-replicate BCa 95% bootstrap intervals (`2,000` resamples over `n = 40`, seed `42`) are reported descriptively only.
- **Unrounded `P` / `F` / `I` classification (`scripts/prereg_bounds.py::classify_lower_bound`):**
  - `P` (Pass): unrounded `ci_lo >= threshold`
  - `F` (Fail): unrounded `ci_hi < threshold`
  - `I` (Intermediate): `ci_lo < threshold <= ci_hi` (straddles threshold)
- **Null equivalence control (`scripts/prereg_bounds.py::check_null_equivalence`):** On every cell, the 8-block `t` 95% CI of `main_null / main` must lie entirely inside **`[0.96, 1.04]`** (`±4%`). Any cell whose null CI exits `[0.96, 1.04]` is marked `INVALID_NULL`.

### 4.2 Hard Gates vs Reported Guardrails (Ratified in `#139`)

- **Hard gates (8-block `t` 95% CI lower bound `>=` floor, `AGENTS.md` §8.4):**
  - `g_rw_everysec`: `redesign_d / main` on `rw50_p16_everysec` **`>= 0.90`**
  - `g_mix_everysec`: `redesign_d / main` on `rw50_mix16_p16_everysec` **`>= 0.85`**
  - `g_rw_no`: `redesign_d / main` on `rw50_p16_no` **`>= 0.90`** *(confound-free, zero `fdatasync`)*
- **Reported guardrails (always reported, NEVER gated):**
  - `rw50_p1_everysec` (`redesign_d / main` + `qps_mean`)
  - `rw50_p1_no` (`redesign_d / main` + `qps_mean`)
  - `evict_p16_everysec` (`redesign_d / main` + `qps_mean`)
  - Batch `p99_us_mean` on **all 6 cells** (specifically making any `sync_data()`-under-`io_mutex` tail latency cost visible for follow-up review).

### 4.3 Falsifiers (What Invalidates or Fails the Campaign)

1. **Correctness falsifier (`Case 0 -> UNRUN`):** Pre-timing `SIGKILL` correctness gate record missing, commit-mismatched, or `passed != true`; or any timed run with `error_replies != 0`, empty AOF, missing/unparsed JSON, truncated replicates, or AOF checksum mismatch on any of the `5/6` comparable cells (`rw50_mix16_p16_everysec` is `NOT_COMPARABLE` with `error_replies == 0` enforced).
2. **Measurement-validity falsifier (`Case 0 -> UNRUN`):** Any of the 3 hard-gate cells (`rw50_p16_everysec`, `rw50_mix16_p16_everysec`, `rw50_p16_no`) has `status != OK` (`UNRUN` or `INVALID_NULL`); OR `>= 2` of the 6 cells have `INVALID_NULL`; OR any of the `144` runs violates the in-window mid-snapshot timing check (`mid_offset_s < 15.0 s`, `post - mid < 1.0 s`, or `client_alive != true`); OR host contamination forces a 3rd block discard.
3. **Performance falsifier (`Case 2 -> FAIL`):** Any of the 3 hard gates classifies as `F` (unrounded 8-block `t` 95% CI upper bound strictly below its floor: `< 0.90` on `rw50_p16_everysec`, `< 0.85` on `rw50_mix16_p16_everysec`, or `< 0.90` on `rw50_p16_no`).
4. **Non-locked parameter guard (`SCRATCH`):** Any override of locked parameters (`blocks`, `reps_per_block`, `seed_base`, `mid_delay_s`, ops, `n_keys`, `evict_maxmemory`, CPU sets, `max_discards`, `min_free_gib`, or arm SHAs) forces `status = "SCRATCH"` and suppresses canonical Cases 1–3 verdicts.

### 4.4 Exhaustive Decision Truth Table (`scripts/prereg_bounds.py::decide_redesign_d`)

The analyzer delegates directly to `prereg_bounds.decide_redesign_d` (no reimplementation). Over the `3^3 = 27` valid `{P, F, I}^3` states:

| Case | Condition | Outcome | Partition Count (of 27) | Action / What Outcome Leads To |
| :---: | :--- | :--- | :---: | :--- |
| **0** | `not sigkill_gate_passed` **OR** any of `(rw_everysec, mix_everysec, rw_no)` status `!= OK` **OR** `invalid_null_cell_count >= 2` **OR** mid-window timing / artifact failure | **`UNRUN`** | *(short-circuit)* | **Stop and report.** Campaign is inadmissible; never auto-rerun without explicit owner approval. |
| **1** | `g_rw_everysec == P` **AND** `g_mix_everysec == P` **AND** `g_rw_no == P` | **`PASS`** | `1` | Commit results PR, review reported guardrails (p99 and `P=1`/eviction cells) with owner, and proceed toward merging Redesign D and closing `#139` / `#84`. |
| **2** | Not Case 0, **AND** at least one of `(g_rw_everysec, g_mix_everysec, g_rw_no)` is `F` | **`FAIL`** | `19` | **Do not merge Redesign D as-is.** Commit results PR with honest `FAIL` verdict; owner decides whether to profile bottlenecks / design a follow-up (e.g., moving `sync_data()` outside `io_mutex` or alternative architecture). |
| **3** | Not Cases 0–2 (no `F`, at least one `I`) | **`INTERMEDIATE`** | `7` | **Escalate to owner.** Commit results PR with `INTERMEDIATE` verdict; **no post-hoc threshold edits and no auto-rerun.** |

**No post-hoc edits / no auto-rerun (`AGENTS.md` §8.7):** Thresholds, method, and sample size are frozen at lock. `UNRUN` and `INTERMEDIATE` campaigns are never automatically rerun without explicit owner approval.

---

## 5. Results (2026-12-06, `COMPLETE` — `Case 1`, `PASS`)

- **Provenance:** `(measured: c7a.4xlarge, AMD EPYC 9R14 16 vCPU 30 GiB, Linux 6.18, 0a39c90)` (full kernel `Linux 6.18.62-127.181.amzn2023.x86_64`, `gp3 3000 IOPS 125 MiB/s baseline`; locked arms `main` = `main_null` = `b25b795dfc049ce19451495aecb08336339c81ea`, `redesign_d` = `2b1da44f8f93c13c3aa082e7903044a9c198a9b7`, `client` = `8beaa165018716ca15106654d5fe3cebed58bac0`).
- **Committed artifacts:** [`results/phase4/aof_redesign_d/`](aof_redesign_d/) (`439` text files, `454,403` bytes total: `aof_redesign_d_bench.json`, `campaign_meta.json`, `sigkill_gate.json`, `console.log`, `raw/`, `logs/`).
- **Harvested raw tarball SHA-256 (not committed):** `ea708fb80258a866816eca006685b9b29f98580b0dfea1026fe8e32eec9ef9cf`
- **Outcome:** **`status = COMPLETE`**, **`case_id = 1`**, **`outcome = PASS`**, `non_locked_params = []`, `invalid_null_cell_count = 0` (`6/6` cells `OK`), `sigkill_gate.passed = true`.
- **Emitted reason:** `redesign_d cleared all three hard gates (rw50_p16_everysec >= 0.90, rw50_mix16_p16_everysec >= 0.85, rw50_p16_no >= 0.90) with SIGKILL gate passed`
- **Scope & independence disclosure:** This is a single locked campaign on one instance class (`c7a.4xlarge`, AMD EPYC 9R14) and has not been independently reviewed. No causal microarchitectural attribution is claimed from throughput/latency totals alone (`AGENTS.md` §8.13).

### 5.1 Hard Gates (`redesign_d / main`, 8-Block `t` 95% CI, `df = 7`, `t_{0.975, 7} = 2.364624`)

| Gate | Cell | Floor | Point | 8-Block `t` 95% CI | Block SD (`ddof=1`) | Descriptive BCa 95% CI | Verdict |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `g_rw_everysec` | `rw50_p16_everysec` | `>= 0.90` | `1.013379` | `[0.995630, 1.031127]` | `0.021230` | `[1.005481, 1.019557]` | **`P`** |
| `g_mix_everysec` | `rw50_mix16_p16_everysec` | `>= 0.85` | `1.113678` | `[1.101489, 1.125867]` | `0.014580` | `[1.106979, 1.122253]` | **`P`** |
| `g_rw_no` | `rw50_p16_no` | `>= 0.90` | `1.028414` | `[1.026284, 1.030543]` | `0.002548` | `[1.027635, 1.029267]` | **`P`** |

### 5.2 Null Controls (`main_null / main`, 8-Block `t` 95% CI vs `[0.96, 1.04]`)

Every cell cleared the `[0.96, 1.04]` equivalence band (`6/6` `OK`, values from `aof_redesign_d_bench.json`):

| Cell | Status | Point | 8-Block `t` 95% CI | Block SD (`ddof=1`) |
| :--- | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `OK` | `0.997260` | `[0.988660, 1.005860]` | `0.010286` |
| `rw50_p16_no` | `OK` | `0.999502` | `[0.988727, 1.010277]` | `0.012889` |
| `rw50_p1_everysec` | `OK` | `0.999514` | `[0.990700, 1.008328]` | `0.010542` |
| `rw50_p1_no` | `OK` | `0.999515` | `[0.994181, 1.004848]` | `0.006380` |
| `rw50_mix16_p16_everysec` | `OK` | `1.003826` | `[0.994951, 1.012701]` | `0.010616` |
| `evict_p16_everysec` | `OK` | `0.997134` | `[0.989893, 1.004376]` | `0.008662` |

### 5.3 Guardrails, Mean Throughput, Batch p99 Latency, and AOF Checksums (All Six Cells)

Reported guardrails (`rw50_p1_everysec`, `rw50_p1_no`, `evict_p16_everysec`, and batch `p99_us_mean` across all six cells; descriptive, never gated). At `P = 1`, `redesign_d` is slower than `main` on both `rw50_p1_everysec` (`0.946489`, 8-block `t` 95% CI `[0.939714, 0.953264]`) and `rw50_p1_no` (`0.934546`, 8-block `t` 95% CI `[0.928244, 0.940848]`), while `evict_p16_everysec` is at parity (`1.004343`, `[0.999211, 1.009476]`).

| Cell | Checksum | `redesign_d / main` (8-Block `t` 95% CI) | `main` QPS (p99 us) | `main_null` QPS (p99 us) | `redesign_d` QPS (p99 us) | p99 Ratio (`redesign_d / main`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `EXACT_MATCH` | `1.013379` `[0.995630, 1.031127]` | `1,021,216.0` (`655.01`) | `1,018,404.4` (`656.71`) | `1,034,838.4` (`646.74`) | `0.9874` |
| `rw50_p16_no` | `EXACT_MATCH` | `1.028414` `[1.026284, 1.030543]` | `1,082,249.2` (`653.60`) | `1,081,671.0` (`654.02`) | `1,112,994.5` (`638.64`) | `0.9771` |
| `rw50_p1_everysec` | `EXACT_MATCH` | `0.946489` `[0.939714, 0.953264]` | `617,795.1` (`94.44`) | `617,479.3` (`94.10`) | `584,704.3` (`93.87`) | `0.9940` |
| `rw50_p1_no` | `EXACT_MATCH` | `0.934546` `[0.928244, 0.940848]` | `645,067.1` (`90.95`) | `644,751.8` (`90.83`) | `602,817.2` (`92.61`) | `1.0182` |
| `rw50_mix16_p16_everysec` | `NOT_COMPARABLE` | `1.113678` `[1.101489, 1.125867]` | `2,309,140.8` (`338.77`) | `2,318,024.0` (`339.72`) | `2,571,432.3` (`317.10`) | `0.9360` |
| `evict_p16_everysec` | `EXACT_MATCH` | `1.004343` `[0.999211, 1.009476]` | `120,102.7` (`8,489.29`) | `119,755.5` (`8,490.30`) | `120,623.0` (`8,452.04`) | `0.9956` |

### 5.4 Mechanical Checks & Host-Load Record

- **Pre-timing `SIGKILL` correctness gate (`sigkill_gate.json`):** `passed = true` (`10/10` required checks passed on `2b1da44f8f93c13c3aa082e7903044a9c198a9b7`).
- **Hardware class (`campaign_meta.json`):** `AMD EPYC 9R14`, `16` logical CPUs (`c7a.4xlarge`), `30 GiB` RAM, `Linux 6.18.62-127.181.amzn2023.x86_64`, `gp3 3000 IOPS 125 MiB/s baseline`.
- **Client & AOF integrity:** `144/144` raw client JSON files present, `0` `error_replies` across all `144` runs; AOF checksums `EXACT_MATCH` on all `5/5` comparable cells (`NOT_COMPARABLE` on `rw50_mix16_p16_everysec` as pre-registered); server binary SHA-256 distinct between `main` (`7a94a7dfa490...`, equal to `main_null`) and `redesign_d` (`239271f20062...`).
- **Discards & host snapshots:** `0/2` dirty-block discards; `432/432` clean host snapshots (`0` dirty, `host_contamination.ok = true`, `max_loadavg_1m = 31.91`, `max_foreign_cpu_pct = 5.0%`, `min_free_gib = 69`).
- **Mid-window snapshot timing (`mid_snapshot_timing.ok = true`):** `144/144` runs verified with `0` violations (`mid_offset_s` `15.413`–`15.443 s` vs `>= 15.0 s` required, `min_post_margin_s = 17.666 s` vs `>= 1.0 s` required, `cell_span_s` `33.086`–`79.734 s`, `client_alive = true` on `144/144`, descriptive `mid_fraction` `0.1933`–`0.4661`).
