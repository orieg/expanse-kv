# Pre-Registration (v2): `#84` AOF Page-Cache Flush Ablation vs `main` (`6ccbb2a`)

**Status:** `LOCKED` prior to timed execution (`2026-12-03`, owner decision `"Yes, dry run and lock"`, `AGENTS.md` §5, §8.7, §8.8; ratified `2026-12-03` with `reps_per_block = 5`). **EC2 execution still requires separate explicit owner approval.**  
**Locked execution commit & scripts:** `f7cbd5d5765d18432164c09f8ca66c834e73e4fb` (PR `#134`, `main` CI `47058184381` `9/9` green); runner [`scripts/bench_aof_ablation_v2.sh`](../../scripts/bench_aof_ablation_v2.sh), analyzer [`scripts/analyze_aof_ablation_v2.py`](../../scripts/analyze_aof_ablation_v2.py).  
**Locked parameters (verified by `--dry-run` on `f7cbd5d`):** `schedule_mode = cell_major` (48 `(block, cell)` slots matching `prereg_bounds.aof_ablation_v2_arm_order`), `blocks = 8`, `reps_per_block = 5`, `seed_base = 100` (seed offsets `100, 105, ..., 135`, seeds `100..139`), `mid_delay_s = 15`, `n_keys = 50000`, `evict_maxmemory = 4194304`, `ops_rw_p16 = 7500000`, `ops_rw_p1 = 3500000`, `ops_rw_mix16 = 30000000`, `ops_evict_p16 = 900000`, `server_cpus = 0-7`, `client_cpus = 8-15`, `min_free_gib = 20`, `max_discards = 2`.  
**Novelty tier:** `Engineering` (ablation isolating the reply-path `write(2)`, Option B reader-flush, and `target = max(max_seq, buffered)` cost components of per-batch page-cache flushing against `main` `6ccbb2a`).  
**Step 0 bounds & design-sizing code:** [`scripts/prereg_bounds.py`](../../scripts/prereg_bounds.py) + reference-pinned tests [`scripts/test_prereg_bounds.py`](../../scripts/test_prereg_bounds.py) (`14/14` passing, including published Abramowitz & Stegun Table 26.7 Student-$t$ quantile pins, a discriminating `t`-vs-`z` boundary test, pinned v2 schedule balance/gap tests, and replicate-noise floor tests).

---

## 1. Motivation & No-Peeking Discipline

- **Why a v2 design is needed:** The locked v1 campaign ([`results/phase4/aof_ablation_prereg.md`](aof_ablation_prereg.md) §5; committed artifacts in [`results/phase4/aof_ablation/`](aof_ablation/)) resolved to **`status = UNRUN` (`Case 0`)** with **`INVALID_NULL` on `6/6` cells**. Under v1's arm-major schedule (`B = 4` blocks × `5` replicates/block), `main_null / main` drifted to `1.09`–`1.16×` across all 6 cells in block 2 while all `90/90` block-2 host snapshots were clean (`max_foreign_cpu_pct = 4.8%`). Per v1 §3, an `INVALID_NULL` campaign is never rerun without a ratified decision.
- **No-peeking rule (strictly enforced):** All design sizing in this draft uses **only the v1 null-control data** — specifically the `main_null / main` block-ratio SDs (`0.048446`–`0.086298`, median `0.075405`) and the within-block replicate CVs of `main` and `main_null` (`0.00602`–`0.02075` median across the 6 cells). **The v1 `arm_a`, `arm_b`, `arm_c`, and predicate numbers were not consulted and must not inform any design, block-count, pairing, or threshold choice.**

### V1 Null-Control Variance Summary (`main` and `main_null` Only)

Provenance: `(measured: 16-vCPU AMD EPYC 9R14 / c7a.4xlarge, 30 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, encrypted gp3 3000 IOPS / 125 MiB/s XFS, af78014)` from [`results/phase4/aof_ablation/aof_ablation_bench.json`](aof_ablation/aof_ablation_bench.json) and `results/phase4/aof_ablation/raw/{main,main_null}/`:

| Cell | V1 Null-Ratio Block SD (`main_null / main`, `B = 4`) | V1 Within-Block Replicate CV Median (`main`, `main_null`) |
| :--- | :---: | :---: |
| `rw50_p16_everysec` | `0.048446` *(min)* | `0.02075` |
| `rw50_p16_no` | `0.070701` | `0.00602` |
| `rw50_p1_everysec` | `0.086298` *(max)* | `0.01325` |
| `rw50_p1_no` | `0.075758` | `0.01048` |
| `rw50_mix16_p16_everysec` | `0.075052` | `0.01542` |
| `evict_p16_everysec` | `0.082523` | `0.00780` |

Within-block replicate CV (`0.006`–`0.021`) is `2.3×`–`11.7×` smaller than the arm-major block-ratio SD (`0.048`–`0.086`), consistent with drift accumulating over the separation between full-arm sweeps rather than within a single cell run.

---

## 2. Design Options Evaluated (Computed From `scripts/prereg_bounds.py`)

Every numeric requirement below is returned directly by `scripts/prereg_bounds.py` with `half_width = 0.04` (matching the unchanged `[0.96, 1.04]` null equivalence band):

| Function Call | Returned Value | Meaning |
| :--- | :---: | :--- |
| `t_crit_95(3)` / `max_sd_for_half_width(4, 0.04)` | `3.182446` / `0.025138` | V1 baseline (`B = 4`, `df = 3`) max centered SD |
| `t_crit_95(5)` / `max_sd_for_half_width(6, 0.04)` | `2.570582` / `0.038116` | `B = 6` (`df = 5`) max centered SD |
| `t_crit_95(7)` / `max_sd_for_half_width(8, 0.04)` | `2.364624` / `0.047846` | `B = 8` (`df = 7`) max centered SD |
| `t_crit_95(9)` / `max_sd_for_half_width(10, 0.04)` | `2.262157` / `0.055916` | `B = 10` (`df = 9`) max centered SD |
| `blocks_needed_for_half_width(0.048446, 0.04)` | `9` | Option (a): minimum blocks at v1 min null SD |
| `blocks_needed_for_half_width(0.075405, 0.04)` | `17` | Option (a): minimum blocks at v1 median null SD |
| `blocks_needed_for_half_width(0.086298, 0.04)` | `21` | Option (a): minimum blocks at v1 worst-cell null SD |

### Option (a): More Blocks, Same Arm-Major Order & Host Class

- **Computed requirement:** Keeping arm-major ordering on the same shared `c7a.4xlarge` host class requires **`B = 17` blocks** at the v1 median null SD (`0.075405`) and **`B = 21` blocks** at the v1 worst-cell null SD (`0.086298`) merely for the *expected* centered 95% CI half-width to reach `<= 0.04`. Accounting for non-zero sample-mean deviation around `1.0` across 6 simultaneous cells would push the required block count even higher (`> 5×` v1 run size).
- **Assessment:** Does not address the structural separation between paired arms; pays a `>= 5.25×` run-size multiplier to average over avoidable arm-major drift.

### Option (b): Tighter Pairing (Cell-Major Interleaving) + `B = 8` Blocks on the Approved Host Class

- **Mechanism:** Invert the loop nesting from arm-major (`block -> arm -> 6 cells`) to **cell-major (`block -> cell -> 5 arms`)**, rotating the 5-arm order across blocks per cell. Every arm's measurement of a given cell executes immediately adjacent to `main` and `main_null` for that same cell, rather than separated by an entire 6-cell sweep of other arms.
- **Computed requirement at `B = 8` (`df = 7`, `t_{0.975, 7} = 2.364624`):**
  - Maximum centered SD for `half_width <= 0.04`: `max_sd_for_half_width(8, 0.04) = 0.047846` (`1.90×` v1's `0.025138`).
  - **Working assumption (unmeasured — to be tested by the null control, not treated as established fact):** If cell-major pairing reduces paired block-ratio SD to `<= 0.020` (near the upper end of the v1 within-block replicate CV range `0.006`–`0.021`), then `scripts/prereg_bounds.py` yields:
    - `sd = 0.015`: `mde_paired_t_central(0.015, 8)` → `(hw = 0.012540, mde_80 = 0.017292)`; `sim_null_invalid_rate(0.015, 8, 0.04, trials=40000, seed=42)` → **`0.000000`** (`0.000%`).
    - `sd = 0.020`: `mde_paired_t_central(0.020, 8)` → `(hw = 0.016720, mde_80 = 0.023056)`; `sim_null_invalid_rate(0.020, 8, 0.04, trials=40000, seed=42)` → **`0.004600`** (`0.460%`).
    - `sd = 0.025`: `mde_paired_t_central(0.025, 8)` → `(hw = 0.020901, mde_80 = 0.028820)`; `sim_null_invalid_rate(0.025, 8, 0.04, trials=40000, seed=42)` → **`0.059200`** (`5.920%`).
  - For comparison, `B = 6` (`df = 5`) gives `sim_null_invalid_rate(0.020, 6, 0.04, trials=40000, seed=42) = 0.058725` (`5.872%` per cell, ~`30%` across 6 cells) and `0.240575` (`24.058%`) at `sd = 0.025`, making `B = 6` fragile if paired SD lands around `0.020`–`0.025`.
  - Paired difference `(arm_a - arm_c) / main` at `B = 8` under independence (`sd_diff = sqrt(2) * 0.020 = 0.028284`): `mde_paired_t_central(0.028284, 8)` → `(hw = 0.023646, mde_80 = 0.032607)` (well below the `+0.10` threshold).

### Option (c): Dedicated / Non-Shared Host (Bare-Metal or Dedicated Tenancy)

- **Requirement:** Switching away from the shared `c7a.4xlarge` instance in the approved launch template requires a different instance type or tenancy and therefore **a separate explicit owner approval for AWS**. It is **not assumed** by this draft.
- **Assessment:** Even on a dedicated host, cell-major interleaving is strictly preferable to arm-major ordering for cancelling thermal, page-cache, and EBS-burst drift. Option (c) is therefore a clean fallback only if Option (b)'s null control is falsified on the approved launch template.

---

## 3. Ratified Design (`B = 8`, `reps_per_block = 5`)

**Ratified design: Option (b) — Cell-major interleaving with `B = 8` blocks × `reps_per_block = 5` (`n = 40` replicates per arm/cell, `1,200` replicate measurements, `2.0×` v1 measured ops, seeds `100..139`) on the approved `c7a.4xlarge` launch template.**

### 3.1 Deterministic Arm-Order Schedule (`scripts/prereg_bounds.py::aof_ablation_v2_arm_order`)

With `B = 8` blocks and `5` arms (`V2_ARMS = ("main", "main_null", "arm_a", "arm_b", "arm_c")`), exact equal position counts per cell are impossible because `8 mod 5 = 3`. Instead, the schedule uses an explicit two-tier cyclic rule indexed by `(block, cell_idx)` (`block in 0..7`, `cell_idx in 0..5`):

- **Blocks `0..4`:** cyclic shifts of stride-2 base `(0, 2, 4, 1, 3)` with `shift = (block + cell_idx) % 5`: `order[i] = V2_ARMS[base[(i + shift) % 5]]` (each arm hits every position once).
- **Blocks `5..7`:** cyclic shifts of stride-1 base `(0, 1, 2, 3, 4)` with `shift = ((block - 5) + cell_idx) % 5` (each arm hits 3 distinct positions once more).
- **Per-cell position counts (`8` blocks over `5` positions):** In every cell, every arm appears in each of the 5 positions either `1` or `2` times (sorted count vector `[1, 1, 2, 2, 2]` for all 5 arms — minimum possible imbalance `1`).
- **Overall position counts (`48` `(block, cell)` slots):** Every arm appears in each of the 5 positions `9` or `10` times (`main`: `[10, 9, 9, 10, 10]`, `main_null`: `[10, 10, 9, 9, 10]`, `arm_a`: `[10, 10, 10, 9, 9]`, `arm_b`: `[9, 10, 10, 10, 9]`, `arm_c`: `[9, 9, 10, 10, 10]`).
- **`main` / `main_null` adjacency gap & direction distribution:** Across the `48` `(block, cell)` slots, `|pos(main_null) - pos(main)|` has counts **`{1: 14, 2: 18, 3: 12, 4: 4}`** — identical to `|pos(arm_c) - pos(main)|` (`{1: 14, 2: 18, 3: 12, 4: 4}`), so the null control is not artificially tighter than the primary treatment comparison. `main` precedes `main_null` in `26/48` slots and `main_null` precedes `main` in `22/48` slots.
- **Storage isolation:** Fresh server process and fresh empty AOF file on the XFS block device per `(block, cell, arm)` run, deleted immediately after recording `aof_bytes` (same as v1).

### 3.2 Replicate-Noise Floor & `reps_per_block` Tradeoff (`r = 3` vs `r = 5` at `B = 8`)

With `reps_per_block = r`, the delta-method paired block-ratio SD floor from within-block replicate noise alone is `replicate_noise_ratio_sd(cv, r) = cv * sqrt(2 / r)`, and the orthogonal inter-arm drift SD headroom remaining under the `0.020` working assumption is `residual_drift_headroom_sd(0.020, floor) = sqrt(max(0, 0.020^2 - floor^2))`. Computed strictly from the v1 null-control (`main`, `main_null` only) median within-block CVs:

| Cell | V1 Null Median CV | `r = 3` Floor SD | `r = 3` Drift Headroom (`0.020`) | `r = 3` Null-Inv @ Floor | `r = 5` Floor SD | `r = 5` Drift Headroom (`0.020`) | `r = 5` Null-Inv @ Floor |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `0.020747` | `0.016940` | `0.010632` | `0.000400` | `0.013122` | `0.015094` | `0.000000` |
| `rw50_p16_no` | `0.006020` | `0.004915` | `0.019387` | `0.000000` | `0.003807` | `0.019634` | `0.000000` |
| `rw50_p1_everysec` | `0.013253` | `0.010821` | `0.016820` | `0.000000` | `0.008382` | `0.018159` | `0.000000` |
| `rw50_p1_no` | `0.010482` | `0.008558` | `0.018076` | `0.000000` | `0.006629` | `0.018869` | `0.000000` |
| `rw50_mix16_p16_everysec` | `0.015420` | `0.012590` | `0.015540` | `0.000000` | `0.009752` | `0.017461` | `0.000000` |
| `evict_p16_everysec` | `0.007803` | `0.006371` | `0.018958` | `0.000000` | `0.004935` | `0.019382` | `0.000000` |

- **Shared `B = 8` null-invalidation rates (`sim_null_invalid_rate(..., n_blocks=8, half_band=0.04, trials=40000, seed=42)`):** `0.004600` (`0.460%`) at `sd = 0.020` and `0.059200` (`5.920%`) at `sd = 0.025`.
- **Run size relative to v1 (`600` replicate measurements, `120` cell-arm runs; ops/rep unchanged from v1):**
  - `r = 3`: `8 × 6 × 5 × 3 = 720` replicate measurements (`240` cell-arm runs, `n = 24` per arm/cell, **`1.2×`** v1 measured ops).
  - `r = 5`: `8 × 6 × 5 × 5 = 1,200` replicate measurements (`240` cell-arm runs, `n = 40` per arm/cell, **`2.0×`** v1 measured ops).
- **Ratified choice (`r = 5`):** `reps_per_block = 5` (`B = 8 × 5`, `2.0×` v1) was ratified on `2026-12-03`. On the governing cell `rw50_p16_everysec`, `r = 3` already consumes `71.7%` of the `0.020^2` variance budget from replicate noise alone, leaving only `0.010632` SD headroom for residual inter-arm drift; `r = 5` widens drift headroom by `+42%` to `0.015094` and yields `0.000000` false-invalidation rate at the floor across all 6 cells.

### 3.3 Seeds, Pinned Arms, Discard Policy & Falsifier

- **Fresh, disjoint seeds:** V1 used `--seed-offset (b * 5)` for `b = 0..3` (seeds `0..19`). V2 uses **`--seed-offset (100 + b * 5)`** for `b = 0..7` (seeds **`100..139`**), completely disjoint from v1.
- **Same pinned arms & shared client:** Exact same pinned commit SHAs as v1 (`client` `8beaa165018716ca15106654d5fe3cebed58bac0`, `main` and `main_null` `6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb`, `arm_a` `8cb03b50a5fca27950d24df04f5a3d22ed4fd826`, `arm_b` `56a0efafe26527c8d3dd295ee43740b1ef5af042`, `arm_c` `3371adc7fdf69e0b545831e91f56043c974a883f`), built `--release --locked` on the same host with pairwise-distinct server SHA-256 verified (`main == main_null`).
- **Same discard & fail-closed policy:** Same host-contamination thresholds as v1 (`free_gib < 20` or any foreign user process `> 50%` of one core; `max 2` block discards, `3rd` aborts `UNRUN`), plus the same fail-closed checks on missing files, `error_replies != 0`, empty AOF, and checksum mismatch on the `5/6` comparable cells (`rw50_mix16_p16_everysec` remains `NOT_COMPARABLE` with `error_replies == 0` enforced).
- **Falsifier (what invalidates Option (b)):** On any cell, if the 8-block paired-`t` 95% CI of `main_null / main` exits `[0.96, 1.04]`, that cell is marked `INVALID_NULL`. If **either governing cell (`rw50_p16_everysec` or `rw50_mix16_p16_everysec`) is `INVALID_NULL`**, OR if **`>= 2` of the 6 cells are `INVALID_NULL`**, the campaign resolves to **`Case 0 (UNRUN)`**, falsifying the assumption that cell-major pairing on the shared `c7a.4xlarge` host controls inter-arm variance within `±4%`. In that event, no rerun occurs without owner approval, and the next escalation path is Option (c) (dedicated host, subject to separate AWS approval).

---

## 4. Decision Thresholds & Null Band (Unchanged From V1)

All v1 thresholds, the null equivalence band, and the 6-predicate / 729-state decision truth table (`scripts/prereg_bounds.py::decide_aof_ablation`) remain **unchanged**:

- `C_rw`: `arm_c / main` on `rw50_p16_everysec` vs `0.90`
- `C_mix`: `arm_c / main` on `rw50_mix16_p16_everysec` vs `0.85`
- `A_rw`: `arm_a / main` on `rw50_p16_everysec` vs `0.90`
- `A_mix`: `arm_a / main` on `rw50_mix16_p16_everysec` vs `0.85`
- `D_rw`: paired block diff `(arm_a - arm_c) / main` on `rw50_p16_everysec` vs `+0.10`
- `D_mix`: paired block diff `(arm_a - arm_c) / main` on `rw50_mix16_p16_everysec` vs `+0.10`
- Null equivalence band: `main_null / main` 8-block `t` 95% CI entirely inside `[0.96, 1.04]` (`±4%`).
- **Proposed threshold changes:** None.

---

## 5. Required Runner / Harness Fixes (Deferred to Implementation PR)

This PR does **not** modify `scripts/bench_aof_ablation.sh` or `scripts/analyze_aof_ablation.py`. Before locking and before any EC2 run, a separate implementation PR must:

1. **Fix `"mid"` host-snapshot timing:** In v1, `"mid"` was captured `0.899`–`0.951 s` after `"pre"` while cells spanned `33.487`–`136.116 s` (v1 §5.5). The runner must launch the `"mid"` snapshot during the timed benchmark window (e.g., asynchronously after client startup / mid-cell) and record its offset from `"pre"` so post-run checks can verify mid-window coverage.
2. **Implement cell-major loop nesting and deterministic arm order (`aof_ablation_v2_arm_order`)** (`B = 8`, `reps_per_block = 5`, `seed_base = 100`) with non-locked parameter checks enforcing `status = "SCRATCH"` for any override.
3. **Update the analyzer and tests** to accept `B = 8` (`df = 7`, `t_{0.975, 7} = 2.364624`) and verify fail-closed `UNRUN` on `INVALID_NULL` and missing/mismatched metadata.

---

## 6. Results (2026-12-03, `COMPLETE` — `Case 3`, `PROCEED_D`)

- **Provenance:** `(measured: 16-vCPU AMD EPYC 9R14 / c7a.4xlarge, 30 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, encrypted gp3 3000 IOPS / 125 MiB/s XFS, runner commit f7cbd5d5765d18432164c09f8ca66c834e73e4fb)`
- **Committed artifacts:** [`results/phase4/aof_ablation_v2/`](aof_ablation_v2/) (`726` text files, `908,057` bytes total: `aof_ablation_v2_bench.json`, `campaign_meta.json`, `step1_setup.log`, `dryrun.log`, `console.log`, `raw/`, `logs/`).
- **Harvested raw tarball SHA-256 (not committed):** `7113b2de43f54351180835b5503bb8655bf2994a3460cd2d29eff2f69cd33a26`
- **Outcome:** **`status = COMPLETE`**, **`case_id = 3`**, **`outcome = PROCEED_D`**, `non_locked_params = []`, `invalid_null_cell_count = 0` (`6/6` cells `OK`).
- **Predicates (`8`-block `t` 95% CIs, `df = 7`, `t_{0.975, 7} = 2.364624`):** `c_rw = F`, `c_mix = F`, `a_rw = P`, `a_mix = P`, `d_rw = P`, `d_mix = P`.
- **Emitted reason:** `reply-path write(2) headroom >=+0.10 on a target-clearing workload with neither workload's no-op ceiling clearly below target`

### 6.1 Null Controls (`main_null / main`, 8-Block `t` 95% CI vs `[0.96, 1.04]`)

Every cell cleared the `[0.96, 1.04]` equivalence band (`6/6` `OK`, values from `aof_ablation_v2_bench.json`):

| Cell | Status | Point | 8-Block `t` 95% CI | Block SD (`ddof=1`) |
| :--- | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `OK` | `1.005985` | `[0.995987, 1.015984]` | `0.011960` |
| `rw50_p16_no` | `OK` | `1.001512` | `[0.992251, 1.010774]` | `0.011078` |
| `rw50_p1_everysec` | `OK` | `0.998122` | `[0.991466, 1.004779]` | `0.007962` |
| `rw50_p1_no` | `OK` | `1.000743` | `[0.996434, 1.005051]` | `0.005153` |
| `rw50_mix16_p16_everysec` | `OK` | `1.005306` | `[0.991050, 1.019562]` | `0.017052` |
| `evict_p16_everysec` | `OK` | `1.001509` | `[0.994966, 1.008052]` | `0.007827` |

Cell-major interleaving with `B = 8` blocks (`5` replicates/block) reduced observed null-ratio block SD from `0.048446`–`0.086298` (v1) to `0.005153`–`0.017052` (v2).

### 6.2 Arm Ratios Across All Six Cells (8-Block `t` 95% CIs)

Governing cells (`rw50_p16_everysec`, `rw50_mix16_p16_everysec`) and secondary cells (`rw50_p16_no`, `rw50_p1_everysec`, `rw50_p1_no`, `evict_p16_everysec`):

| Cell | `arm_a / main` (95% CI) | `arm_b / main` (95% CI) | `arm_c / main` (95% CI) | `(arm_a - arm_c) / main` (95% CI) |
| :--- | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `0.978042` `[0.967685, 0.988399]` | `0.774487` `[0.763256, 0.785719]` | `0.778667` `[0.767351, 0.789983]` | `0.199375` `[0.194156, 0.204595]` |
| `rw50_p16_no` | `0.974311` `[0.969487, 0.979134]` | `0.768153` `[0.762245, 0.774062]` | `0.768474` `[0.762943, 0.774006]` | `0.205836` `[0.201168, 0.210505]` |
| `rw50_p1_everysec` | `0.988989` `[0.982489, 0.995488]` | `0.909519` `[0.903327, 0.915712]` | `0.911674` `[0.904247, 0.919101]` | `0.077315` `[0.068213, 0.086416]` |
| `rw50_p1_no` | `0.999199` `[0.990905, 1.007494]` | `0.910458` `[0.901491, 0.919425]` | `0.909885` `[0.904132, 0.915638]` | `0.089314` `[0.084124, 0.094504]` |
| `rw50_mix16_p16_everysec` | `0.966392` `[0.957047, 0.975736]` | `0.692869` `[0.684342, 0.701396]` | `0.700080` `[0.689326, 0.710834]` | `0.266311` `[0.257299, 0.275324]` |
| `evict_p16_everysec` | `1.000126` `[0.987781, 1.012472]` | `0.940981` `[0.930985, 0.950978]` | `0.938499` `[0.926247, 0.950751]` | `0.061627` `[0.054878, 0.068376]` |

- **`everysec` `fdatasync`-offload confound disclosure:** On `everysec` cells, `main` executes `apply_fsync_policy` inline on the reply path whereas `arm_a`, `arm_b`, and `arm_c` offload `everysec` `fdatasync` to the `1 s` background tick, so each `arm_* / main` ratio on `everysec` cells includes both the reply-path change and the `fdatasync`-offload change. The governing difference `(arm_a - arm_c) / main` cancels that offload identically (both arms share the background `fdatasync` tick), and the `appendfsync no` cells (`rw50_p16_no`, `rw50_p1_no`) perform no `fdatasync` at all; on `rw50_p16_no`, `(arm_a - arm_c) / main` is `0.205836` `[0.201168, 0.210505]`, consistent with `rw50_p16_everysec` (`0.199375` `[0.194156, 0.204595]`).

### 6.3 Mean Throughput, Batch p99 Latency, and AOF Checksums

| Cell | Checksum | `main` QPS (p99 us) | `main_null` QPS (p99 us) | `arm_a` QPS (p99 us) | `arm_b` QPS (p99 us) | `arm_c` QPS (p99 us) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `EXACT_MATCH` | `1,009,653.7` (`692.7`) | `1,015,569.4` (`694.5`) | `987,348.2` (`711.2`) | `781,828.2` (`897.5`) | `786,044.3` (`891.6`) |
| `rw50_p16_no` | `EXACT_MATCH` | `1,054,406.6` (`692.6`) | `1,055,954.7` (`691.8`) | `1,027,291.7` (`707.7`) | `809,905.5` (`889.6`) | `810,258.2` (`890.4`) |
| `rw50_p1_everysec` | `EXACT_MATCH` | `607,572.4` (`98.5`) | `606,421.5` (`98.5`) | `600,862.8` (`99.7`) | `552,585.4` (`102.9`) | `553,898.5` (`102.1`) |
| `rw50_p1_no` | `EXACT_MATCH` | `621,090.7` (`95.9`) | `621,520.6` (`95.8`) | `620,545.4` (`96.4`) | `565,413.1` (`102.1`) | `565,076.8` (`102.1`) |
| `rw50_mix16_p16_everysec` | `NOT_COMPARABLE` | `2,306,043.9` (`361.9`) | `2,317,899.1` (`361.2`) | `2,228,279.8` (`369.2`) | `1,597,472.9` (`482.7`) | `1,614,022.4` (`481.2`) |
| `evict_p16_everysec` | `EXACT_MATCH` | `116,241.0` (`8,994.3`) | `116,406.5` (`9,061.3`) | `116,238.3` (`9,119.8`) | `109,364.6` (`9,486.9`) | `109,071.9` (`9,426.1`) |

### 6.4 Mechanical Checks

- **Hardware class (`campaign_meta.json`, `step1_setup.log`):** `AMD EPYC 9R14`, `16` logical CPUs (`c7a.4xlarge`), `30 GiB` RAM, `Linux 6.18.62-127.181.amzn2023.x86_64`, `encrypted gp3, 3000 IOPS, 125 MiB/s` XFS (`/dev/nvme0n1p1`, `80G` volume, `78G` free at setup).
- **Client & AOF integrity:** `240/240` client result files present, `0` `error_replies` across all cells; AOF checksums `EXACT_MATCH` on all `5/5` comparable cells (`NOT_COMPARABLE` on `rw50_mix16_p16_everysec` as pre-registered); pairwise-distinct server binary SHA-256 across `main`, `arm_a`, `arm_b`, `arm_c` (`main == main_null`).
- **Discards & host snapshots:** `0/2` dirty-block discards; `720/720` clean host snapshots (`0` dirty, `max_loadavg_1m = 33.88`, `max_foreign_cpu_pct = 5.0%`, `min_free_gib = 69`).
- **Mid-window snapshot timing (`mid_snapshot_timing.ok = true`):** `240/240` runs verified with `0` violations (`mid_offset_s` `15.418`–`15.484 s` vs `>= 15.0 s` required, `min_post_margin_s = 18.931 s` vs `>= 1.0 s` required, `cell_span_s` `34.382`–`113.322 s`, `client_alive = true` on `240/240`, descriptive `mid_fraction` `0.1361`–`0.4494`).
