# DRAFT Pre-Registration (v2): `#84` AOF Page-Cache Flush Ablation vs `main` (`6ccbb2a`)

**Status:** `DRAFT` — **not locked, not ratified** (`AGENTS.md` §5, §8.7, §8.8). No benchmark run, runner edit, or AWS launch is authorized by this document until the owner explicitly ratifies the design.  
**Novelty tier:** `Engineering` (ablation isolating the reply-path `write(2)`, Option B reader-flush, and `target = max(max_seq, buffered)` cost components of per-batch page-cache flushing against `main` `6ccbb2a`).  
**Step 0 bounds & design-sizing code:** [`scripts/prereg_bounds.py`](../../scripts/prereg_bounds.py) + reference-pinned tests [`scripts/test_prereg_bounds.py`](../../scripts/test_prereg_bounds.py) (`12/12` passing, including published Abramowitz & Stegun Table 26.7 Student-$t$ quantile pins and a discriminating `t`-vs-`z` boundary test).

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

## 3. Recommended Design (Subject to Owner Ratification)

**Recommendation: Option (b) — Cell-major interleaving with `B = 8` blocks × `3` replicates/block on the approved `c7a.4xlarge` launch template.**

- **Run size:** `8` blocks × `6` cells × `5` arms × `3` replicates = **`720` replicate measurements** (`240` cell-arm server runs; `n = 24` replicates per arm/cell vs v1's `4 × 5 = 20`, i.e. **`1.2×`** v1's measured ops volume). Ops per replicate stay identical to v1 (`7,500,000` `rw50_p16_*`, `3,500,000` `rw50_p1_*`, `30,000,000` `rw50_mix16_p16_everysec`, `900,000` `evict_p16_everysec`) so every `everysec` replicate remains in the same multi-second steady-state regime as v1.
- **Arm-order schedule per `(block, cell)`:** Within each block `b in 0..7`, for each cell in a fixed cell order, run all 5 arms (`main`, `main_null`, `arm_a`, `arm_b`, `arm_c`) back-to-back using a cyclic/balanced permutation rotated by `(b, cell_idx)` so every arm appears in every position across blocks and `main` / `main_null` are never systematically first or last. Fresh server process and fresh empty AOF file on the XFS block device per `(block, cell, arm)` run, deleted immediately after recording `aof_bytes` (same storage isolation as v1).
- **Fresh, disjoint seeds:** V1 used `--seed-offset (b * 5)` for `b = 0..3` (seeds `0..19`). V2 uses **`--seed-offset (100 + b * 3)`** for `b = 0..7` (seeds `100..123`), completely disjoint from v1.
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

This draft PR does **not** modify `scripts/bench_aof_ablation.sh` or `scripts/analyze_aof_ablation.py`. If the owner ratifies this design, a separate implementation PR (before locking and before any EC2 run) must:

1. **Fix `"mid"` host-snapshot timing:** In v1, `"mid"` was captured `0.899`–`0.951 s` after `"pre"` while cells spanned `33.487`–`136.116 s` (v1 §5.5). The runner must launch the `"mid"` snapshot during the timed benchmark window (e.g., asynchronously after client startup / mid-cell) and record its offset from `"pre"` so post-run checks can verify mid-window coverage.
2. **Implement cell-major loop nesting and rotated arm order** (`B = 8`, `reps_per_block = 3`, `seed_base = 100`) with non-locked parameter checks enforcing `status = "SCRATCH"` for any override.
3. **Update the analyzer and tests** to accept `B = 8` (`df = 7`, `t_{0.975, 7} = 2.364624`) and verify fail-closed `UNRUN` on `INVALID_NULL` and missing/mismatched metadata.
