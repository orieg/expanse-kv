# Pre-Registration: `#84` AOF Page-Cache Flush Ablation vs `main` (`6ccbb2a`)

**Status:** `LOCKED` prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Novelty tier:** `Engineering` (ablation isolating the reply-path `write(2)`, Option B reader-flush, and `target = max(max_seq, buffered)` cost components of per-batch page-cache flushing against current `main`).  
**Owner ratification (`AGENTS.md` §5):** Decision thresholds (`0.90` `rw50_p16_everysec`, `0.85` `rw50_mix16_p16_everysec`, `+0.10` paired `(a) - (c)` headroom, `±4%` per-cell null equivalence band, and requiring neither workload's reply-path no-op ceiling to be clearly below target before proceeding to redesign D) were explicitly ratified by owner decision prior to lock.  
**Step 0 bounds & decision model:** [`scripts/prereg_bounds.py`](../../scripts/prereg_bounds.py) + pinned tests [`scripts/test_prereg_bounds.py`](../../scripts/test_prereg_bounds.py) (`9/9` passing, including exhaustive 729-state `{P, F, I}^6` enumeration and Case 0 `UNRUN`/`INVALID_NULL` short-circuits).

---

## 1. Pinned Arms & Shared Client Binary

All server arms are built `--release --locked` on the same host outside the timed window (one arm at a time with `CARGO_TARGET_DIR` deleted immediately after copying the binary; pairwise-distinct server SHA-256 verified across `main`, `arm_a`, `arm_b`, `arm_c`; `main_null` reuses the exact `main` binary). Every server arm is based on `main` `6ccbb2a` so PR `#105` Option D and PR `#118` (`fsync=no` 1 s tick) are present in every arm:

| Role | Arm ID | Pinned Commit SHA | Branch | Description |
| :--- | :--- | :--- | :--- | :--- |
| Shared client | `client` | `8beaa165018716ca15106654d5fe3cebed58bac0` | `main` (PR `#109`) | `fair_comparative_bench` (reused identically across every arm and cell) |
| Server baseline | `main` | `6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb` | `main` | Current `main` (includes PR `#105` Option D + PR `#118` `fsync=no` tick) |
| Null control | `main_null` | `6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb` | `main` | Identical `main` binary run as an independent interleaved arm |
| Reply-path no-op upper bound (**UNSHIPPABLE**) | `arm_a` | `8cb03b50a5fca27950d24df04f5a3d22ed4fd826` | `exp/aof-ablation-arm-a-unshippable` | `arm_c` with ONLY the reply-path `write(2)` call in `flush_aof_up_to` skipped; keeps `aof_mutex` lock, `flushed_seq` update, `finalize_batch_aof` + `record_pending_aof`, and `#118` tick / `EverySec` / rewrite / shutdown intact. Prints `UNSHIPPABLE` banner; never merged. |
| Minus Option B | `arm_b` | `56a0efafe26527c8d3dd295ee43740b1ef5af042` | `exp/aof-ablation-arm-b` | `c9fb0fd` rebased onto `6ccbb2a` minus Option B read-only flush; keeps `target = max(max_seq, buffered)` and `#118` `dirty`-preserving `flush_buffered_to_page_cache()` (with `#118` `No` tick advancing `flushed_seq`). |
| Minus Option B + `target = max_seq` | `arm_c` | `3371adc7fdf69e0b545831e91f56043c974a883f` | `exp/aof-ablation-arm-c` | `arm_b` with writer flush target changed to `max_seq` only (no chasing other connections' newer `buffered_seq`). |

- **Scope of `arm_a` upper bound & `everysec` confound disclosure:**
  - `arm_a` is an **unshippable upper bound on removing the reply-path `write(2)` only** (it violates `SIGKILL` durability and removes reply-path `write(2)` cost both under `aof_mutex` and in the kernel/filesystem). It is **not** an upper bound on every mechanism of a buffer-swap redesign D (which would also replace `BufWriter` under `aof_mutex` with `Vec<u8>`, move the 256 KiB `BufWriter` auto-flush `write(2)` at `crates/expanse-kv-persist/src/aof.rs:158` out of `aof_mutex`, and restructure coalescing).
  - **`everysec` inline-`fdatasync` confound (`main` vs `arm_a`/`arm_b`/`arm_c`):** On `main` (`6ccbb2a`), worker threads execute `apply_fsync_policy` inline under `everysec` (`crates/expanse-kv-persist/src/aof.rs:218-231`, flushing and calling `fdatasync` every `4,096` commands once `1 s` has elapsed), whereas `arm_a`, `arm_b`, and `arm_c` (derived from `c9fb0fd`) offload all `everysec` `fdatasync` calls to the `1 s` background tick. Consequently, `arm_*/main` ratios on `everysec` cells include **both** the reply-path flush change and the `everysec` `fdatasync` offload, so `arm_a / main` is **not** solely "reply-path `write(2)` removed". The paired difference `(arm_a - arm_c) / main` cancels this confound because `arm_a` and `arm_c` share the exact same background-tick `everysec` implementation, and the `fsync=no` cells (`rw50_p16_no`, `rw50_p1_no`) have no `fdatasync` at all.
  - **Inherited doc comments on experiment branches:** `arm_b` (`56a0efa`) and `arm_c` (`3371adc`) retain inherited `c9fb0fd` source doc comments referencing Option B read-only flush and `max(max_seq, buffered)` even though Option B is removed in both branches and `arm_c` sets `target = max_seq`. These are unmerged experiment branches only.
- **Pre-benchmark correctness gate (untimed, already verified locally):** `arm_b` and `arm_c` passed `sigkill_zero_acked_write_loss_under_everysec_and_no` and `tcp_aof_no_idle_tick_survives_sigkill` (`RUN`); `arm_a` passed `tcp_aof_no_idle_tick_survives_sigkill` (`RUN`, confirming `#118` tick remains active) and is excluded from immediate-`SIGKILL` durability checks because it is a non-durable no-op upper bound.

---

## 2. Host Hardware Class, Isolation & Cell Matrix

- **Host hardware class:** 16-physical-core 4th-Gen AMD EPYC (Zen 4, SMT off, 16 logical CPUs), 30–32 GiB RAM, Amazon Linux 2023 (`x86_64`), XFS on encrypted `gp3` EBS volume (`3,000 IOPS`, `125 MiB/s` baseline).
- **CPU isolation:** Server pinned to physical cores `0-7`; client pinned to physical cores `8-15`.
- **Storage isolation:** Fresh server process and fresh empty AOF file on the real XFS block device (never `tmpfs`) per `(block, arm, cell)`, deleted immediately after recording `aof_bytes`.
- **Blocks & seeds:** `B = 4` interleaved arm-order blocks × `5` replicates (`n = 20` per arm/cell), with identical `--seed-offset (b * 5)` across arms within block `b`. The 4-block arm schedule uses a dispersed order where all 16 adjacent arm-to-arm transitions are unique (`block_0`: `main main_null arm_a arm_b arm_c`; `block_1`: `arm_c arm_a main_null arm_b main`; `block_2`: `arm_b arm_a main arm_c main_null`; `block_3`: `arm_b main_null arm_c main arm_a` — free of repeated adjacency, with an unavoidable `4 < 5` position-balance residual across 5 arms in 4 locked blocks). Non-locked runner parameters (`--blocks != 4`, `--reps-per-block != 5`, or altered ops/key-count/maxmemory) force report `status = "SCRATCH"` and suppress any canonical Case 1–5 verdict.
- **Cells (`6` total, `N = 50,000`, `64 B` values, `32` conns; all `everysec` cells sized for `>= 5 s` per replicate):**

| Cell | `maxmemory` | AOF `fsync` | `P` | Ops / rep | Notes |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `rw50_p16_everysec` | `0` | `everysec` | `16` | `7,500,000` | Primary governing cell (`rw50`) |
| `rw50_p16_no` | `0` | `no` | `16` | `7,500,000` | Secondary guardrail |
| `rw50_p1_everysec` | `0` | `everysec` | `1` | `3,500,000` | Secondary guardrail |
| `rw50_p1_no` | `0` | `no` | `1` | `3,500,000` | Secondary guardrail |
| `rw50_mix16_p16_everysec` | `0` | `everysec` | `16` | `30,000,000` | Primary governing cell (`mix`; `--reader-conns 16`, `stop_on_first_finish`, `NOT_COMPARABLE` checksum) |
| `evict_p16_everysec` | `4,194,304` (`allkeys-lru`) | `everysec` | `16` | `900,000` | Secondary guardrail (interaction with `#105` Option D) |

---

## 3. Statistical Inference, Null Control, Discard & Fail-Closed Policy

- **Primary inference:** Conservative **4-block paired `t` 95% interval (`df = 3`, `t_{0.975, 3} = 3.182446`)** computed by `scripts/prereg_bounds.py::block_t_ci95` and `paired_diff_ci95`. Per-replicate BCa 95% intervals (`2,000` resamples over `n = 20`) are reported descriptively (noted as correlated within blocks).
- **MDE derivation (central-`t` approximation, `scripts/prereg_bounds.py::mde_paired_t_central`):** Using committed `results/phase4/pr105_optd_combo_bench.json` block `sd` (`0.0088` on `rw50_p16_everysec`, `0.0081` on `rw50_mix16_p16_everysec`, `0.0064` on `rw50_p1_everysec`, `0.0028` on `evict_p16_everysec`), `B = 4` yields 80%-power MDEs of `0.0182`, `0.0169`, `0.0133`, and `0.0057`, and `0.0259` for the paired difference `(a) - (c)` under the independence assumption ($\sqrt{2} \times 0.0088$). If observed block `sd` is larger, CIs widen and straddling comparisons resolve to `INTERMEDIATE`.
- **Null equivalence control (`main_null / main`):** On each cell, `main_null / main` 4-block `t` 95% CI must lie **entirely inside `[0.96, 1.04]`** (`±4%`, `< 0.5×` the smallest actionable `+0.10` threshold; simulated true-null false-invalidation rate `0.055%` at `sd = 0.0088` and `0.3325%` at `sd = 0.0099`, `seed = 42`, `40,000` draws; null's own `sd` is unmeasured). A cell whose null CI exits `[0.96, 1.04]` is marked `INVALID_NULL`; `>= 2` `INVALID_NULL` cells invalidate the campaign (`Case 0 -> UNRUN`). **An `INVALID_NULL` campaign is never rerun without explicit owner approval.**
- **Host load & discard rule (`AGENTS.md` §8.11):** Snapshot `loadavg[0]`, `cpu0` frequency, free disk, and delta-CPU `foreign_top` before each arm, mid-cell, and after each arm. Discard a block iff free disk `< 20 GiB` or any foreign user process exceeds `50%` of one core (`max 2` discards; `3rd` aborts `UNRUN`).
- **Fail-closed (`AGENTS.md` §8.1, §8.9):** Missing arm JSON, non-zero `error_replies`, unparsed JSON, empty AOF, checksum mismatch on any comparable cell (`5/6` cells; `rw50_mix16_p16_everysec` is `NOT_COMPARABLE` with `error_replies == 0` enforced), or early abort writes `UNRUN` and exits non-zero.

---

## 4. Locked Decision Truth Table (`scripts/prereg_bounds.py::decide_aof_ablation`)

All 6 predicates are classified strictly on unrounded 4-block `t` 95% bounds (`P`: `ci_lo >= T`, `F`: `ci_hi < T`, `I`: straddles `T`):
- `C_rw`: `arm_c / main` on `rw50_p16_everysec` vs `0.90`
- `C_mix`: `arm_c / main` on `rw50_mix16_p16_everysec` vs `0.85`
- `A_rw`: `arm_a / main` on `rw50_p16_everysec` vs `0.90`
- `A_mix`: `arm_a / main` on `rw50_mix16_p16_everysec` vs `0.85`
- `D_rw`: paired block diff `(arm_a - arm_c) / main` on `rw50_p16_everysec` vs `+0.10`
- `D_mix`: paired block diff `(arm_a - arm_c) / main` on `rw50_mix16_p16_everysec` vs `+0.10`

| Case | Condition | Outcome | Partition Count (of 729 valid states) |
| :---: | :--- | :--- | :---: |
| **0** | `rw_status != OK` **OR** `mix_status != OK` **OR** `invalid_null_cell_count >= 2` | **`UNRUN`** | *(short-circuit)* |
| **1** | `C_rw == P` **AND** `C_mix == P` | **`CANDIDATE_PR_ARM_C`** *(gated on secondary cells & p99 review)* | `81` |
| **2** | Not Case 1, **AND** `A_rw == F` **AND** `A_mix == F` | **`STOP_D`** *(reply-path `write(2)` is not dominant; D's other changes unmeasured)* | `72` |
| **3** | Not Cases 1–2, **AND** `A_rw != F` **AND** `A_mix != F` **AND** (`(D_rw == P AND (A_rw == P OR C_rw == P))` **OR** `(D_mix == P AND (A_mix == P OR C_mix == P))`) | **`PROCEED_D`** | `108` |
| **4** | Not Cases 1–3, **AND** `D_rw == F` **AND** `D_mix == F` | **`STOP_D`** *(reply-path `write(2)` is `< 10` pp on both workloads; D's other changes unmeasured)* | `64` |
| **5** | All remaining states (indeterminate `I` or single-workload no-op ceiling failure `F`) | **`INTERMEDIATE`** *(escalate to owner; no post-hoc edits or auto-rerun)* | `404` |

---

## 5. Results (2026-12-02, `UNRUN` — `Case 0`)

- **Provenance:** `(measured: 16-vCPU AMD EPYC 9R14 / c7a.4xlarge, 30 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, encrypted gp3 3000 IOPS / 125 MiB/s XFS, runner commit af78014c2cfadd56edbb827c8e07889a8caa7d80)`
- **Committed artifacts:** [`results/phase4/aof_ablation/`](aof_ablation/) (`395` text files, `470,428` bytes total: `aof_ablation_bench.json`, `campaign_meta.json`, `step1_setup.log`, `console.log`, `raw/`, `discarded/`, `logs/`).
- **Harvested raw tarball SHA-256 (not committed):** `bad51be7e12a66f016e49ec99a8f2bebc4d6031554ef3c04c41b2ac8cc39a477`
- **Outcome:** **`status = UNRUN`**, **`case_id = 0`**, `non_locked_params = []`, `invalid_null_cell_count = 6` (`INVALID_NULL` on `6/6` cells).
- **Emitted reason:** `governing cell or null control invalid (rw=INVALID_NULL, mix=INVALID_NULL, invalid_null_cells=6)`
- **No-rerun policy:** Per §3, an `INVALID_NULL` campaign is never rerun without explicit owner approval.

### 5.1 Null Controls (`main_null / main`, 4-Block `t` 95% CI vs `[0.96, 1.04]`)

Every cell exited the `[0.96, 1.04]` equivalence band (`6/6` `INVALID_NULL`, unrounded values as emitted by `aof_ablation_bench.json`):

| Cell | Status | Point | 4-Block `t` 95% CI (unrounded) | Block SD (`ddof=1`) | Block 0 | Block 1 | Block 2 | Block 3 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `INVALID_NULL` | `1.024858022790251` | `[0.947769471101444, 1.101946574479058]` | `0.04844609730621757` | `1.024705` | `0.989057` | `1.093397` | `0.992273` |
| `rw50_p16_no` | `INVALID_NULL` | `1.0224890256101964` | `[0.9099874543291765, 1.1349905968912162]` | `0.07070131621339074` | `0.997243` | `0.974793` | `1.127602` | `0.990317` |
| `rw50_p1_everysec` | `INVALID_NULL` | `1.0305842919599644` | `[0.8932650603749914, 1.1679035235449373]` | `0.08629790947734924` | `0.994534` | `0.960896` | `1.156239` | `1.010669` |
| `rw50_p1_no` | `INVALID_NULL` | `1.00842122633844` | `[0.8878731132437069, 1.1289693394331732]` | `0.07575814422670395` | `0.990017` | `0.939836` | `1.116691` | `0.987141` |
| `rw50_mix16_p16_everysec` | `INVALID_NULL` | `1.013856212034152` | `[0.8944315273859258, 1.1332808966823784]` | `0.07505212857789854` | `0.963285` | `0.944620` | `1.108187` | `1.039332` |
| `evict_p16_everysec` | `INVALID_NULL` | `1.018453167249215` | `[0.8871402046505004, 1.1497661298479296]` | `0.08252328554965857` | `0.997513` | `0.918619` | `1.115798` | `1.041883` |

### 5.2 Block-Level Drift Observation & Arm Order

- **Block 2 drives the null failure across all 6 cells:** In block 2, `main_null / main` ranged from `1.093397` to `1.156239` (`1.09`–`1.16×` `main` in every cell).
- **Block 2 host snapshots were clean:** All `90/90` snapshots logged in block 2 had `clean = true` (`0` dirty snapshots, `max_foreign_cpu_pct = 4.8% < 5%`, `min_free_gib = 69`). This indicates inter-block / within-block host drift rather than recorded foreign-process contamination.
- **`main` throughput drift without `fsync`:** In `rw50_p16_no` (no `fdatasync`), `main` alone moved `+19.59%` across blocks (`999,456.1`, `915,026.5`, `956,748.3`, `1,094,297.7` ops/s across blocks `0`–`3`; comparable ~`19.8%`–`19.9%` spreads occurred in `rw50_p1_everysec` and `rw50_p1_no`).
- **Logged block arm order (`console.log`):**
  - `block_0` (first attempt discarded at `arm_b`, rerun with `seed_offset=0`): `main main_null arm_a arm_b arm_c`
  - `block_1` (`seed_offset=5`): `arm_c arm_a main_null arm_b main`
  - `block_2` (`seed_offset=10`): `arm_b arm_a main arm_c main_null`
  - `block_3` (`seed_offset=15`): `arm_b main_null arm_c main arm_a`
- **No unmeasured causal claim (`AGENTS.md` §8.13):** No microarchitectural, hypervisor, or storage root cause is attributed beyond the observed inter-block drift and clean snapshot log.

### 5.3 Power Note (Computed From Observed Data)

- For `B = 4` blocks (`df = 3`, `t_{0.975, 3} = 3.182446`), a 4-block `t` 95% CI centered at `1.0` fits inside `[0.96, 1.04]` iff `t_{0.975, 3} * s / sqrt(4) <= 0.04`, i.e. **`s <= 0.025138`** (tighter still when the block mean differs from `1.0`).
- Observed null-ratio block SDs across the 6 cells were **`0.048446`–`0.086298`** (median **`0.075405`**), producing 4-block 95% half-widths of **`0.077089`–`0.137319`** (`1.93×`–`3.43×` the `±0.04` band).
- Addressing this variance (e.g., more blocks, dedicated host, or tighter arm pairing) is a design change requiring a new ratified pre-registration, not a rerun of this locked design.

### 5.4 Governing-Cell Ratios — DESCRIPTIVE ONLY (Not Verdicts; Null Control Invalid)

Because all `6/6` cells are `INVALID_NULL`, the campaign resolved to `Case 0 (UNRUN)`. The six governing-cell quantities below are recorded verbatim from `aof_ablation_bench.json` strictly for descriptive completeness and carry no decision status:

| Quantity | Cell | Point (unrounded) | 4-Block `t` 95% CI (unrounded) | Block SD (`ddof=1`) |
| :--- | :--- | :---: | :---: | :---: |
| `arm_c / main` | `rw50_p16_everysec` | `0.7966486226939667` | `[0.7410886999803876, 0.8522085454075459]` | `0.034916487119562786` |
| `arm_c / main` | `rw50_mix16_p16_everysec` | `0.7540664679976352` | `[0.6854515210473557, 0.8226814149479147]` | `0.043120882722419214` |
| `arm_a / main` | `rw50_p16_everysec` | `0.9960572039096035` | `[0.8970454212163606, 1.0950689866028465]` | `0.06222369409899532` |
| `arm_a / main` | `rw50_mix16_p16_everysec` | `0.9665103832302043` | `[0.9616836628406332, 0.9713371036197754]` | `0.003033339718289458` |
| `(arm_a - arm_c) / main` | `rw50_p16_everysec` | `0.19940858121563665` | `[0.15274543434277416, 0.24607172808849914]` | `0.02932533177095941` |
| `(arm_a - arm_c) / main` | `rw50_mix16_p16_everysec` | `0.21244391523256914` | `[0.1435751592486191, 0.28131267121651915]` | `0.043280388341256575` |

### 5.5 Mechanical Checks & Harness Note

- **Hardware class (`campaign_meta.json`, `step1_setup.log`):** `AMD EPYC 9R14`, `16` logical CPUs (`c7a.4xlarge`), `30 GiB` RAM, `Linux 6.18.62-127.181.amzn2023.x86_64`, `encrypted gp3, 3000 IOPS, 125 MiB/s` XFS (`/dev/nvme0n1p1`, `80G` volume, `77G` free at setup).
- **Client & AOF integrity:** `120/120` client result files present, `0` `error_replies` across all cells; AOF checksums `EXACT_MATCH` on all `5/5` comparable cells (`NOT_COMPARABLE` on `rw50_mix16_p16_everysec` as pre-registered); pairwise-distinct server binary SHA-256 across `main`, `arm_a`, `arm_b`, `arm_c` (`main == main_null`).
- **Discards & snapshots:** `1/2` dirty-block discards (`arm_b_b0_rw50_mix16_p16_everysec_pre`, `foreign_cpu=95.2%(dnf)` in block 0, archived under `discarded/`); `450` total host snapshots (`449` clean, `1` dirty from the discarded block 0, `max_loadavg_1m = 28.68`, `min_free_gib = 69`).
- **Harness note (recorded, not modified here):** Across all `120` `(pre, mid, post)` snapshot triplets in `logs/host_snapshots.jsonl`, the `"mid"` snapshot was recorded `0.899`–`0.951 s` (median `0.907 s`) after `"pre"` while the `pre`→`post` cell span was `33.487`–`136.116 s` (median `49.782 s`), so `"mid"` does not sample the middle of a cell run.
