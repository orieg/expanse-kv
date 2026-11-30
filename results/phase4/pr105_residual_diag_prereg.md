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
- **Target cells (`N = 50,000`, `64 B` values, `32` conns):**
  1. `evict_nopressure_p16_everysec` (`maxmemory = 0`, `P = 16`, `fsync = everysec`, `6,000,000` ops)
  2. `evict_p1_everysec` and `evict_p1_no` (`--maxmemory 4194304 --eviction allkeys-lru`, `P = 1`, `750,000` ops)
  3. `evict_p16_everysec` and `evict_p16_no` (`--maxmemory 4194304 --eviction allkeys-lru`, `P = 16`, `900,000` ops)
- **Hardware PMU preflight probe (`UNVERIFIED` on virtualized AMD Zen 4):** Run `perf stat -e cycles,instructions true` once at startup and record `PMU_AVAILABLE=true|false`. Per AWS EC2 Nitro documentation (`UNVERIFIED` on the target instance until probed), virtualized AMD Zen 4 instances typically report `<not supported>` for hardware PMU events; if unavailable, do not infer microarchitectural causes (`AGENTS.md` §8.13).
- **Primary software & in-process instruments (all untimed, fixed op count):**
  1. **Differential `perf record -e task-clock -F 999 -g --call-graph fp`** (uninstrumented `parent` and `p105` built with `RUSTFLAGS="-C force-frame-pointers=yes"`) on `evict_nopressure_p16_everysec` and `evict_p1_everysec`, plus a **`p105` vs `p105` null flamegraph diff** to measure profiler noise floor.
  2. **Untimed `strace -f -c -e futex,write,fdatasync`** on `parent` vs `p105` across `evict_nopressure_p16_everysec` and `evict_p1_everysec`.
  3. **Untimed diagnostic counter runs** (`parent_ctr` vs `p105_ctr`), capturing the `DIAG_117_SUMMARY={...}` stderr JSON emitted on graceful shutdown.

---

## 3. Explicit Hypothesis Falsifiers (`AGENTS.md` §8.13)

Correlation in a profiler is not attribution. Each candidate hypothesis carries an explicit falsifier *(baseline figures `(measured: 16-physical-core 4th-Gen AMD EPYC Zen 4, SMT off, 6a04ccb)`; falsifier cutoffs `(target)`)*:

| Hypothesis | Target Phenomenon | Falsifier |
| :--- | :--- | :--- |
| **H1 (`tx_gate.write()` slow-path fallback)** | Full-cache `P=1`/`P=16` batch p99 jump (`333 -> 3,101 us`, `3,527 -> 8,824 us`) | Falsified if `aof_eviction_slow_path_total == 0` across the entire run, **or** if `diag_slow_path_max_ns` is strictly smaller than the measured `p99` increase (`< 500 us` at `P=1`, `< 1,000 us` at `P=16`). |
| **H2 (`evict_concurrent_step` CAS retry churn)** | Full-cache `P=1`/`P=16` batch p99 jump | Falsified if `diag_evict_cas_retries_total == 0` or `< 1%` of `aof_eviction_concurrent_total` (and if elevated, follow up with per-batch retry telemetry at the `p99` tail). |
| **H3 (`aof_mutex` / `aof_cond` wait contention)** | `evict_nopressure_p16_everysec` `0.898x` (`+11.36%` wall time/op) | Falsified if `(diag_aof_mutex_wait_ns + diag_aof_cond_wait_ns)` delta (`p105_ctr - parent_ctr`) divided by total worker wall time accounts for `< 25%` of the measured `+11.36%` slowdown (`< 2.8%` of baseline wall time). |
| **H4 (per-command CPU overhead in `router.rs`/`engine.rs`)** | `evict_nopressure_p16_everysec` `0.898x` | Falsified if differential `task-clock` flamegraph (`p105` vs `parent`) shows no hot-path function delta exceeding the `p105`-vs-`p105` null diff noise band. |

---

## 4. Runner & Fail-Closed Policy

- **Runner:** [`scripts/diag_pr105_residual.sh`](../../scripts/diag_pr105_residual.sh) (supports `--dry-run` launching nothing).
- **Host load record (`AGENTS.md` §8.11):** Snapshot `loadavg[0]`, `cpu0` frequency, free disk (`>= 20 GiB`), and delta-CPU `foreign_top` before and after each diagnostic run.
- **No threshold:** Verdict is purely diagnostic (`ATTRIBUTED` / `FALSIFIED` per hypothesis `H1–H4`, or `UNRUN` on any harness/tool failure).
