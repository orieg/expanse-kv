# PR `#105` Option D & PR `#105` + `#106` Combined EC2 Speed Campaign

> **Post-run editorial note (added after the run; no new numbers; no independent external review):**
> - **Scope & inference:** This report measures redesigned PR `#105` Option D (`p105 = c448b1c`, merged in PR `#105` after this run) and the unmerged combined branch `feat/pr105-plus-pr106-combo` (`combo = c9fb0fd`, PR `#105` Option D + PR `#106` per-pipeline batch flush) against `base = da86de5` with shared client `8beaa16`. Primary inference is the **4-block paired `t` 95% interval (`df = 3`)**; BCa 95% intervals are descriptive. All raw JSON and host-snapshot artifacts in this directory remain byte-identical to the run archive (`Status: PASS`, `0/2` discards, `0` error replies, `13/13` `EXACT_MATCH` checksums, `NOT_COMPARABLE` on `rw50_mix16_p16_everysec`, all `everysec` windows `>= 5 s` `OK`).
> - **Prediction evaluation rule:** One uniform strict rule is applied across every pre-registered prediction in [`results/phase4/pr105_optd_combo_prereg.md`](pr105_optd_combo_prereg.md) §6: the **unrounded 4-block paired `t` 95% interval** must lie entirely inside the predicted range to be **HELD**; an interval that straddles a boundary is **INTERMEDIATE**; an interval lying entirely outside is **REFUTED**.
> - **Sub-campaign A predictions (`p105 = c448b1c` vs `base = da86de5`):**
>   - Full-cache `evict_steady` (`everysec` and `no`) QPS `~0.70–0.85x`: `evict_p16_no` (`0.724x` `[0.716, 0.731]`) and `evict_p16_everysec` (`0.727x` `[0.719, 0.735]`) **HELD**; `evict_p1_no` (`0.856x` `[0.851, 0.862]`, entirely above `0.85`) **REFUTED (better than predicted)**; `evict_p1_everysec` (`0.855x` `[0.839, 0.871]`, straddles `0.85`) **INTERMEDIATE**. (Compare against earlier unmerged `c06c5eb` full-cache `0.439x–0.533x` in [`results/phase4/pr103_105_106_bench.md`](pr103_105_106_bench.md).)
>   - Full-cache `evict_steady` batch p99 near `base`: **REFUTED** — batch p99 increased at both `P=16` (`3,526.6 -> 8,824.4 us` on `no`, `3,571.5 -> 9,011.9 us` on `everysec`) and `P=1` (`332.8 -> 3,100.9 us` on `no`, `334.0 -> 3,111.7 us` on `everysec`).
>   - `evict_p16_always` and `evict_p1_always` not slower than `0.95x`: **HELD** (`1.184x` `[1.153, 1.214]` and `1.223x` `[1.190, 1.255]`, subject to the `gp3` `3,000 IOPS` cap caveat).
>   - `evict_nopressure_p16_everysec` near `1.00x`: **REFUTED** (`0.898x` `[0.892, 0.905]`, p99 `1,167.5 -> 1,298.6 us`, AOF `128.0` B/`SET` on both; compare `c06c5eb` `0.875x` `[0.866, 0.884]` in [`results/phase4/pr103_105_106_bench.md`](pr103_105_106_bench.md)).
>   - AOF-`off` controls near `1.00x` (no pre-registered tolerance): **REFUTED (strict reading)** — both intervals exclude `1.000` (`evict_p16_off` `0.981x` `[0.977, 0.984]`, `evict_p1_off` `0.986x` `[0.975, 0.997]`; small `1.4–1.9%` delta).
> - **Sub-campaign A & B predictions (`combo = c9fb0fd` vs `base = da86de5` and `p105 = c448b1c`):**
>   - Full-cache `evict_p16` (`everysec` and `no`) `~0.65–0.80x` of `base` and `~0.90–1.00x` of `p105`: **HELD** (`evict_p16_no` `0.674x` `[0.665, 0.682]` of `base` and `0.931x` `[0.913, 0.949]` of `p105`; `evict_p16_everysec` `0.676x` `[0.672, 0.681]` of `base` and `0.930x` `[0.916, 0.945]` of `p105`; p99 `9,254.8 us` / `9,457.3 us`).
>   - `rw50_p16_everysec` and `rw50_p16_no` `>= ~0.75x` of `base`: **REFUTED** (`0.657x` `[0.643, 0.671]` and `0.639x` `[0.632, 0.646]`).
>   - `rw50_p1_everysec` and `rw50_p1_no` `~0.85–0.90x` of `base`: **INTERMEDIATE** on both cells under the strict unrounded rule (`rw50_p1_no` `0.848x` `[0.839, 0.856]`; `rw50_p1_everysec` `0.860x` `[0.850, 0.870]` with unrounded lower bound `0.84957 < 0.85`).
> - **Not-predicted cells (reported explicitly):**
>   - `combo` full-cache `P=1`: `evict_p1_no` `0.686x` `[0.682, 0.690]` of `base` (`0.801x` `[0.796, 0.807]` of `p105`, p99 `5,560.1 us`); `evict_p1_everysec` `0.684x` `[0.670, 0.699]` of `base` (`0.800x` `[0.791, 0.810]` of `p105`, p99 `5,561.2 us`).
>   - `combo` no-pressure control (`evict_nopressure_p16_everysec`): `0.751x` `[0.740, 0.762]` of `base` (`0.836x` `[0.826, 0.846]` of `p105`, p99 `1,532.5 us`).
>   - `combo` mixed readers/writers (`rw50_mix16_p16_everysec`): `0.555x` `[0.542, 0.568]` of `base` (reader `0.554x` `[0.539, 0.569]`, writer `0.556x` `[0.544, 0.568]`, reader p99 `279.4 -> 469.1 us`, overlap `1.000`).
> - **Caveats, host load & unmeasured causes:** `fsync=always` cells may be limited by the `gp3` `3,000 IOPS` baseline cap (not independently measured). All `444` host load snapshots (`148` pre/mid/post) were clean (`0/2` discards, `free_gib` `69–77 GiB`, peak foreign CPU `9.5%`). The causes of the `p105` no-pressure `0.898x` ratio, the full-cache batch p99 increase at `P=1` (`332.8 -> 3,100.9 us`) and `P=16` (`3,526.6 -> 8,824.4 us`), and the `always` `1.184x–1.223x` ratio are not measured; no cause is stated (`AGENTS.md` §8.13).

**Status:** **`PASS`** (discards: `0/2`)  
**Hardware:** AMD EPYC 9R14 (16 logical CPUs, 30 GiB RAM, Linux 6.18.62-127.181.amzn2023.x86_64, xfs, volume: gp3 3000 IOPS 125 MiB/s baseline)  
**CPU Isolation:** Server `0-7`, Client `8-15`  
**Arms:** `client=8beaa16`, `base=da86de5`, `p105=c448b1c`, `combo=c9fb0fd`  
**Pre-registration:** [`results/phase4/pr105_optd_combo_prereg.md`](pr105_optd_combo_prereg.md)  

## Sub-campaign A — Steady Eviction & No-Pressure Control (`base`, `p105`, `combo`)

*(measured: AMD EPYC 9R14 16 logical CPUs, client 8beaa16, base da86de5)*

| Cell | `base` QPS | `p105` QPS | `combo` QPS | `p105/base` 4-block `t` 95% | `combo/base` 4-block `t` 95% | p99 `b/105/c` (`us`) | AOF B/SET `b/105/c` | Min Win (`s`) | Flag | Errors | Checksum |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `evict_p16_off` | `0.253M` | `0.248M` | `0.246M` | `0.981x` `[0.977, 0.984]` | `0.974x` `[0.965, 0.982]` | `2413.2/2471.7/2489.9` | `0.0/0.0/0.0` | `2.95` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_p16_no` | `0.164M` | `0.118M` | `0.110M` | `0.724x` `[0.716, 0.731]` | `0.674x` `[0.665, 0.682]` | `3526.6/8824.4/9254.8` | `128.0/180.9/180.8` | `5.46` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_p16_everysec` | `0.160M` | `0.116M` | `0.108M` | `0.727x` `[0.719, 0.735]` | `0.676x` `[0.672, 0.681]` | `3571.5/9011.9/9457.3` | `128.0/180.9/180.8` | `5.58` | `OK` | `0/0/0` | `EXACT_MATCH` |
| `evict_p16_always` | `0.001M` | `0.001M` | `0.001M` | `1.184x` `[1.153, 1.214]` | `1.163x` `[1.135, 1.191]` | `1000547.6/1272646.1/1305575.2` | `128.0/166.6/166.3` | `21.91` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_p1_off` | `0.196M` | `0.193M` | `0.193M` | `0.986x` `[0.975, 0.997]` | `0.984x` `[0.974, 0.993]` | `279.6/281.6/282.2` | `0.0/0.0/0.0` | `2.53` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_p1_no` | `0.140M` | `0.120M` | `0.096M` | `0.856x` `[0.851, 0.862]` | `0.686x` `[0.682, 0.690]` | `332.8/3100.9/5560.1` | `128.0/182.5/180.5` | `5.34` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_p1_everysec` | `0.137M` | `0.118M` | `0.094M` | `0.855x` `[0.839, 0.871]` | `0.684x` `[0.670, 0.699]` | `334.0/3111.7/5561.2` | `128.0/182.5/180.5` | `5.38` | `OK` | `0/0/0` | `EXACT_MATCH` |
| `evict_p1_always` | `0.001M` | `0.001M` | `0.001M` | `1.223x` `[1.190, 1.255]` | `1.233x` `[1.200, 1.266]` | `75870.9/83431.2/84378.0` | `128.0/167.7/167.8` | `20.88` | `N/A` | `0/0/0` | `EXACT_MATCH` |
| `evict_nopressure_p16_everysec` | `0.510M` | `0.458M` | `0.383M` | `0.898x` `[0.892, 0.905]` | `0.751x` `[0.740, 0.762]` | `1167.5/1298.6/1532.5` | `128.0/128.0/128.0` | `11.60` | `OK` | `0/0/0` | `EXACT_MATCH` |

## Sub-campaign B — `combo` vs `base` AOF `rw50` & Mixed Readers (`maxmemory = 0`)

*(measured: AMD EPYC 9R14 16 logical CPUs, client 8beaa16, base da86de5)*

| Cell | `base` QPS | `combo` QPS | `combo/base` 4-block `t` 95% (primary) | `combo/base` BCa 95% (descriptive) | `base` p99 (`us`) | `combo` p99 (`us`) | Min Win (`s`) | Flag | Errors | Checksum |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `rw50_p16_everysec` | `1.221M` | `0.802M` | `0.657x` `[0.643, 0.671]` | `0.657x` `[0.653, 0.662]` | `540.0` | `837.9` | `5.99` | `OK` | `0/0` | `EXACT_MATCH` |
| `rw50_p16_no` | `1.313M` | `0.839M` | `0.639x` `[0.632, 0.646]` | `0.639x` `[0.637, 0.641]` | `536.2` | `835.6` | `5.67` | `N/A` | `0/0` | `EXACT_MATCH` |
| `rw50_p1_everysec` | `0.629M` | `0.540M` | `0.860x` `[0.850, 0.870]` | `0.860x` `[0.855, 0.865]` | `91.3` | `100.0` | `5.46` | `OK` | `0/0` | `EXACT_MATCH` |
| `rw50_p1_no` | `0.658M` | `0.558M` | `0.848x` `[0.839, 0.856]` | `0.848x` `[0.844, 0.855]` | `86.6` | `99.4` | `5.27` | `N/A` | `0/0` | `EXACT_MATCH` |
| `rw50_mix16_p16_everysec` | `2.854M` | `1.584M` | `0.555x` `[0.542, 0.568]` | `0.555x` `[0.550, 0.560]` | `279.9` | `470.2` | `N/A` | `N/A (stop_on_first_finish)` | `0/0` | `NOT_COMPARABLE` |

### Mixed Reader/Writer Breakdown (`rw50_mix16_p16_everysec`, `--reader-conns 16`)

*(measured: AMD EPYC 9R14 16 logical CPUs, client 8beaa16, base da86de5)*

| Metric | `base` | `combo` | `combo/base` 4-block `t` 95% |
| :--- | :---: | :---: | :---: |
| Reader QPS | `1.434M` | `0.794M` | `0.554x` `[0.539, 0.569]` |
| Writer QPS | `1.420M` | `0.790M` | `0.556x` `[0.544, 0.568]` |
| Reader p99 (`us`) | `279.4` | `469.1` | — |
| Overlap ratio | `1.000` | `1.000` | — |
