# Pre-Registration: Routed-Client Zipfian Control & 10M Memory Scaling Sweep

**Status:** LOCKED prior to timed execution (`AGENTS.md` §8.7, §8.8)  
**Scope:** Follows up on two methodological findings from the v3 comparative benchmark (`68ad966`) without altering its locked pre-registration or `G2 FAIL` verdict:

1. **Memory scaling to `1e7` (`AGENTS.md §8.10`):** Separate fixed process baseline from marginal per-key memory (`ΔRSS / ΔN`) across `N in {50_000, 200_000, 500_000, 1_000_000, 5_000_000, 10_000_000}` (`64 B` values) for `expanse-kv`, 8-shard `Valkey 8`, and 8-core `Dragonfly` (pinned container digests identical to `fair_comparative_prereg.md`).
2. **Routed-client Zipfian control:** Determine whether `Valkey 8`'s `8.467 Mops/s` `[8.370, 8.591]` routed Zipfian throughput was bottlenecked by the 4-producer bounded-channel routed client or by Valkey's single-core hot shard (`17.8%` share), by driving `expanse-kv` through the **exact same 8-port routed client** (`16379` repeated 8 times, 32 sockets, `P=16`, bounded channels, end-to-end batch latency including channel wait).

---

## Experimental Protocol

- **CPU isolation:** 8 physical server cores (`0-7`, CCD 0) vs 8 physical client cores (`8-15,24-31`, CCD 1), exclusive `/run/expanse-bench/expanse-bench.flock`, clean committed `main` HEAD, `loadavg[0] < nproc / 2`, `>= 20 GiB` free disk, and per-arm instantaneous delta CPU (`top -bn2 -d 0.2`) + `cpu0` frequency snapshots.
- **Zipfian control arms (`n = 20`, 4 interleaved blocks × 5 reps):**
  - `expanse_direct`: `expanse-kv` with direct 32-socket `P=16` client.
  - `expanse_routed`: `expanse-kv` with the identical 4-group × 8-socket `P=16` bounded-channel routed client (`16379` repeated 8 times).
  - `valkey_routed`: 8-shard `Valkey 8` with the identical 4-group × 8-socket `P=16` bounded-channel routed client (`17000..17007`).
- **Intervals:** Report both per-replicate BCa 95% CIs (`n = 20`, 2,000 resamples) and 4-block `t`-intervals (`df = 3`).

---

## Diagnostic Criteria & Falsifiers

- **Client-overhead check (`expanse_routed / expanse_direct`):** If the 4-block `t` 95% CI stays below `0.90x` (unmeasured target), the bounded-channel routed client itself imposes measurable client-side overhead; if `>= 0.90x` (unmeasured target), client overhead is minor and `expanse_routed / valkey_routed` directly measures the server-side hot-shard gap.
- **Apples-to-apples routed comparison (`expanse_routed / valkey_routed`):** Reported with both BCa 95% CI and 4-block `t` 95% CI, plus end-to-end batch `p50`/`p99` including channel wait so latency is directly comparable across routed arms.
- **Memory scaling (`1M -> 10M` marginal `B/key`):** Report each arm's marginal `B/key` alongside total `B/key` at `N = 10,000,000` without extrapolating small-`N` baseline advantages as scaling wins.
