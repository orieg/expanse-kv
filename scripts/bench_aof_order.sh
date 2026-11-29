#!/usr/bin/env bash
# Interleaved 3-arm AOF-on write throughput benchmark comparing:
#   1. pre_pr74   (8149223 — racy post-mutation AOF append)
#   2. pr74       (36b5e7f — global pre-mutation aof_mutex)
#   3. striped    (clean HEAD — 64-stripe AofKeyGate + pre-visibility global seq + group commit)
# across rw50 (32C, P=16, N=50k) under fsync=everysec, fsync=no, fsync=always,
# plus an AOF-off regression control (4 interleaved blocks x 5 reps = 20 reps).
#
# Pre-registration: results/phase4/aof_order_bench_prereg.md
#
# Usage:
#   scripts/bench_aof_order.sh --repo-dir <path> --out-prefix <path> [--allow-dirty]

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"

SERVER_CPUS="0-7"
CLIENT_CPUS="8-15,24-31"
BLOCKS=4
REPS_PER_BLOCK=5
OUT_PREFIX="results/quick/aof_order_bench"
ALLOW_DIRTY=0

PRE_PR74_SHA="8149223d302fffaf3c00248411d2331e27a0626c"
PR74_SHA="36b5e7f8911675498b4984487e3eb51e9fb57f99"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

mkdir -p "$(dirname "$OUT_PREFIX")"
WORKDIR="$(mktemp -d /tmp/expanse-kv-aof-order-bench.XXXXXX)"
SERVER_PID=""

cleanup() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

TREE_DIRTY=0
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  if [[ -n "$(git status --porcelain)" ]]; then
    TREE_DIRTY=1
    if [[ "$ALLOW_DIRTY" -eq 0 ]]; then
      echo "ERROR: git working tree is dirty; commit first or pass --allow-dirty." >&2
      exit 1
    fi
  fi
fi

HEAD_SHA="$(git rev-parse HEAD)"
PR74_FULL="$(git rev-parse 36b5e7f)"
PRE_PR74_FULL="$(git rev-parse "$PRE_PR74_SHA")"

FREE_GIB="$(df -BG --output=avail / | tail -n1 | tr -dc '0-9')"
if [[ "$FREE_GIB" -lt 20 ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on / (minimum 20 GiB required)." >&2
  exit 1
fi
NPROC="$(nproc)"
LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
MAX_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
echo "[aof-bench] Load pre=${LOAD_PRE} (< ${MAX_LOAD}), ${FREE_GIB} GiB free, HEAD=${HEAD_SHA:0:7}"
if awk -v l="$LOAD_PRE" -v m="$MAX_LOAD" 'BEGIN { exit !(l >= m) }'; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_LOAD}; aborting." >&2
  exit 1
fi

# Build all 3 server binaries + current benchmark driver into WORKDIR/bins
mkdir -p "$WORKDIR/bins"
echo "[aof-bench] Building fair_comparative_bench + striped (${HEAD_SHA:0:7})..."
cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench
cp ./target/release/fair_comparative_bench "$WORKDIR/bins/fair_comparative_bench"
cp ./target/release/expanse-kv "$WORKDIR/bins/expanse_striped"

build_ref_bin() {
  local name="$1"
  local sha="$2"
  echo "[aof-bench] Building ${name} (${sha:0:7})..."
  local wt="$WORKDIR/wt_${name}"
  git worktree add --detach -q "$wt" "$sha"
  (cd "$wt" && cargo build --release --locked --bin expanse-kv >/dev/null)
  cp "$wt/target/release/expanse-kv" "$WORKDIR/bins/expanse_${name}"
  git worktree remove --force "$wt"
}

build_ref_bin "pre_pr74" "$PRE_PR74_FULL"
build_ref_bin "pr74" "$PR74_FULL"

BIN_BENCH="$WORKDIR/bins/fair_comparative_bench"
SHA_PRE="$(sha256sum "$WORKDIR/bins/expanse_pre_pr74" | awk '{print $1}')"
SHA_PR74="$(sha256sum "$WORKDIR/bins/expanse_pr74" | awk '{print $1}')"
SHA_STRIPED="$(sha256sum "$WORKDIR/bins/expanse_striped" | awk '{print $1}')"

wait_port() {
  local port="$1"
  for _ in $(seq 1 100); do
    if (echo >"/dev/tcp/127.0.0.1/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: port ${port} did not open in time" >&2
  exit 1
}

snapshot_host() {
  local label="$1"
  local load_now freq_khz gov top_procs
  load_now="$(awk '{print $1}' /proc/loadavg)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  top_procs="$(top -bn2 -d 0.2 -o %CPU | awk '/^ *PID/{iter++; next} iter==2 && NF>=12 && c<3 {c++; printf "%s%s:%s%%", (c>1?" ":""), $12, $9}')"
  python3 - "$label" "$load_now" "$freq_khz" "$gov" "$top_procs" >> "$WORKDIR/host_snapshots.jsonl" <<'PY'
import json, sys, time
label, load_now, freq_khz, gov, top_procs = sys.argv[1:]
print(json.dumps({
    "ts": round(time.time(), 2),
    "label": label,
    "loadavg_1m": float(load_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
    "governor": gov,
    "top_cpu_delta": top_procs,
}))
PY
}

BLOCK_ORDERS=(
  "pre_pr74 pr74 striped"
  "pr74 striped pre_pr74"
  "striped pre_pr74 pr74"
  "pre_pr74 striped pr74"
)
MODES=("everysec" "no" "always" "off")

snapshot_host "pre_campaign"

for b in $(seq 0 $((BLOCKS - 1))); do
  order="${BLOCK_ORDERS[$((b % ${#BLOCK_ORDERS[@]}))]}"
  seed_off=$((b * REPS_PER_BLOCK))
  echo "[aof-bench] === Block $((b + 1))/${BLOCKS} (order: ${order}, seed_offset=${seed_off}) ==="
  for arm in $order; do
    bin="$WORKDIR/bins/expanse_${arm}"
    snapshot_host "block${b}_pre_${arm}"
    for mode in "${MODES[@]}"; do
      mkdir -p "$WORKDIR/data/${arm}/${mode}"
      ops=400000
      if [[ "$mode" == "always" ]]; then
        ops=30000
      fi
      aof_file="$WORKDIR/aof_${arm}_${mode}_${b}.aof"
      rm -f "$aof_file"
      if [[ "$mode" == "off" ]]; then
        taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 >"$WORKDIR/srv.log" 2>&1 &
      else
        taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 --aof "$aof_file" --fsync "$mode" >"$WORKDIR/srv.log" 2>&1 &
      fi
      SERVER_PID=$!
      wait_port 16389 || { cat "$WORKDIR/srv.log" >&2; exit 1; }

      taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
        --ports 16389 --n-keys 50000 --value-bytes 64 \
        --workload rw50 --conns 32 --pipeline 16 --total-ops "$ops" \
        --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
        > "$WORKDIR/data/${arm}/${mode}/block_${b}.json"

      kill "$SERVER_PID" 2>/dev/null || true
      wait "$SERVER_PID" 2>/dev/null || true
      SERVER_PID=""
      rm -f "$aof_file"
    done
    snapshot_host "block${b}_post_${arm}"
  done
done

snapshot_host "post_campaign"

LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
CPU_MODEL="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

python3 - "$WORKDIR" "$OUT_PREFIX" "$BLOCKS" "$REPS_PER_BLOCK" "$LOAD_PRE" "$LOAD_POST" "$PRE_PR74_FULL" "$PR74_FULL" "$HEAD_SHA" "$TREE_DIRTY" "$SHA_PRE" "$SHA_PR74" "$SHA_STRIPED" "$CPU_MODEL" "$RAM_GIB" "$KERNEL" <<'PY'
import json, math, os, random, statistics, sys

(workdir, out_prefix, blocks, reps_per_block, load_pre, load_post,
 pre_sha, pr74_sha, head_sha, tree_dirty, sha_pre, sha_pr74, sha_striped,
 cpu_model, ram_gib, kernel) = sys.argv[1:]
blocks, reps_per_block = int(blocks), int(reps_per_block)

def norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_ppf(p):
    p = max(1e-12, min(1.0 - 1e-12, p))
    a = [-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02,
          1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00]
    b = [-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02,
          6.680131188771972e+01, -1.328068155288572e+01]
    c = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00,
         -2.549732539343734e+00,  4.374664141464968e+00,  2.938163982698783e+00]
    d = [ 7.784695709041462e-03,  3.224671290700398e-01,  2.445134137142996e+00,
          3.754408661907416e+00]
    plow, phigh = 0.02425, 1.0 - 0.02425
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1.0)
    if p <= phigh:
        q = p - 0.5
        r = q * q
        return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r+a[5])*q / (((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r+1.0)
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1.0)

def bca_ci_95(samples, B=2000, seed=0x12345678):
    n = len(samples)
    mean = sum(samples) / n
    if n < 2 or max(samples) == min(samples):
        return mean, mean, mean
    rng = random.Random(seed)
    boot = sorted(sum(samples[rng.randrange(n)] for _ in range(n)) / n for _ in range(B))
    less = sum(1 for v in boot if v < mean)
    z0 = norm_ppf(max(1, min(B - 1, less)) / B)
    jack = [(sum(samples) - samples[i]) / (n - 1) for i in range(n)]
    jmean = sum(jack) / n
    num = sum((jmean - j) ** 3 for j in jack)
    den = sum((jmean - j) ** 2 for j in jack)
    acc = num / (6.0 * (den ** 1.5)) if den > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        return norm_cdf(z0 + (z0 + z) / denom) if abs(denom) > 1e-12 else norm_cdf(z)
    a1, a2 = adj(-1.959963984540054), adj(1.959963984540054)
    return mean, boot[max(0, min(B - 1, int(a1 * (B - 1))))], boot[max(0, min(B - 1, int(a2 * (B - 1))))]

def ratio_bca_ci_95(num_s, den_s, B=2000, seed=0x55551234):
    n = min(len(num_s), len(den_s))
    num_s, den_s = num_s[:n], den_s[:n]
    est = (sum(num_s) / n) / (sum(den_s) / n)
    rng = random.Random(seed)
    boot = sorted(sum(num_s[i] for i in idxs) / sum(den_s[i] for i in idxs)
                  for idxs in ([rng.randrange(n) for _ in range(n)] for _ in range(B)))
    less = sum(1 for v in boot if v < est)
    z0 = norm_ppf(max(1, min(B - 1, less)) / B)
    s_num, s_den = sum(num_s), sum(den_s)
    jack = [(s_num - num_s[i]) / (s_den - den_s[i]) for i in range(n)]
    jmean = sum(jack) / n
    num = sum((jmean - j) ** 3 for j in jack)
    den = sum((jmean - j) ** 2 for j in jack)
    acc = num / (6.0 * (den ** 1.5)) if den > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        return norm_cdf(z0 + (z0 + z) / denom) if abs(denom) > 1e-12 else norm_cdf(z)
    a1, a2 = adj(-1.959963984540054), adj(1.959963984540054)
    return est, boot[max(0, min(B - 1, int(a1 * (B - 1))))], boot[max(0, min(B - 1, int(a2 * (B - 1))))]

def block_t_ci_95(block_vals):
    n = len(block_vals)
    mean = sum(block_vals) / n
    if n < 2:
        return mean, mean, mean
    sd = statistics.stdev(block_vals)
    t_crit = {2: 12.7062, 3: 4.30265, 4: 3.18245, 5: 2.77645}.get(n, 1.96)
    half = t_crit * sd / math.sqrt(n)
    return mean, mean - half, mean + half

host_snapshots = [json.loads(line) for line in open(os.path.join(workdir, "host_snapshots.jsonl")) if line.strip()]
arms = ("pre_pr74", "pr74", "striped")
modes = ("everysec", "no", "always", "off")

results = {m: {} for m in modes}
ratios = {m: {} for m in modes}

for mode in modes:
    for arm in arms:
        qps_all, p50_all, p99_all, bmeans = [], [], [], []
        for b in range(blocks):
            d = json.load(open(os.path.join(workdir, "data", arm, mode, f"block_{b}.json")))
            qps_all.extend(d["replicates_qps"])
            p50_all.extend(d["replicates_p50_us"])
            p99_all.extend(d["replicates_p99_us"])
            bmeans.append(statistics.mean(d["replicates_qps"]))
        qm, qlo, qhi = bca_ci_95(qps_all)
        p50m, _, _ = bca_ci_95(p50_all)
        p99m, p99lo, p99hi = bca_ci_95(p99_all)
        bm, blo, bhi = block_t_ci_95(bmeans)
        results[mode][arm] = {
            "replicates": len(qps_all),
            "qps_mean": round(qm, 1),
            "qps_bca95": [round(qlo, 1), round(qhi, 1)],
            "qps_block_t95": [round(blo, 1), round(bhi, 1)],
            "batch_p50_us_mean": round(p50m, 2),
            "batch_p99_us_mean": round(p99m, 2),
            "batch_p99_us_bca95": [round(p99lo, 2), round(p99hi, 2)],
            "block_means_qps": bmeans,
            "replicates_qps": qps_all,
        }
    for comp in ("pr74", "pre_pr74"):
        rm, rlo, rhi = ratio_bca_ci_95(results[mode]["striped"]["replicates_qps"], results[mode][comp]["replicates_qps"])
        br = [a / b for a, b in zip(results[mode]["striped"]["block_means_qps"], results[mode][comp]["block_means_qps"])]
        _, blo, bhi = block_t_ci_95(br)
        ratios[mode][f"striped_vs_{comp}"] = {
            "ratio": round(rm, 3),
            "bca95": [round(rlo, 3), round(rhi, 3)],
            "block_t95": [round(blo, 3), round(bhi, 3)],
        }

report = {
    "gate": "aof_order_throughput_comparison",
    "preregistration": "results/phase4/aof_order_bench_prereg.md",
    "hardware": f"{cpu_model} ({os.cpu_count()} logical CPUs, {ram_gib} GiB RAM, Linux {kernel})",
    "tree_dirty": bool(int(tree_dirty)),
    "commits": {"pre_pr74": pre_sha, "pr74": pr74_sha, "striped": head_sha},
    "binaries_sha256": {"pre_pr74": sha_pre, "pr74": sha_pr74, "striped": sha_striped},
    "blocks": blocks,
    "reps_per_block": reps_per_block,
    "replicates": blocks * reps_per_block,
    "loadavg_pre": float(load_pre),
    "loadavg_post": float(load_post),
    "host_snapshots": host_snapshots,
    "modes": results,
    "ratios": ratios,
}

with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

arm_labels = {
    "pre_pr74": f"`pre_pr74` (`{pre_sha[:7]}`, racy post-mutation append)",
    "pr74": f"`pr74` (`{pr74_sha[:7]}`, global `aof_mutex`)",
    "striped": f"`striped` (`{head_sha[:7]}`, 64-stripe `AofKeyGate` + global seq + group commit)",
}

lines = [
    "# AOF Ordering Throughput Benchmark Report (`rw50`, 32C, `P=16`, `N=50k`, `n=20`)",
    "",
    f"**Hardware:** {report['hardware']}  ",
    f"**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `{load_pre}`, post = `{load_post}` (per-arm `top -bn2` delta CPU + freq snapshots in JSON)  ",
    f"**Pre-registration:** [`results/phase4/aof_order_bench_prereg.md`](aof_order_bench_prereg.md)  ",
    f"**Provenance:** `(measured: {cpu_model}, {head_sha[:7]})` (`{head_sha}`, `expanse-kv` sha256 `{sha_striped[:16]}...`, tree_dirty=`{bool(int(tree_dirty))}`)",
    "",
    "## Throughput & Tail Latency by AOF Policy (`workload: rw50_c32_p16`)",
    "",
    "| Mode | Arm | QPS Mean (BCa 95% CI) | 4-Block `t` 95% CI | Batch p99 (`us`, BCa 95% CI) |",
    "| :--- | :--- | :---: | :---: | :---: |",
]

for mode in modes:
    for arm in arms:
        d = results[mode][arm]
        if mode == "always":
            q_str = f"**`{d['qps_mean']:,.1f} ops/s`** `[{d['qps_bca95'][0]:,.1f}, {d['qps_bca95'][1]:,.1f}]`"
            t_str = f"`[{d['qps_block_t95'][0]:,.1f}, {d['qps_block_t95'][1]:,.1f}]`"
        else:
            q_str = f"**`{d['qps_mean']/1e6:.3f} Mops/s`** `[{d['qps_bca95'][0]/1e6:.3f}, {d['qps_bca95'][1]/1e6:.3f}]`"
            t_str = f"`[{d['qps_block_t95'][0]/1e6:.3f}, {d['qps_block_t95'][1]/1e6:.3f}]`"
        lines.append(
            f"| `fsync={mode}` | {arm_labels[arm]} | {q_str} | {t_str} | `{d['batch_p99_us_mean']:.2f}` `[{d['batch_p99_us_bca95'][0]:.2f}, {d['batch_p99_us_bca95'][1]:.2f}]` |"
        )

lines += [
    "",
    "## Paired Throughput Ratios (`workload: rw50_c32_p16`)",
    "",
    "| Mode | `striped / pr74` (BCa 95% CI / 4-Block `t`) | `striped / pre_pr74` (BCa 95% CI / 4-Block `t`) |",
    "| :--- | :---: | :---: |",
]

for mode in modes:
    r1 = ratios[mode]["striped_vs_pr74"]
    r2 = ratios[mode]["striped_vs_pre_pr74"]
    lines.append(
        f"| `fsync={mode}` | `{r1['ratio']:.2f}x` `[{r1['bca95'][0]:.2f}, {r1['bca95'][1]:.2f}]` (4-blk `t` `[{r1['block_t95'][0]:.2f}, {r1['block_t95'][1]:.2f}]`) | `{r2['ratio']:.2f}x` `[{r2['bca95'][0]:.2f}, {r2['bca95'][1]:.2f}]` (4-blk `t` `[{r2['block_t95'][0]:.2f}, {r2['block_t95'][1]:.2f}]`) |"
    )

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(lines) + "\n")
print(f"[aof-bench] Wrote {out_prefix}.json and {out_prefix}.md")
PY
