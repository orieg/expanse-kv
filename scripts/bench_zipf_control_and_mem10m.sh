#!/usr/bin/env bash
# Routed-client Zipfian control (expanse_direct vs expanse_routed vs valkey_routed)
# and 10M-key memory scaling sweep (AGENTS.md §8.3, §8.4, §8.7, §8.10, §8.11).
#
# Pre-registration: results/phase3/zipf_control_and_mem_prereg.md
#
# Usage:
#   scripts/bench_zipf_control_and_mem10m.sh [--out-prefix <path>] [--allow-dirty]

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"

CORES=8
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15,24-31"
BLOCKS=4
REPS_PER_BLOCK=5
OUT_PREFIX="results/quick/zipf_control_and_mem10m"
ALLOW_DIRTY=0

VALKEY_IMAGE="valkey/valkey@sha256:5032c4dd7abe08d6fd9382054608183e2bf1f7e3895ef619b8784698454325f7"
DRAGONFLY_IMAGE="docker.dragonflydb.io/dragonflydb/dragonfly@sha256:94891bb22ce2fb0f7a5a3ff1bb3b2fbbc5830e2523293e47723d87fa3e5b1184"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

mkdir -p "$(dirname "$OUT_PREFIX")"
WORKDIR="$(mktemp -d /tmp/expanse-kv-ctrl-mem.XXXXXX)"
SERVER_PID=""
CONTAINERS=()

cleanup() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [[ ${#CONTAINERS[@]} -gt 0 ]]; then
    docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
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

FREE_GIB="$(df -BG --output=avail / | tail -n1 | tr -dc '0-9')"
if [[ "$FREE_GIB" -lt 20 ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on / (minimum 20 GiB required)." >&2
  exit 1
fi
NPROC="$(nproc)"
LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
MAX_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
echo "[ctrl] Load pre = ${LOAD_PRE} (admissible < ${MAX_LOAD}), ${FREE_GIB} GiB free"
if awk -v l="$LOAD_PRE" -v m="$MAX_LOAD" 'BEGIN { exit !(l >= m) }'; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_LOAD}; aborting." >&2
  exit 1
fi

echo "[ctrl] Building release binaries..."
cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench
BIN_SERVER="./target/release/expanse-kv"
BIN_BENCH="./target/release/fair_comparative_bench"
SERVER_SHA256="$(sha256sum "$BIN_SERVER" | awk '{print $1}')"
BENCH_SHA256="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"

mapfile -t SERVER_CPU_ARR < <(python3 -c '
import sys
out = []
for part in sys.argv[1].split(","):
    if "-" in part:
        a, b = map(int, part.split("-"))
        out.extend(range(a, b + 1))
    else:
        out.append(int(part))
for c in out:
    print(c)
' "$SERVER_CPUS")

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

rss_kb_pid() {
  awk '/^VmRSS:/ {print $2}' "/proc/$1/status" 2>/dev/null || echo 0
}

snapshot_host() {
  local label="$1"
  local load_now freq_khz gov top_procs
  load_now="$(awk '{print $1}' /proc/loadavg)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  # Instantaneous delta CPU via 2nd iteration of top -bn2 -d 0.2 (drain in awk to avoid SIGPIPE under pipefail)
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

query_redis_rss_and_dbsize() {
  local ports="$1"
  python3 - "$ports" <<'PY'
import socket, sys
ports = [int(p) for p in sys.argv[1].split(",")]
total_rss_bytes = 0
total_keys = 0
for port in ports:
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(b"*2\r\n$4\r\nINFO\r\n$6\r\nmemory\r\n*1\r\n$6\r\nDBSIZE\r\n")
    s.settimeout(2.0)
    data = b""
    while True:
        try:
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
            if b"used_memory_rss:" in data and data.count(b"\r\n:") >= 1:
                break
        except socket.timeout:
            break
    s.close()
    text = data.decode("utf-8", errors="ignore")
    for line in text.splitlines():
        if line.startswith("used_memory_rss:"):
            total_rss_bytes += int(line.split(":", 1)[1].strip())
        elif line.startswith(":"):
            try:
                total_keys += int(line[1:].strip())
            except ValueError:
                pass
print(f"{total_rss_bytes // 1024} {total_keys}")
PY
}

start_server() {
  local srv="$1"
  if [[ "$srv" == "expanse" ]]; then
    taskset -c "$SERVER_CPUS" "$BIN_SERVER" serve \
      --bind 127.0.0.1 --port 16379 \
      >"$WORKDIR/expanse.log" 2>&1 &
    SERVER_PID=$!
    wait_port 16379 || { cat "$WORKDIR/expanse.log" >&2; exit 1; }
    ACTIVE_PORTS="16379"
  elif [[ "$srv" == "valkey" ]]; then
    ACTIVE_PORTS=""
    for i in $(seq 0 $((CORES - 1))); do
      local port=$((17000 + i))
      local cname="ekv-ctrl-valkey-${i}-$$"
      local cpu_id="${SERVER_CPU_ARR[$((i % ${#SERVER_CPU_ARR[@]}))]}"
      docker run -d --name "$cname" --network=host --cpuset-cpus="$cpu_id" \
        "$VALKEY_IMAGE" valkey-server --port "$port" --save "" --appendonly no --protected-mode no \
        >/dev/null
      CONTAINERS+=("$cname")
      if [[ -z "$ACTIVE_PORTS" ]]; then ACTIVE_PORTS="$port"; else ACTIVE_PORTS="${ACTIVE_PORTS},${port}"; fi
    done
    for i in $(seq 0 $((CORES - 1))); do wait_port $((17000 + i)); done
  elif [[ "$srv" == "dragonfly" ]]; then
    local cname="ekv-ctrl-dragonfly-$$"
    docker run -d --name "$cname" --network=host \
      --security-opt seccomp=unconfined --ulimit memlock=-1 \
      --cpuset-cpus="$SERVER_CPUS" \
      "$DRAGONFLY_IMAGE" \
      --port=18379 --proactor_threads="$CORES" --dbfilename="" --bind=127.0.0.1 --logtostderr \
      >/dev/null
    CONTAINERS+=("$cname")
    wait_port 18379
    sleep 0.5
    ACTIVE_PORTS="18379"
  fi
}

stop_server() {
  local srv="$1"
  if [[ "$srv" == "expanse" && -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  elif [[ ${#CONTAINERS[@]} -gt 0 ]]; then
    docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
    CONTAINERS=()
  fi
}

sample_rss_and_dbsize() {
  local srv="$1"
  local ports="$2"
  sleep 0.4
  if [[ "$srv" == "expanse" ]]; then
    local r d
    r="$(rss_kb_pid "$SERVER_PID")"
    d="$(python3 -c 'import socket; s=socket.create_connection(("127.0.0.1",16379),timeout=5); s.sendall(b"*1\r\n$6\r\nDBSIZE\r\n"); d=s.recv(128).decode(); s.close(); print(int(d.strip().lstrip(":")))')"
    echo "$r $d"
  else
    query_redis_rss_and_dbsize "$ports"
  fi
}

snapshot_host "pre_campaign"

# --- Part 1: 64B Memory Scaling Sweep up to N = 10,000,000 ---
echo "[ctrl] === Part 1: Memory Scaling Sweep (N = 50k..10M, 64B values) ==="
MEM_NS=(50000 200000 500000 1000000 5000000 10000000)
for srv in expanse valkey dragonfly; do
  mkdir -p "$WORKDIR/mem/$srv"
  for n in "${MEM_NS[@]}"; do
    start_server "$srv"
    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$n" --value-bytes 64 --conns 32 --populate-only \
      >/dev/null
    read -r rss_kb dbsize <<<"$(sample_rss_and_dbsize "$srv" "$ACTIVE_PORTS")"
    stop_server "$srv"
    if [[ "$dbsize" -ne "$n" ]]; then
      echo "ERROR: [$srv] mem10m N=$n DBSIZE=$dbsize != $n" >&2
      exit 1
    fi
    bpk="$(awk -v r="$rss_kb" -v n="$n" 'BEGIN{printf "%.2f", (r*1024.0)/n}')"
    echo "[ctrl][mem][$srv] N=${n} -> RSS=${rss_kb} KiB (${bpk} B/key)"
    echo "{\"n_keys\":${n},\"rss_kib\":${rss_kb},\"bytes_per_key\":${bpk}}" >> "$WORKDIR/mem/${srv}.jsonl"
  done
done

# --- Part 2: Interleaved Routed-Client Zipfian Control (4 blocks x 5 reps = 20) ---
echo "[ctrl] === Part 2: Routed-Client Zipfian Control (4 x 5 = 20 reps) ==="
EXPANSE_ROUTED_PORTS="16379,16379,16379,16379,16379,16379,16379,16379"
BLOCK_ORDERS=(
  "expanse_direct expanse_routed valkey_routed"
  "valkey_routed expanse_direct expanse_routed"
  "expanse_routed valkey_routed expanse_direct"
  "valkey_routed expanse_routed expanse_direct"
)

for b in $(seq 0 $((BLOCKS - 1))); do
  order="${BLOCK_ORDERS[$((b % ${#BLOCK_ORDERS[@]}))]}"
  seed_off=$((b * REPS_PER_BLOCK))
  echo "[ctrl] Block $((b + 1))/${BLOCKS} (order: ${order}, seed_offset=${seed_off})"
  for arm in $order; do
    mkdir -p "$WORKDIR/zipf/${arm}"
    snapshot_host "block${b}_pre_${arm}"
    if [[ "$arm" == "valkey_routed" ]]; then
      start_server "valkey"
      pop_ports="$ACTIVE_PORTS"
      bench_ports="$ACTIVE_PORTS"
    else
      start_server "expanse"
      pop_ports="16379"
      if [[ "$arm" == "expanse_routed" ]]; then
        bench_ports="$EXPANSE_ROUTED_PORTS"
      else
        bench_ports="16379"
      fi
    fi

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$pop_ports" --n-keys 1000000 --value-bytes 64 --conns 32 --populate-only \
      >/dev/null

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$bench_ports" --n-keys 1000000 --value-bytes 64 --skip-populate \
      --workload rw95_zipf --conns 32 --pipeline 16 --total-ops 3200000 \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$WORKDIR/zipf/${arm}/block_${b}.json"

    if [[ "$arm" == "valkey_routed" ]]; then
      stop_server "valkey"
    else
      stop_server "expanse"
    fi
    snapshot_host "block${b}_post_${arm}"
  done
done

snapshot_host "post_campaign"

LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
GIT_SHA_FULL="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
GIT_SHA_SHORT="${GIT_SHA_FULL:0:7}"
CPU_MODEL="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

python3 - "$WORKDIR" "$OUT_PREFIX" "$BLOCKS" "$REPS_PER_BLOCK" "$LOAD_PRE" "$LOAD_POST" "$GIT_SHA_FULL" "$GIT_SHA_SHORT" "$TREE_DIRTY" "$SERVER_SHA256" "$BENCH_SHA256" "$VALKEY_IMAGE" "$DRAGONFLY_IMAGE" "$CPU_MODEL" "$RAM_GIB" "$KERNEL" <<'PY'
import json, math, os, random, statistics, sys

(workdir, out_prefix, blocks, reps_per_block, load_pre, load_post,
 git_sha_full, git_sha_short, tree_dirty, server_sha256, bench_sha256,
 valkey_image, dragonfly_image, cpu_model, ram_gib, kernel) = sys.argv[1:]
blocks, reps_per_block = int(blocks), int(reps_per_block)
total_reps = blocks * reps_per_block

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
    # 4 blocks -> df = 3, t_{0.975, 3} = 3.182446
    n = len(block_vals)
    mean = sum(block_vals) / n
    if n < 2:
        return mean, mean, mean
    sd = statistics.stdev(block_vals)
    t_crit = {2: 12.7062, 3: 4.30265, 4: 3.18245, 5: 2.77645}.get(n, 1.96)
    half = t_crit * sd / math.sqrt(n)
    return mean, mean - half, mean + half

host_snapshots = []
snap_path = os.path.join(workdir, "host_snapshots.jsonl")
if os.path.exists(snap_path):
    with open(snap_path) as f:
        host_snapshots = [json.loads(line) for line in f if line.strip()]

mem = {}
marginal = {}
for srv in ("expanse", "valkey", "dragonfly"):
    rows = [json.loads(line) for line in open(os.path.join(workdir, "mem", f"{srv}.jsonl")) if line.strip()]
    rows.sort(key=lambda r: r["n_keys"])
    mem[srv] = rows
    by_n = {r["n_keys"]: r["rss_kib"] * 1024.0 for r in rows}
    marginal[srv] = {
        "50k_to_1m_bpk": round((by_n[1000000] - by_n[50000]) / (1000000 - 50000), 2),
        "1m_to_10m_bpk": round((by_n[10000000] - by_n[1000000]) / (10000000 - 1000000), 2),
        "50k_to_10m_bpk": round((by_n[10000000] - by_n[50000]) / (10000000 - 50000), 2),
    }

zipf = {}
for arm in ("expanse_direct", "expanse_routed", "valkey_routed"):
    qps_all, p50_all, p99_all, shares, block_means = [], [], [], [], []
    for b in range(blocks):
        d = json.load(open(os.path.join(workdir, "zipf", arm, f"block_{b}.json")))
        qps_all.extend(d["replicates_qps"])
        p50_all.extend(d["replicates_p50_us"])
        p99_all.extend(d["replicates_p99_us"])
        shares.append(d.get("hot_shard_share", 0.0))
        block_means.append(statistics.mean(d["replicates_qps"]))
    qm, qlo, qhi = bca_ci_95(qps_all)
    p50m, _, _ = bca_ci_95(p50_all)
    p99m, p99lo, p99hi = bca_ci_95(p99_all)
    bm, blo, bhi = block_t_ci_95(block_means)
    zipf[arm] = {
        "replicates": len(qps_all),
        "qps_mean": round(qm, 1),
        "qps_bca95_lo": round(qlo, 1),
        "qps_bca95_hi": round(qhi, 1),
        "qps_block_t95_lo": round(blo, 1),
        "qps_block_t95_hi": round(bhi, 1),
        "batch_p50_us_mean": round(p50m, 2),
        "batch_p99_us_mean": round(p99m, 2),
        "batch_p99_us_bca95_lo": round(p99lo, 2),
        "batch_p99_us_bca95_hi": round(p99hi, 2),
        "hot_shard_share": round(statistics.mean(shares), 4),
        "block_means_qps": block_means,
        "replicates_qps": qps_all,
        "replicates_p99_us": p99_all,
    }

def pair_stats(num_arm, den_arm):
    r_m, r_lo, r_hi = ratio_bca_ci_95(zipf[num_arm]["replicates_qps"], zipf[den_arm]["replicates_qps"])
    br = [a / b for a, b in zip(zipf[num_arm]["block_means_qps"], zipf[den_arm]["block_means_qps"])]
    bm, blo, bhi = block_t_ci_95(br)
    return {
        "ratio": round(r_m, 3),
        "bca95": [round(r_lo, 3), round(r_hi, 3)],
        "block_t95": [round(blo, 3), round(bhi, 3)],
    }

ratios = {
    "expanse_routed_vs_valkey_routed": pair_stats("expanse_routed", "valkey_routed"),
    "expanse_routed_vs_expanse_direct": pair_stats("expanse_routed", "expanse_direct"),
    "expanse_direct_vs_valkey_routed": pair_stats("expanse_direct", "valkey_routed"),
}

report = {
    "gate": "zipf_control_and_mem10m",
    "preregistration": "results/phase3/zipf_control_and_mem_prereg.md",
    "commit_full": git_sha_full,
    "commit": git_sha_short,
    "tree_dirty": bool(int(tree_dirty)),
    "binaries": {
        "expanse_kv_sha256": server_sha256,
        "fair_comparative_bench_sha256": bench_sha256,
    },
    "images": {"valkey": valkey_image, "dragonfly": dragonfly_image},
    "hardware": f"{cpu_model} ({os.cpu_count()} logical CPUs, {ram_gib} GiB RAM, Linux {kernel})",
    "loadavg_pre": float(load_pre),
    "loadavg_post": float(load_post),
    "host_snapshots": host_snapshots,
    "memory_sweep_64b": mem,
    "marginal_bytes_per_key_64b": marginal,
    "zipf_control": zipf,
    "zipf_ratios": ratios,
}

with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

lines = [
    "# Routed-Client Zipfian Control & 10M Memory Scaling Report",
    "",
    f"**Hardware:** {report['hardware']}  ",
    f"**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `{load_pre}`, post = `{load_post}` (per-arm delta CPU + freq snapshots in JSON)  ",
    f"**Pre-registration:** [`results/phase3/zipf_control_and_mem_prereg.md`](zipf_control_and_mem_prereg.md)  ",
    f"**Provenance:** `(measured: {cpu_model}, {git_sha_short})` (`{git_sha_full}`, `expanse-kv` sha256 `{server_sha256[:16]}...`, tree_dirty=`{bool(int(tree_dirty))}`)",
    "",
    "## 1. Memory Scaling Sweep (`N = 50,000 .. 10,000,000`, `64 B` values)",
    "",
    "Fixed process baselines dominate total `B/key` at small `N` (`50k–200k`). Marginal `B/key` (`ΔRSS / ΔN`) isolates true per-key scaling up to the PRD `1e7` target:",
    "",
    "| `N` | `expanse-kv` Total (`B/key`) | `Valkey 8` Total (`B/key`) | `Dragonfly` Total (`B/key`) |",
    "| :---: | :---: | :---: | :---: |",
]

for idx, row in enumerate(mem["expanse"]):
    n = row["n_keys"]
    lines.append(
        f"| `{n:,}` | `{row['bytes_per_key']:.1f}` (`{row['rss_kib']/1024:.1f} MiB`) | `{mem['valkey'][idx]['bytes_per_key']:.1f}` (`{mem['valkey'][idx]['rss_kib']/1024:.1f} MiB`) | `{mem['dragonfly'][idx]['bytes_per_key']:.1f}` (`{mem['dragonfly'][idx]['rss_kib']/1024:.1f} MiB`) |"
    )

lines += [
    "",
    "### Marginal Memory Cost (`ΔRSS / ΔN`, `64 B` values)",
    "",
    "| Interval | `expanse-kv` (`B/key`) | `Valkey 8` (`B/key`) | `Dragonfly` (`B/key`) |",
    "| :--- | :---: | :---: | :---: |",
    f"| `50k -> 1M` | `{marginal['expanse']['50k_to_1m_bpk']:.1f}` | `{marginal['valkey']['50k_to_1m_bpk']:.1f}` | `{marginal['dragonfly']['50k_to_1m_bpk']:.1f}` |",
    f"| `1M -> 10M` | `{marginal['expanse']['1m_to_10m_bpk']:.1f}` | `{marginal['valkey']['1m_to_10m_bpk']:.1f}` | `{marginal['dragonfly']['1m_to_10m_bpk']:.1f}` |",
    f"| `50k -> 10M` | `{marginal['expanse']['50k_to_10m_bpk']:.1f}` | `{marginal['valkey']['50k_to_10m_bpk']:.1f}` | `{marginal['dragonfly']['50k_to_10m_bpk']:.1f}` |",
    "",
    "## 2. Routed-Client Zipfian Control (`N = 1,000,000`, `s = 0.99`, `32` sockets, `P = 16`, `n = 20`)",
    "",
    "Both `expanse_routed` (`16379` repeated 8x) and `valkey_routed` (8 shards) run through the identical 4-group × 8-socket bounded-channel routed client, with end-to-end batch latency including channel wait:",
    "",
    "| Arm | QPS Mean (BCa 95% CI) | 4-Block `t` 95% CI | End-to-End Batch p50 (`us`) | End-to-End Batch p99 (`us`, BCa 95% CI) |",
    "| :--- | :---: | :---: | :---: | :---: |",
]

labels = {
    "expanse_direct": "`expanse-kv` (direct 32-socket client)",
    "expanse_routed": "`expanse-kv` (routed 8-port control, hot bucket `17.8%`)",
    "valkey_routed": "`Valkey 8` (8 shards, routed, hot shard `17.8%`)",
}
for arm in ("expanse_direct", "expanse_routed", "valkey_routed"):
    z = zipf[arm]
    lines.append(
        f"| {labels[arm]} | **`{z['qps_mean']/1e6:.3f} Mops/s`** `[{z['qps_bca95_lo']/1e6:.3f}, {z['qps_bca95_hi']/1e6:.3f}]` | `[{z['qps_block_t95_lo']/1e6:.3f}, {z['qps_block_t95_hi']/1e6:.3f}]` | `{z['batch_p50_us_mean']:.2f}` | `{z['batch_p99_us_mean']:.2f}` `[{z['batch_p99_us_bca95_lo']:.2f}, {z['batch_p99_us_bca95_hi']:.2f}]` |"
    )

lines += [
    "",
    "### Paired Throughput Ratios (`workload: rw95_zipf_c32_p16`)",
    "",
    "| Comparison | Ratio | BCa 95% CI (`n=20`) | 4-Block `t` 95% CI |",
    "| :--- | :---: | :---: | :---: |",
    f"| `expanse_routed / valkey_routed` (apples-to-apples routed client) | `{ratios['expanse_routed_vs_valkey_routed']['ratio']:.2f}x` | `[{ratios['expanse_routed_vs_valkey_routed']['bca95'][0]:.2f}, {ratios['expanse_routed_vs_valkey_routed']['bca95'][1]:.2f}]` | `[{ratios['expanse_routed_vs_valkey_routed']['block_t95'][0]:.2f}, {ratios['expanse_routed_vs_valkey_routed']['block_t95'][1]:.2f}]` |",
    f"| `expanse_routed / expanse_direct` (routed client overhead factor) | `{ratios['expanse_routed_vs_expanse_direct']['ratio']:.2f}x` | `[{ratios['expanse_routed_vs_expanse_direct']['bca95'][0]:.2f}, {ratios['expanse_routed_vs_expanse_direct']['bca95'][1]:.2f}]` | `[{ratios['expanse_routed_vs_expanse_direct']['block_t95'][0]:.2f}, {ratios['expanse_routed_vs_expanse_direct']['block_t95'][1]:.2f}]` |",
    f"| `expanse_direct / valkey_routed` (unrouted vs routed) | `{ratios['expanse_direct_vs_valkey_routed']['ratio']:.2f}x` | `[{ratios['expanse_direct_vs_valkey_routed']['bca95'][0]:.2f}, {ratios['expanse_direct_vs_valkey_routed']['bca95'][1]:.2f}]` | `[{ratios['expanse_direct_vs_valkey_routed']['block_t95'][0]:.2f}, {ratios['expanse_direct_vs_valkey_routed']['block_t95'][1]:.2f}]` |",
]

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(lines) + "\n")
print(f"[ctrl] Wrote {out_prefix}.json and {out_prefix}.md")
PY
