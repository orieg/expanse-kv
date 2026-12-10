#!/usr/bin/env bash
# Reusable, core-isolated equal-core comparative benchmark runner (v3) for
# expanse-kv vs C-shard Valkey 8.x vs C-core Dragonfly
# (AGENTS.md §8.3, §8.4, §8.7, §8.8, §8.9, §8.10, §8.11).
#
# Defaults to 8 dedicated server physical cores (CCD 0: CPUs 0-7 on a 16C/32T
# host) and 8 dedicated client physical cores (CCD 1: CPUs 8-15,24-31),
# 20 replicates across 4 interleaved arm-order blocks (4 x 5), pinned container
# image digests, binary sha256 provenance, per-arm load/process/cpufreq
# snapshots, paired ratio BCa 95% CIs, and a memory N + value-size sweep.
#
# Usage:
#   scripts/bench_comparative.sh [options]
#     --cores <C>             Physical server cores (default: 8)
#     --server-cpus <list>    CPU list for server arm (default: 0-7)
#     --client-cpus <list>    CPU list for client driver (default: 8-15,24-31)
#     --n-keys <N>            Dataset size (default: 1000000)
#     --blocks <B>            Interleaved arm-order blocks (default: 4)
#     --reps-per-block <R>    Replicates per block per cell (default: 5; total = B*R = 20)
#     --arms <csv>            Subset of: expanse,valkey,dragonfly (default: all 3)
#     --skip-mem-sweep        Skip the N + value-size memory sweep
#     --allow-dirty           Permit running on a dirty git working tree (scratch only)
#     --quick                 Fast scratch run into results/quick/ (1 block x 3 reps, N=200k)
#     --out-prefix <path>     Output prefix for .json and .md
#                             (default: results/quick/fair_comparative)

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

CORES=8
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15,24-31"
N_KEYS=1000000
BLOCKS=4
REPS_PER_BLOCK=5
ARMS="expanse,valkey,dragonfly"
OUT_PREFIX="results/quick/fair_comparative"
GIT_SHA_ARG="${GIT_SHA:-}"
SKIP_MEM_SWEEP=0
ALLOW_DIRTY=0

# Pinned container image digests (AGENTS.md §8.9)
VALKEY_IMAGE="valkey/valkey@sha256:5032c4dd7abe08d6fd9382054608183e2bf1f7e3895ef619b8784698454325f7"
DRAGONFLY_IMAGE="docker.dragonflydb.io/dragonflydb/dragonfly@sha256:94891bb22ce2fb0f7a5a3ff1bb3b2fbbc5830e2523293e47723d87fa3e5b1184"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cores) CORES="$2"; shift 2 ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --n-keys) N_KEYS="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --replicates) BLOCKS=1; REPS_PER_BLOCK="$2"; shift 2 ;;
    --arms) ARMS="$2"; shift 2 ;;
    --git-sha) GIT_SHA_ARG="$2"; shift 2 ;;
    --skip-mem-sweep) SKIP_MEM_SWEEP=1; shift ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --quick)
      N_KEYS=200000
      BLOCKS=1
      REPS_PER_BLOCK=3
      SKIP_MEM_SWEEP=1
      ALLOW_DIRTY=1
      OUT_PREFIX="results/quick/fair_comparative"
      shift
      ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

TOTAL_REPS=$((BLOCKS * REPS_PER_BLOCK))
mkdir -p "$(dirname "$OUT_PREFIX")"
WORKDIR="$(mktemp -d /tmp/expanse-kv-fair-bench.XXXXXX)"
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

# Clean tree check (AGENTS.md §8.7)
TREE_DIRTY=0
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  if [[ -n "$(git status --porcelain)" ]]; then
    TREE_DIRTY=1
    if [[ "$ALLOW_DIRTY" -eq 0 ]]; then
      echo "ERROR: git working tree is dirty; commit changes first or pass --allow-dirty for scratch runs." >&2
      exit 1
    fi
  fi
fi

# Verify disk headroom (>= 20 GiB free) and idle host load (AGENTS.md §8.11)
FREE_GIB="$(df -BG --output=avail / | tail -n1 | tr -dc '0-9')"
if [[ "$FREE_GIB" -lt 20 ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on / (minimum 20 GiB required)." >&2
  exit 1
fi
NPROC="$(nproc)"
LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
MAX_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
echo "[bench] Hardware: $(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}') (${NPROC} logical CPUs, ${FREE_GIB} GiB free)"
echo "[bench] Load pre = ${LOAD_PRE} (admissible < ${MAX_LOAD}), server_cpus=${SERVER_CPUS}, client_cpus=${CLIENT_CPUS}, cores=${CORES}, N=${N_KEYS}, blocks=${BLOCKS}x${REPS_PER_BLOCK} (n=${TOTAL_REPS})"
if awk -v l="$LOAD_PRE" -v m="$MAX_LOAD" 'BEGIN { exit !(l >= m) }'; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_LOAD}; aborting benchmark." >&2
  exit 1
fi

echo "[bench] Building release binaries (expanse-kv + fair_comparative_bench)..."
cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench
BIN_SERVER="./target/release/expanse-kv"
BIN_BENCH="./target/release/fair_comparative_bench"
SERVER_SHA256="$(sha256sum "$BIN_SERVER" | awk '{print $1}')"
BENCH_SHA256="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
echo "[bench] expanse-kv sha256=${SERVER_SHA256}"

has_arm() {
  [[ ",$ARMS," == *",$1,"* ]]
}

# Expand SERVER_CPUS list once for Valkey shard pinning (AGENTS.md §8.3)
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

# RSS sources differ by arm (issue #146). The expanse-kv arm is a host
# process, so its RSS is VmRSS read from /proc/<pid>/status by this script.
# The Valkey and Dragonfly arms run in containers, so their RSS is each
# server's self-reported `used_memory_rss` from `INFO memory`, summed across
# Valkey shards (query_redis_rss_and_dbsize). The two sources have not been
# cross-checked against each other on the same process.
rss_kb_pid() {
  awk '/^VmRSS:/ {print $2}' "/proc/$1/status" 2>/dev/null || echo 0
}

snapshot_host() {
  local label="$1"
  local load_now freq_khz gov top_procs
  load_now="$(awk '{print $1}' /proc/loadavg)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  top_procs="$(ps -eo comm,%cpu --no-headers --sort=-%cpu | head -n 3 | awk '{printf "%s:%.1f%% ", $1, $2}' | sed 's/ $//')"
  python3 - "$label" "$load_now" "$freq_khz" "$gov" "$top_procs" >> "$WORKDIR/host_snapshots.jsonl" <<'PY'
import json, sys, time
label, load_now, freq_khz, gov, top_procs = sys.argv[1:]
print(json.dumps({
    "ts": round(time.time(), 2),
    "label": label,
    "loadavg_1m": float(load_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
    "governor": gov,
    "top_cpu": top_procs,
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

start_arm() {
  local arm="$1"
  if [[ "$arm" == "expanse" ]]; then
    taskset -c "$SERVER_CPUS" "$BIN_SERVER" serve \
      --bind 127.0.0.1 --port 16379 \
      >"$WORKDIR/expanse.log" 2>&1 &
    SERVER_PID=$!
    wait_port 16379 || { cat "$WORKDIR/expanse.log" >&2; exit 1; }
    ACTIVE_PORTS="16379"
  elif [[ "$arm" == "valkey" ]]; then
    ACTIVE_PORTS=""
    for i in $(seq 0 $((CORES - 1))); do
      local port=$((17000 + i))
      local cname="ekv-fair-valkey-${i}-$$"
      local cpu_id="${SERVER_CPU_ARR[$((i % ${#SERVER_CPU_ARR[@]}))]}"
      docker run -d --name "$cname" --network=host --cpuset-cpus="$cpu_id" \
        "$VALKEY_IMAGE" valkey-server --port "$port" --save "" --appendonly no --protected-mode no \
        >/dev/null
      CONTAINERS+=("$cname")
      if [[ -z "$ACTIVE_PORTS" ]]; then ACTIVE_PORTS="$port"; else ACTIVE_PORTS="${ACTIVE_PORTS},${port}"; fi
    done
    for i in $(seq 0 $((CORES - 1))); do wait_port $((17000 + i)); done
    if [[ ! -f "$WORKDIR/valkey_version.txt" ]]; then
      docker exec "${CONTAINERS[0]}" valkey-server --version > "$WORKDIR/valkey_version.txt" 2>&1 || true
    fi
  elif [[ "$arm" == "dragonfly" ]]; then
    local cname="ekv-fair-dragonfly-$$"
    # seccomp=unconfined lets Dragonfly use io_uring, which Docker's default
    # seccomp profile blocks. The Valkey containers and the expanse-kv host
    # process run without this relaxation; they do not use io_uring
    # (issue #146).
    docker run -d --name "$cname" --network=host \
      --security-opt seccomp=unconfined --ulimit memlock=-1 \
      --cpuset-cpus="$SERVER_CPUS" \
      "$DRAGONFLY_IMAGE" \
      --port=18379 --proactor_threads="$CORES" --dbfilename="" --bind=127.0.0.1 --logtostderr \
      >/dev/null
    CONTAINERS+=("$cname")
    wait_port 18379
    sleep 0.5
    if [[ ! -f "$WORKDIR/dragonfly_version.txt" ]]; then
      docker logs "$cname" > "$WORKDIR/dragonfly.log" 2>&1 || true
      grep -m1 -oE "df-v[0-9A-Za-z._-]+" "$WORKDIR/dragonfly.log" > "$WORKDIR/dragonfly_version.txt" || echo "unknown" > "$WORKDIR/dragonfly_version.txt"
      if grep -qi "IORing\|io_uring" "$WORKDIR/dragonfly.log"; then
        echo "io_uring" > "$WORKDIR/dragonfly_backend.txt"
      else
        echo "epoll_or_unknown" > "$WORKDIR/dragonfly_backend.txt"
      fi
    fi
    ACTIVE_PORTS="18379"
  fi
}

stop_arm() {
  local arm="$1"
  if [[ "$arm" == "expanse" && -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  elif [[ ${#CONTAINERS[@]} -gt 0 ]]; then
    docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
    CONTAINERS=()
  fi
}

sample_rss_and_dbsize() {
  local arm="$1"
  local ports="$2"
  sleep 0.3
  if [[ "$arm" == "expanse" ]]; then
    local r d
    r="$(rss_kb_pid "$SERVER_PID")"
    d="$(python3 -c 'import socket; s=socket.create_connection(("127.0.0.1",16379),timeout=5); s.sendall(b"*1\r\n$6\r\nDBSIZE\r\n"); d=s.recv(128).decode(); s.close(); print(int(d.strip().lstrip(":")))')"
    echo "$r $d"
  else
    query_redis_rss_and_dbsize "$ports"
  fi
}

# --- Phase A: Memory N + Value-Size Sweep (AGENTS.md §8.10) ---
if [[ "$SKIP_MEM_SWEEP" -eq 0 ]]; then
  echo "[bench] Running memory N + value-size sweep (50k/200k/500k/1M x 64B + 200k x 16B/256B)..."
  MEM_CELLS=("50000:64" "200000:16" "200000:64" "200000:256" "500000:64")
  for arm in expanse valkey dragonfly; do
    has_arm "$arm" || continue
    mkdir -p "$WORKDIR/$arm"
    for spec in "${MEM_CELLS[@]}"; do
      n="${spec%%:*}"
      vb="${spec##*:}"
      start_arm "$arm"
      taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
        --ports "$ACTIVE_PORTS" --n-keys "$n" --value-bytes "$vb" --conns 32 --populate-only \
        >/dev/null
      read -r rss_kb dbsize <<<"$(sample_rss_and_dbsize "$arm" "$ACTIVE_PORTS")"
      stop_arm "$arm"
      if [[ "$dbsize" -ne "$n" ]]; then
        echo "ERROR: [$arm] mem_sweep N=$n vb=$vb DBSIZE=$dbsize != $n" >&2
        exit 1
      fi
      bpk="$(awk -v r="$rss_kb" -v n="$n" 'BEGIN{printf "%.2f", (r*1024.0)/n}')"
      echo "[bench][mem][$arm] N=${n} val=${vb}B -> RSS=${rss_kb} KiB (${bpk} B/key)"
      echo "{\"n_keys\":${n},\"value_bytes\":${vb},\"rss_kib\":${rss_kb},\"bytes_per_key\":${bpk}}" >> "$WORKDIR/$arm/mem_sweep.jsonl"
    done
  done
fi

# --- Phase B: Interleaved Arm-Order Blocks (n = BLOCKS * REPS_PER_BLOCK) ---
BLOCK_ORDERS=(
  "expanse valkey dragonfly"
  "valkey dragonfly expanse"
  "dragonfly expanse valkey"
  "expanse dragonfly valkey"
)

TOTAL_OPS_P16=3200000
TOTAL_OPS_P64=6400000
if [[ "$N_KEYS" -le 200000 ]]; then
  TOTAL_OPS_P16=1200000
  TOTAL_OPS_P64=2400000
fi

snapshot_host "pre_campaign"

for b in $(seq 0 $((BLOCKS - 1))); do
  order="${BLOCK_ORDERS[$((b % ${#BLOCK_ORDERS[@]}))]}"
  seed_off=$((b * REPS_PER_BLOCK))
  echo "[bench] === Interleaved Block $((b + 1))/${BLOCKS} (order: ${order}, seed_offset=${seed_off}) ==="
  for arm in $order; do
    has_arm "$arm" || continue
    arm_bdir="$WORKDIR/$arm/block_${b}"
    mkdir -p "$arm_bdir"
    snapshot_host "block${b}_pre_${arm}"
    start_arm "$arm"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --conns 32 --populate-only \
      > "$arm_bdir/populate.json"
    read -r rss_kb dbsize <<<"$(sample_rss_and_dbsize "$arm" "$ACTIVE_PORTS")"
    if [[ "$dbsize" -ne "$N_KEYS" ]]; then
      echo "ERROR: [$arm] block $b DBSIZE=${dbsize} != N_KEYS=${N_KEYS}" >&2
      exit 1
    fi
    echo "$rss_kb" > "$arm_bdir/rss_kb.txt"
    if [[ "$b" -eq 0 ]]; then
      bpk="$(awk -v r="$rss_kb" -v n="$N_KEYS" 'BEGIN{printf "%.2f", (r*1024.0)/n}')"
      echo "{\"n_keys\":${N_KEYS},\"value_bytes\":64,\"rss_kib\":${rss_kb},\"bytes_per_key\":${bpk}}" >> "$WORKDIR/$arm/mem_sweep.jsonl"
    fi
    echo "[bench][b${b}][$arm] DBSIZE=${dbsize}, RSS=${rss_kb} KiB ($(awk -v r="$rss_kb" -v n="$N_KEYS" 'BEGIN{printf "%.1f", (r*1024.0)/n}') B/key)"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload read100 --conns 32 --pipeline 64 --total-ops "$TOTAL_OPS_P64" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/read100_c32_p64.json"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload read100 --conns 128 --pipeline 64 --total-ops "$TOTAL_OPS_P64" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/read100_c128_p64.json"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload rw95 --conns 32 --pipeline 16 --total-ops "$TOTAL_OPS_P16" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/rw95_c32_p16.json"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload rw95_zipf --conns 32 --pipeline 16 --total-ops "$TOTAL_OPS_P16" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/rw95_zipf_c32_p16.json"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload rw50 --conns 32 --pipeline 16 --total-ops "$TOTAL_OPS_P16" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/rw50_c32_p16.json"

    # prefix_scan times a full cursor sweep (SCAN from cursor 0 until the
    # server returns 0, MATCH org:0000:* COUNT 100), one connection per port,
    # all ports swept concurrently; the reported time is the slowest port.
    # It is not a single-call or seek latency (issue #146).
    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys "$N_KEYS" --skip-populate \
      --workload prefix_scan --replicates "$REPS_PER_BLOCK" \
      > "$arm_bdir/prefix_scan.json"

    taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
      --ports "$ACTIVE_PORTS" --n-keys 200000 --value-bytes 256 \
      --workload rw95 --conns 32 --pipeline 16 --total-ops "$TOTAL_OPS_P16" \
      --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
      > "$arm_bdir/rw95_256b_c32_p16.json"

    stop_arm "$arm"
    snapshot_host "block${b}_post_${arm}"
  done
done

snapshot_host "post_campaign"

LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
GIT_SHA_FULL="${GIT_SHA_ARG:-$(git rev-parse HEAD 2>/dev/null || echo unknown)}"
GIT_SHA_SHORT="${GIT_SHA_FULL:0:7}"
CPU_MODEL="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

python3 - "$WORKDIR" "$OUT_PREFIX" "$CORES" "$SERVER_CPUS" "$CLIENT_CPUS" "$N_KEYS" "$BLOCKS" "$REPS_PER_BLOCK" "$LOAD_PRE" "$LOAD_POST" "$GIT_SHA_FULL" "$GIT_SHA_SHORT" "$TREE_DIRTY" "$SERVER_SHA256" "$BENCH_SHA256" "$VALKEY_IMAGE" "$DRAGONFLY_IMAGE" "$CPU_MODEL" "$RAM_GIB" "$KERNEL" "$SCRIPT_DIR" "$ARMS" <<'PY'
import json, math, os, random, statistics, sys

(workdir, out_prefix, cores, server_cpus, client_cpus, n_keys, blocks,
 reps_per_block, load_pre, load_post, git_sha_full, git_sha_short, tree_dirty,
 server_sha256, bench_sha256, valkey_image, dragonfly_image,
 cpu_model, ram_gib, kernel, script_dir, arms_csv) = sys.argv[1:]
sys.path.insert(0, script_dir)
from verify_bench_reply_lengths import verify_raw_dir
requested_arms = [a.strip() for a in arms_csv.split(",") if a.strip()]
cores, n_keys, blocks, reps_per_block = int(cores), int(n_keys), int(blocks), int(reps_per_block)
total_reps = blocks * reps_per_block

def norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_ppf(p):
    # Acklam rational approximation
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
    lo = boot[max(0, min(B - 1, int(a1 * (B - 1))))]
    hi = boot[max(0, min(B - 1, int(a2 * (B - 1))))]
    return mean, lo, hi

def ratio_bca_ci_95(num_samples, den_samples, B=2000, seed=0x55551234):
    n = min(len(num_samples), len(den_samples))
    num_s, den_s = num_samples[:n], den_samples[:n]
    est = (sum(num_s) / n) / (sum(den_s) / n)
    if n < 2:
        return est, est, est
    rng = random.Random(seed)
    boot = []
    for _ in range(B):
        idxs = [rng.randrange(n) for _ in range(n)]
        nm = sum(num_s[i] for i in idxs)
        dm = sum(den_s[i] for i in idxs)
        boot.append(nm / dm)
    boot.sort()
    less = sum(1 for v in boot if v < est)
    z0 = norm_ppf(max(1, min(B - 1, less)) / B)
    jack = []
    s_num, s_den = sum(num_s), sum(den_s)
    for i in range(n):
        jack.append((s_num - num_s[i]) / (s_den - den_s[i]))
    jmean = sum(jack) / n
    num = sum((jmean - j) ** 3 for j in jack)
    den = sum((jmean - j) ** 2 for j in jack)
    acc = num / (6.0 * (den ** 1.5)) if den > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        return norm_cdf(z0 + (z0 + z) / denom) if abs(denom) > 1e-12 else norm_cdf(z)
    a1, a2 = adj(-1.959963984540054), adj(1.959963984540054)
    lo = boot[max(0, min(B - 1, int(a1 * (B - 1))))]
    hi = boot[max(0, min(B - 1, int(a2 * (B - 1))))]
    return est, lo, hi

cells = [
    ("read100_c32_p64", "100% GET uniform (32 conns, P=64, 64B)"),
    ("read100_c128_p64", "100% GET uniform (128 conns, P=64, 64B)"),
    ("rw95_c32_p16", "95/5 GET/SET uniform (32 conns, P=16, 64B)"),
    ("rw95_zipf_c32_p16", "95/5 GET/SET Zipfian s=0.99 equal-pipeline routed (32 conns, P=16, 64B)"),
    ("rw50_c32_p16", "50/50 GET/SET uniform (32 conns, P=16, 64B)"),
    ("rw95_256b_c32_p16", "95/5 GET/SET uniform overflow (32 conns, P=16, 256B)"),
    # Full cursor sweep, not single-call seek latency (issue #146).
    ("prefix_scan", "SCAN MATCH org:0000:* COUNT 100 (full sweep)"),
]

# Verify raw per-block reply-length sums before aggregation (AGENTS.md §8.1, §8.6).
# Each block uses its own --seed-offset, so comparisons are strictly per block
# across arms; Zipf workloads compare only between identical (driver, port_count).
reply_length_verification = verify_raw_dir(
    workdir,
    requested_arms,
    [cid for cid, _ in cells],
    blocks,
)

host_snapshots = []
snap_path = os.path.join(workdir, "host_snapshots.jsonl")
if os.path.exists(snap_path):
    with open(snap_path) as f:
        host_snapshots = [json.loads(line) for line in f if line.strip()]

report = {
    "gate": "fair_comparative_equal_core_v3",
    "preregistration": "results/phase3/fair_comparative_prereg.md",
    "reply_length_verification": reply_length_verification,
    "commit_full": git_sha_full,
    "commit": git_sha_short,
    "tree_dirty": bool(int(tree_dirty)),
    "binaries": {
        "expanse_kv_sha256": server_sha256,
        "fair_comparative_bench_sha256": bench_sha256,
    },
    "images": {
        "valkey": valkey_image,
        "dragonfly": dragonfly_image,
    },
    "hardware": f"{cpu_model} ({os.cpu_count()} logical CPUs, {ram_gib} GiB RAM, Linux {kernel})",
    "cores_per_arm": cores,
    "server_cpus": server_cpus,
    "client_cpus": client_cpus,
    "n_keys": n_keys,
    "blocks": blocks,
    "reps_per_block": reps_per_block,
    "replicates": total_reps,
    "loadavg_pre": float(load_pre),
    "loadavg_post": float(load_post),
    "host_snapshots": host_snapshots,
    "arms": {},
    "ratios": {},
    "verdicts": {},
}

for arm in ("expanse", "valkey", "dragonfly"):
    adir = os.path.join(workdir, arm)
    if not os.path.isdir(adir):
        continue
    pop_secs_list = []
    rss_list = []
    for b in range(blocks):
        bdir = os.path.join(adir, f"block_{b}")
        if not os.path.isdir(bdir):
            continue
        pop_secs_list.append(json.load(open(os.path.join(bdir, "populate.json")))["populate_secs"])
        rss_list.append(int(open(os.path.join(bdir, "rss_kb.txt")).read().strip()))
    rss_kb = int(round(statistics.mean(rss_list)))
    mem_sweep = []
    ms_path = os.path.join(adir, "mem_sweep.jsonl")
    if os.path.exists(ms_path):
        with open(ms_path) as f:
            mem_sweep = [json.loads(line) for line in f if line.strip()]
        mem_sweep.sort(key=lambda x: (x["value_bytes"], x["n_keys"]))
    entry = {
        "populate_secs_mean": round(statistics.mean(pop_secs_list), 3),
        "rss_kib": rss_kb,
        "rss_bytes_per_key": round((rss_kb * 1024.0) / n_keys, 2),
        "memory_sweep": mem_sweep,
        "cells": {},
    }
    if arm == "dragonfly":
        entry["image"] = dragonfly_image
        if os.path.exists(os.path.join(workdir, "dragonfly_backend.txt")):
            entry["io_backend"] = open(os.path.join(workdir, "dragonfly_backend.txt")).read().strip()
        if os.path.exists(os.path.join(workdir, "dragonfly_version.txt")):
            entry["version"] = open(os.path.join(workdir, "dragonfly_version.txt")).read().strip()
    if arm == "valkey":
        entry["image"] = valkey_image
        if os.path.exists(os.path.join(workdir, "valkey_version.txt")):
            entry["version"] = open(os.path.join(workdir, "valkey_version.txt")).read().strip()

    for cid, _ in cells:
        if cid == "prefix_scan":
            ms_all, kps_all = [], []
            keys_matched = 0
            for b in range(blocks):
                p = os.path.join(adir, f"block_{b}", f"{cid}.json")
                if os.path.exists(p):
                    d = json.load(open(p))
                    ms_all.extend(d["replicates_ms"])
                    keys_matched = d["keys_matched"]
                    kps_all.extend([keys_matched / (m / 1000.0) for m in d["replicates_ms"]])
            if ms_all:
                ms_m, ms_lo, ms_hi = bca_ci_95(ms_all, 2000, 0xA11CE)
                kps_m, kps_lo, kps_hi = bca_ci_95(kps_all, 2000, 0xB0B0)
                entry["cells"][cid] = {
                    "replicates": len(ms_all),
                    "keys_matched": keys_matched,
                    "sweep_ms_mean": round(ms_m, 3),
                    "sweep_ms_ci95_lo": round(ms_lo, 3),
                    "sweep_ms_ci95_hi": round(ms_hi, 3),
                    "keys_per_sec_mean": round(kps_m, 1),
                    "keys_per_sec_ci95_lo": round(kps_lo, 1),
                    "keys_per_sec_ci95_hi": round(kps_hi, 1),
                    "replicates_ms": ms_all,
                }
        else:
            qps_all, p50_all, p99_all, shares, reply_length_sums = [], [], [], [], []
            for b in range(blocks):
                p = os.path.join(adir, f"block_{b}", f"{cid}.json")
                if os.path.exists(p):
                    d = json.load(open(p))
                    qps_all.extend(d["replicates_qps"])
                    p50_all.extend(d["replicates_p50_us"])
                    p99_all.extend(d["replicates_p99_us"])
                    shares.append(d.get("hot_shard_share", 0.0))
                    if "checksum" in d:
                        reply_length_sums.append(d["checksum"])
            if qps_all:
                qm, qlo, qhi = bca_ci_95(qps_all, 2000, 0x12345678)
                p50m, _, _ = bca_ci_95(p50_all, 2000, 0x23456789)
                p99m, p99lo, p99hi = bca_ci_95(p99_all, 2000, 0x3456789A)
                entry["cells"][cid] = {
                    "replicates": len(qps_all),
                    "qps_mean": round(qm, 1),
                    "qps_ci95_lo": round(qlo, 1),
                    "qps_ci95_hi": round(qhi, 1),
                    "batch_p50_us_mean": round(p50m, 2),
                    "batch_p99_us_mean": round(p99m, 2),
                    "batch_p99_us_ci95_lo": round(p99lo, 2),
                    "batch_p99_us_ci95_hi": round(p99hi, 2),
                    "hot_shard_share": round(statistics.mean(shares), 4) if shares else 0.0,
                    "replicates_qps": qps_all,
                    "replicates_p99_us": p99_all,
                    "reply_length_sums": reply_length_sums,
                }
    report["arms"][arm] = entry

# Compute paired ratio BCa 95% CIs (expanse vs valkey, expanse vs dragonfly)
if "expanse" in report["arms"]:
    for cid, _ in cells:
        if cid not in report["arms"]["expanse"]["cells"]:
            continue
        report["ratios"][cid] = {}
        for comp in ("valkey", "dragonfly"):
            if comp not in report["arms"] or cid not in report["arms"][comp]["cells"]:
                continue
            if cid == "prefix_scan":
                # Speedup ratio = comp_ms / expanse_ms (>1 means expanse is faster)
                e_s = report["arms"]["expanse"]["cells"][cid]["replicates_ms"]
                c_s = report["arms"][comp]["cells"][cid]["replicates_ms"]
                r_m, r_lo, r_hi = ratio_bca_ci_95(c_s, e_s)
            else:
                # Throughput ratio = expanse_qps / comp_qps (>1 means expanse is faster)
                e_s = report["arms"]["expanse"]["cells"][cid]["replicates_qps"]
                c_s = report["arms"][comp]["cells"][cid]["replicates_qps"]
                r_m, r_lo, r_hi = ratio_bca_ci_95(e_s, c_s)
            report["ratios"][cid][f"expanse_vs_{comp}"] = {
                "ratio": round(r_m, 3),
                "ci95_lo": round(r_lo, 3),
                "ci95_hi": round(r_hi, 3),
            }

# Evaluate pre-registered gates (AGENTS.md §8.4, §8.7)
def verdict_floor(lo, hi, floor):
    if lo >= floor:
        return "PASS"
    if hi < floor:
        return "FAIL"
    return "INTERMEDIATE"

if "expanse" in report["arms"]:
    e_cells = report["arms"]["expanse"]["cells"]
    if "read100_c32_p64" in e_cells and "expanse_vs_dragonfly" in report["ratios"].get("read100_c32_p64", {}):
        r = report["ratios"]["read100_c32_p64"]["expanse_vs_dragonfly"]
        report["verdicts"]["G1_read100_vs_dragonfly_ge_1.25x"] = {
            "floor": 1.25, "ratio": r["ratio"], "ci95": [r["ci95_lo"], r["ci95_hi"]],
            "status": verdict_floor(r["ci95_lo"], r["ci95_hi"], 1.25),
        }
    if "rw95_zipf_c32_p16" in e_cells and "expanse_vs_valkey" in report["ratios"].get("rw95_zipf_c32_p16", {}):
        r = report["ratios"]["rw95_zipf_c32_p16"]["expanse_vs_valkey"]
        report["verdicts"]["G2_zipf_vs_valkey_ge_1.50x"] = {
            "floor": 1.50, "ratio": r["ratio"], "ci95": [r["ci95_lo"], r["ci95_hi"]],
            "status": verdict_floor(r["ci95_lo"], r["ci95_hi"], 1.50),
        }
    if "rw95_zipf_c32_p16" in e_cells and "expanse_vs_dragonfly" in report["ratios"].get("rw95_zipf_c32_p16", {}):
        r = report["ratios"]["rw95_zipf_c32_p16"]["expanse_vs_dragonfly"]
        report["verdicts"]["G3_zipf_vs_dragonfly_ge_1.50x"] = {
            "floor": 1.50, "ratio": r["ratio"], "ci95": [r["ci95_lo"], r["ci95_hi"]],
            "status": verdict_floor(r["ci95_lo"], r["ci95_hi"], 1.50),
        }
    if "prefix_scan" in e_cells and "expanse_vs_valkey" in report["ratios"].get("prefix_scan", {}):
        r = report["ratios"]["prefix_scan"]["expanse_vs_valkey"]
        report["verdicts"]["G4_prefix_scan_vs_valkey_ge_2.00x"] = {
            "floor": 2.00, "ratio": r["ratio"], "ci95": [r["ci95_lo"], r["ci95_hi"]],
            "status": verdict_floor(r["ci95_lo"], r["ci95_hi"], 2.00),
        }
    if "prefix_scan" in e_cells and "expanse_vs_dragonfly" in report["ratios"].get("prefix_scan", {}):
        r = report["ratios"]["prefix_scan"]["expanse_vs_dragonfly"]
        report["verdicts"]["G5_prefix_scan_vs_dragonfly_ge_5.00x"] = {
            "floor": 5.00, "ratio": r["ratio"], "ci95": [r["ci95_lo"], r["ci95_hi"]],
            "status": verdict_floor(r["ci95_lo"], r["ci95_hi"], 5.00),
        }
    if "valkey" in report["arms"] and "dragonfly" in report["arms"]:
        e_bpk = report["arms"]["expanse"]["rss_bytes_per_key"]
        v_bpk = report["arms"]["valkey"]["rss_bytes_per_key"]
        d_bpk = report["arms"]["dragonfly"]["rss_bytes_per_key"]
        report["verdicts"]["G6_rss_1m_lowest"] = {
            "expanse_bpk": e_bpk, "valkey_bpk": v_bpk, "dragonfly_bpk": d_bpk,
            "status": "PASS" if (e_bpk < v_bpk and e_bpk < d_bpk) else "FAIL",
        }

with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

lines = [
    f"# Fair Core-Isolated {cores}-Core Comparative Benchmark Report (v3)",
    "",
    f"**Hardware:** {report['hardware']}  ",
    f"**CPU Isolation:** Server pinned to `{server_cpus}` ({cores} physical cores); Client pinned to `{client_cpus}` ({cores} physical cores)  ",
    f"**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `{load_pre}`, post = `{load_post}` (per-arm snapshots + CPU freq recorded in JSON)  ",
    f"**Design:** `N = {n_keys:,}` prefix-structured keys, `replicates = {total_reps}` (`{blocks}` interleaved arm-order blocks × `{reps_per_block}` reps), BCa 95% CIs (2,000 resamples)  ",
    f"**Pre-registration:** [`results/phase3/fair_comparative_prereg.md`](fair_comparative_prereg.md)  ",
    f"**Provenance:** `(measured: {cpu_model}, {git_sha_short})` (`{git_sha_full}`, `expanse-kv` sha256 `{server_sha256[:16]}...`, tree_dirty=`{bool(int(tree_dirty))}`)",
    "",
    "## Memory Density & Bulk Populate (`N = 1,000,000`, `64 B` values)",
    "",
    "| Arm | Total RSS (MiB) | Bytes / Key | Populate (`100% SET`) | Version / Image Digest |",
    "| :--- | :---: | :---: | :---: | :--- |",
]

arm_labels = {
    "expanse": f"`expanse-kv` (1 proc, {cores} workers)",
    "valkey": f"`Valkey 8` ({cores} shards, 1/core)",
    "dragonfly": f"`Dragonfly` (1 proc, {cores} proactor threads)",
}

for arm in ("expanse", "valkey", "dragonfly"):
    if arm not in report["arms"]:
        continue
    a = report["arms"][arm]
    ver = a.get("version", "ordered radix trie")
    if arm == "dragonfly" and "io_backend" in a:
        ver = f"{ver} ({a['io_backend']})"
    pop_s = a["populate_secs_mean"]
    pop_mops = (n_keys / pop_s) / 1e6 if pop_s > 0 else 0.0
    lines.append(f"| {arm_labels[arm]} | `{a['rss_kib']/1024.0:.1f}` | `{a['rss_bytes_per_key']:.1f}` | `{pop_mops:.2f} Mops/s` (`{pop_s:.2f}s`) | {ver} (workload: `populate_1m_set`) |")

# Memory sweep table (AGENTS.md §8.10)
if any(report["arms"][a].get("memory_sweep") for a in report["arms"]):
    lines += [
        "",
        "## Memory Sweep Across `N` and Value Size (`AGENTS.md` §8.10)",
        "",
        "| `N` | Value Bytes | `expanse-kv` (`B/key`) | `Valkey 8` (`B/key`) | `Dragonfly` (`B/key`) |",
        "| :---: | :---: | :---: | :---: | :---: |",
    ]
    sweep_keys = sorted({(m["value_bytes"], m["n_keys"]) for a in report["arms"].values() for m in a.get("memory_sweep", [])})
    for vb, nk in sweep_keys:
        vals = []
        for arm in ("expanse", "valkey", "dragonfly"):
            m = next((x for x in report["arms"].get(arm, {}).get("memory_sweep", []) if x["n_keys"] == nk and x["value_bytes"] == vb), None)
            vals.append(f"`{m['bytes_per_key']:.1f}`" if m else "—")
        lines.append(f"| `{nk:,}` | `{vb}` | {vals[0]} | {vals[1]} | {vals[2]} |")

lines += [
    "",
    "## Point-Lookup & Mixed Workloads",
    "",
    "| Workload | Arm | QPS Mean (BCa 95% CI) | Batch p50 (`us`) | Batch p99 (`us`, BCa 95% CI) |",
    "| :--- | :--- | :---: | :---: | :---: |",
]

for cid, label in cells[:-1]:
    for arm in ("expanse", "valkey", "dragonfly"):
        if arm not in report["arms"] or cid not in report["arms"][arm]["cells"]:
            continue
        c = report["arms"][arm]["cells"][cid]
        q_m = c["qps_mean"] / 1e6
        q_lo = c["qps_ci95_lo"] / 1e6
        q_hi = c["qps_ci95_hi"] / 1e6
        extra = ""
        if cid == "rw95_zipf_c32_p16" and arm == "valkey" and c.get("hot_shard_share", 0) > 0:
            extra = f" (hot shard `{c['hot_shard_share']*100:.1f}%`)"
        lines.append(
            f"| {label} | {arm_labels[arm]}{extra} | **`{q_m:.3f} Mops/s`** `[{q_lo:.3f}, {q_hi:.3f}]` | `{c['batch_p50_us_mean']:.2f}` | `{c['batch_p99_us_mean']:.2f}` `[{c['batch_p99_us_ci95_lo']:.2f}, {c['batch_p99_us_ci95_hi']:.2f}]` |"
        )

lines += [
    "",
    "## Prefix Scan (`SCAN MATCH org:0000:* COUNT 100`, Full Sweep)",
    "",
    "| Arm | Keys Matched | Sweep Latency Mean (BCa 95% CI) | Scan Rate (`keys/s`) |",
    "| :--- | :---: | :---: | :---: |",
]

for arm in ("expanse", "valkey", "dragonfly"):
    if arm not in report["arms"] or "prefix_scan" not in report["arms"][arm]["cells"]:
        continue
    c = report["arms"][arm]["cells"]["prefix_scan"]
    lines.append(
        f"| {arm_labels[arm]} | `{c['keys_matched']:,}` | **`{c['sweep_ms_mean']:.3f} ms`** `[{c['sweep_ms_ci95_lo']:.3f}, {c['sweep_ms_ci95_hi']:.3f}]` | `{c['keys_per_sec_mean']:,.0f}` |"
    )

lines += [
    "",
    "## Paired Ratio BCa 95% CIs (`expanse-kv` / Comparator)",
    "",
    "| Workload | `expanse-kv / Valkey 8` (BCa 95% CI) | `expanse-kv / Dragonfly` (BCa 95% CI) |",
    "| :--- | :---: | :---: |",
]

for cid, label in cells:
    if cid not in report["ratios"]:
        continue
    rv = report["ratios"][cid].get("expanse_vs_valkey")
    rd = report["ratios"][cid].get("expanse_vs_dragonfly")
    sv = f"`{rv['ratio']:.2f}x` `[{rv['ci95_lo']:.2f}, {rv['ci95_hi']:.2f}]`" if rv else "—"
    sd = f"`{rd['ratio']:.2f}x` `[{rd['ci95_lo']:.2f}, {rd['ci95_hi']:.2f}]`" if rd else "—"
    lines.append(f"| {label} | {sv} | {sd} |")

if report["verdicts"]:
    lines += [
        "",
        "## Pre-Registered Gate Verdicts (`AGENTS.md` §8.4, §8.7)",
        "",
        "| Gate | Floor | Measured (BCa 95% CI) | Verdict |",
        "| :--- | :---: | :---: | :---: |",
    ]
    for gname, g in report["verdicts"].items():
        if "ratio" in g:
            lines.append(f"| `{gname}` | `>= {g['floor']:.2f}x` | `{g['ratio']:.2f}x` `[{g['ci95'][0]:.2f}, {g['ci95'][1]:.2f}]` | **`{g['status']}`** |")
        else:
            lines.append(f"| `{gname}` | lowest RSS at 1M | `{g['expanse_bpk']:.1f}` vs `{g['valkey_bpk']:.1f}` / `{g['dragonfly_bpk']:.1f} B/key` | **`{g['status']}`** |")

lines += [
    "",
    "## Reply-Length Sum Verification (`AGENTS.md` §8.1, §8.6)",
    "",
    f"- **Status:** **`{reply_length_verification['status']}`**",
    "- **Metric:** `reply_length_sum` (wrapping sum of parsed RESP reply payload byte lengths; proves reply counts and payload sizes per block at equal `--seed-offset`, not payload contents).",
]
if reply_length_verification["not_comparable"]:
    lines.append("- **Not comparable across drivers:**")
    for note in reply_length_verification["not_comparable"]:
        lines.append(f"  - {note}")
if reply_length_verification["unrun"]:
    lines.append("- **Missing / unparsable / uncompared (`UNRUN`):**")
    for u in reply_length_verification["unrun"]:
        lines.append(f"  - {u}")
if reply_length_verification["mismatches"]:
    lines.append("- **Mismatches (`FAIL`):**")
    for m in reply_length_verification["mismatches"]:
        lines.append(f"  - {m}")

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(lines) + "\n")

print(f"[bench] Wrote {out_prefix}.json and {out_prefix}.md")
if reply_length_verification["status"] != "PASS":
    reasons = reply_length_verification["mismatches"] + reply_length_verification["unrun"]
    raise SystemExit(
        f"{reply_length_verification['status']}: benchmark reply_length_sum verification did not pass "
        f"(report written with status {reply_length_verification['status']}): "
        + "; ".join(reasons)
    )
PY
