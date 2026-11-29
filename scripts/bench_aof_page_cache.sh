#!/usr/bin/env bash
# Interleaved 2-arm before/after benchmark for #84 (PR #94):
#   1. before (15964b7) — user-space 256 KiB BufWriter flushed on fill/always/timer
#   2. after  (e817546) — BufWriter flushed to OS page cache once per coalesced commit batch
# across rw50 (32C, P=16, N=50k) under fsync=everysec, no, always, off,
# plus rw50 (32C, P=1, N=50k) under fsync=everysec, no, and dedicated untimed
# AOF-fd write(2) syscall counter runs (strace -f -P <aof_path> -c -e trace=write).
#
# Pre-registration: results/phase4/aof_page_cache_prereg.md
#
# Usage:
#   scripts/bench_aof_page_cache.sh [options]
#     --server-cpus <list>    CPU list for server arm (default: 0-7)
#     --client-cpus <list>    CPU list for client driver (default: 8-15)
#     --aof-dir <path>        Directory on a real block device for AOF files
#     --volume-info <text>    Block device IOPS/throughput description (e.g. "gp3 3000 IOPS 125 MiB/s")
#     --blocks <B>            Interleaved arm-order blocks (default: 4)
#     --reps-per-block <R>    Replicates per block per cell (default: 5; total = B*R = 20)
#     --max-discards <D>      Max discarded blocks before aborting UNRUN (default: 2)
#     --out-prefix <path>     Output prefix for .json and .md
#                             (default: results/quick/aof_page_cache_bench)
#     --allow-dirty           Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
VOLUME_INFO="unspecified"
BLOCKS=4
REPS_PER_BLOCK=5
MAX_DISCARDS=2
OUT_PREFIX="results/quick/aof_page_cache_bench"
ALLOW_DIRTY=0

BEFORE_SHA="15964b728a0f6655d8271ce461b26946f9e926ea"
AFTER_SHA="e81754622a5093a9a1183a8d19f18ba5ac386fc0"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --volume-info) VOLUME_INFO="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --max-discards) MAX_DISCARDS="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

mkdir -p "$(dirname "$OUT_PREFIX")"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/expanse-kv-aof-pc-bench.XXXXXX")"
if [[ -z "$AOF_DIR" ]]; then
  AOF_DIR="$WORKDIR/aof"
fi
mkdir -p "$AOF_DIR"
SERVER_PID=""
CLIENT_PID=""

cleanup() {
  if [[ -n "$CLIENT_PID" ]]; then
    kill "$CLIENT_PID" 2>/dev/null || true
    wait "$CLIENT_PID" 2>/dev/null || true
  fi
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

# Verify AOF directory is on a real block device (not tmpfs) and has >= 20 GiB free.
AOF_FSTYPE="$(stat -f -c %T "$AOF_DIR")"
if [[ "$AOF_FSTYPE" == "tmpfs" || "$AOF_FSTYPE" == "ramfs" ]]; then
  echo "ERROR: AOF directory $AOF_DIR is on $AOF_FSTYPE; real block device required." >&2
  exit 1
fi
check_free_gib() {
  df -BG --output=avail "$AOF_DIR" | tail -n1 | tr -dc '0-9'
}
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt 20 ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on $AOF_DIR (minimum 20 GiB required)." >&2
  exit 1
fi

# Pre-run idle check (total loadavg[0] < nproc / 2 before starting session).
NPROC="$(nproc)"
LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
MAX_PRE_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
echo "[aof-pc] Pre-run idle check: load=${LOAD_PRE} (< ${MAX_PRE_LOAD}), free=${FREE_GIB} GiB, fs=${AOF_FSTYPE}"
if awk -v l="$LOAD_PRE" -v m="$MAX_PRE_LOAD" 'BEGIN { exit !(l >= m) }'; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_PRE_LOAD}; aborting." >&2
  exit 1
fi

# Verify both pinned SHAs exist locally before building.
git rev-parse --verify "${BEFORE_SHA}^{commit}" >/dev/null
git rev-parse --verify "${AFTER_SHA}^{commit}" >/dev/null

# Build before server + shared client binary from BEFORE_SHA (15964b7),
# and after server binary from AFTER_SHA (e817546).
mkdir -p "$WORKDIR/bins"
build_arm() {
  local name="$1"
  local sha="$2"
  local with_client="$3"
  echo "[aof-pc] Building ${name} (${sha:0:7})..."
  local wt="$WORKDIR/wt_${name}"
  git worktree add --detach -q "$wt" "$sha"
  if [[ "$with_client" -eq 1 ]]; then
    (cd "$wt" && cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench >/dev/null)
    cp "$wt/target/release/fair_comparative_bench" "$WORKDIR/bins/fair_comparative_bench"
  else
    (cd "$wt" && cargo build --release --locked --bin expanse-kv >/dev/null)
  fi
  cp "$wt/target/release/expanse-kv" "$WORKDIR/bins/expanse_${name}"
  git worktree remove --force "$wt"
}

build_arm "before" "$BEFORE_SHA" 1
build_arm "after" "$AFTER_SHA" 0

BIN_BENCH="$WORKDIR/bins/fair_comparative_bench"
SHA_BEFORE_BIN="$(sha256sum "$WORKDIR/bins/expanse_before" | awk '{print $1}')"
SHA_AFTER_BIN="$(sha256sum "$WORKDIR/bins/expanse_after" | awk '{print $1}')"
SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"

wait_port() {
  local port="$1"
  for _ in $(seq 1 100); do
    if (echo >"/dev/tcp/127.0.0.1/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: port ${port} did not open in time" >&2
  return 1
}

# Record host snapshot and return 0 if clean, 1 if any non-target process > 50% CPU
# or free disk < 20 GiB. Target PIDs (server, client, self) are explicitly excluded.
snapshot_host() {
  local label="$1"
  local ignore_csv="$2"
  local load_now freq_khz gov free_now
  load_now="$(awk '{print $1}' /proc/loadavg)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  free_now="$(check_free_gib)"
  local top_out
  top_out="$(top -bn2 -d 0.2 -o %CPU 2>/dev/null || true)"
  python3 - "$label" "$load_now" "$freq_khz" "$gov" "$free_now" "$ignore_csv" "$WORKDIR/host_snapshots.jsonl" <<PY
import json, sys, time

label, load_now, freq_khz, gov, free_now, ignore_csv, out_path = sys.argv[1:]
ignore = {int(x) for x in ignore_csv.split(",") if x.strip().isdigit()}
top_lines = """${top_out}""".splitlines()

iter_idx = 0
foreign = []
for line in top_lines:
    s = line.strip()
    if s.startswith("PID "):
        iter_idx += 1
        continue
    if iter_idx != 2 or not s:
        continue
    parts = s.split()
    if len(parts) < 12 or not parts[0].isdigit():
        continue
    pid = int(parts[0])
    cmd = parts[11]
    if pid in ignore or cmd == "top":
        continue
    try:
        cpu = float(parts[8].replace(",", "."))
    except ValueError:
        continue
    foreign.append((cpu, pid, cmd))

foreign.sort(reverse=True)
max_foreign = foreign[0][0] if foreign else 0.0
top3 = " ".join(f"{cmd}({pid}):{cpu:.1f}%" for cpu, pid, cmd in foreign[:3])
rec = {
    "ts": round(time.time(), 2),
    "label": label,
    "loadavg_1m": float(load_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
    "governor": gov,
    "free_gib": int(free_now),
    "foreign_max_cpu": round(max_foreign, 1),
    "foreign_top": top3,
}
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")

if int(free_now) < 20 or max_foreign > 50.0:
    sys.exit(1)
PY
}

# Cells: "<cid>|<mode>|<pipeline>|<total_ops>"
CELLS=(
  "rw50_p16_everysec|everysec|16|400000"
  "rw50_p16_no|no|16|400000"
  "rw50_p16_always|always|16|30000"
  "rw50_p16_off|off|16|400000"
  "rw50_p1_everysec|everysec|1|40000"
  "rw50_p1_no|no|1|40000"
)

BLOCK_ORDERS=(
  "before after"
  "after before"
  "before after"
  "after before"
)

DISCARDS=0
RUN_STATUS="OK"
DISCARD_LOG="$WORKDIR/discards.jsonl"
: > "$DISCARD_LOG"

snapshot_host "pre_campaign" "$$" || true

b=0
while [[ "$b" -lt "$BLOCKS" ]]; do
  order="${BLOCK_ORDERS[$((b % ${#BLOCK_ORDERS[@]}))]}"
  block_clean=1
  echo "[aof-pc] === Block $((b + 1))/${BLOCKS} (order: ${order}, discards=${DISCARDS}/${MAX_DISCARDS}) ==="

  for arm in $order; do
    bin="$WORKDIR/bins/expanse_${arm}"
    if ! snapshot_host "block${b}_pre_${arm}" "$$"; then
      echo "[aof-pc] Foreign load or low disk detected before block ${b}/${arm}; discarding block." >&2
      block_clean=0
      break
    fi

    for spec in "${CELLS[@]}"; do
      IFS='|' read -r cid mode pipe ops <<< "$spec"
      mkdir -p "$WORKDIR/raw/${arm}/block_${b}/${cid}"

      for r in $(seq 0 $((REPS_PER_BLOCK - 1))); do
        seed_off=$((b * REPS_PER_BLOCK + r))
        aof_file="$AOF_DIR/aof_${arm}_${cid}_b${b}_r${r}.aof"
        rm -f "$aof_file"

        if [[ "$mode" == "off" ]]; then
          taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 --workers 8 >"$WORKDIR/srv.log" 2>&1 &
        else
          taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 --workers 8 --aof "$aof_file" --fsync "$mode" >"$WORKDIR/srv.log" 2>&1 &
        fi
        SERVER_PID=$!
        wait_port 16389 || { cat "$WORKDIR/srv.log" >&2; exit 1; }

        taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
          --ports 16389 --n-keys 50000 --value-bytes 64 \
          --workload rw50 --conns 32 --pipeline "$pipe" --total-ops "$ops" \
          --replicates 1 --seed-offset "$seed_off" \
          > "$WORKDIR/raw/${arm}/block_${b}/${cid}/rep_${r}.json" &
        CLIENT_PID=$!

        if [[ "$r" -eq 0 ]]; then
          if ! snapshot_host "block${b}_mid_${arm}_${cid}" "$$,${SERVER_PID},${CLIENT_PID}"; then
            echo "[aof-pc] Foreign load or low disk detected mid block ${b}/${arm}/${cid}; discarding block." >&2
            block_clean=0
          fi
        fi

        wait "$CLIENT_PID"
        CLIENT_PID=""
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
        SERVER_PID=""
        rm -f "$aof_file"

        if [[ "$block_clean" -eq 0 ]]; then
          break
        fi
      done
      if [[ "$block_clean" -eq 0 ]]; then
        break
      fi
    done

    if [[ "$block_clean" -eq 1 ]]; then
      if ! snapshot_host "block${b}_post_${arm}" "$$"; then
        echo "[aof-pc] Foreign load or low disk detected post block ${b}/${arm}; discarding block." >&2
        block_clean=0
      fi
    fi

    if [[ "$block_clean" -eq 0 ]]; then
      break
    fi
  done

  if [[ "$block_clean" -eq 0 ]]; then
    DISCARDS=$((DISCARDS + 1))
    echo "{\"block\": ${b}, \"discard_num\": ${DISCARDS}}" >> "$DISCARD_LOG"
    rm -rf "$WORKDIR/raw/before/block_${b}" "$WORKDIR/raw/after/block_${b}"
    if [[ "$DISCARDS" -gt "$MAX_DISCARDS" ]]; then
      echo "[aof-pc] Exceeded max discards (${MAX_DISCARDS}); marking run UNRUN." >&2
      RUN_STATUS="UNRUN"
      break
    fi
    continue
  fi

  b=$((b + 1))
done

# Dedicated untimed AOF-fd write(2) syscall counter runs (strace -f -P <aof_path> -c -e trace=write).
SYSCALL_JSON="$WORKDIR/syscalls.json"
echo "{}" > "$SYSCALL_JSON"
if [[ "$RUN_STATUS" == "OK" ]] && command -v strace >/dev/null 2>&1; then
  for arm in before after; do
    bin="$WORKDIR/bins/expanse_${arm}"
    for sc_spec in "p16|16|40000" "p1|1|10000"; do
      IFS='|' read -r sc_label sc_pipe sc_ops <<< "$sc_spec"
      aof_file="$AOF_DIR/aof_strace_${arm}_${sc_label}.aof"
      strace_out="$WORKDIR/strace_${arm}_${sc_label}.txt"
      rm -f "$aof_file" "$strace_out"

      taskset -c "$SERVER_CPUS" strace -f -P "$aof_file" -c -e trace=write -o "$strace_out" \
        "$bin" serve --bind 127.0.0.1 --port 16389 --workers 8 --aof "$aof_file" --fsync everysec \
        >"$WORKDIR/srv_strace.log" 2>&1 &
      SERVER_PID=$!
      wait_port 16389 || { cat "$WORKDIR/srv_strace.log" >&2; exit 1; }

      taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
        --ports 16389 --n-keys 50000 --value-bytes 64 \
        --workload rw50 --conns 32 --pipeline "$sc_pipe" --total-ops "$sc_ops" \
        --replicates 1 --seed-offset 900 \
        > "$WORKDIR/strace_bench_${arm}_${sc_label}.json"

      kill -INT "$SERVER_PID" 2>/dev/null || kill "$SERVER_PID" 2>/dev/null || true
      wait "$SERVER_PID" 2>/dev/null || true
      SERVER_PID=""
      rm -f "$aof_file"

      python3 - "$SYSCALL_JSON" "$arm" "$sc_label" "$sc_ops" "$strace_out" <<'PY'
import json, re, sys

out_path, arm, label, total_ops, strace_path = sys.argv[1:]
total_ops = int(total_ops)
est_sets = total_ops // 2
write_calls = 0
with open(strace_path, "r", encoding="utf-8", errors="replace") as f:
    text = f.read()
for line in text.splitlines():
    m = re.search(r"\b(\d+)\s+(?:\d+\s+)?write\s*$", line.strip())
    if m:
        write_calls = int(m.group(1))
        break
with open(out_path, "r", encoding="utf-8") as f:
    data = json.load(f)
data.setdefault(arm, {})[label] = {
    "total_ops": total_ops,
    "approx_sets": est_sets,
    "aof_fd_write_calls": write_calls,
    "write_calls_per_set": round(write_calls / est_sets, 4) if est_sets > 0 else 0.0,
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)
PY
    done
  done
fi

LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
CPU_MODEL="$(awk -F: '/model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo)"
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

# Aggregate raw replicate JSONs, verify per-replicate reply_length_sum across arms,
# compute BCa 95% + 4-block t intervals, and write both JSON and Markdown reports.
python3 - "$WORKDIR" "$OUT_PREFIX" "$BLOCKS" "$REPS_PER_BLOCK" "$MAX_DISCARDS" "$DISCARDS" "$RUN_STATUS" \
  "$BEFORE_SHA" "$AFTER_SHA" "$SHA_BEFORE_BIN" "$SHA_AFTER_BIN" "$SHA_CLIENT_BIN" \
  "$CPU_MODEL" "$NPROC" "$RAM_GIB" "$KERNEL" "$AOF_FSTYPE" "$VOLUME_INFO" \
  "$SERVER_CPUS" "$CLIENT_CPUS" "$LOAD_PRE" "$LOAD_POST" "$TREE_DIRTY" <<'PY'
import json, math, os, random, statistics, sys

(workdir, out_prefix, blocks, reps_per_block, max_discards, discards, run_status,
 before_sha, after_sha, sha_before_bin, sha_after_bin, sha_client_bin,
 cpu_model, nproc, ram_gib, kernel, aof_fstype, volume_info,
 server_cpus, client_cpus, load_pre, load_post, tree_dirty) = sys.argv[1:]
blocks, reps_per_block, max_discards, discards, nproc = (
    int(blocks), int(reps_per_block), int(max_discards), int(discards), int(nproc)
)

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
    if p > phigh:
        q = math.sqrt(-2.0 * math.log(1.0 - p))
        return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5]) / ((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1.0)
    q = p - 0.5
    r = q * q
    return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r+a[5])*q / (((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r+1.0)

def bca_ci_95(samples, B=2000, seed=0x12345678):
    n = len(samples)
    if n == 0:
        return 0.0, 0.0, 0.0
    est = sum(samples) / n
    if n < 2 or max(samples) == min(samples):
        return est, est, est
    rng = random.Random(seed)
    boot = sorted(sum(samples[rng.randrange(n)] for _ in range(n)) / n for _ in range(B))
    less = sum(1 for v in boot if v < est)
    z0 = norm_ppf(max(1, min(B - 1, less)) / B)
    s_tot = sum(samples)
    jack = [(s_tot - samples[i]) / (n - 1) for i in range(n)]
    jmean = sum(jack) / n
    num = sum((jmean - j) ** 3 for j in jack)
    den = sum((jmean - j) ** 2 for j in jack)
    acc = num / (6.0 * (den ** 1.5)) if den > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        return norm_cdf(z0 + (z0 + z) / denom) if abs(denom) > 1e-12 else norm_cdf(z)
    a1, a2 = adj(-1.959963984540054), adj(1.959963984540054)
    return est, boot[max(0, min(B - 1, int(a1 * (B - 1))))], boot[max(0, min(B - 1, int(a2 * (B - 1))))]

def ratio_bca_ci_95(num_s, den_s, B=2000, seed=0x55551234):
    n = min(len(num_s), len(den_s))
    if n == 0:
        return 0.0, 0.0, 0.0
    num_s, den_s = num_s[:n], den_s[:n]
    est = (sum(num_s) / n) / (sum(den_s) / n)
    if n < 2:
        return est, est, est
    rng = random.Random(seed)
    boot = sorted(
        (sum(num_s[i] for i in idxs) / sum(den_s[i] for i in idxs))
        for idxs in ([rng.randrange(n) for _ in range(n)] for _ in range(B))
    )
    less = sum(1 for v in boot if v < est)
    z0 = norm_ppf(max(1, min(B - 1, less)) / B)
    sn, sd = sum(num_s), sum(den_s)
    jack = [(sn - num_s[i]) / (sd - den_s[i]) for i in range(n)]
    jmean = sum(jack) / n
    num = sum((jmean - j) ** 3 for j in jack)
    den = sum((jmean - j) ** 2 for j in jack)
    acc = num / (6.0 * (den ** 1.5)) if den > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        return norm_cdf(z0 + (z0 + z) / denom) if abs(denom) > 1e-12 else norm_cdf(z)
    a1, a2 = adj(-1.959963984540054), adj(1.959963984540054)
    return est, boot[max(0, min(B - 1, int(a1 * (B - 1))))], boot[max(0, min(B - 1, int(a2 * (B - 1))))]

T_CRIT_95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571}
def block_t_ci_95(vals):
    k = len(vals)
    if k == 0:
        return 0.0, 0.0, 0.0
    m = sum(vals) / k
    if k < 2:
        return m, m, m
    sd = statistics.stdev(vals)
    t_val = T_CRIT_95.get(k - 1, 1.96)
    half = t_val * sd / math.sqrt(k)
    return m, m - half, m + half

cells = [
    ("rw50_p16_everysec", "rw50 P=16, fsync=everysec"),
    ("rw50_p16_no", "rw50 P=16, fsync=no"),
    ("rw50_p16_always", "rw50 P=16, fsync=always (control; EBS IOPS caveat)"),
    ("rw50_p16_off", "rw50 P=16, fsync=off (control)"),
    ("rw50_p1_everysec", "rw50 P=1, fsync=everysec"),
    ("rw50_p1_no", "rw50 P=1, fsync=no"),
]

# Verify per-replicate reply_length_sum across before and after on raw files.
rls_mismatches, rls_unrun = [], []
arms_data = {"before": {}, "after": {}}

if run_status == "OK":
    for cid, _ in cells:
        for arm in ("before", "after"):
            arms_data[arm][cid] = {"qps": [], "p50": [], "p99": [], "block_qps": [], "block_p99": []}
        for b in range(blocks):
            b_qps = {"before": [], "after": []}
            b_p99 = {"before": [], "after": []}
            for r in range(reps_per_block):
                pair_cs = {}
                for arm in ("before", "after"):
                    p = os.path.join(workdir, "raw", arm, f"block_{b}", cid, f"rep_{r}.json")
                    if not os.path.exists(p):
                        rls_unrun.append(f"{cid} block_{b} rep_{r}/{arm}: missing raw file")
                        continue
                    try:
                        with open(p, "r", encoding="utf-8") as f:
                            d = json.load(f)
                    except (OSError, json.JSONDecodeError) as exc:
                        rls_unrun.append(f"{cid} block_{b} rep_{r}/{arm}: unparsable ({exc})")
                        continue
                    cs = d.get("checksum")
                    if not isinstance(cs, int) or isinstance(cs, bool) or cs == 0:
                        rls_mismatches.append(f"{cid} block_{b} rep_{r}/{arm}: zero/missing reply_length_sum ({cs!r})")
                    else:
                        pair_cs[arm] = cs
                    arms_data[arm][cid]["qps"].extend(d["replicates_qps"])
                    arms_data[arm][cid]["p50"].extend(d["replicates_p50_us"])
                    arms_data[arm][cid]["p99"].extend(d["replicates_p99_us"])
                    b_qps[arm].extend(d["replicates_qps"])
                    b_p99[arm].extend(d["replicates_p99_us"])
                if len(pair_cs) == 2 and pair_cs["before"] != pair_cs["after"]:
                    rls_mismatches.append(f"{cid} block_{b} rep_{r}: reply_length_sum mismatch {pair_cs}")
            for arm in ("before", "after"):
                if b_qps[arm]:
                    arms_data[arm][cid]["block_qps"].append(statistics.mean(b_qps[arm]))
                    arms_data[arm][cid]["block_p99"].append(statistics.mean(b_p99[arm]))

if rls_mismatches:
    verify_status = "FAIL"
elif run_status != "OK" or rls_unrun:
    verify_status = "UNRUN"
else:
    verify_status = "PASS"

syscalls = {}
sc_path = os.path.join(workdir, "syscalls.json")
if os.path.exists(sc_path):
    with open(sc_path, "r", encoding="utf-8") as f:
        syscalls = json.load(f)

snapshots = []
snap_path = os.path.join(workdir, "host_snapshots.jsonl")
if os.path.exists(snap_path):
    with open(snap_path, "r", encoding="utf-8") as f:
        snapshots = [json.loads(line) for line in f if line.strip()]

report = {
    "benchmark": "aof_page_cache_flush_pr94",
    "preregistration": "results/phase4/aof_page_cache_prereg.md",
    "status": verify_status,
    "hardware": f"{cpu_model} ({nproc} logical CPUs, {ram_gib} GiB RAM, Linux {kernel}, {aof_fstype}, volume: {volume_info})",
    "server_cpus": server_cpus,
    "client_cpus": client_cpus,
    "loadavg_pre": float(load_pre),
    "loadavg_post": float(load_post),
    "tree_dirty": bool(int(tree_dirty)),
    "blocks": blocks,
    "reps_per_block": reps_per_block,
    "discards": discards,
    "max_discards": max_discards,
    "arms": {
        "before": {"sha": before_sha, "bin_sha256": sha_before_bin},
        "after": {"sha": after_sha, "bin_sha256": sha_after_bin},
        "client": {"sha": before_sha, "bin_sha256": sha_client_bin},
    },
    "reply_length_verification": {
        "metric": "reply_length_sum",
        "scope": "proves reply counts and payload byte lengths only, not payload contents",
        "status": verify_status,
        "mismatches": rls_mismatches,
        "unrun": rls_unrun,
    },
    "cells": {},
    "untimed_aof_fd_syscalls": syscalls,
    "host_snapshots": snapshots,
}

if verify_status != "UNRUN":
    for cid, _ in cells:
        b_q, a_q = arms_data["before"][cid]["qps"], arms_data["after"][cid]["qps"]
        b_p99, a_p99 = arms_data["before"][cid]["p99"], arms_data["after"][cid]["p99"]
        b_bq, a_bq = arms_data["before"][cid]["block_qps"], arms_data["after"][cid]["block_qps"]
        if not b_q or not a_q:
            continue
        bm, blo, bhi = bca_ci_95(b_q)
        am, alo, ahi = bca_ci_95(a_q)
        rm, rlo, rhi = ratio_bca_ci_95(a_q, b_q)
        b_ratios = [a_bq[i] / b_bq[i] for i in range(min(len(a_bq), len(b_bq)))]
        trm, trlo, trhi = block_t_ci_95(b_ratios)
        bp99m, bp99lo, bp99hi = bca_ci_95(b_p99)
        ap99m, ap99lo, ap99hi = bca_ci_95(a_p99)
        report["cells"][cid] = {
            "n": len(a_q),
            "before_qps_mean": round(bm, 1),
            "before_qps_bca95": [round(blo, 1), round(bhi, 1)],
            "after_qps_mean": round(am, 1),
            "after_qps_bca95": [round(alo, 1), round(ahi, 1)],
            "ratio_after_over_before_bca95": [round(rm, 4), round(rlo, 4), round(rhi, 4)],
            "ratio_after_over_before_block_t95": [round(trm, 4), round(trlo, 4), round(trhi, 4)],
            "before_p99_us_mean": round(bp99m, 2),
            "before_p99_us_bca95": [round(bp99lo, 2), round(bp99hi, 2)],
            "after_p99_us_mean": round(ap99m, 2),
            "after_p99_us_bca95": [round(ap99lo, 2), round(ap99hi, 2)],
            "replicates_before_qps": b_q,
            "replicates_after_qps": a_q,
            "replicates_before_p99_us": b_p99,
            "replicates_after_p99_us": a_p99,
        }

with open(f"{out_prefix}.json", "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)

lines = [
    "# Page-Cache AOF Batch Flush (`#84` / PR `#94`) Before/After Benchmark",
    "",
    f"**Status:** **`{verify_status}`** (discards: `{discards}/{max_discards}`)  ",
    f"**Hardware:** {report['hardware']}  ",
    f"**CPU Isolation:** Server `{server_cpus}` (`--workers 8`), Client `{client_cpus}`  ",
    f"**Arms:** `before = {before_sha[:7]}` vs `after = {after_sha[:7]}` (shared client `{before_sha[:7]}`)  ",
    f"**Pre-registration:** [`results/phase4/aof_page_cache_prereg.md`](aof_page_cache_prereg.md)  ",
    "",
    "## Throughput & Batch p99 Latency (`n = 20`, 4 Interleaved Blocks × 5 Replicates)",
    "",
    "| Cell | `before` QPS (BCa 95%) | `after` QPS (BCa 95%) | `after/before` BCa 95% | `after/before` 4-block `t` 95% | `before` p99 (`us`) | `after` p99 (`us`) |",
    "| :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
]

for cid, label in cells:
    c = report["cells"].get(cid)
    if not c:
        lines.append(f"| {label} | UNRUN | UNRUN | UNRUN | UNRUN | UNRUN | UNRUN |")
        continue
    r_b = c["ratio_after_over_before_bca95"]
    r_t = c["ratio_after_over_before_block_t95"]
    flag = " (excludes 1.00x)" if (cid in ("rw50_p16_always", "rw50_p16_off") and (r_t[1] > 1.0 or r_t[2] < 1.0)) else ""
    lines.append(
        f"| {label} | `{c['before_qps_mean']/1e6:.3f}M` `[{c['before_qps_bca95'][0]/1e6:.3f}, {c['before_qps_bca95'][1]/1e6:.3f}]` "
        f"| `{c['after_qps_mean']/1e6:.3f}M` `[{c['after_qps_bca95'][0]/1e6:.3f}, {c['after_qps_bca95'][1]/1e6:.3f}]` "
        f"| `{r_b[0]:.3f}x` `[{r_b[1]:.3f}, {r_b[2]:.3f}]` "
        f"| `{r_t[0]:.3f}x` `[{r_t[1]:.3f}, {r_t[2]:.3f}]`{flag} "
        f"| `{c['before_p99_us_mean']:.1f}` | `{c['after_p99_us_mean']:.1f}` |"
    )

if syscalls:
    lines += [
        "",
        "## Dedicated Untimed AOF-fd `write(2)` Syscall Counters (`strace -f -P <aof_path> -c -e trace=write`)",
        "",
        "| Arm | Cell | Total Ops | Approx `SET`s | AOF-fd `write(2)` Calls | `write(2)` / `SET` |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for arm in ("before", "after"):
        for lbl in ("p16", "p1"):
            sc = syscalls.get(arm, {}).get(lbl)
            if sc:
                lines.append(
                    f"| `{arm}` | `rw50 {lbl} everysec` | `{sc['total_ops']:,}` | `{sc['approx_sets']:,}` | `{sc['aof_fd_write_calls']:,}` | `{sc['write_calls_per_set']:.4f}` |"
                )

with open(f"{out_prefix}.md", "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")

print(f"[aof-pc] Wrote {out_prefix}.json and {out_prefix}.md (status={verify_status})")
if verify_status != "PASS":
    raise SystemExit(f"{verify_status}: benchmark did not pass verification")
PY
