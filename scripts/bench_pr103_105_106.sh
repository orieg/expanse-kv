#!/usr/bin/env bash
# Combined single-instance EC2 benchmark campaign for PRs #103, #105, and #106:
#   - Shared client: 8beaa16 (merged PR #109 on main)
#   - Server arms:
#       base = efad0e9 (main after PR #108)
#       p103 = 5f2ef60 (PR #103: shard_for_key avalanche)
#       p105 = c06c5eb (PR #105: AOF eviction logging + unified MSET)
#       p106 = ee9cae0 (PR #106: per-pipeline AOF batch flush + reader Option B)
#       p94  = e817546 (PR #94: per-commit-batch page-cache flush, reference arm)
#
# Pre-registration: results/phase4/pr103_105_106_prereg.md
#
# Usage:
#   scripts/bench_pr103_105_106.sh [options]
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --volume-info <text>         Block device IOPS/throughput description
#     --only <all|a|b|c>           Run all sub-campaigns or a single one (default: all)
#     --blocks <B>                 Interleaved arm-order blocks (default: 4)
#     --reps-per-block <R>         Replicates per block per cell (default: 5; total = B*R = 20)
#     --ops-103-read-p16 <N>       Ops/rep for #103 read100 P=16 (default: 25000000)
#     --ops-103-rw-p16 <N>         Ops/rep for #103 rw50 P=16 (default: 18000000)
#     --ops-103-p1 <N>             Ops/rep for #103 P=1 cells (default: 2000000)
#     --ops-105-p16 <N>            Ops/rep for #105 P=16 off/no/everysec (default: 750000)
#     --ops-105-p1 <N>             Ops/rep for #105 P=1 off/no/everysec (default: 500000)
#     --ops-105-nopressure <N>     Ops/rep for #105 no-pressure control (default: 6000000)
#     --ops-105-always <N>         Ops/rep for #105 P=16/P=1 always (default: 15000)
#     --ops-106-p16 <N>            Ops/rep for #106 P=16 everysec/no (default: 7500000)
#     --ops-106-p16-off <N>        Ops/rep for #106 P=16 off control (default: 18000000)
#     --ops-106-mix16 <N>          Ops/rep for #106 rw50_mix16 P=16 everysec (default: 30000000)
#     --ops-106-always <N>         Ops/rep for #106 P=16 always control (default: 15000)
#     --ops-106-p1 <N>             Ops/rep for #106 P=1 everysec/no (default: 3500000)
#     --strace-ops-p16 <N>         Ops/rep for untimed P=16 strace run (default: 100000)
#     --strace-ops-p1 <N>          Ops/rep for untimed P=1 strace run (default: 50000)
#     --n-keys <N>                 Key count for timed cells (default: 50000)
#     --evict-maxmemory <B>        maxmemory bytes for #105 evict_steady (default: 4194304)
#     --min-free-gib <G>           Minimum free GiB required on AOF device (default: 20)
#     --max-discards <D>           Max discarded blocks before aborting UNRUN (default: 2)
#     --out-prefix <path>          Output prefix for .json, .md, and _artifacts/
#                                  (default: results/quick/pr103_105_106_bench)
#     --allow-dirty                Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"

SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
VOLUME_INFO="gp3 3000 IOPS 125 MiB/s baseline"
ONLY="all"
BLOCKS=4
REPS_PER_BLOCK=5
OPS_103_READ_P16=25000000
OPS_103_RW_P16=18000000
OPS_103_P1=2000000
OPS_105_P16=750000
OPS_105_P1=500000
OPS_105_NOPRESSURE=6000000
OPS_105_ALWAYS=15000
OPS_106_P16=7500000
OPS_106_P16_OFF=18000000
OPS_106_MIX16=30000000
OPS_106_ALWAYS=15000
OPS_106_P1=3500000
STRACE_OPS_P16=100000
STRACE_OPS_P1=50000
STRACE_N_KEYS=1000
N_KEYS=50000
EVICT_MAXMEMORY=4194304
MIN_FREE_GIB=20
MAX_DISCARDS=2
OUT_PREFIX="results/quick/pr103_105_106_bench"
ALLOW_DIRTY=0

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
BASE_SHA="efad0e9cc427e5605a2cd5853891989377f17064"
P103_SHA="5f2ef60e260afd9c2c15a6bdf0448655bd125148"
P105_SHA="c06c5eb3ea05a7c6d33e712eac8ea2dc98c3290d"
P106_SHA="ee9cae023ca0a08286c54b99b534bccd4a34016b"
P94_SHA="e81754622a5093a9a1183a8d19f18ba5ac386fc0"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --volume-info) VOLUME_INFO="$2"; shift 2 ;;
    --only) ONLY="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --ops-103-read-p16) OPS_103_READ_P16="$2"; shift 2 ;;
    --ops-103-rw-p16) OPS_103_RW_P16="$2"; shift 2 ;;
    --ops-103-p1) OPS_103_P1="$2"; shift 2 ;;
    --ops-105-p16) OPS_105_P16="$2"; shift 2 ;;
    --ops-105-p1) OPS_105_P1="$2"; shift 2 ;;
    --ops-105-nopressure) OPS_105_NOPRESSURE="$2"; shift 2 ;;
    --ops-105-always) OPS_105_ALWAYS="$2"; shift 2 ;;
    --ops-106-p16) OPS_106_P16="$2"; shift 2 ;;
    --ops-106-p16-off) OPS_106_P16_OFF="$2"; shift 2 ;;
    --ops-106-mix16) OPS_106_MIX16="$2"; shift 2 ;;
    --ops-106-always) OPS_106_ALWAYS="$2"; shift 2 ;;
    --ops-106-p1) OPS_106_P1="$2"; shift 2 ;;
    --strace-ops-p16) STRACE_OPS_P16="$2"; shift 2 ;;
    --strace-ops-p1) STRACE_OPS_P1="$2"; shift 2 ;;
    --n-keys) N_KEYS="$2"; shift 2 ;;
    --evict-maxmemory) EVICT_MAXMEMORY="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --max-discards) MAX_DISCARDS="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ "$REPS_PER_BLOCK" -lt 2 ]]; then
  echo "ERROR: --reps-per-block must be >= 2 (fair_comparative_bench bca_ci_95 requires >= 2 samples)." >&2
  exit 2
fi

case "$ONLY" in
  all|a|b|c) ;;
  *) echo "ERROR: --only must be one of all|a|b|c" >&2; exit 2 ;;
esac

mkdir -p "$(dirname "$OUT_PREFIX")"
ART_DIR="$(realpath -m "${OUT_PREFIX}_artifacts")"
mkdir -p "$ART_DIR/raw" "$ART_DIR/discarded" "$ART_DIR/logs" "$ART_DIR/bins"
if [[ -z "$AOF_DIR" ]]; then
  AOF_DIR="$ART_DIR/aof_scratch"
else
  AOF_DIR="$(realpath -m "$AOF_DIR")"
fi
mkdir -p "$AOF_DIR"

SERVER_PID=""
CLIENT_PID=""
STRACE_PID=""
REPORT_WRITTEN=0
ABORTED_UNRUN=0
ABORT_REASON=""

write_unrun_fallback() {
  local reason="$1"
  if [[ "$REPORT_WRITTEN" -eq 0 ]]; then
    python3 - "$OUT_PREFIX" "$reason" "$ONLY" <<'PY' || true
import json, sys
out_prefix, reason, only = sys.argv[1:]
rep = {"status": "UNRUN", "abort_reason": reason, "only": only}
with open(f"{out_prefix}.json", "w") as f:
    json.dump(rep, f, indent=2)
with open(f"{out_prefix}.md", "w") as f:
    f.write(f"# Combined EC2 Speed Campaign: PRs `#103`, `#105`, and `#106`\n\n**Status:** **`UNRUN`**\n\n- **Reason:** {reason}\n")
PY
    REPORT_WRITTEN=1
  fi
}

cleanup() {
  local rc=$?
  if [[ "$rc" -ne 0 && "$REPORT_WRITTEN" -eq 0 ]]; then
    write_unrun_fallback "${ABORT_REASON:-script aborted early with exit code $rc}"
  fi
  if [[ -n "$CLIENT_PID" ]]; then
    kill "$CLIENT_PID" 2>/dev/null || true
    wait "$CLIENT_PID" 2>/dev/null || true
  fi
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [[ -n "$STRACE_PID" ]]; then
    pkill -KILL -P "$STRACE_PID" 2>/dev/null || true
    kill -KILL "$STRACE_PID" 2>/dev/null || true
    wait "$STRACE_PID" 2>/dev/null || true
  fi
  for wt in "$ART_DIR"/wt_*; do
    if [[ -d "$wt" ]]; then
      git worktree remove --force "$wt" 2>/dev/null || rm -rf "$wt"
    fi
  done
  rm -rf "$ART_DIR/bins" "$ART_DIR/cargo_target" "$ART_DIR/aof_scratch"
}
trap cleanup EXIT

TREE_DIRTY=0
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  if [[ -n "$(git status --porcelain)" ]]; then
    TREE_DIRTY=1
    if [[ "$ALLOW_DIRTY" -eq 0 ]]; then
      ABORT_REASON="git working tree is dirty; commit first or pass --allow-dirty"
      echo "ERROR: ${ABORT_REASON}" >&2
      exit 1
    fi
  fi
fi

# Verify AOF directory is on a real block device (not tmpfs/ramfs) and has >= MIN_FREE_GIB free.
AOF_FSTYPE="$(stat -f -c %T "$AOF_DIR")"
if [[ "$AOF_FSTYPE" == "tmpfs" || "$AOF_FSTYPE" == "ramfs" ]]; then
  ABORT_REASON="AOF directory $AOF_DIR is on $AOF_FSTYPE; real block device required"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi
check_free_gib() {
  df -BG --output=avail "$AOF_DIR" | tail -n1 | tr -dc '0-9'
}
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt "$MIN_FREE_GIB" ]]; then
  ABORT_REASON="only ${FREE_GIB} GiB free on $AOF_DIR (minimum ${MIN_FREE_GIB} GiB required)"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi

# Verify strace is installed if Sub-campaign C will run.
if [[ "$ONLY" == "all" || "$ONLY" == "c" ]]; then
  if ! command -v strace >/dev/null 2>&1; then
    ABORT_REASON="strace is required for Sub-campaign C syscall counters (AGENTS.md §8.1)"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
fi

# Verify all required pinned SHAs exist locally before building.
git rev-parse --verify "${CLIENT_SHA}^{commit}" >/dev/null
git rev-parse --verify "${BASE_SHA}^{commit}" >/dev/null
[[ "$ONLY" == "all" || "$ONLY" == "a" ]] && git rev-parse --verify "${P103_SHA}^{commit}" >/dev/null
[[ "$ONLY" == "all" || "$ONLY" == "b" ]] && git rev-parse --verify "${P105_SHA}^{commit}" >/dev/null
if [[ "$ONLY" == "all" || "$ONLY" == "c" ]]; then
  git rev-parse --verify "${P106_SHA}^{commit}" >/dev/null
  git rev-parse --verify "${P94_SHA}^{commit}" >/dev/null
fi

CARGO_SHARED_TARGET="$ART_DIR/cargo_target"
mkdir -p "$CARGO_SHARED_TARGET"

build_bin() {
  local name="$1"
  local sha="$2"
  local bin_name="$3"
  local out_path="$4"
  echo "[campaign] Building ${name} (${bin_name} @ ${sha:0:7})..."
  local wt="$ART_DIR/wt_${name}"
  rm -rf "$wt"
  git worktree add --detach -q "$wt" "$sha"
  (cd "$wt" && CARGO_TARGET_DIR="$CARGO_SHARED_TARGET" cargo build --release --locked --bin "$bin_name" >/dev/null)
  cp "$CARGO_SHARED_TARGET/release/$bin_name" "$out_path"
  git worktree remove --force "$wt"
}

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
build_bin "client" "$CLIENT_SHA" "fair_comparative_bench" "$BIN_BENCH"
build_bin "base" "$BASE_SHA" "expanse-kv" "$ART_DIR/bins/expanse_base"

SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
SHA_BASE_BIN="$(sha256sum "$ART_DIR/bins/expanse_base" | awk '{print $1}')"
SHA_P103_BIN=""
SHA_P105_BIN=""
SHA_P106_BIN=""
SHA_P94_BIN=""

if [[ "$ONLY" == "all" || "$ONLY" == "a" ]]; then
  build_bin "p103" "$P103_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p103"
  SHA_P103_BIN="$(sha256sum "$ART_DIR/bins/expanse_p103" | awk '{print $1}')"
fi
if [[ "$ONLY" == "all" || "$ONLY" == "b" ]]; then
  build_bin "p105" "$P105_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p105"
  SHA_P105_BIN="$(sha256sum "$ART_DIR/bins/expanse_p105" | awk '{print $1}')"
fi
if [[ "$ONLY" == "all" || "$ONLY" == "c" ]]; then
  build_bin "p106" "$P106_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p106"
  build_bin "p94" "$P94_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p94"
  SHA_P106_BIN="$(sha256sum "$ART_DIR/bins/expanse_p106" | awk '{print $1}')"
  SHA_P94_BIN="$(sha256sum "$ART_DIR/bins/expanse_p94" | awk '{print $1}')"
fi

# Free cargo build cache immediately so maximum disk space is available during runs.
rm -rf "$CARGO_SHARED_TARGET"

# Verify no two server arm binaries are identical (rules out stale-build reuse).
python3 - "$SHA_BASE_BIN" "$SHA_P103_BIN" "$SHA_P105_BIN" "$SHA_P106_BIN" "$SHA_P94_BIN" <<'PY'
import sys
names = ["base", "p103", "p105", "p106", "p94"]
seen = {}
for name, digest in zip(names, sys.argv[1:]):
    if not digest:
        continue
    if digest in seen:
        sys.stderr.write(f"ERROR: arm {name} has identical binary SHA-256 to {seen[digest]} ({digest})\n")
        sys.exit(1)
    seen[digest] = name
PY

# Post-build idle check (up to 90s wait).
NPROC="$(nproc)"
MAX_PRE_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
IDLE_OK=0
for _ in $(seq 1 18); do
  LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
  if awk -v l="$LOAD_PRE" -v m="$MAX_PRE_LOAD" 'BEGIN { exit !(l < m) }'; then
    IDLE_OK=1
    break
  fi
  echo "[campaign] Waiting for post-build load to settle: load=${LOAD_PRE} (target < ${MAX_PRE_LOAD})..."
  sleep 5
done
if [[ "$IDLE_OK" -eq 0 ]]; then
  ABORT_REASON="host loadavg ${LOAD_PRE} >= ${MAX_PRE_LOAD} after 90s post-build wait"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt "$MIN_FREE_GIB" ]]; then
  ABORT_REASON="post-build free space ${FREE_GIB} GiB < ${MIN_FREE_GIB} GiB"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi
echo "[campaign] Post-build idle check passed: load=${LOAD_PRE} (< ${MAX_PRE_LOAD}), free=${FREE_GIB} GiB, fs=${AOF_FSTYPE}"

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

snapshot_host() {
  local label="$1"
  local ignore_csv="$2"
  local load_now freq_khz gov free_now top_out
  load_now="$(awk '{print $1}' /proc/loadavg)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  free_now="$(check_free_gib)"
  top_out="$(top -bn2 -d 0.2 -o %CPU 2>/dev/null || true)"
  python3 - "$label" "$load_now" "$freq_khz" "$gov" "$free_now" "$MIN_FREE_GIB" "$ignore_csv" "$ART_DIR/logs/host_snapshots.jsonl" <<PY
import json, os, sys, time

label, load_now, freq_khz, gov, free_now, min_free, ignore_csv, out_path = sys.argv[1:]
ignore = {int(x) for x in ignore_csv.split(",") if x.strip().isdigit()}
top_lines = """${top_out}""".splitlines()

KERNEL_PREFIXES = (
    "kworker", "jbd2", "ksoftirqd", "kswapd", "migration", "rcu_",
    "xfs", "ext4", "nvme", "kcompactd", "khugepaged", "kauditd", "kthreadd",
)

def is_kernel_thread(pid, cmd):
    if cmd.startswith("[") or cmd.startswith(KERNEL_PREFIXES):
        return True
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return len(f.read()) == 0
    except OSError:
        return False

iter_idx = 0
foreign = []
kernel = []
for line in top_lines:
    s = line.strip()
    if s.startswith("PID "):
        iter_idx += 1
        continue
    if iter_idx < 2 or not s:
        continue
    parts = s.split()
    if len(parts) < 12 or not parts[0].isdigit():
        continue
    pid = int(parts[0])
    try:
        cpu = float(parts[8].replace(",", "."))
    except ValueError:
        continue
    cmd = parts[11]
    if pid in ignore or cmd == "top":
        continue
    if is_kernel_thread(pid, cmd):
        kernel.append({"pid": pid, "cpu_pct": cpu, "cmd": cmd})
    else:
        foreign.append({"pid": pid, "cpu_pct": cpu, "cmd": cmd})

foreign.sort(key=lambda x: x["cpu_pct"], reverse=True)
kernel.sort(key=lambda x: x["cpu_pct"], reverse=True)
max_foreign = foreign[0]["cpu_pct"] if foreign else 0.0
dirty_reason = None
if int(free_now) < int(min_free):
    dirty_reason = f"free_gib={free_now}<{min_free}"
elif max_foreign > 50.0:
    dirty_reason = f"foreign_cpu={max_foreign:.1f}%({foreign[0]['cmd']})"

rec = {
    "ts": time.time(),
    "label": label,
    "loadavg_1m": float(load_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
    "governor": gov,
    "free_gib": int(free_now),
    "max_foreign_cpu_pct": max_foreign,
    "foreign_top": foreign[:5],
    "kernel_top": kernel[:5],
    "clean": dirty_reason is None,
    "dirty_reason": dirty_reason,
}
with open(out_path, "a") as f:
    f.write(json.dumps(rec) + "\n")
if dirty_reason is not None:
    sys.stderr.write(f"[campaign] SNAPSHOT DIRTY ({label}): {dirty_reason}\n")
    sys.exit(1)
PY
}

stop_server() {
  if [[ -n "$SERVER_PID" ]]; then
    kill "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}

PORT=16391
DISCARDS=0

# Run one timed cell for one arm inside one block.
# Args: sub_id block_idx arm cell_name workload key_shape pipeline fsync_mode ops maxmemory reader_conns seed_offset out_dir
run_one_cell() {
  local sub_id="$1"
  local blk="$2"
  local arm="$3"
  local cell_name="$4"
  local workload="$5"
  local key_shape="$6"
  local pipeline="$7"
  local fsync_mode="$8"
  local ops="$9"
  local maxmemory="${10}"
  local reader_conns="${11}"
  local seed_offset="${12}"
  local out_dir="${13}"

  local srv_bin="$ART_DIR/bins/expanse_${arm}"
  local aof_path="${AOF_DIR}/${sub_id}_${arm}_b${blk}_${cell_name}.aof"
  rm -f "$aof_path"

  local srv_args=(serve --bind 127.0.0.1 --port "$PORT")
  if [[ "$fsync_mode" != "off" ]]; then
    srv_args+=(--aof "$aof_path" --fsync "$fsync_mode")
  fi
  if [[ "$maxmemory" != "0" ]]; then
    srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)
  fi

  local srv_log="$ART_DIR/logs/srv_${sub_id}_${arm}_b${blk}_${cell_name}.log"
  taskset -c "$SERVER_CPUS" "$srv_bin" "${srv_args[@]}" >"$srv_log" 2>&1 &
  SERVER_PID=$!
  if ! wait_port "$PORT"; then
    ABORTED_UNRUN=1
    ABORT_REASON="server failed to open port on ${sub_id}/${arm}/b${blk}/${cell_name}"
    stop_server
    return 2
  fi

  local cell_json="$out_dir/${cell_name}.json"
  local cell_err="$ART_DIR/logs/cli_${sub_id}_${arm}_b${blk}_${cell_name}.err"
  local cli_args=(
    --host 127.0.0.1 --port "$PORT"
    --workload "$workload"
    --key-shape "$key_shape"
    --n-keys "$N_KEYS"
    --value-bytes 64
    --conns 32
    --pipeline "$pipeline"
    --total-ops "$ops"
    --replicates "$REPS_PER_BLOCK"
    --seed-offset "$seed_offset"
  )
  if [[ "$reader_conns" -gt 0 ]]; then
    cli_args+=(--reader-conns "$reader_conns")
  fi

  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" "${cli_args[@]}" >"$cell_json" 2>"$cell_err" &
  CLIENT_PID=$!

  sleep 0.5
  local cell_clean=1
  if kill -0 "$CLIENT_PID" 2>/dev/null; then
    if ! snapshot_host "${sub_id}_b${blk}_${arm}_${cell_name}_mid" "${SERVER_PID},${CLIENT_PID},$$"; then
      cell_clean=0
    fi
  fi

  if ! wait "$CLIENT_PID"; then
    CLIENT_PID=""
    echo "ERROR: client failed on ${sub_id} ${arm} block ${blk} ${cell_name}:" >&2
    cat "$cell_err" >&2 || true
    stop_server
    rm -f "$aof_path"
    ABORTED_UNRUN=1
    ABORT_REASON="client failed on ${sub_id}/${arm}/b${blk}/${cell_name}"
    return 2
  fi
  CLIENT_PID=""
  stop_server

  # Record AOF bytes before removing the file.
  local aof_bytes=0
  if [[ "$fsync_mode" != "off" ]]; then
    if [[ ! -s "$aof_path" ]]; then
      ABORTED_UNRUN=1
      ABORT_REASON="AOF file missing or empty for ${sub_id}/${arm}/b${blk}/${cell_name}"
      echo "ERROR: ${ABORT_REASON}" >&2
      return 2
    fi
    aof_bytes="$(stat -c %s "$aof_path")"
    rm -f "$aof_path"
  fi
  printf '{"aof_bytes": %s, "fsync": "%s", "maxmemory": %s, "n_keys": %s, "ops": %s, "replicates": %s, "reader_conns": %s}\n' \
    "$aof_bytes" "$fsync_mode" "$maxmemory" "$N_KEYS" "$ops" "$REPS_PER_BLOCK" "$reader_conns" \
    >"$out_dir/${cell_name}_meta.json"

  if [[ "$cell_clean" -eq 0 ]]; then
    return 1
  fi
  return 0
}

# Run a 2-arm or 3-arm sub-campaign block loop with foreign-load discard/rerun.
# Cell spec format: "cell_name|workload|key_shape|pipeline|fsync_mode|ops|maxmemory|reader_conns"
run_subcampaign() {
  local sub_id="$1"
  local arms_csv="$2"
  shift 2
  local cells=("$@")

  IFS=',' read -r -a ARMS <<< "$arms_csv"
  local n_arms="${#ARMS[@]}"

  for ((blk=0; blk<BLOCKS; blk++)); do
    local seed_offset=$(( blk * 100000 + 17 ))
    local order=()
    if [[ "$n_arms" -eq 2 ]]; then
      if (( blk % 2 == 0 )); then
        order=("${ARMS[0]}" "${ARMS[1]}")
      else
        order=("${ARMS[1]}" "${ARMS[0]}")
      fi
    else
      case $(( blk % 4 )) in
        0) order=("${ARMS[0]}" "${ARMS[1]}" "${ARMS[2]}") ;;
        1) order=("${ARMS[1]}" "${ARMS[2]}" "${ARMS[0]}") ;;
        2) order=("${ARMS[2]}" "${ARMS[0]}" "${ARMS[1]}") ;;
        3) order=("${ARMS[0]}" "${ARMS[2]}" "${ARMS[1]}") ;;
      esac
    fi

    local attempt=0
    while true; do
      attempt=$((attempt + 1))
      local blk_clean=1
      echo "[campaign] Sub-campaign ${sub_id} block ${blk}/${BLOCKS} (attempt ${attempt}, order=${order[*]}, seed_offset=${seed_offset})..."

      for arm in "${order[@]}"; do
        local out_dir="$ART_DIR/raw/${sub_id}/${arm}/block_${blk}"
        mkdir -p "$out_dir"
        if ! snapshot_host "${sub_id}_b${blk}_${arm}_pre" "$$"; then
          blk_clean=0
        fi
        for spec in "${cells[@]}"; do
          IFS='|' read -r cname wload kshape pipe fsync ops maxmem rconns <<< "$spec"
          local rc=0
          run_one_cell "$sub_id" "$blk" "$arm" "$cname" "$wload" "$kshape" "$pipe" "$fsync" "$ops" "$maxmem" "$rconns" "$seed_offset" "$out_dir" || rc=$?
          if [[ "$rc" -eq 2 ]]; then
            return 1
          elif [[ "$rc" -eq 1 ]]; then
            blk_clean=0
          fi
        done
        if ! snapshot_host "${sub_id}_b${blk}_${arm}_post" "$$"; then
          blk_clean=0
        fi
      done

      if [[ "$blk_clean" -eq 1 ]]; then
        break
      fi

      DISCARDS=$((DISCARDS + 1))
      local disc_dir="$ART_DIR/discarded/${sub_id}_block_${blk}_attempt_${attempt}"
      mkdir -p "$disc_dir"
      for arm in "${order[@]}"; do
        if [[ -d "$ART_DIR/raw/${sub_id}/${arm}/block_${blk}" ]]; then
          mv "$ART_DIR/raw/${sub_id}/${arm}/block_${blk}" "$disc_dir/${arm}"
        fi
      done
      printf '{"sub": "%s", "block": %d, "attempt": %d, "order": "%s", "seed_offset": %d, "discard_num": %d}\n' \
        "$sub_id" "$blk" "$attempt" "${order[*]}" "$seed_offset" "$DISCARDS" \
        >>"$ART_DIR/logs/discards.jsonl"
      echo "[campaign] Discarded ${sub_id} block ${blk} (discard ${DISCARDS}/${MAX_DISCARDS})." >&2

      if [[ "$DISCARDS" -gt "$MAX_DISCARDS" ]]; then
        ABORTED_UNRUN=1
        ABORT_REASON="exceeded max_discards (${DISCARDS} > ${MAX_DISCARDS}) during ${sub_id} block ${blk}"
        return 1
      fi
      sleep 5
    done
  done
  return 0
}

# Sub-campaign A: PR #103 (p103 vs base, AOF off, 16 cells)
CELLS_A=(
  "read100_prefix37_p16|read100|prefix37|16|off|${OPS_103_READ_P16}|0|0"
  "read100_seq8_p16|read100|seq8|16|off|${OPS_103_READ_P16}|0|0"
  "read100_seq16_p16|read100|seq16|16|off|${OPS_103_READ_P16}|0|0"
  "read100_seq24_p16|read100|seq24|16|off|${OPS_103_READ_P16}|0|0"
  "rw50_prefix37_p16|rw50|prefix37|16|off|${OPS_103_RW_P16}|0|0"
  "rw50_seq8_p16|rw50|seq8|16|off|${OPS_103_RW_P16}|0|0"
  "rw50_seq16_p16|rw50|seq16|16|off|${OPS_103_RW_P16}|0|0"
  "rw50_seq24_p16|rw50|seq24|16|off|${OPS_103_RW_P16}|0|0"
  "read100_prefix37_p1|read100|prefix37|1|off|${OPS_103_P1}|0|0"
  "read100_seq8_p1|read100|seq8|1|off|${OPS_103_P1}|0|0"
  "read100_seq16_p1|read100|seq16|1|off|${OPS_103_P1}|0|0"
  "read100_seq24_p1|read100|seq24|1|off|${OPS_103_P1}|0|0"
  "rw50_prefix37_p1|rw50|prefix37|1|off|${OPS_103_P1}|0|0"
  "rw50_seq8_p1|rw50|seq8|1|off|${OPS_103_P1}|0|0"
  "rw50_seq16_p1|rw50|seq16|1|off|${OPS_103_P1}|0|0"
  "rw50_seq24_p1|rw50|seq24|1|off|${OPS_103_P1}|0|0"
)

# Sub-campaign B: PR #105 (p105 vs base, evict_steady, 9 cells)
CELLS_B=(
  "evict_p16_off|evict_steady|prefix37|16|off|${OPS_105_P16}|${EVICT_MAXMEMORY}|0"
  "evict_p16_no|evict_steady|prefix37|16|no|${OPS_105_P16}|${EVICT_MAXMEMORY}|0"
  "evict_p16_everysec|evict_steady|prefix37|16|everysec|${OPS_105_P16}|${EVICT_MAXMEMORY}|0"
  "evict_p16_always|evict_steady|prefix37|16|always|${OPS_105_ALWAYS}|${EVICT_MAXMEMORY}|0"
  "evict_p1_off|evict_steady|prefix37|1|off|${OPS_105_P1}|${EVICT_MAXMEMORY}|0"
  "evict_p1_no|evict_steady|prefix37|1|no|${OPS_105_P1}|${EVICT_MAXMEMORY}|0"
  "evict_p1_everysec|evict_steady|prefix37|1|everysec|${OPS_105_P1}|${EVICT_MAXMEMORY}|0"
  "evict_p1_always|evict_steady|prefix37|1|always|${OPS_105_ALWAYS}|${EVICT_MAXMEMORY}|0"
  "evict_nopressure_p16_everysec|evict_steady|prefix37|16|everysec|${OPS_105_NOPRESSURE}|0|0"
)

# Sub-campaign C: PR #106 (base vs p94 vs p106, 7 timed cells + 6 untimed strace runs)
CELLS_C=(
  "rw50_p16_everysec|rw50|prefix37|16|everysec|${OPS_106_P16}|0|0"
  "rw50_p16_no|rw50|prefix37|16|no|${OPS_106_P16}|0|0"
  "rw50_p16_always|rw50|prefix37|16|always|${OPS_106_ALWAYS}|0|0"
  "rw50_p16_off|rw50|prefix37|16|off|${OPS_106_P16_OFF}|0|0"
  "rw50_p1_everysec|rw50|prefix37|1|everysec|${OPS_106_P1}|0|0"
  "rw50_p1_no|rw50|prefix37|1|no|${OPS_106_P1}|0|0"
  "rw50_mix16_p16_everysec|rw50|prefix37|16|everysec|${OPS_106_MIX16}|0|16"
)

if [[ "$ONLY" == "all" || "$ONLY" == "a" ]]; then
  run_subcampaign "a_pr103" "base,p103" "${CELLS_A[@]}" || true
fi
if [[ "$ABORTED_UNRUN" -eq 0 && ( "$ONLY" == "all" || "$ONLY" == "b" ) ]]; then
  run_subcampaign "b_pr105" "base,p105" "${CELLS_B[@]}" || true
fi
if [[ "$ABORTED_UNRUN" -eq 0 && ( "$ONLY" == "all" || "$ONLY" == "c" ) ]]; then
  run_subcampaign "c_pr106" "base,p94,p106" "${CELLS_C[@]}" || true
fi

# Dedicated untimed AOF-fd write(2) syscall counter runs for Sub-campaign C.
run_strace_cell() {
  local arm="$1"
  local tag="$2"
  local pipeline="$3"
  local ops="$4"
  local srv_bin="$ART_DIR/bins/expanse_${arm}"
  local aof_path="${AOF_DIR}/strace_${arm}_${tag}.aof"
  local strace_out="$ART_DIR/logs/strace_${arm}_${tag}.txt"
  local bench_out="$ART_DIR/logs/strace_bench_${arm}_${tag}.json"
  local srv_log="$ART_DIR/logs/strace_srv_${arm}_${tag}.log"
  rm -f "$aof_path" "$strace_out" "$bench_out"

  strace -f -P "$aof_path" -c -e trace=write -o "$strace_out" \
    taskset -c "$SERVER_CPUS" "$srv_bin" serve \
    --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync everysec \
    >"$srv_log" 2>&1 &
  STRACE_PID=$!
  if ! wait_port "$PORT"; then
    ABORTED_UNRUN=1
    ABORT_REASON="strace server failed to open port for ${arm}/${tag}"
    return 1
  fi

  if ! taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --host 127.0.0.1 --port "$PORT" \
    --workload rw50 --key-shape prefix37 \
    --n-keys "$STRACE_N_KEYS" --value-bytes 64 \
    --conns 32 --pipeline "$pipeline" \
    --total-ops "$ops" --replicates 2 --seed-offset 99901 \
    >"$bench_out"; then
    ABORTED_UNRUN=1
    ABORT_REASON="strace client failed for ${arm}/${tag}"
    return 1
  fi

  # Signal child server PID so strace flushes its summary cleanly.
  local child_pid=""
  child_pid="$(pgrep -P "$STRACE_PID" | head -n1 || true)"
  if [[ -n "$child_pid" ]]; then
    kill -TERM "$child_pid" 2>/dev/null || true
  else
    kill -TERM "$STRACE_PID" 2>/dev/null || true
  fi
  for _ in $(seq 1 100); do
    if ! kill -0 "$STRACE_PID" 2>/dev/null; then
      break
    fi
    sleep 0.1
  done
  if kill -0 "$STRACE_PID" 2>/dev/null; then
    pkill -KILL -P "$STRACE_PID" 2>/dev/null || true
    kill -KILL "$STRACE_PID" 2>/dev/null || true
  fi
  wait "$STRACE_PID" 2>/dev/null || true
  STRACE_PID=""

  if [[ ! -s "$aof_path" ]]; then
    ABORTED_UNRUN=1
    ABORT_REASON="strace AOF file missing or empty: $aof_path"
    return 1
  fi

  if ! python3 - "$arm" "$tag" "$aof_path" "$strace_out" "$STRACE_N_KEYS" "$ART_DIR/logs/syscalls.jsonl" <<'PY'
import json, os, re, sys

arm, tag, aof_path, strace_out, strace_n_keys, out_jsonl = sys.argv[1:]
aof_bytes = os.path.getsize(aof_path)

actual_sets = 0
with open(aof_path, "rb") as f:
    data = f.read()
i = 0
n = len(data)
while i < n:
    if data[i:i+1] != b"*":
        raise SystemExit(f"AOF parse error at offset {i} in {aof_path}")
    crlf = data.index(b"\r\n", i)
    argc = int(data[i+1:crlf])
    i = crlf + 2
    cmd = None
    for a in range(argc):
        if data[i:i+1] != b"$":
            raise SystemExit(f"AOF bulk parse error at offset {i} in {aof_path}")
        c2 = data.index(b"\r\n", i)
        blen = int(data[i+1:c2])
        i = c2 + 2
        val = data[i:i+blen]
        i += blen + 2
        if a == 0:
            cmd = val.upper()
    if cmd == b"SET":
        actual_sets += 1

write_calls = 0
with open(strace_out) as f:
    for line in f:
        m = re.match(r"^\s*[\d.]+\s+[\d.]+\s+\d+\s+(\d+)\s+(?:\d+\s+)?write\s*$", line)
        if m:
            write_calls = int(m.group(1))
            break

if write_calls == 0 or actual_sets == 0:
    raise SystemExit(f"ERROR: strace parsed write_calls={write_calls}, actual_sets={actual_sets} for {arm}/{tag}")

rec = {
    "arm": arm,
    "tag": tag,
    "actual_aof_sets": actual_sets,
    "populate_keys": int(strace_n_keys),
    "populate_share": int(strace_n_keys) / actual_sets,
    "aof_bytes": aof_bytes,
    "write_calls": write_calls,
    "writes_per_set": write_calls / actual_sets,
}
with open(out_jsonl, "a") as f:
    f.write(json.dumps(rec) + "\n")
print(f"[campaign] strace {arm}/{tag}: write_calls={write_calls}, actual_sets={actual_sets}, writes/SET={rec['writes_per_set']:.5f}")
PY
  then
    ABORTED_UNRUN=1
    ABORT_REASON="strace parse failed for ${arm}/${tag}"
    rm -f "$aof_path"
    return 1
  fi
  rm -f "$aof_path"
  return 0
}

if [[ "$ABORTED_UNRUN" -eq 0 && ( "$ONLY" == "all" || "$ONLY" == "c" ) ]]; then
  echo "[campaign] Running dedicated untimed strace AOF-fd write(2) counters for Sub-campaign C..."
  for arm in base p94 p106; do
    run_strace_cell "$arm" "p16" 16 "$STRACE_OPS_P16" || break
    run_strace_cell "$arm" "p1" 1 "$STRACE_OPS_P1" || break
  done
fi

# Generate final JSON and Markdown report (4-block paired t primary, BCa 95% descriptive).
CPU_MODEL="$(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | xargs || true)"
if [[ -z "$CPU_MODEL" ]]; then
  CPU_MODEL="$(uname -m)"
fi
RAM_GIB="$(awk '/MemTotal/{printf "%d", $2/1048576}' /proc/meminfo || echo 0)"
KERNEL_VER="$(uname -r)"

REPORT_WRITTEN=1
python3 - \
  "$ART_DIR" "$OUT_PREFIX" "$ONLY" "$BLOCKS" "$REPS_PER_BLOCK" \
  "$N_KEYS" "$EVICT_MAXMEMORY" "$SERVER_CPUS" "$CLIENT_CPUS" \
  "$CPU_MODEL" "$NPROC" "$RAM_GIB" "$KERNEL_VER" "$AOF_FSTYPE" "$VOLUME_INFO" \
  "$CLIENT_SHA" "$BASE_SHA" "$P103_SHA" "$P105_SHA" "$P106_SHA" "$P94_SHA" \
  "$SHA_CLIENT_BIN" "$SHA_BASE_BIN" "$SHA_P103_BIN" "$SHA_P105_BIN" "$SHA_P106_BIN" "$SHA_P94_BIN" \
  "$DISCARDS" "$MAX_DISCARDS" "$ABORTED_UNRUN" "$ABORT_REASON" "$TREE_DIRTY" <<'PY'
import json, math, os, random, statistics, sys

(
    art_dir, out_prefix, only, blocks_s, reps_s,
    n_keys_s, evict_mm_s, srv_cpus, cli_cpus,
    cpu_model, nproc_s, ram_gib_s, kernel_ver, aof_fstype, volume_info,
    client_sha, base_sha, p103_sha, p105_sha, p106_sha, p94_sha,
    sha_client_bin, sha_base_bin, sha_p103_bin, sha_p105_bin, sha_p106_bin, sha_p94_bin,
    discards_s, max_discards_s, aborted_s, abort_reason, tree_dirty_s,
) = sys.argv[1:]

blocks = int(blocks_s)
reps = int(reps_s)
n_keys = int(n_keys_s)
evict_mm = int(evict_mm_s)
discards = int(discards_s)
max_discards = int(max_discards_s)
aborted = int(aborted_s) == 1
tree_dirty = int(tree_dirty_s) == 1

T_CRIT_95 = {
    1: 12.7062047364, 2: 4.3026527299, 3: 3.1824463053, 4: 2.7764451052,
    5: 2.5705818366, 6: 2.4469118488, 7: 2.3646242510, 8: 2.3060041350,
    9: 2.2621571627, 10: 2.2281388520,
}

def block_t_ratio_ci(num_blocks, den_blocks):
    ratios = [n / d for n, d in zip(num_blocks, den_blocks)]
    mean = statistics.fmean(ratios)
    if len(ratios) < 2:
        return {"mean": mean, "lo": mean, "hi": mean, "block_ratios": ratios, "df": 0}
    sd = statistics.stdev(ratios)
    df = len(ratios) - 1
    tcrit = T_CRIT_95.get(df, 1.96)
    half = tcrit * (sd / math.sqrt(len(ratios)))
    return {"mean": mean, "lo": mean - half, "hi": mean + half, "block_ratios": ratios, "df": df}

def norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_ppf(p):
    if p <= 0.0:
        return -8.0
    if p >= 1.0:
        return 8.0
    a = [-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02,
         1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00]
    b = [-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02,
         6.680131188771972e+01, -1.328068155288572e+01]
    c = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00,
         -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00]
    d = [7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00,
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

def bca_ratio_ci(num_vals, den_vals, seed=42, n_boot=2000):
    n = len(num_vals)
    theta_hat = statistics.fmean(num_vals) / statistics.fmean(den_vals)
    if n < 2:
        return {"mean": theta_hat, "lo": theta_hat, "hi": theta_hat}
    rng = random.Random(seed)
    boots = []
    for _ in range(n_boot):
        nb = [num_vals[rng.randrange(n)] for _ in range(n)]
        db = [den_vals[rng.randrange(n)] for _ in range(n)]
        boots.append(statistics.fmean(nb) / statistics.fmean(db))
    boots.sort()
    less = sum(1 for x in boots if x < theta_hat)
    z0 = norm_ppf(max(1e-6, min(1.0 - 1e-6, less / n_boot)))
    jack = []
    for i in range(n):
        jn = [num_vals[j] for j in range(n) if j != i]
        jd = [den_vals[j] for j in range(n) if j != i]
        jack.append(statistics.fmean(jn) / statistics.fmean(jd))
    jmean = statistics.fmean(jack)
    num_acc = sum((jmean - x) ** 3 for x in jack)
    den_acc = 6.0 * (sum((jmean - x) ** 2 for x in jack) ** 1.5)
    acc = (num_acc / den_acc) if den_acc > 0 else 0.0
    def adj(z):
        denom = 1.0 - acc * (z0 + z)
        if abs(denom) < 1e-9:
            return 0.5
        return norm_cdf(z0 + (z0 + z) / denom)
    lo_p = max(0.0, min(1.0, adj(-1.959963984540054)))
    hi_p = max(0.0, min(1.0, adj(1.959963984540054)))
    lo = boots[min(n_boot - 1, max(0, int(lo_p * n_boot)))]
    hi = boots[min(n_boot - 1, max(0, int(hi_p * n_boot)))]
    return {"mean": theta_hat, "lo": lo, "hi": hi}

# Deterministic shard distribution table matching fair_comparative_bench.rs:format_key_shape exactly.
def format_key_shape(shape, idx):
    if shape == "prefix37":
        return f"org:{idx % 64:04d}:user:{(idx // 64) % 4096:06d}:session:{idx:08d}".encode()
    if shape == "seq8":
        return f"{idx:08d}".encode()
    if shape == "seq16":
        return f"key:{idx:012d}".encode()
    if shape == "seq24":
        return f"key:seq:{idx:016d}".encode()
    raise ValueError(shape)

def shard_hash(key, avalanche, shard_mask=15):
    K = 0x517cc1b727220a95
    M = (1 << 64) - 1
    h = (len(key) * K) & M
    n8 = (len(key) // 8) * 8
    for off in range(0, n8, 8):
        chunk = int.from_bytes(key[off:off+8], "little")
        rot = ((h << 5) | (h >> 59)) & M
        h = ((rot ^ chunk) * K) & M
    for b in key[n8:]:
        rot = ((h << 5) | (h >> 59)) & M
        h = ((rot ^ b) * K) & M
    if avalanche:
        h ^= h >> 33
        h = (h * 0xff51afd7ed558ccd) & M
        h ^= h >> 33
        h = (h * 0xc4ceb9fe1a85ec53) & M
        h ^= h >> 33
        return h & shard_mask
    return (h ^ (h >> 32)) & shard_mask

shard_balance = {}
if only in ("all", "a"):
    for shape in ("prefix37", "seq8", "seq16", "seq24"):
        shard_balance[shape] = {}
        for arm_name, aval in (("base", False), ("p103", True)):
            counts = [0] * 16
            for i in range(n_keys):
                counts[shard_hash(format_key_shape(shape, i), aval)] += 1
            mean_c = n_keys / 16.0
            shard_balance[shape][arm_name] = {
                "counts": counts,
                "min": min(counts),
                "max": max(counts),
                "max_over_mean": max(counts) / mean_c,
                "empty_shards": sum(1 for c in counts if c == 0),
            }

integrity_errors = []

def load_cell_series(sub_id, arm, cell_name):
    reps_qps, reps_p99, reps_secs = [], [], []
    reps_rqps, reps_rp99, reps_wqps, reps_wp99, reps_ov = [], [], [], [], []
    blk_qps, blk_rqps, blk_wqps = [], [], []
    blk_rsum = []
    err_total = 0
    oom_total = 0
    other_err_total = 0
    aof_bytes_blocks = []
    aof_bps_blocks = []
    fsync_mode = "off"
    for blk in range(blocks):
        p = os.path.join(art_dir, "raw", sub_id, arm, f"block_{blk}", f"{cell_name}.json")
        mp = os.path.join(art_dir, "raw", sub_id, arm, f"block_{blk}", f"{cell_name}_meta.json")
        if not os.path.exists(p) or not os.path.exists(mp):
            integrity_errors.append(f"missing arm JSON: {sub_id}/{arm}/block_{blk}/{cell_name}")
            return None
        with open(p) as f:
            d = json.load(f)
        with open(mp) as f:
            m = json.load(f)
        fsync_mode = m["fsync"]
        rq = d["replicates_qps"]
        rp = d["replicates_p99_us"]
        # Effective ops per replicate (driver rounds total_ops to conns * pipeline).
        conns = int(d.get("conns", 32))
        pipe = int(d.get("pipeline", 1))
        raw_ops = int(d.get("total_ops", m["ops"]))
        eff_ops = max(pipe, raw_ops // conns) // pipe * pipe * conns
        reps_qps.extend(rq)
        reps_p99.extend(rp)
        reps_secs.extend([(eff_ops / q) if q > 0 else 0.0 for q in rq])
        blk_qps.append(statistics.fmean(rq))
        blk_rsum.append(d["checksum"])
        err_total += int(d.get("error_replies", 0))
        oom_total += int(d.get("oom_errors", 0))
        other_err_total += int(d.get("other_errors", 0))
        if int(m.get("reader_conns", 0)) > 0 and d.get("replicates_reader_qps"):
            reps_rqps.extend(d["replicates_reader_qps"])
            reps_rp99.extend(d["replicates_reader_p99_us"])
            reps_wqps.extend(d["replicates_writer_qps"])
            reps_wp99.extend(d["replicates_writer_p99_us"])
            reps_ov.extend(d["replicates_overlap_ratio"])
            blk_rqps.append(statistics.fmean(d["replicates_reader_qps"]))
            blk_wqps.append(statistics.fmean(d["replicates_writer_qps"]))
        aof_b = int(m["aof_bytes"])
        aof_bytes_blocks.append(aof_b)
        if m["fsync"] != "off":
            total_sets = int(d["total_sets_executed"]) + int(m["n_keys"])
            aof_bps_blocks.append(aof_b / total_sets if total_sets > 0 else 0.0)
    out = {
        "fsync": fsync_mode,
        "qps_mean": statistics.fmean(reps_qps),
        "p99_mean_us": statistics.fmean(reps_p99),
        "rep_secs_min": min(reps_secs) if reps_secs else 0.0,
        "rep_secs_mean": statistics.fmean(reps_secs) if reps_secs else 0.0,
        "replicates_qps": reps_qps,
        "replicates_p99_us": reps_p99,
        "replicates_secs": reps_secs,
        "block_qps": blk_qps,
        "block_checksum": blk_rsum,
        "error_replies": err_total,
        "oom_errors": oom_total,
        "other_errors": other_err_total,
        "aof_bytes_mean": statistics.fmean(aof_bytes_blocks) if aof_bytes_blocks else 0.0,
        "aof_bytes_per_set_mean": statistics.fmean(aof_bps_blocks) if aof_bps_blocks else 0.0,
    }
    if reps_rqps:
        out.update({
            "reader_qps_mean": statistics.fmean(reps_rqps),
            "reader_p99_mean_us": statistics.fmean(reps_rp99),
            "writer_qps_mean": statistics.fmean(reps_wqps),
            "writer_p99_mean_us": statistics.fmean(reps_wp99),
            "overlap_ratio_mean": statistics.fmean(reps_ov),
            "block_reader_qps": blk_rqps,
            "block_writer_qps": blk_wqps,
            "replicates_reader_qps": reps_rqps,
            "replicates_writer_qps": reps_wqps,
            "replicates_overlap_ratio": reps_ov,
        })
    return out

window_flags = []

def compare_pair(sub_id, num_arm, den_arm, cell_names, non_comparable_rsum=()):
    res = {}
    for cname in cell_names:
        num = load_cell_series(sub_id, num_arm, cname)
        den = load_cell_series(sub_id, den_arm, cname)
        if num is None or den is None:
            continue
        if num["error_replies"] > 0 or den["error_replies"] > 0:
            integrity_errors.append(
                f"{sub_id}/{cname}: non-zero error_replies ({num_arm}={num['error_replies']}, {den_arm}={den['error_replies']})"
            )
        if cname in non_comparable_rsum:
            rsum_status = "NOT_COMPARABLE"
        else:
            if num["block_checksum"] != den["block_checksum"]:
                integrity_errors.append(
                    f"{sub_id}/{cname}: checksum mismatch ({num_arm}={num['block_checksum']} vs {den_arm}={den['block_checksum']})"
                )
                rsum_status = "MISMATCH"
            else:
                rsum_status = "EXACT_MATCH"
        if cname in non_comparable_rsum:
            min_win = None
            wflag = "N/A (stop_on_first_finish)"
        else:
            min_win = min(num["rep_secs_min"], den["rep_secs_min"])
            if num["fsync"] == "everysec":
                wflag = "UNDER_5S" if min_win < 5.0 else "OK"
            elif sub_id == "a_pr103":
                wflag = "UNDER_2S" if min_win < 2.0 else "OK"
            else:
                wflag = "N/A"
            if wflag in ("UNDER_5S", "UNDER_2S"):
                window_flags.append(f"{sub_id}/{cname} ({num_arm} vs {den_arm}): min_rep_secs={min_win:.2f}s [{wflag}]")
        entry = {
            num_arm: num,
            den_arm: den,
            "reply_length_sum_status": rsum_status,
            "window_min_secs": min_win,
            "window_flag": wflag,
            "ratio_block_t_95": block_t_ratio_ci(num["block_qps"], den["block_qps"]),
            "ratio_bca_95_descriptive": bca_ratio_ci(num["replicates_qps"], den["replicates_qps"]),
        }
        if "block_reader_qps" in num and "block_reader_qps" in den:
            entry["reader_ratio_block_t_95"] = block_t_ratio_ci(num["block_reader_qps"], den["block_reader_qps"])
            entry["reader_ratio_bca_95_descriptive"] = bca_ratio_ci(num["replicates_reader_qps"], den["replicates_reader_qps"])
            entry["writer_ratio_block_t_95"] = block_t_ratio_ci(num["block_writer_qps"], den["block_writer_qps"])
            entry["writer_ratio_bca_95_descriptive"] = bca_ratio_ci(num["replicates_writer_qps"], den["replicates_writer_qps"])
        res[cname] = entry
    return res

CELLS_A_NAMES = [
    "read100_prefix37_p16", "read100_seq8_p16", "read100_seq16_p16", "read100_seq24_p16",
    "rw50_prefix37_p16", "rw50_seq8_p16", "rw50_seq16_p16", "rw50_seq24_p16",
    "read100_prefix37_p1", "read100_seq8_p1", "read100_seq16_p1", "read100_seq24_p1",
    "rw50_prefix37_p1", "rw50_seq8_p1", "rw50_seq16_p1", "rw50_seq24_p1",
]
CELLS_B_NAMES = [
    "evict_p16_off", "evict_p16_no", "evict_p16_everysec", "evict_p16_always",
    "evict_p1_off", "evict_p1_no", "evict_p1_everysec", "evict_p1_always",
    "evict_nopressure_p16_everysec",
]
CELLS_C_NAMES = [
    "rw50_p16_everysec", "rw50_p16_no", "rw50_p16_always", "rw50_p16_off",
    "rw50_p1_everysec", "rw50_p1_no", "rw50_mix16_p16_everysec",
]

comparisons = {}
syscalls = []
if not aborted:
    if only in ("all", "a"):
        comparisons["p103_vs_base"] = compare_pair("a_pr103", "p103", "base", CELLS_A_NAMES)
    if only in ("all", "b"):
        comparisons["p105_vs_base"] = compare_pair("b_pr105", "p105", "base", CELLS_B_NAMES)
    if only in ("all", "c"):
        comparisons["p106_vs_base"] = compare_pair(
            "c_pr106", "p106", "base", CELLS_C_NAMES, non_comparable_rsum=("rw50_mix16_p16_everysec",)
        )
        comparisons["p106_vs_p94"] = compare_pair(
            "c_pr106", "p106", "p94", CELLS_C_NAMES, non_comparable_rsum=("rw50_mix16_p16_everysec",)
        )
        sc_path = os.path.join(art_dir, "logs", "syscalls.jsonl")
        if os.path.exists(sc_path):
            with open(sc_path) as f:
                for line in f:
                    if line.strip():
                        syscalls.append(json.loads(line))
        if len(syscalls) != 6:
            integrity_errors.append(f"expected 6 strace syscall records for Sub-campaign C, got {len(syscalls)}")

status = "PASS"
if aborted or integrity_errors:
    status = "UNRUN"

report = {
    "status": status,
    "abort_reason": abort_reason or None,
    "integrity_errors": integrity_errors,
    "discards": discards,
    "max_discards": max_discards,
    "tree_dirty": tree_dirty,
    "hardware": {
        "cpu_model": cpu_model,
        "logical_cpus": int(nproc_s),
        "ram_gib": int(ram_gib_s),
        "kernel": kernel_ver,
        "aof_fstype": aof_fstype,
        "volume_info": volume_info,
        "server_cpus": srv_cpus,
        "client_cpus": cli_cpus,
    },
    "arms": {
        "client": {"sha": client_sha, "bin_sha256": sha_client_bin},
        "base": {"sha": base_sha, "bin_sha256": sha_base_bin},
        "p103": {"sha": p103_sha, "bin_sha256": sha_p103_bin},
        "p105": {"sha": p105_sha, "bin_sha256": sha_p105_bin},
        "p106": {"sha": p106_sha, "bin_sha256": sha_p106_bin},
        "p94": {"sha": p94_sha, "bin_sha256": sha_p94_bin},
    },
    "params": {
        "only": only,
        "blocks": blocks,
        "reps_per_block": reps,
        "n_keys": n_keys,
        "evict_maxmemory": evict_mm,
    },
    "shard_balance": shard_balance,
    "window_flags": window_flags,
    "comparisons": comparisons,
    "syscalls": syscalls,
}

with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

prov = f"*(measured: {cpu_model} {nproc_s} logical CPUs, client {client_sha[:7]}, base {base_sha[:7]})*"
md = [
    "# Combined EC2 Speed Campaign: PRs `#103`, `#105`, and `#106`",
    "",
    f"**Status:** **`{status}`** (discards: `{discards}/{max_discards}`)  ",
    f"**Hardware:** {cpu_model} ({nproc_s} logical CPUs, {ram_gib_s} GiB RAM, Linux {kernel_ver}, {aof_fstype}, volume: {volume_info})  ",
    f"**CPU Isolation:** Server `{srv_cpus}`, Client `{cli_cpus}`  ",
    f"**Arms:** `client={client_sha[:7]}`, `base={base_sha[:7]}`, `p103={p103_sha[:7]}`, `p105={p105_sha[:7]}`, `p106={p106_sha[:7]}`, `p94={p94_sha[:7]}`  ",
    "**Pre-registration:** [`results/phase4/pr103_105_106_prereg.md`](pr103_105_106_prereg.md)  ",
    "",
]
if abort_reason:
    md += ["## Abort Reason", f"- {abort_reason}", ""]
if integrity_errors:
    md.append("## Integrity Errors")
    for e in integrity_errors:
        md.append(f"- {e}")
    md.append("")

def fmt_ci(ci):
    return f"`{ci['mean']:.3f}x` `[{ci['lo']:.3f}, {ci['hi']:.3f}]`"

if shard_balance:
    md += [
        "## Sub-campaign A — Deterministic Shard Distribution (`N=" + str(n_keys) + "`, 16 shards)",
        "",
        prov,
        "",
        "| Key Shape | Arm | Min | Max | `max/mean` | Empty Shards |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for shape, arms_d in shard_balance.items():
        for aname in ("base", "p103"):
            s = arms_d[aname]
            md.append(f"| `{shape}` | `{aname}` | `{s['min']}` | `{s['max']}` | `{s['max_over_mean']:.3f}` | `{s['empty_shards']}` |")
    md.append("")

if "p103_vs_base" in comparisons and comparisons["p103_vs_base"]:
    md += [
        "## Sub-campaign A — PR `#103` (`p103` vs `base`, AOF off)",
        "",
        prov,
        "",
        "| Cell | `base` QPS | `p103` QPS | `p103/base` 4-block `t` 95% (primary) | `p103/base` BCa 95% (descriptive) | `base` p99 (`us`) | `p103` p99 (`us`) | Min/Mean Win (`s`) | Flag | Errors | Checksum |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for cname, e in comparisons["p103_vs_base"].items():
        b, p = e["base"], e["p103"]
        errs = f"{b['error_replies']}/{p['error_replies']}"
        wstr = f"{e['window_min_secs']:.2f}/{min(b['rep_secs_mean'], p['rep_secs_mean']):.2f}"
        md.append(
            f"| `{cname}` | `{b['qps_mean']/1e6:.3f}M` | `{p['qps_mean']/1e6:.3f}M` | "
            f"{fmt_ci(e['ratio_block_t_95'])} | {fmt_ci(e['ratio_bca_95_descriptive'])} | "
            f"`{b['p99_mean_us']:.1f}` | `{p['p99_mean_us']:.1f}` | `{wstr}` | `{e['window_flag']}` | `{errs}` | `{e['reply_length_sum_status']}` |"
        )
    md.append("")

if "p105_vs_base" in comparisons and comparisons["p105_vs_base"]:
    md += [
        "## Sub-campaign B — PR `#105` (`p105` vs `base`, `evict_steady`)",
        "",
        prov,
        "",
        "| Cell | `base` QPS | `p105` QPS | `p105/base` 4-block `t` 95% (primary) | `p105/base` BCa 95% (descriptive) | `base` AOF B/SET | `p105` AOF B/SET | Min/Mean Win (`s`) | Flag | Errors | Checksum |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for cname, e in comparisons["p105_vs_base"].items():
        b, p = e["base"], e["p105"]
        errs = f"{b['error_replies']}/{p['error_replies']}"
        wstr = f"{e['window_min_secs']:.2f}/{min(b['rep_secs_mean'], p['rep_secs_mean']):.2f}"
        md.append(
            f"| `{cname}` | `{b['qps_mean']/1e6:.3f}M` | `{p['qps_mean']/1e6:.3f}M` | "
            f"{fmt_ci(e['ratio_block_t_95'])} | {fmt_ci(e['ratio_bca_95_descriptive'])} | "
            f"`{b['aof_bytes_per_set_mean']:.1f}` | `{p['aof_bytes_per_set_mean']:.1f}` | `{wstr}` | `{e['window_flag']}` | `{errs}` | `{e['reply_length_sum_status']}` |"
        )
    md.append("")

if "p106_vs_base" in comparisons and "p106_vs_p94" in comparisons and comparisons["p106_vs_base"]:
    md += [
        "## Sub-campaign C — PR `#106` (`p106` vs `base` and `p106` vs `p94`)",
        "",
        prov,
        "",
        "| Cell | `base` QPS | `p94` QPS | `p106` QPS | `p106/base` 4-block `t` 95% | `p106/p94` 4-block `t` 95% | Min Win (`s`) | Flag | Errors | Checksum |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]
    for cname in CELLS_C_NAMES:
        if cname not in comparisons["p106_vs_base"] or cname not in comparisons["p106_vs_p94"]:
            continue
        eb = comparisons["p106_vs_base"][cname]
        e94 = comparisons["p106_vs_p94"][cname]
        b, p94_d, p106_d = eb["base"], e94["p94"], eb["p106"]
        errs = f"{b['error_replies']}/{p94_d['error_replies']}/{p106_d['error_replies']}"
        if eb["window_min_secs"] is None or e94["window_min_secs"] is None:
            min_win_str = "N/A"
            wflag3 = eb["window_flag"]
        else:
            min_win_str = f"{min(eb['window_min_secs'], e94['window_min_secs']):.2f}"
            wflag3 = "UNDER_5S" if (eb["window_flag"] == "UNDER_5S" or e94["window_flag"] == "UNDER_5S") else eb["window_flag"]
        md.append(
            f"| `{cname}` | `{b['qps_mean']/1e6:.3f}M` | `{p94_d['qps_mean']/1e6:.3f}M` | `{p106_d['qps_mean']/1e6:.3f}M` | "
            f"{fmt_ci(eb['ratio_block_t_95'])} | {fmt_ci(e94['ratio_block_t_95'])} | `{min_win_str}` | `{wflag3}` | `{errs}` | `{eb['reply_length_sum_status']}` |"
        )
    md.append("")
    if "rw50_mix16_p16_everysec" in comparisons["p106_vs_base"] and "rw50_mix16_p16_everysec" in comparisons["p106_vs_p94"]:
        mix_b = comparisons["p106_vs_base"]["rw50_mix16_p16_everysec"]
        mix_94 = comparisons["p106_vs_p94"]["rw50_mix16_p16_everysec"]
        md += [
            "### Mixed Reader/Writer Breakdown (`rw50_mix16_p16_everysec`, `--reader-conns 16`)",
            "",
            prov,
            "",
            "| Metric | `base` | `p94` | `p106` | `p106/base` 4-block `t` 95% | `p106/p94` 4-block `t` 95% |",
            "| :--- | :---: | :---: | :---: | :---: | :---: |",
            f"| Reader QPS | `{mix_b['base']['reader_qps_mean']/1e6:.3f}M` | `{mix_94['p94']['reader_qps_mean']/1e6:.3f}M` | `{mix_b['p106']['reader_qps_mean']/1e6:.3f}M` | {fmt_ci(mix_b['reader_ratio_block_t_95'])} | {fmt_ci(mix_94['reader_ratio_block_t_95'])} |",
            f"| Writer QPS | `{mix_b['base']['writer_qps_mean']/1e6:.3f}M` | `{mix_94['p94']['writer_qps_mean']/1e6:.3f}M` | `{mix_b['p106']['writer_qps_mean']/1e6:.3f}M` | {fmt_ci(mix_b['writer_ratio_block_t_95'])} | {fmt_ci(mix_94['writer_ratio_block_t_95'])} |",
            f"| Reader p99 (`us`) | `{mix_b['base']['reader_p99_mean_us']:.1f}` | `{mix_94['p94']['reader_p99_mean_us']:.1f}` | `{mix_b['p106']['reader_p99_mean_us']:.1f}` | — | — |",
            f"| Overlap ratio | `{mix_b['base']['overlap_ratio_mean']:.3f}` | `{mix_94['p94']['overlap_ratio_mean']:.3f}` | `{mix_b['p106']['overlap_ratio_mean']:.3f}` | — | — |",
            "",
        ]

if syscalls:
    md += [
        "### Dedicated Untimed AOF-fd `write(2)` Syscall Counters (`strace -f -P <aof_path> -c -e trace=write`)",
        "",
        prov,
        "",
        "| Arm | Cell | Actual AOF `SET`s | Populate Share | AOF Bytes | AOF-fd `write(2)` Calls | `write(2)` / `SET` |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: |",
    ]
    for s in syscalls:
        md.append(
            f"| `{s['arm']}` | `rw50 {s['tag']} everysec` | `{s['actual_aof_sets']:,}` | "
            f"`{s['populate_share']*100:.2f}%` | `{s['aof_bytes']:,}` | `{s['write_calls']:,}` | `{s['writes_per_set']:.5f}` |"
        )
    md.append("")

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(md))

if status != "PASS":
    sys.stderr.write(f"ERROR: campaign finished with status={status} (abort={abort_reason}, integrity={integrity_errors})\n")
    sys.exit(1)
print(f"[campaign] Report written: {out_prefix}.json and {out_prefix}.md (Status: {status})")
PY
