#!/usr/bin/env bash
# Single-instance EC2 speed campaign for #84 AOF page-cache flush ablation v2 vs main (6ccbb2a):
#   - Shared client: 8beaa16 (merged PR #109 on main)
#   - Server arms (all based on main 6ccbb2a):
#       main      = 6ccbb2a (origin/main: PR #105 Option D + PR #118 fsync=no tick)
#       main_null = 6ccbb2a (identical main binary, independent interleaved null arm)
#       arm_a     = 8cb03b5 (UNSHIPPABLE reply-path write(2) no-op upper bound)
#       arm_b     = 56a0efa (c9fb0fd on 6ccbb2a minus Option B)
#       arm_c     = 3371adc (arm_b + writer target = max_seq only)
#
# Pre-registration: results/phase4/aof_ablation_v2_prereg.md
# Schedule source:  scripts/prereg_bounds.py::aof_ablation_v2_arm_order
# Analyzer:         scripts/analyze_aof_ablation_v2.py
#
# Usage:
#   scripts/bench_aof_ablation_v2.sh [options]
#     --dry-run                    Validate config and print locked params + 48-slot schedule
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --volume-info <text>         Block device IOPS/throughput description
#     --blocks <B>                 Cell-major interleaved blocks (default: 8)
#     --reps-per-block <R>         Replicates per block per cell (default: 5; total = B*R = 40)
#     --seed-base <N>              Base seed offset disjoint from v1 0..19 (default: 100)
#     --mid-delay-s <S>            Seconds into timed cell before taking mid snapshot (default: 15)
#     --ops-rw-p16 <N>             Ops/rep for rw50 P=16 everysec/no (default: 7500000)
#     --ops-rw-p1 <N>              Ops/rep for rw50 P=1 everysec/no (default: 3500000)
#     --ops-rw-mix16 <N>           Ops/rep for rw50_mix16 P=16 everysec (default: 30000000)
#     --ops-evict-p16 <N>          Ops/rep for evict P=16 everysec (default: 900000)
#     --n-keys <N>                 Key count for timed cells (default: 50000)
#     --evict-maxmemory <B>        maxmemory bytes for evict_p16_everysec (default: 4194304)
#     --min-free-gib <G>           Minimum free GiB required on AOF device (default: 20)
#     --max-discards <D>           Max discarded blocks before aborting UNRUN (default: 2)
#     --out-prefix <path>          Output prefix for .json and _artifacts/
#                                  (default: results/quick/aof_ablation_v2_bench)
#     --allow-dirty                Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export HOME="${HOME:-/root}"
export PATH="$HOME/.cargo/bin:$PATH"

DRY_RUN=0
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
VOLUME_INFO="gp3 3000 IOPS 125 MiB/s baseline"
BLOCKS=8
REPS_PER_BLOCK=5
SEED_BASE=100
MID_DELAY_S=15
OPS_RW_P16=7500000
OPS_RW_P1=3500000
OPS_RW_MIX16=30000000
OPS_EVICT_P16=900000
N_KEYS=50000
EVICT_MAXMEMORY=4194304
MIN_FREE_GIB=20
MAX_DISCARDS=2
OUT_PREFIX="results/quick/aof_ablation_v2_bench"
ALLOW_DIRTY=0

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
MAIN_SHA="6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb"
ARM_A_SHA="8cb03b50a5fca27950d24df04f5a3d22ed4fd826"
ARM_B_SHA="56a0efafe26527c8d3dd295ee43740b1ef5af042"
ARM_C_SHA="3371adc7fdf69e0b545831e91f56043c974a883f"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --volume-info) VOLUME_INFO="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --seed-base) SEED_BASE="$2"; shift 2 ;;
    --mid-delay-s) MID_DELAY_S="$2"; shift 2 ;;
    --ops-rw-p16) OPS_RW_P16="$2"; shift 2 ;;
    --ops-rw-p1) OPS_RW_P1="$2"; shift 2 ;;
    --ops-rw-mix16) OPS_RW_MIX16="$2"; shift 2 ;;
    --ops-evict-p16) OPS_EVICT_P16="$2"; shift 2 ;;
    --n-keys) N_KEYS="$2"; shift 2 ;;
    --evict-maxmemory) EVICT_MAXMEMORY="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --max-discards) MAX_DISCARDS="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

case "$BLOCKS" in
  4|5|6|8) ;;
  *) echo "ERROR: --blocks must be one of 4,5,6,8 (matching aof_ablation_v2_arm_order & T_CRIT_95; got: $BLOCKS)." >&2; exit 2 ;;
esac
if [[ "$REPS_PER_BLOCK" -lt 2 ]]; then
  echo "ERROR: --reps-per-block must be >= 2." >&2
  exit 2
fi
if [[ "$SEED_BASE" -lt 0 ]]; then
  echo "ERROR: --seed-base must be >= 0." >&2
  exit 2
fi
if [[ "$MID_DELAY_S" -lt 1 ]]; then
  echo "ERROR: --mid-delay-s must be >= 1." >&2
  exit 2
fi

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

if [[ "$OUT_PREFIX" != /* ]]; then
  OUT_PREFIX="$REPO_ROOT/$OUT_PREFIX"
fi
ART_DIR="${OUT_PREFIX}_artifacts"

# Verify all required pinned SHAs exist locally.
for sha in "$CLIENT_SHA" "$MAIN_SHA" "$ARM_A_SHA" "$ARM_B_SHA" "$ARM_C_SHA"; do
  git rev-parse --verify "${sha}^{commit}" >/dev/null
done

# 6 cells in fixed index order 0..5: cell_name|workload|pipeline|fsync_mode|ops|maxmemory|reader_conns
CELL_SPECS=(
  "rw50_p16_everysec|rw50|16|everysec|${OPS_RW_P16}|0|0"
  "rw50_p16_no|rw50|16|no|${OPS_RW_P16}|0|0"
  "rw50_p1_everysec|rw50|1|everysec|${OPS_RW_P1}|0|0"
  "rw50_p1_no|rw50|1|no|${OPS_RW_P1}|0|0"
  "rw50_mix16_p16_everysec|rw50|16|everysec|${OPS_RW_MIX16}|0|16"
  "evict_p16_everysec|evict_steady|16|everysec|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}|0"
)

# Import the deterministic arm-order schedule directly from scripts/prereg_bounds.py
# (never re-derive the schedule in bash).
cell_arm_order() {
  local b="$1"
  local cell_idx="$2"
  python3 - "$REPO_ROOT/scripts" "$b" "$cell_idx" <<'PY'
import sys
scripts_dir, b_s, c_s = sys.argv[1:]
sys.path.insert(0, scripts_dir)
import prereg_bounds as pb
print(" ".join(pb.aof_ablation_v2_arm_order(int(b_s), int(c_s))))
PY
}

SEED_END=$((SEED_BASE + BLOCKS * REPS_PER_BLOCK - 1))

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Campaign A (#84) AOF page-cache flush ablation v2 (cell-major)"
  echo "[dry-run] Pre-registration: results/phase4/aof_ablation_v2_prereg.md"
  echo "[dry-run] Schedule source: scripts/prereg_bounds.py::aof_ablation_v2_arm_order"
  echo "[dry-run] Pinned commits (all verified locally):"
  echo "  client    = ${CLIENT_SHA}"
  echo "  main      = ${MAIN_SHA}"
  echo "  main_null = ${MAIN_SHA} (reuses main binary)"
  echo "  arm_a     = ${ARM_A_SHA} (UNSHIPPABLE reply-path write(2) no-op)"
  echo "  arm_b     = ${ARM_B_SHA} (minus Option B)"
  echo "  arm_c     = ${ARM_C_SHA} (minus Option B + target=max_seq)"
  echo "[dry-run] Locked parameters:"
  echo "  schedule_mode   = cell_major"
  echo "  blocks          = ${BLOCKS}"
  echo "  reps_per_block  = ${REPS_PER_BLOCK}"
  echo "  seed_base       = ${SEED_BASE} (seeds ${SEED_BASE}..${SEED_END})"
  echo "  mid_delay_s     = ${MID_DELAY_S}"
  echo "  n_keys          = ${N_KEYS}"
  echo "  evict_maxmemory = ${EVICT_MAXMEMORY}"
  echo "  ops_rw_p16      = ${OPS_RW_P16}"
  echo "  ops_rw_p1       = ${OPS_RW_P1}"
  echo "  ops_rw_mix16    = ${OPS_RW_MIX16}"
  echo "  ops_evict_p16   = ${OPS_EVICT_P16}"
  echo "  server_cpus     = ${SERVER_CPUS}"
  echo "  client_cpus     = ${CLIENT_CPUS}"
  echo "  min_free_gib    = ${MIN_FREE_GIB}"
  echo "  max_discards    = ${MAX_DISCARDS}"
  echo "[dry-run] Volume info: ${VOLUME_INFO}"
  echo "[dry-run] Output prefix: ${OUT_PREFIX}"
  echo "[dry-run] Cells (${#CELL_SPECS[@]}):"
  for ((c = 0; c < ${#CELL_SPECS[@]}; c++)); do
    echo "  [${c}] ${CELL_SPECS[$c]}"
  done
  echo "[dry-run] Cell-major 48-slot schedule (block -> cell -> 5 arms):"
  for ((b = 0; b < BLOCKS; b++)); do
    seed_offset=$((SEED_BASE + b * REPS_PER_BLOCK))
    for ((c = 0; c < ${#CELL_SPECS[@]}; c++)); do
      IFS='|' read -r cell_name _ <<<"${CELL_SPECS[$c]}"
      echo "  block_${b} cell_${c} (${cell_name}, seed_offset=${seed_offset}): $(cell_arm_order "$b" "$c")"
    done
  done
  echo "[dry-run] Post-run analyzer:"
  echo "  python3 scripts/analyze_aof_ablation_v2.py --raw-dir ${ART_DIR}/raw --blocks ${BLOCKS} --reps-per-block ${REPS_PER_BLOCK} --meta-json ${ART_DIR}/campaign_meta.json --snapshots-jsonl ${ART_DIR}/logs/host_snapshots.jsonl --out-json ${OUT_PREFIX}.json"
  echo "[dry-run] No binaries built, no servers started, no benchmarks executed."
  exit 0
fi

mkdir -p "$(dirname "$OUT_PREFIX")" "$ART_DIR/raw" "$ART_DIR/logs" "$ART_DIR/discarded" "$ART_DIR/bins"

ABORT_REASON=""
REPORT_WRITTEN=0
SERVER_PID=""

write_unrun_fallback() {
  local rc=$?
  if [[ -n "$SERVER_PID" ]]; then
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
  if [[ "$REPORT_WRITTEN" -eq 0 ]]; then
    local reason="${ABORT_REASON:-aborted early with exit code $rc}"
    python3 - "$OUT_PREFIX" "$reason" "$CLIENT_SHA" "$MAIN_SHA" "$ARM_A_SHA" "$ARM_B_SHA" "$ARM_C_SHA" <<'PY'
import json, sys
out_prefix, reason, client_sha, main_sha, arm_a_sha, arm_b_sha, arm_c_sha = sys.argv[1:]
payload = {
    "status": "UNRUN",
    "abort_reason": reason,
    "arms": {
        "client": client_sha,
        "main": main_sha,
        "main_null": main_sha,
        "arm_a": arm_a_sha,
        "arm_b": arm_b_sha,
        "arm_c": arm_c_sha,
    },
}
with open(f"{out_prefix}.json", "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
PY
  fi
}
trap write_unrun_fallback EXIT

if [[ -n "$(git status --porcelain)" ]]; then
  if [[ "$ALLOW_DIRTY" -ne 1 ]]; then
    ABORT_REASON="git working tree is dirty; commit or stash before running (or pass --allow-dirty for scratch)"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
fi

if ! command -v top >/dev/null 2>&1; then
  ABORT_REASON="required host-load tool not found on PATH: top"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi

if [[ -z "$AOF_DIR" ]]; then
  AOF_DIR="$ART_DIR/aof"
fi
mkdir -p "$AOF_DIR"

AOF_FSTYPE="$(df -T "$AOF_DIR" | awk 'NR==2 {print $2}')"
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

build_bin() {
  local name="$1"
  local sha="$2"
  local bin_name="$3"
  local out_path="$4"
  echo "[campaign] Building ${name} (${bin_name} @ ${sha:0:7})..."
  local wt="$ART_DIR/wt_${name}"
  local target_dir="$ART_DIR/cargo_target_${name}"
  rm -rf "$wt" "$target_dir"
  git worktree add --detach -q "$wt" "$sha"
  (cd "$wt" && CARGO_TARGET_DIR="$target_dir" cargo build --release --locked --bin "$bin_name" >/dev/null)
  cp "$target_dir/release/$bin_name" "$out_path"
  rm -rf "$target_dir"
  git worktree remove --force "$wt"
}

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
build_bin "client" "$CLIENT_SHA" "fair_comparative_bench" "$BIN_BENCH"
build_bin "main" "$MAIN_SHA" "expanse-kv" "$ART_DIR/bins/expanse_main"
build_bin "arm_a" "$ARM_A_SHA" "expanse-kv" "$ART_DIR/bins/expanse_arm_a"
build_bin "arm_b" "$ARM_B_SHA" "expanse-kv" "$ART_DIR/bins/expanse_arm_b"
build_bin "arm_c" "$ARM_C_SHA" "expanse-kv" "$ART_DIR/bins/expanse_arm_c"

SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
SHA_MAIN_BIN="$(sha256sum "$ART_DIR/bins/expanse_main" | awk '{print $1}')"
SHA_ARM_A_BIN="$(sha256sum "$ART_DIR/bins/expanse_arm_a" | awk '{print $1}')"
SHA_ARM_B_BIN="$(sha256sum "$ART_DIR/bins/expanse_arm_b" | awk '{print $1}')"
SHA_ARM_C_BIN="$(sha256sum "$ART_DIR/bins/expanse_arm_c" | awk '{print $1}')"

# Verify all four distinct server arm binaries have pairwise-distinct SHA-256 digests.
python3 - "$SHA_MAIN_BIN" "$SHA_ARM_A_BIN" "$SHA_ARM_B_BIN" "$SHA_ARM_C_BIN" <<'PY'
import sys
names = ["main", "arm_a", "arm_b", "arm_c"]
seen = {}
for name, digest in zip(names, sys.argv[1:]):
    if digest in seen:
        sys.stderr.write(f"ERROR: arm {name} has identical binary SHA-256 to {seen[digest]} ({digest})\n")
        sys.exit(1)
    seen[digest] = name
PY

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

pin_cmd() {
  local cpus="$1"; shift
  if command -v taskset >/dev/null 2>&1; then
    exec taskset -c "$cpus" "$@"
  else
    exec "$@"
  fi
}

snapshot_host() {
  local label="$1"
  local ignore_pids="${2:-}"
  local client_alive="${3:-}"
  local load_now free_now freq_khz gov top_tmp top_rc py_rc
  load_now="$(awk '{print $1}' /proc/loadavg)"
  free_now="$(check_free_gib)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
  top_tmp="$(mktemp)"
  top_rc=0
  LC_ALL=C top -bn2 -d 0.2 >"$top_tmp" 2>/dev/null || top_rc=$?
  py_rc=0
  python3 - "$label" "$load_now" "$free_now" "$MIN_FREE_GIB" "$freq_khz" "$gov" \
    "$ignore_pids" "$$" "$ART_DIR/logs/host_snapshots.jsonl" "$top_tmp" "$top_rc" "$client_alive" <<'PY' || py_rc=$?
import json, math, os, sys, time
label, load_now, free_now, min_free, freq_khz, gov, ignore_s, self_pid_s, out_path, top_path, top_rc_s, client_alive_s = sys.argv[1:]
ignore = {int(self_pid_s), os.getpid(), os.getppid()}
for tok in ignore_s.split(","):
    tok = tok.strip()
    if tok.isdigit():
        ignore.add(int(tok))

top_ok = int(top_rc_s) == 0
try:
    with open(top_path, encoding="utf-8", errors="replace") as f:
        top_out = f.read()
except OSError:
    top_out = ""
    top_ok = False

# top -bn2 outputs two "PID USER" tables (first is since-boot, second is delta).
sections = top_out.split("PID USER")
has_delta_section = len(sections) >= 3
rows_text = sections[-1] if has_delta_section else ""

def is_kernel_thread(pid: int, cmd: str) -> bool:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return len(f.read()) == 0
    except OSError:
        return cmd.startswith("[") and cmd.endswith("]")

foreign = []
parsed_rows = 0
parse_error = False
for line in rows_text.splitlines():
    parts = line.split()
    if not parts or not parts[0].isdigit():
        continue
    if len(parts) < 12:
        parse_error = True
        continue
    pid = int(parts[0])
    try:
        cpu = float(parts[8])
    except ValueError:
        parse_error = True
        continue
    if not math.isfinite(cpu):
        parse_error = True
        continue
    parsed_rows += 1
    cmd = parts[11]
    if pid in ignore or cmd == "top":
        continue
    if not is_kernel_thread(pid, cmd):
        foreign.append({"pid": pid, "cpu_pct": cpu, "cmd": cmd})

cpu_available = top_ok and has_delta_section and parsed_rows > 0 and not parse_error
if not cpu_available:
    foreign = []
    max_foreign = None
    dirty_reason = (
        f"free_gib={free_now}<{min_free}"
        if int(free_now) < int(min_free)
        else "foreign_cpu_unavailable"
    )
else:
    foreign.sort(key=lambda x: x["cpu_pct"], reverse=True)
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
    "clean": dirty_reason is None,
    "dirty_reason": dirty_reason,
}
if client_alive_s in ("true", "false"):
    rec["client_alive"] = client_alive_s == "true"
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
if dirty_reason is not None:
    sys.stderr.write(f"[campaign] SNAPSHOT DIRTY ({label}): {dirty_reason}\n")
    sys.exit(1)
PY
  rm -f "$top_tmp"
  return "$py_rc"
}

stop_server() {
  if [[ -n "$SERVER_PID" ]]; then
    kill -INT "$SERVER_PID" 2>/dev/null || kill "$SERVER_PID" 2>/dev/null || true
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

PORT=16395
DISCARDS=0

run_one_cell() {
  local blk="$1"
  local arm="$2"
  local cell_name="$3"
  local workload="$4"
  local pipeline="$5"
  local fsync_mode="$6"
  local ops="$7"
  local maxmemory="$8"
  local reader_conns="$9"
  local seed_offset="${10}"
  local out_dir="${11}"

  local bin_arm="$arm"
  if [[ "$arm" == "main_null" ]]; then
    bin_arm="main"
  fi
  local srv_bin="$ART_DIR/bins/expanse_${bin_arm}"
  local aof_path="${AOF_DIR}/${arm}_b${blk}_${cell_name}.aof"
  rm -f "$aof_path"

  local srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
  if [[ "$maxmemory" != "0" ]]; then
    srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)
  fi

  local srv_log="$ART_DIR/logs/srv_${arm}_b${blk}_${cell_name}.log"
  pin_cmd "$SERVER_CPUS" "$srv_bin" "${srv_args[@]}" >"$srv_log" 2>&1 &
  SERVER_PID=$!

  local ready=0
  for _ in $(seq 1 100); do
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
      break
    fi
    if python3 -c "import socket; s=socket.create_connection(('127.0.0.1', $PORT), 0.1); s.sendall(b'*1\r\n\$4\r\nPING\r\n'); d=s.recv(16); s.close(); assert d.startswith(b'+PONG')" 2>/dev/null && kill -0 "$SERVER_PID" 2>/dev/null; then
      ready=1
      break
    fi
    sleep 0.05
  done
  if [[ "$ready" -ne 1 ]]; then
    stop_server
    ABORT_REASON="server failed to start for ${arm}/b${blk}/${cell_name}"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  local dirty=0
  if ! snapshot_host "${arm}_b${blk}_${cell_name}_pre" "$SERVER_PID"; then
    dirty=1
  fi

  local out_json="$out_dir/${cell_name}.json"
  local cli_err="$ART_DIR/logs/cli_${arm}_b${blk}_${cell_name}.err"
  local cli_args=(
    --host 127.0.0.1
    --port "$PORT"
    --workload "$workload"
    --key-shape prefix37
    --n-keys "$N_KEYS"
    --value-bytes 64
    --conns 32
    --pipeline "$pipeline"
    --total-ops "$ops"
    --replicates "$REPS_PER_BLOCK"
    --seed-offset "$seed_offset"
  )
  if [[ "$reader_conns" != "0" ]]; then
    cli_args+=(--reader-conns "$reader_conns")
  fi

  pin_cmd "$CLIENT_CPUS" "$BIN_BENCH" "${cli_args[@]}" >"$out_json" 2>"$cli_err" &
  local cli_pid=$!

  # Wait MID_DELAY_S seconds into the timed window (checking every 1s so short
  # scratch runs do not stall), then capture the mid-window host snapshot and
  # record whether the client process was alive when mid was taken.
  local waited=0
  while [[ "$waited" -lt "$MID_DELAY_S" ]]; do
    if ! kill -0 "$cli_pid" 2>/dev/null; then
      break
    fi
    sleep 1
    waited=$((waited + 1))
  done
  if kill -0 "$cli_pid" 2>/dev/null; then
    if ! snapshot_host "${arm}_b${blk}_${cell_name}_mid" "${SERVER_PID},${cli_pid}" "true"; then
      dirty=1
    fi
  else
    if ! snapshot_host "${arm}_b${blk}_${cell_name}_mid" "$SERVER_PID" "false"; then
      dirty=1
    fi
  fi

  local cli_rc=0
  wait "$cli_pid" || cli_rc=$?

  if ! snapshot_host "${arm}_b${blk}_${cell_name}_post" "$SERVER_PID"; then
    dirty=1
  fi
  stop_server

  if [[ "$cli_rc" -ne 0 ]]; then
    rm -f "$aof_path"
    ABORT_REASON="client failed (rc=${cli_rc}) for ${arm}/b${blk}/${cell_name}"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  if [[ ! -f "$aof_path" ]]; then
    ABORT_REASON="AOF file missing after run: $aof_path"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi
  local aof_bytes
  aof_bytes="$(stat -c %s "$aof_path")"
  rm -f "$aof_path"
  if [[ "$aof_bytes" -le 0 ]]; then
    ABORT_REASON="AOF file empty after run: $aof_path"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  return "$dirty"
}

# Cell-major loop nesting: block -> cell -> 5 arms (per aof_ablation_v2_prereg.md §3.1).
for ((b = 0; b < BLOCKS; b++)); do
  seed_offset=$((SEED_BASE + b * REPS_PER_BLOCK))
  while true; do
    block_dirty=0
    echo "[campaign] Starting block ${b}/${BLOCKS} (seed_offset=${seed_offset}, mode=cell_major)"
    for ((c = 0; c < ${#CELL_SPECS[@]}; c++)); do
      IFS='|' read -r cell_name workload pipeline fsync_mode ops maxmemory reader_conns <<<"${CELL_SPECS[$c]}"
      order="$(cell_arm_order "$b" "$c")"
      echo "[campaign]   block_${b} cell_${c} (${cell_name}): order=${order}"
      for arm in $order; do
        out_dir="$ART_DIR/raw/${arm}/block_${b}"
        mkdir -p "$out_dir"
        rc=0
        run_one_cell "$b" "$arm" "$cell_name" "$workload" "$pipeline" "$fsync_mode" \
          "$ops" "$maxmemory" "$reader_conns" "$seed_offset" "$out_dir" || rc=$?
        if [[ "$rc" -eq 2 ]]; then
          exit 1
        elif [[ "$rc" -eq 1 ]]; then
          block_dirty=1
        fi
      done
    done
    if [[ "$block_dirty" -eq 0 ]]; then
      break
    fi
    DISCARDS=$((DISCARDS + 1))
    echo "[campaign] Discarding dirty block ${b} (discard ${DISCARDS}/${MAX_DISCARDS})" >&2
    mkdir -p "$ART_DIR/discarded/block_${b}_d${DISCARDS}"
    for arm in main main_null arm_a arm_b arm_c; do
      if [[ -d "$ART_DIR/raw/${arm}/block_${b}" ]]; then
        mv "$ART_DIR/raw/${arm}/block_${b}" "$ART_DIR/discarded/block_${b}_d${DISCARDS}/${arm}"
      fi
    done
    if [[ "$DISCARDS" -gt "$MAX_DISCARDS" ]]; then
      ABORT_REASON="exceeded max_discards (${MAX_DISCARDS}) at block ${b}"
      echo "ERROR: ${ABORT_REASON}" >&2
      exit 1
    fi
  done
done

CPU_MODEL="$(awk -F: '/model name/{gsub(/^[ \t]+/,"",$2); print $2; exit}' /proc/cpuinfo 2>/dev/null || echo unknown)"
KERNEL_REL="$(uname -sr)"
python3 - "$ART_DIR/campaign_meta.json" "$ART_DIR/logs/host_snapshots.jsonl" \
  "$CPU_MODEL" "$NPROC" "$KERNEL_REL" "$VOLUME_INFO" \
  "$CLIENT_SHA" "$MAIN_SHA" "$ARM_A_SHA" "$ARM_B_SHA" "$ARM_C_SHA" \
  "$SHA_CLIENT_BIN" "$SHA_MAIN_BIN" "$SHA_ARM_A_BIN" "$SHA_ARM_B_BIN" "$SHA_ARM_C_BIN" \
  "$BLOCKS" "$REPS_PER_BLOCK" "$SEED_BASE" "$MID_DELAY_S" "$N_KEYS" "$EVICT_MAXMEMORY" \
  "$OPS_RW_P16" "$OPS_RW_P1" "$OPS_RW_MIX16" "$OPS_EVICT_P16" \
  "$SERVER_CPUS" "$CLIENT_CPUS" "$DISCARDS" "$MAX_DISCARDS" <<'PY'
import json, os, sys
(
    out_path, snap_path,
    cpu_model, nproc_s, kernel_rel, volume_info,
    client_sha, main_sha, arm_a_sha, arm_b_sha, arm_c_sha,
    sha_client_bin, sha_main_bin, sha_arm_a_bin, sha_arm_b_bin, sha_arm_c_bin,
    blocks_s, reps_s, seed_base_s, mid_delay_s, n_keys_s, evict_mm_s,
    ops_rw_p16_s, ops_rw_p1_s, ops_rw_mix16_s, ops_evict_p16_s,
    server_cpus, client_cpus, discards_s, max_discards_s,
) = sys.argv[1:]

snaps = []
if os.path.isfile(snap_path):
    with open(snap_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                snaps.append(json.loads(line))

snap_summary = {
    "count": len(snaps),
    "clean_count": sum(1 for s in snaps if s.get("clean")),
    "dirty_count": sum(1 for s in snaps if not s.get("clean")),
    "max_loadavg_1m": max((s["loadavg_1m"] for s in snaps), default=None),
    "max_foreign_cpu_pct": max(
        (s["max_foreign_cpu_pct"] for s in snaps if s.get("max_foreign_cpu_pct") is not None),
        default=None,
    ),
    "min_free_gib": min((s["free_gib"] for s in snaps), default=None),
}

# Record per-run mid-snapshot offset from pre and client liveness in run metadata.
import re as _re
_lbl_re = _re.compile(r"^([a-z_]+)_b(\d+)_([a-z0-9_]+)_(pre|mid|post)$")
_attempts = {}
for s in snaps:
    lbl = s.get("label")
    ts = s.get("ts")
    if not isinstance(lbl, str) or not isinstance(ts, (int, float)):
        continue
    m = _lbl_re.match(lbl)
    if not m:
        continue
    run_id = f"{m.group(1)}_b{m.group(2)}_{m.group(3)}"
    phase = m.group(4)
    if phase == "pre":
        _attempts[run_id] = {"pre": float(ts)}
    elif phase == "mid":
        e = _attempts.setdefault(run_id, {})
        e["mid"] = float(ts)
        e["client_alive"] = s.get("client_alive")
    else:
        _attempts.setdefault(run_id, {})[phase] = float(ts)

mid_snapshots_meta = {}
for run_id, e in sorted(_attempts.items()):
    pre_ts = e.get("pre")
    mid_ts = e.get("mid")
    post_ts = e.get("post")
    mid_snapshots_meta[run_id] = {
        "mid_offset_s": (mid_ts - pre_ts) if (pre_ts is not None and mid_ts is not None) else None,
        "cell_span_s": (post_ts - pre_ts) if (pre_ts is not None and post_ts is not None) else None,
        "post_margin_s": (post_ts - mid_ts) if (post_ts is not None and mid_ts is not None) else None,
        "client_alive": e.get("client_alive"),
    }

meta = {
    "hardware": {
        "cpu_model": cpu_model,
        "logical_cpus": int(nproc_s),
        "kernel": kernel_rel,
        "volume_info": volume_info,
    },
    "arms": {
        "client": client_sha,
        "main": main_sha,
        "main_null": main_sha,
        "arm_a": arm_a_sha,
        "arm_b": arm_b_sha,
        "arm_c": arm_c_sha,
    },
    "binary_sha256": {
        "client": sha_client_bin,
        "main": sha_main_bin,
        "main_null": sha_main_bin,
        "arm_a": sha_arm_a_bin,
        "arm_b": sha_arm_b_bin,
        "arm_c": sha_arm_c_bin,
    },
    "parameters": {
        "schedule_mode": "cell_major",
        "blocks": int(blocks_s),
        "reps_per_block": int(reps_s),
        "seed_base": int(seed_base_s),
        "mid_delay_s": int(mid_delay_s),
        "n_keys": int(n_keys_s),
        "evict_maxmemory": int(evict_mm_s),
        "ops_rw_p16": int(ops_rw_p16_s),
        "ops_rw_p1": int(ops_rw_p1_s),
        "ops_rw_mix16": int(ops_rw_mix16_s),
        "ops_evict_p16": int(ops_evict_p16_s),
        "server_cpus": server_cpus,
        "client_cpus": client_cpus,
    },
    "discards": int(discards_s),
    "max_discards": int(max_discards_s),
    "host_snapshots_summary": snap_summary,
    "mid_snapshots": mid_snapshots_meta,
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(meta, f, indent=2)
    f.write("\n")
PY

echo "[campaign] Running fail-loud v2 analyzer scripts/analyze_aof_ablation_v2.py..."
ANALYZER_RC=0
python3 "$REPO_ROOT/scripts/analyze_aof_ablation_v2.py" \
  --raw-dir "$ART_DIR/raw" \
  --blocks "$BLOCKS" \
  --reps-per-block "$REPS_PER_BLOCK" \
  --meta-json "$ART_DIR/campaign_meta.json" \
  --snapshots-jsonl "$ART_DIR/logs/host_snapshots.jsonl" \
  --out-json "${OUT_PREFIX}.json" || ANALYZER_RC=$?
if [[ -s "${OUT_PREFIX}.json" ]]; then
  REPORT_WRITTEN=1
fi
exit "$ANALYZER_RC"
