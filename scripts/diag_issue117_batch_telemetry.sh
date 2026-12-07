#!/usr/bin/env bash
# Diagnostic runner for #117 (post-Redesign-D per-batch eviction telemetry
# and timed re-anchor). Follow-up to scripts/diag_pr105_residual.sh.
#
# Pre-registration (DRAFT): results/phase4/issue117_batch_telemetry_prereg.md
# Analyzer:                 scripts/analyze_issue117_diag.py
#
# Usage:
#   scripts/diag_issue117_batch_telemetry.sh [options]
#     --dry-run                Validate config and print plan; launch nothing
#     --scratch                Allow running in DRAFT/scratch mode (writes strictly under results/quick/)
#     --allow-dirty            Permit running on a dirty git working tree (scratch only)
#     --server-cpus <list>     CPU list for server arm (default: 0-7)
#     --client-cpus <list>     CPU list for client driver (default: 8-15)
#     --aof-dir <path>         Directory on a real block device for AOF files
#     --blocks <B>             Phase A timed blocks (default: 4)
#     --reps-per-block <R>     Phase A replicates per block (default: 3; must be >= 2)
#     --diag-replicates <R>    Phase B main_diag replicates per cell (default: 2; must be >= 2)
#     --min-free-gib <G>       Minimum free GiB required (default: 20)
#     --out-prefix <path>      Output prefix under results/quick/
#                              (default: results/quick/issue117_batch_telemetry)

set -euo pipefail
export HOME="${HOME:-/root}"
export PATH="$HOME/.cargo/bin:$PATH"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

DRY_RUN=0
SCRATCH=0
ALLOW_DIRTY=0
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
BLOCKS=4
REPS_PER_BLOCK=3
DIAG_REPLICATES=2
N_KEYS=50000
EVICT_MAXMEMORY=4194304
OPS_NOPRESSURE_P16=6000000
OPS_EVICT_P1=750000
OPS_EVICT_P16=900000
# Shared §8.11 host-hygiene thresholds passed identically to snapshot_host and
# scripts/analyze_issue117_diag.py (single source of truth).
MAX_FOREIGN_CPU_PCT=50.0
MIN_FREE_GIB=20
MAX_PRE_LOADAVG_1M=8.0
OUT_PREFIX="results/quick/issue117_batch_telemetry"
PORT=16398

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
PARENT_SHA="19321a0419079754aa5bec50a611375fdd1fbb29"
MAIN_SHA="93e22b41e45af6f5f770e426d9910fdca919ba6f"
DIAG_SHA="HEAD"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --scratch) SCRATCH=1; shift ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --diag-replicates) DIAG_REPLICATES="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,23p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ ! "$BLOCKS" =~ ^[0-9]+$ ]] || [[ "$BLOCKS" -lt 2 ]]; then
  echo "ERROR: --blocks must be an integer >= 2 (got: $BLOCKS)" >&2
  exit 2
fi
if [[ ! "$REPS_PER_BLOCK" =~ ^[0-9]+$ ]] || [[ "$REPS_PER_BLOCK" -lt 2 ]]; then
  echo "ERROR: --reps-per-block must be an integer >= 2 (got: $REPS_PER_BLOCK)" >&2
  exit 2
fi
if [[ ! "$DIAG_REPLICATES" =~ ^[0-9]+$ ]] || [[ "$DIAG_REPLICATES" -lt 2 ]]; then
  echo "ERROR: --diag-replicates must be an integer >= 2 (got: $DIAG_REPLICATES)" >&2
  exit 2
fi

# Canonicalize --out-prefix via os.path.realpath to defeat ../ traversal (AGENTS.md §8.5).
CANON_OUT_PREFIX="$(python3 - "$REPO_ROOT" "$OUT_PREFIX" <<'PY'
import os, sys
repo_root = os.path.realpath(sys.argv[1])
raw_out = sys.argv[2]
full = raw_out if os.path.isabs(raw_out) else os.path.join(repo_root, raw_out)
canon = os.path.realpath(full)
quick_root = os.path.realpath(os.path.join(repo_root, "results", "quick"))
if os.path.commonpath([quick_root, canon]) != quick_root or canon == quick_root:
    sys.stderr.write(
        f"ERROR: --out-prefix must resolve strictly inside results/quick/ (got: {raw_out} -> {canon})\n"
    )
    sys.exit(2)
print(canon)
PY
)"
OUT_PREFIX="$CANON_OUT_PREFIX"
ART_DIR="${OUT_PREFIX}_artifacts"

for sha in "$CLIENT_SHA" "$PARENT_SHA" "$MAIN_SHA"; do
  git rev-parse --verify "${sha}^{commit}" >/dev/null
done
DIAG_RESOLVED_SHA="$(git rev-parse --verify "${DIAG_SHA}^{commit}")"

# Target cells: cell_name|pipeline|fsync_mode|ops|maxmemory
CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|${OPS_NOPRESSURE_P16}|0"
  "evict_p16_no|16|no|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}"
  "evict_p16_everysec|16|everysec|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}"
  "evict_p1_no|1|no|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}"
  "evict_p1_everysec|1|everysec|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}"
)

PROF_CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|${OPS_NOPRESSURE_P16}|0"
  "evict_p16_everysec|16|everysec|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}"
)

if [[ "$DRY_RUN" -eq 1 ]]; then
  cat <<EOF
[dry-run] #117 post-Redesign-D diagnostic plan (DRAFT — NOT LOCKED)
  client_sha:       ${CLIENT_SHA}
  parent_sha:       ${PARENT_SHA}
  main_sha:         ${MAIN_SHA}
  main_null_sha:    ${MAIN_SHA} (byte-identical copy of main binary)
  main_diag_sha:    ${DIAG_RESOLVED_SHA} (--features diag-batch-telemetry, identical RUSTFLAGS)
  phase_a_schedule: cell-major B=${BLOCKS} x R=${REPS_PER_BLOCK} (seed_base=300; arms: parent, main, main_null; mid snapshot between every arm)
  observer_check:   evict_nopressure_p16_everysec (main_diag vs main, R=2, seed_offset=390 -> observer_effect/)
  phase_b_perf:     same-basename (bins/parent/expanse-kv, bins/main/expanse-kv, bins/main_null/expanse-kv)
  phase_b_diag:     1 fresh server process/cell; --populate-only first (outside window), then [start_unix_ns, end_unix_ns] window around --skip-populate (R=${DIAG_REPLICATES}, seed_offset=400+idx, clean SIGTERM NDJSON dump + windows.json)
  cells:            evict_nopressure_p16_everysec, evict_p16_no, evict_p16_everysec, evict_p1_no, evict_p1_everysec
  server_cpus:      ${SERVER_CPUS}
  client_cpus:      ${CLIENT_CPUS}
  hygiene_limits:   max_foreign_cpu_pct=${MAX_FOREIGN_CPU_PCT}, min_free_gib=${MIN_FREE_GIB}, max_pre_loadavg_1m=${MAX_PRE_LOADAVG_1M}
  out_prefix:       ${OUT_PREFIX}
  analyzer:         python3 scripts/analyze_issue117_diag.py --telemetry-dir ${ART_DIR}/telemetry --snapshots-jsonl ${ART_DIR}/logs/host_snapshots.jsonl --timed-raw-dir ${ART_DIR}/timed_raw --observer-dir ${ART_DIR}/observer_effect --windows-json ${ART_DIR}/telemetry/windows.json --blocks ${BLOCKS} --max-foreign-cpu-pct ${MAX_FOREIGN_CPU_PCT} --min-free-gib ${MIN_FREE_GIB} --max-pre-loadavg-1m ${MAX_PRE_LOADAVG_1M} --out-json ${OUT_PREFIX}.json
EOF
  exit 0
fi

if [[ "$SCRATCH" -ne 1 ]]; then
  echo "ERROR: diag_issue117_batch_telemetry.sh is in DRAFT (not locked); pass --dry-run or --scratch (under results/quick/) until locked by owner approval." >&2
  exit 1
fi

if [[ -n "$(git status --porcelain)" && "$ALLOW_DIRTY" -ne 1 ]]; then
  echo "ERROR: git working tree is dirty; commit or stash before running (or pass --allow-dirty with --scratch)" >&2
  exit 1
fi

for tool in taskset perf top; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERROR: required Linux benchmark/diagnostic tool not found on PATH: $tool" >&2
    exit 1
  fi
done

mkdir -p "$(dirname "$OUT_PREFIX")" \
  "$ART_DIR/bins" "$ART_DIR/logs" "$ART_DIR/timed_raw" "$ART_DIR/observer_effect" \
  "$ART_DIR/perf" "$ART_DIR/telemetry"

if [[ -z "$AOF_DIR" ]]; then
  AOF_DIR="$ART_DIR/aof"
fi
mkdir -p "$AOF_DIR"

AOF_FSTYPE="$(df -T "$AOF_DIR" | awk 'NR==2 {print $2}')"
if [[ "$AOF_FSTYPE" == "tmpfs" || "$AOF_FSTYPE" == "ramfs" ]]; then
  echo "ERROR: AOF directory $AOF_DIR is on $AOF_FSTYPE; real block device required" >&2
  exit 1
fi

check_free_gib() {
  df -BG --output=avail "$AOF_DIR" | tail -n1 | tr -dc '0-9'
}

SERVER_PID=""
ABORT_REASON=""
REPORT_WRITTEN=0

cleanup_on_exit() {
  local rc=$?
  if [[ -n "$SERVER_PID" ]]; then
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
  if [[ "$REPORT_WRITTEN" -eq 0 ]]; then
    local reason="${ABORT_REASON:-aborted early with exit code $rc}"
    python3 - "$OUT_PREFIX" "$reason" <<'PY'
import json, sys
out_prefix, reason = sys.argv[1:]
payload = {
    "status": "UNRUN",
    "errors": [reason],
    "host_snapshots": None,
    "timed_reanchor": None,
    "observer_effect": None,
    "cells": {},
    "h3_new": None,
}
with open(f"{out_prefix}.json", "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
PY
  fi
}
trap cleanup_on_exit EXIT

CLOCKSOURCE="$(cat /sys/devices/system/clocksource/clocksource0/current_clocksource 2>/dev/null || echo unknown)"
echo "[diag117] Host clocksource: ${CLOCKSOURCE}"

snapshot_host() {
  local phase="$1"
  local label="$2"
  local ignore_pids="${3:-}"
  local load_now free_now top_tmp top_rc py_rc
  load_now="$(awk '{print $1}' /proc/loadavg)"
  free_now="$(check_free_gib)"
  top_tmp="$(mktemp)"
  top_rc=0
  LC_ALL=C top -bn2 -d 0.2 >"$top_tmp" 2>/dev/null || top_rc=$?
  py_rc=0
  python3 - "$phase" "$label" "$load_now" "$free_now" \
    "$MAX_FOREIGN_CPU_PCT" "$MIN_FREE_GIB" "$MAX_PRE_LOADAVG_1M" \
    "$ignore_pids" "$$" "$ART_DIR/logs/host_snapshots.jsonl" "$top_tmp" "$top_rc" "$CLOCKSOURCE" <<'PY' || py_rc=$?
import json, math, os, sys, time
(
    phase, label, load_now, free_now,
    max_foreign_s, min_free_s, max_pre_load_s,
    ignore_s, self_pid_s, out_path, top_path, top_rc_s, clocksource,
) = sys.argv[1:]
max_foreign_limit = float(max_foreign_s)
min_free_limit = float(min_free_s)
max_pre_load_limit = float(max_pre_load_s)
ignore = {int(self_pid_s), os.getpid(), os.getppid()}
for tok in ignore_s.split(","):
    tok = tok.strip()
    if tok.isdigit():
        ignore.add(int(tok))
top_ok = int(top_rc_s) == 0
try:
    top_out = open(top_path, encoding="utf-8", errors="replace").read()
except OSError:
    top_out = ""
    top_ok = False
sections = top_out.split("PID USER")
rows_text = sections[-1] if len(sections) >= 3 else ""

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

cpu_ok = top_ok and len(sections) >= 3 and parsed_rows > 0 and not parse_error
max_foreign = (max((x["cpu_pct"] for x in foreign), default=0.0) if cpu_ok else None)
dirty = (
    (not cpu_ok)
    or float(free_now) < min_free_limit
    or (max_foreign is not None and max_foreign > max_foreign_limit)
    or (phase == "pre" and float(load_now) > max_pre_load_limit)
)
rec = {
    "ts": time.time(),
    "phase": phase,
    "label": label,
    "clocksource": clocksource,
    "loadavg_1m": float(load_now),
    "free_gib": int(free_now),
    "max_foreign_cpu_pct": max_foreign,
    "dirty": dirty,
}
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
if dirty:
    sys.stderr.write(f"[diag117] DIRTY snapshot ({phase}/{label}): {rec}\n")
    sys.exit(1)
PY
  rm -f "$top_tmp"
  if [[ "$py_rc" -ne 0 ]]; then
    ABORT_REASON="dirty host snapshot at ${phase}/${label}"
    return "$py_rc"
  fi
}

build_bin() {
  local name="$1"
  local sha="$2"
  local bin_name="$3"
  local out_path="$4"
  local extra_flags="${5:-}"
  local extra_rustflags="${6:-}"
  echo "[diag117] Building ${name} (${bin_name} @ ${sha:0:7})..."
  local wt="$ART_DIR/wt_${name}"
  local target_dir="$ART_DIR/cargo_target_${name}"
  rm -rf "$wt" "$target_dir"
  git worktree add --detach -q "$wt" "$sha"
  (
    cd "$wt"
    # shellcheck disable=SC2086
    CARGO_TARGET_DIR="$target_dir" RUSTFLAGS="$extra_rustflags" \
      cargo build --release --locked --bin "$bin_name" $extra_flags >/dev/null
  )
  mkdir -p "$(dirname "$out_path")"
  cp "$target_dir/release/$bin_name" "$out_path"
  rm -rf "$target_dir"
  git worktree remove --force "$wt"
}

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
BIN_PARENT="$ART_DIR/bins/parent/expanse-kv"
BIN_MAIN="$ART_DIR/bins/main/expanse-kv"
BIN_MAIN_NULL="$ART_DIR/bins/main_null/expanse-kv"
BIN_MAIN_DIAG="$ART_DIR/bins/main_diag/expanse-kv"

# Identical RUSTFLAGS across parent, main, main_null, and main_diag so the
# observer-effect probe and perf diffs are unconfounded by frame pointers.
COMMON_SRV_RUSTFLAGS="-C force-frame-pointers=yes"

build_bin "client" "$CLIENT_SHA" "fair_comparative_bench" "$BIN_BENCH" "" ""
build_bin "parent" "$PARENT_SHA" "expanse-kv" "$BIN_PARENT" "" "$COMMON_SRV_RUSTFLAGS"
build_bin "main" "$MAIN_SHA" "expanse-kv" "$BIN_MAIN" "" "$COMMON_SRV_RUSTFLAGS"
mkdir -p "$(dirname "$BIN_MAIN_NULL")"
cp "$BIN_MAIN" "$BIN_MAIN_NULL"
build_bin "main_diag" "$DIAG_RESOLVED_SHA" "expanse-kv" "$BIN_MAIN_DIAG" "--features diag-batch-telemetry" "$COMMON_SRV_RUSTFLAGS"

server_bin_for_arm() {
  case "$1" in
    parent) echo "$BIN_PARENT" ;;
    main) echo "$BIN_MAIN" ;;
    main_null) echo "$BIN_MAIN_NULL" ;;
    main_diag) echo "$BIN_MAIN_DIAG" ;;
    *) ABORT_REASON="unknown arm: $1"; echo "ERROR: $ABORT_REASON" >&2; exit 1 ;;
  esac
}

wait_ready() {
  local port="$1"
  local watch_pid="$2"
  for _ in $(seq 1 100); do
    if ! kill -0 "$watch_pid" 2>/dev/null; then
      return 1
    fi
    if python3 -c "import socket; s=socket.create_connection(('127.0.0.1', $port), 0.1); s.sendall(b'*1\r\n\$4\r\nPING\r\n'); d=s.recv(16); s.close(); assert d.startswith(b'+PONG')" 2>/dev/null; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

stop_server_sigterm() {
  local arm_label="${1:-unknown}"
  local srv_rc=0
  if [[ -n "$SERVER_PID" ]]; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 150); do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$SERVER_PID" 2>/dev/null; then
      echo "WARNING: server (${arm_label}, pid=${SERVER_PID}) did not exit on SIGTERM; escalating to SIGKILL" >&2
      echo "${arm_label}" >>"$ART_DIR/logs/sigkill_fallbacks.txt"
      kill -KILL "$SERVER_PID" 2>/dev/null || true
      wait "$SERVER_PID" 2>/dev/null || true
      SERVER_PID=""
      ABORT_REASON="server (${arm_label}) required SIGKILL fallback after SIGTERM"
      return 1
    fi
    wait "$SERVER_PID" || srv_rc=$?
    SERVER_PID=""
    if [[ "$srv_rc" -ne 0 ]]; then
      ABORT_REASON="server (${arm_label}) exited non-zero (${srv_rc}) on SIGTERM"
      echo "ERROR: ${ABORT_REASON}" >&2
      return 1
    fi
  fi
}

run_client() {
  local pipeline="$1"
  local ops="$2"
  local reps="$3"
  local seed_offset="$4"
  local out_json="$5"
  local cli_err="$6"
  shift 6
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --host 127.0.0.1 \
    --port "$PORT" \
    --workload evict_steady \
    --key-shape prefix37 \
    --n-keys "$N_KEYS" \
    --value-bytes 64 \
    --conns 32 \
    --pipeline "$pipeline" \
    --total-ops "$ops" \
    --replicates "$reps" \
    --seed-offset "$seed_offset" "$@" >"$out_json" 2>"$cli_err"
}

run_client_populate() {
  local pipeline="$1"
  local out_json="$2"
  local cli_err="$3"
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --host 127.0.0.1 \
    --port "$PORT" \
    --workload evict_steady \
    --key-shape prefix37 \
    --n-keys "$N_KEYS" \
    --value-bytes 64 \
    --conns 32 \
    --pipeline "$pipeline" \
    --populate-only >"$out_json" 2>"$cli_err"
}

# Stop campaign immediately on any dirty snapshot (no `|| true`).
snapshot_host "pre" "campaign_start"

# Phase A: Timed cell-major re-anchor (parent, main, main_null) with mid
# host snapshots between every arm within each block.
for spec in "${CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for ((b = 0; b < BLOCKS; b++)); do
    seed_offset=$((300 + b * REPS_PER_BLOCK))
    for arm in parent main main_null; do
      mkdir -p "$ART_DIR/timed_raw/${arm}/block_${b}"
      aof_path="${AOF_DIR}/timed_${arm}_b${b}_${cell_name}.aof"
      rm -f "$aof_path"
      srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
      [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)
      taskset -c "$SERVER_CPUS" "$(server_bin_for_arm "$arm")" "${srv_args[@]}" \
        >"$ART_DIR/logs/timed_srv_${arm}_b${b}_${cell_name}.log" 2>&1 &
      SERVER_PID=$!
      wait_ready "$PORT" "$SERVER_PID"
      run_client "$pipeline" "$ops" "$REPS_PER_BLOCK" "$seed_offset" \
        "$ART_DIR/timed_raw/${arm}/block_${b}/${cell_name}.json" \
        "$ART_DIR/logs/timed_cli_${arm}_b${b}_${cell_name}.err"
      stop_server_sigterm "timed_${arm}_b${b}_${cell_name}"
      rm -f "$aof_path"
      snapshot_host "mid" "timed_${arm}_b${b}_${cell_name}"
    done
  done
done

# Unconfounded observer-effect sanity check (main_diag vs main, identical RUSTFLAGS).
for arm in main main_diag; do
  aof_path="${AOF_DIR}/obs_${arm}.aof"
  rm -f "$aof_path"
  env_prefix=()
  if [[ "$arm" == "main_diag" ]]; then
    env_prefix=(env "EXPANSE_BATCH_TELEMETRY_PATH=$ART_DIR/telemetry/observer_probe.ndjson")
  fi
  taskset -c "$SERVER_CPUS" "${env_prefix[@]}" "$(server_bin_for_arm "$arm")" \
    serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync everysec \
    >"$ART_DIR/logs/obs_srv_${arm}.log" 2>&1 &
  SERVER_PID=$!
  wait_ready "$PORT" "$SERVER_PID"
  run_client 16 "$OPS_NOPRESSURE_P16" 2 390 \
    "$ART_DIR/observer_effect/${arm}.json" \
    "$ART_DIR/logs/obs_cli_${arm}.err"
  stop_server_sigterm "observer_${arm}"
  rm -f "$aof_path"
  snapshot_host "mid" "observer_${arm}"
done

# Phase B.1: Untimed same-basename perf record + perf diff.
for spec in "${PROF_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for arm in parent main main_null; do
    aof_path="${AOF_DIR}/perf_${arm}_${cell_name}.aof"
    rm -f "$aof_path"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)
    taskset -c "$SERVER_CPUS" "$(server_bin_for_arm "$arm")" "${srv_args[@]}" \
      >"$ART_DIR/logs/perf_srv_${arm}_${cell_name}.log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT" "$SERVER_PID"
    perf_data="$ART_DIR/perf/${arm}_${cell_name}.perf.data"
    perf record -e task-clock -F 999 -g --call-graph fp -p "$SERVER_PID" -o "$perf_data" \
      >"$ART_DIR/logs/perf_rec_${arm}_${cell_name}.log" 2>&1 &
    perf_pid=$!
    run_client "$pipeline" "$ops" "$DIAG_REPLICATES" 350 \
      "$ART_DIR/perf/cli_${arm}_${cell_name}.json" \
      "$ART_DIR/logs/perf_cli_${arm}_${cell_name}.err"
    kill -INT "$perf_pid" 2>/dev/null || true
    wait "$perf_pid" 2>/dev/null || true
    stop_server_sigterm "perf_${arm}_${cell_name}"
    rm -f "$aof_path"
    snapshot_host "mid" "perf_${arm}_${cell_name}"
  done
  perf diff "$ART_DIR/perf/parent_${cell_name}.perf.data" "$ART_DIR/perf/main_${cell_name}.perf.data" \
    >"$ART_DIR/perf/diff_parent_vs_main_${cell_name}.txt"
  python3 "$REPO_ROOT/scripts/check_perf_diff_pairing.py" \
    --diff-file "$ART_DIR/perf/diff_parent_vs_main_${cell_name}.txt" --binary-name "expanse-kv" >/dev/null
  perf diff "$ART_DIR/perf/main_${cell_name}.perf.data" "$ART_DIR/perf/main_null_${cell_name}.perf.data" \
    >"$ART_DIR/perf/diff_main_null_${cell_name}.txt"
  python3 "$REPO_ROOT/scripts/check_perf_diff_pairing.py" \
    --diff-file "$ART_DIR/perf/diff_main_null_${cell_name}.txt" --binary-name "expanse-kv" >/dev/null
done

# Phase B.2: Untimed per-batch telemetry (1 fresh main_diag server process per
# cell), recording client unix-ns windows into windows.json.
WINDOWS_JSON="$ART_DIR/telemetry/windows.json"
echo "{}" >"$WINDOWS_JSON"
cell_idx=0
for spec in "${CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  aof_path="${AOF_DIR}/diag_${cell_name}.aof"
  ndjson_path="$ART_DIR/telemetry/${cell_name}.ndjson"
  rm -f "$aof_path" "$ndjson_path"
  srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
  [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)
  taskset -c "$SERVER_CPUS" env "EXPANSE_BATCH_TELEMETRY_PATH=${ndjson_path}" \
    "$BIN_MAIN_DIAG" "${srv_args[@]}" \
    >"$ART_DIR/logs/diag_srv_${cell_name}.log" 2>&1 &
  SERVER_PID=$!
  wait_ready "$PORT" "$SERVER_PID"
  # Run cache-fill (--populate-only) BEFORE opening the telemetry window so
  # fill-phase slow-path hits and batches are excluded by --windows-json.
  run_client_populate "$pipeline" \
    "$ART_DIR/telemetry/pop_${cell_name}.json" \
    "$ART_DIR/logs/diag_pop_${cell_name}.err"
  win_start_unix_ns="$(python3 -c 'import time; print(time.time_ns())')"
  run_client "$pipeline" "$ops" "$DIAG_REPLICATES" "$((400 + cell_idx))" \
    "$ART_DIR/telemetry/cli_${cell_name}.json" \
    "$ART_DIR/logs/diag_cli_${cell_name}.err" \
    --skip-populate
  win_end_unix_ns="$(python3 -c 'import time; print(time.time_ns())')"
  python3 - "$WINDOWS_JSON" "$cell_name" "$win_start_unix_ns" "$win_end_unix_ns" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
data = json.loads(p.read_text(encoding="utf-8"))
data[sys.argv[2]] = {
    "start_unix_ns": int(sys.argv[3]),
    "end_unix_ns": int(sys.argv[4]),
}
p.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
PY
  stop_server_sigterm "diag_${cell_name}"
  rm -f "$aof_path"
  if [[ ! -s "$ndjson_path" ]]; then
    ABORT_REASON="telemetry NDJSON missing or empty after clean SIGTERM: ${ndjson_path}"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
  snapshot_host "mid" "diag_${cell_name}"
  cell_idx=$((cell_idx + 1))
done

snapshot_host "post" "campaign_end"

analyzer_args=(
  --telemetry-dir "$ART_DIR/telemetry"
  --snapshots-jsonl "$ART_DIR/logs/host_snapshots.jsonl"
  --timed-raw-dir "$ART_DIR/timed_raw"
  --observer-dir "$ART_DIR/observer_effect"
  --windows-json "$WINDOWS_JSON"
  --blocks "$BLOCKS"
  --max-foreign-cpu-pct "$MAX_FOREIGN_CPU_PCT"
  --min-free-gib "$MIN_FREE_GIB"
  --max-pre-loadavg-1m "$MAX_PRE_LOADAVG_1M"
  --out-json "${OUT_PREFIX}.json"
)
[[ "$SCRATCH" -eq 1 ]] && analyzer_args+=(--scratch)

REPORT_WRITTEN=1
python3 "$REPO_ROOT/scripts/analyze_issue117_diag.py" "${analyzer_args[@]}"
