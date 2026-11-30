#!/usr/bin/env bash
# Single-instance EC2 untimed diagnostic campaign for #117 (residual cost of PR #105 Option D):
#   - Shared client:   8beaa16 (merged PR #109 on main)
#   - Uninstrumented:  parent = 19321a0 (bf478ef^1), p105 = bf478ef (PR #105)
#   - Counter builds:  parent_ctr = 99685a9 (exp/diag-117-19321a0-counters),
#                      p105_ctr   = c116b7d (exp/diag-117-bf478ef-counters)
#
# Pre-registration: results/phase4/pr105_residual_diag_prereg.md
#
# Usage:
#   scripts/diag_pr105_residual.sh [options]
#     --dry-run                    Validate config and print execution plan; launch nothing
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --n-keys <N>                 Key count (default: 50000)
#     --evict-maxmemory <B>        maxmemory bytes for full-cache cells (default: 4194304)
#     --min-free-gib <G>           Minimum free GiB required on AOF device (default: 20)
#     --out-prefix <path>          Output prefix for .json and _artifacts/
#                                  (default: results/quick/pr105_residual_diag)
#     --allow-dirty                Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export HOME="${HOME:-/root}"
export PATH="$HOME/.cargo/bin:$PATH"

DRY_RUN=0
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
N_KEYS=50000
EVICT_MAXMEMORY=4194304
MIN_FREE_GIB=20
OUT_PREFIX="results/quick/pr105_residual_diag"
ALLOW_DIRTY=0

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
PARENT_SHA="19321a0419079754aa5bec50a611375fdd1fbb29"
P105_SHA="bf478ef0183cd18286e7e1cabfeae0431a803f88"
PARENT_CTR_SHA="99685a9707a91b9a5df9838692e5dde6a0212939"
P105_CTR_SHA="c116b7d1dc1f05f1d35bc2b3bd3f059329c65a87"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --n-keys) N_KEYS="$2"; shift 2 ;;
    --evict-maxmemory) EVICT_MAXMEMORY="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

if [[ "$OUT_PREFIX" != /* ]]; then
  OUT_PREFIX="$REPO_ROOT/$OUT_PREFIX"
fi
ART_DIR="${OUT_PREFIX}_artifacts"

for sha in "$CLIENT_SHA" "$PARENT_SHA" "$P105_SHA" "$PARENT_CTR_SHA" "$P105_CTR_SHA"; do
  git rev-parse --verify "${sha}^{commit}" >/dev/null
done

# Target cells: cell_name|pipeline|fsync_mode|ops|maxmemory
CTR_CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|6000000|0"
  "evict_p1_everysec|1|everysec|750000|${EVICT_MAXMEMORY}"
  "evict_p1_no|1|no|750000|${EVICT_MAXMEMORY}"
  "evict_p16_everysec|16|everysec|900000|${EVICT_MAXMEMORY}"
  "evict_p16_no|16|no|900000|${EVICT_MAXMEMORY}"
)

PROF_CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|6000000|0"
  "evict_p1_everysec|1|everysec|750000|${EVICT_MAXMEMORY}"
)

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Campaign D (#117) PR #105 Option D residual-cost diagnosis (untimed)"
  echo "[dry-run] Pre-registration: results/phase4/pr105_residual_diag_prereg.md"
  echo "[dry-run] Pinned commits (all verified locally):"
  echo "  client     = ${CLIENT_SHA}"
  echo "  parent     = ${PARENT_SHA} (RUSTFLAGS='-C force-frame-pointers=yes' for perf/strace)"
  echo "  p105       = ${P105_SHA} (RUSTFLAGS='-C force-frame-pointers=yes' for perf/strace)"
  echo "  parent_ctr = ${PARENT_CTR_SHA} (untimed DIAG_117_SUMMARY counter build)"
  echo "  p105_ctr   = ${P105_CTR_SHA} (untimed DIAG_117_SUMMARY counter build)"
  echo "[dry-run] CPU pinning: server=${SERVER_CPUS}, client=${CLIENT_CPUS}"
  echo "[dry-run] Output prefix: ${OUT_PREFIX}"
  echo "[dry-run] Phase 1: Hardware PMU preflight probe: perf stat -e cycles,instructions true"
  echo "[dry-run] Phase 2: Untimed perf record -e task-clock -F 999 -g --call-graph fp (parent, p105, p105_null):"
  for spec in "${PROF_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] Phase 3: Untimed strace -f -c -e futex,write,fdatasync (parent vs p105):"
  for spec in "${PROF_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] Phase 4: Untimed DIAG_117_SUMMARY counter runs (parent_ctr vs p105_ctr):"
  for spec in "${CTR_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] No binaries built, no servers started, no profilers executed."
  exit 0
fi

mkdir -p "$(dirname "$OUT_PREFIX")" "$ART_DIR/perf" "$ART_DIR/strace" "$ART_DIR/counters" "$ART_DIR/logs" "$ART_DIR/bins"

SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]]; then
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}
trap cleanup EXIT

if [[ -n "$(git status --porcelain)" && "$ALLOW_DIRTY" -ne 1 ]]; then
  echo "ERROR: git working tree is dirty; commit or stash before running (or pass --allow-dirty for scratch)" >&2
  exit 1
fi

for tool in perf strace; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERROR: required diagnostic tool not found on PATH: $tool" >&2
    exit 1
  fi
done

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
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt "$MIN_FREE_GIB" ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on $AOF_DIR (minimum ${MIN_FREE_GIB} GiB required)" >&2
  exit 1
fi

build_bin() {
  local name="$1"
  local sha="$2"
  local bin_name="$3"
  local out_path="$4"
  local extra_rustflags="${5:-}"
  echo "[diag] Building ${name} (${bin_name} @ ${sha:0:7})..."
  local wt="$ART_DIR/wt_${name}"
  local target_dir="$ART_DIR/cargo_target_${name}"
  rm -rf "$wt" "$target_dir"
  git worktree add --detach -q "$wt" "$sha"
  (
    cd "$wt"
    CARGO_TARGET_DIR="$target_dir" RUSTFLAGS="$extra_rustflags" \
      cargo build --release --locked --bin "$bin_name" >/dev/null
  )
  cp "$target_dir/release/$bin_name" "$out_path"
  rm -rf "$target_dir"
  git worktree remove --force "$wt"
}

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
build_bin "client" "$CLIENT_SHA" "fair_comparative_bench" "$BIN_BENCH" ""
build_bin "parent" "$PARENT_SHA" "expanse-kv" "$ART_DIR/bins/expanse_parent" "-C force-frame-pointers=yes"
build_bin "p105" "$P105_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p105" "-C force-frame-pointers=yes"
build_bin "parent_ctr" "$PARENT_CTR_SHA" "expanse-kv" "$ART_DIR/bins/expanse_parent_ctr" ""
build_bin "p105_ctr" "$P105_CTR_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p105_ctr" ""

# Verify pairwise-distinct SHA-256 across all 4 server binaries.
python3 - \
  "$(sha256sum "$ART_DIR/bins/expanse_parent" | awk '{print $1}')" \
  "$(sha256sum "$ART_DIR/bins/expanse_p105" | awk '{print $1}')" \
  "$(sha256sum "$ART_DIR/bins/expanse_parent_ctr" | awk '{print $1}')" \
  "$(sha256sum "$ART_DIR/bins/expanse_p105_ctr" | awk '{print $1}')" <<'PY'
import sys
names = ["parent", "p105", "parent_ctr", "p105_ctr"]
seen = {}
for name, digest in zip(names, sys.argv[1:]):
    if digest in seen:
        sys.stderr.write(f"ERROR: {name} has identical binary SHA-256 to {seen[digest]} ({digest})\n")
        sys.exit(1)
    seen[digest] = name
PY

# Phase 1: Hardware PMU preflight probe.
PMU_PROBE_FILE="$ART_DIR/logs/pmu_probe.txt"
PMU_AVAILABLE="false"
if perf stat -e cycles,instructions true >"$PMU_PROBE_FILE" 2>&1; then
  if ! grep -qi "not supported" "$PMU_PROBE_FILE"; then
    PMU_AVAILABLE="true"
  fi
fi
echo "[diag] Hardware PMU probe: PMU_AVAILABLE=${PMU_AVAILABLE}"

snapshot_host() {
  local label="$1"
  local load_now free_now freq_khz
  load_now="$(awk '{print $1}' /proc/loadavg)"
  free_now="$(check_free_gib)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  python3 - "$label" "$load_now" "$free_now" "$freq_khz" "$ART_DIR/logs/host_snapshots.jsonl" <<'PY'
import json, sys, time
label, load_now, free_now, freq_khz, out_path = sys.argv[1:]
rec = {
    "ts": time.time(),
    "label": label,
    "loadavg_1m": float(load_now),
    "free_gib": int(free_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
}
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
PY
}

stop_server_graceful() {
  if [[ -n "$SERVER_PID" ]]; then
    kill -INT "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 100); do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$SERVER_PID" 2>/dev/null; then
      kill -KILL "$SERVER_PID" 2>/dev/null || true
    fi
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}

wait_ready() {
  local port="$1"
  for _ in $(seq 1 100); do
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
      return 1
    fi
    if python3 -c "import socket; s=socket.create_connection(('127.0.0.1', $port), 0.1); s.sendall(b'*1\r\n\$4\r\nPING\r\n'); d=s.recv(16); s.close(); assert d.startswith(b'+PONG')" 2>/dev/null; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

PORT=16397

run_client() {
  local pipeline="$1"
  local ops="$2"
  local out_json="$3"
  local cli_err="$4"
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
    --replicates 1 \
    --seed-offset 0 >"$out_json" 2>"$cli_err"
}

# Phase 2: Untimed perf task-clock recording + null diff.
for spec in "${PROF_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for run_arm in parent p105 p105_null; do
    bin_arm="$run_arm"
    [[ "$run_arm" == "p105_null" ]] && bin_arm="p105"
    aof_path="${AOF_DIR}/perf_${run_arm}_${cell_name}.aof"
    rm -f "$aof_path"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)

    snapshot_host "perf_${run_arm}_${cell_name}_pre"
    taskset -c "$SERVER_CPUS" "$ART_DIR/bins/expanse_${bin_arm}" "${srv_args[@]}" \
      >"$ART_DIR/logs/perf_srv_${run_arm}_${cell_name}.log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT"

    perf_data="$ART_DIR/perf/${run_arm}_${cell_name}.perf.data"
    perf record -e task-clock -F 999 -g --call-graph fp -p "$SERVER_PID" -o "$perf_data" \
      >"$ART_DIR/logs/perf_rec_${run_arm}_${cell_name}.log" 2>&1 &
    perf_pid=$!

    run_client "$pipeline" "$ops" \
      "$ART_DIR/perf/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/perf_cli_${run_arm}_${cell_name}.err"

    kill -INT "$perf_pid" 2>/dev/null || true
    wait "$perf_pid" 2>/dev/null || true
    stop_server_graceful
    rm -f "$aof_path"
    snapshot_host "perf_${run_arm}_${cell_name}_post"

    perf report -i "$perf_data" --stdio --no-children --percent-limit 0.5 \
      >"$ART_DIR/perf/${run_arm}_${cell_name}.report.txt"
  done
  perf diff "$ART_DIR/perf/parent_${cell_name}.perf.data" "$ART_DIR/perf/p105_${cell_name}.perf.data" \
    >"$ART_DIR/perf/diff_parent_vs_p105_${cell_name}.txt"
  perf diff "$ART_DIR/perf/p105_${cell_name}.perf.data" "$ART_DIR/perf/p105_null_${cell_name}.perf.data" \
    >"$ART_DIR/perf/diff_p105_null_${cell_name}.txt"
done

# Phase 3: Untimed strace futex/write/fdatasync summary.
for spec in "${PROF_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for run_arm in parent p105; do
    aof_path="${AOF_DIR}/strace_${run_arm}_${cell_name}.aof"
    rm -f "$aof_path"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)

    snapshot_host "strace_${run_arm}_${cell_name}_pre"
    taskset -c "$SERVER_CPUS" strace -f -c -e futex,write,fdatasync \
      -o "$ART_DIR/strace/${run_arm}_${cell_name}.strace.txt" \
      "$ART_DIR/bins/expanse_${run_arm}" "${srv_args[@]}" \
      >"$ART_DIR/logs/strace_srv_${run_arm}_${cell_name}.log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT"

    run_client "$pipeline" "$ops" \
      "$ART_DIR/strace/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/strace_cli_${run_arm}_${cell_name}.err"

    stop_server_graceful
    rm -f "$aof_path"
    snapshot_host "strace_${run_arm}_${cell_name}_post"
  done
done

# Phase 4: Untimed DIAG_117_SUMMARY counter runs.
for spec in "${CTR_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for run_arm in parent_ctr p105_ctr; do
    aof_path="${AOF_DIR}/ctr_${run_arm}_${cell_name}.aof"
    rm -f "$aof_path"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)

    snapshot_host "ctr_${run_arm}_${cell_name}_pre"
    srv_log="$ART_DIR/counters/srv_${run_arm}_${cell_name}.log"
    taskset -c "$SERVER_CPUS" "$ART_DIR/bins/expanse_${run_arm}" "${srv_args[@]}" \
      >"$srv_log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT"

    run_client "$pipeline" "$ops" \
      "$ART_DIR/counters/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/ctr_cli_${run_arm}_${cell_name}.err"

    stop_server_graceful
    rm -f "$aof_path"
    snapshot_host "ctr_${run_arm}_${cell_name}_post"

    if ! grep -q "DIAG_117_SUMMARY=" "$srv_log"; then
      echo "ERROR: missing DIAG_117_SUMMARY= in ${srv_log}" >&2
      exit 1
    fi
  done
done

# Consolidate DIAG_117_SUMMARY lines into ${OUT_PREFIX}.json (fail loud if any missing).
python3 - "$ART_DIR/counters" "${OUT_PREFIX}.json" "$PMU_AVAILABLE" \
  "$CLIENT_SHA" "$PARENT_SHA" "$P105_SHA" "$PARENT_CTR_SHA" "$P105_CTR_SHA" <<'PY'
import glob, json, os, sys
ctr_dir, out_json, pmu_avail, client_sha, parent_sha, p105_sha, parent_ctr_sha, p105_ctr_sha = sys.argv[1:]
summaries = {}
for path in sorted(glob.glob(os.path.join(ctr_dir, "srv_*.log"))):
    key = os.path.basename(path).removeprefix("srv_").removesuffix(".log")
    found = None
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if "DIAG_117_SUMMARY=" in line:
                found = json.loads(line.split("DIAG_117_SUMMARY=", 1)[1].strip())
    if found is None:
        raise SystemExit(f"missing DIAG_117_SUMMARY in {path}")
    summaries[key] = found
payload = {
    "status": "COMPLETE",
    "pmu_available": pmu_avail == "true",
    "arms": {
        "client": client_sha,
        "parent": parent_sha,
        "p105": p105_sha,
        "parent_ctr": parent_ctr_sha,
        "p105_ctr": p105_ctr_sha,
    },
    "diag_117_summaries": summaries,
}
with open(out_json, "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
print(f"[diag] Wrote {out_json} ({len(summaries)} counter summaries, pmu_available={pmu_avail})")
PY
