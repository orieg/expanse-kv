#!/usr/bin/env bash
# Single-instance EC2 untimed diagnostic campaign for #117 (residual cost of PR #105 Option D):
#   - Shared client:   8beaa16 (merged PR #109 on main)
#   - Uninstrumented:  parent = 19321a0 (bf478ef^1), p105 = bf478ef (PR #105)
#   - Counter builds:  parent_ctr = 99685a9 (exp/diag-117-19321a0-counters),
#                      p105_ctr   = c116b7d (exp/diag-117-bf478ef-counters)
#
# Pre-registration: results/phase4/pr105_residual_diag_prereg.md
# Analyzer:         scripts/analyze_pr105_diag.py
#
# Usage:
#   scripts/diag_pr105_residual.sh [options]
#     --dry-run                    Validate config and print execution plan; launch nothing
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --n-keys <N>                 Key count (default: 50000)
#     --evict-maxmemory <B>        maxmemory bytes for full-cache cells (default: 4194304)
#     --replicates <R>             Replicates per cell (default: 2; must be >= 2 for bca_ci_95)
#     --ops-nopressure-p16 <N>     Ops/repeat for evict_nopressure_p16_everysec (default: 6000000)
#     --ops-evict-p1 <N>           Ops/repeat for evict_p1_{everysec,no} (default: 750000)
#     --ops-evict-p16 <N>          Ops/repeat for evict_p16_{everysec,no} (default: 900000)
#     --min-free-gib <G>           Minimum free GiB required on AOF device (default: 20)
#     --out-prefix <path>          Output prefix for .json and _artifacts/
#                                  (default: results/quick/pr105_residual_diag)
#     --allow-dirty                Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export HOME="${HOME:-/root}"
export PATH="$HOME/.cargo/bin:$PATH"

# Refuse ambient test-only perf-stop overrides so locked runs always use the
# production defaults (10 s SIGINT wait, 2 s SIGTERM wait).
if [[ -n "${PERF_STOP_INT_TICKS+x}" || -n "${PERF_STOP_TERM_TICKS+x}" ]]; then
  echo "ERROR: PERF_STOP_INT_TICKS and PERF_STOP_TERM_TICKS are test-only overrides and must not be set when invoking diag_pr105_residual.sh." >&2
  exit 2
fi

DRY_RUN=0
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
N_KEYS=50000
EVICT_MAXMEMORY=4194304
REPLICATES=2
OPS_NOPRESSURE_P16=6000000
OPS_EVICT_P1=750000
OPS_EVICT_P16=900000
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
    --replicates) REPLICATES="$2"; shift 2 ;;
    --ops-nopressure-p16) OPS_NOPRESSURE_P16="$2"; shift 2 ;;
    --ops-evict-p1) OPS_EVICT_P1="$2"; shift 2 ;;
    --ops-evict-p16) OPS_EVICT_P16="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ ! "$REPLICATES" =~ ^[0-9]+$ ]] || [[ "$REPLICATES" -lt 2 ]]; then
  echo "ERROR: --replicates must be an integer >= 2 (fair_comparative_bench bca_ci_95 requires >= 2 samples; got: $REPLICATES)." >&2
  exit 2
fi

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

if [[ "$OUT_PREFIX" != /* ]]; then
  OUT_PREFIX="$REPO_ROOT/$OUT_PREFIX"
fi
ART_DIR="${OUT_PREFIX}_artifacts"

for sha in "$CLIENT_SHA" "$PARENT_SHA" "$P105_SHA" "$PARENT_CTR_SHA" "$P105_CTR_SHA"; do
  git rev-parse --verify "${sha}^{commit}" >/dev/null
done

# Count CPUs in SERVER_CPUS (e.g. "0-7" -> 8, "0,2,4-5" -> 4) for H3 denominator.
SERVER_WORKER_THREADS="$(python3 - "$SERVER_CPUS" <<'PY'
import sys
spec = sys.argv[1]
cpus = set()
for part in spec.split(","):
    part = part.strip()
    if not part:
        continue
    if "-" in part:
        a, b = part.split("-", 1)
        cpus.update(range(int(a), int(b) + 1))
    else:
        cpus.add(int(part))
if not cpus:
    raise SystemExit("empty --server-cpus")
print(len(cpus))
PY
)"

# Target cells: cell_name|pipeline|fsync_mode|ops|maxmemory
CTR_CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|${OPS_NOPRESSURE_P16}|0"
  "evict_p1_everysec|1|everysec|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}"
  "evict_p1_no|1|no|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}"
  "evict_p16_everysec|16|everysec|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}"
  "evict_p16_no|16|no|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}"
)

PROF_CELLS=(
  "evict_nopressure_p16_everysec|16|everysec|${OPS_NOPRESSURE_P16}|0"
  "evict_p1_everysec|1|everysec|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}"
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
  echo "[dry-run] CPU pinning: server=${SERVER_CPUS} (${SERVER_WORKER_THREADS} worker threads), client=${CLIENT_CPUS}, replicates=${REPLICATES}, n_keys=${N_KEYS}"
  echo "[dry-run] Output prefix: ${OUT_PREFIX}"
  echo "[dry-run] Phase 1: Hardware PMU preflight probe: perf stat -e cycles,instructions true"
  echo "[dry-run] Phase 2: Untimed perf record -e task-clock -F 999 -g --call-graph fp (parent, p105, p105_null):"
  for spec in "${PROF_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] Phase 3: Untimed strace -f -c -e futex,write,fdatasync (parent vs p105; signals traced child PID):"
  for spec in "${PROF_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] Phase 4: Untimed DIAG_117_SUMMARY counter runs (parent_ctr vs p105_ctr) + elapsed_ns:"
  for spec in "${CTR_CELLS[@]}"; do
    echo "  - ${spec}"
  done
  echo "[dry-run] Post-run analyzer:"
  echo "  python3 scripts/analyze_pr105_diag.py --art-dir ${ART_DIR} --out-json ${OUT_PREFIX}.json --pmu-available <true|false> --meta-json ${ART_DIR}/diag_meta.json"
  echo "[dry-run] No binaries built, no servers started, no profilers executed."
  exit 0
fi

mkdir -p "$(dirname "$OUT_PREFIX")" "$ART_DIR/perf" "$ART_DIR/strace" "$ART_DIR/counters" "$ART_DIR/logs" "$ART_DIR/bins"

SERVER_PID=""
STRACE_PID=""
ABORT_REASON=""
REPORT_WRITTEN=0

write_unrun_fallback() {
  local rc=$?
  if [[ -n "$STRACE_PID" ]]; then
    local cpids
    cpids="$(pgrep -P "$STRACE_PID" 2>/dev/null || true)"
    [[ -n "$cpids" ]] && kill -KILL $cpids 2>/dev/null || true
    kill -KILL "$STRACE_PID" 2>/dev/null || true
    wait "$STRACE_PID" 2>/dev/null || true
    STRACE_PID=""
  fi
  if [[ -n "$SERVER_PID" ]]; then
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
  if [[ "$REPORT_WRITTEN" -eq 0 ]]; then
    local reason="${ABORT_REASON:-aborted early with exit code $rc}"
    python3 - "$OUT_PREFIX" "$reason" "$CLIENT_SHA" "$PARENT_SHA" "$P105_SHA" "$PARENT_CTR_SHA" "$P105_CTR_SHA" <<'PY'
import json, sys
out_prefix, reason, client_sha, parent_sha, p105_sha, parent_ctr_sha, p105_ctr_sha = sys.argv[1:]
payload = {
    "status": "UNRUN",
    "abort_reason": reason,
    "arms": {
        "client": client_sha,
        "parent": parent_sha,
        "p105": p105_sha,
        "parent_ctr": parent_ctr_sha,
        "p105_ctr": p105_ctr_sha,
    },
}
with open(f"{out_prefix}.json", "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
PY
  fi
}
trap write_unrun_fallback EXIT

if [[ -n "$(git status --porcelain)" && "$ALLOW_DIRTY" -ne 1 ]]; then
  ABORT_REASON="git working tree is dirty; commit or stash before running (or pass --allow-dirty for scratch)"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi

for tool in perf strace top; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    ABORT_REASON="required diagnostic tool not found on PATH: $tool"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
done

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
  mkdir -p "$(dirname "$out_path")"
  cp "$target_dir/release/$bin_name" "$out_path"
  rm -rf "$target_dir"
  git worktree remove --force "$wt"
}

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
BIN_PARENT="$ART_DIR/bins/parent/expanse-kv"
BIN_P105="$ART_DIR/bins/p105/expanse-kv"
BIN_PARENT_CTR="$ART_DIR/bins/expanse_parent_ctr"
BIN_P105_CTR="$ART_DIR/bins/expanse_p105_ctr"

server_bin_for_arm() {
  case "$1" in
    parent) echo "$BIN_PARENT" ;;
    p105|p105_null) echo "$BIN_P105" ;;
    parent_ctr) echo "$BIN_PARENT_CTR" ;;
    p105_ctr) echo "$BIN_P105_CTR" ;;
    *)
      ABORT_REASON="unknown diagnostic server arm: $1"
      echo "ERROR: ${ABORT_REASON}" >&2
      exit 1
      ;;
  esac
}

build_bin "client" "$CLIENT_SHA" "fair_comparative_bench" "$BIN_BENCH" ""
build_bin "parent" "$PARENT_SHA" "expanse-kv" "$BIN_PARENT" "-C force-frame-pointers=yes"
build_bin "p105" "$P105_SHA" "expanse-kv" "$BIN_P105" "-C force-frame-pointers=yes"
build_bin "parent_ctr" "$PARENT_CTR_SHA" "expanse-kv" "$BIN_PARENT_CTR" ""
build_bin "p105_ctr" "$P105_CTR_SHA" "expanse-kv" "$BIN_P105_CTR" ""

SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
SHA_PARENT_BIN="$(sha256sum "$BIN_PARENT" | awk '{print $1}')"
SHA_P105_BIN="$(sha256sum "$BIN_P105" | awk '{print $1}')"
SHA_PARENT_CTR_BIN="$(sha256sum "$BIN_PARENT_CTR" | awk '{print $1}')"
SHA_P105_CTR_BIN="$(sha256sum "$BIN_P105_CTR" | awk '{print $1}')"

# Verify pairwise-distinct SHA-256 across all 4 server binaries.
python3 - "$SHA_PARENT_BIN" "$SHA_P105_BIN" "$SHA_PARENT_CTR_BIN" "$SHA_P105_CTR_BIN" <<'PY'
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
  local ignore_pids="${2:-}"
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
    "$ignore_pids" "$$" "$ART_DIR/logs/host_snapshots.jsonl" "$top_tmp" "$top_rc" <<'PY' || py_rc=$?
import json, math, os, sys, time
label, load_now, free_now, min_free, freq_khz, gov, ignore_s, self_pid_s, out_path, top_path, top_rc_s = sys.argv[1:]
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
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
if dirty_reason is not None:
    sys.stderr.write(f"[diag] SNAPSHOT DIRTY ({label}): {dirty_reason}\n")
    sys.exit(1)
PY
  rm -f "$top_tmp"
  return "$py_rc"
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

stop_strace_graceful() {
  # Signal the traced child expanse-kv PID (not strace), because strace -o FILE PROG
  # blocks fatal signals until the child exits and flushes -o cleanly.
  if [[ -n "$STRACE_PID" ]]; then
    local child_pids
    child_pids="$(pgrep -P "$STRACE_PID" 2>/dev/null || true)"
    if [[ -n "$child_pids" ]]; then
      kill -TERM $child_pids 2>/dev/null || true
    else
      kill -TERM "$STRACE_PID" 2>/dev/null || true
    fi
    local waited=0
    while kill -0 "$STRACE_PID" 2>/dev/null && [[ "$waited" -lt 100 ]]; do
      sleep 0.1
      waited=$((waited + 1))
    done
    if kill -0 "$STRACE_PID" 2>/dev/null; then
      [[ -n "$child_pids" ]] && kill -KILL $child_pids 2>/dev/null || true
      kill -KILL "$STRACE_PID" 2>/dev/null || true
    fi
    wait "$STRACE_PID" 2>/dev/null || true
    STRACE_PID=""
  fi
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

PORT=16397

stop_perf_bounded() {
  local pid="$1"
  local label="$2"
  local perf_data="$3"
  local int_ticks="${PERF_STOP_INT_TICKS:-100}"
  local term_ticks="${PERF_STOP_TERM_TICKS:-20}"
  kill -INT "$pid" 2>/dev/null || true
  local waited=0
  while kill -0 "$pid" 2>/dev/null && [[ "$waited" -lt "$int_ticks" ]]; do
    sleep 0.1
    waited=$((waited + 1))
  done
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    local term_waited=0
    while kill -0 "$pid" 2>/dev/null && [[ "$term_waited" -lt "$term_ticks" ]]; do
      sleep 0.1
      term_waited=$((term_waited + 1))
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
    ABORT_REASON="perf record hung after SIGINT (${label}); escalated to TERM/KILL"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
  wait "$pid" 2>/dev/null || true
  if [[ ! -s "$perf_data" ]]; then
    ABORT_REASON="perf data file missing or empty after recording (${label}): ${perf_data}"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
}

verify_perf_diff_paired() {
  local diff_file="$1"
  local bin_name="$2"
  local label="$3"
  if ! python3 "$REPO_ROOT/scripts/check_perf_diff_pairing.py" \
    --diff-file "$diff_file" --binary-name "$bin_name" >/dev/null; then
    ABORT_REASON="perf diff paired 0 user-space symbols for ${bin_name} (${label}): ${diff_file}"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
}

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
    --replicates "$REPLICATES" \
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

    taskset -c "$SERVER_CPUS" "$(server_bin_for_arm "$bin_arm")" "${srv_args[@]}" \
      >"$ART_DIR/logs/perf_srv_${run_arm}_${cell_name}.log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT" "$SERVER_PID"
    snapshot_host "perf_${run_arm}_${cell_name}_pre" "$SERVER_PID" || true

    perf_data="$ART_DIR/perf/${run_arm}_${cell_name}.perf.data"
    perf record -e task-clock -F 999 -g --call-graph fp -p "$SERVER_PID" -o "$perf_data" \
      >"$ART_DIR/logs/perf_rec_${run_arm}_${cell_name}.log" 2>&1 &
    perf_pid=$!

    run_client "$pipeline" "$ops" \
      "$ART_DIR/perf/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/perf_cli_${run_arm}_${cell_name}.err"

    stop_perf_bounded "$perf_pid" "${run_arm}/${cell_name}" "$perf_data"
    snapshot_host "perf_${run_arm}_${cell_name}_post" "$SERVER_PID" || true
    stop_server_graceful
    rm -f "$aof_path"

    perf report -i "$perf_data" --stdio --no-children --percent-limit 0.5 \
      >"$ART_DIR/perf/${run_arm}_${cell_name}.report.txt"
  done
  diff_pvp="$ART_DIR/perf/diff_parent_vs_p105_${cell_name}.txt"
  perf diff "$ART_DIR/perf/parent_${cell_name}.perf.data" "$ART_DIR/perf/p105_${cell_name}.perf.data" \
    >"$diff_pvp"
  verify_perf_diff_paired "$diff_pvp" "expanse-kv" "parent_vs_p105/${cell_name}"

  diff_null="$ART_DIR/perf/diff_p105_null_${cell_name}.txt"
  perf diff "$ART_DIR/perf/p105_${cell_name}.perf.data" "$ART_DIR/perf/p105_null_${cell_name}.perf.data" \
    >"$diff_null"
  verify_perf_diff_paired "$diff_null" "expanse-kv" "p105_null/${cell_name}"
done

# Phase 3: Untimed strace futex/write/fdatasync summary (signals child PID; fails loud on missing summary).
for spec in "${PROF_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for run_arm in parent p105; do
    aof_path="${AOF_DIR}/strace_${run_arm}_${cell_name}.aof"
    strace_out="$ART_DIR/strace/${run_arm}_${cell_name}.strace.txt"
    rm -f "$aof_path" "$strace_out"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)

    taskset -c "$SERVER_CPUS" strace -f -c -e futex,write,fdatasync -o "$strace_out" \
      "$(server_bin_for_arm "$run_arm")" "${srv_args[@]}" \
      >"$ART_DIR/logs/strace_srv_${run_arm}_${cell_name}.log" 2>&1 &
    STRACE_PID=$!
    wait_ready "$PORT" "$STRACE_PID"
    strace_children="$(pgrep -P "$STRACE_PID" 2>/dev/null | paste -sd, - || true)"
    strace_ignore="${STRACE_PID}${strace_children:+,${strace_children}}"
    snapshot_host "strace_${run_arm}_${cell_name}_pre" "$strace_ignore" || true

    run_client "$pipeline" "$ops" \
      "$ART_DIR/strace/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/strace_cli_${run_arm}_${cell_name}.err"

    strace_children="$(pgrep -P "$STRACE_PID" 2>/dev/null | paste -sd, - || true)"
    strace_ignore="${STRACE_PID}${strace_children:+,${strace_children}}"
    snapshot_host "strace_${run_arm}_${cell_name}_post" "$strace_ignore" || true
    stop_strace_graceful
    rm -f "$aof_path"

    if [[ ! -s "$strace_out" ]] || ! grep -q "% time" "$strace_out"; then
      ABORT_REASON="strace summary missing or malformed: ${strace_out}"
      echo "ERROR: ${ABORT_REASON}" >&2
      exit 1
    fi
  done
done

# Phase 4: Untimed DIAG_117_SUMMARY counter runs + elapsed_ns / worker-thread capture.
for spec in "${CTR_CELLS[@]}"; do
  IFS='|' read -r cell_name pipeline fsync_mode ops maxmemory <<<"$spec"
  for run_arm in parent_ctr p105_ctr; do
    aof_path="${AOF_DIR}/ctr_${run_arm}_${cell_name}.aof"
    rm -f "$aof_path"
    srv_args=(serve --bind 127.0.0.1 --port "$PORT" --aof "$aof_path" --fsync "$fsync_mode")
    [[ "$maxmemory" != "0" ]] && srv_args+=(--maxmemory "$maxmemory" --eviction allkeys-lru)

    srv_log="$ART_DIR/counters/srv_${run_arm}_${cell_name}.log"
    # Server sizes its Tokio worker pool via std::thread::available_parallelism()
    # under taskset -c "$SERVER_CPUS" (8 workers on 0-7).
    taskset -c "$SERVER_CPUS" "$(server_bin_for_arm "$run_arm")" "${srv_args[@]}" \
      >"$srv_log" 2>&1 &
    SERVER_PID=$!
    wait_ready "$PORT" "$SERVER_PID"
    proc_threads="$(awk '/^Threads:/ {print $2}' "/proc/${SERVER_PID}/status" 2>/dev/null || echo 0)"
    snapshot_host "ctr_${run_arm}_${cell_name}_pre" "$SERVER_PID" || true

    t0_ns="$(python3 -c 'import time; print(time.monotonic_ns())')"
    run_client "$pipeline" "$ops" \
      "$ART_DIR/counters/cli_${run_arm}_${cell_name}.json" \
      "$ART_DIR/logs/ctr_cli_${run_arm}_${cell_name}.err"
    t1_ns="$(python3 -c 'import time; print(time.monotonic_ns())')"
    elapsed_ns=$((t1_ns - t0_ns))

    snapshot_host "ctr_${run_arm}_${cell_name}_post" "$SERVER_PID" || true
    stop_server_graceful
    rm -f "$aof_path"

    python3 - "$ART_DIR/counters/timing_${run_arm}_${cell_name}.json" \
      "$elapsed_ns" "$SERVER_WORKER_THREADS" "$proc_threads" <<'PY'
import json, sys
out_path, elapsed_ns_s, workers_s, proc_threads_s = sys.argv[1:]
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(
        {
            "elapsed_ns": int(elapsed_ns_s),
            "server_worker_threads": int(workers_s),
            "proc_status_threads": int(proc_threads_s),
        },
        f,
        indent=2,
    )
    f.write("\n")
PY

    if ! grep -q "DIAG_117_SUMMARY=" "$srv_log"; then
      ABORT_REASON="missing DIAG_117_SUMMARY= in ${srv_log}"
      echo "ERROR: ${ABORT_REASON}" >&2
      exit 1
    fi
  done
done

# Write provenance metadata and invoke fail-loud H1-H3 analyzer.
CPU_MODEL="$(awk -F: '/model name/{gsub(/^[ \t]+/,"",$2); print $2; exit}' /proc/cpuinfo 2>/dev/null || echo unknown)"
NPROC="$(nproc)"
KERNEL_REL="$(uname -sr)"
python3 - "$ART_DIR/diag_meta.json" "$ART_DIR/logs/host_snapshots.jsonl" \
  "$CPU_MODEL" "$NPROC" "$KERNEL_REL" "$SERVER_CPUS" "$CLIENT_CPUS" "$SERVER_WORKER_THREADS" \
  "$N_KEYS" "$EVICT_MAXMEMORY" "$REPLICATES" \
  "$OPS_NOPRESSURE_P16" "$OPS_EVICT_P1" "$OPS_EVICT_P16" \
  "$CLIENT_SHA" "$PARENT_SHA" "$P105_SHA" "$PARENT_CTR_SHA" "$P105_CTR_SHA" \
  "$SHA_CLIENT_BIN" "$SHA_PARENT_BIN" "$SHA_P105_BIN" "$SHA_PARENT_CTR_BIN" "$SHA_P105_CTR_BIN" <<'PY'
import json, os, sys
(
    out_path, snap_path,
    cpu_model, nproc_s, kernel_rel, server_cpus, client_cpus, worker_threads_s,
    n_keys_s, evict_mm_s, replicates_s,
    ops_nopressure_s, ops_evict_p1_s, ops_evict_p16_s,
    client_sha, parent_sha, p105_sha, parent_ctr_sha, p105_ctr_sha,
    sha_client_bin, sha_parent_bin, sha_p105_bin, sha_parent_ctr_bin, sha_p105_ctr_bin,
) = sys.argv[1:]
snaps = []
if os.path.isfile(snap_path):
    with open(snap_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                snaps.append(json.loads(line))
meta = {
    "hardware": {
        "cpu_model": cpu_model,
        "logical_cpus": int(nproc_s),
        "kernel": kernel_rel,
    },
    "parameters": {
        "n_keys": int(n_keys_s),
        "evict_maxmemory": int(evict_mm_s),
        "replicates": int(replicates_s),
        "ops_nopressure_p16": int(ops_nopressure_s),
        "ops_evict_p1": int(ops_evict_p1_s),
        "ops_evict_p16": int(ops_evict_p16_s),
        "server_cpus": server_cpus,
        "client_cpus": client_cpus,
        "server_worker_threads": int(worker_threads_s),
    },
    "arms": {
        "client": client_sha,
        "parent": parent_sha,
        "p105": p105_sha,
        "parent_ctr": parent_ctr_sha,
        "p105_ctr": p105_ctr_sha,
    },
    "binary_sha256": {
        "client": sha_client_bin,
        "parent": sha_parent_bin,
        "p105": sha_p105_bin,
        "parent_ctr": sha_parent_ctr_bin,
        "p105_ctr": sha_p105_ctr_bin,
    },
    "host_snapshots_summary": {
        "count": len(snaps),
        "clean_count": sum(1 for s in snaps if s.get("clean")),
        "dirty_count": sum(1 for s in snaps if not s.get("clean")),
        "labels": [s.get("label") for s in snaps],
        "max_loadavg_1m": max((s["loadavg_1m"] for s in snaps), default=None),
        "max_foreign_cpu_pct": max(
            (s["max_foreign_cpu_pct"] for s in snaps if s.get("max_foreign_cpu_pct") is not None),
            default=None,
        ),
        "min_free_gib": min((s["free_gib"] for s in snaps), default=None),
    },
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(meta, f, indent=2)
    f.write("\n")
PY

ANALYZER_RC=0
python3 "$REPO_ROOT/scripts/analyze_pr105_diag.py" \
  --art-dir "$ART_DIR" \
  --out-json "${OUT_PREFIX}.json" \
  --pmu-available "$PMU_AVAILABLE" \
  --meta-json "$ART_DIR/diag_meta.json" || ANALYZER_RC=$?
if [[ -s "${OUT_PREFIX}.json" ]]; then
  REPORT_WRITTEN=1
fi
exit "$ANALYZER_RC"
