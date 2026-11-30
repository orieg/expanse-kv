#!/usr/bin/env bash
# Single-instance EC2 speed campaign for redesigned PR #105 (Option D) and
# PR #105 + PR #106 combined:
#   - Shared client: 8beaa16 (merged PR #109 on main)
#   - Server arms:
#       base  = da86de5 (origin/main, includes PR #113 cursors + PR #103 fmix64)
#       p105  = c448b1c (redesigned PR #105: Option D concurrent eviction)
#       combo = c9fb0fd (feat/pr105-plus-pr106-combo: PR #105 Option D + PR #106 batch flush)
#
# Pre-registration: results/phase4/pr105_optd_combo_prereg.md
#
# Usage:
#   scripts/bench_pr105_optd_combo.sh [options]
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --volume-info <text>         Block device IOPS/throughput description
#     --only <all|evict|rw>        Run all sub-campaigns or a single one (default: all)
#     --blocks <B>                 Interleaved arm-order blocks (default: 4)
#     --reps-per-block <R>         Replicates per block per cell (default: 5; total = B*R = 20)
#     --ops-evict-p16-off <N>      Ops/rep for evict P=16 off (default: 750000)
#     --ops-evict-p16 <N>          Ops/rep for evict P=16 no/everysec (default: 900000)
#     --ops-evict-p1-off <N>       Ops/rep for evict P=1 off (default: 500000)
#     --ops-evict-p1 <N>           Ops/rep for evict P=1 no/everysec (default: 750000)
#     --ops-evict-nopressure <N>   Ops/rep for evict no-pressure control (default: 6000000)
#     --ops-evict-always <N>       Ops/rep for evict P=16/P=1 always (default: 15000)
#     --ops-rw-p16 <N>             Ops/rep for rw50 P=16 everysec/no (default: 7500000)
#     --ops-rw-p1 <N>              Ops/rep for rw50 P=1 everysec/no (default: 3500000)
#     --ops-rw-mix16 <N>           Ops/rep for rw50_mix16 P=16 everysec (default: 30000000)
#     --n-keys <N>                 Key count for timed cells (default: 50000)
#     --evict-maxmemory <B>        maxmemory bytes for evict_steady (default: 4194304)
#     --min-free-gib <G>           Minimum free GiB required on AOF device (default: 20)
#     --max-discards <D>           Max discarded blocks before aborting UNRUN (default: 2)
#     --out-prefix <path>          Output prefix for .json, .md, and _artifacts/
#                                  (default: results/quick/pr105_optd_combo_bench)
#     --allow-dirty                Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export HOME="${HOME:-/root}"
export PATH="$HOME/.cargo/bin:$PATH"

SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
VOLUME_INFO="gp3 3000 IOPS 125 MiB/s baseline"
ONLY="all"
BLOCKS=4
REPS_PER_BLOCK=5
OPS_EVICT_P16_OFF=750000
OPS_EVICT_P16=900000
OPS_EVICT_P1_OFF=500000
OPS_EVICT_P1=750000
OPS_EVICT_NOPRESSURE=6000000
OPS_EVICT_ALWAYS=15000
OPS_RW_P16=7500000
OPS_RW_P1=3500000
OPS_RW_MIX16=30000000
N_KEYS=50000
EVICT_MAXMEMORY=4194304
MIN_FREE_GIB=20
MAX_DISCARDS=2
OUT_PREFIX="results/quick/pr105_optd_combo_bench"
ALLOW_DIRTY=0

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
BASE_SHA="da86de540c0bb3099df11869f228c7d38214f78f"
P105_SHA="c448b1c92d2dfe7a48438953f1764381cb44611b"
COMBO_SHA="c9fb0fd090d648e0c93ce63c236ee73a119609de"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --aof-dir) AOF_DIR="$2"; shift 2 ;;
    --volume-info) VOLUME_INFO="$2"; shift 2 ;;
    --only) ONLY="$2"; shift 2 ;;
    --blocks) BLOCKS="$2"; shift 2 ;;
    --reps-per-block) REPS_PER_BLOCK="$2"; shift 2 ;;
    --ops-evict-p16-off) OPS_EVICT_P16_OFF="$2"; shift 2 ;;
    --ops-evict-p16) OPS_EVICT_P16="$2"; shift 2 ;;
    --ops-evict-p1-off) OPS_EVICT_P1_OFF="$2"; shift 2 ;;
    --ops-evict-p1) OPS_EVICT_P1="$2"; shift 2 ;;
    --ops-evict-nopressure) OPS_EVICT_NOPRESSURE="$2"; shift 2 ;;
    --ops-evict-always) OPS_EVICT_ALWAYS="$2"; shift 2 ;;
    --ops-rw-p16) OPS_RW_P16="$2"; shift 2 ;;
    --ops-rw-p1) OPS_RW_P1="$2"; shift 2 ;;
    --ops-rw-mix16) OPS_RW_MIX16="$2"; shift 2 ;;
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
if [[ "$ONLY" != "all" && "$ONLY" != "evict" && "$ONLY" != "rw" ]]; then
  echo "ERROR: --only must be one of all|evict|rw (got: $ONLY)." >&2
  exit 2
fi

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

if [[ "$OUT_PREFIX" != /* ]]; then
  OUT_PREFIX="$REPO_ROOT/$OUT_PREFIX"
fi
ART_DIR="${OUT_PREFIX}_artifacts"
mkdir -p "$(dirname "$OUT_PREFIX")" "$ART_DIR/raw" "$ART_DIR/logs" "$ART_DIR/discarded" "$ART_DIR/bins"

ABORTED_UNRUN=0
ABORT_REASON=""
REPORT_WRITTEN=0
SERVER_PID=""
TREE_DIRTY=0

write_unrun_fallback() {
  local rc=$?
  if [[ -n "$SERVER_PID" ]]; then
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
  if [[ "$REPORT_WRITTEN" -eq 0 ]]; then
    local reason="${ABORT_REASON:-aborted early with exit code $rc}"
    python3 - "$OUT_PREFIX" "$reason" "$CLIENT_SHA" "$BASE_SHA" "$P105_SHA" "$COMBO_SHA" <<'PY'
import json, sys
out_prefix, reason, client_sha, base_sha, p105_sha, combo_sha = sys.argv[1:]
payload = {
    "status": "UNRUN",
    "abort_reason": reason,
    "arms": {
        "client": client_sha,
        "base": base_sha,
        "p105": p105_sha,
        "combo": combo_sha,
    },
}
with open(f"{out_prefix}.json", "w") as f:
    json.dump(payload, f, indent=2)
with open(f"{out_prefix}.md", "w") as f:
    f.write("# PR #105 Option D & PR #105+#106 Combined EC2 Speed Campaign\n\n")
    f.write(f"**Status:** **`UNRUN`**\n\n**Reason:** {reason}\n")
PY
  fi
}
trap write_unrun_fallback EXIT

if [[ -n "$(git status --porcelain)" ]]; then
  TREE_DIRTY=1
  if [[ "$ALLOW_DIRTY" -ne 1 ]]; then
    ABORT_REASON="git working tree is dirty; commit or stash before running (or pass --allow-dirty for scratch)"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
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

# Verify all required pinned SHAs exist locally before building.
git rev-parse --verify "${CLIENT_SHA}^{commit}" >/dev/null
git rev-parse --verify "${BASE_SHA}^{commit}" >/dev/null
[[ "$ONLY" == "all" || "$ONLY" == "evict" ]] && git rev-parse --verify "${P105_SHA}^{commit}" >/dev/null
git rev-parse --verify "${COMBO_SHA}^{commit}" >/dev/null

# Build and delete each arm's cargo target directory one at a time so peak
# disk stays small and zero build artifacts leak across arms.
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
build_bin "base" "$BASE_SHA" "expanse-kv" "$ART_DIR/bins/expanse_base"
build_bin "combo" "$COMBO_SHA" "expanse-kv" "$ART_DIR/bins/expanse_combo"

SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
SHA_BASE_BIN="$(sha256sum "$ART_DIR/bins/expanse_base" | awk '{print $1}')"
SHA_COMBO_BIN="$(sha256sum "$ART_DIR/bins/expanse_combo" | awk '{print $1}')"
SHA_P105_BIN=""

if [[ "$ONLY" == "all" || "$ONLY" == "evict" ]]; then
  build_bin "p105" "$P105_SHA" "expanse-kv" "$ART_DIR/bins/expanse_p105"
  SHA_P105_BIN="$(sha256sum "$ART_DIR/bins/expanse_p105" | awk '{print $1}')"
fi

# Verify no two server arm binaries are identical (rules out stale-build reuse).
python3 - "$SHA_BASE_BIN" "$SHA_P105_BIN" "$SHA_COMBO_BIN" <<'PY'
import sys
names = ["base", "p105", "combo"]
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

pin_cmd() {
  local cpus="$1"; shift
  if command -v taskset >/dev/null 2>&1; then
    exec taskset -c "$cpus" "$@"
  else
    exec "$@"
  fi
}

# Capture one host-load snapshot; returns 0 if clean, 1 if foreign CPU > 50% or free disk < MIN_FREE_GIB.
snapshot_host() {
  local label="$1"
  local ignore_pids="${2:-}"
  local load_now free_now freq_khz gov
  load_now="$(awk '{print $1}' /proc/loadavg)"
  free_now="$(check_free_gib)"
  freq_khz="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)"
  gov="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"

  local top_out
  top_out="$(top -bn2 -d 0.2 2>/dev/null || true)"
  python3 - "$label" "$load_now" "$free_now" "$MIN_FREE_GIB" "$freq_khz" "$gov" \
    "$ignore_pids" "$$" "$ART_DIR/logs/host_snapshots.jsonl" "$top_out" <<'PY'
import json, os, sys, time

label, load_now, free_now, min_free, freq_khz, gov, ignore_s, self_pid_s, out_path, top_out = sys.argv[1:]
ignore = {int(self_pid_s), os.getpid(), os.getppid()}
for tok in ignore_s.split(","):
    tok = tok.strip()
    if tok.isdigit():
        ignore.add(int(tok))

sections = top_out.split("PID USER")
rows_text = sections[-1] if len(sections) >= 2 else ""

def is_kernel_thread(pid: int, cmd: str) -> bool:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return len(f.read()) == 0
    except OSError:
        return cmd.startswith("[") and cmd.endswith("]")

foreign = []
kernel = []
for line in rows_text.splitlines():
    parts = line.split()
    if len(parts) < 12 or not parts[0].isdigit():
        continue
    pid = int(parts[0])
    try:
        cpu = float(parts[8])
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

PORT=16393
DISCARDS=0

# Run one timed cell for one arm inside one block.
# Args: sub_id block_idx arm cell_name workload pipeline fsync_mode ops maxmemory reader_conns seed_offset out_dir
run_one_cell() {
  local sub_id="$1"
  local blk="$2"
  local arm="$3"
  local cell_name="$4"
  local workload="$5"
  local pipeline="$6"
  local fsync_mode="$7"
  local ops="$8"
  local maxmemory="$9"
  local reader_conns="${10}"
  local seed_offset="${11}"
  local out_dir="${12}"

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
    ABORT_REASON="server failed to start for ${sub_id}/${arm}/b${blk}/${cell_name}"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  local dirty=0
  if ! snapshot_host "${sub_id}_${arm}_b${blk}_${cell_name}_pre" "$SERVER_PID"; then
    dirty=1
  fi

  local out_json="$out_dir/${cell_name}.json"
  local cli_err="$ART_DIR/logs/cli_${sub_id}_${arm}_b${blk}_${cell_name}.err"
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

  sleep 0.5
  if kill -0 "$cli_pid" 2>/dev/null; then
    if ! snapshot_host "${sub_id}_${arm}_b${blk}_${cell_name}_mid" "${SERVER_PID},${cli_pid}"; then
      dirty=1
    fi
  fi

  local cli_rc=0
  wait "$cli_pid" || cli_rc=$?

  if ! snapshot_host "${sub_id}_${arm}_b${blk}_${cell_name}_post" "$SERVER_PID"; then
    dirty=1
  fi

  stop_server

  if [[ "$cli_rc" -ne 0 ]]; then
    rm -f "$aof_path"
    ABORT_REASON="client failed (rc=${cli_rc}) for ${sub_id}/${arm}/b${blk}/${cell_name}"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  local aof_bytes=0
  if [[ "$fsync_mode" != "off" ]]; then
    if [[ ! -f "$aof_path" ]]; then
      ABORT_REASON="AOF file missing after run: $aof_path"
      echo "ERROR: ${ABORT_REASON}" >&2
      return 2
    fi
    aof_bytes="$(stat -c %s "$aof_path")"
    if [[ "$aof_bytes" -le 0 ]]; then
      rm -f "$aof_path"
      ABORT_REASON="AOF file empty after run: $aof_path"
      echo "ERROR: ${ABORT_REASON}" >&2
      return 2
    fi
  fi
  rm -f "$aof_path"

  if ! python3 - "$out_json" "$out_dir/${cell_name}_meta.json" "$aof_bytes" "$fsync_mode" "$N_KEYS" "$ops" <<'PY'
import json, sys
out_json, meta_json, aof_bytes_s, fsync_mode, n_keys_s, ops_s = sys.argv[1:]
with open(out_json) as f:
    data = json.load(f)
errs = int(data.get("error_replies", -1))
oom = int(data.get("oom_errors", 0))
other = int(data.get("other_errors", 0))
if errs != 0 or oom != 0 or other != 0:
    raise SystemExit(f"non-zero error_replies={errs} (oom={oom}, other={other}) in {out_json}")
qps_mean = float(data["qps_mean"])
if qps_mean <= 0:
    raise SystemExit(f"invalid qps_mean={qps_mean} in {out_json}")
cs = data.get("checksum")
if not isinstance(cs, int) or isinstance(cs, bool) or cs <= 0:
    raise SystemExit(f"missing or invalid checksum={cs!r} in {out_json}")
meta = {
    "aof_bytes": int(aof_bytes_s),
    "fsync_mode": fsync_mode,
    "n_keys": int(n_keys_s),
    "requested_ops_per_rep": int(ops_s),
    "total_sets_executed": int(data.get("total_sets_executed", 0)),
    "checksum": cs,
}
if fsync_mode != "off" and meta["total_sets_executed"] >= 0:
    denom = meta["total_sets_executed"] + meta["n_keys"]
    meta["aof_bytes_per_set"] = (meta["aof_bytes"] / denom) if denom > 0 else None
with open(meta_json, "w") as f:
    json.dump(meta, f, indent=2)
PY
  then
    ABORT_REASON="validation failed for ${sub_id}/${arm}/b${blk}/${cell_name}"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  if [[ "$dirty" -ne 0 ]]; then
    return 1
  fi
  return 0
}

# Run a multi-arm block with foreign-load discard/retry up to MAX_DISCARDS.
run_block() {
  local sub_id="$1"
  local blk="$2"
  local arms_csv="$3"
  local cells_spec="$4"

  while true; do
    local block_dirty=0
    local seed_offset=$(( (blk + 1) * 1000000 ))
    IFS=',' read -r -a arms_arr <<< "$arms_csv"
    for arm in "${arms_arr[@]}"; do
      local out_dir="$ART_DIR/raw/${sub_id}/${arm}/block_${blk}"
      rm -rf "$out_dir"
      mkdir -p "$out_dir"
      while IFS='|' read -r cell_name workload pipeline fsync_mode ops maxmemory reader_conns; do
        [[ -z "$cell_name" ]] && continue
        echo "[campaign] ${sub_id} block=${blk} arm=${arm} cell=${cell_name} (P=${pipeline}, fsync=${fsync_mode}, ops=${ops}, mm=${maxmemory})"
        local rc=0
        run_one_cell "$sub_id" "$blk" "$arm" "$cell_name" "$workload" "$pipeline" "$fsync_mode" "$ops" "$maxmemory" "$reader_conns" "$seed_offset" "$out_dir" || rc=$?
        if [[ "$rc" -eq 2 ]]; then
          ABORTED_UNRUN=1
          return 1
        elif [[ "$rc" -eq 1 ]]; then
          block_dirty=1
        fi
      done <<< "$cells_spec"
    done

    if [[ "$block_dirty" -eq 0 ]]; then
      return 0
    fi

    DISCARDS=$((DISCARDS + 1))
    local disc_dir="$ART_DIR/discarded/${sub_id}_b${blk}_d${DISCARDS}"
    mkdir -p "$disc_dir"
    for arm in "${arms_arr[@]}"; do
      if [[ -d "$ART_DIR/raw/${sub_id}/${arm}/block_${blk}" ]]; then
        mv "$ART_DIR/raw/${sub_id}/${arm}/block_${blk}" "$disc_dir/${arm}"
      fi
    done
    python3 - "$ART_DIR/logs/discards.jsonl" "$sub_id" "$blk" "$DISCARDS" "$arms_csv" <<'PY'
import json, sys, time
path, sub_id, blk, disc, arms = sys.argv[1:]
with open(path, "a") as f:
    f.write(json.dumps({"ts": time.time(), "sub": sub_id, "block": int(blk), "discard_num": int(disc), "arms": arms}) + "\n")
PY
    if [[ "$DISCARDS" -gt "$MAX_DISCARDS" ]]; then
      ABORTED_UNRUN=1
      ABORT_REASON="exceeded max foreign-load discards (${DISCARDS} > ${MAX_DISCARDS}) during ${sub_id} block ${blk}"
      echo "ERROR: ${ABORT_REASON}" >&2
      return 1
    fi
    echo "[campaign] Retrying ${sub_id} block=${blk} after discard ${DISCARDS}/${MAX_DISCARDS}..."
    sleep 5
  done
}

# Sub-campaign A: Steady Eviction & No-Pressure Control (3-arm blocks: base, p105, combo)
CELLS_EVICT="evict_p16_off|evict_steady|16|off|${OPS_EVICT_P16_OFF}|${EVICT_MAXMEMORY}|0
evict_p16_no|evict_steady|16|no|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}|0
evict_p16_everysec|evict_steady|16|everysec|${OPS_EVICT_P16}|${EVICT_MAXMEMORY}|0
evict_p16_always|evict_steady|16|always|${OPS_EVICT_ALWAYS}|${EVICT_MAXMEMORY}|0
evict_p1_off|evict_steady|1|off|${OPS_EVICT_P1_OFF}|${EVICT_MAXMEMORY}|0
evict_p1_no|evict_steady|1|no|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}|0
evict_p1_everysec|evict_steady|1|everysec|${OPS_EVICT_P1}|${EVICT_MAXMEMORY}|0
evict_p1_always|evict_steady|1|always|${OPS_EVICT_ALWAYS}|${EVICT_MAXMEMORY}|0
evict_nopressure_p16_everysec|evict_steady|16|everysec|${OPS_EVICT_NOPRESSURE}|0|0"

# Sub-campaign B: combo vs base AOF rw50 & Mixed Readers (2-arm blocks: base, combo)
CELLS_RW="rw50_p16_everysec|rw50|16|everysec|${OPS_RW_P16}|0|0
rw50_p16_no|rw50|16|no|${OPS_RW_P16}|0|0
rw50_p1_everysec|rw50|1|everysec|${OPS_RW_P1}|0|0
rw50_p1_no|rw50|1|no|${OPS_RW_P1}|0|0
rw50_mix16_p16_everysec|rw50|16|everysec|${OPS_RW_MIX16}|0|16"

if [[ "$ABORTED_UNRUN" -eq 0 && ( "$ONLY" == "all" || "$ONLY" == "evict" ) ]]; then
  ORDERS_3=("base,p105,combo" "p105,combo,base" "combo,base,p105" "base,combo,p105")
  for ((b=0; b<BLOCKS; b++)); do
    order="${ORDERS_3[$((b % 4))]}"
    run_block "a_evict" "$b" "$order" "$CELLS_EVICT" || break
  done
fi

if [[ "$ABORTED_UNRUN" -eq 0 && ( "$ONLY" == "all" || "$ONLY" == "rw" ) ]]; then
  for ((b=0; b<BLOCKS; b++)); do
    if (( b % 2 == 0 )); then
      order="base,combo"
    else
      order="combo,base"
    fi
    run_block "b_rw" "$b" "$order" "$CELLS_RW" || break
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
  "$CLIENT_SHA" "$BASE_SHA" "$P105_SHA" "$COMBO_SHA" \
  "$SHA_CLIENT_BIN" "$SHA_BASE_BIN" "$SHA_P105_BIN" "$SHA_COMBO_BIN" \
  "$DISCARDS" "$MAX_DISCARDS" "$ABORTED_UNRUN" "$ABORT_REASON" "$TREE_DIRTY" <<'PY'
import json, math, os, random, statistics, sys

(
    art_dir, out_prefix, only, blocks_s, reps_s,
    n_keys_s, evict_mm_s, srv_cpus, cli_cpus,
    cpu_model, nproc_s, ram_gib_s, kernel_ver, aof_fstype, volume_info,
    client_sha, base_sha, p105_sha, combo_sha,
    sha_client_bin, sha_base_bin, sha_p105_bin, sha_combo_bin,
    discards_s, max_discards_s, aborted_s, abort_reason, tree_dirty_s,
) = sys.argv[1:]

blocks = int(blocks_s)
reps = int(reps_s)
aborted = int(aborted_s) != 0

T_CRIT_95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365}

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_ppf(p: float) -> float:
    p = min(max(p, 1e-12), 1.0 - 1e-12)
    a = [-3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
         1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00]
    b = [-5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
         6.680131188771972e01, -1.328068155288572e01]
    c = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
         -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00]
    d = [7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e00,
         3.754408661907416e00]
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

def bca_ratio_ci(num_vals, den_vals, resamples=2000, seed=42):
    n1, n2 = len(num_vals), len(den_vals)
    theta = (sum(num_vals) / n1) / (sum(den_vals) / n2)
    rng = random.Random(seed)
    boots = []
    for _ in range(resamples):
        m1 = sum(num_vals[rng.randrange(n1)] for _ in range(n1)) / n1
        m2 = sum(den_vals[rng.randrange(n2)] for _ in range(n2)) / n2
        boots.append(m1 / m2)
    boots.sort()
    less = sum(1 for x in boots if x < theta)
    z0 = norm_ppf(min(max(less / resamples, 1e-6), 1.0 - 1e-6))
    jacks = []
    for i in range(n1):
        m1 = (sum(num_vals) - num_vals[i]) / max(n1 - 1, 1)
        jacks.append(m1 / (sum(den_vals) / n2))
    for j in range(n2):
        m2 = (sum(den_vals) - den_vals[j]) / max(n2 - 1, 1)
        jacks.append((sum(num_vals) / n1) / m2)
    jmean = sum(jacks) / len(jacks)
    num_a = sum((jmean - x) ** 3 for x in jacks)
    den_a = 6.0 * (sum((jmean - x) ** 2 for x in jacks) ** 1.5)
    acc = (num_a / den_a) if den_a > 0 else 0.0
    def adj(alpha):
        za = norm_ppf(alpha)
        denom = 1.0 - acc * (z0 + za)
        if abs(denom) < 1e-9:
            return alpha
        return norm_cdf(z0 + (z0 + za) / denom)
    lo = boots[min(max(int(adj(0.025) * resamples), 0), resamples - 1)]
    hi = boots[min(max(int(adj(0.975) * resamples), 0), resamples - 1)]
    return {"point": theta, "ci95": [lo, hi]}

def block_t_ratio_ci(block_ratios):
    k = len(block_ratios)
    mean = sum(block_ratios) / k
    if k < 2:
        return {"point": mean, "ci95": [mean, mean], "df": 0, "block_ratios": block_ratios}
    sd = statistics.stdev(block_ratios)
    tcrit = T_CRIT_95.get(k - 1, 2.0)
    half = tcrit * sd / math.sqrt(k)
    return {"point": mean, "ci95": [mean - half, mean + half], "df": k - 1, "block_ratios": block_ratios}

def load_arm_cell(sub_id, arm, cell_name):
    qps_all, p99_all, block_means, checksums, err_total, aof_bps, win_secs = [], [], [], [], 0, [], []
    reader_qps_all, writer_qps_all, reader_p99_all, writer_p99_all, overlap_all = [], [], [], [], []
    reader_block_means, writer_block_means = [], []
    for b in range(blocks):
        p = os.path.join(art_dir, "raw", sub_id, arm, f"block_{b}", f"{cell_name}.json")
        mp = os.path.join(art_dir, "raw", sub_id, arm, f"block_{b}", f"{cell_name}_meta.json")
        if not os.path.exists(p) or not os.path.exists(mp):
            return None
        with open(p) as f:
            d = json.load(f)
        with open(mp) as f:
            m = json.load(f)
        reps_q = d.get("replicates_qps")
        reps_p = d.get("replicates_p99_us")
        if not reps_q or not reps_p:
            return None
        cs = d.get("checksum", m.get("checksum"))
        if not isinstance(cs, int) or isinstance(cs, bool) or cs <= 0:
            return None
        conns = int(d.get("conns", 32))
        pipe = int(d.get("pipeline", 1))
        raw_ops = int(d.get("total_ops", m.get("requested_ops_per_rep", 0)))
        eff_ops = max(pipe, raw_ops // conns) // pipe * pipe * conns
        qps_all.extend(reps_q)
        p99_all.extend([float(x) for x in reps_p])
        win_secs.extend([(eff_ops / float(q)) if float(q) > 0 else 0.0 for q in reps_q])
        block_means.append(sum(reps_q) / len(reps_q))
        err_total += int(d.get("error_replies", 0))
        checksums.append(cs)
        if m.get("aof_bytes_per_set") is not None:
            aof_bps.append(float(m["aof_bytes_per_set"]))
        if "replicates_reader_qps" in d and d["replicates_reader_qps"] and float(d.get("reader_qps_mean", 0.0)) > 0:
            rq = d["replicates_reader_qps"]
            wq = d["replicates_writer_qps"]
            reader_qps_all.extend(rq)
            writer_qps_all.extend(wq)
            reader_block_means.append(sum(rq) / len(rq))
            writer_block_means.append(sum(wq) / len(wq))
            reader_p99_all.extend([float(x) for x in d.get("replicates_reader_p99_us", [d.get("reader_p99_us_mean", 0.0)])])
            writer_p99_all.extend([float(x) for x in d.get("replicates_writer_p99_us", [d.get("writer_p99_us_mean", 0.0)])])
            overlap_all.extend([float(x) for x in d.get("replicates_overlap_ratio", [d.get("overlap_ratio_mean", 0.0)])])
    out = {
        "qps_mean": sum(qps_all) / len(qps_all),
        "qps_per_rep": qps_all,
        "block_means": block_means,
        "p99_us_mean": sum(p99_all) / len(p99_all),
        "p99_us_per_rep": p99_all,
        "error_replies": err_total,
        "checksums": checksums,
        "aof_bytes_per_set_mean": (sum(aof_bps) / len(aof_bps)) if aof_bps else 0.0,
        "window_sec_per_rep": win_secs,
        "window_sec_min": min(win_secs) if win_secs else 0.0,
        "window_sec_mean": (sum(win_secs) / len(win_secs)) if win_secs else 0.0,
    }
    if reader_qps_all:
        out["reader_qps_mean"] = sum(reader_qps_all) / len(reader_qps_all)
        out["writer_qps_mean"] = sum(writer_qps_all) / len(writer_qps_all)
        out["reader_qps_per_rep"] = reader_qps_all
        out["writer_qps_per_rep"] = writer_qps_all
        out["reader_block_means"] = reader_block_means
        out["writer_block_means"] = writer_block_means
        out["reader_p99_us_mean"] = sum(reader_p99_all) / len(reader_p99_all)
        out["reader_p99_us_per_rep"] = reader_p99_all
        out["writer_p99_us_mean"] = sum(writer_p99_all) / len(writer_p99_all)
        out["writer_p99_us_per_rep"] = writer_p99_all
        out["overlap_ratio_mean"] = sum(overlap_all) / len(overlap_all)
    return out

def valid_checksums(cs_list):
    return (
        len(cs_list) == blocks
        and all(isinstance(x, int) and not isinstance(x, bool) and x > 0 for x in cs_list)
    )

def summarize_3arm(sub_id, cells, arm_a, arm_b, arm_c):
    res = {}
    ok = True
    for cell_name, is_everysec in cells:
        da = load_arm_cell(sub_id, arm_a, cell_name)
        db = load_arm_cell(sub_id, arm_b, cell_name)
        dc = load_arm_cell(sub_id, arm_c, cell_name)
        if da is None or db is None or dc is None:
            ok = False
            res[cell_name] = {"status": "UNRUN"}
            continue
        if not (valid_checksums(da["checksums"]) and valid_checksums(db["checksums"]) and valid_checksums(dc["checksums"])):
            ok = False
            res[cell_name] = {"status": "UNRUN", "checksum_status": "INVALID_CHECKSUM"}
            continue
        cs = "EXACT_MATCH" if (da["checksums"] == db["checksums"] == dc["checksums"]) else "MISMATCH"
        if cs == "MISMATCH":
            ok = False
        br_ba = [x / y for x, y in zip(db["block_means"], da["block_means"])]
        br_ca = [x / y for x, y in zip(dc["block_means"], da["block_means"])]
        br_cb = [x / y for x, y in zip(dc["block_means"], db["block_means"])]
        win_min = min(da["window_sec_min"], db["window_sec_min"], dc["window_sec_min"])
        win_flag = ("UNDER_5S" if win_min < 5.0 else "OK") if is_everysec else "N/A"
        res[cell_name] = {
            "status": "PASS",
            arm_a: da,
            arm_b: db,
            arm_c: dc,
            f"{arm_b}_over_{arm_a}_block_t": block_t_ratio_ci(br_ba),
            f"{arm_b}_over_{arm_a}_bca": bca_ratio_ci(db["qps_per_rep"], da["qps_per_rep"]),
            f"{arm_c}_over_{arm_a}_block_t": block_t_ratio_ci(br_ca),
            f"{arm_c}_over_{arm_a}_bca": bca_ratio_ci(dc["qps_per_rep"], da["qps_per_rep"]),
            f"{arm_c}_over_{arm_b}_block_t": block_t_ratio_ci(br_cb),
            f"{arm_c}_over_{arm_b}_bca": bca_ratio_ci(dc["qps_per_rep"], db["qps_per_rep"]),
            "checksum_status": cs,
            "window_sec_min": win_min,
            "window_flag": win_flag,
        }
    return res, ok

def summarize_2arm(sub_id, cells, arm_a, arm_b):
    res = {}
    ok = True
    for cell_name, is_everysec, comparable in cells:
        da = load_arm_cell(sub_id, arm_a, cell_name)
        db = load_arm_cell(sub_id, arm_b, cell_name)
        if da is None or db is None:
            ok = False
            res[cell_name] = {"status": "UNRUN"}
            continue
        if comparable:
            if not (valid_checksums(da["checksums"]) and valid_checksums(db["checksums"])):
                ok = False
                res[cell_name] = {"status": "UNRUN", "checksum_status": "INVALID_CHECKSUM"}
                continue
            cs = "EXACT_MATCH" if da["checksums"] == db["checksums"] else "MISMATCH"
            if cs == "MISMATCH":
                ok = False
        else:
            cs = "NOT_COMPARABLE"
        br_ba = [x / y for x, y in zip(db["block_means"], da["block_means"])]
        if comparable:
            win_min = min(da["window_sec_min"], db["window_sec_min"])
            win_flag = ("UNDER_5S" if win_min < 5.0 else "OK") if is_everysec else "N/A"
        else:
            win_min = 0.0
            win_flag = "N/A (stop_on_first_finish)"
        entry = {
            "status": "PASS",
            arm_a: da,
            arm_b: db,
            f"{arm_b}_over_{arm_a}_block_t": block_t_ratio_ci(br_ba),
            f"{arm_b}_over_{arm_a}_bca": bca_ratio_ci(db["qps_per_rep"], da["qps_per_rep"]),
            "checksum_status": cs,
            "window_sec_min": win_min,
            "window_flag": win_flag,
        }
        if not comparable and "reader_block_means" in da and "reader_block_means" in db:
            entry["reader_over_base_block_t"] = block_t_ratio_ci(
                [x / y for x, y in zip(db["reader_block_means"], da["reader_block_means"])]
            )
            entry["writer_over_base_block_t"] = block_t_ratio_ci(
                [x / y for x, y in zip(db["writer_block_means"], da["writer_block_means"])]
            )
        res[cell_name] = entry
    return res, ok

EVICT_CELLS = [
    ("evict_p16_off", False),
    ("evict_p16_no", False),
    ("evict_p16_everysec", True),
    ("evict_p16_always", False),
    ("evict_p1_off", False),
    ("evict_p1_no", False),
    ("evict_p1_everysec", True),
    ("evict_p1_always", False),
    ("evict_nopressure_p16_everysec", True),
]
RW_CELLS = [
    ("rw50_p16_everysec", True, True),
    ("rw50_p16_no", False, True),
    ("rw50_p1_everysec", True, True),
    ("rw50_p1_no", False, True),
    ("rw50_mix16_p16_everysec", False, False),
]

all_ok = not aborted
sub_evict, sub_rw = {}, {}
if only in ("all", "evict"):
    sub_evict, ok_e = summarize_3arm("a_evict", EVICT_CELLS, "base", "p105", "combo")
    all_ok = all_ok and ok_e
if only in ("all", "rw"):
    sub_rw, ok_r = summarize_2arm("b_rw", RW_CELLS, "base", "combo")
    all_ok = all_ok and ok_r

status = "PASS" if all_ok else "UNRUN"
prov = f"measured: {cpu_model} {nproc_s} logical CPUs, client {client_sha[:7]}, base {base_sha[:7]}"

report = {
    "status": status,
    "abort_reason": abort_reason if not all_ok else "",
    "tree_dirty": int(tree_dirty_s) != 0,
    "discards": int(discards_s),
    "max_discards": int(max_discards_s),
    "config": {
        "only": only,
        "blocks": blocks,
        "reps_per_block": reps,
        "n_keys": int(n_keys_s),
        "evict_maxmemory": int(evict_mm_s),
        "server_cpus": srv_cpus,
        "client_cpus": cli_cpus,
    },
    "hardware": {
        "cpu_model": cpu_model,
        "logical_cpus": int(nproc_s),
        "ram_gib": int(ram_gib_s),
        "kernel": kernel_ver,
        "aof_fstype": aof_fstype,
        "volume_info": volume_info,
    },
    "arms": {
        "client": {"sha": client_sha, "bin_sha256": sha_client_bin},
        "base": {"sha": base_sha, "bin_sha256": sha_base_bin},
        "p105": {"sha": p105_sha, "bin_sha256": sha_p105_bin},
        "combo": {"sha": combo_sha, "bin_sha256": sha_combo_bin},
    },
    "sub_a_evict": sub_evict,
    "sub_b_rw": sub_rw,
}
with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

def fmt_qps(v): return f"{v / 1e6:.3f}M"
def fmt_ci(d): return f"`{d['point']:.3f}x` `[{d['ci95'][0]:.3f}, {d['ci95'][1]:.3f}]`"

md = [
    "# PR `#105` Option D & PR `#105` + `#106` Combined EC2 Speed Campaign",
    "",
    f"**Status:** **`{status}`** (discards: `{discards_s}/{max_discards_s}`)  ",
    f"**Hardware:** {cpu_model} ({nproc_s} logical CPUs, {ram_gib_s} GiB RAM, Linux {kernel_ver}, {aof_fstype}, volume: {volume_info})  ",
    f"**CPU Isolation:** Server `{srv_cpus}`, Client `{cli_cpus}`  ",
    f"**Arms:** `client={client_sha[:7]}`, `base={base_sha[:7]}`, `p105={p105_sha[:7]}`, `combo={combo_sha[:7]}`  ",
    "**Pre-registration:** [`results/phase4/pr105_optd_combo_prereg.md`](pr105_optd_combo_prereg.md)  ",
    "",
]
if abort_reason:
    md.extend([f"**Abort Reason:** {abort_reason}", ""])

if sub_evict:
    md.extend([
        "## Sub-campaign A — Steady Eviction & No-Pressure Control (`base`, `p105`, `combo`)",
        "",
        f"*({prov})*",
        "",
        "| Cell | `base` QPS | `p105` QPS | `combo` QPS | `p105/base` 4-block `t` 95% | `combo/base` 4-block `t` 95% | p99 `b/105/c` (`us`) | AOF B/SET `b/105/c` | Min Win (`s`) | Flag | Errors | Checksum |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for name, _ in EVICT_CELLS:
        c = sub_evict[name]
        if c["status"] != "PASS":
            md.append(f"| `{name}` | `UNRUN` | `UNRUN` | `UNRUN` | `UNRUN` | `UNRUN` | — | — | — | `UNRUN` | — | `UNRUN` |")
            continue
        db, dp, dc = c["base"], c["p105"], c["combo"]
        md.append(
            f"| `{name}` | `{fmt_qps(db['qps_mean'])}` | `{fmt_qps(dp['qps_mean'])}` | `{fmt_qps(dc['qps_mean'])}` | "
            f"{fmt_ci(c['p105_over_base_block_t'])} | {fmt_ci(c['combo_over_base_block_t'])} | "
            f"`{db['p99_us_mean']:.1f}/{dp['p99_us_mean']:.1f}/{dc['p99_us_mean']:.1f}` | "
            f"`{db['aof_bytes_per_set_mean']:.1f}/{dp['aof_bytes_per_set_mean']:.1f}/{dc['aof_bytes_per_set_mean']:.1f}` | "
            f"`{c['window_sec_min']:.2f}` | `{c['window_flag']}` | "
            f"`{db['error_replies']}/{dp['error_replies']}/{dc['error_replies']}` | `{c['checksum_status']}` |"
        )
    md.append("")

if sub_rw:
    md.extend([
        "## Sub-campaign B — `combo` vs `base` AOF `rw50` & Mixed Readers (`maxmemory = 0`)",
        "",
        f"*({prov})*",
        "",
        "| Cell | `base` QPS | `combo` QPS | `combo/base` 4-block `t` 95% (primary) | `combo/base` BCa 95% (descriptive) | `base` p99 (`us`) | `combo` p99 (`us`) | Min Win (`s`) | Flag | Errors | Checksum |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])
    for name, _, _ in RW_CELLS:
        c = sub_rw[name]
        if c["status"] != "PASS":
            md.append(f"| `{name}` | `UNRUN` | `UNRUN` | `UNRUN` | `UNRUN` | — | — | — | `UNRUN` | — | `UNRUN` |")
            continue
        db, dc = c["base"], c["combo"]
        win_s = f"`{c['window_sec_min']:.2f}`" if c["checksum_status"] != "NOT_COMPARABLE" else "`N/A`"
        md.append(
            f"| `{name}` | `{fmt_qps(db['qps_mean'])}` | `{fmt_qps(dc['qps_mean'])}` | "
            f"{fmt_ci(c['combo_over_base_block_t'])} | {fmt_ci(c['combo_over_base_bca'])} | "
            f"`{db['p99_us_mean']:.1f}` | `{dc['p99_us_mean']:.1f}` | {win_s} | `{c['window_flag']}` | "
            f"`{db['error_replies']}/{dc['error_replies']}` | `{c['checksum_status']}` |"
        )
    md.append("")
    mix = sub_rw.get("rw50_mix16_p16_everysec", {})
    if mix.get("status") == "PASS" and "reader_over_base_block_t" in mix:
        db, dc = mix["base"], mix["combo"]
        md.extend([
            "### Mixed Reader/Writer Breakdown (`rw50_mix16_p16_everysec`, `--reader-conns 16`)",
            "",
            f"*({prov})*",
            "",
            "| Metric | `base` | `combo` | `combo/base` 4-block `t` 95% |",
            "| :--- | :---: | :---: | :---: |",
            f"| Reader QPS | `{fmt_qps(db['reader_qps_mean'])}` | `{fmt_qps(dc['reader_qps_mean'])}` | {fmt_ci(mix['reader_over_base_block_t'])} |",
            f"| Writer QPS | `{fmt_qps(db['writer_qps_mean'])}` | `{fmt_qps(dc['writer_qps_mean'])}` | {fmt_ci(mix['writer_over_base_block_t'])} |",
            f"| Reader p99 (`us`) | `{db['reader_p99_us_mean']:.1f}` | `{dc['reader_p99_us_mean']:.1f}` | — |",
            f"| Overlap ratio | `{db['overlap_ratio_mean']:.3f}` | `{dc['overlap_ratio_mean']:.3f}` | — |",
            "",
        ])

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(md))

print(f"[campaign] Report written to {out_prefix}.json and {out_prefix}.md (Status: {status})")
if status != "PASS":
    sys.exit(1)
PY
