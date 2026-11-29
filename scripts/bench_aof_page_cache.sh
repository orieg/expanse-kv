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
#     --volume-info <text>    Block device IOPS/throughput description
#     --blocks <B>            Interleaved arm-order blocks (default: 4)
#     --reps-per-block <R>    Replicates per block per cell (default: 5; total = B*R = 20)
#     --ops-p16 <N>           Total ops/rep for P=16 everysec/no/off (default: 12000000)
#     --ops-always <N>        Total ops/rep for P=16 always (default: 60000)
#     --ops-p1 <N>            Total ops/rep for P=1 everysec/no (default: 1000000)
#     --strace-ops-p16 <N>    Total ops/rep for untimed P=16 strace run (default: 100000)
#     --strace-ops-p1 <N>     Total ops/rep for untimed P=1 strace run (default: 50000)
#     --min-free-gib <G>      Minimum free GiB required on AOF device (default: 20)
#     --max-discards <D>      Max discarded blocks before aborting UNRUN (default: 2)
#     --out-prefix <path>     Output prefix for .json, .md, and _artifacts/
#                             (default: results/quick/aof_page_cache_bench)
#     --allow-dirty           Permit running on a dirty git working tree (scratch only)

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"

SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
AOF_DIR=""
VOLUME_INFO="gp3 3000 IOPS 125 MiB/s baseline"
BLOCKS=4
REPS_PER_BLOCK=5
OPS_P16=6000000
OPS_ALWAYS=60000
OPS_P1=1000000
STRACE_OPS_P16=100000
STRACE_OPS_P1=50000
STRACE_N_KEYS=1000
MIN_FREE_GIB=20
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
    --ops-p16) OPS_P16="$2"; shift 2 ;;
    --ops-always) OPS_ALWAYS="$2"; shift 2 ;;
    --ops-p1) OPS_P1="$2"; shift 2 ;;
    --strace-ops-p16) STRACE_OPS_P16="$2"; shift 2 ;;
    --strace-ops-p1) STRACE_OPS_P1="$2"; shift 2 ;;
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

mkdir -p "$(dirname "$OUT_PREFIX")"
# Store all raw outputs, logs, and discarded blocks on disk beside OUT_PREFIX
# (never in /tmp, which is tmpfs on AL2023). Resolve to an absolute path so
# `strace -P <aof_path>` matches /proc/<pid>/fd/<n> canonically.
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

cleanup() {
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
  # Remove only large binary/AOF scratch; preserve raw JSONs, logs, and discarded blocks.
  rm -rf "$ART_DIR/bins" "$ART_DIR/wt_before" "$ART_DIR/wt_after" "$ART_DIR/aof_scratch"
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

# Verify AOF directory is on a real block device (not tmpfs/ramfs) and has >= MIN_FREE_GIB free.
AOF_FSTYPE="$(stat -f -c %T "$AOF_DIR")"
if [[ "$AOF_FSTYPE" == "tmpfs" || "$AOF_FSTYPE" == "ramfs" ]]; then
  echo "ERROR: AOF directory $AOF_DIR is on $AOF_FSTYPE; real block device required." >&2
  exit 1
fi
check_free_gib() {
  df -BG --output=avail "$AOF_DIR" | tail -n1 | tr -dc '0-9'
}
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt "$MIN_FREE_GIB" ]]; then
  echo "ERROR: only ${FREE_GIB} GiB free on $AOF_DIR (minimum ${MIN_FREE_GIB} GiB required)." >&2
  exit 1
fi

# Verify both pinned SHAs exist locally before building.
git rev-parse --verify "${BEFORE_SHA}^{commit}" >/dev/null
git rev-parse --verify "${AFTER_SHA}^{commit}" >/dev/null

# Build before server + shared client binary from BEFORE_SHA (15964b7),
# and after server binary from AFTER_SHA (e817546) OUTSIDE the timed window.
build_arm() {
  local name="$1"
  local sha="$2"
  local with_client="$3"
  echo "[aof-pc] Building ${name} (${sha:0:7})..."
  local wt="$ART_DIR/wt_${name}"
  rm -rf "$wt"
  git worktree add --detach -q "$wt" "$sha"
  if [[ "$with_client" -eq 1 ]]; then
    (cd "$wt" && cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench >/dev/null)
    cp "$wt/target/release/fair_comparative_bench" "$ART_DIR/bins/fair_comparative_bench"
  else
    (cd "$wt" && cargo build --release --locked --bin expanse-kv >/dev/null)
  fi
  cp "$wt/target/release/expanse-kv" "$ART_DIR/bins/expanse_${name}"
  git worktree remove --force "$wt"
}

build_arm "before" "$BEFORE_SHA" 1
build_arm "after" "$AFTER_SHA" 0

BIN_BENCH="$ART_DIR/bins/fair_comparative_bench"
SHA_BEFORE_BIN="$(sha256sum "$ART_DIR/bins/expanse_before" | awk '{print $1}')"
SHA_AFTER_BIN="$(sha256sum "$ART_DIR/bins/expanse_after" | awk '{print $1}')"
SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"

# Post-build idle check with bounded wait (up to 90s) so compilation load
# settles completely before any timed replicate begins.
NPROC="$(nproc)"
MAX_PRE_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
IDLE_OK=0
for _ in $(seq 1 18); do
  LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
  if awk -v l="$LOAD_PRE" -v m="$MAX_PRE_LOAD" 'BEGIN { exit !(l < m) }'; then
    IDLE_OK=1
    break
  fi
  echo "[aof-pc] Waiting for post-build load to settle: load=${LOAD_PRE} (target < ${MAX_PRE_LOAD})..."
  sleep 5
done
if [[ "$IDLE_OK" -eq 0 ]]; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_PRE_LOAD} after 90s post-build wait; aborting." >&2
  exit 1
fi
FREE_GIB="$(check_free_gib)"
if [[ "$FREE_GIB" -lt "$MIN_FREE_GIB" ]]; then
  echo "ERROR: post-build free space ${FREE_GIB} GiB < ${MIN_FREE_GIB} GiB; aborting." >&2
  exit 1
fi
echo "[aof-pc] Post-build idle check passed: load=${LOAD_PRE} (< ${MAX_PRE_LOAD}), free=${FREE_GIB} GiB, fs=${AOF_FSTYPE}"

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

# Record host snapshot and return 0 if clean, 1 if any non-target user process > 50% CPU
# or free disk < MIN_FREE_GIB. Kernel threads (kworker, jbd2, xfs*, etc.) are recorded
# separately as kernel_top and do not trigger foreign-load discard.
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
    if is_kernel_thread(pid, cmd):
        kernel.append((cpu, pid, cmd))
    else:
        foreign.append((cpu, pid, cmd))

foreign.sort(reverse=True)
kernel.sort(reverse=True)
max_foreign = foreign[0][0] if foreign else 0.0
rec = {
    "ts": round(time.time(), 2),
    "label": label,
    "loadavg_1m": float(load_now),
    "cpu0_freq_khz": int(freq_khz) if freq_khz.isdigit() else 0,
    "governor": gov,
    "free_gib": int(free_now),
    "foreign_max_cpu": round(max_foreign, 1),
    "foreign_top": " ".join(f"{cmd}({pid}):{cpu:.1f}%" for cpu, pid, cmd in foreign[:3]),
    "kernel_top": " ".join(f"{cmd}({pid}):{cpu:.1f}%" for cpu, pid, cmd in kernel[:3]),
}
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")

if int(free_now) < int(min_free) or max_foreign > 50.0:
    sys.exit(1)
PY
}

# Cells: "<cid>|<mode>|<pipeline>|<total_ops>"
CELLS=(
  "rw50_p16_everysec|everysec|16|${OPS_P16}"
  "rw50_p16_no|no|16|${OPS_P16}"
  "rw50_p16_always|always|16|${OPS_ALWAYS}"
  "rw50_p16_off|off|16|${OPS_P16}"
  "rw50_p1_everysec|everysec|1|${OPS_P1}"
  "rw50_p1_no|no|1|${OPS_P1}"
)

BLOCK_ORDERS=(
  "before after"
  "after before"
  "before after"
  "after before"
)

DISCARDS=0
RUN_STATUS="OK"
DISCARD_LOG="$ART_DIR/logs/discards.jsonl"
: > "$DISCARD_LOG"

snapshot_host "pre_campaign" "$$" || true

b=0
while [[ "$b" -lt "$BLOCKS" ]]; do
  order="${BLOCK_ORDERS[$((b % ${#BLOCK_ORDERS[@]}))]}"
  block_clean=1
  echo "[aof-pc] === Block $((b + 1))/${BLOCKS} (order: ${order}, discards=${DISCARDS}/${MAX_DISCARDS}) ==="

  for arm in $order; do
    bin="$ART_DIR/bins/expanse_${arm}"
    if ! snapshot_host "block${b}_pre_${arm}" "$$"; then
      echo "[aof-pc] Foreign load or low disk detected before block ${b}/${arm}; discarding block." >&2
      block_clean=0
      break
    fi

    for spec in "${CELLS[@]}"; do
      IFS='|' read -r cid mode pipe ops <<< "$spec"
      mkdir -p "$ART_DIR/raw/${arm}/block_${b}"
      seed_off=$((b * REPS_PER_BLOCK))
      aof_file="$AOF_DIR/aof_${arm}_${cid}_b${b}.aof"
      srv_log="$ART_DIR/logs/srv_${arm}_${cid}_b${b}.log"
      rm -f "$aof_file"

      if [[ "$mode" == "off" ]]; then
        taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 >"$srv_log" 2>&1 &
      else
        taskset -c "$SERVER_CPUS" "$bin" serve --bind 127.0.0.1 --port 16389 --aof "$aof_file" --fsync "$mode" >"$srv_log" 2>&1 &
      fi
      SERVER_PID=$!
      wait_port 16389 || { cat "$srv_log" >&2; exit 1; }

      taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
        --ports 16389 --n-keys 50000 --value-bytes 64 \
        --workload rw50 --conns 32 --pipeline "$pipe" --total-ops "$ops" \
        --replicates "$REPS_PER_BLOCK" --seed-offset "$seed_off" \
        > "$ART_DIR/raw/${arm}/block_${b}/${cid}.json" &
      CLIENT_PID=$!

      # Wait briefly so populate completes and mid-snapshot lands during the
      # timed phase (or check immediately if the block cell already exited).
      sleep 0.5
      if ! snapshot_host "block${b}_mid_${arm}_${cid}" "$$,${SERVER_PID},${CLIENT_PID}"; then
        echo "[aof-pc] Foreign load or low disk detected mid block ${b}/${arm}/${cid}; discarding block." >&2
        block_clean=0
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
    echo "{\"block\": ${b}, \"discard_num\": ${DISCARDS}, \"order\": \"${order}\"}" >> "$DISCARD_LOG"
    # Preserve discarded block raw files rather than deleting them.
    d_dest="$ART_DIR/discarded/discard_${DISCARDS}_block_${b}"
    mkdir -p "$d_dest/before" "$d_dest/after"
    [[ -d "$ART_DIR/raw/before/block_${b}" ]] && mv "$ART_DIR/raw/before/block_${b}" "$d_dest/before/"
    [[ -d "$ART_DIR/raw/after/block_${b}" ]] && mv "$ART_DIR/raw/after/block_${b}" "$d_dest/after/"
    if [[ "$DISCARDS" -gt "$MAX_DISCARDS" ]]; then
      echo "[aof-pc] Exceeded max discards (${MAX_DISCARDS}); marking run UNRUN." >&2
      RUN_STATUS="UNRUN"
      break
    fi
    # Rerun the same block index b with the same arm order and per-replicate seeds.
    continue
  fi

  b=$((b + 1))
done

# Dedicated untimed AOF-fd write(2) syscall counter runs.
# Counts actual SET records written to the AOF file before removing it, and
# signals the child server PID (not strace) with a bounded wait so strace -o
# flushes cleanly without hanging.
SYSCALL_JSON="$ART_DIR/logs/syscalls.json"
SYSCALL_ERRORS=()
echo "{}" > "$SYSCALL_JSON"
if [[ "$RUN_STATUS" == "OK" ]]; then
  if ! command -v strace >/dev/null 2>&1; then
    SYSCALL_ERRORS+=("strace not found on PATH")
  else
    for arm in before after; do
      bin="$ART_DIR/bins/expanse_${arm}"
      for sc_spec in "p16|16|${STRACE_OPS_P16}" "p1|1|${STRACE_OPS_P1}"; do
        IFS='|' read -r sc_label sc_pipe sc_ops <<< "$sc_spec"
        aof_file="$AOF_DIR/aof_strace_${arm}_${sc_label}.aof"
        strace_out="$ART_DIR/logs/strace_${arm}_${sc_label}.txt"
        srv_strace_log="$ART_DIR/logs/srv_strace_${arm}_${sc_label}.log"
        rm -f "$aof_file" "$strace_out" "$srv_strace_log"

        taskset -c "$SERVER_CPUS" strace -f -P "$aof_file" -c -e trace=write -o "$strace_out" \
          "$bin" serve --bind 127.0.0.1 --port 16389 --aof "$aof_file" --fsync everysec \
          >"$srv_strace_log" 2>&1 &
        STRACE_PID=$!
        wait_port 16389 || { cat "$srv_strace_log" >&2; exit 1; }

        taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
          --ports 16389 --n-keys "$STRACE_N_KEYS" --value-bytes 64 \
          --workload rw50 --conns 32 --pipeline "$sc_pipe" --total-ops "$sc_ops" \
          --replicates 2 --seed-offset 900 \
          > "$ART_DIR/logs/strace_bench_${arm}_${sc_label}.json"

        # Signal the child expanse-kv process (not strace) with a bounded wait
        # so strace does not block fatal signals (-I 3) and flushes -o cleanly.
        child_pids="$(pgrep -P "$STRACE_PID" 2>/dev/null || true)"
        if [[ -n "$child_pids" ]]; then
          kill -TERM $child_pids 2>/dev/null || true
        else
          kill -TERM "$STRACE_PID" 2>/dev/null || true
        fi
        waited=0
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

        if ! python3 - "$SYSCALL_JSON" "$arm" "$sc_label" "$sc_ops" "$STRACE_N_KEYS" "$strace_out" "$aof_file" <<'PY'
import json, os, re, sys

out_path, arm, label, total_ops, populate_keys, strace_path, aof_path = sys.argv[1:]
total_ops = int(total_ops)
populate_keys = int(populate_keys)

if not os.path.exists(aof_path):
    raise SystemExit(f"AOF file missing: {aof_path}")
aof_bytes = os.path.getsize(aof_path)
if aof_bytes == 0:
    raise SystemExit(f"AOF file is empty: {aof_path}")

# Count exact SET commands recorded in the RESP AOF file (populate + warmup + replicate).
actual_sets = 0
with open(aof_path, "rb") as f:
    while True:
        line = f.readline()
        if not line:
            break
        if not line.startswith(b"*"):
            continue
        try:
            argc = int(line[1:].strip())
        except ValueError:
            continue
        cmd_name = None
        for idx in range(argc):
            len_line = f.readline()
            if not len_line.startswith(b"$"):
                break
            blen = int(len_line[1:].strip())
            payload = f.read(blen)
            f.read(2)  # CRLF
            if idx == 0:
                cmd_name = payload.upper()
        if cmd_name == b"SET":
            actual_sets += 1

if actual_sets == 0:
    raise SystemExit(f"AOF file contained 0 SET commands: {aof_path}")

write_calls = None
with open(strace_path, "r", encoding="utf-8", errors="replace") as f:
    text = f.read()
for line in text.splitlines():
    parts = line.split()
    # strace -c columns: %time seconds usecs/call calls [errors] syscall
    if len(parts) in (5, 6) and parts[-1] == "write" and parts[3].isdigit():
        write_calls = int(parts[3])
        break

if write_calls is None or write_calls == 0:
    raise SystemExit(f"strace parsed {write_calls!r} AOF-fd write(2) calls in {strace_path}")

with open(out_path, "r", encoding="utf-8") as f:
    data = json.load(f)
data.setdefault(arm, {})[label] = {
    "total_ops_per_phase": total_ops,
    "populate_sets": populate_keys,
    "aof_bytes": aof_bytes,
    "actual_aof_sets": actual_sets,
    "populate_share": round(populate_keys / actual_sets, 5),
    "aof_fd_write_calls": write_calls,
    "write_calls_per_set": round(write_calls / actual_sets, 5),
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)
PY
        then
          SYSCALL_ERRORS+=("${arm}/${sc_label}: strace/AOF counter parse failed")
        fi
        rm -f "$aof_file"
      done
    done
  fi
fi

SYSCALL_ERR_STR="$(IFS='; '; echo "${SYSCALL_ERRORS[*]:-}")"
LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
CPU_MODEL="$(awk -F: '/model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo)"
if [[ -z "$CPU_MODEL" ]]; then
  CPU_MODEL="$(lscpu 2>/dev/null | awk -F: '/Model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' || echo unknown)"
fi
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

# Aggregate raw replicate JSONs, verify per-replicate reply_length_sum across arms,
# compute BCa 95% + 4-block t intervals, and write both JSON and Markdown reports.
python3 - "$ART_DIR" "$OUT_PREFIX" "$BLOCKS" "$REPS_PER_BLOCK" "$MAX_DISCARDS" "$DISCARDS" "$RUN_STATUS" \
  "$BEFORE_SHA" "$AFTER_SHA" "$SHA_BEFORE_BIN" "$SHA_AFTER_BIN" "$SHA_CLIENT_BIN" \
  "$CPU_MODEL" "$NPROC" "$RAM_GIB" "$KERNEL" "$AOF_FSTYPE" "$VOLUME_INFO" \
  "$SERVER_CPUS" "$CLIENT_CPUS" "$LOAD_PRE" "$LOAD_POST" "$TREE_DIRTY" "$SYSCALL_ERR_STR" <<'PY'
import json, math, os, random, statistics, sys

(art_dir, out_prefix, blocks, reps_per_block, max_discards, discards, run_status,
 before_sha, after_sha, sha_before_bin, sha_after_bin, sha_client_bin,
 cpu_model, nproc, ram_gib, kernel, aof_fstype, volume_info,
 server_cpus, client_cpus, load_pre, load_post, tree_dirty, syscall_err_str) = sys.argv[1:]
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
    ("rw50_p16_always", "rw50 P=16, fsync=always (control; volume IOPS caveat)"),
    ("rw50_p16_off", "rw50 P=16, fsync=off (control)"),
    ("rw50_p1_everysec", "rw50 P=1, fsync=everysec"),
    ("rw50_p1_no", "rw50 P=1, fsync=no"),
]

rls_mismatches, rls_unrun = [], []
arms_data = {"before": {}, "after": {}}

if run_status == "OK":
    for cid, _ in cells:
        for arm in ("before", "after"):
            arms_data[arm][cid] = {
                "qps": [], "p50": [], "p99": [], "rls": [],
                "block_qps": [], "block_p99": [],
            }
        for b in range(blocks):
            pair_cs = {}
            for arm in ("before", "after"):
                p = os.path.join(art_dir, "raw", arm, f"block_{b}", f"{cid}.json")
                if not os.path.exists(p):
                    rls_unrun.append(f"{cid} block_{b}/{arm}: missing raw file")
                    continue
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        d = json.load(f)
                except (OSError, json.JSONDecodeError) as exc:
                    rls_unrun.append(f"{cid} block_{b}/{arm}: unparsable ({exc})")
                    continue
                cs = d.get("checksum")
                if not isinstance(cs, int) or isinstance(cs, bool) or cs == 0:
                    rls_mismatches.append(f"{cid} block_{b}/{arm}: zero/missing reply_length_sum ({cs!r})")
                else:
                    pair_cs[arm] = cs
                qps_b = d["replicates_qps"]
                p50_b = d["replicates_p50_us"]
                p99_b = d["replicates_p99_us"]
                arms_data[arm][cid]["qps"].extend(qps_b)
                arms_data[arm][cid]["p50"].extend(p50_b)
                arms_data[arm][cid]["p99"].extend(p99_b)
                arms_data[arm][cid]["rls"].append(cs)
                if qps_b:
                    arms_data[arm][cid]["block_qps"].append(statistics.mean(qps_b))
                    arms_data[arm][cid]["block_p99"].append(statistics.mean(p99_b))
            if len(pair_cs) == 2 and pair_cs["before"] != pair_cs["after"]:
                rls_mismatches.append(f"{cid} block_{b}: reply_length_sum mismatch {pair_cs}")

syscalls = {}
sc_path = os.path.join(art_dir, "logs", "syscalls.json")
if os.path.exists(sc_path):
    with open(sc_path, "r", encoding="utf-8") as f:
        syscalls = json.load(f)

syscall_errors = [e.strip() for e in syscall_err_str.split(";") if e.strip()]
for arm in ("before", "after"):
    for lbl in ("p16", "p1"):
        sc = syscalls.get(arm, {}).get(lbl)
        if not sc or sc.get("aof_fd_write_calls", 0) <= 0 or sc.get("actual_aof_sets", 0) <= 0:
            syscall_errors.append(f"missing or zero AOF-fd syscall counter for {arm}/{lbl}")

if rls_mismatches:
    verify_status = "FAIL"
elif run_status != "OK" or rls_unrun or syscall_errors:
    verify_status = "UNRUN"
else:
    verify_status = "PASS"

snapshots = []
snap_path = os.path.join(art_dir, "logs", "host_snapshots.jsonl")
if os.path.exists(snap_path):
    with open(snap_path, "r", encoding="utf-8") as f:
        snapshots = [json.loads(line) for line in f if line.strip()]

discard_records = []
disc_path = os.path.join(art_dir, "logs", "discards.jsonl")
if os.path.exists(disc_path):
    with open(disc_path, "r", encoding="utf-8") as f:
        discard_records = [json.loads(line) for line in f if line.strip()]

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
    "discard_records": discard_records,
    "artifacts_dir": art_dir,
    "arms": {
        "before": {"sha": before_sha, "bin_sha256": sha_before_bin},
        "after": {"sha": after_sha, "bin_sha256": sha_after_bin},
        "client": {"sha": before_sha, "bin_sha256": sha_client_bin},
    },
    "reply_length_verification": {
        "metric": "reply_length_sum",
        "scope": "proves reply counts and payload byte lengths only, not payload contents",
        "status": "FAIL" if rls_mismatches else ("UNRUN" if rls_unrun else "PASS"),
        "mismatches": rls_mismatches,
        "unrun": rls_unrun,
    },
    "syscall_verification": {
        "status": "UNRUN" if syscall_errors else "PASS",
        "errors": syscall_errors,
    },
    "cells": {},
    "untimed_aof_fd_syscalls": syscalls,
    "host_snapshots": snapshots,
}

if run_status == "OK":
    for cid, _ in cells:
        b_q, a_q = arms_data["before"][cid]["qps"], arms_data["after"][cid]["qps"]
        b_p50, a_p50 = arms_data["before"][cid]["p50"], arms_data["after"][cid]["p50"]
        b_p99, a_p99 = arms_data["before"][cid]["p99"], arms_data["after"][cid]["p99"]
        b_rls, a_rls = arms_data["before"][cid]["rls"], arms_data["after"][cid]["rls"]
        b_bq, a_bq = arms_data["before"][cid]["block_qps"], arms_data["after"][cid]["block_qps"]
        if not b_q or not a_q:
            continue
        bm, blo, bhi = bca_ci_95(b_q)
        am, alo, ahi = bca_ci_95(a_q)
        rm, rlo, rhi = ratio_bca_ci_95(a_q, b_q)
        b_ratios = [a_bq[i] / b_bq[i] for i in range(min(len(a_bq), len(b_bq)))]
        trm, trlo, trhi = block_t_ci_95(b_ratios)
        bp50m, _, _ = bca_ci_95(b_p50)
        ap50m, _, _ = bca_ci_95(a_p50)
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
            "before_p50_us_mean": round(bp50m, 2),
            "after_p50_us_mean": round(ap50m, 2),
            "before_p99_us_mean": round(bp99m, 2),
            "before_p99_us_bca95": [round(bp99lo, 2), round(bp99hi, 2)],
            "after_p99_us_mean": round(ap99m, 2),
            "after_p99_us_bca95": [round(ap99lo, 2), round(ap99hi, 2)],
            "replicates_before_qps": b_q,
            "replicates_after_qps": a_q,
            "replicates_before_p50_us": b_p50,
            "replicates_after_p50_us": a_p50,
            "replicates_before_p99_us": b_p99,
            "replicates_after_p99_us": a_p99,
            "replicates_before_reply_length_sum": b_rls,
            "replicates_after_reply_length_sum": a_rls,
        }

with open(f"{out_prefix}.json", "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)

lines = [
    "# Page-Cache AOF Batch Flush (`#84` / PR `#94`) Before/After Benchmark",
    "",
    f"**Status:** **`{verify_status}`** (discards: `{discards}/{max_discards}`)  ",
    f"**Hardware:** {report['hardware']}  ",
    f"**CPU Isolation:** Server `{server_cpus}`, Client `{client_cpus}`  ",
    f"**Arms:** `before = {before_sha[:7]}` vs `after = {after_sha[:7]}` (shared client `{before_sha[:7]}`)  ",
    f"**Pre-registration:** [`results/phase4/aof_page_cache_prereg.md`](aof_page_cache_prereg.md)  ",
    "",
    "## Throughput & Batch p99 Latency",
    "",
    "| Cell | `before` QPS (BCa 95%) | `after` QPS (BCa 95%) | `after/before` BCa 95% | `after/before` block `t` 95% | `before` p99 (`us`) | `after` p99 (`us`) |",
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

lines += [
    "",
    "## Dedicated Untimed AOF-fd `write(2)` Syscall Counters (`strace -f -P <aof_path> -c -e trace=write`)",
    "",
    f"- **Status:** **`{report['syscall_verification']['status']}`**",
]
if syscalls:
    lines += [
        "",
        "| Arm | Cell | Actual AOF `SET`s | Populate Share | AOF Bytes | AOF-fd `write(2)` Calls | `write(2)` / `SET` |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: |",
    ]
    for arm in ("before", "after"):
        for lbl in ("p16", "p1"):
            sc = syscalls.get(arm, {}).get(lbl)
            if sc:
                pop_pct = sc.get("populate_share", 0.0) * 100.0
                lines.append(
                    f"| `{arm}` | `rw50 {lbl} everysec` | `{sc['actual_aof_sets']:,}` | `{pop_pct:.2f}%` | `{sc['aof_bytes']:,}` | `{sc['aof_fd_write_calls']:,}` | `{sc['write_calls_per_set']:.5f}` |"
                )
if syscall_errors:
    for err in syscall_errors:
        lines.append(f"- `UNRUN`: {err}")

with open(f"{out_prefix}.md", "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")

print(f"[aof-pc] Wrote {out_prefix}.json and {out_prefix}.md (status={verify_status})")
if verify_status != "PASS":
    raise SystemExit(f"{verify_status}: benchmark did not pass verification")
PY
