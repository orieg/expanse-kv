#!/usr/bin/env bash
# Reusable, core-isolated equal-core comparative benchmark runner for expanse-kv
# vs C-shard Valkey 8.x vs C-core Dragonfly (AGENTS.md §8.3, §8.4, §8.9, §8.11).
#
# Defaults to 8 dedicated server physical cores (CCD 0: CPUs 0-7,16-23 on a
# 16C/32T host) and 8 dedicated client physical cores (CCD 1: CPUs 8-15,24-31),
# eliminating client/server CPU and L3 contention.
#
# Usage:
#   scripts/bench_comparative.sh [options]
#     --cores <C>             Physical server cores (default: 8)
#     --server-cpus <list>    CPU list for server arm (default: 0-7,16-23)
#     --client-cpus <list>    CPU list for client driver (default: 8-15,24-31)
#     --n-keys <N>            Dataset size (default: 1000000)
#     --replicates <R>        Replicates per cell (default: 5)
#     --arms <csv>            Subset of: expanse,valkey,dragonfly (default: all 3)
#     --quick                 Fast scratch run into results/quick/ (3 reps, N=200k)
#     --out-prefix <path>     Output prefix for .json and .md
#                             (default: results/quick/fair_comparative)

set -euo pipefail
export PATH="$HOME/.cargo/bin:$PATH"

CORES=8
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15,24-31"
N_KEYS=1000000
REPLICATES=10
ARMS="expanse,valkey,dragonfly"
OUT_PREFIX="results/quick/fair_comparative"
GIT_SHA_ARG="${GIT_SHA:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cores) CORES="$2"; shift 2 ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --n-keys) N_KEYS="$2"; shift 2 ;;
    --replicates) REPLICATES="$2"; shift 2 ;;
    --arms) ARMS="$2"; shift 2 ;;
    --git-sha) GIT_SHA_ARG="$2"; shift 2 ;;
    --quick)
      N_KEYS=200000
      REPLICATES=3
      OUT_PREFIX="results/quick/fair_comparative"
      shift
      ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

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

# Verify idle host load (AGENTS.md §8.11)
NPROC="$(nproc)"
LOAD_PRE="$(awk '{print $1}' /proc/loadavg)"
MAX_LOAD="$(awk -v n="$NPROC" 'BEGIN { printf "%.1f", n / 2.0 }')"
echo "[bench] Hardware: $(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}') (${NPROC} logical CPUs)"
echo "[bench] Load pre = ${LOAD_PRE} (admissible < ${MAX_LOAD}), server_cpus=${SERVER_CPUS}, client_cpus=${CLIENT_CPUS}, cores=${CORES}, N=${N_KEYS}, reps=${REPLICATES}"
if awk -v l="$LOAD_PRE" -v m="$MAX_LOAD" 'BEGIN { exit !(l >= m) }'; then
  echo "ERROR: host loadavg ${LOAD_PRE} >= ${MAX_LOAD}; aborting benchmark." >&2
  exit 1
fi

echo "[bench] Building release binaries (expanse-kv + fair_comparative_bench)..."
cargo build --release --locked --bin expanse-kv --bin fair_comparative_bench
BIN_SERVER="./target/release/expanse-kv"
BIN_BENCH="./target/release/fair_comparative_bench"

has_arm() {
  [[ ",$ARMS," == *",$1,"* ]]
}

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

# Queries INFO memory (used_memory_rss) and DBSIZE over raw TCP across comma-separated ports.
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
            # Both replies received once we see the trailing integer line after INFO bulk string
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

run_suite_for_arm() {
  local arm="$1"
  local ports="$2"
  local arm_dir="$WORKDIR/$arm"
  mkdir -p "$arm_dir"

  echo "[bench][$arm] Populating N=${N_KEYS} keys..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --conns 32 --populate-only \
    > "$arm_dir/populate.json"

  # Sample RSS immediately after populate (settles for 0.3s) and verify DBSIZE
  sleep 0.3
  local rss_kb=0
  local dbsize=0
  if [[ "$arm" == "expanse" ]]; then
    rss_kb="$(rss_kb_pid "$SERVER_PID")"
    dbsize="$(python3 -c 'import socket; s=socket.create_connection(("127.0.0.1",16379),timeout=5); s.sendall(b"*1\r\n$6\r\nDBSIZE\r\n"); d=s.recv(128).decode(); s.close(); print(int(d.strip().lstrip(":")))')"
  else
    read -r rss_kb dbsize <<<"$(query_redis_rss_and_dbsize "$ports")"
  fi
  echo "$rss_kb" > "$arm_dir/rss_kb.txt"
  echo "$dbsize" > "$arm_dir/dbsize.txt"
  echo "[bench][$arm] DBSIZE=${dbsize} (expected ${N_KEYS}), RSS=${rss_kb} KiB ($(awk -v r="$rss_kb" -v n="$N_KEYS" 'BEGIN{printf "%.1f", (r*1024.0)/n}') B/key)"
  if [[ "$dbsize" -ne "$N_KEYS" ]]; then
    echo "ERROR: [$arm] DBSIZE=${dbsize} != N_KEYS=${N_KEYS}" >&2
    exit 1
  fi

  local total_ops_p16=3200000
  local total_ops_p64=6400000
  if [[ "$N_KEYS" -le 200000 ]]; then
    total_ops_p16=1200000
    total_ops_p64=2400000
  fi

  echo "[bench][$arm] Cell 1/6: read100 (32 conns, P=64)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload read100 --conns 32 --pipeline 64 --total-ops "$total_ops_p64" --replicates "$REPLICATES" \
    > "$arm_dir/read100_c32_p64.json"

  echo "[bench][$arm] Cell 2/6: read100 (128 conns, P=64 — high-conn regime)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload read100 --conns 128 --pipeline 64 --total-ops "$total_ops_p64" --replicates "$REPLICATES" \
    > "$arm_dir/read100_c128_p64.json"

  echo "[bench][$arm] Cell 3/6: rw95 uniform (32 conns, P=16)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload rw95 --conns 32 --pipeline 16 --total-ops "$total_ops_p16" --replicates "$REPLICATES" \
    > "$arm_dir/rw95_c32_p16.json"

  echo "[bench][$arm] Cell 4/6: rw95_zipf s=0.99 (32 conns, P=16)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload rw95_zipf --conns 32 --pipeline 16 --total-ops "$total_ops_p16" --replicates "$REPLICATES" \
    > "$arm_dir/rw95_zipf_c32_p16.json"

  echo "[bench][$arm] Cell 5/6: rw50 uniform (32 conns, P=16 — write-heavy incumbent regime)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload rw50 --conns 32 --pipeline 16 --total-ops "$total_ops_p16" --replicates "$REPLICATES" \
    > "$arm_dir/rw50_c32_p16.json"

  echo "[bench][$arm] Cell 6/7: prefix_scan (SCAN MATCH org:0000:* COUNT 100)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys "$N_KEYS" --skip-populate \
    --workload prefix_scan --replicates "$REPLICATES" \
    > "$arm_dir/prefix_scan.json"

  echo "[bench][$arm] Cell 7/7: rw95 256B overflow values (32 conns, P=16, N=200k)..."
  taskset -c "$CLIENT_CPUS" "$BIN_BENCH" \
    --ports "$ports" --n-keys 200000 --value-bytes 256 \
    --workload rw95 --conns 32 --pipeline 16 --total-ops "$total_ops_p16" --replicates "$REPLICATES" \
    > "$arm_dir/rw95_256b_c32_p16.json"
}

# --- Arm 1: expanse-kv ---
if has_arm "expanse"; then
  echo "[bench] Starting expanse-kv (on CPUs ${SERVER_CPUS})..."
  taskset -c "$SERVER_CPUS" "$BIN_SERVER" serve \
    --bind 127.0.0.1 --port 16379 \
    >"$WORKDIR/expanse.log" 2>&1 &
  SERVER_PID=$!
  wait_port 16379 || { cat "$WORKDIR/expanse.log" >&2; exit 1; }
  run_suite_for_arm "expanse" "16379"
  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
fi

# --- Arm 2: C-shard Valkey 8.x ---
if has_arm "valkey"; then
  # Expand SERVER_CPUS list so Valkey shards respect --server-cpus (AGENTS.md §8.3)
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
  echo "[bench] Starting ${CORES}-shard Valkey 8.x (1 shard per core from ${SERVER_CPUS})..."
  VALKEY_PORTS=""
  for i in $(seq 0 $((CORES - 1))); do
    port=$((17000 + i))
    cname="ekv-fair-valkey-${i}-$$"
    cpu_id="${SERVER_CPU_ARR[$((i % ${#SERVER_CPU_ARR[@]}))]}"
    docker run -d --name "$cname" --network=host --cpuset-cpus="$cpu_id" \
      valkey/valkey:8 valkey-server --port "$port" --save "" --appendonly no --protected-mode no \
      >/dev/null
    CONTAINERS+=("$cname")
    if [[ -z "$VALKEY_PORTS" ]]; then VALKEY_PORTS="$port"; else VALKEY_PORTS="${VALKEY_PORTS},${port}"; fi
  done
  for i in $(seq 0 $((CORES - 1))); do wait_port $((17000 + i)); done
  docker exec "${CONTAINERS[0]}" valkey-server --version > "$WORKDIR/valkey_version.txt" 2>&1 || true
  run_suite_for_arm "valkey" "$VALKEY_PORTS"
  docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  CONTAINERS=()
fi

# --- Arm 3: C-core Dragonfly (with seccomp=unconfined for real io_uring) ---
if has_arm "dragonfly"; then
  echo "[bench] Starting ${CORES}-core Dragonfly (seccomp=unconfined for io_uring, CPUs ${SERVER_CPUS})..."
  cname="ekv-fair-dragonfly-$$"
  docker run -d --name "$cname" --network=host \
    --security-opt seccomp=unconfined --ulimit memlock=-1 \
    --cpuset-cpus="$SERVER_CPUS" \
    docker.dragonflydb.io/dragonflydb/dragonfly:latest \
    --port=18379 --proactor_threads="$CORES" --dbfilename="" --bind=127.0.0.1 --logtostderr \
    >/dev/null
  CONTAINERS+=("$cname")
  wait_port 18379
  sleep 0.5
  docker logs "$cname" > "$WORKDIR/dragonfly.log" 2>&1 || true
  grep -m1 -oE "df-v[0-9A-Za-z._-]+" "$WORKDIR/dragonfly.log" > "$WORKDIR/dragonfly_version.txt" || echo "unknown" > "$WORKDIR/dragonfly_version.txt"
  if grep -qi "IORing\|io_uring" "$WORKDIR/dragonfly.log"; then
    echo "io_uring" > "$WORKDIR/dragonfly_backend.txt"
  else
    echo "epoll_or_unknown" > "$WORKDIR/dragonfly_backend.txt"
  fi
  echo "[bench][dragonfly] Version: $(cat "$WORKDIR/dragonfly_version.txt"), Backend: $(cat "$WORKDIR/dragonfly_backend.txt")"
  run_suite_for_arm "dragonfly" "18379"
  docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  CONTAINERS=()
fi

LOAD_POST="$(awk '{print $1}' /proc/loadavg)"
GIT_SHA="${GIT_SHA_ARG:-$(git rev-parse --short HEAD 2>/dev/null || echo unknown)}"
CPU_MODEL="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
RAM_GIB="$(awk '/MemTotal:/ {printf "%.0f", $2/1048576}' /proc/meminfo)"
KERNEL="$(uname -r)"

python3 - "$WORKDIR" "$OUT_PREFIX" "$CORES" "$SERVER_CPUS" "$CLIENT_CPUS" "$N_KEYS" "$REPLICATES" "$LOAD_PRE" "$LOAD_POST" "$GIT_SHA" "$CPU_MODEL" "$RAM_GIB" "$KERNEL" <<'PY'
import json, os, sys

(workdir, out_prefix, cores, server_cpus, client_cpus, n_keys, reps,
 load_pre, load_post, git_sha, cpu_model, ram_gib, kernel) = sys.argv[1:]
cores, n_keys, reps = int(cores), int(n_keys), int(reps)

cells = [
    ("read100_c32_p64", "100% GET uniform (32 conns, P=64, 64B)"),
    ("read100_c128_p64", "100% GET uniform (128 conns, P=64, 64B)"),
    ("rw95_c32_p16", "95/5 GET/SET uniform (32 conns, P=16, 64B)"),
    ("rw95_zipf_c32_p16", "95/5 GET/SET Zipfian s=0.99 routed (32 conns, P=16, 64B)"),
    ("rw50_c32_p16", "50/50 GET/SET uniform (32 conns, P=16, 64B)"),
    ("rw95_256b_c32_p16", "95/5 GET/SET uniform overflow (32 conns, P=16, 256B)"),
    ("prefix_scan", "SCAN MATCH org:0000:* COUNT 100 (full sweep)"),
]

report = {
    "gate": "fair_comparative_equal_core",
    "commit": git_sha,
    "hardware": f"{cpu_model} ({os.cpu_count()} logical CPUs, {ram_gib} GiB RAM, Linux {kernel})",
    "cores_per_arm": cores,
    "server_cpus": server_cpus,
    "client_cpus": client_cpus,
    "n_keys": n_keys,
    "replicates": reps,
    "loadavg_pre": float(load_pre),
    "loadavg_post": float(load_post),
    "arms": {},
}

for arm in ("expanse", "valkey", "dragonfly"):
    adir = os.path.join(workdir, arm)
    if not os.path.isdir(adir):
        continue
    rss_kb = int(open(os.path.join(adir, "rss_kb.txt")).read().strip())
    entry = {
        "populate": json.load(open(os.path.join(adir, "populate.json"))),
        "rss_kib": rss_kb,
        "rss_bytes_per_key": round((rss_kb * 1024.0) / n_keys, 2),
        "cells": {},
    }
    if arm == "dragonfly":
        if os.path.exists(os.path.join(workdir, "dragonfly_backend.txt")):
            entry["io_backend"] = open(os.path.join(workdir, "dragonfly_backend.txt")).read().strip()
        if os.path.exists(os.path.join(workdir, "dragonfly_version.txt")):
            entry["version"] = open(os.path.join(workdir, "dragonfly_version.txt")).read().strip()
    if arm == "valkey" and os.path.exists(os.path.join(workdir, "valkey_version.txt")):
        entry["version"] = open(os.path.join(workdir, "valkey_version.txt")).read().strip()
    for cid, _ in cells:
        p = os.path.join(adir, f"{cid}.json")
        if os.path.exists(p):
            entry["cells"][cid] = json.load(open(p))
    report["arms"][arm] = entry

with open(f"{out_prefix}.json", "w") as f:
    json.dump(report, f, indent=2)

lines = [
    f"# Fair Core-Isolated {cores}-Core Comparative Benchmark Report",
    "",
    f"**Hardware:** {report['hardware']}  ",
    f"**CPU Isolation:** Server pinned to `{server_cpus}` ({cores} physical cores); Client pinned to `{client_cpus}` ({cores} physical cores)  ",
    f"**Host load (`AGENTS.md` §8.11):** `loadavg[0]` pre = `{load_pre}`, post = `{load_post}`  ",
    f"**Dataset:** `N = {n_keys:,}` prefix-structured keys (`org:0000:user:000000:session:00000000`), `value_bytes = 64`, `replicates = {reps}`  ",
    f"**Provenance:** `(measured: {cpu_model}, {git_sha})`",
    "",
    "## Memory Density & Bulk Populate (100% New-Key SET)",
    "",
    "| Arm | Total RSS (MiB) | Bytes / Key | Populate (`100% SET`) | Backend / Notes |",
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
    note = a.get("io_backend", a.get("version", "ordered radix trie"))
    pop_s = a["populate"]["populate_secs"]
    pop_mops = (n_keys / pop_s) / 1e6 if pop_s > 0 else 0.0
    lines.append(f"| {arm_labels[arm]} | `{a['rss_kib']/1024.0:.1f}` | `{a['rss_bytes_per_key']:.1f}` | `{pop_mops:.2f} Mops/s` (`{pop_s:.2f}s`) | {note} (workload: `populate_1m_set`) |")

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
        q = c["qps_mean"] / 1e6
        qlo = c["qps_ci95_lo"] / 1e6
        qhi = c["qps_ci95_hi"] / 1e6
        lines.append(
            f"| {label} | {arm_labels[arm]} | `{q:.3f} Mops/s` `[{qlo:.3f}, {qhi:.3f}]` | `{c['batch_p50_us_mean']:.2f}` | `{c['batch_p99_us_mean']:.2f}` `[{c['batch_p99_us_ci95_lo']:.2f}, {c['batch_p99_us_ci95_hi']:.2f}]` |"
        )

lines += [
    "",
    "## Prefix Scan (`SCAN MATCH org:0000:* COUNT 100`, Full Sweep)",
    "",
    "| Arm | Keys Matched | Sweep Time Mean (`ms`, BCa 95% CI) | Keys/sec Mean |",
    "| :--- | :---: | :---: | :---: |",
]

for arm in ("expanse", "valkey", "dragonfly"):
    if arm not in report["arms"] or "prefix_scan" not in report["arms"][arm]["cells"]:
        continue
    c = report["arms"][arm]["cells"]["prefix_scan"]
    lines.append(
        f"| {arm_labels[arm]} | `{c['keys_matched']}` | `{c['sweep_ms_mean']:.3f} ms` `[{c['sweep_ms_ci95_lo']:.3f}, {c['sweep_ms_ci95_hi']:.3f}]` | `{c['keys_per_sec_mean']:,.0f}` |"
    )

with open(f"{out_prefix}.md", "w") as f:
    f.write("\n".join(lines) + "\n")

print(f"[bench] Wrote {out_prefix}.json and {out_prefix}.md")
PY
