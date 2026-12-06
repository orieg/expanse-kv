#!/usr/bin/env bash
# Single-instance EC2 campaign runner for #139 / #84 AOF Buffer-Swap Redesign ("Redesign D"):
#   - Shared client: 8beaa16 (merged PR #109 on main)
#   - Server arms (3 arms; no arm_c):
#       main       = b25b795dfc049ce19451495aecb08336339c81ea (pinned origin/main baseline)
#       main_null  = b25b795dfc049ce19451495aecb08336339c81ea (identical main binary, independent interleaved null arm)
#       redesign_d = 2b1da44f8f93c13c3aa082e7903044a9c198a9b7 (pinned PR #142 Redesign D Option 1)
#
# Pre-registration: results/phase4/aof_redesign_d_prereg.md (LOCKED)
# Schedule source:  scripts/prereg_bounds.py::redesign_d_arm_order
# Analyzer:         scripts/analyze_aof_redesign_d.py
#
# Usage:
#   scripts/bench_aof_redesign_d.sh [options]
#     --main-sha <40-hex>          Pinned main baseline commit SHA (filled at lock)
#     --redesign-d-sha <40-hex>    Pinned redesign_d candidate commit SHA (filled at lock; required)
#     --dry-run                    Validate config and print parameters + 48-slot 3-arm schedule
#     --server-cpus <list>         CPU list for server arm (default: 0-7)
#     --client-cpus <list>         CPU list for client driver (default: 8-15)
#     --aof-dir <path>             Directory on a real block device for AOF files
#     --volume-info <text>         Block device IOPS/throughput description
#     --blocks <B>                 Cell-major interleaved blocks (default: 8)
#     --reps-per-block <R>         Replicates per block per cell (default: 5; total = B*R = 40)
#     --seed-base <N>              Base seed offset disjoint from v1 (0..19) & v2 (100..139) (default: 200)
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
#                                  (default: results/quick/aof_redesign_d_bench)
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
SEED_BASE=200
MID_DELAY_S=15
OPS_RW_P16=7500000
OPS_RW_P1=3500000
OPS_RW_MIX16=30000000
OPS_EVICT_P16=900000
N_KEYS=50000
EVICT_MAXMEMORY=4194304
MIN_FREE_GIB=20
MAX_DISCARDS=2
OUT_PREFIX="results/quick/aof_redesign_d_bench"
ALLOW_DIRTY=0

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
# Locked arm SHAs (results/phase4/aof_redesign_d_prereg.md §2.1).
MAIN_SHA="b25b795dfc049ce19451495aecb08336339c81ea"
REDESIGN_D_SHA="2b1da44f8f93c13c3aa082e7903044a9c198a9b7"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --main-sha) MAIN_SHA="$2"; shift 2 ;;
    --redesign-d-sha) REDESIGN_D_SHA="$2"; shift 2 ;;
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

# Fail loud if REDESIGN_D_SHA or MAIN_SHA is unset or not a 40-hex commit SHA.
if [[ -z "$REDESIGN_D_SHA" ]] || [[ ! "$REDESIGN_D_SHA" =~ ^[0-9a-f]{40}$ ]]; then
  echo "ERROR: REDESIGN_D_SHA is unset or invalid ('${REDESIGN_D_SHA}'); fill at lock or pass --redesign-d-sha <40-hex>." >&2
  exit 2
fi
if [[ -z "$MAIN_SHA" ]] || [[ ! "$MAIN_SHA" =~ ^[0-9a-f]{40}$ ]]; then
  echo "ERROR: MAIN_SHA is unset or invalid ('${MAIN_SHA}'); fill at lock or pass --main-sha <40-hex>." >&2
  exit 2
fi
if [[ "$REDESIGN_D_SHA" == "$MAIN_SHA" ]]; then
  echo "ERROR: REDESIGN_D_SHA must differ from MAIN_SHA (${MAIN_SHA})." >&2
  exit 2
fi

case "$BLOCKS" in
  4|5|6|8) ;;
  *) echo "ERROR: --blocks must be one of 4,5,6,8 (matching redesign_d_arm_order & T_CRIT_95; got: $BLOCKS)." >&2; exit 2 ;;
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

# Scratch isolation guard (AGENTS.md §8.5): refuse writing outside results/quick/
# whenever any parameter or arm SHA differs from LOCKED_PARAMS_REDESIGN_D /
# LOCKED_ARMS_REDESIGN_D in scripts/analyze_aof_redesign_d.py (or --allow-dirty).
python3 - "$REPO_ROOT" "$OUT_PREFIX" "$ALLOW_DIRTY" \
  "$CLIENT_SHA" "$MAIN_SHA" "$REDESIGN_D_SHA" \
  "$BLOCKS" "$REPS_PER_BLOCK" "$SEED_BASE" "$MID_DELAY_S" "$N_KEYS" "$EVICT_MAXMEMORY" \
  "$OPS_RW_P16" "$OPS_RW_P1" "$OPS_RW_MIX16" "$OPS_EVICT_P16" \
  "$SERVER_CPUS" "$CLIENT_CPUS" "$MAX_DISCARDS" "$MIN_FREE_GIB" <<'PY'
import os, sys
(
    repo_root, out_prefix, allow_dirty_s,
    client_sha, main_sha, redesign_sha,
    blocks_s, reps_s, seed_base_s, mid_delay_s, n_keys_s, evict_mm_s,
    ops_rw_p16_s, ops_rw_p1_s, ops_rw_mix16_s, ops_evict_p16_s,
    server_cpus, client_cpus, max_discards_s, min_free_gib_s,
) = sys.argv[1:]
sys.path.insert(0, os.path.join(repo_root, "scripts"))
import analyze_aof_redesign_d as aard

quick_root = os.path.realpath(os.path.join(repo_root, "results", "quick"))
out_real = os.path.realpath(out_prefix)
in_quick = out_real == quick_root or out_real.startswith(quick_root + os.sep)

actual_params = {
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
    "max_discards": int(max_discards_s),
    "min_free_gib": int(min_free_gib_s),
}
actual_arms = {
    "client": client_sha,
    "main": main_sha,
    "main_null": main_sha,
    "redesign_d": redesign_sha,
}
diffs = []
if int(allow_dirty_s) != 0:
    diffs.append("allow_dirty=1")
for k, v in aard.LOCKED_PARAMS_REDESIGN_D.items():
    if actual_params.get(k) != v:
        diffs.append(f"{k}={actual_params.get(k)!r}!={v!r}")
for k, v in aard.LOCKED_ARMS_REDESIGN_D.items():
    if actual_arms.get(k) != v:
        diffs.append(f"arm.{k}={actual_arms.get(k)!r}!={v!r}")

if diffs and not in_quick:
    sys.stderr.write(
        "ERROR: --out-prefix outside results/quick/ is forbidden for non-locked runs "
        f"(AGENTS.md §8.5; diffs: {', '.join(diffs)})\n"
    )
    sys.exit(2)
PY

# Verify all required pinned SHAs exist locally.
for sha in "$CLIENT_SHA" "$MAIN_SHA" "$REDESIGN_D_SHA"; do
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

# Import the deterministic 3-arm schedule directly from scripts/prereg_bounds.py.
cell_arm_order() {
  local b="$1"
  local cell_idx="$2"
  python3 - "$REPO_ROOT/scripts" "$b" "$cell_idx" <<'PY'
import sys
scripts_dir, b_s, c_s = sys.argv[1:]
sys.path.insert(0, scripts_dir)
import prereg_bounds as pb
print(" ".join(pb.redesign_d_arm_order(int(b_s), int(c_s))))
PY
}

SEED_END=$((SEED_BASE + BLOCKS * REPS_PER_BLOCK - 1))

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] Redesign D (#139 / #84) AOF buffer-swap campaign (3 arms, cell-major)"
  echo "[dry-run] Pre-registration: results/phase4/aof_redesign_d_prereg.md"
  echo "[dry-run] Schedule source: scripts/prereg_bounds.py::redesign_d_arm_order"
  echo "[dry-run] Pinned commits (all verified locally):"
  echo "  client     = ${CLIENT_SHA}"
  echo "  main       = ${MAIN_SHA}"
  echo "  main_null  = ${MAIN_SHA} (reuses main binary)"
  echo "  redesign_d = ${REDESIGN_D_SHA}"
  echo "[dry-run] Parameters:"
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
  echo "[dry-run] Cell-major 48-slot schedule (block -> cell -> 3 arms):"
  for ((b = 0; b < BLOCKS; b++)); do
    seed_offset=$((SEED_BASE + b * REPS_PER_BLOCK))
    for ((c = 0; c < ${#CELL_SPECS[@]}; c++)); do
      IFS='|' read -r cell_name _ <<<"${CELL_SPECS[$c]}"
      echo "  block_${b} cell_${c} (${cell_name}, seed_offset=${seed_offset}): $(cell_arm_order "$b" "$c")"
    done
  done
  echo "[dry-run] Post-run analyzer:"
  echo "  python3 scripts/analyze_aof_redesign_d.py --raw-dir ${ART_DIR}/raw --blocks ${BLOCKS} --reps-per-block ${REPS_PER_BLOCK} --meta-json ${ART_DIR}/campaign_meta.json --snapshots-jsonl ${ART_DIR}/logs/host_snapshots.jsonl --sigkill-json ${ART_DIR}/sigkill_gate.json --out-json ${OUT_PREFIX}.json"
  echo "[dry-run] No binaries built, no servers started, no benchmarks executed."
  exit 0
fi

# Refuse reusing a non-empty ART_DIR so prior campaigns' host_snapshots.jsonl
# and raw artifacts can never mix into a new run (AGENTS.md §8.5, §8.11).
if [[ -d "$ART_DIR" ]] && [[ -n "$(ls -A "$ART_DIR" 2>/dev/null)" ]]; then
  echo "ERROR: ART_DIR already exists and is non-empty: ${ART_DIR} (use a fresh --out-prefix or remove it first)" >&2
  exit 2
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
    python3 - "$OUT_PREFIX" "$reason" "$CLIENT_SHA" "$MAIN_SHA" "$REDESIGN_D_SHA" <<'PY'
import json, sys
out_prefix, reason, client_sha, main_sha, redesign_sha = sys.argv[1:]
payload = {
    "version": "redesign_d",
    "status": "UNRUN",
    "abort_reason": reason,
    "arms": {
        "client": client_sha,
        "main": main_sha,
        "main_null": main_sha,
        "redesign_d": redesign_sha,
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

if ! command -v taskset >/dev/null 2>&1; then
  ABORT_REASON="required CPU pinning tool not found on PATH: taskset"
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

# Mandatory pre-timing SIGKILL & durability correctness gate on REDESIGN_D_SHA
# (results/phase4/aof_redesign_d_prereg.md §3). Runs each required check by exact
# test path (`-- --exact`) against its explicit package/target, parses cargo's
# "test result:" lines via analyze_aof_redesign_d.parse_cargo_test_results, and
# requires exit_code == 0, passed >= 1, and failed == 0 per check (AGENTS.md §8.1).
run_sigkill_correctness_gate() {
  local wt="$ART_DIR/wt_sigkill_gate"
  local target_dir="$ART_DIR/cargo_target_sigkill_gate"
  local gate_log="$ART_DIR/logs/sigkill_gate.log"
  local gate_json="$ART_DIR/sigkill_gate.json"
  rm -rf "$wt" "$target_dir"
  git worktree add --detach -q "$wt" "$REDESIGN_D_SHA"

  # Spec format: name|package|target_args|exact_test_path
  # Mirrors REQUIRED_SIGKILL_GATE_CHECKS in scripts/analyze_aof_redesign_d.py.
  local check_specs=(
    "sigkill_zero_acked_write_loss|expanse-kv|--test server_integration|sigkill_zero_acked_write_loss_under_everysec_and_no"
    "tcp_aof_no_idle_tick_sigkill|expanse-kv|--test server_integration|tcp_aof_no_idle_tick_survives_sigkill"
    "tcp_aof_eviction_sigkill|expanse-kv|--test server_integration|tcp_aof_eviction_sigkill_recovery_across_fsync_policies"
    "aof_fault_latch_append_recovery|expanse-kv|--lib|router::tests::aof_fault_latch_prevents_mid_log_gap_on_append_failure_and_recovers"
    "aof_fault_latch_sync_everysec|expanse-kv|--lib|router::tests::aof_fault_latch_on_sync_failure_and_everysec_background_sync"
    "aof_fault_latch_short_write|expanse-kv|--lib|router::tests::aof_fault_latch_prevents_mid_log_corruption_after_short_write"
    "aof_multi_exec_framing|expanse-kv|--lib|router::tests::aof_multi_exec_framed_atomically_and_truncation_discards_partial_tx"
    "bgrewriteaof_concurrent_incr|expanse-kv|--test server_integration|peer_review_bgrewriteaof_vs_concurrent_incr_exact_replay"
    "tls_finalize_batch_aof_parity|expanse-kv|--test server_integration|tls_finalize_batch_aof_survives_sigkill"
    "aof_read_before_logged_visibility|expanse-kv|--lib|router::tests::aof_redesign_d_read_before_logged_visibility_flushes_before_reply"
  )
  local all_ok=1
  local results_jsonl="$ART_DIR/logs/sigkill_checks.jsonl"
  : >"$gate_log"
  : >"$results_jsonl"

  for spec in "${check_specs[@]}"; do
    IFS='|' read -r chk_name chk_pkg chk_target chk_path <<<"$spec"
    local tmp_out
    tmp_out="$(mktemp)"
    echo "[sigkill-gate] Running cargo test --locked -p ${chk_pkg} ${chk_target} ${chk_path} -- --exact --nocapture" | tee -a "$gate_log"
    local rc=0
    # shellcheck disable=SC2086
    (cd "$wt" && CARGO_TARGET_DIR="$target_dir" cargo test --locked -p "$chk_pkg" $chk_target "$chk_path" -- --exact --nocapture >"$tmp_out" 2>&1) || rc=$?
    cat "$tmp_out" >>"$gate_log"

    local parse_ok=0
    python3 - "$REPO_ROOT/scripts" "$results_jsonl" "$chk_name" "$chk_pkg" "$chk_target" "$chk_path" "$rc" "$tmp_out" <<'PY' || parse_ok=1
import json, sys
scripts_dir, out_jsonl, name, pkg, target, exact_path, rc_s, tmp_out = sys.argv[1:]
sys.path.insert(0, scripts_dir)
import analyze_aof_redesign_d as aard
with open(tmp_out, encoding="utf-8", errors="replace") as f:
    text = f.read()
counts = aard.parse_cargo_test_results(text)
rc = int(rc_s)
ok = (rc == 0) and (counts["passed"] >= 1) and (counts["failed"] == 0)
rec = {
    "name": name,
    "package": pkg,
    "target": target,
    "exact_path": exact_path,
    "passed": counts["passed"],
    "failed": counts["failed"],
    "ignored": counts["ignored"],
    "exit_code": rc,
    "ok": ok,
}
with open(out_jsonl, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
sys.exit(0 if ok else 1)
PY
    rm -f "$tmp_out"
    if [[ "$parse_ok" -ne 0 ]]; then
      all_ok=0
      echo "[sigkill-gate] FAILED check ${chk_name} (${chk_path}, rc=${rc}; requires rc==0, passed>=1, failed==0)" >&2
    fi
  done

  rm -rf "$target_dir"
  git worktree remove --force "$wt"

  python3 - "$gate_json" "$REDESIGN_D_SHA" "$all_ok" "$results_jsonl" <<'PY'
import json, sys
out_path, commit_sha, all_ok_s, results_jsonl = sys.argv[1:]
checks = []
with open(results_jsonl, encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if line:
            checks.append(json.loads(line))
payload = {
    "passed": (
        (all_ok_s == "1")
        and bool(checks)
        and all(
            c.get("ok") is True
            and c.get("exit_code") == 0
            and int(c.get("passed", 0)) >= 1
            and int(c.get("failed", 1)) == 0
            for c in checks
        )
    ),
    "commit": commit_sha,
    "checks": checks,
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)
    f.write("\n")
PY

  if [[ "$all_ok" -ne 1 ]]; then
    ABORT_REASON="pre-timing SIGKILL correctness gate failed on ${REDESIGN_D_SHA}; see ${gate_log}"
    echo "ERROR: ${ABORT_REASON}" >&2
    exit 1
  fi
}

run_sigkill_correctness_gate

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
build_bin "redesign_d" "$REDESIGN_D_SHA" "expanse-kv" "$ART_DIR/bins/expanse_redesign_d"

SHA_CLIENT_BIN="$(sha256sum "$BIN_BENCH" | awk '{print $1}')"
SHA_MAIN_BIN="$(sha256sum "$ART_DIR/bins/expanse_main" | awk '{print $1}')"
SHA_REDESIGN_D_BIN="$(sha256sum "$ART_DIR/bins/expanse_redesign_d" | awk '{print $1}')"

if [[ "$SHA_MAIN_BIN" == "$SHA_REDESIGN_D_BIN" ]]; then
  ABORT_REASON="redesign_d binary SHA-256 equals main binary SHA-256 (${SHA_MAIN_BIN})"
  echo "ERROR: ${ABORT_REASON}" >&2
  exit 1
fi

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
  if ! command -v taskset >/dev/null 2>&1; then
    echo "ERROR: taskset not found on PATH; refusing unpinned execution" >&2
    exit 1
  fi
  exec taskset -c "$cpus" "$@"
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
  python3 - "$ART_DIR/logs/host_snapshots.jsonl" "$label" "$load_now" "$free_now" \
    "$freq_khz" "$gov" "$MIN_FREE_GIB" "$ignore_pids" "$top_tmp" "$top_rc" "$client_alive" <<'PY' || py_rc=$?
import json, os, sys, time
(
    out_path, label, load_s, free_s, freq_s, gov, min_free_s,
    ignore_pids_s, top_tmp, top_rc_s, client_alive_s,
) = sys.argv[1:]
top_rc = int(top_rc_s)
raw_top = ""
if os.path.isfile(top_tmp):
    with open(top_tmp, encoding="utf-8", errors="replace") as tf:
        raw_top = tf.read()
    os.unlink(top_tmp)

ignore = {int(p) for p in ignore_pids_s.split(",") if p.strip().isdigit()}
ignore.add(os.getpid())
ignore.add(os.getppid())

reasons = []
free_gib = int(free_s)
if free_gib < int(min_free_s):
    reasons.append(f"free_gib={free_gib}<{min_free_s}")

max_foreign_cpu = None
max_foreign_cmd = None
if top_rc != 0:
    reasons.append(f"top_unavailable(rc={top_rc})")
else:
    sections = []
    cur = []
    for line in raw_top.splitlines():
        if line.lstrip().startswith("PID ") and "%CPU" in line:
            if cur:
                sections.append(cur)
            cur = [line]
        elif cur:
            cur.append(line)
    if cur:
        sections.append(cur)
    if len(sections) < 2:
        reasons.append(f"top_unavailable(sections={len(sections)})")
    else:
        hdr = sections[-1][0].split()
        try:
            pid_i = hdr.index("PID")
            cpu_i = hdr.index("%CPU")
            cmd_i = hdr.index("COMMAND")
        except ValueError:
            reasons.append("top_unavailable(missing_headers)")
            pid_i = cpu_i = cmd_i = -1
        if pid_i >= 0:
            rows = 0
            parse_err = False
            max_cpu = 0.0
            max_cmd = ""
            for row in sections[-1][1:]:
                parts = row.split(None, cmd_i)
                if len(parts) <= max(pid_i, cpu_i, cmd_i):
                    continue
                try:
                    pid = int(parts[pid_i])
                    cpu = float(parts[cpu_i])
                except ValueError:
                    parse_err = True
                    break
                rows += 1
                if pid in ignore:
                    continue
                if cpu > max_cpu:
                    max_cpu = cpu
                    max_cmd = parts[cmd_i].strip()
            if parse_err or rows == 0:
                reasons.append("top_unavailable(parse_error_or_empty)")
            else:
                max_foreign_cpu = max_cpu
                max_foreign_cmd = max_cmd
                if max_cpu > 50.0:
                    reasons.append(f"foreign_cpu={max_cpu:.1f}%({max_cmd})")

clean = len(reasons) == 0
rec = {
    "ts": time.time(),
    "label": label,
    "loadavg_1m": float(load_s),
    "free_gib": free_gib,
    "cpu0_freq_khz": int(freq_s) if freq_s.isdigit() else 0,
    "cpu0_governor": gov,
    "max_foreign_cpu_pct": max_foreign_cpu,
    "max_foreign_cmd": max_foreign_cmd,
    "clean": clean,
    "reasons": reasons,
}
if client_alive_s in ("true", "false"):
    rec["client_alive"] = (client_alive_s == "true")
with open(out_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(rec) + "\n")
sys.exit(0 if clean else 1)
PY
  return "$py_rc"
}

stop_server() {
  if [[ -n "$SERVER_PID" ]]; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 40); do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.05
    done
    kill -KILL "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=""
  fi
}

PORT=16399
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
  mkdir -p "$out_dir" || return 2
  rm -f "$aof_path" || return 2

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
  aof_bytes="$(stat -c %s "$aof_path")" || return 2
  rm -f "$aof_path" || return 2
  if [[ "$aof_bytes" -le 0 ]]; then
    ABORT_REASON="AOF file empty after run: $aof_path"
    echo "ERROR: ${ABORT_REASON}" >&2
    return 2
  fi

  return "$dirty"
}

# Cell-major loop nesting: block -> cell -> 3 arms (per aof_redesign_d_prereg.md §2.3).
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
    for arm in main main_null redesign_d; do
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
  "$CLIENT_SHA" "$MAIN_SHA" "$REDESIGN_D_SHA" \
  "$SHA_CLIENT_BIN" "$SHA_MAIN_BIN" "$SHA_REDESIGN_D_BIN" \
  "$BLOCKS" "$REPS_PER_BLOCK" "$SEED_BASE" "$MID_DELAY_S" "$N_KEYS" "$EVICT_MAXMEMORY" \
  "$OPS_RW_P16" "$OPS_RW_P1" "$OPS_RW_MIX16" "$OPS_EVICT_P16" \
  "$SERVER_CPUS" "$CLIENT_CPUS" "$DISCARDS" "$MAX_DISCARDS" "$MIN_FREE_GIB" <<'PY'
import json, os, re, sys
(
    out_path, snap_path,
    cpu_model, nproc_s, kernel_rel, volume_info,
    client_sha, main_sha, redesign_sha,
    sha_client_bin, sha_main_bin, sha_redesign_bin,
    blocks_s, reps_s, seed_base_s, mid_delay_s, n_keys_s, evict_mm_s,
    ops_rw_p16_s, ops_rw_p1_s, ops_rw_mix16_s, ops_evict_p16_s,
    server_cpus, client_cpus, discards_s, max_discards_s, min_free_gib_s,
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

lbl_re = re.compile(r"^([a-z_]+)_b(\d+)_([a-z0-9_]+)_(pre|mid|post)$")
attempts = {}
for s in snaps:
    lbl = s.get("label")
    ts = s.get("ts")
    if not isinstance(lbl, str) or not isinstance(ts, (int, float)):
        continue
    m = lbl_re.match(lbl)
    if not m:
        continue
    run_id = f"{m.group(1)}_b{m.group(2)}_{m.group(3)}"
    phase = m.group(4)
    if phase == "pre":
        attempts[run_id] = {"pre": float(ts)}
    elif phase == "mid":
        e = attempts.setdefault(run_id, {})
        e["mid"] = float(ts)
        e["client_alive"] = s.get("client_alive")
    else:
        attempts.setdefault(run_id, {})[phase] = float(ts)

mid_snapshots_meta = {}
for run_id, e in sorted(attempts.items()):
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
        "redesign_d": redesign_sha,
    },
    "binary_sha256": {
        "client": sha_client_bin,
        "main": sha_main_bin,
        "main_null": sha_main_bin,
        "redesign_d": sha_redesign_bin,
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
        "max_discards": int(max_discards_s),
        "min_free_gib": int(min_free_gib_s),
    },
    "discards": int(discards_s),
    "max_discards": int(max_discards_s),
    "min_free_gib": int(min_free_gib_s),
    "host_snapshots_summary": snap_summary,
    "mid_snapshots": mid_snapshots_meta,
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(meta, f, indent=2)
    f.write("\n")
PY

echo "[campaign] Running fail-loud analyzer scripts/analyze_aof_redesign_d.py..."
rm -f "${OUT_PREFIX}.json" "${OUT_PREFIX}.md"
ANALYZER_RC=0
python3 "$REPO_ROOT/scripts/analyze_aof_redesign_d.py" \
  --raw-dir "$ART_DIR/raw" \
  --blocks "$BLOCKS" \
  --reps-per-block "$REPS_PER_BLOCK" \
  --meta-json "$ART_DIR/campaign_meta.json" \
  --snapshots-jsonl "$ART_DIR/logs/host_snapshots.jsonl" \
  --sigkill-json "$ART_DIR/sigkill_gate.json" \
  --out-json "${OUT_PREFIX}.json" || ANALYZER_RC=$?
if [[ -s "${OUT_PREFIX}.json" ]]; then
  REPORT_WRITTEN=1
fi
exit "$ANALYZER_RC"
