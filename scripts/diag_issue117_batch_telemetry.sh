#!/usr/bin/env bash
# DRAFT diagnostic runner for #117 (post-Redesign-D per-batch eviction telemetry
# and timed re-anchor). Follow-up to scripts/diag_pr105_residual.sh.
#
# Pre-registration (DRAFT): results/phase4/issue117_batch_telemetry_prereg.md
# Analyzer:                 scripts/analyze_issue117_diag.py
#
# Usage:
#   scripts/diag_issue117_batch_telemetry.sh --dry-run [options]
#     --dry-run                Validate config and print plan; launch nothing
#     --server-cpus <list>     CPU list for server arm (default: 0-7)
#     --client-cpus <list>     CPU list for client driver (default: 8-15)
#     --min-free-gib <G>       Minimum free GiB required (default: 20)
#     --out-prefix <path>      Output prefix under results/quick/
#                              (default: results/quick/issue117_batch_telemetry)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRY_RUN=0
SERVER_CPUS="0-7"
CLIENT_CPUS="8-15"
MIN_FREE_GIB=20
OUT_PREFIX="results/quick/issue117_batch_telemetry"

CLIENT_SHA="8beaa165018716ca15106654d5fe3cebed58bac0"
PARENT_SHA="19321a0419079754aa5bec50a611375fdd1fbb29"
MAIN_SHA="93e22b41e45af6f5f770e426d9910fdca919ba6f"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    --server-cpus) SERVER_CPUS="$2"; shift 2 ;;
    --client-cpus) CLIENT_CPUS="$2"; shift 2 ;;
    --min-free-gib) MIN_FREE_GIB="$2"; shift 2 ;;
    --out-prefix) OUT_PREFIX="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,18p' "$0"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

# Enforce scratch isolation under results/quick/ (AGENTS.md §8.5).
case "$OUT_PREFIX" in
  results/quick/*|"$REPO_ROOT"/results/quick/*) ;;
  *)
    echo "ERROR: --out-prefix must live under results/quick/ (got: $OUT_PREFIX)" >&2
    exit 2
    ;;
esac

if [[ "$DRY_RUN" -eq 1 ]]; then
  cat <<EOF
[dry-run] #117 post-Redesign-D diagnostic plan (DRAFT — NOT LOCKED)
  client_sha:   ${CLIENT_SHA}
  parent_sha:   ${PARENT_SHA}
  main_sha:     ${MAIN_SHA}
  main_null:    ${MAIN_SHA}
  main_diag:    HEAD (--features diag-batch-telemetry)
  cells:        evict_nopressure_p16_everysec, evict_p16_no, evict_p16_everysec, evict_p1_no, evict_p1_everysec
  server_cpus:  ${SERVER_CPUS}
  client_cpus:  ${CLIENT_CPUS}
  min_free_gib: ${MIN_FREE_GIB}
  out_prefix:   ${OUT_PREFIX}
  perf_bins:    same-basename (bins/parent/expanse-kv, bins/main/expanse-kv, bins/main_null/expanse-kv)
  analyzer:     python3 scripts/analyze_issue117_diag.py
EOF
  exit 0
fi

echo "ERROR: diag_issue117_batch_telemetry.sh is in DRAFT (not locked); run with --dry-run until locked by owner approval." >&2
exit 1
