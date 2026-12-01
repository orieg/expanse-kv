#!/usr/bin/env python3
"""Fail-loud Campaign D (#117) PR #105 residual-cost diagnostic analyzer.

Validates strace summaries and DIAG_117_SUMMARY counter artifacts produced by
scripts/diag_pr105_residual.sh, evaluates automated falsifiers H1-H3 per
results/phase4/pr105_residual_diag_prereg.md, marks H4 as MANUAL_PERF_DIFF,
and exits non-zero on any missing/unparsed artifact (AGENTS.md §8.1).
"""

from __future__ import annotations

import argparse
import json
import os
from typing import Any

PROF_CELLS: tuple[str, ...] = (
    "evict_nopressure_p16_everysec",
    "evict_p1_everysec",
)
EVICT_CELLS: tuple[str, ...] = (
    "evict_p1_everysec",
    "evict_p1_no",
    "evict_p16_everysec",
    "evict_p16_no",
)
ALL_CTR_CELLS: tuple[str, ...] = ("evict_nopressure_p16_everysec",) + EVICT_CELLS
H3_WAIT_SHARE_THRESHOLD: float = 0.0284  # 25% of measured +11.36% wall-time slowdown


def evaluate_h1(slow_path_total: int) -> str:
    """Zero-count falsifier for H1 (tx_gate.write() slow-path fallback).

    Magnitude attribution is UNTESTABLE by aggregate counters alone.
    """
    if slow_path_total < 0:
        raise ValueError(f"slow_path_total must be >= 0 (got {slow_path_total})")
    return "FALSIFIED" if slow_path_total == 0 else "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY"


def evaluate_h2(cas_retries_total: int) -> str:
    """Zero-count falsifier for H2 (evict_concurrent_step CAS retry churn).

    Magnitude attribution is UNTESTABLE by aggregate counters alone.
    """
    if cas_retries_total < 0:
        raise ValueError(f"cas_retries_total must be >= 0 (got {cas_retries_total})")
    return "FALSIFIED" if cas_retries_total == 0 else "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY"


def evaluate_h3(
    parent_wait_ns: int,
    p105_wait_ns: int,
    parent_elapsed_ns: int,
    server_worker_threads: int,
    threshold: float = H3_WAIT_SHARE_THRESHOLD,
) -> tuple[str, float]:
    """Evaluate H3 (aof_mutex + aof_cond wait contention) on evict_nopressure_p16_everysec.

    Denominator is total_worker_wall_ns = parent_elapsed_ns * server_worker_threads.
    """
    if parent_wait_ns < 0 or p105_wait_ns < 0:
        raise ValueError("wait_ns must be >= 0")
    if parent_elapsed_ns <= 0:
        raise ValueError(f"parent_elapsed_ns must be > 0 (got {parent_elapsed_ns})")
    if server_worker_threads <= 0:
        raise ValueError(
            f"server_worker_threads must be > 0 (got {server_worker_threads})"
        )
    total_worker_wall_ns = parent_elapsed_ns * server_worker_threads
    share = (p105_wait_ns - parent_wait_ns) / total_worker_wall_ns
    verdict = "FALSIFIED" if share < threshold else "CONSISTENT_WITH_H3"
    return verdict, share


def validate_strace_summary(path: str) -> dict[str, Any]:
    """Validate that a strace -f -c summary file exists and contains a parsed table."""
    if not os.path.isfile(path):
        raise FileNotFoundError(f"missing strace summary: {path}")
    with open(path, encoding="utf-8", errors="replace") as f:
        lines = [line.strip() for line in f if line.strip()]
    if not lines:
        raise ValueError(f"empty strace summary: {path}")
    has_header = any("% time" in line and "syscall" in line for line in lines)
    has_total = any(line.endswith("total") or " total" in line for line in lines)
    if not (has_header and has_total):
        raise ValueError(f"malformed strace summary (missing header/total): {path}")
    return {"path": os.path.basename(path), "line_count": len(lines), "valid": True}


def parse_diag_summary(log_path: str) -> dict[str, Any]:
    """Extract the last DIAG_117_SUMMARY={...} JSON object from a server log."""
    if not os.path.isfile(log_path):
        raise FileNotFoundError(f"missing counter log: {log_path}")
    found: dict[str, Any] | None = None
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if "DIAG_117_SUMMARY=" in line:
                raw = line.split("DIAG_117_SUMMARY=", 1)[1].strip()
                parsed = json.loads(raw)
                if not isinstance(parsed, dict):
                    raise ValueError(f"DIAG_117_SUMMARY is not a JSON object: {log_path}")
                found = parsed
    if found is None:
        raise ValueError(f"missing DIAG_117_SUMMARY in {log_path}")
    return found


def analyze_diag(
    art_dir: str,
    pmu_available: bool,
    arms: dict[str, str],
    meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate all Campaign D artifacts and compute H1-H3 verdicts."""
    errors: list[str] = []
    strace_checks: dict[str, Any] = {}
    for cell in PROF_CELLS:
        for arm in ("parent", "p105"):
            key = f"{arm}_{cell}"
            path = os.path.join(art_dir, "strace", f"{key}.strace.txt")
            try:
                strace_checks[key] = validate_strace_summary(path)
            except Exception as exc:
                errors.append(str(exc))

    summaries: dict[str, dict[str, Any]] = {}
    timings: dict[str, dict[str, Any]] = {}
    for cell in ALL_CTR_CELLS:
        for arm in ("parent_ctr", "p105_ctr"):
            key = f"{arm}_{cell}"
            log_path = os.path.join(art_dir, "counters", f"srv_{key}.log")
            timing_path = os.path.join(art_dir, "counters", f"timing_{key}.json")
            try:
                summaries[key] = parse_diag_summary(log_path)
            except Exception as exc:
                errors.append(str(exc))
            try:
                with open(timing_path, encoding="utf-8") as f:
                    t_data = json.load(f)
                if int(t_data.get("elapsed_ns", 0)) <= 0 or int(
                    t_data.get("server_worker_threads", 0)
                ) <= 0:
                    raise ValueError(f"invalid timing metadata in {timing_path}")
                timings[key] = t_data
            except Exception as exc:
                errors.append(str(exc))

    dirty_count = int(
        (meta or {}).get("host_snapshots_summary", {}).get("dirty_count", 0)
    )
    if dirty_count > 0:
        errors.append(f"dirty host snapshots detected (dirty_count={dirty_count})")

    if errors:
        return {
            "status": "UNRUN",
            "errors": errors,
            "pmu_available": pmu_available,
            "arms": arms,
            "meta": meta or {},
            "strace_checks": strace_checks,
            "diag_117_summaries": summaries,
            "timings": timings,
            "verdicts": {
                "H1": "UNRUN",
                "H2": "UNRUN",
                "H3": "UNRUN",
                "H4": "UNRUN",
            },
        }

    h1_by_cell: dict[str, str] = {}
    h2_by_cell: dict[str, str] = {}
    for cell in EVICT_CELLS:
        s = summaries[f"p105_ctr_{cell}"]
        h1_by_cell[cell] = evaluate_h1(int(s["aof_eviction_slow_path_total"]))
        h2_by_cell[cell] = evaluate_h2(int(s["diag_evict_cas_retries_total"]))

    h1_overall = (
        "FALSIFIED"
        if all(v == "FALSIFIED" for v in h1_by_cell.values())
        else "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY"
    )
    h2_overall = (
        "FALSIFIED"
        if all(v == "FALSIFIED" for v in h2_by_cell.values())
        else "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY"
    )

    np_parent = summaries["parent_ctr_evict_nopressure_p16_everysec"]
    np_p105 = summaries["p105_ctr_evict_nopressure_p16_everysec"]
    np_timing = timings["parent_ctr_evict_nopressure_p16_everysec"]
    parent_wait = int(np_parent["diag_aof_mutex_wait_ns"]) + int(
        np_parent["diag_aof_cond_wait_ns"]
    )
    p105_wait = int(np_p105["diag_aof_mutex_wait_ns"]) + int(
        np_p105["diag_aof_cond_wait_ns"]
    )
    h3_verdict, h3_share = evaluate_h3(
        parent_wait_ns=parent_wait,
        p105_wait_ns=p105_wait,
        parent_elapsed_ns=int(np_timing["elapsed_ns"]),
        server_worker_threads=int(np_timing["server_worker_threads"]),
    )

    return {
        "status": "COMPLETE",
        "errors": [],
        "pmu_available": pmu_available,
        "arms": arms,
        "meta": meta or {},
        "strace_checks": strace_checks,
        "diag_117_summaries": summaries,
        "timings": timings,
        "verdicts": {
            "H1": {"overall": h1_overall, "by_cell": h1_by_cell},
            "H2": {"overall": h2_overall, "by_cell": h2_by_cell},
            "H3": {
                "verdict": h3_verdict,
                "wait_delta_share_of_worker_wall": h3_share,
                "threshold": H3_WAIT_SHARE_THRESHOLD,
            },
            "H4": {
                "verdict": "MANUAL_PERF_DIFF",
                "note": "Compare perf/diff_parent_vs_p105_*.txt against perf/diff_p105_null_*.txt",
            },
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze Campaign D (#117) artifacts.")
    parser.add_argument("--art-dir", required=True)
    parser.add_argument("--out-json", required=True)
    parser.add_argument("--pmu-available", choices=("true", "false"), required=True)
    parser.add_argument("--meta-json", default="")
    args = parser.parse_args()

    meta: dict[str, Any] = {}
    if args.meta_json and os.path.isfile(args.meta_json):
        with open(args.meta_json, encoding="utf-8") as f:
            meta = json.load(f)
    arms = meta.get("arms", {})

    report = analyze_diag(
        art_dir=args.art_dir,
        pmu_available=(args.pmu_available == "true"),
        arms=arms,
        meta=meta,
    )
    os.makedirs(os.path.dirname(os.path.abspath(args.out_json)), exist_ok=True)
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")

    print(
        f"[analyze_pr105_diag] status={report['status']} "
        f"H1={report['verdicts']['H1']} H2={report['verdicts']['H2']} "
        f"H3={report['verdicts']['H3']} H4={report['verdicts']['H4']}"
    )
    return 0 if report["status"] == "COMPLETE" else 1


if __name__ == "__main__":
    raise SystemExit(main())
