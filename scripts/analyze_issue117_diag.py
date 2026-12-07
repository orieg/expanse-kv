#!/usr/bin/env python3
"""Fail-loud analyzer for #117 post-Redesign-D per-batch eviction telemetry.

Reads NDJSON batch telemetry files emitted by `--features diag-batch-telemetry`
(one JSON object per line), validates host-snapshot cleanliness (AGENTS.md §8.11),
computes Wilson 95% confidence intervals for p99-tail vs all-batch shares, and
classifies H2a (slow-path stalls), H2b (concurrent eviction + skipped ticket
amplification), and H3-on-new-code (buf_mutex + io_mutex wait share on
evict_nopressure_p16_everysec).

No pass/fail merge gate: purely diagnostic. Fails loud (exit 1, status=UNRUN)
on missing/empty/malformed NDJSON, insufficient batch count, or dirty host
snapshots (AGENTS.md §8.1).
"""

from __future__ import annotations

import argparse
import json
import math
import pathlib
import sys
from typing import Any

Z_95 = 1.959963984540054  # scipy.stats.norm.ppf(0.975)

EVICT_CELLS = (
    "evict_p16_no",
    "evict_p16_everysec",
    "evict_p1_no",
    "evict_p1_everysec",
)
NOPRESSURE_CELL = "evict_nopressure_p16_everysec"
ALL_CELLS = (NOPRESSURE_CELL,) + EVICT_CELLS

REQUIRED_BATCH_FIELDS = (
    "start_ns",
    "end_ns",
    "duration_ns",
    "cmds",
    "slow_path_hits",
    "tx_gate_read_wait_ns",
    "tx_gate_write_wait_ns",
    "buf_mutex_wait_ns",
    "io_mutex_wait_ns",
    "skipped_aof_tickets",
    "evict_concurrent_steps",
)


def wilson_ci95(k: int, n: int, z: float = Z_95) -> dict[str, Any]:
    """Wilson score 95% confidence interval for binomial proportion k / n."""
    if n <= 0 or k < 0 or k > n:
        raise ValueError(f"invalid binomial counts: k={k}, n={n}")
    p = k / n
    z2 = z * z
    denom = 1.0 + z2 / n
    center = (p + z2 / (2.0 * n)) / denom
    half = (z / denom) * math.sqrt((p * (1.0 - p) + z2 / (4.0 * n)) / n)
    lo = 0.0 if k == 0 else max(0.0, center - half)
    hi = 1.0 if k == n else min(1.0, center + half)
    return {"k": k, "n": n, "point": p, "ci95": [lo, hi]}


def median(vals: list[float]) -> float:
    if not vals:
        raise ValueError("median of empty list")
    s = sorted(vals)
    m = len(s)
    mid = m // 2
    if m % 2 == 1:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


def load_ndjson_batches(path: pathlib.Path, min_batches: int) -> list[dict[str, int]]:
    if not path.is_file():
        raise ValueError(f"missing telemetry file: {path}")
    records: list[dict[str, int]] = []
    with path.open("r", encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, start=1):
            line = raw.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{lineno}: malformed JSON: {exc}") from exc
            if not isinstance(obj, dict):
                raise ValueError(f"{path}:{lineno}: expected JSON object")
            rec: dict[str, int] = {}
            for field in REQUIRED_BATCH_FIELDS:
                if field not in obj:
                    raise ValueError(f"{path}:{lineno}: missing field '{field}'")
                val = obj[field]
                if not isinstance(val, int) or isinstance(val, bool) or val < 0:
                    raise ValueError(
                        f"{path}:{lineno}: field '{field}' must be non-negative int, got {val!r}"
                    )
                rec[field] = val
            if rec["end_ns"] < rec["start_ns"]:
                raise ValueError(
                    f"{path}:{lineno}: end_ns ({rec['end_ns']}) < start_ns ({rec['start_ns']})"
                )
            records.append(rec)
    if len(records) < min_batches:
        raise ValueError(
            f"{path}: only {len(records)} batches recorded (minimum required: {min_batches})"
        )
    return records


def summarize_batches(records: list[dict[str, int]]) -> dict[str, Any]:
    n_all = len(records)
    sorted_recs = sorted(records, key=lambda r: r["duration_ns"])
    n_p99 = max(1, math.ceil(0.01 * n_all))
    p99_tail = sorted_recs[-n_p99:]
    p99_threshold_ns = p99_tail[0]["duration_ns"]
    p50_ns = sorted_recs[n_all // 2]["duration_ns"]

    def share_stats(subset: list[dict[str, int]], pred_key: str) -> dict[str, Any]:
        k = sum(1 for r in subset if r[pred_key] > 0)
        return wilson_ci95(k, len(subset))

    def wait_shares(subset: list[dict[str, int]]) -> dict[str, dict[str, float]]:
        out: dict[str, dict[str, float]] = {}
        for key in (
            "tx_gate_write_wait_ns",
            "tx_gate_read_wait_ns",
            "buf_mutex_wait_ns",
            "io_mutex_wait_ns",
        ):
            ratios = [
                (r[key] / r["duration_ns"]) if r["duration_ns"] > 0 else 0.0
                for r in subset
            ]
            out[key] = {
                "mean_share": sum(ratios) / len(ratios),
                "median_share": median(ratios),
            }
        return out

    p99_slow = share_stats(p99_tail, "slow_path_hits")
    all_slow = share_stats(sorted_recs, "slow_path_hits")
    p99_conc = share_stats(p99_tail, "evict_concurrent_steps")
    all_conc = share_stats(sorted_recs, "evict_concurrent_steps")
    p99_skip = share_stats(p99_tail, "skipped_aof_tickets")
    all_skip = share_stats(sorted_recs, "skipped_aof_tickets")

    p99_waits = wait_shares(p99_tail)
    all_waits = wait_shares(sorted_recs)

    # H2a classification
    tx_w_med = p99_waits["tx_gate_write_wait_ns"]["median_share"]
    if p99_slow["ci95"][1] < 0.05 and tx_w_med < 0.05:
        h2a_verdict = "FALSIFIED"
    elif (
        p99_slow["ci95"][0] > all_slow["ci95"][1]
        and p99_slow["ci95"][0] >= 0.10
    ):
        h2a_verdict = "CONSISTENT_WITH_H2A"
    else:
        h2a_verdict = "INCONCLUSIVE"

    # H2b classification
    if p99_conc["ci95"][0] >= 0.50 and p99_skip["ci95"][0] >= 0.50:
        h2b_verdict = "CONSISTENT_WITH_H2B"
    elif p99_conc["ci95"][1] < 0.10 or p99_skip["ci95"][1] < 0.10:
        h2b_verdict = "FALSIFIED"
    else:
        h2b_verdict = "INCONCLUSIVE"

    return {
        "n_batches": n_all,
        "n_p99": n_p99,
        "p50_duration_ns": p50_ns,
        "p99_threshold_ns": p99_threshold_ns,
        "p99_slow_path_share": p99_slow,
        "all_slow_path_share": all_slow,
        "p99_concurrent_evict_share": p99_conc,
        "all_concurrent_evict_share": all_conc,
        "p99_skipped_ticket_share": p99_skip,
        "all_skipped_ticket_share": all_skip,
        "p99_wait_shares": p99_waits,
        "all_wait_shares": all_waits,
        "h2a_verdict": h2a_verdict,
        "h2b_verdict": h2b_verdict,
    }


def classify_h3_new(
    nopressure_summary: dict[str, Any],
    timed_ratio_point: float | None,
    timed_ratio_ci95: list[float] | None,
) -> dict[str, Any]:
    buf_mean = nopressure_summary["all_wait_shares"]["buf_mutex_wait_ns"]["mean_share"]
    io_mean = nopressure_summary["all_wait_shares"]["io_mutex_wait_ns"]["mean_share"]
    combined_wait_share = buf_mean + io_mean
    if timed_ratio_point is None or timed_ratio_ci95 is None:
        return {
            "verdict": "UNTIMED_WAIT_SHARE_ONLY",
            "combined_mutex_wait_share": combined_wait_share,
        }
    if not (
        math.isfinite(timed_ratio_point)
        and timed_ratio_point > 0.0
        and len(timed_ratio_ci95) == 2
        and all(math.isfinite(x) for x in timed_ratio_ci95)
    ):
        raise ValueError(
            f"non-finite timed ratio: point={timed_ratio_point}, ci95={timed_ratio_ci95}"
        )
    if timed_ratio_ci95[0] >= 0.96:
        verdict = "NO_SLOWDOWN_POST_REDESIGN_D"
        threshold = 0.0
    else:
        slowdown_frac = max(0.0, (1.0 / timed_ratio_point) - 1.0)
        threshold = 0.25 * slowdown_frac
        verdict = (
            "CONSISTENT_WITH_H3_NEW"
            if combined_wait_share >= threshold
            else "FALSIFIED"
        )
    return {
        "verdict": verdict,
        "timed_ratio_point": timed_ratio_point,
        "timed_ratio_ci95": timed_ratio_ci95,
        "combined_mutex_wait_share": combined_wait_share,
        "threshold_25pct_of_slowdown": threshold,
    }


def check_host_snapshots(path: pathlib.Path, max_foreign_cpu_pct: float, min_free_gib: float) -> dict[str, Any]:
    if not path.is_file():
        raise ValueError(f"missing host snapshots file: {path}")
    count = 0
    dirty = 0
    violations: list[str] = []
    with path.open("r", encoding="utf-8") as fh:
        for lineno, raw in enumerate(fh, start=1):
            line = raw.strip()
            if not line:
                continue
            try:
                snap = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{lineno}: malformed snapshot JSON: {exc}") from exc
            count += 1
            f_cpu = snap.get("max_foreign_cpu_pct")
            free_gib = snap.get("free_gib")
            is_dirty = False
            if isinstance(f_cpu, (int, float)) and f_cpu > max_foreign_cpu_pct:
                is_dirty = True
                violations.append(f"line {lineno}: max_foreign_cpu_pct={f_cpu} > {max_foreign_cpu_pct}")
            if isinstance(free_gib, (int, float)) and free_gib < min_free_gib:
                is_dirty = True
                violations.append(f"line {lineno}: free_gib={free_gib} < {min_free_gib}")
            if snap.get("dirty") is True:
                is_dirty = True
                violations.append(f"line {lineno}: snapshot marked dirty")
            if is_dirty:
                dirty += 1
    if count == 0:
        raise ValueError(f"empty host snapshots file: {path}")
    return {
        "ok": dirty == 0,
        "count": count,
        "dirty_count": dirty,
        "violations": violations,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Analyze #117 per-batch telemetry NDJSON.")
    parser.add_argument("--telemetry-dir", required=True, type=pathlib.Path)
    parser.add_argument("--snapshots-jsonl", required=True, type=pathlib.Path)
    parser.add_argument("--out-json", required=True, type=pathlib.Path)
    parser.add_argument("--min-batches", type=int, default=1000)
    parser.add_argument("--max-foreign-cpu-pct", type=float, default=50.0)
    parser.add_argument("--min-free-gib", type=float, default=20.0)
    parser.add_argument("--nopressure-ratio-point", type=float, default=None)
    parser.add_argument("--nopressure-ratio-lo", type=float, default=None)
    parser.add_argument("--nopressure-ratio-hi", type=float, default=None)
    parser.add_argument("--scratch", action="store_true")
    args = parser.parse_args(argv)

    result: dict[str, Any] = {
        "status": "UNRUN",
        "errors": [],
        "host_snapshots": None,
        "cells": {},
        "h3_new": None,
    }

    try:
        snaps = check_host_snapshots(
            args.snapshots_jsonl, args.max_foreign_cpu_pct, args.min_free_gib
        )
        result["host_snapshots"] = snaps
        if not snaps["ok"]:
            result["errors"].append(
                f"dirty host snapshots detected ({snaps['dirty_count']}/{snaps['count']})"
            )

        for cell in ALL_CELLS:
            ndjson_path = args.telemetry_dir / f"{cell}.ndjson"
            recs = load_ndjson_batches(ndjson_path, args.min_batches)
            result["cells"][cell] = summarize_batches(recs)

        timed_ci = None
        if args.nopressure_ratio_lo is not None and args.nopressure_ratio_hi is not None:
            timed_ci = [args.nopressure_ratio_lo, args.nopressure_ratio_hi]
        result["h3_new"] = classify_h3_new(
            result["cells"][NOPRESSURE_CELL],
            args.nopressure_ratio_point,
            timed_ci,
        )

        if not result["errors"]:
            result["status"] = "SCRATCH" if args.scratch else "COMPLETE"
    except Exception as exc:
        result["errors"].append(str(exc))
        result["status"] = "UNRUN"

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")

    if result["status"] == "UNRUN":
        print(f"[analyze_issue117_diag] status=UNRUN errors={result['errors']}", file=sys.stderr)
        return 1
    print(f"[analyze_issue117_diag] status={result['status']} cells={len(result['cells'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
