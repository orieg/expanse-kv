#!/usr/bin/env python3
"""Fail-loud Campaign A (#84) AOF page-cache ablation analyzer.

Reads raw per-block JSON artifacts produced by scripts/bench_aof_ablation.sh,
validates completeness, error_replies == 0, checksum parity (on comparable
cells), and per-cell main_null equivalence [0.96, 1.04], then evaluates the
exact decision truth table via scripts/prereg_bounds.py::decide_aof_ablation.

Exits non-zero on any UNRUN, INVALID_NULL, missing file, parse error,
error_replies > 0, or checksum mismatch (AGENTS.md §8.1, §8.9).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prereg_bounds as pb

ARMS: tuple[str, ...] = ("main", "main_null", "arm_a", "arm_b", "arm_c")
CELLS: tuple[str, ...] = (
    "rw50_p16_everysec",
    "rw50_p16_no",
    "rw50_p1_everysec",
    "rw50_p1_no",
    "rw50_mix16_p16_everysec",
    "evict_p16_everysec",
)
NON_COMPARABLE_CHECKSUM_CELLS: frozenset[str] = frozenset({"rw50_mix16_p16_everysec"})
NULL_HALF_BAND: float = 0.04


def _load_block_json(raw_dir: str, arm: str, block: int, cell: str) -> dict[str, Any]:
    path = os.path.join(raw_dir, arm, f"block_{block}", f"{cell}.json")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"missing artifact: {path}")
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"artifact is not a JSON object: {path}")
    return data


def _extract_qps_and_validate(data: dict[str, Any], label: str) -> tuple[float, float, int]:
    err = int(data.get("error_replies", -1))
    if err != 0:
        raise ValueError(f"{label}: non-zero error_replies={err}")
    reps = data.get("replicates_qps")
    if not isinstance(reps, list) or not reps:
        raise ValueError(f"{label}: missing/empty replicates_qps")
    qps_mean = sum(float(x) for x in reps) / len(reps)
    if qps_mean <= 0.0:
        raise ValueError(f"{label}: non-positive qps_mean={qps_mean}")
    p99 = float(data.get("batch_p99_us_mean", 0.0))
    checksum = int(data.get("checksum", -1))
    return qps_mean, p99, checksum


def analyze_campaign(
    raw_dir: str,
    blocks: int = 4,
    null_half_band: float = NULL_HALF_BAND,
) -> dict[str, Any]:
    """Analyze a completed (or partial) Campaign A raw directory.

    Returns a structured report dict. Never raises on missing/bad cell data;
    instead records cell status='UNRUN' and short-circuits Case 0 -> UNRUN so
    callers can write the report before exiting non-zero.
    """
    cells_out: dict[str, Any] = {}
    invalid_null_count = 0
    any_unrun = False

    for cell in CELLS:
        cell_errors: list[str] = []
        block_qps: dict[str, list[float]] = {a: [] for a in ARMS}
        block_p99: dict[str, list[float]] = {a: [] for a in ARMS}
        checksum_status = (
            "NOT_COMPARABLE"
            if cell in NON_COMPARABLE_CHECKSUM_CELLS
            else "EXACT_MATCH"
        )

        for b in range(blocks):
            block_checksums: list[int] = []
            for arm in ARMS:
                try:
                    data = _load_block_json(raw_dir, arm, b, cell)
                    qps, p99, cksum = _extract_qps_and_validate(
                        data, f"{arm}/block_{b}/{cell}"
                    )
                    block_qps[arm].append(qps)
                    block_p99[arm].append(p99)
                    if cell not in NON_COMPARABLE_CHECKSUM_CELLS:
                        if cksum <= 0:
                            raise ValueError(
                                f"{arm}/block_{b}/{cell}: non-positive checksum={cksum}"
                            )
                        block_checksums.append(cksum)
                except Exception as exc:
                    cell_errors.append(str(exc))
            if (
                cell not in NON_COMPARABLE_CHECKSUM_CELLS
                and len(block_checksums) == len(ARMS)
                and len(set(block_checksums)) != 1
            ):
                checksum_status = "MISMATCH"
                cell_errors.append(
                    f"block_{b}/{cell}: checksum mismatch {block_checksums}"
                )

        if cell_errors:
            any_unrun = True
            cells_out[cell] = {
                "status": "UNRUN",
                "errors": cell_errors,
                "checksum_status": checksum_status,
            }
            continue

        ratios: dict[str, list[float]] = {}
        stats: dict[str, dict[str, Any]] = {}
        for arm in ("main_null", "arm_a", "arm_b", "arm_c"):
            r = [block_qps[arm][b] / block_qps["main"][b] for b in range(blocks)]
            ratios[arm] = r
            m, lo, hi, sd = pb.block_t_ci95(r)
            stats[f"{arm}_over_main"] = {
                "point": m,
                "ci95": [lo, hi],
                "sd": sd,
                "block_ratios": r,
            }

        dm, dlo, dhi, dsd = pb.paired_diff_ci95(ratios["arm_a"], ratios["arm_c"])
        stats["arm_a_minus_arm_c"] = {
            "point": dm,
            "ci95": [dlo, dhi],
            "sd": dsd,
            "block_diffs": [a - c for a, c in zip(ratios["arm_a"], ratios["arm_c"])],
        }

        null_lo, null_hi = stats["main_null_over_main"]["ci95"]
        cell_health = pb.check_null_equivalence(null_lo, null_hi, null_half_band)
        if cell_health == "INVALID_NULL":
            invalid_null_count += 1

        cells_out[cell] = {
            "status": cell_health,
            "errors": [],
            "checksum_status": checksum_status,
            "qps_mean": {a: sum(block_qps[a]) / blocks for a in ARMS},
            "p99_us_mean": {a: sum(block_p99[a]) / blocks for a in ARMS},
            "stats": stats,
        }

    rw_cell = cells_out["rw50_p16_everysec"]
    mix_cell = cells_out["rw50_mix16_p16_everysec"]
    rw_health: pb.CellHealth = rw_cell["status"]
    mix_health: pb.CellHealth = mix_cell["status"]

    predicates: dict[str, pb.PredicateState] = {
        "c_rw": "F",
        "c_mix": "F",
        "a_rw": "F",
        "a_mix": "F",
        "d_rw": "F",
        "d_mix": "F",
    }
    if rw_health != "UNRUN" and mix_health != "UNRUN":
        predicates["c_rw"] = pb.classify_lower_bound(
            *rw_cell["stats"]["arm_c_over_main"]["ci95"], 0.90
        )
        predicates["c_mix"] = pb.classify_lower_bound(
            *mix_cell["stats"]["arm_c_over_main"]["ci95"], 0.85
        )
        predicates["a_rw"] = pb.classify_lower_bound(
            *rw_cell["stats"]["arm_a_over_main"]["ci95"], 0.90
        )
        predicates["a_mix"] = pb.classify_lower_bound(
            *mix_cell["stats"]["arm_a_over_main"]["ci95"], 0.85
        )
        predicates["d_rw"] = pb.classify_lower_bound(
            *rw_cell["stats"]["arm_a_minus_arm_c"]["ci95"], 0.10
        )
        predicates["d_mix"] = pb.classify_lower_bound(
            *mix_cell["stats"]["arm_a_minus_arm_c"]["ci95"], 0.10
        )

    decision = pb.decide_aof_ablation(
        rw_status=rw_health,
        mix_status=mix_health,
        invalid_null_cell_count=invalid_null_count,
        c_rw=predicates["c_rw"],
        c_mix=predicates["c_mix"],
        a_rw=predicates["a_rw"],
        a_mix=predicates["a_mix"],
        d_rw=predicates["d_rw"],
        d_mix=predicates["d_mix"],
    )

    overall_status = (
        "UNRUN"
        if (decision.outcome == "UNRUN" or any_unrun or invalid_null_count >= 2)
        else "PASS"
    )
    return {
        "status": overall_status,
        "blocks": blocks,
        "null_half_band": null_half_band,
        "invalid_null_cell_count": invalid_null_count,
        "predicates": predicates,
        "decision": {
            "case_id": decision.case_id,
            "outcome": decision.outcome,
            "reason": decision.reason,
        },
        "cells": cells_out,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze Campaign A (#84) raw artifacts.")
    parser.add_argument("--raw-dir", required=True, help="Path to raw/<arm>/block_<b>/<cell>.json")
    parser.add_argument("--blocks", type=int, default=4, help="Number of interleaved blocks")
    parser.add_argument("--out-json", required=True, help="Output JSON report path")
    args = parser.parse_args()

    report = analyze_campaign(args.raw_dir, blocks=args.blocks)
    os.makedirs(os.path.dirname(os.path.abspath(args.out_json)), exist_ok=True)
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")

    dec = report["decision"]
    print(
        f"[analyze_aof_ablation] status={report['status']} "
        f"case={dec['case_id']} outcome={dec['outcome']} ({dec['reason']})"
    )
    # Fail loud on UNRUN / INVALID_NULL (AGENTS.md §8.1, §8.9).
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
