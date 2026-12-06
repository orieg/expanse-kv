#!/usr/bin/env python3
"""Fail-loud Campaign A (#84) AOF page-cache ablation analyzer.

Reads raw per-block JSON artifacts produced by scripts/bench_aof_ablation.sh,
validates completeness, replicate count, error_replies == 0, checksum parity
(on comparable cells), and per-cell main_null equivalence [0.96, 1.04], computes
primary 4-block paired t 95% CIs plus descriptive BCa 95% bootstrap CIs (2,000
resamples, seed 42), ingests provenance metadata, forces SCRATCH on non-locked
parameters, and evaluates the exact decision truth table via
scripts/prereg_bounds.py::decide_aof_ablation.

Exits non-zero on any UNRUN, INVALID_NULL, missing file, parse error,
error_replies != 0, truncated replicates, or checksum mismatch (AGENTS.md §8.1, §8.9).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import statistics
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
BCA_RESAMPLES: int = 2000
BCA_SEED: int = 42

# Locked pre-registration parameters and commit pins (results/phase4/aof_ablation_prereg.md).
LOCKED_PARAMS: dict[str, int | str] = {
    "blocks": 4,
    "reps_per_block": 5,
    "n_keys": 50000,
    "evict_maxmemory": 4194304,
    "ops_rw_p16": 7500000,
    "ops_rw_p1": 3500000,
    "ops_rw_mix16": 30000000,
    "ops_evict_p16": 900000,
    "server_cpus": "0-7",
    "client_cpus": "8-15",
}
LOCKED_ARMS: dict[str, str] = {
    "client": "8beaa165018716ca15106654d5fe3cebed58bac0",
    "main": "6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb",
    "main_null": "6ccbb2aeb6b852baee30bfeb89d12b72c4c9deeb",
    "arm_a": "8cb03b50a5fca27950d24df04f5a3d22ed4fd826",
    "arm_b": "56a0efafe26527c8d3dd295ee43740b1ef5af042",
    "arm_c": "3371adc7fdf69e0b545831e91f56043c974a883f",
}
REQUIRED_BINARY_SHA_KEYS: tuple[str, ...] = ("client", "main", "arm_a", "arm_b", "arm_c")
DISTINCT_SERVER_SHA_KEYS: tuple[str, ...] = ("main", "arm_a", "arm_b", "arm_c")


def bca_ci95(
    samples: list[float],
    resamples: int = BCA_RESAMPLES,
    seed: int = BCA_SEED,
) -> tuple[float, float]:
    """Descriptive BCa 95% bootstrap CI for the mean (Efron 1987, stdlib only)."""
    n = len(samples)
    if n < 2:
        raise ValueError(f"bca_ci95 requires >= 2 samples (got {n})")
    theta_hat = sum(samples) / n
    if all(x == samples[0] for x in samples):
        return (theta_hat, theta_hat)

    rng = random.Random(seed)
    boot = sorted(
        sum(samples[rng.randrange(n)] for _ in range(n)) / n for _ in range(resamples)
    )
    less = sum(1 for x in boot if x < theta_hat)
    equal = sum(1 for x in boot if x == theta_hat)
    prop = (less + 0.5 * equal) / resamples
    prop = min(max(prop, 1.0 / (2.0 * resamples)), 1.0 - 1.0 / (2.0 * resamples))
    nd = statistics.NormalDist()
    z0 = nd.inv_cdf(prop)

    # Jackknife acceleration a.
    total = sum(samples)
    jack = [(total - samples[i]) / (n - 1) for i in range(n)]
    jack_mean = sum(jack) / n
    num = sum((jack_mean - j) ** 3 for j in jack)
    den = sum((jack_mean - j) ** 2 for j in jack)
    acc = (num / (6.0 * (den**1.5))) if den > 0.0 else 0.0

    def _adj_quantile(z_alpha: float) -> float:
        denom = 1.0 - acc * (z0 + z_alpha)
        if denom == 0.0:
            p = 0.025 if z_alpha < 0 else 0.975
        else:
            p = nd.cdf(z0 + (z0 + z_alpha) / denom)
        p = min(max(p, 0.0), 1.0)
        idx = int(math.floor(p * (resamples - 1)))
        return boot[idx]

    z_lo = nd.inv_cdf(0.025)
    z_hi = nd.inv_cdf(0.975)
    return (_adj_quantile(z_lo), _adj_quantile(z_hi))


def _load_block_json(raw_dir: str, arm: str, block: int, cell: str) -> dict[str, Any]:
    path = os.path.join(raw_dir, arm, f"block_{block}", f"{cell}.json")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"missing artifact: {path}")
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"artifact is not a JSON object: {path}")
    return data


def _extract_reps_and_validate(
    data: dict[str, Any],
    label: str,
    expected_reps: int,
    *,
    strict: bool = False,
) -> tuple[list[float], float, float, int]:
    if "error_replies" not in data:
        raise ValueError(f"{label}: missing error_replies")
    err = int(data["error_replies"])
    if err != 0:
        raise ValueError(f"{label}: non-zero error_replies={err}")
    raw_reps = data.get("replicates_qps")
    if not isinstance(raw_reps, list) or len(raw_reps) != expected_reps:
        got = len(raw_reps) if isinstance(raw_reps, list) else "missing"
        raise ValueError(
            f"{label}: expected {expected_reps} replicates_qps (got {got})"
        )
    reps = [float(x) for x in raw_reps]
    if strict and any(not math.isfinite(x) for x in reps):
        raise ValueError(f"{label}: non-finite replicate QPS in {reps}")
    if any(x <= 0.0 for x in reps):
        raise ValueError(f"{label}: non-positive replicate QPS in {reps}")
    qps_mean = sum(reps) / len(reps)
    if strict:
        raw_p99 = data.get("batch_p99_us_mean")
        if (
            not isinstance(raw_p99, (int, float))
            or isinstance(raw_p99, bool)
            or not math.isfinite(float(raw_p99))
            or float(raw_p99) < 0.0
        ):
            raise ValueError(f"{label}: missing or invalid batch_p99_us_mean={raw_p99!r}")
        p99 = float(raw_p99)
        raw_cksum = data.get("checksum")
        if not isinstance(raw_cksum, int) or isinstance(raw_cksum, bool):
            raise ValueError(f"{label}: missing or invalid checksum={raw_cksum!r}")
        checksum = int(raw_cksum)
    else:
        p99 = float(data.get("batch_p99_us_mean", 0.0))
        checksum = int(data.get("checksum", -1))
    return reps, qps_mean, p99, checksum


def _check_non_locked_params(
    blocks: int,
    reps_per_block: int,
    meta: dict[str, Any] | None,
) -> list[str]:
    mismatches: list[str] = []
    if blocks != LOCKED_PARAMS["blocks"]:
        mismatches.append(f"blocks={blocks}!={LOCKED_PARAMS['blocks']}")
    if reps_per_block != LOCKED_PARAMS["reps_per_block"]:
        mismatches.append(
            f"reps_per_block={reps_per_block}!={LOCKED_PARAMS['reps_per_block']}"
        )
    if not isinstance(meta, dict) or not meta:
        mismatches.append("missing campaign_meta.json provenance")
        return mismatches

    params = meta.get("parameters")
    if not isinstance(params, dict):
        mismatches.append("missing meta.parameters")
    else:
        for key, locked_val in LOCKED_PARAMS.items():
            if key not in params:
                mismatches.append(f"missing parameter {key}")
            elif isinstance(locked_val, int):
                if int(params[key]) != locked_val:
                    entry = f"{key}={params[key]}!={locked_val}"
                    if entry not in mismatches:
                        mismatches.append(entry)
            elif str(params[key]) != locked_val:
                mismatches.append(f"{key}={params[key]!r}!={locked_val!r}")

    arms = meta.get("arms")
    if not isinstance(arms, dict):
        mismatches.append("missing meta.arms")
    else:
        for arm_key, expected_sha in LOCKED_ARMS.items():
            got = arms.get(arm_key)
            if got != expected_sha:
                mismatches.append(f"arm.{arm_key}={got!r}!={expected_sha!r}")

    bin_shas = meta.get("binary_sha256")
    if not isinstance(bin_shas, dict):
        mismatches.append("missing meta.binary_sha256")
    else:
        for k in REQUIRED_BINARY_SHA_KEYS:
            val = bin_shas.get(k)
            if not isinstance(val, str) or not val.strip():
                mismatches.append(f"missing binary_sha256.{k}")
        srv_digests = [bin_shas.get(k) for k in DISTINCT_SERVER_SHA_KEYS if bin_shas.get(k)]
        if len(srv_digests) == len(DISTINCT_SERVER_SHA_KEYS) and len(set(srv_digests)) != len(
            DISTINCT_SERVER_SHA_KEYS
        ):
            mismatches.append("duplicate server binary_sha256 across distinct arms")
    return mismatches


def analyze_campaign(
    raw_dir: str,
    blocks: int = 4,
    reps_per_block: int = 5,
    null_half_band: float = NULL_HALF_BAND,
    meta: dict[str, Any] | None = None,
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
        all_reps_qps: dict[str, list[float]] = {a: [] for a in ARMS}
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
                    reps, qps, p99, cksum = _extract_reps_and_validate(
                        data, f"{arm}/block_{b}/{cell}", reps_per_block
                    )
                    block_qps[arm].append(qps)
                    all_reps_qps[arm].extend(reps)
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
            rep_ratios = [
                a_q / m_q for a_q, m_q in zip(all_reps_qps[arm], all_reps_qps["main"])
            ]
            bca_lo, bca_hi = bca_ci95(rep_ratios)
            stats[f"{arm}_over_main"] = {
                "point": m,
                "ci95": [lo, hi],
                "sd": sd,
                "block_ratios": r,
                "descriptive_bca_ci95": [bca_lo, bca_hi],
            }

        dm, dlo, dhi, dsd = pb.paired_diff_ci95(ratios["arm_a"], ratios["arm_c"])
        rep_diffs = [
            (a_q - c_q) / m_q
            for a_q, c_q, m_q in zip(
                all_reps_qps["arm_a"], all_reps_qps["arm_c"], all_reps_qps["main"]
            )
        ]
        dbca_lo, dbca_hi = bca_ci95(rep_diffs)
        stats["arm_a_minus_arm_c"] = {
            "point": dm,
            "ci95": [dlo, dhi],
            "sd": dsd,
            "block_diffs": [a - c for a, c in zip(ratios["arm_a"], ratios["arm_c"])],
            "descriptive_bca_ci95": [dbca_lo, dbca_hi],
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

    non_locked = _check_non_locked_params(blocks, reps_per_block, meta)
    if any_unrun or rw_health != "OK" or mix_health != "OK" or invalid_null_count >= 2:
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
        overall_status = "UNRUN"
        decision_out: dict[str, Any] = {
            "case_id": decision.case_id,
            "outcome": "UNRUN",
            "reason": decision.reason,
        }
    elif non_locked:
        overall_status = "SCRATCH"
        decision_out = {
            "case_id": None,
            "outcome": "SCRATCH",
            "reason": "non-locked parameters suppress canonical verdict: "
            + ", ".join(non_locked),
        }
    else:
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
        overall_status = "COMPLETE"
        decision_out = {
            "case_id": decision.case_id,
            "outcome": decision.outcome,
            "reason": decision.reason,
        }

    return {
        "status": overall_status,
        "blocks": blocks,
        "reps_per_block": reps_per_block,
        "null_half_band": null_half_band,
        "invalid_null_cell_count": invalid_null_count,
        "non_locked_params": non_locked,
        "provenance": meta or {},
        "predicates": predicates,
        "decision": decision_out,
        "cells": cells_out,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze Campaign A (#84) raw artifacts.")
    parser.add_argument("--raw-dir", required=True, help="Path to raw/<arm>/block_<b>/<cell>.json")
    parser.add_argument("--blocks", type=int, default=4, help="Number of interleaved blocks")
    parser.add_argument(
        "--reps-per-block", type=int, default=5, help="Expected replicates per block"
    )
    parser.add_argument("--meta-json", default="", help="Optional campaign_meta.json path")
    parser.add_argument("--out-json", required=True, help="Output JSON report path")
    args = parser.parse_args()

    meta: dict[str, Any] = {}
    if args.meta_json and os.path.isfile(args.meta_json):
        with open(args.meta_json, encoding="utf-8") as f:
            meta = json.load(f)

    report = analyze_campaign(
        args.raw_dir,
        blocks=args.blocks,
        reps_per_block=args.reps_per_block,
        meta=meta,
    )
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
    return 0 if report["status"] in ("COMPLETE", "SCRATCH") else 1


if __name__ == "__main__":
    raise SystemExit(main())
