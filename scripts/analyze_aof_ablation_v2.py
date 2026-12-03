#!/usr/bin/env python3
"""Fail-loud Campaign A (#84) AOF page-cache ablation v2 analyzer (B = 8, df = 7).

Reads raw per-block JSON artifacts produced by scripts/bench_aof_ablation_v2.sh
plus logs/host_snapshots.jsonl, validates completeness, replicate count,
error_replies == 0, checksum parity (on comparable cells), mid-window host
snapshot timing (mid exists, mid_offset_s >= mid_delay_s, post - mid >= 1.0 s,
and client_alive == true), and per-cell main_null equivalence [0.96, 1.04].

Computes primary 8-block paired-t 95% CIs (df = 7) plus descriptive BCa 95%
bootstrap CIs (2,000 resamples, seed 42), ingests provenance metadata, forces
SCRATCH on any non-locked parameter, and evaluates the exact decision truth
table via scripts/prereg_bounds.py::decide_aof_ablation.

Exits non-zero on any UNRUN, INVALID_NULL, mid-snapshot timing violation,
missing file, parse error, error_replies != 0, truncated replicates, or
checksum mismatch (AGENTS.md §8.1, §8.9).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_aof_ablation as aa_v1
import prereg_bounds as pb

ARMS: tuple[str, ...] = aa_v1.ARMS
CELLS: tuple[str, ...] = aa_v1.CELLS
NON_COMPARABLE_CHECKSUM_CELLS: frozenset[str] = aa_v1.NON_COMPARABLE_CHECKSUM_CELLS
NULL_HALF_BAND: float = aa_v1.NULL_HALF_BAND
LOCKED_ARMS: dict[str, str] = aa_v1.LOCKED_ARMS
REQUIRED_BINARY_SHA_KEYS: tuple[str, ...] = aa_v1.REQUIRED_BINARY_SHA_KEYS
DISTINCT_SERVER_SHA_KEYS: tuple[str, ...] = aa_v1.DISTINCT_SERVER_SHA_KEYS

# Direct in-window mid-snapshot timing bounds:
#   - mid_offset_s >= min_mid_offset_s (default: locked mid_delay_s = 15.0 s)
#   - post_ts - mid_ts >= MIN_POST_MARGIN_S (1.0 s)
#   - mid record carries client_alive == True
# mid_fraction (mid_offset_s / cell_span_s) is recorded descriptively only.
MIN_POST_MARGIN_S: float = 1.0

# Ratified v2 parameters (results/phase4/aof_ablation_v2_prereg.md).
LOCKED_PARAMS_V2: dict[str, int | str] = {
    "schedule_mode": "cell_major",
    "blocks": 8,
    "reps_per_block": 5,
    "seed_base": 100,
    "mid_delay_s": 15,
    "n_keys": 50000,
    "evict_maxmemory": 4194304,
    "ops_rw_p16": 7500000,
    "ops_rw_p1": 3500000,
    "ops_rw_mix16": 30000000,
    "ops_evict_p16": 900000,
    "server_cpus": "0-7",
    "client_cpus": "8-15",
}

_SNAP_LABEL_RE = re.compile(r"^([a-z_]+)_b(\d+)_([a-z0-9_]+)_(pre|mid|post)$")


def load_host_snapshots(snapshots_jsonl: str | None) -> tuple[list[dict[str, Any]], str | None]:
    """Load host_snapshots.jsonl; return (records, error_message_or_none)."""
    if not snapshots_jsonl:
        return [], "missing host_snapshots.jsonl path"
    if not os.path.isfile(snapshots_jsonl):
        return [], f"missing host_snapshots.jsonl: {snapshots_jsonl}"
    records: list[dict[str, Any]] = []
    try:
        with open(snapshots_jsonl, encoding="utf-8") as f:
            for idx, line in enumerate(f, start=1):
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if not isinstance(obj, dict):
                    return [], f"host_snapshots.jsonl line {idx} is not a JSON object"
                records.append(obj)
    except Exception as exc:
        return [], f"failed to parse host_snapshots.jsonl: {exc}"
    if not records:
        return [], f"empty host_snapshots.jsonl: {snapshots_jsonl}"
    return records, None


def check_mid_snapshot_timing(
    snapshots: list[dict[str, Any]] | None,
    blocks: int,
    cells: tuple[str, ...] = CELLS,
    arms: tuple[str, ...] = ARMS,
    min_mid_offset_s: float = float(LOCKED_PARAMS_V2["mid_delay_s"]),
    min_post_margin_s: float = MIN_POST_MARGIN_S,
    load_error: str | None = None,
) -> dict[str, Any]:
    """Verify every accepted (arm, block, cell) run recorded pre, mid, post
    timestamps with mid inside the timed window:
      - mid_offset_s = mid_ts - pre_ts >= min_mid_offset_s
      - post_margin_s = post_ts - mid_ts >= min_post_margin_s
      - client_alive is True on the mid snapshot record.

    mid_fraction (mid_offset_s / cell_span_s) is reported descriptively only
    and never gates PASS/UNRUN. When a block is discarded and retried, the last
    chronological attempt per (arm, block, cell) is evaluated.
    """
    if load_error is not None:
        return {
            "ok": False,
            "expected_runs": blocks * len(cells) * len(arms),
            "checked_runs": 0,
            "min_mid_offset_s_required": min_mid_offset_s,
            "min_post_margin_s_required": min_post_margin_s,
            "min_mid_offset_s": None,
            "max_mid_offset_s": None,
            "min_post_margin_s": None,
            "min_cell_span_s": None,
            "max_cell_span_s": None,
            "min_mid_fraction": None,
            "max_mid_fraction": None,
            "violations": [load_error],
            "runs": {},
        }
    if not snapshots:
        return {
            "ok": False,
            "expected_runs": blocks * len(cells) * len(arms),
            "checked_runs": 0,
            "min_mid_offset_s_required": min_mid_offset_s,
            "min_post_margin_s_required": min_post_margin_s,
            "min_mid_offset_s": None,
            "max_mid_offset_s": None,
            "min_post_margin_s": None,
            "min_cell_span_s": None,
            "max_cell_span_s": None,
            "min_mid_fraction": None,
            "max_mid_fraction": None,
            "violations": ["no host snapshots provided"],
            "runs": {},
        }

    # Group chronological attempts per (arm, block, cell): each "pre" starts a
    # fresh attempt so an earlier discarded block's mid/post never mixes with a retry.
    attempts: dict[tuple[str, int, str], dict[str, Any]] = {}
    violations: list[str] = []
    for rec in snapshots:
        label = rec.get("label")
        ts = rec.get("ts")
        if not isinstance(label, str):
            continue
        m = _SNAP_LABEL_RE.match(label)
        if not m:
            continue
        arm, blk_s, cell, phase = m.groups()
        key = (arm, int(blk_s), cell)
        if not isinstance(ts, (int, float)) or not math.isfinite(float(ts)):
            violations.append(f"{label}: non-finite ts={ts!r}")
            continue
        ts_f = float(ts)
        if phase == "pre":
            attempts[key] = {"pre": ts_f}
        elif phase == "mid":
            entry = attempts.setdefault(key, {})
            entry["mid"] = ts_f
            entry["client_alive"] = rec.get("client_alive")
        else:
            attempts.setdefault(key, {})[phase] = ts_f

    runs_out: dict[str, dict[str, Any]] = {}
    offsets: list[float] = []
    margins: list[float] = []
    spans: list[float] = []
    fractions: list[float] = []

    for b in range(blocks):
        for cell in cells:
            for arm in arms:
                run_id = f"{arm}_b{b}_{cell}"
                rec_map = attempts.get((arm, b, cell))
                if not rec_map:
                    violations.append(f"{run_id}: missing pre/mid/post snapshots")
                    continue
                missing = [p for p in ("pre", "mid", "post") if p not in rec_map]
                if missing:
                    violations.append(f"{run_id}: missing snapshot phase(s): {','.join(missing)}")
                    continue
                pre_ts = float(rec_map["pre"])
                mid_ts = float(rec_map["mid"])
                post_ts = float(rec_map["post"])
                client_alive = rec_map.get("client_alive")
                span = post_ts - pre_ts
                offset = mid_ts - pre_ts
                post_margin = post_ts - mid_ts
                if span <= 0.0:
                    violations.append(f"{run_id}: non-positive cell_span_s={span:.6f}")
                    continue
                frac = offset / span
                runs_out[run_id] = {
                    "mid_offset_s": offset,
                    "post_margin_s": post_margin,
                    "cell_span_s": span,
                    "client_alive": client_alive,
                    "mid_fraction": frac,
                }
                offsets.append(offset)
                margins.append(post_margin)
                spans.append(span)
                fractions.append(frac)
                if client_alive is not True:
                    violations.append(
                        f"{run_id}: client_alive={client_alive!r} at mid snapshot (expected True)"
                    )
                if offset < min_mid_offset_s:
                    violations.append(
                        f"{run_id}: mid_offset_s={offset:.3f}s < required {min_mid_offset_s:.3f}s"
                    )
                if post_margin < min_post_margin_s:
                    violations.append(
                        f"{run_id}: post_margin_s={post_margin:.3f}s < required {min_post_margin_s:.3f}s"
                    )

    return {
        "ok": len(violations) == 0,
        "expected_runs": blocks * len(cells) * len(arms),
        "checked_runs": len(runs_out),
        "min_mid_offset_s_required": min_mid_offset_s,
        "min_post_margin_s_required": min_post_margin_s,
        "min_mid_offset_s": min(offsets) if offsets else None,
        "max_mid_offset_s": max(offsets) if offsets else None,
        "min_post_margin_s": min(margins) if margins else None,
        "min_cell_span_s": min(spans) if spans else None,
        "max_cell_span_s": max(spans) if spans else None,
        "min_mid_fraction": min(fractions) if fractions else None,
        "max_mid_fraction": max(fractions) if fractions else None,
        "violations": violations,
        "runs": runs_out,
    }


def _check_non_locked_params_v2(
    blocks: int,
    reps_per_block: int,
    meta: dict[str, Any] | None,
) -> list[str]:
    mismatches: list[str] = []
    if blocks != LOCKED_PARAMS_V2["blocks"]:
        mismatches.append(f"blocks={blocks}!={LOCKED_PARAMS_V2['blocks']}")
    if reps_per_block != LOCKED_PARAMS_V2["reps_per_block"]:
        mismatches.append(
            f"reps_per_block={reps_per_block}!={LOCKED_PARAMS_V2['reps_per_block']}"
        )
    if not isinstance(meta, dict) or not meta:
        mismatches.append("missing campaign_meta.json provenance")
        return mismatches

    params = meta.get("parameters")
    if not isinstance(params, dict):
        mismatches.append("missing meta.parameters")
    else:
        for key, locked_val in LOCKED_PARAMS_V2.items():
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


def analyze_campaign_v2(
    raw_dir: str,
    blocks: int = 8,
    reps_per_block: int = 5,
    null_half_band: float = NULL_HALF_BAND,
    meta: dict[str, Any] | None = None,
    snapshots: list[dict[str, Any]] | None = None,
    snapshots_error: str | None = None,
) -> dict[str, Any]:
    """Analyze a completed (or partial) Campaign A v2 raw directory (B = 8, df = 7).

    Never raises on missing/bad cell data or mid-snapshot timing violations;
    instead short-circuits Case 0 -> UNRUN so callers can write the report
    before exiting non-zero.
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
                    data = aa_v1._load_block_json(raw_dir, arm, b, cell)
                    reps, qps, p99, cksum = aa_v1._extract_reps_and_validate(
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
            bca_lo, bca_hi = aa_v1.bca_ci95(rep_ratios)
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
        dbca_lo, dbca_hi = aa_v1.bca_ci95(rep_diffs)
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

    min_mid_offset = float(LOCKED_PARAMS_V2["mid_delay_s"])
    if isinstance(meta, dict):
        meta_params = meta.get("parameters")
        if isinstance(meta_params, dict):
            raw_delay = meta_params.get("mid_delay_s")
            if (
                isinstance(raw_delay, (int, float))
                and not isinstance(raw_delay, bool)
                and math.isfinite(float(raw_delay))
                and float(raw_delay) > 0.0
            ):
                min_mid_offset = float(raw_delay)

    mid_timing = check_mid_snapshot_timing(
        snapshots=snapshots,
        blocks=blocks,
        min_mid_offset_s=min_mid_offset,
        load_error=snapshots_error,
    )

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

    non_locked = _check_non_locked_params_v2(blocks, reps_per_block, meta)
    if not mid_timing["ok"]:
        overall_status = "UNRUN"
        decision_out: dict[str, Any] = {
            "case_id": 0,
            "outcome": "UNRUN",
            "reason": (
                f"mid-window host snapshot timing invalid "
                f"({len(mid_timing['violations'])} violation(s); "
                f"first: {mid_timing['violations'][0]})"
            ),
        }
    elif any_unrun or rw_health != "OK" or mix_health != "OK" or invalid_null_count >= 2:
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
        decision_out = {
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
        "version": "v2",
        "status": overall_status,
        "blocks": blocks,
        "reps_per_block": reps_per_block,
        "null_half_band": null_half_band,
        "invalid_null_cell_count": invalid_null_count,
        "non_locked_params": non_locked,
        "mid_snapshot_timing": mid_timing,
        "provenance": meta or {},
        "predicates": predicates,
        "decision": decision_out,
        "cells": cells_out,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Analyze Campaign A (#84) v2 raw artifacts (B = 8, df = 7)."
    )
    parser.add_argument("--raw-dir", required=True, help="Path to raw/<arm>/block_<b>/<cell>.json")
    parser.add_argument("--blocks", type=int, default=8, help="Number of cell-major blocks")
    parser.add_argument(
        "--reps-per-block", type=int, default=5, help="Expected replicates per block"
    )
    parser.add_argument("--meta-json", default="", help="Optional campaign_meta.json path")
    parser.add_argument(
        "--snapshots-jsonl",
        default="",
        help="Path to logs/host_snapshots.jsonl (defaults to <raw-dir>/../logs/host_snapshots.jsonl)",
    )
    parser.add_argument("--out-json", required=True, help="Output JSON report path")
    args = parser.parse_args()

    meta: dict[str, Any] = {}
    if args.meta_json and os.path.isfile(args.meta_json):
        with open(args.meta_json, encoding="utf-8") as f:
            meta = json.load(f)

    snap_path = args.snapshots_jsonl or os.path.join(
        os.path.dirname(os.path.abspath(args.raw_dir)), "logs", "host_snapshots.jsonl"
    )
    snapshots, snap_err = load_host_snapshots(snap_path)

    report = analyze_campaign_v2(
        args.raw_dir,
        blocks=args.blocks,
        reps_per_block=args.reps_per_block,
        meta=meta,
        snapshots=snapshots,
        snapshots_error=snap_err,
    )
    os.makedirs(os.path.dirname(os.path.abspath(args.out_json)), exist_ok=True)
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")

    dec = report["decision"]
    print(
        f"[analyze_aof_ablation_v2] status={report['status']} "
        f"case={dec['case_id']} outcome={dec['outcome']} ({dec['reason']})"
    )
    return 0 if report["status"] in ("COMPLETE", "SCRATCH") else 1


if __name__ == "__main__":
    raise SystemExit(main())
