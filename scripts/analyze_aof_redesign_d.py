#!/usr/bin/env python3
"""Fail-loud Redesign D (#139 / #84) AOF buffer-swap analyzer (3 arms, B = 8, df = 7).

Reads raw per-block JSON artifacts produced by scripts/bench_aof_redesign_d.sh,
logs/host_snapshots.jsonl, campaign_meta.json, and sigkill_gate.json.

Validates:
  - Pre-timing SIGKILL correctness gate record (sigkill_gate.json present,
    passed == True, commit matches meta.arms.redesign_d).
  - Non-empty 40-hex commit SHA for redesign_d (no placeholder SHA).
  - Completeness across all 6 cells x 8 blocks x 3 arms (main, main_null,
    redesign_d), replicate count, error_replies == 0, checksum parity on the
    5 comparable cells, and in-window mid host-snapshot timing.
  - Per-cell main_null / main 8-block t 95% CI inside [0.96, 1.04].

Delegates ALL statistical bounds and decision logic directly to
scripts/prereg_bounds.py (block_t_ci95, check_null_equivalence,
classify_lower_bound, decide_redesign_d) — zero reimplementation.

Exits non-zero on any UNRUN (AGENTS.md §8.1, §8.9).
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
import analyze_aof_ablation_v2 as aa_v2
import prereg_bounds as pb

ARMS: tuple[str, ...] = pb.REDESIGN_D_ARMS
CELLS: tuple[str, ...] = aa_v1.CELLS
NON_COMPARABLE_CHECKSUM_CELLS: frozenset[str] = aa_v1.NON_COMPARABLE_CHECKSUM_CELLS
NULL_HALF_BAND: float = aa_v1.NULL_HALF_BAND
MIN_POST_MARGIN_S: float = aa_v2.MIN_POST_MARGIN_S

HARD_GATE_THRESHOLDS: dict[str, float] = {
    "rw50_p16_everysec": 0.90,
    "rw50_mix16_p16_everysec": 0.85,
    "rw50_p16_no": 0.90,
}

GUARDRAIL_CELLS: tuple[str, ...] = (
    "rw50_p1_everysec",
    "rw50_p1_no",
    "evict_p16_everysec",
)

# Draft/ratified parameters (results/phase4/aof_redesign_d_prereg.md).
# Seed band 200..239 is strictly disjoint from v1 (0..19) and v2 (100..139).
LOCKED_PARAMS_REDESIGN_D: dict[str, int | str] = {
    "schedule_mode": "cell_major",
    "blocks": 8,
    "reps_per_block": 5,
    "seed_base": 200,
    "mid_delay_s": 15,
    "n_keys": 50000,
    "evict_maxmemory": 4194304,
    "ops_rw_p16": 7500000,
    "ops_rw_p1": 3500000,
    "ops_rw_mix16": 30000000,
    "ops_evict_p16": 900000,
    "server_cpus": "0-7",
    "client_cpus": "8-15",
    "max_discards": 2,
    "min_free_gib": 20,
}

LOCKED_CLIENT_SHA: str = "8beaa165018716ca15106654d5fe3cebed58bac0"
# Pinned arm SHAs locked against origin/main (b25b795) and PR #142 (2b1da44).
# Any run whose arm SHAs differ from LOCKED_ARMS_REDESIGN_D is forced to SCRATCH
# and cannot emit a canonical COMPLETE verdict (prereg §4.3(4)).
LOCKED_ARMS_REDESIGN_D: dict[str, str] = {
    "client": LOCKED_CLIENT_SHA,
    "main": "b25b795dfc049ce19451495aecb08336339c81ea",
    "main_null": "b25b795dfc049ce19451495aecb08336339c81ea",
    "redesign_d": "2b1da44f8f93c13c3aa082e7903044a9c198a9b7",
}
REQUIRED_BINARY_SHA_KEYS: tuple[str, ...] = ("client", "main", "main_null", "redesign_d")
DISTINCT_SERVER_SHA_KEYS: tuple[str, ...] = ("main", "redesign_d")

# Required pre-timing SIGKILL and durability checks (frozen at lock; matches
# results/phase4/aof_redesign_d_prereg.md §3.2 and scripts/bench_aof_redesign_d.sh).
# Each tuple is (check_name, package, target_args, exact_test_path).
REQUIRED_SIGKILL_GATE_CHECKS: tuple[tuple[str, str, str, str], ...] = (
    (
        "sigkill_zero_acked_write_loss",
        "expanse-kv",
        "--test server_integration",
        "sigkill_zero_acked_write_loss_under_everysec_and_no",
    ),
    (
        "tcp_aof_no_idle_tick_sigkill",
        "expanse-kv",
        "--test server_integration",
        "tcp_aof_no_idle_tick_survives_sigkill",
    ),
    (
        "tcp_aof_eviction_sigkill",
        "expanse-kv",
        "--test server_integration",
        "tcp_aof_eviction_sigkill_recovery_across_fsync_policies",
    ),
    (
        "aof_fault_latch_append_recovery",
        "expanse-kv",
        "--lib",
        "router::tests::aof_fault_latch_prevents_mid_log_gap_on_append_failure_and_recovers",
    ),
    (
        "aof_fault_latch_sync_everysec",
        "expanse-kv",
        "--lib",
        "router::tests::aof_fault_latch_on_sync_failure_and_everysec_background_sync",
    ),
    (
        "aof_fault_latch_short_write",
        "expanse-kv",
        "--lib",
        "router::tests::aof_fault_latch_prevents_mid_log_corruption_after_short_write",
    ),
    (
        "aof_multi_exec_framing",
        "expanse-kv",
        "--lib",
        "router::tests::aof_multi_exec_framed_atomically_and_truncation_discards_partial_tx",
    ),
    (
        "bgrewriteaof_concurrent_incr",
        "expanse-kv",
        "--test server_integration",
        "peer_review_bgrewriteaof_vs_concurrent_incr_exact_replay",
    ),
    (
        "tls_finalize_batch_aof_parity",
        "expanse-kv",
        "--test server_integration",
        "tls_finalize_batch_aof_survives_sigkill",
    ),
    (
        "aof_read_before_logged_visibility",
        "expanse-kv",
        "--lib",
        "router::tests::aof_redesign_d_read_before_logged_visibility_flushes_before_reply",
    ),
)

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_CARGO_RESULT_RE = re.compile(
    r"test result:\s+(?:ok|FAILED)\.\s+"
    r"(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;\s+"
    r"(\d+)\s+measured;\s+(\d+)\s+filtered out"
)


def parse_cargo_test_results(output: str) -> dict[str, int]:
    """Sum ``test result:`` counts across all test binaries in ``cargo test`` output.

    Returns ``{"passed", "failed", "ignored", "measured", "filtered_out",
    "summary_lines"}``. When ``cargo test`` matches zero tests (exiting 0 with
    ``0 passed; 0 failed; ...; N filtered out``), ``passed`` is 0 so callers
    fail closed rather than treating a zero-test run as PASS (AGENTS.md §8.1).
    """
    passed = 0
    failed = 0
    ignored = 0
    measured = 0
    filtered_out = 0
    summary_lines = 0
    for m in _CARGO_RESULT_RE.finditer(output):
        passed += int(m.group(1))
        failed += int(m.group(2))
        ignored += int(m.group(3))
        measured += int(m.group(4))
        filtered_out += int(m.group(5))
        summary_lines += 1
    return {
        "passed": passed,
        "failed": failed,
        "ignored": ignored,
        "measured": measured,
        "filtered_out": filtered_out,
        "summary_lines": summary_lines,
    }


def _is_valid_sha40(value: object) -> bool:
    return isinstance(value, str) and bool(_HEX40_RE.match(value))


def _is_nonneg_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def load_sigkill_gate(sigkill_json: str | None) -> tuple[dict[str, Any] | None, str | None]:
    """Load pre-timing sigkill_gate.json; return (record, error_message_or_none)."""
    if not sigkill_json:
        return None, "missing sigkill_gate.json path"
    if not os.path.isfile(sigkill_json):
        return None, f"missing sigkill_gate.json: {sigkill_json}"
    try:
        with open(sigkill_json, encoding="utf-8") as f:
            obj = json.load(f)
    except Exception as exc:
        return None, f"failed to parse sigkill_gate.json: {exc}"
    if not isinstance(obj, dict):
        return None, "sigkill_gate.json must contain a JSON object"
    return obj, None


def validate_sigkill_gate(
    sigkill_record: dict[str, Any] | None,
    expected_commit: str | None,
    load_error: str | None = None,
) -> dict[str, Any]:
    """Validate pre-timing SIGKILL correctness gate record (fail-closed).

    Requires:
      - sigkill_record.passed is True
      - sigkill_record.commit is a 40-hex SHA matching expected_commit
      - every required check in REQUIRED_SIGKILL_GATE_CHECKS is present with
        matching exact_path, passed >= 1, failed == 0, and exit_code == 0.
    """
    if load_error is not None:
        return {"passed": False, "reason": load_error, "record": None}
    if not isinstance(sigkill_record, dict):
        return {"passed": False, "reason": "missing sigkill_gate record", "record": None}
    passed = sigkill_record.get("passed")
    commit = sigkill_record.get("commit")
    if passed is not True:
        return {
            "passed": False,
            "reason": f"sigkill_gate.passed={passed!r} (expected True)",
            "record": sigkill_record,
        }
    if not _is_valid_sha40(commit):
        return {
            "passed": False,
            "reason": f"sigkill_gate.commit={commit!r} is not a 40-hex commit SHA",
            "record": sigkill_record,
        }
    if expected_commit is not None and commit != expected_commit:
        return {
            "passed": False,
            "reason": (
                f"sigkill_gate.commit={commit!r} does not match "
                f"meta.arms.redesign_d={expected_commit!r}"
            ),
            "record": sigkill_record,
        }

    raw_checks = sigkill_record.get("checks")
    if not isinstance(raw_checks, list) or not raw_checks:
        return {
            "passed": False,
            "reason": "sigkill_gate.checks missing or empty",
            "record": sigkill_record,
        }

    by_name: dict[str, dict[str, Any]] = {}
    for entry in raw_checks:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
            return {
                "passed": False,
                "reason": "sigkill_gate.checks contains malformed entry",
                "record": sigkill_record,
            }
        name = entry["name"]
        if name in by_name:
            return {
                "passed": False,
                "reason": f"sigkill_gate.checks contains duplicate entry {name!r}",
                "record": sigkill_record,
            }
        by_name[name] = entry

    failures: list[str] = []
    for req_name, req_pkg, req_target, req_path in REQUIRED_SIGKILL_GATE_CHECKS:
        entry = by_name.get(req_name)
        if entry is None:
            failures.append(f"missing required check {req_name!r}")
            continue
        got_pkg = entry.get("package")
        if got_pkg != req_pkg:
            failures.append(f"{req_name}: package={got_pkg!r} != required {req_pkg!r}")
            continue
        got_target = entry.get("target")
        if got_target != req_target:
            failures.append(
                f"{req_name}: target={got_target!r} != required {req_target!r}"
            )
            continue
        got_path = entry.get("exact_path")
        if got_path != req_path:
            failures.append(
                f"{req_name}: exact_path={got_path!r} != required {req_path!r}"
            )
            continue
        c_passed = entry.get("passed")
        c_failed = entry.get("failed")
        c_rc = entry.get("exit_code")
        if not _is_nonneg_int(c_passed) or int(c_passed) < 1:
            failures.append(f"{req_name}: passed={c_passed!r} (required >= 1)")
        if not _is_nonneg_int(c_failed) or int(c_failed) != 0:
            failures.append(f"{req_name}: failed={c_failed!r} (required == 0)")
        if not isinstance(c_rc, int) or isinstance(c_rc, bool) or c_rc != 0:
            failures.append(f"{req_name}: exit_code={c_rc!r} (required == 0)")

    if failures:
        return {
            "passed": False,
            "reason": "sigkill_gate check failure(s): " + "; ".join(failures),
            "record": sigkill_record,
        }
    return {
        "passed": True,
        "reason": f"pre-timing SIGKILL correctness gate passed ({len(REQUIRED_SIGKILL_GATE_CHECKS)}/{len(REQUIRED_SIGKILL_GATE_CHECKS)} required checks)",
        "record": sigkill_record,
    }


def _check_arm_commits_required(meta: dict[str, Any] | None) -> tuple[str | None, list[str]]:
    """Verify redesign_d/main commit SHAs and binary_sha256 provenance (fatal UNRUN).

    Returns (redesign_d_sha_or_none, fatal_errors). Missing or unset redesign_d
    commit, missing binary_sha256 entries, mismatched main/main_null binary
    digests, or duplicate main/redesign_d binary digests are fatal UNRUN errors.
    """
    errors: list[str] = []
    if not isinstance(meta, dict) or not meta:
        return None, ["missing campaign_meta.json provenance"]
    arms = meta.get("arms")
    if not isinstance(arms, dict):
        return None, ["missing meta.arms"]
    redesign_sha = arms.get("redesign_d")
    if not _is_valid_sha40(redesign_sha):
        errors.append(
            f"missing or invalid meta.arms.redesign_d={redesign_sha!r} "
            "(must be a 40-hex commit SHA filled at lock)"
        )
        redesign_sha_out = None
    else:
        redesign_sha_out = str(redesign_sha)
    main_sha = arms.get("main")
    if not _is_valid_sha40(main_sha):
        errors.append(f"missing or invalid meta.arms.main={main_sha!r}")
    elif arms.get("main_null") != main_sha:
        errors.append(
            f"meta.arms.main_null={arms.get('main_null')!r} != meta.arms.main={main_sha!r}"
        )
    elif redesign_sha_out is not None and redesign_sha_out == main_sha:
        errors.append("meta.arms.redesign_d must differ from meta.arms.main")

    bin_shas = meta.get("binary_sha256")
    if not isinstance(bin_shas, dict):
        errors.append("missing meta.binary_sha256")
    else:
        for k in REQUIRED_BINARY_SHA_KEYS:
            val = bin_shas.get(k)
            if not isinstance(val, str) or not val.strip():
                errors.append(f"missing binary_sha256.{k}")
        if (
            bin_shas.get("main")
            and bin_shas.get("main_null")
            and bin_shas.get("main") != bin_shas.get("main_null")
        ):
            errors.append("binary_sha256.main_null must equal binary_sha256.main")
        srv_digests = [bin_shas.get(k) for k in DISTINCT_SERVER_SHA_KEYS if bin_shas.get(k)]
        if len(srv_digests) == len(DISTINCT_SERVER_SHA_KEYS) and len(set(srv_digests)) != len(
            DISTINCT_SERVER_SHA_KEYS
        ):
            errors.append("duplicate server binary_sha256 across main and redesign_d")
    return redesign_sha_out, errors


_SNAP_LABEL_RE = re.compile(r"^([a-z_]+)_b(\d+)_([a-z0-9_]+)_(pre|mid|post)$")


def check_host_contamination(
    snapshots: list[dict[str, Any]] | None,
    blocks: int,
    cells: tuple[str, ...],
    arms: tuple[str, ...],
    meta: dict[str, Any] | None,
    load_error: str | None = None,
) -> dict[str, Any]:
    """Enforce AGENTS.md §8.11 host-contamination policy (fail-closed -> UNRUN).

    Requires:
      - Every final-attempt (pre, mid, post) host snapshot for every
        (arm, block, cell) run has clean == True.
      - meta.discards is a non-negative integer <= locked max_discards (2).
    """
    violations: list[str] = []
    if load_error is not None:
        violations.append(load_error)
        return {"ok": False, "violations": violations}
    if not isinstance(snapshots, list):
        violations.append("missing host_snapshots.jsonl records")
        return {"ok": False, "violations": violations}

    # Track the final attempt per (arm, block, cell) run: a new `pre` resets
    # the attempt, matching scripts/bench_aof_redesign_d.sh and analyze_aof_ablation_v2.py.
    final_attempts: dict[tuple[str, int, str], dict[str, dict[str, Any]]] = {}
    for rec in snapshots:
        if not isinstance(rec, dict):
            continue
        lbl = rec.get("label")
        if not isinstance(lbl, str):
            continue
        m = _SNAP_LABEL_RE.match(lbl)
        if not m:
            continue
        run_key = (m.group(1), int(m.group(2)), m.group(3))
        phase = m.group(4)
        if phase == "pre":
            final_attempts[run_key] = {"pre": rec}
        else:
            final_attempts.setdefault(run_key, {})[phase] = rec

    for b in range(blocks):
        for cell in cells:
            for arm in arms:
                run_key = (arm, b, cell)
                phases = final_attempts.get(run_key)
                if not phases:
                    violations.append(f"{arm}_b{b}_{cell}: missing final-attempt host snapshots")
                    continue
                for phase in ("pre", "mid", "post"):
                    rec = phases.get(phase)
                    if rec is None:
                        violations.append(f"{arm}_b{b}_{cell}_{phase}: missing host snapshot")
                    elif rec.get("clean") is not True:
                        reasons = rec.get("reasons")
                        violations.append(
                            f"{arm}_b{b}_{cell}_{phase}: clean={rec.get('clean')!r} reasons={reasons!r}"
                        )

    max_allowed = int(LOCKED_PARAMS_REDESIGN_D["max_discards"])
    if isinstance(meta, dict):
        raw_discards = meta.get("discards")
        if not _is_nonneg_int(raw_discards):
            violations.append(
                f"missing or invalid meta.discards={raw_discards!r} (required int 0..{max_allowed})"
            )
        elif int(raw_discards) > max_allowed:
            violations.append(
                f"meta.discards={raw_discards} exceeds max_discards={max_allowed}"
            )
    else:
        violations.append("missing campaign_meta.json for discards check")

    return {"ok": len(violations) == 0, "violations": violations}


def _check_non_locked_params_redesign_d(
    blocks: int,
    reps_per_block: int,
    meta: dict[str, Any] | None,
) -> list[str]:
    mismatches: list[str] = []
    if blocks != LOCKED_PARAMS_REDESIGN_D["blocks"]:
        mismatches.append(f"blocks={blocks}!={LOCKED_PARAMS_REDESIGN_D['blocks']}")
    if reps_per_block != LOCKED_PARAMS_REDESIGN_D["reps_per_block"]:
        mismatches.append(
            f"reps_per_block={reps_per_block}!={LOCKED_PARAMS_REDESIGN_D['reps_per_block']}"
        )
    if not isinstance(meta, dict) or not meta:
        mismatches.append("missing campaign_meta.json provenance")
        return mismatches

    params = meta.get("parameters")
    if not isinstance(params, dict):
        mismatches.append("missing meta.parameters")
    else:
        for key, locked_val in LOCKED_PARAMS_REDESIGN_D.items():
            if key not in params:
                mismatches.append(f"missing parameter {key}")
            elif isinstance(locked_val, int):
                if isinstance(params[key], bool) or int(params[key]) != locked_val:
                    entry = f"{key}={params[key]}!={locked_val}"
                    if entry not in mismatches:
                        mismatches.append(entry)
            elif str(params[key]) != locked_val:
                mismatches.append(f"{key}={params[key]!r}!={locked_val!r}")

    arms = meta.get("arms")
    if not isinstance(arms, dict):
        mismatches.append("missing meta.arms")
    else:
        for arm_key, expected_sha in LOCKED_ARMS_REDESIGN_D.items():
            got = arms.get(arm_key)
            if got != expected_sha:
                mismatches.append(f"arm.{arm_key}={got!r}!={expected_sha!r}")

    return mismatches


def analyze_campaign_redesign_d(
    raw_dir: str,
    blocks: int = 8,
    reps_per_block: int = 5,
    null_half_band: float = NULL_HALF_BAND,
    meta: dict[str, Any] | None = None,
    snapshots: list[dict[str, Any]] | None = None,
    snapshots_error: str | None = None,
    sigkill_record: dict[str, Any] | None = None,
    sigkill_error: str | None = None,
) -> dict[str, Any]:
    """Analyze a completed (or partial) Redesign D raw directory (3 arms, B = 8, df = 7).

    Never raises on missing/bad artifacts; short-circuits Case 0 -> UNRUN so
    callers can write the JSON report before exiting non-zero.
    """
    redesign_sha, commit_errors = _check_arm_commits_required(meta)
    sigkill_check = validate_sigkill_gate(
        sigkill_record=sigkill_record,
        expected_commit=redesign_sha,
        load_error=sigkill_error,
    )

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
                        data, f"{arm}/block_{b}/{cell}", reps_per_block, strict=True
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

        stats: dict[str, dict[str, Any]] = {}
        for arm in ("main_null", "redesign_d"):
            r = [block_qps[arm][b] / block_qps["main"][b] for b in range(blocks)]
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

    min_mid_offset = float(LOCKED_PARAMS_REDESIGN_D["mid_delay_s"])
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

    mid_timing = aa_v2.check_mid_snapshot_timing(
        snapshots=snapshots,
        blocks=blocks,
        cells=CELLS,
        arms=ARMS,
        min_mid_offset_s=min_mid_offset,
        min_post_margin_s=MIN_POST_MARGIN_S,
        load_error=snapshots_error,
    )
    host_contamination = check_host_contamination(
        snapshots=snapshots,
        blocks=blocks,
        cells=CELLS,
        arms=ARMS,
        meta=meta,
        load_error=snapshots_error,
    )

    rw_everysec = cells_out["rw50_p16_everysec"]
    mix_everysec = cells_out["rw50_mix16_p16_everysec"]
    rw_no = cells_out["rw50_p16_no"]

    rw_everysec_health: pb.CellHealth = rw_everysec["status"]
    mix_everysec_health: pb.CellHealth = mix_everysec["status"]
    rw_no_health: pb.CellHealth = rw_no["status"]

    predicates: dict[str, pb.PredicateState] = {
        "g_rw_everysec": "F",
        "g_mix_everysec": "F",
        "g_rw_no": "F",
    }
    if rw_everysec_health != "UNRUN":
        predicates["g_rw_everysec"] = pb.classify_lower_bound(
            *rw_everysec["stats"]["redesign_d_over_main"]["ci95"],
            HARD_GATE_THRESHOLDS["rw50_p16_everysec"],
        )
    if mix_everysec_health != "UNRUN":
        predicates["g_mix_everysec"] = pb.classify_lower_bound(
            *mix_everysec["stats"]["redesign_d_over_main"]["ci95"],
            HARD_GATE_THRESHOLDS["rw50_mix16_p16_everysec"],
        )
    if rw_no_health != "UNRUN":
        predicates["g_rw_no"] = pb.classify_lower_bound(
            *rw_no["stats"]["redesign_d_over_main"]["ci95"],
            HARD_GATE_THRESHOLDS["rw50_p16_no"],
        )

    non_locked = _check_non_locked_params_redesign_d(blocks, reps_per_block, meta)
    pb_decision = pb.decide_redesign_d(
        sigkill_gate_passed=bool(sigkill_check["passed"]),
        rw_everysec_status=rw_everysec_health,
        mix_everysec_status=mix_everysec_health,
        rw_no_status=rw_no_health,
        invalid_null_cell_count=invalid_null_count,
        g_rw_everysec=predicates["g_rw_everysec"],
        g_mix_everysec=predicates["g_mix_everysec"],
        g_rw_no=predicates["g_rw_no"],
    )

    if commit_errors:
        overall_status = "UNRUN"
        decision_out: dict[str, Any] = {
            "case_id": 0,
            "outcome": "UNRUN",
            "reason": "required commit/binary provenance invalid: " + "; ".join(commit_errors),
        }
    elif not mid_timing["ok"]:
        overall_status = "UNRUN"
        decision_out = {
            "case_id": 0,
            "outcome": "UNRUN",
            "reason": (
                f"mid-window host snapshot timing invalid "
                f"({len(mid_timing['violations'])} violation(s); "
                f"first: {mid_timing['violations'][0]})"
            ),
        }
    elif not host_contamination["ok"]:
        overall_status = "UNRUN"
        decision_out = {
            "case_id": 0,
            "outcome": "UNRUN",
            "reason": (
                f"host contamination policy violated "
                f"({len(host_contamination['violations'])} violation(s); "
                f"first: {host_contamination['violations'][0]})"
            ),
        }
    elif pb_decision.outcome == "UNRUN" or any_unrun:
        reason = pb_decision.reason
        if not sigkill_check["passed"]:
            reason = f"{reason} [sigkill: {sigkill_check['reason']}]"
        elif any_unrun and pb_decision.outcome != "UNRUN":
            unrun_cells = [c for c in CELLS if cells_out[c]["status"] == "UNRUN"]
            reason = f"non-governing cell(s) UNRUN: {', '.join(unrun_cells)}"
        overall_status = "UNRUN"
        decision_out = {
            "case_id": 0,
            "outcome": "UNRUN",
            "reason": reason,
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
        overall_status = "COMPLETE"
        decision_out = {
            "case_id": pb_decision.case_id,
            "outcome": pb_decision.outcome,
            "reason": pb_decision.reason,
        }

    return {
        "version": "redesign_d",
        "status": overall_status,
        "blocks": blocks,
        "reps_per_block": reps_per_block,
        "null_half_band": null_half_band,
        "invalid_null_cell_count": invalid_null_count,
        "non_locked_params": non_locked,
        "sigkill_gate": sigkill_check,
        "mid_snapshot_timing": mid_timing,
        "host_contamination": host_contamination,
        "provenance": meta or {},
        "hard_gate_thresholds": HARD_GATE_THRESHOLDS,
        "guardrail_cells": list(GUARDRAIL_CELLS),
        "predicates": predicates,
        "decision": decision_out,
        "cells": cells_out,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Analyze Redesign D (#139 / #84) raw artifacts (3 arms, B = 8, df = 7)."
    )
    parser.add_argument("--raw-dir", required=True, help="Path to raw/<arm>/block_<b>/<cell>.json")
    parser.add_argument("--blocks", type=int, default=8, help="Number of cell-major blocks")
    parser.add_argument(
        "--reps-per-block", type=int, default=5, help="Expected replicates per block"
    )
    parser.add_argument("--meta-json", default="", help="Path to campaign_meta.json")
    parser.add_argument(
        "--snapshots-jsonl",
        default="",
        help="Path to logs/host_snapshots.jsonl (defaults to <raw-dir>/../logs/host_snapshots.jsonl)",
    )
    parser.add_argument(
        "--sigkill-json",
        default="",
        help="Path to sigkill_gate.json (defaults to <raw-dir>/../sigkill_gate.json)",
    )
    parser.add_argument("--out-json", required=True, help="Output JSON report path")
    args = parser.parse_args()

    meta: dict[str, Any] = {}
    if args.meta_json and os.path.isfile(args.meta_json):
        with open(args.meta_json, encoding="utf-8") as f:
            meta = json.load(f)

    art_parent = os.path.dirname(os.path.abspath(args.raw_dir))
    snap_path = args.snapshots_jsonl or os.path.join(art_parent, "logs", "host_snapshots.jsonl")
    snapshots, snap_err = aa_v2.load_host_snapshots(snap_path)

    sigkill_path = args.sigkill_json or os.path.join(art_parent, "sigkill_gate.json")
    sigkill_rec, sigkill_err = load_sigkill_gate(sigkill_path)

    report = analyze_campaign_redesign_d(
        args.raw_dir,
        blocks=args.blocks,
        reps_per_block=args.reps_per_block,
        meta=meta,
        snapshots=snapshots,
        snapshots_error=snap_err,
        sigkill_record=sigkill_rec,
        sigkill_error=sigkill_err,
    )
    os.makedirs(os.path.dirname(os.path.abspath(args.out_json)), exist_ok=True)
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.write("\n")

    dec = report["decision"]
    print(
        f"[analyze_aof_redesign_d] status={report['status']} "
        f"case={dec['case_id']} outcome={dec['outcome']} ({dec['reason']})"
    )
    return 0 if report["status"] in ("COMPLETE", "SCRATCH") else 1


if __name__ == "__main__":
    raise SystemExit(main())
