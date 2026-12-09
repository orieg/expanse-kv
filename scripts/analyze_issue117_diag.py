#!/usr/bin/env python3
"""Fail-loud analyzer for #117 post-Redesign-D per-batch eviction telemetry.

Reads NDJSON batch telemetry files emitted by `--features diag-batch-telemetry`
and optional Phase A timed raw block JSON artifacts (computing 4-block/B-block
paired t 95% CIs and [0.96, 1.04] main_null/main equivalence checks directly
from raw artifacts, AGENTS.md §8.2).

No pass/fail merge gate: purely diagnostic. Fails loud (exit 1, status=UNRUN,
emitting no hypothesis verdicts) on missing/empty/malformed NDJSON, dropped
telemetry records, duration_ns mismatches, insufficient batch counts, dirty or
malformed host snapshots (AGENTS.md §8.11), or invalid null controls.
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import json
import math
import pathlib
import sys
from typing import Any

Z_95 = 1.959963984540054  # scipy.stats.norm.ppf(0.975)

# Two-sided 95% Student-t critical values t_{0.975, df} (scipy.stats.t.ppf(0.975, df)).
T_CRIT_95 = {
    1: 12.706204736432095,
    2: 4.302652729911275,
    3: 3.182446305284263,
    4: 2.7764451051977987,
    5: 2.5705818366147395,
    6: 2.4469118487916806,
    7: 2.3646242510102993,
    8: 2.3060041350333704,
    9: 2.2621571627409915,
    10: 2.2281388519649385,
    11: 2.200985160082949,
    15: 2.131449545559323,
}

EVICT_CELLS = (
    "evict_p16_no",
    "evict_p16_everysec",
    "evict_p1_no",
    "evict_p1_everysec",
)
NOPRESSURE_CELL = "evict_nopressure_p16_everysec"
ALL_CELLS = (NOPRESSURE_CELL,) + EVICT_CELLS

REQUIRED_BATCH_FIELDS = (
    "worker_id",
    "conn_id",
    "start_ns",
    "end_ns",
    "duration_ns",
    "cmds",
    "slow_path_hits",
    "tx_gate_read_wait_ns",
    "tx_gate_write_wait_ns",
    "aof_key_gate_wait_ns",
    "buf_mutex_wait_ns",
    "aof_cond_wait_ns",
    "io_mutex_wait_ns",
    "skipped_aof_tickets",
    "evict_concurrent_steps",
)

WAIT_FIELDS = (
    "tx_gate_write_wait_ns",
    "tx_gate_read_wait_ns",
    "aof_key_gate_wait_ns",
    "buf_mutex_wait_ns",
    "aof_cond_wait_ns",
    "io_mutex_wait_ns",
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


def paired_block_t_ci95(block_ratios: list[float]) -> dict[str, Any]:
    """Paired B-block Student-t 95% CI on block ratios (df = B - 1)."""
    b = len(block_ratios)
    if b < 2 or (b - 1) not in T_CRIT_95:
        raise ValueError(f"unsupported block count for t CI: B={b}")
    if not all(isinstance(x, (int, float)) and math.isfinite(x) and x > 0.0 for x in block_ratios):
        raise ValueError(f"non-finite or non-positive block ratios: {block_ratios!r}")
    mean = sum(block_ratios) / b
    var = sum((x - mean) ** 2 for x in block_ratios) / (b - 1)
    sd = math.sqrt(var)
    t_crit = T_CRIT_95[b - 1]
    half = t_crit * sd / math.sqrt(b)
    return {
        "blocks": b,
        "df": b - 1,
        "point": mean,
        "sd": sd,
        "ci95": [mean - half, mean + half],
        "block_ratios": block_ratios,
    }


def median(vals: list[float]) -> float:
    if not vals:
        raise ValueError("median of empty list")
    s = sorted(vals)
    m = len(s)
    mid = m // 2
    if m % 2 == 1:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


def merge_intervals(intervals: list[tuple[int, int]]) -> tuple[list[int], list[int]]:
    """Merges closed [start, end] intervals into sorted disjoint (starts, ends)."""
    if not intervals:
        return [], []
    ordered = sorted(intervals)
    starts = [ordered[0][0]]
    ends = [ordered[0][1]]
    for s, e in ordered[1:]:
        if s <= ends[-1]:
            if e > ends[-1]:
                ends[-1] = e
        else:
            starts.append(s)
            ends.append(e)
    return starts, ends


def overlaps_any(start: int, end: int, merged_starts: list[int], merged_ends: list[int]) -> bool:
    """Returns True iff closed [start, end] overlaps any merged interval."""
    if not merged_starts:
        return False
    idx = bisect.bisect_right(merged_starts, end) - 1
    return idx >= 0 and merged_ends[idx] >= start


def load_ndjson_batches(
    path: pathlib.Path,
    min_batches: int,
    window: dict[str, int] | tuple[int, int] | None = None,
) -> tuple[list[dict[str, int]], dict[str, int]]:
    """Loads per-batch NDJSON records, validates _meta (written_records,
    dropped_records == 0, epoch_unix_ns) and duration_ns == end_ns - start_ns,
    filters cmds > 0 and optional measurement window, and fails loud if
    fewer than min_batches remain."""
    if not path.is_file():
        raise ValueError(f"missing telemetry file: {path}")
    raw_records: list[dict[str, int]] = []
    meta_seen = False
    written_records = 0
    dropped_records = 0
    epoch_unix_ns: int | None = None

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
            if obj.get("_meta") is True:
                meta_seen = True
                dr = obj.get("dropped_records")
                if not isinstance(dr, int) or isinstance(dr, bool) or dr < 0:
                    raise ValueError(f"{path}:{lineno}: invalid _meta.dropped_records: {dr!r}")
                wr = obj.get("written_records")
                if not isinstance(wr, int) or isinstance(wr, bool) or wr < 0:
                    raise ValueError(f"{path}:{lineno}: invalid _meta.written_records: {wr!r}")
                ep = obj.get("epoch_unix_ns")
                if ep is not None:
                    if not isinstance(ep, int) or isinstance(ep, bool) or ep < 0:
                        raise ValueError(f"{path}:{lineno}: invalid _meta.epoch_unix_ns: {ep!r}")
                    epoch_unix_ns = ep
                dropped_records += dr
                written_records += wr
                continue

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
            if rec["duration_ns"] != rec["end_ns"] - rec["start_ns"]:
                raise ValueError(
                    f"{path}:{lineno}: duration_ns ({rec['duration_ns']}) != end_ns - start_ns ({rec['end_ns'] - rec['start_ns']})"
                )
            raw_records.append(rec)

    if not meta_seen:
        raise ValueError(f"{path}: missing trailing _meta line (truncated or non-telemetry file)")
    if len(raw_records) != written_records:
        raise ValueError(
            f"{path}: _meta.written_records ({written_records}) != parsed record lines ({len(raw_records)})"
        )
    if dropped_records > 0:
        raise ValueError(
            f"{path}: telemetry cap overflow — {dropped_records} records dropped (fail loud -> UNRUN)"
        )

    rel_window: tuple[int, int] | None = None
    if window is not None:
        if isinstance(window, tuple):
            rel_window = window
        elif "start_unix_ns" in window and "end_unix_ns" in window:
            if epoch_unix_ns is None or epoch_unix_ns == 0:
                raise ValueError(
                    f"{path}: unix-time window supplied but _meta.epoch_unix_ns is missing/zero"
                )
            rel_window = (
                max(0, int(window["start_unix_ns"]) - epoch_unix_ns),
                max(0, int(window["end_unix_ns"]) - epoch_unix_ns),
            )
        else:
            rel_window = (int(window["start_ns"]), int(window["end_ns"]))

    records: list[dict[str, int]] = []
    filtered_zero_cmd = 0
    filtered_outside_window = 0
    for rec in raw_records:
        if rec["cmds"] == 0:
            filtered_zero_cmd += 1
            continue
        if rel_window is not None:
            w_start, w_end = rel_window
            if rec["end_ns"] < w_start or rec["start_ns"] > w_end:
                filtered_outside_window += 1
                continue
        records.append(rec)

    if len(records) < min_batches:
        raise ValueError(
            f"{path}: only {len(records)} eligible batches (cmds>0 in window) recorded (minimum required: {min_batches})"
        )
    stats = {
        "written_records": written_records,
        "dropped_records": dropped_records,
        "filtered_zero_cmd_batches": filtered_zero_cmd,
        "filtered_outside_window_batches": filtered_outside_window,
    }
    return records, stats


def summarize_batches(
    records: list[dict[str, int]],
    is_evict_cell: bool = True,
    client_batch_p99_us: float | None = None,
) -> dict[str, Any]:
    n_all = len(records)
    sorted_recs = sorted(records, key=lambda r: r["duration_ns"])
    n_p99_target = max(1, math.ceil(0.01 * n_all))
    # Tie rule matched verbatim to prereg §3: threshold is the duration at
    # index (n - ceil(0.01 * n)), and p99_tail includes ALL batches with
    # duration_ns >= p99_threshold_ns.
    p99_threshold_ns = sorted_recs[n_all - n_p99_target]["duration_ns"]
    p99_tail = [r for r in sorted_recs if r["duration_ns"] >= p99_threshold_ns]
    n_p99 = len(p99_tail)
    if n_p99 > 2 * n_p99_target:
        raise ValueError(
            f"degenerate tie-inflated p99 tail: n_p99={n_p99} > 2 * n_p99_target={2 * n_p99_target} (threshold={p99_threshold_ns} ns)"
        )
    p50_ns = sorted_recs[n_all // 2]["duration_ns"]

    # Cross-worker slow-path interval overlap correlation (catches victim
    # batches blocked on tx_gate.read() while another worker holds tx_gate.write()).
    slow_intervals = [
        (r["start_ns"], r["end_ns"]) for r in sorted_recs if r["slow_path_hits"] > 0
    ]
    merged_starts, merged_ends = merge_intervals(slow_intervals)

    def share_stats(subset: list[dict[str, int]], pred_key: str) -> dict[str, Any]:
        k = sum(1 for r in subset if r[pred_key] > 0)
        return wilson_ci95(k, len(subset))

    def overlap_stats(subset: list[dict[str, int]]) -> dict[str, Any]:
        k = sum(
            1
            for r in subset
            if r["slow_path_hits"] > 0
            or overlaps_any(r["start_ns"], r["end_ns"], merged_starts, merged_ends)
        )
        return wilson_ci95(k, len(subset))

    MIN_TX_WAIT_FLOOR_NS = 5_000

    def overlap_with_wait_stats(subset: list[dict[str, int]]) -> dict[str, Any]:
        k = 0
        for r in subset:
            in_overlap = r["slow_path_hits"] > 0 or overlaps_any(
                r["start_ns"], r["end_ns"], merged_starts, merged_ends
            )
            if not in_overlap:
                continue
            dur = r["duration_ns"]
            tx_wait_ns = r["tx_gate_read_wait_ns"] + r["tx_gate_write_wait_ns"]
            tx_wait_share = (tx_wait_ns / dur) if dur > 0 else 0.0
            if tx_wait_ns >= MIN_TX_WAIT_FLOOR_NS and tx_wait_share >= 0.05:
                k += 1
        return wilson_ci95(k, len(subset))

    def wait_shares(subset: list[dict[str, int]]) -> dict[str, dict[str, float]]:
        out: dict[str, dict[str, float]] = {}
        for key in WAIT_FIELDS:
            ratios = [
                (r[key] / r["duration_ns"]) if r["duration_ns"] > 0 else 0.0
                for r in subset
            ]
            out[key] = {
                "mean_share": sum(ratios) / len(ratios),
                "median_share": median(ratios),
            }
        return out

    # Per-worker queueing / sibling-batch visibility (reconciliation for #2):
    # for each worker, measure max single batch duration and p99 inter-batch
    # gap between consecutive batches on different connections of the same worker.
    by_worker: dict[int, list[dict[str, int]]] = {}
    for r in sorted_recs:
        by_worker.setdefault(r["worker_id"], []).append(r)
    sibling_block_durations_ns: list[int] = []
    for w_recs in by_worker.values():
        w_recs.sort(key=lambda r: r["start_ns"])
        for prev, cur in zip(w_recs, w_recs[1:]):
            if prev["conn_id"] != cur["conn_id"]:
                sibling_block_durations_ns.append(prev["duration_ns"])
    sibling_block_p99_us = (
        sorted(sibling_block_durations_ns)[
            len(sibling_block_durations_ns) - max(1, math.ceil(0.01 * len(sibling_block_durations_ns)))
        ]
        / 1000.0
        if sibling_block_durations_ns
        else 0.0
    )

    p99_slow = share_stats(p99_tail, "slow_path_hits")
    all_slow = share_stats(sorted_recs, "slow_path_hits")
    p99_overlap = overlap_stats(p99_tail)
    all_overlap = overlap_stats(sorted_recs)
    p99_overlap_wait = overlap_with_wait_stats(p99_tail)
    all_overlap_wait = overlap_with_wait_stats(sorted_recs)
    p99_conc = share_stats(p99_tail, "evict_concurrent_steps")
    all_conc = share_stats(sorted_recs, "evict_concurrent_steps")
    p99_skip = share_stats(p99_tail, "skipped_aof_tickets")
    all_skip = share_stats(sorted_recs, "skipped_aof_tickets")

    p99_waits = wait_shares(p99_tail)
    all_waits = wait_shares(sorted_recs)

    h2a_verdict: str | None = None
    h2b_verdict: str | None = None
    if is_evict_cell:
        has_slow_path = len(slow_intervals) > 0
        tx_w_med = p99_waits["tx_gate_write_wait_ns"]["median_share"]
        tx_r_med = p99_waits["tx_gate_read_wait_ns"]["median_share"]
        # Exact H2a rule matched verbatim to prereg §4:
        # CONSISTENT requires slow_path_hits > 0 in the run AND wait evidence
        # (tx_gate_read_wait_ns + tx_gate_write_wait_ns >= 5% of duration_ns)
        # in the overlapping tail batches; overlap without wait is not evidence.
        if p99_overlap["ci95"][1] < 0.05 and tx_w_med < 0.05 and tx_r_med < 0.05:
            h2a_verdict = "FALSIFIED"
        elif has_slow_path and (
            (
                p99_overlap_wait["ci95"][0] > all_overlap_wait["ci95"][1]
                and p99_overlap_wait["ci95"][0] >= 0.10
            )
            or (
                (tx_r_med >= 0.10 or tx_w_med >= 0.10)
                and p99_overlap_wait["ci95"][0] >= 0.05
            )
        ):
            h2a_verdict = "CONSISTENT_WITH_H2A"
        else:
            h2a_verdict = "INCONCLUSIVE"

        if p99_conc["ci95"][0] >= 0.50 and p99_skip["ci95"][0] >= 0.50:
            h2b_verdict = "CONSISTENT_WITH_H2B"
        elif p99_conc["ci95"][1] < 0.10 or p99_skip["ci95"][1] < 0.10:
            h2b_verdict = "FALSIFIED"
        else:
            h2b_verdict = "INCONCLUSIVE"

    reconciliation: dict[str, Any] = {
        "server_p99_us": p99_threshold_ns / 1000.0,
        "sibling_worker_batch_p99_us": sibling_block_p99_us,
        "client_batch_p99_us": client_batch_p99_us,
        "client_minus_server_p99_us": (
            (client_batch_p99_us - p99_threshold_ns / 1000.0)
            if client_batch_p99_us is not None
            else None
        ),
    }

    return {
        "n_batches": n_all,
        "n_p99_target": n_p99_target,
        "n_p99": n_p99,
        "p50_duration_ns": p50_ns,
        "p99_threshold_ns": p99_threshold_ns,
        "reconciliation": reconciliation,
        "p99_slow_path_share": p99_slow,
        "all_slow_path_share": all_slow,
        "p99_slow_path_overlap_share": p99_overlap,
        "all_slow_path_overlap_share": all_overlap,
        "p99_slow_path_overlap_with_wait_share": p99_overlap_wait,
        "all_slow_path_overlap_with_wait_share": all_overlap_wait,
        "p99_concurrent_evict_share": p99_conc,
        "all_concurrent_evict_share": all_conc,
        "p99_skipped_ticket_share": p99_skip,
        "all_skipped_ticket_share": all_skip,
        "p99_wait_shares": p99_waits,
        "all_wait_shares": all_waits,
        "h2a_verdict": h2a_verdict,
        "h2b_verdict": h2b_verdict,
    }


def _extract_qps_and_p99(raw_path: pathlib.Path) -> tuple[float, float]:
    if not raw_path.is_file():
        raise ValueError(f"missing timed raw file: {raw_path}")
    data = json.loads(raw_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"malformed timed raw JSON: {raw_path}")
    if "error_replies" not in data:
        raise ValueError(f"missing error_replies in {raw_path}")
    if int(data["error_replies"]) != 0:
        raise ValueError(f"non-zero error_replies in {raw_path}: {data.get('error_replies')}")
    raw_reps = data.get("replicates_qps")
    if isinstance(raw_reps, list) and raw_reps:
        reps = [float(x) for x in raw_reps]
        if any(not math.isfinite(x) or x <= 0.0 for x in reps):
            raise ValueError(f"invalid replicates_qps in {raw_path}: {reps}")
        qps = sum(reps) / len(reps)
    else:
        qps = data.get("qps_mean")
        if (
            not isinstance(qps, (int, float))
            or isinstance(qps, bool)
            or not math.isfinite(qps)
            or qps <= 0.0
        ):
            raise ValueError(f"missing or invalid replicates_qps/qps_mean in {raw_path}")
        qps = float(qps)
    p99 = data.get("batch_p99_us_mean")
    if p99 is None:
        p99 = data.get("p99_us_mean")
    if (
        not isinstance(p99, (int, float))
        or isinstance(p99, bool)
        or not math.isfinite(p99)
        or p99 < 0.0
    ):
        raise ValueError(f"missing or invalid batch_p99_us_mean in {raw_path}")
    return float(qps), float(p99)


def analyze_timed_raw_dir(raw_dir: pathlib.Path, blocks: int) -> dict[str, Any]:
    """Computes B-block paired t 95% CIs for main/parent and main_null/main
    directly from raw artifacts (AGENTS.md §8.2). Fails closed if any cell
    violates main_null/main in [0.96, 1.04]."""
    out: dict[str, Any] = {}
    invalid_null_cells: list[str] = []
    for cell in ALL_CELLS:
        null_ratios: list[float] = []
        main_vs_parent_ratios: list[float] = []
        main_p99s: list[float] = []
        parent_p99s: list[float] = []
        for b in range(blocks):
            m_qps, m_p99 = _extract_qps_and_p99(raw_dir / "main" / f"block_{b}" / f"{cell}.json")
            n_qps, _ = _extract_qps_and_p99(raw_dir / "main_null" / f"block_{b}" / f"{cell}.json")
            p_qps, p_p99 = _extract_qps_and_p99(raw_dir / "parent" / f"block_{b}" / f"{cell}.json")
            null_ratios.append(n_qps / m_qps)
            main_vs_parent_ratios.append(m_qps / p_qps)
            main_p99s.append(m_p99)
            parent_p99s.append(p_p99)
        null_ci = paired_block_t_ci95(null_ratios)
        mvp_ci = paired_block_t_ci95(main_vs_parent_ratios)
        null_ok = null_ci["ci95"][0] >= 0.96 and null_ci["ci95"][1] <= 1.04
        if not null_ok:
            invalid_null_cells.append(cell)
        out[cell] = {
            "status": "OK" if null_ok else "INVALID_NULL",
            "main_null_over_main": null_ci,
            "main_over_parent": mvp_ci,
            "main_client_p99_us_mean": sum(main_p99s) / len(main_p99s),
            "parent_client_p99_us_mean": sum(parent_p99s) / len(parent_p99s),
        }
    return {"cells": out, "invalid_null_cells": invalid_null_cells}


def classify_h3_new(
    nopressure_summary: dict[str, Any],
    timed_nopressure: dict[str, Any] | None,
) -> dict[str, Any]:
    aw = nopressure_summary["all_wait_shares"]
    combined_wait_share = (
        aw["buf_mutex_wait_ns"]["mean_share"]
        + aw["aof_cond_wait_ns"]["mean_share"]
        + aw["io_mutex_wait_ns"]["mean_share"]
    )
    if timed_nopressure is None:
        return {
            "verdict": "UNTIMED_WAIT_SHARE_ONLY",
            "combined_aof_wait_share": combined_wait_share,
            "note": "19321a0 lacks diag-batch-telemetry; absolute main_diag wait share reported without parent telemetry baseline",
        }
    mvp = timed_nopressure["main_over_parent"]
    point = mvp["point"]
    ci95 = mvp["ci95"]
    if ci95[0] >= 0.96:
        verdict = "NO_SLOWDOWN_POST_REDESIGN_D"
        threshold = 0.0
    else:
        slowdown_frac = max(0.0, (1.0 / point) - 1.0)
        threshold = 0.25 * slowdown_frac
        verdict = (
            "CONSISTENT_WITH_H3_NEW"
            if combined_wait_share >= threshold
            else "FALSIFIED"
        )
    return {
        "verdict": verdict,
        "timed_main_over_parent_point": point,
        "timed_main_over_parent_ci95": ci95,
        "combined_aof_wait_share": combined_wait_share,
        "threshold_25pct_of_slowdown": threshold,
        "note": "19321a0 lacks diag-batch-telemetry; H3-new compares absolute main_diag (buf_mutex+aof_cond+io_mutex) wait share against 25% of observed slowdown",
    }


def analyze_observer_effect(obs_dir: pathlib.Path) -> dict[str, Any]:
    """Descriptive observer-effect comparison (main_diag vs main, built with
    identical RUSTFLAGS, no pass/fail threshold). Sets non-gating
    observer_overhead_disclosure_required iff qps_ratio_diag_over_main < 0.95."""
    m_qps, m_p99 = _extract_qps_and_p99(obs_dir / "main.json")
    d_qps, d_p99 = _extract_qps_and_p99(obs_dir / "main_diag.json")
    qps_ratio = d_qps / m_qps
    return {
        "cell": NOPRESSURE_CELL,
        "main_qps_mean": m_qps,
        "main_diag_qps_mean": d_qps,
        "qps_ratio_diag_over_main": qps_ratio,
        "observer_overhead_disclosure_required": qps_ratio < 0.95,
        "main_p99_us_mean": m_p99,
        "main_diag_p99_us_mean": d_p99,
        "p99_ratio_diag_over_main": (d_p99 / m_p99) if m_p99 > 0.0 else None,
        "note": "descriptive observer-effect check (identical RUSTFLAGS); non-gating observer_overhead_disclosure_required flags qps_ratio < 0.95",
    }


def check_host_snapshots(
    path: pathlib.Path,
    max_foreign_cpu_pct: float,
    min_free_gib: float,
    max_pre_loadavg_1m: float = 8.0,
) -> dict[str, Any]:
    """Strict §8.11 host-snapshot validation: requires pre, mid, and post
    phases; missing or non-numeric fields fail closed (dirty/UNRUN). Checks
    foreign CPU and free disk on every snapshot and loadavg_1m on idle pre
    snapshots (mid/post follow active 16-vCPU runs where EWMA
    loadavg reflects the just-finished benchmark rather than foreign load)."""
    if not path.is_file():
        raise ValueError(f"missing host snapshots file: {path}")
    count = 0
    dirty = 0
    max_load = 0.0
    phases_seen: set[str] = set()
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
            if not isinstance(snap, dict):
                raise ValueError(f"{path}:{lineno}: expected JSON object")
            count += 1
            f_cpu = snap.get("max_foreign_cpu_pct")
            free_gib = snap.get("free_gib")
            load_1m = snap.get("loadavg_1m")
            dirty_flag = snap.get("dirty")
            phase = snap.get("phase", "")
            if isinstance(phase, str) and phase:
                phases_seen.add(phase)

            is_dirty = False
            if (
                not isinstance(f_cpu, (int, float))
                or isinstance(f_cpu, bool)
                or not math.isfinite(f_cpu)
            ):
                is_dirty = True
                violations.append(f"line {lineno}: missing/non-numeric max_foreign_cpu_pct={f_cpu!r}")
            elif f_cpu > max_foreign_cpu_pct:
                is_dirty = True
                violations.append(f"line {lineno}: max_foreign_cpu_pct={f_cpu} > {max_foreign_cpu_pct}")

            if (
                not isinstance(free_gib, (int, float))
                or isinstance(free_gib, bool)
                or not math.isfinite(free_gib)
            ):
                is_dirty = True
                violations.append(f"line {lineno}: missing/non-numeric free_gib={free_gib!r}")
            elif free_gib < min_free_gib:
                is_dirty = True
                violations.append(f"line {lineno}: free_gib={free_gib} < {min_free_gib}")

            if (
                not isinstance(load_1m, (int, float))
                or isinstance(load_1m, bool)
                or not math.isfinite(load_1m)
                or load_1m < 0.0
            ):
                is_dirty = True
                violations.append(f"line {lineno}: missing/non-numeric loadavg_1m={load_1m!r}")
            else:
                if load_1m > max_load:
                    max_load = float(load_1m)
                if phase == "pre" and load_1m > max_pre_loadavg_1m:
                    is_dirty = True
                    violations.append(
                        f"line {lineno}: pre-run loadavg_1m={load_1m} > {max_pre_loadavg_1m}"
                    )

            if not isinstance(dirty_flag, bool):
                is_dirty = True
                violations.append(f"line {lineno}: missing/non-bool dirty={dirty_flag!r}")
            elif dirty_flag:
                is_dirty = True
                violations.append(f"line {lineno}: snapshot marked dirty")

            if is_dirty:
                dirty += 1
    if count == 0:
        raise ValueError(f"empty host snapshots file: {path}")
    missing_phases = sorted({"pre", "mid", "post"} - phases_seen)
    if missing_phases:
        violations.append(f"missing required snapshot phase(s): {missing_phases}")
    return {
        "ok": dirty == 0 and not missing_phases,
        "count": count,
        "dirty_count": dirty,
        "phases_seen": sorted(phases_seen),
        "missing_phases": missing_phases,
        "max_loadavg_1m": max_load,
        "violations": violations,
    }


def recompute_p99_tail_dir(
    p99_dir: pathlib.Path,
    compare_json: pathlib.Path | None = None,
) -> dict[str, Any]:
    """Recomputes p99-tail shares and wait shares from committed per-cell
    gzipped p99-tail NDJSON files (`<cell>.p99.ndjson.gz`). Note: all-batch
    shares (`all_*`) and cross-worker overlap against non-p99 slow-path
    batches require the full per-batch NDJSONs held out of the repository
    (with SHA-256 digests recorded in SHA256SUMS)."""
    expected = (
        json.loads(compare_json.read_text(encoding="utf-8"))
        if compare_json is not None
        else None
    )
    out: dict[str, Any] = {}
    for cell in ALL_CELLS:
        gz_path = p99_dir / f"{cell}.p99.ndjson.gz"
        if not gz_path.is_file():
            raise ValueError(f"missing p99-tail file: {gz_path}")
        recs: list[dict[str, int]] = []
        with gzip.open(gz_path, "rt", encoding="utf-8") as fh:
            for lineno, raw in enumerate(fh, start=1):
                line = raw.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if not isinstance(obj, dict):
                    raise ValueError(f"{gz_path}:{lineno}: expected JSON object")
                rec = {field: int(obj[field]) for field in REQUIRED_BATCH_FIELDS}
                if rec["duration_ns"] != rec["end_ns"] - rec["start_ns"]:
                    raise ValueError(f"{gz_path}:{lineno}: duration_ns mismatch")
                recs.append(rec)
        if not recs:
            raise ValueError(f"empty p99-tail file: {gz_path}")
        n_p99 = len(recs)
        threshold_ns = min(r["duration_ns"] for r in recs)

        def _share(pred_key: str) -> dict[str, Any]:
            k = sum(1 for r in recs if r[pred_key] > 0)
            return wilson_ci95(k, n_p99)

        waits: dict[str, dict[str, float]] = {}
        for key in WAIT_FIELDS:
            ratios = [
                (r[key] / r["duration_ns"]) if r["duration_ns"] > 0 else 0.0
                for r in recs
            ]
            waits[key] = {
                "mean_share": sum(ratios) / len(ratios),
                "median_share": median(ratios),
            }

        cell_res = {
            "n_p99": n_p99,
            "p99_threshold_ns": threshold_ns,
            "p99_slow_path_share": _share("slow_path_hits"),
            "p99_concurrent_evict_share": _share("evict_concurrent_steps"),
            "p99_skipped_ticket_share": _share("skipped_aof_tickets"),
            "p99_wait_shares": waits,
        }
        if expected is not None:
            exp_cell = expected["cells"][cell]
            if cell_res["n_p99"] != exp_cell["n_p99"]:
                raise ValueError(
                    f"{cell}: n_p99 mismatch ({cell_res['n_p99']} vs {exp_cell['n_p99']})"
                )
            if cell_res["p99_threshold_ns"] != exp_cell["p99_threshold_ns"]:
                raise ValueError(
                    f"{cell}: p99_threshold_ns mismatch ({cell_res['p99_threshold_ns']} vs {exp_cell['p99_threshold_ns']})"
                )
            for s_key in (
                "p99_slow_path_share",
                "p99_concurrent_evict_share",
                "p99_skipped_ticket_share",
            ):
                if cell_res[s_key]["k"] != exp_cell[s_key]["k"] or cell_res[s_key]["n"] != exp_cell[s_key]["n"]:
                    raise ValueError(f"{cell}: {s_key} mismatch")
            for w_key in WAIT_FIELDS:
                for stat in ("mean_share", "median_share"):
                    got = cell_res["p99_wait_shares"][w_key][stat]
                    exp = exp_cell["p99_wait_shares"][w_key][stat]
                    if not math.isclose(got, exp, rel_tol=1e-9, abs_tol=1e-12):
                        raise ValueError(f"{cell}: {w_key}.{stat} mismatch ({got} vs {exp})")
        out[cell] = cell_res
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Analyze #117 per-batch telemetry NDJSON.")
    parser.add_argument("--verify-p99-tail-dir", type=pathlib.Path, default=None)
    parser.add_argument("--compare-json", type=pathlib.Path, default=None)
    parser.add_argument("--telemetry-dir", type=pathlib.Path, default=None)
    parser.add_argument("--snapshots-jsonl", type=pathlib.Path, default=None)
    parser.add_argument("--out-json", type=pathlib.Path, default=None)
    parser.add_argument("--timed-raw-dir", type=pathlib.Path, default=None)
    parser.add_argument("--observer-dir", type=pathlib.Path, default=None)
    parser.add_argument("--blocks", type=int, default=4)
    parser.add_argument("--windows-json", type=pathlib.Path, default=None)
    parser.add_argument("--min-batches", type=int, default=1000)
    parser.add_argument("--max-foreign-cpu-pct", type=float, default=50.0)
    parser.add_argument("--min-free-gib", type=float, default=20.0)
    parser.add_argument("--max-pre-loadavg-1m", type=float, default=8.0)
    parser.add_argument("--scratch", action="store_true")
    args = parser.parse_args(argv)

    if args.verify_p99_tail_dir is not None:
        recomputed = recompute_p99_tail_dir(args.verify_p99_tail_dir, args.compare_json)
        if args.out_json is not None:
            args.out_json.parent.mkdir(parents=True, exist_ok=True)
            args.out_json.write_text(json.dumps(recomputed, indent=2) + "\n", encoding="utf-8")
        print(f"[analyze_issue117_diag] verified p99_tail cells={len(recomputed)} match={args.compare_json is not None}")
        return 0

    if args.telemetry_dir is None or args.snapshots_jsonl is None or args.out_json is None:
        parser.error("--telemetry-dir, --snapshots-jsonl, and --out-json are required unless --verify-p99-tail-dir is set")

    errors: list[str] = []
    snaps: dict[str, Any] | None = None
    timed_reanchor: dict[str, Any] | None = None
    observer_effect: dict[str, Any] | None = None
    cells: dict[str, Any] = {}
    h3_new: dict[str, Any] | None = None

    try:
        snaps = check_host_snapshots(
            args.snapshots_jsonl,
            args.max_foreign_cpu_pct,
            args.min_free_gib,
            args.max_pre_loadavg_1m,
        )
        if not snaps["ok"]:
            errors.append(
                f"invalid/dirty host snapshots ({snaps['dirty_count']}/{snaps['count']}, missing_phases={snaps['missing_phases']})"
            )

        if not args.scratch and args.timed_raw_dir is None:
            errors.append(
                "--timed-raw-dir is required for non-scratch runs (cannot return COMPLETE without Phase A null-control verification)"
            )

        windows: dict[str, dict[str, int]] = {}
        if args.windows_json is not None:
            w_raw = json.loads(args.windows_json.read_text(encoding="utf-8"))
            if not isinstance(w_raw, dict):
                raise ValueError(f"malformed windows JSON (expected object): {args.windows_json}")
            for cname, wobj in w_raw.items():
                windows[cname] = {k: int(v) for k, v in wobj.items()}
            missing_win_cells = [c for c in ALL_CELLS if c not in windows]
            if missing_win_cells:
                raise ValueError(
                    f"--windows-json missing required cell entries: {missing_win_cells}"
                )

        if args.timed_raw_dir is not None:
            timed_reanchor = analyze_timed_raw_dir(args.timed_raw_dir, args.blocks)
            if timed_reanchor["invalid_null_cells"]:
                errors.append(
                    f"INVALID_NULL cells in timed re-anchor: {timed_reanchor['invalid_null_cells']}"
                )

        if args.observer_dir is not None:
            observer_effect = analyze_observer_effect(args.observer_dir)

        if not errors:
            for cell in ALL_CELLS:
                ndjson_path = args.telemetry_dir / f"{cell}.ndjson"
                recs, load_stats = load_ndjson_batches(
                    ndjson_path, args.min_batches, windows.get(cell)
                )
                client_p99 = (
                    timed_reanchor["cells"][cell]["main_client_p99_us_mean"]
                    if timed_reanchor is not None
                    else None
                )
                summary = summarize_batches(
                    recs,
                    is_evict_cell=(cell != NOPRESSURE_CELL),
                    client_batch_p99_us=client_p99,
                )
                summary["load_stats"] = load_stats
                cells[cell] = summary

            timed_np = (
                timed_reanchor["cells"][NOPRESSURE_CELL]
                if timed_reanchor is not None
                else None
            )
            h3_new = classify_h3_new(cells[NOPRESSURE_CELL], timed_np)
    except Exception as exc:
        errors.append(str(exc))

    if errors:
        # Fail closed: emit NO hypothesis verdicts when status == UNRUN.
        result: dict[str, Any] = {
            "status": "UNRUN",
            "errors": errors,
            "host_snapshots": snaps,
            "timed_reanchor": None,
            "observer_effect": None,
            "cells": {},
            "h3_new": None,
        }
    else:
        result = {
            "status": "SCRATCH" if args.scratch else "COMPLETE",
            "errors": [],
            "host_snapshots": snaps,
            "timed_reanchor": timed_reanchor,
            "observer_effect": observer_effect,
            "cells": cells,
            "h3_new": h3_new,
        }

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")

    if result["status"] == "UNRUN":
        print(f"[analyze_issue117_diag] status=UNRUN errors={result['errors']}", file=sys.stderr)
        return 1
    print(f"[analyze_issue117_diag] status={result['status']} cells={len(result['cells'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
