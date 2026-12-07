#!/usr/bin/env python3
"""Unit tests for scripts/analyze_issue117_diag.py."""

import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import analyze_issue117_diag as mod


def _make_batch(
    duration_ns: int,
    slow_path_hits: int = 0,
    tx_write_ns: int = 0,
    buf_ns: int = 100,
    io_ns: int = 100,
    skipped: int = 0,
    evict_steps: int = 0,
) -> dict:
    return {
        "worker_id": 0,
        "conn_id": 1,
        "start_ns": 1000,
        "end_ns": 1000 + duration_ns,
        "duration_ns": duration_ns,
        "cmds": 16,
        "slow_path_hits": slow_path_hits,
        "tx_gate_read_wait_ns": 50,
        "tx_gate_write_wait_ns": tx_write_ns,
        "buf_mutex_wait_ns": buf_ns,
        "io_mutex_wait_ns": io_ns,
        "skipped_aof_tickets": skipped,
        "evict_concurrent_steps": evict_steps,
    }


def _write_ndjson(path: pathlib.Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


class TestAnalyzeIssue117Diag(unittest.TestCase):
    def test_wilson_ci95_pinned_reference(self) -> None:
        # Reference: Wilson 95% CI for k=50, n=100, z=1.959963984540054 -> [0.4038315, 0.5961685]
        res = mod.wilson_ci95(50, 100)
        self.assertAlmostEqual(res["point"], 0.5, places=6)
        self.assertAlmostEqual(res["ci95"][0], 0.4038315, places=5)
        self.assertAlmostEqual(res["ci95"][1], 0.5961685, places=5)
        # Boundary k=0, n=100 -> lower bound 0.0, upper bound ~0.03699
        zero = mod.wilson_ci95(0, 100)
        self.assertEqual(zero["ci95"][0], 0.0)
        self.assertAlmostEqual(zero["ci95"][1], 0.03699, places=4)

    def test_h2a_consistent_when_slow_path_enriched_in_p99(self) -> None:
        # 990 fast batches (no slow path) + 10 slow p99 batches (all with slow_path_hits=1)
        rows = [_make_batch(10_000, slow_path_hits=0) for _ in range(990)]
        rows += [
            _make_batch(5_000_000, slow_path_hits=1, tx_write_ns=4_000_000)
            for _ in range(10)
        ]
        summary = mod.summarize_batches(rows)
        self.assertEqual(summary["n_batches"], 1000)
        self.assertEqual(summary["n_p99"], 10)
        self.assertEqual(summary["h2a_verdict"], "CONSISTENT_WITH_H2A")
        self.assertEqual(summary["p99_slow_path_share"]["k"], 10)

    def test_h2a_falsified_and_h2b_consistent(self) -> None:
        # 10,000 batches so n_p99 = 100 -> k=0 gives Wilson upper bound ~0.037 < 0.05
        rows = [_make_batch(10_000, slow_path_hits=0) for _ in range(9900)]
        rows += [
            _make_batch(
                5_000_000,
                slow_path_hits=0,
                tx_write_ns=0,
                skipped=3,
                evict_steps=4,
            )
            for _ in range(100)
        ]
        summary = mod.summarize_batches(rows)
        self.assertEqual(summary["h2a_verdict"], "FALSIFIED")
        self.assertEqual(summary["h2b_verdict"], "CONSISTENT_WITH_H2B")

    def test_cli_complete_and_fail_closed_on_dirty_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            tdir = root / "telemetry"
            tdir.mkdir()
            for cell in mod.ALL_CELLS:
                rows = [_make_batch(20_000, buf_ns=1_000, io_ns=1_000) for _ in range(100)]
                _write_ndjson(tdir / f"{cell}.ndjson", rows)

            snaps = root / "snapshots.jsonl"
            snaps.write_text(
                json.dumps({"max_foreign_cpu_pct": 2.0, "free_gib": 70.0, "dirty": False}) + "\n",
                encoding="utf-8",
            )
            out_json = root / "out.json"
            rc = mod.main(
                [
                    "--telemetry-dir",
                    str(tdir),
                    "--snapshots-jsonl",
                    str(snaps),
                    "--out-json",
                    str(out_json),
                    "--min-batches",
                    "100",
                    "--nopressure-ratio-point",
                    "0.99",
                    "--nopressure-ratio-lo",
                    "0.97",
                    "--nopressure-ratio-hi",
                    "1.01",
                ]
            )
            self.assertEqual(rc, 0)
            data = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "COMPLETE")
            self.assertEqual(data["h3_new"]["verdict"], "NO_SLOWDOWN_POST_REDESIGN_D")

            # Dirty host snapshot must fail closed with UNRUN and non-zero exit.
            snaps.write_text(
                json.dumps({"max_foreign_cpu_pct": 75.0, "free_gib": 70.0, "dirty": True}) + "\n",
                encoding="utf-8",
            )
            rc_dirty = mod.main(
                [
                    "--telemetry-dir",
                    str(tdir),
                    "--snapshots-jsonl",
                    str(snaps),
                    "--out-json",
                    str(out_json),
                    "--min-batches",
                    "100",
                ]
            )
            self.assertEqual(rc_dirty, 1)
            data_dirty = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data_dirty["status"], "UNRUN")


if __name__ == "__main__":
    unittest.main()
