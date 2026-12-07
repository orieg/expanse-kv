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
    start_ns: int = 1_000,
    worker_id: int = 0,
    conn_id: int = 1,
    cmds: int = 16,
    slow_path_hits: int = 0,
    tx_read_ns: int = 50,
    tx_write_ns: int = 0,
    key_gate_ns: int = 20,
    buf_ns: int = 100,
    cond_ns: int = 0,
    io_ns: int = 100,
    skipped: int = 0,
    evict_steps: int = 0,
) -> dict:
    return {
        "worker_id": worker_id,
        "conn_id": conn_id,
        "start_ns": start_ns,
        "end_ns": start_ns + duration_ns,
        "duration_ns": duration_ns,
        "cmds": cmds,
        "slow_path_hits": slow_path_hits,
        "tx_gate_read_wait_ns": tx_read_ns,
        "tx_gate_write_wait_ns": tx_write_ns,
        "aof_key_gate_wait_ns": key_gate_ns,
        "buf_mutex_wait_ns": buf_ns,
        "aof_cond_wait_ns": cond_ns,
        "io_mutex_wait_ns": io_ns,
        "skipped_aof_tickets": skipped,
        "evict_concurrent_steps": evict_steps,
    }


def _write_ndjson(
    path: pathlib.Path,
    rows: list[dict],
    dropped_records: int = 0,
    include_meta: bool = True,
) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
        if include_meta:
            fh.write(
                json.dumps(
                    {
                        "_meta": True,
                        "written_records": len(rows),
                        "dropped_records": dropped_records,
                    }
                )
                + "\n"
            )


class TestAnalyzeIssue117Diag(unittest.TestCase):
    def test_wilson_ci95_pinned_reference(self) -> None:
        res = mod.wilson_ci95(50, 100)
        self.assertAlmostEqual(res["point"], 0.5, places=6)
        self.assertAlmostEqual(res["ci95"][0], 0.4038315, places=5)
        self.assertAlmostEqual(res["ci95"][1], 0.5961685, places=5)
        zero = mod.wilson_ci95(0, 100)
        self.assertEqual(zero["ci95"][0], 0.0)
        self.assertAlmostEqual(zero["ci95"][1], 0.03699, places=4)

    def test_h2a_catches_tx_gate_read_wait_victims_without_slow_path_hits(self) -> None:
        """BLOCKER #1 fail-before/pass-after regression test:
        100 x 5 ms tail batches with 98% tx_gate_read_wait_ns and slow_path_hits=0
        overlapping a concurrent worker's slow-path batch MUST NOT be classified
        FALSIFIED (on 44f3505 this returned FALSIFIED)."""
        rows = [
            _make_batch(10_000, start_ns=1_000_000 + i * 20_000, worker_id=0, conn_id=1)
            for i in range(9895)
        ]
        # 5 slow-path writers on worker 2 overlapping the 100 victim batches on worker 1
        for i in range(5):
            t0 = 500_000_000 + i * 200_000_000
            rows.append(
                _make_batch(
                    5_000_000,
                    start_ns=t0,
                    worker_id=2,
                    conn_id=3,
                    slow_path_hits=1,
                    tx_write_ns=4_500_000,
                )
            )
            for v in range(20):
                rows.append(
                    _make_batch(
                        5_000_000,
                        start_ns=t0 + v * 1_000,
                        worker_id=1,
                        conn_id=2,
                        slow_path_hits=0,
                        tx_read_ns=4_900_000,
                    )
                )
        summary = mod.summarize_batches(rows, is_evict_cell=True)
        self.assertNotEqual(summary["h2a_verdict"], "FALSIFIED")
        self.assertEqual(summary["h2a_verdict"], "CONSISTENT_WITH_H2A")
        self.assertEqual(summary["p99_slow_path_overlap_share"]["k"], summary["n_p99"])

    def test_h2a_falsified_and_h2b_consistent(self) -> None:
        rows = [_make_batch(10_000, start_ns=i * 20_000) for i in range(9900)]
        rows += [
            _make_batch(
                5_000_000,
                start_ns=300_000_000 + i * 10_000_000,
                slow_path_hits=0,
                tx_read_ns=50,
                tx_write_ns=0,
                skipped=3,
                evict_steps=4,
            )
            for i in range(100)
        ]
        summary = mod.summarize_batches(rows, is_evict_cell=True)
        self.assertEqual(summary["h2a_verdict"], "FALSIFIED")
        self.assertEqual(summary["h2b_verdict"], "CONSISTENT_WITH_H2B")

    def test_fail_closed_on_dropped_records_duration_mismatch_and_empty_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            # 1. dropped_records > 0 -> ValueError
            p_drop = root / "drop.ndjson"
            _write_ndjson(p_drop, [_make_batch(10_000) for _ in range(10)], dropped_records=3)
            with self.assertRaises(ValueError):
                mod.load_ndjson_batches(p_drop, min_batches=5)

            # 2. duration_ns != end_ns - start_ns -> ValueError
            p_bad_dur = root / "bad_dur.ndjson"
            bad_row = _make_batch(10_000)
            bad_row["duration_ns"] = 9999
            _write_ndjson(p_bad_dur, [bad_row])
            with self.assertRaises(ValueError):
                mod.load_ndjson_batches(p_bad_dur, min_batches=1)

            # 3. {} host snapshot must be treated as dirty (not clean!)
            snaps = root / "empty_obj.jsonl"
            snaps.write_text("{}\n", encoding="utf-8")
            res = mod.check_host_snapshots(snaps, 50.0, 20.0)
            self.assertFalse(res["ok"])
            self.assertEqual(res["dirty_count"], 1)

    def test_cli_timed_raw_reanchor_and_unrun_omits_verdicts(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            tdir = root / "telemetry"
            tdir.mkdir()
            rdir = root / "raw"
            for cell in mod.ALL_CELLS:
                # Include 2 zero-cmd batches that must be filtered out
                rows = [_make_batch(5_000, cmds=0) for _ in range(2)]
                rows += [_make_batch(20_000, start_ns=i * 30_000, buf_ns=1_000, io_ns=1_000) for i in range(100)]
                _write_ndjson(tdir / f"{cell}.ndjson", rows)
                for arm, qps, p99 in (("main", 500_000.0, 1200.0), ("main_null", 501_000.0, 1205.0), ("parent", 505_000.0, 1180.0)):
                    for b in range(4):
                        p = rdir / arm / f"block_{b}" / f"{cell}.json"
                        p.parent.mkdir(parents=True, exist_ok=True)
                        p.write_text(
                            json.dumps({"qps_mean": qps + b * 100.0, "p99_us_mean": p99, "error_replies": 0}),
                            encoding="utf-8",
                        )

            snaps = root / "snapshots.jsonl"
            snaps.write_text(
                json.dumps({"phase": "pre", "max_foreign_cpu_pct": 2.0, "free_gib": 70.0, "loadavg_1m": 0.5, "dirty": False}) + "\n",
                encoding="utf-8",
            )
            out_json = root / "out.json"
            rc = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--timed-raw-dir", str(rdir),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc, 0)
            data = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "COMPLETE")
            self.assertIsNone(data["cells"][mod.NOPRESSURE_CELL]["h2a_verdict"])
            self.assertIsNone(data["cells"][mod.NOPRESSURE_CELL]["h2b_verdict"])
            self.assertEqual(data["cells"][mod.NOPRESSURE_CELL]["load_stats"]["filtered_zero_cmd_batches"], 2)
            self.assertEqual(data["h3_new"]["verdict"], "NO_SLOWDOWN_POST_REDESIGN_D")

            # Dirty snapshot -> UNRUN and NO hypothesis verdicts emitted.
            snaps.write_text(
                json.dumps({"phase": "pre", "max_foreign_cpu_pct": 75.0, "free_gib": 70.0, "loadavg_1m": 0.5, "dirty": True}) + "\n",
                encoding="utf-8",
            )
            rc_dirty = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--timed-raw-dir", str(rdir),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_dirty, 1)
            data_dirty = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data_dirty["status"], "UNRUN")
            self.assertEqual(data_dirty["cells"], {})
            self.assertIsNone(data_dirty["h3_new"])
            self.assertIsNone(data_dirty["timed_reanchor"])


if __name__ == "__main__":
    unittest.main()
