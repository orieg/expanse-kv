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
                rows += [_make_batch(20_000 + i, start_ns=i * 30_000, buf_ns=1_000, io_ns=1_000) for i in range(100)]
                _write_ndjson(tdir / f"{cell}.ndjson", rows)
                for arm, qps, p99 in (("main", 500_000.0, 1200.0), ("main_null", 501_000.0, 1205.0), ("parent", 505_000.0, 1180.0)):
                    for b in range(4):
                        p = rdir / arm / f"block_{b}" / f"{cell}.json"
                        p.parent.mkdir(parents=True, exist_ok=True)
                        p.write_text(
                            json.dumps(
                                {
                                    "replicates_qps": [qps + b * 100.0, qps + b * 100.0 + 50.0, qps + b * 100.0 - 50.0],
                                    "batch_p99_us_mean": p99,
                                    "error_replies": 0,
                                }
                            ),
                            encoding="utf-8",
                        )

            snaps = root / "snapshots.jsonl"
            snaps.write_text(
                "\n".join(
                    [
                        json.dumps({"phase": "pre", "max_foreign_cpu_pct": 2.0, "free_gib": 70.0, "loadavg_1m": 0.5, "dirty": False}),
                        json.dumps({"phase": "mid", "max_foreign_cpu_pct": 3.0, "free_gib": 70.0, "loadavg_1m": 4.2, "dirty": False}),
                        json.dumps({"phase": "post", "max_foreign_cpu_pct": 1.5, "free_gib": 70.0, "loadavg_1m": 1.1, "dirty": False}),
                    ]
                )
                + "\n",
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

    def test_h2a_rejects_zero_slow_path_and_overlap_without_wait(self) -> None:
        """Round 2 BLOCKER #1 fail-before/pass-after regression tests:
        (i) zero slow-path batches anywhere + 98% tx_gate_read_wait tail must
            NOT classify as CONSISTENT_WITH_H2A (failed on 73db09d).
        (ii) tail with 0 read/write wait co-timed with one 100 ms slow-path
            batch must NOT classify as CONSISTENT_WITH_H2A (failed on 73db09d).
        """
        recs_i = [
            _make_batch(
                10_000_000 if i >= 990 else 100_000,
                start_ns=i * 200_000,
                worker_id=i % 4,
                conn_id=i % 8,
                slow_path_hits=0,
                tx_read_ns=int(0.98 * 10_000_000) if i >= 990 else 0,
            )
            for i in range(1000)
        ]
        s_i = mod.summarize_batches(recs_i, is_evict_cell=True)
        self.assertEqual(s_i["h2a_verdict"], "INCONCLUSIVE")

        recs_ii = [
            _make_batch(
                10_000_000 if i >= 990 else 100_000,
                start_ns=(500_000_000 + (i - 990) * 1_000_000) if i >= 990 else (i * 200_000),
                worker_id=i % 4,
                conn_id=i % 8,
                slow_path_hits=0,
                tx_read_ns=0,
                tx_write_ns=0,
            )
            for i in range(999)
        ]
        recs_ii.append(
            _make_batch(
                100_000_000,
                start_ns=500_000_000,
                worker_id=0,
                conn_id=99,
                slow_path_hits=1,
                tx_read_ns=0,
                tx_write_ns=0,
            )
        )
        s_ii = mod.summarize_batches(recs_ii, is_evict_cell=True)
        self.assertEqual(s_ii["h2a_verdict"], "INCONCLUSIVE")

    def test_paired_block_t_ci95_pinned_reference(self) -> None:
        # Reference values for [0.90, 0.92, 0.88, 0.90] (n=4, df=3):
        # mean = 0.90, sample sd = sqrt(0.0008 / 3) = 0.01632993161855452,
        # se = sd / 2 = 0.00816496580927726,
        # scipy.stats.t.ppf(0.975, df=3) = 3.182446305284263,
        # half = 0.02598456556404462 -> [0.8740154344, 0.9259845656].
        res = mod.paired_block_t_ci95([0.90, 0.92, 0.88, 0.90])
        self.assertAlmostEqual(res["point"], 0.90, places=9)
        self.assertAlmostEqual(res["ci95"][0], 0.8740154344, places=6)
        self.assertAlmostEqual(res["ci95"][1], 0.9259845656, places=6)

    def test_h3_new_consistent_and_falsified(self) -> None:
        # Observed slowdown: point = 0.90 -> slowdown_frac = 1/0.9 - 1 = 0.111111,
        # 25% threshold = 0.027778.
        timed_np = {"main_over_parent": {"point": 0.90, "ci95": [0.88, 0.92]}}
        high_wait = mod.summarize_batches(
            [_make_batch(100_000 + i, start_ns=i * 100_000, buf_ns=1_000, cond_ns=2_000, io_ns=1_000) for i in range(100)],
            is_evict_cell=False,
        )
        h3_ok = mod.classify_h3_new(high_wait, timed_np)
        self.assertEqual(h3_ok["verdict"], "CONSISTENT_WITH_H3_NEW")

        low_wait = mod.summarize_batches(
            [_make_batch(100_000 + i, start_ns=i * 100_000, buf_ns=500, cond_ns=500, io_ns=500) for i in range(100)],
            is_evict_cell=False,
        )
        h3_false = mod.classify_h3_new(low_wait, timed_np)
        self.assertEqual(h3_false["verdict"], "FALSIFIED")

    def test_invalid_null_missing_timed_raw_missing_phase_written_mismatch_and_windows_observer(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            tdir = root / "telemetry"
            rdir = root / "timed_raw"
            odir = root / "observer_effect"
            tdir.mkdir()
            odir.mkdir()

            epoch_unix_ns = 1_700_000_000_000_000_000
            windows_data: dict[str, dict[str, int]] = {}
            for cell in mod.ALL_CELLS:
                # 5 early warmup records (start_ns 0..40_000) + 100 in-window records (1_000_000..)
                rows = [_make_batch(10_000 + i, start_ns=i * 10_000) for i in range(5)]
                rows += [_make_batch(20_000 + i, start_ns=1_000_000 + i * 30_000, buf_ns=1_000, io_ns=1_000) for i in range(100)]
                p_nd = tdir / f"{cell}.ndjson"
                lines = [json.dumps(r) for r in rows]
                lines.append(
                    json.dumps(
                        {
                            "_meta": True,
                            "written_records": len(rows),
                            "dropped_records": 0,
                            "epoch_unix_ns": epoch_unix_ns,
                        }
                    )
                )
                p_nd.write_text("\n".join(lines) + "\n", encoding="utf-8")
                windows_data[cell] = {
                    "start_unix_ns": epoch_unix_ns + 1_000_000,
                    "end_unix_ns": epoch_unix_ns + 10_000_000,
                }
                for arm, qps, p99 in (("main", 500_000.0, 1200.0), ("main_null", 501_000.0, 1205.0), ("parent", 505_000.0, 1180.0)):
                    for b in range(4):
                        p = rdir / arm / f"block_{b}" / f"{cell}.json"
                        p.parent.mkdir(parents=True, exist_ok=True)
                        p.write_text(
                            json.dumps(
                                {
                                    "replicates_qps": [qps + b * 100.0, qps + b * 100.0 + 50.0],
                                    "batch_p99_us_mean": p99,
                                    "error_replies": 0,
                                }
                            ),
                            encoding="utf-8",
                        )

            (odir / "main.json").write_text(
                json.dumps({"replicates_qps": [500_000.0, 502_000.0], "batch_p99_us_mean": 1200.0, "error_replies": 0}),
                encoding="utf-8",
            )
            (odir / "main_diag.json").write_text(
                json.dumps({"replicates_qps": [495_000.0, 497_000.0], "batch_p99_us_mean": 1210.0, "error_replies": 0}),
                encoding="utf-8",
            )
            w_path = root / "windows.json"
            w_path.write_text(json.dumps(windows_data), encoding="utf-8")

            snaps = root / "snapshots.jsonl"
            snaps.write_text(
                "\n".join(
                    [
                        json.dumps({"phase": "pre", "max_foreign_cpu_pct": 1.0, "free_gib": 70.0, "loadavg_1m": 0.5, "dirty": False}),
                        json.dumps({"phase": "mid", "max_foreign_cpu_pct": 2.0, "free_gib": 70.0, "loadavg_1m": 5.0, "dirty": False}),
                        json.dumps({"phase": "post", "max_foreign_cpu_pct": 1.0, "free_gib": 70.0, "loadavg_1m": 1.0, "dirty": False}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            out_json = root / "out.json"

            # Valid COMPLETE run with unix windows + observer_effect.
            rc_ok = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--timed-raw-dir", str(rdir),
                    "--observer-dir", str(odir),
                    "--windows-json", str(w_path),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_ok, 0)
            data_ok = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data_ok["status"], "COMPLETE")
            self.assertEqual(data_ok["cells"][mod.NOPRESSURE_CELL]["load_stats"]["filtered_outside_window_batches"], 5)
            self.assertAlmostEqual(data_ok["observer_effect"]["qps_ratio_diag_over_main"], 496_000.0 / 501_000.0, places=6)
            self.assertFalse(data_ok["observer_effect"]["observer_overhead_disclosure_required"])

            # High observer overhead (qps_ratio < 0.95) sets non-gating disclosure flag True.
            (odir / "main_diag.json").write_text(
                json.dumps({"replicates_qps": [460_000.0, 462_000.0], "batch_p99_us_mean": 1300.0, "error_replies": 0}),
                encoding="utf-8",
            )
            obs_hi = mod.analyze_observer_effect(odir)
            self.assertLess(obs_hi["qps_ratio_diag_over_main"], 0.95)
            self.assertTrue(obs_hi["observer_overhead_disclosure_required"])

            # Non-scratch without --timed-raw-dir -> UNRUN.
            rc_no_timed = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_no_timed, 1)
            self.assertEqual(json.loads(out_json.read_text(encoding="utf-8"))["status"], "UNRUN")

            # Missing mid/post snapshot phase -> UNRUN.
            snaps_only_pre = root / "snapshots_pre.jsonl"
            snaps_only_pre.write_text(
                json.dumps({"phase": "pre", "max_foreign_cpu_pct": 1.0, "free_gib": 70.0, "loadavg_1m": 0.5, "dirty": False}) + "\n",
                encoding="utf-8",
            )
            rc_missing_phase = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps_only_pre),
                    "--timed-raw-dir", str(rdir),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_missing_phase, 1)
            self.assertEqual(json.loads(out_json.read_text(encoding="utf-8"))["status"], "UNRUN")

            # INVALID_NULL (main_null/main = 1.15 > 1.04) -> UNRUN.
            for b in range(4):
                p = rdir / "main_null" / f"block_{b}" / f"{mod.NOPRESSURE_CELL}.json"
                p.write_text(
                    json.dumps({"replicates_qps": [575_000.0, 576_000.0], "batch_p99_us_mean": 1200.0, "error_replies": 0}),
                    encoding="utf-8",
                )
            rc_invalid_null = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--timed-raw-dir", str(rdir),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_invalid_null, 1)
            data_inv = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data_inv["status"], "UNRUN")
            self.assertEqual(data_inv["cells"], {})

            # _meta.written_records mismatch -> ValueError.
            bad_wr = root / "bad_wr.ndjson"
            bad_wr.write_text(
                json.dumps(_make_batch(10_000)) + "\n"
                + json.dumps({"_meta": True, "written_records": 99, "dropped_records": 0}) + "\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                mod.load_ndjson_batches(bad_wr, min_batches=1)

            # --windows-json missing a cell entry -> UNRUN.
            partial_win = root / "partial_windows.json"
            partial_win.write_text(
                json.dumps({mod.NOPRESSURE_CELL: windows_data[mod.NOPRESSURE_CELL]}),
                encoding="utf-8",
            )
            rc_partial_win = mod.main(
                [
                    "--telemetry-dir", str(tdir),
                    "--snapshots-jsonl", str(snaps),
                    "--timed-raw-dir", str(rdir),
                    "--windows-json", str(partial_win),
                    "--blocks", "4",
                    "--out-json", str(out_json),
                    "--min-batches", "100",
                ]
            )
            self.assertEqual(rc_partial_win, 1)
            self.assertEqual(json.loads(out_json.read_text(encoding="utf-8"))["status"], "UNRUN")

    def test_tie_inflated_p99_fails_loud_and_timer_floor_guards_short_batches(self) -> None:
        # Degenerate all-equal durations -> n_p99 == 100 > 2 * 1 -> ValueError.
        tied = [_make_batch(20_000, start_ns=i * 30_000) for i in range(100)]
        with self.assertRaises(ValueError):
            mod.summarize_batches(tied, is_evict_cell=True)

        # Short 10 us batches with 600 ns (6% share) < 5_000 ns absolute floor
        # co-timed with a slow-path batch must NOT count toward overlap_with_wait.
        short_recs = [
            _make_batch(
                10_000 + i,
                start_ns=1_000_000 + i * 1_000,
                worker_id=i % 4,
                conn_id=i % 8,
                slow_path_hits=0,
                tx_read_ns=600,
                tx_write_ns=0,
            )
            for i in range(999)
        ]
        short_recs.append(
            _make_batch(
                2_000_000,
                start_ns=1_000_000,
                worker_id=0,
                conn_id=99,
                slow_path_hits=1,
                tx_read_ns=0,
                tx_write_ns=0,
            )
        )
        s = mod.summarize_batches(short_recs, is_evict_cell=True)
        self.assertEqual(s["p99_slow_path_overlap_with_wait_share"]["k"], 0)
        self.assertEqual(s["h2a_verdict"], "INCONCLUSIVE")

    def test_verify_p99_tail_dir_recomputes_and_detects_mismatch(self) -> None:
        import gzip

        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            p99_dir = root / "p99_tail"
            p99_dir.mkdir()
            expected_cells: dict[str, dict] = {}
            for cell in mod.ALL_CELLS:
                recs = [
                    _make_batch(50_000 + i * 100, start_ns=i * 100_000, slow_path_hits=1 if i == 0 else 0, evict_steps=1, skipped=1, tx_read_ns=20_000)
                    for i in range(10)
                ]
                gz_path = p99_dir / f"{cell}.p99.ndjson.gz"
                with gzip.open(gz_path, "wt", encoding="utf-8") as fh:
                    for r in recs:
                        fh.write(json.dumps(r) + "\n")
                s = mod.summarize_batches(
                    [_make_batch(1_000 + i, start_ns=i * 10_000) for i in range(990)] + recs,
                    is_evict_cell=(cell != mod.NOPRESSURE_CELL),
                )
                expected_cells[cell] = s
            cmp_path = root / "expected.json"
            cmp_path.write_text(json.dumps({"cells": expected_cells}), encoding="utf-8")

            rc = mod.main(["--verify-p99-tail-dir", str(p99_dir), "--compare-json", str(cmp_path)])
            self.assertEqual(rc, 0)

            # Mutating expected n_p99 must fail loud.
            expected_cells[mod.NOPRESSURE_CELL]["n_p99"] += 1
            cmp_path.write_text(json.dumps({"cells": expected_cells}), encoding="utf-8")
            with self.assertRaises(ValueError):
                mod.recompute_p99_tail_dir(p99_dir, cmp_path)


if __name__ == "__main__":
    unittest.main()
