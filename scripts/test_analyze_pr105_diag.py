#!/usr/bin/env python3
"""Unit tests for scripts/analyze_pr105_diag.py."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_pr105_diag as ad


def _write_fixture(
    art_dir: str,
    slow_path_total: int = 0,
    cas_retries_total: int = 0,
    parent_wait_ns: int = 100_000_000,
    p105_wait_ns: int = 110_000_000,
    parent_elapsed_ns: int = 10_000_000_000,
    worker_threads: int = 8,
    omit_strace: bool = False,
) -> None:
    os.makedirs(os.path.join(art_dir, "strace"), exist_ok=True)
    os.makedirs(os.path.join(art_dir, "counters"), exist_ok=True)

    if not omit_strace:
        valid_strace = (
            "% time     seconds  usecs/call     calls    errors syscall\n"
            "------ ----------- ----------- --------- --------- ----------------\n"
            " 80.00    0.120000          12     10000           futex\n"
            " 20.00    0.030000           3     10000           write\n"
            "------ ----------- ----------- --------- --------- ----------------\n"
            "100.00    0.150000          15     20000           total\n"
        )
        for cell in ad.PROF_CELLS:
            for arm in ("parent", "p105"):
                with open(
                    os.path.join(art_dir, "strace", f"{arm}_{cell}.strace.txt"),
                    "w",
                    encoding="utf-8",
                ) as f:
                    f.write(valid_strace)

    for cell in ad.ALL_CTR_CELLS:
        for arm in ("parent_ctr", "p105_ctr"):
            wait = parent_wait_ns if arm == "parent_ctr" else p105_wait_ns
            summary = {
                "aof_eviction_concurrent_total": 10_000,
                "aof_eviction_slow_path_total": slow_path_total if arm == "p105_ctr" else 0,
                "diag_evict_cas_retries_total": cas_retries_total if arm == "p105_ctr" else 0,
                "diag_aof_mutex_wait_ns": wait // 2,
                "diag_aof_cond_wait_ns": wait - (wait // 2),
                "diag_slow_path_ns_total": 0,
                "diag_slow_path_max_ns": 0,
            }
            with open(
                os.path.join(art_dir, "counters", f"srv_{arm}_{cell}.log"),
                "w",
                encoding="utf-8",
            ) as f:
                f.write(f"DIAG_117_SUMMARY={json.dumps(summary)}\n")
            with open(
                os.path.join(art_dir, "counters", f"timing_{arm}_{cell}.json"),
                "w",
                encoding="utf-8",
            ) as f:
                json.dump(
                    {
                        "elapsed_ns": parent_elapsed_ns,
                        "server_worker_threads": worker_threads,
                    },
                    f,
                )


class AnalyzePr105DiagTests(unittest.TestCase):
    def test_h1_h2_zero_count_falsifier_and_untestable_nonzero(self) -> None:
        self.assertEqual(ad.evaluate_h1(0), "FALSIFIED")
        self.assertEqual(ad.evaluate_h1(1), "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY")
        self.assertEqual(ad.evaluate_h2(0), "FALSIFIED")
        self.assertEqual(ad.evaluate_h2(5), "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY")
        with self.assertRaises(ValueError):
            ad.evaluate_h1(-1)
        with self.assertRaises(ValueError):
            ad.evaluate_h2(-1)

    def test_h3_denominator_and_threshold(self) -> None:
        # total_worker_wall_ns = 10s * 8 = 80s = 80e9 ns.
        # delta = 1.0e9 -> share = 0.0125 < 0.0284 -> FALSIFIED
        v_lo, s_lo = ad.evaluate_h3(1_000_000_000, 2_000_000_000, 10_000_000_000, 8)
        self.assertEqual(v_lo, "FALSIFIED")
        self.assertAlmostEqual(s_lo, 0.0125, places=6)

        # delta = 3.0e9 -> share = 0.0375 >= 0.0284 -> CONSISTENT_WITH_H3
        v_hi, s_hi = ad.evaluate_h3(1_000_000_000, 4_000_000_000, 10_000_000_000, 8)
        self.assertEqual(v_hi, "CONSISTENT_WITH_H3")
        self.assertAlmostEqual(s_hi, 0.0375, places=6)

    def test_complete_report_and_h4_manual(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp, slow_path_total=0, cas_retries_total=42)
            rep = ad.analyze_diag(tmp, pmu_available=False, arms={"p105": "bf478ef"})
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["verdicts"]["H1"]["overall"], "FALSIFIED")
            self.assertEqual(
                rep["verdicts"]["H2"]["overall"],
                "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY",
            )
            self.assertEqual(rep["verdicts"]["H3"]["verdict"], "FALSIFIED")
            self.assertEqual(rep["verdicts"]["H4"]["verdict"], "MANUAL_PERF_DIFF")

    def test_dirty_host_snapshot_forces_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)
            rep = ad.analyze_diag(
                tmp,
                pmu_available=False,
                arms={"p105": "bf478ef"},
                meta={"host_snapshots_summary": {"dirty_count": 1}},
            )
            self.assertEqual(rep["status"], "UNRUN")
            self.assertTrue(any("dirty host snapshots" in e for e in rep["errors"]))

    def test_missing_strace_fails_loud_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp, omit_strace=True)
            out_json = os.path.join(tmp, "out.json")
            script = os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "analyze_pr105_diag.py"
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--art-dir",
                    tmp,
                    "--out-json",
                    out_json,
                    "--pmu-available",
                    "false",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            with open(out_json, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "UNRUN")


if __name__ == "__main__":
    unittest.main()
