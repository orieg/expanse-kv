#!/usr/bin/env python3
"""Unit tests for scripts/analyze_pr105_diag.py."""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_pr105_diag as ad


def _valid_meta() -> dict[str, Any]:
    labels = ad.expected_snapshot_labels()
    return {
        "arms": {"p105": "bf478ef"},
        "host_snapshots_summary": {
            "count": len(labels),
            "clean_count": len(labels),
            "dirty_count": 0,
            "labels": labels,
        },
    }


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
        v_lo, s_lo = ad.evaluate_h3(1_000_000_000, 2_000_000_000, 10_000_000_000, 8)
        self.assertEqual(v_lo, "FALSIFIED")
        self.assertAlmostEqual(s_lo, 0.0125, places=6)

        v_hi, s_hi = ad.evaluate_h3(1_000_000_000, 4_000_000_000, 10_000_000_000, 8)
        self.assertEqual(v_hi, "CONSISTENT_WITH_H3")
        self.assertAlmostEqual(s_hi, 0.0375, places=6)

    def test_complete_report_pmu_false_and_true(self) -> None:
        for pmu in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                _write_fixture(tmp, slow_path_total=0, cas_retries_total=42)
                rep = ad.analyze_diag(
                    tmp,
                    pmu_available=pmu,
                    arms={"p105": "bf478ef"},
                    meta=_valid_meta(),
                )
                self.assertEqual(rep["status"], "COMPLETE")
                self.assertEqual(rep["pmu_available"], pmu)
                self.assertEqual(rep["verdicts"]["H1"]["overall"], "FALSIFIED")
                self.assertEqual(
                    rep["verdicts"]["H2"]["overall"],
                    "UNTESTABLE_NEEDS_PER_BATCH_TELEMETRY",
                )
                self.assertEqual(rep["verdicts"]["H3"]["verdict"], "FALSIFIED")
                self.assertEqual(rep["verdicts"]["H4"]["verdict"], "MANUAL_PERF_DIFF")

    def test_missing_empty_or_non_object_meta_forces_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)
            for bad_meta in (None, {}, [], "not-a-dict", {"arms": {"p105": "bf478ef"}}):
                rep = ad.analyze_diag(
                    tmp, pmu_available=False, arms={"p105": "bf478ef"}, meta=bad_meta
                )
                self.assertEqual(rep["status"], "UNRUN", f"expected UNRUN for {bad_meta!r}")
                self.assertTrue(rep["errors"])

    def test_missing_non_int_negative_inconsistent_or_zero_snapshot_counts_force_unrun(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)

            # Each required field missing.
            for field in ("count", "clean_count", "dirty_count", "labels"):
                m = _valid_meta()
                del m["host_snapshots_summary"][field]
                rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m)
                self.assertEqual(rep["status"], "UNRUN", f"missing {field}")

            # Non-int values (including bool, which is a subclass of int in Python).
            for field in ("count", "clean_count", "dirty_count"):
                for bad_val in (True, False, "40", 40.0, None):
                    m = _valid_meta()
                    m["host_snapshots_summary"][field] = bad_val
                    rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m)
                    self.assertEqual(
                        rep["status"], "UNRUN", f"{field}={bad_val!r} should be UNRUN"
                    )

            # Negative count.
            m_neg = _valid_meta()
            m_neg["host_snapshots_summary"]["dirty_count"] = -1
            self.assertEqual(
                ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_neg)["status"],
                "UNRUN",
            )

            # Inconsistent clean + dirty != count.
            m_inc = _valid_meta()
            m_inc["host_snapshots_summary"]["clean_count"] -= 1
            self.assertEqual(
                ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_inc)["status"],
                "UNRUN",
            )

            # count == 0.
            m_zero = _valid_meta()
            m_zero["host_snapshots_summary"]["count"] = 0
            m_zero["host_snapshots_summary"]["clean_count"] = 0
            m_zero["host_snapshots_summary"]["dirty_count"] = 0
            m_zero["host_snapshots_summary"]["labels"] = []
            self.assertEqual(
                ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_zero)["status"],
                "UNRUN",
            )

    def test_snapshot_label_coverage_missing_duplicate_and_unexpected_force_unrun(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)

            # One missing label.
            m_miss = _valid_meta()
            m_miss["host_snapshots_summary"]["labels"].pop()
            m_miss["host_snapshots_summary"]["count"] -= 1
            m_miss["host_snapshots_summary"]["clean_count"] -= 1
            rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_miss)
            self.assertEqual(rep["status"], "UNRUN")
            self.assertTrue(any("missing host snapshot labels" in e for e in rep["errors"]))

            # Duplicate label (replaces one expected label so length matches).
            m_dup = _valid_meta()
            m_dup["host_snapshots_summary"]["labels"][-1] = m_dup["host_snapshots_summary"][
                "labels"
            ][0]
            rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_dup)
            self.assertEqual(rep["status"], "UNRUN")
            self.assertTrue(any("duplicate host snapshot labels" in e for e in rep["errors"]))

            # Unexpected extra label.
            m_extra = _valid_meta()
            m_extra["host_snapshots_summary"]["labels"].append("unexpected_extra_pre")
            m_extra["host_snapshots_summary"]["count"] += 1
            m_extra["host_snapshots_summary"]["clean_count"] += 1
            rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_extra)
            self.assertEqual(rep["status"], "UNRUN")
            self.assertTrue(
                any("unexpected host snapshot labels" in e for e in rep["errors"])
            )

    def test_dirty_host_snapshot_forces_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)
            m = copy.deepcopy(_valid_meta())
            m["host_snapshots_summary"]["dirty_count"] = 1
            m["host_snapshots_summary"]["clean_count"] -= 1
            rep = ad.analyze_diag(
                tmp,
                pmu_available=False,
                arms={"p105": "bf478ef"},
                meta=m,
            )
            self.assertEqual(rep["status"], "UNRUN")
            self.assertTrue(any("dirty host snapshots" in e for e in rep["errors"]))

    def test_cli_nonexistent_and_malformed_meta_write_unrun_report_and_exit_1(
        self,
    ) -> None:
        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "analyze_pr105_diag.py"
        )
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)

            # Nonexistent --meta-json path.
            out_missing = os.path.join(tmp, "out_missing.json")
            proc = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--art-dir",
                    tmp,
                    "--out-json",
                    out_missing,
                    "--pmu-available",
                    "false",
                    "--meta-json",
                    os.path.join(tmp, "does_not_exist.json"),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertNotIn("Traceback", proc.stderr)
            with open(out_missing, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "UNRUN")

            # Malformed meta JSON file.
            bad_meta_path = os.path.join(tmp, "malformed.json")
            with open(bad_meta_path, "w", encoding="utf-8") as f:
                f.write("{not valid json")
            out_bad = os.path.join(tmp, "out_bad.json")
            proc2 = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--art-dir",
                    tmp,
                    "--out-json",
                    out_bad,
                    "--pmu-available",
                    "false",
                    "--meta-json",
                    bad_meta_path,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc2.returncode, 1)
            self.assertNotIn("Traceback", proc2.stderr)
            with open(out_bad, encoding="utf-8") as f:
                saved2 = json.load(f)
            self.assertEqual(saved2["status"], "UNRUN")

    def test_missing_strace_fails_loud_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp, omit_strace=True)
            meta_path = os.path.join(tmp, "meta.json")
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(_valid_meta(), f)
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
                    "--meta-json",
                    meta_path,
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
