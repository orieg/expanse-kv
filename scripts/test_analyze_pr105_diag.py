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

# Independently pinned literal list of all 40 pre/post host-snapshot labels
# emitted by scripts/diag_pr105_residual.sh (avoids circularity with
# expected_snapshot_labels()).
PINNED_EXPECTED_LABELS: tuple[str, ...] = (
    # Phase 2: perf (2 cells x 3 arms x 2 phases = 12)
    "perf_parent_evict_nopressure_p16_everysec_pre",
    "perf_parent_evict_nopressure_p16_everysec_post",
    "perf_p105_evict_nopressure_p16_everysec_pre",
    "perf_p105_evict_nopressure_p16_everysec_post",
    "perf_p105_null_evict_nopressure_p16_everysec_pre",
    "perf_p105_null_evict_nopressure_p16_everysec_post",
    "perf_parent_evict_p1_everysec_pre",
    "perf_parent_evict_p1_everysec_post",
    "perf_p105_evict_p1_everysec_pre",
    "perf_p105_evict_p1_everysec_post",
    "perf_p105_null_evict_p1_everysec_pre",
    "perf_p105_null_evict_p1_everysec_post",
    # Phase 3: strace (2 cells x 2 arms x 2 phases = 8)
    "strace_parent_evict_nopressure_p16_everysec_pre",
    "strace_parent_evict_nopressure_p16_everysec_post",
    "strace_p105_evict_nopressure_p16_everysec_pre",
    "strace_p105_evict_nopressure_p16_everysec_post",
    "strace_parent_evict_p1_everysec_pre",
    "strace_parent_evict_p1_everysec_post",
    "strace_p105_evict_p1_everysec_pre",
    "strace_p105_evict_p1_everysec_post",
    # Phase 4: counters (5 cells x 2 arms x 2 phases = 20)
    "ctr_parent_ctr_evict_nopressure_p16_everysec_pre",
    "ctr_parent_ctr_evict_nopressure_p16_everysec_post",
    "ctr_p105_ctr_evict_nopressure_p16_everysec_pre",
    "ctr_p105_ctr_evict_nopressure_p16_everysec_post",
    "ctr_parent_ctr_evict_p1_everysec_pre",
    "ctr_parent_ctr_evict_p1_everysec_post",
    "ctr_p105_ctr_evict_p1_everysec_pre",
    "ctr_p105_ctr_evict_p1_everysec_post",
    "ctr_parent_ctr_evict_p1_no_pre",
    "ctr_parent_ctr_evict_p1_no_post",
    "ctr_p105_ctr_evict_p1_no_pre",
    "ctr_p105_ctr_evict_p1_no_post",
    "ctr_parent_ctr_evict_p16_everysec_pre",
    "ctr_parent_ctr_evict_p16_everysec_post",
    "ctr_p105_ctr_evict_p16_everysec_pre",
    "ctr_p105_ctr_evict_p16_everysec_post",
    "ctr_parent_ctr_evict_p16_no_pre",
    "ctr_parent_ctr_evict_p16_no_post",
    "ctr_p105_ctr_evict_p16_no_pre",
    "ctr_p105_ctr_evict_p16_no_post",
)


def _valid_meta() -> dict[str, Any]:
    labels = list(PINNED_EXPECTED_LABELS)
    return {
        "arms": {"p105": "bf478ef"},
        "parameters": dict(ad.LOCKED_DIAG_PARAMS),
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
    def test_diag_runner_rejects_replicates_lt_2_and_defaults_to_2(self) -> None:
        runner = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "diag_pr105_residual.sh"
        )
        with open(runner, encoding="utf-8") as f:
            src = f.read()
        self.assertNotIn(
            "--replicates 1",
            src,
            "diag_pr105_residual.sh must not pass --replicates 1 (bca_ci_95 requires >= 2)",
        )
        proc_bad = subprocess.run(
            ["bash", runner, "--replicates", "1", "--dry-run"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc_bad.returncode, 0)
        self.assertIn(">= 2", proc_bad.stderr)

        proc_ok = subprocess.run(
            ["bash", runner, "--dry-run"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stderr)
        self.assertIn("replicates=2", proc_ok.stdout)

    def test_non_locked_parameters_force_scratch_and_suppress_verdicts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)

            # Missing parameters dict -> SCRATCH.
            m_missing = _valid_meta()
            del m_missing["parameters"]
            rep_m = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_missing)
            self.assertEqual(rep_m["status"], "SCRATCH")
            self.assertEqual(rep_m["verdicts"]["H1"], "SCRATCH")
            self.assertEqual(rep_m["verdicts"]["H4"], "SCRATCH")

            # Each non-locked override (n_keys, ops, replicates, cpu sets) -> SCRATCH.
            for key, bad_val in (
                ("n_keys", 45000),
                ("ops_evict_p1", 1000),
                ("replicates", 3),
                ("server_cpus", "0-3"),
                ("client_cpus", "4-7"),
                ("server_worker_threads", 4),
            ):
                m = _valid_meta()
                m["parameters"][key] = bad_val
                rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m)
                self.assertEqual(rep["status"], "SCRATCH", f"{key}={bad_val!r}")
                self.assertTrue(rep["non_locked_params"], f"{key}={bad_val!r}")
                for h in ("H1", "H2", "H3", "H4"):
                    self.assertEqual(rep["verdicts"][h], "SCRATCH")

            # CLI exits 0 on SCRATCH and writes SCRATCH JSON.
            meta_path = os.path.join(tmp, "scratch_meta.json")
            m_cli = _valid_meta()
            m_cli["parameters"]["n_keys"] = 45000
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(m_cli, f)
            out_json = os.path.join(tmp, "out_scratch.json")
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
            self.assertEqual(proc.returncode, 0, proc.stderr)
            with open(out_json, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "SCRATCH")

    def test_expected_snapshot_labels_match_40_pinned_literals(self) -> None:
        got = ad.expected_snapshot_labels()
        self.assertEqual(len(PINNED_EXPECTED_LABELS), 40)
        self.assertEqual(len(got), 40)
        self.assertEqual(set(got), set(PINNED_EXPECTED_LABELS))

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
            cases: list[tuple[Any, str]] = [
                (None, "missing diag_meta.json"),
                ({}, "empty diag_meta.json"),
                ([], "must be a JSON object"),
                ("not-a-dict", "must be a JSON object"),
                ({"arms": {"p105": "bf478ef"}}, "missing or invalid host_snapshots_summary"),
            ]
            for bad_meta, expected_substr in cases:
                rep = ad.analyze_diag(
                    tmp, pmu_available=False, arms={"p105": "bf478ef"}, meta=bad_meta
                )
                self.assertEqual(rep["status"], "UNRUN", f"expected UNRUN for {bad_meta!r}")
                self.assertTrue(
                    any(expected_substr in e for e in rep["errors"]),
                    f"expected {expected_substr!r} in {rep['errors']!r}",
                )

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
                self.assertTrue(
                    any(f"missing required field '{field}'" in e for e in rep["errors"]),
                    rep["errors"],
                )

            # Non-int values (including bool, which is a subclass of int in Python).
            for field in ("count", "clean_count", "dirty_count"):
                for bad_val in (True, False, "40", 40.0, None):
                    m = _valid_meta()
                    m["host_snapshots_summary"][field] = bad_val
                    rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m)
                    self.assertEqual(
                        rep["status"], "UNRUN", f"{field}={bad_val!r} should be UNRUN"
                    )
                    self.assertTrue(
                        any(f"field '{field}' must be an int" in e for e in rep["errors"]),
                        rep["errors"],
                    )

            # Non-list / non-string labels type check.
            for bad_labels in ("not-a-list", 40, [123, "ok"]):
                m_lbl = _valid_meta()
                m_lbl["host_snapshots_summary"]["labels"] = bad_labels
                rep = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_lbl)
                self.assertEqual(rep["status"], "UNRUN")
                self.assertTrue(
                    any("must be a list of strings" in e for e in rep["errors"]),
                    rep["errors"],
                )

            # Negative count with consistent sum (clean=41, dirty=-1, count=40)
            # so removing the val < 0 check cannot hide behind consistency.
            m_neg = _valid_meta()
            m_neg["host_snapshots_summary"]["clean_count"] = 41
            m_neg["host_snapshots_summary"]["dirty_count"] = -1
            m_neg["host_snapshots_summary"]["count"] = 40
            rep_neg = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_neg)
            self.assertEqual(rep_neg["status"], "UNRUN")
            self.assertTrue(
                any("field 'dirty_count' must be >= 0" in e for e in rep_neg["errors"]),
                rep_neg["errors"],
            )

            # Inconsistent clean + dirty != count.
            m_inc = _valid_meta()
            m_inc["host_snapshots_summary"]["clean_count"] -= 1
            rep_inc = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_inc)
            self.assertEqual(rep_inc["status"], "UNRUN")
            self.assertTrue(
                any("inconsistent counts" in e for e in rep_inc["errors"]),
                rep_inc["errors"],
            )

            # count == 0 (assert specific count == 0 error).
            m_zero = _valid_meta()
            m_zero["host_snapshots_summary"]["count"] = 0
            m_zero["host_snapshots_summary"]["clean_count"] = 0
            m_zero["host_snapshots_summary"]["dirty_count"] = 0
            m_zero["host_snapshots_summary"]["labels"] = []
            rep_zero = ad.analyze_diag(tmp, pmu_available=False, arms={}, meta=m_zero)
            self.assertEqual(rep_zero["status"], "UNRUN")
            self.assertTrue(
                any("count must be > 0" in e for e in rep_zero["errors"]),
                rep_zero["errors"],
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

    def test_cli_missing_nonexistent_malformed_and_non_utf8_meta_write_unrun(
        self,
    ) -> None:
        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "analyze_pr105_diag.py"
        )
        with tempfile.TemporaryDirectory() as tmp:
            _write_fixture(tmp)

            # 1. Omitted --meta-json.
            out_omitted = os.path.join(tmp, "out_omitted.json")
            proc0 = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--art-dir",
                    tmp,
                    "--out-json",
                    out_omitted,
                    "--pmu-available",
                    "false",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc0.returncode, 1)
            self.assertNotIn("Traceback", proc0.stderr)
            with open(out_omitted, encoding="utf-8") as f:
                saved0 = json.load(f)
            self.assertEqual(saved0["status"], "UNRUN")
            self.assertTrue(
                any("missing --meta-json path" in e for e in saved0["errors"]),
                saved0["errors"],
            )

            # 2. Nonexistent --meta-json path.
            out_missing = os.path.join(tmp, "out_missing.json")
            proc1 = subprocess.run(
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
            self.assertEqual(proc1.returncode, 1)
            self.assertNotIn("Traceback", proc1.stderr)
            with open(out_missing, encoding="utf-8") as f:
                saved1 = json.load(f)
            self.assertEqual(saved1["status"], "UNRUN")
            self.assertTrue(
                any("meta JSON file not found" in e for e in saved1["errors"]),
                saved1["errors"],
            )

            # 3. Malformed meta JSON file.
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
            self.assertTrue(
                any("failed to parse meta JSON" in e for e in saved2["errors"]),
                saved2["errors"],
            )

            # 4. Non-UTF-8 binary meta file (UnicodeDecodeError must be caught).
            non_utf8_path = os.path.join(tmp, "non_utf8.json")
            with open(non_utf8_path, "wb") as f:
                f.write(b"\xff\xfe\x80\x81")
            out_bin = os.path.join(tmp, "out_bin.json")
            proc3 = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--art-dir",
                    tmp,
                    "--out-json",
                    out_bin,
                    "--pmu-available",
                    "false",
                    "--meta-json",
                    non_utf8_path,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc3.returncode, 1)
            self.assertNotIn("Traceback", proc3.stderr)
            with open(out_bin, encoding="utf-8") as f:
                saved3 = json.load(f)
            self.assertEqual(saved3["status"], "UNRUN")
            self.assertTrue(
                any("failed to parse meta JSON" in e for e in saved3["errors"]),
                saved3["errors"],
            )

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
