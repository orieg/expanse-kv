"""Synthetic-artifact tests for scripts/analyze_aof_ablation.py covering every
Case 0-5 plus INVALID_NULL, missing file, non-zero error_replies, and checksum
mismatch (AGENTS.md §8.1, §8.9).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_aof_ablation as aa


def _write_synthetic_campaign(
    root: str,
    cell_qps: dict[str, dict[str, list[float]]],
    *,
    error_override: tuple[str, int, str, int] | None = None,
    checksum_override: tuple[str, int, str, int] | None = None,
    omit_file: tuple[str, int, str] | None = None,
) -> None:
    """Populate raw/<arm>/block_<b>/<cell>.json for all 5 arms x 4 blocks x 6 cells."""
    for cell in aa.CELLS:
        arm_map = cell_qps.get(
            cell,
            {
                "main": [1_000_000.0] * 4,
                "main_null": [1_000_000.0] * 4,
                "arm_a": [950_000.0] * 4,
                "arm_b": [800_000.0] * 4,
                "arm_c": [850_000.0] * 4,
            },
        )
        for b in range(4):
            for arm in aa.ARMS:
                if omit_file == (arm, b, cell):
                    continue
                d = os.path.join(root, arm, f"block_{b}")
                os.makedirs(d, exist_ok=True)
                q = arm_map[arm][b]
                errs = 0
                if error_override and error_override[:3] == (arm, b, cell):
                    errs = error_override[3]
                cksum = 123456789 + b
                if checksum_override and checksum_override[:3] == (arm, b, cell):
                    cksum = checksum_override[3]
                payload = {
                    "replicates_qps": [q, q * 1.001, q * 0.999, q, q],
                    "batch_p99_us_mean": 400.0,
                    "error_replies": errs,
                    "checksum": cksum,
                }
                with open(os.path.join(d, f"{cell}.json"), "w", encoding="utf-8") as f:
                    json.dump(payload, f)


class AnalyzeAofAblationTests(unittest.TestCase):
    def _run_case(self, cell_qps: dict[str, dict[str, list[float]]], **kwargs) -> dict:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, cell_qps, **kwargs)
            return aa.analyze_campaign(tmp, blocks=4)

    def test_case_1_candidate_pr_arm_c(self) -> None:
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.001e6, 0.999e6, 1.000e6, 1.002e6],
                    "arm_a": [0.96e6] * 4,
                    "arm_b": [0.85e6] * 4,
                    "arm_c": [0.93e6, 0.92e6, 0.94e6, 0.93e6],
                },
                "rw50_mix16_p16_everysec": {
                    "main": [2.0e6] * 4,
                    "main_null": [2.002e6, 1.998e6, 2.000e6, 2.001e6],
                    "arm_a": [1.90e6] * 4,
                    "arm_b": [1.60e6] * 4,
                    "arm_c": [1.80e6, 1.81e6, 1.79e6, 1.80e6],
                },
            }
        )
        self.assertEqual(rep["status"], "PASS")
        self.assertEqual(rep["decision"]["case_id"], 1)
        self.assertEqual(rep["decision"]["outcome"], "CANDIDATE_PR_ARM_C")

    def test_case_2_stop_d_both_arm_a_below_target(self) -> None:
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.0e6] * 4,
                    "arm_a": [0.82e6, 0.83e6, 0.81e6, 0.82e6],
                    "arm_b": [0.70e6] * 4,
                    "arm_c": [0.72e6] * 4,
                },
                "rw50_mix16_p16_everysec": {
                    "main": [2.0e6] * 4,
                    "main_null": [2.0e6] * 4,
                    "arm_a": [1.50e6, 1.52e6, 1.48e6, 1.50e6],
                    "arm_b": [1.20e6] * 4,
                    "arm_c": [1.30e6] * 4,
                },
            }
        )
        self.assertEqual(rep["status"], "PASS")
        self.assertEqual(rep["decision"]["case_id"], 2)
        self.assertEqual(rep["decision"]["outcome"], "STOP_D")

    def test_case_3_proceed_d(self) -> None:
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.0e6] * 4,
                    "arm_a": [0.95e6, 0.96e6, 0.94e6, 0.95e6],
                    "arm_b": [0.72e6] * 4,
                    "arm_c": [0.75e6, 0.76e6, 0.74e6, 0.75e6],
                },
                "rw50_mix16_p16_everysec": {
                    "main": [2.0e6] * 4,
                    "main_null": [2.0e6] * 4,
                    "arm_a": [1.80e6, 1.82e6, 1.78e6, 1.80e6],
                    "arm_b": [1.40e6] * 4,
                    "arm_c": [1.50e6, 1.52e6, 1.48e6, 1.50e6],
                },
            }
        )
        self.assertEqual(rep["status"], "PASS")
        self.assertEqual(rep["decision"]["case_id"], 3)
        self.assertEqual(rep["decision"]["outcome"], "PROCEED_D")

    def test_case_4_stop_d_small_headroom_both_workloads(self) -> None:
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.0e6] * 4,
                    "arm_a": [0.91e6, 0.91e6, 0.91e6, 0.91e6],
                    "arm_b": [0.85e6] * 4,
                    "arm_c": [0.87e6, 0.87e6, 0.87e6, 0.87e6],  # diff = +0.04 < 0.10
                },
                "rw50_mix16_p16_everysec": {
                    "main": [2.0e6] * 4,
                    "main_null": [2.0e6] * 4,
                    "arm_a": [1.72e6] * 4,  # 0.86 (P)
                    "arm_b": [1.60e6] * 4,
                    "arm_c": [1.66e6] * 4,  # 0.83 (F), diff = +0.03 < 0.10
                },
            }
        )
        self.assertEqual(rep["status"], "PASS")
        self.assertEqual(rep["decision"]["case_id"], 4)
        self.assertEqual(rep["decision"]["outcome"], "STOP_D")

    def test_case_5_intermediate_when_one_workload_arm_a_is_f(self) -> None:
        # rw50 has >=+0.10 headroom and A_rw=P, BUT A_mix=F -> must NOT PROCEED_D!
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.0e6] * 4,
                    "arm_a": [0.95e6] * 4,  # P
                    "arm_b": [0.75e6] * 4,
                    "arm_c": [0.80e6] * 4,  # F, diff = +0.15 (P)
                },
                "rw50_mix16_p16_everysec": {
                    "main": [2.0e6] * 4,
                    "main_null": [2.0e6] * 4,
                    "arm_a": [1.50e6] * 4,  # 0.75 (F) -> blocks Case 3!
                    "arm_b": [1.30e6] * 4,
                    "arm_c": [1.40e6] * 4,  # 0.70 (F), diff = +0.05 (F)
                },
            }
        )
        self.assertEqual(rep["status"], "PASS")
        self.assertEqual(rep["decision"]["case_id"], 5)
        self.assertEqual(rep["decision"]["outcome"], "INTERMEDIATE")

    def test_case_0_invalid_null_on_governing_cell(self) -> None:
        rep = self._run_case(
            {
                "rw50_p16_everysec": {
                    "main": [1.0e6] * 4,
                    "main_null": [1.06e6, 1.05e6, 1.07e6, 1.06e6],  # exits [0.96, 1.04]
                    "arm_a": [0.95e6] * 4,
                    "arm_b": [0.90e6] * 4,
                    "arm_c": [0.95e6] * 4,
                },
            }
        )
        self.assertEqual(rep["status"], "UNRUN")
        self.assertEqual(rep["cells"]["rw50_p16_everysec"]["status"], "INVALID_NULL")
        self.assertEqual(rep["decision"]["case_id"], 0)
        self.assertEqual(rep["decision"]["outcome"], "UNRUN")

    def test_case_0_unrun_on_missing_file_error_replies_and_checksum_mismatch(self) -> None:
        # 1. Missing file
        rep_miss = self._run_case({}, omit_file=("arm_c", 2, "rw50_p16_everysec"))
        self.assertEqual(rep_miss["status"], "UNRUN")
        self.assertEqual(rep_miss["decision"]["case_id"], 0)

        # 2. Non-zero error_replies
        rep_err = self._run_case({}, error_override=("arm_b", 1, "rw50_mix16_p16_everysec", 1))
        self.assertEqual(rep_err["status"], "UNRUN")
        self.assertEqual(rep_err["decision"]["case_id"], 0)

        # 3. Checksum mismatch on comparable cell
        rep_ck = self._run_case({}, checksum_override=("arm_a", 0, "evict_p16_everysec", 999))
        self.assertEqual(rep_ck["status"], "UNRUN")
        self.assertEqual(rep_ck["cells"]["evict_p16_everysec"]["checksum_status"], "MISMATCH")

    def test_cli_exits_nonzero_on_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw = os.path.join(tmp, "raw")
            out_json = os.path.join(tmp, "out.json")
            _write_synthetic_campaign(raw, {}, omit_file=("arm_c", 0, "rw50_p16_everysec"))
            r = subprocess.run(
                [
                    sys.executable,
                    os.path.join(os.path.dirname(__file__), "analyze_aof_ablation.py"),
                    "--raw-dir",
                    raw,
                    "--out-json",
                    out_json,
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(r.returncode, 0)
            self.assertTrue(os.path.isfile(out_json))
            with open(out_json, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "UNRUN")


if __name__ == "__main__":
    unittest.main()
