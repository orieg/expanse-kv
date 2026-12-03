#!/usr/bin/env python3
"""Synthetic unit tests for scripts/analyze_aof_ablation.py (Cases 0-5, BCa, SCRATCH, fail-loud)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_aof_ablation as aa

# Varying main baseline QPS across blocks (kills block_qps["main"][b] -> ["main"][0] mutant).
BLOCK_MAIN_QPS: tuple[float, ...] = (100_000.0, 114_000.0, 92_000.0, 108_000.0)


def _locked_meta() -> dict[str, Any]:
    return {
        "hardware": {"cpu_model": "AMD EPYC", "kernel": "6.1"},
        "arms": dict(aa.LOCKED_ARMS),
        "binary_sha256": {
            "client": "sha_client",
            "main": "sha_main",
            "main_null": "sha_main",
            "arm_a": "sha_arm_a",
            "arm_b": "sha_arm_b",
            "arm_c": "sha_arm_c",
        },
        "parameters": dict(aa.LOCKED_PARAMS),
    }


def _write_synthetic_campaign(
    raw_dir: str,
    ratios_by_cell: dict[str, dict[str, list[float]]],
    blocks: int = 4,
    reps_per_block: int = 5,
    error_cell_arm: tuple[str, str, int] | None = None,
    missing_error_key_cell_arm: tuple[str, str, int] | None = None,
    mismatch_checksum_cell_arm: tuple[str, str, int] | None = None,
    omit_file: tuple[str, str, int] | None = None,
    truncate_reps: tuple[str, str, int] | None = None,
) -> None:
    """Write a complete synthetic raw/<arm>/block_<b>/<cell>.json tree."""
    for cell in aa.CELLS:
        cell_ratios = ratios_by_cell.get(cell, {})
        for b in range(blocks):
            main_qps = BLOCK_MAIN_QPS[b % len(BLOCK_MAIN_QPS)]
            for arm in aa.ARMS:
                if omit_file == (arm, cell, b):
                    continue
                d = os.path.join(raw_dir, arm, f"block_{b}")
                os.makedirs(d, exist_ok=True)
                ratio = 1.0 if arm == "main" else cell_ratios.get(arm, [1.0] * blocks)[b]
                qps = main_qps * ratio
                n_reps = reps_per_block - 1 if truncate_reps == (arm, cell, b) else reps_per_block
                reps = [qps * (1.0 + 0.001 * (i - 2)) for i in range(n_reps)]
                cksum = 123456789 + b
                if cell in aa.NON_COMPARABLE_CHECKSUM_CELLS:
                    cksum = 1000 + b * 10 + aa.ARMS.index(arm)
                elif mismatch_checksum_cell_arm == (arm, cell, b):
                    cksum = 999999999
                payload: dict[str, object] = {
                    "replicates_qps": reps,
                    "qps_mean": sum(reps) / len(reps),
                    "batch_p99_us_mean": 450.0,
                    "checksum": cksum,
                }
                if missing_error_key_cell_arm != (arm, cell, b):
                    payload["error_replies"] = 1 if error_cell_arm == (arm, cell, b) else 0
                with open(os.path.join(d, f"{cell}.json"), "w", encoding="utf-8") as f:
                    json.dump(payload, f)


class AnalyzeAofAblationTests(unittest.TestCase):
    def test_case_1_candidate_pr_arm_c_and_bca_and_provenance(self) -> None:
        # arm_b is F (0.70) while arm_c is P (0.95) on rw -> kills "c_rw reads arm_b" mutant.
        # arm_c on mix is 0.87 (between 0.85 and 0.90) -> kills "c_mix threshold 0.85 -> 0.90" mutant.
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [0.998, 1.002, 0.999, 1.001],
                    "arm_a": [0.97, 0.98, 0.975, 0.985],
                    "arm_b": [0.70, 0.71, 0.705, 0.708],
                    "arm_c": [0.95, 0.955, 0.96, 0.952],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.997, 1.003, 0.999, 1.001],
                    "arm_a": [0.96, 0.965, 0.97, 0.962],
                    "arm_b": [0.70, 0.71, 0.705, 0.708],
                    "arm_c": [0.87, 0.875, 0.872, 0.878],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 1)
            self.assertEqual(rep["decision"]["outcome"], "CANDIDATE_PR_ARM_C")
            self.assertEqual(rep["provenance"]["hardware"]["cpu_model"], "AMD EPYC")
            st = rep["cells"]["rw50_p16_everysec"]["stats"]["arm_c_over_main"]
            bca_lo, bca_hi = st["descriptive_bca_ci95"]
            self.assertLessEqual(bca_lo, st["point"])
            self.assertGreaterEqual(bca_hi, st["point"])

    def test_case_2_stop_d_both_arm_a_below_target(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.80, 0.81, 0.805, 0.802],
                    "arm_c": [0.65, 0.66, 0.655, 0.652],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.75, 0.76, 0.755, 0.752],
                    "arm_c": [0.60, 0.61, 0.605, 0.602],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 2)
            self.assertEqual(rep["decision"]["outcome"], "STOP_D")

    def test_case_3_proceed_d_via_rw_and_via_d_mix_015(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.96, 0.965, 0.962, 0.968],
                    "arm_c": [0.78, 0.785, 0.782, 0.788],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.90, 0.905, 0.902, 0.908],
                    "arm_c": [0.74, 0.745, 0.742, 0.748],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 3)
            self.assertEqual(rep["decision"]["outcome"], "PROCEED_D")

        # d_mix = +0.15 triggers Case 3 while d_rw = F -> kills d_mix threshold 0.10 -> 0.30.
        with tempfile.TemporaryDirectory() as tmp:
            ratios_mix = {
                "rw50_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.92, 0.925, 0.922, 0.928],
                    "arm_c": [0.88, 0.885, 0.882, 0.888],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.90, 0.905, 0.902, 0.908],
                    "arm_c": [0.75, 0.755, 0.752, 0.758],
                },
            }
            _write_synthetic_campaign(tmp, ratios_mix)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["predicates"]["d_rw"], "F")
            self.assertEqual(rep["predicates"]["d_mix"], "P")
            self.assertEqual(rep["decision"]["case_id"], 3)
            self.assertEqual(rep["decision"]["outcome"], "PROCEED_D")

    def test_case_4_stop_d_small_headroom_both_workloads(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.92, 0.925, 0.922, 0.924],
                    "arm_c": [0.87, 0.875, 0.872, 0.874],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.88, 0.885, 0.882, 0.884],
                    "arm_c": [0.83, 0.835, 0.832, 0.834],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 4)
            self.assertEqual(rep["decision"]["outcome"], "STOP_D")

    def test_case_5_intermediate_when_one_workload_arm_a_is_f(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.96, 0.965, 0.962, 0.968],
                    "arm_c": [0.78, 0.785, 0.782, 0.788],
                },
                "rw50_mix16_p16_everysec": {
                    "main_null": [0.999, 1.001, 0.998, 1.002],
                    "arm_a": [0.78, 0.785, 0.782, 0.788],
                    "arm_c": [0.70, 0.705, 0.702, 0.708],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 5)
            self.assertEqual(rep["decision"]["outcome"], "INTERMEDIATE")

    def test_case_0_invalid_null_on_governing_cell(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ratios = {
                "rw50_p16_everysec": {
                    "main_null": [1.05, 1.06, 1.055, 1.052],
                    "arm_a": [0.97, 0.98, 0.975, 0.985],
                    "arm_c": [0.95, 0.955, 0.96, 0.952],
                },
            }
            _write_synthetic_campaign(tmp, ratios)
            rep = aa.analyze_campaign(tmp, meta=_locked_meta())
            self.assertEqual(rep["status"], "UNRUN")
            self.assertEqual(rep["decision"]["case_id"], 0)
            self.assertEqual(rep["cells"]["rw50_p16_everysec"]["status"], "INVALID_NULL")

    def test_case_0_unrun_on_missing_error_key_truncated_reps_and_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, omit_file=("arm_c", "rw50_p16_everysec", 2))
            self.assertEqual(aa.analyze_campaign(tmp, meta=_locked_meta())["status"], "UNRUN")
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, error_cell_arm=("arm_b", "rw50_p1_no", 1))
            self.assertEqual(aa.analyze_campaign(tmp, meta=_locked_meta())["status"], "UNRUN")
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, missing_error_key_cell_arm=("arm_b", "rw50_p1_no", 1))
            self.assertEqual(aa.analyze_campaign(tmp, meta=_locked_meta())["status"], "UNRUN")
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, truncate_reps=("arm_a", "evict_p16_everysec", 0))
            self.assertEqual(aa.analyze_campaign(tmp, meta=_locked_meta())["status"], "UNRUN")
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, mismatch_checksum_cell_arm=("arm_a", "evict_p16_everysec", 0))
            self.assertEqual(aa.analyze_campaign(tmp, meta=_locked_meta())["status"], "UNRUN")

    def test_missing_partial_or_mismatched_meta_forces_scratch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {})
            # Missing meta -> SCRATCH
            rep = aa.analyze_campaign(tmp, meta=None)
            self.assertEqual(rep["status"], "SCRATCH")
            self.assertIsNone(rep["decision"]["case_id"])

            # Partial meta (missing ops_rw_p16) -> SCRATCH
            partial = _locked_meta()
            del partial["parameters"]["ops_rw_p16"]
            self.assertEqual(aa.analyze_campaign(tmp, meta=partial)["status"], "SCRATCH")

            # Wrong server_cpus -> SCRATCH
            bad_cpu = _locked_meta()
            bad_cpu["parameters"]["server_cpus"] = "0-3"
            self.assertEqual(aa.analyze_campaign(tmp, meta=bad_cpu)["status"], "SCRATCH")

            # Wrong arm SHA -> SCRATCH
            bad_arm = _locked_meta()
            bad_arm["arms"]["arm_c"] = "0000000"
            self.assertEqual(aa.analyze_campaign(tmp, meta=bad_arm)["status"], "SCRATCH")

            # Duplicate server binary SHA-256 -> SCRATCH
            dup_bin = _locked_meta()
            dup_bin["binary_sha256"]["arm_b"] = dup_bin["binary_sha256"]["arm_c"]
            self.assertEqual(aa.analyze_campaign(tmp, meta=dup_bin)["status"], "SCRATCH")

        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, blocks=5, reps_per_block=3)
            rep = aa.analyze_campaign(tmp, blocks=5, reps_per_block=3, meta=_locked_meta())
            self.assertEqual(rep["status"], "SCRATCH")
            self.assertEqual(rep["decision"]["outcome"], "SCRATCH")

    def test_cli_exits_nonzero_on_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(
                tmp, {}, omit_file=("arm_c", "rw50_p16_everysec", 0)
            )
            out_json = os.path.join(tmp, "out.json")
            script = os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "analyze_aof_ablation.py"
            )
            proc = subprocess.run(
                [sys.executable, script, "--raw-dir", tmp, "--out-json", out_json],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            with open(out_json, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "UNRUN")

    def test_v1_reproducibility_on_committed_artifacts(self) -> None:
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        aof_dir = os.path.join(repo_root, "results", "phase4", "aof_ablation")
        raw_dir = os.path.join(aof_dir, "raw")
        meta_path = os.path.join(aof_dir, "campaign_meta.json")
        expected_path = os.path.join(aof_dir, "aof_ablation_bench.json")
        with open(meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        with open(expected_path, encoding="utf-8") as f:
            expected = json.load(f)
        actual = aa.analyze_campaign(
            raw_dir, blocks=4, reps_per_block=5, meta=meta
        )
        self.assertEqual(actual, expected)


if __name__ == "__main__":
    unittest.main()
