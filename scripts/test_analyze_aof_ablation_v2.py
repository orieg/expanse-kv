#!/usr/bin/env python3
"""Unit tests for Campaign A (#84) v2 runner dry-run and analyzer (B = 8, df = 7)."""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
import tempfile
import unittest
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze_aof_ablation_v2 as aa2
import prereg_bounds as pb
from test_analyze_aof_ablation import _write_synthetic_campaign

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _locked_meta_v2() -> dict[str, Any]:
    return {
        "hardware": {"cpu_model": "AMD EPYC 9R14", "kernel": "Linux 6.18"},
        "arms": dict(aa2.LOCKED_ARMS),
        "binary_sha256": {
            "client": "sha_client",
            "main": "sha_main",
            "main_null": "sha_main",
            "arm_a": "sha_arm_a",
            "arm_b": "sha_arm_b",
            "arm_c": "sha_arm_c",
        },
        "parameters": dict(aa2.LOCKED_PARAMS_V2),
    }


def _make_snapshots(
    blocks: int = 8,
    mid_offset_s: float = 15.0,
    cell_span_s: float = 45.0,
    override_run: tuple[str, int, str, float, float] | None = None,
    omit_mid_run: tuple[str, int, str] | None = None,
    client_alive_override: tuple[str, int, str, bool | None] | None = None,
) -> list[dict[str, Any]]:
    """Build chronological pre/mid/post host_snapshots records for all runs."""
    snaps: list[dict[str, Any]] = []
    t0 = 1_800_000_000.0
    for b in range(blocks):
        for cell in aa2.CELLS:
            for arm in aa2.ARMS:
                off = mid_offset_s
                span = cell_span_s
                if override_run is not None and override_run[:3] == (arm, b, cell):
                    off, span = override_run[3], override_run[4]
                snaps.append(
                    {"ts": t0, "label": f"{arm}_b{b}_{cell}_pre", "clean": True}
                )
                if omit_mid_run != (arm, b, cell):
                    mid_rec: dict[str, Any] = {
                        "ts": t0 + off,
                        "label": f"{arm}_b{b}_{cell}_mid",
                        "clean": True,
                        "client_alive": True,
                    }
                    if (
                        client_alive_override is not None
                        and client_alive_override[:3] == (arm, b, cell)
                    ):
                        if client_alive_override[3] is None:
                            del mid_rec["client_alive"]
                        else:
                            mid_rec["client_alive"] = client_alive_override[3]
                    snaps.append(mid_rec)
                snaps.append(
                    {"ts": t0 + span, "label": f"{arm}_b{b}_{cell}_post", "clean": True}
                )
                t0 += span + 1.0
    return snaps


class AnalyzeAofAblationV2Tests(unittest.TestCase):
    def test_v2_dry_run_schedule_matches_prereg_bounds_and_seeds_100_to_139(self) -> None:
        runner = os.path.join(REPO_ROOT, "scripts", "bench_aof_ablation_v2.sh")
        proc = subprocess.run(
            ["bash", runner, "--dry-run"],
            capture_output=True,
            text=True,
            check=False,
            cwd=REPO_ROOT,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        out = proc.stdout
        self.assertIn("schedule_mode   = cell_major", out)
        self.assertIn("blocks          = 8", out)
        self.assertIn("reps_per_block  = 5", out)
        self.assertIn("seed_base       = 100 (seeds 100..139)", out)
        self.assertIn("mid_delay_s     = 15", out)

        slot_re = re.compile(
            r"^\s+block_(\d+)\s+cell_(\d+)\s+\(([a-z0-9_]+),\s+seed_offset=(\d+)\):\s+(.+)$"
        )
        parsed: dict[tuple[int, int], tuple[str, int, tuple[str, ...]]] = {}
        for line in out.splitlines():
            m = slot_re.match(line)
            if m:
                b = int(m.group(1))
                c = int(m.group(2))
                cell_name = m.group(3)
                seed_off = int(m.group(4))
                order = tuple(m.group(5).split())
                parsed[(b, c)] = (cell_name, seed_off, order)

        self.assertEqual(len(parsed), 48)
        for b in range(8):
            expected_seed_off = 100 + b * 5
            for c, expected_cell in enumerate(aa2.CELLS):
                cell_name, seed_off, order = parsed[(b, c)]
                self.assertEqual(cell_name, expected_cell)
                self.assertEqual(seed_off, expected_seed_off)
                self.assertEqual(order, pb.aof_ablation_v2_arm_order(b, c))

    def test_v2_analyzer_b8_ci_pinned_against_hand_computed_fixture(self) -> None:
        # 8-block arm_c/main ratios on rw50_p16_everysec:
        #   r = [0.94, 0.96, 0.95, 0.93, 0.97, 0.95, 0.94, 0.96]
        # Hand computation:
        #   mean = 7.60 / 8 = 0.95
        #   deviations = [-0.01, +0.01, 0, -0.02, +0.02, 0, -0.01, +0.01]
        #   sum(dev^2) = 0.0012; sd = sqrt(0.0012 / 7) = 0.013093073414159542
        #   t_{0.975, 7} = 2.3646242510102993
        #   hw = t * sd / sqrt(8) = 0.010946033635045565
        #   ci95 = [0.9390539663649544, 0.9609460336350456] -> ci_lo >= 0.90 ('P')
        rw_c = [0.94, 0.96, 0.95, 0.93, 0.97, 0.95, 0.94, 0.96]
        expected_mean = 0.95
        expected_sd = math.sqrt(0.0012 / 7.0)
        expected_hw = pb.T_CRIT_95[7] * expected_sd / math.sqrt(8.0)

        ratios = {
            "rw50_p16_everysec": {
                "main_null": [0.998, 1.002, 0.999, 1.001, 0.997, 1.003, 1.000, 1.000],
                "arm_a": [0.98, 0.99, 0.985, 0.982, 0.988, 0.984, 0.986, 0.985],
                "arm_b": [0.75] * 8,
                "arm_c": rw_c,
            },
            "rw50_mix16_p16_everysec": {
                "main_null": [0.999, 1.001, 0.998, 1.002, 0.999, 1.001, 1.000, 1.000],
                "arm_a": [0.96, 0.97, 0.965, 0.962, 0.968, 0.964, 0.966, 0.965],
                "arm_b": [0.75] * 8,
                "arm_c": [0.89, 0.90, 0.895, 0.892, 0.898, 0.894, 0.896, 0.895],
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, ratios, blocks=8, reps_per_block=5)
            rep = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=_make_snapshots(blocks=8),
            )
            self.assertEqual(rep["version"], "v2")
            self.assertEqual(rep["status"], "COMPLETE")
            self.assertEqual(rep["decision"]["case_id"], 1)
            self.assertEqual(rep["decision"]["outcome"], "CANDIDATE_PR_ARM_C")
            st = rep["cells"]["rw50_p16_everysec"]["stats"]["arm_c_over_main"]
            self.assertAlmostEqual(st["point"], expected_mean, delta=1e-12)
            self.assertAlmostEqual(st["sd"], expected_sd, delta=1e-12)
            self.assertAlmostEqual(st["ci95"][0], expected_mean - expected_hw, delta=1e-12)
            self.assertAlmostEqual(st["ci95"][1], expected_mean + expected_hw, delta=1e-12)
            self.assertTrue(rep["mid_snapshot_timing"]["ok"])
            self.assertEqual(rep["mid_snapshot_timing"]["checked_runs"], 240)

    def test_v2_mid_snapshot_check_fails_on_0_9s_of_45s_and_passes_inside_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, blocks=8, reps_per_block=5)
            # Fail case (motivating v1 defect): mid at 0.9 s of a 45 s cell (< 15.0 s).
            bad_snaps = _make_snapshots(
                blocks=8,
                mid_offset_s=15.0,
                cell_span_s=45.0,
                override_run=("main", 2, "rw50_p16_everysec", 0.9, 45.0),
            )
            rep_fail = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=bad_snaps,
            )
            self.assertEqual(rep_fail["status"], "UNRUN")
            self.assertEqual(rep_fail["decision"]["case_id"], 0)
            self.assertFalse(rep_fail["mid_snapshot_timing"]["ok"])
            self.assertEqual(len(rep_fail["mid_snapshot_timing"]["violations"]), 1)
            self.assertIn("0.900s", rep_fail["mid_snapshot_timing"]["violations"][0])

            # Missing mid snapshot -> fails closed UNRUN.
            missing_mid_snaps = _make_snapshots(
                blocks=8, omit_mid_run=("arm_c", 0, "rw50_p16_no")
            )
            rep_miss = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=missing_mid_snaps,
            )
            self.assertEqual(rep_miss["status"], "UNRUN")
            self.assertEqual(rep_miss["decision"]["case_id"], 0)

            # mid after post -> fails closed UNRUN.
            after_post_snaps = _make_snapshots(
                blocks=8,
                override_run=("arm_b", 1, "rw50_p1_no", 46.0, 45.0),
            )
            rep_after = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=after_post_snaps,
            )
            self.assertEqual(rep_after["status"], "UNRUN")
            self.assertEqual(rep_after["decision"]["case_id"], 0)

            # mid within 1.0 s margin of post (44.5 s of 45.0 s) -> fails closed UNRUN.
            near_post_snaps = _make_snapshots(
                blocks=8,
                override_run=("arm_b", 1, "rw50_p1_no", 44.5, 45.0),
            )
            rep_near = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=near_post_snaps,
            )
            self.assertEqual(rep_near["status"], "UNRUN")
            self.assertEqual(rep_near["decision"]["case_id"], 0)

            # client_alive=False at mid -> fails closed UNRUN.
            dead_cli_snaps = _make_snapshots(
                blocks=8,
                client_alive_override=("arm_a", 3, "rw50_p1_everysec", False),
            )
            rep_dead = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=dead_cli_snaps,
            )
            self.assertEqual(rep_dead["status"], "UNRUN")
            self.assertEqual(rep_dead["decision"]["case_id"], 0)

            # client_alive missing at mid -> fails closed UNRUN.
            missing_alive_snaps = _make_snapshots(
                blocks=8,
                client_alive_override=("arm_a", 3, "rw50_p1_everysec", None),
            )
            rep_no_alive = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=missing_alive_snaps,
            )
            self.assertEqual(rep_no_alive["status"], "UNRUN")
            self.assertEqual(rep_no_alive["decision"]["case_id"], 0)

            # Pass case (motivating defect fix): long mix16 cell with span 180.0 s
            # and mid at 15.0 s (fraction 0.0833 < 0.10, which failed on 3eb4cbc).
            long_180_snaps = _make_snapshots(
                blocks=8,
                mid_offset_s=15.0,
                cell_span_s=45.0,
                override_run=("arm_c", 1, "rw50_mix16_p16_everysec", 15.0, 180.0),
            )
            rep_180 = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=long_180_snaps,
            )
            self.assertEqual(rep_180["status"], "COMPLETE")
            self.assertTrue(rep_180["mid_snapshot_timing"]["ok"])
            self.assertAlmostEqual(
                rep_180["mid_snapshot_timing"]["runs"]["arm_c_b1_rw50_mix16_p16_everysec"][
                    "mid_fraction"
                ],
                15.0 / 180.0,
                delta=1e-9,
            )

            # Pass case: v1 max observed mix16 span 136.1 s with mid at 15.0 s.
            long_136_snaps = _make_snapshots(
                blocks=8,
                mid_offset_s=15.0,
                cell_span_s=45.0,
                override_run=("arm_b", 1, "rw50_mix16_p16_everysec", 15.0, 136.1),
            )
            rep_136 = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=long_136_snaps,
            )
            self.assertEqual(rep_136["status"], "COMPLETE")
            self.assertTrue(rep_136["mid_snapshot_timing"]["ok"])

            # Pass case: all runs have mid at 15.0 s of a 45.0 s cell, with an earlier
            # discarded block 0 attempt that had a bad mid offset (accepted attempt governs).
            good_snaps = _make_snapshots(blocks=8, mid_offset_s=15.0, cell_span_s=45.0)
            discarded_attempt = [
                {"ts": 1_799_000_000.0, "label": "main_b0_rw50_p16_everysec_pre", "clean": True},
                {
                    "ts": 1_799_000_000.9,
                    "label": "main_b0_rw50_p16_everysec_mid",
                    "clean": False,
                    "client_alive": False,
                },
                {"ts": 1_799_000_045.0, "label": "main_b0_rw50_p16_everysec_post", "clean": True},
            ]
            rep_pass = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=discarded_attempt + good_snaps,
            )
            self.assertEqual(rep_pass["status"], "COMPLETE")
            self.assertTrue(rep_pass["mid_snapshot_timing"]["ok"])
            self.assertAlmostEqual(
                rep_pass["mid_snapshot_timing"]["min_mid_fraction"], 15.0 / 45.0, delta=1e-9
            )

    def test_v2_unrun_on_invalid_null(self) -> None:
        ratios = {
            "rw50_p16_everysec": {
                "main_null": [1.05, 1.06, 1.055, 1.052, 1.048, 1.051, 1.053, 1.049],
            }
        }
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, ratios, blocks=8, reps_per_block=5)
            rep = aa2.analyze_campaign_v2(
                tmp,
                blocks=8,
                reps_per_block=5,
                meta=_locked_meta_v2(),
                snapshots=_make_snapshots(blocks=8),
            )
            self.assertEqual(rep["status"], "UNRUN")
            self.assertEqual(rep["decision"]["case_id"], 0)
            self.assertEqual(rep["cells"]["rw50_p16_everysec"]["status"], "INVALID_NULL")

    def test_v2_scratch_on_any_locked_param_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, blocks=8, reps_per_block=5)
            good_snaps = _make_snapshots(blocks=8)
            for key, bad_val in (
                ("seed_base", 0),
                ("schedule_mode", "arm_major"),
                ("mid_delay_s", 5),
                ("ops_rw_p16", 750000),
                ("server_cpus", "0-3"),
            ):
                m = _locked_meta_v2()
                m["parameters"][key] = bad_val
                rep = aa2.analyze_campaign_v2(
                    tmp, blocks=8, reps_per_block=5, meta=m, snapshots=good_snaps
                )
                self.assertEqual(rep["status"], "SCRATCH", msg=f"override {key}={bad_val}")
                self.assertIsNone(rep["decision"]["case_id"])
            # Missing meta -> SCRATCH
            rep_none = aa2.analyze_campaign_v2(
                tmp, blocks=8, reps_per_block=5, meta=None, snapshots=good_snaps
            )
            self.assertEqual(rep_none["status"], "SCRATCH")

        # Non-locked blocks/reps_per_block -> SCRATCH
        with tempfile.TemporaryDirectory() as tmp:
            _write_synthetic_campaign(tmp, {}, blocks=4, reps_per_block=3)
            rep_b4 = aa2.analyze_campaign_v2(
                tmp,
                blocks=4,
                reps_per_block=3,
                meta=_locked_meta_v2(),
                snapshots=_make_snapshots(blocks=4),
            )
            self.assertEqual(rep_b4["status"], "SCRATCH")

    def test_v2_cli_exits_nonzero_on_unrun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = os.path.join(tmp, "raw")
            logs_dir = os.path.join(tmp, "logs")
            os.makedirs(logs_dir, exist_ok=True)
            _write_synthetic_campaign(raw_dir, {}, blocks=8, reps_per_block=5)
            snap_path = os.path.join(logs_dir, "host_snapshots.jsonl")
            bad_snaps = _make_snapshots(
                blocks=8,
                override_run=("main", 0, "rw50_p16_everysec", 0.9, 45.0),
            )
            with open(snap_path, "w", encoding="utf-8") as f:
                for rec in bad_snaps:
                    f.write(json.dumps(rec) + "\n")
            meta_path = os.path.join(tmp, "campaign_meta.json")
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(_locked_meta_v2(), f)
            out_json = os.path.join(tmp, "out.json")
            script = os.path.join(REPO_ROOT, "scripts", "analyze_aof_ablation_v2.py")
            proc = subprocess.run(
                [
                    sys.executable,
                    script,
                    "--raw-dir",
                    raw_dir,
                    "--blocks",
                    "8",
                    "--reps-per-block",
                    "5",
                    "--meta-json",
                    meta_path,
                    "--snapshots-jsonl",
                    snap_path,
                    "--out-json",
                    out_json,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)
            with open(out_json, encoding="utf-8") as f:
                saved = json.load(f)
            self.assertEqual(saved["status"], "UNRUN")
            self.assertEqual(saved["decision"]["case_id"], 0)


if __name__ == "__main__":
    unittest.main()
