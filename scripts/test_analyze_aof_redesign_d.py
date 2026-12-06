"""Unit tests for scripts/analyze_aof_redesign_d.py and scripts/bench_aof_redesign_d.sh."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from typing import Any

SCRIPTS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPTS_DIR)
sys.path.insert(0, SCRIPTS_DIR)

import analyze_aof_ablation_v2 as aa_v2
import analyze_aof_redesign_d as aard
import prereg_bounds as pb

SYNTH_MAIN_SHA = "1111111111111111111111111111111111111111"
SYNTH_REDESIGN_SHA = "2222222222222222222222222222222222222222"


def _make_meta(
    *,
    main_sha: str | None = SYNTH_MAIN_SHA,
    redesign_sha: str | None = SYNTH_REDESIGN_SHA,
    param_overrides: dict[str, object] | None = None,
) -> dict[str, object]:
    params: dict[str, object] = dict(aard.LOCKED_PARAMS_REDESIGN_D)
    if param_overrides:
        params.update(param_overrides)
    arms: dict[str, object] = {
        "client": aard.LOCKED_CLIENT_SHA,
        "main": main_sha,
        "main_null": main_sha,
    }
    if redesign_sha is not None:
        arms["redesign_d"] = redesign_sha
    return {
        "arms": arms,
        "binary_sha256": {
            "client": "a" * 64,
            "main": "b" * 64,
            "main_null": "b" * 64,
            "redesign_d": "c" * 64,
        },
        "parameters": params,
    }


def _make_sigkill_ok(commit: str = SYNTH_REDESIGN_SHA) -> dict[str, Any]:
    return {
        "passed": True,
        "commit": commit,
        "checks": [
            {
                "name": name,
                "package": pkg,
                "target": target,
                "exact_path": exact_path,
                "passed": 1,
                "failed": 0,
                "ignored": 0,
                "exit_code": 0,
                "ok": True,
            }
            for name, pkg, target, exact_path in aard.REQUIRED_SIGKILL_GATE_CHECKS
        ],
    }


def _make_valid_snapshots(blocks: int = 8) -> list[dict[str, object]]:
    snaps: list[dict[str, object]] = []
    t = 1000.0
    for b in range(blocks):
        for cell in aard.CELLS:
            for arm in aard.ARMS:
                prefix = f"{arm}_b{b}_{cell}"
                snaps.append({"label": f"{prefix}_pre", "ts": t, "clean": True})
                snaps.append(
                    {
                        "label": f"{prefix}_mid",
                        "ts": t + 15.5,
                        "clean": True,
                        "client_alive": True,
                    }
                )
                snaps.append({"label": f"{prefix}_post", "ts": t + 45.0, "clean": True})
                t += 50.0
    return snaps


def _write_synthetic_raw(
    raw_dir: str,
    *,
    blocks: int = 8,
    reps: int = 5,
    redesign_ratios_by_cell: dict[str, list[float]] | None = None,
    null_ratios_by_cell: dict[str, list[float]] | None = None,
) -> None:
    default_redesign = [0.95, 0.96, 0.94, 0.95, 0.97, 0.95, 0.96, 0.95]
    default_null = [1.002, 0.998, 1.001, 0.999, 1.003, 0.997, 1.000, 1.001]
    base_qps = 1_000_000.0
    for cell in aard.CELLS:
        r_d = (
            redesign_ratios_by_cell[cell]
            if redesign_ratios_by_cell and cell in redesign_ratios_by_cell
            else default_redesign
        )
        r_n = (
            null_ratios_by_cell[cell]
            if null_ratios_by_cell and cell in null_ratios_by_cell
            else default_null
        )
        for b in range(blocks):
            for arm, mult in (
                ("main", 1.0),
                ("main_null", r_n[b]),
                ("redesign_d", r_d[b]),
            ):
                d = os.path.join(raw_dir, arm, f"block_{b}")
                os.makedirs(d, exist_ok=True)
                qps = base_qps * mult
                payload = {
                    "error_replies": 0,
                    "replicates_qps": [qps] * reps,
                    "qps_mean": qps,
                    "batch_p99_us_mean": 500.0,
                    "checksum": 123456789,
                }
                with open(os.path.join(d, f"{cell}.json"), "w", encoding="utf-8") as f:
                    json.dump(payload, f)


class AnalyzeAofRedesignDTests(unittest.TestCase):
    def test_seed_bands_pairwise_disjoint_across_v1_v2_and_redesign_d(self) -> None:
        # Prior v1: seed_base=0, B=4 x 5 -> 0..19.
        v1_seeds = set(range(0, 0 + 4 * 5))
        # Prior v2: seed_base=100, B=8 x 5 -> 100..139.
        v2_base = int(aa_v2.LOCKED_PARAMS_V2["seed_base"])
        v2_n = int(aa_v2.LOCKED_PARAMS_V2["blocks"]) * int(
            aa_v2.LOCKED_PARAMS_V2["reps_per_block"]
        )
        v2_seeds = set(range(v2_base, v2_base + v2_n))
        # Redesign D: seed_base=200, B=8 x 5 -> 200..239.
        rd_base = int(aard.LOCKED_PARAMS_REDESIGN_D["seed_base"])
        rd_n = int(aard.LOCKED_PARAMS_REDESIGN_D["blocks"]) * int(
            aard.LOCKED_PARAMS_REDESIGN_D["reps_per_block"]
        )
        rd_seeds = set(range(rd_base, rd_base + rd_n))

        self.assertEqual((min(v1_seeds), max(v1_seeds)), (0, 19))
        self.assertEqual((min(v2_seeds), max(v2_seeds)), (100, 139))
        self.assertEqual((min(rd_seeds), max(rd_seeds)), (200, 239))
        self.assertTrue(v1_seeds.isdisjoint(v2_seeds))
        self.assertTrue(v1_seeds.isdisjoint(rd_seeds))
        self.assertTrue(v2_seeds.isdisjoint(rd_seeds))

    def test_runner_refuses_to_run_when_redesign_d_sha_unset(self) -> None:
        runner = os.path.join(SCRIPTS_DIR, "bench_aof_redesign_d.sh")
        res = subprocess.run(
            ["bash", runner, "--dry-run"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("REDESIGN_D_SHA", res.stderr)

    def test_pass_verdict_on_synthetic_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(td)
            report = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["decision"]["case_id"], 1)
            self.assertEqual(report["decision"]["outcome"], "PASS")
            self.assertEqual(
                report["predicates"],
                {"g_rw_everysec": "P", "g_mix_everysec": "P", "g_rw_no": "P"},
            )
            self.assertEqual(report["invalid_null_cell_count"], 0)
            self.assertTrue(report["mid_snapshot_timing"]["ok"])
            self.assertTrue(report["sigkill_gate"]["passed"])

    def test_fail_verdict_when_rw_no_gate_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(
                td,
                redesign_ratios_by_cell={
                    "rw50_p16_no": [0.82, 0.83, 0.81, 0.82, 0.84, 0.82, 0.83, 0.82],
                },
            )
            report = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["decision"]["case_id"], 2)
            self.assertEqual(report["decision"]["outcome"], "FAIL")
            self.assertEqual(report["predicates"]["g_rw_no"], "F")
            self.assertEqual(report["predicates"]["g_rw_everysec"], "P")
            self.assertEqual(report["predicates"]["g_mix_everysec"], "P")

    def test_intermediate_verdict_when_hard_gate_straddles_floor(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(
                td,
                redesign_ratios_by_cell={
                    "rw50_mix16_p16_everysec": [
                        0.83,
                        0.87,
                        0.84,
                        0.86,
                        0.85,
                        0.86,
                        0.84,
                        0.85,
                    ],
                },
            )
            report = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(report["status"], "COMPLETE")
            self.assertEqual(report["decision"]["case_id"], 3)
            self.assertEqual(report["decision"]["outcome"], "INTERMEDIATE")
            self.assertEqual(report["predicates"]["g_mix_everysec"], "I")

    def test_unrun_on_missing_or_failed_sigkill_record(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(td)
            # Missing sigkill record.
            rep_missing = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record=None,
                sigkill_error="missing sigkill_gate.json",
            )
            self.assertEqual(rep_missing["status"], "UNRUN")
            self.assertEqual(rep_missing["decision"]["case_id"], 0)
            self.assertEqual(rep_missing["decision"]["outcome"], "UNRUN")

            # Failed sigkill record.
            rep_failed = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record={"passed": False, "commit": SYNTH_REDESIGN_SHA},
            )
            self.assertEqual(rep_failed["status"], "UNRUN")
            self.assertEqual(rep_failed["decision"]["outcome"], "UNRUN")

            # Mismatched commit SHA in sigkill record.
            rep_mismatch = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record={"passed": True, "commit": "3" * 40},
            )
            self.assertEqual(rep_mismatch["status"], "UNRUN")
            self.assertEqual(rep_mismatch["decision"]["outcome"], "UNRUN")

    def test_unrun_on_missing_redesign_d_commit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(td)
            report = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(redesign_sha=None),
                snapshots=_make_valid_snapshots(),
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(report["status"], "UNRUN")
            self.assertEqual(report["decision"]["case_id"], 0)
            self.assertEqual(report["decision"]["outcome"], "UNRUN")
            self.assertIn("redesign_d", report["decision"]["reason"])

    def test_unrun_on_invalid_null_and_mid_window_violation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Invalid null on a governing cell forces UNRUN.
            _write_synthetic_raw(
                td,
                null_ratios_by_cell={
                    "rw50_p16_everysec": [
                        1.08,
                        0.92,
                        1.09,
                        0.91,
                        1.07,
                        0.93,
                        1.06,
                        0.94,
                    ],
                },
            )
            rep_null = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=_make_valid_snapshots(),
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(rep_null["status"], "UNRUN")
            self.assertEqual(rep_null["decision"]["outcome"], "UNRUN")
            self.assertEqual(rep_null["cells"]["rw50_p16_everysec"]["status"], "INVALID_NULL")

        with tempfile.TemporaryDirectory() as td:
            # Mid-window violation (0.9 s offset < 15.0 s) forces UNRUN.
            _write_synthetic_raw(td)
            bad_snaps = _make_valid_snapshots()
            bad_snaps[1]["ts"] = float(bad_snaps[0]["ts"]) + 0.9
            rep_mid = aard.analyze_campaign_redesign_d(
                td,
                meta=_make_meta(),
                snapshots=bad_snaps,
                sigkill_record=_make_sigkill_ok(),
            )
            self.assertEqual(rep_mid["status"], "UNRUN")
            self.assertEqual(rep_mid["decision"]["outcome"], "UNRUN")
            self.assertFalse(rep_mid["mid_snapshot_timing"]["ok"])

    def test_scratch_on_non_locked_param_override_and_cli_exit_code(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            raw_dir = os.path.join(td, "raw")
            logs_dir = os.path.join(td, "logs")
            os.makedirs(logs_dir)
            _write_synthetic_raw(raw_dir)
            meta_path = os.path.join(td, "campaign_meta.json")
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(_make_meta(param_overrides={"ops_rw_p16": 100000}), f)
            snap_path = os.path.join(logs_dir, "host_snapshots.jsonl")
            with open(snap_path, "w", encoding="utf-8") as f:
                for rec in _make_valid_snapshots():
                    f.write(json.dumps(rec) + "\n")
            sigkill_path = os.path.join(td, "sigkill_gate.json")
            with open(sigkill_path, "w", encoding="utf-8") as f:
                json.dump(_make_sigkill_ok(), f)
            out_json = os.path.join(td, "report.json")

            res = subprocess.run(
                [
                    sys.executable,
                    os.path.join(SCRIPTS_DIR, "analyze_aof_redesign_d.py"),
                    "--raw-dir",
                    raw_dir,
                    "--meta-json",
                    meta_path,
                    "--snapshots-jsonl",
                    snap_path,
                    "--sigkill-json",
                    sigkill_path,
                    "--out-json",
                    out_json,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            with open(out_json, encoding="utf-8") as f:
                report = json.load(f)
            self.assertEqual(report["status"], "SCRATCH")
            self.assertEqual(report["decision"]["outcome"], "SCRATCH")

            # Missing sigkill_gate.json via CLI exits non-zero.
            os.unlink(sigkill_path)
            res_unrun = subprocess.run(
                [
                    sys.executable,
                    os.path.join(SCRIPTS_DIR, "analyze_aof_redesign_d.py"),
                    "--raw-dir",
                    raw_dir,
                    "--meta-json",
                    meta_path,
                    "--snapshots-jsonl",
                    snap_path,
                    "--sigkill-json",
                    sigkill_path,
                    "--out-json",
                    out_json,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(res_unrun.returncode, 0)
            with open(out_json, encoding="utf-8") as f:
                rep_unrun = json.load(f)
            self.assertEqual(rep_unrun["status"], "UNRUN")
            self.assertEqual(rep_unrun["decision"]["outcome"], "UNRUN")

    def test_unrun_when_sigkill_check_ran_zero_tests_missing_or_failed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _write_synthetic_raw(td)
            snaps = _make_valid_snapshots()
            meta = _make_meta()

            # 1. Required check ran zero tests (passed=0, exit_code=0, top-level passed=True) -> UNRUN.
            zero_rec = _make_sigkill_ok()
            checks_zero = list(zero_rec["checks"])
            checks_zero[0] = dict(checks_zero[0], passed=0)
            zero_rec["checks"] = checks_zero
            rep_zero = aard.analyze_campaign_redesign_d(
                td, meta=meta, snapshots=snaps, sigkill_record=zero_rec
            )
            self.assertEqual(rep_zero["status"], "UNRUN")
            self.assertEqual(rep_zero["decision"]["case_id"], 0)
            self.assertEqual(rep_zero["decision"]["outcome"], "UNRUN")
            self.assertIn("passed=0", rep_zero["sigkill_gate"]["reason"])

            # 2. Missing one required check -> UNRUN.
            missing_rec = _make_sigkill_ok()
            missing_rec["checks"] = list(missing_rec["checks"])[:-1]
            rep_missing = aard.analyze_campaign_redesign_d(
                td, meta=meta, snapshots=snaps, sigkill_record=missing_rec
            )
            self.assertEqual(rep_missing["status"], "UNRUN")
            self.assertEqual(rep_missing["decision"]["outcome"], "UNRUN")
            self.assertIn("missing required check", rep_missing["sigkill_gate"]["reason"])

            # 3. Required check has failed > 0 -> UNRUN.
            failed_rec = _make_sigkill_ok()
            checks_fail = list(failed_rec["checks"])
            checks_fail[1] = dict(checks_fail[1], failed=1)
            failed_rec["checks"] = checks_fail
            rep_failed = aard.analyze_campaign_redesign_d(
                td, meta=meta, snapshots=snaps, sigkill_record=failed_rec
            )
            self.assertEqual(rep_failed["status"], "UNRUN")
            self.assertEqual(rep_failed["decision"]["outcome"], "UNRUN")
            self.assertIn("failed=1", rep_failed["sigkill_gate"]["reason"])

            # 4. Required check has non-zero exit_code -> UNRUN.
            rc_rec = _make_sigkill_ok()
            checks_rc = list(rc_rec["checks"])
            checks_rc[2] = dict(checks_rc[2], exit_code=101)
            rc_rec["checks"] = checks_rc
            rep_rc = aard.analyze_campaign_redesign_d(
                td, meta=meta, snapshots=snaps, sigkill_record=rc_rec
            )
            self.assertEqual(rep_rc["status"], "UNRUN")
            self.assertEqual(rep_rc["decision"]["outcome"], "UNRUN")
            self.assertIn("exit_code=101", rep_rc["sigkill_gate"]["reason"])

    def test_parse_cargo_test_results_zero_match_filtered_multi_binary_and_failed(
        self,
    ) -> None:
        # Case 1: 0 passed; 0 failed; 0 filtered out.
        sample_zero = (
            "running 0 tests\n\n"
            "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; "
            "0 filtered out; finished in 0.00s\n"
        )
        c0 = aard.parse_cargo_test_results(sample_zero)
        self.assertEqual(
            c0,
            {
                "passed": 0,
                "failed": 0,
                "ignored": 0,
                "measured": 0,
                "filtered_out": 0,
                "summary_lines": 1,
            },
        )

        # Case 2: 0 passed; 0 failed; N filtered out (substring/exact matched nothing).
        sample_filtered = (
            "     Running tests/server_integration.rs (target/debug/deps/server_integration-abc)\n\n"
            "running 0 tests\n\n"
            "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; "
            "42 filtered out; finished in 0.00s\n"
        )
        cf = aard.parse_cargo_test_results(sample_filtered)
        self.assertEqual(cf["passed"], 0)
        self.assertEqual(cf["failed"], 0)
        self.assertEqual(cf["filtered_out"], 42)
        self.assertEqual(cf["summary_lines"], 1)

        # Case 3: Multi-binary sum across lib + integration binary.
        sample_multi = (
            "running 1 test\n"
            "test router::tests::a ... ok\n"
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; "
            "63 filtered out; finished in 0.12s\n"
            "running 2 tests\n"
            "test b ... ok\n"
            "test c ... ok\n"
            "test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; "
            "10 filtered out; finished in 0.34s\n"
        )
        cm = aard.parse_cargo_test_results(sample_multi)
        self.assertEqual(cm["passed"], 3)
        self.assertEqual(cm["failed"], 0)
        self.assertEqual(cm["ignored"], 1)
        self.assertEqual(cm["filtered_out"], 73)
        self.assertEqual(cm["summary_lines"], 2)

        # Case 4: Failing test binary.
        sample_fail = (
            "running 1 test\n"
            "test sigkill_zero_acked_write_loss_under_everysec_and_no ... FAILED\n"
            "test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; "
            "15 filtered out; finished in 0.45s\n"
        )
        cx = aard.parse_cargo_test_results(sample_fail)
        self.assertEqual(cx["passed"], 0)
        self.assertEqual(cx["failed"], 1)
        self.assertEqual(cx["filtered_out"], 15)

    def test_runner_check_specs_match_analyzer_required_checks(self) -> None:
        self.assertEqual(len(aard.REQUIRED_SIGKILL_GATE_CHECKS), 9)
        runner_path = os.path.join(SCRIPTS_DIR, "bench_aof_redesign_d.sh")
        with open(runner_path, encoding="utf-8") as f:
            runner_text = f.read()
        for name, pkg, target, exact_path in aard.REQUIRED_SIGKILL_GATE_CHECKS:
            expected_spec = f'"{name}|{pkg}|{target}|{exact_path}"'
            self.assertIn(expected_spec, runner_text)
        self.assertNotIn('"handle_resp_conn"', runner_text)


if __name__ == "__main__":
    unittest.main()
