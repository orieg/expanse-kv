"""Reference-pinned unit tests for scripts/prereg_bounds.py (AGENTS.md §8.8)."""

from __future__ import annotations

import itertools
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prereg_bounds as pb


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class PreregBoundsTests(unittest.TestCase):
    def test_block_t_ci95_pinned_to_committed_pr105_optd_combo_artifact(self) -> None:
        artifact = os.path.join(
            REPO_ROOT, "results", "phase4", "pr105_optd_combo_bench.json"
        )
        with open(artifact, encoding="utf-8") as f:
            data = json.load(f)
        ref = data["sub_b_rw"]["rw50_p16_everysec"]["combo_over_base_block_t"]
        mean, lo, hi, sd = pb.block_t_ci95(ref["block_ratios"])
        self.assertAlmostEqual(mean, ref["point"], places=12)
        # Committed runner used 3-decimal t_crit=3.182; exact t_0.975,3 differs by <2e-6.
        self.assertAlmostEqual(lo, ref["ci95"][0], delta=1e-5)
        self.assertAlmostEqual(hi, ref["ci95"][1], delta=1e-5)
        self.assertAlmostEqual(sd, 0.0087616, places=5)

    def test_paired_diff_ci95_constant_offset_with_tolerance(self) -> None:
        a = [0.90, 0.91, 0.89, 0.90]
        c = [0.75, 0.76, 0.74, 0.75]
        mean, lo, hi, sd = pb.paired_diff_ci95(a, c)
        self.assertAlmostEqual(mean, 0.15, delta=1e-12)
        self.assertAlmostEqual(lo, 0.15, delta=1e-12)
        self.assertAlmostEqual(hi, 0.15, delta=1e-12)
        self.assertAlmostEqual(sd, 0.0, delta=1e-12)

    def test_mde_paired_t_central_pinned(self) -> None:
        hw, mde = pb.mde_paired_t_central(0.0088, 4)
        self.assertAlmostEqual(hw, 0.014002763743250757, delta=1e-12)
        self.assertAlmostEqual(mde, 0.018308041916320384, delta=1e-12)

    def test_sim_null_invalid_rate_pinned_exact_values(self) -> None:
        r_88 = pb.sim_null_invalid_rate(
            sd=0.0088, n_blocks=4, half_band=0.04, trials=40_000, seed=42
        )
        r_99 = pb.sim_null_invalid_rate(
            sd=0.0099, n_blocks=4, half_band=0.04, trials=40_000, seed=42
        )
        self.assertEqual(r_88, 0.00055)
        self.assertEqual(r_99, 0.003325)

    def test_classify_lower_bound_strict_unrounded(self) -> None:
        self.assertEqual(pb.classify_lower_bound(0.90, 0.95, 0.90), "P")
        self.assertEqual(pb.classify_lower_bound(0.899999, 0.95, 0.90), "I")
        self.assertEqual(pb.classify_lower_bound(0.80, 0.899999, 0.90), "F")
        self.assertEqual(pb.classify_lower_bound(0.80, 0.90, 0.90), "I")

    def test_check_null_equivalence_band(self) -> None:
        self.assertEqual(pb.check_null_equivalence(0.96, 1.04, 0.04), "OK")
        self.assertEqual(pb.check_null_equivalence(0.9599, 1.02, 0.04), "INVALID_NULL")
        self.assertEqual(pb.check_null_equivalence(0.98, 1.0401, 0.04), "INVALID_NULL")

    def test_invalid_inputs_raise_value_error(self) -> None:
        with self.assertRaises(ValueError):
            pb.block_t_ci95([1.0, 1.0])  # df=1 unsupported
        with self.assertRaises(ValueError):
            pb.block_t_ci95([1.0, float("nan"), 1.0, 1.0])
        with self.assertRaises(ValueError):
            pb.paired_diff_ci95([1.0, 1.0, 1.0, 1.0], [1.0, 1.0, 1.0])
        with self.assertRaises(ValueError):
            pb.mde_paired_t_central(-0.01, 4)
        with self.assertRaises(ValueError):
            pb.sim_null_invalid_rate(0.01, 4, 0.0)
        with self.assertRaises(ValueError):
            pb.classify_lower_bound(0.95, 0.90, 0.90)

    def test_decide_aof_ablation_case_0_unrun_and_invalid_null(self) -> None:
        cases: list[tuple[pb.CellHealth, pb.CellHealth, int]] = [
            ("UNRUN", "OK", 0),
            ("OK", "UNRUN", 0),
            ("INVALID_NULL", "OK", 1),
            ("OK", "INVALID_NULL", 1),
            ("OK", "OK", 2),
        ]
        for rw_st, mix_st, inv_cnt in cases:
            dec = pb.decide_aof_ablation(
                rw_status=rw_st,
                mix_status=mix_st,
                invalid_null_cell_count=inv_cnt,
                c_rw="P",
                c_mix="P",
                a_rw="P",
                a_mix="P",
                d_rw="P",
                d_mix="P",
            )
            self.assertEqual(dec.case_id, 0)
            self.assertEqual(dec.outcome, "UNRUN")

    def test_decide_aof_ablation_exhaustive_729_state_enumeration(self) -> None:
        counts: dict[int, int] = {1: 0, 2: 0, 3: 0, 4: 0, 5: 0}
        total = 0
        for c_rw, c_mix, a_rw, a_mix, d_rw, d_mix in itertools.product(
            ("P", "F", "I"), repeat=6
        ):
            total += 1
            dec = pb.decide_aof_ablation(
                rw_status="OK",
                mix_status="OK",
                invalid_null_cell_count=0,
                c_rw=c_rw,
                c_mix=c_mix,
                a_rw=a_rw,
                a_mix=a_mix,
                d_rw=d_rw,
                d_mix=d_mix,
            )
            self.assertIn(dec.case_id, counts)
            counts[dec.case_id] += 1

            # Structural invariants across all 729 states:
            if c_rw == "P" and c_mix == "P":
                self.assertEqual(dec.case_id, 1)
                self.assertEqual(dec.outcome, "CANDIDATE_PR_ARM_C")
            if dec.outcome == "PROCEED_D":
                self.assertEqual(dec.case_id, 3)
                # Never proceed to D if either workload's no-op ceiling is F.
                self.assertNotEqual(a_rw, "F")
                self.assertNotEqual(a_mix, "F")
                self.assertTrue(
                    (d_rw == "P" and (a_rw == "P" or c_rw == "P"))
                    or (d_mix == "P" and (a_mix == "P" or c_mix == "P"))
                )
            if dec.case_id == 2:
                self.assertEqual(dec.outcome, "STOP_D")
                self.assertEqual((a_rw, a_mix), ("F", "F"))
            if dec.case_id == 4:
                self.assertEqual(dec.outcome, "STOP_D")
                self.assertEqual((d_rw, d_mix), ("F", "F"))

        self.assertEqual(total, 729)
        self.assertEqual(sum(counts.values()), 729)
        # Pin exact partition counts across all 729 valid states:
        # Case 1: 3^4 = 81; Case 2: 8 * 3^2 = 72; Case 3: 108; Case 4: 8 * 8 = 64; Case 5: 404.
        self.assertEqual(counts, {1: 81, 2: 72, 3: 108, 4: 64, 5: 404})


if __name__ == "__main__":
    unittest.main()
