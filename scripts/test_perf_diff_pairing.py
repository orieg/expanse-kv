#!/usr/bin/env python3
"""Unit tests for Campaign D (#117) perf diff user-space symbol pairing checks.

Exercises both ``scripts/check_perf_diff_pairing.py`` and the real
``verify_perf_diff_paired`` + binary-naming layout in
``scripts/diag_pr105_residual.sh`` against two fixtures cut from locked Run 1's
real ``perf diff`` outputs (defective unpaired vs. paired).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
RUNNER_PATH = SCRIPTS_DIR / "diag_pr105_residual.sh"
CHECKER_PATH = SCRIPTS_DIR / "check_perf_diff_pairing.py"
FIXTURES_DIR = SCRIPTS_DIR / "fixtures"
DEFECTIVE_FIXTURE = FIXTURES_DIR / "perf_diff_unpaired_defective.txt"
PAIRED_FIXTURE = FIXTURES_DIR / "perf_diff_paired_valid.txt"

sys.path.insert(0, str(SCRIPTS_DIR))
import check_perf_diff_pairing as pairing


def _extract_shell_function(script_text: str, func_name: str) -> str:
    """Extract a top-level bash function definition by brace matching."""
    start = script_text.find(f"{func_name}() {{")
    if start == -1:
        raise AssertionError(f"{func_name}() not found in {RUNNER_PATH}")
    depth = 0
    end = -1
    for idx in range(start, len(script_text)):
        ch = script_text[idx]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                end = idx + 1
                break
    if end == -1:
        raise AssertionError(f"unterminated {func_name}() in {RUNNER_PATH}")
    return script_text[start:end]


class PerfDiffPairingTests(unittest.TestCase):
    def test_defective_unpaired_fixture_fails_even_with_paired_kernel_and_libc(self) -> None:
        self.assertTrue(DEFECTIVE_FIXTURE.is_file())
        for bin_name in ("expanse-kv", "expanse_p105", "expanse_parent"):
            with self.assertRaises(ValueError):
                pairing.check_perf_diff_file(DEFECTIVE_FIXTURE, bin_name)
        proc = subprocess.run(
            [
                sys.executable,
                str(CHECKER_PATH),
                "--diff-file",
                str(DEFECTIVE_FIXTURE),
                "--binary-name",
                "expanse-kv",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0, "defective fixture must fail CLI check")
        self.assertIn("paired 0 user-space symbols", proc.stderr)

    def test_paired_valid_fixture_passes(self) -> None:
        self.assertTrue(PAIRED_FIXTURE.is_file())
        paired = pairing.check_perf_diff_file(PAIRED_FIXTURE, "expanse-kv")
        self.assertGreaterEqual(len(paired), 7)
        self.assertIn("<expanse_trie::sync::StrReader>::get", paired)
        proc = subprocess.run(
            [
                sys.executable,
                str(CHECKER_PATH),
                "--diff-file",
                str(PAIRED_FIXTURE),
                "--binary-name",
                "expanse-kv",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"paired fixture failed: {proc.stderr}")
        self.assertIn("paired_symbols=", proc.stdout)

    def test_extracted_runner_verify_perf_diff_paired_writes_unrun_on_defective_and_passes_on_paired(
        self,
    ) -> None:
        runner_text = RUNNER_PATH.read_text(encoding="utf-8")
        verify_fn = _extract_shell_function(runner_text, "verify_perf_diff_paired")
        unrun_fn = _extract_shell_function(runner_text, "write_unrun_fallback")

        with tempfile.TemporaryDirectory() as td:
            out_prefix = Path(td) / "diag_out"
            harness = f"""#!/usr/bin/env bash
set -euo pipefail
REPO_ROOT="{REPO_ROOT}"
OUT_PREFIX="{out_prefix}"
REPORT_WRITTEN=0
ABORT_REASON=""
SERVER_PID=""
STRACE_PID=""
CLIENT_SHA="c"
PARENT_SHA="p"
P105_SHA="d"
PARENT_CTR_SHA="pc"
P105_CTR_SHA="dc"
{unrun_fn}
trap write_unrun_fallback EXIT
{verify_fn}
verify_perf_diff_paired "$1" "expanse-kv" "test_case"
REPORT_WRITTEN=1
"""
            harness_path = Path(td) / "harness.sh"
            harness_path.write_text(harness, encoding="utf-8")
            os.chmod(harness_path, 0o755)

            bad = subprocess.run(
                ["bash", str(harness_path), str(DEFECTIVE_FIXTURE)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(bad.returncode, 0, "runner check must exit non-zero on defective diff")
            unrun_json = Path(f"{out_prefix}.json")
            self.assertTrue(unrun_json.is_file(), "runner must write UNRUN JSON on pairing failure")
            payload = json.loads(unrun_json.read_text(encoding="utf-8"))
            self.assertEqual(payload.get("status"), "UNRUN")
            self.assertIn("paired 0 user-space symbols", payload.get("abort_reason", ""))

            unrun_json.unlink()
            good = subprocess.run(
                ["bash", str(harness_path), str(PAIRED_FIXTURE)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(good.returncode, 0, f"runner check failed on paired diff: {good.stderr}")
            self.assertFalse(unrun_json.exists())

    def test_runner_uses_identical_basename_for_parent_and_p105_and_checks_both_diffs(
        self,
    ) -> None:
        runner_text = RUNNER_PATH.read_text(encoding="utf-8")
        m_parent = re.search(r'^BIN_PARENT="([^"]+)"$', runner_text, re.MULTILINE)
        m_p105 = re.search(r'^BIN_P105="([^"]+)"$', runner_text, re.MULTILINE)
        self.assertIsNotNone(m_parent, "BIN_PARENT definition missing in diag_pr105_residual.sh")
        self.assertIsNotNone(m_p105, "BIN_P105 definition missing in diag_pr105_residual.sh")
        assert m_parent is not None
        assert m_p105 is not None
        parent_path = m_parent.group(1)
        p105_path = m_p105.group(1)
        self.assertNotEqual(parent_path, p105_path, "parent and p105 must live in distinct directories")
        self.assertEqual(
            os.path.basename(parent_path),
            os.path.basename(p105_path),
            "parent and p105 frame-pointer binaries must share the exact same basename for perf diff pairing",
        )
        self.assertEqual(os.path.basename(parent_path), "expanse-kv")
        self.assertIn(
            'verify_perf_diff_paired "$diff_pvp" "expanse-kv"',
            runner_text,
            "parent_vs_p105 perf diff must invoke verify_perf_diff_paired",
        )
        self.assertIn(
            'verify_perf_diff_paired "$diff_null" "expanse-kv"',
            runner_text,
            "p105_null perf diff must invoke verify_perf_diff_paired",
        )

    def test_extracted_server_bin_for_arm_maps_each_arm_and_rejects_unknown(self) -> None:
        runner_text = RUNNER_PATH.read_text(encoding="utf-8")
        arm_fn = _extract_shell_function(runner_text, "server_bin_for_arm")
        bin_defs = "\n".join(
            line
            for line in runner_text.splitlines()
            if re.match(r'^BIN_(PARENT|P105|PARENT_CTR|P105_CTR)="[^"]+"$', line)
        )
        self.assertEqual(len(bin_defs.splitlines()), 4, "expected 4 BIN_* definitions")

        with tempfile.TemporaryDirectory() as td:
            harness = f"""#!/usr/bin/env bash
set -euo pipefail
ART_DIR="/tmp/art_test"
ABORT_REASON=""
{bin_defs}
{arm_fn}
server_bin_for_arm "$1"
"""
            harness_path = Path(td) / "arm_harness.sh"
            harness_path.write_text(harness, encoding="utf-8")
            os.chmod(harness_path, 0o755)

            def resolve(arm: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["bash", str(harness_path), arm],
                    capture_output=True,
                    text=True,
                    check=False,
                )

            paths: dict[str, str] = {}
            for arm in ("parent", "p105", "p105_null", "parent_ctr", "p105_ctr"):
                res = resolve(arm)
                self.assertEqual(res.returncode, 0, f"arm {arm} failed: {res.stderr}")
                paths[arm] = res.stdout.strip()

            self.assertNotEqual(paths["parent"], paths["p105"])
            self.assertEqual(os.path.basename(paths["parent"]), "expanse-kv")
            self.assertEqual(os.path.basename(paths["p105"]), "expanse-kv")
            self.assertEqual(
                paths["p105_null"],
                paths["p105"],
                "p105_null must resolve to the exact p105 binary path",
            )
            self.assertNotEqual(paths["p105_null"], paths["parent"])
            self.assertEqual(
                len({paths["parent"], paths["p105"], paths["parent_ctr"], paths["p105_ctr"]}),
                4,
                "parent, p105, parent_ctr, and p105_ctr must resolve to 4 distinct paths",
            )
            self.assertEqual(os.path.basename(paths["parent_ctr"]), "expanse_parent_ctr")
            self.assertEqual(os.path.basename(paths["p105_ctr"]), "expanse_p105_ctr")

            unknown = resolve("bogus_arm")
            self.assertNotEqual(unknown.returncode, 0, "unknown arm must exit non-zero")
            self.assertIn("unknown diagnostic server arm", unknown.stderr)


if __name__ == "__main__":
    unittest.main()
