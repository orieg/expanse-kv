#!/usr/bin/env python3
"""Tests for snapshot_host(), meta-builder null handling, and missing-top preflight.

Extracts the real snapshot_host() function and real meta-builder heredoc directly
from scripts/bench_aof_ablation.sh and scripts/diag_pr105_residual.sh and executes
them under bash/python3 with stubbed top/awk/check_free_gib so every test runs
identically on macOS and Linux CI without skipping.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from typing import Any

SCRIPTS_DIR = os.path.dirname(os.path.abspath(__file__))
RUNNERS: tuple[tuple[str, str], ...] = (
    ("bench_aof_ablation", os.path.join(SCRIPTS_DIR, "bench_aof_ablation.sh")),
    ("diag_pr105_residual", os.path.join(SCRIPTS_DIR, "diag_pr105_residual.sh")),
)

TOP_HEADER = (
    "top - 00:00:00 up 1 day,  0:00,  0 users,  load average: 0.10, 0.10, 0.10\n"
    "Tasks:  2 total,   1 running,   1 sleeping,   0 stopped,   0 zombie\n"
    "  PID USER      PR  NI    VIRT    RES    SHR S  %CPU  %MEM     TIME+ COMMAND\n"
)
GOOD_IDLE_ROW = (
    "  99999 user      20   0  100000   4000   2000 S   1.5   0.1   0:00.10 idleproc\n"
)


def _extract_snapshot_host(script_path: str) -> str:
    with open(script_path, encoding="utf-8") as f:
        lines = f.readlines()
    start = None
    end = None
    in_py = False
    for idx, line in enumerate(lines):
        if start is None:
            if line.startswith("snapshot_host() {"):
                start = idx
            continue
        if "<<'PY'" in line:
            in_py = True
            continue
        if in_py:
            if line.strip() == "PY":
                in_py = False
            continue
        if line.strip() == "}":
            end = idx
            break
    if start is None or end is None:
        raise AssertionError(f"could not extract snapshot_host() from {script_path}")
    return "".join(lines[start : end + 1])


def _extract_meta_builder_py(script_path: str, marker: str) -> str:
    with open(script_path, encoding="utf-8") as f:
        lines = f.readlines()
    start = None
    end = None
    for idx, line in enumerate(lines):
        if start is None:
            if marker in line:
                # Advance to the <<'PY' heredoc start.
                for j in range(idx, min(idx + 15, len(lines))):
                    if "<<'PY'" in lines[j]:
                        start = j + 1
                        break
                continue
        elif line.strip() == "PY":
            end = idx
            break
    if start is None or end is None:
        raise AssertionError(f"could not extract meta builder ({marker}) from {script_path}")
    return "".join(lines[start:end])


def _write_exec(path: str, content: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _run_extracted_snapshot(
    script_path: str,
    top_stdout: str,
    top_rc: int = 0,
    ignore_pids: str = "",
    free_gib: int = 50,
) -> tuple[int, dict[str, Any]]:
    fn_src = _extract_snapshot_host(script_path)
    with tempfile.TemporaryDirectory() as tmp:
        bin_dir = os.path.join(tmp, "bin")
        art_dir = os.path.join(tmp, "art")
        os.makedirs(bin_dir, exist_ok=True)
        os.makedirs(os.path.join(art_dir, "logs"), exist_ok=True)

        top_payload = os.path.join(tmp, "top_payload.txt")
        with open(top_payload, "w", encoding="utf-8") as f:
            f.write(top_stdout)

        # Stub top enforces LC_ALL=C (exits 99 if caller did not force LC_ALL=C).
        _write_exec(
            os.path.join(bin_dir, "top"),
            "#!/usr/bin/env bash\n"
            'if [[ "${LC_ALL:-}" != "C" ]]; then\n'
            '  echo "ERROR: expected LC_ALL=C, got ${LC_ALL:-<unset>}" >&2\n'
            "  exit 99\n"
            "fi\n"
            f'cat "{top_payload}"\n'
            f"exit {top_rc}\n",
        )

        # Stub awk for /proc/loadavg so macOS (which lacks /proc/loadavg) runs identically.
        real_awk = shutil.which("awk")
        assert real_awk is not None
        _write_exec(
            os.path.join(bin_dir, "awk"),
            "#!/usr/bin/env bash\n"
            'for a in "$@"; do\n'
            '  if [[ "$a" == "/proc/loadavg" ]]; then echo "0.42"; exit 0; fi\n'
            "done\n"
            f'exec "{real_awk}" "$@"\n',
        )

        wrapper = os.path.join(tmp, "run.sh")
        _write_exec(
            wrapper,
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            f'ART_DIR="{art_dir}"\n'
            "MIN_FREE_GIB=20\n"
            f"check_free_gib() {{ echo {free_gib}; }}\n"
            f"{fn_src}\n"
            f'snapshot_host "test_label" "{ignore_pids}"\n',
        )

        env = os.environ.copy()
        env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
        # Set a non-C locale in the caller environment so LC_ALL=C on top is tested.
        env["LC_ALL"] = "fr_FR.UTF-8"
        proc = subprocess.run(
            ["bash", wrapper],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        snap_path = os.path.join(art_dir, "logs", "host_snapshots.jsonl")
        with open(snap_path, encoding="utf-8") as f:
            lines = [ln.strip() for ln in f if ln.strip()]
        assert len(lines) == 1, f"expected 1 snapshot line, got {len(lines)}"
        return proc.returncode, json.loads(lines[0])


class SnapshotHostTests(unittest.TestCase):
    def test_top_nonzero_rc_with_empty_and_valid_idle_output_marks_unavailable(self) -> None:
        valid_idle = TOP_HEADER + GOOD_IDLE_ROW + "\n" + TOP_HEADER + GOOD_IDLE_ROW
        for name, path in RUNNERS:
            for label, payload, top_rc in (
                ("empty_rc127", "", 127),
                ("valid_idle_rc1", valid_idle, 1),
            ):
                rc, rec = _run_extracted_snapshot(path, top_stdout=payload, top_rc=top_rc)
                self.assertEqual(rc, 1, f"{name}/{label}")
                self.assertFalse(rec["clean"], f"{name}/{label}")
                self.assertEqual(
                    rec["dirty_reason"], "foreign_cpu_unavailable", f"{name}/{label}"
                )
                self.assertIsNone(rec["max_foreign_cpu_pct"], f"{name}/{label}")

    def test_empty_and_garbage_top_output_mark_unavailable(self) -> None:
        for name, path in RUNNERS:
            for payload in ("", "not top output at all\nrandom garbage\n"):
                rc, rec = _run_extracted_snapshot(path, top_stdout=payload, top_rc=0)
                self.assertEqual(rc, 1, f"{name}: {payload!r}")
                self.assertFalse(rec["clean"], name)
                self.assertEqual(rec["dirty_reason"], "foreign_cpu_unavailable", name)
                self.assertIsNone(rec["max_foreign_cpu_pct"], name)

    def test_headers_without_rows_and_single_section_mark_unavailable(self) -> None:
        two_headers_no_rows = TOP_HEADER + "\n" + TOP_HEADER + "\n"
        single_section = TOP_HEADER + GOOD_IDLE_ROW
        for name, path in RUNNERS:
            for label, payload in (
                ("two_headers_no_rows", two_headers_no_rows),
                ("single_section", single_section),
            ):
                rc, rec = _run_extracted_snapshot(path, top_stdout=payload, top_rc=0)
                self.assertEqual(rc, 1, f"{name}/{label}")
                self.assertFalse(rec["clean"], f"{name}/{label}")
                self.assertEqual(
                    rec["dirty_reason"], "foreign_cpu_unavailable", f"{name}/{label}"
                )
                self.assertIsNone(rec["max_foreign_cpu_pct"], f"{name}/{label}")

    def test_good_row_plus_bad_row_parse_errors_each_mark_unavailable(self) -> None:
        # Include a valid row alongside each bad row so parsed_rows > 0 and each
        # parse_error branch (ValueError, non-finite, <12 columns) is individually killed.
        cases = (
            (
                "comma_decimal",
                "  99998 user      20   0  100000   4000   2000 S  12,3   0.1   0:00.10 comma_cpu\n",
            ),
            (
                "nan_cpu",
                "  99998 user      20   0  100000   4000   2000 S   nan   0.1   0:00.10 nan_cpu\n",
            ),
            (
                "short_row",
                "  99998 user 20 0 100000\n",
            ),
        )
        for name, path in RUNNERS:
            for label, bad_row in cases:
                payload = (
                    TOP_HEADER
                    + GOOD_IDLE_ROW
                    + "\n"
                    + TOP_HEADER
                    + GOOD_IDLE_ROW
                    + bad_row
                )
                rc, rec = _run_extracted_snapshot(path, top_stdout=payload, top_rc=0)
                self.assertEqual(rc, 1, f"{name}/{label}")
                self.assertFalse(rec["clean"], f"{name}/{label}")
                self.assertEqual(
                    rec["dirty_reason"], "foreign_cpu_unavailable", f"{name}/{label}"
                )
                self.assertIsNone(rec["max_foreign_cpu_pct"], f"{name}/{label}")

    def test_low_disk_reason_with_cpu_available_and_unavailable(self) -> None:
        valid_idle = TOP_HEADER + GOOD_IDLE_ROW + "\n" + TOP_HEADER + GOOD_IDLE_ROW
        for name, path in RUNNERS:
            # Low disk with CPU available.
            rc1, rec1 = _run_extracted_snapshot(
                path, top_stdout=valid_idle, top_rc=0, free_gib=10
            )
            self.assertEqual(rc1, 1, name)
            self.assertFalse(rec1["clean"], name)
            self.assertEqual(rec1["dirty_reason"], "free_gib=10<20", name)
            self.assertAlmostEqual(rec1["max_foreign_cpu_pct"], 1.5, places=3)

            # Low disk with CPU unavailable.
            rc2, rec2 = _run_extracted_snapshot(
                path, top_stdout="", top_rc=127, free_gib=10
            )
            self.assertEqual(rc2, 1, name)
            self.assertFalse(rec2["clean"], name)
            self.assertEqual(rec2["dirty_reason"], "free_gib=10<20", name)
            self.assertIsNone(rec2["max_foreign_cpu_pct"], name)

    def test_busy_foreign_process_marks_dirty_with_existing_reason(self) -> None:
        busy = (
            TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 R   1.0   0.1   0:00.10 stress\n\n"
            + TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 R  82.5   0.1   0:01.00 stress\n"
        )
        for name, path in RUNNERS:
            rc, rec = _run_extracted_snapshot(path, top_stdout=busy, top_rc=0)
            self.assertEqual(rc, 1, name)
            self.assertFalse(rec["clean"], name)
            self.assertEqual(rec["dirty_reason"], "foreign_cpu=82.5%(stress)", name)
            self.assertAlmostEqual(rec["max_foreign_cpu_pct"], 82.5, places=3)

    def test_idle_two_section_and_ignored_pids_are_clean(self) -> None:
        idle = (
            TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 S  95.0   0.1   0:01.00 boot_spike\n\n"
            + TOP_HEADER
            + GOOD_IDLE_ROW
        )
        ignored_busy = (
            TOP_HEADER
            + "  88888 user      20   0  100000   4000   2000 R  10.0   0.1   0:00.10 expanse-kv\n\n"
            + TOP_HEADER
            + "  88888 user      20   0  100000   4000   2000 R  99.0   0.1   0:02.00 expanse-kv\n"
        )
        for name, path in RUNNERS:
            rc1, rec1 = _run_extracted_snapshot(path, top_stdout=idle, top_rc=0)
            self.assertEqual(rc1, 0, name)
            self.assertTrue(rec1["clean"], name)
            self.assertIsNone(rec1["dirty_reason"], name)
            self.assertAlmostEqual(rec1["max_foreign_cpu_pct"], 1.5, places=3)

            rc2, rec2 = _run_extracted_snapshot(
                path, top_stdout=ignored_busy, top_rc=0, ignore_pids="88888"
            )
            self.assertEqual(rc2, 0, name)
            self.assertTrue(rec2["clean"], name)
            self.assertIsNone(rec2["dirty_reason"], name)
            self.assertAlmostEqual(rec2["max_foreign_cpu_pct"], 0.0, places=3)

    def test_meta_builders_handle_null_and_numeric_max_foreign_cpu_pct(self) -> None:
        bench_py = _extract_meta_builder_py(RUNNERS[0][1], "campaign_meta.json")
        diag_py = _extract_meta_builder_py(RUNNERS[1][1], "diag_meta.json")
        snaps = [
            {
                "label": "s1",
                "loadavg_1m": 0.5,
                "free_gib": 50,
                "max_foreign_cpu_pct": None,
                "clean": False,
                "dirty_reason": "foreign_cpu_unavailable",
            },
            {
                "label": "s2",
                "loadavg_1m": 0.7,
                "free_gib": 49,
                "max_foreign_cpu_pct": 12.5,
                "clean": True,
                "dirty_reason": None,
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            snap_path = os.path.join(tmp, "snaps.jsonl")
            with open(snap_path, "w", encoding="utf-8") as f:
                for rec in snaps:
                    f.write(json.dumps(rec) + "\n")

            bench_out = os.path.join(tmp, "campaign_meta.json")
            bench_args = [
                bench_out,
                snap_path,
                "EPYC",
                "16",
                "Linux 6.1",
                "gp3",
                "c",
                "m",
                "a",
                "b",
                "c2",
                "sc",
                "sm",
                "sa",
                "sb",
                "sc2",
                "4",
                "5",
                "50000",
                "4194304",
                "7500000",
                "3500000",
                "30000000",
                "900000",
                "0-7",
                "8-15",
                "0",
                "2",
            ]
            p1 = subprocess.run(
                [sys.executable, "-c", bench_py, *bench_args],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p1.returncode, 0, p1.stderr)
            with open(bench_out, encoding="utf-8") as f:
                m1 = json.load(f)
            self.assertAlmostEqual(
                m1["host_snapshots_summary"]["max_foreign_cpu_pct"], 12.5, places=3
            )
            self.assertEqual(m1["host_snapshots_summary"]["dirty_count"], 1)

            diag_out = os.path.join(tmp, "diag_meta.json")
            diag_args = [
                diag_out,
                snap_path,
                "EPYC",
                "16",
                "Linux 6.1",
                "0-7",
                "8-15",
                "8",
                "50000",
                "4194304",
                "2",
                "6000000",
                "750000",
                "900000",
                "c",
                "p",
                "p105",
                "pc",
                "p105c",
                "sc",
                "sp",
                "sp105",
                "spc",
                "sp105c",
            ]
            p2 = subprocess.run(
                [sys.executable, "-c", diag_py, *diag_args],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p2.returncode, 0, p2.stderr)
            with open(diag_out, encoding="utf-8") as f:
                m2 = json.load(f)
            self.assertAlmostEqual(
                m2["host_snapshots_summary"]["max_foreign_cpu_pct"], 12.5, places=3
            )
            self.assertEqual(m2["host_snapshots_summary"]["dirty_count"], 1)

    def test_missing_top_preflight_aborts_unrun_before_build_in_both_runners(self) -> None:
        # Requires running inside a git checkout (runners verify pinned commit SHAs via git).
        git_check = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=SCRIPTS_DIR,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(
            git_check.returncode,
            0,
            "missing-top preflight test requires a git checkout with pinned commit metadata",
        )
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            os.makedirs(bin_dir, exist_ok=True)
            for tool in ("bash", "git", "python3", "mkdir", "dirname", "rm", "cat", "awk"):
                real = shutil.which(tool)
                if real is not None:
                    os.symlink(real, os.path.join(bin_dir, tool))
            for stub in ("perf", "strace"):
                _write_exec(os.path.join(bin_dir, stub), "#!/usr/bin/env bash\nexit 0\n")

            env = os.environ.copy()
            env["PATH"] = bin_dir

            for name, path in RUNNERS:
                out_prefix = os.path.join(tmp, f"out_{name}")
                proc = subprocess.run(
                    [
                        os.path.join(bin_dir, "bash"),
                        path,
                        "--allow-dirty",
                        "--out-prefix",
                        out_prefix,
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertNotEqual(proc.returncode, 0, name)
                out_json = f"{out_prefix}.json"
                self.assertTrue(os.path.isfile(out_json), f"{name}: missing UNRUN JSON")
                with open(out_json, encoding="utf-8") as f:
                    saved = json.load(f)
                self.assertEqual(saved["status"], "UNRUN", name)
                self.assertIn("top", saved.get("abort_reason", ""), name)


if __name__ == "__main__":
    unittest.main()
