#!/usr/bin/env python3
"""Tests for snapshot_host() and missing-top preflight in both campaign runners.

Extracts the real snapshot_host() function directly from
scripts/bench_aof_ablation.sh and scripts/diag_pr105_residual.sh and executes it
under bash with stubbed top/awk/check_free_gib so every test runs identically
on macOS and Linux CI without skipping.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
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

        # Stub top that checks LC_ALL=C and emits the fixture payload with top_rc.
        _write_exec(
            os.path.join(bin_dir, "top"),
            "#!/usr/bin/env bash\n"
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
    def test_top_rc_127_marks_foreign_cpu_unavailable(self) -> None:
        for name, path in RUNNERS:
            rc, rec = _run_extracted_snapshot(path, top_stdout="", top_rc=127)
            self.assertEqual(rc, 1, name)
            self.assertFalse(rec["clean"], name)
            self.assertEqual(rec["dirty_reason"], "foreign_cpu_unavailable", name)
            self.assertIsNone(rec["max_foreign_cpu_pct"], name)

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
        single_section = (
            TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 S   1.5   0.1   0:00.10 idleproc\n"
        )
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

    def test_unparsable_cpu_column_marks_unavailable(self) -> None:
        comma_decimal = (
            TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 S   1.0   0.1   0:00.10 idleproc\n\n"
            + TOP_HEADER
            + "  99999 user      20   0  100000   4000   2000 S  12,3   0.1   0:00.10 comma_cpu\n"
        )
        for name, path in RUNNERS:
            rc, rec = _run_extracted_snapshot(path, top_stdout=comma_decimal, top_rc=0)
            self.assertEqual(rc, 1, name)
            self.assertFalse(rec["clean"], name)
            self.assertEqual(rec["dirty_reason"], "foreign_cpu_unavailable", name)
            self.assertIsNone(rec["max_foreign_cpu_pct"], name)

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
            + "  99999 user      20   0  100000   4000   2000 S   1.5   0.1   0:00.10 idleproc\n"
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

    def test_missing_top_preflight_aborts_unrun_before_build_in_both_runners(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, "bin")
            os.makedirs(bin_dir, exist_ok=True)
            # Symlink minimal tools required up to the preflight check, omitting top.
            for tool in ("bash", "git", "python3", "mkdir", "dirname", "rm", "cat", "awk"):
                real = shutil.which(tool)
                if real is not None:
                    os.symlink(real, os.path.join(bin_dir, tool))
            # Provide stub perf and strace so diag_pr105_residual.sh reaches the top check.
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
