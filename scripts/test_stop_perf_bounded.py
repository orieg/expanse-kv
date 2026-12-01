#!/usr/bin/env python3
"""Tests for stop_perf_bounded() extracted directly from scripts/diag_pr105_residual.sh.

Exercises the real bash function (never a copy) on Linux and macOS without
leaving child processes behind. Uses optional PERF_STOP_INT_TICKS /
PERF_STOP_TERM_TICKS overrides (defaults remain 100 ticks = 10 s and
20 ticks = 2 s in production).
"""

from __future__ import annotations

import os
import signal
import stat
import subprocess
import sys
import tempfile
import unittest

SCRIPTS_DIR = os.path.dirname(os.path.abspath(__file__))
DIAG_SCRIPT = os.path.join(SCRIPTS_DIR, "diag_pr105_residual.sh")

CHILD_SCRIPT = r"""
import os, signal, sys, time

mode, ready_path, perf_data, marker_path = sys.argv[1:5]

def on_int(_signum, _frame):
    if mode == "int_ok":
        with open(perf_data, "wb") as f:
            f.write(b"perf-sample-bytes\n")
        os._exit(0)
    elif mode == "int_empty":
        with open(perf_data, "wb") as f:
            pass
        os._exit(0)
    elif mode == "int_missing":
        os._exit(0)
    # ignore_int_term_ok and ignore_both ignore SIGINT.

def on_term(_signum, _frame):
    if mode == "ignore_int_term_ok":
        with open(marker_path, "w", encoding="utf-8") as f:
            f.write("GOT_SIGTERM\n")
        os._exit(0)
    # ignore_both ignores SIGTERM as well.

signal.signal(signal.SIGINT, on_int)
signal.signal(signal.SIGTERM, on_term)

with open(ready_path, "w", encoding="utf-8") as f:
    f.write("READY\n")

while True:
    time.sleep(1)
"""


def _extract_stop_perf_bounded(script_path: str) -> str:
    with open(script_path, encoding="utf-8") as f:
        lines = f.readlines()
    start = None
    end = None
    for idx, line in enumerate(lines):
        if start is None:
            if line.startswith("stop_perf_bounded() {"):
                start = idx
        elif line == "}\n" or line.strip() == "}":
            end = idx
            break
    if start is None or end is None:
        raise AssertionError(f"could not extract stop_perf_bounded() from {script_path}")
    return "".join(lines[start : end + 1])


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _run_stop_perf_case(
    mode: str,
    label: str = "parent/evict_p1_everysec",
    script_path: str = DIAG_SCRIPT,
) -> tuple[int, str, bool, bool, str]:
    """Run extracted stop_perf_bounded() against a signal-controlled Python child.

    Returns (rc, abort_reason, child_still_alive, got_sigterm_marker, perf_data_path).
    Always cleans up any surviving child process in a finally block.
    """
    fn_src = _extract_stop_perf_bounded(script_path)
    with tempfile.TemporaryDirectory() as tmp:
        child_py = os.path.join(tmp, "fake_perf.py")
        ready_path = os.path.join(tmp, "ready")
        perf_data = os.path.join(tmp, "sample.perf.data")
        marker_path = os.path.join(tmp, "term_marker")
        pid_file = os.path.join(tmp, "child.pid")
        reason_file = os.path.join(tmp, "abort_reason")
        wrapper = os.path.join(tmp, "run.sh")

        with open(child_py, "w", encoding="utf-8") as f:
            f.write(CHILD_SCRIPT)

        with open(wrapper, "w", encoding="utf-8") as f:
            f.write(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                "ABORT_REASON=\"\"\n"
                f'trap \'printf "%s" "$ABORT_REASON" > "{reason_file}"\' EXIT\n'
                f"{fn_src}\n"
                f'"{sys.executable}" "{child_py}" "{mode}" "{ready_path}" "{perf_data}" "{marker_path}" &\n'
                "child_pid=$!\n"
                f'printf "%s" "$child_pid" > "{pid_file}"\n'
                f'for _ in $(seq 1 100); do [[ -f "{ready_path}" ]] && break; sleep 0.02; done\n'
                f'stop_perf_bounded "$child_pid" "{label}" "{perf_data}"\n'
            )
        os.chmod(wrapper, os.stat(wrapper).st_mode | stat.S_IXUSR)

        env = os.environ.copy()
        env["PERF_STOP_INT_TICKS"] = "3"
        env["PERF_STOP_TERM_TICKS"] = "3"

        child_pid: int | None = None
        try:
            proc = subprocess.run(
                ["bash", wrapper],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            if os.path.isfile(pid_file):
                with open(pid_file, encoding="utf-8") as f:
                    raw_pid = f.read().strip()
                if raw_pid.isdigit():
                    child_pid = int(raw_pid)
            alive = _pid_alive(child_pid) if child_pid is not None else False
            reason = ""
            if os.path.isfile(reason_file):
                with open(reason_file, encoding="utf-8") as f:
                    reason = f.read()
            got_term = os.path.isfile(marker_path)
            return proc.returncode, reason, alive, got_term, perf_data
        finally:
            # Always read pid_file inside finally so even on TimeoutExpired
            # (e.g. under a no-KILL mutant) the child process is killed.
            if child_pid is None and os.path.isfile(pid_file):
                try:
                    with open(pid_file, encoding="utf-8") as f:
                        raw_pid = f.read().strip()
                    if raw_pid.isdigit():
                        child_pid = int(raw_pid)
                except OSError:
                    pass
            if child_pid is not None and _pid_alive(child_pid):
                try:
                    os.kill(child_pid, signal.SIGKILL)
                except OSError:
                    pass


class StopPerfBoundedTests(unittest.TestCase):
    def test_a_perf_exits_on_sigint_with_nonempty_data_succeeds(self) -> None:
        rc, reason, alive, _got_term, _perf_data = _run_stop_perf_case("int_ok")
        self.assertEqual(rc, 0)
        self.assertEqual(reason, "")
        self.assertFalse(alive)

    def test_b_perf_ignores_sigint_exits_on_sigterm_fails_loud(self) -> None:
        # Kills no-TERM mutant (got_term must be True) and no-exit-1-after-hang mutant.
        label = "p105/evict_nopressure_p16_everysec"
        rc, reason, alive, got_term, _perf_data = _run_stop_perf_case(
            "ignore_int_term_ok", label=label
        )
        self.assertEqual(rc, 1)
        self.assertIn("hung after SIGINT", reason)
        self.assertIn(label, reason)
        self.assertTrue(got_term, "expected SIGTERM escalation before SIGKILL")
        self.assertFalse(alive)

    def test_c_perf_ignores_sigint_and_sigterm_escalates_to_sigkill(self) -> None:
        # Kills no-KILL mutant (child must not remain alive) and no-exit-1-after-hang mutant.
        label = "p105_null/evict_p1_everysec"
        rc, reason, alive, got_term, _perf_data = _run_stop_perf_case(
            "ignore_both", label=label
        )
        self.assertEqual(rc, 1)
        self.assertIn("hung after SIGINT", reason)
        self.assertIn(label, reason)
        self.assertFalse(got_term)
        self.assertFalse(alive, "child process survived SIGKILL escalation")

    def test_d_perf_exits_on_sigint_with_missing_or_empty_data_fails_loud(self) -> None:
        # Kills no-'-s'-check mutant for both missing and 0-byte perf.data files.
        for mode in ("int_missing", "int_empty"):
            rc, reason, alive, _got_term, perf_data = _run_stop_perf_case(mode)
            self.assertEqual(rc, 1, mode)
            self.assertIn(perf_data, reason, mode)
            self.assertFalse(alive, mode)

    def test_e_production_defaults_pinned_and_ambient_env_rejected(self) -> None:
        # Pin exact production defaults: 100 ticks (10 s) for INT, 20 ticks (2 s) for TERM.
        fn_src = _extract_stop_perf_bounded(DIAG_SCRIPT)
        self.assertIn('int_ticks="${PERF_STOP_INT_TICKS:-100}"', fn_src)
        self.assertIn('term_ticks="${PERF_STOP_TERM_TICKS:-20}"', fn_src)

        # Refuse ambient overrides when invoking diag_pr105_residual.sh (even with --dry-run).
        for var in ("PERF_STOP_INT_TICKS", "PERF_STOP_TERM_TICKS"):
            env = os.environ.copy()
            env[var] = "5"
            proc = subprocess.run(
                ["bash", DIAG_SCRIPT, "--dry-run"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 2, f"{var} should exit 2")
            self.assertIn(var, proc.stderr, f"{var} should be named in stderr")


if __name__ == "__main__":
    unittest.main()
