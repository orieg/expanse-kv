#!/usr/bin/env python3
"""Fail-loud user-space symbol pairing check for Campaign D (#117) perf diffs.

Verifies that a ``perf diff`` output file pairs at least one user-space symbol
(``[.]``) from the target server binary with both a Baseline percentage and a
signed Delta percentage (AGENTS.md §8.1).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

_PAIRED_ROW_RE = re.compile(
    r"^\s*(?P<baseline>\d+(?:\.\d+)?)%\s+"
    r"(?P<delta>[+-]\d+(?:\.\d+)?)%\s+"
    r"(?P<dso>\S+)\s+"
    r"(?P<kind>\[\.\])\s+"
    r"(?P<symbol>\S.*)$"
)


def count_paired_userspace_symbols(diff_text: str, binary_name: str) -> list[str]:
    """Return paired user-space symbols belonging to ``binary_name``."""
    if not binary_name or "/" in binary_name or any(ch.isspace() for ch in binary_name):
        raise ValueError(f"invalid binary_name: {binary_name!r}")
    paired: list[str] = []
    for raw_line in diff_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _PAIRED_ROW_RE.match(raw_line)
        if match and match.group("dso") == binary_name:
            paired.append(match.group("symbol").strip())
    return paired


def check_perf_diff_file(diff_path: str | Path, binary_name: str = "expanse-kv") -> list[str]:
    """Read ``diff_path`` and require >= 1 paired user-space symbol for ``binary_name``."""
    path = Path(diff_path)
    if not path.is_file():
        raise FileNotFoundError(f"perf diff file missing: {path}")
    text = path.read_text(encoding="utf-8", errors="replace")
    paired = count_paired_userspace_symbols(text, binary_name)
    if not paired:
        raise ValueError(
            f"perf diff paired 0 user-space symbols for binary {binary_name!r} in {path}"
        )
    return paired


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify that a perf diff pairs >= 1 user-space symbol for the server binary."
    )
    parser.add_argument("--diff-file", required=True, help="Path to perf diff text output")
    parser.add_argument(
        "--binary-name",
        default="expanse-kv",
        help="Expected Shared Object basename for the server binary (default: expanse-kv)",
    )
    args = parser.parse_args(argv)
    try:
        paired = check_perf_diff_file(args.diff_file, args.binary_name)
    except Exception as exc:
        sys.stderr.write(f"ERROR: {exc}\n")
        return 1
    print(f"paired_symbols={len(paired)} binary={args.binary_name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
