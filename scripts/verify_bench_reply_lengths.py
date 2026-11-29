#!/usr/bin/env python3
"""Verify raw comparative benchmark reply-length sums across arms per block.

The `"checksum"` field emitted by `fair_comparative_bench` is the wrapping sum
of parsed RESP reply payload byte lengths (`reply_length_sum`). It proves
identical reply counts and payload byte lengths across arms executing the same
workload block at equal `--seed-offset`; it does NOT prove identical payload
contents.

Verification rules:
1. Run on raw `<workdir>/<arm>/block_<b>/<cid>.json` files before aggregation.
2. Compare per block `b` (equal `--seed-offset`) across arms. Different blocks
   use different `--seed-offset` values and legitimately produce different
   GET/SET mixes and therefore different reply-length sums on mixed workloads.
3. Reject missing or zero `reply_length_sum` on any raw point-workload file.
4. For Zipf workloads (`rw95_zipf`), compare only between arms that share the
   same `(driver_mode, shards)` tuple (`direct` for 1 port, `routed` for >1
   ports), because routed multi-port mode uses per-group RNG seeds that differ
   from single-port direct mode. Record cross-driver differences explicitly as
   `not_comparable` rather than failing or silently skipping.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Iterable


def _driver_key(raw: dict[str, Any]) -> tuple[str, int]:
    shards = int(raw.get("shards", 1))
    mode = "routed" if shards > 1 else "direct"
    return (mode, shards)


def _is_zipf_cell(cid: str, raw: dict[str, Any]) -> bool:
    workload = str(raw.get("workload", ""))
    return "zipf" in cid.lower() or "zipf" in workload.lower()


def verify_raw_dir(
    workdir: str,
    arms: Iterable[str],
    cells: Iterable[str],
    blocks: int,
) -> dict[str, Any]:
    """Verify raw per-block reply-length sums across arms in `workdir`."""
    arms_list = list(arms)
    mismatches: list[str] = []
    not_comparable: list[str] = []
    per_cell: dict[str, Any] = {}

    for cid in cells:
        if cid == "prefix_scan":
            continue
        cell_blocks: dict[str, dict[str, Any]] = {}
        cell_failed = False
        cell_not_comparable = False

        for b in range(blocks):
            block_entries: dict[str, dict[str, Any]] = {}
            is_zipf = False

            for arm in arms_list:
                raw_path = os.path.join(workdir, arm, f"block_{b}", f"{cid}.json")
                if not os.path.exists(raw_path):
                    continue
                with open(raw_path, "r", encoding="utf-8") as f:
                    d = json.load(f)
                if _is_zipf_cell(cid, d):
                    is_zipf = True
                rls = d.get("checksum")
                driver_mode, shards = _driver_key(d)
                block_entries[arm] = {
                    "reply_length_sum": rls,
                    "driver": driver_mode,
                    "shards": shards,
                }
                if rls is None or not isinstance(rls, int) or rls == 0:
                    msg = (
                        f"{cid} block_{b}/{arm}: missing or zero "
                        f"reply_length_sum ({rls!r})"
                    )
                    mismatches.append(msg)
                    cell_failed = True

            if not block_entries:
                continue
            cell_blocks[str(b)] = block_entries

            valid = {
                arm: info
                for arm, info in block_entries.items()
                if isinstance(info["reply_length_sum"], int)
                and info["reply_length_sum"] != 0
            }
            if len(valid) < 2:
                continue

            if is_zipf:
                groups: dict[tuple[str, int], dict[str, int]] = {}
                for arm, info in valid.items():
                    key = (info["driver"], info["shards"])
                    groups.setdefault(key, {})[arm] = info["reply_length_sum"]

                if len(groups) > 1:
                    cell_not_comparable = True
                    desc = ", ".join(
                        f"{'/'.join(sorted(g_arms))} ({mode}/{shards}-port)"
                        for (mode, shards), g_arms in sorted(groups.items())
                    )
                    not_comparable.append(
                        f"{cid} block_{b}: reply_length_sum not comparable across "
                        f"different Zipf driver/port configs: {desc}"
                    )

                for (mode, shards), g_arms in sorted(groups.items()):
                    if len(set(g_arms.values())) > 1:
                        cell_failed = True
                        mismatches.append(
                            f"{cid} block_{b} ({mode}/{shards}-port): "
                            f"cross-arm reply_length_sum mismatch {g_arms}"
                        )
            else:
                vals = {arm: info["reply_length_sum"] for arm, info in valid.items()}
                if len(set(vals.values())) > 1:
                    cell_failed = True
                    mismatches.append(
                        f"{cid} block_{b}: cross-arm reply_length_sum mismatch {vals}"
                    )

        if cell_failed:
            cell_status = "FAIL"
        elif cell_not_comparable:
            cell_status = "NOT_COMPARABLE"
        else:
            cell_status = "PASS"

        per_cell[cid] = {
            "status": cell_status,
            "blocks": cell_blocks,
        }

    return {
        "metric": "reply_length_sum",
        "scope": "proves reply counts and payload byte lengths only, not payload contents",
        "status": "FAIL" if mismatches else "PASS",
        "mismatches": mismatches,
        "not_comparable": not_comparable,
        "per_cell": per_cell,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify raw comparative benchmark reply-length sums per block."
    )
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--arms", default="expanse,valkey,dragonfly")
    parser.add_argument(
        "--cells",
        default="read100_c32_p64,read100_c128_p64,rw95_c32_p16,rw95_zipf_c32_p16,rw50_c32_p16,rw95_256b_c32_p16",
    )
    parser.add_argument("--blocks", type=int, required=True)
    args = parser.parse_args(argv)

    arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    cells = [c.strip() for c in args.cells.split(",") if c.strip()]
    result = verify_raw_dir(args.workdir, arms, cells, args.blocks)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
