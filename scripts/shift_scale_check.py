#!/usr/bin/env python3
"""Acceptance scale check for the shift readback subsystem.

Generates 3,000,000 candidate rows across 120,000 shift+warehouse readback
keys and times the readback loop; asserts the task's gates:

* 120,000 searches (readbacks) <= 1.5 s
* peak process RSS <= 160 MiB
* sampled orders/totals match independent SQLite ordering

Usage:
    python3 scripts/shift_scale_check.py [--candidates 3000000] [--searches 120000]
                                         [--db /tmp/shift-readback-bench.sqlite3]

Exit code 0 means every gate passed.  The implementation itself is stdlib-only;
this script only drives ``app.shift_bench``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.jsoncodec import dump  # noqa: E402
from app.shift_bench import PEAK_RSS_LIMIT_MIB, READBACK_LIMIT_SECONDS, run_benchmark  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="/tmp/shift-readback-bench.sqlite3")
    parser.add_argument("--candidates", type=int, default=3_000_000)
    parser.add_argument("--searches", type=int, default=120_000)
    parser.add_argument("--depots", type=int, default=100)
    parser.add_argument("--unique-rolls", action="store_true",
                        help="Use 3M distinct roll ids (adversarial memory case)")
    parser.add_argument("--rich-sample", type=int, default=2000)
    args = parser.parse_args(argv)
    report = run_benchmark(
        db_path=args.db, candidates=args.candidates, searches=args.searches,
        depots=args.depots, unique_rolls=args.unique_rolls,
        rich_sample=args.rich_sample)
    print(dump(report), flush=True)
    gates = {
        "readback <= %.1fs" % READBACK_LIMIT_SECONDS: report["pass_time"],
        "peak RSS <= %.0f MiB" % PEAK_RSS_LIMIT_MIB: report["pass_memory"],
        "sampled verification": report["pass_verify"],
    }
    for name, ok in gates.items():
        print(f"[{'PASS' if ok else 'FAIL'}] {name}", file=sys.stderr)
    return 0 if report["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
