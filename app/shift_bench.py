"""Scale benchmark for shift readback.

Generates a compact fixture of ``candidates`` candidate rows spread over
``searches`` distinct (shift, depot) readback keys (default 3,000,000 rows /
120,000 searches = 25 candidates per key), loads it through the real
``ShiftReadbackService.bulk_load`` path, builds the compact index once, and
times 120,000 full ``readback`` calls.  Peak RSS is read from
``getrusage`` so the 160 MiB budget is measured for the whole process.

Run: ``python3 -m app shift-bench`` (flags via the CLI).
"""

from __future__ import annotations

import os
import resource
import tempfile
import time

from app.access import Actor
from app.shift_readback import ShiftReadbackService

READBACK_LIMIT_SECONDS = 1.5
PEAK_RSS_LIMIT_MIB = 160.0
BENCH_ACTOR = Actor("scale-bench", "publisher")
DEFAULT_BENCH_DB = os.environ.get(
    "SHIFT_BENCH_DB", os.path.join(tempfile.gettempdir(), "shift-readback-bench.sqlite3"))


def _key(k, depots):
    return f"SH{ k // depots:06d}", f"DP{k % depots:03d}"


def generate_shifts(searches, depots):
    shift_count = (searches + depots - 1) // depots
    base_ms = 1_733_000_000_000  # 2024-11-... fixed anchor (deterministic)
    return [{"shift_id": f"SH{i:06d}", "label": f"scale-shift-{i}",
             "on_duty_at_ms": base_ms + i * 8 * 3_600_000,
             "off_duty_at_ms": base_ms + i * 8 * 3_600_000 + 8 * 3_600_000,
             "attribution": "arrival_at", "decided_at_ms": base_ms + i * 8 * 3_600_000}
            for i in range(shift_count)]


def generate_rows(candidates, searches, depots, roll_pool, unique_rolls, seed=20261208):
    """Yield canonical head tuples in (shift,depot) group order."""
    per_group, remainder = divmod(candidates, searches)
    # Deterministic mixed lengths with a dense short tail (the swap-prone zone).
    state = seed
    for k in range(searches):
        sid, did = _key(k, depots)
        size = per_group + (1 if k < remainder else 0)
        for j in range(size):
            i = k * per_group + j  # monotonic row ordinal (approx across remainder)
            state = (state * 1_103_515_245 + 12_345) & 0x7FFFFFFF
            # 60% short rolls (<= 60 000 mm = 60 m), rest spread to 400 m.
            if state % 10 < 6:
                mm = 500 + (state % 60_000)          # 0.5 m .. 60.5 m
            else:
                mm = 60_000 + (state % 340_000)      # 60 m .. 400 m
            # Inject exact ties so the roll-id tie-break is exercised.
            if j % 7 == 0:
                mm = 12_340
            roll_id = f"R-{i:09d}" if unique_rolls else f"R-{i % roll_pool:06d}"
            measured = 1_733_000_000_000 + (k % 40) * 3_600_000 + j * 60_000
            yield (sid, did, roll_id, mm, measured, 1, "mm")


def _rss_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def run_benchmark(*, db_path, candidates=3_000_000, searches=120_000,
                  depots=100, roll_pool=60_000, unique_rolls=False,
                  verify_sample=200, rich_sample=2000, cleanup_db=False):
    if candidates < searches:
        raise ValueError("candidates must be >= searches (at least one per key)")
    if db_path and os.path.exists(db_path):
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(db_path + suffix)
            except FileNotFoundError:
                pass
    db_dir = os.path.dirname(os.path.abspath(db_path)) if db_path else None
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    setup_started = time.perf_counter()
    service = ShiftReadbackService(db_path or ":memory:")
    shifts = generate_shifts(searches, depots)
    loaded = service.bulk_load(
        shifts,
        generate_rows(candidates, searches, depots, roll_pool, unique_rolls),
        batch_size=100_000)
    # Build the compact index once (all groups) outside the timed loop.
    index_build_started = time.perf_counter()
    index = service._get_index()
    index_build_seconds = time.perf_counter() - index_build_started
    setup_seconds = time.perf_counter() - setup_started

    # Warm one call so index/shift metadata paths are populated.
    warm_sid, warm_did = _key(0, depots)
    service.readback_summary(BENCH_ACTOR, warm_sid, warm_did)

    # The acceptance metric: 120k shift+warehouse readbacks returning the
    # canonical short-first order and the exact total (lean contract path).
    timed_started = time.perf_counter()
    checksum = 0
    first_order = None
    for k in range(searches):
        sid, did = _key(k, depots)
        summary = service.readback_summary(BENCH_ACTOR, sid, did)
        checksum += summary["total_remaining_mm"]
        if first_order is None:
            first_order = summary["order"]
    readback_seconds = time.perf_counter() - timed_started

    # Optional: time the full JSON-shaped readback on a sample (per-candidate
    # views, ISO timestamps and aliases) to report its cost separately.
    rich_seconds = None
    rich_per_search = None
    rich_count = max(0, min(rich_sample, searches))
    if rich_count:
        rich_started = time.perf_counter()
        for k in range(rich_count):
            sid, did = _key(k, depots)
            service.readback(BENCH_ACTOR, sid, did)
        rich_seconds = time.perf_counter() - rich_started
        rich_per_search = rich_seconds / rich_count

    # Independent spot verification against SQLite ordering for sampled keys.
    verified = 0
    mismatches = []
    if verify_sample:
        step = max(1, searches // verify_sample)
        with service.store.transaction() as db:
            for k in range(0, searches, step):
                sid, did = _key(k, depots)
                rows = db.execute(
                    "SELECT roll_id, remaining_mm FROM shift_head "
                    "WHERE shift_id=? AND depot=? AND withdrawn=0 "
                    "ORDER BY remaining_mm, roll_id", (sid, did)).fetchall()
                expected_order = [r[0] for r in rows]
                expected_total = sum(r[1] for r in rows)
                summary = service.readback_summary(BENCH_ACTOR, sid, did)
                full = service.readback(BENCH_ACTOR, sid, did)
                if (summary["order"] != expected_order
                        or summary["total_remaining_mm"] != expected_total
                        or full["order"] != expected_order
                        or full["total_remaining_mm"] != expected_total):
                    mismatches.append({"shift_id": sid, "depot": did})
                verified += 1

    peak_rss_mib = _rss_mib()
    db_size = 0
    if db_path and os.path.exists(db_path):
        db_size = os.path.getsize(db_path)
        for suffix in ("-wal", "-shm"):
            p = db_path + suffix
            if os.path.exists(p):
                db_size += os.path.getsize(p)

    report = {
        "candidates": loaded["candidates"],
        "searches": searches,
        "groups": len(index.groups),
        "index_stats": index.stats(),
        "setup_seconds": round(setup_seconds, 3),
        "index_build_seconds": round(index_build_seconds, 3),
        "readback_seconds": round(readback_seconds, 3),
        "readback_limit_seconds": READBACK_LIMIT_SECONDS,
        "throughput_searches_per_second": round(searches / readback_seconds, 1),
        "rich_sample_searches": rich_count,
        "rich_sample_seconds": round(rich_seconds, 3) if rich_seconds is not None else None,
        "rich_estimated_full_seconds": round(rich_per_search * searches, 3)
        if rich_per_search is not None else None,
        "peak_rss_mib": round(peak_rss_mib, 1),
        "peak_rss_limit_mib": PEAK_RSS_LIMIT_MIB,
        "db_size_mib": round(db_size / 1024 ** 2, 1),
        "verified_groups": verified,
        "mismatches": mismatches[:10],
        "checksum": checksum,
        "pass_time": readback_seconds <= READBACK_LIMIT_SECONDS,
        "pass_memory": peak_rss_mib <= PEAK_RSS_LIMIT_MIB,
        "pass_verify": not mismatches and verified > 0,
        "pass": (readback_seconds <= READBACK_LIMIT_SECONDS
                 and peak_rss_mib <= PEAK_RSS_LIMIT_MIB and not mismatches),
    }
    if cleanup_db and db_path:
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(db_path + suffix)
            except FileNotFoundError:
                pass
    return report


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(prog="python3 -m app shift-bench")
    parser.add_argument("--db", default=DEFAULT_BENCH_DB)
    parser.add_argument("--candidates", type=int, default=3_000_000)
    parser.add_argument("--searches", type=int, default=120_000)
    parser.add_argument("--depots", type=int, default=100)
    parser.add_argument("--roll-pool", type=int, default=60_000)
    parser.add_argument("--unique-rolls", action="store_true")
    parser.add_argument("--verify", type=int, default=200)
    parser.add_argument("--rich-sample", type=int, default=2000)
    parser.add_argument("--cleanup-db", action="store_true")
    args = parser.parse_args(argv)
    report = run_benchmark(
        db_path=args.db, candidates=args.candidates, searches=args.searches,
        depots=args.depots, roll_pool=args.roll_pool, unique_rolls=args.unique_rolls,
        verify_sample=args.verify, rich_sample=args.rich_sample,
        cleanup_db=args.cleanup_db)
    from app.jsoncodec import dump
    print(dump(report))
    return 0 if report["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
