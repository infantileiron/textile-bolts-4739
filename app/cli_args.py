import argparse
import os

from app.domain.contracts import PROFILE


def parser():
    root = argparse.ArgumentParser(prog="python3 -m app", description=PROFILE["summary"])
    root.add_argument("--db", default=os.environ.get("CATALOG_DB", "data/catalog.sqlite3"),
                      help="SQLite state file")
    root.add_argument("--actor", default="local-operator")
    root.add_argument("--role", choices=("editor", "publisher", "viewer"), default="publisher")
    commands = root.add_subparsers(dest="command", required=True)
    for name, help_text in {
        "seed": "Load the local sample data", "profile": "Print fields and operation names",
        "demo": "Run the sample catalog and query cases", "status": "Check database and active generation",
        "releases": "Inspect release and policy history",
    }.items():
        commands.add_parser(name, help=help_text)
    search = commands.add_parser("search", help="Run a query from JSON")
    search.add_argument("input")
    search.add_argument("--observe", action="store_true")
    preview = commands.add_parser("preview", help="Preview a staged policy on a draft snapshot")
    preview.add_argument("input")
    for name in ("ingest", "stage", "publish", "rollback", "operate"):
        edit = commands.add_parser(name, help="Apply a versioned JSON change")
        edit.add_argument("input")
        edit.add_argument("--key", required=True, help="Retry key, unique per actor")
    responses = commands.add_parser("feedback", help="Record feedback on a visible result")
    responses.add_argument("input")
    metrics = commands.add_parser("measurements", help="Read indicators for a released version")
    metrics.add_argument("generation", type=int)
    changes = commands.add_parser("deltas", help="Page through staged change metadata")
    changes.add_argument("--after", type=int, default=0)
    changes.add_argument("--ceiling", type=int)
    changes.add_argument("--limit", type=int, default=25)
    events = commands.add_parser("audit", help="Read the mutation trail")
    events.add_argument("--after", type=int, default=0)
    serve = commands.add_parser("serve", help="Start the standard-library HTTP service")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", default=8000, type=int)
    serve.add_argument("--seed", action="store_true")
    # --- Shift readback subsystem (班次底衬候选回读) ---
    handover = commands.add_parser("shift-handover",
                                   help="Register a shift and write its attribution basis")
    handover.add_argument("input", help="Handover JSON file (or - for stdin)")
    record = commands.add_parser("shift-record",
                                 help="Record metre/mm candidate events or late re-measures")
    record.add_argument("input", help="Event JSON file (or - for stdin)")
    record.add_argument("--key", help="Idempotency key, unique per actor")
    readback = commands.add_parser("shift-readback",
                                   help="Read one shift+warehouse ordered candidates and total")
    readback.add_argument("input", help='{"shift_id": "...", "depot": "..."} (depot optional)')
    seal = commands.add_parser("shift-seal", help="Seal a shift and freeze its readback")
    seal.add_argument("input", help='{"shift_id": "...", "note": "..."}')
    seal.add_argument("--key", help="Idempotency key, unique per actor")
    rollback_shift = commands.add_parser("shift-rollback",
                                         help="Roll open-shift state back to a shift version")
    rollback_shift.add_argument("input", help='{"target_version": 1}')
    rollback_shift.add_argument("--key", help="Idempotency key, unique per actor")
    verify = commands.add_parser("shift-verify",
                                 help="Cross-check metre vs millimetre batches for order/total parity")
    verify.add_argument("input", help="Unit-comparison JSON file")
    commands.add_parser("shift-versions", help="List shift data versions")
    commands.add_parser("shift-shifts", help="List registered shifts and their basis")
    commands.add_parser("shift-demo", help="Seed and run the shift readback scenario")
    bench = commands.add_parser("shift-bench", help="Run the 3M-candidate / 120k-search scale benchmark")
    bench.add_argument("--bench-db", dest="bench_db",
                       default=os.environ.get("SHIFT_BENCH_DB", "/tmp/shift-readback-bench.sqlite3"))
    bench.add_argument("--candidates", type=int, default=3_000_000)
    bench.add_argument("--searches", type=int, default=120_000)
    bench.add_argument("--depots", type=int, default=100)
    bench.add_argument("--roll-pool", type=int, default=60_000)
    bench.add_argument("--unique-rolls", action="store_true")
    bench.add_argument("--verify", type=int, default=200)
    bench.add_argument("--rich-sample", type=int, default=2000)
    bench.add_argument("--cleanup-db", action="store_true")
    return root
