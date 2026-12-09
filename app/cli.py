from pathlib import Path
import logging
import signal
import sys

from app.access import cli_actor, from_environment
from app.cli_args import parser
from app.errors import BusinessError, PayloadTooLarge
from app.http_api import create_server
from app.jsoncodec import MAX_BODY, dump, load, object_value
from app.service import CatalogService
from app.shift_bench import run_benchmark as run_shift_benchmark
from app.shift_demo import run_demo as run_shift_demo
from app.shift_readback import ShiftReadbackService


def input_file(path):
    if path == "-":
        raw = sys.stdin.buffer.read(MAX_BODY + 1)
    else:
        with Path(path).open("rb") as handle:
            raw = handle.read(MAX_BODY + 1)
    if len(raw) > MAX_BODY:
        raise PayloadTooLarge("JSON input exceeds 1 MiB")
    return object_value(load(raw))


def stop_server(_signum, _frame):
    raise KeyboardInterrupt


def command_handler(args, service, actor):
    command = args.command
    if command == "serve":
        tokens = from_environment()
        if args.seed:
            service.seed()
        previous_handler = signal.signal(signal.SIGTERM, stop_server)
        with create_server((args.host, args.port), service, tokens) as server:
            print(dump({"status": "listening", "port": server.server_port}), flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                return None
            finally:
                signal.signal(signal.SIGTERM, previous_handler)
    if command in {"seed", "profile", "demo", "status"}:
        return getattr(service, command)()
    if command == "releases":
        return service.info(actor)
    if command == "deltas":
        return service.deltas(actor, args.after, args.ceiling, args.limit)
    if command == "audit":
        return {"events": service.events(actor, args.after)}
    if command == "measurements":
        return service.measurements(actor, args.generation)
    if command == "shift-bench":
        return run_shift_benchmark(
            db_path=args.bench_db, candidates=args.candidates, searches=args.searches,
            depots=args.depots, roll_pool=args.roll_pool, unique_rolls=args.unique_rolls,
            verify_sample=args.verify, rich_sample=args.rich_sample,
            cleanup_db=args.cleanup_db)
    shifts = ShiftReadbackService(args.db)
    if command == "shift-versions":
        return shifts.versions(actor)
    if command == "shift-shifts":
        return shifts.list_shifts(actor)
    if command == "shift-demo":
        return run_shift_demo(None, actor)
    body = input_file(args.input)
    if command == "shift-handover":
        return shifts.handover(actor, body)
    if command == "shift-record":
        return shifts.record(actor, body, args.key)
    if command == "shift-readback":
        return shifts.readback(actor, body.get("shift_id"), body.get("depot"))
    if command == "shift-seal":
        return shifts.seal(actor, body)
    if command == "shift-rollback":
        return shifts.rollback(actor, body)
    if command == "shift-verify":
        return shifts.verify_units(actor, body)
    if command == "search":
        return service.search(actor, body, args.observe)
    if command == "preview":
        return service.preview(actor, body)
    if command == "feedback":
        return service.add_feedback(actor, body)
    return service.edit(actor, command, body, args.key)


def main(argv=None):
    args = parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    try:
        actor = cli_actor(args.actor, args.role)
        service = CatalogService(args.db)
        result = command_handler(args, service, actor)
        if result is not None:
            print(dump(result))
    except BusinessError as error:
        print(dump(error.body()), file=sys.stderr)
        return 2
    except (ValueError, OSError) as error:
        print(dump({"error": "configuration", "message": str(error)}), file=sys.stderr)
        return 2
    return 0
