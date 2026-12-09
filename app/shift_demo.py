"""Scripted end-to-end demonstration of the shift readback contract.

Runs in a private temporary database so ``python3 -m app shift-demo`` is
repeatable.  Every acceptance clause is asserted and the report includes the
naive float pipeline's wrong order/total for contrast.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from app.access import Actor
from app.shift_readback import ShiftReadbackService
from app.shift_units import to_mm

PUBLISHER = Actor("demo-handover", "publisher")
VIEWER = Actor("demo-viewer", "viewer")

MORNING_START = "2026-12-08T07:50:00+08:00"
MORNING_END = "2026-12-08T16:30:00+08:00"

# Same six rolls, expressed two ways.  The metre view deliberately contains the
# float traps (1.005 truncates to 1004 mm under int(float*1000)).
METRE_EVENTS = [
    {"roll_id": "BT-201", "depot": "stage-west", "remaining_m": "12.34",
     "measured_at": "2026-12-08T08:05:00+08:00", "seq": 1},
    {"roll_id": "BT-202", "depot": "stage-west", "remaining_m": 1.005,
     "measured_at": "2026-12-08T08:06:00+08:00", "seq": 1},
    {"roll_id": "BT-203", "depot": "stage-west", "remaining_m": 0.012,
     "measured_at": "2026-12-08T08:07:00+08:00", "seq": 1},
    {"roll_id": "BT-204", "depot": "stage-west", "remaining_m": 0.012,
     "measured_at": "2026-12-08T08:07:30+08:00", "seq": 1},
    {"roll_id": "BT-205", "depot": "stage-west", "remaining_m": 15,
     "measured_at": "2026-12-08T08:08:00+08:00", "seq": 1},
    {"roll_id": "BT-206", "depot": "stage-west", "remaining_m": "9.999",
     "measured_at": "2026-12-08T08:09:00+08:00", "seq": 1},
]
MM_EVENTS = [
    {"roll_id": "BT-201", "depot": "stage-west", "remaining_mm": 12340,
     "measured_at": "2026-12-08T08:05:00+08:00", "seq": 1},
    {"roll_id": "BT-202", "depot": "stage-west", "remaining_mm": 1005,
     "measured_at": "2026-12-08T08:06:00+08:00", "seq": 1},
    {"roll_id": "BT-203", "depot": "stage-west", "remaining_mm": 12,
     "measured_at": "2026-12-08T08:07:00+08:00", "seq": 1},
    {"roll_id": "BT-204", "depot": "stage-west", "remaining_mm": 12,
     "measured_at": "2026-12-08T08:07:30+08:00", "seq": 1},
    {"roll_id": "BT-205", "depot": "stage-west", "remaining_mm": 15000,
     "measured_at": "2026-12-08T08:08:00+08:00", "seq": 1},
    {"roll_id": "BT-206", "depot": "stage-west", "remaining_mm": 9999,
     "measured_at": "2026-12-08T08:09:00+08:00", "seq": 1},
]
EXPECTED_ORDER = ["BT-203", "BT-204", "BT-202", "BT-206", "BT-201", "BT-205"]
EXPECTED_TOTAL_MM = 38368

# The crafted swap pair: naive truncation ties 1.005 m down to 1004 mm and
# keeps the input order, while exact ordering puts the true 1004 mm roll first.
SWAP_METRE = [
    {"roll_id": "SW-X", "depot": "garage-a", "remaining_m": 1.005,
     "measured_at": MORNING_START, "seq": 1},
    {"roll_id": "SW-Y", "depot": "garage-a", "remaining_m": 1.004,
     "measured_at": MORNING_START, "seq": 1},
]
SWAP_EXPECTED = ["SW-Y", "SW-X"]


def naive_float_view(events):
    """Reproduce the pre-fix pipeline: float multiply + int truncate + stable sort."""
    converted = []
    total = 0
    for event in events:
        if "remaining_m" in event:
            mm = int(float(event["remaining_m"]) * 1000)
        else:
            mm = int(event["remaining_mm"])
        total += mm
        converted.append((event["roll_id"], mm))
    ordered = [roll for roll, _ in sorted(converted, key=lambda pair: pair[1])]
    return {"order": ordered, "total_mm_truncated": total}


def run_demo(database=None, actor=None):
    checks = []

    def check(name, condition, detail=None):
        checks.append({"name": name, "pass": bool(condition), "detail": detail})

    tmp = None
    if database is None:
        tmp = tempfile.TemporaryDirectory(prefix="shift-demo-")
        database = str(Path(tmp.name) / "shift-demo.sqlite3")
    service = ShiftReadbackService(database)
    actor = actor or PUBLISHER

    # 1) Handover writes the attribution convention.
    handover = service.handover(actor, {
        "shift_id": "DEMO-AM", "label": "巡演早班",
        "on_duty_at": MORNING_START, "off_duty_at": MORNING_END,
        "attribution": "arrival_at",
        "note": "交班现场选定：迟到复尺按到班批次归批",
        "decided_at": "2026-12-08T07:55:00+08:00"})
    check("handover_records_basis",
          handover["attribution"] == "arrival_at"
          and handover["shift"]["basis_decided_by"] == actor.name
          and handover["decisions"][-1]["note"].startswith("交班现场"),
          {"basis": handover["attribution"], "decisions": len(handover["decisions"])})

    # 2) Metre feed and millimetre re-check of the same batch.
    service.record(actor, {"shift_id": "DEMO-AM", "events": METRE_EVENTS}, key="demo-metre")
    service.record(actor, {"shift_id": "DEMO-MM", "events": MM_EVENTS}, key="demo-mm")
    service.handover(actor, {"shift_id": "DEMO-MM", "on_duty_at": MORNING_START,
                              "off_duty_at": MORNING_END, "attribution": "arrival_at"})
    metre_rb = service.readback(VIEWER, "DEMO-AM", "stage-west")
    mm_rb = service.readback(VIEWER, "DEMO-MM", "stage-west")
    check("metre_order_short_first", metre_rb["order"] == EXPECTED_ORDER,
          {"order": metre_rb["order"]})
    check("metre_total_exact", metre_rb["total_remaining_mm"] == EXPECTED_TOTAL_MM,
          {"total_mm": metre_rb["total_remaining_mm"], "total_m": metre_rb["total_remaining_m"]})
    check("unit_crosscheck_order_identical", metre_rb["order"] == mm_rb["order"],
          {"metre": metre_rb["order"], "mm": mm_rb["order"]})
    check("unit_crosscheck_total_identical",
          metre_rb["total_remaining_mm"] == mm_rb["total_remaining_mm"] == EXPECTED_TOTAL_MM)

    verify = service.verify_units(VIEWER, {
        "shift_id": "DEMO-UNIT", "depot": "stage-west",
        "metre_events": METRE_EVENTS, "millimetre_events": MM_EVENTS})
    check("verify_units_reports_consistent", verify["unit_consistent"] is True,
          {"order_match": verify["order_match"], "total_match": verify["total_match"]})

    # 3) The old naive float pipeline really did swap and under-count.
    naive = naive_float_view(SWAP_METRE)
    swap_rb = service.readback(VIEWER, "DEMO-AM", "garage-a")
    # Load the swap pair under its own depot so it is visible in DEMO-AM.
    service.record(actor, {"shift_id": "DEMO-AM", "events": SWAP_METRE}, key="demo-swap")
    swap_rb = service.readback(VIEWER, "DEMO-AM", "garage-a")
    check("naive_float_pipeline_would_swap", naive["order"] != SWAP_EXPECTED
          and naive["order"] == ["SW-X", "SW-Y"], {"naive": naive})
    check("canonical_pipeline_keeps_correct_order", swap_rb["order"] == SWAP_EXPECTED,
          {"canonical": swap_rb["order"], "total_mm": swap_rb["total_remaining_mm"]})
    check("float_truncation_undercounts", naive["total_mm_truncated"] == 2008
          and swap_rb["total_remaining_mm"] == 2009,
          {"naive_total": naive["total_mm_truncated"], "canonical_total": 2009})

    # 4) Late re-measurement is accepted and moves the open readback.
    late = [{
        "roll_id": "BT-201", "depot": "stage-west", "remaining_mm": 11800,
        "measured_at": "2026-12-08T18:40:00+08:00",  # after shift end, late record
        "received_at": "2026-12-09T09:10:00+08:00", "seq": 2, "event_id": "late-bt201"}]
    late_result = service.record(actor, {"shift_id": "DEMO-AM", "events": late}, key="demo-late")
    after_late = service.readback(VIEWER, "DEMO-AM", "stage-west")
    check("late_remeasure_accepted", late_result["counts"]["accepted"] == 1)
    check("late_remeasure_updates_order_and_total",
          after_late["candidates"][0]["roll_id"] == "BT-203"
          and after_late["total_remaining_mm"] == EXPECTED_TOTAL_MM - 540,
          {"total_mm": after_late["total_remaining_mm"], "order": after_late["order"]})

    # 5) Remeasure-time attribution: a late record measured inside the duty
    #    window belongs to the shift even if it arrives after handover.
    service.handover(actor, {"shift_id": "DEMO-TIME", "label": "复尺归批班",
                             "on_duty_at": MORNING_START, "off_duty_at": MORNING_END,
                             "attribution": "remeasure_at"})
    time_events = [
        {"roll_id": "TM-1", "depot": "time-depot", "remaining_mm": 5000,
         "measured_at": "2026-12-08T15:00:00+08:00",
         "received_at": "2026-12-09T08:00:00+08:00", "seq": 1},  # in window, late
        {"roll_id": "TM-2", "depot": "time-depot", "remaining_mm": 900,
         "measured_at": "2026-12-08T19:00:00+08:00",  # outside window -> next batch
         "received_at": "2026-12-09T08:05:00+08:00", "seq": 1},
    ]
    service.record(actor, {"shift_id": "DEMO-TIME", "events": time_events}, key="demo-time")
    time_rb = service.readback(VIEWER, "DEMO-TIME", "time-depot")
    check("remeasure_basis_keeps_in_window_late_record",
          time_rb["order"] == ["TM-1"] and time_rb["total_remaining_mm"] == 5000,
          {"order": time_rb["order"], "total_mm": time_rb["total_remaining_mm"]})

    # 6) Seal freezes DEMO-AM; later backfill/version/rollback cannot move it.
    sealed_before = service.readback(VIEWER, "DEMO-AM", "stage-west")
    seal = service.seal(actor, {"shift_id": "DEMO-AM", "note": "交班封账"})
    sealed_rb = service.readback(VIEWER, "DEMO-AM", "stage-west")
    check("seal_returns_frozen_snapshot",
          sealed_rb["sealed"] is True and sealed_rb["seal_id"] == seal["seal_id"]
          and sealed_rb["order"] == sealed_before["order"]
          and sealed_rb["total_remaining_mm"] == sealed_before["total_remaining_mm"],
          {"seal_id": seal["seal_id"]})

    backfill = [{"roll_id": "BT-203", "depot": "stage-west", "remaining_mm": 1,
                 "measured_at": "2026-12-09T10:00:00+08:00", "seq": 9,
                 "event_id": "bf-after-seal"}]
    bf_result = service.record(actor, {"shift_id": "DEMO-AM", "events": backfill},
                              key="demo-backfill-after-seal")
    sealed_after = service.readback(VIEWER, "DEMO-AM", "stage-west")
    check("backfill_to_sealed_shift_is_audited_but_frozen",
          bf_result["counts"]["sealed_frozen"] == 1
          and sealed_after["order"] == sealed_rb["order"]
          and sealed_after["total_remaining_mm"] == sealed_rb["total_remaining_mm"],
          {"sealed_frozen": bf_result["sealed_frozen"],
           "total_mm": sealed_after["total_remaining_mm"]})

    version = service.publish_version(actor, {"reason": "demo-switch"})
    # Mutate an OPEN shift, then roll back to the published version.
    open_before = service.readback(VIEWER, "DEMO-TIME", "time-depot")
    service.record(actor, {"shift_id": "DEMO-TIME", "events": [
        {"roll_id": "TM-1", "depot": "time-depot", "remaining_mm": 100,
         "measured_at": "2026-12-08T15:30:00+08:00", "seq": 2}]}, key="demo-mutate")
    open_mutated = service.readback(VIEWER, "DEMO-TIME", "time-depot")
    rb = service.rollback(actor, {"target_version": version["version"]})
    open_rolled = service.readback(VIEWER, "DEMO-TIME", "time-depot")
    check("open_shift_follows_mutation_then_rollback",
          open_mutated["total_remaining_mm"] == 100
          and open_rolled["total_remaining_mm"] == open_before["total_remaining_mm"]
          and open_rolled["order"] == open_before["order"],
          {"before": open_before["total_remaining_mm"],
           "mutated": open_mutated["total_remaining_mm"],
           "rolled_back": open_rolled["total_remaining_mm"], "rollback": rb})
    check("sealed_still_unchanged_after_version_and_rollback",
          sealed_after["order"] == service.readback(VIEWER, "DEMO-AM", "stage-west")["order"])

    if tmp is not None:
        tmp.cleanup()
    passed = sum(1 for item in checks if item["pass"])
    return {"demo": "shift-readback", "passed": passed, "total": len(checks),
            "all_pass": passed == len(checks), "checks": checks,
            "canonical_contract": {"expected_order": EXPECTED_ORDER,
                                   "expected_total_mm": EXPECTED_TOTAL_MM,
                                   "naive_swap": naive["order"]}}
