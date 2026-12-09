"""Acceptance tests for shift-based backing-liner readback.

Covers exact unit normalization, unit-invariant ordering/totals, late
re-measurement, the on-site attribution convention (remeasure time vs shift
arrival time), handover auditing, idempotency/conflict/staleness, seal
immutability, version switch/rollback, concurrency, HTTP roles and the
scale benchmark harness.
"""

import http.client
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from app.access import Actor
from app.errors import BusinessError, Conflict, Forbidden, Missing
from app.shift_bench import run_benchmark
from app.shift_readback import ShiftReadbackService, readback_records
from app.shift_units import LengthError, meters_text, to_mm

REPO_ROOT = Path(__file__).resolve().parents[1]
T0 = "2026-12-08T08:00:00+08:00"
T_IN = "2026-12-08T15:00:00+08:00"   # inside 08:00–16:00 +08 duty window
T_OUT = "2026-12-08T19:00:00+08:00"  # outside the window
T_LATE_RECV = "2026-12-09T08:00:00+08:00"

PUBLISHER = Actor("shift-publisher", "publisher")
EDITOR = Actor("shift-editor", "editor")
VIEWER = Actor("shift-viewer", "viewer")


class ShiftCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="shift-tests-")
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "shifts.sqlite3"
        self.service = ShiftReadbackService(str(self.db))

    def handover(self, sid="S1", basis="arrival_at", **extra):
        payload = {"shift_id": sid, "on_duty_at": T0,
                   "off_duty_at": "2026-12-08T16:00:00+08:00",
                   "attribution": basis, "note": "交班现场选定口径",
                   "decided_at": "2026-12-08T07:55:00+08:00"}
        payload.update(extra)
        return self.service.handover(PUBLISHER, payload)

    def record(self, events, sid="S1", key=None, actor=PUBLISHER):
        return self.service.record(actor, {"shift_id": sid, "events": events}, key)

    def read(self, sid="S1", depot="D", actor=VIEWER):
        return self.service.readback(actor, sid, depot)

    def summary(self, sid="S1", depot="D", actor=VIEWER):
        return self.service.readback_summary(actor, sid, depot)


class UnitConversionTests(unittest.TestCase):
    def test_metre_float_traps_convert_to_exact_mm(self):
        self.assertEqual(to_mm(1.005, "m"), 1005)   # naive int(1.005*1000) = 1004
        self.assertEqual(to_mm("1.005", "m"), 1005)
        self.assertEqual(to_mm(12.34, "m"), 12340)
        self.assertEqual(to_mm("12.34", "m"), 12340)
        self.assertEqual(to_mm(0.012, "m"), 12)
        self.assertEqual(to_mm(15, "m"), 15000)
        self.assertEqual(to_mm("9.999", "m"), 9999)
        self.assertEqual(to_mm(12340, "mm"), 12340)
        self.assertEqual(to_mm("12340", "mm"), 12340)

    def test_exact_metre_rendering(self):
        self.assertEqual(meters_text(12340), "12.340")
        self.assertEqual(meters_text(12), "0.012")
        self.assertEqual(meters_text(0), "0.000")
        self.assertEqual(meters_text(38368), "38.368")

    def test_sub_millimetre_and_bad_values_rejected(self):
        with self.assertRaises(LengthError):
            to_mm(1.0001, "m")
        with self.assertRaises(LengthError):
            to_mm(float("nan"), "m")
        with self.assertRaises(LengthError):
            to_mm(True, "m")  # type: ignore[arg-type]
        with self.assertRaises(LengthError):
            to_mm(-1, "m")

    def test_crafted_swap_pair_has_canonical_order_and_total(self):
        # Naive float truncation ties 1.005 m down to 1004 mm and (with stable
        # input order) reports [SW-X, SW-Y] / 2008 mm.  Exact normalization
        # must order the true 1004 mm roll first and total 2009 mm.
        events = [
            {"roll_id": "SW-X", "depot": "D", "remaining_m": 1.005, "measured_at": T0},
            {"roll_id": "SW-Y", "depot": "D", "remaining_m": 1.004, "measured_at": T0},
        ]
        result = readback_records(events, "S1", "D", now_ms=0)
        self.assertEqual(result["order"], ["SW-Y", "SW-X"])
        self.assertEqual(result["total_remaining_mm"], 2009)
        naive_total = int(1.005 * 1000) + int(1.004 * 1000)
        self.assertEqual(naive_total, 2008)  # documents the under-count trap


class OrderAndTotalTests(ShiftCase):
    METRE_BATCH = [
        {"roll_id": "BT-201", "remaining_m": "12.34", "measured_at": T0, "seq": 1},
        {"roll_id": "BT-202", "remaining_m": 1.005, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-203", "remaining_m": 0.012, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-204", "remaining_m": 0.012, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-205", "remaining_m": 15, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-206", "remaining_m": "9.999", "measured_at": T0, "seq": 1},
    ]
    MM_BATCH = [
        {"roll_id": "BT-201", "remaining_mm": 12340, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-202", "remaining_mm": 1005, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-203", "remaining_mm": 12, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-204", "remaining_mm": 12, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-205", "remaining_mm": 15000, "measured_at": T0, "seq": 1},
        {"roll_id": "BT-206", "remaining_mm": 9999, "measured_at": T0, "seq": 1},
    ]
    EXPECTED_ORDER = ["BT-203", "BT-204", "BT-202", "BT-206", "BT-201", "BT-205"]
    EXPECTED_TOTAL = 38368

    def test_short_first_with_deterministic_tie_break(self):
        self.handover()
        self.record([dict(e, depot="D") for e in self.METRE_BATCH])
        result = self.read()
        self.assertEqual(result["order"], self.EXPECTED_ORDER)
        self.assertEqual([c["remaining_mm"] for c in result["candidates"]],
                         [12, 12, 1005, 9999, 12340, 15000])
        self.assertEqual(result["candidate_count"], 6)
        self.assertEqual(result["total_remaining_mm"], self.EXPECTED_TOTAL)
        self.assertEqual(result["total_remaining_m"], "38.368")
        self.assertEqual(result["total_remaining_meters"], 38.368)
        # Each candidate carries both unit renderings of the same exact mm.
        bt202 = next(c for c in result["candidates"] if c["roll_id"] == "BT-202")
        self.assertEqual((bt202["remaining_mm"], bt202["remaining_m"]), (1005, "1.005"))

    def test_metre_and_millimetre_views_are_order_and_total_identical(self):
        self.handover("S-M")
        self.handover("S-MM")
        self.record([dict(e, depot="D") for e in self.METRE_BATCH], sid="S-M")
        self.record([dict(e, depot="D") for e in self.MM_BATCH], sid="S-MM")
        metre = self.read("S-M")
        mm = self.read("S-MM")
        self.assertEqual(metre["order"], mm["order"])
        self.assertEqual(metre["order"], self.EXPECTED_ORDER)
        self.assertEqual(metre["total_remaining_mm"], mm["total_remaining_mm"])
        self.assertEqual(metre["total_remaining_m"], mm["total_remaining_m"])
        verification = self.service.verify_units(VIEWER, {
            "shift_id": "UNIT", "depot": "D",
            "metre_events": [dict(e, depot="D") for e in self.METRE_BATCH],
            "millimetre_events": [dict(e, depot="D") for e in self.MM_BATCH]})
        self.assertTrue(verification["unit_consistent"])
        self.assertTrue(all(row["match"] for row in verification["per_roll"]))

    def test_float_sum_cannot_under_count_total(self):
        self.handover()
        self.record([{"roll_id": f"F{i}", "depot": "D", "remaining_m": 1.005,
                      "measured_at": T0, "seq": 1} for i in range(3)])
        result = self.read()
        self.assertEqual(result["total_remaining_mm"], 3015)
        self.assertEqual(result["total_remaining_m"], "3.015")

    def test_summary_matches_full_readback(self):
        self.handover()
        self.record([dict(e, depot="D") for e in self.METRE_BATCH])
        full = self.read()
        summary = self.summary()
        self.assertEqual(summary["order"], full["order"])
        self.assertEqual(summary["total_remaining_mm"], full["total_remaining_mm"])
        self.assertEqual(summary["candidate_count"], full["candidate_count"])

    def test_unknown_shift_and_role_gates(self):
        with self.assertRaises(Missing):
            self.read("NOPE")
        self.handover()
        # Viewer may read an (empty) shift.
        viewer_rb = self.service.readback(VIEWER, "S1", "D")
        self.assertEqual(viewer_rb["candidate_count"], 0)
        self.assertEqual(self.service.readback_summary(VIEWER, "S1", "D")["order"], [])
        # Viewer cannot record.
        with self.assertRaises(Forbidden):
            self.service.record(VIEWER, {"shift_id": "S1", "events": [
                {"roll_id": "x", "depot": "D", "remaining_mm": 1}]})
        # Editor may record but not seal.
        self.service.record(EDITOR, {"shift_id": "S1", "events": [
            {"roll_id": "E1", "depot": "D", "remaining_mm": 10, "measured_at": T0}]})
        with self.assertRaises(Forbidden):
            self.service.seal(EDITOR, {"shift_id": "S1"})
        # Publisher may seal.
        self.service.seal(PUBLISHER, {"shift_id": "S1"})
        self.assertTrue(self.service.readback(VIEWER, "S1", "D")["sealed"])


class AttributionTests(ShiftCase):
    def test_handover_decision_is_written_with_actor_note_and_time(self):
        result = self.handover(basis="remeasure_at", note="按复尺时刻归批")
        self.assertEqual(result["attribution"], "remeasure_at")
        shift = result["shift"]
        self.assertEqual(shift["attribution"], "remeasure_at")
        self.assertEqual(shift["basis_decided_by"], PUBLISHER.name)
        self.assertIn("按复尺时刻", shift["basis_note"])
        self.assertIsNotNone(shift["basis_decided_at_ms"])
        listed = self.service.list_shifts(PUBLISHER)["shifts"]
        self.assertEqual([s["shift_id"] for s in listed], ["S1"])

    def test_remeasure_basis_attributes_by_measurement_window(self):
        self.handover(basis="remeasure_at")
        self.record([
            {"roll_id": "TM-1", "depot": "D", "remaining_mm": 5000,
             "measured_at": T_IN, "received_at": T_LATE_RECV, "seq": 1},
            {"roll_id": "TM-2", "depot": "D", "remaining_mm": 900,
             "measured_at": T_OUT, "received_at": T_LATE_RECV, "seq": 1},
        ])
        result = self.read()
        self.assertEqual(result["order"], ["TM-1"])
        self.assertEqual(result["total_remaining_mm"], 5000)
        summary = self.summary()
        self.assertEqual(summary["order"], ["TM-1"])
        self.assertEqual(summary["basis"], "remeasure_at")

    def test_arrival_basis_binds_late_records_to_the_shift_batch(self):
        self.handover(basis="arrival_at")
        self.record([
            {"roll_id": "TM-1", "depot": "D", "remaining_mm": 5000,
             "measured_at": T_IN, "received_at": T_LATE_RECV, "seq": 1},
            {"roll_id": "TM-2", "depot": "D", "remaining_mm": 900,
             "measured_at": T_OUT, "received_at": T_LATE_RECV, "seq": 1},
        ])
        result = self.read()
        self.assertEqual(result["order"], ["TM-2", "TM-1"])  # 900 first
        self.assertEqual(result["total_remaining_mm"], 5900)

    def test_basis_change_is_audited_and_sealed_basis_is_frozen(self):
        self.handover(basis="arrival_at")
        changed = self.service.handover(PUBLISHER, {
            "shift_id": "S1", "on_duty_at": T0,
            "off_duty_at": "2026-12-08T16:00:00+08:00",
            "attribution": "remeasure_at", "note": "现场改按复尺时刻"})
        self.assertEqual(len(changed["decisions"]), 2)
        self.assertEqual(changed["attribution"], "remeasure_at")
        self.service.seal(PUBLISHER, {"shift_id": "S1"})
        with self.assertRaises(Conflict):
            self.service.handover(PUBLISHER, {
                "shift_id": "S1", "on_duty_at": T0, "attribution": "arrival_at"})


class LateRecordsAndIdempotencyTests(ShiftCase):
    def test_late_remeasure_with_new_sequence_is_accepted(self):
        self.handover()
        self.record([{"roll_id": "R1", "depot": "D", "remaining_mm": 12340,
                      "measured_at": T0, "seq": 1}])
        self.assertEqual(self.read()["total_remaining_mm"], 12340)
        result = self.record([{"roll_id": "R1", "depot": "D", "remaining_mm": 11800,
                                "measured_at": "2026-12-08T18:40:00+08:00",
                                "received_at": T_LATE_RECV, "seq": 2,
                                "event_id": "late-r1"}])
        self.assertEqual(result["counts"]["accepted"], 1)
        self.assertEqual(self.read()["total_remaining_mm"], 11800)

    def test_event_id_replay_is_duplicate(self):
        self.handover()
        event = {"roll_id": "R1", "depot": "D", "remaining_mm": 100,
                 "measured_at": T0, "seq": 1, "event_id": "ev-1"}
        first = self.record([event])
        second = self.record([dict(event)])
        self.assertEqual(first["counts"]["accepted"], 1)
        self.assertEqual(second["counts"]["duplicates"], 1)
        with self.service.store.transaction() as db:
            n = db.execute("SELECT COUNT(*) FROM shift_events WHERE event_id='ev-1'").fetchone()[0]
        self.assertEqual(n, 1)

    def test_request_key_replay_shares_one_apply(self):
        self.handover("S-IDEM")
        payload = {"shift_id": "S-IDEM", "events": [
            {"roll_id": "I1", "depot": "D", "remaining_mm": 100, "measured_at": T0},
            {"roll_id": "I2", "depot": "D", "remaining_mm": 200, "measured_at": T0}]}
        first = self.service.record(PUBLISHER, payload, "shared-key")
        replay = self.service.record(PUBLISHER, payload, "shared-key")
        self.assertEqual(replay, first)
        with self.service.store.transaction() as db:
            events = db.execute(
                "SELECT COUNT(*) FROM shift_events WHERE shift_id='S-IDEM'").fetchone()[0]
            head = db.execute(
                "SELECT COUNT(*) FROM shift_head WHERE shift_id='S-IDEM'").fetchone()[0]
        self.assertEqual((events, head), (2, 2))
        # Same key with different content is a conflict.
        with self.assertRaises(Conflict):
            self.service.record(PUBLISHER,
                                 {"shift_id": "S-IDEM", "events": [
                                     {"roll_id": "I1", "depot": "D", "remaining_mm": 101,
                                      "measured_at": T0}]},
                                 "shared-key")

    def test_concurrent_identical_keyed_records_apply_once(self):
        self.handover("S-CONC")
        payload = {"shift_id": "S-CONC", "events": [
            {"roll_id": "C1", "depot": "D", "remaining_mm": 11, "measured_at": T0},
            {"roll_id": "C2", "depot": "D", "remaining_mm": 22, "measured_at": T0}]}
        barrier = threading.Barrier(6)

        def worker(_):
            barrier.wait(timeout=5)
            return self.service.record(PUBLISHER, payload, "concurrent-key")

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(worker, range(6)))
        self.assertTrue(all(r["counts"] == results[0]["counts"] for r in results))
        with self.service.store.transaction() as db:
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM shift_head WHERE shift_id='S-CONC'").fetchone()[0], 2)

    def test_conflicting_same_sequence_rolls_whole_batch_back(self):
        self.handover()
        with self.assertRaises(Conflict):
            self.record([
                {"roll_id": "R1", "depot": "D", "remaining_mm": 100, "measured_at": T0, "seq": 1},
                {"roll_id": "R1", "depot": "D", "remaining_mm": 200, "measured_at": T0, "seq": 1},
            ])
        with self.service.store.transaction() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM shift_events").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM shift_head").fetchone()[0], 0)

    def test_stale_sequence_does_not_move_head(self):
        self.handover()
        # Use non-contiguous sequences so the older seq=1 is genuinely unseen
        # (a reused sequence would be a duplicate/conflict instead).
        self.record([{"roll_id": "R1", "depot": "D", "remaining_mm": 100,
                      "measured_at": T0, "seq": 2}])
        self.record([{"roll_id": "R1", "depot": "D", "remaining_mm": 90,
                      "measured_at": T0, "seq": 3}])
        stale = self.record([{"roll_id": "R1", "depot": "D", "remaining_mm": 50,
                              "measured_at": T0, "seq": 1}])
        self.assertEqual(len(stale["stale"]), 1)
        self.assertEqual(self.read()["total_remaining_mm"], 90)

    def test_invalid_length_is_structured_business_error(self):
        self.handover()
        with self.assertRaises(BusinessError):
            self.record([{"roll_id": "R1", "depot": "D", "remaining_m": 1.0001,
                          "measured_at": T0}])


class SealAndVersionTests(ShiftCase):
    def _seed_batch(self, sid="S1", depot="D"):
        self.handover(sid)
        self.record([
            {"roll_id": "A", "depot": depot, "remaining_mm": 1000, "measured_at": T0, "seq": 1},
            {"roll_id": "B", "depot": depot, "remaining_mm": 250, "measured_at": T0, "seq": 1},
            {"roll_id": "C", "depot": depot, "remaining_mm": 250, "measured_at": T0, "seq": 1},
        ], sid=sid)

    def test_seal_freezes_order_and_numbers(self):
        self._seed_batch()
        before = self.read()
        seal = self.service.seal(PUBLISHER, {"shift_id": "S1", "note": "封账"})
        self.assertTrue(seal["sealed"] and seal["seal_id"].startswith("SEAL-"))
        after = self.read()
        self.assertTrue(after["sealed"])
        self.assertEqual(after["seal_id"], seal["seal_id"])
        self.assertEqual(before["order"], ["B", "C", "A"])
        self.assertEqual(after["order"], before["order"])
        self.assertEqual(before["total_remaining_mm"], 1500)
        self.assertEqual(after["total_remaining_mm"], before["total_remaining_mm"])
        with self.assertRaises(Conflict):
            self.service.seal(PUBLISHER, {"shift_id": "S1"})

    def test_backfill_after_seal_is_audited_but_never_changes_readback(self):
        self._seed_batch()
        frozen = self.read()
        self.service.seal(PUBLISHER, {"shift_id": "S1"})
        result = self.record([{"roll_id": "B", "depot": "D", "remaining_mm": 1,
                                "measured_at": "2026-12-09T10:00:00+08:00", "seq": 9,
                                "event_id": "after-seal"}])
        self.assertEqual(result["counts"]["sealed_frozen"], 1)
        after = self.read()
        self.assertEqual(after["order"], frozen["order"])
        self.assertEqual(after["total_remaining_mm"], frozen["total_remaining_mm"])
        with self.service.store.transaction() as db:
            self.assertEqual(db.execute(
                "SELECT sealed_ignored FROM shift_events WHERE event_id='after-seal'").fetchone()[0], 1)

    def test_version_switch_and_rollback_move_open_shift_only(self):
        self._seed_batch("OPEN")
        self._seed_batch("CLOSED")
        self.service.seal(PUBLISHER, {"shift_id": "CLOSED"})
        closed_before = self.read("CLOSED")
        version = self.service.publish_version(PUBLISHER, {"reason": "switch"})
        self.assertEqual(version["version"], 1)
        self.record([{"roll_id": "B", "depot": "D", "remaining_mm": 10,
                      "measured_at": T0, "seq": 2}], sid="OPEN")
        mutated = self.read("OPEN")
        self.assertEqual(mutated["order"], ["B", "C", "A"])
        self.assertEqual(mutated["total_remaining_mm"], 1260)  # 10+250+1000
        rollback = self.service.rollback(PUBLISHER, {"target_version": version["version"]})
        self.assertEqual(rollback["rolled_back_to"], 1)
        restored = self.read("OPEN")
        self.assertEqual(restored["order"], ["B", "C", "A"])
        self.assertEqual(restored["total_remaining_mm"], 1500)
        # Sealed shift keeps its original order and numbers through switch+rollback.
        closed_after = self.read("CLOSED")
        self.assertEqual(closed_after["order"], closed_before["order"])
        self.assertEqual(closed_after["total_remaining_mm"], closed_before["total_remaining_mm"])

    def test_rollback_requires_existing_version(self):
        self._seed_batch()
        with self.assertRaises(Missing):
            self.service.rollback(PUBLISHER, {"target_version": 99})

    def test_sealed_snapshot_survives_service_restart(self):
        self._seed_batch()
        self.service.seal(PUBLISHER, {"shift_id": "S1"})
        # A brand-new service instance (new process equivalent) reopens the DB.
        restarted = ShiftReadbackService(str(self.db))
        result = restarted.readback(VIEWER, "S1", "D")
        self.assertTrue(result["sealed"])
        self.assertEqual(result["order"], ["B", "C", "A"])
        self.assertEqual(result["total_remaining_mm"], 1500)
        summary = restarted.readback_summary(VIEWER, "S1", "D")
        self.assertEqual(summary["order"], ["B", "C", "A"])

    def test_whole_shift_bundle_lists_every_depot(self):
        self.handover()
        self.record([
            {"roll_id": "W1", "depot": "west", "remaining_mm": 100, "measured_at": T0},
            {"roll_id": "E1", "depot": "east", "remaining_mm": 200, "measured_at": T0},
        ])
        bundle = self.service.readback(VIEWER, "S1")
        self.assertEqual(set(bundle["depots"]), {"west", "east"})
        self.assertEqual(bundle["total_remaining_mm"], 300)


class ConcurrencyTests(ShiftCase):
    def test_concurrent_reads_and_backfills_keep_sealed_snapshot(self):
        self.handover("OPEN")
        self.record([{"roll_id": "O1", "depot": "D", "remaining_mm": 1000,
                      "measured_at": T0, "seq": 1}], sid="OPEN")
        self.handover("SEALED")
        self.record([
            {"roll_id": "Z1", "depot": "D", "remaining_mm": 500, "measured_at": T0, "seq": 1},
            {"roll_id": "Z2", "depot": "D", "remaining_mm": 100, "measured_at": T0, "seq": 1},
        ], sid="SEALED")
        self.service.seal(PUBLISHER, {"shift_id": "SEALED"})
        sealed_snapshot = self.service.readback(VIEWER, "SEALED", "D")
        errors = []

        def reader(idx):
            try:
                for _ in range(15):
                    sid = "SEALED" if idx % 2 else "OPEN"
                    self.service.readback(VIEWER, sid, "D")
                    self.service.readback_summary(VIEWER, sid, "D")
            except Exception as error:  # pragma: no cover - reported below
                errors.append(error)

        def writer(idx):
            try:
                for n in range(10):
                    self.service.record(PUBLISHER, {"shift_id": "OPEN", "events": [
                        {"roll_id": f"BF-{idx}-{n}", "depot": "D", "remaining_mm": 10 + n,
                         "measured_at": T0, "seq": 1, "event_id": f"bf-{idx}-{n}"}]})
            except Exception as error:  # pragma: no cover
                errors.append(error)

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(reader, i) for i in range(6)]
            futures += [pool.submit(writer, i) for i in range(2)]
            for future in futures:
                future.result(timeout=30)
        self.assertEqual(errors, [])
        sealed_now = self.service.readback(VIEWER, "SEALED", "D")
        self.assertEqual(sealed_now["order"], sealed_snapshot["order"])
        self.assertEqual(sealed_now["total_remaining_mm"], sealed_snapshot["total_remaining_mm"])
        # The open shift is still fully readable and internally consistent.
        open_rb = self.service.readback(VIEWER, "OPEN", "D")
        self.assertEqual(len(open_rb["order"]), open_rb["candidate_count"])
        self.assertEqual(open_rb["total_remaining_mm"],
                         sum(c["remaining_mm"] for c in open_rb["candidates"]))


class HttpShiftTests(unittest.TestCase):
    VIEW_TOKEN = "shift-viewer-token-0001-abcdefghijklmnop"
    EDIT_TOKEN = "shift-editor-token-0002-abcdefghijklmnop"
    PUB_TOKEN = "shift-publisher-token-0003-abcdefghijklmnop"

    def setUp(self):
        from threading import Thread
        from app.http_api import create_server
        from app.service import CatalogService
        self.tmp = tempfile.TemporaryDirectory(prefix="shift-http-")
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "http.sqlite3"
        self.catalog = CatalogService(str(self.db))
        tokens = {self.VIEW_TOKEN: VIEWER, self.EDIT_TOKEN: EDITOR, self.PUB_TOKEN: PUBLISHER}
        self.server = create_server(("127.0.0.1", 0), self.catalog, tokens)
        self.thread = Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02},
                             daemon=True)
        self.thread.start()
        self.addCleanup(lambda: (self.server.shutdown(), self.server.server_close(),
                                 self.thread.join(2)))

    def request(self, verb, path, token=None, body=None):
        headers = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if body is not None:
            headers["Content-Type"] = "application/json"
        client = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            client.request(verb, path, json.dumps(body) if body is not None else None, headers)
            response = client.getresponse()
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
        finally:
            client.close()

    def test_shift_http_auth_roles_and_flow(self):
        status, _ = self.request("GET", "/v1/shift/readback?shift_id=S1&depot=D")
        self.assertEqual(status, 401)
        status, body = self.request("GET", "/v1/shift/readback?shift_id=S1&depot=D",
                                    self.VIEW_TOKEN)
        self.assertEqual(status, 404)
        status, _ = self.request("POST", "/v1/shift/handover", self.VIEW_TOKEN,
                                 {"shift_id": "S1", "on_duty_at": T0})
        self.assertEqual(status, 403)
        status, body = self.request("POST", "/v1/shift/handover", self.EDIT_TOKEN, {
            "shift_id": "S1", "on_duty_at": T0,
            "off_duty_at": "2026-12-08T16:00:00+08:00", "attribution": "arrival_at"})
        self.assertEqual(status, 200, body)
        status, _ = self.request("POST", "/v1/shift/record", self.VIEW_TOKEN,
                                 {"shift_id": "S1", "events": [
                                     {"roll_id": "R1", "depot": "D", "remaining_mm": 12}]})
        self.assertEqual(status, 403)
        status, body = self.request("POST", "/v1/shift/record", self.EDIT_TOKEN,
                                    {"shift_id": "S1", "events": [
                                        {"roll_id": "R1", "depot": "D", "remaining_mm": 12,
                                         "measured_at": T0},
                                        {"roll_id": "R2", "depot": "D", "remaining_m": 1.005,
                                         "measured_at": T0}]})
        self.assertEqual(status, 200, body)
        status, body = self.request("GET", "/v1/shift/readback?shift_id=S1&depot=D",
                                   self.VIEW_TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(body["order"], ["R1", "R2"])
        self.assertEqual(body["total_remaining_mm"], 1017)
        status, _ = self.request("POST", "/v1/shift/seal", self.EDIT_TOKEN, {"shift_id": "S1"})
        self.assertEqual(status, 403)
        status, body = self.request("POST", "/v1/shift/seal", self.PUB_TOKEN,
                                    {"shift_id": "S1", "note": "封账"})
        self.assertEqual(status, 200, body)
        status, body = self.request("GET", "/v1/shift/readback?shift_id=S1&depot=D",
                                   self.VIEW_TOKEN)
        self.assertEqual(status, 200)
        self.assertTrue(body["sealed"])
        self.assertEqual(body["order"], ["R1", "R2"])
        status, body = self.request("POST", "/v1/shift/verify-units", self.VIEW_TOKEN, {
            "shift_id": "U", "depot": "D",
            "metre_events": [{"roll_id": "X", "remaining_m": 1.005, "measured_at": T0}],
            "millimetre_events": [{"roll_id": "X", "remaining_mm": 1005, "measured_at": T0}]})
        self.assertEqual(status, 200, body)
        self.assertTrue(body["unit_consistent"])
        status, body = self.request("GET", "/v1/shift/readback?shift_id=&depot=D",
                                   self.VIEW_TOKEN)
        self.assertEqual(status, 400)
        self.assertIn("error", body)


class CliShiftTests(unittest.TestCase):
    def run_cli(self, *args, input_json=None, db=None):
        cmd = [sys.executable, "-m", "app", "--db", str(db), *args]
        return subprocess.run(cmd, cwd=str(REPO_ROOT),
                              input=json.dumps(input_json) if input_json is not None else None,
                              capture_output=True, text=True, timeout=60)

    def test_shift_demo_cli_reports_all_checks(self):
        result = subprocess.run([sys.executable, "-m", "app", "shift-demo"],
                                cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=90)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertTrue(report["all_pass"], report["checks"])
        self.assertEqual(report["passed"], report["total"])

    def test_cli_handover_record_readback_flow(self):
        with tempfile.TemporaryDirectory(prefix="shift-cli-") as folder:
            db = Path(folder) / "cli.sqlite3"
            handover = {"shift_id": "CLI-S", "on_duty_at": T0,
                        "off_duty_at": "2026-12-08T16:00:00+08:00",
                        "attribution": "arrival_at"}
            r = self.run_cli("shift-handover", "-", input_json=handover, db=db)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(json.loads(r.stdout)["attribution"], "arrival_at")
            record = {"shift_id": "CLI-S", "events": [
                {"roll_id": "C1", "depot": "WH", "remaining_m": 12.5, "measured_at": T0},
                {"roll_id": "C2", "depot": "WH", "remaining_mm": 900, "measured_at": T0}]}
            r = self.run_cli("shift-record", "-", "--key", "cli-key-1",
                             input_json=record, db=db)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertEqual(json.loads(r.stdout)["counts"]["accepted"], 2)
            r = self.run_cli("--role", "viewer", "--actor", "cli-viewer",
                             "shift-readback", "-",
                             input_json={"shift_id": "CLI-S", "depot": "WH"}, db=db)
            self.assertEqual(r.returncode, 0, r.stderr)
            body = json.loads(r.stdout)
            self.assertEqual(body["order"], ["C2", "C1"])
            self.assertEqual(body["total_remaining_mm"], 13400)


class ScaleBenchmarkFunctionTests(unittest.TestCase):
    def test_small_scale_benchmark_passes_and_verifies(self):
        with tempfile.TemporaryDirectory(prefix="shift-bench-test-") as folder:
            report = run_benchmark(
                db_path=str(Path(folder) / "bench.sqlite3"),
                candidates=12_000, searches=480, depots=12, roll_pool=500,
                verify_sample=20, rich_sample=50)
        self.assertTrue(report["pass"], report)
        self.assertEqual(report["mismatches"], [])
        self.assertLess(report["readback_seconds"], 2.0)
        self.assertLess(report["peak_rss_mib"], 200.0)


if __name__ == "__main__":
    unittest.main()
