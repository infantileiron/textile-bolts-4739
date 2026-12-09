"""Shift readback service: ordered backing-liner candidates and exact totals.

The service is the public entry point for the 巡演装台组 workflow:

* ``handover`` records the shift and the on-site attribution convention
  (``arrival_at`` 按到班时刻 / ``remeasure_at`` 按复尺时刻), written with
  actor, note and timestamp;
* ``record`` accepts warehouse metre logs and stage millimetre re-checks,
  including late re-measurements, normalizing every length to integer mm;
* ``readback`` returns the whole shift/warehouse candidate order (shortest
  remaining first) plus the exact total;
* ``seal`` freezes a shift into an immutable snapshot — later backfill,
  version switch or rollback never changes a sealed readback;
* ``publish_version`` / ``rollback`` provide the 换版/回滚 operations for
  open shifts, which always read the current committed state under the
  shift's chosen convention.

Concurrency: writes take ``BEGIN IMMEDIATE`` SQLite transactions (WAL) and a
process-wide reentrant lock guards the compact read index; readers see a
consistent snapshot.
"""

from __future__ import annotations

import threading
import time
import uuid

from app import journal, shift_store as store
from app.access import Actor
from app.db import Store
from app.errors import BusinessError, Conflict, Missing
from app.jsoncodec import integer
from app.shift_events import clean_identifier, content_fingerprint, parse_event
from app.shift_index import ShiftReadbackIndex
from app.shift_store import BASIS_ARRIVAL, BASIS_REMEASURE, BASIS_CHOICES
from app.shift_units import (
    candidate_view, epoch_ms_to_iso, meters_text, meters_float,
    parse_time_ms, rank_entries, total_mm,
)


def require_actor(actor, permission):
    """Resolve the calling actor and enforce the role permission."""
    if actor is None:
        return "local-operator"
    if isinstance(actor, Actor):
        actor.require(permission)
        return actor.name
    if isinstance(actor, str):
        if not actor.strip() or len(actor) > 80:
            raise BusinessError("actor must be a non-empty string of at most 80 chars")
        return actor.strip()
    raise BusinessError("actor must be an Actor or a string")


def build_result(*, shift, depot, entries, total, basis, decided,
                 sealed=False, seal_id=None, basis_override=None):
    """Shape ranked entries into the stable readback payload."""
    ranked = rank_entries(entries)
    candidates = []
    for entry in ranked:
        if isinstance(entry, dict):
            candidates.append(candidate_view(
                roll_id=entry["roll_id"], remaining_mm=entry["remaining_mm"],
                source_unit=entry.get("source_unit"),
                measured_at_ms=entry.get("measured_at_ms"), seq=entry.get("seq"),
                event_id=entry.get("event_id"), actor=entry.get("actor")))
        else:
            candidates.append(candidate_view(
                roll_id=entry.roll_id, remaining_mm=entry.remaining_mm,
                source_unit=entry.source_unit, measured_at_ms=entry.measured_at_ms,
                seq=entry.seq))
    effective_basis = basis_override or basis or BASIS_ARRIVAL
    return {
        "kind": "shift_readback",
        "shift_id": shift["shift_id"],
        "label": shift.get("label") or "",
        "depot": depot,
        "warehouse": depot,
        "pickup_depot": depot,
        "basis": effective_basis,
        "attribution": effective_basis,
        "batch_basis": effective_basis,
        "basis_decided": bool(decided and shift.get("attribution")),
        "basis_decided_by": shift.get("basis_decided_by"),
        "basis_note": shift.get("basis_note") or "",
        "basis_decided_at_ms": shift.get("basis_decided_at_ms"),
        "on_duty_at_ms": shift["on_duty_at_ms"],
        "on_duty_at": epoch_ms_to_iso(shift["on_duty_at_ms"]),
        "off_duty_at_ms": shift.get("off_duty_at_ms"),
        "off_duty_at": epoch_ms_to_iso(shift["off_duty_at_ms"])
        if shift.get("off_duty_at_ms") else None,
        "status": shift["status"],
        "sealed": bool(sealed),
        "seal_id": seal_id or shift.get("seal_id"),
        "candidate_count": len(candidates),
        "order": [item["roll_id"] for item in candidates],
        "candidates": candidates,
        "items": candidates,
        "total_remaining_mm": int(total),
        "total_remaining_m": meters_text(total),
        "total_remaining_meters": meters_float(total),
        "totals": {"remaining_mm": int(total), "remaining_m": meters_text(total)},
        "state_seq": shift.get("state_seq", 0),
    }


def resolve_window_entries(rows, shift, basis):
    """Apply the attribution convention to head rows for one shift/depot set."""
    if basis != BASIS_REMEASURE or not shift.get("on_duty_at_ms"):
        return list(rows), total_mm(rows)
    lo = int(shift["on_duty_at_ms"])
    hi = shift.get("off_duty_at_ms")
    kept = {}
    for row in rows:
        when = int(row["measured_at_ms"])
        if when < lo or (hi is not None and when >= int(hi)):
            continue
        roll = row["roll_id"]
        precedence = (int(row.get("seq") or 0), int(row.get("event_no") or 0))
        old = kept.get(roll)
        if old is None or precedence > old[0]:
            kept[roll] = (precedence, row)
    chosen = [item[1] for item in kept.values()]
    return chosen, total_mm(chosen)


def readback_records(records, shift_id=None, depot=None, *,
                     basis=BASIS_ARRIVAL, on_duty_at_ms=None, off_duty_at_ms=None,
                     now_ms=None):
    """Pure functional readback over raw event dicts (no database).

    This is the unit-proof core used by the cross-unit verification command
    and available to callers that already hold candidate records in memory.
    """
    parsed = []
    for raw in records:
        if not isinstance(raw, dict):
            raise BusinessError("Each candidate event must be an object")
        # Top-level shift/depot in the comparison payload act as defaults.
        event_raw = dict(raw)
        event_raw.setdefault("shift_id", shift_id or "inline")
        if depot is not None:
            event_raw.setdefault("depot", depot)
        parsed.append(parse_event(event_raw, default_shift_id=shift_id or "inline",
                                  now_ms=now_ms))
    rows = []
    for event in parsed:
        if shift_id is not None and event["shift_id"] != shift_id:
            continue
        if depot is not None and event["depot"] != depot:
            continue
        rows.append({
            "roll_id": event["roll_id"], "remaining_mm": event["remaining_mm"],
            "source_unit": event["source_unit"], "measured_at_ms": event["measured_at_ms"],
            "seq": event["seq"], "event_no": 0,
        })
    shift = {
        "shift_id": shift_id or "inline", "label": "", "on_duty_at_ms": on_duty_at_ms or 0,
        "off_duty_at_ms": off_duty_at_ms, "attribution": basis, "status": "open",
        "state_seq": 0,
    }
    rows, total = resolve_window_entries(rows, shift, basis)
    return build_result(shift=shift, depot=depot or "*", entries=rows, total=total,
                        basis=basis, decided=True)


class ShiftReadbackService:
    """Transactional, concurrency-safe shift readback facade."""

    def __init__(self, database, *, clock=None):
        self.store = Store(database)
        self.store.initialize()
        with self.store.transaction(write=True) as db:
            store.ensure_schema(db)
        self._clock = clock or time.time
        self._lock = threading.RLock()
        self._index = None
        self._index_state = 0
        self._shift_cache = {}
        self._seal_cache = {}

    # ------------------------------------------------------------ helpers

    def now_ms(self):
        return int(self._clock() * 1000)

    def _load_shift(self, shift_id):
        cached = self._shift_cache.get(shift_id)
        if cached is not None:
            return cached
        with self.store.transaction() as db:
            row = store.get_shift(db, shift_id)
        self._shift_cache[shift_id] = row
        return row

    def _reset_read_model(self, shifts=None):
        self._index = None
        self._index_state += 1
        if shifts is None:
            self._shift_cache.clear()
        else:
            for sid in shifts:
                self._shift_cache.pop(sid, None)

    def _get_index(self):
        if self._index is None or self._index.state_seq != self._index_state:
            self._index = ShiftReadbackIndex.from_store(self.store, state_seq=self._index_state)
        return self._index

    # ------------------------------------------------------------ handover

    def handover(self, actor, payload):
        """Register a shift and write its chosen attribution convention."""
        name = require_actor(actor, "edit")
        payload = payload if isinstance(payload, dict) else {}
        shift_id = clean_identifier(payload.get("shift_id"), "shift_id", 120)
        on_duty = parse_time_ms(payload.get("on_duty_at") or payload.get("on_duty_at_ms"),
                                "on_duty_at")
        if on_duty is None:
            raise BusinessError("on_duty_at (到班时刻) is required")
        off_raw = payload.get("off_duty_at") or payload.get("off_duty_at_ms")
        off_duty = parse_time_ms(off_raw, "off_duty_at") if off_raw is not None else None
        if off_duty is not None and off_duty < on_duty:
            raise BusinessError("off_duty_at must not precede on_duty_at")
        basis = payload.get("attribution") or payload.get("basis") or payload.get("batch_basis")
        if basis is not None:
            basis = clean_identifier(basis, "attribution", 32)
            if basis not in BASIS_CHOICES:
                raise BusinessError(f"attribution must be one of {BASIS_CHOICES}")
        note = str(payload.get("note") or payload.get("handover_note") or "").strip()[:500]
        decided_at = parse_time_ms(payload.get("decided_at") or payload.get("decided_at_ms"),
                                   "decided_at") or self.now_ms()
        label = str(payload.get("label") or payload.get("shift_label") or "").strip()[:120]
        at = self.now_ms()
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                existing = store.get_shift(db, shift_id)
                if existing is None:
                    store.insert_shift(db, shift_id=shift_id, label=label, on_duty_at_ms=on_duty,
                                       off_duty_at_ms=off_duty, attribution=basis, actor=name,
                                       note=note, decided_at_ms=decided_at, created_at_ms=at)
                    action = "shift_handover_open"
                else:
                    if existing["status"] == store.STATUS_SEALED:
                        raise Conflict("Shift is sealed; its attribution is frozen",
                                       details={"shift_id": shift_id, "seal_id": existing["seal_id"]})
                    if basis is None:
                        basis = existing["attribution"]
                    if basis is not None and basis != existing["attribution"]:
                        store.add_decision(db, shift_id, basis, name, note, decided_at)
                        action = "shift_attribution_changed"
                    else:
                        action = "shift_handover_refresh"
                    db.execute(
                        "UPDATE shift_batches SET label=?, on_duty_at_ms=?, off_duty_at_ms=?, "
                        "updated_at_ms=? WHERE shift_id=?",
                        (label or existing["label"], on_duty, off_duty, at, shift_id))
                journal.append(db, name, action, None,
                                {"shift_id": shift_id, "basis": basis, "note": note})
                shift = store.get_shift(db, shift_id)
                decisions = store.decisions(db, shift_id)
            self._reset_read_model([shift_id])
            return {"shift": shift, "decisions": decisions,
                    "attribution": shift["attribution"] or BASIS_ARRIVAL, "recorded": True}
        finally:
            self._lock.release()

    def list_shifts(self, actor):
        require_actor(actor, "search")
        with self.store.transaction() as db:
            return {"shifts": store.list_shifts(db)}

    # ------------------------------------------------------------ recording

    def record(self, actor, payload, key=None):
        """Accept one event, a list of events, or ``{"events": [...]}``."""
        name = require_actor(actor, "edit")
        if isinstance(payload, list):
            events_raw = payload
            default_shift = None
        elif isinstance(payload, dict):
            if isinstance(payload.get("events"), list):
                events_raw = payload["events"]
                default_shift = payload.get("shift_id") or payload.get("shift")
            elif any(k in payload for k in ("roll_id", "roll", "remaining_mm",
                                            "remaining_m", "remaining")):
                events_raw = [payload]
                default_shift = payload.get("shift_id") or payload.get("shift")
            else:
                raise BusinessError("record payload must be an event, a list of events, "
                                    "or {'events': [...]}")
        else:
            raise BusinessError("record payload must be an object or list")
        if not 1 <= len(events_raw) <= 20000:
            raise BusinessError("Supply between 1 and 20000 candidate events per batch")
        now = self.now_ms()
        parsed = [parse_event(raw, default_shift_id=default_shift, now_ms=now)
                  for raw in events_raw]
        if key is not None:
            key = str(key).strip()
            if not key or len(key) > 96 or any(ord(ch) < 32 for ch in key):
                raise BusinessError("Idempotency key must have 1–96 characters")
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                if key:
                    # Bind the retry key to the raw request content, not the
                    # server-normalized events (which may carry a fresh
                    # received_at default on each parse).
                    return journal.once(db, name, key, "shift_record",
                                         payload if isinstance(payload, (dict, list)) else {"raw": payload},
                                         lambda: self._apply_events(db, name, parsed, now))
                return self._apply_events(db, name, parsed, now)
        finally:
            self._lock.release()

    def _apply_events(self, db, name, parsed, now):
        accepted, duplicates, stale, sealed_frozen, auto_registered = [], [], [], [], []
        touched_shifts = set()
        for event in parsed:
            sid, depot, roll = event["shift_id"], event["depot"], event["roll_id"]
            shift = store.get_shift(db, sid)
            if shift is None:
                store.insert_shift(db, shift_id=sid, label="",
                                   on_duty_at_ms=event["measured_at_ms"], off_duty_at_ms=None,
                                   attribution=None, actor=name, note="auto-registered on ingest",
                                   decided_at_ms=None, created_at_ms=now)
                auto_registered.append(sid)
                shift = store.get_shift(db, sid)

            # Same (shift, depot, roll, seq) with different content is a
            # batch-level conflict; the transaction rolls the whole batch.
            same_seq = db.execute(
                "SELECT * FROM shift_events WHERE shift_id=? AND depot=? AND roll_id=? AND seq=?",
                (sid, depot, roll, event["seq"])).fetchone()
            if same_seq is not None:
                old = dict(same_seq)
                if (old["remaining_mm"], old["source_unit"], old["measured_at_ms"],
                        bool(old["withdrawn"])) != content_fingerprint(event):
                    raise Conflict("Same sequence describes different candidate content",
                                   details={"shift_id": sid, "depot": depot, "roll_id": roll,
                                            "seq": event["seq"]})
                duplicates.append({"shift_id": sid, "depot": depot, "roll_id": roll,
                                   "seq": event["seq"], "event_no": old["event_no"]})
                continue

            head = store.head_row(db, sid, depot, roll)
            if head is not None and event["seq"] < head["seq"]:
                stale.append({"shift_id": sid, "depot": depot, "roll_id": roll,
                              "seq": event["seq"], "head_seq": head["seq"]})
                continue

            sealed = shift["status"] == store.STATUS_SEALED
            event_row = {
                "event_id": event["event_id"], "shift_id": sid, "depot": depot,
                "roll_id": roll, "remaining_mm": event["remaining_mm"],
                "source_unit": event["source_unit"], "measured_at_ms": event["measured_at_ms"],
                "received_at_ms": event["received_at_ms"], "seq": event["seq"],
                "actor": event["actor"] or name, "withdrawn": event["withdrawn"],
                "sealed_ignored": sealed, "payload": event["payload"],
            }
            event_no, replayed = store.insert_event(db, event_row)
            if replayed:
                duplicates.append({"shift_id": sid, "depot": depot, "roll_id": roll,
                                   "seq": event["seq"], "event_no": event_no})
                continue
            if sealed:
                # The late/backfill record is received and audited, but the
                # sealed batch keeps its frozen order and numbers.
                sealed_frozen.append({"shift_id": sid, "depot": depot, "roll_id": roll,
                                      "event_no": event_no})
                continue

            store.upsert_head(db, {
                "shift_id": sid, "depot": depot, "roll_id": roll,
                "remaining_mm": event["remaining_mm"], "source_unit": event["source_unit"],
                "measured_at_ms": event["measured_at_ms"], "seq": event["seq"],
                "event_no": event_no, "event_id": event["event_id"],
                "actor": event["actor"] or name, "withdrawn": event["withdrawn"],
                "updated_at_ms": now})
            touched_shifts.add(sid)
            accepted.append({"shift_id": sid, "depot": depot, "roll_id": roll,
                             "remaining_mm": event["remaining_mm"], "seq": event["seq"],
                             "event_no": event_no, "withdrawn": event["withdrawn"]})

        for sid in touched_shifts:
            store.bump_state(db, sid, now)
        journal.append(db, name, "shift_record", None,
                       {"accepted": len(accepted), "duplicates": len(duplicates),
                        "stale": len(stale), "sealed_frozen": len(sealed_frozen),
                        "auto_registered": sorted(set(auto_registered))})
        result = {"accepted": accepted, "duplicates": duplicates, "stale": stale,
                  "sealed_frozen": sealed_frozen,
                  "auto_registered": sorted(set(auto_registered)),
                  "counts": {"accepted": len(accepted), "duplicates": len(duplicates),
                             "stale": len(stale), "sealed_frozen": len(sealed_frozen)}}
        # Cache/index reset is safe before commit; the next read rebuilds from
        # the committed state.
        self._reset_read_model(touched_shifts or None)
        return result

    # ------------------------------------------------------------ readback

    def readback(self, actor, shift_id, depot=None):
        """Return the ordered candidate list and exact total for one key."""
        require_actor(actor, "search")
        shift_id = clean_identifier(shift_id, "shift_id", 120)
        if depot is not None:
            depot = clean_identifier(depot, "depot", 120)
        self._lock.acquire()
        try:
            shift = self._load_shift(shift_id)
            if shift is None:
                raise Missing(f"Unknown shift: {shift_id}")
            if shift["status"] == store.STATUS_SEALED:
                return self._sealed_readback(shift, depot)
            basis = shift["attribution"] or BASIS_ARRIVAL
            decided = shift["attribution"] is not None
            if depot is not None:
                with self.store.transaction() as db:
                    rows = store.readback_group_rows(db, shift, depot, basis)
                total = total_mm(rows)
                return build_result(shift=shift, depot=depot, entries=rows, total=total,
                                    basis=basis, decided=decided)
            with self.store.transaction() as db:
                depots = store.shift_depots(db, shift_id)
                sections = {}
                grand_total = 0
                for dep in depots:
                    rows = store.readback_group_rows(db, shift, dep, basis)
                    total = total_mm(rows)
                    sections[dep] = build_result(shift=shift, depot=dep, entries=rows,
                                                total=total, basis=basis, decided=decided)
                    grand_total += total
            return {"kind": "shift_readback_bundle", "shift_id": shift_id,
                    "label": shift.get("label") or "", "basis": basis,
                    "attribution": basis, "batch_basis": basis,
                    "basis_decided": decided, "status": "open", "sealed": False,
                    "depots": sections, "depot_count": len(sections),
                    "total_remaining_mm": grand_total,
                    "total_remaining_m": meters_text(grand_total),
                    "total_remaining_meters": meters_float(grand_total),
                    "state_seq": shift.get("state_seq", 0)}
        finally:
            self._lock.release()

    def readback_summary(self, actor, shift_id, depot):
        """Lean contract readback: canonical order ids + exact total.

        This is the scale hot path (120k searches / 3M candidates): it returns
        the two things the handover needs — the short-first roll order and the
        exact millimetre total — without materializing per-roll JSON views.
        """
        require_actor(actor, "search")
        shift_id = clean_identifier(shift_id, "shift_id", 120)
        depot = clean_identifier(depot, "depot", 120)
        self._lock.acquire()
        try:
            index = self._get_index()
            shift = self._shift_cache.get(shift_id) or index.shifts.get(shift_id)
            if shift is None:
                shift = self._load_shift(shift_id)
            if shift is None:
                raise Missing(f"Unknown shift: {shift_id}")
            if shift["status"] == store.STATUS_SEALED:
                seal = self._seal_cache.get(shift_id)
                if seal is None:
                    with self.store.transaction() as db:
                        seal = store.get_seal(db, shift_id)
                    self._seal_cache[shift_id] = seal
                section = seal["bundle"]["depots"].get(depot)
                if section is None:
                    return {"kind": "shift_readback_summary", "shift_id": shift_id,
                            "depot": depot, "basis": seal["basis"], "sealed": True,
                            "seal_id": seal["seal_id"], "candidate_count": 0,
                            "order": [], "total_remaining_mm": 0,
                            "total_remaining_m": meters_text(0)}
                return {"kind": "shift_readback_summary", "shift_id": shift_id, "depot": depot,
                        "basis": seal["basis"], "sealed": True, "seal_id": seal["seal_id"],
                        "candidate_count": section["candidate_count"],
                        "order": list(section["order"]),
                        "total_remaining_mm": section["total_remaining_mm"],
                        "total_remaining_m": section["total_remaining_m"]}
            basis = shift["attribution"] or BASIS_ARRIVAL
            if basis == BASIS_ARRIVAL:
                order = list(index.order_ids(shift_id, depot))
                total = index.group_total(shift_id, depot)
                count = len(order)
            else:
                with self.store.transaction() as db:
                    rows = store.readback_group_rows(db, shift, depot, basis)
                rows = rank_entries(rows)
                order = [row["roll_id"] for row in rows]
                total = total_mm(rows)
                count = len(order)
            return {"kind": "shift_readback_summary", "shift_id": shift_id, "depot": depot,
                    "basis": basis, "sealed": False, "candidate_count": count,
                    "order": order, "total_remaining_mm": int(total),
                    "total_remaining_m": meters_text(int(total)),
                    "state_seq": shift.get("state_seq", 0)}
        finally:
            self._lock.release()

    def _sealed_readback(self, shift, depot):
        seal = self._seal_cache.get(shift["shift_id"])
        if seal is None:
            with self.store.transaction() as db:
                seal = store.get_seal(db, shift["shift_id"])
            if seal is None:  # pragma: no cover - status and seal are written together
                raise Conflict("Sealed shift has no snapshot")
            self._seal_cache[shift["shift_id"]] = seal
        bundle = seal["bundle"]
        if depot is None:
            return bundle
        section = bundle["depots"].get(depot)
        if section is None:
            return build_result(shift=shift, depot=depot, entries=[], total=0,
                                basis=seal["basis"], decided=True, sealed=True,
                                seal_id=seal["seal_id"], basis_override=seal["basis"])
        result = dict(section)
        result["status"] = store.STATUS_SEALED
        result["sealed"] = True
        result["seal_id"] = seal["seal_id"]
        result["basis"] = seal["basis"]
        result["attribution"] = seal["basis"]
        result["batch_basis"] = seal["basis"]
        return result

    # ------------------------------------------------------------ seal

    def seal(self, actor, payload):
        """Freeze the whole shift's current order and totals into a snapshot."""
        name = require_actor(actor, "publish")
        payload = payload if isinstance(payload, dict) else {}
        shift_id = clean_identifier(payload.get("shift_id"), "shift_id", 120)
        note = str(payload.get("note") or "").strip()[:500]
        at = self.now_ms()
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                shift = store.get_shift(db, shift_id)
                if shift is None:
                    raise Missing(f"Unknown shift: {shift_id}")
                if shift["status"] == store.STATUS_SEALED:
                    raise Conflict("Shift is already sealed",
                                   details={"seal_id": shift["seal_id"]})
                basis = shift["attribution"] or BASIS_ARRIVAL
                rows = store.head_rows_for_shift(db, shift_id)
                depots = {}
                grand_total = 0
                for depot in sorted({r["depot"] for r in rows}):
                    depot_rows = [r for r in rows if r["depot"] == depot]
                    chosen, total = resolve_window_entries(depot_rows, shift, basis)
                    result = build_result(shift=shift, depot=depot, entries=chosen, total=total,
                                          basis=basis, decided=shift["attribution"] is not None)
                    result.pop("kind", None)
                    depots[depot] = result
                    grand_total += total
                seal_id = "SEAL-" + uuid.uuid4().hex[:16]
                bundle = {"kind": "shift_seal_bundle", "shift_id": shift_id,
                           "label": shift.get("label") or "", "seal_id": seal_id,
                           "sealed_at_ms": at, "sealed_at": epoch_ms_to_iso(at),
                           "actor": name, "note": note, "basis": basis,
                           "attribution": basis, "batch_basis": basis,
                           "basis_decided": bool(shift["attribution"]),
                           "status": store.STATUS_SEALED, "sealed": True,
                           "depots": depots, "depot_count": len(depots),
                           "total_remaining_mm": grand_total,
                           "total_remaining_m": meters_text(grand_total),
                           "total_remaining_meters": meters_float(grand_total)}
                store.insert_seal(db, seal_id=seal_id, shift_id=shift_id, actor=name, note=note,
                                  sealed_at_ms=at, basis=basis, payload=bundle)
                journal.append(db, name, "shift_seal", None,
                               {"shift_id": shift_id, "seal_id": seal_id,
                                "depots": len(depots), "total_remaining_mm": grand_total})
                seal_row = store.get_seal(db, shift_id)
            self._seal_cache[shift_id] = seal_row
            self._reset_read_model([shift_id])
            return bundle
        finally:
            self._lock.release()

    # ------------------------------------------------------------ versions

    def publish_version(self, actor, payload):
        """换版: materialize the current open-shift state as a named version."""
        name = require_actor(actor, "publish")
        payload = payload if isinstance(payload, dict) else {}
        reason = str(payload.get("reason") or payload.get("command") or "switch").strip()[:80]
        at = self.now_ms()
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                version = store.create_version(db, name, reason, at)
                journal.append(db, name, "shift_publish_version", version["version"],
                               {"reason": reason, "checksum": version["checksum"]})
            return {"version": version["version"], "reason": reason,
                    "checksum": version["checksum"], "event_water": version["event_water"],
                    "created_at_ms": version["created_at_ms"]}
        finally:
            self._lock.release()

    def rollback(self, actor, payload):
        """回滚: restore open-shift head state from an existing version."""
        name = require_actor(actor, "publish")
        payload = payload if isinstance(payload, dict) else {}
        target = integer(payload.get("target_version") or payload.get("target_generation"),
                         "target_version", 1)
        at = self.now_ms()
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                target_version = store.restore_version_head(db, target, at)
                if target_version is None:
                    raise Missing(f"Shift version {target} does not exist")
                new_version = store.create_version(db, name, f"rollback->{target}", at)
                journal.append(db, name, "shift_rollback", new_version["version"],
                                {"target_version": target,
                                 "checksum": new_version["checksum"]})
            self._reset_read_model()
            return {"rolled_back_to": target, "version": new_version["version"],
                    "reason": new_version["reason"], "checksum": new_version["checksum"]}
        finally:
            self._lock.release()

    def versions(self, actor):
        require_actor(actor, "search")
        with self.store.transaction() as db:
            return {"versions": store.list_versions(db), "live": store.live_version(db)}

    # ------------------------------------------------------------ unit audit

    def verify_units(self, actor, payload):
        """Compare a metre-fed batch against its millimetre re-check."""
        require_actor(actor, "search")
        payload = payload if isinstance(payload, dict) else {}
        metre_events = payload.get("metre_events") or payload.get("meters") or []
        mm_events = (payload.get("millimetre_events") or payload.get("mm_events")
                     or payload.get("millimeters") or [])
        if not isinstance(metre_events, list) or not isinstance(mm_events, list):
            raise BusinessError("Provide metre_events and millimetre_events lists")
        shift_id = payload.get("shift_id")
        depot = payload.get("depot")
        basis = payload.get("basis") or BASIS_ARRIVAL
        on_duty = parse_time_ms(payload.get("on_duty_at"), "on_duty_at") \
            if payload.get("on_duty_at") else None
        off_duty = parse_time_ms(payload.get("off_duty_at"), "off_duty_at") \
            if payload.get("off_duty_at") else None
        now = self.now_ms()
        metre_result = readback_records(metre_events, shift_id, depot, basis=basis,
                                        on_duty_at_ms=on_duty, off_duty_at_ms=off_duty, now_ms=now)
        mm_result = readback_records(mm_events, shift_id, depot, basis=basis,
                                     on_duty_at_ms=on_duty, off_duty_at_ms=off_duty, now_ms=now)
        order_match = metre_result["order"] == mm_result["order"]
        total_match = metre_result["total_remaining_mm"] == mm_result["total_remaining_mm"]
        per_roll = []
        mm_by_id = {item["roll_id"]: item for item in mm_result["candidates"]}
        for item in metre_result["candidates"]:
            other = mm_by_id.get(item["roll_id"])
            per_roll.append({"roll_id": item["roll_id"], "metre_mm": item["remaining_mm"],
                             "millimetre_mm": other["remaining_mm"] if other else None,
                             "match": bool(other and other["remaining_mm"] == item["remaining_mm"])})
        return {"order_match": order_match, "total_match": total_match,
                "unit_consistent": order_match and total_match
                and all(row["match"] for row in per_roll),
                "metre": {"order": metre_result["order"],
                          "total_remaining_mm": metre_result["total_remaining_mm"],
                          "total_remaining_m": metre_result["total_remaining_m"]},
                "millimetre": {"order": mm_result["order"],
                               "total_remaining_mm": mm_result["total_remaining_mm"],
                               "total_remaining_m": mm_result["total_remaining_m"]},
                "per_roll": per_roll}

    # ------------------------------------------------------------ scale loader

    def bulk_load(self, shifts, rows, *, batch_size=100_000):
        """Load a large fixture directly into shift tables (benchmark setup).

        ``shifts`` is an iterable of shift dicts (shift_id, on_duty_at_ms,
        off_duty_at_ms, attribution, label).  ``rows`` is an iterable of
        canonical tuples ``(shift_id, depot, roll_id, remaining_mm,
        measured_at_ms, seq, source_unit)``.  Returns counts.
        """
        shift_list = list(shifts)
        self._lock.acquire()
        try:
            with self.store.transaction(write=True) as db:
                for shift in shift_list:
                    db.execute(
                        "INSERT OR IGNORE INTO shift_batches(shift_id,label,on_duty_at_ms,"
                        "off_duty_at_ms,status,attribution,basis_decided_by,basis_note,"
                        "basis_decided_at_ms,created_at_ms,updated_at_ms) "
                        "VALUES (?,?,?,?, 'open', ?, 'bench', 'scale fixture', ?, ?, ?)",
                        (shift["shift_id"], shift.get("label", ""), shift["on_duty_at_ms"],
                         shift.get("off_duty_at_ms"),
                         shift.get("attribution") or BASIS_ARRIVAL,
                         shift.get("decided_at_ms", shift["on_duty_at_ms"]),
                         shift["on_duty_at_ms"], shift["on_duty_at_ms"]))
                count = 0
                batch = []

                def flush(batch_rows, base):
                    if not batch_rows:
                        return 0
                    db.executemany(
                        "INSERT OR REPLACE INTO shift_head(shift_id,depot,roll_id,"
                        "remaining_mm,source_unit,measured_at_ms,seq,event_no,event_id,"
                        "actor,withdrawn,updated_at_ms) VALUES (?,?,?,?,?,?,?,?,NULL,'bench',0,?)",
                        [(r[0], r[1], r[2], r[3], r[6], r[4], r[5], base + i + 1, r[4])
                         for i, r in enumerate(batch_rows)])
                    return len(batch_rows)

                for row in rows:
                    batch.append(row)
                    if len(batch) >= batch_size:
                        count += flush(batch, count)
                        batch.clear()
                count += flush(batch, count)
            self._reset_read_model()
            return {"shifts": len(shift_list), "candidates": count}
        finally:
            self._lock.release()
