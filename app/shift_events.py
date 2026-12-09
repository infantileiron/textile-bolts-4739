"""Parsing and canonical normalization of shift candidate events.

An event is one measurement of a backing-liner roll for a shift/depot batch.
Warehouse feeds may express remaining length in metres (``remaining_m`` /
``length_m``, possibly decimal strings or floats); stage re-checks use whole
millimetres (``remaining_mm`` / ``length_mm``).  Everything is normalized to
integer millimetres here so downstream ordering and totals are unit-proof.
"""

from __future__ import annotations

from app.errors import BusinessError
from app.shift_units import (
    UNIT_MM, UNIT_M, LengthError, parse_time_ms, to_mm,
)


def clean_identifier(value, name, maximum=120):
    if isinstance(value, bool):
        raise BusinessError(f"{name} must be a string")
    if isinstance(value, int):
        value = str(value)
    if not isinstance(value, str):
        raise BusinessError(f"{name} must be a string")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > maximum:
        raise BusinessError(f"{name} must have 1–{maximum} characters")
    if any(ord(ch) < 32 for ch in cleaned):
        raise BusinessError(f"{name} contains a control character")
    return cleaned


def parse_length(raw):
    """Return ``(remaining_mm, source_unit)`` from the supported length fields."""
    if "remaining_mm" in raw and raw["remaining_mm"] is not None:
        try:
            mm = to_mm(raw["remaining_mm"], UNIT_MM, name="remaining_mm")
        except LengthError as error:
            raise BusinessError(str(error)) from error
        return mm, UNIT_MM
    if "length_mm" in raw and raw["length_mm"] is not None:
        try:
            mm = to_mm(raw["length_mm"], UNIT_MM, name="length_mm")
        except LengthError as error:
            raise BusinessError(str(error)) from error
        return mm, UNIT_MM
    if "remaining_m" in raw and raw["remaining_m"] is not None:
        try:
            mm = to_mm(raw["remaining_m"], UNIT_M, name="remaining_m")
        except LengthError as error:
            raise BusinessError(str(error)) from error
        return mm, UNIT_M
    if "length_m" in raw and raw["length_m"] is not None:
        try:
            mm = to_mm(raw["length_m"], UNIT_M, name="length_m")
        except LengthError as error:
            raise BusinessError(str(error)) from error
        return mm, UNIT_M
    if "remaining" in raw and raw["remaining"] is not None:
        unit = raw.get("unit") or raw.get("length_unit")
        if unit is None:
            raise BusinessError("remaining requires a unit ('m' or 'mm')")
        try:
            mm = to_mm(raw["remaining"], unit, name="remaining")
        except LengthError as error:
            raise BusinessError(str(error)) from error
        canonical_unit = UNIT_MM if str(unit).strip().lower() in {"mm", "millimeter", "millimeters",
                                                                  "millimetre", "millimetres", "毫米"} else UNIT_M
        return mm, canonical_unit
    raise BusinessError("Event requires remaining_mm, remaining_m (or remaining + unit)")


def _first(raw, names):
    for name in names:
        if name in raw and raw[name] is not None:
            return raw[name]
    return None


def parse_event(raw, *, default_shift_id=None, now_ms=None):
    """Validate one inbound event and return its canonical normalized form."""
    if not isinstance(raw, dict):
        raise BusinessError("Each candidate event must be an object")
    shift_id = clean_identifier(
        _first(raw, ("shift_id", "shift", "shift_no", "batch_id")) or default_shift_id,
        "shift_id")
    depot = clean_identifier(
        _first(raw, ("depot", "warehouse", "pickup_depot", "pickup_warehouse",
                     "warehouse_id", "depot_id", "store")),
        "depot")
    roll_id = clean_identifier(
        _first(raw, ("roll_id", "roll", "roll_no", "bolt_id", "bolt", "candidate_id", "id")),
        "roll_id", maximum=80)
    remaining_mm, source_unit = parse_length(raw)

    measured_raw = _first(raw, ("measured_at", "remeasured_at", "remeasure_at",
                               "measured_at_ms", "remeasure_time", "measure_time"))
    try:
        measured_at_ms = parse_time_ms(measured_raw, "measured_at") if measured_raw is not None else now_ms
    except LengthError as error:
        raise BusinessError(str(error)) from error
    if measured_at_ms is None:
        raise BusinessError("measured_at is required (or provide a clock)")

    received_raw = _first(raw, ("received_at", "received_at_ms", "ingested_at", "recorded_at"))
    try:
        received_at_ms = parse_time_ms(received_raw, "received_at") if received_raw is not None else now_ms
    except LengthError as error:
        raise BusinessError(str(error)) from error
    if received_at_ms is None:
        received_at_ms = measured_at_ms

    seq_raw = _first(raw, ("seq", "sequence", "version_seq"))
    seq = 1
    if seq_raw is not None:
        if type(seq_raw) is not int or not 1 <= seq_raw <= 2 ** 31 - 1:
            raise BusinessError("seq must be an integer from 1 through 2147483647")
        seq = seq_raw

    event_id = _first(raw, ("event_id", "event_key", "idempotency_id", "record_id"))
    if event_id is not None:
        event_id = clean_identifier(event_id, "event_id", maximum=96)

    actor = raw.get("actor") or raw.get("operator") or ""
    if not isinstance(actor, str) or len(actor) > 80 or any(ord(ch) < 32 for ch in actor):
        raise BusinessError("actor must be a string of at most 80 characters")

    withdrawn = raw.get("withdrawn", False)
    if type(withdrawn) is not bool:
        raise BusinessError("withdrawn must be a boolean")

    return {
        "shift_id": shift_id,
        "depot": depot,
        "roll_id": roll_id,
        "remaining_mm": remaining_mm,
        "source_unit": source_unit,
        "measured_at_ms": int(measured_at_ms),
        "received_at_ms": int(received_at_ms),
        "seq": seq,
        "event_id": event_id,
        "actor": actor,
        "withdrawn": withdrawn,
        "payload": dict(raw),
    }


def content_fingerprint(event):
    """Canonical content used to detect same-sequence conflicting writes."""
    return (event["remaining_mm"], event["source_unit"], event["measured_at_ms"],
            event["withdrawn"])
