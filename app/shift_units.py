"""Exact length normalization for shift backing-liner readback.

The warehouse records remaining length in metres while the stage crew re-checks
the same rolls in millimetres.  Floating point conversion (``1.005 * 1000`` is
``1004.9999999999999``) makes near-equal short rolls swap order and makes summed
totals come up short.  Every canonical value in this subsystem is an integer
number of millimetres; metres are only ever rendered from that integer with
exact decimal formatting.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
import math
import re

MILLIMETERS_PER_METER = 1000

UNIT_MM = "mm"
UNIT_M = "m"

# Canonical unit names accepted on inbound records.
_UNIT_ALIASES = {
    "mm": UNIT_MM, "millimeter": UNIT_MM, "millimeters": UNIT_MM,
    "millimetre": UNIT_MM, "millimetres": UNIT_MM, "毫米": UNIT_MM,
    "m": UNIT_M, "meter": UNIT_M, "meters": UNIT_M,
    "metre": UNIT_M, "metres": UNIT_M, "米": UNIT_M,
    "cm": "cm", "centimeter": "cm", "centimeters": "cm",
    "centimetre": "cm", "centimetres": "cm", "厘米": "cm",
}

_NUMBER_RE = re.compile(r"^\s*([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)\s*"
                        r"(mm|m|cm|毫米|米|厘米|millimeters?|millimetres?|meters?|metres?|centimeters?|centimetres?)?\s*$",
                        re.IGNORECASE)

MAX_MM = 10 ** 12  # one million metres, far beyond any stage roll


class LengthError(ValueError):
    """A length value cannot be represented exactly in whole millimetres."""


def normalize_unit(unit):
    if unit is None:
        return None
    if not isinstance(unit, str):
        raise LengthError("unit must be a string")
    key = unit.strip().lower()
    try:
        return _UNIT_ALIASES[key]
    except KeyError as error:
        raise LengthError(f"Unknown length unit: {unit!r}") from error


def _decimal_from_number(value):
    if isinstance(value, bool):
        raise LengthError("Length must be a number, not a boolean")
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise LengthError("Length must be finite")
        # str(float) is the shortest decimal that round-trips; this recovers the
        # recorder's intended decimal (12.34 instead of 12.3400000000000009).
        return Decimal(str(value))
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise LengthError("Length must be finite")
        return value
    if isinstance(value, str):
        text = value.strip()
        match = _NUMBER_RE.match(text)
        if not match:
            raise LengthError(f"Unrecognized length: {value!r}")
        number_text, suffix = match.group(1), match.group(2)
        return Decimal(number_text), normalize_unit(suffix) if suffix else None
    raise LengthError(f"Unsupported length value type: {type(value).__name__}")


def to_mm(value, unit=None, *, name="remaining", allow_sub_mm=False):
    """Convert a metres/millimetres/centimetres measurement to exact integer mm.

    Raises :class:`LengthError` (a ``ValueError``) for non-finite values,
    negative lengths or metre values with sub-millimetre precision unless
    ``allow_sub_mm`` is set (in which case the value is rounded to nearest mm
    only as a last resort — the readback pipeline never uses that path).
    """
    parsed = _decimal_from_number(value)
    if isinstance(parsed, tuple):  # pragma: no cover - _decimal_from_number returns tuple only for strings
        decimal_value, suffix_unit = parsed
        unit = suffix_unit or unit
    else:
        decimal_value = parsed
    canonical_unit = normalize_unit(unit) if unit is not None else None
    if canonical_unit is None:
        # Plain numeric values arriving through the remaining_mm field are mm;
        # callers that know they have metres pass unit="m" explicitly.
        canonical_unit = UNIT_MM
    factor = {UNIT_MM: 1, UNIT_M: MILLIMETERS_PER_METER, "cm": 10}[canonical_unit]
    mm_decimal = decimal_value * factor
    if mm_decimal < 0:
        raise LengthError(f"{name} must not be negative")
    integral = mm_decimal == mm_decimal.to_integral_value()
    if not integral:
        if allow_sub_mm:
            mm = int(mm_decimal.to_integral_value(rounding="ROUND_HALF_UP"))
        else:
            raise LengthError(
                f"{name}={value!r} {unit or canonical_unit} has sub-millimetre precision; "
                "report whole millimetres or metres with at most 3 decimal places")
    else:
        mm = int(mm_decimal)
    if mm > MAX_MM:
        raise LengthError(f"{name} exceeds the supported range")
    return mm


def meters_text( mm):
    """Render whole millimetres as an exact fixed-3-decimal metre string."""
    mm = int(mm)
    if mm < 0:
        raise LengthError("Cannot render negative millimetres as metres")
    whole, frac = divmod(mm, MILLIMETERS_PER_METER)
    return f"{whole}.{frac:03d}"


def meters_float(mm):
    """Convenience numeric metres value (rounded to the millimetre)."""
    return round(int(mm) / MILLIMETERS_PER_METER, 3)


def order_key(remaining_mm, roll_id):
    """Canonical ranking key: shortest remaining first, roll id as tie-break.

    The tie-break is part of the contract: equal-length rolls get one global,
    unit-independent order so a metre-fed batch and its millimetre re-check
    produce byte-identical orderings.
    """
    return (int(remaining_mm), str(roll_id))


def rank_entries(entries):
    """Return entries sorted by ``(remaining_mm, roll_id)`` ascending.

    Each entry must expose ``roll_id`` and ``remaining_mm`` (mapping or object).
    The input is not mutated.
    """
    def key(entry):
        if isinstance(entry, dict):
            return order_key(entry["remaining_mm"], entry["roll_id"])
        return order_key(entry.remaining_mm, entry.roll_id)
    return sorted(entries, key=key)


def total_mm(entries):
    """Exact integer sum of remaining millimetres (no float accumulation)."""
    total = 0
    for entry in entries:
        if isinstance(entry, dict):
            total += int(entry["remaining_mm"])
        else:
            total += int(entry.remaining_mm)
    return total


def candidate_view(*, roll_id, remaining_mm, source_unit=None,
                  measured_at_ms=None, seq=None, event_id=None, actor=None):
    """Build the stable JSON-facing candidate representation."""
    mm = int(remaining_mm)
    view = {
        "roll_id": str(roll_id),
        "id": str(roll_id),
        "remaining_mm": mm,
        "remaining_m": meters_text(mm),
        "remaining_meters": meters_float(mm),
        "length_mm": mm,
        "length_m": meters_text(mm),
        "source_unit": source_unit or UNIT_MM,
    }
    if measured_at_ms is not None:
        view["measured_at_ms"] = int(measured_at_ms)
        view["measured_at"] = epoch_ms_to_iso(int(measured_at_ms))
    if seq is not None:
        view["seq"] = int(seq)
    if event_id:
        view["event_id"] = event_id
    if actor:
        view["actor"] = actor
    return view


def epoch_ms_to_iso(value_ms):
    """UTC ISO-8601 rendering with millisecond precision and ``Z`` suffix."""
    from datetime import datetime, timezone
    seconds, millis = divmod(int(value_ms), 1000)
    return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{millis:03d}Z"


def parse_time_ms(value, name="time"):
    """Parse an epoch-millis int, epoch-seconds number or ISO-8601 string to ms."""
    from datetime import datetime, timezone
    if value is None:
        return None
    if isinstance(value, bool):
        raise LengthError(f"{name} must be a timestamp, not a boolean")
    if isinstance(value, int):
        # Values below 10^11 are epoch seconds (year ~5138 in ms is 1.7e12).
        return value * 1000 if abs(value) < 10 ** 11 else value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise LengthError(f"{name} must be finite")
        return int(round(value * 1000)) if abs(value) < 10 ** 11 else int(round(value))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise LengthError(f"{name} must not be empty")
        if re.fullmatch(r"[+-]?\d+", text):
            return parse_time_ms(int(text), name)
        candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError as error:
            raise LengthError(f"{name} is not a valid timestamp: {value!r}") from error
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1000)
    raise LengthError(f"Unsupported timestamp type for {name}: {type(value).__name__}")
