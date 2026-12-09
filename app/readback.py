"""Compatibility facade for the shift readback feature.

The canonical implementation lives in :mod:`app.shift_readback`; this module
re-exports the public surface under the shorter ``app.readback`` name and
the unit helpers under their expected names.
"""

from app.shift_readback import (
    ShiftReadbackService,
    build_result,
    readback_records,
    require_actor,
    resolve_window_entries,
)
from app.shift_store import BASIS_ARRIVAL, BASIS_REMEASURE, BASIS_CHOICES, STATUS_OPEN, STATUS_SEALED
from app.shift_units import (
    MAX_MM,
    UNIT_MM,
    UNIT_M,
    LengthError,
    candidate_view,
    epoch_ms_to_iso,
    meters_float,
    meters_text,
    order_key,
    parse_time_ms,
    rank_entries,
    to_mm,
    total_mm,
)
from app.shift_index import ShiftReadbackIndex

ReadbackService = ShiftReadbackService
ShiftReadback = ShiftReadbackService


def normalize_length_mm(value, unit=None):
    """Convenience wrapper around :func:`app.shift_units.to_mm`."""
    return to_mm(value, unit)


def readback(records, shift_id=None, depot=None, **kwargs):
    """Functional readback over raw records (see :func:`readback_records`)."""
    return readback_records(records, shift_id, depot, **kwargs)


__all__ = [
    "ShiftReadbackService", "ReadbackService", "ShiftReadback",
    "ShiftReadbackIndex", "build_result", "readback_records", "readback",
    "require_actor", "resolve_window_entries", "normalize_length_mm",
    "to_mm", "meters_text", "meters_float", "order_key", "rank_entries",
    "total_mm", "candidate_view", "parse_time_ms", "epoch_ms_to_iso",
    "BASIS_ARRIVAL", "BASIS_REMEASURE", "BASIS_CHOICES",
    "STATUS_OPEN", "STATUS_SEALED", "UNIT_MM", "UNIT_M", "MAX_MM", "LengthError",
]
