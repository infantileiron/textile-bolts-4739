"""Compact in-memory read model for scale readback.

The system of record is SQLite (``app.shift_store``); this index is a
rebuildable, process-local acceleration structure for the hot contract path
(``readback_summary``): for every ``(shift_id, depot)`` group it keeps the
canonical short-first roll order and the exact total.

Three million rows are packed into preallocated typed ``array`` columns and a
shared UTF-8 roll-id arena instead of millions of Python dicts/strings; the
build streams the covering-ordered scan in small batches so peak RSS stays
around 120–140 MiB.  Full per-candidate views and the remeasure-time basis are
served from SQLite by the service (small / rare paths).
"""

from __future__ import annotations

from array import array
from collections import namedtuple
import sys

Group = namedtuple("Group", ["start", "end", "total_mm"])


class ShiftReadbackIndex:
    """Compact sorted index over current (non-withdrawn) shift head rows."""

    def __init__(self, state_seq=0, row_count=0):
        self.state_seq = int(state_seq)
        n = int(row_count)
        # Preallocated columns; row i corresponds to scan position i.
        self.mm = array("q", [0]) * n        # remaining millimetres (canonical)
        self.roll_off = array("I", [0]) * n  # offset into roll arena
        self.roll_len = array("H", [0]) * n  # UTF-8 byte length of roll id
        self.roll_arena = bytearray()
        # (shift_id, depot) -> Group into the columns
        self.groups = {}
        # shift_id -> [depot, ...] in first-seen order
        self.shift_depots = {}
        # shift_id -> shift_batches row (hot attribution/window metadata)
        self.shifts = {}
        # Streaming build cursors.
        self._current_key = None
        self._group_start = 0
        self._group_total = 0
        self._rows = 0

    # ------------------------------------------------------------ build

    @classmethod
    def from_store(cls, store, state_seq=0, batch_size=5_000):
        """Stream the ordered head scan into a compact index."""
        with store.transaction() as db:
            row_count = db.execute(
                "SELECT COUNT(*) FROM shift_head WHERE withdrawn=0").fetchone()[0]
            index = cls(state_seq=state_seq, row_count=row_count)
            for row in db.execute("SELECT * FROM shift_batches"):
                index.shifts[row["shift_id"]] = dict(row)

            sql = (
                "SELECT shift_id, depot, roll_id, remaining_mm FROM shift_head "
                "WHERE withdrawn=0 ORDER BY shift_id, depot, remaining_mm, roll_id"
            )
            cursor = db.execute(sql)
            i = 0
            while True:
                batch = cursor.fetchmany(batch_size)
                if not batch:
                    break
                for row in batch:
                    s, d, r, mm = row[0], row[1], row[2], row[3]
                    key = (sys.intern(s), sys.intern(d))
                    if index._current_key != key:
                        if index._current_key is not None:
                            index._close_group(index._current_key[0], index._current_key[1],
                                               index._group_start, i, index._group_total)
                        index._current_key = key
                        index._group_start = i
                        index._group_total = 0
                    index.mm[i] = int(mm)
                    data = r.encode("utf-8")
                    offset = len(index.roll_arena)
                    index.roll_arena.extend(data)
                    index.roll_off[i] = offset
                    index.roll_len[i] = len(data)
                    index._group_total += int(mm)
                    i += 1
            if index._current_key is not None:
                index._close_group(index._current_key[0], index._current_key[1],
                                   index._group_start, i, index._group_total)
            index._rows = i
        return index

    def _close_group(self, shift_id, depot, start, end, total_mm):
        self.groups[(shift_id, depot)] = Group(start, end, total_mm)
        self.shift_depots.setdefault(shift_id, []).append(depot)

    # ------------------------------------------------------------ read

    def roll_text(self, row_index: int) -> str:
        offset = self.roll_off[row_index]
        length = self.roll_len[row_index]
        return bytes(self.roll_arena[offset:offset + length]).decode("utf-8")

    def order_ids(self, shift_id, depot):
        """Canonical short-first roll ids for one arrival-basis group."""
        group = self.groups.get((shift_id, depot))
        if group is None:
            return ()
        start, end, _ = group
        arena = self.roll_arena
        offs = self.roll_off
        lens = self.roll_len
        return tuple(bytes(arena[offs[i]:offs[i] + lens[i]]).decode("utf-8")
                     for i in range(start, end))

    def group_total(self, shift_id, depot):
        group = self.groups.get((shift_id, depot))
        return group.total_mm if group else 0

    def stats(self):
        return {"candidate_rows": self._rows, "groups": len(self.groups),
                "roll_arena_bytes": len(self.roll_arena)}
