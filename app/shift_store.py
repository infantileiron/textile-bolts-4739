"""SQLite persistence for shift-based backing-liner readback.

All tables are created with ``CREATE TABLE IF NOT EXISTS`` on every open so the
subsystem coexists with the catalog schema in the same database file and does
not depend on ``PRAGMA user_version``.
"""

from __future__ import annotations

import json
import time

from app.jsoncodec import dump, load

BASIS_ARRIVAL = "arrival_at"   # 按到班时刻（班次到岗批次）归批
BASIS_REMEASURE = "remeasure_at"  # 按复尺时刻所在班次时段归批
BASIS_CHOICES = (BASIS_ARRIVAL, BASIS_REMEASURE)

STATUS_OPEN = "open"
STATUS_SEALED = "sealed"

SCHEMA = """
CREATE TABLE IF NOT EXISTS shift_batches (
    shift_id TEXT PRIMARY KEY,
    label TEXT NOT NULL DEFAULT '',
    on_duty_at_ms INTEGER NOT NULL,
    off_duty_at_ms INTEGER,
    status TEXT NOT NULL DEFAULT 'open' CHECK(status IN ('open','sealed')),
    attribution TEXT CHECK(attribution IS NULL OR attribution IN ('arrival_at','remeasure_at')),
    basis_decided_by TEXT,
    basis_note TEXT NOT NULL DEFAULT '',
    basis_decided_at_ms INTEGER,
    sealed_at_ms INTEGER,
    seal_id TEXT,
    state_seq INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shift_handover_decisions (
    decision_no INTEGER PRIMARY KEY AUTOINCREMENT,
    shift_id TEXT NOT NULL REFERENCES shift_batches(shift_id),
    basis TEXT NOT NULL CHECK(basis IN ('arrival_at','remeasure_at')),
    actor TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    decided_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS shift_decisions_shift ON shift_handover_decisions(shift_id, decision_no);
CREATE TABLE IF NOT EXISTS shift_events (
    event_no INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE,
    shift_id TEXT NOT NULL,
    depot TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    remaining_mm INTEGER NOT NULL CHECK(remaining_mm >= 0),
    source_unit TEXT NOT NULL CHECK(source_unit IN ('m','mm')),
    measured_at_ms INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    seq INTEGER NOT NULL CHECK(seq >= 1),
    actor TEXT NOT NULL DEFAULT '',
    withdrawn INTEGER NOT NULL DEFAULT 0 CHECK(withdrawn IN (0,1)),
    sealed_ignored INTEGER NOT NULL DEFAULT 0 CHECK(sealed_ignored IN (0,1)),
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS shift_events_roll ON shift_events(shift_id, depot, roll_id, seq, event_no);
CREATE INDEX IF NOT EXISTS shift_events_measured ON shift_events(measured_at_ms);
CREATE TABLE IF NOT EXISTS shift_head (
    shift_id TEXT NOT NULL,
    depot TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    remaining_mm INTEGER NOT NULL CHECK(remaining_mm >= 0),
    source_unit TEXT NOT NULL CHECK(source_unit IN ('m','mm')),
    measured_at_ms INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    event_no INTEGER NOT NULL,
    event_id TEXT,
    actor TEXT NOT NULL DEFAULT '',
    withdrawn INTEGER NOT NULL DEFAULT 0 CHECK(withdrawn IN (0,1)),
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (shift_id, depot, roll_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS shift_head_group
    ON shift_head(shift_id, depot, withdrawn, remaining_mm, roll_id);
CREATE INDEX IF NOT EXISTS shift_head_depot_time
    ON shift_head(depot, withdrawn, measured_at_ms);
CREATE TABLE IF NOT EXISTS shift_seals (
    seal_id TEXT PRIMARY KEY,
    shift_id TEXT NOT NULL UNIQUE REFERENCES shift_batches(shift_id),
    actor TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    sealed_at_ms INTEGER NOT NULL,
    basis TEXT NOT NULL CHECK(basis IN ('arrival_at','remeasure_at')),
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shift_versions (
    version INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    event_water INTEGER NOT NULL,
    checksum TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS shift_version_rows (
    version INTEGER NOT NULL REFERENCES shift_versions(version),
    shift_id TEXT NOT NULL,
    depot TEXT NOT NULL,
    roll_id TEXT NOT NULL,
    remaining_mm INTEGER NOT NULL,
    source_unit TEXT NOT NULL,
    measured_at_ms INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    withdrawn INTEGER NOT NULL,
    PRIMARY KEY (version, shift_id, depot, roll_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS shift_version_rows_group
    ON shift_version_rows(version, shift_id, depot, withdrawn, remaining_mm, roll_id);
CREATE TABLE IF NOT EXISTS shift_live (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    version INTEGER REFERENCES shift_versions(version)
);
"""


def now_ms(clock=None):
    return int(clock() * 1000) if clock else int(time.time() * 1000)


def ensure_schema(db):
    for statement in SCHEMA.split(";"):
        if statement.strip():
            db.execute(statement)


# ---------------------------------------------------------------- shifts

def get_shift(db, shift_id):
    row = db.execute("SELECT * FROM shift_batches WHERE shift_id=?", (shift_id,)).fetchone()
    return dict(row) if row else None


def list_shifts(db):
    return [dict(row) for row in db.execute(
        "SELECT * FROM shift_batches ORDER BY created_at_ms, shift_id")]


def insert_shift(db, *, shift_id, label, on_duty_at_ms, off_duty_at_ms,
                 attribution, actor, note, decided_at_ms, created_at_ms):
    db.execute(
        "INSERT INTO shift_batches(shift_id,label,on_duty_at_ms,off_duty_at_ms,status,"
        "attribution,basis_decided_by,basis_note,basis_decided_at_ms,created_at_ms,updated_at_ms) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (shift_id, label, on_duty_at_ms, off_duty_at_ms, STATUS_OPEN,
         attribution, actor if attribution else None, note or "",
         decided_at_ms if attribution else None, created_at_ms, created_at_ms))
    if attribution:
        db.execute(
            "INSERT INTO shift_handover_decisions(shift_id,basis,actor,note,decided_at_ms) "
            "VALUES (?,?,?,?,?)", (shift_id, attribution, actor, note or "", decided_at_ms))


def add_decision(db, shift_id, basis, actor, note, decided_at_ms):
    db.execute(
        "INSERT INTO shift_handover_decisions(shift_id,basis,actor,note,decided_at_ms) "
        "VALUES (?,?,?,?,?)", (shift_id, basis, actor, note, decided_at_ms))
    db.execute(
        "UPDATE shift_batches SET attribution=?, basis_decided_by=?, basis_note=?, "
        "basis_decided_at_ms=?, updated_at_ms=? WHERE shift_id=?",
        (basis, actor, note or "", decided_at_ms, decided_at_ms, shift_id))


def decisions(db, shift_id):
    return [dict(row) for row in db.execute(
        "SELECT * FROM shift_handover_decisions WHERE shift_id=? ORDER BY decision_no", (shift_id,))]


def bump_state(db, shift_id, at_ms):
    db.execute("UPDATE shift_batches SET state_seq=state_seq+1, updated_at_ms=? WHERE shift_id=?",
               (at_ms, shift_id))
    return db.execute("SELECT state_seq FROM shift_batches WHERE shift_id=?", (shift_id,)).fetchone()[0]


# ---------------------------------------------------------------- events/head

def insert_event(db, event):
    """Insert an append-only event. Returns (event_no, duplicated)."""
    try:
        cur = db.execute(
            "INSERT INTO shift_events(event_id,shift_id,depot,roll_id,remaining_mm,source_unit,"
            "measured_at_ms,received_at_ms,seq,actor,withdrawn,sealed_ignored,payload) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (event["event_id"], event["shift_id"], event["depot"], event["roll_id"],
             event["remaining_mm"], event["source_unit"], event["measured_at_ms"],
             event["received_at_ms"], event["seq"], event["actor"],
             1 if event["withdrawn"] else 0, 1 if event.get("sealed_ignored") else 0,
             dump(event["payload"])))
        return cur.lastrowid, False
    except Exception as error:
        # UNIQUE(event_id) replay: fetch the original event and compare content.
        if getattr(error, "sqlite_errorname", "") == "UNIQUE_CONSTRAINT_FAILED" or "UNIQUE" in str(error):
            row = db.execute("SELECT * FROM shift_events WHERE event_id=?", (event["event_id"],)).fetchone()
            if row is not None:
                return row["event_no"], True
        raise


def get_event_by_id(db, event_id):
    row = db.execute("SELECT * FROM shift_events WHERE event_id=?", (event_id,)).fetchone()
    return dict(row) if row else None


def head_row(db, shift_id, depot, roll_id):
    row = db.execute(
        "SELECT * FROM shift_head WHERE shift_id=? AND depot=? AND roll_id=?",
        (shift_id, depot, roll_id)).fetchone()
    return dict(row) if row else None


def upsert_head(db, row):
    db.execute(
        "INSERT INTO shift_head(shift_id,depot,roll_id,remaining_mm,source_unit,measured_at_ms,"
        "seq,event_no,event_id,actor,withdrawn,updated_at_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(shift_id,depot,roll_id) DO UPDATE SET remaining_mm=excluded.remaining_mm,"
        "source_unit=excluded.source_unit,measured_at_ms=excluded.measured_at_ms,seq=excluded.seq,"
        "event_no=excluded.event_no,event_id=excluded.event_id,actor=excluded.actor,"
        "withdrawn=excluded.withdrawn,updated_at_ms=excluded.updated_at_ms",
        (row["shift_id"], row["depot"], row["roll_id"], row["remaining_mm"], row["source_unit"],
         row["measured_at_ms"], row["seq"], row["event_no"], row.get("event_id"), row.get("actor", ""),
         1 if row["withdrawn"] else 0, row["updated_at_ms"]))


def max_seq(db, shift_id, depot, roll_id):
    row = db.execute(
        "SELECT COALESCE(MAX(seq),0) AS m FROM shift_events WHERE shift_id=? AND depot=? AND roll_id=?",
        (shift_id, depot, roll_id)).fetchone()
    return row["m"]


def all_head_rows(db, include_withdrawn=False):
    sql = ("SELECT shift_id,depot,roll_id,remaining_mm,source_unit,measured_at_ms,seq,event_no,"
           "event_id,actor,withdrawn FROM shift_head")
    if not include_withdrawn:
        sql += " WHERE withdrawn=0"
    sql += " ORDER BY shift_id,depot,remaining_mm,roll_id"
    return [dict(row) for row in db.execute(sql)]


def head_rows_for_shift(db, shift_id, include_withdrawn=False):
    sql = "SELECT * FROM shift_head WHERE shift_id=?"
    if not include_withdrawn:
        sql += " AND withdrawn=0"
    sql += " ORDER BY depot,remaining_mm,roll_id"
    return [dict(row) for row in db.execute(sql, (shift_id,))]


def shift_depots(db, shift_id):
    return [row[0] for row in db.execute(
        "SELECT DISTINCT depot FROM shift_head WHERE shift_id=? AND withdrawn=0 ORDER BY depot",
        (shift_id,))]


def readback_group_rows(db, shift, depot, basis):
    """Full canonical candidate rows for one shift+depot under the basis.

    The arrival convention binds records to the shift batch; the remeasure
    convention keeps only measurements whose ``measured_at`` falls inside the
    shift duty window.  Rows are returned in canonical ``(mm, roll_id)`` order.
    """
    sid = shift["shift_id"]
    if basis == BASIS_REMEASURE and shift.get("on_duty_at_ms"):
        lo = int(shift["on_duty_at_ms"])
        hi = shift.get("off_duty_at_ms")
        sql = ("SELECT * FROM shift_head WHERE shift_id=? AND depot=? AND withdrawn=0 "
               "AND measured_at_ms>=?")
        params = [sid, depot, lo]
        if hi is not None:
            sql += " AND measured_at_ms<?"
            params.append(int(hi))
        sql += " ORDER BY remaining_mm, roll_id"
        rows = [dict(row) for row in db.execute(sql, params)]
        # Defensive collapse if the same roll has several batch bindings in
        # the window; keep the newest sequence/event.
        kept = {}
        for row in rows:
            roll = row["roll_id"]
            precedence = (int(row.get("seq") or 0), int(row.get("event_no") or 0))
            old = kept.get(roll)
            if old is None or precedence > old[0]:
                kept[roll] = (precedence, row)
        rows = [item[1] for item in kept.values()]
        rows.sort(key=lambda r: (r["remaining_mm"], r["roll_id"]))
        return rows
    return [dict(row) for row in db.execute(
        "SELECT * FROM shift_head WHERE shift_id=? AND depot=? AND withdrawn=0 "
        "ORDER BY remaining_mm, roll_id", (sid, depot))]


# ---------------------------------------------------------------- seals

def insert_seal(db, *, seal_id, shift_id, actor, note, sealed_at_ms, basis, payload):
    db.execute(
        "INSERT INTO shift_seals(seal_id,shift_id,actor,note,sealed_at_ms,basis,payload) "
        "VALUES (?,?,?,?,?,?,?)",
        (seal_id, shift_id, actor, note or "", sealed_at_ms, basis, dump(payload)))
    db.execute(
        "UPDATE shift_batches SET status='sealed', sealed_at_ms=?, seal_id=?, updated_at_ms=? "
        "WHERE shift_id=?", (sealed_at_ms, seal_id, sealed_at_ms, shift_id))


def get_seal(db, shift_id):
    row = db.execute("SELECT * FROM shift_seals WHERE shift_id=?", (shift_id,)).fetchone()
    if row is None:
        return None
    result = dict(row)
    result["bundle"] = load(row["payload"])
    return result


# ---------------------------------------------------------------- versions

def event_water(db):
    return db.execute("SELECT COALESCE(MAX(event_no),0) FROM shift_events").fetchone()[0]


def checksum_head(db):
    from app.jsoncodec import digest
    rows = [(r["shift_id"], r["depot"], r["roll_id"], r["remaining_mm"], r["measured_at_ms"],
             r["seq"], r["withdrawn"]) for r in db.execute(
        "SELECT * FROM shift_head ORDER BY shift_id,depot,roll_id")]
    return digest(rows)


def create_version(db, actor, reason, created_at_ms):
    water = event_water(db)
    checksum = checksum_head(db)
    version = db.execute(
        "INSERT INTO shift_versions(actor,reason,event_water,checksum,created_at_ms) "
        "VALUES (?,?,?,?,?)", (actor, reason, water, checksum, created_at_ms)).lastrowid
    db.executemany(
        "INSERT INTO shift_version_rows(version,shift_id,depot,roll_id,remaining_mm,source_unit,"
        "measured_at_ms,seq,withdrawn) VALUES (?,?,?,?,?,?,?,?,?)",
        [(version, r["shift_id"], r["depot"], r["roll_id"], r["remaining_mm"], r["source_unit"],
          r["measured_at_ms"], r["seq"], r["withdrawn"])
         for r in db.execute("SELECT * FROM shift_head ORDER BY shift_id,depot,roll_id")])
    db.execute("INSERT INTO shift_live(singleton,version) VALUES (1,?) "
               "ON CONFLICT(singleton) DO UPDATE SET version=excluded.version", (version,))
    return get_version(db, version)


def get_version(db, version):
    row = db.execute("SELECT * FROM shift_versions WHERE version=?", (version,)).fetchone()
    return dict(row) if row else None


def list_versions(db, limit=100):
    return [dict(row) for row in db.execute(
        "SELECT * FROM shift_versions ORDER BY version DESC LIMIT ?", (limit,))]


def live_version(db):
    row = db.execute("SELECT v.* FROM shift_live l JOIN shift_versions v ON v.version=l.version "
                    "WHERE l.singleton=1").fetchone()
    return dict(row) if row else None


def restore_version_head(db, version, at_ms):
    """Replace the live head with a version's materialized rows (rollback)."""
    target = get_version(db, version)
    if target is None:
        return None
    db.execute("DELETE FROM shift_head")
    db.execute(
        "INSERT INTO shift_head(shift_id,depot,roll_id,remaining_mm,source_unit,measured_at_ms,"
        "seq,event_no,event_id,actor,withdrawn,updated_at_ms) "
        "SELECT shift_id,depot,roll_id,remaining_mm,source_unit,measured_at_ms,seq,"
        "COALESCE((SELECT MAX(event_no) FROM shift_events e WHERE e.shift_id=v.shift_id "
        "AND e.depot=v.depot AND e.roll_id=v.roll_id),0), NULL,'',withdrawn,? "
        "FROM shift_version_rows v WHERE version=?", (at_ms, version))
    return target
