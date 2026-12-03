"""Durable node state in one SQLite file (spec sections 8 and 9).

* ``outbox``: batches with their NodeSequence, kept until the master acknowledges them.
* ``meta``: ``next_seq`` (the persistent NodeSequence counter) and ``baseline_seq``.
* ``tag_state``: last value of every tag, used to build a resync baseline (section 8.4).
* ``pending_events``: events waiting for a master that returned ``events-v1`` (section 8.7).
* ``writes``: result per CommandId, so a retried write is not executed twice (section 9).

The connection uses ``synchronous=FULL``: a batch that ``publish`` returned for survives power loss.
"""
from __future__ import annotations

import sqlite3
import threading
from typing import List, Optional, Tuple

from . import mp
from .messages import EventItem, TagDelta, TagDeltaItem

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS outbox(
    seq INTEGER PRIMARY KEY,
    payload BLOB NOT NULL,
    created_ms INTEGER NOT NULL,
    value_count INTEGER NOT NULL,
    has_events INTEGER NOT NULL DEFAULT 0,
    has_arrays INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS tag_state(tag_id BLOB PRIMARY KEY, item BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS pending_events(id INTEGER PRIMARY KEY AUTOINCREMENT, item BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS writes(command_id TEXT PRIMARY KEY, status INTEGER NOT NULL, updated_ms INTEGER NOT NULL);
"""


class Store:
    def __init__(self, path: str):
        self._lock = threading.RLock()
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(_SCHEMA)
        with self._lock:
            self._db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('next_seq', 1)")
            self._db.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('baseline_seq', 0)")

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # -------------------------------------------------------------- sequence and outbox

    def _meta(self, key: str) -> int:
        return self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()[0]

    def _set_meta(self, key: str, value: int) -> None:
        self._db.execute("UPDATE meta SET value=? WHERE key=?", (value, key))

    def add_batch(self, items: List[TagDeltaItem], events: Optional[List[EventItem]], now_ms: int,
                  has_arrays: bool, baseline: bool = False) -> int:
        """Persist a batch and return its NodeSequence (atomic with the counter update)."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                seq = self._meta("next_seq")
                self._set_meta("next_seq", seq + 1)
                payload = TagDelta(items, now_ms, seq, baseline, events).to_payload()
                self._db.execute(
                    "INSERT INTO outbox(seq, payload, created_ms, value_count, has_events, has_arrays) VALUES(?,?,?,?,?,?)",
                    (seq, payload, now_ms, len(items), 1 if events else 0, 1 if has_arrays else 0))
                for it in items:
                    self._db.execute("INSERT OR REPLACE INTO tag_state(tag_id, item) VALUES(?,?)",
                                     (it.tag_id, mp.pack(it.to_list())))
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise
            return seq

    def next_after(self, seq: int) -> Optional[Tuple[int, bytes, int, int]]:
        """First batch with sequence > ``seq``: (seq, payload, has_events, has_arrays)."""
        with self._lock:
            return self._db.execute(
                "SELECT seq, payload, has_events, has_arrays FROM outbox WHERE seq>? ORDER BY seq LIMIT 1",
                (seq,)).fetchone()

    def has_seq(self, seq: int) -> bool:
        with self._lock:
            return self._db.execute("SELECT 1 FROM outbox WHERE seq=?", (seq,)).fetchone() is not None

    def min_seq(self) -> Optional[int]:
        with self._lock:
            return self._db.execute("SELECT MIN(seq) FROM outbox").fetchone()[0]

    def max_seq(self) -> Optional[int]:
        with self._lock:
            return self._db.execute("SELECT MAX(seq) FROM outbox").fetchone()[0]

    def count(self) -> int:
        with self._lock:
            return self._db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]

    def stats(self) -> Tuple[int, int, int, Optional[int]]:
        """(batches, tag values, bytes, oldest created_ms)."""
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*), COALESCE(SUM(value_count),0), COALESCE(SUM(LENGTH(payload)),0), MIN(created_ms) FROM outbox"
            ).fetchone()

    def ack(self, seq: int) -> None:
        """The master accepted ``seq``: delete it and everything below (also clears a baseline marker)."""
        with self._lock:
            self._db.execute("DELETE FROM outbox WHERE seq<=?", (seq,))
            if self._meta("baseline_seq") <= seq:
                self._set_meta("baseline_seq", 0)

    def replace_payload(self, seq: int, payload: bytes, has_events: bool, has_arrays: bool) -> None:
        with self._lock:
            self._db.execute("UPDATE outbox SET payload=?, has_events=?, has_arrays=? WHERE seq=?",
                             (payload, 1 if has_events else 0, 1 if has_arrays else 0, seq))

    def baseline_seq(self) -> int:
        with self._lock:
            return self._meta("baseline_seq")

    def make_baseline(self, now_ms: int) -> int:
        """Collapse the outbox into one resync baseline batch (section 8.4) and return its sequence.

        The baseline carries the current value of every tag and every event still in the batches it
        replaces (section 8.7 rule 3). It takes the highest sequence in the outbox; lower batches are
        removed when the master accepts it.
        """
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                rows = self._db.execute("SELECT seq, payload FROM outbox ORDER BY seq").fetchall()
                events: List[EventItem] = []
                for _, payload in rows:
                    ev = TagDelta.from_payload(payload).events
                    if ev:
                        events.extend(ev)
                items = [TagDeltaItem.from_list(mp.unpack(r[0]))
                         for r in self._db.execute("SELECT item FROM tag_state").fetchall()]
                if rows:
                    seq = rows[-1][0]
                    payload = TagDelta(items, now_ms, seq, True, events or None).to_payload()
                    self._db.execute("UPDATE outbox SET payload=?, value_count=?, has_events=?, has_arrays=? WHERE seq=?",
                                     (payload, len(items), 1 if events else 0,
                                      1 if any(i.data_type >= 10 for i in items) else 0, seq))
                else:
                    seq = self._meta("next_seq")
                    self._set_meta("next_seq", seq + 1)
                    payload = TagDelta(items, now_ms, seq, True, None).to_payload()
                    self._db.execute(
                        "INSERT INTO outbox(seq, payload, created_ms, value_count, has_events, has_arrays) VALUES(?,?,?,?,0,0)",
                        (seq, payload, now_ms, len(items)))
                self._set_meta("baseline_seq", seq)
                self._db.execute("COMMIT")
                return seq
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    # -------------------------------------------------------------- events

    def add_event(self, ev: EventItem) -> None:
        with self._lock:
            self._db.execute("INSERT INTO pending_events(item) VALUES(?)", (mp.pack(ev.to_list()),))

    def pop_events(self, limit: int = 500) -> List[EventItem]:
        """Remove and return up to ``limit`` queued events (caller re-adds them on failure)."""
        with self._lock:
            rows = self._db.execute("SELECT id, item FROM pending_events ORDER BY id LIMIT ?", (limit,)).fetchall()
            if rows:
                self._db.execute("DELETE FROM pending_events WHERE id<=?", (rows[-1][0],))
            return [EventItem.from_list(mp.unpack(r[1])) for r in rows]

    def pending_event_count(self) -> int:
        with self._lock:
            return self._db.execute("SELECT COUNT(*) FROM pending_events").fetchone()[0]

    def move_events_to_batch(self, now_ms: int, limit: int = 500) -> Optional[int]:
        """Atomically turn queued events into an outbox batch. Returns its sequence or None."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                rows = self._db.execute("SELECT id, item FROM pending_events ORDER BY id LIMIT ?", (limit,)).fetchall()
                if not rows:
                    self._db.execute("ROLLBACK")
                    return None
                events = [EventItem.from_list(mp.unpack(r[1])) for r in rows]
                self._db.execute("DELETE FROM pending_events WHERE id<=?", (rows[-1][0],))
                seq = self._meta("next_seq")
                self._set_meta("next_seq", seq + 1)
                payload = TagDelta([], now_ms, seq, False, events).to_payload()
                self._db.execute(
                    "INSERT INTO outbox(seq, payload, created_ms, value_count, has_events, has_arrays) VALUES(?,?,?,0,1,0)",
                    (seq, payload, now_ms))
                self._db.execute("COMMIT")
                return seq
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def strip_events(self, seq: int, now_ms: int) -> Optional[bytes]:
        """A stored batch carries events but the current master lacks ``events-v1`` (section 8.7 rule 1):
        move the events back to the queue and return the batch payload without them."""
        with self._lock:
            row = self._db.execute("SELECT payload FROM outbox WHERE seq=?", (seq,)).fetchone()
            if row is None:
                return None
            td = TagDelta.from_payload(row[0])
            for ev in td.events or []:
                self._db.execute("INSERT INTO pending_events(item) VALUES(?)", (mp.pack(ev.to_list()),))
            td.events = None
            payload = td.to_payload()
            self._db.execute("UPDATE outbox SET payload=?, has_events=0 WHERE seq=?", (payload, seq))
            return payload

    # -------------------------------------------------------------- write commands

    def write_status(self, command_id: str) -> Optional[int]:
        with self._lock:
            r = self._db.execute("SELECT status FROM writes WHERE command_id=?", (command_id,)).fetchone()
            return None if r is None else r[0]

    def set_write_status(self, command_id: str, status: int, now_ms: int) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO writes(command_id, status, updated_ms) VALUES(?,?,?)",
                             (command_id, status, now_ms))
