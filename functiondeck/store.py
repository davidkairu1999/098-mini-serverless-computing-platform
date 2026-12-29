"""SQLite state machine for immutable request payloads and bounded explicit retries."""

import json
import sqlite3
import stat
import time
from collections import Counter
from contextlib import closing, contextmanager

from .catalog import parse

CAPACITY = 8
MAX_HISTORY = 128
RETRYABLE = {"failed", "timed_out", "interrupted"}


class Rejected(ValueError):
    pass


SCHEMA = """
CREATE TABLE jobs(
    request_id TEXT PRIMARY KEY, body TEXT NOT NULL, fingerprint TEXT NOT NULL,
    state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, cancel INTEGER NOT NULL DEFAULT 0,
    submitted_ns INTEGER NOT NULL
);
CREATE TABLE attempts(
    request_id TEXT REFERENCES jobs(request_id), number INTEGER NOT NULL,
    state TEXT NOT NULL, started_ns INTEGER NOT NULL, finished_ns INTEGER,
    pid INTEGER, exit_code INTEGER, elapsed_ms REAL, result TEXT, reason TEXT,
    PRIMARY KEY(request_id,number)
);
PRAGMA user_version=98;
"""


class Store:
    def __init__(self, root, *, create=False):
        self.root = root.absolute()
        self.db = self.root / "invocations.sqlite3"
        if self.root.resolve() != self.root:
            raise Rejected("redirected directory")
        if create:
            self.root.mkdir(mode=0o700, exist_ok=True)
        if not self.root.is_dir() or self.root.stat().st_mode & 0o077:
            raise Rejected("use a private root")
        if create and not any(self.root.iterdir()):
            with self.db.open("xb"):
                pass
            with self.connect() as db:
                db.executescript("BEGIN IMMEDIATE;" + SCHEMA)
        with self.connect() as db:
            if db.execute("PRAGMA user_version").fetchone()[0] != 98:
                raise Rejected("unknown database")

    @contextmanager
    def connect(self, write=False):
        for suffix in ("", "-wal", "-journal", "-shm"):
            try:
                info = self.db.with_name(self.db.name + suffix).lstat()
            except FileNotFoundError:
                if suffix:
                    continue
                raise Rejected("missing invocation ledger") from None
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Rejected("unsafe database file")
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=rw", uri=True, timeout=1)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @staticmethod
    def room(db):
        if db.execute("SELECT count(*) FROM jobs WHERE state='queued'").fetchone()[0] >= CAPACITY:
            raise Rejected("queue full")

    @staticmethod
    def job(db, key):
        row = db.execute("SELECT * FROM jobs WHERE request_id=?", (key,)).fetchone()
        if not row:
            raise Rejected("no such request")
        return row

    def submit(self, raw):
        call = parse(raw)
        key = call.request_id
        with self.connect(True) as db:
            old = db.execute("SELECT * FROM jobs WHERE request_id=?", (key,)).fetchone()
            if old:
                if old["body"] != call.canonical():
                    raise Rejected("request identifier conflict")
                return {"request_id": key, "state": old["state"], "replayed": True}
            self.room(db)
            if db.execute("SELECT count(*) FROM jobs").fetchone()[0] >= MAX_HISTORY:
                raise Rejected("history full")
            db.execute(
                """INSERT INTO jobs(request_id,body,fingerprint,state,submitted_ns)
                          VALUES (?,?,?,'queued',?)""",
                (key, call.canonical(), call.fingerprint(), time.time_ns()),
            )
        return {"request_id": key, "state": "queued", "replayed": False}

    def queue(self):
        with self.connect() as db:
            return [
                r[0]
                for r in db.execute(
                    "SELECT request_id FROM jobs WHERE state='queued' ORDER BY rowid LIMIT ?",
                    (CAPACITY,),
                )
            ]

    def claim(self, key):
        with self.connect(True) as db:
            row = self.job(db, key)
            if row["state"] != "queued":
                return None
            call = parse(row["body"])
            if call.request_id != key or call.fingerprint() != row["fingerprint"]:
                raise Rejected("persisted request mismatch")
            number = row["attempts"] + 1
            db.execute(
                "UPDATE jobs SET state='running',attempts=? WHERE request_id=?", (number, key)
            )
            db.execute(
                """INSERT INTO attempts(request_id,number,state,started_ns)
                          VALUES (?,?,'running',?)""",
                (key, number, time.time_ns()),
            )
            return call, number

    def started(self, key, number, pid):
        with self.connect(True) as db:
            updated = db.execute(
                """UPDATE attempts SET pid=? WHERE request_id=? AND number=?
                             AND state='running' AND pid IS NULL""",
                (pid, key, number),
            )
            if updated.rowcount != 1:
                raise Rejected("stale worker")

    def cancel(self, key):
        with self.connect(True) as db:
            row = self.job(db, key)
            match row["state"]:
                case "queued":
                    db.execute("UPDATE jobs SET state='cancelled' WHERE request_id=?", (key,))
                    return "cancelled"
                case "running":
                    db.execute("UPDATE jobs SET cancel=1 WHERE request_id=?", (key,))
                    return "requested"
                case "cancelled":
                    return "cancelled"
                case _:
                    raise Rejected("already finished")

    def cancelling(self, key):
        with self.connect() as db:
            return bool(self.job(db, key)["cancel"])

    def finish(self, key, number, state, *, code=None, elapsed=None, result=None, reason=None):
        with self.connect(True) as db:
            row = self.job(db, key)
            if row["state"] != "running" or row["attempts"] != number:
                raise Rejected("stale completion")
            if row["cancel"]:
                state, reason = "cancelled", "operator request"
            data = json.dumps(result) if state == "succeeded" else None
            db.execute(
                """UPDATE attempts SET state=?,exit_code=?,elapsed_ms=?,result=?,
                       reason=?,finished_ns=? WHERE request_id=? AND number=?""",
                (state, code, elapsed, data, reason, time.time_ns(), key, number),
            )
            db.execute("UPDATE jobs SET state=? WHERE request_id=?", (state, key))
        return state

    def retry(self, key):
        with self.connect(True) as db:
            row = self.job(db, key)
            if row["state"] not in RETRYABLE or row["attempts"] >= 2:
                raise Rejected("retry unavailable")
            self.room(db)
            db.execute("UPDATE jobs SET state='queued' WHERE request_id=?", (key,))
        return "queued"

    def recover(self):
        with self.connect() as db:
            stale = db.execute(
                "SELECT request_id,attempts FROM jobs WHERE state='running'"
            ).fetchall()
        for key, number in stale:
            self.finish(key, number, "interrupted", reason="dispatcher stopped without a receipt")
        return len(stale)

    def history(self, key):
        with self.connect() as db:
            row = dict(self.job(db, key))
            call = parse(row.pop("body"))
            row.update(function=call.function, version=call.version, deadline_ms=call.deadline_ms)
            receipts = []
            for attempt in db.execute(
                "SELECT * FROM attempts WHERE request_id=? ORDER BY number", (key,)
            ):
                receipt = dict(attempt)
                if receipt["result"]:
                    receipt["result"] = json.loads(receipt["result"])
                receipts.append(receipt)
            return {**row, "receipts": receipts}

    def metrics(self):
        with self.connect() as db:
            jobs = Counter(r[0] for r in db.execute("SELECT state FROM jobs"))
            attempts = db.execute("SELECT state,elapsed_ms FROM attempts").fetchall()
        times = [row[1] for row in attempts if row[1] is not None]
        return {
            "invocations": sum(jobs.values()),
            "invocation_states": dict(jobs),
            "attempts": len(attempts),
            "attempt_states": dict(Counter(r[0] for r in attempts)),
            "measured_attempts": len(times),
            "mean_attempt_ms": sum(times) / len(times) if times else None,
        }
