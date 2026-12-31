"""Persistent single-host workflow queue and simulated reservation ledger.

Adapted from the ArdanVerse internal workflow queue. No external service calls.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import re
import sqlite3
import time
import uuid

STAGES = ("topic", "research", "script", "visual", "voice", "edit", "qc", "metadata", "private")


class LostLease(Exception):
    pass


class Queue:
    def __init__(self, path, cap=10000, clock=time.time, *, stages=STAGES):
        if type(cap) is not int or cap < 0:
            raise ValueError("Budget must be a nonnegative integer in cents")
        if isinstance(stages, (str, bytes)):
            raise ValueError("Stages must be a sequence of unique names")
        stages = tuple(stages)
        if not stages or any(not isinstance(s, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", s) for s in stages) or len(set(stages)) != len(stages):
            raise ValueError("Stages must be unique nonempty names")
        self.stages = stages
        self.cap = cap
        self.clock = clock
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS workflow_config(
                key TEXT PRIMARY KEY, value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, created REAL, step INTEGER DEFAULT 0,
                state TEXT DEFAULT 'queued', attempts INTEGER DEFAULT 0,
                available REAL DEFAULT 0, lease_until REAL, token TEXT,
                artifacts TEXT DEFAULT '{}', error TEXT
            );
            CREATE TABLE IF NOT EXISTS ledger(
                job TEXT, step INTEGER, month TEXT, cents INTEGER,
                PRIMARY KEY(job, step, month), FOREIGN KEY(job) REFERENCES jobs(id)
            );
        """)
        try:
            with self.transaction():
                self.db.execute("INSERT OR IGNORE INTO workflow_config VALUES (?, ?)",
                                ("stages", json.dumps(self.stages)))
                saved = self.db.execute("SELECT value FROM workflow_config WHERE key=?",
                                        ("stages",)).fetchone()[0]
                if tuple(json.loads(saved)) != self.stages:
                    raise ValueError("Stage list differs from the stored workflow")
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def status(self):
        """Return snapshots of all jobs in creation order."""
        return [dict(row) for row in self.db.execute("SELECT * FROM jobs ORDER BY created, id")]

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.rollback()
            raise
        else:
            self.db.commit()

    def add(self, job_id):
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job_id):
            raise ValueError("Invalid job ID")
        self.db.execute("INSERT OR IGNORE INTO jobs(id, created) VALUES (?, ?)",
                        (job_id, self.clock()))

    def claim(self, lease_seconds=120):
        if not isinstance(lease_seconds, (int, float)) or not 0 < lease_seconds < float("inf"):
            raise ValueError("Lease duration must be positive and finite")
        with self.transaction():
            now = self.clock()
            self.db.execute("""
                UPDATE jobs
                SET state=CASE WHEN attempts >= 3 THEN 'failed' ELSE 'queued' END,
                    available=?, token=NULL, lease_until=NULL, error='Lease expired'
                WHERE state='running' AND lease_until <= ?
            """, (now, now))
            job = self.db.execute("""
                SELECT id FROM jobs WHERE state='queued' AND available <= ?
                ORDER BY created, id LIMIT 1
            """, (now,)).fetchone()
            if job is None:
                return None
            return self.db.execute("""
                UPDATE jobs SET state='running', attempts=attempts+1,
                    token=?, lease_until=? WHERE id=? RETURNING *
            """, (uuid.uuid4().hex, now + lease_seconds, job["id"])).fetchone()

    def _owned(self, job):
        row = self.db.execute("""
            SELECT 1 FROM jobs
            WHERE id=? AND token=? AND state='running' AND lease_until>?
        """, (job["id"], job["token"], self.clock())).fetchone()
        if row is None:
            raise LostLease(job["id"])

    def reserve(self, job, cents):
        if type(cents) is not int or cents < 0:
            raise ValueError("Cost must be a nonnegative integer")
        month = datetime.fromtimestamp(self.clock(), timezone.utc).strftime("%Y-%m")
        with self.transaction():
            self._owned(job)
            existing = self.db.execute(
                "SELECT cents FROM ledger WHERE job=? AND step=? AND month=?",
                (job["id"], job["step"], month)).fetchone()
            reserved = existing["cents"] if existing else 0
            cents = max(reserved, cents)
            total = self.db.execute("""
                SELECT COALESCE(SUM(cents), 0) FROM ledger WHERE month=?
            """, (month,)).fetchone()[0] - reserved
            if total + cents > self.cap:
                self.db.execute("""
                    UPDATE jobs SET state='budget_blocked', token=NULL, lease_until=NULL,
                        error='Monthly budget exceeded' WHERE id=?
                """, (job["id"],))
                return False
            self.db.execute("INSERT OR REPLACE INTO ledger VALUES (?, ?, ?, ?)",
                            (job["id"], job["step"], month, cents))
            return True

    def resume_budget(self):
        self.db.execute("""
            UPDATE jobs SET state='queued', attempts=0, available=0, error=NULL
            WHERE state='budget_blocked'
        """)

    def complete(self, job, path):
        artifacts = json.loads(job["artifacts"])
        artifacts[self.stages[job["step"]]] = path
        next_step = job["step"] + 1
        state = "awaiting_approval" if next_step == len(self.stages) else "queued"
        with self.transaction():
            self._owned(job)
            self.db.execute("""
                UPDATE jobs SET state=?, step=?, attempts=0, available=0, token=NULL,
                    lease_until=NULL, artifacts=?, error=NULL WHERE id=?
            """, (state, next_step, json.dumps(artifacts), job["id"]))

    def fail(self, job, error, permanent=False):
        with self.transaction():
            self._owned(job)
            state = "failed" if permanent or job["attempts"] >= 3 else "queued"
            self.db.execute("""
                UPDATE jobs SET state=?, available=?, token=NULL, lease_until=NULL,
                    error=? WHERE id=?
            """, (state, self.clock() + 2 ** job["attempts"], error, job["id"]))
