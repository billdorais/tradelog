"""A lock across gunicorn workers.

Gunicorn runs this app as two worker processes (Procfile), so a threading.Lock only
stops two requests in the SAME process from running a job at once. For the jobs that
must be single across the deployment — the replays, the daily journal snapshot — a
Postgres session-level advisory lock is held on a connection of its own: released by
release(), or by Postgres when the process dies. On SQLite (local, one worker) the
caller's threading.Lock is the only lock needed and try_acquire always succeeds.

This is the non-blocking form of routes.webhook._pg_advisory_lock, which serialises
order placement per ticker.
"""
from __future__ import annotations

import hashlib
import logging

log = logging.getLogger(__name__)


class WorkerLock:
    """try_acquire() → True when this process now holds the lock; False when another
    worker holds it. Not reentrant: a second try_acquire while held returns False.
    Callers take their own threading.Lock first, so `held` is never raced within a
    process. A lock-infrastructure failure (no psycopg, no connection) logs and
    succeeds: a job is never refused because the lock itself broke, which is the
    pre-lock behaviour."""

    def __init__(self, name):
        self.name = name
        self.key = int.from_bytes(hashlib.blake2b(name.encode("utf-8"), digest_size=8).digest(),
                                  "big", signed=True)
        self.held = False
        self._conn = None

    def try_acquire(self):
        import app as _app
        if self.held:
            return False
        if not _app.DATABASE_URL:
            self.held = True
            return True
        conn = None
        try:
            import psycopg
            conn = psycopg.connect(_app.DATABASE_URL)
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
                got = bool(cur.fetchone()[0])
        except Exception as e:
            log.warning("worker lock %s: %s — proceeding without a cross-worker lock", self.name, e)
            self._close(conn)
            self.held = True
            return True
        if not got:
            self._close(conn)
            return False
        self._conn, self.held = conn, True
        return True

    def release(self):
        if not self.held:
            return
        self.held = False
        conn, self._conn = self._conn, None
        if conn is None:
            return
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (self.key,))
        except Exception as e:
            log.warning("worker lock %s unlock: %s", self.name, e)
        self._close(conn)

    @staticmethod
    def _close(conn):
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
