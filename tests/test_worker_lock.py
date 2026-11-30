"""One lock across gunicorn workers (routes.worker_lock)."""
import os
import sys
import types

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")

import app as a
from routes.worker_lock import WorkerLock


def test_sqlite_is_single_worker_so_the_lock_is_a_flag(monkeypatch):
    monkeypatch.setattr(a, "DATABASE_URL", None)
    lk = WorkerLock("t")
    assert lk.try_acquire() and lk.held
    assert not lk.try_acquire(), "not reentrant"
    lk.release()
    assert not lk.held and lk.try_acquire()


class _Cursor:
    def __init__(self, conn, got):
        self.conn, self.got = conn, got

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def execute(self, sql, params):
        self.conn.sql.append((sql, params))

    def fetchone(self):
        return (self.got,)


class _Conn:
    def __init__(self, got):
        self.got, self.sql, self.closed = got, [], False

    def cursor(self):
        return _Cursor(self, self.got)

    def close(self):
        self.closed = True


def _psycopg(monkeypatch, got):
    conns = []

    def connect(url):
        c = _Conn(got)
        conns.append(c)
        return c
    monkeypatch.setitem(sys.modules, "psycopg", types.SimpleNamespace(connect=connect))
    monkeypatch.setattr(a, "DATABASE_URL", "postgres://x")
    return conns


def test_postgres_try_lock_is_held_on_its_own_connection_until_release(monkeypatch):
    conns = _psycopg(monkeypatch, True)
    lk = WorkerLock("t")
    assert lk.try_acquire()
    c = conns[0]
    assert "pg_try_advisory_lock" in c.sql[0][0] and c.sql[0][1] == (lk.key,)
    assert not c.closed, "held: the session is what holds the lock"
    lk.release()
    assert "pg_advisory_unlock" in c.sql[1][0] and c.closed


def test_another_worker_holding_it_means_refused(monkeypatch):
    conns = _psycopg(monkeypatch, False)
    lk = WorkerLock("t")
    assert not lk.try_acquire() and not lk.held and conns[0].closed


def test_the_same_name_is_the_same_lock():
    assert WorkerLock("a").key == WorkerLock("a").key
    assert WorkerLock("a").key != WorkerLock("b").key


def test_lock_infrastructure_failure_fails_open(monkeypatch):
    """A broken lock must not refuse the job — that was the behaviour before the lock."""
    monkeypatch.setattr(a, "DATABASE_URL", "postgres://x")

    def boom(url):
        raise RuntimeError("no db")
    monkeypatch.setitem(sys.modules, "psycopg", types.SimpleNamespace(connect=boom))
    lk = WorkerLock("t")
    assert lk.try_acquire() and lk.held
    lk.release()
    assert not lk.held
