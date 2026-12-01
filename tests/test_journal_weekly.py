"""Weekly journal: Crew Live is a journal book, and each book's entry is written
automatically after Friday's close (routes/journal_weekly.py)."""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")

import pytest
from flask import Response

import app as a
from routes import journal_weekly as jw

ET = ZoneInfo("America/New_York")


def _t(y, m, d, h, mi):
    return datetime(y, m, d, h, mi, tzinfo=ET)


@pytest.mark.parametrize("when,week", [
    (_t(2026, 12, 4, 16, 59), None),            # Friday before 17:00
    (_t(2026, 12, 4, 17, 0), "2026-W49"),       # Friday 17:00
    (_t(2026, 12, 5, 9, 0), "2026-W49"),        # Saturday: catch up
    (_t(2026, 12, 6, 23, 0), "2026-W49"),       # Sunday
    (_t(2026, 12, 7, 7, 59), "2026-W49"),       # Monday before 08:00
    (_t(2026, 12, 7, 8, 0), None),              # Monday 08:00: too late, no backfill
    (_t(2026, 12, 2, 17, 0), None),             # Wednesday
])
def test_when_a_week_is_due(when, week):
    assert jw.due_week(when) == week


@pytest.fixture()
def books(monkeypatch):
    monkeypatch.setattr(a, "ACCOUNTS_BY_NUM", {
        n: {"num": n, "tag": "alpaca" + n, "label": a.ACCOUNT_META[n]["label"], "broker": None,
            "fills_fn": lambda: []}
        for n in ("1", "2", "3", "5", "6")})


def test_crew_live_is_a_journal_book_and_leads(books):
    accts = a._journal_accounts()
    assert [x["num"] for x in accts][0] == "6"
    assert {x["num"] for x in accts} == {"2", "3", "6"}           # farms excluded, 4 unconfigured
    a.app.config["TESTING"] = True
    html = a.app.test_client().get("/journal").get_data(as_text=True)
    assert 'data-acct="6"' in html and "Crew Live" in html


@pytest.fixture()
def db(monkeypatch, tmp_path, books):
    path = tmp_path / "j.db"
    sqlite3.connect(path).close()

    def _db():
        c = sqlite3.connect(path)
        c.row_factory = sqlite3.Row
        return c
    monkeypatch.setattr(a, "get_db", _db)
    monkeypatch.setattr(a, "placeholder", lambda: "?")
    a.init_db()
    a.app.config["TESTING"] = True
    jw._attempts.clear()
    return path


def _fake_generate(monkeypatch, calls, error_for=()):
    """Stand-in for /api/journal/generate: inserts the stats row with an empty write-up
    (as the real one does before streaming), then streams the write-up as SSE."""
    from flask import request

    def view():
        body = request.get_json()
        week, acct = body["week"], body["account"]
        calls.append(acct)
        c = a.get_db()
        c.execute("INSERT OR IGNORE INTO journal_entries (week, account, ai_summary, tags) VALUES (?,?,'',?)",
                  (week, acct, json.dumps({"grade": "B"})))
        c.commit()
        c.close()
        if acct in error_for:
            sse = f"data: {json.dumps({'error': 'overloaded'})}\n\n"
        else:
            sse = (f"data: {json.dumps({'text': 'TAGS: calm\\n## Week'})}\n\n"
                   f"data: {json.dumps({'done': True, 'grade': 'B', 'labels': ['calm'], 'summary': '## Week ' + acct})}\n\n")
        return Response(sse, mimetype="text/event-stream")
    monkeypatch.setitem(a.app.view_functions, "api_journal_generate", view)


def _entry(path, week, acct):
    c = sqlite3.connect(path)
    c.row_factory = sqlite3.Row
    r = c.execute("SELECT ai_summary, tags FROM journal_entries WHERE week=? AND account=?", (week, acct)).fetchone()
    c.close()
    return dict(r) if r else None


def test_every_book_gets_its_entry_written_and_saved(db, monkeypatch):
    calls = []
    _fake_generate(monkeypatch, calls)
    out = jw.run_week("2026-W49", a)
    assert out == {"6": "done", "3": "done", "2": "done"}
    e = _entry(db, "2026-W49", "6")
    assert e["ai_summary"] == "## Week 6"
    assert json.loads(e["tags"]) == {"grade": "B", "labels": ["calm"]}
    assert jw.run_week("2026-W49", a) == {"6": "already", "3": "already", "2": "already"}
    assert sorted(calls) == ["2", "3", "6"]                         # nothing generated twice


def test_an_entry_you_already_wrote_is_left_alone(db, monkeypatch):
    c = sqlite3.connect(db)
    c.execute("INSERT INTO journal_entries (week, account, ai_summary, user_notes) VALUES (?,?,?,?)",
              ("2026-W49", "2", "my own write-up", "my notes"))
    c.commit()
    c.close()
    calls = []
    _fake_generate(monkeypatch, calls)
    assert jw.run_week("2026-W49", a)["2"] == "already"
    assert "2" not in calls and _entry(db, "2026-W49", "2")["ai_summary"] == "my own write-up"


def test_a_failed_write_up_is_retried_then_given_up(db, monkeypatch):
    calls = []
    _fake_generate(monkeypatch, calls, error_for=("6",))
    for _ in range(jw.MAX_ATTEMPTS):
        assert "overloaded" in jw.run_week("2026-W49", a)["6"]
    assert jw.run_week("2026-W49", a)["6"] == "gave up"
    assert calls.count("6") == jw.MAX_ATTEMPTS
    assert not (_entry(db, "2026-W49", "6")["ai_summary"] or "").strip()


def test_a_missing_ai_key_is_reported_not_raised(db, monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    out = jw.run_week("2026-W49", a)
    assert all("503" in v and "ANTHROPIC_API_KEY" in v for v in out.values())
