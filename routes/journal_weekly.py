"""Friday auto-journal: write each journal book's weekly entry after the week closes.

At 17:00 ET on Friday (after the 15:58 flatten and the 16:05 ORB reconcile) every
book in app.JOURNAL_ACCOUNTS that has no AI write-up for the week gets one, exactly
as the Generate button makes it: POST /api/journal/generate streams the entry, then
PUT /api/journal/summary saves the write-up and its tags. Running through the
endpoints keeps the automatic entry and the button's entry the same thing.

  - A book that already has a write-up for the week is left alone, so an entry you
    generated (and your notes on it) are never replaced.
  - A redeploy or outage over Friday evening is caught up until Monday 08:00 ET;
    older weeks are not backfilled.
  - A failed book is retried on later passes, up to MAX_ATTEMPTS per week.
  - One worker runs the loop (the same advisory-lock leader as the daily snapshot).
  - JOURNAL_WEEKLY_AUTO=0 turns it off.
"""
from __future__ import annotations

import json
import logging
import os
import random
import sys
import threading
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from routes.worker_lock import WorkerLock

log = logging.getLogger(__name__)
_ET = ZoneInfo("America/New_York")

RUN_AT = (17, 0)                  # Friday, ET
CATCH_UP_UNTIL = (0, 8, 0)        # Monday 08:00 ET: (weekday, hour, minute)
MAX_ATTEMPTS = 3
POLL_S = 300

_leader_lock = WorkerLock("journal-weekly-scheduler")
_attempts: dict = {}              # (week, account) → tries this process
_status: dict = {"last_run": None, "results": {}}


def due_week(now: datetime):
    """The ISO week ("YYYY-Www") whose journal is due at `now` (ET), or None outside
    Friday 17:00 → Monday 08:00."""
    wd, hm = now.weekday(), (now.hour, now.minute)
    if wd == 4 and hm >= RUN_AT:
        friday = now.date()
    elif wd in (5, 6):
        friday = now.date() - timedelta(days=wd - 4)
    elif wd == 0 and (now.hour, now.minute) < CATCH_UP_UNTIL[1:]:
        friday = now.date() - timedelta(days=3)
    else:
        return None
    y, w, _ = friday.isocalendar()
    return f"{y}-W{w:02d}"


def _has_summary(a, week: str, account: str) -> bool:
    p = a.placeholder()
    conn = a.get_db()
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT ai_summary FROM journal_entries WHERE week={p} AND account={p}", (week, account))
        row = cur.fetchone()
    except Exception:
        return False                  # no table yet: nothing journaled
    finally:
        conn.close()
    if not row:
        return False
    val = row[0] if a.DATABASE_URL else row["ai_summary"]
    return bool((val or "").strip())


def _parse_sse(raw: str):
    """(done payload or None, streamed text, first error or None) from an SSE body."""
    done, text, err = None, "", None
    for line in raw.splitlines():
        if not line.startswith("data: "):
            continue
        try:
            msg = json.loads(line[6:])
        except ValueError:
            continue
        if msg.get("error") and err is None:
            err = msg["error"]
        if msg.get("text"):
            text += msg["text"]
        if msg.get("done"):
            done = msg
    return done, text, err


def generate_one(a, week: str, account: str) -> tuple[bool, str]:
    """Generate and save one book's entry through the journal endpoints."""
    with a.app.test_client() as c:
        r = c.post("/api/journal/generate", json={"week": week, "account": account})
        body = r.get_data(as_text=True)
        if r.status_code != 200:
            try:
                why = json.loads(body).get("error") or body[:200]
            except ValueError:
                why = body[:200]
            return False, f"generate {r.status_code}: {why}"
        done, text, err = _parse_sse(body)
        if err:
            return False, f"AI write-up failed: {err}"
        summary = ((done or {}).get("summary") or "").strip() or text.strip()
        if not summary:
            return False, "the AI write-up came back empty"
        tags = {"labels": (done or {}).get("labels") or []}
        if (done or {}).get("grade"):
            tags["grade"] = done["grade"]
        s = c.put("/api/journal/summary", json={"week": week, "account": account,
                                                 "ai_summary": summary, "tags": tags})
        if s.status_code != 200:
            return False, f"saving the write-up failed ({s.status_code})"
    return True, f"{len(summary)} chars"


def run_week(week: str, a=None) -> dict:
    """Journal every configured book that has no write-up for `week`. Returns
    {account: "done" | "already" | "gave up" | error text}."""
    a = a or _app()
    out = {}
    for acct in a._journal_accounts():
        n = acct["num"]
        if _has_summary(a, week, n):
            out[n] = "already"
            continue
        key = (week, n)
        if _attempts.get(key, 0) >= MAX_ATTEMPTS:
            out[n] = "gave up"
            continue
        _attempts[key] = _attempts.get(key, 0) + 1
        try:
            ok, why = generate_one(a, week, n)
        except Exception as e:
            ok, why = False, str(e)
        out[n] = "done" if ok else why
        if ok:
            log.info("weekly journal %s: %s written (%s)", week, acct["label"], why)
        else:
            log.warning("weekly journal %s: %s not written (try %d of %d): %s",
                        week, acct["label"], _attempts[key], MAX_ATTEMPTS, why)
    _status.update(last_run=datetime.now(_ET).isoformat(timespec="seconds"), week=week, results=out)
    return out


def _app():
    import app as _a
    return _a


def _scheduler_loop():
    time.sleep(120 + random.uniform(0, 120))       # let the app warm up; stagger workers
    while True:
        try:
            if not _leader_lock.held and not _leader_lock.try_acquire():
                time.sleep(POLL_S)
                continue
            week = due_week(datetime.now(_ET))
            if week:
                run_week(week)
        except Exception as e:
            log.warning("weekly journal scheduler: %s", e)
        time.sleep(POLL_S)


_started = False


def start_scheduler():
    """Start the Friday auto-journal thread (not under pytest, not if JOURNAL_WEEKLY_AUTO=0)."""
    global _started
    if _started or "pytest" in sys.modules or os.environ.get("JOURNAL_WEEKLY_AUTO") == "0":
        return
    _started = True
    threading.Thread(target=_scheduler_loop, daemon=True, name="journal-weekly").start()
