"""Ticker Breakdown's 180d / All: fill history past the shared 90-day cache.

The fill cache every monitor and page shares reaches back FILLS_LOOKBACK_DAYS (90).
A longer range used to come back as the same 90 days, silently. _fills_since fetches
the older history on demand, caches it apart, and merges the shared cache over it."""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")

import pytest

import app as a

TODAY = datetime.now(ZoneInfo("America/New_York")).date()


def _fill(eid, days_ago, **kw):
    t = (datetime.now(ZoneInfo("UTC")) - timedelta(days=days_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"exec_id": eid, "time": t, "symbol": "XLK", "side": "BOT", "qty": 1, "price": 100.0, **kw}


class Broker:
    def __init__(self, history, fail=False):
        self.history, self.fail, self.calls = history, fail, []

    def get_fills(self, days=90, raise_on_error=False):
        self.calls.append(days)
        if self.fail:
            raise RuntimeError("alpaca 500")
        return list(self.history)


@pytest.fixture
def book(monkeypatch):
    recent = [_fill("r1", 5), _fill("o2", 40, price=101.0)]          # o2 also in history: newest copy wins
    br = Broker([_fill("o1", 150), _fill("o2", 40, price=99.0), _fill("o3", 400)])
    monkeypatch.setattr(a, "_alpaca_account_ctx", lambda n: (br, "alpaca5", "Kairos Farm", lambda: list(recent)))
    monkeypatch.setattr(a, "ACCOUNTS_BY_NUM", {"5": {"num": "5", "broker": br}})
    a._long_fills_cache.clear()
    return br


def test_inside_90_days_it_is_just_the_shared_cache(book):
    fills, complete = a._fills_since("5", (TODAY - timedelta(days=60)).isoformat())
    assert complete and [f["exec_id"] for f in fills] == ["r1", "o2"] and book.calls == []


def test_180_days_fetches_older_history_once_and_merges(book):
    fills, complete = a._fills_since("5", (TODAY - timedelta(days=180)).isoformat())
    assert complete and book.calls == [182]
    assert [f["exec_id"] for f in fills] == ["r1", "o2", "o1", "o3"]               # newest first
    assert next(f for f in fills if f["exec_id"] == "o2")["price"] == 101.0          # shared cache wins
    a._fills_since("5", (TODAY - timedelta(days=150)).isoformat())
    assert book.calls == [182]                                                       # served from the copy
    a._fills_since("5", "")                                                          # All: longer → refetch
    assert book.calls == [182, a.ALL_HISTORY_DAYS]


def test_a_failed_long_fetch_says_so_and_keeps_the_90_days(book):
    book.fail = True
    fills, complete = a._fills_since("5", "")
    assert complete is False and [f["exec_id"] for f in fills] == ["r1", "o2"]


def test_breakdown_reaches_past_90_days_and_flags_a_limited_book(monkeypatch, book):
    monkeypatch.setattr(a, "ALPACA_ACCOUNTS", [{"num": "5", "tag": "alpaca5", "label": "Kairos Farm", "broker": book}])

    def pair(fills, from_date="", to_date="", **kw):
        rts = [{"ticker": f["symbol"], "strategy": "XLK_CAM_BREAKOUT_R3S3_V02_5MIN", "side": "LONG",
                "pnl": 1.0, "entry_time": f["time"], "exit_time": f["time"]}
               for f in fills if not from_date or f["time"][:10] >= from_date]
        return {"closed_clean": rts}
    monkeypatch.setattr(a, "_pair_alpaca_fills_lifo", pair)
    c = a.app.test_client()
    q = "/api/ticker/breakdown?ticker=XLK&from_date={}&to_date=" + TODAY.isoformat()
    d90 = c.get(q.format((TODAY - timedelta(days=90)).isoformat())).get_json()
    d180 = c.get(q.format((TODAY - timedelta(days=180)).isoformat())).get_json()
    assert len(d90["trades"]) == 2 and len(d180["trades"]) == 3 and d180["history_limited"] == []
    book.fail = True
    a._long_fills_cache.clear()
    dall = c.get(q.format("")).get_json()
    assert dall["history_limited"] == ["Kairos Farm"] and len(dall["trades"]) == 2


def test_the_page_offers_180d_and_all():
    html = a.app.test_client().get("/tickers").get_data(as_text=True)
    assert 'data-days="180"' in html and f'data-days="{a.ALL_HISTORY_DAYS}"' in html
    assert "const ALL_DAYS = 730;" in html and "history_limited" in html
