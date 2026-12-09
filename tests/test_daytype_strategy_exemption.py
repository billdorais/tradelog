"""Per-STRATEGY exemption from the day-type gate (2026-12-08).

The ticker exemption frees every strategy on a ticker, including ones a book picks up
later. The user wanted INTC Breakout R3S3 on Crew Live to skip the day-type gate while
anything else on INTC still obeys it, so a strategy can now be exempted by its full name.
"""
from __future__ import annotations

import json
import os
import sqlite3

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")
for _k in ("ALPACA_KEY", "COINBASE_KEY", "IB_HOST", "IB_HOST_LIVE", "DATABASE_URL"):
    os.environ.pop(_k, None)

import pytest

import app as a

DAY = "2026-12-08"
INTC_BO = "INTC_CAM_BREAKOUT_R3S3_V02_5MIN"


@pytest.fixture
def gated(monkeypatch):
    """Day-type gate on for Crew Live; today classifies as Inside (breakouts blocked)."""
    monkeypatch.setattr(a, "DAYTYPE_GATE_ENABLED", True)
    monkeypatch.setattr(a, "DAYTYPE_GATE_ACCOUNTS", {"alpaca6", "alpaca2"})
    monkeypatch.setattr(a, "_get_day_classification", lambda tk, d: {"day_type": "Inside"})
    monkeypatch.delenv("DAYTYPE_EXEMPT_ALPACA6", raising=False)


def _override(monkeypatch, daytype, tag="alpaca6"):
    monkeypatch.setattr(a, "_gates_acct_cache", {tag: {"daytype": daytype}})
    monkeypatch.setattr(a, "_gates_acct_ts", float("inf"))


def _blocked(strategy, tag="alpaca6"):
    return a._daytype_gate_block(strategy, strategy.split("_", 1)[0], DAY, tag)[0]


def test_the_exempt_strategy_trades_on_a_blocked_day(monkeypatch, gated):
    _override(monkeypatch, {"exempt_strategies": [INTC_BO]})
    assert _blocked(INTC_BO) is False


def test_another_strategy_on_the_same_ticker_still_obeys_the_gate(monkeypatch, gated):
    _override(monkeypatch, {"exempt_strategies": [INTC_BO]})
    assert _blocked("INTC_CAM_BREAKOUT_R4S4_V02_5MIN") is True
    assert _blocked("NVDA_CAM_BREAKOUT_R3S3_V02_5MIN") is True


def test_an_exemption_alone_does_not_switch_the_gate_off(monkeypatch, gated):
    """Same trap the ticker exemption fell into: an override holding only exemptions
    must not read as "this book has the gate off"."""
    _override(monkeypatch, {"exempt_strategies": [INTC_BO]})
    assert _blocked("PLTR_CAM_BREAKOUT_R3S3_V02_5MIN") is True


def test_other_books_are_untouched(monkeypatch, gated):
    _override(monkeypatch, {"exempt_strategies": [INTC_BO]}, tag="alpaca6")
    assert _blocked(INTC_BO, tag="alpaca2") is True


@pytest.fixture
def saved(monkeypatch, tmp_path):
    db = str(tmp_path / "g.db")
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE app_settings (key TEXT PRIMARY KEY, value TEXT)")
    conn.commit()
    conn.close()
    store = {}
    monkeypatch.setattr(a, "_load_setting", lambda k, d=None: store.get(k, d))
    monkeypatch.setattr(a, "_save_setting", lambda k, v: store.__setitem__(k, v))
    monkeypatch.setattr(a, "_gates_acct_cache", {})
    monkeypatch.setattr(a, "_gates_acct_ts", 0.0)
    a.app.config["TESTING"] = True
    return store


def _post(body):
    # "alpaca6" rather than "6": account 6 has no keys under test, and the endpoint accepts a tag.
    return a.app.test_client().post("/api/routing/account_gates", json={"account": "alpaca6", **body})


def test_the_routing_endpoint_saves_and_clears_it(saved):
    r = _post({"daytype": "inherit", "daytype_exempt": "AAPL",
               "daytype_exempt_strategies": "intc_cam_breakout_r3s3_v02_5min, "})
    assert r.status_code == 200, r.get_json()
    dt = json.loads(saved["GATES_BY_ACCOUNT"])["alpaca6"]["daytype"]
    assert dt == {"exempt_tickers": ["AAPL"], "exempt_strategies": [INTC_BO]}
    # Saving the other gate settings keeps it (the ticker list already behaved this way).
    _post({"daytype": "inherit"})
    assert json.loads(saved["GATES_BY_ACCOUNT"])["alpaca6"]["daytype"]["exempt_strategies"] == [INTC_BO]
    _post({"daytype": "on"})
    assert json.loads(saved["GATES_BY_ACCOUNT"])["alpaca6"]["daytype"] == \
        {"enabled": True, "exempt_tickers": ["AAPL"], "exempt_strategies": [INTC_BO]}
    _post({"daytype": "inherit", "daytype_exempt_strategies": ""})
    assert "exempt_strategies" not in json.loads(saved["GATES_BY_ACCOUNT"])["alpaca6"]["daytype"]


def test_a_ticker_or_junk_is_refused_as_a_strategy_name(saved):
    r = _post({"daytype": "inherit", "daytype_exempt_strategies": "INTC"})
    assert r.status_code == 400 and "full name" in r.get_json()["error"]
    assert _post({"daytype": "inherit", "daytype_exempt_strategies": "INTC_CAM;DROP"}).status_code == 400


def test_the_routing_page_has_the_field():
    html = open("templates/routing.html", encoding="utf-8").read()
    assert 'id="crewDaytypeExemptStrats"' in html and "daytype_exempt_strategies:" in html
    assert "exempt_strategies || []" in html
