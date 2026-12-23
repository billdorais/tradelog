"""Dashboard chart: P&L as a percent of the account's value when the range starts."""
from __future__ import annotations

import os

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")

import pytest

import app as a

HIST = [{"time": "2026-11-30", "equity": 6500.0, "pnl": 10.0},
        {"time": "2026-12-01", "equity": 6540.0, "pnl": 40.0},
        {"time": "2026-12-02", "equity": 6520.0, "pnl": -20.0}]


class Broker:
    def __init__(self):
        self.calls = []

    def get_portfolio_history(self, period="1M", timeframe="1D"):
        self.calls.append(period)
        return list(HIST)


@pytest.fixture
def client(monkeypatch):
    br = Broker()
    monkeypatch.setattr(a, "ACCOUNTS_BY_NUM", {"6": {"num": "6", "broker": br}})
    a._start_equity_cache.clear()
    return a.app.test_client(), br


def test_the_base_is_the_close_before_the_range(client):
    c, br = client
    d = c.get("/api/alpaca/start_equity?account=6&from=2026-12-02").get_json()
    assert (d["equity"], d["as_of"], d["basis"]) == (6540.0, "2026-12-01", "close")
    c.get("/api/alpaca/start_equity?account=6&from=2026-12-02")
    assert len(br.calls) == 1                                    # cached


def test_a_range_before_the_history_uses_the_first_days_opening_value(client):
    c, _ = client
    d = c.get("/api/alpaca/start_equity?account=6&from=2026-11-01").get_json()
    assert (d["equity"], d["as_of"], d["basis"]) == (6490.0, "2026-11-30", "open")      # 6500 − 10
    d = c.get("/api/alpaca/start_equity?account=6").get_json()                          # All
    assert d["equity"] == 6490.0


def test_bad_input(client):
    c, _ = client
    assert c.get("/api/alpaca/start_equity?account=6&from=12/01").status_code == 400
    assert c.get("/api/alpaca/start_equity?account=9&from=2026-12-01").status_code == 404


def test_the_chart_shows_the_percent():
    html = a.app.test_client().get("/").get_data(as_text=True)
    assert 'id="equityPct"' in html
    assert "if (displayCurve.length) _showEquityPct(account, fromDate, lastVal);" in html
    assert "const pb = ctx.chart.$pctBase;" in html and "if (chart !== equityChartInstance) return;" in html
