"""Crew Live results page: the real-money book split into ORB vs Camarilla, by strategy and
by ticker, from the same round-trips the dashboard pairs."""
from __future__ import annotations

import os

os.environ.setdefault("WEBHOOK_TOKEN", "test-token")

import pytest
from flask import jsonify

import app as a
from routes import crew_live_results as R


def _rt(day, tk, strat, pnl, side="LONG", t0="14:40", t1="14:52"):
    return {"date": day, "ticker": tk, "strategy": strat, "side": side, "pnl": pnl, "qty": 3,
            "entry_price": 100.0, "exit_price": 101.0, "exit_reason": "Trail",
            "entry_time": f"{day}T{t0}:00Z", "exit_time": f"{day}T{t1}:00Z"}


CLOSED = [
    _rt("2026-11-23", "QQQ", "QQQ_ORB", 12.0, t1="15:10"),
    _rt("2026-11-23", "PLTR", "PLTR_CAM_BREAKOUT_R3S3_V02_5MIN", -4.0),
    _rt("2026-11-24", "QQQ", "QQQ_CAM_BREAKOUT_R4S4_V02_5MIN", 6.0, side="SHORT"),
    _rt("2026-11-25", "PLTR", "PLTR_CAM_BREAKOUT_R3S3_V02_5MIN", -3.0),
    _rt("2026-11-25", "SPCX", "SPCX_ORB", -10.0),
]


def test_family_and_names():
    assert R.family("QQQ_ORB") == "ORB" and R.family("QQQ_CAM_REVERSAL_R4S4_V02_5MIN") == "Camarilla"
    assert R.family("Unknown") == "Other"
    assert R.short_name("PLTR_CAM_BREAKOUT_R3S3_V02_5MIN") == "PLTR Breakout R3S3"
    assert R.short_name("QQQ_ORB") == "QQQ ORB"


def test_build_groups_and_running_totals():
    d = R.build(CLOSED)
    assert d["dates"] == ["2026-11-23", "2026-11-24", "2026-11-25"]
    assert d["summary"]["net"] == 1.0 and d["summary"]["trades"] == 5
    assert d["curve"] == [8.0, 14.0, 1.0]
    fam = {f["key"]: f for f in d["families"]}
    assert fam["ORB"]["net"] == 2.0 and fam["Camarilla"]["net"] == -1.0
    assert fam["ORB"]["curve"] == [12.0, 12.0, 2.0]                 # carries forward on a day off
    pltr = next(s for s in d["strategies"] if s["key"].startswith("PLTR"))
    assert (pltr["name"], pltr["family"], pltr["trades"], pltr["net"], pltr["wins"]) == ("PLTR Breakout R3S3", "Camarilla", 2, -7.0, 0)
    qqq = next(t for t in d["tickers"] if t["key"] == "QQQ")
    assert qqq["by_family"] == {"Camarilla": 6.0, "ORB": 12.0} and qqq["net"] == 18.0
    assert [t["key"] for t in d["tickers"]] == ["QQQ", "PLTR", "SPCX"]            # best first
    # exit order: −4, +12, +6 (peak 14), −3, −10 (down to 1) → 13
    assert d["summary"]["max_dd"] == 13.0
    assert d["summary"]["longs"] == 4 and d["summary"]["shorts"] == 1


def test_endpoint_reads_account_6_through_the_dashboard_analysis(monkeypatch):
    monkeypatch.setattr(a, "ACCOUNTS_BY_NUM", {**a.ACCOUNTS_BY_NUM, "6": {"num": "6"}})
    seen = {}

    def fake_analysis():
        from flask import request
        seen.update(request.args.to_dict())
        return jsonify({"closed": CLOSED, "orphans": [{}], "equity_curve": []})
    monkeypatch.setitem(a.app.view_functions, "api_alpaca_analysis", fake_analysis)
    c = a.app.test_client()
    d = c.get("/api/crew_live/results?from=2026-11-01&to=2026-11-30").get_json()
    assert seen == {"account": "6", "from_date": "2026-11-01", "to_date": "2026-11-30"}
    assert d["summary"]["trades"] == 5 and d["orphans"] == 1 and d["range"] == {"from": "2026-11-01", "to": "2026-11-30"}
    assert c.get("/api/crew_live/results?from=nope").status_code == 400


def test_endpoint_says_so_when_crew_live_is_not_configured(monkeypatch):
    monkeypatch.setattr(a, "ACCOUNTS_BY_NUM", {k: v for k, v in a.ACCOUNTS_BY_NUM.items() if k != "6"})
    r = a.app.test_client().get("/api/crew_live/results")
    assert r.status_code == 404 and "Crew Live" in r.get_json()["error"]


@pytest.mark.parametrize("path", ["/", "/orb", "/farms", "/crew", "/routing", "/journal", "/crew-live"])
def test_the_page_is_on_every_menu(path):
    a.app.config["TESTING"] = True
    html = a.app.test_client().get(path).get_data(as_text=True)
    assert 'href="/crew-live"' in html


def test_lines_can_be_picked_out_by_hovering():
    """Hovering a line, its legend entry or its table row brings it forward and fades the
    rest (as on the Farm Leaders overlay), on the Crew Live and ORB pages alike."""
    c = a.app.test_client()
    for path, wired in (("/crew-live", ("LF.track(chart);", "LF.rows($('tStrat'), () => S.charts.sl);",
                                        "LF.rows($('tTk'), () => S.charts.tl);", '<tr data-line="${_esc(r.name)}">')),
                        ("/orb", ("LF.track(L6.chart);", "LF.track(PF.chart);", "LF.rows($('l6Perf'), () => L6.chart);",
                                  "LF.rows($('pfOut'), () => PF.chart);", '<tr data-line="${_esc(p.tk)}">'))):
        html = c.get(path).get_data(as_text=True)
        assert "const LF = {" in html and "onHover: LF.onHover" in html and "...LF.options().legend" in html
        for w in wired:
            assert w in html, (path, w)
