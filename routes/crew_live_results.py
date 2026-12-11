"""Crew Live results: what the real-money book has done, by family, strategy and ticker.

Crew Live (account 6) trades two kinds of entry side by side: the crew's Camarilla
rules (QQQ_CAM_BREAKOUT_R3S3_V02_5MIN, …) and the ORB engine's brackets (QQQ_ORB, …).
The round-trips come from /api/alpaca/analysis?account=6 — the same LIFO pairing and
strategy labels as the dashboard, so the totals here agree with it — and are grouped
three ways, each with a running total by day for the charts.
"""
from __future__ import annotations

import re
from datetime import date, datetime

from flask import Blueprint, jsonify, render_template, request

crew_live_results_bp = Blueprint("crew_live_results", __name__)

ACCOUNT = "6"


def _app():
    import app as _a
    return _a


def family(strategy: str) -> str:
    s = (strategy or "").upper()
    if s.endswith("_ORB") or s == "ORB":
        return "ORB"
    if "_CAM_" in s:
        return "Camarilla"
    return "Other"


def short_name(strategy: str) -> str:
    """QQQ_CAM_BREAKOUT_R3S3_V02_5MIN → 'QQQ Breakout R3S3'; QQQ_ORB → 'QQQ ORB'."""
    s = (strategy or "").upper()
    m = re.match(r"^([A-Z.]+)_CAM_([A-Z]+)_(R\dS\d)", s)
    if m:
        return f"{m.group(1)} {m.group(2).title()} {m.group(3)}"
    if s.endswith("_ORB"):
        return f"{s[:-4]} ORB"
    return strategy or "Unknown"


def _hold_min(t):
    try:
        a = datetime.fromisoformat(t["entry_time"].replace("Z", "+00:00"))
        b = datetime.fromisoformat(t["exit_time"].replace("Z", "+00:00"))
        return (b - a).total_seconds() / 60
    except Exception:
        return None


def stats(trades: list) -> dict:
    """Trade-order stats for one group (trades sorted by exit time)."""
    n = len(trades)
    if not n:
        return {"trades": 0}
    pnl = [t["pnl"] for t in trades]
    wins = [p for p in pnl if p > 0]
    losses = [p for p in pnl if p <= 0]
    run = peak = dd = 0.0
    for p in pnl:
        run += p
        peak = max(peak, run)
        dd = max(dd, peak - run)
    days = {}
    for t in trades:
        days[t["date"]] = days.get(t["date"], 0.0) + t["pnl"]
    holds = [h for h in (_hold_min(t) for t in trades) if h is not None]
    gl = -sum(losses)
    return {
        "trades": n, "wins": len(wins), "win_rate": round(100 * len(wins) / n, 1),
        "net": round(sum(pnl), 2), "avg": round(sum(pnl) / n, 2),
        "profit_factor": round(sum(wins) / gl, 2) if gl > 0 else None,
        "best": round(max(pnl), 2), "worst": round(min(pnl), 2), "max_dd": round(dd, 2),
        "days": len(days), "green_days": sum(1 for v in days.values() if v > 0),
        "avg_hold_min": round(sum(holds) / len(holds), 1) if holds else None,
        "longs": sum(1 for t in trades if t["side"] == "long"),
        "shorts": sum(1 for t in trades if t["side"] == "short"),
        "last": max(t["date"] for t in trades),
    }


def build(closed: list) -> dict:
    """Group the round-trips by family, strategy and ticker, with a running total per
    trading day for each group (a group carries its total forward on days it didn't trade)."""
    trades = []
    for c in closed or []:
        strat = c.get("strategy") or "Unknown"
        trades.append({
            "date": (c.get("date") or (c.get("exit_time") or "")[:10]),
            "ticker": (c.get("ticker") or "").upper(),
            "strategy": strat, "name": short_name(strat), "family": family(strat),
            "side": (c.get("side") or "").lower(),
            "qty": c.get("qty"), "entry_price": c.get("entry_price"), "exit_price": c.get("exit_price"),
            "entry_time": c.get("entry_time"), "exit_time": c.get("exit_time"),
            "exit_reason": c.get("exit_reason"), "pnl": round(float(c.get("pnl") or 0), 2),
        })
    trades.sort(key=lambda t: (t["exit_time"] or t["date"] or ""))
    dates = sorted({t["date"] for t in trades if t["date"]})

    def grouped(key):
        g = {}
        for t in trades:
            g.setdefault(t[key], []).append(t)
        return g

    def curve(ts):
        by_day = {}
        for t in ts:
            by_day[t["date"]] = by_day.get(t["date"], 0.0) + t["pnl"]
        run, out = 0.0, []
        for d in dates:
            run += by_day.get(d, 0.0)
            out.append(round(run, 2))
        return out

    def section(key, extra=None):
        rows = []
        for k, ts in grouped(key).items():
            row = {"key": k, **stats(ts), "curve": curve(ts)}
            if extra:
                row.update(extra(k, ts))
            rows.append(row)
        rows.sort(key=lambda r: -r["net"])
        return rows

    return {
        "dates": dates,
        "summary": stats(trades),
        "curve": curve(trades),
        "families": section("family"),
        "strategies": section("strategy", lambda k, ts: {"name": ts[0]["name"], "family": ts[0]["family"],
                                                          "ticker": ts[0]["ticker"]}),
        "tickers": section("ticker", lambda k, ts: {
            "by_family": {f: round(sum(t["pnl"] for t in ts if t["family"] == f), 2)
                          for f in sorted({t["family"] for t in ts})}}),
        "trades": trades,
    }


@crew_live_results_bp.route("/crew-live")
def crew_live_page():
    return render_template("crew_live.html")


@crew_live_results_bp.route("/api/crew_live/results")
def api_results():
    a = _app()
    if ACCOUNT not in a.ACCOUNTS_BY_NUM:
        return jsonify({"error": "Crew Live (account 6) isn't configured on this server"}), 404
    frm = (request.args.get("from") or "").strip()[:10]
    to = (request.args.get("to") or "").strip()[:10]
    for v in (frm, to):
        if v:
            try:
                date.fromisoformat(v)
            except ValueError:
                return jsonify({"error": "from and to must be YYYY-MM-DD"}), 400
    with a.app.test_client() as c:
        r = c.get("/api/alpaca/analysis", query_string={"account": ACCOUNT, "from_date": frm, "to_date": to})
        d = r.get_json(silent=True) or {}
    if r.status_code != 200 or d.get("error"):
        return jsonify({"error": d.get("error") or f"analysis failed ({r.status_code})"}), 502
    out = build(d.get("closed") or [])
    out.update(range={"from": frm, "to": to}, orphans=len(d.get("orphans") or []),
               fills_unavailable=bool(d.get("fills_unavailable")))
    return jsonify(out)
