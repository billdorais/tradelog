"""Nasdaq opening-range breakout (ORB) with a moving-average trend filter — replay only.

Rules (defaults; every one is a parameter, see DEFAULTS):
  - Opening range: the highest high and lowest low of bars starting 09:00–09:29 ET.
    Fixed for the day once 09:30 passes.
  - From 09:30, watch 5-minute candles. A candle that CLOSES above the range high is a
    long breakout, below the range low a short one. Wicks do not count. Only candles
    that close by 10:30 qualify.
  - Trend filter on 15-minute bars: long needs SMA(50) > SMA(200), short SMA(50) <
    SMA(200); equal skips. Only 15-minute bars that had COMPLETED when the breakout
    candle closed are used, so nothing from the future leaks in.
  - The first breakout is the day's only chance: if the filter rejects it the day is
    skipped (retry_after_filter=True keeps scanning instead).
  - Entry: the open of the first bar after the breakout candle closes, plus slippage.
  - Stop: the opposite side of the range. Risk = |entry − stop| from the ACTUAL fill.
  - Target: entry ± target_r × risk. Exit at target, stop, or 15:55 ET, whichever first.
    No overnight positions.
  - Gap days (off unless gap_pct > 0): if the price at the range end is gap_pct % or more
    from the prior session's close (gap_dir "down": only below it), then with gap_action
    "wait" the range end and the last entry both move gap_delay minutes later, so the bounce
    right after a big gap is part of the range; with "block" the range is normal but a
    breakout against the gap (a long after a gap down) is ignored.

Simulation is on the finest bars supplied (1-minute recommended). When one bar touches
both the stop and the target and the order is unknown, the stop is assumed to come
first (same_bar="stop_first"), which is the conservative reading. A bar that OPENS past
the stop fills at that open (a gap), not at the stop.

R is NET of costs: realized $ / initial risk $. A trade that exits exactly at the 3R
target therefore books slightly under 3R once commission and slippage are paid.

Nothing here places orders. It only reads bars and returns numbers.
"""
from __future__ import annotations

import io
import math
import random
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone

import numpy as np
import pandas as pd

ET = "America/New_York"

# Point values and tick sizes from the CME contract specs. commission is a per-side,
# per-contract all-in guess (broker + exchange + NFA); override it per run.
CONTRACTS = {
    "NQ":  {"label": "E-mini Nasdaq-100 (NQ)", "tick": 0.25, "point_value": 20.0, "commission": 2.25},
    "MNQ": {"label": "Micro E-mini Nasdaq-100 (MNQ)", "tick": 0.25, "point_value": 2.0, "commission": 0.62},
    "QQQ": {"label": "QQQ shares (stand-in for NQ)", "tick": 0.01, "point_value": 1.0, "commission": 0.0},
}

DEFAULTS = {
    "or_start": "09:00",
    "or_end": "09:30",
    "breakout_tf": 5,            # minutes
    "trend_tf": 15,              # minutes
    "fast_sma": 50,
    "slow_sma": 200,
    "target_r": 3.0,
    "stop": "opposite",          # opposite | midpoint
    "last_entry": "10:30",       # last candle CLOSE that may trigger an entry
    "forced_exit": "15:55",
    "max_trades_per_day": 1,
    "trend_filter": True,
    "retry_after_filter": False,
    "same_bar": "stop_first",    # stop_first (conservative) | target_first
    "contracts": 1,
    "slippage_ticks": 1.0,       # per market fill (entry, stop, time exit); targets are limits
    "commission": None,          # per side per contract; None = the contract's default
    # Exit management (0 = off). Once the trade is be_at_r R in profit, the stop moves
    # to the entry price; with trail_r > 0 it then trails trail_r R behind the best
    # price reached, never below the entry. trail_r == be_at_r = "trail from breakeven".
    "be_at_r": 0.0,
    "trail_r": 0.0,
    # Gap days (0 = off). When the price at the range end is gap_pct % or more away from
    # the prior session's 16:00 close, the opening range runs gap_delay minutes longer and
    # the last entry moves by the same amount. The post-gap bounce (shorts covering after
    # a gap down) then sits INSIDE the range instead of triggering a false breakout.
    "gap_pct": 0.0,
    "gap_delay": 30,
    "gap_dir": "both",           # both | down: which gaps count
    # wait: the range runs gap_delay minutes longer (above). block: the normal range, but a
    # breakout AGAINST the gap (a long after a gap down) is ignored and the scan goes on
    # for one with it.
    "gap_action": "wait",
}

TARGET_GRID = (2.5, 3.0, 3.5, 4.0)
SKIP_REASONS = ("no_range_data", "flat_range", "no_breakout", "trend_warmup",
                "trend_filter", "trend_equal", "no_entry_bar", "entry_beyond_stop")


def _hm(s) -> int:
    """'09:30' → minutes after midnight."""
    if isinstance(s, (int, float)):
        return int(s)
    h, m = str(s).strip().split(":")
    return int(h) * 60 + int(m)


def _fmt_hm(m: int) -> str:
    return f"{m // 60:02d}:{m % 60:02d}"


def normalize_params(p: dict | None) -> dict:
    """Defaults filled in and every value checked. Raises ValueError on a bad one."""
    out = dict(DEFAULTS)
    for k, v in (p or {}).items():
        if k in out and v is not None and v != "":
            out[k] = v
    try:
        for k in ("or_start", "or_end", "last_entry", "forced_exit"):
            out[k] = _fmt_hm(_hm(out[k]))
        for k in ("breakout_tf", "trend_tf", "fast_sma", "slow_sma", "max_trades_per_day", "contracts", "gap_delay"):
            out[k] = int(out[k])
        for k in ("target_r", "slippage_ticks", "be_at_r", "trail_r", "gap_pct"):
            out[k] = float(out[k])
        if out["commission"] is not None:
            out["commission"] = float(out["commission"])
        for k in ("trend_filter", "retry_after_filter"):
            v = out[k]
            out[k] = v if isinstance(v, bool) else str(v).strip().lower() in ("1", "true", "yes", "on")
    except (TypeError, ValueError) as e:
        raise ValueError(f"bad parameter: {e}")
    if not _hm(out["or_start"]) < _hm(out["or_end"]) < _hm(out["last_entry"]) < _hm(out["forced_exit"]):
        raise ValueError("times must run or_start < or_end < last_entry < forced_exit")
    if out["breakout_tf"] not in (1, 2, 3, 5, 10, 15, 30) or out["trend_tf"] not in (5, 10, 15, 30, 60):
        raise ValueError("breakout_tf must be 1/2/3/5/10/15/30 and trend_tf 5/10/15/30/60 minutes")
    if not 1 <= out["fast_sma"] < out["slow_sma"] <= 1000:
        raise ValueError("need 1 <= fast_sma < slow_sma <= 1000")
    if not 0.25 <= out["target_r"] <= 20:
        raise ValueError("target_r must be between 0.25 and 20")
    if not 0 <= out["be_at_r"] <= 10 or not 0 <= out["trail_r"] <= 10:
        raise ValueError("be_at_r and trail_r must be between 0 and 10 R (0 = off)")
    if out["trail_r"] > 0 and out["be_at_r"] <= 0:
        raise ValueError("trail_r needs be_at_r: the trail starts when breakeven arms")
    if not 0 <= out["gap_pct"] <= 20 or not 5 <= out["gap_delay"] <= 120:
        raise ValueError("gap_pct must be 0-20 % (0 = off) and gap_delay 5-120 minutes")
    if out["gap_dir"] not in ("both", "down") or out["gap_action"] not in ("wait", "block"):
        raise ValueError("gap_dir must be both or down, gap_action wait or block")
    if (out["gap_pct"] > 0 and out["gap_action"] == "wait"
            and _hm(out["last_entry"]) + out["gap_delay"] >= _hm(out["forced_exit"])):
        raise ValueError("on a gap day the last entry (moved by gap_delay) must still be before forced_exit")
    if out["stop"] not in ("opposite", "midpoint"):
        raise ValueError("stop must be opposite or midpoint")
    if out["same_bar"] not in ("stop_first", "target_first"):
        raise ValueError("same_bar must be stop_first or target_first")
    if not 1 <= out["max_trades_per_day"] <= 10 or not 1 <= out["contracts"] <= 10_000:
        raise ValueError("max_trades_per_day must be 1-10 and contracts 1-10000")
    if not 0 <= out["slippage_ticks"] <= 100 or (out["commission"] is not None and not 0 <= out["commission"] <= 1000):
        raise ValueError("slippage_ticks must be 0-100 and commission 0-1000")
    return out


# ── data ─────────────────────────────────────────────────────────────────────

def frame_from_bars(bars) -> pd.DataFrame:
    """Kairos bar dicts (time, open, high, low, close[, volume]) → OHLC frame. Naive
    times are taken as UTC, which is what the Alpaca fetcher returns."""
    df = pd.DataFrame(bars)
    if df.empty:
        raise ValueError("no bars")
    idx = pd.DatetimeIndex(pd.to_datetime(df.pop("time")))
    df.index = idx.tz_localize("UTC") if idx.tz is None else idx
    return df


def parse_csv(raw, tz: str = ET, filename: str = "") -> pd.DataFrame:
    """A vendor CSV of OHLC bars → frame. Accepts one datetime column (datetime,
    timestamp, time, date, ts_event, …) or separate date + time columns; epoch seconds,
    milliseconds or nanoseconds; and case-insensitive open/high/low/close[/volume].
    Naive timestamps are read in `tz`; timestamps with an offset keep it.
    Each timestamp must be the bar's START (the usual vendor convention)."""
    import csv as _csv
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    name = (filename or "").lower()
    comp = "gzip" if name.endswith(".gz") or raw[:2] == b"\x1f\x8b" else \
           "zip" if name.endswith(".zip") or raw[:2] == b"PK" else None
    if comp:
        head = pd.read_csv(io.BytesIO(raw), compression=comp, nrows=0, sep=None, engine="python")
        sep = "," if len(head.columns) > 1 else None
    else:
        sample = raw[:4096].decode("utf-8-sig", errors="replace")
        try:
            sep = _csv.Sniffer().sniff(sample.splitlines()[0] if sample else ",", delimiters=",;\t|").delimiter
        except _csv.Error:
            sep = ","
    if sep is None:
        df = pd.read_csv(io.BytesIO(raw), compression=comp, sep=None, engine="python")
    else:
        df = pd.read_csv(io.BytesIO(raw), compression=comp, sep=sep)
    cols = {c.strip().lower().lstrip("<").rstrip(">"): c for c in df.columns}
    need = {k: cols.get(k) or next((cols[c] for c in cols if c.startswith(k)), None)
            for k in ("open", "high", "low", "close")}
    if any(v is None for v in need.values()):
        raise ValueError(f"CSV needs open/high/low/close columns; found {list(df.columns)}")
    dt_col = next((cols[c] for c in ("datetime", "timestamp", "ts_event", "date_time", "time", "date")
                   if c in cols), None)
    if dt_col is None:
        raise ValueError("CSV needs a datetime/timestamp column (or date + time)")
    s = df[dt_col]
    if "date" in cols and "time" in cols and dt_col in (cols["date"], cols["time"]):
        s = df[cols["date"]].astype(str) + " " + df[cols["time"]].astype(str)
    if pd.api.types.is_numeric_dtype(s):
        v = float(pd.Series(s).abs().median())
        unit = "ns" if v > 1e17 else "us" if v > 1e14 else "ms" if v > 1e11 else "s"
        idx = pd.DatetimeIndex(pd.to_datetime(s, unit=unit, utc=True))
    else:
        try:
            idx = pd.DatetimeIndex(pd.to_datetime(s, errors="coerce", format="mixed"))
        except (ValueError, TypeError):   # offsets change at DST (-04:00 / -05:00) → via UTC
            idx = pd.DatetimeIndex(pd.to_datetime(s, utc=True, errors="coerce", format="mixed"))
        if idx.isna().mean() > 0.01:
            raise ValueError("could not read the datetime column")
        if idx.tz is None:
            idx = idx.tz_localize(tz, ambiguous="NaT", nonexistent="NaT")
    out = pd.DataFrame({k: pd.to_numeric(df[c], errors="coerce").to_numpy() for k, c in need.items()}, index=idx)
    vol = next((cols[c] for c in cols if c.startswith("vol")), None)
    if vol is not None:
        out["volume"] = pd.to_numeric(df[vol], errors="coerce").to_numpy()
    out = out[out.index.notna()]
    if out.empty:
        raise ValueError("no usable rows in the CSV")
    return out


@dataclass
class Market:
    """Bars in ET, plus resampled candles cached by size. Build once, simulate many."""
    base: pd.DataFrame
    base_min: int
    days: list = field(default_factory=list)          # trading dates in the data
    _day_rng: dict = field(default_factory=dict)      # date → (i0, i1) into base
    _cache: dict = field(default_factory=dict)

    @classmethod
    def from_frame(cls, df: pd.DataFrame) -> "Market":
        d = df[["open", "high", "low", "close"]].astype(float).copy()
        if d.index.tz is None:
            raise ValueError("bars need a timezone")
        d.index = d.index.tz_convert(ET).as_unit("ns")   # all arithmetic below is in ns
        d = d[~d.index.duplicated(keep="last")].sort_index()
        d = d.dropna()
        d = d[(d["high"] >= d["low"]) & (d["open"] > 0)]
        if len(d) < 10:
            raise ValueError("fewer than 10 usable bars")
        steps = np.diff(d.index.asi8) // 60_000_000_000
        steps = steps[(steps > 0) & (steps <= 60)]
        base_min = int(np.median(steps)) if len(steps) else 1
        if base_min not in (1, 2, 3, 5):
            raise ValueError(f"bars look like {base_min}-minute bars; supply 1, 2, 3 or 5-minute bars")
        m = cls(base=d, base_min=base_min)
        key = (d.index.year * 10000 + d.index.month * 100 + d.index.day).to_numpy()
        cuts = np.concatenate(([0], np.flatnonzero(np.diff(key)) + 1, [len(d)]))
        for a, b in zip(cuts[:-1], cuts[1:]):
            k = int(key[a])
            dd = date(k // 10000, k // 100 % 100, k % 100)
            m._day_rng[dd] = (int(a), int(b))
            m.days.append(dd)
        m._t = d.index.asi8
        m._o, m._h, m._l, m._c = (d[k].to_numpy() for k in ("open", "high", "low", "close"))
        m._mins = (d.index.hour * 60 + d.index.minute).to_numpy()
        return m

    def candles(self, minutes: int) -> dict:
        """Clock-aligned candles of `minutes`, each labelled by its START, with arrays
        start_ns, end_ns, close. A candle exists only if some base bar fell in it."""
        if minutes in self._cache:
            return self._cache[minutes]
        if minutes % self.base_min:
            raise ValueError(f"{minutes}-minute candles can't be built from {self.base_min}-minute bars")
        r = (self.base.resample(f"{minutes}min", label="left", closed="left", origin="epoch")
             .agg({"open": "first", "high": "max", "low": "min", "close": "last"}).dropna())
        r.index = r.index.as_unit("ns")
        st = r.index.asi8
        out = {"start": st, "end": st + minutes * 60_000_000_000, "close": r["close"].to_numpy(),
               "mins": (r.index.hour * 60 + r.index.minute).to_numpy()}
        self._cache[minutes] = out
        return out

    def sma(self, minutes: int, n: int) -> np.ndarray:
        key = ("sma", minutes, n)
        if key not in self._cache:
            c = self.candles(minutes)["close"]
            self._cache[key] = pd.Series(c).rolling(n, min_periods=n).mean().to_numpy()
        return self._cache[key]


# ── simulation ───────────────────────────────────────────────────────────────

def _round_tick(px, tick, up):
    q = px / tick
    return (math.ceil(q - 1e-9) if up else math.floor(q + 1e-9)) * tick


def ready_date(m: Market, params: dict) -> date | None:
    """First trading day on which the slow SMA already exists at the opening-range end,
    so a run never counts days where the trend filter could not have been read."""
    p = normalize_params(params)
    slow = m.sma(p["trend_tf"], p["slow_sma"])
    ok = np.flatnonzero(~np.isnan(slow))
    if not len(ok):
        return None
    ready_ns = int(m.candles(p["trend_tf"])["end"][ok[0]])
    or1 = _hm(p["or_end"])
    for d in m.days:
        i0, i1 = m._day_rng[d]
        j = i0 + int(np.searchsorted(m._mins[i0:i1], or1))
        if j < i1 and int(m._t[j]) >= ready_ns:
            return d
    return None


def _signal_ctx(m: Market, p: dict) -> dict:
    """Per-run arrays day_signal reads (candles, SMAs, times). p must be normalized."""
    or0, or1 = _hm(p["or_start"]), _hm(p["or_end"])
    return {"bk": m.candles(p["breakout_tf"]), "tr": m.candles(p["trend_tf"]),
            "fast": m.sma(p["trend_tf"], p["fast_sma"]), "slow": m.sma(p["trend_tf"], p["slow_sma"]),
            "or0": or0, "or1": or1, "last_entry": _hm(p["last_entry"]),
            "min_or_bars": max(1, math.ceil(0.5 * (or1 - or0) / m.base_min)),
            "day_pos": {d: i for i, d in enumerate(m.days)}}


SESSION_CLOSE = 16 * 60


def gap_pct(m: Market, d: date, at_min: int, ctx: dict | None = None) -> float | None:
    """Signed % from the prior session's close (its last bar starting before 16:00) to the
    close of d's last bar starting before at_min. None when either side has no bars, e.g.
    the first day of the data or a live frame without the prior session."""
    pos = (ctx or {}).get("day_pos") or {x: i for i, x in enumerate(m.days)}
    k = pos.get(d)
    if not k or d not in m._day_rng:
        return None
    i0, i1 = m._day_rng[d]
    j = i0 + int(np.searchsorted(m._mins[i0:i1], at_min)) - 1
    if j < i0:
        return None
    for back in range(k - 1, max(-1, k - 6), -1):           # skip a prior date with no regular bars
        p0, p1 = m._day_rng[m.days[back]]
        q = p0 + int(np.searchsorted(m._mins[p0:p1], SESSION_CLOSE)) - 1
        if q >= p0 and m._mins[q] >= 9 * 60 + 30:
            prev = float(m._c[q])
            return (float(m._c[j]) - prev) / prev * 100 if prev > 0 else None
    return None


def _day_ns(d: date, minutes: int) -> int:
    """Epoch ns of `minutes` after midnight ET on d."""
    return int(pd.Timestamp(datetime.combine(d, time()), tz=ET).value + minutes * 60_000_000_000)


def day_signal(m: Market, d: date, p: dict, ctx: dict | None = None,
               after_ns: int | None = None, asof_ns: int | None = None) -> dict:
    """The day's next breakout decision. ONE code path for the backtest (simulate) and the
    live paper engine (routes/orb_live), so they can't drift apart.

    p must be normalized. after_ns: only candles starting at/after it (a later trade the
    same day). asof_ns: only candles that had CLOSED by then — live passes the end of the
    newest 1-minute bar received; None = the whole day (backtest).

    Returns one of
      {"status": "signal", "side": ±1, "hi", "lo", "close", "decide_ns", "candle_start_ns", "trend"}
      {"status": "skip", "reason": one of SKIP_REASONS[:6], ...}
      {"status": "waiting", ...}    asof_ns only: the range or the last entry time isn't reached yet
    """
    ctx = ctx or _signal_ctx(m, p)
    or1, last_entry = ctx["or1"], ctx["last_entry"]
    if asof_ns is not None and asof_ns < _day_ns(d, or1):
        return {"status": "waiting", "reason": "range still forming"}
    if d not in m._day_rng:
        return {"status": "skip", "reason": "no_range_data"}
    gap = gap_pct(m, d, or1, ctx) if p.get("gap_pct", 0) > 0 else None
    if gap is not None and (-gap if p.get("gap_dir") == "down" else abs(gap)) >= p["gap_pct"]:
        if p.get("gap_action") == "block":
            res = _day_signal_in(m, d, p, ctx, after_ns, asof_ns, or1, last_entry,
                                 block_side=1 if gap < 0 else -1)
            res["gap"], res["gap_day"] = round(gap, 2), True
            return res
        or1, last_entry = or1 + p["gap_delay"], last_entry + p["gap_delay"]
        if asof_ns is not None and asof_ns < _day_ns(d, or1):
            return {"status": "waiting", "reason": f"gap {gap:+.1f}%: range extended to {_fmt_hm(or1)}",
                    "gap": round(gap, 2)}
        res = _day_signal_in(m, d, p, ctx, after_ns, asof_ns, or1, last_entry)
        res["gap"], res["gap_day"] = round(gap, 2), True
        return res
    return _day_signal_in(m, d, p, ctx, after_ns, asof_ns, or1, last_entry)


def _day_signal_in(m, d, p, ctx, after_ns, asof_ns, or1, last_entry, block_side=0):
    i0, i1 = m._day_rng[d]
    t, h, l, mins = m._t, m._h, m._l, m._mins
    dm = mins[i0:i1]
    in_or = np.nonzero((dm >= ctx["or0"]) & (dm < or1))[0]
    if len(in_or) < ctx["min_or_bars"]:
        return {"status": "skip", "reason": "no_range_data"}
    hi, lo = float(h[i0 + in_or].max()), float(l[i0 + in_or].min())
    if hi <= lo:
        return {"status": "skip", "reason": "flat_range", "hi": hi, "lo": lo}
    bk, tr, fast, slow = ctx["bk"], ctx["tr"], ctx["fast"], ctx["slow"]
    tf = p["breakout_tf"]
    # Breakout candles: start at/after the range end, CLOSE no later than last_entry.
    ca = np.searchsorted(bk["start"], t[i0])
    cb = np.searchsorted(bk["start"], t[i1 - 1], side="right")
    reason = "no_breakout"
    for k in range(ca, cb):
        if not (bk["mins"][k] >= or1 and bk["mins"][k] + tf <= last_entry):
            continue
        if after_ns is not None and bk["start"][k] < after_ns:
            continue
        if asof_ns is not None and bk["end"][k] > asof_ns:
            break                                   # not closed yet: decided below
        cl = float(bk["close"][k])
        side = 1 if cl > hi else -1 if cl < lo else 0
        if not side or side == block_side:          # block_side: a gap day's fade (gap rule)
            continue
        decide = int(bk["end"][k])
        # Last trend candle COMPLETED by the decision time (its end <= decide).
        j = np.searchsorted(tr["end"], decide, side="right") - 1
        f_, s_ = (fast[j], slow[j]) if j >= 0 else (np.nan, np.nan)
        trend = None if (np.isnan(f_) or np.isnan(s_)) else (1 if f_ > s_ else -1 if f_ < s_ else 0)
        if p["trend_filter"]:
            if trend is None:
                return {"status": "skip", "reason": "trend_warmup", "hi": hi, "lo": lo}
            if trend != side:
                reason = "trend_equal" if trend == 0 else "trend_filter"
                if p["retry_after_filter"]:
                    continue
                return {"status": "skip", "reason": reason, "hi": hi, "lo": lo, "side": side,
                        "close": cl, "decide_ns": decide}
        return {"status": "signal", "side": side, "hi": hi, "lo": lo, "close": cl, "decide_ns": decide,
                "candle_start_ns": int(bk["start"][k]), "trend": trend}
    if asof_ns is not None and asof_ns < _day_ns(d, last_entry):
        return {"status": "waiting", "reason": "no breakout yet", "hi": hi, "lo": lo}
    return {"status": "skip", "reason": reason, "hi": hi, "lo": lo}


def shares_for_risk(risk_per_share: float, entry: float, risk: float, cap: float | None = None) -> int:
    """Whole shares so that shares × risk_per_share <= risk dollars, and (with a cap) shares × entry
    <= cap. 0 = one share already risks more than `risk`. Used by Compare tickers and the live engine."""
    if not risk_per_share or risk_per_share <= 0 or not risk or risk <= 0:
        return 0
    n = int(risk / risk_per_share + 1e-9)
    if cap and entry and entry > 0:
        n = min(n, int(cap / entry + 1e-9))
    return max(n, 0)


def _walk_fixed(side, stop, target, hh, ll, oo, same_bar, slip, tick):
    """First bar that touches the fixed stop or target -> (bar index, exit price, reason), else None."""
    if side > 0:
        hit_s, hit_t = ll <= stop, hh >= target
    else:
        hit_s, hit_t = hh >= stop, ll <= target
    any_hit = np.nonzero(hit_s | hit_t)[0]
    if not len(any_hit):
        return None
    q = int(any_hit[0])
    both = bool(hit_s[q] and hit_t[q])
    if hit_s[q] and (not hit_t[q] or same_bar == "stop_first"):
        gapped = q > 0 and (oo[q] - stop) * side <= 0
        base_px = oo[q] if gapped else stop
        reason = "stop (gap)" if gapped else ("stop (same bar as target)" if both else "stop")
        return q, _round_tick(base_px - side * slip, tick, up=side < 0), reason
    return q, target, ("target (same bar as stop)" if both else "target")


def _walk_managed(side, entry, stop0, target, risk, be_at, trail, hh, ll, oo, same_bar, slip, tick):
    """Bar-by-bar exit with a move to breakeven and an optional trail.

    1-minute bars hide the order of prices inside a bar, so the reading is the
    conservative one: the stop that applies to a bar is the one set by EARLIER bars.
    A bar's own high (low, for a short) can arm breakeven or raise the trail only from
    the NEXT bar on, never "it reached +1R, moved to breakeven and came back in the
    same minute". Returns (bar index, exit price, reason) or None."""
    stop, armed, peak = stop0, False, entry
    for q in range(len(hh)):
        hs = ll[q] <= stop if side > 0 else hh[q] >= stop
        ht = hh[q] >= target if side > 0 else ll[q] <= target
        if hs or ht:
            both = hs and ht
            if hs and (not ht or same_bar == "stop_first"):
                gapped = q > 0 and (oo[q] - stop) * side <= 0
                base_px = oo[q] if gapped else stop
                kind = "stop" if stop == stop0 else ("breakeven" if stop == entry else "trail")
                reason = f"{kind} (gap)" if gapped else (f"{kind} (same bar as target)" if both else kind)
                return q, _round_tick(base_px - side * slip, tick, up=side < 0), reason
            return q, target, ("target (same bar as stop)" if both else "target")
        fav = hh[q] if side > 0 else ll[q]
        if (fav - peak) * side > 0:
            peak = fav
        if not armed and (peak - entry) * side >= be_at * risk - 1e-9:
            armed = True
        if armed:
            new = entry if trail <= 0 else _round_tick(peak - side * trail * risk, tick, up=side < 0)
            if (new - entry) * side < 0:
                new = entry                                   # never give back past breakeven
            if (new - stop) * side > 0:
                stop = new
    return None


def simulate(m: Market, params: dict, contract: str = "NQ",
             start: date | None = None, end: date | None = None) -> dict:
    """Run the rules over every trading day in [start, end]. Returns {trades, skipped}
    where skipped counts days by reason (see SKIP_REASONS)."""
    p = normalize_params(params)
    spec = CONTRACTS[contract]
    tick, pv = spec["tick"], spec["point_value"]
    comm = spec["commission"] if p["commission"] is None else p["commission"]
    slip = p["slippage_ticks"] * tick
    qty = p["contracts"]
    fexit = _hm(p["forced_exit"])
    ctx = _signal_ctx(m, p)
    NS = 60_000_000_000
    trades, skipped = [], {k: 0 for k in SKIP_REASONS}
    t, o, h, l, c, mins = m._t, m._o, m._h, m._l, m._c, m._mins

    for d in m.days:
        if (start and d < start) or (end and d > end) or d.weekday() >= 5:
            continue
        i0, i1 = m._day_rng[d]
        n_today, after_ns, outcome = 0, None, "no_breakout"
        while True:
            sig = day_signal(m, d, p, ctx, after_ns=after_ns)
            if sig["status"] != "signal":
                outcome = sig["reason"]
                break
            side, hi, lo, decide, trend = sig["side"], sig["hi"], sig["lo"], sig["decide_ns"], sig["trend"]
            # Entry: first base bar starting at/after the candle close, before the forced exit.
            e = i0 + int(np.searchsorted(t[i0:i1], decide))
            if e >= i1 or mins[e] >= fexit:
                outcome = "no_entry_bar"
                break
            entry = _round_tick(o[e] + side * slip, tick, up=side > 0)
            if p["stop"] == "opposite":
                stop = lo if side > 0 else hi
            else:
                stop = _round_tick((hi + lo) / 2, tick, up=side < 0)
            risk = (entry - stop) * side
            if risk <= 0:
                outcome = "entry_beyond_stop"
                break
            target = _round_tick(entry + side * p["target_r"] * risk, tick, up=side > 0)
            # Walk forward from the entry bar to the forced exit.
            x_end = i0 + int(np.searchsorted(mins[i0:i1], fexit))
            x_end = max(x_end, e)
            hh, ll, oo = h[e:x_end], l[e:x_end], o[e:x_end]
            if p["be_at_r"] > 0:
                hit = _walk_managed(side, entry, stop, target, risk, p["be_at_r"], p["trail_r"],
                                    hh, ll, oo, p["same_bar"], slip, tick)
            else:
                hit = _walk_fixed(side, stop, target, hh, ll, oo, p["same_bar"], slip, tick)
            if hit is not None:
                q, exit_px, reason = hit
                exit_ns = int(t[e + q])
            else:
                fx = i0 + int(np.searchsorted(mins[i0:i1], fexit))
                if fx < i1 and mins[fx] < fexit + max(5, m.base_min):
                    exit_px = _round_tick(o[fx] - side * slip, tick, up=side < 0)
                    exit_ns, reason = int(t[fx]), "time"
                else:
                    last = x_end - 1
                    exit_px = _round_tick(c[last] - side * slip, tick, up=side < 0)
                    exit_ns, reason = int(t[last]) + m.base_min * NS, "session end"
            pts = (exit_px - entry) * side
            risk_usd = risk * pv * qty
            costs = 2 * comm * qty
            pnl = pts * pv * qty - costs
            trades.append({
                "date": d.isoformat(), "side": "long" if side > 0 else "short",
                "or_high": hi, "or_low": lo,
                "signal_time": _ns_hm(decide - p["breakout_tf"] * NS), "entry_time": _ns_hm(int(t[e])),
                "entry": round(entry, 4), "stop": round(stop, 4), "target": round(target, 4),
                "exit_time": _ns_hm(exit_ns), "exit": round(exit_px, 4), "reason": reason,
                "risk_pts": round(risk, 4), "pts": round(pts, 4),
                "r_gross": round(pts / risk, 4), "r": round(pnl / risk_usd, 4),
                "pnl": round(pnl, 2), "costs": round(costs, 2), "trend": trend,
            })
            n_today += 1
            outcome = "traded"
            if n_today >= p["max_trades_per_day"]:
                break
            after_ns = exit_ns
        if outcome != "traded" and not n_today:
            skipped[outcome] += 1
    return {"trades": trades, "skipped": skipped}


def _ns_hm(ns: int) -> str:
    return pd.Timestamp(ns, tz="UTC").tz_convert(ET).strftime("%H:%M")


# ── statistics ───────────────────────────────────────────────────────────────

def _max_dd(rs) -> float:
    peak = run = dd = 0.0
    for r in rs:
        run += r
        peak = max(peak, run)
        dd = max(dd, peak - run)
    return dd


def _longest_losing(rs) -> int:
    best = cur = 0
    for r in rs:
        cur = cur + 1 if r <= 0 else 0
        best = max(best, cur)
    return best


def summarize(trades: list) -> dict:
    rs = [t["r"] for t in trades]
    n = len(rs)
    if not n:
        return {"trades": 0}
    wins = [r for r in rs if r > 0]
    losses = [r for r in rs if r <= 0]
    mean = sum(rs) / n
    sd = float(np.std(rs, ddof=1)) if n > 1 else 0.0
    gl = -sum(losses)
    return {
        "trades": n,
        "win_rate": round(100 * len(wins) / n, 1),
        "avg_win_r": round(sum(wins) / len(wins), 3) if wins else None,
        "avg_loss_r": round(sum(losses) / len(losses), 3) if losses else None,
        "expectancy_r": round(mean, 4),
        "total_r": round(sum(rs), 2),
        "max_dd_r": round(_max_dd(rs), 2),
        "profit_factor": round(sum(wins) / gl, 3) if gl > 0 else None,
        "t_stat": round(mean / (sd / math.sqrt(n)), 2) if sd > 0 else None,
        "longest_losing": _longest_losing(rs),
        "net_pnl": round(sum(t["pnl"] for t in trades), 2),
        "avg_r_gross": round(sum(t["r_gross"] for t in trades) / n, 4),
    }


def by_side(trades):
    return {s: summarize([t for t in trades if t["side"] == s]) for s in ("long", "short")}


def by_month(trades):
    g = {}
    for t in trades:
        g.setdefault(t["date"][:7], []).append(t)
    return [{"month": k, **summarize(v)} for k, v in sorted(g.items())]


def by_reason(trades):
    g = {}
    for t in trades:
        g.setdefault(t["reason"].split(" ")[0], []).append(t["r"])
    return {k: {"trades": len(v), "total_r": round(sum(v), 2)} for k, v in sorted(g.items())}


def equity_curve(trades):
    run, out = 0.0, []
    for t in trades:
        run += t["r"]
        out.append({"date": t["date"], "r": round(run, 3)})
    return out


# ── validation ───────────────────────────────────────────────────────────────

def _pct(arr, q):
    return round(float(np.percentile(arr, q)), 2) if len(arr) else None


def monte_carlo(rs, n_iter: int = 2000, seed: int = 7) -> dict | None:
    """Two resamplings of the realized R sequence.
    reshuffle — same trades, random order: how deep the drawdown could have been
                (total R never changes under a reshuffle);
    bootstrap — trades drawn with replacement: how much the TOTAL and the per-trade
                expectancy could differ by luck of the draw."""
    arr = np.asarray(rs, dtype=float)
    n = len(arr)
    if n < 5:
        return None
    rng = np.random.default_rng(seed)
    shuf = rng.permuted(np.tile(arr, (n_iter, 1)), axis=1)
    cum = np.cumsum(shuf, axis=1)
    peak = np.maximum(np.maximum.accumulate(cum, axis=1), 0.0)
    dds = (peak - cum).max(axis=1).clip(min=0)
    py = random.Random(seed)
    streaks, seq = [], list(arr)
    for _ in range(min(n_iter, 500)):
        py.shuffle(seq)
        streaks.append(_longest_losing(seq))
    totals = arr[rng.integers(0, n, size=(n_iter, n))].sum(axis=1)
    means = totals / n
    hist_edges = np.linspace(0, max(dds.max(), 1e-9), 13)
    counts, _ = np.histogram(dds, bins=hist_edges)
    return {
        "iterations": n_iter, "trades": n,
        "actual_max_dd_r": round(_max_dd(arr), 2),
        "max_dd_r": {"p50": _pct(dds, 50), "p90": _pct(dds, 90), "p95": _pct(dds, 95),
                     "p99": _pct(dds, 99), "worst": round(float(dds.max()), 2)},
        "dd_histogram": {"edges": [round(float(x), 2) for x in hist_edges], "counts": counts.tolist()},
        "longest_losing": {"p50": _pct(streaks, 50), "p95": _pct(streaks, 95), "worst": int(max(streaks))},
        "total_r": {"p5": _pct(totals, 5), "p50": _pct(totals, 50), "p95": _pct(totals, 95)},
        "expectancy_ci95": [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)],
        "p_total_le_0": round(float((totals <= 0).mean()), 4),
    }


def in_out_sample(m: Market, params: dict, contract: str, start: date, end: date, frac: float = 0.7) -> dict:
    """Split the trading days at `frac`. Report the chosen parameters on each half, and
    an honest selection test: pick the target R that did best IN-sample, then show what
    that pick did OUT-of-sample next to what the default did."""
    days = [d for d in m.days if start <= d <= end and d.weekday() < 5]
    if len(days) < 20:
        return {"error": "need at least 20 trading days to split"}
    cut = days[int(len(days) * frac)]
    is_end = cut - timedelta(days=1)
    base = simulate(m, params, contract, start, end)["trades"]
    ins = [t for t in base if t["date"] < cut.isoformat()]
    oos = [t for t in base if t["date"] >= cut.isoformat()]
    picks = []
    for tr_r in TARGET_GRID:
        pp = {**params, "target_r": tr_r}
        tt = simulate(m, pp, contract, start, end)["trades"]
        picks.append((tr_r, summarize([t for t in tt if t["date"] < cut.isoformat()]),
                      summarize([t for t in tt if t["date"] >= cut.isoformat()])))
    best = max(picks, key=lambda x: (x[1].get("expectancy_r") or -1e9))
    return {
        "split_date": cut.isoformat(), "in_sample": {"from": start.isoformat(), "to": is_end.isoformat(), **summarize(ins)},
        "out_of_sample": {"from": cut.isoformat(), "to": end.isoformat(), **summarize(oos)},
        "selection": {"grid": [{"target_r": r, "in_sample": a, "out_of_sample": b} for r, a, b in picks],
                      "best_in_sample_target": best[0]},
    }


SENSITIVITY = [
    ("target_r", [2.0, 2.5, 3.0, 3.5, 4.0, 5.0]),
    ("or_end", ["09:15", "09:30", "09:45"]),
    ("last_entry", ["10:00", "10:30", "11:00", "11:30"]),
    ("sma_pair", [(20, 100), (50, 100), (50, 200), (100, 200)]),
    ("trend_tf", [5, 15, 30, 60]),
    ("stop", ["opposite", "midpoint"]),
    ("same_bar", ["stop_first", "target_first"]),
    ("slippage_ticks", [0, 1, 2, 4]),
]


def sensitivity(m: Market, params: dict, contract: str, start: date, end: date) -> list:
    """One parameter at a time around the chosen settings. An edge worth trusting is a
    plateau — similar results for nearby values — not one spike at the chosen value."""
    base = normalize_params(params)
    rows = []
    for name, values in SENSITIVITY:
        for v in values:
            pp = dict(base)
            if name == "sma_pair":
                pp["fast_sma"], pp["slow_sma"] = v
                label, current = f"{v[0]}/{v[1]}", (base["fast_sma"], base["slow_sma"]) == tuple(v)
            else:
                pp[name] = v
                label, current = str(v), normalize_params({**base, name: v})[name] == base[name]
            if name == "or_end" and _hm(v) >= _hm(pp["last_entry"]):
                continue
            try:
                s = summarize(simulate(m, pp, contract, start, end)["trades"])
            except ValueError as e:
                s = {"trades": 0, "error": str(e)}
            rows.append({"param": name, "value": label, "current": current, **s})
    return rows


def compare(m: Market, params: dict, contract: str, start: date, end: date) -> list:
    """Trend filter on vs off, for each target in TARGET_GRID."""
    rows = []
    for flt in (True, False):
        for tr_r in TARGET_GRID:
            s = summarize(simulate(m, {**params, "trend_filter": flt, "target_r": tr_r}, contract, start, end)["trades"])
            rows.append({"trend_filter": flt, "target_r": tr_r, **s})
    return rows


# Breakeven / trailing grid tested by exit_variants. Each entry overrides the run's own
# exits; the first row is the plain bracket so every other row reads against it.
EXIT_GRID = [
    {"label": "Bracket only (stop / 3R / 15:55)", "be_at_r": 0, "trail_r": 0},
    {"label": "Breakeven at 0.5R", "be_at_r": 0.5, "trail_r": 0},
    {"label": "Breakeven at 1R", "be_at_r": 1.0, "trail_r": 0},
    {"label": "Breakeven at 1.5R", "be_at_r": 1.5, "trail_r": 0},
    {"label": "Breakeven at 2R", "be_at_r": 2.0, "trail_r": 0},
    {"label": "BE at 0.5R, trail 0.5R", "be_at_r": 0.5, "trail_r": 0.5},
    {"label": "BE at 1R, trail 1R", "be_at_r": 1.0, "trail_r": 1.0},
    {"label": "BE at 1.5R, trail 1.5R", "be_at_r": 1.5, "trail_r": 1.5},
    {"label": "BE at 2R, trail 2R", "be_at_r": 2.0, "trail_r": 2.0},
    {"label": "BE at 1R, trail 0.5R", "be_at_r": 1.0, "trail_r": 0.5},
    {"label": "BE at 1R, trail 1.5R", "be_at_r": 1.0, "trail_r": 1.5},
    {"label": "BE at 1R, trail 1R, no target", "be_at_r": 1.0, "trail_r": 1.0, "target_r": 20},
    {"label": "BE at 1.5R, trail 1.5R, no target", "be_at_r": 1.5, "trail_r": 1.5, "target_r": 20},
    {"label": "BE at 2R, trail 2R, no target", "be_at_r": 2.0, "trail_r": 2.0, "target_r": 20},
]


def exit_variants(m: Market, params: dict, contract: str, start: date, end: date,
                  grid: list | None = None, frac: float = 0.7) -> list:
    """The same entries under different exits: per variant the summary, the in/out-of-
    sample split (same cut as in_out_sample), R by year, and how trades ended."""
    days = [d for d in m.days if start <= d <= end and d.weekday() < 5]
    cut = days[int(len(days) * frac)].isoformat() if len(days) >= 20 else None
    out = []
    for v in (grid or EXIT_GRID):
        q = normalize_params({**params, **{k: v[k] for k in ("be_at_r", "trail_r", "target_r") if k in v}})
        tr = simulate(m, q, contract, start, end)["trades"]
        years = {}
        for t in tr:
            years[t["date"][:4]] = round(years.get(t["date"][:4], 0.0) + t["r"], 2)
        out.append({"label": v.get("label") or f"BE {q['be_at_r']}R / trail {q['trail_r']}R",
                    "be_at_r": q["be_at_r"], "trail_r": q["trail_r"], "target_r": q["target_r"],
                    "summary": summarize(tr), "by_reason": by_reason(tr), "by_year": years,
                    "split_date": cut,
                    "in_sample": summarize([t for t in tr if cut and t["date"] < cut]),
                    "out_of_sample": summarize([t for t in tr if cut and t["date"] >= cut])})
    return out


def full_report(m: Market, params: dict, contract: str, start: date, end: date, validate: bool = True,
                exits: bool = False) -> dict:
    p = normalize_params(params)
    run = simulate(m, p, contract, start, end)
    tr = run["trades"]
    out = {
        "params": p, "contract": contract, "contract_spec": CONTRACTS[contract],
        "summary": summarize(tr), "by_side": by_side(tr), "by_month": by_month(tr),
        "by_reason": by_reason(tr), "equity": equity_curve(tr), "trades": tr,
        "skipped": run["skipped"], "compare": compare(m, p, contract, start, end),
    }
    if validate:
        out["in_out_sample"] = in_out_sample(m, p, contract, start, end)
        out["monte_carlo"] = monte_carlo([t["r"] for t in tr])
        out["sensitivity"] = sensitivity(m, p, contract, start, end)
    if exits:
        out["exit_variants"] = exit_variants(m, p, contract, start, end)
    return out


# ── loaders ──────────────────────────────────────────────────────────────────

WARMUP_DAYS = 14   # calendar days fetched before `start` so the slow SMA is ready on day one

YAHOO_SYMBOLS = {"NQ": "NQ=F", "MNQ": "MNQ=F"}
YAHOO_MAX_DAYS = 58


def load_yahoo(symbol: str, start: date, end: date) -> pd.DataFrame:
    """Continuous front-month futures from Yahoo, 5-minute bars, nearly 24 h a day.
    Yahoo keeps only ~60 days of 5-minute history."""
    import yfinance as yf
    start = max(start, datetime.utcnow().date() - timedelta(days=YAHOO_MAX_DAYS))
    df = yf.download(symbol, start=start.isoformat(), end=(end + timedelta(days=1)).isoformat(),
                     interval="5m", prepost=True, progress=False, auto_adjust=False)
    if df is None or df.empty:
        raise ValueError(f"Yahoo returned no 5-minute bars for {symbol}")
    if hasattr(df.columns, "levels"):
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]
    df.columns = [str(c).strip().lower() for c in df.columns]
    return df[["open", "high", "low", "close"] + (["volume"] if "volume" in df.columns else [])]


ALPACA_CHUNK_DAYS = 31     # one request per month: a month of 1-minute QQQ is ~20k bars


FEEDS = ("sip", "iex")


def feed_name(name: str | None = None) -> str:
    """'sip' or 'iex': `name` when given, else the app's ALPACA_DATA_FEED (IEX if unset). Raises
    ValueError on anything else."""
    import os
    n = (name if name not in (None, "") else (os.environ.get("ALPACA_DATA_FEED", "iex") or "iex")).strip().lower()
    if n not in FEEDS:
        raise ValueError("feed must be sip or iex")
    return n


def _alpaca_feed(name: str | None = None):
    """The market-data feed: `name` ('sip' / 'iex') when given, else the app's (SIP with the Algo
    Trader Plus subscription). Mirrors strategies.data.fetch_bars_alpaca: ALPACA_DATA_FEED, IEX if
    unset. A backtest can ask for IEX on its own to see how a strategy reads on the free feed."""
    from alpaca.data.enums import DataFeed
    try:
        n = feed_name(name)
    except ValueError:
        n = "iex" if name in (None, "") else feed_name(name)    # a bad env value falls back as before
    return DataFeed.SIP if n == "sip" else DataFeed.IEX


def load_alpaca(symbol: str, start: date, end: date, interval: str = "5m", progress=None,
                feed: str | None = None) -> pd.DataFrame:
    """Stock bars from Alpaca, pre- and post-market included (the 09:00–09:30 range needs
    pre-market). For QQQ as a stand-in for NQ when no futures history is on hand.

    interval '1m' or '5m'. Years of 1-minute bars are ~1M rows, so they are fetched a month
    at a time as raw dicts and packed into arrays per month; building one Bar object per
    minute for the whole range would not fit in the server's memory. progress(msg) is
    called after each month. feed 'sip' / 'iex' overrides the app's ALPACA_DATA_FEED."""
    import os
    from alpaca.data.historical import StockHistoricalDataClient
    from alpaca.data.requests import StockBarsRequest
    from alpaca.data.timeframe import TimeFrame, TimeFrameUnit
    if interval not in ("1m", "5m"):
        raise ValueError("interval must be 1m or 5m")
    tf = TimeFrame(1, TimeFrameUnit.Minute) if interval == "1m" else TimeFrame(5, TimeFrameUnit.Minute)
    client = StockHistoricalDataClient(api_key=os.environ.get("ALPACA_KEY") or None,
                                       secret_key=os.environ.get("ALPACA_SECRET") or None, raw_data=True)
    feed, sym = _alpaca_feed(feed), symbol.upper()
    parts, d, n = [], start, 0
    months = max(1, math.ceil(((end - start).days + 1) / ALPACA_CHUNK_DAYS))
    while d <= end:
        e = min(end, d + timedelta(days=ALPACA_CHUNK_DAYS - 1))
        req = StockBarsRequest(symbol_or_symbols=sym, timeframe=tf, feed=feed, adjustment="all",
                               start=datetime(d.year, d.month, d.day, tzinfo=timezone.utc),
                               end=datetime(e.year, e.month, e.day, tzinfo=timezone.utc) + timedelta(days=1))
        raw = client.get_stock_bars(req)
        rows = raw.get(sym, []) if isinstance(raw, dict) else []
        if rows:
            parts.append(pd.DataFrame({
                "open": np.fromiter((r["o"] for r in rows), float, len(rows)),
                "high": np.fromiter((r["h"] for r in rows), float, len(rows)),
                "low": np.fromiter((r["l"] for r in rows), float, len(rows)),
                "close": np.fromiter((r["c"] for r in rows), float, len(rows)),
                "volume": np.fromiter((r.get("v") or 0 for r in rows), float, len(rows)),
            }, index=pd.DatetimeIndex(pd.to_datetime([r["t"] for r in rows], utc=True))))
        n += 1
        del raw, rows
        if progress:
            progress(f"loading {sym} {interval} bars: month {n} of {months}")
        d = e + timedelta(days=1)
    if not parts:
        raise ValueError(f"Alpaca returned no {interval} bars for {sym} ({start} → {end})")
    df = pd.concat(parts)
    return df[~df.index.duplicated(keep="last")].sort_index()
