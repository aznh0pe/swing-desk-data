"""Dec 24, 2026 (a half day): three pre-market passes between 6:18 and 6:52 AM ET wrote nothing and said nothing: every
"1d" request came back without a bar of that morning and an empty batch was skipped in silence. The pass now counts
what it gets, tries a 5-day window once, and says so in meta.json when it ends empty. Made-up numbers only."""
import datetime as dt
import pathlib
import sys
import types

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pipeline import fetch_data as F, keeper_window as K  # noqa: E402

NOW = dt.datetime(2026, 12, 24, 6, 42, tzinfo=K.ET)
TICKERS = [f"T{i:03d}" for i in range(F.BATCH + 10)]          # two batches


def _bars(batch, days):
    rows = [{"date": pd.Timestamp(f"{d} {hm}"), "ticker": t, "open": 10.0, "high": 10.5, "low": 9.5, "close": 10.2, "volume": 0}
            for t in batch for d in days for hm in ("05:00", "06:30", "10:00")]
    return pd.DataFrame(rows)


def _run(monkeypatch, tmp_path, answer, quotes=None):
    """`answer(period)` -> the days a request of that period has bars for."""
    asked = []
    fake = types.SimpleNamespace(download=lambda batch, period=None, **kw: (asked.append(period), (list(batch), answer(period)))[1])
    monkeypatch.setitem(sys.modules, "yfinance", fake)
    monkeypatch.setattr(F, "_long_from_yf", lambda df, batch: _bars(df[0], df[1]) if df[1] else pd.DataFrame())
    monkeypatch.setattr(F.time, "sleep", lambda s: None)
    meta = {"premarket_asof": "2026-12-23T09:21-05:00"}
    F.errors.clear()
    F.mode_premarket(tmp_path, TICKERS, meta, NOW, quote_json=quotes or (lambda symbols: {"quoteResponse": {"result": []}}))
    return meta, asked


def test_a_normal_morning_is_one_window_and_this_mornings_bars_only(monkeypatch, tmp_path):
    meta, asked = _run(monkeypatch, tmp_path, lambda per: ["2026-12-23", "2026-12-24"])
    out = pd.read_csv(tmp_path / "premarket.csv")
    assert asked == ["1d", "1d"] and len(out) == len(TICKERS) and not F.errors
    assert meta["premarket_asof"].startswith("2026-12-24T06:42") and meta["premarket_tickers"] == len(TICKERS)
    assert meta["premarket_last"] == {"at": meta["premarket_asof"], "rows": len(TICKERS), "period": "1d", "source": "bars",
                                      "batches": 2, "empty": 0, "with_today": 2, "newest_bar": "2026-12-24 10:00:00"}
    assert meta["premarket_source"] == "bars"


def test_a_one_day_window_without_today_tries_five_days_once(monkeypatch, tmp_path):
    meta, asked = _run(monkeypatch, tmp_path, lambda per: ["2026-12-23", "2026-12-24"] if per == "5d" else ["2026-12-23"])
    assert asked == ["1d", "5d", "5d"]                              # the probe, then the rest of the pass on five days
    assert len(pd.read_csv(tmp_path / "premarket.csv")) == len(TICKERS) and not F.errors
    assert meta["premarket_last"]["period"] == "5d" and meta["premarket_asof"].startswith("2026-12-24")


def test_an_empty_morning_is_said(monkeypatch, tmp_path):
    meta, asked = _run(monkeypatch, tmp_path, lambda per: [])      # nothing comes back at all
    assert asked == ["1d", "5d", "1d"] and not (tmp_path / "premarket.csv").exists()
    assert meta["premarket_asof"] == "2026-12-23T09:21-05:00"      # the old stamp stays: the file is yesterday's
    assert meta["premarket_last"]["rows"] == 0 and meta["premarket_last"]["empty"] == 2
    assert F.errors and F.errors[0].startswith("premarket: no bar of this morning in 2 batches (2 came back empty; newest bar seen None)")
    F.errors.clear()
    meta, _ = _run(monkeypatch, tmp_path, lambda per: ["2026-12-23"])        # only yesterday's bars, whichever window
    assert "newest bar seen 2026-12-23 10:00:00" in F.errors[0] and meta["premarket_last"]["with_today"] == 0
    F.errors.clear()


def test_without_bars_the_quotes_pre_market_trade_is_used(monkeypatch, tmp_path):
    """Dec 24, 2026, 7:03 AM ET: 39 batches, none empty, no bar of the morning (newest: 7:55 PM the evening before)."""
    ts = lambda h, m, day=24: int(dt.datetime(2026, 12, day, h, m, tzinfo=K.ET).timestamp())

    def quotes(symbols):
        res = [{"symbol": s, "marketState": "PRE", "preMarketPrice": 10.0 + i, "preMarketTime": ts(6, 40)} for i, s in enumerate(symbols)]
        res[0]["preMarketTime"] = ts(9, 20, 23)                       # a trade of yesterday morning is not this morning's
        res[1].pop("preMarketPrice")
        res[2]["preMarketTime"] = ts(3, 59)                           # before 4:00 AM
        return {"quoteResponse": {"result": res}}

    meta, asked = _run(monkeypatch, tmp_path, lambda per: ["2026-12-23"], quotes)
    out = pd.read_csv(tmp_path / "premarket.csv")
    assert len(out) == len(TICKERS) - 3 and not F.errors                  # one quote batch, three of it left out
    assert meta["premarket_source"] == "quotes" and meta["premarket_asof"].startswith("2026-12-24T06:42")
    q = meta["premarket_last"]["quotes"]
    assert q == {"answered": len(TICKERS), "with_trade_today": len(TICKERS) - 3, "states": {"PRE": len(TICKERS)}}
    row = out[out["ticker"] == TICKERS[3]].iloc[0]
    assert row["pm_last"] == 13.0 and row["pm_high"] == 13.0 and row["pm_low"] == 13.0
    # quotes without a trade of this morning either: nothing is written and it is said, with what the source reported
    stale = lambda symbols: {"quoteResponse": {"result": [{"symbol": s, "marketState": "PREPRE", "preMarketPrice": 9.0,
                                                           "preMarketTime": ts(9, 20, 23)} for s in symbols]}}
    (tmp_path / "premarket.csv").unlink()
    meta, _ = _run(monkeypatch, tmp_path, lambda per: ["2026-12-23"], stale)
    assert not (tmp_path / "premarket.csv").exists() and "no pre-market trade of today in the quotes" in F.errors[0]
    assert '"PREPRE"' in F.errors[0]
    F.errors.clear()


def test_the_intraday_snapshot_takes_the_quotes_when_the_bars_lack_today(monkeypatch, tmp_path):
    """The pre-close scans decide on intraday.csv: it must not stay yesterday's because one kind of bar is late."""
    now = dt.datetime(2026, 12, 24, 12, 21, tzinfo=K.ET)
    ts = lambda h, m, day=24: int(dt.datetime(2026, 12, day, h, m, tzinfo=K.ET).timestamp())
    tick = [f"T{i:03d}" for i in range(20)]

    def daily(days):
        return pd.DataFrame([{"date": d, "ticker": t, "open": 10.0, "high": 10.5, "low": 9.5, "close": 10.2, "volume": 1000}
                             for d in days for t in tick])

    asked = []

    def quotes(symbols):
        asked.append(list(symbols))
        res = [{"symbol": s, "regularMarketPrice": 11.0, "regularMarketTime": ts(12, 19), "regularMarketOpen": 10.8,
                "regularMarketDayHigh": 10.9, "regularMarketDayLow": 10.7, "regularMarketVolume": 5000} for s in symbols]
        res[0]["regularMarketTime"] = ts(15, 59, 23)                  # last traded yesterday: not today's bar
        return {"quoteResponse": {"result": res}}

    monkeypatch.setattr(F.time, "sleep", lambda s: None)
    # a normal pass: today's bars are there, the quotes are not asked
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (daily(["2026-12-23", "2026-12-24"]), []))
    meta = {}
    F.errors.clear()
    F.mode_intraday(tmp_path, tick, meta, now, quote_json=quotes)
    assert asked == [] and meta["intraday_source"] == "bars" and meta["intraday_tickers"] == 20 and not F.errors
    # the bars have nothing of today: the quotes give today's bar so far
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (daily(["2026-12-22", "2026-12-23"]), []))
    meta = {}
    F.mode_intraday(tmp_path, tick, meta, now, quote_json=quotes)
    out = pd.read_csv(tmp_path / "intraday.csv")
    assert meta["intraday_source"] == "quotes" and len(out) == 19 and set(out["date"]) == {"2026-12-24"} and not F.errors
    r = out[out["ticker"] == "T005"].iloc[0]
    assert (r["open"], r["high"], r["low"], r["close"], r["volume"]) == (10.8, 11.0, 10.7, 11.0, 5000)     # the high holds the last price
    assert r["asof"].startswith("2026-12-24T12:21")
    # the download brings nothing at all: the quotes still do
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (pd.DataFrame(), list(tickers)))
    meta = {}
    F.mode_intraday(tmp_path, tick, meta, now, quote_json=quotes)
    assert meta["intraday_source"] == "quotes" and meta["intraday_tickers"] == 19 and not F.errors
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (daily(["2026-12-22", "2026-12-23"]), []))
    # neither has today: the file is left alone and it is said
    before = (tmp_path / "intraday.csv").read_bytes()
    meta = {}
    F.mode_intraday(tmp_path, tick, meta, now, quote_json=lambda symbols: {"quoteResponse": {"result": []}})
    assert (tmp_path / "intraday.csv").read_bytes() == before and F.errors == ["intraday: no bar for today yet (daily bars and quotes)"]
    F.errors.clear()


def test_a_refused_quote_session_is_tried_once_more_and_then_left(monkeypatch):
    """Dec 24, 2026, 7:21 AM ET: all 16 quote batches of one pass answered HTTP 401, eight minutes after a pass in which
    all 16 had answered."""
    monkeypatch.setattr(F.time, "sleep", lambda s: None)
    syms = [f"T{i:04d}" for i in range(F.NIGHT_QUOTE_BATCH * 4)]
    calls = []

    def refused(symbols):
        calls.append(symbols[0])
        raise RuntimeError("HTTP Error 401: ")

    F.errors.clear()
    assert F.yahoo_quotes(syms, refused) == [] and calls == ["T0000", "T0000"]          # two tries, then no more batches
    assert len(F.errors) == 1 and F.errors[0].startswith("quotes: refused twice at batch 0 (RuntimeError('HTTP Error 401: '))")
    F.errors.clear()
    calls.clear()

    def once(symbols):                                                              # the first try of each batch fails
        calls.append(symbols[0])
        if calls.count(symbols[0]) == 1:
            raise RuntimeError("HTTP Error 401: ")
        return {"quoteResponse": {"result": [{"symbol": s} for s in symbols]}}

    assert len(F.yahoo_quotes(syms, once)) == len(syms) and len(calls) == 8 and not F.errors
