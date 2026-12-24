"""A bar holds its own open and close. Dec 24, 2026: eleven minutes after the open 822 of 2,252 of the source's bars
had the open outside the day's range, and nine minutes before the Dec 23 close 94 of 2,269 still did. In all 94 the
final bar kept the open and widened the range to hold it. The pre-close scans read the day's low and high (stops,
where the close sits in the range), so the feed widens the range the same way."""
import datetime as dt
import pathlib
import sys

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pipeline import fetch_data as F, keeper_window as K  # noqa: E402

ET = K.ET
DAYS = [str(d.date()) for d in pd.bdate_range("2026-11-30", "2026-12-23")]
OLDER, PRIOR, NEWEST = "2026-12-18", "2026-12-22", "2026-12-23"
TICKERS = [f"T{i:02d}" for i in range(40)]


def bars(days=DAYS, tickers=TICKERS):
    return pd.DataFrame([{"date": d, "ticker": t, "open": 10.0 + i, "high": 10.5 + i, "low": 9.5 + i, "close": 10.2 + i,
                          "volume": 1000 + i} for d in days for i, t in enumerate(tickers)])


def lagging(df, day):
    """The source's bar while its range lags: T01 opened under the low it shows, T02 over the high it shows, T03's
    last price is over the high it shows."""
    df = df.copy()
    on = df["date"] == day
    df.loc[on & (df["ticker"] == "T01"), "open"] = 10.1            # low shown 10.5
    df.loc[on & (df["ticker"] == "T02"), "open"] = 13.2            # high shown 12.5
    df.loc[on & (df["ticker"] == "T03"), "close"] = 13.9           # high shown 13.5
    return df


def row(df, day, tk):
    return df[(df["date"].astype(str).str[:10] == day) & (df["ticker"] == tk)].iloc[0]


def test_the_range_is_widened_to_hold_the_open_and_the_last_price():
    df = F._clean(lagging(bars(), NEWEST))
    out, n = F.whole_bars(df)
    assert n == 3
    assert row(out, NEWEST, "T01")["low"] == 10.1 and row(out, NEWEST, "T01")["high"] == 11.5
    assert row(out, NEWEST, "T02")["high"] == 13.2 and row(out, NEWEST, "T02")["low"] == 11.5
    assert row(out, NEWEST, "T03")["high"] == 13.9
    assert ((out["low"] <= out[["open", "close"]].min(axis=1)) & (out["high"] >= out[["open", "close"]].max(axis=1))).all()
    same = out.merge(df, on=["date", "ticker"], suffixes=("", "_was"))
    assert (same["open"] == same["open_was"]).all() and (same["close"] == same["close_was"]).all()      # only the range moves
    assert F.whole_bars(F._clean(bars()))[1] == 0                   # a whole bar is left alone
    # only the days asked for: a settled bar stays as the source gave it
    both = F._clean(lagging(lagging(bars(), NEWEST), OLDER))
    out, n = F.whole_bars(both, days=[NEWEST])
    assert n == 3 and row(out, OLDER, "T01")["low"] == 10.5 and row(out, NEWEST, "T01")["low"] == 10.1
    # a bar without a range is not given one
    gap = F._clean(bars(days=[NEWEST])).assign(high=float("nan"))
    assert F.whole_bars(gap)[1] == 0


def test_the_intraday_snapshot_holds_its_open(monkeypatch, tmp_path):
    now = dt.datetime(2026, 12, 23, 15, 51, tzinfo=ET)
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (lagging(bars(days=[PRIOR, NEWEST]), NEWEST), []))
    meta = {}
    F.errors.clear()
    F.mode_intraday(tmp_path, TICKERS, meta, now)
    out = pd.read_csv(tmp_path / "intraday.csv")
    assert len(out) == len(TICKERS) and meta["intraday_source"] == "bars" and not F.errors
    assert row(out, NEWEST, "T01")["low"] == 10.1 and row(out, NEWEST, "T02")["high"] == 13.2
    assert row(out, NEWEST, "T03")["high"] == 13.9 and meta["intraday_widened"] == 3
    assert (out["low"] <= out[["open", "close"]].min(axis=1)).all() and (out["high"] >= out[["open", "close"]].max(axis=1)).all()


def test_early_in_the_session_the_open_is_not_firm_and_the_range_is_left_alone(monkeypatch, tmp_path):
    """Dec 24, 2026: between 9:41 and 9:56 AM ET the source changed the open of 961 of 2,252 tickers, and most opens
    that sat outside the range at 9:41 came back inside it. Widening to such an open would invent a low or a high."""
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (lagging(bars(days=[PRIOR, NEWEST]), NEWEST), []))
    for hh, mm, firm in ((9, 41, False), (10, 14, False), (10, 15, True), (12, 17, True)):
        meta = {}
        F.errors.clear()
        F.mode_intraday(tmp_path, TICKERS, meta, dt.datetime(2026, 12, 23, hh, mm, tzinfo=ET))
        out = pd.read_csv(tmp_path / "intraday.csv")
        assert row(out, NEWEST, "T01")["low"] == (10.1 if firm else 10.5), (hh, mm)
        assert row(out, NEWEST, "T02")["high"] == (13.2 if firm else 12.5), (hh, mm)
        assert meta["intraday_widened"] == (3 if firm else None) and not F.errors


def test_the_first_fetch_of_a_day_holds_its_open_and_settled_days_are_left_alone(monkeypatch, tmp_path):
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (lagging(lagging(bars(), NEWEST), OLDER), []))
    monkeypatch.setattr(F, "session_check", lambda *a, **k: None)
    meta = {}
    F.errors.clear()
    F.mode_daily(tmp_path, TICKERS, meta, dt.datetime(2026, 12, 23, 16, 25, tzinfo=ET))
    out = pd.read_csv(tmp_path / "daily.csv.gz")
    assert row(out, NEWEST, "T01")["low"] == 10.1 and row(out, NEWEST, "T02")["high"] == 13.2 and meta["daily_widened"] == 3
    assert row(out, OLDER, "T01")["low"] == 10.5 and row(out, OLDER, "T02")["high"] == 12.5         # as the source gave it
    F.errors.clear()


def test_the_settle_pass_holds_the_open_too(tmp_path):
    bars().to_csv(tmp_path / "daily.csv.gz", index=False, compression="gzip")
    (tmp_path / "history_1.parquet").write_text("x")
    meta = {"daily_final_for": NEWEST, "daily_last_date": NEWEST}
    F.errors.clear()
    F.mode_settle(tmp_path, TICKERS, meta, dt.datetime(2026, 12, 23, 16, 51, tzinfo=ET),
                  download=lambda tickers, **kw: lagging(bars(tickers=tickers), NEWEST))
    out = pd.read_csv(tmp_path / "daily.csv.gz")
    assert not F.errors and meta["settled_pm"] == NEWEST and meta["daily_settle"][-1]["widened"] == 3
    assert row(out, NEWEST, "T01")["low"] == 10.1 and row(out, NEWEST, "T02")["high"] == 13.2
    assert row(out, NEWEST, "T01")["open"] == 10.1 and len(out) == len(bars())
