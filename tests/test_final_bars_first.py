"""Dec 21, 2026: a silent Nasdaq held the 4:11 PM ET pass for 46 minutes and the day's final bars were never fetched;
and a late-night sessions run marked the next day as done. Made-up numbers only."""
import datetime as dt
import pathlib
import sys

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pipeline import fetch_data as F, keeper_window as K  # noqa: E402

ET = K.ET
MON = dt.date(2026, 12, 21)


def at(h, m, d=MON):
    return dt.datetime.combine(d, dt.time(h, m), ET)


def test_earnings_wait_for_the_final_bars(tmp_path):
    (tmp_path / "history_1.parquet").write_text("x"); (tmp_path / "daily.csv.gz").write_text("x")
    meta = {"history_asof": at(12, 0, dt.date(2026, 12, 19)).isoformat(), "daily_final_for": "2026-12-18", "earnings_asof": "2026-12-18T16:30",
            "daily_last_date": "2026-12-21", "sessions_for": "2026-12-18"}
    assert F.plan_auto(at(16, 11), meta, tmp_path) == ["daily"]
    meta["daily_final_for"] = "2026-12-21"
    assert "earnings" in F.plan_auto(at(16, 31), meta, tmp_path)


def test_earnings_dates_come_from_one_calendar_and_nasdaqs_website_is_not_asked(tmp_path, monkeypatch):
    """Dec 22, 2026: the browser-like request to Nasdaq's website calendar is gone (it had answered nothing for a week
    and on Dec 21 its waits cost the day's final bars)."""
    class T:
        def __init__(self, t): self.calendar = {"Earnings Date": [dt.date(2027, 1, 20)]} if t != "OLD" else {"Earnings Date": [dt.date(2026, 11, 2)]}

    import yfinance as yf
    monkeypatch.setattr(yf, "Ticker", T)
    monkeypatch.setattr(F, "nasdaq_get", lambda *a, **k: (_ for _ in ()).throw(AssertionError("Nasdaq's website was asked")))
    meta = {}
    F.mode_earnings(tmp_path, ["AAA", "BBB", "OLD"], meta, at(16, 31))
    assert meta["earnings_source"] == "yahoo" and meta["earnings_count"] == 2          # a date already past is not a next date
    import json
    doc = json.loads((tmp_path / "earnings.json").read_text())
    assert doc["source"] == "yahoo" and doc["tickers"]["AAA"] == {"next": "2027-01-20", "when": "?"}
    assert not hasattr(F, "_nasdaq_day") and "calendar/earnings" not in pathlib.Path(F.__file__).read_text()


def test_the_loop_goes_on_until_the_final_bars_are_in():
    late = {"daily_final_for": "2026-12-18"}
    assert K.final_missing(at(16, 57), late) and not K.final_missing(at(16, 30), late)   # inside the window: the window rules
    assert K.final_missing(at(16, 57), {"daily_final_for": "2026-12-21", "sessions_for": "2026-12-18"})
    done = {"daily_final_for": "2026-12-21", "sessions_for": "2026-12-21"}
    assert K.final_missing(at(16, 57), done)                       # Dec 23, 2026: the evening settle pass is waited for too
    assert not K.final_missing(at(16, 57), {**done, "settled_pm": "2026-12-21"})
    assert not K.final_missing(at(21, 0), late) and not K.final_missing(at(16, 57), None)
    assert not K.final_missing(at(17, 0, dt.date(2026, 12, 20)), late)                  # a Sunday


def test_a_day_with_only_night_rows_is_not_done(tmp_path, monkeypatch):
    rows = pd.DataFrame([{"date": pd.Timestamp(d), "ticker": "AAA", "session": s, "open": 1.0, "high": 1.0, "low": 1.0,
                          "close": 1.0, "volume": 1, "bars": 1} for d, s in
                         (("2026-12-17", "pre"), ("2026-12-17", "regular"), ("2026-12-18", "night"))])
    monkeypatch.setattr(F, "_session_bars", lambda n, p: (pd.DataFrame({"date": [pd.Timestamp("2026-12-17")], "ticker": ["AAA"]}), []))
    monkeypatch.setattr(F, "summarize_sessions", lambda b: rows)
    meta = {}
    F.mode_sessions(tmp_path, ["AAA"], meta, at(23, 33, dt.date(2026, 12, 17)))
    assert meta["sessions_for"] == "2026-12-17"
    meta["daily_final_for"] = "2026-12-18"
    assert F.sessions_due(at(16, 41, dt.date(2026, 12, 18)), meta)
