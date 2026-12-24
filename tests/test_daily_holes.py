"""Dec 23, 2026: the post-close download came back without the day before for nearly every ticker, and the daily file
was written as it came, so the bars the last file had for that day were lost. A finished day's bar the last file had
is now kept, a trading day missing from the file is asked for again by itself, and what is still missing is said in
meta.json. Made-up numbers only."""
import datetime as dt
import pathlib
import sys

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pipeline import fetch_data as F, keeper_window as K  # noqa: E402

ET = K.ET
DAYS = [str(d.date()) for d in pd.bdate_range("2026-11-30", "2026-12-23")]      # 18 sessions, no holiday among them
GONE, NEWEST = "2026-12-22", "2026-12-23"
TICKERS = [f"T{i:02d}" for i in range(40)]


def bars(days=DAYS, tickers=TICKERS, scale=1.0, skip=()):
    rows = [{"date": d, "ticker": t, "open": (10 + i + k * 0.1) * scale, "high": (10.5 + i + k * 0.1) * scale,
             "low": (9.5 + i + k * 0.1) * scale, "close": (10.2 + i + k * 0.1) * scale, "volume": 1000 + i}
            for k, d in enumerate(days) for i, t in enumerate(tickers) if (d, t) not in skip and d not in skip]
    return pd.DataFrame(rows)


def at(h, m, d="2026-12-23"):
    return dt.datetime.combine(dt.date.fromisoformat(d), dt.time(h, m), ET)


def test_a_missing_trading_day_is_found_and_a_thin_newest_day_is_not():
    assert F.missing_days(F._clean(bars())) == []
    assert F.missing_days(F._clean(bars(skip={GONE}))) == [GONE]
    few = {(GONE, t) for t in TICKERS[3:]}                         # three stray bars do not make a day
    assert F.missing_days(F._clean(bars(skip=few))) == [GONE]
    thin_today = {(NEWEST, t) for t in TICKERS[3:]}
    assert F.missing_days(F._clean(bars(skip=thin_today))) == []


def test_a_download_that_lacks_a_finished_day_does_not_cost_the_file_that_day():
    old = bars(days=DAYS[:-1])                                     # yesterday's file: whole, through GONE
    new = F._clean(bars(skip={GONE}))                              # today's download: GONE is not in it
    fixed, info = F.keep_lost_bars(new, old)
    assert info == {"rows": len(TICKERS), "days": {GONE: len(TICKERS)}}
    assert F.missing_days(fixed) == []
    row = fixed[(fixed["date"] == GONE) & (fixed["ticker"] == "T05")].iloc[0]
    assert row["high"] == bars()[(bars()["date"] == GONE) & (bars()["ticker"] == "T05")].iloc[0]["high"]
    # nothing is kept when nothing was lost, an old bar past the download's range ages out, the newest is the download's
    assert F.keep_lost_bars(F._clean(bars()), old)[1] == {}
    early = bars(days=["2026-11-27"] + DAYS[:-1])
    assert "2026-11-27" not in set(F.keep_lost_bars(new, early)[0]["date"].dt.strftime("%Y-%m-%d"))
    stale_newest = bars()                                          # the last file's own NEWEST bar is not put back
    part = F._clean(bars(skip={(NEWEST, "T07")}))
    assert len(F.keep_lost_bars(part, stale_newest)[0]) == len(part)


def test_a_kept_bar_follows_a_history_that_was_readjusted():
    old = bars(days=DAYS[:-1])
    new = bars(skip={GONE})
    new.loc[new["ticker"] == "T03", ["open", "high", "low", "close"]] *= 0.5       # T03 split 2-for-1 since
    fixed, _ = F.keep_lost_bars(F._clean(new), old)
    kept = fixed[(fixed["date"] == GONE) & (fixed["ticker"] == "T03")].iloc[0]
    was = old[(old["date"] == GONE) & (old["ticker"] == "T03")].iloc[0]
    assert kept["close"] == round(was["close"] * 0.5, 4) and kept["volume"] == was["volume"] * 2
    same = fixed[(fixed["date"] == GONE) & (fixed["ticker"] == "T04")].iloc[0]
    assert same["close"] == round(old[(old["date"] == GONE) & (old["ticker"] == "T04")].iloc[0]["close"], 4)


def test_the_daily_pass_keeps_the_day_and_says_what_is_missing(tmp_path, monkeypatch):
    bars(days=DAYS[:-1]).to_csv(tmp_path / "daily.csv.gz", index=False, compression="gzip")
    monkeypatch.setattr(F, "yf_download", lambda tickers, **kw: (bars(skip={GONE}), []))
    monkeypatch.setattr(F, "session_check", lambda *a, **k: None)
    meta = {}
    F.mode_daily(tmp_path, TICKERS, meta, at(16, 25))
    out = pd.read_csv(tmp_path / "daily.csv.gz")
    assert (out["date"] == GONE).sum() == len(TICKERS) and meta["daily_holes"] == []
    assert meta["daily_kept_bars"]["days"] == {GONE: len(TICKERS)} and meta["daily_final_for"] == NEWEST
    # a first file with the day missing: nothing to keep it from, so it is said
    (tmp_path / "daily.csv.gz").unlink()
    meta = {}
    F.errors.clear()
    F.mode_daily(tmp_path, TICKERS, meta, at(16, 25))
    assert meta["daily_holes"] == [GONE] and any("no bars for the trading day(s) 2026-12-22" in e for e in F.errors)
    F.errors.clear()


def test_the_missing_day_is_asked_for_again_and_cheaply(tmp_path):
    bars(skip={GONE}).to_csv(tmp_path / "daily.csv.gz", index=False, compression="gzip")
    (tmp_path / "history_1.parquet").write_text("x")
    meta = {"history_asof": at(12, 0, "2026-12-19").isoformat(), "daily_final_for": NEWEST, "earnings_asof": "2026-12-23T16:30",
            "daily_last_date": NEWEST, "sessions_for": NEWEST}
    meta["settled_pm"] = NEWEST                                   # the evening's settle pass is another test's subject
    assert F.plan_auto(at(17, 0), meta, tmp_path) == ["dailyfix"]
    asked = []

    def lacks(tickers, **kw):                                      # the source still has no bar for the day
        asked.append(len(tickers))
        return bars(tickers=tickers, skip={GONE})

    F.errors.clear()
    F.mode_dailyfix(tmp_path, TICKERS, meta, at(17, 0), download=lacks)
    assert asked == [30]                                           # the probe only: the full list was not asked
    assert meta["daily_holes"] == [GONE] and meta["daily_fix"]["tries"] == 1 and F.errors
    assert F.plan_auto(at(17, 10), meta, tmp_path) == []           # not again ten minutes later
    assert F.plan_auto(at(18, 0), meta, tmp_path) == ["dailyfix"]  # an hour on, it is

    def has(tickers, **kw):
        return bars(tickers=tickers, scale=1.0)

    F.errors.clear()
    F.mode_dailyfix(tmp_path, TICKERS, meta, at(18, 0), download=has)
    out = pd.read_csv(tmp_path / "daily.csv.gz")
    assert (out["date"] == GONE).sum() == len(TICKERS) and len(out) == len(bars())
    assert meta["daily_holes"] == [] and meta["daily_fix"]["added"] == len(TICKERS) and not F.errors
    assert F.plan_auto(at(19, 0), meta, tmp_path) == []


def test_dates_of_any_unit_merge(tmp_path):
    """Dec 23, 2026, 6:09 PM PT: the first dailyfix pass on GitHub crashed, "incompatible merge keys dtype('<M8[s]')
    and dtype('<M8[us]')": the file's dates and the download's carried different datetime units."""
    bars(skip={GONE}).to_csv(tmp_path / "daily.csv.gz", index=False, compression="gzip")

    def has(tickers, **kw):                                        # a download whose dates come in seconds
        b = bars(tickers=tickers)
        b["date"] = pd.to_datetime(b["date"]).astype("datetime64[s]")
        return b

    meta = {}
    F.errors.clear()
    F.mode_dailyfix(tmp_path, TICKERS, meta, at(18, 0), download=has)
    assert meta["daily_holes"] == [] and meta["daily_fix"]["added"] == len(TICKERS) and not F.errors
    for unit_a, unit_b in (("s", "us"), ("us", "ns"), ("ns", "s")):
        old, new = bars(days=DAYS[:-1]), bars(skip={GONE})
        old["date"] = pd.to_datetime(old["date"]).astype(f"datetime64[{unit_a}]")
        new["date"] = pd.to_datetime(new["date"]).astype(f"datetime64[{unit_b}]")
        fixed, info = F.keep_lost_bars(new, old)
        assert info["days"] == {GONE: len(TICKERS)} and F.missing_days(fixed) == []
        add = old[old["date"] == pd.Timestamp(GONE)]
        assert len(F._on_basis(add, old, new)) == len(TICKERS)
        # the bars to add in one unit, both references in another: the case the nearest-date merge refused
        ref = old.assign(date=pd.to_datetime(old["date"]).astype(f"datetime64[{unit_b}]"))
        assert len(F._on_basis(add, ref, ref)) == len(TICKERS)


# ---- Dec 23, 2026: a day's bar settles after the first fetch
def _provisional():
    """The file as the first fetch left it: T05's newest high short of the settled one, T06's low of the day before
    above it. The settled bars are bars()."""
    f = bars()
    f.loc[(f["date"] == NEWEST) & (f["ticker"] == "T05"), "high"] *= 0.99
    f.loc[(f["date"] == GONE) & (f["ticker"] == "T06"), "low"] *= 1.01
    return f


def _row(df, day, tk):
    return df[(df["date"] == day) & (df["ticker"] == tk)].iloc[0]


def test_the_newest_bars_are_fetched_again_once_they_have_settled(tmp_path):
    _provisional().to_csv(tmp_path / "daily.csv.gz", index=False, compression="gzip")
    (tmp_path / "history_1.parquet").write_text("x")
    meta = {"history_asof": at(12, 0, "2026-12-19").isoformat(), "daily_final_for": NEWEST, "earnings_asof": "2026-12-23T16:30",
            "daily_last_date": NEWEST, "sessions_for": NEWEST}
    assert F.settle_due(at(16, 49), meta) is None and F.settle_due(at(16, 51), meta) == "pm"
    assert F.settle_due(at(16, 51), {**meta, "daily_final_for": GONE}) is None          # not before the day's final bars
    assert F.plan_auto(at(16, 51), meta, tmp_path) == ["settle"]

    def settled(tickers, **kw):                                    # the source a while later
        b = bars(tickers=tickers)
        b = b[b["ticker"] != "T07"].copy()                          # T07 is not in this fetch
        b.loc[b["ticker"] == "T03", ["open", "high", "low", "close"]] *= 0.5        # T03's history was re-adjusted since
        return b

    F.errors.clear()
    F.mode_settle(tmp_path, TICKERS, meta, at(16, 51), download=settled)
    out, true = pd.read_csv(tmp_path / "daily.csv.gz"), bars()
    assert len(out) == len(true) and not F.errors and meta["settled_pm"] == NEWEST
    assert _row(out, NEWEST, "T05")["high"] == round(_row(true, NEWEST, "T05")["high"], 4)
    assert _row(out, GONE, "T06")["low"] == round(_row(true, GONE, "T06")["low"], 4)
    assert _row(out, NEWEST, "T03")["close"] == round(_row(true, NEWEST, "T03")["close"], 4)     # back on the file's basis
    assert _row(out, NEWEST, "T07")["high"] == round(_row(true, NEWEST, "T07")["high"], 4)       # kept as it was
    rec = meta["daily_settle"][-1]
    assert rec["slot"] == "pm" and rec["days"][NEWEST]["high"] == 1 and rec["days"][NEWEST]["high_up"] == 1
    assert rec["days"][GONE]["low"] == 1 and rec["days"][GONE]["low_down"] == 1 and rec["days"][GONE]["high"] == 0
    assert rec["days"][NEWEST]["tickers"] == len(TICKERS) - 1
    assert F.plan_auto(at(17, 1), meta, tmp_path) == []            # once an evening
    # the next morning, before the open, once more
    nxt = "2026-12-24"
    assert F.settle_due(at(3, 30, nxt), meta) is None and F.settle_due(at(6, 31, nxt), meta) == "am"
    assert "settle" in F.plan_auto(at(6, 31, nxt), meta, tmp_path)
    F.mode_settle(tmp_path, TICKERS, meta, at(6, 31, nxt), download=settled)
    assert meta["settled_am"] == nxt and meta["daily_settle"][-1]["days"][NEWEST]["high"] == 0     # nothing moved again
    assert F.settle_due(at(6, 41, nxt), meta) is None and F.settle_due(at(9, 31, nxt), {**meta, "settled_am": None}) is None
    assert F.settle_due(at(6, 31, "2026-12-26"), {}) is None       # a Saturday


def test_a_fetch_that_is_not_whole_or_not_sane_changes_nothing(tmp_path):
    p = tmp_path / "daily.csv.gz"
    _provisional().to_csv(p, index=False, compression="gzip")
    before = p.read_bytes()
    meta = {"daily_final_for": NEWEST}
    F.errors.clear()
    F.mode_settle(tmp_path, TICKERS, meta, at(16, 51), download=lambda tickers, **kw: pd.DataFrame())
    assert p.read_bytes() == before and meta["daily_settle"][-1]["skipped"] == "nothing fetched"

    def wild(tickers, **kw):                                       # the newest closes half off for every ticker, the rest as before
        b = bars(tickers=tickers)
        b.loc[b["date"] == NEWEST, ["open", "high", "low", "close"]] *= 1.5
        return b

    meta = {"daily_final_for": NEWEST}
    F.mode_settle(tmp_path, TICKERS, meta, at(16, 51), download=wild)
    assert p.read_bytes() == before and "not used" in meta["daily_settle"][-1]["skipped"] and F.errors
    F.errors.clear()

    def thin(tickers, **kw):                                       # the newest day for a quarter of the tickers only
        b = bars(tickers=tickers)
        return b[(b["date"] != NEWEST) | b["ticker"].isin(TICKERS[:10])]

    meta = {"daily_final_for": NEWEST}
    F.mode_settle(tmp_path, TICKERS, meta, at(16, 51), download=thin)
    out = pd.read_csv(p)
    assert "skipped" in meta["daily_settle"][-1]["days"][NEWEST]
    assert _row(out, NEWEST, "T05")["high"] == round(_row(_provisional(), NEWEST, "T05")["high"], 4)      # the newest day untouched
    assert _row(out, GONE, "T06")["low"] == round(_row(bars(), GONE, "T06")["low"], 4)                     # the day before settled
