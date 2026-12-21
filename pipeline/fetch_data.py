"""Market-data feed for Swing Desk (runs in GitHub Actions).

    python pipeline/fetch_data.py --mode auto --out out

Modes: auto | daily | intraday | premarket | earnings | history | universe | sessioncheck | sessions | all
`out/` holds the current contents of the `data` branch; this script updates it in place.
Design rules: never overwrite good data with worse data, retry everything, record what
failed in meta.json so the scanner can see data health.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import io
import json
import os
import pathlib
import sys
import time
import traceback
import urllib.request
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import universe as U  # noqa: E402

try:
    from engine import calendar as cal  # noqa: E402
except Exception:  # pragma: no cover
    cal = None

ET = ZoneInfo("America/New_York")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
BATCH = 60
errors: list[str] = []


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ----------------------------------------------------------------------------- yahoo

def _long_from_yf(df: pd.DataFrame, batch: list[str]) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    out = []
    multi = isinstance(df.columns, pd.MultiIndex)
    for t in batch:
        try:
            if multi:
                lvl0 = df.columns.get_level_values(0)
                if t in lvl0:
                    sub = df[t]
                else:  # (field, ticker) layout
                    sub = df.xs(t, axis=1, level=1)
            else:
                sub = df
            sub = sub.rename(columns=str.lower)
            if "close" not in sub:
                continue
            sub = sub.dropna(subset=["close"])
            if sub.empty:
                continue
            idx = pd.to_datetime(sub.index)
            if getattr(idx, "tz", None) is not None:
                idx = idx.tz_convert(ET).tz_localize(None)
            out.append(pd.DataFrame({"date": idx, "ticker": t,
                                     "open": sub.get("open"), "high": sub.get("high"),
                                     "low": sub.get("low"), "close": sub["close"],
                                     "volume": sub.get("volume", np.nan)}))
        except Exception as e:
            errors.append(f"parse {t}: {e!r}"[:160])
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def yf_download(tickers: list[str], **kw) -> tuple[pd.DataFrame, list[str]]:
    import yfinance as yf

    frames, failed = [], []
    adj = kw.pop("auto_adjust", True)
    for i in range(0, len(tickers), BATCH):
        batch = tickers[i:i + BATCH]
        got = pd.DataFrame()
        for attempt in range(4):
            try:
                df = yf.download(batch, group_by="ticker", threads=True, progress=False,
                                 auto_adjust=adj, timeout=30, **kw)
                got = _long_from_yf(df, batch)
                if not got.empty:
                    break
            except Exception as e:
                errors.append(f"yf batch {i}: {e!r}"[:200])
            time.sleep(5 * (attempt + 1))
        have = set(got["ticker"]) if not got.empty else set()
        missing = [t for t in batch if t not in have]
        # retry stragglers one by one
        for t in missing:
            ok = False
            for attempt in range(3):
                try:
                    df = yf.download(t, progress=False, auto_adjust=adj, timeout=30, **kw)
                    one = _long_from_yf(df, [t])
                    if not one.empty:
                        got = pd.concat([got, one], ignore_index=True)
                        ok = True
                        break
                except Exception as e:
                    errors.append(f"yf {t}: {e!r}"[:160])
                time.sleep(2 * (attempt + 1))
            if not ok:
                failed.append(t)
        if not got.empty:
            frames.append(got)
        time.sleep(1.0)
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return df, failed


def stooq_daily(t: str, start: str) -> pd.DataFrame:
    if t.startswith("^"):
        return pd.DataFrame()
    sym = t.lower() + ".us"
    url = f"https://stooq.com/q/d/l/?s={sym}&i=d&d1={start.replace('-', '')}"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=40) as r:
        df = pd.read_csv(io.BytesIO(r.read()))
    df = df.rename(columns=str.lower)
    if "close" not in df:
        return pd.DataFrame()
    return pd.DataFrame({"date": pd.to_datetime(df["date"]), "ticker": t, "open": df["open"],
                         "high": df["high"], "low": df["low"], "close": df["close"],
                         "volume": df.get("volume", np.nan)})


def _clean(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.dropna(subset=["close"]).copy()
    df["date"] = pd.to_datetime(df["date"]).dt.normalize()
    for c in ["open", "high", "low", "close"]:
        df[c] = df[c].astype(float).round(4)
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).round().astype("int64")
    df = df[(df["close"] > 0)]
    return df.drop_duplicates(["date", "ticker"], keep="last").sort_values(["ticker", "date"])


# ----------------------------------------------------------------------------- regular-session guards
# Overnight ("23/5") trading starts Sunday Dec 6, 2026: exchanges add a night session from 9:00 PM to 4:00 AM ET and
# the consolidated tape's trade date rolls at 9:00 PM ET. The desk's rules are built on regular-session daily bars
# (9:30 AM to 4:00 PM ET, official open and close), which do not change. Two things a price source could start doing
# would quietly corrupt them, so both are guarded here and again when the engine reads the file:
#   1. showing a daily bar for the next trading day from 9:00 PM the evening before (night-session prices in a bar
#      that looks like a day)      -> _started_bars keeps a bar only once its regular session has opened;
#   2. folding extended-hours or night prices into a day's high and low
#                                  -> session_check compares each final bar with the session's own 5-minute bars.
REGULAR_OPEN = dt.time(9, 30)
CHECK_TICKERS = ["SPY", "QQQ", "IWM", "DIA", "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "AMD", "AVGO",
                 "JPM", "XOM", "UNH", "LLY", "COST", "NFLX", "PLTR", "XLF", "XLE", "XLK", "SMH", "TLT", "GLD"]
CHECK_TOL = 0.004        # a daily high or low this far outside the regular session's 5-minute range is flagged
CHECK_MIN_FLAGGED = 6    # it takes this many flagged tickers, and this share of those checked, to call a mismatch:
CHECK_SHARE = 0.25       # ordinary days flag a few (see meta.json session_check_history for the baseline)
CHECK_TOL_CLOSE = 0.0075 # the official close comes from the closing auction, the 5-minute bars end just before it


def _started_bars(df: pd.DataFrame, now_et: dt.datetime) -> pd.DataFrame:
    """Drop daily bars whose regular session has not opened yet (dated after today, or today before 9:30 AM ET)."""
    if df.empty:
        return df
    today = pd.Timestamp(now_et.date())
    last_ok = today if now_et.time() >= REGULAR_OPEN else today - pd.Timedelta(days=1)
    keep = pd.to_datetime(df["date"]).dt.normalize() <= last_ok
    if (~keep).any():
        log(f"dropped {int((~keep).sum())} daily rows dated after {last_ok.date()} (their regular session has not opened)")
    return df[keep]


def compare_with_session(daily_today: pd.DataFrame, bars: pd.DataFrame, close_t: dt.time,
                         raw_today: pd.DataFrame | None = None) -> dict:
    """daily_today: the file's row per ticker (high, low, close) for the day; bars: that day's 5-minute bars (naive
    ET); raw_today: the same day's daily closes without dividend adjustment (ticker, close).
    Returns {"checked", "flagged", "worst_pct", "status"}: the tickers whose daily bar does not fit the regular
    session: a high or low outside the session's own range, or a close that is not the session's last price.

    The daily file is adjusted for dividends and the 5-minute bars are not, so a stock that has since gone
    ex-dividend sits a fraction of a percent lower in the file on every earlier day (Nov 28, 2026: COST and XOM were
    flagged on most days of the first baseline for exactly that). The file's bar is put back on the traded scale
    first, with file close / unadjusted close for that day (exactly 1 when nothing was adjusted)."""
    flagged, checked, worst = [], 0, 0.0
    if not bars.empty:
        t = bars["date"].dt.time
        bars = bars[(t >= REGULAR_OPEN) & (t < close_t)]
    day = daily_today.set_index("ticker")
    raw = raw_today.set_index("ticker")["close"] if raw_today is not None and not raw_today.empty else {}
    for tk, g in (bars.groupby("ticker") if not bars.empty else []):
        if tk not in day.index or len(g) < 12:
            continue
        g = g.sort_values("date")
        hi, lo, last = float(g["high"].max()), float(g["low"].min()), float(g["close"].iloc[-1])
        dh, dl = float(day.at[tk, "high"]), float(day.at[tk, "low"])
        dc = float(day.at[tk, "close"]) if "close" in day.columns else float("nan")
        rc = float(raw[tk]) if tk in raw else float("nan")
        k = dc / rc if (rc == rc and rc > 0 and dc == dc and dc > 0) else 1.0      # the dividend adjustment, if any
        checked += 1
        over = max(dh / k / hi - 1, 1 - dl / k / lo)
        if dc == dc and dc > 0 and last > 0:
            over = max(over, (abs(dc / k / last - 1) - (CHECK_TOL_CLOSE - CHECK_TOL)))   # the close gets a wider allowance
        if over > CHECK_TOL:
            flagged.append(tk)
            worst = max(worst, over)
    if checked < 8:
        status = "unknown"
    else:
        status = "mismatch" if len(flagged) >= max(CHECK_MIN_FLAGGED, checked * CHECK_SHARE) else "ok"
    return {"checked": checked, "flagged": sorted(flagged)[:12], "worst_pct": round(100 * worst, 2), "status": status}


CHECK_HISTORY = 40       # sessions of results kept in meta["session_check_history"]


def _close_time(day) -> dt.time:
    return dt.time(13, 0) if (cal and cal.is_early_close(pd.Timestamp(day).date())) else dt.time(16, 0)


def session_check(daily: pd.DataFrame, tickers: list[str], meta: dict, days, period: str = "5d"):
    """Do the daily bars for `days` describe the regular session only? Run for each day's final bars (and for the
    last 20 sessions at once with --mode sessioncheck, which every push of the pipeline does, so a baseline of
    ordinary days exists before the first night session). Writes meta["session_check"] (the newest day checked; the
    engine turns a mismatch for the last bar into a warning on every scan) and keeps each day's result in
    meta["session_check_history"]. Never raises."""
    days = sorted(pd.Timestamp(d).normalize() for d in (days if isinstance(days, (list, tuple, set)) else [days]))
    if not days:
        return
    try:
        import yfinance as yf
        have = set(tickers)
        sample = [t for t in CHECK_TICKERS if t in have]
        dd = pd.to_datetime(daily["date"]).dt.normalize()
        raw = yf.download(sample, period=period, interval="5m", prepost=False, group_by="ticker", threads=True,
                          progress=False, auto_adjust=False, timeout=30)
        bars = _long_from_yf(raw, sample)
        bar_day = bars["date"].dt.normalize() if not bars.empty else None
        try:  # the same days' daily closes without dividend adjustment (see compare_with_session)
            unadj = _long_from_yf(yf.download(sample, period=period, interval="1d", group_by="ticker", threads=True,
                                              progress=False, auto_adjust=False, timeout=30), sample)
            unadj_day = unadj["date"].dt.normalize() if not unadj.empty else None
        except Exception as e:
            errors.append(f"session check (unadjusted closes): {e!r}"[:160])
            unadj, unadj_day = pd.DataFrame(), None
        hist = {h["day"]: h for h in meta.get("session_check_history") or [] if isinstance(h, dict) and h.get("day")}
        res = None
        for day in days:
            d = daily[(dd == day) & (daily["ticker"].isin(sample))]
            if d.empty:
                continue
            res = compare_with_session(d, bars[bar_day == day] if bar_day is not None else bars, _close_time(day),
                                       unadj[unadj_day == day] if unadj_day is not None else None)
            key = str(day.date())
            hist[key] = {"day": key, **res}
            log(f"session check {key}: {res['status']}, {len(res['flagged'])} of {res['checked']} flagged {res['flagged']}")
        if res is not None:
            newest = max(hist)
            meta["session_check"] = dict(hist[newest])
            meta["session_check_history"] = [hist[k] for k in sorted(hist)][-CHECK_HISTORY:]
    except Exception as e:
        errors.append(f"session check: {e!r}"[:160])
        meta["session_check"] = {"day": str(days[-1].date()), "status": "unknown", "checked": 0, "flagged": []}


def mode_sessioncheck(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime):
    """The bar check for the last 20 finished sessions in the file."""
    p = out / "daily.csv.gz"
    if not p.exists():
        errors.append("session check: no daily file")
        return
    daily = pd.read_csv(p)
    daily = daily[daily["ticker"].isin(CHECK_TICKERS)].copy()
    daily["date"] = pd.to_datetime(daily["date"]).dt.normalize()
    done = now_et.date() if now_et.time() >= (dt.datetime.combine(now_et.date(), _close_time(now_et.date()))
                                              + dt.timedelta(minutes=20)).time() else now_et.date() - dt.timedelta(days=1)
    days = sorted(d for d in daily["date"].unique() if pd.Timestamp(d).date() <= done)[-20:]
    session_check(daily, tickers, meta, days, period="1mo")


# ----------------------------------------------------------------------------- modes

def mode_daily(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime,
               all_tickers: list[str] | None = None):
    """Daily bars for `tickers`. With all_tickers, `tickers` is a subset being added (new universe members):
    everyone else's rows are kept and the day's status flags are left alone."""
    partial = all_tickers is not None
    start = (now_et.date() - dt.timedelta(days=1150)).isoformat()
    log(f"daily{' (new members)' if partial else ''}: {len(tickers)} tickers from {start}")
    new, failed = yf_download(tickers, start=start, interval="1d")
    if failed:
        log(f"daily: {len(failed)} failed on Yahoo, trying Stooq")
        rec = []
        for t in failed[:80]:
            try:
                d = stooq_daily(t, start)
                if not d.empty:
                    rec.append(d)
            except Exception as e:
                errors.append(f"stooq {t}: {e!r}"[:120])
        if rec:
            new = pd.concat([new] + rec, ignore_index=True)
            got = set(pd.concat(rec)["ticker"])
            failed = [t for t in failed if t not in got]
    new = _started_bars(_clean(new), now_et)
    old_p = out / "daily.csv.gz"
    old = pd.read_csv(old_p) if old_p.exists() else pd.DataFrame()
    have = set(new["ticker"]) if not new.empty else set()
    coverage = len(have) / max(1, len(tickers))
    if partial:
        if new.empty:
            errors.append(f"daily (new members): none of {len(tickers)} fetched")
            return
        keep = old[old["ticker"].isin(set(all_tickers) - have)] if not old.empty else old
        new = pd.concat([new, _clean(keep)], ignore_index=True) if len(keep) else new
        new.to_csv(old_p, index=False, compression="gzip")
        meta.update({"daily_tickers": int(new["ticker"].nunique()), "daily_added": sorted(have)[:60],
                     "daily_added_n": len(have)})
        log(f"daily (new members): added {len(have)} of {len(tickers)}")
        return
    if coverage < 0.6 and not old.empty:
        errors.append(f"daily coverage {coverage:.0%}: kept previous file")
        meta["daily_status"] = "kept_previous"
        return
    if not old.empty:
        keep = old[old["ticker"].isin(set(tickers) - have)]
        if len(keep):
            new = pd.concat([new, _clean(keep)], ignore_index=True)
    new.to_csv(old_p, index=False, compression="gzip")
    last = new["date"].max()
    meta.update({"daily_last_date": str(pd.Timestamp(last).date()), "daily_tickers": int(new["ticker"].nunique()),
                 "daily_failed": failed[:50], "daily_status": "ok" if coverage >= 0.9 else "partial",
                 "daily_updated_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")})
    # final bars are reliable ~20 minutes after the close
    close_t = dt.time(13, 0) if (cal and cal.is_early_close(now_et.date())) else dt.time(16, 0)
    if pd.Timestamp(last).date() == now_et.date() and now_et.time() >= (dt.datetime.combine(now_et.date(), close_t)
                                                                         + dt.timedelta(minutes=20)).time():
        meta["daily_final_for"] = str(now_et.date())
        session_check(new, tickers, meta, now_et.date())
    log(f"daily: wrote {len(new)} rows, last {last}, coverage {coverage:.0%}")


# ----------------------------------------------------------------------------- the four sessions of every trade date
# The owner, Dec 4, 2026, two days before 23/5 trading began: "make sure to monitor, track, and record how this
# performs because you need to make sure to learn if you need to calibrate any of the strategies based on timing of
# entries and exits". Each trading day every ticker's bars, extended hours included, are summed up into the four
# sessions of its trade date, dated the way the consolidated tape dates them:
#   night    9:00 PM ET the evening before to 4:00 AM ET (trades from 9 PM to midnight carry the next trade date;
#            Monday's night starts Sunday 9 PM, and the night after a market holiday starts 9 PM on the holiday)
#   pre      4:00 AM to 9:30 AM ET
#   regular  9:30 AM to the close (4:00 PM; 1:00 PM on early-close days)
#   post     the close to 8:00 PM ET            (8:00 to 9:00 PM ET is the daily pause)
# One row per (date, ticker, session): open, high, low, close, volume and the number of bars, in
# sessions/sessions_<YYYY-MM>.parquet. Every boundary is on the half hour, so 30-minute bars give each session's
# exact open, high, low and close at a sixth of the size of 5-minute bars. Yahoo keeps 30-minute bars for 60 days:
# the first run backfills them (the "before" the timing study compares with), later runs fetch the last 5 days and
# keep, for every row, the version with the most bars. The engine's timing study reads them (engine/sessions.py).
SESSIONS_DIR = "sessions"
SESSION_NAMES = ("night", "pre", "regular", "post")
NIGHT_START_MIN, PRE_START_MIN, POST_END_MIN = 21 * 60, 4 * 60, 20 * 60
SESSIONS_INTERVAL = "30m"


def _trading(day) -> bool:
    day = pd.Timestamp(day).date()
    return cal.is_trading_day(day) if cal else day.weekday() < 5


def summarize_sessions(bars: pd.DataFrame) -> pd.DataFrame:
    """Intraday bars (date = bar start, naive ET; ticker, open, high, low, close, volume), extended hours included ->
    one row per (date, ticker, session) as described above. Bars in the 8-9 PM pause or on days without a session
    are left out."""
    cols = ["date", "ticker", "session", "open", "high", "low", "close", "volume", "bars"]
    if bars is None or bars.empty:
        return pd.DataFrame(columns=cols)
    b = bars.dropna(subset=["close"]).copy()
    ts = pd.to_datetime(b["date"])
    b["ts"] = ts
    mins = ts.dt.hour * 60 + ts.dt.minute
    day = ts.dt.normalize()
    days = pd.Series(day.unique())
    trading = {d: _trading(d) for d in days}
    next_trading = {d: _trading(d + pd.Timedelta(days=1)) for d in days}
    close_min = {d: _close_time(d).hour * 60 + _close_time(d).minute for d in days}
    is_tr = day.map(trading).astype(bool)
    nxt_tr = day.map(next_trading).astype(bool)
    cmin = day.map(close_min)
    sess = pd.Series(None, index=b.index, dtype=object)
    tdate = pd.Series(pd.NaT, index=b.index, dtype="datetime64[ns]")
    night_eve = (mins >= NIGHT_START_MIN) & nxt_tr                       # 9 PM to midnight: the next trade date
    night_am = (mins < PRE_START_MIN) & is_tr                            # midnight to 4 AM: this trade date
    pre = (mins >= PRE_START_MIN) & (mins < 9 * 60 + 30) & is_tr
    reg = (mins >= 9 * 60 + 30) & (mins < cmin) & is_tr
    post = (mins >= cmin) & (mins < POST_END_MIN) & is_tr
    for mask, name, shift in ((night_eve, "night", 1), (night_am, "night", 0), (pre, "pre", 0), (reg, "regular", 0),
                              (post, "post", 0)):
        sess[mask] = name
        tdate[mask] = day[mask] + pd.Timedelta(days=shift)
    b["session"], b["tdate"] = sess, tdate
    b = b[b["session"].notna()].sort_values(["ticker", "ts"])
    if b.empty:
        return pd.DataFrame(columns=cols)
    g = b.groupby(["tdate", "ticker", "session"], sort=False)
    out = g.agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"),
                volume=("volume", "sum"), bars=("close", "size")).reset_index().rename(columns={"tdate": "date"})
    for c in ("open", "high", "low", "close"):
        out[c] = out[c].astype("float32")
    out["volume"] = pd.to_numeric(out["volume"], errors="coerce").fillna(0).round().astype("int64")
    out["bars"] = out["bars"].astype("int16")
    return out[cols].sort_values(["date", "ticker", "session"]).reset_index(drop=True)


def merge_sessions(old: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    """Never overwrite good data with worse: for each (date, ticker, session) the row with the most bars wins, and
    the newer one on a tie (a corrected price)."""
    if old is None or old.empty:
        return new.copy()
    if new is None or new.empty:
        return old.copy()
    both = pd.concat([old.assign(_n=0), new.assign(_n=1)], ignore_index=True)
    both = both.sort_values(["bars", "_n"]).drop_duplicates(["date", "ticker", "session"], keep="last")
    return both.drop(columns="_n").sort_values(["date", "ticker", "session"]).reset_index(drop=True)


def write_sessions(out: pathlib.Path, rows: pd.DataFrame) -> list[str]:
    """Merge rows into sessions/sessions_<YYYY-MM>.parquet; returns the months written."""
    d = out / SESSIONS_DIR
    d.mkdir(parents=True, exist_ok=True)
    rows = rows.copy()
    rows["date"] = pd.to_datetime(rows["date"])
    months = []
    for m, part in rows.groupby(rows["date"].dt.strftime("%Y-%m")):
        p = d / f"sessions_{m}.parquet"
        old = pd.read_parquet(p) if p.exists() else None
        merge_sessions(old, part).to_parquet(p, index=False, compression="zstd")
        months.append(m)
    return months


def sessions_due(now_et: dt.datetime, meta: dict) -> bool:
    """On a trading day: once, in a pass after the one that published the day's final bars (the post-close scan's
    data comes first), so the daily review (6:12 PM ET) has last night's session, this morning's pre-market and
    today's regular session. Never in the morning or during the session: the pre-market and pre-close scans' data
    must not wait for it (the 5-day fetch fills in any day a pass missed). On a day without a session: catch up
    the last trading day (the first run, with no file yet, backfills 60 days, so it belongs on a quiet day)."""
    d = now_et.date()
    done = str(meta.get("sessions_for") or "")
    if _trading(d):
        after = now_et.time() >= (dt.datetime.combine(d, _close_time(d)) + dt.timedelta(minutes=20)).time()
        return after and meta.get("daily_final_for") == str(d) and done < str(d)
    last = cal.prev_trading_day(d) if cal else d - dt.timedelta(days=1)
    return done < str(last)


def _session_bars(tickers: list[str], period: str) -> tuple[pd.DataFrame, list[str]]:
    """Batches of 60, two tries each and no one-by-one retries: a ticker missing today is filled in by the next run
    (it fetches the last 5 days), so a slow source never holds the feed up."""
    import yfinance as yf

    frames, failed = [], []
    for i in range(0, len(tickers), BATCH):
        batch, got = tickers[i:i + BATCH], pd.DataFrame()
        for attempt in range(2):
            try:
                df = yf.download(batch, period=period, interval=SESSIONS_INTERVAL, prepost=True, group_by="ticker",
                                 threads=True, progress=False, auto_adjust=False, timeout=30)
                got = _long_from_yf(df, batch)
                if not got.empty:
                    break
            except Exception as e:
                errors.append(f"sessions batch {i}: {e!r}"[:160])
            time.sleep(5 * (attempt + 1))
        have = set(got["ticker"]) if not got.empty else set()
        failed += [t for t in batch if t not in have]
        if not got.empty:
            frames.append(got)
        time.sleep(1.0)
    return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), failed


STALE_DAYS = 7          # no daily bar for a week: the ticker stopped trading (acquired or delisted), not a failure


def _active(out: pathlib.Path, tickers: list[str], now_et: dt.datetime) -> tuple[list[str], list[str]]:
    """(active, stale): a ticker whose last daily bar is more than STALE_DAYS old stopped trading, so asking the source
    for its intraday bars fails every day and would hide real failures (Dec 4, 2026: BKH, NWE, ROKU and ten more
    still on the list, last bars mid-to-late November). A ticker with no daily bars yet (new on the list) is active."""
    p = out / "daily.csv.gz"
    if not p.exists():
        return list(tickers), []
    try:
        last = pd.read_csv(p, usecols=["date", "ticker"]).groupby("ticker")["date"].max().astype(str)
    except Exception as e:
        errors.append(f"sessions: daily dates unreadable: {e!r}"[:160])
        return list(tickers), []
    cut = str(now_et.date() - dt.timedelta(days=STALE_DAYS))
    stale = [t for t in tickers if t in last.index and last[t][:10] < cut]
    gone = set(stale)
    return [t for t in tickers if t not in gone], stale


def _stored_tickers(files: list) -> set:
    out = set()
    for p in files:
        try:
            out |= set(pd.read_parquet(p, columns=["ticker"])["ticker"].unique())
        except Exception:
            pass
    return out


def mode_sessions(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime):
    d = out / SESSIONS_DIR
    have = sorted(d.glob("sessions_*.parquet")) if d.exists() else []
    backfill = not have
    period = "60d" if backfill else "5d"
    names, stale = _active(out, [t for t in tickers if not t.startswith("^")], now_et)
    log(f"sessions: {len(names)} tickers ({len(stale)} stopped trading, skipped), {SESSIONS_INTERVAL} bars with "
        f"extended hours, last {period}")
    bars, failed = _session_bars(names, period)
    frames = [bars] if not bars.empty else []
    if not backfill:
        # a ticker with no stored sessions at all (its backfill failed, or it is new on the list) gets 60 days once
        stored = _stored_tickers(have)
        new = [t for t in names if t not in stored]
        if new:
            more, f60 = _session_bars(new, "60d")
            if not more.empty:
                frames.append(more)
            failed = [t for t in failed if t not in set(new) - set(f60)]
    if failed:                                     # one more pass for the few a batch dropped (Dec 4: ACN, VYLR)
        more, failed = _session_bars(failed, period)
        if not more.empty:
            frames.append(more)
    bars = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if not bars.empty:                             # a ticker fetched twice (5 and 60 days) must not count its bars twice
        bars = bars.drop_duplicates(subset=["ticker", "date"], keep="last")
    rows = summarize_sessions(bars)
    if rows.empty:
        errors.append("sessions: no bars")
        return
    snap_night = night_session_rows(out)          # Dec 7, 2026: the night comes from quote snapshots (mode_night)
    if len(snap_night) and not (rows["session"] == "night").any():
        rows = pd.concat([rows, snap_night], ignore_index=True)
    months = write_sessions(out, rows)
    # Dec 21, 2026: a run at 11:33 PM ET on Thursday Dec 17 already held Friday's night quotes, so it marked Friday as
    # done and Friday's pre-market, regular and after-hours bars were never fetched. Only a day with regular-session
    # bars counts as done.
    reg = rows[rows["session"] == "regular"]
    done_rows = reg if len(reg) else rows
    last = done_rows["date"].max().date()
    recent = rows[rows["date"] == done_rows["date"].max()]
    night = rows[rows["session"] == "night"]
    meta.update({"sessions_asof": now_et.isoformat(timespec="minutes"), "sessions_for": str(last),
                 "sessions_months": months, "sessions_backfilled": bool(backfill) or meta.get("sessions_backfilled", False),
                 "sessions_tickers": int(recent["ticker"].nunique()), "sessions_failed": len(failed),
                 "sessions_failed_tickers": sorted(failed)[:20], "sessions_stale": len(stale),
                 # whether the source carries the night session at all (unknown until Dec 7, 2026)
                 "sessions_night_rows": int(len(night)),
                 "sessions_night_last": str(night["date"].max().date()) if len(night) else None})
    log(f"sessions: {len(rows)} rows through {last} ({len(night)} night rows), months {months}")


# ----------------------------------------------------------------------------- the night session, from quotes
# Dec 7, 2026: Yahoo's 30-minute bars stop at 8:00 PM ET and start again at 4:00 AM ET, so the first night session
# (Sun Dec 6, 9 PM to Mon 4 AM ET) left no night bars at all (meta sessions_night_rows 0). Yahoo's quotes do carry
# the night: overnightMarketPrice and overnightMarketTime, the last overnight trade and when it happened. So through
# the night the workflow's night watch takes a snapshot of every ticker's quote each half hour (refresh_loop.sh,
# keeper_window.py night), and every half hour in which a ticker shows a new overnight trade becomes a 30-minute bar
# at that trade's price, summed into the night session like any other bars (summarize_sessions). Quotes carry no
# overnight volume (volume 0), and a night high or low is the highest or lowest trade a snapshot saw, not every trade.
NIGHT_DIR = "night"
NIGHT_QUOTE_BATCH = 150
NIGHT_KEEP_FILES = 15
QUOTE_URL = "https://query1.finance.yahoo.com/v7/finance/quote"
NIGHT_COLS = ["ticker", "trade_et", "price", "snap_et", "src"]


def night_trade_date(now_et: dt.datetime) -> dt.date | None:
    """The trade date a moment of the night session belongs to (9 PM to midnight ET: the next calendar day, if it is
    a trading day; midnight to 4 AM: today, if it is one), or None outside the night session."""
    mins = now_et.hour * 60 + now_et.minute
    d = now_et.date()
    if mins >= NIGHT_START_MIN:
        nd = d + dt.timedelta(days=1)
        return nd if _trading(nd) else None
    if mins < PRE_START_MIN:
        return d if _trading(d) else None
    return None


def night_window(td: dt.date) -> tuple[dt.datetime, dt.datetime]:
    """The night session of trade date td, naive ET: 9:00 PM the evening before to 4:00 AM."""
    return (dt.datetime.combine(td - dt.timedelta(days=1), dt.time(21, 0)), dt.datetime.combine(td, dt.time(4, 0)))


# Dec 7, 2026 (9:04 PM ET, the first snapshot): no Yahoo quote carried an "overnight" field. Yahoo's quotes have a
# unified extendedMarket* pair for the current extended session besides preMarket*, postMarket* and regularMarket*,
# so every one of these pairs is read and a trade counts when its time falls inside the night window (post-market
# ends at 8 PM ET and the pre-market starts at 4 AM, so only a night trade can have such a time). Which pair carried
# it is counted (meta night_hits), and NIGHT_PROBE's quotes are kept as read (meta night_probe) so the chat can see
# what the source carries.
NIGHT_KEY_PAIRS = (("overnightMarketPrice", "overnightMarketTime"), ("extendedMarketPrice", "extendedMarketTime"),
                   ("postMarketPrice", "postMarketTime"), ("preMarketPrice", "preMarketTime"),
                   ("regularMarketPrice", "regularMarketTime"))
NIGHT_PROBE = ("AAPL", "NVDA", "TSLA", "SPY", "QQQ")


def _quote_ts(t) -> pd.Timestamp:
    ts = pd.Timestamp(int(t), unit="s", tz="UTC") if isinstance(t, (int, float)) else pd.Timestamp(t)
    return (ts if ts.tzinfo else ts.tz_localize("UTC")).tz_convert(ET).tz_localize(None)


def night_probe_of(q: dict) -> dict:
    """One quote's market state and every price/time pair it has, times in ET: what the source carries."""
    out = {"marketState": q.get("marketState")}
    for pk, tk in NIGHT_KEY_PAIRS + tuple((k, k[:-5] + "Time") for k in q if "overnight" in str(k).lower()
                                          and str(k).endswith("Price")):
        if tk in q:
            try:
                out[tk] = f"{_quote_ts(q[tk]).isoformat(timespec='minutes')} {q.get(pk)}"
            except Exception:
                out[tk] = str(q.get(tk))[:40]
    return out


# Dec 7, 2026, 9:14 PM ET: Yahoo's quotes carry no night trade at all (AAPL, NVDA, TSLA, SPY and QQQ: marketState
# POSTPOST, last after-hours trade 7:58-7:59 PM ET, nothing later). Nasdaq runs a night session itself; nasdaq_probe
# asks its public quote service about NIGHT_PROBE (per ticker and one watchlist call, browser-like) for the chat.
NASDAQ_INFO = "https://api.nasdaq.com/api/quote/{sym}/info?assetclass={cls}"
NASDAQ_WATCH = "https://api.nasdaq.com/api/quote/watchlist"
NASDAQ_HEADERS = {"Accept": "application/json, text/plain, */*", "Origin": "https://www.nasdaq.com",
                  "Referer": "https://www.nasdaq.com/", "Accept-Language": "en-US,en;q=0.9"}
NASDAQ_ETFS = {"SPY", "QQQ"}


def nasdaq_get(url: str, params=None):
    from curl_cffi import requests as creq   # comes with yfinance; looks like a browser to the site's bot guard
    return creq.get(url, params=params, headers=NASDAQ_HEADERS, impersonate="chrome", timeout=20)


def nasdaq_probe(get=None) -> dict:
    """What Nasdaq's quote service says now about NIGHT_PROBE: per symbol the status, market status, last trade
    time and price; and one watchlist call for all of them (a batch form, if it answers)."""
    get = get or nasdaq_get
    out = {}
    for sym in NIGHT_PROBE:
        try:
            r = get(NASDAQ_INFO.format(sym=sym, cls="etf" if sym in NASDAQ_ETFS else "stocks"))
            js = r.json() if r.status_code == 200 else {}
            d = (js or {}).get("data") or {}
            pd_ = d.get("primaryData") or {}
            out[sym] = {"status": r.status_code, "marketStatus": d.get("marketStatus"),
                        "last": pd_.get("lastSalePrice"), "time": pd_.get("lastTradeTimestamp"),
                        "realtime": pd_.get("isRealTime"), "keys": sorted(d)[:20]}
        except Exception as e:
            out[sym] = {"error": repr(e)[:160]}
    try:
        params = [("symbol", f"{s.lower()}|{'etf' if s in NASDAQ_ETFS else 'stocks'}") for s in NIGHT_PROBE]
        r = get(NASDAQ_WATCH, params=params)
        js = r.json() if r.status_code == 200 else {}
        rows = (js or {}).get("data") or []
        out["_watchlist"] = {"status": r.status_code, "rows": len(rows) if isinstance(rows, list) else 0,
                             "first": rows[0] if isinstance(rows, list) and rows else str(js)[:300]}
    except Exception as e:
        out["_watchlist"] = {"error": repr(e)[:160]}
    return out


# Dec 8, 2026, 1:03 AM ET: Nasdaq's quote service does carry the night ("Global Trading Session": AAPL, NVDA, TSLA,
# SPY and QQQ last traded at 1:03 AM ET; its watchlist call answers for several tickers at once with
# lastTradeTimestampDateTime, an ISO time with its offset). So the capture reads every ticker from it in batches of
# NASDAQ_BATCH each half hour; Yahoo's quotes stay as a second reader in case they start carrying the night.
NASDAQ_BATCH = 20
# Dec 8, 2026, 1:14 AM ET, the first Nasdaq snapshot: the watchlist call answers at most 20 tickers (1,092 of 2,183
# came back in batches of 40), and its lastTradeTimestampDateTime is the time of the request, not of the last trade
# (all 1,092 read 1:14:43-1:15:21 AM). So a Nasdaq row is an observation of the last price (src "nasdaq"), and a night
# trade is a change of that price from the ticker's previous observation (night_trades): the first observation of
# the night is the baseline. A trade at the same price as the one before it is not seen, and there is no volume.


def nasdaq_symbol(ticker: str, kind: str | None) -> str:
    return f"{str(ticker).replace('-', '.').lower()}|{'etf' if kind == 'etf' else 'stocks'}"


def _money(x) -> float | None:
    try:
        return float(str(x).replace("$", "").replace(",", "").strip())
    except Exception:
        return None


def nasdaq_night_rows(js: dict | None, td: dt.date, snap_et: dt.datetime, back: dict | None = None) -> list[dict]:
    """A watchlist reply -> one observation per ticker (its last price, at the reply's time, which must be inside
    td's night session). back maps Nasdaq's symbol (upper case) to our ticker."""
    start, end = night_window(td)
    data = (js or {}).get("data") or []
    rows = []
    for d in data if isinstance(data, list) else []:
        sym = str((d or {}).get("symbol") or "").upper()
        price = _money(d.get("lastSalePrice"))
        t = d.get("lastTradeTimestampDateTime")
        if not sym or not price or price <= 0 or not t:
            continue
        try:
            ts = pd.Timestamp(str(t))
            ts = (ts if ts.tzinfo else ts.tz_localize(ET)).tz_convert(ET).tz_localize(None).floor("s")
        except Exception:
            continue
        if not (start <= ts.to_pydatetime() < end):
            continue
        rows.append({"ticker": (back or {}).get(sym, sym.replace(".", "-")), "trade_et": ts.isoformat(),
                     "price": round(price, 4), "snap_et": snap_et.strftime("%Y-%m-%dT%H:%M"), "src": "nasdaq"})
    return rows


def night_trades(snaps: pd.DataFrame) -> pd.DataFrame:
    """The rows that show a night trade: a Yahoo row (its time is the trade's) and a Nasdaq observation whose price
    differs from the same ticker's previous Nasdaq observation (the first one of the night is the baseline)."""
    if snaps is None or snaps.empty:
        return pd.DataFrame(columns=NIGHT_COLS)
    s = snaps.copy()
    s["src"] = s["src"].fillna("nasdaq") if "src" in s else "nasdaq"
    s["_ts"] = pd.to_datetime(s["trade_et"])
    y = s[s["src"] == "yahoo"]
    n = s[s["src"] == "nasdaq"].sort_values(["ticker", "_ts"])
    prev = n.groupby("ticker")["price"].shift()
    n = n[prev.notna() & (n["price"].round(4) != prev.round(4))]
    return pd.concat([y, n]).drop(columns="_ts").sort_values(["ticker", "trade_et"]).reset_index(drop=True)


# Dec 8, 2026, 1:22 AM ET: one batch of 20 (SEIC ... REPL) came back empty twice (JSONDecodeError), so 20 tickers went
# unread. A refused batch is now split in halves down to single tickers, so one ticker Nasdaq will not answer costs
# only itself; NASDAQ_SPLIT_BUDGET caps the extra calls a pass may make, so an outage is not hammered.
NASDAQ_SPLIT_BUDGET = 60


def nasdaq_read(symbols: list[str], get=None, budget: dict | None = None) -> tuple[list[dict], list[str], list[str]]:
    """(rows, symbols not answered, errors) for a batch, splitting a refused batch in halves while budget lasts."""
    budget = budget if budget is not None else {"left": NASDAQ_SPLIT_BUDGET}
    try:
        data = (nasdaq_watchlist(symbols, get) or {}).get("data")
        return (data if isinstance(data, list) else []), [], []
    except Exception as e:
        err = f"night Nasdaq {symbols[0]}..{symbols[-1]} ({len(symbols)}): {e!r}"[:160]
        if len(symbols) == 1 or budget["left"] < 2:
            return [], list(symbols), [err]
        budget["left"] -= 2
        h = len(symbols) // 2
        a, b = nasdaq_read(symbols[:h], get, budget), nasdaq_read(symbols[h:], get, budget)
        return a[0] + b[0], a[1] + b[1], [err] + a[2] + b[2]


def nasdaq_watchlist(symbols: list[str], get=None) -> dict:
    get = get or nasdaq_get
    r = get(NASDAQ_WATCH, params=[("symbol", s) for s in symbols])
    if r.status_code != 200:
        raise RuntimeError(f"Nasdaq watchlist HTTP {r.status_code}")
    return r.json()


def night_quote_rows(js: dict | None, td: dt.date, snap_et: dt.datetime, seen: set | None = None,
                     hits: dict | None = None, probe: dict | None = None) -> list[dict]:
    """A batch quote reply -> one row per ticker whose latest trade on any extended-session field falls in td's
    night session."""
    start, end = night_window(td)
    res = (((js or {}).get("quoteResponse") or {}).get("result")) or []
    rows = []
    for q in res:
        keys = [k for k in q if "overnight" in str(k).lower()]
        if seen is not None:
            seen.update(keys)
        sym = q.get("symbol")
        if probe is not None and sym in NIGHT_PROBE:
            probe[str(sym)] = night_probe_of(q)
        pairs = list(NIGHT_KEY_PAIRS) + [(pk, tk) for pk in keys if pk.lower().endswith("price")
                                         for tk in keys if tk.lower().endswith("time")]
        best = None
        for pk, tk in pairs:
            if pk not in q or tk not in q:
                continue
            try:
                price, ts = float(q[pk]), _quote_ts(q[tk])
            except Exception:
                continue
            if price > 0 and start <= ts.to_pydatetime() < end and (best is None or ts > best[1]):
                best = (price, ts, tk)
        if not sym or best is None:
            continue
        if hits is not None:
            hits[best[2]] = hits.get(best[2], 0) + 1
        rows.append({"ticker": str(sym), "trade_et": best[1].isoformat(), "price": round(best[0], 4),
                     "snap_et": snap_et.strftime("%Y-%m-%dT%H:%M"), "src": "yahoo"})
    return rows


def night_bars(snaps: pd.DataFrame) -> pd.DataFrame:
    """Snapshot rows -> 30-minute bars: one per ticker and half hour in which a new overnight trade was seen."""
    cols = ["date", "ticker", "open", "high", "low", "close", "volume"]
    if snaps is None or snaps.empty:
        return pd.DataFrame(columns=cols)
    s = snaps.copy()
    s["ts"] = pd.to_datetime(s["trade_et"])
    s = s.drop_duplicates(["ticker", "ts"]).sort_values(["ticker", "ts"])
    s["date"] = s["ts"].dt.floor("30min")
    b = s.groupby(["ticker", "date"], sort=False)["price"].agg(open="first", high="max", low="min", close="last").reset_index()
    b["volume"] = 0
    return b[cols]


def _night_files(out: pathlib.Path) -> list:
    d = out / NIGHT_DIR
    return sorted(d.glob("night_*.csv.gz")) if d.exists() else []


def night_session_rows(out: pathlib.Path) -> pd.DataFrame:
    """The night session rows the snapshots on file make (summarize_sessions on night_bars)."""
    frames = []
    for p in _night_files(out):
        try:
            frames.append(pd.read_csv(p))
        except Exception as e:
            errors.append(f"night file {p.name}: {e!r}"[:160])
    if not frames:
        return pd.DataFrame()
    rows = summarize_sessions(night_bars(night_trades(pd.concat(frames, ignore_index=True))))
    return rows[rows["session"] == "night"].reset_index(drop=True)


def replace_night_sessions(out: pathlib.Path, td: dt.date, rows: pd.DataFrame) -> None:
    """Put td's night rows in its month's sessions file in place of the ones there: they are recomputed whole from
    the night's observations every half hour, and merge_sessions would keep an older row with more bars."""
    d = out / SESSIONS_DIR
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"sessions_{td.strftime('%Y-%m')}.parquet"
    old = pd.read_parquet(p) if p.exists() else None
    if old is not None and len(old):
        old = old[~((pd.to_datetime(old["date"]).dt.date == td) & (old["session"] == "night"))]
    new = rows.copy() if rows is not None and len(rows) else None
    if new is not None:
        new["date"] = pd.to_datetime(new["date"])
    merged = merge_sessions(old, new) if new is not None else old
    if merged is not None:
        merged.to_parquet(p, index=False, compression="zstd")


def mode_night(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime, quote_json=None,
               nasdaq_get_fn=None, kinds: dict | None = None):
    """One snapshot of every ticker's overnight trade (see above). quote_json(symbols) -> reply: the tests' stand-in."""
    td = night_trade_date(now_et)
    if td is None:
        log("night: outside the night session, nothing to do")
        return
    quote_json_given = quote_json is not None
    if quote_json is None:
        from yfinance.data import YfData   # handles Yahoo's cookie and crumb
        yd = YfData()

        def quote_json(symbols):
            return yd.get_raw_json(QUOTE_URL, params={"symbols": ",".join(symbols), "formatted": "false"}, timeout=30)
    snap = now_et.replace(tzinfo=None)
    syms = [t for t in tickers if not str(t).startswith("^")]
    rows, seen, failed, hits, probe, n_quotes = [], set(), 0, {}, {}, 0
    for i in range(0, len(syms), NIGHT_QUOTE_BATCH):
        batch, js = syms[i:i + NIGHT_QUOTE_BATCH], None
        for attempt in range(2):
            try:
                js = quote_json(batch)
                break
            except Exception as e:
                errors.append(f"night quotes batch {i}: {e!r}"[:160])
                time.sleep(5 * (attempt + 1))
        if js is None:
            failed += len(batch)
            continue
        n_quotes += len((((js or {}).get("quoteResponse") or {}).get("result")) or [])
        rows += night_quote_rows(js, td, snap, seen, hits, probe)
        time.sleep(0.5)
    n_rows, n_failed, n_answered = [], 0, 0
    if nasdaq_get_fn or quote_json_given is False:          # a test's stand-in quotes never reach the network
        kinds = kinds or {}
        back = {}
        for t in syms:
            back[str(t).replace("-", ".").upper()] = t
        budget, unread = {"left": NASDAQ_SPLIT_BUDGET}, []
        for i in range(0, len(syms), NASDAQ_BATCH):
            batch = [nasdaq_symbol(t, kinds.get(t)) for t in syms[i:i + NASDAQ_BATCH]]
            data, missed, errs = nasdaq_read(batch, nasdaq_get_fn, budget)
            if missed == batch and len(batch) > 1 and budget["left"] >= 0:       # one more try for a whole batch
                time.sleep(5)
                data, missed, errs2 = nasdaq_read(batch, nasdaq_get_fn, budget)
                errs += errs2
            errors.extend(errs)
            n_failed += len(missed)
            unread += missed
            n_answered += len(data)
            n_rows += nasdaq_night_rows({"data": data}, td, snap, back)
            time.sleep(0.5)
        meta["night_nasdaq_unread"] = unread[:30]
    have = {r["ticker"] for r in n_rows}
    rows = n_rows + [r for r in rows if r["ticker"] not in have]     # Nasdaq first; Yahoo only where Nasdaq had none
    d = out / NIGHT_DIR
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"night_{td.isoformat()}.csv.gz"
    old = pd.read_csv(p) if p.exists() else pd.DataFrame(columns=NIGHT_COLS)
    if "src" not in old:
        old["src"] = "nasdaq"
    snaps = pd.concat([old, pd.DataFrame(rows, columns=NIGHT_COLS)], ignore_index=True)
    snaps["src"] = snaps["src"].fillna("nasdaq")
    snaps = snaps.drop_duplicates(["ticker", "trade_et", "src"], keep="first")
    snaps.to_csv(p, index=False)
    for q in _night_files(out)[:-NIGHT_KEEP_FILES]:   # the session rows keep the nights; the snapshots go after 15
        q.unlink()
    trades = night_trades(snaps)
    night = summarize_sessions(night_bars(trades)) if len(trades) else pd.DataFrame()
    night = night[night["session"] == "night"] if len(night) else night
    replace_night_sessions(out, td, night)
    now_snap = snap.strftime("%Y-%m-%dT%H:%M")
    meta.update({"night_asof": now_et.isoformat(timespec="minutes"), "night_for": td.isoformat(),
                 "night_trades_now": int((trades["snap_et"] == now_snap).sum()) if len(trades) else 0,
                 "night_tickers": int(trades["ticker"].nunique()) if len(trades) else 0,
                 "night_observed": int(snaps["ticker"].nunique()) if len(snaps) else 0, "night_obs": int(len(snaps)),
                 "night_rows": int(len(night)), "night_quotes_failed": failed, "night_fields": sorted(seen)[:12],
                 "night_quotes": n_quotes, "night_hits": hits, "night_probe": probe,
                 "night_nasdaq_answered": n_answered, "night_nasdaq_failed": n_failed,
                 "night_source": ("Nasdaq quote service (watchlist): each ticker's last price every half hour; a night "
                                  "trade is a change from its previous reading (no volume); Yahoo quotes where Nasdaq "
                                  "has none")})
    log(f"night ({td}): {meta['night_trades_now']} tickers traded since the last snapshot, {meta['night_tickers']} "
        f"so far of {meta['night_observed']} read, {n_failed} failed")


# ----------------------------------------------------------------------------- extended-hours volume
# Dec 13, 2026 (the owner, Dec 12: confirm that most volume stays in regular hours as the 23/5 study goes on). The
# price feed has no extended-hours volume (Yahoo's pre-market bars report 0 and its after-hours figure is the closing
# auction, see engine/sessions.py market). Nasdaq's extended-trading page does publish it per ticker, any listing
# exchange: "Pre-Market Share Volume" and "After-Hours Volume" (probed Dec 13 from the workflow: AAPL 417,841 and
# 6,267,416 for Fri Dec 11; one large stock 4,329 and 933,783). What it is and is not:
#   - the after-hours total includes the 4 PM closing auction and closing-price prints (that stock's largest after-hours
#     trades on Dec 11 were 387,433 shares at 4:00:19 PM and 226,840 at 5:20:52 PM, both at the closing price), and its
#     trade table gives only the last 100 trades of a half-hour, so the auction cannot be taken out: after-hours
#     volume is an upper bound, and the regular-hours share worked out from it a lower bound;
#   - no row at all (infoTable rows null, as for SPY after hours) means not published, never 0;
#   - there is no night-session volume anywhere in it.
# The page keeps a trade date's two sessions until the next trading day's pre-market starts, so the core list is read
# once per trade date, between 8:05 PM ET (after-hours over) and 3:55 AM ET of the next trading day (weekends too).
NASDAQ_EXT = "https://api.nasdaq.com/api/quote/{sym}/extended-trading"
EXTVOL_DIR = "extvol"
EXTVOL_COLS = ["date", "ticker", "pre_volume", "post_volume"]
EXTVOL_WORKERS = 4
EXTVOL_BUDGET_S = 480          # a night snapshot must stay inside its half hour
EXTVOL_FAIL_STOP = 30          # this many tickers unanswered in a row: the site is refusing, stop asking
EXTVOL_MIN_ANSWERED = 0.6      # below this share of the list the trade date is asked again on the next pass
EXTVOL_MAX_TRIES = 3
EXTVOL_KEEP_FILES = 8


def extvol_day(now_et: dt.datetime) -> dt.date | None:
    """The trade date whose pre-market and after-hours totals Nasdaq's page holds now, or None while a trading day
    is still writing them (3:55 AM to 8:05 PM ET)."""
    d, mins = now_et.date(), now_et.hour * 60 + now_et.minute
    if _trading(d):
        if mins >= 20 * 60 + 5:
            return d
        if mins >= 3 * 60 + 55:
            return None
    p = d - dt.timedelta(days=1)
    for _ in range(10):
        if _trading(p):
            return p
        p -= dt.timedelta(days=1)
    return None


def _shares(x) -> int | None:
    try:
        v = float(str(x).replace(",", "").strip())
        return int(round(v)) if v >= 0 else None
    except Exception:
        return None


def extvol_of(js: dict | None) -> int | None:
    """One extended-trading reply -> the session's share volume, or None when the page publishes none."""
    rows = ((((js or {}).get("data") or {}).get("infoTable") or {}).get("rows")) or []
    return _shares(rows[0].get("volume")) if rows and isinstance(rows[0], dict) else None


def extvol_one(ticker: str, kind: str | None, get=None) -> dict:
    """{"ticker", "pre_volume", "post_volume", "ok"}: ok when both calls answered (a session with no published
    volume is None and still ok)."""
    get = get or nasdaq_get
    out = {"ticker": ticker, "pre_volume": None, "post_volume": None, "ok": True}
    sym = str(ticker).replace("-", ".").upper()
    for mt in ("pre", "post"):
        try:
            r = get(NASDAQ_EXT.format(sym=sym), params={"assetclass": "etf" if str(kind or "").startswith("etf") else "stocks",
                                                        "markettype": mt})
            if r.status_code != 200:
                out["ok"] = False
                continue
            out[f"{mt}_volume"] = extvol_of(r.json())
        except Exception:
            out["ok"] = False
    return out


def merge_extvol(old: pd.DataFrame | None, new: pd.DataFrame, day) -> pd.DataFrame:
    """A month's rows with the trade date's rows replaced by the new ones."""
    old = old if old is not None else pd.DataFrame(columns=EXTVOL_COLS)
    keep = old[old["date"].astype(str) != str(day)]
    out = pd.concat([keep, new], ignore_index=True) if len(keep) else new.copy()
    return out[EXTVOL_COLS].sort_values(["date", "ticker"]).reset_index(drop=True)


def mode_extvol(out: pathlib.Path, items: list[dict], meta: dict, now_et: dt.datetime, get=None, day=None) -> bool:
    """Read the core list's pre-market and after-hours share volume for the trade date Nasdaq holds, once per date.
    Returns whether anything was fetched."""
    td = day or extvol_day(now_et)
    if td is None or meta.get("extvol_for") == str(td):
        return False
    tries = meta.get("extvol_tries") or {}
    if int(tries.get(str(td), 0)) >= EXTVOL_MAX_TRIES:
        return False
    core = [(i["ticker"], i.get("type")) for i in items if i.get("tier", "core") == "core" and i.get("type") != "index"]
    t0, rows, failed, streak, stopped = time.time(), [], [], 0, None
    with cf.ThreadPoolExecutor(EXTVOL_WORKERS) as ex:
        for i in range(0, len(core), EXTVOL_WORKERS * 5):
            if time.time() - t0 > EXTVOL_BUDGET_S:
                stopped = "time"
                break
            if streak >= EXTVOL_FAIL_STOP:
                stopped = "refused"
                break
            for r in ex.map(lambda tk: extvol_one(tk[0], tk[1], get), core[i:i + EXTVOL_WORKERS * 5]):
                if r["ok"]:
                    rows.append(r)
                    streak = 0
                else:
                    failed.append(r["ticker"])
                    streak += 1
    asked = len(rows) + len(failed)
    tries = {k: v for k, v in tries.items() if k >= str(td - dt.timedelta(days=7))}
    tries[str(td)] = int(tries.get(str(td), 0)) + 1
    meta.update({"extvol_tries": tries, "extvol_last": {
        "for": str(td), "at_et": now_et.isoformat(timespec="minutes"), "list": len(core), "asked": asked,
        "answered": len(rows), "failed": len(failed), "failed_tickers": failed[:20], "stopped": stopped,
        "with_pre": sum(r["pre_volume"] is not None for r in rows), "with_post": sum(r["post_volume"] is not None for r in rows),
        "seconds": round(time.time() - t0)}})
    if rows:
        new = pd.DataFrame([{"date": str(td), "ticker": r["ticker"], "pre_volume": r["pre_volume"],
                             "post_volume": r["post_volume"]} for r in rows], columns=EXTVOL_COLS)
        for c in ("pre_volume", "post_volume"):
            new[c] = pd.array(new[c], dtype="Int64")
        d = out / EXTVOL_DIR
        d.mkdir(parents=True, exist_ok=True)
        f = d / f"extvol_{str(td)[:7]}.csv"
        old = pd.read_csv(f, dtype={"pre_volume": "Int64", "post_volume": "Int64"}) if f.exists() else None
        merge_extvol(old, new, td).to_csv(f, index=False)
        for stale in sorted(d.glob("extvol_*.csv"))[:-EXTVOL_KEEP_FILES]:
            stale.unlink()
    if core and len(rows) >= EXTVOL_MIN_ANSWERED * len(core):
        meta["extvol_for"] = str(td)
    else:
        errors.append(f"extended-hours volume for {td}: {len(rows)} of {len(core)} tickers answered"
                      + (f" (stopped: {stopped})" if stopped else ""))
    log(f"extvol {td}: {len(rows)} of {len(core)} answered, {len(failed)} failed, {round(time.time() - t0)}s")
    return True


def mode_intraday(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime):
    log("intraday snapshot")
    df, failed = yf_download(tickers, period="5d", interval="1d")
    df = _clean(df)
    if df.empty:
        errors.append("intraday: no data")
        return
    today = pd.Timestamp(now_et.date())
    snap = df[df["date"] == today].copy()
    if snap.empty:
        errors.append("intraday: no bar for today yet")
        return
    snap["asof"] = now_et.isoformat(timespec="minutes")
    snap.to_csv(out / "intraday.csv", index=False)
    meta.update({"intraday_asof": now_et.isoformat(timespec="minutes"), "intraday_tickers": int(len(snap))})
    log(f"intraday: {len(snap)} tickers")


def mode_premarket(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime):
    log("pre-market snapshot")
    import yfinance as yf

    rows = []
    for i in range(0, len(tickers), BATCH):
        batch = [t for t in tickers[i:i + BATCH] if not t.startswith("^")]
        for attempt in range(3):
            try:
                df = yf.download(batch, period="1d", interval="5m", prepost=True, group_by="ticker",
                                 threads=True, progress=False, auto_adjust=False, timeout=30)
                lg = _long_from_yf(df, batch)
                break
            except Exception as e:
                errors.append(f"premarket batch {i}: {e!r}"[:160])
                lg = pd.DataFrame()
                time.sleep(4 * (attempt + 1))
        if lg.empty:
            continue
        # _long_from_yf normalised timestamps to naive ET. Only this morning's bars before the open count: with a
        # night session, "1d" of extended-hours bars can begin the evening before (9:00 PM ET), and a ticker with
        # no trade yet today must not show yesterday's pre-market price as this morning's.
        today = pd.Timestamp(now_et.date())
        for t, g in lg.groupby("ticker"):
            g = g[(g["date"].dt.normalize() == today) & (g["date"].dt.time < REGULAR_OPEN)]
            if g.empty:
                continue
            rows.append({"ticker": t, "pm_last": round(float(g["close"].iloc[-1]), 4),
                         "pm_high": round(float(g["high"].max()), 4), "pm_low": round(float(g["low"].min()), 4),
                         "pm_volume": int(pd.to_numeric(g["volume"], errors="coerce").fillna(0).sum()),
                         "asof": now_et.isoformat(timespec="minutes")})
        time.sleep(1)
    if rows:
        pd.DataFrame(rows).to_csv(out / "premarket.csv", index=False)
        meta.update({"premarket_asof": now_et.isoformat(timespec="minutes"), "premarket_tickers": len(rows)})
    log(f"pre-market: {len(rows)} tickers")


def _nasdaq_day(day: dt.date) -> list[dict]:
    # Dec 21, 2026: a plain Python request timed out for days while the browser-like one (night quotes) was answered
    r = nasdaq_get(f"https://api.nasdaq.com/api/calendar/earnings?date={day.isoformat()}")
    if r.status_code != 200:
        raise RuntimeError(f"Nasdaq earnings HTTP {r.status_code}")
    js = r.json()
    return ((js or {}).get("data") or {}).get("rows") or []


EARNINGS_GIVE_UP = 2     # Nasdaq days in a row without an answer: stop asking it and use Yahoo


def mode_earnings(out: pathlib.Path, stocks: list[str], meta: dict, now_et: dt.datetime):
    """Dec 21, 2026: Nasdaq answered none of 24 days, each tried three times for 30 s, so this step ran from 4:11 to
    4:57 PM ET, past the end of the refresh window, and the day's final bars were never fetched. Now it stops asking
    after EARNINGS_GIVE_UP days in a row without an answer, and it runs only once the final bars are in (plan_auto)."""
    log("earnings calendar")
    silent = 0
    res: dict[str, dict] = {}
    day, days, hits = now_et.date() - dt.timedelta(days=7), 0, 0
    want = set(stocks)
    while days < 32 and silent < EARNINGS_GIVE_UP:
        if day.weekday() < 5:
            for attempt in range(3):
                try:
                    rows = _nasdaq_day(day)
                    for r in rows:
                        s = (r.get("symbol") or "").upper().replace(".", "-")
                        if s in want:
                            hits += 1
                            when = {"time-pre-market": "bmo", "time-after-hours": "amc"}.get(r.get("time"), "?")
                            ent = res.setdefault(s, {})
                            if day >= now_et.date():
                                ent.setdefault("next", day.isoformat())
                                ent.setdefault("when", when)
                            else:
                                ent["last"] = day.isoformat()
                    silent = 0
                    break
                except Exception as e:
                    if attempt == 2:
                        silent += 1
                        errors.append(f"nasdaq earnings {day}: {e!r}"[:160])
                    time.sleep(3 * (attempt + 1))
            time.sleep(0.6)
        day += dt.timedelta(days=1)
        days += 1
    source = "nasdaq"
    if hits < 40 or silent >= EARNINGS_GIVE_UP:  # Nasdaq blocked or broken: fall back to Yahoo per ticker
        source = "yahoo"
        import yfinance as yf

        def one(t):
            try:
                c = yf.Ticker(t).calendar
                d = c.get("Earnings Date") if isinstance(c, dict) else None
                if d:
                    d0 = d[0] if isinstance(d, (list, tuple)) else d
                    return t, {"next": pd.Timestamp(d0).date().isoformat(), "when": "?"}
            except Exception:
                return t, None
            return t, None

        with cf.ThreadPoolExecutor(6) as ex:
            for t, v in ex.map(one, stocks):
                if v and v["next"] >= now_et.date().isoformat():
                    res[t] = v
    (out / "earnings.json").write_text(json.dumps({"asof": now_et.isoformat(timespec="minutes"),
                                                   "source": source, "tickers": res}, indent=0))
    meta.update({"earnings_asof": now_et.isoformat(timespec="minutes"), "earnings_source": source,
                 "earnings_count": len(res)})
    log(f"earnings: {len(res)} tickers via {source}")


def mode_history(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime):
    log("history rebuild from 2008")
    df, failed = yf_download(tickers, start="2008-01-01", interval="1d")
    df = _started_bars(_clean(df), now_et)
    if df.empty or df["ticker"].nunique() < 0.6 * len(tickers):
        errors.append("history: too little data, kept previous")
        return
    for c in ["open", "high", "low", "close"]:
        df[c] = df[c].astype("float32")
    df = df.sort_values(["ticker", "date"])
    # split by period so no single file nears GitHub's 50 MB warning size
    for old_f in out.glob("history*.parquet"):
        old_f.unlink()
    yr = df["date"].dt.year
    for a, b in ((2008, 2010), (2011, 2013), (2014, 2016), (2017, 2019), (2020, 2022), (2023, 2100)):
        name = f"history_{a}_{'now' if b == 2100 else b}.parquet"
        df[(yr >= a) & (yr <= b)].to_parquet(out / name, index=False, compression="zstd")
    meta.update({"history_asof": now_et.isoformat(timespec="minutes"), "history_tickers": int(df["ticker"].nunique()),
                 "history_failed": failed[:50]})
    log(f"history: {len(df)} rows, {df['ticker'].nunique()} tickers")


# ----------------------------------------------------------------------------- driver

def plan_auto(now_et: dt.datetime, meta: dict, out: pathlib.Path) -> list[str]:
    modes = []
    d, t = now_et.date(), now_et.time()
    trading = cal.is_trading_day(d) if cal else d.weekday() < 5
    close_t = dt.time(13, 0) if (cal and cal.is_early_close(d)) else dt.time(16, 0)
    hist_age = None
    if meta.get("history_asof"):
        hist_age = (now_et - dt.datetime.fromisoformat(meta["history_asof"])).days
    if not list(out.glob("history*.parquet")) or (hist_age is not None and hist_age >= 7):
        modes.append("history")
    if not (out / "daily.csv.gz").exists():
        modes.append("daily")
    if trading and dt.time(4, 0) <= t < dt.time(9, 30):
        modes.append("premarket")
    elif trading and dt.time(9, 30) <= t < close_t:
        modes.append("intraday")
    if trading and t >= dt.time(close_t.hour, 10) and meta.get("daily_final_for") != str(d):
        modes.append("daily")
    if meta.get("earnings_asof", "")[:10] != str(d) and t >= dt.time(16, 10) \
            and (not trading or meta.get("daily_final_for") == str(d)):      # the day's final bars come first
        modes.append("earnings")
    if not trading and meta.get("daily_last_date") and cal:
        exp = cal.prev_trading_day(d)
        if meta["daily_last_date"] < str(exp):
            modes.append("daily")
    # the sessions summary (23/5 timing study) never runs in the pass that publishes the day's final bars
    if sessions_due(now_et, meta) and "daily" not in modes and "history" not in modes:
        modes.append("sessions")
    # extended-hours volume, once per finished trade date, in a pass that is not publishing bars (Dec 13, 2026)
    ev = extvol_day(now_et)
    if ev is not None and meta.get("extvol_for") != str(ev) and not modes \
            and int((meta.get("extvol_tries") or {}).get(str(ev), 0)) < EXTVOL_MAX_TRIES:
        modes.append("extvol")
    seen = []
    for m in modes:
        if m not in seen:
            seen.append(m)
    return seen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="auto")
    ap.add_argument("--out", default="out")
    ap.add_argument("--universe", default=os.environ.get("UNIVERSE") or "", help="core | wide (default: universe.DEFAULT_MODE)")
    a = ap.parse_args()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    now_et = dt.datetime.now(ET)
    meta_p = out / "meta.json"
    meta = json.loads(meta_p.read_text()) if meta_p.exists() else {}
    umode = (a.universe or "").strip().lower()
    umode = umode if umode in ("core", "wide") else U.DEFAULT_MODE
    uni_p = out / "universe.json"
    try:
        prev_u = json.loads(uni_p.read_text()) if uni_p.exists() else {}
    except Exception:
        prev_u = {}
    today = str(now_et.date())
    if a.mode in ("night", "extvol"):
        # Dec 7, 2026: a night snapshot touches only the night files, the session rows and its own meta fields: no
        # universe rebuild, no freshness stamp (the pre-market check reads generated_utc) and no day errors.
        # Dec 13, 2026: the night's first snapshot also reads the finished day's extended-hours volume (mode_extvol,
        # once per trade date); "extvol" alone does only that.
        items = prev_u.get("items") or U.build(uni_p, mode=umode, today=today, daily_path=out / "daily.csv.gz")
        if a.mode == "night":
            try:
                mode_night(out, [i["ticker"] for i in items], meta, now_et,
                           kinds={i["ticker"]: i.get("type") for i in items})
            except Exception as e:
                errors.append(f"night crashed: {e!r}"[:300])
                traceback.print_exc()
        try:
            mode_extvol(out, items, meta, now_et)
        except Exception as e:
            errors.append(f"extvol crashed: {e!r}"[:300])
            traceback.print_exc()
        meta["night_errors"] = errors[-20:]
        meta_p.write_text(json.dumps(meta, indent=1))
        print(f"::notice::modes={a.mode} errors={len(errors)}")
        return
    if prev_u.get("items") and prev_u.get("built") == today and prev_u.get("mode") == umode and a.mode not in ("all", "universe"):
        items = prev_u["items"]  # the list is screened once a day, on the day's first pass
    else:
        items = U.build(uni_p, mode=umode, today=today, daily_path=out / "daily.csv.gz")
        st = dict(U.build.last_stats)
        uni_p.write_text(json.dumps({"asof": now_et.isoformat(timespec="minutes"), "built": today, "mode": umode,
                                     "stats": st, "items": items}))
        meta["universe_built"] = today
        meta["universe_mode"] = umode
        meta["universe_stats"] = {k: v for k, v in st.items() if k not in ("added_tickers", "dropped_tickers")}
        meta["universe_added"] = st.get("added_tickers", [])
        meta["universe_dropped"] = st.get("dropped_tickers", [])
        log(f"universe ({umode}): {len(items)} tickers, {json.dumps(meta['universe_stats'])}")
    tickers = [i["ticker"] for i in items]
    stocks = [i["ticker"] for i in items if i["type"] == "stock"]
    if a.mode == "auto":
        modes = plan_auto(now_et, meta, out)
    elif a.mode == "all":
        modes = (["history", "daily", "earnings"] + (["intraday"] if cal and cal.market_phase() == "open" else [])
                 + ["sessioncheck"])
    else:
        modes = [m.strip() for m in a.mode.split(",")]
    modes = [m for m in modes if m != "universe"]
    # new universe members have no bars yet: fetch theirs now, so they can be scanned today
    if (out / "daily.csv.gz").exists() and "daily" not in modes and "history" not in modes:
        try:
            have = set(pd.read_csv(out / "daily.csv.gz", usecols=["ticker"])["ticker"].unique())
            new_members = [t for t in tickers if t not in have]
            if new_members:
                mode_daily(out, new_members, meta, now_et, all_tickers=tickers)
        except Exception as e:
            errors.append(f"new-member bars: {e!r}"[:200])
    log(f"now {now_et:%Y-%m-%d %H:%M} ET, modes {modes}, universe {len(tickers)} ({umode})")
    for m in modes:
        try:
            {"daily": lambda: mode_daily(out, tickers, meta, now_et),
             "intraday": lambda: mode_intraday(out, tickers, meta, now_et),
             "premarket": lambda: mode_premarket(out, tickers, meta, now_et),
             "earnings": lambda: mode_earnings(out, stocks, meta, now_et),
             "sessioncheck": lambda: mode_sessioncheck(out, tickers, meta, now_et),
             "sessions": lambda: mode_sessions(out, tickers, meta, now_et),
             "extvol": lambda: mode_extvol(out, items, meta, now_et),
             "history": lambda: mode_history(out, tickers, meta, now_et)}[m]()
        except Exception as e:
            errors.append(f"{m} crashed: {e!r}"[:300])
            traceback.print_exc()
    meta.update({"generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                 "generated_et": now_et.isoformat(timespec="minutes"), "modes_run": modes,
                 "universe": len(tickers), "errors": errors[-40:], "version": 1})
    meta_p.write_text(json.dumps(meta, indent=1))
    (out / "README.md").write_text("Swing Desk market-data branch. Rewritten on every run (single commit).\n")
    log("done", json.dumps({k: meta.get(k) for k in ("daily_last_date", "intraday_asof", "earnings_count")}))
    # signal to the workflow whether anything changed
    print(f"::notice::modes={','.join(modes) or 'none'} errors={len(errors)}")


if __name__ == "__main__":
    main()
