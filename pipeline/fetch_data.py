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


def yf_download(tickers: list[str], straggler_tries: int = 3, **kw) -> tuple[pd.DataFrame, list[str]]:
    """straggler_tries: how often a ticker the batch came back without is asked for by itself (with a growing pause
    between tries). The daily and history downloads keep 3; the intraday pass, which runs every 10 minutes and whose
    age decides how old the scans' prices are, asks once."""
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
            for attempt in range(max(0, int(straggler_tries))):
                try:
                    df = yf.download(t, progress=False, auto_adjust=adj, timeout=30, **kw)
                    one = _long_from_yf(df, [t])
                    if not one.empty:
                        got = pd.concat([got, one], ignore_index=True)
                        ok = True
                        break
                except Exception as e:
                    errors.append(f"yf {t}: {e!r}"[:160])
                if attempt + 1 < straggler_tries:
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
    # one date type everywhere: a file read from CSV and a fresh download can carry different datetime units, and a
    # merge on the nearest date refuses two units (Dec 23, 2026: the first dailyfix pass crashed on exactly that)
    df["date"] = pd.to_datetime(df["date"]).dt.normalize().astype("datetime64[ns]")
    for c in ["open", "high", "low", "close"]:
        df[c] = df[c].astype(float).round(4)
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).round().astype("int64")
    df = df[(df["close"] > 0)]
    return df.drop_duplicates(["date", "ticker"], keep="last").sort_values(["ticker", "date"])


def whole_bars(df: pd.DataFrame, days=None) -> tuple[pd.DataFrame, int]:
    """A bar holds its own open and close: the high is at least both, the low at most both. The source's bar of a
    session that is running or has just closed breaks that for some tickers, because its range lags its open
    (Dec 24, 2026: 822 of 2,252 bars eleven minutes after the open; Dec 23: 94 of 2,269 nine minutes before the close
    and 87 of 2,267 in the first fetch after it; 6 of 8.2 million settled bars). The final bar keeps that open and
    widens the range to hold it (94 of 94 on Dec 23), so the range is widened here the same way. The pre-close scans
    read the day's low and high for stops and for where the close sits in the range. days: only bars of these dates
    (a settled bar is left as the source gave it). Returns the bars and how many were widened."""
    if df.empty:
        return df, 0
    m = df["high"].notna() & df["low"].notna()
    if days is not None:
        m &= df["date"].isin([pd.Timestamp(d) for d in days])
    hi, lo = df[["open", "high", "close"]].max(axis=1), df[["open", "low", "close"]].min(axis=1)
    up, down = m & (hi > df["high"]), m & (lo < df["low"])
    if not (up | down).any():
        return df, 0
    df = df.copy()
    df.loc[up, "high"], df.loc[down, "low"] = hi[up], lo[down]
    return df, int((up | down).sum())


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

# ----------------------------------------------------------------------------- a trading day missing from the bars
# Dec 23, 2026: the post-close download came back without Tuesday Dec 22 for 2,265 of 2,270 tickers, and the file was
# written as it came: the bars the last file had for that day were thrown away with it. Every reader then took Monday
# for "the prior day". Three guards:
#   1. a finished trading day's bar that the last file had is never lost to a download that lacks it (keep_lost_bars);
#   2. a trading day missing from the file is asked for again by itself, cheaply, until the source has it
#      (mode_dailyfix, planned by plan_auto about once an hour);
#   3. what is still missing is said in meta.json (daily_holes) and in errors, so it is never a silent "ok".
HOLE_SHARE = 0.5              # a trading day with under half the tickers of the days around it is missing
HOLE_LOOKBACK = 30            # looked for in the newest sessions only: that is where a download's gap lands and matters
DAILYFIX_EVERY_MIN = 50       # the next try for the same missing days waits this long
DAILYFIX_MAX_TRIES = 30


def _is_trading(day) -> bool:
    d = pd.Timestamp(day).date()
    return cal.is_trading_day(d) if cal else d.weekday() < 5


def missing_days(df: pd.DataFrame) -> list[str]:
    """Trading days among the newest HOLE_LOOKBACK of the bars' range that under half of the usual tickers have a bar
    for. The newest day is left to the coverage check: a day still filling in is not a missing day."""
    if df is None or df.empty:
        return []
    dates = pd.to_datetime(df["date"]).dt.normalize()
    cnt = df.groupby(dates)["ticker"].nunique()
    if len(cnt) < 6:
        return []
    days = pd.DatetimeIndex([x for x in pd.date_range(cnt.index.min(), cnt.index.max(), freq="D") if _is_trading(x)])
    full = cnt.reindex(days, fill_value=0)
    typical = full.rolling(21, center=True, min_periods=5).median()
    return [str(d.date()) for d in days[1:-1][-HOLE_LOOKBACK:] if typical[d] > 0 and full[d] < HOLE_SHARE * typical[d]]


def _on_basis(add: pd.DataFrame, ref_from: pd.DataFrame, ref_to: pd.DataFrame) -> pd.DataFrame:
    """`add` (bars from one download) put on the price basis of another: each ticker's bars are scaled by the ratio of
    the two downloads' closes on the nearest day both have (a dividend or split since re-adjusts a whole history)."""
    if add.empty or ref_from.empty or ref_to.empty:
        return add
    add, ref_from, ref_to = (x.assign(date=pd.to_datetime(x["date"]).dt.normalize().astype("datetime64[ns]"))
                             for x in (add, ref_from, ref_to))
    both = ref_from[["date", "ticker", "close"]].merge(ref_to[["date", "ticker", "close"]], on=["date", "ticker"],
                                                       suffixes=("_from", "_to"))
    both = both[(both["close_from"] > 0) & (both["close_to"] > 0)]
    if both.empty:
        return add
    both["r"] = both["close_to"] / both["close_from"]
    both = both.sort_values("date")
    a = add.sort_values("date")
    near = pd.merge_asof(a, both[["date", "ticker", "r"]], on="date", by="ticker", direction="nearest")
    r = near["r"].fillna(1.0)
    r = r.where((r - 1).abs() > 1e-4, 1.0)
    for c in ("open", "high", "low", "close"):
        near[c] = (near[c] * r).round(4)
    big = (r - 1).abs() > 0.2                               # a split: the share count moved the other way
    near.loc[big, "volume"] = (near.loc[big, "volume"] / r[big]).round().astype("int64")
    return near.drop(columns="r")


def keep_lost_bars(new: pd.DataFrame, old: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """The download with every finished trading day's bar that the last file had and it lacks put back. Only days
    before a ticker's newest downloaded bar and inside the download's range count (an older bar ages out, the newest is
    the download's own), and only trading days (a stray holiday bar is not kept alive)."""
    if new.empty or old is None or old.empty:
        return new, {}
    old, new = _clean(old), _clean(new)
    rng = new.groupby("ticker")["date"].agg(["min", "max"])
    lost = old.merge(new[["date", "ticker"]], on=["date", "ticker"], how="left", indicator=True)
    lost = lost[lost["_merge"] == "left_only"].drop(columns="_merge")
    lost = lost[lost["ticker"].isin(rng.index)]
    if lost.empty:
        return new, {}
    lo, hi = lost["ticker"].map(rng["min"]), lost["ticker"].map(rng["max"])
    lost = lost[(lost["date"] > lo) & (lost["date"] < hi)]
    trading = {d: _is_trading(d) for d in lost["date"].unique()}
    lost = lost[lost["date"].map(trading)]
    if lost.empty:
        return new, {}
    lost = _on_basis(lost, old, new)
    by_day = lost.groupby(lost["date"].dt.strftime("%Y-%m-%d"))["ticker"].count()
    info = {"rows": int(len(lost)), "days": {d: int(n) for d, n in by_day.sort_values(ascending=False).head(5).items()}}
    log(f"daily: kept {len(lost)} bars the download lacked ({info['days']})")
    return _clean(pd.concat([new, lost[new.columns]], ignore_index=True)), info


def yf_quick(tickers: list[str], **kw) -> pd.DataFrame:
    """One request per batch and no ticker-by-ticker retries: a repair must stay cheap when the source lacks the day."""
    import yfinance as yf

    frames = []
    for i in range(0, len(tickers), BATCH):
        batch = tickers[i:i + BATCH]
        try:
            got = _long_from_yf(yf.download(batch, group_by="ticker", threads=True, progress=False, auto_adjust=True,
                                            timeout=30, **kw), batch)
            if not got.empty:
                frames.append(got)
        except Exception as e:
            errors.append(f"yf quick batch {i}: {e!r}"[:200])
        time.sleep(0.5)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def dailyfix_due(out: pathlib.Path, meta: dict, now_et: dt.datetime) -> bool:
    """A trading day is missing from the daily file and the last try for it was long enough ago."""
    p = out / "daily.csv.gz"
    if not p.exists():
        return False
    try:
        days = missing_days(pd.read_csv(p, usecols=["date", "ticker"]))
    except Exception:
        return False
    if not days:
        return False
    fix = meta.get("daily_fix") or {}
    if fix.get("days") == days:
        if int(fix.get("tries") or 0) >= DAILYFIX_MAX_TRIES:
            return False
        try:
            last = dt.datetime.fromisoformat(fix["last_utc"])
            if (now_et.astimezone(dt.timezone.utc) - last).total_seconds() < DAILYFIX_EVERY_MIN * 60:
                return False
        except Exception:
            pass
    return True


def mode_dailyfix(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime, download=None):
    """Ask the source again for the trading days missing from the daily file, those days only. A handful of liquid
    tickers go first: when they do not have the day either, the full list is not asked."""
    p = out / "daily.csv.gz"
    if not p.exists():
        return
    df = _clean(pd.read_csv(p))
    days = missing_days(df)
    prev = meta.get("daily_fix") or {}
    meta["daily_fix"] = {"days": days, "tries": (int(prev.get("tries") or 0) + 1) if prev.get("days") == days else 1,
                         "last_utc": now_et.astimezone(dt.timezone.utc).isoformat(timespec="seconds")}
    if not days:
        meta["daily_holes"] = []
        return
    dl = download or yf_quick
    have_t = set(tickers)
    probe_t = [t for t in CHECK_TICKERS if t in have_t] or tickers[:30]
    added = 0
    for day in days:
        d0 = pd.Timestamp(day)
        win = {"start": (d0 - pd.Timedelta(days=6)).date().isoformat(), "end": (d0 + pd.Timedelta(days=6)).date().isoformat(),
               "interval": "1d"}
        probe = _clean(dl(probe_t, **win))
        n_probe = 0 if probe.empty else int(probe[probe["date"] == d0]["ticker"].nunique())
        if n_probe < 0.5 * len(probe_t):
            log(f"dailyfix: the source still has no bar for {day} ({n_probe} of {len(probe_t)} probe tickers)")
            continue
        got = _started_bars(_clean(dl(tickers, **win)), now_et)
        if got.empty:
            continue
        there = set(df.loc[df["date"] == d0, "ticker"])
        add = got[(got["date"] == d0) & ~got["ticker"].isin(there)]
        add = _on_basis(add, got[got["date"] != d0], df)
        if len(add):
            df = _clean(pd.concat([df, add[df.columns]], ignore_index=True))
            added += len(add)
            log(f"dailyfix: {day}: {len(add)} bars added")
    if added:
        df.to_csv(p, index=False, compression="gzip")
        meta["daily_fix"]["added"] = int(added)
        meta["daily_updated_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    left = missing_days(df)
    meta["daily_holes"] = left
    if left:
        errors.append(f"daily: no bars for the trading day(s) {', '.join(left)} (try {meta['daily_fix']['tries']}); "
                      "the engine rebuilds them from the session data until the source has them")
    else:
        meta["daily_fix"]["fixed_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


# ----------------------------------------------------------------------------- a day's bar settles after the first fetch
# Dec 23, 2026 (found while repairing Dec 22): the bar fetched 20 minutes after the close is not the bar the same
# source shows later. Fetched again a day on, Dec 22's high was higher for 211 of 2,267 tickers (never lower; 52 by
# more than 0.25%, 7 by more than 1%), its low lower for 153, and after that one re-fetch the bar no longer moved.
# The first fetch was short of the session's own 30-minute bars for 121 tickers. Every rule is tested on settled bars
# (the weekly history), yet a scan read the first-fetch bar of the day before until the next evening's download.
# So the newest sessions are fetched again, twice: about 50 minutes after the close (before the post-close scan) and
# in the first pass of the next morning (before the pre-market check). Each pass says in meta.json how many bars
# moved (daily_settle), which is the measure of when a bar has settled.
SETTLE_DAYS = 2               # the newest sessions in the file that are fetched again
SETTLE_AFTER_CLOSE_MIN = 50   # the evening pass: this long after the close
SETTLE_MIN_SHARE = 0.6        # a day is replaced only when the fetch has this share of the file's tickers for it
SETTLE_MOVED = 0.0005         # a field that moved by more than this counts as moved
SETTLE_SANE = 0.25            # a fetch whose closes sit this far from the file's for over 2% of tickers is not used


def settle_due(now_et: dt.datetime, meta: dict) -> str | None:
    """"pm" about 50 minutes after the close of a trading day whose final bars are in; "am" before the open of a
    trading day; None when that pass has been made (meta settled_pm / settled_am hold the day) or it is not time."""
    d, t = now_et.date(), now_et.time()
    if not (cal.is_trading_day(d) if cal else d.weekday() < 5):
        return None
    close_t = dt.time(13, 0) if (cal and cal.is_early_close(d)) else dt.time(16, 0)
    after = (dt.datetime.combine(d, close_t) + dt.timedelta(minutes=SETTLE_AFTER_CLOSE_MIN)).time()
    if t >= after and meta.get("daily_final_for") == str(d) and meta.get("settled_pm") != str(d):
        return "pm"
    if dt.time(4, 0) <= t < REGULAR_OPEN and meta.get("settled_am") != str(d):
        return "am"
    return None


def mode_settle(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime, download=None):
    """Fetch the newest SETTLE_DAYS sessions again and put their bars in the daily file in place of the first-fetch
    ones, on the file's price basis. Nothing is written unless the fetch is whole and sane; a ticker the fetch lacks
    keeps the bar it had."""
    slot = settle_due(now_et, meta)
    p = out / "daily.csv.gz"
    if slot is None or not p.exists():
        return
    meta["settled_" + slot] = str(now_et.date())            # one try per slot and day, whatever comes of it
    df = _clean(pd.read_csv(p))
    days = sorted(d for d in df["date"].unique() if _is_trading(d))[-SETTLE_DAYS:]
    if not days:
        return
    d0 = pd.Timestamp(days[0])
    win = {"start": (d0 - pd.Timedelta(days=9)).date().isoformat(),
           "end": (pd.Timestamp(now_et.date()) + pd.Timedelta(days=1)).date().isoformat(), "interval": "1d"}
    got = _started_bars(_clean((download or yf_quick)(tickers, **win)), now_et)
    rec = {"at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "slot": slot, "days": {}}
    log_ = list(meta.get("daily_settle") or [])[-11:]
    meta["daily_settle"] = log_ + [rec]
    if got.empty:
        rec["skipped"] = "nothing fetched"
        return
    new, rec["widened"] = whole_bars(got[got["date"].isin(days)])
    new = _on_basis(new, got[~got["date"].isin(days)], df)
    key = ["date", "ticker"]
    old = df[df["date"].isin(days)]
    both = old.merge(new, on=key, suffixes=("_old", "_new"))
    if both.empty:
        rec["skipped"] = "no bar in common"
        return
    off = ((both["close_new"] / both["close_old"] - 1).abs() > SETTLE_SANE).mean()
    if off > 0.02:
        rec["skipped"] = f"{off:.1%} of closes sit over {SETTLE_SANE:.0%} from the file's: not used"
        errors.append("settle: " + rec["skipped"])
        return
    use = []
    for day in days:
        n_file, b = int((old["date"] == day).sum()), both[both["date"] == day]
        tag = str(pd.Timestamp(day).date())
        if n_file == 0 or len(b) < SETTLE_MIN_SHARE * n_file:
            rec["days"][tag] = {"tickers": len(b), "skipped": "the fetch has too few tickers for this day"}
            continue
        moved = {f: int(((b[f + "_new"] / b[f + "_old"] - 1).abs() > SETTLE_MOVED).sum()) for f in ("open", "high", "low", "close")}
        rec["days"][tag] = {"tickers": len(b), **moved, "high_up": int((b["high_new"] > b["high_old"] * (1 + SETTLE_MOVED)).sum()),
                            "low_down": int((b["low_new"] < b["low_old"] * (1 - SETTLE_MOVED)).sum())}
        use.append(day)
    if not use:
        return
    take = new[new["date"].isin(use)].merge(old[key], on=key)            # only bars the file already has are replaced
    idx = df.set_index(key).index.isin(take.set_index(key).index)
    fixed = _clean(pd.concat([df[~idx], take[df.columns]], ignore_index=True))
    if len(fixed) != len(df) or missing_days(fixed):
        rec["skipped"] = "the result did not hold the file's rows and days: not written"
        errors.append("settle: " + rec["skipped"])
        return
    fixed.to_csv(p, index=False, compression="gzip")
    meta["daily_updated_utc"] = rec["at_utc"]
    log(f"settle ({slot}): {json.dumps(rec['days'])}")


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
    if not new.empty:
        new, widened = whole_bars(new, days=sorted(new["date"].unique())[-SETTLE_DAYS:])
        if not partial:
            meta["daily_widened"] = widened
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
        new, kept = keep_lost_bars(new, old)              # Dec 23, 2026: a download without Dec 22 cost the file that day
        if kept:
            meta["daily_kept_bars"] = {**kept, "at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
        keep = old[old["ticker"].isin(set(tickers) - have)]
        if len(keep):
            new = pd.concat([new, _clean(keep)], ignore_index=True)
    new.to_csv(old_p, index=False, compression="gzip")
    meta["daily_holes"] = missing_days(new)
    if meta["daily_holes"]:
        errors.append(f"daily: no bars for the trading day(s) {', '.join(meta['daily_holes'])}; asking for them again")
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
# auction, see engine/sessions.py market).
#
# Dec 22, 2026: the first source, Nasdaq's website, refused the nightly request from Dec 17 on. The desk does not work
# around a refusal, so that request is gone. The reading now comes from a source that gives the desk a key
# (pipeline/vendors.py): Alpaca's consolidated-tape bars for the whole original list, and Massive's bars for the night
# session on a short list. With no key nothing is asked and nothing is written.
#
# Later the same day the owner asked whether the reading is needed at all. It is not: nothing trades on it, four
# sessions (Dec 11-16) answered its question the same way (92-94% of a typical ticker's shares in regular hours), and
# the 23/5 timing test runs on prices. The reading is retired and no keys were set up for it. The reader below stays,
# switched off, for the day a key exists for another reason (night-session bars, a longer price history).
# The after-hours figure includes the closing auction's prints.
EXTVOL_DIR = "extvol"
EXTVOL_COLS = ["date", "ticker", "pre_volume", "post_volume", "night_volume"]
EXTVOL_MIN_ANSWERED = 0.6      # below this share of the tickers asked the trade date is asked again on the next pass
EXTVOL_MAX_TRIES = 3
EXTVOL_KEEP_FILES = 8
EXTVOL_NIGHT_LIST = 30         # tickers asked from Massive's free plan (5 calls a minute: about six minutes)
EXTVOL_SETTLE_MIN = 16         # minutes after the last session before a delayed plan can answer for it


def extvol_day(now_et: dt.datetime) -> dt.date | None:
    """The finished trade date whose extended-hours totals can be read now, or None while a trading day is still
    writing them (3:55 AM to 8:05 PM ET)."""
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


def extvol_has_source(env=None) -> bool:
    import vendors as V
    return bool(V.alpaca_keys(env) or V.massive_key(env))


def merge_extvol(old: pd.DataFrame | None, new: pd.DataFrame, day) -> pd.DataFrame:
    """A month's rows with the trade date's rows replaced by the new ones (an older file has no night column)."""
    old = old if old is not None else pd.DataFrame(columns=EXTVOL_COLS)
    old, new = old.reindex(columns=EXTVOL_COLS), new.reindex(columns=EXTVOL_COLS)
    keep = old[old["date"].astype(str) != str(day)]
    out = pd.concat([keep, new], ignore_index=True) if len(keep) else new.copy()
    return out[EXTVOL_COLS].sort_values(["date", "ticker"]).reset_index(drop=True)


def mode_extvol(out: pathlib.Path, items: list[dict], meta: dict, now_et: dt.datetime, get=None, day=None, env=None,
                sleep=None) -> bool:
    """Read the original list's pre-market, after-hours and night share volume for the finished trade date, once per
    date, from the sources the desk has a key for. Returns whether anything was asked."""
    import vendors as V
    td = day or extvol_day(now_et)
    if td is None or meta.get("extvol_for") == str(td):
        return False
    core = [i["ticker"] for i in items if i.get("tier", "core") == "core" and i.get("type") != "index"]
    akeys, mkey = V.alpaca_keys(env), V.massive_key(env)
    stamp = {"for": str(td), "at_et": now_et.isoformat(timespec="minutes"), "list": len(core)}
    if not akeys and not mkey:
        return False                           # no key, no reading: nothing is asked and nothing is written
    tries = meta.get("extvol_tries") or {}
    if int(tries.get(str(td), 0)) >= EXTVOL_MAX_TRIES:
        return False
    close = _close_time(td)
    win = V.session_windows(td, close)
    if day is None and now_et < win["post"][1] + dt.timedelta(minutes=EXTVOL_SETTLE_MIN):
        return False                           # after hours just ended: a delayed plan answers a little later
    t0, vols, why, sources, missed, asked = time.time(), {}, {}, [], 0, 0
    if akeys:
        sources.append("alpaca")
        asked = len(core)
        for tk, bars in V.alpaca_bars(core, win["night"][0], win["post"][1], akeys, get=get, why=why).items():
            vols[tk] = V.session_volumes(bars, td, close)
    tape_has_night = any(v["bars"]["night"] for v in vols.values())     # does the first source carry the night session?
    for v in vols.values():
        v["night_known"] = tape_has_night
    if mkey and not tape_has_night:            # the night session from Massive, for a short list
        first = [t for t in NIGHT_PROBE if t in core]
        need = (first + [t for t in core if t not in first])[:EXTVOL_NIGHT_LIST]
        sources.append("massive")
        got, missed = V.massive_sessions(need, td, mkey, close, get=get, sleep=sleep)
        asked = asked or len(need)
        for tk, sv in got.items():
            if tk in vols:
                vols[tk]["night"] = sv["night"] if sv["night"] is not None else (0 if sv["bars"]["regular"] else None)
                vols[tk]["night_known"] = True
            else:
                vols[tk] = {**sv, "night_known": True}
    rows = []
    for tk, v in sorted(vols.items()):
        traded = bool(v["bars"]["regular"])                      # it has a regular session: no bar outside it means 0 shares
        z = lambda x: x if x is not None else (0 if traded else None)   # noqa: E731
        rows.append({"date": str(td), "ticker": tk, "pre_volume": z(v.get("pre")), "post_volume": z(v.get("post")),
                     "night_volume": z(v.get("night")) if v.get("night_known") else None})
    tries = {k: v for k, v in tries.items() if k >= str(td - dt.timedelta(days=7))}
    tries[str(td)] = int(tries.get(str(td), 0)) + 1
    meta.update({"extvol_tries": tries, "extvol_last": {
        **stamp, "asked": asked, "answered": len(rows), "failed": max(0, asked - len(rows)), "sources": sources,
        "stopped": None if rows else "not answered", "why": dict(sorted(why.items(), key=lambda kv: -kv[1])[:3]),
        "massive_missed": missed, "with_pre": sum(r["pre_volume"] is not None for r in rows),
        "with_post": sum(r["post_volume"] is not None for r in rows),
        "with_night": sum(r["night_volume"] is not None for r in rows), "seconds": round(time.time() - t0)}})
    if rows:
        new = pd.DataFrame(rows, columns=EXTVOL_COLS)
        for c in EXTVOL_COLS[2:]:
            new[c] = pd.array(new[c], dtype="Int64")
        d = out / EXTVOL_DIR
        d.mkdir(parents=True, exist_ok=True)
        f = d / f"extvol_{str(td)[:7]}.csv"
        old = pd.read_csv(f, dtype={c: "Int64" for c in EXTVOL_COLS[2:]}) if f.exists() else None
        merge_extvol(old, new, td).to_csv(f, index=False)
        for stale in sorted(d.glob("extvol_*.csv"))[:-EXTVOL_KEEP_FILES]:
            stale.unlink()
    if asked and len(rows) >= EXTVOL_MIN_ANSWERED * asked:
        meta["extvol_for"] = str(td)
    else:
        errors.append(f"extended-hours volume for {td}: {len(rows)} of {asked} tickers answered ({', '.join(sources)})")
    log(f"extvol {td}: {len(rows)} of {asked} answered from {sources}, {round(time.time() - t0)}s")
    return True


INTRADAY_MIN_SHARE = 0.6      # today's bars for fewer tickers than this share: the rest is asked from the quotes
# Minutes after the regular open before a running session's open is taken as firm. Dec 24, 2026: between the passes of
# 9:41 and 9:56 AM ET the source changed the open of 961 of 2,252 tickers (384 by over 1%), and of the 822 bars whose
# open sat outside the range at 9:41, 718 got another open by 9:56, 558 of them inside the range they already had: that
# early the open is the wrong half, so the range is not widened to it. Late in the session it is the other way round
# (Dec 23, 3:51 PM: the settled bar kept the open in 94 of 94), see whole_bars.
OPEN_FIRM_MIN = 45


STALE_SESSIONS = 3            # a ticker with no bar in the daily file's newest sessions has stopped trading


def stale_tickers(out: pathlib.Path, meta: dict) -> set:
    """Tickers of the daily file whose last bar is older than its newest STALE_SESSIONS sessions: delisted, merged or
    matured names the universe still lists. Dec 24, 2026: 16 of 2,289, last traded between Nov 6 and Dec 17; every
    intraday pass asked for each of them four times with pauses, about 225 of its 340 seconds, and that pass's length
    is what makes the pre-close scans' prices old. Worked out once per daily file and kept in meta.json."""
    key = str(meta.get("daily_last_date") or "")
    kept = meta.get("daily_stale") or {}
    if key and kept.get("for") == key:
        return set(kept.get("tickers") or [])
    p = out / "daily.csv.gz"
    if not p.exists():
        return set()
    try:
        d = pd.read_csv(p, usecols=["date", "ticker"])
        days = sorted(d["date"].unique())
        if len(days) <= STALE_SESSIONS:
            return set()
        last = d.groupby("ticker")["date"].max()
        stale = sorted(last[last < days[-STALE_SESSIONS]].index)
    except Exception as e:
        errors.append(f"stale tickers: {e!r}"[:160])
        return set()
    if len(stale) > 0.05 * max(1, d["ticker"].nunique()):          # that many at once is a broken file, not delistings
        errors.append(f"stale tickers: {len(stale)} look stopped at once; none is skipped")
        return set()
    meta["daily_stale"] = {"for": key or str(days[-1])[:10], "tickers": stale}
    return set(stale)


def mode_intraday(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime, quote_json=None):
    """Today's bar so far for every ticker. Dec 24, 2026: that morning the source's 5-minute bars had nothing of the
    day for hours while its quotes were live. The pre-close scans decide on this file, so when the daily bars lack
    today for most tickers during the session, the tickers without one take theirs from the quotes."""
    log("intraday snapshot")
    began = time.time()
    gone = stale_tickers(out, meta) & set(tickers)
    tickers = [t for t in tickers if t not in gone]
    df, failed = yf_download(tickers, straggler_tries=1, period="5d", interval="1d")
    today = pd.Timestamp(now_et.date())
    cols = ["date", "ticker", "open", "high", "low", "close", "volume"]
    df = _clean(df) if (df is not None and not df.empty) else pd.DataFrame(columns=cols)
    snap = df[df["date"] == today].copy() if not df.empty else pd.DataFrame(columns=cols)
    # the open is firm only a while into the session (OPEN_FIRM_MIN): before that the range is the better half
    firm = now_et >= dt.datetime.combine(now_et.date(), REGULAR_OPEN, now_et.tzinfo) + dt.timedelta(minutes=OPEN_FIRM_MIN)
    snap, widened = whole_bars(snap) if firm else (snap, None)
    source = "bars"
    if len(snap) < INTRADAY_MIN_SHARE * len(tickers) and now_et.time() >= dt.time(9, 35):
        try:
            have = set(snap["ticker"])
            add = pd.DataFrame(intraday_quote_rows(yahoo_quotes([t for t in tickers if t not in have], quote_json), now_et))
            if len(add):
                source = "bars and quotes" if len(snap) else "quotes"
                snap = _clean(pd.concat([snap[cols], add[cols]], ignore_index=True))
        except Exception as e:
            errors.append(f"intraday quotes: {e!r}"[:160])
    if snap.empty:
        errors.append("intraday: no bar for today yet" + ("" if now_et.time() < dt.time(9, 35) else " (daily bars and quotes)"))
        return
    snap["asof"] = now_et.isoformat(timespec="minutes")
    snap.to_csv(out / "intraday.csv", index=False)
    meta.update({"intraday_asof": now_et.isoformat(timespec="minutes"), "intraday_tickers": int(len(snap)),
                 "intraday_source": source, "intraday_widened": widened, "intraday_skipped": len(gone),
                 "intraday_secs": int(round(time.time() - began))})
    log(f"intraday: {len(snap)} tickers ({source}); range widened to hold the open or the last price: "
        f"{'not yet, the open is not firm' if widened is None else widened}")


def yahoo_quotes(symbols: list[str], quote_json=None) -> list[dict]:
    """The quote of every symbol (batches of NIGHT_QUOTE_BATCH). quote_json(symbols) -> reply: the tests' stand-in."""
    if quote_json is None:
        from yfinance.data import YfData   # handles Yahoo's cookie and crumb

        yd = YfData()

        def quote_json(symbols):
            return yd.get_raw_json(QUOTE_URL, params={"symbols": ",".join(symbols), "formatted": "false"}, timeout=30)
    # Dec 24, 2026: eight minutes after a pass in which all 16 batches answered, every batch of the next pass was
    # refused (HTTP 401: the service did not accept that process's session). A refusal is tried once more after a
    # pause; when the first batch is refused twice the pass stops asking (15 more refusals help nobody) and says so
    # once: the next pass, ten minutes on, starts a new session.
    results, refused = [], 0
    for i in range(0, len(symbols), NIGHT_QUOTE_BATCH):
        js, last = None, None
        for attempt in range(2):
            try:
                js = quote_json(symbols[i:i + NIGHT_QUOTE_BATCH])
                break
            except Exception as e:
                last = e
                time.sleep(6)
        if js is None:
            refused += 1
            if i == 0 or refused >= 3:
                errors.append(f"quotes: refused twice at batch {i} ({last!r}); not asking further in this pass"[:200])
                break
            errors.append(f"quotes batch {i}: {last!r}"[:160])
            continue
        results += (((js or {}).get("quoteResponse") or {}).get("result")) or []
        time.sleep(0.5)
    return results


def intraday_quote_rows(results: list, now_et: dt.datetime) -> list[dict]:
    """Quote replies -> today's bar so far for every ticker whose last regular trade is of today's session: the
    quote's own open, day high, day low, last price and volume."""
    today, rows = now_et.date(), []
    for q in results or []:
        ts, px = q.get("regularMarketTime"), q.get("regularMarketPrice")
        if ts is None or px is None or not q.get("symbol"):
            continue
        try:
            t = dt.datetime.fromtimestamp(int(ts), now_et.tzinfo)
            px = float(px)
            o = float(q.get("regularMarketOpen") or px)
            h = max(float(q.get("regularMarketDayHigh") or px), px, o)
            lo = min(float(q.get("regularMarketDayLow") or px), px, o)
            v = int(float(q.get("regularMarketVolume") or 0))
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        if t.date() != today or t.time() < REGULAR_OPEN or not px > 0:
            continue
        rows.append({"date": pd.Timestamp(today), "ticker": q["symbol"], "open": o, "high": h, "low": lo, "close": px, "volume": v})
    return rows


def premarket_quote_rows(results: list, now_et: dt.datetime) -> tuple[list[dict], dict]:
    """Quote replies -> pre-market rows: the pre-market price of every ticker whose pre-market trade is of this
    morning (4:00 to 9:30 AM ET). The quote has one price, so the high and the low are that price. Also what was
    seen: how many answered, how many had a trade of this morning, the market state the source reports."""
    today, rows, states = now_et.date(), [], {}
    for q in results or []:
        st = str(q.get("marketState") or "?")
        states[st] = states.get(st, 0) + 1
        price, ts = q.get("preMarketPrice"), q.get("preMarketTime")
        if price is None or ts is None or not q.get("symbol"):
            continue
        try:
            t = dt.datetime.fromtimestamp(int(ts), now_et.tzinfo)
            price = float(price)
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        if t.date() != today or not (dt.time(4, 0) <= t.time() < REGULAR_OPEN) or not price > 0:
            continue
        rows.append({"ticker": q["symbol"], "pm_last": round(price, 4), "pm_high": round(price, 4), "pm_low": round(price, 4),
                     "pm_volume": 0, "asof": now_et.isoformat(timespec="minutes")})
    return rows, {"answered": len(results or []), "with_trade_today": len(rows), "states": states}


def mode_premarket(out: pathlib.Path, tickers: list[str], meta: dict, now_et: dt.datetime, quote_json=None):
    log("pre-market snapshot")
    import yfinance as yf

    rows = []
    today = pd.Timestamp(now_et.date())
    # Dec 24, 2026 (a half day): three passes between 6:18 and 6:52 AM ET wrote nothing and said nothing, each done in
    # 85 seconds: every "1d" request came back without a bar of today, and an empty batch was skipped in silence. The
    # pass now counts what it gets, tries a 5-day window once when the first batches have no bar of today (the filter
    # below keeps this morning's bars only, so a wider window is safe), and says so in meta.json when it ends empty.
    period, diag = "1d", {"batches": 0, "empty": 0, "with_today": 0, "newest_bar": None}

    def fetch(batch, per):
        df = yf.download(batch, period=per, interval="5m", prepost=True, group_by="ticker",
                         threads=True, progress=False, auto_adjust=False, timeout=30)
        return _long_from_yf(df, batch)

    def has_today(lg):
        return (not lg.empty) and bool((lg["date"].dt.normalize() == today).any())

    for i in range(0, len(tickers), BATCH):
        batch = [t for t in tickers[i:i + BATCH] if not t.startswith("^")]
        lg = pd.DataFrame()
        for attempt in range(3):
            try:
                lg = fetch(batch, period)
                break
            except Exception as e:
                errors.append(f"premarket batch {i}: {e!r}"[:160])
                lg = pd.DataFrame()
                time.sleep(4 * (attempt + 1))
        if i == 0 and period == "1d" and not has_today(lg):
            try:                                             # the first batch has nothing of today: is a wider window different?
                wide = fetch(batch, "5d")
                if has_today(wide):
                    period, lg = "5d", wide
                    log("pre-market: the 1-day window has no bar of today, the 5-day window has: using it for this pass")
            except Exception as e:
                errors.append(f"premarket 5d probe: {e!r}"[:160])
        diag["batches"] += 1
        if not lg.empty:
            nb = str(lg["date"].max())
            diag["newest_bar"] = max(diag["newest_bar"] or nb, nb)
        if lg.empty:
            diag["empty"] += 1
            continue
        if has_today(lg):
            diag["with_today"] += 1
        # _long_from_yf normalised timestamps to naive ET. Only this morning's bars before the open count: with a
        # night session, "1d" of extended-hours bars can begin the evening before (9:00 PM ET), and a ticker with
        # no trade yet today must not show yesterday's pre-market price as this morning's.
        for t, g in lg.groupby("ticker"):
            g = g[(g["date"].dt.normalize() == today) & (g["date"].dt.time < REGULAR_OPEN)]
            if g.empty:
                continue
            rows.append({"ticker": t, "pm_last": round(float(g["close"].iloc[-1]), 4),
                         "pm_high": round(float(g["high"].max()), 4), "pm_low": round(float(g["low"].min()), 4),
                         "pm_volume": int(pd.to_numeric(g["volume"], errors="coerce").fillna(0).sum()),
                         "asof": now_et.isoformat(timespec="minutes")})
        time.sleep(1)
    source = "bars"
    if not rows and now_et.time() >= dt.time(4, 30):
        # Dec 24, 2026: the 5-minute bars had nothing of the morning at 7:03 AM ET (newest bar: the evening before).
        # The quote of each ticker carries its pre-market price and when it traded: a second way to the same fact.
        try:
            results = yahoo_quotes([t for t in tickers if not str(t).startswith("^")], quote_json)
            rows, diag["quotes"] = premarket_quote_rows(results, now_et)
            if rows:
                source = "quotes"
        except Exception as e:
            errors.append(f"premarket quotes: {e!r}"[:160])
    if rows:
        pd.DataFrame(rows).to_csv(out / "premarket.csv", index=False)
        meta.update({"premarket_asof": now_et.isoformat(timespec="minutes"), "premarket_tickers": len(rows),
                     "premarket_source": source})
    meta["premarket_last"] = {"at": now_et.isoformat(timespec="minutes"), "rows": len(rows), "period": period, "source": source, **diag}
    if not rows and now_et.time() >= dt.time(4, 30):
        errors.append(f"premarket: no bar of this morning in {diag['batches']} batches ({diag['empty']} came back empty; "
                      f"newest bar seen {diag['newest_bar']}) and no pre-market trade of today in the quotes "
                      f"({json.dumps(diag.get('quotes'))}); premarket.csv is still from {meta.get('premarket_asof')}")
    log(f"pre-market: {len(rows)} tickers ({source}; {period}; {json.dumps(diag)})")


def mode_earnings(out: pathlib.Path, stocks: list[str], meta: dict, now_et: dt.datetime):
    """Each stock's next earnings date from Yahoo's calendar.

    Dec 22, 2026: Nasdaq's website calendar came first until today, asked with a browser-like request. It had answered
    none of its days for a week (on Dec 21 the wait ran the pass past the refresh window and the day's final bars were
    missed), so every date already came from here. That request is gone: the desk does not dress a request up for a
    site that is not answering it. What is lost with it is the time of day (before the open or after the close),
    which this calendar does not give; "when" is "?" and the engine treats the whole day as the event."""
    log("earnings calendar")
    res: dict[str, dict] = {}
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
    # a trading day missing from the daily file is asked for again, by itself (Dec 23, 2026)
    if "daily" not in modes and "history" not in modes and dailyfix_due(out, meta, now_et):
        modes.append("dailyfix")
    # the newest sessions' bars are fetched again once they have settled (Dec 23, 2026), after any repair
    if "daily" not in modes and "history" not in modes and settle_due(now_et, meta):
        modes.append("settle")
    # the sessions summary (23/5 timing study) never runs in the pass that publishes the day's final bars
    if sessions_due(now_et, meta) and "daily" not in modes and "history" not in modes:
        modes.append("sessions")
    # extended-hours volume, once per finished trade date, in a pass that is not publishing bars (Dec 13, 2026)
    # (Dec 22, 2026: only when the desk has a key for a source that allows the reading; the reading is retired and
    # without a key nothing is asked)
    ev = extvol_day(now_et)
    if ev is not None and meta.get("extvol_for") != str(ev) and not modes and extvol_has_source() \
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
             "dailyfix": lambda: mode_dailyfix(out, tickers, meta, now_et),
             "settle": lambda: mode_settle(out, tickers, meta, now_et),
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
