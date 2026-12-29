"""Is the market-data refresh loop on right now?

    python pipeline/keeper_window.py            # exit 0 = keep refreshing, 2 = stay alive asleep, 1 = stop

GitHub runs scheduled workflows about once an hour, however often they are asked for (Nov 13, 2026: one run an
hour all day at 15-minute spacing), so prices on the data branch could be an hour old when a scan ran. The
12:25 PM PT pre-close scan found 55-minute-old prices and had to wait for a refresh. So on a trading day the
workflow keeps itself running from before the pre-market check until after the final daily bars, and refreshes
every 10 minutes instead of waiting for GitHub's schedule.
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib
import os
import sys
from zoneinfo import ZoneInfo

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
try:
    from engine import calendar as cal  # noqa: E402
except Exception:  # pragma: no cover - the calendar ships with the repo
    cal = None

ET = ZoneInfo("America/New_York")
START = dt.time(6, 30)       # 3:30 AM PT: before the 5:17 AM PT pre-market check (pre-market prices from 4:00 AM ET)
AFTER_CLOSE = 40             # minutes after the close: the final daily bars land 10-20 minutes after it


def window(now_et: dt.datetime) -> tuple[dt.datetime, dt.datetime] | None:
    d = now_et.date()
    trading = cal.is_trading_day(d) if cal else d.weekday() < 5
    if not trading:
        return None
    close = dt.time(13, 0) if (cal and cal.is_early_close(d)) else dt.time(16, 0)
    start = dt.datetime.combine(d, START, ET)
    end = dt.datetime.combine(d, close, ET) + dt.timedelta(minutes=AFTER_CLOSE)
    return start, end


CLOSING_MIN = 60             # minutes before the close in which the loop's passes are timed for the two scans
# A pass starts this many minutes before the close. Measured on the scans of Dec 7 to 24, 2026 (27 runs): on a full
# day the pre-close scan starts 32.8 to 33.7 minutes before the close and the late check 6.3 to 7.1; on a half day
# (its own two tasks, Dec 24) 38.3 and 11.3. A pass is published up to 6 minutes after it starts. So the pass each
# scan reads starts 43 and 17 minutes before the close on a full day, 48 and 21 on a half day: published at least
# 2.5 minutes before the scan starts, with prices 9.5 to 10 minutes old when it does.
# With the pass the 10-minute rhythm starts a minute into the window, that is six passes in the hour, as before.
# Dec 29, 2026: the late check was moved from 12:47 to 12:43 PM PT (the owner: time to read the news and to act). The
# scheduler starts it at about 12:45 and its scan runs a minute or two later, about 14 minutes before the close. A pass
# is now published 1.5 minutes after it starts (12 passes of Dec 29), so the late check's pass starts 21 minutes before
# the close: published at about 12:40:30, with prices about 7 minutes old at the scan, 11 if the scan is 4 minutes late.
CLOSING_MARKS = (43, 32, 21, 7)
CLOSING_MARKS_HALF = (48, 38, 29, 21, 9)
SCAN_STARTS = {"full": (33.5, 14.0), "half": (38.3, 11.3)}      # minutes before the close, as measured


def closing_marks(d) -> tuple:
    return CLOSING_MARKS_HALF if (cal and cal.is_early_close(d)) else CLOSING_MARKS


def _close_of(now_et: dt.datetime):
    d = now_et.date()
    if not (cal.is_trading_day(d) if cal else d.weekday() < 5):
        return None
    return dt.datetime.combine(d, dt.time(13, 0) if (cal and cal.is_early_close(d)) else dt.time(16, 0), ET)


def closing(now_et: dt.datetime) -> bool:
    """The last CLOSING_MIN minutes of a session. The pre-close scan (it starts about 34 minutes before the close, 38
    on a half day) and the late check (about 14 before, 11 on a half day) decide sells and buys at the close on these
    prices."""
    close = _close_of(now_et)
    return close is not None and close - dt.timedelta(minutes=CLOSING_MIN) <= now_et < close


def closing_sleep(now_et: dt.datetime) -> int | None:
    """Seconds until the next pass of the closing window; None outside it.
    Dec 23, 2026: with passes at one minute past every 10-minute mark the late check read prices 17 minutes old, and
    the pre-close scan got its prices 47 seconds before it started. The load stays what it was (a pass every 10
    minutes: Dec 24, the source refused a second quote session 8 minutes after the first, so this is no day to ask
    twice as often); the passes are moved instead (closing_marks). Dec 24: the first set of marks (47 and 17 minutes
    before the close on every day) gave the half-day late check prices 15.7 minutes old, because it starts 11 minutes
    before the close, not 8, and would have given a full day's first scan 13.5: the marks now follow the measured
    starts of the scans, by kind of day."""
    if not closing(now_et):
        return None
    close = _close_of(now_et)
    for m in closing_marks(now_et.date()):
        t = close - dt.timedelta(minutes=m)
        if t > now_et + dt.timedelta(seconds=5):
            return int((t - now_et).total_seconds())
    return int((close - now_et).total_seconds()) + 60            # past the last one: a minute after the close


def keep_running(now_et: dt.datetime) -> bool:
    w = window(now_et)
    return bool(w and w[0] <= now_et < w[1])


FINAL_WAIT_H = 4   # hours after the window's end that the loop still refreshes while the day's final bars are missing


def final_missing(now_et: dt.datetime, meta: dict | None) -> bool:
    """Dec 21, 2026: a slow source held one pass from 4:11 to 4:57 PM ET, the window closed meanwhile and the day's
    final bars were never fetched. After the window the loop now goes on until they are in (FINAL_WAIT_H at most)."""
    w = window(now_et)
    if not w or not meta or not (w[1] <= now_et < w[1] + dt.timedelta(hours=FINAL_WAIT_H)):
        return False
    today = str(now_et.date())        # the four-session summary runs in the pass after the final bars: wait for it too
    # Dec 23, 2026: and for the evening pass that fetches the newest bars again, 50 minutes after the close (mode settle)
    return (str(meta.get("daily_final_for") or "") < today or str(meta.get("sessions_for") or "") < today
            or str(meta.get("settled_pm") or "") < today)


WATCH_HOURS = 18   # stay alive (asleep, fetching nothing) when the next refresh window starts within this many hours


def next_start(now_et: dt.datetime) -> dt.datetime | None:
    """When the next refresh window opens (today's, if it has not opened yet), looking up to 10 days ahead."""
    for k in range(0, 11):
        d = now_et.date() + dt.timedelta(days=k)
        w = window(dt.datetime.combine(d, dt.time(12, 0), ET))
        if w and w[0] > now_et:
            return w[0]
    return None


def state(now_et: dt.datetime) -> str:
    """"on": refresh every 10 minutes. "wait": between windows with the next one near: stay alive and sleep, so the
    morning never depends on GitHub's schedule. "off": stop (a weekend or holiday gap; the schedule restarts it).

    Dec 3, 2026: the 5:17 AM PT pre-market check found yesterday's pre-market prices. GitHub had started none of
    the scheduled runs asked for from 3:04 AM PT; the first one began at 5:18 AM (5:04 and 5:10 the two days
    before). A run that is already alive at 3:30 AM PT cannot be late, so the loop no longer stops after the
    close: it sleeps through the night, handing over to a new run before GitHub's 6-hour limit as it does by day."""
    if keep_running(now_et):
        return "on"
    nx = next_start(now_et)
    if nx is not None and nx - now_et <= dt.timedelta(hours=WATCH_HOURS):
        return "wait"
    return "off"


def in_night_session(now_et: dt.datetime) -> bool:
    """Dec 7, 2026: the night session (9:00 PM to 4:00 AM ET) of a trading day is on: the night watch then takes a
    quote snapshot every half hour (pipeline/fetch_data.py mode night)."""
    d = now_et.date()
    trading = (lambda x: cal.is_trading_day(x)) if cal else (lambda x: x.weekday() < 5)
    mins = now_et.hour * 60 + now_et.minute
    if mins >= 21 * 60:
        return trading(d + dt.timedelta(days=1))
    if mins < 4 * 60:
        return trading(d)
    return False


if __name__ == "__main__":
    now = dt.datetime.now(ET)
    if sys.argv[1:] == ["closing"]:      # exit 0 = the last hour before the close, 1 = not
        on = closing(now)
        print(f"{now:%Y-%m-%d %H:%M} ET: closing window {'on' if on else 'off'}")
        sys.exit(0 if on else 1)
    if sys.argv[1:] == ["closing-sleep"]:   # prints the seconds to the next pass of the closing window; exit 1 outside it
        secs = closing_sleep(now)
        if secs is None:
            sys.exit(1)
        print(secs)
        sys.exit(0)
    if sys.argv[1:] == ["night"]:        # exit 0 = the night session is on (take a snapshot), 1 = it is not
        on = in_night_session(now)
        print(f"{now:%Y-%m-%d %H:%M} ET: night session {'on' if on else 'off'}")
        sys.exit(0 if on else 1)
    try:
        meta = json.loads((pathlib.Path("out") / "meta.json").read_text())
    except Exception:
        meta = None
    st = "on" if os.environ.get("KEEPER_FORCE") == "1" or final_missing(now, meta) else state(now)   # KEEPER_FORCE: the hand-over test only
    print(f"{now:%Y-%m-%d %H:%M} ET: refresh loop {st}")
    sys.exit({"on": 0, "off": 1, "wait": 2}[st])   # exit 0 = refresh, 2 = stay alive and sleep, 1 = stop
