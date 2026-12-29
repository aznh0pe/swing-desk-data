"""The market-data refresh loop runs on trading days from 6:30 AM ET until 40 minutes after the close.

Nov 13, 2026: GitHub ran the scheduled data refresh about once an hour, so the 12:25 PM PT pre-close scan found
55-minute-old prices. The workflow now keeps itself running through the market day (pipeline/refresh_loop.sh).
"""
import datetime as dt
import importlib.util
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("keeper_window", ROOT / "pipeline" / "keeper_window.py")
kw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kw)
ET = kw.ET


def at(s):
    return dt.datetime.fromisoformat(s).replace(tzinfo=ET)


def test_covers_the_pre_market_check_the_session_and_the_final_bars():
    assert not kw.keep_running(at("2026-11-13T06:29"))
    assert kw.keep_running(at("2026-11-13T06:30"))       # 3:30 AM PT
    assert kw.keep_running(at("2026-11-13T08:17"))       # the 5:17 AM PT pre-market check
    assert kw.keep_running(at("2026-11-13T15:25"))       # the 12:25 PM PT pre-close scan
    assert kw.keep_running(at("2026-11-13T16:39"))       # the final daily bars land 10-20 minutes after the close
    assert not kw.keep_running(at("2026-11-13T16:40"))


def test_off_on_closed_days_and_shorter_on_half_days():
    assert not kw.keep_running(at("2026-11-14T10:00"))   # Saturday
    assert not kw.keep_running(at("2026-11-26T10:00"))   # Thanksgiving
    assert kw.keep_running(at("2026-11-27T13:39")) and not kw.keep_running(at("2026-11-27T13:40"))  # 1 PM ET close


def test_loop_script_is_valid_and_the_workflow_runs_it():
    subprocess.run(["bash", "-n", str(ROOT / "pipeline" / "refresh_loop.sh")], check=True)
    wf = (ROOT / ".github" / "workflows" / "market-data.yml").read_text()
    assert "bash pipeline/refresh_loop.sh" in wf and "actions: write" in wf and "timeout-minutes: 350" in wf


def test_the_passes_before_the_close_are_timed_for_the_two_scans():
    """Dec 23, 2026: the late pre-close check read prices 17 minutes old and the pre-close scan had its prices 47
    seconds before it started. Dec 24: asking the source twice as often is not the answer; the passes are moved."""
    import datetime as dt
    import pathlib
    at_ = lambda d, h, m, s=0: dt.datetime.combine(d, dt.time(h, m, s), kw.ET)
    full, half, sat = dt.date(2026, 12, 23), dt.date(2026, 12, 24), dt.date(2026, 12, 26)
    assert not kw.closing(at_(full, 14, 59)) and kw.closing(at_(full, 15, 0)) and kw.closing(at_(full, 15, 59)) and not kw.closing(at_(full, 16, 0))
    assert not kw.closing(at_(half, 11, 59)) and kw.closing(at_(half, 12, 0)) and not kw.closing(at_(half, 13, 0)) and not kw.closing(at_(half, 15, 30))
    assert not kw.closing(at_(sat, 15, 30)) and kw.closing_sleep(at_(sat, 15, 30)) is None and kw.closing_sleep(at_(full, 14, 30)) is None
    # a full day: after the 3:01 pass of the 10-minute rhythm, passes start at 3:17, 3:28, 3:39 and 3:53 PM ET
    assert kw.closing_marks(full) == (43, 32, 21, 7) and kw.closing_marks(half) == (48, 38, 29, 21, 9)
    assert kw.closing_sleep(at_(full, 15, 6, 30)) == 630           # the 3:01 pass just ended: the next starts at 3:17
    assert kw.closing_sleep(at_(full, 15, 12, 30)) == 270          # ... then 3:17
    assert kw.closing_sleep(at_(full, 15, 48, 40)) == 260          # the 3:39 pass ended: 3:53
    assert kw.closing_sleep(at_(full, 15, 58, 30)) == 150          # past the last one: a minute after the close
    assert kw.closing_sleep(at_(full, 15, 16, 58)) == 660 + 2      # two seconds before a mark is too late for it
    # a half day: 12:01, then 12:12, 12:22, 12:31, 12:39 and 12:51 PM ET
    assert kw.closing_sleep(at_(half, 12, 7, 0)) == 300 and kw.closing_sleep(at_(half, 12, 36, 40)) == 140
    # what the two scans read. Measured Dec 7 to 24, 2026 (27 runs): a full day's pre-close scan starts 32.8 to 33.7
    # minutes before the close and its late check about 14 since Dec 29 (moved to 12:43 PM PT); a half day's 38.3 and 11.3. A pass is published up to
    # 3 minutes after it starts (1.5 measured on Dec 29, 3.5 to 5.7 before the pass was shortened). Each scan may start a minute early or a minute and a half late.
    for day, close_h, kind in ((full, 16, "full"), (half, 13, "half")):
        close = at_(day, close_h, 0)
        starts = [close - dt.timedelta(minutes=m) for m in kw.closing_marks(day)]
        assert all((a - b).total_seconds() >= 7 * 60 for a, b in zip(starts[1:], starts))      # no pass runs into the next
        for typical in kw.SCAN_STARTS[kind]:
            for shift in (1.0, 0.0, -1.5):
                scan = close - dt.timedelta(minutes=typical + shift)
                read = max(s for s in starts if s + dt.timedelta(minutes=3) <= scan)   # the newest pass surely published
                age = (scan - read).total_seconds() / 60
                margin = (scan - (read + dt.timedelta(minutes=3))).total_seconds() / 60
                assert age <= 11.6 and margin >= 2.4, (day, typical, shift, age, margin)
                if shift == 0.0:
                    assert age <= 10.1, (day, typical, age)
    loop = (pathlib.Path(__file__).resolve().parent.parent / "pipeline" / "refresh_loop.sh").read_text()
    assert "keeper_window.py closing-sleep" in loop and 'sleep "$secs"' in loop and "sleep 5 " not in loop
    # the loop hands over when main has moved, never in the closing window, and carries on when the hand-over fails
    assert "code_moved()" in loop and "! python pipeline/keeper_window.py closing >/dev/null 2>&1 && code_moved" in loop
    assert loop.index("main has moved: handed over") < loop.index("this run carries on with its own code")
