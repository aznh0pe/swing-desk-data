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


def test_the_last_minutes_before_the_close_refresh_back_to_back():
    """Dec 23, 2026: the late pre-close check read prices 17 minutes old, and a fix to the feed waited 5 hours for the
    running night watch to hand over."""
    import datetime as dt
    import pathlib
    at_ = lambda d, h, m: dt.datetime.combine(d, dt.time(h, m), kw.ET)
    full, half, sat = dt.date(2026, 12, 23), dt.date(2026, 12, 24), dt.date(2026, 12, 26)
    assert not kw.closing(at_(full, 15, 9)) and kw.closing(at_(full, 15, 10)) and kw.closing(at_(full, 15, 59)) and not kw.closing(at_(full, 16, 0))
    assert not kw.closing(at_(half, 12, 9)) and kw.closing(at_(half, 12, 10)) and not kw.closing(at_(half, 13, 0)) and not kw.closing(at_(half, 15, 30))
    assert not kw.closing(at_(sat, 15, 30))
    loop = (pathlib.Path(__file__).resolve().parent.parent / "pipeline" / "refresh_loop.sh").read_text()
    assert "keeper_window.py closing" in loop and "sleep 5" in loop
    # the loop hands over when main has moved, never in the closing window, and carries on when the hand-over fails
    assert "code_moved()" in loop and "! python pipeline/keeper_window.py closing >/dev/null 2>&1 && code_moved" in loop
    assert loop.index("main has moved: handed over") < loop.index("this run carries on with its own code")
