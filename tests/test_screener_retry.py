"""Dec 20, 2026: the stock screener is tried up to three times, each allowed longer, before the fallback."""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from pipeline import universe as U  # noqa: E402


def test_the_screener_is_retried_with_longer_timeouts():
    calls, naps = [], []

    def fetch(url, timeout, headers=None):
        calls.append(timeout)
        if len(calls) < 3:
            raise TimeoutError("The read operation timed out")
        return "ok"

    assert U._fetch_retry("u", fetch=fetch, sleep=naps.append) == "ok"
    assert calls == [60, 120, 180] and naps == [20, 20]


def test_the_last_error_is_raised_when_every_try_fails():
    def fetch(url, timeout, headers=None):
        raise TimeoutError("x")

    with pytest.raises(TimeoutError):
        U._fetch_retry("u", fetch=fetch, sleep=lambda s: None)
