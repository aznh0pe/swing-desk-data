"""Dec 22, 2026: Nasdaq's website refused the nightly extended-hours volume request from Dec 17 on. The desk does not
work around a refusal: the reading comes from a source that gives the desk a key, or it is paused."""
import datetime as dt
import pathlib
import sys

import pandas as pd

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "pipeline"))
import fetch_data as F  # noqa: E402
import vendors as V  # noqa: E402

DAY = dt.date(2026, 12, 21)                     # a Monday: its night session opened Sunday 9 PM ET


class R:
    def __init__(self, status, js=None):
        self.status_code, self._js = status, js

    def json(self):
        return self._js


def _bar(et_h, et_m, v, day=DAY):
    t = dt.datetime(day.year, day.month, day.day, et_h, et_m, tzinfo=V.ET).astimezone(V.UTC)
    return {"t": t.strftime("%Y-%m-%dT%H:%M:%SZ"), "v": v, "o": 1, "h": 1, "l": 1, "c": 1}


def test_a_bar_belongs_to_the_session_it_starts_in_and_the_night_leads_into_its_day():
    sun = DAY - dt.timedelta(days=1)
    bars = [_bar(21, 0, 5, sun), _bar(3, 30, 7), _bar(4, 0, 100), _bar(9, 0, 200), _bar(9, 30, 1000), _bar(15, 30, 2000),
            _bar(16, 0, 300), _bar(19, 30, 40), _bar(20, 0, 9), {"t": "nonsense", "v": 1}]
    v = V.session_volumes(bars, DAY)
    assert (v["night"], v["pre"], v["regular"], v["post"]) == (12, 300, 3000, 340) and v["bars"]["post"] == 2
    assert V.session_volumes([_bar(10, 0, 50)], DAY)["pre"] is None            # no bar at all in a session: not a zero yet
    half = V.session_volumes([_bar(12, 30, 10), _bar(13, 0, 20), _bar(16, 30, 30), _bar(17, 0, 99)], DAY, close=dt.time(13, 0))
    assert (half["regular"], half["post"]) == (10, 50)                         # early close: after hours runs 1 PM to 5 PM
    ms = int(dt.datetime(2026, 12, 21, 4, 0, tzinfo=V.ET).timestamp() * 1000)   # Massive stamps bars in milliseconds
    assert V.session_volumes([{"t": ms, "v": 11}], DAY)["pre"] == 11
    assert V.vendor_symbol("brk-b") == "BRK.B"


def test_keys_come_from_the_environment_and_only_whole_pairs_count():
    assert V.alpaca_keys({}) is None and V.alpaca_keys({"ALPACA_KEY_ID": "k"}) is None and V.massive_key({"MASSIVE_API_KEY": " "}) is None
    assert V.alpaca_keys({"ALPACA_KEY_ID": " k ", "ALPACA_SECRET_KEY": "s"}) == ("k", "s") and V.massive_key({"MASSIVE_API_KEY": "m"}) == "m"


def test_alpaca_is_asked_in_batches_with_the_key_in_a_header_and_every_page_is_read():
    calls = []

    def get(url, params=None, headers=None, timeout=30):
        calls.append((url, dict(params), dict(headers)))
        if "page_token" not in params:
            return R(200, {"bars": {"AAA": [_bar(4, 0, 10)], "BRK.B": [_bar(9, 30, 5)]}, "next_page_token": "p2"})
        return R(200, {"bars": {"AAA": [_bar(16, 0, 20)]}, "next_page_token": None})
    w = V.session_windows(DAY)
    out = V.alpaca_bars(["AAA", "BRK-B"], w["night"][0], w["post"][1], ("key", "secret"), get=get)
    assert set(out) == {"AAA", "BRK-B"} and len(out["AAA"]) == 2                # the feed's own ticker spelling comes back
    url, params, head = calls[0]
    assert url == V.ALPACA_BARS and params["symbols"] == "AAA,BRK.B" and params["feed"] == "sip" and params["timeframe"] == "30Min"
    assert params["start"] == "2026-12-21T02:00:00Z" and params["end"] == "2026-12-22T01:00:00Z"   # Sunday 9 PM to Monday 8 PM ET
    assert head["APCA-API-KEY-ID"] == "key" and head["APCA-API-SECRET-KEY"] == "secret" and "key" not in url
    assert calls[1][1]["page_token"] == "p2" and len(calls) == 2
    why = {}
    assert V.alpaca_bars(["AAA"], w["night"][0], w["post"][1], ("k", "s"), get=lambda *a, **k: R(403), why=why) == {} and why == {"HTTP 403": 1}
    many = V.alpaca_bars([f"T{i:03d}" for i in range(250)], w["night"][0], w["post"][1], ("k", "s"),
                         get=lambda url, params=None, headers=None, timeout=30: R(200, {"bars": {}, "next_page_token": None}))
    assert many == {}


def test_massive_is_asked_one_ticker_at_a_time_at_the_free_plans_pace():
    seen, naps = [], []

    def get(url, params=None, headers=None, timeout=30):
        seen.append((url, headers))
        ms = lambda h, m, d=DAY: int(dt.datetime(d.year, d.month, d.day, h, m, tzinfo=V.ET).timestamp() * 1000)   # noqa: E731
        return R(200, {"results": [{"t": ms(21, 0, DAY - dt.timedelta(days=1)), "v": 50}, {"t": ms(10, 0), "v": 900}]})
    out, missed = V.massive_sessions(["SPY", "BRK-B", "QQQ"], DAY, "mkey", get=get, sleep=naps.append)
    assert missed == 0 and out["SPY"]["night"] == 50 and out["BRK-B"]["regular"] == 900 and naps == [V.MASSIVE_FREE_GAP_S] * 2
    assert "/ticker/BRK.B/range/30/minute/" in seen[1][0] and seen[0][1] == {"Authorization": "Bearer mkey"} and "mkey" not in seen[0][0]
    out, missed = V.massive_sessions(["A", "B", "C", "D", "E", "F", "G"], DAY, "k", get=lambda *a, **k: R(429), sleep=lambda s: None)
    assert out == {} and missed == 5                                            # nothing answers: it stops asking


def _items(n=10):
    return [{"ticker": f"T{i}", "type": "stock", "tier": "core"} for i in range(n)] + [{"ticker": "X1", "type": "stock", "tier": "ext"},
                                                                                        {"ticker": "^VIX", "type": "index", "tier": "core"}]


def test_without_a_key_nothing_is_asked_and_the_pass_says_the_reading_has_no_source(tmp_path):
    asked = []
    meta = {}
    now = dt.datetime(2026, 12, 21, 21, 0, tzinfo=V.ET)
    assert F.mode_extvol(tmp_path, _items(), meta, now, get=lambda *a, **k: asked.append(a), env={}) is False
    assert asked == [] and meta["extvol_last"]["stopped"] == "no source" and "no longer asked" in meta["extvol_last"]["note"]
    assert "extvol_for" not in meta and "extvol_tries" not in meta and not (tmp_path / "extvol").exists()
    first = dict(meta["extvol_last"])
    later = dt.datetime(2026, 12, 21, 23, 0, tzinfo=V.ET)                       # the next pass leaves the note as it is
    assert F.mode_extvol(tmp_path, _items(), meta, later, env={}) is False and meta["extvol_last"] == first
    assert F.extvol_has_source({}) is False and F.extvol_has_source({"MASSIVE_API_KEY": "m"}) is True
    src = (pathlib.Path(F.__file__).read_text() + pathlib.Path(V.__file__).read_text())
    assert "extended-trading" not in src and "impersonate" not in pathlib.Path(V.__file__).read_text()   # the refused request is gone


def test_with_the_alpaca_key_the_whole_list_gets_pre_and_after_hours_volume(tmp_path):
    def get(url, params=None, headers=None, timeout=30):
        syms = params["symbols"].split(",")
        return R(200, {"bars": {s: [_bar(4, 30, 100), _bar(10, 0, 5000), _bar(16, 0, 700)] for s in syms if s != "T9"} | {"T8": [_bar(10, 0, 9)]},
                       "next_page_token": None})
    meta, env = {}, {"ALPACA_KEY_ID": "k", "ALPACA_SECRET_KEY": "s"}
    early = dt.datetime(2026, 12, 21, 20, 10, tzinfo=V.ET)                      # after hours ended 10 minutes ago: too soon
    assert F.mode_extvol(tmp_path, _items(), meta, early, get=get, env=env) is False and "extvol_tries" not in meta
    now = dt.datetime(2026, 12, 21, 20, 40, tzinfo=V.ET)
    assert F.mode_extvol(tmp_path, _items(), meta, now, get=get, env=env) is True
    last = meta["extvol_last"]
    assert last["sources"] == ["alpaca"] and last["asked"] == 10 and last["answered"] == 9 and meta["extvol_for"] == "2026-12-21"
    df = pd.read_csv(tmp_path / "extvol" / "extvol_2026-12.csv", dtype={c: "Int64" for c in F.EXTVOL_COLS[2:]}).set_index("ticker")
    assert list(pd.read_csv(tmp_path / "extvol" / "extvol_2026-12.csv").columns) == F.EXTVOL_COLS
    assert (df.loc["T0", "pre_volume"], df.loc["T0", "post_volume"]) == (100, 700)
    assert (df.loc["T8", "pre_volume"], df.loc["T8", "post_volume"]) == (0, 0)   # traded in regular hours, nothing outside: zero
    assert df["night_volume"].isna().all() and "T9" not in df.index and "X1" not in df.index   # this tape showed no night bars
    assert F.mode_extvol(tmp_path, _items(), meta, now, get=get, env=env) is False            # once per trade date


def test_the_night_session_comes_from_massive_for_a_short_list_when_the_tape_has_none(tmp_path):
    sun = DAY - dt.timedelta(days=1)

    def get(url, params=None, headers=None, timeout=30):
        if url == V.ALPACA_BARS:
            return R(200, {"bars": {s: [_bar(4, 30, 100), _bar(10, 0, 5000)] for s in params["symbols"].split(",")}, "next_page_token": None})
        ms = lambda h, m, d=DAY: int(dt.datetime(d.year, d.month, d.day, h, m, tzinfo=V.ET).timestamp() * 1000)   # noqa: E731
        tk = url.split("/ticker/")[1].split("/")[0]
        return R(200, {"results": ([{"t": ms(22, 0, sun), "v": 77}] if tk == "T0" else []) + [{"t": ms(10, 0), "v": 5000}]})
    meta, env = {}, {"ALPACA_KEY_ID": "k", "ALPACA_SECRET_KEY": "s", "MASSIVE_API_KEY": "m"}
    now = dt.datetime(2026, 12, 21, 21, 0, tzinfo=V.ET)
    assert F.mode_extvol(tmp_path, _items(40), meta, now, get=get, env=env, sleep=lambda s: None) is True
    assert meta["extvol_last"]["sources"] == ["alpaca", "massive"] and meta["extvol_last"]["with_night"] == F.EXTVOL_NIGHT_LIST
    df = pd.read_csv(tmp_path / "extvol" / "extvol_2026-12.csv", dtype={c: "Int64" for c in F.EXTVOL_COLS[2:]}).set_index("ticker")
    assert df.loc["T0", "night_volume"] == 77 and df.loc["T1", "night_volume"] == 0 and pd.isna(df.loc["T39", "night_volume"])
    assert df.loc["T39", "pre_volume"] == 100                                    # the rest of the list keeps its tape reading
    old = pd.DataFrame({"date": ["2026-12-16"], "ticker": ["T0"], "pre_volume": [1], "post_volume": [2]})   # a file from before
    merged = F.merge_extvol(old, pd.DataFrame([{"date": "2026-12-21", "ticker": "T0", "pre_volume": 3, "post_volume": 4, "night_volume": 5}]), DAY)
    assert list(merged.columns) == F.EXTVOL_COLS and len(merged) == 2 and pd.isna(merged.iloc[0]["night_volume"])
