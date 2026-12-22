"""Market-data sources that give the desk a key and say what a key may read (Dec 22, 2026).

Nasdaq's website refused the feed's nightly extended-hours volume request from Dec 17 on. The desk does not work
around a refusal: a reading comes from a source that allows it, or it is paused. Two sources have free plans that
allow what the 23/5 study needs, each with a key the owner creates and stores as a repository secret:

  Alpaca (ALPACA_KEY_ID, ALPACA_SECRET_KEY): bars from every US exchange (the consolidated tape) for any time at
  least 15 minutes old, back to 2016, 200 calls a minute on the free plan. Pre-market and after-hours volume for
  the whole original list takes about a dozen calls.

  Massive, formerly Polygon (MASSIVE_API_KEY): bars for every session, the night session (9 PM to 4 AM ET, since
  Dec 6, 2026) included, on every plan; the free plan has end-of-day data, 2 years back, 5 calls a minute, so it
  is asked for a short list only.

Without a key nothing here is asked and the caller records that the reading has no source. Keys never leave the
environment: they are sent only to their own service, in a header, and are never logged or written to the data
branch."""
from __future__ import annotations

import datetime as dt
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

ET, UTC = ZoneInfo("America/New_York"), dt.timezone.utc
ALPACA_BARS = "https://data.alpaca.markets/v2/stocks/bars"
MASSIVE_AGGS = "https://api.massive.com/v2/aggs/ticker/{sym}/range/{mult}/{span}/{start}/{end}"
ALPACA_BATCH = 100            # symbols a call
ALPACA_MAX_PAGES = 60         # 10,000 bars a page: a day of half-hours for the original list is two or three pages
ALPACA_DELAY_MIN = 16         # the free plan answers for times at least 15 minutes old
MASSIVE_FREE_GAP_S = 12.5     # 5 calls a minute on the free plan
SESSIONS = ("night", "pre", "regular", "post")


def alpaca_keys(env=None) -> tuple[str, str] | None:
    env = os.environ if env is None else env
    k, s = (env.get("ALPACA_KEY_ID") or "").strip(), (env.get("ALPACA_SECRET_KEY") or "").strip()
    return (k, s) if k and s else None


def massive_key(env=None) -> str | None:
    env = os.environ if env is None else env
    return (env.get("MASSIVE_API_KEY") or "").strip() or None


def vendor_symbol(ticker: str) -> str:
    """The feed writes a share class with a dash (BRK-B); both services write it with a dot."""
    return str(ticker).replace("-", ".").upper()


class _Reply:
    def __init__(self, status_code: int, body: bytes = b""):
        self.status_code, self._body = status_code, body

    def json(self):
        return json.loads(self._body.decode("utf-8") or "null")


def _get(url, params=None, headers=None, timeout=30):
    """A plain HTTPS GET with the standard library: the desk's own name as the user agent, the key in a header."""
    if params:
        url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "swing-desk-feed/1.0", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return _Reply(r.status, r.read())
    except urllib.error.HTTPError as e:
        return _Reply(e.code)


def _z(t: dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _when(x) -> dt.datetime | None:
    """A bar's start as an aware UTC time, from Alpaca's text or Massive's milliseconds."""
    try:
        if isinstance(x, (int, float)):
            return dt.datetime.fromtimestamp(float(x) / 1000.0, UTC)
        return dt.datetime.fromisoformat(str(x).replace("Z", "+00:00")).astimezone(UTC)
    except Exception:  # noqa: BLE001
        return None


def session_windows(trade_date: dt.date, close: dt.time = dt.time(16, 0)) -> dict:
    """Each session of a trade date as [start, end) in ET. The night session belongs to the day it leads into: it
    opens at 9 PM the evening before. After hours runs four hours from the close (1 PM on an early-close day)."""
    d = trade_date
    at = lambda day, h, m=0: dt.datetime(day.year, day.month, day.day, h, m, tzinfo=ET)   # noqa: E731
    c = at(d, close.hour, close.minute)
    return {"night": (at(d - dt.timedelta(days=1), 21), at(d, 4)), "pre": (at(d, 4), at(d, 9, 30)),
            "regular": (at(d, 9, 30), c), "post": (c, c + dt.timedelta(hours=4))}


def session_volumes(bars: list[dict], trade_date: dt.date, close: dt.time = dt.time(16, 0)) -> dict:
    """{"night", "pre", "regular", "post"}: shares in each session (None for a session with no bar at all) from bars
    [{"t": start, "v": volume}], and "bars": how many bars each session had."""
    win = session_windows(trade_date, close)
    vol, n = {k: 0 for k in SESSIONS}, {k: 0 for k in SESSIONS}
    for b in bars or []:
        t = _when(b.get("t"))
        if t is None:
            continue
        for k, (a, z) in win.items():
            if a <= t < z:
                vol[k] += int(round(float(b.get("v") or 0)))
                n[k] += 1
                break
    return {**{k: (vol[k] if n[k] else None) for k in SESSIONS}, "bars": n}


def alpaca_bars(symbols: list[str], start: dt.datetime, end: dt.datetime, keys: tuple[str, str], timeframe: str = "30Min",
                get=None, why: dict | None = None) -> dict[str, list[dict]]:
    """Bars by feed ticker from Alpaca's consolidated tape between two times. A batch that is not answered is left
    out and counted in `why` by what the service said (never retried another way)."""
    get, out = get or _get, {}
    head = {"APCA-API-KEY-ID": keys[0], "APCA-API-SECRET-KEY": keys[1], "Accept": "application/json"}
    back = {vendor_symbol(t): t for t in symbols}
    syms = sorted(back)
    for i in range(0, len(syms), ALPACA_BATCH):
        token, pages = None, 0
        while pages < ALPACA_MAX_PAGES:
            pages += 1
            p = {"symbols": ",".join(syms[i:i + ALPACA_BATCH]), "timeframe": timeframe, "start": _z(start), "end": _z(end),
                 "limit": 10000, "adjustment": "raw", "feed": "sip", "sort": "asc"}
            if token:
                p["page_token"] = token
            try:
                r = get(ALPACA_BARS, params=p, headers=head)
                if r.status_code != 200:
                    raise RuntimeError(f"HTTP {r.status_code}")
                js = r.json() or {}
            except Exception as e:  # noqa: BLE001
                if why is not None:
                    k = str(e)[:40] if isinstance(e, RuntimeError) else type(e).__name__
                    why[k] = why.get(k, 0) + 1
                break
            for s, rows in (js.get("bars") or {}).items():
                out.setdefault(back.get(s, s), []).extend({"t": b.get("t"), "v": b.get("v")} for b in rows or [])
            token = js.get("next_page_token")
            if not token:
                break
    return out


def massive_bars(ticker: str, start: dt.datetime, end: dt.datetime, key: str, mult: int = 30, span: str = "minute",
                 get=None) -> list[dict] | None:
    """One ticker's bars from Massive between two times (every session), or None when the call was not answered."""
    get = get or _get
    url = MASSIVE_AGGS.format(sym=vendor_symbol(ticker), mult=mult, span=span,
                              start=int(start.astimezone(UTC).timestamp() * 1000), end=int(end.astimezone(UTC).timestamp() * 1000) - 1)
    try:
        r = get(url, params={"adjusted": "false", "sort": "asc", "limit": 50000}, headers={"Authorization": f"Bearer {key}"})
        if r.status_code != 200:
            return None
        return [{"t": b.get("t"), "v": b.get("v")} for b in ((r.json() or {}).get("results") or [])]
    except Exception:  # noqa: BLE001
        return None


def massive_sessions(tickers: list[str], trade_date: dt.date, key: str, close: dt.time = dt.time(16, 0), get=None,
                     gap_s: float = MASSIVE_FREE_GAP_S, budget_s: float = 420, sleep=None, clock=None) -> tuple[dict, int]:
    """({ticker: session_volumes}, calls not answered) for as many of `tickers`, in order, as fit the time budget at
    the free plan's pace."""
    sleep, clock = sleep or time.sleep, clock or time.time
    win = session_windows(trade_date, close)
    t0, out, missed = clock(), {}, 0
    for i, tk in enumerate(tickers):
        if clock() - t0 > budget_s:
            break
        if i:
            sleep(gap_s)
        bars = massive_bars(tk, win["night"][0], win["post"][1], key, get=get)
        if bars is None:
            missed += 1
            if missed >= 5 and not out:      # nothing answers: stop asking
                break
            continue
        out[tk] = session_volumes(bars, trade_date, close)
    return out, missed
