"""One-off probe (run by hand: Actions > ext-probe): what Nasdaq's quote service answers from a GitHub runner for the
extended-trading totals the feed reads once per trade date (fetch_data.mode_extvol), asked several ways. Prints only;
writes nothing to the data branch."""
import json
import sys
import time

import fetch_data as F


def show(name, fn):
    t0 = time.time()
    try:
        r = fn()
        body = (r.text or "")[:140].replace("\n", " ")
        rows = None
        try:
            rows = len(((((r.json() or {}).get("data") or {}).get("infoTable") or {}).get("rows")) or [])
        except Exception:  # noqa: BLE001
            pass
        print(f"{name:46s} status {r.status_code} in {time.time() - t0:.1f}s rows {rows} type {r.headers.get('content-type')} | {body}")
    except Exception as e:  # noqa: BLE001
        print(f"{name:46s} ERROR in {time.time() - t0:.1f}s {type(e).__name__}: {str(e)[:160]}")


def main():
    from curl_cffi import requests as creq
    import requests
    ua = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
          **F.NASDAQ_HEADERS}
    for sym in F.NIGHT_PROBE[:3] + F.NIGHT_PROBE[3:4]:
        cls = "etf" if sym in F.NASDAQ_ETFS else "stocks"
        ext = F.NASDAQ_EXT.format(sym=sym)
        show(f"{sym} info (the feed's way)", lambda: F.nasdaq_get(F.NASDAQ_INFO.format(sym=sym, cls=cls)))
        for mt in ("pre", "post"):
            p = {"assetclass": cls, "markettype": mt}
            show(f"{sym} ext {mt} (the feed's way)", lambda: F.nasdaq_get(ext, params=p))
            show(f"{sym} ext {mt} safari", lambda: creq.get(ext, params=p, headers=F.NASDAQ_HEADERS, impersonate="safari", timeout=20))
            show(f"{sym} ext {mt} chrome, no extra headers", lambda: creq.get(ext, params=p, impersonate="chrome", timeout=20))
            show(f"{sym} ext {mt} plain requests", lambda: requests.get(ext, params=p, headers=ua, timeout=20))
        s = creq.Session(impersonate="chrome")
        show(f"{sym} page first (session)", lambda: s.get(f"https://www.nasdaq.com/market-activity/{cls}/{sym.lower()}/pre-market", timeout=25))
        show(f"{sym} ext pre after the page (session)", lambda: s.get(ext, params={"assetclass": cls, "markettype": "pre"}, headers=F.NASDAQ_HEADERS, timeout=20))
    # sixty quick calls the feed's way: is it the rate that is refused?
    ok = bad = 0
    t0 = time.time()
    for i in range(30):
        sym = F.NIGHT_PROBE[i % len(F.NIGHT_PROBE)]
        r = F.extvol_one(sym, "etf" if sym in F.NASDAQ_ETFS else "stock")
        ok += r["ok"]
        bad += not r["ok"]
    print(json.dumps({"thirty_tickers_the_feeds_way": {"ok": ok, "failed": bad, "seconds": round(time.time() - t0, 1)}}))


if __name__ == "__main__":
    sys.exit(main())
