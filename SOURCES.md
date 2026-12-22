# Where this feed's data comes from

Rule (Dec 22, 2026): a reading comes from a source that allows it, or it is paused. A request a site refuses is not
re-sent in another form.

| Reading | Source today | Standing | Plan |
|---|---|---|---|
| Daily and intraday prices, history | Yahoo Finance through the `yfinance` library | Unofficial; the library says personal use only | Stays for now. A licensed real-time feed would replace it (owner's decision). |
| Earnings dates | Yahoo's calendar through `yfinance` | Unofficial | Nasdaq's website calendar was removed Dec 22 (it had stopped answering). No time of day until a better source. |
| Pre-market, after-hours and night volume | None (retired Dec 22, 2026) | Retired | Not needed: nothing trades on it and four sessions (Dec 11-16) settled its question (92-94% of a typical ticker's shares trade in regular hours). Nasdaq's website request was removed (refused since Dec 17). A keyed reader (`pipeline/vendors.py`) exists and is switched off; it runs only if the secrets `ALPACA_KEY_ID` + `ALPACA_SECRET_KEY` or `MASSIVE_API_KEY` are ever added. |
| Night-session quotes (half-hourly) | Nasdaq's website quote service, browser-like request | Unofficial | Stays while the 23/5 timing test runs. A keyed source (night-session bars, readable back to Dec 6, 2026) is the replacement if the owner wants one. |
| Wider stock list (size, volume, sector) | Nasdaq's website screener, browser-like request | Unofficial | To be replaced by Nasdaq Trader's public symbol directory files for the names, market-wide bars from a keyed source for price and volume, and SEC EDGAR data for shares outstanding and industry. Built and tested before the switch. |
| S&P 500 membership | A public dataset on GitHub | Public | No change. |

Keys are repository secrets. They are read from the environment, sent only to their own service in a request header,
and never written to logs or to the `data` branch.
