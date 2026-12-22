# Where this feed's data comes from

Rule (Dec 22, 2026): a reading comes from a source that allows it, or it is paused. A request a site refuses is not
re-sent in another form.

| Reading | Source today | Standing | Plan |
|---|---|---|---|
| Daily and intraday prices, history | Yahoo Finance through the `yfinance` library | Unofficial; the library says personal use only | Stays for now. A licensed real-time feed would replace it (owner's decision). |
| Earnings dates | Yahoo's calendar through `yfinance` | Unofficial | Nasdaq's website calendar was removed Dec 22 (it had stopped answering). No time of day until a better source. |
| Pre-market, after-hours and night volume | `pipeline/vendors.py`: Alpaca (key) for the original list, Massive (key) for the night session | Keyed, documented plans | Runs when the repository has the secrets `ALPACA_KEY_ID` + `ALPACA_SECRET_KEY` and/or `MASSIVE_API_KEY`. Without them the reading is paused and nothing is asked. Nasdaq's website request was removed Dec 22 (refused since Dec 17). |
| Night-session quotes (half-hourly) | Nasdaq's website quote service, browser-like request | Unofficial | To be replaced by keyed night-session bars (Massive, or Alpaca if its tape carries the night), which also have real volume and can be read back to Dec 6, 2026. |
| Wider stock list (size, volume, sector) | Nasdaq's website screener, browser-like request | Unofficial | To be replaced by Nasdaq Trader's public symbol directory files for the names, market-wide bars from a keyed source for price and volume, and SEC EDGAR data for shares outstanding and industry. Built and tested before the switch. |
| S&P 500 membership | A public dataset on GitHub | Public | No change. |

Keys are repository secrets. They are read from the environment, sent only to their own service in a request header,
and never written to logs or to the `data` branch.
