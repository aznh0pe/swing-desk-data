# swing-desk-data

Public market-data feed for a private swing-trading desk. This repository holds only the price feed:

- `.github/workflows/market-data.yml`: refreshes the `data` branch through every US trading day (pre-market,
  every 10 minutes in the session, after the close), keeps a run alive overnight for the night session, and
  rebuilds the long price history early on Saturdays.
- `pipeline/`: the fetch scripts (`fetch_data.py`), the stock and ETF list builder (`universe.py`), the refresh loop
  and its schedule guard.
- `engine/calendar.py`: the exchange calendar (trading days, half days, session times), the one module the feed
  needs from the desk.

Branches:

- `data`: the live feed (daily bars, the price history in yearly parquet files, intraday and pre-market snapshots,
  session volumes, night-session snapshots, earnings dates, the stock list and `meta.json`). Each refresh replaces
  the branch with a single commit.
- `data-wide`: an earlier build of the wider stock list, kept for reference.

No trading rules, research, prompts, trades or account records live here.
