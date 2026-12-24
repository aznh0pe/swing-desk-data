#!/usr/bin/env bash
# Fetch market data and publish the `data` branch: one pass, or (an `auto` run on a trading day between 6:30 AM
# and 40 minutes after the close, ET) a pass every 10 minutes until then; between windows it stays alive asleep when
# the next one is near (night watch). See pipeline/keeper_window.py for why.
# Env: MODE (auto | daily | ...), PUSH_URL (authenticated repo URL), GH_TOKEN (for the hand-over), REPO,
# DATA_BRANCH (default data), UNIVERSE (core | wide; default set in pipeline/universe.py). A hand-over test sets
# LOOP_LIMIT_MIN=1 and KEEPER_FORCE=1 (workflow input test_handover): one pass, then the hand-over, on any day.
set -u
MODE="${MODE:-auto}"
BRANCH="${DATA_BRANCH:-data}"   # the live feed; a trial universe is built on another branch first
START=$(date +%s)
LIMIT=$(( ${LOOP_LIMIT_MIN:-330} * 60 ))   # hand over to a new run well before GitHub's 6-hour job limit (LOOP_LIMIT_MIN: tests)
FAILS=0
NIGHT_SLOT=""   # the half hour of the last night snapshot (Dec 7, 2026)
START_SHA=$(git rev-parse HEAD 2>/dev/null || echo "")   # the code this run is on (Dec 23, 2026: see code_moved)

# Dec 23, 2026: a fix pushed at 6:30 PM waited until the running night watch handed over at its 5.5-hour limit,
# because a run keeps the code it started with. The loop now looks at main every turn and hands over to a new run
# as soon as main has moved, except in the last minutes before the close, when every pass counts.
code_moved() {
  [ -n "$START_SHA" ] || return 1
  git fetch -q --depth 1 origin main 2>/dev/null || return 1
  local head
  head=$(git rev-parse FETCH_HEAD 2>/dev/null) || return 1
  [ "$head" != "$START_SHA" ]
}

pass() {
  for attempt in 1 2 3; do
    python pipeline/fetch_data.py --mode "$MODE" --out out && return 0
    echo "fetch attempt $attempt failed, retrying in 30s"; sleep 30
  done
  return 1
}

publish() {
  # One commit with no parent, as before, but built in the checkout's own repository on top of what it already
  # knows the branch holds, so a push sends only the files that changed (the price snapshot, not 100+ MB of
  # history every 10 minutes).
  (
    set -e
    root="$PWD"
    export GIT_INDEX_FILE="$root/.git/data-index"
    rm -f "$GIT_INDEX_FILE"
    git --git-dir="$root/.git" --work-tree="$root/out" -C "$root/out" add -A .
    tree=$(git --git-dir="$root/.git" write-tree)
    commit=$(git --git-dir="$root/.git" -c user.name="swing-desk-bot" \
      -c user.email="41898282+github-actions[bot]@users.noreply.github.com" \
      commit-tree "$tree" -m "market data $(date -u +%Y-%m-%dT%H:%MZ)")
    for attempt in 1 2 3; do
      if git --git-dir="$root/.git" push -q -f "$PUSH_URL" "$commit:refs/heads/$BRANCH"; then
        git --git-dir="$root/.git" update-ref "refs/remotes/origin/$BRANCH" "$commit"
        exit 0
      fi
      sleep 10
    done
    exit 1
  )
}

one() {
  if pass && publish; then FAILS=0; echo "published $(date -u +%H:%MZ)"; else FAILS=$((FAILS + 1)); echo "::warning::pass failed ($FAILS in a row)"; fi
}

one
[ "$MODE" = "auto" ] || exit $(( FAILS > 0 ))
while :; do
  python pipeline/keeper_window.py; KEEP=$?
  [ "$KEEP" -eq 0 ] || [ "$KEEP" -eq 2 ] || break     # 0 = refresh window, 2 = night watch (asleep), anything else = stop
  if [ $(( $(date +%s) - START )) -ge "$LIMIT" ]; then
    # GitHub's scheduled runs are too sparse to rely on: start the next run ourselves (a workflow_dispatch made
    # with the run's own token does start a new run). It waits in the concurrency group until this one ends.
    gh workflow run market-data.yml --repo "$REPO" --ref main -f mode=auto -f branch="$BRANCH" -f universe="${UNIVERSE:-}" && echo "handed over to a new run" \
      || echo "::warning::hand-over failed; the next scheduled run carries on"
    exit 0
  fi
  if ! python pipeline/keeper_window.py closing >/dev/null 2>&1 && code_moved; then
    if gh workflow run market-data.yml --repo "$REPO" --ref main -f mode=auto -f branch="$BRANCH" -f universe="${UNIVERSE:-}"; then
      echo "main has moved: handed over to a new run on the new code"
      exit 0
    fi
    echo "::warning::main has moved but the hand-over failed; this run carries on with its own code"
  fi
  if [ "$KEEP" -eq 2 ]; then
    # Night watch (Dec 3, 2026): between windows the run stays alive and fetches nothing, so the pre-market
    # refresh starts on time whatever GitHub's schedule does that morning.
    # Dec 7, 2026: during the night session (9 PM to 4 AM ET) it takes one quote snapshot each half hour and
    # publishes it: Yahoo's bars carry no night trades (pipeline/fetch_data.py mode night).
    if python pipeline/keeper_window.py night; then
      slot=$(( $(date +%s) / 1800 ))
      if [ "$slot" != "$NIGHT_SLOT" ]; then
        NIGHT_SLOT="$slot"
        if python pipeline/fetch_data.py --mode night --out out && publish; then
          echo "night snapshot published $(date -u +%H:%MZ)"
        else
          echo "::warning::night snapshot failed"
        fi
      fi
    fi
    sleep 300
    continue
  fi
  if secs=$(python pipeline/keeper_window.py closing-sleep 2>/dev/null) && [ -n "$secs" ]; then
    sleep "$secs"                                        # the last hour before the close: passes timed for the two scans
  else
    now=$(date +%s); sleep $(( 600 - now % 600 + 60 ))   # one minute past every 10-minute mark
  fi
  one
done
exit $(( FAILS > 2 ))
