#!/bin/bash
#
# Hourly rides.json sync, run from a dedicated clone.
#
# Cron AND manual runs both go through this script, so a manual run gets the
# same start-of-run reset as cron. Without that, a manual run silently skips
# whenever the clone is behind origin/main.
#
# Order matters:
#   1. Load the token BEFORE fetching. Once the repo is private, `git fetch`
#      itself needs it.
#   2. Reset to origin/main while the tree is still clean — before rides.json
#      is rebuilt. Resetting mid-run is what used to revert other people's work.
#
# The clone path is hardcoded on purpose: `git reset --hard` must never be able
# to run in a folder someone edits.
#
# This script is tracked in the repo it resets, so the reset can rewrite the
# file while bash is still reading it. Everything therefore lives in main(),
# which bash parses in full before running a line of it, and the trailing
# `exit` stops bash re-reading the tail from a changed file.
#
# Cron:
#   0 5-22 * * * /bin/bash $HOME/ridetrackerfl-sync/scripts/run_sync.sh --org-cache-hours 12 >> $HOME/ridetrackerfl-sync/logs/sync.log 2>&1

SYNC_CLONE="$HOME/ridetrackerfl-sync"
SYNC_PYTHON="/opt/homebrew/bin/python3.12"

main() {
  cd "$SYNC_CLONE" || {
    echo "[sync] No sync clone at $SYNC_CLONE — not running."
    return 1
  }

  if [ ! -r config/secrets.env ]; then
    echo "[sync] config/secrets.env missing or unreadable in $SYNC_CLONE — not running."
    return 1
  fi
  set -a
  . config/secrets.env
  rc=$?
  set +a
  if [ "$rc" -ne 0 ]; then
    echo "[sync] Could not load config/secrets.env — not running."
    return 1
  fi

  if ! { git fetch -q origin main && git reset -q --hard origin/main; }; then
    echo "[sync] $(date '+%Y-%m-%d %H:%M') Could not update from GitHub, skipping this run."
    return 1
  fi

  exec "$SYNC_PYTHON" -m pipeline.sync_to_site "$@"
}

main "$@"; exit
