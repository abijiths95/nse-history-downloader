#!/usr/bin/env bash
# Start download_history.py detached in the background (no venv, survives SSH disconnect).
# Usage:
#   bash run_bg.sh --env-file ~/intradaystocks/.env --priority-file ~/intradaystocks/watchlist.txt --intervals 15m,5m,1m
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="${DIR}/data"
LOG_FILE="${DATA_DIR}/downloader.log"
PID_FILE="${DATA_DIR}/downloader.pid"

# Honor custom --out <dir> if passed so log/pid live beside checkpoint.sqlite.
PREV=""
for ARG in "$@"; do
  if [[ "$PREV" == "--out" ]]; then
    DATA_DIR="$ARG"
    LOG_FILE="${DATA_DIR}/downloader.log"
    PID_FILE="${DATA_DIR}/downloader.pid"
  fi
  PREV="$ARG"
done

mkdir -p "$DATA_DIR"
chmod 700 "$DATA_DIR" 2>/dev/null || true

if [[ -f "$PID_FILE" ]]; then
  OLD_PID="$(cat "$PID_FILE" 2>/dev/null || true)"
  if [[ -n "$OLD_PID" ]] && kill -0 "$OLD_PID" 2>/dev/null; then
    echo "Downloader is already running (PID ${OLD_PID}). Tail logs with: tail -f ${LOG_FILE}"
    exit 1
  fi
fi

touch "$LOG_FILE"
chmod 600 "$LOG_FILE"

nohup python3 -u "${DIR}/download_history.py" "$@" >> "$LOG_FILE" 2>&1 < /dev/null &
NEW_PID=$!
echo "$NEW_PID" > "$PID_FILE"
chmod 600 "$PID_FILE"

echo "Started in background (PID ${NEW_PID}). Safe to close SSH."
echo "  Logs:   tail -f ${LOG_FILE}"
echo "  Status: ps -p ${NEW_PID} -o pid,etime,cmd"
echo "  Stop:   kill ${NEW_PID}   (clean checkpoint save, resume anytime)"
