#!/bin/bash
# Wipe $BASE runtime data (run.db, urls.db, warcs/*, logs/*) and start
# loop.sh from scratch with the current code.
#
# DESTRUCTIVE: run only when a clean re-grab is wanted.  Refuses to run unless
# the caller passes --yes-i-want-to-delete (it asks for confirmation twice
# otherwise).  Stops any running loop/qwarc/watcher first.
#
#   reset_and_start.sh --yes-i-want-to-delete
set -u
BASE=${BASE:-/srv/cqmmgo}
PORT=${PORT:-/opt/cqmmgo-port}

if [ "${1:-}" != "--yes-i-want-to-delete" ]; then
  echo "This deletes $BASE/{run.db,urls.db,warcs/*,logs/*}."
  echo "Re-run with --yes-i-want-to-delete to confirm."
  exit 1
fi

# stop everything first (loop.sh looks for $BASE/STOP)
touch "$BASE/STOP"
pids=$(ps -eo pid,args | grep -E "bash $BASE/loop\.sh|qwarc --log $BASE/logs|watcher_upload\.py.*--out-dir $BASE/warcs" | grep -v grep | awk '{print $1}')
[ -n "$pids" ] && kill $pids 2>/dev/null
sleep 2
pids=$(ps -eo pid,args | grep -E "bash $BASE/loop\.sh|qwarc --log $BASE/logs|watcher_upload\.py.*--out-dir $BASE/warcs" | grep -v grep | awk '{print $1}')
[ -n "$pids" ] && kill -9 $pids 2>/dev/null

rm -rf "$BASE/run.db" "$BASE/urls.db" "$BASE/warcs"/* "$BASE/logs"/* "$BASE/STOP"
mkdir -p "$BASE/warcs" "$BASE/logs"

cd "$BASE"
nohup bash "$BASE/loop.sh" > "$BASE/logs/loop.out" 2>&1 &
echo $! > "$BASE/logs/loop.pid"
sleep 3
echo "clean start: loop pid=$(cat "$BASE/logs/loop.pid")"
ps -eo pid,args | grep -E "bash $BASE/loop\.sh|qwarc --log $BASE/logs|watcher_upload\.py.*--out-dir $BASE/warcs" | grep -v grep | awk '{print $1, $2, $3, $4}'
