#!/bin/bash
# Stop whatever is running in $BASE (qwarc / loop.sh / watcher) and start
# deploy/loop.sh fresh.  Does NOT delete any data (run.db / urls.db / warcs).
#
#   restart_loop.sh            # stop + start loop.sh in background
#   restart_loop.sh --dry-run  # only print what would be stopped
#
# Env: BASE=/srv/cqmmgo PORT=/opt/cqmmgo-port FIDS=... ITEM=...
set -u
BASE=${BASE:-/srv/cqmmgo}
PORT=${PORT:-/opt/cqmmgo-port}
DRY=0
[ "${1:-}" = "--dry-run" ] && DRY=1

running() {
  ps -eo pid,args | grep -E "$1" | grep -v grep | awk '{print $1}' | sort -rn
}

stop_all() {
  # loop.sh kills/restarts its own watcher; kill the tree from the top.
  local pids
  pids=$(running "bash $BASE/loop\.sh|qwarc --log $BASE/logs|watcher_upload\.py.*--out-dir $BASE/warcs")
  if [ -z "$pids" ]; then
    echo "nothing to stop"
    return 0
  fi
  for p in $pids; do echo "stop pid $p: $(tr '\0' ' ' < /proc/$p/cmdline 2>/dev/null | cut -c1-90)"; done
  [ "$DRY" = 1 ] && return 0
  # Graceful first: qwarc checks STOP in its cwd (= $BASE) at item
  # boundaries, so it needs time to finish the current item.  A kill
  # mid-item truncates the open WARC (watcher rejects it, that data is
  # lost) and strands items as INPROGRESS in run.db forever.  Wait up to
  # STOP_WAIT seconds (default 300) for loop.sh + qwarc to exit on their
  # own; only fall back to SIGTERM/kill -9 on timeout.
  touch "$BASE/STOP"
  local waited=0 limit=${STOP_WAIT:-300}
  while [ "$waited" -lt "$limit" ]; do
    pids=$(running "bash $BASE/loop\.sh|qwarc --log $BASE/logs")
    [ -z "$pids" ] && break
    sleep 5; waited=$((waited+5))
  done
  pids=$(running "bash $BASE/loop\.sh|qwarc --log $BASE/logs")
  if [ -n "$pids" ]; then
    echo "graceful stop timed out after ${waited}s, killing: $pids"
    kill $pids 2>/dev/null
    sleep 2
    pids=$(running "bash $BASE/loop\.sh|qwarc --log $BASE/logs")
    [ -n "$pids" ] && { echo "force kill: $pids"; kill -9 $pids 2>/dev/null; }
  else
    echo "graceful stop ok after ${waited}s"
  fi
  # When uploading is re-enabled (CQMMGO_UPLOAD=1), let the old watcher
  # finish closed WARCs before killing it (--delete-after-upload removes
  # each file once verified, so an empty dir means done; killing mid-upload
  # wastes the transfer and the new watcher re-uploads the whole file).
  # Since the IA takedown (2026-12-25) there is no upload, so this waits
  # only if UPLOAD_WAIT is set, e.g. UPLOAD_WAIT=600 restart_loop.sh
  waited=0 limit=${UPLOAD_WAIT:-0}
  while [ "$waited" -lt "$limit" ]; do
    [ -z "$(ls "$BASE"/warcs/*.warc.gz 2>/dev/null | grep -v -- '-meta')" ] && break
    sleep 10; waited=$((waited+10))
  done
  pids=$(running "watcher_upload\.py.*--out-dir $BASE/warcs")
  [ -n "$pids" ] && { echo "stop watcher $pids"; kill $pids 2>/dev/null; sleep 1; }
  rm -f "$BASE/STOP" "$BASE/logs/watcher.pid"
}

stop_all
[ "$DRY" = 1 ] && exit 0

cd "$BASE"
nohup bash "$BASE/loop.sh" > "$BASE/logs/loop.out" 2>&1 &
echo $! > "$BASE/logs/loop.pid"
sleep 2
echo "started loop.sh pid=$(cat "$BASE/logs/loop.pid") round=$(grep -c '^=== round' "$BASE/logs/loop.log" 2>/dev/null || echo 0)"
ps -eo pid,args | grep -E "bash $BASE/loop\.sh|qwarc --log $BASE/logs|watcher_upload\.py.*--out-dir $BASE/warcs" | grep -v grep | awk '{print $1, $2, $3, $4}'
