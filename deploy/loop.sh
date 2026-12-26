#!/bin/bash
# cqmmgo grab loop (HK01 / any Linux host with qwarc 0.2 + venv):
#   seed round (CQMMGO_FIDS) -> qwarc drains run.db -> import_items (ledger
#   priority: asset -> html -> media) -> qwarc -> ... until STOP / no new items.
# Also starts the watcher (validate -> ia upload -> verify -> delete local).
#
# Usage:  BASE=/srv/cqmmgo PORT=/opt/cqmmgo-port bash deploy/loop.sh &
#   (env overrides: FIDS, ITEM, WAIT, MEDIA_WAIT, QWARC, PY)
set -u
BASE=${BASE:-/srv/cqmmgo}
PORT=${PORT:-/opt/cqmmgo-port}
PY=${PY:-/opt/cqmmgo-venv/bin/python}
QWARC=${QWARC:-/opt/cqmmgo-venv/bin/qwarc}
FIDS=${FIDS:-233,5,222,204,11,462534,148,174,221,314}
ITEM=${ITEM:-cqmmgo-warcs-2026}
WAIT=${WAIT:-2}
MEDIA_WAIT=${MEDIA_WAIT:-5}
CONCURRENCY=${CONCURRENCY:-1}
LEDGER="$BASE/urls.db"
RUNDB="$BASE/run.db"

mkdir -p "$BASE/warcs" "$BASE/logs"

# stop watcher if it is running from a previous run
if [ -f "$BASE/logs/watcher.pid" ]; then
  kill "$(cat "$BASE/logs/watcher.pid")" 2>/dev/null || true
fi
rm -f "$BASE/logs/watcher.pid" "$BASE/STOP"

# watcher: local validate + manifest (CQMMGO_UPLOAD default 0 since
# 2026-12-25: IA item cqmmgo-warcs-2026 was taken down — stay local-only
# until a new target is decided; meta WARCs are never uploaded/deleted
# automatically either, they get solid-packed separately later).
nohup env CQMMGO_UPLOAD="${CQMMGO_UPLOAD:-0}" \
  "$PY" "$PORT/watcher_upload.py" --out-dir "$BASE/warcs" --item "$ITEM" \
    --interval 60 --delete-after-upload \
  > "$BASE/logs/watcher.out" 2>&1 &
echo $! > "$BASE/logs/watcher.pid"

round=0
while [ ! -f "$BASE/STOP" ]; do
  round=$((round+1))
  TS=$(date +%Y%m%dT%H%M%S)
  PREFIX="$BASE/warcs/cqm-$TS"
  LOG="$BASE/logs/run-$TS.log"
  echo "=== round $round TS=$TS $(date -u +%FT%TZ)" >> "$BASE/logs/loop.log"
  # qwarc checks for a STOP file in its CWD, so run it in $BASE (not $PORT)
  # and give STOP as an absolute-safe relative name.
  cd "$BASE"
  PYTHONPATH="$PORT" env \
    PYTHONPATH="$PORT" \
    CQMMGO_FIDS="$FIDS" \
    CQMMGO_DISCOVER=1 CQMMGO_DISCOVER_MODE=follow \
    CQMMGO_LEDGER="$LEDGER" \
    CQMMGO_WAIT="$WAIT" CQMMGO_MEDIA_WAIT="$MEDIA_WAIT" \
    "$QWARC" --log "$LOG" --database "$RUNDB" --warc "$PREFIX" \
      --warcsplit 1073741824 --concurrency "$CONCURRENCY" "$PORT/cqmmgo_spec.py" \
      > "$BASE/logs/qwarc-$TS.out" 2>&1
  rc=$?
  echo "round $round qwarc rc=$rc $(date -u +%FT%TZ)" >> "$BASE/logs/loop.log"
  # import newly discovered ledger items (priority order inside export_items)
  "$PY" "$PORT/import_items.py" --urls-db "$LEDGER" --items-db "$RUNDB" \
      --status new >> "$BASE/logs/import.log" 2>&1 || true
  n=$("$PY" -c "import sqlite3; c=sqlite3.connect('$RUNDB'); print(c.execute('select count(*) from items where status=0').fetchone()[0])" 2>/dev/null || echo 0)
  echo "round $round todo=$n" >> "$BASE/logs/loop.log"
  if [ "$n" = "0" ]; then
    sleep 30
  fi
done
echo "STOP seen, loop exiting $(date -u +%FT%TZ)" >> "$BASE/logs/loop.log"
