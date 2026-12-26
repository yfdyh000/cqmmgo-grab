#!/bin/bash
# cqmmgo grab loop, DUAL-QUEUE edition (Linux host with qwarc 0.2 + venv):
# TWO parallel qwarc processes with separate run.db / pacing / warc
# prefixes, so the media queue (tens of thousands of image URLs) never
# blocks post downloads (text is the high-value content):
#   HTML  queue: run-post.db -- types post/post_pc/forum/forum_pc, follow
#                  mode, seeded from CQMMGO_FIDS, warc prefix cqm-<TS>
#   MEDIA queue: run.db      -- types media/asset, imported from the shared
#                  ledger only, warc prefix cqm-media-<TS>
#   (run.db KEEPS its name and stays the media queue after the one-shot
#   migrate_dual_queue.py moves the post-family rows out; the ledger
#   urls.db remains the dedup/queue authority for both.)
# Both loops exit on STOP; one watcher (validate + optional ia upload)
# covers the whole warcs dir.  Idle protection: each loop imports FIRST and
# only starts a qwarc run when the queue is non-empty — an empty-queue
# qwarc run would still write a warcinfo-only WARC file.
#
# Usage:  BASE=/srv/cqmmgo PORT=/opt/cqmmgo-port bash deploy/loop.sh &
#   (env overrides: FIDS, ITEM, WAIT, CONCURRENCY, MEDIA_QUEUE_WAIT
#    (media-loop pacing, default 1 — the two loops' request rates ADD UP
#    against the site's IP-level rate limiting; raise this first if 403/
#    RST appear), CQMMGO_UPLOAD)
set -u
BASE=${BASE:-/srv/cqmmgo}
PORT=${PORT:-/opt/cqmmgo-port}
PY=${PY:-/opt/cqmmgo-venv/bin/python}
QWARC=${QWARC:-/opt/cqmmgo-venv/bin/qwarc}
FIDS=${FIDS:-233,5,222,204,11,462534,148,174,221,314}
ITEM=${ITEM:-cqmmgo-warcs-2026}
WAIT=${WAIT:-2}
CONCURRENCY=${CONCURRENCY:-1}
MEDIA_QUEUE_WAIT=${MEDIA_QUEUE_WAIT:-1}
LEDGER="$BASE/urls.db"
RUN_HTML="$BASE/run-post.db"
RUN_MEDIA="$BASE/run.db"

mkdir -p "$BASE/warcs" "$BASE/logs"

# stop watcher if it is running from a previous run
if [ -f "$BASE/logs/watcher.pid" ]; then
  kill "$(cat "$BASE/logs/watcher.pid")" 2>/dev/null || true
fi
rm -f "$BASE/logs/watcher.pid" "$BASE/STOP"

# watcher: validate -> (optional) ia upload -> verify -> delete local
nohup env CQMMGO_UPLOAD="${CQMMGO_UPLOAD:-0}" \
  "$PY" "$PORT/watcher_upload.py" --out-dir "$BASE/warcs" --item "$ITEM" \
    --interval 60 --delete-after-upload \
  > "$BASE/logs/watcher.out" 2>&1 &
echo $! > "$BASE/logs/watcher.pid"

log() { echo "$1 $(date -u +%FT%TZ)" >> "$BASE/logs/loop.log"; }

# queue depth of a run.db (0 if missing); cheap, called between rounds
todo() {
  "$PY" -c "import sqlite3,sys; \
print(sqlite3.connect(sys.argv[1]).execute('select count(*) from items where status=0').fetchone()[0] if __import__('os').path.exists(sys.argv[1]) else 0)" \
    "$1" 2>/dev/null || echo 0
}

# import_one <kind> <items-db>
import_one() {
  "$PY" "$PORT/import_items.py" --urls-db "$LEDGER" --items-db "$2" \
      --status queued --kind "$1" >> "$BASE/logs/import.log" 2>&1 || true
}

# import_one_deferred <kind> <items-db> — import as status=999 ("parked"):
# recorded in the ledger as usual but OUT of the execution queue; promote
# later with: UPDATE items SET status=0 WHERE status=999
import_one_deferred() {
  "$PY" "$PORT/import_items.py" --urls-db "$LEDGER" --items-db "$2" \
      --status queued --kind "$1" --deferred >> "$BASE/logs/import.log" 2>&1 || true
}

html_loop() {
  local round=0 TS n fails=0 backoff
  while [ ! -f "$BASE/STOP" ]; do
    round=$((round+1))
    TS=$(date +%Y%m%dT%H%M%S)
    for k in post forum; do import_one "$k" "$RUN_HTML"; done
    for k in post_pc forum_pc; do import_one_deferred "$k" "$RUN_HTML"; done
    n=$(todo "$RUN_HTML")
    if [ "$n" = "0" ]; then
      log "html round $round idle"
      sleep 30
      continue
    fi
    log "=== html round $round TS=$TS todo=$n"
    # qwarc checks for a STOP file in its CWD, so run it in $BASE
    cd "$BASE" || { log "html: cd $BASE failed"; sleep 30; continue; }
    PYTHONPATH="$PORT" \
      CQMMGO_FIDS="$FIDS" \
      CQMMGO_DISCOVER=1 CQMMGO_DISCOVER_MODE=follow CQMMGO_MEDIA_INLINE=0 \
      CQMMGO_LEDGER="$LEDGER" \
      CQMMGO_WAIT="$WAIT" CQMMGO_MEDIA_WAIT="$WAIT" \
      "$QWARC" --log "$BASE/logs/run-post-$TS.log" \
        --database "$RUN_HTML" --warc "$BASE/warcs/cqm-$TS" \
        --warcsplit 1073741824 --concurrency "$CONCURRENCY" "$PORT/cqmmgo_spec.py" \
      > "$BASE/logs/qwarc-post-$TS.out" 2>&1
    rc=$?
    log "html round $round qwarc rc=$rc $(date -u +%FT%TZ)"
    # back off on repeated failures (a persistent error like a broken spec
    # would otherwise busy-loop at ~1 round/second, flooding logs/disk)
    if [ "$rc" != "0" ]; then
      fails=$((fails+1)); backoff=$(( fails>5 ? 300 : 30*fails ))
      log "html qwarc failed x$fails, backing off ${backoff}s"
      sleep "$backoff"
    else
      fails=0
    fi
  done
}

media_loop() {
  local round=0 TS n fails=0 backoff
  while [ ! -f "$BASE/STOP" ]; do
    round=$((round+1))
    TS=$(date +%Y%m%dT%H%M%S)
    for k in media asset; do import_one "$k" "$RUN_MEDIA"; done
    n=$(todo "$RUN_MEDIA")
    if [ "$n" = "0" ]; then
      log "media round $round idle"
      sleep 30
      continue
    fi
    log "=== media round $round TS=$TS todo=$n"
    cd "$BASE" || { log "media: cd $BASE failed"; sleep 30; continue; }
    CQMMGO_DISCOVER=1 CQMMGO_DISCOVER_MODE=ledger CQMMGO_MEDIA_INLINE=1 \
      CQMMGO_LEDGER="$LEDGER" \
      CQMMGO_WAIT="$MEDIA_QUEUE_WAIT" CQMMGO_MEDIA_WAIT="$MEDIA_QUEUE_WAIT" \
      PYTHONPATH="$PORT" \
      "$QWARC" --log "$BASE/logs/run-media-$TS.log" \
        --database "$RUN_MEDIA" --warc "$BASE/warcs/cqm-media-$TS" \
        --warcsplit 1073741824 --concurrency "$CONCURRENCY" "$PORT/cqmmgo_spec.py" \
      > "$BASE/logs/qwarc-media-$TS.out" 2>&1
    rc=$?
    log "media round $round qwarc rc=$rc $(date -u +%FT%TZ)"
    if [ "$rc" != "0" ]; then
      fails=$((fails+1)); backoff=$(( fails>5 ? 300 : 30*fails ))
      log "media qwarc failed x$fails, backing off ${backoff}s"
      sleep "$backoff"
    else
      fails=0
    fi
  done
}

html_loop & HPID=$!
media_loop & MPID=$!
log "dual-queue loop started html=$HPID media=$MPID"
wait "$HPID" "$MPID"
log "STOP seen, dual-queue loop exiting"
