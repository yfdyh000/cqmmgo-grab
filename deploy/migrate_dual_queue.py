"""One-shot migration to dual-queue mode.  MUST run while qwarc/loop.sh are
fully stopped (never while a qwarc process holds the database open).

What it does:
  1. Back up run.db + urls.db (plus any -journal/-wal/-shm siblings) into
     backup-<utcstamp>/ under BASE.
  2. Create run-post.db (items schema identical to qwarc's) and move ALL
     post-family rows (post/post_pc/forum/forum_pc, every status) from
     run.db into it — in ONE transaction: INSERT OR IGNORE then DELETE,
     rollback on any error.
  3. run.db keeps only media/asset rows and becomes the MEDIA queue.
     urls.db is NOT touched.  WARC files are NOT touched.

Idempotent: re-running moves 0 rows.  Rollback = restore the backup files
(plus the pre-migration deploy/loop.sh) and restart.

  python deploy/migrate_dual_queue.py --base /srv/cqmmgo [--dry-run]
"""

import argparse
import os
import shutil
import sqlite3
import sys

POST_TYPES = ('post', 'post_pc', 'forum', 'forum_pc')

ITEMS_DDL = (
    'CREATE TABLE IF NOT EXISTS items ('
    'id INTEGER PRIMARY KEY, type TEXT, value TEXT, status INTEGER)',
    'CREATE UNIQUE INDEX IF NOT EXISTS items_type_value_idx '
    'ON items(type, value)',
)

SIBLINGS = ('', '-journal', '-wal', '-shm')


def backup_file(src, backup_dir, dry_run):
    dst = os.path.join(backup_dir, os.path.basename(src))
    if dry_run:
        print('backup (dry-run): %s -> %s' % (src, dst))
        return
    os.makedirs(backup_dir, exist_ok=True)
    shutil.copy2(src, dst)
    print('backup: %s -> %s (%d bytes)' % (src, dst, os.path.getsize(dst)))


def migrate(base, dry_run=False):
    run_db = os.path.join(base, 'run.db')
    post_db = os.path.join(base, 'run-post.db')
    ledger = os.path.join(base, 'urls.db')
    stamp = __import__('time').strftime('%Y%m%dT%H%M%S', __import__('time').gmtime())
    backup_dir = os.path.join(base, 'backup-' + stamp)

    for f in run_db, ledger:
        if not os.path.exists(f):
            print('FATAL: %s missing' % f, file=sys.stderr)
            return 2
    if os.path.exists(post_db):
        # tolerate a leftover EMPTY post_db from a previously failed attempt
        # (its CREATE TABLE happens outside the transaction); a non-empty one
        # means a real migration happened -> abort.
        try:
            c = sqlite3.connect(post_db)
            n = c.execute('SELECT count(*) FROM items').fetchone()[0]
            c.close()
        except Exception:
            n = -1
        if n > 0:
            print('FATAL: %s exists with %d rows — migrated before? aborting'
                  % (post_db, n), file=sys.stderr)
            return 2
        print('removing leftover empty %s from a failed attempt' % post_db)
        if not dry_run:
            os.remove(post_db)

    for suffix in SIBLINGS:
        for db in (run_db, ledger):
            if os.path.exists(db + suffix):
                backup_file(db + suffix, backup_dir, dry_run)

    if dry_run:
        con = sqlite3.connect(run_db)
        n = con.execute(
            'SELECT type, count(*) FROM items WHERE type IN (?,?,?,?) '
            'GROUP BY type', POST_TYPES).fetchall()
        con.close()
        print('dry-run: would move %r from run.db to run-post.db' % (n,))
        return 0

    con = sqlite3.connect(run_db, timeout=30)
    try:
        # post DB with qwarc-compatible schema, attached in the SAME
        # transaction so the move is atomic
        con.execute("ATTACH DATABASE ? AS postdb", (post_db,))
        con.execute('CREATE TABLE IF NOT EXISTS postdb.items ('
                    'id INTEGER PRIMARY KEY, type TEXT, value TEXT, '
                    'status INTEGER)')
        con.execute('CREATE UNIQUE INDEX IF NOT EXISTS postdb.items_type_value_idx '
                    'ON items(type, value)')
        try:
            con.execute('BEGIN IMMEDIATE')
            for t in POST_TYPES:
                moved = con.execute(
                    'INSERT OR IGNORE INTO postdb.items (type, value, status) '
                    'SELECT type, value, status FROM items WHERE type = ?', (t,)).rowcount
                deleted = con.execute(
                    'DELETE FROM items WHERE type = ?', (t,)).rowcount
                # row conservation per type: a missing (type,value) unique
                # index would make IGNORE silently drop rows — abort instead
                if moved != deleted:
                    raise RuntimeError(
                        'conservation violated for %s: inserted=%d deleted=%d '
                        '(unique index missing on run.db?)' % (t, moved, deleted))
                print('moved %-8s inserted=%d deleted=%d' % (t, moved, deleted))
            con.execute('COMMIT')
        except Exception:
            con.execute('ROLLBACK')
            raise
        # counts after the move
        for name, db in (('run.db', 'main'), ('run-post.db', 'postdb')):
            rows = con.execute('SELECT status, count(*) FROM %s.items '
                               'GROUP BY status' % db).fetchall()
            print('%s: %r' % (name, rows))
    finally:
        con.close()
    print('migration done. backup in %s' % backup_dir)
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--base', required=True, help='e.g. /srv/cqmmgo')
    ap.add_argument('--dry-run', action='store_true')
    a = ap.parse_args(argv)
    print('PRECONDITION: qwarc/loop.sh/watcher must be STOPPED '
          '(ps -ef | grep -E "qwarc|loop.sh") — the script cannot verify it.')
    return migrate(a.base, a.dry_run)


if __name__ == '__main__':
    sys.exit(main())
