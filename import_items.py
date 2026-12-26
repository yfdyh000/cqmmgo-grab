"""Import URLs from urls.db (or a URL list file) into a qwarc items table.

  python import_items.py --urls-db urls.db --items-db run.db \
      [--kind post] [--status new] [--fid 5,148] [--follow-pc]

Matches qwarc's items table: items(id INTEGER PRIMARY KEY, type, value,
status), unique (type, value). Adds as status=0 (TODO); existing rows are
ignored (INSERT OR IGNORE).
"""

import argparse
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from urls_db import UrlsDB  # noqa: E402

_ITEMS_DDL = (
    'CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, type TEXT, '
    'value TEXT, status INTEGER)'
)
_ITEMS_IDX = ('CREATE UNIQUE INDEX IF NOT EXISTS items_type_value_idx '
              'ON items(type, value)')

# status=999 is OUR extension ("deferred/parked", lowest priority): qwarc
# 0.2 only queries status=0 and writes 0..3.  999 sits far outside that
# range so a future qwarc extension (which would start at 4) can never
# collide; it requires no schema change.  Promote parked rows back into the
# execution queue with: UPDATE items SET status=0 WHERE status=999
STATUS_DEFERRED = 999


def import_items(urls_db, items_db, kind=None, status=None, fids=None,
                 deferred=False):
    udb = UrlsDB(urls_db)
    names = udb.export_items(kind=kind, status=status, fids=set(fids) if fids else None)
    con = sqlite3.connect(items_db)
    try:
        con.execute(_ITEMS_DDL)
        con.execute(_ITEMS_IDX)
        n = 0
        for nm in names:
            itype, _, ival = nm.partition(':')
            cur = con.execute(
                'INSERT OR IGNORE INTO items(type, value, status) VALUES (?,?,?)',
                (itype, ival, STATUS_DEFERRED if deferred else 0))
            n += cur.rowcount
        con.commit()
    finally:
        con.close()
    return len(names), n


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--urls-db', default='./urls.db')
    ap.add_argument('--items-db', required=True)
    ap.add_argument('--kind', default=None)
    ap.add_argument('--status', default='new')
    ap.add_argument('--fid', default=None, help='comma separated fids')
    ap.add_argument('--deferred', action='store_true',
                    help='import as status=999 (deferred/parked): qwarc only '
                         'queries status=0, so these rows stay out of the '
                         'execution queue; promote back with '
                         'UPDATE items SET status=0 WHERE status=999')
    a = ap.parse_args(argv)
    fids = [x.strip() for x in a.fid.split(',') if x.strip()] if a.fid else None
    total, inserted = import_items(a.urls_db, a.items_db, a.kind, a.status,
                                   fids, deferred=a.deferred)
    print('candidates=%d inserted=%d' % (total, inserted))
    return 0


if __name__ == '__main__':
    sys.exit(main())
