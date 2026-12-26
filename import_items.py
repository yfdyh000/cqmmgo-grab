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


def import_items(urls_db, items_db, kind=None, status=None, fids=None):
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
                'INSERT OR IGNORE INTO items(type, value, status) VALUES (?,?,0)',
                (itype, ival))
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
    a = ap.parse_args(argv)
    fids = [x.strip() for x in a.fid.split(',') if x.strip()] if a.fid else None
    total, inserted = import_items(a.urls_db, a.items_db, a.kind, a.status, fids)
    print('candidates=%d inserted=%d' % (total, inserted))
    return 0


if __name__ == '__main__':
    sys.exit(main())
