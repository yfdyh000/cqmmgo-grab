"""Reset qwarc ERROR items (status=3) back to TODO (status=0).

qwarc 0.2 never retries STATUS_ERROR items, so items that failed only
because of a bug (e.g. the 2026-12-25 `fetch() got an unexpected keyword
argument 'timeout'` TypeError on 42 img2 media items) stay dead forever
unless we flip them back.  Run this AFTER the fix is deployed.

  python reset_errors.py --items-db run.db [--type media] [--match img2.citysbs.com] [--dry-run]
"""

import argparse
import sqlite3
import sys

STATUS_TODO = 0
STATUS_ERROR = 3


def reset_errors(items_db, itype=None, match=None, dry_run=False):
    con = sqlite3.connect(items_db, timeout=30)
    try:
        q = 'SELECT id, type, value FROM items WHERE status=?'
        args = [STATUS_ERROR]
        if itype:
            q += ' AND type=?'
            args.append(itype)
        if match:
            q += ' AND value LIKE ?'
            args.append('%' + match + '%')
        rows = con.execute(q, args).fetchall()
        if not dry_run and rows:
            ids = [r[0] for r in rows]
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                ph = ','.join('?' * len(chunk))
                con.execute(
                    'UPDATE items SET status=? WHERE id IN (%s) AND status=?' % ph,
                    [STATUS_TODO] + chunk + [STATUS_ERROR])
            con.commit()
        return rows
    finally:
        con.close()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--items-db', required=True)
    ap.add_argument('--type', default=None)
    ap.add_argument('--match', default=None, help='substring of value (e.g. host)')
    ap.add_argument('--dry-run', action='store_true')
    a = ap.parse_args(argv)
    rows = reset_errors(a.items_db, a.type, a.match, a.dry_run)
    for r in rows:
        print(r[0], r[1], r[2])
    print('matched=%d %s' % (len(rows), 'dry-run' if a.dry_run else 'reset to TODO'))
    return 0


if __name__ == '__main__':
    sys.exit(main())
