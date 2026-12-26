"""URL discovery ledger (urls.db, SQLite) for the cqmmgo qwarc port.

Two responsibilities:
  * record every discovered URL with provenance (how it was found, where,
    when) so coverage can be quantified and manual shard selection is easy;
  * act as the sole writer of discovery rows during a qwarc run (ledger
    mode) and as the source for building qwarc items lists.

Schema (see DESIGN.md §4.5):

  urls(url PK, kind, status, http_code, fid, tid, source, found_in,
       found_at, first_seen, last_seen, extra)

status values: new | queued | done | error | bad | blocked | skipped
"""

import os
import sqlite3
import threading
import time
from datetime import datetime, timezone

_DDL = """
CREATE TABLE IF NOT EXISTS urls (
  url        TEXT PRIMARY KEY,
  kind       TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'new',
  http_code  INTEGER,
  fid        TEXT,
  tid        TEXT,
  source     TEXT,
  found_in   TEXT,
  found_at   TEXT,
  first_seen INTEGER,
  last_seen  INTEGER,
  extra      TEXT
);
CREATE INDEX IF NOT EXISTS urls_kind_status ON urls(kind, status);
CREATE INDEX IF NOT EXISTS urls_fid ON urls(fid);
"""


def now_iso():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


class UrlsDB:
    """Thin SQLite wrapper. Thread-safe via a lock; each call opens its own
    short-lived connection (check_same_thread=False + lock is simpler than
    sharing one connection across qwarc's event loop / worker threads)."""

    def __init__(self, path):
        self.path = path
        self._lock = threading.Lock()
        d = os.path.dirname(os.path.abspath(path))
        if d:
            os.makedirs(d, exist_ok=True)
        with self._lock:
            con = sqlite3.connect(path)
            try:
                con.executescript(_DDL)
                con.commit()
            finally:
                con.close()

    # -- writes ----------------------------------------------------------
    def add(self, url, kind, source=None, found_in=None, http_code=None,
            fid=None, tid=None, status='new', extra=None):
        """INSERT OR IGNORE a discovered URL; refresh last_seen + provenance
        on conflict. Returns True if the row was newly inserted."""
        ts = int(time.time())
        iso = now_iso()
        with self._lock:
            con = sqlite3.connect(self.path, timeout=30)
            cur = con.cursor()
            cur.execute(
                """INSERT OR IGNORE INTO urls
                   (url, kind, status, http_code, fid, tid, source, found_in,
                    found_at, first_seen, last_seen, extra)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (url, kind, status, http_code, fid, tid, source, found_in,
                 iso, ts, ts, extra),
            )
            inserted = cur.rowcount == 1
            if not inserted:
                cur.execute(
                    "UPDATE urls SET last_seen=?, http_code=COALESCE(?, http_code) WHERE url=?",
                    (ts, http_code, url),
                )
            con.commit()
            con.close()
        return inserted

    def add_many(self, rows):
        """rows: iterable of dicts with keys url, kind, source, found_in,
        fid, tid, status, http_code, extra. Returns count inserted."""
        ts = int(time.time())
        iso = now_iso()
        n = 0
        with self._lock:
            con = sqlite3.connect(self.path, timeout=30)
            cur = con.cursor()
            for r in rows:
                cur.execute(
                    """INSERT OR IGNORE INTO urls
                       (url, kind, status, http_code, fid, tid, source,
                        found_in, found_at, first_seen, last_seen, extra)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        r['url'], r['kind'], r.get('status', 'new'),
                        r.get('http_code'), r.get('fid'), r.get('tid'),
                        r.get('source'), r.get('found_in'), iso, ts, ts,
                        r.get('extra'),
                    ),
                )
                n += cur.rowcount
            con.commit()
            con.close()
        return n

    def set_status(self, url, status, http_code=None):
        with self._lock:
            con = sqlite3.connect(self.path, timeout=30)
            con.execute(
                "UPDATE urls SET status=?, http_code=COALESCE(?, http_code), last_seen=? WHERE url=?",
                (status, http_code, int(time.time()), url),
            )
            con.commit()
            con.close()

    def mark_done(self, url, http_code=200):
        self.set_status(url, 'done', http_code)

    # -- queries ---------------------------------------------------------
    def count(self, kind=None, status=None, url=None):
        q = 'SELECT COUNT(*) FROM urls'
        args = []
        conds = []
        if kind:
            conds.append('kind=?')
            args.append(kind)
        if status:
            conds.append('status=?')
            args.append(status)
        if url is not None:
            conds.append('url=?')
            args.append(url)
        if conds:
            q += ' WHERE ' + ' AND '.join(conds)
        with self._lock:
            con = sqlite3.connect(self.path, timeout=30)
            n = con.execute(q, args).fetchone()[0]
            con.close()
        return n

    def rows(self, kind=None, status=None, fid=None, limit=None):
        q = 'SELECT url, kind, status, http_code, fid, tid, source, found_in, found_at, first_seen, last_seen, extra FROM urls'
        conds, args = [], []
        for col, val in (('kind', kind), ('status', status), ('fid', fid)):
            if val is not None:
                conds.append('%s=?' % col)
                args.append(val)
        if conds:
            q += ' WHERE ' + ' AND '.join(conds)
        if limit:
            q += ' LIMIT %d' % int(limit)
        with self._lock:
            con = sqlite3.connect(self.path, timeout=30)
            con.row_factory = sqlite3.Row
            out = [dict(r) for r in con.execute(q, args).fetchall()]
            con.close()
        return out

    # Import order = qwarc processing order (qwarc picks TODO items by rowid
    # order via `SELECT ... WHERE status=0 LIMIT 1`, so insertion order is
    # the only priority control it has): assets (css/js) first, then api/html
    # (forums + threads), then images last.  `asset` rows map to the `media`
    # itemType (there is no asset Item class in cqmmgo_spec.py);
    # Media.process() just fetches the URL with media pacing.
    _EXPORT_ORDER = {'asset': 0, 'forum': 1, 'forum_pc': 1, 'post': 1,
                     'post_pc': 1, 'outlink': 3, 'media': 2}

    def export_items(self, kind=None, status=None, fids=None):
        """Return 'itemType:itemValue' names for qwarc items import,
        ordered by priority: asset (css/js) -> api/html -> images.

        itemValue formats match cqmmgo_lib.find_item:
          forum/forum_pc -> '<fid>:<page>'   (page stored in extra JSON as {"page": n})
          post/post_pc   -> '<fid>:<tid>'
          media / asset  -> full URL
        """
        import json
        names = []
        rows = self.rows(kind=kind, status=status)
        rows.sort(key=lambda r: self._EXPORT_ORDER.get(r['kind'], 9))
        for r in rows:
            if fids and r['fid'] not in fids:
                continue
            k = r['kind']
            if k in ('asset', 'media'):
                names.append('media:%s' % r['url'])
                continue
            if k in ('forum', 'forum_pc'):
                page = None
                if r.get('extra'):
                    try:
                        page = (json.loads(r['extra']) or {}).get('page')
                    except Exception:
                        page = None
                if page is None:
                    continue  # needs page; rows added from URL lists carry it
                names.append('%s:%s:%s' % (k, r['fid'], page))
                continue
            if r['fid'] and r['tid']:
                names.append('%s:%s:%s' % (k, r['fid'], r['tid']))
        return names
