"""cqmmgo qwarc spec (qwarc 0.2 branch, Linux, Python 3.7/3.8).

Run from this directory (cqmmgo_lib/urls_db must be importable):
  qwarc --log run.log --database run.db --warc out/cqm --warcsplit 1073741824 \
        --concurrency 1 cqmmgo_spec.py

Env:
  CQMMGO_FIDS             comma separated forum ids -> forum:<fid>:1 seeds
  CQMMGO_URLS_FILE        newline URL list (e.g. tens of thousands of post
                          URLs); entries are sorted into item types
  CQMMGO_DISCOVER=1|0     discovery on/off (default 1)
  CQMMGO_DISCOVER_MODE    ledger (default) | follow
  CQMMGO_FOLLOW_TIDS=1    ledger mode: also queue discovered post tids
  CQMMGO_LEDGER           urls.db path (default ./urls.db)
  CQMMGO_WAIT             main pacing seconds (default 5)
  CQMMGO_MEDIA_WAIT       per-host media pacing seconds (default 5)
  CQMMGO_MEDIA_RETRY      media retry base seconds (default 30)
  CQMMGO_IMG2_SKIP=1      skip img2.citysbs.com media with NO request
                          (default 1): qwarc DONE + ledger 'skipped'; =0
                          to request img2 again (60s x 2 per item when
                          unreachable)
  CQMMGO_LOCAL_TEST=1 + CQMMGO_LOCAL_PAGES=n   trial truncation

qwarc semantics relied on:
  * fetch() hardcodes allow_redirects=False and walks the redirect chain
    itself when the handler returns ACTION_FOLLOW_OR_SUCCESS — EVERY hop's
    request+response pair is written to WARC;
  * writeToWarc=False suppresses the WHOLE request+response pair (used to
    keep captcha / risk-control / degraded pages out of the WARC);
  * an item that cannot complete its contract must raise inside process()
    so qwarc marks it STATUS_ERROR (qwarc does NOT retry ERROR items).
"""

import asyncio
import json
import os
import re

import qwarc
import qwarc.const
import qwarc.utils

import cqmmgo_lib as L
from urls_db import UrlsDB

# ------------------------------------------------------------------ config
TRACKER_ID = 'cqmmgo'
DISCOVER = os.environ.get('CQMMGO_DISCOVER', '1') != '0'
DISCOVER_MODE = os.environ.get('CQMMGO_DISCOVER_MODE', 'ledger')
FOLLOW_TIDS = os.environ.get('CQMMGO_FOLLOW_TIDS', '0') == '1'
WAIT = float(os.environ.get('CQMMGO_WAIT', '5'))
MEDIA_WAIT = float(os.environ.get('CQMMGO_MEDIA_WAIT', '5'))
MEDIA_RETRY = float(os.environ.get('CQMMGO_MEDIA_RETRY', '30'))
# img2.citysbs.com is a TCP black hole from this vantage point (2026-12-25:
# every request costs the full 60s aiohttp timeout, twice).  Default is to
# SKIP img2 media without requesting: qwarc marks the item DONE (a skip is
# NOT a failure) and the ledger keeps status 'skipped' so the URLs can be
# re-queued later (import_items --status skipped) when img2 is reachable.
IMG2_SKIP = os.environ.get('CQMMGO_IMG2_SKIP', '1') == '1'
# Dual-queue mode (2026-12-26): the HTML-focused qwarc run sets
# CQMMGO_MEDIA_INLINE=0, so media discoveries are ONLY recorded in the
# ledger (status 'queued') and a SEPARATE media-only qwarc process consumes
# them from its own run.db — the post queue must never sit behind tens of
# thousands of queued media items (text is the high-value content; the site
# closes 2026-12-31).  Default 1 = single-queue legacy behaviour (media
# follows its post inline).  The media process itself keeps inline=1
# (harmless: media items discover nothing).
MEDIA_INLINE = os.environ.get('CQMMGO_MEDIA_INLINE', '1') == '1'
LEDGER_PATH = os.environ.get('CQMMGO_LEDGER', './urls.db')
FIDS = [x.strip() for x in os.environ.get('CQMMGO_FIDS', '').split(',') if x.strip()]
URLS_FILE = os.environ.get('CQMMGO_URLS_FILE', '')

_last_request = {'ts': 0.0}
_host_locks = {}  # host -> (asyncio.Lock, last_ts)
_ledger = None
_extra_seeds = None


class ItemAbandoned(RuntimeError):
    """Raised from process() to make qwarc mark the item STATUS_ERROR."""
    pass


def ledger():
    global _ledger
    if _ledger is None:
        _ledger = UrlsDB(LEDGER_PATH)
    return _ledger


def _host_of(url):
    m = re.match(r'^https?://([^/]+)/', url.lower())
    return m.group(1) if m else ''


def _follow_now():
    return DISCOVER_MODE == 'follow' or FOLLOW_TIDS


async def _pace(wait):
    delta = _last_request['ts'] + wait - asyncio.get_event_loop().time()
    if delta > 0:
        await asyncio.sleep(delta)
    _last_request['ts'] = asyncio.get_event_loop().time()


async def _pace_host(host, wait):
    lock, last = _host_locks.get(host, (None, 0.0))
    if lock is None:
        lock = asyncio.Lock()
    async with lock:
        delta = last + wait - asyncio.get_event_loop().time()
        if delta > 0:
            await asyncio.sleep(delta)
        _host_locks[host] = (lock, asyncio.get_event_loop().time())


def _decode(body):
    if isinstance(body, str):
        return body
    for enc in ('utf-8', 'gbk', 'gb18030'):
        try:
            return body.decode(enc)
        except Exception:
            continue
    return body.decode('latin-1', 'replace')


def _fid_tid(item_value):
    m = re.match(r'^(\d+):(\d+)$', item_value or '')
    return (m.group(1), m.group(2)) if m else (None, None)


def _page_cap():
    if os.environ.get('CQMMGO_LOCAL_TEST', '0') == '1':
        return min(int(os.environ.get('CQMMGO_LOCAL_PAGES', '1') or 1),
                   L.MAX_THREAD_PAGES)
    return L.MAX_THREAD_PAGES


def _is_http(u):
    return bool(u) and re.match(r'^https?://', u) is not None


# ------------------------------------------------------------------ handler
def _make_handler(item):
    """responseHandler bound to one item instance (mirrors cqmmgo.lua
    httploop_result): retries carry exponential backoff 5*2^(n-1) capped
    600 (media: at least MEDIA_RETRY); give-up limits: main site 10, other
    9, media 5; 403: img2 deny-by-ip never retried, else 3 tries;
    redirect-to-login aborts without writing; 404/410 recorded by caller."""

    async def handler(url, attempt, response, exc):
        url = str(url)  # qwarc passes a yarl.URL, not a str
        kind = (L.find_item(url) or ('', None))[0]
        is_media = kind == 'media'
        is_main = _host_of(url) == 'go.cqmmgo.com'

        if exc is not None or response is None:
            st = item._net_fails = item._net_fails + 1
            if 'img2.citysbs.com' in url.lower():
                # img2 is a TCP black hole from many vantage points (and 403
                # "deny by ip access rule" from the rest): try fast (10s
                # timeout in _get) and with ONE retry only, then abort (the
                # lua aborted it immediately; we keep a fast probe + record).
                limit = 2
            else:
                limit = (L.MEDIA_MAX_TRIES if is_media
                         else (L.MAIN_SITE_MAX_TRIES if is_main else L.OTHER_MAX_TRIES))
            if st >= limit:
                # img2 unreachable -> blocked; others -> error
                item._abort(url, 'blocked' if limit == 2 and 'img2.citysbs.com' in url.lower()
                            else 'network', 'network failures=%d' % st)
                return qwarc.const.ACTION_RETRIES_EXCEEDED, False
            wait = L.backoff_seconds(st)
            if is_media:
                wait = max(wait, MEDIA_RETRY)
            item.logger.warning('network error for %s; backing off %ss (x%d)',
                                url, wait, st)
            await asyncio.sleep(wait)
            return qwarc.const.ACTION_RETRY, False

        status = response.status
        if status in (301, 302, 303, 307, 308):
            loc = response.headers.get('Location') or response.headers.get('URI') or ''
            if 'login' in loc.lower():
                item._abort(url, 'login', 'redirect to login')
                return qwarc.const.ACTION_IGNORE, False
            return qwarc.const.ACTION_FOLLOW_OR_SUCCESS, True
        if status in (200, 204, 206):
            item._net_fails = 0
            # inspect the body inside the handler so a bad page (THREAD_MSG
            # error placeholder on wap) can set writeToWarc=False — qwarc
            # writes the response right after this handler returns, before
            # process() regains control.
            try:
                raw = await response.read()
            except Exception:
                raw = b''
            try:
                response.content = raw
            except Exception:
                pass
            if L.is_thread_error_page(_decode(raw)):
                item._bad = True
                item._bad_reasons.append('structure: thread error page '
                                         '(THREAD_MSG) (%s)' % url)
                return qwarc.const.ACTION_SUCCESS, False
            return qwarc.const.ACTION_SUCCESS, True
        if status == 403:
            if 'img2.citysbs.com' in url.lower():
                item._abort(url, 'blocked', 'img2 deny-by-ip')
                return qwarc.const.ACTION_IGNORE, False
            fc = item._forbidden = item._forbidden + 1
            if fc > L.MAX_403_RETRIES:
                item._abort(url, 'forbidden', '403 x%d' % fc)
                return qwarc.const.ACTION_IGNORE, False
            wait = L.backoff_seconds(fc)
            if is_media:
                wait = max(wait, MEDIA_RETRY)
            item.logger.warning('403 for %s; backing off %ss (x%d)', url, wait, fc)
            await asyncio.sleep(wait)
            return qwarc.const.ACTION_RETRY, False
        if status in (404, 410):
            return qwarc.const.ACTION_IGNORE, True
        if status == 429 or status >= 500:
            t = item._server_fails = item._server_fails + 1
            limit = L.MEDIA_MAX_TRIES if is_media else 9
            if t >= limit:
                item._abort(url, 'server', 'status %d x%d' % (status, t))
                return qwarc.const.ACTION_RETRIES_EXCEEDED, False
            wait = L.backoff_seconds(t)
            if is_media:
                wait = max(wait, MEDIA_RETRY)
            item.logger.warning('server angered %d for %s; backing off %ss',
                                status, url, wait)
            await asyncio.sleep(wait)
            return qwarc.const.ACTION_RETRY, False
        return qwarc.const.ACTION_SUCCESS, True

    return handler


# ------------------------------------------------------------------ base
class CqItem(qwarc.Item):
    itemType = None

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._net_fails = 0
        self._forbidden = 0
        self._server_fails = 0
        self._bad = False
        self._bad_reasons = []

    def _set_headers(self, pc=False):
        h = [('User-Agent', L.DESKTOP_UA if pc else L.MOBILE_UA),
             ('Accept-Encoding', 'identity')]
        if pc:
            h.append(('Cookie', L.MARKER_COOKIE))
        self.headers = h

    def _abort(self, url, status, reason):
        self._bad = True
        self._bad_reasons.append('%s: %s (%s)' % (status, reason, url))
        # 'skipped' (deliberate skip, e.g. img2) must survive as itself:
        # a skip is neither blocked (site said no) nor error (item failed)
        new_status = ('blocked' if status in ('blocked', 'forbidden')
                      else 'skipped' if status == 'skipped' else 'error')
        try:
            # ensure the URL is in the ledger even when it was never
            # discovered (skipping must still leave a record)
            if not ledger().count(url=url):
                ledger().add(url, L.url_kind(url) or 'outlink',
                             source='abort', status=new_status)
            ledger().set_status(url, new_status)
        except Exception:
            pass

    def _abandon(self, url, status, reason):
        """Mark the item bad, record it in the ledger and make qwarc end it
        as STATUS_ERROR (a normal process() return would mark it DONE).
        qwarc does not retry ERROR items."""
        self._abort(url, status, reason)
        raise ItemAbandoned('%s: %s (%s)' % (status, reason, url))

    def _thread_sibling_abandoned(self, fid, tid):
        """True when the ledger already marks the wap `post` URL of this
        thread as a bad page (error/blocked/skipped). Used by PostPc to
        skip the PC twin without touching run.db or fetching anything."""
        wap = L.thread_url(fid, tid, 1, pc=False)
        try:
            rows = ledger().rows(status='error', limit=None)
            rows += ledger().rows(status='blocked', limit=None)
            rows += ledger().rows(status='skipped', limit=None)
        except Exception:
            return False
        return any(r.get('url') == wap for r in rows)

    def _record(self, url, kind, source, found_in, fid=None, tid=None,
                page=None, status=None):
        if not DISCOVER:
            return False
        extra = {'page': int(page)} if page is not None else None
        if kind in ('forum', 'forum_pc') and page is None:
            m = re.search(r'forum-\d+-(\d+)\.html', url)
            if m:
                extra = {'page': int(m.group(1))}
        row = {'url': url, 'kind': kind, 'source': source, 'found_in': found_in,
               'fid': fid, 'tid': tid,
               'status': status or ('queued' if _follow_now() else 'new'),
               'extra': json.dumps(extra, ensure_ascii=False) if extra else None}
        return ledger().add_many([row]) > 0

    async def _get(self, url, is_media=False):
        if is_media:
            await _pace_host(_host_of(url), MEDIA_WAIT)
        else:
            await _pace(WAIT)
        # qwarc 0.2's Item.fetch() has NO `timeout` parameter (it hardcodes a
        # 60s aiohttp timeout) — passing one raises TypeError and qwarc marks
        # the item STATUS_ERROR (seen 2026-12-25: 42 img2 media items failed
        # with `fetch() got an unexpected keyword argument 'timeout'`).
        # img2 is a TCP black hole on HK01 anyway: limit=2 in the handler
        # (60s x 2 = ~2min) then abort; everything else 5 tries.
        try:
            return await self.fetch(url, responseHandler=_make_handler(self))
        except TypeError as e:
            # an unexpected fetch() signature/type error must NOT become an
            # item failure (qwarc would mark it ERROR): degrade instead —
            # record the URL in the ledger and treat it as no-response so
            # the caller path (retry/abort) applies.
            self.logger.warning('fetch TypeError for %s: %r (degraded)', url, e)
            self._bad = True
            self._bad_reasons.append('typeerror: %r (%s)' % (e, url))
            return None, ()

    async def _read(self, response):
        if response is None:
            return ''
        try:
            return _decode(await response.read())
        except Exception:
            return ''

    # -- discovery helpers ------------------------------------------------
    def _discover_post(self, fid, tid, found_in, source):
        if not (fid and tid):
            return
        self._record(L.thread_url(fid, tid, 1, pc=False), 'post', source,
                     found_in, fid=fid, tid=tid)
        self._record(L.thread_url(fid, tid, 1, pc=True), 'post_pc', source,
                     found_in, fid=fid, tid=tid)
        if _follow_now():
            # qwarc 0.2's add_subitem does issubclass(itemClassOrType, Item)
            # unconditionally → a str raises TypeError; pass the class.
            self.add_subitem(Post, '%s:%s' % (fid, tid))
            self.add_subitem(PostPc, '%s:%s' % (fid, tid))

    def _discover_forum(self, fid, page, found_in, source, pc_twin=True):
        if not (fid and page):
            return
        self._record(L.forum_url(fid, page, pc=False), 'forum', source,
                     found_in, fid=fid, page=page)
        if pc_twin:
            self._record(L.forum_url(fid, page, pc=True), 'forum_pc', source,
                         found_in, fid=fid, page=page)
        if _follow_now():
            self.add_subitem(Forum, '%s:%s' % (fid, page))
            if pc_twin:
                self.add_subitem(ForumPc, '%s:%s' % (fid, page))

    def _discover_media(self, url, found_in, source='asset'):
        if not url:
            return
        # unified classification (js* .js/.css -> asset; everything else,
        # including img2's CSS tree, -> media)
        kind = 'asset' if L.url_kind(url) == 'asset' else 'media'
        self._record(url, kind, source, found_in)
        if _follow_now() and kind == 'media' and MEDIA_INLINE:
            self.add_subitem(Media, url)

    def _feed_asset(self, absu, found_in):
        if not _is_http(absu):
            return
        host = _host_of(absu)
        if host == 'go.cqmmgo.com' or L.is_asset_host(host):
            self._discover_media(absu, found_in, 'asset')
        else:
            self._record(absu, 'outlink', 'outlink', found_in)

    def _handle_assets(self, html, page_url, found_in=None):
        if not html:
            return
        src = found_in or page_url
        for m in re.finditer(r'<script[^>]+src="([^"]+\.js[^"]*)"', html):
            self._feed_asset(L.absolutize(m.group(1), page_url), src)
        for m in re.finditer(r'<link[^>]+href="([^"]+\.css[^"]*)"', html):
            self._feed_asset(L.absolutize(m.group(1), page_url), src)
        if page_url.lower().endswith('.css') or '.css?' in page_url.lower():
            for m in re.finditer(r'url\([\'"]?([^)\'"]+)[\'"]?\)', html):
                self._feed_asset(L.absolutize(m.group(1), page_url), src)
        for u in sorted(L.extract_media_urls(html)):
            self._discover_media(u, src)


# ------------------------------------------------------------------ forum
class Forum(CqItem):
    itemType = 'forum'

    async def process(self):
        self._set_headers(pc=False)
        fid, page = (self.itemValue.split(':', 1) + ['1'])[:2]
        url = L.forum_url(fid, page, pc=False)
        response, _ = await self._get(url)
        if response is None or response.status in (404, 410):
            ledger().set_status(url, 'skipped', 404 if response else None)
            return
        html = await self._read(response)
        st = response.status
        broken, reason = L.page_structure_broken('forum', html, '%s:%s' % (fid, page))
        if broken:
            self._abort(url, 'structure', reason)
            return
        tids = L.extract_tids(html)
        for tid, tfid in tids.items():
            self._discover_post(tfid, tid, url, 'list_page')
        # pagination / cross-board links
        cp = int(page) if page.isdigit() else 1
        for m in re.finditer(r'forum-(\d+)-(\d+)\.html', html):
            nfid, npage = m.group(1), m.group(2)
            if not npage.isdigit():
                continue
            np = int(npage)
            if nfid == fid and cp < np <= cp + 1:
                self._discover_forum(nfid, npage, url, 'next_page')
            elif nfid != fid:
                self._discover_forum(nfid, npage, url, 'cross_board')
        for m in re.finditer(r'newtag-thread-(\d+)-1', html):
            self._discover_post(fid, m.group(1), url, 'newtag')
        self._handle_assets(html, url)
        # completeness (lua finish_item): healthy list >=30 tids unless last
        if len(tids) < 30:
            nxt = 'forum-%s-%d.html' % (fid, cp + 1)
            if nxt in html and not self._bad:
                self._abort(url, 'structure', 'suspiciously few threads=%d' % len(tids))
                return
        ledger().mark_done(url, st)


class ForumPc(CqItem):
    itemType = 'forum_pc'

    async def process(self):
        self._set_headers(pc=True)
        fid, page = (self.itemValue.split(':', 1) + ['1'])[:2]
        url = L.forum_url(fid, page, pc=True)
        response, _ = await self._get(url)
        if response is None or response.status in (404, 410):
            ledger().set_status(url, 'skipped', 404 if response else None)
            return
        html = await self._read(response)
        st = response.status
        broken, reason = L.page_structure_broken('forum_pc', html, '%s:%s' % (fid, page))
        if broken:
            self._abort(url, 'structure', reason)
            return
        tids = L.extract_tids(html)
        for tid, tfid in tids.items():
            self._record(L.thread_url(tfid, tid, 1, pc=True), 'post_pc',
                         'list_page', url, fid=tfid, tid=tid)
            if _follow_now():
                self.add_subitem(PostPc, '%s:%s' % (tfid, tid))
        cp = int(page) if page.isdigit() else 1
        for m in re.finditer(r'forum-(\d+)-(\d+)\.html', html):
            nfid, npage = m.group(1), m.group(2)
            if nfid == fid and npage.isdigit() and cp < int(npage) <= cp + 1:
                self._discover_forum(nfid, npage, url, 'next_page', pc_twin=False)
            elif nfid != fid:
                self._discover_forum(nfid, npage, url, 'cross_board', pc_twin=False)
        for m in re.finditer(r'newtag-thread-(\d+)-1', html):
            self._discover_post(fid, m.group(1), url, 'newtag')
        self._handle_assets(html, url)
        ledger().mark_done(url, st)


# ------------------------------------------------------------------ post
class _PostBase(CqItem):
    PC = False

    async def _api_chains(self, fid, tid, mp, hard):
        """getThreadView sequences: perPage=15 (replay compatibility, page 1
        is the first request) and perPage=1000 (data completeness).

        * <= 15 comments (perPage=15 page 1 reports max_page=1): the
          perPage=1000 request is NOT needed — skip that sequence entirely
          (perPage=15 page 1 already covers the thread).
        * > 15 comments: fetch perPage=1000 from its own page 1; each
          sequence paginates by ITS OWN max_page (a 16..1000-comment thread
          has perPage=1000 max_page 1..2, not the perPage=15 one) — so no
          pointless perPage=1000 page 2+ requests.
        * chains stop at hard / an empty JSON page>1 (site 100-page cap)."""
        # --- perPage=15: page 1 first (decides everything else) ----------
        mp15 = None
        more15 = None
        u = L.threadview_api_url(fid, tid, 1, 15)
        r, _ = await self._get(u)
        if r is None:
            return mp
        body = await self._read(r)
        pi = L.extract_pageinfo(body)
        if 'max_page' in pi:
            mp15 = pi['max_page']
        # "is there more": start_index + per_page < count (no has_more flag)
        more15 = L.has_more_comments(body)
        if more15 is None and mp15 is not None:
            more15 = mp15 > 1
        # --- perPage=1000: only when comments exceed one 15-row page ------
        if more15:
            mp1000 = None
            r2, _ = await self._get(L.threadview_api_url(fid, tid, 1, 1000))
            if r2 is not None:
                body2 = await self._read(r2)
                pi2 = L.extract_pageinfo(body2)
                mp1000 = pi2.get('max_page')
                if mp1000:
                    cap = max(1, min(mp1000, hard))
                    for pg in range(2, cap + 1):
                        rp, _ = await self._get(
                            L.threadview_api_url(fid, tid, pg, 1000))
                        if rp is None:
                            break
                        if not L.extract_json_maxpage(await self._read(rp)):
                            break  # site cap: 82-byte empty JSON at page>1
        # --- perPage=15: remaining pages ----------------------------------
        if more15 and mp15 is not None:
            cap = max(1, min(mp15, hard))
            for pg in range(2, cap + 1):
                rp, _ = await self._get(L.threadview_api_url(fid, tid, pg, 15))
                if rp is None:
                    break
                if not L.extract_json_maxpage(await self._read(rp)):
                    break  # site cap: 82-byte empty JSON at page>1
        if mp15 and (mp is None or mp15 > mp):
            return mp15
        return mp

    async def _crawl_thread(self, fid, tid, html, page_url, mp):
        hard = _page_cap()
        # SSR remaining pages (path pagination, shape by PC/WAP)
        target = min(mp, hard) if mp else 1
        for p in range(2, target + 1):
            await self._get(L.thread_url(fid, tid, p, pc=self.PC))
        mp = await self._api_chains(fid, tid, mp, hard)
        # dataminer: industry hot threads (cross-board deep inventory)
        r, _ = await self._get(L.dataminer_url(tid))
        if r is not None:
            dbody = await self._read(r)
            for m in re.finditer(r'forum-(\d+)-thread-(\d+)-', dbody):
                self._discover_post(m.group(1), m.group(2), page_url, 'dataminer')
        # related threads (recommentedList etc.) — cross-board only (lua)
        for m in re.finditer(r'forum-(\d+)-thread-(\d+)-', html or ''):
            rfid, rtid = m.group(1), m.group(2)
            if rtid != tid and rfid != fid:
                self._discover_post(rfid, rtid, page_url, 'recommented')
        # author userinfo (anonymous API)
        m = (re.search(r'"uid"\s*:\s*"(\d+)"', html or '')
             or re.search(r'data-uid="(\d+)"', html or ''))
        if m and m.group(1) != '0':
            await self._get(L.userinfo_url(m.group(1)))
        self._handle_assets(html, page_url)


class Post(_PostBase):
    itemType = 'post'
    PC = False

    async def process(self):
        self._set_headers(pc=False)
        fid, tid = _fid_tid(self.itemValue)
        if not (fid and tid):
            return
        base_url = L.thread_url(fid, tid, 1, pc=False)
        response, _ = await self._get(base_url)
        if response is None or response.status in (404, 410):
            ledger().set_status(base_url, 'skipped', 404 if response else None)
            return
        html = await self._read(response)
        if L.is_thread_error_page(html):
            # wap-only THREAD_MSG marker: dead/reviewing thread. The handler
            # saw the marker and already skipped the WARC write; end the item
            # as ERROR (no API, no data-miner, no assets).
            self._abandon(base_url, 'structure', 'thread error page (THREAD_MSG)')
            return
        broken, reason = L.page_structure_broken('post', html, self.itemValue)
        if broken:
            self._abort(base_url, 'structure', reason)
            return
        mp = int(L.extract_maxpage(html) or L.extract_json_maxpage(html) or 0)
        await self._crawl_thread(fid, tid, html, base_url, mp)
        ledger().mark_done(base_url, response.status)


class PostPc(_PostBase):
    itemType = 'post_pc'
    PC = True

    async def process(self):
        self._set_headers(pc=True)
        fid, tid = _fid_tid(self.itemValue)
        if not (fid and tid):
            return
        base_url = L.thread_url(fid, tid, 1, pc=True)
        # skip the PC twin when the wap run already marked this thread a bad
        # page (ledger-only check, no run.db writes, no request made)
        if self._thread_sibling_abandoned(fid, tid):
            self._abandon(base_url, 'structure',
                          'wap thread marked bad (see post URL)')
            return
        response, _ = await self._get(base_url)
        if response is None or response.status in (404, 410):
            ledger().set_status(base_url, 'skipped', 404 if response else None)
            return
        html = await self._read(response)
        broken, reason = L.page_structure_broken('post_pc', html, self.itemValue)
        if broken:
            self._abort(base_url, 'structure', reason)
            return
        mp = int(L.extract_maxpage(html) or L.extract_json_maxpage(html) or 0)
        await self._crawl_thread(fid, tid, html, base_url, mp)
        ledger().mark_done(base_url, response.status)


# ------------------------------------------------------------------ media
class Media(CqItem):
    itemType = 'media'

    async def process(self):
        url = self.itemValue
        if IMG2_SKIP and 'img2.citysbs.com' in url.lower():
            # Deliberate skip, NOT a failure: no request, qwarc marks DONE,
            # ledger records 'skipped' (re-queueable).
            self._abort(url, 'skipped', 'img2 unreachable (TCP black hole); '
                        'skipped without requesting (CQMMGO_IMG2_SKIP=1)')
            return
        self._set_headers(pc=False)
        r, _ = await self._get(url, is_media=True)
        if r is None:
            return
        if r.status == 200:
            ledger().mark_done(url, 200)
        # 403/5xx handled by the handler (abort -> ledger blocked/error)


# ------------------------------------------------------------------ seeds
def load_seeds_from_urls_file():
    """Import URLS_FILE: each line -> ledger row (+ qwarc item when queued).
    Returns list of (itemType, itemValue) for generate()."""
    rows, items = [], []
    with open(URLS_FILE, 'r', encoding='utf-8', errors='replace') as f:
        for line in f:
            u = L.normalize_seed_line(line)
            if not u:
                continue
            fi = L.find_item(u)
            if fi is None:
                rows.append({'url': u, 'kind': 'outlink', 'source': 'seed_urls_file'})
                continue
            kind, val = fi
            if kind in ('forum', 'forum_pc'):
                fid, page = val.split(':', 1)
                rows.append({'url': u, 'kind': kind, 'source': 'seed_urls_file',
                             'fid': fid, 'status': 'queued',
                             'extra': json.dumps({'page': int(page)})})
                items.append((kind, val))
            elif kind in ('post', 'post_pc'):
                fid, tid = val.split(':', 1)
                rows.append({'url': u, 'kind': kind, 'source': 'seed_urls_file',
                             'fid': fid, 'tid': tid, 'status': 'queued'})
                items.append((kind, val))
            elif kind == 'media':
                rows.append({'url': u, 'kind': kind, 'source': 'seed_urls_file',
                             'status': 'queued'})
                items.append(('media', u))
            else:
                rows.append({'url': u, 'kind': kind, 'source': 'seed_urls_file'})
    if rows:
        ledger().add_many(rows)
    return items


def _urls_file_items(item_type):
    global _extra_seeds
    if _extra_seeds is None:
        _extra_seeds = []
        if URLS_FILE and os.path.exists(URLS_FILE):
            _extra_seeds = load_seeds_from_urls_file()
    return [v for k, v in _extra_seeds if k == item_type]


# generate(): seeds for a fresh database. (An existing items table keeps
# its state; qwarc's INSERT OR IGNORE dedupes anyway.)
def _gen_forums(cls):
    for fid in FIDS:
        yield '%s:1' % fid
    for v in _urls_file_items('forum'):
        yield v


def _gen_forums_pc(cls):
    for v in _urls_file_items('forum_pc'):
        yield v


def _gen_posts(cls):
    for v in _urls_file_items('post'):
        yield v


def _gen_posts_pc(cls):
    for v in _urls_file_items('post_pc'):
        yield v


def _gen_media(cls):
    for v in _urls_file_items('media'):
        yield v


Forum.generate = classmethod(_gen_forums)
ForumPc.generate = classmethod(_gen_forums_pc)
Post.generate = classmethod(_gen_posts)
PostPc.generate = classmethod(_gen_posts_pc)
Media.generate = classmethod(_gen_media)

_here = os.path.dirname(os.path.abspath(__file__))
# qwarc.utils.get_software_info is lru_cache'd on (specFile, specDependencies):
# SpecDependencies must be hashable, so `extra` must be a str/tuple, not a
# dict (a dict raises "unhashable type: 'dict'" when qwarc writes the warcinfo
# record at startup).  A JSON string stays readable in the WARC 'extra' field.
specDependencies = qwarc.utils.SpecDependencies(
    packages=(),
    files=(os.path.join(_here, 'cqmmgo_lib.py'), os.path.join(_here, 'urls_db.py')),
    # pacing knobs are recorded too, so each run's meta WARC alone describes
    # exactly how that round was crawled (dual-queue runs naturally differ:
    # the HTML process logs its WAIT=2, the media process its 1s pacing).
    # urls_file is deliberately relativised (basename when absolute) so the
    # meta WARC never exposes the host's directory layout.
    extra=json.dumps({'project': TRACKER_ID, 'discover': DISCOVER,
                      'discover_mode': DISCOVER_MODE, 'fids': FIDS,
                      'urls_file': (os.path.basename(URLS_FILE)
                                    if os.path.isabs(URLS_FILE) else URLS_FILE),
                      'wait': WAIT, 'media_wait': MEDIA_WAIT,
                      'media_inline': MEDIA_INLINE, 'img2_skip': IMG2_SKIP},
                     ensure_ascii=False),
)
