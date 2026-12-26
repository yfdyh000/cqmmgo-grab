"""cqmmgo site logic for the qwarc port.

Pure functions translated from cqmmgo.lua (seesaw/grab version, 2026-12-24)
so they can be unit-tested without qwarc installed (Python 3.7+; qwarc itself
requires 3.7/3.8 on Linux).

Sources (cqmmgo.lua):
  is_asset_host / is_media_url      -> media classification
  page_structure_broken             -> structure completeness (content+pager)
  extract_tids / extract_maxpage    -> list page honesty
  absolutize / extract_media_urls   -> asset discovery
  find_item / allowed               -> URL -> item mapping + gate
  backoff_seconds                   -> client-side exponential backoff
"""

import re
from urllib.parse import urljoin, urlsplit

SITE = 'https://go.cqmmgo.com'

# Marker cookie from the site's own safeRedirect JS (hard-coded constant,
# 365 days; verified against pipeline.py:522). cqmmgo.lua does not embed it
# (the wget pipeline supplied it); only PC classes send it (wap never does).
MARKER_COOKIE = '_Z3nY0d4C_=37XgPK9h'

# User agents copied verbatim from pipeline.py (L425 / L556).
MOBILE_UA = 'Mozilla/5.0 (Android 17; Mobile; rv:160.0) Gecko/160.0 Firefox/160.0'
DESKTOP_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:148.0) Gecko/20100101 Firefox/148.0'

MAX_THREAD_PAGES = 100
# THREAD_MSG is the site's wap-only thread error placeholder (Nuxt SSR state,
# `data:[{showThread:a,THREAD_MSG:"..."}]`).  Seen 2026-12-25:
#   THREAD_MSG:"出错了呀！"                              (reviewing/error)
#   THREAD_MSG:"帖子迷路找不到了，去看其他帖~ (2060002)"  (deleted/not found)
# Both pages are HTTP 200 and still carry the SSR skeleton (threadComment /
# maxPage), so the floor-marker structure check alone calls them healthy.
# The PC twin has no such marker (503 for reviewing / 404 for deleted).
# Such a thread is treated as a bad page: not archived, no API/PC follow-up.
THREAD_ERROR_RE = re.compile(r'THREAD_MSG:\s*"')
MAX_403_RETRIES = 3
MEDIA_MAX_TRIES = 5
MAIN_SITE_MAX_TRIES = 10
OTHER_MAX_TRIES = 9
LOCAL_PAGES = 1
BACKOFF_BASE = 5
BACKOFF_CAP = 600


def is_asset_host(host):
    """site-owned *.citysbs.com subdomain families (lua is_asset_host).
    Accepts either a bare subdomain label ('js2', 'att3', 'i3') or a full
    host ('js2.citysbs.com'): the lua matcher operated on the label before
    '.citysbs.com'."""
    if not host:
        return False
    host = host.lower()
    if host.endswith('.citysbs.com'):
        host = host[:-len('.citysbs.com')]
    return bool(
        re.match(r'^att[^/]*$', host)
        or re.match(r'^img[^/]*$', host)
        or re.match(r'^avatar[^/]*$', host)
        or re.match(r'^i\d*$', host)
        or re.match(r'^general', host)
        or re.match(r'^js[^/]*$', host)
    )


def is_media_url(url):
    """lua is_media_url: everything on att*/avatar*/js*/img* is media;
    i%d*/general need a media extension; anything else is not."""
    lower = url.lower()
    m = re.match(r'^https?://([^/]+)/', lower)
    if not m:
        return False
    host = m.group(1)
    if re.match(r'^(att|avatar|js|img)', host):
        return True
    if re.match(r'^i\d*\.citysbs\.com$', host) or re.match(r'^general', host):
        pm = re.match(r'^https?://[^/]+/(.+)$', lower)
        if pm and re.search(r'\.(jpe?g|png|gif|webp|mp4)$', pm.group(1)):
            return True
    return False


def is_thread_error_page(html):
    """True when a thread page (wap) is the site's THREAD_MSG error
    placeholder (reviewing / deleted / not found). Such a page carries the
    SSR skeleton (threadComment / maxPage) so the structure check alone
    would call it healthy."""
    return bool(THREAD_ERROR_RE.search(html or ''))


def page_structure_broken(item_type, html, item_value):
    """lua page_structure_broken (2026-12-19 directive): healthy page must
    carry BOTH its content area AND pager area; missing either = captcha /
    risk-control / degraded page. Returns (broken: bool, reason: str)."""
    if not html:
        return True, 'empty response'
    if 'threadViewAfter100Page' in html or 'loadCaptcha' in html:
        return True, 'captcha challenge page'
    if item_type in ('forum', 'forum_pc'):
        tids = len(re.findall(r'forum-\d+-thread-\d+-', html))
        if tids == 0:
            return True, 'list page has no thread links (content area missing)'
        list_fid = (item_value or '').split(':', 1)[0]
        pager_links = 0
        if list_fid.isdigit():
            pager_links = len(re.findall(r'forum-%s-\d+\.html' % list_fid, html))
        if tids >= 10 and pager_links < 2:
            return True, 'multi-page list missing pager area'
        return False, ''
    if item_type in ('post', 'post_pc'):
        if is_thread_error_page(html):
            return True, 'thread error page (THREAD_MSG)'
        # floor markers: wap SSR embeds threadComment / max_page / maxPage;
        # PC thread pages (verified 2026-12-25 on the live site + fixtures)
        # carry floor posts as `data-floor="f-N"` / `itemprop="post"` /
        # `J_headerFloor` and NO maxPage at all.
        has_floors = ('threadComment' in html or '"max_page"' in html
                      or 'maxPage' in html or 'data-floor=' in html
                      or 'itemprop="post"' in html or 'J_headerFloor' in html)
        if not has_floors:
            return True, 'thread page has no floor data (content+pager missing)'
        return False, ''
    return False, ''


def extract_tids(html):
    """lua extract_tids: returns {tid: fid} (strings, never ints — tids can
    exceed 2**53; keep as strings everywhere)."""
    tids = {}
    for fid, tid in re.findall(r'forum-(\d+)-thread-(\d+)-', html or ''):
        tids[tid] = fid
    return tids


def extract_maxpage(html):
    """lua extract_maxpage. Prefers JSON page_info.max_page, falls back to
    SSR shapes; '0' normalizes to None (safe unknown path)."""
    html = html or ''
    m = re.search(r'"max_page"\s*:\s*"(\d+)"', html)
    if not m:
        m = re.search(r'threadComment[^}]*maxPage"\s*:\s*"(\d+)"', html)
    if not m:
        m = re.search(r'data-maxPage="(\d+)"', html)
    if not m:
        return None
    if m.group(1) == '0':
        return None
    return m.group(1)


def extract_json_maxpage(text):
    """API JSON variant (lua getThreadView branch): allows quoted or bare."""
    text = text or ''
    m = re.search(r'"max_page"\s*:\s*"(\d+)"', text)
    if not m:
        m = re.search(r'"max_page"\s*:\s*(\d+)', text)
    return m.group(1) if m else None


def extract_pageinfo(text):
    """Extract getThreadView page_info fields as ints:
    {'count': n, 'per_page': n, 'start_index': n, 'max_page': n} (missing
    keys omitted).  The API has no has_more/is_end flag; "is there more" is
    start_index + per_page < count (same as max_page > current_page)."""
    text = text or ''
    out = {}
    for key in ('count', 'per_page', 'start_index', 'max_page'):
        m = re.search(r'"%s"\s*:\s*"?(\d+)"?' % key, text)
        if m:
            out[key] = int(m.group(1))
    return out


def has_more_comments(text):
    """True if the getThreadView JSON page reports further comment pages
    (start_index + per_page < count); False when at/after the last page.
    Returns None when the page_info fields are absent (abnormal body)."""
    pi = extract_pageinfo(text)
    if 'count' not in pi or 'per_page' not in pi:
        return None
    start = pi.get('start_index', 0)
    return start + pi['per_page'] < pi['count']


def absolutize(ref, base_url):
    """lua absolutize: relative asset reference -> absolute URL (None if the
    base has no host)."""
    if re.match(r'^https?://', ref) or ref.startswith('//'):
        return ref
    m = re.match(r'^(https?://[^/]+)/', base_url)
    if not m:
        return None
    base_root = m.group(1) + '/'
    if ref.startswith('/'):
        return base_root + ref[1:]
    # dir-relative: strip the last path segment of base_url
    m2 = re.match(r'^(https?://[^/]+/.*/)[^/]*$', base_url)
    if m2:
        p = ref[2:] if ref.startswith('./') else ref
        return m2.group(1) + p
    return base_root + ref


def extract_media_urls(html):
    """lua extract_media_urls: normalizes \\u002F + protocol-relative // and
    returns a set of media URLs (att*/avatar*/i*/general/js*/img*)."""
    urls = set()
    if not html:
        return urls
    norm = html.replace('\\u002F', '/').replace('"//', '"https://')
    # URL char class: no whitespace/quotes/brackets AND no backslash (live
    # pages contain img urls ending in `\\` inside JSON-escaped strings, e.g.
    # `...jpg\\\\"` — the backslash is an escape artifact, not part of the url).
    _U = r'[^\s"\'<>)\\]'
    for prefix in ('att', 'avatar', r'i\d*', 'general', 'js'):
        for m in re.finditer(
            r'https?://%s%s*\.citysbs\.com/%s+' % (prefix, _U, _U), norm
        ):
            if is_media_url(m.group(0)):
                urls.add(m.group(0))
        for m in re.finditer(
            r'//%s%s*\.citysbs\.com/%s+' % (prefix, _U, _U), norm
        ):
            u = 'https:' + m.group(0)
            if is_media_url(u):
                urls.add(u)
    for m in re.finditer(r'https?://img%s*\.citysbs\.com/%s+' % (_U, _U), norm):
        if is_media_url(m.group(0)):
            urls.add(m.group(0))
    for m in re.finditer(r'//img%s*\.citysbs\.com/%s+' % (_U, _U), norm):
        u = 'https:' + m.group(0)
        if is_media_url(u):
            urls.add(u)
    return urls


def _is_http_url(s):
    return re.match(r'^https?://', s) is not None


def find_item(url):
    """URL -> (itemType, itemValue) or None.

    Unlike the lua original (where the running mode decided post vs
    post_pc), the qwarc port makes post and post_pc distinct item types by
    URL SHAPE: /wap/... -> post, /... (PC) -> post_pc.

    itemValue formats:
      forum / forum_pc : '<fid>:<page>'
      post / post_pc   : '<fid>:<tid>'
      media            : full URL
    """
    m = re.match(r'^https?://go\.cqmmgo\.com/wap/forum-(\d+)-(\d+)\.html$', url)
    if m:
        return 'forum', '%s:%s' % (m.group(1), m.group(2))
    m = re.match(r'^https?://go\.cqmmgo\.com/forum-(\d+)-(\d+)\.html$', url)
    if m:
        return 'forum_pc', '%s:%s' % (m.group(1), m.group(2))
    m = re.match(r'^https?://go\.cqmmgo\.com/wap/forum-(\d+)-thread-(\d+)-', url)
    if m:
        return 'post', '%s:%s' % (m.group(1), m.group(2))
    m = re.match(r'^https?://go\.cqmmgo\.com/forum-(\d+)-thread-(\d+)-', url)
    if m:
        return 'post_pc', '%s:%s' % (m.group(1), m.group(2))
    m = re.match(r'^https?://go\.cqmmgo\.com/safeRedirect_v?2?\.htm\?URL=(.+)$', url)
    if m:
        from urllib.parse import unquote
        inner = unquote(m.group(1))
        m2 = re.match(r'^https?://go\.cqmmgo\.com/forum-(\d+)-thread-(\d+)-', inner)
        if m2:
            return 'post_pc', '%s:%s' % (m2.group(1), m2.group(2))
    if is_media_url(url):
        return 'media', url
    return None


def is_api_endpoint(url):
    lower = url.lower()
    return (
        'getthreadview' in lower
        or 'getallseelistfromdataminerforwap' in lower
        or 'getuserinfobyuids' in lower
    )


def allowed(url):
    """lua allowed() gate (non-item-scoped version: the item-name check is
    handled by the caller, which knows its current item). Returns
    (ok: bool, outlink: bool)."""
    lower = url.lower()
    if is_api_endpoint(url):
        return True, False
    m = re.match(r'^https?://([^/]+)/', lower)
    asset_host = m.group(1) if m else None
    if asset_host and (asset_host == 'go.cqmmgo.com' or is_asset_host(asset_host)) and (
        lower.endswith('.js') or re.search(r'\.css', lower)
    ):
        return True, False
    if (
        asset_host
        and is_asset_host(asset_host)
        and re.search(r'\.(jpe?g|png|gif|webp|mp4)$', lower)
    ):
        return True, False
    for pat in (
        r'^https?://go\.cqmmgo\.com/login',
        r'^https?://go\.cqmmgo\.com/user/profile',
        r'^https?://go\.cqmmgo\.com/mip',
        r'^https?://go\.cqmmgo\.com/archiver',
        r'^https?://go\.cqmmgo\.com/attachment',
    ):
        if re.search(pat, lower):
            return False, False
    if find_item(url) is not None:
        # other item's URLs: caller decides
        return True, False
    if not re.match(r'^https?://go\.cqmmgo\.com/', lower):
        return False, True  # outlink for the urls ledger
    return False, True  # same-host unmapped URL -> outlink ledger


def backoff_seconds(step):
    """lua backoff_seconds: 5 * 2^(step-1), capped at 600."""
    if step < 1:
        step = 1
    s = BACKOFF_BASE * (2 ** (step - 1))
    return int(min(s, BACKOFF_CAP))


# ---------------------------------------------------------------- URL builders
def forum_url(fid, page, pc=False):
    if pc:
        return '%s/forum-%s-%s.html' % (SITE, fid, page)
    return '%s/wap/forum-%s-%s.html' % (SITE, fid, page)


def thread_url(fid, tid, page=1, pc=False):
    if pc:
        return '%s/forum-%s-thread-%s-%s-1.html' % (SITE, fid, tid, page)
    return '%s/wap/forum-%s-thread-%s-%s-1-1.html' % (SITE, fid, tid, page)


def threadview_api_url(fid, tid, page, per_page):
    return (
        '%s/api/app/getThreadView?bid=%s&fid=%s&tid=%s&page=%s&perPage=%s'
        '&uid=0&nextDate=0&authorUid=0&sortBy=0&showType=0&SOURCE=browser'
        % (SITE, fid, fid, tid, page, per_page)
    )


def dataminer_url(tid):
    return (
        '%s/api/recommend/getAllSeeListFromDataminerForWap?cityName=chongqing'
        '&tid=%s&SOURCE=browser' % (SITE, tid)
    )


def userinfo_url(uid):
    return '%s/api/user/getUserInfoByUids?uids=%s&SOURCE=browser' % (SITE, uid)


def url_kind(url):
    """Map a URL to a ledger 'kind'. Returns None if unrecognized."""
    fi = find_item(url)
    if fi is not None and fi[0] != 'media':
        return fi[0]
    if fi is not None and fi[0] == 'media':
        if _is_http_url(url):
            host = urlsplit(url).netloc.lower()
            path = urlsplit(url).path.lower()
            # Only js* hosts' .js/.css are high-priority assets.  img2's
            # CSS tree (img2.citysbs.com/css/...) is a media item (low
            # priority) — img2 is unreachable / deny-by-ip anyway.
            if host.startswith('js') and path.endswith(('.js', '.css')):
                return 'asset'
        return 'media'
    if _is_http_url(url):
        return 'outlink'
    return None


def normalize_seed_line(line):
    """A URL-list line -> stripped URL (ignore blanks/comments)."""
    line = line.strip()
    if not line or line.startswith('#'):
        return None
    if line.startswith('//'):
        line = 'https:' + line
    return line
