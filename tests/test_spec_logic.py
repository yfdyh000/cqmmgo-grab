"""Logic tests for cqmmgo_spec.py using a stub qwarc module (no network).

Run with: python tests/test_spec_logic.py
"""

import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

# --- stub qwarc before importing the spec --------------------------------
import types

qwarc = types.ModuleType('qwarc')
qwarc_const = types.ModuleType('qwarc.const')
qwarc_utils = types.ModuleType('qwarc.utils')

qwarc_const.ACTION_SUCCESS = 0
qwarc_const.ACTION_IGNORE = 1
qwarc_const.ACTION_RETRY = 2
qwarc_const.ACTION_FOLLOW_OR_SUCCESS = 3
qwarc_const.ACTION_RETRIES_EXCEEDED = 4


class _Item:
    _qwarc_itemClasses = []

    def __init_subclass__(cls, **kw):
        super().__init_subclass__()
        _Item._qwarc_itemClasses.append(cls)

    def __init__(self, value='', *a, **kw):
        self.itemValue = value
        self.headers = []
        self.subitems = []

    def add_subitem(self, t, v):
        # mirror real qwarc: issubclass() is called unconditionally, so a
        # plain string raises TypeError there — catch it in the stub too.
        if not issubclass(t, _Item):
            raise TypeError('add_subitem expects a class, got %r' % (t,))
        if t.itemType is None:
            raise RuntimeError('%r has no itemType' % (t,))
        self.subitems.append((t.itemType, v))


class _SpecDeps:
    def __init__(self, **kw):
        self.kw = kw


qwarc.Item = _Item
qwarc.utils = qwarc_utils
qwarc.const = qwarc_const
qwarc_utils.SpecDependencies = _SpecDeps

sys.modules['qwarc'] = qwarc
sys.modules['qwarc.const'] = qwarc_const
sys.modules['qwarc.utils'] = qwarc_utils

os.environ['CQMMGO_LEDGER'] = os.path.join(tempfile.mkdtemp(), 'urls.db')
os.environ['CQMMGO_WAIT'] = '0'
os.environ['CQMMGO_MEDIA_WAIT'] = '0'
os.environ['CQMMGO_MEDIA_RETRY'] = '0'
os.environ['CQMMGO_LEDGER'] = os.environ['CQMMGO_LEDGER']

import cqmmgo_spec as S  # noqa: E402


class _Resp:
    def __init__(self, status, headers=None, body=b''):
        self.status = status
        self.headers = headers or {}
        self._body = body

    async def read(self):
        return self._body


def run(coro):
    import asyncio
    return asyncio.get_event_loop().run_until_complete(coro)


def test_handler_actions():
    item = S.CqItem.__new__(S.CqItem)  # bypass qwarc __init__ signature
    item._net_fails = item._forbidden = item._server_fails = 0
    item._bad = False
    item._bad_reasons = []
    item.logger = type('L', (), {'warning': staticmethod(lambda *a: None)})()
    h = S._make_handler(item)

    async def go(url, status, headers=None):
        return await h(url, 1, _Resp(status, headers), None)

    # 200 -> SUCCESS + write
    assert run(go('https://go.cqmmgo.com/wap/forum-5-1.html', 200)) == (0, True)
    # 302 with location -> FOLLOW + write
    assert run(go('https://go.cqmmgo.com/x', 302, {'Location': '/wap/forum-5-1.html'})) == (3, True)
    # 302 to login -> IGNORE + no write, item marked bad
    item._bad = False
    assert run(go('https://go.cqmmgo.com/x', 302, {'Location': 'https://go.cqmmgo.com/login'})) == (1, False)
    assert item._bad
    # 404 -> IGNORE + write (recorded)
    item._bad = False
    assert run(go('https://go.cqmmgo.com/wap/forum-9-99999.html', 404)) == (1, True)
    # img2 403 -> IGNORE no write, bad
    item._forbidden = 0
    assert run(go('https://img2.citysbs.com/css/x.css', 403)) == (1, False)
    assert item._bad


def test_handler_retries():
    item = S.CqItem.__new__(S.CqItem)
    item._net_fails = item._forbidden = item._server_fails = 0
    item._bad = False
    item._bad_reasons = []
    item.logger = type('L', (), {'warning': staticmethod(lambda *a: None)})()
    h = S._make_handler(item)

    # keep the retry tests fast: patch the module-level backoff/retry bases
    orig_bs, orig_mr, orig_mw = S.L.backoff_seconds, S.MEDIA_RETRY, S.MEDIA_WAIT

    async def go_none(url):
        return await h(url, 1, None, Exception('conn'))

    try:
        S.L.backoff_seconds = lambda step: 0
        S.MEDIA_RETRY = 0
        # media network error: below limit -> RETRY; at limit -> RETRIES_EXCEEDED
        url = 'http://att3.citysbs.com/a.jpg'
        a = run(go_none(url))
        assert a == (2, False), a
        for _ in range(10):
            a = run(go_none(url))
        assert a == (4, False), a
    finally:
        S.L.backoff_seconds, S.MEDIA_RETRY, S.MEDIA_WAIT = orig_bs, orig_mr, orig_mw


def test_generate_seeds_from_fids_and_urls_file():
    with tempfile.TemporaryDirectory() as d:
        uf = os.path.join(d, 'urls.txt')
        with open(uf, 'w', encoding='utf-8') as f:
            f.write('# comment\n')
            f.write('https://go.cqmmgo.com/wap/forum-5-thread-9-1-1-1.html\n')
            f.write('https://go.cqmmgo.com/forum-5-thread-9-1-1.html\n')
            f.write('http://att3.citysbs.com/chongqing/x.jpg\n')
            f.write('https://go.cqmmgo.com/wap/forum-5-2.html\n')
            f.write('https://example.com/out\n')
        S.FIDS = ['148']
        S.URLS_FILE = uf
        S._extra_seeds = None
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        assert list(S.Forum.generate()) == ['148:1', '5:2']
        assert list(S.ForumPc.generate()) == []
        assert list(S.Post.generate()) == ['5:9']
        assert list(S.PostPc.generate()) == ['5:9']
        assert list(S.Media.generate()) == ['http://att3.citysbs.com/chongqing/x.jpg']
        # ledger rows: outlink recorded too
        db = S.ledger()
        assert db.count(kind='post') == 1
        assert db.count(kind='post_pc') == 1
        assert db.count(kind='outlink') == 1
        assert db.count(kind='media') == 1
        assert db.count(kind='forum') == 1


def test_api_chains_perpage_policy():
    """perPage=15 page 1 first; <=15 comments (max_page=1) -> skip the
    perPage=1000 sequence entirely; >15 -> perPage=1000 paginated by its own
    max_page (no page 2 when its own max_page is 1)."""
    import json

    def body(mp, seq):
        # realistic page_info: count/per_page/start_index/max_page all str
        count = (mp - 1) * seq + 1 if mp else 0
        return json.dumps({'res': {'page_info': {
            'per_page': str(seq), 'current_page': '1', 'count': str(count),
            'max_page': str(mp), 'start_index': '0', 'items': []}}}).encode()

    async def run_case(mp15, mp1000):
        item = S.Post.__new__(S.Post)
        item._net_fails = item._forbidden = item._server_fails = 0
        item._bad = False
        item._bad_reasons = []
        item.calls = []

        async def fake_get(url, is_media=False):
            item.calls.append(url)
            seq = 1000 if 'perPage=1000' in url else 15
            pg = int(url.split('page=')[1].split('&')[0])
            mp = mp15 if seq == 15 else mp1000
            return _Resp(200, {}, body(mp, seq)), None

        item._get = fake_get
        mp = await item._api_chains('5', '9', 1, 100)
        return item.calls, mp

    # <=15 comments: only perPage=15 page 1, no perPage=1000 at all
    calls, mp = run(run_case(1, 1))
    assert len(calls) == 1 and 'page=1&perPage=15' in calls[0], calls
    assert mp == 1
    # 16..1000 comments: perPage=1000 page1 only (its own mp=1) + 15 p1..p2
    calls, mp = run(run_case(2, 1))
    p1000 = [c for c in calls if 'perPage=1000' in c]
    p15 = [c for c in calls if 'perPage=15' in c]
    assert len(p1000) == 1 and 'page=1' in p1000[0], p1000
    assert len(p15) == 2, p15
    # >1000 comments: perPage=1000 follows its own max_page
    calls, mp = run(run_case(3, 2))
    p1000 = [c for c in calls if 'perPage=1000' in c]
    p15 = [c for c in calls if 'perPage=15' in c]
    assert len(p1000) == 2, p1000
    assert len(p15) == 3, p15


def test_img2_fast_fail_and_ledger_record():
    """img2 network failures: 1 retry then RETRIES_EXCEEDED (2 attempts, not
    MEDIA_MAX_TRIES=5); the URL is still recorded in the ledger (blocked).
    Non-img2 media keeps the normal limit."""
    item = S.CqItem.__new__(S.CqItem)
    item._net_fails = item._forbidden = item._server_fails = 0
    item._bad = False
    item._bad_reasons = []
    item.logger = type('L', (), {'warning': staticmethod(lambda *a: None)})()
    h = S._make_handler(item)
    orig_bs, orig_mr = S.L.backoff_seconds, S.MEDIA_RETRY
    orig_ledger, orig_path = S._ledger, S.LEDGER_PATH
    with tempfile.TemporaryDirectory() as d:
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        try:
            S.L.backoff_seconds = lambda step: 0
            S.MEDIA_RETRY = 0
            url = 'https://img2.citysbs.com/css/0.8.11.38/wap/quanzi/style.css?v=1'

            async def go_none(u):
                return await h(u, 1, None, TimeoutError())

            assert S.ledger().count(url=url) == 0
            a = run(go_none(url))
            assert a == (2, False), a      # 1st failure -> retry
            a = run(go_none(url))
            assert a == (4, False), a      # 2nd failure -> give up (1 retry)
            assert item._bad
            # recorded in ledger even though it was never discovered before
            assert S.ledger().count(url=url) == 1
            assert S.ledger().count(url=url, status='blocked') == 1
            # img2 CSS is media (low priority), not asset
            assert S.L.url_kind(url) == 'media'
            assert S.L.url_kind('https://js2.citysbs.com/0.8.11.38/forum/AM.js') == 'asset'
        finally:
            S.L.backoff_seconds, S.MEDIA_RETRY = orig_bs, orig_mr
            S._ledger, S.LEDGER_PATH = orig_ledger, orig_path


def test_media_img2_skip_is_not_a_failure():
    """CQMMGO_IMG2_SKIP=1 (default, 2026-12-25): Media.process must NOT
    request img2 (every request costs the full 60s x 2 timeouts on this
    black-hole host).  It records the URL as ledger 'skipped' — a deliberate
    skip, re-queueable — and returns normally, so qwarc marks the item DONE
    (never ERROR).  With the switch off, img2 is requested again."""
    orig_ledger, orig_path = S._ledger, S.LEDGER_PATH
    orig_skip = S.IMG2_SKIP
    with tempfile.TemporaryDirectory() as d:
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        try:
            url = 'https://img2.citysbs.com/img/0.8.11.38/forum/common/dot.gif'
            S.IMG2_SKIP = True
            item = S.Media(url)
            calls = []

            async def no_get(u, is_media=False):
                calls.append(u)
                raise AssertionError('_get called for img2 while skipping')

            item._get = no_get
            run(item.process())
            assert calls == []
            assert S.ledger().count(url=url) == 1
            assert S.ledger().count(url=url, status='skipped') == 1

            # switch off -> img2 is requested again (normal media path)
            S.IMG2_SKIP = False
            item2 = S.Media(url)
            calls2 = []

            async def fake_get(u, is_media=False):
                calls2.append(u)
                return None, ()

            item2._get = fake_get
            run(item2.process())
            assert calls2 == [url]
        finally:
            S._ledger, S.LEDGER_PATH = orig_ledger, orig_path
            S.IMG2_SKIP = orig_skip


def test_has_more_comments_and_pageinfo():
    s = '{"page_info":{"per_page":"15","count":"2760","start_index":"0","max_page":"184"}}'
    assert S.L.extract_pageinfo(s) == {'count': 2760, 'per_page': 15,
                                       'start_index': 0, 'max_page': 184}
    assert S.L.has_more_comments(s) is True
    s2 = '{"page_info":{"per_page":"15","count":"15","start_index":"0","max_page":"1"}}'
    assert S.L.extract_pageinfo(s2)['count'] == 15
    assert S.L.has_more_comments(s2) is False
    s3 = '{"page_info":{"per_page":"15","count":"2000","start_index":"1995","max_page":"134"}}'
    assert S.L.has_more_comments(s3) is False
    assert S.L.has_more_comments('') is None


def test_discover_mode():
    S.DISCOVER_MODE = 'ledger'
    S.FOLLOW_TIDS = False
    assert S._follow_now() is False
    S.DISCOVER_MODE = 'follow'
    assert S._follow_now() is True


_THREAD_ERROR_HTML = (
    '<html><head></head><body>'
    '<script>window.__NUXT__=function(){return{d:{THREAD_MSG:"出错了呀！"}}}'
    '</script></body></html>'
)


_THREAD_GONE_HTML = (
    '<html><body><script>window.__NUXT__=function(){return{data:[{showThread:a,'
    'THREAD_MSG:"帖子迷路找不到了，去看其他帖~ (2060002)"}],'
    'threadComment:1,maxPage:1}};</script></body></html>'
)


def test_thread_error_page_markers():
    """THREAD_MSG is the wap-only error placeholder (2026-12-25 observation:
    wap page returned 200 with this marker while the PC twin stayed 503;
    a non-existent tid returns 200 with the same THREAD_MSG shape)."""
    assert S.L.is_thread_error_page(_THREAD_ERROR_HTML) is True
    assert S.L.is_thread_error_page('<html>normal threadComment</html>') is False
    # deleted / not-found thread (observed live 2026-12-25 with a bogus tid)
    assert S.L.is_thread_error_page(_THREAD_GONE_HTML) is True
    # it carries the SSR floor markers, so page_structure_broken must flag
    # it as broken BEFORE the floor check would call it healthy
    broken, reason = S.L.page_structure_broken('post', _THREAD_ERROR_HTML, '5:9')
    assert broken is True and 'THREAD_MSG' in reason, (broken, reason)
    broken, reason = S.L.page_structure_broken('post', _THREAD_GONE_HTML, '5:9')
    assert broken is True and 'THREAD_MSG' in reason, (broken, reason)
    # the same HTML skeleton without the marker is still healthy
    okay = '<html><script>threadComment</script></html>'
    assert S.L.page_structure_broken('post', okay, '5:9') == (False, '')


def test_handler_thread_error_skips_warc():
    """A 200 wap thread page carrying THREAD_MSG makes the handler return
    writeToWarc=False, so the error page never enters the WARC."""
    item = S.CqItem.__new__(S.CqItem)
    item._net_fails = item._forbidden = item._server_fails = 0
    item._bad = False
    item._bad_reasons = []
    item.logger = type('L', (), {'warning': staticmethod(lambda *a: None)})()
    h = S._make_handler(item)

    async def go(url, body):
        return await h(url, 1, _Resp(200, {}, body), None)

    # THREAD_MSG page -> SUCCESS but writeToWarc=False
    a = run(go('https://go.cqmmgo.com/wap/forum-222-thread-93621397552121350-1-1-1.html',
               _THREAD_ERROR_HTML.encode('utf-8')))
    assert a == (0, False), a
    assert item._bad
    # ordinary page -> SUCCESS + write
    item._bad = False
    a = run(go('https://go.cqmmgo.com/wap/forum-222-thread-1-1-1-1.html',
               b'<html>threadComment</html>'))
    assert a == (0, True), a


def test_post_error_page_abandoned_as_error():
    """Post.process on a THREAD_MSG page raises ItemAbandoned (qwarc turns
    that into STATUS_ERROR, not DONE) and records the ledger as error."""
    orig_ledger, orig_path = S._ledger, S.LEDGER_PATH
    with tempfile.TemporaryDirectory() as d:
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        try:
            item = S.Post.__new__(S.Post)
            item.itemValue = '222:777'
            item._net_fails = item._forbidden = item._server_fails = 0
            item._bad = False
            item._bad_reasons = []

            async def fake_get(url, is_media=False):
                return _Resp(200, {}, _THREAD_ERROR_HTML.encode('utf-8')), None

            item._get = fake_get
            try:
                run(item.process())
                raise AssertionError('expected ItemAbandoned')
            except S.ItemAbandoned as e:
                assert 'THREAD_MSG' in str(e)
            assert item._bad
            wap_url = S.L.thread_url('222', '777', 1, pc=False)
            assert S.ledger().count(url=wap_url, status='error') == 1
            assert S.ledger().count(url=wap_url) == 1
        finally:
            S._ledger, S.LEDGER_PATH = orig_ledger, orig_path


def test_post_pc_skips_when_wap_marked_bad():
    """PostPc sees the wap url marked error in the ledger and raises
    ItemAbandoned WITHOUT making any request."""
    orig_ledger, orig_path = S._ledger, S.LEDGER_PATH
    with tempfile.TemporaryDirectory() as d:
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        try:
            wap_url = S.L.thread_url('222', '777', 1, pc=False)
            S.ledger().add(wap_url, 'post', source='test', status='error')
            item = S.PostPc.__new__(S.PostPc)
            item.itemValue = '222:777'
            item._net_fails = item._forbidden = item._server_fails = 0
            item._bad = False
            item._bad_reasons = []
            called = []

            async def fake_get(url, is_media=False):
                called.append(url)
                raise AssertionError('must not fetch when wap is bad')

            item._get = fake_get
            try:
                run(item.process())
                raise AssertionError('expected ItemAbandoned')
            except S.ItemAbandoned:
                pass
            assert called == [], called
            pc_url = S.L.thread_url('222', '777', 1, pc=True)
            assert S.ledger().count(url=pc_url, status='error') == 1
            # a healthy thread must NOT be skipped
            ok_wap = S.L.thread_url('222', '888', 1, pc=False)
            S.ledger().add(ok_wap, 'post', source='test', status='done')
            assert item._thread_sibling_abandoned('222', '888') is False
            assert item._thread_sibling_abandoned('222', '777') is True
        finally:
            S._ledger, S.LEDGER_PATH = orig_ledger, orig_path


def test_get_typeerror_degrades_instead_of_item_error():
    """qwarc 0.2 fetch() has no timeout kwarg: a TypeError from fetch() must
    degrade to (None, ()) and NOT bubble up (which would make qwarc mark the
    item STATUS_ERROR).  Also asserts _get no longer passes timeout=..."""
    import inspect
    src = inspect.getsource(S.CqItem._get)
    assert 'timeout=' not in src, 'timeout kwarg was removed (qwarc 0.2 lacks it)'

    item = S.PostPc.__new__(S.PostPc)
    item._net_fails = item._forbidden = item._server_fails = 0
    item._bad = False
    item._bad_reasons = []
    item.logger = type('L', (), {'warning': staticmethod(lambda *a: None)})()

    async def boom(*a, **kw):
        raise TypeError("fetch() got an unexpected keyword argument 'timeout'")

    item.fetch = boom
    orig_wait = S.WAIT
    S.WAIT = 0
    try:
        r, hist = run(item._get('https://img2.citysbs.com/x.gif'))
    finally:
        S.WAIT = orig_wait
    assert r is None and hist == (), (r, hist)
    assert item._bad
    assert any('typeerror' in x.lower() for x in item._bad_reasons), item._bad_reasons


def test_media_inline_switch():
    """Dual-queue mode (2026-12-26): with CQMMGO_MEDIA_INLINE=0 the HTML
    qwarc run records a media discovery in the ledger but does NOT add it
    as a subitem, so the post queue is never blocked by media items.
    With the default (inline=1) the subitem is added as before."""
    orig_ledger, orig_path = S._ledger, S.LEDGER_PATH
    orig_inline, orig_mode = S.MEDIA_INLINE, S.DISCOVER_MODE
    with tempfile.TemporaryDirectory() as d:
        S.LEDGER_PATH = os.path.join(d, 'urls.db')
        S._ledger = None
        try:
            S.DISCOVER_MODE = 'follow'
            url = 'https://att3.citysbs.com/chongqing/2026/01/x.jpg'
            item = S.Post('5:9')
            subs = []
            item.add_subitem = lambda t, v: subs.append((t, v))

            S.MEDIA_INLINE = True
            item._discover_media(url, 'post:5:9', source='post')
            assert subs == [(S.Media, url)], subs
            assert S.ledger().count(url=url, status='queued') == 1

            S.MEDIA_INLINE = False
            url2 = 'https://att3.citysbs.com/chongqing/2026/01/y.jpg'
            item._discover_media(url2, 'post:5:9', source='post')
            assert subs == [(S.Media, url)], subs          # no new subitem
            assert S.ledger().count(url=url2, status='queued') == 1
            assert S.L.url_kind(url2) == 'media'
        finally:
            S._ledger, S.LEDGER_PATH = orig_ledger, orig_path
            S.MEDIA_INLINE, S.DISCOVER_MODE = orig_inline, orig_mode


if __name__ == '__main__':
    tests = [(k, v) for k, v in sorted(globals().items())
             if k.startswith('test_') and callable(v)]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print('ok', name)
        except Exception as e:
            failed += 1
            import traceback
            traceback.print_exc()
            print('FAIL', name, '->', repr(e))
    print('%d/%d passed' % (len(tests) - failed, len(tests)))
    sys.exit(1 if failed else 0)
