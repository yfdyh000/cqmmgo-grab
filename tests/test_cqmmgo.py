"""Tests for the cqmmgo qwarc port pure logic.

Runs on any Python with pytest (or plain `python -m unittest`-style main at
the bottom). Fixture-free parts use synthetic snippets; real WARC/HTML
fixtures are optional (skipped when absent — point CQMMGO_FIXTURES or
CQMMGO_HTML_FIXTURES at a directory with the captured files if you have them).
"""

import gzip
import io
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import cqmmgo_lib as L
from urls_db import UrlsDB
import warc_validate as W

FIXTURE_DIR = os.environ.get('CQMMGO_FIXTURES', r'/tmp/cqtest')


# ------------------------------------------------------------ lib: parsing
def test_find_item_types():
    assert L.find_item('https://go.cqmmgo.com/wap/forum-5-3.html') == ('forum', '5:3')
    assert L.find_item('https://go.cqmmgo.com/forum-5-3.html') == ('forum_pc', '5:3')
    assert L.find_item('https://go.cqmmgo.com/wap/forum-5-thread-175901327818956970-2-1-1.html') == \
        ('post', '5:175901327818956970')
    # tid must stay a string: 19 digits beyond 2**53
    kind, val = L.find_item('https://go.cqmmgo.com/forum-5-thread-175901327818956970-1-1.html')
    assert kind == 'post_pc' and isinstance(val, str) and val == '5:175901327818956970'
    assert L.find_item('http://att3.citysbs.com/x/y.jpg') == ('media', 'http://att3.citysbs.com/x/y.jpg')
    assert L.find_item('https://js2.citysbs.com/thread/62af986.js') == \
        ('media', 'https://js2.citysbs.com/thread/62af986.js')
    assert L.find_item('https://go.cqmmgo.com/some/other') is None


def test_media_classification():
    assert L.is_media_url('https://js2.citysbs.com/thread/62af986.js')
    assert L.is_media_url('http://att3.citysbs.com/chongqing/x.jpg')
    assert L.is_media_url('http://attv1.citysbs.com/chongqing/x.mp4')
    assert L.is_media_url('https://avatar2.citysbs.com/b/6/x.jpg')
    assert L.is_media_url('https://img2.citysbs.com/img/0.7.8.50/css/forum.css')
    assert not L.is_media_url('https://general.citysbs.com/api/html')  # no media ext
    assert L.is_media_url('https://general.citysbs.com/pic/x.png')
    assert L.is_asset_host('js2.citysbs.com') and L.is_asset_host('att3.citysbs.com')
    assert not L.is_asset_host('go.cqmmgo.com')


def test_is_media_extension_required():
    assert L.is_media_url('https://i3.citysbs.com/a.jpg')
    assert not L.is_media_url('https://i3.citysbs.com/a.html')


def test_extract_tids_and_maxpage():
    html = '<a href="/wap/forum-5-thread-123-1-1-1.html">x</a> forum-7-thread-456-2-1-1.html'
    tids = L.extract_tids(html)
    assert tids == {'123': '5', '456': '7'}
    assert L.extract_maxpage('{"max_page":"3"}') == '3'
    assert L.extract_maxpage('<div data-maxPage="12"></div>') == '12'
    assert L.extract_maxpage('"max_page":"0"') is None
    assert L.extract_maxpage('nothing') is None
    assert L.extract_json_maxpage('{"page_info":{"max_page":"276"}}') == '276'
    assert L.extract_json_maxpage('{"page_info":{"max_page":5}}') == '5'


def test_structure_broken():
    # captcha / risk-control pages are always broken
    for t, html, v in [
        ('forum', '', '5:1'),
        ('forum', 'threadViewAfter100Page', '5:1'),
        ('post', 'loadCaptcha("sbs","x")', '5:1'),
        ('forum', 'no links here', '5:1'),
        ('post', '<div>nothing</div>', '5:1'),
    ]:
        ok, _ = L.page_structure_broken(t, html, v)
        assert ok, (t, html)
    # healthy forum list: >=10 tids + >=2 pager links for same fid
    _tl = '<a href="forum-5-thread-%d-1-1-1.html">t</a>'
    list_html = ''.join(_tl % i for i in range(12))
    list_html += 'forum-5-1.html forum-5-2.html'
    assert L.page_structure_broken('forum', list_html, '5:1') == (False, ''), \
        L.page_structure_broken('forum', list_html, '5:1')
    # multi-page list with only 1 pager link -> broken
    one_pager = ''.join('forum-5-thread-%d-1-1-1.html' % i for i in range(12)) + 'forum-5-2.html'
    ok, _ = L.page_structure_broken('forum', one_pager, '5:1')
    assert ok
    # small list (single page) is fine with no pager
    small = 'forum-5-thread-1-1-1.html forum-5-thread-2-1-1-1.html'
    assert L.page_structure_broken('forum', small, '5:1')[0] is False
    # post ok when floor data present
    assert L.page_structure_broken('post', '<div threadComment>', '5:1') == (False, '')
    assert L.page_structure_broken('post_pc', 'maxPage: 3', '5:1') == (False, '')


def test_allowed_gate():
    assert L.allowed('https://go.cqmmgo.com/api/app/getThreadView?bid=5')[0]
    assert L.allowed('https://go.cqmmgo.com/wap/forum-5-3.html')[0]
    assert L.allowed('https://go.cqmmgo.com/login')[0] is False
    assert L.allowed('https://go.cqmmgo.com/user/profile-1')[0] is False
    assert L.allowed('https://go.cqmmgo.com/mip/foo')[0] is False
    ok, outlink = L.allowed('https://example.com/x')
    assert ok is False and outlink is True


def test_backoff():
    assert [L.backoff_seconds(i) for i in range(1, 10)] == \
        [5, 10, 20, 40, 80, 160, 320, 600, 600]
    assert L.backoff_seconds(0) == 5


def test_absolutize_and_media_extract():
    assert L.absolutize('/lib/x.js', 'https://go.cqmmgo.com/wap/page') == 'https://go.cqmmgo.com/lib/x.js'
    assert L.absolutize('./x.png', 'https://a.com/d/e/page.html') == 'https://a.com/d/e/x.png'
    assert L.absolutize('img/x.png', 'https://a.com/d/e/page.html') == 'https://a.com/d/e/img/x.png'
    assert L.absolutize('https://x.com/a.js', 'https://a.com/') == 'https://x.com/a.js'
    html = r'<img src="http:\u002F\u002Fatt3.citysbs.com/a/b.jpg"> <script src="//js2.citysbs.com/t.js"></script>'
    urls = L.extract_media_urls(html)
    assert 'http://att3.citysbs.com/a/b.jpg' in urls
    assert 'https://js2.citysbs.com/t.js' in urls
    # JSON-escaped url ending in backslash must not keep the trailing '\\'
    html2 = r'{"pic":"http:\u002F\u002Fatt2.citysbs.com\u002Fx\u002Fy.jpg\\"}'
    m = L.extract_media_urls(html2)
    assert 'http://att2.citysbs.com/x/y.jpg' in m
    assert all(not u.endswith('\\') for u in m)


def test_url_builders():
    assert L.threadview_api_url('5', '123', 2, 1000).endswith(
        'page=2&perPage=1000&uid=0&nextDate=0&authorUid=0&sortBy=0&showType=0&SOURCE=browser')
    assert 'tid=123' in L.dataminer_url('123')
    assert L.forum_url('5', '3') == 'https://go.cqmmgo.com/wap/forum-5-3.html'
    assert L.forum_url('5', '3', pc=True) == 'https://go.cqmmgo.com/forum-5-3.html'
    assert L.thread_url('5', '7', 2, pc=True) == 'https://go.cqmmgo.com/forum-5-thread-7-2-1.html'


# ------------------------------------------------------------ urls.db
def test_ledger_add_and_dedupe():
    with tempfile.TemporaryDirectory() as d:
        db = UrlsDB(os.path.join(d, 'urls.db'))
        assert db.add('https://go.cqmmgo.com/wap/forum-5-1.html', 'forum',
                      source='list_page', found_in='https://x', fid='5',
                      extra='{"page": 1}') is True
        assert db.add('https://go.cqmmgo.com/wap/forum-5-1.html', 'forum',
                      source='list_page', found_in='https://y', fid='5') is False
        assert db.count() == 1
        r = db.rows()[0]
        assert r['source'] == 'list_page' and r['found_in'] == 'https://x'
        # first provenance kept (INSERT OR IGNORE); last_seen updated
        db.set_status('https://go.cqmmgo.com/wap/forum-5-1.html', 'done', 200)
        assert db.rows()[0]['status'] == 'done'
        assert db.rows()[0]['http_code'] == 200
        # add_many with outlink + post
        n = db.add_many([
            {'url': 'https://example.com/a', 'kind': 'outlink', 'source': 'outlink'},
            {'url': 'https://go.cqmmgo.com/wap/forum-5-thread-9-1-1-1.html',
             'kind': 'post', 'source': 'list_page', 'fid': '5', 'tid': '9'},
        ])
        assert n == 2 and db.count() == 3
        assert db.count(kind='post', status='new') == 1
        items = db.export_items(status='done')
        assert items == ['forum:5:1']


def test_export_items():
    with tempfile.TemporaryDirectory() as d:
        db = UrlsDB(os.path.join(d, 'urls.db'))
        db.add('https://go.cqmmgo.com/wap/forum-5-2.html', 'forum', fid='5',
               extra='{"page": 2}')
        db.add('https://go.cqmmgo.com/wap/forum-5-thread-9-1-1-1.html', 'post',
               fid='5', tid='9')
        db.add('http://att3.citysbs.com/x.jpg', 'media')
        # url_kind: only js* hosts' .js/.css -> asset; img2's CSS tree is media
        assert L.url_kind('https://js2.citysbs.com/0.8.11.38/forum/AM.js?v=1') == 'asset'
        assert L.url_kind('https://img2.citysbs.com/css/wap/style.css') == 'media'
        assert L.url_kind('http://att3.citysbs.com/x.jpg') == 'media'
        # export: asset rows -> media item; order asset -> html -> media
        db.add('https://js2.citysbs.com/0.8.11.38/forum/AM.js?v=1', 'asset')
        db.add('https://img2.citysbs.com/css/wap/style.css', 'media')
        db.add('http://att3.citysbs.com/y.jpg', 'media')
        items = db.export_items()
        # asset first (mapped to media itemType), then html, then media (incl.
        # img2 css, same low priority as images)
        assert items[0].startswith('media:https://js2.citysbs.com/'), items
        assert 'forum:5:2' in items and 'post:5:9' in items, items
        assert items.index('post:5:9') < items.index('media:https://img2.citysbs.com/css/wap/style.css')
        assert items.index('post:5:9') < items.index('media:http://att3.citysbs.com/y.jpg')
        # count(url=...)
        assert db.count(url='https://js2.citysbs.com/0.8.11.38/forum/AM.js?v=1') == 1
        assert db.count(url='https://nope.example/x') == 0
        assert 'forum:5:2' in items and 'post:5:9' in items, items
        assert items.index('post:5:9') < items.index('media:http://att3.citysbs.com/y.jpg')
        assert items.index('forum:5:2') < items.index('media:http://att3.citysbs.com/y.jpg')
        assert set(items) == {
            'media:https://js2.citysbs.com/0.8.11.38/forum/AM.js?v=1',
            'media:https://img2.citysbs.com/css/wap/style.css',
            'forum:5:2', 'post:5:9',
            'media:http://att3.citysbs.com/x.jpg',
            'media:http://att3.citysbs.com/y.jpg'}, items


# ------------------------------------------------------------ warc validator
def _make_warc_gz(records):
    """records: list of (header_dict, block bytes). Returns gz bytes with a
    single gzip member per record (qwarc style) and correct digests."""
    import hashlib
    import base64

    def b32(data):
        return base64.b32encode(hashlib.sha1(data).digest()).decode()

    out = io.BytesIO()
    for h, block in records:
        hdr = dict(h)
        if 'WARC-Block-Digest' not in hdr:
            hdr['WARC-Block-Digest'] = 'sha1:' + b32(block)
        if 'WARC-Payload-Digest' not in hdr and 'application/http' in hdr.get('Content-Type', ''):
            hend = block.find(b'\r\n\r\n')
            hdr['WARC-Payload-Digest'] = 'sha1:' + b32(block[hend + 4:] if hend >= 0 else b'')
        hdr['Content-Length'] = str(len(block))
        lines = ['WARC/1.1']
        for k, v in hdr.items():
            lines.append('%s: %s' % (k, v))
        raw = ('\r\n'.join(lines) + '\r\n\r\n').encode() + block + b'\r\n\r\n'
        out.write(gzip.compress(raw, 9, mtime=0))
    return out.getvalue()


def _resp_block():
    return (b'HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 5\r\n\r\nhello')


def _req_block():
    return b'GET /x HTTP/1.1\r\nHost: go.cqmmgo.com\r\n\r\n'


def _base_records():
    rec_id = '<urn:uuid:11111111-1111-1111-1111-111111111111>'
    return [
        ({'WARC-Type': 'request', 'WARC-Record-ID': rec_id, 'WARC-Target-URI': 'https://go.cqmmgo.com/x',
          'WARC-Date': '2026-12-25T00:00:00Z', 'Content-Type': 'application/http; msgtype=request'},
         _req_block()),
        ({'WARC-Type': 'response', 'WARC-Record-ID': '<urn:uuid:22222222-2222-2222-2222-222222222222>',
          'WARC-Target-URI': 'https://go.cqmmgo.com/x', 'WARC-Date': '2026-12-25T00:00:00Z',
          'Content-Type': 'application/http; msgtype=response', 'WARC-Concurrent-To': rec_id},
         _resp_block()),
    ]


def _write(tmp, data, name='t.warc.gz'):
    p = os.path.join(tmp, name)
    with open(p, 'wb') as f:
        f.write(data)
    return p


def test_warc_validator_good_and_broken():
    with tempfile.TemporaryDirectory() as d:
        p = _write(d, _make_warc_gz(_base_records()))
        ok, errs, st = W.validate_warc(p)
        assert ok, errs
        assert st['requests'] == 1 and st['responses'] == 1
        # truncated file -> invalid
        data = open(p, 'rb').read()
        p2 = _write(d, data[:len(data) // 2], 'trunc.warc.gz')
        ok2, errs2, _ = W.validate_warc(p2)
        assert not ok2 and errs2
        # corrupt block digest -> invalid
        recs = _base_records()
        recs[0][0]['WARC-Block-Digest'] = 'sha1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'
        p3 = _write(d, _make_warc_gz(recs), 'bad.warc.gz')
        ok3, errs3, _ = W.validate_warc(p3)
        assert not ok3 and any('digest' in e for e in errs3)
        # dangling WARC-Concurrent-To -> invalid
        recs = _base_records()
        recs[1][0]['WARC-Concurrent-To'] = '<urn:uuid:99999999-9999-9999-9999-999999999999>'
        p4 = _write(d, _make_warc_gz(recs), 'dangle.warc.gz')
        ok4, errs4, _ = W.validate_warc(p4)
        assert not ok4 and any('Concurrent' in e for e in errs4)


# ----------------------------------------------- real-site HTML fixtures
# Real pages captured from the live site (2026-12-24, GBK bytes) live in
# CQMMGO_FIXTURES or the local temp dir; skipped when absent.
_REAL_DIRS = [os.environ.get('CQMMGO_HTML_FIXTURES', ''),
              os.environ.get('CQMMGO_FIXTURES', ''), r'/tmp/cqtest']


def _read_real(name, enc='gbk'):
    for d in _REAL_DIRS:
        if not d:
            continue
        p = os.path.join(d, name)
        if os.path.exists(p):
            return open(p, 'rb').read().decode(enc, 'replace')
    return None


def test_real_thread_fixtures():
    for name, kind, value, want_mp, want_min_tids in [
        ('p173.html', 'post', '17:175901327818956970', '173', 20),
        ('pc148_1.html', 'post_pc', '148:1', '500', 20),
        ('pc148_2.html', 'post_pc', '148:1', '500', 20),
    ]:
        html = _read_real(name)
        if html is None:
            continue
        ok, reason = L.page_structure_broken(kind, html, value)
        assert (not ok), (name, reason)
        assert L.extract_maxpage(html) == want_mp, (name, L.extract_maxpage(html))
        assert len(L.extract_tids(html)) >= want_min_tids, name
        media = L.extract_media_urls(html)
        assert len(media) > 10 and all(L.is_media_url(u) for u in media), name
    p173 = _read_real('p173.html')
    if p173:
        import re
        m = (re.search(r'"uid"\s*:\s*"(\d+)"', p173)
             or re.search(r'data-uid="(\d+)"', p173))
        assert m and m.group(1).isdigit(), 'no author uid found in p173 fixture'


def test_real_forum_list_fixture():
    # wap_home.html is the wap HOME page (cross-board threads, no pager):
    # it yields tids but is not a single-board list — the pager check is
    # per-fid, and 314's home links appear once per board card, so this
    # fixture is NOT used for the broken assertion; it validates tid
    # extraction and maxpage absence only.
    html = _read_real('wap_home.html')
    if html is None:
        return
    assert L.extract_maxpage(html) is None
    tids = L.extract_tids(html)
    assert len(tids) >= 20 and '71651797381603780' in tids


def test_real_forum_pc_fixture():
    html = _read_real('pc148_1.html')
    if html is None:
        return
    ok, reason = L.page_structure_broken('forum_pc', html, '148:1')
    assert not ok, reason
    tids = L.extract_tids(html)
    assert len(tids) >= 30


def test_warc_validator_real_fixture_if_present():
    import glob
    files = sorted(glob.glob(os.path.join(FIXTURE_DIR, '*.warc.gz'))) + \
        sorted(glob.glob(os.path.join(os.path.dirname(HERE), '..', '..', '..',
                                      'warc_samples', '*.warc.gz')))
    if not files:
        return  # skipped: no fixtures
    for p in files[:2]:
        ok, errs, st = W.validate_warc(p)
        assert ok, (p, errs[:3])


# ------------------------------------------------------------ watcher_upload
def test_watcher_manifest_terminal_states():
    import json
    import watcher_upload as WU
    with tempfile.TemporaryDirectory() as d:
        rows = [
            {'file': 'bad.warc.gz', 'valid': False, 'uploaded': False,
             'verified': False},
            {'file': 'ok.warc.gz', 'valid': True, 'uploaded': True,
             'verified': True},
            {'file': 'failed.warc.gz', 'valid': True, 'uploaded': False,
             'verified': False},
            {'file': 'unverified.warc.gz', 'valid': True, 'uploaded': True,
             'verified': False},
        ]
        with open(os.path.join(d, WU.MANIFEST), 'w', encoding='utf-8') as f:
            for r in rows:
                f.write(json.dumps(r) + '\n')
        done = WU._load_manifest(d)
        # only invalid + fully uploaded/verified rows are terminal
        assert done == {'bad.warc.gz', 'ok.warc.gz'}, done


def test_watcher_upload_env_presence_only():
    import watcher_upload as WU
    # only checks presence of keys, never prints values; ignore any real
    # ia.ini on the machine by stubbing the candidate config paths
    orig = WU._ia_config_candidates
    WU._ia_config_candidates = lambda: []
    try:
        os.environ.pop('IA_ACCESS_KEY_ID', None)
        os.environ.pop('IA_SECRET_ACCESS_KEY', None)
        tools, missing = WU._check_upload_env()
        assert any('credentials' in m for m in missing)
        os.environ['IA_ACCESS_KEY_ID'] = 'x'
        os.environ['IA_SECRET_ACCESS_KEY'] = 'y'
        try:
            tools, missing = WU._check_upload_env()
            assert not any('credentials' in m for m in missing)
        finally:
            os.environ.pop('IA_ACCESS_KEY_ID', None)
            os.environ.pop('IA_SECRET_ACCESS_KEY', None)
    finally:
        WU._ia_config_candidates = orig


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
            print('FAIL', name, '->', repr(e))
    print('%d/%d passed' % (len(tests) - failed, len(tests)))
    sys.exit(1 if failed else 0)
