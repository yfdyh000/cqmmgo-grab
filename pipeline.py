# encoding=utf8
import base64
from distutils.version import StrictVersion
import datetime
import gzip
import hashlib
import os
import re
import shutil
import socket
import subprocess
import sys
import time

if sys.version_info[0] < 3:
    from urllib import unquote
else:
    from urllib.parse import unquote

import seesaw
from seesaw.config import realize, NumberConfigValue
from seesaw.externalprocess import WgetDownload
from seesaw.item import ItemInterpolation, ItemValue
from seesaw.pipeline import Pipeline
from seesaw.project import Project
from seesaw.task import SimpleTask, LimitConcurrent
from seesaw.tracker import GetItemFromTracker, PrepareStatsForTracker, \
    UploadWithTracker, SendDoneToTracker
from seesaw.util import find_executable

if StrictVersion(seesaw.__version__) < StrictVersion('0.8.5'):
    raise Exception('This pipeline needs seesaw version 0.8.5 or higher.')


###########################################################################
# Find a useful Wget+AT executable.
#
# WGET_AT will be set to the first path that
# 1. does not crash with --version, and
# 2. prints the required version string

class HigherVersion:
    def __init__(self, expression, min_version):
        self._expression = re.compile(expression)
        self._min_version = min_version

    def search(self, text):
        for result in self._expression.findall(text):
            if result >= self._min_version:
                print('Found version {}.'.format(result))
                return True


WGET_AT = find_executable(
    'Wget+AT',
    HigherVersion(
        r'(GNU Wget 1\.[0-9]{2}\.[0-9]{1}-at\.[0-9]{8}\.[0-9]{2})[^0-9a-zA-Z\.-_]',
        # the build actually smoke-tested for this project (LESSONS §六);
        # raise further when adopting newer flags (DoT etc.)
        'GNU Wget 1.21.3-at.20261126.02'
    ),
    [
        './wget-at',
        '/home/warrior/data/wget-at-nss'
    ]
)

if not WGET_AT:
    raise Exception('No usable Wget+At found.')


###########################################################################
# The version number of this pipeline definition.
#
# Update this each time you make a non-cosmetic change.
# It will be added to the WARC files and reported to the tracker.
VERSION = '20261218.05'
TRACKER_ID = 'cqmmgo'
# Production tracker; override with CQMMGO_TRACKER_HOST for local simulated
# runs (e.g. http://127.0.0.1 when running inside the tracker host).
TRACKER_HOST = os.getenv('CQMMGO_TRACKER_HOST', 'legacy-api.arpa.li')
MULTI_ITEM_SIZE = 20


###########################################################################
# This section defines project-specific tasks.
#
# Simple tasks (tasks that do not need any concurrency) are based on the
# SimpleTask class and have a process(item) method that is called for
# each item.
class CheckIP(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'CheckIP')
        self._counter = 0

    def process(self, item):
        # NEW for 2014! Check if we are behind firewall/proxy

        if self._counter <= 0:
            item.log_output('Checking IP address.')
            ip_set = set()

            ip_set.add(socket.gethostbyname('twitter.com'))
            ip_set.add(socket.gethostbyname('youtube.com'))
            ip_set.add(socket.gethostbyname('microsoft.com'))
            ip_set.add(socket.gethostbyname('archiveteam.org'))

            if len(ip_set) != 4:
                item.log_output('Got IP addresses: {0}'.format(ip_set))
                item.log_output(
                    'Are you behind a firewall/proxy? That is a big no-no!')
                raise Exception(
                    'Are you behind a firewall/proxy? That is a big no-no!')

        # Check only occasionally
        if self._counter <= 0:
            self._counter = 10
        else:
            self._counter -= 1


class PrepareDirectories(SimpleTask):
    def __init__(self, warc_prefix):
        SimpleTask.__init__(self, 'PrepareDirectories')
        self.warc_prefix = warc_prefix

    def process(self, item):
        item_name = item['item_name']
        item_name_hash = hashlib.sha1(item_name.encode('utf8')).hexdigest()
        escaped_item_name = item_name_hash
        dirname = '/'.join((item['data_dir'], escaped_item_name))

        if os.path.isdir(dirname):
            shutil.rmtree(dirname)

        os.makedirs(dirname)

        item['item_dir'] = dirname
        item['warc_file_base'] = '-'.join([
            self.warc_prefix,
            item_name_hash,
            time.strftime('%Y%m%d-%H%M%S')
        ])

        open('%(item_dir)s/%(warc_file_base)s.warc.gz' % item, 'w').close()


class CheckIntegrity(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'CheckIntegrity')

    def process(self, item):
        # both runs are validated with equal standing; the -pc WARC
        # only exists when the batch had PC items (MaybeWgetDownloadPc)
        self._check_gz(item, '%(item_dir)s/%(warc_file_base)s.warc.gz' % item)
        pc_path = '%(item_dir)s/%(warc_file_base)s-pc.warc.gz' % item
        if os.path.isfile(pc_path):
            self._check_gz(item, pc_path)

    def _check_gz(self, item, path):
        # experimental, first use
        seen_digests = set()
        total = 0
        chunksize = 1024 ** 2
        with gzip.open(path, 'rb') as f:
            d = f.readline()
            while True:
                while b'\r\n\r\n' not in d:
                    chunk = f.readline()
                    if not chunk:
                        raise Exception('Incomplete WARC headers.')
                    d += chunk
                warc_headers_raw = d.split(b'\r\n\r\n', 1)[0]
                warc_headers = {}
                for header in warc_headers_raw.split(b'\r\n'):
                    if b': ' not in header:
                        continue
                    k, v = header.split(b': ', 1)
                    warc_headers[str(k, 'utf8')] = v
                item.log_output('Checking {} {}.'.format(
                    str(warc_headers['WARC-Type'], 'utf8'),
                    str(warc_headers['WARC-Record-ID'], 'utf8')
                ))
                d = b''
                block_digest = hashlib.sha1()
                has_payload = 'WARC-Payload-Digest' in warc_headers \
                    and warc_headers['WARC-Type'] != b'revisit' \
                    and warc_headers['WARC-Payload-Digest'] != warc_headers['WARC-Block-Digest'] # for now
                if warc_headers['WARC-Type'] == b'revisit':
                    assert warc_headers['WARC-Payload-Digest'] in seen_digests
                payload_digest = None
                data = b''
                chunked = False
                length = None
                content_length = int(warc_headers['Content-Length'])
                for i in range(0, content_length, chunksize):
                    d = f.read(min(chunksize, content_length-i))
                    if len(d) != min(chunksize, content_length-i):
                        raise Exception('Incomplete WARC record.')
                    if has_payload:
                        if payload_digest is None:
                            data += d
                            if b'\r\n\r\n' in data:
                                http_headers_raw, data = data.split(b'\r\n\r\n', 1)
                                payload_digest = hashlib.sha1()
                                if b'transfer-encoding: ' in http_headers_raw.lower():
                                    chunked = b'transfer-encoding: chunked' in http_headers_raw.lower()
                                    has_payload = chunked
                                if not chunked:
                                    payload_digest.update(data)
                                    data = b''
                        elif chunked:
                            data += d
                        else:
                            payload_digest.update(d)
                        if chunked:
                            while length != -1:
                                if length is None:
                                    if b'\r\n' not in data:
                                        break
                                    line, data = data.split(b'\r\n', 1)
                                    length = int(line.split(b';', 1)[0], 16)
                                    if length < 0:
                                        raise Exception('Invalid chunked payload.')
                                    if length == 0:
                                        length = -1
                                        break
                                if length > 0:
                                    chunk = data[:length]
                                    payload_digest.update(chunk)
                                    length -= len(chunk)
                                    data = data[len(chunk):]
                                    if length > 0:
                                        break
                                if len(data) < 2:
                                    break
                                if data[:2] != b'\r\n':
                                    raise Exception('Invalid chunked payload.')
                                data = data[2:]
                                length = None
                            if length == -1:
                                data = b''
                    block_digest.update(d)
                block_digest = b'sha1:' + base64.b32encode(block_digest.digest())
                if block_digest != warc_headers['WARC-Block-Digest']:
                    raise Exception('Block digests do not match. Got {}, expected {}.'
                                    .format(block_digest, warc_headers['WARC-Block-Digest']))
                if chunked and length != -1:
                    raise Exception('Incomplete chunked payload.')
                if has_payload:
                    if payload_digest is None:
                        # only happens when the HTTP response headers alone
                        # exceed the accumulation window: malformed host
                        raise Exception('Payload digest never initialized '
                                        '(oversized/malformed HTTP headers?).')
                    payload_digest = b'sha1:' + base64.b32encode(payload_digest.digest())
                    if payload_digest != warc_headers['WARC-Payload-Digest']:
                        raise Exception('Payload digests do not match. Got {}, expected {}.'
                                        .format(payload_digest, warc_headers['WARC-Payload-Digest']))
                    seen_digests.add(payload_digest)
                if f.read(4) != b'\r\n\r\n':
                    raise Exception('Invalid WARC separator.')
                d = f.readline()
                if not d:
                    break


class MoveFiles(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'MoveFiles')

    def process(self, item):
        os.rename('%(item_dir)s/%(warc_file_base)s.warc.gz' % item,
              '%(data_dir)s/%(warc_file_base)s.warc.gz' % item)
        pc_path = '%(item_dir)s/%(warc_file_base)s-pc.warc.gz' % item
        if os.path.isfile(pc_path):
            os.rename(pc_path,
                  '%(data_dir)s/%(warc_file_base)s-pc.warc.gz' % item)

        shutil.rmtree('%(item_dir)s' % item)


def normalize_string(s):
    while True:
        temp = unquote(s).strip().lower()
        if temp == s:
            break
        s = temp
    return s


class SetBadUrls(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'SetBadUrls')

    def process(self, item):
        item['item_name_original'] = item['item_name']
        items = item['item_name'].split('\0')
        items_lower = [normalize_string(s) for s in items]
        # bad items come from both runs (the -pc run writes its own
        # file via its warc_file_base env; absent when it was a no-op)
        bad_paths = [
            '%(item_dir)s/%(warc_file_base)s_bad-items.txt' % item,
            '%(item_dir)s/%(warc_file_base)s-pc_bad-items.txt' % item,
        ]
        for bad_path in bad_paths:
            if not os.path.isfile(bad_path):
                continue
            with open(bad_path, 'r') as f:
                for s in {
                    normalize_string(s) for s in f
                }:
                    if s in items_lower:
                        index = items_lower.index(s)
                        item.log_output('Item {} is aborted.'.format(s))
                        items.pop(index)
                        items_lower.pop(index)
        item['item_name'] = '\0'.join(items)


class MaybeUploadWithTracker(UploadWithTracker):
    def enqueue(self, item):
        if len(item['item_name']) == 0:
            item.log_output('Skipping UploadWithTracker.')
            return self.complete_item(item)
        return super(MaybeUploadWithTracker, self).enqueue(item)


class MaybePcUploadWithTracker(UploadWithTracker):
    """Uploads only the -pc WARC; skips batches whose PC run was a
    no-op (no -pc file). Shares the rsync-thread limit with the main
    run (seesaw 0.10.3 LimitConcurrent counts PER INSTANCE — the same
    config name shares the panel value, NOT the counter; total
    concurrency can reach 2N)."""
    def enqueue(self, item):
        if len(item['item_name']) == 0:
            item.log_output('Skipping PC upload (whole batch aborted).')
            return self.complete_item(item)
        if not os.path.isfile('%(data_dir)s/%(warc_file_base)s-pc.warc.gz' % item):
            item.log_output('Skipping PC upload (no -pc WARC this batch).')
            return self.complete_item(item)
        return UploadWithTracker.enqueue(self, item)


class MaybeSendDoneToTracker(SendDoneToTracker):
    def enqueue(self, item):
        if len(item['item_name']) == 0:
            return self.complete_item(item)
        return super(MaybeSendDoneToTracker, self).enqueue(item)


def get_hash(filename):
    with open(filename, 'rb') as in_file:
        return hashlib.sha1(in_file.read()).hexdigest()


CWD = os.getcwd()
PIPELINE_SHA1 = get_hash(os.path.join(CWD, 'pipeline.py'))
LUA_SHA1 = get_hash(os.path.join(CWD, 'cqmmgo.lua'))


def stats_id_function(item):
    d = {
        'pipeline_hash': PIPELINE_SHA1,
        'lua_hash': LUA_SHA1,
        'python_version': sys.version,
    }

    return d


SITE = 'https://go.cqmmgo.com'


class WgetArgs(object):
    def realize(self, item):
        # Item types:
        #   forum:{fid}:page:{n}     wap forum list page (default path)
        #   forum_pc:{fid}:page:{n}  PC forum list page (comparison)
        #   post:{fid}:{tid}         wap thread detail (no cookie needed)
        #   post_pc:{tid}            PC thread detail (safeRedirect cookie gate)
        #   media:{hash}             CDN image (att2/att3.citysbs.com)
        # Item names are passed as item-name:// URLs and expanded by the
        # Lua script, which constructs the real URLs (including the
        # safeRedirect wrapper for PC items).

        wget_args = [
            WGET_AT,
            '-nv',
            '--no-hsts',
            '--host-lookups', 'dns',
            '--hosts-file', '/dev/null',
            '--resolvconf-file', '/dev/null',
            '--dns-servers', '1.1.1.1,1.0.0.1',
            '--reject-reserved-subnets',
            '--content-on-error',
            '--lua-script', 'cqmmgo.lua',
            '-o', ItemInterpolation('%(item_dir)s/wget.log'),
            '--output-document', ItemInterpolation('%(item_dir)s/wget.tmp'),
            # NOTE: --truncate-output crashes wget-lua 20261126.02 on large
            # pages; dropped. Lua reads page content via read_file() during
            # processing, truncation is not required.
            '-e', 'robots=off',
            '--recursive', '--level=inf',
            '--no-parent',
            '--page-requisites',
            '--timeout', '60',
            '--connect-timeout', '10',
            '--dns-timeout', '2',
            '--tries', 'inf',
            # wget-layer politeness pacing (0.5-1.5s per request, matches the
            # site's ~100 req/IP limit); lua only backs off on errors
            '--wait', '1', '--random-wait',
            '--span-hosts',
            '--waitretry', '30',
            '--warc-file', ItemInterpolation('%(item_dir)s/%(warc_file_base)s'),
            '--warc-header', 'operator: Archive Team',
            '--warc-header', 'x-wget-at-project-version: ' + VERSION,
            '--warc-header', 'x-wget-at-project-name: ' + TRACKER_ID,
            '--warc-dedup-url-agnostic',
            '--http-impersonate', 'firefox148-h1',
            # wap pages redirect desktop UAs to the PC version via
            # safeRedirect_v2; a mobile UA is required to get wap SSR.
            '--user-agent', 'Mozilla/5.0 (Android 17; Mobile; rv:160.0) '
                'Gecko/160.0 Firefox/160.0',
            '--header', 'Accept-Encoding: identity',
        ]

        # start URLs for the second (desktop-UA) run
        pc_start_urls = []

        for item_name in item['item_name'].split('\0'):
            wget_args.extend(['--warc-header', 'x-wget-at-project-item-name: '+item_name])
            item_type, _, item_rest = item_name.partition(':')
            if item_type in ('forum', 'forum_pc'):
                # forum:{fid}:page:{n} -> item_rest is "{fid}:page:{n}"
                fid, _, page = item_rest.split(':')
                if item_type == 'forum':
                    wget_args.append('https://go.cqmmgo.com/wap/forum-{}-{}.html'.format(fid, page))
                else:
                    # PC list page: desktop-mode run only (UA gate)
                    pc_start_urls.append('https://go.cqmmgo.com/forum-{}-{}.html'.format(fid, page))
            elif item_type in ('post', 'post_pc'):
                # post:{fid}:{tid} -> item_rest is "{fid}:{tid}"; the Lua
                # script identifies detail pages from their real URLs and
                # hands it the first page directly (item-name:// pseudo URLs
                # are NOT used: wget-at drops unknown schemes, LESSONS §二).
                # Each thread is archived TWICE (2026-12-18 design): wap
                # (UTF-8, this wap run, mobile UA) + PC (GBK, second run,
                # desktop UA). The PC page is queued for the second run
                # DIRECTLY — the safeRedirect_v2.htm wrapper is browser-only
                # (JS writes the marker cookie then location.replace; wget
                # can't execute JS and pc2 arm-trial only captured its
                # 5568-byte stub). post_pc items are dormant (lua GRAB_PC
                # = false no longer feeds them) but handled identically.
                fid, tid = item_rest.split(':')
                if item_type == 'post':
                    wget_args.append('https://go.cqmmgo.com/wap/forum-{}-thread-{}-1-1-1.html'.format(fid, tid))
                pc_start_urls.append('https://go.cqmmgo.com/forum-{}-thread-{}-1-1.html'.format(fid, tid))
            elif item_type == 'media':
                # media:{url} -> real CDN URL
                wget_args.append(item_rest)
            else:
                raise Exception('Unknown item: ' + item_name)

        item['pc_start_urls'] = pc_start_urls

        # PC detail pages sit behind /safeRedirect_v2.htm?URL which sets a
        # cookie before redirecting to the target page. Session cookies are
        # forwarded automatically within the same wget process (default
        # behaviour; no flag needed — wget-at has no --keep-cookies option,
        # it would abort every item with exit 2 at startup, arm 2026-12-18).

        if 'bind_address' in globals():
            wget_args.extend([
                '--bind-address', globals()['bind_address'],
                '--bind-dns-address', globals()['bind_address'],
            ])
            print('')
            print('*** Wget will bind address at {0} ***'.format(
                globals()['bind_address']))
            print('')

        return realize(wget_args, item)


class WgetArgsPc(object):
    """Second wget run (PC mode) for the same batch: archives the PC (GBK)
    representation of every thread in pc_start_urls.

    UA matrix (curl arm-trial 2026-12-18, go.cqmmgo.com):
        mobile UA, no cookie  -> PC URL 302s to the wrapper
        mobile UA, cookie     -> PC URL 302s to the wap page
        desktop UA, no cookie -> PC URL 302s to the wrapper
        desktop UA, cookie    -> PC URL 200 (GBK SSR)
    so this run uses the desktop UA plus a preset marker cookie.

    The cookie comes from the site's own safeRedirect JS (hard-coded
    MARKER_COOKIE, 365 days, comment says "value unchanged"): written as a
    Netscape file into item_dir and loaded with --load-cookies (blogger
    pattern: static cookie file shipped by the pipeline).

    This run only executes when the batch has PC items
    (MaybeWgetDownloadPc skips the node otherwise — never a /bin/true
    no-op, and no 0-byte placeholder: batches without PC content simply
    have no -pc WARC, and MaybePcUploadWithTracker skips its upload via
    an isfile check).

    Any failure of this run fails the whole item (re-queued by the
    tracker) even though the wap run already succeeded — repeat traffic
    is absorbed by upstream digest dedup, a permanently missing PC
    representation is not recoverable (user decision 2026-12-18).
    """
    def realize(self, item):
        # only called when the batch has PC items (MaybeWgetDownloadPc
        # skips the node otherwise)
        pc_start_urls = item.get('pc_start_urls') or []
        cookie_path = os.path.join(item['item_dir'], 'cookies.txt')
        with open(cookie_path, 'w') as f:
            f.write('# Netscape HTTP Cookie File\n')
            f.write('.cqmmgo.com\tTRUE\t/\tTRUE\t2000000000\t_Z3nY0d4C_\t37XgPK9h\n')

        wget_args = [
            WGET_AT,
            '-nv',
            '--no-hsts',
            '--host-lookups', 'dns',
            '--hosts-file', '/dev/null',
            '--resolvconf-file', '/dev/null',
            '--dns-servers', '1.1.1.1,1.0.0.1',
            '--dns-timeout', '2',
            '--reject-reserved-subnets',
            '--content-on-error',
            '--lua-script', 'cqmmgo.lua',
            '-o', ItemInterpolation('%(item_dir)s/wget-pc.log'),
            '--output-document', ItemInterpolation('%(item_dir)s/wget.tmp'),
            '-e', 'robots=off',
            '--recursive', '--level=inf',
            '--no-parent',
            '--page-requisites',
            '--timeout', '60',
            '--connect-timeout', '10',
            '--tries', 'inf',
            '--wait', '1', '--random-wait',
            '--span-hosts',
            '--waitretry', '30',
            '--load-cookies', cookie_path,
            '--warc-file', ItemInterpolation('%(item_dir)s/%(warc_file_base)s-pc'),
            '--warc-header', 'operator: Archive Team',
            '--warc-header', 'x-wget-at-project-version: ' + VERSION,
            '--warc-header', 'x-wget-at-project-name: ' + TRACKER_ID,
            '--warc-dedup-url-agnostic',
            '--http-impersonate', 'firefox148-h1',
            # PC pages require a desktop UA (mobile is 302'd to wap)
            '--user-agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; '
                'rv:148.0) Gecko/20100101 Firefox/148.0',
            '--header', 'Accept-Encoding: identity',
        ]

        for item_name in item['item_name'].split('\0'):
            wget_args.extend(['--warc-header', 'x-wget-at-project-item-name: '+item_name])

        wget_args.extend(pc_start_urls)

        if 'bind_address' in globals():
            wget_args.extend([
                '--bind-address', globals()['bind_address'],
                '--bind-dns-address', globals()['bind_address'],
            ])

        return realize(wget_args, item)


class MaybeWgetDownloadPc(WgetDownload):
    """Skip the PC run entirely when the batch has no PC items; both
    runs execute strictly in sequence (Pipeline node order) so they never
    share the site's connection budget or cookie state."""
    def enqueue(self, item):
        if not (item.get('pc_start_urls') or []):
            item.log_output('PC mode skipped (no post/forum_pc items).')
            return self.complete_item(item)
        return WgetDownload.enqueue(self, item)


###########################################################################
# Initialize the project.
#
# This will be shown in the warrior management panel. The logo should not
# be too big. The deadline is optional.
project = Project(
    title=TRACKER_ID,
    project_html='''
        <h2>Chongqing Shopaholic <span class="links"><a href="https://go.cqmmgo.com/">Website</a> &middot; <a href="https://tracker.archiveteam.org/cqmmgo/">Leaderboard</a> &middot; <a href="https://wiki.archiveteam.org/index.php/%E9%87%8D%E5%BA%86%E8%B4%AD%E7%89%A9%E7%8B%82">Wiki</a></span></h2>
        <p>Archiving Chongqing Shopaholic (重庆购物狂) before it shuts down on 31 December 2026.</p>
    ''',
    utc_deadline=datetime.datetime(2026, 12, 31, 16, 0, 0)
)


pipeline = Pipeline(
    CheckIP(),
    GetItemFromTracker('https://{}/{}/multi={}/'
        .format(TRACKER_HOST, TRACKER_ID, MULTI_ITEM_SIZE),
        downloader, VERSION),
    PrepareDirectories(warc_prefix=TRACKER_ID),
    WgetDownload(
        WgetArgs(),
        max_tries=1,
        accept_on_exit_code=[0, 4, 8],
        env={
            'item_dir': ItemValue('item_dir'),
            'warc_file_base': ItemValue('warc_file_base'),
            'CQMMGO_LOCAL_TEST': os.getenv('CQMMGO_LOCAL_TEST', ''),
            # lua reads this to aim backfeed at the same tracker host
            'CQMMGO_TRACKER_HOST': os.getenv('CQMMGO_TRACKER_HOST', ''),
            # marks this as the wap run: lua uses wap URL shapes and keeps
            # the legacy post_pc typing for PC detail URLs (which never
            # occur in this run)
            'CQMMGO_WAP': '1'
        }
    ),
    MaybeWgetDownloadPc(
        WgetArgsPc(),
        max_tries=1,
        accept_on_exit_code=[0, 4, 8],
        env={
            'item_dir': ItemValue('item_dir'),
            # lua names its bad-items/discovered-items files after this,
            # so the PC-mode run writes *-pc_* without touching the wap run's
            'warc_file_base': ItemInterpolation('%(warc_file_base)s-pc'),
            'CQMMGO_LOCAL_TEST': os.getenv('CQMMGO_LOCAL_TEST', ''),
            'CQMMGO_TRACKER_HOST': os.getenv('CQMMGO_TRACKER_HOST', '')
            # no CQMMGO_WAP: lua types PC detail pages as "post" so
            # aborts/discoveries carry the batch's real item names, and
            # URL shapes follow the PC run
        }
    ),
    CheckIntegrity(),
    SetBadUrls(),
    PrepareStatsForTracker(
        defaults={'downloader': downloader, 'version': VERSION},
        file_groups={
            'data': [
                ItemInterpolation('%(item_dir)s/%(warc_file_base)s.warc.gz')
            ]
        },
        id_function=stats_id_function,
    ),
    MoveFiles(),
    LimitConcurrent(NumberConfigValue(min=1, max=20, default='20',
        name='shared:rsync_threads', title='Rsync threads',
        description='The maximum number of concurrent uploads.'),
        MaybeUploadWithTracker(
            'https://%s/%s' % (TRACKER_HOST, TRACKER_ID),
            downloader=downloader,
            version=VERSION,
            files=[
                ItemInterpolation('%(data_dir)s/%(warc_file_base)s.warc.gz')
            ],
            rsync_target_source_path=ItemInterpolation('%(data_dir)s/'),
            rsync_extra_args=[
                '--recursive',
                '--min-size', '1',
                '--no-compress',
                '--compress-level', '0'
            ]
        ),
    ),
    # PC run upload: only for batches that produced a -pc WARC; the
    # NOTE: seesaw 0.10.3 LimitConcurrent counts per instance — the shared
    # config name only syncs the panel value, NOT the counter (total
    # concurrency can reach 2N; incremental audit RISK-1).
    LimitConcurrent(NumberConfigValue(min=1, max=20, default='20',
        name='shared:rsync_threads', title='Rsync threads',
        description='The maximum number of concurrent uploads.'),
        MaybePcUploadWithTracker(
            'https://%s/%s' % (TRACKER_HOST, TRACKER_ID),
            downloader=downloader,
            version=VERSION,
            files=[
                ItemInterpolation('%(data_dir)s/%(warc_file_base)s-pc.warc.gz')
            ],
            rsync_target_source_path=ItemInterpolation('%(data_dir)s/'),
            rsync_extra_args=[
                '--recursive',
                '--min-size', '1',
                '--no-compress',
                '--compress-level', '0'
            ]
        ),
    ),
    MaybeSendDoneToTracker(
        tracker_url='https://%s/%s' % (TRACKER_HOST, TRACKER_ID),
        stats=ItemValue('stats')
    )
)
