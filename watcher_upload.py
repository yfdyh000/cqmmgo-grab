"""Watch a qwarc output directory, validate finished WARC files, upload them
via the official `ia` CLI (internetarchive), verify, then optionally delete.

Upload tool note (2026-12-25): little-things does NOT ship ia-upload-stream
on GitHub (verified: repo HEAD 579d589 has only ia-derive / iasha1check /
s3-bucket-list / ...).  The official `internetarchive` CLI (`ia upload`,
5.x) reads the S3 keys from ~/.config/internetarchive/ia.ini (`[s3]
access`/`secret`) or from the IA_ACCESS_KEY_ID / IA_SECRET_ACCESS_KEY env
vars, and auto-creates the item on S3 with x-amz-auto-make-bucket.

Safety defaults (2026-12-25 directive):
  * CQMMGO_UPLOAD=0 (default): never touches Internet Archive, never deletes
    anything, needs no credentials — local validation + manifest only.
  * CQMMGO_UPLOAD=1: requires `ia` on PATH and either an ia.ini configured
    with S3 keys (default path ~/.config/internetarchive/ia.ini or
    IA_CONFIG_FILE) or IA_ACCESS_KEY_ID + IA_SECRET_ACCESS_KEY in the
    environment. Fails fast with a clear message if anything is missing.
  * --delete-after-upload (default OFF until enabled): delete a file only
    after the upload succeeded AND the remote size/verification matched.

Files considered "closed": flock(LOCK_EX|LOCK_NB) succeeds on fd and the
size is stable across two polls (qwarc closes a WARC once it starts the
next one; the meta WARC is written when the run ends).

Meta WARC: uploaded last, only after the qwarc process is gone (no process
holds it open).
"""

import argparse
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import zlib

try:
    import fcntl  # Linux only (qwarc/watcher run on Linux)
except ImportError:  # pragma: no cover - Windows dev convenience
    fcntl = None

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import warc_validate as WV  # noqa: E402

MANIFEST = 'manifest.jsonl'


def _try_lock(path):
    """Open path r+b, attempt an exclusive non-blocking flock.
    Returns (locked, size) or (False, None) if still being written.
    On platforms without fcntl (Windows dev), fall back to just the size."""
    try:
        fd = os.open(path, os.O_RDWR)
    except OSError:
        return False, None
    try:
        size = os.fstat(fd).st_size
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return False, None
        return True, size
    finally:
        os.close(fd)


def _sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def _light_check(path):
    """Stream the whole gzip file (zlib CRC-checks every member as it goes)
    without keeping anything in memory: catches truncation/corruption
    cheaply.  Full record/digest validation (deep) buffers the ENTIRE
    decompressed WARC in warc_validate._parse_records_from_gzip and
    OOM-killed the 768MB HK01 box on a 255MB file (2026-12-25, dmesg:
    killed process watcher pid, anon-rss 370MB).  Rewrite warc_validate
    streaming before using deep on big WARCs."""
    try:
        with gzip.open(path, 'rb') as st:
            while True:
                chunk = st.read(1 << 20)
                if not chunk:
                    break
        return True, ''
    except (EOFError, OSError, gzip.BadGzipFile, zlib.error) as e:
        return False, 'gzip stream check failed: %s' % e


def _load_manifest(out_dir):
    """Return the set of file names already FINISHED in the manifest.

    Only truly terminal rows count as done:
      * valid=False  -> invalid WARC, kept local forever (never retried);
      * valid=True and uploaded=True and verified=True -> uploaded & verified.

    Rows with uploaded=False (upload failed) or verified=False (uploaded but
    remote check pending/failed) must NOT count as done, otherwise a watcher
    restart would skip them forever instead of retrying.  In-process retry
    is handled by simply not adding those names to `done` in main()."""
    done = set()
    p = os.path.join(out_dir, MANIFEST)
    if os.path.exists(p):
        with open(p, 'r', encoding='utf-8') as f:
            for line in f:
                try:
                    row = json.loads(line)
                    name = row.get('file')
                    if not name:
                        continue
                    valid = bool(row.get('valid'))
                    if not valid:
                        done.add(name)
                    elif row.get('uploaded') and row.get('verified'):
                        done.add(name)
                except Exception:
                    pass
    return done


def _append_manifest(out_dir, row):
    with open(os.path.join(out_dir, MANIFEST), 'a', encoding='utf-8') as f:
        f.write(json.dumps(row, ensure_ascii=False) + '\n')


def _find_tool(name):
    return shutil.which(name)


def _ia_config_candidates():
    out = []
    if os.environ.get('IA_CONFIG_FILE'):
        out.append(os.environ['IA_CONFIG_FILE'])
    out.append(os.path.expanduser('~/.config/internetarchive/ia.ini'))
    out.append(os.path.expanduser('~/.config/ia.ini'))
    out.append(os.path.expanduser('~/.ia'))
    return out


def _check_upload_env():
    """`ia upload` needs either env S3 keys (IA_ACCESS_KEY_ID +
    IA_SECRET_ACCESS_KEY) or an ia.ini with a [s3] access/secret pair.
    We only test for presence — never print values."""
    missing = []
    tools = {}
    p = _find_tool('ia')
    tools['ia'] = p
    if not p:
        missing.append('tool:ia (pip install internetarchive)')
    env_ok = bool(os.environ.get('IA_ACCESS_KEY_ID')
                  and os.environ.get('IA_SECRET_ACCESS_KEY'))
    ini_ok = False
    if not env_ok:
        for cfg in _ia_config_candidates():
            if os.path.exists(cfg):
                try:
                    import configparser
                    cp = configparser.ConfigParser()
                    cp.read(cfg)
                    ini_ok = bool(cp.get('s3', 'access', fallback='')
                                  and cp.get('s3', 'secret', fallback=''))
                except Exception:
                    ini_ok = False
                if ini_ok:
                    break
    if not (env_ok or ini_ok):
        missing.append('credentials: IA_ACCESS_KEY_ID+IA_SECRET_ACCESS_KEY or '
                       '[s3] access/secret in ~/.config/internetarchive/ia.ini')
    return tools, missing


def _upload_file(path, item, tools, timeout=7200):
    """Upload one WARC to IA via `ia upload` (official internetarchive CLI).

    Verified CLI (internetarchive 5.13):
      ia upload [-q] [-R RETRIES] [-s SLEEP] <identifier> <file> [file...]
    The item is auto-created on S3 (x-amz-auto-make-bucket).  `ia upload`
    computes and sends the MD5/SHA1 on its side and retries on transient
    errors; we only pass the identifier + the file path."""
    exe = tools['ia']
    base = os.path.basename(path)
    # No -q: with -q ia upload swallows the error text and an rc=1 gives no
    # clue (observed 2026-12-25: "Access Denied - This item has been taken
    # offline" was hidden behind a silent rc=1).  Keep the output in logs.
    argv = [exe, 'upload', '--no-backup', '--retries', '3',
            '--sleep', '10', item, path]
    try:
        r = subprocess.run(argv, timeout=timeout, capture_output=True,
                           text=True)
    except Exception as e:
        print('upload error: %s' % e, file=sys.stderr)
        return False, ''
    if r.returncode == 0:
        return True, base
    err = ' '.join((r.stderr or '').split())[-400:]
    out = ' '.join((r.stdout or '').split())[-200:]
    print('ia upload rc=%d: %s %s' % (r.returncode, err, out),
          file=sys.stderr)
    return False, ''


def _verify_remote(path, item, tools, timeout=1800, attempts=20, delay=30.0):
    """Check the uploaded file on IA.  No little-things verify tool exists
    (little-things ships ia-upload-stream, dir-to-ia, not ia-verify-file);
    use the IA metadata API (no auth needed) and compare the remote size
    against the local file size.  Returns True only on an exact size match.

    NOTE (2026-12-25, live test): after `ia upload` returns 200, the file
    does NOT show up in archive.org/metadata/<item> immediately — the
    archive.org files index updates asynchronously (observed ~15-60s+ for
    a 15KB file; a 1GiB WARC takes much longer).  So poll with retries
    instead of checking once; a single check caused false "remote verify
    FAILED" on every upload.  Default budget = 20 attempts x 30s = 10 min."""
    base = os.path.basename(path)
    size = os.path.getsize(path)
    import json as _json
    import urllib.request as _ur
    url = 'https://archive.org/metadata/%s' % item
    for i in range(max(1, attempts)):
        try:
            with _ur.urlopen(url, timeout=60) as resp:
                data = _json.loads(resp.read().decode('utf-8', 'replace'))
            for f in (data.get('files') or []):
                if f.get('name') == base:
                    try:
                        if int(f.get('size') or 0) == size:
                            return True
                    except (TypeError, ValueError):
                        pass
                    # file listed but wrong size: keep polling a bit too
        except Exception as e:
            print('remote verify error: %s' % e, file=sys.stderr)
        if i + 1 < attempts:
            time.sleep(delay)
    return False


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-dir', required=True)
    ap.add_argument('--item', default=os.environ.get('CQMMGO_IA_ITEM',
                                                      'cqmmgo-warcs'))
    ap.add_argument('--once', action='store_true', help='scan once and exit')
    ap.add_argument('--delete-after-upload', action='store_true',
                    help='delete local file after verified upload (needs '
                         'CQMMGO_UPLOAD=1)')
    ap.add_argument('--interval', type=float, default=60)
    ap.add_argument('--min-upload-size', type=int,
                    default=int(os.environ.get('CQMMGO_MIN_UPLOAD_SIZE', '0')),
                    help='do not upload closed WARC files smaller than this '
                         'many bytes (default 256MiB): qwarc closes a small '
                         'WARC at every round boundary (seed round / queue '
                         'drained); uploading those tiny files invites IA '
                         'spam throttling')
    ap.add_argument('--validate', choices=['deep', 'light', 'none'],
                    default=None,
                    help='WARC validation level; default: deep when '
                         'uploading, light otherwise.  deep buffers the '
                         'whole decompressed WARC in RAM (warc_validate) '
                         'and OOM-killed the 768MB HK01 box on a 255MB '
                         'file (2026-12-25) — use light there')
    args = ap.parse_args(argv)

    if not os.path.isdir(args.out_dir):
        print('out-dir does not exist: %s' % args.out_dir, file=sys.stderr)
        return 2
    upload = os.environ.get('CQMMGO_UPLOAD', '0') == '1'
    level = args.validate or ('deep' if upload else 'light')
    tools, missing = ({}, [])
    if upload:
        tools, missing = _check_upload_env()
        if missing:
            print('CQMMGO_UPLOAD=1 but missing: %s' % ', '.join(missing),
                  file=sys.stderr)
            return 2
    else:
        print('CQMMGO_UPLOAD=0: local validation + manifest only; no IA '
              'upload, no deletion')

    done = _load_manifest(args.out_dir)
    while True:
        files = sorted(
            os.path.join(args.out_dir, f) for f in os.listdir(args.out_dir)
            if f.endswith('.warc.gz') and f not in done
        )
        for path in files:
            name = os.path.basename(path)
            locked, size = _try_lock(path)
            if not locked:
                continue  # still being written
            # size stability check across one poll
            time.sleep(0.2)
            locked2, size2 = _try_lock(path)
            if not locked2 or size2 != size:
                continue
            if level == 'none':
                ok, errors, stats = True, [], {}
            elif level == 'light':
                ok, e = _light_check(path)
                errors = [e] if e else []
                stats = {}
            else:
                ok, errors, stats = WV.validate_warc(path)
            row = {'file': name, 'size': size, 'sha256': _sha256(path),
                   'valid': ok, 'errors': errors[:5], 'stats': stats,
                   'validate': level,
                   'uploaded': False, 'verified': False,
                   'checked_at': time.strftime('%Y-%m-%dT%H:%M:%SZ',
                                               time.gmtime())}
            if not ok:
                _append_manifest(args.out_dir, row)
                done.add(name)
                print('INVALID (kept local, not uploaded): %s %s' %
                      (name, errors[:3]))
                continue
            if size < args.min_upload_size and not name.endswith('-meta.warc.gz'):
                # --min-upload-size 0 (default) disables this gate.  Optional
                # throttle: skip tiny closed data WARCs (seed-round leftovers)
                # while always letting meta WARCs through.
                continue
            if upload:
                uploaded, remote_name = _upload_file(path, args.item, tools)
                row['uploaded'] = uploaded
                row['remote_name'] = remote_name
                if uploaded:
                    row['verified'] = _verify_remote(path, args.item, tools)
                    row['ia_item'] = args.item
                if not uploaded:
                    # upload failed: record but do NOT mark done -> retry later
                    row['checked_at'] = time.strftime(
                        '%Y-%m-%dT%H:%M:%SZ', time.gmtime())
                    _append_manifest(args.out_dir, row)
                    print('%s: valid=%s upload FAILED (will retry next poll)'
                          % (name, ok))
                    continue
                if not row['verified']:
                    # uploaded but remote check not confirmed: keep local,
                    # record, do NOT mark done -> re-check/re-upload next poll
                    row['checked_at'] = time.strftime(
                        '%Y-%m-%dT%H:%M:%SZ', time.gmtime())
                    _append_manifest(args.out_dir, row)
                    print('%s: uploaded but remote verify FAILED (kept local, '
                          'will retry)' % name)
                    continue
            _append_manifest(args.out_dir, row)
            done.add(name)
            print('%s: valid=%s uploaded=%s verified=%s size=%d' %
                  (name, ok, row['uploaded'], row['verified'], size))
            if upload and args.delete_after_upload and row['uploaded'] and row['verified']:
                try:
                    os.remove(path)
                    print('deleted local %s' % name)
                except OSError as e:
                    print('delete failed: %s' % e, file=sys.stderr)
        if args.once:
            break
        time.sleep(args.interval)
    return 0


if __name__ == '__main__':
    sys.exit(main())
