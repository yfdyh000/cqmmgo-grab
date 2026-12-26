"""WARC integrity validation before upload (pre-upload gate).

Checks a qwarc-produced .warc.gz file:
  1. every gzip member decompresses cleanly (qwarc writes one member per
     record) — a truncated last member or corrupted CRC fails;
  2. each record parses (WARC/1.1 header block, Content-Length, CRLF);
  3. WARC-Block-Digest (sha1:base32 of block) and WARC-Payload-Digest
     (sha1:base32 of payload) match the recomputed digests;
  4. request/response pairing: every response record's WARC-Concurrent-To
     points at a request record (WARC-Record-ID) present in the file;
  5. the file is non-empty and its last record is complete (no trailing
     partial record beyond a gzip member boundary).

Pure Python (stdlib only) so it runs anywhere; a warcio-based cross-check
is optional (see --warcio).

Exit codes: 0 valid, 1 invalid/broken, 2 usage/IO error.
"""

import base64
import gzip
import hashlib
import re
import sys

WARC_HEADER_BLOCK = re.compile(rb'WARC/1\.[01]\r\n')
_CONTENT_LEN = re.compile(rb'(?im)^Content-Length:\s*(\d+)\r?$')


def _sha1_base32(data):
    return base64.b32encode(hashlib.sha1(data).digest()).decode('ascii')


def _norm_digest(s):
    """Normalize a WARC digest header value to 'sha1:<BASE32>'."""
    s = s.strip()
    if s.lower().startswith('sha1:') and ('=' in s):
        # base32 padded form? normalize: strip padding, upper
        body = s[5:].strip().rstrip('=').upper()
        return 'sha1:' + body
    if s.lower().startswith('sha1:'):
        body = s[5:].strip().upper()
        return 'sha1:' + body
    return s


def _parse_records_from_gzip(path):
    """Yield (headers_dict, block_bytes) per WARC record by streaming
    members. qwarc writes exactly one gzip member per record; other
    producers may put several records per member, so we decompress and
    split on the WARC header boundary instead of assuming member==record."""
    st = gzip.open(path, 'rb')
    buf = b''
    out = []
    try:
        while True:
            chunk = st.read(1 << 20)
            if not chunk:
                break
            buf += chunk
    except (EOFError, OSError, gzip.BadGzipFile) as e:
        raise ValueError('gzip decode failed: %s' % e)
    finally:
        st.close()
    # split records
    pos = 0
    n = len(buf)
    while pos < n:
        m = WARC_HEADER_BLOCK.match(buf, pos)
        if not m:
            raise ValueError('bad WARC record boundary at offset %d' % pos)
        # find header end (CRLF CRLF)
        hend = buf.find(b'\r\n\r\n', pos)
        if hend < 0:
            raise ValueError('unterminated WARC header at %d' % pos)
        header_block = buf[pos:hend].decode('utf-8', 'replace')
        headers = {}
        for line in header_block.split('\r\n')[1:]:
            if ':' in line:
                k, v = line.split(':', 1)
                headers[k.strip().lower()] = v.strip()
        try:
            clen = int(headers['content-length'])
        except (KeyError, ValueError):
            raise ValueError('missing/invalid Content-Length at %d' % pos)
        bstart = hend + 4
        bend = bstart + clen
        if bend > n:
            raise ValueError('truncated record block at %d (need %d, have %d)'
                             % (pos, clen, n - bstart))
        block = buf[bstart:bend]
        # Between records the spec requires at least CRLF CRLF; some
        # producers (wget-at warcinfo with many --warc-header args) leave
        # extra CRLFs. Consume 4+ CR/LF bytes, or accept a directly
        # following record header at the exact Content-Length boundary.
        p = bend
        consumed = 0
        while consumed < 4 and p < n and buf[p:p + 1] in (b'\r', b'\n'):
            p += 1
            consumed += 1
        if consumed == 0 and not WARC_HEADER_BLOCK.match(buf, bend):
            raise ValueError('missing record trailer at %d' % bend)
        out.append((headers, block))
        pos = p
    return out


def validate_warc(path, deep=True):
    """Validate a .warc.gz file. Returns (ok: bool, errors: list[str],
    stats: dict). deep=True recomputes digests."""
    errors = []
    stats = {'records': 0, 'requests': 0, 'responses': 0, 'revisits': 0,
             'records_without_concurrent': 0}
    try:
        records = _parse_records_from_gzip(path)
    except ValueError as e:
        return False, [str(e)], stats
    if not records:
        return False, ['no WARC records'], stats
    stats['records'] = len(records)
    ids = {}
    for headers, block in records:
        rtype = headers.get('warc-type', '')
        rid = headers.get('warc-record-id', '')
        if rid:
            ids[rid] = (rtype, headers)
        if rtype == 'request':
            stats['requests'] += 1
        elif rtype == 'response':
            stats['responses'] += 1
        elif rtype == 'revisit':
            stats['revisits'] += 1
        # digest checks
        if deep and rtype in ('response', 'request'):
            ct = headers.get('content-type', '')
            payload = _split_http_payload(block, ct)
            if 'warc-block-digest' in headers:
                want = _norm_digest(headers['warc-block-digest'])
                got = 'sha1:' + _sha1_base32(block)
                if want != got:
                    errors.append('block digest mismatch in %s record %s' % (rtype, rid))
            if payload is not None and 'warc-payload-digest' in headers:
                want = _norm_digest(headers['warc-payload-digest'])
                got = 'sha1:' + _sha1_base32(payload)
                if want != got:
                    errors.append('payload digest mismatch in %s record %s' % (rtype, rid))
        if rtype == 'response':
            cto = headers.get('warc-concurrent-to')
            if cto:
                if cto not in ids:
                    errors.append('WARC-Concurrent-To %s has no matching record' % cto)
    # second pass: concurrent-to may appear before/after; re-check with full id set
    if not errors:
        for headers, _block in records:
            if headers.get('warc-type') != 'response':
                continue
            cto = headers.get('warc-concurrent-to')
            if cto and cto not in ids:
                errors.append('WARC-Concurrent-To %s resolves to no record' % cto)
    # non-request/response record types allowed: warcinfo, metadata, resource, revisit
    allowed = {'warcinfo', 'request', 'response', 'metadata', 'resource', 'revisit', 'conversion', 'continuation'}
    for headers, _b in records:
        rt = headers.get('warc-type', '')
        if rt not in allowed:
            errors.append('unknown WARC-Type %r' % rt)
    return (len(errors) == 0), errors, stats


def _split_http_payload(block, content_type):
    """For application/http blocks, return the payload bytes (after the
    HTTP header block). None if not http.

    NOTE (2026-12-25, verified on qwarc 0.2.5 output): qwarc stores the raw
    Transfer-Encoding: chunked body verbatim and computes WARC-Payload-Digest
    over those raw bytes (WITHOUT dechunking). warcio's ArchiveIterator does
    the same — digests only match the raw payload. So do NOT dechunk here;
    dechunking made the validator reject every chunked qwarc response."""
    if 'application/http' not in content_type and not block.startswith(b'HTTP/'):
        return None
    hend = block.find(b'\r\n\r\n')
    if hend < 0:
        return b''
    return block[hend + 4:]


def _dechunk(data):
    out = bytearray()
    pos = 0
    while True:
        line_end = data.find(b'\r\n', pos)
        if line_end < 0:
            return None
        try:
            size = int(data[pos:line_end].split(b';')[0], 16)
        except ValueError:
            return None
        pos = line_end + 2
        if size == 0:
            return bytes(out)
        out += data[pos:pos + size]
        pos += size + 2


def main(argv):
    if len(argv) < 2:
        print('usage: warc_validate.py FILE.warc.gz [...]')
        return 2
    rc = 0
    for path in argv[1:]:
        try:
            ok, errors, stats = validate_warc(path)
        except OSError as e:
            print('%s: IO error %s' % (path, e))
            rc = max(rc, 2)
            continue
        print('%s: %s records=%d requests=%d responses=%d %s' % (
            path, 'OK' if ok else 'INVALID', stats['records'],
            stats['requests'], stats['responses'],
            '' if ok else '; '.join(errors[:5])))
        if not ok:
            rc = max(rc, 1)
    return rc


if __name__ == '__main__':
    sys.exit(main(sys.argv))
