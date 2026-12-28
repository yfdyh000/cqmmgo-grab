#!/usr/bin/env python3
# encoding=utf8
"""filebin -> Internet Archive S3 一次性迁移脚本（纯标准库，全程流式）。

源清单运行时从 filebin bin JSON API 拉取（一次拿全：filename/bytes/
sha256/md5），无清单文件、无生成器（ia-sync-plan.md v2 定案）。

**bin 名保密（2026-12-28 用户强调）**：filebin 无鉴权——任何知道 bin 名
者可覆盖/删除文件乃至整个 bin，且 Actions log 公开（保留 90 天）。故本
脚本日志一律用文件名标识，绝不打印 bin id / filebin URL / presigned
Location；异常文本先剥离 URL；bin id 只从 env FILEBIN_BINS（GitHub
Secret）或 --bins（仅限测试 bin 联调）读取。

校验三重：
  1. 下载侧 sha256 比对 bin JSON
  2. 上传侧 Content-MD5 头（IA 服务端强校验，不匹配直接拒绝）
  3. 上传后响应 ETag(md5) 复核；终态可查 metadata API files[]

item（新建）：首个上传带 x-amz-auto-make-bucket:1 +
x-archive-meta-collection:warczone + x-archive-meta-mediatype:data；
描述性元信息由用户事后手动填。item 已存在时（续跑）不再带头。

注意：filebin bin 在最后活动 6 天后过期删除（锁定只防写、不延命）——
迁移须在 expired_at 前完成，脚本启动时打印各 bin 剩余时间（不打印名字）。

用法：
  export IA_S3_ACCESS=... IA_S3_SECRET=... FILEBIN_BINS=bin1,bin2
  python3 sync_filebin_to_ia.py --item cqmmgo-warcs-filebin-2026
  python3 sync_filebin_to_ia.py --item ... --dry-run     # 清单+对账+探测，无密钥
  python3 sync_filebin_to_ia.py --item ... --no-upload   # 下载校验后即删
  python3 sync_filebin_to_ia.py --item ... --bins 56dz7qheh1fiasjm  # 测试 bin
"""
import argparse
import base64
import gzip
import hashlib
import http.client
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

S3_HOST = "s3.us.archive.org"
CHUNK = 1024 * 1024
DL_RETRIES, UP_RETRIES, META_RETRIES = 3, 6, 3
BACKOFF_BASE = 10
TIMEOUT = 120
UA = "cqmmgo-ia-sync/1.0 (filebin WARC migration)"


class Fatal(Exception):
    """任务级失败：该文件记 FAIL，整批继续。"""


class Retryable(Exception):
    """可重试：5xx / 403 slowdown / 网络错。"""


def log(msg):
    print(msg, flush=True)


def http_open(url, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    return urllib.request.urlopen(req, timeout=TIMEOUT)


def load_keys(keys_file):
    """env IA_S3_* 优先；keys-file 兼容 JSON 与 ia.ini/裸 key=value。绝不打印值。"""
    access = os.environ.get("IA_S3_ACCESS", "").strip()
    secret = os.environ.get("IA_S3_SECRET", "").strip()
    if access and secret:
        return {"access": access, "secret": secret}
    if keys_file and os.path.isfile(keys_file):
        with open(keys_file, encoding="utf-8") as f:
            raw = f.read()
        access = secret = ""
        try:
            data = json.loads(raw)
            access = str(data.get("access", "")).strip()
            secret = str(data.get("secret", "")).strip()
        except ValueError:
            for ln in raw.splitlines():
                ln = ln.strip()
                if "=" in ln and not ln.startswith((";", "#", "[")):
                    key, _, val = ln.partition("=")
                    key = key.strip().lower()
                    if key == "access" and not access:
                        access = val.strip()
                    elif key == "secret" and not secret:
                        secret = val.strip()
        if access and secret:
            return {"access": access, "secret": secret}
    raise Fatal("IA S3 keys not found: set IA_S3_ACCESS/IA_S3_SECRET or --keys-file")


def scrub(text, url, name):
    """异常/日志文本脱敏：URL 替换为文件名，防 bin 名入 log。"""
    return str(text).replace(url, name) if url else str(text)


# ---------- filebin 清单 ----------

def fb_bin_tasks(bin_id, idx):
    """GET /<bin> (Accept: json) -> tasks；打印不泄露 bin 名（用 bin#idx）。"""
    url = "https://filebin.net/" + urllib.parse.quote(bin_id, safe="")
    last = None
    data = None
    for attempt in range(1, META_RETRIES + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA,
                                                       "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            break
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise Fatal("bin#%d not found or expired" % idx)
            if e.code == 403:
                raise Fatal("bin#%d HTTP 403 (not approved?)" % idx)
            last = "HTTP %d" % e.code
        except (OSError, ValueError) as e:
            last = scrub(e, url, "bin#%d" % idx)
        time.sleep(BACKOFF_BASE * 2 ** (attempt - 1))
    if data is None:
        raise Fatal("bin#%d manifest failed after %d tries: %s" % (idx, META_RETRIES, last))

    expired = (data.get("bin") or {}).get("expired_at") or "?"
    try:
        remain = (datetime.fromisoformat(expired.replace("Z", "+00:00"))
                  - datetime.now(timezone.utc))
        log("bin#%d: %d file(s), expires in %.1f day(s)" % (idx, len(data.get("files") or []),
                                                            remain.total_seconds() / 86400))
    except ValueError:
        log("bin#%d: %d file(s), expired_at=%s" % (idx, len(data.get("files") or []), expired))
    if (data.get("bin") or {}).get("readonly"):
        log("bin#%d: readonly (locked)" % idx)

    tasks = []
    for rec in data.get("files") or []:
        name = rec.get("filename") or ""
        if not name or "/" in name or name in (".", ".."):
            raise Fatal("bin#%d: unsafe filename in manifest" % idx)
        tasks.append({
            "name": name,
            "url": "https://filebin.net/%s/%s" % (urllib.parse.quote(bin_id, safe=""),
                                                  urllib.parse.quote(name, safe="")),
            "size": rec.get("bytes"),
            "sha256": rec.get("sha256"),
        })
    tasks.sort(key=lambda t: t["name"])
    return tasks


# ---------- IA 对账 / 上传 ----------

def ia_metadata(identifier):
    url = "https://archive.org/metadata/" + urllib.parse.quote(identifier, safe="")
    last = None
    for attempt in range(1, META_RETRIES + 1):
        if attempt > 1:
            time.sleep(BACKOFF_BASE * 2 ** (attempt - 2))
        try:
            with http_open(url) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            files = {}
            for rec in data.get("files") or []:
                name, sz = rec.get("name"), rec.get("size")
                if not name or sz is None:
                    continue
                try:
                    files[name] = int(sz)
                except (TypeError, ValueError):
                    pass
            return files
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {}
            last = "metadata HTTP %d" % e.code
        except (OSError, ValueError) as e:
            last = str(e)[:120]
    raise Fatal("metadata failed after %d tries: %s" % (META_RETRIES, last))


def ia_upload(keys, identifier, name, filepath, size, md5hex, create_headers=None):
    path = "/%s/%s" % (urllib.parse.quote(identifier, safe=""),
                       urllib.parse.quote(name, safe=""))
    content_md5 = base64.b64encode(bytes.fromhex(md5hex)).decode("ascii")
    last = None
    for attempt in range(1, UP_RETRIES + 1):
        slowdown = False
        conn = None
        try:
            conn = http.client.HTTPSConnection(S3_HOST, timeout=TIMEOUT)
            conn.blocksize = 4 * 1024 * 1024  # 默认 8KB 在高 RTT 单流上把吞吐压到 ~0.5MB/s
            headers = {
                "Authorization": "LOW %s:%s" % (keys["access"], keys["secret"]),
                "Content-Length": str(size),
                "Content-MD5": content_md5,
            }
            if create_headers:  # 仅 item 建件的首个上传携带
                headers.update(create_headers)
            with open(filepath, "rb") as f:
                conn.request("PUT", path, body=f, headers=headers)
                resp = conn.getresponse()
                body = resp.read(4096)
            if resp.status == 200:
                etag = (resp.headers.get("ETag") or "").strip('"')
                if etag and etag.lower() != md5hex.lower():
                    raise Retryable("ETag md5 mismatch: %s vs local %s" % (etag, md5hex))
                return etag or md5hex
            if resp.status == 403 and b"slow" in body.lower():
                slowdown = True
                raise Retryable("IA 403 slowdown")
            if resp.status >= 500:
                raise Retryable("IA HTTP %d" % resp.status)
            raise Fatal("IA PUT HTTP %d: %s"
                        % (resp.status, body[:200].decode("utf-8", "replace")))
        except Retryable as e:
            last = e
        except (OSError, http.client.HTTPException) as e:
            last = Retryable("upload: %s" % str(e)[:120])
        finally:
            if conn is not None:
                try:
                    conn.close()
                except OSError:
                    pass
        wait = BACKOFF_BASE * 2 ** (attempt - 1) * (2 if slowdown else 1)
        log("  upload retry %d/%d in %ds: %s" % (attempt, UP_RETRIES, wait, last))
        time.sleep(wait)
    raise Fatal("upload failed after %d tries: %s" % (UP_RETRIES, last))


# ---------- 下载 / 探测 ----------

def download(url, dest, name, expect_size=None, expect_sha256=None):
    last = None
    for attempt in range(1, DL_RETRIES + 1):
        if attempt > 1:
            time.sleep(BACKOFF_BASE * 2 ** (attempt - 2))
        try:
            return _download_once(url, dest, name, expect_size, expect_sha256)
        except Retryable as e:
            last = e
            log("  download retry %d/%d: %s" % (attempt, DL_RETRIES, scrub(e, url, name)))
    raise Fatal("download failed after %d tries: %s" % (DL_RETRIES, scrub(last, url, name)))


def _download_once(url, dest, name, expect_size, expect_sha256):
    try:
        resp = http_open(url)  # urllib 自动跟随 302 -> presigned S3
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            raise Retryable("source HTTP %d" % e.code)
        raise Fatal("source HTTP %d (may be download-count limit)" % e.code
                    if e.code == 403 else "source HTTP %d" % e.code)
    except OSError as e:
        raise Retryable("connect: %s" % scrub(e, url, name)[:120])
    ctype = (resp.headers.get("Content-Type") or "").lower()
    if ctype.startswith("text/html"):
        resp.close()
        raise Fatal("source returned HTML verification page (unexpected; retry may need cookies)")
    h256, h5, size = hashlib.sha256(), hashlib.md5(), 0
    try:
        with open(dest, "wb") as f:
            while True:
                chunk = resp.read(CHUNK)
                if not chunk:
                    break
                f.write(chunk)
                h256.update(chunk)
                h5.update(chunk)
                size += len(chunk)
    except OSError as e:
        raise Retryable("read/write: %s" % scrub(e, url, name)[:120])
    finally:
        resp.close()
    if expect_size is not None and size != expect_size:
        raise Fatal("size mismatch: got %d want %d" % (size, expect_size))
    if expect_sha256 and h256.hexdigest() != expect_sha256:
        raise Fatal("sha256 mismatch")
    return size, h256.hexdigest(), h5.hexdigest()


def probe_source(url, name, expect_size=None):
    try:
        with http_open(url, headers={"Range": "bytes=0-0"}) as resp:
            code = resp.status
            crange = resp.headers.get("Content-Range")
            clen = resp.headers.get("Content-Length")
    except urllib.error.HTTPError as e:
        raise Fatal("source HTTP %d (Range probe)" % e.code)
    except OSError as e:
        raise Fatal("source unreachable: %s" % scrub(e, url, name)[:120])
    total = None
    if crange and "/" in crange and crange.rsplit("/", 1)[-1].isdigit():
        total = int(crange.rsplit("/", 1)[-1])
    elif clen and clen.isdigit():
        total = int(clen)
    if expect_size is not None and total is not None and total != expect_size:
        raise Fatal("size mismatch: source %d vs queue %d" % (total, expect_size))
    return code, total


def ensure_disk(workdir, need):
    if shutil.disk_usage(workdir).free >= need:
        return
    for fn in os.listdir(workdir):
        if fn.endswith(".part"):
            try:
                os.remove(os.path.join(workdir, fn))
            except OSError:
                pass
    free = shutil.disk_usage(workdir).free
    if free < need:
        raise Fatal("disk low: free %.2fGB < need %.2fGB" % (free / 2**30, need / 2**30))


# ---------- 汇总 ----------

def summarize(rows):
    counts = {}
    for state, _, _ in rows:
        counts[state] = counts.get(state, 0) + 1
    log("==== summary: %s ====" % " ".join("%s=%d" % kv for kv in sorted(counts.items())))
    for state, name, detail in rows:
        log("  [%s] %s %s" % (state, name, detail))
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        lines = ["| result | file | detail |", "|---|---|---|"]
        for state, name, detail in rows:
            lines.append("| %s | %s | %s |" % (state, name, detail.replace("|", "/")))
        with open(path, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    return counts.get("FAIL", 0)


def main():
    p = argparse.ArgumentParser(description="filebin -> IA S3 (stdlib, streaming)")
    p.add_argument("--item", required=True, help="IA item identifier (created on first upload)")
    p.add_argument("--bins", default="", help="comma-separated bin ids (TEST ONLY; "
                                              "production bins go in env FILEBIN_BINS)")
    p.add_argument("--only", default="", help="substring filter on file name")
    p.add_argument("--dry-run", action="store_true", help="manifest+reconcile+probe, no keys")
    p.add_argument("--no-upload", action="store_true", help="download+verify then delete")
    p.add_argument("--keys-file", default="keys.json",
                   help="IA S3 keys JSON/ini; env IA_S3_ACCESS/IA_S3_SECRET wins")
    p.add_argument("--workdir", default="ia_sync_work")
    args = p.parse_args()
    os.makedirs(args.workdir, exist_ok=True)

    bin_ids = [b.strip() for b in
               (os.environ.get("FILEBIN_BINS") or args.bins).split(",") if b.strip()]
    if not bin_ids:
        raise Fatal("no bins: set env FILEBIN_BINS (production) or --bins (test)")
    mode = "dry-run" if args.dry_run else "no-upload" if args.no_upload else "upload"
    log("item=%s mode=%s bins=%d (ids not logged)" % (args.item, mode, len(bin_ids)))

    tasks = []
    for idx, b in enumerate(bin_ids, 1):
        tasks.extend(fb_bin_tasks(b, idx))
    selected = [t for t in tasks if args.only in t["name"]]
    total_bytes = sum(t["size"] or 0 for t in tasks)
    log("total %d file(s), %d selected (only=%r), %.2fGB"
        % (len(tasks), len(selected), args.only, total_bytes / 2 ** 30))

    rows = []
    item_files = ia_metadata(args.item)
    create_headers = None
    if not item_files:
        # 新建 item：仅建件首传携带（warzone/data 与 HF item 一致；其余元信息用户手填）
        create_headers = {
            "x-amz-auto-make-bucket": "1",
            "x-archive-meta-collection": "warczone",
            "x-archive-meta-mediatype": "data",
        }
        log("reconcile: item empty/absent -> first upload will create it (warczone/data)")
    else:
        log("reconcile: item exists, %d file(s)" % len(item_files))
    task_names = {t["name"] for t in tasks}
    extras = sorted(n for n in item_files if n not in task_names)
    if extras:
        log("note: %d file(s) on IA not in any bin (kept as-is): %s"
            % (len(extras), ", ".join(extras[:10])))

    keys = None
    for t in selected:
        name, part = t["name"], os.path.join(args.workdir, t["name"] + ".part")
        try:
            existing = item_files.get(name)
            expect = t.get("size")
            if existing is not None and expect is not None and existing == expect:
                rows.append(("SKIP", name, "same size on IA (%d)" % existing))
                continue
            if existing is not None:
                log("  overwrite: IA has %s at %d bytes, will replace with %s"
                    % (name, existing, expect))
            if args.dry_run:
                code, total = probe_source(t["url"], name, expect)
                rows.append(("PROBE", name, "HTTP %s total=%s" % (code, total)))
                continue
            ensure_disk(args.workdir, int((expect or 0) * 1.2) + 64 * 2 ** 20)
            size, sha_hex, md5hex = download(t["url"], part, name, expect, t.get("sha256"))
            if args.no_upload:
                os.remove(part)
                rows.append(("OK", name, "download+verify ok (%d bytes)" % size))
                continue
            if keys is None:
                keys = load_keys(args.keys_file)
            etag = ia_upload(keys, args.item, name, part, size, md5hex, create_headers)
            create_headers = None
            item_files[name] = size
            os.remove(part)
            rows.append(("OK", name, "uploaded %.2fGB etag=%s" % (size / 2 ** 30, etag[:12])))
        except Fatal as e:
            rows.append(("FAIL", name, str(e)[:160]))
            log("  [FAIL] %s: %s" % (name, e))
        finally:
            if os.path.exists(part):
                try:
                    os.remove(part)
                except OSError:
                    pass

    sys.exit(1 if summarize(rows) else 0)


if __name__ == "__main__":
    main()
