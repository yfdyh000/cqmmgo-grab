#!/usr/bin/env python3
# encoding=utf8
"""HF dataset -> Internet Archive S3 一次性迁移脚本（纯标准库，全程流式）。

源清单运行时从 HF tree API 拉取（公共库免 token，lfs.oid 即 sha256），
无清单文件、无生成器（ia-sync-plan.md v2 定案）。

校验三重：
  1. 下载侧 sha256 比对清单（HF LFS oid）
  2. 上传侧 Content-MD5 头（IA 服务端强校验，不匹配直接拒绝）
  3. 上传后响应 ETag(md5) 复核；终态可查 metadata API files[]

幂等与旧数据处理（item 已存在）：
  同名同 size -> SKIP；同名异 size -> 覆盖（不带 keep-old-files）；
  item 有而清单没有的 .warc.gz（orphan）-> 默认只报告，--purge 才 DELETE。
  **对已存在 item 上传绝不带 x-archive-meta-* 头**（IA 会覆盖 item
  metadata 字段，如 collection）。

密钥保密：IA S3 keys 只从 env（IA_S3_ACCESS/IA_S3_SECRET）或
--keys-file（chmod 600）读取，绝不打印、不进异常文本、不开 debug 输出。

用法：
  export IA_S3_ACCESS=... IA_S3_SECRET=...      # 或 --keys-file keys.json
  python3 sync_hf_to_ia.py --repo yfdyh000/cqmmgo_warcs --item cqmmgo-warcs-2026
  python3 sync_hf_to_ia.py --repo ... --item ... --dry-run     # 对账+探测，无密钥
  python3 sync_hf_to_ia.py --repo ... --item ... --no-upload   # 下载校验后即删
  python3 sync_hf_to_ia.py --repo ... --item ... --only cqm-20261225
"""
import argparse
import base64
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

S3_HOST = "s3.us.archive.org"
CHUNK = 1024 * 1024
UP_BLOCK = 4 * 1024 * 1024  # 手工 send 块，与 blocksize 一致
REPORT_INTERVAL = 10  # 进度/速率行间隔（秒）
DL_RETRIES, UP_RETRIES, META_RETRIES = 3, 6, 3
BACKOFF_BASE = 10  # 秒；403 slowdown 再加倍
TIMEOUT = 120
UA = "cqmmgo-ia-sync/1.0 (HF WARC migration)"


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
    """env IA_S3_* 优先；keys-file 兼容 JSON 与 ia.ini/裸 key=value 两种格式。
    解析过程绝不打印值（keys 可能来自主机上的敏感配置文件）。"""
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


# ---------- HF 清单 ----------

def hf_list_tasks(repo, token):
    """tree API（recursive+expand，Link 分页） -> [(name, url, size, sha256)]。"""
    api = "https://huggingface.co/api/datasets/%s/tree/main" % repo
    # limit 上限实测 <1000（1000 -> HTTP 400）；100 + Link 分页
    url = api + "?recursive=true&expand=true&limit=100"
    seen, tasks = set(), []
    while url:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        if token:
            req.add_header("Authorization", "Bearer " + token)
        items, link, last = None, "", None
        for attempt in range(1, META_RETRIES + 1):
            try:
                with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                    items = json.loads(resp.read().decode("utf-8"))
                    link = resp.headers.get("Link") or ""
                break
            except urllib.error.HTTPError as e:
                if e.code >= 500:
                    last = "HTTP %d" % e.code
                else:
                    raise Fatal("HF tree API HTTP %d" % e.code)
            except (OSError, ValueError) as e:  # 本机经代理有瞬时 TLS 抖动，须重试
                last = str(e)[:120]
            time.sleep(BACKOFF_BASE * 2 ** (attempt - 1))
        if items is None:
            raise Fatal("HF tree API failed after %d tries: %s" % (META_RETRIES, last))
        for it in items:
            if it.get("type") != "file":
                continue
            path = it.get("path") or ""
            if not path.endswith(".warc.gz"):
                continue
            name = path.rsplit("/", 1)[-1]
            if name in seen:
                raise Fatal("duplicate basename in repo: %s" % path)
            seen.add(name)
            oid = (it.get("lfs") or {}).get("oid") or ""
            tasks.append({
                "name": name,
                "url": "https://huggingface.co/datasets/%s/resolve/main/%s"
                       % (repo, urllib.parse.quote(path)),
                "size": it.get("size"),
                "sha256": oid[len("sha256:"):] if oid.startswith("sha256:") else None,
            })
        url = None
        for part in link.split(","):
            if 'rel="next"' in part and "<" in part and ">" in part:
                url = part[part.find("<") + 1:part.find(">")]
    tasks.sort(key=lambda t: t["name"])
    return tasks


# ---------- IA 对账 / 上传 / 删除 ----------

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


def ia_upload(keys, identifier, name, filepath, size, md5hex):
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
            # item 已存在：不带任何 x-archive-meta-* 头（覆盖风险），不带
            # keep-old-files（同名异 size 允许覆盖）
            headers = {
                "Authorization": "LOW %s:%s" % (keys["access"], keys["secret"]),
                "Content-Length": str(size),
                "Content-MD5": content_md5,
            }
            with open(filepath, "rb") as f:
                conn.putrequest("PUT", path)
                for hk, hv in headers.items():
                    conn.putheader(hk, hv)
                conn.endheaders()
                sent, t0, last = 0, time.time(), time.time()
                while True:
                    block = f.read(UP_BLOCK)
                    if not block:
                        break
                    conn.send(block)
                    sent += len(block)
                    now = time.time()
                    if now - last >= REPORT_INTERVAL:
                        log("  upload %s: %.0f/%.0f MB (%.1f MB/s)"
                            % (name, sent / 2 ** 20, size / 2 ** 20,
                               sent / (now - t0) / 2 ** 20))
                        last = now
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


def ia_delete(keys, identifier, name):
    path = "/%s/%s" % (urllib.parse.quote(identifier, safe=""),
                       urllib.parse.quote(name, safe=""))
    conn = http.client.HTTPSConnection(S3_HOST, timeout=TIMEOUT)
    try:
        conn.request("DELETE", path, headers={
            "Authorization": "LOW %s:%s" % (keys["access"], keys["secret"])})
        resp = conn.getresponse()
        body = resp.read(512)
        if resp.status in (200, 204):
            return
        raise Fatal("IA DELETE HTTP %d: %s"
                    % (resp.status, body[:150].decode("utf-8", "replace")))
    finally:
        conn.close()


# ---------- 下载 / 探测 / 磁盘 ----------

def download(url, dest, name, expect_size=None, expect_sha256=None):
    last = None
    for attempt in range(1, DL_RETRIES + 1):
        if attempt > 1:
            time.sleep(BACKOFF_BASE * 2 ** (attempt - 2))
        try:
            return _download_once(url, dest, name, expect_size, expect_sha256)
        except Retryable as e:
            last = e
            log("  download retry %d/%d: %s" % (attempt, DL_RETRIES, e))
    raise Fatal("download failed after %d tries: %s" % (DL_RETRIES, last))


def _download_once(url, dest, name, expect_size, expect_sha256):
    try:
        resp = http_open(url)  # urllib 自动跟随 resolve 的 302
    except urllib.error.HTTPError as e:
        if e.code >= 500:
            raise Retryable("source HTTP %d" % e.code)
        raise Fatal("source HTTP %d" % e.code)
    except OSError as e:
        raise Retryable("connect: %s" % str(e)[:120])
    h256, h5, size = hashlib.sha256(), hashlib.md5(), 0
    t0, last = time.time(), time.time()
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
                now = time.time()
                if now - last >= REPORT_INTERVAL:
                    log("  download %s: %.0f/%s MB (%.1f MB/s)"
                        % (name, size / 2 ** 20,
                           "%.0f" % (expect_size / 2 ** 20) if expect_size else "?",
                           size / (now - t0) / 2 ** 20))
                    last = now
    except OSError as e:
        raise Retryable("read/write: %s" % str(e)[:120])
    finally:
        resp.close()
    if expect_size is not None and size != expect_size:
        raise Fatal("size mismatch: got %d want %d" % (size, expect_size))
    if expect_sha256 and h256.hexdigest() != expect_sha256:
        raise Fatal("sha256 mismatch")
    return size, h256.hexdigest(), h5.hexdigest()


def probe_source(url, expect_size=None):
    try:
        with http_open(url, headers={"Range": "bytes=0-0"}) as resp:
            code = resp.status
            crange = resp.headers.get("Content-Range")
            clen = resp.headers.get("Content-Length")
    except urllib.error.HTTPError as e:
        raise Fatal("source HTTP %d (Range probe)" % e.code)
    except OSError as e:
        raise Fatal("source unreachable: %s" % str(e)[:120])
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
    p = argparse.ArgumentParser(description="HF dataset -> IA S3 (stdlib, streaming)")
    p.add_argument("--repo", required=True, help="HF dataset id, e.g. yfdyh000/cqmmgo_warcs")
    p.add_argument("--item", required=True, help="IA item identifier (must already exist)")
    p.add_argument("--only", default="", help="substring filter on file name")
    p.add_argument("--dry-run", action="store_true", help="reconcile + probe, no keys needed")
    p.add_argument("--no-upload", action="store_true", help="download+verify then delete")
    p.add_argument("--purge", action="store_true",
                   help="DELETE orphan .warc.gz on IA (default: report only)")
    p.add_argument("--keys-file", default="keys.json",
                   help="IA S3 keys JSON; env IA_S3_ACCESS/IA_S3_SECRET wins")
    p.add_argument("--workdir", default="ia_sync_work")
    args = p.parse_args()
    os.makedirs(args.workdir, exist_ok=True)

    tasks = hf_list_tasks(args.repo, os.environ.get("HF_TOKEN", "").strip() or None)
    selected = [t for t in tasks if args.only in t["name"]]
    total_bytes = sum(t["size"] or 0 for t in tasks)
    log("repo=%s item=%s: %d warc.gz on HF, %d selected (only=%r), %.2fGB total"
        % (args.repo, args.item, len(tasks), len(selected), args.only, total_bytes / 2**30))
    if not tasks:
        raise Fatal("no .warc.gz found on HF repo (suffix filter or API error?)")

    rows = []
    item_files = ia_metadata(args.item)
    task_names = {t["name"] for t in tasks}
    orphans = sorted(n for n in item_files if n.endswith(".warc.gz") and n not in task_names)
    if orphans:
        log("orphan .warc.gz on IA (not in HF list): %s" % ", ".join(orphans))
        if not args.purge:
            log("  (report only; pass --purge to DELETE them)")
    if args.dry_run:
        for t in selected:
            try:
                code, total = probe_source(t["url"], t["size"])
                rows.append(("PROBE", t["name"], "HTTP %s total=%s" % (code, total)))
            except Fatal as e:
                rows.append(("FAIL", t["name"], str(e)[:160]))
                log("  [FAIL] %s: %s" % (t["name"], e))
        sys.exit(1 if summarize(rows) else 0)
    if args.no_upload:
        for t in selected:
            part = os.path.join(args.workdir, t["name"] + ".part")
            try:
                size, _, _ = download(t["url"], part, t["name"], t["size"], t["sha256"])
                os.remove(part)
                rows.append(("OK", t["name"], "download+verify ok (%d bytes)" % size))
            except Fatal as e:
                rows.append(("FAIL", t["name"], str(e)[:160]))
                log("  [FAIL] %s: %s" % (t["name"], e))
            finally:
                if os.path.exists(part):
                    try:
                        os.remove(part)
                    except OSError:
                        pass
        sys.exit(1 if summarize(rows) else 0)

    keys = load_keys(args.keys_file)
    if orphans and args.purge:
        for name in orphans:
            try:
                ia_delete(keys, args.item, name)
                rows.append(("PURGED", name, "orphan deleted"))
            except Fatal as e:
                rows.append(("FAIL", name, "purge: " + str(e)[:140]))
                log("  [FAIL] purge %s: %s" % (name, e))

    for t in selected:
        name, part = t["name"], os.path.join(args.workdir, t["name"] + ".part")
        try:
            existing = item_files.get(name)
            expect = t["size"]
            if existing is not None and expect is not None and existing == expect:
                rows.append(("SKIP", name, "same size on IA (%d)" % existing))
                continue
            if existing is not None:
                log("  overwrite: IA has %s at %d bytes, will replace with %d"
                    % (name, existing, expect))
            ensure_disk(args.workdir, int((expect or 0) * 1.2) + 64 * 2 ** 20)
            size, _, md5hex = download(t["url"], part, t["name"], expect, t["sha256"])
            etag = ia_upload(keys, args.item, name, part, size, md5hex)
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
