"""Upload validated WARC files to a Hugging Face dataset repo, with
content-addressed idempotence.

  python hf_upload.py --warcs-dir /srv/cqmmgo/warcs --repo <user>/cqmmgo_warcs

Behaviour:
  * candidate files come from manifest.jsonl rows with valid=true (the
    watcher's validation verdict) — files never validated are not uploaded;
  * BEFORE uploading, the remote repo tree is listed and each file's LFS
    sha256 compared against the local hash (manifest's, recomputed if
    absent): cloud-missing -> upload; hash/size match -> SKIP; mismatch
    (truncated/corrupt remote) -> re-upload to overwrite.  A re-run after an
    interrupted upload therefore wastes no uplink on completed files;
  * small files (<10MB, e.g. -meta.warc.gz) are not LFS on HF and expose no
    sha256 — those fall back to name+size matching;
  * deletion policy (--delete, DEFAULT 'none' — nothing is deleted unless
    explicitly asked): 'large' deletes local files >= --delete-larger-than
    (default 100MB, big WARCs) whose remote copy is VERIFIED identical
    (covers both freshly-uploaded and SKIP=already-on-HF files); 'all'
    deletes everything verified; a richer policy (age-based, per-file lists)
    can replace this later;
  * a missing repo is NOT auto-created — the script exits with a clear
    error; the repo (private) is created beforehand by the operator/AI;
  * --readme <file> uploads a README.md (English + Chinese) to the repo root.

Credentials: the token comes from the HF_TOKEN env var or a prior
`hf auth login` (~/.cache/huggingface/token) — never from or into the repo,
never printed.  Requires: pip install huggingface_hub.  `--repo` must be the
full '<owner>/<name>' form (bare names 404 on upload).

HF does not preserve file mtimes (git has no mtime); timestamps live in the
file names (cqm-<UTC_TS>-NNNNN) and in manifest checked_at.
"""

import argparse
import hashlib
import json
import os
import sys

# The xet backend (hf-xet) buffers large uploads in RAM and got this script
# OOM-killed on a 768MB box (255MB file, 2026-12-26).  Classic LFS upload is
# streamed/chunked and memory-friendly.  setdefault: an explicit external
# HF_HUB_DISABLE_XET=0 re-enables xet.
os.environ.setdefault('HF_HUB_DISABLE_XET', '1')

# a file modified this recently is considered STILL BEING WRITTEN and is
# skipped (defence in depth: manifest-valid files are normally closed, but a
# just-closed file whose watcher row landed moments ago is also not yet a
# safe upload candidate)
WRITING_GRACE_SECONDS = 120

HF_MIN_LFS = 10 * 1024 * 1024  # HF stores files >=10MB in LFS (sha256 known)
DEFAULT_DELETE_LARGER_THAN = 100 * 1024 * 1024


def load_manifest(warcs_dir):
    """Return {file_name: row} of the LAST manifest row per file (valid only)."""
    last = {}
    p = os.path.join(warcs_dir, 'manifest.jsonl')
    if os.path.exists(p):
        with open(p, 'r', encoding='utf-8') as f:
            for line in f:
                try:
                    row = json.loads(line)
                except Exception:
                    continue
                if row.get('file') and row.get('valid'):
                    last[row['file']] = row
    return last


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def local_candidates(warcs_dir, manifest, now=None, max_size=0):
    """[(local_path, name, sha256, size)] for valid files that still exist
    and are not being written (mtime older than WRITING_GRACE_SECONDS).

    max_size filters BEFORE hashing so excluded big files cost no disk read.

    The sha256 is ALWAYS recomputed from the file itself: a stale/edited
    manifest hash would cause a false 'skip' (missing upload), and the cost
    is trivial next to the upload itself."""
    import time
    now = now if now is not None else time.time()
    out = []
    for name, row in sorted(manifest.items()):
        path = os.path.join(warcs_dir, name)
        if not os.path.exists(path):
            continue
        size = os.path.getsize(path)
        if max_size and size > max_size:
            continue
        if now - os.path.getmtime(path) < WRITING_GRACE_SECONDS:
            print('skip (still being written?): %s' % name, file=sys.stderr)
            continue
        out.append((path, name, _sha256_file(path), size))
    return out


def cloud_index(api, repo):
    """{path_in_repo: {'size': int, 'sha256': str|None}} via list_repo_tree."""
    index = {}
    for entry in api.list_repo_tree(repo, repo_type='dataset', recursive=True,
                                    expand=True):
        sha = getattr(entry, 'lfs', None) and entry.lfs.sha256 or None
        index[entry.path] = {'size': getattr(entry, 'size', None), 'sha256': sha}
    return index


def small_file_matches(api, repo, path, local_sha):
    """True if the remote non-LFS file's CONTENT hash equals local_sha.

    Non-LFS files expose no sha256 in the tree listing, so download the
    content (they are tiny by definition) and hash it — size equality alone
    would miss a same-size content change.  The request carries the account
    token (get_token) because PRIVATE repos reject anonymous resolve calls
    with 401 — without it every small file would look like a mismatch and be
    re-uploaded every run."""
    import urllib.request
    from huggingface_hub.utils import get_token
    url = 'https://huggingface.co/datasets/%s/resolve/main/%s' % (repo, path)
    req = urllib.request.Request(url)
    token = get_token()
    if token:
        req.add_header('Authorization', 'Bearer %s' % token)  # never printed
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = resp.read()
    except Exception as e:
        print('  small_file_matches: fetch %s failed: %s' % (path, e),
              file=sys.stderr)
        return False
    return hashlib.sha256(data).hexdigest() == local_sha


def decide(name, sha, size, cloud, api=None, repo=None):
    """'skip' | 'upload' given the cloud index (cloud = {} when repo empty).

    Non-LFS entries (small files, sha256=None) are decided by DOWNLOADING the
    remote content and hashing it (size equality alone would miss a same-size
    content change)."""
    cur = cloud.get(name)
    if cur is None:
        return 'upload'
    if cur.get('sha256') and sha:          # LFS file: content-addressed check
        return 'skip' if cur['sha256'] == sha else 'upload'
    if api is not None and repo:
        return 'skip' if small_file_matches(api, repo, name, sha) else 'upload'
    if cur.get('size') == size:            # no api: fall back to size only
        return 'skip'
    return 'upload'


def should_delete(size, mode, larger_than):
    if mode == 'all':
        return True
    if mode == 'large':
        return size >= larger_than
    return False


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument('--warcs-dir', required=True)
    ap.add_argument('--repo', required=True, help='<owner>/cqmmgo_warcs')
    ap.add_argument('--readme', default=None,
                    help='README.md to upload to the repo root (English + '
                         'Chinese; skipped if identical content already there)')
    ap.add_argument('--delete', choices=['none', 'large', 'all'], default='none',
                    help="local deletion after a VERIFIED upload: 'none' "
                         '(default) keeps everything; large deletes files '
                         '>= --delete-larger-than; all deletes everything')
    ap.add_argument('--delete-larger-than', type=int,
                    default=DEFAULT_DELETE_LARGER_THAN,
                    help='with --delete large: threshold in bytes '
                         '(default %d = 100MB)' % DEFAULT_DELETE_LARGER_THAN)
    ap.add_argument('--max-size', type=int, default=0,
                    help='only upload files <= this many bytes (0 = all); '
                         'use a small value for a first trial run, e.g. '
                         '--max-size 1048576 uploads just the meta WARCs')
    ap.add_argument('--dry-run', action='store_true',
                    help='print decisions, upload/delete nothing')
    a = ap.parse_args(argv)

    try:
        from huggingface_hub import HfApi
    except ImportError:
        print('huggingface_hub not installed: '
              'pip install huggingface_hub', file=sys.stderr)
        return 2

    api = HfApi()  # token from HF_TOKEN env or cached login
    manifest = load_manifest(a.warcs_dir)
    cands = local_candidates(a.warcs_dir, manifest, max_size=a.max_size)
    if not cands:
        print('nothing to do (no valid local files)')
        return 0

    try:
        cloud = cloud_index(api, a.repo)
    except Exception as e:
        if a.dry_run:
            print('repo %s not listable (%s); continuing dry-run' % (a.repo, e))
            cloud = {}
        else:
            print('FATAL: repo %s not listable (%s). Create the PRIVATE repo '
                  'first (huggingface-cli repo create / web UI) or fix the '
                  'token, then re-run.' % (a.repo, e), file=sys.stderr)
            return 2

    n_up = n_skip = n_del = 0
    for path, name, sha, size in cands:
        action = decide(name, sha, size, cloud, api=api, repo=a.repo)
        if action == 'skip':
            n_skip += 1
            print('SKIP  %-46s sha256=%s (already on HF)' % (name, sha[:12]))
            # the remote copy is content-verified, so local deletion is lossless
            if should_delete(size, a.delete, a.delete_larger_than):
                os.remove(path)
                n_del += 1
                print('  deleted local %s (verified on HF)' % name)
            continue
        n_up += 1
        if a.dry_run:
            print('UPLOAD(dry) %-42s size=%d' % (name, size))
            continue
        print('upload %-46s size=%d ...' % (name, size), flush=True)
        api.upload_file(path_or_fileobj=path, path_in_repo=name,
                        repo_id=a.repo, repo_type='dataset',
                        commit_message='add %s' % name)
        # verify the remote hash now matches (content-addressed)
        cloud = cloud_index(api, a.repo)
        if decide(name, sha, size, cloud, api=api, repo=a.repo) != 'skip':
            print('  VERIFY FAILED for %s (kept local, retried next run)'
                  % name, file=sys.stderr)
            continue
        print('  ok (sha256=%s verified on HF)' % sha[:12])
        if should_delete(size, a.delete, a.delete_larger_than):
            os.remove(path)
            n_del += 1
            print('  deleted local %s (%d bytes >= threshold)'
                  % (name, size))

    if a.readme and os.path.exists(a.readme):
        with open(a.readme, 'rb') as f:
            rsha = hashlib.sha256(f.read()).hexdigest()
        cur = cloud.get('README.md')
        if a.dry_run:
            print('README.md would be uploaded if changed')
        elif cur is not None and \
                small_file_matches(api, a.repo, 'README.md', rsha):
            print('README.md already present (content identical)')
        else:
            api.upload_file(path_or_fileobj=a.readme,
                            path_in_repo='README.md', repo_id=a.repo,
                            repo_type='dataset', commit_message='update README')
            print('README.md uploaded/updated')
    print('done: %d uploaded, %d skipped, %d deleted%s' % (
        n_up, n_skip, n_del, ' (dry-run)' if a.dry_run else ''))
    return 0


if __name__ == '__main__':
    sys.exit(main())
