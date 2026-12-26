---
license: other
---

# cqmmgo warcs / 重庆购物狂 WARC 存档

WARC 1.1 (gzip) crawls of publicly visible pages of **go.cqmmgo.com** (a
Chongqing community forum, shutting down on 2026-12-31).  Content belongs to
the original posters and the forum.

**go.cqmmgo.com**（重庆购物狂论坛）2026-12-31 关站前的公开页面快照，WARC 1.1
（gzip）格式。内容版权归原作者及论坛所有。

## Files / 文件

- `cqm-<UTC timestamp>-NNNNN.warc.gz` — forum pages and posts.  **Files with
  a timestamp before `2026-12-26T165432` UTC also contain media (single-queue
  era); from `cqm-20261226T165432` on they are text-only.**  / 论坛页与帖子。
  **时间戳早于 `2026-12-26T165432`（UTC）的文件 media 与文字混在一起
  （单队列时期）；自 `cqm-20261226T165432` 起为纯文字。**
- `cqm-media-<UTC timestamp>-NNNNN.warc.gz` — media only (images, CSS), all
  from the dual-queue era / 仅媒体（图片、CSS），均为双队列时期产物
- `*-meta.warc.gz` — crawl-run metadata / 每轮抓取的元数据

Timestamps are embedded in the file names.  文件名内嵌 UTC 时间戳。
