# cqmmgo qwarc grabber

go.cqmmgo.com（重庆购物狂论坛）的 qwarc 0.2 抓取器：把原 seesaw/lua 版抓取逻辑
移植为 qwarc spec（Python），输出标准 WARC。

## 文件

| 文件 | 作用 |
|---|---|
| `cqmmgo_lib.py` | 纯函数库：URL→item 解析、页面结构完整性判定、媒体分类、退避、URL 构造；含 UA/常量 |
| `cqmmgo_spec.py` | qwarc spec：5 个 Item 类（forum/forum_pc/post/post_pc/media）、responseHandler、限速、发现入账 |
| `urls_db.py` | `urls.db` 发现账本（SQLite）：url/kind/status/http_code/fid/tid/source/found_in/found_at… |
| `warc_validate.py` | WARC 完整性校验（gzip member、记录头、digest、request↔response 成对、无截断） |
| `watcher_upload.py` | 轮询输出目录：校验已关闭 WARC → 上传 Internet Archive（官方 `ia upload`）→ manifest 记账；默认 `CQMMGO_UPLOAD=0` 不上传不删除 |
| `import_items.py` | 把 urls.db 中选定的 URL 导入 qwarc `items` 表（按 kind/status/fid 过滤） |
| `reset_errors.py` | 把 run.db 中 STATUS_ERROR 的 item 重置为 TODO（qwarc 0.2 不重试 ERROR item） |
| `deploy/loop.sh` | 抓取主循环：qwarc → import_items → 循环，直到 STOP；同时拉起 watcher |
| `deploy/restart_loop.sh` | 停止/重启抓取循环（优雅停止：STOP 后等待退出，超时才 kill） |
| `deploy/reset_and_start.sh` | 清空 run.db/urls.db/warcs/logs 后重新开始（需 `--yes-i-want-to-delete`） |
| `tests/` | 纯函数/账本/WARC 校验单测 + spec 逻辑单测（stub qwarc，无网络） |

## 运行环境

- **Linux + Python 3.7/3.8**（qwarc 硬约束：aiohttp==2.3.10，`loop=`/`asyncio.wait`
  旧语义；3.9+ 不行）。Windows 只能跑纯函数测试。
- 安装 qwarc 0.2 分支（需 setuptools_scm，clone 而非 tarball）：

  ```bash
  python3.8 -m venv venv && . venv/bin/activate
  git clone https://gitea.arpa.li/JustAnotherArchivist/qwarc.git
  cd qwarc && git checkout 0.2 && pip install -e .
  qwarc --version
  ```

## 运行

```bash
cd qwarc-port   # cqmmgo_lib/urls_db 必须可 import（或 PYTHONPATH=.）

# 方式 1：板块种子（fid 逗号分隔）
CQMMGO_FIDS=5,148,233 CQMMGO_DISCOVER_MODE=ledger \
  qwarc --log run.log --database run.db --warc out/cqm \
        --warcsplit 1073741824 --concurrency 1 cqmmgo_spec.py

# 方式 2：已有帖子 URL 列表（每行一个 URL）
CQMMGO_URLS_FILE=/path/posts.txt CQMMGO_DISCOVER=0 \
  qwarc --log run.log --database run.db --warc out/cqm \
        --warcsplit 1073741824 --concurrency 1 cqmmgo_spec.py
```

默认行为：`CQMMGO_DISCOVER=1`、`CQMMGO_DISCOVER_MODE=ledger`（发现项**只入
urls.db**，不自动入 items）、`CQMMGO_WAIT=5`、`CQMMGO_MEDIA_WAIT=5`、
`CQMMGO_MEDIA_RETRY=30`、`CQMMGO_IMG2_SKIP=1`。

发现项后续入队：

```bash
python import_items.py --urls-db urls.db --items-db run.db --kind post
```

## 正式抓取循环（`deploy/loop.sh`）

正式抓取用 `deploy/loop.sh`：**follow 模式**（`CQMMGO_DISCOVER_MODE=follow`）下
qwarc 运行中把新发现的帖子/翻页/媒体直接 `add_subitem` 进 run.db（qwarc 在
`_wait_for_free_task` 里每次任务完成后 `_insert_subitems`，所以 `process()` 里
`add_subitem` 立即生效、排在队尾），队列不会空 → WARC 持续写到
`--warcsplit 1GiB` 才切分。loop.sh 每轮仍跑 `import_items`（ledger new 项，
INSERT OR IGNORE 补漏）并拉起 watcher。

```bash
# BASE 为运行目录，PORT 为本仓库 checkout 路径（脚本已带默认值）
BASE=/srv/cqmmgo PORT=/opt/cqmmgo-port bash $PORT/deploy/loop.sh &

# 运维脚本（deploy/ 下，均接受 BASE/PORT 环境变量覆盖）
deploy/restart_loop.sh                  # 停掉 qwarc/loop/watcher 后重启（不动数据）
deploy/restart_loop.sh --dry-run        # 只看会停哪些进程
deploy/reset_and_start.sh --yes-i-want-to-delete  # 清空 run.db/urls.db/warcs/logs 后重起
```

环境变量（loop.sh 均可覆盖）：`FIDS`、`ITEM`（IA item 名）、`WAIT`（默认 2）、
`MEDIA_WAIT`（默认 5）、`CONCURRENCY`（默认 1）、`CQMMGO_UPLOAD`（默认 0）。

## 实测要点

- **每次 qwarc 启动用新时间戳前缀**（`--warc out/cqm-$(date +%Y%m%dT%H%M%S)`）：
  qwarc 的 `open(...,'xb')` 序号检测（从 0 数、遇已存在就跳过）在上传后删除本地
  文件的场景会把已用过的号重新用 → 与已上传文件同名覆盖。时间戳前缀保证永不
  复用（不改 qwarc 源码）。
- **队列优先级靠导入顺序**（qwarc 取 TODO 是 `WHERE status=0 LIMIT 1` 按 rowid）：
  `export_items` 按 **asset（js\* host 的 .js/.css）→ forum/forum_pc/post/post_pc
  → media（图片 + img2 的 css）** 排序，asset 行映射为 `media` itemType。
- **`url_kind` 分类**：只有 `js*` host 的 `.js/.css` 是 `asset`（高优）；
  `img2.citysbs.com` 的 `/css/` 树归 `media`（低优）。
- **img2 默认跳过**（`CQMMGO_IMG2_SKIP=1`）：img2 从不少网络环境不可达（TCP 黑洞）
  或 403 deny-by-ip，每次请求要耗满超时。跳过时**不发请求**，qwarc 标 DONE，
  ledger 记 `skipped`（跳过不是失败也不是被挡，可逆）；恢复尝试设
  `CQMMGO_IMG2_SKIP=0`，已跳过的 URL 可用 `import_items --status skipped` 重新入队。
- **getThreadView 的 perPage 策略**：先 perPage=15 page1；`page_info` 里没有
  `has_more` 标志，用 `start_index + per_page < count`（`has_more_comments()`；
  `max_page==1` 等价）判断是否有剩余：
  - `count <= 15` → 不发 perPage=1000 序列（15 的 page1 已覆盖）；
  - 有剩余 → 抓 perPage=1000 page1，翻页数用它**自己的** `max_page`（如 2760 条
    帖：15 的 max_page=184、1000 的 max_page=3 → 1000 只翻 3 页，不是 184 页），
    再补 perPage=15 的 2..max_page。
- **站点风控是 IP 级频控**：连续快速请求会触发连接 RST；`WAIT`/`MEDIA_WAIT`
  保守取 2s/5s，出现 403/RST 应退回更大间隔。
- **qwarc 0.2 `Item.fetch()` 没有 `timeout` 参数**：固定 aiohttp `Timeout(60)`；
  传 `timeout=` 会抛 `TypeError` 并使整个 item 变 STATUS_ERROR。`_get` 对
  `fetch()` 的 `TypeError` 降级为无响应（记录 ledger，不让 item 失败）。
  **ERROR item 恢复**：`reset_errors.py --items-db run.db --type <type>
  --match <substring>` 把 status=3 改回 0（qwarc 不重试 ERROR item；重置须在
  修复部署后做）。
- **异常/被删帖识别**：帖子被删或审核中时，wap 页返回 **200** 但 HTML 带
  `THREAD_MSG:"..."`（Nuxt SSR state，**仅 wap 有**；PC 版表现为持续 503）。
  实测两种文案：`THREAD_MSG:"出错了呀！"`（审核中/异常）、
  `THREAD_MSG:"帖子迷路找不到了，去看其他帖~ (2060002)"`（不存在/被删）。这些页
  仍含 `threadComment`/`maxPage` 等 SSR 骨架，光靠楼层标记会被误判健康。处理：
  `is_thread_error_page(html)`（正则 `THREAD_MSG:\s*"`，文案无关）命中 →
  handler 对该 200 响应返回 `writeToWarc=False`（**不存档坏页**）→ `Post.process`
  抛 `ItemAbandoned`（qwarc 标 STATUS_ERROR、不重试，ledger 记 `error`）→ 该帖
  API/dataminer/assets 全部跳过；`PostPc.process` 开局查 ledger：wap 的 post URL
  已 error/blocked/skipped 时直接放弃（不请求 PC 页）。
- **`STOP` 文件位置**：qwarc 检查的是**当前工作目录**下的 `STOP`；loop.sh 必须在
  `$BASE` 里跑 qwarc。qwarc 在**当前 item 完成后**退出。立刻 `kill` 会让当前
  WARC 截断（校验器拒绝，坏文件留本地记 valid=false）。
- **loop.sh 改动后必须重启 loop**：bash 按文件偏移读脚本，运行中覆盖行为不确定。
  重启前检查残留进程，避免多个 watcher 并行。
- **watcher 上传失败诊断**：不要加 `-q`——`ia upload -q` 会吞掉错误文本，rc=1
  无从判断原因。
- **IA 上删掉的 item 不能复用**：删除后 item 变 `is_dark: true`（metadata 里
  `files: []`，详情页 404），上传报 `Access Denied - This item has been taken
  offline`，且无法再删干净。换新 item 名即可。
- **meta WARC 不是 SQLite**：`*-meta.warc.gz` 是 qwarc 写的抓取环境元数据（种子/
  UA/IP 等，15KB 文本 WARC），每轮一个；`*_meta.sqlite`/`*_files.xml` 是 IA 在
  item 上自动生成的，与本项目 WARC 无关。
- **follow 模式跨板块**：论坛页的 `cross_board` 链接、帖子页的 `dataminer`（行业
  热帖）与 `recommented`（相关帖）都会 `_discover_post` → follow 模式下直接入队，
  抓取范围会从种子板块向外扩散。

## 上传（默认禁用）

`CQMMGO_UPLOAD=0`（默认）：`watcher_upload.py` 只做本地校验 + `manifest.jsonl`
记账，不调 IA、不需要 key、不删文件。

校验级别：`--validate deep|light|none`（不上传时默认 `light`）。
**deep 会把整个解压后的 WARC 全量缓存在内存**（`warc_validate` 的实现如此），
小内存机器（<1GB）校验几百 MB 的文件会被 OOM killer 杀掉；`light` 为 gzip 流式
CRC + sha256，内存只需几 MB。deep 用于大 WARC 前需先流式化重写。

### 上传工具：官方 `ia` CLI（internetarchive）

little-things 工具集（2020 年停更）里**没有 `ia-upload-stream`**，上传用官方
`internetarchive` CLI（5.x）：

```bash
python3 -m pip install internetarchive   # 提供 /usr/local/bin/ia
ia --version
```

`ia upload` 会自动建 item（`x-amz-auto-make-bucket`）、带重试；远端校验走
`https://archive.org/metadata/<item>` 比对 size == 本地 size。

### 配置凭据（二选一）

```bash
# 方式 A：配置文件（ia upload 自动读取）
mkdir -p ~/.config/internetarchive && chmod 700 ~/.config/internetarchive
cat > ~/.config/internetarchive/ia.ini <<'EOF'
[s3]
access = <access key>
secret = <secret key>
EOF
chmod 600 ~/.config/internetarchive/ia.ini

# 方式 B：环境变量
export IA_ACCESS_KEY_ID='<access key>'
export IA_SECRET_ACCESS_KEY='<secret key>'
```

key 在 https://archive.org/account/s3.php 生成；**不要写进 git、脚本、日志**；
泄露后回该页面重新生成即可。

### 启用上传

```bash
# 先 --once 试跑：只校验、上传一个小文件确认能通
CQMMGO_UPLOAD=1 python3 watcher_upload.py --out-dir out --item <item> --once

# 正式常驻（确认后再加 --delete-after-upload 删本地）
CQMMGO_UPLOAD=1 python3 watcher_upload.py --out-dir out --item <item> \
        --interval 60 --delete-after-upload
```

行为：
- `CQMMGO_UPLOAD=0` → 只校验写 `manifest.jsonl`，不调 IA、不删文件、不需要 key；
- `CQMMGO_UPLOAD=1` → 逐文件校验 → `ia upload --no-backup --retries 3 --sleep 10`
  → metadata API 比对远端 size → 写 manifest；
- 上传失败的文件不标记完成，下一轮轮询自动重试；
- 只有 `--delete-after-upload` 且 `uploaded and verified` 时才删本地文件；
- 坏 WARC（校验不通过）永不删、永不上传，只记账。

## 单测

```bash
python tests/test_cqmmgo.py        # 纯函数 + 账本 + WARC 校验
python tests/test_spec_logic.py    # spec handler/重试/种子（stub qwarc，无网络）
```

真实样本目录用环境变量 `CQMMGO_FIXTURES` / `CQMMGO_HTML_FIXTURES` 指定（缺样本
则相关测试跳过）。HTML 样本（GBK）需包含 p173.html / pc148_1.html / pc148_2.html /
wap_home.html 几个真实页面快照，用于结构 golden 测试。

## 已知限制

- qwarc 0.2 的并发依赖 spec 侧节流（`_pace`/`_pace_host` 全局时间戳 + sleep），
  `--concurrency > 1` 需先重做节流（如 `asyncio.Lock` 串行化）并重新验证速率与
  风控，当前默认 1。
- `warc_validate` deep 校验未流式化（见上传一节）。
- qwarc 写 WARC 不持 flock；watcher 判"文件已关闭"依赖 flock 尝试 + size 采样，
  对仍在写入的活跃文件存在误判窗口（上传场景需注意）。
