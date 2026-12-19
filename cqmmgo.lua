-- cqmmgo.lua - ArchiveTeam grab script for Chongqing Shopaholic (go.cqmmgo.com)
-- Skeleton based on sogouwenwen-grab / pillowfort-grab.
-- Item types (pipeline.py hands wget the REAL start URL; item-name://
-- pseudo URLs are NOT used -- wget-at drops unknown schemes, LESSONS §二):
--   forum:{fid}:page:{n}     wap forum list page
--   forum_pc:{fid}:page:{n}  PC forum list page (GBK, safeRedirect cookie gate)
--   post:{fid}:{tid}         wap thread detail (no cookie needed)
--   post_pc:{fid}:{tid}      PC thread detail (DORMANT: see GRAB_PC below)
--   media:{url}              CDN image/attachment (att%d+.citysbs.com;
--                            DNS survey 2026-12-18: att2/3/5/6 resolve)
-- Forum items do NOT download thread details: every tid found on a list
-- page is fed back as a post item (backfeed); cross-item URLs must never
-- be queued or set_item() would switch items mid-batch.
-- All tids are handled as strings: tids reach ~7.3e16 which exceeds
-- Lua double precision; never tonumber() a tid.

-- WAP mode (pipeline.py sets CQMMGO_WAP=1 on the wap run only): the same
-- item batch is crawled twice — this process takes the wap (UTF-8) pages,
-- the other run takes the PC (GBK) pages. find_item must type PC detail
-- pages as "post" outside wap mode so aborts/discoveries carry the real
-- batch names (post:...), and URL shapes follow the run, not the item.
local WAP_MODE = os.getenv("CQMMGO_WAP") == "1"

-- local trial page cap (CQMMGO_LOCAL_TEST=1 only; production uses
-- MAX_THREAD_PAGES). Raise CQMMGO_LOCAL_PAGES to archive full threads
-- locally for replay verification — the zero-backfeed gate stays on.
local LOCAL_PAGES = tonumber(os.getenv("CQMMGO_LOCAL_PAGES") or "1") or 1

local urlparse = require("socket.url")
local https = require("ssl.https")
local utf8 = require("utf8")
local html_entities = require("htmlEntities")

local item_dir = os.getenv("item_dir")
local warc_file_base = os.getenv("warc_file_base")
local local_test = os.getenv("CQMMGO_LOCAL_TEST") == "1"
-- backfeed target follows the pipeline's tracker host (local vs production)
local tracker_host = os.getenv("CQMMGO_TRACKER_HOST")
if not tracker_host or tracker_host == "" then
  tracker_host = "legacy-api.arpa.li"
end

-- Lua 5.1 seeds its PRNG with a fixed default: without an explicit seed
-- every worker produces identical backoff/random sequences (grab-patterns 03.6).
math.randomseed(os.time())

local item_type = nil
local item_name = nil
local item_value = nil

local tries = 0
local downloaded = {}
local addedtolist = {}
local abortgrab = false
local killgrab = false
local forbidden_count = 0
-- consecutive connection failures to go.cqmmgo.com itself (throttle /
-- loss window detector; reset by any successful response)
local site_fail_streak = 0

local discovered_outlinks = {}
local discovered_items = {}
local bad_items = {}
local ids = {}

local retry_url = false
local context = {}

local SITE = "https://go.cqmmgo.com"

-- Valid *.citysbs.com subdomains (DNS survey + rapiddns history + CT
-- logs, 2026-12-18):
--   att2 att3 att5 att6 attv1   content images (att) / VIDEOS (attv1)
--   img img2                    page icons; img2 also PC CSS + dot.gif
--   avatar2                     DEDICATED user-avatar CDN (/b/ /s/ /m/)
--   js2                         scripts/CSS (Nuxt + old-template)
--   js (bare, unreachable from arm), i2 i3 general (image-CDN aliases,
--   CNAME'd to the same nodes) exist but are NOT referenced in samples —
--   not whitelisted yet; extend here if they show up.
-- CT logs carry only the wildcard *.citysbs.com cert (no per-name
-- certs), so new subdomains can appear at any time — attv1 proved it.
-- Prefix matching below keeps att*/img*/avatar* covered without
-- per-name updates; anything unmatched falls to discovered_outlinks.
-- ASSET HOSTS: every site-owned *.citysbs.com subdomain family (NOT all
-- of them are CDNs — general is a generic node, js2 serves scripts).
-- allowed() uses this to pass site assets (JS/CSS/images) at the gate;
-- media item classification is is_media_url's job (below): since the
-- js2 media-ization (regress10) ALL asset hosts are media item domains
-- (att*/avatar*/js*/img* full-path; i%d*/general media-extension only).
-- is_asset_host is the coarser gate used by allowed() for requisites.
local function is_asset_host(host)
  return string.match(host, "^att[^/]*$") ~= nil
    or string.match(host, "^img[^/]*$") ~= nil
    or string.match(host, "^avatar[^/]*$") ~= nil
    or string.match(host, "^i%d*$") ~= nil
    or string.match(host, "^general") ~= nil
    or string.match(host, "^js[^/]*$") ~= nil
end
-- keep is_asset_host and is_media_url prefixes in sync when extending
-- (user decision 2026-12-18: att*/img*/avatar*/i*/general/js all
-- whitelisted now rather than waiting for each to appear in samples).
-- Pagination cap per thread (2026-12-19, user decision): **100** — the
-- site enforces a hard rule "threadViewAfter100Page": pages >100 of a
-- thread are captcha-gated (window.verification.loadCaptcha("sbs",
-- "threadViewAfter100Page", ...) with the challenge lib dun.js returning
-- 403 GLOBALLY, so the captcha cannot load for anyone, browsers included)
-- and the API equally returns an 82-byte empty JSON for page >100
-- (measured: max_page 276 thread, API pages 101/173 both empty). Pages
-- 101..max_page are therefore unreachable for the entire internet — we
-- archive the reachable 100 and feed the rest to the urls project.
-- Local trials use CQMMGO_LOCAL_PAGES instead.
local MAX_THREAD_PAGES = 100
local MAX_403_RETRIES = 3
-- media items: full-path whitelist on the att[123] CDN domains only
-- (user decision 2026-12-18; att1 is currently NXDOMAIN but the pattern
-- slot is kept). js2 is page requisites, not media.
-- DNS survey 2026-12-18 (arm, getent): att2/att3/att5/att6 RESOLVE,
-- att1/att4/att7-att10 are NXDOMAIN. Only att2/att3 have been observed
-- carrying cqmmgo assets; att5/att6 are 19lou-group CDN nodes kept
-- covered by the %d+ pattern (a non-existent domain never yields URLs
-- in page content, so the wide pattern has zero side effects).
local function is_media_url(url)
  local lower = string.lower(url)
  local host = string.match(lower, "^https?://([^/]+)/")
  if not host then
    return false
  end
  -- js* is a PURE asset domain (Nuxt chunks, old-template JS, CSS, icon
  -- PNGs) — everything on it is media, e.g.
  --   https://js2.citysbs.com/thread/62af986.js
  --   https://js2.citysbs.com/thread/img/heart_zan_animate.84f9b99.png
  -- att%d+ carries images, e.g.
  --   http://att3.citysbs.com/m320x/chongqing/2026/12/06/15/middle_3072x4096-155217_v3_15521796568798032_….jpg
  -- attv%d+ carries VIDEOS (.mp4 + .mp4.png posters, escaped \u002F form
  -- in wap JSON), e.g.
  --   http://attv1.citysbs.com/chongqing/2026/12/12/23/960x1706-147864_v3_15541797222852525_….mp4
  -- avatar%d* is the dedicated avatar CDN (b/s/m size dirs), e.g.
  --   https://avatar2.citysbs.com/b/6/1313/9a3e3be7b0ab498c318790db05f7ae53.jpg
  -- img%d* — ALL assets are media now, including img2's /css/ tree
  -- (unreachable domain: media-item bad/re-dispatch beats per-session
  -- repeat failures), e.g.
  --   https://img2.citysbs.com/img/0.7.8.50/forum/common/dot.gif
  if string.match(host, "^att") or string.match(host, "^avatar")
    or string.match(host, "^js") or string.match(host, "^img") then
    return true
  end
  -- i%d* / general are general-purpose nodes (CNAME'd to the same nodes,
  -- rapiddns): require a known media extension (an API/HTML page living
  -- there must not be misclassified as a media item).
  if string.match(host, "^i%d*$") or string.match(host, "^general") then
    local path = string.match(lower, "^https?://[^/]+/(.+)$")
    for _, ext in ipairs({ "%.jpe?g$", "%.png$", "%.gif$", "%.webp$", "%.mp4$" }) do
      if path and string.match(path, ext) then
        return true
      end
    end
    return false
  end
  return false
end
-- failing media resources: limited retries then SKIP (sogouwenwen pattern
-- research_notes §失效资源 — requeueing a permanently failing resource
-- loops forever). 403 is exempt: CDN geo-block means an overseas warrior
-- can still get it, so abort → tracker re-dispatch stays.
local MEDIA_MAX_TRIES = 5

-- Resolve a relative asset reference against the URL of the response it
-- appeared in. Forms handled: "path" (relative to the response dir),
-- "./path" (same), "/path" (site root of the response host), "//host/path"
-- and absolute URLs (returned unchanged). Real cases from the JS audit:
-- AM.js references "/lib/jquery.js" (root-relative), wap chunks reference
-- "img/404.….gif" (dir-relative, 200-verified).
local function absolutize(ref, base_url)
  if string.match(ref, "^https?://") or string.match(ref, "^//") then
    return ref
  end
  local base_root = string.match(base_url, "^(https?://[^/]+)/")
  if not base_root then
    return nil
  end
  if string.match(ref, "^/") then
    return base_root .. string.sub(ref, 2)
  end
  local base_dir = string.match(base_url, "^(https?://[^/]+/.*/)[^/]*$")
  if base_dir then
    local p = string.match(ref, "^%./(.+)$") or ref
    return base_dir .. p
  end
  return base_root .. ref
end

-- A failed START URL never triggers set_item (wget-at only calls it when
-- a download actually begins), so in httploop_result a media item that
-- cannot connect has item_type == nil. Identify it from the URL and
-- bad-mark it explicitly; without this, media connection failures lose
-- their bad-items record entirely (m1 arm trial 2026-12-18).
--
-- BUG-1 fix (incremental audit 2026-12-18, wget-lua recur.c/http.c
-- source-verified): httploop_result runs INSIDE retrieve_url, while
-- set_item only runs in get_urls AFTER retrieve_url returns — so
-- item_type at httploop time is ALWAYS the previous successful URL's
-- leftover value (or nil for the batch's first URL), never this URL's.
-- Item attribution must therefore come from find_item(url_str), never
-- from item_type. abort_inferred_item replaces abort_media_if_any for
-- ALL failure branches (403/404/status-0/5xx) and covers every item
-- type, not just media.
local function abort_inferred_item(url_str)
  local found = find_item(url_str)
  if found then
    abort_item(found["type"] .. ":" .. found["value"])
  else
    -- no item mapping (outlink-class URL): abort_item() is a safe
    -- no-op-ish fallback (bad_items[nil] does nothing in Lua)
    abort_item()
  end
end
-- PC (web) twin handling, 2026-12-18 redesign: the SAME item is archived
-- twice at the pipeline level (wap run (CQMMGO_WAP=1, mobile UA) + PC run (desktop UA)
-- with a preset marker cookie, WgetArgsPc in pipeline.py), so this script
-- no longer feeds back post_pc twins. All post_pc logic below (find_item
-- branches, PC-shaped pagination, PC list pages) is KEPT but DORMANT —
-- it still works if the tracker dispatches a legacy post_pc item, and
-- may be removed later if nothing re-activates it.
-- Alternative NOT implemented (recorded for the future): instead of the
-- preset cookie, one could parse safeRedirect_v2.htm's JS behaviour in
-- lua (extract the wrapper target and emulate its cookie+redirect
-- contract) — dropped because the marker cookie is a hard-coded constant.
local GRAB_PC = false

abort_item = function(item)
  abortgrab = true
  if not item then
    item = item_name
  end
  if not bad_items[item] then
    io.stdout:write("Aborting item " .. item .. ".\n")
    io.stdout:flush()
    bad_items[item] = true
  end
end

kill_grab = function(item)
  io.stdout:write("Aborting crawling.\n")
  io.stdout.flush()
  killgrab = true
end

read_file = function(file)
  if file then
    local f = assert(io.open(file, "rb"))
    local body = f:read("*all")
    f:close()
    return body
  else
    return ""
  end
end

processed = function(url)
  if downloaded[url] or addedtolist[url] then
    return true
  end
  return false
end

discover_item = function(target, item)
  if item ~= item_name and not target[item] then
    target[item] = true
    return true
  end
  return false
end

percent_encode_url = function(newurl)
  return string.gsub(newurl, "(.)", function(c)
    local b = string.byte(c)
    if b < 32 or b > 126 then
      return string.format("%%%02X", b)
    end
    return c
  end)
end

find_item = function(url)
  -- wap forum list page: /wap/forum-{fid}-{page}.html
  local fid, page = string.match(url, "^https?://go%.cqmmgo%.com/wap/forum%-(%d+)%-(%d+)%.html$")
  if fid then
    return { ["value"]=fid .. ":page:" .. page, ["type"]="forum" }
  end
  -- PC forum list page: /forum-{fid}-{page}.html
  fid, page = string.match(url, "^https?://go%.cqmmgo%.com/forum%-(%d+)%-(%d+)%.html$")
  if fid then
    return { ["value"]=fid .. ":page:" .. page, ["type"]="forum_pc" }
  end
  -- thread details: value MUST be "fid:tid" (matching the tracker item
  -- name "post:{fid}:{tid}") or set_item() would treat the item's own
  -- pagination/API URLs as a different item and reset mid-batch.
  -- wap thread detail: /wap/forum-{fid}-thread-{tid}-{page}-1-1-1.html
  local fid_, tid = string.match(url, "^https?://go%.cqmmgo%.com/wap/forum%-(%d+)%-thread%-(%d+)%-")
  if fid_ and tid then
    return { ["value"]=fid_ .. ":" .. tid, ["type"]="post" }
  end
  -- PC thread detail: /forum-{fid}-thread-{tid}-{page}-1-1.html
  fid_, tid = string.match(url, "^https?://go%.cqmmgo%.com/forum%-(%d+)%-thread%-(%d+)%-")
  if fid_ and tid then
    return { ["value"]=fid_ .. ":" .. tid, ["type"]=(WAP_MODE and "post_pc" or "post") }
  end
  -- safeRedirect wrapper around a PC thread detail
  local inner = string.match(url, "^https?://go%.cqmmgo%.com/safeRedirect_v?2?%.htm%?URL=(.+)$")
  if inner then
    inner = urlparse.unescape(inner)
    fid_, tid = string.match(inner, "^https?://go%.cqmmgo%.com/forum%-(%d+)%-thread%-(%d+)%-")
    if fid_ and tid then
      return { ["value"]=fid_ .. ":" .. tid, ["type"]=(WAP_MODE and "post_pc" or "post") }
    end
  end
  -- CDN asset. Static files (.js/.css) are page requisites, NOT items:
  -- they are queued via allowed()'s asset rule and must never make
  -- set_item() switch (each JS response arriving used to reset the
  -- post state machine here).
  if is_media_url(url) then
    return { ["value"]=url, ["type"]="media" }
  end
  return nil
end

set_item = function(url)
  if ids[url] then
    return nil
  end
  local found = find_item(url)
  if found then
    local new_item_type = found["type"]
    local new_item_value = found["value"]
    local new_item_name = new_item_type .. ":" .. new_item_value
    if new_item_name ~= item_name then
      finish_item()
      ids = {}
      context = {}
      context["threads"] = {}
      item_value = new_item_value
      item_type = new_item_type
      ids[url] = true
      abortgrab = false
      tries = 0
      retry_url = false
      forbidden_count = 0
      item_name = new_item_name
      print("Archiving item " .. item_name)
    end
  end
end

finish_item = function()
  if not item_name or abortgrab then
    return nil
  end
  if local_test then
    -- trial runs verify the pipeline end-to-end with truncated pages;
    -- completeness checks are production-only (design §六)
    return nil
  end
  if item_type == "forum" or item_type == "forum_pc" then
    if context["gone"] then
      -- the list page itself is 404: legitimate terminal state (forum
      -- emptied / seed page beyond the real page count) — accept
      return nil
    end
    if not context["list_seen"] then
      abort_item()
      return nil
    end
    if context["tid_count"] and context["tid_count"] < 30 then
      -- a healthy list page yields ~58 threads; below 30 usually means a
      -- truncated or gated page (retry via bad-items re-queue). Exception:
      -- the last page of a forum legitimately holds the remainder (< 58).
      -- A next-page link in the SSR marks a non-final page; without one we
      -- accept the page. If the markup never exposes next links this
      -- degrades to only rejecting empty-ish pages instead of looping
      -- forever on the tracker.
      local fid = string.match(item_value or "", "^(%d+):")
      local page = string.match(item_value or "", ":page:(%d+)$")
      local is_last = true
      if fid and page and context["list_html"] then
        local next_link = "forum-" .. fid .. "-" .. (tonumber(page) + 1) .. ".html"
        if string.find(context["list_html"], next_link, 1, true) then
          is_last = false
        end
      end
      if not is_last then
        io.stdout:write("Suspiciously few threads (" .. context["tid_count"] .. "); aborting for retry.\n")
        io.stdout:flush()
        abort_item()
      end
    end
  elseif item_type == "post" or item_type == "post_pc" then
    if context["gone"] then
      -- the thread itself is 404 (deleted): legitimate terminal state
      return nil
    end
    local tid = string.match(item_value or "", ":(%d+)$") or ""
    local thread = context["threads"][tid]
    if not thread then
      abort_item()
      return nil
    end
    if not thread["done"] then
      abort_item()
      return nil
    end
    -- SITE CAP (threadViewAfter100Page, measured 2026-12-19): pages >100
    -- are captcha-gated for the entire internet (dun.js 403s globally; the
    -- API returns empty JSON) — accepting the thread at 100 archived pages
    -- is the maximum ANY crawler can reach, not a grab failure.
    if thread["site_cap"] then
      io.stdout:write("\nThread " .. tid .. " accepted at site cap (pages 1.."
        .. MAX_THREAD_PAGES .. " archived; pages >100 are captcha-gated site-wide).\n")
      io.stdout:flush()
      return nil
    end
    -- the floors live in the getThreadView API pages: require the
    -- max_page oracle AND all API pages up to it (capped) before the
    -- item may finish (design §六: 分页抓满 maxPage). Exception: the
    -- oracle itself said "none" on API page 1 (empty/deleted thread) —
    -- accept, or the item would be requeued forever.
    local need = tonumber(thread["maxpage"] or "") or 0
    if need > MAX_THREAD_PAGES then
      need = MAX_THREAD_PAGES
    end
    local seen = 0
    for _ in pairs(thread["api_seen"] or {}) do
      seen = seen + 1
    end
    local missing = 0
    for _ in pairs(thread["api_missing"] or {}) do
      missing = missing + 1
    end
    local ok
    if need < 1 then
      ok = thread["oracle_none"] == true
    else
      -- 404'd floor pages (deleted) count as processed: they can never
      -- succeed, and demanding them would requeue the item forever
      ok = (seen + missing) >= need
    end
    if not ok then
      io.stdout:write("Thread " .. tid .. " incomplete (api pages " .. seen
        .. "/" .. need .. "); aborting for retry.\n")
      io.stdout:flush()
      abort_item()
    end
  end
end

allowed = function(url, parent)
  local lower = string.lower(url)

  if ids[url] then
    return true
  end

  -- token-free API endpoints queued by this script are always allowed.
  -- NOTE: url is already lowercased above, so the patterns must be too —
  -- a mixed-case pattern here NEVER matches and silently kills the whole
  -- API chain (found by trial run 2026-12-18).
  if string.find(lower, "getthreadview", 1, true)
    or string.find(lower, "getallseelistfromdataminerforwap", 1, true)
    or string.find(lower, "getuserinfobyuids", 1, true) then
    return true
  end

  -- page requisites (JS/CSS) from the site itself and its own CDN only —
  -- sogouwenwen pattern (research_notes §静态资源: domain whitelist, no
  -- third-party trackers). Nuxt chunks live on js2.citysbs.com.
  local asset_host = string.match(lower, "^https?://([^/]+)/")
  if asset_host and (asset_host == "go.cqmmgo.com" or is_asset_host(asset_host))
    and (string.match(lower, "%.js$") or string.match(lower, "%.css")) then
    return true
  end

  -- our CDN's image/video files reached via check() (CSS url(), img
  -- src): media items discovered by extract_media_urls bypass allowed()
  -- entirely (they go straight to discovered_items), but url()/img-src
  -- references need this rule to pass the gate.
  if asset_host and is_asset_host(asset_host)
    and (string.match(lower, "%.jpe?g$") or string.match(lower, "%.png$")
      or string.match(lower, "%.gif$") or string.match(lower, "%.webp$")
      or string.match(lower, "%.mp4$")) then
    return true
  end

  for _, pattern in pairs({
    "^https?://go%.cqmmgo%.com/login",
    "^https?://go%.cqmmgo%.com/user/profile",
    "^https?://go%.cqmmgo%.com/mip",
    "^https?://go%.cqmmgo%.com/archiver",
    "^https?://go%.cqmmgo%.com/attachment",
  }) do
    if string.match(lower, pattern) then
      return false
    end
  end

  local found = find_item(url)
  if found then
    local new_item = found["type"] .. ":" .. found["value"]
    if new_item == item_name then
      return true
    end
    -- any other item's URLs (other threads' details etc.) are never
    -- queued here: they belong to their own items and reach the grab
    -- via backfeed. Queuing them would switch items mid-batch.
    return false
  end

  -- any other host (CDN handled as media items, everything else is an
  -- outlink for the urls project)
  if not string.match(lower, "^https?://go%.cqmmgo%.com/") then
    discover_item(discovered_outlinks, string.match(percent_encode_url(url), "^([^%s]+)"))
    return false
  end

  -- same-host URL with no item mapping (nav paths, topic/special pages,
  -- anything not forum/thread/CDN): feed to the urls project instead of
  -- silently dropping it. List-page pagination and other forums' list
  -- URLs hit the found-branch above and are already covered by seeds,
  -- so they add no noise here.
  discover_item(discovered_outlinks, string.match(percent_encode_url(url), "^([^%s]+)"))
  return false
end

wget.callbacks.download_child_p = function(urlpos, parent, depth, start_url_parsed, iri, verdict, reason)
  return false
end

decode_codepoint = function(newurl)
  newurl = string.gsub(
    newurl, "\\[uU]([0-9a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F])",
    function(s)
      -- pcall: lone surrogates / invalid codepoints would raise and kill
      -- the whole get_urls callback (all discoveries of the page lost)
      local ok, ch = pcall(utf8.char, tonumber(s, 16))
      if ok then
        return ch
      end
      return ""
    end
  )
  return newurl
end

local function extract_tids(html)
  local tids = {}
  for fid, tid in string.gmatch(html, "forum%-(%d+)%-thread%-(%d+)%-") do
    tids[tid] = fid
  end
  return tids
end

local function extract_maxpage(html)
  -- wap SSR embeds threadComment maxPage / maxPage="N"; API JSON uses
  -- page_info.max_page. Prefer the JSON shape (unambiguous), fall back
  -- to SSR shapes anchored to threadComment / data-maxPage.
  -- "0" is normalized to nil (incremental audit RISK-3): an empty/zero-
  -- floor thread must take the safe "unknown maxpage" path (API page 1
  -- gets queued, oracle_none gets set) — treating 0 as a real value
  -- would queue nothing and finish_item would loop forever.
  local maxpage = string.match(html, '"max_page"%s*:%s*"(%d+)"')
  if not maxpage then
    maxpage = string.match(html, 'threadComment[^}]*maxPage"%s*:%s*"(%d+)"')
  end
  if not maxpage then
    maxpage = string.match(html, 'data%-maxPage="(%d+)"')
  end
  if maxpage == "0" then
    return nil
  end
  return maxpage
end

local function extract_media_urls(html)
  local urls = {}
  if not html or html == "" then
    return urls
  end
  -- normalize escapes and protocol-relative //host to https://host so a
  -- single pattern set covers every form (attv1 videos arrive as
  -- http:\u002F\u002F…; PC templates use // for scripts/CSS already)
  local norm = string.gsub(html, "\\u002F", "/")
  norm = string.gsub(norm, '"//', '"https://')
  -- media prefixes: att* images+videos, avatar* avatars, i%d*/general
  -- image-CDN aliases (user decision 2026-12-18); is_media_url filters
  for _, prefix in ipairs({ "att", "avatar", "i%d*", "general", "js" }) do
    for url in string.gmatch(norm, "https?://" .. prefix .. "[^/%s\"'<>)]*%.citysbs%.com/[^%s\"'<>)]+") do
      if is_media_url(url) then
        urls[url] = true
      end
    end
    for url in string.gmatch(norm, "//" .. prefix .. "[^/%s\"'<>)]*%.citysbs%.com/[^%s\"'<>)]+") do
      local u = "https:" .. url
      if is_media_url(u) then
        urls[u] = true
      end
    end
  end
  -- img* (incl. img2's /css/ tree) — all assets are media now
  for url in string.gmatch(norm, "https?://img[^/%s\"'<>)]*%.citysbs%.com/[^%s\"'<>)]+") do
    if is_media_url(url) then
      urls[url] = true
    end
  end
  for url in string.gmatch(norm, "//img[^/%s\"'<>)]*%.citysbs%.com/[^%s\"'<>)]+") do
    local u = "https:" .. url
    if is_media_url(u) then
      urls[u] = true
    end
  end
  return urls
end

wget.callbacks.get_urls = function(file, url, is_css, iri)
  local urls = {}

  downloaded[url] = true

  local function fix_case(newurl)
    if not string.match(newurl, "^https?://[^/]") then
      return newurl
    end
    if string.match(newurl, "^https?://[^/]+$") then
      newurl = newurl .. "/"
    end
    local a, b = string.match(newurl, "^(https?://[^/]+/)(.*)$")
    return string.lower(a) .. b
  end

  local function check(newurl, headers)
    if not newurl then
      return nil
    end
    newurl = html_entities.decode(decode_codepoint(newurl))
    newurl = string.gsub(newurl, "\\/", "/")
    newurl = string.match(newurl, "^%s*(.-)%s*$")
    newurl = fix_case(newurl)
    if not string.match(newurl, "^https?://") or string.match(newurl, "[%s\\]") then
      return nil
    end
    local url_ = string.match(newurl, "^([^#]+)")
    while string.match(url_, "&amp;") do
      url_ = string.gsub(url_, "&amp;", "&")
    end
    if not processed(url_) and allowed(url_) then
      table.insert(urls, {
        url=url_,
        headers=headers or {}
      })
      addedtolist[url_] = true
      addedtolist[newurl] = true
      return true
    end
  end

  local function discover_post_pair(fid, tid)
    -- every discovered thread becomes a post item AND (when GRAB_PC) its
    -- PC web twin for the GBK/SSR comparison archive
    discover_item(discovered_items, "post:" .. fid .. ":" .. tid)
    if GRAB_PC then
      discover_item(discovered_items, "post_pc:" .. fid .. ":" .. tid)
    end
  end

  local function queue_threadview_api(fid, tid, seq, from_page, to_page)
    -- TWO PARALLEL API SEQUENCES per thread (user decision 2026-12-19):
    --   seq=1000: data-complete (perPage=1000 VERIFIED stable 200 xN;
    --     a 2760-floor thread = 3 pages with CONTINUOUS floor coverage:
    --     page1 floors 1..1000, page2 1004..2000, page3 2003..2760 —
    --     gaps are deleted floors; 505 items/response cap confirmed
    --     benign). 3 pages cover what perPage=100 needed 28 for.
    --   seq=15:  replay-compatible (the stock wap frontend XHRs
    --     perPage=15; without this sequence the replayed page's
    --     scroll-load finds no matching WARC entries and the archived
    --     page loses its floors). Floor sets duplicate each other; kept
    --     separate because the replay matcher compares full URLs
    --     including perPage. Chained per response, stops at the site's
    --     100-page gate (empty 82B response at page 101+).
    -- VOLUME (measured 2026-12-19, tid 175901327818956970): perPage is
    -- freely interchangeable (floor-set proof: 2x perPage=100 == 1x
    -- perPage=200, identical 137-floor and pid sets; "missing" items
    -- within a page's floor range are deleted floors, not truncation).
    -- perPage=1000 verified stable (per_page echoes 1000, max_page 3,
    -- 505 items page 1, last-page updated_at fresh 2026-12-12, ~3.4
    -- KB/floor; API path NOT dun-gated — zero captcha strings in any
    -- response). perPage 2000 -> TCP timeout, 3000/10000 -> 504 gateway
    -- (items/response capped ~505 server-side regardless of perPage).
    for p = from_page, to_page do
      check(SITE .. "/api/app/getThreadView?bid=" .. fid
        .. "&fid=" .. fid .. "&tid=" .. tid
        .. "&page=" .. tostring(p) .. "&perPage=" .. tostring(seq)
        .. "&uid=0&nextDate=0&authorUid=0&sortBy=0&showType=0&SOURCE=browser")
    end
  end

  local function queue_dataminer(tid)
    -- getAllSeeListFromDataminerForWap lists related/hot threads of the
    -- same industry (including deep-inventory threads the list pages
    -- never show); grabbed per thread for tid discovery.
    check(SITE .. "/api/recommend/getAllSeeListFromDataminerForWap"
      .. "?cityName=chongqing&tid=" .. tid .. "&SOURCE=browser")
  end

  local function queue_userinfo(uid)
    -- getUserInfoByUids returns full public user profiles (name, group,
    -- rank, avatar CDN paths) anonymously; one call per thread author.
    -- 2026-12-18: a separate user:{uid} item type was considered and
    -- REJECTED — this API call already covers the entire public profile
    -- within the thread session, the profile HTML page is 302
    -- login-walled (no public content), and avatar CDN paths inside the
    -- JSON are picked up by the generic media extractor. No user item.
    if uid and uid ~= "0" then
      check(SITE .. "/api/user/getUserInfoByUids?uids=" .. uid .. "&SOURCE=browser")
    end
  end

  set_item(url)

  -- abort guard must run AFTER set_item(): a new batch item's start URL
  -- arrives here too, and set_item() is what resets abortgrab (switch
  -- block). Guarding before it would leave abortgrab stuck forever and
  -- every remaining item of the batch silently skipped (yet reported
  -- done). From here on, an aborted item's leftover queue URLs simply
  -- drain (return {}).
  if abortgrab then
    return {}
  end

  local html = nil
  if item_type ~= "media" then
    html = read_file(file)
  end

  if item_type == "forum" or item_type == "forum_pc" then
    context["list_seen"] = true
    context["list_html"] = html
    local tids = extract_tids(html)
    local count = 0
    -- thread details are NOT downloaded in this session: every tid is fed
    -- back as a post item (design §二). Queuing them here would make
    -- set_item() switch items mid-batch and reset the context.
    -- Local test truncates discovery at 3 tids per page (design §六).
    local limit = local_test and 3 or math.huge
    for tid, fid in pairs(tids) do
      count = count + 1
      if count <= limit then
        if item_type == "forum" then
          discover_post_pair(fid, tid)
        else
          -- PC list page is the comparison chain: PC threads only
          discover_item(discovered_items, "post_pc:" .. fid .. ":" .. tid)
        end
      end
    end
    context["tid_count"] = count
    -- board discovery from ANY page (user 2026-12-18): every
    -- forum-{fid}-{page}.html link feeds back a forum item (breadcrumbs,
    -- nav, cross-board links find boards the seed list may have missed);
    -- a newly-seen board also gets its PC list page 1 fed back (dual-run
    -- coverage, matching the seed's wap+pc pairing). Seeds only carry
    -- page 1 per board — deeper pages come from the SSR next-link chain
    -- (below, same fid only).
    if html and html ~= "" then
      for bfid, bpage in string.gmatch(html, "forum%-(%d+)%-(%d+)%.html") do
        if discover_item(discovered_items, "forum:" .. bfid .. ":page:" .. bpage) then
          discover_item(discovered_items, "forum_pc:" .. bfid .. ":page:1")
        end
      end
    end
    -- pinned/notice posts: PC list pages reference them as
    -- /newtag-thread-{tid}-1 (short legacy tids — 273/274/797220/797514
    -- verified 200 on the wap detail; the newtag link itself 302s to the
    -- /app/ view). Feed back as post:{fid}:{tid} (wap detail is the
    -- primary source). fid comes from the current item's context.
    if item_value and html and html ~= "" then
      local ctx_fid = string.match(item_value, "^(%d+):")
      if ctx_fid then
        for ntid in string.gmatch(html, "newtag%-thread%-(%d+)%-1") do
          discover_item(discovered_items, "post:" .. ctx_fid .. ":" .. ntid)
        end
      end
    end
    -- adjacent-page discovery (seed design 2026-12-18): seeds only carry
    -- each board's page 1; the next-page link found in the SSR feeds back
    -- the following list page as its own item (a different item — NEVER
    -- check()'d here, that would set_item-switch mid-batch). Applies to
    -- BOTH list-page kinds: forum (wap) sessions chain forum items,
    -- forum_pc (PC) sessions chain forum_pc items.
    -- UNCERTAIN, not settled: whether the wap and PC list pages list the
    -- SAME thread subset. They differ in per-page count (~37 wap vs ~12-20
    -- PC), link shape (forum-fid-thread-… vs newtag-thread-… for pinned
    -- posts) and possibly ordering/stickiness — so each list is chained
    -- to its own end and the union is what gets archived.
    if item_value and (item_type == "forum" or item_type == "forum_pc") then
      local list_fid = string.match(item_value, "^(%d+):")
      local list_page = tonumber(string.match(item_value, ":page:(%d+)$"))
      local next_kind = (item_type == "forum_pc") and "forum_pc" or "forum"
      if list_fid and list_page and html then
        for next_fid, next_page in string.gmatch(html, "forum%-(%d+)%-(%d+)%.html") do
          local np = tonumber(next_page)
          if next_fid == list_fid and np and np > list_page and np <= list_page + 1 then
            discover_item(discovered_items, next_kind .. ":" .. next_fid .. ":page:" .. np)
          end
        end
      end
    end
    io.stdout:write("List page yielded " .. count .. " threads.\n")
    io.stdout:flush()

  elseif item_type == "post" or item_type == "post_pc" then
    local item_fid, tid = string.match(item_value or "", "^(%d+):(%d+)$")
    if not tid then
      tid = item_value or ""
      item_fid = nil
    end
    local thread = context["threads"][tid]
    if not thread then
      thread = { ["fid"]=item_fid, ["done"]=false, ["maxpage"]=nil, ["api_seen"]={} }
      context["threads"][tid] = thread
    end
    if not thread["api_seen"] then
      thread["api_seen"] = {}
    end
    if not thread["fid"] then
      local fid = string.match(html or "", "forum%-(%d+)%-thread%-" .. tid)
      if fid then
        thread["fid"] = fid
      end
    end
    local maxpage = extract_maxpage(html or "")
    if maxpage then
      thread["maxpage"] = maxpage
    end
    -- SITE CAP (2026-12-19, user decision): pages >100 are captcha-gated
    -- site-wide ("threadViewAfter100Page" + dun.js 403 for everyone; API
    -- pages >100 return an 82-byte empty JSON). When the oracle says the
    -- thread has more pages than we may fetch, mark the thread capped and
    -- feed the unreachable pages to the urls project (re-dispatch
    -- channel for a future re-crawl); finish_item accepts the thread at
    -- the cap. Logged in English for the warrior log.
    local mp_num = tonumber(maxpage) or 0
    if mp_num > MAX_THREAD_PAGES then
      thread["site_cap"] = true
      local cap_fid = thread["fid"] or item_fid or ""
      local feed_top = math.min(mp_num, MAX_THREAD_PAGES + 5000)
      for p = MAX_THREAD_PAGES + 1, feed_top do
        discover_item(discovered_outlinks, SITE .. "/forum-" .. cap_fid
          .. "-thread-" .. tid .. "-" .. p .. "-1.html")
      end
      io.stdout:write("\nSite cap: thread has " .. mp_num .. " pages but pages >"
        .. MAX_THREAD_PAGES .. " are captcha-gated site-wide (threadViewAfter100Page); "
        .. "archiving 1.." .. MAX_THREAD_PAGES .. " and feeding pages "
        .. (MAX_THREAD_PAGES + 1) .. ".." .. feed_top .. " to the urls project.\n")
      io.stdout:flush()
    end
    -- current page number from the URL (post_pc arrives via a
    -- safeRedirect wrapper; unwrap it first)
    local current_url = url
    local wrapped = string.match(url, "safeRedirect_v?2?%.htm%?URL=(.+)$")
    if wrapped then
      current_url = urlparse.unescape(wrapped)
    end
    local page = tonumber(string.match(current_url, "forum%-%d+%-thread%-" .. tid .. "%-(%d+)%-"))
    if not page then
      page = 1
    end
    -- queue remaining pages of this thread (path pagination). URL shape
    -- follows the item type: wap pages end "-{p}-1-1.html", PC pages
    -- "-{p}-1.html" (mixing them would make find_item retype the item).
    -- Local test caps pagination at page 1 (design §六 trial truncation).
    if maxpage then
          -- cap: production = MAX_THREAD_PAGES (site rule); local trials use
    -- LOCAL_PAGES, clamped to the same 100 (pages >100 are blank for
    -- everyone, locally too — threadViewAfter100Page is not env-dependent)
    local cap
    if local_test then
      cap = math.min(LOCAL_PAGES, MAX_THREAD_PAGES)
    else
      cap = MAX_THREAD_PAGES
    end
      local target = math.min(tonumber(maxpage) or 0, cap)
      if target > page then
        local base = SITE .. (WAP_MODE and "/wap/forum-" or "/forum-")
          .. (thread["fid"] or "") .. "-thread-" .. tid
        for p = page + 1, target do
          if not WAP_MODE then
            check(base .. "-" .. p .. "-1.html")
          else
            check(base .. "-" .. p .. "-1-1.html")
          end
        end
      end
      -- TWO PARALLEL API chains seeded at their page 1 (R3); each
      -- response queues its own next page (chained), stopping at
      -- max_page / LOCAL_PAGES / site_cap. Once the site is offline
      -- there is no retry, so each thread is archived in both
      -- representations.
      queue_threadview_api(thread["fid"] or "", tid, 1000, 1, 1)
      queue_threadview_api(thread["fid"] or "", tid, 15, 1, 1)
    else
      -- maxPage unknown: still take a JSON backup of page 1 so the
      -- thread is never archived in a single representation only.
      queue_threadview_api(thread["fid"] or "", tid, 1000, 1, 1)
      queue_threadview_api(thread["fid"] or "", tid, 15, 1, 1)
    end
    -- industry hot/recommended threads (deep-inventory tids the list
    -- pages never show) + tid discovery
    queue_dataminer(tid)
    -- related threads: recommentedList / related blocks
    for related_fid, related_tid in string.gmatch(html or "", "forum%-(%d+)%-thread%-(%d+)%-") do
      if related_tid ~= tid and related_fid ~= (thread["fid"] or "") then
        discover_post_pair(related_fid, related_tid)
      end
    end
    -- thread author uid -> public user profile (anonymous API)
    local author_uid = string.match(html or "", '"uid"%s*:%s*"(%d+)"')
    if not author_uid then
      author_uid = string.match(html or "", 'data%-uid="(%d+)"')
    end
    queue_userinfo(author_uid)
    thread["done"] = true
    io.stdout:write("Thread " .. tid .. " complete (maxpage=" .. tostring(maxpage) .. ").\n")
    io.stdout:flush()

  elseif item_type == "media" then
    -- nothing further to discover from an image
  end

  -- getThreadView JSON page 1 carries page_info.max_page (clean JSON,
  -- unlike the minified SSR variable references). Use it as the pagination
  -- oracle: queue the remaining HTML pages and API pages of this thread.
  -- fid/tid come from the current item context (item_value = "fid:tid"):
  -- parsing them out of the response URL is fragile (a leading-space
  -- pattern once matched nothing and silently disabled this oracle).
  if string.find(url, "getThreadView", 1, true) then
    local seq = tonumber(string.match(url, "[?&]perPage=(%d+)")) or 1000
    local body = html or ""
    local maxpage = string.match(body, '"max_page"%s*:%s*"(%d+)"')
    if not maxpage then
      maxpage = string.match(body, '"max_page"%s*:%s*(%d+)')
    end
    local fid_ = string.match(item_value or "", "^(%d+):")
    local tid_ = string.match(item_value or "", ":(%d+)$")
    local page_ = string.match(url, "[%?&]page=(%d+)")
    local thread_ = (tid_ and context["threads"][tid_]) or nil
    if tid_ and not thread_ then
      thread_ = { ["fid"]=fid_, ["done"]=false, ["maxpage"]=nil, ["api_seen"]={} }
      context["threads"][tid_] = thread_
    end
    if thread_ then
      if not thread_["api_seen"] then
        thread_["api_seen"] = {}
      end
      if page_ then
        thread_["api_seen"][page_] = true
      end
      -- empty JSON for a page >1 (82 bytes, no max_page/floors): the
      -- site's 100-page captcha rule (measured 2026-12-19). Mark capped —
      -- finish_item accepts the thread at the cap.
      if page_ and tonumber(page_) > 1 and not maxpage and thread_ then
        thread_["site_cap"] = true
      end
      if page_ == "1" then
        -- API page 1 arrived: an absent max_page here means the thread is
        -- empty or deleted (≤ one page of floors). Mark it so finish_item
        -- accepts the item instead of aborting it into an endless
        -- tracker requeue loop.
        thread_["oracle_seen"] = true
        if not maxpage then
          thread_["oracle_none"] = true
        end
      end
      if maxpage and not thread_["maxpage"] then
        -- the JSON oracle IS the thread's maxpage (wap SSR's is a minified
        -- variable reference, unextractable); without this finish_item's
        -- need stays 0 and the item aborts forever
        thread_["maxpage"] = maxpage
      end
    end
    if maxpage then
      local target = tonumber(maxpage)
      -- HTML back-pages follow the run's URL shape; local trials cap
      -- pages at CQMMGO_LOCAL_PAGES (production up to MAX_THREAD_PAGES).
      if fid_ and tid_ and target > 1 and target <= MAX_THREAD_PAGES
        and (not local_test or target <= LOCAL_PAGES) then
        local base = SITE .. (WAP_MODE and "/wap/forum-" or "/forum-")
          .. fid_ .. "-thread-" .. tid_ .. "-"
        for p = 2, target do
          if not WAP_MODE then
            check(base .. p .. "-1.html")
          else
            check(base .. p .. "-1-1.html")
          end
        end
      end
    end
    -- CHAIN: this API response queues the next page of the SAME sequence
    -- (per-1000 data chain / per-15 replay chain), within the oracle
    -- range, LOCAL_PAGES (local trials) and the site's 100-page gate.
    if fid_ and tid_ and page_ then
      local nextp = tonumber(page_) + 1
      local mp = tonumber(thread_ and thread_["maxpage"] or "") or nextp
      local hard = local_test and LOCAL_PAGES or 100
      if nextp <= mp and nextp <= hard then
        queue_threadview_api(fid_, tid_, seq, nextp, nextp)
      end
    end
  end

  -- dataminer JSON: industry hot threads, including deep-inventory tids
  -- the list pages never show. Extract every thread URL in the body
  -- (no JSON field-order assumptions; entries embed their forum URL).
  if string.find(url, "getAllSeeListFromDataminerForWap", 1, true) then
    local body = html or ""
    for bid, tid in string.gmatch(body, "forum%-(%d+)%-thread%-(%d+)%-") do
      discover_post_pair(bid, tid)
    end
  end

  -- Asset references (script/link/url()): SPLIT by ownership.
  --   * site-owned asset domains (js*/att*/img*/avatar*/i*/general —
  --     is_asset_host) become media ITEMS via discover: js2's JS/CSS got
  --     typed as media by is_media_url, and check()-queuing them would
  --     set_item-switch the session mid-batch (regress9 bad-items
  --     proved it). Globally unique assets belong to their own items.
  --   * go.cqmmgo.com requisites keep check() (session-local, no item
  --     mapping); third-party URLs reach allowed() which outlinks them.
  local function feed_asset(asset)
    local ahost = string.match(string.lower(asset), "^https?://([^/]+)/")
      or string.match(asset, "^//([^/]+)/")
    if ahost and is_asset_host(ahost) then
      discover_item(discovered_items, "media:" .. asset)
    else
      check(asset)
    end
  end
  if html and html ~= "" then
    -- URL part is UNCONSTRAINED (any non-quote run): relative refs
    -- ("js/app.js", "/lib/x.js", "./x.png") are resolved by absolutize
    -- against the response URL (JS bundles embed dir-relative asset
    -- paths, e.g. img/404.….gif inside wap chunks — verified 200).
    for asset in string.gmatch(html, '<script[^>]+src="([^"]+%.js[^"]*)"') do
      local abs = absolutize(asset, url)
      if abs then
        feed_asset(abs)
      end
    end
    for asset in string.gmatch(html, '<link[^>]+href="([^"]+%.css[^"]*)"') do
      local abs = absolutize(asset, url)
      if abs then
        feed_asset(abs)
      end
    end
  end

  -- inside CSS files: url() references (backgrounds, icons, animations).
  -- Real sample: wap pages inline
  -- url(https://js2.citysbs.com/thread/img/heart_zan_animate.84f9b99.png)
  -- — the like animation, never fetched while CDN assets were check()'d.
  -- Relative url(img/x.png) resolved by absolutize too.
  if is_css and html and html ~= "" then
    for asset in string.gmatch(html, "url%(['\"]?([^)'\"]+)['\"]?%)") do
      local abs = absolutize(asset, url)
      if abs then
        feed_asset(abs)
      end
    end
  end

  -- CDN media discovered anywhere in this page become media items
  if html and html ~= "" then
    local media = extract_media_urls(html)
    for url_, _ in pairs(media) do
      discover_item(discovered_items, "media:" .. url_)
    end
  end

  return urls
end

wget.callbacks.httploop_result = function(url, err, http_stat)
  -- kill_grab aborts the whole process: the batch is re-queued by the
  -- tracker after WgetDownload rejects the IO_FAIL exit code.
  if killgrab then
    return wget.actions.ABORT
  end

  local sleep_time = 60
  local status_code = http_stat["statcode"]

  -- a successful connection+response proves the throttle/loss window has
  -- passed: reset the site-failure streak
  if status_code > 0 then
    site_fail_streak = 0
  end

  if status_code == 0 then
    local url_str0 = ""
    if type(url) == "table" then
      url_str0 = tostring(url["url"] or "")
    elseif type(url) == "string" then
      url_str0 = url
    end
    -- img2 is unreachable from many vantage points (2026-12-18): TCP
    -- timeout from arm; from the user's line (Beijing Fengtai direct)
    -- and a Japan direct connection it answers 403 with the response
    -- header "x-exception-info: deny by ip access rule" — a
    -- deterministic CDN IP rule, so retrying never helps. media items
    -- are single-URL items, so abort_item marks exactly that URL bad
    -- and SetBadUrls re-queues it — another warrior (possibly with a
    -- vantage point img2 accepts) retries it; the tracker's re-dispatch
    -- cap prevents an endless loop. Non-item requisites (its CSS) have
    -- no bad channel and are simply abandoned.
    if string.find(string.lower(url_str0), "img2.citysbs.com", 1, true) then
      abort_inferred_item(url_str0)
      return wget.actions.EXIT
    end
    -- network error (TCP black hole, timeout): wget's err switch retries
    -- these FOREVER under --tries inf unless lua counts and gives up.
    -- EXIT abandons the current URL and moves on to the queue.
    tries = tries + 1
    local main_site = string.match(string.lower(url_str0), "^https?://go%.cqmmgo%.com/") ~= nil
    -- media = is_media_url via find_item (item_type is a stale leftover
    -- at httploop time — BUG-1, see abort_inferred_item)
    local found0 = find_item(url_str0)
    local media_failure = found0 ~= nil and found0["type"] == "media"
    -- give-up limits (user 2026-12-18): main-site 10 — throttle/loss
    -- windows can last minutes, so wait longer before abandoning —
    -- media 5, other URLs 9
    local limit = (media_failure and MEDIA_MAX_TRIES) or (main_site and 10) or 9
    if tries >= limit then
      if media_failure then
        -- give up on a permanently failing resource: bad-mark it (via
        -- abort_inferred_item) so SetBadUrls re-queues it — another
        -- warrior with a different vantage point retries. NOTE: the
        -- anti-loop safety net is the tracker's re-dispatch cap
        -- (UNVERIFIED — confirm with tracker admins before production);
        -- without a cap a site-wide unreachable resource would cycle.
        io.stdout:write("\nMedia resource unreachable after " .. tries .. " tries; skipping.\n")
        io.stdout:flush()
        abort_inferred_item(url_str0)
        return wget.actions.EXIT
      end
      io.stdout:write("\nGiving up on unreachable URL after " .. tries .. " network errors.\n")
      io.stdout:flush()
      abort_inferred_item(url_str0)
      return wget.actions.EXIT
    end
    -- Throttling/loss reads as repeated connection failures to the SITE
    -- itself (arm trial 2026-12-18: after ~100 rapid requests the whole
    -- domain returned 000 — cause UNVERIFIED, no response headers at TCP
    -- failure; could be a CDN IP rule or cross-border link loss, so do
    -- not over-attribute; the window passed after ~30 min). The only
    -- header-level evidence of IP rules is img2's 403 "x-exception-info:
    -- deny by ip access rule". For main-site URLs back off at minute
    -- scale INSTEAD of the exponential CDN curve and retry in place:
    -- aborting early would waste a tracker re-dispatch on an item that
    -- succeeds once the bad window passes. TCP-level failures cannot be
    -- bypassed from one machine (UA/cookies are irrelevant at that
    -- layer) — passing the window (this wait, up to the 10-try limit)
    -- and warrior IP diversity (tracker re-dispatch) are the two levers;
    -- prevention is the existing --wait/--random-wait pacing.
    if main_site then
      site_fail_streak = site_fail_streak + 1
      io.stdout:write("\nSite unreachable x" .. site_fail_streak
        .. " (throttle/loss?); backing off 120s before retrying in place.\n")
      io.stdout:flush()
      os.execute("sleep 120")
      return wget.actions.NOTHING
    end
    os.execute("sleep " .. (2 ^ tries))
    return wget.actions.NOTHING
  elseif status_code == 429 or status_code >= 500 then
    local url_str5xx = ""
    if type(url) == "table" then
      url_str5xx = tostring(url["url"] or "")
    elseif type(url) == "string" then
      url_str5xx = url
    end
    local found5xx = find_item(url_str5xx)
    local media_failure5xx = found5xx ~= nil and found5xx["type"] == "media"
    tries = tries + 1
    if tries >= (media_failure5xx and MEDIA_MAX_TRIES or 9) then
      if media_failure5xx then
        io.stdout:write("\nMedia resource failed after " .. tries .. " server errors; skipping.\n")
        io.stdout:flush()
        -- symmetric with the network-error branch: bad-mark via
        -- find_item attribution (item_type is a stale leftover here —
        -- BUG-1; the previous comment claiming "server responded =>
        -- item_type is set" was WRONG, http.c retries CONTINUE/EXIT
        -- before any get_urls run)
        abort_inferred_item(url_str5xx)
        return wget.actions.EXIT
      end
      io.stdout:write("\nGiving up on this URL after " .. tries .. " server errors.\n")
      io.stdout:flush()
      abort_inferred_item(url_str5xx)
      return wget.actions.NOTHING
    end
    io.stdout:write("\nServer angered! (code " .. status_code .. ", try " .. tries .. "). Sleeping for " .. sleep_time .. " seconds.\n")
    io.stdout:flush()
    os.execute("sleep " .. sleep_time)
    return wget.actions.CONTINUE
  elseif status_code == 403 then
    local url_str403 = ""
    if type(url) == "table" then
      url_str403 = tostring(url["url"] or "")
    elseif type(url) == "string" then
      url_str403 = url
    end
    if string.find(string.lower(url_str403), "img2.citysbs.com", 1, true) then
      -- img2 denies datacenter IPs by rule (x-exception-info: deny by ip
      -- access rule, 2026-12-18; CN and JP vantage points both denied).
      -- Retrying never helps: bad-mark via find_item attribution
      -- (item_type is a stale leftover — BUG-1) and abandon.
      abort_inferred_item(url_str403)
      return wget.actions.EXIT
    end
    -- CDN deny-by-rule for CN IPs; retry a few times, then let the
    -- item fail so the tracker re-queues it for an overseas warrior.
    forbidden_count = forbidden_count + 1
    io.stdout:write("\nForbidden (code 403, attempt " .. forbidden_count .. ", likely CDN IP rule).\n")
    io.stdout:flush()
    if forbidden_count > MAX_403_RETRIES then
      abort_inferred_item(url_str403)
      return wget.actions.NOTHING
    end
    os.execute("sleep 10")
    return wget.actions.CONTINUE
  elseif status_code == 404 then
    -- permanently gone: wget abandons the URL (no retry). Record it so
    -- finish_item can accept instead of requeueing forever:
    --  - start-page-shape 404 (forum list / thread page 1) → whole item gone
    --  - getThreadView / later thread page 404 → that floor page is
    --    missing (deleted floors); counted via api_missing
    -- NOTE: httploop_result's url is a parsed url TABLE (crashed
    -- string.lower here), unlike get_urls' string param.
    local url_str = ""
    if type(url) == "table" then
      url_str = tostring(url["url"] or "")
    elseif type(url) == "string" then
      url_str = url
    end
    local lower_url = string.lower(url_str)
    if string.find(lower_url, "getthreadview", 1, true) then
      local tid404 = string.match(url_str, "[%?&]tid=([0-9]+)")
      local th = tid404 and context["threads"][tid404] or nil
      if th then
        th["api_missing"] = th["api_missing"] or {}
        th["api_missing"][string.match(url_str, "[%?&]page=([0-9]+)") or "?"] = true
      end
    else
      local found404 = find_item(url_str)
      if found404 and (found404["type"] == "forum" or found404["type"] == "forum_pc") then
        context["gone"] = true
      elseif found404 and (found404["type"] == "post" or found404["type"] == "post_pc") then
        local p404 = string.match(url_str, "thread%-[0-9]+%-([0-9]+)%-")
        if p404 == "1" or not p404 then
          context["gone"] = true
        else
          local tid404 = string.match(found404["value"], ":(%d+)$")
          local th = tid404 and context["threads"][tid404] or nil
          if th then
            th["api_missing"] = th["api_missing"] or {}
            th["api_missing"]["h" .. p404] = true
          end
        end
      end
    end
    return wget.actions.NOTHING
  elseif status_code == 302 or status_code == 301 then
    -- newloc is the wget-at http_stat field (newurl does not exist); it
    -- may be a parsed url TABLE, not a string (crashed string.lower here).
    -- NOTHING lets wget follow the redirect (a login page body then hits
    -- the abortgrab guard in get_urls, keeping the queue drained).
    local location = http_stat["newloc"] or http_stat["newurl"] or ""
    if type(location) == "table" then
      location = tostring(location["url"] or "")
    end
    location = string.lower(tostring(location))
    if string.find(location, "login", 1, true) then
      abort_item()
      return wget.actions.NOTHING
    end
  else
    -- politeness pacing lives at the wget layer (--wait 1 --random-wait);
    -- lua only backs off on errors (grab-patterns 04.2: two layers)
    forbidden_count = 0
    tries = 0
    return wget.actions.NOTHING
  end

  return wget.actions.NOTHING
end

local function submit_backfeed(items, key)
  -- TODO: backfeed keys come from ArchiveTeam admins (pillowfort pattern).
  if local_test then
    return true
  end
  if string.find(key, "TODO", 1, true) then
    -- fail loudly instead of silently dropping discovered items
    error("Backfeed key not set: " .. key .. ". Run with CQMMGO_LOCAL_TEST=1 for local tests.")
  end
  -- POST in batches of 1000 (\0-separated) with exponential backoff;
  -- final failure kills the grab: silently losing discovered items would
  -- starve the item universe (grab-patterns 03.5 / 07-pitfalls).
  local url = "https://" .. tracker_host .. "/backfeed/legacy/" .. key
  for i = 1, #items, 1000 do
    local batch = {}
    for j = i, math.min(i + 999, #items) do
      table.insert(batch, items[j])
    end
    local body = table.concat(batch, "\0")
    local code = nil
    for attempt = 1, 5 do
      local res
      res, code = https.request{
        url = url,
        method = "POST",
        timeout = 30,
        headers = {
          ["Content-Type"] = "application/x-www-form-urlencoded",
        },
        body = body,
      }
      if code == 200 then
        break
      end
      io.stdout:write("Backfeed submit failed (code " .. tostring(code) .. ", attempt " .. attempt .. ").\n")
      io.stdout:flush()
      os.execute("sleep " .. (2 ^ attempt))
    end
    io.stdout:write("Backfeed submit: " .. tostring(code) .. "\n")
    io.stdout:flush()
    if code ~= 200 then
      kill_grab()
      return false
    end
  end
  return true
end

wget.callbacks.finish = function(start_time, end_time, wall_time, numurls, total_downloaded_bytes, total_download_time)
  -- the last item of a batch never sees set_item() again (no item switch
  -- follows), so its completeness check would never run; run it here.
  finish_item()

  local file = io.open(item_dir .. "/" .. warc_file_base .. "_bad-items.txt", "w")
  for url, _ in pairs(bad_items) do
    file:write(url .. "\n")
  end
  file:close()

  if local_test then
    for name, data in pairs({
      ["discovered-items"]=discovered_items,
      ["discovered-outlinks"]=discovered_outlinks
    }) do
      local f = io.open(item_dir .. "/" .. warc_file_base .. "_" .. name .. ".txt", "w")
      local count = 0
      for item, _ in pairs(data) do
        f:write(item .. "\n")
        count = count + 1
      end
      f:close()
      print("Wrote " .. count .. " " .. name .. " (local test, no backfeed).")
    end
    return nil
  end

  -- TODO: backfeed keys come from ArchiveTeam admins.
  if next(discovered_items) then
    local items = {}
    for item, _ in pairs(discovered_items) do
      table.insert(items, item)
    end
    submit_backfeed(items, "cqmmgo-TODO")
  end
  if next(discovered_outlinks) then
    local items = {}
    for item, _ in pairs(discovered_outlinks) do
      table.insert(items, item)
    end
    submit_backfeed(items, "urls-TODO")
  end
end

wget.callbacks.before_exit = function(exit_status, exit_status_string)
  -- rewrite the exit code on killgrab so WgetDownload's
  -- accept_on_exit_code=[0,4,8] does NOT swallow it: the batch must be
  -- re-queued by the tracker (grab-patterns 10-B)
  if killgrab then
    return wget.exits.IO_FAIL
  end
  return wget.exits.OK
end
