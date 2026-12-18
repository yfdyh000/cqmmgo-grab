#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Generate tracker seed items for cqmmgo-grab.

Seed design (2026-12-18): **page 1 of each board only, wap + PC**. Deeper
list pages are discovered by the lua script itself (the SSR next-link chain
feeds back forum:{fid}:page:{n+1}), and NEW boards are discovered from
board links on any page — so the seed list never needs page enumeration.

Inputs (merged by hand, verified alive with a 200 on
/wap/forum-{fid}-1.html; 2026-12-18):
  * getRecommendGroups JSON
    (https://go.cqmmgo.com/wap/board/circle/getRecommendGroups?cityName=chongqing)
    — 25 fids with totalTidNum (~1.28M threads total)
  * wap home nav: 1 314 462534 462685
  * legacy seed: 17; dataminer-crossed: 464900 (19lou shared board, wap 404
    here — excluded)

Dead boards (verified 404/302 on the list page, 2026-12-18) — their THREADS
are still reachable via post items when referenced elsewhere; only the list
page is gone. Of the 25 getRecommendGroups boards, 7 are unreachable
(163 183 197 2466 333 462505 26 — API keeps their totals but the list
pages are gone); plus 1 and 464900 from other sources.

Usage:
    python seed_items.py            # print the 40-item seed to stdout
    python seed_items.py --report   # board table with alive/dead lists
"""
import sys

# verified-alive boards (wap page-1 = 200), sorted by fid
ALIVE_BOARDS = [
    5, 11, 17, 20, 148, 152, 173, 174, 176, 198,
    204, 207, 221, 222, 233, 314, 324, 462534, 462655, 462685,
]

# verified-dead boards (list page 404/302) — threads still reachable via
# post items referenced elsewhere; do NOT re-add without re-verifying
DEAD_BOARDS = [1, 26, 163, 183, 197, 2466, 333, 462505, 464900]


def main():
    report = "--report" in sys.argv
    if report:
        print("alive boards (%d):" % len(ALIVE_BOARDS))
        for fid in ALIVE_BOARDS:
            print("  %s" % fid)
        print("dead boards (%d):" % len(DEAD_BOARDS))
        for fid in DEAD_BOARDS:
            print("  %s" % fid)
        return

    items = []
    for fid in ALIVE_BOARDS:
        items.append("forum:{}:page:1".format(fid))
        items.append("forum_pc:{}:page:1".format(fid))

    for it in items:
        print(it)

    print("# seed items: {} ({} boards x wap+PC page 1)".format(
        len(items), len(ALIVE_BOARDS)), file=sys.stderr)
    print("# dead boards excluded: {}".format(" ".join(
        str(b) for b in DEAD_BOARDS)), file=sys.stderr)


if __name__ == "__main__":
    main()
