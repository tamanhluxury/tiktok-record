#!/usr/bin/env python3
"""Summarise a SCAN_STATS_FILE: scan_report.py <stats> <shard.txt> <out_dir> <label>"""
import os
import sys
from collections import Counter, defaultdict

stats, shard, out_dir, label = sys.argv[1:5]
users = [l.strip() for l in open(shard, encoding="utf-8") if l.strip()]
rows = []
if os.path.exists(stats):
    for line in open(stats, encoding="utf-8"):
        p = line.rstrip("\n").split("\t")
        if len(p) >= 3:
            rows.append((float(p[0]), p[1], p[2], p[3] if len(p) > 3 else ""))

LOOKUP = ("room_ok", "no_room_data", "no_page_data", "waf")
checks, owner, live = Counter(), {}, set()
buckets = defaultdict(Counter)
t0 = min((r[0] for r in rows), default=0)
for t, kind, a, b in rows:
    if kind in LOOKUP:
        checks[a] += 1
        buckets[int((t - t0) // 120)][kind] += 1
    if kind == "room_ok" and b:
        owner[b] = a
for _, kind, a, _ in rows:
    if kind == "alive":
        live.add(owner.get(a, a))

ok_users = {a for _, k, a, _ in rows if k == "room_ok"}
n = len(users)
print(f"### {label}")
print(f"- users in shard: {n}, checked at least once: {len(checks)}, checked 2+ times: {sum(c > 1 for c in checks.values())}")
print(f"- users whose room data was readable at least once: {len(ok_users)}")
print(f"- lookups total: {sum(checks.values())}")
print(f"- users detected LIVE: {len(live)} {sorted(live)}")
for t, kind, a, _ in rows:
    if kind in ("throttled", "resumed"):
        what = f"throttled, paused {a}s" if kind == "throttled" else f"resumed at {a}x slower"
        print(f"- minute {(t - t0) / 60:.0f}: {what}")
print("\n| minutes | lookups | room data OK | no room data | no page data | WAF |\n|---|---|---|---|---|---|")
for i in sorted(buckets):
    c = buckets[i]
    tot = sum(c.values())
    print(f"| {i*2}-{i*2+2} | {tot} | {c['room_ok']} ({100*c['room_ok']//tot}%) | {c['no_room_data']} | {c['no_page_data']} | {c['waf']} |")
# recorded.tsv also covers files already uploaded and deleted during the shift.
listed = os.path.join(out_dir, "recorded.tsv")
if os.path.exists(listed):
    files = [(n, int(s)) for n, s in (l.rstrip("\n").split("\t") for l in open(listed, encoding="utf-8"))]
else:
    files = [(f, os.path.getsize(os.path.join(r, f))) for r, _, fs in os.walk(out_dir) for f in fs if f.endswith(".mp4")]
print(f"\n- recordings: {len(files)}, >100KB: {sum(s > 102400 for _, s in files)}, total {sum(s for _, s in files) / 1048576:.0f} MB")
for f, s in sorted(files):
    print(f"  - {f}: {s / 1048576:.1f} MB")
