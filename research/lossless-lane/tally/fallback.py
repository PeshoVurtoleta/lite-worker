#!/usr/bin/env python3
# The lane without shared memory (arm mb-transfer) against one postMessage per record (pm-clone), from the raw runs:
#   python3 research/lossless-lane/tally/fallback.py > research/lossless-lane/tally/fallback.txt      (reads bench-logs/raw.tar.gz)
# Per run: the median over the rounds of the ratio of the two arms; printed: the lowest and highest run. records/s, or in the
# paced cell FR (Node only) records per CPU time. Below 0.90 in every run = behind. Build 6e2f80b2; not measured on a later one.
import json, os, tarfile, collections, statistics
tar = tarfile.open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bench-logs", "raw.tar.gz"))
got = collections.defaultdict(list)                                    # (host, cell, dir) -> one median per run
for m in sorted(tar.getmembers(), key=lambda m: m.name):
    p = m.name.split("/")
    if p[1] != "mailbox-ab": continue
    rounds = collections.defaultdict(dict)
    for l in tar.extractfile(m):
        d = json.loads(l)
        if d.get("type") != "run" or d["arm"] not in ("mb-transfer", "pm-clone") or (d["cell"] == "FR" and p[2] != "node"): continue
        rounds[(d["cell"], d["dir"], d["round"])][d["arm"]] = d["delivered"] / d["cpu"]["processUs"] if d["cell"] == "FR" else d["rate"]
    q = collections.defaultdict(list)
    for (cell, way, _), a in rounds.items(): q[(cell, way)].append(a["mb-transfer"] / a["pm-clone"])
    for k, v in q.items(): got[(p[2],) + k].append(statistics.median(v))
WAY = {"mw": "main -> worker", "wm": "worker -> main"}; behind = collections.Counter(); n = collections.Counter()
for (h, c, w), v in sorted(got.items()):
    n[h] += 1; behind[h] += max(v) < 0.90
    print(f"{h:9} {c:18} {WAY[w]}  {min(v):.2f} .. {max(v):.2f}")
for name, hs in (("node + chromium + firefox", ("node", "chromium", "firefox")), ("by hand, safari + chrome", ("safari", "chrome"))):
    print(f"{name}: the lane on messages is behind in {sum(behind[h] for h in hs)} of {sum(n[h] for h in hs)}")
f = [x for (h, c, _), v in got.items() if c == "F1" and h in ("node", "chromium", "firefox") for x in v]
print(f"F1, node + chromium + firefox, both directions: {min(f):.2f} .. {max(f):.2f}")
