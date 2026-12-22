#!/usr/bin/env python3
# How many producer pauses above 50 ms are only the time after the harness's own cap? From the raw runs:
#   python3 research/lossless-lane/tally/pauses.py > research/lossless-lane/tally/pauses.txt      (reads bench-logs/raw.tar.gz)
# "only the cap": the run stopped on a cap (stop "bytes" or "records") and its pause equals its tail, the time after the cap.
import json, os, tarfile, collections
tar = tarfile.open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bench-logs", "raw.tar.gz"))
lane = 0; ms = []
tot = collections.Counter(); cap = collections.Counter(); other = collections.Counter()
for m in tar.getmembers():
    p = m.name.split("/")
    if p[1] != "mailbox-ab": continue
    for l in tar.extractfile(m):
        d = json.loads(l)
        if d.get("type") != "run" or not isinstance(d.get("pauseMs"), (int, float)) or not d["pauseMs"] > 50: continue
        tot[p[2]] += 1; lane += d["arm"].startswith("mb-shared")
        if d["stop"] in ("bytes", "records") and abs(d["pauseMs"] - d["tailMs"]) < 1e-6: cap[p[2]] += 1
        else: other[(p[2], d["arm"])] += 1; ms.append(d["pauseMs"])
for h in sorted(tot): print(f"{h:9} runs with a pause above 50 ms {tot[h]:5}  only the cap {cap[h]:5}")
a = ("node", "chromium", "firefox")
print("node + chromium + firefox:", sum(cap[h] for h in a), "of", sum(tot[h] for h in a)); print("all five hosts:", sum(cap.values()), "of", sum(tot.values())); print("the others:", dict(other), f"{min(ms):.1f} .. {max(ms):.1f} ms"); print("of all of them on the shared-memory lane:", lane)
