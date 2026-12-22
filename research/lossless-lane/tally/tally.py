#!/usr/bin/env python3
# Recounts the article's bench counts from the tracked report bench/results/mailbox-ab.md.
# Run from anywhere: python3 research/lossless-lane/tally/tally.py > research/lossless-lane/tally/tally.txt
# "lane" is the arm mb-shared, "batches" the arm pm-batch. Each reading is the report's own word for the pair.
import os, re, collections
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..")
rep = open(os.path.join(ROOT, "bench/results/mailbox-ab.md"), encoding="utf8").read().split("\n")
HOSTS = {"Node": "Node", "Chromium": "Chromium", "Firefox": "Firefox", "Safari": "Safari", "Chrome": "Google Chrome"}
def pairs(host):                                 # (cell, arm) -> (ratio, reading) of the primary metric; a cell without one gives nothing
    out, on, cell, prim = {}, False, None, False
    for l in rep:
        if l.startswith("## "): on = l.startswith("## " + HOSTS[host] + " ")
        elif not on: continue
        elif l.startswith("### "): cell, prim = l[4:], False
        elif l.startswith("**"): prim = "(primary)" in l
        elif prim and l.startswith(("| pm-clone |", "| pm-batch |")):
            c = [x.strip() for x in l.strip("|").split("|")]
            if len(c) == 4 and ".." in c[2]: out[(cell, c[0])] = (c[2], c[3])
    return out
READ = {"mailbox ahead": "lane ahead", "no clear difference": "level", "postMessage ahead": "other ahead"}
print("== pairs by primary metric: records/s, and CPU per record for the paced cell FR (Node only)")
tot = {"pm-clone": collections.Counter(), "pm-batch": collections.Counter()}; line = lambda c: "  ".join(f"{w} {c[w]}" for w in READ.values()) + f"  of {sum(c.values())}"
for host in HOSTS:
    if host == "Safari":
        for arm, c in tot.items(): print(f"{'TOTAL':9} {arm:9} {line(c)}")
        print("by hand, not in the total:")
    d = pairs(host)
    for arm in tot:
        c = collections.Counter(READ[v[1]] for k, v in d.items() if k[1] == arm); print(f"{host:9} {arm:9} {line(c)}")
        if host not in ("Safari", "Chrome"): tot[arm].update(c)
SIGN = {"lane ahead": "+", "level": "=", "other ahead": "-"}
print("\n== the grid of pm-batch, a cell per line (figure 1): + the lane is ahead, - the batches are, = no clear difference")
for host in ("Node", "Chromium", "Firefox"):
    for (cell, arm), v in pairs(host).items():
        if arm == "pm-batch": print(f"{host:9} {cell:38} {v[0]} {SIGN[READ[v[1]]]}")
print("\n== Node, JS heap bytes per record, producer + consumer, flat-out cells (all but SC and FR)")
a = next(k for k, l in enumerate(rep) if l.startswith("## Node")); cell = None; got = {}; head = None
rng = lambda s: tuple(float(x) for x in re.findall(r"([0-9.]+) B", s))
for l in rep[a:]:
    if l.startswith("### "): cell = l[4:]
    elif l.startswith("| ") and "mb-shared" in l and "pm-batch" in l: head = [c.strip() for c in l.strip("|").split("|")]
    elif l.startswith("| bytes allocated per record"):
        c = [x.strip() for x in l.strip("|").split("|")]
        for arm in ("mb-shared", "pm-batch", "pm-clone"): got.setdefault(cell, {}).setdefault(arm, []).append(rng(c[head.index(arm)]))
n = more = 0; low = None
for cell, g in got.items():
    if cell.startswith(("SC", "FR")) or not cell.startswith(("F1", "F2", "S64", "S1024")): continue
    s = {arm: (sum(v[0] for v in vs), sum(v[1] for v in vs)) for arm, vs in g.items()}; L, B, C = s["mb-shared"], s["pm-batch"], s["pm-clone"]
    ratio = (L[0] + L[1]) / (B[0] + B[1]); n += 1; more += L[0] > B[1]; low = min(low or (9e9, ""), (ratio, cell))
    print(f"{cell:38} lane {L[0]:.1f} .. {L[1]:.1f}  pm-batch {B[0]:.1f} .. {B[1]:.1f}  pm-clone {C[0]:.1f} .. {C[1]:.1f}  lane / pm-batch {ratio:.1f}")
print(f"the lane allocates more than pm-batch in {more} of {n} cells; the smallest gap is {low[0]:.1f}x, {low[1]}")
