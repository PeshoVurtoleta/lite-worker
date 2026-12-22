#!/usr/bin/env python3
# tally.py: every count of the article that is a sum over runs, from the logs of this folder. Run: python3 tally.py > tally.txt
import gzip, io, json, os, re, sys, tarfile
D = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + "/"
X = r"FT %s: reads=(\d+) good=(\d+) fresh=(\d+) torn=(\d+) first tear at good read (\S+) ms=(\d+) arch=(\S+)"
def ft(text, build):   # rows of one build: good reads, torn, ms, arch, different frames, the line
    return [(int(m[2]), int(m[4]), int(m[6]), m[7], int(m[3]), l) for l in text.split("\n") for m in [re.search(X % build, l)] if m]
rd = lambda f: open(D + f, encoding="utf8").read(); n = lambda x: f"{x:,}"
def line(name, r):
    t = [x for x in r if x[1]]; u = len(r) - len(t); late = max(t, default=None)
    print(f"{name}: {len(t)} of {len(r)} runs tore; {u} did not; latest first tear at good read {n(late[0]) + ' (' + n(late[2]) + ' ms)' if late else '-'}; passed 1.4M good reads before a tear or the end: {sum(x[0] > 1.4e6 for x in r)}")
print("== hosted, every run whose log is kept (hosted/ft-all.txt)")
H = rd("hosted/ft-all.txt")
for a in ("arm64", "x64"):
    r = [x for x in ft(H, "oldText") if x[3] == a]; line(f"old text, {a}", r); print(f"  its good reads in all: {n(sum(x[0] for x in r))}; runs that passed 2M good reads before a tear: {sum(x[0] > 2e6 for x in r)}, of them in a nightly job: {sum(x[0] > 2e6 and '| frame-tear ' in x[5] for x in r)}; runs in nightly jobs: {sum('| frame-tear ' in x[5] for x in r)}")
    r = [x for x in ft(H, "live") if x[3] == a]; print(f"fixed text, {a}: {sum(x[1] for x in r)} torn in {n(sum(x[0] for x in r))} good reads of {len(r)} runs; fewest in one run {n(min(x[0] for x in r))}")
    r = [x for x in ft(H, "noCheck") if x[3] == a]; line(f"no re-check, {a}", r)
r = ft(H, "live"); print(f"fixed text, both: {sum(x[1] for x in r)} torn in {n(sum(x[0] for x in r))} good reads of {len(r)} runs")
print("FAIL lines:", *[l for l in H.split("\n") if "FT FAIL" in l], sep="\n  ")
print("== hosted run 49230746533 (hosted/ci-49230746533.log.gz)")
C = {i: gzip.open(D + f"hosted/ci-{i}.log.gz", "rt", encoding="utf8").read() for i in ("49230746533", "50603016247")}
for b in ("oldText", "live", "noCheck"):
    for a in ("arm64", "x64"):
        for x in ft(C["49230746533"], b):
            if x[3] == a: print(f"{b} {a} {re.search(r'node [0-9.]+', x[5])[0]}: good {n(x[0])}, torn {x[1]}")
print("== the set of LEDGER D37 and D38: six runs, 2026-12-17 to 20")
S = "\n".join(l for l in H.split("\n") if l[:11] in ("50001944101", "50172083599", "50185326328", "50548918548", "50562356204", "50573561780"))
line("old text, arm64", [x for x in ft(S, "oldText") if x[3] == "arm64"]); f = sorted(x[4] for x in ft(S, "live") if x[3] == "x64"); print(f"fixed text, x64: {len(f)} runs, different frames: {n(f[0])}, then {n(f[1])} to {n(f[-1])}")
line("the run with the new limit, 50603016247, arm64", [x for x in ft(C["50603016247"], "oldText") if x[3] == "arm64"])
print("== 25 runs of the tier on 2026-12-13, M4 Pro (tier/first-25)")
F = "\n".join(rd("tier/first-25/" + f) for f in sorted(os.listdir(D + "tier/first-25")) if re.match(r"[st]\d+\.log", f))
line("old text", ft(F, "oldText")); line("no re-check", ft(F, "noCheck")); r = ft(F, "live"); print(f"fixed text: {sum(x[1] for x in r)} torn, {len(r)} runs of {n(min(x[0] for x in r))} good reads")
print("== the read limit of 20M on the control, M4 Pro (tier/limit/raw.tar.gz)")
T = tarfile.open(D + "tier/limit/raw.tar.gz"); A = {m.name: T.extractfile(m).read().decode() for m in T.getmembers()}
g = lambda pat: [x for k in sorted(A) if re.fullmatch(pat, k) for x in ft(A[k], "oldText")]
line("alone", g(r"before/(full|old|live)-[bh]\.log")); line("beside 3 pairs that never stop", g(r"before/steady.*\.log")); line("  without the third variant", g(r"before/steady[23]?-[bh]\.log")); line("4 pairs that start and stop together", g(r"before/load-.*\.log"))
j = [json.loads(l) for q in sorted(A) if re.fullmatch(r"before/tl-\d\.log", q) for l in A[q].split("\n") if l.startswith("{")]; m = max(x["first"] for x in j)
print(f"4 pairs at once, 30M good reads each, no stop at a tear: {sum(x['torn'] > 0 for x in j)} of {len(j)} tore; latest first tear at good read {n(m)}")
for k, pat in (("clock only, a probe loop, beside 3 pairs", r"before/sfirst\.log"), ("clock only, a probe loop, 4 at once", r"before/first-\d\.log")):
    j = [json.loads(l) for q in sorted(A) if re.fullmatch(pat, q) for l in A[q].split("\n") if l.startswith("{")]; m = max(j, key=lambda x: x["good"])
    print(f"{k}: {sum(x['torn'] > 0 for x in j)} of {len(j)} tore; most good reads before a tear {n(m['good'])} ({n(m['ms'])} ms); longest {n(max(x['ms'] for x in j))} ms")
line("after the change, the tier's own text, loaded", g(r"after/(old-load|r2-old|tier-load)\.log")); line("  the same with its rule checks taken out", g(r"after/r2-oldn\.log"))
print("== T3 on the old build under load (tier/t3/m9-head-torture-loaded.log)")
L = rd("tier/t3/m9-head-torture-loaded.log"); k = [int(x) for x in re.findall(r"== full runs=(\d+)", L)[:2]] + [int(x) for x in re.findall(r"^m9-t0: runs=(\d+)", L, re.M)]
print(f"runs {' + '.join(map(str, k))} = {sum(k)}; stopped by a torn frame: {L.count('T3 FAIL')}")
print("== found: 16 cells of 1 s, twice (probes/found/fc.txt)")
for b in ("shipped", "fence", "noCheck"):
    r = [(int(m[1]), int(m[2]), int(m[3]), int(m[4])) for m in re.finditer(rf"^{b} +count (\d) lanes +(\d+) .*?ok (\d+) .*?TORN (\d+)", rd("probes/found/fc.txt"), re.M)]
    print(f"{b}: torn in {sum(x[3] > 0 for x in r)} of {len(r)} cells; {sum(x[3] for x in r):,} torn in {sum(x[2] for x in r):,}; at 512 and 4,096 floats {sum(x[3] for x in r if x[1] >= 512):,} torn in {sum(x[2] for x in r if x[1] >= 512):,}")
