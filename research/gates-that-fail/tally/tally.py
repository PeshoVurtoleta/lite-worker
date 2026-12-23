#!/usr/bin/env python3
# tally.py: every count of the article that is a sum over rows or runs, from the logs of this folder and of ../lossless-lane. Run: python3 tally.py > tally.txt
import collections, gzip, json, os, re, sys, tarfile
D = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + "/"
def rd(f): return (gzip.open(D + f, "rt", encoding="utf8") if f.endswith(".gz") else open(D + f, encoding="utf8")).read()
def tar(f):
    with tarfile.open(D + f) as t: return {m.name: t.extractfile(m).read().decode("utf8") for m in t.getmembers()}
def need(ok, what):
    if not ok: sys.exit("UNEXPECTED: " + what)
print("== faults planted in the checker (checker/faults/)")
row = lambda f: {m[1]: m[2] for m in re.finditer(r"^(\w+?)\s*(caught|SURVIVED|TIMEOUT) ", rd(f), re.M)}
b1, b2, af = row("checker/faults/before-1.log"), row("checker/faults/before-2.log"), row("checker/faults/after.log")
WALK = ["K2_deliverOnlyWhenOtherIdle", "K3_everySwitchForced", "K4_boundMinus1", "K11_armsOnlyAtLastZeroForced", "K15_noParkBeforeStore"]
need(b1.get("clean") == "SURVIVED" and af.get("clean") == "SURVIVED" and len(b1) == 17 and len(b2) == 20 and len(af) == 16, "faults")
print(f"before: {len(b1) + len(b2) - 1} faults, {sum(v == 'SURVIVED' for k, v in {**b1, **b2}.items() if k != 'clean')} survived; the five that lose orders: " + ", ".join(b1[k] for k in WALK))
print("after: the same five: " + ", ".join(af[k] for k in WALK) + f"; survived of the {len(af) - 1} run again: " + ", ".join(k for k, v in af.items() if v == "SURVIVED" and k != "clean"))
print("== tier MO and `npm run orders` on 1.6.0 (../lossless-lane/release-gate/)")
for f in ("torture.log", "orders.log"):
    ls = [l.split("MO ", 1)[1] for l in rd("../lossless-lane/release-gate/" + f).split("\n") if re.search(r"\bMO ", l)]
    r = [l for l in ls if re.search(r"\d orders (exhausted|CAPPED|not)", l) and not l.startswith("control")]; c = [l for l in ls if l.startswith("control")]; need((len({l.split()[0] for l in r}), len(r), len(c)) == {"torture.log": (42, 54, 39), "orders.log": (57, 72, 40)}[f], f)
    q = lambda l: int(re.search(r"(\d+) orders", l)[1]); good = [l for l in r if " 0 bad" in l]; red = [l for l in r if "red:" in l]
    print(f"{f}: {len({l.split()[0] for l in r})} rows, walked {len(r)} times (a row that waits: once with the wake in a later task, once with it at once), {sum('orders exhausted' in l for l in r)} exhausted, {len(good)} with 0 bad, {len(red)} that must be bad; {len(c)} controls; {sum(map(q, r)):,} orders; " + ", ".join(l for l in ls if "throws at" in l))
print("== controls on real threads, 100 runs per build (firing/full/runs.tar.gz)")
need(len(tar("firing/full/runs.tar.gz")) == 3, "runs")
for f, t in sorted(tar("firing/full/runs.tar.gz").items()):
    j = [json.loads(l) for l in t.split("\n") if l]; runs = [x for x in j if "run" in x and "build" in x]; need(len(runs) == 200, f)
    s = {b: [x for x in runs if x["build"] == b] for b in ("mutant", "correct")}; need(all(len(v) == 100 for v in s.values()), f)
    ms = [x["ms"] for x in s["correct"]]
    print(f"{f[:-6]}: wrong build fired {sum(x['fired'] for x in s['mutant'])} of 100, right build {sum(x['fired'] for x in s['correct'])} of 100; the wrong build stopped after {min(x['ops'] for x in s['mutant'])} to {max(x['ops'] for x in s['mutant'])} records; a right run took {min(ms):.0f} to {max(ms):.0f} ms")
print("== retention readings that ended below their start (jit/)")
by = collections.defaultdict(list)
for f, t in tar("jit/readings.tar.gz").items():
    for l in t.split("\n"):
        if l and (x := json.loads(l))["ops"] == 100000 and "kept" not in x["tag"]: by[re.search(r"v(\d+)", f)[1]].append(x)
need({v: len(r) for v, r in by.items()} == {"22": 684, "24": 687, "26": 683}, "readings")
sh = {v: [x for x in r if x["delta"] < 0] for v, r in by.items()}
for v in sorted(by): print(f"with the JIT, Node {v}: {len(sh[v])} of {len(by[v])}; code or trusted space fell in {sum(x['sp'].get('code', 0) < 0 or x['sp'].get('trusted', 0) < 0 for x in sh[v])} of them, old space in {sum(x['sp'].get('old', 0) < 0 for x in sh[v])}")
print(f"with the JIT, all three: {sum(map(len, sh.values()))} of {sum(map(len, by.values())):,}")
n = collections.defaultdict(lambda: [set(), 0, 0, 0])
for l in rd("jit/no-jit-tier.txt.gz").split("\n")[1:]:
    if not l: continue
    h, t = l.split(" | ", 1); v = re.search(r" v(\d+)", h)[1]; vd = re.search(r"verdict=([\w/]+)", t)[1].split("/"); k = re.search(r" n=([\d/]+)", t)[1].split("/"); n[v][0].add(h); need(len(vd) == len(k), l)
    for a, b in zip(vd, k): n[v][1] += a == "pass"; n[v][2] += a == "fail"; n[v][3] += int(b) - 1 + (a == "inconclusive")
need({v: x[1:3] for v, x in n.items()} == {v: [1175, 611] for v in ("22", "24", "26")}, "no-jit-tier")
for v in sorted(n): print(f"without it, Node {v}: {n[v][3]} of {n[v][1]:,} clean readings in {len(n[v][0])} runs; {n[v][2]} readings of the controls that keep records, all fail as they should")
print("== a WeakRef probe (probes/weakref/)")
for f in ("void.log", "registry.log"):
    r = [(int(m[1]), json.loads(m[2])) for m in re.finditer(r"^\s*(\d+) (\[\[.*\]\])$", rd("probes/weakref/" + f), re.M)]; need(sum(x[0] for x in r) == 300, f)
    print(f"{f}: {sum(x[0] for x in r)} runs, alive after the last of {len(r[0][1])} settles: {', '.join(str(k) for k in sorted({x[1][-1][0] for x in r}))}; after the first: {min(x[1][0][0] for x in r)} to {max(x[1][0][0] for x in r)}")
print("== the size of new space (counts/new-space/)")
L = [l.split() for l in rd("counts/new-space/before-after.txt").split("\n") if "box minor=" in l]; need(len(L) == 24, "before-after")
bx = lambda l: re.search(r"box minor=(\d+)/(\d+)", l).groups()
for a, w in (("base", "d54c70f"), ("head", "the lane's retention gate moved to a child")):
    r = [" ".join(l) for l in L if l[0] == a]; red = [l for l in r if int(bx(l)[0]) == 0]
    print(f"{w}: the box control read 0 on main in {len(red)} of {len(r)}; it read {', '.join(f'{k} in {c}' for k, c in sorted(collections.Counter(int(bx(l)[0]) for l in r).items()))}")
S = re.split(r"^== ", rd("counts/new-space/scavenges.txt.gz"), flags=re.M)[1:]; need(len(S) == 24, "scavenges")
reds = {l[2] for l in L if l[0] == "head" and int(bx(" ".join(l))[0]) == 0}
for a in ("base", "head"):
    v = [float(m[1]) for s in S if s.startswith(a) and (a == "base" or s.split("\n")[0].rsplit("-", 1)[1] in reds) for m in re.finditer(r"ms S alloc-since-last=([\d.]+)", s)]
    print(f"{'the runs that read 0' if a == 'head' else 'd54c70f, all 12'}: MB allocated between two scavenges, last ten groups of the trace: {min(v)} to {max(v)}")
P = [l for l in rd("counts/new-space/pin-1.txt").split("\n") if re.search(r"--max-semi-space-size=1 | pin ", l)]; Q = rd("counts/new-space/pin-2.txt").split("\n")[1:]
box = [bx(l) for l in P] + [re.search(r"minor=(\d+)/(\d+)", l).groups() for l in Q if "GC box" in l]; ob = [re.search(r"object minor=(\d+)/(\d+)", l).groups() for l in P] + [re.search(r"minor=(\d+)/(\d+)", l).groups() for l in Q if "GC object" in l]
need(len(box) == len(ob) == 96, "pins")
print(f"new space pinned to 1 MB: {len(box)} runs, the box control reads {', '.join(sorted({x for b in box for x in b}))}, the object control {', '.join(sorted({x for b in ob for x in b}))}, main and worker")
print("== the lowest window (counts/minimum/)")
for f in ("pair-fail", "pair-held", "same-build-1", "same-build-2"):
    m = re.search(r"GATE timer: new ([\d.]+) <= base ([\d.]+) \+ 0.5: (\w+)", rd(f"counts/minimum/{f}.txt")); print(f"{f}, timer loop: base {m[2]}, new {m[1]}, {abs(float(m[1]) - float(m[2])):.2f} apart; the gate says {m[3]}")
A = tar("counts/minimum/again.tar.gz"); o = [t for f, t in A.items() if f.startswith("old")]; w = [t for f, t in A.items() if f.startswith("step")]; need(len(o) == 6 and len(w) == 6 and all("VERDICT" in t for t in o + w), "again")
mn = [float(x) for t in o for x in re.findall(r" plain \S+ B/step min ([\d.]+)", t)]; med = [float(x) for t in w for x in re.findall(r"A/A \d (?:base|copy)\s+B/step median ([\d.]+)", t)]; need(mn and med, "medians")
print(f"the old probe again, two pairs of builds, 3 runs each: {sum('VERDICT FAIL' in t for t in o)} of 6 FAIL; its minima {min(mn)} to {max(mn)}")
print(f"the median of new space only, the same pairs: {sum('VERDICT HELD' in t for t in w)} of 6 HELD; the same-build medians {min(med):.3f} to {max(med):.3f}")
z = [(float(a), float(b)) for t in w for m in re.finditer(r"A/A \d (?:base|copy).*windows \[([\d.,]+)\]\s+all \[([\d.,]+)\]", t) for a, b in list(zip(m[1].split(","), m[2].split(",")))[3:]]; need(z, "windows")
low = [x for x in z if x[1] < 15.9]; print(f"windows 4 to 10 of the same-build lanes: {len(z)}; the sum over all heap spaces is below 15.9 in {len(low)}, and new space reads {min(x[0] for x in low):.2f} to {max(x[0] for x in low):.2f} in those")
print("== gates marked todo, and a judge's controls (todo/)")
for f in ("marked-old-engine", "unmarked-old-engine", "new-engine"): t = rd(f"todo/{f}.log.gz"); print(f"{f}: " + ", ".join(f"{k} " + re.search(rf"^\S+ {k} (\d+)$", t, re.M)[1] for k in ("tests", "fail", "todo")) + ", " + re.search(r"^exit \d$", t, re.M)[0])
t = re.findall(r"^(r\d\d)-(\S+)\s+(SURVIVED|caught)", rd("todo/tear/mutants.txt"), re.M); need(len(t) == 19 and ("r00", "none", "SURVIVED") in t, "mutants"); print(f"wrong builds of the tear judge: {len(t) - 1}, caught {sum(x[2] == 'caught' for x in t)}, survived " + ", ".join(x[0] for x in t if x[2] == "SURVIVED" and x[0] != "r00") + "; the unchanged judge passes")
c = rd("todo/tear/first-round.txt").split("\n")[1:]; k = [l for l in c if "7 run, 0 wrong" in l]; z = [l for l in c if "SURVIVED" in l]; need(len({l.split(" | ")[0] for l in c if l}) == 6, "first-round"); need(len(k) == len(z) == 6, "first-round")
print(f"the first seven controls: 0 wrong on {len(k)} of 6 builds, {len(z)} SURVIVED")
need(len(re.findall("LT cap", rd("limits/sends-then-throws/schedules.log"))) == 27, "schedules")
print("== records lost by a post() that sends and then throws (limits/sends-then-throws/schedules.log)")
mx = collections.defaultdict(int)
for m in re.finditer(r"LT cap (\d+) gate (-?\d+) \| (.*)", rd("limits/sends-then-throws/schedules.log")):
    for k, l in re.findall(r"(\d+) throws: (\d+)", m[3]): key = (int(m[2]), int(m[1]), int(k)); mx[key] = max(mx[key], int(l))
for g, w, e in ((4, "the lane ended retired", lambda c: 2 * c + 1), (-1, "on the fallback", lambda c: c + 1)): print(f"{w}, one throw: " + ", ".join(f"capacity {c}: {mx[g, c, 1]} lost (formula {e(c)})" for c in (1, 2, 4)))
k = max(x[2] for x in mx if x[0] == -1); print(f"on the fallback, the most throws in one schedule: {k}, " + ", ".join(f"capacity {x[1]}: {mx[x]} lost" for x in sorted(mx) if x[0] == -1 and x[2] == k))
