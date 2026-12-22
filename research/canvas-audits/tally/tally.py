#!/usr/bin/env python3
# tally.py: every count of the article that is a sum over rows or runs, from the logs of this folder. Run: python3 tally.py > tally.txt
import json, os, re, sys
D = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + "/"
rd = lambda f: open(D + f, encoding="utf8").read()
def need(ok, what):
    if not ok: sys.exit("UNEXPECTED: " + what)
def js(f):   # the rows "name: {json}" of a fuzz log, with the last "== build" heading
    b = ""; out = []
    for l in rd(f).split("\n"):
        if l.startswith("== "): b = l[3:].strip()
        m = re.match(r"(\S.*?): (\{.*\})", l)
        if m: out.append((b, m[1], json.loads(m[2])))
    need(out, f); return out
print("== the canvas cases of the 2026-12-15 audit, before and after (gates/)")
V = ["V07", "V08", "V09", "V11", "V12", "V13", "V15", "V23", "V24"]
for b in ("c176ce31", "a33c42e0"):
    v = [re.search(r"VERDICT (\w+)", rd(f"gates/{b}/{x}.txt"))[1] for x in V]
    print(f"{b}: HELD {v.count('HELD')} of {len(v)}, VIOLATION {v.count('VIOLATION')}")
m = [re.search(r"TOTAL (\d+) killed, (\d+) bad", rd(f"gates/a33c42e0/mutants-{i}.log")) for i in range(4)]
k = sum(len(re.findall(r": KILLED BY ", rd(f"gates/a33c42e0/mutants-{i}.log"))) for i in range(4)); t = sum(int(x[1]) for x in m); need(k == t and t > 0, "mutant lines")
print(f"mutants of the landed rules: {t} killed, {sum(int(x[2]) for x in m)} survived")
print("== loops and listeners put on the control before the canvas, c1 to c4, two browsers (refused/A30-*)")
for f, n in (("A30-CB-cv.txt", "with the rule"), ("A30-FIN-cv.txt", "without it")):
    r = re.findall(r"^\w+ [\d.]+ \| (c[1-4]) .* -> \[.*,(true|false)\]$", rd("refused/" + f), re.M); need(len(r) == 8, f)
    print(f"{n}: {sum(x[1] == 'true' for x in r)} of {len(r)} work")
print("== a handler that registers itself again: the W8-E5 rows of handlers.test.js (handlers/)")
for f in ("tests-a33c42e0.txt", "tests-fixed.txt"):
    r = [l for l in rd("handlers/" + f).split("failing tests:")[0].split("\n") if re.match(r"[\u2714\u2716] W8-E5-1", l)]; need(len(r) >= 14, f)
    print(f"{f}: {len(r)} rows, {sum(l[0] == chr(0x2716) for l in r)} red")
r = {}
for l in rd("handlers/bytes.log").split("\n"):
    m = re.match(r"== run (\d) alloc Worker-(\S+)\.js", l)
    if m: key = m[2].split("-")[-1]; continue
    m = re.match(r"(w raw|w post|h raw|h typed|h reply-env) +min\(w1\.\.\) ([\d.]+) B/op", l)
    if m: r.setdefault((m[1], key), []).append(float(m[2]))
for w in ("w raw", "w post", "h raw", "h typed", "h reply-env"): print(f"bytes per message, {w}: 1.5.0 {r[w, '9ee37b9a']}, 1.6.0 code {r[w, '80f542ed']}")
print("== two ring consumers (consumers/)")
for b in ("9ee37b9a", "a91fa9d2"):
    o = re.findall(r"^transfer (\w+): stopped (\d+) of (\d+)", rd(f"consumers/oc-node-{b}.log"), re.M); need(len(o) == 3, "oc-node " + b); print(f"{b}, Node: " + ", ".join(f"{n} {a} of {c}" for n, a, c in o))
    h = re.findall(r"^(?:mw|wm) (?:overlap|before) .*$", rd(f"consumers/oc-handle-{b}.txt"), re.M); need(len(h) == 32, "oc-handle " + b); print(f"{b}, a real handle and worker in two browsers: {sum('STOPPED' in l for l in h)} of {len(h)} stopped")
for b, n, x in js("consumers/fuzz2c-variants.txt"): r.setdefault(("v", b.split("/")[-1], "typed" if n.endswith("typed") else "bare"), []).append(x["dead"])
for (a, b, c), v in [(k, v) for k, v in r.items() if k[0] == "v"]: print(f"fuzz2c, {b}, {c}: dead {' / '.join(map(str, v))} of 2,000 each")
q = [x for _, n, x in js("consumers/fz-2000.txt") if " ring" in n]
print(f"fz.mjs, ring rows: {len(q)} rows, {sum(x['n'] for x in q):,} schedules; dead before {min(x['deadA'] for x in q)} to {max(x['deadA'] for x in q)} a row, after {sum(x['deadB'] for x in q)}")
print("== what the fix makes worse: schedules that stop on one build only (consumers/fz-N.txt, 2,000 a row)")
N = [(n[2:], x) for _, n, x in js("consumers/fz-N.txt")]
def grp(name, pat):
    g = [x for n, x in N if re.fullmatch(pat, n)]; need(g, name); print(f"{name}: {len(g)} rows, {sum(x['n'] for x in g):,} schedules; only the new build stops {sum(x['worse'] for x in g):,}, only the old one {sum(x['better'] for x in g):,}"); return g
a = [grp("producers of different modes, transport in order", r"\w+ fifo shared prods.*"), grp("the same, transport that delivers inside send()", r"\w+ sync shared prods.*"), grp("one shared producer", r"\w+ \w+ shared"),
     grp("consumers of 1.4.0", r"\w+ \w+ old cons"), grp("producers of 1.4.0", r"\w+ \w+ old prod( one)?"), grp("one end mixed, ring", r"\w+ \w+ old mix( one| respawn)?"), grp("one end mixed, shared", r"\w+ \w+ old mix shared( respawn)?")]
need(sum(map(len, a)) == len(N), "a row of fz-N in no group"); print(f"all {len(N)} rows: only the new build stops {sum(x['worse'] for _, x in N):,}, only the old one {sum(x['better'] for _, x in N):,}")
both = lambda g: sum(x['deadB'] - x['worse'] for x in g)
need(all(x['deadA'] - x['better'] == x['deadB'] - x['worse'] for _, x in N), 'both'); print(f"  stop on both builds: {both([x for _, x in N]):,} of {sum(x['n'] for _, x in N):,}")
M = [x for _, n, x in js("consumers/fz-2000.txt") if " ring" not in n]; need(len(M) == 24, "mixed rows")
print(f"the mixed rows of fz-2000.txt: {len(M)} rows, {sum(x['n'] for x in M):,} schedules; only the new build stops {sum(x['worse'] for x in M):,}, only the old one {sum(x['better'] for x in M):,}, both {both(M):,}")
print("== two ring producers, a smaller fix tried (producers/): dead in 4 rows of 4,000 schedules; produce() still throws after the old producer ended")
for s in ("skip", "catch"):
    for e in ("", "-hello", "-evict", "-hello-evict"):
        x = [y for _, _, y in js(f"producers/fuzz-{s}{e}.txt")]; print(f"{s}{e}: {' + '.join(str(y['dead']) for y in x)} = {sum(y['dead'] for y in x)} of {sum(y['n'] for y in x):,}; throws after {sum(y['thrAfter'] for y in x):,}")
print("== the controls of the browser gate on hosted CI (hosted/controls.txt)")
c = {}
for l in rd("hosted/controls.txt").split("\n"):
    m = re.match(r"(\d+) \| (\w+) \| controls: (\d+) of (\d+)", l)
    if m: c.setdefault((m[1], m[2]), []).append((int(m[3]), int(m[4])))
need(len(c) == 7, "controls")
for (i, s), v in c.items(): print(f"{i} on {s}: {', '.join(f'{x} of {y}' for x, y in v)}")
