#!/usr/bin/env python3
# asm.py <folder of raw-*.txt> [<node binary or libnode>...]
# 1. From each printout of V8's optimized code of readInto(): the calls on its main path, in order, named by the function object loaded before each call.
# 2. From each binary: the ordered load / store instructions in V8's Atomics.load and Atomics.store builtins (objdump, no Node start).
import glob, os, re, subprocess, sys
F = sorted(glob.glob(sys.argv[1] + "/raw-*.txt")); bad = 0 if F else 1
if not F: print("no raw-*.txt in", sys.argv[1])
for f in F:
    on, name, seq = False, None, []
    for l in open(f):
        if "--- Optimized code ---" in l: on = True; seq = []; name = None        # the last printout is the code that ran at the end
        if "--- End code ---" in l: on = False
        if not on: continue
        m = re.search(r"object: \S+ <JSFunction (\w+)", l)
        if m: name = m[1]
        if re.search(r"\sblr x16", l): seq.append(name or "-"); name = None
    v, w, b = re.match(r"raw-(v[\d.]+)-(\w+)-(\w+)\.txt", os.path.basename(f)).groups()
    seq = [s for s in seq if s != "-"]; want = ["load"] * 3 + ["set"] + (["store"] if b == "live" else []) + ["load"]
    ok = seq == want; bad += not ok
    print(f"{v:9} Worker.js {w} {b:7}: {' -> '.join(seq)}   {'as expected' if ok else 'NOT EXPECTED: ' + ' -> '.join(want)}")
    if "good 300000 of 300000" not in open(f).read(): print("  the run did not end well"); bad += 1
for n in sys.argv[2:]:
    for s in ("AtomicsLoad", "AtomicsStore"):
        o = subprocess.run(["objdump", "-d", "--disassemble-symbols=_Builtins_" + s, n], capture_output=True, text=True).stdout
        c = {}
        for m in re.finditer(r"\t(ld\w*a\w*r\w*|lda\w+|stl\w+|dmb|swpal|casal)\b", o): c[m[1]] = c.get(m[1], 0) + 1
        label = re.search(r"node-v[\d.]+-darwin-arm64|Cellar/node/[\d.]+", n)
        print(f"{label[0] if label else os.path.basename(n):28} {s:12}: {', '.join(f'{k} x{v}' for k, v in sorted(c.items())) or 'NONE'}")
        bad += not c or any(k.startswith("ldap") for k in c)
print("wrong:", bad); sys.exit(bad != 0)
