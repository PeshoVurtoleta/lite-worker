#!/usr/bin/env python3
# Are the mailbox's per-record functions the same text on the bench build, 1.6.0 and a newer build?
#   python3 research/lossless-lane/tally/hot-same.py . 62b3b73 b297558 > research/lossless-lane/tally/hot-same.txt      (each commit is compared with the bench build 24cddcc)
import subprocess, sys, hashlib, re
repo, commits = sys.argv[1], ["24cddcc"] + sys.argv[2:]
NAMES = ["push", "pushSlab", "drain", "slabDrain", "fbDrain", "arm", "defer", "watch",
         "poke", "soon", "settle", "onWake", "wait", "notOwn", "turn", "rewait", "pass"]
def body(src, name):
    out = []
    for m in re.finditer(r"(?:function " + name + r"\s*\(|(?<![\w.])" + name + r": function\s*\(|get " + name + r"\s*\()", src):
        i = src.index("{", m.start()); d = 0; k = i
        while True:
            c = src[k]
            if c == "/" and src[k + 1] == "/": k = src.index("\n", k)
            elif c in "\"'`":
                q = c; k += 1
                while src[k] != q: k += 2 if src[k] == "\\" else 1
            elif c == "{": d += 1
            elif c == "}":
                d -= 1
                if d == 0: break
            k += 1
        t = re.sub(r"\s*//[^\n]*", "", src[m.start():k + 1]); out.append(re.sub(r"\s+", " ", t))
    return out
tab = {}
for c in commits:
    raw = subprocess.run(["git", "-C", repo, "show", c + ":Worker.js"], capture_output=True, check=True).stdout; src = raw.decode()
    src = src[src.index("function makeMailbox("):]; src = src[:src.index("\n}\n") + 3]; tab[c] = (hashlib.sha256(raw).hexdigest()[:8], {n: body(src, n) for n in NAMES})
print("functions of makeMailbox, comments and white space removed; build =", ", ".join(f"{c} ({t[0]})" for c, t in tab.items()))
for n in NAMES:
    base = tab["24cddcc"][1][n]
    print(f"{n:10} found {len(base)}  " + "  ".join(f"{c}: {'SAME' if tab[c][1][n] == base and base else 'DIFFERENT'}" for c in commits[1:]))
