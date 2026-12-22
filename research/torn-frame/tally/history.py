#!/usr/bin/env python3
# history.py: when the fault came, when it went, and whether the code it lives in is still the text that was tested. Reads git only. Run inside the repository: python3 history.py > history.txt
import hashlib, os, re, subprocess
git = lambda *a: subprocess.run(["git", *a], capture_output=True, text=True).stdout
D = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def seq(t):   # the shared-memory part of readInto(): from the first SEQ load to the re-check, comments and spaces out
    i = t.index("readInto: function"); i = t.index("for (var attempt", i); j = t.index("=== s0) {", i) + 9
    return re.sub(r"\s+", " ", re.sub(r"//[^\n]*", "", t[i:j])).strip()
def pub(t):   # the shared producer's publish: from the first SEQ step to the return
    i = t.index("// -> odd"); i = t.rindex("\n", 0, i); return " ".join(m[1] for m in re.finditer(r"Atomics\.\w+\(hdr, (\w+)", t[i:t.index("return true", i)]))
rows = [("1.3.0", "2a97d5f"), ("the probed build", "894371c"), ("before the fix", "7f7ba19"), ("the fix", "25a8cc9"), ("run 49230746533", "723a789"), ("1.5.0", "v1.5.0"), ("1.6.0", "v1.6.0"), ("after 1.6.0", "e305b73")]
fixed = seq(git("show", "25a8cc9:Worker.js"))
for name, c in rows:
    t = git("show", c + ":Worker.js"); s = seq(t)
    print(f"{name:17} {c:8} {git('log', '-1', '--format=%cs', c).strip()} Worker.js {hashlib.sha256(t.encode()).hexdigest()[:8]}: store {'yes' if 'Atomics.store(fence, 0, 0)' in s else 'NO '}; the copy and its checks: {'SAME as the fix' if s == fixed else 'the fix without the store' if s == fixed.replace('Atomics.store(fence, 0, 0); ', '') else 'other text'}; publish: {pub(t)}")
cs = sorted({l.split(" | ")[1] for l in open(D + "/hosted/runs.txt") if not l.startswith("#") and not l.rstrip().endswith("| 0")})
print(f"the {len(cs)} commits of the hosted runs with FT rows: {sum(seq(git('show', c + ':Worker.js')) == fixed for c in cs)} have the copy and its checks as the fix has them")
print("the fix:", fixed)
