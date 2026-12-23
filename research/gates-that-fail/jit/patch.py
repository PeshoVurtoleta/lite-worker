# patch.py <private copy>: measureOps logs one JSON line per reading to $PROBE_LOG (signed delta, used bytes per
# heap space at both anchors); torture.mjs takes ONLY=T6,M9 and goes on after a red tier. Copies only.
import sys
d=sys.argv[1]
g=d+'/node_modules/@zakkster/lite-gc-profiler/Gc.js'
s=open(g).read()
def sub(s,a,b,n=1):
    assert s.count(a)==n,(a,s.count(a)); return s.replace(a,b)
i=s.index('\nfunction measureOps('); j=s.index('\nfunction _readHeapUsedFor(',i)
m=s[i:j]
m=sub(m,"""            sampleBoundary(0);
            gc.phase('steady');
        } else {""","""            sampleBoundary(0); __sp(0); __mk('start');
            gc.phase('steady');
        } else {""")
m=sub(m,"""        sampleBoundary(2);
""","""        sampleBoundary(2); __sp(1); __mk('end');
""")
k=m.rindex('    return {')
m=m[:k]+"""    if (__LOG) __af(__LOG, JSON.stringify({ tag: globalThis.__tag || '', tid: __tid, ops, t: +steadyStartT.toFixed(0), ms: +elapsedMs.toFixed(1), used: steadyStartUsed, delta: steadyEndUsed - steadyStartUsed, sp: __diff() }) + '\\n');
"""+m[k:]
s=s[:i]+m+s[j:]
s="""import { appendFileSync as __af, writeSync as __ws } from 'node:fs'; import { threadId as __tid } from 'node:worker_threads'; import * as __v8 from 'node:v8';
const __LOG = process.env.PROBE_LOG, __names = __v8.getHeapSpaceStatistics().map((x) => x.space_name), __S = [new Float64Array(32), new Float64Array(32)];
function __sp(k) { if (!__LOG) return; const a = __v8.getHeapSpaceStatistics(); for (let i = 0; i < a.length; i++) __S[k][i] = a[i].space_used_size; }
function __mk(w) { if (process.env.PROBE_MARK) __ws(1, '## ' + (globalThis.__tag || '') + ' tid' + __tid + ' ' + w + '\\n'); }
function __diff() { const o = {}; __names.forEach((n, i) => { const d = __S[1][i] - __S[0][i]; if (d !== 0) o[n.replace('_space', '')] = d; }); return o; }
"""+s
open(g,'w').write(s)
t=d+'/test/torture.mjs'; s=open(t).read()
s=sub(s,'for (const tier of TIERS) {\n  if (tier.pending)','const ONLY = process.env.ONLY ? process.env.ONLY.split(",") : null;\nfor (const tier of TIERS) {\n  if (ONLY && !ONLY.includes(tier.name)) continue;\n  globalThis.__tag = tier.name;\n  if (tier.pending)')
s=sub(s,'    failed = true;\n    break;\n','    failed = true;\n')
open(t,'w').write(s)
a=d+'/test/torture/mailbox-alloc.mjs'; s=open(a).read()
s=sub(s,'  try {\n    for (let i = 0; i < pre; i++) op(i);\n','  try {\n    globalThis.__tag = "M9:" + window + ":" + isolate;\n    for (let i = 0; i < pre; i++) op(i);\n')
open(a,'w').write(s)
