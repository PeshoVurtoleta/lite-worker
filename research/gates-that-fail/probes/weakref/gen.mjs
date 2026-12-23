// Builds child.mjs from the 9ce3052 text of pr1bRet(): the same 192 cycles, but each tracked object is also registered by tag in
// a FinalizationRegistry, and after each of 6 settles it prints tracker.size() and the tags not finalized yet. (A WeakRef
// probe is void: new WeakRef() and deref() keep the target alive until the job ends, and settle() runs gc() in that job.)
import { readFileSync, writeFileSync } from "node:fs";
const t = readFileSync(process.argv[2], "utf8"), i = t.indexOf("function pr1bRet("), a = t.indexOf("const src = [", i) + 12, b = t.indexOf('].join("\\n")', a) + 1;
let s = eval(t.slice(a, b)).join("\n");
const sub = (x, y) => { if (s.split(x).length !== 2) throw new Error("anchor " + x); s = s.replace(x, () => y); };
sub("const { tracker } = makeTracker();", "const { tracker: T0 } = makeTracker(), live = {}, fr = new FinalizationRegistry((g) => { if (--live[g] === 0) delete live[g]; }); const tracker = { track(o, c, g) { live[g] = (live[g] || 0) + 1; fr.register(o, g); return T0.track(o, c, g); }, size: () => T0.size() };");
sub("await settle(); await settle();", "const rows = []; for (let k = 0; k < 6; k++) { await settle(); rows.push([tracker.size(), { ...live }]); }");
sub("console.log(JSON.stringify({ size: tracker.size(), pinned: pinned.length }));", "console.log(JSON.stringify(rows));");
writeFileSync(process.argv[3], s);
