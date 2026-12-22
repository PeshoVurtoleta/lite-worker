// asm.mjs <Worker.js>: warms readInto() of a shared frameChannel, so that V8 prints its optimized code. No thread, no timing.
// Run by asm.sh with --print-opt-code; asm.py reads the output. Two builds of one text: `live` as it is, `oldText` with the store of the fix removed.
import { readFileSync } from "node:fs";
const STORE = "        Atomics.store(fence, 0, 0);\n", build = process.argv[3];
let text = readFileSync(process.argv[2], "utf8");
if (text.split(STORE).length !== 2) throw new Error("the store is not in the text exactly once");
if (build === "oldText") text = text.replace(STORE, "");
else if (build !== "live") throw new Error("build: live or oldText");
const { frameChannel } = await import("data:text/javascript;base64," + Buffer.from(text).toString("base64"));
const side = () => { const m = new Map(); return { m, on(t, f) { if (!m.has(t)) m.set(t, new Set()); m.get(t).add(f); return () => m.get(t).delete(f); } }; };
const a = side(), b = side(), to = (s) => (t, d) => { for (const f of [...(s.m.get(t) || [])]) f(d); };
const raw = { send() { throw new Error("ring"); }, onRaw() { return () => {}; } };
const cons = frameChannel({ on: b.on, post: to(a), ...raw }, { stride: 4, capacity: 4 }, { role: "consumer", mode: "shared", count: 2 });
const prod = frameChannel({ on: a.on, post: to(b), ...raw }, { stride: 4, capacity: 4 }, { role: "producer", mode: "shared", count: 2 });
if (!cons.shared) throw new Error("not shared");
let n = 0, good = 0;
const dst = new Float32Array(16), fill = (v) => { for (let i = 0; i < 16; i++) v[i] = n; };
const round = () => { n++; prod.produce(fill); if (cons.readInto(dst) && dst[0] === n && dst[15] === n) good++; };
for (let k = 0; k < 60; k++) { for (let i = 0; i < 5000; i++) round(); await new Promise((r) => setImmediate(r)); }
console.log("RESULT", build, process.version, process.arch, "v8", process.versions.v8, "good", good, "of", n);
if (good !== n) process.exit(1);
