// alloc.mjs <engine>: bytes per dispatch on 5 paths + a nested-dispatch / terminate+spawn re-entrance check.
import { pathToFileURL } from "node:url";
const sources = new Map(); let urlN = 0;
globalThis.Blob = class { constructor(p) { this._src = p.join(""); } };
globalThis.URL = { createObjectURL(b) { const u = "blob:a/" + ++urlN; sources.set(u, b._src); return u; }, revokeObjectURL(u) { sources.delete(u); } };
globalThis.Worker = class {
  constructor(url) { this.onmessage = null; this.onerror = null; const self = { onmessage: null, close() {}, postMessage() {} }; this._self = self; new Function("self", sources.get(url))(self); }
  postMessage() {} terminate() {}
};
const { defineWorker } = await import(pathToFileURL(process.argv[2]).href);
const h = defineWorker((ctx) => { ctx.on("p", () => {}); ctx.onRaw(() => {}); }).spawn();
let sink = 0;
h.on("tick", () => { sink++; }); h.onRaw(() => { sink++; });
const ws = h._worker._self;
const evR = { data: new ArrayBuffer(8) }, evT = { data: { t: "tick", d: 1 } }, evE = { data: { i: 123456, d: 1 } };
const evWP = { data: { t: "p", d: 1 } };
const noop = (ev) => { sink += ev === null ? 1 : 0; };
const lanes = [
  ["empty", (ev) => noop(ev), evR],
  ["h raw", (ev) => h._onMessage(ev), evR],
  ["h typed", (ev) => h._onMessage(ev), evT],
  ["h reply-env", (ev) => h._onMessage(ev), evE],
  ["w raw", (ev) => ws.onmessage(ev), evR],
  ["w post", (ev) => ws.onmessage(ev), evWP],
];
const K = 50000, W = 6;
const out = [];
for (const [name, f, ev] of lanes) {
  for (let i = 0; i < 200000; i++) f(ev);
  let best = Infinity; const ws_ = [];
  for (let w = 0; w < W; w++) {
    globalThis.gc(); const a = process.memoryUsage().heapUsed;
    for (let i = 0; i < K; i++) f(ev);
    const b = process.memoryUsage().heapUsed; const bpo = (b - a) / K; ws_.push(bpo.toFixed(1));
    if (w > 0 && bpo < best) best = bpo;
  }
  out.push(name.padEnd(12) + " min(w1..) " + best.toFixed(2) + " B/op  windows " + ws_.join(" "));
}
console.log(out.join("\n"));
// re-entrance: a nested synchronous dispatch from inside a handler, and terminate()+spawn() inside a handler
const log = [];
const h2 = defineWorker(() => {}).spawn();
let nested = false;
h2.on("x", () => { log.push("A"); if (!nested) { nested = true; h2._onMessage({ data: { t: "x", d: 0 } }); } });
h2.on("x", () => { log.push("B"); });
h2._onMessage({ data: { t: "x", d: 0 } });
console.log("nested dispatch:", log.join(" "), "(want A A B B)");
const log2 = [];
const h3 = defineWorker(() => {}).spawn();
h3.on("x", () => { log2.push("A"); h3.terminate(); h3.spawn(); });
h3.on("x", () => { log2.push("B"); });
h3._onMessage({ data: { t: "x", d: 0 } });
console.log("terminate+spawn in handler:", log2.join(" "), "(want A B)");
const log3 = [];
const h4 = defineWorker(() => {}).spawn();
let n4 = 0;
const nx = () => { const off = h4.on("error", () => { off(); log3.push("E"); if (++n4 < 40) nx(); }); }; nx();
try { h4._onErr({ type: "error", message: "m" }); } catch (e) { log3.push("threw " + e.message); }
console.log("_onErr re-register:", log3.join(" "), "(want E)");
