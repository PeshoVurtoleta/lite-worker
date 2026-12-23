// v.mjs -- the verifier's own helpers (Node cases). Engines, a producer in a REAL thread, a fault hook.
import { lw as frozen, until, turn } from "../kit.mjs";
export const load = (p) => import(new URL(p, import.meta.url).href);
export const engines = async () => [["8c37fbbe", frozen], ["1.6.0", await load("../old/1.6.0/Worker.js")], ["64dc30e0", await load("../old/64dc30e0/Worker.js")]];
export const only = async (n) => [[n, await load("fix/Worker." + n + ".js")]];
export const uncaught = [];
process.on("uncaughtException", (e) => uncaught.push(String(e && e.message || e)));
export { body } from "./body.mjs";
export const LAY = { stride: 1, capacity: 4 };
// Faults on this thread only (the producer lives in the worker): one throw at one step of the consumer's attach.
let armed = null, keep = false; export let fired = 0;
export const arm = (k, always = false) => { armed = k; keep = always; }, disarm = () => { armed = null; };
const hit = (k) => { if (armed !== k) return; if (!keep) armed = null; fired++; throw new RangeError("fault: " + k); };
const S = SharedArrayBuffer, I = Int32Array, F = Float32Array;
globalThis.SharedArrayBuffer = new Proxy(S, { construct(t, a, nt) { if (a[0] === 256) hit("word"); return Reflect.construct(t, a, nt === globalThis.SharedArrayBuffer ? t : nt); } });
globalThis.Int32Array = new Proxy(I, { construct(t, a, nt) { if (a[0] instanceof S && a[1] === 0 && a[2] === 4) hit("header"); return Reflect.construct(t, a, nt === globalThis.Int32Array ? t : nt); } });
globalThis.Float32Array = new Proxy(F, { construct(t, a, nt) { if (a[0] instanceof S && a[1] > 16) hit("slot"); return Reflect.construct(t, a, nt === globalThis.Float32Array ? t : nt); } });
export { until, turn };
// k frames, one read after each: how many produce() said true for, and how many of those the consumer read.
export const rounds = async (h, name, c, k) => {
  let yes = 0, seen = 0, mode = "";
  for (let i = 0; i < k; i++) { const a = await h.call("go", { name }); if (a.r[0]) yes++; mode = a.mode; const d = new F(4); if (c.readInto(d) && d[0] === a.n) seen++; }
  return { yes, seen, producer: mode, consumer: c.mode, dropped: c.dropped };
};
