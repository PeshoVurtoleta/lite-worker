// Loopback test harness. Mocks Blob/URL/Worker so the *actual* serialized
// worker runtime (and the user module fn) runs in-process, wired to the
// main-side handle through microtask-queued postMessage in both directions.
// This exercises real code on both sides -- envelope discrimination, reply
// correlation, raw transport, lifecycle -- without a browser.
//
// Runner: node:test (node --test). Assertions via node:assert/strict.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// Capture the native URL before the loopback mock below shadows it, so the
// version-sync test can still resolve package.json.
const NativeURL = globalThis.URL;

const sources = new Map(); // url -> source string
let urlN = 0;

globalThis.Blob = class Blob {
  constructor(parts) { this._src = parts.join(""); }
};
globalThis.URL = {
  createObjectURL(blob) { const u = "blob:mock/" + ++urlN; sources.set(u, blob._src); return u; },
  revokeObjectURL(u) { sources.delete(u); }
};
globalThis.Worker = class Worker {
  constructor(url) {
    this.onmessage = null; this.onerror = null; this.onmessageerror = null;
    this._terminated = false;
    const self = {
      onmessage: null,
      close: () => { this._closed = true; },
      postMessage: (data) => {
        if (this._terminated) return;
        const snap = structuredClone(data); // real postMessage clones synchronously at call time
        queueMicrotask(() => { if (!this._terminated && this.onmessage) this.onmessage({ data: snap }); });
      }
    };
    this._self = self;
    // Run the serialized worker source with `self` bound to our mock.
    // eslint-disable-next-line no-new-func
    new Function("self", sources.get(url))(self);
  }
  postMessage(data) {
    if (this._terminated) return;
    const snap = structuredClone(data); // real postMessage clones synchronously at call time
    queueMicrotask(() => { if (!this._terminated && this._self.onmessage) this._self.onmessage({ data: snap }); });
  }
  terminate() { this._terminated = true; }
};

const { defineWorker, frameChannel, VERSION } = await import("../Worker.js");

async function throws(fn, match) {
  try { await fn(); return false; }
  catch (e) { return match ? String(e.message).includes(match) : true; }
}

// W8-E2 (wave 8, lane E2): the nine canvas defects of adoptCanvas() / ctx.onCanvas().
// Expected values come from the E2 plan's ASSERTIONS (W8-E2-1 .. -16) and SPEC, not from a run.
// Main-side DOM, ResizeObserver, requestAnimationFrame and setTimeout are stubs installed per test
// (saved and restored in a finally). The stubs count live listeners and observers. rAF and timers
// are stepped by hand (E.tick / E.tmTick), so every frame count is exact. The worker runs in-process
// (first loopback Worker), so a test reads and drives worker-side objects through globalThis.__e2.
// Every test is red on the frozen build c176ce31 unless it says "(guard)".
// ===========================================================================
const E2_W = globalThis.Worker;
const E2_KEYS = ["Worker", "window", "document", "ResizeObserver", "requestAnimationFrame", "cancelAnimationFrame", "setTimeout", "clearTimeout"];
const E2_ST = globalThis.setTimeout;
const e2flush = async () => { await new Promise((r) => setImmediate(r)); await new Promise((r) => setImmediate(r)); };

// A fake canvas element: rw x rh css pixels; counts transferControlToOffscreen() calls.
function e2fake(rw, rh) {
  const c = { width: 0, height: 0, rw: rw || 100, rh: rh || 50, transfers: 0, rectThrow: false, xferThrow: false, bad: false };
  c.getBoundingClientRect = () => { if (c.rectThrow) throw new Error("e2 rect"); return { width: c.rw, height: c.rh }; };
  c.transferControlToOffscreen = () => {
    c.transfers++;
    if (c.xferThrow) throw new Error("e2 transfer");
    return c.bad ? { width: 0, height: 0, f() {} } : { width: 0, height: 0 }; // a function cannot be cloned: post() throws
  };
  return c;
}
// The "lw:canvas*" messages a handle posts to its current worker (patches that worker instance).
function e2wire(h) {
  const a = [], w = h._worker, o = w.postMessage.bind(w);
  w.postMessage = (d, t) => { const r = o(d, t); if (d && typeof d.t === "string" && d.t.indexOf("lw:canvas") === 0) a.push(d.t); return r; };
  return a;
}
const e2listeners = () => { const m = new Map(); return {
  add(t, f) { let s = m.get(t); if (!s) m.set(t, (s = new Set())); s.add(f); },
  del(t, f) { const s = m.get(t); if (s) s.delete(f); },
  n() { let n = 0; m.forEach((s) => { n += s.size; }); return n; },
  fire(t) { const s = m.get(t); if (s) Array.from(s).forEach((f) => f({ type: t })); } }; };

// Runs f(E) with the stubs on. E.rig() makes a spawned handle whose worker body keeps ctx in globalThis.__e2.
async function e2run(f) {
  const G = globalThis, saved = E2_KEYS.map((k) => [k, Object.getOwnPropertyDescriptor(G, k)]), sx = G.__e2;
  const E = { dpr: 1, hidden: false, win: e2listeners(), doc: e2listeners(), ros: new Set(), roThrow: false, discThrow: false,
    rafQ: [], rafN: 0, cafN: 0, rafId: 0, tm: [], delays: [], tmId: 0, ts: 0, hs: [] };
  G.Worker = E2_W;
  G.window = { get devicePixelRatio() { return E.dpr; }, addEventListener: (t, fn) => E.win.add(t, fn), removeEventListener: (t, fn) => E.win.del(t, fn) };
  G.document = { get hidden() { return E.hidden; }, addEventListener: (t, fn) => E.doc.add(t, fn), removeEventListener: (t, fn) => E.doc.del(t, fn) };
  G.ResizeObserver = class {
    constructor(fn) { this.fn = fn; E.ros.add(this); }
    observe() { if (E.roThrow) throw new Error("e2 observe"); }
    disconnect() { E.ros.delete(this); if (E.discThrow) throw new Error("e2 disconnect"); }
  };
  G.requestAnimationFrame = (fn) => { E.rafN++; E.rafQ.push({ id: ++E.rafId, fn }); return E.rafId; };
  G.cancelAnimationFrame = (id) => { E.cafN++; const i = E.rafQ.findIndex((e) => e.id === id); if (i >= 0) E.rafQ.splice(i, 1); };
  G.setTimeout = (fn, ms) => { E.delays.push(ms); E.tm.push({ id: ++E.tmId, fn }); return E.tmId; };
  G.clearTimeout = (id) => { const i = E.tm.findIndex((e) => e.id === id); if (i >= 0) E.tm.splice(i, 1); };
  E.tick = (ts) => { const q = E.rafQ.splice(0); E.ts = ts !== undefined ? ts : Math.max(performance.now(), E.ts) + 16; q.forEach((e) => e.fn(E.ts)); return q.length; };
  E.tmTick = () => { const q = E.tm.splice(0); q.forEach((e) => e.fn()); return q.length; };
  E.live = () => E.win.n() + "/" + E.doc.n() + "/" + E.ros.size;   // window listeners / document listeners / live observers
  E.setHidden = (b) => { E.hidden = b; E.doc.fire("visibilitychange"); };
  E.rig = (opts) => {
    for (const x of E.hs) { try { x.destroy(); } catch (e) { /* the test that threw on purpose counts it */ } }
    E.hs.length = 0; E.rafQ.length = 0; E.tm.length = 0; E.delays.length = 0; E.hidden = false;
    const X = (G.__e2 = { log: [], ctx: null, w: [], errs: [] });
    const h = defineWorker((ctx) => { globalThis.__e2.ctx = ctx; ctx.on("hang", () => new Promise(() => {})); }, opts).spawn();
    E.hs.push(h);
    h.on("error", (d) => X.errs.push(d));
    return { h, X };
  };
  // A user "lw:canvas" handler (registered before onCanvas) that counts every write to canvas.width in X.w.
  E.wcount = (R) => R.X.ctx.on("lw:canvas", (d) => {
    const c = d.canvas; let w = c.width;
    Object.defineProperty(c, "width", { get: () => w, set: (v) => { w = v; R.X.w.push(v); }, configurable: true });
  });
  E.frames = (R) => R.X.log.filter((s) => s === "f").length;
  try { return await f(E); }
  finally {
    for (const x of E.hs) { try { x.destroy(); } catch (e) { /* teardown of a failing build */ } }
    for (const [k, d] of saved) { if (d) Object.defineProperty(G, k, d); else delete G[k]; }
    if (sx === undefined) delete G.__e2; else G.__e2 = sx;
  }
}
const e2adopt = async (R, c, o) => { const a = R.h.adoptCanvas(c, o); await e2flush(); return a; };

import { writeSync } from "node:fs";
const P = (n, v) => writeSync(1, "P " + n + " -> " + JSON.stringify(v) + "\n");
const CASE = async (n, f) => { try { P(n, await e2run(f)); } catch (e) { P(n, "THROW " + String(e && e.message).slice(0, 110)); } };
const CAP = 2000;   // a run that reaches the cap is a worker that never answers again
const ctlOf = async (E, cb, o) => { const R = E.rig(), ctl = R.X.ctx.onCanvas(cb || (() => {}), o), el = e2fake(100, 50), a = await e2adopt(R, el); return { R, X: R.X, ctl, el, a, h: R.h }; };

await CASE("V1 keeper has a stale visible false (adopted hidden, disposed, shown), second canvas, onCanvas() between its canvas and vis messages", async (E) => { const R = E.rig(), X = R.X; E.hidden = true; const a = await e2adopt(R, e2fake()); a.dispose(); E.hidden = false; let n = 0; const off = X.ctx.on("lw:canvas", () => { Promise.resolve().then(() => X.ctx.onCanvas((c, k) => { X.log.push("cb visible " + k.visible); k.onVisibility((v) => X.log.push("vis " + v)); k.frame(() => n++); })); }); R.h.adoptCanvas(e2fake()); await e2flush(); E.tick(); E.tick(); return [X.log, n]; });
await CASE("V2 the same, directly in the lw:canvas handler", async (E) => { const R = E.rig(), X = R.X; E.hidden = true; const a = await e2adopt(R, e2fake()); a.dispose(); E.hidden = false; let n = 0; X.ctx.on("lw:canvas", () => { X.ctx.onCanvas((c, k) => { X.log.push("cb visible " + k.visible); k.onVisibility((v) => X.log.push("vis " + v)); k.frame(() => n++); }); }); R.h.adoptCanvas(e2fake()); await e2flush(); E.tick(); E.tick(); return [X.log, n]; });
await CASE("L1 dt after resume() while hidden / stopped / held, then running: first dt below 100 ms and not negative", async (E) => { const { ctl } = await ctlOf(E); const d = []; ctl.resume(); ctl.pause(); const s = ctl.frame((dt) => d.push(dt)); ctl.resume(); E.tick(); ctl.pause(); ctl.resume(); E.tick(); s(); ctl.resume(); const q = E.rafQ.length; ctl.frame((dt) => d.push(dt)); E.tick(); return [d.length, d.every((x) => x >= 0 && x < 100), q]; });
await CASE("F1 two late controls after a size that changed: writes, callbacks", async (E) => { const R = E.rig(), X = R.X, c = e2fake(100, 50); E.wcount(R); const a = await e2adopt(R, c); c.rw = 77; a.resize(); await e2flush(); for (const k of "ab") X.ctx.onCanvas((cv) => X.log.push(k + cv.width + "/" + X.w.length)); await e2flush(); const w = X.w.length; a.resize(); await e2flush(); return [X.log, w, X.w.length - w]; });
await CASE("F2 a size message in flight when onCanvas() is called, first control alive: writes", async (E) => { const { R, X, a, el } = await ctlOf(E); X.w = []; const cv = []; el.rw = 55; a.resize(); X.ctx.onCanvas((c) => cv.push(c.width)).onResize((w) => cv.push("r" + w)); await e2flush(); return cv; });
process.exit(0);
