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
await CASE("A1 onResize listener that takes itself off and registers again: calls per resize (cap 2000)", async (E) => { const { ctl, a } = await ctlOf(E); let n = 0, off; const f = () => { n++; if (n >= CAP) return; off(); off = ctl.onResize(f); }; off = ctl.onResize(f); a.resize(); await e2flush(); return n; });
await CASE("A2 the same on onVisibility", async (E) => { const { ctl } = await ctlOf(E); let n = 0, off; const f = () => { n++; if (n >= CAP) return; off(); off = ctl.onVisibility(f); }; off = ctl.onVisibility(f); E.setHidden(true); await e2flush(); return n; });
await CASE("A3 a resize listener that picks a scene; each scene registers its own onResize", async (E) => { const { ctl, a } = await ctlOf(E); let n = 0, off = null; const set = (s) => { if (off) off(); off = ctl.onResize(() => { n++; if (n < CAP) set(s === "big" ? "small" : "big"); }); }; set("big"); a.resize(); await e2flush(); return n; });
await CASE("A4 callback form: layout() re-arms itself, first automatic resize message", async (E) => { let n = 0; const { a } = await ctlOf(E, (c, k) => { let off = null; const layout = () => { n++; if (n >= CAP) return; if (off) off(); off = k.onResize(layout); }; layout(); }); const b = n; a.resize(); await e2flush(); return [b, n]; });
await CASE("A5 re-arm with a neighbour: order of calls", async (E) => { const { ctl, a } = await ctlOf(E); const L = []; let off; const f = () => { L.push("A"); if (L.length >= 20) return; off(); off = ctl.onResize(f); }; off = ctl.onResize(f); ctl.onResize(() => L.push("B")); a.resize(); await e2flush(); return L.join(""); });
await CASE("A6 a listener that adds three: all in the same walk", async (E) => { const { ctl, a } = await ctlOf(E); const L = []; let once = true; ctl.onResize(() => { L.push("A"); if (once) { once = false; for (const x of "123") ctl.onResize(() => L.push(x)); } }); a.resize(); await e2flush(); return L.join(""); });
await CASE("B1 a later onCanvas() used only for onVisibility: writes of width on the used canvas, visibility calls", async (E) => { const R = E.rig(), X = R.X; E.wcount(R); X.ctx.onCanvas(() => {}); await e2adopt(R, e2fake(100, 50)); const w0 = X.w.length, v = []; X.ctx.onCanvas(() => {}).onVisibility((x) => v.push(x)); await e2flush(); const w1 = X.w.length; E.setHidden(true); await e2flush(); return { writesBefore: w0, writesByLate: w1 - w0, vis: v }; });
await CASE("C1 terminate() inside the old observer's disconnect() during a second adoption", async (E) => { const { R, h } = await ctlOf(E); const D = globalThis.ResizeObserver.prototype, d = D.disconnect; D.disconnect = function () { D.disconnect = d; d.call(this); h.terminate(); }; let err = "none"; try { h.adoptCanvas(e2fake()); } catch (e) { err = e.message; } const a = E.live(); h.terminate(); const b = E.live(); h.destroy(); return [err, a, b, E.live()]; });
await CASE("C2 terminate() inside observe()", async (E) => { const R = E.rig(), h = R.h; const D = globalThis.ResizeObserver.prototype, d = D.observe; D.observe = function () { D.observe = d; h.terminate(); }; let err = "none"; try { h.adoptCanvas(e2fake()); } catch (e) { err = e.message; } const a = E.live(); h.terminate(); h.destroy(); return [err, a, E.live()]; });
await CASE("C3 terminate() inside getBoundingClientRect()", async (E) => { const R = E.rig(), h = R.h, c = e2fake(); const g = c.getBoundingClientRect; c.getBoundingClientRect = () => { h.terminate(); return g(); }; let err = "none"; try { h.adoptCanvas(c); } catch (e) { err = e.message; } const a = E.live(); h.terminate(); return [err, c.transfers, a, E.live()]; });
await CASE("C4 adoptCanvas() of another element inside getBoundingClientRect()", async (E) => { const R = E.rig(), h = R.h, c = e2fake(); let cb = 0; R.X.ctx.onCanvas(() => cb++); const g = c.getBoundingClientRect; let one = true; c.getBoundingClientRect = () => { if (one) { one = false; h.adoptCanvas(e2fake()); } return g(); }; h.adoptCanvas(c); await e2flush(); const a = E.live(); h.terminate(); return [cb, a, E.live()]; });
await CASE("C5 two adoptions in one task, then a resize event: size messages, callback, live", async (E) => { const R = E.rig(); let cb = 0; R.X.ctx.onCanvas(() => cb++); const w = e2wire(R.h); const a1 = R.h.adoptCanvas(e2fake()), a2 = R.h.adoptCanvas(e2fake()); await e2flush(); const k = w.length; E.win.fire("resize"); await e2flush(); return [w.slice(), w.length - k, cb, E.live()]; });
await CASE("D1 first adoption paused, second adoption, then a late onCanvas(): frames in 3 ticks", async (E) => { const R = E.rig(); const a = await e2adopt(R, e2fake()); a.pause(); await e2flush(); await e2adopt(R, e2fake()); let n = 0; R.X.ctx.onCanvas((c, k) => k.frame(() => n++)); await e2flush(); E.tick(); E.tick(); E.tick(); return n; });
await CASE("D2 second canvas: an onVisibility listener of the callback: calls per hide", async (E) => { let n = 0; const { R } = await ctlOf(E, (c, k) => { k.onVisibility(() => n++); }); await e2adopt(R, e2fake()); n = 0; E.setHidden(true); await e2flush(); return n; });
await CASE("D3 frame(fn, { interval: 70 }) and onCanvas(cb, { interval: 40 }): delays", async (E) => { const { ctl } = await ctlOf(E, null, { interval: 40 }); E.delays.length = 0; ctl.frame(() => {}); ctl.frame(() => {}, { interval: 70 }); E.tmTick(); E.tmTick(); return [E.delays.slice(), E.rafN]; });
await CASE("E1 re-entry: in onResize call frame(), stop, pause(), resume(), onCanvas(), dispose()", async (E) => { const { R, X, ctl, a } = await ctlOf(E); const L = []; let s = ctl.frame(() => L.push("f1")); ctl.onResize(() => { L.push("r"); s(); s = ctl.frame(() => L.push("f2")); ctl.pause(); ctl.resume(); X.ctx.onCanvas(() => L.push("cb2")); }); a.resize(); await e2flush(); E.tick(); const x = L.join(); L.length = 0; ctl.onResize(() => ctl.dispose()); a.resize(); await e2flush(); E.tick(); return [x, L.join(), E.rafQ.length, X.errs]; });
await CASE("E2 in the loop: frame(other), stop, pause then resume: pending frames after each tick", async (E) => { const { ctl } = await ctlOf(E); const L = [], q = []; let st; st = ctl.frame(() => { L.push("a"); st = ctl.frame(() => { L.push("b"); ctl.pause(); ctl.resume(); if (L.length > 3) st(); }); }); for (let i = 0; i < 6; i++) { E.tick(); q.push(E.rafQ.length); } return [L.join(""), q]; });
await CASE("E3 ctl.pause() in the first callback with a loop: frames in 3 ticks", async (E) => { let n = 0; await ctlOf(E, (c, k) => { k.frame(() => n++); k.pause(); }); E.tick(); E.tick(); E.tick(); return n; });
await CASE("F1 after dispose(): what the handle keeps in _cv; after terminate()", async (E) => { const { a, h } = await ctlOf(E); a.dispose(); const k = JSON.stringify(h._cv); h.terminate(); return [k === undefined ? "no field" : k, String(h._cv)]; });
{ let bad = 0, N = 0; for (let x = 1000; x < 9000; x += 0.0371) { N++; if ((x + 16) - x !== 16) bad++; } P("T12 (x + 16) - x !== 16 for x in 1000..9000", [bad, N]); let b2 = 0; for (let x = 1000; x < 9000; x++) if ((x + 16) - x !== 16) b2++; P("T12 the same for whole numbers", b2); }
process.exit(0);
