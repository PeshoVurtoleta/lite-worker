// shapes.mjs <engine.js>: program shapes with several controls / canvases over time, on the sim.mjs stubs (sync loopback). One line per shape.
// Log: wN=v engine/user width write on canvas N; "X cb N" callback of control X with canvas N; "X vis b", "X rs w", "X fr" frames counted per tick.
import { S, FC } from "./sim.mjs"; import { pathToFileURL } from "node:url";
const lw = await import(pathToFileURL(process.argv[2]).href); let cn = 0;
const el = (w, h = 50) => { const e = { w, h, getBoundingClientRect() { return { width: e.w, height: e.h }; }, transferControlToOffscreen() { const c = new FC(++cn); c.log = true; return c; } }; return e; };
const flush = async () => { for (let i = 0; i < 30; i++) await null; };
function rig(body) { S.raf.length = 0; S.win.clear(); S.doc.clear(); S.ros.clear(); S.hidden = false; S.L = []; cn = 0; globalThis.LOG = S.L; globalThis.G = {};
  const h = lw.defineWorker(body); h.on("error", () => {}); h.spawn(); const R = { h, L: S.L };
  R.d = async () => { await flush(); while (h._worker && h._worker.q.length) { const m = h._worker.q.shift(); h._worker.s.onmessage({ data: m }); await flush(); } };
  R.tick = (n = 1) => { for (let k = 0; k < n; k++) { const q = S.raf.splice(0); for (const e of q) e.f(performance.now() + 16); } };
  R.m = (s) => S.L.push("|" + s); R.hide = (v) => { S.hidden = v; S.doc.forEach((f) => f()); }; return R; }
const out = {}; const shape = async (name, body, main) => { const R = rig(body); try { await main(R); } catch (e) { S.L.push("THROW " + e.message); } out[name] = S.L.join(" "); };
const fr = "(n)=>()=>{globalThis.LOG.push(n+' fr')}";
// 1 waiting control with a vis + resize listener registered in the same run (kills replay without !skip)
await shape("1 wait+listeners", (ctx) => { const L = globalThis.LOG; ctx.onCanvas((c) => L.push("E cb " + c.id));
  ctx.on("go", () => { const w = ctx.onCanvas((c) => L.push("W cb " + c.id)); w.onVisibility((v) => L.push("W vis " + v)); w.onResize((a) => L.push("W rs " + a)); }); },
  async (R) => { const e = el(100), a = R.h.adoptCanvas(e); await R.d(); R.m("go"); R.h.post("go"); await R.d(); R.m("size77"); e.w = 77; a.resize(); await R.d(); R.m("hide"); R.hide(true); await R.d(); R.m("show"); R.hide(false); await R.d(); R.m("pause"); a.pause(); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); });
// 2 raw lw:canvas handler registered BEFORE control 1, makes a control at the 2nd canvas (control 1 holds canvas 1)
await shape("2 raw-before at 2nd", (ctx) => { const L = globalThis.LOG; let n = 0; ctx.on("lw:canvas", () => { if (++n === 2) ctx.onCanvas((c) => L.push("R cb " + c.id)); }); ctx.onCanvas((c) => L.push("E cb " + c.id)); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); R.m("3rd"); R.h.adoptCanvas(el(60)); await R.d(); });
// 3 raw lw:canvas handler AFTER control 1, makes a control at each canvas
await shape("3 raw-after each", (ctx) => { const L = globalThis.LOG; let n = 0; ctx.onCanvas((c) => L.push("E cb " + c.id)); ctx.on("lw:canvas", () => { const k = ++n; ctx.onCanvas((c) => L.push("R" + k + " cb " + c.id)); }); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); R.m("3rd"); R.h.adoptCanvas(el(60)); await R.d(); });
// 4 waiting control across terminate()+spawn(); old adoption handle used after
await shape("4 wait,terminate,spawn", (ctx) => { const L = globalThis.LOG; ctx.onCanvas((c) => L.push("E cb " + c.id)); ctx.on("go", () => { ctx.onCanvas((c) => L.push("W cb " + c.id)); }); },
  async (R) => { const a = R.h.adoptCanvas(el(100)); await R.d(); R.h.post("go"); await R.d(); R.m("term"); R.h.terminate(); R.L.push("ros " + S.ros.size + " doc " + S.doc.size); a.pause(); a.resize(); R.L.push("q " + (R.h._worker ? R.h._worker.q.length : "none"));
    R.h.spawn(); a.resume(); R.L.push("q " + R.h._worker.q.length); R.m("adopt"); const b = R.h.adoptCanvas(el(90)); await R.d(); a.dispose(); R.L.push("ros " + S.ros.size); R.h.post("go"); await R.d(); R.m("3rd"); R.h.adoptCanvas(el(60)); await R.d(); });
// 5 splash then main control (Q-E3-1 cost), then 2nd canvas
await shape("5 splash,main", (ctx) => { const L = globalThis.LOG; ctx.onCanvas((c, k) => { L.push("S cb " + c.id); k.dispose(); }); ctx.on("go", () => { ctx.onCanvas((c, k) => { L.push("M cb " + c.id); k.onResize((w) => L.push("M rs " + w)); }); }); },
  async (R) => { const e = el(100), a = R.h.adoptCanvas(e); await R.d(); R.h.post("go"); await R.d(); R.m("size"); e.w = 77; a.resize(); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); });
// 6 holder disposes inside its onResize and makes a new control there
await shape("6 handoff in onResize", (ctx) => { const L = globalThis.LOG; ctx.onCanvas((c, k) => { L.push("E cb " + c.id); k.onResize((w) => { L.push("E rs " + w); k.dispose(); ctx.onCanvas((c2, k2) => { L.push("N cb " + c2.id); k2.onResize((w2) => L.push("N rs " + w2)); }); }); }); },
  async (R) => { const e = el(100), a = R.h.adoptCanvas(e); await R.d(); R.m("size"); e.w = 77; a.resize(); await R.d(); R.m("size2"); e.w = 60; a.resize(); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); });
// 7 two waiting controls, holder disposed meanwhile, 2nd canvas, then a size
await shape("7 two waiting", (ctx) => { const L = globalThis.LOG; const E = ctx.onCanvas((c) => L.push("E cb " + c.id)); ctx.on("go", () => { ctx.onCanvas((c) => L.push("W1 cb " + c.id)); ctx.onCanvas((c) => L.push("W2 cb " + c.id)); }); ctx.on("de", () => E.dispose()); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.h.post("go"); R.h.post("de"); await R.d(); R.m("2nd"); const e = el(90), b = R.h.adoptCanvas(e); await R.d(); R.m("size"); e.w = 70; b.resize(); await R.d(); });
// 8 waiting control paused by its own pause(); old adoption paused by main; 2nd canvas; frames; resume
await shape("8 wait, own pause", (ctx) => { const L = globalThis.LOG; ctx.onCanvas(() => {}); ctx.on("go", () => { G.w = ctx.onCanvas((c, k) => { L.push("W cb " + c.id); k.frame(() => L.push("W fr")); }); G.w.pause(); }); ctx.on("res", () => G.w.resume()); },
  async (R) => { const a = R.h.adoptCanvas(el(100)); await R.d(); R.h.post("go"); await R.d(); a.pause(); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); R.tick(2); R.m("res"); R.h.post("res"); await R.d(); R.tick(2); });
// 9 early control, user pause() before the canvas
await shape("9 early pause first", (ctx) => { const L = globalThis.LOG; G.e = ctx.onCanvas((c, k) => { L.push("E cb " + c.id); k.frame(() => L.push("E fr")); }); G.e.pause(); ctx.on("res", () => G.e.resume()); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.tick(2); R.m("res"); R.h.post("res"); await R.d(); R.tick(2); });
// 10 waiting control with a loop started outside the callback; tab hidden then shown while it waits; then 2nd canvas hidden
await shape("10 wait loop + vis", (ctx) => { const L = globalThis.LOG; ctx.onCanvas(() => {}); ctx.on("go", () => { const w = ctx.onCanvas((c) => L.push("W cb " + c.id)); w.frame(() => L.push("W fr")); w.onVisibility((v) => L.push("W vis " + v)); }); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.h.post("go"); await R.d(); R.tick(1); R.m("hide"); R.hide(true); await R.d(); R.tick(1); R.m("show"); R.hide(false); await R.d(); R.tick(1); R.m("hide"); R.hide(true); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); R.tick(1); R.m("show"); R.hide(false); await R.d(); R.tick(1); });
// 11 early cb makes an inner control at each canvas (Q-R4 x Wait): growth per canvas
await shape("11 inner per canvas", (ctx) => { const L = globalThis.LOG; let n = 0; ctx.onCanvas((c) => { L.push("E cb " + c.id); const k = ++n; ctx.onCanvas((c2) => L.push("I" + k + " cb " + c2.id)); }); },
  async (R) => { R.h.adoptCanvas(el(100)); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); R.m("3rd"); R.h.adoptCanvas(el(60)); await R.d(); });
// 12 nobody alive: canvas, size, late (replay), its cb makes inner (waits), size, 2nd
await shape("12 untaken replay+inner", (ctx) => { const L = globalThis.LOG; ctx.on("go", () => { ctx.onCanvas((c, k) => { L.push("L cb " + c.id); k.onResize((w) => L.push("L rs " + w)); ctx.onCanvas((c2) => L.push("I cb " + c2.id)); }); }); },
  async (R) => { const e = el(100), a = R.h.adoptCanvas(e); await R.d(); e.w = 77; a.resize(); await R.d(); R.m("go"); R.h.post("go"); await R.d(); R.m("size"); e.w = 60; a.resize(); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); });
// 13 control made in raw lw:canvas:size / :vis handlers on a taken canvas and on an untaken one
await shape("13 raw size/vis makers", (ctx) => { const L = globalThis.LOG; let s = 0, v = 0; G.E = ctx.onCanvas((c) => L.push("E cb " + c.id)); ctx.on("de", () => G.E.dispose());
  ctx.on("lw:canvas:size", () => { const k = ++s; ctx.onCanvas((c) => L.push("S" + k + " cb " + c.id)); }); ctx.on("lw:canvas:vis", () => { const k = ++v; if (k > 1) ctx.onCanvas((c) => L.push("V" + k + " cb " + c.id)); }); },
  async (R) => { const e = el(100), a = R.h.adoptCanvas(e); await R.d(); R.m("size"); e.w = 77; a.resize(); await R.d(); R.m("hide"); R.hide(true); await R.d(); R.m("2nd"); R.h.adoptCanvas(el(90)); await R.d(); });
// 14 waiting disposed then later canvases: does the disposed waiting control or a kept one retain canvas 1 (WeakRef after gc)
await shape("14 retain", (ctx) => { const L = globalThis.LOG; ctx.onCanvas((c, k) => { G.r1 = new WeakRef(c); k.dispose(); }); ctx.on("go", () => { G.w = ctx.onCanvas(() => L.push("W cb")); if (G.disp) G.w.dispose(); }); ctx.on("drop", () => { G.w = null; }); },
  async (R) => { for (const disp of [true, false]) { G.disp = disp; R.h.adoptCanvas(el(100)); await R.d(); R.h.post("go"); await R.d(); R.h.adoptCanvas(el(90)); await R.d(); R.h.adoptCanvas(el(60)); await R.d(); globalThis.gc(); await new Promise((r) => setTimeout(r, 20)); globalThis.gc();
    R.L.push((disp ? "disposed-wait kept: " : "live-wait kept: ") + (G.r1.deref() ? "c1 ALIVE" : "c1 freed")); R.h.post("drop"); await R.d(); globalThis.gc(); await new Promise((r) => setTimeout(r, 20)); globalThis.gc(); R.L.push("dropped: " + (G.r1.deref() ? "c1 ALIVE" : "c1 freed")); } });
for (const k in out) console.log(k + " :: " + out[k]);
