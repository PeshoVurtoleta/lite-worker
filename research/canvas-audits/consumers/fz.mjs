// fz.mjs <schedules per row> [row regexp] [engine A] [engine B]: review F23 round 1. Not derived from fuzz2c.
// A REAL WorkerHandle (defineWorker) of the engine over an in-process worker that runs the real runtime source: delivery on both
// sides is the shipped code (live Set forEach). Queue order is drawn; `sync` rows deliver inside postMessage.
// Each schedule is a list of draws made before it runs, so engine A (base) and engine B (head) get the same one.
import { pathToFileURL } from "node:url"; import { resolve, dirname } from "node:path"; import { fileURLToPath } from "node:url";
const H = dirname(fileURLToPath(import.meta.url)), N = +(process.argv[2] || 500), ROWS = new RegExp(process.argv[3] || ".");
const load = (p) => import(pathToFileURL(resolve(p)).href);
const EA = await load(process.argv[4] || H + "/../base/Worker.js"), EB = await load(process.argv[5] || H + "/../head/Worker.js");
const OLD = await load(H + "/../head/test/torture/frozen/Worker-1.4.0.js");
let x = 0x1d872b41; const u32 = () => { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; return x >>> 0; }; const rnd = (n) => u32() % n;
// --- in-process worker
globalThis.Blob = class { constructor(p) { this.s = p.join(""); } }; URL.createObjectURL = (b) => b.s; URL.revokeObjectURL = () => {};
const factories = new Map(); let onCtx = null, SYNC = false, world = null;
globalThis.Worker = class { constructor(src) {
  let f = factories.get(src); if (!f) factories.set(src, f = new Function("self", "__hook", src));
  this.alive = true; this.in = []; this.out = []; this.onmessage = null; const me = this; world.w = this;
  this.self = { onmessage: null, close() {}, postMessage(m, t) { const c = structuredClone(m, { transfer: t || [] }); world.typed += c && c.t !== undefined ? 1 : 0; if (SYNC) me.toMain(c); else me.out.push(c); } };
  f(this.self, (ctx) => { world.ctx = ctx; }); }
  postMessage(m, t) { const c = structuredClone(m, { transfer: t || [] }); if (!this.alive) return; world.typed += c && c.t !== undefined ? 1 : 0; if (SYNC) this.self.onmessage({ data: c }); else this.in.push(c); }
  toMain(c) { if (this.alive && this.onmessage) this.onmessage({ data: c }); }
  terminate() { this.alive = false; this.in.length = this.out.length = 0; } };
const L = { stride: 1, capacity: 1 }, L2 = { stride: 1, capacity: 2 };
const val = (c) => { const v = c.read(); return v === null ? null : v.length ? v[0] : "detached"; };
const ACT = ["none", "none", "none", "throw", "self", "other", "build", "swap", "sayoff", "saybuild"];
function script(o) { const s = { count: 2 + rnd(3), ops: [], pre: rnd(4), end: [], k: [] }; for (let i = 0; i < 64; i++) s.k.push(u32()); for (let i = 8 + rnd(60); i > 0; i--) s.ops.push([rnd(20), u32(), u32()]); for (let i = 0; i < 24; i++) s.end.push(u32()); return s; }
let TR = null, tid = 0; const tr = (...a) => { if (TR) TR.push(a.join(' ')); };
function run(E, o, s) {
  tid = 0;
  SYNC = !!o.sync; const R = { thr: 0, pthr: 0, flood: 0, free: 0, last: null, w: 0, held: 0, typed: 0, builds: 0, disp: 0, dispHeld: 0, multi: 0, actDone: 0, msg: "", mode: "", np: 1, respawn: 0, cap: 0, inact: 0 };
  world = { typed: 0, w: null, ctx: null };
  const h = E.defineWorker((ctx) => { __hook(ctx); }); h.spawn(); let quiet = false, ki = 0, inAct = 0; const K = (n) => s.k[ki++ % 64] % n;
  const err = (e) => { if (e && e.message === "user") return; R.thr++; R.msg = String(e && e.message); };
  const guard = (f) => { try { return f(); } catch (e) { err(e); return undefined; } };
  const consMain = o.dir === "wm"; const near = () => consMain ? h : world.ctx, far = () => consMain ? world.ctx : h;
  const mk = (t, lay, opt, old) => (old ? OLD : E).frameChannel(t, lay, opt);
  h.on("error", (e) => { if (e && e.message !== "user") { R.thr++; R.msg = "typed: " + (e && e.message); } });
  let C = [], P = [];
  const listen = () => { near().on("u", (d) => { if (quiet) return; inAct++; if (d === 0) build(); else if (C.length) kill(C[K(C.length)]); inAct--; }); };
  const mkAct = (kind, at) => { let n = 0; return (v) => { n++; if (quiet || n < at) return; const me = act.me; if (kind === "throw") { if (K(3) === 0) throw new Error("user"); return; } if (n > at) return; R.actDone++; inAct++;
    try { if (kind === "self") { if (me) kill(me); } else if (kind === "other") { const q = C.filter((c) => c !== me); if (q.length) kill(q[K(q.length)]); } else if (kind === "build") build(); else if (kind === "swap") { if (me) kill(me); build(); } else if (kind === "sayoff") far().post("u", 1); else if (kind === "saybuild") far().post("u", 0); } finally { inAct--; } }; function act() {} };
  function build() { if (C.length >= 4) return; const kind = o.acts ? ACT[K(ACT.length)] : "none", at = 1 + K(4); const old = o.old === "cons" || (o.old === "mix" && K(2) === 0); let me = null, n = 0;
    const onFrame = kind === "none" ? undefined : () => { n++; if (quiet || n < at) return; if (kind === "throw") { if (K(3) === 0) throw new Error("user"); return; } if (n > at) return; R.actDone++; inAct++;
      try { if (kind === "self") { if (me) kill(me); } else if (kind === "other") { const q = C.filter((c) => c !== me); if (q.length) kill(q[K(q.length)]); } else if (kind === "build") build(); else if (kind === "swap") { if (me) kill(me); build(); } else if (kind === "sayoff") near().post("e", 1); else if (kind === "saybuild") near().post("e", 0); } finally { inAct--; } };
    const mode = o.shared ? (K(3) ? "auto" : "transfer") : "transfer", cnt = o.counts ? 2 + K(4) : s.count;
    me = mk(near(), L, { role: "consumer", mode, count: cnt, onFrame }, old); me.old = old; me.id = 'c' + (++tid); tr('build', me.id, mode, 'cnt', cnt, kind, old ? '1.4.0' : '', inAct ? 'nested' : ''); C.push(me); R.builds++; if (inAct) R.inact++; if (C.length > 1) R.multi++; return me; }
  function kill(c) { const i = C.indexOf(c); if (i < 0) return; C.splice(i, 1); if (c.read()) R.dispHeld++; R.disp++; if (inAct) R.inact++; tr('dispose', c.id, 'mode', c.mode, 'val', val(c), inAct ? 'nested' : ''); c.dispose(); }
  const mkP = () => { const m = o.shared ? ["transfer", "auto", "shared"][K(3)] : "transfer"; const old = o.old === "prod" || (o.old === "mix" && K(2) === 0); const p = mk(far(), L, { role: "producer", mode: m, count: o.counts ? 2 + K(4) : s.count }, old); p.old = old; p.id = 'p' + (++tid); const d0 = p.dispose; p.dispose = () => { tr('end', p.id, p.mode); d0(); }; tr('producer', p.id, m, old ? '1.4.0' : ''); P.push(p); return p; };
  const echo = () => far().on("e", (d) => far().post("u", d));   // the far side answers: a typed handler on the consumers' side then builds / disposes
  const put = (p, v) => { try { return p.produce((f) => { f[0] = v; }); } catch (e) { if (e.message === "user") return true; R.pthr++; R.msg = "produce: " + e.message; return "T"; } };
  const step = (side) => { const w = world.w; if (!w.alive) return false; const q = side ? w.in : w.out; if (!q.length) return false; const m = q.shift(); if (side) guard(() => w.self.onmessage({ data: m })); else guard(() => w.toMain(m)); return true; };
  const CAP = 3000; const pump = () => { let n = 0; for (;;) { const a = step(0), b = step(1); if (!a && !b) break; if (++n > CAP) { R.flood++; world.w.in.length = world.w.out.length = 0; break; } } if (n > R.cap) R.cap = n; };
  listen(); echo();
  // the second channel of another size, opposite direction on the same transport: supported
  let c2 = null, p2 = null, l2 = 0; const mk2 = () => { c2 = mk(far(), L2, { role: "consumer", mode: "transfer", count: 2 }); p2 = mk(near(), L2, { role: "producer", mode: "transfer", count: 2 }); };
  const C2 = [], P2 = [], ch2 = !!o.ch2, cn = () => o.opp ? far() : near(), pn = () => o.opp ? near() : far();
  const mkC2 = () => C2.push(mk(cn(), L2, { role: "consumer", mode: o.ch2, count: 2 })), mkP2 = () => P2.push(mk(pn(), L2, { role: "producer", mode: o.ch2, count: 2 })), put2 = (p) => { try { p.produce((f) => { f[0] = ++l2; }); } catch (e) { R.pthr++; R.msg = "ch2 " + e.message; } };
  if (ch2) { mkP2(); mkC2(); }
  if (o.two) mk2();
  let v = 1; if (s.pre & 1) { guard(build); mkP(); } else { mkP(); guard(build); } if (s.pre & 2) pump();
  const chk = () => { for (const p of P) if (!p.old && p.free > p.count) R.free++; };
  for (const [op, a, b] of s.ops) {
    if (ch2 && (b >>> 8) % 3 === 0) { const k = (b >>> 12) % 8, j = b >>> 16; if (TR) tr('   ch2', ['put','put','put', P2.length > 1 ? 'dispose old p' : 'replace p (dispose, build)', P2.length < 2 ? 'build 2nd p' : '-', C2.length > 1 ? 'dispose old c' : 'replace c', C2.length < 2 ? 'build 2nd c' : '-', 'step'][k], '| p', P2.length, 'c', C2.map((c) => c.mode + ':' + val(c)).join(' ')); if (k < 3) put2(P2[j % P2.length]); else if (k === 3) { if (P2.length > 1) P2.shift().dispose(); else { P2.shift().dispose(); mkP2(); } } else if (k === 4) { if (o.lim !== 'none' && o.lim !== 'cons' && P2.length < 2) mkP2(); } else if (k === 5) { C2.shift().dispose(); if (!C2.length) mkC2(); } else if (k === 6) { if (o.lim !== 'none' && o.lim !== 'prod' && C2.length < 2) mkC2(); } else step(j & 1); }
    if (op < 6) { if (P.length) put(P[a % P.length], ++v); }
    else if (op < 9) step(0); else if (op < 12) step(1);
    else if (op === 12) { if (C.length) C[a % C.length].read(); }
    else if (op === 13 || op === 14) guard(build);
    else if (op === 15 || op === 16) { if (C.length > 1 || b % 4 === 0) if (C.length) guard(() => kill(C[a % C.length])); }
    else if (op === 17) { if (o.prods && P.length < 3) { guard(mkP); R.np++; } }
    else if (op === 18) { if (o.prods && P.length > 1) P.splice(a % P.length, 1)[0].dispose(); else if (c2) { put(p2, ++l2); } }
    else if (op === 19) { if (o.respawn && b % 3 === 0) { R.respawn++; tr('terminate+spawn'); h.terminate(); if (consMain) P = []; else C = []; c2 = p2 = null; if (a & 1) guard(() => { if (consMain) { if (a & 2 && C.length) kill(C[0]); if (a & 4) build(); } else if (P.length) { put(P[0], ++v); } });
        h.spawn(); if (!consMain) near().on("u", (d) => { if (quiet) return; if (d === 0) build(); else if (C.length) kill(C[K(C.length)]); }); else echo(); if (o.two) { if (consMain) { mk2(); } }
        if (consMain) { if (a & 8 && C.length) guard(() => kill(C[0])); mkP(); } else guard(build); } else pump(); }
    tr('op', op, 'cons', C.map((c) => c.id + ':' + c.mode + ':' + val(c)).join(' '), '| prods', P.map((p) => p.id + ':' + p.free).join(' '), '| q', world.w.in.map((m) => m.t || 'raw').join(','), '/', world.w.out.map((m) => m.t || 'raw').join(','));
    chk(); }
  quiet = true; let ei = 0; const D = (n) => s.end[ei++ % 24] % n;
  if (!C.length) guard(build); if (!P.length) mkP(); const keep = C[D(C.length)], kp = P[D(P.length)];
  tr('SURVIVORS', keep.id, keep.mode, keep.count, kp.id, kp.mode, kp.count); const rest = [...C.filter((c) => c !== keep).map((c) => () => kill(c)), ...P.filter((p) => p !== kp).map((p) => () => p.dispose())];
  while (rest.length) { guard(rest.splice(D(rest.length), 1)[0]); if (D(2)) pump(); chk(); }
  if (o.tail !== "nopump") pump(); R.overThr = R.thr + R.pthr; R.thr = R.pthr = 0;
  if (ch2) tr('ch2 END of ops: p', P2.length, 'c', C2.map((c) => c.mode + ':' + val(c)).join(' '), 'q', world.w.in.map((m) => m.t ? m.t + (m.d && m.d.byteLength || (m.d && m.d.sab === null ? ' bye' : '')) : 'raw').join(','), '/', world.w.out.map((m) => m.t ? m.t + (m.d && m.d.byteLength || (m.d && m.d.sab === null ? ' bye' : '')) : 'raw').join(','));
  if (ch2) { while (P2.length > 1) P2.shift().dispose(); while (C2.length > 1) guard(() => C2.shift().dispose()); pump(); }
  for (let i = 1; i <= 12; i++) { put(kp, 1000 + i); pump(); R.last = val(keep); chk(); }
  tr('END', keep.mode, val(keep), 'free', kp.free); R.endThr = R.thr + R.pthr; R.mode = keep.mode + "/" + kp.mode; R.ok = R.last === 1012 && !R.flood && !R.endThr;
  if (kp.mode === "transfer" && keep.mode === "transfer") { R.held = R.last === null || R.last === "detached" ? 0 : 1; if (o.sync) R.w = kp.free; else for (let i = 0; i < kp.count + 4; i++) if (put(kp, 5) === true) R.w++; R.whole = R.w + R.held - kp.count; }
  if (ch2) { for (let i = 1; i <= 4; i++) { l2 = 7000 + i; put2(P2[0]); pump(); } R.two = val(C2[0]) === 7005; R.m2 = C2[0].mode; }
  if (c2 && world.w.alive) { pump(); for (let i = 1; i <= 4; i++) { put(p2, 500 + i); pump(); } R.two = val(c2) === 504; } R.typed = world.typed;
  h.destroy(); return R; }
const rows = [];
for (const dir of ["wm", "mw"]) for (const sync of [false, true]) {
  const b = { dir, sync }; const add = (n, o) => rows.push([dir + (sync ? " sync " : " fifo ") + n, { ...b, ...o }]);
  add("ring", {}); add("ring acts", { acts: 1 }); add("ring acts prods", { acts: 1, prods: 1 }); add("ring acts counts two", { acts: 1, counts: 1, two: 1 }); add("ring acts prods respawn two", { acts: 1, prods: 1, respawn: 1, two: 1 }); add("ring respawn", { respawn: 1 });
  add("shared acts", { acts: 1, shared: 1 }); add("shared prods acts", { acts: 1, prods: 1, shared: 1 }); add("shared prods respawn", { acts: 1, prods: 1, shared: 1, respawn: 1 });
  add("old cons", { acts: 1, prods: 1, old: "cons" }); add("old prod", { acts: 1, prods: 1, old: "prod" }); add("old mix shared", { acts: 1, prods: 1, shared: 1, old: "mix" }); }
// "N" rows: nothing is built or disposed inside a handler, so both engines have the same ends alive at every step: `worse` means something here
for (const dir of ["wm", "mw"]) for (const sync of [false, true]) { const b = { dir, sync }, add = (n, o) => rows.push(["N " + dir + (sync ? " sync " : " fifo ") + n, { ...b, ...o }]);
  add("shared", { shared: 1 }); add("shared prods", { prods: 1, shared: 1 }); add("shared prods respawn", { prods: 1, shared: 1, respawn: 1 }); add("shared prods counts", { prods: 1, shared: 1, counts: 1, two: 1 });
  add("old cons", { prods: 1, old: "cons" }); add("old prod", { prods: 1, old: "prod" }); add("old prod one", { old: "prod" }); add("old mix", { prods: 1, old: "mix" }); add("old mix one", { old: "mix" }); add("old mix respawn", { prods: 1, old: "mix", respawn: 1 }); add("old mix shared", { prods: 1, shared: 1, old: "mix" }); add("old mix shared respawn", { prods: 1, shared: 1, old: "mix", respawn: 1 }); }
for (const dir of ["wm", "mw"]) for (const sync of [false, true]) for (const ch2 of ["auto", "transfer"]) for (const opp of [false, true]) for (const prods of [0, 1]) rows.push([`D ${dir} ${sync ? "sync" : "fifo"} ch2 ${ch2} ${opp ? "opposite" : "same dir"}${prods ? " prods" : ""}`, { dir, sync, ch2, opp, prods }]);
for (const dir of ["wm", "mw"]) for (const opp of [false, true]) for (const lim of ["none", "prod", "cons"]) for (const acts of [0, 1]) rows.push([`L ${dir} ${opp ? "opposite" : "same dir"} overlap ${lim}${acts ? " acts" : ""}`, { dir, sync: false, ch2: "auto", opp, prods: 1, lim, acts }]);
for (const [name, o] of rows) { if (!ROWS.test(name)) { continue; }
  x = [...name].reduce((h, c) => Math.imul(h ^ c.charCodeAt(0), 0x01000193), 0x811c9dc5) | 0 || 1;
  const T = { n: 0, deadA: 0, deadB: 0, worse: 0, better: 0, overThrA: 0, overThrB: 0, newThr: 0, floodA: 0, floodB: 0, freeA: 0, freeB: 0, shortA: 0, shortB: 0, overA: 0, overB: 0, newOver: 0, twoA: 0, twoB: 0, typedA: 0, typedB: 0, capA: 0, capB: 0, multi: 0, dispHeld: 0, act: 0, inact: 0, resp: 0, modes: {} }; const seeds = { worse: [], newThr: [], dead: [], newOver: [], two: [] }; const msgs = {};
  const W = process.env.SEED === undefined ? -1 : +process.env.SEED;
  for (let i = 0; i < N; i++) { const seed = x, s = script(o); if (W >= 0 && i !== W) continue; if (W >= 0) TR = []; const A = run(EA, o, s), ta = TR; if (W >= 0) TR = []; const B = run(EB, o, s); if (W >= 0) { console.log('--- A\n' + ta.join('\n') + '\n' + JSON.stringify(A) + '\n--- B\n' + TR.join('\n') + '\n' + JSON.stringify(B)); TR = null; } T.n++;
    T.deadA += !A.ok; T.deadB += !B.ok; if (A.ok && !B.ok) { T.worse++; if (seeds.worse.length < 4) seeds.worse.push(i); } if (!A.ok && B.ok) T.better++; if (!B.ok && seeds.dead.length < 4) seeds.dead.push(i);
    T.overThrA += A.overThr > 0; T.overThrB += B.overThr > 0; if (!A.overThr && B.overThr) { T.newThr++; msgs[B.msg] = (msgs[B.msg] || 0) + 1; if (seeds.newThr.length < 4) seeds.newThr.push(i); }
    T.floodA += A.flood > 0; T.floodB += B.flood > 0; T.freeA += A.free > 0; T.freeB += B.free > 0; if (A.whole < 0) T.shortA++; if (B.whole < 0) { T.shortB++; (seeds.shortB ||= []).push(i); } if (A.whole > 0) T.overA++; if (B.whole > 0) T.overB++; if (B.whole > 0 && !(A.whole >= B.whole)) { T.newOver++; if (seeds.newOver.length < 4) seeds.newOver.push(i); }
    if (A.two !== false && B.two === false) { T.worse2 = (T.worse2 || 0) + 1; if (B.ok) T.worse2ok = (T.worse2ok || 0) + 1; (seeds.worse2 ||= []).push(i); }
    if (A.two === false) T.twoA++; if (B.two === false) { T.twoB++; if (seeds.two.length < 4) seeds.two.push(i); } T.typedA += A.typed; T.typedB += B.typed; T.capA = Math.max(T.capA, A.cap); T.capB = Math.max(T.capB, B.cap); T.multi += B.multi > 0; T.dispHeld += B.dispHeld; T.act += B.actDone; T.inact += B.inact; T.resp += B.respawn; T.modes[B.mode] = (T.modes[B.mode] || 0) + 1; }
  console.log(name + ": " + JSON.stringify(T)); if (T.shortB && !/old/.test(name)) console.log('    shortB', JSON.stringify(seeds.shortB)); if (T.worse || T.newThr || T.newOver || T.deadB || T.worse2) console.log("    seeds " + JSON.stringify(seeds) + " new throws " + JSON.stringify(msgs)); }
