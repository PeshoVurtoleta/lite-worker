// fuzz2c.mjs <engine> [n]: deterministic FIFO bus, ring only. 1 to 3 consumers of one size alive at once, built and disposed at random, then ONE survivor.
// rows: producer kept / a second producer overlaps too; plain / one consumer's onFrame throws now and then; bare transport apart.
// Oracles (own): the survivor reads the last of 12 frames, no produce() refused, no throw anywhere, WHOLE: writable + held === count at rest, free <= count, messages bounded.
import { pathToFileURL } from "node:url"; import { resolve } from "node:path";
const { bus } = await import("../../../lanes-w7/F/probe/rv/lib.mjs"); const { frameChannel } = await import(pathToFileURL(resolve(process.argv[2])).href);
const N = +(process.argv[3] || 4000); let x = 0x2345671; const rnd = (n) => { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; return (x >>> 0) % n; };
const L = { stride: 1, capacity: 1 }, o = (role, count, onFrame) => ({ role, mode: "transfer", count, onFrame });
const val = (c) => { const v = c.read(); return v === null ? null : v.length ? v[0] : "detached"; };
for (const two of [false, true]) for (const boom of [false, true]) for (const bare of [false, true]) {
  const R = { n: N, dead: 0, stuckDetached: 0, refusedAfter: 0, throwsOverlap: 0, throwsAfter: 0, produceThrows: 0, short: 0, over: 0, freeAbove: 0, flood: 0, seed: null };
  for (let r = 0; r < N; r++) { const seed = x, count = 2 + rnd(3), w = bus(); const face = (f) => bare ? { send: f.send.bind(f), onRaw: f.onRaw.bind(f) } : f; const a = face(w.a), b = face(w.b);
    let t = 0, armed = false; const step = (e) => { try { return e.step(); } catch (err) { if (err.message !== "user") t++; return true; } };
    const pump = () => { let n = 0; while (n < 500 && (w.a.q.length || w.b.q.length)) { if (w.a.q.length) { step(w.a); n++; } if (w.b.q.length) { step(w.b); n++; } } if (n >= 500) R.flood++; };
    const mk = () => frameChannel(b, L, o("consumer", count, boom && rnd(3) === 0 ? () => { if (armed && rnd(3) === 0) throw new Error("user"); } : undefined));
    let C = [mk()], p = frameChannel(a, L, o("producer", count)), p0 = null; if (rnd(2)) pump(); armed = true;
    const put = (q, v) => { try { return q.produce((s) => s.fill(v)); } catch { R.produceThrows++; return "T"; } };
    for (let i = 6 + rnd(50); i > 0; i--) { const k = rnd(12);
      if (k < 3) put(p, 1); else if (k < 5) step(w.a); else if (k < 8) step(w.b); else if (k === 8) { const v = C[rnd(C.length)]; v.read(); }
      else if (k === 9) { if (C.length < 3) C.push(mk()); } else if (k === 10) { if (C.length > 1) C.splice(rnd(C.length), 1)[0].dispose(); }
      else if (two && p0 === null) { p0 = p; p = frameChannel(a, L, o("producer", count)); } else if (p0) put(p0, 2);
      if (p.free > count) R.freeAbove++; }
    if (p0) p0.dispose(); while (C.length > 1) { C.splice(rnd(C.length), 1)[0].dispose(); if (rnd(2)) pump(); }
    const c = C[0]; armed = false; R.throwsOverlap += t; t = 0; pump(); let refused = 0, last = null;
    for (let i = 1; i <= 12; i++) { if (put(p, 100 + i) === false) refused++; pump(); last = val(c); }
    if (t) R.throwsAfter++; if (refused) R.refusedAfter++; if (last === "detached") R.stuckDetached++; if (last !== 112) { R.dead++; if (R.seed === null) R.seed = seed; }
    let wr = 0; for (let i = 0; i < count + 3; i++) if (put(p, 9) === true) wr++; const tot = wr + (val(c) === null || val(c) === "detached" ? 0 : 1); if (tot < count) R.short++; if (tot > count) R.over++; }
  console.log((two ? "two producers" : "one producer ") + (boom ? ", onFrame throws" : ", plain         ") + (bare ? ", bare: " : ", typed: ") + JSON.stringify(R)); }
