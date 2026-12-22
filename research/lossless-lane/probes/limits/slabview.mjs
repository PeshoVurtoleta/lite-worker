// slabview.mjs <engine>: the note "Not a finding yet" of DRAFTS.md. A slab lane whose slabView() throws at the attach (serve()): pv set, sv null.
// The fault: one `new Int32Array(sab, slabAt, n)` of the consumer throws a RangeError. FIFO bus; an error in a handler is kept, as a Worker's uncaught error.
import { pathToFileURL } from "node:url"; import { resolve } from "node:path"; import { readFileSync } from "node:fs"; import { createHash } from "node:crypto";
const f = resolve(process.argv[2]), { mailbox } = await import(pathToFileURL(f).href); console.log("engine", createHash("sha256").update(readFileSync(f)).digest("hex").slice(0, 8));
const bus = (errs) => { const mk = () => ({ m: new Map(), q: [], log: [], on(t, fn) { let s = this.m.get(t); if (!s) this.m.set(t, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(t, d) { this.log.push([t, d]); this.o.q.push([t, structuredClone(d)]); }, step() { const x = this.q.shift(); if (!x) return false; for (const fn of [...(this.m.get(x[0]) || [])]) try { fn(x[1]); } catch (e) { errs.push(x[0] + ": " + e.message); } return true; } });
  const a = mk(), b = mk(); a.o = b; b.o = a; return { a, b, pump() { while (a.step() | b.step()); } }; };
const real = Int32Array, CAP = 4, W = 1, SW = 4, slabAt = 384 + ((CAP * (W + 1) * 4 + 127) & ~127) + 128;
const L = { capacity: CAP, words: W, slotWords: SW };
function run(kind, fault) {
  const errs = [], w = bus(errs), got = []; let nulls = 0, thrown = 0;
  const cons = mailbox(w.b, L, { role: "consumer", onRecord(v, o, n, m, mo) { if (v === null) nulls++;
    if (kind === "reads view") got.push([m[mo], ...v.subarray(o, o + n)]); else got.push([m[mo], v === null ? "view null, len " + n : "view ok, len " + n]); } });
  const prod = mailbox(w.a, L, { role: "producer" });
  let hit = 0; globalThis.Int32Array = new Proxy(real, { construct(T, a) { if (fault && a[1] === slabAt && hit++ === 0) throw new RangeError("no memory for the slab view"); return Reflect.construct(T, a); } });
  try { w.pump(); } finally { globalThis.Int32Array = real; }
  const out = [`after the attach: consumer attached ${cons.attached} mode ${cons.mode} | producer attached ${prod.attached} | faults ${hit} | errors ${JSON.stringify(errs)}`];
  const codes = [], drains = []; let k = 0;
  for (let i = 0; i < 12; i++) { const c = prod.pushSlab([10 * ++k, 10 * k + 1], 0, 2, [k], 0); codes.push(c); if (c !== 0) k--; w.pump(); try { drains.push(cons.drain()); } catch (e) { thrown++; drains.push("T"); if (thrown === 1) out.push("first throw of drain(): " + e.message); } w.pump(); }
  const ack = w.b.log.filter((x) => x[0] === "lw:mb:ack").map((x) => x[1].attached);
  out.push(`12 pushes: codes ${codes} | drains ${drains} | onRecord got a null view ${nulls} times | drain() threw ${thrown} times | acks attached ${[...new Set(ack)]}`, `records ${JSON.stringify(got)}`, `end: consumer attached ${cons.attached} mode ${cons.mode} pending ${cons.pending} | producer attached ${prod.attached} pending ${prod.pending}`);
  console.log("--", kind, fault ? "| slabView() throws once" : "| control, no fault"); for (const l of out) console.log("  ", l);
}
for (const kind of ["reads view", "reads only the fixed words"]) { run(kind, false); run(kind, true); }
// Can it come without a patched constructor? The offer handled near the stack limit (a transport that delivers inside deep code), every depth of 0 .. 400 above the limit, 8 frame sizes.
const tally = {};
const deep = (n, fn) => { if (n === 0) return fn(); return deep(n - 1, fn); }; let max = 0; const probe = (n) => { max = n; probe(n + 1); }; try { probe(0); } catch { /* the limit */ }
for (let warm = 0; warm < 200; warm++) deep(100, () => 0);
for (let pad = 0; pad < 8; pad++) for (let d = 0; d < 3000; d++) {
  const errs = [], w = bus(errs); let nul = 0; const c = mailbox(w.b, L, { role: "consumer", wake: "manual", onRecord(v) { if (v === null) nul++; } }), p = mailbox(w.a, L, { role: "producer" });
  const x = w.b.q.shift(); const h = [...w.b.m.get(x[0])][0]; let left = d; let res = "ok";
  const P = new Array(pad).fill(0); const down = (...r) => { try { down(...r); } catch (e) { if (left-- > 0) throw e; } };
  const at = (...r) => { let ok = false; try { at(...r); ok = true; } catch (e) { if (!(e instanceof RangeError)) throw e; } if (!ok && left >= 0 && left-- === 0) { try { h(x[1]); } catch { res = "handler threw"; } } else if (!ok) throw new RangeError("up"); };
  try { at(...P); } catch { res = "not run"; }
  if (res === "handler threw") { w.pump(); p.pushSlab([1], 0, 1, [1], 0); w.pump(); c.drain(); w.pump(); p.pushSlab([2], 0, 1, [2], 0); w.pump(); try { c.drain(); } catch { /**/ } res += c.attached ? nul ? ", attached, null view" : ", attached, view ok" : ", not attached"; }
  tally[res] = (tally[res] || 0) + 1; if (d > 60 && res === "ok") break; }
console.log("near the stack limit, no patch:", JSON.stringify(tally)); process.exit(0);
