// p2.mjs <engine> <det|sweep> : a throw on entry of poke() / serve() in the offer handler (det: Promise.prototype.then throws once; sweep: the real stack limit, nothing patched).
import { mailbox, bus, LAY, send, imm, turns, loose, table, nearLimit, site, CAP } from "./lib.mjs";
const T = Promise.prototype.then; const thenOnce = (fn) => { let left = 1, err = null; Promise.prototype.then = function (...a) { if (left-- > 0) throw new RangeError("then has no stack"); return T.apply(this, a); }; try { fn(); } catch (e) { err = e; } finally { Promise.prototype.then = T; } return err; };
// order: P = producer first (hello heard, one copy of the offer), C = consumer first (hello lost), 2 = both at once (two copies), G = second producer, the first one's records all delivered
async function lane(slab, order, w, onRec) { const errs = [], b = bus("queued", errs), L = LAY(slab); let c, p; const P = () => mailbox(b.a, L, { role: "producer" }), C = async () => { c = mailbox(b.b, L, { role: "consumer", onRecord: onRec }); if (w) { c.watch(); await imm(); } };
  if (order === "P" || order === "G") { p = P(); b.pump(); await C(); if (order === "G") { b.pump(); p.dispose(); b.pump(); p = P(); } else b.a.step(); } else if (order === "C") { await C(); b.pump(); p = P(); } else { await C(); p = P(); }
  const i = b.b.q.findIndex((x) => x[0] === "lw:mb:sab"), offer = b.b.q.splice(i, 1)[0], h = [...b.b.m.get(offer[0])][0]; return { errs, b, c, p, run: () => h(offer[1]) }; }
async function after(l, slab, w, got, S, mode, first) { const { b, c, p, errs } = l; let k = 0; const codes = []; loose.length = 0;
  const drain = () => { try { c.drain(); } catch (e) { errs.push("drain"); } b.pump(); }; b.pump(); const by0 = b.b.log.filter((x) => x[0] === "lw:mb:bye").length;
  if (mode === "dispose") { for (let i = 0; i < first; i++) if (send(p, slab, k + 1) === 0) k++; b.pump(); c.dispose(); await imm(); b.pump(); for (let i = 0; i < 12; i++) { codes.push(send(p, slab, ++k)); b.pump(); } const by = b.b.log.filter((x) => x[0] === "lw:mb:bye").length - by0, z = codes.filter((x) => x === 0).length; p.dispose(); return `${by === 0 && z > 0 ? "NO BYE, RECORDS LOST" : by === 0 ? "no bye" : "ok"} | byes ${by} | accepted ${z} after the dispose() | last code ${codes[11]}`; }
  const each = async (n) => { if (w) await turns(() => { b.pump(); return got.length >= n; }, 15); else drain(); };
  for (let i = 0; i < first; i++) { codes.push(send(p, slab, k + 1)); if (codes.at(-1) === 0) k++; b.pump(); } await each(k);
  for (let i = 0; i < 12; i++) { const r = send(p, slab, k + 1); codes.push(r); if (r === 0) k++; b.pump(); await each(k); }
  const ds = b.b.log.filter((x) => x[0] === "lw:mb:ack").map((x) => x[1].delivered), down = ds.some((x, i) => i && x < ds[i - 1]), nak = b.b.log.filter((x) => x[0] === "lw:mb:nak").map((x) => x[1].why), pend = c.pending, st = `C ${c.attached} P ${p.attached}`, d0 = got.length, nul = S.nulls;
  let resc = ""; if (d0 < k || codes.at(-1) === 1) { for (let i = 0; i < 3; i++) { drain(); if (w) await imm(); b.pump(); } resc = ` | after 3 drain() by hand: arrived ${got.length}/${k}, next push ${send(p, slab, k + 1)}`; b.pump(); if (w) await turns(() => got.length > k, 15); else drain(); resc += got.length > k ? " arrives" : " does not arrive"; }
  p.dispose(); c.dispose();
  return `${nul ? "NULL VIEW" : codes.at(-1) === 1 ? "HANG" : d0 === k ? "ok" : "BROKEN"} | last code ${codes.at(-1)} | undelivered ${k - d0 > 0} consumer pending ${pend === 0 ? 0 : pend === null ? null : ">0"} | ack count goes down ${down} | attached ${st}${nak.length ? " | nak why " + [...new Set(nak)] : ""}${process.argv[3] === "det" ? ` | accepted ${k} arrived ${d0} acks ${ds.join(",")}` : ""}${process.argv[3] === "det" ? resc : resc.replace(/arrived \d+\/\d+/, got.length >= k ? "all arrived" : "still missing")}`; }
const rec = (got, S) => (v, o, n, m, mo) => { if (v === null) S.nulls++; got.push(1); };
if (process.argv[3] === "det") {
  const rows = [], ctl = [];
  for (const slab of [true, false]) for (const order of ["P", "C", "2", "G"]) for (const then of ["push", "push, unwatch first", "dispose"]) for (const first of then === "dispose" ? [0, 2] : [0, 1, 2, 4]) for (const fault of [false, true]) {
    const got = [], S = { nulls: 0 }, l = await lane(slab, order, true, rec(got, S)); let e = null; if (fault) e = thenOnce(l.run); else l.run(); if (fault && e === null) throw new Error("no fault");
    let w = true; if (then.endsWith("first")) { l.c.unwatch(); await imm(); w = false; } const r = await after(l, slab, w, got, S, then === "dispose" ? "dispose" : "push", first);
    (fault ? rows : ctl).push([(then === "dispose" ? "dispose(): " : w ? "watched: " : "manual: ") + r, `${slab ? "slab" : "fixed"} ${order} ${first} first`]); }
  table("p2 det control", ctl); table("p2 det: Promise.prototype.then throws once in the offer handler", rows); process.exit(0);
}
const w = process.argv[4] === "watched";
// argv[5] = wrap: Promise.prototype.then is a plain JS function that only calls the real one, as a tracing library installs it. It never throws by itself.
if (process.argv[5] === "wrap") Promise.prototype.then = function (a, b) { return Reflect.apply(T, this, [a, b]); };
// Compile every path at a normal depth first: a lazy compile near the limit overflows by itself and hides the engine's own sites.
for (let i = 0; i < 300; i++) for (const o of ["P", "C", "2", "G"]) { const l = await lane(true, o, w, () => {}); nearLimit(300, i & 7, l.run); l.b.pump(); if (i & 1) l.c.drain(); l.c.dispose(); l.p.dispose(); }
for (const mode of ["push", "dispose"]) for (const first of [0, 1]) for (const order of ["P", "C", "2", "G"]) { const rows = []; let n = 0;
  for (let pad = 0; pad < 8; pad++) for (let d = 0; d < 400; d++) { const got = [], S = { nulls: 0 }, l = await lane(true, order, w, rec(got, S)); let e = nearLimit(d, pad, l.run); n++; const t = e === null ? "no throw" : e === "not run" ? e : site(e); rows.push([await after(l, true, w, got, S, mode, first), t]); if (d > 60 && e === null) break; }
  const by = new Map(); for (const [o, t] of rows) { const k = t + "  =>  " + o; by.set(k, (by.get(k) || 0) + 1); }
  console.log(`== p2 sweep ${w ? "watched" : "manual"}, ${mode}, ${first} first, order ${order}: ${n} tries, ${rows.filter((r) => r[1] !== "no throw").length} threw, bad ${rows.filter((r) => !/^(ok|no bye)/.test(r[0])).length}`);
  for (const [k, c] of [...by].sort((x, y) => y[1] - x[1])) console.log("  " + String(c).padStart(4) + "  " + k); }
// The same limit in the lw:mb:rec handler of a watched fallback lane (poke() is there too): record 1 comes in deep, then 8 more.
{ const by = new Map(); let n = 0; for (let i = 0; i < 300; i++) { const b = bus("queued", []), L = LAY(true), p = mailbox(b.a, L, { role: "producer", mode: "transfer" }); b.pump(); const c = mailbox(b.b, L, { role: "consumer", onRecord() {} }); if (w) { c.watch(); await imm(); } b.pump(); send(p, true, 1); const x = b.b.q.shift(); nearLimit(300, i & 7, () => [...b.b.m.get(x[0])][0](x[1])); c.dispose(); p.dispose(); }
  for (let pad = 0; pad < 8; pad++) for (let d = 0; d < 400; d++) { const got = [], errs = [], b = bus("queued", errs), L = LAY(true), p = mailbox(b.a, L, { role: "producer", mode: "transfer" }); b.pump(); const c = mailbox(b.b, L, { role: "consumer", onRecord() { got.push(1); } }); if (w) { c.watch(); await imm(); } b.pump(); if (w) await imm(); c.drain(); b.pump();
  send(p, true, 1); const x = b.b.q.shift(), h = [...b.b.m.get(x[0])][0], e = nearLimit(d, pad, () => h(x[1])); n++; let k = 1; for (let i = 0; i < 8; i++) { const r = send(p, true, k + 1); if (r === 0) k++; b.pump(); if (w) await turns(() => { b.pump(); return got.length >= k; }, 12); else { c.drain(); b.pump(); } } const last = send(p, true, k + 1);
  const key = `${w ? "watched" : "manual"} ${e === null ? "no throw" : e === "not run" ? e : site(e)}  =>  accepted-arrived ${k - got.length}, last code ${last}, pending ${c.pending}`; by.set(key, (by.get(key) || 0) + 1); p.dispose(); c.dispose(); if (d > 60 && e === null) break; }
  console.log(`== p2 sweep, record handler: ${n} tries`); for (const [k, c] of [...by].sort((x, y) => y[1] - x[1])) console.log("  " + String(c).padStart(4) + "  " + k); }
process.exit(0);
