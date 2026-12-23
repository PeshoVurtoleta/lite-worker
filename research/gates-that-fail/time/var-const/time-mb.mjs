// one process = one sample: median ns per record for push (fill phase) and drain, SAB lane.
import { mailbox } from "./Worker.js";
const CAP = 4096, W = 4, WARM = 400, N = Number(process.env.N || 3000);
function pair() { const mk = () => ({ t: new Map(), o: null, on(k, f) { let s = this.t.get(k); if (!s) this.t.set(k, s = new Set()); s.add(f); return () => s.delete(f); }, post(k, d) { const s = this.o.t.get(k); if (s) s.forEach((f) => f(d)); } }); const a = mk(), b = mk(); a.o = b; b.o = a; return [a, b]; }
const st = new Int32Array(2);
function onRecord(v, o) { st[0] = (st[0] + v[o]) | 0; st[1]++; }
const [p, c] = pair(), L = { capacity: CAP, words: W, type: "i32" };
const prod = mailbox(p, L, { role: "producer", mode: "shared" }), cons = mailbox(c, L, { role: "consumer", mode: "shared", onRecord });
const rec = new Int32Array([1, 2, 3, 4]);
function fill() { var bad = 0; for (var i = 0; i < CAP; i++) { rec[0] = i; bad |= prod.push(rec, 0); } return bad; }
const A = new Float64Array(N), B = new Float64Array(N);
for (let r = 0; r < WARM + N; r++) {
  const t0 = performance.now(); const bad = fill(); const t1 = performance.now(); const n = cons.drain(); const t2 = performance.now();
  if (bad !== 0 || n !== CAP) throw new Error("bad round " + bad + " " + n);
  if (r >= WARM) { A[r - WARM] = t1 - t0; B[r - WARM] = t2 - t1; }
}
if (st[1] !== (((WARM + N) * CAP) | 0)) throw new Error("count");
A.sort(); B.sort();
console.log(JSON.stringify({ push: A[N >> 1] * 1e6 / CAP, drain: B[N >> 1] * 1e6 / CAP }));
