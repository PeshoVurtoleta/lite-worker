// inv.mjs <build> <seeds> [only]: two lanes in opposite directions on one transport, hooks at every post (before / after the send, both sides), in the
// copy and in onRecord, nested up to 5. In contract: a post throws only before its send; a delivery swallows a listener's throw.
// LT=n: up to n rec posts per seed send and then throw (out of contract); reports the most lost per number of such throws.
import { readFileSync, writeFileSync, mkdtempSync } from "node:fs"; import { tmpdir } from "node:os"; import { join } from "node:path"; import { pathToFileURL } from "node:url";
const [file, seeds, only] = [process.argv[2], +process.argv[3], +process.argv[4] || 0], LT = +process.env.LT || 0;
let src = readFileSync(file, "utf8"); const an = 'role: "producer", id: id,\n'; if (src.split(an).length !== 2) throw new Error("anchor");
const hasFly = src.includes("var fly = 0");
src = src.replace(an, an + "      __s: function () { return { gate: gate, credit: credit, fbn: fbn, last: last, open: open, fly: " + (hasFly ? "fly, att: att" : "0, att: false") + ", word: i32 === null ? null : i32[33] }; },\n");
const d0 = mkdtempSync(join(tmpdir(), "rv2-")), f0 = join(d0, "w.mjs"); writeFileSync(f0, src);
const { mailbox } = await import(pathToFileURL(f0).href);
const rng = (s) => { s = Math.imul(s, 0x9E3779B1) >>> 0 || 1; return (n) => { s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0; return s % n; }; };
const T = "RVT"; let bad = 0; const why = {}, ex = {}, cov = { push: 0, full: 0, thr: 0, nestRec: 0, attIn: 0, copy: 0, disp: 0, attached: 0, maxDepth: 0, lt: 0 }, maxLost = {};
for (let seed = only || 1; seed <= (only || seeds); seed++) {
  const O = rng(seed), U = rng(seed + 1e7), cap = [1, 2, 4][O(3)], w = 1 + O(2), type = O(2) ? "f64" : "i32", mode = ["auto", "shared", "transfer"][O(3)], cmode = O(5) ? mode : "transfer", sync = O(4) === 0, DISP = O(4) === 0, pT = O(3) === 0 ? 5 : 12;
  let ops = 0, depth = 0, quiet = true, lt = 0, recDepth = 0; const probs = [];
  const mk = () => { const X = { T: new Map(), q: [], on(k, f) { let s = X.T.get(k); if (!s) X.T.set(k, s = new Set()); s.add(f); return () => s.delete(f); } }; return X; };
  const A = mk(), B = mk();
  const to = (X, n) => { while (X.q.length && n-- > 0) { const [k, d] = X.q.shift(), s = X.T.get(k); if (s) for (const f of [...s]) { try { f(d); } catch (e) { if (e !== T) throw e; } } } };
  const L = [0, 1].map((id) => ({ id, P: null, C: null, left: [], got: [], v: 0, end: false, recs: 0, acc: new Set() }));
  const post = (me, peer) => (k, d) => {
    const rec = k === "lw:mb:rec";
    if (!quiet && ops < 120) { hook(2); if (U(pT) === 0) { cov.thr++; throw T; } }
    if (rec) { const x = L[d.id]; x.left.push(d.v[0]); x.recs++; }
    peer.q.push([k, { ...d }]);
    if (rec) { recDepth++; cov.nestRec += recDepth > 1 ? 1 : 0; }
    try {
      if (sync) to(peer, 99);
      if (!quiet && ops < 120) hook(2);
      if (rec && lt < LT && !quiet && U(6) === 0) { lt++; cov.lt++; throw T; }
    } finally { if (rec) recDepth--; }
  };
  A.post = post(A, B); B.post = post(B, A);
  const PT = [A, B], CT = [B, A];
  const push = (x, plain) => {
    if (x.P === null) return;
    const v = ++x.v, at = x.P.attached; let src = w === 1 ? [v] : [v, v], r;
    if (!at && !quiet && !plain && U(4) === 0 && ops < 120) { let once = true; cov.copy++; src = { get 0() { if (once) { once = false; hook(3); } return v; }, 1: v }; }
    try { r = x.P.push(src, 0); } catch (e) { if (e !== T) throw e; r = "T"; }
    cov.push++; if (r === 1) cov.full++; if (r === 0) x.acc.add(v);
    if (r === 0 && at) x.left.push(v);
    if (r === 0 && !at && !x.left.includes(v)) probs.push("ok but never sent " + v);
    if (r === 1 && x.left.includes(v)) probs.push("FULL but sent " + v);
    if (!LT) check(x); return r;
  };
  const check = (x) => { const s = x.P.__s(); if (s.gate > 0) return; if (s.open && s.credit !== cap - ((s.fbn - s.last) | 0)) probs.push("credit " + JSON.stringify(s)); if (s.credit < 0) probs.push("neg credit"); if (s.gate === 0 && s.word !== s.fbn) probs.push("FBN word " + s.word + " != " + s.fbn); };
  const drain = (x) => { if (x.C) try { x.C.drain(); } catch (e) { if (e !== T) throw e; } };
  const hook = (n) => { if (depth > 5) return; depth++; cov.maxDepth = Math.max(cov.maxDepth, depth); try { for (let i = U(n + 1); i > 0; i--) op(); } finally { depth--; } };
  const op = () => { ops++; const u = U(20), x = L[U(4) === 0 ? 1 : 0];
    if (u < 5) to(A, 1 + U(3)); else if (u < 9) to(B, 1 + U(3)); else if (u < 15) { push(x); } else if (u < 18) drain(x);
    else if (DISP && x.P && U(3) === 0 && !x.end) { cov.disp++; x.end = true; x.P.dispose(); } };
  let exc = "";
  try {
    const M = (x) => { x.C = mailbox(CT[x.id], { capacity: cap, words: w, type }, { role: "consumer", mode: x.id ? mode : cmode, id: x.id, onRecord: (b, o) => { x.got.push(b[o]); if (!quiet && U(6) === 0 && ops < 120) hook(1); } }); };
    const N = (x) => { x.P = mailbox(PT[x.id], { capacity: cap, words: w, type }, { role: "producer", mode, id: x.id }); };
    for (const x of L) { if (O(2)) { M(x); N(x); } else { N(x); M(x); } }
    quiet = false;
    for (let i = 0; i < 24; i++) { op(); for (const x of L) { const s = x.P.__s(); if (s.fly !== 0) probs.push("fly " + s.fly + " at top"); if (s.att && s.gate < 0) probs.push("att at top"); if (s.gate === 0) cov.attached++; if (!LT) check(x); } }
    quiet = true;
    for (let i = 0; i < 12; i++) { to(A, 99); to(B, 99); for (const x of L) drain(x); }
    for (const x of L) { if (x.end || x.P.__s().gate === 5) continue; let s = ""; for (let i = 0; i < 3 * cap; i++) { s += push(x, true); to(A, 99); to(B, 99); drain(x); to(A, 99); to(B, 99); } if (!/^0+$/.test(s)) probs.push("end " + s); }
    for (let i = 0; i < 6; i++) { to(A, 99); to(B, 99); for (const x of L) drain(x); }
    for (const x of L) { const lost = x.left.filter((v) => !x.got.includes(v) && (!LT || x.acc.has(v))); if (lost.length) probs.push("lost " + lost.length); else if (x.left.join() !== x.got.join()) probs.push("order");
      if (LT) { const n = lost.length, k = lt + " " + cap + " " + (x.P.__s().gate); if (n > (maxLost[k]?.[0] ?? 0)) maxLost[k] = [n, seed]; } }
  } catch (e) { exc = String(e && e.stack || e).split("\n").slice(0, 2).join(" "); probs.push("EXC " + exc); }
  if (only) { console.log(JSON.stringify({ cap, w, type, mode, cmode, sync, probs, L: L.map((x) => ({ left: x.left, got: x.got })) })); }
  if (probs.length) { bad++; const k = probs[0].replace(/[-\d]+/g, "#").slice(0, 70); why[k] = (why[k] || 0) + 1; ex[k] ??= seed; }
}
console.log(file.split("/").pop(), "seeds", seeds, "bad", bad, JSON.stringify(cov), "\n   ", JSON.stringify(why), JSON.stringify(ex));
if (LT) { const m = {}; for (const k in maxLost) { const [l, c, g] = k.split(" "); const kk = "cap " + c + " gate " + g; (m[kk] ||= []).push(l + " throws: " + maxLost[k][0] + " (seed " + maxLost[k][1] + ")"); } for (const k in m) console.log("    LT", k, "|", m[k].join("; ")); }
