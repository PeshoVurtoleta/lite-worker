// test/mailbox-slab.test.js -- unit tests for the slab lane of mailbox() (B5a), one thread, no timing.
// Written from the B5a plan ASSERTIONS A2, A3, A5, A6, A7 (B5/plan.md), not from the engine text.
// Every expected value is the plan's own (the table cells, codes and counts it names); the few values the plan leaves
// to its evidence are marked "RESULT" (port3e/ra/RESULT.md sections 2 and 3). Each control is a mutant of the live
// Worker.js text, spliced exactly once (a missing or double anchor throws "source drifted") and asserted to fail its
// gate with the value the plan gives for it, so a gate that cannot fail is caught here.
// A1, A4, A8, A9 are in test/mailbox-slab-copy.test.js.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { splice, importText } from "./torture/parity-trace.mjs";

const NS = await import("../Worker.js");
const REF = NS.mailbox;
const T = { timeout: 60000 };
const SRC = readFileSync(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "Worker.js"), "utf8");

// ---- mutants: name -> list of [anchor, replacement]; each anchor must occur exactly once in Worker.js ----
const CNT_FIELD = "w: uw, s: slotW, r: r });", LEN_SAB = "        if ((len >>> 0) !== len || len > slotW) return 3;\n        var at",
  LEN_SLOW = "      if (slab && ((len >>> 0) !== len || len > slotW)) return 3;\n";
const MUT = {
  // A2
  headFirst: [["      onRecord(sl, q * slotW, ln, v, r);", "      Atomics.store(hv, 0, (pos + 1) | 0); onRecord(sl, q * slotW, ln, v, r);"]],
  sealFrees: [["      hc[65] = 1;\n", "      hc[65] = 1; Atomics.store(i32, 0, hc[32]);\n"]],
  noLenCheck: [["if (ln !== x || ln > slotW) { kill(); break; }", ""]],
  // A2 (fallback record too long), layout values
  noMaxLen: [["v.length < uw || v.length > uw + slotW", "v.length < uw"]],
  slotZero: [["(slotW | 0) !== slotW || slotW < 1)", "(slotW | 0) !== slotW || slotW < 0)"]],
  slotFrac: [["(slotW | 0) !== slotW || slotW < 1)", "slotW < 1)"]],
  wordsFrac: [["(uw | 0) !== uw || uw < 0)", "uw < 0)"]],
  // A3
  rangeOnly: [[LEN_SAB, "        if (len < 0 || len > slotW) return 3;\n        var at"], [LEN_SLOW, "      if (slab && (len < 0 || len > slotW)) return 3;\n"]],
  // A5
  round70: [["slotB = slotW * elt,", "slotB = (slotW * elt + 7) & ~7,"]],
  rejectedBye: [['offBye = onOff("lw:mb:bye", function (m) {\n        if (gate > 0 ||', 'offBye = onOff("lw:mb:bye", function (m) {\n        if (gate === 4 ||']],
  // A6
  sameField: [[CNT_FIELD, "w: uw, s: slotW, v: r });"], ["var v = slab ? m.r : m.v;", "var v = m.v;"]],
  noShape: [["m.w !== uw || m.s !== slotW || v.length < uw", "v.length < uw"]],
  fieldAndShape: [[CNT_FIELD, "w: uw, s: slotW, v: r });"], ["var v = slab ? m.r : m.v;", "var v = m.v;"], ["m.w !== uw || m.s !== slotW || v.length < uw", "v.length < uw"]],
  noByeKill: [['else if (!sealed) transport.post("lw:mb:bye", { id: id, gen: cg });', ""]],
  // A7
  noState: [["      if (Atomics.load(i32, 65) !== 0) return null;\n      var d = (i32[32]", "      var d = (i32[32]"]],
  noGate: [["return sw === 1 || Atomics.load(hv, 33) === fbTail ? f + d : f;", "return f + d;"]],
};
const cache = new Map();
async function mutant(name) {
  if (name === "ref") return REF;
  if (!cache.has(name)) {
    const edits = MUT[name];
    assert.ok(edits, "unknown mutant " + name);
    const text = edits.reduce((t, e) => splice(t, e[0], e[1]), SRC);
    assert.notEqual(text, SRC, name + " changes nothing");
    cache.set(name, (await importText(text)).mailbox);
  }
  return cache.get(name);
}
test("controls: every mutant splice matches Worker.js exactly once and edits it", T, async () => {
  for (const name of Object.keys(MUT)) assert.equal(typeof (await mutant(name)), "function", name);
  assert.throws(() => splice(SRC, "no such anchor in Worker.js", "x"), /source drifted/);
});

// ---- the wire: two ends, a recorder, and a delivery mode ----
// "sync": a message is delivered inside post(). "manual": queued until pump(). The sab message is recorded.
const end = () => { const M = new Map(); return { on(t, f) { let s = M.get(t); if (!s) M.set(t, s = new Set()); s.add(f); return () => s.delete(f); }, emit(t, d) { for (const f of [...(M.get(t) || [])]) f(d); } }; };
function wire(kind) {
  const a = end(), b = end(), w = { a, b, sabs: [], posts: [] };
  a.q = []; b.q = [];
  const go = (me, peer, n) => {
    me.post = (t, d) => {
      w.posts.push([n, t, { ...d }]);
      if (d && d.sab && !w.sabs.includes(d.sab)) w.sabs.push(d.sab);
      if (kind === "sync") peer.emit(t, d); else peer.q.push([t, { ...d }]);
    };
    me.pump = (k = Infinity) => { let i = 0; while (me.q.length && i < k) { const m = me.q.shift(); me.emit(m[0], m[1]); i++; } return i; };
  };
  go(a, b, "P"); go(b, a, "C");
  w.pump = () => { while (a.q.length || b.q.length) { a.pump(); b.pump(); } };
  return w;
}
const hdr = (s) => new Int32Array(s, 0, 96);
const seal = (w) => w.b.__lwMb.consumer.forEach((f) => f && f());
const tick = () => new Promise((r) => setImmediate(r));
const byes = (w) => w.posts.filter((x) => x[1] === "lw:mb:bye").length;
const naks = (w) => w.posts.filter((x) => x[1] === "lw:mb:nak").map((x) => x[2].why);
const TY = (t) => (t === "f64" ? Float64Array : Int32Array);

// ======================= A2 scripted controls, one thread =======================
test("A2 row 1: CAP 1, pushSlab inside onRecord gives 1 and the view is unchanged; headFirst gives 0 and overwrites", T, async () => {
  const run = (mb) => {
    const w = wire("sync"), L = { capacity: 1, slotWords: 2 }, o = [];
    const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord: (v, f) => { const b = v[f]; o.push(w_p.pushSlab([9, 9], 0, 2, null, 0), b === v[f] ? "same" : "overwritten"); } });
    const w_p = mb(w.a, L, { role: "producer", mode: "shared" });
    assert.equal(w_p.pushSlab([1, 2], 0, 2, null, 0), 0);
    c.drain();
    return o.slice(0, 2);
  };
  assert.deepEqual(run(REF), [1, "same"]);
  assert.deepEqual(run(await mutant("headFirst")), [0, "overwritten"]);
});

test("A2 row 2: CAP 4 full, seal, 4 more pushes give 4,4,4,4 and the drain is exact; sealFrees gives 0,0,0,0 and 4 wrong", T, async () => {
  const run = (mb) => {
    const w = wire("sync"); let wrong = 0, i = 0;
    const L = { capacity: 4, slotWords: 2 };
    const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord: (v, f) => { i++; if (v[f] !== i) wrong++; } });
    const p = mb(w.a, L, { role: "producer", mode: "shared" });
    for (let j = 1; j <= 4; j++) assert.equal(p.pushSlab([j, j], 0, 2, null, 0), 0);
    seal(w);
    const codes = [5, 6, 7, 8].map((j) => p.pushSlab([j, j], 0, 2, null, 0));
    return { codes, drain: c.drain(), wrong };
  };
  assert.deepEqual(run(REF), { codes: [4, 4, 4, 4], drain: 4, wrong: 0 });
  assert.deepEqual(run(await mutant("sealFrees")), { codes: [0, 0, 0, 0], drain: 4, wrong: 4 });
});

// Record 2 (index 1) of a CAP 4, words 1, slotWords 2 lane: its length word is element q * (words + 1) + words = 3 of the
// ring, which starts at byte 384 (the layout header). Written from outside, as a corrupt or hostile peer would.
const BADLEN = [["i32", 3], ["i32", -1], ["f64", 3], ["f64", -1], ["f64", 0.5], ["f64", NaN], ["f64", Infinity], ["f64", 2 ** 32]];
function a2len(mb, type, x) {
  const w = wire("sync"); let cb = 0;
  const L = { capacity: 4, words: 1, slotWords: 2, type };
  const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { cb++; } });
  const p = mb(w.a, L, { role: "producer", mode: "shared" });
  for (let j = 0; j < 2; j++) assert.equal(p.pushSlab([j, j], 0, 2, [j], 0), 0);
  new (TY(type))(w.sabs[0], 384, 8)[1 * 2 + 1] = x;
  const h = hdr(w.sabs[0]), d = c.drain();
  return { drain: d, cb, attached: c.attached, STATE: h[65], HEAD: h[0] };
}
test("A2 row 3: a record length of slotWords+1 or -1 (f64 also 0.5, NaN) is drained once, kills the lane, HEAD stays on it; noLenCheck delivers both", T, async () => {
  for (const [type, x] of BADLEN) {
    assert.deepEqual(a2len(REF, type, x), { drain: 1, cb: 1, attached: false, STATE: 1, HEAD: 1 }, type + " " + x);
  }
  const m = await mutant("noLenCheck");
  for (const [type, x] of BADLEN) {
    const r = a2len(m, type, x);
    assert.equal(r.cb, 2, "noLenCheck " + type + " " + x + ": 2 callbacks");
    assert.equal(r.drain, 2);
  }
});

// A fallback slab record whose array is longer than words + slotWords (here 1 + 2 = 3) or shorter than words (1) kills the lane.
test("A2 fallback: a rec whose array is shorter than words or longer than words + slotWords is refused (0 callbacks, lane dead); noMaxLen delivers the long one", T, async () => {
  const run = (mb, len) => {
    const w = wire("sync"); let cb = 0;
    const c = mb(w.b, { capacity: 4, words: 1, slotWords: 2 }, { role: "consumer", mode: "transfer", onRecord() { cb++; } });
    w.b.emit("lw:mb:rec", { id: 0, gen: 1, w: 1, s: 2, r: new Int32Array(len) });
    return [c.drain(), cb, c.pending];
  };
  assert.deepEqual(run(REF, 0), [0, 0, null]);
  assert.deepEqual(run(REF, 4), [0, 0, null]);
  assert.equal(run(await mutant("noMaxLen"), 4)[1], 1);
});

// ======================= A3 bad length =======================
const BAD = [null, undefined, -1, 1.5, NaN, "1", 3, 2 ** 32]; // slotWords is 2, so 3 is slotWords + 1
function a3(mb, state) {
  // SAB path ("shared", attached) or fallback path ("transfer", window open); "closed" = no consumer yet.
  const w = wire("manual"), L = { capacity: 4, slotWords: 2 };
  const mode = state === "sab" ? "shared" : "transfer";
  const p = mb(w.a, L, { role: "producer", mode });
  let c = null;
  if (state !== "closed") { c = mb(w.b, L, { role: "consumer", mode, onRecord() {} }); w.pump(); }
  const tail = () => (w.sabs.length ? hdr(w.sabs[0])[32] : 0);
  const n0 = w.posts.length, t0 = tail();
  const src = [1, 2, 3];
  const codes = BAD.map((l) => p.pushSlab(src, 0, l, null, 0));
  const out = { codes, posts: w.posts.length - n0, tail: tail() - t0 };
  if (state === "closed") return out;
  // credit / room unchanged: all four good pushes are still accepted, the fifth is FULL.
  out.good = [0, 1, 2, 3, 4].map(() => p.pushSlab(src, 0, 2, null, 0));
  out.fullBad = p.pushSlab(src, 0, 9, null, 0);
  p.dispose();
  out.retired = [p.pushSlab(src, 0, 9, null, 0), p.pushSlab(src, 0, 1, null, 0)];
  return out;
}
test("A3: a bad length gives 3 on the closed, fallback and SAB lane; TAIL, credit and the post count are unchanged; a full lane gives 3, a retired one 4", T, () => {
  for (const state of ["closed", "fallback", "sab"]) {
    const o = a3(REF, state);
    assert.deepEqual(o.codes, [3, 3, 3, 3, 3, 3, 3, 3], state);
    assert.equal(o.posts, 0, state + " posts");
    assert.equal(o.tail, 0, state + " TAIL");
    if (state === "closed") continue;
    assert.deepEqual(o.good, [0, 0, 0, 0, 1], state + " credit / room unchanged");
    assert.equal(o.fullBad, 3, state + " full lane");
    assert.deepEqual(o.retired, [4, 4], state + " retired");
  }
});
test("A3 control rangeOnly: null gives 0 on both paths", T, async () => {
  const m = await mutant("rangeOnly");
  for (const state of ["fallback", "sab"]) {
    const o = a3(m, state);
    assert.equal(o.codes[0], 0, "rangeOnly " + state + ": null gives 0");
  }
});

// Layout values of a slab lane are refused at the door.
const LAYOUT_BAD = () => {
  const mk = (mb, l) => () => mb(wire("sync").a, l, { role: "producer", mode: "transfer" });
  const out = [];
  for (const sw of [0, -1, 1.5, NaN, "2", null]) out.push([mk, { capacity: 4, slotWords: sw }, /slotWords must be an integer >= 1/, "slotWords " + String(sw)]);
  for (const x of [-1, 1.5, "1"]) out.push([mk, { capacity: 4, words: x, slotWords: 2 }, /words must be an integer >= 0 on a slab lane/, "words " + String(x)]);
  return out;
};
const layoutResults = (mb) => LAYOUT_BAD().map(([mk, l, re, nm]) => { try { mk(mb, l)(); return nm + ": no throw"; } catch (e) { return re.test(e.message) ? "ok" : nm + ": " + e.message; } });
test("layout: slotWords must be an integer >= 1 and words an integer >= 0 on a slab lane; slotZero, slotFrac, wordsFrac each let a bad value through", T, async () => {
  assert.deepEqual(layoutResults(REF), LAYOUT_BAD().map(() => "ok"));
  const bad = (r) => r.filter((x) => x !== "ok");
  assert.deepEqual(bad(layoutResults(await mutant("slotZero"))), ["slotWords 0: no throw"]);
  assert.deepEqual(bad(layoutResults(await mutant("slotFrac"))), ["slotWords 1.5: no throw", "slotWords NaN: no throw"]); // NaN < 1 is false too
  assert.deepEqual(bad(layoutResults(await mutant("wordsFrac"))), ["words 1.5: lite-worker: mailbox layout.words must be an integer >= 1"]); // the generic door message, not the slab one
});

// ======================= A5 mismatch on the SAB, "shared" =======================
const i1 = { capacity: 8, words: 1, slotWords: 1 }, i2 = { capacity: 8, words: 1, slotWords: 2 },
  f1 = { capacity: 8, words: 1, slotWords: 1, type: "f64" }, fx2 = { capacity: 8, words: 2 }, fx1 = { capacity: 8, words: 1 };
// [producer layout, consumer layout, nak why]
const A5 = [[i1, i2, 1], [i2, i1, 1], [i2, f1, 4], [f1, i2, 4], [fx2, i1, 1], [i1, fx2, 1], [fx1, i1, 1], [i1, fx1, 1]];
async function a5(mb, P, C, kind) {
  const w = wire(kind);
  const mk = (l) => mb(w.b, l, { role: "consumer", mode: "shared", onRecord() {} });
  const c = mk(C), p = mb(w.a, P, { role: "producer", mode: "shared" });
  w.pump();
  const push = () => (P.slotWords ? p.pushSlab([1], 0, 1, [1], 0) : p.push([1, 1], 0));
  const v = { strides: [p.byteLength, c.byteLength], naks: naks(w), push: push(), attached: [c.attached, p.attached] };
  const reg0 = w.a.__lwMb.producer.size;
  c.dispose(); await tick(); w.pump();
  v.afterBye = [push(), p.pending, p.mode, p.attached];
  p.dispose();
  v.disposed = [push(), reg0, w.a.__lwMb.producer.size];
  return v;
}
test("A5: a layout mismatch on the SAB naks (why 1 or 4), the push gives 5, never attached; a later bye leaves the REJECTED producer at 5, pending null; dispose() frees the id", T, async () => {
  for (const kind of ["manual", "sync"]) for (const [P, C, why] of A5) {
    const v = await a5(REF, P, C, kind), nm = kind + " " + JSON.stringify(P) + " -> " + JSON.stringify(C);
    assert.deepEqual(v.naks, [why], nm + " why");
    assert.equal(v.push, 5, nm);
    assert.deepEqual(v.attached, [false, false], nm);
    assert.deepEqual(v.afterBye, [5, null, "shared", false], nm + " after the bye");
    assert.deepEqual(v.disposed, [4, 1, 0], nm + " dispose frees the id");
  }
  // CAP 8, words 1: both slab strides are 896 (the plan's number), also across i32 x 2 against f64 x 1
  for (const [P, C] of [[i1, i2], [i2, i1], [i2, f1], [f1, i2]]) {
    const v = await a5(REF, P, C, "sync");
    assert.deepEqual(v.strides, [896, 896]);
  }
});
test("A5 control round70: slotB rounded to 8 makes i32 x 1 and i32 x 2 attach", T, async () => {
  const m = await mutant("round70");
  for (const kind of ["manual", "sync"]) for (const [P, C] of [[i1, i2], [i2, i1]]) {
    const v = await a5(m, P, C, kind);
    assert.deepEqual(v.attached, [true, true], kind);
    assert.equal(v.push, 0, kind);
  }
  // i32 x 2 against f64 x 1 differs by TYPE, so round70 does not touch it (why 4)
  const v = await a5(m, i2, f1, "sync");
  assert.deepEqual(v.naks, [4]);
});
test("A5 control rejectedBye: a bye that retires a REJECTED producer gives 4", T, async () => {
  const m = await mutant("rejectedBye");
  for (const kind of ["manual", "sync"]) for (const [P, C] of [[i1, i2], [fx2, i1]]) {
    const v = await a5(m, P, C, kind);
    assert.equal(v.afterBye[0], 4, kind);
  }
});

// ======================= A6 mismatch on the fallback, CAP 4 =======================
const FX = (words) => ({ capacity: 4, words }), SL = (words, slotWords) => ({ capacity: 4, words, slotWords });
const PAIRS = [
  ["fixed 2 -> slab 1+2", FX(2), SL(1, 2)], ["slab 1+2 -> fixed 2", SL(1, 2), FX(2)],
  ["slab 1+2 -> slab 2+1", SL(1, 2), SL(2, 1)], ["slab 1+2 -> slab 1+3", SL(1, 2), SL(1, 3)],
];
const MODES = [["auto", "auto"], ["auto", "transfer"], ["transfer", "auto"], ["transfer", "transfer"]];
// kind: "m" manual, window open and the offer read; "me" manual, window open, offer unread; "s" sync (delivers inside post()).
function a6(mb, P, C, pm, cm, kind, len) {
  const w = wire(kind === "s" ? "sync" : "manual"); let cb = 0;
  const c = mb(w.b, C, { role: "consumer", mode: cm, onRecord() { cb++; } }), p = mb(w.a, P, { role: "producer", mode: pm });
  if (kind === "me") w.a.pump(1); else if (kind === "m") w.pump();
  const z = [], push = () => z.push(P.slotWords ? p.pushSlab([1, 1, 1], 0, len, [1, 1], 0) : p.push([1, 1], 0));
  for (let i = 0; i < 5; i++) push();
  const at5 = p.pending;
  w.pump(); c.drain(); w.pump(); push(); push();
  return { pushes: z.join(), cb, att: [c.attached, p.attached], pend: [at5, p.pending, c.pending], byes: byes(w) };
}
const lensOf = (P) => (P.slotWords ? [0, 1, 2] : [2]);
test("A6: a layout mismatch on the fallback: 0 callbacks, attached false, one bye, pending 4 then null, pushes 0,0,0,0,1 then 4 (on a wire that delivers inside post(): 0 then 4)", T, () => {
  for (const [nm, P, C] of PAIRS) for (const [pm, cm] of MODES) for (const kind of ["m", "me", "s"]) for (const len of lensOf(P)) {
    const r = a6(REF, P, C, pm, cm, kind, len), at = nm + " " + pm + "/" + cm + " " + kind + " len " + len;
    assert.equal(r.cb, 0, at);
    assert.deepEqual(r.att, [false, false], at);
    assert.equal(r.byes, 1, at);
    assert.equal(r.pend[1], null, at);
    assert.equal(r.pend[2], null, at);
    if (kind === "s") assert.equal(r.pushes, "0,4,4,4,4,4,4", at);
    else { assert.equal(r.pushes, "0,0,0,0,1,4,4", at); assert.equal(r.pend[0], 4, at); }
  }
});
const KILLED = (r) => r.cb === 0 && r.byes === 1;
const LEAKED = { pushes: "0,0,0,0,1,0,0", cb: 4, byes: 0 };
test("A6 control sameField (slab posts v): fails slab 1+2 -> fixed 2 at length 1, 4 callbacks", T, async () => {
  const m = await mutant("sameField"), [, P, C] = PAIRS[1];
  for (const [pm, cm] of MODES) for (const kind of ["m", "me", "s"]) {
    const r = a6(m, P, C, pm, cm, kind, 1);
    assert.deepEqual({ pushes: r.pushes, cb: r.cb, byes: r.byes }, LEAKED, pm + "/" + cm + " " + kind);
    assert.ok(!KILLED(r));
  }
});
test("A6 control noShape (no w / s test): fails slab 1+2 -> 2+1 at length 1 and slotWords 2 -> 3 at every length, 4 callbacks", T, async () => {
  const m = await mutant("noShape");
  for (const [pm, cm] of MODES) for (const kind of ["m", "me", "s"]) {
    const r = a6(m, SL(1, 2), SL(2, 1), pm, cm, kind, 1);
    assert.deepEqual({ pushes: r.pushes, cb: r.cb, byes: r.byes }, LEAKED, "2+1 " + pm + "/" + cm + " " + kind);
    for (const len of [0, 1, 2]) {
      const q = a6(m, SL(1, 2), SL(1, 3), pm, cm, kind, len);
      assert.deepEqual({ pushes: q.pushes, cb: q.cb, byes: q.byes }, LEAKED, "1+3 " + pm + "/" + cm + " " + kind + " len " + len);
    }
  }
});
test("A6 control fieldAndShape (both together): fails fixed 2 -> slab 1+2, 4 callbacks; each alone cannot", T, async () => {
  const both = await mutant("fieldAndShape"), [, P, C] = PAIRS[0];
  for (const [pm, cm] of MODES) for (const kind of ["m", "me", "s"]) {
    const r = a6(both, P, C, pm, cm, kind, 2);
    assert.deepEqual({ pushes: r.pushes, cb: r.cb, byes: r.byes }, LEAKED, pm + "/" + cm + " " + kind);
  }
  // RESULT section 2: on this pair neither mutant alone changes anything, so only the pair above is a gate for the two.
  for (const name of ["sameField", "noShape"]) {
    const r = a6(await mutant(name), P, C, "auto", "auto", "m", 2);
    assert.ok(KILLED(r), name + " alone is killed by the engine's other check on this pair");
  }
});
test("A6 control noByeKill: the pushes stay at 1 and no bye is sent", T, async () => {
  const m = await mutant("noByeKill");
  for (const [nm, P, C] of PAIRS) for (const kind of ["m", "me", "s"]) {
    const r = a6(m, P, C, "auto", "auto", kind, 1);
    assert.equal(r.pushes, "0,0,0,0,1,1,1", nm + " " + kind);
    assert.equal(r.byes, 0, nm + " " + kind);
  }
});

// ======================= A7 pending =======================
// The ring: CAP 8, slotWords 2, words 0. Cells are [producer.pending, consumer.pending].
function tableOf(mb) {
  const L = { capacity: 8, slotWords: 2 }, out = {};
  const mk = (mode, on) => {
    const w = wire("manual"), r = { w };
    r.c = mb(w.b, L, { role: "consumer", mode, onRecord: on ? (...a) => on(r, ...a) : () => {} });
    r.p = mb(w.a, L, { role: "producer", mode });
    r.put = (n) => { let z = 0; for (let i = 0; i < n; i++) if (r.p.pushSlab([1, 2], 0, 2, null, 0) === 0) z++; return z; };
    r.v = () => [r.p.pending, r.c.pending];
    return r;
  };
  let r = mk("transfer"); r.w.pump(); r.put(5);
  out.fbInFlight = r.v(); r.w.pump(); out.fbReceived = r.v();
  r.c.drain(); out.drainedAckInFlight = r.v(); r.w.pump(); out.ackHandled = r.v();
  r = mk("shared"); r.w.pump(); r.put(5); out.sab5 = r.v(); r.c.drain(); out.sabDrained = r.v(); r.put(9); out.sabFull = r.v();
  r = mk("auto"); r.w.b.pump(); r.w.a.pump(1); // the hello opens the window
  r.put(3); r.w.a.pump(); out.three = r.v(); out.threeAttached = r.p.attached; r.put(4); out.plus4 = r.v(); r.w.b.pump(); out.threeReceived = r.v();
  r = mk("shared"); r.w.pump(); r.put(5); seal(r.w); r.put(2); out.sealedPlus2 = r.v(); out.sealedDrain = [r.c.drain(), ...r.v()];
  r = mk("shared"); r.w.pump(); r.put(5); r.p.dispose(); out.retired = r.v();
  const p2 = mb(r.w.a, L, { role: "producer", mode: "shared" }); r.w.pump(); out.p2Parked = [p2.pending, r.c.pending];
  r = mk("shared"); r.w.pump(); r.put(5); hdr(r.w.sabs[0])[32] = 900; out.tail900 = r.v();
  r = mk("shared"); r.w.pump(); r.put(5); r.c.dispose(); out.consumerDisposed = r.v();
  let ins = null, k = 0;
  r = mk("shared", (x) => { if (++k === 3) ins = x.v(); }); r.w.pump(); r.put(5); r.c.drain(); out.inside3of5 = ins;
  return out;
}
test("A7 table: pending of the producer / consumer in every state of the plan (CAP 8)", T, () => {
  const t = tableOf(REF);
  assert.deepEqual(t.fbInFlight, [5, 0]);                 // fallback, 5 in flight
  assert.deepEqual(t.fbReceived, [5, 5]);                 // ... received
  assert.deepEqual(t.drainedAckInFlight, [5, 0]);         // drained, ack in flight
  assert.deepEqual(t.ackHandled, [0, 0]);                 // ... handled
  assert.deepEqual(t.sab5, [5, 5]);                       // SAB 5
  assert.deepEqual(t.sabDrained, [0, 0]);                 // drained
  assert.deepEqual(t.sabFull, [8, 8]);                    // full
  assert.equal(t.threeAttached, true);
  assert.deepEqual(t.three, [3, 0]);                      // 3 fallback in flight
  assert.deepEqual(t.plus4, [7, 0]);                      // ... + 4 in the SAB
  assert.deepEqual(t.threeReceived, [7, 7]);              // the same, the 3 received
  assert.deepEqual(t.sealedPlus2, [null, 5]);             // sealed with 5, P pushes 2 more
  assert.deepEqual(t.sealedDrain, [5, null, 0]);          // then drained: 5 delivered, P null, C 0
  assert.deepEqual(t.retired, [null, 5]);                 // producer retired, 5 left on the SAB
  assert.deepEqual(t.p2Parked, [0, 5]);                   // P2 parked behind 5
  assert.deepEqual(t.tail900, [null, null]);              // TAIL 900
  assert.deepEqual(t.consumerDisposed, [null, null]);     // consumer disposed
  assert.deepEqual(t.inside3of5, [3, 3]);                 // inside record 3 of 5
});
test("A7 controls: noState (sealed P reads 7) and noGate (row 4: C reads 4)", T, async () => {
  const s = tableOf(await mutant("noState")), g = tableOf(await mutant("noGate"));
  assert.deepEqual(s.sealedPlus2, [7, 5]);
  assert.deepEqual(g.plus4, [7, 4]);
});

// ---- seeded lanes: 32-bit xorshift, two independent streams per lane (shape and operations) ----
const rng = (s) => { s = s | 0 || 0x2545f491; return () => { s ^= s << 13; s ^= s >>> 17; s ^= s << 5; return s >>> 0; }; };
const K1 = 0x9e3779b1, K2 = 0x85ebca6b;
function walk(mb, N) {
  const R = { lanes: 0, slabLanes: 0, drains: 0, cNull: 0, cWrong: 0, pReads: 0, pLow: 0, sabDrains: 0, seals: 0, redisposed: 0, modes: { shared: 0, auto: 0, transfer: 0 }, first: [] };
  for (let seed = 1; seed <= N; seed++) {
    const rs = rng(Math.imul(seed, K1)), ro = rng(Math.imul(seed, K2));
    for (let i = 0; i < 8; i++) { rs(); ro(); }
    const cap = 1 << rs() % 5, slab = rs() % 2, L = slab ? { capacity: cap, words: 1, slotWords: 3 } : { capacity: cap, words: 1 };
    const mode = ["shared", "auto", "transfer"][rs() % 3], pm = rs() % 4 === 0 ? "transfer" : mode, consFirst = rs() % 2 === 1;
    const w = wire("manual");
    R.lanes++; R.slabLanes += slab; R.modes[mode]++;
    let p = null, acc = 0, sealed = false, tag = 0;
    const del = new Map();
    const mkC = () => mb(w.b, L, { role: "consumer", mode, onRecord(v, o, l, m, mo) { const t = slab ? m[mo] : v[o]; const g = t >> 16; del.set(g, (del.get(g) || 0) + 1); } });
    const mkP = () => { tag++; acc = 0; p = mb(w.a, L, { role: "producer", mode: pm }); };
    let c = consFirst ? mkC() : null; mkP(); if (!c) c = mkC();
    for (let st = 0; st < 60; st++) {
      const x = ro() % 24;
      if (x < 8) { acc++; const t = tag * 65536 + acc, z = slab ? p.pushSlab([1, 2, 3], 0, ro() % 4, [t], 0) : p.push([t], 0); if (z !== 0) acc--; }
      else if (x < 12) w.a.pump(1 + ro() % 3); else if (x < 16) w.b.pump(1 + ro() % 3);
      else if (x < 21) {
        const b = c.pending, d = c.drain(); R.drains++;
        if (b === null) { R.cNull++; if (d !== 0) { R.cWrong++; if (R.first.length < 5) R.first.push([seed, st, "null but " + d]); } }
        else if (b !== d) { R.cWrong++; if (R.first.length < 5) R.first.push([seed, st, b, d]); }
        if (c.attached) R.sabDrains++;
      }
      else if (x === 21 && st > 20) { p.dispose(); if (p.pending !== null) R.pLow++; mkP(); R.redisposed++; }
      else if (x === 22 && st > 45 && !sealed) { sealed = true; R.seals++; seal(w); }
      const q = p.pending; R.pReads++;
      if (q !== null && q < acc - (del.get(tag) || 0)) { R.pLow++; if (R.first.length < 5) R.first.push([seed, st, "P low", q, acc, del.get(tag) || 0]); }
    }
  }
  return R;
}
test("A7 seeded: on 2,000 lanes (half slab) a non-null consumer.pending equals the next drain(), and the producer's count is never below what is undelivered", T, () => {
  const R = walk(REF, 2000);
  assert.equal(R.cWrong, 0, JSON.stringify(R.first));
  assert.equal(R.pLow, 0, JSON.stringify(R.first));
  // coverage floors (guards on the generator, not expected values)
  assert.equal(R.lanes, 2000);
  assert.ok(R.slabLanes >= 800 && R.slabLanes <= 1200, "slab lanes " + R.slabLanes);
  for (const k of Object.keys(R.modes)) assert.ok(R.modes[k] >= 400, "mode " + k + " " + R.modes[k]);
  assert.ok(R.drains >= 15000, "drains " + R.drains);
  assert.ok(R.sabDrains >= 4000, "SAB drains " + R.sabDrains);
  assert.ok(R.cNull >= 1, "dead-consumer reads " + R.cNull);
  assert.ok(R.seals >= 100, "seals " + R.seals);
  assert.ok(R.redisposed >= 500, "producer replacements " + R.redisposed);
  assert.ok(R.pReads >= 100000, "producer reads " + R.pReads);
});
test("A7 control noGate: the seeded lanes see it (a wrong consumer count); noState they cannot, only the table row", T, async () => {
  const R = walk(await mutant("noGate"), 2000);
  assert.ok(R.cWrong >= 1, "noGate wrong reads " + R.cWrong);
});

// V31 (wave 6c): the texts said 2^29, and the 2^30-byte limit makes that impossible. Built on "transfer", where a
// producer holds no buffer, so nothing near 1 GiB is allocated. It does not see whether a host can give the memory.
test("capacity: 2^28 builds on an i32 lane of 1 word, 2^29 on no lane, and the three texts say so", T, () => {
  const build = (e, l) => REF({ post() {}, on: () => () => {} }, { capacity: 2 ** e, ...l }, { role: "producer", mode: "transfer" });
  const top = (l) => { for (let e = 29; e >= 0; e--) { try { build(e, l).dispose(); return e; } catch (x) { assert.match(x.message, /^lite-worker: mailbox /); } } return -1; };
  assert.deepEqual([{ words: 1 }, { words: 1, type: "f64" }, { slotWords: 1 }, { slotWords: 1, type: "f64" }].map(top), [28, 27, 27, 26]);
  assert.equal(build(28, { words: 1 }).byteLength, 384 + 2 ** 30 + 128);
  const text = (f) => readFileSync(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, f), "utf8"); // URL is a mock in this file
  const said = (f, re) => [...text(f).matchAll(re)].map((m) => Number(m[1]));
  assert.deepEqual(said("README.md", /records the lane holds, a power of two up to 2\^(\d+)/g), [28]);
  assert.deepEqual(said("llms.txt", /capacity \(power of two, 1 to 2\^(\d+)\)/g), [28]);
  assert.deepEqual(said("Worker.d.ts", /a power of two in \[1, 2\^(\d+)\]/g), [28, 27]); // fixed lane, slab lane
});

// ======================= W9-F24: a throw while the consumer handles an offer =======================
// The view faults: a Proxy on the typed-array constructors that throws once, for one byte offset of a SAB (hv 0, pv 384, sv 640 here), and only
// while the consumer handles the offer. The entry throw (what no stack does): one Promise.prototype.then of a watched consumer throws.
// CAP 4, words 1, slotWords 4. The answer must come from the next drain(), and no accepted record may be lost.
Object.assign(MUT, {
  f24AckedLate: [["    acked = ~fbHead;\n    if (share)", "    if (share)"], ["    if (why === 0) transport.post(", "    acked = ~fbHead;\n    if (why === 0) transport.post("]],
  f24PvFirst: [["var v = tcode === 1 ? new Float64Array(buf, 384, n)", "var v = pv = tcode === 1 ? new Float64Array(buf, 384, n)"]],
  f24HvFirst: [["      var v = tcode === 1 ? new Float64Array(buf, 384, n)", "      i32 = hv;\n      var v = tcode === 1 ? new Float64Array(buf, 384, n)"]],
  f24NoRestore: [["{ acked = a; return; }", "return;"]],
  f24NoGuard: [["    if (nx.gen === (cg || 1)) { poke(); serve(); return; }\n", ""]],
  f24NoPoke: [["{ poke(); serve(); return; }", "{ serve(); return; }"]],
  f24OldSay: [["      if (nx !== null && nx.gen === (cg || 1)) say = !dead && !sealed;\n", ""]],
  f24ProdMode: [["        if (m.attached === true && !vd", "        if (m.attached === false) mode = \"transfer\";\n        if (m.attached === true && !vd"]],
  f24ModeFirst: [["      var v = tcode === 1 ? new Float64Array(buf, 384, n)", "      mode = \"shared\";\n      var v = tcode === 1 ? new Float64Array(buf, 384, n)"], ["i32 = hv; pv = v; sv = sl;\n      mode = \"shared\";", "i32 = hv; pv = v; sv = sl;"]],
  f24Keeps: [["    nx = null; cg = g;\n", "    (transport.kept = transport.kept || []).push(buf); nx = null; cg = g;\n"]],
  f24SgAtHv: [["        hv = new Int32Array(buf, 0, 96);", "        try { hv = new Int32Array(buf, 0, 96); } catch (e) { sg = g; throw e; }"]],
});
const F24_OFF = { hv: 0, pv: 384, sv: 640 }, NOMEM = "f24: no memory", NOSTACK = "f24: no stack";
function viewFault(name, fn) {
  const i = globalThis.Int32Array, f = globalThis.Float64Array; let hits = 0;
  const trap = (K) => new Proxy(K, { construct(k, a) { if (hits === 0 && a[0] instanceof SharedArrayBuffer && a[1] === F24_OFF[name]) { hits++; throw new RangeError(NOMEM); } return Reflect.construct(k, a); } });
  globalThis.Int32Array = trap(i); globalThis.Float64Array = trap(f);
  try { fn(); } finally { globalThis.Int32Array = i; globalThis.Float64Array = f; }
  assert.equal(hits, 1, "the fault was met: " + name);
}
// queued: the reaction is queued first, as when the stack ends after poke().
function thenFault(queued, fn) {
  const real = Promise.prototype.then; let n = 0;
  Promise.prototype.then = function (...a) { if (n++ > 0) return real.apply(this, a); if (queued) real.apply(this, a); throw new RangeError(NOSTACK); };
  try { fn(); } finally { Promise.prototype.then = real; }
  assert.equal(n, 1, "then() was called once");
}
function f24(mb, slab, mode, type = "i32") {
  const w = wire("manual"), L = { capacity: 4, words: 1, type, ...(slab ? { slotWords: 4 } : {}) }, s = { w, got: [], errs: [], nulls: 0, k: 0, c: null, p: null };
  s.C = () => { s.c = mb(w.b, L, { role: "consumer", mode, onRecord(v, o, n, m, mo) { if (v === null) s.nulls++; s.got.push(!slab ? [v[o]] : v === null ? [m[mo]] : [m[mo], ...v.subarray(o, o + n)]); } }); };
  s.P = () => { s.p = mb(w.a, L, { role: "producer", mode }); };
  s.push = () => { const j = s.k + 1, r = slab ? s.p.pushSlab([10 * j, 10 * j + 1], 0, 2, [j], 0) : s.p.push([j], 0); if (r === 0) s.k = j; return r; };
  s.keep = (fn) => { try { return fn(); } catch (e) { s.errs.push(e.message); return "T"; } };
  s.pump = () => { while (w.a.q.length || w.b.q.length) s.keep(w.pump); };
  s.drain = () => { const n = s.keep(() => s.c.drain()); s.pump(); return n; };
  s.wait = async (n) => { for (let i = 0; i < 100 && s.got.length < n; i++) { await tick(); s.pump(); } };
  s.rounds = (n) => { let codes = "", drains = ""; for (let i = 0; i < n; i++) { codes += s.push(); s.pump(); drains += s.drain(); } return { codes, drains }; };
  s.exact = () => s.got.length === s.k && s.got.every((r, i) => r.join() === (slab ? [i + 1, 10 * i + 10, 10 * i + 11] : [i + 1]).join());
  s.attached = () => [s.p.attached, s.c.attached];
  s.posts = (from) => w.posts.slice(from).filter((x) => x[0] === "C").map((x) => [x[1].slice(6), x[2]]);
  s.end = () => { s.c.dispose(); s.p.dispose(); };
  return s;
}
const ROWS = []; // every lane kind, mode and view of the consumer
for (const slab of [true, false]) for (const mode of ["auto", "shared"]) for (const name of slab ? ["hv", "pv", "sv"] : ["hv", "pv"]) ROWS.push([slab, mode, name]);
const rowName = (r) => (r[0] ? "slab " : "fixed ") + r[1] + " " + r[2];

// The producer is first and has heard the hello, so its window is open. The offer comes once.
function heard(s) { s.P(); s.pump(); s.C(); s.w.a.pump(); }
function f24First(mb, slab, mode, name, type) {
  const s = f24(mb, slab, mode, type);
  heard(s);
  if (name === null) s.pump(); else viewFault(name, s.pump);
  const met = s.c.mode, pmet = s.p.mode;   // read before any record: a record on messages sets the consumer's "transfer"
  const o = { met, pmet, ...s.rounds(12), pmode: s.p.mode, nulls: s.nulls, exact: s.exact(), acks: [...new Set(s.posts(0).filter((x) => x[0] === "ack").map((x) => x[1].attached))], attached: s.attached(), errs: s.errs };
  s.end();
  return o;
}
const Z12 = "0".repeat(12), ONE12 = "1".repeat(12);
test("W9-F24-1: a view of the first producer cannot be made: the consumer's mode stays as configured, no null view, 12 of 12 records on messages, both ends attached false, one error, the producer's mode as configured", T, () => {
  for (const type of ["i32", "f64"]) for (const r of ROWS) {
    // Producer's mode (Worker.d.ts, mode): "shared" once attached; as configured when the consumer could not map.
    const want = { codes: Z12, drains: ONE12, nulls: 0, exact: true };
    assert.deepEqual(f24First(REF, r[0], r[1], null, type), { ...want, met: "shared", pmet: "shared", pmode: "shared", acks: [true], attached: [true, true], errs: [] }, rowName(r) + " " + type + ", no fault");
    assert.deepEqual(f24First(REF, ...r, type), { ...want, met: r[1], pmet: r[1], pmode: r[1], acks: [false], attached: [false, false], errs: [NOMEM] }, rowName(r) + " " + type);
  }
});
test("W9-F24-1 control pvFirst (pv set before the slab view is made): the consumer attaches without the slab view", T, async () => {
  const o = f24First(await mutant("f24PvFirst"), true, "auto", "sv", "i32");
  assert.deepEqual([o.exact, o.acks], [false, [true]], JSON.stringify(o));
});
test("W9-F24-1 control modeFirst (mode set before the views are made): the consumer says \"shared\" with nothing attached", T, async () => {
  const o = f24First(await mutant("f24ModeFirst"), true, "auto", "sv", "i32");
  assert.deepEqual([o.met, o.acks, o.exact], ["shared", [false], true], JSON.stringify(o));
});
test("W9-F24-1 control prodMode (a refused ack sets the producer's mode): the producer says \"transfer\"", T, async () => {
  const o = f24First(await mutant("f24ProdMode"), true, "auto", "sv", "i32");
  assert.deepEqual([o.pmode, o.acks, o.exact], ["transfer", [false], true], JSON.stringify(o));
});

// Up to a second producer's offer with the fault in it. "left": 2 records of the first one are still in its SAB, so a drain() handles the offer.
// "lost hello": the consumer is first, and no producer has heard it.
async function toFault(s, name, ord, watched) {
  if (ord === "lost hello") { s.C(); s.pump(); }
  else { s.P(); s.pump(); s.C(); s.pump(); }
  if (watched) assert.equal(s.c.watch(), true);
  if (ord !== "lost hello") {
    s.push(); s.push(); s.pump();
    if (watched) await s.wait(2); else s.drain();
    assert.equal(s.got.length, 2);
    if (ord === "left") { s.push(); s.push(); }
    s.p.dispose(); s.pump();
  } else await tick();
  s.P();
  if (ord === "left") { s.pump(); viewFault(name, s.drain); } else viewFault(name, s.pump);
  return ord === "lost hello" ? 1 : 2;
}
async function f24Next(mb, [slab, mode, name], ord) {
  const s = f24(mb, slab, mode), gen = await toFault(s, name, ord, false), from = s.w.posts.length;
  s.drain();
  const answer = s.posts(from), o = { ...s.rounds(12), exact: s.exact(), attached: s.attached() };
  s.p.dispose(); s.pump(); s.P(); s.pump(); s.drain();
  o.third = [s.push(), ...s.attached()]; s.pump(); s.drain();
  o.thirdExact = s.exact(); o.errs = s.errs;
  s.end();
  return { gen, answer, o };
}
test("W9-F24-2: the same for a producer whose window is closed: the next drain() posts one ack {delivered 0, attached false}, 12 pushes give 0, a third producer attaches", T, async () => {
  for (const ord of ["drained", "left", "lost hello"]) for (const r of ROWS) {
    const { gen, answer, o } = await f24Next(REF, r, ord), at = rowName(r) + ", " + ord;
    assert.deepEqual(answer, [["ack", { id: 0, gen, delivered: 0, attached: false }]], at);
    assert.deepEqual(o, { codes: Z12, drains: ONE12, exact: true, attached: [false, false], third: [0, true, true], thirdExact: true, errs: [NOMEM] }, at);
  }
});
test("W9-F24-2 control ackedLate (the answer is marked unsent only before its post()): no ack, FULL 12 times", T, async () => {
  const { answer, o } = await f24Next(await mutant("f24AckedLate"), [true, "shared", "pv"], "drained");
  assert.deepEqual([answer, o.codes], [[], ONE12]);
});
test("W9-F24-3: watched, no drain(): the first push() gives 0 within 2 setImmediate, and 12 records come", T, async () => {
  for (const ord of ["drained", "lost hello"]) for (const r of ROWS) {
    const s = f24(REF, r[0], r[1]), at = rowName(r) + ", " + ord;
    await toFault(s, r[2], ord, true);
    for (let i = 0; i < 2; i++) { await tick(); s.pump(); }
    let codes = "";
    for (let i = 0; i < 12; i++) { codes += s.push(); s.pump(); await s.wait(s.k); }
    assert.deepEqual({ codes, exact: s.exact(), attached: s.attached(), errs: s.errs }, { codes: Z12, exact: true, attached: [false, false], errs: [NOMEM] }, at);
    s.end();
  }
});

// The consumer that met the fault ends, with nothing drained: the SAB of the second producer must still be good for the next one.
async function f24Heir(mb, [slab, mode, name]) {
  const s = f24(mb, slab, mode);
  await toFault(s, name, "drained", false);
  s.c.dispose(); await tick(); s.pump();
  s.C(); s.pump();
  const o = { code: s.push(), attached: s.attached() };
  s.pump(); s.drain();
  o.exact = s.exact();
  s.end();
  return o;
}
test("W9-F24-4: after the fault a new consumer attaches the second producer", T, async () => {
  for (const r of ROWS) assert.deepEqual(await f24Heir(REF, r), { code: 0, attached: [true, true], exact: true }, rowName(r));
});
test("W9-F24-4 control hvFirst (i32 set before the views are made): dispose() retires that SAB, the producer is REJECTED", T, async () => {
  assert.deepEqual(await f24Heir(await mutant("f24HvFirst"), [true, "shared", "pv"]), { code: 5, attached: [false, false], exact: true });
});

// The offer handler throws at its first step, with the offer in nx; then `sent` records come, not drained.
async function toEntryThrow(s, sent, queued) {
  s.P(); s.pump(); s.C();
  assert.equal(s.c.watch(), true);
  await tick();
  s.w.a.pump();
  for (let i = 0; i < sent; i++) assert.equal(s.push(), 0);
  thenFault(queued, () => s.keep(() => s.w.b.pump(1)));
  s.pump();
}
async function f24Entry(mb, slab) {
  const s = f24(mb, slab, "auto");
  await toEntryThrow(s, 2, false);
  s.c.unwatch();
  const { codes } = s.rounds(12), ds = s.posts(0).filter((x) => x[0] === "ack").map((x) => x[1].delivered);
  const o = { codes, exact: s.exact(), down: ds.some((d, i) => i > 0 && d < ds[i - 1]), attached: s.attached(), errs: s.errs };
  s.end();
  return o;
}
test("W9-F24-5: the offer handler throws before the answer, 2 records wait: 12 more pushes arrive, `delivered` never goes down, the lane attaches", T, async () => {
  for (const slab of [true, false]) assert.deepEqual(await f24Entry(REF, slab), { codes: Z12, exact: true, down: false, attached: [true, true], errs: [NOSTACK] }, slab ? "slab" : "fixed");
});
test("W9-F24-5 control noGuard (the producer is adopted a second time): its count goes back to 0 and push() stays FULL", T, async () => {
  const o = await f24Entry(await mutant("f24NoGuard"), true);
  assert.deepEqual([o.down, o.codes.at(-1), o.exact], [true, "1", false], JSON.stringify(o));
});
// The same state, then dispose(): one bye. A producer that sent a record ends (4); one that sent none waits (1) for the next consumer.
async function f24Bye(mb, slab, sent) {
  const s = f24(mb, slab, "auto");
  await toEntryThrow(s, sent, false);
  s.c.dispose(); await tick(); s.pump();
  const o = { byes: byes(s.w), code: s.push(), next: null };
  if (o.code === 1) { s.C(); s.pump(); o.next = s.push(); s.pump(); s.drain(); o.exact = s.exact(); }
  s.end();
  return o;
}
test("W9-F24-6: the same throw, then dispose(): one bye; the producer ends at 4 after 2 records, and waits for the next consumer after none", T, async () => {
  for (const slab of [true, false]) {
    assert.deepEqual(await f24Bye(REF, slab, 2), { byes: 1, code: 4, next: null });
    assert.deepEqual(await f24Bye(REF, slab, 0), { byes: 1, code: 1, next: 0, exact: true });
  }
});
test("W9-F24-6 control oldSay (an offer that waits always means that its producer sent nothing): no bye, push() gives 0 to nobody", T, async () => {
  const m = await mutant("f24OldSay");
  assert.deepEqual(await f24Bye(m, true, 2), { byes: 0, code: 0, next: null });
  assert.deepEqual(await f24Bye(m, true, 0), { byes: 0, code: 0, next: null });
});
// Watched all the time: the pass was queued, then the handler threw. That pass must queue one more, which waits on the new SAB.
async function f24Watched(mb, slab) {
  const s = f24(mb, slab, "auto");
  await toEntryThrow(s, 2, true);
  await s.wait(2);
  for (let i = 0; i < 3; i++) { await tick(); s.pump(); }
  let codes = "";
  for (let i = 0; i < 6; i++) { codes += s.push(); s.pump(); await s.wait(s.k); }
  const o = { codes, got: s.got.length, exact: s.exact(), attached: s.attached(), errs: s.errs };
  s.end();
  return o;
}
test("W9-F24-7: the same throw on a watched lane: the 2 records and 6 later ones come without a drain()", T, async () => {
  for (const slab of [true, false]) assert.deepEqual(await f24Watched(REF, slab), { codes: "000000", got: 8, exact: true, attached: [true, true], errs: [NOSTACK] }, slab ? "slab" : "fixed");
});
test("W9-F24-7 control noPoke (no pass queued before the late answer): the lane attaches and nothing wakes it", T, async () => {
  assert.deepEqual(await f24Watched(await mutant("f24NoPoke"), true), { codes: "000011", got: 2, exact: false, attached: [true, true], errs: [NOSTACK] });
});

// Both ends are built before anything is delivered, so the offer comes twice: the constructor's and the answer to the hello. The first copy meets
// the fault in the header view, which comes before the generation is taken as answered; the second copy attaches.
function f24Twice(mb, slab, mode) {
  const s = f24(mb, slab, mode);
  s.P(); s.C();
  s.w.a.pump();
  const copies = s.w.b.q.filter((m) => m[0] === "lw:mb:sab").length;
  viewFault("hv", s.pump);
  const o = { copies, ...s.rounds(12), exact: s.exact(), attached: s.attached(), errs: s.errs };
  s.end();
  return o;
}
test("W9-F24-10: the header view of the first of two copies of the offer cannot be made: the second copy attaches both ends, 12 of 12 records in order", T, () => {
  for (const slab of [true, false]) for (const mode of ["auto", "shared"]) {
    assert.deepEqual(f24Twice(REF, slab, mode), { copies: 2, codes: Z12, drains: ONE12, exact: true, attached: [true, true], errs: [NOMEM] }, (slab ? "slab " : "fixed ") + mode);
  }
});
test("W9-F24-10 control sgAtHv (the generation is taken as answered although the header view failed): the second copy is ignored, nothing attaches", T, async () => {
  assert.deepEqual(f24Twice(await mutant("f24SgAtHv"), true, "auto").attached, [false, false]);
});

function f24Retired(mb, slab) {
  const s = f24(mb, slab, "auto");
  s.P(); s.pump(); s.C(); s.pump();
  s.push(); s.push(); s.drain();
  s.p.dispose(); s.P(); s.p.dispose();   // the offer of the second one is still on its way
  const from = s.w.posts.length;
  s.pump(); s.drain();
  const posts = s.posts(from).map((x) => x[0]);
  s.P(); s.pump();
  const o = { posts, code: s.push(), attached: s.attached() };
  s.pump(); s.drain();
  o.exact = s.exact();
  s.end();
  return o;
}
test("W9-F24-8: an offer that is already retired still gets no answer, not from the next drain() either (it held before F24)", T, () => {
  for (const slab of [true, false]) assert.deepEqual(f24Retired(REF, slab), { posts: [], code: 0, attached: [true, true], exact: true });
});
test("W9-F24-8 control noRestore (acked is left behind): the next drain() posts an ack", T, async () => {
  assert.deepEqual(f24Retired(await mutant("f24NoRestore"), true).posts, ["ack"]);
});

// One consumer lives on. The witness is a SAB nobody holds: still there = the gc() did no work.
async function f24Alive(mb) {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc"), s = f24(mb, true, "shared"), refs = [];
  const names = ["hv", "pv", "sv"], one = (i) => {
    s.P(); viewFault(names[i % 3], s.pump);
    refs.push(new WeakRef(s.w.sabs.pop()), new WeakRef(s.p));
    s.drain();
    assert.equal(s.push(), 0); s.pump(); s.drain();
    s.p.dispose(); s.p = null;
    s.w.posts.length = 0;
  };
  s.C(); s.pump();
  for (let i = 0; i < 64 + 2; i++) one(i);     // the last fault is in the slab view
  const witness = (() => new WeakRef(new SharedArrayBuffer(1024)))();
  for (let i = 0; i < 3; i++) { await tick(); gc(); await new Promise((r) => setTimeout(r, 50)); }
  assert.equal(witness.deref(), undefined, "gc() ran");
  const sabs = refs.filter((r, i) => i % 2 === 0 && r.deref() !== undefined).length, producers = refs.filter((r, i) => i % 2 === 1 && r.deref() !== undefined).length;
  assert.equal(s.exact(), true);
  s.c.dispose();
  return { sabs, producers };
}
test("W9-F24-9: 66 producers in turn, each with a fault, under one live consumer: no SAB and no producer stays", T, async () => {
  assert.deepEqual(await f24Alive(REF), { sabs: 0, producers: 0 });
});
test("W9-F24-9 control keeps (the consumer keeps every buffer it was offered): 66 stay", T, async () => {
  assert.equal((await f24Alive(await mutant("f24Keeps"))).sabs, 66);
});
