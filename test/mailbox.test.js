// test/mailbox.test.js -- unit tests for the mailbox() SPSC lane
// (shared path). Written from the B1 spec, not from the implementation.
// Expected values come from the spec's layout table and from hand arithmetic
// noted next to each case.

import { test } from "node:test";
import { spawn, spawnSync } from "node:child_process";
import { pathToFileURL, fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync, openSync, closeSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { splice, importText } from "./torture/parity-trace.mjs";
import { syncPair, settleAll, makeTracker, NOOP_CLEANUP } from "./torture/harness.mjs";
import { oldRange, newRange, step } from "./torture/mb-layout.mjs";

const NS = await import("../Worker.js");
const { mailbox, defineWorker } = NS;
const T = { timeout: 30000 };
// Run a child node with the Worker.js text as its stdin. The text goes through a FILE, not a pipe: a
// piped `input` larger than 64 KiB (Worker.js passed that at B3b-1) hangs spawnSync intermittently
// (observed: the second child of a run, 60 s timeout, with a 66 KB build; 65 KB never hung).
let spawnSeq = 0;
function spawnText(args, text, timeout) {
  const f = join(tmpdir(), "lw-mb-" + process.pid + "-" + (spawnSeq++) + ".txt");
  writeFileSync(f, text);
  const fd = openSync(f, "r");
  try { return spawnSync(process.execPath, args, { encoding: "utf8", stdio: [fd, "pipe", "pipe"], timeout }); }
  finally { closeSync(fd); unlinkSync(f); }
}
const ERR = (e) => e instanceof Error && e.message.startsWith("lite-worker: mailbox");

// Records every post() on a transport as { type, data } (data shallow-copied so a
// reused message object cannot rewrite history). Install before mailbox().
function tap(t) {
  const log = [], p0 = t.post.bind(t);
  t.post = (type, data) => {
    log.push({ type, data: data !== null && typeof data === "object" && !ArrayBuffer.isView(data) ? { ...data } : data });
    return p0(type, data);
  };
  return log;
}

const HEAD = 0, TAIL = 32, FBN = 33, HEADC = 34, GEN = 64, STATE = 65, ARMED = 72,
  CAPW = 66, WW = 67, TYPEW = 68, SLOTS = 69, SLOT_BYTES = 70;
const r128 = (n) => (n + 127) & ~127;

// Producer on a, consumer on b; the sab message is captured on b.
function rig(cfg, opts) {
  const [a, b] = syncPair(true);
  const cap = { sab: null, msg: null };
  b.on("lw:mb:sab", (m) => { cap.sab = m.sab; cap.msg = m; });
  const prod = mailbox(a, cfg, { role: "producer", mode: "shared", ...(opts && opts.p) });
  const recs = [];
  const arrOf = (arr, off, W) => { const r = []; for (let k = 0; k < W; k++) r.push(arr[off + k]); return r; };
  const W = cfg.words;
  const cons = mailbox(b, cfg, {
    role: "consumer", mode: "shared",
    onRecord: (arr, off) => { recs.push(arrOf(arr, off, W)); },
    ...(opts && opts.c),
  });
  return { a, b, prod, cons, recs, cap, i32: new Int32Array(cap.sab) };
}

test("statics: outcomes present and non-writable", T, () => {
  const exp = { OK: 0, FULL: 1, SLAB_EXHAUSTED: 2, SLOT_TOO_SMALL: 3, RETIRED: 4, REJECTED: 5 };
  for (const k of Object.keys(exp)) {
    assert.equal(mailbox[k], exp[k], k);
    try { mailbox[k] = 99; } catch (e) { /* strict-mode TypeError is fine */ }
    assert.equal(mailbox[k], exp[k], k + " unchanged after assignment");
  }
});

test("layout: byteLength and cold words, i32 and f64", T, () => {
  const combos = [
    ["i32", 8, 3], ["i32", 1, 1], ["f64", 4, 5], ["f64", 2, 1],
  ];
  for (const [type, cap, w] of combos) {
    const { i32, cap: c } = (() => { const r = rig({ capacity: cap, words: w, type }); return { i32: r.i32, cap: r.cap }; })();
    const elt = type === "f64" ? 8 : 4;
    assert.equal(c.sab.byteLength, 384 + r128(cap * w * elt) + 128, type + cap + "x" + w);
    assert.equal(Atomics.load(i32, GEN), 1);
    assert.equal(Atomics.load(i32, STATE), 0);
    assert.equal(Atomics.load(i32, CAPW), cap);
    assert.equal(Atomics.load(i32, WW), w);
    assert.equal(Atomics.load(i32, TYPEW), type === "f64" ? 1 : 0);
    assert.equal(Atomics.load(i32, SLOTS), 0);
    assert.equal(Atomics.load(i32, SLOT_BYTES), 0);
    assert.equal(Atomics.load(i32, FBN), 0);
    assert.equal(c.msg.gen, 1);
    assert.equal(c.msg.id, 0);
  }
});

test("FIFO: fill to CAP, FULL, drain all, push OK", T, () => {
  const CAP = 4, r = rig({ capacity: CAP, words: 2 });
  for (let i = 0; i < CAP; i++) assert.equal(r.prod.push([i, i * 10], 0), 0);
  assert.equal(r.prod.push([99, 99], 0), 1);
  assert.equal(r.cons.drain(), CAP);
  assert.deepEqual(r.recs, [[0, 0], [1, 10], [2, 20], [3, 30]]);
  assert.equal(r.cons.drain(), 0);
  assert.equal(r.prod.push([7, 8], 0), 0);
  assert.equal(r.cons.drain(), 1);
  assert.deepEqual(r.recs[4], [7, 8]);
});

test("offset: push copies src[off .. off+W)", T, () => {
  const r = rig({ capacity: 2, words: 3 });
  assert.equal(r.prod.push([9, 9, 1, 2, 3, 9], 2), 0);
  r.cons.drain();
  assert.deepEqual(r.recs[0], [1, 2, 3]);
});

test("interleaved push/drain for 3*CAP+5 records", T, () => {
  const CAP = 8, N = 3 * CAP + 5, r = rig({ capacity: CAP, words: 2 });
  const src = new Int32Array(2);
  let sent = 0, got = 0;
  // deterministic burst pattern: burst sizes 1..5 cycling, never over CAP
  let burst = 1;
  while (sent < N) {
    const n = Math.min(burst, N - sent);
    for (let k = 0; k < n; k++) { src[0] = sent; src[1] = ~sent; assert.equal(r.prod.push(src, 0), 0); sent++; }
    got += r.cons.drain();
    burst = burst % 5 + 1;
  }
  got += r.cons.drain();
  assert.equal(got, N);
  assert.equal(r.recs.length, N);
  for (let i = 0; i < N; i++) assert.deepEqual(r.recs[i], [i, ~i]);
});

// One lane across a wrap, from pos0. `old`: oldRange(), as with an end up to 1.7.0, where positions are
// Int32; else both ends agree on [0, 2^30). heads = HEAD as each of the 4 callbacks sees it; end = both
// positions after the fifth record.
function wrapRow(old, pos0, expHeads, end) {
  const CAP = 4, [a, b] = syncPair(true);
  if (old) oldRange(a);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(a, { capacity: CAP, words: 1 }, { role: "producer", mode: "shared" });
  const seen = [], heads = [];
  const cons = mailbox(b, { capacity: CAP, words: 1 }, {
    role: "consumer", mode: "shared",
    onRecord: (arr, off) => { seen.push(arr[off]); heads.push(Atomics.load(i32, HEAD)); },
  });
  const i32 = new Int32Array(sab);
  assert.equal(newRange(i32), !old, "wrap: range");
  Atomics.store(i32, HEAD, pos0); Atomics.store(i32, TAIL, pos0);
  for (let i = 0; i < CAP; i++) assert.equal(prod.push([100 + i], 0), 0, "push " + i);
  assert.equal(prod.push([555], 0), 1, "FULL across the wrap");
  assert.equal(cons.drain(), CAP);
  assert.deepEqual(seen, [100, 101, 102, 103]);
  assert.deepEqual(heads, expHeads);
  assert.equal(prod.push([777], 0), 0);
  assert.equal(cons.drain(), 1);
  assert.equal(seen[4], 777);
  assert.deepEqual([Atomics.load(i32, HEAD), Atomics.load(i32, TAIL)], [end, end]);
}
// Int32: 2^31 - 2, 2^31 - 1, then -2^31, -2^31 + 1; five records end at -2^31 + 3.
test("wrap at 2^31: compares are (a - b) | 0", T, () => {
  wrapRow(true, 0x7ffffffe, [2147483646, 2147483647, -2147483648, -2147483647], -2147483645);
});
// 30 bits: 2^30 - 2, 2^30 - 1, then 0, 1; five records end at 3.
test("wrap at 2^30: positions go from 2^30 - 1 to 0", T, () => {
  wrapRow(false, 2 ** 30 - 2, [1073741822, 1073741823, 0, 1], 3);
});

test("HEAD is stored after each callback returns", T, () => {
  const [a, b] = syncPair(true);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
  const i32 = new Int32Array(sab), heads = [];
  const cons = mailbox(b, { capacity: 4, words: 1 }, {
    role: "consumer", mode: "shared", onRecord: () => { heads.push(Atomics.load(i32, HEAD)); },
  });
  for (let i = 0; i < 3; i++) prod.push([i], 0);
  cons.drain();
  assert.deepEqual(heads, [0, 1, 2]);
  assert.equal(Atomics.load(i32, HEAD), 3);
});

test("ARMED notify: 0 -> no calls; 1 -> one per push at index 32", T, () => {
  const r = rig({ capacity: 16, words: 1 });
  const orig = globalThis.Atomics.notify, calls = [];
  globalThis.Atomics.notify = function (ta, idx, cnt) { calls.push([ta, idx, cnt]); return 0; };
  try {
    for (let i = 0; i < 5; i++) r.prod.push([i], 0);
    assert.equal(calls.length, 0, "ARMED 0");
    Atomics.store(r.i32, ARMED, 1);
    for (let i = 0; i < 5; i++) r.prod.push([i], 0);
    assert.equal(calls.length, 5, "one per push");
    for (const c of calls) assert.equal(c[1], TAIL);
  } finally { globalThis.Atomics.notify = orig; }
});

test("i32 lanes: ToInt32, no validation", T, () => {
  const vals = [1.9, -1.9, 2 ** 32 + 5, NaN, Infinity];
  const want = [1, -1, 5, 0, 0];
  const r = rig({ capacity: 8, words: 1 });
  for (const v of vals) assert.equal(r.prod.push([v], 0), 0);
  r.cons.drain();
  assert.deepEqual(r.recs.map((x) => x[0]), want);
});

test("f64 lanes: -0, 0.1, 1e308 exact", T, () => {
  const r = rig({ capacity: 4, words: 3, type: "f64" });
  r.prod.push([-0, 0.1, 1e308], 0);
  r.cons.drain();
  assert.ok(Object.is(r.recs[0][0], -0));
  assert.equal(r.recs[0][1], 0.1);
  assert.equal(r.recs[0][2], 1e308);
});

test("consumer fails closed on bad sab messages", T, () => {
  const cfg = { capacity: 4, words: 2 };
  const good = rig(cfg);
  const goodSab = good.cap.sab;
  const goodGen = good.cap.msg.gen;
  const elt = 4;
  const size = 384 + r128(cfg.capacity * cfg.words * elt) + 128;
  function fake(mut, sz = size, Ctor = SharedArrayBuffer) {
    const s = new Ctor(sz), v = new Int32Array(s);
    v[GEN] = 1; v[CAPW] = cfg.capacity; v[WW] = cfg.words; v[TYPEW] = 0;
    mut(v); return s;
  }
  const cases = {
    "plain ArrayBuffer": { id: 0, gen: 1, sab: fake(() => {}, size, ArrayBuffer) },
    "wrong byteLength": { id: 0, gen: 1, sab: fake(() => {}, size + 128) },
    "STATE retired": { id: 0, gen: 1, sab: fake((v) => { v[STATE] = 1; }) },
    "SLOTS nonzero": { id: 0, gen: 1, sab: fake((v) => { v[SLOTS] = 1; }) },
    "SLOT_BYTES nonzero": { id: 0, gen: 1, sab: fake((v) => { v[SLOT_BYTES] = 8; }) },
    "CAP mismatch": { id: 0, gen: 1, sab: fake((v) => { v[CAPW] = 8; }) },
    "W mismatch": { id: 0, gen: 1, sab: fake((v) => { v[WW] = 3; }) },
    "TYPE mismatch": { id: 0, gen: 1, sab: fake((v) => { v[TYPEW] = 1; }) },
    "GEN != msg.gen": { id: 0, gen: goodGen + 1, sab: goodSab },
    "mismatched id": { id: 1, gen: goodGen, sab: goodSab },
  };
  // B3a (plan ASSERTION 3 / ASK4a): the nak reason per case; null = ignored, no reply.
  const why = {
    "plain ArrayBuffer": 6, "wrong byteLength": 1, "STATE retired": null, "SLOTS nonzero": 1,
    "SLOT_BYTES nonzero": 1, "CAP mismatch": 2, "W mismatch": 3, "TYPE mismatch": 4,
    "GEN != msg.gen": 5, "mismatched id": null,
  };
  for (const name of Object.keys(cases)) {
    const [a, b] = syncPair(true);
    const got = [];
    const log = tap(b);
    const cons = mailbox(b, cfg, { role: "consumer", mode: "shared", onRecord: (x, o) => got.push(x[o]) });
    a.post("lw:mb:sab", cases[name]);
    const replies = log.filter((e) => e.type === "lw:mb:ack" || e.type === "lw:mb:nak");
    if (why[name] === null) assert.equal(replies.length, 0, name + ": no reply");
    else assert.deepEqual(replies.map((e) => [e.type, e.data]),
      [["lw:mb:nak", { id: 0, gen: cases[name].gen, why: why[name] }]], name + ": exactly one nak");
    for (let i = 0; i < 3; i++) good.prod.push([i, i], 0);
    assert.equal(cons.drain(), 0, name);
    assert.equal(got.length, 0, name);
    assert.equal(cons.attached, false, name);
  }
  // must-pass control: the same fake, unmutated, attaches (each case differs in one field only)
  const [ca, cb] = syncPair(true);
  const ctl = mailbox(cb, cfg, { role: "consumer", mode: "shared", onRecord: () => {} });
  ca.post("lw:mb:sab", { id: 0, gen: 1, sab: fake(() => {}) });
  assert.equal(ctl.attached, true, "valid fake must attach");
});

test("id: duplicate throws, reusable after dispose, distinct ids isolate", T, () => {
  const [a, b] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  const p0 = mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 });
  assert.throws(() => mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 }), ERR);
  p0.dispose();
  const p0b = mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 });
  const p1 = mailbox(a, cfg, { role: "producer", mode: "shared", id: 1 });
  const g0 = [], g1 = [];
  const c0 = mailbox(b, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: (x, o) => g0.push(x[o]) });
  const c1 = mailbox(b, cfg, { role: "consumer", mode: "shared", id: 1, onRecord: (x, o) => g1.push(x[o]) });
  p0b.push([10], 0); p0b.push([11], 0); p1.push([20], 0);
  assert.equal(c0.drain(), 2); assert.equal(c1.drain(), 1);
  assert.deepEqual(g0, [10, 11]); assert.deepEqual(g1, [20]);
  c1.dispose();
  const c1b = mailbox(b, cfg, { role: "consumer", mode: "shared", id: 1, onRecord: () => {} });
  assert.ok(c1b);
});

test("dispose: producer push -> RETIRED, STATE 1; consumer drain -> 0", T, () => {
  const r = rig({ capacity: 4, words: 1 });
  r.prod.push([1], 0);
  r.prod.dispose();
  assert.equal(r.prod.push([2], 0), 4);
  assert.equal(Atomics.load(r.i32, STATE), 1);
  r.cons.dispose();
  assert.equal(r.cons.drain(), 0);
});

test("drain returns 0 before attach", T, () => {
  const [, b] = syncPair(true);
  const c = mailbox(b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord: () => {} });
  assert.equal(c.drain(), 0);
});

test("onRecord throw propagates; record redelivered next drain", T, () => {
  const [a, b] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  const prod = mailbox(a, cfg, { role: "producer", mode: "shared" });
  const seen = []; let boom = true;
  const cons = mailbox(b, cfg, {
    role: "consumer", mode: "shared",
    onRecord: (x, o) => { seen.push(x[o]); if (x[o] === 2 && boom) { boom = false; throw new Error("boom"); } },
  });
  for (let i = 1; i <= 3; i++) prod.push([i], 0);
  assert.throws(() => cons.drain(), /boom/);
  assert.deepEqual(seen, [1, 2]);
  assert.equal(cons.drain(), 2);
  assert.deepEqual(seen, [1, 2, 2, 3]);
});

test("nested drain inside onRecord returns 0", T, () => {
  const [a, b] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  const prod = mailbox(a, cfg, { role: "producer", mode: "shared" });
  const inner = []; let cons;
  cons = mailbox(b, cfg, { role: "consumer", mode: "shared", onRecord: () => { inner.push(cons.drain()); } });
  prod.push([1], 0); prod.push([2], 0);
  assert.equal(cons.drain(), 2);
  assert.deepEqual(inner, [0, 0]);
});

// B3a: mode defaults to "auto" (ASK3a) and "auto" / "transfer" are built, so
// the HEAD cases for missing / auto / transfer mode are gone; "sab" and 1 throw.
test("construction errors", T, () => {
  const [a, b] = syncPair(true);
  const ok = { capacity: 4, words: 1 };
  const P = { role: "producer", mode: "shared" };
  const bad = [
    [{ ...ok, capacity: 0 }, P], [{ ...ok, capacity: 3 }, P],
    [{ ...ok, words: 0 }, P], [{ ...ok, words: 1.5 }, P],
    [{ ...ok, type: "u8" }, P],
    [ok, { mode: "shared" }],
    [ok, { role: "producer", mode: "sab" }],
    [ok, { role: "producer", mode: 1 }],
    [ok, { role: "consumer", mode: "shared" }],
    [ok, { ...P, id: -1 }], [ok, { ...P, id: 1.5 }],
  ];
  for (let i = 0; i < bad.length; i++) {
    assert.throws(() => mailbox(i % 2 ? a : b, bad[i][0], bad[i][1]), ERR, "case " + i);
  }
});

test("integration: handle prototype method and export keys", T, () => {
  const h = defineWorker(() => {});
  const proto = Object.getPrototypeOf(h);
  assert.equal(typeof proto.mailbox, "function");
  assert.deepEqual(Object.keys(NS).sort(), ["VERSION", "default", "defineWorker", "frameChannel", "mailbox", "mpmc"]);
  h.destroy();
});

test("id registry keyed by (id, role): producer and consumer id 0 coexist", T, () => {
  const [a] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  const p = mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 });
  const c = mailbox(a, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: () => {} });
  assert.throws(() => mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 }), ERR);
  assert.throws(() => mailbox(a, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: () => {} }), ERR);
  // dispose frees only that (id, role); the other role keeps working
  p.dispose();
  assert.equal(p.push([1], 0), 4);
  const p2 = mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 });
  // B3a: no consumer answers this producer (its offer goes to the other end),
  // so it stays pre-verdict with credit 0 and push is FULL, not OK.
  assert.equal(p2.push([2], 0), 1);
  assert.throws(() => mailbox(a, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: () => {} }), ERR);
  assert.equal(c.drain(), 0); // c still live (no throw), nothing addressed to it
  c.dispose();
  mailbox(a, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: () => {} });
});

test("two-way pair: producer+consumer id 0 on each side, no cross-talk", T, () => {
  const [a, b] = syncPair(true);
  const cfg = { capacity: 8, words: 1 };
  const gotA = [], gotB = [];
  const pA = mailbox(a, cfg, { role: "producer", mode: "shared", id: 0 });
  const cA = mailbox(a, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: (x, o) => gotA.push(x[o]) });
  const cB = mailbox(b, cfg, { role: "consumer", mode: "shared", id: 0, onRecord: (x, o) => gotB.push(x[o]) });
  const pB = mailbox(b, cfg, { role: "producer", mode: "shared", id: 0 });
  for (let v = 11; v <= 15; v++) assert.equal(pA.push([v], 0), 0);
  for (let v = 21; v <= 25; v++) assert.equal(pB.push([v], 0), 0);
  assert.equal(cB.drain(), 5);
  assert.equal(cA.drain(), 5);
  assert.deepEqual(gotB, [11, 12, 13, 14, 15]);
  assert.deepEqual(gotA, [21, 22, 23, 24, 25]);
});

// R4: ctx.mailbox round-trip with a real worker (review fix)
test("worker side: ctx.mailbox round-trip and statics (serialized _source)", T, async () => {
  const h = defineWorker((ctx) => {
    const got = [];
    const st = ["OK", "FULL", "SLAB_EXHAUSTED", "SLOT_TOO_SMALL", "RETIRED", "REJECTED"].map((k) => ctx.mailbox[k]);
    const c = ctx.mailbox({ capacity: 8, words: 2 }, { role: "consumer", mode: "shared", id: 3, onRecord: (v, o) => { got.push(v[o], v[o + 1]); } });
    const p = ctx.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "producer", mode: "shared", id: 3 });
    ctx.on("go", () => {
      const n = c.drain();
      const r = [p.push(new Float64Array([0.5]), 0), p.push(new Float64Array([1.25]), 0)];
      ctx.post("res", { st, n, got, attached: c.attached, r });
    });
  });
  h.spawn();
  const back = [];
  const mc = h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", mode: "shared", id: 3, onRecord: (v, o) => { back.push(v[o]); } });
  const mp = h.mailbox({ capacity: 8, words: 2 }, { role: "producer", mode: "shared", id: 3 });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(mp.push(new Int32Array([7, 8]), 0), 0);
  assert.equal(mp.push(new Int32Array([9, 10]), 0), 0);
  const res = await new Promise((resolve) => { h.on("res", resolve); h.post("go", null); });
  assert.deepEqual(res, { st: [0, 1, 2, 3, 4, 5], n: 2, got: [7, 8, 9, 10], attached: true, r: [0, 0] });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(mc.drain(), 2);
  assert.deepEqual(back, [0.5, 1.25]);
  mp.dispose(); mc.dispose(); h.destroy();
});

// order: copy before publish, ARMED re-loaded after the TAIL store (review fix)
test("push order: copy before TAIL store; ARMED loaded after it", () => {
  const [a, b] = syncPair(true);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const p = mailbox(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
  b.post("lw:mb:ack", { id: 0, gen: 1, delivered: 0, attached: true });   // B3a: switch to the SAB path
  assert.equal(p.attached, true);
  const i32 = new Int32Array(sab), orig = Atomics.notify; let tailSeen = -1, calls = 0;
  const src = { get 0() { tailSeen = Atomics.load(i32, 32); Atomics.store(i32, ARMED, 1); return 7; } };
  Atomics.notify = function () { calls++; return 0; };
  try { assert.equal(p.push(src, 0), 0); } finally { Atomics.notify = orig; }
  assert.equal(tailSeen, 0, "TAIL still unpublished during the copy");
  assert.equal(calls, 1, "ARMED set mid-push is seen by the post-store re-load");
});

// ---- round 2 ----

// Transport fake that counts live listeners per type and can throw once.
function countingTransport(opts) {
  const o = opts || {};
  const t = { _l: new Map(), postThrows: o.postThrows || 0, onThrows: o.onThrows || 0, posts: [] };
  t.count = (type) => (t._l.get(type) ? t._l.get(type).size : 0);
  t.on = (type, fn) => {
    if (t.onThrows > 0) { t.onThrows--; throw new Error("on boom"); }
    let s = t._l.get(type); if (!s) { s = new Set(); t._l.set(type, s); }
    s.add(fn);
    return () => s.delete(fn);
  };
  t.post = (type, data) => {
    if (t.postThrows > 0) { t.postThrows--; throw new Error("post boom"); }
    t.posts.push(type);
  };
  return t;
}

test("R1: post() throwing once rolls back registry and listeners (both roles)", T, () => {
  const cfg = { capacity: 4, words: 1 };
  const roles = [
    ["producer", "lw:mb:hello", {}],
    ["consumer", "lw:mb:sab", { onRecord: () => {} }],
  ];
  for (const [role, type, extra] of roles) {
    const t = countingTransport({ postThrows: 1 });
    const o = { role, mode: "shared", id: 5, ...extra };
    assert.throws(() => mailbox(t, cfg, o), /post boom/, role);
    assert.equal(t.count(type), 0, role + " listener left behind");
    const m = mailbox(t, cfg, o); // same id and role must be free again
    assert.ok(m, role);
    m.dispose();
  }
});

test("R1: on() throwing once rolls back the registry (both roles)", T, () => {
  const cfg = { capacity: 4, words: 1 };
  for (const [role, extra] of [["producer", {}], ["consumer", { onRecord: () => {} }]]) {
    const t = countingTransport({ onThrows: 1 });
    const o = { role, mode: "shared", id: 5, ...extra };
    assert.throws(() => mailbox(t, cfg, o), /on boom/, role);
    assert.equal(t.count("lw:mb:hello") + t.count("lw:mb:sab"), 0, role);
    assert.ok(mailbox(t, cfg, o), role);
  }
});

test("R2: inherited layout/options keys are rejected (own keys only)", T, () => {
  const [a] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  Object.prototype.type = "f64";
  try {
    assert.throws(() => mailbox(a, cfg, { role: "producer", mode: "shared", id: 40 }), /inherited/);
  } finally { delete Object.prototype.type; }
  Object.prototype.mode = "shared";
  try {
    assert.throws(() => mailbox(a, cfg, { role: "producer", id: 41 }), /inherited/);
  } finally { delete Object.prototype.mode; }
  // control: after cleanup the same calls are fine
  assert.ok(mailbox(a, cfg, { role: "producer", mode: "shared", id: 40 }));
});

test("T3: id range [0, 2^30 - 1]; per-role coexistence; duplicate throws", T, () => {
  const [a] = syncPair(true);
  const cfg = { capacity: 4, words: 1 };
  const mk = (role, id) => mailbox(a, cfg, { role, mode: "shared", id, ...(role === "consumer" ? { onRecord: () => {} } : {}) });
  assert.ok(mk("producer", 2 ** 30 - 1));
  for (const bad of [2 ** 30, -1, 1.5, "1"]) {
    assert.throws(() => mk("producer", bad), ERR, String(bad));
  }
  assert.ok(mk("producer", 7));
  assert.ok(mk("consumer", 7)); // same id, other role
  assert.throws(() => mk("producer", 7), /already live/);
  assert.throws(() => mk("consumer", 7), /already live/);
});

test("T4: drain fails closed on TAIL outside [HEAD, HEAD + CAP]", T, () => {
  for (const delta of ["over", "under"]) {
    const r = rig({ capacity: 4, words: 1 });
    r.prod.push([1], 0);
    assert.equal(r.cons.drain(), 1);
    const head = Atomics.load(r.i32, HEAD);
    Atomics.store(r.i32, TAIL, delta === "over" ? head + 4 + 1 : head - 1);
    r.recs.length = 0;
    assert.equal(r.cons.drain(), 0, delta);
    assert.equal(r.recs.length, 0, delta + " onRecord called");
    assert.equal(r.cons.attached, false, delta);
    assert.equal(Atomics.load(r.i32, STATE), 1, delta);
    assert.equal(r.cons.drain(), 0, delta + " later drain");
    assert.equal(Atomics.load(r.i32, HEAD), head, delta + " HEAD moved");
    const again = () => mailbox(r.b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
    assert.throws(again, /already live/, delta + " registry kept until dispose");
    r.cons.dispose();
    assert.ok(again(), delta + " id free after dispose");
  }
});

test("T4 control: TAIL = HEAD + CAP after CAP real pushes delivers CAP records", T, () => {
  const r = rig({ capacity: 4, words: 1 });
  for (let i = 0; i < 4; i++) assert.equal(r.prod.push([i], 0), 0);
  assert.equal(Atomics.load(r.i32, TAIL) - Atomics.load(r.i32, HEAD), 4);
  assert.equal(r.cons.drain(), 4);
  assert.equal(r.cons.attached, true);
  assert.equal(Atomics.load(r.i32, STATE), 0);
});

test("dispose() inside onRecord stops the drain after that record", T, () => {
  const [a, b] = syncPair(true);
  const cfg = { capacity: 8, words: 1 };
  const prod = mailbox(a, cfg, { role: "producer", mode: "shared" });
  const seen = []; let cons;
  cons = mailbox(b, cfg, { role: "consumer", mode: "shared", onRecord: (x, o) => { seen.push(x[o]); if (x[o] === 2) cons.dispose(); } });
  for (let i = 1; i <= 5; i++) prod.push([i], 0);
  assert.equal(cons.drain(), 2);
  assert.deepEqual(seen, [1, 2]);
  assert.equal(cons.drain(), 0);
  assert.deepEqual(seen, [1, 2]);
});

test("R1: producer post() throwing after a sync delivery retires STATE", T, () => {
  const [a, b] = syncPair(true);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const post0 = a.post.bind(a);
  a.post = (t, d) => { post0(t, d); throw new Error("post boom"); };
  assert.throws(() => mailbox(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" }), /post boom/);
  assert.equal(Atomics.load(new Int32Array(sab), STATE), 1);
});

test("R1: a transport that replays lw:mb:sab inside on() attaches cleanly", T, () => {
  const [a, b] = syncPair(true);
  let msg = null; b.on("lw:mb:sab", (m) => { msg = m; });
  mailbox(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
  const on0 = b.on.bind(b);
  b.on = (t, fn) => { const off = on0(t, fn); if (t === "lw:mb:sab") fn(msg); return off; };
  const c = mailbox(b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
  assert.equal(c.attached, true);
  assert.equal(b._t.get("lw:mb:sab").size, 2, "PR-1: the capture listener and the consumer's permanent one");
});

test("R1: on() returning a non-function throws and rolls back (both roles)", T, () => {
  for (const role of ["producer", "consumer"]) {
    const [a, b] = syncPair(true);
    const opts = { role, mode: "shared", ...(role === "consumer" ? { onRecord() {} } : {}) };
    const on0 = a.on.bind(a);
    a.on = (t, fn) => { on0(t, fn); return undefined; };
    assert.throws(() => mailbox(a, { capacity: 4, words: 1 }, opts), ERR, role);
    let posts = 0; b.on("lw:mb:sab", () => { posts++; });
    for (const s of a._t.values()) s.forEach((f) => f({ id: 0 }));
    assert.equal(posts, 0, role + ": a stranded listener is inert");
    a.on = on0;
    assert.ok(mailbox(a, { capacity: 4, words: 1 }, opts), role + ": id reusable");
  }
});

test("R1: a consumer whose on() installs then throws is disposed (handler inert)", T, () => {
  const [, b] = syncPair(true);
  const on0 = b.on.bind(b);
  b.on = (t, fn) => { on0(t, fn); if (t === "lw:mb:sab") throw new Error("on boom"); return () => {}; };
  assert.throws(() => mailbox(b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} }), /on boom/);
  const fns = [...b._t.get("lw:mb:sab")];
  assert.equal(fns.length, 1, "the unreachable listener is still installed");
  let reads = 0;
  const m = { get id() { reads++; return "x"; } };
  fns.forEach((f) => f(m));
  assert.equal(reads, 0, "a disposed handler short-circuits before reading m.id");
});

// ===========================================================================
// E6: a throwing off() is called once and frees the id
// (from .handoff/e6/spec.md ASSERTIONS A1-A6; each fails on the pre-E6 build)
// ===========================================================================

const CFG6 = { capacity: 4, words: 1 };
// A real producer on a throwaway pair yields a valid lw:mb:sab message.
function validSabMsg() {
  const [a, b] = syncPair(true);
  let msg = null; b.on("lw:mb:sab", (m) => { msg = m; });
  mailbox(a, CFG6, { role: "producer", mode: "shared" });
  return msg;
}
// Fake transport: records handlers, hands out the throwing off.
function fake6(hooks) {
  const t = {
    offCalls: 0, onRet: 0, h: new Map(),
    post(type, d) { if (hooks && hooks.post) hooks.post(type, d); },
    on(type, fn) {
      if (hooks && hooks.on) hooks.on(type, fn);
      t.h.set(type, fn);
      t.onRet++;   // B3a: every on() that returned must have its off() run exactly once
      return () => { t.offCalls++; throw new Error("off-boom"); };
    },
  };
  return t;
}
const cons6 = (t) => mailbox(t, CFG6, { role: "consumer", mode: "shared", onRecord() {} });
const prod6 = (t) => mailbox(t, CFG6, { role: "producer", mode: "shared" });
// The id is free iff a new lane of the role constructs on the same transport.
function freeAfter6(t, role) {
  t.post = () => {}; t.on = () => () => {};
  assert.ok(role === "consumer" ? cons6(t) : prod6(t), role + ": id freed");
}

test("E6 A1: consumer dispose() throws off once; second is a no-op; id freed", T, () => {
  const t = fake6();
  const c = cons6(t);
  assert.equal(t.onRet, 2, "consumer installs sab + rec");
  assert.throws(() => c.dispose(), /off-boom/);
  assert.doesNotThrow(() => c.dispose());
  assert.equal(t.offCalls, 2, "both offs ran, once each (first throw rethrown after all ran)");
  freeAfter6(t, "consumer");
});

test("E6 A2: consumer ctor, post throws: post-boom wins, off once, id freed", T, () => {
  const t = fake6({ post(type) { if (type === "lw:mb:hello") throw new Error("post-boom"); } });
  assert.throws(() => cons6(t), /post-boom/);
  assert.equal(t.onRet, 2);
  assert.equal(t.offCalls, 2, "every installed off ran once; their throws are dropped");
  freeAfter6(t, "consumer");
});

test("E6 A3: consumer replay detach throws off-boom; off once; id freed", T, () => {
  const msg = validSabMsg();
  const t = fake6({ on(type, fn) { if (type === "lw:mb:sab") fn(msg); } });
  // PR-1: the sab listener is permanent, so the replay inside on() detaches nothing and the constructor does not throw.
  const c = cons6(t);
  assert.equal(t.onRet, 2, "sab + rec installed");
  assert.equal(t.offCalls, 0, "no off() ran at the verdict");
  assert.equal(c.attached, true);
  assert.throws(() => c.dispose(), /off-boom/);
  assert.equal(t.offCalls, 2, "dispose runs both offs, once each");
  freeAfter6(t, "consumer");
});

test("E6 A4: consumer listener detach throws; attached; dispose does not re-call off", T, () => {
  const msg = validSabMsg();
  const t = fake6();
  const c = cons6(t);
  assert.doesNotThrow(() => t.h.get("lw:mb:sab")(msg));   // PR-1: the verdict detaches nothing
  assert.equal(c.attached, true);
  assert.equal(t.offCalls, 0);
  // PR-1: dispose runs both offs, once each; the first throw is rethrown after both ran.
  assert.throws(() => c.dispose(), /off-boom/);
  assert.equal(t.offCalls, 2, "sab off once; rec off once");
  assert.doesNotThrow(() => c.dispose());
  assert.equal(t.offCalls, 2);
  freeAfter6(t, "consumer");
});

test("E6 A5: producer ctor, post throws: post-boom wins, off once, id freed", T, () => {
  const t = fake6({ post(type) { if (type === "lw:mb:sab") throw new Error("post-boom"); } });
  assert.throws(() => prod6(t), /post-boom/);
  assert.equal(t.onRet, 4, "producer installs hello + ack + nak + bye (B3b-2, C-52)");
  assert.equal(t.offCalls, 4);
  freeAfter6(t, "producer");
});

test("E6 A6: producer dispose() throws off once; second no-op; push RETIRED; id freed", T, () => {
  const t = fake6();
  const p = prod6(t);
  assert.equal(t.onRet, 4);   // hello + ack + nak + bye (B3b-2, C-52)
  assert.throws(() => p.dispose(), /off-boom/);
  assert.doesNotThrow(() => p.dispose());
  assert.equal(t.offCalls, 4);
  assert.equal(p.push([1], 0), 4);
  freeAfter6(t, "producer");
});


test("E6 A7: teardown runs before a throwing off(); the listener it leaves is inert", T, () => {
  for (const viaCtor of [true, false]) {
    let meta = null, atOff;
    const t = fake6({ post(type, d) {
      if (type !== "lw:mb:sab") return;
      if (meta !== null) throw new Error("posted after teardown");
      meta = d; if (viaCtor) throw new Error("post-boom");
    } });
    const on6 = t.on;
    t.on = (type, fn) => { const off = on6(type, fn); return () => { atOff = meta.sab; off(); }; };
    if (viaCtor) assert.throws(() => prod6(t), /post-boom/);
    else assert.throws(() => prod6(t).dispose(), /off-boom/);
    assert.equal(atOff, null, "SAB unpinned before off() runs");
    t.h.get("lw:mb:hello")({ id: 0 });   // a retired producer's listener never re-posts
  }
  const t = fake6();
  const c = cons6(t);
  assert.throws(() => c.dispose(), /off-boom/);
  t.h.get("lw:mb:sab")(validSabMsg());
  assert.equal(c.attached, false, "a disposed consumer's leftover listener stays inert");
});

// ===========================================================================
// B3a: fallback ring, credit, ack / nak, FBN switch, verdict latch
// (from .handoff/b3/plan.md ASSERTIONS A1-A6 + AD4; each fails on the a3e6a3c
// build: HEAD throws on mode auto / transfer and never posts ack / nak / rec)
// ===========================================================================

// Sync pair whose deliveries of the listed message types are queued until
// release(type). Everything else is delivered synchronously, like syncPair.
function heldPair(holdTypes) {
  const hold = new Set(holdTypes), q = [];
  const mk = () => ({
    _t: new Map(), other: null,
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
    post(type, data) {
      if (hold.has(type)) { q.push({ type, to: this.other, data }); return; }
      const s = this.other._t.get(type); if (s) s.forEach((f) => f(data));
    },
  });
  const a = mk(), b = mk(); a.other = b; b.other = a;
  return {
    a, b,
    pending: (type) => q.filter((e) => e.type === type).map((e) => e.data),
    release(type) {
      hold.delete(type);
      const mine = [];
      for (let i = q.length - 1; i >= 0; i--) if (q[i].type === type) mine.unshift(q.splice(i, 1)[0]);
      for (const e of mine) { const s = e.to._t.get(type); if (s) s.forEach((f) => f(e.data)); }
    },
  };
}
const isReply = (e) => e.type === "lw:mb:ack" || e.type === "lw:mb:nak";
const sumMbListeners = (t) => { let n = 0; for (const [k, v] of t._t) if (k.startsWith("lw:mb:")) n += v.size; return n; };

test("B3a A1: transfer lane, credit window of CAP, one ack after drain", T, () => {
  const CAP = 4, W = 2, cfg = { capacity: CAP, words: W };
  const [a, b] = syncPair(true);
  const aLog = tap(a), bLog = tap(b);
  const prod = mailbox(a, cfg, { role: "producer", mode: "transfer" });
  assert.equal(prod.push([1, 10], 0), 1, "no consumer yet: credit 0 -> FULL");
  const got = [];
  const cons = mailbox(b, cfg, { role: "consumer", mode: "transfer", onRecord: (x, o) => got.push([x[o], x[o + 1]]) });
  for (let i = 1; i <= CAP; i++) assert.equal(prod.push([i, i * 10], 0), 0, "push " + i);
  assert.equal(prod.push([99, 99], 0), 1, "5th push: credit exhausted");
  // rec messages: fields exactly {id, v}, v a lane-type typed array of length W
  const recs = aLog.filter((e) => e.type === "lw:mb:rec");
  assert.equal(recs.length, CAP);
  recs.forEach((e, i) => {
    assert.deepEqual(Object.keys(e.data).sort(), ["gen", "id", "v"]);   // PR-1: a rec carries the producer's gen
    assert.equal(e.data.id, 0);
    assert.equal(e.data.gen, 1);
    assert.ok(e.data.v instanceof Int32Array);
    assert.deepEqual(Array.from(e.data.v), [i + 1, (i + 1) * 10]);
  });
  assert.equal(bLog.filter((e) => e.type === "lw:mb:ack").length, 0, "no ack before the drain");
  assert.equal(cons.drain(), CAP);
  assert.deepEqual(got, [[1, 10], [2, 20], [3, 30], [4, 40]]);
  const acks = bLog.filter((e) => e.type === "lw:mb:ack");
  assert.deepEqual(acks.map((e) => e.data), [{ id: 0, gen: 1, delivered: CAP, attached: false }]);
  // AD4: a transfer-mode consumer naks the (sab-less) offer with why 6
  assert.deepEqual(bLog.filter((e) => e.type === "lw:mb:nak").map((e) => e.data), [{ id: 0, gen: 1, why: 6 }]);
  for (let i = 5; i <= 8; i++) assert.equal(prod.push([i, i * 10], 0), 0, "credit returned: push " + i);
  assert.equal(cons.drain(), CAP);
  assert.deepEqual(got.slice(4), [[5, 50], [6, 60], [7, 70], [8, 80]]);
  assert.equal(prod.mode, "transfer");
  assert.equal(prod.attached, false);
  assert.equal(cons.attached, false);
});

test("B3a A2: FBN keeps pre-verdict fallback records ahead of SAB records", T, () => {
  const hp = heldPair(["lw:mb:rec", "lw:mb:ack"]);
  let sab = null; hp.b.on("lw:mb:sab", (m) => { if (m.sab) sab = m.sab; });
  const cfg = { capacity: 8, words: 1 };
  const prod = mailbox(hp.a, cfg, { role: "producer", mode: "shared" });
  const got = [];
  const cons = mailbox(hp.b, cfg, { role: "consumer", mode: "shared", onRecord: (x, o) => got.push(x[o]) });
  for (let i = 1; i <= 3; i++) assert.equal(prod.push([i], 0), 0, "pre-verdict push " + i);   // fallback, held
  assert.equal(hp.pending("lw:mb:ack").length, 1, "the attach verdict is still in flight");
  hp.release("lw:mb:ack");                                                                    // verdict: attached
  for (let i = 4; i <= 5; i++) assert.equal(prod.push([i], 0), 0, "SAB push " + i);
  assert.ok(sab, "sab captured");
  const i32 = new Int32Array(sab);
  assert.equal(Atomics.load(i32, FBN), 3, "FBN = fallback records accepted before the switch");
  assert.equal(Atomics.load(i32, TAIL) - Atomics.load(i32, HEAD), 2, "2 records on the SAB");
  assert.equal(cons.drain(), 0, "SAB must not be read while 3 earlier records are held back");
  assert.deepEqual(got, []);
  hp.release("lw:mb:rec");
  assert.equal(cons.drain(), 5);
  assert.deepEqual(got, [1, 2, 3, 4, 5]);
  assert.equal(cons.drain(), 0);
  assert.equal(prod.attached, true);
  assert.equal(cons.attached, true);
});

test("B3a A3: offers get exactly one ack or nak with the reason of the first failing field", T, () => {
  const cfg = { capacity: 4, words: 2 };
  const size = 384 + r128(4 * 2 * 4) + 128;   // layout table, i32
  const mk = (mut, sz = size, Ctor = SharedArrayBuffer) => {
    const s = new Ctor(sz), v = new Int32Array(s);
    v[GEN] = 1; v[CAPW] = 4; v[WW] = 2; v[TYPEW] = 0;
    mut(v); return s;
  };
  const none = () => {};
  // [name, message, expected why]; order of precedence 6, 1, 2, 3, 4, then 5
  const cases = [
    ["plain ArrayBuffer", { id: 0, gen: 1, sab: mk(none, size, ArrayBuffer) }, 6],
    ["byteLength + 128", { id: 0, gen: 1, sab: mk(none, size + 128) }, 1],
    ["SLOTS != 0", { id: 0, gen: 1, sab: mk((v) => { v[SLOTS] = 1; }) }, 1],
    ["SLOT_BYTES != 0", { id: 0, gen: 1, sab: mk((v) => { v[SLOT_BYTES] = 8; }) }, 1],
    ["CAP 8", { id: 0, gen: 1, sab: mk((v) => { v[CAPW] = 8; }) }, 2],
    ["W 3", { id: 0, gen: 1, sab: mk((v) => { v[WW] = 3; }) }, 3],
    ["TYPE 1", { id: 0, gen: 1, sab: mk((v) => { v[TYPEW] = 1; }) }, 4],
    ["gen + 1", { id: 0, gen: 2, sab: mk(none) }, 5],
    ["plain AB beats every other failure", { id: 0, gen: 2, sab: mk((v) => { v[CAPW] = 8; }, size + 128, ArrayBuffer) }, 6],
    ["byteLength beats CAP", { id: 0, gen: 1, sab: mk((v) => { v[CAPW] = 8; }, size + 128) }, 1],
    ["CAP beats W", { id: 0, gen: 1, sab: mk((v) => { v[CAPW] = 8; v[WW] = 3; }) }, 2],
    ["W beats TYPE", { id: 0, gen: 1, sab: mk((v) => { v[WW] = 3; v[TYPEW] = 1; }) }, 3],
    ["TYPE beats gen", { id: 0, gen: 2, sab: mk((v) => { v[TYPEW] = 1; }) }, 4],
  ];
  for (const [name, msg, why] of cases) {   // one consumer per case: the verdict latches
    const [a, b] = syncPair(true), log = tap(b);
    const cons = mailbox(b, cfg, { role: "consumer", mode: "shared", onRecord() {} });
    const base = log.length;
    a.post("lw:mb:sab", msg);
    const replies = log.slice(base).filter(isReply);
    assert.deepEqual(replies.map((e) => [e.type, e.data]), [["lw:mb:nak", { id: 0, gen: msg.gen, why }]], name);
    assert.equal(cons.attached, false, name);
    a.post("lw:mb:sab", { id: 0, gen: 1, sab: mk(none) });   // latch: a later (valid) offer is ignored
    assert.equal(log.slice(base).filter(isReply).length, 1, name + ": no reply after the verdict");
    assert.equal(cons.attached, false, name + ": latched");
  }
  // STATE 1 is ignored with no reply and does not use up the verdict; a valid offer then acks once.
  const [a, b] = syncPair(true), log = tap(b);
  const cons = mailbox(b, cfg, { role: "consumer", mode: "shared", onRecord() {} });
  const base = log.length;
  a.post("lw:mb:sab", { id: 0, gen: 1, sab: mk((v) => { v[STATE] = 1; }) });
  assert.equal(log.slice(base).filter(isReply).length, 0, "STATE 1: no reply");
  assert.equal(cons.attached, false);
  a.post("lw:mb:sab", { id: 0, gen: 1, sab: mk(none) });
  assert.deepEqual(log.slice(base).filter(isReply).map((e) => [e.type, e.data]),
    [["lw:mb:ack", { id: 0, gen: 1, delivered: 0, attached: true }]]);
  assert.equal(cons.attached, true);
  a.post("lw:mb:sab", { id: 0, gen: 1, sab: mk((v) => { v[CAPW] = 8; }) });
  assert.equal(log.slice(base).filter(isReply).length, 1, "no second verdict");
  assert.equal(cons.attached, true);
});

// The handshake is OK iff the producer saw a nak and nothing after it was FULL (1).
function handshakeOk(tr) {
  return tr.nakSeen === true && tr.outcomes.slice(tr.nakIdx).indexOf(1) < 0;
}
// Producer cap 4, consumer cap 8: the consumer naks the offer with why 2. The nak is held,
// so two records are accepted pre-verdict (window opened by the consumer's hello).
function nakRun(mode) {
  const hp = heldPair(["lw:mb:nak"]);
  const prod = mailbox(hp.a, { capacity: 4, words: 1 }, { role: "producer", mode });
  const got = [];
  const cons = mailbox(hp.b, { capacity: 8, words: 1 }, { role: "consumer", mode, onRecord: (x, o) => got.push(x[o]) });
  const tr = { outcomes: [], nakSeen: false, nakIdx: -1 };
  assert.deepEqual(hp.pending("lw:mb:nak"), [{ id: 0, gen: 1, why: 2 }]);
  tr.outcomes.push(prod.push([1], 0), prod.push([2], 0));
  hp.release("lw:mb:nak");
  tr.nakSeen = true; tr.nakIdx = tr.outcomes.length;
  return { hp, prod, cons, got, tr };
}

test("B3a A4: a nak ends the SAB attempt: shared -> REJECTED, auto -> transfer, never FULL forever", T, () => {
  // shared: the 2 pre-verdict records still arrive; every later push is REJECTED (5)
  const s = nakRun("shared");
  const after = [s.prod.push([5], 0), s.prod.push([5], 0), s.prod.push([5], 0)];
  assert.deepEqual(after, [5, 5, 5]);
  const accepted = s.tr.outcomes.filter((o) => o === 0).length;
  assert.equal(accepted, 2);
  assert.equal(s.cons.drain(), 2, "delivered === accepted");
  assert.deepEqual(s.got, [1, 2]);
  assert.equal(s.prod.mode, "shared");
  assert.equal(s.prod.attached, false);
  // auto: settles on "transfer" and keeps flowing through the credit window
  const u = nakRun("auto");
  assert.equal(u.prod.mode, "transfer");
  assert.equal(u.cons.mode, "transfer");
  assert.equal(u.prod.attached, false);
  assert.equal(u.cons.drain(), 2);   // ASSUMED: pre-verdict records drained first so credit is back to CAP
  const CAP = 4, seq = [];
  for (let c = 0; c < 3; c++) {
    for (let k = 0; k < CAP; k++) { const v = 100 + c * CAP + k; seq.push(v); u.tr.outcomes.push(u.prod.push([v], 0)); }
    assert.equal(u.cons.drain(), CAP);
  }
  const post = u.tr.outcomes.slice(u.tr.nakIdx);
  assert.equal(post.length, 3 * CAP);
  assert.ok(post.every((o) => o === 0), "0 FULL and never REJECTED after the nak: " + post);
  assert.deepEqual(u.got, [1, 2].concat(seq));
  assert.equal(handshakeOk(u.tr), true);
  assert.equal(handshakeOk(s.tr), true);
  // C11 control: the old trace (CAP accepted, then FULL, no nak ever seen) must fail the predicate.
  const hp = heldPair(["lw:mb:nak"]);   // never released: the producer never sees the nak
  const prod = mailbox(hp.a, { capacity: 4, words: 1 }, { role: "producer", mode: "auto" });
  mailbox(hp.b, { capacity: 8, words: 1 }, { role: "consumer", mode: "auto", onRecord() {} });
  const old = { outcomes: [], nakSeen: false, nakIdx: -1 };
  for (let i = 0; i < 5; i++) old.outcomes.push(prod.push([i], 0));
  assert.deepEqual(old.outcomes, [0, 0, 0, 0, 1]);
  assert.equal(handshakeOk(old), false, "no nak: handshakeOk rejects the old trace");
  assert.equal(handshakeOk({ outcomes: [0, 0, 0, 0, 1], nakSeen: false, nakIdx: -1 }), false);
  assert.equal(handshakeOk({ outcomes: [0, 1, 0], nakSeen: true, nakIdx: 1 }), false, "FULL after the nak also fails");
});

test("B3a A5: corrupt TAIL kills the lane; the stale offer listener stays inert and no off() runs", T, () => {
  const msg = validSabMsg();
  const posts = [];
  const t = fake6({ post(type, d) { posts.push({ type, data: d }); } });
  const c = cons6(t);
  assert.doesNotThrow(() => t.h.get("lw:mb:sab")(msg));   // attach; PR-1: no off() runs at the verdict
  assert.equal(c.attached, true);
  const i32 = new Int32Array(msg.sab);
  Atomics.store(i32, TAIL, (Atomics.load(i32, HEAD) + CFG6.capacity + 1) | 0);
  assert.equal(c.drain(), 0);
  assert.equal(c.attached, false);
  const before = posts.filter(isReply).length;
  const fresh = validSabMsg();
  assert.doesNotThrow(() => t.h.get("lw:mb:sab")(fresh));
  assert.equal(c.attached, false, "the leftover listener must not re-attach");
  assert.equal(c.drain(), 0);
  assert.equal(posts.filter(isReply).length, before, "0 acks / naks for the fresh offer");
  assert.equal(t.offCalls, 0, "PR-1: no off() ran at all");
});

test("B3a A6: transfer / auto-attached / auto-naked pairs leave no listener or registry entry", T, async (t) => {
  const { tracker } = makeTracker();
  const CYCLES = 64, kinds = ["transfer", "auto-attached", "auto-naked"];
  function cycle(kind) {
    const [a, b] = syncPair(true);
    const mode = kind === "transfer" ? "transfer" : "auto";
    const cfgP = { capacity: 4, words: 1 }, cfgC = kind === "auto-naked" ? { capacity: 8, words: 1 } : cfgP;
    const prod = mailbox(a, cfgP, { role: "producer", mode });
    let n = 0;
    const cons = mailbox(b, cfgC, { role: "consumer", mode, onRecord() { n++; } });
    for (let i = 0; i < 3; i++) assert.equal(prod.push([i], 0), 0, kind);
    assert.equal(cons.drain(), 3, kind);
    assert.equal(n, 3, kind);
    if (kind === "auto-attached") { assert.equal(prod.mode, "shared"); assert.equal(cons.attached, true); }
    if (kind === "auto-naked") { assert.equal(prod.mode, "transfer"); assert.equal(cons.attached, false); }
    prod.dispose(); cons.dispose();
    assert.equal(sumMbListeners(a) + sumMbListeners(b), 0, kind + ": lw:mb:* listeners left");
    for (const t of [a, b]) assert.equal(t.__lwMb.producer.size + t.__lwMb.consumer.size, 0, kind + ": registry not empty");
    tracker.track(a, NOOP_CLEANUP, "pair-" + kind); tracker.track(b, NOOP_CLEANUP, "pair-" + kind);
    tracker.track(prod, NOOP_CLEANUP, "prod-" + kind); tracker.track(cons, NOOP_CLEANUP, "cons-" + kind);
  }
  for (let i = 0; i < CYCLES; i++) for (const k of kinds) cycle(k);
  // Keep-alive leg: a transport whose off() throws stays referenced, so its leftover listeners
  // are alive; the lane's fallback ring (tracked from inside onRecord) must still be collectable.
  const keep = [];
  for (let i = 0; i < 8; i++) {
    const ft = fake6(); keep.push(ft);
    let tracked = false;
    const c = mailbox(ft, CFG6, { role: "consumer", mode: "shared", onRecord(x) {
      if (!tracked) { tracked = true; tracker.track(x, NOOP_CLEANUP, "ring-" + i); }
    } });
    ft.h.get("lw:mb:rec")({ id: 0, v: new Int32Array([i]) });
    assert.equal(c.drain(), 1);
    assert.throws(() => c.dispose(), /off-boom/);
    assert.equal(c.drain(), 0);
  }
  if (typeof globalThis.gc === "function") {
    await settleAll();
    assert.equal(tracker.size(), 0, "tracked pairs / lanes / rings retained");
  } else {
    t.diagnostic("B3a A6: GC leg SKIPPED (needs node --expose-gc); the B3a A7n child-process test covers ring retention");
  }
  assert.equal(keep.length, 8, "the throwing-off transports stayed referenced through the GC leg");
});

// ===========================================================================
// B3a A7: guards the round-1 mutants slipped past (one scenario per test; each
// name says the guard it pins). Expected values are derived from the D4
// protocol text and AD4-AD6 in .handoff/b3/plan.md.
// ===========================================================================

// Lone consumer on b; a.post("lw:mb:rec", ...) spoofs the producer's records.
function lone(cfg, mode) {
  const [a, b] = syncPair(true), got = [];
  const W = cfg.words;
  const cons = mailbox(b, cfg, { role: "consumer", mode: mode || "transfer",
    onRecord: (x, o) => { const r = []; for (let k = 0; k < W; k++) r.push(x[o + k]); got.push(r); } });
  return { a, b, cons, got };
}
// Lone producer on a (mode as given); b.post spoofs the consumer's replies.
function loneProd(mode) {
  const [a, b] = syncPair(true), log = tap(a);
  return { a, b, log, prod: mailbox(a, CFG6, { role: "producer", mode }) };
}
const hello = (r) => r.b.post("lw:mb:hello", { id: 0 });
const nRec = (r) => r.log.filter((e) => e.type === "lw:mb:rec").length;

test("B3a A7a: a rec after the SAB latch (sw) kills the lane (drain 0 forever, detached)", T, () => {
  const [a, b] = syncPair(true), got = [];
  const prod = mailbox(a, CFG6, { role: "producer", mode: "shared" });
  const cons = mailbox(b, CFG6, { role: "consumer", mode: "shared", onRecord: (x, o) => got.push(x[o]) });
  assert.equal(prod.push([1], 0), 0);
  assert.equal(cons.drain(), 1, "SAB read: the switch is latched");
  a.post("lw:mb:rec", { id: 0, v: new Int32Array([7]) });
  assert.equal(prod.push([2], 0), 4);   // B3b-2: the kill posts a bye (C-50); the SAB producer is retired (it was 0 before)
  assert.equal(cons.drain(), 0);
  assert.equal(cons.attached, false);
  assert.equal(cons.drain(), 0);
  assert.deepEqual(got, [1]);
});

test("B3a A7b: the (CAP+1)th rec without a drain kills the lane (fallback ring overflow)", T, () => {
  const ok = lone(CFG6);   // control: exactly CAP records are fine
  for (let i = 1; i <= 4; i++) ok.a.post("lw:mb:rec", { id: 0, v: new Int32Array([i]) });
  assert.equal(ok.cons.drain(), 4);
  assert.deepEqual(ok.got, [[1], [2], [3], [4]]);
  const r = lone(CFG6);
  for (let i = 1; i <= 5; i++) r.a.post("lw:mb:rec", { id: 0, v: new Int32Array([i]) });
  assert.equal(r.cons.drain(), 0);
  assert.equal(r.cons.attached, false);
  r.a.post("lw:mb:rec", { id: 0, v: new Int32Array([6]) });
  assert.equal(r.cons.drain(), 0, "dead for good");
  assert.deepEqual(r.got, []);
});

test("B3a A7c: a rec of the wrong container type kills the lane", T, () => {
  const bad = [
    [{ capacity: 4, words: 1 }, new Float64Array([5])],
    [{ capacity: 4, words: 1 }, [5]],
    [{ capacity: 4, words: 1 }, new Uint32Array([5])],
    [{ capacity: 4, words: 1, type: "f64" }, new Int32Array([5])],
    [{ capacity: 4, words: 1, type: "f64" }, [5]],
  ];
  for (const [cfg, v] of bad) {
    const r = lone(cfg);
    r.a.post("lw:mb:rec", { id: 0, v });
    assert.equal(r.cons.drain(), 0, cfg.type + " / " + Object.prototype.toString.call(v));
    assert.deepEqual(r.got, []);
    assert.equal(r.cons.attached, false);
  }
  const f = lone({ capacity: 4, words: 1, type: "f64" });   // control: the right type is accepted
  f.a.post("lw:mb:rec", { id: 0, v: new Float64Array([0.5]) });
  assert.equal(f.cons.drain(), 1);
  assert.deepEqual(f.got, [[0.5]]);
});

test("B3a A7d: a rec whose length is not W kills the lane", T, () => {
  for (const len of [0, 1, 3]) {
    const r = lone({ capacity: 4, words: 2 });
    r.a.post("lw:mb:rec", { id: 0, v: new Int32Array(len) });
    assert.equal(r.cons.drain(), 0, "length " + len);
    assert.deepEqual(r.got, []);
  }
  const r = lone({ capacity: 4, words: 2 });   // control: length W
  r.a.post("lw:mb:rec", { id: 0, v: new Int32Array([3, 4]) });
  assert.equal(r.cons.drain(), 1);
  assert.deepEqual(r.got, [[3, 4]]);
});

// G5 (AD9): the ack carries the consumer's cumulative delivered count; the producer takes the
// delta d = (delivered - last) | 0 and accepts only d in [0, cap - credit]. A peer that still
// sends { credit } has no `delivered` and is ignored (fail closed).
test("B3a A7e (G5): a delivered count whose delta is outside [0, cap - credit] is ignored", T, () => {
  const ack = (r, delivered) => r.b.post("lw:mb:ack", { id: 0, gen: 1, delivered, attached: false });
  const fill = (r) => { const o = []; for (let i = 0; i < 6; i++) o.push(r.prod.push([i], 0)); return o; };
  const p = loneProd("transfer"); hello(p);
  assert.deepEqual(fill(p), [0, 0, 0, 0, 1, 1], "window of CAP = 4");
  ack(p, 5);
  assert.equal(p.prod.push([9], 0), 1, "delivered 5: d = 5 > cap - 0, ignored");
  ack(p, 4);   // d = 4 = cap - credit: accepted
  assert.deepEqual(fill(p), [0, 0, 0, 0, 1, 1], "delivered 4 refills the window");
  ack(p, 4);
  assert.equal(p.prod.push([9], 0), 1, "a second delivered 4: d = 0, adds nothing");
  ack(p, 3);
  assert.equal(p.prod.push([9], 0), 1, "a stale delivered 3: d = -1, ignored");
  p.b.post("lw:mb:ack", { id: 0, gen: 1, credit: 4, attached: false });
  assert.equal(p.prod.push([9], 0), 1, "the old { credit } field is ignored");
  for (const k of [NaN, 1.5, "4", Infinity, 1e10, 2 ** 31, null, 4n]) {
    const r = loneProd("transfer"); hello(r);
    assert.deepEqual(fill(r).slice(0, 4), [0, 0, 0, 0]);
    ack(r, k);
    assert.equal(r.prod.push([9], 0), 1, "delivered " + String(k) + " ignored");
  }
});

test("B3a A7f: ack / nak with gen 2 have no effect (no attach, no open, no credit, no verdict)", T, () => {
  const a1 = loneProd("auto");
  a1.b.post("lw:mb:ack", { id: 0, gen: 2, delivered: 0, attached: true });
  assert.equal(a1.prod.attached, false);
  assert.equal(a1.prod.mode, "auto");
  assert.equal(a1.prod.push([1], 0), 1, "a gen-2 ack does not open the window");
  hello(a1);
  assert.equal(a1.prod.push([1], 0), 0);
  assert.equal(a1.prod.push([2], 0), 0);
  a1.b.post("lw:mb:ack", { id: 0, gen: 2, delivered: 2, attached: false });
  const o = [a1.prod.push([3], 0), a1.prod.push([4], 0), a1.prod.push([5], 0)];
  assert.deepEqual(o, [0, 0, 1], "delivered 2 of the gen-2 ack was not added");
  assert.equal(a1.prod.attached, false);
  assert.equal(nRec(a1), 4);
  const n1 = loneProd("auto");
  n1.b.post("lw:mb:nak", { id: 0, gen: 2, why: 2 });
  assert.equal(n1.prod.mode, "auto", "a gen-2 nak: no switch to transfer");
  assert.equal(n1.prod.push([1], 0), 1, "a gen-2 nak does not open the window");
  const n2 = loneProd("shared");
  n2.b.post("lw:mb:nak", { id: 0, gen: 2, why: 2 });
  hello(n2);
  assert.equal(n2.prod.push([1], 0), 0, "a gen-2 nak does not reject a shared lane");
  assert.equal(n2.prod.mode, "shared");
});

test("B3a A7g: a nak after the attached ack is ignored (verdict latch)", T, () => {
  const [a, b] = syncPair(true), alog = tap(a), got = [];
  const prod = mailbox(a, CFG6, { role: "producer", mode: "auto" });
  const cons = mailbox(b, CFG6, { role: "consumer", mode: "auto", onRecord: (x, o) => got.push(x[o]) });
  assert.equal(prod.attached, true);
  b.post("lw:mb:nak", { id: 0, gen: 1, why: 2 });
  assert.equal(prod.attached, true);
  assert.equal(prod.mode, "shared");
  assert.equal(prod.push([5], 0), 0);
  assert.equal(alog.filter((e) => e.type === "lw:mb:rec").length, 0, "the record went through the SAB");
  assert.equal(cons.drain(), 1);
  assert.deepEqual(got, [5]);
  assert.equal(cons.attached, true);
});

test("B3a A7h: FBN below the delivered fallback count kills the lane; FBN equal reads the SAB", T, () => {
  // heldPair holds the acks, so the producer stays pre-verdict while the consumer attaches.
  function run(fbn) {
    const hp = heldPair(["lw:mb:ack"]), got = [];
    let sab = null; hp.b.on("lw:mb:sab", (m) => { if (m.sab) sab = m.sab; });
    const prod = mailbox(hp.a, CFG6, { role: "producer", mode: "shared" });
    const cons = mailbox(hp.b, CFG6, { role: "consumer", mode: "shared", onRecord: (x, o) => got.push(x[o]) });
    assert.equal(prod.push([1], 0), 0); assert.equal(prod.push([2], 0), 0);
    assert.equal(cons.drain(), 2, "two fallback records delivered");
    assert.equal(cons.attached, true);
    const i32 = new Int32Array(sab);
    i32[96] = 77;                       // payload slot 0 (byte 384)
    Atomics.store(i32, FBN, fbn);       // forged: what the producer claims it sent as fallback
    Atomics.store(i32, TAIL, 1);
    return { cons, got };
  }
  const dead = run(1);                  // (fbHead - FBN) = 1 > 0
  assert.equal(dead.cons.drain(), 0);
  assert.equal(dead.cons.attached, false);
  assert.equal(dead.cons.drain(), 0);
  assert.deepEqual(dead.got, [1, 2]);
  const ok = run(2);                    // control: equal -> the SAB record is delivered
  assert.equal(ok.cons.drain(), 1);
  assert.deepEqual(ok.got, [1, 2, 77]);
  const wait = run(3);                  // fewer delivered than FBN: wait, not dead
  assert.equal(wait.cons.drain(), 0);
  assert.equal(wait.cons.attached, true);
  assert.deepEqual(wait.got, [1, 2]);
});

test("B3a A7i: dispose / kill inside onRecord during a FALLBACK drain ends it (AD6 B1)", T, () => {
  for (const how of ["dispose", "kill"]) {
    const [a, b] = syncPair(true);
    const prod = mailbox(a, CFG6, { role: "producer", mode: "transfer" });
    const seen = []; let cons;
    cons = mailbox(b, CFG6, { role: "consumer", mode: "transfer", onRecord(x, o) {
      seen.push(x === null ? "null@" + o : x[o]);
      if (seen.length > 5) throw new Error("runaway drain");   // a broken engine would loop forever
      if (seen.length === 1) { if (how === "dispose") cons.dispose(); else a.post("lw:mb:rec", { id: 0, v: [1] }); }
    } });
    for (let i = 1; i <= 3; i++) assert.equal(prod.push([i], 0), 0);
    assert.equal(cons.drain(), 1, how + ": count so far");
    assert.equal(cons.drain(), 0, how);
    assert.equal(cons.drain(), 0, how);
    assert.deepEqual(seen, [1], how + ": never called again, never with a null view");
  }
});

function a7j(mb) {
  const [a, b] = syncPair(true);
  const prod = mb(a, CFG6, { role: "producer", mode: "transfer" });
  const p0 = b.post.bind(b), acks = []; let boom = 1;
  b.post = (type, d) => {
    if (type === "lw:mb:ack" && boom-- > 0) throw new Error("ack-boom");
    if (type === "lw:mb:ack") acks.push({ ...d });
    return p0(type, d);
  };
  let n = 0;
  const cons = mb(b, CFG6, { role: "consumer", mode: "transfer", onRecord() { n++; } });
  for (let i = 0; i < 4; i++) assert.equal(prod.push([i], 0), 0);
  assert.equal(prod.push([9], 0), 1);
  assert.throws(() => cons.drain(), /ack-boom/);
  assert.equal(n, 4, "all four delivered before the ack threw");
  assert.equal(prod.push([9], 0), 1, "no credit yet");
  assert.equal(cons.drain(), 0);
  assert.deepEqual(acks, [{ id: 0, gen: 1, delivered: 4, attached: false }], "the delivered count was posted");
  for (let i = 0; i < 4; i++) assert.equal(prod.push([i], 0), 0, "accepted again " + i);
  assert.equal(prod.push([9], 0), 1);
  assert.equal(cons.drain(), 4);
}
test("B3a A7j: a throwing ack post() in drain re-posts the delivered count on the next drain (AD6 B2)", T, () => {
  a7j(mailbox);
});

test("B3a A7k: a nak retires the producer's SAB (STATE 1) and drops meta.sab", T, () => {
  const [a, b] = syncPair(true);
  const cap = { msg: null };
  b.on("lw:mb:sab", (m) => { if (cap.msg === null) cap.msg = m; });
  const prod = mailbox(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
  assert.ok(cap.msg.sab instanceof SharedArrayBuffer);
  const i32 = new Int32Array(cap.msg.sab);
  assert.equal(Atomics.load(i32, STATE), 0, "live before the verdict");
  const cons = mailbox(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
  assert.equal(Atomics.load(i32, STATE), 1, "nak: STATE retired");
  assert.equal(cap.msg.sab, null, "the posted offer object no longer pins the SAB");
  assert.equal(prod.push([1], 0), 5);
  assert.equal(cons.attached, false);
});

test("B3a A7l: a hello after the verdict makes the producer post no new lw:mb:sab", T, () => {
  for (const cCap of [4, 8]) {   // 4: attached verdict; 8: nak verdict (CAP mismatch)
    const [a, b] = syncPair(true), alog = tap(a);
    mailbox(a, CFG6, { role: "producer", mode: "shared" });
    mailbox(b, { capacity: cCap, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
    const sabs = () => alog.filter((e) => e.type === "lw:mb:sab").length;
    assert.equal(sabs(), 2, "cap " + cCap + ": ctor offer + the re-offer for the consumer's first hello");
    b.post("lw:mb:hello", { id: 0 });
    b.post("lw:mb:hello", { id: 0 });
    assert.equal(sabs(), 2, "cap " + cCap + ": no offer after the verdict");
  }
});

test("B3a A7m: the ack of an attached consumer says attached: true", T, () => {
  const hp = heldPair(["lw:mb:sab"]), blog = tap(hp.b), got = [];
  const prod = mailbox(hp.a, CFG6, { role: "producer", mode: "shared" });
  const cons = mailbox(hp.b, CFG6, { role: "consumer", mode: "shared", onRecord: (x, o) => got.push(x[o]) });
  assert.equal(prod.push([1], 0), 0); assert.equal(prod.push([2], 0), 0);
  assert.equal(cons.drain(), 2);   // not attached yet: the offers are still held
  assert.equal(prod.push([3], 0), 0);
  hp.release("lw:mb:sab");         // verdict: attached (the second offer is ignored)
  assert.equal(cons.attached, true);
  assert.equal(prod.attached, true);
  assert.equal(cons.drain(), 1);   // one fallback record delivered after the attach
  assert.deepEqual(blog.filter((e) => e.type === "lw:mb:ack").map((e) => e.data), [
    { id: 0, gen: 1, delivered: 2, attached: false },
    { id: 0, gen: 1, delivered: 2, attached: true },
    { id: 0, gen: 1, delivered: 3, attached: true },
  ]);
  assert.equal(prod.push([4], 0), 0);
  assert.equal(cons.drain(), 1);
  assert.deepEqual(got, [1, 2, 3, 4]);
});

// o: a rec post() that throws gives its credit back
test("B3a A7o: a rec post() that throws does not consume credit", T, () => {
  const [a, b] = syncPair(true);
  const prod = mailbox(a, CFG6, { role: "producer", mode: "transfer" });
  const got = [];
  const cons = mailbox(b, CFG6, { role: "consumer", mode: "transfer", onRecord: (x, o) => got.push(x[o]) });
  const p0 = a.post.bind(a); let boom = 1;
  a.post = (type, d) => { if (type === "lw:mb:rec" && boom-- > 0) throw new Error("rec-boom"); return p0(type, d); };
  assert.throws(() => prod.push([0], 0), /rec-boom/);
  for (let i = 1; i <= 4; i++) assert.equal(prod.push([i], 0), 0, "push " + i);
  assert.equal(prod.push([9], 0), 1);
  assert.equal(cons.drain(), 4);
  assert.deepEqual(got, [1, 2, 3, 4], "the thrown record was not accepted");
});

test("B3a A7p (AD5): after ANY nak the consumer reports transfer and still delivers the fallback", T, () => {
  const bad = [["shared", "transfer"], ["auto", "transfer"]];
  for (const [cm, pm] of bad) {   // transfer producer: sab null -> why 6
    const [a, b] = syncPair(true), blog = tap(b), got = [];
    const prod = mailbox(a, CFG6, { role: "producer", mode: pm });
    const cons = mailbox(b, CFG6, { role: "consumer", mode: cm, onRecord: (x, o) => got.push(x[o]) });
    assert.deepEqual(blog.filter((e) => e.type === "lw:mb:nak").map((e) => e.data), [{ id: 0, gen: 1, why: 6 }], cm);
    assert.equal(cons.mode, "transfer", cm + " consumer after the nak");
    assert.equal(cons.attached, false);
    assert.equal(prod.push([1], 0), 0); assert.equal(prod.push([2], 0), 0);
    assert.equal(cons.drain(), 2);
    assert.deepEqual(got, [1, 2], cm + ": lossless");
  }
  // shared <-> shared with a CAP mismatch (why 2): consumer -> transfer, producer stays shared (REJECTED)
  const [a, b] = syncPair(true);
  const prod = mailbox(a, CFG6, { role: "producer", mode: "shared" });
  const cons = mailbox(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
  assert.equal(cons.mode, "transfer");
  assert.equal(prod.mode, "shared");
  assert.equal(prod.push([1], 0), 5);
});

// n: the ring is released on dispose. Only a GC probe can see it, and plain `npm test` has no
// --expose-gc, so the probe runs in a child node that has it. Control: an undisposed lane keeps it.
test("B3a A7n: dispose() drops the fallback ring (kept-alive throwing-off transport)", T, () => {
  const src = [
    'const { mailbox } = await import(process.argv[1]);',
    'const keep = [];',
    'async function probe(dispose) {',
    '  const h = new Map();',
    '  const t = { post() {}, on(type, fn) { h.set(type, fn); return () => { throw new Error("off-boom"); }; } };',
    '  keep.push(t, h);',
    '  let wr = null;',
    '  const c = mailbox(t, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord(x) { wr = new WeakRef(x); } });',
    '  h.get("lw:mb:rec")({ id: 0, v: new Int32Array([1]) });',
    '  if (c.drain() !== 1) throw new Error("drain");',
    '  if (dispose) { try { c.dispose(); } catch (e) {} }',
    '  for (let i = 0; i < 8; i++) { globalThis.gc(); await new Promise((r) => setTimeout(r, 5)); }',
    '  return wr.deref() !== undefined;',
    '}',
    'const disposedAlive = await probe(true), liveAlive = await probe(false);',
    'console.log(JSON.stringify({ disposedAlive, liveAlive, kept: keep.length }));',
  ].join("\n");
  const r = spawnSync(process.execPath, ["--expose-gc", "--input-type=module", "-e", src, pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "Worker.js")).href],
    { encoding: "utf8", timeout: 60000 });
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(JSON.parse(r.stdout.trim()), { disposedAlive: false, liveAlive: true, kept: 4 });
});

// A8: reviewer probes PA..PF (round 2), ported verbatim in substance. Mutants: nakNoOpen, prodDisposeGt0,
// recNoDeadCheck, killNoVd, r2AlwaysFbDrain, fbDrainDeadBreak. Reuses fake6 / heldPair / tap / CFG6 above.
test("B3a A8 PA: consumer-first: a nak opens the producer's window (transfer and auto)", T, () => {
  for (const [pm, cm, ccfg] of [["transfer", "transfer", CFG6], ["auto", "auto", { capacity: 8, words: 1 }]]) {
    const [a, b] = syncPair(true); let n = 0;
    const cons = mailbox(b, ccfg, { role: "consumer", mode: cm, onRecord() { n++; } });
    const prod = mailbox(a, CFG6, { role: "producer", mode: pm });
    assert.equal(prod.mode, "transfer", pm);
    const o = []; for (let i = 0; i < 5; i++) o.push(prod.push([i], 0));
    assert.deepEqual(o, [0, 0, 0, 0, 1], pm);
    assert.equal(cons.drain(), 4);
  }
});
test("B3a A8 PB: a REJECTED producer's dispose() frees the id and its listeners", T, () => {
  const [a, b] = syncPair(true);
  const prod = mailbox(a, CFG6, { role: "producer", mode: "shared" });
  mailbox(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
  assert.equal(prod.push([1], 0), 5);
  prod.dispose();
  for (const k of ["lw:mb:hello", "lw:mb:ack", "lw:mb:nak"]) assert.equal((a._t.get(k) || new Set()).size, 0, k);
  assert.equal(a.__lwMb.producer.size, 0);
  assert.doesNotThrow(() => mailbox(a, CFG6, { role: "producer", mode: "shared" }).dispose());
});
test("B3a A8 PC: a disposed / killed consumer's leftover rec listener never reads the message", T, () => {
  const ft = fake6();
  const c = mailbox(ft, CFG6, { role: "consumer", mode: "transfer", onRecord() {} });
  assert.throws(() => c.dispose(), /off-boom/);
  let reads = 0;
  ft.h.get("lw:mb:rec")({ get id() { reads++; return 0; }, v: new Int32Array([1]) });
  assert.equal(reads, 0, "dispose");
  const [a, b] = syncPair(true);
  const k = mailbox(b, CFG6, { role: "consumer", mode: "transfer", onRecord() {} });
  a.post("lw:mb:rec", { id: 0, v: [1] });   // malformed: kill
  a.post("lw:mb:rec", { get id() { reads++; return 0; }, v: new Int32Array([1]) });
  assert.equal(reads, 0, "kill");
  assert.equal(k.drain(), 0);
});
test("B3a A8 PD: a lane killed before the verdict never attaches to a later valid offer", T, () => {
  const hp = heldPair(["lw:mb:sab"]), blog = tap(hp.b);
  const prod = mailbox(hp.a, CFG6, { role: "producer", mode: "shared" });
  const cons = mailbox(hp.b, CFG6, { role: "consumer", mode: "shared", onRecord() {} });
  hp.a.post("lw:mb:rec", { id: 0, v: [1] });   // malformed: kill
  hp.release("lw:mb:sab");
  assert.equal(cons.attached, false);
  assert.equal(prod.attached, false);
  assert.equal(blog.filter((e) => e.type === "lw:mb:ack" || e.type === "lw:mb:nak").length, 0);
});
test("B3a A8 PE: an attached lane's drain posts no ack when nothing is unacked", T, () => {
  const [a, b] = syncPair(true), blog = tap(b);
  const prod = mailbox(a, CFG6, { role: "producer", mode: "shared" });
  const cons = mailbox(b, CFG6, { role: "consumer", mode: "shared", onRecord() {} });
  const acks = () => blog.filter((e) => e.type === "lw:mb:ack").length;
  const a0 = acks();
  assert.equal(cons.drain(), 0);
  assert.equal(prod.push([1], 0), 0);
  assert.equal(cons.drain(), 1);
  assert.equal(acks(), a0, "SAB drains post no credit ack");
});
test("B3a A8 PF: dispose / kill inside onRecord during a fallback drain posts no ack", T, () => {
  for (const how of ["dispose", "kill"]) {
    const [a, b] = syncPair(true), blog = tap(b); let cons, calls = 0;
    const prod = mailbox(a, CFG6, { role: "producer", mode: "transfer" });
    cons = mailbox(b, CFG6, { role: "consumer", mode: "transfer", onRecord() {
      if (++calls > 5) throw new Error("runaway drain");   // a broken engine would loop forever
      if (how === "dispose") cons.dispose(); else a.post("lw:mb:rec", { id: 0, v: [1] });
    } });
    for (let i = 1; i <= 3; i++) prod.push([i], 0);
    assert.equal(cons.drain(), 1);
    assert.equal(blog.filter((e) => e.type === "lw:mb:ack").length, 0, how);
  }
});

// ===========================================================================
// B3a-3 (AD9): cumulative delivered count in the ack. Expected values come from the AD9
// ASSERTIONS and the protocol (producer credit += (delivered - last) | 0, accepted only in
// [0, cap - credit]; consumer re-posts its current count), not from the implementation.
// Each gate is a function of the mailbox factory, so a mutant control can run the same gate
// against a spliced Worker.js text and assert that it FAILS.
// ===========================================================================

const SRC = readFileSync(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "Worker.js"), "utf8");
// Mutant factory: splice(text, anchor, to) edits; a missing anchor throws "source drifted".
const mutant = async (...edits) => (await importText(edits.reduce((t, e) => splice(t, e[0], e[1]), SRC))).mailbox;
// Remove the first `token` after `anchor` (anchor must occur once; token must follow it).
function cutAfter(text, anchor, token) {
  const at = splice(text, anchor, anchor).indexOf(anchor), k = text.indexOf(token, at);
  if (k < 0) throw new Error("MP: source drifted -- '" + token + "' not found after '" + anchor + "'");
  return text.slice(0, k) + text.slice(k + token.length);
}
const mutantCut = async (anchor, token) => (await importText(cutAfter(SRC, anchor, token))).mailbox;
const ACK_RANGE = "if (d < 0 || d > cap - credit) return;";
const ACK_TAKE = "credit += d; last = h;";

test("B3a G0: splice fails closed when an anchor is missing or repeated (source drifted)", T, () => {
  assert.throws(() => splice(SRC, "no such anchor in Worker.js", "x"), /source drifted/);
  assert.throws(() => splice(SRC, "var ", "x"), /source drifted/);
  assert.throws(() => cutAfter(SRC, "function kill() {", "no such token"), /source drifted/);
  assert.throws(() => cutAfter(SRC, "no such anchor in Worker.js", "ring"), /source drifted/);
});

// Queued (async) transport pair: post() enqueues, pump() delivers. B.throwAckOnce makes the
// next lw:mb:ack post() enqueue and THEN throw (delivered, but the caller sees a throw).
function qpair() {
  const qA = [], qB = [];
  function mk(inbox, outbox) {
    const ls = new Map();
    const t = {
      throwAckOnce: false,
      post(type, data) {
        outbox.push([type, data]);
        if (type === "lw:mb:ack" && t.throwAckOnce) { t.throwAckOnce = false; throw new Error("post threw after delivery"); }
      },
      on(type, fn) { if (!ls.has(type)) ls.set(type, new Set()); ls.get(type).add(fn); return () => ls.get(type).delete(fn); },
      pump() { while (inbox.length) { const [ty, d] = inbox.shift(); const s = ls.get(ty); if (s) for (const f of [...s]) f(d); } },
    };
    return t;
  }
  return { A: mk(qA, qB), B: mk(qB, qA) };
}
// CAP 8 transfer lane over qpair. pushN(n) tries n pushes of consecutive values (a value is
// consumed only when the push was OK) and returns the OK count.
function qrig(mb) {
  const { A, B } = qpair(), got = [], acks = [], lay = { capacity: 8, words: 1 };
  const b0 = B.post.bind(B);
  B.post = (ty, d) => { if (ty === "lw:mb:ack") acks.push(d.delivered); return b0(ty, d); };
  const c = mb(B, lay, { role: "consumer", mode: "transfer", onRecord: (x, o) => { got.push(x[o]); } });
  const p = mb(A, lay, { role: "producer", mode: "transfer" });
  A.pump(); B.pump(); A.pump(); B.pump(); A.pump();
  let next = 1; const src = new Int32Array(1);
  const pushN = (n) => { let ok = 0; for (let i = 0; i < n; i++) { src[0] = next; if (p.push(src, 0) === 0) { ok++; next++; } } return ok; };
  return { A, B, c, p, got, acks, pushN };
}
const expectRange = (a, b) => { const o = []; for (let i = a; i <= b; i++) o.push(i); return o; };

// G1: an ack post() that enqueues and then throws is re-posted by the next drain with the
// CURRENT count; the producer credits each record once. Hand trace (CAP 8): 4 pushed, delivered
// 4, ack#1 {4} (threw) -> credit 8, last 4; push 4 more (credit 4); drain re-posts {4}: d = 0;
// so 4 of the next 20 pushes are OK (a double credit would allow 8); the ring then holds 8.
function g1(mb) {
  const r = qrig(mb);
  assert.equal(r.pushN(4), 4);
  r.B.pump();
  r.B.throwAckOnce = true;
  assert.throws(() => r.c.drain(), /post threw after delivery/);
  r.A.pump();
  assert.equal(r.pushN(4), 4, "window is back to 8, 4 in flight");
  assert.equal(r.c.drain(), 0, "nothing new: the drain only re-posts");
  r.A.pump();
  assert.equal(r.pushN(20), 4, "the re-post adds 0: 4 of 20 OK, not 8");
  r.B.pump();
  assert.equal(r.c.drain(), 8, "no overflow: all 8 in flight are delivered");
  assert.equal(r.pushN(10), 0, "no pump: the last ack is not credited yet");
  r.A.pump();
  assert.equal(r.pushN(20), 8, "delta 12 - 4 = 8");
  r.B.pump();
  assert.equal(r.c.drain(), 8);
  assert.deepEqual(r.got, expectRange(1, 20));
  assert.deepEqual(r.acks, [4, 4, 12, 20]);
}
test("B3a G1: a re-posted ack credits each record once (no double credit, no overflow kill)", T, () => g1(mailbox));
test("B3a G1 control: noLastUpdate (last never advances) double-credits -> G1 FAILS", T, async () => {
  const mb = await mutant([ACK_TAKE, "credit += d;"]);
  assert.throws(() => g1(mb), /4 of 20 OK/);
});

// G2: an out-of-range re-post no longer loses credit. After ack#1 {4}: push 2, deliver 2,
// ack {6}: d = 6 - 4 = 2 <= 8 - 6 = 2, accepted: the window is back to 8, then 8 again.
function g2(mb) {
  const r = qrig(mb);
  assert.equal(r.pushN(4), 4);
  r.B.pump();
  r.B.throwAckOnce = true;
  assert.throws(() => r.c.drain(), /post threw after delivery/);
  r.A.pump();
  assert.equal(r.pushN(2), 2);
  r.B.pump();
  assert.equal(r.c.drain(), 2);
  r.A.pump();
  assert.equal(r.pushN(20), 8, "window back to 8");
  r.B.pump();
  assert.equal(r.c.drain(), 8);
  r.A.pump();
  assert.equal(r.pushN(20), 8, "and again 8");
  r.B.pump();
  assert.equal(r.c.drain(), 8);
  assert.deepEqual(r.got, expectRange(1, 22));
  assert.deepEqual(r.acks, [4, 6, 14, 22]);
}
test("B3a G2: an ack after a throwing one loses no credit (window stays CAP)", T, () => g2(mailbox));

// G4a: auto lane, window open via hello (credit 4, nothing pushed). An attaching ack with an
// out-of-range count must neither credit NOR attach.
function g4a(mb) {
  const lane = () => {
    const [a, b] = syncPair(true), log = tap(a);
    const prod = mb(a, CFG6, { role: "producer", mode: "auto" });
    b.post("lw:mb:hello", { id: 0 });
    return { b, log, prod, recs: () => log.filter((e) => e.type === "lw:mb:rec").length };
  };
  const att = (r, d) => r.b.post("lw:mb:ack", { id: 0, gen: 1, delivered: d, attached: true });
  const r = lane();
  att(r, 1);   // d = 1 > cap - credit = 0
  assert.equal(r.prod.attached, false, "out of range: no attach");
  assert.equal(r.prod.mode, "auto");
  assert.equal(r.prod.push([1], 0), 0);
  assert.equal(r.recs(), 1, "still the fallback: sent as a rec");
  att(r, 1);   // credit 3 now: d = 1 <= 1
  assert.equal(r.prod.attached, true);
  assert.equal(r.prod.mode, "shared");
  assert.equal(r.prod.push([2], 0), 0);
  assert.equal(r.recs(), 1, "attached: the next push posts no rec");
  for (const k of [1.5, 2 ** 31, "1"]) {
    const q = lane();
    assert.equal(q.prod.push([1], 0), 0);
    att(q, k);
    assert.equal(q.prod.attached, false, "delivered " + String(k) + " never attaches");
    assert.equal(q.prod.push([2], 0), 0);
    assert.equal(q.recs(), 2, String(k));
  }
}
test("B3a G4a: an attaching ack with an out-of-range delivered count does not attach", T, () => g4a(mailbox));
test("B3a G4a control: attachBeforeRange (attach ignores the range check) -> G4a FAILS", T, async () => {
  const mb = await mutant([ACK_RANGE, "var bad = d < 0 || d > cap - credit;"], [ACK_TAKE, "if (!bad) { credit += d; last = h; }"]);
  assert.throws(() => g4a(mb), /out of range: no attach/);
});

// G4b: transfer lane, NO hello: an ignored ack still opens the window (opened() runs first).
// 082daed FAILS at the {4} refill (it reads no delivered); the openAfterRange control pins opened() before the range check.
function g4b(mb) {
  const lane = () => {
    const [a, b] = syncPair(true);
    const prod = mb(a, CFG6, { role: "producer", mode: "transfer" });
    const ack = (x) => b.post("lw:mb:ack", { id: 0, gen: 1, delivered: x, attached: false });
    const five = () => { const x = []; for (let i = 0; i < 5; i++) x.push(prod.push([i], 0)); return x; };
    return { prod, ack, five };
  };
  const r = lane();
  r.ack(7);   // opened() first: credit 4; d = 7 - 0 = 7 > cap - credit = 0: ignored
  assert.deepEqual(r.five(), [0, 0, 0, 0, 1], "delivered 7 (ignored) still opens the window");
  r.ack(4);   // d = 4 - 0 = 4 = cap - credit: accepted, last = 4
  assert.deepEqual(r.five(), [0, 0, 0, 0, 1], "delivered 4 refills the window");
  r.ack(4);   // d = 4 - 4 = 0: accepted, adds nothing
  assert.equal(r.prod.push([9], 0), 1, "a repeated delivered 4 adds nothing (d = 0)");
  const f = lane();
  f.ack(4);   // fresh lane: opened() gives credit 4; d = 4 > cap - credit = 0: ignored
  assert.deepEqual(f.five(), [0, 0, 0, 0, 1], "delivered 4 on a full window (ignored) still opens it");
}
test("B3a G4b: an ignored ack still opens the window (no hello)", T, () => g4b(mailbox));
test("B3a G4b control: openAfterRange (window opens only for an accepted ack) -> G4b FAILS", T, async () => {
  const mb = await mutant(
    ['offAck = onOff("lw:mb:ack", function (m) {\n        if (gate > 0 || !m || m.id !== id || m.gen !== gen) return;\n        opened();',
     'offAck = onOff("lw:mb:ack", function (m) {\n        if (gate > 0 || !m || m.id !== id || m.gen !== gen) return;'],
    [ACK_TAKE, "opened(); " + ACK_TAKE]);
  assert.throws(() => g4b(mb), /still opens the window/);
});

// G6: counters seeded 2 away from 2^31 so the Int32 wrap happens inside the test. Seeds are
// spliced into the declarations (producer `last`, consumer fbHead / fbTail / acked = S; acked
// must match fbHead or the drain gate would fire a spurious ack). Hand arithmetic: after round
// k the consumer's count is S + 4k mod 2^32 as Int32 = -2147483646 + 4 * (k - 1); the producer
// delta (h - last) | 0 is 4 each time; without the `| 0` round 1 gives -2^32 + 4 < 0, ignored.
const SEED = 2147483646;
const seeded = (...more) => mutant(["fbn = 0, last = 0;", "fbn = 0, last = " + SEED + ";"],
  ["fbHead = 0, fbTail = 0, acked = 0;", "fbHead = " + SEED + ", fbTail = " + SEED + ", acked = " + SEED + ";"], ...more);
function g6(mb) {
  const [a, b] = syncPair(true), blog = tap(b), got = [], rounds = [];
  const prod = mb(a, CFG6, { role: "producer", mode: "transfer" });
  const cons = mb(b, CFG6, { role: "consumer", mode: "transfer", onRecord: (x, o) => got.push(x[o]) });
  let next = 1;
  for (let k = 0; k < 3; k++) {
    const o = [];
    for (let i = 0; i < 5; i++) { const s = prod.push([next], 0); o.push(s); if (s === 0) next++; }
    rounds.push(o);
    cons.drain();
  }
  return { rounds, got, delivered: blog.filter((e) => e.type === "lw:mb:ack").map((e) => e.data.delivered) };
}
test("B3a G6: the delivered count wraps through 2^31 and the delta stays 4", T, async () => {
  const r = g6(await seeded());
  assert.deepEqual(r.rounds, [[0, 0, 0, 0, 1], [0, 0, 0, 0, 1], [0, 0, 0, 0, 1]]);
  assert.deepEqual(r.got, expectRange(1, 12));
  assert.deepEqual(r.delivered, [-2147483646, -2147483642, -2147483638]);
});
test("B3a G6 control: deltaNoWrap ((h - last) without | 0) -> round 2 is all FULL", T, async () => {
  const r = g6(await seeded(["(h - last) | 0", "(h - last)"]));
  assert.deepEqual(r.rounds[1], [1, 1, 1, 1, 1]);
});

// G7a: a consumer whose rec on() installs the listener and then throws is dead: the leftover
// listener returns before reading m.id. Regression pin on 082daed (mutant teeth).
function g7a(mb) {
  const h = new Map();
  const t = { post() {}, on(type, fn) { h.set(type, fn); if (type === "lw:mb:rec") throw new Error("rec-on-boom"); return () => {}; } };
  assert.throws(() => mb(t, CFG6, { role: "consumer", mode: "transfer", onRecord() {} }), /rec-on-boom/);
  let reads = 0;
  h.get("lw:mb:rec")({ get id() { reads++; return 0; }, v: new Int32Array([1]) });
  assert.equal(reads, 0, "a dead consumer's rec listener never reads m.id");
}
test("B3a G7a: a consumer whose rec on() throws after installing has an inert rec listener", T, () => g7a(mailbox));
test("B3a G7a control: ctorCatchNoDead (the ctor catch leaves dead false) -> G7a FAILS", T, async () => {
  const mb = await mutantCut("// A sync transport may have attached inside post().", "dead = true; ");
  assert.throws(() => g7a(mb), /never reads m\.id/);
});

// G7b: kill() drops the fallback ring. Child node with --expose-gc (plain `npm test` has none);
// the Worker.js text (real or mutant) arrives on stdin. t, h and c are kept alive, so only
// kill()'s own `ring = null` can release the ring; the undisposed lane is the control.
function g7b(text) {
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const keep = [];',
    'async function probe(kill) {',
    '  const h = new Map();',
    '  const t = { post() {}, on(type, fn) { h.set(type, fn); return () => {}; } };',
    '  let wr = null;',
    '  const c = mailbox(t, { capacity: 4, words: 1 }, { role: "consumer", mode: "transfer", onRecord(x) { wr = new WeakRef(x); } });',
    '  keep.push(t, h, c);',
    '  h.get("lw:mb:rec")({ id: 0, v: new Int32Array([1]) });',
    '  if (c.drain() !== 1) throw new Error("drain");',
    '  if (kill) h.get("lw:mb:rec")({ id: 0, v: [1] });',
    '  for (let i = 0; i < 8; i++) { globalThis.gc(); await new Promise((r) => setTimeout(r, 5)); }',
    '  return wr.deref() !== undefined;',
    '}',
    'const killedAlive = await probe(true), liveAlive = await probe(false);',
    'console.log(JSON.stringify({ killedAlive, liveAlive }));',
  ].join("\n");
  const r = spawnText(["--expose-gc", "--input-type=module", "-e", src], text, 60000);
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
test("B3a G7b: kill() releases the fallback ring (live lane keeps it)", T, () => {
  assert.deepEqual(g7b(SRC), { killedAlive: false, liveAlive: true });
});
test("B3a G7b control: killNoRingNull (kill() keeps ring) -> the ring stays alive", T, () => {
  assert.deepEqual(g7b(cutAfter(SRC, "function kill() {", "ring = null;")), { killedAlive: true, liveAlive: true });
});

test("B3a A7j control: gateNoAcked (drain gate ignores acked) -> A7j FAILS", T, async () => {
  const mb = await mutant(["fbTail !== fbHead || acked !== fbHead", "fbTail !== fbHead"]);
  assert.throws(() => a7j(mb), /the delivered count was posted/);
});

// ===========================================================================
// B3-L: cached HEAD in word 34, ARMED in word 72, FULL check with retire.
// Expected values come from the L1 plan ASSERTIONS (A1-A4) and hand arithmetic,
// not from the implementation. Each gate is a function of the mailbox factory;
// each control runs the same gate on a spliced Worker.js and asserts it FAILS.
// ===========================================================================

const BIG = 2 ** 31 - 4;   // 2147483644: an old-range lane (oldRange) wraps Int32 after 4 more pushes
const BIG30 = 2 ** 30 - 4;  // 1073741820: a new-range lane wraps to 0 after 4 more pushes
const L_CACHE = "if (((t - i32[34]) >>> 0) >= cap) {";
const L_RELOAD = "var h = Atomics.load(i32, 0), d = ((t - h) & pmask | (t | h) & ~pmask) >>> 0;";
// From B3b-1 on, full() reads STATE before it refuses.
const L_FULLFN = "var full = function (x) { if (x === cap && Atomics.load(i32, 65) === 0) return 1; retire(false); return 4; };";
const L_ARMED = "if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);";
const L_TAIL = "Atomics.store(i32, 32, (t + 1) & pmask);";

// A1: CAP 8, HEAD = TAIL = seed (4 before the wrap), word 34 = stale. Nine pushes: 8 OK then FULL
// (hand: the ring holds CAP = 8). The reload stores HEAD into word 34, so it reads the seed.
// drain() reads TAIL - HEAD = 8 (<= CAP, no kill) and returns the 8 values in order; HEAD ends 8 past
// the seed: -2^31 + 4 on the old range, 4 on the new one.
// Old range (oldRange): seed 2^31 - 4, stale 0. New range: seed 2^30 - 4, stale 2^29 -- not 0, which
// beside a TAIL just past the wrap is a believable HEAD (4 records, room), so push() would not re-read.
function gA1(mb, old) {
  const seed = old ? BIG : BIG30, stale = old ? 0 : 2 ** 29, end = old ? -2147483644 : 4;
  const [a, b] = syncPair(true), recs = [];
  if (old) oldRange(a);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mb(a, { capacity: 8, words: 1 }, { role: "producer", mode: "shared" });
  const cons = mb(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord: (x, o) => { recs.push(x[o]); } });
  const i32 = new Int32Array(sab);
  assert.equal(newRange(i32), !old, "A1: range");
  Atomics.store(i32, HEAD, seed); Atomics.store(i32, TAIL, seed); Atomics.store(i32, HEADC, stale);
  const out = [];
  for (let i = 0; i < 9; i++) out.push(prod.push([100 + i], 0));
  assert.deepEqual(out, [0, 0, 0, 0, 0, 0, 0, 0, 1], "A1: 8 OK then FULL");
  assert.equal(Atomics.load(i32, HEADC), seed, "A1: the reload stored HEAD in word 34");
  Atomics.store(i32, HEADC, stale);
  assert.equal(prod.push([999], 0), 1, "A1: still FULL");
  assert.equal(Atomics.load(i32, HEADC), stale, "A1: FULL does not store word 34");
  assert.equal(cons.drain(), 8, "A1: drain delivers 8");
  assert.deepEqual(recs, [100, 101, 102, 103, 104, 105, 106, 107], "A1: values in order");
  assert.deepEqual([Atomics.load(i32, HEAD), Atomics.load(i32, TAIL)], [end, end], "A1: both positions past the wrap");
}
test("B3-L A1: stale word 34 at a wrapped seed: 8 OK + FULL, word 34 = HEAD, drain 8 in order", T, () => gA1(mailbox, true));
test("B3-L A1 at 2^30: stale word 34 at 2^30 - 4: 8 OK + FULL, word 34 = HEAD, drain 8 in order", T, () => gA1(mailbox, false));
test("B3-L A1 control: bareEq (cache check is (t - w34) | 0 === cap) -> 9 OK -> A1 FAILS", T, async () => {
  const mb = await mutant([L_CACHE, "if (((t - i32[34]) | 0) === cap) {"]);
  assert.throws(() => gA1(mb, true), /A1: 8 OK then FULL/);
  assert.throws(() => gA1(mb, false), /A1: 8 OK then FULL/);
});

// A2: after FULL, one record is drained (onRecord throws on the second, so HEAD moves once);
// the next two pushes are [OK, FULL]. Word 34 is seeded with the seed so the cache is valid.
function gA2(mb, seed, old) {
  const [a, b] = syncPair(true); let sab = null, calls = 0;
  if (old) oldRange(a);
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mb(a, { capacity: 8, words: 1 }, { role: "producer", mode: "shared" });
  const cons = mb(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared",
    onRecord() { if (++calls === 2) throw new Error("stop"); } });
  const i32 = new Int32Array(sab);
  assert.equal(newRange(i32), !old, "A2: range");
  Atomics.store(i32, HEAD, seed); Atomics.store(i32, TAIL, seed); Atomics.store(i32, HEADC, seed);
  for (let i = 0; i < 8; i++) assert.equal(prod.push([i], 0), 0, "A2: fill " + i);
  assert.equal(prod.push([8], 0), 1, "A2: FULL");
  assert.throws(() => cons.drain(), /stop/);
  assert.equal(Atomics.load(i32, HEAD), step(seed, 1, old), "A2 precondition: exactly one record drained");
  assert.deepEqual([prod.push([9], 0), prod.push([10], 0)], [0, 1], "A2: after one drain: [OK, FULL]");
}
test("B3-L A2: FULL then one record drained: next pushes are [OK, FULL] (seed 0 and 2^31 - 4)", T, () => {
  gA2(mailbox, 0, true); gA2(mailbox, BIG, true);
});
test("B3-L A2 at 2^30: FULL then one record drained: next pushes are [OK, FULL] (seed 0 and 2^30 - 4)", T, () => {
  gA2(mailbox, 0, false); gA2(mailbox, BIG30, false);
});
test("B3-L A2 control: noReload (reload reads word 34, not HEAD) -> [FULL, FULL] at both seeds", T, async () => {
  const mb = await mutant([L_RELOAD, "var h = Atomics.load(i32, 34), d = ((t - h) & pmask | (t | h) & ~pmask) >>> 0;"]);
  assert.throws(() => gA2(mb, 0, true), /A2: after one drain/);
  assert.throws(() => gA2(mb, BIG, true), /A2: after one drain/);
  assert.throws(() => gA2(mb, 0, false), /A2: after one drain/);
  assert.throws(() => gA2(mb, BIG30, false), /A2: after one drain/);
});

// A3: ARMED (word 72) is set inside the TAIL store: the post-store load sees it, so exactly
// one notify at index 32. While never armed: no notify. Also checks: the notify count is 1
// (one waiter), the event order is store -> load of ARMED -> notify, and ARMED is any
// nonzero value (armed with -1).
function gA3(mb) {
  const realStore = Atomics.store, realNotify = Atomics.notify, realLoad = Atomics.load, ev = [];
  try {
    const lane = () => {
      const [a, b] = syncPair(true); let sab = null;
      b.on("lw:mb:sab", (m) => { sab = m.sab; });
      const prod = mb(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
      mb(b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
      return { prod, sab };
    };
    const seen = [];
    Atomics.notify = function (ta, i, n) { seen.push([ta.buffer, i, n]); ev.push("notify"); return 0; };
    Atomics.load = function (ta, i) { if (i === ARMED) ev.push("load"); return realLoad.call(Atomics, ta, i); };
    const u = lane();
    assert.equal(u.prod.push([1], 0), 0);
    assert.equal(seen.length, 0, "A3: never armed: 0 notifies");
    Atomics.store = function (ta, i, v) {
      const r = realStore.call(Atomics, ta, i, v);
      if (i === 32 && ta.buffer === s.sab) { realStore.call(Atomics, ta, ARMED, -1); ev.length = 0; ev.push("store"); }
      return r;
    };
    const s = lane();
    assert.equal(s.prod.push([2], 0), 0);
    assert.equal(seen.length, 1, "A3: ARMED set inside the TAIL store: exactly 1 notify");
    assert.equal(seen[0][1], 32, "A3: notify index is TAIL");
    assert.equal(seen[0][2], 1, "A3: notify wakes 1 waiter");
    assert.deepEqual(ev, ["store", "load", "notify"], "A3: Atomics.load of ARMED after the TAIL store");
    assert.equal(seen[0][0], s.sab, "A3: notify is on the lane's SAB");
  } finally { Atomics.store = realStore; Atomics.notify = realNotify; Atomics.load = realLoad; }
}
test("B3-L A3: ARMED set inside the TAIL store gives exactly 1 notify at index 32; never armed gives 0", T, () => gA3(mailbox));
test("B3-L A3 control: armedEarly (ARMED loaded before the TAIL store) -> 0 notifies -> A3 FAILS", T, async () => {
  const mb = await mutant([L_TAIL, "var ar = Atomics.load(i32, 72); " + L_TAIL], [L_ARMED, "if (ar !== 0) Atomics.notify(i32, 32, 1);"]);
  assert.throws(() => gA3(mb), /A3: ARMED set inside the TAIL store: exactly 1 notify/);
});

// A4: CAP 4, 4 pushes, then HEAD corrupted (5: ahead of TAIL; -1: TAIL - HEAD = 5 > CAP).
// The 5th push writes nothing, retires the lane and returns 4. off() runs once per listener (3).
function gA4(mb, headVal, offThrows) {
  const [a, b] = syncPair(true); let sab = null, offs = 0, thr = offThrows;
  const on0 = a.on.bind(a);
  a.on = (ty, fn) => { const o = on0(ty, fn); return () => { offs++; o(); if (thr) throw new Error("off boom"); }; };
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const cfg = { capacity: 4, words: 1 };
  const prod = mb(a, cfg, { role: "producer", mode: "shared" });
  mb(b, cfg, { role: "consumer", mode: "shared", onRecord() {} });
  const i32 = new Int32Array(sab), pay = new Int32Array(sab, 384, 4);
  for (let i = 0; i < 4; i++) assert.equal(prod.push([11 + i], 0), 0, "A4: fill " + i);
  const bytes = Array.from(pay);
  Atomics.store(i32, HEAD, headVal);
  assert.equal(prod.push([99], 0), 4, "A4: push returns RETIRED");
  assert.deepEqual(Array.from(pay), bytes, "A4: payload bytes unchanged");
  assert.equal(Atomics.load(i32, TAIL), 4, "A4: TAIL unchanged");
  assert.equal(Atomics.load(i32, STATE), 1, "A4: STATE retired");
  assert.equal(a.__lwMb.producer.size, 0, "A4: producer registry empty");
  assert.equal(offs, 4, "A4: exactly 4 off() calls (hello, ack, nak, bye: B3b-2, C-52)");
  assert.equal(prod.push([98], 0), 4, "A4: second push returns RETIRED");
  assert.doesNotThrow(() => prod.dispose());
  assert.equal(offs, 4, "A4: dispose after retire calls no off()");
  thr = false;
  const next = mb(a, cfg, { role: "producer", mode: "shared" });   // the id is reusable
  prod.dispose();
  assert.equal(a.__lwMb.producer.size, 1, "A4: a stale dispose() does not free the new lane's id");
  next.dispose();
}
// A4t: corrupt TAIL. CAP 4, 4 pushes, drain 4 (HEAD = 4), one more push reloads: word 34 = HEAD = 4.
// Then TAIL is set to 2 or 100 and the next push must retire. Hand arithmetic, t = TAIL:
// t = 2: (2 - 4) >>> 0 = 4294967294 >= 4, reload, d = 4294967294 != 4: retire (a signed (t - w34) | 0 = -2 is < cap and would pass).
// t = 100: (100 - 4) = 96 >= 4 under both forms, reload, d = 96 != 4: retire.
function gA4t(mb, tailVal) {
  const [a, b] = syncPair(true); let sab = null;
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const cfg = { capacity: 4, words: 1 };
  const prod = mb(a, cfg, { role: "producer", mode: "shared" });
  const cons = mb(b, cfg, { role: "consumer", mode: "shared", onRecord() {} });
  const i32 = new Int32Array(sab), pay = new Int32Array(sab, 384, 4);
  for (let i = 0; i < 4; i++) assert.equal(prod.push([11 + i], 0), 0, "A4t: fill " + i);
  assert.equal(cons.drain(), 4);
  assert.equal(prod.push([15], 0), 0);          // reload: word 34 = HEAD = 4, TAIL = 5
  const bytes = Array.from(pay);
  Atomics.store(i32, TAIL, tailVal);
  assert.equal(prod.push([99], 0), 4, "A4t: push returns RETIRED");
  assert.deepEqual(Array.from(pay), bytes, "A4t: payload bytes unchanged");
  assert.equal(Atomics.load(i32, TAIL), tailVal, "A4t: TAIL unchanged");
  assert.equal(Atomics.load(i32, STATE), 1, "A4t: STATE retired");
}
for (const tv of [2, 100]) test("B3-L A4: corrupt TAIL " + tv + " (HEAD 4, CAP 4): push retires the lane and writes nothing", T, () => gA4t(mailbox, tv));
test("B3-L A4t control: signedCache ((t - w34) | 0 >= cap) lets TAIL 2 through (TAIL 100 does not separate it) -> A4t FAILS", T, async () => {
  const mb = await mutant([L_CACHE, "if (((t - i32[34]) | 0) >= cap) {"]);
  assert.throws(() => gA4t(mb, 2), /A4t: push returns RETIRED/);
});

// A4r: the reload reads HEAD with Atomics.load (one call on a FULL push); a push whose cached
// word 34 is fresh reads HEAD zero times. CAP 4: pushes 1-4 see t - w34 = 0..3 < 4 (no reload);
// push 5 sees t - w34 = 4 >= 4: one reload, FULL.
function gA4r(mb) {
  const realLoad = Atomics.load;
  try {
    const [a, b] = syncPair(true); let sab = null, n = 0;
    b.on("lw:mb:sab", (m) => { sab = m.sab; });
    const prod = mb(a, { capacity: 4, words: 1 }, { role: "producer", mode: "shared" });
    mb(b, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} });
    Atomics.load = function (ta, i) { if (i === HEAD && ta.buffer === sab) n++; return realLoad.call(Atomics, ta, i); };
    for (let i = 0; i < 4; i++) assert.equal(prod.push([i], 0), 0, "A4r: fill " + i);
    assert.equal(n, 0, "A4r: a fresh cache reads HEAD 0 times");
    assert.equal(prod.push([9], 0), 1, "A4r: FULL");
    assert.equal(n, 1, "A4r: the reload loads HEAD with Atomics.load exactly once");
  } finally { Atomics.load = realLoad; }
}
test("B3-L A4r: the reload loads HEAD once with Atomics.load; a fresh cache loads it 0 times", T, () => gA4r(mailbox));
test("B3-L A4r control: plainHead (reload reads i32[0]) -> A4r FAILS", T, async () => {
  const mb = await mutant([L_RELOAD, "var h = i32[0], d = ((t - h) & pmask | (t | h) & ~pmask) >>> 0;"]);
  assert.throws(() => gA4r(mb), /A4r: the reload loads HEAD/);
});
const refuseOnly = () => mutant([L_FULLFN, "var full = function (x) { return 1; };"]);
for (const [name, hv] of [["HEAD 5 (past TAIL)", 5], ["HEAD -1 (TAIL - HEAD = 5 > CAP)", -1]]) {
  test("B3-L A4: " + name + ": push retires the lane (4), writes nothing, frees listeners and id", T, () => gA4(mailbox, hv, false));
}
test("B3-L A4: an off() that throws during the retire does not reach push()'s caller", T, () => gA4(mailbox, 5, true));
test("B3-L A4 control: refuseOnly (full returns 1, no retire) -> A4 FAILS on both lanes", T, async () => {
  const mb = await refuseOnly();
  assert.throws(() => gA4(mb, 5, false), /A4: push returns RETIRED/);
  assert.throws(() => gA4(mb, -1, false), /A4: push returns RETIRED/);
  assert.throws(() => gA4(mb, 5, true), /A4: push returns RETIRED/);
});

// A4 retention: 64 corrupted lanes (ids 0-63) on one kept-alive transport pair, never disposed.
// Each lane's sab offer object (the producer's `meta`) is tracked; after 3 settles none remains
// only if the retire freed the listeners. Child node: plain `npm test` has no --expose-gc.
function a4ret(text) {
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const { syncPair, settleAll, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
    'const { tracker } = makeTracker();',
    'const [a, b] = syncPair(true), sabs = [], seen = [], codes = [], cfg = { capacity: 4, words: 1 };',
    'b.on("lw:mb:sab", (m) => { if (!seen[m.id]) { seen[m.id] = 1; sabs[m.id] = m.sab; tracker.track(m, NOOP_CLEANUP, "meta-" + m.id); } });',
    'function lane(i) {',
    '  const p = mailbox(a, cfg, { role: "producer", mode: "shared", id: i });',
    '  mailbox(b, cfg, { role: "consumer", mode: "shared", id: i, onRecord() {} });',
    '  for (let k = 0; k < 4; k++) if (p.push([k], 0) !== 0) throw new Error("fill " + i);',
    '  Atomics.store(new Int32Array(sabs[i]), 0, 5);',
    '  codes.push(p.push([9], 0));',
    '}',
    'for (let i = 0; i < 64; i++) lane(i);',
    'await settleAll();',
    'console.log(JSON.stringify({ size: tracker.size(), codes, lanes: sabs.length, alive: a.__lwMb.producer.size }));',
  ].join("\n");
  const r = spawnText(["--expose-gc", "--input-type=module", "-e", src, harness], text, 60000);
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
function gA4ret(text) {
  const r = a4ret(text);
  assert.equal(r.lanes, 64, "A4 retention: 64 lanes built");
  assert.equal(r.size, 0, "A4 retention: tracked lane state retained");
  assert.deepEqual(r.codes, new Array(64).fill(4), "A4 retention: every lane retired");
  assert.equal(r.alive, 0, "A4 retention: producer registry empty");
}
test("B3-L A4 retention: 64 corrupted lanes on a kept-alive transport leave nothing tracked after 3 settles", T, () => gA4ret(SRC));
test("B3-L A4 retention control: refuseOnly keeps the lanes' listeners, so tracked state stays > 0", T, () => {
  const r = a4ret(splice(SRC, L_FULLFN, "var full = function (x) { return 1; };"));
  assert.ok(r.size > 0, "tracked state must stay while the lanes are not retired");
  assert.deepEqual(r.codes, new Array(64).fill(1), "refuseOnly returns FULL");
});

// ===========================================================================
// B3b-1: retire hook (terminate()), sealed consumers, STATE on FULL.
// Expected values come from the B3b plan and hand arithmetic,
// not from the implementation. Each gate is a function of the module (or the factory);
// each control runs the same gate on a spliced Worker.js and asserts the SPECIFIC wrong
// value or assertion message. The terminate() hook is reached through a real handle, so a
// control splices the factory AND the handle from one module (importText returns it).
// ===========================================================================

const TB = { timeout: 30000 };
const CB = { capacity: 4, words: 1 }, C8 = { capacity: 8, words: 1 };
// Splice anchors (each occurs once in Worker.js, except L_STATE, which is cut after L_CATCH); L_FULL_NOSTATE is a replacement, not an anchor.
const L_HOOK = "if (this.__lwMb !== undefined) retireLanes(this.__lwMb);";
const L_ACKPOST = 'if (!sealed) transport.post("lw:mb:ack", { id: id, gen: cg || 1, delivered: fbHead, attached: pv !== null });';
const L_REGGUARD = "if (!sealed) reg.delete(id);";
const L_FULL_NOSTATE = "var full = function (x) { if (x === cap) return 1; retire(false); return 4; };";   // L_FULLFN minus the STATE read
const L_DEFER = "if (draining) { spv = pv; pv = null; } else i32 = hc;";
const L_TAILRD = "hc[32] = Atomics.load(i32, 32);";
const L_FBNRD = "hc[33] = Atomics.load(i32, 33);";
const L_GAP = "if (d > 0 || sealed) kill();";
const L_CATCH = "// A sync transport may have attached inside post().";
const L_STATE = "if (i32 !== null) Atomics.store(i32, 65, 1);";
const L_FBDEAD = "if (dead) return c;";
const L_ATTACHED = "get attached() { return pv !== null || spv !== null; },";

const mutantMod = async (...edits) => importText(edits.reduce((t, e) => splice(t, e[0], e[1]), SRC));
// Remove the first `call ... );` after `anchor` (anchor must occur once).
function cutCall(text, anchor, call) {
  const at = splice(text, anchor, anchor).indexOf(anchor), k = text.indexOf(call, at);
  if (k < 0) throw new Error("MP: source drifted -- '" + call + "' not found after '" + anchor + "'");
  const e = text.indexOf(");", k);
  return text.slice(0, k) + text.slice(e + 2);
}
// The gate must fail with a message matching `re`; `actual` (when given) is the wrong value it saw.
function wrong(fn, re, actual) {
  let e = null;
  try { fn(); } catch (x) { e = x; }
  assert.ok(e !== null, "control must make the gate fail");
  assert.match(e.message, re);
  if (actual !== undefined) assert.deepEqual(e.actual, actual);
}
const hL = (h) => { let n = 0; for (const [k, v] of h._h) if (k.startsWith("lw:mb:")) n += v.size; return n; };

// Handle rig: `h` is a real WorkerHandle (the main end: terminate() runs the hook); `r` is a plain
// transport (the worker end). Messages are delivered synchronously, by reference, except the types in
// `hold`, which queue until flush(type, k). rig.sab = the last SAB seen in a message either way.
function hrig(M, hold) {
  const h = M.defineWorker(() => {}), held = new Set(hold || []), q = [], rig = { h, sab: null };
  const r = {
    _t: new Map(),
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
  };
  const toR = (type, data) => { const s = r._t.get(type); if (s) s.forEach((f) => f(data)); };
  const toH = (type, data) => h._onMessage({ data: { t: type, i: 0, d: data } });
  const send = (go, type, data) => { if (data && data.sab) rig.sab = data.sab; if (held.has(type)) q.push({ go, type, data }); else go(type, data); };
  h.post = (type, data) => send(toR, type, data);
  r.post = (type, data) => send(toH, type, data);
  rig.r = r;
  rig.flush = (type, k) => {
    const mine = q.filter((e) => e.type === type), n = k === undefined ? mine.length : k;
    for (let i = 0; i < n; i++) { q.splice(q.indexOf(mine[i]), 1); mine[i].go(mine[i].type, mine[i].data); }
  };
  rig.unhold = (type) => held.delete(type);
  return rig;
}

// --- A1 ---------------------------------------------------------------------
// CAP 4 transfer producer on a handle, window open by a hello. Two pushes [0,0] (credit 4 -> 2);
// terminate() retires: the next three pushes are [4,4,4] (without the hook: credit 2 left -> [0,0,1]).
function gA1b(M) {
  const mb = M.mailbox, cfg = CB;
  {
    const x = hrig(M), p = mb(x.h, cfg, { role: "producer", mode: "transfer" });
    x.r.post("lw:mb:hello", { id: 0 });
    assert.deepEqual([p.push([1], 0), p.push([2], 0)], [0, 0], "A1: two pushes before terminate");
    x.h.terminate();
    const after = [p.push([3], 0), p.push([4], 0), p.push([5], 0)];
    assert.deepEqual(after, [4, 4, 4], "A1 transfer: pushes after terminate");
    assert.equal(hL(x.h), 0, "A1 transfer: no lw:mb listener left");
    assert.equal(x.h.__lwMb.producer.size, 0, "A1 transfer: producer registry empty");
    let np; assert.doesNotThrow(() => { np = mb(x.h, cfg, { role: "producer", mode: "transfer" }); }, "A1: a new id-0 producer constructs");
    p.dispose();
    assert.equal(x.h.__lwMb.producer.size, 1, "A1: a stale dispose() does not free the new lane's id");
    assert.throws(() => mb(x.h, cfg, { role: "producer", mode: "transfer" }), ERR, "A1: id 0 is still held by the new lane");
    np.dispose();
    assert.equal(x.h.__lwMb.producer.size, 0, "A1: the new lane's own dispose frees it");
  }
  // gates 0 (attached), -1 and 5 (rejected) all end at push 4 with no listeners.
  for (const g of [0, -1, 5]) {
    const x = hrig(M), name = "A1 gate " + g;
    let sab = null;
    const p = mb(x.h, cfg, { role: "producer", mode: g === -1 ? "transfer" : "shared" });
    if (g === 0) mb(x.r, cfg, { role: "consumer", mode: "shared", onRecord() {} });
    else if (g === -1) x.r.post("lw:mb:hello", { id: 0 });
    else x.r.post("lw:mb:nak", { id: 0, gen: 1, why: 1 });
    assert.equal(p.push([1], 0), g === 5 ? 5 : 0, name + ": before terminate");
    assert.equal(p.attached, g === 0, name + ": attached");
    if (g === 0) { sab = new Int32Array(x.sab); assert.equal(Atomics.load(sab, STATE), 0, name + ": STATE live before"); }
    x.h.terminate();
    assert.deepEqual([p.push([2], 0), p.push([3], 0)], [4, 4], name + ": pushes after terminate");
    assert.equal(hL(x.h), 0, name + ": no listener left");
    assert.equal(x.h.__lwMb.producer.size, 0, name + ": registry empty");
    if (g === 0) assert.equal(Atomics.load(sab, STATE), 1, name + ": STATE 1 (SAB variant)");
    assert.doesNotThrow(() => x.h.terminate(), name + ": a second terminate() does nothing");
    assert.doesNotThrow(() => p.dispose(), name + ": a later dispose() does nothing");
    assert.equal(p.push([4], 0), 4, name + ": still 4");
    assert.equal(x.h.__lwMb.producer.size, 0, name + ": still empty");
  }
}
test("B3b A1: terminate() retires the main producer at gates 0 / -1 / 5: pushes 4, 0 listeners, id free", TB, () => gA1b(NS));
test("B3b A1 control: noHook (terminate() does not retire) -> pushes [0,0,1]", TB, async () => {
  const M = await mutantMod([L_HOOK, ""]);
  wrong(() => gA1b(M), /A1 transfer: pushes after terminate/, [0, 0, 1]);
});

// --- A2 ---------------------------------------------------------------------
// Transfer consumer on a handle, 2 records in the ring, terminate(): drain 2, 0 acks, a later rec is
// not taken, a new id-0 consumer constructs, after old.dispose() a third one still throws.
function gA2b(M) {
  const x = hrig(M), got = [], acks = { n: 0 };
  const h0 = x.h.post;
  x.h.post = (type, data) => { if (type === "lw:mb:ack") acks.n++; return h0(type, data); };
  const p = M.mailbox(x.r, CB, { role: "producer", mode: "transfer" });
  const c = M.mailbox(x.h, CB, { role: "consumer", mode: "transfer", onRecord: (v, o) => got.push(v[o]) });
  assert.deepEqual([p.push([1], 0), p.push([2], 0)], [0, 0], "A2: two records sent");
  const a0 = acks.n;
  x.h.terminate();
  assert.equal(c.drain(), 2, "A2: drain delivers the ring");
  assert.deepEqual(got, [1, 2], "A2: got");
  assert.equal(acks.n - a0, 0, "A2: acks after terminate");
  x.r.post("lw:mb:rec", { id: 0, v: new Int32Array([7]) });
  assert.equal(c.drain(), 0, "A2: a later rec is not taken");
  assert.deepEqual(got, [1, 2], "A2: got unchanged");
  let n2 = null;
  try { n2 = M.mailbox(x.h, CB, { role: "consumer", mode: "transfer", onRecord() {} }); } catch (e) { assert.fail("A2: a new id-0 consumer constructs (" + e.message + ")"); }
  c.dispose();
  assert.throws(() => M.mailbox(x.h, CB, { role: "consumer", mode: "transfer", onRecord() {} }), ERR, "A2: a third id-0 consumer throws");
  assert.equal(x.h.__lwMb.consumer.size, 1, "A2: the new lane keeps the id");
  n2.dispose();
}
test("B3b A2: a sealed transfer consumer delivers its ring, posts no ack, takes nothing later, keeps no id", TB, () => gA2b(NS));
test("B3b A2 control: ackUnsealed (a sealed drain still posts the ack) -> 1 ack", TB, async () => {
  const M = await mutantMod([L_ACKPOST, L_ACKPOST.replace("if (!sealed) ", "")]);
  wrong(() => gA2b(M), /A2: acks after terminate/, 1);
});
test("B3b A2 control: deleteUnguarded (dispose() of a sealed lane frees the id) -> the third consumer constructs", TB, async () => {
  const M = await mutantMod([L_REGGUARD, "reg.delete(id);"]);
  wrong(() => gA2b(M), /A2: a third id-0 consumer throws/);
});

// --- A2' --------------------------------------------------------------------
// SAB, CAP 8: push 1..3, terminate(); write record 4 and store TAIL 4 late: drain 3, got [1,2,3],
// STATE 1, the SAB's HEAD stays 0 (the sealed lane stores HEAD in its own copy).
function gA2p(M) {
  const x = hrig(M), got = [];
  const p = M.mailbox(x.r, C8, { role: "producer", mode: "shared" });
  const c = M.mailbox(x.h, C8, { role: "consumer", mode: "shared", onRecord: (v, o) => got.push(v[o]) });
  for (let i = 1; i <= 3; i++) assert.equal(p.push([i], 0), 0, "A2': push " + i);
  const i32 = new Int32Array(x.sab), pay = new Int32Array(x.sab, 384, 8);
  x.h.terminate();
  assert.equal(Atomics.load(i32, STATE), 1, "A2': STATE 1");
  pay[3] = 4; Atomics.store(i32, TAIL, 4);
  assert.equal(c.drain(), 3, "A2': drain");
  assert.deepEqual(got, [1, 2, 3], "A2': got");
  assert.equal(Atomics.load(i32, HEAD), 0, "A2': the SAB's HEAD stays 0");
  assert.equal(c.attached, true, "A2': attached");
}
test("B3b A2': a sealed SAB consumer reads its copy: the late TAIL store is not taken", TB, () => gA2p(NS));
test("B3b A2' control: sealNoCopy (hc aliases the SAB) -> the late record is delivered, drain 4", TB, async () => {
  const M = await mutantMod([L_TAILRD, "hc = i32; " + L_TAILRD]);
  wrong(() => gA2p(M), /A2': drain/, 4);
});

// --- sealed-lane extras ------------------------------------------------------
// Both modes, 3 records. A nested drain() inside onRecord returns 0; dispose() after a seal does not
// throw; terminate() then dispose() inside one onRecord: the drain returns 1, later drains 0.
// On b3b0 only the shared leg's first part fails; the transfer leg and both dispose() parts pass there (pins).
function gSealX(M, mode) {
  const mk = (onRec) => {
    const x = hrig(M), got = [];
    const p = M.mailbox(x.r, CB, { role: "producer", mode });
    const c = M.mailbox(x.h, CB, { role: "consumer", mode, onRecord: (v, o) => { got.push(v[o]); onRec(x, c, got); } });
    for (let i = 1; i <= 3; i++) assert.equal(p.push([i], 0), 0, mode + ": push " + i);
    return { x, c, got };
  };
  const nested = [];
  let r = mk((x, c, got) => { if (got.length === 1) { x.h.terminate(); nested.push(c.drain()); } });
  // transfer: the ring is delivered in one pass (3). shared: the seal ends the pass at record 1, the next drain takes 2.
  const want = mode === "transfer" ? [3, 0] : [1, 2, 0];
  assert.deepEqual(want.map(() => r.c.drain()), want, mode + ": drains around a seal inside onRecord");
  assert.deepEqual(nested, [0], mode + ": the nested drain returns 0");
  assert.deepEqual(r.got, [1, 2, 3], mode + ": got");
  r = mk(() => {});
  r.x.h.terminate();
  assert.doesNotThrow(() => r.c.dispose(), mode + ": dispose() after a seal");
  assert.equal(r.c.drain(), 0, mode + ": drain after dispose");
  assert.equal(r.c.attached, false, mode + ": detached after dispose");
  assert.equal(r.x.h.__lwMb.consumer.size, 0, mode + ": no id held");
  assert.doesNotThrow(() => r.c.dispose(), mode + ": a second dispose()");
  r = mk((x, c, got) => { if (got.length === 1) { x.h.terminate(); c.dispose(); } });
  let d1;
  assert.doesNotThrow(() => { d1 = r.c.drain(); }, mode + ": drain with terminate() + dispose() inside onRecord");
  assert.equal(d1, 1, mode + ": that drain returns 1");
  assert.equal(r.c.drain(), 0, mode + ": later drain 0");
  assert.equal(r.c.attached, false, mode + ": attached false");
  assert.deepEqual(r.got, [1], mode + ": only the first record");
}
test("B3b A2c: sealed lanes: nested drain 0, dispose() after a seal, terminate() + dispose() in one onRecord", TB, () => {
  gSealX(NS, "transfer"); gSealX(NS, "shared");
});

// --- A3 ---------------------------------------------------------------------
// CAP 4 shared. Leg 1: push 1, consumer dispose(): STATE 1; pushes [0,0,0,4] (TAIL 1, HEAD 0: three
// free slots, then distance 4 = CAP and STATE 1 retires); producer registry 0. Leg 2: push 1, drain,
// a rec after the switch kills the lane: HEAD 1, so four more fit: [0,0,0,0,4].
function gB3(mb) {
  {
    const { a, b } = heldPair(["lw:mb:bye"]); let sab = null;   // B3b-2: the bye is held (delivered, it retires the producer before FULL)
    b.on("lw:mb:sab", (m) => { sab = m.sab; });
    const p = mb(a, CB, { role: "producer", mode: "shared" }), c = mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });
    assert.equal(p.push([1], 0), 0, "A3 dispose leg: first push");
    c.dispose();
    assert.equal(Atomics.load(new Int32Array(sab), STATE), 1, "A3 dispose leg: STATE");
    const r = []; for (let i = 0; i < 4; i++) r.push(p.push([2 + i], 0));
    assert.deepEqual(r, [0, 0, 0, 4], "A3 dispose leg: pushes");
    assert.equal(a.__lwMb.producer.size, 0, "A3 dispose leg: producer registry");
  }
  {
    const { a, b } = heldPair(["lw:mb:bye"]); let sab = null;   // B3b-2: the bye is held (delivered, it retires the producer before FULL)
    b.on("lw:mb:sab", (m) => { sab = m.sab; });
    const p = mb(a, CB, { role: "producer", mode: "shared" }), c = mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });
    assert.equal(p.push([1], 0), 0, "A3 kill leg: first push");
    assert.equal(c.drain(), 1, "A3 kill leg: drain");
    a.post("lw:mb:rec", { id: 0, v: new Int32Array([7]) });
    assert.equal(c.attached, false, "A3 kill leg: killed");
    const r = []; for (let i = 0; i < 5; i++) r.push(p.push([2 + i], 0));
    assert.deepEqual(r, [0, 0, 0, 0, 4], "A3 kill leg: pushes");
    assert.equal(Atomics.load(new Int32Array(sab), STATE), 1, "A3 kill leg: STATE");
    assert.equal(a.__lwMb.producer.size, 0, "A3 kill leg: producer registry");
  }
}
test("B3b A3: a consumer dispose() / kill() turns the producer's FULL into RETIRED (4), STATE 1", TB, () => gB3(mailbox));
test("B3b A3 control: fullAlways1 (full ignores STATE) -> dispose leg pushes [0,0,0,1]", TB, async () => {
  const mb = await mutant([L_FULLFN, L_FULL_NOSTATE]);
  // STATE is stored either way (dispose is a retirement); the pushes are what the old full() got wrong.
  wrong(() => gB3(mb), /A3 dispose leg: pushes/, [0, 0, 0, 1]);
});

// --- A4: retention ----------------------------------------------------------
// Two kept-alive handles (hA the producers' end, hB the consumers'), 64 cycles of a SAB pair and a
// transfer pair, ids unique, 2 records each, terminate() on both, drain, no dispose(). Tracked: each
// consumer's onRecord function (128) and each SAB (64), not the lane objects (they die even when the
// listeners leak). Child node with --expose-gc, the Worker.js text on stdin, as a4ret does.
function a4b(text, pin) {
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox, defineWorker } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const { settleAll, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
    'const { tracker } = makeTracker();',
    'const hA = defineWorker(() => {}), hB = defineWorker(() => {}), cfg = { capacity: 4, words: 1 }, keep = [], seen = [];',
    'let tracked = 0, delivered = 0, bad = 0;',
    'hA.post = (ty, d) => { if (d && d.sab && !seen[d.id]) { seen[d.id] = 1; tracked++; tracker.track(d.sab, NOOP_CLEANUP, "sab-" + d.id); } hB._onMessage({ data: { t: ty, i: 0, d } }); };',
    'hB.post = (ty, d) => { hA._onMessage({ data: { t: ty, i: 0, d } }); };',
    'const PIN = ' + (pin ? "true" : "false") + ';',
    'function cycle(i) {',
    '  const ids = [];',
    '  for (const mode of ["shared", "transfer"]) {',
    '    const id = 2 * i + (mode === "shared" ? 0 : 1), cb = () => {};',
    '    tracked++; tracker.track(cb, NOOP_CLEANUP, "cb-" + id);',
    '    const p = mailbox(hA, cfg, { role: "producer", mode, id });',
    '    const c = mailbox(hB, cfg, { role: "consumer", mode, id, onRecord: cb });',
    '    if (p.push([1], 0) !== 0 || p.push([2], 0) !== 0) bad++;',
    '    ids.push(c);',
    '    if (PIN && i === 0 && mode === "shared") keep.push(c);',
    '  }',
    '  hA.terminate(); hB.terminate();',
    '  for (const c of ids) delivered += c.drain();',
    '}',
    'for (let i = 0; i < 64; i++) cycle(i);',
    'await settleAll();',
    'const lis = (h) => { let n = 0; for (const [k, v] of h._h) if (k.startsWith("lw:mb:")) n += v.size; return n; };',
    'const maps = (h) => h.__lwMb.producer.size + h.__lwMb.consumer.size;',
    'console.log(JSON.stringify({ size: tracker.size(), tracked, delivered, bad, listeners: lis(hA) + lis(hB), maps: maps(hA) + maps(hB), pinned: keep.length }));',
  ].join("\n");
  const r = spawnText(["--expose-gc", "--input-type=module", "-e", src, harness], text, 90000);
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
function gA4b(text) {
  const r = a4b(text, false);
  assert.equal(r.tracked, 192, "A4: coverage floor: 128 onRecord functions + 64 SABs tracked");
  assert.equal(r.bad, 0, "A4: every push was OK");
  assert.equal(r.delivered, 256, "A4: 128 lanes x 2 records delivered after terminate()");
  assert.equal(r.size, 0, "A4: tracked objects retained");
  assert.equal(r.listeners, 0, "A4: lw:mb listeners left");
  assert.equal(r.maps, 0, "A4: registry entries left");
}
test("B3b A4: 64 SAB + 64 transfer pairs, terminate(), drain, no dispose(): nothing retained after 3 settles", TB, () => gA4b(SRC));
test("B3b A4 control: pinned (one consumer lane kept) -> its onRecord function and SAB stay (size >= 1)", TB, () => {
  const r = a4b(SRC, true);
  assert.equal(r.pinned, 1);
  assert.ok(r.size >= 1 && r.size < r.tracked, "a pinned lane must show in the tracker, the rest must not: size " + r.size);
});
test("B3b A4 control: sealNoOff (seal keeps the listeners) -> every tracked object stays, listeners left", TB, () => {
  const r = a4b(cutCall(SRC, "function seal() {", "offAll("), false);
  assert.equal(r.tracked, 192);
  assert.equal(r.size, r.tracked, "no listener removed: every tracked object stays");
  assert.ok(r.listeners > 0, "listeners stay");
});

// --- switched lanes (A6 fbDrain leg, A6b, A9) -------------------------------
// Producer on r, consumer on h (shared, CAP 8). nRec fallback records are sent before the verdict (held),
// the offer/ack pair then goes through (FBN = nRec, gate 0), nSab SAB records follow (values nRec+1...).
// The fallback records are still held: flush("lw:mb:rec", k) delivers them.
function switched(M, nRec, nSab, hook) {
  const x = hrig(M, ["lw:mb:rec", "lw:mb:sab"]), got = [];
  x.p = M.mailbox(x.r, C8, { role: "producer", mode: "shared" });
  x.c = M.mailbox(x.h, C8, { role: "consumer", mode: "shared", onRecord: (v, o) => { got.push(v[o]); if (hook) hook(x, got.length); } });
  for (let i = 1; i <= nRec; i++) assert.equal(x.p.push([i], 0), 0, "switched: fallback push " + i);
  x.flush("lw:mb:sab"); x.unhold("lw:mb:sab");
  assert.equal(x.p.attached, true, "switched: attached");
  for (let i = nRec + 1; i <= nRec + nSab; i++) assert.equal(x.p.push([i], 0), 0, "switched: SAB push " + i);
  x.got = got; x.i32 = new Int32Array(x.sab);
  return x;
}

// --- A6 ---------------------------------------------------------------------
// Publish 5 on a SAB lane; terminate() inside onRecord at record k, then a late TAIL store (6, no
// record). The pass ends at that record (k delivered), the next drain takes the rest (5 - k), then 0.
function gA6(M, k, seen) {
  const x = hrig(M), got = []; let fired = false, att = null;
  const p = M.mailbox(x.r, C8, { role: "producer", mode: "shared" });
  const c = M.mailbox(x.h, C8, { role: "consumer", mode: "shared", onRecord: (v, o) => {
    got.push(v[o]);
    if (got.length === k && !fired) { fired = true; x.h.terminate(); att = c.attached; Atomics.store(new Int32Array(x.sab), TAIL, 6); }
  } });
  for (let i = 1; i <= 5; i++) assert.equal(p.push([i], 0), 0, "A6: push " + i);
  const d = [c.drain(), c.drain(), c.drain()];
  if (seen) seen.push(...d);   // for a control that fails on got, before the drains are compared
  assert.deepEqual(got, [1, 2, 3, 4, 5], "A6 k=" + k + ": got");
  assert.deepEqual(d, [k, 5 - k, 0], "A6 k=" + k + ": drains");
  assert.equal(fired, true, "A6 k=" + k + ": terminate() ran inside onRecord");
  assert.equal(att, true, "A6 k=" + k + ": attached inside onRecord, after terminate()");
}
// With a throw at record 2: HEAD is stored only after a callback returns, so record 2 is redelivered
// once; the late TAIL store is not taken. Drains: the throwing one, then 4 (records 2..5), then 0.
function gA6t(M) {
  const x = hrig(M), got = []; let once = true;
  const p = M.mailbox(x.r, C8, { role: "producer", mode: "shared" });
  const c = M.mailbox(x.h, C8, { role: "consumer", mode: "shared", onRecord: (v, o) => {
    got.push(v[o]);
    if (once && got.length === 2) { once = false; x.h.terminate(); Atomics.store(new Int32Array(x.sab), TAIL, 6); throw new Error("a6-throw"); }
  } });
  for (let i = 1; i <= 5; i++) assert.equal(p.push([i], 0), 0, "A6t: push " + i);
  assert.throws(() => c.drain(), /a6-throw/, "A6t: the first drain throws");
  const d = [c.drain(), c.drain()];
  assert.deepEqual(got, [1, 2, 2, 3, 4, 5], "A6t: record 2 twice, nothing late");
  assert.deepEqual(d, [4, 0], "A6t: drains");
}
// In fbDrain: 2 fallback records, then 3 SAB records; terminate() at fallback record 1. fbDrain has no
// pv guard (pv is null on a transfer lane): the pass finishes the ring (2); the SAB pass takes 3; then 0.
function gA6f(M) {
  const x = switched(M, 2, 3, (rx, n) => { if (n === 1) rx.h.terminate(); });
  x.flush("lw:mb:rec");
  const d = [x.c.drain(), x.c.drain(), x.c.drain()];
  assert.deepEqual(x.got, [1, 2, 3, 4, 5], "A6f: got");
  assert.deepEqual(d, [2, 3, 0], "A6f: drains");
}
test("B3b A6: terminate() inside onRecord at SAB record 1, 2 and 5 of 5, then a late TAIL store", TB, () => {
  for (const k of [1, 2, 5]) gA6(NS, k);
});
test("B3b A6: a throw at record 2 after terminate(): record 2 twice, then drains 4, 0", TB, () => gA6t(NS));
test("B3b A6: terminate() inside fbDrain at fallback record 1 of 2, then 3 SAB records: drains 2, 3, 0", TB, () => gA6f(NS));
test("B3b A6 control: noDefer (the swap is immediate) -> record 2: got has 9 entries, drains [5,4,0]", TB, async () => {
  const M = await mutantMod([L_DEFER, "i32 = hc;"]);
  const d = []; let e = null; try { gA6(M, 2, d); } catch (x) { e = x; }
  assert.ok(e !== null && /A6 k=2: got/.test(e.message), "must fail on got");
  assert.equal(e.actual.length, 9, "got.length 9: records 2..5 delivered twice");
  assert.deepEqual(e.actual, [1, 2, 3, 4, 5, 2, 3, 4, 5]);
  assert.deepEqual(d, [5, 4, 0], "drains");
  assert.doesNotThrow(() => gA6t(M), "the throw leg passes (HEAD is in the copy)");
});
test("B3b A6 control: attachedNoSpv (attached ignores the parked view) -> false inside onRecord, after terminate()", TB, async () => {
  const M = await mutantMod([L_ATTACHED, "get attached() { return pv !== null; },"]);
  wrong(() => gA6(M, 1), /A6 k=1: attached inside onRecord, after terminate\(\)/, false);
});
test("B3b A6 control: guardLit (fbDrain returns when pv is null) -> the fbDrain leg drains [1,4,0]", TB, async () => {
  const M = await mutantMod([L_FBDEAD, L_FBDEAD + " if (pv === null) return c;"]);
  wrong(() => gA6f(M), /A6f: drains/, [1, 4, 0]);
});

// --- A6b --------------------------------------------------------------------
// Read order inside seal: TAIL, then FBN, then HEAD. Between the first two loads the producer stores
// FBN 3 and publishes record 4; no fallback record arrived. TAIL was read before the publish (0), FBN
// after (3): nothing is readable, drain 0, got []. FBN first would pair FBN 0 with TAIL 1: got [4].
// Atomics.load is patched only for the duration of terminate(); the test asserts that it fired.
function gA6b(M) {
  const x = switched(M, 3, 0);
  Atomics.store(x.i32, FBN, 0);   // the producer has not stored FBN yet
  const L0 = Atomics.load; let n = 0, fired = false;
  Atomics.load = function (v, i) {
    const r = L0.call(Atomics, v, i);
    if (v.buffer === x.sab && ++n === 1) { fired = true; Atomics.store(x.i32, FBN, 3); x.p.push([4], 0); }
    return r;
  };
  try { x.h.terminate(); } finally { Atomics.load = L0; }
  assert.equal(fired, true, "A6b: the patched load fired inside terminate()");
  assert.equal(L0.call(Atomics, x.i32, TAIL), 1, "A6b: record 4 was published");
  const d = x.c.drain();
  assert.deepEqual(x.got, [], "A6b: got");
  assert.equal(d, 0, "A6b: drain");
}
test("B3b A6b: seal reads TAIL before FBN: a record published between the loads is not paired with a stale FBN", TB, () => gA6b(NS));
test("B3b A6b control: fbnFirst (FBN loaded before TAIL) -> got [4]", TB, async () => {
  const M = await mutantMod([L_TAILRD, "@@T@@"], [L_FBNRD, L_TAILRD], ["@@T@@", L_FBNRD]);
  wrong(() => gA6b(M), /A6b: got/, [4]);
});

// --- A9 ---------------------------------------------------------------------
// Gap: 3 fallback records sent, then 2 SAB records; r of the 3 arrived when terminate() ran; the others
// arrive later and are not taken (the listener is gone). Delivered = a prefix of what was accepted.
// r = 0: nothing, detached. r = 1: [1], detached (the SAB records behind the gap are dropped).
// r = 3: no gap: [1..5], still attached (this leg also passes on b3b0).
function gA9(M, r) {
  const x = switched(M, 3, 2);
  x.flush("lw:mb:rec", r);
  x.h.terminate();
  x.flush("lw:mb:rec");
  const want = { 0: [[], 0, false], 1: [[1], 1, false], 3: [[1, 2, 3, 4, 5], 5, true] }[r];
  const d = x.c.drain();
  assert.deepEqual(x.got, want[0], "A9 r=" + r + ": got");
  assert.equal(d, want[1], "A9 r=" + r + ": drain");
  assert.equal(x.c.attached, want[2], "A9 r=" + r + ": attached");
  assert.equal(x.c.drain(), 0, "A9 r=" + r + ": second drain");
  assert.deepEqual(x.got, want[0], "A9 r=" + r + ": got after the second drain");
}
test("B3b A9: a sealed lane missing fallback records delivers a prefix, then detaches (r = 0, 1, 3 of 3)", TB, () => {
  for (const r of [0, 1, 3]) gA9(NS, r);
});
test("B3b A9 control: gapNoSealed (fbGate kills only on d > 0) -> r = 0 stays attached", TB, async () => {
  const M = await mutantMod([L_GAP, "if (d > 0) kill();"]);
  wrong(() => gA9(M, 0), /A9 r=0: attached/, true);
});
test("B3b A9 control: gapB (hc[33] = fbTail) -> r = 1 delivers [1,4,5]", TB, async () => {
  const M = await mutantMod([L_FBNRD, "hc[33] = fbTail;"]);
  wrong(() => gA9(M, 1), /A9 r=1: got/, [1, 4, 5]);
});

// --- A10 --------------------------------------------------------------------
// A consumer constructor that attached and then throws (sync transport: the hello post() delivers, then
// throws). The attaching ack reached the producer, so the retry (same id) stays on the fallback and the
// producer's FULL reads STATE 1: CAP 4, 6 pushes [0,0,0,0,4,4], STATE 1.
function gA10(mb) {
  const { a, b } = heldPair(["lw:mb:bye"]); let sab = null, boom = true;   // B3b-2: the catch posts its bye at once (C-50); held, the lane keeps its old shape
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const b0 = b.post.bind(b);
  b.post = (type, data) => { b0(type, data); if (boom && type === "lw:mb:hello") { boom = false; throw new Error("hello-boom"); } };
  const p = mb(a, CB, { role: "producer", mode: "shared" });
  assert.throws(() => mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} }), /hello-boom/, "A10: the constructor throws");
  assert.equal(p.attached, true, "A10 precondition: the attaching ack reached the producer");
  mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });   // the retry, same id
  const r = []; for (let i = 0; i < 6; i++) r.push(p.push([i], 0));
  assert.deepEqual(r, [0, 0, 0, 0, 4, 4], "A10: pushes");
  assert.equal(Atomics.load(new Int32Array(sab), STATE), 1, "A10: STATE 1");
}
test("B3b A10: a consumer constructor that attached and then throws stores STATE 1 (the producer retires at FULL)", TB, () => gA10(mailbox));
test("B3b A10 control: ctorNoState (the catch does not store STATE 1) -> pushes [0,0,0,0,1,1]", TB, async () => {
  const mb = (await importText(cutAfter(SRC, L_CATCH, L_STATE))).mailbox;
  wrong(() => gA10(mb), /A10: pushes/, [0, 0, 0, 0, 1, 1]);
});

// --- hook extras ---------------------------------------------------------------
// terminate() from inside a constructor's post(): that lane's registry entry is still null. terminate()
// skips it and does not throw; the finished lane retires; the new lane keeps its id until the next terminate().
function gHookCtor(M) {
  for (const role of ["producer", "consumer"]) {
    const o = (id) => role === "producer" ? { role, mode: "transfer", id } : { role, mode: "transfer", id, onRecord() {} };
    const x = hrig(M), post = x.h.post; let ran = 0;
    M.mailbox(x.h, CB, o(1));
    x.h.post = (type, data) => { if (ran === 0) { ran = 1; x.h.terminate(); } return post(type, data); };
    assert.doesNotThrow(() => M.mailbox(x.h, CB, o(0)), "hook ctor " + role + ": constructs");
    assert.equal(ran, 1, "hook ctor " + role + ": terminate() ran inside post()");
    assert.deepEqual([...x.h.__lwMb[role].keys()], [0], "hook ctor " + role + ": ids held");
    x.h.terminate();
    assert.deepEqual([x.h.__lwMb[role].size, hL(x.h)], [0, 0], "hook ctor " + role + ": the next terminate() retires it");
  }
}
test("B3b hook: terminate() inside a constructor's post() skips the unfinished lane", TB, () => gHookCtor(NS));
test("B3b hook control: nullCalled (no null check) -> the constructor throws", TB, async () => {
  const P1 = "hold.producer.forEach(function (f) { if (f !== null) f(); });";
  const M = await mutantMod([P1, P1.replace("if (f !== null) ", "")]);
  wrong(() => gHookCtor(M), /hook ctor producer: constructs/);
});
// off() throws and leaves its listener installed (an overridden on()): terminate() does not throw and retires
// every lane; the sealed lane's leftover listeners are inert: a later offer is ignored, a later rec not taken.
function gHookOff(M) {
  const x = hrig(M), on = x.h.on.bind(x.h), got = []; let replies = 0;
  x.h.on = (type, fn) => { on(type, fn); return () => { throw new Error("off-boom"); }; };
  const p = M.mailbox(x.h, CB, { role: "producer", mode: "transfer" });
  const c = M.mailbox(x.h, CB, { role: "consumer", mode: "shared", onRecord: (v, o) => got.push(v[o]) });
  assert.doesNotThrow(() => x.h.terminate(), "hook off: terminate() does not throw");
  assert.equal(p.push([1], 0), 4, "hook off: producer retired");
  assert.deepEqual([x.h.__lwMb.producer.size, x.h.__lwMb.consumer.size], [0, 0], "hook off: ids freed");
  x.r.on("lw:mb:ack", () => { replies++; });
  M.mailbox(x.r, CB, { role: "producer", mode: "shared" });
  assert.deepEqual([c.attached, replies], [false, 0], "hook off: a later offer is ignored");
  x.r.post("lw:mb:rec", { id: 0, v: new Int32Array([7]) });
  assert.deepEqual([c.drain(), got], [0, []], "hook off: a later rec is not taken");
}
test("B3b hook: a throwing off() that leaves its listener: terminate() is silent, the sealed lane stays inert", TB, () => gHookOff(NS));
for (const [name, from, to, re, actual] of [
  ["sealNoVd", "sealed = true; vd = true;", "sealed = true;", /a later offer is ignored/, [true, 1]],
  ["recUnsealed", "if (dead || sealed || !m || m.id !== id) return;", "if (dead || !m || m.id !== id) return;", /a later rec is not taken/, [1, [7]]],
  ["hookRethrow", "reg.set(id, function () { retire(false); });", "reg.set(id, function () { retire(true); });", /terminate\(\) does not throw/],
]) test("B3b hook control: " + name + " -> the throwing-off() gate FAILS", TB, async () => {
  const M = await mutantMod([from, to]);
  wrong(() => gHookOff(M), re, actual);
});

// ===========================================================================
// PR-1: a replacement producer on a live consumer (generation number, lossless
// takeover). Expected values come from plan-PR1.md ASSERTIONS A1-A6 (and its
// Addendum 1), derived by hand from the credit / ring rules: CAP 4, W 1; a
// window opens on the producer's own answer; the rounds below push 2 per round.
// "b3b1" means the pre-PR-1 build 626e4413: every gate here fails on it except
// the legs marked "pin".
// ===========================================================================

const PR1_MODES = ["transfer", "auto", "shared"];
// Two FIFO queues, explicit delivery (a.q is delivered TO side a, b.q TO side b). post() copies the
// message object (a sync transport would pass the live meta) and logs {from, type, data}.
function pr1Rig(M, mode) {
  const side = () => ({
    _t: new Map(), q: [],
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
  });
  const a = side(), b = side(), log = [], got = [];
  const send = (from, to, type, data) => {
    const d = data !== null && typeof data === "object" && !ArrayBuffer.isView(data) ? { ...data } : data;
    log.push({ from, type, data: d });
    if (rig.hold !== null && rig.hold.has(type)) { rig.held.push([type, d]); return; }   // B3b-2: a held type is never delivered
    to.q.push([type, d]);
  };
  a.post = (type, data) => send("a", b, type, data);
  b.post = (type, data) => send("b", a, type, data);
  const to = (X, n = Infinity) => {
    let c = 0;
    while (X.q.length && c++ < n) {
      const [k, d] = X.q.shift(), s = X._t.get(k);
      if (s) for (const f of [...s]) { try { f(d); } catch (e) { if (!rig.swallow || e.message !== "pr1 T") throw e; } }   // swallow: a transport that drops listener throws
    }
  };
  const all = () => { while (a.q.length || b.q.length) { to(a); to(b); } };
  const rig = { a, b, log, got, to, all, n: 0, c: null, swallow: false, hold: null, held: [] };
  rig.cons = () => { rig.c = M.mailbox(b, CB, { role: "consumer", mode, onRecord: (v, o) => got.push(v[o]) }); return rig.c; };
  rig.prod = () => M.mailbox(a, CB, { role: "producer", mode });
  // k pushes of consecutive values; the value is spent whether or not it was accepted; acc collects accepted ones.
  rig.push = (p, acc, k) => { const o = []; for (let i = 0; i < k; i++) { const c = p.push([++rig.n], 0); if (c === 0) acc.push(rig.n); o.push(c); } return o; };
  // answers (ack / nak) the consumer posted for generation g or later
  rig.answers = (g) => rig.log.filter((e) => e.from === "b" && (e.type === "lw:mb:ack" || e.type === "lw:mb:nak") && e.data.gen >= g).map((e) => e.data);
  return rig;
}
// The answer the consumer gives an offer of generation g: a transfer consumer naks why 6 (no SAB shared),
// auto / shared accepts and acks delivered 0 (an adopted producer starts at 0), attached true.
const pr1Answer = (mode, g) => mode === "transfer" ? { id: 0, gen: g, why: 6 } : { id: 0, gen: g, delivered: 0, attached: true };
const PR1_SHARES = (mode) => mode !== "transfer";

// One replacement leg (legs.mjs model). o: first = P1 records, deliver = false keeps them in flight, drained = consumer drains
// before P1 ends, staleAck = P1's ack stays queued for P2. Then 12 rounds of: pump, P2 pushes 2, pump, drain, pump.
function pr1Leg(M, mode, o) {
  const r = pr1Rig(M, mode), acc1 = [], acc2 = [], tag = (o.name || "") + " " + mode + ": ";
  const c = r.cons();
  let p = r.prod();
  r.all();
  r.push(p, acc1, o.first | 0);
  if (o.deliver !== false) r.to(r.b);
  if (o.drained) { c.drain(); if (!o.staleAck) r.all(); }
  p.dispose();
  p = r.prod();
  let stale = null;
  if (o.staleAck) { r.to(r.a); stale = r.push(p, acc2, 5); }
  let end = [];
  for (let i = 0; i < 12; i++) { r.all(); end = r.push(p, acc2, 2).concat(end).slice(0, 4); r.all(); c.drain(); r.all(); }
  const exp = acc1.concat(acc2);
  return { r, c, p, acc1, acc2, exp, stale, end, tag, lost: exp.filter((x) => !r.got.includes(x)).length };
}
function pr1LegAsserts(x, mode, want) {
  if (x.stale !== null) assert.deepEqual(x.stale, [1, 1, 1, 1, 1], x.tag + "stale ack of P1 does not open P2");
  assert.deepEqual(x.end, [0, 0, 0, 0], x.tag + "end (last 4 pushes of P2)");
  assert.equal(x.lost, 0, x.tag + "records lost");
  assert.deepEqual(x.r.got, x.exp, x.tag + "delivered in accepted order");
  assert.equal(x.acc2.length, want, x.tag + "P2 accepted");
  assert.equal(x.p.attached, PR1_SHARES(mode), x.tag + "P2 attached");
  assert.equal(x.c.attached, PR1_SHARES(mode), x.tag + "consumer attached");
  assert.equal(x.p.mode, PR1_SHARES(mode) ? "shared" : "transfer", x.tag + "P2 mode");
}

// --- A1 (F4 leg 1) -----------------------------------------------------------
// Hand count, CAP 4, window opens on P2's own answer. first = 0 or P1 drained: the offer is served at once,
// P2's window opens in round 1: 12 rounds x 2 = 24. Records of P1 still undrained (3 delivered, 3 in flight,
// 4 = full ring): the offer parks, P2's round-1 pushes are FULL, the round-1 drain adopts, round 2 opens: 11 x 2 = 22.
const PR1_A1 = [
  ["first0", { first: 0 }, 24], ["drained3", { first: 3, drained: true }, 24], ["undrained3", { first: 3 }, 22],
  ["inflight3", { first: 3, deliver: false }, 22], ["full4", { first: 4 }, 22],
];
function gPr1A1(M) {
  for (const mode of PR1_MODES) for (const [name, o, want] of PR1_A1) pr1LegAsserts(pr1Leg(M, mode, { ...o, name: "A1 " + name }), mode, want);
}
test("PR-1 A1: replacement on a live consumer, all three modes: lost 0, order kept, P2 window opens on its answer (24 / 22)", TB, () => gPr1A1(NS));

const PR1_LEG_ANCHOR = {
  genConst: ["var gen = hold.gen;", "var gen = 1;"],
  adoptNow: ["if (draining && sw === 1 || fbTail !== fbHead || (i32 !== null && Atomics.load(i32, 32) !== Atomics.load(i32, 0))) { sg = nx.gen; return; }", ""],
  noReset: ["fbHead = 0; fbTail = 0; acked = 0; sw = 0;", ""],
};
for (const [name, re, actual] of [
  ["genConst", /A1 first0 transfer: end/, [1, 1, 1, 1]],      // gen stays 1: P2's offer is a re-offer, never answered
  ["adoptNow", /A1 undrained3 transfer: records lost/, 3],      // no left check: the ring is reset under 3 records
  ["noReset", /A1 drained3 transfer: end/, [1, 1, 1, 1]],       // delivered 3 never resets: P2's acks fall outside its window
]) test("PR-1 A1 control: " + name + " -> A1 FAILS", TB, async () => {
  const M = await mutantMod(PR1_LEG_ANCHOR[name]);
  wrong(() => gPr1A1(M), re, actual);
});

// --- A2: a stale ack of the ended producer ----------------------------------
// P1's last ack (gen 1, delivered 3) is still in flight when P2 (gen 2) exists. A gen-1 ack must not open P2:
// its 5 pushes are all FULL (a stale ack that opens gives [0,0,0,0,1]); then P2 gets its own window: 24 accepted.
// auto / shared post no fallback ack, so those two legs are pins (b3b1 log: stale 11111).
function gPr1A2(M) {
  for (const mode of PR1_MODES) pr1LegAsserts(pr1Leg(M, mode, { first: 3, drained: true, staleAck: true, name: "A2" }), mode, 24);
}
test("PR-1 A2: a stale gen-1 ack does not open the gen-2 producer (5 pushes FULL), then 24 accepted", TB, () => gPr1A2(NS));
test("PR-1 A2 control: ackAnyGen (ack listener ignores m.gen) -> stale pushes [0,0,0,0,1]", TB, async () => {
  const from = "if (gate > 0 || !m || m.id !== id || m.gen !== gen) return;";
  const at = SRC.indexOf(from);
  assert.ok(at >= 0 && SRC.indexOf(from, at + 1) > at, "the ack and nak listeners share the guard line (source drifted)");
  const text = SRC.slice(0, at) + "if (gate > 0 || !m || m.id !== id) return;" + SRC.slice(at + from.length);   // the first one is the ack listener
  const M = await importText(text);
  wrong(() => gPr1A2(M), /A2 transfer: stale ack of P1 does not open P2/, [0, 0, 0, 0, 1]);
});

// --- A3 (F4 leg 2): claims.mjs case 2, k = 2, auto ---------------------------
// P1 (auto) is disposed before its offer is handled: the offer is retired and ignored. k fallback records reach the
// consumer, then P2. Drained: P2 attached by its own offer: r2 [0,0,0] (values 11-13), drain 3, r3 [0,0,0,0,1,1] (ring
// CAP 4 -> values 14-17 accepted), got [1,2,11..17]. Undrained: the offer parks, r2 [1,1,1], the drain delivers the
// 2 records and adopts (d1 = 2), r3 [0,0,0,0,1,1], got [1,2,14..17], both ends attached.
function gPr1A3(M, drained) {
  const r = pr1Rig(M, "auto"), acc1 = [], tag = "A3 " + (drained ? "drained" : "undrained") + ": ";
  const c = r.cons();
  const p1 = r.prod();
  r.to(r.a);                                   // the consumer's hello: P1's window opens, P1 posts its offer again
  r.push(p1, acc1, 2);
  p1.dispose();                                // both queued offers now point at a retired SAB
  r.all();
  assert.equal(c.attached, false, tag + "a retired offer is ignored");
  assert.deepEqual(r.got, [], tag + "nothing drained yet");
  if (drained) { assert.equal(c.drain(), 2, tag + "drain of the 2 fallback records"); r.all(); }
  const p2 = r.prod();
  r.all();
  r.n = 10;                                    // P2's values are 11, 12, ...
  const r2 = r.push(p2, [], 3);
  r.all();
  const d1 = c.drain();
  r.all();
  const r3 = r.push(p2, [], 6);
  r.all();
  const d2 = c.drain();
  assert.deepEqual(r2, drained ? [0, 0, 0] : [1, 1, 1], tag + "r2");
  assert.equal(d1, drained ? 3 : 2, tag + "d1");
  assert.deepEqual(r3, [0, 0, 0, 0, 1, 1], tag + "r3");
  assert.equal(d2, 4, tag + "d2");
  assert.deepEqual(r.got, drained ? [1, 2, 11, 12, 13, 14, 15, 16, 17] : [1, 2, 14, 15, 16, 17], tag + "got");
  assert.equal(c.attached, true, tag + "consumer attached");
  assert.equal(p2.attached, true, tag + "P2 attached");
}
test("PR-1 A3: retired P1 offer + 2 fallback records, then P2 (auto): drained and undrained, got [1,2,...], both attached", TB, () => { gPr1A3(NS, true); gPr1A3(NS, false); });
test("PR-1 A3 control: adoptNow (no left check) -> the offer is answered over 2 undrained records: r2 [0,0,0]", TB, async () => {
  const M = await mutantMod(PR1_LEG_ANCHOR.adoptNow);
  gPr1A3(M, true);   // drained: nothing to lose, the gate holds
  wrong(() => gPr1A3(M, false), /A3 undrained: r2/, [0, 0, 0]);
});

// --- A4: a late hello must not open a replacement producer -------------------
// heldPair holds the consumer's hello. Transfer, consumer first: P1 (gen 1) is opened by the nak of its offer and pushes 4
// (consumer ring full, undrained); P1 ends; P2 (gen 2); the hello is released. P2's window opens only on its own answer:
// 5 pushes [1,1,1,1,1]; the drain delivers 4 and adopts; the next push is OK (0). b3b1: the hello opens P2 at once.
function gPr1A4(M) {
  const hp = heldPair(["lw:mb:hello"]), got = [], bl = tap(hp.b);
  const c = M.mailbox(hp.b, CB, { role: "consumer", mode: "transfer", onRecord: (v, o) => got.push(v[o]) });
  const p1 = M.mailbox(hp.a, CB, { role: "producer", mode: "transfer" });
  assert.deepEqual([1, 2, 3, 4].map((v) => p1.push([v], 0)), [0, 0, 0, 0], "A4: P1 pushes 4");
  p1.dispose();
  const p2 = M.mailbox(hp.a, CB, { role: "producer", mode: "transfer" });
  hp.release("lw:mb:hello");
  assert.deepEqual([11, 12, 13, 14, 15].map((v) => p2.push([v], 0)), [1, 1, 1, 1, 1], "A4: pushes after the late hello");
  assert.equal(c.drain(), 4, "A4: drain 4");
  assert.deepEqual(got, [1, 2, 3, 4], "A4: got after the first drain");
  assert.deepEqual(bl.filter((e) => e.type === "lw:mb:nak" && e.data.gen === 2).map((e) => e.data), [{ id: 0, gen: 2, why: 6 }], "A4: one answer for gen 2");
  assert.equal(p2.push([21], 0), 0, "A4: push after the answer");
  assert.equal(c.drain(), 1, "A4: drain 1");
  assert.deepEqual(got, [1, 2, 3, 4, 21], "A4: got at the end");
}
test("PR-1 A4: a late hello does not open the gen-2 producer: [1,1,1,1,1], drain 4, then push 0", TB, () => gPr1A4(NS));
test("PR-1 A4 control: helloOpens (hello opens every generation) -> pushes [0,4,4,4,4]", T, async () => {
  const M = await mutantMod([BYA.OPEN_VD, "opened();"]);
  wrong(() => gPr1A4(M), /A4: pushes after the late hello/, [0, 4, 4, 4, 4]);
});

// --- A5: an offer inside onRecord, and a throwing onRecord -------------------
// 3 records of P1 undrained; at record 2 the onRecord ends P1 and builds P2 (sync transport). The offer parks (a record
// is in flight); P2's push there is FULL (1); the drain returns 3; the adoption in drain()'s finally answers gen 2; the
// next push is OK. With a throw at record 2: got [1,2,2,3], and the throwing drain posts no gen-2 answer (record 2 is
// still in flight); the second drain does.
function gPr1A5(M, mode, thr) {
  const hp = heldPair([]), bl = tap(hp.b), got = [], tag = "A5 " + mode + (thr ? " throw" : "") + ": ";
  let p1 = null, p2 = null, inside = null;
  const c = M.mailbox(hp.b, CB, { role: "consumer", mode, onRecord: (v, o) => {
    got.push(v[o]);
    if (v[o] === 2 && p2 === null) {
      p1.dispose();
      p2 = M.mailbox(hp.a, CB, { role: "producer", mode });
      inside = p2.push([9], 0);
      if (thr) throw new Error("pr1 boom");
    }
  } });
  p1 = M.mailbox(hp.a, CB, { role: "producer", mode });
  assert.deepEqual([1, 2, 3].map((v) => p1.push([v], 0)), [0, 0, 0], tag + "P1 pushes 3");
  const g2 = () => bl.filter((e) => isReply(e) && e.data.gen === 2).map((e) => e.data);
  if (thr) {
    assert.throws(() => c.drain(), /pr1 boom/, tag + "the drain throws");
    assert.deepEqual(got, [1, 2], tag + "got after the throw");
    assert.equal(inside, 1, tag + "P2 push inside onRecord");
    assert.deepEqual(g2(), [], tag + "no gen-2 answer from the throwing drain");
    assert.equal(c.drain(), 2, tag + "second drain delivers record 2 again and 3");
    assert.deepEqual(got, [1, 2, 2, 3], tag + "got");
  } else {
    assert.equal(c.drain(), 3, tag + "drain 3");
    assert.equal(inside, 1, tag + "P2 push inside onRecord");
    assert.deepEqual(got, [1, 2, 3], tag + "got");
  }
  assert.deepEqual(g2(), [pr1Answer(mode, 2)], tag + "exactly one gen-2 answer");
  assert.equal(p2.push([10], 0), 0, tag + "push after the answer");
  assert.equal(c.drain(), 1, tag + "drain 1");
  assert.equal(got[got.length - 1], 10, tag + "last record");
  assert.equal(c.attached, PR1_SHARES(mode), tag + "consumer attached");
  assert.equal(p2.attached, PR1_SHARES(mode), tag + "P2 attached");
}
test("PR-1 A5: P2 built inside onRecord at record 2 of 3 parks; the drain's finally answers it (all modes, with and without a throw)", TB, () => {
  for (const mode of PR1_MODES) for (const thr of [false, true]) gPr1A5(NS, mode, thr);
});
test("PR-1 A5 control: noFinally (drain() does not adopt) -> P2 never answered: no gen-2 answer", TB, async () => {
  const M = await mutantMod(["if (nx !== null) adopt();", ""]);
  wrong(() => gPr1A5(M, "transfer", false), /A5 transfer: exactly one gen-2 answer/, []);
});

// --- A6: three producers, one drain ------------------------------------------
// P1 pushes 3 (delivered, undrained) and ends; P2 (gen 2) is built, tries 4 pushes (its window never opens: all FULL, so
// accepted 0) and ends; P3 (gen 3). One drain: the latest offer wins, the consumer posts exactly one answer for gen >= 2,
// it is for gen 3, and P3's next push is OK; every record is delivered in order.
function gPr1A6(M, mode) {
  const r = pr1Rig(M, mode), acc1 = [], acc2 = [], acc3 = [], tag = "A6 " + mode + ": ";
  const c = r.cons();
  const p1 = r.prod();
  r.all();
  r.push(p1, acc1, 3);
  r.to(r.b);
  p1.dispose();
  const p2 = r.prod();
  assert.deepEqual(r.push(p2, acc2, 4), [1, 1, 1, 1], tag + "P2 pushes");
  p2.dispose();
  const p3 = r.prod();
  r.all();
  assert.deepEqual(r.answers(2), [], tag + "no answer while the records are undrained");
  assert.equal(c.drain(), 3, tag + "drain 3");
  assert.deepEqual(r.answers(2), [pr1Answer(mode, 3)], tag + "exactly one answer, gen 3");
  r.all();
  assert.equal(acc2.length, 0, tag + "P2 accepted");
  assert.deepEqual(r.push(p3, acc3, 1), [0], tag + "P3 push");
  r.all();
  assert.equal(c.drain(), 1, tag + "drain 1");
  assert.deepEqual(r.got, [1, 2, 3, acc3[0]], tag + "got");
  assert.equal(p3.attached, PR1_SHARES(mode), tag + "P3 attached");
}
test("PR-1 A6: P1, P2, P3, one drain: the latest offer wins, exactly one answer (gen 3), P3 pushes 0 (all modes)", TB, () => {
  for (const mode of PR1_MODES) gPr1A6(NS, mode);
});
test("PR-1 A6 control: firstWins (a parked offer is not replaced) -> the answer is for gen 2", TB, async () => {
  const M = await mutantMod(["nx = { gen: g, sab: m.sab };", "if (nx === null) nx = { gen: g, sab: m.sab };"]);
  wrong(() => gPr1A6(M, "transfer"), /A6 transfer: exactly one answer, gen 3/, [{ id: 0, gen: 2, why: 6 }]);
});

// --- A15: a record that arrives inside the consumer's own ack post() is not a gap (b1/n17.mjs) -------------------------
// The transport delivers the consumer's waiting messages before an ack post() returns. Auto, CAP 4: P1 sends 1..4 on the
// fallback, 1..3 arrive, 4 stays queued; P1 attaches and writes 5 to the SAB; P1 ends, P2 is built. The first drain delivers
// 3 and posts its ack; inside that post record 4 and P2's offer arrive. Record 4 is not missing, only late: no kill, the
// consumer stays attached; the next drain delivers 4 and 5 and adopts P2. Schedule values by hand: P1 pushes 00000, first
// drain 3, got [1..5] then P2's accepted values 7..11 (round 1: its window is closed, FULL; rounds 2-6: OK), lost [].
function gPr1A15(M) {
  const a = { T: new Map(), q: [] }, b = { T: new Map(), q: [] };
  for (const X of [a, b]) X.on = (k, f) => { (X.T.get(k) || X.T.set(k, new Set()).get(k)).add(f); return () => X.T.get(k).delete(f); };
  const to = (X, n = 1e9) => { while (X.q.length && n-- > 0) { const [k, d] = X.q.shift(); for (const f of [...(X.T.get(k) || [])]) f(d); } };
  let pump = false, v = 0;
  const got = [], acc = [];
  a.post = (k, d) => b.q.push([k, { ...d }]);
  b.post = (k, d) => { a.q.push([k, { ...d }]); if (pump) to(b); };
  const push = (p) => { v++; const c = p.push([v], 0); if (c === 0) acc.push(v); return c; };
  const c = M.mailbox(b, CB, { role: "consumer", mode: "auto", onRecord: (x, i) => got.push(x[i]) });
  let p = M.mailbox(a, CB, { role: "producer", mode: "auto" });
  to(a);
  const o = [push(p), push(p), push(p), push(p)];
  to(b, 5); to(a);                         // two offers and records 1..3 arrive; record 4 stays queued
  o.push(push(p));                         // 5 goes to the SAB
  p.dispose();
  p = M.mailbox(a, CB, { role: "producer", mode: "auto" });
  pump = true;
  const d1 = c.drain(), at = c.attached;
  let e = "";
  for (let i = 0; i < 6; i++) { to(b); to(a); to(b); e += push(p); to(b); c.drain(); to(a); }
  const lost = acc.filter((x) => !got.includes(x));
  assert.deepEqual(lost, [], "PR-1 A15: lost");
  assert.deepEqual(got, [1, 2, 3, 4, 5, 7, 8, 9, 10, 11], "PR-1 A15: got");
  assert.equal(o.join(""), "00000", "PR-1 A15: P1 pushes");
  assert.equal(d1, 3, "PR-1 A15: first drain");
  assert.equal(at, true, "PR-1 A15: attached after the first drain");
  assert.equal(e, "100000", "PR-1 A15: P2 pushes");
  assert.deepEqual([p.mode, p.attached, c.attached], ["shared", true, true], "PR-1 A15: both attached");
}
test("PR-1 A15: a record that arrives inside the consumer's ack post() is not a gap: lost [], P2 works", TB, () => gPr1A15(NS));
test("PR-1 A15 control: gapAlways (N17 without fbTail === fbHead) -> records 4 and 5 are lost", TB, async () => {
  const M = await mutantMod(["else if (nx !== null && fbTail === fbHead) kill();", "else if (nx !== null) kill();"]);
  wrong(() => gPr1A15(M), /PR-1 A15: lost/, [4, 5]);
});

// --- A16: an answer lost inside the ack post() is repeated (b1/nest.mjs) ----------------------------------------------
// The transport delivers the consumer's waiting messages inside the drain's ack post() and drops listener throws. P1 sent 3
// fallback records (all received, its own acks stay queued) and ended; P2's offer is handled inside that ack post(); the
// answer's post() throws once. The lost answer must stay visible (acked left behind): the next drain posts an ack of gen 2
// and P2 opens: pushes 1 (closed window), then 0s; nothing lost. Control leg without the throw: P2 pushes all 0.
function gPr1A16(M, mode, nested) {
  const a = { T: new Map(), q: [] }, b = { T: new Map(), q: [] }, tag = "PR-1 A16 " + mode + (nested ? "" : " no throw") + ": ";
  for (const X of [a, b]) X.on = (k, f) => { (X.T.get(k) || X.T.set(k, new Set()).get(k)).add(f); return () => X.T.get(k).delete(f); };
  const to = (X) => { while (X.q.length) { const [k, d] = X.q.shift(); for (const f of [...(X.T.get(k) || [])]) { try { f(d); } catch (e) { if (e.message !== "pr1 T") throw e; } } } };
  let st = 0, v = 0, threw = 0;
  const got = [], acc = [];
  a.post = (k, d) => b.q.push([k, { ...d }]);
  b.post = (k, d) => { if (st === 2) { st = 0; threw++; throw new Error("pr1 T"); } a.q.push([k, { ...d }]); if (st === 1) { st = 2; to(b); st = 0; } };
  const push = (p) => { v++; const c = p.push([v], 0); if (c === 0) acc.push(v); return c; };
  const c = M.mailbox(b, CB, { role: "consumer", mode, onRecord: (x, i) => got.push(x[i]) });
  let p = M.mailbox(a, CB, { role: "producer", mode });
  to(a);
  const o = [push(p), push(p), push(p)];
  to(b); p.dispose(); p = M.mailbox(a, CB, { role: "producer", mode });
  if (nested) st = 1;
  c.drain(); st = 0;
  let e = "";
  for (let i = 0; i < 10; i++) { to(b); to(a); e += push(p); to(b); c.drain(); }
  assert.equal(o.join(""), "000", tag + "P1 pushes");
  assert.equal(threw, nested ? 1 : 0, tag + "nested posts that threw");
  assert.equal(e, nested ? "1000000000" : "0000000000", tag + "P2 pushes");
  assert.deepEqual(acc.filter((x) => !got.includes(x)), [], tag + "lost");
}
test("PR-1 A16: an answer whose post() throws inside the drain's ack post() is repeated by the next drain (all modes)", TB, () => {
  for (const mode of PR1_MODES) { gPr1A16(NS, mode, true); gPr1A16(NS, mode, false); }
});
test("PR-1 A16 control: hiddenAnswer (N37 -> acked = fbHead) -> P2 stays FULL: pushes 1111111111", TB, async () => {
  const M = await mutantMod(["if (cg === g) acked = fbHead;", "acked = fbHead;"]);
  wrong(() => gPr1A16(M, "transfer", true), /PR-1 A16 transfer: P2 pushes/, "1111111111");
});

// --- limit: a dead consumer whose nak why 7 post() throws once (b1/limits.mjs case ii) ---------------------------
// Accepted limit (LEDGER): the why-7 answer is lost, so P2 is never retired and stays FULL; it accepted nothing, so none of
// its records is lost; a new consumer on the same id (P2 re-offers on its hello) opens it. Hand values: 6 pushes [1,1,1,1,1,1];
// after the new consumer 3 pushes [0,0,0] and the drain delivers them.
function gPr1Limit(M, mode) {
  const r = pr1Rig(M, mode), tag = "PR-1 limit " + mode + ": ";
  r.swallow = true;
  const c = r.cons(), acc = [];
  let p = r.prod();
  r.all();
  r.push(p, [], 2);
  r.to(r.b);
  r.b._t.get("lw:mb:rec").forEach((f) => f({ id: 0, gen: 1, v: null }));   // malformed: the consumer fails closed
  assert.equal(c.drain(), 0, tag + "the consumer is dead");
  p.dispose();
  const bp = r.b.post; let armed = true;
  r.b.post = (t, d) => { if (armed && t === "lw:mb:nak" && d.why === 7) { armed = false; throw new Error("pr1 T"); } return bp(t, d); };
  const p2 = r.prod();
  r.all();
  assert.equal(armed, false, tag + "the why-7 post was attempted and threw");
  const codes = [];
  for (let i = 0; i < 6; i++) { r.all(); codes.push(...r.push(p2, acc, 1)); r.all(); c.drain(); r.all(); }
  assert.deepEqual(codes, [1, 1, 1, 1, 1, 1], tag + "P2 stays FULL (not retired)");
  assert.deepEqual(acc, [], tag + "P2 accepted nothing: none of its records is lost");
  c.dispose();
  const got2 = [];
  const c2 = M.mailbox(r.b, CB, { role: "consumer", mode, onRecord: (x, i) => got2.push(x[i]) });
  r.all();
  const after = r.push(p2, acc, 3);
  r.all();
  assert.deepEqual(after, [0, 0, 0], tag + "a new consumer opens P2");
  assert.equal(c2.drain(), 3, tag + "its 3 records are delivered");
  assert.deepEqual(got2, acc, tag + "in order");
}
test("PR-1 limit: a dead consumer whose why-7 nak post() throws once leaves P2 FULL, loses none of P2's records; a new consumer opens it", TB, () => {
  for (const mode of PR1_MODES) gPr1Limit(NS, mode);
});

// ===========================================================================
// PR-1 A7-A14 (H2): a replacement producer on a live consumer. Written from plan-PR1.md ASSERTIONS
// (Addendum 1 included) and LINES-PR1.md; every expected value is the spec's or hand arithmetic noted
// beside it. Names are prefixed pr2. Return codes: OK 0, FULL 1, RETIRED 4, REJECTED 5.
// ===========================================================================

// Two FIFO queues, explicit delivery (the model is .handoff/lanes-w3/A/t0/legs.mjs). X.q = messages
// waiting to be delivered TO X. `_t` is the listener map (sumMbListeners / tap compatible).
function pr2Bus() {
  const mk = () => {
    const x = { _t: new Map(), q: [] };
    x.on = (k, f) => { let s = x._t.get(k); if (!s) { s = new Set(); x._t.set(k, s); } s.add(f); return () => s.delete(f); };
    return x;
  };
  const a = mk(), b = mk();
  a.post = (k, d) => { b.q.push([k, { ...d }]); };
  b.post = (k, d) => { a.q.push([k, { ...d }]); };
  const to = (X, n = Infinity) => {
    let c = 0;
    while (X.q.length && c++ < n) { const [k, d] = X.q.shift(); const s = X._t.get(k); if (s) for (const f of [...s]) f(d); }
  };
  const all = () => { while (a.q.length || b.q.length) { to(a); to(b); } };
  return { a, b, to, all };
}
// kind "sync": syncPair (live objects, delivery inside post()); kind "queued": pr2Bus.
function pr2Net(kind) {
  let n;
  if (kind === "sync") { const [a, b] = syncPair(true); n = { a, b, all() {}, to() {} }; } else n = pr2Bus();
  const p0 = n.a.post;                     // n.sabs: every SAB the producer side offered
  n.sabs = [];
  n.a.post = (k, d) => { if (k === "lw:mb:sab" && d.sab) n.sabs.push(d.sab); return p0.call(n.a, k, d); };
  return n;
}
const pr2Term = (t) => { t.__lwMb.consumer.forEach((f) => { if (f) f(); }); };   // what terminate() does to a consumer
const pr2Nak = (log) => log.filter((e) => e.type === "lw:mb:nak").map((e) => e.data);
const pr2Ack = (log) => log.filter((e) => e.type === "lw:mb:ack").map((e) => e.data);

// --- A7 ---------------------------------------------------------------------
// One consumer (auto), producers in turn: P1 auto (attaches, 2 records undrained); P2 transfer: parked until
// the drain, then nak {gen 2, why 6} (no SAB) and a lossless fallback; P3 auto: ack gen 3, the consumer is
// "shared" again and attached; P4 shared with CAP 8: same stride, CAP word differs -> nak gen 4 why 2, push 5.
function pr2gA7(mb) {
  const [a, b] = syncPair(true), bl = tap(b), got = [];
  const c = mb(b, CB, { role: "consumer", mode: "auto", onRecord: (v, o) => got.push(v[o]) });
  const p1 = mb(a, CB, { role: "producer", mode: "auto" });
  assert.deepEqual([p1.push([1], 0), p1.push([2], 0)], [0, 0], "PR-1 A7: P1 pushes");
  p1.dispose();
  const p2 = mb(a, CB, { role: "producer", mode: "transfer" });
  assert.deepEqual(pr2Nak(bl), [], "PR-1 A7: P2's offer waits for the drain (no reply yet)");
  assert.equal(c.drain(), 2, "PR-1 A7: drain delivers P1's records");
  assert.deepEqual([p2.push([3], 0), p2.push([4], 0)], [0, 0], "PR-1 A7: P2 pushes after the takeover");
  assert.deepEqual(pr2Nak(bl), [{ id: 0, gen: 2, why: 6 }], "PR-1 A7: nak for gen 2");
  assert.equal(c.mode, "transfer", "PR-1 A7: consumer mode after P2");
  assert.equal(c.drain(), 2, "PR-1 A7: drain delivers P2's records");
  assert.deepEqual(got, [1, 2, 3, 4], "PR-1 A7: lossless, in order");
  p2.dispose();
  const p3 = mb(a, CB, { role: "producer", mode: "auto" });
  assert.deepEqual(pr2Ack(bl).filter((m) => m.gen === 3), [{ id: 0, gen: 3, delivered: 0, attached: true }], "PR-1 A7: ack for gen 3");
  assert.equal(c.mode, "shared", "PR-1 A7: consumer mode after P3");
  assert.equal(c.attached, true, "PR-1 A7: consumer attached after P3");
  assert.equal(p3.push([5], 0), 0, "PR-1 A7: P3 pushes");
  assert.equal(c.drain(), 1, "PR-1 A7: drain delivers P3's record");
  p3.dispose();
  const p4 = mb(a, C8, { role: "producer", mode: "shared" });
  assert.deepEqual(pr2Nak(bl).filter((m) => m.gen === 4), [{ id: 0, gen: 4, why: 2 }], "PR-1 A7: nak for gen 4");
  assert.equal(p4.push([6], 0), 5, "PR-1 A7: P4 REJECTED");
  assert.deepEqual(got, [1, 2, 3, 4, 5], "PR-1 A7: got");
}
test("PR-1 A7: producers replaced in turn (auto, transfer lossless, auto, shared CAP 8) on one consumer", TB, () => pr2gA7(mailbox));
test("PR-1 A7 control: modeOnce (a nak'd consumer stays 'transfer' when the next producer attaches)", TB, async () => {
  const M = await mutantMod(['      mode = "shared";\n    } else mode = "transfer";', '      if (mode === "auto") mode = "shared";\n    } else mode = "transfer";']);
  wrong(() => pr2gA7(M.mailbox), /PR-1 A7: consumer mode after P3/, "transfer");
});

// --- A8 (F-02) ----------------------------------------------------------------
// GEN is a positive Int32 and equals the SAB word. Offers by hand over a captured SAB: gen 0 / -1 (word the
// same), undefined, 1.5, "1", 2^31: one nak why 5 each, not attached; then a valid gen-1 offer attaches (the
// bad ones latched nothing). Gen 2 with word 2 attaches; so does a real producer that ended one before it.
function pr2gA8(mb) {
  const sabOf = () => {
    const [a, b] = syncPair(true); let s = null;
    b.on("lw:mb:sab", (m) => { s = m.sab; });
    mb(a, CB, { role: "producer", mode: "shared" });
    return s;
  };
  const cases = [[0, 0], [-1, -1], [undefined, 1], [1.5, 1], ["1", 1], [1n, 1], [2 ** 31, 1]];   // [m.gen, GEN word]
  for (const [g, word] of cases) {
    const name = "PR-1 A8 gen " + String(g);
    const [a, b] = syncPair(true), naks = [], acks = [];
    a.on("lw:mb:nak", (m) => { naks.push({ ...m }); });
    a.on("lw:mb:ack", (m) => { acks.push({ ...m }); });
    const c = mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });
    const sab = sabOf(), w = new Int32Array(sab);
    Atomics.store(w, GEN, word);
    a.post("lw:mb:sab", { id: 0, gen: g, sab });
    assert.equal(naks.length, 1, name + ": one nak");
    assert.equal(naks[0].why, 5, name + ": why");
    assert.ok(Object.is(naks[0].gen, g), name + ": the nak echoes the gen");
    assert.deepEqual([c.attached, acks.length], [false, 0], name + ": not attached, no ack");
    Atomics.store(w, GEN, 1);
    a.post("lw:mb:sab", { id: 0, gen: 1, sab });
    assert.deepEqual([c.attached, acks.length, acks[0] && acks[0].gen], [true, 1, 1], name + ": a valid gen-1 offer then attaches");
  }
  {
    const [a, b] = syncPair(true), acks = [];
    a.on("lw:mb:ack", (m) => { acks.push({ ...m }); });
    const c = mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });
    const sab = sabOf();
    Atomics.store(new Int32Array(sab), GEN, 2);
    a.post("lw:mb:sab", { id: 0, gen: 2, sab });
    assert.deepEqual([c.attached, acks.length, acks[0] && acks[0].gen], [true, 1, 2], "PR-1 A8: gen 2 with word 2 attaches");
  }
  {
    const [a, b] = syncPair(true), al = tap(a);
    mb(a, CB, { role: "producer", mode: "shared" }).dispose();   // ends before any consumer exists: the next one is gen 2
    const c = mb(b, CB, { role: "consumer", mode: "shared", onRecord() {} });
    const p2 = mb(a, CB, { role: "producer", mode: "shared" });
    const offers = al.filter((e) => e.type === "lw:mb:sab");
    assert.equal(offers[offers.length - 1].data.gen, 2, "PR-1 A8: the second producer offers gen 2");
    assert.deepEqual([c.attached, p2.attached], [true, true], "PR-1 A8: the real gen-2 producer's GEN word equals its meta.gen");
  }
}
test("PR-1 A8: GEN must be a positive Int32 equal to the SAB word (0, -1, undefined, 1.5, '1', 2^31 -> nak 5)", TB, () => pr2gA8(mailbox));
test("PR-1 A8 control: noPositive (gen 0 / -1 pass the validity check) -> 0 replies", TB, async () => {
  const M = await mutantMod(["|| g < 1) {", ") {"]);
  wrong(() => pr2gA8(M.mailbox), /PR-1 A8 gen 0: one nak/, 0);
});
test("PR-1 A8 control: genWord (word 64 always 1) -> the gen-2 producer is naked", TB, async () => {
  const M = await mutantMod(["Atomics.store(i32, 64, gen);", "Atomics.store(i32, 64, 1);"]);
  wrong(() => pr2gA8(M.mailbox), /PR-1 A8: the real gen-2 producer's GEN word/, [false, false]);
});


// --- A9 dead consumer ----------------------------------------------------------
// A consumer that failed closed answers a gen >= 2 offer once with nak {gen 2, why 7}; the producer retires
// (pushes 4) and its registry entry is gone (a nak delivered inside the constructor must not re-register it).
// (a) killed by a malformed record, then P2; (b) killed by a corrupt TAIL while P2's offer is parked: the
// kill itself answers it.
function pr2gA9(mb, kind, how, p2mode) {
  const name = "PR-1 A9 " + kind + " " + how + " " + p2mode, n = pr2Net(kind), bl = tap(n.b);
  const c = mb(n.b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  if (how === "bad rec") {
    const p1 = mb(n.a, CB, { role: "producer", mode: "transfer" }); n.all();
    n.a.post("lw:mb:rec", { id: 0, gen: 1, v: "bad" }); n.all();
    assert.equal(c.drain(), 0, name + ": the killed consumer delivers nothing");
    p1.dispose();
  }
  const p1 = how === "bad rec" ? null : mb(n.a, CB, { role: "producer", mode: "auto" });
  if (p1 !== null) {
    n.all();
    assert.deepEqual([p1.push([1], 0), p1.push([2], 0)], [0, 0], name + ": P1 pushes");
    p1.dispose();
  }
  const p2 = mb(n.a, CB, { role: "producer", mode: p2mode }); n.all();
  if (how === "corrupt tail") {
    assert.equal(n.sabs.length > 0, true, name + ": P1's SAB was offered");
    Atomics.store(new Int32Array(n.sabs[0]), TAIL, 99);       // 99 is outside [HEAD, HEAD + CAP]
    assert.equal(c.drain(), 0, name + ": the corrupt-TAIL drain delivers nothing");
    n.all();
  }
  assert.deepEqual(pr2Nak(bl).filter((m) => m.gen === 2), [{ id: 0, gen: 2, why: 7 }], name + ": one nak gen 2 why 7");
  assert.deepEqual([0, 1, 2, 3, 4].map((i) => p2.push([i], 0)), [4, 4, 4, 4, 4], name + ": pushes");
  assert.equal(c.attached, false, name + ": consumer dead");
  assert.equal(n.a.__lwMb.producer.size, 0, name + ": producer registry");
}
function pr2A9all(mb, kinds) {
  for (const kind of kinds) for (const how of ["bad rec", "corrupt tail"]) for (const m of ["transfer", "auto"]) pr2gA9(mb, kind, how, m);
}
test("PR-1 A9: a dead consumer answers a replacement producer with nak why 7 (queued and sync)", TB, () => pr2A9all(mailbox, ["queued", "sync"]));
test("PR-1 A9 control: deadSilent (a dead lane's sab listener says nothing) -> no nak", TB, async () => {
  const M = await mutantMod(['if (g > 1) { transport.post("lw:mb:nak", { id: id, gen: g, why: 7 }); sg = g; }', "if (g > 1) { sg = g; }"]);
  wrong(() => pr2A9all(M.mailbox, ["queued"]), /one nak gen 2 why 7/, []);
});
test("PR-1 A9 control: killNoAnswer (kill() drops the parked offer silently) -> no nak", TB, async () => {
  const M = await mutantMod(['if (x !== null) transport.post("lw:mb:nak", { id: id, gen: x.gen, why: 7 });', "if (x !== null) { }"]);   // B3b-2: kill()'s line has an else (the bye) now
  wrong(() => pr2gA9(M.mailbox, "queued", "corrupt tail", "transfer"), /one nak gen 2 why 7/, []);
});
test("PR-1 A9 control: nak7Ignored (the producer takes why 7 as an ordinary nak) -> window opens, [0,0,0,0,1]", TB, async () => {
  const M = await mutantMod(["if (m.why === 7) { retire(false); return; }", ""]);
  wrong(() => pr2gA9(M.mailbox, "queued", "bad rec", "transfer"), /A9 queued bad rec transfer: pushes/, [0, 0, 0, 0, 1]);
});
test("PR-1 A9 control: regUnguarded (a sync nak 7 inside the constructor, then reg.set) -> registry 1", TB, async () => {
  const M = await mutantMod(["if (gate !== 4) reg.set(id, function () { retire(false); });", "reg.set(id, function () { retire(false); });"]);
  wrong(() => pr2gA9(M.mailbox, "sync", "bad rec", "transfer"), /A9 sync bad rec transfer: producer registry/, 1);
});

// --- A10 gap ------------------------------------------------------------------
// P1 auto: 3 fallback records sent (the window opened by hello, no verdict yet), the last one dropped by the
// transport, then the verdict and 2 SAB records. P2's offer proves the missing record cannot arrive: the
// drain delivers the 2 it has, then the gap kills the lane (attached false) and P2 is answered (push 4).
function pr2gA10(mb) {
  const n = pr2Bus(), got = [];
  const c = mb(n.b, CB, { role: "consumer", mode: "auto", onRecord: (v, o) => got.push(v[o]) });
  const p1 = mb(n.a, CB, { role: "producer", mode: "auto" });
  n.to(n.a);                                                  // hello: P1's window opens
  assert.deepEqual([p1.push([1], 0), p1.push([2], 0), p1.push([3], 0)], [0, 0, 0], "PR-1 A10: 3 fallback records");
  n.to(n.b, 4);                                               // 2 offers, rec 1, rec 2 reach the consumer
  assert.equal(n.b.q.length, 1, "PR-1 A10: record 3 is the one left in the queue");
  n.b.q.length = 0;                                           // the transport drops it
  n.to(n.a);                                                  // the attaching ack: P1 goes to the SAB, FBN 3
  assert.equal(p1.attached, true, "PR-1 A10: P1 attached");
  assert.deepEqual([p1.push([4], 0), p1.push([5], 0)], [0, 0], "PR-1 A10: 2 SAB records");
  p1.dispose();
  const p2 = mb(n.a, CB, { role: "producer", mode: "auto" });
  n.all();
  const d = c.drain();
  assert.equal(c.attached, false, "PR-1 A10: the gap detaches the consumer");
  assert.equal(d, 2, "PR-1 A10: drain");
  assert.deepEqual(got, [1, 2], "PR-1 A10: got");
  n.all();
  assert.equal(p2.push([6], 0), 4, "PR-1 A10: P2 is answered (RETIRED)");
}
test("PR-1 A10: a parked replacement offer turns a fallback gap into a kill (drain 2, detached, P2 push 4)", TB, () => pr2gA10(mailbox));
test("PR-1 A10 control: gapWaits (fbGate ignores the parked offer) -> the consumer stays attached", TB, async () => {
  const M = await mutantMod(["else if (nx !== null && fbTail === fbHead) kill();", ""]);
  wrong(() => pr2gA10(M.mailbox), /PR-1 A10: the gap detaches the consumer/, true);
});

// --- A11 seal / dispose with an offer parked -------------------------------------
// terminate() with P2 parked and 3 records left: drain 3, then no lw:mb post at all; dispose() with P2 parked:
// drain 0, no post. (Pins on b3b1, whose P2 offer is ignored.)
function pr2gA11(mb, how) {
  const name = "PR-1 A11 " + how, [a, b] = syncPair(true), bl = tap(b), got = [];
  const c = mb(b, CB, { role: "consumer", mode: "auto", onRecord: (v, o) => got.push(v[o]) });
  const p1 = mb(a, CB, { role: "producer", mode: "auto" });
  assert.deepEqual([p1.push([1], 0), p1.push([2], 0), p1.push([3], 0)], [0, 0, 0], name + ": P1 pushes");
  p1.dispose();
  mb(a, CB, { role: "producer", mode: "auto" });                // P2: parked behind 3 records
  const mark = bl.length;
  if (how === "terminate") pr2Term(b); else c.dispose();
  const d = c.drain();
  assert.equal(bl.slice(mark).filter((e) => e.type.startsWith("lw:mb:")).length, 0, name + ": lw:mb posts after it");
  assert.equal(d, how === "terminate" ? 3 : 0, name + ": drain");
  assert.deepEqual(got, how === "terminate" ? [1, 2, 3] : [], name + ": got");
  assert.equal(c.drain(), 0, name + ": second drain");
  assert.equal(bl.slice(mark).filter((e) => e.type.startsWith("lw:mb:")).length, 0, name + ": lw:mb posts after the second drain");
}
test("PR-1 A11: terminate() with an offer parked delivers the 3 records and posts nothing (pin on b3b1)", TB, () => pr2gA11(mailbox, "terminate"));
test("PR-1 A11: dispose() with an offer parked drains 0 and posts nothing (pin on b3b1)", TB, () => pr2gA11(mailbox, "dispose"));
test("PR-1 A11 control: sealKeepsNx (seal() leaves the parked offer) -> 1 post", TB, async () => {
  const M = { mailbox: (await importText(cutAfter(SRC, "sealed = true; vd = true;", "nx = null;"))).mailbox };
  wrong(() => pr2gA11(M.mailbox, "terminate"), /PR-1 A11 terminate: lw:mb posts after it/, 1);
});

// --- A12 lost answer, remount ----------------------------------------------------------
// P2's ack post() throws once, before sending: drain() throws; the next drain posts {gen 2, delivered 0,
// attached true} and P2 pushes 0.
function pr2gA12a(mb) {
  const [a, b] = syncPair(true), bl = tap(b), got = [];
  let boom = false;
  const bp = b.post;                                          // the tap is the inner post: a throw sends nothing
  b.post = (t, d) => { if (boom && t === "lw:mb:ack") { boom = false; throw new Error("pr2-boom"); } return bp(t, d); };
  const c = mb(b, CB, { role: "consumer", mode: "auto", onRecord: (v, o) => got.push(v[o]) });
  const p1 = mb(a, CB, { role: "producer", mode: "auto" });
  assert.equal(p1.push([1], 0), 0, "PR-1 A12: P1 pushes");
  p1.dispose();
  const p2 = mb(a, CB, { role: "producer", mode: "auto" });
  boom = true;
  let thrown = null;
  try { c.drain(); } catch (e) { thrown = e; }
  c.drain();
  assert.equal(p2.push([2], 0), 0, "PR-1 A12: P2 pushes after the repost");
  assert.deepEqual(pr2Ack(bl).filter((m) => m.gen === 2), [{ id: 0, gen: 2, delivered: 0, attached: true }], "PR-1 A12: the repost");
  assert.ok(thrown !== null && /pr2-boom/.test(thrown.message), "PR-1 A12: the first drain threw the post error");
  assert.equal(c.drain(), 1, "PR-1 A12: P2's record is delivered");
  assert.deepEqual(got, [1, 2], "PR-1 A12: got");
}
test("PR-1 A12: a lost answer to the replacement is reposted by the next drain", TB, () => pr2gA12a(mailbox));
test("PR-1 A12 control: noRepost (acked is not left behind) -> P2 stays FULL", TB, async () => {
  const M = await mutantMod(["acked = ~fbHead;", ""]);
  wrong(() => pr2gA12a(M.mailbox), /PR-1 A12: P2 pushes after the repost/, 1);
});
// Pin: a consumer remounted (same id) under a gen-2 transfer producer: 8 push / drain rounds, all 0. The
// record carries the gen (a remounted consumer learns it from the record), so its acks carry the right gen.
function pr2gA12b(mb) {
  const [a, b] = syncPair(true), got = [];
  mb(a, CB, { role: "producer", mode: "transfer" }).dispose();    // gen 2 next
  const p2 = mb(a, CB, { role: "producer", mode: "transfer" });
  const onRecord = (v, o) => got.push(v[o]);
  mb(b, CB, { role: "consumer", mode: "transfer", onRecord }).dispose();
  const c = mb(b, CB, { role: "consumer", mode: "transfer", onRecord });
  const codes = [];
  for (let i = 0; i < 8; i++) { codes.push(p2.push([i], 0)); c.drain(); }
  assert.deepEqual(codes, [0, 0, 0, 0, 0, 0, 0, 0], "PR-1 A12 remount: 8 rounds");
  assert.deepEqual(got, [0, 1, 2, 3, 4, 5, 6, 7], "PR-1 A12 remount: got");
}
test("PR-1 A12 pin: a consumer remounted under a gen-2 transfer producer: 8 rounds all 0", TB, () => pr2gA12b(mailbox));
// N8 is b3b1's text again (the hello re-offer is idle: a record carries the gen, N33), so the control is noRecGen
// ALONE: without the gen in the record a remounted consumer acks gen 1 to the gen-2 producer and its window
// shrinks for good (FULL after 4); the A12 remount pin catches it by itself.
test("PR-1 A12 control: noRecGen (records carry no gen) -> the remount pin gives FULL after 4", TB, async () => {
  const M = await mutantMod(['transport.post("lw:mb:rec", { id: id, gen: gen, v: v });', 'transport.post("lw:mb:rec", { id: id, v: v });']);
  wrong(() => pr2gA12b(M.mailbox), /PR-1 A12 remount: 8 rounds/, [0, 0, 0, 0, 1, 1, 1, 1]);
});

// --- A13 retention and GC ---------------------------------------------------------------
// One live consumer, 64 replacements per mode, 2 records each: delivered 128 per mode; before dispose the
// consumer holds 2 lw:mb listeners and the producer side 0, hold.gen is 1 + 64. After dispose and 3 settles:
// nothing tracked (producers, metas, SABs, both transports, the consumer), no listener, empty Maps. The
// control pins one SAB: the tracker must still see >= 1. Child node: plain `npm test` has no --expose-gc.
function pr2a13(pin) {
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const { syncPair, settleAll, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
    'const pin = process.argv[process.argv.length - 2] === "pin";',
    'const { tracker } = makeTracker();',
    'const cfg = { capacity: 4, words: 1 }, out = {}, pinned = [];',
    'const lis = (t) => { let n = 0; for (const [k, v] of t._t) if (k.startsWith("lw:mb:")) n += v.size; return n; };',
    'function rep(a, b, c, mode, k) {',
    '  const p = mailbox(a, cfg, { role: "producer", mode });',
    '  p.push([k], 0); p.push([k], 0);',
    '  c.drain(); p.dispose();',
    '  tracker.track(p, NOOP_CLEANUP, "prod-" + mode);',
    '}',
    'function run(mode) {',
    '  const [a, b] = syncPair(true); let delivered = 0;',
    '  const post0 = a.post.bind(a);',
    '  a.post = (k, d) => {',
    '    if (k === "lw:mb:sab") { tracker.track(d, NOOP_CLEANUP, "meta-" + mode); if (d.sab) { tracker.track(d.sab, NOOP_CLEANUP, "sab-" + mode); if (pin && pinned.length === 0) pinned.push(d.sab); } }',
    '    return post0(k, d);',
    '  };',
    '  const c = mailbox(b, cfg, { role: "consumer", mode, onRecord() { delivered++; } });',
    '  for (let k = 0; k < 64; k++) rep(a, b, c, mode, k);',
    '  const o = { delivered, cons: lis(b), prod: lis(a), gen: a.__lwMb.gen };',
    '  c.dispose();',
    '  o.left = lis(a) + lis(b);',
    '  o.maps = a.__lwMb.producer.size + a.__lwMb.consumer.size + b.__lwMb.producer.size + b.__lwMb.consumer.size;',
    '  out[mode] = o;',
    '  tracker.track(a, NOOP_CLEANUP, "pair-" + mode); tracker.track(b, NOOP_CLEANUP, "pair-" + mode); tracker.track(c, NOOP_CLEANUP, "cons-" + mode);',
    '}',
    'for (const mode of ["transfer", "auto", "shared"]) run(mode);',
    'await settleAll();',
    'console.log(JSON.stringify({ size: tracker.size(), out, pinned: pinned.length }));',
  ].join("\n");
  const r = spawnText(["--expose-gc", "--input-type=module", "-e", src, pin ? "pin" : "free", harness], SRC, 60000);
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
test("PR-1 A13: 64 replacements per mode on one consumer deliver 128, hold gen 65, and leave nothing tracked", TB, () => {
  const r = pr2a13(false);
  for (const mode of ["transfer", "auto", "shared"]) {
    const o = r.out[mode];
    assert.equal(o.delivered, 128, "PR-1 A13 " + mode + ": delivered");
    assert.deepEqual([o.cons, o.prod], [2, 0], "PR-1 A13 " + mode + ": listeners before dispose (consumer, producer side)");
    assert.equal(o.gen, 65, "PR-1 A13 " + mode + ": hold.gen");
    assert.deepEqual([o.left, o.maps], [0, 0], "PR-1 A13 " + mode + ": listeners and Maps after dispose");
  }
  assert.equal(r.size, 0, "PR-1 A13: tracked state retained after 3 settles");
});
test("PR-1 A13 control: one pinned SAB keeps the tracker at >= 1", TB, () => {
  const r = pr2a13(true);
  assert.equal(r.pinned, 1, "PR-1 A13 control: a SAB was pinned");
  assert.ok(r.size >= 1, "the tracker must see the pinned SAB");
});

// --- A14 consumer remount (AD1-3) ----------------------------------------------------------
// FIFO bus. Shared: values are pushed 1, 2, 3 ... across producers; got must equal the accepted sequence.
function pr2Seq() {
  let seq = 0; const acc = [];
  return { acc, push(p, k) { const o = []; for (let i = 0; i < k; i++) { const x = ++seq; const c = p.push([x], 0); if (c === 0) acc.push(x); o.push(c); } return o; } };
}
// (a) P1 (gen 1, transfer) + A, handshake done; A.dispose(), B (same id) in the same block; P1 pushes 3 and they
// reach B undrained, but B never sees an offer (a gen-1 producer does not re-offer after its nak); P1.dispose();
// P2. Got = P1's 3, then P2's; lost 0; the last 4 pushes of P2 are all 0.
function pr2gA14a(mb) {
  const n = pr2Bus(), got = [], s = pr2Seq(), onRecord = (v, o) => got.push(v[o]);
  const A = mb(n.b, CB, { role: "consumer", mode: "transfer", onRecord });
  const p1 = mb(n.a, CB, { role: "producer", mode: "transfer" });
  n.all();
  A.dispose();
  const B = mb(n.b, CB, { role: "consumer", mode: "transfer", onRecord });
  n.all();                                                    // B's hello reaches P1: no re-offer
  assert.deepEqual(s.push(p1, 3), [0, 0, 0], "PR-1 A14a: P1 pushes");
  n.all();                                                    // the 3 records reach B, undrained
  p1.dispose();
  const p2 = mb(n.a, CB, { role: "producer", mode: "transfer" });
  n.all();
  B.drain(); n.all();
  let end = [];
  for (let i = 0; i < 12; i++) { n.all(); end = s.push(p2, 2).concat(end).slice(0, 4); n.all(); B.drain(); n.all(); }
  assert.deepEqual(got.slice(0, 3), [1, 2, 3], "PR-1 A14a: P1's 3 first");
  assert.deepEqual(got, s.acc, "PR-1 A14a: got is the accepted sequence (lost 0, in order)");
  assert.deepEqual(end, [0, 0, 0, 0], "PR-1 A14a: end");
}
// (b) a producer ends before any consumer exists; P2 (gen 2) + A, handshake done, 4 pushes in flight;
// A.dispose(), B (same id) in the same block; B drains before P2's re-offer reaches it; then 8 push / drain
// rounds: all accepted, lost 0. (A pin on b3b1.)
function pr2gA14b(mb) {
  const n = pr2Bus(), got = [], s = pr2Seq(), onRecord = (v, o) => got.push(v[o]);
  mb(n.a, CB, { role: "producer", mode: "transfer" }).dispose();
  n.a.q.length = 0; n.b.q.length = 0;                         // no consumer existed: the typed plane drops them
  const p2 = mb(n.a, CB, { role: "producer", mode: "transfer" });
  n.b.q.length = 0;
  const A = mb(n.b, CB, { role: "consumer", mode: "transfer", onRecord });
  n.all();
  assert.deepEqual(s.push(p2, 4), [0, 0, 0, 0], "PR-1 A14b: 4 pushes in flight");
  A.dispose();
  const B = mb(n.b, CB, { role: "consumer", mode: "transfer", onRecord });
  n.to(n.b);                                                  // the 4 records reach B; B's hello waits for P2
  B.drain();                                                  // before P2's re-offer reaches B
  n.all();
  const codes = [];
  for (let i = 0; i < 8; i++) { codes.push(s.push(p2, 1)[0]); n.all(); B.drain(); n.all(); }
  assert.deepEqual(codes, [0, 0, 0, 0, 0, 0, 0, 0], "PR-1 A14b: 8 rounds");
  assert.deepEqual(got, s.acc, "PR-1 A14b: got is the accepted sequence (lost 0, in order)");
  assert.equal(got.length, 12, "PR-1 A14b: 4 + 8 delivered");
}
test("PR-1 A14a: a consumer remounted over undrained records, then a replacement producer: lost 0", TB, () => pr2gA14a(mailbox));
test("PR-1 A14b: a consumer remounted under a gen-2 producer with records in flight: lost 0 (pin on b3b1)", TB, () => pr2gA14b(mailbox));
test("PR-1 A14 control: serveUnknown (an offer is served while cg is 0, records carry no learned gen) -> a lane is killed", TB, async () => {
  const M = await mutantMod(["if (g === (cg || 1)) serve(); else adopt();", "if (cg === 0 || g === cg) serve(); else adopt();"], ["if (cg === 0) cg = m.gen | 0;", ""]);
  let e = null;
  try { pr2gA14a(M.mailbox); } catch (x) { e = x; }
  assert.ok(e !== null, "serveUnknown must fail A14a");
  assert.match(e.message, /PR-1 A14a: (got is the accepted sequence|end)/);
});
test("PR-1 A14 control: noRecGen (a record carries no gen) -> P2's window shrinks for good", TB, async () => {
  const M = await mutantMod(["transport.post(\"lw:mb:rec\", { id: id, gen: gen, v: v });", "transport.post(\"lw:mb:rec\", { id: id, v: v });"]);
  let e = null;
  try { pr2gA14b(M.mailbox); } catch (x) { e = x; }
  assert.ok(e !== null, "noRecGen must fail A14b");
  assert.match(e.message, /PR-1 A14b: 8 rounds/);
  assert.equal(e.actual.filter((x) => x === 1).length > 0, true, "FULL appears");
});

// --- A17: an answer lost inside serve()'s own post() is repeated -------------------------------------------------------
// The consumer answers P2; inside that post() P2 is replaced, P3's offer arrives and ITS answer's post() throws once. The lost
// answer must stay visible (acked left behind): the next drain posts an ack of gen 3 and P3 opens: pushes 1, then 0s.
function gPr1A17(M, mode) {
  const r = pr1Rig(M, mode), tag = "PR-1 A17 " + mode + ": ", acc = [], p0 = r.b.post;
  let p = null, st = 0, threw = 0;
  r.swallow = true;
  r.b.post = (t, d) => {
    if (st === 2) { st = 0; threw++; throw new Error("pr1 T"); }
    p0(t, d);
    if (st === 1 && d.gen === 2) { p.dispose(); p = r.prod(); st = 2; r.to(r.b); }
  };
  const c = r.cons();
  p = r.prod(); r.all();
  r.push(p, acc, 2); r.to(r.b);
  p.dispose(); p = r.prod(); r.to(r.b);
  st = 1; c.drain();
  assert.equal(threw, 1, tag + "nested answers that threw");
  const e = [];
  for (let i = 0; i < 6; i++) { r.all(); e.push(...r.push(p, acc, 1)); r.to(r.b); c.drain(); }
  assert.deepEqual(e, [1, 0, 0, 0, 0, 0], tag + "P3 pushes");
  assert.deepEqual(r.got, acc, tag + "got");
}
test("PR-1 A17: an answer whose post() throws inside serve()'s own post() is repeated by the next drain (all modes)", TB, () => { for (const mode of PR1_MODES) gPr1A17(NS, mode); });
test("PR-1 A17 control: serveHides (N25 unconditional) -> P3 stays FULL", TB, async () => {
  const M = await mutantMod(["if (cg === g) acked = a;", "acked = a;"]);
  wrong(() => gPr1A17(M, "transfer"), /PR-1 A17 transfer: P3 pushes/, [1, 1, 1, 1, 1, 1]);
});

// --- A18: a why 7 replayed inside on("lw:mb:nak") leaves no listener --------------------------------------------------
function gPr1A18(M) {
  const mk = () => { const _t = new Map(), buf = []; return { _t,
    on(k, f) { (_t.get(k) || _t.set(k, new Set()).get(k)).add(f); for (let i = 0; i < buf.length;) { if (buf[i][0] === k) f(buf.splice(i, 1)[0][1]); else i++; } return () => _t.get(k).delete(f); },
    in(k, d) { const s = _t.get(k); if (s && s.size) for (const f of [...s]) f(d); else buf.push([k, d]); } }; };
  const a = mk(), b = mk();
  a.post = (k, d) => b.in(k, { ...d }); b.post = (k, d) => a.in(k, { ...d });
  M.mailbox(a, CB, { role: "producer", mode: "transfer" }).dispose();
  M.mailbox(b, CB, { role: "consumer", mode: "transfer", onRecord() {} });   // its hello waits on side a
  b.in("lw:mb:rec", { id: 0, gen: 1, v: null });                             // it fails closed
  const p = M.mailbox(a, CB, { role: "producer", mode: "transfer" });
  assert.equal(p.push([1], 0), 4, "PR-1 A18: push");
  assert.equal(sumMbListeners(a), 0, "PR-1 A18: producer listeners left");
  assert.equal(a.__lwMb.producer.size, 0, "PR-1 A18: registry");
}
test("PR-1 A18: a why 7 replayed inside on('lw:mb:nak') leaves no listener and no registry entry", TB, () => gPr1A18(NS));

// --- A19: missing teeth found by review 1 (each kills one PR-1 line mutant) --------------------------------------------
test("PR-1 A19a: a producer whose constructor threw after its offer was sent uses up its generation", TB, () => {
  for (const mode of PR1_MODES) {
    const [a, b] = syncPair(true), got = [], p0 = a.post; let boom = true;
    const c = mailbox(b, CB, { role: "consumer", mode, onRecord: (v, o) => got.push(v[o]) });
    a.post = (t, d) => { p0.call(a, t, d); if (boom && t === "lw:mb:sab") { boom = false; throw new Error("pr1 T"); } };
    assert.throws(() => mailbox(a, CB, { role: "producer", mode }), /pr1 T/);
    const p = mailbox(a, CB, { role: "producer", mode });
    assert.deepEqual([p.push([1], 0), c.drain(), p.push([2], 0), c.drain()], [0, 1, 0, 1], "PR-1 A19a " + mode);
    assert.deepEqual(got, [1, 2], "PR-1 A19a got " + mode);
  }
});
test("PR-1 A19b: a kill whose why-7 post() throws has already torn the lane down", TB, () => {
  const r = pr1Rig(NS, "auto"), c = r.cons(), p = r.prod(), p0 = r.b.post;
  r.all(); r.push(p, [], 2); p.dispose(); r.prod(); r.all();
  Atomics.store(new Int32Array(r.log.find((e) => e.type === "lw:mb:sab").data.sab), TAIL, 99);
  r.b.post = (t, d) => { if (t === "lw:mb:nak") throw new Error("pr1 T"); p0(t, d); };
  assert.throws(() => c.drain(), /pr1 T/);
  assert.equal(c.attached, false, "PR-1 A19b: detached");
  assert.equal(c.drain(), 0, "PR-1 A19b: dead");
});
test("PR-1 A19c pin: an idle drain() posts nothing, before and after a replacement", TB, () => {
  for (const mode of PR1_MODES) {
    const r = pr1Rig(NS, mode), c = r.cons(); let p = r.prod();
    r.all(); r.push(p, [], 3); r.all(); c.drain(); r.all();
    let n = r.log.length; c.drain(); c.drain();
    assert.equal(r.log.length, n, "PR-1 A19c " + mode + ": idle drains");
    p.dispose(); p = r.prod(); r.all(); n = r.log.length; c.drain(); c.drain();
    assert.equal(r.log.length, n, "PR-1 A19c " + mode + ": idle drains after the replacement");
  }
});
test("PR-1 A19d: attached goes false when a transfer producer replaces an attached one", TB, () => {
  const [a, b] = syncPair(true), c = mailbox(b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  mailbox(a, CB, { role: "producer", mode: "auto" }).dispose();
  mailbox(a, CB, { role: "producer", mode: "transfer" });
  assert.deepEqual([c.mode, c.attached], ["transfer", false]);
});
test("PR-1 A19e pin: dispose() inside onRecord at the last record with an offer parked posts nothing", TB, () => {
  for (const mode of PR1_MODES) {
    const r = pr1Rig(NS, mode), posts = () => r.log.filter((e) => e.from === "b").length;
    const c = mailbox(r.b, CB, { role: "consumer", mode, onRecord() { c.dispose(); } }), p = r.prod();
    r.all(); r.push(p, [], 1); p.dispose(); r.prod(); r.all();
    const n = posts();
    assert.equal(c.drain(), 1, "PR-1 A19e " + mode + ": drain");
    assert.deepEqual([posts() - n, c.attached], [0, false], "PR-1 A19e " + mode + ": posts, attached");
  }
});
test("PR-1 A19f pin: a parked offer whose producer ended is not answered (sync transport, live meta)", TB, () => {
  const [a, b] = syncPair(true), bl = tap(b), c = mailbox(b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  const p1 = mailbox(a, CB, { role: "producer", mode: "auto" });
  p1.push([1], 0); p1.dispose();
  mailbox(a, CB, { role: "producer", mode: "auto" }).dispose();
  assert.equal(c.drain(), 1);
  assert.deepEqual([bl.filter((e) => isReply(e) && e.data.gen === 2).length, c.mode], [0, "shared"]);
});
test("PR-1 A19g pin: a refusal does not hide an unacked count", TB, () => {
  const hp = heldPair(["lw:mb:sab"]), p0 = hp.b.post; let boom = false;
  hp.b.post = (t, d) => { if (boom && t === "lw:mb:ack") { boom = false; throw new Error("pr1 T"); } return p0.call(hp.b, t, d); };
  const p = mailbox(hp.a, CB, { role: "producer", mode: "transfer" });
  const c = mailbox(hp.b, CB, { role: "consumer", mode: "transfer", onRecord() {} });
  assert.deepEqual([1, 2, 3, 4].map((v) => p.push([v], 0)), [0, 0, 0, 0]);
  boom = true; assert.throws(() => c.drain(), /pr1 T/);
  hp.release("lw:mb:sab");
  c.drain();
  assert.equal(p.push([5], 0), 0, "PR-1 A19g: the window is back");
});
test("PR-1 A19h: a dead consumer ignores an invalid gen and answers one gen once", TB, () => {
  const [a, b] = syncPair(true), bl = tap(b);
  mailbox(b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  a.post("lw:mb:rec", { id: 0, gen: 1, v: "bad" });
  a.post("lw:mb:sab", { id: 0, gen: 0, sab: null });
  a.post("lw:mb:sab", { id: 0, gen: 2, sab: null }); a.post("lw:mb:sab", { id: 0, gen: 2, sab: null });
  assert.deepEqual(pr2Nak(bl), [{ id: 0, gen: 2, why: 7 }]);
});
test("PR-1 A19i: a throwing off() inside a why-7 refusal does not reach the transport", TB, () => {
  const [a, b] = syncPair(true), on0 = a.on;
  mailbox(a, CB, { role: "producer", mode: "auto" }).dispose();
  mailbox(b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  a.post("lw:mb:rec", { id: 0, gen: 1, v: "bad" });
  a.on = (t, f) => { const o = on0.call(a, t, f); return () => { o(); throw new Error("off-boom"); }; };
  assert.equal(mailbox(a, CB, { role: "producer", mode: "auto" }).push([1], 0), 4);
});

// =====================================================================================================================
// PR-1b: the producer repeats an offer whose post() threw (owed), and a hello after the consumer ended re-offers
// without the SAB. Hand values: plan-PR1b.md A20-A25. CAP 4, W 1, gen 2 unless said. "pin" = passes on the parked build.
// =====================================================================================================================
const PR1B_ZEROS = (n) => new Array(n).fill(0), PR1B_FILL = (n, v) => new Array(n).fill(v);
// mutant by regexp (whitespace-proof): exactly one match or the source drifted
const mutantRe = (re, to) => {
  const n = (SRC.match(new RegExp(re.source, "g")) || []).length;
  if (n !== 1) throw new Error("MP: source drifted -- /" + re.source + "/ matches " + n + " times, expected 1");
  return importText(SRC.replace(re, to));
};
const PR1B_NULL = "if (gen !== 1 && i32 !== null && Atomics.load(i32, 65) !== 0) meta.sab = null;";
const PR1B_SLOW = "if (credit === 0) { if (owed && !open) offer(); return 1; }";

// A20 (probe D2): P2 (gen 2) exists before the consumer; the re-offer its hello triggers throws once.
function gPr1bA20(M, mode) {
  const r = pr1Rig(M, mode), tag = "PR-1b A20 " + mode + ": ", acc = [], p0 = r.a.post;
  let boom = false, threw = 0;
  r.swallow = true;
  r.a.post = (t, d) => { if (boom && t === "lw:mb:sab") { boom = false; threw++; throw new Error("pr1 T"); } p0(t, d); };
  M.mailbox(r.a, CB, { role: "producer", mode }).dispose();   // the next producer is gen 2
  const p = r.prod(); r.to(r.b);                              // its offer reaches nobody
  const c = r.cons(); boom = true; r.to(r.a);
  assert.equal(threw, 1, tag + "re-offer posts that threw");
  const e = [];
  for (let i = 0; i < 12; i++) { r.all(); e.push(...r.push(p, acc, 1)); r.to(r.b); c.drain(); }
  assert.deepEqual(e, [1, ...PR1B_ZEROS(11)], tag + "P2 pushes");
  assert.deepEqual(r.got, acc, tag + "got (lost 0)");
}
test("PR-1b A20: a hello re-offer whose post() throws is repeated by the next push (all modes): 1, then 0 x11, lost 0", TB, () => { for (const mode of PR1_MODES) gPr1bA20(NS, mode); });
test("PR-1b A20 control: noOwed (slow() never repeats the offer) -> P2 pushes 1 x12", TB, async () => {
  const M = await mutantMod([PR1B_SLOW, "if (credit === 0) return 1;"]);
  wrong(() => gPr1bA20(M, "auto"), /PR-1b A20 auto: P2 pushes/, PR1B_FILL(12, 1));
});

// A21 (probe3 D6): the consumer attaches P's SAB, its answer's post() throws once, it is disposed, a new consumer takes the id.
function gPr1bA21(M, mode, gen, want) {
  const r = pr1Rig(M, mode), tag = "PR-1b A21 gen " + gen + " " + mode + ": ", acc = [], bp = r.b.post;
  let boom = false, threw = 0;
  r.swallow = true;
  r.b.post = (t, d) => { if (boom && t !== "lw:mb:hello") { boom = false; threw++; throw new Error("pr1 T"); } bp(t, d); };
  if (gen === 2) M.mailbox(r.a, CB, { role: "producer", mode }).dispose();
  r.to(r.b);
  let c = r.cons(); const p = r.prod();
  boom = true; r.to(r.b);
  assert.equal(threw, 1, tag + "answers that threw");
  c.dispose(); c = r.cons();
  const e = [];
  for (let i = 0; i < 12; i++) { r.all(); e.push(...r.push(p, acc, 1)); r.to(r.b); c.drain(); }
  assert.deepEqual(e, PR1B_FILL(12, want), tag + "P pushes");
  assert.deepEqual(r.got, acc, tag + "got (lost 0)");
}
const PR1B_A21 = { transfer: 0, auto: 0, shared: 5 };
test("PR-1b A21: a hello after the consumer ended re-offers without the SAB (gen 2): transfer 0 x12, auto 0 x12, shared 5 x12, lost 0", TB, () => {
  for (const mode of PR1_MODES) gPr1bA21(NS, mode, 2, PR1B_A21[mode]);
});
test("PR-1b A21 pin: gen 1 stays 0 x12 in all modes", TB, () => { for (const mode of PR1_MODES) gPr1bA21(NS, mode, 1, 0); });
test("PR-1b A21 control: noNull (the offer keeps the SAB of an ended consumer) -> auto and shared push 1 x12", TB, async () => {
  const M = await mutantMod([PR1B_NULL, ""]);
  wrong(() => gPr1bA21(M, "auto", 2, 0), /PR-1b A21 gen 2 auto: P pushes/, PR1B_FILL(12, 1));
  wrong(() => gPr1bA21(M, "shared", 2, 5), /PR-1b A21 gen 2 shared: P pushes/, PR1B_FILL(12, 1));
});

// A22: an ack in flight. C1 attaches, queues its ack behind hello1 and is disposed; P handles both. The SAB stays: P attaches
// on the ack and ends RETIRED once the ring is full (a dropped SAB would send CAP records to nobody).
function pr1bA22run(M, mode) {
  const r = pr1Rig(M, mode), acc = [];
  r.hold = new Set(["lw:mb:bye"]);                            // B3b-2: C1's bye (it attached) is held; delivered, it retires P first
  M.mailbox(r.a, CB, { role: "producer", mode }).dispose();   // gen 2 next
  r.to(r.b);
  const c1 = r.cons(), p = r.prod();
  r.to(r.b);                                                  // C1 attaches, its ack waits behind hello1
  c1.dispose();
  r.to(r.a);                                                  // hello1, then ack1
  const e = r.push(p, acc, 6);
  r.cons(); r.all();                                          // a C2 appears
  return { e, late: p.push([99], 0) };
}
function gPr1bA22(M, mode) {
  const o = pr1bA22run(M, mode), tag = "PR-1b A22 " + mode + ": ";
  assert.deepEqual(o.e, [0, 0, 0, 0, 4, 4], tag + "6 pushes with no consumer");
  assert.equal(o.late, 4, tag + "RETIRED stays after a C2 exists");
}
test("PR-1b A22 pin: a hello that finds the consumer ended nulls only the offer; the ack in flight still attaches: 0,0,0,0,4,4 (auto, shared)", TB, () => {
  gPr1bA22(NS, "auto"); gPr1bA22(NS, "shared");
});
test("PR-1b A22 control: dropNow (the hello listener drops the SAB) -> 0,0,0,0,1,1 and still 1 (auto) after a C2 exists", TB, async () => {
  const M = await mutantMod([PR1B_NULL, PR1B_NULL.replace("meta.sab = null;", "drop();")]);
  for (const mode of ["auto", "shared"]) {
    const o = pr1bA22run(M, mode);
    assert.deepEqual(o.e, [0, 0, 0, 0, 1, 1], "PR-1b A22 control " + mode + ": pushes");
    assert.equal(o.late, mode === "auto" ? 1 : 5, "PR-1b A22 control " + mode + ": after a C2 exists (auto still FULL, shared REJECTED by C2's nak)");
  }
});

// A23 (nested): A -> B is immediate (an offer is answered inside post()), B -> A is queued except a hello, which is delivered
// at once (its listener errors do not reach the sender, as on a real transport). Inside the outer re-offer (hello1's, answered
// by C1) C1's answer is lost, C1 is disposed and C2 is created; C2's hello reaches P inside the outer post() and ITS re-offer
// throws. The outer post() then returns normally. The offer is still owed. (The plan's schedule threw in the outer post() too;
// both throwing leaves the mutant owedAfter alive, so the outer one succeeds here.)
function pr1bNest(M, mode) {
  const mkT = () => ({ _t: new Map(), q: [], on(k, f) { let s = this._t.get(k); if (!s) this._t.set(k, s = new Set()); s.add(f); return () => s.delete(f); } });
  const a = mkT(), b = mkT(), got = [];
  const give = (X, k, d, swallow) => {
    const s = X._t.get(k);
    if (s) for (const f of [...s]) { if (swallow) { try { f(d); } catch (e) { if (e.message !== "pr1 T") throw e; } } else f(d); }
  };
  const S = { a, b, got, hold: false, hook: null, boom: false, sabPosts: 0, c: null, n: 0 };
  a.post = (k, d) => {
    if (k === "lw:mb:sab") { if (S.boom) { S.boom = false; throw new Error("pr1 T"); } S.sabPosts++; }
    give(b, k, { ...d }, false);
  };
  b.post = (k, d) => {
    if (k === "lw:mb:hello") { if (S.hold) a.q.push([k, { ...d }]); else give(a, k, { ...d }, true); return; }
    if (S.hook !== null) { const h = S.hook; S.hook = null; h(); return; }   // the first answer is lost
    a.q.push([k, { ...d }]);
  };
  S.pump = () => { while (a.q.length) { const [k, d] = a.q.shift(); give(a, k, d, true); } };
  S.cons = () => (S.c = M.mailbox(b, CB, { role: "consumer", mode, onRecord: (v, o) => got.push(v[o]) }));
  return S;
}
function gPr1bA23(M, mode, want) {
  const S = pr1bNest(M, mode), tag = "PR-1b A23 " + mode + ": ", acc = [];
  M.mailbox(S.a, CB, { role: "producer", mode }).dispose();
  const p = M.mailbox(S.a, CB, { role: "producer", mode });   // gen 2, its offer reaches nobody
  S.hold = true; let c = S.cons(); S.hold = false;            // hello1 waits in a.q
  S.hook = () => { c.dispose(); S.boom = true; c = S.cons(); };
  S.pump();
  assert.equal(S.boom, false, tag + "the nested re-offer threw");
  const e = [];
  for (let i = 0; i < 12; i++) { if (i > 0) { S.pump(); } const r = p.push([++S.n], 0); if (r === 0) acc.push(S.n); e.push(r); c.drain(); }
  assert.deepEqual(e, [1, ...PR1B_FILL(11, want)], tag + "pushes");
  assert.deepEqual(S.got, acc, tag + "got (lost 0)");
}
test("PR-1b A23: a re-offer that threw inside an outer re-offer that returned stays owed: auto / transfer 1,0,0..; shared 1,5,5..", TB, () => {
  gPr1bA23(NS, "auto", 0); gPr1bA23(NS, "transfer", 0); gPr1bA23(NS, "shared", 5);
});
test("PR-1b A23 control: owedAfter (owed set before the post, cleared after) -> the outer success wipes the nested debt: 1 x12", TB, async () => {
  const M = await mutantMod(['try { transport.post("lw:mb:sab", meta); } catch (e) { owed = true; throw e; }', 'owed = true; transport.post("lw:mb:sab", meta); owed = false;']);
  wrong(() => gPr1bA23(M, "auto", 0), /PR-1b A23 auto: pushes/, PR1B_FILL(12, 1));
});

// A24 (gen 1, auto): P before C1; hello1's re-offer throws; 4 pushes reach C1 undrained; C1 is remounted; hello2's re-offer throws.
// The window is open (hello opened gen 1): no offer is repeated, so the remounted consumer cannot attach with FBN = 4 against 0
// delivered. 4 records accepted in all, no further lw:mb:sab post.
function gPr1bA24(M) {
  const r = pr1Rig(M, "auto"), tag = "PR-1b A24: ", acc = [], p0 = r.a.post;
  r.hold = new Set(["lw:mb:bye"]);                            // B3b-2: C1's bye (it took records) is held; delivered, it retires P
  let boom = false, threw = 0;
  r.swallow = true;
  r.a.post = (t, d) => { if (boom && t === "lw:mb:sab") { boom = false; threw++; throw new Error("pr1 T"); } p0(t, d); };
  const p = r.prod(); r.to(r.b);                              // gen 1, the offer reaches nobody
  const sabs = () => r.log.filter((e) => e.from === "a" && e.type === "lw:mb:sab").length;
  let c = r.cons(); boom = true; r.to(r.a);
  const e = r.push(p, acc, 4);
  r.to(r.b);                                                  // 4 records reach C1 undrained
  c.dispose(); c = r.cons(); boom = true; r.to(r.a);
  assert.equal(threw, 2, tag + "re-offers that threw");
  e.push(...r.push(p, acc, 6)); r.all(); c.drain(); r.all();
  e.push(...r.push(p, acc, 2));
  assert.deepEqual(e, [0, 0, 0, 0, ...PR1B_FILL(8, 1)], tag + "pushes");
  assert.equal(acc.length, 4, tag + "accepted in all");
  assert.equal(sabs(), 1, tag + "no lw:mb:sab post after the constructor's");
}
test("PR-1b A24 pin: a gen-1 lane with its window open repeats no offer (4 accepted, no further lw:mb:sab post)", TB, () => gPr1bA24(NS));
test("PR-1b A24 control: owedVd (the repeat tests !vd, not !open) -> a remounted consumer attaches with FBN 4 against 0 delivered: 8 accepted", TB, async () => {
  const M = await mutantMod([PR1B_SLOW, PR1B_SLOW.replace("!open", "!vd")]);
  let e = null;
  try { gPr1bA24(M); } catch (x) { e = x; }
  assert.ok(e !== null, "control must make the gate fail");
  assert.match(e.message, /PR-1b A24: (pushes|accepted in all|no lw:mb:sab post)/);
});

// A25: the re-offer throws and the first repeat throws too: push 1 throws and accepts nothing; push 2 returns 1 and posts once;
// 1000 more pushes post nothing; after a pump the lane is open.
function gPr1bA25(M, mode) {
  const r = pr1Rig(M, mode), tag = "PR-1b A25 " + mode + ": ", acc = [], p0 = r.a.post;
  let boom = false, threw = 0;
  r.swallow = true;
  r.a.post = (t, d) => { if (boom && t === "lw:mb:sab") { threw++; if (threw <= 2) throw new Error("pr1 T"); boom = false; } p0(t, d); };
  const sabs = () => r.log.filter((e) => e.from === "a" && e.type === "lw:mb:sab").length;
  M.mailbox(r.a, CB, { role: "producer", mode }).dispose();
  const p = r.prod(); r.to(r.b);
  const c = r.cons(), n0 = sabs();
  boom = true; r.to(r.a);                                     // throw 1: the hello's re-offer
  assert.throws(() => p.push([1], 0), /pr1 T/, tag + "the first repeat throws out of push");
  assert.equal(threw, 2, tag + "posts that threw");
  assert.equal(sabs(), n0, tag + "nothing posted yet");
  assert.equal(p.push([2], 0), 1, tag + "push 2");
  assert.equal(sabs() - n0, 1, tag + "push 2 posts once");
  for (let i = 0; i < 1000; i++) if (p.push([3], 0) !== 1) assert.fail(tag + "push " + i + " is not FULL");
  assert.equal(sabs() - n0, 1, tag + "1000 more pushes post nothing");
  r.all(); c.drain(); r.all();
  assert.equal(p.push([4], 0), 0, tag + "after a pump");
}
test("PR-1b A25: a repeat that throws accepts nothing and stays owed; the next one posts once, 1000 more post nothing (all modes)", TB, () => { for (const mode of PR1_MODES) gPr1bA25(NS, mode); });
test("PR-1b A25 control: owedStays (a repeat never clears the debt) -> 1001 posts", TB, async () => {
  const M = await mutantRe(/(var offer = function \(\) \{\s*)owed = false;/, "$1");
  wrong(() => gPr1bA25(M, "auto"), /PR-1b A25 auto: 1000 more pushes post nothing/, 1001);
});

// Retention: 64 cycles of A21 per mode; after dispose and 3 settles nothing is tracked. Child node: plain `npm test` has no --expose-gc.
function pr1bRet(pin) {
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const { settleAll, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
    'const pin = process.argv[process.argv.length - 2] === "pin";',
    'const { tracker } = makeTracker();',
    'const cfg = { capacity: 4, words: 1 }, pinned = [];',
    'const mk = () => { const T = new Map(); return { T, q: [], on(k, f) { (T.get(k) || T.set(k, new Set()).get(k)).add(f); return () => T.get(k).delete(f); } }; };',
    'const to = (X) => { while (X.q.length) { const [k, d] = X.q.shift(); for (const f of [...(X.T.get(k) || [])]) { try { f(d); } catch (e) { if (e.message !== "T") throw e; } } } };',
    'function cycle(mode, k) {',
    '  const a = mk(), b = mk(); let st = 0; const onRecord = () => {};',
    '  a.post = (t, d) => {',
    '    if (t === "lw:mb:sab") { tracker.track(d, NOOP_CLEANUP, "meta-" + mode); if (d.sab) { tracker.track(d.sab, NOOP_CLEANUP, "sab-" + mode); if (pin && pinned.length === 0) pinned.push(d.sab); } }',
    '    b.q.push([t, { ...d }]);',
    '  };',
    '  b.post = (t, d) => { if (st && t !== "lw:mb:hello") { st = 0; throw new Error("T"); } a.q.push([t, { ...d }]); };',
    '  mailbox(a, cfg, { role: "producer", mode }).dispose();',
    '  to(b);',
    '  let c = mailbox(b, cfg, { role: "consumer", mode, onRecord }); const p = mailbox(a, cfg, { role: "producer", mode });',
    '  st = 1; to(b); st = 0; c.dispose(); c = mailbox(b, cfg, { role: "consumer", mode, onRecord });',
    '  for (let i = 0; i < 3; i++) { to(b); to(a); to(b); to(a); p.push([k], 0); to(b); c.drain(); }',
    '  p.dispose(); c.dispose();',
    '  tracker.track(p, NOOP_CLEANUP, "prod-" + mode); tracker.track(c, NOOP_CLEANUP, "cons-" + mode);',
    '  tracker.track(a, NOOP_CLEANUP, "a-" + mode); tracker.track(b, NOOP_CLEANUP, "b-" + mode);',
    '}',
    'for (const mode of ["transfer", "auto", "shared"]) for (let k = 0; k < 64; k++) cycle(mode, k);',
    'await settleAll();',
    'console.log(JSON.stringify({ size: tracker.size(), pinned: pinned.length }));',
  ].join("\n");
  const r = spawnText(["--expose-gc", "--input-type=module", "-e", src, pin ? "pin" : "free", harness], SRC, 60000);
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
test("PR-1b retention pin: 64 cycles of A21 per mode leave nothing tracked after dispose and 3 settles", TB, () => {
  assert.equal(pr1bRet(false).size, 0, "PR-1b retention: tracked state after 3 settles");
});
test("PR-1b retention control: one pinned SAB keeps the tracker at >= 1", TB, () => {
  const r = pr1bRet(true);
  assert.equal(r.pinned, 1, "PR-1b retention control: a SAB was pinned");
  assert.ok(r.size >= 1, "the tracker must see the pinned SAB");
});

// --- Gaps older than this unit (lanes-w3/C/DRAFTS.md part 9; FIX-UNIT item 7) --------------------------------------
// E13: the fallback push() copies src[off .. off + W), also from a non-zero offset.
function gPr1bOff(mb) {
  const [a, b] = syncPair(true), got = [], cfg = { capacity: 4, words: 2 };
  const p = mb(a, cfg, { role: "producer", mode: "transfer" });
  const c = mb(b, cfg, { role: "consumer", mode: "transfer", onRecord: (v, o) => got.push([v[o], v[o + 1]]) });
  const src = new Int32Array([10, 11, 12, 13, 14, 15]);
  assert.deepEqual([p.push(src, 2), p.push(src, 4)], [0, 0], "PR-1b off: pushes");
  assert.equal(c.drain(), 2, "PR-1b off: drained");
  assert.deepEqual(got, [[12, 13], [14, 15]], "PR-1b off: records");
}
test("PR-1b off: a fallback push() from a non-zero offset copies src[off .. off + W)", TB, () => gPr1bOff(mailbox));
test("PR-1b off control: noOff (the fallback copy ignores off) -> [[10, 11], [10, 11]]", TB, async () => {
  const mb = await mutant(["v[k] = src[off + k];", "v[k] = src[k];"]);
  wrong(() => gPr1bOff(mb), /PR-1b off: records/, [[10, 11], [10, 11]]);
});
// E27: an offer whose SAB is stride - 128 bytes is refused with why 1 (not only stride + 128).
function gPr1bShort(mb) {
  const cfg = { capacity: 4, words: 2 }, size = 384 + r128(4 * 2 * 4) + 128;
  const [a, b] = syncPair(true), log = tap(b);
  const cons = mb(b, cfg, { role: "consumer", mode: "shared", onRecord() {} });
  const s = new SharedArrayBuffer(size - 128), v = new Int32Array(s);
  v[GEN] = 1; v[CAPW] = 4; v[WW] = 2; v[TYPEW] = 0;
  a.post("lw:mb:sab", { id: 0, gen: 1, sab: s });
  assert.deepEqual(log.filter(isReply).map((e) => [e.type, e.data]), [["lw:mb:nak", { id: 0, gen: 1, why: 1 }]], "PR-1b short SAB: nak why 1");
  assert.equal(cons.attached, false, "PR-1b short SAB: not attached");
}
test("PR-1b short SAB: an offer of stride - 128 bytes is refused with why 1", TB, () => gPr1bShort(mailbox));
test("PR-1b short SAB control: lenGreater (len > stride) -> the short SAB is accepted", TB, async () => {
  const mb = await mutant(["if (len !== stride || ", "if (len > stride || "]);
  wrong(() => gPr1bShort(mb), /PR-1b short SAB: nak why 1/);
});

// --- A26: lines whose mutants survived A20-A25 -------------------------------------------------------------------------
// The repeat is answered inside its own post() (sync): push() still returns FULL and posts no record. Falling through would
// accept the push on a "transfer" lane; on a lane that attached, the re-check after the copy (F5 / F8) returns FULL by itself.
function gPr1bA26(M, mode) {
  const hp = heldPair(["lw:mb:hello"]), got = [], p0 = hp.a.post, tag = "PR-1b A26 " + mode + ": ";
  let boom = false;
  hp.a.post = (t, d) => { if (boom && t === "lw:mb:sab") { boom = false; throw new Error("pr1 T"); } return p0.call(hp.a, t, d); };
  M.mailbox(hp.a, CB, { role: "producer", mode }).dispose();
  const p = M.mailbox(hp.a, CB, { role: "producer", mode });
  const c = M.mailbox(hp.b, CB, { role: "consumer", mode, onRecord: (v, o) => got.push(v[o]) });
  boom = true;
  assert.throws(() => hp.release("lw:mb:hello"), /pr1 T/, tag + "the re-offer threw");
  assert.deepEqual([p.push([1], 0), p.push([2], 0)], [1, 0], tag + "pushes");
  assert.equal(c.drain(), 1, tag + "drain");
  assert.deepEqual(got, [2], tag + "got");
  assert.equal(p.attached, PR1_SHARES(mode), tag + "attached");
}
test("PR-1b A26: a repeat answered inside its own post() accepts nothing: pushes 1, 0 (sync, all modes)", TB, () => { for (const mode of PR1_MODES) gPr1bA26(NS, mode); });
test("PR-1b A26 control: repeatFalls (the push goes on after the repeat), transfer -> the push is accepted on the fallback", TB, async () => {
  // Judged in "transfer": the refusal opens the window and the lane stays on the fallback, so only PR1B_SLOW's return stops the push.
  const M = await mutantMod([PR1B_SLOW, "if (credit === 0) { if (owed && !open) offer(); if (credit === 0) return 1; }"]);
  wrong(() => gPr1bA26(M, "transfer"), /PR-1b A26 transfer: pushes/, [0, 0]);
});
// A27: A21 with hello1 handled BEFORE the consumer ended: hello2 is the only hello that finds STATE 1, so its own offer must already be without the SAB.
function gPr1bA27(M, mode, want) {
  const r = pr1Rig(M, mode), tag = "PR-1b A27 " + mode + ": ", acc = [], bp = r.b.post;
  let boom = false;
  r.swallow = true;
  r.b.post = (t, d) => { if (boom && t !== "lw:mb:hello") { boom = false; throw new Error("pr1 T"); } bp(t, d); };
  M.mailbox(r.a, CB, { role: "producer", mode }).dispose();
  r.to(r.b);
  let c = r.cons(); const p = r.prod();
  r.to(r.a);                                                  // hello1: the offer goes out again, STATE 0
  boom = true; r.to(r.b);
  assert.equal(boom, false, tag + "the answer threw");
  c.dispose(); c = r.cons();
  const e = [];
  for (let i = 0; i < 12; i++) { r.all(); e.push(...r.push(p, acc, 1)); r.to(r.b); c.drain(); }
  assert.deepEqual(e, PR1B_FILL(12, want), tag + "P pushes");
  assert.deepEqual(r.got, acc, tag + "got (lost 0)");
}
test("PR-1b A27: the first hello after the consumer ended already offers without the SAB (all modes)", TB, () => { for (const mode of PR1_MODES) gPr1bA27(NS, mode, PR1B_A21[mode]); });
test("PR-1b A27 control: nullLate (STATE is read after the offer) -> 1 x12", TB, async () => {
  const M = await mutantRe(/(if \(gen !== 1 && i32 !== null && Atomics\.load\(i32, 65\) !== 0\) meta\.sab = null;)\s*(if \(!vd\) offer\(\);)/, "$2 $1");
  wrong(() => gPr1bA27(M, "auto", 0), /PR-1b A27 auto: P pushes/, PR1B_FILL(12, 1));
});
// A28: a why 7 replayed inside on("lw:mb:nak") on a transport whose off() throws: the constructor does not throw.
function gPr1bA28(M) {
  const [a, b] = syncPair(true), on0 = a.on;
  M.mailbox(a, CB, { role: "producer", mode: "auto" }).dispose();
  a.on = (t, f) => {
    const o = on0.call(a, t, f);
    if (t === "lw:mb:nak") f({ id: 0, gen: 2, why: 7 });
    return () => { o(); throw new Error("off-boom"); };
  };
  let p = null;
  assert.doesNotThrow(() => { p = M.mailbox(a, CB, { role: "producer", mode: "auto" }); }, "PR-1b A28: the constructor");
  assert.equal(p.push([1], 0), 4, "PR-1b A28: RETIRED");
}
test("PR-1b A28 pin: a throwing off() after a replayed why 7 does not reach the caller of mailbox()", TB, () => gPr1bA28(NS));
test("PR-1b A28 control: offRethrow (the late off() rethrows) -> mailbox() throws", T, async () => {
  const M = await mutantMod([BYA.OFF_C56 + ";", BYA.OFF_C56.replace("false", "true") + ";"]);
  assert.throws(() => gPr1bA28(M), /PR-1b A28: the constructor/);
});
// A29: two copies of one offer reach a dead consumer; the why-7 answer to the first throws, the second is answered.
function gPr1bA29(M) {
  const [a, b] = syncPair(true), p0 = b.post, log = [];
  let boom = true;
  b.post = (t, d) => { if (t === "lw:mb:nak") { if (boom) { boom = false; throw new Error("pr1 T"); } log.push({ ...d }); } return p0.call(b, t, d); };
  M.mailbox(b, CB, { role: "consumer", mode: "auto", onRecord() {} });
  a.post("lw:mb:rec", { id: 0, gen: 1, v: "bad" });
  assert.throws(() => a.post("lw:mb:sab", { id: 0, gen: 2, sab: null }), /pr1 T/);
  a.post("lw:mb:sab", { id: 0, gen: 2, sab: null });
  assert.deepEqual(log, [{ id: 0, gen: 2, why: 7 }], "PR-1b A29: the second copy is answered");
}
test("PR-1b A29 pin: a why-7 answer whose post() threw is given to the next copy of the offer", TB, () => gPr1bA29(NS));
test("PR-1b A29 control: sgEarly (the generation counts as answered before the post) -> no answer", TB, async () => {
  const M = await mutantMod(['transport.post("lw:mb:nak", { id: id, gen: g, why: 7 }); sg = g;', 'sg = g; transport.post("lw:mb:nak", { id: id, gen: g, why: 7 });']);
  wrong(() => gPr1bA29(M), /PR-1b A29: the second copy is answered/, []);
});

// =====================================================================================================================
// FIX F5 / F8 (plan-P2 B2): an attaching ack that comes inside a fallback rec post() takes effect when the outermost
// post() ends; FBN is stored once and is final; a post() that throws before it sent gives the credit back. CAP 4, W 1,
// "auto" unless said. Every expected value is the plan's ASSERTIONS or hand arithmetic (noted). Two FIFO queues,
// explicit delivery; a.post() runs one-shot hooks inside a rec post(): pre (before the send, may throw) and after
// (after the send, may throw). A hook is taken before it runs, so a nested rec post() sees none unless the hook sets one.
// =====================================================================================================================
const F5C = { capacity: 4, words: 1 };
function f5Rig(M, mode, cfg) {
  const L = cfg || F5C;
  const side = () => ({
    _t: new Map(), q: [],
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
  });
  const a = side(), b = side(), log = [], got = [];
  const rig = { a, b, log, got, pre: null, after: null, c: null, p: null };
  const send = (from, to, type, data) => {
    const d = data !== null && typeof data === "object" && !ArrayBuffer.isView(data) ? { ...data } : data;
    log.push({ from, type, data: d });
    to.q.push([type, d]);
  };
  a.post = (type, data) => {
    if (type !== "lw:mb:rec") { send("a", b, type, data); return; }
    const pre = rig.pre, after = rig.after;
    rig.pre = null; rig.after = null;
    if (pre) pre();
    send("a", b, type, data);
    if (after) after();
  };
  b.post = (type, data) => send("b", a, type, data);
  rig.to = (X, n = Infinity) => {
    let k = 0;
    while (X.q.length && k++ < n) { const [t, d] = X.q.shift(), s = X._t.get(t); if (s) for (const f of [...s]) f(d); }
  };
  rig.all = () => { while (a.q.length || b.q.length) { rig.to(a); rig.to(b); } };
  rig.cons = () => (rig.c = M.mailbox(b, L, { role: "consumer", mode, onRecord: (v, o) => got.push(v[o]) }));
  rig.prod = () => (rig.p = M.mailbox(a, L, { role: "producer", mode }));
  // auto start: the consumer's hello is delivered (the window opens), its offer handled, the attaching ack waits at A
  rig.start = () => { rig.cons(); rig.prod(); rig.to(b); rig.to(a, 1); return rig.p; };
  rig.fbn = () => {
    const m = log.find((e) => e.type === "lw:mb:sab" && e.data.sab);
    return Atomics.load(new Int32Array(m.data.sab, 0, 96), FBN);
  };
  return rig;
}
// push one value; returns the code, or "T" when push() threw the hook's error; acc collects accepted values
function f5Push(p, acc, v) {
  let c;
  try { c = p.push([v], 0); } catch (e) { if (e.message !== "F5 T") throw e; return "T"; }
  if (c === 0) acc.push(v);
  return c;
}
const F5T = () => { throw new Error("F5 T"); };
const f5Lost = (acc, got) => acc.filter((x) => !got.includes(x));

// A1: the ack that attaches the lane comes inside push 1's post(). Hand: push 1 goes by the fallback, 2-5 fill the 4 slots of the
// SAB, the drain empties it, push 6 finds room: all six 0, all six delivered in order, FBN word 1 (one fallback record).
function gF5A1(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A1: ", acc = [], codes = [];
  const p = r.start();
  r.after = () => r.to(r.a, 1);
  for (let v = 1; v <= 5; v++) codes.push(f5Push(p, acc, v));
  r.all(); r.c.drain(); r.all();
  codes.push(f5Push(p, acc, 6));
  r.all(); r.c.drain();
  assert.deepEqual(codes, [0, 0, 0, 0, 0, 0], tag + "pushes");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, [1, 2, 3, 4, 5, 6], tag + "delivered in order");
  assert.equal(r.fbn(), 1, tag + "FBN word");
}
test("FIX F5 A1: an attaching ack inside rec post 1 takes effect when it ends: 6 pushes 0, lost 0, FBN 1", TB, () => gF5A1(NS));

// A2: "transfer", CAP 1: the consumer drains inside post 1 and its ack comes back inside it. Hand: credit 1; the ack counts the record
// that is in flight, so push 1 gives credit back and push 2 spends it: 0, 0, then FULL, FULL (no ack yet); the next drain's ack
// (delivered 2) opens it again: 6 more pushes, one per round, all 0.
function gF5A2(M) {
  const r = f5Rig(M, "transfer", { capacity: 1, words: 1 }), tag = "FIX F5 A2: ", acc = [];
  const c = r.cons(), p = r.prod();
  r.all();
  r.after = () => { r.to(r.b); c.drain(); r.to(r.a); };
  const first = [];
  for (let v = 1; v <= 4; v++) first.push(f5Push(p, acc, v));
  assert.deepEqual(first, [0, 0, 1, 1], tag + "first four pushes");
  const later = [];
  for (let v = 5; v <= 10; v++) { r.all(); c.drain(); r.all(); later.push(f5Push(p, acc, v)); }
  assert.deepEqual(later, [0, 0, 0, 0, 0, 0], tag + "later pushes (one per round)");
  r.all(); c.drain();
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, acc, tag + "delivered in order");
}
test("FIX F5 A2: a drain inside post 1 (transfer, CAP 1): the credit counted before the post is given back: 0011, then all 0", TB, () => gF5A2(NS));

// A3: (a) the ack comes inside post 1, then post() throws BEFORE it sent: the throw is T, nothing was counted, FBN word 0, then every
// push is 0 (hand: 4 slots, drain, 4 more) and every accepted record is delivered. (b) the same, with a nested push(2) inside the post
// after the ack: it takes the fallback (the attach waits), post 1 throws, the lane attaches at the outermost end with FBN 1: the first
// drain delivers 1 record, got [2]; then pushes 3 and 4 by the SAB. (c) the ack comes inside the NESTED push's post: the lane
// still attaches only when the outermost post ends: FBN 1, nothing lost.
function gF5A3a(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A3a: ", acc = [], codes = [];
  const p = r.start();
  r.pre = () => { r.to(r.a, 1); F5T(); };
  codes.push(f5Push(p, acc, 1));
  for (let v = 2; v <= 5; v++) codes.push(f5Push(p, acc, v));
  r.all(); r.c.drain(); r.all();
  for (let v = 6; v <= 9; v++) codes.push(f5Push(p, acc, v));
  r.all(); r.c.drain();
  assert.deepEqual(codes, ["T", 0, 0, 0, 0, 0, 0, 0, 0], tag + "pushes");
  assert.equal(r.fbn(), 0, tag + "FBN word");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, [2, 3, 4, 5, 6, 7, 8, 9], tag + "delivered in order");
}
test("FIX F5 A3a: ack inside post 1, then a throw before the send: T, then all 0, FBN 0, lost 0 (pin: passes on the base build)", TB, () => gF5A3a(NS));
function gF5A3b(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A3b: ", acc = [], codes = [];
  const p = r.start();
  let inner = null;
  r.pre = () => { r.to(r.a, 1); inner = f5Push(p, acc, 2); F5T(); };
  codes.push(f5Push(p, acc, 1));
  assert.equal(inner, 0, tag + "nested push");
  assert.deepEqual(codes, ["T"], tag + "outer push");
  r.to(r.b);
  assert.equal(r.c.drain(), 1, tag + "first drain");
  assert.deepEqual(r.got, [2], tag + "got after the first drain");
  codes.push(f5Push(p, acc, 3), f5Push(p, acc, 4));
  r.all(); r.c.drain();
  assert.deepEqual(codes, ["T", 0, 0], tag + "later pushes");
  assert.deepEqual(r.got, [2, 3, 4], tag + "got");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.equal(r.fbn(), 1, tag + "FBN word");
}
test("FIX F5 A3b: ack, a nested push, then a throw before the send: the lane attaches at the outermost end: drain 1, got [2]", TB, () => gF5A3b(NS));
function gF5A3c(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A3c: ", acc = [], codes = [];
  const p = r.start();
  let inner = null;
  r.pre = () => { r.after = () => r.to(r.a, 1); inner = f5Push(p, acc, 2); F5T(); };
  codes.push(f5Push(p, acc, 1));
  assert.equal(inner, 0, tag + "nested push");
  for (let v = 3; v <= 5; v++) codes.push(f5Push(p, acc, v));
  r.all(); r.c.drain();
  assert.deepEqual(codes, ["T", 0, 0, 0], tag + "pushes");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, [2, 3, 4, 5], tag + "got");
  assert.equal(r.fbn(), 1, tag + "FBN word");
}
test("FIX F5 A3c: the attaching ack inside a nested push's post waits for the outermost end: lost 0, FBN 1", TB, () => gF5A3c(NS));
// (d) the lane is disposed inside the post, after the ack: the waiting attach must not run on a lane that has ended (its views are gone).
test("FIX F5 A3d: dispose() inside rec post 1 after the attaching ack: push 0 (T when it throws), then 4", TB, () => {
  for (const thr of [false, true]) {
    const r = f5Rig(NS, "auto"), p = r.start();
    r.pre = () => { r.to(r.a, 1); p.dispose(); if (thr) F5T(); };
    assert.deepEqual([f5Push(p, [], 1), f5Push(p, [], 2), p.attached], [thr ? "T" : 0, 4, false], "FIX F5 A3d: throw " + thr);
  }
});

// A4: the source acts while push() copies it (a getter on index 0). (a) Pushes 1-3 spend 3 of the 4 credits; the copy of push 4
// runs a nested push (value 70) that takes the last credit: inner 0, outer FULL (1), then 8 more pushes FULL (no ack is delivered);
// the consumer gets 1, 2, 3, 70 and drains 4. (b) the copy of push 1 delivers the attaching ack (the lane attaches at once, no post
// is running): outer FULL (spurious, nothing sent, nothing lost), then pushes 2-5 go by the SAB; got [2, 3, 4, 5].
function gF5A4a(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A4a: ", acc = [];
  const p = r.start();
  for (let v = 1; v <= 3; v++) f5Push(p, acc, v);
  let inner = null;
  const src = { get 0() { inner = f5Push(p, acc, 70); return 99; } };
  const outer = p.push(src, 0), more = [];
  for (let v = 100; v < 108; v++) more.push(f5Push(p, acc, v));
  assert.equal(inner, 0, tag + "inner");
  assert.equal(outer, 1, tag + "outer");
  assert.deepEqual(more, [1, 1, 1, 1, 1, 1, 1, 1], tag + "8 more");
  r.to(r.b);
  assert.equal(r.c.drain(), 4, tag + "drain");
  assert.deepEqual(r.got, [1, 2, 3, 70], tag + "got");
}
test("FIX F5 A4a: a nested push in the copy takes the last credit: inner 0, outer 1, 8 more 1, drain 4, got 1,2,3,70", TB, () => gF5A4a(NS));
function gF5A4b(M) {
  const r = f5Rig(M, "auto"), tag = "FIX F5 A4b: ", acc = [];
  const p = r.start();
  const src = { get 0() { r.to(r.a, 1); return 1; } };
  const codes = [p.push(src, 0)];
  for (let v = 2; v <= 5; v++) codes.push(f5Push(p, acc, v));
  r.all(); r.c.drain();
  assert.deepEqual(codes, [1, 0, 0, 0, 0], tag + "pushes");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, [2, 3, 4, 5], tag + "got");
  assert.equal(r.fbn(), 0, tag + "FBN word");
}
test("FIX F5 A4b: the attaching ack comes inside the copy of push 1: outer FULL, lost 0, got 2..5", TB, () => gF5A4b(NS));
// (c) the source ends the lane: push() returns the lane's own code, not FULL, and posts nothing.
test("FIX F5 A4c: the source ends the lane during the copy: its own code (4 disposed, 5 refused), nothing posted", TB, () => {
  for (const end of [4, 5]) {
    const r = f5Rig(NS, end === 4 ? "auto" : "shared");
    if (end === 4) r.start();
    else { NS.mailbox(r.b, F5C, { role: "consumer", mode: "transfer", onRecord() {} }); r.prod(); r.to(r.b); r.to(r.a, 1); }
    const n = r.log.length, src = { get 0() { if (end === 4) r.p.dispose(); else r.to(r.a); return 1; } };
    assert.deepEqual([r.p.push(src, 0), r.log.length - n, r.p.push([2], 0)], [end, 0, end], "FIX F5 A4c: code " + end);
  }
});

// A5: post() DELIVERS and then throws. (a) the record is acked inside that post() ("transfer"; hand: the consumer drains, the ack
// delivered 1 comes back, then the throw): the consumer has counted it, so nothing is undone: T, then 12 pushes, one per round, all 0.
// (b) limit (a run, not a promise): no ack for that record. The producer undoes its count, the consumer keeps it, so the
// acks (delivered 2, 3, ...) are always one record ahead of what the producer can take back: hand, CAP 4: 4 more pushes
// are 0 (credit 4), then FULL for ever. The consumer drains after each push here, so every accepted record is still delivered.
// (c) the same throw, then a burst with no drain in between: the consumer gets CAP + 1 records for CAP places and fails closed, so the
// burst is lost (4). On "auto" the producer still takes the attaching ack and fills the SAB of a dead consumer: 4 more, then RETIRED.
function gF5A5a(M) {
  const r = f5Rig(M, "transfer"), tag = "FIX F5 A5a: ", acc = [], codes = [];
  const c = r.cons(), p = r.prod();
  r.all();
  r.after = () => { r.to(r.b); c.drain(); r.to(r.a); F5T(); };
  codes.push(f5Push(p, acc, 1));
  for (let v = 2; v <= 13; v++) { codes.push(f5Push(p, acc, v)); r.all(); c.drain(); r.all(); }
  assert.deepEqual(codes, ["T", ...PR1B_ZEROS(12)], tag + "pushes");
  assert.deepEqual(f5Lost(acc, r.got), [], tag + "lost");
  assert.deepEqual(r.got, [1, ...acc], tag + "got (1 = the record that was sent and thrown)");
}
test("FIX F5 A5a: a post() that delivers, is acked inside, then throws: T, then all 0 (transfer)", TB, () => gF5A5a(NS));
function gF5A5b(M) {
  const r = f5Rig(M, "transfer"), tag = "FIX F5 A5b: ", acc = [], codes = [];
  const c = r.cons(), p = r.prod();
  r.all();
  r.after = F5T;
  codes.push(f5Push(p, acc, 1));
  for (let v = 2; v <= 13; v++) { codes.push(f5Push(p, acc, v)); r.all(); c.drain(); r.all(); }
  assert.deepEqual(codes, ["T", 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1], tag + "pushes");
  assert.deepEqual(r.got, [1, ...acc], tag + "delivered");
}
test("FIX F5 A5b: limit: a post() that delivers and throws with no ack: 4 more pushes, then FULL; accepted records still arrive", TB, () => gF5A5b(NS));
// B3b-2 (BT0 a5c.log): the bye now retires the producer after the burst: auto lost 8 -> 4, transfer ends 4 (RETIRED) instead of 1 (FULL).
test("FIX F5 A5c: limit: sends, throws, a burst follows: CAP 4 loses 4 (auto and transfer), the lane ends RETIRED (4)", T, () => {
  for (const [mode, want, lost] of [["auto", "T000011" + "4".repeat(10), [2, 3, 4, 5]], ["transfer", "T000011" + "4".repeat(10), [2, 3, 4, 5]]]) {
    const r = f5Rig(NS, mode), acc = []; let codes = "";
    if (mode === "auto") r.start(); else { r.cons(); r.prod(); r.all(); }
    r.after = F5T;
    for (let v = 1; v <= 7; v++) codes += f5Push(r.p, acc, v);
    for (let v = 8; v <= 17; v++) { r.to(r.b); r.c.drain(); r.to(r.a); codes += f5Push(r.p, acc, v); }
    assert.equal(codes, want, "FIX F5 A5c " + mode + ": pushes");
    assert.deepEqual(f5Lost(acc, r.got), lost, "FIX F5 A5c " + mode + ": lost");
  }
});

// A6: two lanes of one transport with CAP 4 and 16 (both creation orders), all four ends made before the first push. Hand: each lane
// takes exactly its own CAP records, the next push is FULL, the drain returns them in order; two laps so the index wraps.
// "shared": the SAB ring; "transfer": the fallback ring. A `mask` that outlives its lane breaks the lane made first.
function gF5A6(M, mode, caps) {
  const [a, b] = syncPair(true), tag = "FIX F5 A6 " + mode + " [" + caps + "]: ", lanes = [];
  caps.forEach((cap, id) => {
    const got = [], L = { capacity: cap, words: 1 };
    const c = M.mailbox(b, L, { role: "consumer", mode, id, onRecord: (v, o) => got.push(v[o]) });
    lanes.push({ cap, id, got, c, p: M.mailbox(a, L, { role: "producer", mode, id }) });
  });
  for (let lap = 0; lap < 2; lap++) {
    for (const x of lanes) {
      const base = 1000 * (x.id + 1) + 100 * lap, codes = [], want = [];
      for (let k = 0; k < x.cap; k++) { codes.push(x.p.push([base + k], 0)); want.push(base + k); }
      assert.deepEqual(codes, PR1B_ZEROS(x.cap), tag + "lane " + x.id + " lap " + lap + " pushes");
      assert.equal(x.p.push([-1], 0), 1, tag + "lane " + x.id + " lap " + lap + " FULL");
      x.got.length = 0;
      assert.equal(x.c.drain(), x.cap, tag + "lane " + x.id + " lap " + lap + " drain");
      assert.deepEqual(x.got, want, tag + "lane " + x.id + " lap " + lap + " records");
    }
  }
  for (const x of lanes) { x.p.dispose(); x.c.dispose(); }
}
const F5_MASK = "var mask = cap - 1, n = cap * w;";
test("FIX F5 A6: lanes of CAP 4 and 16 on one transport, both orders, shared and transfer: CAP OK, then FULL, records exact, two laps (pin)", TB, () => {
  for (const mode of ["shared", "transfer"]) for (const caps of [[4, 16], [16, 4]]) gF5A6(NS, mode, caps);
});
test("FIX F5 A6 control: a module-level mask (the last lane made sets it) -> the records of the other lane are wrong", TB, async () => {
  const M = await importText(splice(SRC, F5_MASK, "mask = cap - 1; var n = cap * w;") + "\nlet mask = 0;\n");
  for (const mode of ["shared", "transfer"]) {
    for (const caps of [[4, 16], [16, 4]]) {
      wrong(() => gF5A6(M, mode, caps), /FIX F5 A6 .*(records|pushes|drain|FULL)/);
    }
  }
});

// =====================================================================================================================
// B3b-2 (lw:mb:bye): BY1 to BY18 (+ the E7 pin). Written from plan.md CURRENT (C-50..C-56) and its Assertions, not from the engine
// diff. CAP 4, W 1 unless said. Push strings: 0 OK, 1 FULL, 4 RETIRED, 5 REJECTED, T threw. Triples are modes.
// "(pin)" = also passes on 9f99d99d. Every other test fails there, with three exceptions: BY12 control noState (same anchor and outcome),
// the BY2 "(pin of a known limit)" and the E7 pin hold on both. The limit of BY17 describes this engine: it fails there.
// Control outcomes ("<mutant> -> <outcome>") are the values of the gen.py mutant builds in .handoff/b3/bye/w3d/out/*-<mutant>.log
// (BT0; BY17 and BY18: review R1a, lanes-w3d/D/rvw1/a/x5.log and gaps.log), read against the assertion's own description of what the cut must do; they are never read off the build under test.
// =====================================================================================================================
// ---- every splice anchor of this section, in one table (B1 may word a line differently: fix it HERE, nowhere else) ----
const BYA = {
  LATCH: "sent = true; credit--; fbn = (fbn + 1) | 0; fly++;",                                  // C-52: the latch on slow()'s count line
  SENTRET: "if (--fly === 0 && att && gate === -1) attach(); }",                                // after it: where the sentAfter control sets the latch
  GUARD: "if (gate > 0 || !m || m.id !== id || (m.gen !== gen && m.gen !== 0)) return;",         // C-52 line 1
  GEN_TEST: "(m.gen !== gen && m.gen !== 0)",
  CLOSE: "if (gate === -1 && !sent) { open = false; credit = 0; return; }",                      // C-52 line 2
  OPEN_VD: "if (gen === 1 || vd) opened();",                                                    // C-52: the hello listener
  LATE_D: 'if (!took) later(cg);\n        else try { transport.post("lw:mb:bye", { id: id, gen: cg }); } catch (e) {',   // C-55 in dispose(): the delayed / at-once choice
  CATCH_B: 'if (!took) later(cg);\n      else try { transport.post("lw:mb:bye", { id: id, gen: cg }); } catch (e2) { /* e wins */ }',   // C-50: the constructor catch
  CATCH_L: "if (!took) later(cg);\n      else try {",
  TOOK_C: "var took = pv !== null || fbTail !== 0;",                                             // C-50: what the constructor catch reads
  SAY: "say = !dead && !sealed && nx === null",                                                 // C-50 in dispose()
  HAS: "if (reg.has(id)) return;",                                                              // C-55 inside later()
  KBYE: 'else if (!sealed) transport.post("lw:mb:bye", { id: id, gen: cg });',                   // C-50 in kill()
  OFF_C56: "offAll(ol, ol2, null, null, false)",                                                // C-53: C-56's late line
  OFF_CATCH: "offAll(oh, oa, on, ob, false);",                                                  // C-53: the producer's constructor catch
  OFF_RETIRE: "offAll(oh, oa, on, ob, rethrow);",                                               // C-53: retire()
  UNDO: "{ credit++; fbn = (fbn - 1) | 0; }",                                                   // C-6: the throw's undo (the latch must stay)
  RE_STATE: /(if \(!sealed\) reg\.delete\(id\);\s*)if \(i32 !== null\) Atomics\.store\(i32, 65, 1\);/,   // C-41: dispose()'s STATE store
  RE_RETIRE: /(if \(gate === -1 && !sent\) \{ open = false; credit = 0; return; \}\s*)retire\(false\);/,   // C-52 line 3
};
// one edit = [anchor string | RegExp, replacement]; exactly one match each, else "source drifted"
function byText(...edits) {
  return edits.reduce((t, [a, to]) => {
    if (typeof a === "string") return splice(t, a, to);
    const n = (t.match(new RegExp(a.source, "g")) || []).length;
    if (n !== 1) throw new Error("MP: source drifted -- /" + a.source + "/ matches " + n + " times, expected 1");
    return t.replace(a, to);
  }, SRC);
}
const byMod = (...edits) => importText(byText(...edits));
const byInGuard = (to) => [BYA.GUARD, BYA.GUARD.replace(BYA.GEN_TEST, to)];
// the controls (gen.py's mutants), each a list of edits
const BYM = {
  noRetire: [[BYA.RE_RETIRE, "$1"]],
  noClose: [[BYA.CLOSE, "if (gate === -1 && !sent) return;"]],
  ad14: [[BYA.CLOSE, ""]],
  noCredit0: [[BYA.CLOSE, BYA.CLOSE.replace("open = false; credit = 0;", "open = false;")]],
  noOpenF: [[BYA.CLOSE, BYA.CLOSE.replace("open = false; credit = 0;", "credit = 0;")]],
  gen1: [byInGuard("m.gen !== 1")],
  anyGen: [[BYA.GUARD, BYA.GUARD.replace(" || " + BYA.GEN_TEST, "")]],
  noVdOpen: [[BYA.OPEN_VD, "if (gen === 1) opened();"]],
  byeSync: [[BYA.LATE_D, BYA.LATE_D.replace("!took", "false")]],
  freshVd: [[BYA.LATE_D, BYA.LATE_D.replace("!took", "!took && sg === 0")]],
  delayAttached: [[BYA.LATE_D, BYA.LATE_D.replace("!took", "fbTail === 0")]],
  noHas: [[BYA.HAS, ""]],
  sealedBye: [[BYA.SAY, "say = !dead && nx === null"]],
  sayDead: [[BYA.SAY, "say = !sealed && nx === null"]],
  sayParked: [[BYA.SAY, "say = !dead && !sealed"]],
  off3: [[BYA.OFF_C56, "offAll(ol, null, null, null, false)"]],
  catchOff: [[BYA.OFF_CATCH, "offAll(oh, oa, on, null, false);"]],
  retireOff: [[BYA.OFF_RETIRE, "offAll(oh, oa, on, null, rethrow);"]],
  gate4: [[BYA.GUARD, BYA.GUARD.replace("gate > 0", "gate === 4")]],
  latchUndo: [[BYA.UNDO, "{ credit++; fbn = (fbn - 1) | 0; sent = false; }"]],
  noState: [[BYA.RE_STATE, "$1"]],
  sentAfter: [[BYA.LATCH, BYA.LATCH.replace("sent = true; ", "")], [BYA.SENTRET, BYA.SENTRET + "\n      sent = true;"]],
  cg1: [[BYA.LATE_D, BYA.LATE_D.replaceAll("cg", "cg || 1")]],
  noCatchLater: [[BYA.CATCH_L, "if (!took) { }\n      else try {"]],
  catchLaterOnly: [[BYA.CATCH_B, "later(cg);"]],
  killSealed: [[BYA.KBYE, BYA.KBYE.replace("else if (!sealed)", "else")]],
  killCg1: [[BYA.KBYE, BYA.KBYE.replace("gen: cg", "gen: cg || 1")]],
  catchTookRec: [[BYA.TOOK_C, "var took = fbTail !== 0;"]],
  offsFirst: [[BYA.LATE_D, "offAll(os, orr, null, null, true); os = null; orr = null;\n        " + BYA.LATE_D]],
  byeRethrow: [[BYA.RE_RETIRE, "$1retire(true);"]],
};
const byCtl = (name) => byMod(...BYM[name]);

test("B3b-2 G0: every anchor of the B3b-2 table occurs exactly once in Worker.js; each control builds", T, async () => {
  for (const [k, a] of Object.entries(BYA)) {
    if (k === "GEN_TEST") continue;
    if (typeof a === "string") splice(SRC, a, a); else assert.equal((SRC.match(new RegExp(a.source, "g")) || []).length, 1, k);
  }
  for (const k of Object.keys(BYM)) assert.ok(byText(...BYM[k]) !== SRC, "control " + k + " changes the text");
});

// ---- the rig: FIFO by-value transport pair with hand-driven microtasks (probe rig.mjs of BT0, ported). toB() = a message task on the
// consumer's thread: it runs that thread's microtasks first. Run each leg inside byRun(): it swaps queueMicrotask for a hand queue. ----
const byMicro = [];
function byRun(fn) {
  const q0 = globalThis.queueMicrotask; byMicro.length = 0;
  globalThis.queueMicrotask = (f) => { byMicro.push(f); };
  try { return fn(); } finally { globalThis.queueMicrotask = q0; byMicro.length = 0; }
}
const byFlush = () => { while (byMicro.length) byMicro.shift()(); };
const BY_T = "BY T";
const byBoom = () => { throw new Error(BY_T); };
function byRig(M, { cap = 4, w = 1 } = {}) {
  const mk = () => ({ M: new Map(), q: [], on(k, f) { (this.M.get(k) || this.M.set(k, new Set()).get(k)).add(f); return () => this.M.get(k).delete(f); } });
  let a = null, b = null;
  const S = { get a() { return a; }, get b() { return b; }, msgs: [], aThrow: () => false, bThrow: () => false, bAfter: () => false, hook: null, pre: null, onRec: null, v: 0, got: [] };
  const give = (X, [k, d]) => { for (const f of [...(X.M.get(k) || [])]) try { f(d); } catch (e) { if (e.message !== BY_T) throw e; } };
  a = mk(); b = mk();
  a.post = (k, d) => { if (S.pre) S.pre(k); if (S.aThrow(k, d)) byBoom(); S.msgs.push(["P", k, { ...d }]); b.q.push([k, { ...d }]); };
  b.post = (k, d) => {
    if (S.pre) S.pre(k); if (S.bThrow(k, d)) byBoom();
    S.msgs.push(["C", k, { ...d }]); a.q.push([k, { ...d }]);
    if (S.hook) S.hook(k);
    if (S.bAfter(k)) byBoom();
  };
  S.oneA = () => { if (a.q.length) give(a, a.q.shift()); };
  S.oneB = () => { byFlush(); if (b.q.length) give(b, b.q.shift()); byFlush(); };
  S.toA = () => { while (a.q.length) S.oneA(); };
  S.toB = () => { byFlush(); while (b.q.length) S.oneB(); };
  S.all = () => { do { S.toB(); S.toA(); } while (a.q.length || b.q.length || byMicro.length); };
  S.C = (mode, c = cap) => M.mailbox(b, { capacity: c, words: w }, { role: "consumer", mode, onRecord: (x, i) => { S.got.push(x[i]); if (S.onRec) S.onRec(x[i]); } });
  S.P = (mode) => { const p = M.mailbox(a, { capacity: cap, words: w }, { role: "producer", mode }); p.acc = []; return p; };
  S.push = (p, n = 1) => {
    let r = "";
    for (let i = 0; i < n; i++) {
      const x = ++S.v; let o;
      try { o = p.push(new Int32Array(w).fill(x), 0); } catch (e) { if (e.message !== BY_T) throw e; o = "T"; }
      if (o === 0) p.acc.push(x);
      r += o;
    }
    return r;
  };
  S.rounds = (p, c, n) => { let r = ""; for (let i = 0; i < n; i++) { S.all(); r += S.push(p); S.all(); c.drain(); S.all(); } return r; };
  S.lost = (p) => p.acc.filter((x) => !S.got.includes(x)).length;
  S.listeners = (X) => [...X.M.values()].reduce((n, s) => n + s.size, 0);
  S.byes = () => S.msgs.filter((m) => m[1] === "lw:mb:bye");
  S.gens = (g, m) => { for (let i = 1; i < g; i++) S.P(m).dispose(); return S.P(m); };   // g - 1 producers of the id end first: the next is generation g
  S.inj = (X, k, d) => { for (const f of [...(X.M.get(k) || [])]) f(d); };
  return S;
}
const byLeg = (M, fn) => byRun(() => fn(M));
const BY_ZERO = (n) => "0".repeat(n);

// ---- BY1 (LEDGER E3, claims.mjs C): n records delivered to C1, then C2 (block or a task later): nothing lost, the producer is told ----
// Hand: the bye retires a producer that has sent; under C2 every push is RETIRED (4). "auto" with cc=8 is a refused SAB (CAP 2 mismatch).
function byBY1(M, mode, cc, n, later) {
  const S = byRig(M), p = S.P(mode), c1 = S.C(mode, cc);
  S.all(); S.rounds(p, c1, n); c1.dispose(); if (later) S.all();
  const c2 = S.C(mode, cc);
  return S.rounds(p, c2, 12) + "/" + S.lost(p);
}
const BY1_CELLS = [["transfer", 4], ["auto", 8]];
test("B3b-2 BY1: n = 2, 4, 6 delivered to C1, then C2 (block or a task later): 4 x 12, lost 0 (transfer; auto with a refused SAB)", T, () => {
  for (const [mode, cc] of BY1_CELLS) for (const n of [2, 4, 6]) for (const later of [false, true]) {
    assert.equal(byLeg(NS, (M) => byBY1(M, mode, cc, n, later)), "4".repeat(12) + "/0", `BY1 ${mode} cc=${cc} n=${n} later=${later}`);
  }
});
test("B3b-2 BY1 control: noRetire -> the bye closes nothing, the old run 000011111111 (n = 4)", T, async () => {
  const M = await byCtl("noRetire");
  for (const [mode, cc] of BY1_CELLS) assert.equal(byLeg(M, (X) => byBY1(X, mode, cc, 4, false)).split("/")[0], "000011111111", `BY1 noRetire ${mode}`);
});

// ---- BY2 (LEDGER E3, sched-E1 with a microtask after dispose()): nobody there, k = 3 pushed, then C2 ----
// Gen 1: the bye reaches a producer that has sent nothing: window closed -> 111; C2's hello reopens it -> 0 x 12. Gen 2 with C1 attached (auto / shared):
// the producer has sent into the SAB lane -> retired: 444, then 4 x 12.
function byBY2(M, g, mode, k) {
  const S = byRig(M), p = S.gens(g, mode);
  S.toB(); const c1 = S.C(mode); S.toB(); if (g > 1) S.all();
  c1.dispose(); byFlush(); S.toA();
  const r = S.push(p, k); S.toB();
  const c2 = S.C(mode), r2 = S.rounds(p, c2, 12);
  return r + " " + r2 + " lost " + S.lost(p);
}
const BY2_WANT = (g, mode) => g === 1 ? "111 " + BY_ZERO(12) + " lost 0" : "444 " + "4".repeat(12) + " lost 0";
test("B3b-2 BY2: a consumer gone for one delivery (a microtask after dispose()): gen 1 111 then 0 x 12, gen 2 attached 444 then 4 x 12, lost 0", T, () => {
  for (const mode of ["auto", "shared", "transfer"]) assert.equal(byLeg(NS, (M) => byBY2(M, 1, mode, 3)), BY2_WANT(1, mode), "BY2 gen 1 " + mode);
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(NS, (M) => byBY2(M, 2, mode, 3)), BY2_WANT(2, mode), "BY2 gen 2 " + mode);
});
// The same with no microtask between dispose() and C2: the delayed bye finds C2 in the registry and is not sent. Only a transport that
// delivers inside that block, to nobody, can do this. Hand: C2 attaches before the first push of the rounds, with FBN 3 against 0 delivered,
// so it never reads the SAB: CAP (4) more are accepted, then FULL; 3 + 4 = 7 lost. In transfer only the 3 sent to nobody are lost.
function byBY2Block(M, mode) {
  const S = byRig(M), p = S.P(mode);
  S.toB(); const c1 = S.C(mode); S.toB();
  c1.dispose(); S.toA();
  const r = S.push(p, 3); while (S.b.q.length) S.b.q.shift();    // nobody is there to take them
  const c2 = S.C(mode), r2 = S.rounds(p, c2, 12);
  return r + " " + r2 + " lost " + S.lost(p) + " byes " + S.byes().length;
}
test("B3b-2 BY2 (pin of a known limit): delivered to nobody inside the dispose-and-remount block: no bye, auto and shared lose 7 and end at FULL, transfer loses 3", TB, () => {
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(NS, (M) => byBY2Block(M, mode)), "000 000011111111 lost 7 byes 0", mode);
  assert.equal(byLeg(NS, (M) => byBY2Block(M, "transfer")), "000 " + BY_ZERO(12) + " lost 3 byes 0");
});
test("B3b-2 BY2 control: noClose -> the old run, 000 then 000011111111 lost 7 (auto, shared) / 0 x 12 lost 3 (transfer)", T, async () => {
  const M = await byCtl("noClose");
  assert.equal(byLeg(M, (X) => byBY2(X, 1, "auto", 3)), "000 000011111111 lost 7");
  assert.equal(byLeg(M, (X) => byBY2(X, 1, "shared", 3)), "000 000011111111 lost 7");
  assert.equal(byLeg(M, (X) => byBY2(X, 1, "transfer", 3)), "000 " + BY_ZERO(12) + " lost 3");
});
test("B3b-2 BY2 control: gen1 (the guard tests m.gen !== 1) -> gen 1 000 then 000011111111 lost 7; gen 2 attached 000 then 044444444444 lost 4", T, async () => {
  const M = await byCtl("gen1");
  assert.equal(byLeg(M, (X) => byBY2(X, 1, "auto", 3)), "000 000011111111 lost 7", "gen 1: the consumer never learned a generation, its bye (gen 0) is ignored too");
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(M, (X) => byBY2(X, 2, mode, 3)), "000 044444444444 lost 4", "BY2 gen1 " + mode);
});

// ---- BY3: remount in one block (A took nothing; k records in flight): nothing lost, in order (pin); A attached: RETIRED ----
function byBY3(M, g, mode, cc, k) {
  const S = byRig(M), p = S.gens(g, mode), c1 = S.C(mode, cc);
  S.all(); const r1 = S.push(p, k); c1.dispose();
  const c2 = S.C(mode, cc), r = S.rounds(p, c2, 8);
  return r1 + "," + r + (S.lost(p) === 0 && JSON.stringify(S.got) === JSON.stringify(p.acc) ? "/ok" : "/LOST");
}
// k = 4 in flight: the ring is full until C2 drains (hand: FULL once, then 0 x 7)
const BY3_PIN = { 0: "," + BY_ZERO(8), 1: "0," + BY_ZERO(8), 4: "0000,1" + BY_ZERO(7) };
test("B3b-2 BY3 (pin): remount in one block, gen 1 and 2, A took nothing, k = 0, 1, 4 in flight: lost 0, in order", TB, () => {
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) for (const k of [0, 1, 4]) {
    assert.equal(byLeg(NS, (M) => byBY3(M, g, mode, cc, k)), BY3_PIN[k] + "/ok", `BY3 gen ${g} ${mode} cc=${cc} k=${k}`);
  }
});
test("B3b-2 BY3: remount in one block, A attached (auto, shared at cc 4): the bye retires the producer, 4 x 8", T, () => {
  for (const g of [1, 2]) for (const mode of ["auto", "shared"]) for (const k of [0, 1, 4]) {
    const want = { 0: "", 1: "0", 4: "0000" }[k] + "," + "4".repeat(8);
    assert.equal(byLeg(NS, (M) => byBY3(M, g, mode, 4, k)).split("/")[0], want, `BY3 attached gen ${g} ${mode} k=${k}`);
  }
});
for (const name of ["byeSync", "freshVd"]) {
  test(`B3b-2 BY3 control: ${name} -> red at k = 1 and 4: the sent record is retired (0,44444444 / 0000,44444444)`, T, async () => {
    const M = await byCtl(name);
    for (const g of [1, 2]) {
      assert.equal(byLeg(M, (X) => byBY3(X, g, "transfer", 4, 0)).split("/")[0], "," + BY_ZERO(8), "k=0 stays green");
      assert.equal(byLeg(M, (X) => byBY3(X, g, "transfer", 4, 1)).split("/")[0], "0," + "4".repeat(8));
      assert.equal(byLeg(M, (X) => byBY3(X, g, "transfer", 4, 4)).split("/")[0], "0000," + "4".repeat(8));
    }
  });
}
test("B3b-2 BY3 control: delayAttached -> an attached A's bye is late: auto cc=4 gen 1 ,00004444 / 0,00044444 / 0000,44444444", T, async () => {
  const M = await byCtl("delayAttached");
  for (const [k, want] of [[0, ",00004444"], [1, "0,00044444"], [4, "0000,44444444"]]) assert.equal(byLeg(M, (X) => byBY3(X, 1, "auto", 4, k)).split("/")[0], want, "k=" + k);
});

// ---- BY4 (S8): B never learned a generation, left after A; k = 4 sent after B left; C comes ----
// The bye carries gen 0 (never learned), which a gen-2 producer accepts: it retires at once -> 0000 (k = 4 sent), then 4 x 10.
function byBY4(M, g, mode, cc, k) {
  const S = byRig(M), p = S.gens(g, mode), a = S.C(mode, cc);
  S.all(); a.dispose(); const b = S.C(mode, cc); S.all(); b.dispose();
  const r0 = S.push(p, k); S.all();
  const c = S.C(mode, cc);
  return r0 + " " + S.rounds(p, c, 10);
}
test("B3b-2 BY4: unknown generation (S8), gen 2, k = 4 sent after B left: 0000, then 4 x 10 under C", T, () => {
  for (const [mode, cc] of BY1_CELLS) assert.equal(byLeg(NS, (M) => byBY4(M, 2, mode, cc, 4)), "0000 " + "4".repeat(10), "BY4 " + mode);
});
test("B3b-2 BY4 control: cg1 (gen `cg || 1`) -> the gen-2 producer ignores the bye: 0000 then FULL for good, 1 x 10", T, async () => {
  const M = await byCtl("cg1");
  for (const [mode, cc] of BY1_CELLS) assert.equal(byLeg(M, (X) => byBY4(X, 2, mode, cc, 4)), "0000 " + "1".repeat(10), "BY4 cg1 " + mode);
});

// ---- BY5: a bye before any push, then a consumer a task later: 11 (window closed), then 0 x 8 (the hello reopens), gen 1 and 2 ----
function byBY5(M, g, mode, cc) {
  const S = byRig(M), p = S.gens(g, mode), c1 = S.C(mode, cc);
  S.all(); c1.dispose(); S.all();
  const r1 = S.push(p, 2), c2 = S.C(mode, cc);
  return r1 + " " + S.rounds(p, c2, 8);
}
test("B3b-2 BY5: a bye before any push, then a consumer a task later: 11, then 0 x 8 (gen 1 and 2; transfer, refused SAB)", T, () => {
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) assert.equal(byLeg(NS, (M) => byBY5(M, g, mode, cc)), "11 " + BY_ZERO(8), `BY5 gen ${g} ${mode}`);
});
for (const [name, g1, g2] of [["ad14", "44 44444444", "44 44444444"], ["noCredit0", "00 00001111", "00 00001111"], ["noOpenF", "11 11111111", "11 11111111"], ["noVdOpen", "11 " + BY_ZERO(8), "11 11111111"]]) {
  test(`B3b-2 BY5 control: ${name} -> gen 1 "${g1}", gen 2 "${g2}"`, T, async () => {
    const M = await byCtl(name);
    for (const [mode, cc] of BY1_CELLS) {
      assert.equal(byLeg(M, (X) => byBY5(X, 1, mode, cc)), g1, `BY5 ${name} gen 1 ${mode}`);
      assert.equal(byLeg(M, (X) => byBY5(X, 2, mode, cc)), g2, `BY5 ${name} gen 2 ${mode}`);
    }
  });
}

// ---- BY6 (pin): B made in the same block as A's dispose(): not one bye; 0 x 8 ----
function byBY6(M, g, mode, cc) {
  const S = byRig(M), p = S.gens(g, mode), a = S.C(mode, cc);
  if (cc === 8 || mode === "transfer") S.all();
  a.dispose(); const b = S.C(mode, cc), r = S.rounds(p, b, 8);
  return S.byes().length + " " + r;
}
test("B3b-2 BY6 (pin): B made in the block of A's dispose(): 0 byes, 0 x 8 (gen 1 and 2, four modes / caps)", TB, () => {
  for (const g of [1, 2]) for (const [mode, cc] of [["auto", 4], ["auto", 8], ["shared", 4], ["transfer", 4]]) {
    assert.equal(byLeg(NS, (M) => byBY6(M, g, mode, cc)), "0 " + BY_ZERO(8), `BY6 gen ${g} ${mode} cc=${cc}`);
  }
});
test("B3b-2 BY6 control: noHas (no `reg.has` test in later()) -> the bye lands behind B's hello and closes its window: 1 x 8", T, async () => {
  const M = await byCtl("noHas");
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) assert.equal(byLeg(M, (X) => byBY6(X, g, mode, cc)).split(" ")[1], "11111111", `BY6 noHas gen ${g} ${mode}`);
});

// ---- BY7: a throwing bye. Fresh lane: silent. Served lane: dispose() throws after every off() ran (listeners 0), a second dispose() is silent.
// kill(): it throws (listeners stay: C-13). One try each. Limit (C-51): the fallback producer, 4 records in flight, reads 0000 and then FULL. ----
function byBY7(M, mode, how) {
  const S = byRig(M), p = S.P(mode), c1 = S.C(mode, how === "fresh" ? 8 : 4);
  S.all(); if (how !== "fresh") S.rounds(p, c1, 1);
  let n = 0; const off0 = S.listeners(S.b);
  S.bThrow = (k) => k === "lw:mb:bye" && ++n === 1;
  let t = "silent";
  try { if (how === "kill") S.inj(S.b, "lw:mb:rec", { id: 0, gen: 1, v: null }); else c1.dispose(); } catch (e) { t = "threw"; }
  byFlush(); const l1 = S.listeners(S.b);
  let t2 = "silent"; try { c1.dispose(); byFlush(); } catch (e) { t2 = "threw"; }
  const r = S.push(p, 6); S.all(); const r2 = S.push(p, 2), c2 = S.C(mode), r3 = S.rounds(p, c2, 6);
  return { t, ls: off0 + ">" + l1, t2, n, noC: r + "|" + r2, c2: r3 };
}
const BY7_WANT = {
  "fresh auto": { t: "silent", ls: "2>0", t2: "silent", n: 1, noC: "000011|11", c2: "111111" },
  "fresh shared": { t: "silent", ls: "2>0", t2: "silent", n: 1, noC: "555555|55", c2: "555555" },
  "fresh transfer": { t: "silent", ls: "2>0", t2: "silent", n: 1, noC: "000011|11", c2: "111111" },
  "served auto": { t: "threw", ls: "2>0", t2: "silent", n: 1, noC: "000044|44", c2: "444444" },
  "served shared": { t: "threw", ls: "2>0", t2: "silent", n: 1, noC: "000044|44", c2: "444444" },
  "served transfer": { t: "threw", ls: "2>0", t2: "silent", n: 1, noC: "000011|11", c2: "111111" },
  "kill auto": { t: "threw", ls: "2>2", t2: "silent", n: 1, noC: "000044|44", c2: "444444" },
  "kill shared": { t: "threw", ls: "2>2", t2: "silent", n: 1, noC: "000044|44", c2: "444444" },
  "kill transfer": { t: "threw", ls: "2>2", t2: "silent", n: 1, noC: "000011|11", c2: "111111" },
};
test("B3b-2 BY7: a throwing bye: fresh lane silent; served lane and kill() throw once, every off() ran, a second dispose() is silent", T, () => {
  for (const [k, want] of Object.entries(BY7_WANT)) { const [how, mode] = k.split(" "); assert.deepEqual(byLeg(NS, (M) => byBY7(M, mode, how)), want, "BY7 " + k); }
});
test("B3b-2 BY7 control: byeSync -> the fresh lane's bye is synchronous, its dispose() throws", T, async () => {
  const M = await byCtl("byeSync");
  for (const mode of ["auto", "shared", "transfer"]) assert.equal(byLeg(M, (X) => byBY7(X, mode, "fresh")).t, "threw", "BY7 byeSync " + mode);
});
test("B3b-2 BY7 control: delayAttached -> the served SAB lane's bye is delayed, its dispose() is silent", T, async () => {
  const M = await byCtl("delayAttached");
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(M, (X) => byBY7(X, mode, "served")).t, "silent", "BY7 delayAttached " + mode);
});

// ---- BY8: fields exactly {id, gen}; a held bye; counts; stale and foreign byes ----
test("B3b-2 BY8: the bye's fields are exactly {id, gen}: gen = the generation served, 0 when none was ever learned", T, () => {
  byRun(() => {
    for (const mode of ["transfer", "shared"]) for (const g of [1, 2]) {
      const S = byRig(NS), p = S.gens(g, mode), c = S.C(mode);
      S.all(); S.rounds(p, c, 1); c.dispose(); byFlush();
      assert.deepEqual(S.byes().map((x) => x[2]), [{ id: 0, gen: g }], `BY8 fields gen ${g} ${mode}`);
    }
    const S = byRig(NS), c = S.C("transfer"); c.dispose(); byFlush();
    assert.deepEqual(S.byes().map((x) => x[2]), [{ id: 0, gen: 0 }], "BY8 no producer ever seen: gen 0");
  });
});
test("B3b-2 BY8: a held bye: one record delivered and acked, dispose(), 5 pushes: 00001 (transfer) / 00004 (shared); once released: 4", T, () => {
  for (const [mode, want] of [["transfer", "00001"], ["shared", "00004"]]) {
    byRun(() => {
      const S = byRig(NS), p = S.P(mode), c = S.C(mode);
      S.all(); S.push(p); S.all(); c.drain(); S.all(); c.dispose(); byFlush();
      assert.equal(S.push(p, 5), want, "BY8 held " + mode);
      S.all(); assert.equal(S.push(p), "4", "BY8 released " + mode);
    });
  }
});
// [bye count after the first act, after the second]
function byBY8Counts(M, mode) {
  const o = {};
  { const S = byRig(M), p = S.P(mode), c = S.C(mode); S.all(); S.rounds(p, c, 1); c.dispose(); c.dispose(); byFlush(); o.twice = S.byes().length; }
  { const S = byRig(M), p = S.P(mode), c = S.C(mode); S.all(); S.rounds(p, c, 1); S.inj(S.b, "lw:mb:rec", { id: 0, gen: 1, v: null }); byFlush(); const n1 = S.byes().length; try { c.dispose(); } catch (e) { /* none expected */ } byFlush(); o.malformed = [n1, S.byes().length]; }
  { const S = byRig(M), p = S.P(mode), c = S.C(mode); S.all(); S.rounds(p, c, 1); S.push(p, 1); S.toB(); S.b.__lwMb.consumer.get(0)(); c.drain(); c.dispose(); byFlush(); o.sealed = S.byes().length; }
  for (const how of ["dispose", "kill"]) {
    const S = byRig(M), p = S.P(mode), c = S.C(mode); S.all(); S.push(p, 2); S.toB(); p.dispose(); const p2 = S.P(mode); S.toB(); S.msgs.length = 0;
    if (how === "dispose") c.dispose(); else S.inj(S.b, "lw:mb:rec", { id: 0, gen: 1, v: null });
    byFlush();
    o[how] = S.byes().length + "/" + S.msgs.filter((x) => x[1] === "lw:mb:nak" && x[2].why === 7).length;
  }
  return o;
}
const BY8_WANT = { twice: 1, malformed: [1, 1], sealed: 0, dispose: "0/0", kill: "0/1" };   // dispose() once; kill then dispose(); sealed; offer parked: bye count / why 7 count
test("B3b-2 BY8: bye counts: dispose() 1; malformed rec 1 and a later dispose() still 1; sealed 0; offer parked 0 (a why 7 only from kill())", T, () => {
  for (const mode of ["transfer", "shared"]) assert.deepEqual(byLeg(NS, (M) => byBY8Counts(M, mode)), BY8_WANT, "BY8 counts " + mode);
});
test("B3b-2 BY8 control: sayDead (no `!dead`) -> the dispose() after the kill posts a second bye: [1, 2]", T, async () => {
  const M = await byCtl("sayDead");
  for (const mode of ["transfer", "shared"]) assert.deepEqual(byLeg(M, (X) => byBY8Counts(X, mode)).malformed, [1, 2], "BY8 sayDead " + mode);
});
test("B3b-2 BY8 control: sealedBye (no `!sealed`) -> a sealed consumer posts one: 1", T, async () => {
  const M = await byCtl("sealedBye");
  for (const mode of ["transfer", "shared"]) assert.equal(byLeg(M, (X) => byBY8Counts(X, mode)).sealed, 1, "BY8 sealedBye " + mode);
});
test("B3b-2 BY8 control: sayParked (no `nx === null`) -> dispose() with an offer parked posts a bye: 1/0", T, async () => {
  const M = await byCtl("sayParked");
  for (const mode of ["transfer", "shared"]) { const o = byLeg(M, (X) => byBY8Counts(X, mode)); assert.equal(o.dispose, "1/0", "BY8 sayParked dispose " + mode); assert.equal(o.kill, "0/1", "kill() is unchanged"); }
});
function byBY8Foreign(M, mode, d) {
  const S = byRig(M), p = S.gens(2, mode), c = S.C(mode);
  S.all(); const r0 = S.rounds(p, c, 1); S.inj(S.a, "lw:mb:bye", d);
  return r0 + S.rounds(p, c, 4);
}
test("B3b-2 BY8 (pin): a stale gen 1 bye on a serving gen 2 producer, and a bye of another id: ignored (00000); the anyGen control is the gate", TB, () => {
  for (const mode of ["transfer", "shared"]) for (const d of [{ id: 0, gen: 1 }, { id: 1, gen: 2 }, { id: 0, gen: 3 }]) {
    assert.equal(byLeg(NS, (M) => byBY8Foreign(M, mode, d)), "00000", `BY8 foreign ${mode} ${JSON.stringify(d)}`);
  }
});
test("B3b-2 BY8 control: anyGen (no generation test) -> the stale gen 1 bye retires the serving gen 2 producer: 04444", T, async () => {
  const M = await byCtl("anyGen");
  for (const mode of ["transfer", "shared"]) assert.equal(byLeg(M, (X) => byBY8Foreign(X, mode, { id: 0, gen: 1 })), "04444", "BY8 anyGen " + mode);
});

// ---- BY9: listeners and registry around the producer's listener 4 (C-53, C-56) ----
const byMkS = () => ({ M: new Map(), o: null, on(k, f) { (this.M.get(k) || this.M.set(k, new Set()).get(k)).add(f); return () => this.M.get(k).delete(f); }, post(k, d) { for (const f of [...(this.o.M.get(k) || [])]) f({ ...d }); } });
const byCount = (x) => { let n = 0; for (const s of x.M.values()) n += s.size; return n; };
// an attached ack and a bye delivered INSIDE the producer's constructor (a sync transport): the lane ends in its own constructor
function byBY9a(M) {
  const y = byMkS();
  y.post = (k) => { if (k === "lw:mb:sab") for (const [t, d] of [["lw:mb:ack", { id: 0, gen: y.__lwMb.gen, delivered: 0, attached: true }], ["lw:mb:bye", { id: 0, gen: y.__lwMb.gen }]]) for (const f of [...(y.M.get(t) || [])]) f(d); };
  const q = M.mailbox(y, CB, { role: "producer" });
  let z; try { M.mailbox(y, CB, { role: "producer" }); z = "constructs"; } catch (e) { z = "already live"; }
  return q.push([1], 0) + " " + z + " " + byCount(y);
}
// a why 7 replayed inside on("lw:mb:nak"): retire() runs before offBye exists (C-53)
function byBY9b(M) {
  const x = byMkS(), on = x.on;
  x.on = function (k, f) { const o = on.call(this, k, f); if (k === "lw:mb:nak") f({ id: 0, gen: 1, why: 7 }); return o; };
  x.post = () => {};
  const q = M.mailbox(x, CB, { role: "producer" });
  return q.push([1], 0) + " " + byCount(x) + " " + x.__lwMb.producer.size;
}
// the constructor's offer post() throws
function byBY9c(M) {
  const S = byRig(M); let n = 0, t = "no throw";
  S.aThrow = (k) => k === "lw:mb:sab" && ++n === 1;
  try { S.P("shared"); } catch (e) { t = e.message; }
  const ls = S.listeners(S.a), reg = S.a.__lwMb.producer.size;
  let again; try { S.P("shared"); again = "constructs"; } catch (e) { again = "id taken"; }
  return t + " " + ls + " " + reg + " " + again;
}
// a bye retires the lane: no listener, no registry entry
function byBY9d(M, mode) {
  const S = byRig(M), p = S.P(mode), c = S.C(mode);
  S.all(); S.rounds(p, c, 1); c.dispose(); S.all();
  const r = S.push(p), o = r + " " + S.listeners(S.a) + " " + S.listeners(S.b) + " " + S.a.__lwMb.producer.size + " " + S.b.__lwMb.consumer.size;
  p.dispose(); return o + " " + S.listeners(S.a);
}
// a W mismatch on a sync transport: the bye arrives inside the first record's post(), not inside the constructor
function byBY9e(M) {
  const a = byMkS(), b = byMkS(); a.o = b; b.o = a;
  M.mailbox(b, CB, { role: "consumer", onRecord() {} });
  const p = M.mailbox(a, { capacity: 4, words: 2 }, { role: "producer" }); let r = "";
  for (let i = 0; i < 6; i++) r += p.push([1, 2], 0);
  p.dispose(); return r;
}
test("B3b-2 BY9: attached ack + bye inside the producer's constructor: push 4, the id constructs again, no listener left", T, () => {
  assert.equal(byLeg(NS, byBY9a), "4 constructs 0");
});
test("B3b-2 BY9 (pin): a why 7 replayed inside on('lw:mb:nak'): push 4, 0 listeners, registry 0", TB, () => {
  assert.equal(byLeg(NS, byBY9b), "4 0 0");
});
test("B3b-2 BY9 control: off3 (C-56's late offAll without the bye listener) -> 1 listener is left", T, async () => {
  const M = await byCtl("off3");
  assert.equal(byLeg(M, byBY9b), "4 1 0");
});
test("B3b-2 BY9 (pin): the constructor's offer post() throws: the throw reaches the caller, 0 listeners, registry 0, the id is free (catchOff is the gate)", TB, () => {
  assert.equal(byLeg(NS, byBY9c), BY_T + " 0 0 constructs");
});
test("B3b-2 BY9 control: catchOff (the constructor catch without offBye) -> 1 listener is left", T, async () => {
  const M = await byCtl("catchOff");
  assert.equal(byLeg(M, byBY9c), BY_T + " 1 0 constructs");
});
test("B3b-2 BY9: a bye retires the lane (transfer, shared): push 4, no listener on either side, both Maps empty; dispose() leaves 0", T, () => {
  for (const mode of ["transfer", "shared"]) assert.equal(byLeg(NS, (M) => byBY9d(M, mode)), "4 0 0 0 0 0", "BY9 " + mode);
});
test("B3b-2 BY9 control: retireOff (retire() without offBye) -> the producer's bye listener stays: 1", T, async () => {
  const M = await byCtl("retireOff");
  for (const mode of ["transfer", "shared"]) assert.equal(byLeg(M, (X) => byBY9d(X, mode)).split(" ")[1], "1", "BY9 retireOff " + mode);
});
test("B3b-2 BY9: sync transport, W mismatch, 6 pushes: 044444 (the first record is sent, the bye comes back inside it)", T, () => {
  assert.equal(byLeg(NS, byBY9e), "044444");
});
test("B3b-2 BY9 control: sentAfter (the latch set after the post) -> 011111", T, async () => {
  const M = await byCtl("sentAfter");
  assert.equal(byLeg(M, byBY9e), "011111");
});
// 64 remounts: tracker 0 after 3 settles, listeners 0, Maps 0; one pinned SAB keeps the tracker non-empty (the tracker can see a leak)
async function byBY9f(M, leg, pin) {
  const { tracker } = makeTracker(), keep = [], seen = new WeakSet(), x = new Int32Array([7]), q0 = globalThis.queueMicrotask;
  let sabs = 0, S;
  byMicro.length = 0; globalThis.queueMicrotask = (f) => { byMicro.push(f); };
  try {
    S = byRig(M);
    (function () {
    const tap = () => { for (const [, k, d] of S.msgs) if (k === "lw:mb:sab" && d.sab && !seen.has(d.sab)) { seen.add(d.sab); sabs++; tracker.track(d.sab, NOOP_CLEANUP, "sab"); if (pin && sabs === 1) keep.push(d.sab); } S.msgs.length = 0; };
    const post = S.a.post; S.a.post = (k, d) => { S.msgs.length = 0; const r = post(k, { ...d }); tap(); return r; };
    const mk = (id, mode) => { const cb = () => {}; tracker.track(cb, NOOP_CLEANUP, "cb"); return M.mailbox(S.b, CB, { role: "consumer", mode, id, onRecord: cb }); };
    if (leg === "ids") {
      for (let i = 0; i < 64; i++) { const mode = i & 1 ? "transfer" : "shared", p = M.mailbox(S.a, CB, { role: "producer", mode, id: i }), c = mk(i, mode); S.all(); p.push(x, 0); S.all(); c.drain(); S.all(); c.dispose(); S.all(); p.push(x, 0); }
    } else {
      let p = M.mailbox(S.a, CB, { role: "producer", mode: "auto", id: 0 }), full = 0;
      for (let i = 0; i < 64; i++) {
        const c = mk(0, "auto"); S.all();
        for (let k = 0; k < 6; k++) { const o = p.push(x, 0); if (o === 4) { p = M.mailbox(S.a, CB, { role: "producer", mode: "auto", id: 0 }); full = 0; } else if (o === 1) full++; S.all(); c.drain(); S.all(); }
        if (full > 3) { p.dispose(); p = M.mailbox(S.a, CB, { role: "producer", mode: "auto", id: 0 }); full = 0; }
        c.dispose(); S.all();
      }
      S.all(); if (p.push(x, 0) !== 4) p.dispose();
    }
    })();
  } finally { globalThis.queueMicrotask = q0; }
  byMicro.length = 0; S.msgs.length = 0;
  if (typeof globalThis.gc !== "function") return null;
  await settleAll();
  return { tracked: tracker.size(), listeners: S.listeners(S.a) + S.listeners(S.b), maps: S.a.__lwMb.producer.size + S.b.__lwMb.consumer.size, sabs };
}
test("B3b-2 BY9: 64 remounts (nobody calls the producers' dispose()): tracker 0 after 3 settles, listeners 0, Maps 0; a pinned SAB shows as >= 1", T, async () => {
  for (const leg of ["ids", "one"]) {
    const o = await byBY9f(NS, leg, false);
    if (o === null) {   // no gc() (`npm test`): this test runs itself again with it, and fails when that run fails, skips or finds no test
      assert.equal(process.env.LW_MB_GC_RERUN, undefined, "BY9 remounts: no gc() in the re-run either");
      const r = spawnSync(process.execPath, ["--expose-gc", "--test", "--test-reporter=tap", "--test-name-pattern=BY9: 64 remounts", fileURLToPath(import.meta.url)],
        { encoding: "utf8", timeout: 25000, env: { ...process.env, NODE_TEST_CONTEXT: undefined, LW_MB_GC_RERUN: "1" } });
      assert.equal(r.status, 0, r.stdout + r.stderr);
      assert.match(r.stdout, /^ok \d+ - B3b-2 BY9: 64 remounts(?!.*# (SKIP|TODO))/m);
      return;
    }
    assert.deepEqual({ tracked: o.tracked, listeners: o.listeners, maps: o.maps }, { tracked: 0, listeners: 0, maps: 0 }, "BY9 remounts " + leg);
    const q = await byBY9f(NS, leg, true);
    assert.ok(q.tracked >= 1, "BY9 remounts " + leg + ": the pinned SAB is seen by the tracker");
  }
});

// ---- BY10 (pin): "shared" REJECTED (5), then a bye: stays 5 ----
function byBY10(M) {
  const S = byRig(M), p = S.P("shared"), c = S.C("shared", 8);
  S.all(); const r = S.push(p, 2); c.dispose(); S.all();
  return r + " " + S.push(p, 2);
}
test("B3b-2 BY10 (pin): a shared lane at REJECTED (5) stays 5 after a bye", TB, () => { assert.equal(byLeg(NS, byBY10), "55 55"); });
test("B3b-2 BY10 control: gate4 (the guard is `gate === 4`, not `gate > 0`) -> the bye retires a REJECTED lane: 55 44", T, async () => {
  const M = await byCtl("gate4");
  assert.equal(byLeg(M, byBY10), "55 44");
});

// ---- BY11: a rec post() that throws without sending, then the consumer leaves: T, then 4 (RETIRED), accepted 0 ----
function byBY11(M, mode, cc, hold, c2) {
  const S = byRig(M), p = S.P(mode); let c;
  if (hold) { S.b.q.length = 0; c = S.C(mode, cc); S.toA(); S.b.q.length = 0; } else { c = S.C(mode, cc); S.all(); }
  let n = 0; S.aThrow = (k) => k === "lw:mb:rec" && ++n === 1;
  const r = S.push(p, 1); c.dispose(); S.all();
  const r1 = S.push(p, 2); let r2 = "";
  if (c2) { const d = S.C(mode, cc); r2 = S.rounds(p, d, 8); }
  return r + " " + r1 + " " + r2 + " acc " + p.acc.length;
}
const BY11_CELLS = [["transfer", 4, 0], ["auto", 8, 0], ["auto", 4, 1]];
test("B3b-2 BY11: a rec post() throws without sending, then the consumer leaves: T, then 44, accepted 0 (and 4 x 8 under a new consumer)", T, () => {
  for (const [mode, cc, hold] of BY11_CELLS) {
    assert.equal(byLeg(NS, (M) => byBY11(M, mode, cc, hold, false)), "T 44  acc 0", `BY11 ${mode} cc=${cc} hold=${hold}`);
    assert.equal(byLeg(NS, (M) => byBY11(M, mode, cc, hold, true)), "T 44 44444444 acc 0", `BY11 C2 ${mode} cc=${cc} hold=${hold}`);
  }
});
test("B3b-2 BY11 control: latchUndo (the latch cleared on a throw) -> the bye only closes the window: T 11, then 0 x 8 under a new consumer", T, async () => {
  const M = await byCtl("latchUndo");
  for (const [mode, cc, hold] of BY11_CELLS) {
    assert.equal(byLeg(M, (X) => byBY11(X, mode, cc, hold, false)), "T 11  acc 0", `BY11 latchUndo ${mode}`);
    assert.equal(byLeg(M, (X) => byBY11(X, mode, cc, hold, true)), "T 11 00000000 acc 8", `BY11 latchUndo C2 ${mode}`);
  }
});

// ---- BY12 (pin, by trace): dispose() inside serve()'s attaching-ack post(), run before the send. Nothing sent before: 0000, then 4 (4 accepted).
// Records sent before: 4 at once. C posts hello, bye, ack. ----
function byBY12(M, mode, g, k) {
  const S = byRig(M), p = S.gens(g, mode);
  S.toB(); const c = S.C(mode); S.toA();
  const r0 = k ? S.push(p, k) : "-"; let n = 0;
  S.pre = (x) => { if (x === "lw:mb:ack" && ++n === 1) c.dispose(); };
  S.all(); S.pre = null;
  const order = S.msgs.filter((x) => x[0] === "C").map((x) => x[1].slice(6)).join();
  return r0 + " " + S.push(p, 12) + " acc " + p.acc.length + " " + (k ? order : order.replace("bye,", ""));   // k = 0 is a pin: the bye's position is not compared
}
test("B3b-2 BY12: dispose() inside the attaching ack's post(): two records sent before: 4 at once (base: 6 accepted)", T, () => {
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(NS, (M) => byBY12(M, mode, 1, 2)), "00 444444444444 acc 2 hello,bye,ack", "BY12 sent before " + mode);
});
test("B3b-2 BY12 (pin): dispose() inside the attaching ack's post(): nothing sent before: 0000, then 4 (4 accepted)", TB, () => {
  for (const mode of ["auto", "shared"]) for (const g of [1, 2]) for (const k of [0]) {
    const want = "- 000044444444 acc 4 hello,ack";
    assert.equal(byLeg(NS, (M) => byBY12(M, mode, g, k)), want, `BY12 ${mode} gen ${g} k=${k}`);
  }
});
test("B3b-2 BY12 control: noState (dispose() without its STATE store) -> the SAB producer is not told: 000011111111", T, async () => {
  const M = await byCtl("noState");
  for (const mode of ["auto", "shared"]) assert.equal(byLeg(M, (X) => byBY12(X, mode, 1, 0)), "- 000011111111 acc 4 hello,ack", "BY12 noState " + mode);
});

// ---- BY13 (pin, by trace): a real WorkerHandle: dispose(), terminate(), spawn() in one block by a consumer that took nothing, a new one a task later ----
const byNap = () => new Promise((r) => setTimeout(r, 0));
async function byBY13(M, mode, cc, when) {
  const h = M.defineWorker((ctx) => { let p = null, v = 0; ctx.on("make", (m) => { p = ctx.mailbox({ capacity: 4, words: 1 }, { role: "producer", mode: m }); }); ctx.on("go", () => { ctx.post("code", p.push([++v], 0)); }); }).spawn();
  let codes = ""; h.on("code", (c) => { codes += c; });
  const got = [], C = () => M.mailbox(h, { capacity: cc, words: 1 }, { role: "consumer", mode, onRecord: (x, i) => got.push(x[i]) });
  let c;
  if (when === "before the offer") { c = C(); h.post("make", mode); } else { h.post("make", mode); await byNap(); c = C(); await byNap(); if (when === "after 1 record") { h.post("go"); await byNap(); c.drain(); await byNap(); } }
  const n0 = got.length; codes = "";
  c.dispose(); h.terminate(); h.spawn(); h.post("make", mode); await byNap(); h.post("go"); await byNap();
  const early = codes; codes = ""; c = C(); await byNap();
  for (let i = 0; i < 12; i++) { h.post("go"); await byNap(); c.drain(); await byNap(); }
  const o = { early, then: codes, delivered: got.length - n0 };
  c.dispose(); h.terminate(); return o;
}
const BY13_CELLS = [["auto", 4], ["auto", 8], ["shared", 4], ["transfer", 4]].flatMap(([m, cc]) => ["before the offer", "after the answer", "after 1 record"].map((w) => [m, cc, w]));
test("B3b-2 BY13 (pin): dispose(), terminate(), spawn() in one block, a consumer a task later: 12 of 12 delivered, 0 x 12 (12 cells)", TB, async () => {
  for (const [mode, cc, when] of BY13_CELLS) assert.deepEqual(await byBY13(NS, mode, cc, when), { early: "1", then: BY_ZERO(12), delivered: 12 }, `BY13 ${mode} cc=${cc} ${when}`);
});
test("B3b-2 BY13 control: ad14 (the bye never closes the window) -> 4 x 12, 0 delivered, where the consumer took nothing (before the offer; refused SAB / transfer after the answer)", T, async () => {
  const M = await byCtl("ad14");
  for (const [mode, cc, when] of BY13_CELLS) {
    if (!(when === "before the offer" || (when === "after the answer" && (mode === "transfer" || cc === 8)))) continue;
    const o = await byBY13(M, mode, cc, when);
    assert.deepEqual({ then: o.then, delivered: o.delivered }, { then: "4".repeat(12), delivered: 0 }, `BY13 ad14 ${mode} cc=${cc} ${when}`);
  }
});

// ---- BY14 (Q2): the consumer's hello post() sends, then throws: nobody there, then a consumer ----
function byBY14(M, mode, micro) {
  const S = byRig(M), p = S.P(mode);
  S.toB(); let n = 0; S.bAfter = (k) => k === "lw:mb:hello" && ++n === 1;
  try { S.C(mode); } catch (e) { /* the constructor throws */ }
  S.bAfter = () => false;
  if (micro) byFlush();
  S.toA(); const r0 = S.push(p, 4); S.all();
  const c = S.C(mode);
  return r0 + " " + S.rounds(p, c, 10);
}
test("B3b-2 BY14: the hello's post() sends, then throws: producer 0000 with nobody there, then 4 x 10 (auto, transfer, shared)", T, () => {
  for (const mode of ["auto", "transfer", "shared"]) assert.equal(byLeg(NS, (M) => byBY14(M, mode, false)), "0000 " + "4".repeat(10), "BY14 " + mode);
});
test("B3b-2 BY14: with the microtask run first (the bye leaves before the producer's turn): 1111, then 0 x 10", T, () => {
  for (const mode of ["auto", "transfer"]) assert.equal(byLeg(NS, (M) => byBY14(M, mode, true)), "1111 " + BY_ZERO(10), "BY14 micro " + mode);
});
test("B3b-2 BY14 control: noCatchLater (the catch without `later`) -> the old run: transfer 1 x 10, auto 0000111111", T, async () => {
  const M = await byCtl("noCatchLater");
  assert.equal(byLeg(M, (X) => byBY14(X, "transfer", false)).split(" ")[1], "1".repeat(10));
  assert.equal(byLeg(M, (X) => byBY14(X, "auto", false)).split(" ")[1], "0000111111");
});

// ---- BY15 (AD19 Q1, S13): the consumer takes k records INSIDE its hello post(), which then throws; a new consumer in the same block ----
function byBY15(M, g, mode, cc, k) {
  const S = byRig(M), p = S.gens(g, mode), c0 = S.C(mode, cc);
  S.all(); const r0 = S.push(p, k); c0.dispose(); let n = 0;
  S.hook = (x) => { if (x === "lw:mb:hello" && ++n === 1) while (S.b.q.length) { const [kk, d] = S.b.q.shift(); for (const f of [...(S.b.M.get(kk) || [])]) f(d); } };
  S.bAfter = (x) => x === "lw:mb:hello" && n === 1;
  let t = "no throw"; try { S.C(mode, cc); } catch (e) { t = "ctor threw"; }
  S.hook = null; S.bAfter = () => false;
  const c = S.C(mode, cc), r = S.rounds(p, c, 10);
  return { t, r0, r, byes: S.byes().length };
}
test("B3b-2 BY15: k = 1, 2, 4 records taken inside the hello post(), which then throws; a new consumer in the block: 4 x 10, one bye", T, () => {
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) for (const k of [1, 2, 4]) {
    assert.deepEqual(byLeg(NS, (M) => byBY15(M, g, mode, cc, k)), { t: "ctor threw", r0: BY_ZERO(k), r: "4".repeat(10), byes: 1 }, `BY15 gen ${g} ${mode} cc=${cc} k=${k}`);
  }
});
test("B3b-2 BY15 control: catchLaterOnly (the catch with `later` only) -> k = 1, 2: 0 x 10 (lost with no signal); k = 4: FULL for good, 1 x 10", T, async () => {
  const M = await byCtl("catchLaterOnly");
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) for (const k of [1, 2, 4]) {
    assert.equal(byLeg(M, (X) => byBY15(X, g, mode, cc, k)).r, (k === 4 ? "1" : "0").repeat(10), `BY15 catchLaterOnly gen ${g} ${mode} cc=${cc} k=${k}`);
  }
});

// ---- BY16 (pin, AD19 Q2, S14, transfer): killed by a malformed rec delivered inside its own hello post(), before the send: the bye leaves
// ahead of the hello, the late message reopens the window: CAP records lost, then FULL. Accepted limit: it needs foreign code inside post(). ----
function byBY16(M) {
  const S = byRig(M), p = S.P("transfer"); S.b.q.push(["lw:mb:rec", { id: 0, gen: 1, v: null }]); let n = 0;
  S.pre = (x) => { if (x === "lw:mb:hello" && ++n === 1) while (S.b.q.length) { const [kk, d] = S.b.q.shift(); for (const f of [...(S.b.M.get(kk) || [])]) f(d); } };
  const c = S.C("transfer"); S.pre = null;
  const order = S.msgs.filter((x) => x[0] === "C").map((x) => x[1].slice(6)).join();
  S.all(); const r = S.push(p, 6); S.all(); c.dispose(); S.all();
  const c2 = S.C("transfer");
  return order + " " + r + " " + S.rounds(p, c2, 8);
}
test("B3b-2 BY16 (pin): killed inside its own hello post() before the send (transfer): push 000011, then 1 x 8 under a new consumer", TB, () => {
  assert.equal(byLeg(NS, byBY16).split(" ").slice(1).join(" "), "000011 " + "1".repeat(8));
});
test("B3b-2 BY16: the same: the bye leaves ahead of the hello (C posts nak, bye, hello)", T, () => {
  assert.equal(byLeg(NS, byBY16).split(" ")[0], "nak,bye,hello");
});

// ---- BY17 (AD20): the next consumer made by the transport inside the post() of the DELAYED bye. Before the send its hello leaves first and the bye
// closes the window that hello opened: FULL for good, 0 lost. An accepted limit. After the send, or a task later, it is served. ----
function byBY17(M, g, mode, cc, where) {
  const S = byRig(M), p = S.gens(g, mode), c1 = S.C(mode, cc); let c2 = null;
  S.all(); S.msgs.length = 0;
  const h = (k) => { if (k === "lw:mb:bye" && c2 === null) c2 = S.C(mode, cc); };
  if (where === "before the send") S.pre = h; else if (where === "after the send") S.hook = h;
  c1.dispose(); byFlush(); S.pre = null; S.hook = null;
  const made = c2 !== null; S.all(); if (!made) c2 = S.C(mode, cc);
  const r = S.rounds(p, c2, 10);
  return (made ? "inside " : "later ") + S.msgs.filter((x) => x[0] === "C").slice(0, 3).map((x) => x[1].slice(6)).join() + " " + r + " lost " + S.lost(p);
}
test("B3b-2 BY17 (limit, AD20): the next consumer made inside the delayed bye's post(), before the send: hello, bye; 1 x 10, lost 0 (base: 0 x 10)", T, () => {
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) {
    assert.equal(byLeg(NS, (M) => byBY17(M, g, mode, cc, "before the send")), "inside hello,bye " + "1".repeat(10) + " lost 0", `BY17 gen ${g} ${mode} cc=${cc}`);
  }
});
test("B3b-2 BY17: its two neighbours, made inside that post() after the send, or a task later: bye, hello, ack; 0 x 10, lost 0", T, () => {
  for (const g of [1, 2]) for (const [mode, cc] of BY1_CELLS) for (const [where, made] of [["after the send", "inside"], ["a task later", "later"]]) {
    assert.equal(byLeg(NS, (M) => byBY17(M, g, mode, cc, where)), made + " bye,hello,ack " + BY_ZERO(10) + " lost 0", `BY17 gen ${g} ${mode} cc=${cc} ${where}`);
  }
});

// ---- BY18 (review R1a): five clauses no other test of this section runs, one control each ----
const byGens = (S) => S.byes().map((x) => x[2].id + ":" + x[2].gen).join();   // every bye as id:gen
const BY_OFF = "BY OFF";
// every off() taken on X from now on removes its listener, then throws while o.on is true
function byOffs(X) {
  const o = { on: false }, on = X.on;
  X.on = function (k, f) { const off = on.call(this, k, f); return () => { off(); if (o.on) throw new Error(BY_OFF); }; };
  return o;
}
const byCatch = (fn) => { try { fn(); return "silent"; } catch (e) { return e.message; } };
// a. the SAB is attached and 2 records sent before the ack are still on their way when the lane is sealed: drain() meets the gap and kills it
function byBY18a(M) {
  const S = byRig(M), p = S.P("auto"), c = S.C("auto");
  S.toA(); let r = S.push(p, 2); S.oneB(); S.toA(); r += S.push(p, 2); S.msgs.length = 0;
  const at = c.attached; S.b.__lwMb.consumer.get(0)(); c.drain(); byFlush();
  return r + " " + at + ">" + c.attached + " byes [" + byGens(S) + "]";
}
test("B3b-2 BY18 a (pin): kill() on a sealed lane with a gap posts no bye; the killSealed control is the gate", TB, () => { assert.equal(byLeg(NS, byBY18a), "0000 true>false byes []"); });
test("B3b-2 BY18 a control: killSealed (kill() without `!sealed`) -> one bye", T, async () => {
  const M = await byCtl("killSealed");
  assert.equal(byLeg(M, byBY18a), "0000 true>false byes [0:1]");
});
// b. a malformed rec kills a consumer that never learned a generation
function byBY18b(M) {
  const S = byRig(M); S.C("transfer"); S.inj(S.b, "lw:mb:rec", { id: 0, gen: 2, v: null }); byFlush();
  return byGens(S);
}
test("B3b-2 BY18 b: kill() with no generation known: the bye says gen 0", T, () => { assert.equal(byLeg(NS, byBY18b), "0:0"); });
test("B3b-2 BY18 b control: killCg1 (gen `cg || 1` in kill()) -> gen 1", T, async () => {
  const M = await byCtl("killCg1");
  assert.equal(byLeg(M, byBY18b), "0:1");
});
// c. the consumer attaches inside its hello post() and takes no record, the post() then throws; a new consumer in the same block
function byBY18c(M) {
  const S = byRig(M), p = S.P("auto"); let n = 0;
  S.hook = (x) => { if (x === "lw:mb:hello" && ++n === 1) while (S.b.q.length) { const [k, d] = S.b.q.shift(); S.inj(S.b, k, d); } };
  S.bAfter = (x) => x === "lw:mb:hello" && n === 1;
  const t = byCatch(() => S.C("auto")); S.hook = null; S.bAfter = () => false;
  const c = S.C("auto");
  return t + " " + S.rounds(p, c, 10) + " byes [" + byGens(S) + "]";
}
test("B3b-2 BY18 c: attached inside its hello post(), which then throws; a new consumer in the block: 4 x 10, one bye", T, () => {
  assert.equal(byLeg(NS, byBY18c), BY_T + " 4444444444 byes [0:1]");
});
test("B3b-2 BY18 c control: catchTookRec (the catch does not look at the attached SAB) -> 0000444444, no bye", T, async () => {
  const M = await byCtl("catchTookRec");
  assert.equal(byLeg(M, byBY18c), BY_T + " 0000444444 byes []");
});
// d. a served lane whose off() throws in dispose(): the bye goes first
function byBY18d(M) {
  const S = byRig(M), o = byOffs(S.b), p = S.P("transfer"), c = S.C("transfer");
  S.rounds(p, c, 1); S.all(); o.on = true;
  const t = byCatch(() => c.dispose()); o.on = false; S.all();
  return t + " byes [" + byGens(S) + "] " + S.push(p, 6);
}
test("B3b-2 BY18 d: dispose() of a served lane whose off() throws: the throw gets out, one bye, then 444444", T, () => {
  assert.equal(byLeg(NS, byBY18d), BY_OFF + " byes [0:1] 444444");
});
test("B3b-2 BY18 d control: offsFirst (dispose() detaches before the bye) -> no bye, 000011", T, async () => {
  const M = await byCtl("offsFirst");
  assert.equal(byLeg(M, byBY18d), BY_OFF + " byes [] 000011");
});
// e. the producer's own off() throws while a bye retires it, inside the transport's delivery
function byBY18e(M) {
  const S = byRig(M), o = byOffs(S.a), p = S.P("transfer"), c = S.C("transfer");
  S.rounds(p, c, 1); S.all(); o.on = true; c.dispose();
  const t = byCatch(() => S.all());
  return t + " " + S.push(p);
}
test("B3b-2 BY18 e: the producer's off() throws on a bye: nothing reaches the transport, push 4", T, () => { assert.equal(byLeg(NS, byBY18e), "silent 4"); });
test("B3b-2 BY18 e control: byeRethrow (the bye listener calls retire(true)) -> the throw reaches the transport", T, async () => {
  const M = await byCtl("byeRethrow");
  assert.equal(byLeg(M, byBY18e), BY_OFF + " 4");
});

// ---- E7 pin (LEDGER E7), "transfer", CAP 4: the transport drops one fallback record with nothing behind it, the producer ends, a new one follows:
// it is served and nothing reports the loss. A PINNED LIMIT of the transport contract (a FIFO transport does not drop), not a gate of the fix. ----
test("B3b-2 E7 pin (transfer, CAP 4): a dropped fallback record with nothing behind it, the producer ends, a new one follows: served, the loss is never reported", TB, () => {
  byRun(() => {
    const S = byRig(NS), p = S.P("transfer"), c = S.C("transfer");
    S.all(); assert.equal(S.push(p, 3), "000");                                              // records 1, 2, 3
    S.b.q.splice(S.b.q.findLastIndex(([k]) => k === "lw:mb:rec"), 1);                        // the transport drops record 3
    S.toB(); S.toA(); c.drain(); S.all(); p.dispose();
    const p2 = S.P("transfer");
    assert.equal(S.rounds(p2, c, 6), "000000");                                              // records 4 .. 9
    assert.deepEqual(S.got, [1, 2, 4, 5, 6, 7, 8, 9]);
    assert.equal(S.lost(p), 1, "record 3 is lost");
    assert.equal(S.msgs.filter((m) => m[1] === "lw:mb:nak" && m[2].why === 7).length, 0, "no why 7");
    assert.equal(S.byes().length, 0, "no bye");
  });
});

// =====================================================================================================================
// B5b (wave 5, lane L, batch H1): watch() / unwatch(), ASSERTIONS A1-A7 of .handoff/b5/plan.md, part "B5b plan".
// Every expected value below is the plan's (A1-A7, C1-C17), not a value copied from a run. Each gate is a function of
// the mailbox factory: its control runs the SAME gate on a mutant spliced from this Worker.js text (B5B_MUT; an anchor
// that does not occur exactly once throws "source drifted", so a drifted engine fails closed, never passes).
// "Waiters" = Atomics.notify(hdr, TAIL, Infinity), read once at the END of a leg, because it wakes them (plan, ASSERTIONS).
// Gates go through public members (watching, watch(), unwatch(), drain(), attached) and SAB words only, never __dbg().
// Legs that expect an unhandled rejection run in a child process (b5bChild): node:test fails the running test on one.
// =====================================================================================================================

// --- B5b helpers (shared with H2: keep self-contained) ----------------------------------------------------------------
const B5B_T = { timeout: 120000 };
// At least ms, then 20 turns of the event loop. b5bWire("auto") delivers each message through a setImmediate of its own: after
// a stall of the host the timer is due before those turns have run, and the test would push to a lane that is not attached yet (ci
// 49467888107, A8: drain 0). Its text goes into the child tests: keep it self-contained.
const b5bSleep = async (ms) => { await new Promise((r) => setTimeout(r, ms)); for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); };
const b5bTick = () => new Promise((r) => setImmediate(r));
// Work that is counted is awaited by its count, not by a clock: until done(), at most ms.
const b5bUntil = async (done, ms) => { const t0 = Date.now(); while (!done() && Date.now() - t0 < ms) await b5bTick(); };
const b5bHdr = (s) => new Int32Array(s, 0, 96);
// Two transport ends in one thread (port3e/rb/wire.mjs). kind "sync": delivered inside post(); "auto": queued, one
// setImmediate per message (FIFO, like postMessage); "manual": queued until pump(). w.hook(end, type, data) returning
// 1 throws before sending, 2 after sending. w.sabs collects every SAB offered; w.swallow makes a sync dispatch swallow
// listener errors.
function b5bWire(kind) {
  const end = () => { const M = new Map(); return { on(t, f) { let s = M.get(t); if (!s) M.set(t, s = new Set()); s.add(f); return () => s.delete(f); }, emit(t, d) { for (const f of [...(M.get(t) || [])]) f(d); } }; };
  const a = end(), b = end(), w = { a, b, sabs: [], posts: [], hook: null, swallow: false }; a.q = []; b.q = [];
  const go = (me, peer, n) => {
    me.post = (t, d) => {
      w.posts.push([n, t, { ...d }]); if (d && d.sab && !w.sabs.includes(d.sab)) w.sabs.push(d.sab);
      const send = () => {
        if (kind === "sync") { if (w.swallow) { try { peer.emit(t, d); } catch (e) { /* swallowed by the transport */ } } else peer.emit(t, d); }
        else { peer.q.push([t, { ...d }]); if (kind === "auto") setImmediate(() => { const m = peer.q.shift(); if (m) peer.emit(m[0], m[1]); }); }
      };
      const h = w.hook ? w.hook(n, t, d) : 0; if (h === 1) throw new Error("post before"); send(); if (h === 2) throw new Error("post after");
    };
    me.pump = (k = Infinity) => { let i = 0; while (me.q.length && i < k) { const m = me.q.shift(); me.emit(m[0], m[1]); i++; } return i; };
  };
  go(a, b, "P"); go(b, a, "C"); w.pump = () => { while (a.q.length || b.q.length) { a.pump(); b.pump(); } };
  return w;
}
const b5bWaiters = (w) => w.sabs.reduce((n, s) => n + Atomics.notify(b5bHdr(s), TAIL, Infinity), 0);
const b5bArmed = (w, i = 0) => Atomics.load(b5bHdr(w.sabs[i]), ARMED);
// handle.terminate()'s retireLanes() on the consumer side: seals every consumer lane of the transport.
const b5bSeal = (w) => w.b.__lwMb.consumer.forEach((f) => f && f());
// Producer on w.a, consumer on w.b, i32 W 1 (record value = its sequence number, from 1). o: L, cmode, wake, on(r, x), noP.
function b5bRig(mb, kind, mode, o = {}) {
  const w = b5bWire(kind), L = o.L || { capacity: 8, words: 1 }, r = { w, n: 0, got: [], ps: [] };
  r.c = mb(w.b, L, { role: "consumer", mode: o.cmode || mode, ...(o.wake ? { wake: o.wake } : {}), onRecord: (x, f) => { r.got.push(x[f]); if (o.on) o.on(r, x[f]); } });
  r.mk = (m) => { r.p = mb(w.a, L, { role: "producer", mode: m || mode }); r.ps.push(r.p); return r.p; };
  if (!o.noP) r.mk();
  r.put = (p = r.p) => { const z = p.push([r.n + 1], 0); if (z === 0) r.n++; return z; };
  r.end = () => { try { r.c.dispose(); } catch (e) { /* end of leg */ } for (const p of r.ps) { try { p.dispose(); } catch (e) { /* end of leg */ } } };
  return r;
}
// Counts Atomics.waitAsync calls while installed. The engine reads the live property at every arm (C14).
function b5bCountWaits() {
  const RW = Atomics.waitAsync, k = { n: 0 };
  Atomics.waitAsync = function (...a) { k.n++; return RW.apply(Atomics, a); };
  k.off = () => { Atomics.waitAsync = RW; };
  return k;
}
// Poll until more than 1000 calls are counted since n0, or 2 s passed: the gate is the count, not a clock window.
async function b5bPoll(k, n0) { const t0 = Date.now(); while (k.n - n0 <= 1000 && Date.now() - t0 < 2000) await b5bSleep(1); }
// The at-once wake (port3e/rb/wake.mjs, wake3d/wake.mjs): a notify by this thread resolves its own waiter's promise
// inside notify(), as Firefox's design comment says; another thread's wake stays a task. atOnce false = Node's own wake.
function b5bWake(atOnce) {
  const RW = Atomics.waitAsync, RN = Atomics.notify, loc = [];
  Atomics.waitAsync = function (a, i, v, ...t) {
    const r = RW.call(Atomics, a, i, v, ...t); if (!r.async || !atOnce) return r;
    let go; const value = new Promise((x) => { go = x; }), e = { b: a.buffer, go }; loc.push(e);
    r.value.then((x) => { const k = loc.indexOf(e); if (k >= 0) { loc.splice(k, 1); go(x); } });
    return { async: true, value };
  };
  Atomics.notify = function (a, i, c) {
    const all = RN.call(Atomics, a, i, c); let k = all;
    for (let q = 0; atOnce && q < loc.length && k > 0;) if (loc[q].b === a.buffer) { k--; loc.splice(q, 1)[0].go("ok"); } else q++;
    return all;
  };
  return () => { Atomics.waitAsync = RW; Atomics.notify = RN; };
}
// A MessageChannel whose tasks are fired by hand (wake3d/order.mjs's Stub): C5's deferred task never runs by itself.
function b5bStubChannel() {
  const RMC = globalThis.MessageChannel, s = { tasks: [], made: 0, peak: 0 };
  globalThis.MessageChannel = class { constructor() { const p = this.port1 = { onmessage: null, close() {} }; this.port2 = { postMessage() { s.made++; s.tasks.push(p); s.peak = Math.max(s.peak, s.tasks.length); } }; } };
  s.fire = async () => { const p = s.tasks.shift(); if (p) p.onmessage(); await b5bTick(); };
  s.off = () => { globalThis.MessageChannel = RMC; };
  return s;
}
// Mutant splices on this Worker.js, one entry per variant of .handoff/b5/b5b/delta/genb.mjs (stopOnState and armLate:
// port3e/rb/setup.py). Each [anchor, replacement] must match once; the text then equals genb's variant, whitespace apart.
const B5B_MUT = {
  dropNoNotify: [["Atomics.store(i32, 65, 1); Atomics.notify(i32, 32, 1);", "Atomics.store(i32, 65, 1);"]],
  armRetired: [["if (pv === null || i32 !== hv || st !== 0) return;", "if (pv === null || i32 !== hv) return;"]],
  stopOnState: [["    if (pv === null || i32 !== hv || st !== 0) return;", "    if (st !== 0 && pv !== null && i32 === hv) { watching = false; return; }\n    if (pv === null || i32 !== hv) return;"]],
  docOrder: [["if (Atomics.load(hv, 32) !== h) return rewait(hv);", "if (Atomics.load(hv, 32) !== h) return rewait(hv);\n      if (Atomics.load(hv, 65) !== 0) { Atomics.store(hv, 72, 0); return; }"],
    ["wait(hv, q);\n      if (Atomics.load(hv, 65) !== 0) settle();", "wait(hv, q);"]],
  armLate: [["Atomics.store(hv, 72, 1);\n      if (Atomics.load(hv, 32) !== h)", "if (Atomics.load(hv, 32) !== h)"],
    ["wait(hv, q);\n      if (Atomics.load(hv, 65) !== 0) settle();", "wait(hv, q); Atomics.store(hv, 72, 1);\n      if (Atomics.load(hv, 65) !== 0) settle();"]],
  oneRecPerWake: [["if (pv === null) break;", "if (pv === null || watching) break;"]],
  noFbnCheck: [["    if (sw === 0 && ((fbHead - Atomics.load(hv, 33)) | 0) < 0) return;\n", ""]],
  noCount: [["    if (pend !== 0) return;\n", ""]],
  unwatchNoSettle: [["unwatch: function () { watching = false; settle(); }", "unwatch: function () { watching = false; }"]],
  noUnwatchCheck: [["if (watching) { if (own) defer(); else pass(); }", "pass();"], ["spent = false;\n    if (!watching) return;", "spent = false;"]],
  noAsleepCheck: [["    if (wv !== null) return;\n", ""]],
  syncRec: [["if (cg === 0) cg = m.gen | 0;\n      poke();", "if (cg === 0) cg = m.gen | 0;\n      if (watching) pass();"]],
  noRecPoke: [["if (cg === 0) cg = m.gen | 0;\n      poke();", "if (cg === 0) cg = m.gen | 0;"]],
  syncLoop: [["    arm(hv, Atomics.load(hv, 0));", "    while (Atomics.load(hv, 32) !== Atomics.load(hv, 0)) { run(); if (!watching || pv === null || i32 !== hv) return; }\n    arm(hv, Atomics.load(hv, 0));"]],
  neverSet: [["own = true; P0.then(notOwn);", "P0.then(notOwn);"]],
  neverClear: [["own = true; P0.then(notOwn);", "own = true;"]],
  clearFirst: [["Atomics.notify(hv, 32, 1);\n    own = true; P0.then(notOwn);", "own = true; P0.then(notOwn);\n    Atomics.notify(hv, 32, 1);"]],
  dropped: [["function turn() { hop = false; poke(); }", "function turn() { hop = false; }"]],
  noCancel: [["function turn() { hop = false; poke(); }", "function turn() { hop = false; P0.then(pass); }"]],
  noHop: [["    if (hop) return;\n", ""]],
  // 4ff6aa47's handler: a close() that throws skips turn(), so hop stays true.
  deferBareTurn: [["function () { try { ch.port1.close(); } catch (e) { /* the turn must run */ } turn(); };", "function () { ch.port1.close(); turn(); };"]],
  deferNoClose: [["} catch (e) { try { ch.port1.close(); } catch (e2) { /* no channel, or close() threw */ } }", "} catch (e) {}"]],
  dropReturn: [["try { setTimeout(turn, 0); return; } catch (e) {}", "try { setTimeout(turn, 0); } catch (e) {}"]],
  deferBareClose: [["} catch (e) { try { ch.port1.close(); } catch (e2) { /* no channel, or close() threw */ } }", "} catch (e) { ch.port1.close(); }"]],
  pokeInPass: [["watching = true; if (!inPass) { spent = false; poke(); }", "watching = true; if (!inPass) { spent = false; } poke();"]],
  inDrain: [["watching = true; if (!inPass) { spent = false; poke(); }", "watching = true; if (!inPass) { spent = false; } if (!draining) poke();"]],
  spentInPass: [["watching = true; if (!inPass) { spent = false; poke(); }", "watching = true; spent = false; if (!inPass) poke();"]],
  noRetry: [["if (!spent) { spent = true; poke(); }", "if (!spent) { spent = true; }"]],
  adoptNoSettle: [["Atomics.store(i32, 65, 1);\n    settle();\n", "Atomics.store(i32, 65, 1);\n"]],
  adoptNoPoke: [["acked = 0; sw = 0;\n    poke();", "acked = 0; sw = 0;"]],
  offerNoPoke: [["poke();\n      if (g === (cg || 1)) serve(); else adopt();", "if (g === (cg || 1)) serve(); else adopt();"]],
  sealNoSettle: [["if (disposed || sealed) return;\n    settle();\n    poke();", "if (disposed || sealed) return;\n    poke();"]],
  sealNoPoke: [["if (disposed || sealed) return;\n    settle();\n    poke();", "if (disposed || sealed) return;\n    settle();"]],
  noSecondDrain: [[" if (sealed && !was && watching) run();", ""]],
};
const b5bText = (name) => { const e = B5B_MUT[name]; if (!e) throw new Error("B5b: no mutant " + name); return e.reduce((t, x) => splice(t, x[0], x[1]), SRC); };
const b5bMods = new Map();
const b5bMb = async (name) => { if (!b5bMods.has(name)) b5bMods.set(name, (await importText(b5bText(name))).mailbox); return b5bMods.get(name); };
// Run `body` (the text of an async function body that sees mb, b5bWire, b5bSleep, b5bTick and returns an object) in a
// child node against `text` (a Worker.js text); the child counts unhandled rejections into out.rej.
let b5bSeq = 0;
function b5bChild(text, body) {
  const f = join(tmpdir(), "lw-b5b-" + process.pid + "-" + (b5bSeq++) + ".mjs");
  writeFileSync(f, text);
  const prog = [
    "const { mailbox: mb } = await import(" + JSON.stringify(pathToFileURL(f).href) + ");",
    "let rej = 0; process.on('unhandledRejection', () => { rej++; });",
    "const b5bWire = " + b5bWire.toString() + ";",
    "const b5bSleep = " + b5bSleep.toString() + ";",
    "const b5bTick = " + b5bTick.toString() + ";",
    "const out = await (async () => {\n" + body + "\n})();",
    "out.rej = rej; console.log(JSON.stringify(out)); process.exit(0);",
  ].join("\n");
  try {
    const r = spawnSync(process.execPath, ["--input-type=module", "-e", prog], { encoding: "utf8", timeout: 60000 });
    if (r.status !== 0) throw new Error("B5b child exit " + r.status + ": " + r.stderr);
    return JSON.parse(r.stdout.trim().split("\n").pop());
  } finally { unlinkSync(f); }
}
const b5bShow = (s) => JSON.stringify(s);

test("B5b G0: every B5b mutant splice matches once on Worker.js (a drifted anchor fails closed)", B5B_T, async () => {
  const bad = [];
  for (const k of Object.keys(B5B_MUT)) { try { b5bText(k); } catch (e) { bad.push(k + ": " + e.message); } }
  assert.deepEqual(bad, []);
  assert.throws(() => b5bText("noSuchMutant"), /no mutant/);
});

// --- A1 Teardown notify: shared lane, consumer asleep, P1.dispose(), no P2 --------------------------------------------
// Plan A1: waiters 0, ARMED 0, watching true; 0 waitAsync calls in the 50 ms after the dispose(). dropNoNotify: 1 and 1.
// armRetired (C3 step 4, third line): about 38,000 calls in those 50 ms (host-dependent; gated as > 1000).
// poll (control legs): wait until more than 1000 calls are counted, deadline 2 s, instead of a 50 ms window.
async function b5bA1(mb, poll = false) {
  const r = b5bRig(mb, "auto", "shared"), k = b5bCountWaits();
  try {
    r.c.watch(); await b5bSleep(10);
    const armedBefore = b5bArmed(r.w);
    r.p.dispose(); const n0 = k.n;
    if (poll) await b5bPoll(k, n0); else await b5bSleep(50);
    const s = { armedBefore, calls: k.n - n0, ARMED: b5bArmed(r.w), watching: r.c.watching };
    s.waiters = b5bWaiters(r.w);
    return s;
  } finally { k.off(); r.end(); }
}
test("B5b A1: P1.dispose() under a sleeping consumer wakes it: waiters 0, ARMED 0, watching true, 0 waitAsync calls in 50 ms", B5B_T, async () => {
  assert.deepEqual(await b5bA1(mailbox), { armedBefore: 1, calls: 0, ARMED: 0, watching: true, waiters: 0 });
});
test("B5b A1 control: dropNoNotify (drop() stores STATE 1 without the notify) -> ARMED 1, 1 waiter", B5B_T, async () => {
  const s = await b5bA1(await b5bMb("dropNoNotify"));
  assert.equal(s.ARMED, 1, b5bShow(s)); assert.equal(s.waiters, 1, b5bShow(s));
});
test("B5b A1 control: armRetired (arms on a SAB with STATE 1) -> an endless arm loop, > 1000 waitAsync calls (polled, 2 s deadline)", B5B_T, async () => {
  const s = await b5bA1(await b5bMb("armRetired"), true);
  assert.ok(s.calls > 1000, b5bShow(s));
});

// --- A2 Arming window ---------------------------------------------------------------------------------------------
// Leg "end": a wrapper on waitAsync ends P1 just before the real call: waiters 0, ARMED 0; docOrder 1 and 1.
// Leg "load": push + P1's end right after arm()'s TAIL load (Atomics.load index TAIL after the store of ARMED 1):
// delivered 1; docOrder 0. Leg "late": push right AFTER the real waitAsync call returns: delivered 1; armLate 0.
async function b5bA2(mb) {
  const out = {};
  {
    const r = b5bRig(mb, "auto", "shared"), RW = Atomics.waitAsync; let n = 0;
    try {
      await b5bSleep(5);
      Atomics.waitAsync = function (...a) { if (++n === 1) r.p.dispose(); return RW.apply(Atomics, a); };
      r.c.watch(); await b5bSleep(15); Atomics.waitAsync = RW;
      out.end = { calls: n, ARMED: b5bArmed(r.w) }; out.end.waiters = b5bWaiters(r.w);
    } finally { Atomics.waitAsync = RW; r.end(); }
  }
  {
    const r = b5bRig(mb, "auto", "shared"), RL = Atomics.load, RS = Atomics.store; let on = false, done = false;
    try {
      await b5bSleep(5);
      Atomics.store = function (a, i, x) { if (i === ARMED && x === 1) on = true; return RS.call(Atomics, a, i, x); };
      Atomics.load = function (a, i) { const x = RL.call(Atomics, a, i); if (on && !done && i === TAIL) { done = true; r.put(); r.p.dispose(); } return x; };
      r.c.watch(); await b5bSleep(15);
    } finally { Atomics.load = RL; Atomics.store = RS; }
    out.load = { hook: done, accepted: r.n, delivered: r.got.length }; r.end();
  }
  {
    const r = b5bRig(mb, "auto", "shared"), RW = Atomics.waitAsync; let n = 0;
    try {
      await b5bSleep(5);
      Atomics.waitAsync = function (...a) { const q = RW.apply(Atomics, a); if (++n === 1) r.put(); return q; };
      r.c.watch(); await b5bSleep(15);
    } finally { Atomics.waitAsync = RW; }
    out.late = { accepted: r.n, delivered: r.got.length }; r.end();
  }
  return out;
}
test("B5b A2: the arming window: P1 ends before the real call -> 0 / 0; a push in the window is delivered (TAIL load, after the call)", B5B_T, async () => {
  assert.deepEqual(await b5bA2(mailbox), { end: { calls: 1, ARMED: 0, waiters: 0 }, load: { hook: true, accepted: 1, delivered: 1 }, late: { accepted: 1, delivered: 1 } });
});
test("B5b A2 control: docOrder (STATE read before the wait) -> stranded waiter (ARMED 1, 1 waiter) and the push after the TAIL load lost", B5B_T, async () => {
  const s = await b5bA2(await b5bMb("docOrder"));
  assert.deepEqual([s.end.ARMED, s.end.waiters, s.load.accepted, s.load.delivered], [1, 1, 1, 0], b5bShow(s));
});
test("B5b A2 control: armLate (ARMED 1 stored after the wait) -> the push right after the real call is not delivered", B5B_T, async () => {
  const s = await b5bA2(await b5bMb("armLate"));
  assert.deepEqual([s.late.accepted, s.late.delivered], [1, 0], b5bShow(s));
});

// --- A3 One wait per edge -----------------------------------------------------------------------------------------
// CAP 1024, 50 bursts of B (1, 10, 1000), each waited out: 1 arm from watch() + 1 per burst = 51 waitAsync calls.
// oneRecPerWake (one record per pass): 1 + 50 * 1000 = 50,001 in the 1000 leg.
async function b5bA3burst(mb, B) {
  const r = b5bRig(mb, "auto", "shared", { L: { capacity: 1024, words: 1 } }); let k = null;
  try {
    await b5bSleep(5); k = b5bCountWaits(); r.c.watch(); await b5bSleep(5);
    for (let i = 0; i < 50; i++) {
      for (let j = 0; j < B; j++) r.put();
      let g = 0; while (r.got.length < r.n && g++ < 200000) await b5bTick();
      await b5bTick(); await b5bTick();
    }
    return { calls: k.n, accepted: r.n, delivered: r.got.length };
  } finally { if (k) k.off(); r.end(); }
}
for (const B of [1, 10, 1000]) {
  test("B5b A3: 50 bursts of " + B + " -> 51 waitAsync calls, all delivered", B5B_T, async () => {
    assert.deepEqual(await b5bA3burst(mailbox, B), { calls: 51, accepted: 50 * B, delivered: 50 * B });
  });
}
test("B5b A3 control: oneRecPerWake -> 50,001 waitAsync calls in the 1000 leg", B5B_T, async () => {
  const s = await b5bA3burst(await b5bMb("oneRecPerWake"), 1000);
  assert.equal(s.calls, 50001, b5bShow(s));
});
// One fallback record still on its way, one SAB record behind it (FBN 1), then watch(): no arm (C3 step 4, fourth line)
// -> 0 waitAsync calls in 50 ms; the fallback record's arrival schedules the pass: 2 of 2. noFbnCheck: about 30,000.
async function b5bA3fbn(mb, poll = false) {
  const r = b5bRig(mb, "manual", "auto"); let k = null;
  try {
    r.w.b.pump(); r.w.a.pump(1);
    const z = [r.put()]; const held = r.w.b.q.splice(0);
    r.w.a.pump(); const att = r.p.attached; z.push(r.put());
    await b5bSleep(2); k = b5bCountWaits(); r.c.watch(); if (poll) await b5bPoll(k, 0); else await b5bSleep(50);
    const s = { pushes: z.join(), attached: att, held: held.map((m) => m[0]).join(), calls: k.n, before: r.got.length };
    k.off(); for (const m of held) r.w.b.emit(m[0], m[1]);
    await b5bSleep(10); s.after = r.got.length;
    return s;
  } finally { if (k) k.off(); r.end(); }
}
test("B5b A3: a fallback record on its way, a SAB record behind it, watch(): 0 waitAsync calls in 50 ms, then 2 of 2", B5B_T, async () => {
  const s = await b5bA3fbn(mailbox);   // s.held is rig context (what the queue held), not a plan value
  assert.ok(/lw:mb:rec/.test(s.held), b5bShow(s));
  assert.deepEqual([s.pushes, s.attached, s.calls, s.before, s.after], ["0,0", true, 0, 0, 2], b5bShow(s));
});
test("B5b A3 control: noFbnCheck (arms with fallback records owed) -> an arm loop, > 1000 waitAsync calls (polled, 2 s deadline)", B5B_T, async () => {
  const s = await b5bA3fbn(await b5bMb("noFbnCheck"), true);
  assert.ok(s.calls > 1000, b5bShow(s));
});

// --- A4 Stop and start ----------------------------------------------------------------------------------------------
// (i) unwatch() + watch() in one tick: 1 waiter; noCount 2. (ii) unwatch(): waiters 0, ARMED 0, watching false;
// unwatchNoSettle 1. (iii) unwatch() inside onRecord of record 2 of 3: delivered 3, watching false, ARMED 0, waiters 0,
// and 3 pushes later still 3; noUnwatchCheck 6, ARMED 1. (iv) watch() on a lane asleep: 1 waiter (noAsleepCheck 2);
// then one push: delivered 1 (noAsleepCheck 0).
async function b5bA4(mb) {
  const out = {};
  { const r = b5bRig(mb, "auto", "shared");
    try { r.c.watch(); await b5bSleep(5); r.c.unwatch(); r.c.watch(); await b5bSleep(10); out.restart = { waiters: b5bWaiters(r.w) }; } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared");
    try { r.c.watch(); await b5bSleep(10); r.c.unwatch(); await b5bSleep(5); out.unwatch = { ARMED: b5bArmed(r.w), watching: r.c.watching }; out.unwatch.waiters = b5bWaiters(r.w); } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared", { on: (q, x) => { if (x === 2) q.c.unwatch(); } });
    try {
      await b5bSleep(5); r.c.watch(); await b5bSleep(5);
      for (let i = 0; i < 3; i++) r.put(); await b5bSleep(10);
      const s = { delivered: r.got.length, watching: r.c.watching, ARMED: b5bArmed(r.w) };
      for (let i = 0; i < 3; i++) r.put(); await b5bSleep(10);
      s.later = r.got.length; s.ARMEDlater = b5bArmed(r.w); s.waiters = b5bWaiters(r.w); out.inRecord = s;
    } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared");
    try { await b5bSleep(5); r.c.watch(); await b5bSleep(5); r.c.watch(); await b5bSleep(5); out.asleep = { waiters: b5bWaiters(r.w) }; } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared");
    try { await b5bSleep(5); r.c.watch(); await b5bSleep(5); r.c.watch(); await b5bSleep(5); r.put(); await b5bSleep(15); out.asleepPush = { delivered: r.got.length }; out.asleepPush.waiters = b5bWaiters(r.w); } finally { r.end(); } }
  return out;
}
const B5B_A4 = {
  restart: { waiters: 1 }, unwatch: { ARMED: 0, watching: false, waiters: 0 },
  inRecord: { delivered: 3, watching: false, ARMED: 0, later: 3, ARMEDlater: 0, waiters: 0 },
  asleep: { waiters: 1 }, asleepPush: { delivered: 1, waiters: 1 },
};
test("B5b A4: stop and start: restart 1 waiter; unwatch() 0 / 0 / false; unwatch() in onRecord 3 of 3, stays 3; watch() while asleep 1 waiter, push delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA4(mailbox), B5B_A4);
});
test("B5b A4 control: noCount (every wake runs a pass) -> 2 waiters after unwatch() + watch()", B5B_T, async () => {
  const s = await b5bA4(await b5bMb("noCount")); assert.equal(s.restart.waiters, 2, b5bShow(s));
});
test("B5b A4 control: unwatchNoSettle -> 1 waiter after unwatch()", B5B_T, async () => {
  const s = await b5bA4(await b5bMb("unwatchNoSettle")); assert.equal(s.unwatch.waiters, 1, b5bShow(s));
});
test("B5b A4 control: noUnwatchCheck (a pass arms after unwatch()) -> 6 delivered, ARMED 1", B5B_T, async () => {
  const s = await b5bA4(await b5bMb("noUnwatchCheck"));
  assert.deepEqual([s.inRecord.later, s.inRecord.ARMEDlater], [6, 1], b5bShow(s));
});
test("B5b A4 control: noAsleepCheck (arms beside a sleeping waiter) -> 2 waiters, the push not delivered", B5B_T, async () => {
  const s = await b5bA4(await b5bMb("noAsleepCheck"));
  assert.deepEqual([s.asleep.waiters, s.asleepPush.delivered], [2, 0], b5bShow(s));
});

// --- A5 Fallback and fairness ----------------------------------------------------------------------------------------
// (a) Synchronous transport, "transfer", CAP 64, pushes in watch()'s own turn: 200 of 200, 0 callbacks inside push().
// syncRec: callbacks inside push() > 0 (it delivers 200 of 200 too, so the count is no gate). noRecPoke: 64 delivered
// of 128 accepted, then FULL.
async function b5bA5sync(mb) {
  const w = b5bWire("sync"), L = { capacity: 64, words: 1 }; let got = 0, acc = 0, full = 0, inside = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord() { got++; } }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
  try {
    c.watch();
    // inside: a callback ran during push() itself (counted around the call only, never across the await).
    while (acc < 200 && full < 5) { const g = got, z = p.push([1], 0); if (got !== g) inside++; if (z === 0) { acc++; full = 0; } else { full++; await b5bTick(); } }
    await b5bSleep(5);
    return { accepted: acc, delivered: got, full: full >= 5, inside };
  } finally { c.dispose(); p.dispose(); }
}
test("B5b A5: sync transport, transfer: 200 of 200, 0 callbacks inside push()", B5B_T, async () => {
  assert.deepEqual(await b5bA5sync(mailbox), { accepted: 200, delivered: 200, full: false, inside: 0 });
});
test("B5b A5 control: syncRec (the rec listener runs the pass in place) -> callbacks inside push()", B5B_T, async () => {
  const s = await b5bA5sync(await b5bMb("syncRec")); assert.ok(s.inside > 0, b5bShow(s));
});
test("B5b A5 control: noRecPoke (a record does not schedule a pass) -> 64 of 128, then FULL", B5B_T, async () => {
  const s = await b5bA5sync(await b5bMb("noRecPoke"));
  assert.deepEqual([s.accepted, s.delivered, s.full], [128, 64, true], b5bShow(s));
});
// (b) onRecord pushes the next record, 200 times, Node's wake: setImmediate turns seen before the last one > 0 (199).
// syncLoop (drains again in place before arming): 0.
async function b5bA5loop(mb) {
  let im = 0, run = true, last = -1;
  const r = b5bRig(mb, "auto", "shared", { on: (q, x) => { if (x < 200) q.put(); else { last = im; run = false; } } });
  try {
    await b5bSleep(5); r.c.watch(); await b5bSleep(5);
    const f = () => { if (run) { im++; setImmediate(f); } }; setImmediate(f); im = 0;
    r.put(); await b5bUntil(() => r.got.length >= 200, 30000); await b5bSleep(20); run = false;
    return { got: r.got.length, turns: last };
  } finally { run = false; r.end(); }
}
test("B5b A5: onRecord pushes the next record: 200 delivered, setImmediate turns before the last > 0", B5B_T, async () => {
  const s = await b5bA5loop(mailbox); assert.equal(s.got, 200, b5bShow(s)); assert.ok(s.turns > 0, b5bShow(s));
});
test("B5b A5 control: syncLoop -> 0 setImmediate turns before the last record", B5B_T, async () => {
  const s = await b5bA5loop(await b5bMb("syncLoop")); assert.deepEqual([s.got, s.turns], [200, 0], b5bShow(s));
});
// (c) Fairness under both wakes (port3e/rb/a5.mjs): onRecord pushes the next, 200 times, CAP 64, sync wire.
// At once: got 200, turns > 0 (198); neverSet 0, clearFirst 0, dropped got 1. Node's wake: turns > 0 (199), 0
// channels made; neverClear: channels made > 0.
async function b5bA5fair(mb, atOnce, ms = 30000) {
  const RMC = globalThis.MessageChannel; let made = 0;
  globalThis.MessageChannel = class extends RMC { constructor() { super(); made++; } };
  const unwake = b5bWake(atOnce), w = b5bWire("sync"), L = { capacity: 64, words: 1 }; let got = 0, turns = 0, last = -1, on = true, p = null, c = null;
  try {
    c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { last = turns; if (++got < 200) p.push([1], 0); } });
    p = mb(w.a, L, { role: "producer", mode: "shared" });
    c.watch(); await b5bTick();
    const im = () => { turns++; if (on) setImmediate(im); }; setImmediate(im);
    p.push([1], 0); await b5bUntil(() => got >= 200, ms); await b5bSleep(20); on = false;
    return { got, turns: last, made };
  } finally { on = false; if (c) c.dispose(); if (p) p.dispose(); unwake(); globalThis.MessageChannel = RMC; }
}
test("B5b A5: fairness, at-once wake: 200 delivered, setImmediate turns > 0; Node's wake: turns > 0, 0 channels", B5B_T, async () => {
  const a = await b5bA5fair(mailbox, true), n = await b5bA5fair(mailbox, false);
  assert.equal(a.got, 200, b5bShow(a)); assert.ok(a.turns > 0, b5bShow(a));
  assert.equal(n.got, 200, b5bShow(n)); assert.ok(n.turns > 0, b5bShow(n)); assert.equal(n.made, 0, b5bShow(n));
});
test("B5b A5 control: neverSet (own never set) -> 0 turns under the at-once wake", B5B_T, async () => {
  const s = await b5bA5fair(await b5bMb("neverSet"), true); assert.equal(s.turns, 0, b5bShow(s)); assert.equal(s.got, 200, b5bShow(s));
});
test("B5b A5 control: clearFirst (own set before the notify) -> 0 turns under the at-once wake", B5B_T, async () => {
  const s = await b5bA5fair(await b5bMb("clearFirst"), true); assert.equal(s.turns, 0, b5bShow(s)); assert.equal(s.got, 200, b5bShow(s));
});
test("B5b A5 control: dropped (the deferred task does not poke) -> got 1 under the at-once wake", B5B_T, async () => {
  const s = await b5bA5fair(await b5bMb("dropped"), true, 120); assert.equal(s.got, 1, b5bShow(s));
});
test("B5b A5 control: neverClear (own never cleared) -> channels made under Node's wake", B5B_T, async () => {
  const s = await b5bA5fair(await b5bMb("neverClear"), false); assert.ok(s.made > 0, b5bShow(s));
});
// (d) unwatch() between the wake and the deferred task (wake3d/order.mjs), 2 records: delivered 1; noCancel 2.
async function b5bA5cancel(mb) {
  const st = b5bStubChannel(), unwake = b5bWake(true), w = b5bWire("sync"), L = { capacity: 8, words: 1 }; let got = 0, p = null, c = null;
  try {
    c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { if (++got === 1) p.push([2], 0); } });
    p = mb(w.a, L, { role: "producer", mode: "shared" });
    c.watch(); await b5bTick(); p.push([1], 0); await b5bTick();
    const waiting = st.tasks.length; c.unwatch();
    for (const t of st.tasks.splice(0)) t.onmessage();
    await b5bTick();
    return { got, waiting };
  } finally { if (c) c.dispose(); if (p) p.dispose(); unwake(); st.off(); }
}
test("B5b A5: unwatch() between the at-once wake and the deferred task: 1 of 2 delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA5cancel(mailbox), { got: 1, waiting: 1 });
});
test("B5b A5 control: noCancel (the task runs the pass without testing watching) -> 2", B5B_T, async () => {
  const s = await b5bA5cancel(await b5bMb("noCancel")); assert.equal(s.got, 2, b5bShow(s));
});
// (e) 400 records, onRecord pushes the next, tasks fired by hand, watch() once before each task (order.mjs `chain`):
// 400 delivered, never more than 1 task waiting. noHop: 199 waiting at once.
async function b5bA5chain(mb) {
  const st = b5bStubChannel(), unwake = b5bWake(true), w = b5bWire("sync"), L = { capacity: 8, words: 1 }; let got = 0, p = null, c = null;
  try {
    c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { if (++got < 400) p.push([1], 0); } });
    p = mb(w.a, L, { role: "producer", mode: "shared" });
    c.watch(); await b5bTick(); p.push([1], 0);
    for (let k = 0; k < 2000 && got < 400; k++) { c.watch(); await b5bTick(); await st.fire(); }
    return { got, peak: st.peak };
  } finally { if (c) c.dispose(); if (p) p.dispose(); unwake(); st.off(); }
}
test("B5b A5: chain of 400 under the at-once wake, watch() before each task: 400 delivered, at most 1 task waiting", B5B_T, async () => {
  const s = await b5bA5chain(mailbox); assert.equal(s.got, 400, b5bShow(s)); assert.ok(s.peak <= 1, b5bShow(s));
});
test("B5b A5 control: noHop (no one-task latch) -> 199 tasks waiting at once", B5B_T, async () => {
  const s = await b5bA5chain(await b5bMb("noHop")); assert.equal(s.peak, 199, b5bShow(s));
});
// (f2) defer()'s fallback. Children: one lane under the at-once wake, so the pass after rewait() goes through defer();
// onRecord pushes record 2. The global MessageChannel is a subclass of the real one that fails in one way: "post" (port2's
// postMessage throws), "ctor" (the constructor throws), "close" (port2's postMessage and port1's close() throw; the real
// port is closed by the rig). Each time one setTimeout is made, record 2 arrives through it, not before (early: records
// delivered when the timer fires, 1), and no port1 stays open (ports: the process's active MessagePort handles).
// deferNoClose (ac52340's text) leaves port1 open. deferBareClose (close() with no catch of its own) throws out of
// onWake() on "ctor" and "close": record 2 never arrives, 1 rejection each. dropReturn (the `return` after setTimeout
// deleted: turn() runs at once as well) delivers record 2 before the timer: early 2, all else the same.
const B5B_DEFER_LEG = `
  const b5bWake = ${b5bWake.toString()};
  const legOf = async (how) => {
    const RMC = globalThis.MessageChannel, RST = globalThis.setTimeout, real = []; let made = 0, closed = 0, timers = 0, got = 0, early = -1, p = null;
    const last = how === "turn" ? 4 : 2;
    globalThis.MessageChannel = class extends RMC {
      constructor() {
        if (how === "ctor") throw new Error("no channel");
        super(); made++;
        const close = this.port1.close.bind(this.port1); real.push(close);
        this.port1.close = () => { closed++; close(); if (how === "close" || how === "turn") throw new Error("close"); };
        if (how !== "turn") this.port2.postMessage = () => { throw new Error("post"); };
      }
    };
    globalThis.setTimeout = function (f, ms) { timers++; return RST(() => { early = got; f(); }, ms); };
    const unwake = b5bWake(true), w = b5bWire("sync"), L = { capacity: 8, words: 1 };
    const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { if (++got < last) p.push([got + 1], 0); } });
    p = mb(w.a, L, { role: "producer", mode: "shared" });
    c.watch(); await b5bTick(); p.push([1], 0);
    for (let k = 0; k < 5; k++) await new Promise((r) => RST(r, 2));
    c.dispose(); p.dispose(); unwake(); globalThis.MessageChannel = RMC; globalThis.setTimeout = RST;
    await b5bTick(); await b5bTick();
    return { got, early, made, closed, timers, ports: process.getActiveResourcesInfo().filter((x) => x === "MessagePort").length };
  };`;
const B5B_DEFER = B5B_DEFER_LEG + `
  return { ctor: await legOf("ctor"), close: await legOf("close"), post: await legOf("post") };`;
test("B5b A5: defer() with a MessageChannel that fails (constructor, post, post + close()): the record comes through one setTimeout, not before it fires, every port1 closed (child)", B5B_T, () => {
  assert.deepEqual(b5bChild(SRC, B5B_DEFER), {
    ctor: { got: 2, early: 1, made: 0, closed: 0, timers: 1, ports: 0 }, close: { got: 2, early: 1, made: 1, closed: 1, timers: 1, ports: 0 },
    post: { got: 2, early: 1, made: 1, closed: 1, timers: 1, ports: 0 }, rej: 0,
  });
});
test("B5b A5 control: deferNoClose (ac52340's empty catch) -> the record comes, port1 stays open (child)", B5B_T, () => {
  const s = b5bChild(b5bText("deferNoClose"), B5B_DEFER);
  assert.deepEqual([s.post.got, s.post.made, s.post.closed, s.post.timers, s.post.ports > 0, s.rej], [2, 1, 0, 1, true, 0], b5bShow(s));
});
test("B5b A5 control: deferBareClose (close() with no catch) -> record 2 not delivered, 1 rejection each, without a channel and with a throwing close() (child)", B5B_T, () => {
  const s = b5bChild(b5bText("deferBareClose"), B5B_DEFER);
  assert.deepEqual([s.ctor.got, s.ctor.timers, s.close.got, s.close.timers, s.post.got, s.rej], [1, 0, 1, 0, 2, 2], b5bShow(s));
});
test("B5b A5 control: dropReturn (turn() runs at once beside the timer) -> record 2 delivered before the timer fires: early 2, all else the same (child)", B5B_T, () => {
  assert.deepEqual(b5bChild(b5bText("dropReturn"), B5B_DEFER), {
    ctor: { got: 2, early: 2, made: 0, closed: 0, timers: 1, ports: 0 }, close: { got: 2, early: 2, made: 1, closed: 1, timers: 1, ports: 0 },
    post: { got: 2, early: 2, made: 1, closed: 1, timers: 1, ports: 0 }, rej: 0,
  });
});
// LEDGER F18: the channel works and port1.close() throws in its handler, after it closed the real port ("turn"). onRecord
// pushes the next of 4 records, so each of records 2 to 4 needs a deferred pass: all 4 arrive through 3 channels, every
// port closed, no timer, nothing uncaught. deferBareTurn (4ff6aa47's handler) skips the first turn(): record 2 never
// arrives, 1 uncaught error.
const B5B_DEFER_TURN = B5B_DEFER_LEG + `
  let uncaught = 0; process.on("uncaughtException", () => { uncaught++; });
  return { ...await legOf("turn"), uncaught };`;
test("B5b A5: port1.close() throws in defer()'s handler: 4 of 4 records, every port1 closed, 0 uncaught errors (child)", B5B_T, () => {
  assert.deepEqual(b5bChild(SRC, B5B_DEFER_TURN), { got: 4, early: -1, made: 3, closed: 3, timers: 0, ports: 0, uncaught: 0, rej: 0 });
});
test("B5b A5 control: deferBareTurn (4ff6aa47's handler) -> record 2 not delivered, 1 uncaught error (child)", B5B_T, () => {
  assert.deepEqual(b5bChild(b5bText("deferBareTurn"), B5B_DEFER_TURN), { got: 1, early: -1, made: 1, closed: 1, timers: 0, ports: 0, uncaught: 1, rej: 0 });
});
// The same "post" leg in a child that does not call process.exit(): it ends by itself only if nothing holds it. The
// deadline runs from its printed line, so a slow start on a loaded host is not read as a hang. Returns the line, and
// whether the child ended by itself (code 0) or was killed here, by its own handle, graceMs after the line. The child's
// own timer (unref'd: it holds nothing) ends it with code 9 after 120 s if this process is gone by then.
function b5bChildEnds(text, body, graceMs) {
  const f = join(tmpdir(), "lw-b5b-" + process.pid + "-" + (b5bSeq++) + ".mjs");
  writeFileSync(f, text);
  const prog = [
    "setTimeout(() => process.exit(9), 120000).unref();",
    "const { mailbox: mb } = await import(" + JSON.stringify(pathToFileURL(f).href) + ");",
    "const b5bWire = " + b5bWire.toString() + ";",
    "const b5bTick = " + b5bTick.toString() + ";",
    "console.log(JSON.stringify(await (async () => {\n" + body + "\n})()));",
  ].join("\n");
  return new Promise((done, fail) => {
    const ch = spawn(process.execPath, ["--input-type=module", "-e", prog], { stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = "", killed = false, grace = null;
    const kill = () => { killed = true; ch.kill("SIGKILL"); }, start = setTimeout(kill, 60000);
    ch.stderr.on("data", (d) => { err += d; });
    ch.stdout.on("data", (d) => { out += d; if (grace === null && out.includes("\n")) { clearTimeout(start); grace = setTimeout(kill, graceMs); } });
    ch.on("error", fail);
    ch.on("close", (code, signal) => {
      clearTimeout(start); clearTimeout(grace); unlinkSync(f);
      if (grace === null) return fail(new Error("B5b child printed nothing, exit " + code + " " + signal + ": " + err));
      done({ line: JSON.parse(out), code, signal, killed });
    });
  });
}
const B5B_DEFER_END = B5B_DEFER_LEG + `
  const s = await legOf("post"); return { got: s.got, timers: s.timers };`;
test("B5b A5: after defer()'s fallback the process ends by itself (child, 20 s)", B5B_T, async () => {
  assert.deepEqual(await b5bChildEnds(SRC, B5B_DEFER_END, 20000), { line: { got: 2, timers: 1 }, code: 0, signal: null, killed: false });
});
test("B5b A5 control: deferNoClose -> the open port1 holds the process: still there 5 s after its last line, killed (child)", B5B_T, async () => {
  assert.deepEqual(await b5bChildEnds(b5bText("deferNoClose"), B5B_DEFER_END, 5000), { line: { got: 2, timers: 1 }, code: null, signal: "SIGKILL", killed: true });
});
// (f) watch() inside a drain() by hand on a SAB lane not watched: the next push is delivered (2 of 2).
// inDrain (watch() tests `draining` instead of `inPass`): 1 of 2.
async function b5bA5hand(mb) {
  const w = b5bWire("sync"), L = { capacity: 8, words: 1 }; let got = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { got++; c.watch(); } }), p = mb(w.a, L, { role: "producer", mode: "shared" });
  try {
    p.push([1], 0); c.drain(); await b5bSleep(5); const first = got;
    p.push([2], 0); await b5bSleep(5);
    return { first, after: got, watching: c.watching };
  } finally { c.dispose(); p.dispose(); }
}
test("B5b A5: watch() inside a drain() by hand on an unwatched SAB lane: the next push is delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA5hand(mailbox), { first: 1, after: 2, watching: true });
});
test("B5b A5 control: inDrain -> the next push is not delivered (1 of 2)", B5B_T, async () => {
  const s = await b5bA5hand(await b5bMb("inDrain")); assert.equal(s.after, 1, b5bShow(s));
});
// (g) Child process (rejections). A post() that throws inside a pass whose onRecord called watch(): the retry still
// comes, next push 0 (manual wire, "transfer", CAP 4, window spent); noRetry: next push 1.
const B5B_A5_RETRY = `
  const w = b5bWire("manual"), L = { capacity: 4, words: 1 }; let got = 0, n = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord() { got++; c.watch(); } }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
  w.pump(); c.watch(); await b5bSleep(3);
  for (let i = 0; i < 4; i++) p.push([1], 0); const full = p.push([1], 0);
  w.hook = (e, t) => (e === "C" && t === "lw:mb:ack" && n++ === 0 ? 1 : 0);
  w.pump(); await b5bSleep(5); w.pump();
  const out = { full, got, watching: c.watching, next: p.push([1], 0) }; c.dispose(); p.dispose(); return out;`;
test("B5b A5: a throwing post() in a pass whose onRecord called watch(): the retry comes, next push 0 (child)", B5B_T, () => {
  assert.deepEqual(b5bChild(SRC, B5B_A5_RETRY), { full: 1, got: 4, watching: true, next: 0, rej: 1 });
});
test("B5b A5 control: noRetry -> next push 1 (child)", B5B_T, () => {
  const s = b5bChild(b5bText("noRetry"), B5B_A5_RETRY); assert.equal(s.next, 1, b5bShow(s));
});
// (h) Child process. A post() that calls watch() and throws, every time, its own bound 1,000: exactly 2 attempts (the
// pass and its one free retry). spentInPass (watch() restores the free retry inside a pass): 1,000 of 1,000.
const B5B_A5_SPENT = `
  const w = b5bWire("manual"), L = { capacity: 8, words: 1 }; let got = 0, n = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord() { got++; } }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
  w.pump(); c.watch(); await b5bSleep(3);
  w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack" && n < 1000) { n++; c.watch(); return 1; } return 0; };
  p.push([1], 0); w.b.pump(); await b5bSleep(20);
  const out = { attempts: n, got, watching: c.watching }; w.hook = null; c.dispose(); p.dispose(); return out;`;
test("B5b A5: a post() that calls watch() and throws every time: exactly 2 attempts (child)", B5B_T, () => {
  const s = b5bChild(SRC, B5B_A5_SPENT);
  assert.deepEqual([s.attempts, s.got, s.watching], [2, 1, true], b5bShow(s));
});
test("B5b A5 control: spentInPass -> 1,000 of 1,000 attempts at the bound (child)", B5B_T, () => {
  const s = b5bChild(b5bText("spentInPass"), B5B_A5_SPENT); assert.equal(s.attempts, 1000, b5bShow(s));
});

// --- A6 Replacement -------------------------------------------------------------------------------------------------
// (a) port3e/rb/c5.mjs's 5 scripts x 4 mode pairs, fixed (f64 W 3) and slab (i32 W 1, slotWords 5), FIFO async wire:
// the watch delivers 25 (scripts 2 and 3: 28), drain() by hand afterwards 0, no record wrong. stopOnState (STATE 1 ends
// the watch): stuck in the 20 rows whose P1 is "auto" (plan A6 (a): 20 of 20 on the async wire).
// Records: word 0 (fixed) or meta word 0 (slab) = tag * 2^24 + seq; other words are exact small values of (tag, seq).
const B5B_SC = ["P1 drained, P2 5 ms later", "P1 drained, P2 in the same turn", "P1 3 left, P2 in the same turn", "P1 3 left, P2 5 ms later", "P1 drained, P2 made while the wake is pending"];
async function b5bC5row(mb, sc, m1, m2, lay) {
  const w = b5bWire("auto"), slab = lay.slotWords !== undefined, A = lay.type === "f64" ? Float64Array : Int32Array, W = lay.words, SW = lay.slotWords || 0;
  const mt = new A(W + 2), src = new A(SW + 3), val = (tag, seq, k) => tag * 1000 + seq * 16 + k, lenOf = (seq) => seq % (SW + 1);
  const st = { got: 0, bad: 0, tag: 1, seq: 0 };
  const onRecord = (v, off, n, m, mo) => {
    const key = slab ? m[mo] : v[off], tag = Math.floor(key / 0x1000000), seq = key % 0x1000000;
    if (tag > st.tag) { st.tag = tag; st.seq = 0; }
    if (tag !== st.tag || seq !== st.seq + 1) st.bad++;
    st.seq = seq;
    if (slab) { if (n !== lenOf(seq)) st.bad++; else for (let j = 0; j < n; j++) if (v[off + j] !== val(tag, seq, j)) st.bad++; }
    else for (let k = 1; k < W; k++) if (v[off + k] !== val(tag, seq, k)) st.bad++;
    st.got++;
  };
  const push = (p, tag, seq) => {
    mt[2] = tag * 0x1000000 + seq; for (let k = 1; k < W; k++) mt[2 + k] = val(tag, seq, k);
    if (!slab) return p.push(mt, 2);
    const n = lenOf(seq); for (let j = 0; j < n; j++) src[3 + j] = val(tag, seq, j);
    return p.pushSlab(src, 3, n, mt, 2);
  };
  const c = mb(w.b, lay, { role: "consumer", onRecord }); c.watch();
  let p = mb(w.a, lay, { role: "producer", mode: m1 }), acc = 0; const ps = [p];
  try {
    await b5bSleep(2);
    const put = async (tag, n) => { for (let i = 1; i <= n; i++) { let z; const t = Date.now(); while ((z = push(p, tag, i)) === 1 && Date.now() - t < 60) await b5bSleep(1); if (z !== 0) break; acc++; } };
    await put(1, 5); await b5bSleep(3); const idle = st.got === 5;
    if (sc === 2 || sc === 3) for (let i = 6; i <= 8; i++) if (push(p, 1, i) === 0) acc++;
    p.dispose(); if (sc === 0 || sc === 3) await b5bSleep(5); if (sc === 4) await null;
    p = mb(w.a, lay, { role: "producer", mode: m2 }); ps.push(p); await put(2, 20); await b5bSleep(4);
    const got = st.got; p.dispose(); await b5bSleep(4);
    const hand = c.drain(), want = 25 + (sc === 2 || sc === 3 ? 3 : 0);
    return { ok: idle && acc === want && got === want && hand === 0 && st.bad === 0, idle, acc, got, hand, bad: st.bad };
  } finally { c.dispose(); for (const q of ps) q.dispose(); }
}
async function b5bA6a(mb) {
  const missing = [], slabL = { capacity: 8, words: 1, slotWords: 5 }, fixedL = { capacity: 8, words: 3, type: "f64" };
  for (const lay of [slabL, fixedL]) for (const [m1, m2] of [["auto", "auto"], ["transfer", "auto"], ["auto", "transfer"], ["transfer", "transfer"]]) for (let sc = 0; sc < 5; sc++) {
    const r = await b5bC5row(mb, sc, m1, m2, lay);
    if (!r.ok) missing.push((lay === slabL ? "slab " : "fixed ") + m1 + "->" + m2 + " " + B5B_SC[sc] + ": " + b5bShow(r));
  }
  return missing;
}
test("B5b A6 (a): 5 replacement scripts x 4 mode pairs x fixed / slab: the watch delivers 25 or 28, drain() by hand 0", B5B_T, async () => {
  assert.deepEqual(await b5bA6a(mailbox), []);
});
test("B5b A6 (a) control: stopOnState (STATE 1 ends the watch) -> the 20 rows with an \"auto\" P1 stuck", B5B_T, async () => {
  const m = await b5bA6a(await b5bMb("stopOnState"));
  assert.equal(m.length, 20, m.join("\n")); assert.ok(m.every((x) => / auto->/.test(x)), m.join("\n"));
});
// (b) P1 never tears down (STATE 0), consumer asleep, a raw gen-2 offer arrives, then 4 records written raw: old SAB
// ARMED 0 and waiters 0, delivered 4. adoptNoSettle: 1 waiter on the old SAB, delivered 0.
// The gen-2 SAB copies P1's layout words (64..95) and sets GEN 2: the consumer accepts it as the same layout.
async function b5bA6b(mb) {
  const r = b5bRig(mb, "auto", "shared");
  try {
    r.c.watch(); await b5bSleep(10);
    const old = r.w.sabs[0], o = b5bHdr(old), s2 = new SharedArrayBuffer(old.byteLength), h = new Int32Array(s2);
    for (let k = 64; k < 96; k++) h[k] = o[k];
    h[GEN] = 2; h[STATE] = 0; h[ARMED] = 0;
    r.w.b.emit("lw:mb:sab", { id: 0, gen: 2, sab: s2 }); await b5bSleep(10);
    const pv = new Int32Array(s2, 384, 8);
    for (let i = 0; i < 4; i++) { pv[i] = i + 1; Atomics.store(h, TAIL, i + 1); if (Atomics.load(h, ARMED)) Atomics.notify(h, TAIL, 1); }
    await b5bSleep(10);
    return { oldARMED: Atomics.load(o, ARMED), oldWaiters: Atomics.notify(o, TAIL, Infinity), got: r.got.join() };
  } finally { r.end(); }
}
test("B5b A6 (b): a raw gen-2 offer under a sleeping consumer: old SAB settled (ARMED 0, 0 waiters), 4 delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA6b(mailbox), { oldARMED: 0, oldWaiters: 0, got: "1,2,3,4" });
});
test("B5b A6 (b) control: adoptNoSettle -> 1 waiter left on the old SAB, 0 delivered", B5B_T, async () => {
  const s = await b5bA6b(await b5bMb("adoptNoSettle"));
  assert.deepEqual([s.oldWaiters, s.got], [1, ""], b5bShow(s));
});
// (c) SAB lane: P1 pushes 3 and disposes, P2's offer is parked, THEN watch(): all of P2 delivered (4).
// adoptNoPoke: 0 of P2. (C16: parked BEFORE watch(), so no pending wake hides the mutant.)
async function b5bA6c(mb) {
  const r = b5bRig(mb, "auto", "shared");
  try {
    await b5bSleep(5); for (let i = 0; i < 3; i++) r.put(); r.p.dispose(); r.mk(); await b5bSleep(5);
    r.c.watch(); await b5bSleep(20);
    const z = []; for (let i = 0; i < 4; i++) z.push(r.put()); await b5bSleep(20);
    return { P2pushes: z.join(), P2delivered: r.got.length - 3 };
  } finally { r.end(); }
}
test("B5b A6 (c): P2's offer parked before watch(): P1's 3 and all 4 of P2 delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA6c(mailbox), { P2pushes: "0,0,0,0", P2delivered: 4 });
});
test("B5b A6 (c) control: adoptNoPoke -> 0 of P2", B5B_T, async () => {
  const s = await b5bA6c(await b5bMb("adoptNoPoke")); assert.equal(s.P2delivered, 0, b5bShow(s));
});
// (d) The consumer watches first, the producer comes later and pushes only once attached: all 4 delivered.
// offerNoPoke: 0.
async function b5bA6d(mb) {
  const r = b5bRig(mb, "auto", "shared", { noP: true });
  try {
    r.c.watch(); await b5bSleep(5); r.mk();
    for (let i = 0; i < 50 && !r.p.attached; i++) await b5bTick();
    const att = r.p.attached; for (let i = 0; i < 4; i++) r.put(); await b5bSleep(10);
    return { attached: att, accepted: r.n, got: r.got.length };
  } finally { r.end(); }
}
test("B5b A6 (d): watch() first, producer later: 4 of 4 delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA6d(mailbox), { attached: true, accepted: 4, got: 4 });
});
test("B5b A6 (d) control: offerNoPoke -> 0 delivered", B5B_T, async () => {
  const s = await b5bA6d(await b5bMb("offerNoPoke")); assert.equal(s.got, 0, b5bShow(s));
});

// --- A7 terminate() (b5bSeal = the consumer half of retireLanes()) ------------------------------------------------------
// Armed and idle: waiters 0; sealNoSettle 1. Idle "transfer": watching false; sealNoPoke true. Inside record 2 of 6 on
// the SAB lane: delivered 6; noSecondDrain 2 (on "transfer" it delivers 6, so the leg is a SAB leg).
async function b5bA7(mb) {
  const out = {};
  { const r = b5bRig(mb, "auto", "shared");
    try { r.c.watch(); await b5bSleep(5); b5bSeal(r.w); await b5bSleep(5); out.idle = { watching: r.c.watching }; out.idle.waiters = b5bWaiters(r.w); } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "transfer");
    try { r.c.watch(); await b5bSleep(5); b5bSeal(r.w); await b5bSleep(5); out.transfer = { watching: r.c.watching }; } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared", { on: (q, x) => { if (x === 2) b5bSeal(q.w); } });
    try { await b5bSleep(5); r.c.watch(); await b5bSleep(5); for (let i = 0; i < 6; i++) r.put(); await b5bSleep(10); out.inRecord = { delivered: r.got.length, watching: r.c.watching }; } finally { r.end(); } }
  return out;
}
test("B5b A7: terminate(): armed idle lane 0 waiters; idle transfer lane stops watching; inside record 2 of 6 all 6 delivered", B5B_T, async () => {
  assert.deepEqual(await b5bA7(mailbox), { idle: { watching: false, waiters: 0 }, transfer: { watching: false }, inRecord: { delivered: 6, watching: false } });
});
test("B5b A7 control: sealNoSettle -> 1 waiter on the armed idle lane", B5B_T, async () => {
  const s = await b5bA7(await b5bMb("sealNoSettle")); assert.equal(s.idle.waiters, 1, b5bShow(s));
});
test("B5b A7 control: sealNoPoke -> the idle transfer lane keeps watching", B5B_T, async () => {
  const s = await b5bA7(await b5bMb("sealNoPoke")); assert.equal(s.transfer.watching, true, b5bShow(s));
});
test("B5b A7 control: noSecondDrain -> 2 of 6 delivered on the SAB lane", B5B_T, async () => {
  const s = await b5bA7(await b5bMb("noSecondDrain")); assert.equal(s.inRecord.delivered, 2, b5bShow(s));
});

// =====================================================================================================================
// B5b H2 (wave 5, lane L, batch H2): ASSERTIONS A8-A13 of .handoff/b5/plan.md, part "B5b plan", then A5's last legs
// (q1's five schedules; watch() in onRecord on a real thread) and F17 (the fixed drain()'s HEAD release store).
// Same rules as H1's section above: every expected value is the plan's, each control runs the SAME gate on a mutant
// spliced from this Worker.js (B5B_MUT, extended below; an anchor that does not match once fails closed in G0).
// =====================================================================================================================
Object.assign(B5B_MUT, {
  noLiveCheck: [["if (dead || sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;", "if (dead || sealed || !canWait) return false;"]],
  noCtorCheck: [["if (dead || sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;", "if (dead || sealed || typeof Atomics.waitAsync !== \"function\") return false;"]],
  armNoReset: [["} catch (e) { Atomics.store(hv, 72, 0); watching = false; throw e; }", "} catch (e) { throw e; }"]],
  cachedWait: [["var watching = false, own", "var W0 = canWait ? Atomics.waitAsync.bind(Atomics) : null, watching = false, own"],
    ["var q = Atomics.waitAsync(hv, 32, Atomics.load(hv, 32));", "var q = W0(hv, 32, Atomics.load(hv, 32));"], ["var q = Atomics.waitAsync(hv, 32, h);", "var q = W0(hv, 32, h);"]],
  throwKeepsWatch: [["if (posting) posting = false;\n        else { watching = false; settle(); }", "if (posting) posting = false;\n        else { settle(); }"]],
  noCatchSettle: [["if (posting) posting = false;\n        else { watching = false; settle(); }", "if (posting) posting = false;\n        else { watching = false; }"]],
  postEndsWatch: [["if (posting) posting = false;\n", "if (posting) { posting = false; watching = false; settle(); }\n"]],
  retryAlways: [["if (!spent) { spent = true; poke(); }", "if (true) { spent = true; poke(); }"]],
  armOnHead: [["{ var tt = Atomics.load(hv, 32); arm(hv, tt); }", "arm(hv, Atomics.load(hv, 0));"]],
  failArmNoState: [["wv === null && st === 0) { var tt", "wv === null) { var tt"]],
  pokeLate: [["acked = 0; sw = 0;\n    poke();\n    serve();", "acked = 0; sw = 0;\n    serve();\n    poke();"],
    ["poke();\n      if (g === (cg || 1)) serve(); else adopt();", "if (g === (cg || 1)) serve(); else adopt();\n      poke();"]],
  killNoSettle: [["var x = nx;\n    watching = false; settle();", "var x = nx;\n    watching = false;"]],
  settleAfterPost: [["var x = nx;\n    watching = false; settle();", "var x = nx;\n    watching = false;"],
    ["    else if (!sealed) transport.post(\"lw:mb:bye\", { id: id, gen: cg });\n  }", "    else if (!sealed) transport.post(\"lw:mb:bye\", { id: id, gen: cg });\n    settle();\n  }"]],
  watchKeepsSpent: [["watching = true; if (!inPass) { spent = false; poke(); }", "watching = true; if (!inPass) { poke(); }"]],
  watchNoPass: [["watching = true; if (!inPass) { spent = false; poke(); }", "if (watching) return true; watching = true; if (!inPass) { spent = false; poke(); }"]],
  disposeNoSettle: [["took = pv !== null || fbTail !== 0;\n      watching = false; settle();", "took = pv !== null || fbTail !== 0;\n      watching = false;"]],
  sealNeither: [["if (disposed || sealed) return;\n    settle();\n    poke();", "if (disposed || sealed) return;"]],
  pokeStrict: [["function poke() { if ((watching || inPass) && !due)", "function poke() { if (watching && !due)"]],
  plainHeadStore: [["h = (h + 1) & pmask;\n          Atomics.store(hv, 0, h);", "h = (h + 1) & pmask;\n          hv[0] = h;"]],
});
// b5bChild with node flags and a mutant text; same contract (body returns an object, out.rej = unhandled rejections).
function b5bChildX(text, body, args = []) {
  const f = join(tmpdir(), "lw-b5b2-" + process.pid + "-" + (b5bSeq++) + ".mjs");
  writeFileSync(f, text);
  const prog = [
    "const { mailbox: mb, defineWorker } = await import(" + JSON.stringify(pathToFileURL(f).href) + ");",
    "let rej = 0; process.on('unhandledRejection', () => { rej++; });",
    "const b5bWire = " + b5bWire.toString() + ";",
    "const b5bSleep = " + b5bSleep.toString() + ";",
    "const b5bTick = " + b5bTick.toString() + ";",
    "const hdr = (s) => new Int32Array(s, 0, 96), waitersOf = (s) => Atomics.notify(hdr(s), 32, Infinity);",
    "const LEAK = " + JSON.stringify(import.meta.resolve("@zakkster/lite-leak")) + ", GCP = " + JSON.stringify(import.meta.resolve("@zakkster/lite-gc-profiler")) + ";",
    "const out = await (async () => {\n" + body + "\n})();",
    "out.rej = rej; console.log(JSON.stringify(out)); process.exit(0);",
  ].join("\n");
  try {
    const r = spawnSync(process.execPath, [...args, "--input-type=module", "-e", prog], { encoding: "utf8", timeout: 90000 });
    if (r.status !== 0) throw new Error("B5b child exit " + r.status + ": " + r.stderr);
    return JSON.parse(r.stdout.trim().split("\n").pop());
  } finally { unlinkSync(f); }
}
const b5bMut = (name) => (name ? b5bText(name) : SRC);

// --- A8 waitAsync (C14) ----------------------------------------------------------------------------------------------
// removed before watch(): false, ARMED 0, watching false, drain() 5 (noLiveCheck: true). Missing at construction,
// restored before watch(): false (noCtorCheck: true). A wrapper installed after construction counts arms > 0
// (cachedWait: 0). wake "manual": false, ARMED 0; "auto": true, ARMED 1.
async function b5bA8(mb) {
  const out = {}, RW = Atomics.waitAsync;
  { const r = b5bRig(mb, "auto", "shared");
    try {
      await b5bSleep(5); for (let i = 0; i < 5; i++) r.put();
      Atomics.waitAsync = undefined; const ret = r.c.watch(); Atomics.waitAsync = RW;
      out.removed = { ret, ARMED: b5bArmed(r.w), watching: r.c.watching, drain: r.c.drain() };
    } finally { Atomics.waitAsync = RW; r.end(); } }
  { let r = null;
    try { Atomics.waitAsync = undefined; r = b5bRig(mb, "auto", "shared"); Atomics.waitAsync = RW; await b5bSleep(5); out.ctor = { ret: r.c.watch() }; }
    finally { Atomics.waitAsync = RW; if (r) r.end(); } }
  { const r = b5bRig(mb, "auto", "shared"); await b5bSleep(5); const k = b5bCountWaits();
    try { r.c.watch(); await b5bSleep(10); out.wrapper = { arms: k.n }; } finally { k.off(); r.end(); } }
  for (const wake of ["manual", "auto"]) {
    const r = b5bRig(mb, "auto", "shared", { wake });
    try { await b5bSleep(5); const ret = r.c.watch(); await b5bSleep(10); out[wake] = { ret, ARMED: b5bArmed(r.w) }; } finally { r.end(); }
  }
  return out;
}
test("B5b A8: waitAsync removed before watch() / missing at construction / wrapped after / wake manual vs auto", B5B_T, async () => {
  assert.deepEqual(await b5bA8(mailbox), { removed: { ret: false, ARMED: 0, watching: false, drain: 5 }, ctor: { ret: false }, wrapper: { arms: 1 },
    manual: { ret: false, ARMED: 0 }, auto: { ret: true, ARMED: 1 } });
});
test("B5b A8 control: noLiveCheck -> watch() returns true with waitAsync removed", B5B_T, async () => {
  const s = await b5bA8(await b5bMb("noLiveCheck")); assert.equal(s.removed.ret, true, b5bShow(s));
});
test("B5b A8 control: noCtorCheck -> watch() returns true when waitAsync was missing at construction", B5B_T, async () => {
  const s = await b5bA8(await b5bMb("noCtorCheck")); assert.equal(s.ctor.ret, true, b5bShow(s));
});
test("B5b A8 control: cachedWait (waitAsync bound at construction) -> 0 arms seen by a later wrapper", B5B_T, async () => {
  const s = await b5bA8(await b5bMb("cachedWait")); assert.equal(s.wrapper.arms, 0, b5bShow(s));
});
// Removed while asleep (child): the next record arrives, then 1 rejection, watching false, ARMED 0; the one after it
// needs drain() (1). armNoReset: watching true, ARMED 1.
const B5B_A8_ASLEEP = `
  const w = b5bWire("auto"), L = { capacity: 8, words: 1 }; let got = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { got++; } }), p = mb(w.a, L, { role: "producer", mode: "shared" });
  await b5bSleep(5); c.watch(); await b5bSleep(5);
  const RW = Atomics.waitAsync, armed = Atomics.load(hdr(w.sabs[0]), 72); Atomics.waitAsync = undefined;
  p.push([1], 0); await b5bSleep(10);
  const o = { armed, got, watching: c.watching, ARMED: Atomics.load(hdr(w.sabs[0]), 72), rejNow: rej };
  p.push([2], 0); await b5bSleep(10); o.after = got; o.drain = c.drain(); Atomics.waitAsync = RW; c.dispose(); p.dispose(); return o;`;
test("B5b A8: waitAsync removed while asleep: the next record arrives, 1 rejection, watching false, ARMED 0; drain() 1 (child)", B5B_T, () => {
  assert.deepEqual(b5bChildX(SRC, B5B_A8_ASLEEP), { armed: 1, got: 1, watching: false, ARMED: 0, rejNow: 1, after: 1, drain: 1, rej: 1 });
});
test("B5b A8 control: armNoReset -> watching true, ARMED 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("armNoReset"), B5B_A8_ASLEEP); assert.deepEqual([s.watching, s.ARMED], [true, 1], b5bShow(s));
});

// --- A9 Throwing onRecord (C10), 6 records, child ------------------------------------------------------------------
const B5B_A9 = `
  const L = { capacity: 8, words: 1 }, out = {};
  const lane = (kind, cm, pm, on) => { const w = b5bWire(kind), r = { w, got: [] }; r.c = mb(w.b, L, { role: "consumer", mode: cm, onRecord: (x, f) => on(r, x[f]) }); r.p = mb(w.a, L, { role: "producer", mode: pm }); return r; };
  const end = (r) => { try { r.c.dispose(); } catch (e) {} try { r.p.dispose(); } catch (e) {} if (r.p2) try { r.p2.dispose(); } catch (e) {} };
  const thrAt = (k) => (r, x) => { if (x === k && !r.thrown) { r.thrown = true; throw new Error("rec " + k); } r.got.push(x); };
  { // watched pass throws at record 3
    const r = lane("auto", "shared", "shared", thrAt(3)), r0 = rej; await b5bSleep(5);
    for (let i = 1; i <= 6; i++) r.p.push([i], 0); r.c.watch(); await b5bSleep(15);
    out.pass = { got: r.got.length, watching: r.c.watching, rej: rej - r0, waiters: waitersOf(r.w.sabs[0]), drain: r.c.drain() }; end(r); }
  { // drain() by hand throws on a watched, sleeping lane
    const r = lane("auto", "shared", "shared", thrAt(3)), r0 = rej; await b5bSleep(5); r.c.watch(); await b5bSleep(5);
    for (let i = 1; i <= 6; i++) r.p.push([i], 0); let err = null; try { r.c.drain(); } catch (e) { err = e.message; } await b5bSleep(15);
    out.hand = { err, got: r.got.length, watching: r.c.watching, rej: rej - r0, waiters: waitersOf(r.w.sabs[0]) }; end(r); }
  { // terminate() inside record 2, which throws, in a drain() by hand on a watched lane
    const on = (r, x) => { if (x === 2 && !r.thrown) { r.thrown = true; r.w.b.__lwMb.consumer.forEach((f) => f && f()); throw new Error("rec 2"); } r.got.push(x); };
    const r = lane("auto", "shared", "shared", on); await b5bSleep(5); r.c.watch(); await b5bSleep(5);
    for (let i = 1; i <= 6; i++) r.p.push([i], 0); let err = null; try { r.c.drain(); } catch (e) { err = e.message; } await b5bSleep(15);
    out.sealed = { err, got: r.got.length, drain: r.c.drain(), order: r.got.join() }; end(r); }
  for (const how of ["drain()", "watch()"]) { // P2 parked behind P1's 2 records, onRecord throws once
    const r = lane("sync", "auto", "shared", thrAt(1)); await b5bSleep(5); r.c.watch(); await b5bSleep(5);
    r.p.push([1], 0); r.p.push([2], 0); r.p.dispose(); r.p2 = mb(r.w.a, L, { role: "producer", mode: "shared" }); await b5bSleep(15);
    const o = { watching: r.c.watching, push: r.p2.push([3], 0) };
    if (how === "drain()") o.drain = r.c.drain(); else { r.c.watch(); await b5bSleep(15); }
    o.got = r.got.length; o.after = r.p2.push([4], 0); out[how] = o; end(r); }
  for (const how of ["pass", "drain()"]) { // C10's settle: auto, asleep on the SAB, the attaching ack not handled yet, one fallback record throws
    const r = lane("manual", "auto", "auto", thrAt(1)), r0 = rej; r.w.b.pump(); r.w.a.pump(1); r.c.watch(); await b5bSleep(5);
    const armed = Atomics.load(hdr(r.w.sabs[0]), 72), z = r.p.push([1], 0); r.w.b.pump(); let err = null;
    if (how === "drain()") { try { r.c.drain(); } catch (e) { err = e.message; } }
    await b5bSleep(10);
    out[how === "pass" ? "catchPass" : "catchHand"] = { armed, z, err, watching: r.c.watching, ARMED: Atomics.load(hdr(r.w.sabs[0]), 72), waiters: waitersOf(r.w.sabs[0]), rej: rej - r0 }; end(r); }
  return out;`;
const B5B_A9_REF = {
  pass: { got: 2, watching: false, rej: 1, waiters: 0, drain: 4 },
  hand: { err: "rec 3", got: 2, watching: false, rej: 0, waiters: 0 },
  sealed: { err: "rec 2", got: 1, drain: 5, order: "1,2,3,4,5,6" },
  "drain()": { watching: false, push: 1, drain: 2, got: 2, after: 0 },
  "watch()": { watching: false, push: 1, got: 2, after: 0 },
  catchPass: { armed: 1, z: 0, err: null, watching: false, ARMED: 0, waiters: 0, rej: 1 },
  catchHand: { armed: 1, z: 0, err: "rec 1", watching: false, ARMED: 0, waiters: 0, rej: 0 },
};
test("B5b A9: a throwing onRecord ends the watch: in a pass, in a drain() by hand, with terminate() inside, P2 parked, C10's settle (child)", B5B_T, () => {
  const s = b5bChildX(SRC, B5B_A9); delete s.rej; assert.deepEqual(s, B5B_A9_REF);
});
test("B5b A9 control: throwKeepsWatch -> watching true after a throw in a pass and in a drain() by hand (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("throwKeepsWatch"), B5B_A9); assert.deepEqual([s.pass.watching, s.hand.watching], [true, true], b5bShow(s));
});
test("B5b A9 control: noCatchSettle -> ARMED 1, 1 waiter after the fallback record's throw, in the pass and by hand (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("noCatchSettle"), B5B_A9);
  assert.deepEqual([s.catchPass.ARMED, s.catchPass.waiters, s.catchHand.ARMED, s.catchHand.waiters], [1, 1, 1, 1], b5bShow(s));
});

// --- A10 Throwing post, one leg per site and depth (C11), child ------------------------------------------------------
// HOW = 1: throws before sending; 2: after sending. Mutant values are for HOW 1 only.
const b5bA10a = (HOW) => `
  const w = b5bWire("manual"), L = { capacity: 4, words: 1 }, got = []; let n = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord(x, f) { got.push(x[f]); } }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
  w.pump(); c.watch(); await b5bSleep(3); let acc = 0;
  for (let i = 1; i <= 4; i++) if (p.push([i], 0) === 0) acc++; const full = p.push([9], 0);
  w.hook = (e, t) => (e === "C" && t === "lw:mb:ack" && n++ === 0 ? ${HOW} : 0);
  w.pump(); await b5bSleep(5); w.pump(); await b5bSleep(5);
  const next = p.push([5], 0); if (next === 0) acc++; w.pump(); await b5bSleep(5);
  const o = { full, watching: c.watching, next, delivered: got.length, accepted: acc, repeated: got.length - new Set(got).size }; c.dispose(); p.dispose(); return o;`;
test("B5b A10 (a): fbDrain's ack throws, transfer, CAP 4, window spent: watching true, 1 rejection, next push 0, 0 lost, 0 repeated (child)", B5B_T, () => {
  const ref = { full: 1, watching: true, next: 0, delivered: 5, accepted: 5, repeated: 0, rej: 1 };
  assert.deepEqual(b5bChildX(SRC, b5bA10a(1)), ref); assert.deepEqual(b5bChildX(SRC, b5bA10a(2)), ref);
});
test("B5b A10 (a) control: postEndsWatch -> watching false, push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("postEndsWatch"), b5bA10a(1)); assert.deepEqual([s.watching, s.next], [false, 1], b5bShow(s));
});
test("B5b A10 (a) control: noRetry -> push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("noRetry"), b5bA10a(1)); assert.equal(s.next, 1, b5bShow(s));
});
test("B5b A10 (a) control: noRecPoke -> 0 delivered, next push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("noRecPoke"), b5bA10a(1)); assert.deepEqual([s.delivered, s.next], [0, 1], b5bShow(s));
});
// (b) adopt()'s answer in drain()'s finally, P1 with 3 left: P2 push 0, 3 + n delivered.
const b5bA10b = (HOW) => `
  const w = b5bWire("sync"), L = { capacity: 8, words: 1 }, got = []; let n = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "auto", onRecord(x, f) { got.push(x[f]); } }), p = mb(w.a, L, { role: "producer", mode: "shared" });
  await b5bSleep(3); c.watch(); await b5bSleep(3);
  w.hook = (e, t, d) => (e === "C" && t === "lw:mb:ack" && d.gen === 2 && n++ === 0 ? ${HOW} : 0);
  for (let i = 1; i <= 3; i++) p.push([i], 0); p.dispose(); const p2 = mb(w.a, L, { role: "producer", mode: "shared" }); await b5bSleep(15);
  const push = p2.push([4], 0); let acc = 3 + (push === 0 ? 1 : 0); for (let i = 5; i <= 6; i++) if (p2.push([i], 0) === 0) acc++; await b5bSleep(10);
  const o = { attempts: n, push, delivered: got.length, accepted: acc, order: got.join() }; c.dispose(); p2.dispose(); return o;`;
test("B5b A10 (b): adopt()'s answer throws in drain()'s finally, P1 with 3 left: P2 push 0, 3 + n delivered (child)", B5B_T, () => {
  for (const how of [1, 2]) {
    const s = b5bChildX(SRC, b5bA10b(how)); delete s.rej; delete s.attempts;
    assert.deepEqual(s, { push: 0, delivered: 6, accepted: 6, order: "1,2,3,4,5,6" }, "HOW " + how);
  }
});
// (c) The answer inside the offer listener, P2 gen 2: push 0. pokeLate (both C7 schedules after serve()): push 1.
const b5bA10c = (HOW) => `
  const w = b5bWire("manual"), L = { capacity: 8, words: 1 }, got = []; let n = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "auto", onRecord(x, f) { got.push(x[f]); } }), p = mb(w.a, L, { role: "producer", mode: "shared" });
  w.pump(); c.watch(); await b5bSleep(3); p.push([1], 0); await b5bSleep(5); w.pump(); p.dispose(); w.pump(); await b5bSleep(3);
  const p2 = mb(w.a, L, { role: "producer", mode: "shared" });
  w.hook = (e, t, d) => (e === "C" && t === "lw:mb:ack" && d.gen === 2 && n++ === 0 ? ${HOW} : 0);
  let thrown = null; try { w.b.pump(); } catch (e) { thrown = e.message; }
  await b5bSleep(5); w.pump(); await b5bSleep(5); w.pump();
  const o = { thrown, got: got.length, push: p2.push([2], 0) }; c.dispose(); p2.dispose(); return o;`;
test("B5b A10 (c): the answer throws inside the offer listener, P2 gen 2: push 0 (child)", B5B_T, () => {
  assert.deepEqual(b5bChildX(SRC, b5bA10c(1)), { thrown: "post before", got: 1, push: 0, rej: 0 });
  assert.deepEqual(b5bChildX(SRC, b5bA10c(2)), { thrown: "post after", got: 1, push: 0, rej: 0 });
});
test("B5b A10 (c) control: pokeLate (both C7 schedules after serve()) -> push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("pokeLate"), b5bA10c(1)); assert.equal(s.push, 1, b5bShow(s));
});
// (d) The answer nested in fbDrain's ack post, a dispatch that swallows listener errors: P2 push 0, 0 lost; pokeLate
// push 1. "After sending": 4 of 4 delivered (P1's 1 + P2's 3); pokeLate 2 of 4, its push is 0 too.
const b5bA10d = (HOW) => `
  const w = b5bWire("sync"), L = { capacity: 8, words: 1 }, got = []; let n = 0, p2 = null, acc = 0; w.swallow = true;
  const c = mb(w.b, L, { role: "consumer", mode: "auto", onRecord(x, f) { got.push(x[f]); } }); let p = mb(w.a, L, { role: "producer", mode: "transfer" });
  c.watch(); await b5bSleep(3);
  w.hook = (e, t, d) => {
    if (e === "C" && t === "lw:mb:ack" && d.gen === 1 && !p2) { p.dispose(); p2 = mb(w.a, L, { role: "producer", mode: "auto" }); return 0; }
    return e === "C" && t === "lw:mb:ack" && d.gen === 2 && n++ === 0 ? ${HOW} : 0; };
  if (p.push([1], 0) === 0) acc++; await b5bSleep(10);
  const push = p2.push([2], 0); if (push === 0) acc++; for (let i = 3; i <= 4; i++) if (p2.push([i], 0) === 0) acc++; await b5bSleep(10);
  const o = { push, delivered: got.length, accepted: acc }; c.dispose(); p2.dispose(); return o;`;
test("B5b A10 (d): the answer nested in fbDrain's ack post throws (swallowing dispatch): P2 push 0, 0 lost; after sending 4 of 4 (child)", B5B_T, () => {
  const a = b5bChildX(SRC, b5bA10d(1)), b = b5bChildX(SRC, b5bA10d(2));
  assert.deepEqual([a.push, a.delivered - a.accepted], [0, 0], b5bShow(a)); assert.deepEqual([b.push, b.delivered, b.accepted], [0, 4, 4], b5bShow(b));
});
test("B5b A10 (d) control: pokeLate -> push 1 before sending; after sending fewer than 4 of 4 delivered (plan: 2), push 0 (child)", B5B_T, () => {
  const t = b5bText("pokeLate"), a = b5bChildX(t, b5bA10d(1)), b = b5bChildX(t, b5bA10d(2));
  assert.equal(a.push, 1, b5bShow(a)); assert.equal(b.push, 0, b5bShow(b)); assert.ok(b.delivered < b.accepted, b5bShow(b));
});
// (e) kill()'s nak with the consumer asleep (one SAB record read first): watching false, waiters 0; settleAfterPost 1.
// The nak needs an offer waiting at kill(): record 2 is written raw (TAIL, no notify), a raw gen-2 offer parks behind
// it, then a fallback record after the switch kills the lane from the rec listener (not from drain(), whose catch
// would settle too). The post throws before sending.
async function b5bA10e(mb) {
  const r = b5bRig(mb, "manual", "shared");
  try {
    r.w.pump(); r.c.watch(); await b5bSleep(5); r.put(); await b5bSleep(10);
    const sab = r.w.sabs[0], h = b5bHdr(sab), o = { read: r.got.length, armed: Atomics.load(h, ARMED) };
    new Int32Array(sab, 384, 8)[1] = 2; Atomics.store(h, TAIL, 2);
    const s2 = new SharedArrayBuffer(sab.byteLength), h2 = new Int32Array(s2); for (let k = 64; k < 96; k++) h2[k] = h[k]; h2[GEN] = 2;
    r.w.b.emit("lw:mb:sab", { id: r.c.id, gen: 2, sab: s2 });
    r.w.hook = (e, t) => (e === "C" && t === "lw:mb:nak" ? 1 : 0);
    try { r.w.b.emit("lw:mb:rec", { id: r.c.id, gen: 1, v: new Int32Array([9]) }); } catch (e) { o.thrown = e.message; }
    o.watching = r.c.watching; o.waiters = Atomics.notify(h, TAIL, Infinity); r.w.hook = null;
    return o;
  } finally { r.end(); }
}
test("B5b A10 (e): kill()'s nak throws, consumer asleep: watching false, waiters 0", B5B_T, async () => {
  assert.deepEqual(await b5bA10e(mailbox), { read: 1, armed: 1, thrown: "post before", watching: false, waiters: 0 });
});
test("B5b A10 (e) control: settleAfterPost -> 1 waiter", B5B_T, async () => {
  const s = await b5bA10e(await b5bMb("settleAfterPost")); assert.equal(s.waiters, 1, b5bShow(s));
});
// (f) Bounded retries (the hook throws on every consumer ack up to BOUND 1000; `attempts` counts every ack post).
// `until` names the leg whose count a control reads: it sleeps 20 ms, waits for the count to pass BOUND (30 s deadline),
// then 20 ms more for an attempt too many. armOnHead and failArmNoState retry through one waitAsync task each: ci runners
// got 161 to 987 in 20 ms. retryAlways needs no wait: it loops in microtasks, so no timer fires before its last attempt.
const b5bA10f = (until) => `
  const L = { capacity: 4, words: 1 }, out = {}, BOUND = 1000;
  const settle = async (leg, r) => { await b5bSleep(20); if (leg !== ${JSON.stringify(until)}) return; const t0 = Date.now(); while (r.n <= BOUND && Date.now() - t0 < 30000) await b5bSleep(1); await b5bSleep(20); };
  const lane = (kind, cm, pm) => { const w = b5bWire(kind), r = { w, n: 0, got: [] }; r.c = mb(w.b, L, { role: "consumer", mode: cm, onRecord: (x, f) => r.got.push(x[f]) }); r.p = mb(w.a, L, { role: "producer", mode: pm }); r.throwing = (k) => { w.hook = (e, t) => (e === "C" && t === "lw:mb:ack" ? (++r.n <= k ? 1 : 0) : 0); }; return r; };
  const end = (r) => { r.w.hook = null; try { r.c.dispose(); } catch (e) {} try { r.p.dispose(); } catch (e) {} };
  { // 1 fallback record, transfer: 2 attempts, watching true; a second record: 3
    const r = lane("sync", "transfer", "transfer"); r.c.watch(); await b5bSleep(3); r.throwing(BOUND);
    r.p.push([1], 0); await b5bSleep(20); const one = r.n; r.p.push([2], 0); await b5bSleep(20);
    out.fb = { one, two: r.n, watching: r.c.watching }; end(r); }
  { // a SAB record as the event: auto lane, 1 fallback record before the attach, then one SAB record: 3
    const r = lane("manual", "auto", "auto"); r.w.b.pump(); r.w.a.pump(1); r.c.watch(); await b5bSleep(3); r.throwing(BOUND);
    r.p.push([1], 0); r.w.b.pump(); await b5bSleep(20); const one = r.n; r.w.a.pump(); const att = r.p.attached, z = r.p.push([2], 0); await settle("sab", r);
    out.sab = { one, att, z, two: r.n, watching: r.c.watching }; end(r); }
  { // SAB lane, one fallback record whose ack is owed, P1 disposed: 2
    const r = lane("manual", "auto", "auto"); r.w.b.pump(); r.w.a.pump(1); r.c.watch(); await b5bSleep(3); r.throwing(BOUND);
    r.p.push([1], 0); r.w.a.pump(); const att = r.p.attached; r.p.dispose(); await b5bSleep(5); r.w.b.pump(); await settle("ended", r);
    out.ended = { att, n: r.n }; end(r); }
  { // 3 failures, watch() after the second: 4 attempts, push 0
    const r = lane("manual", "transfer", "transfer"); r.w.pump(); r.c.watch(); await b5bSleep(3);
    for (let i = 1; i <= 4; i++) r.p.push([i], 0); r.throwing(3); r.w.b.pump(); await b5bSleep(10); const two = r.n;
    r.c.watch(); await b5bSleep(10); r.w.pump(); await b5bSleep(5);
    out.rewatch = { two, n: r.n, push: r.p.push([5], 0) }; end(r); }
  for (const how of ["watch()", "drain()"]) { // stall (Q-W9): CAP 4, transfer, window spent, two failures
    const r = lane("manual", "transfer", "transfer"); r.w.pump(); r.c.watch(); await b5bSleep(3);
    for (let i = 1; i <= 4; i++) r.p.push([i], 0); r.throwing(2); r.w.b.pump(); await b5bSleep(10); r.w.pump();
    const o = { n: r.n, push: r.p.push([5], 0) }; await b5bTick(); r.w.pump(); o.later = r.p.push([5], 0);
    if (how === "watch()") o.ret = r.c.watch(); else o.ret = r.c.drain(); await b5bSleep(10); r.w.pump(); await b5bSleep(5);
    o.after = r.p.push([5], 0); for (let i = 6; i <= 8; i++) r.p.push([i], 0); r.w.pump(); await b5bSleep(10); r.w.pump(); await b5bSleep(5);
    o.order = r.got.join(); o.watching = r.c.watching; out[how] = o; end(r); }
  return out;`;
const B5B_A10F = b5bA10f("");
const B5B_A10F_REF = {
  fb: { one: 2, two: 3, watching: true }, sab: { one: 2, att: true, z: 0, two: 3, watching: true }, ended: { att: true, n: 2 },
  rewatch: { two: 2, n: 4, push: 0 },
  "watch()": { n: 2, push: 1, later: 1, ret: true, after: 0, order: "1,2,3,4,5,6,7,8", watching: true },
  "drain()": { n: 2, push: 1, later: 1, ret: 0, after: 0, order: "1,2,3,4,5,6,7,8", watching: true },
};
test("B5b A10 (f): a post() that keeps throwing: 2 attempts per event, 3 with a second (fallback or SAB), 2 with STATE 1; watch() restores one retry; the stall and its repair (child)", B5B_T, () => {
  const s = b5bChildX(SRC, B5B_A10F); delete s.rej; assert.deepEqual(s, B5B_A10F_REF);
});
test("B5b A10 (f) control: retryAlways -> 1001 attempts on one fallback record (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("retryAlways"), B5B_A10F); assert.equal(s.fb.one, 1001, b5bShow(s.fb));
});
test("B5b A10 (f) control: armOnHead -> 1001 attempts with a SAB record as the event (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("armOnHead"), b5bA10f("sab")); assert.equal(s.sab.two, 1001, b5bShow(s.sab));
});
test("B5b A10 (f) control: failArmNoState -> 1001 attempts after P1 ended (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("failArmNoState"), b5bA10f("ended")); assert.equal(s.ended.n, 1001, b5bShow(s.ended));
});
test("B5b A10 (f) control: watchKeepsSpent -> 3 attempts, push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("watchKeepsSpent"), B5B_A10F); assert.deepEqual([s.rewatch.n, s.rewatch.push], [3, 1], b5bShow(s.rewatch));
});
test("B5b A10 (f) control: watchNoPass (watch() on a watching lane schedules nothing) -> the stall stays: push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("watchNoPass"), B5B_A10F); assert.equal(s["watch()"].after, 1, b5bShow(s["watch()"]));
});

// --- A13 kill() --------------------------------------------------------------------------------------------------------
// A fallback record after the switch (one SAB record read first) kills a sleeping lane: waiters 0, watching false.
// killNoSettle: 1, counted while the consumer's bye is still queued (manual wire).
async function b5bA13(mb) {
  const r = b5bRig(mb, "manual", "shared");
  try {
    r.w.pump(); r.c.watch(); await b5bSleep(5); r.put(); await b5bSleep(10);
    const h = b5bHdr(r.w.sabs[0]), o = { read: r.got.length, armed: Atomics.load(h, ARMED) };
    r.w.b.emit("lw:mb:rec", { id: r.c.id, gen: 1, v: new Int32Array([9]) });
    o.bye = r.w.a.q.filter((m) => m[0] === "lw:mb:bye").length; o.watching = r.c.watching; o.attached = r.c.attached; o.waiters = Atomics.notify(h, TAIL, Infinity);
    return o;
  } finally { r.end(); }
}
test("B5b A13: a fallback record after the switch kills a sleeping lane: waiters 0, watching false (bye still queued)", B5B_T, async () => {
  assert.deepEqual(await b5bA13(mailbox), { read: 1, armed: 1, bye: 1, watching: false, attached: false, waiters: 0 });
});
test("B5b A13 control: killNoSettle -> 1 waiter while the bye is queued", B5B_T, async () => {
  const s = await b5bA13(await b5bMb("killNoSettle")); assert.equal(s.waiters, 1, b5bShow(s));
});

// --- A11 Dead producer, real worker (C13; .handoff/b5/b5b/dead.mjs = port3e/rb/a11.mjs) --------------------------------
// The producer runs on a real worker_threads thread behind a real WorkerHandle (defineWorker().spawn(), with the
// browser Worker / Blob / URL shimmed onto worker_threads in the child, as dead.mjs does), and exits with no teardown.
// Leg "exit": 5 records: after 200 ms delivered 5, watching true, ARMED 1, waiters 1. Leg "raw": record 6 and TAIL
// written raw, no notify, then exit, once the main thread has the 5 records and sleeps: delivered 5; then drain() 1 and watching stays true, or handle.terminate()
// delivers 6, watching false, waiters 0. Control sealNeither (both seal wakes removed): terminate() -> 5, waiters 1.
async function b5bA11Body(mailbox, defineWorker) {
  const { Worker: NW } = await import("node:worker_threads");
  const sleep = async (ms) => { await new Promise((r) => setTimeout(r, ms)); for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); }, until = async (done, ms) => { const t0 = Date.now(); while (!done() && Date.now() - t0 < ms) await new Promise((r) => setImmediate(r)); }, hdr = (s) => new Int32Array(s, 0, 96), out = {};
  const src = new Map(); let un = 0, last = null;
  globalThis.Blob = class { constructor(p) { this.s = p.join(""); } };
  URL.createObjectURL = (b) => { const u = "blob:a11/" + ++un; src.set(u, b.s); return u; }; URL.revokeObjectURL = () => {};
  const PRE = "const { parentPort } = require(\"node:worker_threads\"); let H = null; const self = { postMessage(d, t) { if (d && d.d && d.d.sab) globalThis.__sab = d.d.sab; parentPort.postMessage(d, t); }, close() {}, get onmessage() { return H; }, set onmessage(f) { if (!H) parentPort.on(\"message\", (data) => H({ data })); H = f; } }; globalThis.__exit = () => process.exit(0); new Function(\"self\", SRC)(self);";
  globalThis.Worker = class {
    constructor(u) { this.onmessage = null; this.onerror = null; this.w = new NW(PRE.replace("SRC", () => JSON.stringify(src.get(u))), { eval: true, execArgv: [] });
      this.dead = new Promise((r) => this.w.on("exit", r)); this.w.on("message", (data) => { if (data && data.d && data.d.sab) this.sab = data.d.sab; if (this.onmessage) this.onmessage({ data }); }); last = this; }
    postMessage(d, t) { this.w.postMessage(d, t); } terminate() { return this.w.terminate(); } };
  for (const [leg, raw, then] of [["exit", false, "count"], ["drain", true, "drain()"], ["terminate", true, "terminate()"]]) {
    const got = [];
    const h = defineWorker((ctx) => { let p = null, n = 0; ctx.on("make", () => { p = ctx.mailbox({ capacity: 8, words: 1 }, { role: "producer", mode: "shared" }); });
      ctx.on("go", () => { for (let i = 0; i < 5; i++) ctx.post("code", p.push([++n], 0)); });
      ctx.on("end", (m) => { if (m.raw) { new Int32Array(globalThis.__sab, 384, 8)[5] = 6; Atomics.store(new Int32Array(globalThis.__sab, 0, 96), 32, 6); } globalThis.__exit(); }); }).spawn();
    let codes = ""; h.on("code", (c) => { codes += c; }); const T = last;
    const c = mailbox(h, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord: (x, f) => got.push(x[f]) });
    c.watch(); h.post("make", 0); await until(() => c.attached, 8000);
    h.post("go", 0); await until(() => got.length === 5 && codes.length === 5 && Atomics.load(hdr(T.sab), 72) === 1, 8000);
    let dead = false; T.dead.then(() => { dead = true; }); h.post("end", { raw }); await until(() => dead, 8000); await sleep(200);
    const o = { codes, delivered: got.length, watching: c.watching, ARMED: hdr(T.sab)[72] };
    if (then === "count") o.waiters = Atomics.notify(hdr(T.sab), 32, Infinity);
    else if (then === "drain()") { o.drain = c.drain(); await sleep(20); o.then = { watching: c.watching }; }
    else { h.terminate(); await sleep(20); o.then = { delivered: got.length, watching: c.watching, waiters: Atomics.notify(hdr(T.sab), 32, Infinity) }; }
    out[leg] = o; c.dispose(); h.terminate();
  }
  return out;
}
const B5B_A11 = "return await (" + b5bA11Body.toString() + ")(mb, defineWorker);";
test("B5b A11: a producer thread that dies with no teardown, behind a real WorkerHandle: asleep; drain() 1 keeps watching; terminate() delivers 6 (child)", B5B_T, () => {
  const s = b5bChildX(SRC, B5B_A11);
  assert.deepEqual(s, {
    exit: { codes: "00000", delivered: 5, watching: true, ARMED: 1, waiters: 1 },
    drain: { codes: "00000", delivered: 5, watching: true, ARMED: 1, drain: 1, then: { watching: true } },
    terminate: { codes: "00000", delivered: 5, watching: true, ARMED: 1, then: { delivered: 6, watching: false, waiters: 0 } }, rej: 0 });
});
test("B5b A11 control: sealNeither (seal() without settle() and poke()) -> terminate() leaves 5 delivered, 1 waiter (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("sealNeither"), B5B_A11); assert.deepEqual([s.terminate.then.delivered, s.terminate.then.waiters], [5, 1], b5bShow(s.terminate));
});

// --- A12 Retention and GC (child with --expose-gc, three settles, LEDGER D6) -----------------------------------------
// 256 lanes each ended by unwatch(), dispose(), terminate() or producer end: waiters 0 (while the end's messages are
// still queued, and after they arrived) and tracker.size() 0, tracking each lane's onRecord function (the engine does
// not hold the consumer object: tracking that one reads 0 even with 256 lanes asleep). Controls: disposeNoSettle >= 1
// waiter while its bye is queued; a lane dropped while asleep stays tracked (>= 1). 20,000 messages in 200 bursts
// through watch(): <= 8.00 B retained per message, 0 major GCs; control: an onRecord that keeps one object per message
// fails the 8 B line.
async function b5bA12Body(mb, b5bWire, LEAK, GCP, ends, steadyRuns) {
  const { createLeakTracker } = await import(LEAK), { GcProfiler } = await import(GCP);
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms)), NOOP = function () {}, out = {};
  const settle = async () => { for (let i = 0; i < 3; i++) { globalThis.gc(); await sleep(25); } };
  const W = (s) => Atomics.notify(new Int32Array(s, 0, 96), 32, Infinity);
  for (const end of ends) {
    const N = 256, tr = createLeakTracker({ name: "a12", onLeak() {}, onWarning() {} }); let queued = 0, arrived = 0;
    await (async () => { for (let i = 0; i < N; i++) {
      const w = b5bWire("manual"), L = { capacity: 8, words: 1 }, on = (x, o) => x[o + i * 0];
      const c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord: on }), p = mb(w.a, L, { role: "producer", mode: "shared" });
      w.pump(); c.watch(); await 0; await 0; await 0; tr.track(on, NOOP, "lane");
      if (end === "unwatch()") c.unwatch(); else if (end === "dispose()") c.dispose(); else if (end === "terminate()") w.b.__lwMb.consumer.forEach((f) => f && f()); else if (end === "producer ends") p.dispose();
      if (end !== "dropped asleep") { queued += W(w.sabs[0]); w.pump(); arrived += W(w.sabs[0]); }
    } })();
    await sleep(20); await settle(); out[end] = { queued, arrived, tracked: tr.size() };
  }
  for (const [mode, keep] of steadyRuns) {
    const w = b5bWire("sync"), L = { capacity: 256, words: 1 }, kept = []; let got = 0;
    const c = mb(w.b, L, { role: "consumer", mode, onRecord: keep ? (x, o) => { got++; kept.push({ v: x[o] }); } : () => { got++; } }), p = mb(w.a, L, { role: "producer", mode }), s = new Int32Array(1);
    c.watch(); await sleep(5);
    const run = async (bursts) => { for (let b = 0; b < bursts; b++) { for (let i = 0; i < 100; i++) { s[0] = i; if (p.push(s, 0) !== 0) throw new Error("FULL"); } let g = 0; while (c.pending !== 0 && g++ < 1000) await new Promise((r) => setImmediate(r)); w.posts.length = 0; } };
    await run(60); await settle();
    const gc = new GcProfiler().start(), h0 = process.memoryUsage().heapUsed, g0 = got; await run(200); await sleep(50); const sm = gc.summary(); gc.stop(); w.posts.length = 0; await settle();
    out[mode + (keep ? " keep" : "")] = { messages: got - g0, perMsg: (process.memoryUsage().heapUsed - h0) / (got - g0), majors: sm.gc.major };
    c.dispose(); p.dispose();
  }
  return out;
}
const b5bA12 = (text, ends, runs) => b5bChildX(text, "return await (" + b5bA12Body.toString() + ")(mb, b5bWire, LEAK, GCP, " + JSON.stringify(ends) + ", " + JSON.stringify(runs) + ");", ["--expose-gc"]);
test("B5b A12: 256 lanes x 4 ends: waiters 0, onRecord tracker.size() 0; 20,000 messages through watch(): <= 8 B per message, 0 majors (child, --expose-gc)", B5B_T, (t) => {
  const s = b5bA12(SRC, ["unwatch()", "dispose()", "terminate()", "producer ends"], [["shared", false], ["transfer", false]]);
  for (const e of ["unwatch()", "dispose()", "terminate()", "producer ends"]) assert.deepEqual(s[e], { queued: 0, arrived: 0, tracked: 0 }, e + " " + b5bShow(s));
  for (const m of ["shared", "transfer"]) t.diagnostic("A12 " + m + ": " + s[m].perMsg.toFixed(3) + " B retained per message over " + s[m].messages + " messages, " + s[m].majors + " major GCs");
  for (const m of ["shared", "transfer"]) { const x = s[m]; assert.equal(x.messages, 20000, b5bShow(x)); assert.ok(x.perMsg <= 8, m + " " + b5bShow(x)); assert.equal(x.majors, 0, m + " " + b5bShow(x)); }
});
test("B5b A12 control: a lane dropped while asleep stays tracked; an onRecord that keeps one object per message fails 8 B (child, --expose-gc)", B5B_T, () => {
  const s = b5bA12(SRC, ["dropped asleep"], [["shared", true]]);
  assert.ok(s["dropped asleep"].tracked >= 1, b5bShow(s)); assert.ok(s["shared keep"].perMsg > 8, b5bShow(s));
});
test("B5b A12 control: disposeNoSettle -> >= 1 waiter while the bye is queued, 0 once it arrived (child, --expose-gc)", B5B_T, () => {
  const s = b5bA12(b5bText("disposeNoSettle"), ["dispose()"], []);
  assert.ok(s["dispose()"].queued >= 1, b5bShow(s)); assert.equal(s["dispose()"].arrived, 0, b5bShow(s));
});

// --- A5 leftovers of H1 ------------------------------------------------------------------------------------------------
// (i) port3e/rb/q1.mjs: unwatch(), an event, watch() inside one pass, five schedules: all delivered, judged before any
// later push. Control pokeStrict (poke() tests `watching` alone): 1 of 2, 3, 4, 3, 4. (Ported legs, q1's wire = b5bWire.)
async function b5bQ1Body(mb, wire, sleep, tick) {
  const mkp = (r, mode) => { r.p = mb(r.w.a, r.L, { role: "producer", mode }); return r.p; };
  const put = (r) => { const z = r.p.push([r.n + 1], 0); if (z === 0) r.n++; return z; };
  const how = (c, ev) => { c.unwatch(); ev(); c.watch(); }; how.split = (c, ev) => { c.unwatch(); ev(); };
  async function offerLeg(where, m1) {
    const r = { w: wire("sync"), L: { capacity: 8, words: 1 }, n: 0, got: [] }; let arm = true; const swap = () => { r.p.dispose(); mkp(r, "auto"); };
    const c = mb(r.w.b, r.L, { role: "consumer", mode: "auto", onRecord: (v, o) => { r.got.push(v[o]); if (!arm) return; if (where === "onRecord") { arm = false; how(c, swap); } else if (where === "answer") { arm = false; how.split(c, swap); } } }); mkp(r, m1);
    r.w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack" && where === "ack" && arm && r.got.length > 0) { arm = false; how(c, swap); } else if (e === "C" && t === "lw:mb:ack" && where === "answer" && !arm && !c.watching) c.watch(); return 0; };
    c.watch(); await tick(); await tick(); put(r); await sleep(10); put(r); await sleep(5); put(r); put(r); await sleep(10); return { c, at: r.got.length + " of " + r.n };
  }
  const legs = [
    async () => { const r = { w: wire("sync"), L: { capacity: 8, words: 1 }, n: 0, got: [] }, c = mb(r.w.b, r.L, { role: "consumer", mode: "transfer", onRecord: (v, o) => r.got.push(v[o]) }); mkp(r, "transfer"); c.watch(); await tick();
      let once = true; r.w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack" && once) { once = false; how(c, () => put(r)); } return 0; }; put(r); await sleep(10); return { c, at: r.got.length + " of " + r.n }; },
    async () => { const r = { w: wire("manual"), L: { capacity: 8, words: 1 }, n: 0, got: [] }, c = mb(r.w.b, r.L, { role: "consumer", mode: "auto", onRecord: (v, o) => r.got.push(v[o]) }); mkp(r, "auto");
      r.w.b.pump(); r.w.a.pump(1); put(r); put(r); r.w.a.pump(); put(r); const recs = r.w.b.q.splice(0).filter((m) => m[0] === "lw:mb:rec"); c.watch(); await sleep(3);
      let once = true; r.w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack" && once) { once = false; how(c, () => r.w.b.emit(recs[1][0], recs[1][1])); } return 0; }; r.w.b.emit(recs[0][0], recs[0][1]); await sleep(10); return { c, at: r.got.length + " of " + r.n }; },
    async () => offerLeg("ack", "transfer"),
    async () => { const r = { w: wire("manual"), L: { capacity: 8, words: 1 }, n: 0, got: [] }; let once = true, off = null; mkp(r, "auto"); r.w.b.q.length = 0;
      const c = mb(r.w.b, r.L, { role: "consumer", mode: "auto", onRecord: (v, o) => { r.got.push(v[o]); if (once) { once = false; how(c, () => r.w.b.emit(off[0], off[1])); } } });
      r.w.a.pump(); off = r.w.b.q.shift(); put(r); c.watch(); r.w.b.pump(); await sleep(10); r.w.pump(); await sleep(10); put(r); put(r); await sleep(10); return { c, at: r.got.length + " of " + r.n }; },
    async () => offerLeg("answer", "shared"),
  ];
  const at = [];
  for (const leg of legs) { const x = await leg(); at.push(x.at); try { x.c.dispose(); } catch (e) { /* end of leg */ } }
  return { at };
}
const B5B_Q1 = "return await (" + b5bQ1Body.toString() + ")(mb, b5bWire, b5bSleep, b5bTick);";
test("B5b A5: unwatch(), an event, watch() inside one pass, q1's five schedules: all delivered (child)", B5B_T, () => {
  assert.deepEqual(b5bChildX(SRC, B5B_Q1).at, ["2 of 2", "3 of 3", "4 of 4", "3 of 3", "4 of 4"]);
});
test("B5b A5 control: pokeStrict (poke() tests `watching` alone) -> 1 of 2, 3, 4, 3, 4 (child)", B5B_T, () => {
  assert.deepEqual(b5bChildX(b5bText("pokeStrict"), B5B_Q1).at, ["1 of 2", "1 of 3", "1 of 4", "1 of 3", "1 of 4"]);
});
// (ii) watch(), or unwatch() + watch(), in onRecord for every record; one thread, onRecord pushes the next, 200 times,
// both wakes: 200 delivered, setImmediate turns before the last > 0 (ref 199 / 198). pokeInPass (watch() always pokes):
// 0 turns under both wakes. Same rig as H1's b5bA5fair, plus the call in onRecord.
async function b5bA5re(mb, atOnce, re) {
  const unwake = b5bWake(atOnce), w = b5bWire("sync"), L = { capacity: 64, words: 1 }; let got = 0, turns = 0, last = -1, on = true, p = null, c = null;
  try {
    c = mb(w.b, L, { role: "consumer", mode: "shared", onRecord() { last = turns; if (re) c.unwatch(); c.watch(); if (++got < 200) p.push([1], 0); } });
    p = mb(w.a, L, { role: "producer", mode: "shared" });
    c.watch(); await b5bTick();
    const im = () => { turns++; if (on) setImmediate(im); }; setImmediate(im);
    p.push([1], 0); await b5bUntil(() => got >= 200, 30000); await b5bSleep(20); on = false;
    return { got, turns: last };
  } finally { on = false; if (c) c.dispose(); if (p) p.dispose(); unwake(); }
}
test("B5b A5: watch() / unwatch() + watch() in onRecord, one thread, both wakes: 200 delivered, setImmediate turns > 0", B5B_T, async () => {
  for (const atOnce of [false, true]) for (const re of [false, true]) {
    const s = await b5bA5re(mailbox, atOnce, re); assert.equal(s.got, 200, b5bShow([atOnce, re, s])); assert.ok(s.turns > 0, b5bShow([atOnce, re, s]));
  }
});
test("B5b A5 control: pokeInPass (watch() always pokes) -> 0 turns under both wakes", B5B_T, async () => {
  const mb = await b5bMb("pokeInPass");
  for (const atOnce of [false, true]) { const s = await b5bA5re(mb, atOnce, true); assert.equal(s.turns, 0, b5bShow([atOnce, s])); assert.equal(s.got, 200, b5bShow([atOnce, s])); }
});

// --- F17 (RULINGS-w4.md Q-I1): the fixed drain()'s HEAD release store -------------------------------------------------
// Atomics.store hooked on the lane's SAB at index HEAD: a drain of 3 stores 1, 2, 3. plainHeadStore (`hv[0] = h;`): none.
async function b5bF17(mb) {
  const r = b5bRig(mb, "sync", "shared"), RS = Atomics.store, heads = [];
  try {
    await b5bSleep(3); r.put(); r.put(); r.put(); const sab = r.w.sabs[0];
    Atomics.store = function (a, i, x) { if (i === HEAD && a.buffer === sab) heads.push(x); return RS.call(Atomics, a, i, x); };
    const n = r.c.drain(); Atomics.store = RS;
    return { n, heads, got: r.got.join(), HEAD: Atomics.load(b5bHdr(sab), HEAD) };
  } finally { Atomics.store = RS; r.end(); }
}
test("B5b F17: the fixed drain() releases HEAD with Atomics.store: a drain of 3 stores 1, 2, 3", B5B_T, async () => {
  assert.deepEqual(await b5bF17(mailbox), { n: 3, heads: [1, 2, 3], got: "1,2,3", HEAD: 3 });
});
test("B5b F17 control: plainHeadStore (`hv[0] = h;`) -> no HEAD store through Atomics", B5B_T, async () => {
  const s = await b5bF17(await b5bMb("plainHeadStore")); assert.deepEqual(s.heads, [], b5bShow(s));
});

// =====================================================================================================================
// B5b R1 fixes (wave 5, lane L): the gates B5b Review 1 found missing. Expected values are the plan's (C1, C8, C10,
// C11, RISK B3b-2, A9, A10), derived by hand from those rules (each block says how); a control runs the SAME gate on a
// mutant spliced from this Worker.js (B5B_MUT, extended below; G0 checks every anchor matches once) and must fail it
// by behaviour.
// =====================================================================================================================
Object.assign(B5B_MUT, {
  wakeValueOpen: [["  if (wake !== \"auto\" && wake !== \"manual\") throw new Error(P + \" options.wake must be 'auto' or 'manual'\");\n", ""]],
  wakeProducerOpen: [["  if (role === \"producer\" && options.wake !== undefined) throw new Error(P + \" options.wake is consumer-only\");\n", ""]],
  postingNoClear: [["    if (cg === g) acked = fbHead;\n    posting = false;\n", "    if (cg === g) acked = fbHead;\n"]],
  postingSticky: [["if (posting) posting = false;", "if (posting) {}"]],
  noSpentReset: [["      }\n    }\n    spent = false;\n    if (!watching) return;", "      }\n    }\n    if (!watching) return;"]],
  noFailArm: [["\n        else if (pv !== null && !sealed && i32 === hv && wv === null && st === 0) { var tt = Atomics.load(hv, 32); arm(hv, tt); }", ""]],
  watchDeadOpen: [["if (dead || sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;", "if (sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;"]],
  watchSealedOpen: [["if (dead || sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;", "if (dead || !canWait || typeof Atomics.waitAsync !== \"function\") return false;"]],
  disposeKeepsWatching: [["took = pv !== null || fbTail !== 0;\n      watching = false; settle();", "took = pv !== null || fbTail !== 0;\n      settle();"]],
  disposeSettleLate: [["took = pv !== null || fbTail !== 0;\n      watching = false; settle();", "took = pv !== null || fbTail !== 0;\n      watching = false;"],
    ["      offAll(os, orr, null, null, true);", "      settle();\n      offAll(os, orr, null, null, true);"]],
});

// --- 1. wake validation (C1) -----------------------------------------------------------------------------------------
// C1: any `wake` other than "auto" / "manual" throws; `wake` on a producer throws, like onRecord; "manual" is accepted
// and watch() then returns false (C14). wakeValueOpen (no value check): all three construct. wakeProducerOpen: the
// producer constructs.
function b5bR1Wake(mb) {
  const L = { capacity: 8, words: 1 }, out = {};
  const mk = (end, o) => { try { const x = mb(end, L, o); x.dispose(); return "ok"; } catch (e) { return e.message; } };
  for (const [k, v] of [["Manual", "Manual"], ["null", null], ["1", 1]]) out[k] = mk(b5bWire("sync").b, { role: "consumer", mode: "shared", wake: v, onRecord() {} });
  out.producer = mk(b5bWire("sync").a, { role: "producer", mode: "shared", wake: "auto" });
  const w = b5bWire("sync"), c = mb(w.b, L, { role: "consumer", mode: "shared", wake: "manual", onRecord() {} });
  out.manual = { watch: c.watch(), watching: c.watching }; c.dispose();
  return out;
}
test("B5b R1 1: wake \"Manual\" / null / 1 on a consumer throws; wake on a producer throws; \"manual\" is accepted, watch() false", B5B_T, () => {
  const s = b5bR1Wake(mailbox);
  for (const k of ["Manual", "null", "1"]) assert.match(s[k], /options\.wake must be 'auto' or 'manual'/, k + " " + b5bShow(s));
  assert.match(s.producer, /options\.wake is consumer-only/, b5bShow(s));
  assert.deepEqual(s.manual, { watch: false, watching: false });
});
test("B5b R1 1 control: wakeValueOpen (line 708's check dropped) -> \"Manual\", null and 1 all construct", B5B_T, async () => {
  const s = b5bR1Wake(await b5bMb("wakeValueOpen")); assert.deepEqual([s.Manual, s.null, s["1"]], ["ok", "ok", "ok"], b5bShow(s));
});
test("B5b R1 1 control: wakeProducerOpen (line 709's check dropped) -> a producer with wake \"auto\" constructs", B5B_T, async () => {
  const s = b5bR1Wake(await b5bMb("wakeProducerOpen")); assert.equal(s.producer, "ok", b5bShow(s));
});

// --- 2. The posting flag is cleared (C10 / C11), child ---------------------------------------------------------------
// C11: fbDrain() sets the flag before its ack post and clears it after; drain()'s catch reads and clears it; a throw
// with the flag set is a post throw, any other is onRecord's, which ends the watch (C10). So:
// transfer: record 1 delivered, its ack posts fine (1 ack); onRecord throws on record 2 in a watched pass -> watching
//   false, 1 rejection, the record stays (drain() 1). postingNoClear (the clear after a good post deleted): the throw
//   reads as a post throw -> watching true.
// shared: record 1 a fallback record (ack fine, consumer asleep after it, ARMED 1), record 2 a SAB record that throws
//   in the pass onWake runs -> watching false, ARMED 0, waiters 0, 1 rejection. postingNoClear: watching true, and the
//   retry pass arms again (ARMED 1, 1 waiter).
// b1: the first ack post throws before sending, with record 4 arriving inside it; the retry pass then runs onRecord(4),
//   which throws -> watching false, 2 rejections, 1 attempt, then drain() 1. postingSticky (the catch leaves the flag
//   set): watching true. (A retry that posts fine clears the flag itself, so the onRecord throw must come first.)
// b2: two ack failures (the retry spent), then record 5 throws in its pass -> watching false, 3 rejections.
//   postingSticky: watching true.
const B5B_R1_POST = `
  const L = { capacity: 8, words: 1 }, out = {};
  const acks = (w) => w.posts.filter((m) => m[0] === "C" && m[1] === "lw:mb:ack").length;
  const thrAt = (k, got, st) => (x, f) => { const v = x[f]; if (v === k && !st.t) { st.t = true; throw new Error("rec " + k); } got.push(v); };
  { const w = b5bWire("sync"), got = [], st = {}, on = thrAt(2, got, st);
    const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord: on }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
    c.watch(); await b5bSleep(3); const r0 = rej, a0 = acks(w);
    p.push([1], 0); await b5bSleep(10);
    const o = { one: { got: got.length, acks: acks(w) - a0, rej: rej - r0, watching: c.watching } };
    p.push([2], 0); await b5bSleep(10);
    o.got = got.length; o.watching = c.watching; o.rej = rej - r0; o.drain = c.drain(); out.transfer = o; c.dispose(); p.dispose(); }
  { const w = b5bWire("manual"), got = [], st = {}, on = thrAt(2, got, st);
    const c = mb(w.b, L, { role: "consumer", mode: "auto", onRecord: on }), p = mb(w.a, L, { role: "producer", mode: "auto" });
    w.b.pump(); w.a.pump(1); c.watch(); await b5bSleep(3); const r0 = rej, a0 = acks(w);
    const z1 = p.push([1], 0); w.b.pump(); await b5bSleep(10);
    const sab = w.sabs[0], o = { z1, one: { got: got.length, acks: acks(w) - a0, ARMED: Atomics.load(hdr(sab), 72) } };
    w.a.pump(); o.att = p.attached; o.z2 = p.push([2], 0); await b5bSleep(10);
    o.got = got.length; o.watching = c.watching; o.ARMED = Atomics.load(hdr(sab), 72); o.waiters = waitersOf(sab); o.rej = rej - r0; out.shared = o; c.dispose(); p.dispose(); }
  { const w = b5bWire("manual"), L4 = { capacity: 4, words: 1 }, got = [], st = {}, on = thrAt(4, got, st); let n = 0;
    const c = mb(w.b, L4, { role: "consumer", mode: "transfer", onRecord: on }), p = mb(w.a, L4, { role: "producer", mode: "transfer" });
    w.pump(); c.watch(); await b5bSleep(3); const r0 = rej;
    for (let i = 1; i <= 3; i++) p.push([i], 0);
    w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack" && n++ === 0) { p.push([4], 0); w.b.pump(); return 1; } return 0; };
    w.b.pump(); await b5bSleep(10);
    const o = { attempts: n, got: got.join(), watching: c.watching, rej: rej - r0 }; o.drain = c.drain(); o.after = got.join();
    out.b1 = o; w.hook = null; c.dispose(); p.dispose(); }
  { const w = b5bWire("manual"), got = [], st = {}, on = thrAt(5, got, st); let n = 0;
    const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord: on }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
    w.pump(); c.watch(); await b5bSleep(3); const r0 = rej;
    for (let i = 1; i <= 4; i++) p.push([i], 0);
    w.hook = (e, t) => (e === "C" && t === "lw:mb:ack" && n++ < 2 ? 1 : 0);
    w.b.pump(); await b5bSleep(10); const two = { attempts: n, watching: c.watching, rej: rej - r0 };
    const z5 = p.push([5], 0); w.b.pump(); await b5bSleep(10);
    out.b2 = { two, z5, got: got.join(), watching: c.watching, rej: rej - r0 }; w.hook = null; c.dispose(); p.dispose(); }
  return out;`;
const B5B_R1_POST_REF = {
  transfer: { one: { got: 1, acks: 1, rej: 0, watching: true }, got: 1, watching: false, rej: 1, drain: 1 },
  shared: { z1: 0, one: { got: 1, acks: 1, ARMED: 1 }, att: true, z2: 0, got: 1, watching: false, ARMED: 0, waiters: 0, rej: 1 },
  b1: { attempts: 1, got: "1,2,3", watching: false, rej: 2, drain: 1, after: "1,2,3,4" },
  b2: { two: { attempts: 2, watching: true, rej: 2 }, z5: 0, got: "1,2,3,4", watching: false, rej: 3 },
};
test("B5b R1 2: the posting flag is cleared after a good ack and by the catch: a later onRecord throw ends the watch (transfer, shared, after 1 and 2 post failures) (child)", B5B_T, () => {
  const s = b5bChildX(SRC, B5B_R1_POST); delete s.rej; assert.deepEqual(s, B5B_R1_POST_REF);
});
test("B5b R1 2 control: postingNoClear (`posting = false;` after the ack deleted) -> watching true on both lanes, the SAB lane armed again (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("postingNoClear"), B5B_R1_POST);
  assert.deepEqual([s.transfer.watching, s.shared.watching, s.shared.ARMED, s.shared.waiters], [true, true, 1, 1], b5bShow(s));
});
test("B5b R1 2 control: postingSticky (the catch leaves the flag set) -> watching true after the onRecord throw in b1 and b2 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("postingSticky"), B5B_R1_POST); assert.deepEqual([s.b1.watching, s.b2.watching], [true, true], b5bShow(s));
});

// --- 3. A completed pass restores the one free retry (C11), child ----------------------------------------------------
// transfer, CAP 4, window spent; event 1: the ack throws once, the retry posts it (2 attempts); the window reopens;
// event 2 (4 more, spent again): the ack throws once more -> C11 gives 2 attempts again (the retry was restored by the
// completed retry pass), next push 0, 8 delivered, 2 rejections. noSpentReset (`spent = false;` after the pass
// deleted): event 2 gets no retry -> 1 attempt, the window stays spent, next push 1.
const B5B_R1_SPENT = `
  const w = b5bWire("manual"), L = { capacity: 4, words: 1 }, got = []; let n = 0, once = false;
  const c = mb(w.b, L, { role: "consumer", mode: "transfer", onRecord(x, f) { got.push(x[f]); } }), p = mb(w.a, L, { role: "producer", mode: "transfer" });
  w.pump(); c.watch(); await b5bSleep(3); const r0 = rej;
  w.hook = (e, t) => { if (e === "C" && t === "lw:mb:ack") { n++; if (once) { once = false; return 1; } } return 0; };
  const ev = async (from) => { let acc = 0; for (let i = from; i < from + 4; i++) if (p.push([i], 0) === 0) acc++; const full = p.push([99], 0);
    once = true; const n0 = n; w.pump(); await b5bSleep(10); w.pump(); await b5bSleep(5); return { acc, full, attempts: n - n0 }; };
  const o = { e1: await ev(1) }; o.e2 = await ev(5); o.delivered = got.join(); o.next = p.push([9], 0); o.rej2 = rej - r0;
  w.hook = null; c.dispose(); p.dispose(); return o;`;
test("B5b R1 3: a completed pass restores the free retry: a second event whose ack throws once gets 2 attempts, next push 0 (child)", B5B_T, () => {
  assert.deepEqual(b5bChildX(SRC, B5B_R1_SPENT), { e1: { acc: 4, full: 1, attempts: 2 }, e2: { acc: 4, full: 1, attempts: 2 }, delivered: "1,2,3,4,5,6,7,8", next: 0, rej2: 2, rej: 2 });
});
test("B5b R1 3 control: noSpentReset (`spent = false;` after the pass deleted) -> 1 attempt on the second event, next push 1 (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("noSpentReset"), B5B_R1_SPENT); assert.deepEqual([s.e2.attempts, s.next], [1, 1], b5bShow(s));
});

// --- 4. After a failure with the retry spent, arm on the current TAIL (C11), child -----------------------------------
// auto lane, asleep on the SAB, the ack post throws (up to 1000 times). Event 1, a fallback record: a pass and its
// retry fail beside the sleeping waiter (wv set: no failure arm) -> 2 attempts, 0 waitAsync calls. Event 2, a SAB
// record: onWake clears wv and runs a pass with the retry spent; it fails -> C11 arms on the current TAIL: exactly 1
// waitAsync call, ARMED 1, 3 attempts (A10 (f)). Event 3, a later SAB record, wakes that arm: 4 attempts, 1 more arm.
// The two SAB records stay behind the owed ack until drain() by hand (2). noFailArm (the failure arm deleted): event 2
// arms nothing (0 calls, ARMED 0), event 3 is never seen -> 3 attempts.
const B5B_R1_FAILARM = `
  const w = b5bWire("manual"), L = { capacity: 4, words: 1 }, got = []; let n = 0, arms = 0;
  const c = mb(w.b, L, { role: "consumer", mode: "auto", onRecord(x, f) { got.push(x[f]); } }), p = mb(w.a, L, { role: "producer", mode: "auto" });
  w.b.pump(); w.a.pump(1); c.watch(); await b5bSleep(3);
  const sab = w.sabs[0], RW = Atomics.waitAsync, A = () => Atomics.load(hdr(sab), 72);
  w.hook = (e, t) => (e === "C" && t === "lw:mb:ack" ? (++n <= 1000 ? 1 : 0) : 0);
  Atomics.waitAsync = function (...a) { arms++; return RW.apply(Atomics, a); };
  const o = { asleep: A() };
  p.push([1], 0); w.b.pump(); await b5bSleep(20); o.e1 = { n, arms, ARMED: A() };
  w.a.pump(); o.att = p.attached; let a0 = arms; o.z2 = p.push([2], 0); await b5bSleep(20); o.e2 = { n, arms: arms - a0, ARMED: A() };
  a0 = arms; o.z3 = p.push([3], 0); await b5bSleep(20); o.e3 = { n, arms: arms - a0, ARMED: A() };
  Atomics.waitAsync = RW; w.hook = null; o.got = got.join(); o.drain = c.drain(); o.after = got.join();
  c.dispose(); p.dispose(); return o;`;
test("B5b R1 4: a failing pass reached through onWake with the retry spent arms once on the current TAIL; a later SAB push is seen (child)", B5B_T, () => {
  const s = b5bChildX(SRC, B5B_R1_FAILARM); delete s.rej;
  assert.deepEqual(s, { asleep: 1, e1: { n: 2, arms: 0, ARMED: 1 }, att: true, z2: 0, e2: { n: 3, arms: 1, ARMED: 1 }, z3: 0, e3: { n: 4, arms: 1, ARMED: 1 },
    got: "1", drain: 2, after: "1,2,3" });
});
test("B5b R1 4 control: noFailArm (the failure arm deleted) -> 0 arms after event 2, the later push unseen: 3 attempts (child)", B5B_T, () => {
  const s = b5bChildX(b5bText("noFailArm"), B5B_R1_FAILARM); assert.deepEqual([s.e2.arms, s.e2.ARMED, s.e3.n], [0, 0, 3], b5bShow(s));
});

// --- 5. watch() and watching after the lane ends (C1, C8) ------------------------------------------------------------
// C8: dispose() and kill() set watching false; terminate() ends the watch in its last pass; watch() returns false on
// a dead or sealed lane (C1). watchDeadOpen (`dead || ` dropped): watch() true after dispose() and after kill().
// watchSealedOpen (`sealed || ` dropped): true after terminate(). disposeKeepsWatching: watching true after dispose().
async function b5bR1Ended(mb) {
  const out = {};
  { const r = b5bRig(mb, "auto", "shared");
    try { r.c.watch(); await b5bSleep(10); const before = r.c.watching; r.c.dispose(); out.dispose = { before, watching: r.c.watching, watch: r.c.watch() }; } finally { r.end(); } }
  { const r = b5bRig(mb, "manual", "shared");   // A13's lane: a fallback record after the switch kills it
    try {
      r.w.pump(); r.c.watch(); await b5bSleep(5); r.put(); await b5bSleep(10);
      r.w.b.emit("lw:mb:rec", { id: r.c.id, gen: 1, v: new Int32Array([9]) });
      out.kill = { read: r.got.length, attached: r.c.attached, watching: r.c.watching, watch: r.c.watch() };
    } finally { r.end(); } }
  { const r = b5bRig(mb, "auto", "shared");
    try { r.c.watch(); await b5bSleep(10); b5bSeal(r.w); await b5bSleep(5); out.terminate = { watching: r.c.watching, watch: r.c.watch() }; } finally { r.end(); } }
  return out;
}
test("B5b R1 5: after dispose() watching false and watch() false; after kill() and after terminate() watch() false", B5B_T, async () => {
  assert.deepEqual(await b5bR1Ended(mailbox), { dispose: { before: true, watching: false, watch: false },
    kill: { read: 1, attached: false, watching: false, watch: false }, terminate: { watching: false, watch: false } });
});
test("B5b R1 5 control: watchDeadOpen (`dead || ` dropped in watch()) -> watch() true after dispose() and after kill()", B5B_T, async () => {
  const s = await b5bR1Ended(await b5bMb("watchDeadOpen")); assert.deepEqual([s.dispose.watch, s.kill.watch], [true, true], b5bShow(s));
});
test("B5b R1 5 control: watchSealedOpen (`sealed || ` dropped in watch()) -> watch() true after terminate()", B5B_T, async () => {
  const s = await b5bR1Ended(await b5bMb("watchSealedOpen")); assert.equal(s.terminate.watch, true, b5bShow(s));
});
test("B5b R1 5 control: disposeKeepsWatching (`watching = false;` dropped in dispose()) -> watching true after dispose()", B5B_T, async () => {
  const s = await b5bR1Ended(await b5bMb("disposeKeepsWatching")); assert.equal(s.dispose.watching, true, b5bShow(s));
});

// --- 6. The bye post throws (RISK B3b-2, C8, C11) --------------------------------------------------------------------
// Manual wire, shared lane, watched, asleep after reading one SAB record (A13's lane); the transport throws before
// sending the consumer's lw:mb:bye. dispose(): C8 settles before the bye -> the throw reaches the caller, watching
// false, waiters 0. disposeSettleLate (settle() after the bye post, before the last offAll): the throw skips it -> 1
// waiter. kill() from a fallback record after the switch: its bye throws out of the rec listener -> the same, and
// settleAfterPost (the existing mutant) -> 1 waiter.
async function b5bR1Bye(mb, where) {
  const r = b5bRig(mb, "manual", "shared");
  try {
    r.w.pump(); r.c.watch(); await b5bSleep(5); r.put(); await b5bSleep(10);
    const h = b5bHdr(r.w.sabs[0]), o = { read: r.got.length, armed: Atomics.load(h, ARMED) };
    r.w.hook = (e, t) => (e === "C" && t === "lw:mb:bye" ? 1 : 0);
    try { if (where === "dispose") r.c.dispose(); else r.w.b.emit("lw:mb:rec", { id: r.c.id, gen: 1, v: new Int32Array([9]) }); } catch (e) { o.thrown = e.message; }
    r.w.hook = null;
    o.byes = r.w.posts.filter((m) => m[0] === "C" && m[1] === "lw:mb:bye").length; o.watching = r.c.watching; o.waiters = Atomics.notify(h, TAIL, Infinity);
    return o;
  } finally { r.end(); }
}
test("B5b R1 6: dispose()'s bye throws on a sleeping lane: the throw reaches the caller, watching false, waiters 0; kill()'s bye the same", B5B_T, async () => {
  const ref = { read: 1, armed: 1, thrown: "post before", byes: 1, watching: false, waiters: 0 };
  assert.deepEqual(await b5bR1Bye(mailbox, "dispose"), ref); assert.deepEqual(await b5bR1Bye(mailbox, "kill"), ref);
});
test("B5b R1 6 control: disposeSettleLate (settle() after the bye post) -> 1 waiter after the throwing dispose()", B5B_T, async () => {
  const s = await b5bR1Bye(await b5bMb("disposeSettleLate"), "dispose"); assert.deepEqual([s.thrown, s.waiters], ["post before", 1], b5bShow(s));
});
test("B5b R1 6 control: settleAfterPost -> 1 waiter after kill()'s throwing bye", B5B_T, async () => {
  const s = await b5bR1Bye(await b5bMb("settleAfterPost"), "kill"); assert.deepEqual([s.thrown, s.waiters], ["post before", 1], b5bShow(s));
});

// A10 (b) still has no must-fail control: noRetry, adoptNoPoke and both together pass its leg (push 0, 6 of 6, 2 attempts,
// HOW 1 and 2; .handoff/b5/b5b/r1fix/probe.log). Reported as DESIGN, not gated here.

// ===========================================================================
// U4 (wave 6c): the fallback ring that cannot be allocated (V50), a destroyed handle (V20), `mode` after a fallback
// record (V25), a refusal that writes nothing (V26), the largest capacity (V31). On pr2Net("queued") nothing arrives
// by itself, so these tests need no clock. Return codes: OK 0, FULL 1, RETIRED 4.
// ===========================================================================
const U4_CAP = 8, U4_W = 2, U4_OOM = "Array buffer allocation failed";
const u4Cfg = (type) => ({ capacity: U4_CAP, words: U4_W, type });
const u4Src = (type) => new (type === "f64" ? Float64Array : Int32Array)(U4_W);
// Run fn with no memory, once, for the consumer's ring: `new X(CAP * W)` with X the lane's typed array. r.left 0: it was asked for.
function u4NoRing(type, fn) {
  const name = type === "f64" ? "Float64Array" : "Int32Array", G = globalThis[name], r = { left: 1 };
  const X = new Proxy(G, { construct(t, a, nt) {
    if (r.left > 0 && a.length === 1 && a[0] === U4_CAP * U4_W) { r.left--; throw new RangeError(U4_OOM); }
    return Reflect.construct(t, a, nt === X ? t : nt);
  } });
  globalThis[name] = X;
  try { fn(); } finally { globalThis[name] = G; }
  return r.left;
}
// A lane on the queued bus: S.all() delivers everything and keeps what a listener throws, as a port reports it.
function u4Rig(M, type, pm, cm) {
  const n = pr2Net("queued"), S = { n, got: [], acc: [], errs: [], byes: [], v: 0 };
  const post = n.b.post;
  n.b.post = (k, d) => { if (k === "lw:mb:bye") S.byes.push(d.gen); return post(k, d); };
  S.C = (mode = cm) => M.mailbox(n.b, u4Cfg(type), { role: "consumer", mode, onRecord: (x, f) => { assert.equal(x[f + 1], -x[f]); S.got.push(x[f]); } });
  S.P = (mode = pm) => M.mailbox(n.a, u4Cfg(type), { role: "producer", mode });
  const src = u4Src(type);
  S.push = (p, k = 1) => { let r = ""; for (; k > 0; k--) { src[0] = S.v + 1; src[1] = -src[0]; const z = p.push(src, 0); if (z === 0) S.acc.push(++S.v); r += z; } return r; };
  S.all = () => { while (n.a.q.length || n.b.q.length) { try { n.all(); } catch (e) { S.errs.push(e.name + ": " + e.message); } } };
  S.rounds = (p, c, k) => { let r = ""; for (; k > 0; k--) { r += S.push(p, 3); S.all(); c.drain(); S.all(); } return r; };
  S.prefix = (why) => assert.deepEqual(S.got, S.acc.slice(0, S.got.length), why + ": delivered is a prefix of accepted");
  return S;
}
// The V50 state: the consumer is there, the producer has had its hello but no answer, 3 records are on their way.
function u4Fail(M, type, mode, pre) {
  const S = u4Rig(M, type, mode, mode), c = S.C(), p = S.P();
  S.n.to(S.n.a);
  const sab = S.n.sabs[0] || null;
  assert.equal(S.push(p, 3), "000", "3 records accepted on the fallback");
  if (pre) pre(S, c);
  const left = u4NoRing(type, () => S.all());
  assert.equal(left, 0, "the ring was asked for");
  return { S, c, p, sab };
}
const U4_TYPES = ["i32", "f64"], U4_MODES = ["transfer", "shared", "auto"];

// --- U4-a: the lane fails closed, and the error still comes out ---------------------------------------------------------
function u4A(M) {
  for (const type of U4_TYPES) for (const mode of U4_MODES) {
    const tag = "U4-a " + type + " " + mode, { S, c, p, sab } = u4Fail(M, type, mode);
    const codes = S.rounds(p, c, 6);
    S.prefix(tag);
    assert.equal(codes, "4".repeat(18), tag + ": push() after the bye");
    assert.deepEqual(S.errs, ["RangeError: " + U4_OOM], tag + ": the error leaves the listener once");
    assert.deepEqual([S.got.length, c.pending, c.drain(), c.attached, p.pending, p.attached, c.watch()], [0, null, 0, false, null, false, false], tag);
    assert.deepEqual(S.byes, [1], tag + ": one bye");
    if (sab !== null) assert.equal(Atomics.load(new Int32Array(sab), STATE), 1, tag + ": STATE");
    c.dispose(); p.dispose();
  }
}
test("U4-a: no memory for the fallback ring: the error leaves the listener once, nothing is delivered behind the gap, push() ends at 4 (i32, f64; transfer, shared, auto)", TB, () => u4A(NS));
test("U4-a control: ringNoKill (the ring is allocated with no try, as before) -> records behind the gap are delivered", TB, async () => {
  const M = await mutantMod(["catch (e) { try { kill(); } catch (e2) { /* e wins */ } throw e; }", "catch (e) { throw e; }"]);
  assert.throws(() => u4A(M), /U4-a i32 transfer: delivered is a prefix of accepted/);
});
test("U4-a control: ringSwallow (the error is dropped after kill()) -> the listener reports nothing", TB, async () => {
  const M = await mutantMod(["/* e wins */ } throw e; }\n      }", "/* e wins */ } return; }\n      }"]);
  assert.throws(() => u4A(M), /U4-a i32 transfer: the error leaves the listener once/);
});
// A transport that delivers inside post(): the error reaches the caller of push(), which has accepted nothing.
test("U4-a sync transport: push() throws the error, the next push() returns 4, the consumer is dead", TB, () => {
  for (const type of U4_TYPES) {
    const n = pr2Net("sync"), o = { mode: "transfer" }, got = [], src = u4Src(type);
    const c = mailbox(n.b, u4Cfg(type), { role: "consumer", ...o, onRecord: (x, f) => got.push(x[f]) }), p = mailbox(n.a, u4Cfg(type), { role: "producer", ...o });
    assert.equal(u4NoRing(type, () => assert.throws(() => p.push(src, 0), { name: "RangeError", message: U4_OOM }, type)), 0);
    assert.deepEqual([p.push(src, 0), p.pending, c.pending, c.drain(), got.length], [4, null, null, 0, 0], type);
    c.dispose(); p.dispose();
  }
});

// --- U4-b: a watched consumer, and a kill() whose own post() throws ------------------------------------------------------
test("U4-b: a watched consumer: the same, and the watch has ended", TB, async () => {
  for (const type of U4_TYPES) for (const mode of U4_MODES) {
    const tag = "U4-b " + type + " " + mode, S = u4Rig(NS, type, mode, mode), c = S.C(), p = S.P();
    assert.equal(c.watch(), true, tag);
    await null; await null;                    // the first pass, a microtask: the ring is empty
    S.n.to(S.n.a); assert.equal(S.push(p, 3), "000", tag);
    assert.equal(c.watching, true, tag + ": watching before");
    assert.equal(u4NoRing(type, () => S.all()), 0, tag);
    assert.deepEqual([c.watching, c.pending, c.watch()], [false, null, false], tag + ": watching, pending, watch() after");
    for (let i = 0; i < 4; i++) { assert.equal(S.push(p), "4", tag); S.all(); await null; }
    assert.deepEqual([S.got, S.errs], [[], ["RangeError: " + U4_OOM]], tag);
    c.dispose(); p.dispose();
  }
});
// The bye (or, with an offer parked, the nak why 7) does not go out: its post() throws. The RangeError is the one reported.
function u4Boom(M) {
  for (const type of U4_TYPES) for (const mode of U4_MODES) {
    const tag = "U4-b bye " + type + " " + mode; let boom = 0;
    const { S, c, p } = u4Fail(M, type, mode, (S) => { const q = S.n.b.post; S.n.b.post = (k, d) => { if (k === "lw:mb:bye") { boom++; throw new Error("bye lost"); } return q(k, d); }; });
    assert.deepEqual([S.errs, boom], [["RangeError: " + U4_OOM], 1], tag + ": the error that comes out");
    assert.deepEqual([c.pending, c.drain(), S.got.length], [null, 0, 0], tag);
    c.dispose(); p.dispose();
  }
}
test("U4-b: kill()'s bye post() throws: the RangeError comes out, not the post's, and the consumer is dead", TB, () => u4Boom(NS));
test("U4-b control: postWins (kill() with no try of its own) -> the post's error comes out", TB, async () => {
  const M = await mutantMod(["try { kill(); } catch (e2) { /* e wins */ } throw e;", "kill(); throw e;"]);
  assert.throws(() => u4Boom(M), /U4-b bye i32 transfer: the error that comes out/);
});
test("U4-b: an offer is parked when the ring fails: its producer gets the nak why 7 and push() returns 4; a nak whose post() throws does not hide the error", TB, () => {
  for (const type of U4_TYPES) for (const lost of [false, true]) {
    const tag = "U4-b parked " + type + (lost ? ", nak lost" : ""), S = u4Rig(NS, type, "shared", "shared"), c = S.C(), p1 = S.P(); S.all();
    assert.equal(S.push(p1, 2), "00", tag); p1.dispose();          // 2 records in its SAB, not drained: the next offer waits
    const p2 = S.P(); S.all(); assert.equal(S.push(p2), "1", tag + ": no answer yet");
    const naks = [], q = S.n.b.post;
    S.n.b.post = (k, d) => { if (k === "lw:mb:nak") { naks.push([d.gen, d.why]); if (lost) throw new Error("nak lost"); } return q(k, d); };
    S.n.a.post("lw:mb:rec", { id: 0, gen: 1, v: u4Src(type) });    // a late fallback record
    assert.equal(u4NoRing(type, () => S.all()), 0, tag);
    assert.deepEqual([S.errs, naks, c.pending, c.drain()], [["RangeError: " + U4_OOM], [[2, 7]], null, 0], tag);
    if (!lost) assert.equal(S.push(p2), "4", tag);
    c.dispose(); p2.dispose();
  }
});

// --- U4-c: no producer known yet (cg 0): the bye says gen 0 ---------------------------------------------------------------
// The first consumer refuses the offer, the next one is built in the same block: the producer has its answer and offers no
// more, so the next consumer learns of it from the records alone.
test("U4-c: a consumer that knows no producer yet: its bye says gen 0 and push() still ends at 4", TB, () => {
  for (const type of U4_TYPES) {
    const S = u4Rig(NS, type, "transfer", "auto"), p = S.P(), c1 = S.C(); S.all();
    assert.equal(c1.mode, "transfer"); c1.dispose();
    const c = S.C(); S.all();
    assert.equal(S.push(p, 3), "000", type); S.byes.length = 0;
    assert.equal(u4NoRing(type, () => S.all()), 0, type);
    const codes = S.rounds(p, c, 4);
    S.prefix("U4-c " + type);
    assert.deepEqual([codes, S.byes, S.errs, c.pending], ["4".repeat(12), [0], ["RangeError: " + U4_OOM], null], "U4-c " + type);
    c.dispose(); p.dispose();
  }
});

// --- U4-d (guard): two new ends repair it --------------------------------------------------------------------------------
test("U4-d: after U4-a, dispose() both and build two new ends with the same id: every record arrives, in order", TB, () => {
  for (const type of U4_TYPES) for (const mode of U4_MODES) {
    const tag = "U4-d " + type + " " + mode, f = u4Fail(NS, type, mode), S = f.S;
    f.c.dispose(); f.p.dispose(); S.all(); S.got.length = 0; S.acc.length = 0;
    const c = S.C(), p = S.P(); S.all();
    assert.equal(S.rounds(p, c, 20), "0".repeat(60), tag);
    assert.deepEqual([S.got.length, S.got, S.errs.length], [60, S.acc, 1], tag);
    assert.equal(p.attached, mode !== "transfer", tag);
    c.dispose(); p.dispose();
  }
});

// --- U4-e: a destroyed handle --------------------------------------------------------------------------------------------
const U4_DEAD = { message: "lite-worker: handle destroyed; call defineWorker() again" };
const u4Opts = (role) => (role === "producer" ? { role } : { role, onRecord() {} });
test("U4-e: mailbox() on a destroyed handle throws what spawn() throws, in both forms and both roles, and registers nothing", TB, () => {
  for (const spawned of [true, false]) for (const role of ["producer", "consumer"]) {
    const h = defineWorker(() => {}), tag = role + (spawned ? ", spawned before" : ", never spawned"); if (spawned) h.spawn();
    h.destroy();
    assert.throws(() => h.spawn(), U4_DEAD);
    assert.throws(() => h.mailbox({ capacity: 4, words: 1 }, u4Opts(role)), U4_DEAD, "handle.mailbox(), " + tag);
    assert.throws(() => mailbox(h, { capacity: 4, words: 1 }, u4Opts(role)), U4_DEAD, "mailbox(handle), " + tag);
    assert.deepEqual([h.__lwMb, h._h.size], [undefined, 0], tag);
  }
});
const u4Turn = () => new Promise((r) => setImmediate(r));
const u4Until = async (f, why) => { for (let i = 0; i < 5000; i++) { if (f()) return; await u4Turn(); } assert.fail("never: " + why); };
test("U4-e guard: a lane made before the first spawn(), or between terminate() and spawn(), works; a foreign transport with a `_dead` of its own is not asked", TB, async () => {
  for (const when of ["before spawn()", "after terminate()"]) for (const form of ["handle.mailbox()", "mailbox(handle)"]) {
    const tag = when + ", " + form, L = { capacity: 4, words: 1 }, got = [];
    const h = defineWorker((ctx) => {    // the worker sends each record back on a lane of its own
      const p = ctx.mailbox({ capacity: 4, words: 1 }, { role: "producer", id: 1 }), one = [0];
      const c = ctx.mailbox({ capacity: 4, words: 1 }, { role: "consumer", id: 0, onRecord(v, o) { one[0] = v[o]; ctx.post("code", p.push(one, 0)); } });
      ctx.on("go", () => { c.drain(); });
    });
    if (when === "after terminate()") { h.spawn(); h.terminate(); }
    const mk = (o) => (form === "handle.mailbox()" ? h.mailbox(L, o) : mailbox(h, L, o));
    const p = mk({ role: "producer", id: 0 }), c = mk({ role: "consumer", id: 1, onRecord: (v, o) => got.push(v[o]) });
    h.spawn();
    let n = 0;
    await u4Until(() => { while (n < 20 && p.push([n + 1], 0) === 0) n++; h.post("go"); c.drain(); return got.length >= 20; }, tag);
    assert.deepEqual(got, Array.from({ length: 20 }, (x, i) => i + 1), tag);
    p.dispose(); c.dispose(); h.destroy();
  }
  const [a, b] = syncPair(true), got = []; a._dead = b._dead = true;
  const c = mailbox(b, { capacity: 4, words: 1 }, { role: "consumer", onRecord: (v, o) => got.push(v[o]) }), p = mailbox(a, { capacity: 4, words: 1 }, { role: "producer" });
  assert.deepEqual([p.push([7], 0), c.drain(), got], [0, 1, [7]]);
});

// --- U4-f: `mode` of a consumer that learns of its producer from a record --------------------------------------------------
const U4_PAIRS = [["transfer", "auto", "auto"], ["auto", "transfer", "auto"], ["auto", "transfer", "shared"], ["transfer", null, "auto"]];
function u4F(M) {
  for (const type of U4_TYPES) for (const [pm, c1m, c2m] of U4_PAIRS) {
    const tag = "U4-f " + type + " producer " + pm + ", first consumer " + c1m + ", next " + c2m, S = u4Rig(M, type, pm, c2m), p = S.P();
    if (c1m) { const c1 = S.C(c1m); S.all(); assert.equal(c1.mode, "transfer", tag); c1.dispose(); }
    const c = S.C(); assert.equal(c.mode, c2m, tag + ": as configured before any message"); S.all();
    if (c1m) assert.equal(c.mode, c2m, tag + ": as configured, no offer and no record came");
    assert.equal(S.push(p), "0", tag); S.all();
    assert.deepEqual([c.mode, c.attached], ["transfer", false], tag + ": after the first record");
    S.rounds(p, c, 10); assert.deepEqual([S.got, c.mode, p.mode], [S.acc, "transfer", "transfer"], tag);
    c.dispose(); p.dispose();
  }
}
test("U4-f: a consumer that takes its first record as a message reports \"transfer\" (the four pairs of V25)", TB, () => u4F(NS));
test("U4-f control: noRecMode (the record does not set mode) -> it stays as configured", TB, async () => {
  const M = await mutantMod(['if (pv === null) mode = "transfer";', ""]);
  assert.throws(() => u4F(M), /U4-f i32 producer transfer, first consumer auto, next auto: after the first record/);
});
// The repeat of the offer does not go out (its post() throws), the window is open, so a record comes first. Another hello
// brings the offer: it attaches.
function u4Late(M) {
  for (const type of U4_TYPES) for (const mode of ["auto", "shared"]) {
    const tag = "U4-f late offer " + type + " " + mode, S = u4Rig(M, type, mode, mode), p = S.P(); S.all();   // nobody hears the first offer
    const q = S.n.a.post; S.n.a.post = (k, d) => { if (k === "lw:mb:sab") throw new Error("offer lost"); return q(k, d); };
    const c = S.C(); S.all(); assert.deepEqual(S.errs, ["Error: offer lost"], tag); S.n.a.post = q;
    assert.equal(S.push(p, 2), "00", tag); S.all();
    assert.deepEqual([c.mode, c.attached], ["transfer", false], tag + ": after the first record");
    S.n.b.post("lw:mb:hello", { id: 0 }); S.all();
    assert.deepEqual([c.mode, c.attached, p.mode, p.attached], ["shared", true, "shared", true], tag + ": after the offer");
    S.rounds(p, c, 10); assert.deepEqual([S.got.length, S.got, c.mode], [32, S.acc, "shared"], tag);
    c.dispose(); p.dispose();
  }
}
test("U4-f: an offer that attaches after the first record sets \"shared\"", TB, () => u4Late(NS));
test("U4-f guard: a consumer that has seen no offer and no record reports its mode as configured", TB, () => {
  for (const mode of U4_MODES) { const c = u4Rig(NS, "i32", mode, mode).C(); assert.deepEqual([c.mode, c.drain(), c.mode], [mode, 0, mode]); c.dispose(); }
});

// --- U4-g (guard): a refused offer's memory is not written ----------------------------------------------------------------
// It can be another consumer's live lane (two transport objects over one channel), or no lane at all. Every word of the
// buffer is compared, the 96 of the header included; the words the engine does not read hold a pattern.
function u4G(M) {
  for (const type of U4_TYPES) for (const slab of [false, true]) {
    const elt = type === "f64" ? 8 : 4, cfg = slab ? { capacity: 4, words: 1, slotWords: 2, type } : { capacity: 4, words: 2, type };
    const size = 384 + r128(4 * 2 * elt) + 128 + (slab ? r128(4 * 2 * elt) + 128 : 0);   // layout table: 2 ring words on both
    const mk = (word, val, sz = size) => {
      const s = new SharedArrayBuffer(sz), v = new Int32Array(s); for (let i = 0; i < v.length; i++) v[i] = 0x5a000000 + i;
      const set = { [GEN]: 1, [STATE]: 0, [CAPW]: 4, [WW]: 2, [TYPEW]: elt === 8 ? 1 : 0, [SLOTS]: slab ? 4 : 0, [SLOT_BYTES]: slab ? 2 * elt : 0, [ARMED]: 0 };
      for (const k of Object.keys(set)) if (k < v.length) v[k] = set[k];
      if (word >= 0) v[word] = val; return s;
    };
    const cases = [   // [name, buffer, gen of the message, mode of the consumer, expected why]
      ["size + 128", mk(-1, 0, size + 128), 1, "auto", 1], ["size - 128", mk(-1, 0, size - 128), 1, "auto", 1],
      ["header only", mk(-1, 0, 384), 1, "auto", 1], ["less than a header", mk(-1, 0, 256), 1, "auto", 1],
      ["slots", mk(SLOTS, 9), 1, "auto", 1], ["slot bytes", mk(SLOT_BYTES, 99), 1, "auto", 1], ["capacity", mk(CAPW, 8), 1, "auto", 2],
      ["words", mk(WW, 3), 1, "auto", 3], ["type", mk(TYPEW, elt === 8 ? 0 : 1), 1, "auto", 4], ["GEN", mk(GEN, 7), 1, "auto", 5],
      ["not a generation", mk(-1, 0), 0, "auto", 5], ["not shared by this end", mk(-1, 0), 1, "transfer", 6],
    ];
    for (const [name, sab, gen, mode, why] of cases) {
      const tag = "U4-g " + type + (slab ? " slab " : " fixed ") + name, [a, b] = syncPair(true), log = tap(b), was = new Int32Array(sab).slice();
      const c = M.mailbox(b, cfg, { role: "consumer", mode, onRecord() {} });
      a.post("lw:mb:sab", { id: 0, gen, sab }); c.drain();
      assert.deepEqual(log.filter(isReply).map((e) => [e.type, e.data]).slice(0, 1), [["lw:mb:nak", { id: 0, gen, why }]], tag + ": refused");
      c.dispose();
      assert.deepEqual(new Int32Array(sab), was, tag + ": the memory is untouched");
    }
    // A consumer that has failed closed refuses a later producer with why 7.
    const [a, b] = syncPair(true), log = tap(b), sab = mk(GEN, 2), was = new Int32Array(sab).slice(), c = M.mailbox(b, cfg, { role: "consumer", onRecord() {} });
    a.post("lw:mb:rec", { id: 0, gen: 1 }); a.post("lw:mb:sab", { id: 0, gen: 2, sab }); c.dispose();
    assert.deepEqual(log.filter((e) => e.type === "lw:mb:nak").map((e) => e.data), [{ id: 0, gen: 2, why: 7 }], "U4-g " + type + " failed closed");
    assert.deepEqual(new Int32Array(sab), was, "U4-g " + type + " failed closed: the memory is untouched");
  }
}
test("U4-g: a refused offer leaves its memory untouched, for every reason (i32, f64; fixed, slab)", TB, () => u4G(NS));
test("U4-g control: refusalWrites (the refusal stores STATE 1 in the lane it refuses) -> the memory has changed", TB, async () => {
  const M = await mutantMod(['    } else mode = "transfer";\n', '    } else { mode = "transfer"; if (hv !== null && Atomics.load(hv, 64) === g) Atomics.store(hv, 65, 1); }\n']);
  assert.throws(() => u4G(M), /U4-g i32 fixed size \+ 128: the memory is untouched/);
});

// --- U4-h: the largest capacity ---------------------------------------------------------------------------------------------
test("U4-h: capacity 2^29 is refused with the bound 2^28 in the message (i32, f64, slab), and no text of the engine says another", TB, () => {
  const [a] = syncPair(true), mk = (l) => () => mailbox(a, l, { role: "producer", mode: "transfer" });
  for (const l of [{ words: 1 }, { words: 1, type: "f64" }, { slotWords: 1 }, { slotWords: 1, type: "f64" }]) for (const e of [29, 30]) {
    assert.throws(mk({ ...l, capacity: 2 ** e }), { message: "lite-worker: mailbox layout.capacity must be a power of two in [1, 2^28]" }, "2^" + e + " " + JSON.stringify(l));
  }
  mk({ capacity: 2 ** 28, words: 1 })().dispose();
  assert.throws(mk({ capacity: 2 ** 28, words: 1, type: "f64" }), { message: "lite-worker: mailbox payload CAP * words * 8 exceeds 2^30 bytes" });
  assert.deepEqual([...SRC.matchAll(/in \[1, 2\^(\d+)\]/g)].map((m) => m[1]), ["28", "28"]);
});
// A record that comes when the consumer is attached leaves "shared": the normal start of a shared lane. And a consumer whose
// only offer was retired before it came (the producer took the first consumer's refusal) is told by the record: "transfer".
function u4Att(M) {
  for (const type of U4_TYPES) for (const mode of ["auto", "shared"]) {
    const S = u4Rig(M, type, mode, mode), c = S.C(), p = S.P(); S.n.to(S.n.a);
    assert.equal(S.push(p, 3), "000"); S.all();
    assert.deepEqual([c.mode, c.attached, c.pending], ["shared", true, 3], "U4-f attached " + type + " " + mode + ": records after the attach");
    c.dispose(); p.dispose();
  }
}
function u4Retired(M) {
  for (const type of U4_TYPES) {
    const S = u4Rig(M, type, "auto", "auto"), p = S.P(), c1 = S.C("transfer"); S.n.to(S.n.a); S.n.to(S.n.b, 1); c1.dispose();
    const c = S.C(); S.n.to(S.n.a); S.n.to(S.n.b);
    assert.deepEqual([Atomics.load(new Int32Array(S.n.sabs[0]), STATE), c.mode, c.attached], [1, "auto", false], "U4-f retired offer " + type);
    assert.equal(S.push(p), "0"); S.all();
    assert.deepEqual([c.mode, c.attached, c.drain()], ["transfer", false, 1], "U4-f retired offer " + type + ": after the record");
    c.dispose(); p.dispose();
  }
}
test("U4-f: a fallback record that comes after the attach leaves \"shared\"; one behind a retired offer sets \"transfer\"", TB, () => { u4Att(NS); u4Retired(NS); });
test("U4-f control: recAlways / recNoGen (the record sets mode when attached too / only while no generation is known)", TB, async () => {
  const T = 'if (pv === null) mode = "transfer";', A = await mutantMod([T, 'mode = "transfer";']), B = await mutantMod([T, 'if (cg === 0) mode = "transfer";']);
  assert.throws(() => u4Att(A), /U4-f attached i32 auto: records after the attach/);
  assert.throws(() => u4Retired(B), /U4-f retired offer i32: after the record/);
});

// ===========================================================================
// W8-F20 (wave 8, lane A, F20): terminate() / destroy() must finish when a consumer cannot allocate its 384-byte copy
// of the positions (new Int32Array(96)). Expected values come from the F20 ASSERTIONS (W8-F20-1 .. 6), the
// mailbox API contract (RETIRED = 4, STATE word 65 = 1 once retired, drain() counts) and hand arithmetic, never from a
// run. "The schedule" = globalThis.Int32Array replaced so that new Int32Array(96) throws a RangeError. "(fails on old)" =
// fails on 9ee37b9a. No imports are added (node:test, assert, spawnSync, pathToFileURL, fileURLToPath, mailbox,
// defineWorker, the harness module and T already exist in mailbox.test.js).
// ===========================================================================
const W8F20_L = { capacity: 4, words: 1 };
class W8f20Worker {
  constructor() { this.posts = 0; this.onmessage = null; this.sub = null; }
  postMessage(m) { this.posts++; if (this.sub) this.sub(m); }
  terminate() { this.stopped = true; }
}
// Replace globals with Proxies that throw a RangeError on new / call. only96: only new Int32Array(96) throws.
// Returns a restore function (the exact descriptors go back).
function w8f20block(names, only96) {
  const saved = names.map((n) => [n, Object.getOwnPropertyDescriptor(globalThis, n)]);
  for (const n of names) {
    const real = globalThis[n];
    const hit = (a) => !only96 || (a.length === 1 && a[0] === 96);
    Object.defineProperty(globalThis, n, { configurable: true, writable: true, enumerable: false, value: new Proxy(real, {
      construct(t, a, nt) { if (hit(a)) throw new RangeError("w8 no memory: " + n); return Reflect.construct(t, a, nt); },
      apply(t, th, a) { if (hit(a)) throw new RangeError("w8 no memory: " + n); return Reflect.apply(t, th, a); }
    }) });
  }
  return () => { for (const [n, d] of saved) Object.defineProperty(globalThis, n, d); };
}
// A spawned handle on a mock Worker that counts its posts, and a peer transport wired to it in both directions.
// sabs[id] = the last SharedArrayBuffer offered under that id (either direction).
function w8f20rig() {
  const W0 = globalThis.Worker;
  globalThis.Worker = W8f20Worker;
  let h, w;
  try { h = defineWorker(() => {}).spawn(); w = h._worker; } finally { if (W0 === undefined) delete globalThis.Worker; else globalThis.Worker = W0; }
  const subs = new Map(), sabs = [];
  w.sub = (m) => { if (m.t === "lw:mb:sab" && m.d && m.d.sab) sabs[m.d.id] = m.d.sab; const s = subs.get(m.t); if (s) for (const f of [...s]) f(m.d); };
  const peer = {
    send() {}, onRaw() { return () => {}; },
    post(t, d) { if (t === "lw:mb:sab" && d && d.sab) sabs[d.id] = d.sab; w.onmessage({ data: { t, i: 0, d } }); },
    on(t, f) { let s = subs.get(t); if (!s) subs.set(t, s = new Set()); s.add(f); return () => s.delete(f); }
  };
  return { h, w, peer, sabs };
}
const w8f20listeners = (h) => { let n = 0; for (const [k, v] of h._h) if (k.startsWith("lw:mb:")) n += v.size; return n; };
const w8f20state = (sab) => Atomics.load(new Int32Array(sab), 65);
// n attached shared consumer lanes (ids 0..n-1) on x.h, each with its peer producer
function w8f20lanes(x, n, recs) {
  const C = [], P = [];
  for (let id = 0; id < n; id++) C.push(mailbox(x.h, W8F20_L, { role: "consumer", mode: "shared", id, onRecord(a, o) { recs[id].push(a[o]); } }));
  for (let id = 0; id < n; id++) P.push(mailbox(x.peer, W8F20_L, { role: "producer", mode: "shared", id }));
  return { C, P };
}
const w8f20free = (h, id) => { try { mailbox(h, W8F20_L, { role: "consumer", mode: "shared", id, onRecord() {} }).dispose(); return "free"; } catch (e) { return "taken: " + e.message; } };

test("W8-F20-1. (fails on old) three attached consumers, one record each, the schedule set after the attach: terminate() returns the handle, the 3 ids are free, 0 lw:mb listeners, STATE 1 on the 3 SABs, the drains give 1,1,1", T, () => {
  const x = w8f20rig(), recs = [[], [], []], { C, P } = w8f20lanes(x, 3, recs);
  for (let id = 0; id < 3; id++) assert.equal(P[id].push([id + 1], 0), 0, "control: push " + id);
  assert.deepEqual(C.map((c) => c.attached), [true, true, true], "control: the three consumers are attached");
  let got, err = "none";
  const restore = w8f20block(["Int32Array"], true);
  try { got = x.h.terminate(); } catch (e) { err = e.name + ": " + e.message; } finally { restore(); }
  assert.equal(err, "none", "terminate() under the schedule threw");
  assert.equal(got, x.h, "terminate() returns the handle");
  assert.deepEqual([0, 1, 2].map((id) => w8f20free(x.h, id)), ["free", "free", "free"], "the three ids");
  assert.equal(w8f20listeners(x.h), 0, "lw:mb listeners left on the handle");
  assert.deepEqual([0, 1, 2].map((id) => w8f20state(x.sabs[id])), [1, 1, 1], "STATE word of the three SABs");
  assert.deepEqual(C.map((c) => c.drain()), [1, 1, 1], "drains");
  assert.deepEqual(recs, [[1], [2], [3]], "records");
});

test("W8-F20-2. (fails on old) the same lanes plus an attached and a transfer producer, a watched consumer, a frameChannel consumer and a pending call(): with Int32Array, Float64Array, ArrayBuffer, SharedArrayBuffer, MessageChannel and queueMicrotask all throwing, destroy() does not throw; destroyed, the call rejected, every push on the handle gives 4, a peer gets 4 once its ring is full", T, async () => {
  const x = w8f20rig(), recs = [[], [], [], []], { P } = w8f20lanes(x, 3, recs);
  for (let id = 0; id < 3; id++) assert.equal(P[id].push([id + 1], 0), 0, "control: push " + id);
  // the watched consumer: id 3 with its peer producer
  const wc = mailbox(x.h, W8F20_L, { role: "consumer", mode: "shared", id: 3, onRecord(a, o) { recs[3].push(a[o]); } });
  const wp = mailbox(x.peer, W8F20_L, { role: "producer", mode: "shared", id: 3 });
  assert.equal(wc.watch(), true, "coverage floor: the consumer is watched (Atomics.waitAsync exists on this Node)");
  // an attached and a transfer producer on the handle, with their peer consumers
  const ap = mailbox(x.h, W8F20_L, { role: "producer", mode: "shared", id: 5 });
  const ac = mailbox(x.peer, W8F20_L, { role: "consumer", mode: "shared", id: 5, onRecord() {} });
  const tp = mailbox(x.h, W8F20_L, { role: "producer", mode: "transfer", id: 6 });
  const tc = mailbox(x.peer, W8F20_L, { role: "consumer", mode: "transfer", id: 6, onRecord() {} });
  assert.equal(ap.attached, true, "control: the shared producer is attached");
  assert.equal(ap.push([1], 0), 0, "control: shared producer push");
  assert.equal(tp.push([1], 0), 0, "control: transfer producer push");
  const fc = x.h.frameChannel(1, { role: "consumer", capacity: 1 });
  const pend = x.h.call("w8nobody").then(() => "resolved", (e) => e.message);
  let err = "none";
  const restore = w8f20block(["Int32Array", "Float64Array", "ArrayBuffer", "SharedArrayBuffer", "MessageChannel", "queueMicrotask"], false);
  try { x.h.destroy(); } catch (e) { err = e.name + ": " + e.message; } finally { restore(); }
  assert.equal(err, "none", "destroy() with no memory threw");
  assert.equal(x.h.destroyed, true, "destroyed");
  assert.equal(await pend, "lite-worker: worker terminated", "the pending call");
  assert.deepEqual([ap, tp].map((p) => p.push([9], 0)), [mailbox.RETIRED, mailbox.RETIRED], "push on the handle's producers after destroy()");
  // A peer producer reads STATE only when it finds no free slot (capacity 4): P hold 1 record each, wp none.
  const until = (p) => { const r = []; for (let i = 0; i < 6 && r[r.length - 1] !== mailbox.RETIRED; i++) r.push(p.push([9], 0)); return r; };
  assert.deepEqual([...P, wp].map(until), [[0, 0, 0, 4], [0, 0, 0, 4], [0, 0, 0, 4], [0, 0, 0, 0, 4]], "pushes of the peers after destroy()");
  assert.equal(w8f20listeners(x.h), 0, "lw:mb listeners left");
  fc.dispose(); void ac; void tc;
});

test("W8-F20-3. (fails on old) terminate() inside onRecord at record 1 of 3, under the schedule: drains 1,2,0 and records [1,2,3]", T, () => {
  const x = w8f20rig(), recs = [];
  let thrown = "none", restore = null;
  const c = mailbox(x.h, W8F20_L, { role: "consumer", mode: "shared", id: 0, onRecord(a, o) {
    recs.push(a[o]);
    if (recs.length === 1) { restore = w8f20block(["Int32Array"], true); try { x.h.terminate(); } catch (e) { thrown = e.name + ": " + e.message; } }
  } });
  const p = mailbox(x.peer, W8F20_L, { role: "producer", mode: "shared", id: 0 });
  for (let i = 1; i <= 3; i++) assert.equal(p.push([i], 0), 0, "control: push " + i);
  const d = [];
  try { d.push(c.drain()); d.push(c.drain()); d.push(c.drain()); } finally { if (restore) restore(); }
  assert.equal(thrown, "none", "terminate() inside onRecord threw");
  assert.deepEqual(d, [1, 2, 0], "drains");
  assert.deepEqual(recs, [1, 2, 3], "records");
});

test("W8-F20-4. (fails on old) the schedule set before construction: an auto consumer throws the RangeError, h.__lwMb is undefined, 0 listeners, 0 posts; with memory back the same id constructs", T, () => {
  const x = w8f20rig(), before = x.w.posts;
  let err = null, made = null;
  const restore = w8f20block(["Int32Array"], true);
  try { made = mailbox(x.h, W8F20_L, { role: "consumer", mode: "auto", id: 0, onRecord() {} }); } catch (e) { err = e; } finally { restore(); }
  assert.ok(err !== null, "the consumer constructed with no memory for its copy (it must throw)");
  assert.ok(err instanceof RangeError && /w8 no memory/.test(err.message), "the error is the allocation's RangeError, got " + (err && err.name + ": " + err.message));
  assert.equal(x.h.__lwMb, undefined, "h.__lwMb");
  assert.equal(w8f20listeners(x.h), 0, "lw:mb listeners left");
  assert.equal(x.w.posts - before, 0, "posts to the worker");
  let again = "ok";
  try { mailbox(x.h, W8F20_L, { role: "consumer", mode: "auto", id: 0, onRecord() {} }).dispose(); } catch (e) { again = e.message; }
  assert.equal(again, "ok", "the same id after the failure, memory back");
  if (made) made.dispose();
});

test("W8-F20-5. (fails on old) 96-word arrays asked for at [construction, attach, second producer, terminate] are [1,0,0,0]; a transfer consumer and every producer ask for 0; guard: pending is 3 with 3 published and still 3 after terminate()", T, () => {
  // count every new Int32Array(96) (one argument, 96); a producer's view is new Int32Array(sab, 0, 96): three arguments, not counted
  const real = Int32Array; let n96 = 0;
  globalThis.Int32Array = new Proxy(real, { construct(t, a, nt) { if (a.length === 1 && a[0] === 96) n96++; return Reflect.construct(t, a, nt); } });
  const bad = [];
  try {
    const x = w8f20rig(), marks = [];
    const c = mailbox(x.h, W8F20_L, { role: "consumer", mode: "shared", id: 0, onRecord() {} });
    marks.push(n96);
    const p1 = mailbox(x.peer, W8F20_L, { role: "producer", mode: "shared", id: 0 });
    if (c.attached !== true) bad.push("coverage floor: the consumer did not attach");
    marks.push(n96);
    p1.dispose();
    const p2 = mailbox(x.peer, W8F20_L, { role: "producer", mode: "shared", id: 0 });
    void p2;
    marks.push(n96);
    x.h.terminate();
    marks.push(n96);
    const per = marks.map((m, i) => m - (i ? marks[i - 1] : 0));
    if (per.join() !== "1,0,0,0") bad.push("96-word arrays asked for at [construction, attach, second producer, terminate]: " + per.join() + ", wanted 1,0,0,0");
    // a transfer consumer and its producer ask for none, over the whole life including terminate()
    const y = w8f20rig(), t0 = n96;
    const tc = mailbox(y.h, W8F20_L, { role: "consumer", mode: "transfer", id: 0, onRecord() {} });
    const tp = mailbox(y.peer, W8F20_L, { role: "producer", mode: "transfer", id: 0 });
    tp.push([1], 0); tc.drain();
    y.h.terminate();
    if (n96 - t0 !== 0) bad.push("transfer consumer and producer asked for " + (n96 - t0) + " 96-word arrays, wanted 0");
    // guard: pending 3 with 3 published, and the same after terminate()
    const z = w8f20rig(), zc = mailbox(z.h, W8F20_L, { role: "consumer", mode: "shared", id: 0, onRecord() {} });
    const zp = mailbox(z.peer, W8F20_L, { role: "producer", mode: "shared", id: 0 });
    for (let i = 0; i < 3; i++) zp.push([i], 0);
    if (zc.pending !== 3) bad.push("(guard) pending with 3 published: " + zc.pending);
    z.h.terminate();
    if (zc.pending !== 3) bad.push("(guard) pending after terminate(): " + zc.pending);
  } finally { globalThis.Int32Array = real; }
  assert.deepEqual(bad, [], "failing checks:\n  " + bad.join("\n  "));
});

// F20-6: child node with --expose-gc (plain npm test has none). 64 shared consumers on one kept handle, each disposed, their
// API objects kept. Every new Int32Array(96) is tracked; after 3 settles none may be left.
function w8f20child() {
  const workerUrl = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "Worker.js")).href;
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'const { defineWorker, mailbox } = await import(process.argv[1]);',
    'const { settleAll, makeTracker, NOOP_CLEANUP } = await import(process.argv[2]);',
    'const { tracker } = makeTracker();',
    'const real = Int32Array; let tracked = 0;',
    'globalThis.Int32Array = new Proxy(real, { construct(t, a, nt) { const r = Reflect.construct(t, a, nt); if (a.length === 1 && a[0] === 96) { tracked++; tracker.track(r, NOOP_CLEANUP, "hc-" + tracked); } return r; } });',
    'const h = defineWorker(() => {}); h.post = () => {};',
    'const keep = [];',
    'for (let i = 0; i < 64; i++) keep.push(mailbox(h, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", id: i, onRecord() {} }));',
    'for (const c of keep) c.dispose();',
    // 16 constructions that fail: on() gives no off(), so its listener stays on the (kept) transport. It must not keep the copy.
    'const disposed = tracked; let failed = 0; const held = [];',
    'for (let i = 0; i < 16; i++) { const t = { f: [], post() {}, on(k, f) { t.f.push(f); } }; held.push(t); try { mailbox(t, { capacity: 4, words: 1 }, { role: "consumer", mode: "shared", onRecord() {} }); } catch (e) { failed++; } }',
    'globalThis.Int32Array = real;',
    'await settleAll();',
    'console.log(JSON.stringify({ tracked: disposed, size: tracker.size(), kept: keep.length, failed, failedTracked: tracked - disposed, listeners: held.filter((t) => t.f.length > 0).length }));'
  ].join("\n");
  const r = spawnSync(process.execPath, ["--expose-gc", "--input-type=module", "-e", src, workerUrl, harness], { encoding: "utf8", timeout: 60000 });
  assert.equal(r.status, 0, r.stderr);
  return JSON.parse(r.stdout.trim());
}
test("W8-F20-6. (fails on old, 0 tracked) 64 shared consumers on a kept handle, disposed, their API objects kept, and 16 constructions that fail on a transport that keeps the listener: 80 copies tracked, none left after 3 settles", T, () => {
  const r = w8f20child();
  assert.equal(r.kept, 64, "coverage floor: 64 consumers kept");
  assert.equal(r.tracked, 64, "copies tracked (one 96-word array per consumer)");
  assert.deepEqual([r.failed, r.failedTracked, r.listeners], [16, 16, 16], "coverage floor: failed constructions, their copies, transports that keep a listener");
  assert.equal(r.size, 0, "copies still alive after 3 settles");
});

// F20-7: held() must read the private copy as soon as the lane is sealed. 3 records are accepted, 1 is in flight; the peer still
// finds room after terminate(), but that record is behind the seal.
for (const slab of [false, true]) test("W8-F20-7. (guard) " + (slab ? "slab" : "fixed") + " lane: pending read inside onRecord, after terminate() and one late push of the peer, is 3 and not 4; the drains give 1,2,0", T, () => {
  const x = w8f20rig(), L = slab ? { capacity: 8, words: 1, slotWords: 2 } : { capacity: 8, words: 1 }, seen = [], got = [];
  const c = mailbox(x.h, L, { role: "consumer", mode: "shared", id: 0, onRecord(a, o) {
    got.push(a[o]);
    if (got.length === 1) { x.h.terminate(); seen.push(put(99), c.pending); }
  } });
  const p = mailbox(x.peer, L, { role: "producer", mode: "shared", id: 0 });
  const put = (v) => slab ? p.pushSlab([v, v], 0, 2, [v], 0) : p.push([v], 0);
  for (let i = 1; i <= 3; i++) assert.equal(put(i), 0, "control: push " + i);
  assert.deepEqual([c.drain(), c.drain(), c.drain()], [1, 2, 0], "drains");
  assert.deepEqual(seen, [0, 3], "the late push was accepted (control); pending");
  assert.deepEqual(got, [1, 2, 3], "records");
});
