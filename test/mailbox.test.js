// test/mailbox.test.js -- unit tests for the mailbox() SPSC lane
// (shared path). Written from the B1 spec, not from the implementation.
// Expected values come from the spec's layout table and from hand arithmetic
// noted next to each case.

import { test } from "node:test";
import { spawnSync } from "node:child_process";
import { pathToFileURL, fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync, openSync, closeSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { splice, importText } from "./torture/parity-trace.mjs";
import { syncPair, settle, makeTracker, NOOP_CLEANUP } from "./torture/harness.mjs";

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

test("wrap at 2^31: compares are (a - b) | 0", T, () => {
  const CAP = 4, [a, b] = syncPair(true);
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(a, { capacity: CAP, words: 1 }, { role: "producer", mode: "shared" });
  const i32 = new Int32Array(sab);
  Atomics.store(i32, HEAD, 0x7ffffffe); Atomics.store(i32, TAIL, 0x7ffffffe);
  const seen = [], heads = [], pos0 = 0x7ffffffe;
  const cons = mailbox(b, { capacity: CAP, words: 1 }, {
    role: "consumer", mode: "shared",
    onRecord: (arr, off) => { seen.push(arr[off]); heads.push(Atomics.load(i32, HEAD)); },
  });
  for (let i = 0; i < CAP; i++) assert.equal(prod.push([100 + i], 0), 0, "push " + i);
  assert.equal(prod.push([555], 0), 1, "FULL across the wrap");
  assert.equal(cons.drain(), CAP);
  assert.deepEqual(seen, [100, 101, 102, 103]);
  // positions pos0, pos0+1, pos0+2, pos0+3 as int32 (wrap past 0x7fffffff)
  assert.deepEqual(heads, [0, 1, 2, 3].map((k) => (pos0 + k) | 0));
  assert.equal(prod.push([777], 0), 0);
  assert.equal(cons.drain(), 1);
  assert.equal(seen[4], 777);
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
  assert.deepEqual(Object.keys(NS).sort(), ["VERSION", "default", "defineWorker", "frameChannel", "mailbox"]);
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
  assert.equal(b._t.get("lw:mb:sab").size, 1, "only the capture listener is left");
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
  assert.throws(() => cons6(t), /off-boom/);
  // B3a: the number of on() calls that returned, not a fixed 1 (the sab replay runs inside on()).
  assert.equal(t.onRet, 1);
  assert.equal(t.offCalls, t.onRet, "each off that exists ran exactly once");
  freeAfter6(t, "consumer");
});

test("E6 A4: consumer listener detach throws; attached; dispose does not re-call off", T, () => {
  const msg = validSabMsg();
  const t = fake6();
  const c = cons6(t);
  assert.throws(() => t.h.get("lw:mb:sab")(msg), /off-boom/);
  assert.equal(c.attached, true);
  assert.equal(t.offCalls, 1);
  // B3a: dispose now runs the remaining (rec) off, which throws; sab off is not re-called.
  assert.throws(() => c.dispose(), /off-boom/);
  assert.equal(t.offCalls, 2, "sab off not called a second time; rec off once");
  assert.doesNotThrow(() => c.dispose());
  assert.equal(t.offCalls, 2);
  freeAfter6(t, "consumer");
});

test("E6 A5: producer ctor, post throws: post-boom wins, off once, id freed", T, () => {
  const t = fake6({ post(type) { if (type === "lw:mb:sab") throw new Error("post-boom"); } });
  assert.throws(() => prod6(t), /post-boom/);
  assert.equal(t.onRet, 3, "producer installs hello + ack + nak");
  assert.equal(t.offCalls, 3);
  freeAfter6(t, "producer");
});

test("E6 A6: producer dispose() throws off once; second no-op; push RETIRED; id freed", T, () => {
  const t = fake6();
  const p = prod6(t);
  assert.equal(t.onRet, 3);
  assert.throws(() => p.dispose(), /off-boom/);
  assert.doesNotThrow(() => p.dispose());
  assert.equal(t.offCalls, 3);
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
    assert.deepEqual(Object.keys(e.data).sort(), ["id", "v"]);
    assert.equal(e.data.id, 0);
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

test("B3a A5: corrupt TAIL kills the lane; a leftover listener of a throwing off() stays inert", T, () => {
  const msg = validSabMsg();
  const posts = [];
  const t = fake6({ post(type, d) { posts.push({ type, data: d }); } });
  const c = cons6(t);
  assert.throws(() => t.h.get("lw:mb:sab")(msg), /off-boom/);   // attach, then the sab off() throws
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
  assert.equal(t.offCalls, 1, "the sab off() is not called again");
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
    await settle(); await settle();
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
  assert.equal(prod.push([2], 0), 0);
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

// o: credit is spent only after post() returned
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
    ['offAck = onOff("lw:mb:ack", function (m) {\n        if (gate > 0 || !m || m.id !== id || m.gen !== 1) return;\n        opened();',
     'offAck = onOff("lw:mb:ack", function (m) {\n        if (gate > 0 || !m || m.id !== id || m.gen !== 1) return;'],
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
  const mb = await mutantCut("// A sync transport may have attached inside post (offSab already null).", "dead = true; ");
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

const BIG = 2 ** 31 - 4;   // 2147483644: the counters wrap Int32 after 4 more pushes
const L_CACHE = "if (((t - i32[34]) >>> 0) >= cap) {";
const L_RELOAD = "var h = Atomics.load(i32, 0), d = (t - h) >>> 0;";
// From B3b-1 on, full() reads STATE before it refuses.
const L_FULLFN = "var full = function (ok) { if (ok && Atomics.load(i32, 65) === 0) return 1; retire(false); return 4; };";
const L_ARMED = "if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);";
const L_TAIL = "Atomics.store(i32, 32, (t + 1) | 0);";

// A1: CAP 8, HEAD = TAIL = 2^31 - 4, word 34 = 0 (stale cache). Nine pushes: 8 OK then FULL
// (hand: the ring holds CAP = 8). The reload stores HEAD into word 34, so it reads 2^31 - 4.
// drain() reads TAIL - HEAD = 8 (<= CAP, no kill) and returns the 8 values in order.
function gA1(mb) {
  const [a, b] = syncPair(true), recs = [];
  let sab = null; b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mb(a, { capacity: 8, words: 1 }, { role: "producer", mode: "shared" });
  const cons = mb(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared", onRecord: (x, o) => { recs.push(x[o]); } });
  const i32 = new Int32Array(sab);
  Atomics.store(i32, HEAD, BIG); Atomics.store(i32, TAIL, BIG); Atomics.store(i32, HEADC, 0);
  const out = [];
  for (let i = 0; i < 9; i++) out.push(prod.push([100 + i], 0));
  assert.deepEqual(out, [0, 0, 0, 0, 0, 0, 0, 0, 1], "A1: 8 OK then FULL");
  assert.equal(Atomics.load(i32, HEADC), BIG, "A1: the reload stored HEAD in word 34");
  Atomics.store(i32, HEADC, 0);
  assert.equal(prod.push([999], 0), 1, "A1: still FULL");
  assert.equal(Atomics.load(i32, HEADC), 0, "A1: FULL does not store word 34");
  assert.equal(cons.drain(), 8, "A1: drain delivers 8");
  assert.deepEqual(recs, [100, 101, 102, 103, 104, 105, 106, 107], "A1: values in order");
}
test("B3-L A1: stale word 34 at a wrapped seed: 8 OK + FULL, word 34 = HEAD, drain 8 in order", T, () => gA1(mailbox));
test("B3-L A1 control: bareEq (cache check is (t - w34) | 0 === cap) -> 9 OK -> A1 FAILS", T, async () => {
  const mb = await mutant([L_CACHE, "if (((t - i32[34]) | 0) === cap) {"]);
  assert.throws(() => gA1(mb), /A1: 8 OK then FULL/);
});

// A2: after FULL, one record is drained (onRecord throws on the second, so HEAD moves once);
// the next two pushes are [OK, FULL]. Word 34 is seeded with the seed so the cache is valid.
function gA2(mb, seed) {
  const [a, b] = syncPair(true); let sab = null, calls = 0;
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mb(a, { capacity: 8, words: 1 }, { role: "producer", mode: "shared" });
  const cons = mb(b, { capacity: 8, words: 1 }, { role: "consumer", mode: "shared",
    onRecord() { if (++calls === 2) throw new Error("stop"); } });
  const i32 = new Int32Array(sab);
  Atomics.store(i32, HEAD, seed); Atomics.store(i32, TAIL, seed); Atomics.store(i32, HEADC, seed);
  for (let i = 0; i < 8; i++) assert.equal(prod.push([i], 0), 0, "A2: fill " + i);
  assert.equal(prod.push([8], 0), 1, "A2: FULL");
  assert.throws(() => cons.drain(), /stop/);
  assert.equal(Atomics.load(i32, HEAD), (seed + 1) | 0, "A2 precondition: exactly one record drained");
  assert.deepEqual([prod.push([9], 0), prod.push([10], 0)], [0, 1], "A2: after one drain: [OK, FULL]");
}
test("B3-L A2: FULL then one record drained: next pushes are [OK, FULL] (seed 0 and 2^31 - 4)", T, () => {
  gA2(mailbox, 0); gA2(mailbox, BIG);
});
test("B3-L A2 control: noReload (reload reads word 34, not HEAD) -> [FULL, FULL] at both seeds", T, async () => {
  const mb = await mutant([L_RELOAD, "var h = Atomics.load(i32, 34), d = (t - h) >>> 0;"]);
  assert.throws(() => gA2(mb, 0), /A2: after one drain/);
  assert.throws(() => gA2(mb, BIG), /A2: after one drain/);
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
  assert.equal(offs, 3, "A4: exactly 3 off() calls");
  assert.equal(prod.push([98], 0), 4, "A4: second push returns RETIRED");
  assert.doesNotThrow(() => prod.dispose());
  assert.equal(offs, 3, "A4: dispose after retire calls no off()");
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
  const mb = await mutant([L_RELOAD, "var h = i32[0], d = (t - h) >>> 0;"]);
  assert.throws(() => gA4r(mb), /A4r: the reload loads HEAD/);
});
const refuseOnly = () => mutant([L_FULLFN, "var full = function (ok) { return 1; };"]);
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
// Each lane's sab offer object (the producer's `meta`) is tracked; after 2 settles none remains
// only if the retire freed the listeners. Child node: plain `npm test` has no --expose-gc.
function a4ret(text) {
  const harness = pathToFileURL(fileURLToPath(import.meta.url).replace(/test[\\/][^\\/]+$/, "test/torture/harness.mjs")).href;
  const src = [
    'import { readFileSync } from "node:fs";',
    'const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));',
    'const { syncPair, settle, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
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
    'await settle(); await settle();',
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
test("B3-L A4 retention: 64 corrupted lanes on a kept-alive transport leave nothing tracked after 2 settles", T, () => gA4ret(SRC));
test("B3-L A4 retention control: refuseOnly keeps the lanes' listeners, so tracked state stays > 0", T, () => {
  const r = a4ret(splice(SRC, L_FULLFN, "var full = function (ok) { return 1; };"));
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
const L_ACKPOST = 'if (!sealed) transport.post("lw:mb:ack", { id: id, gen: 1, delivered: fbHead, attached: pv !== null });';
const L_REGGUARD = "if (!sealed) reg.delete(id);";
const L_HC = "hc = new Int32Array(96);";
const L_FULL_NOSTATE = "var full = function (ok) { if (ok) return 1; retire(false); return 4; };";   // L_FULLFN minus the STATE read
const L_DEFER = "if (draining) { spv = pv; pv = null; } else i32 = hc;";
const L_TAILRD = "hc[32] = Atomics.load(i32, 32);";
const L_FBNRD = "hc[33] = Atomics.load(i32, 33);";
const L_GAP = "if (d > 0 || sealed) kill();";
const L_CATCH = "// A sync transport may have attached inside post (offSab already null).";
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
  const M = await mutantMod([L_HC, "hc = i32;"]);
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
    const [a, b] = syncPair(true); let sab = null;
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
    const [a, b] = syncPair(true); let sab = null;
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
    'const { settle, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);',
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
    'await settle(); await settle();',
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
test("B3b A4: 64 SAB + 64 transfer pairs, terminate(), drain, no dispose(): nothing retained after 2 settles", TB, () => gA4b(SRC));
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
  const [a, b] = syncPair(true); let sab = null, boom = true;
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
