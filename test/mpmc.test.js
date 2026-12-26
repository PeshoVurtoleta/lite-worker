// test/mpmc.test.js -- main's end of mpmc(), its wrap at 2^30 included. Written from the design
// of mpmc() and its contract, not from the implementation: every number is worked out next to the case that uses it.
// Each check is a function of the module under test, so that a mutant of Worker.js can be run through it
// (table at the end).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { splice, importText } from "./torture/parity-trace.mjs";
import { syncPair, pairTyped, xorshift32 } from "./torture/harness.mjs";
import {
  scriptWorker, spyAtomics, withAtomics, geometry,
  DEQ, ENQ, EPOCH, WAITERS, STATE, CAP, WORDS, TYPE, GEN, CELLS,
} from "./tools/mpmc-rig.mjs";

const NS = await import("../Worker.js");
const T = { timeout: 30000 };
const ERR = (e) => e instanceof Error && e.message.startsWith("lite-worker: mpmc");

// --- helpers ----------------------------------------------------------------

// Listeners a queue has on a transport, and its entries in the handle's registry.
const listeners = (t) => { let n = 0; t._t.forEach((s) => { n += s.size; }); return n; };
const entries = (t) => (t.__lwMq === undefined ? 0 : t.__lwMq.size);

// Record the posts of a transport; `before(type, data)` runs ahead of each and may throw.
function tap(t, before) {
  const log = [], p0 = t.post.bind(t);
  t.post = (type, data) => {
    log.push({ type, data: data !== null && typeof data === "object" ? { ...data } : data });
    if (before) before(type, data);
    return p0(type, data);
  };
  return log;
}

// A queue on a sync pair with one attached scripted worker.
function rig(M, layout, options) {
  const [a, b] = syncPair(true);
  const q = M.mpmc(layout, options);
  const w = scriptWorker(b, layout, { id: (options && options.id) || 0 });
  q.join(a);
  assert.ok(w.sab, "rig: the worker got a gen");
  return { a, b, q, w };
}

// Claim, own, mark: what a worker does with a job it finishes at once.
function finish(w) {
  const t = w.claim();
  assert.ok(t >= 0, "rig: a job to claim");
  w.own(t); w.mark(t);
  return t;
}

const table = (w, layout) => Array.from(new Uint8Array(w.sab, geometry(layout.capacity, layout.words, layout.type).T));
const turn = () => new Promise((r) => setImmediate(r));

// The verdicts of waitAsync promises. On Node 22 neither their timeout nor a pending wait keeps the event loop
// alive (the runner then cancels the rest of the file), so a timer holds it until they are in.
async function verdicts(waits) {
  const hold = setTimeout(() => {}, 5000);
  try { return await Promise.all(waits.map((x) => x.value)); } finally { clearTimeout(hold); }
}

// ===========================================================================
// Checks
// ===========================================================================
const C = {};

// --- A1 geometry and validation ---------------------------------------------

// {2,1,i32}: T = (640+16+127)&~127 = 768, stride 8+8 = 16, 768+32 = 800 -> 896.
// {8,3,f64}: T = (640+64+127)&~127 = 768, stride 8+24 = 32, 768+256 = 1024; slot 1's payload at
// Float64 offset (32+8)/8 = 5 from T.
C.geometry = (M) => {
  {
    const { q, w } = rig(M, { capacity: 2, words: 1 });
    assert.equal(w.sab.byteLength, 896, "geometry: byteLength of {2,1,i32}");
    q.push([11], 0); q.push([22], 0);
    const i32 = new Int32Array(w.sab);
    const seen = new Map();
    for (let n = 0; n < 2; n++) { const t = w.claim(); seen.set(t & 1, t); }
    assert.deepEqual([...seen.keys()].sort(), [0, 1], "geometry: two slots");
    for (let s = 0; s < 2; s++) {
      const at = (768 + s * 16) / 4, want = (seen.get(s) === q.ticket ? 22 : 11);
      assert.equal(i32[at], 0, "geometry: OWNER of slot " + s);
      assert.equal(i32[at + 1], 1, "geometry: LENGTH of slot " + s + " (i32)");
      assert.equal(i32[at + 2], want, "geometry: payload of slot " + s + " (i32)");
    }
  }
  {
    const { q, w } = rig(M, { capacity: 8, words: 3, type: "f64" });
    assert.equal(w.sab.byteLength, 1024, "geometry: byteLength of {8,3,f64}");
    let got = null;
    for (let n = 0; n < 8; n++) {
      assert.equal(q.push([n + 0.5, n + 0.25, n + 0.125], 0), 0);
      if ((q.ticket & 7) === 1) got = n;
    }
    assert.notEqual(got, null, "geometry: one of 8 jobs is in slot 1");
    const f64 = new Float64Array(w.sab);
    assert.deepEqual([f64[96 + 5], f64[96 + 6], f64[96 + 7]], [got + 0.5, got + 0.25, got + 0.125],
      "geometry: slot 1 payload at Float64 offset 5 from T = 768");
  }
};

C.header = (M) => {
  for (const [capacity, words, type] of [[2, 1, "i32"], [8, 3, "f64"], [4, 5, "i32"]]) {
    const { q, w } = rig(M, { capacity, words, type });
    const i32 = w.i32;
    assert.ok(w.sab instanceof SharedArrayBuffer, "header: a SharedArrayBuffer");
    assert.equal(w.sab.byteLength, geometry(capacity, words, type).bytes, "geometry: byteLength by the formula");
    assert.deepEqual([i32[DEQ], i32[ENQ], i32[EPOCH], i32[WAITERS], i32[STATE]], [0, 0, 0, 0, 0]);
    assert.deepEqual([i32[CAP], i32[WORDS], i32[TYPE], i32[GEN]], [capacity, words, type === "f64" ? 1 : 0, 1]);
    for (let p = 0; p < capacity; p++) assert.equal(i32[CELLS + 2 * p], p, "header: seq seed of cell " + p);
    assert.equal(w.gen.g, 1, "header: the first generation is 1");
    q.dispose();
  }
};

C.layoutValidation = (M) => {
  class L { constructor() { this.capacity = 4; this.words = 1; } }
  const sym = { capacity: 4, words: 1 }; sym[Symbol("s")] = 1;
  const bad = [undefined, null, 4, "x", [], new L(), sym, Object.create({ capacity: 4, words: 1 }),
    { capacity: 4, words: 1, extra: 1 }, { words: 1 }, { capacity: 4 },
    { capacity: 4, words: 1, type: "f32" }, { capacity: 4, words: 1, type: null }, { capacity: 4, words: 1, type: 1 }];
  for (const capacity of [0, 1, 3, -4, 6, 2.5, 131072, "4", NaN, Infinity, null]) bad.push({ capacity, words: 1 });
  for (const words of [0, -1, 1.5, "1", NaN, Infinity, null]) bad.push({ capacity: 4, words });
  // Over 2^30 bytes: stride 8 + 16384 = 16392, x 65536 slots = 1,074,266,112 > 1,073,741,824.
  bad.push({ capacity: 65536, words: 4096 }, { capacity: 65536, words: 2048, type: "f64" });
  bad.forEach((layout, i) => assert.throws(() => M.mpmc(layout), ERR, "bad layout #" + i + " " + String(JSON.stringify(layout))));
  for (const layout of [{ capacity: 2, words: 1 }, { capacity: 65536, words: 1 }, { capacity: 4, words: 2, type: "f64" }]) {
    M.mpmc(layout).dispose();
  }
};

C.optionValidation = (M) => {
  const L = { capacity: 4, words: 1 };
  const bad = [null, 1, "auto", [], { extra: 1 }, { maxReissue: 1 }, { wake: "auto" }, { Mode: "auto" },
    { mode: "bogus" }, { mode: null }, { mode: 1 }, Object.create({ mode: "auto" }),
    { id: -1 }, { id: 2 ** 30 }, { id: 1.5 }, { id: "0" }, { id: NaN }, { id: null }];
  bad.forEach((o, i) => assert.throws(() => M.mpmc(L, o), ERR, "bad options #" + i + " " + String(JSON.stringify(o))));
  {
    const q = M.mpmc(L, { mode: "transfer" });
    assert.equal(q.mode, "transfer", "mode transfer is built");
    q.dispose();
  }
  for (const o of [undefined, {}, { mode: "auto" }, { mode: "shared" }, { id: 0 }, { id: 2 ** 30 - 1 }, { maxReissues: 0 }, { maxReissues: undefined }]) {
    const q = M.mpmc(L, o);
    assert.equal(q.mode, "shared", "mode");
    q.dispose();
  }
};

C.noSharedMemory = (M) => {
  const L = { capacity: 4, words: 1 };
  // "shared" asked for throws; "auto", the default, gives "transfer" (AM3).
  const check = (what) => {
    assert.throws(() => M.mpmc(L, { mode: "shared" }), (e) => ERR(e) && /SharedArrayBuffer|isolat/.test(e.message), what + " shared");
    for (const o of [undefined, { mode: "auto" }]) {
      const q = M.mpmc(L, o);
      assert.equal(q.mode, "transfer", what + " " + JSON.stringify(o));
      q.dispose();
    }
  };
  const sabD = Object.getOwnPropertyDescriptor(globalThis, "SharedArrayBuffer");
  delete globalThis.SharedArrayBuffer;
  try { check("no SharedArrayBuffer"); } finally { Object.defineProperty(globalThis, "SharedArrayBuffer", sabD); }
  const coiD = Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated");
  Object.defineProperty(globalThis, "crossOriginIsolated", { value: false, configurable: true });
  try { check("not isolated"); } finally {
    if (coiD) Object.defineProperty(globalThis, "crossOriginIsolated", coiD);
    else delete globalThis.crossOriginIsolated;
  }
};

C.freshGetters = (M) => {
  const q = M.mpmc({ capacity: 4, words: 1 });
  assert.equal(q.ticket, -1, "ticket before the first accepted push");
  assert.equal(q.pending, 0);
  assert.equal(q.held, 0);
  assert.equal(q.dupes, 0);
  assert.equal(q.reissued, 0);
  assert.equal(q.workers, 0);
  assert.equal(q.takeExhausted(), -1, "takeExhausted() on a new queue");
  q.dispose();
};

// --- A2 handshake -------------------------------------------------------------

C.mainFirst = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L), log = tap(a);
  q.join(a);   // nobody listens on b yet
  const w = scriptWorker(b, L);
  assert.equal(q.workers, 0);
  w.hello();
  assert.equal(w.gens.length, 1, "main first: one gen");
  assert.equal(w.wid, 1);
  assert.equal(q.workers, 1);
  assert.deepEqual(log.map((m) => m.type), ["lw:mq:join", "lw:mq:gen"]);
  assert.deepEqual(log[0].data, { id: 0 }, "join carries no wid and no sab");
  assert.deepEqual([log[1].data.id, log[1].data.k, log[1].data.w, log[1].data.g], [0, 1, 1, 1]);
  q.dispose();
};

C.workerFirst = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const w = scriptWorker(b, L, { id: 7 });
  w.hello();   // lost: join() has not run
  const q = M.mpmc(L, { id: 7 });
  q.join(a);
  assert.equal(w.joins.length, 1);
  assert.equal(w.gens.length, 1, "worker first: one gen");
  assert.equal(w.gens[0].id, 7);
  assert.equal(q.workers, 1);
  q.dispose();
  assert.deepEqual(w.ends, [{ id: 7, k: 1, w: 1 }]);
};

C.crossed = async (M) => {
  const [a, b] = pairTyped(), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  const w = scriptWorker(b, L);
  q.join(a); w.hello();   // both in flight: the worker answers the join too, so main sees two hellos
  await turn();
  assert.equal(w.joins.length, 1);
  assert.equal(w.gens.length, 1, "crossed: one gen for two hellos of one k");
  assert.equal(q.workers, 1);
  q.dispose();
  await turn();
  assert.equal(w.ends.length, 1);
};

C.wids = (M) => {
  const [a, b] = syncPair(true), [a2, b2] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  const w1 = scriptWorker(b, L, { k: 1, autoHello: false }), w2 = scriptWorker(b, L, { k: 2, autoHello: false });
  q.join(a);
  w1.hello(); w2.hello();
  assert.deepEqual([w1.wid, w2.wid], [1, 2], "the second end on a handle gets wid 2");
  w1.hello(); w2.hello(); w1.hello();
  assert.deepEqual([w1.gens.length, w2.gens.length], [1, 1], "a repeated hello gives no second gen");
  assert.equal(q.workers, 2);
  assert.ok(w1.sab === w2.sab, "one generation, one buffer");
  w1.no(); w2.left();
  const w3 = scriptWorker(b, L, { k: 3, autoHello: false });
  w3.hello();
  const x = scriptWorker(b2, L, { k: 1, autoHello: false });
  q.join(a2); x.hello();
  assert.deepEqual([w3.wid, x.wid], [3, 4], "wids are never reused over the queue's life");
  assert.equal(q.workers, 2);
  q.dispose();
};

C.ignored = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L, { id: 3 });
  q.join(a);
  const log = tap(a);
  const junk = [undefined, null, 3, "x", true, [], {}, { id: 3 }, { k: 1 }, { id: 4, k: 1 }, { id: "3", k: 1 },
    { id: 3, k: "1" }, { id: 3, k: 1.5 }, { id: 3, k: -1 }, { id: 3, k: NaN }, { id: 3, k: null }];
  for (const d of junk) b.post("lw:mq:hello", d);
  assert.equal(log.length, 0, "foreign ids and malformed hellos send nothing");
  assert.equal(q.workers, 0);
  const w = scriptWorker(b, L, { id: 3 });
  w.hello();
  assert.equal(w.wid, 1, "junk used up no wid");
  for (const type of ["lw:mq:no", "lw:mq:left"]) {
    for (const d of junk) b.post(type, d);
    b.post(type, { id: 4, k: 1, why: "other queue" });
    b.post(type, { id: 3, k: 9, why: "unknown end" });
  }
  assert.equal(q.workers, 1, "foreign or malformed no / left change nothing");
  q.dispose();
};

C.noAndLeft = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  const w1 = scriptWorker(b, L, { k: 1, autoHello: false }), w2 = scriptWorker(b, L, { k: 2, autoHello: false });
  q.join(a); w1.hello(); w2.hello();
  assert.equal(q.workers, 2);
  w1.no();
  assert.equal(q.workers, 1, "no lowers workers");
  w1.no();
  assert.equal(q.workers, 1, "a second no of one end changes nothing");
  w2.left();
  assert.equal(q.workers, 0, "left lowers workers");
  w2.left(); w1.left();
  assert.equal(q.workers, 0);
  q.dispose();
};

// Contract PICK: the k keeps its wid, is not counted, and its next hello sends gen again. Whether the
// throw comes back out of the hello delivery is not specified, so it is caught here.
C.genThrows = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  let fail = 1;
  const log = tap(a, (type) => { if (type === "lw:mq:gen" && fail-- > 0) throw new Error("gen post"); });
  const w = scriptWorker(b, L, { autoHello: false });
  q.join(a);
  try { w.hello(); } catch (e) { assert.equal(e.message, "gen post"); }
  assert.equal(w.gens.length, 0);
  assert.equal(q.workers, 0, "a gen that was not sent is not counted");
  w.hello();
  assert.equal(w.gens.length, 1, "the next hello sends gen again");
  assert.equal(q.workers, 1);
  const sent = log.filter((m) => m.type === "lw:mq:gen");
  assert.deepEqual(sent.map((m) => m.data.w), [1, 1], "the k keeps its wid");
  q.dispose();
};

C.joinThrows = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  let fail = 1, during = -1;
  tap(a, (type) => { if (type === "lw:mq:join" && fail-- > 0) { during = listeners(a); throw new Error("join post"); } });
  assert.throws(() => q.join(a), /join post/);
  assert.ok(during > 0, "the listeners are installed before join is posted");
  assert.equal(listeners(a), 0, "a join() that throws takes its listeners back");
  assert.equal(entries(a), 0, "a join() that throws takes its entry back");
  const w = scriptWorker(b, L);
  q.join(a);
  assert.equal(w.gens.length, 1, "the handle can join again");
  q.dispose();

  // the same when the second on() throws
  const [c] = syncPair(true), q2 = M.mpmc(L), on0 = c.on.bind(c);
  let n = 0;
  c.on = (type, fn) => { if (++n === 2) throw new Error("on threw"); return on0(type, fn); };
  assert.throws(() => q2.join(c), /on threw/);
  assert.equal(listeners(c), 0, "a join() that throws half way takes its listeners back");
  assert.equal(entries(c), 0);
  q2.dispose();
};

C.joinErrors = (M) => {
  const L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  for (const bad of [undefined, null, 3, "h", {}, { post() {} }, { on() { return () => {}; } }]) {
    assert.throws(() => q.join(bad), ERR, "join(" + String(bad && Object.keys(bad)) + ") without post / on");
  }
  const h = M.defineWorker(() => {});
  h.destroy();
  assert.throws(() => q.join(h), ERR, "join() on a destroyed handle");
  const [a] = syncPair(true);
  q.join(a);
  const n = listeners(a);
  assert.throws(() => q.join(a), ERR, "join() twice on one handle");
  assert.deepEqual([listeners(a), entries(a)], [n, 1]);
  const same = M.mpmc(L);
  assert.throws(() => same.join(a), ERR, "another live queue with the same id on the handle");
  assert.deepEqual([listeners(a), entries(a)], [n, 1]);
  const other = M.mpmc(L, { id: 1 });
  other.join(a);
  assert.deepEqual([listeners(a), entries(a)], [2 * n, 2], "another id shares the handle");
  q.dispose();
  same.join(a);   // the id is free again
  assert.equal(entries(a), 2);
  same.dispose(); other.dispose();
  assert.deepEqual([listeners(a), entries(a)], [0, 0]);
  assert.throws(() => q.join(syncPair(true)[0]), ERR, "join() after dispose()");
};

C.registry = (M) => {
  const h = M.defineWorker(() => {});
  assert.ok(Object.prototype.hasOwnProperty.call(h, "__lwMq"), "__lwMq is declared by the constructor");
  assert.equal(h.__lwMq, undefined);
  const q = M.mpmc({ capacity: 4, words: 1 }, { id: 5 });
  q.join(h);
  assert.ok(h.__lwMq instanceof Map, "a Map");
  assert.deepEqual([...h.__lwMq.keys()], [5]);
  assert.equal(typeof h.__lwMq.get(5), "function");
  q.dispose();
  assert.equal(h.__lwMq.size, 0);
  h.destroy();
  // a plain transport gets the same registry
  const [a] = syncPair(true), r = M.mpmc({ capacity: 4, words: 1 });
  assert.equal(entries(a), 0);
  r.join(a);
  assert.equal(entries(a), 1);
  r.dispose();
  assert.equal(entries(a), 0);
};

// --- A3 codes, settle, held, src ---------------------------------------------

C.codesAndSettle = (M) => {
  const { q } = rig(M, { capacity: 4, words: 1 });
  const codes = [], tickets = [];
  for (let i = 0; i < 5; i++) {
    codes.push(q.push([i], 0));
    if (codes[i] === 0) tickets.push(q.ticket);
  }
  assert.deepEqual(codes, [0, 0, 0, 0, 1]);
  assert.equal(q.ticket, tickets[3], "a push that did not return 0 leaves ticket alone");
  // first use of each of 4 slots: use 0, so the tickets are the slot numbers
  assert.deepEqual([...tickets].sort(), [0, 1, 2, 3], "first tickets: use 0, one per slot");
  assert.equal(q.pending, 4);
  assert.equal(q.settle(tickets[0]), true);
  assert.equal(q.dupes, 0);
  assert.equal(q.settle(tickets[0]), false, "second settle");
  assert.equal(q.dupes, 1);
  assert.equal(q.pending, 3);
};

C.heldUntilMark = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  for (let i = 0; i < 4; i++) q.push([i], 0);
  const t = w.claim(); w.own(t);
  assert.equal(q.settle(t), true);
  assert.equal(q.held, 1, "held: settled before the mark, the slot is still in use");
  assert.equal(q.push([9], 0), 1, "settled before the mark: FULL");
  w.mark(t);
  assert.equal(q.push([9], 0), 0, "after the mark push() reaps the slot");
  assert.equal(w.slotOf(q.ticket), w.slotOf(t), "the reaped slot");
  assert.equal(q.ticket, w.slotOf(t) | (1 << 2), "use 1 of that slot");
  assert.equal(q.held, 0);

  // the held getter reaps on its own
  const u = w.claim(); w.own(u);
  q.settle(u);
  assert.equal(q.held, 1);
  w.mark(u);
  assert.equal(q.held, 0, "held reaps");
  // marked before settle: free at once
  const v = finish(w);
  q.settle(v);
  assert.equal(q.held, 0);
  assert.equal(q.push([10], 0), 0);
};

C.unclaimedReused = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  for (let i = 0; i < 4; i++) q.push([i], 0);
  const t = finish(w);                      // the slot's OWNER word now holds -1
  q.settle(t);
  assert.equal(q.push([9], 0), 0);
  const u = q.ticket;
  assert.equal(w.slotOf(u), w.slotOf(t));
  assert.equal(q.settle(u), true);          // nobody has claimed it
  assert.equal(q.held, 1, "reused slot: an unclaimed settled job is held, the old mark must not free it");
  assert.equal(q.push([10], 0), 1);
  assert.equal(w.ownerOf(u), 0, "reused slot: OWNER 0 as published");
  for (let n = 0; n < 3; n++) w.claim();
  assert.equal(finish(w), u);
  assert.equal(q.held, 0);
  assert.equal(q.push([10], 0), 0);
};

C.settleNonTickets = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  const non = [-1, -4, 1.5, NaN, undefined, null, "0", Infinity, 4, 2 ** 30, 2 ** 31, 2 ** 32];
  let dupes = 0;
  const all = (when) => {
    for (const x of non) {
      assert.equal(q.settle(x), false, when + ": settle(" + String(x) + ")");
      assert.equal(q.dupes, ++dupes, when + ": dupes after settle(" + String(x) + ")");
    }
  };
  all("fresh");                             // every slot free
  for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0);
  assert.equal(q.pending, 4, "settle of a non-ticket freed nothing");
  assert.equal(q.push([4], 0), 1, "settle of a non-ticket freed no slot");
  for (let i = 0; i < 4; i++) q.settle(finish(w));
  all("all settled");
  assert.equal(q.held, 0);
  for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0);
  assert.equal(q.push([4], 0), 1);
};

const BOOM = () => { throw new Error("src threw"); };

C.srcThrows = (M) => {
  const { q, w } = rig(M, { capacity: 2, words: 2 });
  assert.equal(q.push([1, 2], 0), 0);
  const first = q.ticket;
  for (let i = 0; i < 3; i++) {
    const src = { 0: 7, get 1() { return BOOM(); } };
    assert.throws(() => q.push(src, 0), /src threw/, "src threw: no slot lost, so push " + i + " still reads src");
  }
  assert.equal(q.pending, 1);
  assert.equal(q.push([3, 4], 0), 0, "src threw: no slot lost");
  const second = q.ticket;
  assert.equal(second >>> 1, 0, "a push that did not return 0 used up no counter value");
  assert.notEqual(second, first);
  assert.equal(q.push([5, 6], 0), 1);
  assert.equal(w.claim(), first);
  assert.equal(w.claim(), second);
  assert.equal(w.claim(), -1, "no ticket was left in the ring");
  assert.deepEqual(w.payload(first), [1, 2]);
  assert.deepEqual(w.payload(second), [3, 4]);
};

C.srcTakesLastSlot = (M) => {
  const { q } = rig(M, { capacity: 2, words: 1 });
  assert.equal(q.push([1], 0), 0);
  let inner = -1;
  const outer = q.push({ get 0() { inner = q.push([2], 0); return 3; } }, 0);
  assert.deepEqual([inner, outer], [1, 0], "the slot is taken before src is read: the push inside finds FULL");
};

C.srcPushes = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 2 });
  let inner = -1, tInner = -1;
  const src = { 0: 1, get 1() { inner = q.push([30, 40], 0); tInner = q.ticket; return 2; } };
  assert.equal(q.push(src, 0), 0);
  const tOuter = q.ticket;
  assert.equal(inner, 0);
  assert.notEqual(tInner, tOuter, "distinct tickets");
  assert.equal(w.claim(), tInner, "the inner job is published first");
  assert.equal(w.claim(), tOuter);
  assert.equal(w.claim(), -1);
  assert.deepEqual(w.payload(tInner), [30, 40], "each payload its own");
  assert.deepEqual(w.payload(tOuter), [1, 2], "each payload its own");
  assert.equal(q.pending, 2);
  assert.equal(q.push([0, 0], 0), 0);
  assert.equal(q.push([0, 0], 0), 0);
  assert.equal(q.push([0, 0], 0), 1, "no slot lost");
};

C.srcSettles = (M) => {
  const { q, w } = rig(M, { capacity: 2, words: 1 });
  q.push([1], 0);
  const t = finish(w);
  let did = null;
  assert.equal(q.push({ get 0() { did = q.settle(t); return 2; } }, 0), 0);
  assert.equal(did, true);
  const u = q.ticket;
  assert.equal(w.claim(), u);
  assert.deepEqual(w.payload(u), [2]);
  assert.equal(q.push([3], 0), 0, "no slot lost");
  assert.equal(q.push([4], 0), 1);
  assert.equal(q.pending, 2);
};

C.srcDisposes = (M) => {
  const { q, w } = rig(M, { capacity: 2, words: 1 });
  const code = q.push({ get 0() { q.dispose(); return 5; } }, 0);
  assert.equal(code, 4, "disposed inside src: RETIRED");
  assert.equal(q.ticket, -1, "no ticket registered");
  assert.equal(w.claim(), -1, "nothing published into the sealed generation");
};

C.srcDisposesMidCopy = (M) => {
  const L = { capacity: 2, words: 2 };
  const { q, w } = rig(M, L);
  let sealed = null;
  const src = { 0: 5, get 1() { q.dispose(); sealed = table(w, L); return 6; } };
  assert.equal(q.push(src, 0), 4);
  assert.deepEqual(table(w, L), sealed, "written after the seal: src must be copied into main's private table first");
};

// --- lengths, order of codes, published job ------------------------------------

C.lengths = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 3 });
  for (const len of [-1, 4, 1.5, NaN, Infinity, "1", null, 2 ** 32]) {
    assert.equal(q.push([1, 2, 3], 0, len), 3, "length " + String(len));
  }
  assert.equal(q.ticket, -1);
  assert.equal(q.pending, 0);
  assert.equal(w.claim(), -1);
  assert.equal(q.push([7, 8, 9], 0, 0), 0);
  assert.equal(q.push([7, 8, 9], 0, 2), 0);
  assert.equal(q.push([7, 8, 9], 0), 0);
  assert.equal(q.push([7, 8, 9], 0, undefined), 0);
  for (const want of [0, 2, 3, 3]) {
    const t = w.claim();
    assert.equal(w.lengthOf(t), want, "LENGTH");
    assert.deepEqual(w.payload(t, want), [7, 8, 9].slice(0, want));
  }
};

C.codeOrder = (M) => {
  const { q } = rig(M, { capacity: 2, words: 1 });
  q.push([1], 0); q.push([2], 0);
  assert.equal(q.push([3], 0, 9), 3, "length before full");
  assert.equal(q.push([3], 0), 1);
  q.dispose();
  assert.equal(q.push([3], 0, 9), 4, "retired before length");
  assert.equal(q.push([3], 0), 4, "retired before full");
};

C.published = (M) => {
  {
    const { q, w } = rig(M, { capacity: 4, words: 3 });
    assert.equal(q.push([9, 9, -1, 2147483647, -2147483648, 9], 2), 0);
    const t = w.claim();
    assert.equal(t, q.ticket);
    assert.equal(w.ownerOf(t), 0, "OWNER 0 as published");
    assert.equal(w.lengthOf(t), 3);
    assert.deepEqual(w.payload(t), [-1, 2147483647, -2147483648], "offset honoured");
    assert.equal(Atomics.load(w.i32, ENQ), 1);
    assert.equal(Atomics.load(w.i32, CELLS), 4, "the cell is released: seq = p + cap");
  }
  {
    const { q, w } = rig(M, { capacity: 2, words: 4, type: "f64" });
    const vals = [0.1, -0, Number.MAX_SAFE_INTEGER, -1e308];
    assert.equal(q.push(new Float64Array([9, ...vals]), 1), 0);
    const t = w.claim();
    assert.deepStrictEqual(w.payload(t), vals, "f64 values exact");
  }
};

// C-4: FULL also while a consumer sits between its claim and the cell release.
C.cellNotFree = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  for (let i = 0; i < 4; i++) q.push([i], 0);
  const c = w.claimStart();                 // claimed, the cell not released
  w.own(c.ticket); w.mark(c.ticket);
  assert.equal(q.settle(c.ticket), true);   // its slot is free, its cell is not
  const last = q.ticket;
  assert.equal(q.push([9], 0), 1, "cell not free: FULL");
  assert.equal(q.push([9], 0), 1);
  assert.equal(q.ticket, last);
  assert.equal(q.pending, 3);
  assert.equal(q.held, 0);
  w.release(c);
  assert.equal(q.push([9], 0), 0, "the slot went back");
  assert.equal(q.ticket, c.ticket + 4, "the refused pushes used up no counter value");
};

// --- A4 the ticket wraps -------------------------------------------------------

// capacity 65536: the use counter has 30 - 16 = 14 bits, so a slot's ticket value repeats after exactly
// 16,384 uses. 65,535 slots stay unsettled, so one slot takes every cycle: the one with the highest number,
// whose last ticket is 65535 + 16383 * 65536 = 2^30 - 1.
C.wrap = (M) => {
  const CAP_ = 65536, USES = 16384;
  const { q, w } = rig(M, { capacity: CAP_, words: 1 });
  const src = new Int32Array(1);
  for (let i = 0; i < CAP_; i++) if (q.push(src, 0) !== 0) assert.fail("push " + i);
  assert.equal(q.push(src, 0), 1);
  let slotTop = false;
  for (let i = 0; i < CAP_; i++) {
    const t = w.claim(); w.own(t);
    if (t === CAP_ - 1) slotTop = true;
  }
  assert.ok(slotTop, "slot 65535 holds its first job");
  const t0 = CAP_ - 1;
  const seen = new Set();
  let ticket = t0, max = 0;
  for (let use = 0; use < USES; use++) {
    if (use > 0) {
      if (q.push(src, 0) !== 0) assert.fail("push of use " + use);
      ticket = q.ticket;
      if (w.claim() !== ticket) assert.fail("claim of use " + use);
      w.own(ticket);
      if (!(ticket >= 0 && ticket < 2 ** 30)) assert.fail("every ticket >= 0 and < 2^30: use " + use + " gave " + ticket);
    }
    if (ticket !== t0 + use * CAP_) assert.fail("ticket = slot | use << 16: use " + use + " gave " + ticket);
    seen.add(ticket);
    if (ticket > max) max = ticket;
    if (use === USES - 1) break;
    w.mark(ticket);
    if (!q.settle(ticket)) assert.fail("settle of use " + use);
  }
  assert.equal(seen.size, USES, "16,384 distinct values before the repeat");
  assert.equal(max, 2 ** 30 - 1);
  // the slot now runs its 16,384th job: one push before the repeat
  assert.equal(q.settle(t0), false, "the old ticket one push before the wrap");
  w.mark(ticket);
  assert.equal(q.settle(ticket), true);
  assert.equal(q.push(src, 0), 0);
  assert.equal(q.ticket, t0, "the value repeats after exactly 16,384 uses (every ticket below 2^30)");
  assert.equal(q.settle(t0), true, "the old ticket settles the new job (the accepted limit of C-9)");
};

// --- A5 wake and positions -----------------------------------------------------

C.wake = async (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  const i32 = w.i32;
  const quiet = withAtomics(() => q.push([1], 0)).spy.ops;
  assert.equal(Atomics.load(i32, EPOCH), 0, "nobody waits: EPOCH stays");
  assert.deepEqual(quiet.filter((o) => o.kind === "notify"), [], "nobody waits: no notify");

  // two real waiters: one push wakes exactly one of them
  const p1 = Atomics.waitAsync(i32, EPOCH, 0, 500), p2 = Atomics.waitAsync(i32, EPOCH, 0, 500);
  assert.ok(p1.async && p2.async);
  Atomics.store(i32, WAITERS, 2);
  const ops = withAtomics(() => q.push([2], 0)).spy.ops;
  assert.equal(Atomics.load(i32, EPOCH), 1, "a waiter: EPOCH moves");
  const woken = ops.filter((o) => o.kind === "notify");
  assert.equal(woken.length, 1, "a waiter: one notify");
  assert.deepEqual([woken[0].index, woken[0].result], [EPOCH, 1], "one waiter is notified");
  const loadAt = ops.findIndex((o) => o.kind === "load" && o.index === WAITERS);
  const pubAt = ops.findIndex((o) => o.kind === "store" && o.index === CELLS + 2);
  if (pubAt >= 0) assert.ok(loadAt > pubAt, "WAITERS is loaded after the publish");
  assert.deepEqual((await verdicts([p1, p2])).sort(), ["ok", "timed-out"]);
};

// Positions, seq values and EPOCH wrap at 2^30 (C-7, A8): they stay in [0, 2^30).
const LIM = 2 ** 30;
function inRange(i32, cap, what) {
  const one = (i, name) => {
    const v = Atomics.load(i32, i);
    if (!(v >= 0 && v < LIM)) assert.fail(what + name + " in [0, 2^30): " + v);
  };
  one(DEQ, "DEQ"); one(ENQ, "ENQ");
  for (let c = 0; c < cap; c++) one(CELLS + 2 * c, "seq of cell " + c);
}
// A ring comparison that is wrong at the wrap can make main retry for ever, and no test timeout stops a
// synchronous loop: the 1000th load of the position word within one call throws.
function bounded(word, what, body) {
  const run = () => { throw new Error(what + "main spins on the ring (1000 loads of word " + word + ")"); };
  return withAtomics(body, { n: 1000, kind: "load", word, run }).value;
}

// Main loads ENQ from the buffer on every push, so seeded positions are honoured across the wrap.
function atPosition(M, pos) {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  const what = "seeded positions " + pos + ": ";
  // one lap first, so that a copy of ENQ taken by main before the seed would be wrong
  assert.equal(q.push([0], 0), 0);
  q.settle(finish(w));
  w.seed(pos);
  const push = (v) => bounded(ENQ, what, () => q.push([v], 0));
  const step = () => inRange(w.i32, 4, what);
  step();
  const sent = [];
  for (let i = 0; i < 4; i++) {
    const code = push(100 + i);
    step();
    assert.equal(code, 0, what + "push " + i);
    sent.push(q.ticket);
  }
  assert.equal(Atomics.load(w.i32, ENQ), (pos + 4) % LIM, what + "ENQ");
  assert.equal(push(555), 1, what + "FULL");
  step();
  // the ring's own FULL: a free slot, but the cell still taken
  const c = w.claimStart();
  assert.notEqual(c, null, what + "a job to claim");
  assert.equal(c.ticket, sent[0], what + "claimed in order");
  w.own(c.ticket); w.mark(c.ticket); q.settle(c.ticket);
  assert.equal(push(104), 1, what + "cell not free");
  step();
  w.release(c);
  step();
  assert.equal(push(104), 0, what + "cell released");
  step();
  sent.push(q.ticket);
  for (let i = 1; i < 5; i++) {
    const t = w.claim();
    assert.equal(t, sent[i], what + "claim " + i);
    assert.deepEqual(w.payload(t), [100 + i], what + "payload " + i);
    w.own(t); w.mark(t); q.settle(t);
    step();
  }
  assert.equal(w.claim(), -1, what + "empty");
  for (let i = 0; i < 12; i++) {
    assert.equal(push(i), 0, what + "lap push " + i);
    step();
    const t = finish(w);
    step();
    assert.equal(t, q.ticket, what + "lap claim " + i);
    q.settle(t);
  }
  assert.equal(Atomics.load(w.i32, DEQ), (pos + 17) % LIM, what + "DEQ");
  bounded(DEQ, what, () => q.dispose());
  step();
}
C.positions = (M) => {
  atPosition(M, 0x3ffffffe);   // the four pushes take positions 2^30 - 2, 2^30 - 1, 0, 1
  atPosition(M, 0x3ffffffc);   // the FULL answer is at position 0: the cell holds seq 2^30 - 3
};

// Four unclaimed jobs at positions 2^30 - 2, 2^30 - 1, 0, 1, taken back by the seal. DEQ ends at
// (2^30 - 2 + 4) mod 2^30 = 2. The cell of position p is p mod 4 and is released to p + 4 mod 2^30:
// cells 0 and 1 (positions 0, 1) -> 4, 5; cells 2 and 3 (positions 2^30 - 2, 2^30 - 1) -> 2, 3.
C.sealAcrossWrap = (M) => {
  const what = "seal across the wrap: ";
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  w.seed(0x3ffffffe);
  for (let i = 0; i < 4; i++) {
    assert.equal(bounded(ENQ, what, () => q.push([i], 0)), 0, what + "push " + i);
    inRange(w.i32, 4, what);
  }
  bounded(DEQ, what, () => q.dispose());
  inRange(w.i32, 4, what);
  assert.equal(Atomics.load(w.i32, DEQ), 2, what + "every unclaimed job is taken back: DEQ");
  assert.equal(Atomics.load(w.i32, ENQ), 2, what + "ENQ");
  assert.deepEqual([0, 1, 2, 3].map((c) => Atomics.load(w.i32, CELLS + 2 * c)), [4, 5, 2, 3], what + "seq of the released cells");
  assert.equal(w.claim(), -1, what + "nothing left to claim");
};

// EPOCH from 2^30 - 2 with a waiter counted: push -> 2^30 - 1, push -> 0, push -> 1; then, set to
// 2^30 - 1 again, the seal -> 0. Each bump is followed by a notify on EPOCH.
C.epochWrap = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  const bump = (body, want, what) => {
    const ops = withAtomics(body).spy.ops.filter((o) => o.buffer === w.sab);
    const v = Atomics.load(w.i32, EPOCH);
    assert.ok(v >= 0 && v < LIM, what + ": EPOCH in [0, 2^30): " + v);
    assert.equal(v, want, what + ": EPOCH bumped by one");
    const wrote = ops.findIndex((o) => o.index === EPOCH && o.kind !== "load" && o.kind !== "notify");
    const told = ops.findIndex((o) => o.index === EPOCH && o.kind === "notify");
    assert.ok(wrote >= 0 && wrote < told, what + ": a notify follows the bump");
  };
  Atomics.store(w.i32, EPOCH, 0x3ffffffe);
  Atomics.store(w.i32, WAITERS, 1);
  bump(() => q.push([1], 0), 0x3fffffff, "push at 2^30 - 2");
  bump(() => q.push([2], 0), 0, "push at 2^30 - 1");
  bump(() => q.push([3], 0), 1, "push after the wrap");
  Atomics.store(w.i32, EPOCH, 0x3fffffff);
  bump(() => q.dispose(), 0, "seal at 2^30 - 1");
};

// Someone else bumps EPOCH (to 50 in the push, to 70 in the seal: each time a value it does not hold) between main's load of it and main's write: the other's value stays
// (main's CAS fails; it does not retry) and main notifies all the same.
C.epochAtomic = (M) => {
  const race = (w, body, other, what) => {
    const { spy } = withAtomics(body, { n: 1, kind: "load", word: EPOCH, after: true, run: () => Atomics.store(w.i32, EPOCH, other) });
    assert.equal(spy.fired, 1, what + ": the bump loads EPOCH");
    assert.equal(Atomics.load(w.i32, EPOCH), other, what + ": the other's bump is not overwritten");
    assert.ok(spy.ops.some((o) => o.kind === "notify" && o.index === EPOCH), what + ": main still notifies");
  };
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  Atomics.store(w.i32, WAITERS, 1);
  race(w, () => q.push([1], 0), 50, "raced push");
  race(w, () => q.dispose(), 70, "raced seal");
};

// --- A6 dispose() --------------------------------------------------------------

C.disposeState = (M) => {
  const { a, q, w } = rig(M, { capacity: 4, words: 1 });
  const tickets = [];
  for (let i = 0; i < 4; i++) { q.push([i], 0); tickets.push(q.ticket); }
  const t = w.claim(); w.own(t);
  q.settle(t);
  assert.equal(q.held, 1);
  q.dispose();
  assert.equal(q.push([1], 0), 4, "push after dispose()");
  assert.equal(q.settle(tickets[1]), false, "settle after dispose()");
  assert.equal(q.settle(t), false);
  assert.equal(q.held, 0, "held after dispose()");
  assert.equal(q.pending, null, "pending after dispose()");
  assert.equal(q.workers, 0, "workers after dispose()");
  assert.throws(() => q.join(a), ERR, "join() after dispose()");
  assert.deepEqual(w.ends, [{ id: 0, k: 1, w: 1 }]);
  const log = tap(a);
  q.dispose();
  assert.deepEqual(log, [], "a second dispose() posts nothing");
  M.mpmc({ capacity: 4, words: 1 }).dispose();   // never joined
};

C.disposeSeal = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  for (let i = 0; i < 3; i++) q.push([i], 0);
  const t = w.claim(); w.own(t);
  q.dispose();
  assert.equal(Atomics.load(w.i32, STATE), 1, "STATE 1 after dispose()");
  assert.equal(w.claim(), -1, "nothing left to claim");
  assert.equal(Atomics.load(w.i32, EPOCH), 1, "EPOCH moved once");
  assert.equal(w.ownerOf(t), 1, "a claimed job's owner word is left alone");
};

C.disposeNotifies = async (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  const p = [0, 1, 2].map(() => Atomics.waitAsync(w.i32, EPOCH, 0, 1000));
  Atomics.store(w.i32, WAITERS, 3);
  q.dispose();
  assert.deepEqual(await verdicts(p), ["ok", "ok", "ok"], "dispose(): all waiters notified");
};

C.disposeOrder = (M) => {
  const [a, b] = syncPair(true), [a2, b2] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  const w = scriptWorker(b, L), x = scriptWorker(b2, L);
  q.join(a); q.join(a2);
  q.push([1], 0);
  const at = [];
  let pushIn = -1;
  const see = (type) => {
    if (type !== "lw:mq:end") return;
    at.push([listeners(a), entries(a), listeners(a2), entries(a2), Atomics.load(w.i32, STATE)]);
    pushIn = q.push([2], 0);
    q.dispose();
  };
  tap(a, see); tap(a2, see);
  q.dispose();
  assert.deepEqual(at[0], [0, 0, 0, 0, 1], "listeners, entries gone and sealed before the first end post");
  assert.equal(at.length, 2, "one end per worker, a dispose() inside a post does nothing");
  assert.equal(pushIn, 4, "the gate is first");
  assert.deepEqual([w.ends.length, x.ends.length], [1, 1]);
};

C.disposeThrowingPost = (M) => {
  const [a, b] = syncPair(true), [a2, b2] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  const w1 = scriptWorker(b, L, { k: 1 }), w2 = scriptWorker(b, L, { k: 2 }), x = scriptWorker(b2, L);
  q.join(a); q.join(a2);
  assert.equal(q.workers, 3);
  let n = 0, fail = () => true;
  const see = (type, d) => { if (type === "lw:mq:end" && fail(d)) throw new Error("end post " + (++n)); };
  tap(a, see); tap(a2, see);
  let err = null;
  try { q.dispose(); } catch (e) { err = e; }
  assert.equal(n, 3, "a post that throws does not stop the other end posts");
  assert.equal(err && err.message, "end post 1", "dispose() rethrows the first error");
  // U4d T7: the handle is free, also while a post is owed.
  assert.deepEqual([listeners(a), entries(a), listeners(a2), entries(a2)], [0, 0, 0, 0], "a post is owed, the handle is free");
  const ends = () => [w1.ends.length, w2.ends.length, x.ends.length];
  // The next dispose() posts what is missing; the one to k 2 throws again.
  let armed = 0;
  fail = (d) => d.k === 2 && armed++ === 0;
  assert.throws(() => q.dispose(), /end post 4/);
  assert.deepEqual(ends(), [1, 0, 1], "a second dispose() posts the missing ones");
  q.dispose();
  q.dispose();
  assert.deepEqual(ends(), [1, 1, 1], "each end once, and never a second time");
  assert.deepEqual([listeners(a), entries(a), listeners(a2), entries(a2)], [0, 0, 0, 0]);
  assert.equal(q.push([1], 0), 4);
};

C.disposeTable = (M) => {
  const L = { capacity: 4, words: 2 };
  const { q, w } = rig(M, L);
  for (let i = 0; i < 4; i++) q.push([i, i + 1], 0);
  const t = w.claim(); w.own(t);
  const u = w.claim(); w.own(u); w.mark(u);
  const before = table(w, L);
  q.dispose();
  q.push([8, 8], 0); q.settle(t); q.settle(u); void q.held; q.dispose();
  assert.deepEqual(table(w, L), before, "no write into the job table by the seal or after it");
};

// --- additions once the engine had landed --------------------------------------

// The pushes inside src take every other slot: the outer push still has its own, taken before src was read.
C.srcFills = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 2 });
  const codes = [], inner = [];
  const src = {
    0: 1,
    get 1() {
      for (let i = 1; i <= 4; i++) {
        codes.push(q.push([10 * i, 10 * i + 1], 0));
        if (codes[i - 1] === 0) inner.push(q.ticket);
      }
      return 2;
    },
  };
  const outer = q.push(src, 0);
  assert.deepEqual(codes, [0, 0, 0, 1], "three slots are left for the pushes inside src");
  assert.equal(outer, 0, "the outer push holds its slot and returns 0 although the queue is full");
  const own = q.ticket;
  assert.equal(new Set([...inner, own]).size, 4, "four distinct tickets");
  assert.equal(q.pending, 4);
  assert.equal(q.push([0, 0], 0), 1);
  for (let i = 0; i < 3; i++) {
    const t = w.claim(); w.own(t); w.mark(t);
    assert.equal(t, inner[i]);
    assert.deepEqual(w.payload(t), [10 * (i + 1), 10 * (i + 1) + 1], "each payload its own");
  }
  const t = w.claim(); w.own(t); w.mark(t);
  assert.equal(t, own, "the outer push has its own ticket, published last");
  assert.deepEqual(w.payload(t), [1, 2], "each payload its own");
  assert.equal(w.claim(), -1);
  for (const x of [...inner, own]) assert.equal(q.settle(x), true);
  for (let i = 0; i < 4; i++) assert.equal(q.push([i, i], 0), 0, "no slot lost");
  assert.equal(q.push([0, 0], 0), 1);
};

C.kZero = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 };
  const q = M.mpmc(L);
  q.join(a);
  const zero = scriptWorker(b, L, { k: 0, autoHello: false });
  zero.hello();
  assert.equal(zero.gens.length, 0, "k 0 is ignored: ends are numbered from 1");
  assert.equal(q.workers, 0);
  zero.no(); zero.left();
  const w = scriptWorker(b, L, { k: 1, autoHello: false });
  w.hello();
  assert.equal(w.wid, 1, "k 0 used up no wid");
  assert.equal(q.workers, 1);
  q.dispose();
  assert.equal(zero.ends.length, 0);
};

// terminate() is a loss: it runs the queue's entry on the handle, and the entry leaves the queue.
C.terminateEnds = (M) => {
  const h = M.defineWorker(() => {});
  assert.ok(Object.prototype.hasOwnProperty.call(h, "__lwMq") && h.__lwMq === undefined, "__lwMq is declared by the constructor");
  h.spawn();
  const q = M.mpmc({ capacity: 4, words: 1 });
  q.join(h);
  const reg = h.__lwMq, end = reg.get(0);
  h.terminate();
  assert.ok(h.__lwMq === reg && reg.size === 0 && typeof end === "function", "terminate() ends the entry of the queue");
  h.spawn();
  q.join(h);
  assert.equal(reg.size, 1, "the handle can join again after spawn()");
  assert.equal(q.push([1], 0), 0);
  q.dispose();
  assert.equal(reg.size, 0);
  h.destroy();
};

// A seeded script of push, settle, claim and mark in any order, against a model kept here. A slot is free when
// its job is settled AND marked, held when settled and not marked, else pending; so pending + held + free is the
// capacity after every step. `readHeld`: the held getter reaps, so a second pass leaves it alone until the end
// and push() has to reap by itself. Independent streams: `op` picks the operation, `key` the target.
function account(M, cap, readHeld, seed) {
  const { q, w } = rig(M, { capacity: cap, words: 2 });
  const op = xorshift32(seed), key = xorshift32(seed ^ 0x5bd1e995);
  const slots = new Array(cap).fill(null), use = new Array(cap).fill(0), ring = [], old = [];
  const seen = { pushed: 0, full: 0, reused: 0, claimed: 0, stale: 0, again: 0, settleFirst: 0, markFirst: 0, held: 0 };
  let dupes = 0, n = 0;
  const live = () => slots.filter((j) => j !== null);
  const pick = (list) => list[(key() * list.length) | 0];
  const retire = (j) => { if (j.settled && j.marked) { slots[j.ticket % cap] = null; old.push(j.ticket); } };
  for (let step = 0; step < 1000; step++) {
    const at = "model: seed " + seed + " step " + step + ": ";
    const r = op();
    if (r < 0.34) {
      const free = cap - live().length;
      const val = ++n;
      const code = q.push([val, -val], 0);
      assert.equal(code, free > 0 ? 0 : 1, at + "push code with " + free + " free");
      if (code === 0) {
        const t = q.ticket, s = t % cap;
        assert.equal(slots[s], null, at + "push into a slot that is not free");
        assert.equal(Math.floor(t / cap), use[s], at + "use counter of slot " + s);
        if (use[s]++ > 0) seen.reused++;
        slots[s] = { ticket: t, val, settled: false, claimed: false, marked: false };
        ring.push(t); seen.pushed++;
      } else seen.full++;
    } else if (r < 0.60) {
      const jobs = live();
      if (old.length > 0 && (key() < 0.2 || jobs.length === 0)) {
        assert.equal(q.settle(pick(old)), false, at + "settle of a freed ticket");
        dupes++; seen.stale++;
      } else if (jobs.length > 0) {
        const j = pick(jobs), want = !j.settled;
        assert.equal(q.settle(j.ticket), want, at + "settle");
        if (want) { j.settled = true; if (j.marked) seen.markFirst++; else seen.settleFirst++; retire(j); }
        else { dupes++; seen.again++; }
      }
    } else if (r < 0.80) {
      const t = w.claim();
      assert.equal(t, ring.length > 0 ? ring.shift() : -1, at + "claim order");
      if (t >= 0) {
        w.own(t);
        const j = slots[t % cap];
        assert.ok(j !== null && j.ticket === t, at + "a claimed job is not free");
        assert.deepEqual(w.payload(t), [j.val, -j.val], at + "payload");
        j.claimed = true; seen.claimed++;
      }
    } else {
      const run = live().filter((j) => j.claimed && !j.marked);
      if (run.length > 0) { const j = pick(run); w.mark(j.ticket); j.marked = true; retire(j); }
    }
    const pending = live().filter((j) => !j.settled).length, held = live().filter((j) => j.settled).length;
    if (held > 0) seen.held++;
    assert.equal(q.pending, pending, at + "pending");
    assert.equal(q.dupes, dupes, at + "dupes");
    if (readHeld) {
      assert.equal(q.held, held, at + "held");
      assert.equal(q.pending + q.held + (cap - live().length), cap, at + "pending + held + free");
    }
  }
  assert.equal(q.held, live().filter((j) => j.settled).length, "model: held at the end");
  let room = 0;
  while (room <= cap && q.push([0, 0], 0) === 0) room++;
  assert.equal(room, cap - live().length, "model: free slots at the end");
  for (const [what, floor] of Object.entries({ pushed: 60, full: 10, reused: 40, claimed: 50, stale: 10, again: 5, settleFirst: 20, markFirst: 10, held: 50 })) {
    assert.ok(seen[what] >= floor, "model: coverage of " + what + " is " + seen[what] + " < " + floor + " (cap " + cap + ", seed " + seed + ")");
  }
  q.dispose();
}
C.accounting = (M) => {
  for (const [cap, seed] of [[4, 0x1234abcd], [8, 0x0badf00d]]) {
    account(M, cap, true, seed);
    account(M, cap, false, seed);
  }
};

// --- order of the stores, refusals, foreign code ---------------------------------

// A consumer that takes the job at the very store that publishes it finds all of it, and its mark stays.
C.publishOrder = (M) => {
  const { q, w } = rig(M, { capacity: 2, words: 2 });
  for (let i = 0; i < 6; i++) {
    let got = null;
    const run = () => { const t = w.claim(); w.own(t); got = [t, w.lengthOf(t), ...w.payload(t)]; w.mark(t); };
    const code = withAtomics(() => q.push([10 + i, 20 + i], 0), { n: 1, kind: "store", word: CELLS + 2 * (i & 1), after: true, run }).value;
    assert.equal(code, 0, "publish order: push " + i);
    assert.deepEqual(got, [q.ticket, 2, 10 + i, 20 + i], "publish order: ticket, LENGTH and payload are there when seq is stored");
    assert.equal(q.settle(q.ticket), true);
    assert.equal(q.held, 0, "publish order: OWNER 0 is stored before the publish, so the mark stays");
  }
};

C.sealOrder = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  q.push([1], 0);
  const ops = withAtomics(() => q.dispose()).spy.ops.filter((o) => o.buffer === w.sab);
  const at = [["store", STATE], ["compareExchange", DEQ], ["compareExchange", EPOCH], ["notify", EPOCH]].map(([k, i]) => ops.findIndex((o) => o.kind === k && o.index === i));
  assert.ok(at[0] >= 0 && at[0] < at[1] && at[1] < at[2] && at[2] < at[3], "seal order: STATE, take back, EPOCH, notify: " + at);
};

C.freeListFifo = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 }), slots = [];
  for (let i = 0; i < 8; i++) { assert.equal(q.push([i], 0), 0); const t = finish(w); slots.push(w.slotOf(t)); q.settle(t); }
  for (let i = 0; i < 5; i++) assert.equal(new Set(slots.slice(i, i + 4)).size, 4, "free list: first in, first out: " + slots);
};

C.refusedTicket = (M) => {
  const { q, w } = rig(M, { capacity: 4, words: 1 });
  for (let i = 0; i < 4; i++) q.push([i], 0);
  const c = w.claimStart();
  w.own(c.ticket); w.mark(c.ticket); q.settle(c.ticket);
  assert.equal(q.push([9], 0), 1);
  assert.equal(q.settle(c.ticket + 4), false, "a refused push leaves no ticket registered");
  assert.equal(q.pending, 3);
};

C.foreignCode = (M) => {
  const L = { capacity: 4, words: 1 };
  { // an off() that throws
    const [a, b] = syncPair(true), [a2, b2] = syncPair(true), q = M.mpmc(L), on0 = a.on.bind(a);
    const w = scriptWorker(b, L), x = scriptWorker(b2, L);
    a.on = (type, fn) => { const off = on0(type, fn); return () => { off(); throw new Error("off threw"); }; };
    q.join(a); q.join(a2);
    let err = null;
    try { q.dispose(); } catch (e) { err = e; }
    assert.equal(err && err.message, "off threw");
    assert.deepEqual([listeners(a), entries(a), listeners(a2), entries(a2), w.ends.length, x.ends.length], [0, 0, 0, 0, 1, 1], "an off() that throws stops neither the teardown nor the end posts");
  }
  { // dispose() inside on()
    const [a] = syncPair(true), q = M.mpmc(L), on0 = a.on.bind(a);
    a.on = (type, fn) => { const off = on0(type, fn); q.dispose(); return off; };
    assert.throws(() => q.join(a), ERR, "dispose() inside on(): join() throws");
    assert.deepEqual([listeners(a), entries(a)], [0, 0], "dispose() inside on(): no listener stays");
  }
  { // join() throws after the worker got the memory
    const [a, b] = syncPair(true), q = M.mpmc(L), w = scriptWorker(b, L), p0 = a.post.bind(a);
    a.post = (type, d) => { p0(type, d); if (type === "lw:mq:join") throw new Error("late"); };
    assert.throws(() => q.join(a), /late/);
    assert.deepEqual([w.gens.length, w.ends.length], [1, 1], "an end that has the memory is told when join() throws");
  }
  { // on() without an off
    assert.throws(() => M.mpmc(L).join({ post() {}, on() {} }), ERR, "on() that returns no off()");
  }
};

C.helloAgain = (M) => {
  const [a, b] = syncPair(true), L = { capacity: 4, words: 1 }, q = M.mpmc(L);
  const w = scriptWorker(b, L, { autoHello: false });
  let more = 3;
  b.on("lw:mq:gen", () => { if (more-- > 0) w.hello(); });
  q.join(a); w.hello();
  assert.equal(w.gens.length, 1, "a hello inside the gen post gives no second gen");
  w.no(); w.hello();
  assert.deepEqual([w.gens.length, q.workers], [1, 0], "a k that refused is not taken again");
};

C.keyErrors = (M) => {
  assert.throws(() => M.mpmc({ capacty: 4, words: 1 }), /did you mean 'capacity'/, "hint");
  Object.defineProperty(Object.prototype, "id", { value: 3, configurable: true, writable: true });
  try { assert.throws(() => M.mpmc({ capacity: 4, words: 1 }), ERR, "an inherited key throws"); } finally { delete Object.prototype.id; }
};

// ===========================================================================
// The tests: one per check; the name carries the contract line it pins.
// ===========================================================================
const TESTS = {
  geometry: "A1 geometry {2,1,i32} and {8,3,f64} (D-MP1-1)",
  header: "A1 header words and seq seeds (Memory, C-6)",
  layoutValidation: "A1 layout validation (Surface)",
  optionValidation: "A1 option validation: unknown keys; transfer is a mode (Surface)",
  noSharedMemory: "A1 without SharedArrayBuffer or isolation shared throws and auto gives transfer (Surface, AM3)",
  freshGetters: "A1 getters of a new queue: ticket -1, reissued 0 (Surface, Tickets)",
  mainFirst: "A2 main first: one gen (Messages, D-MP1-2)",
  workerFirst: "A2 worker first: one gen (C-32)",
  crossed: "A2 crossed hello and join on a microtask pair: one gen (C-32)",
  wids: "A2 a wid per new k, never reused; a repeated hello is ignored (Messages)",
  ignored: "A2 foreign ids and malformed data are ignored (Messages)",
  noAndLeft: "A2 no and left lower workers (workers)",
  genThrows: "A2 a gen post that throws: not counted, sent again (PICK)",
  joinThrows: "A2 a join() that throws half way leaves nothing (PICK)",
  joinErrors: "A2 join() errors (PICK)",
  registry: "A2 handle.__lwMq: a Map, id -> end function (Registry)",
  codesAndSettle: "A3 0,0,0,0,1; second settle false, dupes 1 (C-4, C-20)",
  heldUntilMark: "A3 a slot is free only when its OWNER is negative (C-20)",
  unclaimedReused: "A3 an unclaimed settled job on a reused slot is held (C-20, OWNER 0)",
  settleNonTickets: "A3 settle of a non-ticket is false (C-9, D-MP1-5)",
  srcThrows: "A3 src throws: slot back, no counter value used (C-8, C-9)",
  srcTakesLastSlot: "A3 the slot is taken before src is read (C-8 order)",
  srcPushes: "A3 src pushes: two tickets, two payloads (C-8)",
  srcSettles: "A3 src settles: no slot lost (C-8)",
  srcDisposes: "A3 src disposes: 4, nothing published (C-8, the gate read again)",
  srcDisposesMidCopy: "A3 src disposes mid copy: nothing written after the seal (C-8 private table)",
  lengths: "A3 length rules (C-4)",
  codeOrder: "A3 retired before length before full (C-4)",
  published: "A3 the published job: ticket, OWNER 0, LENGTH, offset, exact f64 (Push)",
  cellNotFree: "A3 cell not yet released: FULL, slot and counter kept (C-4, C-9)",
  wrap: "A4 the ticket repeats after exactly 16,384 uses at capacity 65536 (C-9)",
  wake: "A5 wake only when WAITERS is not 0, one waiter (C-15)",
  positions: "A5 ring positions, seq values in [0, 2^30) across the wrap, ENQ read from the buffer (C-7)",
  sealAcrossWrap: "A6 the seal takes back unclaimed jobs across 2^30, all words in range (C-7, C-22)",
  epochWrap: "A5 EPOCH wraps at 2^30, a notify after each bump (C-7, C-15)",
  epochAtomic: "A5 the EPOCH bump is one atomic step: a raced bump stays, main still notifies (C-15)",
  disposeState: "A6 after dispose(): 4, false, 0, null, 0, throws, silent (C-37)",
  disposeSeal: "A6 the seal: STATE 1, taken back, EPOCH (C-22)",
  disposeNotifies: "A6 the seal notifies all waiters (C-22)",
  disposeOrder: "A6 teardown before the end posts, gate first (C-37)",
  disposeThrowingPost: "A6 an end post that throws does not stop the others (C-37, PICK)",
  disposeTable: "A6 no write into the job table after the seal (C-22)",
  srcFills: "A3 pushes inside src fill the queue: the outer push keeps its slot and ticket (C-8 order)",
  kZero: "A2 a k of 0 is ignored: ends are numbered from 1 (D-MP1-2)",
  terminateEnds: "A2 terminate() ends the queue's entry on the handle (Registry)",
  accounting: "A3 pending + held + free = capacity over a seeded script (C-20)",
  publishOrder: "A3 publish order: payload, LENGTH, OWNER 0 and ticket before seq (push order, C-7, C-8)",
  sealOrder: "A6 seal order: STATE, take back, EPOCH, notify (C-22)",
  freeListFifo: "A3 the free list is first in, first out (C-8)",
  refusedTicket: "A3 a refused push leaves no ticket registered (C-8, C-9)",
  foreignCode: "A6 off(), on() and post() that throw or dispose (C-37, PICK)",
  helloAgain: "A2 a hello inside the gen post, and one after no (Messages)",
  keyErrors: "A1 the hint and an inherited key (Surface)",
};

// --- U4a: a throw between a state write and its partner -------------------------

const U4SRC = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "..", "Worker.js"), "utf8");
const U4L = { capacity: 4, words: 1 };
const cutFn = (n) => { const a = U4SRC.indexOf("\nfunction " + n + "("); return U4SRC.slice(a, U4SRC.indexOf("\n}\n", a) + 3); };
const realEnd = new Function(cutFn("mpmcShape") + cutFn("makeMpmcWorker") +
  "return (ctx, layout, options) => makeMpmcWorker(ctx, layout, options, mpmcShape);")();
const nap = (ms) => new Promise((r) => setTimeout(r, ms));
async function within(pred, what) {
  for (let i = 0; !pred(); i++) { if (i > 400) assert.fail("timed out: " + what); await nap(2); }
}
// body() with an Atomics call that throws, before it does anything, whenever hit(n, name, index) says so.
function failing(hit, body) {
  const real = ["load", "store", "compareExchange", "notify", "add", "exchange"].map((k) => [k, Atomics[k]]);
  const out = { r: undefined, threw: false, fired: false };
  let n = 0;
  for (const [name, f] of real) {
    Atomics[name] = function (...a) {
      if (hit(++n, name, a[1])) { out.fired = true; throw new RangeError("injected"); }
      return f.apply(Atomics, a);
    };
  }
  try { out.r = body(); } catch (e) { if (e.message !== "injected") throw e; out.threw = true; }
  finally { for (const [name, f] of real) Atomics[name] = f; }
  return out;
}
// Every call behind the store of a cell's seq word throws (capacity 4).
const afterPublish = () => {
  let done = false;
  return (n, name, i) => { if (done) return true; if (name === "store" && i >= CELLS && i < CELLS + 8) done = true; return false; };
};
// Free slots, counted last: push until 1.
function fill(q, what) {
  const got = [];
  while (got.length <= 4 && q.push([0], 0) === 0) got.push(q.ticket);
  assert.equal(got.length, 4, what + "the queue takes exactly its capacity again");
  return got;
}
// The worker claims all there is; it must be exactly `want`, in order. Each is marked and settled once.
function runAll(q, w, want, what) {
  const got = [];
  for (let t = w.claim(); t >= 0 && got.length <= 4; t = w.claim()) { w.own(t); w.mark(t); got.push(t); }
  assert.deepEqual(got, want, what + "the accepted jobs run, each once, and no other");
  for (const t of got) assert.deepEqual([q.settle(t), q.settle(t)], [true, false], what + "settles once");
}

// P1 / P2. Ticket = use * 4 + slot: the free list starts 0,1,2,3, so `jobs` pushes are 0..jobs-1.
C.pushAtomicsThrows = (M) => {
  for (const type of ["i32", "f64"]) for (const waiters of [0, 1]) for (const jobs of [0, 2]) for (const all of [false, true]) {
    let fired = 0;
    for (let k = 1; k < 30; k++) {
      const what = [type, "waiters " + waiters, "jobs " + jobs, "call " + k + (all ? " on" : ""), ""].join(", ");
      const { q, w } = rig(M, { capacity: 4, words: 1, type });
      const before = [0, 1].slice(0, jobs);
      for (const t of before) assert.equal(q.push([t], 0), 0);
      Atomics.store(w.i32, WAITERS, waiters);
      const seqs = () => [0, 1, 2, 3].map((c) => Atomics.load(w.i32, CELLS + 2 * c));
      const old = [q.pending, q.ticket, q.held, Atomics.load(w.i32, ENQ), seqs()];
      const o = failing((n) => (all ? n >= k : n === k), () => q.push([9], 0));
      if (!o.fired) break;
      fired++;
      Atomics.store(w.i32, WAITERS, 0);
      if (o.threw) {
        assert.deepEqual([q.pending, q.ticket, q.held, Atomics.load(w.i32, ENQ), seqs()], old, what + "a push() that throws changed nothing");
      } else {
        assert.deepEqual([o.r, q.pending, q.ticket, Atomics.load(w.i32, ENQ)], [0, jobs + 1, jobs, jobs + 1], what + "a published job counts");
      }
      if (o.threw) assert.equal(q.settle(jobs), false, what + "a push() that throws leaves no ticket registered");
      const ran = o.threw ? before : before.concat(jobs);
      runAll(q, w, ran, what);
      const want = [0, 1, 2, 3].map((s) => (ran.includes(s) ? 4 + s : s));
      assert.deepEqual(fill(q, what).sort((a, b) => a - b), want.sort((a, b) => a - b), what + "no use counter is spent");
    }
    assert.ok(fired >= 6, "every Atomics call of a push() was made to throw: " + fired);
  }
};

// P4, one throw behind the publish: the same push() wakes the sleeper.
C.wakeRetried = async (M) => {
  const [a, b] = syncPair(true), q = M.mpmc(U4L), calls = [];
  q.join(a);
  const end = realEnd(b, U4L, { onJob: (v, o) => { calls.push(v[o]); } });
  try {
    end.watch();
    const mem = () => q.workers === 1;
    assert.ok(mem(), "retry: the end is attached");
    await nap(10);
    const o = failing((n, name, i) => name === "load" && i === WAITERS, () => q.push([5], 0));
    assert.deepEqual([o.fired, o.threw, o.r], [true, false, 0], "retry: push() returns 0");
    await within(() => calls.length === 1, "retry: the sleeper is woken by the push() itself");
  } finally { end.dispose(); }
};

// P4, both wake-ups fail: owed, and the push() that finds the queue full (1) pays it.
C.owedWakeFull = async (M) => {
  const L = { capacity: 2, words: 1 };
  const [a, b] = syncPair(true), [a2, b2] = syncPair(true), q = M.mpmc(L), calls = [];
  const w = scriptWorker(b2, L);
  q.join(a2); q.join(a);
  assert.equal(q.push([1], 0), 0);
  w.own(w.claim());
  let mem = null;
  b.on("lw:mq:gen", (d) => { mem = new Int32Array(d.sab); });
  const end = realEnd(b, L, { onJob: (v, o) => { calls.push(v[o]); } });
  try {
    end.watch();
    await within(() => Atomics.load(mem, WAITERS) === 1, "owed full: asleep");
    const o = failing(afterPublish(), () => q.push([2], 0));
    assert.deepEqual([o.fired, o.threw, o.r, q.pending], [true, false, 0, 2], "owed full: push() returns 0");
    await nap(10);
    assert.equal(calls.length, 0, "owed full: it sleeps, the wake is missing");
    const epoch = Atomics.load(mem, EPOCH);
    const spy = withAtomics(() => q.push([3], 0));
    assert.equal(spy.value, 1, "owed full: the queue is full");
    assert.equal(Atomics.load(mem, EPOCH), epoch + 1, "owed full: EPOCH moved");
    await within(() => calls.length === 1, "owed full: woken by the push() that returns 1");
    assert.deepEqual(calls, [2]);
    assert.deepEqual(withAtomics(() => q.push([3], 0)).spy.ops.filter((x) => x.kind === "notify"), [], "owed full: paid once");
  } finally { end.dispose(); }
};

const wakeAll = (ops) => ops.findIndex((x) => x.kind === "notify" && x.index === EPOCH && x.args[0] === undefined);
// A queue with a post owed (gate -2): the first worker left, the gen post to the second throws while `st.broken`.
function owedPost(M) {
  const g = rig(M, U4L);
  const [a, b] = syncPair(true), x = scriptWorker(b, U4L), st = { broken: false, posts: 0 };
  tap(a, (type) => { if (type === "lw:mq:gen") { st.posts++; if (st.broken) throw new Error("post"); } });
  g.q.join(a);
  assert.equal(g.q.push([1], 0), 0);
  st.broken = true;
  g.w.left();
  assert.deepEqual([st.posts, x.gens.length, g.q.workers], [2, 1, 0], "owed post: set up");
  return { q: g.q, x, st, a: g.q.ticket };
}

// P4 while a post is owed: the next push() pays the wake; neither debt hides the other. Then: a next push() that
// reaches everybody pays both; dispose() leaves nothing owed.
C.owedWakeAndPost = (M) => {
  for (const stillBroken of [true, false]) {
    const g = owedPost(M), what = "owed wake and post" + (stillBroken ? ", post still broken: " : ": ");
    const o = failing(afterPublish(), () => g.q.push([2], 0));
    assert.deepEqual([o.fired, o.threw, o.r, g.q.pending], [true, false, 0, 2], what + "push() returns 0");
    const b = g.q.ticket, posts = g.st.posts;
    g.st.broken = stillBroken;
    const ops = withAtomics(() => assert.equal(g.q.push([3], 0), 0)).spy.ops;
    const at = wakeAll(ops), cas = ops.findIndex((x) => x.kind === "compareExchange" && x.index === ENQ);
    assert.ok(at >= 0 && at < cas, what + "all sleepers are woken before the next job");
    const c = g.q.ticket;
    assert.equal(g.st.posts, posts + 1, what + "the post is tried once");
    g.st.broken = false;
    assert.equal(g.q.push([4], 0), 0);
    assert.equal(g.x.gens.length, 2, what + "the owed post arrives");
    runAll(g.q, g.x, [g.a, b, c, g.q.ticket], what);
    fill(g.q, what);
  }
  const { q } = rig(M, U4L);
  assert.equal(failing(afterPublish(), () => q.push([1], 0)).r, 0, "owed wake, dispose(): push() returns 0");
  q.dispose();
  const spy = withAtomics(() => q.push([2], 0));
  assert.deepEqual([spy.value, spy.spy.ops.length], [4, 0], "owed wake, dispose(): nothing is owed");
};

// P8: settle() that throws has changed nothing.
C.settleThrows = (M) => {
  const { q, w } = rig(M, U4L);
  assert.equal(q.push([1], 0), 0);
  w.own(w.claim());
  const o = failing((n) => n === 1, () => q.settle(0));
  assert.deepEqual([o.fired, o.threw], [true, true], "settle: the throw happened");
  assert.deepEqual([q.pending, q.held, q.dupes], [1, 0, 0], "settle: a settle() that throws changed nothing");
  assert.equal(q.settle(0), true, "settle: it can be called again");
  w.mark(0);
  assert.equal(q.held, 0);
  fill(q, "settle: ");
};

// P6. The slot of the outer push() is 0, of the one inside 1.
function nested(M, outerThrows) {
  const { q, w } = rig(M, U4L);
  let inner = -1, armed = false;
  const src = { get 0() { inner = q.push([2], 0); armed = true; if (outerThrows) throw new Error("src threw"); return 1; } };
  if (outerThrows) assert.throws(() => q.push(src, 0), /src threw/);
  else assert.equal(failing((n, name, i) => armed && name === "load" && i === ENQ, () => q.push(src, 0)).threw, true, "nested: put threw");
  assert.deepEqual([inner, q.pending, q.ticket, q.held, Atomics.load(w.i32, ENQ)], [0, 1, 1, 0, 1], "nested: the outer leaves nothing, the inner counts");
  runAll(q, w, [1], "nested: ");
  fill(q, "nested: ");
}
C.nestedPutThrows = (M) => nested(M, false);
C.nestedSrcThrows = (M) => nested(M, true);   // regression pin

// A6, P7: the Atomics calls, codes and tickets of an undisturbed script (regression pin).
C.undisturbed = (M) => {
  const { q, w } = rig(M, U4L);
  const ops = (f) => withAtomics(f).spy.ops.map((x) => x.kind.replace("compareExchange", "cas") + x.index).join(" ");
  // Table at byte 768 = word 192, 4 words per slot.
  assert.equal(ops(() => assert.equal(q.push([1], 0), 0)), "store192 load32 load160 cas32 store160 load96");
  Atomics.store(w.i32, WAITERS, 1);
  assert.equal(ops(() => assert.equal(q.push([2], 0), 0)), "store196 load32 load162 cas32 store162 load96 load64 cas64 notify64");
  assert.equal(ops(() => assert.equal(q.settle(0), true)), "load192");
  assert.deepEqual([q.push([3], 0), q.ticket, q.push([4], 0), q.ticket, q.push([5], 0), q.pending], [0, 2, 0, 3, 1, 3]);
};

// --- U4a on the real stack ------------------------------------------------------

// f() runs j frames above the overflow (f catches what is thrown in it). `pad` shifts every frame by pad * 8
// bytes: a window narrower than one frame is met as well.
function atDepth(j, pad, f) {
  let done = false;
  const up = () => { let r; try { r = up(); } catch (e) { r = 0; } if (r === j && !done) { f(); done = true; } return r + 1; };
  up.apply(null, new Array(pad));
  assert.ok(done, "depth " + j + ": it ran");
}
const attempt = (out, op) => { try { out.value = op(); out.threw = false; } catch (e) { /* out.threw stays */ } };
function warm(M) {
  const { q, w } = rig(M, U4L);
  for (let i = 0; i < 12000; i++) {
    q.push([i], 0);
    const t = w.claim(); w.own(t);
    q.settle(t); w.mark(t);
    assert.equal(q.held, 0);
  }
}
// make(M) -> { op(), check(threw, value, what) }, cold then warm, each depth up to 400 and on until 100 returns.
// Cold needs a copy that has not run, so for the module under test one is imported (a mutant is one already).
async function sweep(mod, name, make, leaf = false) {
  const M = mod === NS ? await importText(U4SRC + "\n// cold " + name + "\n") : mod;
  for (const state of ["cold", "warm"]) {
    if (state === "warm") warm(M);
    // Compiled before the sweep: a function that was never compiled cannot be compiled near the limit.
    const first = make(M), out = { threw: true, value: undefined };
    atDepth(2000, 0, () => attempt(out, first.op));
    first.check(out.threw, out.value, name + ", " + state + ", far from the limit: ");
    let threw = 0, returned = 0;
    // One shift per depth, and all 8 for the first 40: a call's frame is a window narrower than one depth.
    for (let j = 0; j <= 6000 && (j <= 400 || returned < 100); j++) {
      for (let p = 0; p < (j < 40 ? 8 : 1); p++) {
        const g = make(M), o = { threw: true, value: undefined }, pad = j < 40 ? p : j & 7;
        atDepth(j, pad, () => attempt(o, g.op));
        if (o.threw) threw++; else returned++;
        g.check(o.threw, o.value, name + ", " + state + ", depth " + j + " pad " + pad + ": ");
      }
    }
    console.log("# " + name + " " + state + ": threw " + threw + ", returned " + returned);
    // Warm code can be inlined into its caller, with no call left that can overflow: only cold must have thrown.
    // A leaf (no call of its own) can fit wherever its caller still does, cold too (Node 24: 0 throws): there the
    // injected Atomics fault (settleThrows) is the sure proof, and the counts are printed.
    assert.ok((threw > 0 || leaf || state === "warm") && returned > 0, name + ": the sweep reached the limit: " + threw + "/" + returned);
  }
}

C.stackPush = (mod) => sweep(mod, "push", (M) => {
  const { q, w } = rig(M, U4L);
  assert.equal(q.push([1], 0), 0);
  const src = [2];
  return { op: () => q.push(src, 0), check: (threw, r, what) => {
    assert.deepEqual([threw ? 0 : r, q.pending, q.ticket, Atomics.load(w.i32, ENQ)], threw ? [0, 1, 0, 1] : [0, 2, 1, 2], what + "nothing, or the job counts");
    runAll(q, w, threw ? [0] : [0, 1], what);
    fill(q, what);
  } };
});

C.stackPushOwed = (mod) => sweep(mod, "push, post owed", (M) => {
  const g = owedPost(M), src = [2];
  return { op: () => g.q.push(src, 0), check: (threw, r, what) => {
    assert.deepEqual([threw ? 0 : r, g.q.pending], [0, threw ? 1 : 2], what + "nothing, or the job counts");
    const want = threw ? [g.a] : [g.a, g.q.ticket];
    g.st.broken = false;
    assert.equal(g.q.push([3], 0), 0, what + "the next push()");
    assert.equal(g.x.gens.length, 2, what + "the owed post arrives");
    runAll(g.q, g.x, want.concat(g.q.ticket), what);
    fill(g.q, what);
  } };
});

C.stackSettle = (mod) => sweep(mod, "settle", (M) => {
  const { q, w } = rig(M, U4L);
  assert.equal(q.push([1], 0), 0);
  w.own(w.claim());
  return { op: () => q.settle(0), check: (threw, r, what) => {
    assert.deepEqual([q.pending, q.dupes], [threw ? 1 : 0, 0], what + "all of it or nothing");
    if (threw) assert.equal(q.settle(0), true, what + "it can be called again");
    w.mark(0);
    assert.equal(q.held, 0, what + "held");
    fill(q, what);
  } };
}, true);

// Four settled slots with their marks in: reap() frees them, run by `held` and by a push() on a full queue.
C.stackReap = async (mod) => {
  for (const by of ["held", "push"]) await sweep(mod, "reap by " + by, (M) => {
    const { q, w } = rig(M, U4L);
    for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0);
    for (let i = 0; i < 4; i++) { const t = w.claim(); w.own(t); q.settle(t); w.mark(t); }
    const src = [9];
    return { op: by === "held" ? () => q.held : () => q.push(src, 0), check: (threw, r, what) => {
      const took = by === "push" && !threw;
      assert.equal(q.pending, took ? 1 : 0, what + "pending");
      if (!threw) assert.equal(r, 0, what + "value");
      runAll(q, w, took ? [q.ticket] : [], what);
      assert.equal(q.held, 0, what + "held");
      fill(q, what);
    } };
  });
};

// The second wake-up of a push() is for all sleepers.
C.wakeRetriedAll = async (M) => {
  const { q, w } = rig(M, U4L);
  const two = [0, 1].map(() => Atomics.waitAsync(w.i32, EPOCH, 0, 500));
  Atomics.store(w.i32, WAITERS, 2);
  const o = failing((n, name, i) => name === "load" && i === WAITERS, () => q.push([1], 0));
  assert.deepEqual([o.fired, o.threw, o.r], [true, false, 0], "retry: push() returns 0");
  assert.equal(Atomics.load(w.i32, EPOCH), 1, "retry: EPOCH moved, or a sleeper on its way down misses it");
  assert.deepEqual(await verdicts(two), ["ok", "ok"], "retry: all sleepers are woken");
};

// A wake-up that fails once more in the next push() is still owed to the one after it.
C.owedWakeStays = (M) => {
  const { q, w } = rig(M, U4L);
  assert.equal(failing(afterPublish(), () => q.push([1], 0)).r, 0, "owed wake stays: push() returns 0");
  const o = failing((n) => n === 1, () => q.push([2], 0));
  assert.deepEqual([o.fired, o.threw, o.r], [true, false, 0], "owed wake stays: a failed payment does not throw");
  const spy = withAtomics(() => q.push([3], 0));
  assert.ok(wakeAll(spy.spy.ops) >= 0, "owed wake stays: it is still owed, and paid now");
  runAll(q, w, [0, 1, 2], "owed wake stays: ");
};

// P8: a reap() that throws loses no slot.
C.reapThrows = (M) => {
  const { q, w } = rig(M, U4L);
  for (let i = 0; i < 2; i++) assert.equal(q.push([i], 0), 0);
  for (let i = 0; i < 2; i++) { const t = w.claim(); w.own(t); q.settle(t); w.mark(t); }
  const o = failing((n) => n === 1, () => q.held);
  assert.deepEqual([o.fired, o.threw], [true, true], "reap: the throw happened");
  assert.equal(q.held, 0, "reap: both marks are in");
  fill(q, "reap: ");
};

// C-7: the position ENQ goes back to is 0x3FFFFFFF when the CAS has just wrapped it to 0.
C.rollbackWrap = (M) => {
  const { q, w } = rig(M, U4L);
  w.seed(0x3FFFFFFF);
  // Position 0x3FFFFFFF is cell 3; the throw is at its publish.
  const o = failing((n, name, i) => name === "store" && i === CELLS + 6, () => q.push([1], 0));
  assert.deepEqual([o.fired, o.threw, Atomics.load(w.i32, ENQ)], [true, true, 0x3FFFFFFF], "rollback at the wrap: ENQ is back");
  assert.equal(q.push([2], 0), 0);
  runAll(q, w, [q.ticket], "rollback at the wrap: ");
  fill(q, "rollback at the wrap: ");
};

// P4: a payment that throws fails no join(), and the wake stays owed: the next join() pays it.
C.payThrows = (M) => {
  const { q, w } = rig(M, U4L);
  assert.equal(failing(afterPublish(), () => q.push([1], 0)).r, 0, "pay throws: push() returns 0");
  const o = failing((n) => n === 1, () => q.join(syncPair(true)[0]));
  assert.deepEqual([o.fired, o.threw], [true, false], "pay throws: join() does not fail for it");
  const spy = withAtomics(() => q.join(syncPair(true)[0]));
  assert.ok(wakeAll(spy.spy.ops) >= 0, "pay throws: still owed, the next join() pays it");
  runAll(q, w, [0], "pay throws: ");
};

// The slot of a job that was taken back (the recovery failed behind the seal), settled at the limit: once the
// recovery goes through, a settle() that threw has changed nothing, so the job runs once.
C.stackSettleTaken = (mod) => sweep(mod, "settle, taken back", (M) => {
  const { q, w } = rig(M, U4L);
  const [a, b] = syncPair(true), x = scriptWorker(b, U4L);
  q.join(a);
  assert.equal(q.push([1], 0), 0);
  const spy = spyAtomics({ n: 1, kind: "notify", word: EPOCH, run: () => { throw new Error("injected"); } });
  try { w.left(); } finally { spy.restore(); }
  assert.deepEqual([spy.fired, x.gens.length], [1, 1], "taken back: set up");
  return { op: () => q.settle(0), check: (threw, r, what) => {
    assert.equal(q.pending, threw ? 1 : 0, what + "all of it or nothing");
    assert.equal(q.push([2], 0), 0, what + "the recovery goes through");
    const got = [];
    for (let t = x.claim(); t >= 0 && got.length <= 4; t = x.claim()) got.push(t);
    assert.deepEqual(got, (threw ? [0] : []).concat(q.ticket), what + "the taken-back job runs once");
  } };
}, true);

// A call between two writes that move a slot can throw at the stack limit, and the slot is on no list any more. No sweep
// of depths meets so narrow a window on every Node version, so the text has to say it: which calls these parts make.
C.booksCallNothing = (M) => {
  const t = M.mpmc.toString();
  const calls = (from, to) => {
    const a = t.indexOf(from), b = t.indexOf(to, a + from.length);
    assert.ok(a >= 0 && b > a, "books: the part is there: " + from);
    return t.slice(a, b).replace(/\/\/.*$/gm, "").match(/[\w.]+\(|\)\(/g) || [];
  };
  assert.deepEqual(calls("const reap = () => {", "return nfree;"), ["Atomics.load("], "books: reap()");
  assert.deepEqual(calls("settle: (ticket) => {", "return true;"), ["Atomics.load("], "books: settle()");
  assert.deepEqual(calls("if (r !== 0) {", "// Everything below"), [], "books: push() refused after src");
  assert.deepEqual(calls("if (!put(s)) {", "return 1; }"), ["put("], "books: push() refused by put()");
  assert.deepEqual(calls("if (inRing[s] !== 1) {", "throw x;"), [], "books: push() not published");
};

Object.assign(TESTS, {
  booksCallNothing: "U4a P5 no call between two writes that move a slot",
  rollbackWrap: "U4a P3 ENQ goes back across the wrap at 2^30",
  payThrows: "U4a P4 a payment of the owed wake that throws fails no join()",
  stackSettleTaken: "U4a A3 settle() of a taken-back job at the stack limit",
  wakeRetriedAll: "U4a A1 the second wake-up is for all sleepers",
  owedWakeStays: "U4a A2 a wake that cannot be paid stays owed",
  reapThrows: "U4a P8 a reap() that throws loses no slot",
  pushAtomicsThrows: "U4a A1 a push() with an Atomics call that throws changed nothing, or the job counts",
  wakeRetried: "U4a A1 one throw behind the publish: the same push() wakes a real sleeper",
  owedWakeFull: "U4a A2 an owed wake is paid by a push() that returns 1",
  owedWakeAndPost: "U4a A2 an owed wake beside an owed post, and after dispose()",
  settleThrows: "U4a P8 a settle() that throws changed nothing",
  nestedPutThrows: "U4a A4 nested: the outer push() throws in put",
  nestedSrcThrows: "U4a A4 nested: the outer src throws (regression pin)",
  undisturbed: "U4a A6 the Atomics calls of an undisturbed push() and settle() (regression pin)",
  stackPush: "U4a A3 push() at the stack limit",
  stackPushOwed: "U4a A3 push() with a post owed at the stack limit",
  stackSettle: "U4a A3 settle() at the stack limit",
  stackReap: "U4a A3 reap() at the stack limit",
});
// This one, the rig test and the mutant table test are regression pins: they pass without the engine.
test("every check has a test name", T, () => {
  assert.deepEqual(Object.keys(TESTS).sort(), Object.keys(C).sort());
});

for (const key of Object.keys(TESTS)) test(TESTS[key], T, () => C[key](NS));

test("rig: the spy fires at the n-th matching operation, records, and restores after a throw", T, () => {
  const real = { load: Atomics.load, store: Atomics.store, notify: Atomics.notify };
  const i32 = new Int32Array(new SharedArrayBuffer(16));
  const got = [];
  const spy = spyAtomics({ n: 2, kind: "store", word: 1, run: () => got.push(Atomics.load(i32, 1)) });
  try {
    Atomics.store(i32, 1, 5); Atomics.store(i32, 0, 9); Atomics.load(i32, 1); Atomics.store(i32, 1, 6);
    Atomics.store(i32, 1, 7);
  } finally { spy.restore(); }
  assert.deepEqual(got, [5], "before the second store to word 1");
  assert.deepEqual(spy.ops.map((o) => o.kind + o.index), ["store1", "store0", "load1", "store1", "store1"]);
  assert.equal(spy.fired, 1);
  assert.throws(() => withAtomics(() => { Atomics.load(i32, 0); throw new Error("body"); }), /body/);
  assert.throws(() => withAtomics(() => Atomics.load(i32, 0), { n: 1, run: BOOM }), /src threw/);
  assert.deepEqual([Atomics.load, Atomics.store, Atomics.notify], [real.load, real.store, real.notify]);
});

// ===========================================================================
// MUTANTS. `edits` is a list of [anchor, replacement] pairs spliced into Worker.js (each anchor occurs once
// or splice() throws). The mutant must turn `check` red with a message that matches `reason`.
// ===========================================================================
// The statements of Worker.js that more than one row is anchored on. A bump of EPOCH is a load and a CAS.
const PUT_CAS = "compareExchange(h, 32, p, (p + 1) & 0x3FFFFFFF)";
const PUT_SEQ = "Atomics.store(h, c, (p + 1) & 0x3FFFFFFF);";
const PUT_BUMP = "const e = Atomics.load(h, 64);\n      Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);";
const PUT_WAKE = PUT_BUMP + "\n      Atomics.notify(h, 64, 1);";
const SEAL_BUMP = "const e = Atomics.load(h, 64);\n    Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);";
const MUTANTS = [
  { id: "freeAtSettle", broken: "settle() frees the slot without waiting for the mark", check: "heldUntilMark", reason: /held: settled before the mark/, edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0) waits[nheld++] = s;", "if (false) waits[nheld++] = s;"]] },
  { id: "noOwnerReset", broken: "push() does not store OWNER 0", check: "unclaimedReused", reason: /reused slot/, edits: [["Atomics.store(h, TW + a, 0);", ""]] },
  { id: "noNegativeCheck", broken: "settle() does not reject a negative ticket", check: "settleNonTickets", reason: /settle\(-1\)/, edits: [["|| ticket < 0", ""]] },
  { id: "slotAfterCopy", broken: "the slot leaves the free list after src is read", check: "srcTakesLastSlot", reason: /slot is taken before src is read/, edits: [["fh = (fh + 1) & mask; nfree--;", ""], ["} catch (x) { list[(fh + nfree) & mask] = s; nfree++; throw x; }", "} catch (x) { throw x; }\n      fh = (fh + 1) & mask; nfree--;"]] },
  { id: "slotNotGivenBack", broken: "a throw out of src keeps the slot", check: "srcThrows", reason: /no slot lost/, edits: [["} catch (x) { list[(fh + nfree) & mask] = s; nfree++; throw x; }", "} catch (x) { throw x; }"]] },
  { id: "counterNotMasked", broken: "the use counter does not wrap", check: "wrap", reason: /2\^30/, edits: [["use[s] = (use[s] + 1) & useMask;", "use[s] = use[s] + 1;"]] },
  { id: "noRereadAfterSrc", broken: "gate and generation not read again after src", check: "srcDisposes", reason: /disposed inside src: RETIRED/, edits: [["if (gate !== 0 && gate !== -2) r = reopen(n);", ""], ["sab = null; i32 = null; pv = null; mineI = null; mine = null;", ""]] },
  { id: "copyStraightToSab", broken: "src is copied into the SharedArrayBuffer, not the private table", check: "srcDisposesMidCopy", reason: /written after the seal/, edits: [["o = s * PE + P0, m = mine;", "o = s * PE + P0, m = pv;"]] },
  { id: "lengthBeforeRetired", broken: "length is judged before the gate", check: "codeOrder", reason: /retired before length/, edits: [["if (gate !== 0) { const r = reopen(length); if (r !== 0) return r; }", ""], ["n > words) return 3;\n      if (nfree === 0", "n > words) return 3;\n      if (gate !== 0) { const r = reopen(length); if (r !== 0) return r; }\n      if (nfree === 0"]] },
  { id: "noWake", broken: "push() never wakes", check: "wake", reason: /a waiter: EPOCH moves/, edits: [[PUT_WAKE, ""]] },
  { id: "enqClosureCopy", broken: "main keeps its own copy of ENQ", check: "positions", reason: /seeded positions/, edits: [["let last = -1, dupes = 0, reissued = 0;", "let last = -1, dupes = 0, reissued = 0, enq = 0;"], ["let p = Atomics.load(h, 32);", "let p = enq;"], [PUT_SEQ, PUT_SEQ + "\n      enq = (p + 1) & 0x3FFFFFFF;"]] },
  { id: "noSeal", broken: "dispose() does not seal", check: "disposeSeal", reason: /STATE 1/, edits: [["if (i32 !== null) seal();", ""]] },
  { id: "sealWithoutNotify", broken: "the seal bumps EPOCH and notifies nobody", check: "disposeNotifies", reason: /all waiters notified/, edits: [["    Atomics.notify(h, 64);\n  };", "  };"]] },
  { id: "postsBeforeTeardown", broken: "the end posts run before listeners and entries are gone", check: "disposeOrder", reason: /before the first end post/, edits: [["const all = Array.from(new Set(dead.concat(ends)));", "const all = Array.from(new Set(dead.concat(ends)));\n        all.forEach((e) => { quit(e); tell(e, errs); });"]] },
  { id: "onePostStopsAll", broken: "a throwing end post ends the loop", check: "disposeThrowingPost", reason: /does not stop the other/, edits: [["        all.forEach((e) => { tell(e, errs); });", "        try { all.forEach((e) => { e.ks.forEach((m) => { const w = m.end; if (w > 0) { m.end = 0; e.h.post(\"lw:mq:end\", { id: id, k: m.k, w: w }); } }); }); } catch (x) { errs.push(x); }"]] },
  { id: "tableOffset", broken: "the job table starts at another byte", check: "geometry", reason: /geometry/, edits: [["var table = (640 + 8 * cap + 127) & ~127", "var table = ((640 + 8 * cap + 127) & ~127) + 8"]] },
  { id: "strideNotRounded", broken: "the slot stride is not rounded to 8 bytes", check: "geometry", reason: /geometry/, edits: [["stride = 8 + Math.ceil(words * elt / 8) * 8;", "stride = 8 + words * elt;"]] },
  { id: "genNewWid", broken: "a gen post that throws gives the k a new wid", check: "genThrows", reason: /keeps its wid/, edits: [["{ m.g = 0; break; }", "{ m.g = 0; m.w = ++wid; break; }"]] },
  { id: "genCountedAnyway", broken: "a gen post that throws leaves the end counted", check: "genThrows", reason: /a gen that was not sent is not counted/, edits: [["catch (x) { if (gen === g) { m.g = 0; break; } }", "catch (x) { if (gen === g) break; }"]] },
  { id: "fullRecheckAfterSrc", broken: "push() gives its slot back when src filled the queue", check: "srcFills", reason: /the outer push holds its slot/, edits: [["fh = (fh + 1) & mask; nfree--;", "fh = (fh + 1) & mask; nfree--;\n      const before = nfree;"], ["if (r !== 0) { list[(fh + nfree) & mask] = s; nfree++; return r; }", "if (r !== 0) { list[(fh + nfree) & mask] = s; nfree++; return r; }\n      if (before > 0 && nfree === 0) { list[(fh + nfree) & mask] = s; nfree++; return 1; }"]] },
  { id: "zeroKAccepted", broken: "a hello with k 0 is taken", check: "kZero", reason: /k 0 is ignored/, edits: [["d.k < 1", "d.k < 0"]] },
  { id: "terminateKeepsQueues", broken: "terminate() leaves the handle in its queues", check: "terminateEnds", reason: /terminate\(\) ends the entry/, edits: [["retireLanes(this.__lwMb);", "retireLanes(this.__lwMb);\n      this.__lwMq = undefined;"]] },
  { id: "slotNotDeclared", broken: "WorkerHandle does not declare __lwMq", check: "terminateEnds", reason: /declared by the constructor/, edits: [["this.__lwMq = undefined;", ""]] },
  { id: "reapBeforeMark", broken: "reap frees a slot whose OWNER is 0", check: "accounting", reason: /model:/, edits: [["if (Atomics.load(i32, TW + s * SW) < 0)", "if (Atomics.load(i32, TW + s * SW) <= 0)"]] },
  { id: "pushDoesNotReap", broken: "push() finds no free slot and does not reap", check: "accounting", reason: /model: .*push code/, edits: [["if (nfree === 0 && reap() === 0) return 1;", "if (nfree === 0) return 1;"]] },
  { id: "ownerResetAfterPublish", broken: "OWNER 0 is stored after the publish", check: "publishOrder", reason: /OWNER 0 is stored before the publish/, edits: [["        Atomics.store(h, TW + a, 0);          // the mark of the slot's last job goes\n        if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }","        if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }\n        Atomics.store(h, TW + a, 0);"]] },
  { id: "payloadAfterPublish", broken: "payload and LENGTH are written after the publish", check: "publishOrder", reason: /ticket, LENGTH and payload are there/, edits: [["        for (let k = 0; k < n; k++) v[o + k] = m[o + k];\n        h[TW + a + 1] = n;\n",""],["if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }","if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }\n      for (let k = 0; k < n; k++) v[o + k] = m[o + k];\n      h[TW + a + 1] = n;"]] },
  { id: "ticketAfterSeq", broken: "the ticket is written after seq", check: "publishOrder", reason: /ticket, LENGTH and payload are there/, edits: [["      h[c + 1] = cur[s];\n      " + PUT_SEQ + "\n", "      " + PUT_SEQ + "\n      h[c + 1] = cur[s];\n"]] },
  { id: "refusedPushKeepsTicket", broken: "a push without a free cell leaves its ticket registered", check: "refusedTicket", reason: /leaves no ticket registered/, edits: [["if (!put(s)) { cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++; return 1; }","if (!put(s)) { list[(fh + nfree) & mask] = s; nfree++; return 1; }"]] },
  { id: "sealStateLast", broken: "the seal stores STATE after the notify", check: "sealOrder", reason: /seal order/, edits: [["    Atomics.store(h, 128, 1);\n    let p = Atomics.load(h, 0);","    let p = Atomics.load(h, 0);"],["    Atomics.notify(h, 64);\n  };", "    Atomics.notify(h, 64);\n    Atomics.store(h, 128, 1);\n  };"]] },
  { id: "freeListLifo", broken: "the free list is last in, first out", check: "freeListFifo", reason: /first in, first out/, edits: [["else { inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; }","else { inRing[s] = 0; fh = (fh - 1) & mask; list[fh] = s; nfree++; }"]] },
  { id: "offThrowStopsDispose", broken: "a throw out of off() escapes at once", check: "foreignCode", reason: /stops neither the teardown nor the end posts/, edits: [["try { f(); } catch (x) { errs.push(x); }","f();"]] },
  { id: "disposeInsideOnLeaks", broken: "join() does not see a dispose() inside on()", check: "foreignCode", reason: /dispose\(\) inside on\(\)/, edits: [["    if (e.gone) throw new Error(P + \" join(): the queue was disposed, or the handle terminated, meanwhile\");\n", ""]] },
  { id: "joinThrowsNoEnd", broken: "a join() that throws does not tell an end that has the memory", check: "foreignCode", reason: /is told when join\(\) throws/, edits: [["try { quit(e); retry();", "try { quit(e); e.ks.forEach((m) => { m.end = 0; }); retry();"]] },
  { id: "offNotChecked", broken: "an on() that returns no off() is accepted", check: "foreignCode", reason: /on\(\) that returns no off\(\)/, edits: [["    if (typeof f !== \"function\") throw new Error(P + \" join(): on() of the handle must return an off() function\");\n", ""]] },
  { id: "onAfterPost", broken: "the end counts as served only after the gen post", check: "helloAgain", reason: /gives no second gen/, edits: [["if (m.busy) return;", ""], ["        m.g = g;\n        if (m.n < 2) m.n++;", "        if (m.n < 2) m.n++;"], ["sab: sab }); } catch (x)", "sab: sab }); m.g = g; } catch (x)"]] },
  { id: "lostEndRevived", broken: "a k that refused is taken again", check: "helloAgain", reason: /a k that refused is not taken again/, edits: [["    send(e, m);\n  };", "    if (m.w === 0) { m.w = ++wid; m.g = 0; }\n    send(e, m);\n  };"]] },
  { id: "inheritedKeyAccepted", broken: "an inherited key is read", check: "keyErrors", reason: /an inherited key throws/, edits: [["if (name in o && !Object.prototype.hasOwnProperty.call(o, name)) {","if (false) {"]] },
  // The wrap at 2^30. Not here: seal()'s last line unmasked (p = (p + 1) | 0) cannot be seen: the next CAS
  // on DEQ fails on the value out of range and loads p again, so every word ends the same.
  { id: "putPosNotWrapped", broken: "push() advances ENQ past 2^30", check: "positions", reason: /ENQ in \[0, 2\^30\)/, edits: [[PUT_CAS, "compareExchange(h, 32, p, (p + 1) | 0)"]] },
  { id: "sealPosNotWrapped", broken: "the seal advances DEQ past 2^30", check: "sealAcrossWrap", reason: /DEQ in \[0, 2\^30\)/, edits: [["const q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);", "const q = Atomics.compareExchange(h, 0, p, (p + 1) | 0);"]] },
  { id: "putSeqNotWrapped", broken: "push() publishes a seq past 2^30", check: "positions", reason: /seq of cell \d in \[0, 2\^30\)/, edits: [[PUT_SEQ, "Atomics.store(h, c, (p + 1) | 0);"]] },
  { id: "sealSeqNotWrapped", broken: "the seal releases a cell with a seq past 2^30", check: "sealAcrossWrap", reason: /seq of cell \d in \[0, 2\^30\)/, edits: [["(p + cap) & 0x3FFFFFFF);\n      p = (p + 1)", "(p + cap) | 0);\n      p = (p + 1)"]] },
  { id: "putCompareInt32", broken: "push() compares positions in 32 bits", check: "positions", reason: /main spins on the ring/, edits: [["((Atomics.load(h, c) - p) << 2) >> 2", "(Atomics.load(h, c) - p) | 0"]] },
  { id: "sealCompareInt32", broken: "the seal compares positions in 32 bits", check: "sealAcrossWrap", reason: /every unclaimed job is taken back/, edits: [["const c = 160 + ((p & mask) << 1), d = ((Atomics.load(h, c) - p - 1) << 2) >> 2;", "const c = 160 + ((p & mask) << 1), d = (Atomics.load(h, c) - p - 1) | 0;"]] },
  { id: "putEpochAdd", broken: "push() bumps EPOCH with Atomics.add", check: "epochWrap", reason: /push at 2\^30 - 1: EPOCH in \[0, 2\^30\)/, edits: [[PUT_BUMP, "Atomics.add(h, 64, 1);"]] },
  { id: "sealEpochAdd", broken: "the seal bumps EPOCH with Atomics.add", check: "epochWrap", reason: /seal at 2\^30 - 1: EPOCH in \[0, 2\^30\)/, edits: [[SEAL_BUMP, "Atomics.add(h, 64, 1);"]] },
  { id: "putEpochLoadStore", broken: "push() bumps EPOCH by load + store", check: "epochAtomic", reason: /raced push: the other's bump is not overwritten/, edits: [[PUT_BUMP, PUT_BUMP.replace(/compareExchange\(h, 64, (\w+), /, "store(h, 64, ")]] },
  { id: "sealEpochLoadStore", broken: "the seal bumps EPOCH by load + store", check: "epochAtomic", reason: /raced seal: the other's bump is not overwritten/, edits: [[SEAL_BUMP, SEAL_BUMP.replace(/compareExchange\(h, 64, (\w+), /, "store(h, 64, ")]] },
  { id: "putNotifyOnlyOwnBump", broken: "push() notifies only when its own CAS won", check: "epochAtomic", reason: /raced push: main still notifies/, edits: [[PUT_WAKE, PUT_BUMP.replace(/Atomics\.compareExchange\(h, 64, (\w+), (.*)\);$/, "if (Atomics.compareExchange(h, 64, $1, $2) === $1)") + "\n      Atomics.notify(h, 64, 1);"]] },
  { id: "noDidYouMean", broken: "an unknown key gets no hint", check: "keyErrors", reason: /hint/, edits: [["(near === \"\" ? \"\" : \" (did you mean '\" + near + \"'?)\")","\"\""]] },
  { id: "rollbackNoWrap", broken: "ENQ goes back without the wrap", check: "rollbackWrap", reason: /ENQ is back/, edits: [["const p = (h[32] - 1) & 0x3FFFFFFF;", "const p = h[32] - 1;"]] },
  { id: "payOutsideTry", broken: "a payment that throws escapes serve()", check: "payThrows", reason: /does not fail for it/, edits: [["if (wakeOwed) { try { rouse(i32); wakeOwed = false; } catch (x) { /* still owed */ } }", "if (wakeOwed) { rouse(i32); wakeOwed = false; }"]] },
  { id: "owedForgottenFirst", broken: "a payment that fails is forgotten", check: "owedWakeStays", reason: /still owed/, edits: [["try { rouse(i32); wakeOwed = false; }", "try { wakeOwed = false; rouse(i32); }"]] },
  { id: "secondWakeNoEpoch", broken: "the second wake-up leaves EPOCH", check: "wakeRetriedAll", reason: /EPOCH moved/, edits: [["Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n          Atomics.notify(h, 64);\n        } catch (y)", "Atomics.notify(h, 64);\n        } catch (y)"]] },
  { id: "enqNotPutBack", broken: "a failed push() leaves ENQ moved", check: "pushAtomicsThrows", reason: /changed nothing/, edits: [["if (h[160 + ((p & mask) << 1)] === p) h[32] = p;", ""]] },
  { id: "enqAlwaysPutBack", broken: "a failed push() puts ENQ back that it never moved", check: "pushAtomicsThrows", reason: /changed nothing/, edits: [["if (h[160 + ((p & mask) << 1)] === p) h[32] = p;", "h[32] = p;"]] },
  { id: "unpublishedSlotKept", broken: "a failed push() keeps its slot", check: "pushAtomicsThrows", reason: /exactly its capacity/, edits: [["cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++;\n          throw x;", "cur[s] = -1;\n          throw x;"]] },
  { id: "unpublishedTicketKept", broken: "a failed push() leaves its ticket registered", check: "pushAtomicsThrows", reason: /no ticket registered/, edits: [["cur[s] = -1; list[(fh + nfree) & mask] = s; nfree++;\n          throw x;", "list[(fh + nfree) & mask] = s; nfree++;\n          throw x;"]] },
  { id: "publishedInverted", broken: "the published test is inverted", check: "pushAtomicsThrows", reason: /a published job counts/, edits: [["if (inRing[s] !== 1) {", "if (inRing[s] === 1) {"]] },
  { id: "secondWakeGone", broken: "no second wake-up behind a throw", check: "wakeRetried", reason: /woken by the push/, edits: [["Atomics.notify(h, 64);\n        } catch (y)", "} catch (y)"]] },
  { id: "secondWakeOne", broken: "the second wake-up wakes one sleeper", check: "wakeRetriedAll", reason: /all sleepers are woken/, edits: [["Atomics.notify(h, 64);\n        } catch (y)", "Atomics.notify(h, 64, 1);\n        } catch (y)"]] },
  { id: "wakeNotOwed", broken: "a second failure leaves nothing owed", check: "owedWakeFull", reason: /EPOCH moved/, edits: [["catch (y) { wakeOwed = true; gate = -2; }", "catch (y) { gate = -2; }"]] },
  { id: "owedGateOpen", broken: "the wake is owed but the gate stays 0", check: "owedWakeFull", reason: /EPOCH moved/, edits: [["catch (y) { wakeOwed = true; gate = -2; }", "catch (y) { wakeOwed = true; }"]] },
  { id: "owedNotPaid", broken: "serve() does not pay the wake", check: "owedWakeFull", reason: /EPOCH moved/, edits: [["if (wakeOwed) { try { rouse(i32); wakeOwed = false; } catch (x) { /* still owed */ } }", ""]] },
  { id: "gateOpenedOwed", broken: "a round opens the gate although the wake is owed", check: "owedWakeStays", reason: /still owed/, edits: [["if (gate !== -2 || wakeOwed || dead.length !== 0) return;", "if (gate !== -2 || dead.length !== 0) return;"]] },
  { id: "reapWritesFirst", broken: "reap() takes the slot off its list before the load", check: "reapThrows", reason: /exactly its capacity/, edits: [["if (Atomics.load(i32, TW + s * SW) < 0) { waits[k] = waits[--nheld];", "waits[k] = waits[--nheld];\n      if (Atomics.load(i32, TW + s * SW) >= 0) { waits[nheld++] = waits[k]; waits[k] = s; k++; continue; }\n      if (true) {"]] },
  { id: "reapFreeFn", broken: "reap() gives the slot back in a function of its own", check: "booksCallNothing", reason: /books: reap/, edits: [["inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; } else k++;", "inRing[s] = 0; (() => { list[(fh + nfree) & mask] = s; nfree++; })(); } else k++;"]] },
  { id: "settleFreeFn", broken: "settle() gives the slot back in a function of its own", check: "booksCallNothing", reason: /books: settle/, edits: [["      else { inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; }", "      else { inRing[s] = 0; (() => { list[(fh + nfree) & mask] = s; nfree++; })(); }"]] },
  { id: "refusedAfterSrcFn", broken: "a push() refused after src gives the slot back in a function of its own", check: "booksCallNothing", reason: /refused after src/, edits: [["if (r !== 0) { list[(fh + nfree) & mask] = s; nfree++; return r; }", "if (r !== 0) { (() => { list[(fh + nfree) & mask] = s; nfree++; })(); return r; }"]] },
  { id: "settleCurFirst", broken: "settle() clears cur before its load", check: "settleThrows", reason: /called again/, edits: [["      if (inRing[s] === 1 && Atomics.load(i32", "      cur[s] = -1;\n      if (inRing[s] === 1 && Atomics.load(i32"], ["cur[s] = -1; npend--;\n      return true;", "npend--;\n      return true;"]] },
  { id: "settleCountFirst", broken: "settle() counts down before its load", check: "settleThrows", reason: /changed nothing/, edits: [["      if (inRing[s] === 1 && Atomics.load(i32", "      npend--;\n      if (inRing[s] === 1 && Atomics.load(i32"], ["cur[s] = -1; npend--;\n      return true;", "cur[s] = -1;\n      return true;"]] },
];

// harness.mjs replaces globalThis.URL with a mock, so the path is built without it.
const SRC = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "..", "Worker.js"), "utf8");

test("mutant table: unique ids, each row names a check", T, () => {
  assert.equal(new Set(MUTANTS.map((m) => m.id)).size, MUTANTS.length);
  for (const m of MUTANTS) assert.ok(typeof C[m.check] === "function", m.id + " -> " + m.check);
});

for (const m of MUTANTS) {
  test("mutant " + m.id + " (" + m.broken + ") is red in " + m.check, T, async () => {
    const M = await importText(m.edits.reduce((t, e) => splice(t, e[0], e[1]), SRC));
    let red = null;
    try { await C[m.check](M); } catch (e) { red = e; }
    assert.ok(red !== null, m.id + " stayed green in " + m.check);
    assert.match(red.message, m.reason, m.id + " is red for another reason");
  });
}
