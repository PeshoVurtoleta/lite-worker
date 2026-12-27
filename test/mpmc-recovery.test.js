// test/mpmc-recovery.test.js -- recovery of mpmc() after the death of a worker. Written from the specification
// and the contract of the recovery, not from the implementation: every number is worked out next to the case
// that uses it. Each check is a function of a loaded engine { lib, end, text }, so that a mutant of Worker.js
// can be run through it.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync, openSync, closeSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { dirname, join, basename } from "node:path";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { Worker as NodeWorker } from "node:worker_threads";
import { xorshift32 } from "./torture/harness.mjs";
import { splice, importText } from "./torture/parity-trace.mjs";
import {
  scriptWorker, spyAtomics, geometry, cutter,
  DEQ, ENQ, EPOCH, WAITERS, STATE, CAP, WORDS, TYPE, GEN, CELLS,
} from "./tools/mpmc-rig.mjs";

// harness.mjs replaces globalThis.URL with a mock, so paths are built without it.
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
const GOLDEN = join(ROOT, "test", "torture", "golden", "terminate-base.json");
const SRC = readFileSync(join(ROOT, "Worker.js"), "utf8");
const NS = await import("../Worker.js");
const T = { timeout: 30000 };
const M30 = 0x40000000;

// --- loading ----------------------------------------------------------------

function endOf(text) {
  const cut = (name) => {
    const a = text.indexOf("\nfunction " + name + "(");
    if (a < 0) throw new Error("endOf: no function " + name + " in this text");
    const b = text.indexOf("\n}\n", a);
    if (b < 0) throw new Error("endOf: no end of function " + name);
    return text.slice(a, b + 3);
  };
  const body = cut("mpmcShape") + cut("makeMpmcWorker") +
    "return function (ctx, layout, options) { return makeMpmcWorker(ctx, layout, options, mpmcShape); };";
  return new Function(body)();
}
const loaded = (text, lib) => {
  let end = null;
  return { text, lib, get end() { return end || (end = endOf(text)); } };
};

// --- waiting ----------------------------------------------------------------

const tick = () => new Promise((r) => setImmediate(r));
// A timer keeps the event loop alive: on Node 22 a pending waitAsync does not.
const nap = (ms = 15) => new Promise((r) => setTimeout(r, ms));
async function until(pred, what, ms = 1000) {
  const t0 = Date.now();
  while (!pred()) {
    if (Date.now() - t0 > ms) assert.fail("timed out: " + what);
    await nap(1);
  }
}

// --- a WorkerHandle over a loopback Worker ----------------------------------

// The handle is the real one; only the Worker under it is made here. `side` is the worker's end of the wire
// (post / on): synchronous unless `later` (then microtasks). holdIn / holdOut keep messages back until
// flush(). A terminated Worker passes nothing in either direction.
function makeSide(w, later) {
  const on = new Map();
  const side = {
    dead: false, holdIn: false, holdOut: false, inbox: [], outbox: [], got: [], failPost: null, latePost: null,
    on(type, fn) { let s = on.get(type); if (!s) on.set(type, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(type, data) {
      if (side.holdOut) { side.outbox.push([type, data]); return; }
      const send = () => { if (!side.dead && w.onmessage) w.onmessage({ data: { t: type, i: 0, d: data } }); };
      if (later) queueMicrotask(send); else send();
    },
    deliver(type, d) {
      if (side.dead) return;
      if (side.holdIn) { side.inbox.push([type, d]); return; }
      const s = on.get(type);
      if (s) Array.from(s).forEach((f) => f(d));
    },
    flush() {
      side.holdIn = side.holdOut = false;
      side.outbox.splice(0).forEach(([t, d]) => side.post(t, d));
      side.inbox.splice(0).forEach(([t, d]) => side.deliver(t, d));
    },
  };
  return side;
}

function fake(M, { later = false } = {}) {
  const h = M.lib.defineWorker(() => {});
  const f = { h, side: null };
  f.spawn = () => {
    const keep = globalThis.Worker;
    globalThis.Worker = class {
      constructor() {
        this.onmessage = null;
        const side = f.side = makeSide(this, later);
        this.postMessage = (tx) => {
          const type = tx.t, d = tx.d !== null && typeof tx.d === "object" ? { ...tx.d } : tx.d;
          if (side.failPost) side.failPost(type, d);
          side.got.push([type, d]);
          if (later) queueMicrotask(() => side.deliver(type, d)); else side.deliver(type, d);
          if (side.latePost) side.latePost(type, d);
        };
        this.terminate = () => { side.dead = true; };
      }
    };
    try { h.spawn(); } finally { globalThis.Worker = keep; }
    return f.side;
  };
  f.spawn();
  return f;
}

// SharedArrayBuffer constructions (more than the 4 bytes of an end's private word); `fail` of them throw.
function countSab() {
  const Real = globalThis.SharedArrayBuffer;
  const st = { n: 0, tries: 0, fail: 0, made: [], restore() { globalThis.SharedArrayBuffer = Real; } };
  globalThis.SharedArrayBuffer = new Proxy(Real, {
    construct(t, args) {
      if (args[0] <= 4) return new t(...args);
      st.tries++;
      if (st.fail > 0) { st.fail--; throw new RangeError("no memory"); }
      const b = new t(...args);
      st.n++; st.made.push(b);
      return b;
    },
  });
  return st;
}

// A queue and n members, each a handle with a scripted end (k 1 on its own ctx).
function addMember(M, q, layout, id = 0) {
  const f = fake(M);
  const sw = scriptWorker(f.side, layout, { id });
  q.join(f.h);
  assert.ok(sw.sab, "setup: a member got its memory");
  return { f, h: f.h, side: f.side, sw };
}
function group(M, layout, n, options) {
  const q = M.lib.mpmc(layout, options);
  const m = [];
  for (let i = 0; i < n; i++) m.push(addMember(M, q, layout, (options && options.id) || 0));
  return { q, m };
}
// A member with a real end instead.
function addEnd(M, q, layout, { options = {}, onJob } = {}) {
  const f = fake(M);
  q.join(f.h);
  const calls = [];
  const rec = (view, offset, length, ticket) => {
    calls.push({ view, offset, length, ticket, value: view[offset] });
    return onJob ? onJob(view, offset, length, ticket, calls.length) : undefined;
  };
  const end = M.end(f.side, layout, Object.assign({ onJob: rec }, options));
  assert.equal(end.attached, true, "setup: a real end is attached");
  return { f, h: f.h, side: f.side, end, calls };
}
const L4 = { capacity: 4, words: 1 };
const push = (q, v) => { assert.equal(q.push([v], 0), 0, "setup: push"); return q.ticket; };
const take = (sw) => { const t = sw.claim(); if (t >= 0) sw.own(t); return t; };
function takeAll(sw) { const out = []; for (let t = take(sw); t >= 0; t = take(sw)) out.push(t); return out; }
const inWindow = (run) => spyAtomics({ n: 1, kind: "compareExchange", word: DEQ, after: true, run });
const regSize = (h) => (h.__lwMq === undefined ? 0 : h.__lwMq.size);
const listening = (h) => { let n = 0; h._h.forEach((s) => { n += s.size; }); return n; };

// ===========================================================================
// Checks
// ===========================================================================
const C = {};

// --- 0 terminate() and destroy() --------------------------------------------

// Everything terminate() calls on a handle, in the order of the calls. fault: "worker" | "lane" | "canvas",
// thrown once by that call.
function lifeTrace(lib, how, fault, withQueue) {
  const log = [];
  let armed = fault;
  const step = (name, real) => function (...a) {
    log.push(name);
    if (armed === name) { armed = null; throw new Error(name + " threw"); }
    return real && real.apply(this, a);
  };
  const h = lib.defineWorker(() => {});
  const keep = globalThis.Worker;
  globalThis.Worker = class { constructor() { this.postMessage = () => {}; this.terminate = step("worker"); } };
  try { h.spawn(); } finally { globalThis.Worker = keep; }
  h.call("x").catch(() => {});
  h._pending.forEach((p) => { p.reject = step("reject", p.reject); });
  h.mailbox({ capacity: 4, words: 1 }, { role: "producer", mode: "transfer", id: 1 });
  h.__lwMb.producer.forEach((f, id) => h.__lwMb.producer.set(id, step("lane", f)));
  h.frameChannel({ bytes: 16 }, { role: "consumer" });
  h.__lwFc = new Set(Array.from(h.__lwFc, (f) => step("frame", f)));
  h.adoptCanvas({ transferControlToOffscreen: () => ({}), getBoundingClientRect: () => ({ width: 8, height: 8 }) });
  h._cv.end = step("canvas", h._cv.end);
  let q = null;
  if (withQueue) {
    q = lib.mpmc(L4);
    q.join(h);
    // Around the call, not in its place: the queue knows its entry by identity.
    const reg = h.__lwMq;
    reg.forEach = function (cb) { Map.prototype.forEach.call(this, (end, key, map) => step("queue", () => cb(end, key, map))()); };
  }
  const state = () => {
    log.push("spawned " + h.spawned + " pending " + h._pending.size + " canvas " + (h._cv !== null) +
      " lanes " + h.__lwMb.producer.size + (withQueue ? " queues " + h.__lwMq.size : ""));
  };
  for (let n = 0; n < 2; n++) {
    try { h[how](); log.push("return"); } catch (e) { log.push("throws " + e.message); }
    state();
  }
  if (q) q.dispose();
  return log;
}
const SCRIPTS = [];
for (const how of ["terminate", "destroy"]) for (const fault of [null, "worker", "lane", "canvas"]) SCRIPTS.push([how, fault]);
const nameOf = ([how, fault]) => how + (fault ? " with a throw from " + fault : " clean");

function terminateText(text) {
  const a = text.indexOf("\n  terminate() {"), b = text.indexOf("\n  }\n", a);
  assert.ok(a >= 0 && b > a, "golden: no terminate() in this text");
  return text.slice(a + 1, b + 4).split("\n");
}

// Regeneration: LW_CUT_GOLDEN=<the engine before the recovery> node test/mpmc-recovery.test.js
if (process.env.LW_CUT_GOLDEN) {
  const file = process.env.LW_CUT_GOLDEN, text = readFileSync(file, "utf8");
  const lib = await importText(text);
  const traces = {};
  for (const s of SCRIPTS) traces[nameOf(s)] = lifeTrace(lib, s[0], s[1], false);
  writeFileSync(GOLDEN, JSON.stringify({
    provenance: {
      from: basename(file), sha256: createHash("sha256").update(text).digest("hex"),
      bytes: Buffer.byteLength(text), node: process.version, by: "LW_CUT_GOLDEN in test/mpmc-recovery.test.js",
    },
    traces, terminate: terminateText(text),
  }, null, 1) + "\n");
}
const golden = () => JSON.parse(readFileSync(GOLDEN, "utf8"));

// Regression pin: green on the engine the golden was cut from.
C.goldenTraces = (M) => {
  const g = golden();
  for (const s of SCRIPTS) assert.deepEqual(lifeTrace(M.lib, s[0], s[1], false), g.traces[nameOf(s)], "golden: " + nameOf(s));
};

// One line more than before, directly after the line that retires the mailbox lanes.
C.oneLine = (M) => {
  const old = golden().terminate, now = terminateText(M.text);
  assert.equal(now.length, old.length + 1, "one line: terminate() has exactly one line more");
  const at = old.findIndex((l) => l.includes("retireLanes(this.__lwMb)"));
  assert.deepEqual([...now.slice(0, at + 1), ...now.slice(at + 2)], old, "one line: every old line is unchanged, the new one follows retireLanes");
  assert.match(now[at + 1], /__lwMq/, "one line: the new line runs the queue registry");
};

// With a queue: its end runs after the lanes and before the canvas; a throw in front of it leaves the entry.
C.queueOrder = (M) => {
  for (const how of ["terminate", "destroy"]) {
    const clean = lifeTrace(M.lib, how, null, true);
    const i = clean.indexOf("queue");
    assert.ok(i >= 0, "queue order, " + how + ": the queue is ended");
    assert.equal(clean[i - 1], "lane", "queue order, " + how + ": right after the lanes");
    assert.equal(clean[i + 1], "canvas", "queue order, " + how + ": before the canvas");
    assert.equal(clean.filter((x) => x === "queue").length, 1, "queue order, " + how + ": once over two calls");
    for (const fault of ["worker", "lane", "canvas"]) {
      const log = lifeTrace(M.lib, how, fault, true);
      const first = log.findIndex((x) => x.startsWith("throws "));
      const states = log.filter((x) => x.startsWith("spawned "));
      assert.ok(states[0].endsWith("queues " + (fault === "canvas" ? 0 : 1)), "queue order, " + how + ", " + fault + " throws: the entry stays for the next call");
      assert.equal(log.indexOf("queue") > first, fault !== "canvas", "queue order, " + how + ", " + fault + " throws: in which call");
      assert.ok(states[1].endsWith("queues 0"), "queue order, " + how + ", " + fault + " throws: the next call ends it");
      assert.equal(log.filter((x) => x === "queue").length, 1, "queue order, " + how + ", " + fault + " throws: ended once");
    }
  }
};

// --- 1 A1 to A9 ---------------------------------------------------------------

// unknownKept: an owner word 0 taken for a live worker.
C.a1Window = (M) => {
  const q = M.lib.mpmc(L4);
  const w1 = addEnd(M, q, L4), w2 = addEnd(M, q, L4);
  const t = push(q, 41);
  const spy = inWindow(() => { w1.h.terminate(); throw new Error("died"); });
  try { assert.throws(() => w1.end.drain(), /died/); } finally { spy.restore(); }
  assert.equal(spy.fired, 1, "A1: the window was hit");
  assert.equal(w2.end.drain(), 1, "A1: W2 runs the lost job once");
  assert.deepEqual(w2.calls.map((c) => [c.ticket, c.value]), [[t, 41]]);
  assert.equal(q.reissued, 1, "A1: reissued");
  assert.equal(q.settle(t), true);
  assert.equal(q.pending, 0, "A1: pending");
};

// markFirst: the mark left in the first memory keeps the slot for ever.
C.a2SameTicket = (M) => {
  const q = M.lib.mpmc(L4);
  const w1 = addEnd(M, q, L4, { options: { inflight: 2 }, onJob: () => true });
  const w2 = addEnd(M, q, L4);
  const t = push(q, 7);
  const spy = inWindow(() => { w1.side.holdIn = true; w2.h.terminate(); });
  try { assert.equal(w1.end.drain(), 1); } finally { spy.restore(); }
  w1.side.flush();
  assert.equal(q.reissued, 1, "A2: owner 0 in the window: re-issued");
  assert.equal(w1.end.drain(), 0, "A2: the same ticket again is not run");
  assert.equal(w1.calls.length, 1, "A2: one run");
  assert.equal(q.settle(t), true);
  assert.equal(q.settle(t), false, "A2: settled once");
  assert.equal(q.held, 1, "A2: held until done()");
  w1.end.done(t);
  assert.equal(q.held, 0, "A2: done() marks the latest claim");
};

// markWriteSealed: main writes into a sealed job table.
C.a3Sealed = (M) => {
  const q = M.lib.mpmc(L4);
  const w1 = addEnd(M, q, L4), w2 = addEnd(M, q, L4);
  const w3 = addEnd(M, q, L4, { onJob: () => true });
  const a = push(q, 61);
  assert.equal(w3.end.drain(), 1);
  const T0 = geometry(4, 1).T;
  const table = (b) => Array.from(new Uint8Array(b, T0));
  const gens = () => w3.side.inbox.concat(w3.side.got).filter((m) => m[0] === "lw:mq:gen");
  const g0 = w3.side.got.find((m) => m[0] === "lw:mq:gen")[1].sab;
  w3.side.holdIn = true;
  let s0 = null, s1 = null;
  const atSeal = (buffer, die, keep) => {
    const spy = spyAtomics({ n: 1, kind: "notify", word: EPOCH, buffer, after: true, run: () => keep(table(buffer)) });
    try { die(); } finally { spy.restore(); }
    assert.equal(spy.fired, 1, "A3: the seal woke the sleepers");
  };
  atSeal(g0, () => w1.h.terminate(), (x) => { s0 = x; });
  assert.equal(w3.side.inbox.length, 1, "A3: a new generation after the first death");
  const g1 = w3.side.inbox[0][1].sab;
  assert.equal(q.settle(a), true);
  for (let i = 0; i < 4; i++) push(q, 70 + i);
  assert.equal(q.settle(q.ticket), true);   // still in the ring: held until the next recovery
  atSeal(g1, () => w2.h.terminate(), (x) => { s1 = x; });
  push(q, 80);
  assert.deepEqual(table(g0), s0, "A3: generation 0 is not written after its seal");
  assert.deepEqual(table(g1), s1, "A3: generation 1 is not written after its seal");
  assert.equal(w3.calls[0].view[w3.calls[0].offset], 61, "A3: W3 still reads A");
  assert.ok(gens().length >= 2);
};

// markFwdWait: a kept job is in no ring, nobody will mark it.
C.a4Kept = (M) => {
  const { q, m } = group(M, L4, 2);
  const a = push(q, 1);
  assert.equal(take(m[1].sw), a);
  m[0].h.terminate();
  assert.equal(m[1].sw.gens.length, 2, "A4: a recovery");
  assert.deepEqual([q.reissued, takeAll(m[1].sw)], [0, []], "A4: the job of a live worker is kept, not put into the ring");
  assert.equal(q.settle(a), true);
  assert.equal(q.held, 0, "A4: a kept job frees its slot at once");
};

// leaveMarks, leaveSilent: dispose() of an end.
C.a5Leave = (M) => {
  for (const settled of [true, false]) {
    const q = M.lib.mpmc(L4);
    const w1 = addEnd(M, q, L4, { onJob: () => true }), w2 = addEnd(M, q, L4);
    const a = push(q, 33);
    assert.equal(w1.end.drain(), 1);
    const mem = new Int32Array(w1.side.got.find((m) => m[0] === "lw:mq:gen")[1].sab);
    const owner = geometry(4, 1).T / 4 + (a & 3) * (geometry(4, 1).stride / 4);
    if (settled) assert.equal(q.settle(a), true);
    w1.side.holdOut = true;
    w1.end.dispose();
    assert.ok(mem[owner] > 0, "A5: a leaver writes no mark");
    assert.equal(q.held, settled ? 1 : 0, "A5: before left arrives");
    w1.side.flush();
    if (settled) {
      assert.equal(q.held, 0, "A5: after left the slot is free");
      for (let i = 0; i < 4; i++) push(q, 90 + i);
      assert.equal(w1.calls[0].view[w1.calls[0].offset], 33, "A5: the leaver's view is intact");
    } else {
      assert.equal(w2.end.drain(), 1, "A5: the other worker runs the leaver's job");
      assert.deepEqual([w2.calls[0].ticket, w2.calls[0].value, q.reissued], [a, 33, 1]);
    }
  }
};

// givenReissued, givenHeld, givenSilent.
C.a6GivenUp = (M) => {
  const { q, m } = group(M, L4, 4, { maxReissues: 1 });
  const a = push(q, 5);
  let runs = 0;
  for (let i = 0; i < 3; i++) {
    if (take(m[i].sw) === a) runs++;
    m[i].h.terminate();
  }
  assert.equal(runs, 2, "A6: two runs with maxReissues 1");
  assert.deepEqual([q.takeExhausted(), q.takeExhausted()], [a, -1], "A6: reported once");
  assert.equal(q.pending, 1, "A6: still pending");
  assert.deepEqual(takeAll(m[3].sw), []);
  assert.equal(q.settle(a), true);
  assert.equal(q.held, 0, "A6: a given-up job frees its slot at once");
  for (let i = 0; i < 4; i++) push(q, i);
};

// allocLate, throwOut: the allocation fails.
C.a7NoMemory = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 2);
    const a = push(q, 1), b = push(q, 2), c = push(q, 3);
    assert.equal(take(m[0].sw), a);
    st.fail = Infinity;
    assert.equal(m[0].h.terminate(), m[0].h, "A7: terminate() returns the handle");
    assert.equal(m[1].sw.i32[STATE], 0, "A7: the old memory is not sealed");
    const ran = takeAll(m[1].sw);
    assert.deepEqual(ran, [b, c], "A7: the survivor runs what is in the ring");
    ran.forEach((t) => m[1].sw.mark(t));
    assert.equal(q.push([4], 0), 1, "A7: push() is 1 while the recovery is owed");
    st.fail = 0;
    const d = push(q, 4);
    assert.deepEqual(takeAll(m[1].sw), [a, d], "A7: the lost job runs after the retry, the new one behind it");
  } finally { st.restore(); }
};

// countEarly and every other half-written state: one throw at each Atomics call of terminate(), then a retry.
// W1 (dies) owns A, W2 owns B, C and D are in the ring. After: ring C, D (taken back), A (re-issue).
C.a8EveryStep = (M) => {
  let k = 1;
  for (; k < 500; k++) {
    const { q, m } = group(M, L4, 2);
    const t = [1, 2, 3, 4].map((v) => push(q, v));
    assert.equal(take(m[0].sw), t[0]);
    assert.equal(take(m[1].sw), t[1]);
    const spy = spyAtomics({ n: k, kind: ["load", "store", "add", "sub", "compareExchange", "exchange", "notify"], run: () => { throw new Error("injected"); } });
    try { m[0].h.terminate(); } finally { spy.restore(); }
    if (spy.fired === 0) break;
    if (m[1].sw.gens.length === 1) m[0].h.terminate();
    const what = "A8, throw at Atomics call " + k + ": ";
    assert.equal(m[1].sw.gens.length, 2, what + "one new generation");
    assert.deepEqual(takeAll(m[1].sw), [t[2], t[3], t[0]], what + "the ring");
    assert.deepEqual([q.reissued, q.pending, q.held, q.workers], [1, 4, 0, 1], what + "the counts");
    assert.deepEqual(t.map((x) => q.settle(x)), [true, true, true, true], what + "each settled once");
    t.slice(2).concat(t[0]).forEach((x) => m[1].sw.mark(x));
    assert.equal(q.held, 0, what + "held at the end");
    for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0, what + "no slot lost");
  }
  // Floor: GEN store, STATE, DEQ / cell of two take-backs, EPOCH, notify, two OWNER loads: more than 8 calls.
  assert.ok(k > 8 && k < 500, "A8: coverage, " + (k - 1) + " injection points");
};

// entryKept: 1 allocation for the queue and 1 per death.
C.a9Cycles = (M) => {
  const st = countSab();
  try {
    const q = M.lib.mpmc(L4);
    const f = fake(M);
    const idle = listening(f.h);
    for (let i = 0; i < 100; i++) {
      const sw = scriptWorker(i === 0 ? f.side : f.spawn(), L4);
      q.join(f.h);
      assert.equal(sw.gens.length, 1, "A9: cycle " + i);
      f.h.terminate();
      assert.equal(regSize(f.h), 0, "A9: registry after a death");
    }
    assert.equal(st.n, 101, "A9: SharedArrayBuffers after 100 deaths");
    assert.equal(regSize(f.h), 0, "A9: registry");
    assert.equal(listening(f.h), idle, "A9: listeners");
    const side = f.side, posts = side.got.length;
    f.h.terminate();
    assert.deepEqual([st.n, side.got.length], [101, posts], "A9: a second terminate()");
    const lone = fake(M);
    q.join(lone.h);
    lone.h.terminate();
    assert.equal(st.n, 101, "A9: a handle on which no end said hello: no recovery");
    assert.equal(regSize(lone.h), 0, "A9: and its entry is gone");
    const last = addMember(M, q, L4);
    q.dispose();
    const n = last.side.got.length;
    last.h.terminate();
    assert.deepEqual([st.n, last.side.got.length], [101, n], "A9: terminate() after dispose()");
  } finally { st.restore(); }
};

// --- 2 the three rows of the specification -----------------------------------

// A getter in src calls terminate() (no re-read after src).
C.getterTerminates = (M) => {
  const { q, m } = group(M, L4, 2);
  let reads = 0;
  const src = { get 0() { reads++; m[0].h.terminate(); return 55; } };
  assert.equal(q.push(src, 0, 1), 0, "getter: accepted");
  assert.deepEqual([reads, m[1].sw.gens.length, q.pending], [1, 2, 1], "getter: one recovery, one job");
  const t = take(m[1].sw);
  assert.equal(t, q.ticket, "getter: in the new ring");
  assert.deepEqual([m[1].sw.payload(t), m[1].sw.lengthOf(t)], [[55], 1], "getter: its own payload");
  assert.equal(take(m[1].sw), -1, "getter: once");
  m[1].sw.mark(t);
  assert.equal(q.settle(t), true);
  for (let i = 0; i < 4; i++) push(q, i);
};

// The recovery that the getter starts fails: after src is read push() retries once.
C.getterOwed = (M) => {
  for (const [fail, code] of [[1, 0], [2, 1]]) {
    const st = countSab();
    try {
      const { q, m } = group(M, L4, 2);
      const src = { get 0() { st.fail = fail; m[0].h.terminate(); return 55; } };
      assert.equal(q.push(src, 0, 1), code, "getter owed: the code after " + fail + " failures");
      st.fail = 0;
      assert.equal(q.pending, code === 0 ? 1 : 0, "getter owed: pending");
      for (let i = code === 0 ? 1 : 0; i < 4; i++) push(q, i);
      const got = takeAll(m[1].sw);
      assert.equal(got.length, 4, "getter owed: no slot lost");
      if (code === 0) assert.deepEqual(m[1].sw.payload(got[0]), [55]);
    } finally { st.restore(); }
  }
};

// A handler writes over its view and dies (copy from the old SharedArrayBuffer).
C.overwrittenView = (M) => {
  const layout = { capacity: 4, words: 3 };
  const { q, m } = group(M, layout, 2);
  assert.equal(q.push([5, 6], 0, 2), 0);
  const t = take(m[0].sw);
  const at = m[0].sw.at(m[0].sw.slotOf(t));
  m[0].sw.i32.set([0, 999, 998], at + 1);
  m[0].h.terminate();
  assert.equal(m[1].sw.gens.length, 2, "overwritten: a recovery");
  assert.equal(take(m[1].sw), t);
  assert.deepEqual([m[1].sw.lengthOf(t), m[1].sw.payload(t, 2)], [2, [5, 6]], "overwritten: the original LENGTH and payload");
};

// A throw after the seal (at the seal's notify), then a retry (taken-back list lost).
C.throwAfterSeal = (M) => {
  const { q, m } = group(M, L4, 2);
  const t = [1, 2, 3].map((v) => push(q, v));
  const old = m[1].sw.i32;
  const spy = spyAtomics({ n: 1, kind: "notify", word: EPOCH, after: true, run: () => { throw new Error("injected"); } });
  try { m[0].h.terminate(); } finally { spy.restore(); }
  assert.equal(spy.fired, 1, "after seal: the throw happened");
  assert.equal(old[STATE], 1, "after seal: the old memory stays sealed");
  assert.equal(m[1].sw.gens.length, 1, "after seal: owed");
  const d = push(q, 4);
  assert.deepEqual(takeAll(m[1].sw), [...t, d], "after seal: the taken-back jobs, none missing, none twice, then the new one");
  assert.deepEqual([q.pending, q.reissued], [4, 0]);
};

// --- 3 the new ring ------------------------------------------------------------

// capacity 4. Two jobs are done first, so that the ring holds t2 (slot 2), t3 (slot 3), t4 (slot 0), t5 (slot 1).
// `claimed` of them are with the worker that dies: those are re-issued by slot number, behind the taken back.
C.newRing = (M) => {
  const orders = { 0: [2, 3, 4, 5], 2: [4, 5, 2, 3], 3: [5, 4, 2, 3], 4: [4, 5, 2, 3] };
  for (const type of ["i32", "f64"]) {
    for (const seed of [null, M30 - 3]) {
      for (const claimed of [0, 2, 3, 4]) {
        const what = "new ring (" + type + ", seed " + seed + ", " + claimed + " claimed): ";
        const layout = { capacity: 4, words: 1, type };
        const { q, m } = group(M, layout, 2);
        if (seed !== null) m[1].sw.seed(seed);
        const t = [0, 1, 2, 3].map((v) => push(q, v + 0.5 * (type === "f64")));
        for (let i = 0; i < 2; i++) { const x = take(m[1].sw); assert.equal(x, t[i]); m[1].sw.mark(x); assert.equal(q.settle(x), true); }
        t.push(push(q, 4), push(q, 5));
        for (let i = 0; i < claimed; i++) assert.equal(take(m[0].sw), t[2 + i], what + "claimed");
        m[0].h.terminate();
        assert.equal(m[1].sw.gens.length, 2, what + "a recovery");
        const h = m[1].sw.i32;
        assert.deepEqual([h[DEQ], h[ENQ], h[EPOCH], h[WAITERS], h[STATE]], [0, 4, 0, 0, 0], what + "DEQ, ENQ, EPOCH, WAITERS, STATE");
        assert.deepEqual([h[CAP], h[WORDS], h[TYPE], h[GEN]], [4, 1, type === "f64" ? 1 : 0, 2], what + "cold words");
        assert.deepEqual([0, 1, 2, 3].map((p) => h[CELLS + 2 * p]), [1, 2, 3, 4], what + "seq");
        const got = takeAll(m[1].sw);
        assert.deepEqual(got, orders[claimed].map((i) => t[i]), what + "order");
        assert.equal(q.reissued, claimed, what + "reissued");
        assert.deepEqual(got.map((x) => m[1].sw.payload(x)[0]), orders[claimed].map((i) => (i < 4 ? i + 0.5 * (type === "f64") : i)), what + "payloads");
      }
    }
  }
  // Fewer jobs than cells: the empty cells keep seq p.
  const { q, m } = group(M, L4, 2);
  push(q, 1);
  m[0].h.terminate();
  const h = m[1].sw.i32;
  assert.deepEqual([h[ENQ], ...[0, 1, 2, 3].map((p) => h[CELLS + 2 * p])], [1, 1, 1, 2, 3], "new ring: seq of free cells");
};

// What one recovery took back is its own: a later one does not put it into the ring again.
C.secondRecovery = (M) => {
  for (const claimed of [true, false]) {
    const { q, m } = group(M, L4, 4);
    const t = [push(q, 1), push(q, 2)];
    m[0].h.terminate();
    if (claimed) assert.deepEqual(takeAll(m[1].sw), t);
    m[2].h.terminate();
    assert.deepEqual(takeAll(m[1].sw), claimed ? [] : t, "second recovery: no job twice (claimed " + claimed + ")");
    assert.deepEqual([q.pending, q.reissued, q.held], [2, 0, 0]);
  }
};

// --- 4 maxReissues ---------------------------------------------------------------

C.limitValues = (M) => {
  for (const [max, runs] of [[0, 1], [1, 2], [3, 4], [undefined, 6]]) {
    const { q, m } = group(M, L4, 7, max === undefined ? {} : { maxReissues: max });
    const a = push(q, 1);
    let n = 0;
    for (let i = 0; i < 6; i++) { if (take(m[i].sw) === a) n++; m[i].h.terminate(); }
    assert.equal(n, runs, "limit " + max + ": runs over 6 deaths");
    assert.equal(q.takeExhausted(), max === undefined ? -1 : a, "limit " + max + ": takeExhausted()");
    assert.equal(q.reissued, max === undefined ? 6 : max, "limit " + max + ": a job given up is not counted as re-issued");
  }
  for (const bad of [-1, 1.5, NaN, Infinity, "1", null]) {
    const st = countSab();
    try {
      assert.throws(() => M.lib.mpmc(L4, { maxReissues: bad }), (e) => e.message.startsWith("lite-worker: mpmc options.maxReissues"), "limit: bad value " + String(bad));
      assert.equal(st.n, 0, "limit: thrown before any state");
    } finally { st.restore(); }
  }
};

C.limitCauses = (M) => {
  const zero = { maxReissues: 0 };
  {
    const { q, m } = group(M, L4, 2, zero);
    const a = push(q, 1);
    assert.equal(take(m[0].sw), a);
    m[0].sw.left();
    assert.deepEqual([take(m[1].sw), q.takeExhausted(), q.reissued], [a, -1, 1], "cause: a leave does not count");
  }
  {
    const { q, m } = group(M, L4, 2, zero);
    const a = push(q, 1);
    m[0].h.terminate();
    assert.deepEqual([take(m[1].sw), q.takeExhausted(), q.reissued], [a, -1, 0], "cause: a take-back does not count");
  }
  {
    const st = countSab();
    try {
      const { q, m } = group(M, L4, 3, zero);
      const a = push(q, 1), b = push(q, 2);
      assert.equal(take(m[0].sw), a);
      assert.equal(take(m[1].sw), b);
      st.fail = 1;
      m[0].sw.left();
      assert.equal(m[2].sw.gens.length, 1, "cause: the leave's recovery failed");
      m[1].h.terminate();
      assert.deepEqual(takeAll(m[2].sw), [a], "cause: per id: the leaver's job runs again, the killed one's does not");
      assert.deepEqual([q.takeExhausted(), q.takeExhausted()], [b, -1]);
    } finally { st.restore(); }
  }
  {
    const { q, m } = group(M, L4, 2, zero);
    const a = push(q, 1);
    assert.equal(m[0].sw.claim(), a);
    m[0].sw.left();
    assert.deepEqual([take(m[1].sw), q.takeExhausted()], [a, -1], "cause: owner 0 with only leaves is not counted");
  }
  {
    const st = countSab();
    try {
      const { q, m } = group(M, L4, 3, zero);
      const a = push(q, 1);
      assert.equal(m[0].sw.claim(), a);
      st.fail = 1;
      m[0].sw.left();
      m[1].h.terminate();
      assert.deepEqual([takeAll(m[2].sw), q.takeExhausted()], [[], a], "cause: owner 0 with a terminate among the losses is counted");
    } finally { st.restore(); }
  }
};

// The allowance is the ticket's. capacity 2: the free list is first in, first out, so the third job has the
// slot of the first.
C.limitPerTicket = (M) => {
  const layout = { capacity: 2, words: 1 };
  const { q, m } = group(M, layout, 7, { maxReissues: 2 });
  const a = push(q, 1);
  for (let i = 0; i < 2; i++) { assert.equal(take(m[i].sw), a); m[i].h.terminate(); }
  assert.equal(take(m[2].sw), a, "per ticket: A uses up both re-issues");
  m[2].sw.mark(a);
  assert.equal(q.settle(a), true);
  const b = push(q, 2), c = push(q, 3);
  assert.equal(c % 2, a % 2, "per ticket: the same slot");
  assert.equal(take(m[2].sw), b);
  m[2].sw.mark(b);
  assert.equal(q.settle(b), true);
  for (const i of [3, 4]) {
    assert.equal(take(m[i].sw), c, "per ticket: the next job of the slot starts at 0");
    m[i].h.terminate();
    assert.equal(q.takeExhausted(), -1, "per ticket: the next job of the slot starts at 0");
  }
  assert.equal(take(m[5].sw), c, "per ticket: two re-issues of its own");
  m[5].h.terminate();
  assert.equal(q.takeExhausted(), c);
};

C.takeExhausted = (M) => {
  const { q, m } = group(M, L4, 4, { maxReissues: 0 });
  assert.equal(q.takeExhausted(), -1, "exhausted: nothing yet");
  const a = push(q, 1), b = push(q, 2), c = push(q, 3);
  assert.deepEqual([take(m[0].sw), take(m[0].sw), take(m[0].sw)], [a, b, c]);
  m[0].h.terminate();
  assert.equal(q.settle(a), true, "exhausted: settled before it was reported");
  assert.deepEqual([q.takeExhausted(), q.takeExhausted(), q.takeExhausted()], [b, c, -1], "exhausted: by slot, once each, the settled one skipped");
  m[1].h.terminate();
  m[2].h.terminate();
  assert.deepEqual([takeAll(m[3].sw), q.takeExhausted(), q.pending], [[], -1, 2], "exhausted: two more recoveries, no run, no second report");
  assert.equal(q.settle(b), true);
  assert.equal(q.held, 0, "exhausted: settle() frees the slot at once");
  const { q: r, m: n } = group(M, L4, 1, { maxReissues: 0 });
  push(r, 1); take(n[0].sw); n[0].h.terminate();
  r.dispose();
  assert.equal(r.takeExhausted(), -1, "exhausted: -1 after dispose()");
};

// --- 5 losses -------------------------------------------------------------------

C.lossNo = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 1);
    m[0].sw.no("size");
    assert.deepEqual([st.n, q.workers], [1, 0], "no to the first gen: no recovery");
    for (const why of ["gen", "ended"]) {
      const g = group(M, L4, 3);
      g.m[0].h.terminate();                        // the others now have been sent gen twice
      const before = st.n;
      g.m[1].sw.no(why);
      assert.equal(st.n, before + 1, "no '" + why + "' to a later gen: a recovery");
      assert.equal(g.q.workers, 1, "no '" + why + "': not counted");
      assert.equal(g.m[2].sw.gens.length, 3);
      g.m[1].sw.no(why); g.m[1].sw.left();
      for (const k of [9, 0]) {
        g.m[2].side.post("lw:mq:no", { id: 0, k, why });
        g.m[2].side.post("lw:mq:left", { id: 0, k });
      }
      g.m[0].sw.no(why); g.m[0].sw.left();
      assert.equal(st.n, before + 1, "no / left twice, of an unknown or a stale k: nothing");
      assert.equal(g.q.workers, 1);
    }
  } finally { st.restore(); }
};

// The end has the memory and claims inside join(); then join() throws.
C.lossFailedJoin = (M) => {
  const { q, m } = group(M, L4, 1);
  const a = push(q, 9);
  const f = fake(M);
  const sw = scriptWorker(f.side, L4);
  const deliver = f.side.deliver;
  let claimed = -1;
  f.side.deliver = (type, d) => {
    deliver(type, d);
    if (type === "lw:mq:join") { claimed = take(sw); throw new Error("late join"); }
  };
  assert.throws(() => q.join(f.h), /late join/);
  assert.equal(claimed, a, "failed join: the end had claimed");
  assert.equal(take(m[0].sw), a, "failed join: the job runs on another worker");
  assert.deepEqual([q.reissued, q.workers, regSize(f.h)], [1, 1, 0]);
};

// 200 ends come and go on one ctx. A hello of a new k compares d.k with the members of the handle: the reads of
// d.k say how many there are. Without the old ones it is a handful (< 20), with them more than 200.
C.lossMembers = (M) => {
  const { q, m } = group(M, L4, 1);
  const side = m[0].side;
  for (let k = 2; k <= 201; k++) {
    side.post("lw:mq:hello", { id: 0, k });
    side.post("lw:mq:left", { id: 0, k });
  }
  assert.equal(q.workers, 1, "200 ends: workers");
  let reads = 0;
  side.post("lw:mq:hello", { id: 0, get k() { reads++; return 500; } });
  assert.equal(q.workers, 2, "200 ends: the next one is served");
  assert.ok(reads < 20, "200 ends: the hello search sees " + reads + " reads");
};

// --- 6 owed --------------------------------------------------------------------

// One member owns job `a`; its death fails to allocate `n` times.
function owedSetup(M, st, n, members = 2) {
  const g = group(M, L4, members);
  g.a = push(g.q, 1);
  assert.equal(take(g.m[0].sw), g.a);
  st.fail = n;
  const tries = st.tries;
  g.m[0].h.terminate();
  assert.equal(st.tries, tries + 1, "owed: the death tried to allocate");
  assert.equal(g.m[1].sw.gens.length, 1, "owed: no new generation yet");
  return g;
}

C.owedCodes = (M) => {
  const st = countSab();
  try {
    const { q, m } = owedSetup(M, st, Infinity);
    let tries = st.tries;
    assert.equal(q.push([1], 0, 99), 3, "owed: a bad length is 3");
    assert.equal(st.tries, tries, "owed: and does not retry");
    assert.equal(q.push([1], 0), 1, "owed: 1 while it fails");
    assert.equal(st.tries, tries + 1, "owed: exactly one retry per push()");
    assert.deepEqual([q.pending, q.workers], [1, 1]);
    q.dispose();
    tries = st.tries;
    assert.deepEqual([q.push([1], 0, 99), q.push([1], 0)], [4, 4], "owed: retired comes first");
    assert.equal(st.tries, tries);
    assert.equal(m[1].sw.ends.length, 1);
  } finally { st.restore(); }
};

C.owedRetries = (M) => {
  const st = countSab();
  try {
    for (const by of ["push", "join", "terminate", "left", "other"]) {
      const g = owedSetup(M, st, 1, 4);
      const sw = g.m[1].sw;
      if (by === "push") push(g.q, 2);
      if (by === "join") addMember(M, g.q, L4);
      if (by === "terminate") g.m[0].h.terminate();
      if (by === "left") g.m[2].sw.left();
      if (by === "other") g.m[3].h.terminate();
      assert.equal(sw.gens.length, 2, "owed, retried by " + by);
      assert.equal(take(sw), g.a, "owed, retried by " + by + ": the lost job runs");
      assert.equal(g.q.reissued, 1);
    }
  } finally { st.restore(); }
};

C.owedJoin = (M) => {
  const st = countSab();
  try {
    const g = owedSetup(M, st, 2);
    const f = fake(M);
    const idle = listening(f.h);
    const sw = scriptWorker(f.side, L4);
    assert.throws(() => g.q.join(f.h), /no memory/, "owed join: the retry's error");
    assert.deepEqual([regSize(f.h), listening(f.h), sw.joins.length], [0, idle, 0], "owed join: nothing is joined");
    g.q.join(f.h);
    assert.equal(sw.gens.length, 1);
    assert.equal(sw.gen.g, 2, "owed join: then it succeeds with the new generation");
    g.m[0].f.spawn();
    const again = scriptWorker(g.m[0].f.side, L4);
    g.q.join(g.m[0].h);
    assert.equal(again.gens.length, 1, "owed: the handle whose recovery failed joins again");
  } finally { st.restore(); }
};

// push(v) with every call of Atomics behind its publish cut short: the job is in, and its wake is owed.
function pushNoWake(q, v) {
  const real = ["load", "store", "compareExchange", "notify"].map((k) => [k, Atomics[k]]);
  let published = false, r = null, threw = false;
  for (const [name, f] of real) {
    Atomics[name] = (...a) => {
      if (published) throw new RangeError("injected");
      if (name === "store" && a[1] === CELLS) published = true;
      return f.apply(Atomics, a);
    };
  }
  try { r = q.push([v], 0); } catch (e) { threw = true; } finally { for (const [name, f] of real) Atomics[name] = f; }
  assert.deepEqual([published, threw, r, q.pending], [true, false, 0, 1], "owed wake: push() returns 0");
  return q.ticket;
}

// A push() owes a wake, then a terminate() whose recovery finds no memory: nobody pays the wake while that recovery is
// owed, so it wakes the sleepers of the old memory itself, and the job runs without another call of the queue.
C.owedSleeper = async (M) => {
  const st = countSab();
  let w2 = null;
  try {
    const q = M.lib.mpmc(L4);
    const w1 = addEnd(M, q, L4);
    w2 = addEnd(M, q, L4);
    const mem = new Int32Array(st.made[0]);
    w2.end.watch();
    await until(() => Atomics.load(mem, WAITERS) === 1, "owed sleeper: asleep");
    const t = pushNoWake(q, 4);
    await nap(10);
    assert.deepEqual([w2.calls.length, Atomics.load(mem, WAITERS)], [0, 1], "owed sleeper: it slept through the push");
    st.fail = Infinity;
    const tries = st.tries;
    w1.h.terminate();
    assert.equal(st.tries, tries + 1, "owed sleeper: the recovery tried to allocate");
    await until(() => w2.calls.length === 1, "owed sleeper: woken by the failed recovery");
    assert.deepEqual([w2.calls[0].ticket, w2.calls[0].value, st.made.length], [t, 4, 1], "owed sleeper: its job, from the old memory");
  } finally { if (w2) w2.end.dispose(); st.restore(); }
};

// settle() while owed, of a taken-back job too (the failure is after the seal).
C.owedSettle = (M) => {
  const { q, m } = group(M, L4, 2);
  const a = push(q, 1), b = push(q, 2), c = push(q, 3);
  assert.equal(take(m[0].sw), a);
  const spy = spyAtomics({ n: 1, kind: "notify", word: EPOCH, after: true, run: () => { throw new Error("injected"); } });
  try { m[0].h.terminate(); } finally { spy.restore(); }
  assert.equal(m[1].sw.gens.length, 1, "owed settle: owed");
  assert.deepEqual([q.settle(a), q.settle(b), q.settle(b)], [true, true, false], "owed settle: a lost and a taken-back job");
  m[0].h.terminate();
  assert.deepEqual(takeAll(m[1].sw), [c], "owed settle: the settled ones do not run");
  assert.deepEqual([q.pending, q.held, q.reissued], [1, 0, 0], "owed settle: pending, held, reissued");
};

C.owedDispose = (M) => {
  const st = countSab();
  try {
    const g = owedSetup(M, st, Infinity);
    g.q.dispose();
    const tries = st.tries;
    assert.deepEqual([g.q.push([1], 0), g.q.settle(g.a), g.q.held, g.q.pending, g.q.workers], [4, false, 0, null, 0], "owed dispose: C-37");
    assert.throws(() => g.q.join(fake(M).h), /lite-worker: mpmc/);
    assert.deepEqual([regSize(g.m[0].h), regSize(g.m[1].h)], [0, 0], "owed dispose: the waiting entries go too");
    g.m[0].h.terminate();
    assert.equal(st.tries, tries, "owed dispose: no recovery runs any more");
    st.fail = 0;
    const q2 = M.lib.mpmc(L4);
    g.m[0].f.spawn();
    q2.join(g.m[0].h);
    q2.join(g.m[1].h);
  } finally { st.restore(); }
};

C.owedHello = (M) => {
  const st = countSab();
  try {
    const g = owedSetup(M, st, 1);
    g.m[1].side.post("lw:mq:hello", { id: 0, k: 2 });
    const gens = () => g.m[1].side.got.filter((x) => x[0] === "lw:mq:gen" && x[1].k === 2).map((x) => x[1].g);
    assert.deepEqual(gens(), [1], "owed hello: the old memory");
    push(g.q, 2);
    assert.deepEqual(gens(), [1, 2], "owed hello: then the next one with everybody else");
  } finally { st.restore(); }
};

// --- 7 foreign code in a gen post -------------------------------------------

C.nestedPost = (M) => {
  for (const what of ["terminate", "dispose", "push", "join"]) {
    const g = group(M, L4, 4);
    let done = false, late = null, pushed = -1;
    const act = () => {
      if (done) return;
      done = true;
      if (what === "terminate") g.m[2].h.terminate();
      if (what === "dispose") g.q.dispose();
      if (what === "push") pushed = push(g.q, 8);
      if (what === "join") late = addMember(M, g.q, L4);
    };
    g.m[1].side.failPost = (type) => { if (type === "lw:mq:gen") act(); };
    g.m[0].h.terminate();
    assert.equal(done, true, "nested " + what + ": the post ran");
    const survivors = what === "terminate" ? [1, 3] : [1, 2, 3];
    for (const i of survivors) {
      const gs = g.m[i].sw.gens.map((x) => x.g);
      assert.deepEqual(gs.slice(), gs.slice().sort((x, y) => x - y), "nested " + what + ": never an older generation after a newer one, end " + i);
      if (what !== "dispose") assert.equal(gs[gs.length - 1], what === "terminate" ? 3 : 2, "nested " + what + ": end " + i + " has the last one");
    }
    if (what === "dispose") {
      assert.deepEqual(survivors.map((i) => g.m[i].sw.ends.length), [1, 1, 1], "nested dispose: every end is told");
      // End 1's own gen is inside the post that ran dispose(): it may arrive behind the end. The others get no
      // further gen.
      for (const i of [2, 3]) {
        assert.deepEqual(g.m[i].sw.gens.map((x) => x.g), [1], "nested dispose: the posts stop, end " + i);
        assert.equal(g.m[i].side.got[g.m[i].side.got.length - 1][0], "lw:mq:end", "nested dispose: no gen after end");
      }
    } else if (what === "push") {
      assert.equal(take(g.m[3].sw), pushed, "nested push: claimable");
    } else if (what === "join") {
      assert.deepEqual(late.sw.gens.map((x) => x.g), [2], "nested join: the current generation");
      assert.equal(g.q.workers, 4);
    } else assert.equal(g.q.workers, 2, "nested terminate: workers");
  }
};

C.genPostThrows = (M) => {
  for (const by of ["hello", "recovery", "join", "push"]) {
    const g = group(M, L4, 3);
    let fail = 1;
    g.m[1].side.failPost = (type) => { if (type === "lw:mq:gen" && fail-- > 0) throw new Error("gen post"); };
    g.m[0].h.terminate();
    assert.equal(g.q.workers, 1, "gen post throws: not counted");
    assert.equal(g.m[2].sw.gen.g, 2, "gen post throws: the others get it");
    if (by === "hello") g.m[1].sw.hello();
    if (by === "recovery") g.m[2].h.terminate();
    if (by === "join") addMember(M, g.q, L4);
    if (by === "push") push(g.q, 1);
    assert.equal(g.m[1].sw.gen.g, by === "recovery" ? 3 : 2, "gen post throws: repeated by the next " + by);
    assert.equal(g.q.workers, by === "join" ? 3 : by === "recovery" ? 1 : 2, "gen post throws, " + by + ": workers");
  }
};

// --- 7b a memory that did not go out ---------------------------------------

// Count the gen posts to a member; `act(n)` runs inside the n-th (from 1) one and may throw.
function genPosts(member, act) {
  const c = { n: 0 };
  member.side.failPost = (type) => { if (type === "lw:mq:gen") { c.n++; if (act) act(c.n); } };
  return c;
}
const broken = () => { throw new Error("gen post"); };
const gensOf = (member) => member.sw.gens.map((x) => x.g);

C.owedPostOnce = (M) => {
  const { q, m } = group(M, L4, 2);
  const a = push(q, 1), b = push(q, 2);
  assert.equal(take(m[0].sw), a);
  const posts = genPosts(m[1], (n) => { if (n === 1) broken(); });
  assert.equal(m[0].h.terminate(), m[0].h, "post once: terminate() returns");
  assert.deepEqual([posts.n, q.workers], [1, 0], "post once: the survivor has not got it");
  const c = push(q, 3);
  assert.deepEqual([posts.n, q.workers, gensOf(m[1])], [2, 1, [1, 2]], "post once: push() posts gen exactly once more");
  assert.deepEqual(takeAll(m[1].sw), [b, a, c], "post once: the survivor runs that job, the re-issued one and the new one");
  push(q, 4);
  assert.equal(posts.n, 2, "post once: nothing is owed any more");
};

C.owedPostAlways = (M) => {
  const { q, m } = group(M, L4, 3);
  const a = push(q, 1);
  assert.equal(take(m[0].sw), a);
  let works = false;
  const posts = genPosts(m[1], () => { if (!works) broken(); });
  m[0].h.terminate();
  assert.equal(posts.n, 1);
  for (let i = 0; i < 6; i++) {
    assert.equal(q.push([i], 0), 0, "post always: every push is accepted");
    assert.equal(posts.n, 2 + i, "post always: one attempt per push");
    const got = takeAll(m[2].sw);
    assert.equal(got.length, i === 0 ? 2 : 1, "post always: the other survivor runs everything");
    for (const t of got) { m[2].sw.mark(t); assert.equal(q.settle(t), true, "post always: settle() as with the gate open"); }
    assert.equal(q.held, 0, "post always: held");
  }
  const lone = fake(M);
  q.join(lone.h);
  lone.h.terminate();
  assert.equal(regSize(lone.h), 0, "post always: a dead entry is buried");
  works = true;
  const before = posts.n;
  push(q, 7);
  assert.deepEqual([posts.n, gensOf(m[1]), q.workers], [before + 1, [1, 2], 2], "post always: the next push attaches it");
  push(q, 8);
  assert.equal(posts.n, before + 1, "post always: and no more posts");
};

C.owedPostCutShort = (M) => {
  for (const how of ["post throws", "post is a throwing getter"]) {
    const { q, m } = group(M, L4, 4);
    const a = push(q, 1);
    assert.equal(take(m[0].sw), a);
    if (how === "post throws") genPosts(m[1], (n) => { if (n === 1) broken(); });
    else Object.defineProperty(m[1].h, "post", { configurable: true, get: broken });
    assert.equal(m[0].h.terminate(), m[0].h, how + ": terminate() returns");
    const b = push(q, 2);
    assert.deepEqual([gensOf(m[2]), gensOf(m[3])], [[1, 2], [1, 2]], how + ": the others have it");
    if (how !== "post throws") {
      assert.equal(q.workers, 2, how + ": the broken one is not counted");
      delete m[1].h.post;
    }
    const c = push(q, 3);
    assert.deepEqual([gensOf(m[1]), q.workers], [[1, 2], 3], how + ": all of them get it by pushes alone");
    assert.deepEqual(takeAll(m[1].sw), [a, b, c], how + ": the jobs");
  }
};

// push() from inside a post of the round (sync transport). Both survivors missed the recovery's post.
C.owedPostNested = (M) => {
  for (const throwsAfter of [false, true]) {
    const what = "nested push in the round" + (throwsAfter ? ", the post then throws" : "") + ": ";
    const { q, m } = group(M, L4, 3);
    let depth = 0, inner = -1;
    const one = genPosts(m[1], (n) => {
      if (n === 1) broken();
      assert.ok(++depth < 5, what + "no endless recursion");
      try { if (inner === -1) { inner = -2; inner = push(q, 8); } } finally { depth--; }
      if (throwsAfter && n === 2) broken();
    });
    const two = genPosts(m[2], (n) => { if (n === 1) broken(); });
    m[0].h.terminate();
    const outer = push(q, 9);
    assert.ok(inner >= 0, what + "push() runs the round, and the one inside it is accepted");
    assert.equal(two.n, 2, what + "one more post to the second");
    assert.equal(one.n, 2, what + "one post of the round to the first");
    if (throwsAfter) {
      push(q, 10);
      assert.equal(one.n, 3, what + "the post that threw behind the inner round is still owed");
    }
    assert.deepEqual([gensOf(m[1]).filter((g) => g === 2).length, gensOf(m[2])], [1, [1, 2]], what + "no member gets a generation twice");
    const got = takeAll(m[2].sw);
    assert.deepEqual([got.filter((t) => t === inner).length, got.filter((t) => t === outer).length], [1, 1], what + "both jobs once");
    assert.equal(q.workers, 2);
  }
};

// The second survivor keeps throwing: the push() inside the first one's post must not try it once more.
C.owedPostNestedBroken = (M) => {
  const { q, m } = group(M, L4, 3);
  let inner = false;
  genPosts(m[1], (n) => {
    if (n === 1) broken();
    if (!inner) { inner = true; push(q, 8); }
  });
  const two = genPosts(m[2], broken);
  m[0].h.terminate();
  assert.equal(two.n, 1);
  push(q, 9);
  assert.ok(inner, "nested, second broken: the post of the round ran");
  assert.equal(two.n, 2, "nested, second broken: one attempt per member in one round");
};

// The post a hello makes is still under way (it can still throw) when a push() inside it runs a round: that round
// must not take the member for reached.
C.owedPostUnderWay = (M) => {
  const { q, m } = group(M, L4, 3);
  let inner = false;
  const posts = genPosts(m[1], (n) => {
    if (n === 2) { push(q, 8); inner = true; }
    if (n <= 2) broken();
  });
  m[0].h.terminate();
  m[1].sw.hello();
  assert.ok(inner, "under way: the push inside the post was accepted");
  push(q, 9);
  assert.deepEqual([posts.n, gensOf(m[1]), q.workers], [3, [1, 2], 2], "under way: the post that threw is still owed");
};

C.owedPostCodes = (M) => {
  const { q, m } = group(M, L4, 2, { maxReissues: 0 });
  const a = push(q, 1);
  assert.equal(take(m[0].sw), a);
  const posts = genPosts(m[1], broken);
  m[0].h.terminate();
  assert.equal(q.takeExhausted(), a, "owed posts: takeExhausted() as with the gate open");
  assert.equal(q.settle(a), true);
  assert.equal(q.push([1], 0, 99), 3, "owed posts: a bad length is 3");
  assert.equal(posts.n, 1, "owed posts: and posts nothing");
  for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0, "owed posts: never 1 for this reason");
  assert.equal(posts.n, 5, "owed posts: one attempt per push");
  assert.equal(q.push([4], 0), 1, "owed posts: 1 is for a full queue");
  const n = posts.n, sent = m[1].side.got.length;
  q.dispose();
  assert.deepEqual([q.push([1], 0, 99), q.push([1], 0)], [4, 4], "owed posts: retired comes first");
  assert.equal(posts.n, n, "owed posts: dispose() posts no gen");
  assert.deepEqual(m[1].side.got.slice(sent).map((x) => x[0]), ["lw:mq:end"], "owed posts: only end");
};

// Regression pin: the FIRST gen post of an end owes nothing.
C.firstPostThrows = (M) => {
  const { q, m } = group(M, L4, 1);
  const f = fake(M);
  const sw = scriptWorker(f.side, L4);
  const late = { f, h: f.h, side: f.side, sw };
  const posts = genPosts(late, (n) => { if (n === 1) broken(); });
  q.join(f.h);
  assert.deepEqual([posts.n, q.workers], [1, 1]);
  push(q, 1); push(q, 2);
  assert.equal(posts.n, 1, "first post: a push() does not repeat it when nothing else is owed");
  sw.hello();
  assert.deepEqual([posts.n, gensOf(late), q.workers], [2, [1], 2], "first post: the next hello does");
};

// The stack limit. f() runs j frames above the overflow.
C.stackDepths = (M) => {
  let owed = 0;
  for (let j = 0; j <= 300; j++) {
    const { q, m } = group(M, L4, 2);
    const a = push(q, 1), b = push(q, 2);
    assert.equal(take(m[0].sw), a);
    let threw = false;
    const f = () => { threw = true; try { m[0].h.terminate(); threw = false; } catch (e) { /* the caller's to repeat */ } };
    const up = () => { let r; try { r = up(); } catch (e) { r = 0; } if (r === j) f(); return r + 1; };
    up();
    if (m[0].side.dead && (q.workers !== 1 || m[1].sw.gens.length !== 2)) owed++;
    if (threw) m[0].h.terminate();   // one that returned has recorded the loss
    const c = push(q, 3), d = push(q, 4);
    assert.equal(q.workers, 1, "stack, depth " + j + ": the survivor has the memory");
    assert.deepEqual(takeAll(m[1].sw).sort((x, y) => x - y), [a, b, c, d].sort((x, y) => x - y), "stack, depth " + j + ": the survivor runs all jobs, each once");
  }
  assert.ok(owed > 0, "stack: some depths left something owed");
};

// --- 7c off() that throws, and join() after its retry ------------------------

// Every off() of this handle removes its listener and then calls act() (default: throws).
function offRuns(h, act = () => { throw new Error("off"); }) {
  const on = h.on.bind(h);
  h.on = (type, fn) => { const off = on(type, fn); return () => { off(); act(); }; };
}
function handleWith(M, q, act) {
  const f = fake(M);
  offRuns(f.h, act);
  const sw = scriptWorker(f.side, L4);
  q.join(f.h);
  return { f, h: f.h, side: f.side, sw };
}

C.offThrows = (M) => {
  for (const where of ["terminate", "burial after a retry"]) {
    const st = countSab();
    try {
      const q = M.lib.mpmc(L4);
      const gone = handleWith(M, q), other = addMember(M, q, L4);
      const a = push(q, 1);
      assert.equal(take(gone.sw), a);
      st.fail = where === "terminate" ? 0 : 1;
      assert.equal(gone.h.terminate(), gone.h, where + ": off() throws: terminate() returns");
      if (where !== "terminate") push(q, 2);
      assert.equal(other.sw.gens.length, 2, where + ": off() throws: the recovery is complete");
      assert.equal(take(other.sw), a, where + ": off() throws: the job runs");
      assert.deepEqual([listening(gone.h), regSize(gone.h)], [0, 0], where + ": off() throws: every listener and the entry are gone");
    } finally { st.restore(); }
  }
};

// The first off() of the burial ends another worker, and that recovery cannot allocate.
C.offFailsRecovery = (M) => {
  const st = countSab();
  try {
    const q = M.lib.mpmc(L4);
    let second = null, fired = false;
    const first = handleWith(M, q, () => { if (!fired) { fired = true; st.fail = 1; second.h.terminate(); } });
    second = addMember(M, q, L4);
    const other = addMember(M, q, L4);
    const a = push(q, 1), b = push(q, 2);
    assert.equal(take(first.sw), a);
    assert.equal(take(second.sw), b);
    assert.equal(first.h.terminate(), first.h);
    assert.deepEqual([fired, st.fail], [true, 0], "off() fails a recovery: it ran");
    // Looked at before anything repairs: the burial stopped, the second handle waits for the recovery.
    assert.equal(regSize(second.h), 1, "off() fails a recovery: registry: the second handle is still registered");
    const tries = st.tries;
    second.h.terminate();
    assert.deepEqual([st.tries, regSize(second.h)], [tries + 1, 0], "off() fails a recovery: a second terminate() repeats it");
    const c = push(q, 3);
    assert.deepEqual(takeAll(other.sw).sort((x, y) => x - y), [a, b, c].sort((x, y) => x - y), "off() fails a recovery: every job, once");
    assert.deepEqual([regSize(first.h), regSize(second.h)], [0, 0], "off() fails a recovery: registry");
    assert.deepEqual([listening(first.h), listening(second.h)], [0, 0], "off() fails a recovery: listeners");
    second.f.spawn();
    q.join(second.h);
  } finally { st.restore(); }
};

C.joinChecksAgain = (M) => {
  for (const what of ["join", "dispose"]) {
    const st = countSab();
    try {
      const { q, m } = group(M, L4, 2);
      const f = fake(M);
      const sw = scriptWorker(f.side, L4);
      st.fail = 1;
      m[0].h.terminate();
      let ran = false;
      m[1].side.failPost = (type) => {
        if (type !== "lw:mq:gen" || ran) return;
        ran = true;
        if (what === "join") q.join(f.h); else q.dispose();
      };
      assert.throws(() => q.join(f.h), what === "join" ? /in this queue already/ : /after dispose/, "join again: " + what + " inside the retry is seen");
      assert.equal(ran, true);
      assert.deepEqual([listening(f.h), regSize(f.h), sw.joins.length], what === "join" ? [3, 1, 1] : [0, 0, 0], "join again, " + what + ": one join or none");
    } finally { st.restore(); }
  }
};

// --- 7d rules of the contract, each on its own -------------------------------

// scripted members answer as worker k = 1 of their handle
const refuse = (member, why = "x") => member.side.post("lw:mq:no", { id: 0, k: 1, why });
// A member joins and is terminated at once: every other one has now been sent a memory twice.
const churn = (M, q) => addMember(M, q, L4).h.terminate();

// A refused member stays listed. An owner word 0 is still nobody's.
C.zeroOwnerAfterNo = (M) => {
  const { q, m } = group(M, L4, 3);
  churn(M, q);
  refuse(m[0]);
  const t = push(q, 1);
  assert.equal(m[1].sw.claim(), t);
  m[1].h.terminate();
  assert.equal(q.reissued, 1, "zero owner: nobody has it, though a refused end is still listed");
  assert.equal(take(m[2].sw), t);
};

// Attempts count: the one under way too.
C.noInsidePost = (M) => {
  const { q, m } = group(M, L4, 2);
  const a = push(q, 1);
  assert.equal(take(m[0].sw), a);
  genPosts(m[0], (n) => { if (n === 1) refuse(m[0], "size"); });
  churn(M, q);
  assert.equal(q.reissued, 1, "no inside its second gen post: its job goes on");
  assert.equal(take(m[1].sw), a);
};

// And one whose post threw, though the end got it. No join() after it: a join() would post to it again by itself.
C.noAfterThrownPost = (M) => {
  const { q, m } = group(M, L4, 2);
  const f = fake(M);
  const sw = scriptWorker(f.side, L4);
  let once = true;
  f.side.latePost = (type) => { if (type === "lw:mq:gen" && once) { once = false; throw new Error("late"); } };
  q.join(f.h);
  assert.equal(sw.gens.length, 1, "thrown post: it had delivered");
  const a = push(q, 1);
  assert.equal(take(sw), a);
  m[1].h.terminate();
  f.side.post("lw:mq:no", { id: 0, k: 1, why: "x" });
  assert.equal(q.reissued, 1, "thrown post: it counts as sent, the no behind it is a loss");
  assert.equal(take(m[0].sw), a);
};

C.disposeInRetry = (M) => {
  for (const srcRead of [0, 1]) {   // a getter and a plain array
    const st = countSab();
    try {
      const { q, m } = group(M, L4, 3);
      st.fail = 1;
      m[0].h.terminate();
      genPosts(m[1], () => q.dispose());
      let reads = 0, code;
      try { code = q.push(srcRead === 0 ? { get 0() { reads++; return 1; } } : [2], 0); } catch (e) { code = "threw " + e.message; }
      assert.equal(code, 4, "dispose() inside a post of the retry: 4");
      assert.equal(reads, 0, "dispose() inside a post of the retry: src is not read");
    } finally { st.restore(); }
  }
};

C.disposeDeadListeners = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 2);
    st.fail = 1;
    m[0].h.terminate();
    assert.equal(listening(m[0].h), 3, "dead listeners: still there while owed");
    q.dispose();
    assert.equal(listening(m[0].h), 0, "dead listeners: dispose() takes them off");
  } finally { st.restore(); }
};

// A join() that throws is a leave.
C.failedJoinCause = (M) => {
  const { q, m } = group(M, L4, 1, { maxReissues: 0 });
  const a = push(q, 1);
  const f = fake(M);
  const sw = scriptWorker(f.side, L4);
  f.side.latePost = (type) => { if (type === "lw:mq:join") { assert.equal(take(sw), a); throw new Error("late join"); } };
  assert.throws(() => q.join(f.h), /late join/);
  assert.deepEqual([q.takeExhausted(), q.reissued], [-1, 1], "failed join: a leave, it does not count");
  assert.equal(take(m[0].sw), a);
  assert.equal(q.settle(a), true);
};

// M4: a failed join() takes its listeners off and tells the end; the others get the new memory after that.
C.failedJoinOrder = (M) => {
  const { q, m } = group(M, L4, 1);
  push(q, 1);
  const log = [];
  const f = fake(M);
  const old = m[0].sw.i32, sealed = [];
  offRuns(f.h, () => { log.push("off"); sealed.push(Atomics.load(old, STATE)); });
  const sw = scriptWorker(f.side, L4);
  f.side.latePost = (type) => { if (type === "lw:mq:join") { take(sw); throw new Error("late join"); } };
  f.side.failPost = (type) => { if (type === "lw:mq:end") log.push("end"); };
  m[0].side.failPost = (type) => { if (type === "lw:mq:gen") log.push("gen"); };
  assert.throws(() => q.join(f.h), /late join/);
  assert.deepEqual(log, ["off", "off", "off", "end", "gen"], "failed join: the listeners, the end, then the gen to the others (M4)");
  assert.equal(sealed[0], 1, "failed join: the recovery first, the old memory is sealed at the first off()");
};

// A terminate() among the losses one recovery covers, a leave behind it.
C.killedThenLeft = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 3, { maxReissues: 0 });
    const t = push(q, 1);
    assert.equal(m[0].sw.claim(), t);
    st.fail = 1;
    m[0].h.terminate();
    m[1].sw.left();
    assert.equal(q.takeExhausted(), t, "killed then left: the terminate() is still among the losses");
  } finally { st.restore(); }
};

// A covered terminate() is over: the next recovery has its own causes.
C.causesCleared = (M) => {
  const { q, m } = group(M, L4, 3, { maxReissues: 0 });
  m[0].h.terminate();
  const t = push(q, 1);
  assert.equal(m[1].sw.claim(), t);
  m[1].sw.left();
  assert.equal(q.takeExhausted(), -1, "causes cleared: owner 0 and only a leave");
  assert.equal(take(m[2].sw), t);
};

C.noIsALeave = (M) => {
  const { q, m } = group(M, L4, 2, { maxReissues: 0 });
  const a = push(q, 1);
  assert.equal(take(m[0].sw), a);
  churn(M, q);
  refuse(m[0], "ended");
  assert.deepEqual([q.takeExhausted(), q.reissued], [-1, 1], "a no is a leave: it does not count");
  assert.equal(take(m[1].sw), a);
};

// terminate() runs at most as many entries as the registry had at its start.
C.registryBound = (M) => {
  const h = M.lib.defineWorker(() => {});
  M.lib.mpmc(L4).join(h);
  let late = 0;
  h.__lwMq.set(50, () => { h.__lwMq.delete(50); h.__lwMq.set(101, () => { late++; h.__lwMq.delete(101); }); });
  h.terminate();
  assert.equal(late, 0, "registry bound: an entry made inside terminate() belongs to the next one");
};

// A taken-back job that is settled while the recovery is owed frees its slot at once.
C.owedSettleSlot = (M) => {
  const { q, m } = group(M, L4, 2);
  const t = push(q, 1);
  const spy = spyAtomics({ n: 1, kind: "notify", word: EPOCH, run: () => { throw new Error("injected"); } });
  try { m[0].h.terminate(); } finally { spy.restore(); }
  assert.equal(m[1].sw.gens.length, 1);
  assert.equal(q.settle(t), true);
  assert.deepEqual([q.pending, q.held], [0, 0], "owed settle: the slot of a taken-back job is free");
};

// A recovery that fails at the second slot has used up nothing of the first.
C.failedAttemptAllowance = (M) => {
  const { q, m } = group(M, L4, 3, { maxReissues: 1 });
  const a = push(q, 1), b = push(q, 2);
  assert.equal(take(m[0].sw), a);
  assert.equal(take(m[1].sw), b);
  const g = geometry(4, 1), owner1 = g.T / 4 + g.stride / 4;
  const spy = spyAtomics({ n: 1, kind: "load", word: owner1, run: () => { throw new Error("injected"); } });
  try { m[0].h.terminate(); } finally { spy.restore(); }
  assert.equal(spy.fired, 1, "failed attempt: the throw happened");
  churn(M, q);
  assert.deepEqual([q.takeExhausted(), q.reissued], [-1, 1], "failed attempt: it uses up no allowance");
  assert.equal(take(m[2].sw), a);
};

C.nothingToRefused = (M) => {
  const { q, m } = group(M, L4, 2);
  churn(M, q);
  refuse(m[0]);
  const n = m[0].sw.gens.length;
  churn(M, q);
  assert.equal(m[0].sw.gens.length, n, "nothing goes to an end that refused");
};

// The listeners of the dead entry go before the posts, which are last.
C.postsLast = (M) => {
  const q = M.lib.mpmc(L4);
  const log = [];
  const gone = handleWith(M, q, () => log.push("off"));
  const other = addMember(M, q, L4);
  other.side.failPost = (type) => log.push(type);
  gone.h.terminate();
  assert.deepEqual(log, ["off", "off", "off", "lw:mq:gen"], "the posts are the last step");
};

// join() of a handle that is in the queue already: refused before any retry.
C.refusedJoinNoRetry = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 2);
    st.fail = 1;
    m[0].h.terminate();
    const tries = st.tries;
    assert.throws(() => q.join(m[1].h), /in this queue already/);
    assert.equal(st.tries, tries, "a join() that cannot be: no retry");
  } finally { st.restore(); }
};

// A transport that delivers a waiting hello inside on(), and drops what nobody listens to. The end claims and
// leaves inside that delivery: main must be listening for left already.
C.leftInsideOn = (M) => {
  const { q, m } = group(M, L4, 1);
  const a = push(q, 1);
  const f = fake(M);
  let claimed = -1;
  f.side.on("lw:mq:gen", () => {
    const d = f.side.got.filter((x) => x[0] === "lw:mq:gen").pop()[1];
    const h = new Int32Array(d.sab), p = Atomics.load(h, DEQ), c = CELLS + 2 * (p & 3);
    Atomics.store(h, DEQ, p + 1);
    claimed = h[c + 1];
    Atomics.store(h, c, p + 4);
    Atomics.store(h, geometry(4, 1).T / 4 + (claimed & 3) * (geometry(4, 1).stride / 4), d.w);
    f.side.post("lw:mq:left", { id: 0, k: 1 });
  });
  const on = f.h.on.bind(f.h);
  let waiting = true;
  f.h.on = (type, fn) => {
    const off = on(type, fn);
    if (type === "lw:mq:hello" && waiting) { waiting = false; f.side.post("lw:mq:hello", { id: 0, k: 1 }); }
    return off;
  };
  q.join(f.h);
  assert.equal(claimed, a, "left inside on(): the end had claimed");
  assert.equal(q.workers, 1, "left inside on(): the end that left is not counted");
  assert.equal(take(m[0].sw), a, "left inside on(): its job runs elsewhere");
};

// A terminate() that cannot take the entry out throws and leaves it whole: a push() in between does not bury it,
// the second call does all of it. The stack limit is stood in for by the Array method the take-out calls.
C.killWhole = (M) => {
  for (const name of ["indexOf", "splice"]) {
    const what = "kill whole, " + name + ": ";
    const q = M.lib.mpmc(L4);
    const x = addEnd(M, q, L4, { onJob: () => true }), y = addEnd(M, q, L4);
    push(q, 1);
    assert.equal(x.end.drain(1), 1);
    const real = Array.prototype[name];
    let fired = false, threw = false;
    Array.prototype[name] = function (...a) {
      if (!fired) { fired = true; throw new RangeError("limit"); }
      return Reflect.apply(real, this, a);
    };
    try { x.h.terminate(); } catch (e) { threw = true; } finally { Array.prototype[name] = real; }
    assert.equal(fired, true, what + "the throw happened");
    assert.equal(threw, true, what + "terminate() throws, the entry was not taken out");
    assert.equal(q.push([2], 0), 0);
    assert.equal(regSize(x.h), 1, what + "the entry waits for the second terminate()");
    x.h.terminate();
    assert.deepEqual([regSize(x.h), listening(x.h)], [0, 0], what + "the second call takes it out");
    y.end.drain();
    assert.deepEqual(y.calls.map((c) => c.value).sort(), [1, 2], what + "both jobs run");
    x.f.spawn();
    q.join(x.h);
    assert.equal(regSize(x.h), 1, what + "the handle can join again");
  }
};

// A transport that delivers a waiting hello inside on(), to an end that refuses the memory at once.
C.noInsideOn = (M) => {
  const q = M.lib.mpmc(L4);
  const f = fake(M);
  f.side.on("lw:mq:gen", () => f.side.post("lw:mq:no", { id: 0, k: 1, why: "size" }));
  const on = f.h.on.bind(f.h);
  let waiting = true;
  f.h.on = (type, fn) => {
    const off = on(type, fn);
    if (type === "lw:mq:hello" && waiting) { waiting = false; f.side.post("lw:mq:hello", { id: 0, k: 1 }); }
    return off;
  };
  q.join(f.h);
  assert.equal(waiting, false, "no inside on(): the hello was delivered");
  assert.equal(q.workers, 0, "no inside on(): it is heard");
};

// --- 8 real generations at the worker's end ----------------------------------

C.threeGenerations = (M) => {
  const st = countSab();
  try {
    const q = M.lib.mpmc(L4);
    const w = addEnd(M, q, L4, { options: { inflight: 3 }, onJob: () => true });
    const others = [addMember(M, q, L4), addMember(M, q, L4)];
    const t = [];
    for (let i = 0; i < 3; i++) {
      t.push(push(q, 10 + i));
      assert.equal(w.end.drain(), 1, "three generations: job " + i);
      if (i < 2) others[i].h.terminate();
    }
    assert.equal(st.n, 3, "three generations: three memories");
    assert.equal(q.reissued, 0, "three generations: a job of a live worker is kept, never re-issued");
    const geo = geometry(4, 1);
    const owner = (gen, x) => new Int32Array(st.made[gen])[(geo.T + (x & 3) * geo.stride) / 4];
    const wid = owner(0, t[0]);
    for (const i of [1, 2, 0]) w.end.done(t[i]);
    assert.deepEqual(t.map((x, i) => owner(i, x)), [-wid, -wid, -wid], "three generations: each marked in the memory of its claim");
    assert.deepEqual(w.calls.map((c) => c.view[c.offset]), [10, 11, 12]);
    assert.deepEqual(t.map((x) => q.settle(x)), [true, true, true]);
    assert.deepEqual([q.held, q.reissued], [0, 0], "three generations: held, reissued");
  } finally { st.restore(); }
};

C.thrownOverGeneration = (M) => {
  const q = M.lib.mpmc(L4);
  const w = addEnd(M, q, L4, { onJob: (v, o, len, t, n) => { if (n === 1) throw new Error("once"); } });
  const other = addMember(M, q, L4);
  const a = push(q, 21);
  assert.throws(() => w.end.drain(), /once/);
  other.h.terminate();
  assert.equal(w.side.got.filter((x) => x[0] === "lw:mq:gen").length, 2, "thrown: the generation changed");
  assert.equal(w.end.drain(), 1, "thrown: redelivered after the generation change");
  assert.deepEqual(w.calls.map((c) => c.value), [21, 21]);
  assert.equal(w.calls[1].view.buffer, w.calls[0].view.buffer, "thrown: from the memory of its first claim");
  assert.equal(q.settle(a), true);
  assert.deepEqual([q.held, q.pending, q.reissued], [0, 0, 0], "thrown: nothing left");
};

// The end sleeps on generation 1; its wake is delivered only after it took generation 2 and sleeps there.
C.lateWaker = async (M) => {
  const st = countSab();
  const real = Atomics.waitAsync;
  let w = null, fire = null;
  try {
    const q = M.lib.mpmc(L4);
    w = addEnd(M, q, L4);
    const other = addMember(M, q, L4);
    const first = st.made[0];
    Atomics.waitAsync = (...a) => {
      const r = real(...a);
      if (a[0].buffer !== first || !r.async || fire !== null) return r;
      return { async: true, value: new Promise((res) => { fire = () => res("ok"); }) };
    };
    w.end.watch();
    const m1 = new Int32Array(first);
    await until(() => m1[WAITERS] === 1, "late waker: asleep on generation 1");
    other.h.terminate();
    assert.equal(st.n, 2, "late waker: a second memory");
    const m2 = new Int32Array(st.made[1]);
    await until(() => Atomics.load(m2, WAITERS) === 1, "late waker: asleep on generation 2");
    fire();
    await nap(5);
    assert.deepEqual([Atomics.load(m1, WAITERS), Atomics.load(m2, WAITERS)], [0, 1], "late waker: WAITERS of both memories");
    push(q, 3);
    await until(() => w.calls.length === 1, "late waker: the next push wakes it");
  } finally { Atomics.waitAsync = real; if (w) w.end.dispose(); st.restore(); }
};

// --- 9 a terminated worker that is still running ------------------------------

C.stillRunning = (M) => {
  const { q, m } = group(M, L4, 2);
  const a = push(q, 1), b = push(q, 2);
  const dead = m[0].sw, old = dead.i32;
  const c = dead.claimStart();
  assert.equal(c.ticket, a);
  m[0].h.terminate();
  assert.equal(m[1].sw.gens.length, 2, "still running: a recovery");
  const mem = m[1].sw.sab, snap = Array.from(new Uint8Array(mem));
  dead.release(c);
  dead.own(a);
  assert.equal(dead.claim(), -1, "still running: nothing left in the sealed ring");
  dead.mark(a);
  dead.left();
  assert.equal(old[STATE], 1);
  assert.deepEqual(Array.from(new Uint8Array(mem)), snap, "still running: nothing in the new memory changes");
  assert.deepEqual(takeAll(m[1].sw), [b, a], "still running: b taken back, a re-issued");
  assert.deepEqual([q.settle(a), q.settle(a), q.settle(b)], [true, false, true], "still running: each settled once");
};

// --- 10 a seeded random run ----------------------------------------------------

// 2 to 4 real ends over microtask delivery, the real handle and the real queue. `op` picks the step, `key` the
// target; the handler has a stream of its own.
async function randomRun(M, seed, total) {
  const op = xorshift32(seed), key = xorshift32(seed ^ 0x5bd1e995), job = xorshift32(seed ^ 0x27d4eb2f);
  const layout = { capacity: 8, words: 1 };
  const st = countSab();
  const q = M.lib.mpmc(layout, { maxReissues: 3 });
  const nodes = [], results = [], value = new Map(), open = new Set(), errors = [], ran = new Set();
  const geo = geometry(8, 1);
  let again = [];
  let calm = false, next = 1;
  const pick = (list) => list[(key() * list.length) | 0];
  const attach = (n) => {
    n.held = new Set();
    n.end = M.end(n.f.side, layout, {
      inflight: 2,
      onJob: (v, o, length, ticket) => {
        ran.add(ticket);
        if (open.has(ticket) && v[o] !== value.get(ticket)) errors.push("payload of " + ticket);
        const r = calm ? 0 : job();
        if (r > 0.85) { total.thrown++; n.threw = true; throw new Error("job"); }
        if (r > 0.6) { n.held.add(ticket); return true; }
        results.push(ticket);
      },
    });
  };
  const add = () => {
    const n = { f: fake(M, { later: true }) };
    q.join(n.f.h);
    attach(n);
    nodes.push(n);
  };
  const respawn = async (n) => {
    n.end.unwatch();
    n.f.spawn();
    q.join(n.f.h);   // may throw while a recovery is owed: the caller tries again
    attach(n);
  };
  const die = async (n) => {
    for (const t of open) if (!ran.has(t)) total.takenBack++;   // never run: still in the ring
    for (const x of nodes) for (const t of x.held) if (x !== n && open.has(t)) total.kept++;
    n.f.h.terminate();
    try { await respawn(n); } catch (e) { total.joinRefused++; st.fail = 0; q.join(n.f.h); attach(n); }
  };
  const drain = (n, max) => {
    try { n.end.drain(max); } catch (e) { if (e.message !== "job") errors.push(e.message); }
  };
  const deliver = () => {
    const t = results.splice((key() * results.length) | 0, 1)[0];
    if (t === undefined) return;
    const want = open.has(t);
    if (q.settle(t) !== want) errors.push("settle of " + t + " is not " + want);
    if (want) { open.delete(t); total.settled++; } else total.duplicate++;
  };
  const stray = (e) => { if (!e || e.message !== "job") errors.push(String(e && e.message)); };
  const saved = process.listeners("unhandledRejection");
  process.removeAllListeners("unhandledRejection");
  process.on("unhandledRejection", stray);
  try {
    add(); add(); add();
    await tick();
    for (let step = 0; step < 600; step++) {
      const r = op(), n = pick(nodes);
      if (r < 0.28) {
        const v = next++;
        if (q.push([v], 0) === 0) { value.set(q.ticket, v); open.add(q.ticket); total.push++; }
      } else if (r < 0.45) { drain(n, 1 + ((key() * 3) | 0)); total.drain++; }
      else if (r < 0.53) { if (n.held.size) { const t = pick([...n.held]); n.held.delete(t); n.end.done(t); results.push(t); total.done++; } }
      else if (r < 0.66) { deliver(); }
      else if (r < 0.70) { n.end.watch(); total.watch++; }
      else if (r < 0.73) { n.end.unwatch(); total.unwatch++; }
      else if (r < 0.76) { n.end.dispose(); attach(n); total.leave++; }
      else if (r < 0.80) { await die(n); total.death++; }
      else if (r < 0.83) { st.fail = 1; await die(n); st.fail = 0; total.noMemory++; }
      else if (r < 0.85) { if (results.length) results.push(pick(results)); }
      else if (r < 0.88) { if (nodes.length < 4) add(); }
      else {
        // The window: somebody dies between this end's claim and its OWNER store. "own": itself.
        const own = key() < 0.5;
        const other = own ? n : pick(nodes.filter((x) => x !== n));
        let hit = false;
        const spy = inWindow(() => { hit = true; other.f.h.terminate(); if (own) throw new Error("job"); });
        try { drain(n, 1); } finally { spy.restore(); }
        if (hit) {
          total.window++;                  // owner 0 for the job just claimed
          await tick();
          if (!own) {
            // The job claimed in the window is held and re-issued. Its OWNER in the new memory is 0 until a claim.
            const w = n.f.side.got.filter((x) => x[0] === "lw:mq:gen").pop()[1].w;
            for (const t of n.held) again.push({ n, t, w, mem: new Int32Array(st.made[st.made.length - 1]) });
            drain(n, 2);
          }
          await respawn(other);
        }
      }
      await tick();
      again = again.filter((x) => {
        if (!x.n.held.has(x.t) || x.mem[(geo.T + (x.t & 7) * geo.stride) / 4] !== x.w) return true;
        total.again++;                     // claimed once more by the end that holds it
        return false;
      });
      for (let t = q.takeExhausted(); t >= 0; t = q.takeExhausted()) {
        if (!open.has(t)) errors.push("given up, not open: " + t);
        assert.equal(q.settle(t), true, "random: settle() of a given-up job");
        open.delete(t); total.givenUp++;
      }
      assert.deepEqual(errors, [], "random, seed " + seed + ", step " + step);
    }
    calm = true;
    st.fail = 0;
    for (let round = 0; round < 60 && (open.size > 0 || results.length > 0 || q.held > 0); round++) {
      for (const n of nodes) {
        drain(n, 8);
        for (const t of n.held) { n.end.done(t); results.push(t); }
        n.held.clear();
      }
      while (results.length > 0) deliver();
      for (let t = q.takeExhausted(); t >= 0; t = q.takeExhausted()) { q.settle(t); open.delete(t); total.givenUp++; }
      await tick();
    }
    assert.deepEqual(errors, [], "random, seed " + seed);
    assert.deepEqual([open.size, q.pending, q.held], [0, 0, 0], "random, seed " + seed + ": every job ended, nothing held");
    total.reissued += q.reissued;
    for (let i = 0; i < 8; i++) assert.equal(q.push([0], 0), 0, "random, seed " + seed + ": capacity pushes at the end");
  } finally {
    for (const n of nodes) n.end.unwatch();
    await nap(3);
    process.removeAllListeners("unhandledRejection");
    saved.forEach((f) => process.on("unhandledRejection", f));
    st.restore();
  }
}
C.random = async (M) => {
  const total = { push: 0, drain: 0, done: 0, watch: 0, unwatch: 0, leave: 0, death: 0, noMemory: 0, window: 0, again: 0,
    thrown: 0, kept: 0, takenBack: 0, settled: 0, duplicate: 0, givenUp: 0, joinRefused: 0, reissued: 0 };
  for (let seed = 1; seed <= 6; seed++) await randomRun(M, seed * 7919, total);
  // Floors: 6 runs of 600 steps, about two thirds of the lowest count seen over 6 seed sets (push 319 to 362,
  // drain 606 to 662, done 64 to 85, watch 134 to 153, unwatch 97 to 131, leave 101 to 127, death 136 to 160,
  // noMemory 107 to 126, window 142 to 192, again 9 to 22, thrown 142 to 190, kept 221 to 320, takenBack 108 to
  // 171, settled 244 to 268, duplicate 504 to 553, givenUp 73 to 99, reissued 687 to 746).
  for (const [name, floor] of [["push", 210], ["drain", 400], ["done", 40], ["watch", 85], ["unwatch", 60], ["leave", 65],
    ["death", 90], ["noMemory", 70], ["window", 90], ["again", 5], ["thrown", 90], ["kept", 140], ["takenBack", 70],
    ["settled", 160], ["duplicate", 300], ["givenUp", 45], ["reissued", 450]]) {
    assert.ok(total[name] >= floor, "random: coverage of " + name + ": " + total[name] + " < " + floor + " " + JSON.stringify(total));
  }
};

// --- 11 retention ----------------------------------------------------------------

const CHILD = `
import { createLeakTracker, createOwnerCascadeOrphanKernel, createAsyncRetentionKernel } from "@zakkster/lite-leak";
import { readFileSync } from "node:fs";
ENDOF
const text = readFileSync(0, "utf8");
const lib = await import("data:text/javascript;base64," + Buffer.from(text, "utf8").toString("base64"));
const end = endOf(text);
// Node's own report would print the data: URL of the engine first.
process.on("uncaughtException", (e) => { console.error("CHILD " + e.message); process.exit(1); });
const tracker = createLeakTracker({ name: "mqr", onLeak() {}, onWarning() {} });
tracker.registerKernel(createOwnerCascadeOrphanKernel());
tracker.registerKernel(createAsyncRetentionKernel());
const NOOP = function () {};
const nap = (ms) => new Promise((r) => setTimeout(r, ms));
const settle = async () => { for (let i = 0; i < 5; i++) { gc(); await nap(20); } };
let side = null;
globalThis.Blob = class { constructor() {} };
globalThis.URL = { createObjectURL: () => "blob:x", revokeObjectURL() {} };
globalThis.Worker = class {
  constructor() {
    const on = new Map(), w = this;
    const s = side = { sab: null,
      on(t, f) { let set = on.get(t); if (!set) on.set(t, set = new Set()); set.add(f); return () => set.delete(f); },
      post(t, d) { if (w.onmessage) w.onmessage({ data: { t, i: 0, d } }); } };
    this.postMessage = (tx) => { if (tx.t === "lw:mq:gen") s.sab = tx.d.sab; const set = on.get(tx.t), d = { ...tx.d }; if (set) set.forEach((f) => f(d)); };
    this.terminate = () => {};
  }
};
const layout = { capacity: 4, words: 1 };
const q = lib.mpmc(layout);
const h = lib.defineWorker(() => {});
const kept = [];
let cycles = 0;
function cycle(keep) {
  h.spawn();
  const s = side;
  const onJob = () => {};
  const e = end(s, layout, { onJob });
  q.join(h);
  if (q.push([1], 0) !== 0) throw new Error("push " + cycles);
  e.drain();
  const sab = s.sab;
  h.terminate();
  q.settle(q.ticket);
  tracker.track(sab, NOOP, "memory"); tracker.track(e, NOOP, "end"); tracker.track(s, NOOP, "ctx");
  if (keep) kept.push(sab, e, s);
  cycles++;
}
for (let i = 0; i < 50; i++) cycle(false);
// 50 queues whose dispose() is cut in its seal (one Atomics.notify throws) and made again.
let cut = 0, disposes = 0;
// A function: a loop's last locals at the top of a module can stay reachable.
function disposeCycle(i) {
  const q2 = lib.mpmc(layout), h2 = lib.defineWorker(() => {});
  h2.spawn();
  const s = side, e = end(s, layout, { onJob() {} }), notify = Atomics.notify;
  q2.join(h2);
  if (q2.push([1], 0) !== 0) throw new Error("push, dispose " + i);
  e.drain();
  Atomics.notify = () => { Atomics.notify = notify; cut++; throw new RangeError("cut"); };
  try { q2.dispose(); } catch (x) { if (x.message !== "cut") throw x; } finally { Atomics.notify = notify; }
  q2.dispose(); e.dispose(); h2.terminate();
  tracker.track(q2, NOOP, "queue"); tracker.track(s.sab, NOOP, "memory"); tracker.track(e, NOOP, "end");
  tracker.track(s, NOOP, "ctx");
  disposes++;
}
for (let i = 0; i < 50; i++) disposeCycle(i);
// 50 queues with a failed join() whose end post throws, then a cut gen on the same handle and repeated dispose().
let kept8 = 0, owed = 0;
function owedCycle(i) {
  const q3 = lib.mpmc(layout), h3 = lib.defineWorker(() => {});
  h3.spawn();
  const s = side, e = end(s, layout, { onJob() {} });
  const real = h3._worker.postMessage;
  h3._worker.postMessage = (tx) => {
    if (tx.t === "lw:mq:end") { owed++; throw new RangeError("end"); }
    real(tx);
    if (tx.t === "lw:mq:join") throw new RangeError("join");
  };
  try { q3.join(h3); } catch (x) { if (x.message !== "join") throw x; }
  try { q3.dispose(); } catch (x) { if (x.message !== "end") throw x; }
  h3._worker.postMessage = real;
  const q4 = lib.mpmc(layout), brand = Object.getOwnPropertyDescriptor;
  h3.spawn();
  const s4 = side, e4 = end(s4, layout, { onJob() {} });
  Object.getOwnPropertyDescriptor = (o, k) => {
    if (o === SharedArrayBuffer.prototype) { Object.getOwnPropertyDescriptor = brand; kept8++; throw new RangeError("limit"); }
    return brand(o, k);
  };
  try { q4.join(h3); } catch (x) { if (x.message !== "limit") throw x; } finally { Object.getOwnPropertyDescriptor = brand; }
  e4.drain();
  q3.dispose(); q4.dispose(); q4.dispose(); e4.dispose(); e.dispose(); h3.terminate();
  for (const [o, n] of [[q3, "queue"], [q4, "queue"], [e, "end"], [e4, "end"], [s, "ctx"], [s4, "ctx"]]) tracker.track(o, NOOP, n);
  if (s4.sab) tracker.track(s4.sab, NOOP, "memory");
}
for (let i = 0; i < 50; i++) owedCycle(i);
side = null;
await settle();
const left = tracker.size();
cycle(true);
side = null;
await settle();
console.log(JSON.stringify({ cycles, cut, disposes, left, control: tracker.size() - left, kept: kept.length, kept8, owed }));
process.exit(0);
`;

// A child that reads the text from stdin. It is a file: a piped `input` over 64 KiB hangs now and then.
let spawnSeq = 0;
function spawnText(text, args, timeout) {
  const f = join(tmpdir(), "lw-mqr-" + process.pid + "-" + (spawnSeq++) + ".txt");
  writeFileSync(f, text);
  const fd = openSync(f, "r");
  try {
    return spawnSync(process.execPath, args, { cwd: ROOT, encoding: "utf8", stdio: [fd, "pipe", "pipe"], timeout });
  } finally { closeSync(fd); unlinkSync(f); }
}

C.retention = (M) => {
  const r = spawnText(M.text, ["--expose-gc", "--input-type=module", "-e", CHILD.replace("ENDOF", () => endOf.toString())], 25000);
  assert.equal(r.status, 0, "retention: the child failed (" + (r.error ? r.error.code : r.signal || r.status) + "): " + String(r.stderr || "").split("\n").filter((l) => l.startsWith("CHILD")).join(" "));
  const out = JSON.parse(r.stdout.trim().split("\n").pop());
  assert.equal(out.cycles, 51);
  assert.deepEqual([out.cut, out.disposes], [50, 50], "retention: 50 disposes, each cut and made again");
  assert.equal(out.control, 3, "retention: control, three held objects stay tracked");
  assert.ok(out.owed >= 50 && out.kept8 === 50, "retention: each cycle had a thrown end post and a cut gen: " + out.owed + "/" + out.kept8);
  assert.equal(out.left, 0, "retention: tracker.size() after 50 deaths");
};

// --- U4c: every cut (CONTRACT-U4c A1 to A4) ----------------------------------

// Scripted seats with queued wires, so that a case decides when a message is heard. The record of jobs is the
// test's own; the engine is read through push / settle / takeExhausted / pending / held / workers / ticket / reissued, and attached / watching of an end.
const L2 = { capacity: 4, words: 2 };
function world(mpmc, make, options = {}) {
  const W = { seats: [], jobs: new Map(), n: 0, bad: [], q: mpmc(L2, Object.assign({ mode: "shared" }, options)) };
  const bad = W.wrong = (s) => { if (!W.bad.includes(s)) W.bad.push(s); };
  W.seat = (inflight = 2, o = {}) => {
    const main = new Map(), own = new Map();
    const S = { inq: [], outq: [], dead: false, gone: false, held: [], heard: [], ran: [], calls: [], finishes: false, throwNext: 0, inflight,
      get listeners() { return main.size; }, get inner() { return own.size; },
      on(t, f) { main.set(t, f); return () => { main.delete(t); }; },
      post(t, d) {
        if (o.failJoin && t === "lw:mq:join") { o.failJoin = false; main.get("lw:mq:hello")({ id: 0, k: 1 }); throw new Error("join post"); }
        if (!S.dead) { S.inq.push([t, d]); S.heard.push(t); }
        if (d.sab) S.sab = d.sab;
      },
      kill() { S.dead = true; [...(S.__lwMq || new Map()).values()].forEach((f) => f()); },
    };
    S.ctx = { on(t, f) { own.set(t, f); return () => { own.delete(t); }; }, post(t, d) { S.outq.push([t, d]); S.sent.push(t); } };
    S.sent = [];
    S.pump = () => {
      for (let i = 0; S.inq.length || S.outq.length; i++) {
        assert.ok(i < 200, "world: the wires come to rest");
        if (S.inq.length) { const [t, d] = S.inq.shift(); if (own.has(t) && !S.dead) own.get(t)(d); }
        if (S.outq.length) { const [t, d] = S.outq.shift(); if (main.has(t) && !S.dead) main.get(t)(d); }
      }
    };
    S.deliver = (t, d) => { if (main.has(t)) main.get(t)(d); };
    S.tell = (t, d) => own.get(t)(d);
    S.start = () => {
      S.e = make(S.ctx, L2, { inflight, wake: "manual", onJob(v, off, len, t) {
        const j = W.jobs.get(t);
        if (!j) bad("ran an unknown ticket");
        else if (v[off] !== j.v || v[off + 1] !== -j.v || len !== 2) bad("WRONG PAYLOAD");
        if (S.throwNext > 0) { S.throwNext--; throw new Error("handler"); }
        S.calls.push(t);
        if (S.finishes) { S.ran.push(t); return undefined; }
        if (!S.held.some((h) => h.t === t)) S.held.push({ t, v, off, val: v[off] });
        return true;
      } });
    };
    W.q.join(S);
    if (!o.mute) S.start();
    W.seats.push(S);
    if (!o.hold) S.pump();
    return S;
  };
  W.took = (v) => {
    for (const [u, j] of W.jobs) if (!j.done && (u & 3) === (W.q.ticket & 3)) bad("TWO JOBS IN ONE SLOT");
    W.jobs.set(W.q.ticket, { v, done: false });
  };
  W.push = () => { const v = ++W.n, r = W.q.push([v, -v], 0); if (r === 0) W.took(v); return r; };
  W.settle = (t) => { if (W.q.settle(t)) { const j = W.jobs.get(t); if (!j || j.done) bad("settled twice"); else j.done = true; } };
  W.end = (S) => {
    for (const t of S.ran.splice(0)) W.settle(t);
    for (const h of S.held.splice(0)) { if (h.v[h.off] !== h.val) bad("TORN under a handler"); W.settle(h.t); S.e.done(h.t); }
  };
  W.pump = () => W.seats.forEach((S) => S.pump());
  W.work = () => {
    for (let g = 0; g < 6; g++) {
      W.pump();
      for (const S of W.seats) if (!S.dead && S.e) { S.e.drain(); W.end(S); }
      W.pump();
    }
  };
  // Measured before anything repairs the queue: no join, no further loss. Free slots are counted last.
  W.judge = () => {
    W.pump(); W.push(); W.work();
    let given = 0;
    for (let t = W.q.takeExhausted(); t !== -1 && given < 9; t = W.q.takeExhausted()) { given++; W.settle(t); }
    W.work();
    const open = [...W.jobs.values()].filter((j) => !j.done).length;
    if (open) bad("JOBS WAIT OR ARE LOST");
    if (W.q.pending !== 0 || W.q.held !== 0) bad("pending / held stay");
    const live = W.seats.filter((S) => !S.dead && !S.gone && S.e);
    if (W.q.workers !== live.length || live.some((S) => !S.e.attached)) bad("an end is not counted in workers");
    const slots = [];
    while (slots.length < 9 && W.push() === 0) slots.push(W.q.ticket & 3);
    if (slots.length !== 4 || new Set(slots).size !== 4) bad("capacity is not 4");
    return { given, slots: slots.join() };
  };
  return W;
}
const fillW = (W, n) => { for (let i = 0; i < n; i++) assert.equal(W.push(), 0, "setup: push"); };
const noMemory = (body) => {
  const Real = globalThis.SharedArrayBuffer;
  globalThis.SharedArrayBuffer = function () { throw new RangeError("no memory"); };
  try { body(); } finally { globalThis.SharedArrayBuffer = Real; }
};

const builds = new Map();
const build = (M) => { let b = builds.get(M.text); if (!b) builds.set(M.text, b = cutter(M.text)); return b; };
// setup(W) -> { op, again(threw), after(W, threw), verdict(W, threw) }. The op is run once to count its points, then
// cut at each of them, alone and with the 1, 3 or all points that follow. A cut op is called again (again: true).
function everyCut(M, name, side, setup, { options, verdict } = {}) {
  const { mpmc, make, X } = build(M);
  X.side = side;
  const start = () => { X.on = false; const W = world(mpmc, make, options); return [W, setup(W)]; };
  const run = (W, c) => {
    let threw = null;
    try { c.op(); } catch (x) { threw = x; }
    X.on = false;
    if (threw && !/^cut |join post|handler/.test(threw.message)) W.wrong("FOREIGN ERROR " + threw.message);
    return threw;
  };
  let [W, c] = start();
  X.at = -1; X.n = 0; X.on = true;
  run(W, c);
  const points = X.n;
  assert.ok(points > 0, name + ": the op passes cut points");
  let fired = 0;
  for (const many of [1, 2, 4, Infinity]) {
    for (let k = 1; k <= points; k++) {
      [W, c] = start();
      X.n = 0; X.at = k; X.run = many; X.fired = 0; X.where = ""; X.hits = []; X.on = true;
      const threw = run(W, c), where = X.where;
      W.offCuts = offCuts(X.hits);
      if (X.fired) fired++;
      X.at = -1;
      try {
        (verdict || recovered)(W, c, threw);
      } catch (x) { W.wrong("throws later: " + x.message); }
      assert.deepEqual(W.bad, [], name + ": cut " + k + " of " + points + " (run " + many + ", at " + where + "): " + W.bad.join("; "));
    }
  }
  assert.equal(fired, 4 * points, name + ": every asked cut fired");
}
// An off() that was cut at its call is not called again (hush(), accepted): that one listener may stay.
const offCuts = (hits) => hits.filter((h) => / f\(\)$/.test(h)).length;
// The verdict of a recovery and of a send: the retry, then nothing lost and the counts of the uncut run.
function recovered(W, c, threw) {
  if (threw && c.again) c.op();
  if (c.after) c.after(threw);
  const got = W.judge();
  if (c.reissued !== undefined && W.q.reissued !== c.reissued) W.wrong("reissued " + W.q.reissued + " not " + c.reissued);
  if (c.given !== undefined && got.given !== c.given) W.wrong("given up " + got.given + " not " + c.given);
  if (c.uncut && got.slots !== c.uncut.slots) W.wrong("slot order " + got.slots + " not " + c.uncut.slots);
}
// The slot order of the next pushes is compared with the same case uncut (A1).
function withUncut(M, setup, options) {
  const { mpmc, make, X } = build(M);
  X.on = false;
  const W = world(mpmc, make, options), c = setup(W);
  c.op();
  if (c.after) c.after(null);
  const got = W.judge();
  assert.deepEqual([W.bad, W.q.reissued, got.given],
    [[], c.reissued === undefined ? W.q.reissued : c.reissued, c.given === undefined ? got.given : c.given], "the uncut run");
  return (W2) => Object.assign(setup(W2), { uncut: got });
}

// reissued counts the jobs a lost end had claimed; a job nobody claimed is not one.
const RECOVERIES = {
  // A claims jobs 1 and 3, B claims 2, job 4 is unclaimed: A's two come again.
  terminate: [(W) => {
    const A = W.seat(2), B = W.seat(2);
    fillW(W, 4); A.e.drain(1); B.e.drain(1); A.e.drain(1);
    return { op: () => A.kill(), again: true, reissued: 2, given: 0 };
  }],
  // A claims job 1; B claims 2, 3, 4 and main settles two of them: their slots wait for a mark.
  marks: [(W) => {
    const A = W.seat(1), B = W.seat(3);
    fillW(W, 4); A.e.drain(1); B.e.drain(3); W.settle(B.held[0].t); W.settle(B.held[1].t);
    return { op: () => A.kill(), again: true, reissued: 1, given: 0 };
  }],
  // A claims three jobs and dies: with one re-issue allowed all three come again, with none all are given up.
  limit1: [(W) => {
    const A = W.seat(3); W.seat(1);
    fillW(W, 4); A.e.drain(3);
    return { op: () => A.kill(), again: true, reissued: 3, given: 0 };
  }, { maxReissues: 1 }],
  limit0: [(W) => {
    const A = W.seat(3); W.seat(1);
    fillW(W, 4); A.e.drain(3);
    return { op: () => A.kill(), again: true, reissued: 0, given: 3 };
  }, { maxReissues: 0 }],
  // A recovery that found no memory is owed: the push() does it. A held two claimed jobs.
  owedPush: [(W) => {
    const A = W.seat(2); W.seat(1);
    fillW(W, 3); A.e.drain(2); noMemory(() => A.kill());
    return { op: () => { W.push(); }, again: false, reissued: 2, given: 0 };
  }],
  // send(): the gen for a late hello is cut; heard again, the end also gets the next memory.
  hello: [(W) => {
    const B = W.seat(1), S = W.seat(1, { mute: true });
    W.push(); S.gone = true;
    return { op: () => S.deliver("lw:mq:hello", { id: 0, k: 1 }), again: true, after: () => {
      S.heard.length = 0; B.kill(); W.push();
      if (!S.heard.includes("lw:mq:gen")) W.wrong("THE END GETS NO LATER MEMORY");
      S.kill(); S.gone = false; W.seat(1);
    } };
  }],
};
C.cutRecovery = (M) => {
  for (const name in RECOVERIES) {
    const [setup, options] = RECOVERIES[name];
    everyCut(M, name, "main", withUncut(M, setup, options), { options });
  }
};

// The commit of a recovery is plain writes: no call, no loop (M1).
C.commitPlain = (M) => {
  const a = M.text.indexOf("// The commit."), b = M.text.indexOf("// The commit is over", a);
  assert.ok(a > 0 && b > a, "commit: found between its two comments");
  const code = M.text.slice(a, b).replace(/\/\/.*$/gm, "");
  assert.equal((code.match(/\b(for|while)\b|[\w$\]]\(/g) || []).join(" "), "", "commit: no loop and no call");
};

// A2: a drain() (and done(), and a gen) cut at any point of the worker's end, then made again. No end is lost.
const cellWords = (S) => new Int32Array(S.sab);
const settledBy = (W, B) => {
  W.work();
  if ([...W.jobs.values()].some((j) => !j.done)) W.wrong("JOBS WAIT OR ARE LOST");
  // Every place of B is free again.
  for (let i = 0; i < B.inflight; i++) W.push();
  if (B.e.drain(9) !== B.inflight) W.wrong("a place of the end is gone");
  W.end(B); W.pump();
  W.judge();
};
const drainVerdict = (W, c, threw) => { if (threw) c.op(); if (c.after) c.after(); settledBy(W, c.B); };
// B holds job 1 and A dies with B's OWNER word of it at 0: B gets the same ticket a second time.
// Four places: the taken-back job 3 is claimed first, the second copy of job 1 after it.
const sameTicket = (W) => {
  const B = W.seat(4), A = W.seat(1);
  fillW(W, 3); B.e.drain(2);
  cellWords(B)[geometry(4, 2).T / 4 + (B.held[0].t & 3) * 4] = 0;
  A.kill(); W.pump();
  return B;
};
const DRAINS = {
  drain: (W) => { const B = W.seat(3); fillW(W, 3); B.e.drain(1); return { B, op: () => B.e.drain(2) }; },
  thrownJob: (W) => {
    const B = W.seat(2);
    fillW(W, 2); B.throwNext = 1;
    assert.throws(() => B.e.drain(1), /handler/);
    return { B, op: () => B.e.drain(1) };
  },
  sameTicket: (W) => { const B = sameTicket(W); return { B, op: () => B.e.drain(4) }; },
  done: (W) => {
    const B = W.seat(2);
    fillW(W, 3); B.e.drain(2);
    const t = B.held.shift().t;
    W.settle(t);
    return { B, op: () => B.e.done(t) };
  },
};
const GENS = {
  gen: (W) => {
    const A = W.seat(1), B = W.seat(2);
    fillW(W, 3); B.e.drain(1); A.kill();
    const [type, data] = B.inq.shift();
    return { B, op: () => B.tell(type, data) };
  },
};
C.cutDrain = (M) => {
  for (const name in DRAINS) everyCut(M, name, "worker", DRAINS[name], { verdict: drainVerdict });
};

// U4d A6: a gen cut at every point is delivered ONCE; the drain() calls that follow take it again. The first gen
// of an end, and a later one (a recovery).
const onceVerdict = (W, c) => { settledBy(W, c.B); };
C.cutGen = (M) => {
  everyCut(M, "gen", "worker", GENS.gen, { verdict: onceVerdict });
  everyCut(M, "first gen", "worker", (W) => {
    W.seat(1);
    const B = W.seat(2, { hold: true });
    // join to the end, its hello to main: the gen is on the wire and not delivered.
    B.tell(...B.inq.shift());
    B.deliver(...B.outq.shift());
    const [type, data] = B.inq.pop();
    assert.equal(type, "lw:mq:gen", "setup: the first gen");
    return { B, op: () => B.tell(type, data) };
  }, { verdict: onceVerdict });
};

// done() of a ticket comes while a claim of the same ticket is not complete: the claim is completed first, so the
// job does not start again after done().
C.cutDoneWhileClaimed = (M) => {
  let claimed = 0;
  everyCut(M, "done() while claimed", "worker", (W) => {
    const B = sameTicket(W);
    return { B, t: B.held[0].t, op: () => B.e.drain(4) };
  }, { verdict: (W, c, threw) => {
    // The ticket of the last claimed cell; taken-back jobs come first in the ring, so it need not be t.
    const { B, t } = c, h = cellWords(B), deq = Atomics.load(h, DEQ);
    const pending = threw && deq > 0 && h[CELLS + 2 * ((deq - 1) & 3) + 1] === t;
    W.settle(t);
    B.held = B.held.filter((h) => h.t !== t);
    B.e.done(t);
    const calls = B.calls.length;
    if (threw) c.op();
    if (pending) { claimed++; if (B.calls.slice(calls).includes(t)) W.wrong("the job starts again after done()"); }
    settledBy(W, B);
  } });
  assert.ok(claimed > 0, "done() while claimed: some cuts left a claim");
};

// Between the cut and the retry main publishes into the cell the claim released: three jobs go through another end
// (positions 1 to 3), the fourth (position 4) lands in cell 0 and nobody has claimed it.
C.cutPublish = (M) => {
  everyCut(M, "publish", "worker", (W) => {
    const B = W.seat(1), D = W.seat(4);
    fillW(W, 1);
    return { B, op: () => B.e.drain(1), after: () => {
      for (let i = 0; i < 3; i++) { W.push(); D.e.drain(1); W.end(D); }
      W.push();
    } };
  }, { verdict: (W, c, threw) => { c.after(); if (threw) c.op(); settledBy(W, c.B); } });
};

// A3: what holds behind any cut of dispose(), before anything repairs it, and after the calls made again.
function disposed(W, c, threw) {
  const q = W.q, look = (when) => {
    for (const t of W.jobs.keys()) if (q.settle(t)) W.wrong("settle() true " + when);
    if (q.push([1, 2], 0) !== 4) W.wrong("push() not 4 " + when);
    if (q.pending !== null || q.held !== 0) W.wrong("pending / held " + when);
  };
  // A cut in front of the first write leaves the queue open, its jobs all pending: call it again.
  if (threw && q.pending === [...W.jobs.values()].filter((j) => !j.done).length) c.op();
  look("after a cut dispose()");
  W.pump();
  W.seats[0].deliver("lw:mq:hello", { id: 0, k: 1 }); W.seats[0].deliver("lw:mq:left", { id: 0, k: 1 });
  W.seats[0].deliver("lw:mq:no", { id: 0, k: 1, why: "x" });
  look("after a later hello, left and no");
  if (threw) c.op();
  c.op(); W.pump();
  for (const S of W.seats) {
    // The first seat said `left` above: it may be owed an lw:mq:end or not.
    const gone = S === W.seats[0];
    if (S.__lwMq && S.__lwMq.size) W.wrong("the queue id stays on a handle");
    const ends = S.heard.filter((t) => t === "lw:mq:end").length;
    if (!S.dead && (gone ? ends > 1 : ends !== 1)) W.wrong("lw:mq:end sent " + ends + " times");
    if (!S.dead && !gone && S.e.attached) W.wrong("an end is not told");
  }
  if (W.seats.reduce((n, S) => n + S.listeners, 0) > (W.offCuts || 0)) W.wrong("a listener stays on a handle");
  W.seats.forEach((S) => S.kill());
  look("after terminate()");
}
const mainDispose = (W) => {
  const A = W.seat(2), B = W.seat(1);
  fillW(W, 4); A.e.drain(1); B.e.drain(1); W.settle(A.held[0].t);
  return { op: () => W.q.dispose() };
};
C.cutDispose = (M) => {
  everyCut(M, "main dispose", "main", mainDispose, { verdict: disposed });
  everyCut(M, "main dispose, a dead entry", "main", (W) => {
    const A = W.seat(2), B = W.seat(1);
    fillW(W, 4); A.e.drain(1); noMemory(() => A.kill());
    return { op: () => W.q.dispose() };
  }, { verdict: disposed });
  everyCut(M, "end dispose", "worker", (W) => {
    W.seat(1);
    const B = W.seat(3);
    fillW(W, 4); B.e.drain(2); B.throwNext = 1;
    assert.throws(() => B.e.drain(1), /handler/);
    return { B, op: () => B.e.dispose() };
  }, { verdict: (W, c, threw) => {
    const B = c.B;
    if (threw) c.op();
    c.op();
    const left = B.sent.filter((t) => t === "lw:mq:left").length;
    if (left !== 1) W.wrong("left sent " + left + " times");
    if (B.inner > W.offCuts) W.wrong("listeners stay on the end");
    if (B.e.attached || B.e.watching) W.wrong("the end goes on");
  } });
  everyCut(M, "end told lw:mq:end", "worker", (W) => {
    W.seat(1);
    const B = W.seat(3);
    fillW(W, 2); B.e.drain(2); W.q.dispose();
    const [type, data] = B.inq.pop();
    return { B, op: () => B.tell(type, data) };
  }, { verdict: (W, c, threw) => { if (threw) c.op(); if (c.B.e.attached || c.B.e.watching) W.wrong("the end goes on"); } });
};

// A3 at real stack depths, on a copy that has not run.
function atDepth(j, pad, f) {
  let done = false;
  const up = () => { let r; try { r = up(); } catch (e) { r = 0; } if (r === j && !done) { f(); done = true; } return r + 1; };
  up.apply(null, new Array(pad));
  assert.ok(done, "depth " + j + ": it ran");
}
C.disposeDepths = async (M) => {
  const HUSH = "try { f(); } catch (x) { errs.push(x); } }";
  const cold = await importText(splice(M.text, HUSH, "try { f(); } catch (x) { globalThis.__lwOffThrew++; errs.push(x); } }") + "\n// cold dispose\n");
  const DEPTHS = 601;
  let threw = 0, returned = 0;
  for (let j = 0; j < DEPTHS; j++) {
    const W = world(cold.mpmc, M.end), c = mainDispose(W);
    let out = true;
    globalThis.__lwOffThrew = 0;
    atDepth(j, j & 7, () => { try { c.op(); out = false; } catch (e) { /* out stays */ } });
    if (out) threw++; else returned++;
    // An off() that found no stack at its call is not called again (accepted): as many listeners may stay as
    // off() calls threw, counted in hush()'s own catch. What this cannot see: which listener that was.
    W.offCuts = globalThis.__lwOffThrew;
    disposed(W, c, out);
    assert.deepEqual(W.bad, [], "dispose, depth " + j);
  }
  assert.ok(threw > 0 && returned > 0, "dispose depths: some threw and some did not: " + threw + "/" + returned);
};

// X3, U4d: a post() that threw in dispose() is made again, once, and the handle is free all the same. A real end
// judges what arrives: the one that was never told leaves, a newer one on the same handle stays. What this cannot
// see: which of the posts to a respawned worker were made (that end ignores them).
C.disposeResend = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode });
    const [a, b, c] = [0, 1, 2].map(() => port(M.end));
    for (const p of [a, b, c]) { q.join(p); p.pump(); p.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); }; }
    assert.throws(() => q.dispose(), /end post/, mode + ": the first error");
    for (const p of [a, b, c]) { p.pump(); p.onPost = null; }
    assert.deepEqual([a, b, c].map((p) => ends(p)), [0, 0, 0]);
    assert.deepEqual([a, b, c].map((p) => regSize(p)), [0, 0, 0], mode + ": the handle is free after the first dispose()");
    a.kill(); a.spawn(); c.kill(); c.spawn();
    const q2 = M.lib.mpmc(L2, { mode });
    q2.join(a); a.pump();
    assert.equal(a.e.attached, true, mode + ": the new queue has its end");
    q.dispose(); for (const p of [a, b, c]) p.pump();
    assert.deepEqual([b.e.attached, ends(b)], [false, 1], mode + ": the missing post arrives");
    assert.equal(serves(q2, a, [], 71), "", mode + ": a newer end stays attached");
    const before = [a, b, c].map((p) => ends(p));
    q.dispose(); for (const p of [a, b, c]) p.pump();
    assert.deepEqual([a, b, c].map((p) => ends(p)), before, mode + ": a third dispose() posts nothing");
    const q3 = M.lib.mpmc(L2, { mode });
    q3.join(c); c.pump();
    assert.equal(serves(q3, c, [], 72), "", mode + ": a new end that heard the old goodbye takes the next queue");
    q2.dispose(); q3.dispose();
  }
};

// The same dispose() from an off() inside a failing join(), in both modes: the catch's own post comes back or
// throws too. Exactly one lw:mq:end arrives in all. What this cannot see: a post that throws after it delivered.
C.disposeInFailedJoin = (M) => {
  for (const mode of ["shared", "transfer"]) for (const throws of [1, 2]) {
    const what = mode + ", " + throws + " end posts throw";
    const q = M.lib.mpmc(L2, { mode });
    const p = port(M.end);
    let ran = 0, threw = 0;
    offRuns(p, () => { if (ran++ === 0) { try { q.dispose(); } catch (x) { assert.equal(x.message, "end post"); } } });
    p.onPost = (t) => {
      if (t === "lw:mq:join") { p.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("late join"); }
      if (t === "lw:mq:end" && threw < throws) { threw++; throw new Error("end post"); }
    };
    assert.throws(() => q.join(p), /late join/);
    assert.ok(ran > 0 && threw >= 1, what + ": dispose() ran in the catch and an end post threw");
    p.onPost = null;
    q.dispose(); q.dispose(); p.pump();
    assert.equal(ends(p), 1, what + ": exactly one lw:mq:end arrives");
    q.dispose(); p.pump();
    assert.equal(ends(p), 1, what + ": a third dispose() posts nothing");
  }
};

// A5: dispose() inside the end post of a failed join(), which then throws: the next dispose() delivers it.
C.disposeInEndPost = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), p = port(M.end);
    let inner = 0;
    p.onPost = (t) => {
      if (t === "lw:mq:join") { p.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("late join"); }
      if (t === "lw:mq:end") { p.onPost = null; inner++; q.dispose(); throw new Error("end post"); }
    };
    assert.throws(() => q.join(p), /late join/);
    assert.equal(inner, 1, mode + ": dispose() ran inside the end post");
    assert.equal(ends(p), 0, mode + ": nothing has arrived yet");
    q.dispose(); p.pump();
    assert.equal(ends(p), 1, mode + ": the next dispose() delivers it");
    q.dispose(); p.pump();
    assert.equal(ends(p), 1, mode + ": and no other");
  }
};

// A dispose() cut in its seal leaves the handle registered: its terminate() takes the entry, and nothing is posted
// to that handle any more. A regression pin on 642faed7.
C.killAfterCutDispose = (M) => {
  const q = M.lib.mpmc(L2), A = port(M.end), notify = Atomics.notify;
  q.join(A); A.pump();
  Atomics.notify = () => { Atomics.notify = notify; throw new RangeError("cut"); };
  try { assert.throws(() => q.dispose(), /cut/); } finally { Atomics.notify = notify; }
  assert.equal(regSize(A), 1, "setup: cut before the entry left the registry");
  A.kill();
  assert.equal(regSize(A), 0, "terminate() takes the entry of an ended queue");
  A.spawn();
  q.dispose(); A.pump();
  assert.equal(ends(A), 0, "nothing is posted to a handle that was terminated");
};

// A dispose() cut short, then another queue joins the handle whose entry is gone already, with a new worker: the
// next dispose() does not end that queue's end. What this cannot see: an old end that was never told. A regression
// pin on 642faed7.
C.disposeOtherQueue = (M) => {
  let joined = 0;
  everyCut(M, "dispose, another queue", "main", mainDispose, { verdict: (W, c, threw) => {
    if (!threw) return;
    const B = W.seats[1];
    if (B.__lwMq.size !== 0 || W.q.pending !== null) return;
    B.inq.length = 0; B.outq.length = 0;
    B.start();
    const q2 = M.lib.mpmc(L2);
    q2.join(B); B.pump();
    joined++;
    if (!B.e.attached || q2.workers !== 1) W.wrong("the new queue has no end");
    c.op(); B.pump();
    if (!B.e.attached || q2.workers !== 1) W.wrong("another queue's end is told to end");
    q2.dispose();
  } });
  assert.ok(joined > 0, "dispose, another queue: some cuts left the handle free");
};

// A4: join() and the messages that end an end, cut at every point. The other end stays counted.
C.cutJoin = (M) => {
  const joins = (setup) => (W) => {
    const { S, B } = setup(W);
    return { S, B, op: () => W.q.join(S) };
  };
  const rejoined = (W, c, threw) => {
    const S = c.S;
    if (threw) {
      W.push(); W.work();
      // Counted after ordinary traffic: a gen that a cut left unsent goes out with the next push().
      if (W.q.workers !== 1) W.wrong("the other end is not counted: " + W.q.workers);
      if ([...W.jobs.values()].some((j) => !j.done)) W.wrong("jobs wait behind a failed join()");
      // What the failed attempt sent was for an end that had not started. A cut in front of the join post
      // leaves the one failure of that transport for now.
      S.inq.length = 0;
      try { W.q.join(S); } catch (x) { if (x.message !== "join post") throw x; S.inq.length = 0; W.q.join(S); }
    }
    S.start(); W.seats.push(S);
    if (S.listeners !== 3) W.wrong("main listens " + S.listeners + " times");
    W.judge();
  };
  const spare = (W) => { const S = W.seat(1, { mute: true }); S.kill(); W.seats.pop(); S.dead = false; S.inq.length = 0; return S; };
  everyCut(M, "join", "main", joins((W) => { const B = W.seat(1); fillW(W, 2); return { B, S: spare(W) }; }), { verdict: rejoined });
  everyCut(M, "join, a recovery owed", "main", joins((W) => {
    const A = W.seat(2), B = W.seat(1);
    fillW(W, 4); A.e.drain(2);
    const S = spare(W);
    noMemory(() => A.kill());
    return { B, S };
  }), { verdict: rejoined });
  everyCut(M, "join that fails", "main", (W) => {
    const B = W.seat(1);
    fillW(W, 3);
    const o = { failJoin: false, mute: true }, S = W.seat(1, o);
    S.kill(); W.seats.pop(); S.dead = false; S.inq.length = 0;
    o.failJoin = true;
    return { S, B, op: () => W.q.join(S) };
  }, { verdict: rejoined });
  everyCut(M, "left", "main", (W) => {
    const A = W.seat(2), B = W.seat(2);
    fillW(W, 4); A.e.drain(2); A.gone = true; A.e.dispose(); A.outq.length = 0;
    // A left that was cut is not heard again: the handle's terminate() is what is left.
    return { op: () => A.deliver("lw:mq:left", { id: 0, k: 1 }), after: (threw) => { if (threw) { A.gone = false; A.kill(); } else W.push(); } };
  });
};

// finish(): from the store of the mark on main can use the slot again. A job that ends inside onJob (undefined) or
// by done(), cut at every point; main settles and pushes again before the call is made again.
C.cutFinish = (M) => {
  const reuse = (W, c, threw) => {
    W.end(c.B); W.push();
    if (threw) c.op();
    settledBy(W, c.B);
  };
  everyCut(M, "finish in onJob", "worker", (W) => {
    const B = W.seat(2);
    B.finishes = true;
    fillW(W, 4);
    return { B, op: () => B.e.drain(1) };
  }, { verdict: (W, c, threw) => { c.B.finishes = false; reuse(W, c, threw); } });
  everyCut(M, "finish by done()", "worker", (W) => {
    const B = W.seat(2);
    fillW(W, 4); B.e.drain(2);
    const t = B.held.shift().t;
    W.settle(t);
    return { B, op: () => B.e.done(t) };
  }, { verdict: reuse });
};

// A burial that was cut short stays owed: one push(), and no second terminate(), lets the dead entry go.
C.burialOwed = (M) => {
  let owed = 0;
  everyCut(M, "burial", "main", (W) => {
    const A = W.seat(2);
    W.seat(2);
    fillW(W, 2); A.e.drain(1);
    return { A, op: () => A.kill() };
  }, { verdict: (W, c, threw) => {
    if (threw) return;                         // the entry may still be in: the handle's next terminate() is due
    owed++;
    W.push();
    if (c.A.listeners > W.offCuts || c.A.__lwMq.size !== 0) W.wrong("a dead entry stays behind a push()");
  } });
  assert.ok(owed > 0, "burial: some cuts were kept by terminate()");
};

// A failed join() leaves its entry in dead, listeners on: no memory for the recovery, and its catch is cut at the
// registry. The next push() buries it, and an off() there disposes of the queue. The burial stops: the end post
// that threw stays owed to the next dispose().
C.disposeInBury = (M) => {
  const { q } = group(M, L4, 1);
  const f = fake(M), sw = scriptWorker(f.side, L4);
  let armed = false, ran = 0, threw = 0, fail = true;
  offRuns(f.h, () => { if (armed && ran++ === 0) { try { q.dispose(); } catch (x) { assert.equal(x.message, "end post"); } } });
  f.side.latePost = (type) => {
    if (type !== "lw:mq:join") return;
    const reg = f.h.__lwMq;
    reg.get = () => { delete reg.get; throw new RangeError("limit"); };
    throw new Error("late join");
  };
  f.side.failPost = (type) => { if (type === "lw:mq:end" && fail && threw < 1) { threw++; throw new Error("end post"); } };
  noMemory(() => assert.throws(() => q.join(f.h), /late join/));
  assert.equal(listening(f.h), 3, "dispose in bury: the entry waits with its listeners");
  armed = true;
  assert.equal(q.push([1], 0), 4);
  assert.ok(ran > 0 && threw >= 1, "dispose in bury: an off() ran dispose() and its end post threw");
  // U4d: after dispose() the entry is that function's: the burial does not post the owed end.
  assert.equal(sw.ends.length, 0, "dispose in bury: the owed end is posted again by dispose(), not by the burial");
  fail = false;
  q.dispose();
  assert.equal(sw.ends.length, 1, "dispose in bury: the end post that threw is posted again");
};

// First in, first out: what nobody claimed comes back in ring order, which is not ticket order here. Slot 1 is
// freed before slot 0, so tickets 5 and then 4 are published behind tickets 2 and 3.
C.fifo = (M) => {
  const { q, m } = group(M, L4, 2);
  const t = [0, 1, 2, 3].map((v) => push(q, v));
  assert.deepEqual([take(m[1].sw), take(m[1].sw)], [0, 1]);
  for (const x of [t[1], t[0]]) { m[1].sw.mark(x); assert.equal(q.settle(x), true); }
  assert.deepEqual([push(q, 4), push(q, 5)], [5, 4], "fifo: the tickets are out of order");
  m[0].h.terminate();
  assert.deepEqual(takeAll(m[1].sw), [2, 3, 5, 4], "fifo: ring order");
};

// --- U4d: lw:mq:end names the join it is for ---------------------------------

// A handle with a worker that can be spawned again on it: the registry, and the numbers it gives, stay with the
// object. Wires are queued, pump() delivers. drop(type) true: the message is lost on the way. What the worker's end
// heard is `heard` (only posts that came back), what it said of a refusal is `nos`, what onJob ran is `ran`.
function port(make, options = {}) {
  const main = new Map();
  let own = null;
  const P = { inq: [], outq: [], dead: false, heard: [], nos: [], errs: [], onPost: null, drop: null, ran: [], e: null, sab: null };
  P.on = (t, f) => { let s = main.get(t); if (!s) main.set(t, s = new Set()); s.add(f); return () => { s.delete(f); }; };
  P.post = (t, d) => {
    if (P.onPost) P.onPost(t, d);
    if (P.dead || (P.drop && P.drop(t))) return;
    P.inq.push([t, d]); P.heard.push([t, d]);
    if (d.sab) P.sab = d.sab;
  };
  P.deliver = (t, d) => { const s = main.get(t); if (s) [...s].forEach((f) => f(d)); };
  P.spawn = () => {
    const mine = own = new Map();
    P.dead = false; P.inq.length = 0; P.outq.length = 0;
    const ran = P.ran = [];
    P.ctx = { on(t, f) { mine.set(t, f); return () => { mine.delete(t); }; }, post(t, d) { if (own === mine && !P.dead) P.outq.push([t, d]); } };
    P.e = make(P.ctx, L2, Object.assign({ wake: "manual", onJob(v, off) { ran.push(v[off]); return options.hold ? true : undefined; } }, options.end));
  };
  P.tell = (t, d) => { if (own.has(t)) own.get(t)(d); };
  P.pump = () => {
    for (let i = 0; P.inq.length || P.outq.length; i++) {
      assert.ok(i < 200, "port: the wires come to rest");
      if (P.inq.length) { const [t, d] = P.inq.shift(); if (!P.dead) try { P.tell(t, d); } catch (x) { P.errs.push(x); } }
      if (P.outq.length) { const [t, d] = P.outq.shift(); if (t === "lw:mq:no") P.nos.push(d.why); if (!P.dead) P.deliver(t, d); }
    }
  };
  P.kill = () => { P.dead = true; [...(P.__lwMq || new Map()).values()].forEach((f) => f()); };
  P.spawn();
  return P;
}
const ends = (p) => p.heard.filter((m) => m[0] === "lw:mq:end").length;
// P's end is attached and counted, and one job pushed now runs exactly once, on P or one of `others`. "" or why not.
function serves(q, p, others, v) {
  const all = [p, ...others];
  all.forEach((x) => { x.pump(); x.e.drain(); x.pump(); });     // drain() takes up a gen that was cut short
  if (!p.e.attached) return "the end is not attached (refused: " + p.nos.join() + ")";
  if (q.push([v, -v], 0) !== 0) return "push() refused";
  for (let i = 0; i < 4; i++) for (const x of all) { x.pump(); x.e.drain(); x.pump(); }
  if (q.workers !== all.length) return "workers " + q.workers + ", not " + all.length;
  const n = all.reduce((t, x) => t + x.ran.filter((y) => y === v).length, 0);
  return n === 1 ? "" : "the job ran " + n + " times";
}

// Every cut of `setup().op` on the main side (1, 2, 3 and all later points), then judge(), which returns "" or why not.
function lateCuts(M, name, setup, judge) {
  const { mpmc, X } = build(M);
  X.side = "main";
  const start = () => { X.on = false; return setup(mpmc); };
  let W = start();
  X.at = -1; X.n = 0; X.on = true;
  try { W.op(); } catch (x) { /* the uncut run of a join that fails */ }
  X.on = false;
  const points = X.n, bad = [];
  let cases = 0;
  assert.ok(points > 0, name + ": the op passes cut points");
  for (const many of [1, 2, 3, Infinity]) for (let k = 1; k <= points; k++) {
    W = start();
    X.n = 0; X.at = k; X.run = many; X.fired = 0; X.where = ""; X.on = true;
    try { W.op(); } catch (x) { /* the cut, or the post */ }
    X.on = false; X.at = -1;
    if (!X.fired) continue;
    cases++;
    let why = "";
    try { why = judge(W, mpmc); } catch (x) { why = "throws later: " + x.message; }
    if (why) bad.push(why + " @ " + X.where + " (cut " + k + ", run " + many + ")");
  }
  assert.ok(cases >= points, name + ": " + cases + " cut cases of " + points + " points");
  assert.equal(bad.length, 0, name + ": " + bad.length + " red of " + cases + ": " + bad.slice(0, 4).join("; "));
}

// A1 (a): dispose() cut short, terminate(), spawn(), then dispose() again: the NEW worker's end takes the next
// queue. What this cannot see: real stack depths (C.disposeDepths has those, without a respawn).
C.lateEndDispose = (M) => {
  for (const mode of ["shared", "transfer"]) {
    lateCuts(M, mode + ", late end after a cut dispose()", (mpmc) => {
      const q = mpmc(L2, { mode }), B = port(M.end), A = port(M.end);
      q.join(B); B.pump(); q.push([1, -1], 0); q.join(A); A.pump();
      return { q, A, B, op: () => q.dispose() };
    }, ({ q, A }, mpmc) => {
      A.kill(); A.spawn();
      q.dispose(); A.pump();
      if (q.push([9, -9], 0) !== 4) return "the queue is not ended";
      const q2 = mpmc(L2, { mode });
      q2.join(A);
      return serves(q2, A, [], 81);
    });
  }
};

// A1 (b): the same behind a failed join() that was cut in its catch.
C.lateEndJoin = (M) => {
  for (const mode of ["shared", "transfer"]) {
    lateCuts(M, mode + ", late end after a cut failed join()", (mpmc) => {
      const q = mpmc(L2, { mode }), B = port(M.end), A = port(M.end);
      q.join(B); B.pump(); q.push([1, -1], 0);
      A.onPost = (t) => { if (t === "lw:mq:join") { A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); } };
      return { q, A, B, op: () => q.join(A) };
    }, ({ q, A, B }) => {
      A.onPost = null; A.kill(); A.spawn();
      q.push([3, -3], 0); A.pump();
      q.join(A);
      return serves(q, A, [B], 82);
    });
  }
};

// A1 (c): no stack limit needed. The post() of lw:mq:end terminates its own handle, spawns, and throws.
C.lateEndThrowKill = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const die = (A) => (t) => {
      if (t === "lw:mq:join" && A.failJoin) { A.failJoin = false; A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); }
      if (t === "lw:mq:end") { A.onPost = null; A.kill(); A.spawn(); throw new Error("post died"); }
    };
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end);
    q.join(A); A.pump(); A.onPost = die(A);
    assert.throws(() => q.dispose(), /post died/, mode);
    const q2 = M.lib.mpmc(L2, { mode });
    q2.join(A); A.pump();
    q.dispose(); A.pump();
    assert.equal(serves(q2, A, [], 83), "", mode + ": the new worker after dispose()");
    const q3 = M.lib.mpmc(L2, { mode }), B = port(M.end), C2 = port(M.end);
    q3.join(B); B.pump();
    C2.failJoin = true; C2.onPost = die(C2);
    assert.throws(() => q3.join(C2), /join post/, mode);
    assert.equal(C2.onPost, null, mode + ": the end post ran and killed the handle");
    q3.join(C2);
    assert.equal(serves(q3, C2, [B], 84), "", mode + ": the new worker after a failed join()");
    q2.dispose(); q3.dispose();
  }
};

// A2: the post() of the first gen runs dispose() before it delivers: the end hears lw:mq:end first and must not
// take the sealed memory afterwards. A regression pin on 642faed7 (its end is over on any lw:mq:end).
C.genAfterEnd = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end);
    A.onPost = (t) => { if (t === "lw:mq:gen") { A.onPost = null; q.dispose(); } };
    q.join(A); A.pump();
    assert.deepEqual(A.heard.map((m) => m[0]).filter((t) => t !== "lw:mq:join"), ["lw:mq:end", "lw:mq:gen"],
      mode + ": setup: the end arrives before the gen");
    assert.equal(A.e.attached, false, mode + ": not attached after both messages");
    assert.deepEqual(A.nos, ["ended"], mode + ": the gen is refused");
  }
};

// A3: Q1 could not tell its end, so the handle is free; Q2 (same id, at gen 2) joins it. The end still holds Q1's
// ticket 0 and refuses: Q2's ticket 0 is not taken for a second claim. Mode "transfer" refuses any second join.
C.secondQueueRefused = (M) => {
  const q1 = M.lib.mpmc(L2), q2 = M.lib.mpmc(L2), dies = port(M.end), A = port(M.end, { hold: true });
  q2.join(dies); dies.pump(); dies.kill();
  q1.join(A); A.pump(); q1.push([5, -5], 0);
  assert.equal(A.e.drain(), 1, "setup: the end holds Q1's ticket");
  A.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); };
  assert.throws(() => q1.dispose(), /end post/);
  A.onPost = null;
  q2.push([7, -7], 0);
  q2.join(A); A.pump();
  assert.equal(A.heard.filter((m) => m[0] === "lw:mq:gen").pop()[1].g, 2, "setup: Q2 is at generation 2");
  assert.deepEqual(A.nos, ["gen"], "Q2's memory is refused");
  assert.equal(q2.workers, 0);
  const D = port(M.end);
  q2.join(D); D.pump(); D.e.drain(); D.pump(); D.e.drain();
  assert.deepEqual([D.ran, A.ran], [[7], [5]], "Q2's job runs once, on another worker");
};

// X-6: a handle whose failed join() could not tell its end joins again: that end refuses, both modes. No job is
// lost. What this cannot see: what HEAD's shared mode did (it took the memory).
C.rejoinUntold = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), B = port(M.end), A = port(M.end);
    q.join(B); B.pump();
    A.onPost = (t) => {
      if (t === "lw:mq:join") { A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); }
      if (t === "lw:mq:end") throw new Error("end post");
    };
    assert.throws(() => q.join(A), /join post/);
    A.onPost = null; A.pump();
    assert.equal(A.e.attached, true, mode + ": setup: the untold end is attached");
    q.join(A); A.pump();
    assert.deepEqual(A.nos, ["gen"], mode + ": the new memory is refused");
    assert.equal(serves(q, B, [], 85), "", mode + ": the job runs on the other worker, and A is not counted");
    assert.deepEqual(A.ran, [], mode);
    q.dispose();
  }
};

// Object.getOwnPropertyDescriptor, the brand check of onGen(), throws RangeError the next `times` asks: what the
// stack limit does there. st.n counts the asks.
function limitAtBrand(times, body) {
  const real = Object.getOwnPropertyDescriptor, st = { n: 0, left: times };
  Object.getOwnPropertyDescriptor = function (o, k) {
    if (o === SharedArrayBuffer.prototype && k === "byteLength") {
      st.n++;
      if (st.left > 0) { st.left--; throw new RangeError("limit"); }
    }
    return real.apply(Object, arguments);
  };
  const back = () => { Object.getOwnPropertyDescriptor = real; };
  let r;
  try { r = body(st); } catch (x) { back(); throw x; }
  if (r && r.then) return r.finally(back);
  back();
  return r;
}
// A queue and an end whose first gen is queued and not yet delivered.
function genHeld(M, options) {
  const q = M.lib.mpmc(L2), A = port(M.end, options);
  q.join(A);
  const [t, d] = A.inq.shift();
  A.tell(t, d);                                                   // join: the hello
  const [t2, d2] = A.outq.shift();
  A.deliver(t2, d2);
  assert.equal(A.inq.length, 1, "setup: one gen on the way");
  return { q, A };
}

// T8, X-5: a gen that was cut short stays, and one call takes it again once. An end post ends it for good.
C.genKept = (M) => {
  limitAtBrand(Infinity, (st) => {
    const { q, A } = genHeld(M);
    A.pump();
    assert.deepEqual([A.errs.map((x) => x.message), A.nos, A.e.attached], [["limit"], [], false], "cut: thrown, not refused");
    for (let i = 1; i <= 3; i++) {
      const n = st.n;
      assert.throws(() => A.e.drain(), /limit/, "drain() " + i + " is cut again and says so");
      assert.equal(st.n, n + 1, "drain() " + i + " tries once");
    }
    st.left = 0;
    assert.equal(serves(q, A, [], 86), "", "the drain() that follows takes it");
    assert.deepEqual(A.nos, []);
  });
  // leave() forgets it: after lw:mq:end nothing is taken again and nothing is said.
  limitAtBrand(1, (st) => {
    const { q, A } = genHeld(M);
    A.pump();
    q.dispose(); A.pump();
    const n = st.n;
    assert.equal(A.e.drain(), 0);
    A.pump();
    assert.deepEqual([st.n, A.nos, A.e.attached, A.ran], [n, [], false, []], "after lw:mq:end the kept gen is gone");
  });
  // The end's own dispose() forgets it too: a later drain() says nothing.
  limitAtBrand(1, (st) => {
    const { q, A } = genHeld(M);
    A.pump();
    A.e.dispose(); A.pump();
    const n = st.n;
    assert.equal(A.e.drain(), 0);
    A.pump();
    assert.deepEqual([st.n, A.nos], [n, []], "after dispose() of the end the kept gen is gone");
    q.dispose();
  });
};

// A refusal whose post() threw is not lost: the next drain() says it (main would go on counting the end).
C.noKept = (M) => {
  const q = M.lib.mpmc(L2), A = port(M.end);
  A.onPost = (t) => {
    if (t === "lw:mq:join") { A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); }
    if (t === "lw:mq:end") throw new Error("end post");
  };
  assert.throws(() => q.join(A), /join post/);
  A.onPost = null; A.pump();
  const post = A.ctx.post;
  let thrown = 0;
  A.ctx.post = (t, d) => { if (t === "lw:mq:no" && thrown === 0) { thrown++; throw new Error("no post"); } post(t, d); };
  q.join(A); A.pump();
  assert.deepEqual([thrown, A.errs.map((x) => x.message), A.nos], [1, ["no post"], []], "setup: the refusal did not go out");
  A.e.drain(); A.pump();
  // X-2: a refusal keeps its word, also when the end is over by the time it goes out.
  assert.deepEqual(A.nos, ["gen"], "the next drain() sends it, with the same word");
  A.e.drain(); A.pump();
  assert.equal(A.nos.length, 1, "once");
  q.dispose();
};

// An attached end that keeps a later queue's gen (cut) and then hears its own lw:mq:end: it is over, and the
// later queue still hears the refusal.
C.genKeptThenEnd = (M) => {
  const q1 = M.lib.mpmc(L2), q2 = M.lib.mpmc(L2), A = port(M.end);
  q1.join(A); A.pump();
  A.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); };
  assert.throws(() => q1.dispose(), /end post/);
  A.onPost = null;
  limitAtBrand(1, () => { q2.join(A); A.pump(); });
  assert.deepEqual([A.errs.length, A.e.attached, A.nos], [1, true, []], "setup: Q2's gen is cut and kept, Q1's end is on");
  q1.dispose(); A.pump();
  assert.deepEqual([A.e.attached, A.nos, q2.workers], [false, ["ended"], 0], "over, and Q2 hears it");
  q2.dispose();
};

// X-1: an unattached end hears an older lw:mq:end while a newer gen waits: the gen stays.
C.genKeptPastOldEnd = (M) => {
  const q1 = M.lib.mpmc(L2), A = port(M.end);
  A.drop = (t) => t === "lw:mq:gen";
  q1.join(A); A.pump();
  A.drop = null;
  A.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); };
  assert.throws(() => q1.dispose(), /end post/);
  A.onPost = null;
  const q2 = M.lib.mpmc(L2);
  limitAtBrand(1, () => { q2.join(A); A.pump(); });
  assert.deepEqual([A.errs.length, A.nos, A.e.attached], [1, [], false], "setup: Q2's gen is cut and kept");
  q1.dispose(); A.pump();
  assert.equal(ends(A), 1, "setup: Q1's goodbye arrives late");
  assert.equal(serves(q2, A, [], 87), "", "Q2's kept gen is taken");
  assert.deepEqual(A.nos, []);
};

// T8: cut while watching, the end queues its own pass: no call of the caller is needed. Cut every time, it does
// not queue itself for ever. What this cannot see: a cut that hits queue() too.
C.genKeptWatching = async (M) => {
  const off = catching();
  try {
    await limitAtBrand(1, async () => {
      const { q, A } = genHeld(M, { end: { wake: "auto" } });
      q.push([9, -9], 0);
      assert.equal(A.e.watch(), true);
      await nap();
      A.pump();
      await nap(40);
      A.pump();
      assert.deepEqual([A.e.attached, A.ran, A.nos], [true, [9], []], "watching: the job runs without a call");
      A.e.dispose(); q.dispose();
    });
    await limitAtBrand(Infinity, async (st) => {
      const { q, A } = genHeld(M, { end: { wake: "auto" } });
      A.e.watch();
      await nap();
      A.pump();
      await nap(30);
      const n = st.n;
      await nap(30);
      assert.ok(n >= 1 && n <= 4 && st.n === n, "watching: it tries a few times and stops: " + n + " then " + st.n);
      st.left = 0;
      A.e.watch();
      assert.equal(A.e.attached, true, "watch() takes it again, on the caller's stack");
      await nap(30);
      A.e.dispose(); q.dispose();
    });
  } finally { off(); }
};

// A7: every cut inside turn(), turned(), land() and defer() (the pass budget of watch()): watch() again, and all
// jobs run, with waits as they are and with waits that end at once. An end that stands still with jobs left says
// watching false. What this cannot see: a cut elsewhere in the pass.
C.cutTurn = async (M) => {
  const { mpmc, make, X } = build(M);
  const lineOf = (i) => M.text.slice(0, i).split("\n").length;
  const start = M.text.indexOf("\nfunction makeMpmcWorker(");
  const from = M.text.indexOf("function turn() {", start), to = M.text.indexOf("// --- the handshake", from);
  assert.ok(start > 0 && from > start && to > from && to - from < 3000, "setup: turn() .. defer() found");
  const lo = lineOf(from), hi = lineOf(to), JOBS = 300;
  // atOnce: the wait of turn() (index 0 of its own word) is over before notOwn() runs, as in Firefox: turned()
  // then calls defer(), and so land(). Ports are closed here: a cut close() would keep the process up.
  const run = async (at, many, atOnce, port1 = true) => {
    const waitAsync = Atomics.waitAsync, Channel = globalThis.MessageChannel, ports = [];
    globalThis.MessageChannel = port1 ? class extends Channel { constructor() { super(); ports.push(this); } } : undefined;
    if (atOnce) Atomics.waitAsync = function (a, i, v) { return i === 0 ? { async: true, value: Promise.resolve("ok") } : waitAsync(a, i, v); };
    X.on = false;
    const q = mpmc(L2, { mode: "shared" });
    let ran = 0;
    const A = port(make, { end: { wake: "auto", inflight: 1, onJob(v, off, len, t) {
      ran++; q.settle(t);
      if (ran < JOBS) q.push([ran, -ran], 0);
    } } });
    q.join(A); A.pump(); q.push([0, 0], 0);
    X.side = "worker"; X.only = (w) => { const l = parseInt(w, 10); return l >= lo && l < hi; };
    X.n = 0; X.at = at; X.run = many; X.fired = 0; X.where = ""; X.on = true;
    try { A.e.watch(); } catch (x) { /* a cut turn() throws on this stack */ }
    for (let prev = -1; prev !== ran && ran < JOBS;) { prev = ran; await nap(15); }
    // Standing still with jobs left, it says so: watching true there means nobody is told.
    const stale = ran < JOBS && A.e.watching;
    const points = X.n, where = X.where, fired = X.fired;
    X.on = false; X.at = -1; X.only = null;
    A.e.watch();
    for (let i = 0; i < 100 && ran < JOBS; i++) await nap(2);
    A.e.dispose(); q.dispose();
    Atomics.waitAsync = waitAsync; globalThis.MessageChannel = Channel;
    ports.forEach((c) => { c.port1.close(); c.port2.close(); });
    return { ran, points, where, fired, stale };
  };
  const off = catching();
  try {
    const bad = [];
    for (const [atOnce, port1, how] of [[false, true, "waits as they are"], [true, true, "waits that end at once"], [true, false, "no MessageChannel"]]) {
      const clean = await run(-1, 1, atOnce, port1);
      assert.ok(clean.ran === JOBS && clean.points > 0, how + ", uncut: all jobs, through turn(): " + clean.ran + "/" + clean.points);
      let cases = 0;
      for (const many of [1, Infinity]) for (let k = 1; k <= clean.points && bad.length < 3; k++) {
        const r = await run(k, many, atOnce, port1);
        if (!r.fired) continue;
        cases++;
        if (r.ran < JOBS) bad.push("ran " + r.ran + " @ " + r.where + " (run " + many + ", " + how + ")");
        else if (r.stale) bad.push("says watching while it stands still @ " + r.where + " (run " + many + ", " + how + ")");
      }
      assert.equal(bad.length, 0, "turn: red (stops at 3) after " + cases + " cases: " + bad.join("; "));
      assert.ok(cases >= clean.points, "turn: " + cases + " cut cases of " + clean.points + " points");
    }
  } finally { X.only = null; X.side = null; off(); }
};

// Finding on a2: a cut at the CALL of pass() in soon(), turned() or woke(), or of Atomics.sub() in woke(), must not leave `watching` true with no
// pass to come. Then either a pushed job runs with no call, or watching is false and watch() runs it.
C.cutPassCall = async (M) => {
  const { mpmc, make, X } = build(M);
  const start = M.text.indexOf("\nfunction makeMpmcWorker(");
  const lineOf = (i) => M.text.slice(0, i).split("\n").length;
  const inside = (fn, call) => {
    const a = M.text.indexOf("function " + fn + "(", start), eol = M.text.indexOf("\n", a);
    assert.ok(start > 0 && a > start, "setup: " + fn + "() found");
    const b = M.text.slice(a, eol).trimEnd().endsWith("}") ? eol : M.text.indexOf("\n  }\n", a);
    const lo = lineOf(a), hi = lineOf(b);
    return (w) => w.endsWith(" " + call + "()") && parseInt(w, 10) >= lo && parseInt(w, 10) <= hi;
  };
  const off = catching(), bad = [];
  try {
    for (const [fn, mode, feed, call = "pass"] of [["soon", "shared", 0], ["soon", "transfer", 0], ["turned", "shared", 300], ["woke", "shared", 0], ["woke", "shared", 0, ".sub"]]) {
      const what = fn + "(), mode " + mode + (call === "pass" ? "" : ", cut at sub()");
      X.on = false;
      const q = mpmc(L2, { mode });
      let ran = 0, next = 0, cap = feed;
      const A = port(make, { end: { wake: "auto", inflight: 1, onJob(v, o, len, t) {
        ran++; q.settle(t);
        if (++next < cap) q.push([next, -next], 0);
      } } });
      const wait = async () => { for (let i = 0; i < 8; i++) { A.pump(); await nap(3); } };
      q.join(A); A.pump();
      if (fn === "woke") { A.e.watch(); await wait(); } else q.push([0, 0], 0);
      X.side = "worker"; X.only = inside(fn, call); X.n = 0; X.at = 1; X.run = 1; X.fired = 0; X.on = true;
      if (fn === "woke") q.push([0, 0], 0); else A.e.watch();
      await wait();
      X.on = false; X.at = -1; X.only = null;
      assert.equal(X.fired, 1, what + ": the call was cut");
      const more = async () => { cap = 0; const r = ran; assert.equal(q.push([7, -7], 0), 0, what + ": push"); await wait(); return ran > r; };
      if (!(await more())) {
        if (A.e.watching !== false) bad.push(what + ": says watching and nothing runs");
        A.e.watch(); await wait();
        if (!(await more())) bad.push(what + ": no job after watch()");
      }
      A.e.dispose(); q.dispose();
    }
  } finally { X.only = null; X.side = null; off(); }
  assert.deepEqual(bad, [], "cut at a call of woke() and its like: " + bad.join("; "));
};

// Set of dead and ends / of fallen and joined: an entry that is on both is told once per dispose(). Found by every
// cut of a failed join(), then one dispose() with an end post that throws: one try, not two.
C.toldOncePerDispose = (M) => {
  for (const mode of ["shared", "transfer"]) {
    let told = 0;
    lateCuts(M, mode + ", tries of one dispose()", (mpmc) => {
      const q = mpmc(L2, { mode }), B = port(M.end), A = port(M.end);
      q.join(B); B.pump();
      A.onPost = (t) => { if (t === "lw:mq:join") { A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); } };
      return { q, A, op: () => q.join(A) };
    }, ({ q, A }) => {
      let tries = 0;
      A.onPost = (t) => { if (t === "lw:mq:end") { tries++; throw new Error("end post"); } };
      try { q.dispose(); } catch (x) { if (x.message !== "end post") throw x; }
      told += tries;
      return tries <= 1 ? "" : "one dispose() tried the end " + tries + " times";
    });
    assert.ok(told > 0, mode + ": some cuts left an end to tell");
  }
};

// X-3: dispose() cut at every point while every end post throws: the next dispose() still tells each end, once.
// A regression pin on 642faed7.
C.owedCut = (M) => {
  for (const mode of ["shared", "transfer"]) {
    lateCuts(M, mode + ", owed end posts", (mpmc) => {
      const q = mpmc(L2, { mode }), A = port(M.end), B = port(M.end);
      q.join(A); A.pump(); q.join(B); B.pump();
      for (const p of [A, B]) p.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); };
      return { q, A, B, op: () => q.dispose() };
    }, ({ q, A, B }) => {
      A.onPost = B.onPost = null;
      q.dispose(); A.pump(); B.pump(); q.dispose(); A.pump(); B.pump();
      const n = [ends(A), ends(B)].join();
      return n === "1,1" && !A.e.attached && !B.e.attached ? "" : "ends heard " + n;
    });
  }
};

// X-4: bury() reached from inside the end post of a failed join() (a push() and a terminate() there) leaves that
// entry to the outer call. It returns, and the queue works after. What this cannot see: a bury() that spins
// without a call (the test would not come back). A regression pin on 642faed7.
C.buryInEndPost = (M) => {
  for (const mode of ["shared", "transfer"]) for (const throws of [false, true]) {
    const what = mode + (throws ? ", the post throws" : "");
    const q = M.lib.mpmc(L2, { mode }), B = port(M.end), dies = port(M.end), A = port(M.end);
    q.join(B); B.pump(); q.join(dies); dies.pump();
    let inner = 0;
    A.onPost = (t) => {
      if (t === "lw:mq:join") { A.deliver("lw:mq:hello", { id: 0, k: 1 }); throw new Error("join post"); }
      if (t === "lw:mq:end") {
        A.onPost = null; inner++;
        q.push([3, -3], 0); dies.kill(); q.push([4, -4], 0);
        if (throws) throw new Error("end post");
      }
    };
    assert.throws(() => q.join(A), /join post/, what);
    assert.equal(inner, 1, what + ": push() and terminate() ran inside the end post");
    assert.equal(ends(A), throws ? 0 : 1, what);
    assert.equal(regSize(A), 0, what);
    const D = port(M.end);
    q.join(D);
    assert.equal(serves(q, D, [B], 88), "", what + ": push() and join() work after");
    assert.deepEqual([...B.ran, ...D.ran].sort((x, y) => x - y), [3, 4, 88], what + ": each job once");
    q.dispose(); B.pump(); D.pump();
    assert.equal(ends(A), throws ? 0 : 1, what + ": dispose() of an open queue's dropped goodbye adds none");
  }
};

// A8: the number on a handle ends at 2^31 - 1: that join works (mark -2147483647), the next is refused "gen" and
// no job is lost.
C.wrap = (M) => {
  const LAST = 0x7fffffff, g = geometry(4, 2);
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end);
    A.__lwMq = new Map(); A.__lwMq.w = LAST - 1;
    q.join(A);
    assert.equal(serves(q, A, [], 89), "", mode + ": the last number works");
    if (mode === "shared") {
      assert.equal(Atomics.load(new Int32Array(A.sab), g.T / 4 + (q.ticket & 3) * (g.stride / 4)), -LAST, "the finished mark");
    }
    q.dispose(); A.pump();
    assert.deepEqual([ends(A), A.e.attached], [1, false], mode + ": the end of the last number is told");
    A.spawn();
    const q2 = M.lib.mpmc(L2, { mode }), D = port(M.end);
    q2.join(A); A.pump();
    assert.deepEqual([A.nos, A.e.attached, q2.workers], [["gen"], false, 0], mode + ": the one after is refused");
    q2.join(D);
    assert.equal(serves(q2, D, [], 90), "", mode + ": no job lost");
  }
};

// --- 12 real threads ------------------------------------------------------------

const SHIM = `
const { parentPort, workerData } = require("node:worker_threads");
const self = { onmessage: null, close: () => parentPort.close(), postMessage: (d, t) => parentPort.postMessage(d, t || []) };
parentPort.on("message", (data) => { if (self.onmessage) self.onmessage({ data }); });
new Function("self", workerData)(self);
`;

C.threads = async (M) => {
  const keep = [globalThis.Blob, globalThis.URL, globalThis.Worker];
  const nodes = [], handles = [], errors = [], stopped = [];
  const layout = { capacity: 32, words: 2 };
  const q = M.lib.mpmc(layout);
  const value = new Map(), got = new Array(2000).fill(0);
  let sent = 0, done = 0, wrong = 0, deaths = 0;
  const spawn = (h) => {
    let src = "";
    globalThis.Blob = class { constructor(parts) { this.s = parts.join(""); } };
    globalThis.URL = { createObjectURL: (b) => { src = b.s; return "blob:mq"; }, revokeObjectURL() {} };
    globalThis.Worker = class {
      constructor() {
        const node = new NodeWorker(SHIM, { eval: true, workerData: src });
        node.on("message", (data) => { if (this.onmessage) this.onmessage({ data }); });
        node.on("error", (e) => errors.push(e));
        this.postMessage = (m, t) => node.postMessage(m, t);
        this.terminate = () => { stopped.push(node.terminate()); };
        nodes.push(node);
      }
    };
    try { h.spawn(); } finally { [globalThis.Blob, globalThis.URL, globalThis.Worker] = keep; }
    q.join(h);
  };
  const feed = () => {
    while (sent < 2000 && q.push([sent, -sent], 0) === 0) { value.set(q.ticket, sent); sent++; }
  };
  // A death every 90 settled jobs, in the task that settles the 90th: 20 of them end by job 1,800.
  const die = () => {
    if (deaths === 20 || done < 90 * (deaths + 1)) return;
    const h = handles[deaths++ % 4];
    h.terminate();
    spawn(h);
  };
  try {
    for (let n = 0; n < 4; n++) {
      const h = M.lib.defineWorker((ctx) => {
        const end = ctx.mpmc({ capacity: 32, words: 2 }, {
          inflight: 2,
          onJob: (v, o, length, ticket) => {
            for (let i = 0, x = 0; i < 20000; i++) x += i;
            ctx.post("res", { ticket, a: v[o], b: v[o + 1], length });
          },
        });
        end.watch();
      });
      h.on("res", (d) => {
        if (d.a !== value.get(d.ticket) || d.b !== -d.a || d.length !== 2) wrong++;
        if (q.settle(d.ticket)) { got[d.a]++; done++; die(); }
        feed();
      });
      handles.push(h);
      spawn(h);
    }
    feed();
    await until(() => {
      feed();
      return done >= 2000 || errors.length > 0;
    }, "threads: 2,000 jobs, 20 deaths", 8000);
    assert.deepEqual(errors, [], "threads: no worker error");
    assert.deepEqual([deaths, done, wrong], [20, 2000, 0], "threads: deaths, jobs, wrong payloads");
    assert.equal(got.filter((n) => n !== 1).length, 0, "threads: 0 missing, 0 twice");
    await until(() => q.held === 0, "threads: held 0");
    assert.equal(q.pending, 0);
  } finally {
    [globalThis.Blob, globalThis.URL, globalThis.Worker] = keep;
    q.dispose();
    for (const n of nodes) await n.terminate();
  }
};

// ===========================================================================

const TESTS = {
  goldenTraces: "0 terminate() / destroy() without mpmc: the calls in the old order (regression pin)",
  oneLine: "0 the text of terminate() has exactly one added line",
  queueOrder: "0 with a queue: after the lanes, before the canvas; a throw leaves the entry",
  a1Window: "A1 a death in the window",
  a2SameTicket: "A2 the same ticket claimed again",
  a3Sealed: "A3 nothing is written into a sealed job table",
  a4Kept: "A4 a kept job frees its slot at once",
  a5Leave: "A5 a leave",
  a6GivenUp: "A6 a job given up",
  a7NoMemory: "A7 the allocation fails",
  a8EveryStep: "A8 a throw at every Atomics call, then a retry",
  a9Cycles: "A9 100 deaths: 101 memories, nothing left behind",
  getterTerminates: "2 a getter in src calls terminate()",
  getterOwed: "2 a getter in src calls terminate() and the recovery fails",
  secondRecovery: "3 a second recovery after a take-back",
  overwrittenView: "2 a handler overwrites its view and dies",
  throwAfterSeal: "2 a throw after the seal, then a retry",
  newRing: "3 the new ring: order, positions, seq",
  limitValues: "4 maxReissues 0, 1, 3, undefined, bad values",
  limitCauses: "4 what counts against the limit",
  limitPerTicket: "4 the allowance is the ticket's",
  takeExhausted: "4 takeExhausted()",
  lossNo: "5 no and left",
  lossFailedJoin: "5 a join() that throws after the end claimed",
  lossMembers: "5 200 ends on one handle",
  owedCodes: "6 owed: the codes of push()",
  owedRetries: "6 owed: who retries",
  owedJoin: "6 owed: join()",
  owedSleeper: "6 owed: a recovery that fails pays the wake that a push() owes",
  owedSettle: "6 owed: settle()",
  owedDispose: "6 owed: dispose()",
  owedHello: "6 owed: hello",
  nestedPost: "7 foreign code in a gen post",
  genPostThrows: "7 a gen post that throws",
  owedPostOnce: "7 a memory that did not go out: push() posts it once more",
  owedPostAlways: "7 a post that always throws stops nobody",
  owedPostCutShort: "7 a round cut short",
  owedPostNested: "7 push() from inside a post of the round",
  owedPostNestedBroken: "7 a push() inside a post tries no member a second time",
  owedPostUnderWay: "7 a round inside a post that is still under way",
  owedPostCodes: "7 the codes of push() while posts are owed",
  firstPostThrows: "7 a first gen post that throws owes nothing (regression pin)",
  stackDepths: "7 terminate() near the stack limit",
  zeroOwnerAfterNo: "7 an owner word 0 beside a refused end",
  noInsidePost: "7 a no inside a second gen post",
  noAfterThrownPost: "7 a no behind a gen whose post threw",
  disposeInRetry: "7 dispose() inside a post of push()'s retry",
  disposeDeadListeners: "7 dispose() takes the dead listeners off",
  failedJoinCause: "7 a failed join() does not count",
  failedJoinOrder: "7 a failed join(): recovery before its teardown",
  killedThenLeft: "7 a terminate() and a later leave in one recovery",
  causesCleared: "7 the causes of a covered recovery are gone",
  noIsALeave: "7 a no does not count",
  registryBound: "7 terminate() is bounded by the registry at its start",
  owedSettleSlot: "7 settle() of a taken-back job while owed",
  failedAttemptAllowance: "7 a failed attempt uses up no allowance",
  nothingToRefused: "7 nothing is posted to a refused end",
  postsLast: "7 the posts are last",
  refusedJoinNoRetry: "7 a refused join() does not retry",
  leftInsideOn: "7 a left that arrives inside on()",
  killWhole: "7 a terminate() that throws leaves the entry whole",
  noInsideOn: "7 a no that arrives inside on()",
  offThrows: "7 an off() that throws in terminate() and in the burial",
  offFailsRecovery: "7 a recovery that fails inside an off()",
  joinChecksAgain: "7 join() checks again behind its retry",
  threeGenerations: "8 held jobs over three generations",
  thrownOverGeneration: "8 a thrown job redelivered after a generation change",
  lateWaker: "8 a late waker",
  stillRunning: "9 a terminated worker that still runs",
  random: "10 a seeded random run",
  retention: "11 retention after 50 deaths",
  cutRecovery: "U4c A1 a recovery and send() cut at every point",
  commitPlain: "U4c A1 the commit has no call and no loop",
  cutDrain: "U4c A2 drain() and done() cut at every point",
  cutGen: "U4d A6 a gen cut at every point is delivered once and not lost",
  cutDoneWhileClaimed: "U4c W3 done() while a claim of the same ticket is not complete",
  disposeInFailedJoin: "U4d A4 dispose() from an off() of a failed join(): one lw:mq:end arrives in all",
  cutPublish: "U4c A2 main publishes into the released cell before the retry",
  cutDispose: "U4c A3 dispose() of both ends cut at every point",
  disposeDepths: "U4c A3 dispose() at real stack depths",
  disposeResend: "U4c A3 a post that threw in dispose() is made again",
  cutJoin: "U4c A4 join() and left cut at every point",
  fifo: "U4c first in, first out in a recovery",
  cutFinish: "U4c finish() cut at every point, the slot used again",
  burialOwed: "U4c a burial cut short is owed to the next push()",
  disposeInBury: "U4c dispose() from inside a burial",
  killAfterCutDispose: "U4d X3 terminate() after a dispose() cut before the registry",
  disposeOtherQueue: "U4c a repeated dispose() leaves another queue's end alone",
  disposeInEndPost: "U4d A5 dispose() inside the end post of a failed join()",
  lateEndDispose: "U4d A1a a late lw:mq:end after a cut dispose() ends no new worker",
  lateEndJoin: "U4d A1b a late lw:mq:end after a cut failed join() ends no new worker",
  lateEndThrowKill: "U4d A1c an end post that terminates its handle and throws",
  genAfterEnd: "U4d A2 a gen behind its own lw:mq:end is refused",
  secondQueueRefused: "U4d A3 an untold end refuses the next queue's memory",
  rejoinUntold: "U4d X-6 an untold end refuses a second join() of its own queue",
  genKept: "U4d T8/X-5 a cut gen is kept, taken once per call, dropped by lw:mq:end",
  genKeptPastOldEnd: "U4d X-1 an older lw:mq:end does not drop a kept gen",
  noKept: "U4d T8 a refusal whose post() threw is sent by the next drain()",
  genKeptThenEnd: "U4d T3 lw:mq:end with a later gen kept: over, and the refusal is sent",
  genKeptWatching: "U4d T8 a cut gen while watching is taken without a call",
  cutTurn: "U4d A7 every cut in turn() / turned() / defer()",
  owedCut: "U4d X-3 a cut dispose() with end posts that throw loses no end",
  buryInEndPost: "U4d X-4 bury() inside the end post of a failed join()",
  wrap: "U4d A8 the number of a handle at 2^31 - 1",
  cutPassCall: "U4d a cut at the call of pass() in soon() / turned() / woke()",
  toldOncePerDispose: "U4d an entry on both lists is told once per dispose()",
  threads: "12 real threads: 20 deaths, 2,000 jobs",
};

// --- U4a: an owed wake, and a burial cut short ----------------------------------

// The wake of a push() fails twice; join() of another handle pays it to a real sleeper.
C.owedWakeJoin = async (M) => {
  const st = countSab();
  let w = null;
  try {
    const q = M.lib.mpmc(L4);
    w = addEnd(M, q, L4);
    const mem = new Int32Array(st.made[0]);
    w.end.watch();
    await until(() => Atomics.load(mem, WAITERS) === 1, "owed wake: asleep");
    pushNoWake(q, 4);
    await nap(10);
    assert.equal(w.calls.length, 0, "owed wake: it sleeps, the wake is missing");
    const epoch = Atomics.load(mem, EPOCH), spy = spyAtomics();
    try { q.join(fake(M).h); } finally { spy.restore(); }
    assert.equal(spy.ops.filter((x) => x.kind === "notify" && x.args[0] === undefined).length, 1, "owed wake: join() notifies all");
    assert.equal(Atomics.load(mem, EPOCH), epoch + 1, "owed wake: EPOCH moved");
    await until(() => w.calls.length === 1, "owed wake: woken by join()");
    assert.deepEqual(w.calls.map((c) => c.value), [4]);
  } finally { if (w) w.end.dispose(); st.restore(); }
};

// terminate() of a handle with a queue end, at every depth; an off() of it terminates a second one.
// B2: an off() whose own call threw, also at its entry, is not called again, and its listener may stay. A JS off()
// can throw at its entry, and nothing tells that from one never called. So a second pass has offs that cannot:
// Set.prototype.delete bound, for every listener but the one whose off() has to terminate. Those must all be gone.
C.burialDepths = (M) => {
  let threw = 0, returned = 0, nestedThrew = 0, nestedReturned = 0;
  // 1,201 depths, then the low ones again with every frame shifted by pad * 8 bytes. First one far from the limit
  // (compiled before the sweep).
  const runs = [[3000, 0]];
  for (let j = 0; j <= 1200; j++) runs.push([j, 0]);
  for (let pad = 1; pad < 8; pad++) for (let j = 0; j <= 150; j++) runs.push([j, pad]);
  const native = (h, type, fn) => Set.prototype.delete.bind(h._h.get(type), fn);
  for (const bound of [false, true]) for (const [j, pad] of runs) {
    const what = "burial, depth " + j + " pad " + pad + (bound ? ", bound offs" : "") + ": ";
    const q = M.lib.mpmc(L4);
    const offs = [];
    let other = null, state = 0, cut = true;           // state of the nested terminate(): 0 not run, 1 threw, 2 returned
    const act = () => {
      if (state !== 0) return;
      state = 1;
      other.h.terminate();
      state = 2;
    };
    const one = fake(M), two = fake(M);
    const idle = [listening(one.h), listening(two.h)];
    const on = one.h.on.bind(one.h);
    one.h.on = (type, fn) => {
      const off = on(type, fn), seen = { n: 0, done: false };
      if (bound && type !== "lw:mq:hello") return native(one.h, type, fn);
      offs.push(seen);
      return () => { seen.n++; off(); seen.done = true; act(); };
    };
    if (bound) {
      const onTwo = two.h.on.bind(two.h);
      two.h.on = (type, fn) => { onTwo(type, fn); return native(two.h, type, fn); };
    }
    other = two;
    scriptWorker(one.side, L4); scriptWorker(two.side, L4);
    q.join(one.h); q.join(two.h);
    let done = false;
    const up = () => { let r; try { r = up(); } catch (e) { r = 0; } if (r === j && !done) { try { one.h.terminate(); cut = false; } catch (e) { /* cut stays */ } done = true; } return r + 1; };
    up.apply(null, new Array(pad));
    assert.ok(done, what + "it ran");
    assert.ok(offs.every((o) => o.n <= 1), what + "no off() twice");
    if (cut) threw++; else returned++;
    if (state === 1) nestedThrew++;
    if (state === 2) nestedReturned++;
    // A terminate() that threw, or never ran, is called again with room on the stack.
    if (cut) one.h.terminate();
    if (state !== 2) two.h.terminate();
    for (const [f, i, name] of [[one, 0, "the handle"], [two, 1, "the handle killed in off()"]]) {
      f.spawn();
      assert.doesNotThrow(() => q.join(f.h), what + name + " can join again");
      assert.ok(offs.every((o) => o.n <= 1), what + "no off() twice");
      // left, no, hello of the new entry; on top, at most the ones whose JS off() did not come through.
      const may = i === 0 ? offs.slice(0, offs.length - (bound ? 1 : 3)).filter((o) => !o.done).length : bound ? 0 : 3;
      const left = listening(f.h) - idle[i] - 3;
      assert.ok(left >= 0 && left <= may, what + name + ": no old listener is left: " + left + " more, at most " + may);
    }
    q.dispose();
  }
  console.log("# burial: terminate() threw " + threw + ", returned " + returned + "; in off(): threw " + nestedThrew + ", returned " + nestedReturned);
  assert.ok(threw > 0 && returned > 0, "burial: the sweep reached the limit: " + threw + "/" + returned);
  assert.ok(nestedReturned > 0, "burial: off() ran and terminated the second handle");
};

// A burial cut short at the registry step (the Map's get() stands in for the stack limit there, which no real
// depth reaches alone): the entry waits in dead, and the join() finishes it.
C.buryCutAtUnreg = (M) => {
  for (const worker of [true, false]) {
    const what = "cut at unreg, " + (worker ? "with a worker: " : "no worker: ");
    const q = M.lib.mpmc(L4), f = fake(M), idle = listening(f.h);
    if (worker) scriptWorker(f.side, L4);
    q.join(f.h);
    const reg = f.h.__lwMq;
    let fired = false;
    reg.get = () => { delete reg.get; fired = true; throw new RangeError("limit"); };
    f.h.terminate();
    assert.equal(fired, true, what + "the throw happened");
    f.spawn();
    assert.doesNotThrow(() => q.join(f.h), what + "the handle can join again");
    assert.equal(listening(f.h), idle + 3, what + "no old listener is left");
  }
};

// The same cut, one burial further in: an off() of the first handle terminates the second, whose burial stops at the
// registry step. The outer burial goes on with it, and has to take it out of the registry too. Looked at before any repair.
C.buryCutInside = (M) => {
  for (const worker of [true, false]) {
    const what = "cut inside, " + (worker ? "with workers: " : "no worker: ");
    const q = M.lib.mpmc(L4), one = fake(M), two = fake(M), idle = [listening(one.h), listening(two.h)];
    if (worker) { scriptWorker(one.side, L4); scriptWorker(two.side, L4); }
    const on = one.h.on.bind(one.h);
    let fired = 0;
    one.h.on = (type, fn) => {
      const off = on(type, fn);
      return () => {
        off();
        if (fired !== 0) return;
        const reg = two.h.__lwMq;
        reg.get = () => { delete reg.get; fired++; throw new RangeError("limit"); };
        two.h.terminate();
      };
    };
    q.join(one.h); q.join(two.h);
    one.h.terminate();
    assert.equal(fired, 1, what + "the throw happened");
    assert.deepEqual([regSize(one.h), regSize(two.h)], [0, 0], what + "both are out of the registry");
    assert.deepEqual([listening(one.h), listening(two.h)], idle, what + "no old listener is left");
    two.spawn();
    assert.doesNotThrow(() => q.join(two.h), what + "the handle can join again");
  }
};

// Two entries wait in dead (two recoveries could not allocate): the burial that follows takes both.
C.buryAll = (M) => {
  const st = countSab();
  try {
    const { q, m } = group(M, L4, 3);
    st.fail = 2;
    m[0].h.terminate();
    m[1].h.terminate();
    assert.deepEqual([regSize(m[0].h), regSize(m[1].h)], [1, 1], "bury all: both wait");
    push(q, 1);
    assert.deepEqual([regSize(m[0].h), regSize(m[1].h)], [0, 0], "bury all: both dead entries leave the registry");
    assert.deepEqual([listening(m[0].h), listening(m[1].h)], [0, 0], "bury all: no listener stays");
  } finally { st.restore(); }
};

// B2: every off() joins another handle, and join() buries what is dead: bury() runs again inside itself.
C.offNested = (M) => {
  const q = M.lib.mpmc(L4), f = fake(M), idle = listening(f.h), calls = [];
  let depth = 0;
  const on = f.h.on.bind(f.h);
  f.h.on = (type, fn) => {
    const off = on(type, fn), seen = { n: 0 };
    calls.push(seen);
    return () => { seen.n++; off(); if (depth < 4) { depth++; q.join(fake(M).h); depth--; } };
  };
  q.join(f.h);
  f.h.terminate();
  assert.deepEqual(calls.map((c) => c.n), [1, 1, 1], "off nested: each off() at most once");
  assert.deepEqual([listening(f.h), regSize(f.h)], [idle, 0], "off nested: all gone");
};

// terminate() of a handle in a queue returns. In a child: a burial that never ends is a synchronous loop.
C.burialEnds = (M) => {
  const code = `const src = require("fs").readFileSync(0, "utf8");
    import("data:text/javascript;base64," + Buffer.from(src).toString("base64")).then((m) => {
      globalThis.Worker = class { postMessage() {} terminate() {} };
      const h = m.defineWorker(() => {});
      h.spawn();
      m.mpmc({ capacity: 4, words: 1 }).join(h);
      const reg = h.__lwMq;
      let n = 0;
      reg.get = (k) => { if (++n > 99) throw new RangeError("no end"); return Map.prototype.get.call(reg, k); };
      h.terminate();
      console.log("ended " + reg.size + " " + n);
    });`;
  const r = spawnText(M.text, ["-e", code], 8000);
  assert.equal(r.stdout, "ended 0 1\n", "burial ends: terminate() returned (" + (r.error ? r.error.code : r.stderr) + ")");
};

Object.assign(TESTS, {
  buryCutAtUnreg: "U4a B1 a burial cut short at the registry step",
  buryCutInside: "U4a B1 a burial cut short inside an off() of another one",
  buryAll: "U4a B2 a burial takes every dead entry",
  offNested: "U4a B2 an off() that ends its handle again",
  burialEnds: "U4a B1 terminate() returns: the burial ends",
  owedWakeJoin: "U4a A2 an owed wake is paid by join() of another handle",
  burialDepths: "U4a A5 a burial cut short at every depth",
});

// --- U4d: what the review found unchecked ------------------------------------

// aim: one cut at the first point `only` accepts, on the worker's side. rest: the cutter is off.
const aim = (X, only) => { X.side = "worker"; X.only = only; X.n = 0; X.at = 1; X.run = 1; X.fired = 0; X.on = true; };
const rest = (X) => { X.on = false; X.at = -1; X.only = null; X.side = null; };
// A drain() cut at every point, then its end dies: the other end gets what was claimed. In a child: a mark that goes
// into the wrong memory leaves drain() in a synchronous loop. What this cannot see: a cut in the gen itself.
const CLAIM = "lw-claim-then-gen";
const claimThenGen = (M) => {
  everyCut(M, "claim, then a gen", "worker", (W) => {
    const A = W.seat(1), B = W.seat(2);
    fillW(W, 3);
    return { A, B, op: () => B.e.drain(1) };
  }, { verdict: (W, c) => { c.A.kill(); settledBy(W, c.B); } });
};
C.rCutClaimThenGen = (M) => {
  const r = spawnText(M.text, [fileURLToPath(import.meta.url), CLAIM], 8000);
  assert.equal(r.stdout, "held\n", "claim, then a gen: the child says held (" + (r.error ? r.error.code : r.stdout || r.stderr) + ")");
};
C.rCutRefusal = (M) => {
  everyCut(M, "a gen that is refused", "worker", (W) => {
    const B = W.seat(2);
    fillW(W, 2); B.e.drain(2);
    return { B, op: () => B.tell("lw:mq:gen", { id: 0, k: 1, w: 99, g: 1, sab: B.sab }) };
  }, { verdict: (W, c) => {
    c.B.e.drain();
    const n = c.B.sent.filter((t) => t === "lw:mq:no").length;
    if (n < 1 || c.B.e.attached) W.wrong("main hears no refusal");
  } });
  const { mpmc, make, X } = build(M);
  X.on = false;
  const W = world(mpmc, make), B = W.seat(2);
  aim(X, linesOf(M, "leave"));
  assert.throws(() => B.tell("lw:mq:gen", { id: 0, k: 1, w: 99, g: 1, sab: B.sab }), /cut/);
  rest(X);
  assert.equal(B.sent.filter((t) => t === "lw:mq:no").length, 1, "leave() cut: the refusal goes out in that call");
  W.q.dispose();
};
// The refusal's post() throws once while watching.
C.rRefusalWatching = async (M) => {
  const off = catching();
  try {
    const { q, A } = genHeld(M, { end: { wake: "auto" } });
    A.pump(); A.e.watch(); await nap();
    const post = A.ctx.post;
    let thrown = 0;
    A.ctx.post = (t, d) => { if (t === "lw:mq:no" && thrown === 0) { thrown++; throw new Error("no post"); } post(t, d); };
    try { A.tell("lw:mq:gen", { id: 0, k: 1, w: 99, g: 1, sab: A.sab }); } catch (x) { assert.equal(x.message, "no post"); }
    await nap(); A.pump();
    assert.deepEqual([thrown, A.nos], [1, ["gen"]], "watching: the refusal goes out without a call");
    q.dispose();
  } finally { off(); }
};
// done() is cut at its call of queue(). What this cannot see: a cut later in the watch.
C.rCutResume = async (M) => {
  const { mpmc, make, X } = build(M), off = catching(), got = [];
  X.on = false;
  const q = mpmc(L2, { mode: "shared" });
  const A = port(make, { end: { wake: "auto", inflight: 1, onJob(v, o, n, t) { got.push(t); return true; } } });
  try {
    q.join(A); A.pump(); A.e.watch(); q.push([1, -1], 0); q.push([2, -2], 0); await nap(20);
    assert.equal(got.length, 1, "setup: one place, one job");
    aim(X, (w) => / queue\(\)$/.test(w));
    q.settle(got[0]);
    assert.throws(() => A.e.done(got[0]), /cut/);
    rest(X);
    assert.equal(X.fired, 1);
    A.e.done(got[0]); await nap(20);
    assert.equal(got.length, 2, "the next done() starts the watch again");
  } finally { rest(X); off(); A.e.dispose(); q.dispose(); }
};
// drain() is cut at its first load().
C.rDrainCutKeepsWatch = async (M) => {
  const { mpmc, make, X } = build(M), off = catching();
  X.on = false;
  const q = mpmc(L2, { mode: "shared" }), A = port(make, { end: { wake: "auto" } });
  try {
    q.join(A); A.pump(); A.e.watch(); await nap(20);
    aim(X, (w) => / \.load\(\)$/.test(w));
    assert.throws(() => A.e.drain(), /cut/);
    rest(X);
    assert.equal(X.fired, 1);
    assert.equal(A.e.watching, true, "a drain() that was cut before it claimed leaves the watch");
    q.push([5, -5], 0); await nap(20);
    assert.deepEqual(A.ran, [5]);
  } finally { rest(X); off(); A.e.dispose(); q.dispose(); }
};
// off() calls dispose() again.
C.rDisposeReentry = (M) => {
  const sent = [];
  let e = null;
  const ctx = { on() { return () => { if (e) e.dispose(); }; }, post(t) { sent.push(t); } };
  e = M.end(ctx, L2, { onJob() {} });
  e.dispose(); e.dispose();
  assert.equal(sent.filter((t) => t === "lw:mq:left").length, 1, "dispose() from an off() of its own: one left");
};
// A global taken away for the one gen. What this cannot see: a realm that never had it.
C.rNoSharedMemoryHere = (M) => {
  for (const name of ["SharedArrayBuffer", "Atomics"]) {
    const { q, A } = genHeld(M), real = Object.getOwnPropertyDescriptor(globalThis, name);
    delete globalThis[name];
    try { A.pump(); } finally { Object.defineProperty(globalThis, name, real); }
    assert.deepEqual([A.errs.map(String), A.nos], [[], ["memory"]], "no " + name + ": refused, not thrown");
    q.dispose();
  }
};
// join() throws after its end claimed a job; every cut of that. What this cannot see: a cut on the worker's side.
C.rFailedJoinTook = (M) => {
  for (const mode of ["shared", "transfer"]) {
    let took = 0;
    lateCuts(M, mode + ", a failed join() whose end took a job", (mpmc) => {
      const q = mpmc(L2, { mode }), A = port(M.end, { hold: true }), B = port(M.end);
      q.join(B); B.pump();
      A.onPost = (t) => {
        if (t !== "lw:mq:join") return;
        A.onPost = null;
        A.deliver("lw:mq:hello", { id: 0, k: 1 }); A.pump();
        if (q.push([1, -1], 0) === 0) for (let i = 0; i < 2; i++) { A.e.drain(); A.pump(); }
        throw new Error("join post");
      };
      return { q, A, B, op: () => q.join(A) };
    }, ({ q, A, B }) => {
      if (A.ran.length === 0) return "";
      took++;
      A.onPost = null;
      q.push([3, -3], 0);
      for (let i = 0; i < 4; i++) { B.pump(); B.e.drain(); B.pump(); }
      return B.ran.includes(1) && B.ran.includes(3) ? "" : "the other end ran " + B.ran.join();
    });
    assert.ok(took > 0, mode + ": some cuts came after the claim");
  }
};
C.rFailedJoinStirs = (M) => {
  const q = M.lib.mpmc(L2, { mode: "transfer" }), A = port(M.end, { hold: true }), B = port(M.end);
  q.join(B); B.pump(); B.e.drain(); B.pump();
  A.onPost = (t) => {
    if (t !== "lw:mq:join") return;
    A.onPost = null;
    A.deliver("lw:mq:hello", { id: 0, k: 1 }); A.pump(); A.e.drain(); A.pump();
    q.push([1, -1], 0); q.push([2, -2], 0);
    A.pump(); A.e.drain(); A.pump(); B.pump(); B.e.drain(); B.pump();
    throw new Error("join post");
  };
  assert.throws(() => q.join(A), /join post/);
  assert.deepEqual([A.ran.length, B.ran.length], [1, 1], "setup: one job each");
  B.pump(); B.e.drain();
  assert.deepEqual([...B.ran].sort(), [1, 2], "the job of the failed end goes to the other one without a further call of main");
};
C.rFailedJoinForgotten = (M) => {
  const q = M.lib.mpmc(L2), q2 = M.lib.mpmc(L2), A = port(M.end);
  A.onPost = (t) => { if (t === "lw:mq:join") throw new Error("join post"); };
  assert.throws(() => q.join(A), /join post/);
  A.onPost = null;
  q2.join(A);
  assert.throws(() => q.join(A), /another live queue/, "the queue has let go of the handle");
};
C.rFailedJoinNoEnd = (M) => {
  const q = M.lib.mpmc(L2), A = port(M.end), B = port(M.end);
  q.join(B); B.pump();
  A.onPost = (t) => { if (t === "lw:mq:join") throw new Error("join post"); };
  assert.throws(() => q.join(A), /join post/);
  q.push([1, -1], 0);
  assert.equal(B.heard.filter((m) => m[0] === "lw:mq:gen").length, 1, "a failed join() without an end costs no recovery");
};
// dispose() cut at the registry, then terminate().
C.rKillAtRegistry = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end);
    q.join(A); A.pump();
    const reg = A.__lwMq;
    reg.get = () => { delete reg.get; throw new RangeError("cut"); };
    assert.throws(() => q.dispose(), /cut/);
    assert.equal(regSize(A), 1, mode + ": setup: cut at the registry");
    A.kill();
    assert.equal(regSize(A), 0, mode + ": terminate() takes the entry of an ended queue");
    A.spawn(); q.dispose(); A.pump();
    assert.equal(ends(A), 0, mode + ": nothing is posted to a handle that was terminated");
  }
};
C.rDisposeInsideOn = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end), on = A.on;
    let live = 0;
    A.on = (t, f) => { const off = on(t, f); live++; q.dispose(); return () => { live--; off(); }; };
    assert.throws(() => q.join(A));
    assert.equal(live, 0, mode + ": dispose() inside on(): no listener stays");
  }
};
C.rOursFirst = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end), B = port(M.end), seen = [];
    offRuns(A, () => { seen.push(regSize(B)); });
    q.join(A); q.join(B); A.pump(); B.pump();
    q.dispose();
    assert.deepEqual([...new Set(seen)], [0], mode + ": every handle is free before the first off() runs");
  }
};
// A hello behind a dispose() that was cut in its seal.
C.rHelloAfterCutDispose = (M) => {
  const q = M.lib.mpmc(L2), A = port(M.end), notify = Atomics.notify, gens = () => A.heard.filter((m) => m[0] === "lw:mq:gen").length;
  q.join(A); A.pump();
  Atomics.notify = () => { Atomics.notify = notify; throw new RangeError("cut"); };
  try { assert.throws(() => q.dispose(), /cut/); } finally { Atomics.notify = notify; }
  A.deliver("lw:mq:hello", { id: 0, k: 2 });
  assert.equal(gens(), 1, "an ended queue sends no memory");
  q.dispose();
};
// watch() from inside the post of lw:mq:stop, one time.
C.rWatchInStop = async (M) => {
  const off = catching(), q = M.lib.mpmc(L2, { mode: "transfer" });
  let fail = true, calls = 0, again = 0;
  const A = port(M.end, { end: { wake: "auto", onJob() { calls++; if (fail) { fail = false; throw new Error("handler"); } } } });
  const post = A.ctx.post;
  A.ctx.post = (t, d) => { post(t, d); if (t === "lw:mq:stop" && again++ === 0) assert.equal(A.e.watch(), true); };
  try {
    q.join(A); A.pump(); A.e.watch(); await nap(); A.pump();
    q.push([1, -1], 0); A.pump(); await nap(20); A.pump(); await nap(20);
    assert.deepEqual([again > 0, calls, A.e.watching], [true, 2, true], "a watch() from inside the stop post goes on");
  } finally { off(); A.e.dispose(); q.dispose(); }
};

// The lines of one function of the worker's end, to aim a cut at it.
const linesOf = (M, fn) => {
  const a = M.text.indexOf("function " + fn + "(", M.text.indexOf("\nfunction makeMpmcWorker("));
  const b = M.text.indexOf("\n  }\n", a), line = (i) => M.text.slice(0, i).split("\n").length;
  assert.ok(a > 0 && b > a, "setup: " + fn + "() found");
  return (w) => parseInt(w, 10) >= line(a) && parseInt(w, 10) <= line(b);
};

// The post() of a refusal runs drain() / watch(), before and behind the send: one `no`, a second one with the same
// word only when that post() threw. The depth is bounded here, so an end that calls itself shows as a count.
C.noFromOwnPost = (M) => {
  for (const mode of ["shared", "transfer"]) for (const act of ["drain", "watch"]) for (const behind of [false, true]) for (const throws of [false, true]) {
    const q = M.lib.mpmc({ capacity: 8, words: 2 }, { mode }), A = port(M.end);
    const post = A.ctx.post;
    let depth = 0, thrown = false;
    const inside = () => { if (depth < 5) { depth++; try { A.e[act](); } finally { depth--; } } };
    A.ctx.post = (t, d) => {
      if (t !== "lw:mq:no") return post(t, d);
      if (!behind) inside();
      post(t, d);
      if (behind) inside();
      if (throws && !thrown) { thrown = true; throw new Error("no post"); }
    };
    q.join(A); A.pump();
    for (let i = 0; i < 3; i++) { A.e.drain(); A.pump(); }
    assert.deepEqual(A.nos, throws ? ["capacity", "capacity"] : ["capacity"],
      mode + ", " + act + "() " + (behind ? "behind" : "before") + " the send" + (throws ? ", the post threw" : "") + ": the refusals sent");
    q.dispose();
  }
};

// The gen of a later join is cut and kept, then an older one comes: the later one is still taken. Shared mode: the
// cut is the brand check. What this cannot see: a gen of mode "transfer".
C.olderGenBehindKept = (M) => {
  const one = genHeld(M), two = genHeld(M), A = one.A;
  const [t1, d1] = A.inq.shift(), [t2, d2] = two.A.inq.shift();
  limitAtBrand(1, () => assert.throws(() => A.tell(t2, { ...d2, w: 2 }), /limit/));
  A.tell(t1, d1);
  A.e.drain();
  assert.equal(two.q.push([5, -5], 0), 0, "setup: push");
  A.e.drain();
  assert.deepEqual(A.ran, [5], "the later join's memory is not forgotten");
  one.q.dispose(); two.q.dispose();
};

// Two gens in a row, each cut once at each of its points, then drain(): the newer one is in use, or main heard a
// `no`. A goodbye of the older join tells them apart. What this cannot see: a cut with several points in a row.
C.twoGensCut = (M) => {
  const { make, X } = build(M);
  const gen = (mode) => {
    const q = M.lib.mpmc(L2, { mode }), A = port(M.end);
    q.join(A);
    A.tell(...A.inq.shift()); A.deliver(...A.outq.shift());
    return { q, data: A.inq.shift()[1] };
  };
  for (const mode of ["shared", "transfer"]) {
    const bad = [];
    let cases = 0;
    for (let c1 = 1, more = true; more; c1++) {
      for (let c2 = 1; ; c2++) {
        X.on = false;
        const one = gen(mode), two = gen(mode), A = port(make);
        const cut = (at, data) => {
          X.side = "worker"; X.n = 0; X.at = at; X.run = 1; X.fired = 0; X.where = ""; X.on = true;
          try { A.tell("lw:mq:gen", data); } catch (x) { assert.match(x.message, /^cut /); }
          const where = X.fired ? X.where : "";
          rest(X);
          return where;
        };
        const first = cut(c1, one.data), second = first && cut(c2, { ...two.data, w: 2 });
        if (second) {
          cases++;
          A.e.drain();
          A.tell("lw:mq:end", { id: 0, k: 1, w: 1 }); A.pump();
          if (!A.e.attached && A.nos.length === 0) bad.push(first + " then " + second);
        }
        one.q.dispose(); two.q.dispose();
        if (!second) { more = first !== ""; break; }
      }
    }
    assert.ok(cases > 0, mode + ": cut cases");
    assert.equal(bad.length, 0, mode + ": the newer gen is lost and main hears nothing, " + bad.length + " of " + cases + ": " + bad.slice(0, 3).join("; "));
  }
};

// An attached end that holds a job keeps a later queue's gen, then hears its own lw:mq:end, with leave() cut at
// each of its points: the later queue hears the refusal. What this cannot see: two cuts in a row.
C.keptNoBehindCutLeave = (M) => {
  const { mpmc, make, X } = build(M), inLeave = linesOf(M, "leave");
  let fired = 1, cases = 0;
  for (let k = 1; fired; k++) {
    X.on = false;
    const q1 = mpmc(L2), q2 = mpmc(L2), A = port(make, { hold: true });
    q1.join(A); A.pump(); q1.push([1, -1], 0); A.e.drain(); A.pump();
    A.onPost = (t) => { if (t === "lw:mq:end") throw new Error("end post"); };
    assert.throws(() => q1.dispose(), /end post/);
    A.onPost = null;
    limitAtBrand(1, () => { q2.join(A); A.pump(); });
    q1.dispose();
    const [type, data] = A.inq.pop();
    assert.equal(type, "lw:mq:end", "setup: the goodbye");
    X.side = "worker"; X.only = (w) => inLeave(w) || / leave\(\)$/.test(w); X.n = 0; X.at = k; X.run = 1; X.fired = 0; X.on = true;
    try { A.tell(type, data); } catch (x) { assert.match(x.message, /^cut /); }
    rest(X);
    fired = X.fired; cases += fired;
    A.e.drain(); A.pump();
    assert.ok(A.nos.length > 0 && q2.workers === 0, "cut " + k + " of leave(): the later queue hears a refusal");
    q2.dispose();
  }
  assert.ok(cases >= 2, "leave(): cut points " + cases);
};

Object.assign(TESTS, {
  noFromOwnPost: "U4d a refusal's own post() may run drain() / watch(): one no",
  olderGenBehindKept: "U4d an older gen behind a cut one is ignored",
  twoGensCut: "U4d two gens cut one after the other: the newer one is not lost",
  keptNoBehindCutLeave: "U4d leave() cut behind lw:mq:end: a kept later gen is still refused",
});

Object.assign(TESTS, {
  rCutClaimThenGen: "U4d drain() cut at every point, then the other end dies",
  rCutRefusal: "U4d a refused gen cut at every point: main hears the refusal at least once",
  rRefusalWatching: "U4d a refusal whose post() threw goes out while watching",
  rCutResume: "U4d done() cut at queue(): the next done() starts the watch",
  rDrainCutKeepsWatch: "U4d a drain() cut before its claim leaves the watch",
  rDisposeReentry: "U4d dispose() of an end from its own off(): one left",
  rNoSharedMemoryHere: "U4d a gen where SharedArrayBuffer or Atomics is missing is refused",
  rFailedJoinTook: "U4d a failed join() whose end took a job loses none",
  rFailedJoinStirs: "U4d the job of a failed join() goes to another end without a call",
  rFailedJoinForgotten: "U4d a failed join() leaves the handle free for another queue",
  rFailedJoinNoEnd: "U4d a failed join() without an end costs no recovery",
  rKillAtRegistry: "U4d terminate() after a dispose() cut at the registry",
  rDisposeInsideOn: "U4d dispose() inside on(): no listener stays",
  rOursFirst: "U4d dispose() frees every handle before the first off()",
  rHelloAfterCutDispose: "U4d a hello after a cut dispose() gets no memory",
  rWatchInStop: "U4d watch() from inside the stop post goes on",
});

// The child of C.rCutClaimThenGen: the engine's text on stdin, one line out.
if (process.argv[2] === CLAIM) {
  const text = readFileSync(0, "utf8");
  // A loop that does not end reaches this many reads long before any clock; the uncut cases stay far below.
  const load = Atomics.load;
  let steps = 0;
  Atomics.load = (a, i) => { if (++steps > 2000000) throw new Error("step limit"); return load(a, i); };
  try { claimThenGen(loaded(text, await importText(text))); console.log("held"); } catch (e) { console.log(e.message); }
  process.exit(0);
}

// The post() of a refusal disposes of its own end and throws: nothing is kept, and a later drain() says nothing.
C.disposeInOwnNo = (M) => {
  for (const mode of ["shared", "transfer"]) {
    const q = M.lib.mpmc({ capacity: 8, words: 2 }, { mode }), A = port(M.end), post = A.ctx.post;
    let nos = 0;
    A.ctx.post = (t, d) => { if (t !== "lw:mq:no") return post(t, d); nos++; A.e.dispose(); throw new Error("no post"); };
    q.join(A); A.pump();
    assert.deepEqual([nos, A.errs.map((x) => x.message)], [1, ["no post"]], mode + ": setup: one refusal, its post threw");
    try { A.e.drain(); } catch (x) { assert.equal(x.message, "no post"); }
    assert.equal(nos, 1, mode + ": an end that is disposed says nothing more");
    q.dispose();
  }
};
TESTS.disposeInOwnNo = "U4d dispose() from inside a refusal's own post() that throws: nothing is kept";

test("every check has a test name", T, () => {
  assert.deepEqual(Object.keys(TESTS).sort(), Object.keys(C).sort());
});

const LIVE = loaded(SRC, NS);
for (const key of Object.keys(TESTS)) test(TESTS[key], T, () => C[key](LIVE));

test("U4c the cutter puts a point at every call, callback entry and back edge, and an asked one fires", T, () => {
  const { mpmc, X, seen } = cutter(SRC);
  assert.ok(seen.call > 100 && seen.entry > 20 && seen.loop > 15, "cutter: points " + JSON.stringify(seen));
  X.at = 1; X.on = true;
  assert.throws(() => mpmc(L4, { mode: "shared" }), /^RangeError: cut \d+ /);
  X.on = false;
  assert.equal(X.fired, 1);
});

// ===========================================================================
// MUTANTS. `edits` is a list of [anchor, replacement] pairs spliced into Worker.js (each anchor occurs once or
// splice() throws). The mutant must turn `check` red with a message that matches `reason`.
// ===========================================================================
const LANES = "      if (this.__lwMb !== undefined) retireLanes(this.__lwMb);\n";
const QUEUES = "      if (this.__lwMq !== undefined) retireQueues(this.__lwMq);\n";
const CANVAS = "      if (cv && cv.end) cv.end();   // last: it can throw\n";
const LIMIT = "if (most !== undefined && (lost.has(w) ? lost.get(w) : killed)) {";
const TAKEN = "taken[ntaken++] = t;";
const BYTE2 = "if (cur[t & mask] === t) inRing[t & mask] = 2;";
const REOPEN1 = "if (gate !== 0) { const r = reopen(length); if (r !== 0) return r; }";
const REOPEN2 = "if (gate !== 0 && gate !== -2) r = reopen(n);";
const COPY = "v[o + k] = mine[o + k];";
const LEFT = "try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }";
const KEPT = "carry(s, ow); p.inRing[s] = 0;", ENTERED = "      p.inRing[s] = 1;\n    };";
const SEALED = "seal();\n    // From here on";
const MUTANTS = [
  { id: "lineBeforeLanes", check: "queueOrder", reason: /after the lanes/, edits: [[QUEUES, ""], [LANES, QUEUES + LANES]] },
  { id: "lineAfterCanvas", check: "queueOrder", reason: /after the lanes|before the canvas/, edits: [[QUEUES, ""], [CANVAS, CANVAS + QUEUES]] },
  { id: "entriesClearedOnThrow", check: "queueOrder", reason: /the entry stays/, edits: [["    } finally {\n      // It threw before end() ran", "    } finally {\n      if (this.__lwMq !== undefined) this.__lwMq.clear();\n      // It threw before end() ran"]] },
  { id: "noQueueLine", check: "a1Window", reason: /W2 runs the lost job once/, edits: [[QUEUES, ""]] },
  { id: "unknownKept", check: "a1Window", reason: /W2 runs the lost job once/, edits: [["if (alive.has(w)) {", "if (w === 0 || alive.has(w)) {"]] },
  { id: "markFirst", check: "a2SameTicket", reason: /done\(\) marks the latest claim|held until done/, edits: [["if (tix[j] === t) { marks[j] = h; who[j] = who[i]; drop(i); return true; }", "if (tix[j] === t) { drop(i); return true; }"]] },
  { id: "markWriteSealed", check: "a3Sealed", reason: /is not written after its seal/, edits: [["h[TW + a] = owner;", "h[TW + a] = owner;\n      i32[TW + a] = -1;"]] },
  { id: "markFwdWait", check: "a4Kept", reason: /frees its slot at once/, edits: [[KEPT, "carry(s, ow); p.inRing[s] = 1;"]] },
  { id: "reissuedSettlesAtOnce", check: "a2SameTicket", reason: /held until done/, edits: [[ENTERED, "      p.inRing[s] = 0;\n    };"]] },
  { id: "leaveMarks", check: "a5Leave", reason: /a leaver writes no mark/, edits: [["if (tix[i] !== -1) drop(i);", "if (tix[i] !== -1) finish(i);"]] },
  { id: "leaveSilent", check: "a5Leave", reason: /after left the slot is free|before left arrives/, edits: [[LEFT, "try { }"]] },
  { id: "givenReissued", check: "a6GivenUp", reason: /two runs/, edits: [["{ p.inRing[s] = 3; p.given = true; continue; }", "{ }"]] },
  { id: "givenHeld", check: "a6GivenUp", reason: /frees its slot at once/, edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0)", "if ((inRing[s] === 1 || inRing[s] > 2) && Atomics.load(i32, TW + s * SW) >= 0)"]] },
  { id: "givenSilent", check: "a6GivenUp", reason: /reported once/, edits: [["if (!given || gate === 4) return -1;", "return -1;"]] },
  { id: "reportedAgain", check: "takeExhausted", reason: /once each/, edits: [["if (inRing[s] === 3) { inRing[s] = 4; return cur[s]; }", "if (inRing[s] === 3) { return cur[s]; }"]] },
  { id: "allocLate", check: "a7NoMemory", reason: /the old memory is not sealed/, edits: [["mem: fresh(), ", ""], [SEALED, "seal();\n    p.mem = fresh();\n    // From here on"]] },
  { id: "throwOut", check: "a7NoMemory", reason: /no memory/, edits: [["try { recover(); } catch (x) { /* it stays owed */ }", "recover();"]] },
  { id: "countEarly", check: "a8EveryStep", reason: /the counts/, edits: [["enter(s); p.again++;", "enter(s); p.again++; reissued++;"], ["reissued += p.again;", ""]] },
  { id: "entryKept", check: "a9Cycles", reason: /A9: registry after a death/, edits: [["      unreg(e);\n      hush(e, []);", "      hush(e, []);"]] },
  { id: "noRereadAfterSrc", check: "getterTerminates", reason: /getter: /, edits: [[REOPEN2, ""], ["const t = (use[s] << bits) | s, a = s * SW, h = i32, v = pv;", "const t = (use[s] << bits) | s, a = s * SW, h = hBefore, v = vBefore;"], ["fh = (fh + 1) & mask; nfree--;", "fh = (fh + 1) & mask; nfree--;\n      const hBefore = i32, vBefore = pv;"]] },
  { id: "noRetryAfterSrc", check: "getterOwed", reason: /getter owed: the code/, edits: [[REOPEN2, "if (gate !== 0 && gate !== -2) r = gate;"]] },
  { id: "noRetryInPush", check: "owedRetries", reason: /setup: push/, edits: [[REOPEN1, "if (gate !== 0) return gate;"]] },
  { id: "copiedFromOldSab", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [[COPY, "v[o + k] = pv[o + k];"]] },
  { id: "lengthFromOldSab", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [["len = mineI[a + 1];", "len = i32[TW + a + 1];"]] },
  { id: "noLengthInCommit", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [["h[TW + a + 1] = len;\n      h[TW + a] = owner;", "h[TW + a] = owner;"]] },
  { id: "noOwnerInCommit", check: "threeGenerations", reason: /is kept, never re-issued/, edits: [["h[TW + a] = owner;", ""]] },
  { id: "takenListLost", check: "throwAfterSeal", reason: /none missing, none twice/, edits: [["const recover = () => {\n    const old = i32;", "const recover = () => {\n    ntaken = 0;\n    const old = i32;"]] },
  { id: "takenNotWritten", check: "newRing", reason: /new ring .*(order|ENQ)/, edits: [[TAKEN, ""]] },
  { id: "takenNotMarked", check: "newRing", reason: /new ring .*(order|seq|DEQ)/, edits: [[BYTE2, ""]] },
  { id: "takenListNotEmptied", check: "secondRecovery", reason: /no job twice/, edits: [["nheld = 0; ntaken = 0;", "nheld = 0;"]] },
  { id: "heldNotEmptied", check: "owedSettle", reason: /owed settle: pending, held, reissued/, edits: [["nheld = 0; ntaken = 0;", "ntaken = 0;"]] },
  { id: "reissuesReversed", check: "newRing", reason: /new ring .*order/, edits: [["for (let s = 0; s < cap; s++) {\n      if (cur[s] === -1 || inRing[s] > 1) continue;", "for (let s = cap - 1; s >= 0; s--) {\n      if (cur[s] === -1 || inRing[s] > 1) continue;"]] },
  { id: "newSeqUnpublished", check: "newRing", reason: /new ring .*seq/, edits: [["h[160 + 2 * n] = ++n;", "h[160 + 2 * n] = n++;"]] },
  { id: "noReissuedCount", check: "a1Window", reason: /A1: reissued/, edits: [["reissued += p.again;", ""]] },
  { id: "causeAlwaysKilled", check: "limitCauses", reason: /leave|per id|only leaves/, edits: [[LIMIT, "if (most !== undefined && killed) {"]] },
  { id: "causeOnlyById", check: "limitCauses", reason: /owner 0 with a terminate/, edits: [[LIMIT, "if (most !== undefined && lost.get(w)) {"]] },
  { id: "everyCauseCounts", check: "limitCauses", reason: /a leave does not count/, edits: [[LIMIT, "if (most !== undefined) {"]] },
  { id: "allowancePerSlot", check: "limitPerTicket", reason: /starts at 0|two re-issues/, edits: [["const before = spentOn[s] === cur[s] ? spent[s] : 0;", "const before = spent[s];"]] },
  { id: "countNotReset", check: "limitPerTicket", reason: /starts at 0|two re-issues/, edits: [["p.spent[s] = before + 1;", "p.spent[s] = spent[s] + 1;"]] },
  { id: "badLimitAccepted", check: "limitValues", reason: /bad value|Missing expected exception/, edits: [["if (most !== undefined && (!Number.isInteger(most) || most < 0)) {", "if (false) {"]] },
  { id: "noToFirstGenRecovers", check: "lossNo", reason: /no recovery/, edits: [["if (m.n < 2) { m.w = 0; return; }", ""]] },
  { id: "failedJoinIgnored", check: "lossFailedJoin", reason: /runs on another worker/, edits: [["if (e.ks.length !== 0 && gate !== 4) gate = -1; }", "}"], ["try { quit(e); retry(); unreg(e);", "try { unreg(e);"]] },
  { id: "leftMemberKept", check: "lossMembers", reason: /hello search/, edits: [["e.ks.splice(e.ks.indexOf(m), 1);", ""]] },
  { id: "retiredNotFirst", check: "owedCodes", reason: /retired comes first/, edits: [["if (gate === 4) return 4;\n    if (n !== undefined", "if (n !== undefined"]] },
  { id: "retryBeforeLength", check: "owedCodes", reason: /does not retry/, edits: [["if (n !== undefined && (typeof n !== \"number\" || (n >>> 0) !== n || n > words)) return 3;\n    if (gate === -2)", "retry();\n    if (n !== undefined && (typeof n !== \"number\" || (n >>> 0) !== n || n > words)) return 3;\n    if (gate === -2)"]] },
  { id: "joinDoesNotRetry", check: "owedJoin", reason: /the retry's error|Missing expected exception/, edits: [["while (gate === -1) recover();", ""]] },
  { id: "noRouse", check: "owedSleeper", reason: /woken by the failed recovery/, edits: [["try { rouse(old); }", "try { }"]] },
  { id: "disposeKeepsDead", check: "owedDispose", reason: /the waiting entries go too/, edits: [["e.gone = true; quit(e); unreg(e); });", "e.gone = true; quit(e); if (!dead.includes(e)) unreg(e); });"]] },
  { id: "helloIgnoredWhileOwed", check: "owedHello", reason: /the old memory/, edits: [["if (e.gone || !d || d.id !== id || typeof d.k", "if (gate === -1 || e.gone || !d || d.id !== id || typeof d.k"]] },
  { id: "noBusy", check: "nestedPost", reason: /never an older generation after a newer one/, edits: [["if (m.busy) return;", ""]] },
  { id: "thrownPostCounted", check: "genPostThrows", reason: /not counted/, edits: [["catch (x) { if (gen === g) { m.g = 0; break; } }", "catch (x) { if (gen === g) break; }"]] },
  { id: "joinDoesNotServe", check: "genPostThrows", reason: /repeated by the next join/, edits: [["if (gate !== -1) { bury(); serve(); }\n      while", "while"]] },
  { id: "survivorsNotServed", check: "a4Kept", reason: /a recovery/, edits: [["    gate = -2;\n    // The commit is over", "    ends.forEach((e) => { e.ks.forEach((m) => { m.g = gen; }); });\n    gate = -2;\n    // The commit is over"]] },
  { id: "wokeSubtractsInUse", check: "lateWaker", reason: /WAITERS of both memories/, edits: [["try { Atomics.sub(h, 96, 1); if (mine) pass(); }", "try { Atomics.sub(i32 || h, 96, 1); if (mine) pass(); }"]] },
  { id: "noSealInRecovery", check: "stillRunning", reason: /nothing left in the sealed ring/, edits: [[SEALED, "// From here on"]] },
  { id: "oldMemoryKept", check: "retention", reason: /tracker\.size\(\) after 50/, edits: [["gen = f.gen; sab = f.sab;", "(globalThis.__kept || (globalThis.__kept = [])).push(sab);\n    gen = f.gen; sab = f.sab;"]] },
  { id: "commitOpens", check: "owedPostAlways", reason: /one attempt per push/, edits: [["gate = -2;\n    // The commit is over", "gate = 0;\n    // The commit is over"]] },
  { id: "roundNotLooking", check: "owedPostOnce", reason: /posts gen exactly once more/, edits: [["if (ks[j].w !== 0 && (ks[j].g !== gen || ks[j].busy)) return;", ";"]] },
  { id: "busyNotOwed", check: "owedPostUnderWay", reason: /still owed/, edits: [["(ks[j].g !== gen || ks[j].busy)", "(ks[j].g !== gen)"]] },
  { id: "roundsNest", check: "owedPostNestedBroken", reason: /one attempt per member/, edits: [["if (outer === g) return;", ""]] },
  { id: "owedIsFull", check: "owedPostAlways", reason: /every push is accepted/, edits: [["return gate === 4 ? 4 : gate === -1 ? 1 : 0;", "return gate === 4 ? 4 : gate !== 0 ? 1 : 0;"]] },
  { id: "noRoundInPush", check: "owedPostCodes", reason: /one attempt per push/, edits: [["if (gate === -2) { try { bury(); serve(); }", "if (gate === -2) { try { bury(); }"]] },
  { id: "roundKept", check: "owedPostCutShort", reason: /all of them get it by pushes alone|the others have it/, edits: [["} finally { round = outer; }", "} finally { }"]] },
  { id: "secondRoundAfterSrc", check: "owedPostAlways", reason: /one attempt per push/, edits: [[REOPEN2, "if (gate !== 0) r = reopen(n);"]] },
  { id: "offThrowStops", check: "offThrows", reason: /every listener and the entry are gone/, edits: [["try { f(); } catch (x) { errs.push(x); }", "f();"]] },
  { id: "burialGoesOnOwed", check: "offFailsRecovery", reason: /off\(\) fails a recovery: (registry|listeners)/, edits: [["while (gate !== -1 && gate !== 4 && dead.length !== 0)", "while (gate !== 4 && dead.length !== 0)"]] },
  { id: "joinNotCheckedAgain", check: "joinChecksAgain", reason: /inside the retry is seen/, edits: [["      joinable(handle, false);\n", ""]] },
  { id: "aliveCountsLost", check: "zeroOwnerAfterNo", reason: /nobody has it/, edits: [["if (m.w !== 0) alive.add(m.w);", "alive.add(m.w);"]] },
  { id: "countAfterPost", check: "noInsidePost", reason: /its job goes on/, edits: [["      if (m.n < 2) m.n++;\n", ""], ["sab: sab }); } catch (x)", "sab: sab }); if (m.n < 2) m.n++; } catch (x)"]] },
  { id: "thrownAttemptUncounted", check: "noAfterThrownPost", reason: /it counts as sent/, edits: [["{ m.g = 0; break; }", "{ m.g = 0; if (m.n > 0) m.n--; break; }"]] },
  { id: "disposeInRetry", check: "disposeInRetry", reason: /inside a post of the retry/, edits: [["return gate === 4 ? 4 : gate === -1 ? 1 : 0;", "return gate === -1 ? 1 : 0;"]] },
  { id: "disposeKeepsDeadListeners", check: "disposeDeadListeners", reason: /dispose\(\) takes them off/, edits: [["all.forEach((e) => { hush(e, errs); });\n        all.forEach((e) => { tell", "all.forEach((e) => { if (!dead.includes(e)) hush(e, errs); });\n        all.forEach((e) => { tell"]] },
  { id: "joinFailAsKilled", check: "failedJoinCause", reason: /it does not count/, edits: [["try { quit(e); retry();", "try { e.ks.forEach((m) => { if (m.w !== 0) { m.end = m.w; lose(m, true); } }); retry();"]] },
  { id: "joinFailTellFirst", check: "failedJoinOrder", reason: /the recovery first/, edits: [["try { quit(e); retry(); unreg(e); hush(e, []); if (!e.told) tell(e, []); bury(); if (gate === -2) serve(); }", "try { quit(e); unreg(e); hush(e, []); if (!e.told) tell(e, []); retry(); bury(); if (gate === -2) serve(); }"]] },
  { id: "killedLastWins", check: "killedThenLeft", reason: /still among the losses/, edits: [["if (by) killed = true;", "killed = by;"]] },
  { id: "lostNeverCleared", check: "causesCleared", reason: /only a leave/, edits: [["    lost = p.lost;\n", ""]] },
  { id: "noAsKilled", check: "noIsALeave", reason: /a no is a leave/, edits: [["if (m.n < 2) { m.w = 0; return; }\n    lose(m, false);", "if (m.n < 2) { m.w = 0; return; }\n    lose(m, true);"]] },
  { id: "registryUncounted", check: "registryBound", reason: /belongs to the next one/, edits: [["reg.forEach(function (end) { if (left-- > 0) end(); });", "reg.forEach(function (end) { end(); });"]] },
  { id: "owedSettleHeld", check: "owedSettleSlot", reason: /taken-back job is free/, edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0)", "if ((inRing[s] === 1 || inRing[s] === 2) && Atomics.load(i32, TW + s * SW) >= 0)"]] },
  { id: "spentInPlan", check: "failedAttemptAllowance", reason: /uses up no allowance/, edits: [["p.spentOn[s] = cur[s]; p.spent[s] = before + 1;", "spentOn[s] = cur[s]; spent[s] = before + 1; p.spentOn[s] = cur[s]; p.spent[s] = before + 1;"]] },
  { id: "sendToGone", check: "nothingToRefused", reason: /an end that refused/, edits: [["while (m.g !== gen && m.w !== 0 && !e.gone && gate !== 4) {", "while (m.g !== gen && !e.gone && gate !== 4) {"]] },
  { id: "postsBeforeOffs", check: "postsLast", reason: /the last step/, edits: [["try { bury(); } finally { serve(); }", "try { serve(); } finally { bury(); }"]] },
  { id: "earlyAnyRegistry", check: "refusedJoinNoRetry", reason: /no retry/, edits: [["!(early && dead.some((x) => x.h === handle))", "!early"]] },
  { id: "killSwallows", check: "stackDepths", reason: /stack, depth \d+: the survivor/, edits: [["if (!e.gone) throw x;", ""]] },
  { id: "helloHeardFirst", check: "leftInsideOn", reason: /is not counted/, edits: [["hear(e, \"lw:mq:left\", onLeft);", "hear(e, \"lw:mq:hello\", onHello);"], ["hear(e, \"lw:mq:hello\", onHello);\n        handle.post", "hear(e, \"lw:mq:left\", onLeft);\n        handle.post"]] },
  { id: "deadBeforeSplice", check: "killWhole", reason: /the entry waits for the second terminate/, edits: [["        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length] = e;                // no call behind the splice: all of it or nothing\n", "        dead.push(e);\n        ends.splice(ends.indexOf(e), 1);\n"]] },
  { id: "goneBeforeSplice", check: "killWhole", reason: /terminate\(\) throws, the entry was not taken out/, edits: [["        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length]", "        e.gone = true;\n        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length]"]] },
  { id: "noLast", check: "noInsideOn", reason: /no inside on\(\): it is heard/, edits: [["        hear(e, \"lw:mq:no\", onNo);\n", ""], ["        hear(e, \"lw:mq:hello\", onHello);\n", "        hear(e, \"lw:mq:hello\", onHello);\n        hear(e, \"lw:mq:no\", onNo);\n"]] },
  { id: "noReissue", check: "threads", reason: /threads: /, edits: [["enter(s); p.again++;", "carry(s, 0); p.inRing[s] = 1;"]] },
  { id: "buryOnce", check: "buryAll", reason: /bury all: both dead entries/, edits: [["while (gate !== -1 && gate !== 4 && dead.length !== 0) {", "if (gate !== -1 && gate !== 4 && dead.length !== 0) {"]] },
  { id: "hushPopLate", check: "offNested", reason: /at most once/, edits: [["const f = e.off.pop(); try { f(); } catch (x) { errs.push(x); }", "const f = e.off[e.off.length - 1]; try { f(); } catch (x) { errs.push(x); } e.off.pop();"]] },
  { id: "buryAsBefore", check: "buryCutInside", reason: /out of the registry/, edits: [["    while (gate !== -1 && gate !== 4 && dead.length !== 0) {\n      const e = dead[dead.length - 1], i = ends.indexOf(e);\n      if (i !== -1) ends.splice(i, 1);\n      unreg(e);\n      hush(e, []);\n      if (gate === 4) return;\n      e.told = true;\n      tell(e, []);\n      if (owing(e)) return;\n      if (dead[dead.length - 1] === e) dead.length--;\n    }", "    dead.forEach(unreg);\n    while (gate !== -1 && gate !== 4 && dead.length !== 0) hush(dead.pop(), []);"]] },
  { id: "buryPopFirst", check: "buryCutAtUnreg", reason: /can join again/, edits: [["const e = dead[dead.length - 1], i = ends.indexOf(e);", "const e = dead.pop(), i = ends.indexOf(e);"], ["      if (dead[dead.length - 1] === e) dead.length--;\n", ""]] },
  { id: "deadNotShortened", check: "burialEnds", reason: /burial ends/, edits: [["      if (dead[dead.length - 1] === e) dead.length--;\n", ""]] },
  // U4c: one row per part of the fix.
  { id: "commitLoopFree", check: "cutRecovery", reason: /slot order|capacity|TWO JOBS|LOST|reissued/, edits: [["inRing = p.inRing; list = p.list; fh = 0; nfree = p.nfree;", "inRing = p.inRing; fh = 0; nfree = p.nfree;\n    for (let k = 0; k < p.nfree; k++) list[k] = p.list[k];"]] },
  { id: "commitLoopWaits", check: "cutRecovery", reason: /terminate|marks|capacity/, edits: [["for (let k = 0; k < nheld; k++) { p.list[nfree + k] = waits[k]; p.inRing[waits[k]] = 0; }\n    p.nfree = nfree + nheld;", "p.nfree = nfree;"], ["    nheld = 0; ntaken = 0; reissued += p.again;", "    for (let k = 0; k < nheld; k++) { const s = waits[k]; inRing[s] = 0; list[(fh + nfree) & mask] = s; nfree++; }\n    nheld = 0; ntaken = 0; reissued += p.again;"]] },
  { id: "commitLoopReset", check: "commitPlain", reason: /no loop and no call/, edits: [["    lost = p.lost;\n    gen = f.gen;", "    for (let i = 0; i < ends.length; i++) { const ks = ends[i].ks; for (let j = 0; j < ks.length; j++) ks[j].g = 0; }\n    lost = p.lost;\n    gen = f.gen;"]] },
  { id: "busyNoFinally", check: "cutRecovery", reason: /THE END GETS NO LATER MEMORY/, edits: [["    } finally { m.busy = false; }             // the loop", "    } catch (x) { throw x; }\n    m.busy = false;                           // the loop"]] },
  { id: "releaseBeforeRecord", check: "cutDrain", reason: /JOBS WAIT/, edits: [["var t = h[c + 1];\n      tix[f] = t;", "var t = h[c + 1];\n      Atomics.store(h, c, (p + cap) & 0x3FFFFFFF);\n      tix[f] = t;"], ["nheld++; thrown = f; cellp = p;", "nheld++; thrown = f; cellp = -2;"]] },
  { id: "releaseRepeated", check: "cutPublish", reason: /JOBS WAIT|capacity/, edits: [["(cellp + cap) & 0x3FFFFFFF); cellp = -2; }", "(cellp + cap) & 0x3FFFFFFF); }"]] },
  { id: "thrownBeforeRun", check: "cutDrain", reason: /JOBS WAIT/, edits: [["run(i); thrown = -1;                  // last", "thrown = -1; run(i);                  // first"]] },
  { id: "doneNoPlace", check: "cutDoneWhileClaimed", reason: /starts again after done|place of the end/, edits: [["if (cellp !== -1 && !over) place();", ""]] },
  { id: "finishByDrop", check: "cutFinish", reason: /WRONG PAYLOAD|JOBS WAIT|capacity|place|settled/, edits: [["    tix[i] = -1; views[i] = null; marks[i] = null; nheld--;\n    if (xfer) freed++;\n    if (i === thrown) { thrown = -1; cellp = -1; }", "    if (xfer) freed++;\n    drop(i);"]] },
  { id: "disposeTopReturn", check: "cutDispose", reason: /sent 0 times/, edits: [["if (closing) return;", "if (closing || gate === 4) return;"]] },
  { id: "quitOnce", check: "cutDispose", reason: /sent 0 times/, edits: [["e.gone = true; quit(e); unreg(e); });", "if (!e.gone) { e.gone = true; quit(e); } unreg(e); });"]] },
  { id: "loseReopens", check: "cutDispose", reason: /push\(\) not 4/, edits: [["if (gate !== 4) gate = -1;                //", "gate = -1;                                //"]] },
  { id: "goneFirst", check: "cutDispose", reason: /left sent 0 times/, edits: [["        leave();\n        err = hush();\n        gone = true;", "        gone = true;\n        leave();\n        err = hush();"]] },
  { id: "entryBeforeTry", check: "cutJoin", reason: /another live queue|join/, edits: [["      try {\n        reg.set(id, e.end);\n        ends.push(e);\n", "      reg.set(id, e.end);\n      ends.push(e);\n      try {\n"]] },
  { id: "spliceMinusOne", check: "cutJoin", reason: /not counted|jobs wait|JOBS WAIT/, edits: [["if (i !== -1) ends.splice(i, 1);\n      unreg(e);", "ends.splice(i, 1);\n      unreg(e);"]] },
  { id: "loseBehindSplice", check: "cutJoin", reason: /left/, edits: [["    lose(m, false);\n    e.ks.splice(e.ks.indexOf(m), 1);", "    e.ks.splice(e.ks.indexOf(m), 1);\n    lose(m, false);"]] },
  { id: "takenByTicket", check: "fifo", reason: /ring order/, edits: [["    for (let i = 0; i < ntaken; i++) {\n      const s = taken[i] & mask;", "    taken.subarray(0, ntaken).sort();\n    for (let i = 0; i < ntaken; i++) {\n      const s = taken[i] & mask;"]] },
  { id: "gateOpenWithDead", check: "burialOwed", reason: /stays behind a push/, edits: [["if (gate !== -2 || wakeOwed || dead.length !== 0) return;", "if (gate !== -2 || wakeOwed) return;"]] },
  { id: "pushDoesNotBury", check: "burialOwed", reason: /stays behind a push/, edits: [["try { bury(); serve(); } catch (x) { /* the next push()", "try { serve(); } catch (x) { /* the next push()"]] },
  { id: "buryPastDispose", check: "disposeInBury", reason: /posted again/, edits: [["      if (gate === 4) return;\n      e.told = true;\n", "      e.told = true;\n"]] },
  // --- U4d: one per part of the fix, the old text
  { id: "wokeNoCatch", check: "cutPassCall", reason: /woke\(\), mode shared: says watching/, edits: [["try { Atomics.sub(h, 96, 1); if (mine) pass(); } catch (x) { if (mine && !due) watching = false; throw x; }", "Atomics.sub(h, 96, 1); if (mine) pass();"]] },
  { id: "soonNoCatch", check: "cutPassCall", reason: /soon\(\), mode shared: says watching/, edits: [["try { if (missed !== null) again(); if (!turning) pass(); } catch (x) { if (!due) watching = false; throw x; }", "if (missed !== null) again(); if (!turning) pass();"]] },
  { id: "setDroppedShared", check: "toldOncePerDispose", reason: /shared, tries of one/, edits: [["const all = Array.from(new Set(dead.concat(ends)));", "const all = dead.concat(ends);"]] },
  { id: "setDroppedTransfer", check: "toldOncePerDispose", reason: /transfer, tries of one/, edits: [["const all = Array.from(new Set(fallen.concat(joined))), errs = [];", "const all = fallen.concat(joined), errs = [];"]] },
  { id: "unsaidDropped", check: "noKept", reason: /with the same word/, edits: [["why = unsaid || \"ended\";", "why = \"ended\";"]] },
  { id: "turnCellKept", check: "cutTurn", reason: /turn: red/, edits: [["      cell = null;                        // a wait without", "      // a wait without"]] },
  { id: "landNoCatch", check: "cutTurn", reason: /turn: red/, edits: [["try { queue(); } catch (x) { watching = false; throw x; } }", "queue(); }"], ["try { land(); } catch (x) { watching = false; throw x; }", "land();"]] },
  { id: "portKeepsTurning", check: "cutTurn", reason: /turn: red/, edits: [["ch.port1.onmessage = function () { turning = false; try", "ch.port1.onmessage = function () { try"]] },
  { id: "toldAgainShared", check: "disposeInEndPost", reason: /shared/, edits: [["hush(e, []); if (!e.told) tell(e, []); bury(); if (gate", "hush(e, []); tell(e, []); bury(); if (gate"]] },
  { id: "toldAgainTransfer", check: "disposeInEndPost", reason: /transfer/, edits: [["try { bury(); hush(e, []); if (!e.told) tell(e, []); stir(); }", "try { bury(); hush(e, []); tell(e, []); stir(); }"]] },
  { id: "wrapKept", check: "wrap", reason: /no job lost/, edits: [["if (w <= 0x7FFFFFFF) { wid = w; e.reg.w = w; }\n      m =", "{ wid = w; e.reg.w = w; }\n      m ="]] },
  { id: "killLeavesEntry", check: "killAfterCutDispose", reason: /takes the entry/, edits: [["e.ks[i].w = 0; e.ks[i].end = 0; }\n      unreg(e);\n", "e.ks[i].w = 0; e.ks[i].end = 0; }\n"]] },
  { id: "endWorkerIgnoresW", check: "lateEndDispose", reason: /red of/, edits: [["if ((w | 0) !== w || w < 1 || w < wid) return;", ""], ["if (i32 === null) { wid = w; if (m !== null && m.w <= w) missed = null; return; }", ""]] },
  { id: "noWidMemory", check: "genAfterEnd", reason: /not attached after both messages/, edits: [["if (i32 === null) { wid = w; ", "if (i32 === null) { "]] },
  { id: "endedNotSaid", check: "genAfterEnd", reason: /not attached after both messages/, edits: [[" || (i32 === null && int1(w) && w <= wid)", ""]] },
  { id: "otherWAccepted", check: "secondQueueRefused", reason: /Q2's memory is refused/, edits: [["(g <= gen || w !== wid)", "g <= gen"]] },
  { id: "oldEndDropsKept", check: "genKeptPastOldEnd", reason: /kept gen is taken/, edits: [["if (m !== null && m.w <= w) missed = null;", "missed = null;"]] },
  { id: "keptNotRefused", check: "genKeptThenEnd", reason: /Q2 hears it/, edits: [["try { leave(); } finally { if (m !== null && m.w > w) missed = m; }", "leave();"]] },
  { id: "refusalNotKept", check: "noKept", reason: /the next drain\(\) sends it/, edits: [["if (missed === null && !gone) missed = d;", "if (missed === null && !gone && !unsaid) missed = d;"]] },
  { id: "brandCatchAll", check: "genKept", reason: /thrown, not refused/, edits: [["if (typeof SharedArrayBuffer !== \"undefined\" && !(x instanceof TypeError)) throw x;", "len = -1;"]] },
  { id: "cutGenNotKept", check: "genKept", reason: /cut again|takes it|the kept gen|Missing expected exception/, edits: [["missed = d;\n    try { again(); } catch (x) {", "try { adopt(d); } catch (x) {"]] },
  { id: "noQueueOnCut", check: "genKeptWatching", reason: /without a call/, edits: [["if (w) try { queue(); } catch (y) { /* the next drain() or watch() */ }", ""]] },
  { id: "drainNoRetake", check: "genKept", reason: /drain\(\) 1/, edits: [["if (missed !== null) again();\n      var most", "var most"]] },
  { id: "watchNoRetake", check: "genKeptWatching", reason: /on the caller's stack/, edits: [["    watch: function () {\n      if (missed !== null) again();\n", "    watch: function () {\n"]] },
  { id: "soonNoRetake", check: "genKeptWatching", reason: /without a call/, edits: [["try { if (missed !== null) again(); if (!turning)", "try { if (!turning)"]] },
  { id: "leaveKeepsKept", check: "genKept", reason: /after dispose\(\) of the end/, edits: [["wanting = false; missed = null;", "wanting = false;"]] },
  { id: "turnNoCatch", check: "cutTurn", reason: /turn: red/, edits: [["try { defer(); } catch (y) { turning = false; throw y; }", "defer();"]] },
  { id: "turnedNoCatch", check: "cutTurn", reason: /turn: red/, edits: [["try { if (own) defer(); else { turning = false; used = 0; pass(); } } catch (x) {\n      turning = false; if (!due) watching = false;\n      throw x;\n    }", "if (own) defer(); else { turning = false; used = 0; pass(); }"]] },
  { id: "noHandleNumberShared", check: "lateEndDispose", reason: /shared, late end/, edits: [["      const w = (e.reg.w > wid ? e.reg.w : wid) + 1;\n", "      const w = wid + 1;\n"]] },
  { id: "noHandleNumberTransfer", check: "lateEndDispose", reason: /transfer, late end/, edits: [["const w = (e.reg.w > wid ? e.reg.w : wid) + 1;   // see", "const w = wid + 1;   // see"]] },
  { id: "endWithoutW", check: "disposeResend", reason: /missing post arrives/, edits: [["e.h.post(\"lw:mq:end\", { id: id, k: m.k, w: w }); m.end = 0; } catch (x) {\n        if (m.end !== 0) m.end = gate", "e.h.post(\"lw:mq:end\", { id: id, k: m.k }); m.end = 0; } catch (x) {\n        if (m.end !== 0) m.end = gate"]] },
  { id: "owedDroppedShared", check: "disposeInFailedJoin", reason: /shared, \d end posts throw/, edits: [["if (m.end !== 0) m.end = gate === 4 ? w : 0;", "if (m.end !== 0) m.end = 0;"]] },
  { id: "owedDroppedTransfer", check: "disposeInFailedJoin", reason: /transfer, \d end posts throw/, edits: [["if (m.end !== 0) m.end = over ? w : 0;", "if (m.end !== 0) m.end = 0;"]] },
  { id: "zeroBeforePostShared", check: "disposeInEndPost", reason: /shared: the next dispose/, edits: [["m.end = -w;\n      // No call", "m.end = 0;\n      // No call"]] },
  { id: "zeroBeforePostTransfer", check: "disposeInEndPost", reason: /transfer: the next dispose/, edits: [["m.end = -w;\n      try {", "m.end = 0;\n      try {"]] },
  { id: "buryPopsOwedShared", check: "disposeInEndPost", reason: /shared: the next dispose/, edits: [["if (owing(e)) return;\n      if (dead[", "if (dead["]] },
  { id: "buryPopsOwedTransfer", check: "disposeInEndPost", reason: /transfer: the next dispose/, edits: [["if (owing(e)) return;\n      if (fallen[", "if (fallen["]] },
  { id: "owedEntryDroppedShared", check: "disposeResend", reason: /shared: the missing post/, edits: [["dead.splice(0, dead.length, ...all.filter(owing));", "dead.length = 0;"]] },
  { id: "owedEntryDroppedTransfer", check: "disposeResend", reason: /transfer: the missing post/, edits: [["fallen.splice(0, fallen.length, ...all.filter(owing));", "fallen.length = 0;"]] },
  { id: "toldList", check: "disposeInFailedJoin", reason: /transfer, 1 end posts/, edits: [["try { bury(); hush(e, []); if (!e.told) tell(e, []); stir(); }", "try { const told = e.ks.map((m) => ({ k: m.k, w: m.w })).filter((m) => m.w !== 0); hush(e, []); bury(); told.forEach((m) => { try { handle.post(\"lw:mq:end\", { id: id, k: m.k, w: m.w }); } catch (y) { /* x */ } }); stir(); }"]] },
  { id: "registeredAgain", check: "disposeResend", reason: /handle is free/, edits: [["if (m.end !== 0) m.end = gate === 4 ? w : 0;\n", "if (m.end !== 0) m.end = gate === 4 ? w : 0;\n        if (!e.reg.has(id)) e.reg.set(id, e.end);\n"]] },
  { id: "callBeforeOwed", check: "owedCut", reason: /owed end posts/, edits: [["if (m.end !== 0) m.end = gate === 4 ? w : 0;\n        errs[errs.length] = x;", "errs.push(x);\n        if (m.end !== 0) m.end = gate === 4 ? w : 0;"]] },
  { id: "noQuitInPlan", check: "rFailedJoinTook", reason: /the other end ran/, edits: [["    dead.forEach(quit);                       // a join", "    // a join"]] },
  { id: "placeInNewMemory", check: "rCutClaimThenGen", reason: /step limit/, edits: [["var i = thrown, t = tix[i], h = marks[i], o", "var i = thrown, t = tix[i], h = i32, o"]] },
  { id: "fullBeforeQueue", check: "rCutResume", reason: /next done\(\) starts the watch again/, edits: [["{ queue(); full = false; }", "{ full = false; queue(); }"]] },
  { id: "refusalPlain", check: "rCutRefusal", reason: /refusal goes out in that call/, edits: [["try { if (!over) leave(); } finally { unsaid = why; ctx.post(\"lw:mq:no\", { id: id, k: k, why: why }); unsaid = \"\"; }", "if (!over) leave(); unsaid = why; ctx.post(\"lw:mq:no\", { id: id, k: k, why: why }); unsaid = \"\";"]] },
  { id: "queueIfStillWatching", check: "rRefusalWatching", reason: /refusal goes out without a call/, edits: [["if (w) try { queue(); }", "if (watching) try { queue(); }"]] },
  { id: "noStirInCatch", check: "rFailedJoinStirs", reason: /goes to the other one without a further call/, edits: [["tell(e, []); stir(); } catch (y) { /* fallen", "tell(e, []); } catch (y) { /* fallen"]] },
  { id: "noHushInCatch", check: "rDisposeInsideOn", reason: /no listener stays/, edits: [["try { bury(); hush(e, []); if (!e.told)", "try { bury(); if (!e.told)"]] },
  { id: "diedNoStrike", check: "rKillAtRegistry", reason: /transfer: terminate\(\) takes the entry/, edits: [["e.ks[i].end = 0; }\n      strike(e);\n", "e.ks[i].end = 0; }\n"]] },
  { id: "diedKeepsNumber", check: "rKillAtRegistry", reason: /transfer: nothing is posted to a handle that was terminated/, edits: [["{ e.ks[i].w = 0; e.ks[i].end = 0; }\n      strike(e);", "{ e.ks[i].end = 0; }\n      strike(e);"]] },
  { id: "killKeepsOwedEnd", check: "rKillAtRegistry", reason: /shared: nothing is posted to a handle that was terminated/, edits: [["for (let i = 0; i < e.ks.length; i++) { e.ks[i].w = 0; e.ks[i].end = 0; }\n      unreg(e);", "for (let i = 0; i < e.ks.length; i++) { e.ks[i].w = 0; }\n      unreg(e);"]] },
  { id: "entryStaysInEnds", check: "rFailedJoinForgotten", reason: /queue has let go of the handle/, edits: [["      if (i !== -1) ends.splice(i, 1);\n      unreg(e);", "      unreg(e);"]] },
  { id: "joinAlwaysRecovers", check: "rFailedJoinNoEnd", reason: /without an end costs no recovery/, edits: [["if (e.ks.length !== 0 && gate !== 4) gate = -1; }", "if (gate !== 4) gate = -1; }"]] },
  { id: "hushInLoop", check: "rOursFirst", reason: /every handle is free before the first off\(\)/, edits: [["e.gone = true; quit(e); unreg(e); });\n        all.forEach((e) => { hush(e, errs); });", "e.gone = true; quit(e); unreg(e); hush(e, errs); });"]] },
  { id: "sendAtFour", check: "rHelloAfterCutDispose", reason: /an ended queue sends no memory/, edits: [["while (m.g !== gen && m.w !== 0 && !e.gone && gate !== 4) {", "while (m.g !== gen && m.w !== 0 && !e.gone) {"], ["if (gen === g && gate !== 4) send(e, m);", "if (gen === g) send(e, m);"]] },
  { id: "disposeNoLeaving", check: "rDisposeReentry", reason: /from an off\(\) of its own/, edits: [["if (gone || leaving) return;", "if (gone) return;"]] },
  { id: "noSharedArrayBufferThrows", check: "rNoSharedMemoryHere", reason: /no SharedArrayBuffer: refused, not thrown/, edits: [["if (typeof SharedArrayBuffer !== \"undefined\" && !(x instanceof TypeError)) throw x;", "if (!(x instanceof TypeError)) throw x;"]] },
  { id: "noAtomicsThrows", check: "rNoSharedMemoryHere", reason: /no Atomics: refused, not thrown/, edits: [["try { if (typeof Atomics !== \"undefined\") len =", "try { len ="]] },
  { id: "drainAlwaysOff", check: "rDrainCutKeepsWatch", reason: /cut before it claimed leaves the watch/, edits: [["catch (x) { if (thrown !== -1) watching = false; throw x; }", "catch (x) { watching = false; throw x; }"]] },
  { id: "soonAlwaysStops", check: "rWatchInStop", reason: /from inside the stop post goes on/, edits: [["if (!turning) pass(); } catch (x) { if (!due) watching = false; throw x; }", "if (!turning) pass(); } catch (x) { watching = false; throw x; }"]] },
  { id: "wokeSubFirst", check: "cutPassCall", reason: /cut at sub\(\): no job after watch\(\)/, edits: [["    var mine = wv === h;                  // else the wait of a memory that was replaced\n    if (mine) { wv = null; used = 0; }\n    try { Atomics.sub(h, 96, 1); if (mine) pass(); }", "    var mine = wv === h;\n    try { Atomics.sub(h, 96, 1); if (mine) { wv = null; used = 0; pass(); } }"]] },
  { id: "alandNoCatch", check: "cutTurn", reason: /says watching while it stands still @ \d+ queue\(\) \(run \w+, no MessageChannel\)/, edits: [["used = 0; try { queue(); } catch (x) { watching = false; throw x; } }", "used = 0; queue(); }"]] },
  { id: "endGoodbyePlain", check: "keptNoBehindCutLeave", reason: /hears a refusal/, edits: [["    try { leave(); } finally { if (m !== null && m.w > w) missed = m; }\n    if (missed !== null) again();         // of a later join: it is refused, and main has to hear that\n", "    leave();\n    if (m !== null && m.w > w) onGen(m);\n"]] },
  { id: "olderGenTaken", check: "olderGenBehindKept", reason: /memory is not forgotten/, edits: [["    if (missed !== null && (d.w | 0) === d.w && d.w >= 1 && d.w < missed.w) return;\n", ""]] },
  { id: "takeAgainKeeps", check: "noFromOwnPost", reason: /the refusals sent/, edits: [["  function again() {\n    var d = missed;\n    missed = null;                        // a drain() or watch() inside the post() in there must not take it again\n    try { adopt(d); } catch (x) { if (missed === null && !gone) missed = d; throw x; }\n  }\n", "  function again() { var d = missed; adopt(d); if (missed === d) missed = null; }\n"]] },
  { id: "refusalHeldInPost", check: "noFromOwnPost", reason: /the refusals sent/, edits: [["finally { unsaid = why; ctx.post(", "finally { missed = d; unsaid = why; ctx.post("]] },
  { id: "unsaidInRepeat", check: "noFromOwnPost", reason: /the refusals sent/, edits: [["why = unsaid || \"ended\";", "why = \"ended\";"]] },
  { id: "olderGenByCall", check: "twoGensCut", reason: /newer gen is lost/, edits: [["(d.w | 0) === d.w && d.w >= 1 && d.w < missed.w", "int1(d.w) && d.w < missed.w"]] },
  { id: "disposedKeepsGen", check: "disposeInOwnNo", reason: /says nothing more/, edits: [["if (missed === null && !gone) missed = d;", "if (missed === null) missed = d;"]] },
];

// A broken engine may throw later, out of a pass: that is not another test's failure.
function catching() {
  const kinds = ["unhandledRejection", "uncaughtException"];
  const saved = kinds.map((k) => process.listeners(k));
  kinds.forEach((k) => { process.removeAllListeners(k); process.on(k, () => {}); });
  return () => kinds.forEach((k, i) => { process.removeAllListeners(k); saved[i].forEach((f) => process.on(k, f)); });
}

test("mutant table: unique ids, each row names a check", T, () => {
  assert.equal(new Set(MUTANTS.map((m) => m.id)).size, MUTANTS.length);
  for (const m of MUTANTS) assert.ok(typeof C[m.check] === "function", m.id + " -> " + m.check);
});

for (const m of MUTANTS) {
  test("mutant " + m.id + " is red in " + m.check, T, async () => {
    const text = m.edits.reduce((t, e) => splice(t, e[0], e[1]), SRC);
    const M = loaded(text, await importText(text));
    let red = null;
    const off = catching();
    try {
      try { await C[m.check](M); } catch (e) { red = e; }
      await nap(3);
    } finally { off(); }
    assert.ok(red !== null, m.id + " stayed green in " + m.check);
    assert.match(red.message, m.reason, m.id + " is red for another reason");
  });
}
