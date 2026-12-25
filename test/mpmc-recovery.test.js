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
  scriptWorker, spyAtomics, geometry,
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

// The ring keeps the lost wake: WAITERS is faked to 0 while main pushes, so it notifies nobody. The failed
// recovery wakes all sleepers of the old memory.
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
    Atomics.store(mem, WAITERS, 0);
    const t = push(q, 4);
    Atomics.store(mem, WAITERS, 1);
    await nap(5);
    assert.equal(w2.calls.length, 0, "owed sleeper: it slept through the push");
    st.fail = Infinity;
    w1.h.terminate();
    await until(() => w2.calls.length === 1, "owed sleeper: woken by the failed recovery");
    assert.equal(w2.calls[0].ticket, t);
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

// The recovery of a failed join() comes before the foreign calls of its teardown (law 8).
C.failedJoinOrder = (M) => {
  const { q, m } = group(M, L4, 1);
  push(q, 1);
  const log = [];
  const f = fake(M);
  offRuns(f.h, () => log.push("off"));
  const sw = scriptWorker(f.side, L4);
  f.side.latePost = (type) => { if (type === "lw:mq:join") { take(sw); throw new Error("late join"); } };
  f.side.failPost = (type) => { if (type === "lw:mq:end") log.push("end"); };
  m[0].side.failPost = (type) => { if (type === "lw:mq:gen") log.push("gen"); };
  assert.throws(() => q.join(f.h), /late join/);
  assert.deepEqual(log, ["gen", "off", "off", "off", "end"], "failed join: the recovery first, then the listeners, the end last");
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
side = null;
await settle();
const left = tracker.size();
cycle(true);
side = null;
await settle();
console.log(JSON.stringify({ cycles, left, control: tracker.size() - left, kept: kept.length }));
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
  assert.equal(r.status, 0, "retention: the child failed (" + (r.error ? r.error.code : r.signal || r.status) + "): " + r.stderr.split("\n").filter((l) => l.startsWith("CHILD")).join(" "));
  const out = JSON.parse(r.stdout.trim().split("\n").pop());
  assert.equal(out.cycles, 51);
  assert.equal(out.control, 3, "retention: control, three held objects stay tracked");
  assert.equal(out.left, 0, "retention: tracker.size() after 50 deaths");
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
  owedSleeper: "6 owed: a sleeper is woken",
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
    const real = ["load", "store", "compareExchange", "notify"].map((k) => [k, Atomics[k]]);
    let published = false, r = null, threw = false;
    for (const [name, f] of real) {
      Atomics[name] = (...a) => {
        if (published) throw new RangeError("injected");
        if (name === "store" && a[1] === CELLS) published = true;
        return f.apply(Atomics, a);
      };
    }
    try { r = q.push([4], 0); } catch (e) { threw = true; } finally { for (const [name, f] of real) Atomics[name] = f; }
    assert.deepEqual([published, threw, r, q.pending], [true, false, 0, 1], "owed wake: push() returns 0");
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

test("every check has a test name", T, () => {
  assert.deepEqual(Object.keys(TESTS).sort(), Object.keys(C).sort());
});

const LIVE = loaded(SRC, NS);
for (const key of Object.keys(TESTS)) test(TESTS[key], T, () => C[key](LIVE));

// ===========================================================================
// MUTANTS. `edits` is a list of [anchor, replacement] pairs spliced into Worker.js (each anchor occurs once or
// splice() throws). The mutant must turn `check` red with a message that matches `reason`.
// ===========================================================================
const LANES = "      if (this.__lwMb !== undefined) retireLanes(this.__lwMb);\n";
const QUEUES = "      if (this.__lwMq !== undefined) retireQueues(this.__lwMq);\n";
const CANVAS = "      if (cv && cv.end) cv.end();   // last: it can throw\n";
const LIMIT = "if (most !== undefined && (lost.has(w) ? lost.get(w) : killed)) {";
const ALIVE = "if (p.alive.has(w)) {";
const TAKEN = "taken[ntaken++] = t;";
const BYTE2 = "if (cur[t & mask] === t) inRing[t & mask] = 2;";
const REOPEN1 = "if (gate !== 0) { const r = reopen(length); if (r !== 0) return r; }";
const REOPEN2 = "if (gate !== 0 && gate !== -2) r = reopen(n);";
const COPY = "v[o + k] = mine[o + k];";
const C12 = "if (tix[i] === t) { marks[i] = i32; who[i] = wid; return 2; }";
const LEFT = "try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }";
const BYRING = "inRing[s] = to === 1 ? 0 : 1;";
const SEALED = "seal();\n    // From here on";
const MUTANTS = [
  { id: "lineBeforeLanes", check: "queueOrder", reason: /after the lanes/, edits: [[QUEUES, ""], [LANES, QUEUES + LANES]] },
  { id: "lineAfterCanvas", check: "queueOrder", reason: /after the lanes|before the canvas/, edits: [[QUEUES, ""], [CANVAS, CANVAS + QUEUES]] },
  { id: "entriesClearedOnThrow", check: "queueOrder", reason: /the entry stays/, edits: [["    } finally {\n      // It threw before end() ran", "    } finally {\n      if (this.__lwMq !== undefined) this.__lwMq.clear();\n      // It threw before end() ran"]] },
  { id: "noQueueLine", check: "a1Window", reason: /W2 runs the lost job once/, edits: [[QUEUES, ""]] },
  { id: "unknownKept", check: "a1Window", reason: /W2 runs the lost job once/, edits: [[ALIVE, "if (w === 0 || p.alive.has(w)) {"]] },
  { id: "markFirst", check: "a2SameTicket", reason: /done\(\) marks the latest claim|held until done/, edits: [[C12, "if (tix[i] === t) { return 2; }"]] },
  { id: "markWriteSealed", check: "a3Sealed", reason: /is not written after its seal/, edits: [["h[TW + a] = p.who[s];", "h[TW + a] = p.who[s];\n      i32[TW + a] = -1;"]] },
  { id: "markFwdWait", check: "a4Kept", reason: /frees its slot at once/, edits: [[BYRING, "inRing[s] = 1;"]] },
  { id: "reissuedSettlesAtOnce", check: "a2SameTicket", reason: /held until done/, edits: [[BYRING, "inRing[s] = 0;"]] },
  { id: "leaveMarks", check: "a5Leave", reason: /a leaver writes no mark/, edits: [["if (tix[i] !== -1) drop(i);", "if (tix[i] !== -1) finish(i);"]] },
  { id: "leaveSilent", check: "a5Leave", reason: /after left the slot is free|before left arrives/, edits: [[LEFT, "try { }"]] },
  { id: "givenReissued", check: "a6GivenUp", reason: /two runs/, edits: [["{ p.to[s] = 3; continue; }", "{ }"]] },
  { id: "givenHeld", check: "a6GivenUp", reason: /frees its slot at once/, edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0)", "if ((inRing[s] === 1 || inRing[s] > 2) && Atomics.load(i32, TW + s * SW) >= 0)"]] },
  { id: "givenSilent", check: "a6GivenUp", reason: /reported once/, edits: [["if (!given || gate === 4) return -1;", "return -1;"]] },
  { id: "reportedAgain", check: "takeExhausted", reason: /once each/, edits: [["if (inRing[s] === 3) { inRing[s] = 4; return cur[s]; }", "if (inRing[s] === 3) { return cur[s]; }"]] },
  { id: "allocLate", check: "a7NoMemory", reason: /the old memory is not sealed/, edits: [["mem: fresh(), ", ""], [SEALED, "seal();\n    p.mem = fresh();\n    // From here on"]] },
  { id: "throwOut", check: "a7NoMemory", reason: /no memory/, edits: [["try { recover(); } catch (x) { /* it stays owed */ }", "recover();"]] },
  { id: "countEarly", check: "a8EveryStep", reason: /the counts/, edits: [["p.line[p.n++] = s; p.again++;", "p.line[p.n++] = s; p.again++; reissued++;"], ["reissued += p.again;", ""]] },
  { id: "entryKept", check: "a9Cycles", reason: /A9: registry after a death/, edits: [["      unreg(e);\n      hush(e, []);", "      hush(e, []);"]] },
  { id: "noRereadAfterSrc", check: "getterTerminates", reason: /getter: /, edits: [[REOPEN2, ""], ["const t = (use[s] << bits) | s, a = s * SW, h = i32, v = pv;", "const t = (use[s] << bits) | s, a = s * SW, h = hBefore, v = vBefore;"], ["fh = (fh + 1) & mask; nfree--;", "fh = (fh + 1) & mask; nfree--;\n      const hBefore = i32, vBefore = pv;"]] },
  { id: "noRetryAfterSrc", check: "getterOwed", reason: /getter owed: the code/, edits: [[REOPEN2, "if (gate !== 0 && gate !== -2) r = gate;"]] },
  { id: "noRetryInPush", check: "owedRetries", reason: /setup: push/, edits: [[REOPEN1, "if (gate !== 0) return gate;"]] },
  { id: "copiedFromOldSab", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [[COPY, "v[o + k] = pv[o + k];"]] },
  { id: "lengthFromOldSab", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [["const a = s * SW, o = s * PE + P0, n = mineI[a + 1];", "const a = s * SW, o = s * PE + P0, n = i32[TW + a + 1];"]] },
  { id: "noLengthInCommit", check: "overwrittenView", reason: /the original LENGTH and payload/, edits: [["h[TW + a + 1] = n;\n      h[TW + a] = p.who[s];", "h[TW + a] = p.who[s];"]] },
  { id: "noOwnerInCommit", check: "threeGenerations", reason: /is kept, never re-issued/, edits: [["h[TW + a] = p.who[s];", ""]] },
  { id: "takenListLost", check: "throwAfterSeal", reason: /none missing, none twice/, edits: [["const recover = () => {\n    const old = i32;", "const recover = () => {\n    ntaken = 0;\n    const old = i32;"]] },
  { id: "takenNotWritten", check: "newRing", reason: /new ring .*(order|ENQ)/, edits: [[TAKEN, ""]] },
  { id: "takenNotMarked", check: "newRing", reason: /new ring .*(order|seq|DEQ)/, edits: [[BYTE2, ""]] },
  { id: "takenListNotEmptied", check: "secondRecovery", reason: /no job twice/, edits: [["nheld = 0; ntaken = 0;", "nheld = 0;"]] },
  { id: "heldNotEmptied", check: "owedSettle", reason: /owed settle: pending, held, reissued/, edits: [["nheld = 0; ntaken = 0;", "ntaken = 0;"]] },
  { id: "reissuesReversed", check: "newRing", reason: /new ring .*order/, edits: [["for (let s = 0; s < cap; s++) {\n      if (cur[s] === -1 || inRing[s] > 1) continue;", "for (let s = cap - 1; s >= 0; s--) {\n      if (cur[s] === -1 || inRing[s] > 1) continue;"]] },
  { id: "newSeqUnpublished", check: "newRing", reason: /new ring .*seq/, edits: [["h[160 + 2 * i] = i + 1;", "h[160 + 2 * i] = i;"]] },
  { id: "noReissuedCount", check: "a1Window", reason: /A1: reissued/, edits: [["reissued += p.again;", ""]] },
  { id: "causeAlwaysKilled", check: "limitCauses", reason: /leave|per id|only leaves/, edits: [[LIMIT, "if (most !== undefined && killed) {"]] },
  { id: "causeOnlyById", check: "limitCauses", reason: /owner 0 with a terminate/, edits: [[LIMIT, "if (most !== undefined && lost.get(w)) {"]] },
  { id: "everyCauseCounts", check: "limitCauses", reason: /a leave does not count/, edits: [[LIMIT, "if (most !== undefined) {"]] },
  { id: "allowancePerSlot", check: "limitPerTicket", reason: /starts at 0|two re-issues/, edits: [["(spentOn[s] === cur[s] ? spent[s] : 0)", "spent[s]"]] },
  { id: "countNotReset", check: "limitPerTicket", reason: /starts at 0|two re-issues/, edits: [["if (spentOn[s] !== cur[s]) { spentOn[s] = cur[s]; spent[s] = 0; }", "if (spentOn[s] !== cur[s]) { spentOn[s] = cur[s]; }"]] },
  { id: "badLimitAccepted", check: "limitValues", reason: /bad value|Missing expected exception/, edits: [["if (most !== undefined && (!Number.isInteger(most) || most < 0)) {", "if (false) {"]] },
  { id: "noToFirstGenRecovers", check: "lossNo", reason: /no recovery/, edits: [["if (m.n < 2) { m.w = 0; return; }", ""]] },
  { id: "failedJoinIgnored", check: "lossFailedJoin", reason: /runs on another worker/, edits: [["if (ks.length !== 0 && gate !== 4) { gate = -1; retry(); }", ""]] },
  { id: "leftMemberKept", check: "lossMembers", reason: /hello search/, edits: [["e.ks.splice(e.ks.indexOf(m), 1);", ""]] },
  { id: "retiredNotFirst", check: "owedCodes", reason: /retired comes first/, edits: [["if (gate === 4) return 4;\n    if (n !== undefined", "if (n !== undefined"]] },
  { id: "retryBeforeLength", check: "owedCodes", reason: /does not retry/, edits: [["if (n !== undefined && (typeof n !== \"number\" || (n >>> 0) !== n || n > words)) return 3;\n    if (gate === -2)", "retry();\n    if (n !== undefined && (typeof n !== \"number\" || (n >>> 0) !== n || n > words)) return 3;\n    if (gate === -2)"]] },
  { id: "joinDoesNotRetry", check: "owedJoin", reason: /the retry's error|Missing expected exception/, edits: [["while (gate === -1) recover();", ""]] },
  { id: "noRouse", check: "owedSleeper", reason: /woken by the failed recovery/, edits: [["try { rouse(old); }", "try { }"]] },
  { id: "disposeKeepsDead", check: "owedDispose", reason: /the waiting entries go too/, edits: [["old.forEach(unreg);", ""]] },
  { id: "helloIgnoredWhileOwed", check: "owedHello", reason: /the old memory/, edits: [["if (e.gone || !d || d.id !== id || typeof d.k", "if (gate === -1 || e.gone || !d || d.id !== id || typeof d.k"]] },
  { id: "noBusy", check: "nestedPost", reason: /never an older generation after a newer one/, edits: [["if (m.busy) return;", ""]] },
  { id: "thrownPostCounted", check: "genPostThrows", reason: /not counted/, edits: [["catch (x) { if (gen === g) { m.on = false; break; } }", "catch (x) { if (gen === g) break; }"]] },
  { id: "joinDoesNotServe", check: "genPostThrows", reason: /repeated by the next join/, edits: [["if (gate !== -1) { bury(); serve(); }\n      while", "while"]] },
  { id: "survivorsNotServed", check: "a4Kept", reason: /a recovery/, edits: [["ks[j].on = false", "ks[j].on = true"]] },
  { id: "wokeSubtractsInUse", check: "lateWaker", reason: /WAITERS of both memories/, edits: [["Atomics.sub(h, 96, 1);\n    if (wv !== h) return;", "Atomics.sub(i32 || h, 96, 1);\n    if (wv !== h) return;"]] },
  { id: "noSealInRecovery", check: "stillRunning", reason: /nothing left in the sealed ring/, edits: [[SEALED, "// From here on"]] },
  { id: "oldMemoryKept", check: "retention", reason: /tracker\.size\(\) after 50/, edits: [["gen = f.gen; sab = f.sab;", "(globalThis.__kept || (globalThis.__kept = [])).push(sab);\n    gen = f.gen; sab = f.sab;"]] },
  { id: "commitOpens", check: "owedPostAlways", reason: /one attempt per push/, edits: [["gate = -2;\n    // The commit is over", "gate = 0;\n    // The commit is over"]] },
  { id: "roundNotLooking", check: "owedPostOnce", reason: /posts gen exactly once more/, edits: [["if (ks[j].w !== 0 && (!ks[j].on || ks[j].busy)) return;", ";"]] },
  { id: "busyNotOwed", check: "owedPostUnderWay", reason: /still owed/, edits: [["(!ks[j].on || ks[j].busy)", "(!ks[j].on)"]] },
  { id: "roundsNest", check: "owedPostNestedBroken", reason: /one attempt per member/, edits: [["if (outer === g) return;", ""]] },
  { id: "owedIsFull", check: "owedPostAlways", reason: /every push is accepted/, edits: [["return gate === 4 ? 4 : gate === -1 ? 1 : 0;", "return gate === 4 ? 4 : gate !== 0 ? 1 : 0;"]] },
  { id: "noRoundInPush", check: "owedPostCodes", reason: /one attempt per push/, edits: [["if (gate === -2) { try { serve(); } catch (x) { /* the next push() tries again */ } } else retry();", "if (gate !== -2) retry();"]] },
  { id: "roundKept", check: "owedPostCutShort", reason: /all of them get it by pushes alone|the others have it/, edits: [["} finally { round = outer; }", "} finally { }"]] },
  { id: "secondRoundAfterSrc", check: "owedPostAlways", reason: /one attempt per push/, edits: [[REOPEN2, "if (gate !== 0) r = reopen(n);"]] },
  { id: "offThrowStops", check: "offThrows", reason: /every listener and the entry are gone/, edits: [["try { f(); } catch (x) { errs.push(x); }", "f();"]] },
  { id: "burialGoesOnOwed", check: "offFailsRecovery", reason: /off\(\) fails a recovery: (registry|listeners)/, edits: [["while (gate !== -1 && dead.length !== 0)", "while (dead.length !== 0)"]] },
  { id: "joinNotCheckedAgain", check: "joinChecksAgain", reason: /inside the retry is seen/, edits: [["      joinable(handle, false);\n", ""]] },
  { id: "aliveCountsLost", check: "zeroOwnerAfterNo", reason: /nobody has it/, edits: [["if (m.w !== 0) p.alive.add(m.w);", "p.alive.add(m.w);"]] },
  { id: "countAfterPost", check: "noInsidePost", reason: /its job goes on/, edits: [["      if (m.n < 2) m.n++;\n", ""], ["sab: sab }); } catch (x)", "sab: sab }); if (m.n < 2) m.n++; } catch (x)"]] },
  { id: "thrownAttemptUncounted", check: "noAfterThrownPost", reason: /it counts as sent/, edits: [["{ m.on = false; break; }", "{ m.on = false; if (m.n > 0) m.n--; break; }"]] },
  { id: "disposeInRetry", check: "disposeInRetry", reason: /inside a post of the retry/, edits: [["return gate === 4 ? 4 : gate === -1 ? 1 : 0;", "return gate === -1 ? 1 : 0;"]] },
  { id: "disposeKeepsDeadListeners", check: "disposeDeadListeners", reason: /dispose\(\) takes them off/, edits: [["old.concat(all).forEach((e) => { hush(e, errs); });", "all.forEach((e) => { hush(e, errs); });"]] },
  { id: "joinFailAsKilled", check: "failedJoinCause", reason: /it does not count/, edits: [["ks.push(m.k); lost.set(m.w, false); m.w = 0;", "ks.push(m.k); lost.set(m.w, true); m.w = 0;"]] },
  { id: "joinFailTellFirst", check: "failedJoinOrder", reason: /the recovery first/, edits: [["        if (ks.length !== 0 && gate !== 4) { gate = -1; retry(); }\n        hush(e, errs);\n        tell(e, ks, errs);", "        hush(e, errs);\n        tell(e, ks, errs);\n        if (ks.length !== 0 && gate !== 4) { gate = -1; retry(); }"]] },
  { id: "killedLastWins", check: "killedThenLeft", reason: /still among the losses/, edits: [["if (by) killed = true;", "killed = by;"]] },
  { id: "lostNeverCleared", check: "causesCleared", reason: /only a leave/, edits: [["    lost = p.lost;\n", ""]] },
  { id: "noAsKilled", check: "noIsALeave", reason: /a no is a leave/, edits: [["if (m.n < 2) { m.w = 0; return; }\n    lose(m, false);", "if (m.n < 2) { m.w = 0; return; }\n    lose(m, true);"]] },
  { id: "registryUncounted", check: "registryBound", reason: /belongs to the next one/, edits: [["reg.forEach(function (end) { if (left-- > 0) end(); });", "reg.forEach(function (end) { end(); });"]] },
  { id: "owedSettleHeld", check: "owedSettleSlot", reason: /taken-back job is free/, edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0)", "if ((inRing[s] === 1 || inRing[s] === 2) && Atomics.load(i32, TW + s * SW) >= 0)"]] },
  { id: "spentInPlan", check: "failedAttemptAllowance", reason: /uses up no allowance/, edits: [["        spent[s]++;\n      }", "      }"], ["        p.to[s] = 4;\n", "        p.to[s] = 4;\n        if (spentOn[s] !== cur[s]) { spentOn[s] = cur[s]; spent[s] = 0; }\n        spent[s]++;\n"]] },
  { id: "sendToGone", check: "nothingToRefused", reason: /an end that refused/, edits: [["while (!m.on && m.w !== 0 && !e.gone) {", "while (!m.on && !e.gone) {"]] },
  { id: "postsBeforeOffs", check: "postsLast", reason: /the last step/, edits: [["try { bury(); } finally { serve(); }", "try { serve(); } finally { bury(); }"]] },
  { id: "earlyAnyRegistry", check: "refusedJoinNoRetry", reason: /no retry/, edits: [["!(early && dead.some((x) => x.h === handle))", "!early"]] },
  { id: "killSwallows", check: "stackDepths", reason: /stack, depth \d+: the survivor/, edits: [["if (!e.gone) throw x;", ""]] },
  { id: "helloHeardFirst", check: "leftInsideOn", reason: /is not counted/, edits: [["hear(e, \"lw:mq:left\", onLeft);", "hear(e, \"lw:mq:hello\", onHello);"], ["hear(e, \"lw:mq:hello\", onHello);\n        handle.post", "hear(e, \"lw:mq:left\", onLeft);\n        handle.post"]] },
  { id: "deadBeforeSplice", check: "killWhole", reason: /the entry waits for the second terminate/, edits: [["        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length] = e;                // no call behind the splice: all of it or nothing\n", "        dead.push(e);\n        ends.splice(ends.indexOf(e), 1);\n"]] },
  { id: "goneBeforeSplice", check: "killWhole", reason: /terminate\(\) throws, the entry was not taken out/, edits: [["        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length]", "        e.gone = true;\n        ends.splice(ends.indexOf(e), 1);\n        dead[dead.length]"]] },
  { id: "noLast", check: "noInsideOn", reason: /no inside on\(\): it is heard/, edits: [["        hear(e, \"lw:mq:no\", onNo);\n", ""], ["        hear(e, \"lw:mq:hello\", onHello);\n", "        hear(e, \"lw:mq:hello\", onHello);\n        hear(e, \"lw:mq:no\", onNo);\n"]] },
  { id: "noReissue", check: "threads", reason: /threads: /, edits: [["p.line[p.n++] = s; p.again++;", ""]] },
  { id: "buryOnce", check: "buryAll", reason: /bury all: both dead entries/, edits: [["while (gate !== -1 && dead.length !== 0) {", "if (gate !== -1 && dead.length !== 0) {"]] },
  { id: "hushPopLate", check: "offNested", reason: /at most once/, edits: [["const f = e.off.pop(); try { f(); } catch (x) { errs.push(x); }", "const f = e.off[e.off.length - 1]; try { f(); } catch (x) { errs.push(x); } e.off.pop();"]] },
  { id: "buryAsBefore", check: "buryCutInside", reason: /out of the registry/, edits: [["    while (gate !== -1 && dead.length !== 0) {\n      const e = dead[dead.length - 1];\n      unreg(e);\n      hush(e, []);\n      if (dead[dead.length - 1] === e) dead.length--;\n    }", "    dead.forEach(unreg);\n    while (gate !== -1 && dead.length !== 0) hush(dead.pop(), []);"]] },
  { id: "buryPopFirst", check: "buryCutAtUnreg", reason: /can join again/, edits: [["const e = dead[dead.length - 1];", "const e = dead.pop();"], ["      if (dead[dead.length - 1] === e) dead.length--;\n", ""]] },
  { id: "deadNotShortened", check: "burialEnds", reason: /burial ends/, edits: [["      if (dead[dead.length - 1] === e) dead.length--;\n", ""]] },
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
