// test/mpmc-fallback.test.js -- mpmc() without shared memory, mode "transfer". Written from the contract of the
// fallback (assertions A1 to A12), not from the implementation: every expected value is written out next to the
// case. Each check is a function of a loaded engine { lib, end, text }, so that a mutant can be run through it
// (the mutants file imports C and loaded; the tests are registered only when this file is the one run).
//
// The wire: main is the real queue on a real WorkerHandle whose Worker is made here. A post is stored (cloned at
// the time of the post) and delivered only when a check says so, one message at a time.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, realpathSync, writeFileSync, openSync, closeSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { xorshift32 } from "./torture/harness.mjs";   // also: cheap Blob / URL mocks for spawn()
import { importText, splice } from "./torture/parity-trace.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, "..");
const SRC = readFileSync(join(ROOT, "Worker.js"), "utf8");
const NS = await import("../Worker.js");
const ERR = (e) => e instanceof Error && e.message.startsWith("lite-worker: mpmc");
const INJECTED = "injected";

// --- loading ------------------------------------------------------------------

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

// --- the wire -----------------------------------------------------------------

const micro = async () => { await null; await null; await null; };

// clone: false = a transport that passes objects by reference. sync: true = it delivers inside post().
function mkNet(M, layout, options, { clone = true, sync = false } = {}) {
  const q = M.lib.mpmc(layout, Object.assign({ mode: "transfer" }, options));
  const N = { M, q, layout, id: (options && options.id) || 0, clone, sync, threads: [], log: [],
    failMain: null, lateMain: null, failEnd: null };
  return N;
}

// A new thread under th.h: fresh queues, a fresh ctx.
function boot(N, th) {
  const subs = new Map();
  const box = { got: [], at: 0, sent: [], seen: 0, dead: false, w: null };
  const copy = (d) => (N.clone ? structuredClone(d) : d);
  th.box = box; th.subs = subs; th.ack = 0;
  const keep = globalThis.Worker;
  globalThis.Worker = class {
    constructor() {
      this.onmessage = null;
      box.w = this;
      this.postMessage = (tx, transfer) => {
        if (box.dead) return;
        const type = tx.t, raw = tx.d;
        if (N.failMain && N.failMain(th, type, raw)) throw new Error(INJECTED);
        const msg = { type, d: copy(raw), raw, transfer };
        // A post() that throws has delivered nothing (AM2): no call behind the record, or the stack could end there.
        if (type === "lw:mq:job") N.log[N.log.length] = { th, d: msg.d };
        box.got[box.got.length] = msg;
        if (N.sync) down(th);
        if (N.lateMain && N.lateMain(th, type, raw)) throw new Error(INJECTED);
      };
      this.terminate = () => { box.dead = true; };
    }
  };
  try { th.h.spawn(); } finally { globalThis.Worker = keep; }
  th.ctx = {
    post(type, data) {
      if (box.dead) return;
      if (N.failEnd && N.failEnd(th, type, data)) throw new Error(INJECTED);
      box.sent[box.sent.length] = { type, d: copy(data) };
      if (N.sync) up(th);
    },
    on(type, fn) {
      let s = subs.get(type);
      if (!s) subs.set(type, s = new Set());
      s.add(fn);
      return () => { s.delete(fn); };
    },
  };
  return th;
}
function thread(N, name) {
  const th = { N, name: name || "w" + N.threads.length, h: N.M.lib.defineWorker(() => {}), k: 0, w: 0, end: null, calls: [] };
  N.threads.push(th);
  return boot(N, th);
}
// One message main -> worker / worker -> main. False: there is none.
function down(th) {
  const box = th.box;
  if (box.dead || box.at >= box.got.length) return false;
  const m = box.got[box.at++];
  const s = th.subs.get(m.type);
  if (s) Array.from(s).forEach((f) => f(m.d));
  return true;
}
function up(th) {
  const box = th.box;
  if (box.dead || box.seen >= box.sent.length) return false;
  const m = box.sent[box.seen++];
  if (box.w.onmessage) box.w.onmessage({ data: { t: m.type, i: 0, d: m.d } });
  return true;
}
// Everything, one message at a time, microtasks between, until the wire is quiet.
async function pump(N) {
  for (let n = 0; n < 10000; n++) {
    await micro();
    if (!N.threads.some((th) => down(th) || up(th))) return;
  }
  assert.fail("pump: the wire never gets quiet");
}

// A real worker's end on a thread.
function addEnd(th, { inflight = 1, onJob = null, watch = false, options = {}, layout = th.N.layout } = {}) {
  const calls = th.calls;
  const rec = (view, offset, length, ticket) => {
    const c = { view, offset, length, ticket, value: view[offset] };
    calls.push(c);
    return onJob ? onJob(c, calls.length) : undefined;
  };
  th.end = th.N.M.end(th.ctx, layout, Object.assign({ inflight, onJob: rec }, th.N.id ? { id: th.N.id } : {}, options));
  if (watch) assert.equal(th.end.watch(), true, "setup: watch()");
  return th.end;
}
// A thread with a real end, joined. The wire is pumped: attached, and wanting when it watches.
async function real(N, opts) {
  const th = thread(N);
  addEnd(th, opts);
  N.q.join(th.h);
  await pump(N);
  assert.equal(th.end.attached, true, "setup: a real end is attached");
  return th;
}

// A scripted end (main alone): it says what the check says, and keeps what main posted.
function say(th, type, data) {
  const box = th.box;
  if (box.w.onmessage) box.w.onmessage({ data: { t: type, i: 0, d: data } });
}
const posted = (th, type) => th.box.got.filter((m) => m.type === "lw:mq:" + type);
const sentBy = (th, type) => th.box.sent.filter((m) => m.type === "lw:mq:" + type);
const jobs = (th) => posted(th, "job").map((m) => m.d);
const msg = (th, type, extra) => say(th, "lw:mq:" + type, Object.assign({ id: th.N.id, k: th.k, w: th.w }, extra));
function hello(th, k = 1) {
  th.k = k;
  say(th, "lw:mq:hello", { id: th.N.id, k });
  const g = posted(th, "gen").filter((m) => m.d.k === k).pop();
  th.w = g ? g.d.w : 0;
}
function script(N, { want = 1, k = 1, name } = {}) {
  const th = thread(N, name);
  N.q.join(th.h);
  hello(th, k);
  assert.ok(th.w >= 1, "setup: a scripted end got a gen");
  if (want) msg(th, "want", { n: want });
  return th;
}
function push(N, v) {
  assert.equal(N.q.push([v], 0), 0, "setup: push(" + v + ")");
  return N.q.ticket;
}
// Free slots: push until FULL.
function room(q) {
  let n = 0, r = 0;
  while ((r = q.push([0], 0)) === 0 && n < 70000) n++;
  assert.equal(r, 1, "room: the queue ends at FULL");
  return n;
}
const listening = (h) => { let n = 0; h._h.forEach((s) => { n += s.size; }); return n; };
const regSize = (h) => (h.__lwMq === undefined ? 0 : h.__lwMq.size);
const values = (th) => th.calls.map((c) => c.value);
const L4 = { capacity: 4, words: 1 };
const L8 = { capacity: 8, words: 1 };

// A broken engine, or an injected fault, may throw later, out of a pass: it is kept, not another test's failure.
function catching(out) {
  const kinds = ["unhandledRejection", "uncaughtException"];
  const saved = kinds.map((k) => process.listeners(k));
  kinds.forEach((k) => { process.removeAllListeners(k); process.on(k, (e) => { out.push(e); }); });
  return () => kinds.forEach((k, i) => { process.removeAllListeners(k); saved[i].forEach((f) => process.on(k, f)); });
}

const C = {};

// ===========================================================================
// A1 places: main counts them
// ===========================================================================
C.a1Rewatch = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true }), w1 = await real(N, { watch: true });
  push(N, 10);
  assert.equal(jobs(w0).length, 1, "a1: J0 is on its way to W0");
  w0.end.unwatch(); w0.end.watch();
  while (up(w0)) { /* stop, want */ }
  push(N, 11);
  assert.equal(jobs(w0).length, 1, "a1: W0 never has more than 1 out after unwatch and watch");
  assert.deepEqual(jobs(w1).map((d) => d.p[0]), [11], "a1: J1 goes to W1");
  await pump(N);
  assert.deepEqual([values(w0), values(w1)], [[10], [11]], "a1: one run each");
};

C.a1StaleDone = (M) => {
  const N = mkNet(M, L4);
  const a = script(N);
  const t0 = push(N, 10);
  const old = a.w;
  a.h.terminate();
  boot(N, a);
  N.q.join(a.h);
  hello(a, 1);
  assert.ok(a.w >= 1 && a.w !== old, "stale: a new worker id");
  msg(a, "want", { n: 1 });
  assert.deepEqual(jobs(a).map((d) => d.t), [t0], "stale: J0 goes to the rejoined end");
  msg(a, "done", { w: old, n: 1 });
  msg(a, "back", { w: old, t: t0 });
  push(N, 11);
  assert.equal(jobs(a).length, 1, "stale: a done with a lost id frees no place");
};

C.a1Back = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  push(N, 10);
  w0.end.unwatch();
  await pump(N);
  assert.equal(w0.calls.length, 0, "back: an unwatched end runs nothing");
  assert.equal(sentBy(w0, "back").length, 1, "back: the arriving job is handed back");
  w0.end.watch();
  await pump(N);
  assert.deepEqual(values(w0), [10], "back: J0 is posted again after back");
  assert.equal(jobs(w0).length, 2, "back: posted twice in all");
};

C.a1DoneUnwatched = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, onJob: (c, n) => n === 1 ? true : undefined });
  const t0 = push(N, 10);
  await pump(N);
  w0.end.unwatch();
  w0.end.done(t0);
  await pump(N);
  push(N, 11);
  await pump(N);
  w0.end.watch();
  await pump(N);
  assert.deepEqual(values(w0), [10, 11], "done unwatched: the place is free for J1");
};

// Fewest out wins; on a tie the one that joined first (not the one that said want first).
C.a1Choice = (M) => {
  const N = mkNet(M, { capacity: 16, words: 1 });
  const [a, b, c] = ["a", "b", "c"].map((name) => script(N, { want: 0, name }));
  [c, b, a].forEach((th) => msg(th, "want", { n: 2 }));
  const order = () => N.log.map((x) => x.th.name).join("");
  for (let i = 0; i < 6; i++) push(N, i);
  assert.equal(order(), "abcabc", "choice: fewest out, ties to the first that joined");
  msg(b, "done", { n: 1 }); push(N, 6);
  assert.equal(order(), "abcabcb", "choice: the one with the fewest out");
  msg(a, "done", { n: 2 }); msg(c, "done", { n: 1 });
  push(N, 7); push(N, 8); push(N, 9);
  assert.equal(order(), "abcabcbaac", "choice: a tie after dones goes to the first that joined");
};

C.a1Inflight = async (M) => {
  const N = mkNet(M, L8);
  const w0 = await real(N, { watch: true, inflight: 3, onJob: () => true });
  for (let i = 0; i < 5; i++) push(N, i);
  assert.equal(jobs(w0).length, 3, "inflight 3: three out, not four");
  await pump(N);
  assert.deepEqual(values(w0), [0, 1, 2], "inflight 3: three run");
};

// want carries `inflight`, the constant, also from an end that holds a job.
C.a1WantConstant = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, inflight: 2, onJob: () => true });
  push(N, 0);
  await pump(N);
  w0.end.unwatch(); w0.end.watch();
  await pump(N);
  assert.deepEqual(sentBy(w0, "want").map((m) => m.d.n), [2, 2], "want: n is inflight, also while a job is held");
  push(N, 1);
  assert.equal(jobs(w0).length, 2, "want: the second place is still there");
};

// ===========================================================================
// A2 nothing lost
// ===========================================================================
C.a2Terminate = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, onJob: () => true }), w1 = await real(N, { watch: true });
  const t0 = push(N, 10);
  await pump(N);
  assert.deepEqual(values(w0), [10], "terminate: J0 runs on W0");
  w0.h.terminate();
  assert.deepEqual(jobs(w1).map((d) => [d.t, d.p[0]]), [[t0, 10]], "terminate: J0 is posted to W1 before terminate() returns");
  assert.equal(N.q.reissued, 1, "terminate: reissued");
  await pump(N);
  assert.deepEqual(values(w1), [10], "terminate: W1 runs it");
  assert.equal(N.q.settle(t0), true, "terminate: settled");
  assert.equal(N.q.settle(t0), false, "terminate: once");
  assert.equal(N.q.pending, 0, "terminate: pending");
};

C.a2DoneCleared = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true }), w1 = await real(N, { watch: true });
  const t0 = push(N, 10);
  await pump(N);
  assert.equal(sentBy(w0, "done").length, 1, "done cleared: done arrived, no result");
  w0.h.terminate();
  await pump(N);
  assert.deepEqual(w1.calls.map((c) => c.ticket), [t0], "done cleared: a finished, unsettled job is re-issued");
  assert.equal(N.q.reissued, 1, "done cleared: reissued");
};

C.a2Unwatch = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true }), w1 = await real(N, { watch: true });
  push(N, 10);
  assert.equal(down(w0), true, "unwatch keeps: the job arrives");
  w0.end.unwatch();                                    // before the queued pass: the job is in the inbox
  await pump(N);
  assert.deepEqual([values(w0), values(w1)], [[], [10]], "unwatch keeps: W1 runs the job of the inbox");
};

C.a2LateJob = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true }), w1 = await real(N, { watch: true });
  push(N, 10);
  w0.end.unwatch();                                    // the job is still on its way
  await pump(N);
  assert.deepEqual([values(w0), values(w1)], [[], [10]], "late job: W1 runs a job that arrives after unwatch()");
};

C.a2LeaveRunning = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, onJob: () => true }), w1 = await real(N, { watch: true });
  const t0 = push(N, 10);
  await pump(N);
  w0.end.dispose();
  await pump(N);
  assert.deepEqual(values(w1), [10], "leave: W1 runs the job of a leaver");
  assert.equal(N.q.reissued, 1, "leave: reissued");
  assert.equal(N.q.settle(t0), true, "leave: settled");
  assert.equal(N.q.pending, 0, "leave: pending");
};

C.a2Throw = async (M) => {
  const N = mkNet(M, L8);
  const boom = (c, n) => { if (n === 1) throw new Error("boom"); };
  const w0 = await real(N, { inflight: 3, onJob: boom });
  assert.equal(w0.end.drain(), 0, "throw: the first drain says want");
  await pump(N);
  for (let i = 0; i < 3; i++) push(N, i);
  await pump(N);
  const w1 = await real(N, { watch: true, inflight: 2 });
  assert.throws(() => w0.end.drain(), /boom/, "throw: the handler's error reaches the caller");
  await pump(N);
  assert.deepEqual(values(w1), [1, 2], "throw: W1 runs the jobs of the inbox, in order");
  assert.equal(w0.end.drain(), 1, "throw: the thrown job comes again to W0");
  assert.deepEqual(values(w0), [0, 0], "throw: the same job");
  assert.equal(w0.calls[1].view, w0.calls[0].view, "throw: from the same array");
  assert.equal(N.q.reissued, 0, "throw: a throw is no loss");
};

// A transport that passes objects by reference: what a handler writes must not reach the next run.
C.a2Payload = async (M) => {
  const N = mkNet(M, L4, undefined, { clone: false });
  const w0 = await real(N, { onJob: (c) => { c.view[c.offset] = 999; return true; } });
  w0.end.drain();
  await pump(N);
  push(N, 41);
  await pump(N);
  assert.equal(w0.end.drain(), 1, "payload: W0 runs it");
  w0.h.terminate();
  const w1 = await real(N, {});
  w1.end.drain();
  await pump(N);
  assert.equal(w1.end.drain(), 1, "payload: W1 runs the re-issue");
  assert.deepEqual(values(w1), [41], "payload: as pushed, though the first handler overwrote its view");
};

// p: a typed array of exactly n elements with a buffer of its own, fresh for every post, not transferred.
C.a2FreshArrays = (M) => {
  for (const [type, Ctor, elt] of [["i32", Int32Array, 4], ["f64", Float64Array, 8]]) {
    const N = mkNet(M, { capacity: 8, words: 4, type });
    const a = script(N, { want: 8 });
    for (const n of [0, 1, 4]) assert.equal(N.q.push([0, 7, 8, 9, 10], 1, n), 0, "fresh: push");
    const sent = posted(a, "job");
    assert.equal(sent.length, 3, "fresh: three posts");
    sent.forEach((m, i) => {
      const n = [0, 1, 4][i], p = m.raw.p, at = "fresh " + type + " n=" + n + ": ";
      assert.ok(p instanceof Ctor, at + "the type");
      assert.deepEqual(Array.from(p), [7, 8, 9, 10].slice(0, n), at + "exactly n elements");
      assert.equal(p.buffer.byteLength, n * elt, at + "buffer.byteLength");
      assert.equal(m.raw.n, n, at + "n");
      assert.ok(m.transfer === undefined || m.transfer.length === 0, at + "not transferred");
    });
    assert.equal(new Set(sent.map((m) => m.raw.p.buffer)).size, 3, "fresh: a buffer of its own each");
    const t = sent[2].raw.t;
    msg(a, "back", { t });
    const again = posted(a, "job").filter((m) => m.raw.t === t);
    assert.equal(again.length, 2, "fresh: posted again");
    assert.notEqual(again[1].raw.p.buffer, again[0].raw.p.buffer, "fresh: a new array for the next post");
  }
};

// ===========================================================================
// A3 capacity and the queue
// ===========================================================================
C.a3Full = (M) => {
  const N = mkNet(M, L8), t = [];
  for (let i = 0; i < 8; i++) {
    assert.equal(N.q.push([i], 0), 0, "full: 8 are accepted with no worker");
    t.push(N.q.ticket);
  }
  assert.equal(N.q.push([8], 0), 1, "full: the 9th is FULL with no worker");
  for (let i = 0; i < 3; i++) assert.equal(N.q.settle(t[i]), true, "full: settle a queued job");
  assert.equal(N.q.held, 0, "full: held");
  assert.equal(room(N.q), 3, "full: 3 more after 3 settles");
};

// Four queued jobs 10 11 12 13; the settled ones are unlinked, a job pushed after goes behind the rest.
function unlink(M, gone, rest, what) {
  const N = mkNet(M, L4), t = [];
  for (let i = 0; i < 4; i++) t.push(push(N, 10 + i));
  for (const i of gone) assert.equal(N.q.settle(t[i]), true, what + ": settle");
  push(N, 20);
  const a = script(N, { want: 4 });
  assert.deepEqual(jobs(a).map((d) => d.p[0]), rest, what + ": the queue after the unlink");
  assert.equal(N.q.pending, rest.length, what + ": pending");
}
C.a3UnlinkHead = (M) => unlink(M, [0], [11, 12, 13, 20], "unlink head");
C.a3UnlinkMiddle = (M) => unlink(M, [1], [10, 12, 13, 20], "unlink middle");
// Nothing is pushed after the settle: a new job would take the freed slot and relink it.
C.a3UnlinkTail = (M) => {
  const N = mkNet(M, L4), t = [10, 11, 12].map((v) => push(N, v));
  assert.equal(N.q.settle(t[2]), true, "unlink tail: settle");
  const a = script(N, { want: 4 });
  assert.deepEqual(jobs(a).map((d) => d.p[0]), [10, 11], "unlink tail: the settled tail is not posted");
};
C.a3UnlinkOnly = (M) => {
  const N = mkNet(M, { capacity: 2, words: 1 });
  assert.equal(N.q.settle(push(N, 1)), true);          // the only one in the queue
  push(N, 2); push(N, 3);
  const a = script(N, { want: 2 });
  assert.deepEqual(jobs(a).map((d) => d.p[0]), [2, 3], "unlink only: a new worker gets exactly those two");
};

// Capacity 2: a handed-back (queued again) job is settled late.
C.a3Requeued = (M) => {
  const N = mkNet(M, { capacity: 2, words: 1 });
  const a = script(N);
  const t0 = push(N, 1);
  msg(a, "stop");
  msg(a, "back", { t: t0 });
  assert.equal(N.q.settle(t0), true, "requeued: settle");
  push(N, 2); push(N, 3);
  assert.equal(N.q.push([4], 0), 1, "requeued: full");
  const b = script(N, { want: 2 });
  assert.deepEqual(jobs(b).map((d) => d.p[0]), [2, 3], "requeued: exactly the two new jobs");
};

// J0 kills every worker: it goes to the back, so J1 to J3 are reached after one death.
C.a3Front = (M) => {
  const N = mkNet(M, L4);
  const a = script(N);
  for (let i = 0; i < 4; i++) push(N, i);
  assert.deepEqual(jobs(a).map((d) => d.p[0]), [0], "front: J0 first");
  a.h.terminate();
  boot(N, a);
  N.q.join(a.h);
  hello(a, 1);
  msg(a, "want", { n: 1 });
  const ran = [];
  for (let i = 0; i < 3; i++) {
    const d = jobs(a)[i];
    assert.ok(d, "front: a job");
    ran.push(d.p[0]);
    if (d.p[0] === 0) break;
    N.q.settle(d.t);
    msg(a, "done", { n: 1 });
  }
  assert.deepEqual(ran, [1, 2, 3], "front: the re-issued job goes to the back");
};

// ===========================================================================
// A4 drain by hand, the handshake
// ===========================================================================
C.a4Drain = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  for (let i = 0; i < 3; i++) { assert.equal(w0.end.drain(), 0, "drain: empty"); await pump(N); }
  assert.equal(sentBy(w0, "stop").length, 0, "drain: drain() never says stop");
  assert.equal(sentBy(w0, "want").length, 1, "drain: three empty drains post 1 want");
  assert.equal(sentBy(w0, "want")[0].d.n, 1, "drain: want carries inflight");
  push(N, 10);
  assert.equal(down(w0), true, "drain: the job arrives");
  // Before anything else is delivered: an end that sends it back would get it again and again.
  assert.equal(sentBy(w0, "back").length, 0, "drain: a job for a hand-drained end is kept");
  await pump(N);
  assert.equal(w0.calls.length, 0, "drain: onJob only inside drain()");
  assert.equal(w0.end.drain(), 1, "drain: then it returns 1");
  await pump(N);
  assert.equal(sentBy(w0, "stop").length, 0, "drain: nor after a job");
  push(N, 11);
  await pump(N);
  assert.equal(w0.end.drain(), 1, "drain: a job after an empty drain is run by the next one");
};

C.a4Again = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  w0.end.drain();
  await pump(N);
  w0.end.unwatch();
  await pump(N);
  assert.equal(sentBy(w0, "stop").length, 1, "again: unwatch() of a wanting end says stop");
  w0.end.drain();
  await pump(N);
  assert.equal(sentBy(w0, "want").length, 2, "again: drain() after unwatch() says want again");
  push(N, 10);
  await pump(N);
  assert.equal(w0.end.drain(), 1, "again: and gets the job");
};

// An end that leaves before it has read its gen; the next end of the same ctx takes only the answer with its k.
C.a4Rejoin = async (M) => {
  const N = mkNet(M, L4);
  const th = thread(N);
  addEnd(th);
  N.q.join(th.h);
  assert.equal(up(th), true, "rejoin: hello");
  assert.equal(posted(th, "gen").length, 1, "rejoin: a gen is on its way");
  const old = th.end;
  old.dispose();
  addEnd(th);
  await pump(N);
  assert.equal(th.end.attached, true, "rejoin: the new end is attached");
  th.end.drain();
  await pump(N);
  push(N, 10);
  await pump(N);
  assert.equal(th.end.drain(), 1, "rejoin: the new end gets the job");
  assert.equal(N.q.workers, 1, "rejoin: one worker");
};

// An end says hello twice (its own, and the answer to join): one gen.
C.a4HelloAgain = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  assert.equal(sentBy(w0, "hello").length, 2, "hello again: the end said it twice");
  assert.equal(posted(w0, "gen").length, 1, "hello again: one gen");
  const d = posted(w0, "gen")[0].d;
  assert.deepEqual([d.id, d.k, d.g, d.mode, d.cap, d.words, d.type, d.sab], [0, 1, 0, "transfer", 4, 1, 0, undefined], "hello again: the gen");
  assert.ok(Number.isInteger(d.w) && d.w >= 1, "hello again: w");
};

// ===========================================================================
// A5 memory (each in a child process)
// ===========================================================================
const WIRE = `
import { readFileSync } from "node:fs";
const H = await import("./test/torture/harness.mjs");
ENDOF
const text = readFileSync(0, "utf8");
const lib = await import("data:text/javascript;base64," + Buffer.from(text, "utf8").toString("base64"));
const makeEnd = endOf(text);
process.on("uncaughtException", (e) => { console.error("CHILD " + e.message); process.exit(1); });
let side = null;
globalThis.Worker = class {
  constructor() {
    const subs = new Map(), w = this;
    const s = side = {
      on(t, f) { let set = subs.get(t); if (!set) subs.set(t, set = new Set()); set.add(f); return () => set.delete(f); },
      post(t, d) { if (w.onmessage) w.onmessage({ data: { t, i: 0, d } }); },
    };
    this.postMessage = (tx) => { s.job(tx.d); const set = subs.get(tx.t); if (set) for (const f of set) f(tx.d); };
    s.job = () => {};
    this.terminate = () => {};
  }
};
`;
const HEAP = WIRE + `
const q = lib.mpmc({ capacity: 4, words: 1 }, { mode: "transfer" });
const h = lib.defineWorker(() => {});
h.spawn();
const kept = [];
let ran = 0;
const end = makeEnd(side, { capacity: 4, words: 1 }, { onJob: (view) => { ran++; if (process.argv[1] === "keep") kept.push(view); } });
q.join(h);
end.drain();
const src = [1];
function op() {
  if (q.push(src, 0) !== 0) throw new Error("push");
  if (end.drain() !== 1) throw new Error("drain");
  if (!q.settle(q.ticket)) throw new Error("settle");
}
const { rep, n } = H.retention(op, { ops: 20000, warmup: 2000, stabilize: true }, { maxBytesPerOp: 8 });
console.log(JSON.stringify({ verdict: rep.verdict, n, ran }));
process.exit(0);
`;
const LEAK = WIRE + `
const layout = { capacity: 4, words: 1 };
const { tracker } = H.makeTracker();
const NOOP = function () {};
const h = lib.defineWorker(() => {});
const on = h.on.bind(h);
const held = [];
let cycles = 0, ran = 0, keep = false;
const track = (x, tag) => { tracker.track(x, NOOP, tag); if (keep) held.push(x); };
h.on = (type, fn) => { track(fn, "main listener"); return on(type, fn); };
function start(q) {
  h.spawn();
  const s = side;
  s.job = (d) => { if (d.p !== undefined) track(d.p, "job array"); };
  const end = makeEnd(s, layout, { onJob: () => { ran++; return ran % 2 === 0 ? true : undefined; } });
  q.join(h);
  end.drain();
  return end;
}
function cycle() {
  const q = lib.mpmc(layout, { mode: "transfer" });
  let end = start(q);
  for (let i = 0; i < 3; i++) if (q.push([i], 0) !== 0) throw new Error("push");
  end.drain();
  track(q, "queue"); track(end, "end");
  h.terminate();
  end = start(q);
  end.drain();
  q.settle(q.ticket);
  track(end, "end");
  q.dispose();
  h.terminate();
  cycles++;
}
for (let i = 0; i < 64; i++) cycle();
side = null;
// size() only falls: a collected object stays collected, a kept one never is. How many rounds of gc() and a turn the
// finalizers need depends on the load of the host (Node 24.15.0, 600 runs: 2, a few 3), so wait for the number and
// not for a fixed count of rounds. 40 rounds is the deadline; a real leak is still there after them.
let rounds = 0;
const until = async (n) => { let i = 0; do { await H.settle(); i++; } while (i < 6 || (i < 40 && tracker.size() > n)); rounds = Math.max(rounds, i); return tracker.size(); };
const left = await until(0);
keep = true;
cycle();
side = null;
const after = await until(left + held.length);
console.log(JSON.stringify({ cycles, left, control: after - left, held: held.length, ran, rounds }));
process.exit(0);
`;
const GONE = WIRE + `
const { tracker } = H.makeTracker();
const NOOP = function () {};
const q = lib.mpmc({ capacity: 4, words: 1 }, { mode: "transfer" });
let cycles = 0, held = null;
function cycle(keep) {
  const h = lib.defineWorker(() => {});
  tracker.track(h, NOOP, "handle");
  h.spawn();
  const end = makeEnd(side, { capacity: 4, words: 1 }, { onJob: () => true });
  q.join(h);
  end.drain();
  if (q.push([1], 0) !== 0 || end.drain() !== 1) throw new Error("the job did not run");
  if (!q.settle(q.ticket)) throw new Error("settle");
  h.terminate();
  if (keep) held = h; else cycles++;
}
for (let i = 0; i < 64; i++) cycle(false);
side = null;
const until = async (n) => { for (let i = 0; i < 6 || (i < 40 && tracker.size() > n); i++) await H.settle(); return tracker.size(); };
const left = await until(0);
cycle(true);
side = null;
const control = await until(left + 1) - left;
console.log(JSON.stringify({ cycles, left, control: held === null ? -1 : control, workers: q.workers }));
process.exit(0);
`;
const LEFT = WIRE + `
const q = lib.mpmc({ capacity: 4, words: 1 }, { mode: "transfer" });
const hear = new Map();
q.join({ on(type, fn) { hear.set(type, fn); return () => { hear.delete(type); }; }, post() {} });
const d = { id: 0, k: 0, w: 0 };
let members = 0;
function op() {
  d.k++; d.w = d.k;
  hear.get("lw:mq:hello")(d);
  if (q.workers !== 1) throw new Error("hello");
  hear.get("lw:mq:left")(d);
  if (q.workers !== 0) throw new Error("left");
  members++;
}
const { rep } = H.retention(op, { ops: 6000, warmup: 1000, stabilize: true }, { maxBytesPerOp: 8 });
console.log(JSON.stringify({ verdict: rep.verdict, members }));
process.exit(0);
`;
// The text goes in through a FILE: a piped `input` over 64 KiB hangs spawnSync now and then (LEDGER D7).
let spawnSeq = 0;
function child(M, body, flags, args = []) {
  const f = join(tmpdir(), "lw-mqf-" + process.pid + "-" + (spawnSeq++) + ".txt");
  writeFileSync(f, M.text);
  const fd = openSync(f, "r");
  let r;
  try {
    r = spawnSync(process.execPath, ["--expose-gc", ...flags, "--input-type=module", "-e", body.replace("ENDOF", () => endOf.toString()), ...args],
      { cwd: ROOT, encoding: "utf8", stdio: [fd, "pipe", "pipe"], timeout: 25000 });
  } finally { closeSync(fd); unlinkSync(f); }
  assert.equal(r.status, 0, "memory: the child failed (" + (r.error ? r.error.code : r.signal || r.status) + "): " + String(r.stderr || "").split("\n").filter((l) => l.startsWith("CHILD")).join(" "));
  return JSON.parse(r.stdout.trim().split("\n").pop());
}
const NOJIT = ["--no-opt", "--no-maglev", "--no-sparkplug"];
// Only what is alive after forced collections is judged here. Major collections are not counted: when V8 runs one is its own
// choice, also when nothing is kept, and the count of a window without a turn of the event loop is always 0.
C.a5Retention = (M) => {
  const out = child(M, HEAP, NOJIT);
  assert.ok(out.ran >= 20000, "a5: the jobs ran");
  assert.equal(out.verdict, "pass", "a5: <= 8 B kept per job");
  const bad = child(M, HEAP, NOJIT, ["keep"]);
  assert.equal(bad.verdict, "fail", "a5: control, a kept view per job must fail");
};
C.a5Tracker = (M) => {
  const out = child(M, LEAK, []);
  assert.equal(out.cycles, 65, "a5: cycles");
  assert.ok(out.control >= 3 && out.control === out.held, "a5: control, what is held stays tracked: " + out.control + " of " + out.held);
  assert.equal(out.left, 0, "a5: tracker.size() after 64 cycles (" + out.rounds + " rounds)");
};

// ===========================================================================
// A2 / A12 a loop that throws between two turns (AM6). The stack depth does not find these two, so the throw is put
// into the loop body by a text edit. Only what a caller sees is checked: any correct order of the writes passes.
// ===========================================================================
async function cutInto(M, anchor, replacement) {
  const text = splice(M.text, anchor, replacement);
  return loaded(text, await importText(text));
}
// The hook throws once, at its n-th call. fired() says whether it did.
function armCut(n) {
  let left = n;
  globalThis.__u4cut = () => { if (--left === 0) throw new RangeError(INJECTED); };
  return () => left <= 0;
}
const cutOnly = (f) => { try { f(); } catch (e) { if (e.message !== INJECTED) throw e; } };

C.a2CutForget = async (M0) => {
  const loop = "for (let s = 0; w !== 0 && s < CAP; s++) {\n";
  const M = await cutInto(M0, loop, loop + "      if (globalThis.__u4cut) globalThis.__u4cut();\n");
  let cells = 0;
  try {
    // W0 has jobs 1 to 3 (slots 0 to 2 of 4). Turn 2, 3 or 4 throws: after one, two or three jobs were looked at.
    for (const path of ["left", "no", "terminate"]) for (const most of [undefined, 1]) for (const turn of [2, 3, 4]) {
      const what = "cut forget (" + path + ", maxReissues " + most + ", turn " + turn + "): ";
      const N = mkNet(M, L4, most === undefined ? {} : { maxReissues: most }), a = script(N, { want: 4 });
      for (const v of [1, 2, 3]) push(N, v);
      assert.equal(jobs(a).length, 3, what + "setup: W0 has three jobs");
      const fired = armCut(turn);
      cutOnly(() => (path === "terminate" ? a.h.terminate() : msg(a, path, path === "no" ? { why: "ended" } : {})));
      assert.ok(fired(), what + "the injected cut fired");
      delete globalThis.__u4cut;
      push(N, 4);                                        // between the cut and the call that goes on
      assert.equal(jobs(a).length, 3, what + "no job for an end that is lost");
      a.h.terminate();                                   // goes on where the cut one stopped
      const b = script(N, { want: 4 });
      assert.deepEqual(jobs(b).map((d) => d.p[0]).sort(), [1, 2, 3, 4], what + "every job runs once on the other worker");
      assert.equal(N.q.reissued, 3, what + "reissued");
      assert.equal(N.q.takeExhausted(), -1, what + "one loss uses up no allowance of 1 twice");
      for (const d of jobs(b)) assert.equal(N.q.settle(d.t), true, what + "settles once");
      msg(b, "done", { n: 4 });
      atRest(N, what);
      cells++;
    }
  } finally { delete globalThis.__u4cut; }
  assert.equal(cells, 18, "cut forget: cells");
};

C.a2CutTake = async (M0) => {
  // The search for a free place turns once when one job is held (inflight 2).
  // step() has the same loop: the comment names the one of take().
  const M = await cutInto(M0, "for (i = 0; tix[i] !== -1;) i++;     // before",
    "for (i = 0; tix[i] !== -1;) { i++; if (globalThis.__u4cut) globalThis.__u4cut(); }     // before");
  const N = mkNet(M, L8), tickets = [], done = [];
  try {
    const x = await real(N, { inflight: 2, onJob: () => true });
    const run = async (n, what) => { await pump(N); assert.equal(x.end.drain(), n, what); await pump(N); };
    x.end.drain();
    tickets.push(push(N, 1));
    await run(1, "cut take: setup: job 1 is held");
    tickets.push(push(N, 2));
    await pump(N);
    assert.equal(N.log.length, 2, "cut take: setup: job 2 is at the end");
    const fired = armCut(1);
    cutOnly(() => x.end.drain());
    assert.ok(fired(), "cut take: the injected cut fired");
    delete globalThis.__u4cut;
    await run(1, "cut take: the job of the cut drain() runs");
    assert.deepEqual(values(x), [1, 2], "cut take: each job ran once");
    // Both places are free again: main posts two more, not three.
    for (const t of tickets) { x.end.done(t); assert.equal(N.q.settle(t), true, "cut take: settle()"); }
    await pump(N);
    for (const v of [3, 4, 5]) done.push(push(N, v));
    await pump(N);
    assert.equal(N.log.length, 4, "cut take: main counts two places");
    x.end.drain();
    await pump(N);
    assert.deepEqual(values(x), [1, 2, 3, 4], "cut take: both places of the end run a job");
  } finally { delete globalThis.__u4cut; }
};

// ===========================================================================
// A6 the mode, and no shared memory at all
// ===========================================================================
C.a6Modes = (M) => {
  const names = ["SharedArrayBuffer", "Atomics", "crossOriginIsolated"];
  const saved = names.map((n) => Object.getOwnPropertyDescriptor(globalThis, n));
  const restore = () => names.forEach((n, i) => { if (saved[i]) Object.defineProperty(globalThis, n, saved[i]); else delete globalThis[n]; });
  let cells = 0, threw = 0;
  try {
    for (const sab of [true, false]) for (const atomics of [true, false]) for (const coi of [true, false, undefined]) {
      for (const mode of [undefined, "auto", "shared", "transfer"]) {
        restore();
        if (!sab) delete globalThis.SharedArrayBuffer;
        if (!atomics) delete globalThis.Atomics;
        if (coi === undefined) delete globalThis.crossOriginIsolated;
        else Object.defineProperty(globalThis, "crossOriginIsolated", { value: coi, configurable: true });
        const can = sab && atomics && coi !== false;
        const want = mode === "transfer" ? "transfer" : can ? "shared" : mode === "shared" ? "throw" : "transfer";
        let got, q = null, message = "";
        try { q = M.lib.mpmc(L4, mode === undefined ? undefined : { mode }); got = q.mode; } catch (e) { got = "throw"; message = e.message; }
        const at = "mode " + mode + " sab " + sab + " atomics " + atomics + " isolated " + coi + ": ";
        cells++;
        assert.equal(got, want, at + "the mode");
        if (got === "throw") {
          threw++;
          assert.ok(message.startsWith("lite-worker: mpmc"), at + "the error");
          assert.doesNotMatch(message, /not (yet )?available in this version/, at + "the message no longer says transfer is missing");
        }
        if (q) q.dispose();
      }
    }
  } finally { restore(); }
  // 4 x 3 x 4 cells; "shared" throws in all but the 2 where it is possible.
  assert.deepEqual([cells, threw], [48, 10], "mode table: cells and throws");
};

C.a6NoShared = async (M) => {
  const sabD = Object.getOwnPropertyDescriptor(globalThis, "SharedArrayBuffer");
  const atD = Object.getOwnPropertyDescriptor(globalThis, "Atomics");
  let fired = 0;
  const boom = () => { fired++; throw new Error("touched shared memory"); };
  const trap = {};
  for (const n of Object.getOwnPropertyNames(Atomics)) if (typeof Atomics[n] === "function") trap[n] = boom;
  try {
    for (const absent of [false, true]) {
      if (absent) { delete globalThis.SharedArrayBuffer; delete globalThis.Atomics; }
      else {
        globalThis.SharedArrayBuffer = function SharedArrayBuffer() { boom(); };
        globalThis.Atomics = trap;
        fired = 0;
        assert.throws(() => new SharedArrayBuffer(4), /touched/, "traps: SharedArrayBuffer fires");
        assert.throws(() => Atomics.load(), /touched/, "traps: Atomics fires");
        assert.equal(fired, 2, "traps: both fired");
      }
      fired = 0;
      const N = mkNet(M, L4);
      const hand = await real(N, { onJob: () => true });
      const th = thread(N);
      addEnd(th);
      assert.equal(th.end.watch(), !absent, "no shared memory: watch() " + (absent ? "false without waitAsync" : "true"));
      N.q.join(th.h);
      await pump(N);
      // Contract 4: want is posted by the first drain() of an end that does not watch, which so returns 0.
      assert.equal(hand.end.drain(), 0, "no shared memory: the first drain() says want");
      if (absent) assert.equal(th.end.drain(), 0, "no shared memory: the first drain() says want");
      await pump(N);
      const t = push(N, 1); push(N, 2); push(N, 3);
      await pump(N);
      hand.end.drain(); th.end.drain();
      await pump(N);
      hand.end.done(t); hand.end.unwatch(); th.end.unwatch();
      await pump(N);
      assert.equal(N.q.settle(t), true, "no shared memory: settle");
      assert.equal(N.q.held, 0);
      hand.h.terminate();
      th.end.dispose();
      await pump(N);
      N.q.dispose();
      // J1 to the first joined, J2 to the other. A watching end gets J3 by its done; one drain() by hand runs J2 only.
      assert.deepEqual([values(hand), values(th)], [[1], absent ? [2] : [2, 3]], "no shared memory: jobs ran");
      assert.equal(fired, 0, "no shared memory: no SharedArrayBuffer and no Atomics call");
    }
  } finally {
    Object.defineProperty(globalThis, "SharedArrayBuffer", sabD);
    Object.defineProperty(globalThis, "Atomics", atD);
  }
};

// A scripted main: the worker's end alone.
function lone(M, options, layout = L4) {
  const subs = new Map(), posts = [], calls = [];
  const ctx = {
    post: (type, d) => { posts.push([type.slice(6), Object.assign({}, d)]); },
    on: (type, fn) => { subs.set(type, fn); return () => subs.delete(type); },
  };
  const onJob = (view, offset, length, ticket) => { calls.push({ view, offset, length, ticket }); return options && options.onJob && options.onJob(view, offset, length, ticket); };
  const end = M.end(ctx, layout, Object.assign({}, options, { onJob }));
  const send = (type, d) => { const f = subs.get("lw:mq:" + type); if (f) f(d); };
  const gen = (extra) => send("gen", Object.assign({ id: 0, k: 1, w: 5, g: 0, mode: "transfer", cap: 4, words: 1, type: 0 }, extra));
  const job = (t, extra) => send("job", Object.assign({ id: 0, k: 1, w: 5, t, n: 1, p: Int32Array.of(t) }, extra));
  const seen = (type) => posts.filter((p) => p[0] === type).map((p) => p[1]);
  return { end, ctx, subs, posts, calls, send, gen, job, seen };
}

C.a6EndRefuses = (M) => {
  const cases = [
    ["memory", { mode: undefined }], ["capacity", { cap: 8 }], ["words", { words: 2 }], ["type", { type: 1 }],
    ["capacity", { cap: 8, words: 2 }], ["gen", { w: 0 }], ["gen", { w: 1.5 }], ["gen", { w: "5" }], ["gen", { w: undefined }],
  ];
  for (const [why, extra] of cases) {
    const x = lone(M);
    x.gen(extra);
    const at = "refuse " + why + " " + JSON.stringify(extra) + ": ";
    assert.deepEqual(x.seen("no"), [{ id: 0, k: 1, why }], at + "no");
    assert.equal(x.end.attached, false, at + "attached");
    assert.equal(x.end.watch(), false, at + "the end is over");
    x.gen();
    assert.deepEqual(x.seen("no").map((d) => d.why), [why, "ended"], at + "a later gen is answered ended");
    x.end.dispose();
    assert.equal(x.posts[x.posts.length - 1][0], "left", at + "dispose() posts left");
  }
  const x = lone(M);
  x.gen({ id: 1 }); x.gen({ k: 2 });
  assert.equal(x.end.attached, false, "refuse: another id or k is ignored");
  x.gen();
  x.gen();
  assert.deepEqual([x.end.attached, x.seen("no").length], [true, 0], "refuse: the same gen again is a repeat");
  x.gen({ w: 6 });
  assert.deepEqual(x.seen("no"), [{ id: 0, k: 1, why: "gen" }], "refuse: another w on an attached end");
  assert.equal(x.end.attached, false, "refuse: and it is over");
};

C.a6MainNo = async (M) => {
  for (const [why, bad] of [["capacity", { capacity: 8, words: 1 }], ["words", { capacity: 4, words: 2 }], ["type", { capacity: 4, words: 1, type: "f64" }]]) {
    const N = mkNet(M, L4);
    const wrong = thread(N);
    addEnd(wrong, { watch: true, layout: bad });
    N.q.join(wrong.h);
    await pump(N);
    assert.deepEqual(sentBy(wrong, "no").map((m) => m.d.why), [why], "main no: " + why);
    assert.equal(N.q.workers, 0, "main no " + why + ": workers");
    for (let i = 0; i < 3; i++) push(N, i);
    const good = await real(N, { watch: true });
    await pump(N);
    assert.deepEqual([jobs(wrong).length, values(good)], [0, [0, 1, 2]], "main no " + why + ": the jobs go to the others");
    assert.equal(N.q.workers, 1, "main no " + why + ": one worker");
  }
};

// ===========================================================================
// A7 posts that throw
// ===========================================================================
// main's job post to thread `th` throws while `st.on`; after 100 throws it gives up, so that a loop ends.
function breakJob(N, th) {
  const st = { on: true, n: 0 };
  N.failMain = (to, type) => { if (to !== th || type !== "lw:mq:job" || !st.on || st.n >= 100) return false; st.n++; return true; };
  return st;
}
C.a7JobPost = (M) => {
  const N = mkNet(M, L4);
  const a = script(N), b = script(N);
  const st = breakJob(N, a);
  assert.equal(N.q.push([5], 0), 0, "job post: push() is 0 whatever dispatch does");
  assert.equal(st.n, 1, "job post: one attempt in this run");
  assert.deepEqual(jobs(b).map((d) => d.p[0]), [5], "job post: the other worker gets it now");
  st.on = false;
  push(N, 6);
  assert.deepEqual(jobs(a).map((d) => d.p[0]), [6], "job post: the member keeps no place for the failed one");
};

C.a7JobPostAlone = (M) => {
  const N = mkNet(M, L8);
  const a = script(N);
  const st = breakJob(N, a);
  assert.equal(N.q.push([1], 0), 0, "alone: push() is 0");
  assert.deepEqual([st.n, N.q.pending, N.q.workers], [1, 1, 1], "alone: one attempt, the job stays");
  assert.equal(N.q.push([2], 0), 0);
  assert.equal(st.n, 2, "alone: the next push() tries again, once");
  msg(a, "want", { n: 1 });
  assert.equal(st.n, 3, "alone: a message tries again, once");
  st.on = false;
  push(N, 3);
  for (let i = 0; i < 3; i++) msg(a, "done", { n: 1 });
  assert.deepEqual(jobs(a).map((d) => d.p[0]).sort(), [1, 2, 3], "alone: every job arrives once");
};

C.a7LossPost = (M) => {
  const N = mkNet(M, L4);
  const a = script(N), b = script(N);
  const t = push(N, 9);
  assert.equal(jobs(a).length, 1, "loss post: J0 on A");
  const st = breakJob(N, b);
  assert.doesNotThrow(() => a.h.terminate(), "loss post: nothing comes out of terminate()");
  assert.equal(st.n, 1, "loss post: the fault fired");
  st.on = false;
  msg(b, "want", { n: 1 });
  assert.deepEqual(jobs(b).map((d) => d.t), [t], "loss post: a message of a worker tries again");
};

// The gen post throws after the message went out: its want shows that it has it.
C.a7GenPost = (M) => {
  const N = mkNet(M, L4);
  const th = thread(N);
  let n = 0;
  N.lateMain = (to, type) => type === "lw:mq:gen" && n++ === 0;
  N.q.join(th.h);
  assert.doesNotThrow(() => hello(th, 1), "gen post: nothing comes out of the handler");
  assert.equal(n >= 1, true, "gen post: the fault fired");
  push(N, 3);
  msg(th, "want", { n: 1 });
  assert.equal(N.q.workers, 1, "gen post: a want counts the worker");
  assert.equal(jobs(th).length, 1, "gen post: and it gets the job");
};

// The worker's posts. `once` throws the next post of that type.
function breakEnd(N, type) {
  const st = { n: 0 };
  N.failEnd = (th, t) => t === "lw:mq:" + type && st.n++ === 0;
  return st;
}
C.a7WantPost = async (M) => {
  for (const by of ["watch", "drain"]) {
    const N = mkNet(M, L4);
    const w0 = await real(N, {});
    const st = breakEnd(N, "want");
    assert.throws(() => w0.end[by](), /injected/, "want post: the error reaches the caller of " + by + "()");
    assert.equal(st.n, 1, "want post: fired");
    w0.end[by]();
    await pump(N);
    push(N, 1);
    await pump(N);
    if (by === "drain") assert.equal(w0.end.drain(), 1, "want post: the next drain() says want again");
    assert.deepEqual(values(w0), [1], "want post, " + by + ": the job runs");
  }
};

C.a7DonePost = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { onJob: (c, n) => n === 1 ? true : undefined });
  w0.end.drain();
  await pump(N);
  const t0 = push(N, 1);
  await pump(N);
  assert.equal(w0.end.drain(), 1);
  const st = breakEnd(N, "done");
  assert.throws(() => w0.end.done(t0), /injected/, "done post: the error reaches the caller of done()");
  assert.equal(st.n, 1, "done post: fired");
  w0.end.drain();                                      // the next own call posts what was owed
  await pump(N);
  push(N, 2);
  await pump(N);
  w0.end.drain();
  assert.deepEqual(values(w0), [1, 2], "done post: the place is free again on main");
  await pump(N);
  push(N, 3); push(N, 4);
  assert.equal(jobs(w0).length, 3, "done post: one place, not two");
};

C.a7BackPost = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  push(N, 1);
  down(w0);
  const st = breakEnd(N, "back");
  try { w0.end.unwatch(); } catch (e) { assert.equal(e.message, INJECTED, "back post: only the injected error"); }
  assert.equal(st.n, 1, "back post: fired");
  w0.end.watch();
  await pump(N);
  assert.deepEqual(values(w0), [1], "back post: the job is not lost");
  assert.equal(jobs(w0).length, 2, "back post: main got it back and posted it again");
  push(N, 2);
  await pump(N);
  assert.deepEqual(values(w0), [1, 2], "back post: the place is right at rest");
};

C.a7StopPost = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  const st = breakEnd(N, "stop");
  try { w0.end.unwatch(); } catch (e) { assert.equal(e.message, INJECTED, "stop post: only the injected error"); }
  assert.equal(st.n, 1, "stop post: fired");
  w0.end.unwatch();                                    // the next own call
  await pump(N);
  push(N, 1);
  assert.equal(jobs(w0).length, 0, "stop post: main has the stop after the next own call");
};

// The caller settles the job from inside its post(), which then throws with nothing sent (AM2): no done and no back
// will ever come for it, so main must not keep the place.
C.a7SettleInPost = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  let fired = 0, settled = null;                       // asserted outside: main takes what a post() throws
  N.failMain = (th, type, d) => {
    if (type !== "lw:mq:job" || fired > 0) return false;
    fired++;
    settled = N.q.settle(d.t);
    return true;
  };
  push(N, 1);
  assert.deepEqual([fired, settled, N.q.pending], [1, true, 0], "settle in a post: fired, and the job was settled");
  push(N, 2);
  await pump(N);
  assert.deepEqual(values(w0), [2], "settle in a post: the end has its place and gets the next job");
  push(N, 3);
  await pump(N);
  assert.deepEqual(values(w0), [2, 3], "settle in a post: and the one after");
};

// The post of done throws. The same done(ticket) again is an own call: it posts what is owed, although the ticket
// is not held any more. Nothing else is called in between, which would repair it.
C.a7DoneAgain = async (M) => {
  for (const inflight of [1, 2]) for (const watching of [false, true]) {
    const at = "done again, inflight " + inflight + (watching ? ", watching" : ", by hand") + ": ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { inflight, watch: watching, onJob: () => true });
    if (!watching) { w0.end.drain(); await pump(N); }
    const t = push(N, 1);
    for (let i = 1; i < inflight; i++) push(N, 1 + i);
    await pump(N);
    if (!watching) w0.end.drain();
    push(N, 9);                                        // waits on main for the place
    assert.deepEqual([w0.calls.length, jobs(w0).length], [inflight, inflight], at + "setup: every place is taken");
    let broken = true, fired = 0;
    N.failEnd = (th, type) => { if (!broken || type !== "lw:mq:done") return false; fired++; return true; };
    const strays = [], off = catching(strays);
    try {
      assert.throws(() => w0.end.done(t), /injected/, at + "the error reaches the caller");
      await new Promise((r) => setImmediate(r));       // a pass may try again, and throw as well
    } finally { off(); }
    for (const x of strays) assert.equal(x.message, INJECTED, at + "only the injected error");
    // By hand no pass is due, and done() queues none. Watching, the passes give up.
    assert.deepEqual([strays.length, w0.end.watching], [watching ? 1 : 0, false], at + "errors out of the passes, watching");
    assert.ok(fired >= 1, at + "fired");
    assert.equal(sentBy(w0, "done").length, 0, at + "nothing went out yet");
    broken = false;
    w0.end.done(t);
    assert.deepEqual(sentBy(w0, "done").map((m) => m.d.n), [1], at + "the same done(ticket) posts what is owed");
    // A post() that stayed broken for the passes of a watching end has ended its watch.
    if (watching) w0.end.watch();
    await pump(N);
    assert.equal(jobs(w0).length, inflight + 1, at + "main sends the next job");
    w0.end.done(t);
    assert.equal(sentBy(w0, "done").length, 1, at + "once");
  }
};

// The handling of a gen is cut short where the pass is queued: then() throws. The end is not attached; the same
// gen again attaches it and it works.
C.a7GenCut = async (M) => {
  const x = lone(M);
  assert.equal(x.end.watch(), true, "gen cut: watching");
  await micro();                                       // the pass of watch() is over: the gen has to queue one
  const then = Promise.prototype.then;
  let fired = 0, threw = false;
  Promise.prototype.then = function () { fired++; throw new Error(INJECTED); };
  try { x.gen(); } catch (e) { threw = e.message === INJECTED; } finally { Promise.prototype.then = then; }
  assert.equal(fired, 2, "gen cut: then() was reached, and again for the pass that takes the gen up (U4d T8)");
  assert.equal(threw, true, "gen cut: the error comes out of the handler");
  assert.equal(x.end.attached, false, "gen cut: the end does not count as attached");
  x.gen();
  assert.equal(x.end.attached, true, "gen cut: the same gen again attaches");
  assert.equal(x.seen("no").length, 0, "gen cut: not refused");
  assert.ok(x.seen("want").length >= 1, "gen cut: it says want");
  x.job(2);
  await micro();
  assert.equal(x.calls.length, 1, "gen cut: and a job is run by a pass");
};

// ===========================================================================
// A8 maxReissues
// ===========================================================================
C.a8Limit = (M) => {
  for (const max of [0, 1]) {
    const N = mkNet(M, L4, { maxReissues: max });
    const th = [script(N), script(N), script(N)];
    const t = push(N, 7);
    for (let i = 0; i <= max; i++) {
      assert.equal(jobs(th[i]).length, 1, "limit " + max + ": run " + (i + 1) + " is posted");
      assert.equal(N.q.takeExhausted(), -1, "limit " + max + ": not given up yet");
      th[i].h.terminate();                             // posted, not known to have started: it counts
    }
    for (let i = max + 1; i < 3; i++) assert.equal(jobs(th[i]).length, 0, "limit " + max + ": given up, not posted again");
    assert.deepEqual([N.q.takeExhausted(), N.q.takeExhausted()], [t, -1], "limit " + max + ": given up once");
    assert.deepEqual([N.q.pending, N.q.reissued], [1, max], "limit " + max + ": pending and reissued");
    assert.equal(N.q.settle(t), true, "limit " + max + ": settle ends it");
    assert.equal(N.q.pending, 0);
    assert.equal(room(N.q), 4, "limit " + max + ": no slot lost");
  }
};

C.a8Leave = (M) => {
  const N = mkNet(M, L4, { maxReissues: 0 });
  const th = [script(N), script(N), script(N)];
  const t = push(N, 7);
  msg(th[0], "left");
  msg(th[1], "left");
  assert.deepEqual(jobs(th[2]).map((d) => d.t), [t], "leave: a leave does not count");
  assert.deepEqual([N.q.takeExhausted(), N.q.reissued], [-1, 2], "leave: not given up, reissued twice");
};

C.a8Back = (M) => {
  const N = mkNet(M, L4, { maxReissues: 0 });
  const a = script(N);
  const t = push(N, 7);
  for (let i = 0; i < 3; i++) { msg(a, "stop"); msg(a, "back", { t }); msg(a, "want", { n: 1 }); }
  assert.equal(jobs(a).length, 4, "back: a back does not count: posted again each time");
  assert.deepEqual([N.q.takeExhausted(), N.q.reissued], [-1, 0], "back: not given up, not reissued");
  a.h.terminate();
  assert.equal(N.q.takeExhausted(), t, "back: the terminate() after it counts");
  // Limit 1: one terminate() is allowed, also after a back.
  const N1 = mkNet(M, L4, { maxReissues: 1 });
  const b = script(N1);
  const u = push(N1, 8);
  msg(b, "stop"); msg(b, "back", { t: u }); msg(b, "want", { n: 1 });
  b.h.terminate();
  assert.deepEqual([N1.q.takeExhausted(), N1.q.reissued], [-1, 1], "back: a back used no allowance");
};

// ===========================================================================
// A9 dispose, terminate, several
// ===========================================================================
function disposeRig(M, throwFirst) {
  const N = mkNet(M, L4), trail = [];
  const made = [thread(N), thread(N)].map((th) => {
    const base = listening(th.h), on = th.h.on.bind(th.h);
    th.h.on = (type, fn) => { const off = on(type, fn); return () => { trail.push("off"); off(); }; };
    N.q.join(th.h);
    hello(th, 1);
    msg(th, "want", { n: 1 });
    return { th, base };
  });
  const t = [push(N, 1), push(N, 2), push(N, 3)];
  let thrown = 0;
  N.failMain = (to, type) => { if (type !== "lw:mq:end") return false; trail.push("end"); return throwFirst && thrown++ === 0; };
  return { N, made, t, trail };
}
C.a9Dispose = (M) => {
  const { N, made, t, trail } = disposeRig(M, false);
  N.q.dispose();
  N.q.dispose();
  assert.ok(trail.indexOf("off") === 0 && trail.lastIndexOf("off") < trail.indexOf("end"), "dispose: every off() before the first end: " + trail.join(" "));
  assert.equal(trail.filter((x) => x === "end").length, 2, "dispose: one end per end of a worker");
  for (const { th, base } of made) {
    // U4d T1 / T2: w counts 1, 2 over the queue, a fresh handle each, in the order of the hellos.
    assert.deepEqual(posted(th, "end").map((m) => m.d), [{ id: 0, k: 1, w: made.findIndex((x) => x.th === th) + 1 }], "dispose: end");
    assert.equal(listening(th.h), base, "dispose: listeners off");
    assert.equal(regSize(th.h), 0, "dispose: registry entry gone");
    assert.equal(th.box.got[th.box.got.length - 1].type, "lw:mq:end", "dispose: end is the last message");
  }
  const count = () => made.map((m) => m.th.box.got.length).join();
  const before = count();
  for (const { th } of made) {
    msg(th, "want", { n: 1 }); msg(th, "done", { n: 1 }); msg(th, "back", { t: t[0] }); msg(th, "left"); hello(th, 1); hello(th, 2);
    th.h.terminate();
  }
  assert.equal(count(), before, "dispose: nothing is posted after end");
  const q = N.q;
  assert.deepEqual([q.push([1], 0), q.push([1, 2], 0, 9), q.settle(t[0]), q.held, q.pending, q.workers, q.takeExhausted()],
    [4, 4, false, 0, null, 0, -1], "dispose: codes");
  assert.throws(() => q.join(thread(N).h), ERR, "dispose: join() throws");
};
C.a9DisposeThrow = (M) => {
  const { N, made } = disposeRig(M, true);
  assert.throws(() => N.q.dispose(), /injected/, "dispose: the first error is thrown at the end");
  assert.equal(posted(made[1].th, "end").length, 1, "dispose: a throwing post does not stop the others");
  assert.equal(N.q.push([1], 0), 4);
  // X3: the next dispose() posts the one that threw, and no other.
  const ends = () => made.map((m) => posted(m.th, "end").length);
  assert.deepEqual(ends(), [0, 1]);
  N.q.dispose();
  assert.deepEqual(ends(), [1, 1], "dispose: the missing end is posted again");
  N.q.dispose();
  assert.deepEqual(ends(), [1, 1], "dispose: a third dispose() posts nothing");
};

C.a9Twice = (M) => {
  const N = mkNet(M, L4);
  const a = script(N), b = script(N, { want: 4 });
  push(N, 1);
  a.h.terminate();
  const before = b.box.got.length;
  a.h.terminate();
  assert.deepEqual([N.q.reissued, b.box.got.length], [1, before], "twice: the second terminate() changes nothing");
  assert.equal(N.q.workers, 1, "twice: workers");
  boot(N, a);
  assert.doesNotThrow(() => N.q.join(a.h), "respawn: join() again");
  const old = a.w;
  hello(a, 1);
  assert.ok(a.w !== old && a.w !== b.w, "respawn: a new worker id");
  msg(a, "want", { n: 1 });
  push(N, 2);
  assert.deepEqual(jobs(a).map((d) => d.p[0]), [2], "respawn: served");
};

C.a9InSrc = (M) => {
  const N = mkNet(M, L4);
  const a = script(N, { want: 2 }), b = script(N, { want: 2 });
  push(N, 1);
  const src = { get 0() { a.h.terminate(); return 5; } };
  assert.equal(N.q.push(src, 0), 0, "terminate in src: the job is accepted");
  assert.deepEqual(jobs(b).map((d) => d.p[0]).sort(), [1, 5], "terminate in src: both jobs on the other worker");
  assert.equal(room(N.q), 2, "terminate in src: no slot lost");
  const N2 = mkNet(M, L4);
  const c = script(N2);
  assert.equal(N2.q.push({ get 0() { N2.q.dispose(); return 1; } }, 0), 4, "dispose in src: 4");
  assert.equal(jobs(c).length, 0, "dispose in src: nothing posted");
};

C.a9InPost = (M) => {
  const N = mkNet(M, L4);
  script(N);
  let n = 0;
  N.failMain = (th, type) => { if (type === "lw:mq:job" && n++ === 0) N.q.dispose(); return false; };
  assert.equal(N.q.push([1], 0), 0, "dispose in a job post: the job was counted before dispatch");
  assert.equal(n, 1, "dispose in a job post: fired");
  assert.equal(N.q.push([2], 0), 4, "dispose in a job post: retired after");
};

// A transport that delivers inside post(): main is met in the middle of its own dispatch.
C.a9Sync = async (M) => {
  for (const what of ["push", "settle", "terminate"]) {
    const N = mkNet(M, L8, undefined, { sync: true });
    const run = async (name) => { const th = thread(N, name); addEnd(th, { inflight: 2 }); assert.equal(th.end.watch(), true); N.q.join(th.h); await pump(N); return th; };
    const a = await run("a"), b = await run("b");
    let fired = 0, inner = null;                       // asserted outside: main takes what a post() throws
    N.lateMain = (th, type, d) => {
      if (type !== "lw:mq:job" || fired > 0) return false;
      fired++;
      if (what === "push") inner = N.q.push([2], 0);
      else if (what === "settle") inner = N.q.settle(d.t);
      else th.h.terminate();
      return false;
    };
    const t = push(N, 1);
    await pump(N);
    assert.equal(fired, 1, "sync " + what + ": fired");
    assert.equal(inner, what === "push" ? 0 : what === "settle" ? true : null, "sync " + what + ": the call inside the job post");
    if (what === "push") {
      assert.deepEqual([...values(a), ...values(b)].sort(), [1, 2], "sync push: both run once");
      assert.equal(N.q.pending, 2);
    } else if (what === "settle") {
      assert.deepEqual([N.q.pending, values(a)], [0, [1]], "sync settle: it still runs once");
      assert.equal(room(N.q), 8, "sync settle: no slot lost");
    } else {
      assert.deepEqual(values(b), [1], "sync terminate: the other worker runs it");
      assert.deepEqual([N.q.pending, N.q.reissued, N.q.settle(t)], [1, 1, true], "sync terminate: counts");
    }
  }
};

// A join() that throws after the end got its id and a job: a loss.
C.a9JoinThrows = async (M) => {
  const N = mkNet(M, L4, undefined, { sync: true });
  const t = push(N, 1);
  const a = thread(N);
  addEnd(a, { watch: true });
  let fired = 0;
  N.lateMain = (th, type) => type === "lw:mq:join" && fired++ === 0;
  assert.throws(() => N.q.join(a.h), /injected/, "join throws: its own error");
  assert.equal(jobs(a).length, 1, "join throws: the end had the job");
  N.lateMain = null;
  assert.equal(N.q.workers, 0, "join throws: no worker");
  const b = script(N);
  assert.deepEqual(jobs(b).map((d) => d.t), [t], "join throws: the job is re-issued");
  assert.equal(N.q.reissued, 1, "join throws: reissued");
};

C.a9TwoQueues = async (M) => {
  const N = mkNet(M, L4, { id: 1 });
  const q2 = M.lib.mpmc(L4, { mode: "transfer", id: 2 });
  const two = async () => {
    const th = thread(N);
    const got = [[], []];
    const e1 = M.end(th.ctx, L4, { id: 1, onJob: (v, o) => { got[0].push(v[o]); return true; } });
    const e2 = M.end(th.ctx, L4, { id: 2, onJob: (v, o) => { got[1].push(v[o]); return true; } });
    e1.watch(); e2.watch();
    N.q.join(th.h); q2.join(th.h);
    await pump(N);
    return { th, got };
  };
  const a = await two();
  push(N, 11);
  assert.equal(q2.push([22], 0), 0);
  await pump(N);
  assert.deepEqual(a.got, [[11], [22]], "two queues: each job to its queue's end");
  const b = await two();
  a.th.h.terminate();
  await pump(N);
  assert.deepEqual(b.got, [[11], [22]], "two queues: one terminate() re-issues both");
  assert.deepEqual([N.q.reissued, q2.reissued, regSize(a.th.h)], [1, 1, 0], "two queues: counts, registry");
};

C.a9TwoEnds = async (M) => {
  const N = mkNet(M, L4);
  const th = thread(N);
  const got = [[], []], ends = [0, 1].map((i) => M.end(th.ctx, L4, { inflight: 2, onJob: (v, o) => { got[i].push(v[o]); return true; } }));
  ends.forEach((e) => e.watch());
  N.q.join(th.h);
  await pump(N);
  assert.equal(N.q.workers, 2, "two ends: two workers");
  push(N, 1); push(N, 2);
  await pump(N);
  assert.deepEqual(got, [[1], [2]], "two ends: one each, the first end first");
  ends[0].dispose();
  await pump(N);
  assert.deepEqual(got, [[1], [2, 1]], "two ends: the other takes the job of a leaver");
};

// ===========================================================================
// A11 the checks of the shared mode that speak of both modes
// ===========================================================================
C.a11Codes = (M) => {
  const N = mkNet(M, { capacity: 2, words: 2 });
  const q = N.q;
  assert.equal(q.ticket, -1, "codes: ticket before the first push");
  for (const n of [3, -1, 1.5, "1", NaN, null]) assert.equal(q.push([1, 2], 0, n), 3, "codes: length " + String(n));
  assert.deepEqual([q.pending, q.ticket], [0, -1], "codes: a bad length leaves nothing");
  assert.equal(q.push([1, 2], 0), 0);
  assert.equal(q.push([1, 2], 0, 0), 0);
  assert.equal(q.push([1], 0), 1, "codes: FULL");
  assert.equal(q.push([1, 2], 0, 3), 3, "codes: the length is looked at before FULL");
  q.dispose();
  assert.equal(q.push([1, 2], 0, 3), 4, "codes: retired comes first");
};

C.a11Settle = (M) => {
  const N = mkNet(M, { capacity: 2, words: 1 });
  const q = N.q;
  // ticket = slot | use << 1; the free list is first in, first out.
  assert.deepEqual([push(N, 1), push(N, 2)], [0, 1], "settle: first tickets");
  assert.deepEqual([q.settle(0), q.settle(0)], [true, false], "settle: true once");
  assert.equal(push(N, 3), 2, "settle: slot 0, second use");
  assert.equal(q.settle(0), false, "settle: the old ticket is stale");
  for (const x of [-1, 1.5, "1", 99, undefined, NaN]) assert.equal(q.settle(x), false, "settle: not a ticket " + String(x));
  assert.equal(q.dupes, 8, "settle: dupes");
  assert.deepEqual([q.settle(1), push(N, 4), q.held, q.pending], [true, 3, 0, 2], "settle: the slot is free at once");
  // Settled while a worker has it: the place comes back with done.
  const a = script(N);
  assert.equal(jobs(a).length, 1);
  const first = jobs(a)[0].t;
  assert.equal(q.settle(first), true, "settle: a posted job");
  assert.equal(a.box.got.filter((m) => m.type === "lw:mq:job").length, 1, "settle: no post in settle()");
  msg(a, "done", { n: 1 });
  assert.equal(jobs(a).length, 2, "settle: the place comes back with done");
  assert.equal(room(q), 1, "settle: room");
};

C.a11Src = (M) => {
  const N = mkNet(M, L4);
  const q = N.q;
  push(N, 1);
  assert.throws(() => q.push({ get 0() { throw new Error("src"); } }, 0), /src/, "src: the error comes out");
  assert.deepEqual([q.pending, q.ticket], [1, 0], "src: a push() that throws leaves nothing");
  assert.equal(q.push({ get 0() { assert.equal(q.push([2], 0), 0); return 3; } }, 0), 0, "src: nested push");
  assert.equal(q.pending, 3, "src: both count");
  assert.equal(q.push({ get 0() { assert.equal(q.settle(0), true); return 4; } }, 0), 0, "src: settle inside");
  assert.equal(q.push({ get 0() { assert.equal(q.push([9], 0), 1, "src: the outer push holds the last slot"); return 5; } }, 0), 0);
  const a = script(N, { want: 4 });
  assert.deepEqual(jobs(a).map((d) => d.p[0]).sort(), [2, 3, 4, 5], "src: what was accepted arrives, nothing else");
};

C.a11Options = (M) => {
  const bad = [null, 1, [], { extra: 1 }, { maxReissue: 1 }, { Mode: "transfer" }, { mode: "bogus" }, { mode: null },
    { mode: "transfer", id: -1 }, { mode: "transfer", id: 2 ** 30 }, { mode: "transfer", maxReissues: -1 },
    { mode: "transfer", maxReissues: 1.5 }, { mode: "transfer", maxReissues: null }, { mode: "transfer", wake: "auto" }];
  bad.forEach((o, i) => assert.throws(() => M.lib.mpmc(L4, o), ERR, "options: bad #" + i));
  assert.throws(() => M.lib.mpmc({ capacity: 3, words: 1 }, { mode: "transfer" }), ERR, "options: capacity 3");
  assert.throws(() => M.lib.mpmc(L4, { mode: "transfer", maxReissue: 1 }), /maxReissues/, "options: did you mean");
  const q = M.lib.mpmc(L4, { mode: "transfer" });
  assert.deepEqual([q.mode, q.ticket, q.pending, q.held, q.dupes, q.reissued, q.workers, q.takeExhausted()],
    ["transfer", -1, 0, 0, 0, 0, 0, -1], "options: a new queue");
  q.dispose();
};

C.a11Join = (M) => {
  const N = mkNet(M, L4);
  const a = script(N);
  assert.throws(() => N.q.join(a.h), ERR, "join: twice");
  assert.throws(() => N.q.join({}), ERR, "join: no post / on");
  assert.throws(() => N.q.join(null), ERR, "join: null");
  const other = M.lib.mpmc(L4, { mode: "transfer" });
  assert.throws(() => other.join(a.h), ERR, "join: another live queue has the id");
  const gone = M.lib.defineWorker(() => {});
  gone.destroy();
  assert.throws(() => N.q.join(gone), ERR, "join: destroyed handle");
  N.q.dispose();
  assert.doesNotThrow(() => other.join(a.h), "join: free after dispose()");
  other.dispose();
};

C.a11EndOptions = (M) => {
  const bad = [{ inflight: 0 }, { inflight: 5 }, { inflight: 1.5 }, { inflight: "1" }, { wake: "never" }, { extra: 1 },
    { onJob: 1 }, { id: -1 }, null];
  let n = 0;
  const ctx = { post: () => { n++; }, on: () => { n++; return () => {}; } };
  for (const o of bad) {
    assert.throws(() => M.end(ctx, L4, o === null ? null : Object.assign({ onJob: () => {} }, o)), ERR, "end options: " + JSON.stringify(o));
  }
  assert.throws(() => M.end(ctx, L4, {}), ERR, "end options: no onJob");
  assert.equal(n, 0, "end options: a bad option leaves no listener and no post");
};

C.a11Handler = (M) => {
  for (const [type, Ctor] of [["i32", Int32Array], ["f64", Float64Array]]) {
    const x = lone(M, {}, { capacity: 4, words: 3, type });
    x.gen({ words: 3, type: type === "f64" ? 1 : 0 });
    x.end.drain();
    const p = Ctor.of(4, 5);
    x.send("job", { id: 0, k: 1, w: 5, t: 9, n: 2, p });
    assert.equal(x.calls.length, 0, "handler: onJob never runs inside a message handler");
    assert.equal(x.end.drain(), 1);
    const c = x.calls[0];
    assert.ok(c.view === p, "handler: the view is the job's own array");
    assert.deepEqual([c.offset, c.length, c.ticket], [0, 2, 9], "handler: offset 0, length, ticket");
    assert.deepEqual(x.seen("done"), [{ id: 0, k: 1, w: 5, n: 1 }], "handler: done after a return of undefined");
  }
};

C.a11Ignored = (M) => {
  const x = lone(M);
  x.gen();
  x.end.drain();
  for (const extra of [{ w: 6 }, { k: 2 }, { id: 1 }]) x.job(3, extra);
  assert.equal(x.end.drain(), 0, "ignored: a job of another w, k or id is not run");
  assert.equal(x.seen("back").length, 0, "ignored: and not answered");
  // Main: a want that is no integer in 1 .. capacity, a wrong id, k or w.
  const N = mkNet(M, L4);
  const a = script(N, { want: 0 });
  push(N, 1);
  for (const n of [0, 5, 1.5, "1", undefined]) msg(a, "want", { n });
  msg(a, "want", { n: 1, w: a.w + 1 }); msg(a, "want", { n: 1, k: 2 }); msg(a, "want", { n: 1, id: 1 });
  say(a, "lw:mq:want", null);
  assert.equal(jobs(a).length, 0, "ignored: no job for a bad want");
  msg(a, "want", { n: 1 });
  assert.equal(jobs(a).length, 1, "ignored: a good one");
  // done: out - n, not below 0.
  const t = jobs(a)[0].t;
  N.q.settle(t);
  msg(a, "done", { n: 3 });
  push(N, 2); push(N, 3);
  assert.equal(jobs(a).length, 2, "ignored: done does not take out below 0");
  // back of a ticket that is not this worker's: the place comes back, the job is not queued.
  msg(a, "back", { t: 1000 });
  assert.equal(jobs(a).length, 3, "ignored: back frees a place");
  assert.equal(N.q.reissued, 0);
};

C.a11Done = (M) => {
  const x = lone(M, { inflight: 2, onJob: () => true });
  x.gen();
  x.end.drain();
  x.job(3);
  x.end.drain();
  assert.equal(x.seen("done").length, 0, "done: true keeps the place");
  x.end.done(4); x.end.done("3"); x.end.done(-1);
  assert.equal(x.seen("done").length, 0, "done: unknown tickets post nothing");
  x.end.done(3); x.end.done(3);
  x.end.drain();                                       // an own call: what were still owed would go out now
  assert.equal(x.seen("done").length, 1, "done: one done, once");
  let y = null;
  y = lone(M, { onJob: (v, o, n, t) => { y.end.done(t); return Promise.resolve(); } });
  y.gen(); y.end.drain(); y.job(7);
  assert.equal(y.end.drain(), 1, "done inside onJob: the return value is ignored");
  assert.equal(y.seen("done").length, 1, "done inside onJob: one done");
};

C.a11Promise = (M) => {
  const x = lone(M, { inflight: 2, onJob: () => Promise.resolve() });
  x.gen();
  x.end.drain();
  x.job(3); x.job(4);
  x.posts.length = 0;
  assert.throws(() => x.end.drain(), (e) => ERR(e) && /done\(ticket\)/.test(e.message), "promise: a clear error");
  assert.deepEqual(x.posts, [["stop", { id: 0, k: 1, w: 5 }], ["back", { id: 0, k: 1, w: 5, t: 4 }]], "promise: stop, then the back of the inbox job");
  assert.doesNotThrow(() => x.end.drain(), "promise: no redelivery, the handler still runs");
  assert.equal(x.calls.length, 1, "promise: one call");
  x.end.done(3);
  assert.deepEqual(x.seen("done"), [{ id: 0, k: 1, w: 5, n: 1 }], "promise: done(ticket) ends it");
};

C.a11Quiet = (M) => {
  const x = lone(M, { inflight: 3 });
  x.gen();
  x.end.drain();
  x.job(3); x.job(4);
  x.posts.length = 0;
  x.end.unwatch();
  x.end.unwatch();
  assert.deepEqual(x.posts.map((p) => [p[0], p[1].t]), [["stop", undefined], ["back", 3], ["back", 4]], "quiet: stop, then first in, first back, once");
  x.job(5);
  assert.deepEqual(x.seen("back").map((d) => d.t), [3, 4, 5], "quiet: a job while not wanting goes back at once");
  x.posts.length = 0;
  x.job(6); x.end.dispose();
  assert.deepEqual(x.posts.map((p) => p[0]), ["back", "left"], "quiet: dispose() posts only left");
};

C.a11Drain = (M) => {
  let inner = null;
  const x = lone(M, { inflight: 3, onJob: () => { inner = x.end.drain(); } });
  for (const bad of [0, -1, 1.5, "1", Infinity]) assert.throws(() => x.end.drain(bad), ERR, "drain(" + String(bad) + ") throws");
  assert.equal(x.end.drain(), 0, "drain: unattached");
  assert.equal(x.posts.filter((p) => p[0] === "want").length, 0, "drain: unattached says no want");
  x.gen();
  x.end.drain();
  x.job(1); x.job(2); x.job(3);
  assert.equal(x.end.drain(1), 1, "drain(1)");
  assert.equal(inner, 0, "drain: 0 from inside onJob");
  assert.equal(x.end.drain(), 2, "drain: the rest");
};

C.a11Watch = async (M) => {
  const m = lone(M, { wake: "manual" });
  m.gen();
  assert.deepEqual([m.end.watch(), m.end.watching], [false, false], "watch: wake manual");
  const wa = Atomics.waitAsync;
  Atomics.waitAsync = undefined;
  try { assert.equal(lone(M).end.watch(), false, "watch: no waitAsync"); } finally { Atomics.waitAsync = wa; }
  const x = lone(M);
  assert.equal(x.end.watch(), true, "watch: before the gen");
  assert.equal(x.seen("want").length, 0, "watch: no want while unattached");
  x.gen();
  assert.deepEqual(x.seen("want"), [{ id: 0, k: 1, w: 5, n: 1 }], "watch: want when the gen comes");
  x.job(2);
  assert.equal(x.calls.length, 0, "watch: not inside the handler");
  await micro();
  assert.equal(x.calls.length, 1, "watch: a queued pass runs it");
  x.posts.length = 0;
  x.send("end", { id: 0, k: 1, w: 5 });          // U4d T3: the end of the join it has
  assert.deepEqual([x.end.attached, x.end.watching, x.end.watch(), x.end.drain(), x.posts.length], [false, false, false, 0, 0], "watch: after end");
  x.gen();
  assert.deepEqual(x.seen("no"), [{ id: 0, k: 1, why: "ended" }], "watch: a gen after end");
  x.end.dispose();
  assert.equal(x.end.watch(), false, "watch: after dispose");
};

// ===========================================================================
// A12 every call cut short at every stack depth
// ===========================================================================
// f() runs j frames above the overflow. `pad` shifts every frame.
function atDepth(j, pad, f) {
  let done = false;
  const up_ = () => { let r; try { r = up_(); } catch (e) { r = 0; } if (r === j && !done) { f(); done = true; } return r + 1; };
  up_.apply(null, new Array(pad));
  assert.ok(done, "depth " + j + ": it ran");
}
async function sweep(M0, name, make, leaf = false) {
  const M = M0.lib === NS ? loaded(M0.text, await importText(M0.text + "\n// cold " + name + "\n")) : M0;
  let cuts = 0;
  for (const state of ["cold", "warm"]) {
    if (state === "warm") {
      for (let i = 0; i < 300; i++) { const g = make(M); g.check(false, g.op(), name + " warm-up: "); }
    }
    const first = make(M);
    let out = { threw: false, value: undefined };
    atDepth(2000, 0, () => { try { out.value = first.op(); } catch (e) { out.threw = true; } });
    first.check(out.threw, out.value, name + " " + state + ", far from the limit: ");
    let threw = 0, returned = 0;
    // One frame shift per depth, and all 8 for the first 40: a call's frame is a window narrower than one depth.
    for (let j = 0; j <= 4000 && (j <= 400 || returned < 100); j++) {
      for (let p = 0; p < (j < 40 ? 8 : 1); p++) {
        const g = make(M), o = { threw: true, value: undefined }, pad = j < 40 ? p : j & 7;
        atDepth(j, pad, () => { try { o.value = g.op(); o.threw = false; } catch (e) { /* cut */ } });
        if (o.threw) threw++; else returned++;
        g.check(o.threw, o.value, name + " " + state + ", depth " + j + " pad " + pad + ": ");
      }
    }
    assert.ok(returned > 0, name + ": the sweep returned: " + threw + "/" + returned);
    console.log("# " + name + " " + state + ": threw " + threw + ", returned " + returned);
    cuts += threw;
  }
  // Over cold + warm: warm code can be inlined into its caller. A leaf (no call of its own) can fit wherever its
  // caller still does, on some versions of Node at every depth: its counts are printed, not asserted.
  assert.ok(cuts > 0 || leaf, name + ": the sweep reached the limit: " + cuts);
}
// Answer every job on the given threads until nothing moves. Returns the payloads, in the order they were run.
function drive(N, ths, what) {
  const ran = [];
  for (let round = 0, idle = 0; idle < 2; round++) {
    assert.ok(round < 50, what + "drive ends");
    let moved = false;
    for (const th of ths) {
      if (th.box.dead) continue;
      for (let all = jobs(th); th.ack < all.length; all = jobs(th)) {
        const d = all[th.ack++];
        ran.push(d.p[0]);
        assert.equal(N.q.settle(d.t), true, what + "a posted job settles once");
        msg(th, "done", { n: 1 });
        moved = true;
      }
      msg(th, "want", { n: th.n });
    }
    idle = moved ? 0 : idle + 1;
  }
  return ran;
}
function atRest(N, what) {
  assert.equal(N.q.pending, 0, what + "every job settled");
  assert.equal(room(N.q), N.layout.capacity, what + "no slot lost");
}
const held = (M, n = 1) => { const N = mkNet(M, L4); const th = script(N, { want: n }); th.n = n; return { N, th }; };

C.a12Push = (M) => sweep(M, "push", (m) => {
  const { N, th } = held(m), src = [2];
  push(N, 1);
  return { op: () => N.q.push(src, 0), check: (threw, r, what) => {
    if (!threw) assert.equal(r, 0, what + "code");
    assert.equal(N.q.pending, threw ? 1 : 2, what + "nothing, or the job counts");
    assert.deepEqual(drive(N, [th], what).sort(), threw ? [1] : [1, 2], what + "each accepted job runs once");
    atRest(N, what);
  } };
});

C.a12Settle = (M) => sweep(M, "settle", (m) => {
  const { N, th } = held(m);
  push(N, 1);
  push(N, 2);                                          // queued: its settle() unlinks
  const last = N.q.ticket;
  return { op: () => N.q.settle(last), check: (threw, r, what) => {
    assert.deepEqual([N.q.pending, N.q.dupes], [threw ? 2 : 1, 0], what + "all of it or nothing");
    if (threw) assert.equal(N.q.settle(last), true, what + "it can be called again");
    assert.deepEqual(drive(N, [th], what), [1], what + "only the unsettled job runs");
    atRest(N, what);
  } };
});

// done / back: J0 is out on a worker with one place, J1 is queued. A message cut before it had any effect can be
// sent again; one that had an effect must not free or queue anything twice.
C.a12Done = (M) => sweep(M, "done", (m) => {
  const { N, th } = held(m);
  const t = push(N, 1);
  push(N, 2);
  return { op: () => msg(th, "done", { n: 1 }), check: (threw, r, what) => {
    msg(th, "want", { n: 1 });
    if (jobs(th).length === 1) msg(th, "done", { n: 1 });
    assert.equal(jobs(th).length, 2, what + "the place is free: J1 is posted");
    push(N, 3);
    assert.equal(jobs(th).length, 2, what + "one place, not two");
    N.q.settle(t); th.ack = 1;
    assert.deepEqual(drive(N, [th], what).sort(), [2, 3], what + "the rest runs once");
    atRest(N, what);
  } };
});

C.a12Back = (M) => sweep(M, "back", (m) => {
  const { N, th } = held(m);
  const t = push(N, 1);
  return { op: () => msg(th, "back", { t }), check: (threw, r, what) => {
    msg(th, "want", { n: 1 });
    if (jobs(th).length === 1) msg(th, "back", { t });
    assert.equal(jobs(th).length, 2, what + "the job is queued again and posted");
    push(N, 2);
    assert.equal(jobs(th).length, 2, what + "one place, not two");
    assert.equal(N.q.reissued, 0, what + "reissued");
    th.ack = 1;
    assert.deepEqual(drive(N, [th], what).sort(), [1, 2], what + "each runs once");
    atRest(N, what);
  } };
});

C.a12Hello = (M) => sweep(M, "hello and want", (m) => {
  const N = mkNet(m, L4), th = thread(N);
  N.q.join(th.h);
  push(N, 1);
  th.k = 1;
  return { op: () => hello(th, 1), check: (threw, r, what) => {
    hello(th, 1);
    assert.ok(th.w >= 1, what + "a gen arrives");
    th.n = 1;
    msg(th, "want", { n: 1 });
    assert.equal(N.q.workers, 1, what + "one worker");
    assert.deepEqual(drive(N, [th], what), [1], what + "the job runs once");
    atRest(N, what);
  } };
});

C.a12Left = (M) => sweep(M, "left", (m) => {
  const N = mkNet(m, L4);
  const a = script(N), b = script(N, { want: 0 });
  b.n = 2;
  push(N, 1);
  return { op: () => msg(a, "left"), check: (threw, r, what) => {
    if (threw) msg(a, "left");                         // an end says it once: a handler that came back has recorded it
    msg(b, "want", { n: 2 });
    assert.deepEqual(drive(N, [b], what), [1], what + "the job of the leaver runs once elsewhere");
    assert.deepEqual([N.q.reissued, N.q.workers], [1, 1], what + "counts");
    atRest(N, what);
  } };
});

C.a12Terminate = (M) => sweep(M, "terminate", (m) => {
  const N = mkNet(m, L4);
  const a = script(N, { want: 2 }), b = script(N, { want: 0 });
  b.n = 2;
  push(N, 1); push(N, 2);
  msg(b, "want", { n: 2 });
  return { op: () => a.h.terminate(), check: (threw, r, what) => {
    if (threw) a.h.terminate();
    assert.deepEqual(drive(N, [b], what).sort(), [1, 2], what + "both jobs go to the worker that is left");
    assert.deepEqual([N.q.reissued, N.q.workers, regSize(a.h)], [2, 1, 0], what + "counts");
    atRest(N, what);
  } };
});

// ===========================================================================
// A10 random runs
// ===========================================================================
const RUNS = 20000;
// One message at a time, any interleaving. The oracle knows what crossed the wire and what onJob did; it never
// asks the engine for its places.
C.a10Random = async (M) => {
  const bits = xorshift32(0x5ca1ab1e), ops = xorshift32(0x0ddba11);   // keys (which action) and values: independent
  const pick = (n) => (ops() * n) | 0;
  const cov = { thrown: 0, kill: 0, leave: 0, unwatch: 0, held: 0, hand: 0, early: 0, mainFault: 0, endFault: 0, given: 0, reissued: 0, rest: 0, accepted: 0 };
  const strays = [];
  let passThrows = 0;
  const off = catching(strays);
  const handles = [0, 1, 2].map(() => M.lib.defineWorker(() => {}));
  try {
    for (let run = 0; run < RUNS; run++) {
      const cap = 2 << pick(2), max = [undefined, undefined, 0, 1, 2][pick(5)];
      const N = mkNet(M, { capacity: cap, words: 1 }, max === undefined ? {} : { maxReissues: max });
      const q = N.q, what = "run " + run + ": ";
      const job = new Map();                             // ticket -> { v, settled, given, used, at: thread box, finished }
      const byW = new Map();                             // w -> { n, out, want, th, box }, in the order main heard of them
      let reissued = 0, dirty = false, quiet = false, value = 0, mainArm = false, endArm = false;
      const bad = [];                                    // asserts that failed inside a post(): main would swallow them
      let pushing = null;                                // the job of the push() that is running: dispatch is inside it
      const lose = (box, killed) => {
        for (const [w, m] of byW) if (m.box === box) byW.delete(w);
        for (const j of job.values()) {
          if (j.at !== box || j.settled || j.given) continue;
          j.at = null;
          if (killed && max !== undefined) { if (j.used >= max) { j.given = true; cov.given++; continue; } j.used++; }
          reissued++; cov.reissued++;
        }
      };
      const onPost = (th, type, d) => {
        if (type === "lw:mq:gen") byW.set(d.w, { w: d.w, k: d.k, box: th.box, out: 0, want: false, n: 0 });   // a worker id is born
        if (type !== "lw:mq:job") return false;
        if (mainArm) { mainArm = false; dirty = true; cov.mainFault++; return true; }
        if (!job.has(d.t) && pushing !== null) job.set(d.t, pushing);
        const j = job.get(d.t), m = byW.get(d.w);
        assert.ok(j && !j.settled && !j.given, what + "a posted job is unsettled");
        assert.equal(d.p[0], j.v, what + "its own payload");
        assert.equal(j.at, null, what + "a job is out on one worker at a time");
        assert.ok(m && m.box === th.box && m.want, what + "posted to a worker that wants");
        assert.ok(m.out < m.n, what + "never over inflight");
        if (!dirty) for (const o of byW.values()) assert.ok(!(o.want && o.out < o.n && o.out < m.out), what + "the fewest out");
        m.out++; j.at = th.box; j.w = d.w;
        return false;
      };
      N.failMain = (th, type, d) => { try { return onPost(th, type, d); } catch (x) { bad.push(x); throw x; } };
      // Not hello (the constructor) and not left (dispose() has nothing that could post it again).
      N.failEnd = (th, type) => { if (!endArm || type === "lw:mq:hello" || type === "lw:mq:left") return false; endArm = false; cov.endFault++; return true; };
      const start = (th) => {
        const hand = pick(3) === 0, inflight = 1 + pick(Math.min(3, cap));
        const e = th.e = { box: th.box, hand, inflight, holds: new Map(), real: new Map(), dead: false };
        const onJob = (view, o, n, t) => {
          const j = job.get(t);
          assert.ok(j, what + "onJob of a ticket that was accepted");
          assert.equal(view[o], j.v, what + "onJob payload");
          const r = quiet ? 0 : ops();
          if (r >= 0.9) { cov.thrown++; throw new Error(INJECTED); }
          if (r >= 0.7) { cov.held++; e.holds.set(t, j); return true; }
          e.real.delete(t); j.finished = true;
          return undefined;
        };
        e.end = M.end(th.ctx, N.layout, { inflight, onJob });
        if (hand) cov.hand++; else e.end.watch();
        e.k = sentBy(th, "hello").pop().d.k;
      };
      const safely = (f) => { try { f(); } catch (x) { if (x.message !== INJECTED) throw x; } };
      const th = [];
      const join = (t) => { q.join(t.h); start(t); };
      for (let i = 0, n = 1 + pick(3); i < n; i++) {
        const t = { N, name: "w" + i, h: handles[i], e: null };
        N.threads.push(t); th.push(boot(N, t)); join(t);
      }
      const stepDown = (t) => {
        const m = t.box.got[t.box.at];
        if (m.type === "lw:mq:job" && !t.e.dead && m.d.k === t.e.k) t.e.real.set(m.d.t, 1);
        safely(() => down(t));
      };
      const stepUp = (t) => {
        const m = t.box.sent[t.box.seen], d = m.d, type = m.type.slice(6);
        // The oracle's own reading of what main now hears. Only want, done, back and left make it dispatch again.
        if (type === "left") {
          dirty = false;
          for (const [w, o] of byW) if (o.box === t.box && o.k === d.k) {
            byW.delete(w);
            for (const j of job.values()) {
              if (j.at !== o.box || j.w !== w || j.settled || j.given) continue;
              j.at = null; reissued++; cov.reissued++;
            }
          }
        } else if (byW.has(d.w)) {
          const o = byW.get(d.w);
          if (type !== "stop") dirty = false;
          if (type === "want") { o.want = true; o.n = d.n; }
          else if (type === "stop") o.want = false;
          else if (type === "done") o.out = Math.max(0, o.out - d.n);
          else if (type === "back") {
            o.out = Math.max(0, o.out - 1);
            const j = job.get(d.t);
            if (j && j.w === d.w && j.at === t.box) j.at = null;
          }
        }
        if (type === "back" && d.k === t.e.k) t.e.real.delete(d.t);
        up(t);
      };
      const take = () => {
        for (;;) {
          const t = q.takeExhausted();
          if (t === -1) return;
          const j = job.get(t);
          assert.ok(j && j.given && !j.reported, what + "takeExhausted: a given up job, once");
          j.reported = true;
        }
      };
      const settle = (t) => {
        const j = job.get(t);
        assert.equal(q.settle(t), !j.settled, what + "settle() is true once");
        j.settled = true;
      };
      const open = () => [...job].filter((x) => !x[1].settled);
      const invariant = () => {
        if (bad.length) throw bad[0];
        assert.equal(q.pending, open().length, what + "pending");
        assert.equal(q.held, 0, what + "held");
        assert.equal(q.reissued, reissued, what + "reissued");
        for (const t of th) if (!t.box.dead && t.e && !t.e.dead) {
          assert.ok(t.e.real.size <= t.e.inflight, what + "an end never has more than inflight");
        }
      };
      const rest = () => {
        if (dirty || th.some((t) => !t.box.dead && (t.box.at < t.box.got.length || t.box.seen < t.box.sent.length))) return;
        take();
        cov.rest++;
        if (![...byW.values()].some((o) => o.want && o.out < o.n)) return;
        for (const [t, j] of open()) assert.ok(j.given || j.at !== null, what + "no job queued while a wanting end has a place: " + t);
      };
      for (let step = 0, n = 8 + pick(40); step < n; step++) {
        const r = bits(), t = th[pick(th.length)], e = t.e, alive = !t.box.dead && !e.dead;
        if (r < 0.42) {
          const busy = th.filter((x) => !x.box.dead && (x.box.at < x.box.got.length || x.box.seen < x.box.sent.length));
          if (busy.length) {
            const x = busy[pick(busy.length)];
            const dn = x.box.at < x.box.got.length, u = x.box.seen < x.box.sent.length;
            if (dn && (!u || pick(2))) stepDown(x); else stepUp(x);
          }
        } else if (r < 0.57) {
          const v = ++value;
          const before = open().length, was = dirty;
          const next = { v, settled: false, given: false, used: 0, at: null, w: 0, finished: false };
          dirty = false; pushing = next;
          const code = q.push([v], 0);
          pushing = null;
          assert.equal(code, before < cap ? 0 : 1, what + "FULL at capacity unsettled jobs");
          if (code === 0) { job.set(q.ticket, next); cov.accepted++; } else dirty = dirty || was;
        } else if (r < 0.65) {
          const all = [...job].filter((x) => x[1].finished || x[1].given || pick(5) === 0);
          if (all.length) {
            const [k, j] = all[pick(all.length)];
            if (!j.finished && !j.settled) cov.early++;
            settle(k);
          }
        } else if (r < 0.72) {
          if (alive && e.holds.size) {
            const [k, j] = [...e.holds][0];
            e.holds.delete(k); e.real.delete(k); j.finished = true;
            safely(() => e.end.done(k));
          }
        } else if (r < 0.80) {
          if (alive) safely(() => e.end.drain(1 + pick(3)));
        } else if (r < 0.84) {
          if (alive) safely(() => e.end.watch());
        } else if (r < 0.88) {
          if (alive) { cov.unwatch++; safely(() => e.end.unwatch()); }
        } else if (r < 0.91) {
          if (!t.box.dead) { cov.kill++; lose(t.box, true); t.h.terminate(); e.dead = true; }
          else { boot(N, t); join(t); }
        } else if (r < 0.94) {
          if (alive) { cov.leave++; e.dead = true; e.holds.clear(); e.real.clear(); safely(() => e.end.dispose()); start(t); }
        } else if (r < 0.97) mainArm = true;
        else endArm = true;
        await micro();
        invariant();
        rest();
      }
      // The end of the run: no more faults, one watching end at least; everything gets done.
      quiet = true; mainArm = false; endArm = false;
      if (th.every((t) => t.box.dead)) { boot(N, th[0]); join(th[0]); }
      if (th.every((t) => t.box.dead || t.e.dead)) start(th[0]);
      for (let round = 0; q.pending > 0; round++) {
        assert.ok(round < 60, what + "at the end every job settles; left " + q.pending);
        for (const t of th) {
          if (t.box.dead || t.e.dead) continue;
          t.e.end.unwatch();                             // stop and want again: a message, so main dispatches again
          for (const [k, j] of t.e.holds) { t.e.holds.delete(k); t.e.real.delete(k); j.finished = true; t.e.end.done(k); }
          t.e.end.drain();
          t.e.end.watch();
        }
        for (let n = 0; n < 500; n++) {
          await micro();
          const x = th.find((t) => !t.box.dead && (t.box.at < t.box.got.length || t.box.seen < t.box.sent.length));
          if (!x) break;
          if (x.box.at < x.box.got.length) stepDown(x); else stepUp(x);
        }
        take();
        for (const [k, j] of open()) if (j.finished || j.given) settle(k);
        invariant();
      }
      N.failMain = null; N.failEnd = null;
      assert.equal(room(q), cap, what + "free + unsettled = capacity");
      q.dispose();
      for (const t of th) if (!t.box.dead) t.h.terminate();
      // A throw out of a pass is a rejected promise, reported after the microtasks: give it its turn.
      await new Promise((r) => setImmediate(r));
      for (const x of strays.splice(0)) { assert.equal(x.message, INJECTED, what + "only the injected errors come out of a pass"); passThrows++; }
    }
  } finally { off(); }
  assert.ok(passThrows >= 500, "random: coverage of throws out of a pass: " + passThrows);
  for (const k of Object.keys(cov)) assert.ok(cov[k] >= 500, "random: coverage of " + k + ": " + cov[k] + " " + JSON.stringify(cov));
};

// ===========================================================================
// What the checks above cannot see (review of the tests): one check per way to lose a job, a place or memory.
// ===========================================================================
// 65,536 slots leave 14 bits for the uses of one. One slot is free, so every push() takes it, and its counter comes round
// twice. A ticket stays in 30 bits, or settle() takes it for no ticket.
C.a3Wrap = (M) => {
  const cap = 65536, N = mkNet(M, { capacity: cap, words: 1 }), q = N.q;
  for (let i = 1; i < cap; i++) if (q.push([i], 0) !== 0) assert.fail("wrap: setup");
  let bad = 0, top = 0;
  for (let i = 0; i < 2 * 16384 + 2; i++) {
    if (q.push([7], 0) !== 0) bad++;
    top = Math.max(top, q.ticket);
    if (!q.settle(q.ticket)) bad++;
  }
  assert.deepEqual([bad, q.pending], [0, cap - 1], "wrap: every job is accepted and settled");
  assert.ok(top >= 2 ** 29 && top < 2 ** 30, "wrap: the counter came round, a ticket has 30 bits: " + top);
};

// The queue is full and every job post threw: no message will ever come, so a push() that says FULL has to try again.
C.a7FullPost = (M) => {
  const N = mkNet(M, { capacity: 2, words: 1 });
  const a = script(N, { want: 2 }), st = breakJob(N, a);
  push(N, 1); push(N, 2);
  assert.ok(st.n >= 2, "full post: the fault fired");
  st.on = false;
  assert.equal(N.q.push([3], 0), 1, "full post: FULL");
  assert.deepEqual(jobs(a).map((d) => d.p[0]).sort(), [1, 2], "full post: a push() that is refused tries again");
};

// Every post throws, on two workers: one attempt each, or two broken ones keep dispatch() going for ever.
C.a7AllBroken = (M) => {
  const N = mkNet(M, L4);
  script(N, { want: 4 }); script(N, { want: 4 });
  let n = 0;
  N.failMain = (th, type) => type === "lw:mq:job" && n < 100 && ++n > 0;
  push(N, 1);
  assert.equal(n, 2, "all broken: one attempt per worker");
};

// To the BACK: a job whose post always throws must not keep the others from the only worker.
C.a7Poison = (M) => {
  const N = mkNet(M, L8), a = script(N, { want: 8 });
  let n = 0;
  N.failMain = (th, type, d) => type === "lw:mq:job" && d.p[0] === 1 && ++n > 0;
  for (const v of [1, 2, 3, 4]) push(N, v);
  msg(a, "want", { n: 8 }); msg(a, "want", { n: 8 });
  assert.ok(n >= 1, "poison: the fault fired");
  assert.deepEqual(jobs(a).map((d) => d.p[0]).sort(), [2, 3, 4], "poison: the others are posted");
  const N2 = mkNet(M, L4), b = script(N2), t = push(N2, 1);
  push(N2, 2);
  msg(b, "stop"); msg(b, "back", { t }); msg(b, "want", { n: 1 });
  assert.deepEqual(jobs(b).map((d) => d.p[0]), [1, 2], "poison: a job handed back waits behind the others");
};

// One loss gives two jobs up: both are reported. A settled one is not, and does not hide the other.
C.a8Two = (M) => {
  for (const early of [false, true]) {
    const N = mkNet(M, L4, { maxReissues: 0 }), a = script(N, { want: 2 }), t = [push(N, 1), push(N, 2)];
    a.h.terminate();
    if (early) assert.equal(N.q.settle(t.shift()), true, "given up twice: settle()");
    const got = [];
    for (let x = N.q.takeExhausted(); x !== -1 && got.length < 9; x = N.q.takeExhausted()) got.push(x);
    assert.deepEqual(got, t, "given up twice: every one is reported" + (early ? ", one was settled" : ""));
  }
};

// takeExhausted() says -1 for "none", and a caller may hand that on: it is no ticket, also when slots are free.
C.a11SettleNone = (M) => {
  const N = mkNet(M, L4);
  assert.equal(N.q.settle(N.q.takeExhausted()), false, "settle none: false");
  push(N, 1);
  assert.equal(N.q.settle(-1), false, "settle none: false with a job");
  assert.equal(N.q.pending, 1, "settle none: pending");
  assert.equal(room(N.q), 3, "settle none: no slot is free twice");
};

// push() inside a job post: the place is counted before the post, and `ticket` is the outer job's when push() returns.
C.a9PushInPost = (M) => {
  const N = mkNet(M, L4), a = script(N);
  let inner = -1;
  N.lateMain = (th, type) => { if (type === "lw:mq:job" && inner === -1) { inner = 0; N.q.push([2], 0); inner = N.q.ticket; } return false; };
  assert.equal(N.q.push([1], 0), 0);
  const outer = N.q.ticket;
  assert.ok(inner >= 0 && inner !== outer, "push in a post: ticket is the outer job's");
  assert.deepEqual(jobs(a).map((d) => [d.t, d.p[0]]), [[outer, 1]], "push in a post: one place, one job");
};

// terminate() inside a job post that then throws: the loss has queued the job already, and a push() put one behind it.
C.a9LossInPost = (M) => {
  const N = mkNet(M, L4), a = script(N, { want: 0 }), b = script(N, { want: 0 });
  for (const v of [1, 2, 3]) push(N, v);
  let fired = 0;
  N.failMain = (th, type) => { if (type !== "lw:mq:job" || fired++ > 0) return false; a.h.terminate(); N.q.push([4], 0); return true; };
  msg(a, "want", { n: 1 });
  assert.equal(fired, 1, "loss in a post: fired");
  b.n = 1;
  assert.deepEqual(drive(N, [b], "loss in a post: ").sort(), [1, 2, 3, 4], "loss in a post: each job runs once");
  atRest(N, "loss in a post: ");
};

// A done post that throws out of a pass. A watching end makes no call of its own and main has no place for it, so
// nothing would ever come: a pass of its own has to try again. The same for the want at a gen.
C.a7PassPosts = async (M) => {
  const N = mkNet(M, L4), w0 = await real(N, { watch: true }), st = breakEnd(N, "done");
  push(N, 1);
  await pump(N);
  assert.ok(st.n >= 1, "pass posts: done fired");
  push(N, 2);
  await pump(N);
  assert.deepEqual(values(w0), [1, 2], "pass posts: the place comes back without a call");
  const N2 = mkNet(M, L4), th = thread(N2), want = breakEnd(N2, "want");
  addEnd(th, { watch: true });
  N2.q.join(th.h);
  await pump(N2);
  assert.ok(want.n >= 1, "pass posts: want fired");
  push(N2, 3);
  await pump(N2);
  assert.deepEqual(values(th), [3], "pass posts: the end says want without a call");
};

// done(ticket) of a job whose onJob threw ends it: its place is free once, and it does not come again.
C.a2DoneOfThrown = (M) => {
  let boom = true;
  const x = lone(M, { onJob: () => { if (boom) { boom = false; throw new Error("boom"); } } });
  x.gen(); x.end.drain(); x.job(3);
  assert.throws(() => x.end.drain(), /boom/);
  x.end.done(3);
  assert.equal(x.end.drain(), 0, "done of a thrown job: it does not come again");
  x.job(4);
  assert.equal(x.end.drain(), 1, "done of a thrown job: the next one runs");
  assert.deepEqual(x.calls.map((c) => c.ticket), [3, 4], "done of a thrown job: one call each");
  assert.deepEqual(x.seen("done").map((d) => d.n), [1, 1], "done of a thrown job: two places");
};

// The call of onJob's caller fails (the stack limit) when the job has its place: the next drain() runs it.
C.a2CutRun = async (M0) => {
  const at = "    running = true;\n";
  const M = await cutInto(M0, at, "    if (globalThis.__u4cut) globalThis.__u4cut();\n" + at);
  const x = lone(M);
  x.gen(); x.end.drain(); x.job(3);
  try {
    const fired = armCut(1);
    cutOnly(() => x.end.drain());
    assert.ok(fired(), "cut run: the injected cut fired");
  } finally { delete globalThis.__u4cut; }
  assert.equal(x.calls.length, 0, "cut run: onJob did not run");
  assert.equal(x.end.drain(), 1, "cut run: the next drain() runs the job");
  assert.deepEqual([x.calls.map((c) => c.ticket), x.seen("done").length], [[3], 1], "cut run: once, and its place is free");
};

// A transport that delivers inside post(): the next job arrives inside the post of done. That place is free once.
C.a9SyncDone = async (M) => {
  const N = mkNet(M, L8, undefined, { sync: true });
  const a = await real(N, { watch: true, onJob: () => true });
  const t = [1, 2, 3, 4, 5].map((v) => push(N, v));
  await pump(N);
  for (let i = 0; i < 5; i++) {
    assert.equal(jobs(a).length, i + 1, "sync done: one place, one job after " + i + " done");
    a.end.done(t[i]);
    await pump(N);
  }
  assert.deepEqual(values(a), [1, 2, 3, 4, 5], "sync done: each ran once");
};

// The queue lives, its workers go: 0 of 64 terminated handles are kept, and an end that left costs <= 8 B.
C.a5Gone = (M) => {
  const out = child(M, GONE, []);
  assert.deepEqual([out.cycles, out.control], [64, 1], "a5 gone: cycles, control: a handle that is held stays tracked");
  assert.equal(out.left, 0, "a5 gone: terminated handles that a living queue keeps");
};
C.a5Left = (M) => {
  const out = child(M, LEFT, NOJIT);
  assert.ok(out.members >= 7000, "a5 left: the ends came and went");
  assert.equal(out.verdict, "pass", "a5 left: <= 8 B kept per end that left");
};

// ===========================================================================
// Gaps: one edit of the engine each
// ===========================================================================
// One task and all its microtasks, then one message; again until the wire is quiet.
const tick = () => new Promise((r) => setImmediate(r));
async function run(N) {
  for (let n = 0; n < 10000; n++) {
    await tick();
    if (!N.threads.some((th) => down(th) || up(th))) return;
  }
  assert.fail("run: the wire never gets quiet");
}
// The first `most` posts of one of `types` by an end throw, each its own error.
function faults(N, types, most) {
  const kinds = [].concat(types).map((t) => "lw:mq:" + t);
  const f = { n: 0, errs: [], each: null };
  N.failEnd = (th, t) => {
    if (!kinds.includes(t) || f.n >= most) return false;
    f.n++;
    if (f.each) f.each(f.n);
    const e = new Error(INJECTED + " " + f.n);
    f.errs.push(e);
    throw e;
  };
  return f;
}

// Two places freed, one done post for both.
C.a1DonePlaces = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { inflight: 2, onJob: () => true });
  w0.end.drain();
  await run(N);
  const t1 = push(N, 1), t2 = push(N, 2);
  await run(N);
  assert.equal(w0.end.drain(), 2, "two places: setup: both are held");
  const f = faults(N, "done", 1);
  assert.throws(() => w0.end.done(t1), (e) => e === f.errs[0], "two places: the first done post throws");
  w0.end.done(t2);
  assert.deepEqual(sentBy(w0, "done").map((m) => m.d.n), [2], "two places: one post says both");
  await run(N);
  push(N, 3); push(N, 4);
  assert.equal(jobs(w0).length, 4, "two places: main has both places again");
};

// A terminated handle: the jobs of every end on it cost a reissue.
C.a8TwoEndsDie = (M) => {
  const N = mkNet(M, L4, { maxReissues: 0 });
  const th = script(N);
  const t1 = push(N, 1);
  hello(th, 2);
  msg(th, "want", { n: 1 });
  const t2 = push(N, 2);
  assert.deepEqual(jobs(th).map((d) => [d.k, d.t]), [[1, t1], [2, t2]], "two ends die: setup: one job each");
  th.h.terminate();
  assert.deepEqual([N.q.takeExhausted(), N.q.takeExhausted(), N.q.takeExhausted()], [t1, t2, -1], "two ends die: both given up");
  assert.equal(N.q.reissued, 0, "two ends die: none is posted again");
};

// An end nobody watches: a back post that throws is made again with no call.
C.a7BackNobody = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  push(N, 1);
  w0.end.unwatch();
  const f = faults(N, "back", 1);
  await run(N);
  assert.deepEqual([f.n, sentBy(w0, "back").length], [1, 1], "back with nobody: main has it without a call");
  w0.end.watch();
  await run(N);
  assert.deepEqual(values(w0), [1], "back with nobody: then the job runs");
};

// done() of a watching end whose every place was taken: a post that throws is made again by a pass.
C.a7DoneCallPass = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, onJob: () => true });
  const t = push(N, 1);
  await run(N);
  push(N, 2);
  faults(N, "done", 1);
  assert.throws(() => w0.end.done(t), /injected/, "done() retried: the caller gets the error");
  await run(N);
  assert.deepEqual(values(w0), [1, 2], "done() retried: the place comes back without another call");
};

C.a11WatchAgain = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  assert.deepEqual([w0.end.watch(), w0.end.watch()], [true, true]);
  await run(N);
  assert.deepEqual([sentBy(w0, "stop").length, sentBy(w0, "want").length], [0, 1], "watch() again: no stop, no second want");
  push(N, 1);
  await run(N);
  assert.deepEqual(values(w0), [1], "watch() again: the job runs");
};

C.a11UnwatchFirst = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  w0.end.watch(); w0.end.unwatch();                    // before the pass of watch()
  await run(N);
  assert.deepEqual(w0.box.sent.map((m) => m.type).filter((t) => t !== "lw:mq:hello"), ["lw:mq:want", "lw:mq:stop"], "unwatch before the pass: nothing after stop");
  assert.equal(w0.end.watching, false, "unwatch before the pass: still not watching");
  w0.end.watch();
  push(N, 1);
  await run(N);
  assert.deepEqual(values(w0), [1], "unwatch before the pass: a later watch() works");
};

C.a9DisposeDue = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  push(N, 1);
  await run(N);
  assert.deepEqual(values(w0), [1], "dispose with a pass due: setup: a job ran");
  w0.end.watch();                                      // a pass is due
  w0.end.dispose();
  await run(N);
  assert.equal(sentBy(w0, "left").length, 1, "dispose with a pass due: one left");
};

C.a4WatchNotInside = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  w0.end.drain();
  await run(N);
  push(N, 1);
  down(w0);
  await tick();
  assert.equal(w0.calls.length, 0, "watch(): setup: the job waits for a drain");
  w0.end.watch();
  assert.equal(w0.calls.length, 0, "watch(): onJob does not run inside it");
  await tick();
  assert.equal(w0.calls.length, 1, "watch(): a pass runs the job");
};

C.a4NotInMessage = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, inflight: 2 });
  push(N, 1);
  down(w0);
  assert.equal(w0.calls.length, 0, "message: onJob does not run inside it");
  await tick();
  assert.deepEqual(values(w0), [1], "message: a pass runs the job");
};

C.a4PassAll = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, inflight: 2 });
  push(N, 1); push(N, 2);
  down(w0); down(w0);                                  // both in the inbox, one pass due
  await tick();
  assert.deepEqual(values(w0), [1, 2], "one pass: it runs every job of the inbox");
};

// ===========================================================================
// A watching end always asks, or says that it cannot (T1 to T6)
// A pass tries again after its 1st, 2nd and 3rd failure in a row; the 4th ends the watch and its error comes out.
// Every case below has one failure that is not a pass's (a call, a message, or the run of a job), so:
// 1 to 4 throws are repaired, the 5th is the last.
// ===========================================================================
const NEVER = 200;                                     // "always", with an end to a build that never stops
// The errors that left the passes while fn ran.
async function strays(fn) {
  const out = [], off = catching(out);
  try { await fn(); await tick(); } finally { off(); }
  return out;
}
const TIMES = [1, 2, 3, 4, 5, NEVER];
function gaveUp(out, f, w0, at) {
  assert.equal(f.n, 5, at + "posts that threw: 1 and the 4 of the passes");
  assert.equal(out.length, 1, at + "exactly one error came out");
  assert.equal(out[0], f.errs[4], at + "it is the post()'s own, the last");
  assert.equal(w0.end.watching, false, at + "watching is false");
}
function repaired(out, f, times, at) {
  assert.equal(f.n, times, at + "posts that threw");
  assert.equal(out.length, 0, at + "no error came out: " + out.map((e) => e.message).join());
}

C.t1Want = async (M) => {
  for (const by of ["join", "watch"]) for (const times of TIMES) {
    const at = "want, " + by + ", " + times + " throws: ";
    const N = mkNet(M, L4);
    const w0 = thread(N);
    addEnd(w0, { watch: by === "join" });
    N.q.join(w0.h);
    let f;
    const out = await strays(async () => {
      if (by === "watch") await run(N);
      f = faults(N, "want", times);
      if (by === "watch") assert.throws(() => w0.end.watch(), (e) => e === f.errs[0], at + "the caller of watch() gets the first");
      await run(N);
      if (times <= 4) { push(N, 1); await run(N); }
    });
    if (times <= 4) {
      repaired(out, f, times, at);
      assert.deepEqual([values(w0), w0.end.watching], [[1], true], at + "the job runs without a call");
    } else {
      gaveUp(out, f, w0, at);
      N.failEnd = null;
      assert.equal(w0.end.watch(), true, at + "a new watch()");
      push(N, 1);
      await run(N);
      assert.deepEqual(values(w0), [1], at + "and it works");
    }
  }
};

// drain() queues no pass: the caller gets every error, and the want is said by the next call only.
C.t2WantByHand = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  const f = faults(N, "want", 6);
  const out = await strays(async () => {
    for (let i = 0; i < 6; i++) assert.throws(() => w0.end.drain(), (e) => e === f.errs[i], "want by hand: the caller gets " + i);
    await run(N);
  });
  assert.deepEqual([f.n, out.length, sentBy(w0, "want").length], [6, 0, 0], "want by hand: nothing by itself");
  w0.end.drain();
  await run(N);
  push(N, 1);
  await run(N);
  assert.equal(w0.end.drain(), 1, "want by hand: the next drain() says it");
};

// by: "pass" a watching end, "drain" an end that is driven by hand, "call" done() of a watching end.
C.t2Done = async (M) => {
  for (const by of ["pass", "drain", "call"]) for (const times of TIMES) {
    const at = "done, " + by + ", " + times + " throws: ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: by !== "drain", onJob: by === "call" ? () => true : null });
    if (by === "drain") { w0.end.drain(); await run(N); }
    let f, t;
    const out = await strays(async () => {
      if (by !== "call") f = faults(N, "done", times);
      t = push(N, 1);
      await run(N);
      if (by === "drain") assert.equal(w0.end.drain(), 1, at + "drain() runs the job");
      if (by === "call") {
        f = faults(N, "done", times);
        assert.throws(() => w0.end.done(t), (e) => e === f.errs[0], at + "the caller of done() gets the first");
      }
      await run(N);
    });
    if (times <= 4) {
      repaired(out, f, times, at);
      assert.equal(w0.end.watching, by !== "drain", at + "watching is as before");
      assert.deepEqual(sentBy(w0, "done").map((m) => m.d.n), [1], at + "main has the done without a call");
    } else {
      gaveUp(out, f, w0, at);
      assert.equal(sentBy(w0, "done").length, 0, at + "setup: the done is owed");
      N.failEnd = null;
      w0.end.done(-1);                                 // any call: it posts what is owed
      assert.deepEqual(w0.box.sent.slice(-2).map((m) => m.type), ["lw:mq:stop", "lw:mq:done"],
        at + "the end wants no job: stop is owed, and the done");
      await run(N);
    }
    push(N, 2);
    if (times > 4 && by !== "drain") w0.end.watch();
    if (by === "drain") { w0.end.drain(); }
    await run(N);
    if (by === "drain") w0.end.drain();
    assert.deepEqual(values(w0), [1, 2], at + "the place is free");
  }
};

// by: "unwatch" the call, with a pass due; "throw" onJob throws in a drain().
C.t2Stop = async (M) => {
  for (const by of ["unwatch", "throw"]) for (const times of TIMES) {
    const at = "stop, " + by + ", " + times + " throws: ";
    const N = mkNet(M, L4);
    const boom = by === "throw" ? (c, n) => { if (n === 1) throw new Error("boom"); } : null;
    const w0 = await real(N, { watch: by === "unwatch", onJob: boom });
    if (by === "throw") { w0.end.drain(); await run(N); push(N, 1); await run(N); }
    let f;
    const out = await strays(async () => {
      f = faults(N, "stop", times);
      if (by === "unwatch") {
        w0.end.watch();
        assert.throws(() => w0.end.unwatch(), (e) => e === f.errs[0], at + "the caller of unwatch() gets the first");
      } else assert.throws(() => w0.end.drain(), /boom/, at + "the caller of drain() gets onJob's error");
      await run(N);
    });
    if (times <= 4) {
      repaired(out, f, times, at);
      assert.equal(sentBy(w0, "stop").length, 1, at + "main has the stop without a call");
    } else {
      gaveUp(out, f, w0, at);
      assert.equal(sentBy(w0, "stop").length, 0, at + "setup: the stop is owed");
      N.failEnd = null;
      w0.end.done(-1);
      assert.equal(sentBy(w0, "stop").length, 1, at + "the next call posts it");
      await run(N);
    }
    const before = jobs(w0).length;
    push(N, 2);
    assert.equal(jobs(w0).length, before, at + "main sends it no job");
  }
};

// by: "message" a job that arrives after unwatch(); "unwatch" a job in the inbox when unwatch() is called.
C.t2Back = async (M) => {
  for (const by of ["message", "unwatch"]) for (const times of TIMES) {
    const at = "back, " + by + ", " + times + " throws: ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: true });
    let f;
    const out = await strays(async () => {
      push(N, 1);
      if (by === "message") {
        w0.end.unwatch();
        f = faults(N, "back", times);
      } else {
        down(w0);
        f = faults(N, "back", times);
        assert.throws(() => w0.end.unwatch(), (e) => e === f.errs[0], at + "the caller of unwatch() gets the first");
      }
      await run(N);
    });
    assert.equal(w0.calls.length, 0, at + "no job starts after unwatch()");
    if (times <= 4) {
      repaired(out, f, times, at);
      assert.equal(sentBy(w0, "back").length, 1, at + "main has the back without a call");
    } else {
      gaveUp(out, f, w0, at);
      assert.equal(sentBy(w0, "back").length, 0, at + "setup: the back is owed");
      N.failEnd = null;
      w0.end.done(-1);
      assert.equal(sentBy(w0, "back").length, 1, at + "the next call posts it");
      await run(N);
    }
    w0.end.watch();
    await run(N);
    assert.deepEqual(values(w0), [1], at + "the job runs once");
  }
};

// A post() that always throws: the posts and the passes are counted, and the task ends.
C.t3Bounded = async (M) => {
  const count = async (type) => {
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: type !== "want" });
    const then = Promise.prototype.then;
    let passes = 0, f;
    await strays(async () => {
      f = faults(N, type, NEVER);
      Promise.prototype.then = function (a, b) { if (a && a.name === "soon") passes++; return then.call(this, a, b); };
      try {
        if (type === "want") assert.throws(() => w0.end.watch(), /injected/);
        else push(N, 1);
        await run(N);
      } finally { Promise.prototype.then = then; }
    });
    return [f.n, passes];
  };
  // want: watch() and 4 passes. done: the run of the job and 4 passes, after the pass that ran it.
  for (const [type, want] of [["want", [5, 4]], ["done", [5, 5]]]) {
    const a = await count(type), b = await count(type);
    assert.deepEqual(a, want, "always " + type + ": posts and passes");
    assert.deepEqual(b, a, "always " + type + ": the same in a second run");
  }
};

C.t4Again = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  const out = await strays(async () => {
    for (const v of [1, 2, 3]) {
      const f = faults(N, "done", 4);                  // 3 failures of passes, then one that says it
      push(N, v);
      await run(N);
      assert.equal(f.n, 4, "set back: round " + v + " threw 4 times");
    }
  });
  assert.deepEqual([out.length, w0.end.watching, values(w0)], [0, true, [1, 2, 3]], "set back: still watching, no error");
};

// Giving up with two jobs in the inbox: they arrive inside the post() that fails for the 4th time in a pass.
C.t5Box = async (M) => {
  for (const by of ["pass", "drain"]) {
    const at = "give up with jobs, " + by + ": ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: by === "pass", inflight: 3 });
    if (by === "drain") { w0.end.drain(); await run(N); }
    let f;
    const out = await strays(async () => {
      f = faults(N, "done", 5);
      f.each = (n) => { if (n === 5) { assert.equal(down(w0) && down(w0), true, at + "setup: two jobs arrive"); } };
      push(N, 1);
      down(w0);
      push(N, 2); push(N, 3);
      assert.equal(jobs(w0).length, 3, at + "setup: main sent three");
      if (by === "drain") assert.equal(w0.end.drain(1), 1);
      await tick(); await tick();
    });
    assert.equal(f.n, 5, at + "posts that threw");
    assert.equal(out.length, 1, at + "one error");
    assert.equal(out[0], f.errs[4], at + "the post()'s own");
    assert.deepEqual([values(w0), w0.end.watching], [[1], false], at + "none of the inbox starts");
    const w1 = await real(N, { watch: true });
    await run(N);
    assert.equal(sentBy(w0, "back").length, 2, at + "both go back");
    assert.deepEqual(values(w1).sort(), [2, 3], at + "and run once each, on the other");
    assert.deepEqual(values(w0), [1], at + "not here");
  }
};

// A job between two failures: it runs (the run is one more post that throws), and the count goes on.
C.t6JobBetween = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true, inflight: 2 });
  let f;
  const out = await strays(async () => {
    f = faults(N, "done", NEVER);
    f.each = (n) => { if (n === 3) assert.equal(down(w0), true, "job between: setup: it arrives"); };
    push(N, 1);
    down(w0);
    push(N, 2);
    await run(N);
  });
  assert.deepEqual(values(w0), [1, 2], "job between: it runs once");
  assert.equal(f.n, 6, "job between: the count did not start again");
  assert.deepEqual([out.length, out[0] === f.errs[5], w0.end.watching], [1, true, false], "job between: then it gives up");
};

C.t6Dispose = async (M) => {
  for (const when of [3, 5]) {
    const at = "dispose() in post " + when + ": ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: true });
    let f;
    const out = await strays(async () => {
      f = faults(N, "done", NEVER);
      f.each = (n) => { if (n === when) w0.end.dispose(); };
      push(N, 1);
      await run(N);
    });
    assert.deepEqual([f.n, out.length], [when, 0], at + "no retry, no error");
    assert.equal(sentBy(w0, "left").length, 1, at + "one left");
    N.failEnd = null;
    const w1 = await real(N, { watch: true });
    await run(N);
    assert.deepEqual(values(w1), [1], at + "the job is not lost");
  }
};

C.t6Unwatch = async (M) => {
  for (const times of [3, NEVER]) {
    const at = "unwatch() in post 2, " + times + " throws: ";
    const N = mkNet(M, L4);
    const w0 = await real(N, { watch: true });
    let f;
    const out = await strays(async () => {
      // After unwatch() the stop goes first, so for "always" it throws as well.
      f = faults(N, times === 3 ? ["done"] : ["done", "stop"], times);
      f.each = (n) => { if (n === 2) w0.end.unwatch(); };
      push(N, 1);
      await run(N);
    });
    assert.deepEqual([values(w0), w0.end.watching], [[1], false], at + "not watching");
    if (times === 3) {
      assert.deepEqual([f.n, out.length], [3, 0], at + "retried, no error");
      assert.deepEqual([sentBy(w0, "stop").length, sentBy(w0, "done").length], [1, 1], at + "main has both");
    } else {
      assert.equal(f.n, 5, at + "posts that threw");
      assert.equal(out.length, 1, at + "one error");
      assert.equal(out[0], f.errs[4], at + "the post()'s own");
      N.failEnd = null;
      w0.end.done(-1);
      await run(N);
    }
    push(N, 2);
    await run(N);
    assert.equal(jobs(w0).length, 1, at + "no job after it");
    w0.end.watch();
    await run(N);
    assert.deepEqual(values(w0), [1, 2], at + "a new watch() runs it");
  }
};

C.t6Watch = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  let f;
  const out = await strays(async () => {
    f = faults(N, "done", 3);
    f.each = (n) => { if (n === 2) w0.end.watch(); };
    push(N, 1);
    await run(N);
    push(N, 2);
    await run(N);
  });
  assert.deepEqual([f.n, out.length, values(w0), w0.end.watching], [3, 0, [1, 2], true], "watch() in a post: both run, no error");
};

// Not repaired: a post() that calls watch() itself every time makes passes for as long as it does.
C.t6WatchAlways = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  let f;
  await strays(async () => {
    f = faults(N, "done", 50);
    f.each = () => w0.end.watch();
    push(N, 1);
    await run(N);
  });
  assert.equal(f.n, 50, "watch() in every post: the passes go on");
  assert.equal(sentBy(w0, "done").length, 1, "watch() in every post: said when the post() works");
};

// The count starts from 0 again after giving up: with the post() still broken the next call costs the same, and ends.
C.t3Twice = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  let f;
  const out = await strays(async () => {
    f = faults(N, "done", NEVER);
    push(N, 1);
    await run(N);
    assert.equal(f.n, 5, "give up twice: setup: the first time");
    assert.throws(() => w0.end.watch(), (e) => e === f.errs[5], "give up twice: the caller of watch() gets its own");
    await run(N);
  });
  assert.deepEqual([f.n, out.length, w0.end.watching], [10, 2, false], "give up twice: 4 passes again, one more error");
};

// The queue is disposed inside the post() that fails for the 4th time in a pass: the end is over, not disposed.
C.t6QueueOver = async (M) => {
  const N = mkNet(M, L4, undefined, { sync: true });
  const w0 = await real(N, { watch: true });
  let f;
  const out = await strays(async () => {
    f = faults(N, "done", NEVER);
    f.each = (n) => { if (n === 5) N.q.dispose(); };
    push(N, 1);
    await tick();
  });
  assert.deepEqual([f.n, out.length, w0.end.attached], [5, 0, false], "queue over in post 5: no retry, no error");
};

// watch() inside every want post that throws: the count goes on, so it ends.
C.t6WatchWant = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, {});
  let f;
  const out = await strays(async () => {
    f = faults(N, "want", 50);
    f.each = () => w0.end.watch();
    assert.throws(() => w0.end.watch(), (e) => e === f.errs[0], "watch() in every want post: the caller gets the first");
    await run(N);
  });
  assert.deepEqual([f.n, out.length, w0.end.watching], [5, 1, false], "watch() in every want post: it gives up");
};

// unwatch() with no pass due queues none: the caller has the error.
C.t2StopByHand = async (M) => {
  const N = mkNet(M, L4);
  const w0 = await real(N, { watch: true });
  const f = faults(N, "stop", 6);
  const out = await strays(async () => {
    assert.throws(() => w0.end.unwatch(), (e) => e === f.errs[0], "stop by hand: the caller gets it");
    await run(N);
  });
  assert.deepEqual([f.n, out.length, sentBy(w0, "stop").length], [1, 0, 0], "stop by hand: nothing by itself");
};

const TESTS = {
  a1Rewatch: "A1 unwatch() + watch() with a job on its way adds no place",
  a1StaleDone: "A1 a done of a lost worker id frees no place",
  a1Back: "A1 a job handed back is posted again",
  a1DoneUnwatched: "A1 done() of an unwatched end frees the place",
  a1Choice: "A1 the fewest out, then the first that joined",
  a1Inflight: "A1 inflight 3: three out",
  a1WantConstant: "A1 want carries the constant inflight",
  a2Terminate: "A2 terminate() posts the job to another worker before it returns",
  a2DoneCleared: "A2 a finished, unsettled job is re-issued",
  a2Unwatch: "A2 unwatch() hands the inbox back",
  a2LateJob: "A2 a job that arrives after unwatch() goes back",
  a2LeaveRunning: "A2 the job of a leaver runs elsewhere",
  a2Throw: "A2 a throw hands the inbox back and keeps the thrown job",
  a2Payload: "A2 the payload of a re-issue is as pushed",
  a2FreshArrays: "A4 each job post carries a fresh array of exactly n elements",
  a2CutForget: "A2 a loss cut between two turns of its loop goes on",
  a2CutTake: "A2 a drain() cut in the search for a place keeps the job",
  a3Full: "A3 FULL at capacity unsettled jobs, also with no worker",
  a3UnlinkHead: "A3 settle() unlinks the head of the queue",
  a3UnlinkMiddle: "A3 settle() unlinks from the middle",
  a3UnlinkTail: "A3 settle() unlinks the tail",
  a3UnlinkOnly: "A3 settle() unlinks the only job",
  a3Requeued: "A3 a re-queued job settled late",
  a3Front: "A3 a re-issued job goes to the back",
  a4Drain: "A4 drain() by hand",
  a4Again: "A4 want again after unwatch()",
  a4Rejoin: "A4 an end takes only the answer with its own k",
  a4HelloAgain: "A4 a second hello gets no second gen",
  a5Retention: "A5 <= 8 B kept per job",
  a5Tracker: "A5 tracker.size() 0 after 64 cycles",
  a6Modes: "A6 the mode table",
  a6NoShared: "A6 no SharedArrayBuffer and no Atomics call in transfer mode",
  a6EndRefuses: "A6 what the worker's end refuses",
  a6MainNo: "A6 a refusing end gets no job",
  a7JobPost: "A7 a job post that throws: another worker now",
  a7JobPostAlone: "A7 a job post that always throws: one attempt per trigger",
  a7LossPost: "A7 a job post that throws inside terminate()",
  a7GenPost: "A7 a want counts a member whose gen post threw",
  a7SettleInPost: "A7 settle() inside a job post that throws",
  a7DoneAgain: "A7 the same done(ticket) again posts what is owed",
  a7GenCut: "A12 a gen cut short where the pass is queued",
  a7WantPost: "A7 a want post that throws",
  a7DonePost: "A7 a done post that throws",
  a7BackPost: "A7 a back post that throws",
  a7StopPost: "A7 a stop post that throws",
  a8Limit: "A8 maxReissues 0 and 1",
  a8Leave: "A8 a leave does not count",
  a8Back: "A8 a back does not count",
  a9Dispose: "A9 dispose(): order, codes, silence",
  a9DisposeThrow: "A9 dispose() with a post that throws",
  a9Twice: "A9 terminate() twice, then a respawn",
  a9InSrc: "A9 terminate() and dispose() from inside src",
  a9InPost: "A9 dispose() from inside a job post",
  a9Sync: "A9 a transport that delivers inside post()",
  a9JoinThrows: "A9 a join() that throws after the end got a job",
  a9TwoQueues: "A9 two queues on one handle",
  a9TwoEnds: "A9 two ends on one ctx",
  a10Random: "A10 " + RUNS + " random runs",
  a11Codes: "A11 push codes and their order",
  a11Settle: "A11 settle(), tickets, dupes",
  a11Src: "A11 src that throws, pushes, settles",
  a11Options: "A11 main's options",
  a11Join: "A11 join() errors",
  a11EndOptions: "A11 the end's options",
  a11Handler: "A11 onJob's arguments",
  a11Ignored: "A11 wrong messages are ignored",
  a11Done: "A11 done()",
  a11Promise: "A11 a Promise from onJob",
  a11Quiet: "A11 stop and the backs",
  a11Drain: "A11 drain()",
  a11Watch: "A11 watch(), end, dispose()",
  a12Push: "A12 push() at every stack depth",
  a12Settle: "A12 settle() at every stack depth",
  a12Done: "A12 a done message at every stack depth",
  a12Back: "A12 a back message at every stack depth",
  a12Hello: "A12 a hello at every stack depth",
  a12Left: "A12 a left at every stack depth",
  a12Terminate: "A12 terminate() at every stack depth",
  a3Wrap: "A3 the use counter of a slot comes round",
  a7FullPost: "A7 FULL with job posts that threw: push() tries again",
  a7AllBroken: "A7 job posts that throw on every worker: one attempt each",
  a7Poison: "A7 a job whose post always throws, and one handed back, go to the back",
  a8Two: "A8 two jobs given up by one loss",
  a11SettleNone: "A11 settle(-1)",
  a9PushInPost: "A9 push() inside a job post",
  a9LossInPost: "A9 terminate() inside a job post that throws",
  a7PassPosts: "A7 a done and a want post that throw with nobody calling",
  a2DoneOfThrown: "A2 done() of a job whose onJob threw",
  a2CutRun: "A2 a drain() cut at the call of run()",
  a9SyncDone: "A9 a job that arrives inside the post of done",
  a5Gone: "A5 a living queue keeps no terminated handle",
  a5Left: "A5 <= 8 B kept per end that left",
  a1DonePlaces: "A1 one done post says every freed place",
  a8TwoEndsDie: "A8 the jobs of every end of a terminated handle cost a reissue",
  a7BackNobody: "A7 a back post of an unwatched end is made again",
  a7DoneCallPass: "A7 done() with every place taken: the post is made again",
  a11WatchAgain: "A11 watch() while watching says nothing new",
  a11UnwatchFirst: "A11 unwatch() before the pass of watch()",
  a9DisposeDue: "A9 dispose() with a pass due: one left",
  a4WatchNotInside: "A4 onJob does not run inside watch()",
  a4NotInMessage: "A4 onJob does not run inside a message",
  a4PassAll: "A4 a pass runs every job of the inbox",
  t1Want: "T1 a want post that throws 1 to 4 times, 5 times, always",
  t2WantByHand: "T2 want by drain(): the caller gets every error",
  t2Done: "T2 a done post that throws: pass, drain(), done()",
  t2Stop: "T2 a stop post that throws: unwatch(), a throw of onJob",
  t2Back: "T2 a back post that throws: a late job, unwatch()",
  t3Bounded: "T3 a post() that always throws: posts and passes are bounded",
  t4Again: "T4 the count of failures is set back",
  t5Box: "T5 giving up with jobs in the inbox",
  t6JobBetween: "T6 a job between two failures",
  t6Dispose: "T6 dispose() inside the post() that throws",
  t6Unwatch: "T6 unwatch() inside the post() that throws",
  t6Watch: "T6 watch() inside the post() that throws",
  t6WatchAlways: "T6 watch() inside every post() that throws",
  t3Twice: "T3 after giving up, the next call gets four passes again",
  t6QueueOver: "T6 the queue disposed inside the post() that fails in the last pass",
  t6WatchWant: "T6 watch() inside every want post() that throws: the count goes on",
  t2StopByHand: "T2 unwatch() with no pass due queues none",
};

export { C, TESTS, loaded, SRC, catching };

if (process.argv[1] !== undefined && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  const LIVE = loaded(SRC, NS);
  test("every check has a test name", () => {
    assert.deepEqual(Object.keys(TESTS).sort(), Object.keys(C).sort());
  });
  for (const key of Object.keys(TESTS)) test(TESTS[key], { timeout: 30000 }, () => C[key](LIVE));
}
