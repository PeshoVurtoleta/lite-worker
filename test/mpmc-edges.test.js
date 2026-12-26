// Boundary suite of mpmc(), written from README.md "## mpmc", llms.txt and Worker.d.ts
// only. Every expected value is the text's. Public API only.
//
// Rig: a mocked Blob / URL / Worker in this thread (the last tests use real Node threads). Each
// message is cloned at the post, kept in a list, and delivered one at a time. crossOriginIsolated picks the mode of
// "auto". Who writes what a verdict reads: tickets, counters and views are the queue's;
// `jobs` is the list this file's onJob keeps; `tries`, `other` and `flight` are the mock's
// own record of post() calls (they prove what was posted, not what an end did with it).
//
// What this suite cannot see:
// - memory orders, and races of threads that run at once (only the last tests use real threads,
//   one worker at a time);
// - browsers: a browser Worker that lives on after a rejection, real transferables;
// - GC and allocation (torture tier M15); at V8's stack limit, a cut inside a watch's own pass;
// - a ring or counter near its wrap point: only the ticket value is run round (Q3);
// - a lost worker with no memory for the recovery, other than a throwing SharedArrayBuffer (Q4, Q9);
// - a pass that is "due anyway" after done(), unwatch() or drain() threw;
// - whether a job that was settled before it started does run: the text says "can".

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Worker as Thread } from "node:worker_threads";

const NativeURL = globalThis.URL;
const { defineWorker, mailbox, mpmc } = await import("../Worker.js");

const MODES = ["shared", "transfer"];
const turn = () => new Promise((r) => setImmediate(r));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------------- rig --

function typeOf(data) {
  if (data && typeof data === "object") {
    for (const k in data) if (typeof data[k] === "string" && data[k].startsWith("lw:mq:")) return data[k].slice(6);
  }
  return null;
}

class Rig {
  constructor(mode) {
    this.mode = mode;
    this.limit = 3000;
    this.other = 0; // posts that are not the queue's
    this.head = 0; // the next of `flight`; shift() on a long list costs the whole list
    this.flight = []; this.tries = [];
    this.errors = { thrown: [], rejections: [] }; this.seen = { thrown: 0, rejections: 0 };
    this.rules = []; this.workers = []; this.queues = []; this.handles = [];
  }

  // What a listener threw, and what a pass threw. An error that came after the row's last look at
  // its list, or in a list that the row never looked at, fails the row: see inRig().
  get thrown() { return this.look("thrown"); }
  get rejections() { return this.look("rejections"); }
  look(list) { this.seen[list] = this.errors[list].length; return this.errors[list]; }

  // The next `n` posts in `dir` ("up" from a worker, "down" to one) of `type` (null: any) throw.
  fail(dir, type, n = 1, delivered = false) {
    const rule = { dir, type, n, delivered };
    this.rules.push(rule);
    return rule;
  }

  send(dir, w, data) {
    const type = typeOf(data);
    if (!type) this.other++;
    // A worker-side listener that throws: the runtime catches it and posts "error" to main.
    if (dir === "up" && data && data.t === "error") this.errors.thrown.push(new Error(data.d.message));
    if (type) {
      this.tries.push({ dir, type, w });
      for (const r of this.rules) {
        if (r.n > 0 && r.dir === dir && (r.type === null || r.type === type)) {
          r.n--;
          if (r.delivered && !w.dead) this.flight.push({ dir, w, type, data: structuredClone(data) });
          throw new Error("qa: post " + dir + " " + type);
        }
      }
    }
    if (!w.dead) this.flight.push({ dir, w, type, data: structuredClone(data) });
  }

  count(dir, type) { return this.tries.filter((t) => t.dir === dir && (type === undefined || t.type === type)).length; }

  deliver() {
    const m = this.flight[this.head];
    this.flight[this.head++] = null;
    if (this.head === this.flight.length) { this.flight.length = 0; this.head = 0; }
    if (m.w.dead) return;
    const on = m.dir === "down" ? m.w.scope.onmessage : m.w.onmessage;
    if (!on) return;
    try { on.call(m.dir === "down" ? m.w.scope : m.w, { data: m.data }); } catch (e) { this.errors.thrown.push(e); }
  }

  // Deliver until nothing is in flight, microtasks between.
  async pump() {
    for (let i = 0; i < 1000000; i++) {
      await turn();
      if (this.flight.length === 0) return;
      this.deliver();
    }
    assert.fail("the messages never ran out");
  }

  // The same, microtasks only: for long runs in the "transfer" mode.
  async flush() {
    while (this.flight.length > 0) { this.deliver(); await null; }
  }

  async until(cond, what) {
    const t0 = Date.now();
    for (;;) {
      await this.pump();
      if (cond()) return;
      if (Date.now() - t0 > this.limit) assert.fail("never came true: " + what);
      await sleep(1);
    }
  }

  // Only for "nothing more happens": a wake of this thread's own waitAsync is a task.
  async quiet() { await this.pump(); await sleep(5); await this.pump(); }

  member() {
    const h = defineWorker((ctx) => { self.qaBoot(ctx); });
    this.handles.push(h);
    const m = { h, w: null, get ctx() { return this.w.ctx; } };
    this.spawn(m);
    return m;
  }

  spawn(m) { m.h.spawn(); m.w = this.workers[this.workers.length - 1]; }

  queue(layout = { capacity: 4, words: 2 }, options) {
    const q = mpmc(layout, options);
    this.queues.push(q);
    return q;
  }

  // A worker's end. `e.act(job, view, offset)` is what onJob returns.
  end(m, options = {}, layout = { capacity: 4, words: 2 }) {
    const e = { jobs: [], act: null, end: null, data: () => e.jobs.map((j) => j.data[0]) };
    e.end = m.ctx.mpmc(layout, {
      ...options,
      onJob(view, offset, length, ticket) {
        const job = { t: ticket, offset, length, view, data: Array.from(view.subarray(offset, offset + length)) };
        e.jobs.push(job);
        return e.act ? e.act(job, view, offset) : undefined;
      }
    });
    return e;
  }

  // A joined worker with an end, built before (`early`) or after join().
  async joined(q, options, layout, early = false) {
    const m = this.member();
    let e;
    if (early) { e = this.end(m, options, layout); await this.pump(); q.join(m.h); }
    else { q.join(m.h); await this.pump(); e = this.end(m, options, layout); }
    await this.pump();
    e.m = m;
    return e;
  }

  // drain() until two calls in a row find nothing (messages: the first one asks).
  async drainAll(e) {
    let total = 0;
    for (let empty = 0; empty < 2;) {
      const n = e.end.drain();
      total += n;
      empty = n === 0 ? empty + 1 : 0;
      await this.pump();
    }
    return total;
  }
}

async function inRig(mode, fn) {
  const rig = new Rig(mode);
  const real = { Blob: globalThis.Blob, Worker: globalThis.Worker, make: NativeURL.createObjectURL, revoke: NativeURL.revokeObjectURL, wait: Atomics.waitAsync, sab: globalThis.SharedArrayBuffer };
  const coi = Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated");
  const listeners = process.listeners("unhandledRejection");
  const sources = new Map();
  let urlN = 0;
  process.removeAllListeners("unhandledRejection");
  process.on("unhandledRejection", (e) => { rig.errors.rejections.push(e); });
  globalThis.crossOriginIsolated = mode === "shared";
  globalThis.Blob = class { constructor(parts) { this.src = parts.join(""); } };
  NativeURL.createObjectURL = (b) => { const u = "blob:mq-edges/" + ++urlN; sources.set(u, b.src); return u; };
  NativeURL.revokeObjectURL = (u) => { sources.delete(u); };
  globalThis.Worker = class {
    constructor(url) {
      const w = this;
      w.onmessage = null; w.onerror = null; w.onmessageerror = null; w.dead = false; w.ctx = null;
      w.scope = { onmessage: null, close() { w.dead = true; }, postMessage: (d) => rig.send("up", w, d), qaBoot: (ctx) => { w.ctx = ctx; } };
      rig.workers.push(w);
      new Function("self", sources.get(url))(w.scope);
    }
    postMessage(d) { rig.send("down", this, d); }
    terminate() { this.dead = true; }
  };
  try {
    await fn(rig);
    await turn();
    for (const list in rig.seen) assert.deepEqual(rig.errors[list].slice(rig.seen[list]).map(String), [], list + ": errors that this row did not ask about");
  } finally {
    rig.rules.length = 0;
    Atomics.waitAsync = real.wait;
    globalThis.SharedArrayBuffer = real.sab;
    for (const q of rig.queues) { try { q.dispose(); } catch { /* a transport of the test's */ } }
    await rig.pump();
    for (const h of rig.handles) h.destroy();
    await turn();
    globalThis.Blob = real.Blob; globalThis.Worker = real.Worker;
    NativeURL.createObjectURL = real.make; NativeURL.revokeObjectURL = real.revoke;
    if (coi) Object.defineProperty(globalThis, "crossOriginIsolated", coi); else delete globalThis.crossOriginIsolated;
    process.removeAllListeners("unhandledRejection");
    for (const l of listeners) process.on("unhandledRejection", l);
  }
}

// One row in both modes.
function both(name, fn) {
  for (const mode of MODES) test(name + " [" + mode + "]", () => inRig(mode, fn));
}

// A control: the same check, on a wrong API or with a wrong value, must fail with its own message.
async function mustFail(run, message) {
  await assert.rejects(async () => run(), (e) => e instanceof assert.AssertionError && message.test(e.message), "the control did not fail with " + message);
}

const sorted = (a) => [...a].sort((x, y) => x - y);
const isUsage = (e) => e instanceof Error && !(e instanceof ReferenceError) && !(e instanceof assert.AssertionError);

test("rig control: an error in one list fails a row that looked only at the other, or looked before it came", async () => {
  for (const [list, other] of [["thrown", "rejections"], ["rejections", "thrown"]]) {
    await mustFail(() => inRig("transfer", async (rig) => {
      assert.equal(rig[list].length, 0);
      rig.errors[list].push(new Error("qa: hidden"));
      assert.equal(rig[other].length, 0);
    }), new RegExp(list + ": errors that this row did not ask about"));
  }
});

// ------------------------------------------------------- Q1 layout, options --

function refuses(build, what) {
  let made = null;
  try { made = build(); } catch (e) { assert.ok(isUsage(e), what + " threw the wrong kind: " + e); return; }
  if (made && made.dispose) made.dispose();
  assert.fail("accepted: " + what);
}

const BAD_CAPACITY = [0, 1, -1, -0, 3, 5, 6, 2.5, 65535, 65537, 131072, 2 ** 30, 2 ** 31 - 1, 2 ** 31, 2 ** 32 - 1, 2 ** 32, 2 ** 32 + 4, 2 ** 53 - 1, 2 ** 53, NaN, Infinity, null, undefined];

both("Q1 capacity: a power of two, 2 to 65,536, at both ends", async (rig) => {
  for (const capacity of [2, 4, 32768, 65536]) {
    const q = rig.queue({ capacity, words: 1 });
    const e = await rig.joined(q, {}, { capacity, words: 1 });
    assert.equal(q.workers, 1, "capacity " + capacity + " connects");
    assert.equal(q.push([capacity], 0), 0);
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [capacity]);
  }
  const m = rig.member();
  for (const capacity of BAD_CAPACITY) {
    refuses(() => mpmc({ capacity, words: 1 }), "main capacity " + capacity);
    refuses(() => m.ctx.mpmc({ capacity, words: 1 }, { onJob() {} }), "worker capacity " + capacity);
  }
  for (const layout of [null, undefined, {}]) refuses(() => mpmc(layout), "layout " + layout);
});

both("Q1 words: an integer, 1 or more, at most 2^30 bytes of shared memory", async (rig) => {
  const m = rig.member();
  for (const words of [0, -1, -0, 1.5, NaN, Infinity, null, undefined, 2 ** 30, 2 ** 31, 2 ** 32, 2 ** 32 + 1, 2 ** 53]) {
    refuses(() => mpmc({ capacity: 2, words }), "main words " + words);
    refuses(() => m.ctx.mpmc({ capacity: 2, words }, { onJob() {} }), "worker words " + words);
  }
  // capacity x words x the size of an element already passes 2^30 bytes.
  refuses(() => mpmc({ capacity: 65536, words: 4097 }), "i32 past 2^30 bytes");
  refuses(() => mpmc({ capacity: 2, words: 2 ** 26 + 1, type: "f64" }), "f64 past 2^30 bytes");
  const layout = { capacity: 2, words: 1024 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  const src = Int32Array.from({ length: 1025 }, (_, i) => i + 1);
  assert.equal(q.push(src, 1), 0, "a length left out is words");
  await rig.drainAll(e);
  assert.equal(e.jobs[0].length, 1024);
  assert.deepEqual(e.jobs[0].data, Array.from(src.subarray(1)));
});

both("Q1 type: i32 stores ToInt32 unchecked, f64 is exact, nothing else is a type", async (rig) => {
  const given = [NaN, 1.5, -1.5, 2 ** 32 + 5, -1, -0, 2 ** 30, 2 ** 31 - 1, 2 ** 31, 2 ** 32 - 1, 2 ** 32, 2 ** 53 - 1, 2 ** 53, Infinity, -Infinity, "7", undefined, null];
  const i32 = [0, 1, -1, 5, -1, 0, 1073741824, 2147483647, -2147483648, -1, 0, -1, 0, 0, 0, 7, 0, 0];
  const f64 = [NaN, 1.5, -1.5, 4294967301, -1, -0, 1073741824, 2147483647, 2147483648, 4294967295, 4294967296, 9007199254740991, 9007199254740992, Infinity, -Infinity, 7, NaN, 0];
  for (const [type, want, Array_] of [["i32", i32, Int32Array], [undefined, i32, Int32Array], ["f64", f64, Float64Array]]) {
    const layout = { capacity: 2, words: given.length, type };
    const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
    assert.equal(q.push(given, 0), 0);
    await rig.drainAll(e);
    assert.ok(e.jobs[0].view instanceof Array_, type + " view");
    want.forEach((v, i) => assert.ok(Object.is(e.jobs[0].data[i], v), type + " of " + given[i] + " at " + i + ": " + e.jobs[0].data[i]));
    q.dispose();
  }
  const m = rig.member();
  for (const type of ["u32", "f32", "I32", "", 0]) {
    refuses(() => mpmc({ capacity: 2, words: 1, type }), "main type " + type);
    refuses(() => m.ctx.mpmc({ capacity: 2, words: 1, type }, { onJob() {} }), "worker type " + type);
  }
});

both("Q1 id: 0 (the default) to 2^30 - 1, the same at both ends", async (rig) => {
  const m = rig.member();
  for (const id of [-1, 1.5, NaN, Infinity, 2 ** 30, 2 ** 31, 2 ** 31 - 1, 2 ** 32 - 1, 2 ** 32, 2 ** 53, "1"]) {
    refuses(() => mpmc({ capacity: 2, words: 1 }, { id }), "main id " + id);
    refuses(() => m.ctx.mpmc({ capacity: 2, words: 1 }, { id, onJob() {} }), "worker id " + id);
  }
  for (const [main, worker] of [[undefined, 0], [0, undefined], [-0, 0], [1, 1], [2 ** 30 - 2, 2 ** 30 - 2], [2 ** 30 - 1, 2 ** 30 - 1]]) {
    const q = rig.queue(undefined, { id: main }), e = await rig.joined(q, { id: worker });
    assert.deepEqual([q.workers, e.end.attached], [1, true], "ids " + main + " / " + worker);
    q.dispose();
  }
  for (const [main, worker] of [[0, 1], [1, 0], [2 ** 30 - 1, 2 ** 30 - 2]]) {
    const q = rig.queue(undefined, { id: main }), e = await rig.joined(q, { id: worker });
    assert.deepEqual([q.workers, e.end.attached], [0, false], "ids " + main + " / " + worker + " do not meet");
    e.end.dispose();
    q.dispose();
  }
});

both("Q1 maxReissues: an integer, 0 or more", async (rig) => {
  for (const maxReissues of [-1, 1.5, -0.5, NaN, Infinity, "1", null]) {
    refuses(() => mpmc({ capacity: 2, words: 1 }, { maxReissues }), "maxReissues " + maxReissues);
  }
  // A large limit must be a limit that is not reached, not one that wraps to a small one.
  for (const maxReissues of [1, 2 ** 30, 2 ** 31, 2 ** 32, 2 ** 53 - 1, 2 ** 53, undefined]) {
    const q = rig.queue(undefined, { maxReissues }), e = await rig.joined(q);
    e.act = () => true;
    q.push([1], 0);
    await rig.drainAll(e);
    assert.equal(e.jobs.length, 1);
    e.m.h.terminate();
    assert.deepEqual([q.takeExhausted(), q.reissued], [-1, 1], "maxReissues " + maxReissues);
    q.dispose();
  }
  for (const maxReissues of [0, -0]) {
    const q = rig.queue(undefined, { maxReissues }), e = await rig.joined(q);
    e.act = () => true;
    q.push([1], 0);
    await rig.drainAll(e);
    e.m.h.terminate();
    assert.equal(q.takeExhausted(), q.ticket, "maxReissues " + maxReissues);
  }
});

both("Q1 inflight 1 to capacity (default 1), onJob required, wake", async (rig) => {
  const layout = { capacity: 4, words: 1 };
  const m = rig.member();
  for (const inflight of [0, -1, -0, 1.5, NaN, Infinity, 5, 2 ** 30, 2 ** 31, 2 ** 32, 2 ** 32 + 1, 2 ** 53, null]) {
    refuses(() => m.ctx.mpmc(layout, { inflight, onJob() {} }), "inflight " + inflight);
  }
  for (const options of [undefined, {}, { onJob: null }, { onJob: 1 }]) refuses(() => m.ctx.mpmc(layout, options), "no onJob");
  refuses(() => m.ctx.mpmc(layout, { wake: "never", onJob() {} }), "wake never");
  for (const [inflight, want] of [[undefined, 1], [1, 1], [3, 3], [4, 4]]) {
    const q = rig.queue(layout), e = await rig.joined(q, { inflight }, layout);
    e.act = () => true;
    for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0);
    await rig.drainAll(e);
    assert.equal(e.jobs.length, want, "inflight " + inflight);
    q.dispose();
  }
});

both("Q1 mode: 'transfer' always sends messages, 'shared' needs isolation, nothing else is a mode", async (rig) => {
  refuses(() => mpmc({ capacity: 2, words: 1 }, { mode: "sab" }), "mode sab");
  assert.equal(rig.queue().mode, rig.mode, "auto");
  assert.equal(rig.queue(undefined, { mode: "auto" }).mode, rig.mode);
  const t = rig.queue(undefined, { mode: "transfer", id: 1 });
  assert.equal(t.mode, "transfer");
  const e = await rig.joined(t, { id: 1 });
  t.push([7], 0);
  await rig.drainAll(e);
  assert.equal(rig.count("down", "job"), 1, "a job message");
  assert.deepEqual([e.jobs[0].offset, t.held], [0, 0]);
  if (rig.mode === "transfer") {
    assert.throws(() => mpmc({ capacity: 2, words: 1 }, { mode: "shared" }), isUsage);
  } else {
    const s = rig.queue(undefined, { mode: "shared" });
    assert.equal(s.mode, "shared");
    globalThis.crossOriginIsolated = false;
    assert.equal(s.mode, "shared", "fixed at construction");
    assert.equal(t.mode, "transfer");
    assert.throws(() => mpmc({ capacity: 2, words: 1 }, { mode: "shared" }), isUsage);
  }
});

both("Q1 main's end is the export, there is no handle.mpmc(); only main pushes", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  assert.equal(e.m.h.mpmc, undefined);
  assert.equal(typeof e.m.h.mailbox, "function");
  assert.equal(e.end.push, undefined);
});

// Ends that differ from a main of { capacity: 4, words: 2, type: "i32" }.
const OTHER = [{ capacity: 8, words: 2 }, { capacity: 2, words: 2 }, { capacity: 4, words: 3 }, { capacity: 4, words: 1 }, { capacity: 4, words: 2, type: "f64" }];

async function refusedLayout(rig, layout, early) {
  const q = rig.queue({ capacity: 4, words: 2, type: "i32" });
  const e = await rig.joined(q, {}, layout, early);
  assert.equal(q.push([1], 0), 0);
  if (e.end.watch()) await rig.quiet();
  await rig.drainAll(e);
  assert.deepEqual([q.workers, e.end.attached, e.jobs.length, q.pending], [0, false, 0, 1], "workers, attached, jobs, pending");
  q.dispose();
  e.m.h.terminate();
}

both("Q1 an end with another layout or type is refused: workers 0, attached false", async (rig) => {
  for (const layout of OTHER) for (const early of [false, true]) await refusedLayout(rig, layout, early);
});

both("Q1 control: an end with the same layout fails the refusal check", async (rig) => {
  await mustFail(() => refusedLayout(rig, { capacity: 4, words: 2 }, false), /workers, attached, jobs, pending/);
});

test("Q1 the shared memory has a second copy of every payload on main", () => inRig("shared", async (rig) => {
  const layout = { capacity: 1024, words: 2048, type: "f64" }, bytes = 1024 * 2048 * 8;
  const grown = (mode) => {
    const before = process.memoryUsage().arrayBuffers;
    const q = rig.queue(layout, { mode });
    const d = process.memoryUsage().arrayBuffers - before;
    q.dispose();
    return d;
  };
  const shared = grown("shared");
  assert.ok(shared >= 2 * bytes, "shared grew " + shared);
  assert.ok(shared < 3 * bytes, "shared grew " + shared);
  // Control: the message queue holds one copy, so the same floor is not met.
  assert.ok(grown("transfer") < 2 * bytes);
}));

// --------------------------------------------------------------- Q2 codes --

const README = readFileSync(new NativeURL("../README.md", import.meta.url), "utf8");
const SECTION = README.slice(README.indexOf("\n## mpmc --"), README.indexOf("\n## adoptCanvas"));
const ROWS = [...SECTION.matchAll(/^\| `mailbox\.([A-Z_]+)` \| (\d+) \|/gm)].map((m) => [m[1], Number(m[2])]);

test("Q2 the code table of README: four rows, each name is its number in mailbox", () => {
  assert.deepEqual(ROWS, [["OK", 0], ["FULL", 1], ["SLOT_TOO_SMALL", 3], ["RETIRED", 4]]);
  for (const [name, n] of ROWS) assert.equal(mailbox[name], n, "mailbox." + name);
  for (const [name] of ROWS) assert.equal(mpmc[name], undefined, "mpmc has no " + name);
  assert.deepEqual(Object.keys(mpmc), [], "mpmc has no constants");
});

async function codes(rig, q) {
  const code = Object.fromEntries(ROWS);
  const e = await rig.joined(q);
  assert.equal(e.m.ctx.mpmc.OK, undefined);
  for (const [name] of ROWS) assert.equal(q[name], undefined);
  const state = () => [q.ticket, q.pending, q.held];
  const refused = (length, what) => {
    const before = state();
    assert.equal(q.push([9, 9], 0, length), code.SLOT_TOO_SMALL, "SLOT_TOO_SMALL for " + what);
    assert.deepEqual(state(), before, "a refusal leaves ticket and pending, " + what);
  };
  const bad = [3, -1, 1.5, -0.5, NaN, Infinity, -Infinity, null, "1", 2 ** 30, 2 ** 31 - 1, 2 ** 31, 2 ** 32 - 1, 2 ** 32, 2 ** 32 + 1, 2 ** 53 - 1, 2 ** 53];
  for (const length of bad) refused(length, "length " + String(length));
  const took = [];
  for (const length of [0, -0, 1, 2]) {
    assert.equal(q.push([5, 6], 0, length), code.OK, "OK for length " + length);
    took.push(q.ticket);
  }
  const full = state();
  assert.equal(q.push([9, 9], 0, 1), code.FULL, "FULL at capacity");
  assert.deepEqual(state(), full, "a refusal leaves ticket and pending, FULL");
  for (const length of bad) assert.notEqual(q.push([9, 9], 0, length), code.OK);
  assert.deepEqual(state(), full);
  await rig.drainAll(e);
  assert.deepEqual(e.jobs.map((j) => j.data), [[], [], [5], [5, 6]], "nothing of a refused push arrives");
  assert.equal(q.push([9], 0, 1), code.FULL, "taken and not settled still fills the queue");
  for (const t of took) assert.equal(q.settle(t), true);
  assert.equal(q.push([8], 0, 1), code.OK, "push it again later");
  const last = q.ticket;
  q.dispose();
  for (const length of [0, 1, 2]) assert.equal(q.push([9, 9], 0, length), code.RETIRED, "RETIRED after dispose()");
  assert.deepEqual([q.ticket, q.pending], [last, null]);
}

both("Q2 each code by its case; a refusal leaves ticket and pending as they were", async (rig) => {
  await codes(rig, rig.queue());
});

both("Q2 control: a push() that truncates the length fails the check", async (rig) => {
  const q = rig.queue();
  const wrong = new Proxy(q, {
    get(t, k) {
      if (k === "push") return (src, offset, length) => t.push(src, offset, length === 1.5 ? 1 : length);
      return t[k];
    }
  });
  await mustFail(() => codes(rig, wrong), /SLOT_TOO_SMALL for length 1\.5/);
});

// ------------------------------------------- Q3 ticket, settle, the counts --

both("Q3 ticket, settle(), dupes, pending", async (rig) => {
  const q = rig.queue();
  assert.deepEqual([q.ticket, q.pending, q.held, q.workers, q.reissued, q.dupes, q.takeExhausted()], [-1, 0, 0, 0, 0, 0, -1]);
  assert.equal(q.settle(-1), false, "-1 is no job");
  assert.equal(q.settle(0), false, "nothing was accepted");
  assert.equal(q.dupes, 2);
  const tickets = [];
  for (let i = 0; i < 4; i++) {
    assert.equal(q.push([i], 0), 0);
    assert.equal(q.ticket >= 0 && q.ticket < 2 ** 30 && Number.isInteger(q.ticket), true, "ticket " + q.ticket);
    tickets.push(q.ticket);
    assert.equal(q.pending, i + 1);
  }
  assert.equal(new Set(tickets).size, 4);
  // null is not zero: none of these is the number of a job.
  const not = [null, undefined, NaN, false, "", "0", [], -1, 0.5, 2 ** 30, 2 ** 31, 2 ** 32, 2 ** 53, Infinity];
  for (const t of tickets) not.push(t + 0.5, t + 2 ** 30, t + 2 ** 32, t - 2 ** 32, String(t), [t]);
  let dupes = 2;
  for (const t of not) {
    assert.equal(q.settle(t), false, "settle(" + JSON.stringify(t) + " " + typeof t + ")");
    assert.equal(q.dupes, ++dupes);
  }
  assert.equal(q.pending, 4);
  for (const t of tickets) {
    assert.equal(q.settle(t), true);
    assert.equal(q.settle(t), false, "once per accepted job");
    assert.equal(q.dupes, ++dupes);
  }
  assert.equal(q.pending, 0);
  q.dispose();
  assert.strictEqual(q.pending, null, "null after dispose(), not 0");
  assert.equal(q.settle(tickets[0]), false);
});

both("Q3 held: it rises and falls; pending and held fill the queue", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q, { inflight: 4 });
  e.act = () => true;
  for (let i = 0; i < 4; i++) q.push([i], 0);
  await rig.drainAll(e);
  assert.deepEqual([e.jobs.length, q.pending, q.held], [4, 4, 0]);
  const shared = rig.mode === "shared";
  for (let i = 0; i < 4; i++) {
    assert.equal(q.settle(e.jobs[i].t), true);
    assert.deepEqual([q.pending, q.held], [3 - i, shared ? i + 1 : 0], "a worker still reads it");
  }
  if (shared) {
    assert.equal(q.push([9], 0), 1, "held alone fills the queue");
    e.end.done(e.jobs[0].t);
    await rig.pump();
    assert.equal(q.held, 3);
    assert.equal(q.push([9], 0), 0);
    assert.deepEqual([q.pending, q.held, q.push([9], 0)], [1, 3, 1], "pending + held = capacity");
    for (let i = 1; i < 4; i++) e.end.done(e.jobs[i].t);
    assert.equal(q.held, 0);
  } else {
    for (let i = 0; i < 4; i++) assert.equal(q.push([9], 0), 0, "held is 0 on messages: the slots are free");
    assert.equal(q.held, 0);
  }
});

both("Q3 a job settled before a worker took it: held, then free", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  q.push([3], 0);
  assert.equal(q.settle(q.ticket), true);
  const shared = rig.mode === "shared";
  assert.deepEqual([q.pending, q.held], [0, shared ? 1 : 0], "has not taken it");
  await rig.drainAll(e);
  assert.deepEqual([q.pending, q.held], [0, 0]);
  // It can still run ("settle() does not cancel a job"), once, and its result is a duplicate.
  assert.ok(e.jobs.length <= 1);
  for (const j of e.jobs) assert.equal(q.settle(j.t), false);
  assert.deepEqual([q.dupes, q.pending], [e.jobs.length, 0]);
  for (let i = 0; i < 4; i++) assert.equal(q.push([i], 0), 0);
});

both("Q3 workers and reissued; mode stays", async (rig) => {
  const q = rig.queue();
  const a = await rig.joined(q), b = await rig.joined(q, {}, undefined, true);
  assert.deepEqual([q.workers, q.reissued], [2, 0]);
  a.end.dispose();
  await rig.pump();
  assert.equal(q.workers, 1, "left");
  b.m.h.terminate();
  assert.equal(q.workers, 0, "terminated");
  assert.deepEqual([q.reissued, q.mode], [0, rig.mode], "no job, nothing issued again");
});

// One slot is free, all others are pending: each cycle is one more use of that slot.
async function aroundTheTicket(rig, capacity) {
  const uses = 2 ** 30 / capacity, layout = { capacity, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, { inflight: capacity }, layout);
  for (let i = 0; i < capacity - 1; i++) q.push([i], 0);
  if (rig.mode === "transfer") { e.end.drain(); await rig.flush(); }
  e.end.drain();
  await rig.flush();
  assert.deepEqual([e.jobs.length, q.pending, q.held], [capacity - 1, capacity - 1, 0]);
  const seen = new Set();
  let first = -1;
  const use = async (i) => {
    assert.equal(q.push([i], 0), 0);
    const t = q.ticket;
    if (rig.mode === "transfer") await rig.flush();
    e.jobs.length = 0;
    assert.equal(e.end.drain(), 1);
    if (rig.mode === "transfer") await rig.flush();
    assert.equal(e.jobs[0].t, t);
    return t;
  };
  for (let i = 0; i < uses; i++) {
    const t = await use(i);
    if (i === 0) first = t;
    else assert.equal(q.settle(first), false, "a late duplicate within the limit");
    assert.ok(t >= 0 && t < 2 ** 30, "ticket below 2^30: " + t);
    seen.add(t);
    assert.equal(q.settle(t), true);
  }
  assert.equal(seen.size, uses, "no value comes back before 2^30 / capacity uses");
  const again = await use(0);
  assert.equal(again, first, "the value comes back after 2^30 / capacity uses");
  assert.equal(q.settle(first), true, "and a duplicate that late settles the wrong job");
  assert.equal(q.settle(again), false);
  assert.equal(q.pending, capacity - 1);
}

both("Q3 a ticket value comes back after 16,384 uses of its slot at capacity 65,536", async (rig) => {
  await aroundTheTicket(rig, 65536);
});

test("Q3 the same at capacity 1,024: 1,048,576 uses", () => inRig("shared", (rig) => aroundTheTicket(rig, 1024)));

both("Q3 control: a queue whose settle() takes a value twice fails the check", async (rig) => {
  const real = rig.queue.bind(rig);
  rig.queue = (...a) => {
    const q = real(...a);
    return new Proxy(q, { get(t, k) { return k === "settle" ? (x) => t.settle(x) || true : t[k]; } });
  };
  await mustFail(() => aroundTheTicket(rig, 65536), /a late duplicate within the limit/);
});

// --------------------------------------------- Q4 maxReissues, takeExhausted --

// `lose` terminations of a worker that has the one job. Returns what takeExhausted() then gives.
async function killRounds(rig, q, lose) {
  assert.equal(q.push([7], 0), 0);
  const t = q.ticket;
  for (let i = 0; i < lose; i++) {
    const e = await rig.joined(q);
    e.act = () => true;
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [7], "round " + i + " has the job");
    assert.equal(q.takeExhausted(), -1, "not given up while it runs");
    e.m.h.terminate();
  }
  return t;
}

async function givenUpAfter(rig, q, maxReissues) {
  const t = await killRounds(rig, q, maxReissues + 1);
  assert.equal(q.takeExhausted(), t, "given up after " + maxReissues);
  assert.equal(q.takeExhausted(), -1, "once each");
  assert.deepEqual([q.pending, q.reissued], [1, maxReissues], "pending, reissued");
  const e = await rig.joined(q);
  await rig.drainAll(e);
  assert.equal(e.jobs.length, 0, "it runs no more");
  assert.equal(q.settle(t), true);
  assert.equal(q.settle(t), false);
  assert.deepEqual([q.pending, q.takeExhausted()], [0, -1]);
}

for (const n of [0, 1, 2, 3]) {
  both("Q4 maxReissues " + n + ": given up after " + n + " repeats, once each, kept until settle()", async (rig) => {
    await givenUpAfter(rig, rig.queue(undefined, { maxReissues: n }), n);
  });
}

both("Q4 control: the check of limit 1 fails on a queue with limit 2", async (rig) => {
  await mustFail(() => givenUpAfter(rig, rig.queue(undefined, { maxReissues: 2 }), 1), /given up after 1/);
});

both("Q4 no maxReissues: no limit", async (rig) => {
  const q = rig.queue();
  await killRounds(rig, q, 40);
  assert.deepEqual([q.takeExhausted(), q.pending, q.reissued], [-1, 1, 40]);
});

// The count is of one ticket value: another job in the same slot starts at 0.
both("Q4 a new job in the slot of a job that was lost once does not have its count", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 1 });
  const t = await killRounds(rig, q, 1);
  assert.equal(q.settle(t), true);
  const e = await rig.joined(q, { inflight: 4 });
  e.act = () => true;
  await rig.drainAll(e);
  for (const j of e.jobs.splice(0)) e.end.done(j.t);
  await rig.pump();
  const tickets = [];
  for (let i = 0; i < 4; i++) { assert.equal(q.push([i], 0), 0); tickets.push(q.ticket); }
  assert.ok(tickets.some((x) => x !== t && x % 4 === t % 4), "one of them has that slot");
  await rig.drainAll(e);
  assert.equal(e.jobs.length, 4);
  e.m.h.terminate();
  assert.deepEqual([q.takeExhausted(), q.reissued], [-1, 5], "one repeat each is allowed");
});

both("Q4 a given-up job stays given up when another worker is lost", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 });
  const t = await killRounds(rig, q, 1);
  assert.equal(q.takeExhausted(), t);
  const b = await rig.joined(q);
  b.act = () => true;
  q.push([8], 0);
  await rig.drainAll(b);
  assert.deepEqual(b.data(), [8]);
  b.m.h.terminate();
  assert.deepEqual([q.takeExhausted(), q.takeExhausted()], [q.ticket, -1], "once each");
  const c = await rig.joined(q);
  await rig.drainAll(c);
  assert.deepEqual([c.jobs.length, q.pending, q.reissued], [0, 2, 0], "they run no more");
});

both("Q4 the count of a job stays when a worker without it is lost in between", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 1 });
  const t = await killRounds(rig, q, 1);
  const a = await rig.joined(q, { inflight: 2 }), b = await rig.joined(q);
  a.act = () => true;
  assert.equal(q.push([8], 0), 0);
  await rig.drainAll(a);
  assert.deepEqual(sorted(a.data()), [7, 8]);
  b.m.h.terminate();
  await rig.pump();
  assert.equal(q.takeExhausted(), -1);
  a.m.h.terminate();
  assert.deepEqual([q.takeExhausted(), q.takeExhausted(), q.reissued], [t, -1, 2], "7 given up after 1; 8 had none, it runs again");
});

both("Q4 a given-up job that nobody asked for yet is not forgotten when another worker is lost", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 });
  const t = await killRounds(rig, q, 1);
  const b = await rig.joined(q);
  b.m.h.terminate();
  assert.deepEqual([q.takeExhausted(), q.takeExhausted()], [t, -1], "once each");
});

test("Q4 no memory for the recovery at terminate(): the job is given up later", () => inRig("shared", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 }), a = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  const t = q.ticket;
  await rig.drainAll(a);
  const real = globalThis.SharedArrayBuffer;
  globalThis.SharedArrayBuffer = class { constructor() { throw new RangeError("qa: no memory"); } };
  a.m.h.terminate();
  globalThis.SharedArrayBuffer = real;
  assert.equal(q.takeExhausted(), -1, "not yet");
  assert.equal(q.push([2], 0), 0);
  assert.deepEqual([q.takeExhausted(), q.takeExhausted()], [t, -1], "ask in your loop too");
}));

both("Q4 nobody asks: the slots stay taken and push() ends at FULL", async (rig) => {
  const layout = { capacity: 2, words: 1 };
  const q = rig.queue(layout, { maxReissues: 0 });
  const tickets = [];
  for (let i = 0; i < 2; i++) { q.push([i], 0); tickets.push(q.ticket); }
  const a = await rig.joined(q, { inflight: 2 }, layout);
  a.act = () => true;
  await rig.drainAll(a);
  a.m.h.terminate();
  const b = await rig.joined(q, {}, layout);
  await rig.drainAll(b);
  assert.deepEqual([q.push([5], 0), q.pending, q.held, b.jobs.length], [1, 2, 0, 0]);
  const got = [q.takeExhausted(), q.takeExhausted(), q.takeExhausted()];
  assert.deepEqual(sorted(got), [-1, ...sorted(tickets)], "each once");
  assert.equal(q.push([5], 0), 1, "asking does not free the slot");
  q.settle(got[0]);
  assert.equal(q.push([5], 0), 0, "settle() does");
  await rig.drainAll(b);
  assert.deepEqual(b.data(), [5]);
});

both("Q4 an end that leaves by dispose() does not count", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 });
  q.push([7], 0);
  for (let i = 0; i < 4; i++) {
    const e = await rig.joined(q);
    e.act = () => true;
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [7], "run " + i);
    e.end.dispose();
    await rig.pump();
    assert.equal(q.takeExhausted(), -1);
  }
  assert.equal(q.reissued, 4);
});

both("Q4 a throw does not count", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 }), e = await rig.joined(q);
  e.act = () => { throw new Error("job"); };
  q.push([7], 0);
  let thrown = 0;
  for (let i = 0; i < 6 && thrown < 4; i++) {
    try { e.end.drain(); } catch (err) { assert.equal(err.message, "job"); thrown++; }
    await rig.pump();
  }
  assert.deepEqual([thrown, e.jobs.length, q.takeExhausted(), q.pending, q.reissued], [4, 4, -1, 1, 0]);
});

both("Q4 a job that was not taken: messages count it once sent, shared memory does not", async (rig) => {
  // Two ways: the job message has arrived and waits for a drain(), or is still under way.
  for (const arrived of [true, false]) {
    const q = rig.queue(undefined, { maxReissues: 0 }), e = await rig.joined(q);
    e.end.drain();
    await rig.pump();
    q.push([7], 0);
    if (arrived) await rig.pump();
    assert.equal(e.jobs.length, 0, "not started");
    e.m.h.terminate();
    const sent = rig.mode === "transfer";
    assert.equal(q.takeExhausted(), sent ? q.ticket : -1, "arrived " + arrived);
    const b = await rig.joined(q);
    await rig.drainAll(b);
    assert.deepEqual(b.data(), sent ? [] : [7]);
    q.dispose();
  }
});

both("Q4 a given-up job that is settled before takeExhausted() is asked", async (rig) => {
  const q = rig.queue(undefined, { maxReissues: 0 });
  const t = await killRounds(rig, q, 1);
  assert.equal(q.settle(t), true, "a result that comes late still settles");
  // The job has ended: there is nothing left to give up, and the loop of README's replace() has no job to reject.
  assert.equal(q.takeExhausted(), -1);
  assert.equal(q.pending, 0);
});

// --------------------------------------------------------------- Q5 onJob --

both("Q5 view, offset, length: the payload of each job, length 0 to words", async (rig) => {
  for (const [type, Array_] of [["i32", Int32Array], ["f64", Float64Array]]) {
    const layout = { capacity: 8, words: 3, type };
    const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
    const src = Array_.from([10, 11, 12, 13, 14, 15]);
    const cases = [[0, 0], [1, 1], [2, 2], [3, 3], [5, 1], [6, 0]];
    for (const [offset, length] of cases) assert.equal(q.push(src, offset, length), 0);
    assert.equal(q.push(src, 3), 0);
    await rig.drainAll(e);
    assert.deepEqual(e.jobs.map((j) => j.data), [...cases.map(([o, n]) => Array.from(src.subarray(o, o + n))), [13, 14, 15]]);
    for (const j of e.jobs) {
      assert.ok(j.view instanceof Array_);
      assert.ok(j.offset >= 0 && j.offset + j.length <= j.view.length, "inside the view");
      if (rig.mode === "transfer") assert.equal(j.offset, 0, "offset is 0 on messages");
    }
    q.dispose();
  }
});

both("Q5 src and offset are not checked; src null throws only when there is something to copy", async (rig) => {
  const q = rig.queue({ capacity: 16, words: 2 }), e = await rig.joined(q, {}, { capacity: 16, words: 2 });
  for (const offset of [-1, NaN, 1.5, 2 ** 32, 2 ** 53, null, undefined]) assert.equal(q.push([4, 5], offset, 1), 0, "offset " + offset);
  assert.equal(q.push([1], 5), 0, "past the end");
  assert.equal(q.push(null, 0, 0), 0, "nothing to copy");
  assert.equal(q.push(undefined, 0, 0), 0);
  await rig.drainAll(e);
  assert.equal(e.jobs.length, 10);
  assert.deepEqual(e.jobs[7].data, [0, 0], "ToInt32 of what is not there");
  const before = [q.ticket, q.pending];
  for (const src of [null, undefined]) {
    assert.throws(() => q.push(src, 0), TypeError);
    assert.throws(() => q.push(src, 0, 1), TypeError);
  }
  assert.deepEqual([q.ticket, q.pending], before);
});

async function finishedOrHeld(rig, ret, finished) {
  const q = rig.queue(), e = await rig.joined(q);
  e.act = (job) => (job.data[0] === 1 ? ret() : undefined);
  q.push([1], 0);
  const t = q.ticket;
  q.push([2], 0);
  await rig.drainAll(e);
  assert.deepEqual(e.data(), finished ? [1, 2] : [1], "what the return value says of job 1");
  return { q, e, t };
}

both("Q5 return nothing: finished; return true: held until done(ticket)", async (rig) => {
  await finishedOrHeld(rig, () => undefined, true);
  const { e, t } = await finishedOrHeld(rig, () => true, false);
  for (const wrong of [null, undefined, NaN, -1, t + 1, t + 2 ** 30, t + 2 ** 32, t + 0.5, String(t), [t], false]) {
    e.end.done(wrong);
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [1], "done(" + String(wrong) + ") has no effect");
  }
  e.end.done(t);
  await rig.drainAll(e);
  assert.deepEqual(e.data(), [1, 2]);
  e.end.done(t);
  e.end.done(t);
});

both("Q5 done() of a ticket that another end holds has no effect", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  for (const e of [a, b]) e.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  q.push([2], 0);
  await rig.drainAll(b);
  assert.deepEqual([a.data(), b.data()], [[1], [2]]);
  b.end.done(a.jobs[0].t);
  a.end.done(b.jobs[0].t);
  await rig.pump();
  q.push([3], 0);
  await rig.drainAll(a);
  await rig.drainAll(b);
  assert.equal(a.jobs.length + b.jobs.length, 2, "both ends are still full");
  for (const e of [a, b]) assert.equal(q.settle(e.jobs[0].t), true);
  assert.equal(q.held, rig.mode === "shared" ? 2 : 0, "both jobs are still read");
});

both("Q5 control: the check of a held job fails when onJob returns nothing", async (rig) => {
  await mustFail(() => finishedOrHeld(rig, () => undefined, false), /what the return value says/);
});

const OTHER_RETURNS = [["false", () => false], ["0", () => 0], ["1", () => 1], ["null", () => null], ["''", () => ""], ["NaN", () => NaN], ["'true'", () => "true"], ["{}", () => ({})], ["new Boolean(true)", () => new Boolean(true)], ["a Promise", () => Promise.resolve()], ["an async true", async () => true]];

both("Q5 any other return value throws, ends the watch, and leaves the job held until done()", async (rig) => {
  for (const [name, ret] of OTHER_RETURNS) {
    const q = rig.queue(), e = await rig.joined(q);
    e.act = (job) => (job.data[0] === 1 ? ret() : undefined);
    q.push([1], 0);
    const t = q.ticket;
    q.push([2], 0);
    let thrown = null;
    for (let i = 0; i < 3 && !thrown; i++) {
      try { e.end.drain(); } catch (err) { thrown = err; }
      await rig.pump();
    }
    assert.ok(thrown instanceof Error, name + " throws");
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [1], name + ": held, it does not come again and job 2 waits (inflight 1)");
    e.end.done(t);
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [1, 2], name + ": done() frees it");
    q.dispose();
  }
});

both("Q5 a wrong return in a drain() ends the watch of that end too", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  e.end.drain();
  await rig.pump();
  e.act = () => Promise.resolve();
  q.push([1], 0);
  await rig.pump();
  assert.equal(e.end.watch(), true);
  assert.throws(() => e.end.drain(), isUsage);
  assert.deepEqual([e.jobs.length, e.end.watching], [1, false], "the watch has ended");
  await rig.quiet();
  assert.deepEqual([e.jobs.length, rig.rejections.length], [1, 0]);
});

both("Q5 under watch(): a wrong return ends the watch with one unhandled rejection", async (rig) => {
  for (const [name, ret] of OTHER_RETURNS) {
    const q = rig.queue(), e = await rig.joined(q);
    e.act = (job) => (job.data[0] === 1 ? ret() : undefined);
    const before = rig.rejections.length;
    assert.equal(e.end.watch(), true);
    q.push([1], 0);
    const t = q.ticket;
    q.push([2], 0);
    await rig.until(() => rig.rejections.length > before, name + " rejects");
    assert.deepEqual([rig.rejections.length - before, e.end.watching, q.workers, e.data()], [1, false, 1, [1]], name);
    e.end.done(t);
    assert.equal(e.end.watch(), true);
    await rig.until(() => e.jobs.length === 2, "job 2 after watch()");
    assert.equal(rig.rejections.length - before, 1);
    q.dispose();
  }
});

async function thrownJobComesFirst(rig, how) {
  const q = rig.queue({ capacity: 4, words: 2 }), e = await rig.joined(q, { inflight: how.inflight });
  let first = true;
  e.act = (job, view, offset) => {
    if (job.data[0] === 1 && first) {
      first = false;
      view[offset] = 99;
      view[offset + 1] = -7;
      throw new Error("job");
    }
  };
  if (how.watch) e.end.watch();
  q.push([1, 2], 0);
  const t = q.ticket;
  q.push([3, 4], 0);
  q.push([5, 6], 0);
  if (how.watch) {
    await rig.until(() => rig.rejections.length === 1, "one rejection");
    await rig.quiet();
    assert.deepEqual([e.end.watching, e.jobs.length, q.pending, q.workers], [false, 1, 3, 1], "the watch has ended");
    assert.equal(e.end.watch(), true);
    await rig.until(() => e.jobs.length === 4, "all after watch()");
    assert.equal(rig.rejections.length, 1);
  } else {
    let err = null;
    for (let i = 0; i < 3 && !err; i++) {
      try { e.end.drain(); } catch (x) { err = x; }
      await rig.pump();
    }
    assert.equal(err && err.message, "job", "drain() throws it");
    assert.equal(e.jobs.length, 1);
    await rig.drainAll(e);
  }
  assert.deepEqual([e.jobs[1].t, e.jobs[1].data], [t, [99, -7]], "first again, with what was written");
  // README: order none. Only the thrown job has a place.
  assert.deepEqual(e.jobs.slice(2).map((j) => j.data).sort((x, y) => x[0] - y[0]), [[3, 4], [5, 6]]);
  assert.equal(q.reissued, 0, "no lost worker");
}

for (const inflight of [1, 2, 4]) {
  for (const watch of [false, true]) {
    both("Q5 a throw, inflight " + inflight + ", " + (watch ? "watch()" : "drain()") + ": the job comes again first", async (rig) => {
      await thrownJobComesFirst(rig, { inflight, watch });
    });
  }
}

both("Q5 control: the check of the thrown job fails when the write is lost", async (rig) => {
  const real = rig.end.bind(rig);
  rig.end = (...a) => {
    const e = real(...a);
    const push = e.jobs.push.bind(e.jobs);
    e.jobs.push = (j) => push(j.data[0] === 99 ? { ...j, data: [1, 2] } : j);
    return e;
  };
  await mustFail(() => thrownJobComesFirst(rig, { inflight: 1, watch: false }), /first again, with what was written/);
});

both("Q5 done() inside the call: finished, and the return value is ignored", async (rig) => {
  for (const ret of [true, false, 0, null, undefined, "x", Promise.resolve()]) {
    const q = rig.queue(), e = await rig.joined(q);
    e.act = (job) => { e.end.done(job.t); e.end.done(job.t); return ret; };
    for (let i = 0; i < 3; i++) q.push([i], 0);
    await rig.drainAll(e);
    assert.deepEqual([e.data(), q.held], [[0, 1, 2], 0], "returned " + String(ret));
    q.dispose();
  }
});

both("Q5 done() and then a throw inside the call: the job is finished", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  e.act = (job) => { if (job.data[0] === 0) { e.end.done(job.t); throw new Error("after done"); } };
  for (let i = 0; i < 3; i++) q.push([i], 0);
  let err = null;
  for (let i = 0; i < 3 && !err; i++) {
    try { e.end.drain(); } catch (x) { err = x; }
    await rig.pump();
  }
  assert.equal(err && err.message, "after done");
  await rig.drainAll(e);
  assert.deepEqual(sorted(e.data()), [0, 1, 2]);
});

both("Q5 push() and settle() inside onJob: the queue takes them there", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  const codes = [];
  e.act = (job) => {
    codes.push(q.settle(job.t));
    if (job.data[0] < 9) codes.push(q.push([job.data[0] + 1], 0));
  };
  q.push([0], 0);
  await rig.drainAll(e);
  assert.deepEqual(e.data(), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(codes, [...Array.from({ length: 9 }, () => [true, 0]).flat(), true]);
  assert.deepEqual([q.pending, q.held, q.dupes], [0, 0, 0]);
});

both("Q5 unwatch() inside onJob: no further job; watch() again takes the rest", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q, { inflight: 3 });
  e.act = () => { if (e.jobs.length === 1) e.end.unwatch(); };
  for (let i = 0; i < 3; i++) q.push([i], 0);
  e.end.watch();
  await rig.until(() => e.jobs.length === 1, "the first");
  await rig.quiet();
  assert.deepEqual([e.jobs.length, e.end.watching], [1, false]);
  e.end.watch();
  await rig.until(() => e.jobs.length === 3, "the rest");
  assert.deepEqual(sorted(e.data()), [0, 1, 2]);
});

// ----------------------------------- Q6 watch, drain, unwatch, done, states --

both("Q6 watch(): false without waitAsync, with wake 'manual', and once the end is over", async (rig) => {
  const q = rig.queue();
  const manual = await rig.joined(q, { wake: "manual" });
  assert.deepEqual([manual.end.watch(), manual.end.watching], [false, false], "manual");
  const auto = await rig.joined(q, { wake: "auto" });
  const wait = Atomics.waitAsync;
  Atomics.waitAsync = undefined;
  assert.deepEqual([auto.end.watch(), auto.end.watching], [false, false], "no waitAsync");
  q.push([1], 0);
  await rig.drainAll(manual);
  assert.deepEqual(manual.data(), [1], "drain() works without it");
  const late = await rig.joined(q);
  assert.equal(late.end.watch(), false, "an end built without it");
  Atomics.waitAsync = wait;
  assert.deepEqual([auto.end.watch(), auto.end.watching], [true, true]);
  assert.equal(auto.end.watch(), true, "twice");
  auto.end.dispose();
  assert.deepEqual([auto.end.watch(), auto.end.watching, auto.end.attached, auto.end.drain()], [false, false, false, 0], "after dispose()");
  late.end.watch();
  q.dispose();
  await rig.pump();
  for (const e of [manual, late]) assert.deepEqual([e.end.watch(), e.end.watching, e.end.attached, e.end.drain()], [false, false, false, 0], "after the queue's end");
});

both("Q6 attached and watching: before join(), after it, and watch() set up before", async (rig) => {
  const q = rig.queue(), m = rig.member(), e = rig.end(m);
  await rig.pump();
  assert.deepEqual([e.end.attached, e.end.watching, e.end.drain()], [false, false, 0]);
  assert.equal(e.end.watch(), true);
  assert.equal(e.end.watching, true);
  q.push([1], 0);
  q.join(m.h);
  await rig.until(() => e.jobs.length === 1, "the job of before join()");
  assert.deepEqual([e.end.attached, e.end.watching], [true, true]);
  q.push([2], 0);
  await rig.until(() => e.jobs.length === 2, "a job of after");
  e.end.unwatch();
  assert.deepEqual([e.end.watching, e.end.attached], [false, true]);
  await rig.quiet();
  q.push([3], 0);
  await rig.quiet();
  assert.deepEqual(e.data(), [1, 2], "not watched, not taken");
  e.end.unwatch();
  assert.equal(e.end.watch(), true);
  await rig.until(() => e.jobs.length === 3, "watch() again");
});

both("Q6 drain(max): an integer 1 or more; default capacity; the count of calls", async (rig) => {
  const layout = { capacity: 8, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, { inflight: 8 }, layout);
  for (const max of [0, -1, -0, 0.5, 1.5, NaN, Infinity, -Infinity, null, "2"]) assert.throws(() => e.end.drain(max), isUsage, "drain(" + String(max) + ")");
  assert.equal(e.end.drain(undefined), 0);
  await rig.pump();
  let next = 0;
  const fill = async (n) => { for (let i = 0; i < n; i++) assert.equal(q.push([next++], 0), 0); await rig.pump(); };
  const run = async (max) => {
    const n = e.end.drain(max);
    await rig.pump();
    for (const j of e.jobs.splice(0)) q.settle(j.t);
    return n;
  };
  await fill(4);
  assert.equal(await run(1), 1);
  assert.equal(await run(2), 2, "N - 1 of the 3 left");
  assert.equal(await run(1), 1, "N");
  assert.equal(await run(1), 0, "empty");
  for (const [max, have] of [[4, 3], [2 ** 30, 2], [2 ** 31 - 1, 2], [2 ** 31, 2], [2 ** 32 - 1, 2], [2 ** 32, 2], [2 ** 53 - 1, 2], [2 ** 53, 2], [undefined, 8]]) {
    await fill(have);
    assert.equal(await run(max), have, "drain(" + max + ")");
  }
});

both("Q6 drain() inside onJob returns 0, also with a max", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q, { inflight: 3 });
  const inner = [];
  e.act = () => { inner.push(e.end.drain(), e.end.drain(5)); };
  q.push([1], 0);
  q.push([2], 0);
  await rig.drainAll(e);
  assert.deepEqual([e.data(), inner], [[1, 2], [0, 0, 0, 0]]);
});

both("Q6 inflight 2: two unfinished, the third after a done()", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q, { inflight: 2 });
  e.act = () => true;
  for (let i = 0; i < 4; i++) q.push([i], 0);
  e.end.watch();
  await rig.until(() => e.jobs.length === 2, "two");
  await rig.quiet();
  assert.equal(e.jobs.length, 2);
  e.end.done(e.jobs[1].t);
  await rig.until(() => e.jobs.length === 3, "the third");
  await rig.quiet();
  assert.equal(e.jobs.length, 3);
  e.end.done(e.jobs[0].t);
  await rig.until(() => e.jobs.length === 4, "the fourth");
  assert.equal(e.end.watching, true);
});

both("Q6 a first drain(): 0 on messages, the job on shared memory", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  q.push([1], 0);
  await rig.pump();
  assert.equal(e.end.drain(), rig.mode === "shared" ? 1 : 0);
  await rig.pump();
  assert.equal(e.end.drain(), rig.mode === "shared" ? 0 : 1);
});

// An end driven by drain() that stops calling, next to one that watches.
async function stopped(rig, release) {
  const q = rig.queue({ capacity: 8, words: 1 });
  const layout = { capacity: 8, words: 1 };
  const a = await rig.joined(q, { inflight: 2 }, layout);
  assert.equal(a.end.drain(), 0);
  await rig.pump();
  const b = await rig.joined(q, {}, layout);
  for (let i = 0; i < 5; i++) q.push([i], 0);
  assert.equal(b.end.watch(), true);
  const kept = rig.mode === "transfer" ? 2 : 0;
  await rig.until(() => b.jobs.length === 5 - kept, "the others run");
  await rig.quiet();
  assert.deepEqual([a.jobs.length, b.jobs.length], [0, 5 - kept], "up to inflight stay with it");
  await release(a);
  await rig.until(() => a.jobs.length + b.jobs.length === 5, "they run in the end");
  assert.deepEqual(sorted([...a.data(), ...b.data()]), [0, 1, 2, 3, 4]);
  for (const j of [...a.jobs, ...b.jobs]) assert.equal(q.settle(j.t), true);
  return { q, a, b, kept };
}

both("Q6 a drain()-driven end keeps up to inflight jobs until drain()", async (rig) => {
  const { a, kept } = await stopped(rig, async (a) => { await rig.drainAll(a); });
  assert.equal(a.jobs.length, kept);
});

both("Q6 ... until unwatch()", async (rig) => {
  const { a } = await stopped(rig, async (a) => { a.end.unwatch(); await rig.pump(); });
  assert.equal(a.jobs.length, 0, "they went back");
});

both("Q6 ... until dispose()", async (rig) => {
  const { q, a, kept } = await stopped(rig, async (a) => { a.end.dispose(); await rig.pump(); });
  assert.deepEqual([a.jobs.length, q.reissued], [0, kept]);
});

both("Q6 ... until its death", async (rig) => {
  const { q, a, kept } = await stopped(rig, async (a) => { a.m.h.terminate(); await rig.pump(); });
  assert.deepEqual([a.jobs.length, q.reissued], [0, kept]);
});

// Messages only: on shared memory the end keeps no job.
test("Q6 control: the run of the stopped end fails when nothing releases its jobs", () => inRig("transfer", async (rig) => {
  await mustFail(() => stopped(rig, async () => { rig.limit = 200; }), /never came true: they run in the end/);
}));

both("Q6 unwatch() keeps a thrown job held", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  a.act = () => { throw new Error("job"); };
  q.push([1], 0);
  a.end.watch();
  await rig.until(() => rig.rejections.length === 1, "the throw");
  a.end.unwatch();
  const b = await rig.joined(q);
  await rig.drainAll(b);
  assert.deepEqual([b.jobs.length, q.pending], [0, 1], "it stays with the end that threw");
  a.act = null;
  await rig.drainAll(a);
  assert.deepEqual(a.data(), [1, 1]);
});

// watch() first, then 1,000 jobs: how many had run at each turn of the event loop.
async function turnsOfTheWatch(rig, byHand = false) {
  const layout = { capacity: 1024, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  const at = [];
  if (!byHand) e.end.watch();
  await rig.quiet();
  for (let i = 0; i < 1000; i++) q.push([i], 0);
  const again = () => { at.push(e.jobs.length); if (e.jobs.length < 1000 && at.length < 1000) setImmediate(again); };
  setImmediate(again);
  if (byHand) e.end.drain();
  await rig.until(() => e.jobs.length === 1000 && at[at.length - 1] === 1000, "all");
  return at;
}

function within128(at) {
  const runs = at.map((n, i) => n - (i ? at[i - 1] : 0));
  assert.ok(Math.max(...runs) <= 128 && Math.max(...runs) > 1, "jobs between two turns: " + runs);
}

test("Q6 on shared memory the watch gives the thread a turn after 128 looks", () => inRig("shared", async (rig) => {
  within128(await turnsOfTheWatch(rig));
}));

// With jobs that wait already, setImmediate() first runs after 256: Node runs V8's own tasks before
// it. So this row counts at tasks of that kind.
test("Q6 the same with 1,000 jobs waiting at watch()", () => inRig("shared", async (rig) => {
  const layout = { capacity: 1024, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  for (let i = 0; i < 1000; i++) q.push([i], 0);
  const at = [], word = new Int32Array(new SharedArrayBuffer(4));
  const again = () => {
    Atomics.waitAsync(word, 0, 0).value.then(() => { at.push(e.jobs.length); if (e.jobs.length < 1000 && at.length < 1000) again(); });
    Atomics.notify(word, 0);
  };
  again();
  e.end.watch();
  await rig.until(() => at[at.length - 1] === 1000, "all");
  within128(at);
}));

test("Q6 control: one drain() of the same jobs gives no turn and fails that check", () => inRig("shared", async (rig) => {
  await mustFail(async () => within128(await turnsOfTheWatch(rig, true)), /jobs between two turns/);
}));

// ------------------------------------------------------- Q7 dispose, join --

async function disposedQueue(rig, q, a, b) {
  assert.deepEqual([q.push([1], 0), q.settle(0), q.pending, q.takeExhausted()], [4, false, null, -1]);
  assert.throws(() => q.join(a.m.h), isUsage);
  const h = rig.member();
  assert.throws(() => q.join(h.h), isUsage);
  for (const e of [a, b]) {
    assert.deepEqual([e.end.attached, e.end.watching, e.end.watch(), e.end.drain()], [false, false, false, 0], "the end is over");
    e.end.done(0);
    e.end.unwatch();
    e.end.dispose();
  }
}

both("Q7 dispose() of the queue, twice: ends over, handles free", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q, {}, undefined, true);
  a.end.watch();
  q.push([1], 0);
  await rig.until(() => a.jobs.length === 1, "a job");
  q.push([2], 0);
  q.dispose();
  q.dispose();
  await rig.pump();
  await disposedQueue(rig, q, a, b);
  const q2 = rig.queue();
  for (const e of [a, b]) {
    q2.join(e.m.h);
    await rig.pump();
  }
  const c = rig.end(a.m);
  await rig.pump();
  assert.equal(q2.workers, 1, "the handle is free for another queue");
  q2.push([3], 0);
  await rig.drainAll(c);
  assert.deepEqual(c.data(), [3]);
});

// Without shared memory this end has not asked yet, so the job was not sent.
both("Q7 a job that dispose() ended first does not run, also before the end has heard of it", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  q.push([1], 0);
  q.dispose();
  // Nothing has been delivered since: the end still thinks it is connected.
  assert.equal(e.end.drain(), 0);
  await rig.pump();
  assert.deepEqual([e.end.drain(), e.jobs.length, e.end.attached], [0, 0, false]);
});

both("Q7 dispose() of the queue inside onJob", async (rig) => {
  for (const watch of [false, true]) {
    const q = rig.queue(), e = await rig.joined(q, { inflight: 4 });
    e.act = () => { q.dispose(); };
    for (let i = 0; i < 4; i++) q.push([i], 0);
    if (watch) { e.end.watch(); await rig.until(() => e.jobs.length >= 1 && !e.end.attached, "over"); }
    else await rig.drainAll(e);
    await rig.quiet();
    assert.deepEqual([q.pending, e.end.attached, e.end.watching, e.end.drain()], [null, false, false, 0], "watch " + watch);
    assert.equal(rig.rejections.length + rig.thrown.length, 0);
  }
});

both("Q7 dispose() of an end, twice: it leaves once and its jobs run elsewhere", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  a.end.dispose();
  a.end.dispose();
  await rig.pump();
  assert.deepEqual([q.workers, q.reissued, a.end.attached], [1, 1, false]);
  await rig.drainAll(b);
  assert.deepEqual(b.data(), [1]);
});

for (const where of ["onJob", "onJob under watch()"]) {
  both("Q7 dispose() of an end inside " + where, async (rig) => {
    const watch = where !== "onJob";
    const q = rig.queue(), a = await rig.joined(q, { inflight: 3 });
    a.act = () => { a.end.dispose(); a.end.dispose(); };
    for (let i = 0; i < 3; i++) q.push([i], 0);
    if (watch) a.end.watch();
    else for (let i = 0; i < 2; i++) { a.end.drain(); await rig.pump(); }
    await rig.until(() => a.jobs.length === 1 && q.workers === 0, "left");
    await rig.quiet();
    assert.deepEqual([a.jobs.length, a.end.attached, a.end.watching, rig.rejections.length, rig.thrown.length], [1, false, false, 0, 0]);
    const b = await rig.joined(q);
    await rig.drainAll(b);
    assert.deepEqual(sorted(b.data()), [0, 1, 2], "the job it was in was not finished: it left inside it");
    assert.equal(q.pending, 3);
  });
}

both("Q7 terminate() inside onJob: the job runs elsewhere", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q, { inflight: 2 });
  const b = await rig.joined(q);
  a.act = () => { a.m.h.terminate(); };
  q.push([1], 0);
  q.push([2], 0);
  for (let i = 0; i < 2; i++) { a.end.drain(); await rig.pump(); }
  // A real thread is gone at once; this mock's finishes its drain() and main never hears it.
  assert.ok(a.jobs.length >= 1);
  await rig.drainAll(b);
  assert.deepEqual(sorted(b.data()), [1, 2]);
  assert.equal(q.workers, 1);
});

// A dispose() whose post() to the first worker throws.
async function disposeWithThrow(rig, q) {
  const a = await rig.joined(q), b = await rig.joined(q);
  q.push([1], 0);
  rig.fail("down", "end", 1);
  assert.throws(() => q.dispose(), /qa: post down end/, "dispose() throws");
  await rig.pump();
  const told = [a, b].filter((e) => !e.end.attached);
  assert.equal(told.length, 1, "it did the rest");
  assert.deepEqual([q.pending, q.push([1], 0), q.settle(0)], [null, 4, false]);
  assert.throws(() => q.join(rig.member().h), isUsage);
  return { a, b, lost: a.end.attached ? a : b };
}

both("Q7 a dispose() that threw: call it again and the end is told", async (rig) => {
  const q = rig.queue(), { lost } = await disposeWithThrow(rig, q);
  q.dispose();
  await rig.pump();
  assert.equal(lost.end.attached, false);
  q.dispose();
});

both("Q7 a dispose() that threw: the handle is free, but the end that was not told refuses the next queue", async (rig) => {
  const q = rig.queue(), { lost } = await disposeWithThrow(rig, q);
  const q2 = rig.queue();
  q2.join(lost.m.h);
  await rig.pump();
  assert.deepEqual([q2.workers, lost.end.attached, lost.end.watch()], [0, false, false], "join() succeeds, not counted, over");
});

both("Q7 a listener's removal that throws: dispose() does the rest and throws it", async (rig) => {
  const q = rig.queue(), m = rig.member();
  let bad = true, removed = 0;
  q.join({
    post: (type, data) => { m.h.post(type, data); },
    on: (type, fn) => { const off = m.h.on(type, fn); return () => { off(); removed++; if (bad) { bad = false; throw new Error("qa off"); } }; }
  });
  await rig.pump();
  const e = rig.end(m);
  await rig.pump();
  assert.equal(q.workers, 1);
  assert.throws(() => q.dispose(), /qa off/);
  await rig.pump();
  assert.deepEqual([q.pending, e.end.attached], [null, false], "the rest was done");
  assert.ok(removed >= 2, "every listener, removed " + removed);
  q.dispose();
});

both("Q7 two listeners' removals that throw: dispose() throws the first of the errors", async (rig) => {
  const q = rig.queue(), raised = [];
  for (const name of ["one", "two"]) {
    const m = rig.member();
    let bad = true;
    q.join({
      post: (type, data) => { m.h.post(type, data); },
      on: (type, fn) => {
        const off = m.h.on(type, fn);
        return () => { off(); if (bad) { bad = false; const e = new Error("qa off " + name); raised.push(e); throw e; } };
      }
    });
  }
  await rig.pump();
  let got = null;
  try { q.dispose(); } catch (e) { got = e; }
  assert.equal(raised.length, 2, "both were tried");
  assert.equal(got, raised[0]);
  assert.equal(q.pending, null);
});

both("Q7 join(): disposed queue, destroyed handle, the same id twice, not a transport", async (rig) => {
  const q = rig.queue(), m = rig.member();
  q.join(m.h);
  assert.throws(() => q.join(m.h), isUsage, "this queue again");
  const same = rig.queue();
  assert.throws(() => same.join(m.h), isUsage, "another queue with this id");
  const other = rig.queue(undefined, { id: 1 });
  other.join(m.h);
  await rig.pump();
  const e = rig.end(m), f = rig.end(m, { id: 1 });
  await rig.pump();
  assert.deepEqual([q.workers, other.workers, same.workers], [1, 1, 0], "the refused joins left nothing");
  q.push([10], 0);
  other.push([20], 0);
  await rig.drainAll(e);
  await rig.drainAll(f);
  assert.deepEqual([e.data(), f.data()], [[10], [20]], "two queues on one handle keep their jobs");
  q.dispose();
  same.join(m.h);
  const dead = rig.member();
  dead.h.destroy();
  assert.throws(() => same.join(dead.h), isUsage, "a destroyed handle");
  for (const x of [null, undefined, {}, 1]) assert.throws(() => same.join(x), Error, "join(" + String(x) + ")");
});

both("Q7 the other queue with the same id, after the first is disposed, on one handle", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  q.push([1], 0);
  q.dispose();
  await rig.pump();
  const q2 = rig.queue();
  q2.join(a.m.h);
  await rig.pump();
  const e = rig.end(a.m);
  await rig.pump();
  q2.push([2], 0);
  await rig.drainAll(e);
  assert.deepEqual([q2.workers, e.data(), a.jobs.length], [1, [2], 0]);
});

both("Q7 a join ends with terminate(): after spawn(), join again", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  for (let round = 0; round < 3; round++) {
    a.m.h.terminate();
    a.m.h.terminate();
    assert.equal(q.workers, 0);
    rig.spawn(a.m);
    const e = rig.end(a.m);
    await rig.pump();
    q.push([round], 0);
    await rig.drainAll(e);
    assert.deepEqual([q.workers, e.jobs.length, e.end.attached], [0, 0, false], "no join, no job");
    q.join(a.m.h);
    await rig.pump();
    assert.equal(q.workers, 1);
    await rig.drainAll(e);
    assert.deepEqual(e.data(), [round]);
    q.settle(e.jobs[0].t);
  }
});

both("Q7 control: the check of the disposed queue fails on a live one", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  await mustFail(() => disposedQueue(rig, q, a, b), /deep/i);
});

// ------------------------------------------------- Q8 when a post() throws --

// Jobs 0 .. n-1 pushed and drained by `e`, then all settled: nothing was lost.
async function allRun(rig, q, e, n) {
  await rig.drainAll(e);
  for (const j of e.jobs) q.settle(j.t);
  assert.equal(e.jobs.length, n, "jobs run");
  assert.equal(q.pending, 0, "pending");
}

for (const early of [false, true]) {
  const order = early ? "end built before join()" : "end built after join()";

  both("Q8 row join: join() throws and has joined nothing; call it again (" + order + ")", async (rig) => {
    const q = rig.queue(), m = rig.member();
    let e = early ? rig.end(m) : null;
    await rig.pump();
    rig.fail("down", "join", 1);
    assert.throws(() => q.join(m.h), /qa: post down join/);
    await rig.pump();
    assert.equal(q.workers, 0);
    q.join(m.h);
    await rig.pump();
    if (!early) e = rig.end(m);
    await rig.pump();
    assert.equal(q.workers, 1);
    q.push([1], 0);
    await allRun(rig, q, e, 1);
  });
}

both("Q8 row join: an end connected before the throw is over; build a new one", async (rig) => {
  const q = rig.queue(), m = rig.member();
  // A transport of our own that hands the end's first message to a late listener, inside on().
  let held = null;
  m.h.on("lw:mq:hello", (d) => { held = d; });
  const e = rig.end(m);
  await rig.pump();
  assert.ok(held !== null, "the end has spoken");
  let bad = true;
  const transport = {
    post: (type, data) => { if (bad && type === "lw:mq:join") throw new Error("qa: join"); m.h.post(type, data); },
    on: (type, fn) => { const off = m.h.on(type, fn); if (bad && type === "lw:mq:hello") fn(held); return off; }
  };
  assert.throws(() => q.join(transport), /qa: join/);
  const connected = rig.count("down", "gen");
  await rig.pump();
  assert.equal(q.workers, 0, "workers does not count it");
  assert.equal(connected, 1, "the end had been answered before the throw");
  assert.equal(e.end.attached, false, "it is over, also without another join()");
  bad = false;
  q.join(transport);
  await rig.pump();
  e.end.drain();
  await rig.pump();
  assert.equal(e.end.attached, false, "that end is over");
  const f = rig.end(m);
  await rig.pump();
  assert.equal(q.workers, 1);
  q.push([1], 0);
  await allRun(rig, q, f, 1);
});

// The post of `gen`, the answer that connects an end, throws once. `had`: ends already counted.
async function lostGen(rig, q, had = 0) {
  const m = rig.member();
  q.join(m.h);
  await rig.pump();
  const sent = rig.count("down", "gen");
  rig.fail("down", "gen", 1);
  const e = rig.end(m);
  await rig.pump();
  assert.equal(rig.count("down", "gen") - sent, 1);
  assert.deepEqual([q.workers, e.end.attached, rig.thrown.length, rig.rejections.length], [had, false, 0, 0], "nobody gets the error, not counted");
  return e;
}

both("Q8 row gen: the next join() sends it again", async (rig) => {
  const q = rig.queue(), e = await lostGen(rig, q);
  const f = await rig.joined(q);
  assert.deepEqual([q.workers, e.end.attached, f.end.attached], [2, true, true]);
});

both("Q8 row gen: a lost worker sends it again", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), e = await lostGen(rig, q, 1);
  a.m.h.terminate();
  await rig.pump();
  assert.deepEqual([q.workers, e.end.attached], [1, true]);
  q.push([1], 0);
  await allRun(rig, q, e, 1);
});

both("Q8 row gen: push() sends it again without shared memory, not on shared memory", async (rig) => {
  const q = rig.queue(), e = await lostGen(rig, q);
  q.push([1], 0);
  await rig.pump();
  const messages = rig.mode === "transfer";
  assert.deepEqual([q.workers, e.end.attached], messages ? [1, true] : [0, false]);
  if (!messages) {
    assert.equal(rig.count("down", "gen"), 1, "not sent");
    await rig.joined(q);
    assert.equal(q.workers, 2);
  }
  await allRun(rig, q, e, 1);
});

test("Q8 row gen: on shared memory push() sends it when a lost worker was the reason", () => inRig("shared", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  rig.fail("down", "gen", 1);
  a.m.h.terminate();
  await rig.pump();
  assert.equal(q.workers, 0, "the new memory did not reach the other end");
  q.push([1], 0);
  await rig.pump();
  assert.equal(q.workers, 1);
  await allRun(rig, q, b, 1);
}));

both("Q8 control: without a throw the check of a lost gen fails", async (rig) => {
  rig.fail = () => {};
  await mustFail(() => lostGen(rig, rig.queue()), /nobody gets the error|deep/i);
});

// Row job (messages only): one end has asked and its job message throws; the other worker's never asked.
async function lostJob(rig) {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  a.end.watch();
  await rig.pump();
  rig.fail("down", "job", 1);
  assert.equal(q.push([1], 0), 0, "push() returns 0");
  assert.equal(rig.count("down", "job"), 1);
  assert.equal(rig.thrown.length + rig.rejections.length, 0, "nobody gets the error");
  await rig.quiet();
  assert.equal(a.jobs.length + b.jobs.length, 0, "not before something happens");
  return { q, a, b };
}

test("Q8 row job: the next push() sends it again", () => inRig("transfer", async (rig) => {
  const { q, a, b } = await lostJob(rig);
  assert.equal(q.push([2], 0), 0);
  await rig.until(() => a.jobs.length === 2, "both run");
  assert.deepEqual([sorted(a.data()), b.jobs.length], [[1, 2], 0]);
}));

test("Q8 row job: the next push() sends it again, also one that returns FULL", () => inRig("transfer", async (rig) => {
  const layout = { capacity: 2, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  e.end.watch();
  await rig.pump();
  const rule = rig.fail("down", "job", Infinity);
  assert.deepEqual([q.push([1], 0), q.push([2], 0)], [0, 0]);
  await rig.quiet();
  assert.equal(e.jobs.length, 0, "every post threw");
  rule.n = 0;
  assert.equal(q.push([3], 0), 1);
  await rig.until(() => e.jobs.length === 2, "both run");
}));

test("Q8 row job: the next join() sends it again", () => inRig("transfer", async (rig) => {
  const { q, a } = await lostJob(rig);
  q.join(rig.member().h);
  await rig.until(() => a.jobs.length === 1, "it runs");
}));

test("Q8 row job: a lost worker sends it again", () => inRig("transfer", async (rig) => {
  const { q, a, b } = await lostJob(rig);
  b.m.h.terminate();
  await rig.until(() => a.jobs.length === 1, "it runs");
  assert.equal(q.reissued, 0, "it was never sent");
}));

test("Q8 row job: a message from an end sends it again", () => inRig("transfer", async (rig) => {
  const { a, b } = await lostJob(rig);
  b.end.drain();
  await rig.pump();
  b.end.drain();
  await rig.until(() => a.jobs.length + b.jobs.length === 1, "it runs");
}));

test("Q8 row job: another worker can get the job at once", () => inRig("transfer", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  a.end.watch();
  b.end.watch();
  await rig.pump();
  rig.fail("down", "job", 1);
  assert.equal(q.push([1], 0), 0);
  const sent = rig.tries.filter((t) => t.type === "job");
  await rig.quiet();
  // "can": either it went to the other inside push(), or it waits for the next cue.
  if (sent.length === 2) assert.deepEqual([sent[0].w === sent[1].w, a.jobs.length + b.jobs.length], [false, 1]);
  else assert.equal(a.jobs.length + b.jobs.length, 0);
}));

both("Q8 row end: dispose() throws; call it again (both orders)", async (rig) => {
  for (const early of [false, true]) {
    const q = rig.queue(), a = await rig.joined(q, {}, undefined, early);
    rig.fail("down", "end", 1);
    assert.throws(() => q.dispose(), /qa: post down end/);
    await rig.pump();
    assert.equal(a.end.attached, true);
    q.dispose();
    await rig.pump();
    assert.equal(a.end.attached, false);
  }
});

both("Q8 row hello, when the end is built: ctx.mpmc() throws and there is no end", async (rig) => {
  for (const early of [false, true]) {
    const q = rig.queue(), m = rig.member();
    if (!early) { q.join(m.h); await rig.pump(); }
    rig.fail("up", "hello", 1);
    let jobs = 0;
    assert.throws(() => m.ctx.mpmc({ capacity: 4, words: 2 }, { onJob() { jobs++; } }), /qa: post up hello/);
    await rig.pump();
    if (early) { q.join(m.h); await rig.pump(); }
    q.push([1], 0);
    assert.equal(q.workers, 0, "no end, early " + early);
    const e = rig.end(m);
    await rig.pump();
    assert.equal(q.workers, 1);
    await allRun(rig, q, e, 1);
    assert.equal(jobs, 0, "the handler of the end that was not built never runs");
    q.dispose();
  }
});

// Row hello as the answer to join(): the end was built first, main never heard its first hello.
async function lostAnswer(rig) {
  const q = rig.queue(), m = rig.member(), e = rig.end(m);
  await rig.pump();
  rig.fail("up", "hello", 1);
  q.join(m.h);
  await rig.pump();
  assert.equal(rig.count("up", "hello"), 2);
  assert.equal(q.workers, 0, "workers does not count this end");
  assert.deepEqual(rig.thrown.map((x) => x.message), ["qa: post up hello"], "the listener that got join throws it");
  return { q, m, e };
}

both("Q8 row hello, the answer to join(): nobody sends it again, though watch() is true", async (rig) => {
  const { q, m, e } = await lostAnswer(rig);
  assert.equal(e.end.watch(), true, "watch() returns true all the same");
  q.push([1], 0);
  await rig.joined(q, { wake: "manual" });
  e.end.drain();
  await rig.quiet();
  assert.deepEqual([q.workers, e.end.attached, e.jobs.length], [1, false, 0]);
  assert.equal(rig.tries.filter((t) => t.type === "hello" && t.w === m.w).length, 2, "nobody sent it again");
});

both("Q8 row hello, the answer to join(): build a new end in that worker", async (rig) => {
  const { q, m } = await lostAnswer(rig);
  q.push([1], 0);
  const f = rig.end(m);
  await rig.pump();
  assert.equal(q.workers, 1);
  await allRun(rig, q, f, 1);
});

both("Q8 row hello, the answer to join(): or terminate(), spawn(), join()", async (rig) => {
  const { q, m } = await lostAnswer(rig);
  q.push([1], 0);
  m.h.terminate();
  rig.spawn(m);
  const f = rig.end(m);
  await rig.pump();
  q.join(m.h);
  await rig.pump();
  assert.equal(q.workers, 1);
  await allRun(rig, q, f, 1);
});

both("Q8 row hello: with the end built after join() a lost answer does not matter", async (rig) => {
  const q = rig.queue(), m = rig.member();
  q.join(m.h);
  await rig.pump();
  const e = rig.end(m);
  await rig.pump();
  assert.deepEqual([rig.count("up", "hello"), q.workers, e.end.attached], [1, 1, true], "one hello");
});

// Row no: a refusal whose post() throws `times` times.
async function lostNo(rig, watch, times) {
  const q = rig.queue(), m = rig.member();
  const e = rig.end(m, {}, { capacity: 4, words: 3 });
  await rig.pump();
  if (watch) assert.equal(e.end.watch(), true);
  rig.fail("up", "no", times);
  q.join(m.h);
  await rig.pump();
  assert.equal(rig.thrown.length, 1, "the listener that got gen throws it");
  return { q, e };
}

both("Q8 row no: a watching end tries once more by itself", async (rig) => {
  const { q, e } = await lostNo(rig, true, 1);
  assert.deepEqual([rig.count("up", "no"), q.workers, e.end.attached], [2, 0, false]);
});

both("Q8 row no: once only; after that the next drain()", async (rig) => {
  const { q, e } = await lostNo(rig, true, 2);
  await rig.quiet();
  assert.deepEqual([rig.count("up", "no"), q.workers, rig.rejections.length], [2, 1, 1], "one pass, and its error is an unhandled rejection");
  e.end.drain();
  await rig.pump();
  assert.deepEqual([rig.count("up", "no"), q.workers], [3, 0]);
});

both("Q8 row no: once only; after that the next watch()", async (rig) => {
  const { q, e } = await lostNo(rig, true, 2);
  await rig.quiet();
  assert.equal(rig.rejections.length, 1, "the error of that pass");
  e.end.watch();
  await rig.pump();
  assert.deepEqual([rig.count("up", "no"), q.workers], [3, 0]);
});

for (const next of ["drain", "watch"]) {
  both("Q8 row no: an end that does not watch waits for its next " + next + "()", async (rig) => {
    const { q, e } = await lostNo(rig, false, 1);
    await rig.quiet();
    assert.deepEqual([rig.count("up", "no"), q.workers], [1, 1], "no pass");
    e.end[next]();
    await rig.pump();
    assert.deepEqual([rig.count("up", "no"), q.workers], [2, 0]);
  });
}

both("Q8 row left: dispose() of the end throws; call it again", async (rig) => {
  for (const early of [false, true]) {
    const q = rig.queue(), a = await rig.joined(q, {}, undefined, early), b = await rig.joined(q);
    a.act = () => true;
    q.push([1], 0);
    await rig.drainAll(a);
    rig.fail("up", "left", 1);
    assert.throws(() => a.end.dispose(), /qa: post up left/);
    await rig.pump();
    assert.deepEqual([a.end.attached, a.end.watch(), a.end.drain(), q.workers], [false, false, 0, 2], "over, main has not heard");
    await rig.drainAll(b);
    assert.equal(b.jobs.length, 0, "its job waits");
    a.end.dispose();
    await rig.pump();
    assert.equal(q.workers, 1);
    await allRun(rig, q, b, 1);
    q.dispose();
  }
});

both("Q8 row left: or terminate() the worker", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  rig.fail("up", "left", 1);
  assert.throws(() => a.end.dispose(), /qa: post up left/);
  a.m.h.terminate();
  await rig.pump();
  assert.equal(q.workers, 1);
  await allRun(rig, q, b, 1);
});

// The second table. Messages only: one end, inflight `inflight`, and a helper.
async function asking(rig, inflight = 1, onHold = true) {
  const layout = { capacity: 8, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, { inflight }, layout);
  if (onHold) e.act = () => true;
  return { q, e, layout };
}

async function holding(rig) {
  const s = await asking(rig);
  s.q.push([1], 0);
  assert.equal(await rig.drainAll(s.e), 1);
  s.q.push([2], 0);
  return s;
}

// The post in `call` throws: the error reaches the caller, and no pass of its own follows.
async function throwsWithNoPass(rig, call) {
  const rule = rig.fail("up", null, Infinity);
  const before = rig.count("up");
  assert.throws(call, /qa: post up/, "the call throws");
  await rig.quiet();
  assert.equal(rig.count("up") - before, 1, "no pass tries again");
  rule.n = 0;
}

for (const again of ["done", "drain", "unwatch", "watch"]) {
  test("Q8 row done(): throws, no pass; the next " + again + "() tells main", () => inRig("transfer", async (rig) => {
    const { q, e } = await holding(rig);
    const t = e.jobs[0].t;
    await throwsWithNoPass(rig, () => e.end.done(t));
    if (again === "done") e.end.done(t);
    else e.end[again]();
    await rig.pump();
    e.act = null;
    if (again !== "watch") await rig.drainAll(e);
    else await rig.until(() => e.jobs.length === 2, "the next job");
    assert.deepEqual(e.data(), [1, 2], "main heard that job 1 is finished");
    for (const j of e.jobs) assert.equal(q.settle(j.t), true);
    assert.equal(q.pending, 0);
  }));
}

test("Q8 row unwatch(): throws, no pass; call it again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 2);
  e.end.watch();
  await rig.pump();
  await throwsWithNoPass(rig, () => e.end.unwatch());
  e.end.unwatch();
  await rig.pump();
  q.push([1], 0);
  await rig.quiet();
  assert.deepEqual([e.jobs.length, rig.count("down", "job")], [0, 0], "main heard that it stopped");
}));

test("Q8 a job on its way back whose post() threw is not lost: call unwatch() again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  e.end.drain();
  await rig.pump();
  q.push([1], 0);
  await rig.pump();
  rig.fail("up", "back", 1);
  assert.throws(() => e.end.unwatch(), /qa: post up back/);
  await rig.pump();
  e.end.unwatch();
  await rig.pump();
  const b = await rig.joined(q, {}, { capacity: 8, words: 1 });
  await allRun(rig, q, b, 1);
  assert.equal(e.jobs.length, 0);
}));

for (const again of ["drain", "watch"]) {
  test("Q8 a job on its way back whose post() threw is not lost: or call " + again + "()", () => inRig("transfer", async (rig) => {
    const { q, e } = await asking(rig, 1, false);
    e.end.drain();
    await rig.pump();
    q.push([1], 0);
    await rig.pump();
    rig.fail("up", "back", 1);
    assert.throws(() => e.end.unwatch(), /qa: post up back/);
    await rig.pump();
    e.end[again]();
    await rig.pump();
    if (again === "watch") await rig.until(() => e.jobs.length === 1, "it runs");
    await allRun(rig, q, e, 1);
  }));
}

test("Q8 row watch(): throws, and a pass tries again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  rig.fail("up", null, 1);
  assert.throws(() => e.end.watch(), /qa: post up/);
  await rig.pump();
  assert.equal(rig.count("up", "want"), 2, "one more by the pass");
  q.push([1], 0);
  await rig.until(() => e.jobs.length === 1, "the job runs");
  assert.equal(e.end.watching, true);
}));

test("Q8 row drain() before a job: throws, no pass; call it again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  await throwsWithNoPass(rig, () => e.end.drain());
  q.push([1], 0);
  await allRun(rig, q, e, 1);
}));

test("Q8 row drain() after a job: no error, a pass tries again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  e.end.drain();
  await rig.pump();
  q.push([1], 0);
  q.push([2], 0);
  await rig.pump();
  const before = rig.count("up");
  rig.fail("up", null, 1);
  assert.equal(e.end.drain(), 1, "the call does not throw");
  await rig.pump();
  assert.ok(rig.count("up") - before >= 2, "tried again");
  assert.equal(rig.thrown.length + rig.rejections.length, 0);
  await allRun(rig, q, e, 2);
}));

test("Q8 row message from main: no error, a pass tries again", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  e.end.watch();
  await rig.pump();
  rig.fail("up", null, 1);
  q.push([1], 0);
  q.push([2], 0);
  await rig.until(() => e.jobs.length === 2, "both run");
  assert.deepEqual([rig.thrown.length, rig.rejections.length, e.end.watching], [0, 0, true]);
}));

test("Q8 row message from main: a job that comes in after unwatch() goes back, though its post() throws once", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  e.end.watch();
  await rig.pump();
  q.push([1], 0);                             // on its way
  e.end.unwatch();
  rig.fail("up", "back", 1);
  await rig.pump();
  assert.deepEqual([rig.count("up", "back"), rig.thrown.length, rig.rejections.length], [2, 0, 0], "no error, one more by a pass");
  const b = await rig.joined(q, {}, { capacity: 8, words: 1 });
  await allRun(rig, q, b, 1);
}));

test("Q8 row message from main: the answer to join() makes a watching end ask, though its post() throws once", () => inRig("transfer", async (rig) => {
  const q = rig.queue(), m = rig.member(), e = rig.end(m);
  await rig.pump();
  assert.equal(e.end.watch(), true);
  rig.fail("up", "want", 1);
  q.join(m.h);
  await rig.pump();
  assert.deepEqual([rig.count("up", "want"), rig.thrown.length, rig.rejections.length, e.end.watching], [2, 0, 0, true], "no error, one more by a pass");
  q.push([1], 0);
  await rig.until(() => e.jobs.length === 1, "the job runs");
}));

// Job 1 has run: its `done` is posted once behind the job, and a pass then tries four times in
// a row at most. `bad` posts throw: 1 + 3 gets through, 1 + 4 does not.
async function tries(rig, bad) {
  const { q, e } = await asking(rig, 1, false);
  e.end.watch();
  await rig.pump();
  const before = rig.count("up");
  const rule = rig.fail("up", null, bad);
  q.push([1], 0);
  q.push([2], 0);
  await rig.quiet();
  return { q, e, rule, made: rig.count("up") - before };
}

test("Q8 three tries of a pass fail: the fourth gets through and the next job runs", () => inRig("transfer", async (rig) => {
  const { q, e, made } = await tries(rig, 4);
  assert.ok(made >= 5, "posts " + made);
  assert.deepEqual([e.end.watching, rig.rejections.length, e.data()], [true, 0, [1, 2]]);
  for (const j of e.jobs) q.settle(j.t);
  assert.equal(q.pending, 0);
}));

test("Q8 four tries of a pass fail: the watch ends, one unhandled rejection, and watch() goes on", () => inRig("transfer", async (rig) => {
  const { q, e, made } = await tries(rig, 5);
  assert.deepEqual([made, e.end.watching, rig.rejections.length, e.data(), q.workers], [5, false, 1, [1], 1]);
  assert.match(String(rig.rejections[0].message), /qa: post up/);
  assert.equal(e.end.watch(), true);
  await rig.until(() => e.jobs.length === 2, "watch() goes on with what is owed");
  for (const j of e.jobs) q.settle(j.t);
  assert.deepEqual([q.pending, rig.rejections.length], [0, 1]);
}));

test("Q8 four tries of a pass fail: drain() goes on with what is owed", () => inRig("transfer", async (rig) => {
  const { q, e } = await tries(rig, 5);
  assert.equal(rig.rejections.length, 1);
  await allRun(rig, q, e, 2);
}));

test("Q8 'in a row': failed tries with one that gets through between them do not end the watch", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  e.end.watch();
  await rig.pump();
  for (let i = 0; i < 6; i++) {
    const rule = rig.fail("up", null, 2);
    q.push([i], 0);
    await rig.quiet();
    assert.equal(rule.n, 0, "one failed try of a pass in round " + i);
  }
  assert.deepEqual([e.end.watching, rig.rejections.length, e.data()], [true, 0, [0, 1, 2, 3, 4, 5]]);
}));

test("Q8 control: with four failures of a pass the check of three fails", () => inRig("transfer", async (rig) => {
  await mustFail(async () => {
    const { e } = await tries(rig, 5);
    assert.deepEqual([e.end.watching, rig.rejections.length], [true, 0], "three tries");
  }, /three tries/);
}));

test("Q8 after watch(): the call's post and three tries fail, the job still runs", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  rig.fail("up", null, 4);
  assert.throws(() => e.end.watch(), /qa: post up/);
  q.push([1], 0);
  await rig.until(() => e.jobs.length === 1, "it runs");
  assert.deepEqual([e.end.watching, rig.rejections.length], [true, 0]);
}));

test("Q8 after watch(): the call's post and four tries fail, then watch() goes on", () => inRig("transfer", async (rig) => {
  const { q, e } = await asking(rig, 1, false);
  rig.fail("up", null, 5);
  assert.throws(() => e.end.watch(), /qa: post up/);
  q.push([1], 0);
  await rig.quiet();
  assert.deepEqual([rig.count("up", "want"), e.end.watching, rig.rejections.length, e.jobs.length], [5, false, 1, 0]);
  assert.equal(e.end.watch(), true);
  await rig.until(() => e.jobs.length === 1, "it runs");
}));

test("Q8 'four times in a row at most' holds at each watch() while the transport is down", () => inRig("transfer", async (rig) => {
  const { e } = await asking(rig, 1, false);
  const rule = rig.fail("up", null, 40);
  for (let i = 1; i < 4; i++) {
    assert.throws(() => e.end.watch(), /qa: post up/);
    await rig.quiet();
    assert.deepEqual([40 - rule.n, e.end.watching, rig.rejections.length], [5 * i, false, i], "one by the call, four by the pass");
  }
}));

test("Q8 jobs that had not started go back when the watch ends that way", () => inRig("transfer", async (rig) => {
  const { q, e, layout } = await asking(rig, 3, false);
  e.end.watch();
  await rig.pump();
  const b = await rig.joined(q, { wake: "manual" }, layout);
  e.act = () => { rig.fail("up", null, Infinity); };
  for (let i = 0; i < 3; i++) q.push([i], 0);
  await rig.quiet();
  // Each job message that was under way is a cue of its own, so more than one pass can fail.
  assert.deepEqual([e.end.watching, rig.rejections.length >= 1, q.workers], [false, true, 2]);
  rig.rules.length = 0;
  e.act = null;
  const ran = e.jobs.length;
  e.end.done(-1);                             // no job of it: this only posts what main has not heard
  await rig.pump();
  await rig.drainAll(b);
  assert.equal(e.jobs.length, ran);
  assert.deepEqual(sorted([...e.data(), ...b.data()]), [0, 1, 2], "each once, ran " + ran + " before");
}));

test("Q8 a transport that delivers and then throws runs the job again until it is settled", () => inRig("transfer", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  e.end.watch();
  await rig.pump();
  rig.fail("down", "job", 4, true);
  assert.equal(q.push([1], 0), 0);
  for (let i = 0; i < 6 && e.jobs.length < 3; i++) { q.join(rig.member().h); await rig.quiet(); }
  assert.ok(e.jobs.length >= 3, "it runs again and again: " + e.jobs.length);
  assert.ok(e.jobs.every((j) => j.t === q.ticket && j.data[0] === 1), "the same job");
  assert.equal(q.settle(q.ticket), true);
  const ran = e.jobs.length;
  rig.rules.length = 0;
  q.join(rig.member().h);
  await rig.quiet();
  assert.equal(e.jobs.length, ran, "until it is settled");
}));

// ----------------------------------------- Q9 losses: at least once, once --

// Worker a finishes job 0 (no result sent), holds job 1, and never takes job 2.
async function lose(rig, { heard, how }) {
  const layout = { capacity: 4, words: 2 };
  const q = rig.queue(layout), a = await rig.joined(q, { inflight: 2 });
  a.act = (job, view, offset) => {
    view[offset] = -1;
    view[offset + 1] = -1;
    return job.data[0] === 1 ? true : undefined;
  };
  const src = Int32Array.of(0, 100, 1, 101, 2, 102);
  const tickets = [];
  for (let i = 0; i < 2; i++) { q.push(src, 2 * i, 2); tickets.push(q.ticket); }
  if (rig.mode === "transfer") { a.end.drain(); await rig.pump(); }
  q.push(src, 4, 2);
  tickets.push(q.ticket);
  src.fill(7);
  assert.equal(a.end.drain(2), 2);
  if (heard) await rig.pump();
  if (how === "terminate") a.m.h.terminate();
  else a.end.dispose();
  await rig.pump();
  const b = await rig.joined(q);
  await rig.drainAll(b);
  return { q, a, b, tickets };
}

for (const heard of [false, true]) {
  both("Q9 terminate() with a finished, a claimed and an unclaimed job, main " + (heard ? "has" : "has not") + " heard the finish", async (rig) => {
    const { q, b, tickets } = await lose(rig, { heard, how: "terminate" });
    assert.deepEqual(b.jobs.map((j) => j.data).sort((x, y) => x[0] - y[0]), [[0, 100], [1, 101], [2, 102]], "all three run, as pushed");
    assert.deepEqual(sorted(b.jobs.map((j) => j.t)), sorted(tickets), "the same tickets");
    // On messages a heard finish frees a place, so the third job was sent too and counts as issued again.
    const reissued = rig.mode === "transfer" && heard ? 3 : 2;
    assert.equal(q.reissued, reissued, "jobs issued again");
    for (const t of tickets) assert.equal(q.settle(t), true);
    for (const t of tickets) assert.equal(q.settle(t), false);
    assert.deepEqual([q.pending, q.dupes], [0, 3]);
  });
}

both("Q9 dispose() of the end with the same three jobs", async (rig) => {
  const { q, b } = await lose(rig, { heard: false, how: "dispose" });
  assert.deepEqual(sorted(b.data()), [0, 1, 2], "all three are unsettled, so all three run elsewhere");
  for (const j of b.jobs) assert.deepEqual(j.data, [j.data[0], 100 + j.data[0]], "as pushed");
  assert.equal(q.pending, 3);
});

both("Q9 control: with no loss the other worker gets nothing of the first two", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  const b = await rig.joined(q);
  await mustFail(async () => {
    await rig.drainAll(b);
    assert.deepEqual(b.data(), [1], "all run, as pushed");
  }, /all run, as pushed/);
});

both("Q9 a result that comes late still settles, and then the job's second result is false", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  const t = q.ticket;
  await rig.drainAll(a);
  a.m.h.terminate();
  const b = await rig.joined(q);
  b.act = () => true;
  await rig.drainAll(b);
  assert.equal(q.settle(t), true, "the result of the dead worker");
  assert.equal(q.settle(t), false, "the result of the second run");
  assert.equal(q.dupes, 1);
  b.end.done(t);
  await rig.pump();
  assert.deepEqual([q.pending, q.held], [0, 0]);
});

both("Q9 a late result before the job is taken again: the queue stays whole", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  a.m.h.terminate();
  assert.equal(q.settle(q.ticket), true);
  const b = await rig.joined(q);
  await rig.drainAll(b);
  b.jobs.length = 0;
  for (let i = 0; i < 4; i++) assert.equal(q.push([10 + i], 0), 0, "all four slots");
  await rig.drainAll(b);
  assert.deepEqual(b.data(), [10, 11, 12, 13]);
});

both("Q9 src changed after push(): the job has what was pushed", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  const src = [1, 2];
  q.push(src, 0);
  src[0] = 50;
  src[1] = 60;
  await rig.drainAll(e);
  assert.deepEqual(e.jobs[0].data, [1, 2]);
});

both("Q9 a worker that closes itself is not seen: terminate() gives its job away", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  a.m.ctx.close();
  await rig.pump();
  const b = await rig.joined(q);
  await rig.drainAll(b);
  assert.deepEqual([q.workers, q.pending, b.jobs.length], [2, 1, 0], "nobody called terminate()");
  a.m.h.terminate();
  await rig.pump();
  await allRun(rig, q, b, 1);
});

test("Q9 a terminate() with no memory for the new shared memory: push() is FULL until it is made", () => inRig("shared", async (rig) => {
  const q = rig.queue(), a = await rig.joined(q), b = await rig.joined(q);
  a.act = () => true;
  q.push([1], 0);
  await rig.drainAll(a);
  const real = globalThis.SharedArrayBuffer;
  let asked = 0;
  globalThis.SharedArrayBuffer = class { constructor() { asked++; throw new RangeError("qa: no memory"); } };
  try { a.m.h.terminate(); } catch (e) { assert.match(e.message, /qa: no memory/); }
  await rig.pump();
  const full = asked > 0 ? q.push([2], 0) : null;
  globalThis.SharedArrayBuffer = real;
  assert.ok(asked > 0, "a lost worker costs a new shared memory");
  assert.equal(full, 1, "FULL while the recovery is owed");
  assert.equal(q.push([3], 0), 0);
  await rig.pump();
  await rig.drainAll(b);
  assert.deepEqual(sorted(b.data()), [1, 3]);
}));

// ------------------------------------------- Q10 reserved types and order --

async function onlyQueueMessages(rig, q) {
  const m = rig.member();
  const before = rig.other;
  q.join(m.h);
  await rig.pump();
  const e = rig.end(m, { inflight: 2 });
  await rig.pump();
  e.end.watch();
  q.push([1], 0);
  await rig.until(() => e.jobs.length === 1, "run");
  e.end.unwatch();
  await rig.pump();
  e.end.dispose();
  await rig.pump();
  q.dispose();
  await rig.pump();
  assert.equal(rig.other - before, 0, "posts without a lw:mq: type");
  assert.ok(rig.count("up") >= 2 && rig.count("down") >= 2);
}

both("Q10 every message of the queue has a lw:mq: type", async (rig) => {
  await onlyQueueMessages(rig, rig.queue());
});

both("Q10 control: a queue that posts anything else fails that check", async (rig) => {
  const q = rig.queue();
  const wrong = new Proxy(q, {
    get(t, k) {
      if (k === "join") return (h) => { h.post("extra", 1); t.join(h); };
      return t[k];
    }
  });
  await mustFail(() => onlyQueueMessages(rig, wrong), /posts without a lw:mq: type/);
});

async function sourceThrows(rig) {
  const q = rig.queue(), e = await rig.joined(q);
  q.push([1, 1], 0);
  const before = [q.ticket, q.pending];
  const src = { 0: 5, get 1() { throw new Error("qa src"); } };
  for (let i = 0; i < 6; i++) assert.throws(() => q.push(src, 0), /qa src/);
  assert.deepEqual([q.ticket, q.pending, q.held], [...before, 0], "a push that threw left nothing");
  for (let i = 2; i < 5; i++) assert.equal(q.push([i, i], 0), 0, "no slot was lost");
  assert.equal(q.push([9, 9], 0), 1);
  await rig.drainAll(e);
  assert.deepEqual(e.jobs.map((j) => j.data), [[1, 1], [2, 2], [3, 3], [4, 4]]);
}

both("Q10 a src getter that throws queues nothing and loses no slot", sourceThrows);

both("Q10 a src getter that calls push(): two whole jobs", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  let inner = null, innerTicket = null;
  const src = { 0: 1, get 1() { if (inner === null) { inner = q.push([7, 8], 0); innerTicket = q.ticket; } return 2; } };
  assert.equal(q.push(src, 0), 0);
  assert.equal(inner, 0);
  assert.notEqual(q.ticket, innerTicket, "the ticket is of the push accepted last");
  assert.equal(q.pending, 2);
  const outer = q.ticket;
  await rig.drainAll(e);
  const by = new Map(e.jobs.map((j) => [j.t, j.data]));
  assert.deepEqual([by.get(innerTicket), by.get(outer), e.jobs.length], [[7, 8], [1, 2], 2]);
  assert.equal(q.settle(outer), true);
  assert.equal(q.settle(innerTicket), true);
});

both("Q10 a re-entrant push() at one free slot: one is FULL, no payload is mixed", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  for (let i = 0; i < 3; i++) q.push([i, i], 0);
  let inner = null;
  const src = { 0: 10, get 1() { if (inner === null) inner = q.push([20, 21], 0); return 11; } };
  const outer = q.push(src, 0);
  assert.deepEqual(sorted([inner, outer]), [0, 1]);
  assert.equal(q.pending, 4);
  await rig.drainAll(e);
  assert.deepEqual(e.jobs.slice(3).map((j) => j.data), [outer === 0 ? [10, 11] : [20, 21]]);
  assert.equal(e.jobs.length, 4);
});

both("Q10 a src getter that calls settle() or drain()", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  q.push([1, 1], 0);
  const first = q.ticket;
  await rig.drainAll(e);
  let got = null, ran = null;
  const src = { 0: 2, get 1() { if (got === null) { got = q.settle(first); ran = e.end.drain(); } return 3; } };
  assert.equal(q.push(src, 0), 0);
  assert.deepEqual([got, ran], [true, 0], "a job that is half written is not there");
  await rig.drainAll(e);
  assert.deepEqual(e.jobs.map((j) => j.data), [[1, 1], [2, 3]]);
  assert.equal(q.pending, 1);
});

both("Q10 a src getter that calls dispose()", async (rig) => {
  const q = rig.queue(), e = await rig.joined(q);
  const src = { 0: 2, get 1() { q.dispose(); return 3; } };
  const code = q.push(src, 0);
  assert.ok(code === 4 || code === 0, "a code, no throw: " + code);
  await rig.pump();
  await rig.drainAll(e);
  assert.deepEqual([q.pending, q.push([1], 0), e.jobs.length, e.end.attached], [null, 4, 0, false]);
});

both("Q10 control: the check of a throwing source fails when the getter does not throw", async (rig) => {
  const real = rig.queue.bind(rig);
  let leaked = false;
  rig.queue = (...a) => {
    const q = real(...a);
    return new Proxy(q, {
      get(t, k) {
        if (k === "push") return (src, o, n) => { try { return t.push(src, o, n); } catch (x) { if (!leaked) { leaked = true; t.push([0, 0], 0); } throw x; } };
        return t[k];
      }
    });
  };
  await mustFail(() => sourceThrows(rig), /left nothing/);
});

// Run `op` from the deepest frames the stack has, on the way back.
function atTheLimit(op, frames = 3000) {
  let left = frames;
  const dive = () => {
    try { dive(); } catch (e) { if (!(e instanceof RangeError)) throw e; }
    if (left > 0) { left--; op(); }
  };
  dive();
}

both("Q10 push() at the stack limit: one that throws queued nothing, one that returns 0 is in", async (rig) => {
  const layout = { capacity: 4096, words: 2 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  e.end.watch();
  await rig.pump();
  // Nothing but the push() may fail in op(): a list that grows there could overflow after it.
  const src = Int32Array.of(0, 0), result = new Int8Array(4000).fill(-1);
  let n = 0;
  const op = () => {
    const id = n++;
    src[0] = src[1] = id;
    try { result[id] = q.push(src, 0, 2); } catch { result[id] = -2; }
  };
  op();
  // Where the last frame falls depends on the frame sizes: 24 starting depths.
  const from = (k) => (k > 0 ? from(k - 1) : atTheLimit(op, 120));
  for (let k = 0; k < 24; k++) from(k);
  const accepted = [], threw = result.filter((c) => c === -2).length;
  result.forEach((c, id) => { if (c === 0) accepted.push(id); });
  assert.ok(threw > 0 && accepted.length > 0, "both kinds: " + threw + " threw, " + accepted.length + " in");
  assert.equal(q.pending, accepted.length);
  src[0] = src[1] = -1;
  assert.equal(q.push(src, 0, 2), 0, "the next push() wakes what sleeps");
  await rig.until(() => e.jobs.length === accepted.length + 1, "all run");
  assert.deepEqual(sorted(e.jobs.map((j) => (j.data[0] === j.data[1] ? j.data[0] : NaN))), sorted([...accepted, -1]));
});

both("Q10 settle() and dispose() cut at the stack limit: call them again", async (rig) => {
  const layout = { capacity: 1024, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, {}, layout);
  const tickets = [];
  for (let i = 0; i < 400; i++) { q.push([i], 0); tickets.push(q.ticket); }
  let i = 0, yes = 0;
  atTheLimit(() => {
    const t = tickets[i++];
    try { if (q.settle(t)) yes++; } catch { /* cut */ }
  });
  for (const t of tickets) if (q.settle(t)) yes++;
  assert.equal(q.pending, 0, "none left");
  assert.ok(yes <= 400, "true at most once each: " + yes);
  atTheLimit(() => { try { q.dispose(); } catch { /* cut */ } });
  q.dispose();
  await rig.pump();
  assert.deepEqual([q.pending, e.end.attached], [null, false]);
});

both("Q10 ctx.mpmc() and join() cut at the stack limit: call them again", async (rig) => {
  const q = rig.queue(), m = rig.member();
  let e = null, joined = false;
  const other = [];
  atTheLimit(() => {
    if (e === null) { try { e = rig.end(m); } catch (x) { if (!(x instanceof RangeError)) other.push(x); } }
    else if (!joined) { try { q.join(m.h); joined = true; } catch (x) { if (!(x instanceof RangeError)) other.push(x); } }
  });
  assert.deepEqual(other, [], "nothing but RangeError: a cut call left nothing behind");
  if (e === null) e = rig.end(m);
  if (!joined) q.join(m.h);
  await rig.pump();
  assert.equal(q.workers, 1);
  q.push([1], 0);
  await allRun(rig, q, e, 1);
});

both("Q10 done(), drain(), watch(), unwatch() cut at the stack limit: call them again", async (rig) => {
  const layout = { capacity: 256, words: 1 };
  const q = rig.queue(layout), e = await rig.joined(q, { inflight: 256 }, layout);
  const seen = new Set();
  e.act = (job) => { seen.add(job.data[0]); return true; };
  for (let i = 0; i < 200; i++) q.push([i], 0);
  await rig.drainAll(e);
  assert.equal(seen.size, 200);
  const held = e.jobs.map((j) => j.t);
  let k = 0;
  atTheLimit(() => { try { e.end.done(held[k++ % 200]); } catch { /* cut */ } });
  for (const t of held) e.end.done(t);
  await rig.pump();
  await rig.drainAll(e);
  for (const t of held) assert.equal(q.settle(t), true);
  assert.deepEqual([q.pending, q.held, e.jobs.length], [0, 0, 200], "all finished, none twice");
  e.act = (job) => { seen.add(job.data[0]); };
  for (let i = 200; i < 256; i++) q.push([i], 0);
  await rig.pump();
  atTheLimit(() => { try { e.end.drain(1); } catch { /* cut */ } }, 200);
  atTheLimit(() => { try { e.end.watch(); e.end.unwatch(); } catch { /* cut */ } }, 200);
  e.end.unwatch();
  assert.equal(e.end.watch(), true);
  await rig.until(() => seen.size === 256, "every job runs: " + seen.size);
  for (const j of e.jobs.slice(200)) q.settle(j.t);
  await rig.quiet();
  assert.deepEqual([q.pending, q.held], [0, 0]);
});

// ------------------------------------------------- Q8 on real Node threads --

// The page's Worker is a node:worker_threads thread. `flags[0]` (shared with the threads) makes the
// next post of `lw:mq:done` throw while it is above 0; `flags[1]` makes the next onJob throw.
async function realThreads(mode, fn) {
  const real = { Blob: globalThis.Blob, Worker: globalThis.Worker, make: NativeURL.createObjectURL, revoke: NativeURL.revokeObjectURL };
  const coi = Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated");
  const flags = new Int32Array(new SharedArrayBuffer(8)), threads = [], sources = new Map();
  const prelude = 'const { parentPort, workerData } = require("node:worker_threads"); globalThis.qaFlags = workerData; globalThis.crossOriginIsolated = ' + (mode === "shared") + ";" +
    "globalThis.self = { onmessage: null, close() { process.exit(); }, postMessage(d, t) {" +
    ' if (d && d.t === "lw:mq:done" && Atomics.sub(workerData, 0, 1) > 0) throw new Error("qa: post done"); parentPort.postMessage(d, t); } };' +
    'parentPort.on("message", (d) => { if (self.onmessage) self.onmessage({ data: d }); });\n';
  let urlN = 0;
  globalThis.crossOriginIsolated = mode === "shared";
  globalThis.Blob = class { constructor(parts) { this.src = parts.join(""); } };
  NativeURL.createObjectURL = (b) => { const u = "blob:mq-threads/" + ++urlN; sources.set(u, b.src); return u; };
  NativeURL.revokeObjectURL = (u) => { sources.delete(u); };
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = null;
      const log = { errors: [], exited: false, thread: new Thread(prelude + sources.get(url), { eval: true, workerData: flags }) };
      this.thread = log.thread;
      threads.push(log);
      log.thread.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
      log.thread.on("error", (e) => { log.errors.push(e.message); });
      log.thread.on("exit", () => { log.exited = true; });
    }
    postMessage(d, t) { this.thread.postMessage(d, t); }
    terminate() { this.onmessage = null; this.thread.terminate(); }
  };
  const until = async (cond, what) => {
    const t0 = Date.now();
    while (!cond()) { if (Date.now() - t0 > 10000) assert.fail("never came true: " + what); await sleep(1); }
  };
  const made = [];
  try {
    const h = defineWorker((ctx) => {
      const jobs = ctx.mpmc({ capacity: 4, words: 2 }, {
        onJob(view, offset, length, ticket) {
          ctx.post("ran", [ticket, view[offset]]);
          if (Atomics.sub(globalThis.qaFlags, 1, 1) > 0) throw new Error("qa: onJob");
        }
      });
      jobs.watch();
    });
    const q = mpmc({ capacity: 4, words: 2 });
    made.push(q, h);
    await fn({ h, q, flags, threads, until });
  } finally {
    if (made.length) { made[0].dispose(); made[1].destroy(); }
    for (const t of threads) await t.thread.terminate();
    globalThis.Blob = real.Blob; globalThis.Worker = real.Worker;
    NativeURL.createObjectURL = real.make; NativeURL.revokeObjectURL = real.revoke;
    if (coi) Object.defineProperty(globalThis, "crossOriginIsolated", coi); else delete globalThis.crossOriginIsolated;
  }
}

// A thread that ends on `flags`, then the replacement. All three jobs must run on it or be done.
async function threadEnds({ h, q, flags, threads, until }, arm, text) {
  const ran = [];
  // Once: a handle keeps its listeners over terminate() and spawn().
  h.on("ran", (d) => { ran.push({ by: threads.length - 1, t: d[0], v: d[1] }); });
  const start = () => { h.spawn(); q.join(h); };
  arm(flags);
  start();
  const tickets = [];
  for (const v of [1, 2, 3]) { assert.equal(q.push([v], 0), 0); tickets.push(q.ticket); }
  await until(() => threads[0].exited, "the thread ends");
  assert.match(threads[0].errors.join(), text);
  await sleep(10);
  assert.deepEqual([q.workers, q.pending], [1, 3], "the queue does not hear of it");
  flags.fill(0);
  h.terminate();
  assert.equal(q.workers, 0);
  start();
  await until(() => ran.filter((r) => r.by === 1).length === 3, "all jobs run on the new thread");
  assert.deepEqual(sorted(ran.filter((r) => r.by === 1).map((r) => r.v)), [1, 2, 3]);
  for (const t of tickets) assert.equal(q.settle(t), true);
  assert.deepEqual([q.workers, q.pending, threads[1].exited], [1, 0, false]);
}

test("Q8 a real thread whose done() cannot be posted ends; terminate(), spawn(), join() and all jobs run", () =>
  realThreads("transfer", (r) => threadEnds(r, (flags) => Atomics.store(flags, 0, 1000), /qa: post done/)));

for (const mode of MODES) {
  test("Q8 a real thread whose onJob throws under watch() ends; the queue does not hear of it [" + mode + "]", () =>
    realThreads(mode, (r) => threadEnds(r, (flags) => Atomics.store(flags, 1, 1), /qa: onJob/)));
}

test("Q8 control: a thread that nothing makes fail does not end", () => realThreads("transfer", async (r) => {
  await mustFail(async () => {
    const t0 = Date.now();
    await threadEnds({ ...r, until: async (cond, what) => { while (!cond() && Date.now() - t0 < 500) await sleep(1); assert.ok(cond(), "never: " + what); } }, () => {}, /x/);
  }, /never: the thread ends/);
}));
