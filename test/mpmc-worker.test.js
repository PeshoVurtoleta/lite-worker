// test/mpmc-worker.test.js -- the worker's end of mpmc(). Written from the specification and
// the unit contract, not from the implementation: every number is worked out next to the case that uses it.
// Each check is a function of a loaded engine { mpmc, end, lib, text }, so that a mutant of Worker.js can be
// run through it.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync, openSync, closeSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { Worker as NodeWorker } from "node:worker_threads";
import { syncPair, pairTyped, xorshift32 } from "./torture/harness.mjs";
import { splice, importText } from "./torture/parity-trace.mjs";
import {
  scriptWorker, spyAtomics, geometry,
  DEQ, ENQ, EPOCH, WAITERS, STATE, CAP, WORDS, TYPE, GEN, CELLS,
} from "./tools/mpmc-rig.mjs";

// harness.mjs replaces globalThis.URL with a mock, so paths are built without it.
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
const SRC = readFileSync(join(ROOT, "Worker.js"), "utf8");
const NS = await import("../Worker.js");
const T = { timeout: 30000 };
const M30 = 0x40000000;                    // positions, seq values and EPOCH stay in [0, 2^30)

// --- loading ----------------------------------------------------------------

// The two texts of the worker's end, cut out of a Worker.js text and built by themselves.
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
  return { text, lib, mpmc: lib.mpmc, get end() { return end || (end = endOf(text)); } };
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

// Take over the two process-level error events, so that a throw out of a pass is data of the check.
function catching() {
  const kinds = ["unhandledRejection", "uncaughtException"];
  const saved = kinds.map((k) => process.listeners(k));
  const got = [], from = [];
  kinds.forEach((k) => { process.removeAllListeners(k); process.on(k, (e) => { got.push(e); from.push(k); }); });
  return {
    got, from,
    off() {
      kinds.forEach((k, i) => { process.removeAllListeners(k); saved[i].forEach((f) => process.on(k, f)); });
    },
  };
}

// --- a scripted main ----------------------------------------------------------

// One generation, built from the "Memory" section: header words, seq = p for p in 0 .. cap - 1.
function forge(layout, { w = 7, g = 1 } = {}) {
  const cap = layout.capacity, words = layout.words, type = layout.type || "i32";
  const geo = geometry(cap, words, type);
  const sab = new SharedArrayBuffer(geo.bytes);
  const i32 = new Int32Array(sab), f64 = new Float64Array(sab);
  for (let p = 0; p < cap; p++) i32[CELLS + 2 * p] = p;
  i32[CAP] = cap; i32[WORDS] = words; i32[TYPE] = type === "f64" ? 1 : 0;
  Atomics.store(i32, GEN, g);
  const mask = cap - 1;
  const at = (ticket) => (geo.T + (ticket & mask) * geo.stride) / 4;
  const bump = () => {
    const e = Atomics.load(i32, EPOCH);
    Atomics.compareExchange(i32, EPOCH, e, (e + 1) % M30);
  };
  const m = {
    sab, i32, f64, geo, cap, w, g,
    owner: (ticket) => Atomics.load(i32, at(ticket)),
    ownerAt: at,
    // Slot written, then the cell at ENQ. No wake.
    publish(ticket, values = [ticket + 100], length = values.length) {
      const a = at(ticket);
      Atomics.store(i32, a, 0);
      i32[a + 1] = length;
      const view = type === "f64" ? f64 : i32;
      const base = (a * 4 + 8) / geo.elt;
      for (let i = 0; i < values.length; i++) view[base + i] = values[i];
      const p = Atomics.load(i32, ENQ), c = CELLS + 2 * (p & mask);
      assert.equal(Atomics.load(i32, c), p, "scripted main: the cell of ENQ is free");
      i32[c + 1] = ticket;
      Atomics.store(i32, c, (p + 1) % M30);
      Atomics.store(i32, ENQ, (p + 1) % M30);
      return ticket;
    },
    // As main's push does it: publish, then look at WAITERS.
    push(ticket, values, length) {
      m.publish(ticket, values, length);
      if (Atomics.load(i32, WAITERS) !== 0) { bump(); Atomics.notify(i32, EPOCH, 1); }
      return ticket;
    },
    seal() {
      Atomics.store(i32, STATE, 1);
      bump();
      Atomics.notify(i32, EPOCH);
    },
    seed(pos) {
      for (let i = 0; i < cap; i++) {
        const p = (pos + i) % M30;
        Atomics.store(i32, CELLS + 2 * (p & mask), p);
      }
      Atomics.store(i32, DEQ, pos); Atomics.store(i32, ENQ, pos);
    },
    waiters: () => Atomics.load(i32, WAITERS),
  };
  return m;
}

// The main end of the messages on transport t. mem: answer every hello with it (null = keep silent).
function scriptMain(t, mem, { id = 0 } = {}) {
  const s = {
    hellos: [], nos: [], lefts: [], mem,
    gen(m, k = 1, over = {}) { t.post("lw:mq:gen", Object.assign({ id, k, w: m.w, g: m.g, sab: m.sab }, over)); },
    end(k = 1, w = s.mem ? s.mem.w : 1) { t.post("lw:mq:end", { id, k, w }); },
    join() { t.post("lw:mq:join", { id }); },
  };
  t.on("lw:mq:hello", (d) => { if (d.id === id) { s.hellos.push({ ...d }); if (s.mem) s.gen(s.mem, d.k); } });
  t.on("lw:mq:no", (d) => { if (d.id === id) s.nos.push({ ...d }); });
  t.on("lw:mq:left", (d) => { if (d.id === id) s.lefts.push({ ...d }); });
  return s;
}

const L4 = { capacity: 4, words: 1 };

// One end on a sync pair with a scripted main. options.onJob is wrapped: every call is recorded.
function setup(M, { layout = L4, options = {}, w = 7, onJob } = {}) {
  const [a, b] = syncPair(true);
  const mem = forge(layout, { w });
  const main = scriptMain(a, mem);
  const calls = [];
  const rec = (view, offset, length, ticket) => {
    calls.push({ view, offset, length, ticket, value: view[offset] });
    return onJob ? onJob(view, offset, length, ticket, calls.length) : undefined;
  };
  const end = M.end(b, layout, Object.assign({ onJob: rec }, options));
  assert.equal(end.attached, true, "setup: attached after the gen inside the hello");
  return { a, b, mem, main, end, calls };
}
const tickets = (calls) => calls.map((c) => c.ticket);

// Record the posts of a transport; `before(type, data)` runs ahead of each and may change or throw.
function tap(t, before) {
  const log = [], p0 = t.post.bind(t);
  t.post = (type, data) => {
    log.push({ type, data: data !== null && typeof data === "object" ? { ...data } : data });
    if (before) before(type, data);
    return p0(type, data);
  };
  return log;
}
const listeners = (t) => { let n = 0; t._t.forEach((s) => { n += s.size; }); return n; };
const bytesOf = (mem) => Array.from(new Uint8Array(mem.sab, mem.geo.T));
const MQ = (e) => e instanceof Error && e.message.startsWith("lite-worker: mpmc");

// ===========================================================================
// Checks
// ===========================================================================
const C = {};

// --- 1 layout ----------------------------------------------------------------

// {2,1,i32}: T = (640+16+127)&~127 = 768, stride 16, 800 -> 896; slot 1 at element (16+8)/4 = 6 from T.
// {8,3,f64}: T = (640+64+127)&~127 = 768, stride 32, 1024; slot 1 at element (32+8)/8 = 5 from T.
C.layout = (M) => {
  for (const [layout, bytes, offset, Type, values] of [
    [{ capacity: 2, words: 1 }, 896, 6, Int32Array, [31]],
    [{ capacity: 8, words: 3, type: "f64" }, 1024, 5, Float64Array, [1.5, 2.25, 3.125]],
  ]) {
    const x = setup(M, { layout });
    assert.equal(x.mem.sab.byteLength, bytes, "layout: bytes");
    x.mem.publish(1, values);
    assert.equal(x.end.drain(), 1, "layout: one job");
    const c = x.calls[0];
    assert.ok(c.view instanceof Type, "layout: view type");
    assert.equal(c.view.buffer, x.mem.sab, "layout: view over the memory");
    assert.equal(c.view.byteOffset, 768, "layout: the view starts at the job table");
    assert.equal(c.view.byteLength, layout.capacity * ((bytes === 896) ? 16 : 32), "layout: the view is the whole table");
    assert.equal(c.offset, offset, "layout: slot 1's offset");
    assert.equal(c.length, values.length, "layout: LENGTH");
    assert.equal(c.ticket, 1, "layout: ticket");
    values.forEach((v, i) => assert.equal(c.view[c.offset + i], v, "layout: payload " + i));
  }
};

C.wrongGen = (M) => {
  const layout = { capacity: 2, words: 1 };                       // 896 bytes, see C.layout
  const copyInto = (sab, buf) => { new Uint8Array(buf).set(new Uint8Array(sab).subarray(0, Math.min(sab.byteLength, buf.byteLength))); return buf; };
  const word = (d, index, value) => { Atomics.store(new Int32Array(d.sab), index, value); };
  const cases = [
    ["a plain ArrayBuffer", "memory", (d) => { d.sab = copyInto(d.sab, new ArrayBuffer(896)); }],
    ["an object with a byteLength", "memory", (d) => { d.sab = { byteLength: 896 }; }],
    ["a wrong size", "size", (d) => { d.sab = copyInto(d.sab, new SharedArrayBuffer(1024)); }],
    ["CAP", "capacity", (d) => word(d, CAP, 4)],
    ["WORDS", "words", (d) => word(d, WORDS, 2)],
    ["TYPE", "type", (d) => word(d, TYPE, 1)],
    ["the GEN word", "gen", (d) => word(d, GEN, 2)],
    ["g 0", "gen", (d) => { d.g = 0; word(d, GEN, 0); }],
    ["w 0", "gen", (d) => { d.w = 0; }],
  ];
  for (const [name, why, spoil] of cases) {
    const [a, b] = syncPair(true);
    const q = M.mpmc(layout);
    tap(a, (type, d) => { if (type === "lw:mq:gen") spoil(d); });
    const posts = tap(b);
    q.join(a);
    let threw = null, end = null;
    try { end = M.end(b, layout, { onJob() {} }); } catch (e) { threw = e; }
    assert.equal(threw, null, "wrong gen, " + name + ": no throw");
    assert.equal(end.attached, false, "wrong gen, " + name + ": not attached");
    const nos = posts.filter((p) => p.type === "lw:mq:no");
    assert.deepEqual(nos.map((p) => p.data), [{ id: 0, k: 1, why }], "wrong gen, " + name + ": one no, why " + why);
    assert.equal(q.workers, 0, "wrong gen, " + name + ": main counts no worker");
    assert.equal(end.watch(), false, "wrong gen, " + name + ": watch() after no");
    assert.equal(end.watching, false, "wrong gen, " + name + ": watching after no");
    assert.equal(end.drain(), 0, "wrong gen, " + name + ": drain() after no");
    assert.equal(posts.filter((p) => p.type === "lw:mq:left").length, 0, "wrong gen, " + name + ": no left with the no");
    const hellos = posts.filter((p) => p.type === "lw:mq:hello").length;
    a.post("lw:mq:join", { id: 0 });
    assert.equal(posts.filter((p) => p.type === "lw:mq:hello").length, hellos, "wrong gen, " + name + ": ended for good, no hello on join");
    q.dispose();
  }
};

// --- 2 handshake -------------------------------------------------------------

C.handshake = async (M) => {
  const layout = L4;
  for (const [pairName, pair] of [["sync", () => syncPair(true)], ["typed", pairTyped]]) {
    for (const order of ["main first", "worker first", "crossed"]) {
      const name = pairName + ", " + order;
      const [a, b] = pair();
      const q = M.mpmc(layout);
      const toW = tap(a), toM = tap(b);
      let end;
      const calls = [];
      const make = () => M.end(b, layout, { onJob: (v, o) => { calls.push(v[o]); } });
      if (order === "main first") { q.join(a); await nap(2); end = make(); }
      else if (order === "worker first") { end = make(); await nap(2); q.join(a); }
      else { q.join(a); end = make(); }
      await until(() => end.attached, "handshake " + name + ": attached");
      await nap(2);
      assert.equal(toW.filter((p) => p.type === "lw:mq:gen").length, 1, "handshake " + name + ": one gen for the k");
      const hello = toM.find((p) => p.type === "lw:mq:hello");
      assert.deepEqual(hello.data, { id: 0, k: 1 }, "handshake " + name + ": hello { id, k }");
      assert.equal(toM.filter((p) => p.type === "lw:mq:no").length, 0, "handshake " + name + ": no refusal");
      assert.equal(q.push([5], 0), 0);
      assert.equal(end.drain(), 1, "handshake " + name + ": a job");
      assert.deepEqual(calls, [5]);
      end.dispose(); q.dispose();
    }
  }
  // Two ends on one ctx: k 1 and 2, worker ids 1 and 2 (ids start at 1); k also counts over queue ids.
  for (const ids of [[0, 0], [0, 5]]) {
    const [a, b] = syncPair(true);
    const toW = tap(a), toM = tap(b);
    const q0 = M.mpmc(layout, { id: ids[0] });
    q0.join(a);
    const q1 = ids[1] === ids[0] ? q0 : M.mpmc(layout, { id: ids[1] });
    if (q1 !== q0) q1.join(a);
    const e0 = M.end(b, layout, { id: ids[0], onJob() {} });
    const e1 = M.end(b, layout, { id: ids[1], onJob() {} });
    assert.ok(e0.attached && e1.attached, "two ends: both attached");
    const ks = toM.filter((p) => p.type === "lw:mq:hello").map((p) => p.data.k);
    assert.deepEqual([...new Set(ks)], [1, 2], "two ends: k counts from 1 over all queue ids");
    const gens = toW.filter((p) => p.type === "lw:mq:gen").map((p) => [p.data.id, p.data.k, p.data.w]);
    assert.deepEqual(gens, ids[1] === ids[0] ? [[0, 1, 1], [0, 2, 2]] : [[0, 1, 1], [5, 2, 2]], "two ends: one gen per k");
    e0.dispose(); e1.dispose(); q0.dispose(); q1.dispose();
  }
};

C.messages = (M) => {
  {
    const x = setup(M);
    const posts = tap(x.b);
    x.main.gen(x.mem);
    assert.equal(posts.length, 0, "repeated gen of a live generation: no answer");
    assert.equal(x.end.attached, true, "repeated gen: still attached");
    // Another id, another k, a wrong shape: ignored.
    x.main.gen(x.mem, 2, { g: 9 });
    x.a.post("lw:mq:gen", { id: 3, k: 1, w: 7, g: 9, sab: x.mem.sab });
    x.a.post("lw:mq:end", { id: 3, k: 1, w: 100 });
    x.a.post("lw:mq:end", { id: 0, k: 2, w: 100 });
    for (const type of ["lw:mq:gen", "lw:mq:end", "lw:mq:join"]) { x.a.post(type, null); x.a.post(type, 5); }
    assert.equal(posts.length, 0, "foreign data: no answer");
    assert.equal(x.end.attached, true, "foreign data: still attached");
    x.main.join();
    assert.deepEqual(posts.map((p) => [p.type, p.data]), [["lw:mq:hello", { id: 0, k: 1 }]], "join: hello again");
    posts.length = 0;
    x.mem.seal();
    x.main.gen(x.mem);
    assert.deepEqual(posts.map((p) => [p.type, p.data.why]), [["lw:mq:no", "gen"]], "the same g while its memory is sealed: no gen");
    assert.equal(x.end.attached, false);
  }
  {
    const x = setup(M);
    const posts = tap(x.b);
    x.main.gen(x.mem, 1, { w: 8 });
    assert.deepEqual(posts.map((p) => [p.type, p.data.why]), [["lw:mq:no", "gen"]], "the same g with another w: no gen");
  }
  {
    const x = setup(M);
    const posts = tap(x.b);
    x.main.end();
    assert.equal(x.end.attached, false, "end: not attached");
    assert.equal(x.end.watch(), false, "end: watch() false");
    assert.equal(x.end.drain(), 0, "end: drain() 0");
    assert.equal(posts.length, 0, "end: nothing is posted");
    x.main.join();
    assert.equal(posts.length, 0, "ended end: a join gets no hello");
    x.main.gen(forge(L4, { g: 2 }));
    assert.deepEqual(posts.map((p) => [p.type, p.data]), [["lw:mq:no", { id: 0, k: 1, why: "ended" }]], "ended end: a later gen gets no ended");
    posts.length = 0;
    x.end.dispose(); x.end.dispose();
    assert.deepEqual(posts.map((p) => [p.type, p.data]), [["lw:mq:left", { id: 0, k: 1 }]], "dispose() after end posts left once");
    assert.equal(listeners(x.b), 0, "dispose(): listeners off");
  }
  {
    // Unattached: nobody answers the hello.
    const [, b] = syncPair(true);
    const posts = tap(b);
    const end = M.end(b, L4, { onJob() {} });
    assert.equal(end.attached, false);
    assert.equal(end.drain(), 0, "unattached: drain() 0");
    posts.length = 0;
    end.dispose(); end.dispose();
    assert.deepEqual(posts.map((p) => [p.type, p.data]), [["lw:mq:left", { id: 0, k: 1 }]], "dispose() unattached posts left once");
    assert.equal(listeners(b), 0, "dispose() unattached: listeners off");
  }
  // A throw in on() or in the hello post: no listener stays, the error is thrown.
  for (const at of [1, 2, 3]) {
    const [, b] = syncPair(true);
    let n = 0;
    const ctx = { post: b.post.bind(b), on: (type, fn) => { if (++n === at) throw new Error("on failed"); return b.on(type, fn); } };
    assert.throws(() => M.end(ctx, L4, { onJob() {} }), /on failed/, "on() throws at call " + at);
    assert.equal(listeners(b), 0, "on() throws at call " + at + ": no listener stays");
  }
  {
    const [, b] = syncPair(true);
    const ctx = { on: b.on.bind(b), post: () => { throw new Error("post failed"); } };
    assert.throws(() => M.end(ctx, L4, { onJob() {} }), /post failed/);
    assert.equal(listeners(b), 0, "hello post throws: no listener stays");
  }
};

// --- 3 options ---------------------------------------------------------------

C.options = (M) => {
  const [, b] = syncPair(true);
  let touched = 0;
  const ctx = { on: (t, f) => { touched++; return b.on(t, f); }, post: (t, d) => { touched++; b.post(t, d); } };
  const onJob = () => {};
  const bad = (options, re, what) => {
    assert.throws(() => M.end(ctx, L4, options), (e) => MQ(e) && re.test(e.message), "options: " + what);
  };
  bad({ onJob, inflght: 1 }, /did you mean 'inflight'/, "unknown key with a hint");
  bad(undefined, /needs options\.onJob/, "no options");
  bad({}, /needs options\.onJob/, "onJob missing");
  bad({ onJob: 1 }, /onJob/, "onJob not a function");
  for (const inflight of [0, 1.5, 5, "1", NaN]) bad({ onJob, inflight }, /inflight/, "inflight " + inflight);   // capacity 4
  bad({ onJob, wake: "x" }, /wake/, "wake x");
  assert.throws(() => M.end(ctx, { capacity: 3, words: 1 }, { onJob }), MQ, "options: capacity 3");
  assert.equal(touched, 0, "options: nothing was posted or listened to");
  const posts = tap(b);
  M.end(ctx, L4, { onJob, inflight: 4, wake: "manual" });
  assert.deepEqual(posts.map((p) => p.data.k), [1], "options: a refused call takes no k");
  assert.equal(Object.keys(ctx).indexOf("__lwMqk"), -1, "options: the counter on ctx is not enumerable");
  const frozen = Object.preventExtensions({ on: b.on.bind(b), post: b.post.bind(b) });
  assert.throws(() => M.end(frozen, L4, { onJob }), MQ, "options: a ctx that is not extensible");
  // Each option is read once.
  const reads = { onJob: 0, inflight: 0, wake: 0 };
  M.end(ctx, L4, {
    get onJob() { reads.onJob++; return onJob; },
    get inflight() { reads.inflight++; return 2; },
    get wake() { reads.wake++; return "auto"; },
  });
  assert.deepEqual(reads, { onJob: 1, inflight: 1, wake: 1 }, "options: each read once");
};

// --- 4 order in the shared words ----------------------------------------------

C.order = (M) => {
  {
    let spy = null, inside = null;
    const x = setup(M, {
      onJob: (v, o, len, t) => {
        spy.ops.push({ kind: "onJob" });
        inside = { owner: x.mem.owner(t), seq: x.mem.i32[CELLS], deq: x.mem.i32[DEQ] };
      },
    });
    x.mem.publish(1);
    spy = spyAtomics();
    try { x.end.drain(1); } finally { spy.restore(); }
    // w = 7; position 0 of a ring of 4: released seq = 0 + 4.
    assert.deepEqual(inside, { owner: 7, seq: 4, deq: 1 }, "order: claimed, released and owned before onJob");
    const ops = spy.ops;
    const cas = ops.findIndex((p) => p.kind === "compareExchange" && p.index === DEQ);
    const release = ops.findIndex((p) => p.kind === "store" && p.index === CELLS && p.args[0] === 4);
    const own = ops.findIndex((p) => p.kind === "store" && p.args[0] === 7);
    const job = ops.findIndex((p) => p.kind === "onJob");
    const mark = ops.findIndex((p) => p.kind === "store" && p.args[0] === -7);
    assert.ok(cas >= 0 && release > cas, "order: claim CAS, then the cell release");
    assert.ok(own > release, "order: OWNER = w after the cell release");
    assert.ok(job > own, "order: onJob after OWNER");
    assert.ok(mark > job, "order: the finished mark after onJob, never before");
    assert.equal(x.mem.owner(1), -7, "order: marked");
  }
  // done() inside onJob marks then; a return value or a throw after it changes nothing.
  for (const [name, after] of [["undefined", () => undefined], ["true", () => true], ["5", () => 5],
    ["a Promise", () => Promise.resolve()], ["a throw", () => { throw new Error("after done"); }]]) {
    let inside = null;
    const x = setup(M, { onJob: (v, o, len, t, n) => { if (n > 1) return undefined; x.end.done(t); inside = x.mem.owner(t); return after(); } });
    x.mem.publish(1);
    let threw = null;
    try { x.end.drain(); } catch (e) { threw = e; }
    assert.equal(inside, -7, "done inside onJob, " + name + ": marked at once");
    assert.equal(threw === null ? null : threw.message, name === "a throw" ? "after done" : null, "done inside onJob, " + name + ": what drain() throws");
    assert.equal(x.mem.owner(1), -7, "done inside onJob, " + name + ": the mark stays");
    x.mem.publish(2);
    assert.equal(x.end.drain(), 1, "done inside onJob, " + name + ": the place is free and nothing is redelivered");
    assert.deepEqual(tickets(x.calls), [1, 2]);
  }
};

// --- 5 inflight and done() ----------------------------------------------------

C.inflight = (M) => {
  const x = setup(M, { options: { inflight: 2 }, onJob: () => true });
  for (const t of [0, 1, 2, 3]) x.mem.publish(t);
  assert.equal(x.end.drain(), 2, "inflight: at most 2 held");
  assert.equal(x.end.drain(), 0, "inflight: no place, no claim");
  assert.equal(x.mem.i32[DEQ], 2, "inflight: nothing claimed without a place");
  const before = bytesOf(x.mem);
  for (const t of [9, 2, -1, NaN, "0", undefined, null, 0.5]) x.end.done(t);
  assert.deepEqual(bytesOf(x.mem), before, "done(unknown) writes nothing");
  assert.equal(x.end.drain(), 0, "done(unknown) frees no place");
  x.end.done(1);
  assert.equal(x.mem.owner(1), -7, "done: any order");
  assert.equal(x.mem.owner(0), 7, "done: the other is still held");
  assert.equal(x.end.drain(), 1, "done: one place free again");
  const after = bytesOf(x.mem);
  x.end.done(1);
  assert.deepEqual(bytesOf(x.mem), after, "done() twice writes nothing");
  assert.equal(x.end.drain(), 0, "done() twice frees no second place");
  assert.deepEqual(tickets(x.calls), [0, 1, 2]);
};

C.slotKept = (M) => {
  const [a, b] = syncPair(true);
  const q = M.mpmc({ capacity: 2, words: 1 });
  q.join(a);
  const got = [];
  const end = M.end(b, { capacity: 2, words: 1 }, { inflight: 2, onJob: (v, o, len, t) => { got.push(t); return true; } });
  assert.equal(q.push([1], 0), 0);
  assert.equal(q.push([2], 0), 0);
  assert.equal(end.drain(), 2);
  assert.ok(q.settle(got[0]) && q.settle(got[1]), "slot kept: both settled");
  assert.equal(q.push([3], 0), 1, "slot kept: FULL while both jobs are held");
  end.done(got[0]);
  assert.equal(q.push([3], 0), 0, "slot kept: one slot back after done()");
  assert.equal(q.push([4], 0), 1, "slot kept: only one");
  assert.equal(end.drain(), 1);
  q.settle(got[2]);
  end.done(got[0]);                       // the old ticket of the slot that now holds the new job
  assert.equal(q.held, 2, "slot kept: the old ticket marks nothing");
  end.done(got[2]); end.done(got[1]);
  assert.equal(q.held, 0);
  end.dispose(); q.dispose();
};

C.doneResumes = async (M) => {
  const x = setup(M, { onJob: () => true });        // inflight 1
  x.mem.publish(0); x.mem.publish(1);
  assert.equal(x.end.watch(), true);
  await nap();
  assert.equal(x.calls.length, 1, "done resumes: one place, one run");
  x.end.done(0);
  assert.equal(x.calls.length, 1, "done resumes: done() never runs onJob on its own stack");
  await until(() => x.calls.length === 2, "done resumes: done() starts the watch again");
  assert.deepEqual(tickets(x.calls), [0, 1]);
  x.end.done(1);
  await nap();
  x.mem.push(2);
  await until(() => x.calls.length === 3, "done resumes: asleep again and woken");
  x.end.dispose();
};

// --- 6 a second generation ----------------------------------------------------

// Not asserted: which payload view the held entry keeps after a second claim. No rule makes it observable: a
// running job is not called again, and a thrown one is delivered before any claim.
C.secondGen = (M) => {
  {
    const x = setup(M, { options: { inflight: 3 }, onJob: () => true });
    x.mem.publish(0); x.mem.publish(1);
    assert.equal(x.end.drain(), 2);
    x.mem.seal();
    const two = forge(L4, { g: 2 });
    x.main.gen(two);
    two.publish(1);
    assert.equal(x.end.drain(), 0, "second gen: the same ticket is not counted and not run");
    assert.equal(x.calls.length, 2, "second gen: one run of the ticket");
    assert.equal(two.i32[DEQ], 1, "second gen: it was claimed");
    assert.equal(two.owner(1), 7, "second gen: OWNER = w in the new memory at the claim");
    two.publish(2); two.publish(3);
    assert.equal(x.end.drain(), 1, "second gen: the same ticket takes one place, not two");
    assert.deepEqual(tickets(x.calls), [0, 1, 2]);
    assert.equal(x.calls[1].view.buffer, x.mem.sab, "second gen: the running job reads the first memory");
    assert.equal(x.calls[2].view.buffer, two.sab, "second gen: a new job reads the new memory");
    x.end.done(1);
    assert.equal(two.owner(1), -7, "second gen: the mark goes to the memory of the latest claim");
    assert.equal(x.mem.owner(1), 7, "second gen: no mark in the first memory");
    x.end.done(0);
    assert.equal(x.mem.owner(0), -7, "second gen: a job not claimed again is marked in its own memory");
    assert.equal(two.owner(0), 0, "second gen: and not in the newer one");
    x.end.done(2);
    assert.equal(two.owner(2), -7);
  }
  {
    // A thrown job claimed again meanwhile: redelivered once from the first memory, not run twice.
    const x = setup(M, { options: { inflight: 2 }, onJob: (v, o, len, t, n) => { if (n === 1) throw new Error("first"); return true; } });
    x.mem.publish(1, [55]);
    assert.throws(() => x.end.drain(), /first/);
    x.mem.seal();
    const two = forge(L4, { g: 2 });
    x.main.gen(two);
    two.publish(1, [66]);
    assert.equal(x.end.drain(), 1, "thrown and claimed again: the redelivery alone");
    assert.deepEqual(x.calls.map((c) => c.value), [55, 55], "thrown and claimed again: from the first memory");
    assert.equal(x.calls[1].view.buffer, x.mem.sab);
    assert.equal(two.owner(1), 7);
    x.end.done(1);
    assert.equal(two.owner(1), -7, "thrown and claimed again: marked in the new memory");
  }
  {
    // Ticket 5 = slot 1, use 1: another job than ticket 1.
    const x = setup(M, { options: { inflight: 2 }, onJob: () => true });
    x.mem.publish(1);
    assert.equal(x.end.drain(), 1);
    x.mem.seal();
    const two = forge(L4, { g: 2 });
    x.main.gen(two);
    two.publish(5);
    assert.equal(x.end.drain(), 1, "same slot, another ticket: it runs");
    assert.deepEqual(tickets(x.calls), [1, 5]);
    x.end.done(1);
    assert.equal(x.mem.owner(1), -7, "same slot: ticket 1 is marked in its memory");
    assert.equal(two.owner(5), 7, "same slot: ticket 5 is still held");
  }
};

// --- 7 throw -----------------------------------------------------------------

C.thrown = async (M) => {
  for (const by of ["drain", "watch"]) {
    const x = setup(M, {
      options: { inflight: 2 },          // a free place beside the thrown job: a claim could come first
      onJob: (v, o, len, t, n) => {
        if (n === 1) { v[o] = 999; throw new Error("job " + t); }
        if (n === 2) throw new Error("again");
      },
    });
    const c = catching();
    try {
      x.mem.publish(1, [11]);
      x.end.watch();
      await until(() => c.got.length === 1, "throw: it reaches the runtime");
      assert.equal(c.got[0].message, "job 1");
      assert.equal(x.end.watching, false, "throw: the watch ended");
      assert.equal(x.mem.owner(1), 7, "throw: the job stays held");
      x.mem.publish(2, [22]);
      await nap();
      assert.equal(x.calls.length, 1, "throw: nothing runs by itself");
      // The redelivery throws again: kept again, nothing claimed.
      if (by === "drain") assert.throws(() => x.end.drain(), /again/);
      else { x.end.watch(); await until(() => c.got.length === 2, "throw: the second throw"); }
      assert.deepEqual(tickets(x.calls), [1, 1], "throw: redelivered before any claim");
      assert.equal(x.mem.i32[DEQ], 1, "throw: no claim before the redelivery is over");
      assert.equal(x.mem.owner(1), 7, "throw again: still held");
      if (by === "drain") assert.equal(x.end.drain(), 2, "throw: drain() counts the redelivery");
      else { x.end.watch(); await until(() => x.calls.length === 4, "throw: watch() delivers again"); }
      assert.deepEqual(tickets(x.calls), [1, 1, 1, 2], "throw: the thrown job first, then the next");
      assert.deepEqual(x.calls.map((k) => k.value), [11, 999, 999, 22], "throw: the redelivery sees what the handler wrote");
      assert.equal(x.calls[1].view.buffer, x.mem.sab);
      assert.equal(x.mem.owner(1), -7, "throw: marked after the redelivery returned");
      x.end.dispose();
    } finally { c.off(); }
  }
  {
    const x = setup(M, { onJob: () => { throw new Error("boom"); } });
    x.mem.publish(1);
    assert.throws(() => x.end.drain(), /boom/);
    x.end.done(1);
    assert.equal(x.mem.owner(1), -7, "done(ticket) ends a thrown job");
    assert.equal(x.end.drain(), 0, "done(ticket) ends a thrown job: no redelivery");
    assert.equal(x.calls.length, 1);
  }
};

// --- 8 a return value --------------------------------------------------------

C.asyncJob = async (M) => {
  const isAsync = (e) => MQ(e) && e.message.includes("done(ticket)");
  for (const [name, value] of [["a Promise", () => Promise.resolve()], ["5", () => 5], ["null", () => null], ["false", () => false]]) {
    const x = setup(M, { options: { inflight: 2 }, onJob: (v, o, len, t, n) => (n === 1 ? value() : true) });
    x.mem.publish(1);
    x.end.watch();
    assert.throws(() => x.end.drain(), isAsync, "async, " + name + ": the error names done(ticket)");
    assert.equal(x.end.watching, false, "async, " + name + ": the watch ended");
    await nap();
    assert.equal(x.end.drain(), 0, "async, " + name + ": no redelivery");
    assert.equal(x.calls.length, 1, "async, " + name + ": one run");
    assert.equal(x.mem.owner(1), 7, "async, " + name + ": the slot is kept");
    x.mem.publish(2); x.mem.publish(3);
    assert.equal(x.end.drain(), 1, "async, " + name + ": the job keeps its place");
    x.end.done(1);
    assert.equal(x.mem.owner(1), -7, "async, " + name + ": done(ticket) ends it");
    x.end.dispose();
  }
  const x = setup(M, { onJob: () => Promise.resolve() });
  const c = catching();
  try {
    x.mem.publish(1);
    x.end.watch();
    await until(() => c.got.length === 1, "async in a pass: the error reaches the runtime");
    assert.ok(isAsync(c.got[0]), "async in a pass: the error names done(ticket)");
    assert.equal(x.end.watching, false);
    x.end.watch();
    await nap();
    assert.equal(x.calls.length, 1, "async in a pass: no redelivery");
    assert.equal(x.mem.owner(1), 7);
    x.end.dispose();
  } finally { c.off(); }
};

// --- 9 drain(max) -------------------------------------------------------------

C.drain = async (M) => {
  let next = 8, inside = null, again = false;
  const x = setup(M, {
    options: { inflight: 2 },            // a free place: only the re-entry rule gives the 0
    onJob: () => {
      if (inside === null) inside = x.end.drain();
      if (again) x.mem.publish(next++);
    },
  });
  for (const t of [0, 1, 2, 3]) x.mem.publish(t);
  for (const bad of [0, -1, 1.5, NaN, "1", null]) {
    assert.throws(() => x.end.drain(bad), MQ, "drain: max " + String(bad) + " throws");
  }
  assert.equal(x.mem.i32[DEQ], 0, "drain: a bad max claims nothing");
  assert.equal(x.end.drain(1), 1, "drain(1)");
  assert.equal(inside, 0, "drain: 0 when called from onJob");
  assert.equal(x.end.drain(2), 2, "drain(2)");
  assert.equal(x.end.drain(), 1, "drain: stops on an empty ring");
  assert.equal(x.end.drain(), 0);
  // The default is the capacity: with a handler that adds a job each time it stops at 4.
  again = true;
  x.mem.publish(next++);
  assert.equal(x.end.drain(), 4, "drain: max undefined = capacity");
  assert.equal(x.end.drain(6), 6, "drain: a max above the capacity");
  again = false;
  assert.equal(x.end.drain(), 1);
  x.end.watch();
  x.mem.publish(next++);
  assert.equal(x.end.drain(), 1, "drain: works while watching");
  assert.equal(x.end.watching, true);
  x.end.dispose();
  x.mem.publish(next++);
  assert.equal(x.end.drain(), 0, "drain: 0 when over");
  assert.throws(() => x.end.drain(0), MQ, "drain: a bad max throws when over too");
};

// --- 10 a push or a seal at every step of arm() ----------------------------------

// From the contract: the look before the arm (DEQ, seq) 2 steps; WAITERS + 1, EPOCH, the second look (2),
// STATE, waitAsync: 6. At least 8 Atomics operations.
const ARM_MIN = 8;

C.armOrder = async (M) => {
  const x = setup(M);
  await nap(3);
  const spy = spyAtomics();
  try { x.end.watch(); await tick(); } finally { spy.restore(); }
  const ops = spy.ops;
  const find = (from, pred) => ops.findIndex((o, i) => i > from && pred(o));
  const a = find(-1, (o) => o.kind === "add" && o.index === WAITERS);
  const e = find(a, (o) => o.kind === "load" && o.index === EPOCH);
  const l = find(e, (o) => o.kind === "load" && o.index === CELLS);
  const s = find(l, (o) => o.kind === "load" && o.index === STATE);
  const w = find(s, (o) => o.kind === "waitAsync" && o.index === EPOCH);
  assert.ok(a >= 0 && e > a && l > e && s > l && w > s,
    "arm: WAITERS + 1, EPOCH, the ring again, STATE, waitAsync in this order: " + ops.map((o) => o.kind + o.index).join(" "));
  x.end.dispose();
};

C.pushAtEveryStep = async (M) => {
  let n = 1;
  for (; n < 100; n++) {
    const [a, b] = syncPair(true);
    const q = M.mpmc(L4);
    q.join(a);
    const got = [];
    const end = M.end(b, L4, { onJob: (v, o) => { got.push(v[o]); } });
    let code = -1;
    await nap(3);                       // the wakes of the queues disposed before are not steps of this arm
    const spy = spyAtomics({ n, kind: ["load", "store", "add", "compareExchange", "exchange", "waitAsync", "notify"], run: () => { code = q.push([n], 0); } });
    try { end.watch(); await tick(); } finally { spy.restore(); }
    if (spy.fired === 0) { end.dispose(); q.dispose(); break; }
    assert.equal(code, 0, "push at step " + n + ": accepted");
    await until(() => got.length === 1, "push at step " + n + ": the job runs, nobody sleeps beside it");
    assert.deepEqual(got, [n]);
    end.dispose(); q.dispose();
  }
  assert.ok(n - 1 >= ARM_MIN, "push at every step: saw " + (n - 1) + " steps, at least " + ARM_MIN);
};

C.sealAtEveryStep = async (M) => {
  let n = 1;
  for (; n < 100; n++) {
    const x = setup(M);
    const spy = spyAtomics({ n, kind: ["load", "store", "add", "compareExchange", "exchange", "waitAsync", "notify"], run: () => x.mem.seal() });
    try { x.end.watch(); await tick(); } finally { spy.restore(); }
    if (spy.fired === 0) { x.end.dispose(); break; }
    await nap(5);
    assert.equal(x.mem.waiters(), 0, "seal at step " + n + ": nobody sleeps on a sealed memory");
    x.end.dispose();
  }
  assert.ok(n - 1 >= ARM_MIN, "seal at every step: saw " + (n - 1) + " steps");
};

// --- 11 baton ----------------------------------------------------------------

// Holds the delivery of every waitAsync made before stop(): the real waiter is in the futex queue, the
// end hears of the wake when fire() is called.
function gateWaits() {
  const real = Atomics.waitAsync, held = [];
  let on = true;
  Atomics.waitAsync = function (...a) {
    const r = real.apply(Atomics, a);
    if (!on || !r.async) return r;
    let fire;
    const value = new Promise((res) => { fire = res; });
    held.push(() => fire("ok"));
    return { async: true, value };
  };
  return { held, stop() { on = false; }, restore() { Atomics.waitAsync = real; } };
}

// Two ends asleep on one ring, A first: a notify of one wakes A (first in, first out).
async function two(M, onA, inflight = 1) {   // inflight: end A's
  const mem = forge(L4);
  const callsA = [], callsB = [];
  const make = (calls, on, w, n) => {
    const [a, b] = syncPair(true);
    mem.w = w;
    const main = scriptMain(a, mem);
    const end = M.end(b, L4, { inflight: n, onJob: (v, o, len, t) => { calls.push(t); return on ? on(calls.length) : undefined; } });
    return { main, end };
  };
  const A = make(callsA, onA, 1, inflight), B = make(callsB, null, 2, 1);
  const gate = gateWaits();
  try {
    A.end.watch();
    await until(() => mem.waiters() === 1, "baton: A asleep");
    gate.stop();
    B.end.watch();
    await until(() => mem.waiters() === 2, "baton: B asleep");
  } finally { gate.restore(); }
  assert.equal(gate.held.length, 1, "baton: A's wait is in hand");
  return { mem, A, B, callsA, callsB, fire: gate.held[0] };
}
const goesToB = async (x, ticket, what) => {
  await until(() => x.callsB.includes(ticket), "baton, " + what + ": the job runs on the other end");
  assert.ok(!x.callsA.includes(ticket), "baton, " + what + ": not on the first");
};

C.batonControl = async (M) => {
  const x = await two(M);
  x.mem.push(1); x.fire();
  await until(() => x.callsA.length === 1, "baton control: the end that slept first is woken");
  assert.deepEqual(x.callsB, []);
  x.A.end.dispose(); x.B.end.dispose();
};

C.batonFull = async (M) => {
  const x = await two(M, () => true);
  x.mem.publish(0);
  assert.equal(x.A.end.drain(), 1, "baton full: by hand while asleep");
  x.mem.push(1); x.fire();
  await goesToB(x, 1, "full");
  x.A.end.dispose(); x.B.end.dispose();
};

C.batonUnwatched = async (M) => {
  const x = await two(M);
  x.A.end.unwatch();
  x.mem.push(1); x.fire();
  await goesToB(x, 1, "unwatched");
  x.A.end.dispose(); x.B.end.dispose();
};

C.batonDisposed = async (M) => {
  const x = await two(M);
  x.A.end.dispose();
  x.mem.push(1); x.fire();
  await goesToB(x, 1, "disposed");
  x.B.end.dispose();
};

C.batonEnded = async (M) => {
  const x = await two(M);
  x.A.main.end();
  x.mem.push(1); x.fire();
  await goesToB(x, 1, "ended");
  x.A.end.dispose(); x.B.end.dispose();
};

C.batonThrownAgain = async (M) => {
  const x = await two(M, () => { throw new Error("job"); });
  const c = catching();
  try {
    x.mem.publish(0);
    assert.throws(() => x.A.end.drain(), /job/);
    x.mem.push(1);
    // fire() first: the wake is heard before the pass that watch() queues.
    x.fire(); x.A.end.watch();
    await goesToB(x, 1, "redelivery throws again");
    assert.deepEqual(x.callsA, [0, 0]);
    x.A.end.dispose(); x.B.end.dispose();
  } finally { c.off(); }
};

C.batonRedeliveryHeld = async (M) => {
  const x = await two(M, (n) => { if (n === 1) throw new Error("job"); return true; });
  x.mem.publish(0);
  assert.throws(() => x.A.end.drain(), /job/);
  x.mem.push(1);
  x.fire(); x.A.end.watch();
  await goesToB(x, 1, "redelivery returns true, inflight 1");
  assert.deepEqual(x.callsA, [0, 0]);
  x.A.end.dispose(); x.B.end.dispose();
};

// A wake lands on an end with a job to deliver again, and that handler keeps the thread: B is notified before it runs.
// The queue of real waiters is asked inside the handler: a notify there finds nobody, or it finds B still asleep.
C.batonBeforeRedelivery = async (M) => {
  for (const inflight of [1, 2]) {
    const what = "before a redelivery, inflight " + inflight;
    let left = -1;
    const x = await two(M, (n) => {
      if (n === 1) throw new Error("job");
      if (n === 2) left = Atomics.notify(x.mem.i32, EPOCH);
      return true;                                // the job's place stays taken
    }, inflight);
    x.mem.publish(0);
    assert.throws(() => x.A.end.drain(), /job/);
    x.mem.push(1);
    x.fire(); x.A.end.watch();
    await until(() => x.callsA.length >= 2, "baton, " + what + ": the job runs again");
    assert.equal(left, 0, "baton, " + what + ": nobody sleeps beside the job while the handler runs");
    if (inflight === 1) {                         // no place left on A: the next job is for B
      await goesToB(x, 1, what);
      assert.deepEqual([x.callsA, x.callsB], [[0, 0], [1]], "baton, " + what + ": each job on its end");
    } else {                                      // A has a place left: the next job is for either end
      const ran = () => x.callsA.concat(x.callsB).filter((t) => t === 1).length;
      await until(() => ran() > 0, "baton, " + what + ": the next job runs");
      await nap();
      assert.equal(ran(), 1, "baton, " + what + ": the next job ran once");
      assert.equal(x.mem.i32[DEQ], x.mem.i32[ENQ], "baton, " + what + ": no job is left in the ring");
    }
    x.A.end.dispose(); x.B.end.dispose();
  }
};

// The hand-over before a redelivery is cut short, at each of its calls: the job stays to be delivered again and has not
// run, and the wake is still handed on. once: the next hand-over succeeds, in the same pass. Else every one is cut, and
// the drain() by hand that comes then hands it on before the job runs.
C.cutBeforeRedelivery = async (M) => {
  for (const [name, index] of [["load", WAITERS], ["load", EPOCH], ["compareExchange", EPOCH], ["notify", EPOCH]]) {
    for (const once of [true, false]) {
      const what = "cut before a redelivery, " + name + " " + index + (once ? ", once: " : ", always: ");
      let left = -1;
      const x = await two(M, (n) => {
        if (n === 1) throw new Error("job");
        left = Atomics.notify(x.mem.i32, EPOCH);
        return undefined;
      });
      const c = catching(), real = Atomics[name];
      let cuts = 0;
      try {
        x.mem.publish(0);
        assert.throws(() => x.A.end.drain(), /job/);
        x.mem.push(1);
        Atomics[name] = function (a, i, ...rest) {
          if (a.buffer === x.mem.sab && i === index && !(once && cuts === 1)) { cuts++; throw new RangeError("cut"); }
          return real.call(Atomics, a, i, ...rest);
        };
        x.fire(); x.A.end.watch();
        await until(() => c.got.length > 0, what + "the cut comes out");
        await tick();
        Atomics[name] = real;
        assert.ok(once ? cuts === 1 : cuts > 1, what + "cuts: " + cuts);
        assert.deepEqual(x.callsA, [0], what + "the job has not run again");
        assert.equal(x.A.end.watching, false, what + "not watching");
        if (once) await goesToB(x, 1, "cut once");
        assert.equal(x.A.end.drain(1), 1, what + "the job is still there for a drain()");
        if (!once) assert.equal(left, 0, what + "nobody sleeps beside the job while the handler runs");
        await goesToB(x, 1, "cut");
        assert.deepEqual([x.callsA, x.callsB], [[0, 0], [1]], what + "nothing is lost or run twice");
        assert.equal(x.mem.owner(0), -1, what + "the job is marked");
      } finally { Atomics[name] = real; c.off(); }
      x.A.end.dispose(); x.B.end.dispose();
    }
  }
};

// The claim of a job was cut short, then a wake for the next job lands: the wake goes on, the claim is completed
// once (its cell is given back by one store), and both jobs run once. cut: the store on the cell, or the one on OWNER.
C.batonBeforeCutClaim = async (M) => {
  for (const cut of ["cell", "OWNER"]) {
    const what = "baton, a claim cut at its " + cut + ": ";
    let left = -1, cells = 0;
    const x = await two(M, () => { left = Atomics.notify(x.mem.i32, EPOCH); return true; });
    const real = Atomics.store, at = cut === "cell" ? CELLS : x.mem.ownerAt(0);
    let fired = false;
    x.mem.publish(0);
    try {
      Atomics.store = function (a, i, v) {
        if (!fired && a.buffer === x.mem.sab && i === at) { fired = true; throw new RangeError("cut"); }
        const r = real.call(Atomics, a, i, v);
        if (a.buffer === x.mem.sab && i === CELLS) cells++;
        return r;
      };
      assert.throws(() => x.A.end.drain(), /cut/, what + "it fired");
      assert.deepEqual(x.callsA, [], what + "the job has not run");
      x.mem.push(1);
      x.fire(); x.A.end.watch();
      await until(() => x.callsA.length === 1, what + "the job runs");
    } finally { Atomics.store = real; }
    assert.equal(left, 0, what + "nobody sleeps beside the next job while the handler runs");
    await goesToB(x, 1, "a claim cut at its " + cut);
    assert.deepEqual([x.callsA, x.callsB], [[0], [1]], what + "each job runs once");
    assert.equal(cells, 1, what + "the cell is given back once");
    assert.equal(x.mem.i32[CELLS], 4, what + "the cell is free for position 4");
    x.A.end.done(0);
    assert.deepEqual([x.mem.owner(0), x.mem.owner(1)], [-1, -2], what + "both are marked");
    x.A.end.dispose(); x.B.end.dispose();
  }
};

// --- 12 unwatch / watch while asleep -------------------------------------------

C.rewatch = async (M) => {
  const x = setup(M);
  const spy = spyAtomics();
  try {
    x.end.watch();
    await until(() => x.mem.waiters() === 1, "rewatch: asleep");
    x.end.unwatch();
    assert.equal(x.end.watching, false);
    x.end.watch();
    assert.equal(x.end.watching, true);
    await nap();
    assert.equal(spy.ops.filter((o) => o.kind === "waitAsync" && o.buffer === x.mem.sab).length, 1, "rewatch: still 1 outstanding wait");
    assert.equal(x.mem.waiters(), 1, "rewatch: WAITERS 1");
  } finally { spy.restore(); }
  x.mem.push(1);
  await until(() => x.calls.length === 1, "rewatch: the next push is taken");
  await until(() => x.mem.waiters() === 1, "rewatch: asleep again");
  x.end.unwatch();
  x.mem.push(2);
  await nap();
  assert.equal(x.mem.waiters(), 0, "rewatch: WAITERS back to 0 after everything woke, unwatched");
  assert.equal(x.calls.length, 1, "unwatch: no claim");
  x.end.dispose();
};

// --- 13 budget ----------------------------------------------------------------

C.budget = async (M) => {
  const layout = { capacity: 1024, words: 1 };
  const [a, b] = syncPair(true);
  const q = M.mpmc(layout);
  let sab = null;
  tap(a, (type, d) => { if (type === "lw:mq:gen") sab = d.sab; });
  q.join(a);
  let runs = 0;
  const end = M.end(b, layout, { onJob: () => { runs++; } });
  for (let i = 0; i < 1000; i++) assert.equal(q.push([i], 0), 0);
  // Two platform tasks can run between two setImmediate callbacks, so the task boundaries are made here: the
  // wake of a wait on anything but the queue (the self-notify on a private word) is delivered one per loop turn.
  const perTask = [], held = [];
  let turns = 0;
  const real = Atomics.waitAsync;
  Atomics.waitAsync = (...w) => {
    const r = real(...w);
    if (w[0].buffer === sab || !r.async) return r;
    let fire;
    const value = new Promise((res) => { fire = res; });
    held.push(() => fire("ok"));
    return { async: true, value };
  };
  const spy = spyAtomics();
  try {
    end.watch();
    let seen = 0;
    for (let i = 0; i < 100 && runs < 1000; i++) {
      await tick();
      perTask.push(runs - seen); seen = runs;
      if (held.length) { held.shift()(); turns++; }
    }
  } finally { spy.restore(); Atomics.waitAsync = real; }
  const mine = spy.ops.filter((o) => o.buffer === sab);
  assert.ok(mine.length > 0, "budget: the spy saw the run");
  assert.equal(mine.filter((o) => o.kind === "notify").length, 0, "budget: the turn notifies nothing on the queue");
  assert.equal(mine.filter((o) => o.index === EPOCH && o.kind !== "load" && o.kind !== "waitAsync").length, 0,
    "budget: the turn writes nothing on word 64");
  assert.ok(Math.max(...perTask) <= 128, "budget: at most 128 onJob calls in one task, saw " + Math.max(...perTask));
  assert.equal(runs, 1000, "budget: all run");
  assert.ok(turns >= 7, "budget: 1000 jobs take at least 7 turns, saw " + turns);   // ceil(1000 / 128) - 1
  end.dispose(); q.dispose();
  await nap(3);                         // the wake of this queue's seal is delivered here, not in a later check
};

// --- 14 dispose ----------------------------------------------------------------

// A thrown job is delivered again before any claim, so dispose() from a later job's handler and a thrown
// job cannot be held together: two cases.
C.dispose = (M) => {
  {
    let seen = null;
    const x = setup(M, {
      options: { inflight: 3 },
      onJob: (v, o, len, t, n) => {
        if (n === 1) return true;
        x.end.dispose();
        seen = { attached: x.end.attached, watching: x.end.watching, read: v[o] };
        return undefined;
      },
    });
    const posts = tap(x.b, (type) => { if (type === "lw:mq:left") assert.equal(listeners(x.b), 0, "dispose: left after the listeners are gone"); });
    x.mem.publish(0); x.mem.publish(1); x.mem.publish(2);
    x.end.watch();
    assert.equal(x.end.drain(), 2, "dispose inside onJob: no claim after it");
    assert.deepEqual(seen, { attached: false, watching: false, read: 101 });
    assert.equal(x.mem.owner(0), 7, "dispose: no mark for the running job");
    assert.equal(x.mem.owner(1), 7, "dispose: no mark for the job that disposed");
    assert.deepEqual(posts.map((p) => [p.type, p.data]), [["lw:mq:left", { id: 0, k: 1 }]]);
    const before = bytesOf(x.mem);
    x.end.done(0); x.end.done(1);
    assert.deepEqual(bytesOf(x.mem), before, "dispose: done() afterwards writes nothing");
    assert.equal(x.calls[0].view[x.calls[0].offset], 100, "dispose: a running job keeps reading its view");
    x.end.dispose();
    assert.equal(posts.length, 1, "dispose twice: nothing more posted");
    assert.equal(x.end.watch(), false);
  }
  {
    const x = setup(M, { options: { inflight: 2 }, onJob: (v, o, len, t, n) => { if (n === 1) return true; throw new Error("t"); } });
    x.mem.publish(0); x.mem.publish(1);
    assert.throws(() => x.end.drain(), /t/);
    x.end.dispose();
    assert.equal(x.mem.owner(0), 7, "dispose: no mark for the running job");
    assert.equal(x.mem.owner(1), 7, "dispose: no mark for the thrown job");
    x.end.done(1);
    assert.equal(x.mem.owner(1), 7, "dispose: done() of a dropped thrown job writes nothing");
    assert.equal(x.end.drain(), 0, "dispose: the thrown job is dropped");
    assert.equal(x.calls.length, 2);
  }
  {
    // dispose() then a throw from the same handler: the throw goes on, no redelivery, no mark.
    const x = setup(M, { onJob: () => { x.end.dispose(); throw new Error("over"); } });
    x.mem.publish(1);
    assert.throws(() => x.end.drain(), /over/);
    assert.equal(x.mem.owner(1), 7);
    assert.equal(x.end.drain(), 0);
  }
};

// --- 15 manual and no waitAsync ------------------------------------------------

C.manual = async (M) => {
  for (const name of ["wake manual", "no waitAsync"]) {
    const x = setup(M, { options: name === "wake manual" ? { wake: "manual" } : {} });
    x.mem.publish(1);
    const real = Atomics.waitAsync;
    if (name === "no waitAsync") delete Atomics.waitAsync;
    try {
      const spy = spyAtomics();
      try {
        assert.equal(x.end.watch(), false, name + ": watch() false");
        assert.equal(x.end.watching, false, name + ": not watching");
        assert.equal(spy.ops.length, 0, name + ": no Atomics operation in watch()");
        await tick();
      } finally { spy.restore(); }
      assert.equal(spy.ops.filter((o) => o.buffer === x.mem.sab).length, 0, name + ": no pass was queued");
      assert.equal(x.end.drain(), 1, name + ": drain() works");
    } finally { if (name === "no waitAsync") Atomics.waitAsync = real; }
    x.end.dispose();
  }
  // Without SharedArrayBuffer and Atomics the end is built and never attached.
  const SAB = globalThis.SharedArrayBuffer, A = globalThis.Atomics;
  const [, b] = syncPair(true);
  try {
    globalThis.SharedArrayBuffer = undefined; globalThis.Atomics = undefined;
    const end = M.end(b, L4, { onJob() {} });
    assert.equal(end.attached, false, "no shared memory: built, not attached");
    assert.equal(end.watch(), false, "no shared memory: watch() false");
    assert.equal(end.drain(), 0);
    end.dispose();
  } finally { globalThis.SharedArrayBuffer = SAB; globalThis.Atomics = A; }
};

// --- 16 the wrap at 2^30 -------------------------------------------------------

C.epochWrap = async (M) => {
  const mem = forge(L4);
  Atomics.store(mem.i32, EPOCH, M30 - 1);
  const callsA = [], callsB = [];
  const make = (calls) => {
    const [a, b] = syncPair(true);
    scriptMain(a, mem);
    return M.end(b, L4, { onJob: (v, o, len, t) => { calls.push(t); } });
  };
  const A = make(callsA), B = make(callsB);
  A.watch(); await until(() => mem.waiters() === 1, "epoch wrap: A asleep");
  B.watch(); await until(() => mem.waiters() === 2, "epoch wrap: B asleep");
  A.unwatch();
  mem.publish(1);
  Atomics.notify(mem.i32, EPOCH, 1);           // no bump: the only one is the baton's
  await until(() => callsB.length === 1, "epoch wrap: the baton reaches B");
  assert.equal(mem.i32[EPOCH], 0, "epoch wrap: 2^30 - 1 + 1 = 0");
  A.dispose(); B.dispose();
};

C.positionWrap = (M) => {
  const x = setup(M);
  const start = M30 - 2;
  x.mem.seed(start);
  const inRange = (what) => {
    const words = [x.mem.i32[DEQ], x.mem.i32[ENQ], x.mem.i32[CELLS], x.mem.i32[CELLS + 2], x.mem.i32[CELLS + 4], x.mem.i32[CELLS + 6]];
    assert.ok(words.every((v) => v >= 0 && v < M30), "position wrap " + what + ": out of [0, 2^30): " + words.join(" "));
  };
  for (let t = 0; t < 6; t++) {
    x.mem.publish(t);
    assert.equal(x.end.drain(), 1, "position wrap: job " + t);
    inRange("after job " + t);
    assert.equal(x.mem.i32[DEQ], (start + t + 1) % M30, "position wrap: DEQ");
  }
  for (let t = 6; t < 10; t++) x.mem.publish(t);
  assert.equal(x.end.drain(), 4, "position wrap: a full ring");
  inRange("after the full ring");
  assert.equal(x.mem.i32[DEQ], 8, "position wrap: DEQ = (2^30 - 2 + 10) mod 2^30");
  assert.deepEqual(tickets(x.calls), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  x.end.dispose();
};

// --- 17 retention --------------------------------------------------------------

const CHILD = `
import { createLeakTracker, createOwnerCascadeOrphanKernel, createAsyncRetentionKernel } from "@zakkster/lite-leak";
import { readFileSync } from "node:fs";
ENDOF
const text = readFileSync(0, "utf8");
const lib = await import("data:text/javascript;base64," + Buffer.from(text, "utf8").toString("base64"));
const end = endOf(text);
const pair = () => {
  const mk = () => ({ _t: new Map(), other: null,
    on(type, fn) { let s = this._t.get(type); if (!s) this._t.set(type, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(type, data) { const s = this.other._t.get(type); if (s) s.forEach((f) => f(data)); } });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
};
const tracker = createLeakTracker({ name: "mq", onLeak() {}, onWarning() {} });
tracker.registerKernel(createOwnerCascadeOrphanKernel());
tracker.registerKernel(createAsyncRetentionKernel());
const NOOP = function () {};
const nap = (ms) => new Promise((r) => setTimeout(r, ms));
const settle = async () => { for (let i = 0; i < 5; i++) { gc(); await nap(20); } };
const kept = [];
let asleep = 0;
async function cycle(keep) {
  const layout = { capacity: 4, words: 1 };
  const [a, b] = pair();
  let sab = null;
  const post = a.post.bind(a);
  a.post = (type, d) => { if (type === "lw:mq:gen") sab = d.sab; post(type, d); };
  const q = lib.mpmc(layout);
  q.join(a);
  const onJob = () => {};
  const e = end(b, layout, { onJob });
  e.watch();
  await nap(1);
  if (Atomics.load(new Int32Array(sab), 96) === 1) asleep++;
  q.dispose();
  tracker.track(e, NOOP, "end"); tracker.track(onJob, NOOP, "onJob"); tracker.track(b, NOOP, "ctx");
  if (keep) kept.push(e, onJob, b);
}
for (let i = 0; i < 50; i++) await cycle(false);
await settle();
const left = tracker.size();
await cycle(true);
await settle();
const control = tracker.size() - left;
console.log(JSON.stringify({ asleep, left, control, kept: kept.length }));
process.exit(0);
`;

let spawnSeq = 0;
C.retention = (M) => {
  const script = CHILD.replace("ENDOF", () => endOf.toString());
  // A file, not a pipe: a piped input over 64 KiB hangs now and then.
  const f = join(tmpdir(), "lw-mqw-" + process.pid + "-" + (spawnSeq++) + ".txt");
  writeFileSync(f, M.text);
  const fd = openSync(f, "r");
  let r;
  try { r = spawnSync(process.execPath, ["--expose-gc", "--input-type=module", "-e", script],
    { cwd: ROOT, encoding: "utf8", stdio: [fd, "pipe", "pipe"], timeout: 25000 });
  } finally { closeSync(fd); unlinkSync(f); }
  assert.equal(r.status, 0, "retention: the child failed (" + (r.error ? r.error.code : r.signal || r.status) + "): " + String(r.stderr || ""));
  const out = JSON.parse(r.stdout.trim().split("\n").pop());
  assert.equal(out.asleep, 51, "retention: every end was asleep");
  assert.equal(out.control, 3, "retention: control, three held objects stay tracked");
  assert.equal(out.left, 0, "retention: tracker.size() after 50 cycles");
};

// --- 18 injection --------------------------------------------------------------

const SHIM = `
const { parentPort, workerData } = require("node:worker_threads");
const self = { onmessage: null, close: () => parentPort.close(), postMessage: (d, t) => parentPort.postMessage(d, t || []) };
parentPort.on("message", (data) => { if (self.onmessage) self.onmessage({ data }); });
new Function("self", workerData)(self);
`;

C.injection = async (M) => {
  for (const name of ["mpmcShape", "makeMpmcWorker"]) {
    const a = M.text.indexOf("\nfunction " + name + "("), b = M.text.indexOf("\n}\n", a);
    assert.ok(a >= 0, "injection: function " + name);
    new Function("\"use strict\";" + M.text.slice(a, b + 3));
  }
  const keep = [globalThis.Blob, globalThis.URL, globalThis.Worker];
  const nodes = [], handles = [], errors = [];
  const q = M.lib.mpmc({ capacity: 16, words: 2 });
  try {
    for (let n = 0; n < 2; n++) {
      let src = "";
      globalThis.Blob = class { constructor(parts) { this.s = parts.join(""); } };
      globalThis.URL = { createObjectURL: (b) => { src = b.s; return "blob:mq"; }, revokeObjectURL() {} };
      globalThis.Worker = class {
        constructor() {
          const node = new NodeWorker(SHIM, { eval: true, workerData: src });
          node.on("message", (data) => { if (this.onmessage) this.onmessage({ data }); });
          node.on("error", (e) => errors.push(e));
          this.postMessage = (m, t) => node.postMessage(m, t);
          this.terminate = () => node.terminate();
          nodes.push(node);
        }
      };
      const h = M.lib.defineWorker((ctx) => {
        const end = ctx.mpmc({ capacity: 16, words: 2 }, {
          inflight: 2,
          onJob: (v, o, length, ticket) => { ctx.post("res", { ticket, a: v[o], b: v[o + 1], length }); },
        });
        end.watch();
      });
      h.spawn();
      handles.push(h);
    }
    [globalThis.Blob, globalThis.URL, globalThis.Worker] = keep;
    const results = [], refused = [];
    handles.forEach((h, n) => {
      h.on("res", (d) => { results.push({ ...d, n }); if (!q.settle(d.ticket)) refused.push(d); });
      q.join(h);
    });
    await until(() => q.workers === 2 || errors.length > 0, "injection: two workers attach", 8000);
    assert.deepEqual(errors, [], "injection: no worker error");
    let sent = 0;
    await until(() => {
      while (sent < 200 && q.push([sent, -sent], 0) === 0) sent++;
      return results.length >= 200 || errors.length > 0;
    }, "injection: 200 results", 10000);
    await until(() => q.held === 0, "injection: every slot marked");
    assert.deepEqual(errors, [], "injection: no worker error");
    assert.equal(results.length, 200);
    assert.deepEqual(results.map((r) => r.a).sort((x, y) => x - y), Array.from({ length: 200 }, (_, i) => i), "injection: every job once");
    assert.ok(results.every((r) => r.b === -r.a && r.length === 2), "injection: payload");
    assert.deepEqual(refused, [], "injection: every job settled once");
    assert.equal(q.pending, 0);
    assert.equal(q.held, 0, "injection: held 0 at the end");
  } finally {
    [globalThis.Blob, globalThis.URL, globalThis.Worker] = keep;
    q.dispose();
    for (const n of nodes) await n.terminate();
  }
};

// --- 19 a seeded random run ------------------------------------------------------

C.random = async (M) => {
  const total = { push: 0, done: 0, drain: 0, unwatch: 0, watch: 0, throw: 0, held: 0 };
  const c = catching();
  try {
    for (const seed of [0x9e3779b9, 0x1234567, 0x7f4a7c15, 0x2545f491]) {
      const ops = xorshift32(seed), jobs = xorshift32(seed ^ 0x5bd1e995);
      const layout = { capacity: 8, words: 1 };
      const q = M.mpmc(layout);
      const runs = new Map(), thrown = new Map(), refused = [];
      let calm = false, over = 0;
      const ends = [];
      const nEnds = 2 + (seed & 1);
      for (let i = 0; i < nEnds; i++) {
        const [a, b] = pairTyped();
        q.join(a);
        const me = { inflight: 1 + (i % 3), held: new Set(), end: null };
        const finish = (t) => { if (!q.settle(t)) refused.push(t); };
        me.finish = finish;
        me.end = M.end(b, layout, {
          inflight: me.inflight,
          onJob: (v, o, len, t) => {
            const id = v[o];
            runs.set(id, (runs.get(id) || 0) + 1);
            me.held.delete(t);
            if (me.held.size + 1 > me.inflight) over++;
            const r = calm ? 0.9 : jobs();
            if (r < 0.12) { thrown.set(id, (thrown.get(id) || 0) + 1); total.throw++; me.held.add(t); throw new Error("random throw"); }
            if (r < 0.5) { me.held.add(t); total.held++; return true; }
            finish(t);
            return undefined;
          },
        });
        ends.push(me);
      }
      await until(() => ends.every((e) => e.end.attached), "random: attached");
      let sent = 0;
      const step = (e, t) => { e.end.done(t); e.held.delete(t); e.finish(t); total.done++; };
      for (let i = 0; i < 600; i++) {
        const e = ends[(ops() * ends.length) | 0], r = ops();
        if (r < 0.4) { if (q.push([sent], 0) === 0) { sent++; total.push++; } }
        else if (r < 0.62) {
          // A held job (running or thrown): done() ends either.
          const list = [...e.held];
          if (list.length) step(e, list[(ops() * list.length) | 0]);
        } else if (r < 0.74) { try { e.end.drain(1 + ((ops() * 3) | 0)); } catch (x) { if (x.message !== "random throw") throw x; } total.drain++; }
        else if (r < 0.79) { e.end.unwatch(); total.unwatch++; }
        else if (r < 0.92) { e.end.watch(); total.watch++; }
        else await nap(1);
        if ((i & 15) === 15) await tick();
      }
      calm = true;
      await until(() => {
        for (const e of ends) { e.end.watch(); for (const t of [...e.held]) step(e, t); }
        return q.pending === 0 && q.held === 0;
      }, "random " + seed + ": every accepted job settles, held 0", 4000);
      assert.equal(over, 0, "random " + seed + ": no end holds more than inflight");
      assert.deepEqual(refused, [], "random " + seed + ": no job settled twice");
      for (let id = 0; id < sent; id++) {
        const n = runs.get(id) || 0, x = thrown.get(id) || 0;
        // One run, plus at most one more per throw (done() on a thrown job ends it without one).
        assert.ok(n >= 1 && n <= 1 + x, "random " + seed + ": job " + id + " ran " + n + " times after " + x + " throws");
      }
      for (const e of ends) e.end.dispose();
      q.dispose();
    }
    await nap();
    assert.deepEqual(c.got.filter((e) => e.message !== "random throw"), [], "random: no other error");
  } finally { c.off(); }
  const floor = { push: 300, done: 100, drain: 100, unwatch: 50, watch: 150, throw: 30, held: 100 };
  for (const k of Object.keys(floor)) assert.ok(total[k] >= floor[k], "random: coverage of " + k + " " + total[k] + " < " + floor[k]);
};

// --- 20 to 26: the rules of the contract that checks 1 to 19 do not reach --------

// Replace Atomics.waitAsync: waits on the queue memory go to queue(real, args), all others (the private word
// of a turn) to own(real, args).
function stubWaits(sab, { queue, own }) {
  const real = Atomics.waitAsync;
  Atomics.waitAsync = (...a) => {
    const to = a[0].buffer === sab ? queue : own;
    return to ? to(real, a) : real(...a);
  };
  return () => { Atomics.waitAsync = real; };
}

// The budget is spent on re-looks alone: every wait of the woken end is made to answer "not-equal" (EPOCH moves
// between the snapshot and waitAsync). Its turn is held back, and it leaves before the turn comes.
C.debtOverTurn = async (M) => {
  for (const how of ["unwatch", "dispose"]) {
    const x = await two(M);
    let forced = 0, forcing = true;
    const turns = [];
    const restore = stubWaits(x.mem.sab, {
      queue: (real, a) => {
        if (forcing) { forced++; Atomics.store(a[0], EPOCH, a[2] + 1); }
        return real(...a);
      },
      own: (real, a) => {
        const r = real(...a);
        if (!r.async) return r;
        let fire;
        const value = new Promise((res) => { fire = res; });
        turns.push(() => fire("ok"));
        return { async: true, value };
      },
    });
    try {
      Atomics.notify(x.mem.i32, EPOCH, 1);          // wakes A, the ring is empty
      x.fire();
      await until(() => turns.length === 1, "debt, " + how + ": the pass took a turn");
      forcing = false;
      assert.ok(forced >= 127 && forced <= 128, "debt, " + how + ": re-looks before the turn: " + forced);
      assert.equal(x.mem.waiters(), 1, "debt, " + how + ": only B sleeps");
      x.mem.publish(1);                             // no wake: only the baton can bring B
      if (how === "unwatch") x.A.end.unwatch(); else x.A.end.dispose();
      await goesToB(x, 1, "after the budget, " + how);
      turns[0]();
      await nap(3);
      assert.deepEqual(x.callsA, [], "debt, " + how + ": the turn that comes late does nothing");
    } finally { restore(); }
    x.A.end.dispose(); x.B.end.dispose();
  }
};

C.replacedMemory = async (M) => {
  const x = setup(M);
  x.end.watch();
  await until(() => x.mem.waiters() === 1, "replaced memory: asleep on the first");
  const next = forge(L4, { g: 2 });
  x.main.gen(next);
  await until(() => next.waiters() === 1, "replaced memory: asleep on the second");
  const spy = spyAtomics();
  try {
    Atomics.notify(x.mem.i32, EPOCH);               // the old wait wakes now
    await until(() => x.mem.waiters() === 0, "replaced memory: the old WAITERS falls to 0");
    await nap(3);
    const touched = spy.ops.filter((o) => o.buffer === next.sab).map((o) => o.kind + o.index);   // before our own reads
    assert.equal(next.waiters(), 1, "replaced memory: WAITERS of the new memory is untouched");
    assert.equal(x.end.watching, true, "replaced memory: still watching");
    assert.deepEqual(touched, [], "replaced memory: no pass and no baton on the new memory");
  } finally { spy.restore(); }
  next.push(1);
  await until(() => x.calls.length === 1, "replaced memory: the new one still wakes it");
  x.end.dispose();
};

C.genWhileWatching = async (M) => {
  const [a, b] = syncPair(true);
  const mem = forge(L4);
  const main = scriptMain(a, null);
  const calls = [];
  const end = M.end(b, L4, { onJob: (v, o, len, t) => { calls.push(t); } });
  assert.equal(end.watch(), true, "gen while watching: watch() before attached");
  await nap(3);                                     // the pass of watch() itself is over
  mem.publish(1);
  main.gen(mem);
  await until(() => calls.length === 1, "gen while watching: the first gen, the job runs without drain()");
  await until(() => mem.waiters() === 1, "gen while watching: asleep");
  const next = forge(L4, { g: 2 });
  next.publish(2);
  main.gen(next);
  await until(() => calls.length === 2, "gen while watching: a second gen, the job runs without drain()");
  assert.deepEqual(calls, [1, 2]);
  end.dispose();
};

C.disposeThrows = (M) => {
  for (let [name, badOffs, badPost, want] of [
    ["one off()", ["lw:mq:end"], false, /off lw:mq:end failed/],
    ["off() and left", ["lw:mq:end"], true, /off lw:mq:end failed/],
    ["two off()", ["lw:mq:end", "lw:mq:join"], false, /off lw:mq:end failed/],      // taken off last first
    ["left alone", [], true, /left failed/],
  ]) {
    const [a, b] = syncPair(true);
    const mem = forge(L4);
    scriptMain(a, mem);
    const posted = [];
    const ctx = {
      on: (type, fn) => {
        const off = b.on(type, fn);
        return () => { off(); if (badOffs.includes(type)) throw new Error("off " + type + " failed"); };
      },
      post: (type, d) => { posted.push(type); if (badPost && type === "lw:mq:left") throw new Error("left failed"); b.post(type, d); },
    };
    const end = M.end(ctx, L4, { onJob() {} });
    assert.throws(() => end.dispose(), want, "dispose throws, " + name + ": the first error comes out");
    assert.equal(listeners(b), 0, "dispose throws, " + name + ": the other listeners are off");
    assert.equal(posted.filter((t) => t === "lw:mq:left").length, 1, "dispose throws, " + name + ": left was tried once");
    assert.equal(end.attached, false, "dispose throws, " + name + ": over");
    assert.equal(end.watch(), false);
    assert.equal(end.drain(), 0);
    const n = posted.length;
    // X3: a left whose post() threw is posted again, until one post() came back.
    badPost = false;
    end.dispose();
    const again = want.source === "left failed" || name === "off() and left" ? ["lw:mq:left"] : [];
    assert.deepEqual(posted.slice(n), again, "dispose throws, " + name + ": the second dispose() posts what is missing");
    end.dispose();
    assert.equal(posted.length, n + again.length, "dispose throws, " + name + ": a third dispose() posts nothing");
  }
};

// body() with the next Atomics[name] on `sab` that matches `index` throwing before it does anything.
function cutOnce(name, sab, index, body) {
  const real = Atomics[name];
  let fired = false;
  const restore = () => { Atomics[name] = real; };
  Atomics[name] = function (a, i, ...rest) {
    if (!fired && a.buffer === sab && i === index) { fired = true; restore(); throw new RangeError("cut"); }
    return real.call(Atomics, a, i, ...rest);
  };
  return body(() => fired, restore);
}
// W2: a cut ends the watch, in a pass and in drain() (C-14).
C.cutEndsWatch = async (M) => {
  const x = setup(M);
  const c = catching();
  try {
    x.end.watch();
    await until(() => x.mem.waiters() === 1, "cut pass: asleep");
    await cutOnce("compareExchange", x.mem.sab, DEQ, async (fired, restore) => {
      try {
        x.mem.push(1);
        await until(() => c.got.length === 1, "cut pass: the cut comes out of the pass");
      } finally { restore(); }
      assert.ok(fired(), "cut pass: the cut fired");
    });
    assert.equal(x.end.watching, false, "cut pass: not watching");
  } finally { c.off(); x.end.dispose(); }
  const y = setup(M);
  y.end.watch();
  await until(() => y.mem.waiters() === 1, "cut drain: asleep");
  y.mem.publish(1);
  // The first store on the cell of position 0 is the release of the claim.
  cutOnce("store", y.mem.sab, CELLS, (fired, restore) => {
    try { assert.throws(() => y.end.drain(), /cut/); } finally { restore(); }
    assert.ok(fired(), "cut drain: the cut fired");
  });
  assert.equal(y.end.watching, false, "cut drain: not watching");
  y.end.dispose();
};
// A wake that ended in no claim is handed on; a hand-over that was cut short is made again by unwatch().
C.cutHandOver = async (M) => {
  const x = setup(M, { onJob: () => true });
  const c = catching(), real = Atomics.notify;
  let notified = 0, fail = 0;
  try {
    x.end.watch();
    await until(() => x.mem.waiters() === 1, "cut hand-over: asleep");
    x.mem.publish(0);
    assert.equal(x.end.drain(1), 1, "cut hand-over: the only place is taken");
    Atomics.add(x.mem.i32, WAITERS, 1);        // another end asleep
    Atomics.notify = function (a, i, n) {
      if (a.buffer !== x.mem.sab) return real.call(Atomics, a, i, n);
      // The first notify is the scripted main's, the next one is the hand-over.
      if (++fail === 2) throw new RangeError("cut");
      if (fail > 2) notified++;
      return real.call(Atomics, a, i, n);
    };
    x.mem.push(1);
    await until(() => c.got.length === 1, "cut hand-over: the cut comes out of the pass");
    x.end.unwatch();
    assert.equal(notified, 1, "cut hand-over: the wake is handed on by the next call");
  } finally { Atomics.notify = real; c.off(); x.end.dispose(); }
};

C.waitThrows = async (M) => {
  const x = setup(M);
  const c = catching();
  const restore = stubWaits(x.mem.sab, { queue: () => { throw new Error("no wait"); } });
  try {
    assert.equal(x.end.watch(), true);
    await until(() => c.got.length === 1, "waitAsync throws: the error comes out");
    assert.equal(c.got[0].message, "no wait");
    assert.equal(c.from[0], "unhandledRejection", "waitAsync throws: as a rejection");
    assert.equal(x.mem.waiters(), 0, "waitAsync throws: WAITERS is back");
    assert.equal(x.end.watching, false, "waitAsync throws: not watching");
  } finally { restore(); c.off(); }
  assert.equal(x.end.watch(), true);
  await until(() => x.mem.waiters() === 1, "waitAsync throws: watch() works again");
  x.mem.push(1);
  await until(() => x.calls.length === 1, "waitAsync throws: and takes a job");
  x.end.dispose();
};

// A is woken with nothing to claim, its pass comes to arm and waitAsync throws there: the wake ended in no claim and the end
// does not sleep again, so it is passed on: one notify on the queue's memory. Regression pin.
C.batonWaitThrows = async (M) => {
  const x = await two(M);
  const c = catching();
  let fail = true;
  const restore = stubWaits(x.mem.sab, { queue: (real, a) => {
    if (!fail) return real(...a);
    fail = false;
    throw new Error("no wait");
  } });
  try {
    const spy = spyAtomics();
    try {
      x.fire();
      await until(() => c.got.length === 1, "baton, wait throws: the error comes out");
    } finally { spy.restore(); }
    assert.equal(c.got[0].message, "no wait");
    assert.equal(spy.ops.filter((o) => o.kind === "notify" && o.buffer === x.mem.sab).length, 1, "baton, wait throws: the wake is passed on");
  } finally { restore(); c.off(); }
  x.A.end.dispose(); x.B.end.dispose();
};

C.noOff = (M) => {
  for (const at of [1, 2, 3]) {
    const [, b] = syncPair(true);
    const posts = tap(b);
    let n = 0;
    const ctx = { post: (t, d) => b.post(t, d), on: (type, fn) => (++n === at ? undefined : b.on(type, fn)) };
    assert.throws(() => M.end(ctx, L4, { onJob() {} }), (e) => MQ(e) && /off\(\)/.test(e.message), "no off() at call " + at + ": a clear error");
    assert.equal(listeners(b), 0, "no off() at call " + at + ": the earlier listeners are off");
    assert.equal(posts.length, 0, "no off() at call " + at + ": no hello");
  }
};

// An engine that wakes at once (Firefox): the private word's promise is resolved before the turn knows that
// it is its own notify. The next part of the pass must still come in a task: the MessageChannel, or without
// one the timer, is replaced by one that this check delivers by hand.
C.atOnceWake = async (M) => {
  const layout = { capacity: 512, words: 1 };
  for (const way of ["MessageChannel", "setTimeout"]) {
    const x = setup(M, { layout });
    for (let t = 0; t < 300; t++) x.mem.publish(t);
    const tasks = [];
    const realChannel = globalThis.MessageChannel, realTimeout = globalThis.setTimeout;
    const restore = stubWaits(x.mem.sab, { own: () => ({ async: true, value: Promise.resolve("ok") }) });
    try {
      if (way === "MessageChannel") {
        globalThis.MessageChannel = class {
          constructor() {
            const port1 = { onmessage: null, close() {} };
            this.port1 = port1;
            this.port2 = { postMessage: () => { tasks.push(() => port1.onmessage({ data: 0 })); } };
          }
        };
      } else {
        globalThis.MessageChannel = undefined;
        globalThis.setTimeout = (fn, ms, ...rest) => (ms === 0 ? tasks.push(fn) : realTimeout(fn, ms, ...rest));
      }
      x.end.watch();
      for (const want of [128, 256, 300]) {
        await nap(3);
        assert.equal(x.calls.length, want, "at-once wake, " + way + ": at most 128 jobs in one task");
        if (want < 300) {
          assert.equal(tasks.length, 1, "at-once wake, " + way + ": one task is on its way");
          tasks.shift()();
        }
      }
    } finally { globalThis.MessageChannel = realChannel; globalThis.setTimeout = realTimeout; restore(); }
    x.end.dispose();
  }
};

// ===========================================================================
const TESTS = {
  layout: "1 layout: an attached end reads the job where the memory section puts it",
  wrongGen: "1 layout: each wrong gen alone is refused with its why",
  handshake: "2 handshake: either side first, sync and typed; one gen per k; two ends on one ctx",
  messages: "2 handshake: repeated, sealed, ended, disposed, foreign data, a throwing on() / post()",
  options: "3 options: refused before anything is posted or listened to",
  order: "4 order in the shared words; done() inside onJob",
  inflight: "5 inflight: places, done() in any order, unknown tickets",
  slotKept: "5 inflight: main does not reuse a slot before done()",
  doneResumes: "5 inflight: done() starts a watch that stopped for places",
  secondGen: "6 a second generation: the same ticket while held",
  thrown: "7 throw: kept, redelivered first, done() ends it",
  asyncJob: "8 a return value other than undefined / true",
  drain: "9 drain(max)",
  armOrder: "10 the order of the steps of arm()",
  pushAtEveryStep: "10 a push at every step of arm()",
  sealAtEveryStep: "10 a seal at every step of arm()",
  batonControl: "11 baton control: the end that slept first is woken",
  batonFull: "11 baton: full by a drain() by hand",
  batonUnwatched: "11 baton: unwatched",
  batonDisposed: "11 baton: disposed",
  batonEnded: "11 baton: ended by main",
  batonThrownAgain: "11 baton: the redelivery throws again",
  batonRedeliveryHeld: "11 baton: the redelivery returns true with inflight 1",
  batonBeforeRedelivery: "11 baton: handed on before a job is delivered again",
  cutBeforeRedelivery: "11 baton: the hand-over before a redelivery is cut short",
  batonBeforeCutClaim: "11 baton: handed on before a claim that was cut short is completed",
  rewatch: "12 unwatch() then watch() while asleep reuses the wait",
  budget: "13 budget: at most 128 jobs in one task",
  dispose: "14 dispose(): no mark, left after the listeners",
  manual: "15 wake manual, no waitAsync, no shared memory",
  epochWrap: "16 EPOCH wraps at 2^30",
  positionWrap: "16 positions wrap at 2^30",
  retention: "17 retention: ends disposed while asleep are collected",
  injection: "18 injection: a built worker runs ctx.mpmc on a thread",
  random: "19 a seeded random run",
  debtOverTurn: "20 a budget spent on re-looks: unwatch() / dispose() before the turn still passes the baton",
  replacedMemory: "21 the wake of a replaced memory only leaves its WAITERS",
  genWhileWatching: "22 a gen while watching queues a pass",
  disposeThrows: "23 dispose() with an off() or a left post that throws",
  cutEndsWatch: "U4c W2 a cut ends the watch in a pass and in drain()",
  cutHandOver: "U4c W4 a hand-over of a wake that was cut short is made again",
  waitThrows: "24 a waitAsync that throws",
  noOff: "25 an on() that returns no off()",
  atOnceWake: "26 a turn where the private wait wakes at once",
};

// --- 27 to 36: rules whose broken variant passed every check above ---------------

// The baton's bump of EPOCH is one atomic step and the notify does not depend on who won it: another bump (to 50)
// lands between the load and the CAS. A's wake is a notify without a bump, so the first load of EPOCH is the baton's.
C.batonAtomic = async (M) => {
  const x = await two(M);
  x.A.end.unwatch();
  x.mem.publish(1);
  Atomics.notify(x.mem.i32, EPOCH, 1);
  const spy = spyAtomics({ n: 1, kind: "load", word: EPOCH, buffer: x.mem.sab, after: true, run: () => Atomics.store(x.mem.i32, EPOCH, 50) });
  try { x.fire(); await until(() => spy.fired === 1, "baton atomic: the baton loads EPOCH"); await tick(); } finally { spy.restore(); }
  assert.equal(x.mem.i32[EPOCH], 50, "baton atomic: the other's bump is not overwritten");
  await goesToB(x, 1, "raced bump");
  x.A.end.dispose(); x.B.end.dispose();
};

// Another worker claims position 0 between this end's look at the cell and its CAS, or between its load of DEQ and
// its look at the cell: this end takes the job behind it, in the same drain().
C.claimRaced = (M) => {
  for (const [kind, word] of [["compareExchange", DEQ], ["load", CELLS]]) {
    const what = "claim raced before the " + kind + ": ";
    const x = setup(M);
    x.mem.publish(0); x.mem.publish(1);
    const spy = spyAtomics({ n: 1, kind, word, run: () => { Atomics.store(x.mem.i32, DEQ, 1); Atomics.store(x.mem.i32, CELLS, 4); } });
    let n = -1;
    try { n = x.end.drain(); } finally { spy.restore(); }
    assert.equal(spy.fired, 1, what + "the other claim happened");
    assert.deepEqual(tickets(x.calls), [1], what + "the other's job is not run, the next one is");
    assert.equal(n, 1, what + "one call");
    assert.equal(x.mem.i32[DEQ], 2, what + "DEQ");
    x.end.dispose();
  }
};

// Position 4 uses the cell of position 0 again as soon as it is released: ticket 5 is written there at that moment.
C.ticketBeforeRelease = (M) => {
  const x = setup(M);
  x.mem.publish(0);
  const spy = spyAtomics({ n: 1, kind: "store", word: CELLS, after: true, run: () => { x.mem.i32[CELLS + 1] = 5; } });
  try { x.end.drain(1); } finally { spy.restore(); }
  assert.equal(spy.fired, 1, "ticket before release: the cell was released");
  assert.deepEqual(tickets(x.calls), [0], "ticket before release: the ticket is read before the cell is given back");
  x.end.dispose();
};

C.shortJob = (M) => {
  const x = setup(M, { layout: { capacity: 4, words: 3 }, onJob: (v, o, len, t, n) => { if (n === 1) throw new Error("once"); } });
  x.mem.publish(1, [7, 8]); x.mem.publish(2, [], 0); x.mem.publish(3, [7, 8, 9]);
  assert.throws(() => x.end.drain(), /once/);
  assert.equal(x.end.drain(), 3);
  assert.deepEqual(x.calls.map((c) => c.length), [2, 2, 0, 3], "short job: onJob gets the LENGTH of its job, a redelivery too");
  x.end.dispose();
};

// A new w for the same k is made up: main keeps the id of an end over its generations. It is forged here so that
// the mark shows which claim's id it carries.
// U4d T3: an attached end hears its own w or a later one, nothing else; a w that is no integer >= 1 is nothing.
// An unattached end only remembers it, and the number it remembers never goes down. What this cannot see: how main
// numbers the joins.
C.endNamesJoin = (M) => {
  const x = setup(M);                                             // mem.w = 7
  for (const w of [undefined, null, 0, -8, 7.5, "7", 2 ** 31, 6]) x.a.post("lw:mq:end", { id: 0, k: 1, w });
  assert.equal(x.end.attached, true, "end: a missing, odd or older w is ignored");
  x.main.end(1, 7);
  assert.equal(x.end.attached, false, "end: its own w");
  const y = setup(M);
  y.main.end(1, 8);
  assert.equal(y.end.attached, false, "end: a later w");
  for (const [w, ok] of [[4, false], [5, false], [6, true]]) {
    const [a, b] = syncPair(true), main = scriptMain(a, null), end = M.end(b, L4, { onJob() {} });
    main.end(1, 5);
    main.end(1, 2);
    main.gen(forge(L4, { w, g: 1 }));
    assert.equal(end.attached, ok, "unattached end that heard w 5 then 2: a gen with w " + w);
    assert.deepEqual(main.nos.map((n) => n.why), ok ? [] : ["ended"], "w " + w + ": the word");
    end.dispose();
  }
};

// U4d: a gen with a lower w than the one the end has is of an earlier join and comes late: ignored, no `no`, and
// what is held stays held. Both modes. What this cannot see: a lower w at an end that has no memory (C.endNamesJoin).
C.olderGenOfAJoin = (M) => {
  for (const g of [1, 3]) {
    const x = setup(M, { onJob: () => true });                    // mem.w = 7, g = 1
    x.mem.publish(1);
    assert.equal(x.end.drain(), 1);
    x.main.gen(forge(L4, { w: 5, g }));
    assert.deepEqual([x.end.attached, x.main.nos], [true, []], "shared, older w, g " + g + ": ignored");
    x.end.done(1);
    assert.equal(x.mem.owner(1), -7, "shared, older w, g " + g + ": the held job is marked in its memory");
    x.end.dispose();
  }
  const [a, b] = syncPair(true), main = scriptMain(a, null), done = [];
  a.on("lw:mq:done", (d) => done.push([d.w, d.n]));
  const end = M.end(b, L4, { onJob: () => true });
  const gen = (w) => a.post("lw:mq:gen", { id: 0, k: 1, w, g: 0, mode: "transfer", cap: 4, words: 1, type: 0 });
  gen(7);
  assert.equal(end.drain(), 0, "transfer: setup: the end asks for jobs");   // one that comes unasked is sent back
  a.post("lw:mq:job", { id: 0, k: 1, w: 7, t: 1, n: 1, p: Int32Array.of(5) });
  assert.equal(end.drain(), 1, "transfer: setup: the job is held");
  gen(5);
  assert.deepEqual([end.attached, main.nos], [true, []], "transfer, older w: ignored");
  end.done(1);
  assert.deepEqual(done, [[7, 1]], "transfer, older w: the held job is done");
  end.dispose();
};

C.secondClaimGoesOn = async (M) => {
  for (const by of ["drain", "watch"]) {
    const x = setup(M, { options: { inflight: 3 }, onJob: () => true });
    x.mem.publish(1);
    assert.equal(x.end.drain(), 1);
    x.mem.seal();
    const next = forge(L4, { w: 7, g: 2 });
    x.main.gen(next);
    next.publish(1); next.publish(2);
    if (by === "drain") assert.equal(x.end.drain(), 1, "second claim, drain: it goes on to the next job");
    else { x.end.watch(); await until(() => x.calls.length === 2, "second claim, watch: it goes on to the next job"); }
    assert.deepEqual(tickets(x.calls), [1, 2]);
    x.end.done(1);
    assert.equal(next.owner(1), -7, "second claim, " + by + ": the mark is minus the id of the end");
    x.end.dispose();
  }
  const x = setup(M, { onJob: () => true });
  x.mem.publish(1);
  x.end.drain();
  x.mem.seal();
  x.main.gen(forge(L4, { w: 7, g: 2 }));
  x.end.done(1);
  assert.equal(x.mem.owner(1), -7, "not claimed again: the mark is minus the id of the first claim");
  x.end.dispose();
};

C.unwatchInOnJob = async (M) => {
  const x = setup(M, { onJob: () => { x.end.unwatch(); } });
  x.mem.publish(1); x.mem.publish(2);
  x.end.watch();
  await until(() => x.calls.length > 0, "unwatch inside onJob: the first job");
  await nap();
  assert.deepEqual(tickets(x.calls), [1], "unwatch inside onJob: the pass claims nothing more");
  assert.equal(x.mem.i32[DEQ], 1);
  x.end.dispose();
};

C.olderGen = (M) => {
  const x = setup(M);
  const posts = tap(x.b);
  x.main.gen(forge(L4, { g: 3 }));
  assert.equal(posts.length, 0, "older gen: 3 after 1 is taken");
  x.main.gen(forge(L4, { g: 2 }));
  assert.deepEqual(posts.map((p) => [p.type, p.data.why]), [["lw:mq:no", "gen"]], "older gen: 2 after 3 is refused");
  assert.equal(x.end.attached, false);
};

// done() from a microtask queues a pass of its own each time: the 128 count over all of them.
C.budgetOverPasses = async (M) => {
  const x = setup(M, { layout: { capacity: 512, words: 1 }, onJob: (v, o, len, t) => { Promise.resolve().then(() => x.end.done(t)); return true; } });
  for (let t = 0; t < 300; t++) x.mem.publish(t);
  const turns = [];
  const restore = stubWaits(x.mem.sab, { own: (real, a) => {
    let fire;
    const r = real(...a), value = new Promise((res) => { fire = res; });
    turns.push(() => fire("ok"));
    return { async: r.async, value };
  } });
  try {
    x.end.watch();
    for (const want of [128, 256, 300]) {
      await nap(3);
      assert.equal(x.calls.length, want, "budget over passes: exactly 128 jobs, then the rest, before the thread is given back");
      if (want < 300) turns.shift()();
    }
  } finally { restore(); }
  x.end.dispose();
};

C.drainInOnJob = (M) => {
  const inside = [];
  let depth = 0;
  const x = setup(M, { options: { inflight: 3 }, onJob: () => { if (depth++ === 0) inside.push(x.end.drain()); } });
  for (const t of [0, 1, 2]) x.mem.publish(t);
  assert.equal(x.end.drain(1), 1, "drain inside onJob: one job");
  assert.deepEqual(inside, [0], "drain inside onJob: 0 with places free and jobs in the ring");
  assert.equal(x.mem.i32[DEQ], 1, "drain inside onJob: claims nothing");
  x.end.dispose();
};

// Sealed and no next memory yet: one look at STATE, then nothing until a message comes.
C.sealedRests = async (M) => {
  const x = setup(M);
  await nap(3);
  x.mem.seal();
  const spy = spyAtomics();
  let watching = false;
  try { x.end.watch(); await nap(); watching = x.end.watching; } finally { spy.restore(); x.end.dispose(); }   // an end that spins must not outlive the check
  assert.equal(spy.ops.filter((o) => o.kind === "load" && o.index === STATE && o.buffer === x.mem.sab).length, 1, "sealed: STATE is looked at once, no spinning");
  assert.equal(watching, true, "sealed: still watching");
};

Object.assign(TESTS, {
  batonWaitThrows: "37 waitAsync throws in a woken pass: the baton is passed on",
  batonAtomic: "27 the baton's bump is one atomic step and always notifies",
  claimRaced: "28 a claim that another worker wins",
  ticketBeforeRelease: "29 the ticket is read before the cell is released",
  shortJob: "30 LENGTH below words",
  endNamesJoin: "U4d T3/T4 lw:mq:end names the join: own or later w only, and never down",
  olderGenOfAJoin: "U4d a gen with a lower w than the end has is ignored, both modes",
  secondClaimGoesOn: "31 a second claim of a held ticket: the pull goes on, the mark's id",
  unwatchInOnJob: "32 unwatch() inside onJob",
  olderGen: "33 an older generation is refused",
  budgetOverPasses: "34 the budget counts over the passes of one task",
  drainInOnJob: "35 drain() inside onJob with a place free",
  sealedRests: "36 a sealed memory is not polled",
});

// Regression pins: they pass without the engine.
test("every check has a test name", T, () => {
  assert.deepEqual(Object.keys(TESTS).sort(), Object.keys(C).sort());
});

test("rig: the scripted main and the rig's scripted worker agree on the memory", T, () => {
  const layout = { capacity: 4, words: 2, type: "f64" };
  const [a, b] = syncPair(true);
  const mem = forge(layout);
  const main = scriptMain(a, mem);
  const w = scriptWorker(b, layout);
  w.hello();
  assert.deepEqual(main.hellos, [{ id: 0, k: 1 }]);
  assert.equal(w.sab, mem.sab);
  assert.equal(w.wid, 7);
  mem.publish(5, [1.5, -2]);
  assert.equal(w.claim(), 5);
  assert.deepEqual(w.payload(5), [1.5, -2]);
  assert.equal(w.lengthOf(5), 2);
  w.own(5);
  assert.equal(mem.owner(5), 7);
  w.mark(5);
  assert.equal(mem.owner(5), -7);
  assert.equal(w.claim(), -1);
  main.end();
  assert.equal(w.ends.length, 1);
  mem.seed(M30 - 1);
  assert.deepEqual([0, 1, 2, 3].map((i) => mem.i32[CELLS + 2 * i]), [0, 1, 2, M30 - 1]);
});

const LIVE = loaded(SRC, NS);
for (const key of Object.keys(TESTS)) test(TESTS[key], T, () => C[key](LIVE));

// ===========================================================================
// MUTANTS. `edits` is a list of [anchor, replacement] pairs spliced into Worker.js (each anchor occurs once
// or splice() throws). The mutant must turn `check` red with a message that matches `reason`; the checks in
// `green` stay green on it. Not here: a second claim that also replaces the entry's payload view, which no
// check can see (C.secondGen).
// ===========================================================================
const LOOK = "if (((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) << 2) >> 2 < 0) {";
const HELD = "if (tix[j] === t) { marks[j] = h; who[j] = who[i]; drop(i); return true; }";
const WOKE = "wv = null; owed = h; used = 0;";
const MARK = "Atomics.store(marks[i], TW + (tix[i] & mask) * SW, -who[i]);";
const BEFORE = "} else pay();";
const RESUME = "if (full && watching && nheld < inflight) { queue(); full = false; }";
const PAY = "var e = Atomics.load(h, 64);\n    Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n    Atomics.notify(h, 64, 1);";

const MUTANTS = [
  // 1 layout
  { id: "rethrowAll", check: "wrongGen", reason: /plain ArrayBuffer|TypeError|incompatible receiver/, edits: [["if (typeof SharedArrayBuffer !== \"undefined\" && !(x instanceof TypeError)) throw x;", "throw x;"]] },
  { id: "lowerEndW", check: "endNamesJoin", reason: /older w is ignored|heard w 5 then 2/, edits: [["w < 1 || w < wid) return;", "w < 1) return;"]] },
  { id: "lowerWRefused", check: "olderGenOfAJoin", reason: /older w, g 1: ignored/, edits: [["if (!over && i32 !== null && int1(w) && w < wid) return;", ""]] },
  { id: "noBrandCheck", check: "wrongGen", reason: /a plain ArrayBuffer/, edits: [["len = Object.getOwnPropertyDescriptor(SharedArrayBuffer.prototype, \"byteLength\").get.call(b);", "len = b.byteLength;"]] },
  { id: "noSizeCheck", check: "wrongGen", reason: /a wrong size/, edits: [["else if (len !== G.bytes) why = \"size\";", ""]] },
  { id: "noCapCheck", check: "wrongGen", reason: /wrong gen, CAP:/, edits: [["Atomics.load(h, 129) !== cap", "false"]] },
  { id: "noWordsCheck", check: "wrongGen", reason: /wrong gen, WORDS:/, edits: [["Atomics.load(h, 130) !== G.words", "false"]] },
  { id: "noTypeCheck", check: "wrongGen", reason: /wrong gen, TYPE:/, edits: [["Atomics.load(h, 131) !== G.tcode", "false"]] },
  { id: "noGenWordCheck", check: "wrongGen", reason: /the GEN word/, edits: [[" || Atomics.load(h, 132) !== g) why = \"gen\";", ") why = \"gen\";"]] },
  { id: "noGCheck", check: "wrongGen", reason: /wrong gen, g 0/, edits: [["!int1(g) || ", ""]] },
  { id: "noWCheck", check: "wrongGen", reason: /wrong gen, w 0/, edits: [["!int1(w) || ", ""]] },
  // 2 handshake
  { id: "joinIgnored", check: "messages", reason: /join: hello again/, edits: [["function onJoin(d) { if (d && d.id === id && !over)", "function onJoin(d) { if (false)"]] },
  { id: "helloAfterEnd", check: "messages", reason: /a join gets no hello/, edits: [["function onJoin(d) { if (d && d.id === id && !over)", "function onJoin(d) { if (d && d.id === id)"]] },
  { id: "genAfterEndUnanswered", check: "messages", reason: /a later gen gets no ended/, edits: [["if (over || (i32 === null && int1(w) && w <= wid)) why = unsaid || \"ended\";", "if (over) return;\n    if (i32 === null && int1(w) && w <= wid) why = \"ended\";"]] },
  { id: "leftNotSent", check: "messages", reason: /posts left once/, edits: [["try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }", "try { }"]] },
  // 4 order
  { id: "ownerAfterJob", check: "order", reason: /owned before onJob/, edits: [["    Atomics.store(h, o, who[i]);\n", ""], ["run(i); thrown = -1;                  // last", "var u = tix[i];\n    run(i); thrown = -1; Atomics.store(i32, TW + (u & mask) * SW, wid); // last"]] },
  { id: "noMark", check: "order", reason: /finished mark after onJob/, edits: [[MARK, ""]] },
  { id: "markBeforeJob", check: "order", reason: /owned before onJob/, edits: [["running = true;\n    try {", "running = true;\n    Atomics.store(marks[i], TW + (t & mask) * SW, -who[i]);\n    try {"]] },
  // 5 inflight
  { id: "doneNoPull", check: "doneResumes", reason: /done\(\) starts the watch again/, edits: [[RESUME, ""]] },
  { id: "doneRunsInline", check: "doneResumes", reason: /on its own stack/, edits: [[RESUME, "if (full && watching && nheld < inflight) { full = false; pass(); }"]] },
  // 6 a second generation
  { id: "markFirst", check: "secondGen", reason: /memory of the latest claim/, edits: [[HELD, "if (tix[j] === t) { drop(i); return true; }"]] },
  { id: "markNewest", check: "secondGen", reason: /marked in its own memory/, edits: [[MARK, "Atomics.store(i32, TW + (tix[i] & mask) * SW, -who[i]);"]] },
  { id: "keyBySlot", check: "secondGen", reason: /another ticket: it runs/, edits: [["if (tix[j] === t) { marks[j] = h;", "if ((tix[j] & mask) === (t & mask)) { marks[j] = h;"]] },
  { id: "twoPlaces", check: "secondGen", reason: /one place, not two/, edits: [["marks[j] = h; who[j] = who[i]; drop(i); return true; }", "marks[j] = h; who[j] = who[i]; thrown = -1; cellp = -1; return true; }"]] },
  { id: "claimBeforeRedelivery", check: "thrown", reason: /redelivered before any claim/, edits: [["if (i === -1) {\n      if (n === inflight) return 3;", "if (i === -1 || (n < inflight && Atomics.load(i32, 0) !== Atomics.load(i32, 32))) {\n      if (n === inflight) return 3;"]] },
  { id: "asyncTakenAsFinished", check: "asyncJob", reason: /error names done/, edits: [["if (r === undefined) { finish(i); return; }", "finish(i); return;"]] },
  { id: "asyncRedelivered", check: "asyncJob", reason: /no redelivery/, edits: [["watching = false;\n    throw new Error(P + \" onJob must return", "watching = false; thrown = i;\n    throw new Error(P + \" onJob must return"]] },
  // 10 arm()
  { id: "noSecondLook", check: "pushAtEveryStep", reason: /nobody sleeps beside it/, edits: [[LOOK, LOOK.replace("< 0) {", "< 0 || true) {")]] },
  { id: "waitersAfterLook", check: "pushAtEveryStep", reason: /nobody sleeps beside it/, edits: [["Atomics.add(h, 96, 1);\n    try {", "try {"], [LOOK, "var d0 = ((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) << 2) >> 2;\n      Atomics.add(h, 96, 1);\n      if (d0 < 0) {"]] },
  { id: "stateNotRead", check: "sealAtEveryStep", reason: /sleeps on a sealed memory/, edits: [["if (Atomics.load(h, 128) !== 0) stop = true;", "if (false) stop = true;"]] },
  // 11 baton, one case off each
  { id: "batonOffFull", check: "batonFull", reason: /baton, full/, edits: [["used--; full = true; break;", "used--; full = true; owed = null; break;"]] },
  { id: "batonOffUnwatched", check: "batonUnwatched", reason: /baton, unwatched/, green: ["batonThrownAgain"], edits: [[WOKE, "wv = null; owed = !watching && !over ? null : h; used = 0;"]] },
  { id: "batonOffDisposed", check: "batonDisposed", reason: /baton, disposed/, edits: [[WOKE, "wv = null; owed = gone ? null : h; used = 0;"]] },
  { id: "batonOffEnded", check: "batonEnded", reason: /baton, ended/, edits: [[WOKE, "wv = null; owed = over && !gone ? null : h; used = 0;"]] },
  { id: "batonOffThrownAgain", check: "batonThrownAgain", reason: /redelivery throws again/, green: ["batonUnwatched"], edits: [[BEFORE, "} else owed = null;"]] },
  { id: "batonOffRedeliveryHeld", check: "batonRedeliveryHeld", reason: /redelivery returns true/, edits: [[BEFORE, "} else owed = null;"]] },
  // before a redelivery: not at all, behind the handler, behind the rest of a claim that was cut short
  { id: "redeliveryKeepsDebt", check: "batonBeforeRedelivery", reason: /nobody sleeps beside the job/, green: ["batonThrownAgain", "batonRedeliveryHeld"], edits: [[BEFORE, "}"]] },
  { id: "payAfterRedelivery", check: "batonBeforeRedelivery", reason: /nobody sleeps beside the job/, green: ["batonThrownAgain", "batonRedeliveryHeld"], edits: [[BEFORE, "}"], ["run(i); thrown = -1;                  // last", "run(i); thrown = -1; pay(); // last"]] },
  // only when no place is left: beside a sleeper, at inflight 2, the job stays while the handler runs
  { id: "payIfFull", check: "batonBeforeRedelivery", reason: /inflight 2: nobody sleeps beside the job/, green: ["batonThrownAgain", "batonRedeliveryHeld"], edits: [[BEFORE, "} else if (nheld === inflight) pay();"]] },
  { id: "cutClaimKeepsDebt", check: "batonBeforeCutClaim", reason: /nobody sleeps beside the next job/, green: ["batonBeforeRedelivery"], edits: [[BEFORE, "} else if (cellp === -1) pay();"]] },
  { id: "payForgetsTheJob", check: "cutBeforeRedelivery", reason: /still there for a drain/, green: ["batonBeforeRedelivery"], edits: [[BEFORE, "} else { thrown = -1; pay(); }"]] },
  { id: "noRewatch", check: "rewatch", reason: /still 1 outstanding wait/, edits: [["(wv !== null || arm())", "arm()"]] },
  { id: "noBudget", check: "budget", reason: /at most 128/, edits: [["if (used === 128)", "if (used === -1)"]] },
  { id: "turnOnEpoch", check: "budget", reason: /notifies nothing on the queue/, edits: [["Atomics.waitAsync(cell, 0, 0).value.then(turned);\n      Atomics.notify(cell, 0, 1);", "Atomics.waitAsync(i32, 64, Atomics.load(i32, 64)).value.then(turned);\n      Atomics.notify(i32, 64, 1);"]] },
  { id: "leaveMarks", check: "dispose", reason: /no mark/, edits: [["if (tix[i] !== -1) drop(i);", "if (tix[i] !== -1) finish(i);"]] },
  // 16 the wrap
  { id: "epochNotWrapped", check: "epochWrap", reason: /epoch wrap/, edits: [["(e + 1) & 0x3FFFFFFF);\n    Atomics.notify(h, 64, 1);", "(e + 1) | 0);\n    Atomics.notify(h, 64, 1);"]] },
  { id: "claimNotWrapped", check: "positionWrap", reason: /position wrap/, edits: [["var q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);", "var q = Atomics.compareExchange(h, 0, p, (p + 1) | 0);"]] },
  { id: "releaseNotWrapped", check: "positionWrap", reason: /position wrap/, edits: [["(cellp + cap) & 0x3FFFFFFF)", "(cellp + cap) | 0)"]] },
  { id: "debtDroppedAtTurn", check: "debtOverTurn", reason: /after the budget/, edits: [["later = true; turn(); break;", "later = true; owed = null; turn(); break;"]] },
  { id: "oldWakeCountsAsNew", check: "replacedMemory", reason: /WAITERS of the new memory/, edits: [["var mine = wv === h;", "var mine = true, now2 = wv === h ? h : i32;"], ["if (mine) { wv = null; owed = h; used = 0; }", "if (mine) { wv = null; owed = now2; used = 0; }"]] },
  { id: "noQueueOnGen", check: "genWhileWatching", reason: /without drain/, edits: [["if (watching) queue();", ""]] },
  { id: "offThrowEscapes", check: "disposeThrows", reason: /the other listeners are off/, edits: [["try { f(); } catch (x) { if (err === null) err = { x: x }; }", "f();"]] },
  { id: "waitersKeptOnThrow", check: "waitThrows", reason: /WAITERS is back/, edits: [["} catch (x) { Atomics.sub(h, 96, 1); watching = false; throw x; }", "} catch (x) { watching = false; throw x; }"]] },
  { id: "batonOffWaitThrows", check: "batonWaitThrows", reason: /wake is passed on/, edits: [["} catch (x) { Atomics.sub(h, 96, 1); watching = false; throw x; }", "} catch (x) { Atomics.sub(h, 96, 1); watching = false; owed = null; throw x; }"]] },
  { id: "noOffAccepted", check: "noOff", reason: /a clear error/, edits: [["if (typeof off !== \"function\") throw new Error(P + \" needs a ctx whose on()", "if (false) throw new Error(P + \" needs a ctx whose on()"]] },
  { id: "noAtOnceDetection", check: "atOnceWake", reason: /at most 128 jobs in one task/, edits: [["if (own) defer(); else { turning = false; used = 0; pass(); }", "turning = false; used = 0; pass();"]] },
  // 17 retention
  { id: "sealWithoutNotify", check: "retention", reason: /tracker\.size\(\) after 50/, edits: [["(e + 1) & 0x3FFFFFFF);\n    Atomics.notify(h, 64);", "(e + 1) & 0x3FFFFFFF);"]] },
  // 27 to 36
  { id: "payOnlyIfCasWon", check: "batonAtomic", reason: /raced bump: the job runs on the other end/, edits: [[PAY, "var e = Atomics.load(h, 64);\n    if (Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF) === e) Atomics.notify(h, 64, 1);"]] },
  { id: "payLoadStore", check: "batonAtomic", reason: /bump is not overwritten/, edits: [[PAY, PAY.replace("compareExchange(h, 64, e,", "store(h, 64,")]] },
  { id: "claimStaleIsEmpty", check: "claimRaced", reason: /before the load: the other's job is not run/, edits: [["if (d > 0) { p = Atomics.load(h, 0); continue; }\n      var q = ", "if (d > 0) return -1;\n      var q = "]] },
  { id: "claimCasLostIsEmpty", check: "claimRaced", reason: /before the compareExchange: the other's job is not run/, edits: [["if (q !== p) { p = q; continue; }\n      var t = h[c + 1];", "if (q !== p) return -1;\n      var t = h[c + 1];"]] },
  { id: "claimCasIgnored", check: "claimRaced", reason: /before the compareExchange: the other's job is not run/, edits: [["if (q !== p) { p = q; continue; }\n      var t = h[c + 1];", "var t = h[c + 1];"]] },
  { id: "claimLoadStore", check: "claimRaced", reason: /before the compareExchange: the other claim happened/, edits: [["var q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);\n      if (q !== p) { p = q; continue; }\n      var t", "Atomics.store(h, 0, (p + 1) & 0x3FFFFFFF);\n      var t"]] },
  { id: "ticketAfterRelease", check: "ticketBeforeRelease", reason: /read before the cell is given back/, edits: [["var t = h[c + 1];", "Atomics.store(h, c, (p + cap) & 0x3FFFFFFF);\n      var t = h[c + 1];"], ["nheld++; thrown = f; cellp = p;", "nheld++; thrown = f; cellp = -2;"]] },
  { id: "lengthIsWords", check: "shortJob", reason: /onJob gets the LENGTH of its job/, edits: [["lens[i] = h[o + 1];", "lens[i] = G.words;"]] },
  { id: "passStopsAtSecondClaim", check: "secondClaimGoesOn", reason: /second claim, watch: it goes on/, edits: [["if (s === 0 && (wv !== null || arm())) break;", "if (s === 2) break;\n        if (s === 0 && (wv !== null || arm())) break;"]] },
  { id: "drainStopsAtSecondClaim", check: "secondClaimGoesOn", reason: /second claim, drain: it goes on/, edits: [["else if (s !== 2) break;", "else break;"]] },
  { id: "unwatchInOnJobIgnored", check: "unwatchInOnJob", reason: /the pass claims nothing more/, edits: [["while (watching && i32 !== null) {", "for (var w0 = watching; w0 && i32 !== null;) {"]] },
  { id: "genOlderAccepted", check: "olderGen", reason: /2 after 3 is refused/, edits: [["(g <= gen || w !== wid)", "(g === gen || w !== wid)"]] },
  { id: "usedPerPass", check: "budgetOverPasses", reason: /exactly 128 jobs, then the rest, before the thread is given back/, edits: [["full = false;\n    try {\n      while", "full = false; used = 0;\n    try {\n      while"]] },
  { id: "drainReentrant", check: "drainInOnJob", reason: /0 with places free/, edits: [["if (running) return 0;", ""]] },
  { id: "sealedSpins", check: "sealedRests", reason: /no spinning/, edits: [["if (Atomics.load(h, 128) !== 0) stop = true;", "if (Atomics.load(h, 128) !== 0) stop = false;"]] },
  { id: "cutPassWatches", check: "cutEndsWatch", reason: /cut pass: not watching/, edits: [["    } catch (x) { watching = false; throw x; }\n    finally", "    }\n    finally"], ["try { if (missed !== null) again(); if (!turning) pass(); } catch (x) { if (!due) watching = false; throw x; }", "if (missed !== null) again(); if (!turning) pass();"], ["try { if (own) defer(); else { turning = false; used = 0; pass(); } } catch (x) {\n      turning = false; if (!due) watching = false;\n      throw x;\n    }", "if (own) defer(); else { turning = false; used = 0; pass(); }"], ["try { Atomics.sub(h, 96, 1); if (mine) pass(); } catch (x) { if (mine && !due) watching = false; throw x; }", "Atomics.sub(h, 96, 1); if (mine) pass();"]] },
  { id: "cutDrainWatches", check: "cutEndsWatch", reason: /cut drain: not watching/, edits: [["catch (x) { if (thrown !== -1) watching = false; throw x; }", "catch (x) { throw x; }"]] },
  { id: "payClearsFirst", check: "cutHandOver", reason: /handed on by the next call/, edits: [["if (Atomics.load(h, 96) === 0) { owed = null; return; }", "owed = null;\n    if (Atomics.load(h, 96) === 0) return;"]] },
  { id: "leftNotOwed", check: "disposeThrows", reason: /posts what is missing/, edits: [["catch (x) { gone = false;", "catch (x) {"]] },
];

test("mutant table: unique ids, each row names a check", T, () => {
  assert.equal(new Set(MUTANTS.map((m) => m.id)).size, MUTANTS.length);
  for (const m of MUTANTS) for (const key of [m.check].concat(m.green || [])) assert.ok(typeof C[key] === "function", m.id + " -> " + key);
});

for (const m of MUTANTS) {
  test("mutant " + m.id + " is red in " + m.check, T, async () => {
    const text = m.edits.reduce((t, e) => splice(t, e[0], e[1]), SRC);
    const M = loaded(text, await importText(text));
    let red = null;
    const stray = catching();                 // what a broken engine throws later is not another test's failure
    try {
      try { await C[m.check](M); } catch (e) { red = e; }
      for (const key of m.green || []) await C[key](M);
      await nap(3);
    } finally { stray.off(); }
    assert.ok(red !== null, m.id + " stayed green in " + m.check);
    assert.match(red.message, m.reason, m.id + " is red for another reason");
  });
}
