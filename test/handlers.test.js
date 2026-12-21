// test/handlers.test.js -- wave 8, lane C: tests that were missing (LEDGER laws 4, 5, 2).
//   I2   a call() handler that replies later must DECLARE reply (fn.length > 1); four hidden forms.
//   C68  a post() handler whose promise rejects: one "error" message, onError is not called (real thread).
//   C8   mailbox.SLAB_EXHAUSTED (2) is never returned; every other code a lane can return does occur.
//   W8-E5-1a..1h  a handler that takes itself off and registers again gets each message ONCE, unless an unvisited handler was removed in the same dispatch (S5: A A) (Q-E5-1 (i), X1): 4 surfaces, call branch (1c, 1c2), worker-posted error (1e), never-ends (1f, real thread), _onErr (1g), documented edges S3 / S5 / remount (1h).
//   W8-E5 limit (LEDGER law 5): these rows cannot see a per-message allocation (X1 costs +8 B per message; source .handoff/lanes-w8/E5/review-e1/run1.log, Node 26.8.2).
//   W8-E5 law 5: the S3 and S5 rows of 1h pass on the frozen engine too -- they pin the ruled edge; only the remount rows fail there.
//   I18  producer dispose() with a throwing off(): the fields are cleared first (shared and ring).
// Expected values come from CHANGELOG [1.5.0] and the README, not from running the engine. I2a to I2d
// and I18 fail on 1.4.0 (b1ddbdf8) for the reason they name. C68 fails there too (no error message for a rejection),
// C8 only because 1.4.0 has no mailbox. All pass on 1.5.0 (9ee37b9a): they hold what it does.

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

// ---- a loopback Worker (same idea as test/Worker.test.js): the serialized worker source runs in-process ----
const sources = new Map();
let urlN = 0;
globalThis.Blob = class Blob { constructor(parts) { this._src = parts.join(""); } };
globalThis.URL = {
  createObjectURL(blob) { const u = "blob:handlers/" + ++urlN; sources.set(u, blob._src); return u; },
  revokeObjectURL(u) { sources.delete(u); }
};
globalThis.Worker = class Worker {
  constructor(url) {
    this.onmessage = null; this.onerror = null; this.onmessageerror = null;
    this._terminated = false;
    const self = {
      onmessage: null,
      close: () => { this._closed = true; },
      postMessage: (data) => {
        if (this._terminated) return;
        const snap = structuredClone(data);
        queueMicrotask(() => { if (!this._terminated && this.onmessage) this.onmessage({ data: snap }); });
      }
    };
    this._self = self;
    new Function("self", sources.get(url))(self);
  }
  postMessage(data) {
    if (this._terminated) return;
    const snap = structuredClone(data);
    queueMicrotask(() => { if (!this._terminated && this._self.onmessage) this._self.onmessage({ data: snap }); });
  }
  terminate() { this._terminated = true; }
};

const { defineWorker, frameChannel, mailbox } = await import("../Worker.js");
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";

// wait for a condition (LEDGER C19), never a fixed sleep taken as proof; false when it did not come in ms
async function until(cond, ms = 3000) {
  const t0 = Date.now();
  while (!cond()) {
    if (Date.now() - t0 > ms) return false;
    await new Promise((r) => setTimeout(r, 1));
  }
  return true;
}

// ======================= I2: a handler that replies later must declare reply =======================
// Rule (CHANGELOG [1.5.0] Changed): a handler that does not DECLARE reply (fn.length > 1) and returns
// nothing is finished when it returns; the call() resolves with undefined and a later reply() does nothing.
// 1.4.0 took any handler's late reply(), so every hidden-form test below fails there with "late" in place of
// undefined (its own reason). The handlers run inside the worker source, so each is self-contained.
const mkHandlers = () => defineWorker((ctx) => {
  const G = (globalThis.__lwHandlers = globalThis.__lwHandlers || {});
  // reply() later, from a timer; G[k] says it ran (the test waits for that, it never sleeps)
  const later = (reply, k) => { setTimeout(() => { reply("late"); G[k] = true; }, 0); };
  ctx.on("rest", (...args) => { later(args[1], "rest"); });                   // fn.length 0
  ctx.on("args", function () { later(arguments[1], "args"); });               // fn.length 0
  ctx.on("dflt2", (d, reply = null) => { later(reply, "dflt2"); });           // fn.length 1
  ctx.on("dflt1", (d = 0, reply) => { later(reply, "dflt1"); });              // fn.length 0
  ctx.on("decl", (d, reply) => { later(reply, "decl"); });                    // fn.length 2: declared
  // the same four forms, replying at once
  ctx.on("srest", (...args) => { args[1]("sync-rest"); });
  ctx.on("sargs", function () { arguments[1]("sync-args"); });
  ctx.on("sdflt2", (d, reply = null) => { reply("sync-dflt2"); });
  ctx.on("sdflt1", (d = 0, reply) => { reply("sync-dflt1"); });
  ctx.on("echo", (d) => d);
});
const laterRan = (k) => globalThis.__lwHandlers && globalThis.__lwHandlers[k] === true;

async function hiddenForm(form) {
  const h = mkHandlers().spawn();
  try {
    const r = await h.call(form, 1, { timeout: 3000 });
    assert.equal(r, undefined, form + ": the call() resolves with undefined, not with the late value");
    assert.ok(await until(() => laterRan(form)), form + ": the late reply() did run");
    assert.equal(await h.call("echo", 7, { timeout: 3000 }), 7, form + ": a later call() on the same handle gets its own value");
  } finally { h.destroy(); }
}
test("I2a. (...args) reading args[1]: call() resolves undefined, the late reply is ignored (fails on 1.4.0)", () => hiddenForm("rest"));
test("I2b. arguments[1]: call() resolves undefined, the late reply is ignored (fails on 1.4.0)", () => hiddenForm("args"));
test("I2c. a default on the second parameter (d, reply = null): call() resolves undefined (fails on 1.4.0)", () => hiddenForm("dflt2"));
test("I2d. a default on the first parameter (d = 0, reply): call() resolves undefined (fails on 1.4.0)", () => hiddenForm("dflt1"));
test("I2e. guard: (d, reply) declared waits and gets the late value", async () => {
  const h = mkHandlers().spawn();
  try {
    assert.equal(await h.call("decl", 1, { timeout: 3000 }), "late");
    assert.equal(await h.call("echo", 8, { timeout: 3000 }), 8);
  } finally { h.destroy(); }
});
test("I2f. guard: a hidden form that replies synchronously still delivers its value", async () => {
  const h = mkHandlers().spawn();
  try {
    assert.equal(await h.call("srest", 1, { timeout: 3000 }), "sync-rest");
    assert.equal(await h.call("sargs", 1, { timeout: 3000 }), "sync-args");
    assert.equal(await h.call("sdflt2", 1, { timeout: 3000 }), "sync-dflt2");
    assert.equal(await h.call("sdflt1", 1, { timeout: 3000 }), "sync-dflt1");
  } finally { h.destroy(); }
});

// ======================= C68: a rejected post() handler is an "error" message, not onError =======================
// A real worker thread in a child (test/handlers-child.mjs) with --unhandled-rejections=none: this models a
// browser, where a rejected promise in a worker is an "unhandledrejection" on the worker's global and never an
// "error" event on the Worker object. Node would end the thread instead, and then raise "error". It cannot see
// a real browser. The control (a throw in a timer, a real uncaught error) shows onError IS wired.
const HERE = dirname(fileURLToPath(import.meta.url));
const ENGINE = join(HERE, "..", "Worker.js");
function runChild(nodeArgs, mode, timeout) {
  return new Promise((res) => {
    execFile(process.execPath, [...nodeArgs, join(HERE, "handlers-child.mjs"), ENGINE, mode],
      { timeout, killSignal: "SIGKILL", maxBuffer: 1 << 20 }, (err, stdout, stderr) => {
        res({ code: err ? (err.code === undefined ? null : err.code) : 0, stdout, stderr });
      });
  });
}
test("C68. post() handler: a rejected promise and a synchronous throw each give one { message } error message and no onError; a timer throw calls onError (control)", async () => {
  const r = await runChild(["--unhandled-rejections=none"], "post", 30000);
  assert.equal(r.code, 0, r.stderr);
  const c = JSON.parse(r.stdout);
  assert.deepEqual(c.rej.errors, ["R"], "rejection: exactly one error message, with its message");
  assert.deepEqual(c.rej.keys, ["message"], "rejection: the message is { message }");
  assert.deepEqual(c.rej.onError, [], "rejection: onError is NOT called");
  assert.equal(c.rej.alive, true, "rejection: the worker is still alive");
  assert.deepEqual(c.syn.errors, ["S"], "sync throw: exactly one error message");
  assert.deepEqual(c.syn.keys, ["message"], "sync throw: the message is { message }");
  assert.deepEqual(c.syn.onError, [], "sync throw: onError is NOT called");
  assert.equal(c.syn.alive, true, "sync throw: the worker is still alive");
  assert.deepEqual(c.tim.onError, ["T"], "control: an uncaught throw in a timer calls onError once");
  assert.equal(c.tim.alive, false, "control: that error ended the worker");
});
test("C68 control. without --unhandled-rejections=none the same rejection ends the thread and DOES call onError (so the flag is what models the browser)", async () => {
  const r = await runChild([], "rej", 30000);
  assert.equal(r.code, 0, r.stderr);
  const c = JSON.parse(r.stdout);
  assert.deepEqual(c.rej.onError, ["R"], "node's default: onError hears of the rejection");
  assert.equal(c.rej.alive, false);
});

// ======================= C8: SLAB_EXHAUSTED (2) is never returned =======================
// README: 0 OK, 1 FULL, 2 SLAB_EXHAUSTED "reserved, never returned", 3 SLOT_TOO_SMALL (pushSlab() only),
// 4 RETIRED (the lane has ended), 5 REJECTED (the consumer refused the shared memory of a "shared" lane).
// A seeded schedule over fixed and slab lanes, shared and fallback, collects every code push() / pushSlab()
// returns. The test is not blind: every code the kind of lane can return must have occurred (floors below).
const rng = (s) => { s = s | 0 || 0x2545f491; return () => { s ^= s << 13; s ^= s >>> 17; s ^= s << 5; return s >>> 0; }; };
const K1 = 0x9e3779b1, K2 = 0x85ebca6b; // seed multipliers: one stream for the lane shape, one for the operations
function wire() {
  const mk = () => ({
    M: new Map(), q: [],
    on(t, f) { let s = this.M.get(t); if (!s) this.M.set(t, s = new Set()); s.add(f); return () => s.delete(f); },
    pump(k) { let n = 0; while (this.q.length && n < k) { const m = this.q.shift(); for (const f of [...(this.M.get(m[0]) || [])]) f(m[1]); n++; } }
  });
  const a = mk(), b = mk();
  a.post = (t, d) => { b.q.push([t, { ...d }]); };
  b.post = (t, d) => { a.q.push([t, { ...d }]); };
  return { a, b };
}
function collectCodes(lanes) {
  const seen = {}; // "fixed/shared" -> { code: count }
  const bump = (k, c) => { const o = seen[k] || (seen[k] = {}); o[c] = (o[c] || 0) + 1; };
  for (let seed = 1; seed <= lanes; seed++) {
    const rs = rng(Math.imul(seed, K1)), ro = rng(Math.imul(seed, K2));
    for (let i = 0; i < 8; i++) { rs(); ro(); }
    const slab = rs() % 2 === 1, cap = 1 << (rs() % 4), mode = rs() % 2 === 1 ? "shared" : "transfer";
    const mismatch = mode === "shared" && rs() % 4 === 0; // a consumer whose words differ: it refuses the SAB (REJECTED)
    const L = slab ? { capacity: cap, words: 1, slotWords: 3 } : { capacity: cap, words: 1 };
    const LC = mismatch ? { ...L, words: 2 } : L;
    const w = wire(), key = (slab ? "slab/" : "fixed/") + mode;
    const p = mailbox(w.a, L, { role: "producer", mode });
    const c = mailbox(w.b, LC, { role: "consumer", mode, onRecord() {} });
    let pDone = false, cDone = false;
    for (let st = 0; st < 40; st++) {
      const x = ro() % 12;
      if (x < 5) bump(key, slab ? p.pushSlab([1, 2, 3], 0, ro() % 6, [st], 0) : p.push([st], 0)); // len 0..3 good, 4..5 too long
      else if (x < 7) w.a.pump(1 + ro() % 3);
      else if (x < 9) w.b.pump(1 + ro() % 3);
      else if (x === 9) c.drain();
      else if (x === 10 && st > 25 && !cDone) { cDone = true; c.dispose(); }
      else if (x === 11 && st > 30 && !pDone) { pDone = true; p.dispose(); }
    }
    // the end of every lane: the producer is gone, so what it returns now is RETIRED (4)
    if (!pDone) p.dispose();
    bump(key, slab ? p.pushSlab([1], 0, 1, [0], 0) : p.push([0], 0));
  }
  return seen;
}
test("C8. SLAB_EXHAUSTED (2) never comes back from push() / pushSlab(); every other code a lane can return did occur", (t) => {
  assert.equal(mailbox.SLAB_EXHAUSTED, 2);
  const seen = collectCodes(600);
  t.diagnostic("codes per kind/path: " + JSON.stringify(seen));
  const count = (key, c) => (seen[key] && seen[key][c]) || 0;
  const keys = ["fixed/shared", "fixed/transfer", "slab/shared", "slab/transfer"];
  const FLOOR = 100; // coverage floor per (kind, path, code); 600 lanes give 342 or more of each
  for (const k of keys) {
    assert.equal(count(k, 2), 0, k + ": SLAB_EXHAUSTED never returned");
    for (const c of [0, 1, 4]) assert.ok(count(k, c) >= FLOOR, k + ": code " + c + " seen " + count(k, c) + " times, floor " + FLOOR);
    if (k.startsWith("slab/")) assert.ok(count(k, 3) >= FLOOR, k + ": code 3 seen " + count(k, 3) + " times");
    else assert.equal(count(k, 3), 0, k + ": SLOT_TOO_SMALL is for pushSlab() only");
  }
  for (const k of ["fixed/shared", "slab/shared"]) assert.ok(count(k, 5) >= FLOOR, k + ": REJECTED seen " + count(k, 5) + " times");
  for (const k of ["fixed/transfer", "slab/transfer"]) assert.equal(count(k, 5), 0, k + ": no shared memory, nothing to refuse");
  for (const k of keys) for (const c of Object.keys(seen[k])) assert.ok(["0", "1", "3", "4", "5"].includes(c), k + ": unknown code " + c);
});

// ======================= I18: producer dispose() with a throwing off() leaks nothing =======================
// CHANGELOG [1.5.0] Fixed: "A frameChannel producer's dispose() releases its buffers and removes its listeners
// even if an off() throws". 1.4.0 called off() BEFORE clearing, so a throwing off() left the fields set. The
// observables exist in both builds: published (shared: reads the lane's header while it is held) and free (ring:
// the buffer pool). Both assert the precondition first, so a producer that never held anything cannot pass.
// What it cannot see: that the memory is actually collected. It sees the references the producer itself drops.
function pairSync() {
  const mk = () => ({
    raw: new Set(), typed: new Map(), other: null,
    onRaw(fn) { this.raw.add(fn); return () => this.raw.delete(fn); },
    send(buf) { for (const f of [...this.other.raw]) f(buf); },
    on(type, fn) { let s = this.typed.get(type); if (!s) this.typed.set(type, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(type, data) { for (const f of [...(this.other.typed.get(type) || [])]) f(data); }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
}
function u2pair() { // like a real postMessage: raw buffers are TRANSFERRED (detached at the sender), delivery by microtask
  const mk = () => ({
    _r: new Set(), _t: new Map(), other: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    send(buf) {
      const ab = buf instanceof ArrayBuffer ? buf : buf.buffer, o = this.other;
      const c = structuredClone(ab, { transfer: [ab] });
      queueMicrotask(() => [...o._r].forEach((f) => f(c)));
    },
    on(type, fn) { let s = this._t.get(type); if (!s) this._t.set(type, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(type, data) {
      const o = this.other, c = structuredClone(data);
      queueMicrotask(() => { const s = o._t.get(type); if (s) [...s].forEach((f) => f(c)); });
    }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
}
test("I18a. shared producer dispose() with a throwing off(): its error comes out and the lane is let go (published 0) (fails on 1.4.0 at 'published')", { skip: !SAB_OK }, () => {
  const [pt] = pairSync(), boom = new Error("off boom");
  const on = pt.on.bind(pt);
  pt.on = (type, fn) => { const off = on(type, fn); return () => { off(); throw boom; }; };
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  assert.equal(prod.produce((f) => f.fill(1)), true);
  assert.equal(prod.published, 1, "precondition: the producer holds the lane and counts one frame");
  assert.throws(() => prod.dispose(), (e) => e === boom, "the error of off()");
  assert.equal(prod.published, 0, "the lane reference is cleared although off() threw");
});
test("I18b. ring producer dispose() with a throwing raw off(): its error comes out and the buffer pool is emptied (free 0) (fails on 1.4.0 at 'free')", () => {
  const [a] = u2pair(), boom = new Error("raw off boom");
  const onRaw = a.onRaw.bind(a);
  a.onRaw = (fn) => { const off = onRaw(fn); return () => { off(); throw boom; }; };
  const p = frameChannel(a, { stride: 1, capacity: 1 }, { role: "producer", mode: "transfer", count: 3 });
  assert.equal(p.free, 3, "precondition: the producer owns its 3 buffers");
  assert.throws(() => p.dispose(), (e) => e === boom, "the error of the raw off()");
  assert.equal(p.free, 0, "the pool is released although off() threw");
});

// ======================= W8-E5: re-registering inside the handler's own call (R1; ruling Q-E5-1 (i) (2026-12-21; X1, Q-V2 (a))) =======================
// Rule (Q-E5-1 (i), X1): a dispatch makes at most as many calls as there were handlers when it started; each handler
// still registered when its turn comes runs once, in registration (Set) order; a handler added during the dispatch,
// also one that takes itself off and registers again, runs in that dispatch only in the place of a handler that had
// not run yet and was removed in the same dispatch; otherwise it waits for the next message. Expected values come from that rule.
// Every loop is capped (CAP) so the old engine gives a number, not a hang; 1f has no cap and runs in a child.
const CAP = 40;
test("W8-E5-1a. worker ctx.on(type) post and ctx.onRaw: 2 messages give 2 calls each, not CAP", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    let wt = 0, wr = 0;
    const nextT = () => { const off = ctx.on("t", () => { off(); wt++; if (wt < 40) nextT(); }); };
    const nextR = () => { const off = ctx.onRaw(() => { off(); wr++; if (wr < 40) nextR(); }); };
    nextT(); nextR();
    ctx.on("count", () => ({ wt, wr }));
  }).spawn();
  try {
    for (let k = 0; k < 2; k++) { h.post("t", k); h.send(new ArrayBuffer(8)); }
    const w = await h.call("count", undefined, { timeout: 3000 });
    assert.equal(w.wt, 2, "worker ctx.on(): 2 messages gave " + w.wt + " calls");
    assert.equal(w.wr, 2, "worker ctx.onRaw(): 2 buffers gave " + w.wr + " calls");
  } finally { h.destroy(); }
});
test("W8-E5-1b. handle h.on(type) and h.onRaw: 2 worker messages give 2 calls each, not CAP", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    ctx.on("emit", () => { ctx.post("tick", 1); ctx.send(new ArrayBuffer(8)); return true; });
  }).spawn();
  try {
    let mt = 0, mr = 0;
    const nextT = () => { const off = h.on("tick", () => { off(); mt++; if (mt < CAP) nextT(); }); };
    const nextR = () => { const off = h.onRaw(() => { off(); mr++; if (mr < CAP) nextR(); }); };
    nextT(); nextR();
    for (let k = 0; k < 2; k++) {
      await h.call("emit", undefined, { timeout: 3000 });
      await until(() => mt >= k + 1 && mr >= k + 1, 3000);
    }
    await until(() => false, 50); // let any extra calls land
    assert.equal(mt, 2, "h.on(): 2 messages gave " + mt + " calls");
    assert.equal(mr, 2, "h.onRaw(): 2 buffers gave " + mr + " calls");
  } finally { h.destroy(); }
});
test("W8-E5-1c. worker ctx.on(type) call branch (id > 0): a call() whose handler re-registers itself resolves after ONE call", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    let n = 0;
    const next = () => { const off = ctx.on("c", () => { off(); n++; if (n < 40) next(); return n; }); };
    next();
    ctx.on("count", () => n);
  }).spawn();
  try {
    assert.equal(await h.call("c", undefined, { timeout: 3000 }), 1, "the first call() reached the handler once");
    assert.equal(await h.call("c", undefined, { timeout: 3000 }), 2, "the second call() reached the new handler once");
    assert.equal(await h.call("count", undefined, { timeout: 3000 }), 2, "2 calls gave 2 handler runs");
  } finally { h.destroy(); }
});
test("W8-E5-1d. worker ctx.on(type) post branch: one post() reaches a re-registering handler once (the new one waits for the next)", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    let a = 0, b = 0;
    ctx.on("p", () => { a++; });
    const off = ctx.on("p", () => { off(); a++; ctx.on("p", () => { b++; }); });
    ctx.on("count", () => ({ a, b }));
  }).spawn();
  try {
    h.post("p", 1);
    assert.deepEqual(await h.call("count", undefined, { timeout: 3000 }), { a: 2, b: 0 }, "message 1: the two old handlers ran, the new one did not");
    h.post("p", 2);
    assert.deepEqual(await h.call("count", undefined, { timeout: 3000 }), { a: 3, b: 1 }, "message 2: one old handler left, the new one ran once");
  } finally { h.destroy(); }
});
test("W8-E5-1e. h.on(\"error\") fed by a worker-posted error (via _onMessage): a handler that re-registers itself gets one call per error, not CAP", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    ctx.on("boom", () => { throw new Error("E1"); });
    ctx.on("ok", () => true);
  }).spawn();
  try {
    let calls = 0;
    const next = () => { const off = h.on("error", () => { off(); calls++; if (calls < CAP) next(); }); };
    next();
    h.post("boom", 1);
    await h.call("ok", undefined, { timeout: 3000 });
    await until(() => calls >= 1, 3000);
    await until(() => false, 50);
    assert.equal(calls, 1, "one worker error gave " + calls + " calls (cap " + CAP + ")");
  } finally { h.destroy(); }
});

// 1f: NO cap. On the old engine the worker thread never leaves the dispatch, so this must run in a real thread of a
// child process with a timeout. Inline child (handlers-child.mjs is not this lane's file).
const CHILD_1F = `
import { Worker as NW } from "node:worker_threads";
import { pathToFileURL } from "node:url";
const src = new Map(); let n = 0;
globalThis.Blob = class { constructor(p) { this.s = p.join(""); } };
URL.createObjectURL = (b) => { const u = "blob:e5/" + ++n; src.set(u, b.s); return u; };
URL.revokeObjectURL = (u) => { src.delete(u); };
const PRE = 'const { parentPort } = require("node:worker_threads"); let H = null; const self = { postMessage(d, t) { parentPort.postMessage(d, t || []); }, close() { parentPort.close(); }, get onmessage() { return H; }, set onmessage(f) { H = f; } }; globalThis.self = self; parentPort.on("message", (data) => { if (H) H({ data }); }); (0, eval)(SRC);';
globalThis.Worker = class {
  constructor(url) {
    this.onmessage = null; this.onerror = null; this.onmessageerror = null;
    this.t = new NW(PRE.replace("SRC", () => JSON.stringify(src.get(url))), { eval: true, execArgv: [] });
    this.t.on("message", (data) => { if (this.onmessage) this.onmessage({ data }); });
    this.t.on("error", () => {});
  }
  postMessage(d, t) { this.t.postMessage(d, t || []); }
  terminate() { return this.t.terminate(); }
};
const lw = await import(pathToFileURL(process.argv[1]).href);
const h = lw.defineWorker((ctx) => {
  let n = 0;
  const next = () => { const off = ctx.on("t", () => { off(); n++; next(); }); };
  next();
  ctx.on("ping", () => n);
}).spawn();
h.post("t", 1);
let answer = null, err = null;
try { answer = await h.call("ping", undefined, { timeout: 3000 }); } catch (e) { err = String(e && e.message); }
console.log(JSON.stringify({ answer, err }));
process.exit(0);
`;
test("W8-E5-1f. no cap: a worker handler that takes itself off and registers again still answers a ping after ONE message (real thread)", { timeout: 30000 }, async () => {
  const r = await new Promise((res) => {
    execFile(process.execPath, ["--input-type=module", "-e", CHILD_1F, ENGINE],
      { timeout: 15000, killSignal: "SIGKILL", maxBuffer: 1 << 20 }, (err, stdout, stderr) => res({ killed: !!(err && err.killed), stdout, stderr }));
  });
  assert.equal(r.killed, false, "the child finished in time: " + r.stderr);
  const c = JSON.parse(r.stdout.trim().split("\n").pop());
  assert.equal(c.err, null, "the ping was answered, got error " + c.err);
  assert.equal(c.answer, 1, "after ONE message the handler ran once");
});

test("W8-E5-1g. h.on(\"error\") fed by the Worker onerror path (_onErr): a re-registering handler gets one call per error, not CAP", { timeout: 20000 }, () => {
  const h = defineWorker(() => {}).spawn();
  try {
    let calls = 0;
    const next = () => { const off = h.on("error", () => { off(); calls++; if (calls < CAP) next(); }); };
    next();
    h._worker.onerror({ type: "error", message: "U", error: new Error("U") });
    assert.equal(calls, 1, "one onerror event gave " + calls + " calls (cap " + CAP + ")");
  } finally { h.destroy(); }
});
test("W8-E5-1c2. call branch, handler returns undefined: resolves undefined, and the handler ran ONCE", { timeout: 20000 }, async () => {
  const h = defineWorker((ctx) => {
    let n = 0;
    const next = () => { const off = ctx.on("v", () => { off(); n++; if (n < 40) next(); }); };
    next();
    ctx.on("count", () => n);
  }).spawn();
  try {
    assert.equal(await h.call("v", undefined, { timeout: 3000 }), undefined, "the call resolves undefined");
    assert.equal(await h.call("count", undefined, { timeout: 3000 }), 1, "the handler ran once");
  } finally { h.destroy(); }
});

// 1h: the documented edges of the rule, on worker ctx.on (post) and handle h.on. Sequences derived by hand from the rule:
//  S3 [A,B]: A (first message only) removes not-yet-run B and adds C. Cap 2. m1: A, then C in B's place -> "A C". m2 [A,C] -> "A C".
//  S5 [A,B]: A (first message only) takes itself off, registers again, removes not-yet-run B. Cap 2. m1: A, then A again
//     in B's place -> "A A". m2 [A] (cap 1) -> "A".
//  remount [A1,A2]: A1 (first message only) removes A1 and A2 and adds B1 B2. Cap 2. m1: A1, then B1 in A2's place (B2 over the cap) -> "A1 B1".
//     m2 [B1,B2] -> "B1 B2". A frozen engine (a33c42e0) iterates the live Set and gives m1 "A1 B1 B2" for this scene (the audit saw A1 A2 B2 on its variant).
const SCENES = `
function scene(name, on, log) {
  let done = false, offA, offA1, offA2, offB;
  const L = (n) => () => { log.push(n); };
  if (name === "S3") {
    offA = on(function () { log.push("A"); if (!done) { done = true; offB(); on(L("C")); } });
    offB = on(L("B"));
  } else if (name === "S5") {
    const A = function () { log.push("A"); if (!done) { done = true; offA(); offA = on(A); offB(); } };
    offA = on(A); offB = on(L("B"));
  } else {
    offA1 = on(function () { log.push("A1"); if (!done) { done = true; offA1(); offA2(); on(L("B1")); on(L("B2")); } });
    offA2 = on(L("A2"));
  }
}`;
const EDGES = { S3: [["A", "C"], ["A", "C"]], S5: [["A", "A"], ["A"]], remount: [["A1", "B1"], ["B1", "B2"]] };
const workerSurface = (name) => defineWorker(new Function("ctx", SCENES + `
  const log = []; scene(${JSON.stringify(name)}, (fn) => ctx.on("t", fn), log); ctx.on("log", () => log.splice(0));`));
for (const name of ["S3", "S5", "remount"]) {
  test("W8-E5-1h. edge " + name + ": worker ctx.on post, two messages give " + EDGES[name].map((e) => e.join(" ")).join(" / "), { timeout: 20000 }, async () => {
    const h = workerSurface(name).spawn();
    try {
      for (let k = 0; k < 2; k++) {
        h.post("t", k);
        assert.deepEqual(await h.call("log", undefined, { timeout: 3000 }), EDGES[name][k], name + " message " + (k + 1));
      }
    } finally { h.destroy(); }
  });
  test("W8-E5-1h. edge " + name + ": handle h.on, two messages give " + EDGES[name].map((e) => e.join(" ")).join(" / "), { timeout: 20000 }, async () => {
    const h = defineWorker((ctx) => { ctx.on("emit", () => { ctx.post("tick", 1); return true; }); }).spawn();
    try {
      const log = [];
      new Function("scene_", "h", "log", SCENES + "; scene(" + JSON.stringify(name) + ", (fn) => h.on('tick', fn), log);")(null, h, log);
      for (let k = 0; k < 2; k++) {
        await h.call("emit", undefined, { timeout: 3000 });
        await until(() => false, 20);
        assert.deepEqual(log.splice(0), EDGES[name][k], name + " message " + (k + 1));
      }
    } finally { h.destroy(); }
  });
}
