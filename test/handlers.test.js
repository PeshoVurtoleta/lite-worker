// test/handlers.test.js -- wave 8, lane C: tests that were missing (LEDGER laws 4, 5, 2).
//   I2   a call() handler that replies later must DECLARE reply (fn.length > 1); four hidden forms.
//   C68  a post() handler whose promise rejects: one "error" message, onError is not called (real thread).
//   C8   mailbox.SLAB_EXHAUSTED (2) is never returned; every other code a lane can return does occur.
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
