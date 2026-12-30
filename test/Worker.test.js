// Loopback test harness. Mocks Blob/URL/Worker so the *actual* serialized
// worker runtime (and the user module fn) runs in-process, wired to the
// main-side handle through microtask-queued postMessage in both directions.
// This exercises real code on both sides -- envelope discrimination, reply
// correlation, raw transport, lifecycle -- without a browser.
//
// Runner: node:test (node --test). Assertions via node:assert/strict.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// Capture the native URL before the loopback mock below shadows it, so the
// version-sync test can still resolve package.json.
const NativeURL = globalThis.URL;

const sources = new Map(); // url -> source string
let urlN = 0;

globalThis.Blob = class Blob {
  constructor(parts) { this._src = parts.join(""); }
};
globalThis.URL = {
  createObjectURL(blob) { const u = "blob:mock/" + ++urlN; sources.set(u, blob._src); return u; },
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
        const snap = structuredClone(data); // real postMessage clones synchronously at call time
        queueMicrotask(() => { if (!this._terminated && this.onmessage) this.onmessage({ data: snap }); });
      }
    };
    this._self = self;
    // Run the serialized worker source with `self` bound to our mock.
    // eslint-disable-next-line no-new-func
    new Function("self", sources.get(url))(self);
  }
  postMessage(data) {
    if (this._terminated) return;
    const snap = structuredClone(data); // real postMessage clones synchronously at call time
    queueMicrotask(() => { if (!this._terminated && this._self.onmessage) this._self.onmessage({ data: snap }); });
  }
  terminate() { this._terminated = true; }
};

const { defineWorker, frameChannel, VERSION } = await import("../Worker.js");

async function throws(fn, match) {
  try { await fn(); return false; }
  catch (e) { return match ? String(e.message).includes(match) : true; }
}
function once(h, type) { return new Promise((res) => { const off = h.on(type, (d) => { off(); res(d); }); }); }
function onceRaw(h) { return new Promise((res) => { const off = h.onRaw((b) => { off(); res(b); }); }); }
const tick = () => new Promise((r) => setTimeout(r, 0));

// A linked in-process transport pair: models async raw delivery (microtask)
// between two endpoints, each with the { send, onRaw } shape frameChannel needs.
function pair() {
  const mk = () => ({
    _h: new Set(), other: null,
    onRaw(fn) { this._h.add(fn); return () => this._h.delete(fn); },
    send(buf) { const o = this.other; queueMicrotask(() => o._h.forEach((fn) => fn(buf))); }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
}

// Like pair(), but also carrying the typed plane (post/on) that the SAB
// handshake needs to negotiate shared mode.
function pairTyped() {
  const mk = () => ({
    _r: new Set(), _t: new Map(), other: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    send(buf) { const o = this.other; queueMicrotask(() => o._r.forEach((f) => f(buf))); },
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
    post(type, data) { const o = this.other; queueMicrotask(() => { const s = o._t.get(type); if (s) s.forEach((f) => f(data)); }); }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
}

const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";

// --- 0. version sync -------------------------------------------------------
test("0. VERSION matches package.json version (three-place sync)", () => {
  const pkg = JSON.parse(readFileSync(new NativeURL("../package.json", import.meta.url), "utf8"));
  assert.equal(VERSION, pkg.version, "VERSION === package.json version");
});

// --- 1. lifecycle basics ---------------------------------------------------
test("1. lifecycle basics", () => {
  const h = defineWorker((ctx) => { ctx.on("noop", () => {}); });
  assert.ok(h.spawned === false, "not spawned before spawn()");
  const same = h.spawn();
  assert.ok(same === h, "spawn() returns handle");
  assert.ok(h.spawned === true, "spawned after spawn()");
  assert.ok(h.spawn() === h && h.spawned === true, "spawn() idempotent");
  h.destroy();
});

// --- 2. post -> worker -> push back ----------------------------------------
test("2. post round-trips through worker push", async () => {
  const h = defineWorker((ctx) => { ctx.on("ping", (n) => ctx.post("pong", n + 1)); }).spawn();
  const p = once(h, "pong");
  h.post("ping", 41);
  assert.ok((await p) === 42, "post round-trips through worker push");
  h.destroy();
});

// --- 3. call: explicit reply -----------------------------------------------
test("3. call: explicit reply", async () => {
  const h = defineWorker((ctx) => { ctx.on("add", (d, reply) => reply(d.a + d.b)); }).spawn();
  assert.ok((await h.call("add", { a: 2, b: 3 })) === 5, "call() resolves with explicit reply");
  h.destroy();
});

// --- 4. call: sync return auto-reply ---------------------------------------
test("4. call: sync return auto-reply", async () => {
  const h = defineWorker((ctx) => { ctx.on("mul", (d) => d.a * d.b); }).spawn();
  assert.ok((await h.call("mul", { a: 4, b: 5 })) === 20, "call() auto-replies from sync return");
  h.destroy();
});

// --- 5. call: async return auto-reply --------------------------------------
test("5. call: async return auto-reply", async () => {
  const h = defineWorker((ctx) => { ctx.on("slow", async (d) => d * 2); }).spawn();
  assert.ok((await h.call("slow", 21)) === 42, "call() auto-replies from async return");
  h.destroy();
});

// --- 6. call: handler throws -> reject --------------------------------------
test("6. call: handler throws rejects", async () => {
  const h = defineWorker((ctx) => { ctx.on("boom", () => { throw new Error("kaboom"); }); }).spawn();
  assert.ok(await throws(() => h.call("boom"), "kaboom"), "call() rejects when handler throws");
  h.destroy();
});

// --- 7. call: no handler -> reject ------------------------------------------
test("7. call: no handler rejects", async () => {
  const h = defineWorker((ctx) => { ctx.on("known", () => 1); }).spawn();
  assert.ok(await throws(() => h.call("unknown"), "no handler"), "call() rejects with no handler");
  h.destroy();
});

// --- 8. call: timeout -------------------------------------------------------
test("8. call: timeout", async () => {
  const h = defineWorker((ctx) => { ctx.on("hang", (d, reply) => { /* declares reply, never calls it */ }); }).spawn();
  assert.ok(await throws(() => h.call("hang", null, { timeout: 40 }), "timed out"), "call() times out");
  h.destroy();
});

// --- 9. raw transport both directions --------------------------------------
test("9. raw transport both directions", async () => {
  const h = defineWorker((ctx) => {
    ctx.onRaw((buf) => { const v = new Uint8Array(buf.buffer || buf); v[0] = v[0] + 1; ctx.send(v); });
  }).spawn();
  const p = onceRaw(h);
  h.send(new Uint8Array([7]));
  const got = await p;
  assert.ok(new Uint8Array(got.buffer || got)[0] === 8, "raw send()/onRaw() round-trips");
  h.destroy();
});

// --- 10. unsubscribe --------------------------------------------------------
test("10. unsubscribe stops delivery", async () => {
  const h = defineWorker((ctx) => { ctx.on("e", () => ctx.post("f", 1)); }).spawn();
  let hits = 0;
  const off = h.on("f", () => { hits++; });
  h.post("e"); await tick();
  off();
  h.post("e"); await tick();
  assert.ok(hits === 1, "on() unsubscribe stops delivery");
  h.destroy();
});

// --- 11. terminate rejects pending, handle reusable ------------------------
test("11. terminate rejects pending, handle reusable", async () => {
  const h = defineWorker((ctx) => { ctx.on("hang", (d, reply) => { /* declares reply, never calls it */ }); }).spawn();
  const p = h.call("hang");
  const rejected = throws(() => p, "terminated");
  h.terminate();
  assert.ok(await rejected, "terminate() rejects pending calls");
  assert.ok(h.spawned === false && h.destroyed === false, "terminate() leaves handle re-spawnable");
  h.spawn();
  assert.ok(h.spawned === true, "re-spawn() works after terminate()");
  h.destroy();
});

// --- 12. destroy idempotent + guards ---------------------------------------
test("12. destroy idempotent + guards", async () => {
  const h = defineWorker((ctx) => { ctx.on("x", () => {}); }).spawn();
  h.destroy();
  let threw = false;
  try { h.destroy(); } catch { threw = true; }
  assert.ok(threw === false && h.destroyed === true, "destroy() is idempotent");
  assert.ok(await throws(() => { h.spawn(); }, "destroyed"), "spawn() after destroy throws");
  assert.ok((() => { h.post("x", 1); return true; })(), "post() after destroy is a no-op");
  assert.ok((() => { h.send(new Uint8Array([1])); return true; })(), "send() after destroy is a no-op");
  assert.ok(await throws(() => h.call("x"), "destroyed"), "call() after destroy rejects");
});

// --- 13. defineWorker guards ------------------------------------------------
test("13. defineWorker guards", () => {
  let threw = false;
  try { defineWorker(123); } catch (e) { threw = e instanceof TypeError; }
  assert.ok(threw, "defineWorker(non-fn) throws TypeError");
});

// --- 14. frameChannel: validation ------------------------------------------
test("14. frameChannel: validation", async () => {
  const [t] = pair();
  assert.ok(await throws(() => frameChannel(t, 8, { role: "x", capacity: 4 }), "role"), "frameChannel bad role throws");
  assert.ok(await throws(() => frameChannel(t, 8, { role: "producer" }), "capacity"), "frameChannel bare stride needs capacity");
  assert.ok(await throws(() => frameChannel(t, 0, { role: "producer", capacity: 4 }), "stride"), "frameChannel zero stride throws");
  assert.ok(await throws(() => frameChannel(t, "nope", { role: "producer" })), "frameChannel garbage layout throws");
});

// --- 15. frameChannel: lite-gl LAYOUT interop shape ------------------------
test("15. frameChannel: lite-gl LAYOUT interop shape", () => {
  const [a, b] = pair();
  const cap = 100, stride = 8; // lite-gl LAYOUT.POINT
  const p = frameChannel(a, stride, { role: "producer", capacity: cap });
  const c = frameChannel(b, { stride, capacity: cap }, { role: "consumer" });
  assert.ok(p.byteLength === cap * stride * 4, "byteLength = capacity*stride*4");
  assert.ok(p.stride === 8 && p.capacity === cap && p.kind === "f32", "stride/capacity/kind exposed");
  assert.ok(p.count === 2 && c.count === 2, "count defaults to 2");
  assert.ok(frameChannel(a, { bytes: 64 }, { role: "producer" }).kind === "bytes", "{bytes} layout -> byte kind");
  p.dispose(); c.dispose();
});

// --- 16. frameChannel: data round-trip (in-process) ------------------------
test("16. frameChannel: data round-trip (in-process)", async () => {
  const [a, b] = pair();
  const stride = 4, cap = 3;
  const p = frameChannel(a, stride, { role: "producer", capacity: cap });
  const c = frameChannel(b, stride, { role: "consumer", capacity: cap });
  assert.ok(c.read() === null, "read() is null before first frame");
  p.produce((f) => { f[0] = 7; f[stride] = 9; });
  await tick();
  const v = c.read();
  assert.ok(!!v && v[0] === 7 && v[stride] === 9, "consumer reads produced values");
  assert.ok(c.read() === v, "read() view is cached (same object across reads)");
  p.dispose(); c.dispose();
});

// --- 17. frameChannel: worker-side ctx.frameChannel (serialized copy) ------
test("17. frameChannel: worker-side ctx.frameChannel (serialized copy)", async () => {
  const h = defineWorker((ctx) => {
    // self-contained: constants inlined, nothing closed over
    const ch = ctx.frameChannel(4, { role: "producer", capacity: 2 });
    let seq = 0;
    ctx.on("tick", () => { ch.produce((f) => { f[0] = ++seq; }); });
  }).spawn();
  const c = h.frameChannel({ stride: 4, capacity: 2 }, { role: "consumer" });
  h.post("tick"); await tick(); await tick();
  const v = c.read();
  assert.ok(!!v && v[0] === 1, "worker ctx.frameChannel produces to main consumer");
  h.post("tick"); h.post("tick"); await tick(); await tick();
  const v2 = c.read();
  assert.ok(!!v2 && v2[0] >= 2, "consumer advances to latest worker frame");
  h.destroy();
});

// --- 18. frameChannel: latest-wins drop ------------------------------------
test("18. frameChannel: latest-wins drop", async () => {
  const [a, b] = pair();
  const p = frameChannel(a, 4, { role: "producer", capacity: 2, count: 2 });
  const c = frameChannel(b, 4, { role: "consumer", capacity: 2, count: 2 });
  p.produce((f) => { f[0] = 1; }); await tick(); // arrives, left unread
  p.produce((f) => { f[0] = 2; }); await tick(); // supersedes the unread frame -> drop
  assert.ok(c.dropped >= 1, "dropped increments when a frame is superseded unread");
  assert.ok(c.read()[0] === 2, "consumer holds the latest, not the dropped frame");
  p.dispose(); c.dispose();
});

// --- 19. frameChannel: bounded -- pool conserved, never queues --------------
test("19. frameChannel: bounded -- pool conserved, never queues", async () => {
  const [a, b] = pair();
  const count = 3;
  const p = frameChannel(a, 2, { role: "producer", capacity: 8, count });
  const c = frameChannel(b, 2, { role: "consumer", capacity: 8, count });
  let maxFree = 0, produced = 0, dropped = 0;
  for (let round = 0; round < 3000; round++) {
    if (p.produce((f) => { f[0] = round; })) produced++; else dropped++;
    if (p.free > maxFree) maxFree = p.free;
    if ((round & 15) === 0) { await tick(); c.read(); } // deliberately slow consumer
  }
  await tick(); await tick();
  assert.ok(maxFree <= count, "producer.free never exceeds the pool count");
  assert.ok(produced + dropped === 3000, "every round is accounted (produced+dropped)");
  assert.ok(dropped > 0, "frames dropped under flood (bounded, not queued)");
  assert.ok(c.read() !== null, "consumer still has a valid latest frame after soak");
  p.dispose(); c.dispose();
});

// --- 20. frameChannel: dispose detaches ------------------------------------
test("20. frameChannel: dispose detaches", () => {
  const [a, b] = pair();
  const p = frameChannel(a, 2, { role: "producer", capacity: 4 });
  const c = frameChannel(b, 2, { role: "consumer", capacity: 4 });
  p.dispose(); c.dispose();
  assert.ok(p.produce(() => {}) === false, "produce() after dispose returns false");
  assert.ok((() => { p.dispose(); c.dispose(); return true; })(), "dispose() is idempotent");
});

// --- 21. adoptCanvas + ctx.onCanvas (protocol over the loopback) -----------
test("21. adoptCanvas + ctx.onCanvas (protocol over the loopback)", async () => {
  // minimal DOM stubs for the main side
  globalThis.window = globalThis.window || { devicePixelRatio: 2, addEventListener() {}, removeEventListener() {} };
  globalThis.document = globalThis.document || { hidden: false, addEventListener() {}, removeEventListener() {} };
  globalThis.ResizeObserver = globalThis.ResizeObserver || class { constructor(fn) { this.fn = fn; } observe() {} disconnect() { this.disconnected = true; } };

  const h = defineWorker((ctx) => {
    ctx.onCanvas((canvas, ctl) => {
      ctx.post("adopted", { w: canvas.width, h: canvas.height, dpr: ctl.dpr, hasFrame: typeof ctl.frame === "function", visible: ctl.visible });
      ctl.onResize((cw, ch, dpr) => ctx.post("resized", { cw, ch, dpr }));
      ctl.onVisibility((v) => ctx.post("vis", { v }));
      ctl.frame(() => ctx.post("drew", {}), { fps: 120 });
    });
  }).spawn();

  const got = {}; let drew = 0;
  h.on("adopted", (d) => (got.adopted = d));
  h.on("resized", (d) => (got.resized = d));
  h.on("vis", (d) => (got.vis = d));
  h.on("drew", () => drew++);

  assert.ok(await throws(() => h.adoptCanvas({}), "transferControlToOffscreen"),
    "adoptCanvas throws without transferControlToOffscreen");

  const fakeCanvas = {
    width: 0, height: 0,
    getBoundingClientRect: () => ({ width: 300, height: 150 }),
    transferControlToOffscreen: () => ({ width: 0, height: 0 })
  };
  const adoption = h.adoptCanvas(fakeCanvas);
  await tick();
  assert.ok(got.adopted && got.adopted.w === 600 && got.adopted.h === 300, "onCanvas receives device dims (dpr applied)");
  assert.ok(got.adopted && got.adopted.dpr === 2 && got.adopted.hasFrame && got.adopted.visible === true, "ctl exposes dpr + frame + visible");

  adoption.resize(); await tick();
  assert.ok(got.resized && got.resized.cw === 600 && got.resized.dpr === 2, "resize is forwarded to the worker");

  adoption.pause(); await tick();
  assert.ok(got.vis && got.vis.v === false, "pause forwards visibility=false");
  adoption.resume(); await tick();
  assert.ok(got.vis && got.vis.v === true, "resume forwards visibility=true");

  await new Promise((r) => setTimeout(r, 50)); // let the ~120fps worker timer fire
  assert.ok(drew > 0, "frame() render loop fires (timer-driven, auto-paused when hidden)");

  // Pause the worker-side loop before teardown so it stops rescheduling its
  // in-process setTimeout; otherwise node:test's event loop never drains.
  adoption.pause();
  await new Promise((r) => setTimeout(r, 20));
  adoption.dispose();
  assert.ok(true, "adoption.dispose() does not throw");
  h.destroy();
});

// --- 22. spawn/destroy leak gate: no orphaned Blob URLs --------------------
test("22. spawn/destroy leak gate: no orphaned Blob URLs", () => {
  const before = sources.size;
  for (let i = 0; i < 50; i++) {
    const h = defineWorker((ctx) => { ctx.on("noop", () => {}); });
    h.spawn();
    h.terminate();
    h.destroy();
  }
  assert.ok(sources.size === before, "no Blob URLs retained across 50 spawn/destroy cycles");
  const h = defineWorker(() => {}).spawn();
  assert.ok(sources.size === before, "spawned worker holds no lingering object URL (revoked on construction)");
  h.destroy();
  assert.ok(h.destroyed === true, "destroy() marks the handle destroyed");
});

// --- 23. worker error rejects in-flight calls (no hang to timeout) ---------
test("23. worker error rejects in-flight calls (no hang to timeout)", async () => {
  const h = defineWorker((ctx) => {
    ctx.on("hang", () => new Promise(() => {})); // never resolves
  }).spawn();
  const p = h.call("hang", null, { timeout: 60000 }); // long timeout; must NOT wait for it
  await tick();
  // simulate a worker load/parse/uncaught failure
  h._worker.onerror({ message: "simulated worker failure" });
  let rejected = false, msg = "";
  try { await p; } catch (e) { rejected = true; msg = e.message; }
  assert.ok(rejected && /simulated worker failure/.test(msg), "worker error rejects the pending call immediately");
  assert.ok(h._pending.size === 0, "pending map cleared after error");
  h.destroy();
});

// --- 24. render loop prefers requestAnimationFrame when available ----------
test("24. render loop prefers requestAnimationFrame when available", async () => {
  let rafCalls = 0;
  const savedRaf = globalThis.requestAnimationFrame;
  const savedCaf = globalThis.cancelAnimationFrame;
  globalThis.requestAnimationFrame = (fn) => { rafCalls++; return setTimeout(() => fn(performance.now()), 8); };
  globalThis.cancelAnimationFrame = (id) => clearTimeout(id);
  try {
    const h = defineWorker((ctx) => {
      ctx.onCanvas((canvas, ctl) => {
        ctl.frame(() => ctx.post("rf", {})); // no fps -> should take the rAF path
      });
    }).spawn();
    let drew = 0;
    h.on("rf", () => drew++);
    const fake = { width: 0, height: 0, getBoundingClientRect: () => ({ width: 10, height: 10 }), transferControlToOffscreen: () => ({ width: 0, height: 0 }) };
    const adoption = h.adoptCanvas(fake);
    await new Promise((r) => setTimeout(r, 60));
    assert.ok(rafCalls > 0, "frame() without an explicit rate uses requestAnimationFrame");
    assert.ok(drew > 0, "rAF-driven loop actually renders");
    // Pause the worker-side loop before teardown so its rAF/setTimeout chain
    // stops rescheduling and node:test's event loop can drain.
    adoption.pause();
    await new Promise((r) => setTimeout(r, 20));
    adoption.dispose(); h.destroy();
  } finally {
    globalThis.requestAnimationFrame = savedRaf;
    globalThis.cancelAnimationFrame = savedCaf;
  }
});

// --- 25. SAB mode: negotiation, seqlock publish, latest-wins --------------
test("25. SAB mode: negotiation, seqlock publish, latest-wins", { skip: !SAB_OK }, async () => {
  const stride = 8, capacity = 4;
  const [pt, ct] = pairTyped();
  const p = frameChannel(pt, { stride, capacity }, { role: "producer" });
  const c = frameChannel(ct, { stride, capacity }, { role: "consumer" });
  assert.ok(p.mode === "shared" && p.shared === true, "producer negotiates shared mode when SAB is available");
  await tick();
  assert.ok(c.mode === "shared" && c.shared === true, "consumer upgrades to shared on handshake");

  assert.ok(c.read() === null, "read() is null before the first publish");
  p.produce((f) => { f[0] = 11; f[stride] = 22; });
  const v = c.read();
  assert.ok(!!v && v[0] === 11 && v[stride] === 22, "shared publish is visible to the consumer");
  assert.ok(p.produce(() => {}) === true && p.free === p.count, "produce() never starves in shared mode");

  for (let i = 0; i < 500; i++) p.produce((f) => { f[0] = i; });
  const latest = c.read();
  assert.ok(latest[0] === 499, "consumer sees the newest frame after a burst");
  assert.ok(c.dropped > 0, "unread frames count as dropped (latest-wins)");

  const dst = new Float32Array(stride * capacity);
  p.produce((f) => { f[0] = 77; });
  assert.ok(c.readInto(dst) === true && dst[0] === 77, "readInto() takes a tear-free snapshot");
  assert.ok(typeof c.torn === "number" && c.torn >= 0, "torn counter exposed and sane");
  p.dispose(); c.dispose();
});

// --- 26. SAB mode: explicit selection + graceful fallback ------------------
test("26. SAB mode: explicit selection + graceful fallback", async () => {
  const [pt, ct] = pairTyped();
  assert.ok(frameChannel(pt, 4, { role: "producer", capacity: 4, mode: "transfer" }).mode === "transfer",
    "mode:'transfer' stays on the transferable ring even when SAB exists");
  assert.ok(await throws(() => frameChannel(pt, 4, { role: "producer", capacity: 4, mode: "nope" }), "mode"),
    "invalid mode throws");

  // A bare { send, onRaw } transport can't negotiate the handover, so shared
  // mode is unavailable and auto falls back silently.
  const [bare] = pair();
  assert.ok(frameChannel(bare, 4, { role: "producer", capacity: 4 }).mode === "transfer",
    "auto falls back to transfer on a transport without post()/on()");
  assert.ok(await throws(() => frameChannel(bare, 4, { role: "producer", capacity: 4, mode: "shared" }), "post()"),
    "explicit mode:'shared' on a bare transport throws");

  // Layout mismatch must not silently attach the wrong shared region.
  if (SAB_OK) {
    const [a, b] = pairTyped();
    const prod = frameChannel(a, { stride: 4, capacity: 8 }, { role: "producer" });
    const mism = frameChannel(b, { stride: 4, capacity: 9 }, { role: "consumer" });
    await tick();
    assert.ok(mism.mode === "transfer", "consumer ignores a handshake whose layout doesn't match");
    prod.dispose(); mism.dispose();
  }
  void ct;
});

// --- 27. W-10: fail-closed lw:fc:sab handshake ------------------------------
test("27. W-10: spoofed ArrayBuffer handshake stays on the ring; a real SharedArrayBuffer attaches", { skip: !SAB_OK }, async () => {
  const stride = 4, capacity = 4, count = 2;
  const byteLength = capacity * stride * 4;
  const meta = (sab) => ({ sab, stride, capacity, kind: "f32", count, byteLength });

  // Positive control: a real SharedArrayBuffer with a matching layout DOES
  // attach through the identical path -- proves the attach mechanism is live
  // so the negative control below isn't meaningless.
  {
    const [pt, ct] = pairTyped();
    const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode: "auto", count });
    assert.equal(cons.mode, "transfer", "consumer starts on the ring before any handshake");
    pt.post("lw:fc:sab", meta(new SharedArrayBuffer(16 + count * byteLength)));
    await tick();
    assert.equal(cons.mode, "shared", "a real SharedArrayBuffer handshake upgrades the consumer");
    assert.equal(cons.shared, true, "shared flag is true after a real attach");
    cons.dispose();
  }

  // Negative control (W-10): a spoofed plain ArrayBuffer carrying a matching
  // byteLength/count must be rejected by the `instanceof SharedArrayBuffer`
  // guard -- the consumer stays on the transferable ring.
  {
    const [pt, ct] = pairTyped();
    const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode: "auto", count });
    pt.post("lw:fc:sab", meta(new ArrayBuffer(16 + count * byteLength)));
    await tick();
    assert.equal(cons.mode, "transfer", "a spoofed plain ArrayBuffer handshake does NOT attach (W-10 fail-closed)");
    assert.equal(cons.shared, false, "shared flag stays false after a spoofed handshake");
    cons.dispose();
  }
});

// --- 28. W-06: live-view boundary --------------------------------------------
// read()'s view stays coherent for exactly count-1 further produce() calls and
// is overwritten on the count-th, at the documented default count=2 -- mirrors
// the ROADMAP W-06 reproduction (count=2: held view 100 -> 300 after 2
// publishes) in both transfer and shared mode.
test("28. W-06: live-view coherent for count-1 publishes, overwritten on the count-th", async () => {
  // Transfer mode (default transport needs no typed plane).
  {
    const count = 2;
    const [pt, ct] = pair();
    const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "transfer", count });
    const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "transfer", count });
    prod.produce((f) => { f[0] = 100; }); await tick();
    const held = cons.read();
    assert.equal(held[0], 100, "transfer: initial live view holds the first published value");
    prod.produce((f) => { f[0] = 200; }); await tick(); // count-1 = 1 further publish
    assert.equal(held[0], 100, "transfer: live view still coherent after count-1 further publishes");
    prod.produce((f) => { f[0] = 300; }); await tick(); // count-th further publish
    assert.equal(held[0], 300, "transfer: live view overwritten on the count-th further publish");
    prod.dispose(); cons.dispose();
  }

  // Shared mode: same boundary, over live shared memory.
  if (SAB_OK) {
    const count = 2;
    const [pt, ct] = pairTyped();
    const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared", count });
    const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared", count });
    await tick();
    assert.equal(cons.mode, "shared", "shared negotiation succeeded before the boundary check");
    prod.produce((f) => { f[0] = 100; });
    const held = cons.read();
    assert.equal(held[0], 100, "shared: initial live view holds the first published value");
    prod.produce((f) => { f[0] = 200; }); // count-1 = 1 further publish
    assert.equal(held[0], 100, "shared: live view still coherent after count-1 further publishes");
    prod.produce((f) => { f[0] = 300; }); // count-th further publish
    assert.equal(held[0], 300, "shared: live view overwritten on the count-th further publish");
    prod.dispose(); cons.dispose();
  }
});

// --- 29. W4: consumer telemetry (transfer) -- sentinels, per-arrival count,
// dispose-during-onFrame, duplicate dispose ----------------------------------
test("29. W4: consumer telemetry (transfer) -- sentinels, arrival count, dispose-during-onFrame", async () => {
  const [a, b] = pair();
  const prod = frameChannel(a, 4, { role: "producer", mode: "transfer", capacity: 1, count: 2 });
  let disposeSeenAt = -1;
  const cons = frameChannel(b, 4, { role: "consumer", mode: "transfer", capacity: 1, count: 2, onFrame: () => {
    // dispose-during-iteration: onFrame runs synchronously *inside* onRaw, mid-
    // delivery, after the received++ guard but before the handler returns.
    if (cons.received === 3 && disposeSeenAt === -1) { disposeSeenAt = cons.received; cons.dispose(); }
  } });

  assert.equal(cons.received, 0, "0: received sentinel before any arrival");
  assert.equal(cons.lastFrame, -1, "0: lastFrame sentinel before any arrival");
  assert.equal(typeof cons.received, "number", "received is always a number, never null/undefined");
  assert.equal(typeof cons.lastFrame, "number", "lastFrame is always a number, never null/undefined");
  assert.ok(!Number.isNaN(cons.received) && !Number.isNaN(cons.lastFrame), "getters are never NaN");

  for (let i = 0; i < 5; i++) { prod.produce((f) => { f[0] = i; }); await tick(); }

  assert.equal(disposeSeenAt, 3, "dispose() fired from inside onFrame on the 3rd arrival (N-1 of the 5-frame burst)");
  assert.equal(cons.received, 3, "received stops counting once dispose() detaches onRaw mid-delivery");
  assert.equal(cons.lastFrame, 3, "lastFrame mirrors received in transfer mode");

  // duplicate dispose
  cons.dispose(); cons.dispose();
  assert.equal(cons.received, 3, "duplicate dispose() does not reset or null out received");
  assert.equal(cons.lastFrame, 3, "duplicate dispose() does not reset or null out lastFrame");
  assert.notEqual(cons.received, null, "received is never null after dispose");
  assert.notEqual(cons.lastFrame, undefined, "lastFrame is never undefined after dispose");
});

// --- 30. W4: consumer telemetry (transfer) -- re-entrant produce() ----------
// A fill() callback that itself calls produce() again (re-entrant write into
// the same pool, before the outer produce()'s own send()/return completes).
// Every hop must still land as exactly one `received` count -- none lost,
// none double-counted -- and the pool must stay conserved (free+held=count).
test("30. W4: re-entrant produce() -- each nested write counted once, pool conserved", async () => {
  const count = 2;
  const [a, b] = pair();
  const prod = frameChannel(a, 4, { role: "producer", mode: "transfer", capacity: 1, count });
  const cons = frameChannel(b, 4, { role: "consumer", mode: "transfer", capacity: 1, count });

  let reentered = false;
  const outerOk = prod.produce((f) => {
    f[0] = 1;
    if (!reentered) {
      reentered = true;
      const innerOk = prod.produce((f2) => { f2[0] = 2; }); // re-entrant write
      assert.equal(innerOk, true, "nested produce() from inside fill() succeeds");
    }
  });
  assert.equal(outerOk, true, "outer produce() still succeeds after a nested re-entrant produce()");
  assert.equal(prod.free, 0, "pool is fully drained by the two re-entrant produces (count=2)");

  await tick();
  assert.equal(cons.received, 2, "both the outer and the re-entrant frame are each counted exactly once");
  assert.equal(cons.lastFrame, 2, "lastFrame mirrors the re-entrant-safe received count");
  const held = cons.read() !== null ? 1 : 0;
  assert.equal(prod.free + held, count, "pool conserved after a re-entrant write burst (free+held=count)");
  prod.dispose(); cons.dispose();
});

// --- 31. W4: consumer telemetry (shared) -- read-driven, not delivery-driven ---
// Documents the getter semantics that are unique to shared mode: `received`/
// `lastFrame` advance only on read(), never on arrival, and hold their sentinel
// through the async SAB handshake window (adversarial: querying getters before
// the handshake microtask has even run).
test("31. W4: consumer telemetry (shared) -- read-driven sentinels, not delivery-driven", { skip: !SAB_OK }, async () => {
  const [pt, ct] = pairTyped();
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer" });
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer" });

  // Adversarial: read the getters mid-handshake, before the SAB has attached.
  assert.equal(cons.mode, "transfer", "consumer is still on the ring before the handshake microtask runs");
  assert.equal(cons.received, 0, "0: received sentinel holds during the pre-handshake window");
  assert.equal(cons.lastFrame, -1, "-1: lastFrame sentinel holds during the pre-handshake window");

  await tick();
  assert.equal(cons.mode, "shared", "handshake completed: consumer upgraded to shared mode");
  assert.equal(cons.received, 0, "0: received sentinel unchanged immediately after the shared upgrade (no read yet)");
  assert.equal(cons.lastFrame, -1, "-1: lastFrame sentinel unchanged immediately after the shared upgrade (no read yet)");

  for (let i = 0; i < 5; i++) prod.produce((f) => { f[0] = i; }); // N=5 publishes, zero reads
  assert.equal(cons.received, 0, "arrival alone never advances received in shared mode (read-driven, not delivery-driven)");
  assert.equal(cons.lastFrame, -1, "arrival alone never advances lastFrame in shared mode");

  cons.read(); // first read: jumps directly to the current FRAMES seq, not +1
  assert.equal(cons.received, 5, "received snapshots the FRAMES seq at the first read, not an incremental delivery count");
  assert.equal(cons.lastFrame, 5, "lastFrame mirrors the FRAMES seq at the first read");

  prod.produce((f) => { f[0] = 99; });
  prod.produce((f) => { f[0] = 100; }); // two more publishes, still unread
  cons.read();
  assert.equal(cons.received, 7, "a later read jumps straight to the new FRAMES seq (skips intermediate unread publishes)");
  assert.equal(cons.lastFrame, 7, "lastFrame tracks the same read-driven snapshot");

  cons.dispose(); cons.dispose(); // duplicate dispose must not throw
  assert.equal(typeof cons.received, "number", "received stays a number after duplicate dispose in shared mode");
  assert.equal(typeof cons.lastFrame, "number", "lastFrame stays a number after duplicate dispose in shared mode");
  assert.ok(!Number.isNaN(cons.received) && !Number.isNaN(cons.lastFrame), "getters never go NaN after dispose");
  prod.dispose();
});

// --- 32-34. the fence behind readInto() (ARM) -------------------------------
// On ARM the last SEQ load may run before the plain loads of the copy, unless an
// Atomics.store stands between them. These three pin WHERE that store is, WHAT it
// writes to, and what its word costs. They cannot see a torn frame: one thread.
// test/torture/frame-tear.mjs has the two real threads.

// Synchronous typed pair: a post() is delivered before it returns.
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

// SharedArrayBuffer with every construction seen first; `instanceof` still works.
function watchSab(before) {
  return new Proxy(SharedArrayBuffer, { construct(T, args) { before(args[0]); return new T(...args); } });
}

test("32. readInto: SEQ, FRAMES, PUB, copy, a store to the consumer's own word, SEQ", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  let lane = null;
  ct.on("lw:fc:sab", (m) => { lane = m.sab; });
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
  assert.equal(cons.mode, "shared", "attached over the synchronous pair");
  assert.ok(lane instanceof SharedArrayBuffer, "the test holds the lane's own buffer");
  assert.equal(prod.produce((f) => { f.fill(7); }), true);

  const WORD = ["SEQ", "PUB", "FRAMES", "reserved"];
  const where = (ta, i) => (ta.buffer === lane ? "lane " + WORD[i] : "own word at byte " + (ta.byteOffset + 4 * i));
  const log = [];
  const dst = new Float32Array(4);
  dst.set = function (src) {
    log.push("copy from " + (src.buffer === lane ? "lane" : "elsewhere"));
    Float32Array.prototype.set.call(this, src);
  };
  const names = Object.getOwnPropertyNames(Atomics).filter((k) => typeof Atomics[k] === "function");
  const saved = new Map(names.map((k) => [k, Atomics[k]]));
  let ok;
  try {
    for (const k of names) {
      Atomics[k] = function (ta, i, ...rest) { log.push(k + " " + where(ta, i)); return saved.get(k)(ta, i, ...rest); };
    }
    ok = cons.readInto(dst);
  } finally {
    for (const k of names) Atomics[k] = saved.get(k);
  }
  assert.equal(ok, true);
  assert.deepEqual([...dst], [7, 7, 7, 7]);
  assert.deepEqual(log, ["load lane SEQ", "load lane FRAMES", "load lane PUB", "copy from lane", "store own word at byte 128", "load lane SEQ"]);
  prod.dispose(); cons.dispose();
});

test("33. readInto: one 256-byte SharedArrayBuffer per attach, none per read", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  prod.produce((f) => { f.fill(3); });
  const dst = new Float32Array(4);
  const Native = globalThis.SharedArrayBuffer;
  const sizes = [], cons = [];
  let good = 0, perAttach;
  try {
    globalThis.SharedArrayBuffer = watchSab((n) => { sizes.push(n); });
    for (let k = 0; k < 3; k++) cons.push(frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" }));
    perAttach = sizes.slice();
    for (let i = 0; i < 100000; i++) if (cons[0].readInto(dst)) good++;
  } finally {
    globalThis.SharedArrayBuffer = Native;
  }
  assert.deepEqual(cons.map((c) => c.mode), ["shared", "shared", "shared"]);
  // The later hellos are answered to the attached consumers too: they ignore the copy.
  assert.deepEqual(perAttach, [256, 256, 256], "one per attach, and none for a repeated offer");
  assert.equal(good, 100000);
  assert.equal(sizes.length - perAttach.length, 0, "readInto() allocated SharedArrayBuffers");
  prod.dispose(); for (const c of cons) c.dispose();
});

test("34. attach: if the consumer's own word cannot be allocated, it stays on the ring", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "auto" });
  const meta = { sab: new SharedArrayBuffer(16 + cons.count * 16), stride: 4, capacity: 1, kind: "f32", count: cons.count, byteLength: 16 };
  const dst = new Float32Array(4);
  const Native = globalThis.SharedArrayBuffer;
  const boom = new RangeError("no shared memory left");
  try {
    globalThis.SharedArrayBuffer = watchSab(() => { throw boom; });
    assert.throws(() => pt.post("lw:fc:sab", meta), (e) => e === boom, "the allocation ran and its error came out");
  } finally {
    globalThis.SharedArrayBuffer = Native;
  }
  assert.equal(cons.mode, "transfer", "a failed attach left the consumer half shared");
  pt.send(new Float32Array([5, 6, 7, 8]).buffer);
  assert.deepEqual([...cons.read()], [5, 6, 7, 8], "the ring still delivers");
  assert.equal(cons.readInto(dst), true);
  assert.deepEqual([...dst], [5, 6, 7, 8]);

  pt.post("lw:fc:sab", meta);
  assert.equal(cons.mode, "shared", "a re-sent offer attaches");
  const hdr = new Int32Array(meta.sab, 0, 4);
  new Float32Array(meta.sab, 16 + 16, 4).fill(9);
  hdr[0] = 2; hdr[1] = 1; hdr[2] = 1;
  assert.equal(cons.readInto(dst), true);
  assert.deepEqual([...dst], [9, 9, 9, 9]);
  cons.dispose();
});

// ===========================================================================
// P3: scratch release on a throwing postMessage, async post() rejections, a failed
// start, the Blob URL on a throwing constructor, onError, the frameChannel consumer.
// Expected values come from the plan's ASSERTIONS (A1..A13), not from a run.
// "guard" = also passes on the pre-P3 engine; its teeth are a control build.
// ===========================================================================
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

// A second loopback Worker mock with the knobs these tests need: a constructor that throws, a
// worker that fails to start (a plain Event, like Chromium), synchronous delivery (a reply inside
// postMessage), a wire log, a peek hook appended to the worker source. Installed per test only.
const M3 = { ctorThrow: null, fail: false, sync: false, peek: "" };
class P3Worker {
  constructor(url) {
    if (M3.ctorThrow) throw M3.ctorThrow;
    this.wire = []; this.dead = false; this.onmessage = this.onerror = this.onmessageerror = null;
    if (M3.fail) { this.self = { onmessage: null }; queueMicrotask(() => { if (this.onerror) this.onerror(new Event("error")); }); return; }
    this.self = {
      closed: false, onmessage: null, close: () => { this.self.closed = true; },
      postMessage: (d, t) => {
        const c = structuredClone(d, { transfer: t || [] });
        if (M3.sync) { if (this.onmessage) this.onmessage({ data: c }); }
        else queueMicrotask(() => { if (this.onmessage) this.onmessage({ data: c }); });
      }
    };
    new Function("self", sources.get(url) + M3.peek)(this.self);
  }
  postMessage(d, t) {
    const c = structuredClone(d, { transfer: t || [] }); this.wire.push(c);
    const go = () => { if (!this.dead && this.self.onmessage) this.self.onmessage({ data: c }); };
    if (M3.sync) go(); else queueMicrotask(go);
  }
  terminate() { this.dead = true; }
}
async function withMock(f) {
  const W0 = globalThis.Worker; globalThis.Worker = P3Worker;
  try { return await f(); }
  finally { globalThis.Worker = W0; M3.ctorThrow = null; M3.fail = false; M3.sync = false; M3.peek = ""; }
}
const delay = (ms) => new Promise((r) => setTimeout(r, ms));
// Outcome of a promise as a string; "HANG" after ms (a fail path only, never a pass condition).
const outcome = (p, ms = 80) => Promise.race([
  p.then((v) => "ok " + (typeof v === "object" ? JSON.stringify(v) : String(v)), (e) => "REJ " + (e && e.message)),
  delay(ms).then(() => "HANG")
]);
const echoFn = (ctx) => { ctx.on("echo", (d) => d); };
const mkEcho = (opts) => defineWorker(echoFn, opts);
const timersAlive = () => process.getActiveResourcesInfo().filter((n) => n === "Timeout").length;

const HERE = dirname(fileURLToPath(import.meta.url));
const CHILD = join(HERE, "handle-child.mjs");
const ENGINE = join(HERE, "..", "Worker.js");
function runChild(nodeArgs, mode, extra, timeout) {
  return new Promise((res) => {
    execFile(process.execPath, [...nodeArgs, CHILD, mode, ENGINE, ...extra],
      { timeout, killSignal: "SIGKILL", maxBuffer: 1 << 20 }, (err, stdout, stderr) => {
        res({ killed: !!(err && err.killed), code: err ? (err.code === undefined ? null : err.code) : 0, stdout, stderr });
      });
  });
}

// --- A1 (P3-1): a throwing postMessage releases the scratch ----------------
test("A1. post() / call() / send(): a throwing getter or postMessage leaves no payload, entry or buffer behind", async () => {
  await withMock(async () => {
    const boom = new Error("boom"), bad = () => ({ get x() { throw boom; } });
    const h = mkEcho().spawn();
    assert.throws(() => h.post("echo", bad()), (e) => e === boom, "post() throws the getter's own error");
    assert.equal(h._tx.d, null, "post(): payload released");
    let r; await h.call("echo", bad()).catch((e) => { r = e; });
    assert.equal(r, boom, "call() rejects with the same object");
    assert.equal(h._tx.d, null, "call(): payload released");
    assert.equal(h._pending.size, 0, "call(): pending entry deleted");
    const w = h._worker, pm = w.postMessage; w.postMessage = () => { throw boom; };
    assert.throws(() => h.send(new ArrayBuffer(8)), (e) => e === boom, "send() throws the same error");
    assert.equal(h._t1[0], null, "send(): transfer slot released");
    w.postMessage = pm; h.destroy();
  });
});

test("A1b. call() with a payload that cannot be cloned: DataCloneError, entry deleted, its timer cleared", async () => {
  await withMock(async () => {
    const h = mkEcho().spawn();
    const t0 = timersAlive();
    let name = "";
    await h.call("echo", () => 1, { timeout: 60000 }).catch((e) => { name = e.name; });
    assert.equal(name, "DataCloneError");
    assert.equal(h._pending.size, 0);
    assert.equal(h._tx.d, null);
    assert.equal(timersAlive(), t0, "the 60 s timeout timer of the failed call is cleared");
    h.destroy();
  });
});

// --- A2 (P3-1, real thread): the failed call leaves no timer, the process ends by itself -------
test("A2. real thread: a failing call() with timeout 60000 rejects DataCloneError and the process exits by itself", async () => {
  // The child never calls terminate() / destroy() before its verdict: they would hide the leak.
  // A leaked 60 s timer keeps it alive; the parent kills it at 10 s and that is the failure.
  const r = await runChild([], "exit", [], 10000);
  assert.equal(r.killed, false, "the child had to be killed at 10 s: a timer is still alive. stderr: " + r.stderr);
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.stdout.trim(), "DataCloneError pending 0");
});

// --- A3 (guard): a reply inside postMessage ---------------------------------
test("A3. call(): a reply that arrives inside postMessage resolves, pending 0 (guard)", async () => {
  await withMock(async () => {
    M3.sync = true;
    const h = mkEcho().spawn();
    const p = h.call("echo", 7);
    M3.sync = false;
    assert.equal(await outcome(p), "ok 7");
    assert.equal(h._pending.size, 0);
    h.destroy();
  });
});

// --- A4 (guard): nested post from a payload getter -------------------------
test("A4. a getter that posts: the inner message is whole, then the outer; call() keeps its id (guard)", async () => {
  await withMock(async () => {
    const h = mkEcho().spawn(), w = h._worker;
    h.post("echo", { get x() { h.post("echo", "inner"); return 1; } });
    assert.deepEqual(w.wire, [{ t: "echo", i: 0, d: "inner" }, { t: "echo", i: 0, d: { x: 1 } }]);
    w.wire.length = 0;
    const id = h._nextId;
    const p = h.call("echo", { get x() { h.post("echo", "inner"); return 1; } });
    assert.deepEqual(w.wire, [{ t: "echo", i: 0, d: "inner" }, { t: "echo", i: id, d: { x: 1 } }]);
    assert.equal(await outcome(p), 'ok {"x":1}');
    h.destroy();
  });
});

// --- A5 (P3-1, worker half): scratch after a throwing __post / __send / __reply / __replyErr -----
async function peeked(f) {
  await withMock(async () => {
    M3.peek = "\n;self.__p = { post: __post, send: __send, reply: __reply, replyErr: __replyErr, tx: __tx, rp: __rp, ep: __ep, t1: __t1 };";
    const h = mkEcho().spawn(); const s = h._worker.self;
    try { await f(s.__p, s); } finally { h.destroy(); }
  });
}
test("A5a. worker __post: a throwing postMessage leaves no payload in the scratch envelope", () => peeked((p) => {
  assert.throws(() => p.post("x", () => 1));
  assert.equal(p.tx.d, null);
}));
test("A5b. worker __send: a throwing postMessage leaves no buffer in the transfer slot", () => peeked((p, s) => {
  s.postMessage = () => { throw new Error("x"); };
  assert.throws(() => p.send(new ArrayBuffer(8)));
  assert.equal(p.t1[0], null);
}));
test("A5c. worker __reply: a throwing postMessage leaves no reply data behind", () => peeked((p, s) => {
  assert.throws(() => p.reply(1, () => 1));
  assert.equal(p.rp.d, null);
  s.postMessage = () => { throw new Error("x"); };
  const ab = new ArrayBuffer(8);
  assert.throws(() => p.reply(1, ab), /^Error: x$/);
  assert.equal(p.rp.d, null);
  assert.throws(() => p.reply(1, ab, [ab]), /^Error: x$/);
  assert.equal(p.rp.d, null);
  assert.equal(p.t1[0], null);
}));
test("A5d. worker __replyErr: a throwing postMessage leaves no error object behind", () => peeked((p, s) => {
  s.postMessage = () => { throw new Error("x"); };
  assert.throws(() => p.replyErr(1, new Error("gone")), /^Error: x$/);
  assert.equal(p.ep.e, null);
}));

// --- A6 (P3-3): an async post() handler that rejects ------------------------
test("A6. async post() handlers: a rejection sends one error message and stays an unhandledRejection", async () => {
  const r = await runChild(["--unhandled-rejections=none"], "reject", [], 20000);
  assert.equal(r.code, 0, r.stderr);
  const c = JSON.parse(r.stdout);
  assert.deepEqual(c.rej.errors, ["R"], "a rejection: one error message with its message");
  assert.equal(c.rej.unhandled.length, 1, "a rejection: the worker still gets one unhandledRejection");
  assert.deepEqual(c.res.errors, [], "a resolved promise: no error");
  assert.equal(c.res.unhandled.length, 0);
  assert.deepEqual([c.thenable.errors, c.thenable.handler, c.thenable.then], [[], 1, 0], "a thenable: handler ran once, its then() never called");
  assert.deepEqual(c.sync.errors, ["S"], "a synchronous throw: one error");
  assert.equal(c.sync.unhandled.length, 0);
  assert.equal(c.lazy.then, 0, "a Promise subclass with its own then(): then() is not called (guard)");
  assert.deepEqual(c.lazy.errors, []);
  assert.deepEqual([c.handled.errors, c.handled.unhandled.length], [["H"], 1], "a returned promise the handler had caught: one error, one unhandledRejection");
  assert.deepEqual([c.getter.errors, c.getter.unhandled], [["[object Object]"], ["SAME"]], "a rejection whose message getter throws: one error, its String(); the unhandledRejection reason is the rejected object itself (guard)");
});

// --- A7 (P3-4): a failed start (a plain Event with no message) --------------
function spawnMaybeFailing(h, fail) { M3.fail = fail; try { h.spawn(); } finally { M3.fail = false; } return h; }
const call7 = (h) => outcome(h.call("echo", 7, { timeout: 60 }), 200);
test("A7a. a call() after a failed start rejects at once", async () => {
  await withMock(async () => {
    const h = spawnMaybeFailing(mkEcho(), true);
    const early = call7(h); await delay(0);
    assert.equal(await early, "REJ lite-worker: worker error");
    assert.match(await call7(h), /^REJ .*failed to start/);
    h.destroy();
  });
});
test("A7b. an uncaught error with a message does not condemn a live worker (guard)", async () => {
  await withMock(async () => {
    const h = spawnMaybeFailing(mkEcho(), false);
    h._worker.onerror(Object.assign(new Event("error"), { message: "U raw" }));
    assert.equal(await call7(h), "ok 7");
    h.destroy();
  });
});
test("A7c. messageerror does not condemn a live worker (guard)", async () => {
  await withMock(async () => {
    const h = spawnMaybeFailing(mkEcho(), false);
    h._worker.onmessageerror(new Event("messageerror"));
    assert.equal(await call7(h), "ok 7");
    h.destroy();
  });
});
test("A7d. terminate() + spawn() clears the failed-start state (guard)", async () => {
  await withMock(async () => {
    const h = spawnMaybeFailing(mkEcho(), true); await delay(0);
    h.terminate(); spawnMaybeFailing(h, false);
    assert.equal(await call7(h), "ok 7");
    h.destroy();
  });
});
test("A7e. a message from the worker clears the failed-start state (guard)", async () => {
  await withMock(async () => {
    const h = spawnMaybeFailing(mkEcho(), false);
    h._worker.onerror(new Event("error")); h.post("none", 1);
    h._worker.postMessage({ t: "none", i: 99, d: null }); await delay(0);
    assert.equal(await call7(h), "ok 7");
    h.destroy();
  });
});
test("A7f. a call() made inside onError after a failed start is refused as such", async () => {
  await withMock(async () => {
    let h, p = null;
    h = mkEcho({ onError: () => { p = call7(h); } });
    spawnMaybeFailing(h, true); await delay(0);
    assert.match(await p, /^REJ .*failed to start/);
    h.destroy();
  });
});

// --- A8 (P3-5): a constructor that throws ------------------------------------
test("A8. spawn(): a throwing Worker constructor keeps its error, leaks no Blob URL, and spawn() can be retried", async () => {
  await withMock(async () => {
    const h = mkEcho(), e0 = new Error("CSP"), u0 = sources.size;
    M3.ctorThrow = e0;
    try { assert.throws(() => h.spawn(), (e) => e === e0); } finally { M3.ctorThrow = null; }
    assert.equal(sources.size - u0, 0, "live Blob URLs");
    assert.equal(h.spawned, false);
    h.spawn();
    assert.equal(await outcome(h.call("echo", 3)), "ok 3");
    h.destroy();
  });
});

// --- A9 (P3-2): a reply that cannot be cloned --------------------------------
test("A9. a handler that returns a function: call() rejects with DataCloneError, not a timeout", async () => {
  await withMock(async () => {
    const h = defineWorker((ctx) => { ctx.on("f", () => () => 1); }).spawn();
    let name = "none";
    await Promise.race([h.call("f", null, { timeout: 150 }).catch((e) => { name = e.name; }), delay(300)]);
    assert.equal(name, "DataCloneError");
    h.destroy();
  });
});

test("A9b. real thread: a reply that cannot be cloned rejects its call(), and the worker goes on (LEDGER F10)", async () => {
  const r = await runChild([], "reply", [], 20000);
  assert.equal(r.code, 0, r.stderr);
  assert.equal(r.stdout.trim(), "DataCloneError | next call 2");
});
test("A9c. reply() with a value that cannot be cloned does not throw into the handler; the call() rejects", async () => {
  await withMock(async () => {
    const h = defineWorker((ctx) => { ctx.on("f", (d, reply) => { let s = "returned"; try { reply(() => 1); } catch (e) { s = "threw"; } ctx.post("saw", s); }); }).spawn();
    let saw = "none", name = "none"; h.on("saw", (d) => { saw = d; });
    await Promise.race([h.call("f", null, { timeout: 150 }).catch((e) => { name = e.name; }), delay(300)]);
    await delay(0);
    assert.equal(name, "DataCloneError"); assert.equal(saw, "returned");
    h.destroy();
  });
});

// --- A10 (P3-6): _onErr, law 8 -------------------------------------------------
const fire = (w, m) => w.onerror({ type: "error", message: m, error: new Error(m) });
test("A10a. onError: terminate + spawn + call: the new call is answered", async () => {
  await withMock(async () => {
    let p, h;
    h = mkEcho({ onError: () => { h.terminate(); h.spawn(); p = h.call("echo", 5); } }).spawn();
    fire(h._worker, "U");
    assert.equal(await outcome(p), "ok 5");
    h.destroy();
  });
});
test("A10b. onError that throws: its error comes out, the pending call is rejected, pending 0", async () => {
  await withMock(async () => {
    const X = new Error("X");
    const h = defineWorker((ctx) => { ctx.on("hang", () => {}); }, { onError: () => { throw X; } }).spawn();
    const p = outcome(h.call("hang"));
    try {
      assert.throws(() => fire(h._worker, "U"), (e) => e === X);
      assert.equal(h._pending.size, 0, "pending");
      assert.equal(await p, "REJ U");
    } finally { h.destroy(); }
  });
});
test("A10d. an on('error') listener that throws: its error comes out, the pending call is rejected, pending 0", async () => {
  await withMock(async () => {
    const X = new Error("X");
    const h = defineWorker((ctx) => { ctx.on("hang", () => {}); }).spawn(); h.on("error", () => { throw X; });
    const p = outcome(h.call("hang"));
    try {
      assert.throws(() => fire(h._worker, "U"), (e) => e === X);
      assert.equal(h._pending.size, 0, "pending");
      assert.equal(await p, "REJ U");
    } finally { h.destroy(); }
  });
});
test("A10c. onError that only terminates: the pending call sees 'worker terminated' (guard)", async () => {
  await withMock(async () => {
    let h;
    h = defineWorker((ctx) => { ctx.on("hang", () => {}); }, { onError: () => h.terminate() }).spawn();
    const p = outcome(h.call("hang"));
    fire(h._worker, "U");
    assert.equal(await p, "REJ lite-worker: worker terminated");
    h.destroy();
  });
});

// --- A11 (P3-7): the frameChannel consumer ----------------------------------
// A transport stub: on(type) / onRaw(fn) hand back off() functions that log their name and may throw.
function fcStub(o = {}) {
  const t = {
    ons: {}, offs: [], raw: null,
    on(k, f) { t.ons[k] = f; return () => { t.offs.push("sab"); if (o.sab) throw o.sab; }; },
    onRaw(f) { t.raw = f; return () => { t.offs.push("raw"); if (o.raw) throw o.raw; }; },
    post() {}, send() {}
  };
  return t;
}
const FC_BL = 32;
const fcOffer = (size) => ({ sab: new SharedArrayBuffer(size), byteLength: FC_BL, count: 2 });
const fcMake = (t) => frameChannel(t, { bytes: FC_BL }, { role: "consumer", count: 2 });
test("A11a. consumer offered a SharedArrayBuffer that is too short: RangeError, stays on the ring, a good offer attaches", { skip: !SAB_OK }, () => {
  const t = fcStub(), c = fcMake(t);
  for (const size of [8, 16, 16 + FC_BL]) { // the real need is 16 + 2 * 32 = 80
    assert.throws(() => t.ons["lw:fc:sab"](fcOffer(size)), RangeError, "size " + size);
    assert.equal(c.mode, "transfer", "mode at size " + size);
  }
  t.raw(new Uint8Array(FC_BL).fill(9).buffer);
  const d = new Uint8Array(FC_BL);
  assert.equal(c.readInto(d), true); assert.equal(d[3], 9, "the ring delivers");
  assert.deepEqual(t.offs, []);
  t.ons["lw:fc:sab"](fcOffer(16 + 2 * FC_BL));
  assert.equal(c.mode, "shared"); assert.deepEqual(t.offs, ["raw"]);
  c.dispose(); assert.deepEqual(t.offs, ["raw", "sab"]);
});
test("A11b. consumer dispose() with a throwing off(): its error comes out, the second off() ran once, mode transfer", { skip: !SAB_OK }, () => {
  const E1 = new Error("off1"), t = fcStub({ raw: E1 }), c = fcMake(t);
  t.raw(new ArrayBuffer(FC_BL));
  assert.throws(() => c.dispose(), (e) => e === E1);
  assert.deepEqual(t.offs, ["raw", "sab"]);
  assert.equal(c.mode, "transfer");
  assert.equal(c.read(), null);
  c.dispose(); assert.deepEqual(t.offs, ["raw", "sab"], "a second dispose() runs nothing");
});
test("A11d. consumer dispose() in shared mode with a throwing off(): its error comes out, the SharedArrayBuffer is released", { skip: !SAB_OK }, () => {
  const E1 = new Error("off1"), t = fcStub({ sab: E1 }), c = fcMake(t);
  t.ons["lw:fc:sab"](fcOffer(16 + 2 * FC_BL));
  assert.equal(c.mode, "shared");
  assert.throws(() => c.dispose(), (e) => e === E1);
  assert.equal(c.mode, "transfer");
  assert.equal(c.read(), null);
});
test("A11c. a raw off() that throws at the attach: its error comes out, mode shared, dispose() throws nothing, raw off() ran once in all", { skip: !SAB_OK }, () => {
  const E1 = new Error("off1"), t = fcStub({ raw: E1 }), c = fcMake(t);
  assert.throws(() => t.ons["lw:fc:sab"](fcOffer(16 + 2 * FC_BL)), (e) => e === E1);
  assert.equal(c.mode, "shared");
  assert.equal(c.read(), null);
  c.dispose();
  assert.deepEqual(t.offs, ["raw", "sab"], "raw off() once");
});

// --- A12 (P3-1, the hot paths): the GC budget -------------------------------
const gcCounts = (n) => ["post", "send", "ctxSend"].map((k) => k + "=" + JSON.stringify(n[k])).join(" ");
async function allocRun(control) {
  const r = await runChild(["--expose-gc"], "alloc", control ? [control] : [], 180000);
  assert.equal(r.killed, false, "child killed");
  assert.equal(r.code, 0, (r.stdout + r.stderr).trim());
  return JSON.parse(r.stdout);
}
test("A12. GC budget: 4,000,000 each of post(), send(), worker ctx.send(): minor 0, major 0, other 0 (guard)", async () => {
  // ctx.post() allocates today (`transfer || []`): it has no gate.
  const n = await allocRun(null);
  for (const k of ["post", "send", "ctxSend"]) assert.deepEqual(n[k], { minor: 0, major: 0, other: 0 }, gcCounts(n));
});
// Must-fail controls: the budget has teeth only if the same window sees an allocation.
test("A12 control: a fresh envelope per post() is seen by the post() window (minor >= 3)", async () => {
  const n = await allocRun("freshPost");
  assert.ok(n.post.minor >= 3, gcCounts(n));
});
test("A12 control: a fresh [ab] per send() is seen by the send() window (minor >= 3)", async () => {
  const n = await allocRun("freshSend");
  assert.ok(n.send.minor >= 3, gcCounts(n));
});
test("A12 control: a fresh [ab] in __xfer is seen by the ctx.send() window (minor >= 3)", async () => {
  const n = await allocRun("freshXfer");
  assert.ok(n.ctxSend.minor >= 3, gcCounts(n));
});

// --- A13 (P3-1): retention of failing calls -----------------------------------
test("A13. 4,096 failing call()s with timeout 60000: no pending entry, no payload alive after three settles", async () => {
  // A forced GC without --expose-gc: the same flag, switched on at run time.
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc");
  const settle = () => { gc(); return delay(50); };
  const h = defineWorker(() => {});
  h._worker = { postMessage(m) { structuredClone(m); }, terminate() {} }; // a payload with a function cannot be cloned
  const refs = [];
  // In a function of its own: on Node 22 the suspended async frame keeps the last `p` of a loop body alive.
  const one = () => { const p = { f() {} }; refs.push(new WeakRef(p)); return h.call("x", p, { timeout: 60000 }).catch(() => {}); };
  try {
    for (let i = 0; i < 4096; i++) await one();
    await settle(); await settle(); await settle();
    let live = 0; for (const r of refs) if (r.deref() !== undefined) live++;
    assert.equal(h._pending.size, 0, "pending entries");
    assert.equal(live, 0, "payloads still alive");
  } finally { h.terminate(); } // clears the leaked timers of a failing build; after the verdict
});

// ===========================================================================
// U1 (replies): R1 an undefined reply only when every handler finished, R2 a reply without a
// transfer list is copied, R3 a view over a SharedArrayBuffer is posted with no transfer list,
// R4 a thrown value that cannot be printed or cloned still answers the call.
// Expected values come from the U1 SPEC assertions (U1-a .. U1-o), not from a run. Where an
// expected text is "today's text" it is hand-derived from the old __replyErr:
//   name = (err && err.name) || "Error"; message = (err && err.message) || String(err).
// "guard" = also passes on the frozen base 1e3403c5.
// ===========================================================================
import { Worker as U1NodeWorker } from "node:worker_threads";

// P3Worker plus: a log of what the worker posts (clones, `out`), and an exception that leaves the
// worker's onmessage reaches the page as an "error" event (like a browser), also recorded in `thrown`.
class U1Worker extends P3Worker {
  constructor(url) {
    super(url);
    this.out = []; this.thrown = [];
    const pm = this.self.postMessage;
    this.self.postMessage = (d, t) => {
      let c = null; try { c = structuredClone(d); } catch (e) { c = null; }
      pm(d, t);
      if (c) this.out.push(c);
    };
  }
  postMessage(d, t) {
    const c = structuredClone(d, { transfer: t || [] });
    queueMicrotask(() => {
      if (this.dead || !this.self.onmessage) return;
      try { this.self.onmessage({ data: c }); }
      catch (e) {
        this.thrown.push(e);
        if (this.onerror) this.onerror({ type: "error", message: e && e.message, error: e });
      }
    });
  }
}
// A real thread (node:worker_threads) running the serialized runtime; honours transfer lists.
class U1Thread {
  constructor(url) {
    this.onmessage = this.onerror = this.onmessageerror = null;
    this.n = new U1NodeWorker(join(HERE, "torture", "thread-entry.mjs"), { workerData: { source: sources.get(url) } });
    this.n.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
    this.n.on("error", (e) => { if (this.onerror) this.onerror({ type: "error", message: e && e.message, error: e }); });
  }
  postMessage(d, t) { this.n.postMessage(d, t); }
  terminate() { this.n.terminate(); }
}
const u1with = (W, f) => withMock(async () => { globalThis.Worker = W; return f(); });
const u1spawn = (fn, opts) => defineWorker(fn, opts).spawn();
// Settle text of a promise: 'ok <json>' | 'REJ <message>' | 'HANG' after ms (a failure path, or a short
// "still pending" probe). The timer is cleared on settle.
const u1out = (p, ms = 1000) => new Promise((res) => {
  const t = setTimeout(() => res("HANG"), ms);
  p.then((v) => { clearTimeout(t); res(v === undefined ? "ok undefined" : "ok " + JSON.stringify(v)); },
    (e) => { clearTimeout(t); res("REJ " + (e && e.message)); });
});
// The value of a promise, or a rejection "U1 HANG" after ms (so an old engine fails instead of hanging).
const u1bound = (p, ms, what) => new Promise((res, rej) => {
  const t = setTimeout(() => rej(new Error("U1 HANG after " + ms + " ms: " + what)), ms);
  p.then((v) => { clearTimeout(t); res(v); }, (e) => { clearTimeout(t); rej(e); });
});
const u1replies = (w) => w.out.filter((m) => m.t === undefined && m.i !== undefined).length;
// Swallow unhandled rejections for the duration (the old engine throws out of a then() callback),
// so the verdict is the assertion, not a failure of an unrelated test.
async function u1quiet(f) {
  const saved = process.listeners("unhandledRejection");
  process.removeAllListeners("unhandledRejection");
  const seen = []; process.on("unhandledRejection", (r) => { seen.push(r); });
  try { return await f(seen); }
  finally {
    await delay(30); // the rejection is reported after the microtask drain
    process.removeAllListeners("unhandledRejection");
    for (const l of saved) process.on("unhandledRejection", l);
  }
}

// One worker body for U1-a .. U1-i. Handlers are self-contained (the body is serialized).
const U1_FN = (ctx) => {
  const logS = () => { globalThis.__u1n = (globalThis.__u1n | 0) + 1; };
  const logA = async () => { globalThis.__u1n = (globalThis.__u1n | 0) + 1; };
  const slow = () => new Promise((r) => setTimeout(() => r("v"), 20));
  const keep = (d, reply) => { setTimeout(() => reply("late"), 20); };
  const thrS = () => { throw new Error("E"); };
  const thrA = async () => { throw new Error("E"); };
  const two = (t, a, b) => { ctx.on(t, a); ctx.on(t, b); };
  const L = { S: logS, A: logA }, T = { S: thrS, A: thrA };
  // a: nothing returned
  ctx.on("a1", async () => {});
  ctx.on("a2", () => {});
  ctx.on("a3", () => undefined);
  ctx.on("fx", () => { const v = new Uint8Array(globalThis.__u1x); ctx.send(v); return globalThis.__u1x.byteLength; });
  ctx.on("a4", (d) => {}); ctx.on("a5", async (d) => {});
  // b: a declared reply
  ctx.on("b1", async (d, reply) => { await new Promise((r) => setTimeout(r, 20)); reply(42); });
  ctx.on("b2", (d, reply) => {});
  ctx.on("b3", async (d, reply) => {});
  for (const k of "SA") {
    two("c" + k + "1", L[k], slow); two("c" + k + "2", slow, L[k]);
    two("d" + k + "1", L[k], keep); two("d" + k + "2", keep, L[k]);
    for (const m of "SA") { two("e" + k + m + "1", L[k], T[m]); two("e" + k + m + "2", T[m], L[k]); }
  }
  // f: two loggers, the second one finishes 30 ms later
  const fastA = async () => {};
  const slowU = () => new Promise((r) => setTimeout(() => { globalThis.__u1f = 1; r(); }, 30));
  two("f1", fastA, slowU); two("f2", slowU, fastA); two("f3", logS, slowU);
  // g: the handler set changes during the call
  const off1 = ctx.on("g1", () => { off1(); }); ctx.on("g1", logS);
  ctx.on("g2", () => { ctx.on("g2", () => {}); });
  const second = () => {};
  ctx.on("g3", () => { ctx.off("g3", second); }); ctx.on("g3", second);
  const off4 = ctx.on("g4", async () => { off4(); }); ctx.on("g4", logA);
  // h: a thenable that calls its resolve callback twice
  const dbl = () => ({ then(res) { res(); res(); } });
  two("h1", dbl, slow); two("h2", slow, dbl); ctx.on("h3", dbl);
  ctx.on("i1", () => "v"); ctx.on("i1", () => new Promise(() => {}));   // a value does not wait for the others
  ctx.on("i2", (d, reply) => { reply("v"); throw new Error("E"); });
};
const U1_ALL = [ // [type, expected settle text]: every case of U1-a .. U1-h, and two of its own
  ["a1", "ok undefined"], ["a2", "ok undefined"], ["a3", "ok undefined"], ["b1", "ok 42"],
  ["f1", "ok undefined"], ["f2", "ok undefined"], ["f3", "ok undefined"],
  ["g1", "ok undefined"], ["g2", "ok undefined"], ["g3", "ok undefined"], ["g4", "ok undefined"],
  ["h1", 'ok "v"'], ["h2", 'ok "v"'], ["h3", "ok undefined"],
  ["a4", "ok undefined"], ["a5", "ok undefined"], ["i1", 'ok "v"'], ["i2", 'ok "v"']
];
for (const k of "SA") for (const o of "12") {
  U1_ALL.push(["c" + k + o, 'ok "v"'], ["d" + k + o, 'ok "late"']);
  for (const m of "SA") U1_ALL.push(["e" + k + m + o, "REJ E"]);
}

test("U1-a. a call() whose handler finished with no value resolves undefined (async, sync, return undefined)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    const got = await Promise.all(["a1", "a2", "a3", "a4", "a5"].map((t) => u1out(h.call(t))));
    assert.deepEqual(got, Array(5).fill("ok undefined"));
  } finally { h.destroy(); }
}));

test("U1-b. (d, reply) handler: its late reply() wins (guard); one that never replies stays pending (guard)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    assert.equal(await u1out(h.call("b1")), "ok 42");
    // 60 ms of waiting: three times the 20 ms the replying handler needs; both calls must still be pending.
    assert.deepEqual(await Promise.all([u1out(h.call("b2"), 60), u1out(h.call("b3"), 60)]), ["HANG", "HANG"]);
  } finally { h.destroy(); }
}));

test("U1-c. a logging handler beside one that returns a value 20 ms later, both orders: the value (guard on base)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    const types = ["cS1", "cS2", "cA1", "cA2"];
    assert.deepEqual(await Promise.all(types.map((t) => u1out(h.call(t)))), types.map(() => 'ok "v"'));
  } finally { h.destroy(); }
}));

test("U1-d. a logging handler beside one that keeps reply for later, both orders: the late value (guard)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    const types = ["dS1", "dS2", "dA1", "dA2"];
    assert.deepEqual(await Promise.all(types.map((t) => u1out(h.call(t)))), types.map(() => 'ok "late"'));
  } finally { h.destroy(); }
}));

test("U1-e. a logging handler beside one that throws (sync / async, both orders): rejects with that error (guard)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    const types = []; for (const k of "SA") for (const m of "SA") for (const o of "12") types.push("e" + k + m + o);
    assert.deepEqual(await Promise.all(types.map((t) => u1out(h.call(t)))), types.map(() => "REJ E"));
  } finally { h.destroy(); }
}));

test("U1-f. two logging handlers: resolves undefined, not before the slower one (30 ms) has finished", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    for (const t of ["f1", "f2", "f3"]) {
      globalThis.__u1f = 0;
      let seen = -1;
      const r = await u1out(h.call(t).then((v) => { seen = globalThis.__u1f; return v; }));
      assert.equal(r, "ok undefined", t);
      assert.equal(seen, 1, t + ": the slower handler had not finished when the call resolved");
    }
  } finally { h.destroy(); }
}));

test("U1-g. a handler that unsubscribes itself / adds / removes a handler during the call: undefined, exactly one reply message", async () => {
  for (const t of ["g1", "g2", "g3", "g4"]) {
    await u1with(U1Worker, async () => {
      const h = u1spawn(U1_FN), w = h._worker;
      try {
        assert.equal(await u1out(h.call(t)), "ok undefined", t);
        await delay(30); // a second reply would have been posted by now
        assert.equal(u1replies(w), 1, t + ": reply envelopes posted");
      } finally { h.destroy(); }
    });
  }
});

test("U1-h. a thenable calling resolve twice beside a value 20 ms later: the value (guard on base); alone: undefined, one reply", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    assert.equal(await u1out(h.call("h1")), 'ok "v"');
    assert.equal(await u1out(h.call("h2")), 'ok "v"');
  } finally { h.destroy(); }
  const h3 = u1spawn(U1_FN), w3 = h3._worker;
  try {
    assert.equal(await u1out(h3.call("h3")), "ok undefined");
    await delay(30);
    assert.equal(u1replies(w3), 1, "reply envelopes posted");
  } finally { h3.destroy(); }
}));

test("U1-i. exactly one reply envelope leaves the worker for each call(), in every case of U1-a .. U1-h, beside a handler that never ends, and after a throw", () => u1with(U1Worker, async () => {
  const rows = await Promise.all(U1_ALL.map(async ([t, want]) => {
    const h = u1spawn(U1_FN), w = h._worker;
    try {
      const got = await u1out(h.call(t), 1500);
      await delay(100); // longer than every 20 / 30 ms timer in the handlers: a late second reply would be in by now
      return { t, got, n: u1replies(w) };
    } finally { h.destroy(); }
  }));
  assert.deepEqual(rows.map((r) => r.t + " " + r.n), U1_ALL.map(([t]) => t + " 1"));
  assert.deepEqual(rows.map((r) => r.got), U1_ALL.map(([, want]) => want));
}));

// --- U1-j / U1-k: real thread (transfer lists are honoured) -------------------------------------
const U1_TFN = (ctx) => {
  ctx.on("ret", () => { const v = new Float32Array([1, 2, 3, 4]); globalThis.__k1 = v; return v; });
  ctx.on("sub", () => { const v = new Float32Array([0, 0, 1, 2, 3, 4, 0, 0]).subarray(2, 6); globalThis.__k2 = v; return v; });
  ctx.on("rep", (d, reply) => { const v = new Float32Array([5, 6, 7, 8]); globalThis.__k3 = v; reply(v); });
  ctx.on("xfer", (d, reply) => { const v = new Float32Array([9, 10, 11, 12]); globalThis.__k4 = v; reply(v, [v.buffer]); });
  ctx.on("len", (n) => globalThis["__k" + n].length);
  ctx.onRaw((v) => { globalThis.__raw = v; });
  ctx.on("rawinfo", () => ({
    shared: globalThis.__raw.buffer instanceof SharedArrayBuffer, len: globalThis.__raw.length,
    v0: Atomics.load(globalThis.__raw, 0), v1: Atomics.load(globalThis.__raw, 1)
  }));
  ctx.on("rawset", () => { Atomics.store(globalThis.__raw, 2, 99); return "set"; });
  ctx.on("sendback", () => {
    const v = new Int32Array(new SharedArrayBuffer(16)); Atomics.store(v, 0, 11); globalThis.__sab = v;
    try { ctx.send(v); return "sent"; } catch (e) { return "threw " + e.name; }
  });
  ctx.on("peek", (i) => Atomics.load(globalThis.__sab, i));
  ctx.on("rsab", () => { const v = new Int32Array(new SharedArrayBuffer(16)); Atomics.store(v, 0, 9); globalThis.__rs = v; return v; });
  ctx.on("rsab2", (d, reply) => { const v = new Int32Array(new SharedArrayBuffer(16)); Atomics.store(v, 0, 8); globalThis.__rs = v; reply(v); });
  ctx.on("rsget", (i) => Atomics.load(globalThis.__rs, i));
};
const U1_T = 15000; // bound for one call on a thread (start-up included)

test("U1-j. a returned Float32Array, a returned subarray and reply(view) are copied: the worker's array keeps its length", () => u1with(U1Thread, async () => {
  const h = u1spawn(U1_TFN);
  try {
    const res = {};
    for (const [t, key] of [["ret", 1], ["sub", 2], ["rep", 3]]) {
      const v = await u1bound(h.call(t), U1_T, t);
      res[t] = { vals: Array.from(v), len: await u1bound(h.call("len", key), U1_T, "len " + key) };
    }
    assert.deepEqual(res, {
      ret: { vals: [1, 2, 3, 4], len: 4 },
      sub: { vals: [1, 2, 3, 4], len: 4 },
      rep: { vals: [5, 6, 7, 8], len: 4 }
    });
  } finally { h.terminate(); }
}));
test("U1-j. reply(v, [v.buffer]) still transfers: the value arrives, the worker's array is empty (guard)", () => u1with(U1Thread, async () => {
  const h = u1spawn(U1_TFN);
  try {
    const v = await u1bound(h.call("xfer"), U1_T, "xfer");
    assert.deepEqual(Array.from(v), [9, 10, 11, 12]);
    assert.equal(await u1bound(h.call("len", 4), U1_T, "len 4"), 0);
  } finally { h.terminate(); }
}));

test("U1-k. send() of a view over a SharedArrayBuffer to the worker: arrives, one memory both ways", { skip: !SAB_OK }, () => u1with(U1Thread, async () => {
  const h = u1spawn(U1_TFN);
  try {
    const v = new Int32Array(new SharedArrayBuffer(16)); Atomics.store(v, 0, 5);
    let sendErr = null; try { h.send(v); } catch (e) { sendErr = e; }
    assert.equal(sendErr, null, "send() threw " + (sendErr && sendErr.name));
    assert.deepEqual(await u1bound(h.call("rawinfo"), U1_T, "rawinfo"), { shared: true, len: 4, v0: 5, v1: 0 });
    Atomics.store(v, 1, 77); // main writes after the post: the worker must see it
    assert.equal((await u1bound(h.call("rawinfo"), U1_T, "rawinfo 2")).v1, 77);
    assert.equal(await u1bound(h.call("rawset"), U1_T, "rawset"), "set");
    assert.equal(Atomics.load(v, 2), 99, "a write by the worker is seen by main");
  } finally { h.terminate(); }
}));
test("U1-k. ctx.send() of a view over a SharedArrayBuffer to main: arrives, one memory both ways", { skip: !SAB_OK }, () => u1with(U1Thread, async () => {
  const h = u1spawn(U1_TFN);
  try {
    const got = new Promise((res) => { const off = h.onRaw((v) => { off(); res(v); }); });
    assert.equal(await u1bound(h.call("sendback"), U1_T, "sendback"), "sent");
    const v = await u1bound(got, U1_T, "raw arrival");
    assert.equal(v.buffer instanceof SharedArrayBuffer, true);
    assert.equal(Atomics.load(v, 0), 11);
    Atomics.store(v, 1, 22);
    assert.equal(await u1bound(h.call("peek", 1), U1_T, "peek"), 22, "a write by main is seen by the worker");
  } finally { h.terminate(); }
}));
test("U1-k. a reply that is a view over a SharedArrayBuffer (returned, and reply(view)): arrives, one memory both ways", { skip: !SAB_OK }, () => u1with(U1Thread, async () => {
  const h = u1spawn(U1_TFN);
  try {
    for (const [t, first] of [["rsab", 9], ["rsab2", 8]]) {
      const v = await u1bound(h.call(t), U1_T, t);
      assert.equal(v.buffer instanceof SharedArrayBuffer, true, t);
      assert.equal(Atomics.load(v, 0), first, t);
      Atomics.store(v, 1, 33);
      assert.equal(await u1bound(h.call("rsget", 1), U1_T, "rsget"), 33, t + ": one memory");
    }
  } finally { h.terminate(); }
}));

test("U1-l. send() and ctx.send() of a view over an ArrayBuffer from another realm still transfer it (guard)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_FN);
  try {
    const ab = runInNewContext("new ArrayBuffer(16)");
    assert.equal(ab instanceof ArrayBuffer, false, "precondition: another realm");
    const view = new Uint8Array(ab);
    h.send(view);
    assert.equal(ab.byteLength, 0, "foreign buffer detached");
    assert.equal(view.length, 0);
    globalThis.__u1x = runInNewContext("new ArrayBuffer(16)");
    assert.equal(await u1out(h.call("fx")), "ok 0", "ctx.send(): foreign buffer detached");
    const own = new Uint8Array(8); h.send(own);
    assert.equal(own.buffer.byteLength, 0, "same-realm buffer detached");
  } finally { delete globalThis.__u1x; h.destroy(); }
}));

// --- U1-m / U1-n / U1-o: the thrown value ------------------------------------------------------
const U1_MFN = (ctx) => {
  const bad = {
    nul: () => Object.create(null),
    getter: () => ({ get message() { throw new Error("G"); } }),
    fname: () => ({ name: function () {}, message: "m" }),
    sym: () => ({ message: Symbol("s") }),
    stk: () => ({ message: "m", get stack() { throw new Error("G"); } }),
    fstk: () => ({ message: "m", stack: function () {} })
  };
  for (const k in bad) {
    ctx.on("S" + k, () => { throw bad[k](); });
    ctx.on("A" + k, async () => { throw bad[k](); });
  }
  ctx.on("slow", () => new Promise((r) => setTimeout(() => r("alive"), 20)));
  ctx.on("post-nul", () => { throw Object.create(null); });
};
async function u1badCall(t) { // one bad call with another call in flight
  let errs = 0;
  const h = u1spawn(U1_MFN, { onError: () => { errs++; } }), w = h._worker;
  try {
    const slow = u1out(h.call("slow"));
    let err = null; const bad = u1out(h.call(t).catch((e) => { err = e; throw e; }));
    return { t, bad: (await bad).slice(0, 3), isError: err instanceof Error, slow: await slow, onError: errs, thrown: w.thrown.length };
  } finally { h.destroy(); }
}
const u1badWant = (t) => ({ t, bad: "REJ", isError: true, slow: 'ok "alive"', onError: 0, thrown: 0 });

test("U1-m. throw Object.create(null) in a call() handler (sync, async): rejects with an Error, the call in flight is answered, onError not called", () => u1with(U1Worker, () => u1quiet(async () => {
  const got = await Promise.all(["Snul", "Anul"].map(u1badCall));
  assert.deepEqual(got, ["Snul", "Anul"].map(u1badWant));
})));
test("U1-m. throw Object.create(null) in a sync post() handler: one 'error' message, onError not called", () => u1with(U1Worker, () => u1quiet(async () => {
  let errs = 0;
  const h = u1spawn(U1_MFN, { onError: () => { errs++; } }), w = h._worker;
  try {
    const first = new Promise((res) => { const off = h.on("error", (d) => { off(); res(d); }); });
    h.post("post-nul");
    const d = await u1bound(first, 1000, "an error message");
    assert.equal(typeof d.message, "string");
    await delay(20); // a second message would be in by now
    assert.equal(w.out.filter((m) => m.t === "error").length, 1, "error messages the worker posted");
    assert.equal(errs, 0, "onError calls");
    assert.equal(w.thrown.length, 0, "exceptions out of the worker's onmessage");
  } finally { h.destroy(); }
})));

test("U1-n. thrown values with a throwing message or stack getter / a function name or stack / a symbol message: the call rejects, the worker survives", () => u1with(U1Worker, () => u1quiet(async () => {
  const types = []; for (const k of ["getter", "fname", "sym", "stk", "fstk"]) types.push("S" + k, "A" + k);
  const got = await Promise.all(types.map(u1badCall));
  assert.deepEqual(got, types.map(u1badWant));
})));

const U1_OFN = (ctx) => {
  const vals = {
    err: () => new Error("boom"),
    typ: () => { const e = new TypeError("tm"); e.name = "CustomName"; e.stack = "STK"; return e; },
    str: () => "text", num: () => 5, nul: () => null, und: () => undefined,
    empty: () => ({ message: "" })
  };
  for (const k in vals) {
    ctx.on("S" + k, () => { throw vals[k](); });
    ctx.on("A" + k, async () => { throw vals[k](); });
  }
};
test("U1-o. ordinary thrown values keep today's name / message (Error, custom TypeError, text, 5, null, undefined, {message: ''}) (guard)", () => u1with(U1Worker, async () => {
  const h = u1spawn(U1_OFN);
  // Hand-derived from the old __replyErr: name || "Error"; message || String(value); stack only when it is set.
  const want = {
    err: ["Error", "boom"], typ: ["CustomName", "tm"], str: ["Error", "text"], num: ["Error", "5"],
    nul: ["Error", "null"], und: ["Error", "undefined"], empty: ["Error", "[object Object]"]
  };
  try {
    for (const k of Object.keys(want)) for (const kind of "SA") {
      let e = null;
      await u1bound(h.call(kind + k).catch((x) => { e = x; }), 1000, kind + k);
      assert.ok(e instanceof Error, kind + k + ": rejected with an Error");
      assert.deepEqual([e.name, e.message], want[k], kind + k);
      if (k === "typ") assert.equal(e.stack, "STK", kind + k + ": stack");
      if (k === "err") assert.ok(e.stack.includes("boom"), kind + k + ": stack carries the message");
    }
  } finally { h.destroy(); }
}));

// ===========================================================================
// U2 (frameChannel): V04 a kept consumer goes over to the next producer, V02 buffers lost with a
// consumer are replaced (and stay bounded), V22 dropped counts from the attach, V21 readInto() never
// repeats a frame. Expected values come from the U2 ASSERTIONS (A1 .. A10, A-8) and RULES (R1 .. R14),
// never from a run. "(guard)" = also passes on the frozen base 07098432; its teeth is a spliced mutant.
// No engine is read here except through the public surface (frameChannel, defineWorker, the typed plane).
// ===========================================================================
const u2idle = () => new Promise((r) => setImmediate(r));
// Wait for a condition (it may be async), bounded; false on timeout. Never a fixed sleep.
async function u2until(cond, ms = 3000) {
  const t0 = Date.now();
  for (;;) { if (await cond()) return true; if (Date.now() - t0 > ms) return false; await u2idle(); }
}
// A typed pair like a real postMessage: data is cloned (a SharedArrayBuffer stays one memory), a raw
// buffer is TRANSFERRED (detached at the sender), delivery by microtask. `posted` lists the typed types sent.
function u2pair() {
  const mk = () => ({
    posted: [], _r: new Set(), _t: new Map(), other: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    send(buf) {
      const ab = buf instanceof ArrayBuffer ? buf : buf.buffer, o = this.other;
      const c = structuredClone(ab, { transfer: [ab] });
      queueMicrotask(() => [...o._r].forEach((f) => f(c)));
    },
    on(type, fn) { let s = this._t.get(type); if (!s) this._t.set(type, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(type, data) {
      this.posted.push(type);
      const o = this.other, c = structuredClone(data);
      queueMicrotask(() => { const s = o._t.get(type); if (s) [...s].forEach((f) => f(c)); });
    }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a; return [a, b];
}
// Worker body for the U2 tests (serialized: self-contained). Producers by key.
const U2_FN = (ctx) => {
  const P = {};
  ctx.on("mk", (o) => { P[o.k] = ctx.frameChannel(1, { role: "producer", capacity: o.cap || 1, mode: o.mode, count: o.count }); return 1; });
  ctx.on("put", (o) => P[o.k].produce((s) => s.fill(o.v)));
  ctx.on("run", (o) => { let n = 0; for (let i = 0; i < o.n; i++) if (P[o.k].produce((s) => s.fill(o.v + i))) n++; return n; });
  ctx.on("dis", (k) => { P[k].dispose(); delete P[k]; return 1; });
  ctx.on("free", (k) => P[k].free);
};
// Publish v on worker producer k until the consumer reads v (bounded). False if it never does.
const u2drive = (h, c, k, v, ms = 3000) => u2until(async () => {
  await h.call("put", { k, v }); await u2idle();
  const f = c.read(); return !!f && f[0] === v;
}, ms);
const u2cons = (h, mode, cap = 1) => h.frameChannel(1, { role: "consumer", capacity: cap, mode });

// --- A1: V04, four forms (F007 respawn, F008 replaced), and a new producer built BEFORE the old one's dispose() ---
for (const mode of ["auto", "transfer"]) for (const how of ["respawn", "replaced"]) {
  test("U2-a1. V04: mode " + mode + ", " + how + (mode === "transfer" ? " (guard)" : "") + ": a kept consumer reads the next producer in the worker", { skip: !SAB_OK }, () => withMock(async () => {
    const h = u1spawn(U2_FN), c = u2cons(h, mode);
    try {
      await h.call("mk", { k: 1, mode });
      assert.ok(await u2drive(h, c, 1, 1), "control: the first producer is read");
      if (how === "respawn") { h.terminate(); h.spawn(); } else await h.call("dis", 1);
      await h.call("mk", { k: 1, mode });
      assert.ok(await u2drive(h, c, 1, 2), "the next producer's frame 2 is read; read() shows " + (c.read() && c.read()[0]) + ", mode " + c.mode);
    } finally { c.dispose(); h.destroy(); }
  }));
}
for (const mode of ["auto", "transfer"]) {
  test("U2-a2. V04: mode " + mode + (mode === "transfer" ? " (guard)" : "") + ": a producer built BEFORE the old one's dispose(), in the worker: the consumer reads the new one", { skip: !SAB_OK }, () => withMock(async () => {
    const h = u1spawn(U2_FN), c = u2cons(h, mode);
    try {
      await h.call("mk", { k: 1, mode });
      assert.ok(await u2drive(h, c, 1, 1), "control: the first producer is read");
      await h.call("mk", { k: 2, mode }); // built first ...
      await h.call("dis", 1);             // ... then the old one ends
      assert.ok(await u2drive(h, c, 2, 2), "producer 2's frame is read; read() shows " + (c.read() && c.read()[0]));
    } finally { c.dispose(); h.destroy(); }
  }));
  test("U2-a3. V04: mode " + mode + (mode === "transfer" ? " (guard)" : "") + ": a producer built BEFORE the old one's dispose(), on main (F008 with the order turned): the consumer reads the new one", { skip: !SAB_OK }, async () => {
    const [a, b] = u2pair(), L = { stride: 1, capacity: 4 };
    const c = frameChannel(b, L, { role: "consumer", mode });
    const p1 = frameChannel(a, L, { role: "producer", mode });
    const at = () => { const v = c.read(); return v === null ? -1 : v[0]; };
    assert.ok(await u2until(() => { p1.produce((s) => s.fill(1)); return at() === 1; }), "control: the first producer is read");
    const p2 = frameChannel(a, L, { role: "producer", mode });
    p1.dispose();
    assert.ok(await u2until(() => { p2.produce((s) => s.fill(2)); return at() === 2; }), "p2 read; read() shows " + at() + ", mode " + c.mode);
    p2.dispose(); c.dispose();
  });
}
for (const mode of ["transfer", "auto"]) {
  test("U2-a4. F008: mode " + mode + (mode === "transfer" ? " (guard)" : "") + ": p1.dispose(), then a second producer on the same transport is read", { skip: !SAB_OK }, async () => {
    const [a, b] = u2pair(), L = { stride: 1, capacity: 4 };
    const c = frameChannel(b, L, { role: "consumer", mode });
    const p1 = frameChannel(a, L, { role: "producer", mode });
    const at = () => { const v = c.read(); return v === null ? -1 : v[0]; };
    assert.ok(await u2until(() => { p1.produce((s) => s.fill(1)); return at() === 1; }), "control: the first producer is read");
    p1.dispose();
    const p2 = frameChannel(a, L, { role: "producer", mode });
    assert.ok(await u2until(() => { p2.produce((s) => s.fill(2)); return at() === 2; }), "read() shows " + at() + ", mode " + c.mode);
    p2.dispose(); c.dispose();
  });
}
test("U2-a5. V04 on a real thread: terminate() + spawn(), the next producer is read (auto)", { skip: !SAB_OK }, () => u1with(U1Thread, async () => {
  const h = u1spawn(U2_FN), c = u2cons(h, "auto");
  try {
    await u1bound(h.call("mk", { k: 1 }), U1_T, "mk 1");
    assert.ok(await u2drive(h, c, 1, 1, U1_T), "control: the first producer is read");
    h.terminate(); h.spawn();
    await u1bound(h.call("mk", { k: 1 }), U1_T, "mk 1 again");
    assert.ok(await u2drive(h, c, 1, 2, U1_T), "frame 2 of the new thread is read; read() shows " + (c.read() && c.read()[0]));
  } finally { c.dispose(); h.destroy(); }
}));

// --- A2: M4 and TAKEN (guard) ---
test("U2-a6. M4: two same-size channels on one worker: the first consumer reads only producer 1, also after producer 1 ended and c2 was rebuilt (guard)", { skip: !SAB_OK }, () => withMock(async () => {
  const h = u1spawn(U2_FN), c1 = u2cons(h, "auto");
  let c2 = null;
  try {
    await h.call("mk", { k: 1 });
    assert.ok(await u2drive(h, c1, 1, 1), "control: c1 reads producer 1");
    const mk2 = h.call("mk", { k: 2 }); c2 = u2cons(h, "auto"); await mk2; // c2 exists when producer 2 is built
    const seen1 = new Set(); let g = null;
    for (let i = 0; i < 40; i++) {
      await h.call("put", { k: 1, v: 1 }); await h.call("put", { k: 2, v: 2 }); await u2idle();
      const f = c1.read(); if (f) seen1.add(f[0]);
      g = c2.read();
    }
    assert.deepEqual([...seen1], [1], "c1 reads only producer 1");
    assert.ok(g && g[0] === 2, "c2 reads producer 2 (A3: each reads its own), got " + (g && g[0]));
    // Producer 1 ends; c2 is rebuilt. c1 must stay on producer 1's last frame.
    await h.call("dis", 1); c2.dispose(); c2 = u2cons(h, "auto");
    assert.ok(await u2drive(h, c2, 2, 3), "the rebuilt c2 reads producer 2");
    for (let i = 0; i < 20; i++) { await h.call("put", { k: 2, v: 3 }); await u2idle(); }
    assert.equal(c1.read()[0], 1, "c1 still reads only producer 1 (producer 2 is taken by c2)");
  } finally { c1.dispose(); if (c2) c2.dispose(); h.destroy(); }
}));

// A crafted offer in the shape of a producer's meta (stride 4, capacity 1, count 2), its LIFE word and one frame preset.
function u2offer(life, val) {
  const sab = new SharedArrayBuffer(16 + 2 * 16), hdr = new Int32Array(sab, 0, 4);
  new Float32Array(sab, 16, 4).fill(val); hdr[1] = 0; hdr[2] = 1; hdr[3] = life;
  return { sab, stride: 4, capacity: 1, kind: "f32", count: 2, byteLength: 16 };
}
test("U2-a7. R3: an attached consumer whose producer ENDED takes a free offer, not an ENDED or a TAKEN one", { skip: !SAB_OK }, () => {
  for (const [life, takes] of [[0, true], [1, false], [2, false], [3, false]]) {
    const [pt, ct] = pairSync();
    const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
    const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
    prod.produce((f) => f.fill(7));
    assert.equal(cons.read()[0], 7, "life " + life + ": control, own memory");
    pt.post("lw:fc:sab", u2offer(life, 9));            // our producer is live: every offer is ignored
    assert.equal(cons.read()[0], 7, "life " + life + ": live own memory ignores the offer");
    prod.dispose();                                    // own memory ENDED
    pt.post("lw:fc:sab", u2offer(life, 9));
    assert.equal(cons.read()[0], takes ? 9 : 7, "offer life " + life + (takes ? ": taken" : ": ignored"));
    cons.dispose();
  }
});

// --- A3 (F): terminate() + spawn(), two same-size channels, three consumers of one producer ---
test("U2-a8. V04: two same-size channels, terminate() + spawn(), producers rebuilt in the same order: each consumer reads its own", { skip: !SAB_OK }, () => withMock(async () => {
  const h = u1spawn(U2_FN), c1 = u2cons(h, "auto");
  let c2 = null;
  try {
    await h.call("mk", { k: 1 });
    assert.ok(await u2drive(h, c1, 1, 1), "control: c1 reads producer 1");
    const mk2 = h.call("mk", { k: 2 }); c2 = u2cons(h, "auto"); await mk2;
    assert.ok(await u2until(async () => { await h.call("put", { k: 2, v: 2 }); await u2idle(); const f = c2.read(); return !!f && f[0] === 2; }), "control: c2 reads producer 2");
    h.terminate(); h.spawn();
    await h.call("mk", { k: 1 }); await h.call("mk", { k: 2 });
    const ok = await u2until(async () => {
      await h.call("put", { k: 1, v: 11 }); await h.call("put", { k: 2, v: 22 }); await u2idle();
      const f = c1.read(), g = c2.read(); return !!f && !!g && f[0] === 11 && g[0] === 22;
    });
    assert.ok(ok, "after the respawn c1 reads " + (c1.read() && c1.read()[0]) + " (want 11) and c2 " + (c2.read() && c2.read()[0]) + " (want 22)");
  } finally { c1.dispose(); if (c2) c2.dispose(); h.destroy(); }
}));
test("U2-a9. V04: three consumers of one producer all follow it after terminate() + spawn()", { skip: !SAB_OK }, () => withMock(async () => {
  const h = u1spawn(U2_FN), cs = [u2cons(h, "auto"), u2cons(h, "auto"), u2cons(h, "auto")];
  try {
    await h.call("mk", { k: 1 });
    assert.ok(await u2until(async () => { await h.call("put", { k: 1, v: 1 }); await u2idle(); return cs.every((c) => c.read() && c.read()[0] === 1); }), "control: all three read producer 1");
    h.terminate(); h.spawn(); await h.call("mk", { k: 1 });
    const ok = await u2until(async () => { await h.call("put", { k: 1, v: 5 }); await u2idle(); return cs.every((c) => c.read() && c.read()[0] === 5); });
    assert.ok(ok, "they read " + cs.map((c) => c.read() && c.read()[0]).join(","));
  } finally { for (const c of cs) c.dispose(); h.destroy(); }
}));

// --- A4 (guard): the same offer again, our memory live and then ENDED ---
test("U2-a10. A4: the same offer 3 times (cloned), our memory live and then ENDED: nothing moves, no SharedArrayBuffer is allocated (guard)", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  let meta = null;
  ct.on("lw:fc:sab", (m) => { if (m && m.sab && !meta) meta = m; });
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
  assert.ok(meta && meta.sab instanceof SharedArrayBuffer, "the test holds the offer");
  for (let i = 1; i <= 3; i++) prod.produce((f) => f.fill(i));
  assert.equal(cons.read()[0], 3);
  const state = () => JSON.stringify([cons.mode, cons.dropped, cons.received, cons.lastFrame, cons.hasNew]);
  const before = state();
  assert.equal(cons.mode, "shared");
  const sizes = [], Native = globalThis.SharedArrayBuffer;
  try {
    globalThis.SharedArrayBuffer = watchSab((n) => { sizes.push(n); });
    for (let i = 0; i < 3; i++) { pt.post("lw:fc:sab", structuredClone(meta)); assert.equal(state(), before, "live: repeat " + i); }
    prod.dispose();                                   // our memory is ENDED now (and so is the offered one)
    for (let i = 0; i < 3; i++) { pt.post("lw:fc:sab", structuredClone(meta)); assert.equal(state(), before, "ENDED: repeat " + i); }
  } finally { globalThis.SharedArrayBuffer = Native; }
  assert.equal(sizes.length, 0, "SharedArrayBuffers allocated by the repeats");
  assert.equal(cons.read()[0], 3, "still the same frame");
  cons.dispose();
});

test("U2-a10b. A4: our memory ENDED and MOVED (another consumer went on), its own offer 3 times: nothing moves (guard; the offered-ENDED mutant fails here)", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  let meta = null;
  ct.on("lw:fc:sab", (m) => { if (m && m.sab && !meta) meta = m; });
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
  for (let i = 1; i <= 3; i++) prod.produce((f) => f.fill(i));
  assert.equal(cons.read()[0], 3);
  Atomics.or(new Int32Array(meta.sab, 0, 4), 3, 4);  // as if a second consumer of this producer had gone over to another one (MOVED)
  prod.dispose();                                    // ENDED
  const state = () => JSON.stringify([cons.mode, cons.dropped, cons.received, cons.lastFrame, cons.hasNew]);
  const before = state();
  for (let i = 0; i < 3; i++) { pt.post("lw:fc:sab", structuredClone(meta)); assert.equal(state(), before, "repeat " + i); }
  assert.equal(cons.read()[0], 3);
  cons.dispose();
});

// --- A5: V02 / M2 / F041 / F042 ---
for (const [tag, pm] of [["transfer", "transfer"], ["auto, no isolation", "auto"]]) {
  test("U2-a11. V02 / M2 / F041: producer " + tag + ", its pool gone before the consumer exists: a late consumer reads, at rest free + held === count", () => withMock(async () => {
    const saved = Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated");
    globalThis.crossOriginIsolated = false; // auto cannot share: it is a ring
    const h = u1spawn(U2_FN); let c = null;
    try {
      await h.call("mk", { k: 1, mode: pm, count: 2 });
      assert.equal(await h.call("run", { k: 1, n: 6, v: 1 }), 2, "control: 2 frames leave, then the pool is empty");
      await u2idle();
      c = h.frameChannel(1, { role: "consumer", capacity: 1, mode: pm });
      assert.ok(await u2drive(h, c, 1, 50), "the late consumer reads a frame; free " + await h.call("free", 1));
      for (let i = 0; i < 5; i++) await u2idle();
      assert.equal(await h.call("free", 1), 1, "at rest: free 1 + held 1 === count 2");
    } finally {
      if (c) c.dispose(); h.destroy();
      if (saved) Object.defineProperty(globalThis, "crossOriginIsolated", saved); else delete globalThis.crossOriginIsolated;
    }
  }));
}
test("U2-a12. V02 on a real thread: producer transfer, pool gone, a late consumer reads", () => u1with(U1Thread, async () => {
  const h = u1spawn(U2_FN); let c = null;
  try {
    await u1bound(h.call("mk", { k: 1, mode: "transfer", count: 2 }), U1_T, "mk");
    assert.equal(await u1bound(h.call("run", { k: 1, n: 6, v: 1 }), U1_T, "run"), 2);
    c = h.frameChannel(1, { role: "consumer", capacity: 1, mode: "transfer" });
    assert.ok(await u2drive(h, c, 1, 50, U1_T), "the late consumer reads");
  } finally { if (c) c.dispose(); h.destroy(); }
}));
test("U2-a13. F042: 200 replaced consumers, frames in flight each time: free never above count, at rest free + held === count", () => withMock(async () => {
  const [a, b] = u2pair(), count = 3, L = { stride: 1, capacity: 1 };
  const p = frameChannel(a, L, { role: "producer", mode: "transfer", count });
  let maxFree = 0;
  for (let i = 0; i < 200; i++) {
    const c = frameChannel(b, L, { role: "consumer", mode: "transfer", count });
    await u2idle();                                  // hello, the mark, the answer
    p.produce((s) => s.fill(i)); p.produce((s) => s.fill(i)); // in flight when the consumer goes
    if (p.free > maxFree) maxFree = p.free;
    c.dispose();
    await u2idle();
  }
  const last = frameChannel(b, L, { role: "consumer", mode: "transfer", count });
  assert.ok(await u2until(() => { p.produce((s) => s.fill(7)); const f = last.read(); return !!f && f[0] === 7; }), "the last consumer reads; free " + p.free);
  for (let i = 0; i < 5; i++) await u2idle();
  assert.ok(maxFree <= count, "free never above count: " + maxFree);
  assert.equal(p.free + 1, count, "at rest: free + the consumer's held frame === count (" + p.free + ")");
  p.dispose(); last.dispose();
}));
// The ArrayBuffer constructor, seen: the sizes it is called with.
function u2watchAB(sizes) {
  const N = globalThis.ArrayBuffer;
  globalThis.ArrayBuffer = new Proxy(N, { construct(T, args) { sizes.push(args[0]); return new T(...args); } });
  return () => { globalThis.ArrayBuffer = N; };
}
test("U2-a14. A5 (guard): two sizes on one transport, c2 rebuilt 200 times: producer 1 allocates 0 buffers", () => {
  return (async () => {
    const [a, b] = u2pair();
    const p1 = frameChannel(a, { stride: 1, capacity: 1 }, { role: "producer", mode: "transfer" });   // 4 bytes
    const p2 = frameChannel(a, { stride: 1, capacity: 2 }, { role: "producer", mode: "transfer" });   // 8 bytes
    const c1 = frameChannel(b, { stride: 1, capacity: 1 }, { role: "consumer", mode: "transfer" });
    p1.produce((s) => s.fill(1)); await u2idle();       // c1 holds one frame of producer 1
    assert.equal(p1.free, 1, "control: one of 2 buffers is held by c1");
    const sizes = [], restore = u2watchAB(sizes);
    try {
      for (let i = 0; i < 200; i++) {
        const c2 = frameChannel(b, { stride: 1, capacity: 2 }, { role: "consumer", mode: "transfer" });
        await u2idle(); p2.produce((s) => s.fill(i)); c2.dispose(); await u2idle();
      }
    } finally { restore(); }
    assert.equal(sizes.filter((n) => n === 4).length, 0, "ArrayBuffers of producer 1's size allocated");
    assert.equal(p1.free, 1, "producer 1's pool is unchanged");
    assert.ok(p2.free <= p2.count);
    p1.dispose(); p2.dispose(); c1.dispose();
  })();
});

// --- A6: V22 / M3 / A-8 ---
for (const mode of ["auto", "transfer"]) {
  test("U2-a15. V22: mode " + mode + (mode === "transfer" ? " (guard)" : "") + ": 5 published (waiting for the attach first), 1 read: dropped 4; before the read lastFrame -1, received 0", () => withMock(async () => {
    const h = u1spawn(U2_FN), c = u2cons(h, mode);
    try {
      await h.call("mk", { k: 1, mode });
      if (mode === "auto" && SAB_OK) assert.ok(await u2until(() => c.shared), "the consumer attached");
      for (let i = 1; i <= 5; i++) assert.equal(await h.call("put", { k: 1, v: i }), true);
      await u2idle();
      if (mode === "auto" && SAB_OK) { assert.equal(c.lastFrame, -1); assert.equal(c.received, 0); }
      const f = c.read();
      assert.equal(f[0], 5);
      assert.equal(c.dropped, 4, "5 published, only frame 5 read");
    } finally { c.dispose(); h.destroy(); }
  }));
}
test("U2-a16. M3: attach at 10,000 frames, 2 published, 1 read: dropped 1, lastFrame 10,002", { skip: !SAB_OK }, () => withMock(async () => {
  const h = u1spawn(U2_FN); let c = null;
  try {
    await h.call("mk", { k: 1 });
    assert.equal(await h.call("run", { k: 1, n: 10000, v: 0 }), 10000);
    c = u2cons(h, "auto");
    assert.ok(await u2until(() => c.shared), "the late consumer attached");
    await h.call("put", { k: 1, v: 1 }); await h.call("put", { k: 1, v: 2 });
    await u2idle();
    assert.equal(c.read()[0], 2);
    assert.equal(c.dropped, 1, "counts from the attach");
    assert.equal(c.lastFrame, 10002);
  } finally { if (c) c.dispose(); h.destroy(); }
}));
test("U2-a17. A-8: FRAMES past 2^31 in the offered memory: 5 published, each read: dropped 0 (guard)", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync();
  let lane = null;
  ct.on("lw:fc:sab", (m) => { if (m && m.sab && !lane) lane = m.sab; });
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  new Int32Array(lane, 0, 4)[2] = (2 ** 31 + 7) | 0;      // 2^31 + 7 frames already published (as an Int32: negative)
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
  assert.equal(cons.mode, "shared");
  for (let i = 1; i <= 5; i++) {
    prod.produce((f) => f.fill(i));
    assert.equal(cons.read()[0], i, "frame " + i);
    assert.equal(cons.dropped, 0, "dropped after publish " + i);
  }
  prod.dispose(); cons.dispose();
});

// --- A7: V21, a reader at every point of produce(), a publish at every step of readInto() ---
// Run `run()` with `action` called once, right after the `target`-th Atomics call that run() makes.
function u2atAtomic(target, action, run) {
  const names = Object.getOwnPropertyNames(Atomics).filter((k) => typeof Atomics[k] === "function" && k !== "wait" && k !== "waitAsync" && k !== "notify");
  const saved = new Map(names.map((k) => [k, Atomics[k]]));
  let n = 0, busy = false, armed = false;
  try {
    for (const k of names) {
      Atomics[k] = function (...a) {
        const r = saved.get(k)(...a);
        if (armed && !busy && ++n === target) { busy = true; try { action(); } finally { busy = false; } }
        return r;
      };
    }
    armed = true; run(); armed = false;
  } finally { for (const k of names) Atomics[k] = saved.get(k); }
  return n;
}
function u2shared() {
  const [pt, ct] = pairSync();
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared" });
  let n = 0;
  const publish = (hook) => prod.produce((f) => { if (hook) hook(); f.fill(++n); });
  return { prod, cons, publish, frames: () => n };
}
test("U2-a18. V21: readInto() run at each of the 5 atomics and in fill() of produce(), then hasNew + readInto(): dst is frame lastFrame, the new frame is given once", { skip: !SAB_OK }, () => {
  for (let point = 0; point <= 5; point++) {
    const { prod, cons, publish } = u2shared(), dst = new Float32Array(4), log = [];
    const reader = () => { if (cons.readInto(dst)) log.push([dst[0], cons.lastFrame]); };
    publish(); reader();
    assert.deepEqual(log, [[1, 1]], "point " + point + ": control");
    log.length = 0;
    if (point === 0) publish(reader); else assert.equal(u2atAtomic(point, reader, () => publish()), 5, "produce() makes 5 atomic calls");
    const early = log.length;
    if (cons.hasNew && cons.readInto(dst)) log.push([dst[0], cons.lastFrame]);   // what a render loop does next
    for (const [v, l] of log) assert.equal(v, l, "point " + point + ": dst holds " + v + ", lastFrame " + l + " (" + JSON.stringify(log) + ")");
    assert.equal(log.filter(([v]) => v === 2).length, 1, "point " + point + ": frame 2 given once, " + early + " early: " + JSON.stringify(log));
    prod.dispose(); cons.dispose();
  }
});
test("U2-a19. V21: a publish run at each of the 5 atomics and at the copy of readInto(): true means dst is frame lastFrame (guard)", { skip: !SAB_OK }, () => {
  for (let point = 1; point <= 6; point++) {
    const { prod, cons, publish } = u2shared(), dst = new Float32Array(4);
    publish();
    let ok;
    if (point === 6) { // the copy: right after dst.set()
      dst.set = function (src) { Float32Array.prototype.set.call(this, src); delete this.set; publish(); };
      ok = cons.readInto(dst);
    } else {
      assert.equal(u2atAtomic(point, () => publish(), () => { ok = cons.readInto(dst); }) >= 5, true, "readInto() makes >= 5 atomic calls");
    }
    assert.equal(ok, true, "point " + point + ": readInto() returned true");
    assert.equal(dst[0], cons.lastFrame, "point " + point + ": dst holds " + dst[0] + ", lastFrame " + cons.lastFrame);
    prod.dispose(); cons.dispose();
  }
});
test("U2-a20. V21 / R14: read() run at each point of produce() gives the new frame twice at exactly one point (after PUB, before FRAMES), and never loses it", { skip: !SAB_OK }, () => {
  const twice = [];
  for (let point = 0; point <= 5; point++) {
    const { prod, cons, publish } = u2shared(), vals = [];
    publish(); vals.push(cons.read()[0]);
    const reader = () => { vals.push(cons.read()[0]); };
    if (point === 0) publish(reader); else u2atAtomic(point, reader, () => publish());
    if (cons.hasNew) vals.push(cons.read()[0]);
    assert.equal(vals[vals.length - 1], 2, "point " + point + ": frame 2 is read, got " + vals.join(","));
    if (vals.filter((v) => v === 2).length === 2) twice.push(point);
    prod.dispose(); cons.dispose();
  }
  assert.deepEqual(twice, [3], "the points where read() gave frame 2 twice");
});

// --- A10: producer dispose() with a throwing off() ---
test("U2-a21. A10: shared producer dispose() with a throwing off(): that error comes out, fields cleared, ENDED set", { skip: !SAB_OK }, () => {
  const [pt, ct] = pairSync(), boom = new Error("off boom");
  const on = pt.on.bind(pt);
  pt.on = (type, fn) => { const off = on(type, fn); return () => { off(); throw boom; }; };
  let lane = null;
  ct.on("lw:fc:sab", (m) => { if (m && m.sab && !lane) lane = m.sab; });
  const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared" });
  prod.produce((f) => f.fill(1));
  assert.throws(() => prod.dispose(), (e) => e === boom, "the error of off()");
  assert.equal(Atomics.load(new Int32Array(lane, 0, 4), 3) & 1, 1, "ENDED set");
  assert.equal(prod.produce(() => {}), false, "produce() after dispose");
  assert.equal(prod.published, 0, "fields cleared");
  assert.doesNotThrow(() => prod.dispose(), "a second dispose() is a no-op");
});
test("U2-a22. A10: ring producer dispose() with a throwing raw off(): that error comes out, the hello listener was still removed, produce() is false", () => {
  const [a, b] = u2pair(), boom = new Error("raw off boom");
  const onRaw = a.onRaw.bind(a); let helloOff = 0;
  a.onRaw = (fn) => { const off = onRaw(fn); return () => { off(); throw boom; }; };
  const on = a.on.bind(a);
  a.on = (type, fn) => { const off = on(type, fn); return () => { helloOff++; off(); }; };
  const p = frameChannel(a, { stride: 1, capacity: 1 }, { role: "producer", mode: "transfer" });
  assert.throws(() => p.dispose(), (e) => e === boom);
  assert.equal(helloOff, 1, "the hello listener's off() ran once");
  assert.equal(p.produce(() => {}), false); assert.equal(p.free, 0);
  assert.ok(b);
});

// --- main's points: ring produce() posts and allocates nothing while a mark is open; a bare transport; 1.4.0 peers ---
test("U2-a23. a ring produce() posts nothing and allocates no ArrayBuffer while a mark is open", () => {
  const [a, b] = u2pair();
  const p = frameChannel(a, { stride: 1, capacity: 1 }, { role: "producer", mode: "transfer" });
  p.produce((s) => s.fill(1));                              // one buffer out
  b.post("lw:fc:hello", null);                               // a consumer says hello: a mark goes out
  return u2until(() => a.posted.includes("lw:fc:sab")).then((marked) => {
    assert.ok(marked, "the mark was posted");
    const sizes = [], restore = u2watchAB(sizes), posts = a.posted.length;
    try { for (let i = 0; i < 1000; i++) { p.produce((s) => s.fill(2)); } } finally { restore(); }
    assert.equal(a.posted.length, posts, "produce() posted");
    assert.equal(sizes.length, 0, "ArrayBuffers allocated by produce()");
    p.dispose();
  });
});
test("U2-a24. a bare { send, onRaw } transport: no post, no throw, the ring and its drops as before (guard)", async () => {
  const [a, b] = pair();
  assert.equal(typeof a.post, "undefined");
  const p = frameChannel(a, 2, { role: "producer", capacity: 1, count: 2 });
  const c = frameChannel(b, 2, { role: "consumer", capacity: 1, count: 2 });
  assert.equal(p.mode, "transfer"); assert.equal(c.mode, "transfer");
  assert.deepEqual([1, 2, 3].map((v) => p.produce((s) => s.fill(v))), [true, true, false], "a pool of 2, nothing back yet");
  await u2idle();
  assert.equal(c.read()[0], 2, "latest wins");
  assert.equal(c.dropped, 1, "frame 1 superseded unread");
  assert.equal(p.free, 1, "the superseded buffer came back");
  assert.equal(p.produce((s) => s.fill(4)), true);
  assert.doesNotThrow(() => { p.dispose(); c.dispose(); });
});
const U2_OLD = await import("./torture/frozen/Worker-1.4.0.js");
for (const mode of ["auto", "transfer"]) {
  test("U2-a25. 1.4.0 peers: mode " + mode + ": new producer + 1.4.0 consumer and 1.4.0 producer + new consumer behave as 1.4.0 / 1.4.0 (frames, pool, mode) (guard)", { skip: !SAB_OK }, async () => {
    async function run(P, C) {
      const [a, b] = u2pair(), L = { stride: 4, capacity: 2 }, out = [];
      const p = P.frameChannel(a, L, { role: "producer", mode, count: 2 });
      const c = C.frameChannel(b, L, { role: "consumer", mode, count: 2 });
      await u2idle(); out.push("pm " + p.mode, "cm " + c.mode);
      for (let i = 1; i <= 6; i++) { out.push("produce " + i + " " + p.produce((f) => f.fill(i))); if (i % 2 === 0) await u2idle(); }
      await u2idle();
      const f = c.read(); out.push("read " + (f && f[0]), "free " + p.free, "cm " + c.mode, "hasNew " + c.hasNew);
      p.dispose(); c.dispose();
      return out;
    }
    const ref = await run(U2_OLD, U2_OLD);
    assert.deepEqual(await run({ frameChannel }, U2_OLD), ref, "new producer, 1.4.0 consumer");
    assert.deepEqual(await run(U2_OLD, { frameChannel }), ref, "1.4.0 producer, new consumer");
  });
}

// ===========================================================================
// U2-f: rules of the same unit that the tests above let a broken engine pass. Expected values come from the rules,
// derived by hand, never from a run. "(guard)" = also passes on 07098432; its teeth is a mutant, or, for f1 and f16,
// the hello / mark loop of this unit's first build (never released). The bus is deterministic: a FIFO pair that
// delivers one message per step(), so a schedule (a late answer, a return between hello and answer) is exact.
// ===========================================================================
function u2bus() {
  const mk = () => ({
    posted: [], sent: 0, _r: new Set(), _t: new Map(), q: [], other: null, boom: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    send(buf) { const ab = buf instanceof ArrayBuffer ? buf : buf.buffer; this.sent++; this.other.q.push({ raw: structuredClone(ab, { transfer: [ab] }) }); },
    on(t, fn) { let s = this._t.get(t); if (!s) this._t.set(t, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(t, d) { if (this.boom && this.boom(t, d)) throw new Error("post boom"); this.posted.push(t); this.other.q.push({ t, d: structuredClone(d) }); },
    step() {
      const m = this.q.shift(); if (!m) return false;
      if (m.raw) [...this._r].forEach((f) => f(m.raw)); else { const s = this._t.get(m.t); if (s) [...s].forEach((f) => f(m.d)); }
      return true;
    }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a;
  const pump = (max = 1000) => { let n = 0; while (n < max && (a.q.length || b.q.length)) { if (a.step()) n++; if (b.step()) n++; } return n; };
  return { a, b, pump };
}
const u2val = (c) => { const v = c.read(); return v === null ? null : v[0]; };
const u2raws = (t) => t.q.filter((m) => m.raw).length;
const U2L = { stride: 1, capacity: 4 }, U2L2 = { stride: 1, capacity: 8 };
const u2o = (role, mode, count) => ({ role, mode, count });

test("U2-f1. T11: a shared producer ended beside a live ring producer (same size and another size): the messages stop (bounded) (guard)", { skip: !SAB_OK }, () => {
  for (const LR of [U2L, U2L2]) {
    const { a, b, pump } = u2bus();
    const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto"));
    const d = frameChannel(b, LR, u2o("consumer", "transfer")), r = frameChannel(a, LR, u2o("producer", "transfer"));
    p.produce(() => {}); r.produce(() => {}); pump();
    p.dispose();
    const n = pump(5000);                       // bounded: an endless hello / mark loop reads 5000
    assert.ok(n < 50, "messages after dispose(): " + n + " (5000 = the cap, a storm), ring size " + LR.capacity);
    c.dispose(); d.dispose(); r.dispose();
  }
});
test("U2-f2. T12: a constructor whose hello throws leaves no listener on the transport (auto and transfer)", { skip: !SAB_OK }, () => {
  for (const mode of ["auto", "transfer"]) {
    const { b } = u2bus(); b.boom = () => true;
    assert.throws(() => frameChannel(b, U2L, u2o("consumer", mode)), /post boom/, mode);
    assert.equal(b._t.get("lw:fc:sab").size, 0, mode + ": lw:fc:sab listeners left");
  }
});
test("U2-f3. T6 / R6 / A-1: a move adds the old producer's unread frames to dropped; lastFrame, received and hasNew restart", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto"));
  pump();
  for (let i = 1; i <= 3; i++) p.produce((s) => s.fill(i));
  c.read();                                   // frames 1..3: read 3, dropped 2
  p.produce(() => {}); p.produce(() => {});   // 2 more, unread: FRAMES 5
  p.dispose();
  const q = frameChannel(a, U2L, u2o("producer", "auto")); pump();
  assert.equal(c.dropped, 4, "2 + the 2 unread frames of the old producer");
  assert.equal(u2val(c), null, "read() is null until the new producer's first frame");
  assert.equal(c.hasNew, false);
  assert.equal(c.lastFrame, -1); assert.equal(c.received, 0);
  q.produce((s) => s.fill(7)); assert.equal(c.hasNew, true);
  q.produce((s) => s.fill(8));
  assert.equal(u2val(c), 8); assert.equal(c.lastFrame, 2, "the new memory's frame number");
  assert.equal(c.dropped, 5, "frame 1 of the new producer was never seen: 4 + 1");
});
test("U2-f4. V1 / R9: an answer to an older mark, arriving after a newer hello, adds nothing (total stays count)", () => {
  const { a, b, pump } = u2bus();
  const p = frameChannel(a, U2L, u2o("producer", "transfer", 3)); p.produce(() => {}); p.produce(() => {}); pump();   // 2 lost
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", 3));
  a.step();                                   // hello 1 -> mark 1 posted
  p.produce(() => {});
  b.post("lw:fc:hello", null);                // hello 2 follows; the answer to mark 1 is in between
  pump();
  assert.equal(p.free + (c.read() ? 1 : 0), 3, "free + held");
});
test("U2-f5. T2 / R9: the same answer twice adds nothing", () => {
  const { a, b, pump } = u2bus();
  const p = frameChannel(a, U2L, u2o("producer", "transfer", 2)); p.produce(() => {}); pump();
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", 2));
  a.step(); b.step();                         // hello in, mark out, mark in: the answer is queued for the producer
  const ans = a.q[0].d; pump();
  const f = p.free;
  p.produce(() => {}); p.produce(() => {});
  assert.equal(p.free, 0);
  b.post("lw:fc:hello", ans); a.step();       // the answer again
  assert.equal(p.free, 0, "a repeated answer allocated buffers (before: " + f + ")");
  void c;
});
test("U2-f6. T3 / R8: buffers that come back between hello and answer are counted (guard)", () => {
  const { a, b, pump } = u2bus();
  const p = frameChannel(a, U2L, u2o("producer", "transfer", 3)), c = frameChannel(b, U2L, u2o("consumer", "transfer", 3)); pump();
  p.produce(() => {}); p.produce(() => {}); p.produce(() => {});
  b.post("lw:fc:hello", null); pump();
  assert.equal(p.free + u2raws(a) + u2raws(b) + (c.read() ? 1 : 0), 3, "free + in flight + held");
});
test("U2-f7. V2 / R10 / A-9: a ring producer replaced while its consumer is kept: free never above count", () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", 3)); let p = frameChannel(a, U2L, u2o("producer", "transfer", 3)); pump();
  while (p.produce(() => {}));
  p.dispose(); p = frameChannel(a, U2L, u2o("producer", "transfer", 3));
  while (p.produce(() => {}));
  pump();
  assert.ok(p.free <= 3, "free " + p.free + " > count 3");
  void c;
});
test("U2-f8. V3 / R7: a consumer of another size, registered first, does not answer for ours (guard)", () => {
  const { a, b, pump } = u2bus();
  const c2 = frameChannel(b, U2L2, u2o("consumer", "transfer", 2)), c1 = frameChannel(b, U2L, u2o("consumer", "transfer", 2)), p = frameChannel(a, U2L, u2o("producer", "transfer", 2));
  pump(); p.produce(() => {}); pump(); b.post("lw:fc:hello", null); pump();
  assert.equal(p.free + (c1.read() ? 1 : 0), 2, "free + held");
  void c2;
});
test("U2-f9. R9: an answer that carries another byteLength is not ours (the producer's size check)", () => {
  const { a, b, pump } = u2bus();
  const p = frameChannel(a, U2L, u2o("producer", "transfer", 3)); p.produce(() => {}); p.produce(() => {}); pump();   // 2 lost
  b.post("lw:fc:hello", null); a.step();      // mark out
  const mark = a.other.q.find((m) => m.t === "lw:fc:sab").d.mark;
  a.q.length = 0; b.q.length = 0;
  b.post("lw:fc:hello", { mark, held: 0, byteLength: 999 }); a.step();
  assert.equal(p.free, 1, "an answer of another size allocated buffers");
});
test("U2-f10. T7 / R3 / W8-E1: a transfer consumer never takes shared memory, and gets the frame on the ring (fill 7 -> reads 7)", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "transfer")), p = frameChannel(a, U2L, u2o("producer", "auto"));
  p.produce((s) => s.fill(7)); pump();
  assert.equal(c.mode, "transfer"); assert.equal(u2val(c), 7);
});
test("U2-f11. T5 / R1: a throwing bye post stays inside dispose(); ENDED is set", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  let lane = null; b.on("lw:fc:sab", (m) => { if (m && m.sab && !lane) lane = m.sab; });
  const p = frameChannel(a, U2L, u2o("producer", "auto")); pump();
  a.boom = () => true;
  assert.doesNotThrow(() => p.dispose());
  assert.equal(new Int32Array(lane, 0, 4)[3] & 1, 1, "ENDED");
});
test("U2-f12. T8 / R1: disposed consumers leave the handle's registry", () => {
  const h = defineWorker(() => {});
  for (let i = 0; i < 10; i++) frameChannel(h, U2L, u2o("consumer", "auto")).dispose();
  assert.equal(h.__lwFc.size, 0);
});
test("U2-f13. T9 / R1: terminate() sets ENDED also when retireLanes() throws", { skip: !SAB_OK }, () => {
  const h = defineWorker(() => {}); const c = frameChannel(h, U2L, u2o("consumer", "auto"));
  const sab = new SharedArrayBuffer(16 + 32);
  h._onMessage({ data: { t: "lw:fc:sab", d: { sab, count: 2, byteLength: 16 } } });
  assert.equal(c.mode, "shared", "control: attached");
  h.__lwMb = { producer: [() => { throw new Error("x"); }], consumer: [] };
  try { h.terminate(); } catch { /* terminate() may throw it */ }
  h.__lwMb = undefined;
  assert.equal(new Int32Array(sab)[3] & 1, 1, "ENDED");
  c.dispose();
});
test("U2-f14. R14: a read() that meets a publish between its loads loses no frame (it may give one twice) (guard)", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump();
  p.produce((s) => s.fill(1));
  const load = Atomics.load;
  try {
    for (let at = 1; at <= 3; at++) {
      let n = 0; const v = 10 * at;
      Atomics.load = (...x) => { const r = load(...x); if (++n === at) { Atomics.load = load; p.produce((s) => s.fill(v)); } return r; };
      const g = u2val(c); Atomics.load = load;
      assert.ok(g === v || (c.hasNew && u2val(c) === v), "publish after load " + at + ": frame " + v + " lost (read gave " + g + ")");
      u2val(c);
    }
  } finally { Atomics.load = load; }
});
test("U2-f15. R8: a ring produce() with a mark open does not wait for the answer (guard)", () => {
  const { a, b, pump } = u2bus();
  const p = frameChannel(a, U2L, u2o("producer", "transfer", 3)); p.produce(() => {}); pump();
  b.post("lw:fc:hello", null); a.step();      // hello in: free 2 < 3, a mark is open, no answer yet
  assert.equal(p.produce(() => {}), true, "produce() with a mark open");
});
test("U2-f16. R3: a mark is not a bye: a consumer whose producer has ended does not answer a mark with a hello (no loop) (guard)", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump();
  const r = frameChannel(a, U2L2, u2o("producer", "transfer")); r.produce(() => {}); pump();
  p.dispose(); const n = pump(5000);
  assert.ok(n < 50, "messages: " + n);
  void c;
});
// Q1: the 1.4.0 peers also on a page without isolation (auto = ring, so a mark meets a 1.4.0 consumer), and in mixed orders.
test("U2-f17. Q1: 1.4.0 peers, plain page and isolated, both modes, five schedules each: same as 1.4.0 / 1.4.0 (guard)", { skip: !SAB_OK }, () => {
  const run = (P, C, coi, mode, ops) => {
    globalThis.crossOriginIsolated = coi;
    try {
      const { a, b, pump } = u2bus(), out = []; let p = null, c = null, n = 0;
      for (const x of ops) {
        if (x === "P") { if (p) p.dispose(); p = P.frameChannel(a, U2L, u2o("producer", mode, 2)); }
        else if (x === "C") { if (c) c.dispose(); c = C.frameChannel(b, U2L, u2o("consumer", mode, 2)); }
        else if (x === "+") out.push(p.produce((s) => s.fill(++n)) ? 1 : 0);
        else if (x === "r") out.push("r" + u2val(c));
        else if (x === ".") { if (pump(5000) >= 5000) out.push("STORM"); }
      }
      out.push("free" + p.free, c.mode);
      return out.join(",");
    } finally { delete globalThis.crossOriginIsolated; }
  };
  const NEW = { frameChannel };
  for (const coi of [false, true]) for (const mode of ["auto", "transfer"]) for (const ops of ["PC.+.r+.r+.r++.r", "CP.+.r+.r+.r++.r", "P++.C.+.r+.r", "CP.+.C.+.r+.r", "CP.+.rP.+.r+.r"]) {
    const ref = run(U2_OLD, U2_OLD, coi, mode, ops);
    assert.equal(run(NEW, U2_OLD, coi, mode, ops), ref, "new producer, 1.4.0 consumer: coi " + coi + " " + mode + " " + ops);
    assert.equal(run(U2_OLD, NEW, coi, mode, ops), ref, "1.4.0 producer, new consumer: coi " + coi + " " + mode + " " + ops);
  }
});
// ===========================================================================
// U3 (wave 7, lane F, F22): two ring producers of one size on one transport share the returned buffers; the old one
// transfers a buffer, the new one must not keep it detached, and its cap must not refuse the good buffers coming back.
// Expected values come from the plan's ASSERTIONS and from the pool rule (count buffers, none lost), by hand, never from a run.
// All use the deterministic bus, 16-byte frames (U2L), mode "transfer".
// ===========================================================================
const u3put = (p, v) => p.produce((s) => s.fill(v));
const u3try = (p, v) => { try { return u3put(p, v); } catch { return "T"; } };
// S0 (count 2): c, p1, pump; p1 sends 1 and 2, pump; p2 built; p1 sends 3, p2 sends 4 and 5, pump.
// Both pools then hold the same two buffers and c holds frame 5. S: S0, then p1 sends 6 and 7 with no pump (p2's pool is detached).
function u3S0() {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", 2)), p1 = frameChannel(a, U2L, u2o("producer", "transfer", 2)); pump();
  u3put(p1, 1); u3put(p1, 2); pump();
  const p2 = frameChannel(a, U2L, u2o("producer", "transfer", 2));
  u3put(p1, 3); u3put(p2, 4); u3put(p2, 5); pump();
  return { a, b, pump, c, p1, p2 };
}
const u3S = () => { const s = u3S0(); u3put(s.p1, 6); u3put(s.p1, 7); return s; };
// "writable n": n produce() calls with no pump all return true (v, v+1, ...); returns how many did
const u3writable = (p, v, n = 2) => { let w = 0; for (let i = 0; i < n; i++) if (u3try(p, v + i) === true) w++; return w; };
// the ArrayBuffer byteLength getter, counted (restored by the caller)
function u3watchLen(box) {
  const d = Object.getOwnPropertyDescriptor(ArrayBuffer.prototype, "byteLength"), g = d.get;
  Object.defineProperty(ArrayBuffer.prototype, "byteLength", { ...d, get() { box.n++; return g.call(this); } });
  return () => Object.defineProperty(ArrayBuffer.prototype, "byteLength", d);
}
const u3rng = (s) => () => { s = (s + 0x6D2B79F5) | 0; let t = Math.imul(s ^ (s >>> 15), 1 | s); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };

test("U3-1. a producer built while another lives and both sent frames: after the old one is disposed the new one sends every time and its last frame is read (24 cells, then 200 chained overlaps)", () => {
  let cells = 0, overlapped = 0;
  for (const count of [2, 3]) for (const [fa, fb] of [[0, 3], [3, 0], [1, 1], [3, 3]]) for (const end of ["keep", "new consumer", "new producer"]) {
    const tag = "count " + count + ", overlap frames " + fa + "/" + fb + ", " + end;
    const { a, b, pump } = u2bus(); let c = frameChannel(b, U2L, u2o("consumer", "transfer", count));
    const p1 = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
    for (let i = 0; i < 5; i++) { u3put(p1, i); pump(); c.read(); }
    let p2 = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
    let sent1 = 0, sent2 = 0;
    for (let i = 0; i < Math.max(fa, fb); i++) { if (i < fa && u3try(p1, 50 + i) === true) sent1++; if (i < fb && u3try(p2, 60 + i) === true) sent2++; pump(); c.read(); }
    assert.equal(sent1, fa, tag + ": the overlap really sent (p1)"); assert.ok(sent2 >= Math.min(fb, 1), tag + ": the overlap really sent (p2 sent " + sent2 + ")");
    if (sent1 && sent2) overlapped++;
    p1.dispose(); pump();
    if (end === "new consumer") { c.dispose(); c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); }
    if (end === "new producer") { p2.dispose(); p2 = frameChannel(a, U2L, u2o("producer", "transfer", count)); }
    pump();
    let ok = 0, thr = 0, last = null;
    for (let i = 1; i <= 20; i++) { const r = u3try(p2, 100 + i); if (r === true) ok++; else if (r === "T") thr++; pump(); const v = u2val(c); if (v !== null) last = v; }
    assert.equal(thr, 0, tag + ": produce() threw " + thr + " of 20 after p1.dispose()");
    assert.equal(ok, 20, tag + ": produce() true " + ok + " of 20");
    assert.equal(last, 120, tag + ": the last frame read");
    cells++;
  }
  assert.equal(cells, 24); assert.equal(overlapped, 12, "cells with both producers sending (the [1,1] and [3,3] ones)");
  // chained: each cycle builds the next producer, both send 3 frames, the old one ends, the new one's marker is read
  const { a, b, pump } = u2bus(), count = 3;
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); let p = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
  for (let cyc = 0; cyc < 200; cyc++) {
    const q = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
    for (let i = 0; i < 3; i++) { assert.equal(u3try(p, 10), true, "cycle " + cyc + ": old producer sends"); assert.equal(u3try(q, 20), true, "cycle " + cyc + ": new producer sends"); pump(); c.read(); }
    p.dispose(); pump(); p = q;
    const mark = 100 + (cyc % 100), r = u3try(p, mark); pump();
    assert.equal(r, true, "cycle " + cyc + ": produce() after the old one ended: " + r);
    assert.equal(u2val(c), mark, "cycle " + cyc + ": the marker frame is read");
    assert.ok(p.free <= count, "cycle " + cyc + ": free " + p.free + " > " + count);
  }
});

test("U3-2. a producer whose pool holds only detached buffers passes over: produce() is false and fill() does not run; with one live buffer it runs once and the frame arrives", () => {
  let runs = 0;
  const s = u3S();
  let r1; try { r1 = s.p2.produce((v) => { runs++; v.fill(8); }); } catch (e) { r1 = "threw " + e.message; }
  assert.equal(r1, false, "produce() on a pool of two detached buffers");
  assert.equal(runs, 0, "fill() ran on a detached buffer");
  assert.equal(s.p2.free, 0, "free after the pass-over");
  const t = u3S0(); u3put(t.p1, 6);                // one of the two buffers is gone, the other is live
  runs = 0;
  let r2; try { r2 = t.p2.produce((v) => { runs++; v.fill(8); }); } catch (e) { r2 = "threw " + e.message; }
  assert.equal(r2, true, "produce() with one detached and one live buffer");
  assert.equal(runs, 1, "fill() runs once");
  t.pump();
  assert.equal(u2val(t.c), 8, "the frame arrives");
});

test("U3-3. buffers that come back take the place of detached ones in the pool; the consumer kept (a: both detached, b: one detached)", () => {
  const s = u3S(); s.pump(); s.p1.dispose();
  assert.equal(s.p2.free, 2, "(a) free after the returns and p1.dispose()");
  assert.equal(u3writable(s.p2, 30), 2, "(a) writable");
  assert.equal(u3try(s.p2, 32), false, "(a) the third call, with no pump");
  s.pump(); assert.equal(u2val(s.c), 31, "(a) the last value is read");
  const t = u3S0(); u3put(t.p1, 6); t.pump(); t.p1.dispose();
  assert.equal(u3writable(t.p2, 40), 2, "(b) writable");
  t.pump(); assert.equal(u2val(t.c), 41, "(b) the last value is read");
});

// F23: a disposed consumer that held a frame says hello itself. These schedules need the new consumer's hello to be the first (a, b) or the second (c), so that one is dropped.
test("U3-4. a new consumer's hello counts only the live buffers: the producer gets back what is lost, and nothing it already has (a: both detached, b: one detached, c: a pool that is not full, a question still open)", () => {
  const s = u3S(); s.c.dispose(); s.a.q.length = 0; s.pump(); s.p1.dispose();
  const c2 = frameChannel(s.b, U2L, u2o("consumer", "transfer", 2)); s.pump();
  assert.equal(s.p2.free, 2, "(a) free after the new consumer");
  assert.equal(u3writable(s.p2, 30), 2, "(a) writable");
  s.pump(); assert.equal(u2val(c2), 31, "(a) the new consumer reads the last value");
  assert.equal(s.p2.free + 1, 2, "(a) free + held === count; free " + s.p2.free);
  const t = u3S0(); u3put(t.p1, 6); t.c.dispose(); t.a.q.length = 0; t.pump(); t.p1.dispose();
  const sizes = [], restore = u2watchAB(sizes); let c3;
  try { c3 = frameChannel(t.b, U2L, u2o("consumer", "transfer", 2)); t.pump(); } finally { restore(); }
  assert.equal(sizes.filter((n) => n === 16).length, 1, "(b) 16-byte ArrayBuffers allocated for building the consumer; sizes " + sizes);
  assert.equal(u3writable(t.p2, 40), 2, "(b) writable");
  void c3;
  // (c) p2 has one buffer out; a first hello is asked and never answered; then p1 sends the buffer p2 still lists; then the new consumer
  const u = u3S0(); u3put(u.p2, 8); u.c.dispose(); u.a.q.length = 0; u.b.post("lw:fc:hello", null); u.a.step(); u3put(u.p1, 6); u.pump(); u.p1.dispose();
  assert.equal(u.p2.free, 1, "(c) control: the pool is not full at the second hello");
  const c4 = frameChannel(u.b, U2L, u2o("consumer", "transfer", 2)); u.pump();
  assert.equal(u3writable(u.p2, 50), 2, "(c) writable");
  u.pump(); assert.equal(u2val(c4), 51, "(c) the new consumer reads the last value");
});

test("U3-5. a plain hello (no consumer behind it) makes the producers allocate no buffer; the old one ended, the new one still has two", () => {
  const s = u3S();
  s.b.post("lw:fc:hello", null);
  const sizes = [], restore = u2watchAB(sizes);
  try { s.a.step(); s.pump(); } finally { restore(); }
  assert.equal(sizes.filter((n) => n === 16).length, 0, "16-byte ArrayBuffers allocated on a guess; sizes " + sizes);
  s.p1.dispose();
  assert.equal(u3writable(s.p2, 30), 2, "writable");
});

test("U3-6. (guard) a lone producer pays nothing: 100 frames, produce() reads no byteLength, each returned buffer is read exactly once", () => {
  // count 3: one held, one in flight, so a buffer is in the pool at every return and a loop over the pool would be seen
  const { a, b, pump } = u2bus(), box = { n: 0 };
  const c = frameChannel(b, U2L, u2o("consumer", "transfer", 3)), p = frameChannel(a, U2L, u2o("producer", "transfer", 3)); pump();
  let returns = 0, inProduce = 0, inReturn = 0, badReturn = 0, noTrue = 0;
  const restore = u3watchLen(box);
  try {
    assert.equal(new ArrayBuffer(1).byteLength, 1); assert.equal(box.n, 1, "control: the counter sees a read");
    for (let i = 1; i <= 100; i++) {
      box.n = 0; const r = u3put(p, i); inProduce += box.n; if (r !== true) noTrue++;
      b.step();                                     // the frame reaches the consumer (and its recycle send)
      while (a.q.length) {
        const raw = !!a.q[0].raw; box.n = 0; a.step();
        if (raw) { returns++; inReturn += box.n; if (box.n !== 1) badReturn++; }
      }
    }
  } finally { restore(); }
  assert.equal(new ArrayBuffer(1).byteLength, 1); assert.equal(Object.getOwnPropertyDescriptor(ArrayBuffer.prototype, "byteLength").get.name, "get byteLength", "the getter is restored");
  assert.equal(noTrue, 0, "produce() was true every time");
  assert.ok(returns >= 98, "buffers returned: " + returns);
  assert.equal(inProduce, 0, "byteLength reads inside produce()");
  assert.equal(badReturn, 0, "returns that did not read exactly one byteLength (" + inReturn + " reads for " + returns + " returns)");
  void c;
});

test("U3-7. a fill() that detaches its own buffer: the error comes out, the buffer is not pooled; a fill() that throws without detaching changes nothing", () => {
  const count = 3, E = new Error("fill boom");
  const { a, b, pump } = u2bus();
  let c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); const p = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
  assert.equal(p.free, count, "control: a full pool");
  let runs = 0, got = null;
  try { p.produce((s) => { runs++; structuredClone(s.buffer, { transfer: [s.buffer] }); throw E; }); } catch (e) { got = e; }
  assert.equal(got, E, "the fill() error itself comes out, got " + got);
  assert.equal(runs, 1, "fill() ran once");
  assert.equal(p.free, 2, "free: the detached buffer is not pooled");
  for (let i = 1; i <= 8; i++) { assert.equal(u3try(p, i), true, "frame " + i); pump(); }
  assert.equal(u2val(c), 8, "the last frame is read");
  c.dispose(); c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); pump();
  assert.equal(p.free, 3, "free after a new consumer: the detached buffer is replaced");
  const f0 = p.free; let got2 = null, runs2 = 0;
  try { p.produce(() => { runs2++; throw E; }); } catch (e) { got2 = e; }
  assert.equal(got2, E, "a throwing fill() without detaching: the error itself"); assert.equal(runs2, 1);
  assert.equal(p.free, f0, "a throw without detaching leaves free unchanged");
});

// U3-8: seeded schedules, as in probe fuzz.mjs. Each schedule has its own seed; the structure (count, prefix), the ops and
// the survivor draw come from three independent streams of it. Failure text: row, schedule seed, step. Rows: replace x end
// (four) and a kept 1.4.0 consumer with no replacement.
test("U3-8. seeded fuzz, 5 rows x 300 schedules: two ring producers overlap, one survives: no throw, the last of 12 frames is read, writable + held >= count, free <= count at every step", () => {
  const rows = [[false, "keep", false], [false, "new consumer", false], [true, "keep", false], [true, "new consumer", false], [false, "keep", true]];
  const N = 300; let overlaps = 0, bothSent = 0, replaced = 0, survivors = [0, 0], schedules = 0;
  for (let ri = 0; ri < rows.length; ri++) {
    const [replace, end, old] = rows[ri], CH = old ? U2_OLD.frameChannel : frameChannel;
    for (let r = 0; r < N; r++) {
      const seed = (0x9E3779B1 * (ri * 1000 + r + 1)) >>> 0, rs = u3rng(seed), ro = u3rng(seed ^ 0x5bd1e995), rv = u3rng(seed ^ 0x1b873593);
      const ri_ = (g, n) => Math.floor(g() * n), count = 2 + ri_(rs, 3), pre = ri_(rs, 5), len = 4 + ri_(ro, 40), surv = ri_(rv, 2);
      const where = (step) => "row " + ri + " (replace " + replace + ", " + end + (old ? ", 1.4.0 consumer" : "") + ") seed " + seed + " count " + count + " step " + step + ": ";
      const { a, b, pump } = u2bus(); let c = CH(b, U2L, u2o("consumer", "transfer", count)); const p1 = frameChannel(a, U2L, u2o("producer", "transfer", count)); pump();
      let step = "prefix", back = 0; a.onRaw(() => { back++; });
      const chk = (ps) => { for (const q of ps) assert.ok(q.free <= count, where(step) + "free " + q.free + " > count"); };
      const put = (p, v) => { const x = u3try(p, v); assert.notEqual(x, "T", where(step) + "produce() threw"); return x; };
      for (let i = pre; i > 0; i--) { put(p1, 1); if (ro() < 0.5) a.step(); if (ro() < 0.5) b.step(); }
      const p2 = frameChannel(a, U2L, u2o("producer", "transfer", count));
      let s1 = 0, s2 = 0, back0 = -1;
      for (let i = 0; i < len; i++) {
        const k = ri_(ro, replace ? 11 : 10); step = "overlap " + i + " op " + k;
        if (k < 2) { if (put(p1, 2) === true) { s1++; } } else if (k < 4) { if (put(p2, 3) === true) { s2++; if (back0 < 0 && s1) back0 = back; } }
        else if (k < 6) a.step(); else if (k < 8) b.step(); else if (k < 10) c.read(); else { c.dispose(); c = CH(b, U2L, u2o("consumer", "transfer", count)); replaced++; }
        chk([p1, p2]);
      }
      if (s1 && s2) bothSent++; if (s1 && s2 && back > back0 && back0 >= 0) overlaps++;
      const [dead, live] = surv ? [p2, p1] : [p1, p2]; survivors[surv]++;
      step = "end"; dead.dispose();
      if (end === "new consumer") { c.dispose(); c = CH(b, U2L, u2o("consumer", "transfer", count)); }
      let last = null;
      for (let i = 1; i <= 12; i++) { step = "frame " + i; put(live, 100 + i); pump(); last = u2val(c); chk([live]); }
      assert.equal(last, 112, where("12") + "the last frame read is " + last);
      step = "at rest"; let w = 0; for (let i = 0; i < count + 2; i++) if (put(live, 9) === true) w++;
      const held = c.read() ? 1 : 0;
      assert.ok(w + held >= count, where(step) + "writable " + w + " + held " + held + " < count");
      schedules++;
    }
  }
  assert.equal(schedules, 1500);
  // not vacuous: both producers sent in the overlap, and a buffer came back to the transport after both had sent
  assert.ok(bothSent >= 600, "schedules in which both producers sent: " + bothSent + " of 1500");
  assert.ok(overlaps >= 300, "schedules in which a buffer came back after both had sent: " + overlaps + " of 1500");
  assert.ok(replaced >= 200, "consumers replaced inside overlaps: " + replaced);
  assert.ok(survivors[0] >= 600 && survivors[1] >= 600, "survivors p1 / p2: " + survivors);
});

// ===========================================================================
// W8-F23 (wave 8, lane A, F23): two consumers of one ring on one transport; a disposed consumer must ask for the buffer it
// held; a consumer must not send a buffer twice. Expected values come from the F23 plan's ASSERTIONS (tests W8-F23-1 .. 10)
// and the pool rule (count buffers, none lost, none made twice), by hand, never from a run. Deterministic bus (u2bus),
// 16-byte frames (U2L), mode "transfer". A local pump catches and counts the throws other than "user" (st.thr) and the
// "user" ones (st.user). "(guard)" = also passes on 9ee37b9a.
// ===========================================================================
function w8bus() {
  const s = u2bus(), st = { thr: 0, user: 0, last: "" };
  const step = (t) => { try { return t.step(); } catch (e) { if (e && e.message === "user") st.user++; else { st.thr++; st.last = String(e && e.message); } return true; } };
  const pump = (max = 1000) => { let n = 0; while (n < max && (s.a.q.length || s.b.q.length)) { if (step(s.a)) n++; if (step(s.b)) n++; } return n; };
  return { a: s.a, b: s.b, st, step, pump };
}
const w8cons = (b, count, onFrame) => frameChannel(b, U2L, onFrame ? { ...u2o("consumer", "transfer", count), onFrame } : u2o("consumer", "transfer", count));
const w8prod = (a, count) => frameChannel(a, U2L, u2o("producer", "transfer", count));
const w8n = (t, type) => t.posted.filter((x) => x === type).length;
const w8HELLO = "lw:fc:hello", w8MARK = "lw:fc:sab";
const w8built16 = (sizes) => sizes.filter((n) => n === 16).length;
// 20 frames 101 .. 120 from p, a pump after each, read through c: none throws, all true, the last read is 120
function w8tail(B, p, c, tag) {
  let ok = 0, thr = 0, last = null;
  for (let i = 1; i <= 20; i++) { const r = u3try(p, 100 + i); if (r === true) ok++; else if (r === "T") thr++; B.pump(); const v = u2val(c); if (v !== null) last = v; }
  assert.equal(thr, 0, tag + ": produce() threw " + thr + " of 20");
  assert.equal(B.st.thr, 0, tag + ": throws in the handlers: " + B.st.thr + " (" + B.st.last + ")");
  assert.equal(ok, 20, tag + ": produce() true " + ok + " of 20");
  assert.equal(last, 120, tag + ": the last frame read");
}
// c1 and c2 on one ring, `before` frames read by c1 alone, c2 built, `over` frames in the overlap, a pump after each
function w8overlap(count, before, over, tag) {
  const B = w8bus(), { a, b, pump } = B;
  const c1 = w8cons(b, count), p = w8prod(a, count); pump();
  for (let i = 0; i < before; i++) { assert.equal(u3try(p, 10 + i), true, tag + ": a frame before the overlap"); pump(); u2val(c1); }
  const c2 = w8cons(b, count); pump();
  const sizes = [], restore = u2watchAB(sizes), posts0 = a.posted.length + b.posted.length;
  let both = 0;
  try {
    for (let i = 0; i < over; i++) {
      assert.equal(u3try(p, 50 + i), true, tag + ": a frame in the overlap");
      pump();
      const v1 = u2val(c1), v2 = u2val(c2);
      assert.equal(v1, 50 + i, tag + ": c1 reads overlap frame " + i); assert.equal(v2, 50 + i, tag + ": c2 reads overlap frame " + i);
      both++;
    }
  } finally { restore(); }
  return { B, c1, c2, p, both, built: w8built16(sizes), posts: a.posted.length + b.posted.length - posts0 };
}

test("W8-F23-1. two consumers of one ring, the old one disposed: the new one goes on with no throw, 20 frames true, the last read, free === count - 1 (24 cells)", () => {
  let cells = 0, bothTotal = 0;
  for (const count of [2, 3]) for (const before of [0, 1, 3]) for (const over of [0, 1, 3, 8]) {
    const tag = "count " + count + ", " + before + " frames before, " + over + " in the overlap";
    const o = w8overlap(count, before, over, tag);
    assert.equal(o.B.st.thr, 0, tag + ": throws in the overlap: " + o.B.st.thr + " (" + o.B.st.last + ")");
    o.c1.dispose(); o.B.pump();
    w8tail(o.B, o.p, o.c2, tag + " after c1.dispose()");
    assert.equal(o.p.free, count - 1, tag + ": free at rest (c2 holds one)");
    bothTotal += o.both; cells++;
  }
  assert.equal(cells, 24);
  // non-vacuity: the overlap frames were really read by both (2 counts x 3 x (0 + 1 + 3 + 8) = 72); without them the cells prove only the lone case
  assert.equal(bothTotal, 72, "overlap frames read by both consumers");
});

test("W8-F23-2. two consumers of one ring, none disposed: both read every value, and from the pump after the second was built there are 0 typed messages and 0 ArrayBuffers built (24 cells)", () => {
  let cells = 0, bothTotal = 0;
  for (const count of [2, 3]) for (const before of [0, 1, 3]) for (const over of [0, 1, 3, 8]) {
    const tag = "count " + count + ", " + before + " frames before, " + over + " in the overlap";
    const o = w8overlap(count, before, over, tag);
    assert.equal(o.posts, 0, tag + ": typed messages in the overlap");
    assert.equal(o.built, 0, tag + ": 16-byte ArrayBuffers built in the overlap");
    assert.equal(o.B.st.thr, 0, tag + ": throws in the overlap: " + o.B.st.thr + " (" + o.B.st.last + ")");
    bothTotal += o.both; cells++;
  }
  assert.equal(cells, 24); assert.equal(bothTotal, 72, "overlap frames read by both consumers (non-vacuity)");
});

test("W8-F23-3. a consumer disposed with a frame held asks for it: the lost buffer is built once, nothing the others hold or have is built, and 20 frames then flow ((a) .. (d))", () => {
  const dispose = (B, c) => { const sizes = [], restore = u2watchAB(sizes); try { c.dispose(); B.pump(); } finally { restore(); } return w8built16(sizes); };
  for (const count of [2, 3]) {
    // (a) c1 holds a frame, c2 none: the one buffer is built
    let B = w8bus(), { a, b, pump } = B, c1 = w8cons(b, count), p = w8prod(a, count); pump();
    u3put(p, 1); pump(); assert.equal(u2val(c1), 1, "(a) control: c1 holds frame 1");
    let c2 = w8cons(b, count); pump(); assert.equal(u2val(c2), null, "(a) control: c2 holds none");
    assert.equal(dispose(B, c1), 1, "(a) count " + count + ": 16-byte ArrayBuffers built");
    assert.equal(p.free, count, "(a) count " + count + ": free");
    w8tail(B, p, c2, "(a) count " + count);
    // (d) both hold a live frame: nothing is lost
    B = w8bus(); ({ a, b, pump } = B); c1 = w8cons(b, count); c2 = w8cons(b, count); p = w8prod(a, count); pump();
    u3put(p, 1); pump(); assert.equal(u2val(c1), 1, "(d) control: c1 holds it"); assert.equal(u2val(c2), 1, "(d) control: c2 holds it");
    assert.equal(dispose(B, c1), 0, "(d) count " + count + ": 16-byte ArrayBuffers built");
    assert.equal(p.free, count - 1, "(d) count " + count + ": free");
    w8tail(B, p, c2, "(d) count " + count);
  }
  {
    // (b) count 3: c1 holds one, two more are in flight to it when it is disposed: one is built, c2 reads the newest
    const B = w8bus(), { a, b, pump } = B, c1 = w8cons(b, 3), p = w8prod(a, 3); pump();
    u3put(p, 1); pump(); assert.equal(u2val(c1), 1, "(b) control: c1 holds frame 1");
    const c2 = w8cons(b, 3); pump();
    assert.equal(u3try(p, 2), true); assert.equal(u3try(p, 3), true); assert.equal(p.free, 0, "(b) control: all three buffers are out");
    assert.equal(dispose(B, c1), 1, "(b) 16-byte ArrayBuffers built");
    assert.equal(p.free, 2, "(b) free (c2 holds the newest)");
    assert.equal(u2val(c2), 3, "(b) c2 reads the newest");
    w8tail(B, p, c2, "(b)");
  }
  {
    // (c) count 2: both hold the same frame and the user transferred its buffer away: one is built (the other buffer is the live one)
    const B = w8bus(), { a, b, pump } = B, c1 = w8cons(b, 2), c2 = w8cons(b, 2), p = w8prod(a, 2); pump();
    u3put(p, 1); pump();
    const v = c1.read(); assert.equal(v[0], 1, "(c) control: c1 holds frame 1"); assert.equal(u2val(c2), 1, "(c) control: c2 holds it too");
    structuredClone(v.buffer, { transfer: [v.buffer] });
    assert.equal(v.length, 0, "(c) control: the buffer is gone");
    assert.equal(dispose(B, c1), 1, "(c) 16-byte ArrayBuffers built");
    assert.equal(p.free, 2, "(c) free");
    w8tail(B, p, c2, "(c)");
  }
});

test("W8-F23-4. the first consumer's onFrame throws \"user\" at value 2 so the second never gets it: after c1.dispose() the lost buffer is built (free 2) and 20 frames flow", () => {
  const B = w8bus(), { a, b, pump } = B;
  const c1 = w8cons(b, 2, (v) => { if (v[0] === 2) throw new Error("user"); }), c2 = w8cons(b, 2), p = w8prod(a, 2); pump();
  u3put(p, 1); pump(); assert.equal(u2val(c1), 1, "control: c1 holds frame 1"); assert.equal(u2val(c2), 1, "control: c2 holds frame 1");
  u3put(p, 2); pump();
  assert.equal(B.st.user, 1, "control: the handler of c1 threw \"user\" once");
  assert.notEqual(u2val(c2), 2, "control: c2 never got frame 2");
  c1.dispose(); pump();
  assert.equal(p.free, 2, "free after c1.dispose() (count 2, c2 holds none that is live)");
  w8tail(B, p, c2, "after c1.dispose()");
});

test("W8-F23-5. the typed messages of dispose() are bounded: (a) lone, held a frame: 1 hello, 1 mark, then silence; one survivor: 2 hellos, 1 mark; (b) no frame: 0; (c) shared: 0; (d) bare transport: no throw; (e) post() without on(): 0 posts", () => {
  const delta = (B, f) => { const { a, b } = B, h0 = w8n(b, w8HELLO), m0 = w8n(a, w8MARK), t0 = a.posted.length + b.posted.length; const n = f(); return { h: w8n(b, w8HELLO) - h0, m: w8n(a, w8MARK) - m0, t: a.posted.length + b.posted.length - t0, n }; };
  { // (a) lone
    const B = w8bus(), c = w8cons(B.b, 2), p = w8prod(B.a, 2); B.pump(); u3put(p, 1); B.pump(); assert.equal(u2val(c), 1, "(a) control: it holds a frame");
    const d = delta(B, () => { c.dispose(); return B.pump(5000); });
    assert.ok(d.n < 50, "(a) messages after dispose(): " + d.n); assert.equal(d.h, 1, "(a) hellos"); assert.equal(d.m, 1, "(a) marks");
    const e = delta(B, () => { c.dispose(); return B.pump(5000); });
    assert.equal(e.t, 0, "(a) a second dispose() posted " + e.t); assert.equal(e.n, 0, "(a) a second dispose() set " + e.n + " messages going");
    // with one survivor, which answers the mark with a hello of its own
    const C = w8bus(), c1 = w8cons(C.b, 2), c2 = w8cons(C.b, 2), q = w8prod(C.a, 2); C.pump(); u3put(q, 1); C.pump();
    assert.equal(u2val(c1), 1, "(a) control: c1 holds a frame"); assert.equal(u2val(c2), 1, "(a) control: c2 holds a frame");
    const f = delta(C, () => { c1.dispose(); return C.pump(5000); });
    assert.ok(f.n < 50, "(a) survivor: messages after dispose(): " + f.n); assert.equal(f.h, 2, "(a) survivor: hellos"); assert.equal(f.m, 1, "(a) survivor: marks");
    assert.equal(C.st.thr, 0, "(a) throws"); assert.equal(B.st.thr, 0);
  }
  { // (b) never had a frame
    const B = w8bus(), c = w8cons(B.b, 2), p = w8prod(B.a, 2); B.pump(); void p;
    const d = delta(B, () => { c.dispose(); return B.pump(5000); });
    assert.equal(d.t, 0, "(b) typed messages from the dispose() of a consumer with no frame"); assert.equal(d.n, 0, "(b) messages");
  }
  if (SAB_OK) { // (c) shared
    const B = w8bus(), c = frameChannel(B.b, U2L, u2o("consumer", "auto")), p = frameChannel(B.a, U2L, u2o("producer", "auto")); B.pump();
    assert.equal(c.mode, "shared", "(c) control: attached"); p.produce((s) => s.fill(5)); assert.equal(u2val(c), 5, "(c) control: it read a frame");
    const d = delta(B, () => { c.dispose(); return B.pump(5000); });
    assert.equal(d.t, 0, "(c) typed messages from the dispose() of a shared consumer"); assert.equal(d.n, 0, "(c) messages");
  }
  { // (d) bare transport: { send, onRaw } only
    const mk = () => ({ _r: new Set(), q: [], other: null, onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
      send(buf) { const ab = buf instanceof ArrayBuffer ? buf : buf.buffer; this.other.q.push(structuredClone(ab, { transfer: [ab] })); },
      step() { const m = this.q.shift(); if (!m) return false; [...this._r].forEach((f) => f(m)); return true; } });
    const a = mk(), b = mk(); a.other = b; b.other = a;
    const c = frameChannel(b, U2L, u2o("consumer", "transfer", 2)), p = frameChannel(a, U2L, u2o("producer", "transfer", 2));
    u3put(p, 1); b.step(); assert.equal(u2val(c), 1, "(d) control: it holds a frame");
    assert.doesNotThrow(() => c.dispose(), "(d) dispose() on a bare transport"); assert.doesNotThrow(() => c.dispose(), "(d) a second dispose()");
  }
  { // (e) post() but no on()
    let posts = 0;
    const mk = () => ({ _r: new Set(), q: [], other: null, onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); }, post() { posts++; },
      send(buf) { const ab = buf instanceof ArrayBuffer ? buf : buf.buffer; this.other.q.push(structuredClone(ab, { transfer: [ab] })); },
      step() { const m = this.q.shift(); if (!m) return false; [...this._r].forEach((f) => f(m)); return true; } });
    const a = mk(), b = mk(); a.other = b; b.other = a;
    const c = frameChannel(b, U2L, u2o("consumer", "transfer", 2)), p = frameChannel(a, U2L, u2o("producer", "transfer", 2));
    u3put(p, 1); b.step(); assert.equal(u2val(c), 1, "(e) control: it holds a frame");
    c.dispose();
    assert.equal(posts, 0, "(e) posts on a transport with no on()");
  }
});

test("W8-F23-6. the ask of dispose() comes after the teardown and stays inside dispose(): a throwing post is called once with 0 raw and 0 sab listeners and read() null; a throwing raw off() comes out, the hello is still posted, the sab listener is gone", () => {
  { // post throws on the plain hello
    const B = w8bus(), { a, b, pump } = B, c = w8cons(b, 2), p = w8prod(a, 2); pump(); u3put(p, 1); pump(); assert.equal(u2val(c), 1, "control: it holds a frame");
    const seen = [];
    b.boom = (t, d) => { if (t === w8HELLO && (d === null || d === undefined)) { seen.push({ raw: b._r.size, sab: b._t.has(w8MARK) ? b._t.get(w8MARK).size : 0, read: c.read() }); return true; } return false; };
    assert.doesNotThrow(() => c.dispose(), "dispose() with a throwing post");
    assert.equal(seen.length, 1, "the plain hello was attempted " + seen.length + " times");
    assert.equal(seen[0].raw, 0, "raw listeners left when the hello was posted"); assert.equal(seen[0].sab, 0, "lw:fc:sab listeners left when the hello was posted");
    assert.equal(seen[0].read, null, "read() when the hello was posted");
  }
  { // raw off() throws
    const B = w8bus(), { a, b, pump } = B, E = new Error("off boom"), orig = b.onRaw;
    let offBoom = false;
    b.onRaw = function (fn) { const off = orig.call(b, fn); return () => { off(); if (offBoom) throw E; }; };
    const c = w8cons(b, 2), p = w8prod(a, 2); pump(); u3put(p, 1); pump(); assert.equal(u2val(c), 1, "control: it holds a frame");
    const h0 = w8n(b, w8HELLO); let got = null;
    offBoom = true;
    try { c.dispose(); } catch (e) { got = e; }
    assert.equal(got, E, "the error of off() comes out of dispose(), got " + got);
    assert.equal(w8n(b, w8HELLO) - h0, 1, "the hello is still posted");
    assert.equal(b._t.has(w8MARK) ? b._t.get(w8MARK).size : 0, 0, "the lw:fc:sab listener is gone");
  }
  { // the off() of the sab listener throws
    const B = w8bus(), { a, b, pump } = B, E = new Error("sab off boom"), orig = b.on;
    let offBoom = false;
    b.on = function (t, fn) { const off = orig.call(b, t, fn); return () => { off(); if (offBoom) throw E; }; };
    const c = w8cons(b, 2), p = w8prod(a, 2); pump(); u3put(p, 1); pump(); assert.equal(u2val(c), 1, "control: it holds a frame");
    const h0 = w8n(b, w8HELLO); let got = null;
    offBoom = true;
    try { c.dispose(); } catch (e) { got = e; }
    assert.equal(got, E, "the error of the sab listener's off() comes out of dispose(), got " + got);
    assert.equal(w8n(b, w8HELLO) - h0, 1, "the hello is still posted"); assert.equal(b._r.size, 0, "raw listeners left");
  }
});

test("W8-F23-7. (guard) what dispose() must not change: a held view stays readable; the survivor reads; another size builds nothing; a shared pair beside a ring pair stays quiet; a throwing send() on a live buffer comes out and keeps frame 1", () => {
  { // (a) a view read before dispose() stays readable
    const B = w8bus(), c = w8cons(B.b, 2), p = w8prod(B.a, 2); B.pump(); u3put(p, 7); B.pump();
    const v = c.read(); assert.equal(v[0], 7, "control"); c.dispose(); B.pump();
    assert.equal(v.length, 4, "(a) the view's length after dispose()"); assert.equal(v[0], 7, "(a) the value in the view after dispose()");
  }
  { // (b) the survivor reads (read() and readInto()) after c1.dispose()
    const B = w8bus(), c1 = w8cons(B.b, 2), c2 = w8cons(B.b, 2), p = w8prod(B.a, 2); B.pump(); u3put(p, 9); B.pump();
    c1.dispose(); B.pump();
    assert.equal(u2val(c2), 9, "(b) read()"); const dst = new Float32Array(4);
    assert.equal(c2.readInto(dst), true, "(b) readInto()"); assert.equal(dst[0], 9, "(b) readInto() copied the frame");
  }
  { // (c) two sizes: rebuilding the consumer of the second size, 100 times, builds nothing of the first
    const B = w8bus(), { a, b, pump } = B, L1 = { stride: 1, capacity: 1 }, L2 = { stride: 1, capacity: 2 };   // 4 and 8 bytes
    const p1 = frameChannel(a, L1, u2o("producer", "transfer", 2)), p2 = frameChannel(a, L2, u2o("producer", "transfer", 2)), c1 = frameChannel(b, L1, u2o("consumer", "transfer", 2));
    pump(); p1.produce((s) => s.fill(1)); pump(); assert.equal(p1.free, 1, "(c) control: c1 holds one of the 2 buffers");
    const sizes = [], restore = u2watchAB(sizes); let held = 0;
    try { for (let i = 0; i < 100; i++) { const c2 = frameChannel(b, L2, u2o("consumer", "transfer", 2)); pump(); p2.produce((s) => s.fill(i)); pump(); if (c2.read()) held++; c2.dispose(); pump(); } } finally { restore(); }
    assert.equal(held, 100, "(c) control: the rebuilt consumer held a frame when disposed");
    assert.equal(sizes.filter((n) => n === 4).length, 0, "(c) ArrayBuffers of the first size built"); assert.equal(p1.free, 1, "(c) the first pool is unchanged");
    assert.ok(p2.free <= 2, "(c) second pool free " + p2.free); assert.equal(B.st.thr, 0, "(c) throws"); void c1;
  }
  if (SAB_OK) { // (d) shared pair beside a ring pair, the ring consumer disposed, the shared producer live and then ended
    const B = w8bus(), { a, b, pump } = B;
    const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto"));
    const d = frameChannel(b, U2L2, u2o("consumer", "transfer")), r = frameChannel(a, U2L2, u2o("producer", "transfer")); pump();
    assert.equal(c.mode, "shared", "(d) control: the shared pair attached");
    r.produce((s) => s.fill(1)); p.produce((s) => s.fill(7)); pump(); assert.ok(d.read(), "(d) control: the ring consumer holds a frame"); assert.equal(u2val(c), 7, "(d) control: the shared frame");
    d.dispose(); const n1 = pump(5000); p.dispose(); const n2 = pump(5000);
    assert.ok(n1 < 50 && n2 < 50, "(d) messages: " + n1 + " after the ring dispose(), " + n2 + " after the end");
    assert.equal(c.mode, "shared", "(d) the shared consumer's mode"); assert.equal(u2val(c), 7, "(d) the shared consumer still reads its last frame");
  }
  { // (e) a send() that throws on a live buffer: the error comes out, frame 1 stays
    const B = w8bus(), { a, b, pump } = B, E = new Error("send boom"), c = w8cons(b, 2), p = w8prod(a, 2); pump();
    u3put(p, 1); pump(); const v = c.read(); assert.equal(v[0], 1, "control: frame 1 held");
    const send = b.send; b.send = function () { throw E; };
    u3put(p, 2); let got = null;
    try { b.step(); } catch (e) { got = e; } finally { b.send = send; }
    assert.equal(got, E, "the error of send() comes out, got " + got);
    assert.equal(v.length, 4, "frame 1's buffer is still live"); assert.equal(u2val(c), 1, "frame 1 stays");
  }
});

test("W8-F23-8. a consumer disposed inside an onFrame, at value 3 (c1's own, c1's disposing c2, c2's disposing c1), count 2 and 3: 0 throws, 0 ArrayBuffers built, 20 frames read, free === count - 1", () => {
  let cells = 0;
  for (const count of [2, 3]) for (const who of ["c1 disposes c1", "c1 disposes c2", "c2 disposes c1"]) {
    const tag = "count " + count + ", " + who, B = w8bus(), { a, b, pump } = B; let c1 = null, c2 = null, fired = 0;
    const act = (v, me) => { if (v[0] === 3 && ((who === "c1 disposes c1" && me === 1) || (who === "c1 disposes c2" && me === 1) || (who === "c2 disposes c1" && me === 2))) { fired++; (who === "c1 disposes c2" ? c2 : c1).dispose(); } };
    c1 = w8cons(b, count, (v) => act(v, 1)); c2 = w8cons(b, count, (v) => act(v, 2)); const p = w8prod(a, count); pump();
    const surv = who === "c1 disposes c2" ? c1 : c2, sizes = [], restore = u2watchAB(sizes);
    try {
      u3put(p, 1); pump(); u3put(p, 2); pump(); assert.equal(u2val(c2), 2, tag + ": control: both read frame 2"); assert.equal(u2val(c1), 2);
      u3put(p, 3); pump(); assert.equal(fired, 1, tag + ": control: the dispose ran inside the onFrame once");
      let ok = 0, read = 0;
      for (let i = 1; i <= 20; i++) { if (u3try(p, 100 + i) === true) ok++; pump(); if (u2val(surv) === 100 + i) read++; }
      assert.equal(ok, 20, tag + ": produce() true"); assert.equal(read, 20, tag + ": frames read by the survivor");
    } finally { restore(); }
    assert.equal(B.st.thr, 0, tag + ": throws: " + B.st.thr + " (" + B.st.last + ")");
    assert.equal(w8built16(sizes), 0, tag + ": 16-byte ArrayBuffers built");
    assert.equal(p.free, count - 1, tag + ": free at rest"); cells++;
  }
  assert.equal(cells, 6);
});

test("W8-F23-9. seeded fuzz, 4 rows x 300 (one or two producers x plain or throwing onFrame), 1 to 3 consumers, one survivor: no throw, the last of 12 frames read, writable + held >= count (=== with one producer), free <= count at every step, the pump never at its cap", () => {
  const rows = [[1, false], [1, true], [2, false], [2, true]], N = 300, CAP = 1000;
  let schedules = 0, multi = 0, heldDisposed = 0, userThrows = 0, bothSent = 0, exact = 0;
  for (let ri = 0; ri < rows.length; ri++) {
    const [np, thrw] = rows[ri];
    for (let r = 0; r < N; r++) {
      const seed = Math.imul(0x85EBCA6B, ri * 1000 + r + 1) >>> 0;
      const rs = u3rng(seed), ro = u3rng(seed ^ 0x5bd1e995), rv = u3rng(seed ^ 0x1b873593), rt = u3rng(seed ^ 0x27d4eb2f);   // four independent streams
      const I = (g, n) => Math.floor(g() * n), count = 2 + I(rs, 3), nc = 1 + I(rs, 3), pre = I(rs, 4), surv = I(rv, nc), deadP = I(rv, 2), len = 4 + I(ro, 30);
      const where = (step) => "row " + ri + " seed " + seed + " count " + count + " consumers " + nc + " survivor " + surv + " step " + step + ": ";
      const B = w8bus(), { a, b } = B; let step = "build", live = thrw;
      const pump = () => { const n = B.pump(CAP); assert.ok(n < CAP, where(step) + "the pump reached its cap"); return n; };
      const cs = []; for (let i = 0; i < nc; i++) cs.push(w8cons(b, count, thrw ? () => { if (live && rt() < 0.25) throw new Error("user"); } : undefined));
      const p1 = w8prod(a, count); pump();
      const ps = [p1], chk = () => { for (const q of ps) assert.ok(q.free <= count, where(step) + "free " + q.free + " > count"); };
      const put = (p, v) => { const x = u3try(p, v); assert.notEqual(x, "T", where(step) + "produce() threw"); return x; };
      step = "prefix"; for (let i = pre; i > 0; i--) { put(p1, 1); if (ro() < 0.5) B.step(a); if (ro() < 0.5) B.step(b); }
      let p2 = null; if (np === 2) { p2 = w8prod(a, count); ps.push(p2); }
      const alive = cs.map(() => true); let s1 = 0, s2 = 0;
      for (let i = 0; i < len; i++) {
        const k = I(ro, 12); step = "overlap " + i + " op " + k;
        if (k < 3) { if (put(p1, 2) === true) s1++; } else if (k < 5) { if (put(p2 || p1, 3) === true && p2) s2++; }
        else if (k < 7) B.step(a); else if (k < 9) B.step(b); else if (k < 10) { const j = I(ro, nc); if (alive[j]) cs[j].read(); }
        else if (k < 11) { const j = I(ro, nc); if (j !== surv && alive[j]) { if (cs[j].read()) heldDisposed++; cs[j].dispose(); alive[j] = false; } }
        else { B.step(a); B.step(b); }
        chk();
      }
      live = false; if (alive.filter(Boolean).length >= 2) multi++; if (s1 && s2) bothSent++;
      step = "end"; for (let j = 0; j < nc; j++) if (j !== surv && alive[j]) { if (cs[j].read()) heldDisposed++; cs[j].dispose(); alive[j] = false; }
      let liveP = p1; if (p2) { const [dead, keep] = deadP ? [p2, p1] : [p1, p2]; dead.dispose(); ps.splice(ps.indexOf(dead), 1); liveP = keep; }
      pump();
      let last = null;
      for (let i = 1; i <= 12; i++) { step = "frame " + i; put(liveP, 100 + i); pump(); last = u2val(cs[surv]); chk(); }
      assert.equal(last, 112, where("12") + "the last frame read is " + last);
      step = "at rest"; let w = 0; for (let i = 0; i < count + 2; i++) if (put(liveP, 9) === true) w++;
      const held = cs[surv].read() ? 1 : 0;
      if (np === 1) { assert.equal(w + held, count, where(step) + "writable " + w + " + held " + held + " !== count"); exact++; }
      else assert.ok(w + held >= count, where(step) + "writable " + w + " + held " + held + " < count");
      userThrows += B.st.user; assert.equal(B.st.thr, 0, where(step) + "throws: " + B.st.thr + " (" + B.st.last + ")");
      schedules++;
    }
  }
  assert.equal(schedules, 1200); assert.equal(exact, 600);
  // not vacuous (floors from the generator: 2/3 of the schedules draw >= 2 consumers, a quarter of the deliveries throw in the throwing rows):
  assert.ok(multi >= 500, "schedules with >= 2 consumers alive at the end of the overlap: " + multi + " of 1200");
  assert.ok(heldDisposed >= 300, "consumers disposed while holding a frame: " + heldDisposed);
  assert.ok(userThrows >= 300, "onFrame throws that reached the pump: " + userThrows);
  assert.ok(bothSent >= 300, "two-producer schedules in which both producers sent: " + bothSent + " of 600");
});

test("W8-F23-10. a lone consumer, count 3, the user transfers away every frame's buffer: 3 frames read, 0 throws, the 4th produce() is false; after dispose() and a new consumer it reads 99 and free is 2", () => {
  const B = w8bus(), { a, b, pump } = B, c = w8cons(b, 3), p = w8prod(a, 3); pump(); let read = 0;
  for (let i = 1; i <= 3; i++) {
    assert.equal(u3try(p, i), true, "frame " + i + " sent"); pump();
    const v = c.read(); assert.ok(v && v[0] === i, "frame " + i + " read"); read++;
    structuredClone(v.buffer, { transfer: [v.buffer] });
  }
  assert.equal(read, 3, "frames read"); assert.equal(B.st.thr, 0, "throws: " + B.st.thr + " (" + B.st.last + ")");
  assert.equal(u3try(p, 4), false, "the 4th produce(): every buffer is gone");
  c.dispose(); const c2 = w8cons(b, 3); pump();
  assert.equal(u3try(p, 99), true, "produce() after the new consumer"); pump();
  assert.equal(u2val(c2), 99, "the new consumer reads 99"); assert.equal(p.free, 2, "free (count 3, the new consumer holds one)");
  assert.equal(B.st.thr, 0, "throws after the new consumer: " + B.st.thr + " (" + B.st.last + ")");
});

test("W8-F23-11. the rules hold for a consumer in mode \"auto\" that runs on the ring and for a frame nobody has read: no throw and `dropped` counted in the overlap, the lost buffer built at dispose(), a detached frame not counted as held (4 cells)", () => {
  let cells = 0;
  for (const mode of ["transfer", "auto"]) for (const seen of [true, false]) {
    const tag = mode + (seen ? ", frames read" : ", no frame read"), look = (c) => { if (seen) c.read(); };
    const mk = (b, onFrame) => frameChannel(b, U2L, { ...u2o("consumer", mode, 2), onFrame });
    { // both alive: the second one takes every frame and counts what it did not read
      const B = w8bus(), c1 = mk(B.b), c2 = mk(B.b), p = w8prod(B.a, 2); B.pump();
      for (let i = 1; i <= 4; i++) { assert.equal(u3try(p, i), true, tag + ": frame " + i + " sent"); B.pump(); look(c1); look(c2); }
      assert.equal(c2.mode, "transfer", tag + ": control: on the ring"); assert.equal(B.st.thr, 0, tag + ": throws in the overlap: " + B.st.last);
      assert.equal(c2.received, 4, tag + ": frames the second one took"); assert.equal(c2.dropped, seen ? 0 : 3, tag + ": dropped of the second one");
    }
    { // the old one holds a frame, the new one none
      const B = w8bus(), c1 = mk(B.b), p = w8prod(B.a, 2); B.pump(); u3put(p, 1); B.pump(); look(c1); assert.equal(c1.received, 1, tag + ": control: c1 holds frame 1");
      const c2 = mk(B.b); B.pump(); c1.dispose(); B.pump();
      assert.equal(p.free, 2, tag + ": free after c1.dispose()"); w8tail(B, p, c2, tag);
    }
    { // the old one's onFrame throws at value 2: the new one stays on frame 1, which is detached
      const B = w8bus(), c1 = mk(B.b, (v) => { if (v[0] === 2) throw new Error("user"); }), c2 = mk(B.b), p = w8prod(B.a, 2); B.pump();
      u3put(p, 1); B.pump(); look(c2); u3put(p, 2); B.pump(); assert.equal(B.st.user, 1, tag + ": control: \"user\" once"); assert.equal(c2.received, 1, tag + ": control: c2 never got frame 2");
      c1.dispose(); B.pump();
      assert.equal(p.free, 2, tag + ": free, c2 holds a detached frame"); w8tail(B, p, c2, tag + ", detached");
    }
    cells++;
  }
  assert.equal(cells, 4);
});

// ===========================================================================
// W8-E1 (wave 8, lane E1: E-1 + E-3): the two ends of a frameChannel may differ in `count` and `mode`; a "transfer" consumer
// refuses shared memory and the producer goes to the ring; a consumer follows an ended producer and answers its mark; both ends
// listen before they post; FRAMES is compared by `| 0` and shown unsigned. Expected values come from the E1 plan's ASSERTIONS
// (W8-E1-1 .. 16) and the pool rule (count buffers, none lost), by hand, never from a run. Deterministic FIFO bus (u2bus) or the
// synchronous bus e1sync(live) (a post() / send() reaches the other side's listeners at once; live = the listener Set is
// iterated as it is, as WorkerHandle does, else over a copy). 16-byte frames (U2L). "(guard)" = also passes on the old engine.
// ===========================================================================
function e1sync(live) {
  const mk = () => ({
    posted: [], sent: 0, _r: new Set(), _t: new Map(), q: [], other: null, boom: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    send(buf) {
      const ab = buf instanceof ArrayBuffer ? buf : buf.buffer; this.sent++;
      const c = structuredClone(ab, { transfer: [ab] }), l = this.other._r;
      (live ? l : [...l]).forEach((f) => f(c));
    },
    on(t, fn) { let s = this._t.get(t); if (!s) this._t.set(t, s = new Set()); s.add(fn); return () => s.delete(fn); },
    post(t, d) {
      if (this.boom && this.boom(t, d)) throw new Error("post boom");
      this.posted.push(t);
      const c = structuredClone(d), s = this.other._t.get(t);
      if (s) (live ? s : [...s]).forEach((f) => f(c));
    },
    step() { return false; }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a;
  return { a, b, pump: () => 0 };
}
// the header of the first offer a transport hears (H[2] = FRAMES, H[3] = LIFE), caught before any producer is built
function e1H(b) { const o = { H: null }; b.on("lw:fc:sab", (m) => { if (m && m.sab && !o.H) o.H = new Int32Array(m.sab, 0, 4); }); return o; }
const e1held = (c) => (c.read() ? 1 : 0);
const e1listeners = (t, type) => (t._t.get(type) ? t._t.get(type).size : 0);
// every bus form: FIFO, and the synchronous one over a copy and over the live Set
const E1BUS = [["fifo", () => u2bus()], ["sync", () => e1sync(false)], ["sync-live", () => e1sync(true)]];
const E1SYNC = E1BUS.slice(1);
const E1CAP = 300;   // a cap on every hand-made loop, so an endless exchange fails and does not hang

test("W8-E1-1. a \"transfer\" consumer and an \"auto\" producer (both build orders, count 2 and 3, 0 / 1 / 3 frames before the first pump): both on the ring, the newest frame resent, 3 and 2 typed posts, 10 frames flow", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const order of ["c-first", "p-first"]) for (const count of [2, 3]) for (const k of [0, 1, 3]) {
    const tag = order + ", count " + count + ", " + k + " frames before the pump";
    const { a, b, pump } = u2bus(); let c, p;
    if (order === "c-first") { c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); p = frameChannel(a, U2L, u2o("producer", "auto", count)); }
    else { p = frameChannel(a, U2L, u2o("producer", "auto", count)); c = frameChannel(b, U2L, u2o("consumer", "transfer", count)); }
    for (let i = 1; i <= k; i++) assert.equal(u3try(p, i), true, tag + ": frame " + i + " before the pump");
    pump();
    assert.equal(p.mode, "transfer", tag + ": p.mode"); assert.equal(p.shared, false, tag + ": p.shared");
    assert.equal(c.mode, "transfer", tag + ": c.mode"); assert.equal(p.published, k, tag + ": published after the pump");
    assert.equal(a.posted.length, 3, tag + ": typed posts of the producer side"); assert.equal(b.posted.length, 2, tag + ": typed posts of the consumer side");
    if (k > 0) {
      assert.equal(c.received, 1, tag + ": the newest frame arrived once"); assert.equal(u2val(c), k, tag + ": c reads the newest frame");
      assert.equal(p.free, count - 1, tag + ": free after the resend");
    }
    for (let i = 1; i <= 10; i++) {
      assert.equal(u3try(p, 100 + i), true, tag + ": ring frame " + i); pump();
      assert.equal(u2val(c), 100 + i, tag + ": ring frame " + i + " read");
    }
    assert.equal(p.published, k + 10, tag + ": published"); assert.equal(p.free + e1held(c), count, tag + ": free + held");
    cells++;
  }
  assert.equal(cells, 12);
});

test("W8-E1-2. a strict \"shared\" producer with a \"transfer\" consumer never works and never storms; a shared consumer then takes the memory; two strict producers and one transfer consumer end after exactly 11 steps", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "transfer")), p = frameChannel(a, U2L, u2o("producer", "shared"));
  pump();
  for (let i = 0; i < 3; i++) assert.equal(u3try(p, 1 + i), false, "produce() " + i + " of a refused strict producer");
  assert.equal(p.mode, "shared"); assert.equal(p.published, 0, "published");
  const c2 = frameChannel(b, U2L, u2o("consumer", "shared")); pump();
  assert.equal(u3try(p, 9), true, "produce() after a shared consumer took the memory"); pump();
  assert.equal(u2val(c2), 9, "the shared consumer reads 9"); void c;
  const w = u2bus();
  const d = frameChannel(w.b, U2L, u2o("consumer", "transfer")), p1 = frameChannel(w.a, U2L, u2o("producer", "shared")), p2 = frameChannel(w.a, U2L, u2o("producer", "shared"));
  assert.equal(w.pump(5000), 11, "steps of two strict producers and a transfer consumer (5000 = the cap, the refusal repeats)");
  void d; void p1; void p2;
});

test("W8-E1-3. \"auto\" on both sides with different counts (c 2, p 3) and (c 3, p 2): the consumer takes the producer's count, runs shared, reads 10 of 10; after p.dispose() a ring producer is followed for 8 of 8", { skip: !SAB_OK }, () => {
  for (const [cc, pc] of [[2, 3], [3, 2]]) {
    const tag = "c " + cc + ", p " + pc, { a, b, pump } = u2bus();
    const c = frameChannel(b, U2L, u2o("consumer", "auto", cc)), p = frameChannel(a, U2L, u2o("producer", "auto", pc)); pump();
    assert.equal(c.count, pc, tag + ": c.count is the producer's"); assert.equal(c.mode, "shared", tag + ": c.mode");
    let ok = 0;
    for (let i = 1; i <= 10; i++) { u3try(p, i); pump(); if (u2val(c) === i) ok++; }
    assert.equal(ok, 10, tag + ": shared frames read");
    p.dispose(); const r = frameChannel(a, U2L, u2o("producer", "transfer", 2)); pump(); ok = 0;
    for (let i = 1; i <= 8; i++) { const t = u3try(r, 50 + i); pump(); if (t === true && u2val(c) === 50 + i) ok++; }
    assert.equal(ok, 8, tag + ": ring frames true and read after the follow"); assert.equal(c.mode, "transfer", tag + ": c.mode after the follow");
  }
});

test("W8-E1-4. a shared producer replaced by a ring producer: the kept consumer follows, received 1, lastFrame 1, dropped 4 (2 + the 5 - 3 = 2 unread of the old one)", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p1 = frameChannel(a, U2L, u2o("producer", "auto")); pump();
  for (let i = 1; i <= 3; i++) u3put(p1, i);
  assert.equal(u2val(c), 3, "control: frame 3 read"); assert.equal(c.dropped, 2, "control: dropped 2");
  u3put(p1, 4); u3put(p1, 5); p1.dispose();
  const p2 = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(p2, 6); pump();
  assert.equal(c.mode, "transfer", "c.mode"); assert.equal(u2val(c), 6, "c reads 6"); assert.equal(c.received, 1, "received");
  assert.equal(c.lastFrame, 1, "lastFrame"); assert.equal(c.dropped, 4, "dropped: 2 + (5 - 3), no RESENT bit to subtract");
});

test("W8-E1-5. a producer that SWITCHED to the ring (RESENT): a kept auto consumer subtracts the resent frame: (a) 4, 5 unread -> dropped 3, both read 5, free 1; (b) nothing unread -> hasNew, reads 3 again, dropped stays 2", { skip: !SAB_OK }, () => {
  for (const unread of [true, false]) {
    const tag = unread ? "(a) 4 and 5 unread" : "(b) nothing unread", { a, b, pump } = u2bus();
    const c1 = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump();
    for (let i = 1; i <= 3; i++) u3put(p, i);
    assert.equal(u2val(c1), 3, tag + ": control read"); assert.equal(c1.dropped, 2, tag + ": control dropped");
    if (unread) { u3put(p, 4); u3put(p, 5); }
    const c2 = frameChannel(b, U2L, u2o("consumer", "transfer")); pump();
    assert.equal(p.mode, "transfer", tag + ": p switched");
    if (unread) {
      assert.equal(u2val(c1), 5, tag + ": c1 reads 5"); assert.equal(u2val(c2), 5, tag + ": c2 reads 5");
      assert.equal(c1.dropped, 3, tag + ": c1.dropped = 2 + (5 - 3 - 1)"); assert.equal(p.free, 1, tag + ": free");
    } else {
      assert.equal(c1.hasNew, true, tag + ": the resent frame is new"); assert.equal(u2val(c1), 3, tag + ": reads 3 again");
      assert.equal(c1.dropped, 2, tag + ": dropped stays (3 - 3 - 1 < 0)");
    }
  }
});

test("W8-E1-6. overlap of a shared and a ring producer (count 2 and 3, 0 .. count ring frames): after the shared one's dispose() the exchange ends (< 50 steps), 8 of 8 frames flow, free === count - 1", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3]) for (let k = 0; k <= count; k++) {
    const tag = "count " + count + ", " + k + " ring frames", { a, b, pump } = u2bus();
    const c = frameChannel(b, U2L, u2o("consumer", "auto", count)), p1 = frameChannel(a, U2L, u2o("producer", "auto", count)); pump();
    u3put(p1, 1); assert.equal(u2val(c), 1, tag + ": control read");
    const p2 = frameChannel(a, U2L, u2o("producer", "transfer", count));
    for (let i = 0; i < k; i++) u3try(p2, 10 + i);
    pump(); p1.dispose();
    const n = pump(5000); assert.ok(n < 50, tag + ": steps after dispose(): " + n + " (5000 = the cap, a storm)");
    let ok = 0;
    for (let i = 1; i <= 8; i++) { const t = u3try(p2, 100 + i); pump(); if (t === true && u2val(c) === 100 + i) ok++; }
    assert.equal(ok, 8, tag + ": frames true and read"); assert.equal(p2.free, count - 1, tag + ": free at rest");
    cells++;
  }
  assert.equal(cells, 7);
});

test("W8-E1-7. synchronous transport: (a) consumer first, then producer: the producer is on the ring when its constructor returns; (b) frame 5 produced, then the consumer: it has the frame when its constructor returns", { skip: !SAB_OK }, () => {
  for (const [name, mkbus] of E1SYNC) {
    { const { a, b } = mkbus();
      const c = frameChannel(b, U2L, u2o("consumer", "transfer")), p = frameChannel(a, U2L, u2o("producer", "auto"));
      assert.equal(p.mode, "transfer", name + " (a): p.mode right after the constructor");
      assert.equal(u3try(p, 1), true, name + " (a): produce"); assert.equal(u2val(c), 1, name + " (a): frame 1 read"); }
    { const { a, b } = mkbus();
      const p = frameChannel(a, U2L, u2o("producer", "auto")); assert.equal(u3try(p, 5), true, name + " (b): produce(5)");
      const c = frameChannel(b, U2L, u2o("consumer", "transfer"));
      assert.equal(c.hasNew, true, name + " (b): hasNew right after the constructor"); assert.equal(u2val(c), 5, name + " (b): reads 5");
      assert.equal(c.received, 1, name + " (b): received"); assert.equal(p.free, 1, name + " (b): free"); }
  }
});

test("W8-E1-8. synchronous: a transfer and an auto consumer, then an auto producer: free 2, produce(7) is read by both, the auto one is on the ring", { skip: !SAB_OK }, () => {
  for (const [name, mkbus] of E1SYNC) {
    const { a, b } = mkbus();
    const c1 = frameChannel(b, U2L, u2o("consumer", "transfer")), c2 = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto"));
    assert.equal(p.free, 2, name + ": free"); assert.equal(u3try(p, 7), true, name + ": produce(7)");
    assert.equal(u2val(c1), 7, name + ": c1 reads 7"); assert.equal(u2val(c2), 7, name + ": c2 reads 7"); assert.equal(c2.mode, "transfer", name + ": c2.mode");
  }
});

test("W8-E1-9. a transfer consumer built INSIDE fill() of an auto producer: produce() is true, the frame being filled goes out on the ring (reads 7, received 2, dropped 1, published 2, free 1); as the first frame received 1 / published 1; a throwing fill after the switch: that error, published 1, next produce true", { skip: !SAB_OK }, () => {
  for (const [name, mkbus] of E1BUS) {
    { const { a, b, pump } = mkbus(); let c = null;
      const p = frameChannel(a, U2L, u2o("producer", "auto")); u3put(p, 5);
      const r = p.produce((s) => { s.fill(6); c = frameChannel(b, U2L, u2o("consumer", "transfer")); pump(); s.fill(7); });
      pump();
      assert.equal(r, true, name + ": produce() inside the switch"); assert.equal(u2val(c), 7, name + ": c reads 7"); assert.equal(c.received, 2, name + ": received");
      assert.equal(c.dropped, 1, name + ": dropped"); assert.equal(p.published, 2, name + ": published"); assert.equal(p.free, 1, name + ": free"); assert.equal(p.mode, "transfer", name + ": mode"); }
    { const { a, b, pump } = mkbus(); let c = null;
      const p = frameChannel(a, U2L, u2o("producer", "auto"));
      const r = p.produce((s) => { s.fill(6); c = frameChannel(b, U2L, u2o("consumer", "transfer")); pump(); s.fill(7); }); pump();
      assert.equal(r, true, name + " first: produce()"); assert.equal(c.received, 1, name + " first: received"); assert.equal(p.published, 1, name + " first: published"); assert.equal(u2val(c), 7, name + " first: reads 7"); }
    { const { a, b, pump } = mkbus(); let c = null;
      const p = frameChannel(a, U2L, u2o("producer", "auto")); u3put(p, 5);
      assert.throws(() => p.produce((s) => { s.fill(6); c = frameChannel(b, U2L, u2o("consumer", "transfer")); pump(); throw new Error("user"); }), /user/, name + ": the user's error comes out");
      pump(); assert.equal(p.published, 1, name + " throw: published"); assert.equal(u3try(p, 8), true, name + " throw: the next produce()"); void c; }
  }
});

test("W8-E1-10. the same with a strict \"shared\" producer: produce() is false, no throw, published 0; an auto consumer then takes it (produce(8) true, read); produce(() => p.dispose()) on an attached pair is false with no throw", { skip: !SAB_OK }, () => {
  for (const [name, mkbus] of E1BUS) {
    { const { a, b, pump } = mkbus(); let c = null;
      const p = frameChannel(a, U2L, u2o("producer", "shared")); let r;
      assert.doesNotThrow(() => { r = p.produce((s) => { s.fill(6); c = frameChannel(b, U2L, u2o("consumer", "transfer")); pump(); s.fill(7); }); }, name + ": no throw");
      pump(); assert.equal(r, false, name + ": produce()"); assert.equal(p.published, 0, name + ": published");
      const c2 = frameChannel(b, U2L, u2o("consumer", "auto")); pump();
      assert.equal(u3try(p, 8), true, name + ": produce(8)"); pump(); assert.equal(u2val(c2), 8, name + ": read 8"); void c; }
    { const { a, b, pump } = mkbus();
      const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p, 1);
      let r; assert.doesNotThrow(() => { r = p.produce(() => p.dispose()); }, name + ": dispose() inside fill() throws");
      assert.equal(r, false, name + ": produce() of a producer disposed inside fill()"); void c; }
  }
});

test("W8-E1-11. a throw at the switch leaves the state the plan's table says: (a) bye, (b) off() of the hello, (c) the resend, (d) pool allocation", { skip: !SAB_OK }, () => {
  const fresh = (extra) => { const B = u2bus(), h = e1H(B.b); const c0 = extra ? frameChannel(B.b, U2L, u2o("consumer", "auto")) : null;
    const p = frameChannel(B.a, U2L, u2o("producer", "auto")); B.pump(); u3put(p, 5); return { ...B, h, c0, p }; };
  const trap = (pump) => { const e = []; for (let i = 0; i < E1CAP; i++) { try { pump(); break; } catch (x) { e.push(x); } } return e; };
  { // (a) the bye throws, c0 attached first
    const { a, b, pump, h, c0, p } = fresh(true); let once = true; a.boom = (t, d) => (once && t === "lw:fc:sab" && d.sab === null && d.mark === undefined ? (once = false, true) : false);
    const c = frameChannel(b, U2L, u2o("consumer", "transfer")); const e = trap(pump);
    assert.equal(e.length, 0, "(a) throws out of the pump: " + e.length); assert.equal(h.H[3] & 1, 1, "(a) ENDED"); assert.equal(u2val(c), 5, "(a) c reads 5"); assert.equal(p.mode, "transfer", "(a) mode");
    b.post("lw:fc:hello", null); pump(); assert.equal(u3try(p, 6), true, "(a) frame 6"); pump();
    assert.equal(u2val(c), 6, "(a) c reads 6"); assert.equal(u2val(c0), 6, "(a) c0 reads 6"); assert.ok(p.free <= 2, "(a) free " + p.free + " > count 2");
  }
  { // (b) off() of the hello listener throws E and keeps the listener
    const B = u2bus(), E = new Error("E-off"), on0 = B.a.on; B.a.on = function (t, f) { const off = on0.call(this, t, f); return t === "lw:fc:hello" ? () => { throw E; } : off; };
    const p = frameChannel(B.a, U2L, u2o("producer", "auto")); B.pump(); u3put(p, 5);
    const c = frameChannel(B.b, U2L, u2o("consumer", "transfer")); const e = trap(B.pump);
    assert.equal(e.length, 1, "(b) E comes out once: " + e.length); assert.equal(e[0], E, "(b) it is E");
    assert.equal(u2val(c), 5, "(b) c reads 5"); assert.equal(p.published, 1, "(b) published"); assert.equal(p.mode, "transfer", "(b) mode");
    B.b.post("lw:fc:hello", null); assert.equal(trap(B.pump).length, 0, "(b) the next hello throws nothing"); assert.equal(p.mode, "transfer", "(b) mode after");
    let ok = 0; for (let i = 1; i <= 10; i++) { const t = u3try(p, 20 + i); B.pump(); if (t === true && u2val(c) === 20 + i) ok++; }
    assert.equal(ok, 10, "(b) 10 frames");
  }
  { // (c) the resend's send() throws E once
    const { a, b, pump, p } = fresh(false), E = new Error("E-send"), s0 = a.send; let once = true;
    a.send = function (x) { if (once) { once = false; throw E; } return s0.call(this, x); };
    const c = frameChannel(b, U2L, u2o("consumer", "transfer")); const e = trap(pump);
    assert.equal(e.length, 1, "(c) E comes out once: " + e.length); assert.equal(e[0], E, "(c) it is E");
    assert.equal(p.mode, "transfer", "(c) mode"); assert.equal(p.free, 1, "(c) free: the buffer of the lost send is out");
    assert.equal(u3try(p, 6), true, "(c) produce(6)"); pump(); assert.equal(u2val(c), 6, "(c) c reads 6");
    b.post("lw:fc:hello", null); pump(); assert.equal(p.free + e1held(c), 2, "(c) free + held after a plain hello");
  }
  { // (d) a pool allocation throws
    const { a, b, pump, p } = fresh(false), c3 = frameChannel(b, U2L, u2o("consumer", "transfer")), N = globalThis.ArrayBuffer; let e;
    globalThis.ArrayBuffer = new Proxy(N, { construct() { throw new RangeError("e1-pool"); } });
    try { pump(); } catch (x) { e = x; } finally { globalThis.ArrayBuffer = N; }
    assert.ok(e instanceof RangeError, "(d) the RangeError comes out of the pump"); assert.equal(p.mode, "shared", "(d) mode"); assert.equal(u3try(p, 7), false, "(d) produce()");
    assert.equal(p.published, 1, "(d) published"); assert.equal(a._r.size, 0, "(d) raw listeners on the producer side");
    b.post("lw:fc:hello", null); pump(); assert.equal(p.mode, "transfer", "(d) mode after a plain hello"); assert.equal(u2val(c3), 5, "(d) c reads 5");
  }
});

test("W8-E1-12. a constructor that throws leaves nothing: (a) the first offer throws, (b) the producer's off() throws on a synchronous bus, (c) the consumer's hello throws", { skip: !SAB_OK }, () => {
  { const { a } = u2bus(); a.boom = () => true;
    assert.throws(() => frameChannel(a, U2L, u2o("producer", "auto")), /post boom/, "(a)"); assert.equal(e1listeners(a, "lw:fc:hello"), 0, "(a) hello listeners left"); }
  for (const live of [false, true]) {
    const { a, b } = e1sync(live), E = new Error("E-off"), on0 = a.on;
    a.on = function (t, f) { const off = on0.call(this, t, f); return t === "lw:fc:hello" ? () => { off(); throw E; } : off; };
    const c = frameChannel(b, U2L, u2o("consumer", "transfer"));
    assert.throws(() => frameChannel(a, U2L, u2o("producer", "auto")), (x) => x === E, "(b) live " + live + ": the constructor throws E");
    assert.equal(a._r.size, 0, "(b) live " + live + ": raw listeners on a"); assert.equal(e1listeners(a, "lw:fc:hello"), 0, "(b) live " + live + ": hello listeners on a"); void c;
  }
  for (const mode of ["transfer", "auto"]) {
    const { b } = u2bus(); b.boom = () => true;
    assert.throws(() => frameChannel(b, U2L, u2o("consumer", mode)), /post boom/, "(c) " + mode);
    assert.equal(b._r.size, 0, "(c) " + mode + ": raw listeners on b"); assert.equal(e1listeners(b, "lw:fc:sab"), 0, "(c) " + mode + ": sab listeners on b");
  }
});

test("W8-E1-13. FRAMES near 2^31: the counters go on unsigned past it, dropped counts by | 0 differences, a switch subtracts its resent frame, FRAMES -1 reads null for one frame", { skip: !SAB_OK }, () => {
  { // 6 frames from 2^31 - 4
    const { a, b, pump } = u2bus(), h = e1H(b), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); h.H[2] = 2147483644;
    const c = frameChannel(b, U2L, u2o("consumer", "auto")); pump();
    for (let i = 1; i <= 6; i++) u3put(p, i);
    assert.equal(p.published, 2147483650, "published"); assert.equal(c.hasNew, true, "hasNew"); assert.equal(u2val(c), 6, "read() gives 6");
    assert.equal(c.received, 2147483650, "received"); assert.equal(c.lastFrame, 2147483650, "lastFrame"); assert.equal(c.dropped, 5, "dropped"); assert.equal(c.hasNew, false, "hasNew after the read");
    u3put(p, 7); const dst = new Float32Array(4); assert.equal(c.readInto(dst), true, "readInto"); assert.equal(dst[0], 7, "readInto value");
    assert.equal(p.published, 2147483651, "published after one more"); assert.equal(c.dropped, 5, "dropped after readInto");
  }
  for (const how of ["a", "b", "c"]) { // 4 unread frames from 2^31 - 2, then a move
    const { a, b, pump } = u2bus(), h = e1H(b); let p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); h.H[2] = 2147483646;
    const c = frameChannel(b, U2L, u2o("consumer", "auto")); pump(); let c2 = null;
    for (let i = 1; i <= 4; i++) u3put(p, i);
    if (how === "a") { p.dispose(); p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); assert.equal(c.dropped, 4, "(a) dropped"); }
    if (how === "b") { p.dispose(); const r = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(r, 9); pump(); assert.equal(c.dropped, 4, "(b) dropped"); assert.equal(u2val(c), 9, "(b) reads 9"); }
    if (how === "c") { c2 = frameChannel(b, U2L, u2o("consumer", "transfer")); pump(); assert.equal(c.dropped, 3, "(c) dropped"); assert.equal(p.published, 2147483650, "(c) published");
      u3put(p, 5); pump(); assert.equal(p.published, 2147483651, "(c) published after one more"); }
    void c2;
  }
  { // FRAMES -1
    const { a, b, pump } = u2bus(), h = e1H(b), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); h.H[2] = -1;
    const c = frameChannel(b, U2L, u2o("consumer", "auto")); pump();
    u3put(p, 1); assert.equal(p.published, 0, "published at frame 1"); assert.equal(u2val(c), null, "read() at frame 1");
    u3put(p, 2); assert.equal(u2val(c), 2, "frame 2 read"); assert.equal(c.dropped, 1, "dropped");
  }
});

test("W8-E1-14. WorkerHandle: a kept auto consumer follows a respawn to a ring producer; a transfer consumer reads before and after a respawn; destroy() leaves no raw listener", { skip: !SAB_OK }, () => withMock(async () => {
  { const h = u1spawn(U2_FN), c = u2cons(h, "auto");
    try {
      await h.call("mk", { k: 1, mode: "auto" }); assert.ok(await u2drive(h, c, 1, 1), "control: the first producer is read");
      h.terminate(); h.spawn(); await h.call("mk", { k: 1, mode: "transfer" });
      assert.ok(await u2drive(h, c, 1, 2), "frame 2 of the ring producer is read; mode " + c.mode); assert.equal(c.mode, "transfer", "c.mode");
    } finally { c.dispose(); h.destroy(); } }
  { const h = u1spawn(U2_FN), c = u2cons(h, "transfer");
    try {
      await h.call("mk", { k: 1, mode: "auto" }); assert.ok(await u2drive(h, c, 1, 1), "transfer consumer reads an auto producer");
      h.terminate(); h.spawn(); await h.call("mk", { k: 1, mode: "auto" }); assert.ok(await u2drive(h, c, 1, 2), "and after the respawn");
    } finally { c.dispose(); h.destroy(); } }
  { const h = u1spawn(U2_FN), c = u2cons(h, "auto");
    await h.call("mk", { k: 1, mode: "auto" }); assert.ok(await u2drive(h, c, 1, 1), "control: attached");
    h.destroy(); assert.equal(h._raw.size, 0, "raw listeners left after destroy()"); }
}));

test("W8-E1-15. a worker that died before its hello left: the refusal bit stays, so the next transfer consumer takes the ring at once and reads the newest frame", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), p = frameChannel(a, U2L, u2o("producer", "auto")); u3put(p, 4); u3put(p, 5);
  const c1 = frameChannel(b, U2L, u2o("consumer", "transfer")); b.step(); a.q.length = 0; c1.dispose(); a.q.length = 0;
  const c2 = frameChannel(b, U2L, u2o("consumer", "transfer")); pump();
  assert.equal(p.mode, "transfer", "p.mode"); assert.equal(u2val(c2), 5, "c2 reads the newest frame");
});

test("W8-E1-16. (guard) with SharedArrayBuffer gone a transfer consumer offered a plain ArrayBuffer does not throw and stays on the ring", { skip: !SAB_OK }, () => {
  const S = globalThis.SharedArrayBuffer, t = fcStub();
  const c = frameChannel(t, { bytes: FC_BL }, { role: "consumer", count: 2, mode: "transfer" });
  try {
    delete globalThis.SharedArrayBuffer;
    assert.doesNotThrow(() => t.ons["lw:fc:sab"]({ sab: new ArrayBuffer(80), byteLength: 32, count: 2 }), "the offer");
    assert.equal(c.mode, "transfer");
  } finally { globalThis.SharedArrayBuffer = S; }
});

// W8-E1-17 .. 27 (fix round B4): rules the first block did not pin, each one proved against a mutant of the engine.
// e1tap(t): every foreign call of a transport goes through h.fn(op) before it runs; ops "on T", "off T", "onRaw", "offRaw",
// "post offer" / "post bye" / "post mark" / "post hello" / "post answer"; h.n counts them.
function e1tap(t) {
  const h = { fn: null, n: {} }, call = (op) => { h.n[op] = (h.n[op] || 0) + 1; if (h.fn) h.fn(op); };
  const on = t.on, onRaw = t.onRaw, post = t.post;
  t.on = function (ty, f) { call("on " + ty); const o = on.call(this, ty, f); return () => { call("off " + ty); return o(); }; };
  t.onRaw = function (f) { call("onRaw"); const o = onRaw.call(this, f); return () => { call("offRaw"); return o(); }; };
  t.post = function (ty, d) { call("post " + (ty === "lw:fc:hello" ? (d ? "answer" : "hello") : d.sab ? "offer" : d.mark !== undefined ? "mark" : "bye")); return post.call(this, ty, d); };
  return h;
}
const e1all = (t) => t._r.size + [...t._t.values()].reduce((s, m) => s + m.size, 0);

test("W8-E1-17. (guard) a consumer attached to LIVE shared memory is silent (3 buses): a hello, a ring producer's mark and another shared producer's bye make no answer, no hello, leave no raw listener; it keeps reading the shared frame", { skip: !SAB_OK }, () => {
  for (const [kind, mk] of E1BUS) {
    const { a, b, pump } = mk(), h = e1tap(b), c = frameChannel(b, U2L, u2o("consumer", "auto")), p1 = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p1, 1);
    const p2 = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(p2, 9); pump();
    b.post("lw:fc:hello", null); pump(); assert.equal(h.n["post answer"] || 0, 0, kind + ": an answer to a mark"); h.n = {};
    const p3 = frameChannel(a, U2L, u2o("producer", "auto")); pump(); p3.dispose(); pump();
    assert.equal(h.n["post hello"] || 0, 0, kind + ": a hello at a bye"); assert.equal(h.n["post answer"] || 0, 0, kind + ": an answer"); assert.equal(b._r.size, 0, kind + ": raw listeners");
    assert.equal(c.mode, "shared", kind + ": mode"); assert.equal(u2val(c), 1, kind + ": frame");
  }
});

test("W8-E1-18. (guard) a live attachment whose off() of the raw listener failed does not move on a raw ring frame", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), h = e1tap(b), E = new Error("off"); h.fn = (op) => { if (op === "offRaw") throw E; };
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p1 = frameChannel(a, U2L, u2o("producer", "auto")); let e = null;
  try { pump(); } catch (x) { e = x; }
  h.fn = null; assert.equal(e, E, "control: the off() threw"); pump(); u3put(p1, 1);
  const p2 = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(p2, 9); pump();
  assert.equal(c.mode, "shared", "mode"); assert.equal(u2val(c), 1, "frame");
});

test("W8-E1-19. (guard) an offer with count 0, 1 or -1 is ignored: the consumer stays on the ring with its own count and the memory is not marked TAKEN", { skip: !SAB_OK }, () => {
  for (const n of [0, 1, -1]) {
    const { b, pump } = u2bus(), c = frameChannel(b, U2L, u2o("consumer", "auto")), m = new SharedArrayBuffer(80);
    b.q.push({ t: "lw:fc:sab", d: { sab: m, byteLength: 16, count: n } }); pump();
    assert.equal(c.mode, "transfer", "count " + n); assert.equal(c.count, 2, "own count " + n); assert.equal(new Int32Array(m, 0, 4)[3], 0, "LIFE of the memory " + n);
  }
});

test("W8-E1-20. a transport that keeps its raw listeners in a list gets one listener, not two, after a bye and a mark (listen() checks its own off)", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), list = [];
  b.onRaw = (f) => { list.push(f); return () => { const i = list.indexOf(f); if (i >= 0) list.splice(i, 1); }; };
  b._r = { [Symbol.iterator]: () => list[Symbol.iterator](), get size() { return list.length; } };
  const c = frameChannel(b, U2L, u2o("consumer", "auto")), p1 = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p1, 1); p1.dispose();
  const p2 = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(p2, 2); pump(); b.post("lw:fc:hello", null); pump();
  const p3 = frameChannel(a, U2L, u2o("producer", "auto")); p3.dispose(); pump();
  assert.ok(list.length <= 1, "raw listeners " + list.length); u3put(p2, 3); pump(); assert.equal(u2val(c), 3, "reads the newest ring frame");
});

test("W8-E1-21. dispose() called inside off() of the hello, or inside the bye, of a switch (3 buses): produce() is false and no listener is left on the producer's side", { skip: !SAB_OK }, () => {
  for (const [kind, mk] of E1BUS) for (const at of ["off lw:fc:hello", "post bye"]) {
    const { a, b, pump } = mk(), h = e1tap(a), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p, 1);
    let once = true; h.fn = (op) => { if (once && op === at) { once = false; p.dispose(); } };
    frameChannel(b, U2L, u2o("consumer", "transfer")); pump();
    assert.equal(once, false, kind + " " + at + ": control, the hook ran"); assert.equal(p.produce(() => {}), false, kind + " " + at + ": produce()"); assert.equal(e1all(a), 0, kind + " " + at + ": listeners");
  }
});

test("W8-E1-22. (guard) a producer whose memory ended (dispose()) gets no hello from a transfer consumer built before it: ENDED memory gets the refusal bit, but no hello", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(); frameChannel(b, U2L, u2o("consumer", "transfer")); const p = frameChannel(a, U2L, u2o("producer", "auto")); p.dispose();
  const h = e1tap(b); pump(); assert.equal(h.n["post hello"] || 0, 0, "hellos at the ended memory");
});

test("W8-E1-23. a constructor that fails twice throws the FIRST error (the offer's or the hello's), never the one from its own clean-up (producer; consumer with offRaw or off(sab) failing)", { skip: !SAB_OK }, () => {
  const E1 = new Error("first"), E2 = new Error("second");
  { const { a } = u2bus(), h = e1tap(a); h.fn = (op) => { if (op === "post offer") throw E1; if (op.startsWith("off")) throw E2; };
    assert.throws(() => frameChannel(a, U2L, u2o("producer", "auto")), (e) => e === E1, "producer"); }
  for (const w of ["offRaw", "off lw:fc:sab"]) {
    const { b } = u2bus(), h = e1tap(b); h.fn = (op) => { if (op === "post hello") throw E1; if (op === w) throw E2; };
    assert.throws(() => frameChannel(b, U2L, u2o("consumer", "auto")), (e) => e === E1, "consumer " + w);
  }
});

test("W8-E1-24. (guard) published is 0 after dispose() of a producer that had switched to the ring", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), p = frameChannel(a, U2L, u2o("producer", "auto")); u3put(p, 1); frameChannel(b, U2L, u2o("consumer", "transfer")); pump();
  assert.equal(p.published, 1, "control: published after the switch"); p.dispose(); assert.equal(p.published, 0, "published after dispose()");
});

test("W8-E1-25. the bye still goes out when off() of the hello throws at the switch: the kept consumer follows the ring and reads the newest frame", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), h = e1tap(a), c0 = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p, 5);
  h.fn = (op) => { if (op === "off lw:fc:hello") throw new Error("off"); }; frameChannel(b, U2L, u2o("consumer", "transfer"));
  try { pump(); } catch { }
  h.fn = null; pump(); assert.equal(c0.mode, "transfer", "mode"); assert.equal(u2val(c0), 5, "frame");
});

test("W8-E1-26. readInto() over 2^31 with 4 unread frames: dropped 3 (the | 0 difference, as read())", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), h = e1H(b), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); h.H[2] = 2147483646;
  const c = frameChannel(b, U2L, u2o("consumer", "auto")); pump();
  for (let i = 1; i <= 4; i++) u3put(p, i);
  const dst = new Float32Array(4); assert.equal(c.readInto(dst), true); assert.equal(dst[0], 4); assert.equal(c.dropped, 3, "dropped");
});

test("W8-E1-27. the new producer ends between the consumer's check and its TAKEN: the consumer listens, and follows a ring producer", { skip: !SAB_OK }, () => {
  const { a, b, pump } = u2bus(), h = e1H(b), p1 = frameChannel(a, U2L, u2o("producer", "auto")), c = frameChannel(b, U2L, u2o("consumer", "auto")); pump();
  assert.equal(b._r.size, 0, "control: attached"); h.H[3] |= 1;                       // p1's worker is dead, no bye
  const p2 = frameChannel(a, U2L, u2o("producer", "auto")), or = Atomics.or; let hits = 0;
  Atomics.or = (i32, i, v) => { if (i === 3 && v === 2) { hits++; or(i32, 3, 1); } return or(i32, i, v); };
  try { pump(); } finally { Atomics.or = or; }
  assert.equal(hits, 1, "control: one attach"); assert.equal(b._r.size, 1, "raw listeners of the consumer");
  const r = frameChannel(a, U2L, u2o("producer", "transfer")); u3put(r, 9); pump(); assert.equal(u2val(c), 9, "reads the ring frame"); void p1; void p2;
});

// ===========================================================================
// W8-F21 (wave 8, lane A, F21): frameChannel() on a destroyed WorkerHandle throws, as spawn() and mailbox() do.
// Expected values come from the F21 ASSERTIONS (W8-F21-1 .. 4) and the three messages that exist in the old
// source for the live-handle control (role, layout, mode), never from a run. "(guard)" = also passes on 9ee37b9a.
// No imports are added: node:test, assert, defineWorker, frameChannel, withMock, u1spawn, u2pair, u2until, u2drive,
// u2idle, SAB_OK and U2_FN-style worker bodies are the ones Worker.test.js already has.
// ===========================================================================
const W8F21_MSG = "lite-worker: handle destroyed; call defineWorker() again";
// "threw <message>" or "returned"
const w8f21try = (fn) => { try { fn(); return "returned"; } catch (e) { return "threw " + (e && e.message); } };
// the three live-handle collections the old code leaves a channel in
const w8f21sizes = (h) => [h._h.size, h._raw.size, h.__lwFc.size];
// both spellings of one call: the method and the exported function
const w8f21forms = [
  ["method", (h, layout, o) => h.frameChannel(layout, o)],
  ["function", (h, layout, o) => frameChannel(h, layout, o)]
];
// worker body (self-contained, it is serialized): producers by key, one consumer
const W8F21_FN = (ctx) => {
  const P = {}; let C = null;
  ctx.on("mk", (o) => { P[o.k] = ctx.frameChannel(1, { role: "producer", capacity: 1, mode: o.mode }); return 1; });
  ctx.on("put", (o) => P[o.k].produce((s) => s.fill(o.v)));
  ctx.on("mkc", (o) => { C = ctx.frameChannel(1, { role: "consumer", capacity: 1, mode: o.mode }); return 1; });
  ctx.on("rd", () => { const f = C.read(); return f === null ? null : f[0]; });
};

test("W8-F21-1. a destroyed handle: frameChannel(), both forms, both roles, auto and transfer, spawned or never, throws the destroyed message and leaves nothing on the handle (16 cells)", () => withMock(async () => {
  const bad = [];
  for (const [form, make] of w8f21forms) for (const role of ["producer", "consumer"]) for (const mode of ["auto", "transfer"]) for (const spawned of [false, true]) {
    const cell = form + "/" + role + "/" + mode + "/" + (spawned ? "spawned" : "never");
    const h = defineWorker(() => {});
    if (spawned) h.spawn();
    h.destroy();
    let made = null;
    const r = w8f21try(() => { made = make(h, 1, { role, capacity: 1, mode }); });
    if (r !== "threw " + W8F21_MSG) bad.push(cell + ": " + r);
    const s = w8f21sizes(h);
    if (s.join() !== "0,0,0") bad.push(cell + ": [_h, _raw, __lwFc] sizes " + s.join());
    if (made && typeof made.dispose === "function") made.dispose();
  }
  assert.deepEqual(bad, [], "failing cells:\n  " + bad.join("\n  "));
}));

test("W8-F21-2. a destroyed handle: a bad role, a missing layout and mode 'bogus' all give the destroyed message; on a live handle each gives its own (control)", () => {
  // the three bad calls; each of them is valid in the other two fields
  const calls = [
    ["bad role", (make, h) => make(h, 1, { role: "nope", capacity: 1 }), "options.role"],
    ["missing layout", (make, h) => make(h, undefined, { role: "consumer", capacity: 1 }), "frameChannel(layout)"],
    ["mode bogus", (make, h) => make(h, 1, { role: "consumer", capacity: 1, mode: "bogus" }), "options.mode"]
  ];
  for (const [form, make] of w8f21forms) for (const [what, call, own] of calls) {
    const live = defineWorker(() => {});
    const rl = w8f21try(() => call(make, live));
    assert.ok(rl.startsWith("threw ") && rl.includes(own) && !rl.includes("destroyed"), form + "/" + what + ": live handle (control): " + rl + ", wanted a message with '" + own + "'");
    live.destroy();
    for (const spawned of [false, true]) {
      const h = defineWorker(() => {});
      if (spawned) h.spawn();
      h.destroy();
      assert.equal(w8f21try(() => call(make, h)), "threw " + W8F21_MSG, form + "/" + what + "/" + (spawned ? "spawned" : "never") + ": destroyed handle");
      assert.equal(w8f21sizes(h).join(), "0,0,0", form + "/" + what + ": nothing left on the handle");
    }
  }
});

// A channel built (a) before the first spawn() or (b) between terminate() and spawn() works in both directions.
// "toWorker": a main producer, the consumer is in the worker. "toMain": a main consumer, the producer is in the worker.
// produce() is called after spawn(), bounded by u2until (no fixed sleep). 2 forms x 2 directions x 2 modes per scenario.
for (const scenario of ["before the first spawn()", "between terminate() and spawn()"]) {
  test("W8-F21-3. (guard) channels built " + scenario + ", both forms and both directions, deliver a frame (8 cells)", { skip: !SAB_OK }, () => withMock(async () => {
    const bad = [];
    for (const [form, make] of w8f21forms) for (const dir of ["toWorker", "toMain"]) for (const mode of ["auto", "transfer"]) {
      const cell = form + "/" + dir + "/" + mode;
      const h = defineWorker(W8F21_FN);
      let ch = null;
      try {
        if (scenario !== "before the first spawn()") { h.spawn(); h.terminate(); }
        ch = make(h, 1, { role: dir === "toWorker" ? "producer" : "consumer", capacity: 1, mode });
        h.spawn();
        let got = null;
        if (dir === "toWorker") {
          await h.call("mkc", { mode });
          const ok = await u2until(async () => { ch.produce((s) => s.fill(7)); await u2idle(); got = await h.call("rd"); return got === 7; });
          if (!ok) bad.push(cell + ": the worker consumer read " + got + ", wanted 7");
        } else {
          await h.call("mk", { k: 1, mode });
          if (!(await u2drive(h, ch, 1, 7))) bad.push(cell + ": the main consumer read " + (ch.read() && ch.read()[0]) + ", wanted 7");
        }
      } catch (e) { bad.push(cell + ": threw " + (e && e.message)); }
      finally { if (ch) { try { ch.dispose(); } catch (e) { /* counted above */ } } h.destroy(); }
    }
    assert.deepEqual(bad, [], "failing cells:\n  " + bad.join("\n  "));
  }));
}

test("W8-F21-4. (guard) a channel built before destroy() keeps its last frame and disposes without a throw; a foreign transport with _dead: true is accepted", { skip: !SAB_OK }, () => withMock(async () => {
  for (const mode of ["auto", "transfer"]) {
    const h = u1spawn(W8F21_FN), c = h.frameChannel(1, { role: "consumer", capacity: 1, mode });
    await h.call("mk", { k: 1, mode });
    assert.ok(await u2drive(h, c, 1, 5), mode + ": control: frame 5 read before destroy()");
    const h2 = u1spawn(W8F21_FN), p = h2.frameChannel(1, { role: "producer", capacity: 1, mode });
    h2.destroy();
    h.destroy();
    const f = c.read();
    assert.ok(f !== null && f[0] === 5, mode + ": read() after destroy() keeps frame 5, got " + (f && f[0]));
    assert.doesNotThrow(() => c.dispose(), mode + ": the consumer's dispose() after destroy()");
    assert.doesNotThrow(() => p.dispose(), mode + ": the producer's dispose() after destroy()");
    // a foreign transport that merely carries _dead: true is not a destroyed WorkerHandle
    for (const role of ["producer", "consumer"]) {
      const [a] = u2pair(); a._dead = true;
      let ch = null;
      assert.doesNotThrow(() => { ch = frameChannel(a, { stride: 1, capacity: 1 }, { role, mode }); }, mode + "/" + role + ": a foreign transport with _dead: true");
      if (ch) ch.dispose();
    }
  }
}));

// ===========================================================================
// W8-E2 (wave 8, lane E2): the nine canvas defects of adoptCanvas() / ctx.onCanvas().
// Expected values come from the E2 plan's ASSERTIONS (W8-E2-1 .. -16), its SPEC and review r1 (-17, -18), not from a run.
// Main-side DOM, ResizeObserver, requestAnimationFrame and setTimeout are stubs installed per test
// (saved and restored in a finally). The stubs count live listeners and observers. rAF and timers
// are stepped by hand (E.tick / E.tmTick), so every frame count is exact. The worker runs in-process
// (first loopback Worker), so a test reads and drives worker-side objects through globalThis.__e2.
// Every test is red on the frozen build c176ce31 unless it says "(guard)".
// ===========================================================================
const E2_W = globalThis.Worker;
const E2_KEYS = ["Worker", "window", "document", "ResizeObserver", "requestAnimationFrame", "cancelAnimationFrame", "setTimeout", "clearTimeout"];
const E2_ST = globalThis.setTimeout;
const e2flush = async () => { await new Promise((r) => setImmediate(r)); await new Promise((r) => setImmediate(r)); };

// A fake canvas element: rw x rh css pixels; counts transferControlToOffscreen() calls.
function e2fake(rw, rh) {
  const c = { width: 0, height: 0, rw: rw || 100, rh: rh || 50, transfers: 0, rectThrow: false, xferThrow: false, bad: false };
  c.getBoundingClientRect = () => { if (c.rectThrow) throw new Error("e2 rect"); return { width: c.rw, height: c.rh }; };
  c.transferControlToOffscreen = () => {
    c.transfers++;
    if (c.xferThrow) throw new Error("e2 transfer");
    return c.bad ? { width: 0, height: 0, f() {} } : { width: 0, height: 0 }; // a function cannot be cloned: post() throws
  };
  return c;
}
// The "lw:canvas*" messages a handle posts to its current worker (patches that worker instance).
function e2wire(h) {
  const a = [], w = h._worker, o = w.postMessage.bind(w);
  w.postMessage = (d, t) => { const r = o(d, t); if (d && typeof d.t === "string" && d.t.indexOf("lw:canvas") === 0) a.push(d.t); return r; };
  return a;
}
const e2listeners = () => { const m = new Map(); return {
  add(t, f) { let s = m.get(t); if (!s) m.set(t, (s = new Set())); s.add(f); },
  del(t, f) { const s = m.get(t); if (s) s.delete(f); },
  n() { let n = 0; m.forEach((s) => { n += s.size; }); return n; },
  fire(t) { const s = m.get(t); if (s) Array.from(s).forEach((f) => f({ type: t })); } }; };

// Runs f(E) with the stubs on. E.rig() makes a spawned handle whose worker body keeps ctx in globalThis.__e2.
async function e2run(f) {
  const G = globalThis, saved = E2_KEYS.map((k) => [k, Object.getOwnPropertyDescriptor(G, k)]), sx = G.__e2;
  const E = { dpr: 1, hidden: false, win: e2listeners(), doc: e2listeners(), ros: new Set(), roThrow: false, discThrow: false,
    rafQ: [], rafN: 0, cafN: 0, rafId: 0, tm: [], delays: [], tmId: 0, ts: 0, hs: [] };
  G.Worker = E2_W;
  G.window = { get devicePixelRatio() { return E.dpr; }, addEventListener: (t, fn) => E.win.add(t, fn), removeEventListener: (t, fn) => E.win.del(t, fn) };
  G.document = { get hidden() { return E.hidden; }, addEventListener: (t, fn) => E.doc.add(t, fn), removeEventListener: (t, fn) => E.doc.del(t, fn) };
  G.ResizeObserver = class {
    constructor(fn) { this.fn = fn; E.ros.add(this); }
    observe() { if (E.roThrow) throw new Error("e2 observe"); }
    disconnect() { E.ros.delete(this); if (E.discThrow) throw new Error("e2 disconnect"); }
  };
  G.requestAnimationFrame = (fn) => { E.rafN++; E.rafQ.push({ id: ++E.rafId, fn }); return E.rafId; };
  G.cancelAnimationFrame = (id) => { E.cafN++; const i = E.rafQ.findIndex((e) => e.id === id); if (i >= 0) E.rafQ.splice(i, 1); };
  G.setTimeout = (fn, ms) => { E.delays.push(ms); E.tm.push({ id: ++E.tmId, fn }); return E.tmId; };
  G.clearTimeout = (id) => { const i = E.tm.findIndex((e) => e.id === id); if (i >= 0) E.tm.splice(i, 1); };
  E.tick = (ts) => { const q = E.rafQ.splice(0); E.ts = ts !== undefined ? ts : Math.max(performance.now(), E.ts) + 16; q.forEach((e) => e.fn(E.ts)); return q.length; };
  E.tmTick = () => { const q = E.tm.splice(0); q.forEach((e) => e.fn()); return q.length; };
  E.live = () => E.win.n() + "/" + E.doc.n() + "/" + E.ros.size;   // window listeners / document listeners / live observers
  E.setHidden = (b) => { E.hidden = b; E.doc.fire("visibilitychange"); };
  E.rig = (opts) => {
    for (const x of E.hs) { try { x.destroy(); } catch (e) { /* the test that threw on purpose counts it */ } }
    E.hs.length = 0; E.rafQ.length = 0; E.tm.length = 0; E.delays.length = 0; E.hidden = false;
    const X = (G.__e2 = { log: [], ctx: null, w: [], errs: [] });
    const h = defineWorker((ctx) => { globalThis.__e2.ctx = ctx; ctx.on("hang", () => new Promise(() => {})); }, opts).spawn();
    E.hs.push(h);
    h.on("error", (d) => X.errs.push(d));
    return { h, X };
  };
  // A user "lw:canvas" handler (registered before onCanvas) that counts every write to canvas.width in X.w.
  E.wcount = (R) => R.X.ctx.on("lw:canvas", (d) => {
    const c = d.canvas; let w = c.width;
    Object.defineProperty(c, "width", { get: () => w, set: (v) => { w = v; R.X.w.push(v); }, configurable: true });
  });
  E.frames = (R) => R.X.log.filter((s) => s === "f").length;
  try { return await f(E); }
  finally {
    for (const x of E.hs) { try { x.destroy(); } catch (e) { /* teardown of a failing build */ } }
    for (const [k, d] of saved) { if (d) Object.defineProperty(G, k, d); else delete G[k]; }
    if (sx === undefined) delete G.__e2; else G.__e2 = sx;
  }
}
const e2adopt = async (R, c, o) => { const a = R.h.adoptCanvas(c, o); await e2flush(); return a; };

test("W8-E2-1. adoptCanvas() before spawn(), after terminate() and after destroy(): throws, 0 transfers, 0/0/0", () => e2run(async (E) => {
  const MSG = /adoptCanvas\(\) needs a live worker/;
  const R = E.rig(); R.h.terminate();                       // cell 1: never live (terminate() = not spawned)
  let c = e2fake();
  assert.throws(() => R.h.adoptCanvas(c), MSG, "after terminate(): adoptCanvas must throw 'needs a live worker' before touching the element");
  assert.equal(c.transfers, 0, "after terminate(): transferControlToOffscreen() must not be called (the element would be lost for good)");
  assert.equal(E.live(), "0/0/0", "after terminate(): no listener or observer may be added");
  const h2 = defineWorker(() => {}); c = e2fake();           // cell 2: before spawn()
  assert.throws(() => h2.adoptCanvas(c), MSG, "before spawn(): must throw 'needs a live worker'");
  assert.equal(c.transfers, 0, "before spawn(): the element must not be transferred");
  assert.equal(E.live(), "0/0/0", "before spawn(): nothing may be added");
  const R3 = E.rig(); R3.h.destroy(); c = e2fake();          // cell 3: destroyed
  assert.throws(() => R3.h.adoptCanvas(c), MSG, "after destroy(): the same 'needs a live worker' throw");
  assert.equal(c.transfers, 0, "after destroy(): the element must not be transferred");
  assert.equal(E.live(), "0/0/0", "after destroy(): nothing may be added");
  const ok = e2fake(); const R4 = E.rig();                   // control: a live handle works
  R4.h.adoptCanvas(ok); assert.equal(ok.transfers, 1, "control: a live handle transfers once"); assert.equal(E.live(), "1/1/1", "control: one adoption = 1 resize listener, 1 visibilitychange listener, 1 observer");
}));

test("W8-E2-2. a late onCanvas() gets the last canvas with its newest size, hidden tab and pause, after it returned, then each listener its first call", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, c = e2fake(100, 50);
  const a = await e2adopt(R, c);                      // no control exists yet: the worker keeps what arrives
  c.rw = 77; a.resize(); await e2flush();             // newest size 77 (dpr 1)
  E.setHidden(true); await e2flush();                 // tab hidden
  a.pause(); await e2flush();                         // paused
  const ctl = X.ctx.onCanvas((cv, k) => {
    X.log.push("cb");
    k.onVisibility((v) => X.log.push("vis " + v));
    k.onResize((w) => X.log.push("resize " + w));
    k.frame(() => X.log.push("f"));
  });
  X.log.push("returned");
  await e2flush();
  assert.deepEqual(X.log.filter((s) => s !== "f"), ["returned", "cb", "vis false", "resize 77"], "late control: callback runs after onCanvas() returned, then ONE vis call (false: hidden+paused) then ONE resize call with the newest width 77");
  assert.equal(ctl.visible, false, "ctl.visible is false: the tab is hidden");
  assert.equal(ctl.width, 77, "the late control sees the newest canvas size");
  assert.equal(E.tick(), 0, "hidden + paused: no rAF is pending, 0 frames");
  E.setHidden(false); await e2flush();
  assert.equal(E.frames(R), 0, "after the tab is shown a PAUSE still holds: 0 frames");
  E.tick(); assert.equal(E.frames(R), 0, "after show, one tick: still 0 frames while paused");
  a.resume(); await e2flush();
  E.tick(); assert.equal(E.frames(R), 1, "after resume(): 1 frame on the next tick");
  E.tick(); E.tick(); assert.equal(E.frames(R), 3, "after resume(): 1 frame per tick");
  assert.equal(ctl.visible, true, "tab shown again: ctl.visible true");
  // state still in flight when onCanvas() is called: the replay must carry the NEWEST size (77 -> 55), not the one at the call
  const R2 = E.rig(), X2 = R2.X, c2 = e2fake(100, 50), a2 = await e2adopt(R2, c2);
  c2.rw = 55; a2.resize();                              // posted, not yet delivered
  X2.ctx.onCanvas((cv, k) => { X2.log.push("cb"); k.onVisibility((v) => X2.log.push("vis " + v)); k.onResize((w) => X2.log.push("resize " + w)); });
  await e2flush();
  assert.deepEqual(X2.log, ["cb", "vis true", "resize 55"], "a size message in flight when onCanvas() is called: the replay carries the newest width 55, not 100");
}));

test("W8-E2-3. a throwing callback (early and late): one { message } in h.on('error'), no unhandled rejection, no onError, a pending call stays pending, listeners get their first calls", () => u1quiet(async (seen) => e2run(async (E) => {
  let onErr = 0;
  for (const mode of ["early", "late"]) {
    const R = E.rig({ onError: () => { onErr++; } }), X = R.X, c = e2fake(100, 50);
    const p = R.h.call("hang"); let po = "pending"; p.then(() => { po = "ok"; }, (e) => { po = "REJ " + e.message; });
    const mk = () => X.ctx.onCanvas((cv, k) => { k.onVisibility((v) => X.log.push("vis " + v)); k.onResize((w) => X.log.push("resize " + w)); throw new Error("boom"); });
    let a, ctl;
    if (mode === "early") { ctl = mk(); a = await e2adopt(R, c); a.resize(); await e2flush(); }
    else { a = await e2adopt(R, c); mk(); await e2flush(); }
    assert.deepEqual(X.errs, [{ message: "boom" }], mode + ": the callback's throw arrives ONCE in h.on('error') as { message: 'boom' }");
    assert.equal(po, "pending", mode + ": a pending call() must stay pending (an error in a handler is not a worker crash)");
    assert.equal(X.log.filter((s) => s === "vis true").length, 1, mode + ": a listener added before the throw gets its first visibility call");
    if (mode === "late") assert.equal(X.log.filter((s) => s === "resize 100").length, 1, "late: the replay still delivers the first resize call after the callback threw");
    else {
      assert.equal(X.log.filter((s) => s === "resize 100").length, 1, "early: the resize message after the throw reaches the listener");
      // a callback that threw must not leave 'inside the callback' on: a listener added later, outside, survives the next canvas
      ctl.onResize(() => X.log.push("outer"));
      const a2 = await e2adopt(R, e2fake(100, 50)); X.log.length = 0; a2.resize(); await e2flush();
      assert.equal(X.log.filter((s) => s === "outer").length, 1, "early: after a callback threw, a listener added outside it is not dropped at the next canvas");
    }
  }
  assert.equal(onErr, 0, "onError must not run for a callback's throw");
  assert.equal(seen.length, 0, "no unhandled rejection");
})));

test("W8-E2-4. callback counts: dispose before the microtask 0; two late controls on a free canvas 1 each; on a taken canvas 0 until the next canvas; dispose then a new onCanvas 1 (free) / 0 (taken); onCanvas inside a callback waits for the next canvas; inside a raw lw:canvas handler before any control 1; a newer canvas first 1", () => e2run(async (E) => {
  let R = E.rig(), X = R.X, n = {};
  const cnt = (k) => () => { n[k] = (n[k] | 0) + 1; };
  await e2adopt(R, e2fake(100, 50));
  const d0 = X.ctx.onCanvas(cnt("disposed")); d0.dispose(); await e2flush();
  assert.equal(n.disposed | 0, 0, "dispose() before the late microtask: the callback never runs");
  X.ctx.onCanvas(cnt("a")); X.ctx.onCanvas(cnt("b")); await e2flush();
  assert.deepEqual([n.a, n.b], [1, 1], "two late controls in one tick on a free canvas: each callback exactly once");
  const d1 = X.ctx.onCanvas(cnt("c1")); d1.dispose(); X.ctx.onCanvas(cnt("c2")); await e2flush();
  assert.deepEqual([n.c1 | 0, n.c2 | 0], [0, 0], "dispose() then a new onCanvas() on a canvas a control already took: 0 and 0 (it waits for the next canvas, Q-E4-1)");
  R = E.rig(); X = R.X; n = {};
  await e2adopt(R, e2fake(100, 50));
  const d2 = X.ctx.onCanvas(cnt("c1")); d2.dispose(); X.ctx.onCanvas(cnt("c2")); await e2flush();
  assert.deepEqual([n.c1 | 0, n.c2], [0, 1], "fresh rig, free canvas: dispose() then a new onCanvas(): only the new callback runs, once");
  // onCanvas() inside a late callback: the canvas is now taken, so the inner control waits (Q-E4-1)
  R = E.rig(); X = R.X; n = {};
  await e2adopt(R, e2fake(100, 50));
  X.ctx.onCanvas(() => { cnt("outerL")(); X.ctx.onCanvas(cnt("innerL")); }); await e2flush();
  assert.deepEqual([n.outerL, n.innerL | 0], [1, 0], "late: onCanvas() inside a callback: the inner callback does not run on the same canvas");
  await e2adopt(R, e2fake(300, 150));
  assert.equal(n.innerL, 1, "late: after a second canvas the inner callback runs once");
  // early: control made before the canvas, then onCanvas() inside its callback
  R = E.rig(); X = R.X; n = {};
  X.ctx.onCanvas(() => { cnt("outerE")(); X.ctx.onCanvas(cnt("innerE")); });
  await e2adopt(R, e2fake(100, 50));
  assert.deepEqual([n.outerE, n.innerE | 0], [1, 0], "early: onCanvas() inside the callback: the inner callback gets nothing on this canvas (and the live handler Set does not feed it the same message)");
  await e2adopt(R, e2fake(300, 150));
  assert.equal(n.innerE, 1, "early: after a second canvas the inner callback runs once");
  // inside a user lw:canvas handler
  R = E.rig(); X = R.X; n = {};
  X.ctx.on("lw:canvas", () => { if (!n.once) { n.once = 1; X.ctx.onCanvas(cnt("inH")); } });
  await e2adopt(R, e2fake(100, 50));
  assert.equal(n.inH, 1, "onCanvas() inside a user lw:canvas handler: the callback runs once");
  // a newer canvas that arrives before the microtask: one call, with the NEW canvas
  R = E.rig(); X = R.X; n = {};
  await e2adopt(R, e2fake(100, 50));
  const seen = [];
  R.h.adoptCanvas(e2fake(300, 150));          // its messages are queued first
  X.ctx.onCanvas((cv) => seen.push(cv.width));
  await e2flush();
  assert.deepEqual(seen, [300], "a newer canvas arrives before the late microtask: one call, with the new canvas (width 300), not the old (100)");
}));

test("W8-E2-5. a second canvas: callback again; callback listeners dropped, outer ones kept; a loop not restarted ticks on and reads the new width", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, k = { cb: 0, inner: 0, outer: 0 };
  const ctl = X.ctx.onCanvas((cv, c) => { k.cb++; c.onResize(() => k.inner++); });
  ctl.onResize(() => k.outer++);                         // outside the callback: stays
  await e2adopt(R, e2fake(100, 50));
  ctl.frame(() => X.log.push(ctl.width));                // a loop started outside the callback
  E.tick(); assert.deepEqual(X.log, [100], "control: first canvas, one frame, width 100");
  const a2 = await e2adopt(R, e2fake(300, 150));
  assert.equal(k.cb, 2, "a second canvas runs the callback again");
  a2.resize(); await e2flush();
  assert.equal(k.inner, 1, "after the second canvas ONE inner (callback) listener is left: the first canvas's was dropped (1 call, not 2)");
  assert.equal(k.outer, 1, "the listener added outside the callback survives and gets 1 call");
  X.log.length = 0; E.tick(); E.tick();
  assert.deepEqual(X.log, [300, 300], "the loop was not restarted: 1 frame per tick, reading the new width 300");
}));

test("W8-E2-6. a pause holds through hide/show; a new canvas or resume() clears it; ctl.pause() before the first canvas holds", () => e2run(async (E) => {
  let R = E.rig(), X = R.X;
  const ctl = X.ctx.onCanvas(() => {});
  const a1 = await e2adopt(R, e2fake(100, 50));
  ctl.frame(() => X.log.push("f"));
  assert.equal(E.tick(), 1, "control: loop runs"); E.tick();
  a1.pause(); await e2flush(); X.log.length = 0;
  E.tick(); E.tick(); assert.equal(E.frames(R), 0, "old adoption paused: 0 frames");
  await e2adopt(R, e2fake(100, 50));       // a later canvas clears any pause
  X.log.length = 0; E.tick(); E.tick(); E.tick();
  assert.equal(E.frames(R), 3, "a second canvas clears the pause: 1 frame per tick");
  // ctl.pause() before the first canvas
  R = E.rig(); X = R.X;
  const c2 = X.ctx.onCanvas(() => {});
  c2.pause(); c2.frame(() => X.log.push("f"));
  assert.equal(E.rafQ.length, 0, "paused before any canvas: nothing is scheduled");
  const a = await e2adopt(R, e2fake(100, 50));
  E.tick(); E.tick(); assert.equal(E.frames(R), 0, "the first canvas does not undo a pause made before it: 0 frames on arrival");
  E.setHidden(true); await e2flush(); E.setHidden(false); await e2flush();
  E.tick(); E.tick(); assert.equal(E.frames(R), 0, "hide then show does not undo the pause: 0 frames");
  c2.resume(); E.tick(); E.tick(); E.tick();
  assert.equal(E.frames(R), 3, "ctl.resume() ends the pause: 1 frame per tick");
  assert.ok(a, "adoption kept");
}));

test("W8-E2-7. an old adoption's resize/pause/resume/dispose post nothing after a second adoption or after terminate()+spawn()+new; dispose() alone keeps resize() and pause()", () => e2run(async (E) => {
  const R = E.rig(), h = R.h, wire = e2wire(h);
  const n = (f) => { const k = wire.length; f(); return wire.length - k; };
  const a1 = await e2adopt(R, e2fake()), a2 = await e2adopt(R, e2fake());
  assert.deepEqual([n(() => a1.resize()), n(() => a1.pause()), n(() => a1.resume()), n(() => a1.dispose())], [0, 0, 0, 0], "the first adoption was ended by the second: its resize/pause/resume/dispose post 0 messages");
  assert.equal(E.live(), "1/1/1", "ending the old adoption's dispose() must not touch the new one's listeners");
  assert.deepEqual([n(() => a2.resize()), n(() => a2.pause()), n(() => a2.resume())], [1, 1, 1], "the second adoption still posts 1 message per resize/pause/resume");
  h.terminate(); h.spawn(); const wire2 = e2wire(h);
  const m = (f) => { const k = wire2.length; f(); return wire2.length - k; };
  const a3 = await e2adopt(R, e2fake());
  assert.deepEqual([a1, a2].map((a) => [m(() => a.resize()), m(() => a.pause()), m(() => a.resume()), m(() => a.dispose())]), [[0, 0, 0, 0], [0, 0, 0, 0]], "after terminate()+spawn()+a new adoption: the old adoptions post nothing to the new worker");
  assert.deepEqual([m(() => a3.resize()), m(() => a3.pause()), m(() => a3.resume())], [1, 1, 1], "the new adoption: 1 message each");
  a3.dispose();
  assert.equal(E.live(), "0/0/0", "dispose() removes the listeners and the observer");
  assert.deepEqual([m(() => a3.resize()), m(() => a3.pause())], [1, 1], "after dispose() alone, resize() and pause() still post 1 message each");
}));

test("W8-E2-8. a second adoption that fails (rect, transfer, post) leaves the first alive 1/1/1; observe() throwing is cleaned by terminate()", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let cb = 0;
  const ctl = X.ctx.onCanvas(() => { cb++; }); ctl.onResize((w) => X.log.push("resize " + w));
  const a1 = await e2adopt(R, e2fake(100, 50));
  const cases = { getBoundingClientRect: (c) => { c.rectThrow = true; }, transfer: (c) => { c.xferThrow = true; }, post: (c) => { c.bad = true; } };
  for (const name of Object.keys(cases)) {
    const c2 = e2fake(300, 150); cases[name](c2);
    assert.throws(() => R.h.adoptCanvas(c2), undefined, name + ": the second adoption must throw");
    if (name === "getBoundingClientRect") assert.equal(c2.transfers, 0, "a failing getBoundingClientRect must come BEFORE the transfer (the element is not lost)");
    assert.equal(E.live(), "1/1/1", name + ": the first adoption must stay fully alive (1 resize listener, 1 visibility listener, 1 observer)");
    X.log.length = 0; a1.resize(); await e2flush();
    assert.deepEqual(X.log, ["resize 100"], name + ": the first adoption's resize() still arrives");
    assert.equal(cb, 1, name + ": the callback stays at 1 call");
  }
  const c3 = e2fake(300, 150); E.roThrow = true;
  assert.throws(() => R.h.adoptCanvas(c3), /e2 observe/, "observe() throwing: the error comes out of adoptCanvas");
  E.roThrow = false; R.h.terminate();
  assert.equal(E.live(), "0/0/0", "terminate() after a failed observe(): no listener and no observer left");
}));

test("W8-E2-9. terminate() and destroy() end the adoption (0/0/0); a throwing disconnect() still lets the rest of the teardown finish", () => e2run(async (E) => {
  let R = E.rig(); await e2adopt(R, e2fake()); assert.equal(E.live(), "1/1/1", "control: adopted");
  R.h.terminate(); assert.equal(E.live(), "0/0/0", "terminate() ends the adoption");
  R = E.rig(); await e2adopt(R, e2fake()); R.h.destroy(); assert.equal(E.live(), "0/0/0", "destroy() ends the adoption");
  // disconnect() throws: error out, pending call rejected, lane id free, spawned false, second destroy() completes
  const lay = { capacity: 4, words: 1 }, mk = (h) => h.mailbox(lay, { role: "consumer", id: 5, wake: "manual", onRecord() {} });
  R = E.rig(); await e2adopt(R, e2fake()); mk(R.h);
  let po = "pending"; R.h.call("hang").then(() => { po = "ok"; }, (e) => { po = "REJ " + e.message; });
  await e2flush(); E.discThrow = true;
  assert.throws(() => R.h.terminate(), /e2 disconnect/, "the disconnect() error comes out of terminate()");
  await e2flush();
  assert.match(po, /^REJ /, "the pending call was rejected although disconnect() threw (adoption ends LAST)");
  assert.equal(R.h.spawned, false, "spawned is false: the worker was stopped before the throw");
  assert.doesNotThrow(() => mk(R.h), "the mailbox lane id is free again (retireLanes ran before the throw)");
  R = E.rig(); await e2adopt(R, e2fake());
  assert.throws(() => R.h.destroy(), /e2 disconnect/, "destroy(): the disconnect() error comes out");
  assert.doesNotThrow(() => R.h.destroy(), "a second destroy() finishes (the adoption is already detached) and does not throw");
  assert.equal(R.h.destroyed, true, "a second destroy() leaves destroyed === true");
}));

test("W8-E2-10. onVisibility gives 'visible and not paused'; ctl.visible is the tab only; resume() in a hidden tab waits for the tab", () => e2run(async (E) => {
  let R = E.rig(), X = R.X; const vals = [];
  const ctl = X.ctx.onCanvas(() => {}); ctl.onVisibility((v) => vals.push(v));
  const a = await e2adopt(R, e2fake());
  a.pause(); await e2flush();
  assert.equal(ctl.visible, true, "ctl.visible is true while paused: it reports the tab only");
  E.setHidden(true); await e2flush(); E.setHidden(false); await e2flush(); a.resume(); await e2flush();
  assert.deepEqual(vals, [true, false, false, false, true], "listener values for start, pause, hide, show, resume");
  // resume() in a hidden tab
  R = E.rig(); X = R.X;
  const c2 = X.ctx.onCanvas(() => {}); const a2 = await e2adopt(R, e2fake());
  c2.frame(() => X.log.push("f"));
  E.setHidden(true); await e2flush(); a2.pause(); await e2flush(); a2.resume(); await e2flush();
  E.tick(); E.tick(); assert.equal(E.frames(R), 0, "resume() in a hidden tab: 0 frames until the tab is shown");
  E.setHidden(false); await e2flush(); E.tick(); E.tick();
  assert.equal(E.frames(R), 2, "after the tab is shown: 1 frame per tick");
}));

test("W8-E2-11. frame() rate: the onCanvas() rate is the default, a frame() rate is its own, a later plain frame() goes back, no rate means rAF", () => e2run(async (E) => {
  const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}, { fps: 5 });
  await e2adopt(R, e2fake());
  const near = (d, v) => Math.abs(d - v) < 1e-6;
  E.delays.length = 0; const r0 = E.rafN;
  ctl.frame(() => {});
  assert.deepEqual(E.delays, [200], "fps 5 on onCanvas(): a plain frame() waits 1000/5 = 200 ms");
  assert.equal(E.rafN, r0, "an onCanvas() rate means no requestAnimationFrame call");
  E.delays.length = 0; ctl.frame(() => {}, { fps: 30 }); E.tmTick(); E.tmTick();
  assert.ok(E.delays.length >= 1 && E.delays.every((d) => near(d, 1000 / 30)), "frame(fn, {fps: 30}): delay 1000/30 = 33.33 ms, got " + E.delays.join(","));
  E.delays.length = 0; ctl.frame(() => {}); E.tmTick(); E.tmTick();
  assert.ok(E.delays.length >= 1 && E.delays.every((d) => d === 200), "the next plain frame() is back at 200 ms (the 30 fps rate must not leak), got " + E.delays.join(","));
  assert.equal(E.rafN, r0, "no rAF at all while a rate is set");
  const R2 = E.rig(), c2 = R2.X.ctx.onCanvas(() => {}); await e2adopt(R2, e2fake());
  E.delays.length = 0; const r1 = E.rafN; c2.frame(() => {});
  assert.equal(E.rafN - r1, 1, "no rate anywhere: requestAnimationFrame is used (1 call)");
  assert.deepEqual(E.delays, [], "no rate anywhere: no timer");
}));

test("W8-E2-12. rAF timestamps below the loop start give dt 0, never negative", () => e2run(async (E) => {
  const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), dts = [];
  await e2adopt(R, e2fake());
  const t0 = performance.now();                        // loopLast is set at or after t0
  ctl.frame((dt) => dts.push(dt));
  E.tick(t0 - 50); E.tick(t0 - 50 + 16);
  assert.deepEqual(dts, [0, 16], "first dt (timestamp 50 ms before the loop start) is 0, then 16");
}));

test("W8-E2-13. listeners walk live: self-removal, A removes B, same function twice, added in the walk, dispose in a listener", () => e2run(async (E) => {
  const fire = async (R, a) => { a.resize(); await e2flush(); };
  let R = E.rig(), L = [], ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake());
  const offA = ctl.onResize(() => { L.push("A"); offA(); }); ctl.onResize(() => L.push("B"));
  await fire(R, a); assert.equal(L.join(""), "AB", "a listener removing itself must not skip the next one");
  R = E.rig(); L = []; ctl = R.X.ctx.onCanvas(() => {}); a = await e2adopt(R, e2fake());
  let offB; ctl.onResize(() => { L.push("A"); offB(); }); offB = ctl.onResize(() => L.push("B")); ctl.onResize(() => L.push("C"));
  await fire(R, a); assert.equal(L.join(""), "AC", "A removes B during the walk: B is not called, C is");
  R = E.rig(); L = []; ctl = R.X.ctx.onCanvas(() => {}); a = await e2adopt(R, e2fake());
  const f = () => L.push("f"); const off1 = ctl.onResize(f); ctl.onResize(f);
  await fire(R, a); assert.equal(L.length, 2, "the same function registered twice is called twice");
  off1(); L.length = 0; await fire(R, a); assert.equal(L.length, 1, "removing one registration leaves exactly one");
  R = E.rig(); L = []; ctl = R.X.ctx.onCanvas(() => {}); a = await e2adopt(R, e2fake());
  let added = false; ctl.onResize(() => { L.push("A"); if (!added) { added = true; ctl.onResize(() => L.push("N")); } });
  await fire(R, a); assert.equal(L.join(""), "AN", "a listener added during the walk is visited in the same walk (no copy)");
  R = E.rig(); L = []; ctl = R.X.ctx.onCanvas(() => {}); a = await e2adopt(R, e2fake());
  ctl.onResize(() => { L.push("A"); ctl.dispose(); }); ctl.onResize(() => L.push("B"));
  await fire(R, a); assert.equal(L.join(""), "A", "ctl.dispose() inside a listener ends the walk");
}));

test("W8-E2-14. a stop function ends only its own loop; frame() after dispose() runs nothing (Q-V5 a)", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, ctl = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake());
  const stop1 = ctl.frame(() => X.log.push("f1")), stop2 = ctl.frame(() => X.log.push("f2"));
  E.tick(); assert.equal(X.log.join(), "f2", "control: the second frame() replaced the first");
  X.log.length = 0; stop1(); E.tick(); assert.equal(X.log.join(), "f2", "the OLD stop function must leave the new loop running");
  X.log.length = 0; stop2(); E.tick(); E.tick(); assert.equal(X.log.length, 0, "its own stop function ends the loop");
  X.log.length = 0; ctl.dispose(); ctl.frame(() => X.log.push("g")); E.tick();
  assert.equal(X.log.join(), "", "frame() after dispose() runs nothing (Q-V5 a, R11)");
}));

test("W8-E2-15. width writes: early 1 before the callback and 1 per size message (also when equal); a fresh late control the same as an early one (2 in all, 1 before the callback); a second control on a canvas in use waits (0 callbacks, 0 writes) and gets the next canvas; vis/hold 0", () => e2run(async (E) => {
  let R = E.rig(), X = R.X;
  E.wcount(R);
  X.ctx.onCanvas(() => { X.log.push("cb" + X.w.length); });
  const a = await e2adopt(R, e2fake(100, 50));
  assert.deepEqual(X.log, ["cb1"], "early: exactly 1 write of canvas.width before the callback ran");
  assert.equal(X.w.length, 1, "early: still 1 write after the adoption (nothing else writes)");
  a.resize(); await e2flush(); assert.equal(X.w.length, 2, "early: one size message = one write");
  a.resize(); await e2flush(); assert.equal(X.w.length, 3, "early: a second size message with an EQUAL size writes again");
  a.pause(); a.resume(); E.setHidden(true); E.setHidden(false); await e2flush();
  assert.equal(X.w.length, 3, "pause, resume, hide, show (vis/hold messages) write nothing");
  R = E.rig(); X = R.X; E.wcount(R);
  await e2adopt(R, e2fake(100, 50));
  assert.equal(X.w.length, 0, "late: the worker's keeper writes nothing before a control takes the canvas");
  X.ctx.onCanvas(() => { X.log.push("cb" + X.w.length); }).onResize((w, h) => X.log.push("resize " + w + "x" + h));
  await e2flush();
  assert.deepEqual(X.log, ["cb1", "resize 100x50"], "late on a fresh canvas, equal size: 1 write before the callback (as an early one); the onResize listener is called once, with the size");
  assert.equal(X.w.length, 2, "late on a fresh canvas, equal size: 2 writes in all (the adoption, then the first size step), as an early control");
  for (const [rw, rh] of [[77, 50], [100, 33]]) {       // the width alone, the height alone; a write sets both
    R = E.rig(); X = R.X; E.wcount(R);
    const c = e2fake(100, 50), b = await e2adopt(R, c);
    c.rw = rw; c.rh = rh; b.resize(); await e2flush();
    assert.equal(X.w.length, 0, "late, new size: the keeper writes nothing");
    X.ctx.onCanvas((cv) => { X.log.push("cb" + X.w.length + " " + cv.width + "x" + cv.height); }).onResize((w, h) => X.log.push("resize " + w + "x" + h));
    await e2flush();
    assert.deepEqual(X.log, ["cb1 " + rw + "x" + rh, "resize " + rw + "x" + rh], "late, a size that changed while nobody had the canvas: written before the callback, 1 onResize call");
    assert.equal(X.w.length, 2, "late, new size: 2 writes in all (adoption and first size step), as an early control");
  }
  R = E.rig(); X = R.X; E.wcount(R);
  X.ctx.onCanvas(() => { X.log.push("first"); });
  await e2adopt(R, e2fake(100, 50));
  X.w.length = 0;
  X.ctx.onCanvas(() => { X.log.push("second"); });
  await e2flush();
  assert.deepEqual(X.log, ["first"], "a second onCanvas() on a canvas in use: its callback does not run, the first one's not again");
  assert.equal(X.w.length, 0, "a second onCanvas() on a canvas in use: 0 writes, the picture stays");
  X.log.length = 0; X.w.length = 0;
  await e2adopt(R, e2fake(100, 50));
  assert.deepEqual(X.log, ["first", "second"], "after a second canvas: the first control's callback, then the waiting one's, once each");
  assert.equal(X.w.length, 1, "after a second canvas: 1 write (the early control's), the waiting late control adds none");
  R = E.rig(); X = R.X; E.wcount(R);
  await e2adopt(R, e2fake(100, 50));
  X.ctx.onCanvas((cv, k) => { X.log.push("cb" + X.w.length); k.dispose(); });
  await e2flush();
  assert.deepEqual([X.log, X.w.length], [["cb1"], 1], "late: a callback that disposes: 1 write before it and 0 after it (the size step is skipped)");
}));

test("W8-E2-16. retention: 200 adoptions on one handle, the last disposed: 0/0/0 and no element alive after three forced GCs", () => e2run(async (E) => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc"), settle = () => { gc(); return new Promise((r) => E2_ST(r, 50)); };
  const R = E.rig(), refs = [];
  // a function of its own: a loop body's last local stays alive in a suspended frame
  const one = (last) => { const c = e2fake(); refs.push(new WeakRef(c)); const a = R.h.adoptCanvas(c); if (last) a.dispose(); };
  for (let i = 0; i < 200; i++) one(i === 199);
  assert.equal(E.live(), "0/0/0", "after 200 adoptions and the last disposed: 0 listeners, 0 observers");
  await settle(); await settle(); await settle();
  let live = 0; for (const r of refs) if (r.deref() !== undefined) live++;
  assert.equal(live, 0, "elements still alive after three GCs: a dead adoption (or a disposed handle) still holds its element");
}));

test("W8-E2-17. a listener that takes itself off and registers again is called once per message (resize, visibility)", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake());
    let n = 0, off; const f = () => { if (++n >= 50) return; off(); off = ctl[on](f); };   // 50: without a bound the walk never ends
    off = ctl[on](f);
    if (on === "onResize") a.resize(); else E.setHidden(true);
    await e2flush(); E.hidden = false;
    assert.equal(n, 1, on + ": 1 call per message, as on 1.5.0 (an unbounded walk hangs the worker)");
  }
}));

test("W8-E2-18. the rest of the rules: visibility listeners of the callback, a hold that ends with its adoption, dispose(), interval, an old controller before the next adoption", () => e2run(async (E) => {
  let R = E.rig(), X = R.X, n = 0;
  X.ctx.onCanvas((c, k) => { k.onVisibility(() => n++); });
  await e2adopt(R, e2fake()); await e2adopt(R, e2fake()); n = 0; E.setHidden(true); await e2flush();
  assert.equal(n, 1, "second canvas: the first callback's onVisibility() listener is dropped (1 call, not 2)");
  R = E.rig(); X = R.X; n = 0;
  (await e2adopt(R, e2fake())).pause(); await e2flush(); await e2adopt(R, e2fake());
  X.ctx.onCanvas((c, k) => { k.frame(() => n++); }); await e2flush(); E.tick(); E.tick();
  assert.equal(n, 2, "a new canvas clears the kept pause too: a late control runs, 1 frame per tick");
  R = E.rig(); X = R.X; n = 0;
  const ctl = X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake());
  ctl.frame(() => n++); E.tick(); ctl.dispose(); E.tick(); E.tick();
  assert.equal(n, 1, "ctl.dispose() ends the running loop");
  n = 0; ctl.onVisibility(() => n++); ctl.onResize(() => n++); a.pause(); a.resize(); E.setHidden(true); await e2flush();
  assert.equal(n, 0, "after ctl.dispose() no pause, size or visibility message reaches the control");
  R = E.rig(); const c2 = R.X.ctx.onCanvas(() => {}, { interval: 40 }); await e2adopt(R, e2fake());
  const r0 = E.rafN; E.delays.length = 0; c2.frame(() => {}); c2.frame(() => {}, { interval: 70 }); E.tmTick(); c2.frame(() => {}); E.tmTick();
  assert.deepEqual([E.delays, E.rafN - r0], [[40, 70, 70, 40, 40], 0], "interval: 40 from onCanvas(), 70 for its own frame(), then 40 again; no rAF");
  R = E.rig(); const old = await e2adopt(R, e2fake()); R.h.terminate(); R.h.spawn(); const w = e2wire(R.h);
  old.resize(); old.pause(); old.resume();
  assert.deepEqual(w, [], "after terminate() + spawn(), before a new adoption: the old controller posts nothing");
}));

// ===========================================================================
// W8-E6-2* (wave 8, lane E6, unit E-2): the canvas control rows R2 R4 R5 R6 R7 R10 R11 of the audit
// (.handoff/audit-w8/verify/VERDICTS.md section 3, cases V102 N125 V104 V105 V106 V116 V107 V110 V111 and E21's scene).
// Rulings: Q-V3 X2c (R2: the walk runs the entries at its start and what THEY add, one level; not a function that
// registers itself again), Q-V4 (a) (R7: a listener put on control B by control A's callback is dropped when that
// callback runs again, at A's next canvas), Q-V5 (a) (R11: frame() on a disposed control starts nothing and returns a stop function), Q-E5-2 (the
// remount edge [P, Q] is ruled and documented). R4 X3, R5 X4, R6 X5, R10 X10. Expected values come from the audit's cases
// and these rulings, not from a run. Every test is red on the frozen build 3f837e6f (each says where).
// ===========================================================================
test("W8-E6-2a. R2 walk (X2c): a chain of additions ends after 2 calls (resize, visibility); a single additive registration 1 call; E21's scene 'A B X'", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {   // V102: frozen 31 calls (the cap of 30 + 1)
    const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake());
    let calls = 0, chain = 0;
    const link = () => () => { calls++; if (chain < 30) { chain++; ctl[on](link()); } };
    ctl[on](link());
    if (on === "onResize") a.resize(); else E.setHidden(true);
    await e2flush(); E.hidden = false;
    assert.equal(calls, 2, on + ": one message, one listener at its start: it and the one it added run, the one THAT added waits (frozen: 31)");
    assert.equal(chain, 2, on + ": two registrations in the message");
  }
  { // N125: one listener adds a listener once; a second one starts a self-feeding chain. Frozen addChain 500 (cap).
    const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake());
    let dispatches = 0, addChain = 0, ranB = false;
    ctl.onResize(() => { dispatches++; if (dispatches === 1) ctl.onResize(() => { if (dispatches === 1) ranB = true; }); });
    ctl.onResize(() => { if (addChain === 0) { const sn = () => { addChain++; if (addChain < 500) ctl.onResize(sn); }; ctl.onResize(sn); } });
    a.resize(); await e2flush();
    assert.equal(dispatches, 1, "N125: one resize message");
    assert.equal(ranB, true, "N125: a listener added in the walk runs in it (W8-E2-13's 'AN' rule)");
    assert.equal(addChain, 1, "N125: the self-feeding chain runs once in the message (frozen 500)");
  }
  { // E21: A takes itself off and registers again, B adds X once: message 1 is 'A B X'. Frozen 'A B A' (A runs twice).
    const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake()), log = [];
    let msgs = 0, offA = null, added = false;
    ctl.onResize(() => { msgs++; log.push("|" + msgs); });
    const A = () => { log.push("A"); offA(); offA = ctl.onResize(A); };
    offA = ctl.onResize(A);
    ctl.onResize(() => { log.push("B"); if (!added) { added = true; ctl.onResize(() => log.push("X")); } });
    a.resize(); await e2flush();
    assert.equal(log.join(" "), "|1 A B X", "E21 message 1: A once, B once, X (added by B) once");
  }
}));

test("W8-E6-2b. R2 ruled edge (Q-E5-2, documented): listeners [P, Q], Q takes P off and registers it again: P1 Q1 P1 Q2 P2", () => e2run(async (E) => {
  // The RULED edge: P, taken off and registered again by Q, was added in the walk by a function other than itself, so it runs
  // again in message 1 (one level of additions). Message 2 is the plain [Q, P] order. Pinned on purpose; README / LEDGER E21 say so.
  const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {}), a = await e2adopt(R, e2fake()), log = [];
  let msgs = 0, offP = null, once = false;
  ctl.onResize(() => { msgs++; });
  const P = () => log.push("P" + msgs);
  offP = ctl.onResize(P);
  ctl.onResize(() => { log.push("Q" + msgs); if (!once) { once = true; offP(); offP = ctl.onResize(P); } });
  a.resize(); await e2flush(); a.resize(); await e2flush();
  assert.equal(log.join(" "), "P1 Q1 P1 Q2 P2", "ruled order P1 Q1 P1 Q2 P2 (frozen: P1 Q1 Q2 P2, the re-registered P waits for message 2)");
}));

test("W8-E6-2c. R4: a waiting control made while the tab is hidden starts not visible: no loop tick while hidden, ticks once shown", () => e2run(async (E) => {
  // V104 / F121 / N123: frozen B.visible true, every tick runs in the hidden tab.
  const R = E.rig(), X = R.X, A = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake());
  E.setHidden(true); await e2flush();
  assert.equal(A.visible, false, "setup: the control holding the canvas saw the hide");
  const B = X.ctx.onCanvas(() => {});                // a canvas in use: B waits
  await e2flush();
  assert.equal(B.visible, false, "a control made in a hidden tab reads visible false (frozen: true)");
  let ticks = 0; B.frame(() => { ticks++; }, { interval: 5 });
  for (let i = 0; i < 5; i++) { E.tmTick(); E.tick(); }
  assert.equal(ticks, 0, "no loop tick while the tab is hidden (frozen: every tick)");
  E.setHidden(false); await e2flush();
  assert.equal(B.visible, true, "control: shown again, visible true");
  E.tmTick(); E.tick();
  assert.ok(ticks >= 1, "control: the loop runs once the tab is shown");
}));

test("W8-E6-2d. R5: the first canvas adopted while the tab is hidden: ctl.visible is false inside the callback (first and second canvas)", () => e2run(async (E) => {
  // V105 / F126 / N122: frozen true inside the callback at canvas 1 and 2, false right after.
  const R = E.rig(), X = R.X, seen = [];
  const ctl = X.ctx.onCanvas((c, k) => { seen.push(k.visible); });
  E.hidden = true;                                   // hidden before the first adoption (no message: the tab was hidden at load)
  await e2adopt(R, e2fake());
  assert.deepEqual(seen, [false], "canvas 1: ctl.visible inside the callback is false (frozen: true)");
  assert.equal(ctl.visible, false, "and false after the callback");
  await e2adopt(R, e2fake());
  assert.deepEqual(seen, [false, false], "canvas 2, still hidden: false inside the callback");
  E.hidden = false; await e2adopt(R, e2fake());
  assert.deepEqual(seen, [false, false, true], "control: a visible tab gives true inside the callback");
}));

test("W8-E6-2e. R6: frame() replacing a loop cancels the old loop's pending frame (timer replaced by timer, rAF replaced from outside by a timer)", () => e2run(async (E) => {
  // V106 / F122 / N121 (frozen: the new loop waits for the old 1500 ms timer) and V116 / F127 (rAF replaced from a message: frozen the old rAF stays queued).
  let R = E.rig(), X = R.X, ctl = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake());
  E.delays.length = 0;
  ctl.frame(() => X.log.push("old"), { interval: 1500 });
  ctl.frame(() => X.log.push("new"), { interval: 20 });
  assert.deepEqual(E.delays, [1500, 20], "the new loop arms its own first frame at once (frozen: [1500], it waits for the old timer)");
  assert.equal(E.tm.length, 1, "the old loop's pending timer is cancelled: one timer left");
  E.tmTick();
  assert.deepEqual(X.log, ["new"], "the first frame that comes is the new loop's, once");
  R = E.rig(); X = R.X; ctl = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake());
  ctl.frame(() => X.log.push("raf")); E.tick(); E.tick();   // a running rAF loop, a frame pending
  assert.equal(E.rafQ.length, 1, "setup: one rAF pending");
  const c0 = E.cafN; E.delays.length = 0; X.log.length = 0;
  ctl.frame(() => X.log.push("slow"), { interval: 600 });   // from outside the loop's own callback
  assert.equal(E.rafQ.length, 0, "the old loop's pending rAF is cancelled (frozen: still queued, it ticks the new function at once)");
  assert.ok(E.cafN > c0, "cancelAnimationFrame was called");
  assert.deepEqual(E.delays, [600], "the new loop's first frame is a 600 ms timer");
  E.tick(); assert.equal(X.log.length, 0, "no frame at the old rAF tick");
}));

test("W8-E6-2f. R7 (Q-V4 a): a listener control A's callback puts on control B is dropped when that callback runs again (A's next canvas): 1 call per resize after 3 canvases", () => e2run(async (E) => {
  // V107 / F123: frozen 3 calls of the listener on B per resize after 3 canvases (one piled up per canvas).
  const R = E.rig(), X = R.X, n = { cbs: 0, own: 0, other: 0, sizes: 0 };
  const B = X.ctx.onCanvas(() => {});
  B.onResize(() => { n.sizes++; });                  // outside any callback: stays
  X.ctx.onCanvas((c, k) => { n.cbs++; k.onResize(() => { n.own++; }); B.onResize(() => { n.other++; }); });
  let a = null;
  for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
  assert.equal(n.cbs, 3, "setup: the callback ran for each of the 3 canvases");
  n.own = 0; n.other = 0; n.sizes = 0;
  a.resize(); await e2flush();
  assert.equal(n.sizes, 1, "setup: one resize message reaches B's own listener once");
  assert.equal(n.own, 1, "the callback's listener on its own control: 1 call");
  assert.equal(n.other, 1, "the callback's listener on the OTHER control: 1 call, not 3 (frozen 3)");
}));

test("W8-E6-2g. R10: an async callback that rejects reaches h.on('error') as { message }, once, not onError (before the first await, after it, a late control, a waiting control)", () => u1quiet(async (seen) => e2run(async (E) => {
  // V110 / N124: frozen nothing arrives on h.on("error") in any of the four. The rejection also stays unhandled (like a post handler's), u1quiet absorbs it.
  let onErr = 0;
  for (const mode of ["sync-part", "after-await", "late", "waiting"]) {
    const R = E.rig({ onError: () => { onErr++; } }), X = R.X, msg = "e6-" + mode;
    const mk = () => X.ctx.onCanvas(mode === "after-await" ? async () => { await Promise.resolve(); throw new Error(msg); } : async () => { throw new Error(msg); });
    if (mode === "late") { await e2adopt(R, e2fake()); mk(); }
    else if (mode === "waiting") { X.ctx.onCanvas(() => {}); await e2adopt(R, e2fake()); mk(); await e2adopt(R, e2fake()); }   // waits on a taken canvas, runs at the next one
    else { mk(); await e2adopt(R, e2fake()); }
    await e2flush(); await e2flush();
    assert.deepEqual(X.errs, [{ message: msg }], mode + ": the async callback's rejection arrives once in h.on('error')");
  }
  await new Promise((r) => E2_ST(r, 30));
  assert.equal(seen.length, 4, "each rejection is also thrown again in the worker (unhandled), as a post handler's: one per mode");
  { const R = E.rig(), X = R.X; let called = 0; X.ctx.onCanvas(() => ({ then() { called++; } })); await e2adopt(R, e2fake()); await e2flush();
    assert.equal(called, 0, "a thenable that is not a native promise: its then() is not called"); }
  assert.equal(onErr, 0, "onError must not run for a callback's rejection");
})));

test("W8-E6-2h. R11 (Q-V5 a): frame() on a disposed control starts nothing (0 ticks, no timer, no rAF) and returns a function", () => e2run(async (E) => {
  // V111 / N126: frozen 20 of 20 ticks while hidden and after pause; here frozen: the loop runs.
  const R = E.rig(), X = R.X, ctl = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake());
  ctl.dispose();
  const r0 = E.rafN, t0 = E.delays.length;
  const s1 = ctl.frame(() => X.log.push("raf")), s2 = ctl.frame(() => X.log.push("timer"), { interval: 5 });
  for (let i = 0; i < 3; i++) { E.tick(); E.tmTick(); }
  assert.equal(X.log.length, 0, "no tick of a loop started on a disposed control (frozen: runs)");
  assert.deepEqual([E.rafN - r0, E.delays.length - t0], [0, 0], "no rAF and no timer armed");
  assert.equal(typeof s1, "function", "frame() still returns a stop function");
  assert.equal(typeof s2, "function", "also with an interval");
  s1(); s2();                                        // a no-op, does not throw
}));

// ===========================================================================
// W8-E3 (wave 8, lane E3): who writes canvas.width / height when two controls share a canvas.
// Expected values come from E3/PLAN-DELTA.md (O9 .. O11 and its ASSERTIONS W8-E3-1 .. -9), not from a run.
// Guards (green on 7fd47700): only W8-E3-8. Every other test is red there.
// ===========================================================================
// Like E.wcount, and every write also lands in X.log as "write <v>", so the order against callbacks shows.
const e3w = (R) => R.X.ctx.on("lw:canvas", (d) => {
  const c = d.canvas; let w = c.width;
  Object.defineProperty(c, "width", { get: () => w, set: (v) => { w = v; R.X.w.push(v); R.X.log.push("write " + v); }, configurable: true });
});

test("W8-E3-1. a late control writes nothing at a size message while a live early control does: [77], the listener saw 1, an equal message 1; two early controls [77,77], then 2", () => e2run(async (E) => {
  let R = E.rig(), X = R.X; e3w(R);
  let seen = -1;
  X.ctx.onCanvas(() => {}).onResize(() => { seen = X.w.length; });
  let c = e2fake(100, 50), a = await e2adopt(R, c);
  X.ctx.onCanvas(() => {}); await e2flush();
  X.w.length = 0;
  c.rw = 77; a.resize(); await e2flush();
  assert.deepEqual(X.w, [77], "early + late, size message 77: only the early control writes");
  assert.equal(seen, 1, "early + late: control 1's listener saw 1 write");
  X.w.length = 0; a.resize(); await e2flush();
  assert.equal(X.w.length, 1, "early + late, equal size message: 1 write");
  R = E.rig(); X = R.X; e3w(R);
  X.ctx.onCanvas(() => {}); X.ctx.onCanvas(() => {});
  c = e2fake(100, 50); a = await e2adopt(R, c); X.w.length = 0;
  c.rw = 77; a.resize(); await e2flush();
  assert.deepEqual(X.w, [77, 77], "two early controls, size message 77: both write");
  X.w.length = 0; a.resize(); await e2flush();
  assert.equal(X.w.length, 2, "two early controls, equal size message: 2 writes");
}));

test("W8-E3-2. early + late, a second canvas: 1 write, before control 1's callback; the late callback runs once", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; e3w(R);
  X.ctx.onCanvas(() => { X.log.push("cb1 w" + X.w.length); });
  await e2adopt(R, e2fake(100, 50));
  X.ctx.onCanvas(() => { X.log.push("cb2"); }); await e2flush();
  X.w.length = 0; X.log.length = 0;
  await e2adopt(R, e2fake(300, 50));
  assert.deepEqual(X.w, [300], "second canvas: exactly 1 write (the early control's), the late control adds none");
  assert.deepEqual(X.log, ["write 300", "cb1 w1", "cb2"], "second canvas: the write comes before control 1's callback; the late callback runs once");
}));

test("W8-E3-3. control 1 sets its own width 20: a late control on that canvas gets nothing and writes 0, the width stays 20, an equal message gives [100,20]; two late controls in one tick: the second writes 0 and the width stays 20", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; e3w(R);
  const own = (cv, k) => { cv.width = 20; k.onResize((w, h) => { k.canvas.width = 20; }); };   // the control's own width after each write
  X.ctx.onCanvas(own);
  const c = e2fake(100, 50), a = await e2adopt(R, c);
  assert.deepEqual(X.w, [100, 20], "control 1: its adoption write, then its own width 20");
  const late = X.ctx.onCanvas(() => {}); await e2flush();
  assert.deepEqual(X.w, [100, 20], "late control on a canvas control 1 holds: 0 writes");
  assert.equal(late.width, 0, "late control: it has no canvas yet, ctl.width is 0");
  assert.equal(late.canvas, null, "late control: ctl.canvas is null");
  X.w.length = 0; a.resize(); await e2flush();
  assert.deepEqual(X.w, [100, 20], "equal size message: control 1 writes 100 and sets 20, the waiting late control writes nothing");
  // two late controls in one tick on a free canvas; the first one's onResize sets 20 (a compare of canvas.width would write 100 for the second)
  const R2 = E.rig(), X2 = R2.X; e3w(R2);
  await e2adopt(R2, e2fake(100, 50)); X2.w.length = 0;
  const l1 = X2.ctx.onCanvas((cv, k) => { k.onResize(() => { k.canvas.width = 20; }); });
  const l2 = X2.ctx.onCanvas(() => { X2.log.push("B w" + X2.w.length); }); await e2flush();
  assert.deepEqual(X2.w, [100, 100, 20], "two late controls: the first writes twice (adoption, size step) and sets 20; the second writes 0");
  assert.equal(l2.width, 20, "the second late control: the width stays 20");
  assert.equal(l1.width, 20, "the first late control: the width is 20");
}));

test("W8-E3-4. control 1 drew and was disposed, then a late control: every cell 0 writes and 0 callbacks (also with its own width 20; also 77x50 and 100x33); a second canvas then gives [write 100, cb w1]", () => e2run(async (E) => {
  for (const own of [false, true]) for (const msg of [false, true]) {   // msg: an equal size message after control 1 is gone (the observer's first call)
    const R = E.rig(), X = R.X; e3w(R);
    const c1 = X.ctx.onCanvas((cv) => { X.log.push("draw"); if (own) cv.width = 20; });
    const a = await e2adopt(R, e2fake(100, 50)); c1.dispose();
    if (msg) { a.resize(); await e2flush(); }
    X.w.length = 0;
    X.log.length = 0;
    X.ctx.onCanvas(() => { X.log.push("cb w" + X.w.length); }); await e2flush();
    const tag = "equal size, control 1 disposed" + (own ? " (its own width 20)" : "") + (msg ? ", after an equal size message" : "");
    assert.equal(X.w.length, 0, tag + ": the late control writes 0 times");
    assert.deepEqual(X.log, [], tag + ": the late callback does not run on that canvas");
    await e2adopt(R, e2fake(100, 50));
    assert.deepEqual(X.log, ["write 100", "cb w1"], tag + ": a second canvas: 1 write, then the callback");
  }
  for (const [rw, rh] of [[77, 50], [100, 33]]) {
    const R = E.rig(), X = R.X; e3w(R);
    const c1 = X.ctx.onCanvas(() => {}), c = e2fake(100, 50), a = await e2adopt(R, c);
    c1.dispose(); c.rw = rw; c.rh = rh; a.resize(); await e2flush(); X.w.length = 0; X.log.length = 0;
    X.ctx.onCanvas(() => { X.log.push("cb w" + X.w.length); }); await e2flush();
    assert.equal(X.w.length, 0, rw + "x" + rh + " after control 1 is gone: the late control writes 0 times");
    assert.deepEqual(X.log, [], rw + "x" + rh + ": the late callback does not run on that canvas");
    await e2adopt(R, e2fake(100, 50));
    assert.deepEqual(X.log, ["write 100", "cb w1"], rw + "x" + rh + ": a second canvas: 1 write, then the callback");
  }
}));

test("W8-E3-5. a fresh late control logs the same as an early one: write, cb, vis true, write, resize 100", () => e2run(async (E) => {
  const cb = (X) => (cv, k) => { X.log.push("cb"); k.onVisibility((v) => X.log.push("vis " + v)); k.onResize((w) => X.log.push("resize " + w)); };
  let R = E.rig(), X = R.X; e3w(R);
  X.ctx.onCanvas(cb(X));
  (await e2adopt(R, e2fake(100, 50))).resize(); await e2flush();
  const early = X.log.slice();
  assert.deepEqual(early, ["write 100", "cb", "vis true", "write 100", "resize 100"], "early control: adopt write, cb, vis, size write, resize");
  R = E.rig(); X = R.X; e3w(R);
  await e2adopt(R, e2fake(100, 50));
  X.ctx.onCanvas(cb(X)); await e2flush();
  assert.deepEqual(X.log, early, "late control on a fresh canvas: the same log as the early one (a replay that skips a write differs)");
}));

test("W8-E3-6. control disposed, a second canvas of equal size with nobody alive, then a late control: 2 writes", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; e3w(R);
  const c1 = X.ctx.onCanvas(() => {});
  await e2adopt(R, e2fake(100, 50)); c1.dispose();
  await e2adopt(R, e2fake(100, 50)); X.w.length = 0;
  X.ctx.onCanvas(() => {}); await e2flush();
  assert.equal(X.w.length, 2, "a new canvas nobody has used: the late control writes 2 times, though the size equals the old canvas's last write");
}));

test("W8-E3-7. two late controls in one tick on a fresh canvas: 2 writes in all, both before the second callback; then 1 per size message and 1 per new canvas", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; e3w(R);
  const c = e2fake(100, 50), a = await e2adopt(R, c);
  X.w.length = 0;
  X.ctx.onCanvas(() => { X.log.push("A w" + X.w.length); });
  X.ctx.onCanvas(() => { X.log.push("B w" + X.w.length); });
  await e2flush();
  assert.equal(X.w.length, 2, "two late controls: 2 writes in all (the first replay writes and records, the second finds the size equal)");
  assert.deepEqual(X.log.filter((s) => s[0] === "A" || s[0] === "B"), ["A w1", "B w2"], "both writes happened before the second callback ran");
  X.w.length = 0; c.rw = 77; a.resize(); await e2flush();
  assert.equal(X.w.length, 1, "two late controls, one size message: 1 write");
  X.w.length = 0; await e2adopt(R, e2fake(300, 50));
  assert.equal(X.w.length, 1, "two late controls, a new canvas: 1 write");
}));

test("W8-E3-8. early + late, control 1 disposed, size message 77: no write and the late ctl.width is 0; a second canvas then writes 100 and the late ctl.width is 100", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; e3w(R);
  const c1 = X.ctx.onCanvas(() => {}), c = e2fake(100, 50), a = await e2adopt(R, c);
  const late = X.ctx.onCanvas(() => {}); await e2flush();
  c1.dispose(); X.w.length = 0;
  c.rw = 77; a.resize(); await e2flush();
  assert.deepEqual(X.w, [], "control 1 gone: the waiting late control has no canvas and writes nothing");
  assert.equal(late.width, 0, "the late control's ctl.width is 0");
  await e2adopt(R, e2fake(100, 50));
  assert.deepEqual(X.w, [100], "a second canvas: the late control writes it, once");
  assert.equal(late.width, 100, "the late control's ctl.width is 100");
}));

test("W8-E3-9. the mark holds when control 1 throws; a control made inside a user handler after control 1 waits for the next canvas (before control 1, on lw:canvas: it replays); terminate + spawn forgets the old writes", () => e2run(async (E) => {
  // control 1's callback throws at the second canvas; its listener throws at a size message
  let R = E.rig(), X = R.X; e3w(R);
  let boom = false;
  X.ctx.onCanvas(() => { if (boom) throw new Error("e3 cb"); }).onResize(() => { if (boom) throw new Error("e3 rs"); });
  let c = e2fake(100, 50), a = await e2adopt(R, c);
  X.ctx.onCanvas(() => { X.log.push("late"); }); await e2flush();
  boom = true; X.w.length = 0; X.log.length = 0;
  await e2adopt(R, e2fake(300, 50));
  assert.deepEqual(X.w, [300], "control 1's callback throws: its write was made, the late control writes 0");
  assert.ok(X.log.indexOf("late") >= 0, "control 1's callback throws: the late callback still ran");
  R = E.rig(); X = R.X; e3w(R); boom = true;
  X.ctx.onCanvas(() => {}).onResize(() => { throw new Error("e3 rs"); });
  c = e2fake(100, 50); a = await e2adopt(R, c);
  X.ctx.onCanvas(() => {}); await e2flush(); X.w.length = 0;
  c.rw = 77; a.resize(); await e2flush();
  assert.deepEqual(X.w, [77], "control 1's resize listener throws: the late control writes 0");
  // the cell above no longer reaches the mark (a late control on a canvas control 1 holds waits): the same with two late controls in one tick
  R = E.rig(); X = R.X; e3w(R);
  c = e2fake(100, 50); a = await e2adopt(R, c);
  X.ctx.onCanvas(() => {}).onResize(() => { throw new Error("e3 rs"); });
  X.ctx.onCanvas(() => {}); await e2flush(); X.w.length = 0;
  c.rw = 77; a.resize(); await e2flush();
  assert.deepEqual(X.w, [77], "two late controls, the first one's resize listener throws: the second writes 0");
  // onCanvas() inside a user handler, registered before or after control 1
  for (const type of ["lw:canvas", "lw:canvas:size"]) for (const before of [true, false]) {
    const tag = "onCanvas() in a '" + type + "' handler registered " + (before ? "before" : "after") + " control 1: ";
    R = E.rig(); X = R.X; e3w(R);
    let made = 0;
    const raw = () => X.ctx.on(type, () => { if (!made++) X.ctx.onCanvas(() => { X.log.push("late"); }); });
    if (before) raw();
    X.ctx.onCanvas(() => {});
    if (!before) raw();
    c = e2fake(100, 50); a = await e2adopt(R, c);
    if (type === "lw:canvas:size") { X.w.length = 0; c.rw = 77; a.resize(); await e2flush(); }
    assert.deepEqual(X.w, type === "lw:canvas" ? [100] : [77], tag + "control 1 writes once, the late one writes 0");
    const replays = type === "lw:canvas" && before;   // made before control 1 wrote: the canvas is free, the replay runs
    assert.equal(X.log.filter((s) => s === "late").length, replays ? 1 : 0, tag + (replays ? "the late callback ran once" : "the late callback did not run on this canvas"));
    if (!replays) {
      await e2adopt(R, e2fake(100, 50));
      assert.equal(X.log.filter((s) => s === "late").length, 1, tag + "a second canvas: the late callback ran once");
    }
  }
  // a new worker has a new record of writes
  R = E.rig(); X = R.X; e3w(R);
  X.ctx.onCanvas(() => {}); await e2adopt(R, e2fake(100, 50));
  R.h.terminate(); R.h.spawn(); e3w(R);
  await e2adopt(R, e2fake(100, 50)); X.w.length = 0;
  X.ctx.onCanvas(() => {}); await e2flush();
  assert.equal(X.w.length, 2, "terminate + spawn, a new canvas of the same size, then a late control: 2 writes");
}));

// ===========================================================================
// W8-E4 (wave 8, lane E4): a control made while another holds the canvas waits for the next canvas (Q-E4-1: Wait).
// Expected values come from E4/PLAN-DELTA.md (O12a .. O12e, its ASSERTIONS W8-E4-1 .. -7, the RISK paragraph for -8 .. -13
// and the ORCHESTRATOR ADDENDUM), not from a run. Canvases are 40x20 and 90x20 (css px, dpr 1) unless a test says so.
// Red on: -1 .. -4 on c11c1b23; -5, -6 on fixT 64f14d86; -7 has its mutant (`skip = null;` dropped).
// -8 .. -13 pin code O12b does not touch (regression pins: they are green on every build, they exist to kill mutants R8+R9, R11, R12, R20, R22, R24).
// ===========================================================================
const e4fake = (w) => e2fake(w, 20);

test("W8-E4-1. P1: next() as a promise, two layers in one worker: the second control gets the second canvas, not the first again", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let bg = null, fg = null;
  const next = () => new Promise((r) => X.ctx.onCanvas((c, k) => { k.dispose(); r(c); }));
  (async () => { bg = await next(); fg = await next(); })();
  (await e2adopt(R, e4fake(40))).dispose();
  (await e2adopt(R, e4fake(90))).dispose();
  await e2flush();
  assert.ok(bg && fg, "both next() promises resolved");
  assert.deepEqual([bg === fg ? "SAME" : "two", bg.width, fg.width], ["two", 40, 90], "two different canvases, widths 40 and 90");
}));

test("W8-E4-2. P2: a callback that disposes and registers again after await 0, early and late: 1 call per canvas (capped at 50)", () => e2run(async (E) => {
  for (const early of [true, false]) {
    const R = E.rig(), X = R.X; let n = 0;
    const draw = async (c, k) => { n++; k.dispose(); await 0; if (n < 50) X.ctx.onCanvas(draw); };
    if (early) X.ctx.onCanvas(draw);
    await e2adopt(R, e4fake(40));
    if (!early) X.ctx.onCanvas(draw);
    await e2flush();
    assert.equal(n, 1, (early ? "early" : "late") + ": one call on the first canvas");
    await e2adopt(R, e4fake(90));
    assert.equal(n, 2, (early ? "early" : "late") + ": two calls after the second canvas");
  }
}));

test("W8-E4-3. P3: a callback that disposes and registers again in a timer: 1 call after 10 ticks, 2 after a second canvas", () => e2run(async (E) => {
  for (const early of [true, false]) {
    const R = E.rig(), X = R.X; let n = 0;
    const draw = (c, k) => { n++; k.dispose(); setTimeout(() => { X.ctx.onCanvas(draw); }, 0); };
    if (early) X.ctx.onCanvas(draw);
    await e2adopt(R, e4fake(40));
    if (!early) X.ctx.onCanvas(draw);
    await e2flush();
    for (let i = 0; i < 10; i++) { E.tmTick(); await e2flush(); }
    assert.equal(n, 1, (early ? "early" : "late") + ": still 1 call after 10 timer ticks");
    await e2adopt(R, e4fake(90));
    assert.equal(n, 2, (early ? "early" : "late") + ": 2 calls after the second canvas");
  }
}));

test("W8-E4-4. P4: a scene message, then its canvas, twice: each scene draws on its own canvas", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, log = []; let cur = null;
  X.ctx.on("scene", (s) => { if (cur) cur.dispose(); cur = X.ctx.onCanvas((c) => { log.push(s + c.width); }); });
  // the scene message and the canvas are separate tasks in a browser worker, so a flush sits between them (microtasks run in between)
  R.h.post("scene", "red"); await e2flush(); await e2adopt(R, e4fake(40));
  R.h.post("scene", "blue"); await e2flush(); await e2adopt(R, e4fake(90));
  await e2flush();
  assert.deepEqual(log, ["red40", "blue90"], "red on the 40 canvas, blue on the 90 canvas, nothing in between");
}));

test("W8-E4-5. P5: a callback that disposes and registers again at once, early and late (capped at 50): 1 call per canvas", () => e2run(async (E) => {
  for (const early of [true, false]) {
    const R = E.rig(), X = R.X; let n = 0;
    const draw = (c, k) => { n++; k.dispose(); if (n < 50) X.ctx.onCanvas(draw); };
    if (early) X.ctx.onCanvas(draw);
    await e2adopt(R, e4fake(40));
    if (!early) X.ctx.onCanvas(draw);
    await e2flush();
    assert.equal(n, 1, (early ? "early" : "late") + ": one call on the first canvas");
    await e2adopt(R, e4fake(90));
    assert.equal(n, 2, (early ? "early" : "late") + ": two calls after the second canvas");
  }
}));

test("W8-E4-6. P6: a waiting control is not held by the old adoption's pause: its frames run on the next canvas", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let got = 0, n = 0;
  X.ctx.onCanvas(() => {});                                   // control 1 holds the first canvas
  const a = await e2adopt(R, e4fake(40));
  X.ctx.onCanvas((c, k) => { got++; k.frame(() => { n++; }); }); await e2flush();   // waits
  a.pause(); await e2flush();                                 // the old adoption is paused while the control waits
  await e2adopt(R, e4fake(90));
  E.tick(); E.tick();
  assert.equal(got, 1, "the waiting control got the second canvas once");
  assert.equal(n, 2, "2 frames in 2 ticks (a carried hold gives 0)");
}));

test("W8-E4-7. retention: 20 canvases, a waiting control made on each and kept: none of the first 19 worker canvases is alive after 3 GCs", () => e2run(async (E) => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc"), settle = () => { gc(); return new Promise((r) => E2_ST(r, 50)); };
  const R = E.rig(), X = R.X, refs = [], held = [];
  X.ctx.on("lw:canvas", (d) => { refs.push(new WeakRef(d.canvas)); });
  held.push(X.ctx.onCanvas(() => {}));                         // control 1 takes every canvas
  const one = async () => { await e2adopt(R, e4fake(40)); held.push(X.ctx.onCanvas(() => {})); };   // a waiting control, skip = this canvas
  for (let i = 0; i < 20; i++) await one();
  assert.equal(refs.length, 20, "20 canvas messages seen by the worker");
  await settle(); await settle(); await settle();
  let live = 0; for (let i = 0; i < 19; i++) if (refs[i].deref() !== undefined) live++;
  assert.equal(live, 0, "worker canvases among the first 19 still alive: a waiting control keeps the canvas it waited out");
  assert.equal(held.length, 21, "all controls kept to the end");
}));

test("W8-E4-8. ctl.pause() cancels the pending frame (rAF and timer): the queue is empty, cancelAnimationFrame is called once, no frame runs", () => e2run(async (E) => {
  for (const rate of [undefined, { fps: 30 }]) {
    const R = E.rig(), X = R.X; let n = 0, k0 = null;
    X.ctx.onCanvas((c, k) => { k0 = k; k.frame(() => { n++; }, rate); });
    await e2adopt(R, e4fake(40));
    const tag = rate ? "timer" : "rAF";
    assert.equal(E.rafQ.length + E.tm.length, 1, tag + ": one pending frame");
    if (rate) E.tmTick(); else E.tick();
    assert.equal(n, 1, tag + ": the first frame ran");
    const caf = E.cafN;
    k0.pause();
    assert.equal(E.rafQ.length + E.tm.length, 0, tag + ": pause() leaves no pending rAF or timer");
    assert.equal(E.cafN, caf + (rate ? 0 : 1), tag + ": cancelAnimationFrame called once in rAF mode, not in timer mode");
    if (rate) E.tmTick(); else E.tick();
    assert.equal(n, 1, tag + ": no frame after pause()");
    k0.resume();
    assert.equal(E.rafQ.length + E.tm.length, 1, tag + ": resume() queues one frame");
    if (rate) E.tmTick(); else E.tick();
    assert.equal(n, 2, tag + ": the loop runs again after resume()");
  }
}));

test("W8-E4-9. a size message updates the dpr: E.dpr 2 and a resize give (200, 100, 2) and ctl.dpr 2", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, got = []; let k0 = null;
  X.ctx.onCanvas((c, k) => { k0 = k; k.onResize((w, h, d) => got.push([w, h, d])); });
  const a = await e2adopt(R, e2fake(100, 50));
  assert.equal(k0.dpr, 1, "adopted at dpr 1");
  E.dpr = 2; a.resize(); await e2flush();
  assert.deepEqual(got, [[200, 100, 2]], "the listener gets 200 x 100 at dpr 2");
  assert.equal(k0.dpr, 2, "ctl.dpr is 2");
}));

test("W8-E4-10. an adoption sets the dpr: at E.dpr 2 the early callback sees ctl.dpr 2 and a 200-wide canvas", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let seen = null;
  E.dpr = 2;
  X.ctx.onCanvas((c, k) => { seen = [c.width, k.dpr]; });
  await e2adopt(R, e2fake(100, 50));
  assert.deepEqual(seen, [200, 2], "width 200 and dpr 2 inside the callback");
}));

test("W8-E4-11. a frame loop's own stop function cancels the pending frame (rAF and timer): the queue is empty, cancelAnimationFrame once", () => e2run(async (E) => {
  for (const rate of [undefined, { interval: 50 }]) {
    const R = E.rig(), X = R.X; let n = 0, stop = null;
    X.ctx.onCanvas((c, k) => { stop = k.frame(() => { n++; }, rate); });
    await e2adopt(R, e4fake(40));
    const tag = rate ? "timer" : "rAF";
    if (rate) E.tmTick(); else E.tick();
    assert.equal(n, 1, tag + ": the first frame ran");
    const caf = E.cafN;
    stop();
    assert.equal(E.rafQ.length + E.tm.length, 0, tag + ": stop() leaves no pending rAF or timer");
    assert.equal(E.cafN, caf + (rate ? 0 : 1), tag + ": cancelAnimationFrame called once in rAF mode, not in timer mode");
    if (rate) E.tmTick(); else E.tick();
    assert.equal(n, 1, tag + ": no frame after stop()");
  }
}));

test("W8-E4-12. a resize listener of a control that shares the canvas sees the canvas's size (20, 50) after another listener set its width, at a size message and in the same-run replay", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, got1 = [], got2 = [];
  const c = e2fake(100, 50), a = await e2adopt(R, c);
  // two late controls in one tick on a free canvas: the first one's listener sets the width 20 after every write
  X.ctx.onCanvas((cv, k) => { k.onResize((w, h) => { got1.push([w, h]); k.canvas.width = 20; }); });
  X.ctx.onCanvas((cv, k) => { k.onResize((w, h) => { got2.push([w, h]); }); });
  await e2flush();
  assert.deepEqual(got2, [[20, 50]], "same-run replay: the second control's listener gets (20, 50)");
  got1.length = 0; got2.length = 0;
  a.resize(); await e2flush();
  assert.deepEqual(got1, [[100, 50]], "size message: the first control's listener sees its own write, (100, 50)");
  assert.deepEqual(got2, [[20, 50]], "size message: the second control's listener gets (20, 50)");
}));

test("W8-E4-13. adoptCanvas() maxDpr: 1 at E.dpr 3 gives a 100-wide canvas at dpr 1; maxDpr 3 gives 300 at dpr 3", () => e2run(async (E) => {
  E.dpr = 3;
  for (const [m, exp] of [[1, [100, 1]], [3, [300, 3]]]) {
    const R = E.rig(), X = R.X; let seen = null;
    X.ctx.onCanvas((c, k) => { seen = [c.width, k.dpr]; });
    await e2adopt(R, e2fake(100, 50), { maxDpr: m });
    assert.deepEqual(seen, exp, "maxDpr " + m + ": [canvas.width, ctl.dpr]");
  }
}));

test("W8-E4-14. retention: 20 canvases, a waiting control made on each, disposed and kept: none of the first 19 worker canvases is alive after 3 GCs", () => e2run(async (E) => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc"), settle = () => { gc(); return new Promise((r) => E2_ST(r, 50)); };
  const R = E.rig(), X = R.X, refs = [], held = [];
  X.ctx.on("lw:canvas", (d) => { refs.push(new WeakRef(d.canvas)); });
  held.push(X.ctx.onCanvas(() => {}));                         // control 1 takes every canvas
  const one = async () => { await e2adopt(R, e4fake(40)); const w = X.ctx.onCanvas(() => {}); w.dispose(); held.push(w); };   // waiting, then disposed, kept
  for (let i = 0; i < 20; i++) await one();
  assert.equal(refs.length, 20, "20 canvas messages seen by the worker");
  await settle(); await settle(); await settle();
  let live = 0; for (let i = 0; i < 19; i++) if (refs[i].deref() !== undefined) live++;
  assert.equal(live, 0, "worker canvases among the first 19 still alive: a disposed waiting control keeps the canvas it waited out");
  assert.equal(held.length, 21, "all controls kept to the end");
}));

test("W8-E4-15. a waiting control's own listeners stay silent until the next canvas (the replay line's !skip)", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, log = [];
  X.ctx.onCanvas(() => {});
  await e2adopt(R, e4fake(40));
  const w = X.ctx.onCanvas(() => log.push("cb"));
  w.onVisibility((v) => log.push("vis " + v)); w.onResize((a) => log.push("rs " + a));
  await e2flush();
  assert.deepEqual(log, [], "a control made on a taken canvas: no callback and no listener call before the next canvas");
  await e2adopt(R, e4fake(90)); await e2flush();
  assert.deepEqual(log, ["cb", "vis true"], "the next canvas: the callback, then the adoption's visibility");
}));

// ===========================================================================
// W8-E5-3 (wave 8, lane E5, unit E-3, audit row R12): adoption teardown with a foreign call that throws.
// Expected values come from ruling Q-V8 (a) / X12b, not from a run: destroy() marks the handle dead, then
// terminate() inside try / finally and clears its three sets (the error still comes out); me.end() runs
// every removal even when one throws; a second adoptCanvas() runs the old teardown fully, wires the NEW
// adoption anyway (resize + visibilitychange listeners, observer, one initial lw:canvas:vis) and then the
// foreign error comes out. The fake window.removeEventListener removes first, then throws once, so a
// listener count shows only what the code under test skipped. Red on the frozen build a33c42e0.
// 3c2 pins old.end() before the new wiring (green on the frozen build too: an order pin only); 3d is re-entry
// (terminate(), destroy() or adoptCanvas() called from the throwing old teardown).
// 3e and 3f (wave 9, lane T): no throw; destroy() clears its three sets after terminate(), not before (red on mutant A2, LEDGER B34; green on a33c42e0).
// ===========================================================================
const e3throwOnce = (E, msg) => {
  const w = globalThis.window, rm = w.removeEventListener; let n = 0;
  w.removeEventListener = (t, fn) => { rm(t, fn); if (!n++) throw new Error(msg); };   // removed, then the foreign call throws (once)
  return () => n;
};

test("W8-E5-3a. destroy() when the adoption's removeEventListener throws: the error comes out, the handle is dead (destroyed, spawn() throws), on()/onRaw() cleared, 0/0/0 left", () => e2run(async (E) => {
  const R = E.rig(); let hits = 0;
  R.h.on("x", () => { hits++; }); R.h.onRaw(() => { hits++; });
  await e2adopt(R, e2fake());
  assert.equal(E.live(), "1/1/1", "control: adopted");
  // from inside the foreign throw: already dead (not marked in a finally), spawn() refuses and starts no worker
  const w = globalThis.window, rm0 = w.removeEventListener; let k = 0, mid = null, sp = null;
  w.removeEventListener = (t, fn) => { rm0(t, fn); if (!k++) { mid = R.h.destroyed; try { R.h.spawn(); } catch (e) { sp = e; } throw new Error("e3 rm"); } };
  try {   // finally: a broken build (a spawn() that got through, in the hook or after it) must not leave a loopback worker
    assert.throws(() => R.h.destroy(), /e3 rm/, "the foreign error comes out of destroy()");
    assert.equal(mid, true, "destroyed is already true while the foreign teardown runs");
    assert.match(String(sp && sp.message), /destroy/i, "spawn() from inside the teardown throws the destroyed error");
    assert.equal(R.h.spawned, false, "that spawn() started no worker");
    assert.equal(R.h.destroyed, true, "destroyed is true although terminate() threw");
    assert.throws(() => R.h.spawn(), /destroy/i, "a destroyed handle does not spawn() again");
    assert.deepEqual(w8f21sizes(R.h), [0, 0, 0], "on() / onRaw() handlers and frame channels are cleared whatever terminate() threw");
    assert.equal(E.live(), "0/0/0", "every removal ran: the visibility listener and the observer are gone too");
  } finally { w.removeEventListener = rm0; if (R.h._worker) R.h._worker.terminate(); }
}));

test("W8-E5-3b. me.end() with the first removal throwing still removes the other two (dispose(), terminate())", () => e2run(async (E) => {
  const R = E.rig(), a = await e2adopt(R, e2fake());
  assert.equal(E.live(), "1/1/1", "control: adopted");
  e3throwOnce(E, "e3 rm-dispose");
  assert.throws(() => a.dispose(), /e3 rm-dispose/, "dispose(): the foreign error comes out");
  assert.equal(E.live(), "0/0/0", "dispose(): the resize listener threw, the visibility listener and the observer were still removed");
  const R2 = E.rig(); await e2adopt(R2, e2fake());
  e3throwOnce(E, "e3 rm-term");
  assert.throws(() => R2.h.terminate(), /e3 rm-term/, "terminate(): the foreign error comes out");
  assert.equal(E.live(), "0/0/0", "terminate(): the other two removals still ran");
  assert.equal(R2.h.spawned, false, "terminate(): the worker was stopped");
  const R3 = E.rig(), a3 = await e2adopt(R3, e2fake());   // the document removal removes, then throws: the observer still goes
  const d = globalThis.document, drm = d.removeEventListener; let dn = 0;
  d.removeEventListener = (t, fn) => { drm(t, fn); if (!dn++) throw new Error("e3 doc-rm"); };
  assert.throws(() => a3.dispose(), /e3 doc-rm/, "document removal throwing: the error comes out");
  assert.equal(E.live(), "0/0/0", "document removal throwing: the observer was still disconnected");
}));

test("W8-E5-3c. a second adoptCanvas() whose old teardown throws: the error comes out AND the new canvas is wired (1/1/1, observer on the new element, one lw:canvas:vis)", () => e2run(async (E) => {
  const R = E.rig(), wire = e2wire(R.h);
  await e2adopt(R, e2fake());
  const obs = []; const RO = globalThis.ResizeObserver;
  globalThis.ResizeObserver = class extends RO { observe(el) { obs.push(el); return super.observe(el); } };
  const c2 = e2fake(300, 150), k0 = wire.filter((t) => t === "lw:canvas:vis").length;
  e3throwOnce(E, "e3 old-end");
  assert.throws(() => R.h.adoptCanvas(c2), /e3 old-end/, "the old teardown's foreign error comes out of adoptCanvas()");
  assert.equal(c2.transfers, 1, "the canvas was already sent");
  assert.equal(E.live(), "1/1/1", "the old adoption is gone and the NEW one is wired: 1 resize listener, 1 visibilitychange listener, 1 observer");
  assert.deepEqual(obs, [c2], "the new observer watches the new element");
  assert.equal(wire.filter((t) => t === "lw:canvas:vis").length - k0, 1, "one initial lw:canvas:vis for the new canvas");
  // the new adoption works: a tab hide reaches the worker as a second vis message
  E.setHidden(true);
  assert.equal(wire.filter((t) => t === "lw:canvas:vis").length - k0, 2, "the new visibilitychange listener posts");
}));

test("W8-E5-3c2. a plain second adoptCanvas(): the old resize listener is removed before the new one is added", () => e2run(async (E) => {
  const R = E.rig(); await e2adopt(R, e2fake());
  const w = globalThis.window, rm = w.removeEventListener, add = w.addEventListener, log = [];
  w.removeEventListener = (t, fn) => { log.push("rm " + t); return rm(t, fn); };
  w.addEventListener = (t, fn) => { log.push("add " + t); return add(t, fn); };
  R.h.adoptCanvas(e2fake());
  assert.deepEqual(log, ["rm resize", "add resize"], "old teardown first, then the new wiring");
}));

test("W8-E5-3d. terminate(), destroy() or adoptCanvas() called from the old teardown's throwing removal: adoptCanvas() throws that error; left 0/0/0, 0/0/0, 1/1/1", () => e2run(async (E) => {
  for (const [name, f, want] of [["terminate", (h) => h.terminate(), "0/0/0"], ["destroy", (h) => h.destroy(), "0/0/0"], ["adoptCanvas", (h) => h.adoptCanvas(e2fake()), "1/1/1"]]) {
    const R = E.rig(); await e2adopt(R, e2fake());
    const w = globalThis.window, rm = w.removeEventListener; let n = 0;
    w.removeEventListener = (t, fn) => { rm(t, fn); if (!n++) { f(R.h); throw new Error("e3 re-" + name); } };
    try { assert.throws(() => R.h.adoptCanvas(e2fake()), new RegExp("e3 re-" + name), name + ": the foreign error comes out"); } finally { w.removeEventListener = rm; }
    assert.equal(E.live(), want, name + ": what stays wired (the superseded adoption must not)");
  }
}));

test("W8-E5-3e. destroy() ends a shared producer of the worker as terminate() does: LIFE bit 1 of the memory a main consumer reads is set", { skip: !SAB_OK }, () => {
  // LEDGER B34 (mutant A2): __lwFc cleared before terminate() leaves nobody to set ENDED.
  const h = defineWorker(() => {}); const c = frameChannel(h, U2L, u2o("consumer", "auto"));
  const sab = new SharedArrayBuffer(16 + 32);
  h._onMessage({ data: { t: "lw:fc:sab", d: { sab, count: 2, byteLength: 16 } } });
  assert.equal(c.mode, "shared", "control: attached");
  assert.equal(new Int32Array(sab)[3] & 1, 0, "control: not ENDED before destroy()");
  h.destroy();
  assert.equal(new Int32Array(sab)[3] & 1, 1, "ENDED after destroy()");
  c.dispose();
});

test("W8-E5-3f. a handler that the foreign teardown registers (on() and onRaw() inside removeEventListener, no throw) is gone after destroy(): 0/0/0", () => e2run(async (E) => {
  // LEDGER B34 (mutant A2): on()/onRaw() cleared before terminate() keeps what the teardown registered.
  const R = E.rig(); await e2adopt(R, e2fake());
  const w = globalThis.window, rm = w.removeEventListener, f = () => {}; let n = 0;
  w.removeEventListener = (t, fn) => { rm(t, fn); if (!n++) { R.h.on("late", f); R.h.onRaw(f); } };
  try {
    R.h.destroy();
    assert.equal(n, 1, "setup: the teardown ran window.removeEventListener once, which registered both handlers");
    assert.deepEqual(w8f21sizes(R.h), [0, 0, 0], "nothing the teardown registered is left after destroy()");
  } finally { w.removeEventListener = rm; }
}));

// ===========================================================================
// W9-E2 (wave 9, lane E2, unit 1): a destroy() or terminate() that threw can be called again and ends the rest.
// Expected values come from the unit's PLAN (ASSERTIONS), not from a run. w9rig() makes a handle with everything
// destroy() has to end: 3 attached mailbox consumers, 1 attached producer, 2 shared frameChannel consumers, 1 pending
// call(), 1 canvas adoption, on() and onRaw(). H.t runs inside the fake Worker's terminate() and may throw.
// Red on the frozen build 64dc30e0 unless a test or a part of it says "(guard)".
// ===========================================================================
const { mailbox: w9mb } = await import("../Worker.js");
const W9L = { capacity: 4, words: 1 };
const w9run = (f) => e2run(async (E) => {
  const G = globalThis, coi = Object.getOwnPropertyDescriptor(G, "crossOriginIsolated"), H = { t: null };
  G.crossOriginIsolated = true;
  G.Worker = class { constructor() { this.stopped = 0; this.got = []; } postMessage(d) { this.got.push(d.t); } terminate() { if (H.t) H.t(this); this.stopped++; } };
  try { return await f(E, H); }
  finally { H.t = null; if (coi) Object.defineProperty(G, "crossOriginIsolated", coi); else delete G.crossOriginIsolated; }
});
function w9rig(E, bare) {   // bare: the canvas adoption only
  const h = defineWorker(() => {}).spawn(), w = h._worker, sabs = [], fcs = [], r = { h, w, sabs, fcs, q: null, call: "pending" };
  E.hs.push(h);
  if (!bare) {
    const subs = new Map(), post = h.post;
    h.post = function (t, d, x) { if (d && d.sab && t === "lw:mb:sab") sabs[3] = d.sab; const s = subs.get(t); if (s) for (const f of [...s]) f({ ...d }); return post.call(this, t, d, x); };
    const peer = {   // the worker's end of the lanes
      post(t, d) { if (d.sab) sabs[d.id] = d.sab; h._onMessage({ data: { t, i: 0, d: { ...d } } }); },
      on(t, f) { let s = subs.get(t); if (!s) subs.set(t, (s = new Set())); s.add(f); return () => s.delete(f); }
    };
    for (let id = 0; id < 3; id++) { h.mailbox(W9L, { role: "consumer", id, onRecord() {} }); w9mb(peer, W9L, { role: "producer", id }).push([1], 0); }
    r.q = h.mailbox(W9L, { role: "producer", id: 3 }); w9mb(peer, W9L, { role: "consumer", id: 3, onRecord() {} });
    for (const n of [16, 32]) {
      h.frameChannel({ bytes: n }, { role: "consumer" });
      const sab = new SharedArrayBuffer(16 + 2 * n + 64); fcs.push(sab);
      h._onMessage({ data: { t: "lw:fc:sab", d: { sab, count: 2, byteLength: n } } });
    }
    h.call("x", 1, { timeout: 1000 }).then(() => { r.call = "ok"; }, () => { r.call = "rejected"; });   // the timer gives terminate() a clearTimeout()
    h.on("u", () => {}); h.onRaw(() => {});
  }
  r.ctl = h.adoptCanvas(e2fake());
  return r;
}
const w9fc = (r) => r.fcs.map((b) => new Int32Array(b)[3] & 1).join("");   // ENDED, per frameChannel producer
const w9open = (r) => r.h.__lwMb.producer.size + "+" + r.h.__lwMb.consumer.size + " STATE " + r.sabs.map((b) => new Int32Array(b)[65]).join("") + " fcENDED " + w9fc(r);
const W9ENDED = "stopped true spawned false ids 0+0 STATE 1111 fcENDED 11 call rejected canvas 0/0/0 sets 0,0,0 push 4";
const w9state = async (E, r) => {
  await e2flush();
  return "stopped " + (r.w.stopped > 0) + " spawned " + r.h.spawned + " ids " + w9open(r) + " call " + r.call + " canvas " + E.live() + " sets " + w8f21sizes(r.h).join() + " push " + r.q.push([1], 0);
};
const w9once = (msg, f) => { let n = 0; return (w) => { if (!n++) { if (f) f(w); throw new Error(msg); } }; };
const w9canvas = (w) => w.got.filter((t) => String(t).indexOf("lw:canvas") === 0).length;
const w9skip = { skip: !SAB_OK };

test("W9-E2-1. destroy() that threw once (worker.terminate() throws; it stops, then throws; clearTimeout throws): the error comes out, a second destroy() ends everything", w9skip, async () => {
  const cells = {
    "worker.terminate() throws": (E, H, msg) => { H.t = w9once(msg); },
    "worker.terminate() stops, then throws": (E, H, msg) => { H.t = w9once(msg, (w) => { w.stopped++; }); },
    "clearTimeout throws": (E, H, msg) => { const ct = globalThis.clearTimeout; let n = 0; globalThis.clearTimeout = (id) => { if (!n++) throw new Error(msg); ct(id); }; }
  };
  for (const [name, set] of Object.entries(cells)) await w9run(async (E, H) => {
    const r = w9rig(E);
    assert.equal(w9open(r) + " canvas " + E.live() + " sets " + w8f21sizes(r.h).join(), "1+3 STATE 0000 fcENDED 00 canvas 1/1/1 sets 8,1,2", name + ": control, all is open");
    set(E, H, "w9 " + name);
    assert.throws(() => r.h.destroy(), { message: "w9 " + name }, name + ": the foreign error comes out");
    assert.equal(r.h.destroyed, true, name + ": destroyed after the first call");
    r.h.destroy();
    assert.equal(await w9state(E, r), W9ENDED, name + ": after the second destroy()");
  });
});

test("W9-E2-2. worker.terminate() that always throws: each destroy() throws it again; the first one that gets through ends everything", w9skip, () => w9run(async (E, H) => {
  const r = w9rig(E); let n = 0;
  H.t = () => { throw new Error("w9 always " + ++n); };
  for (let k = 1; k <= 3; k++) assert.throws(() => r.h.destroy(), { message: "w9 always " + k }, "destroy() " + k + " tries the worker again");
  assert.equal(r.h.destroyed, true); assert.throws(() => r.h.spawn(), /destroy/i, "spawn() stays refused");
  H.t = null; r.h.destroy();
  assert.equal(await w9state(E, r), W9ENDED, "after the destroy() that got through");
}));

test("W9-E2-3. the frameChannel producers: told by the first destroy() though worker.terminate() threw; kept for the next one when telling them throws", w9skip, async () => {
  await w9run(async (E, H) => {
    const r = w9rig(E);
    H.t = w9once("w9 stop");
    assert.throws(() => r.h.destroy(), /w9 stop/);
    assert.equal(w9fc(r), "11", "a: both are ENDED after the first destroy()");
    assert.deepEqual(w8f21sizes(r.h), [0, 0, 0], "a: on(), onRaw() and the channels are cleared");
  });
  await w9run(async (E) => {
    const r = w9rig(E), raw = r.h.onRaw; let n = 0;
    r.h.onRaw = function (f) { if (++n < 3) throw new Error("w9 raw " + n); return raw.call(this, f); };
    assert.throws(() => r.h.destroy(), { message: "w9 raw 2" }, "b: the newest error comes out");
    assert.deepEqual(w8f21sizes(r.h), [0, 0, 2], "b: the handlers are gone, both channels are kept");
    r.h.destroy();
    assert.equal(await w9state(E, r), W9ENDED, "b: after the second destroy()");
  });
});

test("W9-E2-4. terminate() that threw once: the second terminate() ends the canvas adoption too, 0/0/0", w9skip, () => w9run(async (E, H) => {
  const r = w9rig(E);
  H.t = w9once("w9 term");
  assert.throws(() => r.h.terminate(), /w9 term/);
  assert.equal(r.h.destroyed, false); assert.equal(E.live(), "1/1/1", "the first call did not reach the canvas");
  assert.equal(r.h.terminate(), r.h);
  assert.equal(E.live(), "0/0/0"); assert.equal(r.h.spawned, false); assert.equal(w9open(r), "0+0 STATE 1111 fcENDED 11");
}));

test("W9-E2-5. an adoption that terminate() has begun to end posts nothing (guard); after a terminate() that threw, a new adoptCanvas() ends it: 1/1/1", w9skip, async () => {
  const poke = (E, r) => { E.win.fire("resize"); E.setHidden(!E.hidden); r.ctl.pause(); r.ctl.resume(); r.ctl.resize(); };
  await w9run(async (E, H) => {
    const r = w9rig(E), k0 = w9canvas(r.w); let ran = 0;
    poke(E, r); assert.equal(w9canvas(r.w) - k0, 5, "control: a live adoption posts all five");
    H.t = () => { ran++; poke(E, r); };
    const k1 = w9canvas(r.w); r.h.terminate();
    assert.equal(ran, 1); assert.equal(w9canvas(r.w) - k1, 0, "(guard) nothing from inside worker.terminate()");
  });
  await w9run(async (E) => {
    const r = w9rig(E), ct = globalThis.clearTimeout; let n = 0;
    globalThis.clearTimeout = (id) => { if (!n++) throw new Error("w9 ct"); ct(id); };
    assert.throws(() => r.h.terminate(), /w9 ct/);
    r.h.spawn(); const w2 = r.h._worker; assert.notEqual(w2, r.w);
    poke(E, r); assert.equal(w9canvas(w2), 0, "(guard) nothing to the next worker");
    r.h.adoptCanvas(e2fake());
    assert.equal(E.live(), "1/1/1", "the new adoption only");
  });
});

test("W9-E2-6. destroy() from inside a running destroy() returns at once", w9skip, async () => {
  for (const [how, want] of [["destroy", 1], ["terminate", 2]]) await w9run(async (E, H) => {
    const r = w9rig(E);
    H.t = () => { r.h.destroy(); };
    r.h[how](); H.t = null;
    assert.equal(r.w.stopped, want, "a (guard): worker.terminate() always calls destroy(), from " + how + "()");
    assert.equal(await w9state(E, r), W9ENDED, "a (guard): " + how + "() ended everything");
  });
  await w9run(async (E, H) => {
    const r = w9rig(E), raw = r.h.onRaw, stop = w9once("w9 stop"); let calls = 0, ran = 0;
    H.t = (w) => { calls++; stop(w); };
    r.h.onRaw = function (f) { ran++; r.h.destroy(); return raw.call(this, f); };
    assert.throws(() => r.h.destroy(), /w9 stop/);
    assert.equal(ran, 2, "b: both channels were told, and each called destroy()");
    assert.equal(calls, 1, "b: none of those calls started over");
    r.h.destroy();
    assert.equal(await w9state(E, r), W9ENDED, "b: after the second destroy()");
  });
});

test("W9-E2-7. adoptCanvas() and terminate() from foreign code inside a teardown", w9skip, async () => {
  await w9run(async (E, H) => {
    const r = w9rig(E); let n = 0;
    H.t = () => { if (!n++) r.h.adoptCanvas(e2fake()); };
    r.h.destroy(); r.h.destroy();
    assert.equal(E.live(), "0/0/0", "a: adopted inside worker.terminate(), ended by the second destroy()");
  });
  await w9run(async (E) => {
    const r = w9rig(E), ct = globalThis.clearTimeout; let n = 0;
    globalThis.clearTimeout = (id) => { ct(id); if (!n++) { r.h.spawn(); r.h.adoptCanvas(e2fake()); } };
    r.h.terminate();
    const w2 = r.h._worker; assert.ok(w2 && w2 !== r.w, "b: setup, a second worker");
    assert.equal(E.live(), "1/1/1", "b (guard): the new adoption lives");
    const k = w9canvas(w2); E.win.fire("resize");
    assert.equal(w9canvas(w2) - k, 1, "b (guard): its resize reaches the second worker");
  });
  await w9run(async (E, H) => {
    const r = w9rig(E), w = globalThis.window, rm = w.removeEventListener; let n = 0, err = null;
    w.removeEventListener = (t, f) => { rm(t, f); if (!n++) { H.t = w9once("w9 inner"); try { r.h.terminate(); } catch (e) { err = e; } } };
    r.h.adoptCanvas(e2fake());
    assert.match(String(err), /w9 inner/, "c: setup, the inner terminate() threw");
    assert.equal(E.live(), "0/0/0", "c (guard): the adoption that terminate() began to end is not wired");
  });
  await w9run(async (E, H) => {
    const r = w9rig(E), w = globalThis.window, rm = w.removeEventListener; let n = 0, m = 0;
    H.t = () => { if (!n++) r.h.terminate(); };
    w.removeEventListener = (t, f) => { rm(t, f); if (!m++) r.h.spawn(); };
    r.h.terminate();
    const w2 = r.h._worker; assert.ok(w2 && w2 !== r.w, "d (guard): a worker spawned inside a nested terminate() stays the handle's");
    r.h.destroy(); assert.equal(w2.stopped, 1, "d (guard): destroy() stops it");
  });
  // e: the adoption the new one displaced is not asked about here: nothing ends it, its listeners stay (as on 64dc30e0).
  for (const how of ["terminate", "destroy"]) await w9run(async (E, H) => {
    const r = w9rig(E), tag = "e" + (how === "terminate" ? " (guard)" : "") + ", " + how + "(): ", old = [...E.ros];
    H.t = w9once("w9 e", () => { r.h.adoptCanvas(e2fake()); });
    assert.throws(() => r.h[how](), /w9 e/);
    const mine = [...E.ros].filter((o) => !old.includes(o)); assert.equal(mine.length, 1, tag + "setup, one new adoption");
    const k = w9canvas(r.w); E.win.fire("resize");
    assert.equal(w9canvas(r.w) - k, 1, tag + "adopted inside the worker.terminate() that threw, its resize reaches the worker");
    r.h.destroy();
    assert.equal(E.ros.has(mine[0]), false, tag + "the next destroy() ends that adoption");
  });
  await w9run(async (E, H) => {
    const r = w9rig(E); let n = 0;
    H.t = () => { if (!n++) { r.h.adoptCanvas(e2fake()); r.h.terminate(); throw new Error("w9 f"); } };
    assert.throws(() => r.h.terminate(), /w9 f/);
    r.h.destroy();
    assert.equal(E.live(), "0/0/0", "f: an adoption made and ended by terminate() inside it does not hide the first one from the next destroy()");
  });
});

test("W9-E2-8. destroy() at the end of the stack, then again: nothing is left open but what the first call was in the middle of", w9skip, () => w9run(async (E) => {
  // Where the stack ends moves with V8's compile state, so this asks for "no such row", never for a count. Let through: the
  // producer whose own end the first call was in (LEDGER E19; push() is 4 there) and a canvas end() the first call was in.
  const bad = new Set(), rows = []; let threw = 0;
  for (const bare of [false, true]) for (let pad = 0; pad < 48; pad++) for (let k = 0; k < 14; k++) {
    E.win = e2listeners(); E.doc = e2listeners(); E.ros.clear(); E.hs.length = 0; E.tm.length = 0;
    const r = w9rig(E, bare), h = r.h, a = h._cv; let left = k, res = null;
    const f = () => { try { f(); } catch (e) { if (res !== null) return; if (left-- > 0) throw e; let err = "ok"; try { h.destroy(); } catch (e2) { err = e2.name; } res = err; } };
    (function () { f(); }).apply(null, new Array(pad).fill(0));
    if (res !== "ok") threw++;
    const inEnd = a.end === null;   // the adoption's end() clears it first
    if (!inEnd && h._cv !== a) bad.add("the adoption is forgotten, canvas " + E.live());
    h.destroy();
    if (r.w.stopped === 0 || h.spawned) bad.add("the worker runs");
    if (!inEnd && E.live() !== "0/0/0") bad.add("canvas " + E.live());
    if (w8f21sizes(h).join() !== "0,0,0") bad.add("sets " + w8f21sizes(h).join());
    if (bare) continue;
    if (w9fc(r) !== "11") bad.add("fcENDED " + w9fc(r));
    if (h.__lwMb.consumer.size !== 0) bad.add(h.__lwMb.consumer.size + " consumers open");
    if (r.q.push([1], 0) !== 4) bad.add("push() is not RETIRED");
    rows.push(r);
  }
  await e2flush();
  if (rows.some((r) => r.call !== "rejected")) bad.add("a call() is pending");
  assert.ok(threw > 0, "control: some first calls ran out of stack");
  assert.deepEqual([...bad], []);
}));

// W10-T-4 (wave 9 gap X8b): PLAN's "or destroy()". What a thrown terminate() did not reach, a destroy() ends.
for (const [name, set] of [
  ["worker.terminate() throws", (H) => { H.t = w9once("w9 w"); }],
  ["clearTimeout throws", () => { const ct = globalThis.clearTimeout; let n = 0; globalThis.clearTimeout = (id) => { if (!n++) throw new Error("w9 w"); ct(id); }; }]
]) test("W10-T-4. terminate() that threw once (" + name + "), then destroy(): the canvas adoption and everything else is ended", w9skip, () => w9run(async (E, H) => {
  const r = w9rig(E);
  set(H);
  assert.throws(() => r.h.terminate(), /w9 w/);
  assert.equal(E.live(), "1/1/1", "the first call did not reach the canvas");
  r.h.destroy();
  assert.equal(await w9state(E, r), W9ENDED);
}));

// W10-T-5 (wave 9 gap X9; was part g of W9-E2-7): a post() that ended the worker leaves nothing to listen for.
for (const how of ["destroy", "terminate"]) test("W10-T-5. the post() of adoptCanvas() calls " + how + "(): no listener and no observer is put, 0/0/0", w9skip, () => w9run(async (E) => {
  const r = w9rig(E, true), pm = r.w.postMessage; let n = 0;
  r.w.postMessage = function (d) { pm.call(this, d); if (!n++) r.h[how](); };
  r.h.adoptCanvas(e2fake());
  assert.equal(E.live(), "0/0/0", "g: the post() of the canvas called " + how + "(): nothing is wired");
}));

// W10-T-6 (verify case V201, V-1): PINS WHAT SHIPS. destroy() of a destroyed handle runs terminate() again, which finds
// nothing left. Ruled 2026-12-22 "Ship and document" (LEDGER B41); 1.6.0 ran it once. If a guard for the dead handle
// lands, the 3 changes, with the CHANGELOG sentence.
test("W10-T-6. three destroy() calls on a clean handle: one Worker.terminate(), every call() rejected, nothing " +
     "ends twice; a terminate() put on the handle runs 3 times", w9skip, () => w9run(async (E) => {
  const r = w9rig(E), w = globalThis.window, rm = w.removeEventListener, term = r.h.terminate;
  let own = 0, unwired = 0, rejected = 0;
  w.removeEventListener = (t, f) => { unwired++; rm(t, f); };
  r.h.terminate = function () { own++; return term.call(this); };
  for (let i = 0; i < 2; i++) r.h.call("y", i, { timeout: 1000 }).catch(() => { rejected++; });
  r.h.destroy();
  const posted = r.w.got.length;
  r.h.destroy(); r.h.destroy();
  assert.equal(await w9state(E, r), W9ENDED);
  assert.deepEqual([r.w.stopped, rejected, unwired, r.w.got.length - posted], [1, 2, 1, 0],
                   "Worker.terminate(), rejections, window listener removals, posts by the 2nd and 3rd call");
  assert.equal(own, 3, "the program's terminate()");
}));

// ===========================================================================
// W8-E4-qa-<n> (wave 8, lane E4 qa; lane Z unit e1): ported from .handoff/lanes-w8/E4/qa/boundary.test.mjs (QA-1 .. QA-6).
// Expected values come from E2/PLAN.md, E3/PLAN-DELTA.md, E4/PLAN-DELTA.md (O12a-e) and the rulings Q-E3-1 ("Only an
// untaken one"), Q-E4-1 ("Wait"), not from a run. The source's observation lines (obs) are dropped; the e2run rig is this file's.
// Skipped: the "old adoption's pause() while a control waits and does not pause itself" leg of QA-5 (W8-E4-6 pins it exactly:
// 2 frames). All other rows are new (no existing test pins 1x1 / dpr 3, int32-edge widths, double dispose of a waiting
// control, three canvases with an immediate dispose, terminate()+spawn() with a waiting control, a waiting control's own
// pause() against the old adoption's pause/resume, or onCanvas() inside an onResize listener). Regression pins: green on
// the build they were written against (a33c42e0), they close the boundary.
// ===========================================================================
const e4qfake = (rw, rh) => { const c = e2fake(1, 1); c.rw = rw; c.rh = rh; return c; };   // e2fake turns 0 into 100: set the size after

test("W8-E4-qa-1. a 1x1 element (and a 0x0 one) at dpr 3, maxDpr 3: canvas 3x3 / 1x1 dpr 3, p is never 0, so a late control waits; an untaken one replays", () => e2run(async (E) => {
  E.dpr = 3;
  for (const [tag, rw, rh, ew] of [["1x1", 1, 1, 3], ["0x0", 0, 0, 1], ["0.2x0.2", 0.2, 0.2, 1]]) {
    const R = E.rig(), X = R.X, seen = [], late = [];
    X.ctx.onCanvas((c, k) => { seen.push([c.width, c.height, k.dpr]); });
    await e2adopt(R, e4qfake(rw, rh), { maxDpr: 3 });
    X.ctx.onCanvas((c, k) => { late.push([c.width, c.height, k.dpr]); }); await e2flush();
    const lateFirst = late.length;
    await e2adopt(R, e4qfake(rw, rh), { maxDpr: 3 }); await e2flush();
    assert.deepEqual(seen, [[ew, ew, 3], [ew, ew, 3]], tag + ": the early control sees " + ew + "x" + ew + " at dpr 3 at each canvas");
    assert.equal(lateFirst, 0, tag + ": a control made on the taken " + ew + "-wide canvas waits (kept.p = " + ew + ", never 0)");
    assert.deepEqual(late, [[ew, ew, 3]], tag + ": the waiting control gets the next canvas once");
  }
  // untaken 1x1 canvas (no control yet): the late control replays it (Q-E3-1 "Only an untaken one")
  const R = E.rig(), X = R.X, got = [];
  await e2adopt(R, e4qfake(1, 1), { maxDpr: 3 });
  X.ctx.onCanvas((c, k) => { got.push([c.width, c.height, k.dpr]); }); await e2flush();
  assert.deepEqual(got, [[3, 3, 3]], "untaken 1x1 at dpr 3: the late control replays it once");
}));

test("W8-E4-qa-2. element widths at the int32 edges (2^30, 2^31-1, 2^31, 2^32-1, 2^32, 2^53-1, 2^53, -1, -0, NaN): the canvas width is an integer >= 1 and a late control waits", () => e2run(async (E) => {
  for (const rw of [2 ** 30, 2 ** 31 - 1, 2 ** 31, 2 ** 32 - 1, 2 ** 32, 2 ** 53 - 1, 2 ** 53, -1, -0, NaN, 1]) {
    const R = E.rig(), X = R.X; let w0 = null, late = 0;
    X.ctx.onCanvas((c) => { w0 = c.width; });
    await e2adopt(R, e4qfake(rw, 1));
    X.ctx.onCanvas(() => { late++; }); await e2flush();
    assert.ok(Number.isInteger(w0) && w0 >= 1, "rw " + rw + ": canvas width " + w0 + " is an integer >= 1");
    assert.equal(late, 0, "rw " + rw + ": a control made on the taken canvas waits");
  }
}));

test("W8-E4-qa-3. a waiting control disposed (twice), then a second canvas: no callback, no write", () => e2run(async (E) => {
  for (const keep1 of [true, false]) {
    const R = E.rig(), X = R.X; let n = 0;
    E.wcount(R);
    const c1 = X.ctx.onCanvas(() => {});
    await e2adopt(R, e4qfake(40, 20));
    const w = X.ctx.onCanvas(() => { n++; }); await e2flush();
    w.dispose(); w.dispose();                                 // duplicate dispose
    await e2flush();
    if (!keep1) c1.dispose();
    X.w.length = 0;
    await e2adopt(R, e4qfake(90, 20)); await e2flush();
    assert.equal(n, 0, "the disposed waiting control: no callback");
    assert.deepEqual(X.w, keep1 ? [90] : [], keep1 ? "only control 1 writes the second canvas (1 write)" : "nobody writes the second canvas");
    assert.equal(X.errs.length, 0, "no error");
  }
}));

test("W8-E4-qa-4. three canvases in a row, a waiting control made at each and disposed at once in its callback: 1 callback per canvas, no loop", () => e2run(async (E) => {
  for (const holder of [true, false]) {
    const R = E.rig(), X = R.X, log = [];
    if (holder) X.ctx.onCanvas(() => {});                      // control 1 takes every canvas
    for (let i = 0; i < 3; i++) {
      await e2adopt(R, e4qfake(40 + i, 20));
      const tag = i;
      X.ctx.onCanvas((c, k) => { log.push(tag + ":" + c.width); k.dispose(); k.dispose(); });
      await e2flush();
    }
    await e2adopt(R, e4qfake(43, 20)); await e2flush();
    await e2adopt(R, e4qfake(44, 20)); await e2flush();
    // holder: each waits out its own canvas (Q-E4-1) and takes the next one; no holder: each replays its own untaken canvas (Q-E3-1)
    assert.deepEqual(log, holder ? ["0:41", "1:42", "2:43"] : ["0:40", "1:41", "2:42"], (holder ? "with" : "without") + " a holder");
  }
}));

test("W8-E4-qa-5. terminate() + spawn() while a control waits: the new worker's first canvas goes to a control made in the new worker only", () => e2run(async (E) => {
  for (const lateNew of [false, true]) {
    const R = E.rig(), X = R.X, log = [];
    X.ctx.onCanvas(() => {});
    await e2adopt(R, e4qfake(40, 20));
    const oldCtx = X.ctx;
    oldCtx.onCanvas((c) => { log.push("old:" + c.width); }); await e2flush();   // waiting in the old worker
    R.h.terminate(); R.h.spawn(); await e2flush();
    const newCtx = X.ctx;
    let preCanvas = null;
    if (!lateNew) { const k = newCtx.onCanvas((c) => { log.push("new:" + c.width); }); preCanvas = k.canvas; await e2flush(); }
    await e2adopt(R, e4qfake(90, 20));
    if (lateNew) newCtx.onCanvas((c) => { log.push("new:" + c.width); });
    await e2flush();
    await e2adopt(R, e4qfake(91, 20)); await e2flush();
    assert.notEqual(oldCtx, newCtx, "spawn() made a new worker ctx");
    assert.equal(preCanvas, null, "a control made in the new worker before any canvas has none (fresh __cv)");
    assert.deepEqual(log, ["new:90", "new:91"], (lateNew ? "late" : "early") + " new control: the new worker's first canvas, then the next; the old waiting control nothing");
  }
}));

test("W8-E4-qa-6. a waiting control that pauses itself: no frames after its canvas + 2 ticks, whatever the OLD adoption posted while it waited (none / pause / pause+resume / resume / own pause last)", () => e2run(async (E) => {
  const o = {};
  for (const [tag, ops] of [["none", []], ["pause", ["pause"]], ["pause+resume", ["pause", "resume"]], ["resume", ["resume"]], ["self-pause-after-old", ["pause", "resume", "SELF"]]]) {
    const R = E.rig(), X = R.X; let n = 0;
    X.ctx.onCanvas(() => {});
    const a1 = await e2adopt(R, e4qfake(40, 20));
    const w = X.ctx.onCanvas((c, k) => { k.frame(() => { n++; }); }); await e2flush();
    if (ops.indexOf("SELF") < 0) w.pause();
    for (const op of ops) { if (op === "SELF") w.pause(); else a1[op](); await e2flush(); }
    await e2adopt(R, e4qfake(90, 20)); await e2flush();
    E.tick(); E.tick();
    o[tag] = n;
  }
  assert.deepEqual(o, { "none": 0, "pause": 0, "pause+resume": 0, "resume": 0, "self-pause-after-old": 0 }, "a waiting control's own pause() holds at its canvas whatever the old adoption posted (F8 + O12b hold guard)");
}));

test("W8-E4-qa-7. a waiting control that pauses itself before its canvas holds at its canvas (F8); the old adoption's pause()/resume() do not reach it (O12b hold guard)", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let got = 0, n = 0, k0 = null;
  X.ctx.onCanvas(() => {});
  const a1 = await e2adopt(R, e4qfake(40, 20));
  const w = X.ctx.onCanvas((c, k) => { got++; k0 = k; k.frame(() => { n++; }); }); await e2flush();
  w.pause(); await e2flush();
  a1.pause(); await e2flush(); a1.resume(); await e2flush();   // the old adoption's hold true, then false
  await e2adopt(R, e4qfake(90, 20)); await e2flush();
  E.tick(); E.tick();
  assert.equal(got, 1, "the waiting control got the second canvas once");
  assert.equal(k0, w, "the callback's control is the one onCanvas() returned");
  assert.equal(n, 0, "its own pause() holds at its canvas: 0 frames (an old resume() must not clear it)");
  w.resume(); E.tick(); E.tick();
  assert.equal(n, 2, "ctl.resume() then 2 ticks: 2 frames");
}));

test("W8-E4-qa-8. onCanvas() inside an onResize listener of control 1 (size message, and the same-run replay): waits for the next canvas", () => e2run(async (E) => {
  { // (a) at a size message
    const R = E.rig(), X = R.X, log = []; let made = null;
    E.wcount(R);
    const c1 = X.ctx.onCanvas(() => {});
    c1.onResize((w) => { log.push("rs1:" + w); if (!made) made = X.ctx.onCanvas((c) => { log.push("L:" + c.width); }); });
    const c = e4qfake(40, 20), a = await e2adopt(R, c);
    c.rw = 77; a.resize(); await e2flush(); await e2flush();
    const before = log.slice(), wBefore = X.w.slice();
    await e2adopt(R, e4qfake(90, 20)); await e2flush();
    assert.deepEqual(before, ["rs1:77"], "size message: control 1's listener ran once; the control it made got nothing");
    assert.deepEqual(wBefore, [40, 77], "writes: 40 at the canvas, 77 at the size message (control 1 only)");
    assert.deepEqual(log, ["rs1:77", "L:90"], "the control made in the listener gets the next canvas once");
  }
  { // (b) control 1 is late on an untaken canvas; its listener fires inside the replay (adopt, tell, size)
    const R = E.rig(), X = R.X, log = []; let made = null;
    await e2adopt(R, e4qfake(40, 20));
    const c1 = X.ctx.onCanvas(() => { log.push("c1"); });
    c1.onResize((w) => { log.push("rs1:" + w); if (!made) made = X.ctx.onCanvas((c) => { log.push("L:" + c.width); }); });
    await e2flush(); await e2flush();
    const before = log.slice();
    await e2adopt(R, e4qfake(90, 20)); await e2flush();
    assert.deepEqual(before, ["c1", "rs1:40"], "replay: control 1 called, its listener ran once; the control it made got nothing");
    assert.deepEqual(log, ["c1", "rs1:40", "c1", "L:90"], "the next canvas: control 1 again, then the control made in the listener once");
  }
}));

// ===========================================================================
// W8-E6 R7 limits (wave 8, lane Z unit e3; audit row R7, LEDGER B35 "Limits of R7", README canvas bullet "A second canvas").
// Pinned limits, not goals: a listener that stays although a reader might expect it gone. Expected values come from the
// README / LEDGER text, not from a run. Regression pins (green on 80f542ed): they fail only if a limit is lifted, which
// is then a doc change too (reopen B35), or, in a control leg, if the drop at the next canvas (R7) is lost.
// ===========================================================================
test("W8-E6-limit-1. limit (pinned, B35): dispose() of the control that added a listener leaves it on ANOTHER control; its off function removes it (resize, visibility)", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    const R = E.rig(), X = R.X; let nL = 0, off = null;
    const B = X.ctx.onCanvas(() => {});
    const A = X.ctx.onCanvas((c, k) => { off = B[on](() => { nL++; }); });
    let a = await e2adopt(R, e2fake());
    assert.equal(typeof off, "function", on + ": setup: A's callback ran and got B's off function");
    const fire = async (i) => { nL = 0; if (on === "onResize") a.resize(); else E.setHidden(i % 2 === 0); await e2flush(); return nL; };
    assert.equal(await fire(0), 1, on + ": control: the listener on B is called once while A lives");
    A.dispose(); A.dispose();
    assert.equal(await fire(1), 1, on + ": LIMIT: after A.dispose() the listener stays on B (1 call)");
    a = await e2adopt(R, e2fake());                          // A is gone, so its callback does not run again: nothing drops it
    assert.equal(await fire(2), 1, on + ": LIMIT: it also stays after the next canvas (A's callback is gone, so nothing drops it)");
    off();
    assert.equal(await fire(3), 0, on + ": the off function it returned removes it");
    E.hidden = false;
  }
}));

test("W8-E6-limit-2. limit (pinned, B35): a listener added inside a resize or visibility listener stays (permanent): one more per canvas, 3 after 3 canvases", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    const R = E.rig(), X = R.X; let nL = 0;
    X.ctx.onCanvas((c, k) => {
      let added = false;
      k[on](() => { if (!added) { added = true; k[on](() => { nL++; }); } });   // added inside a listener, not inside the callback
    });
    let a = null;
    const fire = async () => { if (on === "onResize") a.resize(); else E.setHidden(!E.hidden); await e2flush(); };
    for (let i = 0; i < 3; i++) { a = await e2adopt(R, e2fake()); await fire(); }   // one message per canvas: the listener of that canvas adds its L
    nL = 0;
    await fire(); E.hidden = false;
    assert.equal(nL, 3, on + ": LIMIT: the listeners added inside a listener of canvases 1 and 2 were not dropped at canvases 2 and 3: 3 calls (one per canvas)");
  }
  // control: a listener added inside the callback itself is dropped at the next canvas (1 call after 3 canvases)
  const R = E.rig(), X = R.X; let nC = 0;
  X.ctx.onCanvas((c, k) => { k.onResize(() => { nC++; }); });
  let a = null;
  for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
  nC = 0; a.resize(); await e2flush();
  assert.equal(nC, 1, "control: a listener added inside the callback does not pile up (1 call after 3 canvases)");
}));

test("W8-E6-limit-3. limit (pinned, B35): a listener added after an await inside the onCanvas() callback stays (permanent): 3 calls after 3 canvases", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    const R = E.rig(), X = R.X; let nL = 0;
    X.ctx.onCanvas(async (c, k) => { await 0; k[on](() => { nL++; }); });
    let a = null;
    for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
    nL = 0;
    if (on === "onResize") a.resize(); else E.setHidden(true);
    await e2flush(); E.hidden = false;
    assert.equal(nL, 3, on + ": LIMIT: the listener added after the await at each canvas is kept: 3 calls after 3 canvases");
  }
}));

test("W8-E6-limit-4. limit (pinned, B35): a listener on ANOTHER control added inside a listener stays (permanent): 3 calls after 3 canvases", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    let R = E.rig(), X = R.X, nL = 0, B = X.ctx.onCanvas(() => {}), a = null;
    const fire = async () => { if (on === "onResize") a.resize(); else E.setHidden(!E.hidden); await e2flush(); };
    X.ctx.onCanvas((c, k) => {
      let added = false;                                  // once per canvas
      k[on](() => { if (!added) { added = true; B[on](() => { nL++; }); } });
    });
    for (let i = 0; i < 3; i++) { a = await e2adopt(R, e2fake()); await fire(); }
    nL = 0;
    await fire();                                         // a message of its own: all entries were there at the walk's start
    assert.equal(nL, 3, on + ": LIMIT: the listeners A's listener added to B are not dropped: 3 calls (one per canvas)");
    // control: put on B directly by A's callback it does not pile up
    R = E.rig(); X = R.X; nL = 0; B = X.ctx.onCanvas(() => {});
    X.ctx.onCanvas(() => { B[on](() => { nL++; }); });
    for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
    nL = 0; await fire();
    assert.equal(nL, 1, on + ": control: added by A's callback itself, 1 call after 3 canvases");
  }
}));

test("W8-E6-limit-5. limit (pinned, B35): a listener on ANOTHER control added after an await in the onCanvas() callback stays (permanent): 3 calls after 3 canvases", () => e2run(async (E) => {
  for (const on of ["onResize", "onVisibility"]) {
    let R = E.rig(), X = R.X, nL = 0, B = X.ctx.onCanvas(() => {}), a = null;
    const fire = async () => { if (on === "onResize") a.resize(); else E.setHidden(!E.hidden); await e2flush(); };
    X.ctx.onCanvas(async () => { await 0; B[on](() => { nL++; }); });
    for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
    nL = 0; await fire();
    assert.equal(nL, 3, on + ": LIMIT: the listener added to B after the await is kept: 3 calls after 3 canvases");
    // control: put on B before the await it does not pile up
    R = E.rig(); X = R.X; nL = 0; B = X.ctx.onCanvas(() => {});
    X.ctx.onCanvas(async () => { B[on](() => { nL++; }); await 0; });
    for (let i = 0; i < 3; i++) a = await e2adopt(R, e2fake());
    nL = 0; await fire();
    assert.equal(nL, 1, on + ": control: added before the await, 1 call after 3 canvases");
  }
}));

// ===========================================================================
// W9-T (wave 9, lane T batch B2): clauses of CHANGELOG [1.6.0] (REVERT-MAP C13, F9, F14), each in a test whose first red
// assertion on 1.5.0 is the clause itself. Older tests reach T-1, T-5, T-6 and T-7 there only behind an earlier red one (W8-E2-10, W8-E2-6,
// W8-E1-10); T-2 and T-3 had no test; T-4's clause was already W8-E2-6's first red one. One clause and one side per
// test. Expected values come from the CHANGELOG text, not from a run. What precedes the clause's assertion is setup that holds on 1.5.0 too.
// ===========================================================================
// A running loop in a tab that is then hidden.
const w9hidden = async (E) => {
  const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {});
  const a = await e2adopt(R, e2fake(100, 50));
  ctl.frame(() => R.X.log.push("f"));
  assert.equal(E.tick(), 1, "setup: the loop runs");
  E.setHidden(true); await e2flush(); E.tick();
  R.X.log.length = 0;
  return { R, ctl, a };
};
const w9resume = async (E, side) => {
  const { R, ctl, a } = await w9hidden(E), who = side === "adoption" ? a : ctl;
  who.pause(); await e2flush(); who.resume(); await e2flush();
  E.tick(); E.tick();
  assert.equal(E.frames(R), 0, side + ".resume() in a hidden tab: 0 frames until the tab is shown");
  E.setHidden(false); await e2flush(); E.tick(); E.tick();
  assert.equal(E.frames(R), 2, "after the tab is shown: 1 frame per tick");
};

test("W9-T-1. C13: adoption.resume() in a hidden tab runs no frame until the tab is shown, then 1 per tick", () => e2run((E) => w9resume(E, "adoption")));

test("W9-T-2. C13: ctl.resume() in a hidden tab runs no frame until the tab is shown, then 1 per tick", () => e2run((E) => w9resume(E, "ctl")));

test("W9-T-3. C13: ctl.pause() inside the onCanvas() callback holds after the first visibility message: 0 frames", () => e2run(async (E) => {
  const R = E.rig(), X = R.X; let ctl = null;
  X.ctx.onCanvas((c, k) => { ctl = k; k.pause(); k.frame(() => X.log.push("f")); });
  await e2adopt(R, e2fake(100, 50));
  E.tick(); E.tick();
  assert.equal(E.frames(R), 0, "paused inside the callback: 0 frames after the first visibility message");
  ctl.resume(); E.tick(); E.tick();
  assert.equal(E.frames(R), 2, "control: ctl.resume() starts the loop, 1 frame per tick");
}));

test("W9-T-4. C13: ctl.pause() before the first canvas holds when the canvas arrives: 0 frames", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, ctl = X.ctx.onCanvas(() => {});
  ctl.pause(); ctl.frame(() => X.log.push("f"));
  await e2adopt(R, e2fake(100, 50));
  E.tick(); E.tick();
  assert.equal(E.frames(R), 0, "paused before the first canvas: 0 frames on its arrival");
  ctl.resume(); E.tick(); E.tick();
  assert.equal(E.frames(R), 2, "control: ctl.resume() starts the loop, 1 frame per tick");
}));

const w9hideShow = async (E, side) => {
  const R = E.rig(), ctl = R.X.ctx.onCanvas(() => {});
  const a = await e2adopt(R, e2fake(100, 50));
  ctl.frame(() => R.X.log.push("f"));
  assert.equal(E.tick(), 1, "setup: the loop runs");
  (side === "adoption" ? a : ctl).pause(); await e2flush(); R.X.log.length = 0;
  E.tick(); E.tick();
  assert.equal(E.frames(R), 0, "setup: paused, 0 frames");
  E.setHidden(true); await e2flush(); E.setHidden(false); await e2flush();
  E.tick(); E.tick();
  assert.equal(E.frames(R), 0, side + ".pause() holds when the tab is hidden and shown again: 0 frames");
};

test("W9-T-5. F14: adoption.pause() holds when the tab is hidden and shown again: 0 frames", () => e2run((E) => w9hideShow(E, "adoption")));

test("W9-T-6. F14: ctl.pause() made after the canvas holds when the tab is hidden and shown again: 0 frames", () => e2run((E) => w9hideShow(E, "ctl")));

test("W9-T-7. F9: dispose() inside a shared fill() of an attached auto pair: produce() returns false and does not throw", { skip: !SAB_OK }, () => {
  for (const [name, mkbus] of E1BUS) {
    const { a, b, pump } = mkbus();
    const c = frameChannel(b, U2L, u2o("consumer", "auto")), p = frameChannel(a, U2L, u2o("producer", "auto")); pump(); u3put(p, 1);
    assert.equal(c.mode, "shared", name + ": setup: the pair is attached over shared memory");
    let r; assert.doesNotThrow(() => { r = p.produce(() => p.dispose()); }, name + ": dispose() inside fill() throws");
    assert.equal(r, false, name + ": produce() of a producer disposed inside fill()");
  }
});

// ---------------------------------------------------------------------------------------------------------------
// F42 (LEDGER F42): produce() inside fill() on one producer built in shared mode. The fault, up to 1.7.0: the inner
// call took the outer one's slot and published it, the outer fill() went on writing into a published slot, SEQ did
// not move, a reader got a mix of two frames and `torn` stayed 0. The rule: from the call of fill() until it returns
// or throws, produce() on the SAME producer returns false, the inner fill is not called, nothing is published. A
// producer built in mode "transfer" does not change. Expected values come from that rule, by hand, never from a run.
// A frame is WHOLE when every element holds the one stamp its fill wrote. NOT covered (documented, not fixed): an
// async fill(). "(guard)" = also passes on 1.7.0.
// ---------------------------------------------------------------------------------------------------------------
const F42L = { stride: 4, capacity: 4 };                        // 16 elements, so that a frame can be written in part
const F42N = 16;
const f42stamp = (f) => (f === null ? null : f.length === F42N && f.every((x) => x === f[0]) ? f[0] : "MIXED " + [...f]);
const f42put = (p, v) => p.produce((s) => s.fill(v));
// what a shared reader has now: through readInto() (a checked copy) and through read() (the live view)
function f42look(c) {
  const dst = new Float32Array(F42N).fill(-1), ok = c.readInto(dst);
  return [ok ? f42stamp(dst) : "no frame", f42stamp(c.read()), c.lastFrame];
}
// an attached pair over the FIFO bus with frame 1 published and read
function f42pair(count, mode = "auto") {
  const { a, b, pump } = u2bus();
  const c = frameChannel(b, F42L, u2o("consumer", "auto", count)), p = frameChannel(a, F42L, u2o("producer", mode, count));
  pump();
  assert.equal(c.mode, "shared", "setup: attached over shared memory");
  assert.equal(f42put(p, 1), true, "setup: frame 1");
  assert.deepEqual(f42look(c), [1, 1, 1], "setup: frame 1 read");
  assert.equal(p.published, 1, "setup: published");
  return { a, b, pump, p, c };
}
// one nested call whose fill would write a whole frame of 9s; `log` holds what it returned and if its fill ran
function f42nest(p, log, extra) {
  let ran = 0;
  const r = p.produce((s) => { ran++; s.fill(9); if (extra) extra(); });
  log.push([r, ran]);
}
const F42NO = [false, 0];                                       // refused, fill not called

test("F42-1. shared fill(): a nested produce() at the start, half way or after the last write is false and calls no fill; the reader has frame 1 whole in between and the outer frame whole after; published and lastFrame grow by 1", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const mode of ["auto", "shared"]) for (const count of [2, 3, 4]) for (const at of [0, 8, F42N]) {
    const tag = mode + ", count " + count + ", nested at " + at;
    const { p, c } = f42pair(count, mode);
    const inner = [], between = [];
    const outer = p.produce((s) => {
      for (let i = 0; i <= F42N; i++) {
        if (i === at) { f42nest(p, inner); assert.equal(p.produce(1), false, tag + ": a nested value that is no function"); between.push(f42look(c)); }
        if (i < F42N) s[i] = 2;
      }
    });
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.deepEqual(between, [[1, 1, 1]], tag + ": [readInto, read, lastFrame] in between");
    assert.equal(outer, true, tag + ": outer");
    assert.deepEqual(f42look(c), [2, 2, 2], tag + ": [readInto, read, lastFrame] after");
    assert.equal(p.published, 2, tag + ": published");
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 18);
});

test("F42-2a. shared fill() that throws after a nested call: that very error, the reader keeps frame 1 whole, published does not grow, the next produce() is true and whole, and a nested call in a later one is refused again", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { p, c } = f42pair(count);
    const inner = [], between = [], boom = new Error("user");
    assert.throws(() => p.produce((s) => { s.fill(2, 0, 8); f42nest(p, inner); between.push(f42look(c)); throw boom; }), (e) => e === boom, tag + ": the user's error");
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.deepEqual(between, [[1, 1, 1]], tag + ": the read in between");
    assert.deepEqual(f42look(c), [1, 1, 1], tag + ": the reader after the throw");
    assert.equal(p.published, 1, tag + ": published after the throw");
    assert.equal(f42put(p, 3), true, tag + ": the next produce()");
    assert.deepEqual(f42look(c), [3, 3, 2], tag + ": its frame");
    const again = [];
    assert.equal(p.produce((s) => { s.fill(4, 0, 8); f42nest(p, again); s.fill(4, 8); }), true, tag + ": the one after");
    assert.deepEqual(again, [F42NO], tag + ": nested in the one after");
    assert.deepEqual(f42look(c), [4, 4, 3], tag + ": its frame");
    assert.equal(p.published, 3, tag + ": published at the end");
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 3);
});

test("F42-2b. shared fill() that throws with no nested call: that very error, frame 1 stays, the next two produce() calls are true and whole (guard)", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { p, c } = f42pair(count);
    const boom = new Error("user");
    let ran = 0;
    assert.throws(() => p.produce((s) => { ran++; s.fill(2, 0, 8); throw boom; }), (e) => e === boom, tag + ": the user's error");
    assert.equal(ran, 1, tag + ": the throwing fill ran");
    assert.deepEqual(f42look(c), [1, 1, 1], tag + ": the reader");
    assert.equal(p.published, 1, tag + ": published");
    for (const v of [3, 4]) {
      assert.equal(f42put(p, v), true, tag + ": produce(" + v + ")");
      assert.deepEqual(f42look(c), [v, v, v - 1], tag + ": frame " + v);
    }
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 3);
});

test("F42-3. shared fill(): several nested calls, one two callbacks deep, and one from inside another producer's fill() (and after it) are all false and call no fill", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { p, c } = f42pair(count);
    const [oa] = pairSync(), other = frameChannel(oa, F42L, u2o("producer", "auto", count));
    assert.equal(other.mode, "shared", tag + ": setup: the other producer");
    const inner = [], between = [];
    let otherResult = null;
    const outer = p.produce((s) => {
      f42nest(p, inner);                                          // 1: before any write
      s.fill(2, 0, 4);
      f42nest(p, inner);                                          // 2
      between.push(f42look(c));
      s.fill(2, 4, 8);
      [0].forEach(() => [0].forEach(() => f42nest(p, inner)));    // 3: two callbacks deep
      between.push(f42look(c));
      s.fill(2, 8, 12);
      otherResult = other.produce((o) => { o.fill(5); f42nest(p, inner); });   // 4: from the other's fill
      f42nest(p, inner);                                          // 5: after the other one returned
      between.push(f42look(c));
      s.fill(2, 12);
      f42nest(p, inner);                                          // 6: after the last write
    });
    assert.deepEqual(inner, [F42NO, F42NO, F42NO, F42NO, F42NO, F42NO], tag + ": [inner result, inner fill calls]");
    assert.deepEqual(between, [[1, 1, 1], [1, 1, 1], [1, 1, 1]], tag + ": the reads in between");
    assert.equal(otherResult, true, tag + ": the other producer");
    assert.equal(outer, true, tag + ": outer");
    assert.deepEqual(f42look(c), [2, 2, 2], tag + ": the reader after");
    assert.equal(p.published, 2, tag + ": published");
    p.dispose(); c.dispose(); other.dispose(); cells++;
  }
  assert.equal(cells, 3);
});

// Q4: dispose() inside fill(). `order`: what the outer fill does, "n" = nested call, "d" = dispose().
function f42disposed(order) {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = order + ", count " + count, { p, c, pump } = f42pair(count);
    const inner = [], between = [];
    let outer = null;
    assert.doesNotThrow(() => {
      outer = p.produce((s) => {
        s.fill(2, 0, 8);
        for (const x of order) { if (x === "n") f42nest(p, inner); else p.dispose(); }
        between.push(f42look(c));
        s.fill(2, 8);
      });
    }, tag + ": no throw");
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.deepEqual(between, [[1, 1, 1]], tag + ": the read in between");
    assert.equal(outer, false, tag + ": outer");
    for (let i = 0; i < 2; i++) f42nest(p, inner);
    assert.deepEqual(inner.slice(1), [F42NO, F42NO], tag + ": produce() from then on");
    assert.deepEqual(f42look(c), [1, 1, 1], tag + ": the reader, before the bye arrives");
    pump();
    assert.deepEqual(f42look(c), [1, 1, 1], tag + ": the reader, after the bye");
    c.dispose(); cells++;
  }
  assert.equal(cells, 3);
}
test("F42-4a. dispose() inside a shared fill() after a nested call: inner false, outer false, false from then on, frame 1 stays whole, no throw", { skip: !SAB_OK }, () => f42disposed("nd"));
test("F42-4b. dispose() inside a shared fill() before a nested call: inner false, outer false, false from then on, frame 1 stays whole, no throw (guard)", { skip: !SAB_OK }, () => f42disposed("dn"));
test("F42-4c. a dispose() written inside the INNER fill never runs: inner false, outer true, the producer lives on", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { p, c } = f42pair(count);
    const inner = [];
    let disposed = 0;
    const outer = p.produce((s) => { s.fill(2, 0, 8); f42nest(p, inner, () => { disposed++; p.dispose(); }); s.fill(2, 8); });
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.equal(disposed, 0, tag + ": the dispose() of the inner fill");
    assert.equal(outer, true, tag + ": outer");
    assert.deepEqual(f42look(c), [2, 2, 2], tag + ": the reader");
    assert.equal(f42put(p, 3), true, tag + ": the next produce()");
    assert.deepEqual(f42look(c), [3, 3, 3], tag + ": its frame");
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 3);
});

// Q5: an "auto" producer switches to the ring INSIDE fill(): a "transfer" consumer is built there and the bus is
// delivered there. seen[] = the stamp of every frame that consumer got, in arrival order (onFrame).
function f42switch(mkbus, count, during, onFrame) {
  const { a, b, pump } = mkbus(), seen = [];
  const p = frameChannel(a, F42L, u2o("producer", "auto", count));
  assert.equal(p.mode, "shared", "setup: shared before the switch");
  assert.equal(f42put(p, 1), true, "setup: frame 1");
  let c = null;
  const attach = () => {
    c = frameChannel(b, F42L, Object.assign(u2o("consumer", "transfer", count), { onFrame: (f) => { seen.push(f42stamp(f)); if (onFrame) onFrame(p, f); } }));
    pump();
    assert.equal(p.mode, "transfer", "setup: switched inside fill()");
  };
  let outer = null, thrown = null;
  try { outer = p.produce((s) => during(p, s, attach)); } catch (e) { thrown = e; }
  pump();
  return { p, c: () => c, pump, seen, outer, thrown };
}
function f42switchNested(where) {
  let cells = 0;
  for (const [name, mkbus] of E1BUS) for (const count of [2, 3, 4]) {
    const tag = name + ", count " + count, inner = [];
    const t = f42switch(mkbus, count, (p, s, attach) => {
      s.fill(2, 0, 8);
      if (where === "before") f42nest(p, inner);
      attach();
      if (where === "after") f42nest(p, inner);
      s.fill(2, 8);
    });
    assert.equal(t.thrown, null, tag + ": no throw");
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.equal(t.outer, true, tag + ": outer");
    assert.deepEqual(t.seen, [1, 2], tag + ": frames on the ring: the resent frame 1, then the outer one, whole");
    assert.equal(f42stamp(t.c().read()), 2, tag + ": read()");
    assert.equal(t.p.published, 2, tag + ": published");
    assert.equal(t.p.free, count - 1, tag + ": free (the consumer holds one buffer)");
    t.p.dispose(); t.c().dispose(); cells++;
  }
  assert.equal(cells, 9);
}
test("F42-5a. the switch to the ring inside fill(), a nested call BEFORE it: false, no fill; outer true, its frame whole after the resent frame 1", { skip: !SAB_OK }, () => f42switchNested("before"));
test("F42-5b. the switch to the ring inside fill(), a nested call AFTER it, same fill: false, no fill; outer true, its frame whole after the resent frame 1 (accepted limit, pinned)", { skip: !SAB_OK }, () => f42switchNested("after"));

// after the switching produce(): one nested pair on the ring, count 3
function f42ringNest(t, tag) {
  const inner = [];
  let ran = 0;
  t.seen.length = 0;
  const outer = t.p.produce((s) => {
    s.fill(7, 0, 8);
    inner.push(t.p.produce((s2) => { ran++; s2.fill(8); }));
    s.fill(7, 8);
  });
  t.pump();
  assert.deepEqual([inner, ran, outer], [[true], 1, true], tag + ": [inner results, inner fill calls, outer] on the ring");
  assert.deepEqual(t.seen, [8, 7], tag + ": both frames arrive whole, the inner one first");
  assert.equal(t.p.free, 2, tag + ": free");
  assert.equal(t.p.free + (t.c().read() !== null ? 1 : 0), 3, tag + ": the pool is conserved");
}
test("F42-5c. once the switching produce() has returned, nesting on the ring works as in transfer mode: inner true, both whole, free and pool conserved (count 3) (guard)", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const [name, mkbus] of E1BUS) {
    const t = f42switch(mkbus, 3, (p, s, attach) => { s.fill(2, 0, 8); attach(); s.fill(2, 8); });
    assert.deepEqual([t.outer, t.thrown, t.seen.join()], [true, null, "1,2"], name + ": setup");
    f42ringNest(t, name);
    t.p.dispose(); t.c().dispose(); cells++;
  }
  assert.equal(cells, 3);
});
test("F42-5d. a fill() that throws after the switch: that very error, and nesting on the ring works in the next produce() (count 3) (guard)", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const [name, mkbus] of E1BUS) {
    const boom = new Error("user");
    const t = f42switch(mkbus, 3, (p, s, attach) => { s.fill(2, 0, 8); attach(); throw boom; });
    assert.equal(t.thrown, boom, name + ": the user's error");
    assert.deepEqual(t.seen, [1], name + ": setup: only the resent frame");
    f42ringNest(t, name);
    t.p.dispose(); t.c().dispose(); cells++;
  }
  assert.equal(cells, 3);
});
test("F42-5e. \"filling\" ends when fill() returns: a produce() from onFrame, inside the send of the switching produce(), is true (guard)", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const [name, mkbus] of E1SYNC) {
    const inner = [];
    const t = f42switch(mkbus, 3, (p, s, attach) => { s.fill(2, 0, 8); attach(); s.fill(2, 8); },
      (p, f) => { if (f[0] === 2) inner.push(f42put(p, 8)); });
    assert.deepEqual(inner, [true], name + ": produce() from onFrame");
    assert.equal(t.outer, true, name + ": outer");
    assert.deepEqual(t.seen, [1, 2, 8], name + ": frames");
    t.p.dispose(); t.c().dispose(); cells++;
  }
  assert.equal(cells, 2);
});

// Q6: mode "shared", refused by a "transfer" consumer inside fill().
function f42refused(where) {
  let cells = 0;
  for (const [name, mkbus] of E1BUS) for (const count of [2, 3, 4]) {
    const tag = name + ", count " + count, { a, b, pump } = mkbus(), inner = [];
    const p = frameChannel(a, F42L, u2o("producer", "shared", count));
    let outer = null, refuser = null;
    assert.doesNotThrow(() => {
      outer = p.produce((s) => {
        s.fill(2, 0, 8);
        if (where === "before") f42nest(p, inner);
        refuser = frameChannel(b, F42L, u2o("consumer", "transfer", count)); pump();
        if (where === "after") f42nest(p, inner);
        s.fill(2, 8);
      });
    }, tag + ": no throw");
    pump();
    assert.deepEqual(inner, [F42NO], tag + ": [inner result, inner fill calls]");
    assert.equal(outer, false, tag + ": outer");
    assert.equal(p.published, 0, tag + ": published");
    assert.equal(refuser.read(), null, tag + ": the refusing consumer got no frame");
    const c = frameChannel(b, F42L, u2o("consumer", "auto", count)); pump();
    assert.equal(f42put(p, 3), true, tag + ": produce() once a consumer has taken the memory"); pump();
    assert.deepEqual(f42look(c), [3, 3, 1], tag + ": its frame");
    const again = [];
    assert.equal(p.produce((s) => { s.fill(4, 0, 8); if (where === "before") f42nest(p, again); s.fill(4, 8); }), true, tag + ": the one after");
    assert.deepEqual(again, where === "before" ? [F42NO] : [], tag + ": nested in the one after");
    assert.deepEqual(f42look(c), [4, 4, 2], tag + ": its frame");
    p.dispose(); c.dispose(); refuser.dispose(); cells++;
  }
  assert.equal(cells, 9);
}
test("F42-6a. mode \"shared\" refused inside fill(), a nested call before the refusal: false, no fill, outer false, published 0; true and whole once a consumer has taken the memory", { skip: !SAB_OK }, () => f42refused("before"));
test("F42-6b. mode \"shared\" refused inside fill(), a nested call after the refusal: false, outer false; true and whole once a consumer has taken the memory (guard)", { skip: !SAB_OK }, () => f42refused("after"));

test("F42-7. ANOTHER producer on the same transport, called inside a shared fill(): a second shared one and a transfer one are true, each frame whole in its own memory, and the outer frame whole (guard)", { skip: !SAB_OK }, () => {
  const L2 = { stride: 4, capacity: 8 }, L3 = { stride: 4, capacity: 2 };
  const stampN = (f, n) => (f !== null && f.length === n && f.every((x) => x === f[0]) ? f[0] : "MIXED or none");
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { a, b, pump, p, c } = f42pair(count);
    const c2 = frameChannel(b, L2, u2o("consumer", "auto", count)), p2 = frameChannel(a, L2, u2o("producer", "shared", count));
    const c3 = frameChannel(b, L3, u2o("consumer", "transfer", count)), p3 = frameChannel(a, L3, u2o("producer", "transfer", count));
    pump();
    assert.deepEqual([p.mode, p2.mode, p3.mode], ["shared", "shared", "transfer"], tag + ": setup");
    let r2 = null, r3 = null, ran = 0;
    const outer = p.produce((s) => {
      s.fill(2, 0, 8);
      r2 = p2.produce((o) => { ran++; o.fill(5); });
      r3 = p3.produce((o) => { ran++; o.fill(6); });
      s.fill(2, 8);
    });
    pump();
    assert.deepEqual([r2, r3, ran, outer], [true, true, 2, true], tag + ": [shared, transfer, inner fill calls, outer]");
    assert.equal(stampN(c2.read(), 32), 5, tag + ": the second shared frame");
    assert.equal(stampN(c3.read(), 8), 6, tag + ": the transfer frame");
    assert.deepEqual(f42look(c), [2, 2, 2], tag + ": the outer frame");
    assert.deepEqual([p.published, p2.published], [2, 1], tag + ": published");
    p.dispose(); p2.dispose(); p3.dispose(); c.dispose(); c2.dispose(); c3.dispose(); cells++;
  }
  assert.equal(cells, 3);
});

test("F42-8. a producer built in mode \"transfer\", count 3: a nested produce() in fill() is true and both frames arrive whole, pool conserved (guard)", async () => {
  const [a, b] = pair(), seen = [];
  const p = frameChannel(a, F42L, u2o("producer", "transfer", 3));
  const c = frameChannel(b, F42L, Object.assign(u2o("consumer", "transfer", 3), { onFrame: (f) => { seen.push(f42stamp(f)); } }));
  await tick();
  const inner = [];
  let ran = 0;
  const outer = p.produce((s) => { s.fill(1, 0, 8); inner.push(p.produce((s2) => { ran++; s2.fill(2); })); s.fill(1, 8); });
  assert.deepEqual([inner, ran, outer], [[true], 1, true], "[inner results, inner fill calls, outer]");
  assert.equal(p.free, 1, "free before delivery");
  await tick(); await tick();
  assert.deepEqual(seen, [2, 1], "both frames whole, the inner one first");
  assert.equal(p.free, 2, "free");
  assert.equal(p.free + (c.read() !== null ? 1 : 0), 3, "free + held");
  p.dispose(); c.dispose();
});

// Q9: the reader is a real thread. It takes the offer this thread caught and reads without a pause. ctl words:
// 0 = the window number (odd = open), 1 = reads begun and ended inside one open window, 2 = MIXED reads,
// 3 = stop, 4 = reader ready, 5 = all reads.
const F42_READER = `
  const { workerData: w, parentPort } = require("node:worker_threads");
  (async () => {
    const { frameChannel } = await import(w.url);
    const h = {};
    const c = frameChannel({ onRaw: () => () => {}, send() {}, on(t, f) { h[t] = f; return () => {}; }, post() {} },
      w.layout, { role: "consumer", mode: "shared", count: w.count });
    h["lw:fc:sab"](w.offer);
    const ctl = new Int32Array(w.ctl), dst = new Float32Array(w.n), end = Date.now() + 15000;
    Atomics.store(ctl, 4, c.mode === "shared" ? 1 : -1);
    Atomics.notify(ctl, 4);
    while (Atomics.load(ctl, 3) === 0 && Date.now() < end) {
      const before = Atomics.load(ctl, 0);
      if (!c.readInto(dst)) continue;
      let mixed = false;
      for (let i = 1; i < dst.length; i++) if (dst[i] !== dst[0]) { mixed = true; break; }
      if (mixed) Atomics.add(ctl, 2, 1);
      Atomics.add(ctl, 5, 1);
      if ((before & 1) === 1 && Atomics.load(ctl, 0) === before) { Atomics.add(ctl, 1, 1); Atomics.notify(ctl, 1); }
    }
    c.dispose();
    parentPort.postMessage("done");
  })();
`;
test("F42-9. a reader on a real thread, 4,096 values: the outer fill() writes half, calls produce(), waits for reads, writes the rest, waits again: 0 MIXED reads, and every window was read", { skip: !SAB_OK, timeout: 30000 }, async () => {
  const layout = { stride: 4, capacity: 1024 }, N = 4096, HALF = 2048, ROUNDS = 20, PER = 3;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count;
    const [a, b] = pairSync();
    let offer = null;
    b.on("lw:fc:sab", (m) => { if (m && m.sab && !offer) offer = m; });
    const p = frameChannel(a, layout, { role: "producer", mode: "shared", count });
    assert.ok(offer !== null, tag + ": setup: the offer");
    const ctl = new Int32Array(new SharedArrayBuffer(32));
    assert.equal(p.produce((s) => s.fill(1)), true, tag + ": setup: frame 1");
    const reader = new U1NodeWorker(F42_READER, { eval: true, workerData: { url: new NativeURL("../Worker.js", import.meta.url).href, offer, layout, count, n: N, ctl: ctl.buffer } });
    try {
      let failed = null;
      reader.on("error", (e) => { failed = e; });
      const done = new Promise((res) => { reader.once("message", res); reader.once("exit", res); });
      // bounded waits: the expiry of one FAILS the test
      if (Atomics.load(ctl, 4) === 0) Atomics.wait(ctl, 4, 0, 5000);
      assert.equal(Atomics.load(ctl, 4), 1, tag + ": setup: the reader is ready and shared");
      let windows = 0;
      const window = () => {
        const want = Atomics.load(ctl, 1) + PER, end = Date.now() + 3000;
        Atomics.add(ctl, 0, 1);                                   // open (odd)
        for (let n = Atomics.load(ctl, 1); n < want; n = Atomics.load(ctl, 1)) {
          assert.ok(Date.now() < end, tag + ": the reader made no " + PER + " reads in 3 s (" + failed + ")");
          Atomics.wait(ctl, 1, n, 50);
        }
        Atomics.add(ctl, 0, 1);                                   // closed (even)
        windows++;
      };
      const inner = [];
      let ran = 0, trues = 0;
      for (let k = 1; k <= ROUNDS; k++) {
        const v = 10 * k;
        const outer = p.produce((s) => {
          s.fill(v, 0, HALF);
          inner.push(p.produce((s2) => { ran++; s2.fill(v + 1); }));
          window();
          s.fill(v, HALF);
          window();
        });
        if (outer === true) trues++;
      }
      Atomics.store(ctl, 3, 1);
      await done;
      assert.equal(Atomics.load(ctl, 2), 0, tag + ": MIXED reads out of " + Atomics.load(ctl, 5));
      assert.equal(windows, 2 * ROUNDS, tag + ": windows");
      assert.ok(Atomics.load(ctl, 1) >= 2 * ROUNDS * PER, tag + ": reads inside the windows: " + Atomics.load(ctl, 1));
      assert.equal(inner.length, ROUNDS, tag + ": nested calls made");
      assert.deepEqual([inner.filter((r) => r !== false).length, ran, trues], [0, 0, ROUNDS], tag + ": [nested not false, inner fill calls, outer true]");
    } finally {
      Atomics.store(ctl, 3, 1);
      await reader.terminate();
      p.dispose();
    }
  }
});

// How fill() is called: through one argument list made at construction.
// Reflect.apply is read once, when the producer is made: what is done to it later does not reach the channel.
test("F42-11. Reflect deleted, or Reflect.apply replaced by a stub or by a wrapper that empties or freezes the list, after the producer was made: each produce() is true, its fill gets (view, buffer), the frame is whole, no wrapper is called (guard)", { skip: !SAB_OK }, () => {
  const R = globalThis.Reflect, real = R.apply;
  let cells = 0;
  const swap = (f) => () => { R.apply = f; };
  const ours = (a) => Array.isArray(a) && a[1] instanceof SharedArrayBuffer;
  let hits = 0;
  const ROWS = {
    "deleted": () => { delete globalThis.Reflect; },
    "a stub": swap(() => { hits++; }),
    "empties": swap((f, t, a) => { const r = real(f, t, a); if (ours(a)) { hits++; a.length = 0; } return r; }),
    "freezes": swap((f, t, a) => { if (ours(a)) { hits++; Object.freeze(a); } return real(f, t, a); }),
  };
  for (const [name, set] of Object.entries(ROWS)) {
    const { p, c } = f42pair(2), seen = [], out = [];
    hits = 0;
    try {
      set();
      for (let i = 2; i <= 4; i++) {
        try { out.push(p.produce(function (v, b) { seen.push(arguments.length, b === v.buffer); v.fill(i); })); } catch (e) { out.push(String(e)); }
      }
    } finally { globalThis.Reflect = R; R.apply = real; }
    assert.deepEqual(out, [true, true, true], name + ": produce()");
    assert.deepEqual(seen, [2, true, 2, true, 2, true], name + ": what fill got");
    assert.equal(hits, 0, name + ": the replacement was called");
    assert.deepEqual(f42look(c), [4, 4, 4], name + ": the reader");
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 4);
});
test("F42-12. a Reflect.apply that was wrapped before the producer was made and freezes the list: every later produce() throws a TypeError, none returns false without an error, and the reader keeps the last whole frame; with no Reflect when it is made, the constructor throws and leaves nothing behind", { skip: !SAB_OK }, () => {
  const real = Reflect.apply;
  Reflect.apply = (f, t, a) => { if (Array.isArray(a) && a[1] instanceof SharedArrayBuffer) Object.freeze(a); return real(f, t, a); };
  let x;
  try { x = f42pair(2); } finally { Reflect.apply = real; }        // frame 1 has gone through the wrapper
  for (let i = 0; i < 3; i++) assert.throws(() => f42put(x.p, 2), TypeError, "call " + i);
  assert.deepEqual(f42look(x.c), [1, 1, 1], "the reader");
  assert.equal(x.p.published, 1, "published");
  x.p.dispose(); x.c.dispose();
  // Read when the producer is made, not at its first frame: with no Reflect then, the constructor throws and leaves nothing behind.
  const R = globalThis.Reflect, left = [], t = { send() {}, onRaw: () => () => {}, post() { left.push("post"); }, on() { left.push("on"); return () => {}; } };
  let err = null;
  delete globalThis.Reflect;
  try { frameChannel(t, F42L, u2o("producer", "auto", 2)); } catch (e) { err = e; } finally { globalThis.Reflect = R; }
  assert.ok(err instanceof ReferenceError, "no Reflect: the constructor throws a ReferenceError");
  assert.deepEqual(left, [], "no Reflect: no listener and no message is left");
});
test("F42-10. a shared fill() gets (view, the SharedArrayBuffer) and `this` undefined in every slot; after a fill that is no function (TypeError) or that returns a promise the next produce() is true and whole (guard)", { skip: !SAB_OK }, () => {
  let cells = 0;
  for (const count of [2, 3, 4]) {
    const tag = "count " + count, { a, b, pump } = u2bus(), seen = new Set();
    let sab = null;
    b.on("lw:fc:sab", (m) => { if (m && m.sab) sab = m.sab; });
    const c = frameChannel(b, F42L, u2o("consumer", "auto", count)), p = frameChannel(a, F42L, u2o("producer", "auto", count));
    pump();
    const H = new Int32Array(sab, 0, 4);                          // structuredClone() shares the memory, not the object
    for (let i = 1; i <= count + 1; i++) {
      let got = null;
      assert.equal(p.produce(function (v, buf) { got = [this, arguments.length, buf instanceof SharedArrayBuffer, v.buffer === buf]; seen.add(v.byteOffset); v.fill(i); }), true, tag + ": frame " + i);
      assert.deepEqual(got, [undefined, 2, true, true], tag + ": [this, arguments, a SharedArrayBuffer, the view's own]");
      assert.equal(H[2], i, tag + ": FRAMES of the memory handed over");
    }
    assert.equal(seen.size, count, tag + ": slots written");
    let v = count + 1;
    for (const bad of [undefined, null, {}, 1]) {
      assert.throws(() => p.produce(bad), TypeError, tag + ": fill is " + bad);
      assert.deepEqual(f42look(c), [v, v, v], tag + ": the reader after it"); v++;
      assert.equal(f42put(p, v), true, tag + ": the next produce()");
    }
    v++;
    assert.equal(p.produce((s) => { s.fill(v); return Promise.resolve(); }), true, tag + ": a fill that returns a promise");
    v++;
    assert.equal(f42put(p, v), true, tag + ": the one after it");
    assert.deepEqual(f42look(c), [v, v, v], tag + ": its frame");
    p.dispose(); c.dispose(); cells++;
  }
  assert.equal(cells, 3);
});
