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
