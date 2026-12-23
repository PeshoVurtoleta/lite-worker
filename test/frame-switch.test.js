// frame-switch.test.js -- frameChannel across the switch from shared memory to the ring (B31, decisions/0001), on
// deterministic buses (a FIFO pair that delivers one message per step, and two synchronous ones) and on real
// worker_threads. Expected values are derived by hand from the rules, never from a run; the comment of each test says how.
// W8-G-1 to -8 are ports of the QA of the lane that built the switch; W8-G-9 and -10 are the two rules its mutants
// survived (the hello that carries data; the size check on a mark). Each test fails on the engine without its rule.
import { test, after } from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { Worker as NodeWorker } from "node:worker_threads";
import { frameChannel, defineWorker } from "../Worker.js";

// ---------------------------------------------------------------------------------------------------------------
// Buses. Both ends are {posted, sent, _r (raw listeners), _t (typed listeners by name), q, other}.
// ---------------------------------------------------------------------------------------------------------------
function endOf(deliver) {
  return {
    posted: [], sent: 0, _r: new Set(), _t: new Map(), q: [], other: null,
    onRaw(fn) { this._r.add(fn); return () => this._r.delete(fn); },
    on(t, fn) {
      let s = this._t.get(t);
      if (!s) this._t.set(t, s = new Set());
      s.add(fn);
      return () => s.delete(fn);
    },
    send(buf) {
      const ab = buf instanceof ArrayBuffer ? buf : buf.buffer;
      this.sent++;
      deliver.raw(this.other, structuredClone(ab, { transfer: [ab] }));
    },
    post(t, d) {
      this.posted.push(t);
      deliver.typed(this.other, t, structuredClone(d));
    },
    step() {
      const m = this.q.shift();
      if (!m) return false;
      if (m.raw) [...this._r].forEach((f) => f(m.raw));
      else { const s = this._t.get(m.t); if (s) [...s].forEach((f) => f(m.d)); }
      return true;
    }
  };
}
// FIFO: a message waits in the other end's queue until one() / pump() delivers it.
function fifo() {
  const d = {
    raw: (to, raw) => to.q.push({ raw }),
    typed: (to, t, data) => to.q.push({ t, d: data })
  };
  const a = endOf(d), b = endOf(d);
  a.other = b; b.other = a;
  const one = () => a.step() || b.step();
  const pump = (max = 5000) => {
    let n = 0;
    while (n < max && one()) n++;
    if (n === max) throw new Error("endless");
    return n;
  };
  return { a, b, pump, one };
}
// Synchronous: a message reaches the listeners inside post() / send(). `live` iterates the listener set itself
// (a listener added during the delivery is called too); otherwise a copy of it.
function sync(live) {
  const each = (set, f) => (live ? set : [...set]).forEach(f);
  const d = {
    raw: (to, raw) => each(to._r, (f) => f(raw)),
    typed: (to, t, data) => { const s = to._t.get(t); if (s) each(s, (f) => f(data)); }
  };
  const a = endOf(d), b = endOf(d);
  a.other = b; b.other = a;
  return { a, b, pump: () => 0, one: () => false };
}
const BUS = [["fifo", fifo], ["sync", () => sync(false)], ["sync-live", () => sync(true)]];

// ---------------------------------------------------------------------------------------------------------------
// Helpers. A frame of layout L is 4 floats, all set to one value, so a torn or stale frame shows at once.
// ---------------------------------------------------------------------------------------------------------------
const P = (t, l, mode, count, x) => frameChannel(t, l, { role: "producer", mode, count, ...x });
const C = (t, l, mode, count, x) => frameChannel(t, l, { role: "consumer", mode, count, ...x });
const L = { stride: 1, capacity: 4 };
const val = (c) => { const v = c.read(); return v === null ? null : v[0]; };
const put = (p, v) => p.produce((s) => s.fill(v));
// A byte pattern per (length, seed): every byte differs from its neighbours, so a shifted or short copy shows.
const pat = (n, k) => Uint8Array.from({ length: n }, (_, i) => (i * 7 + k) & 255);

test("W8-G-1. {bytes} layouts, 1 to 4097 bytes, count 2 / 3 / 5, 3 buses: every byte of the resent frame and " +
     "of 12 ring frames, also for a kept auto consumer", () => {
  let cells = 0;
  for (const [n, mk] of BUS) for (const bl of [1, 3, 5, 7, 17, 255, 4097]) for (const count of [2, 3, 5]) {
    const tag = n + " bytes " + bl + " count " + count;
    const { a, b, pump } = mk(), l = { bytes: bl }, dst = new Uint8Array(bl);
    const p = P(a, l, "auto", count), k = C(b, l, "auto", 2);
    pump();
    // Shared frames: count + 1 of them, so the memory has wrapped; the reader sees each one whole.
    for (let i = 1; i <= count + 1; i++) {
      assert.equal(p.produce((s) => s.set(pat(bl, i))), true);
      assert.deepEqual(k.read(), pat(bl, i), tag + " shared " + i);
    }
    // A transfer consumer joins: the producer switches and sends the newest frame (count + 1) again.
    const c = C(b, l, "transfer", 7);
    pump();
    assert.equal(p.mode + k.mode + c.mode, "transfertransfertransfer", tag);
    const v = c.read();
    assert.ok(v instanceof Uint8Array && v.length === bl, tag + " view");
    assert.deepEqual(v, pat(bl, count + 1), tag + " resent");
    assert.equal(k.readInto(dst), true);
    assert.deepEqual(dst, pat(bl, count + 1), tag + " kept resent");
    for (let i = 1; i <= 12; i++) {
      assert.equal(p.produce((s) => s.set(pat(bl, 90 + i))), true, tag + " ring " + i);
      pump();
      assert.deepEqual(c.read(), pat(bl, 90 + i));
      assert.equal(k.readInto(dst), true);
      assert.deepEqual(dst, pat(bl, 90 + i));
    }
    cells++;
  }
  assert.equal(cells, 63, "3 buses x 7 sizes x 3 counts");
});

test("W8-G-2. onFrame across a SWITCH: not called for shared frames, once for the resent frame and once per ring " +
     "frame; a kept auto consumer and a new transfer consumer, 3 buses", () => {
  for (const [n, mk] of BUS) {
    const { a, b, pump } = mk(), f1 = [], f2 = [];
    const p = P(a, L, "auto", 3);
    // f1 records (value, byteLength of the view's buffer): a ring frame is the 16 bytes of one frame.
    const k = C(b, L, "auto", 2, { onFrame: (v, ab) => f1.push(v[0], ab.byteLength) });
    pump();
    for (let i = 1; i <= 3; i++) put(p, i);
    pump();
    assert.deepEqual(f1, [], n + " shared frames");
    C(b, L, "transfer", 2, { onFrame: (v) => f2.push(v[0]) });
    pump();
    for (let i = 4; i <= 9; i++) { assert.equal(put(p, i), true, n); pump(); }
    // The resent frame is 3 (the newest shared one), then 4..9: seven frames, each once.
    assert.deepEqual(f1, [3, 16, 4, 16, 5, 16, 6, 16, 7, 16, 8, 16, 9, 16], n);
    assert.deepEqual(f2, [3, 4, 5, 6, 7, 8, 9], n);
    assert.equal(k.received, 7);
    assert.equal(k.hasNew, false);
  }
});

test("W8-G-3. an onFrame that throws at the resent frame and at every third one: each error comes out once, " +
     "the frames go on, no buffer is lost", () => {
  for (const kept of [false, true]) {
    const { a, b, one } = fifo(), got = [], errs = [];
    const on = (v) => { got.push(v[0]); if (v[0] % 3 === 0) throw new Error("user " + v[0]); };
    // The error of a listener comes out of one(); collect it and go on with the next message.
    const pump = () => {
      for (let i = 0; i < 500; i++) {
        try { if (!one()) return; } catch (e) { errs.push(e.message); }
      }
      assert.fail("endless");
    };
    const p = P(a, L, "auto", 2);
    const k = kept ? C(b, L, "auto", 2, { onFrame: on }) : null;
    pump();
    for (let i = 1; i <= 3; i++) put(p, i);
    const c = C(b, L, "transfer", 2, kept ? {} : { onFrame: on });
    pump();
    for (let i = 4; i <= 12; i++) { assert.equal(put(p, i), true, "frame " + i); pump(); }
    // Frames 3 (resent) .. 12; the callback throws for 3, 6, 9, 12.
    assert.deepEqual(got, [3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
    assert.deepEqual(errs, ["user 3", "user 6", "user 9", "user 12"]);
    const ring = k || c;
    assert.equal(ring.mode, "transfer");
    assert.equal(ring.received, 10);
    assert.equal(p.free, 1, "count 2: one buffer at the consumer, one free");
    assert.equal(p.published, 12);
  }
});

test("W8-G-4. read() / readInto() / hasNew of a kept auto consumer after EVERY message of a switch (FIFO, one " +
     "at a time), 0 / 1 / 2 unread: hasNew tells the truth, values never go back, the last is the newest", () => {
  let cells = 0;
  for (const unread of [0, 1, 2]) for (const how of ["read", "readInto"]) for (let at = 0; at <= 12; at++) {
    const tag = [unread, how, at].join(" ");
    const { a, b, pump, one } = fifo(), p = P(a, L, "auto", 3), k = C(b, L, "auto", 2);
    pump();
    const dst = new Float32Array(4);
    const get = () => {
      if (how === "read") return val(k);
      if (!k.readInto(dst)) return null;
      assert.ok(dst.every((x) => x === dst[0]), "a torn frame");
      return dst[0];
    };
    for (let i = 1; i <= 3; i++) put(p, i);
    assert.equal(get(), 3);
    for (let i = 1; i <= unread; i++) put(p, 3 + i);        // frames 4.. are written and not read
    const c = C(b, L, "transfer", 2);                         // the switch starts
    const last = 3 + unread;
    let seen = 3;
    for (let s = 0; s <= 12; s++) {
      if (s >= at) {                                          // from message `at` on, read after each one
        const h = k.hasNew, v = get();
        assert.ok(v !== null && v >= seen, tag + " step " + s + " read " + v + " after " + seen);
        if (v > seen) assert.equal(h, true, tag + " hasNew");
        seen = v;
        assert.equal(k.hasNew, false, tag + " after a read");
      }
      one();
    }
    pump();
    assert.equal(get(), last, tag);
    assert.equal(val(c), last, tag);
    assert.equal(p.mode + k.mode, "transfertransfer", tag);
    assert.equal(put(p, 99), true);
    assert.equal(k.hasNew, false);
    pump();
    assert.equal(k.hasNew, true, tag);
    assert.equal(get(), 99, tag);
    assert.equal(k.hasNew, false, tag);
    assert.equal(val(c), 99);
    cells++;
  }
  assert.equal(cells, 78, "3 unread x 2 readers x 13 starting points");
});

// FRAMES (word 2 of the header) is seeded to 2^32 - 2 (-2 as an Int32), read from the first offer on the bus.
function at32(seed) {
  const B = fifo();
  let H = null;
  B.b.on("lw:fc:sab", (m) => { if (m && m.sab && !H) H = new Int32Array(m.sab, 0, 4); });
  const p = P(B.a, L, "auto", 2);
  B.pump();
  H[2] = seed;
  const c = C(B.b, L, "auto", 2);
  B.pump();
  return { ...B, p, c, H };
}
test("W8-G-5. FRAMES at 2^32 - 1 in every getter, then 0, then 1", () => {
  const { p, c } = at32(-2), dst = new Float32Array(4);
  assert.equal(p.published, 4294967294, "2^32 - 2");
  assert.equal(put(p, 1), true);
  assert.equal(p.published, 4294967295, "2^32 - 1");
  assert.equal(c.hasNew, true);
  assert.equal(val(c), 1);
  assert.deepEqual([c.received, c.lastFrame, c.dropped, c.hasNew, c.torn, c.count, p.free, p.mode],
                   [4294967295, 4294967295, 0, false, 0, 2, 2, "shared"]);
  assert.equal(c.readInto(dst), true);
  assert.equal(dst[0], 1);
  assert.equal(c.received, 4294967295);
  // The next frame wraps FRAMES to 0: the counters start again.
  assert.equal(put(p, 2), true);
  assert.equal(p.published, 0);
  assert.equal(c.read(), null);
  assert.equal(c.readInto(dst), false);
  assert.equal(dst[0], 1, "dst untouched");
  assert.deepEqual([c.received, c.lastFrame, c.hasNew], [4294967295, 4294967295, true],
                   "at FRAMES 0 a read() changes nothing: received never shows 0");
  assert.equal(put(p, 3), true);
  assert.equal(c.hasNew, true);
  assert.equal(val(c), 3);
  assert.deepEqual([p.published, c.received, c.lastFrame, c.dropped, c.hasNew], [1, 1, 1, 1, false]);
});

// ---------------------------------------------------------------------------------------------------------------
// Real threads: a WorkerHandle over node:worker_threads (the shim of test/torture/thread-entry.mjs). The handle
// builds a Blob URL; the shim below keeps the source of each URL and starts a thread that evaluates it. The test
// waits on conditions (until), never on a fixed time. The globals are put back after the last test.
// ---------------------------------------------------------------------------------------------------------------
const ENTRY = fileURLToPath(new URL("./torture/thread-entry.mjs", import.meta.url));
const sources = new Map(), threadErrors = [];
let blobs = 0;
const saved = { Blob: globalThis.Blob, Worker: globalThis.Worker, create: URL.createObjectURL, revoke: URL.revokeObjectURL };
globalThis.Blob = class { constructor(parts) { this.s = parts.join(""); } };
URL.createObjectURL = (b) => { const u = "blob:fs/" + ++blobs; sources.set(u, b.s); return u; };
URL.revokeObjectURL = (u) => { sources.delete(u); };
globalThis.Worker = class {
  constructor(u) {
    this.n = new NodeWorker(ENTRY, { workerData: { source: sources.get(u) } });
    this.n.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
    this.n.on("error", (e) => threadErrors.push(String(e)));
  }
  postMessage(d, t) { this.n.postMessage(d, t); }
  terminate() { return this.n.terminate(); }
};
after(() => {
  globalThis.Blob = saved.Blob; globalThis.Worker = saved.Worker;
  URL.createObjectURL = saved.create; URL.revokeObjectURL = saved.revoke;
});

// The worker side: channels by key k, driven by calls. "mk" builds one (fr: with an onFrame that records),
// "put" produces a frame filled with v, "read" gives [first, last, length] of the current frame or null.
const body = (ctx) => {
  const K = {};
  const got = [];
  ctx.on("mk", (o) => {
    const opts = Object.assign({}, o.o, o.fr ? { onFrame: (v) => { got.push(v[0]); } } : {});
    K[o.k] = ctx.frameChannel(o.l, opts);
    return K[o.k].mode;
  });
  ctx.on("put", (o) => K[o.k].produce((s) => s.fill(o.v)));
  ctx.on("read", (k) => { const v = K[k].read(); return v === null ? null : [v[0], v[v.length - 1], v.length]; });
  ctx.on("st", (k) => ({
    mode: K[k].mode, free: K[k].free, published: K[k].published, count: K[k].count, received: K[k].received
  }));
  ctx.on("got", () => got);
  ctx.on("dis", (k) => { K[k].dispose(); return 1; });
};
// A call with no answer rejects after 30 s, so that `finally` ends the thread: without it a worker that died or spins
// keeps this file running for ever. A hang guard, not a timing gate; so is the one of until().
const ask = (h, t, d) => h.call(t, d, { timeout: 30000 });
// Poll f until it is truthy; give up (false) after ms.
const until = async (f, ms = 5000) => {
  const t0 = Date.now();
  for (;;) {
    const r = await f();
    if (r) return r;
    if (Date.now() - t0 > ms) return false;
    await new Promise((r2) => setImmediate(r2));
  }
};
// [layout, expected length of the view of one frame]: 5 for {bytes: 5}; 6 floats for stride 3 x capacity 2.
const LS = [[{ bytes: 5 }, 5], [{ stride: 3, capacity: 2 }, 6]];
for (const [l, len] of LS) for (const [pc, cc] of [[2, 2], [3, 2], [2, 64]]) {
  const tag = JSON.stringify(l) + " producer count " + pc + " consumer count " + cc;

  test("W8-G-6. main auto producer -> worker transfer consumer, terminate() + spawn() in the middle with " +
       "frames in flight: " + tag, async () => {
    const h = defineWorker(body).spawn();
    try {
      const p = h.frameChannel(l, { role: "producer", count: pc });
      p.produce((s) => s.fill(7));
      const mk = { k: 1, l, o: { role: "consumer", mode: "transfer", count: cc }, fr: 1 };
      await ask(h, "mk", mk);
      assert.deepEqual(await until(() => ask(h, "read", 1)), [7, 7, len], "the only frame arrives");
      assert.equal(p.mode, "transfer");
      for (let v = 8; v < 28; v++) {
        assert.ok(await until(() => p.produce((s) => s.fill(v)), 3000), "frame " + v + " accepted");
        assert.ok(await until(async () => { const r = await ask(h, "read", 1); return r && r[0] === v; }), "frame " + v);
      }
      // 7 (resent) and 8..27: 21 frames, each once.
      const g = await ask(h, "got");
      assert.deepEqual(g, Array.from({ length: 21 }, (_, i) => 7 + i), "onFrame once per ring frame");
      // Frames in flight, then the worker dies and a new one takes its place.
      for (let i = 0; i < pc + 2; i++) p.produce((s) => s.fill(90 + i));
      h.terminate();
      h.spawn();
      await ask(h, "mk", mk);
      assert.ok(await until(() => p.free >= pc - 1), "buffers replaced: free " + p.free + " of " + pc);
      for (let v = 110; v < 130; v++) {
        assert.ok(await until(() => p.produce((s) => s.fill(v)), 3000),
                  "frame " + v + " accepted after the respawn, free " + p.free);
        assert.ok(await until(async () => { const r = await ask(h, "read", 1); return r && r[0] === v && r[2] === len; }),
                  "frame " + v + " after the respawn");
      }
      assert.equal(p.mode, "transfer");
      assert.ok(p.free <= pc, "free " + p.free);
      assert.equal(threadErrors.length, 0, threadErrors[0]);
    } finally { h.destroy(); }
  });

  test("W8-G-7. worker auto producer -> main transfer consumer, terminate() + spawn() in the middle: " + tag,
       async () => {
    const h = defineWorker(body).spawn();
    try {
      const got = [];
      const c = h.frameChannel(l, { role: "consumer", mode: "transfer", count: cc, onFrame: (v) => got.push(v[0]) });
      const mk = { k: 1, l, o: { role: "producer", count: pc } };
      for (const base of [10, 200]) {
        const g0 = got.length;
        await ask(h, "mk", mk);
        await ask(h, "put", { k: 1, v: base });
        assert.ok(await until(() => c.read() && c.read()[0] === base), base + " first frame");
        assert.equal(c.read().length, len);
        for (let v = base + 1; v < base + 20; v++) {
          assert.ok(await until(() => ask(h, "put", { k: 1, v })), "frame " + v + " accepted");
          assert.ok(await until(() => c.read()[0] === v), "frame " + v);
        }
        assert.deepEqual(got.slice(g0), Array.from({ length: 20 }, (_, i) => base + i), "onFrame once per frame");
        const s = await ask(h, "st", 1);
        assert.equal(s.mode, "transfer");
        assert.equal(s.published, 20);
        // At rest the consumer holds one buffer. After the respawn one more is free: the kept consumer gives the
        // old worker's buffer to the new one (README, Memory).
        assert.equal(s.free, base === 10 ? pc - 1 : pc, "free at rest");
        if (base === 10) { h.terminate(); h.spawn(); }
      }
      assert.equal(h._raw.size, 1, "one raw listener while the consumer lives");
      c.dispose();
      assert.equal(h._raw.size, 0);
      assert.equal(threadErrors.length, 0, threadErrors[0]);
    } finally { h.destroy(); }
  });
}

test("W8-G-8. a kept AUTO consumer on main: shared, then a worker that builds a ring producer (follow), then one " +
     "that builds an auto producer; and a strict producer refused by the worker", async () => {
  const l = { bytes: 5 }, h = defineWorker(body).spawn();
  try {
    const c = h.frameChannel(l, { role: "consumer", count: 2 });
    await ask(h, "mk", { k: 1, l, o: { role: "producer", count: 3 } });
    await ask(h, "put", { k: 1, v: 1 });
    assert.ok(await until(() => c.read() && c.read()[0] === 1));
    assert.equal(c.mode, "shared");
    assert.equal(c.count, 3, "the producer's count");
    // A new worker builds a ring producer: the consumer follows it.
    h.terminate(); h.spawn();
    await ask(h, "mk", { k: 1, l, o: { role: "producer", mode: "transfer" } });
    for (let v = 20; v < 40; v++) {
      assert.ok(await until(() => ask(h, "put", { k: 1, v })), "ring frame " + v + " accepted");
      assert.ok(await until(() => c.read()[0] === v), "ring frame " + v);
    }
    assert.equal(c.mode, "transfer");
    // Then a worker with an auto producer: back to shared memory.
    h.terminate(); h.spawn();
    await ask(h, "mk", { k: 1, l, o: { role: "producer" } });
    for (let v = 60; v < 80; v++) {
      await ask(h, "put", { k: 1, v });
      assert.ok(await until(() => c.read()[0] === v), "shared frame " + v);
    }
    assert.equal(c.mode, "shared");
    // The other way round: a strict shared producer on main, refused by a transfer consumer in the worker.
    const p = h.frameChannel({ bytes: 9 }, { role: "producer", mode: "shared" });
    assert.equal(p.produce((s) => s.fill(1)), true, "before anyone refused");
    await ask(h, "mk", { k: 2, l: { bytes: 9 }, o: { role: "consumer", mode: "transfer" } });
    assert.ok(await until(() => p.produce((s) => s.fill(2)) === false), "refused");
    h.terminate(); h.spawn();
    await ask(h, "mk", { k: 2, l: { bytes: 9 }, o: { role: "consumer" } });
    assert.ok(await until(() => p.produce((s) => s.fill(3))), "taken by the next worker");
    assert.ok(await until(async () => { const r = await ask(h, "read", 2); return r && r[0] === 3; }));
    assert.equal(threadErrors.length, 0, threadErrors[0]);
  } finally { h.destroy(); }
});

// ---------------------------------------------------------------------------------------------------------------
// The two rules that mutants 08 and 32 of the lane's review survived. The messages are posted by hand, as U2-f9 of
// test/Worker.test.js does. Header words (Int32): 0 and 1 are the layout, 2 is FRAMES, 3 is LIFE (bit 1 ENDED,
// bit 2 TAKEN, bit 8 refused); a mark is {sab: null, mark, byteLength}; its answer is a hello that carries data.
// ---------------------------------------------------------------------------------------------------------------
test("W8-G-9. a hello WITH data is an answer to a mark, not a new consumer: the shared producer posts no offer " +
     "and a refusal bit does not switch it", () => {
  const { a, b, pump } = fifo();
  let lane = null;
  b.on("lw:fc:sab", (m) => { if (m && m.sab && !lane) lane = new Int32Array(m.sab, 0, 4); });
  const p = P(a, L, "auto", 2);
  pump();
  assert.ok(lane !== null, "the offer reached the bus");
  assert.equal(p.mode, "shared");
  const offers = () => a.posted.filter((t) => t === "lw:fc:sab").length;
  const before = offers();                        // 1: the offer made at construction

  // (a) An answer arrives: nobody asked for an offer, so none is posted. A plain hello (null) does ask: the control.
  b.post("lw:fc:hello", { mark: 1, held: 0, byteLength: 16 });
  pump();
  assert.equal(offers(), before, "an answer is not a hello: no new offer");
  b.post("lw:fc:hello", null);
  pump();
  assert.equal(offers(), before + 1, "control: a plain hello gets the offer again");

  // (b) A consumer has refused the memory (bit 8 set by hand): an answer does not move the auto producer to the ring.
  Atomics.or(lane, 3, 8);
  b.post("lw:fc:hello", { mark: 2, held: 0, byteLength: 16 });
  pump();
  assert.equal(p.mode, "shared", "an answer does not switch the producer");
  b.post("lw:fc:hello", null);                    // control: a real hello with the bit set does switch it
  pump();
  assert.equal(p.mode, "transfer", "control: a plain hello with the refusal bit switches");
});

test("W8-G-10. a consumer answers a mark of its own size only: a mark of another byteLength gets no hello", () => {
  const { a, b, pump } = fifo();
  const c = C(b, L, "transfer", 2);
  pump();
  const hellos = () => b.posted.filter((t) => t === "lw:fc:hello").length;
  const before = hellos();                        // 1: the consumer's own hello at construction
  assert.equal(before, 1);

  // A mark for a layout of 999 bytes (ours is 16): not ours, so no answer.
  a.post("lw:fc:sab", { sab: null, mark: 7, byteLength: 999 });
  pump();
  assert.equal(hellos(), before, "a mark of another size was answered");

  // Control, same mark and the right size: one answer, carrying the mark and our size, nothing held.
  let answer = null;
  a.on("lw:fc:hello", (d) => { if (d) answer = d; });
  a.post("lw:fc:sab", { sab: null, mark: 8, byteLength: 16 });   // delivered to b; b's answer goes to a
  pump();
  assert.equal(hellos(), before + 1, "control: a mark of our size is answered once");
  assert.deepEqual(answer, { mark: 8, held: 0, byteLength: 16 });
  void c;
});

// ---------------------------------------------------------------------------------------------------------------
// W9-E: the four frameChannel findings of the wave 8 audit (LEDGER.md F25 to F28). W9-E-2 is a control: it passed before
// the fix too.
// ---------------------------------------------------------------------------------------------------------------
// A producer on the ring and a consumer that counts what arrives: a "transfer" one, or an "auto" one that was refused.
const onTheRing = (mk, mode) => {
  const B = mk(), got = [];
  const c = C(B.b, L, "transfer", 2, { onFrame: (v) => got.push(v[0]) });
  const p = P(B.a, L, mode, 2);
  B.pump();
  assert.equal(p.mode, "transfer");
  return { ...B, p, c, got };
};

test("W9-E-1. ring producer, dispose() inside fill(): produce() is false, nothing is sent, no buffer is kept; a throw " +
     "without dispose() keeps the buffer", () => {
  // dispose() gives up the pool (free 0) and nothing leaves after it. A throw alone is a frame not made: free stays 2.
  for (const [n, mk] of BUS) for (const mode of ["transfer", "auto"]) {
    const tag = n + " " + mode;
    {
      const { a, p, got, pump } = onTheRing(mk, mode);
      assert.equal(p.produce((v) => { p.dispose(); v.fill(7); }), false, tag);
      pump();
      assert.deepEqual([a.sent, got.length, p.free], [0, 0, 0], tag + " sent, arrived, free");
      if (mode === "auto") assert.equal(p.published, 0, tag);
      assert.equal(p.produce(() => assert.fail("fill() called after dispose()")), false, tag);
    }
    {
      const { a, p, got, pump } = onTheRing(mk, mode);
      assert.throws(() => p.produce(() => { throw new Error("user"); }), /^Error: user$/, tag);
      assert.deepEqual([a.sent, p.free], [0, 2], tag + " throw alone: the buffer is kept");
      assert.equal(put(p, 8), true, tag);
      pump();
      assert.deepEqual(got, [8], tag);
    }
  }
});

test("W9-E-1b. ring producer, dispose() inside fill() and then a throw: the error comes out, nothing is sent, no " +
     "buffer is kept", () => {
  // As W9-E-1: dispose() has given up the pool (free 0), and the catch of produce() puts nothing back into it.
  for (const [n, mk] of BUS) for (const mode of ["transfer", "auto"]) {
    const tag = n + " " + mode, { a, p, got, pump } = onTheRing(mk, mode);
    assert.throws(() => p.produce(() => { p.dispose(); throw new Error("user"); }), /^Error: user$/, tag);
    pump();
    assert.deepEqual([a.sent, got.length, p.free], [0, 0, 0], tag + " throw: sent, arrived, free");
  }
});

test("W9-E-2. shared producer whose fill() loses the memory to a transfer consumer and disposes, in both orders: " +
     "produce() is false and the frame is not sent", () => {
  // Not a finding: the copy to the ring starts with a new produce(), which reads `disposed` first. Frame 1 is sent again
  // by the switch itself (one send); with dispose() first there is no switch and no send.
  for (const [n, mk] of BUS) for (const before of [0, 1]) for (const first of ["lose", "dispose"]) {
    const tag = [n, before, first].join(" ");
    const { a, b, pump } = mk(), got = [], p = P(a, L, "auto", 2);
    pump();
    if (before) put(p, 1);
    const lose = () => { C(b, L, "transfer", 2, { onFrame: (v) => got.push(v[0]) }); pump(); };
    const r = p.produce((v) => {
      if (first === "dispose") p.dispose();
      lose();
      if (first === "lose") { assert.equal(p.mode, "transfer", tag); p.dispose(); }
      v.fill(2);
    });
    pump();
    assert.equal(r, false, tag);
    assert.deepEqual(got, before && first === "lose" ? [1] : [], tag);
    assert.equal(a.sent, got.length, tag);
    assert.equal(p.published, 0, tag);
  }
});

test("W9-E-3. two consumers, the onFrame of the first throws: readInto() of the second is false and dst is " +
     "untouched, read() is an empty view, the next frame reaches both", () => {
  // At frame 2 the first consumer sends buffer 1 back (detached for both) and throws, which ends the delivery: the second
  // still holds buffer 1. An empty view from read() is the limit README names.
  for (const [n, mk] of BUS) for (const readFirst of [false, true]) {
    const tag = n + " frame 1 read " + readFirst;
    const { a, b, pump } = mk(), got = [], dst = new Float32Array(4).fill(-1);
    C(b, L, "transfer", 2, { onFrame: (v) => { got.push(v[0]); if (v[0] === 2) throw new Error("user"); } });
    const c = C(b, L, "transfer", 2), p = P(a, L, "transfer", 3);
    pump();
    put(p, 1); pump();
    if (readFirst) assert.equal(val(c), 1, tag);
    assert.throws(() => { put(p, 2); pump(); }, /^Error: user$/, tag);
    pump();
    assert.equal(c.readInto(dst), false, tag);
    assert.deepEqual([...dst], [-1, -1, -1, -1], tag + " dst");
    assert.equal(put(p, 3), true, tag);
    pump();
    assert.equal(c.readInto(dst), true, tag);
    assert.deepEqual([...dst], [3, 3, 3, 3], tag);
    assert.deepEqual(got, [1, 2, 3], tag);
    assert.equal(c.dropped, readFirst ? 0 : 1, tag + " frame 1, never read");
    // Again, for read(): frame 2 once more, so buffer 3 is detached under the second consumer.
    assert.throws(() => { put(p, 2); pump(); }, /^Error: user$/, tag);
    pump();
    assert.equal(c.read().length, 0, tag + " pinned limit");
  }
});

// Lags in frames, on both sides of 2^31 and up to the last one that 32 bits can tell from 0. FRAMES is set through the
// offered memory. The two starts (5, and 2^32 - 3) put the 32-bit wrap inside the lag or not; FRAMES is never 0 here.
const LAGS = [1, 2, 2 ** 31 - 1, 2 ** 31, 2 ** 31 + 2, 2 ** 32 - 1];
const lagged = (start, lag) => {
  const S = at32(start);
  S.H[2] = (start + lag) | 0;
  assert.equal(S.p.published, (start + lag + 2 ** 32) % 2 ** 32);
  return S;
};

test("W9-E-4. dropped after a lag of 1 to 2^32 - 1 frames, read() and readInto(): lag - 1, and 0 more when " +
     "everything is read", () => {
  // The consumer reads the newest frame, so it missed the lag - 1 before it.
  const dst = new Float32Array(4);
  for (const how of ["read", "readInto"]) for (const start of [5, -3]) for (const lag of LAGS) {
    const { c } = lagged(start, lag), tag = [how, start, lag].join(" ");
    const get = () => (how === "read" ? c.read() !== null : c.readInto(dst));
    assert.equal(get(), true, tag);
    assert.equal(c.dropped, lag - 1, tag);
    assert.equal(get(), true, tag);
    assert.equal(c.dropped, lag - 1, tag + " read again");
  }
});

test("W9-E-5. dropped over a move after a lag of 1 to 2^32 - 1 frames: to other shared memory and to a ring takes in " +
     "the whole lag, to the ring of the same producer all but the frame sent again; 0 when all was read", () => {
  const moves = {
    // The producer ends, another one offers its memory: all `lag` frames are lost.
    shared: ({ a, p, pump }) => { p.dispose(); pump(); P(a, L, "auto", 2); pump(); return 0; },
    // The producer ends, a ring producer sends.
    ring: ({ a, p, pump }) => { p.dispose(); pump(); put(P(a, L, "transfer", 2), 9); pump(); return 0; },
    // A transfer consumer joins: the producer goes to the ring and sends its newest frame again, so that one is not lost.
    resent: ({ b, pump }) => { C(b, L, "transfer", 2); pump(); return 1; }
  };
  for (const to of Object.keys(moves)) for (const start of [5, -3]) for (const lag of LAGS) for (const all of [false, true]) {
    const S = lagged(start, lag), { c, H } = S, tag = [to, start, lag, all ? "all read" : "unread"].join(" ");
    if (all) c.read();
    const again = moves[to](S);
    assert.equal(c.mode, to === "shared" ? "shared" : "transfer", tag);
    assert.equal(H[3] & 17, again ? 17 : 1, tag + " ENDED, RESENT");
    assert.equal(c.dropped, all ? lag - 1 : lag - again, tag);
  }
});

// One cell of W9-E-6 / -6b: FRAMES is `start` at the consumer's attach, `frames` are produced, then a transfer consumer
// joins and `again` frames are sent again. -4 is 2^32 - 4: four frames later FRAMES is 0.
const resent = (start, frames, again) => {
  const { a, b, p, c, H, pump } = at32(start | 0), tag = [start, frames].join(" + ");
  for (let i = 1; i <= frames; i++) put(p, i);
  const t = C(b, L, "transfer", 2);
  pump();
  assert.equal(p.mode, "transfer", tag);
  assert.equal(H[3] & 17, again ? 17 : 1, tag + " ENDED, RESENT");
  assert.deepEqual([a.sent, t.received], [again, again], tag);
  // The next frame moves the consumer that stayed, if the resent one has not: what it never got is lost.
  put(p, 50); pump();
  assert.equal(val(c), 50, tag);
  assert.equal(c.dropped, frames, tag + " every frame before 50 is lost unread, sent again or not");
};

test("W9-E-6. RESENT is set only when the newest frame is sent again: not by a producer that never published", () => {
  for (const [start, frames, again] of [[0, 0, 0], [0, 1, 1], [2 ** 31 - 1, 1, 1], [-4, 3, 1]]) resent(start, frames, again);
});

test("W9-E-6b. at exactly 2^32 frames nothing is sent again and RESENT is not set: dropped counts all 4 frames " +
     "before the next one (pinned limit)", () => {
  resent(-4, 4, 0);
});

test("W9-E-7. a ring frame never read is dropped at the move to shared memory: counted once; one that was read or " +
     "given to onFrame is not", () => {
  // [ring frames, read the last one, onFrame, dropped]: each frame is lost unless it was read or given to onFrame.
  for (const [n, mk] of BUS) for (const [frames, read, on, want] of
    [[0, 0, 0, 0], [1, 0, 0, 1], [1, 1, 0, 0], [1, 0, 1, 0], [2, 0, 0, 2], [2, 1, 0, 1], [2, 0, 1, 0]]) {
    const tag = [n, frames, read, on].join(" ");
    const { a, b, pump } = mk();
    const c = C(b, L, "auto", 2, on ? { onFrame() {} } : {}), p1 = P(a, L, "transfer", 3);
    pump();
    for (let i = 1; i <= frames; i++) { assert.equal(put(p1, i), true, tag); pump(); }
    if (read) assert.equal(val(c), frames, tag);
    p1.dispose();
    const p2 = P(a, L, "auto", 2);
    pump();
    assert.equal(c.mode, "shared", tag);
    assert.equal(c.dropped, want, tag);
    // The same memory offered again (a plain hello asks for it), then the next producer's: nothing was unread.
    b.post("lw:fc:hello", null); pump();
    assert.equal(c.dropped, want, tag + " offered again");
    put(p2, 5);
    assert.equal(val(c), 5, tag);
    p2.dispose(); pump();
    P(a, L, "auto", 2); pump();
    assert.equal(c.dropped, want, tag + " next producer");
  }
  // The unread frame is also detached: the first of two consumers throws at frame 2, after it has sent frame 1's buffer
  // back and before the second one is called. The second one never read frame 1 and never got frame 2: at the move it
  // drops the one frame it holds, 1 (0 if it had read frame 1). The first got both frames in onFrame: 0.
  for (const [n, mk] of BUS) for (const readFirst of [false, true]) {
    const tag = n + " detached, frame 1 read " + readFirst;
    const { a, b, pump } = mk(), dst = new Float32Array(4).fill(-1);
    const c1 = C(b, L, "auto", 2, { onFrame: (v) => { if (v[0] === 2) throw new Error("user"); } });
    const c = C(b, L, "auto", 2), p1 = P(a, L, "transfer", 4);
    pump();
    assert.equal(put(p1, 1), true, tag); pump();
    if (readFirst) assert.equal(val(c), 1, tag);
    assert.throws(() => { put(p1, 2); pump(); }, /^Error: user$/, tag);
    pump();
    // Without these the frame may still be there to read, and the scene would prove nothing.
    assert.equal(c.mode, "transfer", tag);
    assert.equal(c.hasNew, false, tag + " detached: hasNew");
    assert.equal(c.readInto(dst), false, tag + " detached: readInto");
    // No read() here: it gives the empty view and marks the frame as read, which would leave nothing to drop.
    assert.equal(c.dropped, 0, tag + " before the move");
    p1.dispose();
    P(a, L, "auto", 2);
    pump();
    assert.equal(c.mode, "shared", tag);
    assert.equal(c.dropped, readFirst ? 0 : 1, tag + " dropped at the move");
    assert.equal(c1.dropped, 0, tag + " the consumer that threw");
  }
});

test("W9-E-8. the held frame of a consumer was sent back by one whose onFrame threw: hasNew is false, so a " +
     "while (hasNew) loop ends; the lost frame counts in dropped at the next one if it was unread", () => {
  // Frame 1 is held by the second consumer when the first throws at frame 2 (see W9-E-3): nothing is left to read.
  // Unread, frame 1 is lost: dropped 1 when frame 3 takes its place. Read before, it is not: 0.
  for (const [n, mk] of BUS) for (const readFirst of [false, true]) {
    const tag = n + " frame 1 read " + readFirst;
    const { a, b, pump } = mk(), dst = new Float32Array(4);
    C(b, L, "transfer", 2, { onFrame: (v) => { if (v[0] === 2) throw new Error("user"); } });
    const c = C(b, L, "transfer", 2), p = P(a, L, "transfer", 3);
    // The bound stops a loop that would never end: a frame arrives by a message, so never inside the loop.
    const drain = () => { let turns = 0; while (c.hasNew && turns < 100) { c.readInto(dst); turns++; } return turns; };
    pump();
    put(p, 1); pump();
    assert.equal(c.hasNew, true, tag + " frame 1");
    if (readFirst) assert.equal(drain(), 1, tag);
    assert.throws(() => { put(p, 2); pump(); }, /^Error: user$/, tag);
    pump();
    assert.equal(c.hasNew, false, tag);
    assert.equal(drain(), 0, tag + " turns");
    assert.equal(c.dropped, 0, tag + " before frame 3");
    assert.equal(put(p, 3), true, tag);
    pump();
    assert.equal(c.hasNew, true, tag + " frame 3");
    assert.equal(drain(), 1, tag + " frame 3");
    assert.deepEqual([...dst], [3, 3, 3, 3], tag);
    assert.equal(c.dropped, readFirst ? 0 : 1, tag + " after frame 3");
  }
});

// W10-T-1 and -2 (wave 9 gap X2c): the USER sends away the buffer of the held frame. The buffer is gone, so there is
// nothing new and nothing to copy; read() gives the frame's view, now empty, and that marks it read. A frame lost unread
// counts in dropped at the next one (take() and read()).
const sendAway = (buf) => { structuredClone(buf, { transfer: [buf] }); };
const gone = (c, tag) => {
  const dst = new Float32Array(4).fill(-1);
  assert.equal(c.hasNew, false, tag + " hasNew");
  assert.equal(c.readInto(dst), false, tag + " readInto");
  assert.deepEqual([...dst], [-1, -1, -1, -1], tag + " dst");
};
const nextFrame = (p, c, pump, want, tag) => {
  const dst = new Float32Array(4);
  assert.equal(put(p, 2), true, tag);
  pump();
  assert.equal(c.hasNew, true, tag + " next frame");
  assert.equal(c.readInto(dst), true, tag);
  assert.deepEqual([...dst], [2, 2, 2, 2], tag);
  assert.equal(c.dropped, want, tag + " dropped");
};

test("W10-T-1. the user transfers the buffer of a frame never read: hasNew false, readInto() false, dropped 1 at the " +
     "next frame, 0 if read() took the empty view first", () => {
  for (const [n, mk] of BUS) for (const asked of [true, false]) {
    const tag = n + " read() of the empty view " + asked;
    const { a, b, pump } = mk(), c = C(b, L, "transfer", 2), p = P(a, L, "transfer", 2);
    // A raw listener of the test's own, after the consumer's: it takes the first frame's buffer.
    const off = b.onRaw((ab) => { off(); sendAway(ab); });
    pump(); put(p, 1); pump();
    gone(c, tag);
    if (asked) assert.equal(c.read().length, 0, tag + " empty view");
    assert.equal(c.dropped, 0, tag + " before the next frame");
    nextFrame(p, c, pump, asked ? 0 : 1, tag);
  }
});

test("W10-T-2. the user transfers the buffer of a frame it has read: hasNew false, readInto() false, read() an empty " +
     "view, the next frame as usual, dropped 0", () => {
  for (const [n, mk] of BUS) {
    const { a, b, pump } = mk(), c = C(b, L, "transfer", 2), p = P(a, L, "transfer", 2);
    pump(); put(p, 1); pump();
    const v = c.read();
    assert.equal(v[0], 1, n);
    sendAway(v.buffer);
    gone(c, n);
    assert.equal(c.read().length, 0, n + " empty view");
    nextFrame(p, c, pump, 0, n);
  }
});

// Verify case V120 (audit finding FB-3), README "Do not transfer a frame's buffer yourself". The consumer sends a buffer
// back only when the next frame arrives, and never one that was sent away. So of `count` buffers count - gone go round:
// 2 or more go on for ever; 1 is delivered once, stays held, and the producer has none; 0 ends at the last one. Both of
// the last two give `count` frames.
test("W10-T-3. buffers sent away by the user, count 2 to 4: up to count - 2 of them change nothing; with count - 1 one " +
     "more frame arrives, with all of them none, and then produce() is false for good", () => {
  for (const [n, mk] of BUS) for (const how of ["onFrame", "after read()"]) for (const count of [2, 3, 4])
    for (let lose = 0; lose <= count; lose++) {
      const tag = [n, how, count, "sent away " + lose].join(" ");
      let left = lose;
      const away = (v) => { if (left > 0 && v.length) { left--; sendAway(v.buffer); } };
      const { a, b, pump } = mk(), c = C(b, L, "transfer", count, how === "onFrame" ? { onFrame: away } : {});
      const p = P(a, L, "transfer", count);
      let results = "";
      pump();
      for (let i = 1; i <= 20; i++) {
        results += put(p, i) ? "1" : "0";
        pump();
        if (how !== "onFrame") away(c.read());
      }
      const frames = lose <= count - 2 ? 20 : count;
      assert.equal(results, "1".repeat(frames) + "0".repeat(20 - frames), tag + " produce()");
      assert.deepEqual([c.received, left], [frames, 0], tag + " arrived, still to send away");
    }
});
