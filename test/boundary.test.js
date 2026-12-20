// test/boundary.test.js -- 11 boundary cases of wave 8 lane A that neither the tests nor the reviewers ran
// (QA pass of .handoff/lanes-w8/A/qa/boundary.test.mjs, moved here one statement per line; no assertion
// weakened or dropped). They import ../Worker.js directly.
// Oracles: the frames and records SENT, counted here, not any number the engine reports about itself.
// "(new)" = fails on 9ee37b9a (1.5.0) and passes on a91fa9d2; "(guard)" = passes on both.
// The bus below throws where the real transport throws: a buffer that was already transferred (detached)
// and is sent again gives a DataCloneError from structuredClone (LEDGER D34).

import { test } from "node:test";
import assert from "node:assert/strict";

const { frameChannel, defineWorker } = await import("../Worker.js");

// A two-ended FIFO bus with real transfer. Errors thrown by a listener other than "user" are counted in
// st.thr (and the last message kept in st.msg), so a DataCloneError cannot go unseen. st.typed counts post()s.
function makeBus() {
  const st = { thr: 0, msg: "", typed: 0 };
  const mk = () => ({
    r: new Set(),
    m: new Map(),
    q: [],
    o: null,
    onRaw(fn) {
      this.r.add(fn);
      return () => this.r.delete(fn);
    },
    on(t, fn) {
      let s = this.m.get(t);
      if (!s) this.m.set(t, s = new Set());
      s.add(fn);
      return () => s.delete(fn);
    },
    send(b) {
      const ab = b instanceof ArrayBuffer ? b : b.buffer;
      this.o.q.push({ raw: structuredClone(ab, { transfer: [ab] }) });
    },
    post(t, d) {
      st.typed++;
      this.o.q.push({ t, d: structuredClone(d) });
    },
    step() {
      const x = this.q.shift();
      if (!x) return false;
      for (const fn of [...(x.raw ? this.r : this.m.get(x.t) || [])]) {
        try {
          fn(x.raw || x.d);
        } catch (e) {
          if (e.message !== "user") {
            st.thr++;
            st.msg = e.message;
          }
        }
      }
      return true;
    }
  });
  const a = mk();
  const b = mk();
  a.o = b;
  b.o = a;
  return {
    a, b, st,
    pump() {
      let n = 0;
      while (a.step() | b.step()) {
        if (++n > 2000) throw new Error("flood");
      }
      return n;
    }
  };
}
const ring = (role, count, x) => ({ role, mode: "transfer", count, ...x });
// produce() filled with v; "T" when it threw
function put(p, v) {
  try {
    return p.produce((s) => s.fill(v));
  } catch {
    return "T";
  }
}
// the first element of the frame read(), null when none, "detached" when the buffer was moved away
function val(c) {
  const v = c.read();
  return v === null ? null : v.length ? v[0] : "detached";
}
// Oracle: n frames in a row are all accepted (n sent), the last one read is 100 + n, and the bus saw no throw.
function tail(B, p, c, n = 20) {
  let ok = 0;
  let last = null;
  for (let i = 1; i <= n; i++) {
    if (put(p, 100 + i) === true) ok++;
    B.pump();
    last = val(c);
  }
  assert.deepEqual([ok, last, B.st.thr], [n, 100 + n, 0], "frames sent, last read, throws (" + B.st.msg + ")");
}

test("QA-1 (new) 8 consumers alive at once, disposed in 200 drawn orders with frames between: the survivor goes on, the pool is whole, at most 1 + live consumers hellos a dispose()", () => {
  // Seeded 31-bit generator (Park-Miller): the draws are the same on every engine.
  let x = 7;
  const rnd = (n) => {
    x = (Math.imul(x, 48271) >>> 0) % 2147483647;
    return x % n;
  };
  for (let r = 0; r < 200; r++) {
    const B = makeBus();
    const count = 2 + r % 3;
    const p = frameChannel(B.a, { bytes: 4 }, ring("producer", count));
    const C = [];
    for (let i = 0; i < 8; i++) {
      C.push(frameChannel(B.b, { bytes: 4 }, ring("consumer", count)));
      if (rnd(2)) put(p, 1);
      if (rnd(2)) B.pump();
    }
    B.pump();
    while (C.length > 1) {
      if (rnd(3)) {
        put(p, 2);
        B.pump();
        for (const c of C) assert.equal(val(c), 2);
      }
      const n0 = B.st.typed;
      C.splice(rnd(C.length), 1)[0].dispose();
      B.pump();
      assert.ok(B.st.typed - n0 <= 2 + C.length, "typed messages " + (B.st.typed - n0));
      assert.ok(p.free <= count);
    }
    tail(B, p, C[0]);
    assert.equal(p.free, count - 1, "free");
  }
});

test("QA-2 (new) the smallest frame, { bytes: 1 }, and count 2, 3, 2^16 - 1 in the overlap", () => {
  for (const count of [2, 3, 65535]) {
    const B = makeBus();
    const p = frameChannel(B.a, { bytes: 1 }, ring("producer", count));
    const c1 = frameChannel(B.b, { bytes: 1 }, ring("consumer", count));
    const c2 = frameChannel(B.b, { bytes: 1 }, ring("consumer", count));
    B.pump();
    for (let i = 1; i <= 4; i++) {
      assert.equal(put(p, i), true);
      B.pump();
      assert.equal(val(c1), i);
      assert.equal(val(c2), i);
    }
    c1.dispose();
    B.pump();
    tail(B, p, c2);
    assert.equal(p.free, count - 1);
  }
});

test("QA-3 (guard) N - 1, N, N + 1 frames on the way at the dispose() of the old one", () => {
  for (const count of [2, 3, 4]) {
    for (const k of [count - 1, count, count + 1]) {
      for (const who of [0, 1]) {
        const B = makeBus();
        const p = frameChannel(B.a, 1, ring("producer", count, { capacity: 1 }));
        const C = [0, 1].map(() => frameChannel(B.b, 1, ring("consumer", count, { capacity: 1 })));
        B.pump();
        put(p, 1);
        B.pump();
        C.forEach(val);
        let sent = 0;
        for (let i = 0; i < k; i++) {
          if (put(p, 10 + i) === true) sent++;
        }
        // Oracle: a ring of `count` buffers holds count - 1 frames in flight, never more.
        assert.equal(sent, Math.min(k, count - 1));
        C[who].dispose();
        B.pump();
        tail(B, p, C[1 - who]);
        assert.equal(p.free, count - 1, count + "/" + k);
      }
    }
  }
});

test("QA-4 (new) the first consumer's onFrame transfers every buffer away, the second never gets one; after the first one's dispose() the channel runs", () => {
  const B = makeBus();
  const p = frameChannel(B.a, 1, ring("producer", 2, { capacity: 1 }));
  const c1 = frameChannel(B.b, 1, ring("consumer", 2, {
    capacity: 1,
    onFrame: (v, ab) => structuredClone(ab, { transfer: [ab] })
  }));
  const c2 = frameChannel(B.b, 1, ring("consumer", 2, { capacity: 1 }));
  B.pump();
  const r = [];
  for (let i = 1; i <= 4; i++) {
    r.push(put(p, i));
    B.pump();
  }
  // Oracle: 2 buffers, both taken by c1's onFrame and never returned: 2 frames go out, then false.
  assert.deepEqual(r, [true, true, false, false]);
  assert.equal(B.st.thr, 0, B.st.msg);
  assert.equal(c2.received, 0);
  c1.dispose();
  B.pump();
  assert.equal(p.free, 2);
  tail(B, p, c2);
});

test("QA-5 (guard) dispose() of the old consumer inside fill(), and a second dispose() there", () => {
  for (const count of [2, 3]) {
    const B = makeBus();
    const p = frameChannel(B.a, 1, ring("producer", count, { capacity: 1 }));
    const c1 = frameChannel(B.b, 1, ring("consumer", count, { capacity: 1 }));
    const c2 = frameChannel(B.b, 1, ring("consumer", count, { capacity: 1 }));
    B.pump();
    put(p, 1);
    B.pump();
    const accepted = p.produce((s) => {
      c1.dispose();
      c1.dispose();
      s.fill(2);
    });
    assert.equal(accepted, true);
    B.pump();
    assert.equal(val(c2), 2);
    tail(B, p, c2);
    assert.equal(p.free, count - 1);
  }
});

// --- a mock Worker for the handle: records what is posted, starts nothing
globalThis.crossOriginIsolated = true;
let made = 0;
let last = null;
globalThis.Worker = class {
  constructor() {
    made++;
    last = this;
    this.sent = [];
  }
  postMessage(m) { this.sent.push(m); }
  terminate() {}
};
globalThis.Blob = class {};
URL.createObjectURL = () => "blob:x";
URL.revokeObjectURL = () => {};
const handle = () => defineWorker(() => {}).spawn();

test("QA-6 (guard) a ring consumer on a handle that holds a frame: dispose() after terminate(), and after destroy(), throws nothing, starts no worker, posts nothing", () => {
  for (const end of ["terminate", "destroy"]) {
    const h = handle();
    const w = last;
    const c = h.frameChannel(1, ring("consumer", 2, { capacity: 1 }));
    w.onmessage({ data: new Float32Array([7]).buffer });
    assert.equal(val(c), 7);
    h[end]();
    const n = made;
    const s = w.sent.length;
    assert.equal(val(c), 7);
    c.dispose();
    c.dispose();
    assert.deepEqual([made - n, w.sent.length - s, h.spawned], [0, 0, false]);
  }
});

test("QA-7 (new) a destroyed handle: 0, -0, NaN, null, undefined, 2^31, 2^53 as the layout, no options, a second destroy(), an object made from the handle, and destroy() inside fill(): always the destroyed message", () => {
  const msg = { message: "lite-worker: handle destroyed; call defineWorker() again" };
  const h = handle();
  const p = h.frameChannel(1, ring("producer", 2, { capacity: 1 }));
  assert.equal(p.produce(() => h.destroy()), true);
  h.destroy();
  for (const l of [0, -0, NaN, null, undefined, 2 ** 31, 2 ** 53, {}]) {
    for (const o of [undefined, null, { role: "consumer", capacity: 1 }]) {
      assert.throws(() => h.frameChannel(l, o), msg);
      assert.throws(() => frameChannel(h, l, o), msg);
    }
  }
  assert.throws(() => frameChannel(Object.create(h), 1, ring("consumer", 2, { capacity: 1 })), msg);
});

test("QA-8 (guard) positions that start at 2^30 - 2, 2^31 - 2 and 2^32 - 2 and cross the wrap: pending 3, terminate(), a late TAIL is not counted, the 3 records come; fixed and slab; terminate() before drain() and inside the first record", () => {
  // Lane layout (Int32 words of the SAB): HEAD 0, TAIL 32, GEN 64, STATE 65, CAP 66, WORDS 67, SLOTS 69,
  // SLOT_BYTES 70, ring from word 96. The test builds the SAB by hand and hands it to the consumer.
  let cells = 0;
  for (const start of [2 ** 30 - 2, 2 ** 31 - 2, 2 ** 32 - 2]) {
    for (const slab of [false, true]) {
      for (const inside of [false, true]) {
        const h = handle();
        const w = last;
        const got = [];
        const L = slab ? { capacity: 4, words: 1, slotWords: 2 } : { capacity: 4, words: 1 };
        const rw = slab ? 2 : 1; // ring words per record: the fixed word and, on a slab lane, the length
        const c = h.mailbox(L, {
          role: "consumer",
          wake: "manual",
          onRecord(v, o, n, m, mo) {
            got.push(slab ? [m[mo], v[o], n] : v[o]);
            if (inside && got.length === 1) {
              h.terminate();
              late();
            }
          }
        });
        const base = 384 + ((4 * rw * 4 + 127) & ~127) + 128;
        const sab = new SharedArrayBuffer(slab ? base + 128 + 128 : base);
        const i = new Int32Array(sab);
        const s0 = start | 0;
        i[64] = 1;
        i[66] = 4;
        i[67] = rw;
        if (slab) {
          i[69] = 4;
          i[70] = 8;
        }
        i[0] = i[32] = s0;
        // a TAIL that arrives after terminate(): it must not be counted
        const late = () => Atomics.store(i, 32, (s0 + 4) | 0);
        w.onmessage({ data: { t: "lw:mb:sab", i: 0, d: { id: 0, gen: 1, sab } } });
        assert.equal(c.attached, true);
        for (let k = 0; k < 3; k++) {
          const q = (s0 + k) & 3;
          i[96 + q * rw] = 10 + k;
          if (slab) {
            i[96 + q * rw + 1] = 1;
            i[base / 4 + q * 2] = 20 + k;
          }
        }
        Atomics.store(i, 32, (s0 + 3) | 0);
        assert.equal(c.pending, 3);
        const all = slab ? [[10, 20, 1], [11, 21, 1], [12, 22, 1]] : [10, 11, 12];
        if (inside) {
          assert.equal(c.drain(), 1);
          assert.equal(c.pending, 2);
          assert.equal(c.drain(), 2);
        } else {
          h.terminate();
          late();
          h.terminate();
          assert.equal(c.pending, 3);
          assert.equal(c.drain(), 3);
        }
        assert.deepEqual(got, all);
        assert.equal(c.drain(), 0);
        assert.equal(c.pending, 0);
        assert.equal(i[65], 1);
        c.dispose();
        assert.equal(c.pending, null);
        cells++;
      }
    }
  }
  assert.equal(cells, 12);
});

test("QA-9 (new) no memory for the second consumer's 384 bytes: the first lane goes on, a taken id still says so, terminate() ends both, the id is free", () => {
  const h = handle();
  const w = last;
  const L = { capacity: 4, words: 1 };
  const mk = (id) => h.mailbox(L, { role: "consumer", id, onRecord() {} });
  const a = mk(0);
  const real = Int32Array;
  const n0 = w.sent.length;
  const listeners = () => [...h._h].reduce((n, [, s]) => n + s.size, 0);
  const l0 = listeners();
  // A consumer that can share allocates a 96-word Int32Array (its copy of the positions, LEDGER F20) when it is built:
  // make that allocation fail.
  globalThis.Int32Array = new Proxy(real, {
    construct(T, x) {
      if (x[0] === 96) throw new RangeError("no memory");
      return Reflect.construct(T, x);
    }
  });
  try {
    assert.throws(() => mk(1), RangeError);
    assert.throws(() => mk(0), /already live/);
    assert.equal(h.__lwMb.consumer.size, 1);
    assert.equal(w.sent.length, n0);
    assert.equal(listeners(), l0);
    h.mailbox(L, { role: "consumer", id: 2, mode: "transfer", onRecord() {} });
    h.mailbox(L, { role: "producer", id: 3 });
    assert.equal(a.pending, 0);
    h.terminate();
  } finally {
    globalThis.Int32Array = real;
  }
  assert.deepEqual([h.__lwMb.consumer.size, h.__lwMb.producer.size], [0, 0]);
  h.spawn();
  mk(1).dispose();
});

test("QA-10 (guard) a lane that failed closed (TAIL = HEAD + CAP + 1), then terminate(), then dispose(): pending null, no throw", () => {
  const h = handle();
  const w = last;
  const c = h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", wake: "manual", onRecord() {} });
  const sab = new SharedArrayBuffer(640);
  const i = new Int32Array(sab);
  i[64] = 1;
  i[66] = 4;
  i[67] = 1;
  w.onmessage({ data: { t: "lw:mb:sab", i: 0, d: { id: 0, gen: 1, sab } } });
  assert.equal(c.attached, true);
  i[32] = 5; // TAIL - HEAD = 5 = CAP + 1: more than the lane can hold, so it is corrupt
  assert.equal(c.drain(), 0);
  assert.equal(c.pending, null);
  h.terminate();
  assert.equal(c.pending, null);
  assert.equal(c.drain(), 0);
  c.dispose();
  assert.equal(h.__lwMb.consumer.size, 0);
});

test("QA-11 (new) as QA-4, but the SECOND consumer, which never had a frame, is disposed: no hello, so the buffers stay lost; the first one's dispose() and a new consumer bring them back", () => {
  const B = makeBus();
  const p = frameChannel(B.a, 1, ring("producer", 2, { capacity: 1 }));
  const c1 = frameChannel(B.b, 1, ring("consumer", 2, {
    capacity: 1,
    onFrame: (v, ab) => structuredClone(ab, { transfer: [ab] })
  }));
  const c2 = frameChannel(B.b, 1, ring("consumer", 2, { capacity: 1 }));
  B.pump();
  for (let i = 1; i <= 2; i++) {
    put(p, i);
    B.pump();
  }
  assert.equal(B.st.thr, 0, B.st.msg);
  c2.dispose();
  B.pump();
  assert.equal(p.free, 0, "free after the dispose() of the one with no frame");
  assert.equal(put(p, 3), false);
  c1.dispose();
  const c3 = frameChannel(B.b, 1, ring("consumer", 2, { capacity: 1 }));
  B.pump();
  assert.equal(p.free, 2);
  tail(B, p, c3);
});
