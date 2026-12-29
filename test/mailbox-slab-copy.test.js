// test/mailbox-slab-copy.test.js -- the slab lane of mailbox(): the copy, the thread and what it keeps alive.
// Cases A1, A4, A8 and the last bullet of A9 of the B5a plan; A2, A3, A5, A6 and A7 are in test/mailbox-slab.test.js.
//
// Every test named "control" runs the same legs on a mutant of Worker.js and asserts the value that mutant gives, not just "it fails".
// A mutant is a list of text splices (MUTANTS); an anchor that does not occur exactly once stops its test.
// Nothing here passes because of a timing: a thread, a child process and every waiting loop have a limit, and reaching it fails.
// No import of test/torture/harness.mjs: it needs lite-leak (Node 20), this file runs on Node 18 too.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { Worker as Thread } from "node:worker_threads";
import { F64_EDGES, load, portWire, turn, wrongIn } from "./tools/slab-peer.mjs";
import { newRange, oldRange, step } from "./torture/mb-layout.mjs";

const NS = await import("../Worker.js");
const TEXT = readFileSync(new URL("../Worker.js", import.meta.url), "utf8");
const T = { timeout: 60000 }, T_LONG = { timeout: 120000 };
const REC = "lw:mb:rec", HELLO = "lw:mb:hello";
const HEAD = 0, TAIL = 32, HEADC = 34, STATE = 65, ARMED = 72;

// ---- mutants ----
const CHECK = "      if (gate !== -1 || credit === 0) return gate > 0 ? gate : 1;\n";
const COUNT = "      sent = true; credit--; fbn = (fbn + 1) | 0; fly++;\n";
const SLAB_POST = '        if (slab) transport.post("lw:mb:rec", { id: id, gen: gen, w: uw, s: slotW, r: r }); else\n';
const POST = '        transport.post("lw:mb:rec", { id: id, gen: gen, v: v });\n';
const UNDO = "        if (fbn !== last) { credit++; fbn = (fbn - 1) | 0; }\n";
const SLOW_FIXED = "        for (var q = 0; q < uw; q++) r[q] = m[mo + q];\n";
const SLOW_LEN = "      if (slab && ((len >>> 0) !== len || len > slotW)) return 3;\n";
const SLOW_R = "      var r = null;\n";
const HOT_FIXED = "        for (var k = 0; k < uw; k++) pv[r + k] = m[mo + k];\n        pv[r + uw] = len;";
const PUBLISH = "Atomics.store(i32, 32, (at + 1) & pmask);";
const CACHE = "if (((at - i32[34]) >>> 0) >= cap) {";
const RELOAD = "var hd = Atomics.load(i32, 0), gap = ((at - hd) & pmask | (at | hd) & ~pmask) >>> 0;";
const ARM = "if (Atomics.load(i32, 72) !== 0) { Atomics.notify(i32, 32, 1); }";
const noSv = (tail) => [["sv = null;\n" + tail, tail.trimStart()]];
const MUTANTS = {
  // the copy
  shortCopy: [["sv[e + j] = src[off + j];", "if (j < len - 1) sv[e + j] = src[off + j];"],
    ["r[uw + j] = src[off + j];", "if (j < len - 1) r[uw + j] = src[off + j];"]],
  publishFirst: [[HOT_FIXED, "        " + PUBLISH + "\n" + HOT_FIXED]],
  creditFirst: [[COUNT, ""], [SLOW_R, COUNT + SLOW_R]],
  // the switch
  noFbn: [["Atomics.store(i32, 33, fbn);", ";"]],
  // slow(): the re-check after the copy, the count, the try
  noRecheck: [[CHECK, ""]],
  twoNoGate: [[CHECK, "      if (credit === 0) return 1;\n"]],
  recheckFixedOnly: [[CHECK, "      if (!slab && (gate !== -1 || credit === 0)) return gate > 0 ? gate : 1;\n"]],
  recheckBetween: [[CHECK, "      if (!slab && (gate !== -1 || credit === 0)) return gate > 0 ? gate : 1;\n"],
    [SLOW_FIXED, SLOW_FIXED + "        if (gate !== -1 || credit === 0) return gate > 0 ? gate : 1;\n"]],
  countAfter: [[COUNT, "      sent = true; fly++;\n"], [POST, POST + "        credit--; fbn = (fbn + 1) | 0;\n"], [UNDO, ""]],
  noUndo: [[UNDO, ""]],
  noFly: [["{ vd = true; if (fly === 0) attach(); else att = true; }", "{ vd = true; attach(); }"]],
  slabOutsideTry: [[COUNT + "      try {\n",
    '      if (slab) transport.post("lw:mb:rec", { id: id, gen: gen, w: uw, s: slotW, r: r });\n' + COUNT + "      try {\n"],
    [SLAB_POST, "        if (!slab)\n"]],
  // slow(): where `sent` is set
  sentAfter: [[COUNT, "      credit--; fbn = (fbn + 1) | 0; fly++;\n"], [POST, POST + "        sent = true;\n"]],
  sentFirst: [[SLOW_R + "      if (slab) {\n", "      sent = true;\n" + SLOW_R + "      if (slab) {\n"]],
  sentLen: [[SLOW_LEN, "      sent = true;\n" + SLOW_LEN]],
  // pushSlab()'s protocol
  bareEq: [[CACHE, "if (((at - i32[34]) | 0) === cap) {"]],
  signedCache: [[CACHE, "if (((at - i32[34]) | 0) >= cap) {"]],
  noReload: [[RELOAD, "var hd = Atomics.load(i32, 34), gap = ((at - hd) & pmask | (at | hd) & ~pmask) >>> 0;"]],
  plainHead: [[RELOAD, "var hd = i32[0], gap = ((at - hd) & pmask | (at | hd) & ~pmask) >>> 0;"]],
  armedEarly: [[PUBLISH, "var ar = Atomics.load(i32, 72); " + PUBLISH], [ARM, "if (ar !== 0) { Atomics.notify(i32, 32, 1); }"]],
  plainHeadStore: [["Atomics.store(hv, 0, pos);", "hv[0] = pos;"]],
  splitLimit: [["cap * (w + slotW) * elt > 0x40000000", "cap * slotW * elt > 0x40000000"]],
  // what a finished lane keeps: one `sv = null` each, and the slot of a delivered fallback record
  svKept: noSv("      i32 = null; pv = null; ring = null; spv = null; hc = null;\n      var os"),
  svDrop: noSv("      i32 = null; pv = null; meta.sab = null; sab = null;"),
  svKill: noSv("    i32 = null; pv = null; ring = null; spv = null; hc = null;\n    if (x !== null)"),
  svAdopt: noSv("    i32 = null; pv = null;\n    fbHead = 0;"),
  svCatch: noSv("    i32 = null; pv = null; ring = null; hc = null;\n    // Teardown first"),
  ringKept: [["        if (ring !== null) ring[fbHead & mask] = null;\n", ""]],
};
function textOf(name) {
  let s = TEXT;
  for (const [from, to] of MUTANTS[name]) {
    const n = s.split(from).length - 1;
    if (n !== 1) throw new Error("mutant " + name + ": the anchor occurs " + n + " times, not once: " + from.trim());
    s = s.replace(from, () => to);
  }
  return s;
}
const built = new Map();
const mutant = (name) => {
  if (!built.has(name)) built.set(name, load(textOf(name)));
  return built.get(name);
};

// ---- transports ----
function end() {
  const types = new Map();
  return {
    q: [],
    on(t, f) {
      let s = types.get(t);
      if (s === undefined) types.set(t, s = new Set());
      s.add(f);
      return () => s.delete(f);
    },
    emit(t, d) { for (const f of [...(types.get(t) ?? [])]) f(d); },
  };
}
// a = the producer's end, b = the consumer's. sync: delivered inside post(). Otherwise queued until pump(), one queue per end.
// pre(v) / after(v) run inside the post() of a record, before / after it is sent (v = its first word); cpost(type) inside the consumer's post().
function wire(sync) {
  const a = end(), b = end(), w = { a, b, sab: null, recs: [], sent: [], pre: null, after: null, cpost: null };
  const send = (to, t, d) => { if (sync) to.emit(t, d); else to.q.push([t, { ...d }]); };
  a.post = (t, d) => {
    if (d.sab) w.sab = d.sab;
    if (t !== REC) { send(b, t, d); return; }
    const x = d.v ?? d.r, v = x[0];
    if (w.pre !== null) w.pre(v);
    send(b, t, d);
    w.sent.push(v); w.recs.push(x);
    if (w.after !== null) w.after(v);
  };
  b.post = (t, d) => { send(a, t, d); if (w.cpost !== null) w.cpost(t); };
  for (const e of [a, b]) e.pump = (k = Infinity) => { let i = 0; while (e.q.length > 0 && i < k) { const m = e.q.shift(); i++; e.emit(m[0], m[1]); } return i; };
  w.all = () => { while (a.q.length > 0 || b.q.length > 0) { b.pump(); a.pump(); } };
  return w;
}

// ---- A1: the producer on a real thread ----
// The producer runs the engine text itself (slab-peer.mjs); the consumer is `M`'s. `cross`: the consumer is built when the producer is up, and
// this thread then blocks until the producer has used up its fallback window: CAP records go that way and the rest through the SAB.
async function runCells(M, text, cells, cross) {
  const limitMs = 10000, full = cross ? new Int32Array(new SharedArrayBuffer(4)) : null, out = [];
  const th = new Thread(new URL("./tools/slab-peer.mjs", import.meta.url), { workerData: { slabPeer: { text, cells, limitMs, full } } });
  let died = null;
  th.on("error", (e) => { died = "the producer thread threw: " + e.message; });
  const t = portWire(th), up = new Set(), done = new Map();
  t.on("up", (id) => up.add(id));
  t.on("done", (d) => done.set(d.id, d));
  try {
    for (const { id, lay, mode, n } of cells) {
      const f64 = lay.type === "f64", words = lay.words ?? 0, lens = new Set(), edges = new Set(), until = Date.now() + limitMs + 5000;
      const name = [lay.type, "words " + lay.words, "slotWords " + lay.slotWords, mode].join(" ");
      let got = 0, wrong = 0;
      while (cross && !up.has(id) && died === null && Date.now() < until) await turn();
      assert.equal(died, null, name);
      const c = M.mailbox(t, lay, { role: "consumer", mode, id, onRecord(v, o, l, m, mo) {
        lens.add(l);
        wrong += wrongIn(f64, words, lay.slotWords, got++, v, o, l, m, mo, edges);
      } });
      if (cross) while (Atomics.load(full, 0) !== id + 1) {
        assert.notEqual(Atomics.wait(full, 0, Atomics.load(full, 0), 10000), "timed-out", name + ": the producer never filled its fallback window");
      }
      while (!done.has(id) && died === null && Date.now() < until) { c.drain(); await turn(); }
      c.drain();
      assert.equal(died, null, name);
      assert.ok(done.has(id), name + ": the producer did not finish");
      const d = done.get(id);
      out.push({ name, n, got, wrong, lens: lens.size, edges, held: c.pending, slotWords: lay.slotWords, ...d });
      c.dispose();
      if (d.accepted !== n) break;   // that cell fails; the next would wait out its limit too
    }
  } finally { await th.terminate(); }
  return out;
}
const cellsOf = (pick) => {
  const o = [];
  let id = 0;
  for (const type of ["i32", "f64"]) for (const words of [undefined, 1, 3]) for (const slotWords of [1, 7, 32]) for (const mode of ["shared", "transfer"]) {
    const lay = { capacity: 64, type, slotWords };
    if (words !== undefined) lay.words = words;
    const c = { id: id++, lay, mode, n: mode === "shared" ? 20000 : 4000 };
    if (pick === undefined || pick(c)) o.push(c);
  }
  return o;
};
const exact = (x) => x.accepted === x.n && x.got === x.n && x.wrong === 0 && x.lens === x.slotWords + 1 &&
  x.code === 0 && x.nulls === 0 && x.pending === 0 && x.held === 0;
const bare = (l) => l.filter((x) => !exact(x)).map((x) => ({ ...x, edges: x.edges.size }));

test("B5a A1: 36 cells, the producer on a thread: 432,000 records, every word by Object.is, 0 wrong, every length seen", T_LONG, async () => {
  const r = await runCells(NS, TEXT, cellsOf(), false), edges = new Set();
  assert.deepEqual(bare(r), [], "A1: cells that are not exact");
  assert.equal(r.length, 36, "A1: cells run");
  assert.equal(r.reduce((n, x) => n + x.got, 0), 432000, "A1: records");
  for (const x of r) for (const e of x.edges) edges.add(e);
  assert.equal(edges.size, F64_EDGES.length, "A1: -0, both infinities, +-2^53, a denormal, NaN and MAX_VALUE all arrived");
});
test("B5a A1 control: shortCopy (the last payload word is not copied) -> wrong words in each of 8 cells, no record lost", T_LONG, async () => {
  const text = textOf("shortCopy");
  const r = await runCells(await mutant("shortCopy"), text, cellsOf((c) => c.lay.words === 1 && c.lay.slotWords !== 32).map((c) => ({ ...c, n: 2000 })), false);
  assert.equal(r.length, 8);
  for (const x of r) {
    assert.deepEqual([x.accepted, x.got, x.lens, x.code], [2000, 2000, x.slotWords + 1, 0], "A1 shortCopy " + x.name + ": only the words are wrong");
    assert.ok(x.wrong > 0, "A1 shortCopy " + x.name + ": no wrong word");
  }
});
// The 36 cells do not force a record over the switch from the fallback to the SAB. These 18 do: exactly CAP = 64 of them. One thread per cell:
// a producer of the transport's generation 2 or later does not open its window on a hello, so each needs a transport of its own.
const crossCells = (pick) => cellsOf((c) => c.mode === "shared" && pick(c)).map((c) => ({ ...c, mode: c.id % 4 ? "auto" : "shared", n: 3000 }));
async function crossEach(M, text, cells, all) {
  const r = [];
  for (const c of cells) {
    r.push(...await runCells(M, text, [c], true));
    if (!all && r[r.length - 1].accepted !== c.n) break;   // a failed cell: the next would wait out its limit too
  }
  return r;
}
test("B5a A1: 18 cells that cross the switch: 64 records on the fallback, 2,936 in the SAB, 0 wrong", T_LONG, async () => {
  const r = await crossEach(NS, TEXT, crossCells(() => true));
  assert.deepEqual(bare(r), [], "A1 switch: cells that are not exact");
  assert.equal(r.length, 18, "A1 switch: cells run");
  assert.deepEqual(r.map((x) => x.accepted - x.onSab), Array(18).fill(64), "A1 switch: records on the fallback");
});
test("B5a A1 control: noFbn (the producer does not store FBN) -> dead after the 64 of the fallback, 6 of 6", T_LONG, async () => {
  const r = await crossEach(await mutant("noFbn"), textOf("noFbn"), crossCells((c) => c.lay.words === 1), true);
  assert.equal(r.length, 6);
  for (const x of r) assert.deepEqual([x.got, x.wrong, x.held, x.code, x.pending], [64, 0, null, 4, null], "A1 noFbn " + x.name);
});

// ctx.mailbox() in a worker that terminate() stops while it pushes. What arrived is an exact prefix of what was pushed, and on the SAB no
// record that was accepted before terminate() is missing. This cell has no control of its own (sealFrees is killed in mailbox-slab.test.js).
const ENTRY = 'const { parentPort, workerData } = require("node:worker_threads");' +
  "let h = null; const g = { postMessage: (d, t) => parentPort.postMessage(d, t || []), close() {} };" +
  'Object.defineProperty(g, "onmessage", { get: () => h, set: (f) => { h = f; } });' +
  'parentPort.on("message", (data) => { if (h) h({ data }); }); new Function("self", workerData.source)(g);';
async function withThreads(run) {
  const G = globalThis, old = [G.Blob, G.URL, G.Worker], sources = new Map(), threads = [];
  let n = 0;
  G.Blob = class { constructor(parts) { this.text = parts.join(""); } };
  G.URL = class extends old[1] {
    static createObjectURL(b) { const u = "blob:lw/" + ++n; sources.set(u, b.text); return u; }
    static revokeObjectURL() {}
  };
  G.Worker = class {
    constructor(u) {
      this.thread = new Thread(ENTRY, { eval: true, workerData: { source: sources.get(u) } });
      this.ended = null; this.threw = null;
      this.thread.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
      this.thread.on("error", (e) => { this.threw = e.message; });
      threads.push(this);
    }
    postMessage(d, t) { this.thread.postMessage(d, t); }
    terminate() { this.ended = this.thread.terminate(); }
  };
  try { return await run(threads); }
  finally {
    [G.Blob, G.URL, G.Worker] = old;
    await Promise.all(threads.map((x) => x.thread.terminate()));
  }
}
// ctl: 0 = records tried (stored before the push), 1 = accepted (stored after it), 2 = a code that is neither OK nor FULL, 3 = to wait on
function pushForEver(ctx) {
  ctx.on("go", (o) => {
    const ctl = new Int32Array(o.ctl), f64 = o.lay.type === "f64", A = f64 ? Float64Array : Int32Array, sw = o.lay.slotWords;
    const src = new A(sw), m = new A(1), p = ctx.mailbox(o.lay, { role: "producer", mode: o.mode });
    let i = 0;
    const go = () => {
      const t = Date.now() + 5000;
      do {
        for (let k = 0; k < 64; k++) {
          const l = i % (sw + 1);
          m[0] = i;
          for (let j = 0; j < l; j++) src[j] = f64 ? i + j / 7 : (Math.imul(i, 31) + j) | 0;
          Atomics.store(ctl, 0, i + 1);
          const q = p.pushSlab(src, 0, l, m, 0);
          if (q === 0) {
            Atomics.store(ctl, 1, ++i);
            if (p.attached && (i & 3) === 0) Atomics.wait(ctl, 3, 0, 0.02);
          } else if (q === 1) {
            if (p.attached) Atomics.wait(ctl, 3, 0, 0.01);
            break;
          } else { Atomics.store(ctl, 2, q); return; }
        }
      } while (p.attached && Date.now() < t);
      setTimeout(go, 0);
    };
    go();
  });
}
test("B5a A1: ctx.mailbox() and a real terminate(), 2 x 30 runs: an exact prefix, pending equals what drain() still gives", T_LONG, async () => {
  await withThreads(async (threads) => {
    for (const mode of ["shared", "transfer"]) for (let k = 0; k < 30; k++) {
      const f64 = (k & 1) === 1, lay = { capacity: 64, words: 1, slotWords: 7, type: f64 ? "f64" : "i32" }, tag = "A1 terminate " + mode + " run " + k;
      const ctl = new Int32Array(new SharedArrayBuffer(16)), stopAt = 200 + k * 137, inside = k % 3 === 0, until = Date.now() + 10000;
      const h = NS.defineWorker(pushForEver).spawn(), w = threads[threads.length - 1];
      let got = 0, wrong = 0, before = -1;
      const stop = () => { before = Atomics.load(ctl, 1); h.terminate(); };
      const c = h.mailbox(lay, { role: "consumer", mode, onRecord(v, o, l, m, mo) {
        const i = got++;
        if (m[mo] !== i || l !== i % 8) wrong++;
        for (let j = 0; j < l; j++) if (v[o + j] !== (f64 ? i + j / 7 : (Math.imul(i, 31) + j) | 0)) wrong++;
        if (inside && before < 0 && got === stopAt) stop();
      } });
      h.post("go", { ctl: ctl.buffer, lay, mode });
      while (before < 0 && w.threw === null && Date.now() < until) {
        c.drain();
        if (before < 0 && !inside && got >= stopAt) stop();
        if (before < 0) await turn();
      }
      assert.equal(w.threw, null, tag);
      assert.ok(before >= 0, tag + ": only " + got + " records in 10 s");
      await w.ended;
      for (let i = 0; i < 3; i++) await turn();
      const held = c.pending, g0 = got;
      for (let i = 0; i < 4; i++) c.drain();
      assert.equal(got - g0, held, tag + ": pending after terminate()");
      assert.deepEqual([wrong, c.drain(), c.pending, ctl[2]], [0, 0, 0, 0], tag + ": wrong, drain, pending, code");
      assert.ok(got <= ctl[0], tag + ": " + got + " delivered, " + ctl[0] + " tried");
      if (mode === "shared") assert.ok(got >= before, tag + ": " + before + " accepted before terminate(), " + got + " delivered");
      c.dispose();
      h.destroy();
    }
  });
});

// ---- A4: foreign code in the copy and in post() ----
// A source of n equal words; reading word `at` runs f first.
const hooked = (n, at, v, f) => {
  const o = {};
  for (let i = 0; i < n; i++) Object.defineProperty(o, i, { get() { if (i === at) f(); return v; } });
  return o;
};
const boom = () => { throw new Error("src"); };
function pair(M, lay, mode, sync) {
  const w = wire(sync), r = { w, got: [], words: lay.words };
  r.c = M.mailbox(w.b, lay, { role: "consumer", mode, onRecord(v, o, l, m, mo) {
    r.got.push([...m.slice(mo, mo + lay.words)].join(".") + "|" + [...v.slice(o, o + l)].join("."));
  } });
  r.p = M.mailbox(w.a, lay, { role: "producer", mode });
  w.all();
  return r;
}

// Throwing source, CAP 4: 6 attempts that throw while fixed word 1, payload word 0 or the last payload word is read, then 5 good pushes.
function throwing(M, mode) {
  const r = pair(M, { capacity: 4, words: 2, slotWords: 3 }, mode, true), ok = [1, 1, 1], codes = [];
  let threw = 0;
  for (let i = 0; i < 2; i++) for (const [s, m] of [[ok, hooked(2, 1, 1, boom)], [hooked(3, 0, 1, boom), ok], [hooked(3, 2, 1, boom), ok]]) {
    try { r.p.pushSlab(s, 0, 3, m, 0); } catch (e) { if (e.message === "src") threw++; }
  }
  for (let i = 1; i <= 5; i++) codes.push(r.p.pushSlab([i, i, i], 0, 3, [i, i], 0));
  return { attached: r.p.attached, threw, codes: codes.join(""), drained: r.c.drain(), got: r.got.join(" ") };
}
const FOUR = "1.1|1.1.1 2.2|2.2.2 3.3|3.3.3 4.4|4.4.4";
test("B5a A4: a source that throws, 6 times at 3 places: then 0,0,0,0,1 and 4 exact records, SAB and fallback", T, () => {
  assert.deepEqual(throwing(NS, "shared"), { attached: true, threw: 6, codes: "00001", drained: 4, got: FOUR });
  assert.deepEqual(throwing(NS, "transfer"), { attached: false, threw: 6, codes: "00001", drained: 4, got: FOUR });
});
test("B5a A4 control: publishFirst (TAIL before the copy, SAB) -> 1,1,1,1,1 and 4 records nobody accepted", T, async () => {
  const r = throwing(await mutant("publishFirst"), "shared");
  assert.deepEqual([r.threw, r.codes, r.drained], [4, "11111", 4]);
  assert.notEqual(r.got, FOUR);
});
test("B5a A4 control: creditFirst (the credit before the copy, fallback) -> 1,1,1,1,1 and nothing delivered", T, async () => {
  const r = throwing(await mutant("creditFirst"), "transfer");
  assert.deepEqual([r.threw, r.codes, r.drained], [4, "11111", 0]);
});

// Re-entrant source (an accepted limit, Q-R7 / Q-R7a, LEDGER E4: the source must be a plain typed array). Pinned on the SAB: only a nested
// push in the read of fixed word 0, so words >= 1: both calls give 0 and the OUTER record is the one that arrives. A nested push in a later read gives
// a mix of the two, and with `words` 0 there is no read before the length: not pinned, on purpose.
test("B5a A4 (pin of a known limit): SAB, a push nested in the read of fixed word 0: 0 and 0, one record, the outer one", T, () => {
  for (const words of [1, 2]) for (const [lo, li] of [[3, 1], [1, 3], [3, 3], [0, 2], [3, 0]]) {
    const r = pair(NS, { capacity: 4, words, slotWords: 3 }, "shared", true);
    let inner = null;
    const outer = r.p.pushSlab([90, 91, 92], 0, lo, hooked(words, 0, 8, () => { if (inner === null) inner = r.p.pushSlab([10, 11, 12], 0, li, [1, 2], 0); }), 0);
    const want = Array(words).fill(8).join(".") + "|" + [90, 91, 92].slice(0, lo).join(".");
    assert.deepEqual({ attached: r.p.attached, inner, outer, drained: r.c.drain(), got: r.got }, { attached: true, inner: 0, outer: 0, drained: 1, got: [want] },
      "words " + words + ", outer length " + lo + ", inner length " + li);
  }
});
// Fallback, CAP 4, 3 records in flight: the nested push takes the last credit.
function nestedOnLast(M, site) {
  const r = pair(M, { capacity: 4, words: 1, slotWords: 3 }, "transfer", false), push = (v) => r.p.pushSlab([v, v, v], 0, 3, [v], 0);
  const first = [push(1), push(2), push(3)].join("");
  let inner = null;
  const f = () => { if (inner === null) inner = push(4); };
  const outer = site === "m" ? r.p.pushSlab([5, 5, 5], 0, 3, hooked(1, 0, 5, f), 0) : r.p.pushSlab(hooked(3, site === "s0" ? 0 : 2, 5, f), 0, 3, [5], 0);
  let more = "";
  for (let v = 6; v < 14; v++) more += push(v);   // the consumer has read nothing yet
  r.w.b.pump();
  const drained = r.c.drain();
  r.w.all();
  return { first, inner, outer, more, drained, got: r.got.map((x) => x.split("|")[0]).join(""), next: push(14) };
}
test("B5a A4: fallback, a push nested in the copy takes the last credit: inner 0, outer 1, 4 delivered", T, () => {
  for (const site of ["m", "s0", "sL"]) {
    assert.deepEqual(nestedOnLast(NS, site), { first: "000", inner: 0, outer: 1, more: "11111111", drained: 4, got: "1234", next: 0 }, "nested in " + site);
  }
});
test("B5a A4 control: noRecheck (no re-check after the copy) -> outer 0, 8 more pushes give 0, nothing delivered, then 4", T, async () => {
  const M = await mutant("noRecheck");
  for (const site of ["m", "s0", "sL"]) {
    assert.deepEqual(nestedOnLast(M, site), { first: "000", inner: 0, outer: 0, more: "00000000", drained: 0, got: "", next: 4 }, "nested in " + site);
  }
});

// Ten schedules with an ack, a push, a dispose() or a throw inside the copy or inside post(). CAP 1, 2, 4, both lane kinds: 60 cells.
// `site` = where the foreign code of a slab push sits: "m" (fixed word 0), "s0" / "sL" (first / last payload word). Record v carries v in each
// word. "mix" (the fuzz) draws the site and the length from v.
const LAY = { fixed: (c) => ({ capacity: c, words: 1 }), slab: (c) => ({ capacity: c, words: 1, slotWords: 3 }) };
const lenOf = (site, v) => (site === "mix" ? v % 4 : 3);
const read = (slab, site, x, o, l, m, mo) => {
  if (!slab) return x[o];
  const v = m[mo];
  let ok = l === lenOf(site, v);
  for (let i = 0; i < l; i++) if (x[o + i] !== v) ok = false;
  return ok ? v : "TORN" + v;
};
const put = (p, slab, site, v, hook) => {
  if (!slab) return p.push(hook ? hooked(3, 0, v, hook) : [v, v, v], 0);
  const l = lenOf(site, v);
  if (!hook) return p.pushSlab([v, v, v], 0, l, [v], 0);
  const s = site !== "mix" ? site : l === 0 ? "m" : ["m", "s0", "sL"][(Math.imul(v, 0x9e3779b1) >>> 28) % 3];
  return s === "m" ? p.pushSlab([v, v, v], 0, l, hooked(1, 0, v, hook), 0) : p.pushSlab(hooked(3, s === "s0" ? 0 : l - 1, v, hook), 0, l, [v], 0);
};
// The window is open and, unless `mode` is "transfer", the producer's SAB offer still waits at the consumer.
function legRig(M, kind, site, cap, mode) {
  const slab = kind === "slab", w = wire(false), r = { w, cap, got: [], acc: [], n: 0 };
  r.c = M.mailbox(w.b, LAY[kind](cap), { role: "consumer", mode, onRecord: (x, o, l, m, mo) => r.got.push(read(slab, site, x, o, l, m, mo)) });
  r.p = M.mailbox(w.a, LAY[kind](cap), { role: "producer", mode });
  w.a.pump(1);
  r.push = (hook) => {
    const v = ++r.n;
    let q;
    try { q = put(r.p, slab, site, v, hook); } catch (e) { if (e.message !== "inj") throw e; q = "T"; }
    if (q === 0) r.acc.push(v);
    return q;
  };
  r.attach = () => { w.b.pump(1); w.a.pump(); };   // the consumer takes the offer, the producer its ack
  return r;
}
// At rest both counts are 0; then 2 x CAP + 2 rounds of push and drain. Returns what is wrong, "" if nothing is.
function atRest(r) {
  const { w, p, c } = r, settle = () => { for (let i = 0; i < 3; i++) { w.all(); c.drain(); w.all(); } };
  w.pre = w.after = null;
  settle();
  const rest = p.pending + "/" + c.pending, bad = [];
  let last = 0;
  for (let i = 0; i < 2 * r.cap + 2; i++) { last = r.push(); w.all(); c.drain(); w.all(); }
  settle();
  const lost = r.acc.filter((v) => !r.got.includes(v)).length, extra = r.got.filter((v) => !r.acc.includes(v)).length;
  if (rest !== "0/0") bad.push("rest " + rest);
  if (lost > 0) bad.push("lost " + lost);
  if (extra > 0) bad.push("extra " + extra);
  if (new Set(r.got).size !== r.got.length) bad.push("doubled");
  if (last !== 0) bad.push("last " + last);
  if (c.pending === null) bad.push("dead");
  return bad.join(", ");
}
const once = (f) => { let ran = false; return () => { if (!ran) { ran = true; f(); } }; };
const inj = () => { throw new Error("inj"); };
// leg -> [mode, run(r) -> codes, the codes of the engine (CAP)]
const LEGS = {
  "own ack in post": ["transfer", (r) => { r.w.after = once(() => { r.w.b.pump(); r.c.drain(); r.w.a.pump(); }); return [r.push()]; }, () => "0"],
  "own + attaching ack in post": ["auto", (r) => { r.w.after = once(() => { r.w.b.pump(); r.c.drain(); r.w.a.pump(); }); return [r.push()]; }, () => "0"],
  "attaching ack in post": ["auto", (r) => { r.w.after = once(r.attach); return [r.push(), r.push()]; }, () => "0,0"],
  "attaching ack + push in post": ["auto", (r) => { let i; r.w.after = once(() => { r.attach(); i = r.push(); }); const o = r.push(); return [o, i, r.push()]; },
    (cap) => (cap === 1 ? "0,1,0" : "0,0,0")],
  "attaching ack in the copy": ["auto", (r) => [r.push(once(r.attach)), r.push()], () => "1,0"],
  "last credit taken in the copy": ["transfer", (r) => { let i = ""; const o = r.push(once(() => { let q; do i += q = r.push(); while (q === 0); })); return [o, i]; },
    (cap) => "1," + "0".repeat(cap) + "1"],
  "dispose() in the copy": ["transfer", (r) => [r.push(() => r.p.dispose())], () => "4"],
  "throw": ["auto", (r) => { r.w.pre = once(inj); return [r.push(), r.push()]; }, () => "T,0"],
  "attaching ack, throw": ["auto", (r) => { r.w.pre = once(() => { r.attach(); inj(); }); return [r.push(), r.push()]; }, () => "T,0"],
  "attaching ack + push, throw": ["auto", (r) => { let i; r.w.pre = once(() => { r.attach(); i = r.push(); inj(); }); const t = r.push(); return [t, i, r.push()]; },
    (cap) => (cap === 1 ? "T,1,0" : "T,0,0")],
};
// { leg: "fixed1 fixed2 ..." } of the cells that end wrong: a wrong first code, or not whole at rest.
function badLegs(M, site) {
  const out = {};
  for (const leg of Object.keys(LEGS)) {
    const [mode, run, want] = LEGS[leg], bad = [];
    for (const kind of ["fixed", "slab"]) for (const cap of [1, 2, 4]) {
      const r = legRig(M, kind, site, cap, mode), codes = run(r).join();
      r.w.pre = r.w.after = null;
      const wrong = leg === "dispose() in the copy" ? r.w.sent.length > 0 || r.p.pending !== null : atRest(r) !== "";
      if (wrong || (M === NS && codes !== want(cap))) bad.push(kind + cap);
    }
    if (bad.length > 0) out[leg] = bad.join(" ");
  }
  return out;
}
const ALL6 = "fixed1 fixed2 fixed4 slab1 slab2 slab4", SLAB3 = "slab1 slab2 slab4";
test("B5a A4: 10 legs, an ack, a push, a dispose() or a throw in the copy or in post(): 0 of 60 cells bad, the hook in m, in src first and last", T, () => {
  for (const site of ["m", "s0", "sL"]) assert.deepEqual(badLegs(NS, site), {}, "hook in " + site);
});
const legControl = (name, what, sites, want) => test("B5a A4 control: " + name + " (" + what, T, async () => {
  const M = await mutant(name);
  for (const site of sites) assert.deepEqual(badLegs(M, site), want(site), name + ", hook in " + site);
});
legControl("twoNoGate", "the re-check reads the credit only) -> an attaching ack in the copy: 12 cells, at each site", ["m", "s0", "sL"],
  () => ({ "attaching ack in the copy": ALL6, "dispose() in the copy": ALL6 }));
// "m" is the blind spot: there the foreign code runs before the misplaced re-check. Only the legs in src see this mutant.
legControl("recheckBetween", "the re-check between the two slab copies) -> 0 cells with the hook in m, 9 with it in src", ["m", "s0", "sL"],
  (site) => (site === "m" ? {} : { "attaching ack in the copy": SLAB3, "last credit taken in the copy": SLAB3, "dispose() in the copy": SLAB3 }));
legControl("recheckFixedOnly", "no re-check on a slab lane) -> 9 cells, slab only", ["m", "s0", "sL"],
  () => ({ "attaching ack in the copy": SLAB3, "last credit taken in the copy": SLAB3, "dispose() in the copy": SLAB3 }));
legControl("countAfter", "credit and FBN counted after post()) -> 14 cells: own ack 12, attaching ack + push 2", ["m"],
  () => ({ "own ack in post": ALL6, "own + attaching ack in post": ALL6, "attaching ack + push in post": "fixed1 slab1" }));
legControl("noUndo", "a throw does not give the credit back) -> 18 cells, the three legs that throw", ["m"],
  () => ({ "throw": ALL6, "attaching ack, throw": ALL6, "attaching ack + push, throw": ALL6 }));
legControl("noFly", "the attaching ack acts inside post()) -> 12 cells: that ack, then a throw", ["m"],
  () => ({ "attaching ack, throw": ALL6, "attaching ack + push, throw": ALL6 }));
legControl("slabOutsideTry", "the slab post before the count and the try) -> 12 cells, slab only", ["m"],
  () => ({ "own ack in post": SLAB3, "own + attaching ack in post": SLAB3, "attaching ack in post": SLAB3, "attaching ack + push in post": SLAB3 }));

// Seeded fuzz of slow(): foreign code in the copy (site drawn from the record), before and after the send, in onRecord() and in the consumer's
// post(). One seed is one lane: 40 steps, then it must come to rest whole. The same seed gives the same schedule on a fixed and a slab lane.
// Not in it: a push nested in a SAB copy (Q-R7), a throw after the send (LEDGER E6), dispose() inside post().
const rng = (s) => () => { s ^= s << 13; s ^= s >>> 17; s ^= s << 5; return s >>> 0; };
function fuzzLane(M, seed, kind, st) {
  const r = rng(seed * 2654435761 | 1);
  for (let i = 0; i < 8; i++) r();
  const slab = kind === "slab", cap = [1, 2, 4][r() % 3], w = wire(false), pm = ["auto", "auto", "shared", "transfer"][r() % 4];
  const cm = r() % 4 ? (pm === "shared" ? "shared" : "auto") : pm === "shared" ? "shared" : "transfer";
  const got = [], log = [], accepted = new Set(), delivered = new Set(), owner = new Map();
  let depth = 0, n = 0, p = null, quiet = true, acts = 0, tag = 0, sabCopies = 0, bad = null;
  const fail = (s) => { if (bad === null) bad = s; };
  const c = M.mailbox(w.b, LAY[kind](cap), { role: "consumer", mode: cm, onRecord(x, o, l, m, mo) {
    const v = read(slab, "mix", x, o, l, m, mo);
    got.push(v); delivered.add(v);
    if (!quiet) act(2);
  } });
  const make = () => { tag++; p = M.mailbox(w.a, LAY[kind](cap), { role: "producer", mode: pm }); };
  const look = () => {
    const q = p.pending;
    st.reads++;
    if (q === null) fail("P pending null on a live lane");
    else {
      let u = 0;
      for (const v of log) if (owner.get(v) === tag && !delivered.has(v)) u++;
      if (q < u) fail("P pending " + q + " < " + u);
    }
    if (c.pending === null) fail("C dead");
  };
  const push = () => {
    const v = ++n, was = p.attached, s0 = w.sent.length;
    let q;
    owner.set(v, tag);
    if (was) sabCopies++;
    try { q = put(p, slab, "mix", v, quiet || r() % 3 ? null : () => { act(was ? 1 : 3); }); }
    catch (e) { if (e.message !== "inj") throw e; st.thrown++; q = "T"; }
    finally { if (was) sabCopies--; }
    if (q === 0) { accepted.add(v); if (!w.sent.includes(v, s0)) log.push(v); st.ok++; }
    else if (w.sent.includes(v, s0)) fail("code " + q + " but sent " + v);
    if (q === 4) fail("RETIRED on a live lane");
    return q;
  };
  // 1: deliveries only (inside a SAB copy); 2: in onRecord(); 3: everything
  const act = (level) => {
    if (depth > 3) return;
    depth++; acts++;
    for (let k = r() % 4; k > 0; k--) {
      const x = r() % 9;
      if (x < 2) w.b.pump(1 + r() % 3);
      else if (x < 4) w.a.pump(1 + r() % 3);
      else if (x < 5) c.drain();
      else if (x < 6) look();
      else if (level > 1 && sabCopies === 0) push();
    }
    depth--;
  };
  w.pre = () => { if (quiet) return; if (r() % 3 === 0) act(3); if (p.attached === false && r() % 5 === 0) inj(); };
  w.after = (v) => { log.push(v); if (!quiet && r() % 2) act(3); look(); };
  w.cpost = () => { if (!quiet && r() % 3 === 0) w.a.pump(1 + r() % 2); };
  make();
  quiet = false;
  for (let i = 0; i < 40 && bad === null; i++) {
    const x = r() % 16;
    if (x < 7) push();
    else if (x < 10) w.b.pump(1 + r() % 3);
    else if (x < 12) w.a.pump(1 + r() % 3);
    else if (x < 15) { const b = c.pending, a0 = acts, d = c.drain(); if (acts === a0 && b !== d) fail("C pending " + b + " drain " + d); }
    else if (r() % 4 === 0) { p.dispose(); make(); st.replaced++; }
    look();
    if (p.attached) st.onSab++;
  }
  quiet = true;
  if (bad === null) {
    const round = () => { w.all(); c.drain(); w.all(); };
    for (let i = 0; i < 4; i++) round();
    if (p.pending !== 0 || c.pending !== 0) fail("at rest " + p.pending + " " + c.pending);
    for (let i = 0; i < 3; i++) { const q = push(); if (q !== 0) fail("stuck " + q); round(); }
    c.drain();
    if (got.join() !== log.join()) fail("order/loss: sent " + log.length + " got " + got.length);
    if (log.length !== accepted.size) fail("sent " + log.length + " accepted " + accepted.size);
  }
  return bad;
}
function fuzz(M, kind, lanes) {
  const st = { bad: 0, ok: 0, thrown: 0, reads: 0, replaced: 0, onSab: 0, kinds: {}, first: null };
  for (let seed = 1; seed <= lanes; seed++) {
    let b;
    try { b = fuzzLane(M, seed, kind, st); } catch (e) { b = "THREW " + e.message; }
    if (b === null) continue;
    const k = b.startsWith("THREW") ? "THREW" : b.replace(/\d+/g, "#");
    st.bad++;
    st.kinds[k] = (st.kinds[k] ?? 0) + 1;
    if (st.first === null) st.first = "seed " + seed + ": " + b;
  }
  return st;
}
// The counts are exact (seeded) and equal for both kinds. They say how far the schedules get: a rig that stops reaching the SAB, the throws
// or the replacements shows here, not as a green 0.
test("B5a A4: seeded fuzz, 30,000 lanes per kind: 0 bad; 308,123 accepted, 17,890 throws, 18,727 replacements", T_LONG, () => {
  for (const kind of ["fixed", "slab"]) {
    assert.deepEqual(fuzz(NS, kind, 30000),
      { bad: 0, ok: 308123, thrown: 17890, reads: 1360061, replaced: 18727, onSab: 495783, kinds: {}, first: null }, "fuzz " + kind);
  }
});
// Controls: the exact number of bad lanes, so a fuzz that finds less than it did fails too. twoNoGate needs few lanes (bad from seed 1 on), noFly
// many (the first at seed 138, 1.4 percent): with 100 lanes noFly would pass.
test("B5a A4 control: recheckBetween in the fuzz -> 2,393 of 30,000 slab lanes, 0 of 3,000 fixed ones", T_LONG, async () => {
  const M = await mutant("recheckBetween"), s = fuzz(M, "slab", 30000);
  assert.equal(s.bad, 2393, s.first);
  assert.ok(s.kinds["C dead"] > 0, JSON.stringify(s.kinds));
  assert.equal(fuzz(M, "fixed", 3000).bad, 0);
});
test("B5a A4 control: twoNoGate in the fuzz -> 109 of 3,000 lanes, the same on both kinds", T_LONG, async () => {
  const M = await mutant("twoNoGate");
  for (const kind of ["fixed", "slab"]) {
    const s = fuzz(M, kind, 3000);
    assert.equal(s.bad, 109, kind + " " + s.first);
    assert.equal(s.kinds["P pending null on a live lane"], 95, JSON.stringify(s.kinds));
  }
});
test("B5a A4 control: noFly in the fuzz -> 419 of 30,000 slab lanes, all of them loss or order", T_LONG, async () => {
  const s = fuzz(await mutant("noFly"), "slab", 30000);
  assert.deepEqual([s.bad, s.kinds], [419, { "order/loss: sent # got #": 419 }], s.first);
});

// `sent` decides what the consumer's bye does to a producer that never attached: retire (a record may be lost) or close the window (none was
// sent). The legs and the fuzz above do not see the three mutants of it (0 bad). CAP 4, "transfer", delivery inside post(). Returned: the first code,
// the producer's pending after the bye, the next push, 3 pushes under the next consumer, accepted, delivered.
const SENT = {
  "the consumer disposed inside the first post()": (r) => { r.w.after = once(() => r.c.dispose()); return r.put(); },
  "the consumer failed closed inside the first post()": (r) => { r.w.after = once(() => r.w.b.emit(REC, { id: 0, gen: 1 })); return r.put(); },
  "a source that throws, then the bye": (r) => { const q = r.put(hooked(2, 0, 7, boom)); r.c.dispose(); return q; },
  "a bad length, then the bye": (r) => { const q = r.slab ? r.p.pushSlab([1], 0, 9, [1], 0) : 3; r.c.dispose(); return q; },
};
const RETIRES = "0 null 4 444 1/0", CLOSES = (first) => first + " 0 1 000 3/3";
async function sentLeg(M, leg, kind) {
  const w = wire(true), slab = kind === "slab", lay = slab ? { capacity: 4, words: 1, slotWords: 2 } : { capacity: 4, words: 1 }, r = { w, slab };
  let got = 0, acc = 0;
  const consumer = () => M.mailbox(w.b, lay, { role: "consumer", mode: "transfer", onRecord() { got++; } });
  r.c = consumer();
  r.p = M.mailbox(w.a, lay, { role: "producer", mode: "transfer" });
  r.put = (s = [7, 7]) => {
    let q;
    try { q = slab ? r.p.pushSlab(s, 0, 2, [7], 0) : r.p.push(s, 0); } catch (e) { if (e.message !== "src") throw e; q = "T"; }
    if (q === 0) acc++;
    return q;
  };
  const first = SENT[leg](r);
  await turn();   // the bye goes out in a microtask
  const pending = r.p.pending, next = r.put();
  r.c.dispose();
  await turn();
  const c2 = consumer(), more = "" + r.put() + r.put() + r.put();
  c2.drain();
  return [first, String(pending), next, more, acc + "/" + got].join(" ");
}
const sentRow = async (M) => {
  const o = {};
  for (const kind of ["fixed", "slab"]) for (const leg of Object.keys(SENT)) o[kind + ", " + leg] = await sentLeg(M, leg, kind);
  return o;
};
const SENT_OK = {};
for (const kind of ["fixed", "slab"]) Object.keys(SENT).forEach((leg, i) => { SENT_OK[kind + ", " + leg] = i < 2 ? RETIRES : CLOSES(i === 2 ? "T" : "3"); });
test("B5a A4: `sent`: the consumer gone inside the first post(): 4, not silence; nothing sent: the next consumer gets all 3", T, async () => {
  assert.deepEqual(await sentRow(NS), SENT_OK);
});
const sentControl = (name, what, wrong) => test("B5a A4 control: " + name + " (" + what, T, async () => {
  const want = { ...SENT_OK };
  for (const [kind, i, v] of wrong) want[kind + ", " + Object.keys(SENT)[i]] = v;
  assert.deepEqual(await sentRow(await mutant(name)), want);
});
const SILENT = "0 1 1 000 4/3", GONE = (first) => first + " null 4 444 0/0";
sentControl("sentAfter", "`sent` set after the post) -> 4 accepted, 3 delivered, no code says so",
  [["fixed", 0, SILENT], ["fixed", 1, SILENT], ["slab", 0, SILENT], ["slab", 1, SILENT]]);
sentControl("sentFirst", "`sent` set before the copy) -> a source that throws ends the lane: 4", [["fixed", 2, GONE("T")], ["slab", 2, GONE("T")]]);
// sentLen's splice stands before the copy as well, so it fails the throwing source too; the bad length is the row only it fails.
sentControl("sentLen", "`sent` set before the length test) -> a bad length ends the lane: 4",
  [["fixed", 2, GONE("T")], ["slab", 2, GONE("T")], ["slab", 3, GONE("3")]]);

// ---- A8: pushSlab()'s own protocol, positions from 0 and from 4 before each wrap ----
// Two ends of this release wrap at 2^30; `old` makes the lane one with an end up to 1.7.0, which runs on 32 bits (wrap at 2^31).
// A twin's far-behind cached HEAD is 2^29: 0 is only a few records behind a position that has just wrapped to 0.
const BIG = 2 ** 31 - 4, BIG30 = 2 ** 30 - 4, FAR30 = 2 ** 29;
function protoLane(M, cap, onRecord, old = false) {
  const w = wire(true), lay = { capacity: cap, words: 1, slotWords: 2 }, r = { w, recs: [] };
  if (old) oldRange(w.a);
  r.c = M.mailbox(w.b, lay, { role: "consumer", mode: "shared", onRecord: onRecord ?? ((v, o, l, m, mo) => r.recs.push(l === 2 && v[o] === m[mo] && v[o + 1] === m[mo] ? m[mo] : "BAD")) });
  r.p = M.mailbox(w.a, lay, { role: "producer", mode: "shared" });
  r.h = new Int32Array(w.sab);
  r.put = (v) => r.p.pushSlab([v, v], 0, 2, [v], 0);
  r.at = (head, tail, cache) => {   // the range first: a seed means another thing on the other one
    assert.equal(newRange(r.h), !old, "30-bit positions");
    Atomics.store(r.h, HEAD, head); Atomics.store(r.h, TAIL, tail); Atomics.store(r.h, HEADC, cache);
  };
  r.bytes = () => r.h.slice(96).join();
  return r;
}
const same = (got, want, what) => assert.deepEqual(got, want, what);
function afterOneDrain(M, seed, old) {
  let n = 0;
  const r = protoLane(M, 8, () => { if (++n === 2) throw new Error("stop"); }, old);
  r.at(seed, seed, seed);
  for (let i = 0; i < 8; i++) same(r.put(i), 0, "fill");
  same(r.put(8), 1, "FULL");
  assert.throws(() => r.c.drain(), /stop/);
  same(r.h[HEAD], step(seed, 1, old), "HEAD");
  same([r.put(9), r.put(10)], [0, 1], "one slot free");
}
// 8 pushes over the wrap from a cached HEAD far behind, then FULL; a cache that is far behind must not read as room
function overWrap(M, seed, far, old) {
  const r = protoLane(M, 8, undefined, old), codes = [];
  r.at(seed, seed, far);
  for (let i = 0; i < 9; i++) codes.push(r.put(100 + i));
  same(codes.join(""), "000000001", "codes");
  same(r.h[HEADC], seed, "the cached HEAD");
  Atomics.store(r.h, HEADC, far);
  same([r.put(999), r.h[HEADC]], [1, far], "still full");
  same([r.p.pending, r.c.pending, r.c.drain()], [8, 8, 8], "pending, pending, drain");
  same(r.recs, [100, 101, 102, 103, 104, 105, 106, 107], "records");
  same(r.h[HEAD], step(seed, 8, old), "HEAD");
}
// ARMED is read after TAIL is stored: a consumer that arms between the two is woken
function armedAt(M, seeds, old) {
  const { load: al, store: as, notify: an } = Atomics;
  for (const seed of seeds) {
    const ev = [], calls = [], r = protoLane(M, 4, undefined, old);
    r.at(seed, seed, seed);
    try {
      Atomics.notify = (t, i, k) => { calls.push([i, k, t.buffer === r.w.sab]); ev.push("notify"); return 0; };
      same([r.put(1), calls.length], [0, 0], "never armed");
      Atomics.load = (t, i) => { if (i === ARMED) ev.push("load"); return al(t, i); };
      Atomics.store = (t, i, v) => { const x = as(t, i, v); if (i === TAIL) { as(t, ARMED, -1); ev.length = 0; ev.push("store"); } return x; };
      same(r.put(2), 0, "push");
      same([calls.length, ev.join()], [1, "store,load,notify"], "notifies");
      same(calls, [[TAIL, 1, true]], "notify(TAIL, 1) on the lane's SAB");
    } finally { Atomics.load = al; Atomics.store = as; Atomics.notify = an; }
  }
}
// The consumer releases each slot with Atomics.store(HEAD): a plain write is not ordered after the reads of the record, and no count shows that.
// 3 records from each seed; from 2 before a wrap, HEAD passes it.
function headStores(M, seeds, old) {
  const as = Atomics.store;
  for (const seed of seeds) {
    const r = protoLane(M, 4, undefined, old), heads = [];
    r.at(seed, seed, seed);
    for (let i = 1; i <= 3; i++) r.put(i);
    try {
      Atomics.store = (t, i, v) => { if (i === HEAD && t.buffer === r.w.sab) heads.push(v); return as(t, i, v); };
      same(r.c.drain(), 3, "drain from " + seed);
    } finally { Atomics.store = as; }
    same(heads, [1, 2, 3].map((k) => step(seed, k, old)), "HEAD stores from " + seed);
    same([r.h[HEAD], r.recs], [step(seed, 3, old), [1, 2, 3]], "HEAD and records from " + seed);
  }
}
function badHead(M, old) {
  for (const head of [5, -1]) {
    const r = protoLane(M, 4, undefined, old);
    assert.equal(newRange(r.h), !old, "30-bit positions");
    for (let i = 0; i < 4; i++) r.put(11 + i);
    const b = r.bytes();
    Atomics.store(r.h, HEAD, head);
    same(r.put(99), 4, "HEAD " + head);
    same([r.bytes() === b, r.h[TAIL], r.h[STATE], r.w.a.__lwMb.producer.size, r.put(98), r.p.pending], [true, 4, 1, 0, 4, null], "retired");
  }
}
function badTail(M, old) {
  for (const tail of [2, 100]) {
    const r = protoLane(M, 4, undefined, old);
    assert.equal(newRange(r.h), !old, "30-bit positions");
    for (let i = 0; i < 4; i++) r.put(11 + i);
    r.c.drain(); r.put(15);
    const b = r.bytes();
    Atomics.store(r.h, TAIL, tail);
    same([r.put(99), r.bytes() === b, r.h[TAIL], r.h[STATE]], [4, true, tail, 1], "TAIL " + tail);
  }
}
function headLoads(M, old) {
  const al = Atomics.load, r = protoLane(M, 4, undefined, old);
  assert.equal(newRange(r.h), !old, "30-bit positions");
  let n = 0;
  try {
    Atomics.load = (t, i) => { if (i === HEAD && t.buffer === r.w.sab) n++; return al(t, i); };
    for (let i = 0; i < 4; i++) r.put(i);
    same(n, 0, "the cache has room");
    same([r.put(9), n], [1, 1], "reload");
  } finally { Atomics.load = al; }
}
const PROTO = {
  wrap: (M) => overWrap(M, BIG, 0, true),
  "wrap at 2^30": (M) => overWrap(M, BIG30, FAR30, false),
  "reload at 0": (M) => afterOneDrain(M, 0, false),
  "reload at 0, 32 bits": (M) => afterOneDrain(M, 0, true),
  "reload at 2^31 - 4": (M) => afterOneDrain(M, BIG, true),
  "reload at 2^30 - 4": (M) => afterOneDrain(M, BIG30, false),
  armed: (M) => armedAt(M, [0, BIG], true),
  "armed at 2^30 - 4": (M) => armedAt(M, [BIG30], false),
  "bad HEAD": (M) => badHead(M, true),
  "bad HEAD, 30 bits": (M) => badHead(M, false),
  "bad TAIL": (M) => badTail(M, true),
  "bad TAIL, 30 bits": (M) => badTail(M, false),
  "HEAD stores": (M) => headStores(M, [0, BIG, BIG + 2], true),
  "HEAD stores at 2^30": (M) => headStores(M, [BIG30, BIG30 + 2], false),
  "HEAD loads": (M) => headLoads(M, true),
  "HEAD loads, 30 bits": (M) => headLoads(M, false),
};
// gate -> the first failed check and what it read, for the gates that fail
function protoFails(M) {
  const out = {};
  for (const g of Object.keys(PROTO)) {
    try { PROTO[g](M); } catch (e) {
      if (!(e instanceof assert.AssertionError)) throw e;
      out[g] = e.message.split("\n")[0] + " " + JSON.stringify(e.actual);
    }
  }
  return out;
}
test("B5a A8: pushSlab()'s protocol at both wraps: cached HEAD, reload, ARMED after TAIL, bad HEAD and TAIL, HEAD stores", T, () => {
  for (const g of Object.keys(PROTO)) PROTO[g](NS);
});
const protoControl = (name, what, want) => test("B5a A8 control: " + name + " (" + what, T, async () => {
  assert.deepEqual(protoFails(await mutant(name)), want);
});
const TAIL2 = "TAIL 2 [0,false,3,0]";
// Past the 30-bit wrap the position is below the cached HEAD: a compare of the signed difference, or with ===, does not reload there.
protoControl("bareEq", "the cache is compared with ===) -> 9 times OK on 8 slots", {
  wrap: 'codes "000000000"', "wrap at 2^30": 'codes "000000000"', "reload at 2^30 - 4": "FULL 0", "bad TAIL": TAIL2, "bad TAIL, 30 bits": TAIL2,
});
protoControl("signedCache", "a signed compare with the cache) -> a full lane takes a record, TAIL 2 passes", {
  wrap: "still full [0,0]", "wrap at 2^30": 'codes "000000000"', "reload at 2^30 - 4": "FULL 0", "bad TAIL": TAIL2, "bad TAIL, 30 bits": TAIL2,
});
protoControl("noReload", "HEAD is reloaded from the cache) -> 1, 1 after a drained record, at every seed", {
  wrap: 'codes "444444444"', "wrap at 2^30": 'codes "444444444"',
  "reload at 0": "one slot free [1,1]", "reload at 0, 32 bits": "one slot free [1,1]", "reload at 2^31 - 4": "one slot free [1,1]", "reload at 2^30 - 4": "one slot free [1,1]",
  "bad HEAD": "HEAD 5 1", "bad HEAD, 30 bits": "HEAD 5 1", "bad TAIL": TAIL2, "bad TAIL, 30 bits": TAIL2, "HEAD loads": "reload [1,0]", "HEAD loads, 30 bits": "reload [1,0]",
});
protoControl("armedEarly", "ARMED is read before TAIL is stored) -> 0 notifies", { armed: 'notifies [0,"store"]', "armed at 2^30 - 4": 'notifies [0,"store"]' });
protoControl("plainHead", "HEAD is reloaded without Atomics.load) -> 0 atomic loads", { "HEAD loads": "reload [1,0]", "HEAD loads, 30 bits": "reload [1,0]" });
protoControl("plainHeadStore", "slabDrain() releases a slot with a plain write) -> no HEAD store seen",
  { "HEAD stores": "HEAD stores from 0 []", "HEAD stores at 2^30": "HEAD stores from 1073741820 []" });

// The limit is on payload and slab together. No SharedArrayBuffer is made: in "transfer" only the number is computed.
const bytesOf = (M, capacity, words, slotWords, type) => ["producer", "consumer"].map((role) => {
  try { return M.mailbox(wire(false).a, { capacity, words, slotWords, type }, role === "producer" ? { role, mode: "transfer" } : { role, mode: "transfer", onRecord() {} }).byteLength; }
  catch (e) { return e.message; }
});
const TOO_BIG = "lite-worker: mailbox payload plus slab exceeds 2^30 bytes";
test("B5a A8: payload plus slab up to 2^30 bytes: 127 + 128 words x 2^20 = 1,073,742,464 bytes, slotWords 129 throws, on both ends", T, () => {
  assert.deepEqual(bytesOf(NS, 2 ** 20, 127, 128, "i32"), [1073742464, 1073742464]);
  assert.deepEqual(bytesOf(NS, 2 ** 19, 127, 128, "f64"), [1073742464, 1073742464]);
  assert.deepEqual(bytesOf(NS, 2 ** 20, 127, 129, "i32"), [TOO_BIG, TOO_BIG]);
  assert.deepEqual(bytesOf(NS, 2 ** 19, 127, 129, "f64"), [TOO_BIG, TOO_BIG]);
});
test("B5a A8 control: splitLimit (a limit on the slab alone) -> slotWords 129 gives 1,077,936,768 and does not throw", T, async () => {
  const M = await mutant("splitLimit");
  assert.deepEqual(bytesOf(M, 2 ** 20, 127, 129, "i32"), [1077936768, 1077936768]);
  assert.deepEqual(bytesOf(M, 2 ** 19, 127, 129, "f64"), [1077936768, 1077936768]);
});

// ---- A9, last bullet: what a finished lane keeps alive ----
// off() leaves the listener (a transport that does so), so everything the listener's closure still holds stays: after each teardown path the
// SAB must go. One path per `sv = null` in the engine. "live" is never torn down and must stay; "witness" is a SAB nobody holds: if it is still there,
// the gc() did not do its work and no row of that reading counts.
const A9_LAY = { capacity: 4, words: 1, slotWords: 2 };
function leakyWire() {
  const w = wire(true);
  for (const e of [w.a, w.b]) { const on = e.on; e.on = (t, f) => { on(t, f); return () => {}; }; }
  return w;
}
const a9Pair = (M, w) => {
  const c = M.mailbox(w.b, A9_LAY, { role: "consumer", onRecord() {} }), p = M.mailbox(w.a, A9_LAY, { role: "producer" });
  p.pushSlab([1, 2], 0, 2, [1], 0);
  return { c, p };
};
const refSab = (w) => { const r = new WeakRef(w.sab); w.sab = null; w.recs.length = 0; return r; };
const PATHS = {
  "the producer's dispose()": (M, keep) => { const w = leakyWire(), { c, p } = a9Pair(M, w); c.drain(); p.dispose(); const s = refSab(w); c.dispose(); keep.push(w, p); return s; },
  "the consumer's dispose()": (M, keep) => { const w = leakyWire(), { c, p } = a9Pair(M, w); c.drain(); c.dispose(); p.dispose(); const s = refSab(w); keep.push(w, c); return s; },
  "fail-closed stop": (M, keep) => { const w = leakyWire(), { c, p } = a9Pair(M, w); w.b.emit(REC, { id: 0, gen: 1, r: null }); p.dispose(); const s = refSab(w); keep.push(w, c); return s; },
  "a transfer producer adopted": (M, keep) => {
    const w = leakyWire(), { c, p } = a9Pair(M, w);
    c.drain(); p.dispose();
    const s = refSab(w);
    keep.push(w, c, M.mailbox(w.a, A9_LAY, { role: "producer", mode: "transfer" }));
    return s;
  },
  "the consumer's constructor throws": (M, keep) => {
    const w = leakyWire(), p = M.mailbox(w.a, A9_LAY, { role: "producer" });
    w.cpost = (t) => { if (t === HELLO) throw new Error("hello"); };
    assert.throws(() => M.mailbox(w.b, A9_LAY, { role: "consumer", onRecord() {} }), /hello/);
    w.cpost = null;
    const s = refSab(w);
    p.dispose();
    keep.push(w);
    return s;
  },
  live: (M, keep) => { const w = leakyWire(), { c, p } = a9Pair(M, w); const s = refSab(w); keep.push(w, c, p); return s; },
  witness: () => new WeakRef(new SharedArrayBuffer(1024)),
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// Three settles before any retention read, never two: on a loaded host an object can need the third (LEDGER D6).
async function settle3() { await turn(); for (let i = 0; i < 3; i++) { globalThis.gc(); await sleep(50); } }
async function sabsAlive(M) {
  const keep = [], refs = Object.keys(PATHS).map((k) => [k, PATHS[k](M, keep)]);
  await settle3();
  const o = refs.filter(([, r]) => r.deref() !== undefined).map(([k]) => k);
  assert.ok(keep.length > 0);
  return o;
}
// 5 fallback records delivered and a 6th that is not, on a lane that lives on.
async function arraysAlive(M) {
  const w = wire(true), lay = { ...A9_LAY, capacity: 8 }, seen = [], keep = [w];
  (() => {
    const c = M.mailbox(w.b, lay, { role: "consumer", mode: "transfer", onRecord(v) { seen.push(new WeakRef(v)); } }), p = M.mailbox(w.a, lay, { role: "producer", mode: "transfer" });
    for (let i = 0; i < 5; i++) p.pushSlab([1, 2], 0, 2, [1], 0);
    c.drain();
    p.pushSlab([1, 2], 0, 2, [1], 0);
    seen.push(new WeakRef(w.recs[5]));
    w.recs.length = 0;
    keep.push(c, p);
  })();
  await settle3();
  const alive = seen.map((r) => r.deref() !== undefined);
  assert.equal(keep[1].pending, 1, "the lane lives");
  return { delivered: alive.slice(0, 5).filter(Boolean).length, waiting: alive[5] };
}
// `npm test` has no gc(): the first A9 test then runs this file again with it, once, and each A9 test looks for its own "ok" line there.
// It fails when that run was cut off, skipped the test, did not find it, or has no gc() either.
const A9 = "B5a A9";
let rerun = null;
const gcTest = (name, run) => test(A9 + name, T_LONG, async () => {
  if (typeof globalThis.gc === "function") { await run(); return; }
  assert.equal(process.env.LW_MB_GC_RERUN, undefined, "A9: no gc() in the re-run either");
  if (rerun === null) {
    rerun = spawnSync(process.execPath, ["--expose-gc", "--test-reporter=tap", "--test-name-pattern=" + A9, fileURLToPath(import.meta.url)],
      { encoding: "utf8", timeout: 60000, killSignal: "SIGKILL", env: { ...process.env, NODE_TEST_CONTEXT: undefined, LW_MB_GC_RERUN: "1" } });
  }
  assert.equal(rerun.error, undefined, "A9: the re-run: " + rerun.error);
  const lines = rerun.stdout.split(/\r?\n/).filter((l) => /^(not )?ok \d+ - /.test(l) && l.includes(A9 + name));
  assert.deepEqual(lines.map((l) => l.replace(/ \d+ /, " ")), ["ok - " + A9 + name], rerun.stdout + rerun.stderr);
});
gcTest(": the SAB goes after each of 5 teardown paths, although off() leaves its listener", async () => {
  assert.deepEqual(await sabsAlive(NS), ["live"]);
});
gcTest(": a delivered fallback array goes while the lane lives, one that waits stays", async () => {
  assert.deepEqual(await arraysAlive(NS), { delivered: 0, waiting: true });
});
const svControl = (name, what, want) => gcTest(" control: " + name + " (" + what, async () => {
  assert.deepEqual(await sabsAlive(await mutant(name)), [...want, "live"]);
});
const [P_DISPOSE, C_DISPOSE, KILL, ADOPT, CATCH] = Object.keys(PATHS);
svControl("svKept", "no sv = null in the consumer's dispose()) -> the SAB stays", [P_DISPOSE, C_DISPOSE]);
svControl("svDrop", "no sv = null in drop(), the producer's end) -> the SAB stays on all 5 paths", [P_DISPOSE, C_DISPOSE, KILL, ADOPT, CATCH]);
svControl("svKill", "no sv = null in kill()) -> the SAB stays after a fail-closed stop", [KILL]);
svControl("svAdopt", "no sv = null in adopt()) -> the SAB stays under a transfer producer", [ADOPT]);
svControl("svCatch", "no sv = null in the constructor's catch) -> the SAB stays after that throw", [CATCH]);
gcTest(" control: ringKept (a delivered array stays in its slot) -> 5 of 5 alive", async () => {
  assert.deepEqual(await arraysAlive(await mutant("ringKept")), { delivered: 5, waiting: true });
});
