// test/torture/mailbox-alloc.mjs -- the mailbox allocation tier (decisions/0003
// T-04, T-05 C9), and the GC lane of any tier (gcTier(): M9's rows, T6's and M15's).
// Registered by test/torture.mjs; also its own worker entry (workerData.mode "probe",
// part "l9" or "gc").
//
//   M9  L9, m9Retention(), in torture's retention child (no JIT): what push(),
//       pushSlab() and drain() RETAIN, per isolate. Main and 4 workers run
//       measureOps at the same time, each worker on its own transport
//       with one fixed lane and one slab lane per direction (i32 to isolates 1-2,
//       f64 to 3-4). Window 1: main pushes, the workers drain. Window 2:
//       main drains, the workers push. Window 3 is window 2 with one Set entry
//       kept per op on main (C9) and in each worker (C9w): all 5 must fail.
//       Windows 4-6 are windows 1-3 on the slab lanes: pushSlab() of len
//       i % 5 (0 to 4 payload elements, slot 4) in place of push().
//       GC lane, m9Gc(), in torture's gc child (JIT on): what they allocate
//       and drop. Main and worker 1 each run every branch of ROWS on one thread and
//       count the GC events of a window `gc(); T_OPS ops; gc();`. The window is
//       synchronous, and only what lies between its first and its last forced GC counts. One
//       boxed double per op and one object per op must fail it, and the same boxed
//       double must pass L9's gate (in the retention child, isolates 0 and 1): that
//       is what this lane is for.
//       The child pins the new space to 1 MB (--max-semi-space-size=1): the number
//       of scavenges is the bytes allocated over its size. V8 can grow it to 64 MB;
//       then a whole window of boxes fits in it, and 0 events prove nothing.
//   T6 GC  t6Gc(), in the gc child too: the frame channel in shared mode, one op =
//       produce() + read(). It allocates nothing, so 0 minor and 0 major, on main and in
//       worker 1. Controls: one boxed double per op ("minor"), and one gc() in the middle of
//       the window ("major", exactly 1). The transfer mode makes a new view per frame on each
//       side by design: no gate on its collections.
//
// What it cannot see:
//   - in L9, the optimized code: the judged code is the interpreter's. The flags are
//     checked as asked for (jitWhy(), harness.mjs), not what V8 made of them;
//   - the fallback (it allocates one typed array per record by design), a notify
//     that wakes a real waiter, positions past 2^30 and the wrap, full(false),
//     fbGate(), seal(), kill();
//   - objects the optimizing compiler removes, and what the code allocates
//     before it is optimized (the warm-up runs until a round has 0 GC events, at
//     most 8 rounds). On f64 the lane's own copy loops, and slabDrain()'s read of the
//     length, make a number of 16 B per element until then: where V8 compiles very late,
//     ok-f64 and slab-f64 are red with no fault;
//   - garbage too small to fill the new space once in a window: under 1 MB, about
//     0.26 B/op, reads 0;
//   - other record sizes: W is 4 in every lane, and a slab lane's slot is 4 too;
//   - in L9's slab windows, the payload: no value delivered is checked (the
//     tally counts records), and only slot 4 and len 0 to 4 run;
//   - in L9's slab windows, a leak on pushSlab()'s FULL return: it is seen only
//     as far as FULL happens, and how often it does depends on scheduling;
//   - a major GC inside an L9 window: measureOps reads its summary before the
//     observer runs, so L9 does not judge it. The GC lane's major leg holds that
//     rule, and its control is T6 GC's;
//   - in T6 GC, a read() with nothing new or before the first frame, hasNew, produce() that
//     returns false, a frame that nobody reads, readInto(), the Float32Array frames of a
//     stride channel, and a producer on another thread;
//   - in L9, a leak of 8 B/op or less on average: one small object every 8th op
//     passes;
//   - what an L9 reading would have said when it ended below its start: there is
//     no number. That isolate reads again, at most 2 more times, never after a
//     pass or a fail (retention(), harness.mjs); if every reading did, the tier
//     fails. The verdict, ops and moved are the last reading's.
// So a pass reads "the reading is <= 8 B/op" and "0 GC events", nothing more.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own exact reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker, MessageChannel, parentPort, workerData } from "node:worker_threads";
import { PerformanceObserver, constants as PERF } from "node:perf_hooks";
import { fileURLToPath, pathToFileURL } from "node:url";
import { mailbox, frameChannel } from "../../Worker.js";
import { pairTyped, syncPair, nodeThreadTransport, retention, pinWhy } from "./harness.mjs";
import * as L from "./mb-layout.mjs";
import { LIMIT_MS, until } from "./mb-entry.mjs";

const SELF = fileURLToPath(import.meta.resolve("./mailbox-alloc.mjs"));

const log = (s) => process.stderr.write(s + "\n");
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const immediate = () => new Promise((r) => setImmediate(r));

const CAP = 64, W = 4, SLOT_W = 4;
const WORKERS = 4, ISOLATES = 1 + WORKERS;     // isolate 0 is main
const typeOf = (isolate) => (isolate <= 2 ? "i32" : "f64");

// L9: PRE unmeasured ops, then one judged reading (read again only after a shrunk
// window: retention()). A Set, a Map or an array grows in steps; 100,000 ops are
// enough to contain one.
const PRE = 20000, L9_WARM = 2000, L9_OPS = 100000;
const MAX_BYTES = 8, KEPT_BYTES = 12;          // the gate; the least a control may read
const WINDOWS = [
  { name: "push/drain", main: "push", worker: "drain", keep: false },
  { name: "drain/push", main: "drain", worker: "push", keep: false },
  { name: "drain/push kept", main: "drain", worker: "push", keep: true },
  { name: "slab push/drain", main: "spush", worker: "sdrain", keep: false },
  { name: "slab drain/push", main: "sdrain", worker: "spush", keep: false },
  { name: "slab drain/push kept", main: "sdrain", worker: "spush", keep: true },
];

// GC lane.
export const T_OPS = 4000000;
const GC_ISOLATES = 2, GC_MIN = 3;
// The least minor GCs of the box row, ceil(T_OPS x 16 B / 1.5 MB): a 1 MB new space reads 61 or 62, 2 MB reads 30.
const BOX_MIN = 41;
const WARM_OPS = 200000, WARM_MAX = 8, SETTLE_TURNS = 1000, LATE_TURNS = 4;
const { NODE_PERFORMANCE_GC_MINOR: MINOR, NODE_PERFORMANCE_GC_MAJOR: MAJOR, NODE_PERFORMANCE_GC_FLAGS_FORCED: FORCED } = PERF;

// ctl words. READY + i and DONE + i belong to isolate i.
const CTL_WORDS = 24, GO = 0, ERR = 1, IDLE = 2, READY = 8, DONE = 16;   // IDLE is never written
const OPS = 0, MOVED = 1;                      // tally words

function fail(msg) { return new Error(msg); }

function signal(ctl, idx, v) {
  Atomics.store(ctl, idx, v);
  Atomics.notify(ctl, idx);
}

/** Lane ids a transport still holds. */
const idsOn = ({ __lwMb: m }) => (m ? m.producer.size + m.consumer.size : 0);

// ---------------------------------------------------------------------------
// Shared predicates.
// ---------------------------------------------------------------------------
const ranWhy = (r) => (r.ran ? "" : "ran false" + (r.err ? ": " + r.err : ""));

/** One retention report. The verdict is the last leg: "verdict fail" means every run condition held. */
export function probeWhy(r) {
  if (!r) return "no report";
  if (!r.gcFn) return "gcFn false";
  if (!r.ran) return ranWhy(r);
  if (r.ops !== L9_OPS) return "ops " + r.ops + " != " + L9_OPS;
  if (!(r.moved >= L9_WARM + L9_OPS)) return "moved " + r.moved + " < " + (L9_WARM + L9_OPS);
  if (!Number.isFinite(r.bytesPerOp)) return "bytesPerOp " + r.bytesPerOp;
  return r.verdict === "pass" ? "" : "verdict " + r.verdict;
}

/** One GC-lane report. */
export function gcWhy(r) {
  if (!r) return "no report";
  if (!r.ran) return ranWhy(r);
  if (r.marks !== 2) return "marks " + r.marks + " != 2";
  if (r.ops !== T_OPS) return "ops " + r.ops + " != " + T_OPS;
  if (r.hits !== T_OPS) return "hits " + r.hits + " != " + T_OPS;
  for (const kind of ["minor", "major", "other"]) {
    if (r[kind] !== 0) return kind + " GC in the window";
  }
  return "";
}

/** One report from each of isolates 0 .. n - 1; then every isolate `why` rejects, by name. */
export function reportsWhy(list, n, why) {
  if (list.length !== n) return "reports " + list.length + " != " + n;
  for (let i = 0; i < n; i++) {
    const c = list.filter((r) => r.isolate === i).length;
    if (c !== 1) return "isolate " + i + " reported " + c + " times";
  }
  return list.map((r) => [r.isolate, why(r)]).filter(([, w]) => w !== "").map(([i, w]) => "isolate " + i + ": " + w).join("; ");
}

/** "" when a control failed with exactly the reason it must fail with. */
export function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

/** C9 / C9w: only the verdict may fail, and by at least KEPT_BYTES per op. */
export const keptWhy = (r) => controlWhy(probeWhy(r), "verdict fail") ||
  (r.bytesPerOp >= KEPT_BYTES ? "" : "bytesPerOp " + r.bytesPerOp + " < " + KEPT_BYTES);

/** The box and object rows: only the minor leg may fail, and not by one stray scavenge. */
export const dropsWhy = (r) => controlWhy(gcWhy(r), "minor GC in the window") ||
  (r.minor >= GC_MIN ? "" : "minor " + r.minor + " < " + GC_MIN);

/** The box row also shows the size V8 used: pinWhy() sees only the flag. */
export const boxWhy = (r) => dropsWhy(r) ||
  (r.minor >= BOX_MIN ? "" : "minor " + r.minor + " < " + BOX_MIN + " (new space is not 1 MB)");

/** The row with one gc() in its window: only the major leg may fail, and it sees that one. */
export const majorWhy = (r) => controlWhy(gcWhy(r), "major GC in the window") ||
  (r.major === 1 ? "" : "major " + r.major + " != 1");

/** Wait for n reports in `box`. */
export async function take(box, n, limit, what, check) {
  const deadline = Date.now() + limit;
  while (box.length < n) {
    if (check) check(what);
    if (Date.now() > deadline) throw fail(what + ": " + box.length + " of " + n + " reports in " + limit + " ms (FAIL timeout)");
    await immediate();
  }
}

// ---------------------------------------------------------------------------
// L9, both threads.
// ---------------------------------------------------------------------------
function fillSrc(type, records) {
  const src = type === "f64" ? new Float64Array(records * W) : new Int32Array(records * W);
  for (let k = 0; k < src.length; k++) src[k] = type === "f64" ? k + 0.5 : k;
  return src;
}

/**
 * Run one op under the retention gate, after `pre` unmeasured ones. `op` counts
 * itself and what it moved in `tally`; `reset` clears that before each reading, so
 * both belong to the judged one. `n` = readings taken.
 */
export function probe(isolate, window, op, tally, pre, reset) {
  const r = { isolate, window, ran: false, gcFn: typeof globalThis.gc === "function", ops: 0, moved: 0,
    n: 0, bytesPerOp: null, verdict: "", err: "" };
  try {
    for (let i = 0; i < pre; i++) op(i);
    const { m, rep, n } = retention(op, { ops: L9_OPS, warmup: L9_WARM, stabilize: true },
      { maxBytesPerOp: MAX_BYTES }, reset);
    r.ops = tally[OPS] - L9_WARM;
    r.moved = tally[MOVED];
    r.bytesPerOp = m.bytesPerOp;
    r.verdict = rep.verdict;
    r.n = n;
    r.ran = true;
  } catch (e) {
    r.err = e.message;
  }
  return r;
}

/**
 * One isolate's side of L9. `ends` is [{ peer, t, type }]: one transport per
 * peer, with a lane each way (id 1 main -> worker, id 2 worker -> main), and a
 * slab lane each way (id 3 main -> worker, id 4 worker -> main; slot SLOT_W). An
 * op is one push (spush: one pushSlab() of len i % (SLOT_W + 1), 0 to 4) that
 * returns OK or one drain() that delivers at least one record.
 * It starts at lane i & m; FULL and empty move on to the next lane and never
 * count, so one descheduled worker does not stop main.
 */
function l9Side(isolate, ctl, ends) {
  const tally = new Int32Array(2), m = ends.length - 1;   // 1 or 4 ends
  // C9 / C9w: while `keeping`, every op adds one entry to `kept`.
  const kept = new Set();
  let keeping = false, misses = 0, deadline = 0;
  const onRecord = () => { tally[MOVED]++; };
  const lanes = ends.map(({ peer, t, type }) => {
    const layout = { capacity: CAP, words: W, type }, down = isolate === 0;
    const slab = { capacity: CAP, words: W, type, slotWords: SLOT_W };
    return { peer, src: fillSrc(type, 1),
      prod: mailbox(t, layout, { role: "producer", mode: "shared", id: down ? 1 : 2 }),
      cons: mailbox(t, layout, { role: "consumer", mode: "shared", id: down ? 2 : 1, onRecord }),
      sprod: mailbox(t, slab, { role: "producer", mode: "shared", id: down ? 3 : 4 }),
      scons: mailbox(t, slab, { role: "consumer", mode: "shared", id: down ? 4 : 3, onRecord }) };
  });
  // Every 1024th miss: stop if a peer stopped or the window is out of time, else
  // give the core away for 50 us.
  const nap = () => {
    if ((++misses & 1023) !== 0) return;
    const e = Atomics.load(ctl, ERR);
    if (e !== 0) throw fail("isolate " + (e - 1) + " stopped");
    if (Date.now() > deadline) throw fail("window not done in 30 s (FAIL timeout)");
    Atomics.wait(ctl, IDLE, 0, 0.05);
  };
  const ops = {
    push(i) {
      let x = lanes[i & m], r = x.prod.push(x.src, 0);
      for (let j = i + 1; r === mailbox.FULL; j++) {
        nap();
        x = lanes[j & m];
        r = x.prod.push(x.src, 0);
      }
      if (r !== mailbox.OK) throw fail("push returned " + r);
      tally[OPS]++;
      tally[MOVED]++;
      if (keeping) kept.add(kept.size);
    },
    drain(i) {
      for (let j = i; lanes[j & m].cons.drain() === 0; j++) nap();
      tally[OPS]++;
      if (keeping) kept.add(kept.size);
    },
    spush(i) {
      const len = i % (SLOT_W + 1);
      let x = lanes[i & m], r = x.sprod.pushSlab(x.src, 0, len, x.src, 0);
      for (let j = i + 1; r === mailbox.FULL; j++) {
        nap();
        x = lanes[j & m];
        r = x.sprod.pushSlab(x.src, 0, len, x.src, 0);
      }
      if (r !== mailbox.OK) throw fail("pushSlab returned " + r);
      tally[OPS]++;
      tally[MOVED]++;
      if (keeping) kept.add(kept.size);
    },
    sdrain(i) {
      for (let j = i; lanes[j & m].scons.drain() === 0; j++) nap();
      tally[OPS]++;
      if (keeping) kept.add(kept.size);
    },
  };
  const isDone = (i, k) => Atomics.load(ctl, DONE + i) >= k;
  const allDone = (k) => { for (let i = 0; i < ISOLATES; i++) if (!isDone(i, k)) return false; return true; };
  const stop = (r, msg) => { r.ran = false; r.err = msg; Atomics.compareExchange(ctl, ERR, 0, 1 + isolate); };
  return {
    lanes,
    attached: () => lanes.every((x) => x.prod.attached && x.cons.attached && x.sprod.attached && x.scons.attached),
    /** Window k: the measured ops, then the same work unmeasured until every isolate has measured. */
    run(k) {
      const { name, keep, ...does } = WINDOWS[k - 1], what = does[isolate === 0 ? "main" : "worker"];
      deadline = Date.now() + LIMIT_MS;
      keeping = keep;                          // in the PRE ops too, as a leak would
      const r = probe(isolate, name, ops[what], tally, PRE, () => { tally.fill(0); });
      keeping = false;
      kept.clear();
      if (!r.ran) stop(r, r.err);
      signal(ctl, DONE + isolate, k);
      try {
        let len = 0;
        while (r.ran && !allDone(k)) {
          let moved = 0;
          for (const x of lanes) {
            if (isDone(x.peer, k)) continue;
            if (what === "push") { if (x.prod.push(x.src, 0) === mailbox.OK) moved++; }
            else if (what === "spush") { if (x.sprod.pushSlab(x.src, 0, len, x.src, 0) === mailbox.OK) { moved++; len = len === SLOT_W ? 0 : len + 1; } }
            else moved += (what === "drain" ? x.cons : x.scons).drain();
          }
          if (moved === 0) nap();
        }
      } catch (e) {
        if (Atomics.load(ctl, ERR) === 0) stop(r, e.message);   // else the peer that stopped says why
      }
      return r;
    },
  };
}

// ---------------------------------------------------------------------------
// The GC lane, one thread.
// ---------------------------------------------------------------------------
const pushAt = (x, i) => x.prod.push(x.src, (i & (CAP - 1)) * W);
const fourth = (x, i) => { if ((i & 3) === 3) x.cons.drain(); };

const okOp = (x) => (i) => {
  const r = pushAt(x, i);
  fourth(x, i);
  return r === mailbox.OK ? 1 : 0;
};

// 0 to SLOT_W slot words, and W fixed ones.
const pushSlabAt = (x, i) => x.prod.pushSlab(x.src, (i & (CAP - 1)) * W, i % (SLOT_W + 1), x.src, (i & (CAP - 1)) * W);
const slabOp = (x) => (i) => {
  const r = pushSlabAt(x, i);
  fourth(x, i);
  return r === mailbox.OK ? 1 : 0;
};

// op(x) returns the op; the op returns 1 when it took the branch the row is for.
const LANES = [
  { name: "ok-i32", type: "i32", op: okOp },
  { name: "ok-f64", type: "f64", op: okOp },
  // CAP 1: every push finds no free slot in its copy of HEAD and re-reads it.
  { name: "reread", type: "i32", cap: 1, op: (x) => (i) => {
    const r = pushAt(x, i), copied = x.h[L.HEADC] === x.h[L.HEAD];
    x.cons.drain();
    return r === mailbox.OK && copied ? 1 : 0;
  } },
  // Never drained: the warm-up fills the ring.
  { name: "full", type: "i32", op: (x) => (i) => (pushAt(x, i) === mailbox.FULL ? 1 : 0) },
  { name: "empty", type: "i32", op: (x) => () => (x.cons.drain() === 0 && x.cons.attached ? 1 : 0) },
  { name: "armed", type: "i32", init: (x) => { Atomics.store(x.h, L.ARMED, 1); }, op: (x) => (i) => {
    const r = pushAt(x, i), armed = x.h[L.ARMED] === 1;
    fourth(x, i);
    return r === mailbox.OK && armed ? 1 : 0;
  } },
  { name: "retired", type: "i32", init: (x) => { x.prod.dispose(); },
    op: (x) => (i) => (pushAt(x, i) === mailbox.RETIRED ? 1 : 0) },
  { name: "slab-i32", type: "i32", slotWords: SLOT_W, op: slabOp },
  { name: "slab-f64", type: "f64", slotWords: SLOT_W, op: slabOp },
];

// The controls: a clean op plus one allocation per op. `cell` is a generic array, so
// a double stored in it is a new heap number; a variable or an object field may
// be updated in place.
const cell = [{}, 0];
const boxed = (op) => (i) => { cell[1] = i + 0.5; return op(i); };
/** One gc() in the middle of the judged window; no warm-up reaches it. */
const collected = (op) => (i) => { if (i === T_OPS / 2) globalThis.gc(); return op(i); };
const BOX = { name: "box", type: "i32", op: (x) => boxed(okOp(x)) };
const OBJECT = { name: "object", type: "i32", op: (x) => {
  const ok = okOp(x);
  return (i) => { cell[1] = { i }; return ok(i); };
} };
const BLIND = "box under L9's gate";

/** Build a row's lane, send one record through it for its SAB, hand it to `body`, dispose it. */
async function withLane({ name, type, cap = CAP, slotWords, init, op }, body) {
  const [pt, ct] = pairTyped(), layout = { capacity: cap, words: W, type }, acc = new Int32Array(1);
  const x = { prod: null, cons: null, src: fillSrc(type, CAP), h: null };
  if (slotWords !== undefined) layout.slotWords = slotWords;
  try {
    // The callback reads a record through Int32 views, made once: code that is not optimized yet makes a number of 16 B
    // for each element it reads from a Float64Array, and that would be the test's, not the lane's. `hi`: the word it reads.
    let sab = null, rec = null, slots = null;
    const k = type === "f64" ? 2 : 1, hi = k - 1, ints = (v) => new Int32Array(v.buffer, v.byteOffset, v.length * k);
    x.prod = mailbox(pt, layout, { role: "producer", mode: "shared" });
    x.cons = mailbox(ct, layout, { role: "consumer", mode: "shared", onRecord: slotWords === undefined ? (v, off) => {
      if (sab === null) { sab = v.buffer; rec = ints(v); }
      acc[0] ^= rec[off * k + hi];
    } : (v, off, len, m, at) => {
      if (sab === null) { sab = v.buffer; rec = ints(v); slots = ints(m); }
      acc[0] ^= rec[off * k + hi] ^ len ^ slots[at * k + hi];
    } });
    await until(() => x.prod.attached && x.cons.attached, "M9 " + name + " attach");
    if ((slotWords === undefined ? pushAt : pushSlabAt)(x, 0) !== mailbox.OK || x.cons.drain() !== 1) throw fail("the first record was not delivered");
    x.h = L.hdr(sab);
    if (init) init(x);
    return await body(op(x));
  } finally {
    if (x.prod !== null) x.prod.dispose();
    if (x.cons !== null) x.cons.dispose();
    if (idsOn(pt) + idsOn(ct) !== 0) throw fail("M9 " + name + ": a transport still holds a lane id after dispose()");
  }
}

// The rows of a GC lane, { name, use, why? }: `use(body)` builds what it needs, returns
// `await body(op)` and cleans up; `why` is there for a control only (gcTier()).
const laneRow = (row, why) => ({ name: row.name, use: (body) => withLane(row, body), why });
export const M9_GC = [...LANES.map((row) => laneRow(row)), laneRow(BOX, boxWhy), laneRow(OBJECT, dropsWhy)];

/** A frame channel in shared mode; make(op) is the op of the row, op = produce() + read(). */
const frameRow = (name, make, why) => ({ name, why, use: async (body) => {
  const [pt, ct] = syncPair(true), layout = { bytes: 8192 };
  const prod = frameChannel(pt, layout, { role: "producer", mode: "shared" });
  const cons = frameChannel(ct, layout, { role: "consumer", mode: "shared" });
  // A byte channel: code that is not optimized yet makes a number of 16 B for each element it reads from a
  // Float32Array, so this row's own check would allocate. An element of a Uint8Array is a small integer.
  let v = 0;
  const fill = (f) => { f[0] = v; };
  try {
    if (cons.mode !== "shared") throw fail("the consumer is in " + cons.mode + " mode");
    return await body(make(() => {
      v++;
      const sent = prod.produce(fill), f = cons.read();
      return sent && f !== null && f[0] === (v & 255) ? 1 : 0;
    }));
  } finally { prod.dispose(); cons.dispose(); }
} });
export const T6_GC = [frameRow("frame", (op) => op), frameRow("frame box", boxed, boxWhy), frameRow("frame major", collected, majorWhy)];

/** The judged block. Nothing else can run on this thread between the two forced GCs. */
function block(op, n, out) {
  let i = 0, hits = 0;
  globalThis.gc();
  for (; i < n; i++) hits = (hits + op(i)) | 0;
  globalThis.gc();
  out.ops = i;
  out.hits = hits;
}

/**
 * What the gc entries of one window say. `marks`: its first and its last forced GC, 2 when both are there. Between them
 * every entry counts, a forced one too: only the op can have made it. maxMs: the longest of those.
 */
function countGc(entries) {
  const n = { marks: 0, minor: 0, major: 0, other: 0, maxMs: 0 }, forced = ({ detail }) => (detail.flags & FORCED) !== 0;
  const first = entries.findIndex(forced), last = entries.findLastIndex(forced);
  if (first < 0) return n;
  n.marks = first === last ? 1 : 2;
  for (const { detail, duration } of entries.slice(first + 1, last)) {
    n[detail.kind === MINOR ? "minor" : detail.kind === MAJOR ? "major" : "other"]++;
    n.maxMs = Math.max(n.maxMs, duration);
  }
  return n;
}

async function gcWindow(seen, op, n) {
  const out = { ops: 0, hits: 0, turns: 0 };
  seen.length = 0;
  block(op, n, out);
  for (; countGc(seen).marks < 2 && out.turns < SETTLE_TURNS; out.turns++) await immediate();
  for (let k = 0; k < LATE_TURNS; k++) await immediate();
  return Object.assign(out, countGc(seen));
}

async function gcRow(isolate, seen, row) {
  const r = { isolate, window: row.name, ran: false, warm: 0, err: "" };
  try {
    await row.use(async (op) => {
      for (let events = 1; events !== 0 && r.warm < WARM_MAX; r.warm++) {
        const w = await gcWindow(seen, op, WARM_OPS);
        events = w.minor + w.major + w.other;
      }
      Object.assign(r, await gcWindow(seen, op, T_OPS));
    });
    r.ran = true;
  } catch (e) {
    r.err = e.message;
  }
  return r;
}

/** Every row of the list on this isolate. */
async function gcLane(isolate, rows, report) {
  const seen = [];                             // the gc entries of one window
  const obs = new PerformanceObserver((list) => { seen.push(...list.getEntries()); });
  obs.observe({ entryTypes: ["gc"] });
  try {
    for (let k = 0; k < LATE_TURNS; k++) await immediate();   // entries of GCs before this lane
    for (const row of rows) report(await gcRow(isolate, seen, row));
  } finally {
    obs.disconnect();
  }
}

/** The list `name` that the file `module` exports, in this thread. */
const rowsOf = async (module, name) => (await import(pathToFileURL(module).href))[name];

/** The box once more, under L9's gate, which must pass it: it keeps nothing. In the retention child, after L9. */
function boxReading(isolate) {
  const tally = new Int32Array(2);
  return withLane(BOX, (op) => probe(isolate, BLIND, (i) => { tally[MOVED] += op(i); tally[OPS]++; },
    tally, WARM_OPS, () => { tally.fill(0); }));
}

// ---------------------------------------------------------------------------
// M9.
// ---------------------------------------------------------------------------
const ofWindow = (box, name) => box.filter((r) => r.window === name).sort((a, b) => a.isolate - b.isolate);

/** Windows 1 to 6; returns the number of reports judged. */
async function l9(side, ctl, box, check) {
  let k = 0, judged = 0;
  while (k < WINDOWS.length && Atomics.load(ctl, ERR) === 0) {
    k++;
    const what = "M9 L9 " + WINDOWS[k - 1].name;
    await until(() => {
      for (let i = 1; i < ISOLATES; i++) if (Atomics.load(ctl, READY + i) < k) return false;
      return true;
    }, what, check);
    signal(ctl, GO, k);
    box.push(side.run(k));
    await take(box, k * ISOLATES, LIMIT_MS, what, check);
  }
  const bad = [];
  for (const { name, keep } of WINDOWS.slice(0, k)) {
    const list = ofWindow(box, name);
    judged += list.length;
    log("    M9 L9 " + name + ": B/op=" + list.map((r) => (r.bytesPerOp === null ? "none" : r.bytesPerOp.toFixed(2))).join("/") +
      " verdict=" + list.map((r) => r.verdict).join("/") + " moved=" + list.map((r) => r.moved).join("/") +
      " n=" + list.map((r) => r.n).join("/") + " largest n=" + Math.max(...list.map((r) => r.n)));
    const why = reportsWhy(list, ISOLATES, keep ? keptWhy : probeWhy);
    if (why !== "") bad.push((keep ? "control C9 / C9w, " : "") + name + ": " + why);
  }
  if (bad.length !== 0) throw fail("M9 L9 " + bad.join(" | "));
  if (k !== 6) throw fail("M9 L9: " + k + " windows judged, not 6");
  return judged;
}

/** The box readings; returns the number of reports judged. */
function judgeBox(box) {
  const list = ofWindow(box, BLIND);
  log("    M9 " + BLIND + ": B/op=" +
    list.map((r) => (r.bytesPerOp === null ? "none" : r.bytesPerOp.toFixed(2))).join("/") +
    " verdict=" + list.map((r) => r.verdict).join("/") + " n=" + list.map((r) => r.n).join("/") +
    " largest n=" + Math.max(...list.map((r) => r.n)));
  const why = reportsWhy(list, GC_ISOLATES, probeWhy);
  if (why !== "") throw fail("M9 " + BLIND + ": " + why);
  if (box.length !== GC_ISOLATES) throw fail("M9 " + BLIND + ": " + list.length + " reports judged of " + box.length + ", not 2");
  return list.length;
}

/**
 * A GC lane's reports: { got: "<clean>+<controls>" reports judged, gc: what the clean rows collected }. The error it
 * throws has `gc` too, null when a clean row was not measured.
 */
function judgeGc(tag, rows, box) {
  const bad = [], per = (list, f) => list.map(f).join("/"), gc = { major: 0, minor: 0, maxMs: 0 };
  let clean = 0, controls = 0, read = true;    // read: every clean row was measured, on each isolate
  for (const { name, why } of rows) {
    const list = ofWindow(box, name);
    log("    " + tag + " " + name + ": hits=" + per(list, (r) => r.hits) + " minor=" + per(list, (r) => r.minor) +
      " major=" + per(list, (r) => r.major) + " other=" + per(list, (r) => r.other) + " marks=" + per(list, (r) => r.marks) +
      " warm=" + per(list, (r) => r.warm) + " turns=" + per(list, (r) => r.turns));
    const w = reportsWhy(list, GC_ISOLATES, why || gcWhy);
    if (w !== "") bad.push((why ? "control " : "") + name + ": " + w);
    if (why) { controls += list.length; continue; }
    clean += list.length;
    if (list.length !== GC_ISOLATES || list.some((r) => !r.ran || r.marks !== 2)) read = false;
    else for (const r of list) { gc.major += r.major; gc.minor += r.minor; gc.maxMs = Math.max(gc.maxMs, r.maxMs); }
  }
  if (box.length !== clean + controls) bad.push(clean + controls + " reports judged of " + box.length);
  if (bad.length !== 0) throw Object.assign(fail(tag + " " + bad.join(" | ")), { gc: read ? gc : null });
  return { got: clean + "+" + controls, gc };
}

/** Every leg of the predicates, on literal reports. In torture's own process. */
export async function m9Models() {
  const P = { isolate: 0, gcFn: true, ran: true, ops: 100000, moved: 102000, bytesPerOp: 0, verdict: "pass", err: "" };
  const E = (kind, flags = 0, duration = 1) => ({ detail: { kind, flags }, duration }), F = E(MAJOR, FORCED);
  const counted = (...list) => { const n = countGc(list); return [n.marks, n.minor, n.major, n.other, n.maxMs].join(); };
  const G = { isolate: 0, ran: true, marks: 2, ops: 4000000, hits: 4000000, minor: 0, major: 0, other: 0, err: "" };
  const five = (...ids) => ids.map((isolate) => ({ ...P, isolate }));
  const { port1, port2 } = new MessageChannel(), silent = [];
  port1.on("message", (r) => silent.push(r));
  let late = "";
  try { await take(silent, 1, 20, "silent port"); } catch (e) { late = e.message; } finally { port1.close(); port2.close(); }

  const lane = (p) => {
    const box = [0, 1].map((isolate) => ({ ...G, maxMs: 2, ...p, isolate, window: "x" }));
    try { judgeGc("M9 models", [{ name: "x" }], box); } catch (e) { return JSON.stringify(e.gc); }
    return "passed";
  };
  const clean = [probeWhy(P), gcWhy(G), reportsWhy(five(0, 1, 2, 3, 4), 5, probeWhy), boxWhy({ ...G, minor: 41 }),
    majorWhy({ ...G, major: 1 })];
  const controls = [
    [probeWhy(undefined), "no report"],
    [probeWhy({ ...P, gcFn: false, ran: false }), "gcFn false"],
    [probeWhy({ ...P, ran: false, ops: 0, err: "x" }), "ran false: x"],
    [probeWhy({ ...P, ops: 0, moved: 0 }), "ops 0 != 100000"],
    [probeWhy({ ...P, moved: 101999, bytesPerOp: null }), "moved 101999 < 102000"],
    [probeWhy({ ...P, bytesPerOp: null, verdict: "fail" }), "bytesPerOp null"],
    [probeWhy({ ...P, bytesPerOp: NaN, verdict: "fail" }), "bytesPerOp NaN"],
    [probeWhy({ ...P, verdict: "fail" }), "verdict fail"],
    [probeWhy({ ...P, verdict: "inconclusive" }), "verdict inconclusive"],
    [gcWhy(undefined), "no report"],
    [gcWhy({ ...G, ran: false, marks: 0 }), "ran false"],
    [gcWhy({ ...G, marks: 0, ops: 0 }), "marks 0 != 2"],
    [gcWhy({ ...G, marks: 1 }), "marks 1 != 2"],
    [gcWhy({ ...G, ops: 0, hits: 0 }), "ops 0 != 4000000"],
    [gcWhy({ ...G, hits: 3999999, minor: 1 }), "hits 3999999 != 4000000"],
    [gcWhy({ ...G, minor: 1, major: 1 }), "minor GC in the window"],
    [gcWhy({ ...G, major: 1, other: 1 }), "major GC in the window"],
    [gcWhy({ ...G, other: 1 }), "other GC in the window"],
    [reportsWhy(five(0, 1, 2, 3), 5, probeWhy), "reports 4 != 5"],
    [reportsWhy(five(0, 1, 2, 3, 3), 5, probeWhy), "isolate 3 reported 2 times"],
    [reportsWhy(five(0, 1, 2, 3, 5), 5, probeWhy), "isolate 4 reported 0 times"],
    [reportsWhy([...five(0, 1, 2, 3), { ...P, isolate: 4, verdict: "fail" }], 5, probeWhy), "isolate 4: verdict fail"],
    [keptWhy(P), "passed its predicate (decorative)"],
    [keptWhy({ ...P, ran: false }), "failed with 'ran false', not 'verdict fail'"],
    [keptWhy({ ...P, verdict: "fail", bytesPerOp: 11 }), "bytesPerOp 11 < 12"],
    [dropsWhy(G), "passed its predicate (decorative)"],
    [dropsWhy({ ...G, major: 1 }), "failed with 'major GC in the window', not 'minor GC in the window'"],
    [dropsWhy({ ...G, minor: 2 }), "minor 2 < 3"],
    [boxWhy({ ...G, minor: 40 }), "minor 40 < 41 (new space is not 1 MB)"],
    [majorWhy(G), "passed its predicate (decorative)"],
    [majorWhy({ ...G, major: 2 }), "major 2 != 1"],
    // countGc(): marks, minor, major, other, maxMs. A GC before the first forced one or after the last is not the op's.
    [counted(), "0,0,0,0,0"],
    [counted(E(MAJOR), F, E(MINOR)), "1,0,0,0,0"],
    [counted(E(MINOR), F, F, E(MAJOR)), "2,0,0,0,0"],
    [counted(F, E(MINOR, 0, 2), E(MINOR, 0, 5), E(MAJOR, 0, 3), E(0), F), "2,2,1,1,5"],
    [counted(F, E(MINOR), F, E(MINOR), F), "2,2,1,0,1"],
    // What a red lane says it collected: null when a clean row was not measured, which is not 0.
    [lane({ minor: 1 }), '{"major":0,"minor":2,"maxMs":2}'],
    [lane({ marks: 0 }), "null"],
    [lane({ ran: false }), "null"],
    [late, "silent port: 0 of 1 reports in 20 ms (FAIL timeout)"],
  ];
  const bad = clean.map((w, i) => (w === "" ? "" : "clean model " + i + ": " + w))
    .concat(controls.map(([got, want]) => (got === want ? "" : "'" + got + "' is not '" + want + "'")))   // controlWhy() is under test here
    .filter((w) => w !== "");
  log("    M9 models: clean=" + clean.length + " controls=" + controls.length + " bad=" + bad.length);
  if (bad.length !== 0) throw fail("M9 models: " + bad.join("; "));
  if (clean.length !== 5 || controls.length !== 40) throw fail("M9 models: " + clean.length + " + " + controls.length + " ran, not 5 + 40");
}

/**
 * Worker threads, each one `entry` with workerData { ...data, isolate, ctl, port }: their reports go to `box`, and
 * check() throws once one of them failed or ended.
 */
export function team(data, entry = SELF) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4), workers = [], ports = [], box = [];
  let err = null, ending = false;
  return {
    ctl: new Int32Array(ctlSab), box,
    check: (what) => { if (err) throw fail(what + ": " + err); },
    start(isolate) {
      const { port1, port2 } = new MessageChannel();
      const worker = new NodeWorker(entry,
        { workerData: { ...data, isolate, ctl: ctlSab, port: port2 }, transferList: [port2] });
      worker.on("error", (e) => { if (!err) err = "worker " + isolate + " error: " + e.message; });
      worker.on("exit", () => { if (!err && !ending) err = "worker " + isolate + " exited early"; });
      port1.on("message", (r) => { box.push(r); });
      workers.push(worker);
      ports.push(port1);
      return worker;
    },
    async end() {
      ending = true;
      for (const w of workers) await w.terminate();
      for (const p of ports) p.close();
    },
  };
}

/** L9 and the box reading, in the retention child. Returns the reports judged, "30+2". */
export async function m9Retention() {
  if (!SAB_OK) throw fail("M9 L9: no SharedArrayBuffer/Atomics (fail closed)");
  const { ctl, box, check, start, end } = team({ mode: "probe", part: "l9" }), ends = [];
  let side = null, judged = "";
  try {
    for (let isolate = 1; isolate < ISOLATES; isolate++) {
      ends.push({ peer: isolate, t: nodeThreadTransport(start(isolate)), type: typeOf(isolate) });
    }
    side = l9Side(0, ctl, ends);
    await until(side.attached, "M9 attach", check);
    judged += await l9(side, ctl, box, check);

    const extra = box.length - WINDOWS.length * ISOLATES;
    if (extra !== 0) throw fail("M9 L9: " + extra + " reports too many");
    box.length = 0;
    await until(() => Atomics.load(ctl, READY + 1) > WINDOWS.length, "M9 " + BLIND, check);
    signal(ctl, GO, WINDOWS.length + 1);
    box.push(await boxReading(0));
    await take(box, GC_ISOLATES, LIMIT_MS, "M9 " + BLIND, check);
    judged += "+" + judgeBox(box);
  } finally {
    await end();
    if (side !== null) {
      for (const { prod, cons, sprod, scons } of side.lanes) { prod.dispose(); cons.dispose(); sprod.dispose(); scons.dispose(); }
    }
  }
  const ids = ends.map(({ t }) => idsOn(t)).join();
  log("    M9 L9: reports judged " + judged + ", lane ids after dispose() " + ids);
  if (ids !== "0,0,0,0") throw fail("M9: lane ids after dispose() " + ids + " != 0,0,0,0");
  return judged;
}

/**
 * One GC lane, in the gc child: the list `name` that the file `module` exports, on main and in one worker at the same time.
 * Throws every bad row, or returns what judgeGc() does.
 */
export async function gcTier(tag, module, name) {
  const pin = pinWhy(process.execArgv);
  if (pin !== "") throw fail(tag + ": " + pin);
  if (!SAB_OK) throw fail(tag + ": no SharedArrayBuffer/Atomics (fail closed)");
  const rows = await rowsOf(module, name), { ctl, box, check, start, end } = team({ mode: "probe", part: "gc", module, name });
  try {
    start(1);
    await until(() => Atomics.load(ctl, READY + 1) === 1, tag, check);
    signal(ctl, GO, 1);
    await gcLane(0, rows, (r) => { box.push(r); });
    await take(box, GC_ISOLATES * rows.length, LIMIT_MS, tag, check);
    return judgeGc(tag, rows, box);
  } finally {
    await end();
  }
}
export const m9Gc = () => gcTier("M9 GC", SELF, "M9_GC");
export const t6Gc = () => gcTier("T6 GC", SELF, "T6_GC");

// ---------------------------------------------------------------------------
// Worker side.
// ---------------------------------------------------------------------------
async function probeWorker({ part, isolate, ctl: ctlSab, port, module, name }) {
  const ctl = new Int32Array(ctlSab);
  process.on("exit", () => { Atomics.compareExchange(ctl, ERR, 0, 1 + isolate); });
  const go = (k) => {
    const deadline = Date.now() + LIMIT_MS;
    signal(ctl, READY + isolate, k);
    for (let v = Atomics.load(ctl, GO); v < k; v = Atomics.load(ctl, GO)) {
      if (Date.now() > deadline) throw fail("M9 GO " + k + ": no progress for 30 s (FAIL timeout)");
      Atomics.wait(ctl, GO, v, 250);
    }
  };
  if (part === "gc") {
    parentPort.on("message", () => {});        // keeps this thread alive until main ends it
    const rows = await rowsOf(module, name);
    go(1);
    await gcLane(isolate, rows, (r) => { port.postMessage(r); });
    return;
  }
  const side = l9Side(isolate, ctl, [{ peer: 0, t: nodeThreadTransport(parentPort), type: typeOf(isolate) }]);
  await until(side.attached, "M9 attach");
  for (let k = 1; k <= WINDOWS.length; k++) {
    if (Atomics.load(ctl, ERR) !== 0) return;
    go(k);
    port.postMessage(side.run(k));
  }
  if (isolate >= GC_ISOLATES) return;
  go(WINDOWS.length + 1);
  port.postMessage(await boxReading(isolate));
}

if (workerData?.mode === "probe") {
  workerData.mode = "";                        // once per thread, whatever rowsOf() loads
  // Surface as the worker's 'error' event on the main thread (a FAIL there).
  probeWorker(workerData).catch((e) => { process.nextTick(() => { throw e; }); });
}
