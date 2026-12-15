// test/torture/mailbox-alloc.mjs -- the mailbox allocation tier (decisions/0003
// T-04, T-05 C9). Registered by test/torture.mjs; also its own worker entry
// (workerData.mode "probe", part "l9" or "gc").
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
//       synchronous, and only the entries between its two forced GCs count. One
//       boxed double per op and one object per op must fail it, and the same boxed
//       double must pass L9's gate (in the retention child, isolates 0 and 1): that
//       is what this lane is for.
//       The child pins the new space to 1 MB (--max-semi-space-size=1): the number
//       of scavenges is the bytes allocated over its size. V8 can grow it to 64 MB;
//       then a whole window of boxes fits in it, and 0 events prove nothing.
//
// What it cannot see:
//   - in L9, the optimized code: the judged code is the interpreter's. The flags are
//     checked as asked for (jitWhy(), harness.mjs), not what V8 made of them;
//   - the fallback (it allocates one typed array per record by design), a notify
//     that wakes a real waiter, positions past 2^30 and the wrap, full(false),
//     fbGate(), seal(), kill();
//   - objects the optimizing compiler removes, and what the code allocates
//     before it is optimized (the warm-up runs until a round has 0 GC events, at
//     most 8 rounds);
//   - garbage too small to fill the new space once in a window: under 1 MB, about
//     0.26 B/op, reads 0;
//   - other record sizes: W is 4 in every lane, and a slab lane's slot is 4 too;
//   - in L9's slab windows, the payload: no value delivered is checked (the
//     tally counts records), and only slot 4 and len 0 to 4 run;
//   - in L9's slab windows, a leak on pushSlab()'s FULL return: it is seen only
//     as far as FULL happens, and how often it does depends on scheduling;
//   - a major GC inside an L9 window: measureOps reads its summary before the
//     observer runs, so L9 does not judge it. The GC lane's major leg holds that
//     rule;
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
import { fileURLToPath } from "node:url";
import { mailbox } from "../../Worker.js";
import { pairTyped, nodeThreadTransport, retention, pinWhy } from "./harness.mjs";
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
const GC_ISOLATES = 2, T_OPS = 4000000, GC_MIN = 3;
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
function probeWhy(r) {
  if (!r) return "no report";
  if (!r.gcFn) return "gcFn false";
  if (!r.ran) return ranWhy(r);
  if (r.ops !== L9_OPS) return "ops " + r.ops + " != " + L9_OPS;
  if (!(r.moved >= L9_WARM + L9_OPS)) return "moved " + r.moved + " < " + (L9_WARM + L9_OPS);
  if (!Number.isFinite(r.bytesPerOp)) return "bytesPerOp " + r.bytesPerOp;
  return r.verdict === "pass" ? "" : "verdict " + r.verdict;
}

/** One GC-lane report. */
function gcWhy(r) {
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
function reportsWhy(list, n, why) {
  if (list.length !== n) return "reports " + list.length + " != " + n;
  for (let i = 0; i < n; i++) {
    const c = list.filter((r) => r.isolate === i).length;
    if (c !== 1) return "isolate " + i + " reported " + c + " times";
  }
  return list.map((r) => [r.isolate, why(r)]).filter(([, w]) => w !== "").map(([i, w]) => "isolate " + i + ": " + w).join("; ");
}

/** "" when a control failed with exactly the reason it must fail with. */
function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

/** C9 / C9w: only the verdict may fail, and by at least KEPT_BYTES per op. */
const keptWhy = (r) => controlWhy(probeWhy(r), "verdict fail") ||
  (r.bytesPerOp >= KEPT_BYTES ? "" : "bytesPerOp " + r.bytesPerOp + " < " + KEPT_BYTES);

/** The box and object rows: only the minor leg may fail, and not by one stray scavenge. */
const dropsWhy = (r) => controlWhy(gcWhy(r), "minor GC in the window") ||
  (r.minor >= GC_MIN ? "" : "minor " + r.minor + " < " + GC_MIN);

/** The box row also shows the size V8 used: pinWhy() sees only the flag. */
const boxWhy = (r) => dropsWhy(r) ||
  (r.minor >= BOX_MIN ? "" : "minor " + r.minor + " < " + BOX_MIN + " (new space is not 1 MB)");

/** Wait for n reports in `box`. */
async function take(box, n, limit, what, check) {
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
function probe(isolate, window, op, tally, pre, reset) {
  const r = { isolate, window, ran: false, gcFn: typeof globalThis.gc === "function", ops: 0, moved: 0,
    n: 0, bytesPerOp: null, verdict: "", err: "" };
  try {
    for (let i = 0; i < pre; i++) op(i);
    const { m, rep, n } = retention(op, { ops: L9_OPS, warmup: L9_WARM, stabilize: true },
      { maxBytesPerOp: MAX_BYTES, maxMajorsPerKOp: 0 }, reset);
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
const ROWS = [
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

// The controls: ok-i32 plus one allocation per op. `cell` is a generic array, so
// a double stored in it is a new heap number; a variable or an object field may
// be updated in place.
const cell = [{}, 0];
const BOX = { name: "box", type: "i32", op: (x) => {
  const ok = okOp(x);
  return (i) => { cell[1] = i + 0.5; return ok(i); };
} };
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
    let sab = null;
    x.prod = mailbox(pt, layout, { role: "producer", mode: "shared" });
    x.cons = mailbox(ct, layout, { role: "consumer", mode: "shared", onRecord: slotWords === undefined ? (v, off) => {
      if (sab === null) sab = v.buffer;
      acc[0] = (acc[0] + v[off]) | 0;
    } : (v, off, len, m, at) => {
      if (sab === null) sab = v.buffer;
      acc[0] = (acc[0] + v[off] + len + m[at]) | 0;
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

/** The judged block. Nothing else can run on this thread between the two forced GCs. */
function block(op, n, out) {
  let i = 0, hits = 0;
  globalThis.gc();
  for (; i < n; i++) hits = (hits + op(i)) | 0;
  globalThis.gc();
  out.ops = i;
  out.hits = hits;
}

async function gcWindow(seen, op, n) {
  const out = { marks: 0, ops: 0, hits: 0, minor: 0, major: 0, other: 0, turns: 0 };
  seen.marks = seen.minor = seen.major = seen.other = 0;
  block(op, n, out);
  for (; seen.marks < 2 && out.turns < SETTLE_TURNS; out.turns++) await immediate();
  for (let k = 0; k < LATE_TURNS; k++) await immediate();
  return Object.assign(out, seen);
}

async function gcRow(isolate, seen, row) {
  const r = { isolate, window: row.name, ran: false, warm: 0, err: "" };
  try {
    await withLane(row, async (op) => {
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

/** Every row on this isolate, then the controls. */
async function gcLane(isolate, report) {
  const seen = { marks: 0, minor: 0, major: 0, other: 0 };
  const obs = new PerformanceObserver((list) => {
    for (const { detail } of list.getEntries()) {
      if ((detail.flags & FORCED) !== 0) seen.marks++;
      else if (seen.marks === 1) seen[detail.kind === MINOR ? "minor" : detail.kind === MAJOR ? "major" : "other"]++;
    }
  });
  obs.observe({ entryTypes: ["gc"] });
  try {
    for (let k = 0; k < LATE_TURNS; k++) await immediate();   // entries of GCs before this lane
    for (const row of [...ROWS, BOX, OBJECT]) report(await gcRow(isolate, seen, row));
  } finally {
    obs.disconnect();
  }
}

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

/** The GC lane's reports; returns the number judged, clean rows + controls. */
function judgeGc(box) {
  const bad = [], per = (list, f) => list.map(f).join("/");
  const judge = (name, why) => {
    const list = ofWindow(box, name);
    log("    M9 GC " + name + ": hits=" + per(list, (r) => r.hits) + " minor=" + per(list, (r) => r.minor) +
      " major=" + per(list, (r) => r.major) + " other=" + per(list, (r) => r.other) + " marks=" + per(list, (r) => r.marks) +
      " warm=" + per(list, (r) => r.warm) + " turns=" + per(list, (r) => r.turns));
    const w = reportsWhy(list, GC_ISOLATES, why);
    if (w !== "") bad.push(name + ": " + w);
    return list.length;
  };
  let clean = 0;
  for (const { name } of ROWS) clean += judge(name, gcWhy);
  const controls = judge(BOX.name, boxWhy) + judge(OBJECT.name, dropsWhy), judged = clean + controls;
  // 11 rows x 2 isolates
  if (judged !== 22 || box.length !== 22) bad.push(judged + " reports judged of " + box.length + ", not 22");
  if (bad.length !== 0) throw fail("M9 GC " + bad.join(" | "));
  return clean + "+" + controls;
}

/** Every leg of the predicates, on literal reports. In torture's own process. */
export async function m9Models() {
  const P = { isolate: 0, gcFn: true, ran: true, ops: 100000, moved: 102000, bytesPerOp: 0, verdict: "pass", err: "" };
  const G = { isolate: 0, ran: true, marks: 2, ops: 4000000, hits: 4000000, minor: 0, major: 0, other: 0, err: "" };
  const five = (...ids) => ids.map((isolate) => ({ ...P, isolate }));
  const { port1, port2 } = new MessageChannel(), silent = [];
  port1.on("message", (r) => silent.push(r));
  let late = "";
  try { await take(silent, 1, 20, "silent port"); } catch (e) { late = e.message; } finally { port1.close(); port2.close(); }

  const clean = [probeWhy(P), gcWhy(G), reportsWhy(five(0, 1, 2, 3, 4), 5, probeWhy), boxWhy({ ...G, minor: 41 })];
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
    [gcWhy({ ...G, marks: 3 }), "marks 3 != 2"],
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
    [late, "silent port: 0 of 1 reports in 20 ms (FAIL timeout)"],
  ];
  const bad = clean.map((w, i) => (w === "" ? "" : "clean model " + i + ": " + w))
    .concat(controls.map(([got, want]) => (got === want ? "" : "'" + got + "' is not '" + want + "'")))   // controlWhy() is under test here
    .filter((w) => w !== "");
  log("    M9 models: clean=" + clean.length + " controls=" + controls.length + " bad=" + bad.length);
  if (bad.length !== 0) throw fail("M9 models: " + bad.join("; "));
  if (clean.length !== 4 || controls.length !== 30) throw fail("M9 models: " + clean.length + " + " + controls.length + " ran, not 4 + 30");
}

/** The workers of one part: their reports go to `box`, and check() throws once one of them failed or ended. */
function team(part) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4), workers = [], ports = [], box = [];
  let err = null, ending = false;
  return {
    ctl: new Int32Array(ctlSab), box,
    check: (what) => { if (err) throw fail(what + ": " + err); },
    start(isolate) {
      const { port1, port2 } = new MessageChannel();
      const worker = new NodeWorker(SELF,
        { workerData: { mode: "probe", part, isolate, ctl: ctlSab, port: port2 }, transferList: [port2] });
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
  const { ctl, box, check, start, end } = team("l9"), ends = [];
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

/** The GC lane, in the gc child. Returns the reports judged, "18+4". */
export async function m9Gc() {
  const pin = pinWhy(process.execArgv);
  if (pin !== "") throw fail("M9 GC: " + pin);
  if (!SAB_OK) throw fail("M9 GC: no SharedArrayBuffer/Atomics (fail closed)");
  const { ctl, box, check, start, end } = team("gc");
  try {
    start(1);
    await until(() => Atomics.load(ctl, READY + 1) === 1, "M9 GC", check);
    signal(ctl, GO, 1);
    await gcLane(0, (r) => { box.push(r); });
    await take(box, GC_ISOLATES * (ROWS.length + 2), LIMIT_MS, "M9 GC", check);   // + box, object
    return judgeGc(box);
  } finally {
    await end();
  }
}

// ---------------------------------------------------------------------------
// Worker side.
// ---------------------------------------------------------------------------
async function probeWorker({ part, isolate, ctl: ctlSab, port }) {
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
    go(1);
    await gcLane(isolate, (r) => { port.postMessage(r); });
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
  // Surface as the worker's 'error' event on the main thread (a FAIL there).
  probeWorker(workerData).catch((e) => { process.nextTick(() => { throw e; }); });
}
