// test/torture/mq-alloc.mjs -- M15, mpmc() on shared memory: what a job leaves behind, and
// what it allocates and drops. Registered by test/torture.mjs; also its own worker entry
// (workerData.mode "m15"). The two lanes and their predicates are those of mailbox-alloc.mjs.
//
//   L9   m15Retention(), in torture's retention child (no JIT): what one job RETAINS, per
//        isolate, <= 8 B per op. One queue {capacity 64, words 4, i32} for all windows. Main
//        pushes and settles; 4 real threads, which run the source defineWorker() built, claim
//        with drain(1), inflight 2; each sends the ticket back through a result lane of its own.
//        All 5 work at the same time; main's reading of 100,000 ops starts first and ends first.
//          sync    onJob sends the result and returns undefined.
//          async   onJob returns true. An op claims a job, then finishes the one before it:
//                  result then done(), and done() then result, take turns; both are counted.
//          kept    sync, and the test keeps one Set entry per op: all 5 must fail.
//   GC   m15Gc(), in torture's gc child (JIT on, new space 1 MB): 0 minor and 0 major
//        collections in 4,000,000 ops, on main and in one worker. Both ends of a queue are on
//        one thread, with the real handle and a Worker that delivers inside its post().
//          sync    push(), drain(1), settle().
//          async   inflight 2: settle() while the job runs, then done() of the one before.
//                  So each slot is given back by reap().
//          armed   sync, while WAITERS says that a worker sleeps: push() moves EPOCH.
//          full    64 jobs, 2 of them running and settled: push() is FULL, reap() finds none.
//          empty   drain() finds nothing, and settle() refuses an old ticket.
//   rest after each window and each row, with no job open: ENQ, DEQ and the test's own count of
//        settled jobs are the number of accepted jobs, the ticket is below 2^30, 0 pending,
//        0 held; and dispose() takes the queue off every handle. Before the last jobs are
//        finished, the async row holds 1 slot and the full row 2, exactly.
//
// Controls, each with its exact reason:
//   kept                       "verdict fail" and >= 12 B per op, on all 5 isolates;
//   box in settle(), in claim()   edits of Worker.js, one boxed number per job: "minor GC in
//                              the window", at least 41 of them, on both isolates; the last box
//                              has the last ticket, so the edited line ran.
// m15Models() runs every leg of restWhy() and ordersWhy() on literals. The legs of the other
// predicates are under m9Models().
//
// Pins, which no control reaches: the hits of the GC rows (each op took its branch, and the
// payload arrived), the 1 and 2 held slots, a result lane that is never FULL, and the orders in
// L9: in the judged reading each worker calls done() 51,000 times after the result and 51,000
// times before it in async, and never in the other windows.
//
// What it cannot see:
//   - in L9, optimized code, garbage, 8 B per job or less, and how many major collections
//     V8 ran: they are not judged there;
//   - in L9, main's settle() before the worker's done(), and reap(): only single jobs of the
//     102,000 take that way, as the timing has it. The async GC row has it for every job;
//   - in the GC rows, a CAS that loses or a cell that is still in use (one thread), the result
//     lane (M9 has it), under about 0.26 B per op, and what is allocated before the code is
//     optimized;
//   - f64: every payload here is i32. The two copies of push() read each f64 element as a
//     number, and in code that is not optimized yet such a number is an object of 16 B: 128 B
//     per job of 4 words. A row of it would judge how fast V8 compiles. Optimized, it is gone;
//   - in L9, a collection that grows in steps, when no step falls into the window: a Set that
//     one window has filled can take all of the next one;
//   - in armed, a real sleeper; in empty, the drain() that has no free place;
//   - the FULL of a cell that a worker has claimed and not given back: the full row never gets
//     there, L9 only by chance, on a busy host;
//   - done() when the end holds nothing, and push() that returns 3;
//   - a number that is boxed past 2^30: Node's small integers have 32 bits;
//   - watch(): each wait of Atomics.waitAsync allocates by itself, so nothing is judged there.
//     Recovery and maxReissues neither. Without shared memory: MF. Tracked objects: M13.
//
// Alone:
//   node --expose-gc --no-opt --no-maglev --no-sparkplug test/torture/mq-alloc.mjs retention
//   node --expose-gc --max-semi-space-size=1 test/torture/mq-alloc.mjs gc

import { readFileSync, realpathSync } from "node:fs";
import { isMainThread, parentPort, workerData } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { setFlagsFromString } from "node:v8";
import * as LIVE from "../../Worker.js";
import { installSelfShim, nodeThreadTransport } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import { LIMIT_MS, until } from "./mb-entry.mjs";
import { probe, probeWhy, keptWhy, reportsWhy, take, team, gcTier, boxWhy } from "./mailbox-alloc.mjs";
import { DEQ, ENQ, EPOCH, WAITERS } from "../tools/mpmc-rig.mjs";

const SELF = fileURLToPath(import.meta.resolve("./mq-alloc.mjs"));
const WORKER_PATH = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const fail = (msg) => new Error(msg);

const CAP = 64, WORDS = 4, INFLIGHT = 2;
const LAYOUT = Object.freeze({ capacity: CAP, words: WORDS, type: "i32" });
const WORKERS = 4, ISOLATES = 1 + WORKERS;     // isolate 0 is main

/** Serialized: the user code of every worker here. The test drives its ctx. */
function member(ctx) { self.lab.ctx = ctx; }

// ---------------------------------------------------------------------------
// At rest.
// ---------------------------------------------------------------------------
/** r: { enq, deq, jobs, settled, ticket, pending, held, ids }. ids: "before -> after dispose()" per handle, [] before the last window. */
function restWhy(r) {
  if (r.enq !== r.jobs || r.deq !== r.jobs) return "ENQ " + r.enq + ", DEQ " + r.deq + " after " + r.jobs + " jobs";
  if (r.settled !== r.jobs) return "settled " + r.settled + " of " + r.jobs + " jobs";
  if (!(r.ticket >= 0 && r.ticket < 2 ** 30)) return "ticket " + r.ticket + " is not below 2^30";
  if (r.pending !== 0 || r.held !== 0) return "pending " + r.pending + ", held " + r.held + " at rest";
  const bad = r.ids.find((x) => x !== "1 -> 0");
  return bad === undefined ? "" : "queue ids " + bad + ", not 1 -> 0";
}
const sayRest = (r) => "jobs=" + r.jobs + " settled=" + r.settled + " ENQ=" + r.enq + " DEQ=" + r.deq + " ticket=" + r.ticket + " pending=" + r.pending + " held=" + r.held +
  (r.ids.length === 0 ? "" : " ids=" + r.ids.join("/"));

/** jobs, settled: the push() and settle() calls that succeeded, counted by the test. */
const readRest = (q, h, jobs, settled) => ({ enq: Atomics.load(h, ENQ), deq: Atomics.load(h, DEQ), jobs, settled, ticket: q.ticket, pending: q.pending, held: q.held, ids: [] });

/** dispose(), and what it leaves in the registry of each handle. */
function disposed(q, handles) {
  const idsOn = ({ __lwMq: m }) => (m ? m.size : 0), before = handles.map(idsOn);
  q.dispose();
  return handles.map((h, i) => before[i] + " -> " + idsOn(h));
}

/** Every leg of restWhy() and ordersWhy(), on literals. */
export function m15Models() {
  const G = { enq: 9, deq: 9, jobs: 9, settled: 9, ticket: 2 ** 30 - 1, pending: 0, held: 0, ids: ["1 -> 0", "1 -> 0"] };
  const clean = [restWhy(G), ordersWhy(true, { isolate: 1, orders: "51000+51000" }),
    ordersWhy(false, { isolate: 1, orders: "0+0" }), ordersWhy(true, { isolate: 0, orders: "0+0" })];
  const controls = [
    [ordersWhy(true, { isolate: 1, orders: "0+0" }), "done() orders 0+0"],
    [ordersWhy(true, { isolate: 1, orders: "102000+0" }), "done() orders 102000+0"],
    [ordersWhy(false, { isolate: 1, orders: "51000+51000" }), "done() orders 51000+51000"],
    [restWhy({ ...G, enq: 8 }), "ENQ 8, DEQ 9 after 9 jobs"],
    [restWhy({ ...G, deq: 8 }), "ENQ 9, DEQ 8 after 9 jobs"],
    [restWhy({ ...G, settled: 8 }), "settled 8 of 9 jobs"],
    [restWhy({ ...G, ticket: 2 ** 30 }), "ticket 1073741824 is not below 2^30"],
    [restWhy({ ...G, pending: 1 }), "pending 1, held 0 at rest"],
    [restWhy({ ...G, held: 1 }), "pending 0, held 1 at rest"],
    [restWhy({ ...G, ids: ["1 -> 0", "1 -> 1"] }), "queue ids 1 -> 1, not 1 -> 0"],
  ];
  const bad = clean.filter((w) => w !== "").map((w) => "clean model: " + w)
    .concat(controls.filter(([got, want]) => got !== want).map(([got, want]) => "'" + got + "' is not '" + want + "'"));
  log("    M15 models: clean=" + clean.length + " controls=" + controls.length + " bad=" + bad.length);
  if (bad.length !== 0) throw fail("M15 models: " + bad.join("; "));
}

// ---------------------------------------------------------------------------
// The GC rows. Both ends on this thread.
// ---------------------------------------------------------------------------
/** What `new Worker()` returns. Each message arrives inside its post(). seen(type, data) for each one to the worker. */
function syncWorker(source, lab, seen) {
  const copy = (m) => ({ data: { t: m.t, i: m.i, d: m.d } });
  const w = { onmessage: null, over: false,
    postMessage(m) { if (!w.over) { seen(m.t, m.d); self.onmessage(copy(m)); } },
    terminate() { w.over = true; } };
  const self = { lab, onmessage: null, close() {},
    postMessage(m) { if (!w.over && w.onmessage !== null) w.onmessage(copy(m)); } };
  // eslint-disable-next-line no-new-func
  new Function("self", source)(self);
  return w;
}

const at = (j) => (j & (CAP - 1)) * WORDS;

/**
 * One queue, its worker's end and its memory: hand the op of the row to `body`, bring the queue to rest, judge that,
 * dispose. A row: { name, inflight?, held?, start?(x), op(x), running?(x) }: the jobs that still run at the end.
 */
async function withQueue(lib, { name, inflight = 1, held = 0, start, op, running = () => [] }, body) {
  // CAP payloads. Integers: a float that is read out of an array is a heap number until the code is optimized.
  const src = Int32Array.from({ length: CAP * WORDS }, (_, k) => k + 1), lab = { ctx: null };
  const handle = lib.defineWorker(member), q = lib.mpmc(LAYOUT, { mode: "shared" });
  // late: onJob returns true. good: the last job had the payload of its turn; one thread runs them in order.
  const x = { q, end: null, h: null, late: false, ticket: -1, good: false, jobs: 0, ran: 0, settled: 0,
    push() {
      const r = q.push(src, at(x.jobs));
      if (r === 0) x.jobs++;
      return r;
    },
    settle() {
      const ok = q.settle(x.ticket);
      if (ok) x.settled++;
      return ok;
    },
    /** push(), run and settle one job. */
    pass() { return x.push() === 0 && x.end.drain(1) === 1 && x.good && x.settle(); } };
  let sab = null;
  const onJob = (v, o, n, t) => {
    const a = at(x.ran++);
    x.ticket = t;
    x.good = n === WORDS && v[o] === src[a] && v[o + WORDS - 1] === src[a + WORDS - 1];
    return x.late ? true : undefined;
  };
  handle.on("error", (e) => { throw fail("the worker failed: " + e.message); });
  try {
    const W = globalThis.Worker;
    globalThis.Worker = function () { return syncWorker(handle._source, lab, (t, d) => { if (t === "lw:mq:gen") sab = d.sab; }); };
    try { handle.spawn(); } finally { globalThis.Worker = W; }
    x.end = lab.ctx.mpmc(LAYOUT, { inflight, onJob });
    q.join(handle);
    if (!x.end.attached || q.workers !== 1 || sab === null) throw fail("the worker did not join");
    x.h = new Int32Array(sab);
    if (start) start(x);

    const out = await body(op(x));

    if (q.held !== held) throw fail("held " + q.held + " before the release, not " + held);
    x.late = false;
    for (const t of running(x)) x.end.done(t);
    while (x.end.drain(1) === 1) if (!x.good || !x.settle()) throw fail("a job of the rest went wrong");
    const rest = readRest(q, x.h, x.jobs, x.settled);
    rest.ids = disposed(q, [handle]);
    const why = restWhy(rest);
    if (isMainThread) log("    M15 GC " + name + ", at rest: " + sayRest(rest) + " why='" + why + "'");
    if (why !== "") throw fail(why);
    return out;
  } finally {
    q.dispose();
    if (x.end !== null) x.end.dispose();
    handle.destroy();
  }
}

/** Needed before the op can run. */
const must = (ok, what) => { if (!ok) throw fail("start: " + what); };

const SYNC = { name: "sync", op: (x) => () => (x.pass() ? 1 : 0) };
const LANES = [
  SYNC,
  // One job always runs, and it is settled.
  { name: "async", inflight: INFLIGHT, held: 1, start(x) { x.late = true; must(x.pass(), "the first job"); },
    op: (x) => () => {
      const before = x.ticket, ok = x.pass();
      x.end.done(before);
      return ok ? 1 : 0;
    }, running: (x) => [x.ticket] },
  // WAITERS says one, and nobody sleeps: the wake-up of push() reaches no one.
  { name: "armed", start(x) { Atomics.store(x.h, WAITERS, 1); }, op: (x) => () => {
    const e = x.h[EPOCH], ok = x.pass();
    return ok && x.h[EPOCH] === e + 1 ? 1 : 0;
  } },
  // Tickets 0 and 1 run: the first use of slots 0 and 1.
  { name: "full", inflight: INFLIGHT, held: INFLIGHT, running: () => [0, 1], start(x) {
    for (let j = 0; j < CAP; j++) must(x.push() === 0, "push " + j);
    x.late = true;
    for (let j = 0; j < INFLIGHT; j++) {
      must(x.end.drain(1) === 1 && x.good && x.ticket === j && x.settle(), "job " + j);
    }
  }, op: (x) => () => (x.push() === 1 ? 1 : 0) },
  { name: "empty", start(x) { must(x.pass(), "the first job"); },
    op: (x) => () => (x.end.drain() === 0 && x.end.attached && !x.settle() ? 1 : 0) },
];

const cleanRow = (row) => ({ name: row.name, use: (body) => withQueue(LIVE, row, body) });

/** The sync row on an engine that stores ticket + 0.5 in an element of a generic array: a new heap number each time. */
const boxRow = (name, anchor, ticket) => ({ name, why: boxWhy, async use(body) {
  globalThis.__mqBox = [{}, null];
  try {
    const lib = await importText(splice(readFileSync(WORKER_PATH, "utf8"), anchor, anchor + " globalThis.__mqBox[1] = " + ticket + " + 0.5;"));
    let last = null;
    const out = await withQueue(lib, { ...SYNC, name, op: (x) => { last = x; return SYNC.op(x); } }, body);
    if (globalThis.__mqBox[1] !== last.ticket + 0.5) throw fail("the last box is " + globalThis.__mqBox[1] + ", not " + (last.ticket + 0.5));
    return out;
  } finally { delete globalThis.__mqBox; }
} });

export const MQ_GC = [
  ...LANES.map(cleanRow),
  boxRow("box in settle()", "cur[s] = -1; npend--;", "ticket"),
  boxRow("box in claim()", "Atomics.store(h, TW + (t & mask) * SW, wid);", "t"),
];

/** In a process with a new space of 1 MB. Returns { got: "10+4", gc }. */
export const m15Gc = () => gcTier("M15 GC", SELF, "MQ_GC");

// ---------------------------------------------------------------------------
// L9, both threads.
// ---------------------------------------------------------------------------
const PRE = 20000;                             // unmeasured ops before the reading
// A result in it belongs to an unsettled job, and there are at most CAP of those: it is never FULL.
const LANE = Object.freeze({ capacity: CAP, words: 1, type: "i32" });
const WINDOWS = Object.freeze([
  { name: "sync", late: false, keep: false },
  { name: "async", late: true, keep: false },
  { name: "kept", late: false, keep: true },
]);

// ctl words; REST, READY and DONE + i belong to isolate i. IDLE is never written.
// Window k: GO = 2k - 1 "measure", GO = 2k "main pushes no more: empty the ring".
const GO = 0, ERR = 1, IDLE = 2, REST = 2, READY = 8, DONE = 16;
const OPS = 0, MOVED = 1, AFTER = 2, BEFORE = 3;   // tally words. AFTER, BEFORE: done() after, before the result

function signal(ctl, word, v) {
  Atomics.store(ctl, word, v);
  Atomics.notify(ctl, word);
}
const all = (ctl, word, k) => { for (let i = 1; i < ISOLATES; i++) if (Atomics.load(ctl, word + i) < k) return false; return true; };

/** A worker of async finished each job by done(), half of them after the result; one of the others none. */
const ordersWhy = (late, r) => (r.isolate === 0 || r.orders === (late ? "51000+51000" : "0+0") ? "" : "done() orders " + r.orders);

/** What both sides share: the tally, the wait of a miss, one judged window. */
function gauge(isolate, ctl) {
  const tally = new Int32Array(4), kept = new Set();
  let misses = 0, deadline = 0;
  return {
    tally,
    /** Every 1024th miss: stop if a peer stopped or the window is out of time, else give the core away for 50 us. */
    nap() {
      if ((++misses & 1023) !== 0) return;
      const e = Atomics.load(ctl, ERR);
      if (e !== 0) throw fail("isolate " + (e - 1) + " stopped");
      if (Date.now() > deadline) throw fail("window not done in 30 s (FAIL timeout)");
      Atomics.wait(ctl, IDLE, 0, 0.05);
    },
    /** Window k: op(i) does one job or throws. `after` is the unmeasured rest of the window. */
    run(k, op, after) {
      const { name, keep } = WINDOWS[k - 1];
      deadline = Date.now() + LIMIT_MS;
      const stop = (r, e) => { r.ran = false; r.err = e.message; Atomics.compareExchange(ctl, ERR, 0, 1 + isolate); };
      const r = probe(isolate, name, (i) => { op(i); tally[OPS]++; if (keep) kept.add(kept.size); }, tally, PRE, () => { tally.fill(0); });
      r.orders = tally[AFTER] + "+" + tally[BEFORE];
      kept.clear();
      if (!r.ran) stop(r, fail(r.err));
      else if (after) try { after(); } catch (e) { stop(r, e); }
      signal(ctl, DONE + isolate, k);
      return r;
    },
  };
}

/** Main: an op settles one job and pushes another. */
function mainSide(ctl, transports) {
  const { tally, nap, run } = gauge(0, ctl), src = new Int32Array(WORDS).fill(7);
  const got = new Int32Array(CAP);             // tickets whose result came and that are not settled
  let n = 0, jobs = 0, settled = 0, h = null;
  // The memory of the queue, from the message that brings it to a worker.
  const ts = transports.map((t) => ({ ...t, post(type, d, list) { if (type === "lw:mq:gen") h = new Int32Array(d.sab); t.post(type, d, list); } }));
  const q = LIVE.mpmc(LAYOUT, { mode: "shared" });
  const lanes = ts.map((t) => LIVE.mailbox(t, LANE, { role: "consumer", mode: "shared", onRecord: (v, o) => { got[n++] = v[o]; } }));
  ts.forEach((t) => { q.join(t); });

  const push = () => {
    const r = q.push(src, 0);
    if (r === 0) jobs++;
    else if (r !== 1) throw fail("push() returned " + r);
    return r === 0;
  };
  const poll = () => { for (let i = 0; i < WORKERS; i++) lanes[i].drain(); return n !== 0; };
  const settle = () => {
    if (!q.settle(got[--n])) throw fail("settle() was refused");
    settled++;
    tally[MOVED]++;
  };
  const op = () => {
    while (n === 0 && !poll()) { while (push()); nap(); }
    settle();
    push();
  };
  return {
    q, ts, lanes,
    attached: () => q.workers === WORKERS && lanes.every((l) => l.attached),
    run: (k) => run(k, op, () => {
      while (!all(ctl, DONE, k)) {
        if (n !== 0 || poll()) { settle(); push(); } else { while (push()); nap(); }
      }
    }),
    /** With every worker at rest: the last results, then the one reading. */
    rest() {
      while (n !== 0 || poll()) settle();
      return readRest(q, h, jobs, settled);
    },
  };
}

/** A worker: an op runs one job; in `async` it claims one and finishes the one before it. */
function workerSide(isolate, ctl, ctx) {
  const { tally, nap, run } = gauge(isolate, ctl), out = new Int32Array(1);
  const lane = ctx.mailbox(LANE, { role: "producer", mode: "shared" });
  let late = false, ticket = -1, open = -1;    // open: the job that runs between two ops of `async`
  const send = (t) => {
    out[0] = t;
    const r = lane.push(out, 0);
    if (r !== LIVE.mailbox.OK) throw fail("push() on the result lane returned " + r);
  };
  const end = ctx.mpmc(LAYOUT, { inflight: INFLIGHT, onJob(v, o, n, t) {
    tally[MOVED]++;
    ticket = t;
    if (late) return true;
    send(t);
    return undefined;
  } });
  const claim = () => { while (end.drain(1) !== 1) nap(); };
  const finish = (t, resultFirst) => {
    if (resultFirst) send(t);
    end.done(t);
    if (!resultFirst) send(t);
    tally[resultFirst ? AFTER : BEFORE]++;
  };
  const asyncOp = (i) => {
    if (open === -1) { claim(); open = ticket; }
    claim();
    finish(open, (i & 1) === 0);
    open = ticket;
  };
  return {
    attached: () => end.attached && lane.attached,
    run(k) { late = WINDOWS[k - 1].late; return run(k, late ? asyncOp : claim); },
    /** Main pushes no more: finish the open job, empty the ring. */
    rest() {
      if (open !== -1) { finish(open, true); open = -1; }
      late = false;
      while (end.drain() !== 0);
    },
  };
}

/** In a process with no JIT: retention() refuses any other. Returns the reports judged, "10+5". */
export async function m15Retention() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined") throw fail("M15 L9: no SharedArrayBuffer / Atomics (fail closed)");
  // Taken over from MF, where a reading showed it: V8 drops code that it finds unused, and then the heap ends a window
  // below its start. No reading of this tier has shown it. The threads start after it, so it holds for them too.
  setFlagsFromString("--no-flush-bytecode");
  const maker = LIVE.defineWorker(member), { ctl, box, check, start, end } = team({ mode: "m15", source: maker._source }, SELF);
  const bad = [];
  let side = null, clean = 0, controls = 0;
  try {
    const transports = [];
    for (let isolate = 1; isolate < ISOLATES; isolate++) transports.push(nodeThreadTransport(start(isolate)));
    side = mainSide(ctl, transports);
    await until(side.attached, "M15 attach", check);
    for (let k = 1; k <= WINDOWS.length; k++) {
      const { name, late, keep } = WINDOWS[k - 1], what = "M15 L9 " + name;
      await until(() => all(ctl, READY, k), what, check);
      signal(ctl, GO, 2 * k - 1);
      box.length = 0;
      box.push(side.run(k));
      await take(box, ISOLATES, LIMIT_MS, what, check);
      const list = box.slice().sort((a, b) => a.isolate - b.isolate), judge = keep ? keptWhy : probeWhy;
      const why = reportsWhy(list, ISOLATES, (r) => judge(r) || ordersWhy(late, r));
      log("    " + what + ": B/op=" + list.map((r) => (r.bytesPerOp === null ? "n/a" : r.bytesPerOp.toFixed(2))).join("/") +
        " verdict=" + list.map((r) => r.verdict || "n/a").join("/") + " ops=" + list.map((r) => (r.ran ? r.ops : "n/a")).join("/") +
        " moved=" + list.map((r) => (r.ran ? r.moved : "n/a")).join("/") + " n=" + list.map((r) => (r.ran ? r.n : "n/a")).join("/") +
        " done()=" + list.map((r) => (r.ran ? r.orders : "n/a")).join("/"));
      if (why !== "") bad.push((keep ? "control " : "") + name + ": " + why);
      if (keep) controls += list.length; else clean += list.length;
      if (Atomics.load(ctl, ERR) !== 0) break;       // somebody stopped: no rest to come to

      signal(ctl, GO, 2 * k);
      await until(() => all(ctl, REST, k), what + ", rest", check);
      const rest = side.rest();
      if (k === WINDOWS.length) rest.ids = disposed(side.q, side.ts);
      const restBad = restWhy(rest);
      log("    " + what + ", at rest: " + sayRest(rest) + " why='" + restBad + "'");
      if (restBad !== "") bad.push(name + ", at rest: " + restBad);
    }
  } finally {
    await end();
    if (side !== null) { side.q.dispose(); for (const l of side.lanes) l.dispose(); }
    maker.destroy();
  }
  if (bad.length !== 0) throw fail("M15 L9 " + bad.join(" | "));
  return clean + "+" + controls;
}

/** The thread of one worker isolate. */
async function m15Worker({ isolate, ctl: ctlSab, port, source }) {
  const ctl = new Int32Array(ctlSab), self = installSelfShim(parentPort, {});
  process.on("exit", () => { Atomics.compareExchange(ctl, ERR, 0, 1 + isolate); });
  self.lab = { ctx: null };
  // eslint-disable-next-line no-new-func
  new Function("self", source)(self);
  const side = workerSide(isolate, ctl, self.lab.ctx);
  /** Blocks this thread until GO is v. False: somebody stopped. */
  const go = (v) => {
    const deadline = Date.now() + LIMIT_MS;
    for (let g = Atomics.load(ctl, GO); g < v; g = Atomics.load(ctl, GO)) {
      if (Atomics.load(ctl, ERR) !== 0) return false;
      if (Date.now() > deadline) throw fail("M15 GO " + v + ": no progress for 30 s (FAIL timeout)");
      Atomics.wait(ctl, GO, g, 250);
    }
    return true;
  };
  await until(side.attached, "M15 attach");
  for (let k = 1; k <= WINDOWS.length; k++) {
    signal(ctl, READY + isolate, k);
    if (!go(2 * k - 1)) return;
    port.postMessage(side.run(k));
    if (!go(2 * k)) return;
    side.rest();
    signal(ctl, REST + isolate, k);
  }
}

if (workerData?.mode === "m15") {
  // Surface as the worker's 'error' event on the main thread (a FAIL there).
  m15Worker(workerData).catch((e) => { process.nextTick(() => { throw e; }); });
}

// Standalone run. No await at the top level: gcTier() imports this module once more, and that waits for its end.
async function alone(part) {
  const t0 = Date.now();
  try {
    if (part !== "retention" && part !== "gc") throw fail("the argument is retention or gc, not " + part);
    m15Models();
    const got = part === "gc" ? (await m15Gc()).got : await m15Retention(), want = part === "gc" ? "10+4" : "10+5";
    if (got !== want) throw fail(got + " reports judged, not " + want);
    log("  M15 " + part + " ok, " + got + " (" + (Date.now() - t0) + " ms)");
    process.exit(0);
  } catch (e) {
    log("  M15 " + part + " FAIL: " + e.message);
    process.exit(1);
  }
}
if (isMainThread && process.argv[1] && realpathSync(process.argv[1]) === realpathSync(SELF)) alone(process.argv[2]);
