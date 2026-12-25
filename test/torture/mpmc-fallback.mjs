// test/torture/mpmc-fallback.mjs -- MF, mpmc() without shared memory (mode "transfer"): each
// job is a message with a copy of its payload. Registered by test/torture.mjs.
//
//   kept     mfRetention(), in torture's retention child (no JIT): what one job leaves
//            behind. Three rows, all on one thread and with every message delivered inside its
//            post(): main's end against a scripted worker, the worker's end against a scripted
//            main, both real ends together. The jobs take turns: finished at once, done()
//            later, handed back by unwatch() and posted again, settled before they run.
//            Each row: at most 8 B per job, and in a second window with 2 KB a job at most 8 B
//            of heap and 8 B of array data. Only what is alive after forced collections is
//            judged. The collections V8 runs by itself are reported: when it runs a major one
//            is its own choice (by the size of the heap, the memory of the host, what ran
//            before in the process), and one can come in a window that keeps nothing.
//   cycles   64 times: a queue, two workers join, jobs, one worker is terminated while it holds
//            two of them, the other one does them, dispose(). The caller keeps both
//            handles and one worker lives through all of it. Every queue, every end, every
//            listener on either side and every job array is tracked: 0 are left.
//   threads  4 real threads that run the source defineWorker() built, capacity 16, inflight 2,
//            1,200 jobs. Four rows, one death with every 60th job: the thread exits (every
//            other time right after its result), main calls terminate() on the worker with the
//            most unsettled jobs, the end leaves by dispose() (every other time inside onJob, and
//            that job is dropped), or it stops by unwatch() and goes on when main answers.
//            Each job is settled once, none is missing, no payload is wrong before or after the
//            asynchronous part, nothing is pending. Main posts no more than `inflight` jobs to an
//            end, counted at the post, and no end runs more. `reissued` is exactly the number
//            of unsettled jobs the lost ends had been posted, and no job runs more often than
//            that explains. At rest every place is free again.
//
// A death is caused by the nth job, never by a clock. A run is over when it is at rest: every
// worker has answered a ping, with no job open, and no message of the queue was seen since the pings
// went out. A clock only says when to ask, and ends a run that never comes to rest (a FAIL).
//
// Controls, edits of Worker.js, each with its exact reason:
//   mainKeepsArrays     main keeps each array it posts: over 8 B per job in both windows, and all array data;
//   workerKeepsJobs     the worker's end keeps each message: the same;
//   listenerNotRemoved  main leaves one listener per handle: 2 per cycle are left;
//   workerListenerKept  the worker's end leaves one: 1 per cycle is left, of the worker that lives;
//   one pinned array    the test itself keeps one: 1 is left;
//   noReissue           the jobs of a lost worker are not posted again: jobs missing;
//   leaveSilent         the worker does not say that it left: jobs missing;
//   overInflight        main posts one job too many: over inflight.
// keptModels() and threadModels() run every other leg of the two predicates on literals.
//
// What it cannot see:
//   - garbage: how much one job allocates and drops is not judged;
//   - in `kept`, the optimized code, and what a real postMessage() allocates outside the engine;
//   - how long garbage lives before it is collected, as long as it is collected in the end;
//   - in the first window, memory outside JavaScript's heap. A larger array has its data there: the
//     second window reads it;
//   - a leak of 8 B per job or less;
//   - a post() that throws, maxReissues, a wrong layout, drain() on a real thread (unit tests);
//   - a crash: an exit is process.exit(), a clean end of the thread; and a browser.
//
// Alone, all of it: node --expose-gc --no-opt --no-maglev --no-sparkplug test/torture/mpmc-fallback.mjs
// Without the last three flags `kept` is left out, and the last line says so.

import { readFileSync, realpathSync } from "node:fs";
import { Worker as NodeWorker, isMainThread } from "node:worker_threads";
import { PerformanceObserver, constants as PERF } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import { setFlagsFromString } from "node:v8";
import { retention, settle, SETTLES, makeTracker, jitWhy, NOOP_CLEANUP } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";

const WORKER_PATH = fileURLToPath(import.meta.resolve("../../Worker.js"));
const THREAD_ENTRY = fileURLToPath(import.meta.resolve("./thread-entry.mjs"));

const log = (s) => process.stderr.write(s + "\n");
const fail = (msg) => new Error(msg);
const immediate = () => new Promise((r) => setImmediate(r));

const EDITS = Object.freeze({
  mainKeepsArrays: ["n: n, p: p });", "n: n, p: p }); (cur.kept || (cur.kept = [])).push(p);"],
  workerKeepsJobs: ["box[box.length] = d;", "box[box.length] = d; (ends.kept || (ends.kept = [])).push(d);"],
  listenerNotRemoved: ["e.off[e.off.length] = off;", "if (type !== \"stop\") e.off[e.off.length] = off;"],
  workerListenerKept: ["offs.push(off);", "if (type !== \"lw:mq:job\") offs.push(off);"],
  noReissue: ["head[s * SW] = 0;\n      if (killed", "continue;\n      if (killed"],
  leaveSilent: ["try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }", "try { }"],
  overInflight: ["m.out >= m.n ||", "m.out > m.n ||"],
});
/** Worker.js as it is, or with one edit. */
function engine(id) {
  const text = readFileSync(WORKER_PATH, "utf8");
  return importText(id === undefined ? text : splice(text, ...EDITS[id]));
}

/** A control must fail its predicate with exactly this reason. */
function control(id, got, want) {
  log("    MF control " + id + ": '" + got + "'");
  if (got !== want) throw fail("MF control " + id + ": " + (got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'"));
}

/** h.spawn() with make(source) in place of `new Worker(url)`. The handle and the source are the real ones. */
export function spawnOn(h, make) {
  const W = globalThis.Worker;
  globalThis.Worker = function () { return make(h._source); };
  try { h.spawn(); } finally { globalThis.Worker = W; }
}

// ---------------------------------------------------------------------------
// Both ends on one thread. A message is delivered inside its post(), so a job is one
// synchronous op. An envelope is copied, as each side reuses its own.
// ---------------------------------------------------------------------------
/** Serialized. lab: { open, saw }; saw(fn) for each listener that is put on the worker's ctx. */
function labWorker(ctx) {
  var lab = self.lab, on = ctx.on;
  ctx.on = function (type, fn) { lab.saw(fn); return on(type, fn); };
  lab.open = function (layout, options) { return ctx.mpmc(layout, options); };
}

/** What `new Worker()` returns. seen(type, data) for each message to the worker. */
function syncWorker(source, lab, seen = () => {}) {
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
const newLab = (saw = () => {}) => ({ open: null, saw });
const onError = (h) => { h.on("error", (e) => { throw fail("MF: the worker failed: " + e.message); }); };

// ---------------------------------------------------------------------------
// kept.
// ---------------------------------------------------------------------------
const LAYOUT = Object.freeze({ capacity: 16, words: 4, type: "i32" }), INFLIGHT = 2;
const OPS = 100000, WARM = 2000, MAX_BYTES = 8, KEPT_BYTES = 12;   // the gate; the least a control may read
// The second window: 2 KB a job, which is outside JavaScript's heap.
const GC_OPS = 80000, GC_LAYOUT = Object.freeze({ capacity: 16, words: 256, type: "f64" });
// The arrays posted, per job, in bytes: one in four jobs (turn BACK) is posted twice, each time with an array of its own.
const GC_BYTES = GC_LAYOUT.words * Float64Array.BYTES_PER_ELEMENT * 5 / 4;
const EDGE = 2;                                                    // forced collections before each reading of memory
const LATE_TURNS = 4, SETTLE_TURNS = 1000;
const ONCE = 0, LATER = 1, BACK = 2, EARLY = 3;                    // the turns: job i takes i & 3

const array = (layout) => (layout.type === "f64" ? new Float64Array(layout.words) : new Int32Array(layout.words));

// A row: { op, close }. The op does one job and counts it in tally[0].

/** Main's end. The worker is a script that keeps nothing: it answers each job inside its post(). */
function mainRow(lib, tally, layout) {
  const q = lib.mpmc(layout, { mode: "transfer" }), hear = new Map(), src = array(layout);
  const say = (type, d) => { hear.get("lw:mq:" + type)(d); };
  let w = 0, turn = ONCE, runs = 0;
  q.join({
    on(type, fn) { hear.set(type, fn); return () => { hear.delete(type); }; },
    post(type, d) {
      if (type === "lw:mq:join") say("hello", { id: 0, k: 1 });
      else if (type === "lw:mq:gen") { w = d.w; say("want", { id: 0, k: 1, w, n: INFLIGHT }); }
      else if (type === "lw:mq:job") {
        if (turn === BACK) { turn = ONCE; say("back", { id: 0, k: 1, w, t: d.t }); return; }
        if (d.p[0] === tally[0] && d.p.length === layout.words) runs++;
        say("done", { id: 0, k: 1, w, n: 1 });
      }
    },
  });
  if (q.workers !== 1) throw fail("MF kept main: the scripted worker did not join");
  return {
    op(i) {
      src[0] = tally[0]; turn = i & 3; runs = 0;
      if (q.push(src, 0) !== 0) throw fail("push() was refused");
      if (runs !== 1 || !q.settle(q.ticket)) throw fail("job " + i + " ran " + runs + " times");
      tally[0]++;
    },
    close() { q.dispose(); },
  };
}

/** The worker's end. Main is a script: it posts each job, and again when it comes back. */
function workerRow(lib, tally, layout) {
  const lab = newLab();
  let runs = 0, places = 0, backs = 0, t = 0;
  const w = syncWorker(lib.defineWorker(labWorker)._source, lab);
  const say = (type, d) => { w.postMessage({ t: "lw:mq:" + type, i: 0, d }); };
  w.onmessage = ({ data: { t: type, d } }) => {
    if (type === "lw:mq:hello") say("gen", { id: 0, k: d.k, w: 1, g: 0, mode: "transfer", cap: layout.capacity, words: layout.words, type: layout.type === "f64" ? 1 : 0 });
    else if (type === "lw:mq:done") places -= d.n;
    else if (type === "lw:mq:back") { places--; backs++; }
    else if (type === "error") throw fail("MF: the worker failed: " + d.message);
  };
  let turn = ONCE;
  const job = () => {
    const p = array(layout);
    p[0] = t;
    places++;
    say("job", { id: 0, k: 1, w: 1, t, n: layout.words, p });
  };
  const end = lab.open(layout, { inflight: INFLIGHT, onJob(v, o, n, ticket) {
    if (v[o] === t && ticket === t) runs++;
    return turn === LATER ? true : undefined;
  } });
  if (!end.attached) throw fail("MF kept worker: the end is not attached");
  end.drain();
  return {
    op(i) {
      turn = i & 3; runs = 0; backs = 0;
      t = (t + 1) & 0xFFFFF;
      job();
      if (turn === BACK) {
        end.unwatch();
        if (backs !== 1) throw fail("job " + i + " did not come back");
        end.drain();
        job();
      }
      if (end.drain() !== 1 || runs !== 1) throw fail("job " + i + " ran " + runs + " times");
      if (turn === LATER) end.done(t);
      if (places !== 0) throw fail(places + " places taken after job " + i);
      tally[0]++;
    },
    close() { end.dispose(); },
  };
}

/** Both. */
function bothRow(lib, tally, layout) {
  const q = lib.mpmc(layout, { mode: "transfer" }), h = lib.defineWorker(labWorker), lab = newLab(), src = array(layout);
  let runs = 0, turn = ONCE;
  onError(h);
  spawnOn(h, (source) => syncWorker(source, lab));
  const end = lab.open(layout, { inflight: INFLIGHT, onJob(v, o, n) {
    if (v[o] === tally[0] && n === layout.words) runs++;
    return turn === LATER ? true : undefined;
  } });
  q.join(h);
  end.drain();
  if (q.workers !== 1) throw fail("MF kept both: the worker did not join");
  return {
    op(i) {
      src[0] = tally[0]; turn = i & 3; runs = 0;
      if (q.push(src, 0) !== 0) throw fail("push() was refused");
      const t = q.ticket;
      if (turn === BACK) end.unwatch();             // the next drain() asks for it again
      if (turn === EARLY && !q.settle(t)) throw fail("settle() was refused");
      if (end.drain() !== 1 || runs !== 1) throw fail("job " + i + " ran " + runs + " times");
      if (turn === LATER) end.done(t);
      if (turn !== EARLY && !q.settle(t)) throw fail("settle() was refused");
      tally[0]++;
    },
    close() { q.dispose(); end.dispose(); h.destroy(); },
  };
}
const ROWS = Object.freeze({ main: mainRow, worker: workerRow, both: bothRow });

/**
 * What one of `n` ops leaves alive, in bytes: heap, and data (the memory of arrays, outside the heap). Each edge is read after two
 * forced collections, because the data of an array can be freed after the collection that found it dead; the next one waits for that.
 * Also major and minor, the collections V8 ran by itself in between. Nothing else runs on this thread in the window.
 */
async function leaves(op, n) {
  const seen = { heap: NaN, data: NaN, marks: 0, major: 0, minor: 0, turns: 0 }, at = new Float64Array(4);
  const read = (k) => {
    globalThis.gc(); globalThis.gc();
    const m = process.memoryUsage();
    at[k] = m.heapUsed; at[k + 1] = m.arrayBuffers;
  };
  const obs = new PerformanceObserver((list) => {
    for (const { detail } of list.getEntries()) {
      if ((detail.flags & PERF.NODE_PERFORMANCE_GC_FLAGS_FORCED) !== 0) seen.marks++;
      else if (seen.marks === EDGE) {
        if (detail.kind === PERF.NODE_PERFORMANCE_GC_MAJOR) seen.major++;
        else if (detail.kind === PERF.NODE_PERFORMANCE_GC_MINOR) seen.minor++;
      }
    }
  });
  obs.observe({ entryTypes: ["gc"] });
  try {
    for (let k = 0; k < LATE_TURNS; k++) await immediate();   // entries of collections before this window
    seen.marks = seen.major = seen.minor = 0;
    read(0);
    for (let i = 0; i < n; i++) op(i);
    read(2);
    for (; seen.marks < 2 * EDGE && seen.turns < SETTLE_TURNS; seen.turns++) await immediate();
    for (let k = 0; k < LATE_TURNS; k++) await immediate();
  } finally { obs.disconnect(); }
  seen.heap = (at[2] - at[0]) / n; seen.data = (at[3] - at[1]) / n;
  return seen;
}

async function reading(lib, name) {
  const r = {}, tally = new Float64Array(1);
  let row = ROWS[name](lib, tally, LAYOUT);
  try {
    let before = 0;
    const { m, rep, n } = retention(row.op, { ops: OPS, warmup: WARM, stabilize: true },
      { maxBytesPerOp: MAX_BYTES }, () => { before = tally[0]; });
    Object.assign(r, { jobs: tally[0] - before - WARM, bytesPerOp: m.bytesPerOp, verdict: rep.verdict, n });
  } finally { row.close(); }
  tally[0] = 0;
  row = ROWS[name](lib, tally, GC_LAYOUT);
  try {
    for (let i = 0; i < WARM; i++) row.op(i);
    tally[0] = 0;
    r.gc = await leaves(row.op, GC_OPS);
  } finally { row.close(); }
  r.gcJobs = tally[0];
  return r;
}
/**
 * One reading. It judges what is alive after forced collections, never whether or when V8 collected: a major collection in a
 * window that keeps nothing is no fault. A window that ends as far below its start as the limit lost memory that is not the
 * jobs', which can hide what they kept: that is no reading, and it fails.
 */
function keptWhy(r) {
  if (r.jobs !== OPS) return "jobs " + r.jobs + " != " + OPS;
  if (r.gcJobs !== GC_OPS) return "jobs in the second window " + r.gcJobs + " != " + GC_OPS;
  if (r.gc.marks !== 2 * EDGE) return "marks " + r.gc.marks + " != " + 2 * EDGE;   // each gc() was a full collection
  if (!Number.isFinite(r.bytesPerOp)) return "bytesPerOp " + r.bytesPerOp;
  if (!(r.gc.heap >= -MAX_BYTES && r.gc.data >= -MAX_BYTES)) return "no reading in the second window: " + r.gc.heap + ", " + r.gc.data;
  const why = [];
  if (r.verdict !== "pass") why.push("verdict " + r.verdict);
  if (!(r.gc.heap <= MAX_BYTES)) why.push("heap kept in the second window");
  if (!(r.gc.data <= MAX_BYTES)) why.push("array data kept in the second window");
  return why.join(", ");
}
const sayKept = (r) => "B/job=" + (r.bytesPerOp === null ? "none" : r.bytesPerOp.toFixed(2)) + " verdict=" + r.verdict + " n=" + r.n +
  " | second window: heap=" + r.gc.heap.toFixed(2) + " data=" + r.gc.data.toFixed(2) + " major=" + r.gc.major + " minor=" + r.gc.minor + " marks=" + r.gc.marks;

/** Every leg of keptWhy(), on literals. */
function keptModels() {
  const G = { jobs: OPS, gcJobs: GC_OPS, bytesPerOp: 0.01, verdict: "pass" }, W = { heap: 0.01, data: 0, marks: 4, major: 0, minor: 14 };
  const row = (r, gc) => keptWhy({ ...G, ...r, gc: { ...W, ...gc } });
  const rows = [
    [row(), ""], [row({}, { major: 3 }), ""], [row({}, { heap: MAX_BYTES, data: MAX_BYTES }), ""], [row({}, { heap: -MAX_BYTES, data: -MAX_BYTES }), ""],
    [row({ jobs: 1 }), "jobs 1 != " + OPS],
    [row({ gcJobs: 1 }), "jobs in the second window 1 != " + GC_OPS],
    [row({}, { marks: 3 }), "marks 3 != 4"],
    [row({ bytesPerOp: null, verdict: "inconclusive" }), "bytesPerOp null"],
    [row({}, { heap: NaN }), "no reading in the second window: NaN, 0"],
    [row({}, { data: NaN }), "no reading in the second window: 0.01, NaN"],
    [row({}, { heap: -8.5 }), "no reading in the second window: -8.5, 0"],
    [row({}, { data: -8.5 }), "no reading in the second window: 0.01, -8.5"],
    [row({ bytesPerOp: 9, verdict: "fail" }), "verdict fail"],
    [row({}, { heap: 8.5 }), "heap kept in the second window"],
    [row({}, { data: 8.5 }), "array data kept in the second window"],
  ];
  const bad = rows.filter(([got, want]) => got !== want).map(([got, want]) => "'" + got + "' is not '" + want + "'");
  log("    MF kept, models: " + rows.length + " rows, bad=" + bad.length);
  if (bad.length !== 0) throw fail("MF kept, models: " + bad.join("; "));
}

/** In a process with no JIT: retention() refuses any other. Returns the readings judged, "3+3". */
export async function mfRetention() {
  if (typeof globalThis.gc !== "function") throw fail("MF kept: needs node --expose-gc (fail closed)");
  keptModels();
  // A major collection that V8 runs by itself makes code that is not in use older, and the old code is dropped; a forced one
  // does not. After a few of them in a window the heap ends far below its start, by memory that is not the jobs'. So V8 keeps
  // all code, from here to the end of the process.
  setFlagsFromString("--no-flush-bytecode");
  const lib = await engine();
  let clean = 0, controls = 0;
  const bad = [];
  for (const name of Object.keys(ROWS)) {
    const r = await reading(lib, name), why = keptWhy(r);
    log("    MF kept " + name + ": " + sayKept(r) + " why='" + why + "'");
    if (why !== "") bad.push(name + ": " + why);
    clean++;
  }
  if (bad.length !== 0) throw fail("MF kept " + bad.join(" | "));
  for (const [id, name] of [["mainKeepsArrays", "main"], ["mainKeepsArrays", "both"], ["workerKeepsJobs", "worker"]]) {
    const r = await reading(await engine(id), name);
    log("    MF kept " + name + " with " + id + ": " + sayKept(r));
    control(id + ", " + name, keptWhy(r), "verdict fail, heap kept in the second window, array data kept in the second window");
    if (!(r.bytesPerOp >= KEPT_BYTES)) throw fail("MF control " + id + ": bytesPerOp " + r.bytesPerOp + " < " + KEPT_BYTES);
    if (!(r.gc.heap >= KEPT_BYTES)) throw fail("MF control " + id + ": heap " + r.gc.heap + " < " + KEPT_BYTES);
    // It keeps every array, so the data must be read in full.
    if (!(Math.abs(r.gc.data - GC_BYTES) <= MAX_BYTES)) throw fail("MF control " + id + ": data " + r.gc.data + ", not " + GC_BYTES);
    controls++;
  }
  return clean + "+" + controls;
}

// ---------------------------------------------------------------------------
// cycles.
// ---------------------------------------------------------------------------
const CYCLES = 64, JOBS_A_CYCLE = 5;
// Per cycle: the queue, 2 ends, 7 listeners of main on each handle, 4 of each end on its ctx, 5 arrays and the 2 of the
// jobs that are posted again.
const TRACKED = 1 + 2 + 2 * 7 + 2 * 4 + JOBS_A_CYCLE + INFLIGHT;

/** One queue from its start to dispose(). `stays` lives on; `dies` is terminated and spawned again by the next one. */
function cycle(lib, stays, dies, track) {
  const q = lib.mpmc(LAYOUT, { mode: "transfer" }), src = [0, 0, 0, 0], tickets = [];
  let held = 0, ran = 0;
  track(q);
  spawnOn(dies.h, (source) => syncWorker(source, dies.lab, dies.seen));
  const a = dies.lab.open(LAYOUT, { inflight: INFLIGHT, onJob: () => { held++; return true; } });
  const b = stays.lab.open(LAYOUT, { inflight: INFLIGHT, onJob: () => { ran++; } });
  track(a); track(b);
  q.join(dies.h); q.join(stays.h);
  a.drain();                                       // the only one that wants jobs: it gets two
  for (let j = 0; j < JOBS_A_CYCLE; j++) {
    if (q.push(src, 0) !== 0) throw fail("push() was refused");
    tickets.push(q.ticket);
  }
  a.drain();
  dies.h.terminate();
  dies.lab.open = null;                            // it holds the worker that is gone
  b.drain(); b.drain();
  if (held !== INFLIGHT || ran !== JOBS_A_CYCLE || q.reissued !== INFLIGHT) throw fail("MF cycles: held " + held + ", ran " + ran + ", reissued " + q.reissued);
  for (const t of tickets) if (!q.settle(t)) throw fail("MF cycles: settle() was refused");
  if (q.pending !== 0 || q.workers !== 1) throw fail("MF cycles: pending " + q.pending + ", workers " + q.workers);
  q.dispose();
  if (b.attached) throw fail("MF cycles: the end was not told");
  b.dispose();
}

// size() only falls: a collected object stays collected, a kept one never is. How many rounds the finalizers need depends
// on the load of the host, so wait for the number `want`. After MAX_SETTLES rounds the size is judged as it is.
const MAX_SETTLES = 40;

/** "" or what is left after `n` cycles, while the caller still has both handles. pin: keep this tracked array. want: what a control leaves. */
async function cycles(lib, n, want = 0, pin = -1) {
  const { tracker, leaks } = makeTracker(), pinned = [];
  let tracked = 0, arrays = 0, watch = true;
  const track = (x) => { if (watch) { tracker.track(x, NOOP_CLEANUP, "MF"); tracked++; } };
  const seen = (type, d) => {
    if (type !== "lw:mq:job") return;
    track(d.p);
    if (arrays++ === pin) pinned.push(d.p);
  };
  const side = () => {
    const h = lib.defineWorker(labWorker), on = h.on;
    onError(h);
    h.on = (type, fn) => { track(fn); return on.call(h, type, fn); };
    return { h, lab: newLab(track), seen };
  };
  const stays = side(), dies = side();
  spawnOn(stays.h, (source) => syncWorker(source, stays.lab, seen));
  try {
    for (let i = 0; i < n; i++) cycle(lib, stays, dies, track);
    for (let i = 0; i < SETTLES || (i < MAX_SETTLES && tracker.size() > want); i++) await settle();
    const left = tracker.size();
    if (tracked !== n * TRACKED) throw fail("MF cycles: " + tracked + " objects tracked in " + n + " cycles, not " + n * TRACKED);
    // An object that was collected is reported once.
    if (leaks.length + left !== tracked) throw fail("MF cycles: " + leaks.length + " objects collected and " + left + " left, of " + tracked);
    if (pinned.length !== (pin < 0 ? 0 : 1)) throw fail("MF cycles: pinned " + pinned.length);
    watch = false;
    cycle(lib, stays, dies, track);                // the handles and the worker that stayed were alive, and still work
    return left === 0 ? "" : left + " of " + tracked + " objects left";
  } finally { stays.h.destroy(); dies.h.destroy(); }
}

async function cycleRows(lib) {
  const why = await cycles(lib, CYCLES);
  log("    MF cycles: " + CYCLES + " queues, " + CYCLES * TRACKED + " objects tracked, why='" + why + "'");
  if (why !== "") throw fail("MF cycles: " + why);
  const of = " of " + CYCLES * TRACKED + " objects left";
  control("listenerNotRemoved", await cycles(await engine("listenerNotRemoved"), CYCLES, 2 * CYCLES), 2 * CYCLES + of);
  control("workerListenerKept", await cycles(await engine("workerListenerKept"), CYCLES, CYCLES), CYCLES + of);
  control("one pinned array", await cycles(lib, CYCLES, 1, 17), "1" + of);
}

// ---------------------------------------------------------------------------
// threads.
// ---------------------------------------------------------------------------
const MEMBERS = 4, JOBS = 1200, CONTROL_JOBS = 300, EVERY = 60;
const QUIET_MS = 50, LIMIT_MS = 30000;             // no job settled for so long: ask whether all are at rest; the most a run may take
const RUNS = 0, DEATHS = 1, OVER = 2, JOB = 4;     // words of the test's own counters; one per job from JOB on
const HOW = Object.freeze(["exit", "terminate", "leave", "unwatch"]);

/** Serialized: the user code of a worker. */
function member(ctx) {
  var cfg = null, ctl = null, busy = 0;            // busy: what has begun here and is not over
  var stopped = [];                                // ends after unwatch(), until main answers
  function open() {
    var running = 0, gone = false;
    function leave() { if (!gone) { gone = true; me.dispose(); open(); } }
    var me = ctx.mpmc(cfg.layout, { inflight: cfg.inflight, onJob: function (v, o, n, t) {
      var j = v[o], nth = Atomics.add(ctl, cfg.RUNS, 1) + 1, odd = ((nth / cfg.every) & 1) === 1;
      function good() { return n === cfg.layout.words && j >= 0 && j < cfg.jobs && v[o] === j && v[o + 1] === (j ^ 0x5a5a5a) && v[o + 2] === -j && v[o + 3] === j * 3; }
      var bad = !good();
      if (!bad) Atomics.add(ctl, cfg.JOB + j, 1);
      if (++running > cfg.inflight) Atomics.add(ctl, cfg.OVER, 1);
      function send() { ctx.post("res", { t: t, j: j, bad: bad }); }

      if (nth % cfg.every === 0 && cfg.how !== "terminate") {
        Atomics.add(ctl, cfg.DEATHS, 1);
        if (cfg.how === "exit") {
          if (odd) send();
          process.exit(0);
          for (;;);                                // it takes effect at a loop edge or a call
        }
        if (cfg.how === "leave") {
          if (odd) { leave(); return true; }       // this job is dropped
          busy++;
          setImmediate(function () { busy--; leave(); });
        }
        if (cfg.how === "unwatch") {
          // odd: its place is free just before the stop, so main sends a job that finds the end stopped.
          if (odd) { running--; me.done(t); send(); }
          me.unwatch();
          stopped.push(me);
          busy++;
          ctx.post("stopped", null);
          if (odd) return true;
        }
      }

      var turns = nth & 3, early = (nth & 4) !== 0;
      if (turns === 0 && early) { running--; send(); return undefined; }
      busy++;
      (function step() {
        if (turns-- > 0) { setImmediate(step); return; }
        if (!good()) bad = true;
        if (early) { running--; me.done(t); send(); busy--; return; }   // its place first, then the result
        send();
        setImmediate(function () { running--; me.done(t); busy--; });
      })();
      return true;
    } });
    if (!me.watch()) throw new Error("watch() returned false");
  }
  ctx.on("go", function (d) { cfg = d; ctl = d.ctl; open(); });
  // Behind every job that main posted before it heard of the stop.
  ctx.on("goOn", function () { stopped.shift().watch(); busy--; });
  ctx.on("ping", function (n) {
    (function step() { if (busy > 0) setImmediate(step); else ctx.post("pong", n); })();
  });
}

/**
 * One run, until every worker is at rest. Resolves to the tally; rejects when it is not over in LIMIT_MS or a worker fails.
 * Its own listeners are on the handle before join(), so they count a message before the engine acts on it.
 */
async function run(what, lib, how, jobs) {
  const ctl = new Int32Array(new SharedArrayBuffer((JOB + jobs) * 4));
  const q = lib.mpmc(LAYOUT, { mode: "transfer" });
  const t = { how, jobs, settled: 0, missing: 0, twice: 0, wrong: 0, over: 0, pending: 0, held: 0, workers: 0, deaths: 0, results: 0,
    lost: 0, reissued: 0, extra: 0, backs: 0, places: 0, mode: q.mode };
  const hs = [], ids = [], stops = [];             // ids[i]: the ends of handle i, k -> worker id
  const jobOf = new Map(), at = new Map();         // ticket -> its job; ticket -> the worker id that has it, while unsettled
  const out = new Map();                           // worker id -> the places main has filled
  const settled = new Uint8Array(jobs), src = new Int32Array(LAYOUT.words);
  let next = 0, terms = 0, due = 0, moved = 0, over = false;
  let round = 0, seenAt = 0, waiting = new Set(), idle = null, limit = null, finish, stop;
  const ended = new Promise((ok, no) => { finish = ok; stop = no; });
  const guard = (f) => (...a) => { if (over) return; try { f(...a); } catch (e) { stop(e); } };

  const post = (i, type, d) => { hs[i].post(type, d); };
  const ask = guard(() => { round++; seenAt = moved; waiting = new Set(hs.keys()); hs.forEach((h, i) => { post(i, "ping", round); }); });
  const arm = () => { clearTimeout(idle); idle = setTimeout(ask, QUIET_MS); };

  const free = (w, n) => { if (out.has(w)) out.set(w, out.get(w) - n); };
  const lose = (w) => { out.delete(w); at.forEach((x, ticket) => { if (x === w) { at.delete(ticket); t.lost++; } }); };
  const unsettled = (i) => { let n = 0; at.forEach((w) => { ids[i].forEach((x) => { if (x === w) n++; }); }); return n; };

  const boot = (i) => {
    spawnOn(hs[i], (source) => thread(i, source));
    q.join(hs[i]);
    post(i, "go", { ctl, how, jobs, every: EVERY, layout: LAYOUT, inflight: INFLIGHT, RUNS, DEATHS, OVER, JOB });
    if (waiting.has(i)) post(i, "ping", round);    // the one before took the question with it
  };
  const again = (i) => {
    moved++;
    ids[i].forEach(lose);
    ids[i].clear();
    hs[i].terminate();
    boot(i);
  };
  const thread = (i, source) => {
    const w = new NodeWorker(THREAD_ENTRY, { workerData: { source } });
    const me = { onmessage: null, over: false,
      postMessage(m, list) { w.postMessage(m, list); },
      terminate() { me.over = true; stops.push(w.terminate()); } };
    w.on("message", guard((data) => { if (me.onmessage !== null) me.onmessage({ data }); }));
    w.on("error", guard((e) => { throw fail(what + ": worker " + i + " failed: " + e.message); }));
    w.on("exit", guard(() => {
      if (me.over) return;
      if (how !== "exit") throw fail(what + ": worker " + i + " exited");
      terms++;
      again(i);
    }));
    return me;
  };

  const fill = () => {
    while (next < jobs) {
      src[0] = next; src[1] = next ^ 0x5a5a5a; src[2] = -next; src[3] = next * 3;
      const r = q.push(src, 0);
      if (r === 1) return;
      if (r !== 0) throw fail(what + ": push() returned " + r);
      jobOf.set(q.ticket, next++);
    }
  };
  const result = (d) => {
    t.results++; moved++;
    if (d.bad) t.wrong++;
    if (!q.settle(d.t)) return;
    const j = jobOf.get(d.t);
    if (j !== d.j) t.wrong++;
    if (settled[j]++ !== 0) t.twice++;
    at.delete(d.t);
    t.settled++;
    arm();
    if (how === "terminate" && t.settled % EVERY === 0 && t.settled < jobs) due++;
    if (due > 0) {
      let most = 0, victim = -1;
      for (let k = 0; k < MEMBERS; k++) {          // from another one each time, or one of them would get every tie
        const i = (terms + k) % MEMBERS, n = unsettled(i);
        if (n > most) { most = n; victim = i; }
      }
      if (victim >= 0) { due--; terms++; again(victim); }
    }
    fill();
    if (t.settled === jobs) { clearTimeout(idle); ask(); }
  };

  try {
    limit = setTimeout(() => { stop(fail(what + ": not over in " + LIMIT_MS + " ms, " + t.settled + " of " + jobs + " settled (FAIL timeout)")); }, LIMIT_MS);
    for (let i = 0; i < MEMBERS; i++) {
      const h = lib.defineWorker(member), real = h.post;
      hs.push(h); ids.push(new Map());
      h.post = (type, d, list) => {
        if (type.startsWith("lw:mq:")) moved++;
        if (type === "lw:mq:gen") { ids[i].set(d.k, d.w); out.set(d.w, 0); }
        else if (type === "lw:mq:job") {
          const n = (out.get(d.w) ?? 0) + 1;
          at.set(d.t, d.w); out.set(d.w, n);
          if (n > INFLIGHT) t.over++;
        }
        real.call(h, type, d, list);
      };
      for (const type of ["hello", "no", "want", "stop"]) h.on("lw:mq:" + type, () => { moved++; });
      h.on("lw:mq:done", (d) => { moved++; free(d.w, d.n); });
      h.on("lw:mq:back", (d) => { moved++; t.backs++; free(d.w, 1); if (at.get(d.t) === d.w) at.delete(d.t); });
      h.on("lw:mq:left", (d) => { moved++; if (ids[i].has(d.k)) { lose(ids[i].get(d.k)); ids[i].delete(d.k); } });
      h.on("error", (e) => { stop(fail(what + ": worker " + i + " failed: " + e.message)); });
      h.on("res", guard(result));
      h.on("stopped", guard(() => { moved++; post(i, "goOn", null); }));
      h.on("pong", guard((n) => {
        if (n !== round || !waiting.delete(i) || waiting.size !== 0) return;
        if (moved === seenAt) finish();
        else if (t.settled === jobs) ask();
        else arm();
      }));
      boot(i);
    }
    arm();
    fill();
    await ended;
    for (let j = 0; j < jobs; j++) {
      if (settled[j] === 0) t.missing++;
      t.extra += Math.max(0, ctl[JOB + j] - 1);
    }
    t.over += ctl[OVER];
    t.deaths = how === "terminate" ? terms : ctl[DEATHS];
    t.pending = q.pending; t.held = q.held; t.workers = q.workers; t.reissued = q.reissued;
    out.forEach((n) => { t.places += Math.abs(n); });
    return t;
  } finally {
    over = true;
    clearTimeout(idle); clearTimeout(limit);
    q.dispose();
    for (const h of hs) h.destroy();
    await Promise.all(stops);
  }
}

/** "" or the first thing that is wrong with a run. */
function threadWhy(t) {
  if (t.mode !== "transfer") return "mode " + t.mode;
  if (t.missing !== 0) return "jobs missing";
  if (t.twice !== 0) return "jobs settled twice";
  if (t.wrong !== 0) return "wrong payload";
  if (t.over !== 0) return "over inflight";
  if (t.pending !== 0 || t.held !== 0) return "pending " + t.pending + ", held " + t.held;
  if (t.settled !== t.jobs) return "settled " + t.settled + " of " + t.jobs;
  // terminate(): main counts settled jobs, and the last one ends the run. The others count runs.
  const deaths = Math.floor((t.how === "terminate" ? t.jobs - 1 : t.jobs) / EVERY);
  if (t.deaths < deaths) return "deaths " + t.deaths + " of " + deaths;
  if (t.reissued !== t.lost) return "reissued " + t.reissued + ", not " + t.lost;
  if (t.extra > t.reissued) return "extra runs " + t.extra + " > " + t.reissued;
  if (t.places !== 0) return "places " + t.places;
  if (t.workers !== MEMBERS) return "workers " + t.workers;
  if (t.how === "unwatch" ? t.backs === 0 || t.lost !== 0 : t.lost === 0) return "lost " + t.lost + ", handed back " + t.backs + ": not a test of " + t.how;
  return "";
}
const sayRun = (t) => "deaths=" + t.deaths + " jobs=" + t.jobs + " results=" + t.results + " missing=" + t.missing + " twice=" + t.twice + " wrong=" + t.wrong +
  " over=" + t.over + " pending=" + t.pending + " held=" + t.held + " reissued=" + t.reissued + "/" + t.lost + " extra runs=" + t.extra + " back=" + t.backs +
  " places=" + t.places + " workers=" + t.workers;

/** Every leg of threadWhy(), on literals. */
function threadModels() {
  const G = { how: "exit", jobs: 1200, settled: 1200, missing: 0, twice: 0, wrong: 0, over: 0, pending: 0, held: 0, workers: 4, deaths: 20, results: 1200,
    lost: 9, reissued: 9, extra: 9, backs: 0, places: 0, mode: "transfer" };
  const U = { ...G, how: "unwatch", lost: 0, reissued: 0, extra: 0, backs: 1 };
  const rows = [
    [G, ""], [U, ""], [{ ...G, how: "terminate", deaths: 19 }, ""],
    [{ ...G, mode: "shared" }, "mode shared"],
    [{ ...G, missing: 1, settled: 1199, pending: 1 }, "jobs missing"],
    [{ ...G, twice: 1 }, "jobs settled twice"],
    [{ ...G, wrong: 1 }, "wrong payload"],
    [{ ...G, over: 1 }, "over inflight"],
    [{ ...G, pending: 1 }, "pending 1, held 0"],
    [{ ...G, held: 1 }, "pending 0, held 1"],
    [{ ...G, settled: 1201 }, "settled 1201 of 1200"],
    [{ ...G, deaths: 19 }, "deaths 19 of 20"],
    [{ ...G, how: "terminate", deaths: 18 }, "deaths 18 of 19"],
    [{ ...G, reissued: 10 }, "reissued 10, not 9"],
    [{ ...G, extra: 10 }, "extra runs 10 > 9"],
    [{ ...U, extra: 1 }, "extra runs 1 > 0"],
    [{ ...G, places: 1 }, "places 1"],
    [{ ...G, workers: 5 }, "workers 5"],
    [{ ...G, lost: 0, reissued: 0, extra: 0 }, "lost 0, handed back 0: not a test of exit"],
    [{ ...U, backs: 0 }, "lost 0, handed back 0: not a test of unwatch"],
  ];
  const bad = rows.map(([t, want]) => [threadWhy(t), want]).filter(([got, want]) => got !== want).map(([got, want]) => "'" + got + "' is not '" + want + "'");
  log("    MF threads, models: " + rows.length + " rows, bad=" + bad.length);
  if (bad.length !== 0) throw fail("MF threads, models: " + bad.join("; "));
}

async function threadRows(lib) {
  threadModels();
  for (const how of HOW) {
    const t = await run("MF threads " + how, lib, how, JOBS), why = threadWhy(t);
    log("    MF threads " + how + ": " + sayRun(t) + " why='" + why + "'");
    if (why !== "") throw fail("MF threads " + how + ": " + why);
  }
  for (const [id, how, want] of [["noReissue", "terminate", "jobs missing"], ["leaveSilent", "leave", "jobs missing"], ["overInflight", "unwatch", "over inflight"]]) {
    const t = await run("MF control " + id, await engine(id), how, CONTROL_JOBS);
    log("    MF threads " + how + " with " + id + ": " + sayRun(t));
    control(id, threadWhy(t), want);
  }
}

/** The parts that need no flag but --expose-gc. */
export async function mfTier() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") {
    throw fail("MF: no SharedArrayBuffer / Atomics.waitAsync: the test's counters and watch() need them (fail closed)");
  }
  if (typeof globalThis.gc !== "function") throw fail("MF: needs node --expose-gc (fail closed)");
  const lib = await engine();
  await cycleRows(lib);
  await threadRows(lib);
}

// Standalone run.
if (isMainThread && process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  const t0 = Date.now(), jit = jitWhy(process.execArgv);
  try {
    const kept = jit === "" ? "kept " + await mfRetention() : "`kept` was NOT run: " + jit;
    await mfTier();
    log("  MF ok (" + (Date.now() - t0) + " ms); " + kept);
    process.exit(0);
  } catch (e) {
    log("  MF FAIL: " + e.message);
    process.exit(1);
  }
}
