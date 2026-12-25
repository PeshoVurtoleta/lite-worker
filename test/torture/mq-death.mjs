// test/torture/mq-death.mjs -- M13, the deaths of mpmc(): a worker is lost at every step of a
// job, main recovers, and nothing of the old memory stays. Worker.js by its text; real threads
// through mq-lib.mjs, the retention rows over the in-process mock of harness.mjs (a Crew
// keeps every memory by itself, so it cannot judge that).
//
// `npm run torture` does not run this tier yet. By hand: node --expose-gc test/torture/mq-death.mjs
//
//   points   5 steps, one death each, inflight 1, the other worker at rest, the result lane
//            read before terminate(): right after the claim (OWNER is still 0), right after
//            OWNER, in the middle of the job, right after its result, right after the finished
//            mark. `reissued` goes up by 1, 1, 1, 0, 0; the job ran 1, 1, 2, 1, 1 times in
//            all and is settled once. WHERE it died is read from the thread's own counts
//            of its calls, and from OWNER, never assumed from the trigger.
//   leave    a worker disposes its end while a job of its own runs: nobody calls terminate(),
//            and the job still reaches the other worker.
//   soak     7 rows of 12 deaths and at least 1,200 jobs, 4 threads, capacity 8, inflight 2:
//            the 5 steps, at a seeded call; terminate() of a thread that is held with 2
//            running jobs, and every other time of one that runs, at a step nobody knows;
//            dispose() with 2 running jobs, whose results come only after main has issued
//            both again. Each death: read the lane, terminate(), spawn(), join(). Each job
//            settled once, none missing, no wrong payload, nothing pending or held, no more
//            extra runs than `reissued`, one new memory per death. Main pushes until the
//            deaths have happened, at most 12,000 jobs.
//   kept     1,024 times: a worker joins, claims a job, is terminated, and its job goes to
//            another worker that stays all the time. Each memory is tracked once the next one
//            is in use, main's object and those the workers were sent: 0 are left after
//            settleAll(), with the queue still alive and working.
//   dispose  the caller keeps the queue, the handles and the living worker after dispose():
//            the SharedArrayBuffer and main's private ArrayBuffer are collected. With a joined
//            worker, after a recovery, and with a joined worker that has left. Before
//            dispose() exactly one of each is there: the tracker sees both.
//
// Controls, edits of Worker.js (mq-lib.mjs ANCHORS), each with its exact reason:
//   unknownKept         OWNER 0 counts as a living worker's: the job of the first point is
//                       missing, there and in the soak; the other 4 points stay green;
//   noReissue           nothing is issued again: the job is missing at the first 3 points;
//   leaveSilent         the worker does not say that it left: the job stays pending;
//   oldMemoryKept       main keeps each old memory: one object each is left;
//   workerKeepsOld      the worker that stays keeps each old memory: one object each is left;
//   one pinned memory   the test itself keeps one of them: 1 is left;
//   retainAfterDispose  dispose() clears nothing: both buffers are left;
//   retainSab, retainI32, retainPv        each alone keeps the shared one;
//   retainMineI, retainMine               each alone keeps main's own;
//   workerKeepsLast     a worker that was told the end keeps its memory: that one is left.
//
// Pins, which no control reaches: the counts at the 5 points, the number of memories in the
// soak, the floors of `reissued`, the queue that still works after `kept`.
//
// What it cannot see:
//   - a thread that goes on for long after terminate(): node ended every one that was let go
//     right before the call before its next step (0 of 72 got further);
//   - a death between two plain writes, or inside one engine step without an Atomics call;
//   - a browser: a worker that dies there without terminate() is seen by nobody, here too;
//     and an exit is node's process.exit(), a clean end of the thread, not a crash;
//   - what a real thread keeps of an old memory: `kept` and `dispose` run both ends in one
//     thread, where a message is delivered in a microtask;
//   - a buffer that is kept outside JavaScript's heap: a collected object is the proof here;
//   - maxReissues and a recovery that fails (unit tests), and main's dispose() under fire.

import { makeTracker, settleAll, xorshift32, NOOP_CLEANUP } from "./harness.mjs";
import {
  SEED, LIMIT_MS, R, C, log, fail, controlWhy, engine, checkAnchors, conform, withCrew, whySettled, runAlone, until,
} from "./mq-lib.mjs";

// job.mid is the step after the job's asynchronous part and before its result.
const POINTS = Object.freeze([
  { name: "after the claim", on: "claim", when: "after", mode: "mixed", floor: 6 },
  { name: "after OWNER", on: "owner.take", when: "after", mode: "mixed", floor: 6 },
  { name: "mid job", on: "job.mid", when: "before", mode: "async", floor: 6 },
  { name: "after the result", on: "job.result", when: "after", mode: "mixed", floor: 0 },
  { name: "after the mark", on: "owner.mark", when: "after", mode: "mixed", floor: 0 },
]);
// Calls of a thread per step of a job, in this order.
const STEPS = Object.freeze(["claim", "owner.take", "job.run", "job.mid", "job.result", "owner.mark"]);
const SOAK = Object.freeze({ DEATHS: 12, JOBS: 1200, CAP_JOBS: 12000, GAP: 90, MEMBERS: 4, CAP: 8, INFLIGHT: 2, SPREAD: 12 });
const CYCLES = 1024, CTRL_CYCLES = 64;

function control(id, got, want) {
  const why = controlWhy(got, want);
  log("    M13 control " + id + ": '" + got + "'");
  if (why !== "") throw fail("M13 control " + id + ": " + why);
}

// ---------------------------------------------------------------------------
// One death at each step, everybody else at rest.
// ---------------------------------------------------------------------------
/** What the points must look like: the thread's counts at its end (STEPS), OWNER's sign, `reissued`, runs of the job. */
const POINT_WANT = Object.freeze([
  "died at 1,0,0,0,0,0 OWNER 0, reissued 1, ran 1",
  "died at 1,1,0,0,0,0 OWNER 1, reissued 1, ran 1",
  "died at 1,1,1,1,0,0 OWNER 1, reissued 1, ran 2",
  "died at 1,1,1,1,1,0 OWNER 1, reissued 0, ran 1",
  "died at 1,1,1,1,1,1 OWNER -1, reissued 0, ran 1",
]);

/** Member 0 dies with job 0 at the point p, member 1 looks at the ring once main has recovered. "" or what is wrong. */
const pointRow = (what, lib, p) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  crew.arm(0, { on: POINTS[p].on, when: POINTS[p].when, do: "exit" });
  if (crew.push() !== 0) throw fail("push() was refused");
  crew.post(0, "drain");
  await crew.exited(0);
  const ticket = crew.ticketOf[0], counts = STEPS.map((on) => crew.count(0, on)).join(","), owner = Math.sign(crew.owner(ticket));
  await crew.rest();
  crew.drain();
  crew.terminate(0);
  const reissued = crew.q.reissued;
  await crew.respawn(0);
  await crew.cmd(1, "drain");
  await crew.rest();
  crew.drain();
  const why = whySettled(crew.tally());
  if (why !== "") return why;
  const got = "died at " + counts + " OWNER " + owner + ", reissued " + reissued + ", ran " + crew.runsOf(0);
  return got === POINT_WANT[p] ? "" : got + ", not " + POINT_WANT[p];
});

/** Member 0 disposes its end with job 0 running. Nobody terminates it. */
const leaveRow = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false, mode: "stay" }, async (crew) => {
  crew.mode(1, "finish");
  if (crew.push() !== 0) throw fail("push() was refused");
  if (await crew.cmd(0, "drain") !== 1) throw fail("member 0 did not get the job");
  await crew.cmd(0, "dispose");
  await crew.rest();                 // its answers came after everything it had posted
  await crew.cmd(1, "drain");
  await crew.rest();
  crew.drain();
  const t = crew.tally();
  if (t.pending !== 0) return "pending " + t.pending + " after the worker has left";
  return whySettled(t) || (t.reissued !== 1 || crew.q.workers !== 1 ? "reissued " + t.reissued + ", workers " + crew.q.workers : "");
});

async function points(lib) {
  for (let p = 0; p < POINTS.length; p++) {
    const what = "M13 point " + POINTS[p].name, why = await pointRow(what, lib, p);
    log("    " + what + ": " + (why === "" ? POINT_WANT[p] : "") + " why='" + why + "'");
    if (why !== "") throw fail(what + ": " + why);
  }
  const why = await leaveRow("M13 leave", lib);
  log("    M13 leave: why='" + why + "'");
  if (why !== "") throw fail("M13 leave: " + why);

  for (const [id, red] of [["unknownKept", 1], ["noReissue", 3]]) {
    const { lib: bad } = await engine(id);
    for (let p = 0; p < POINTS.length; p++) {
      const got = await pointRow("M13 control " + id, bad, p);
      if (p < red) control(id + " " + POINTS[p].name, got, "job 0 missing");
      else if (got !== "") throw fail("M13 control " + id + " " + POINTS[p].name + ": '" + got + "', where the edit does not matter");
    }
  }
  control("leaveSilent", await leaveRow("M13 control leaveSilent", (await engine("leaveSilent")).lib), "pending 1 after the worker has left");
}

// ---------------------------------------------------------------------------
// The soak: 12 deaths per row, while main pushes.
// ---------------------------------------------------------------------------
/**
 * "" when the thread's counts say that it ended at that step. inflight 2: another job of the thread may be anywhere
 * in its asynchronous part, and a claim that only moves a mark has no run.
 */
function stopWhy(crew, i, on) {
  const [claim, take, run, mid, result, mark] = STEPS.map((s) => crew.count(i, s));
  const ok = on === "claim" ? claim === take + 1 && mid === result && result === mark
    : claim !== take ? false
    : on === "owner.take" ? take > run && mid === result && result === mark
    : on === "job.mid" ? run >= mid && mid === result + 1 && result === mark
    : on === "job.result" ? mid === result && result === mark + 1
    : mid === result && result === mark && mark > 0;
  return ok ? "" : "it did not end at " + on + " (" + STEPS.join(", ") + ": " + [claim, take, run, mid, result, mark].join(", ") + ")";
}

const HELD = Object.freeze({ on: "job.run", when: "after", open: SOAK.INFLIGHT, do: "pause" });

// A row: arm(crew, i, n) sets the trigger of a death; die(crew, i, k, state) runs once per turn after it has fired,
// and is true once terminate() may be called. k: the number of the death, state: an object of its own. It throws when
// the thread is not where it must be.
const exitRow = (p) => ({ ...POINTS[p],
  arm: (crew, i, n) => crew.arm(i, { on: POINTS[p].on, when: POINTS[p].when, n, do: "exit" }),
  die: (crew, i) => {
    if (!crew.gone(i)) return false;
    const why = stopWhy(crew, i, POINTS[p].on);
    if (why !== "") throw fail(why);
    return true;
  } });
const running = (crew, i) => {
  const n = Atomics.load(crew.ctl(i), C.OPEN);
  if (n !== SOAK.INFLIGHT) throw fail("member " + i + " is held with " + n + " running jobs, not " + SOAK.INFLIGHT);
};
const terminateRow = { name: "terminate()", mode: "async", floor: 6,
  arm: (crew, i, n) => crew.arm(i, { ...HELD, n }),
  die: (crew, i, k, state) => {
    const mids = Atomics.load(crew.ctl(i), C.MID);
    if (state.let) return mids > state.mids;     // it has finished a job since: it runs, at a step nobody knows
    if (!crew.isHeld(i)) return false;
    running(crew, i);
    if (k % 2 === 0) return true;
    state.let = true; state.mids = mids;
    crew.go(i);
    return false;
  } };
// Held with 2 running jobs; then dispose() at the next step of either, and a hold before the first result. Main hears
// lw:mq:left and issues both again; only then do the two results come.
const disposeRow = { name: "dispose()", mode: "async", floor: 12,
  arm: (crew, i, n) => crew.arm(i, { ...HELD, n }),
  die: (crew, i, k, state) => {
    if (!crew.fired(i, 1)) {
      if (!crew.isHeld(i)) return false;
      if (!state.let) {
        state.let = true;
        running(crew, i);
        crew.arm(i, { on: "job.mid", open: SOAK.INFLIGHT, do: "dispose", slot: 1 });
        crew.arm(i, { on: "job.result", do: "pause", slot: 2 });
        crew.go(i);
      }
      return false;
    }
    if (!crew.fired(i, 2)) return false;
    if (crew.isHeld(i)) {
      if (crew.left(i) === 0) return false;
      running(crew, i);
      crew.go(i);
    }
    return Atomics.load(crew.ctl(i), C.OPEN) === 0;
  } };
const ROWS = Object.freeze([...POINTS.keys()].map(exitRow).concat(terminateRow, disposeRow));

/** { t, stood, deaths, gen, workers }. deaths / jobs: how many of them, and the least number of jobs. */
const soak = (what, lib, row, seed, { deaths = SOAK.DEATHS, jobs = SOAK.JOBS } = {}) => withCrew(what,
  { lib, members: SOAK.MEMBERS, capacity: SOAK.CAP, inflight: SOAK.INFLIGHT, jobs: SOAK.CAP_JOBS, mode: row.mode }, async (crew) => {
    const rnd = xorshift32(seed);
    let n = 0, victim = -1, since = 0, state = null;
    const each = () => {
      if (crew.later !== 0) return;              // the last one is being replaced
      if (victim < 0) {
        if (n < deaths && crew.done >= n * SOAK.GAP) { victim = n % SOAK.MEMBERS; since = 0; state = {}; row.arm(crew, victim, 1 + ((rnd() * SOAK.SPREAD) | 0)); }
        return;
      }
      if (!crew.fired(victim)) return;
      if (since === 0) since = Date.now();
      if (Date.now() - since > LIMIT_MS) throw fail("death " + n + " has begun and does not end (FAIL timeout)");
      if (!row.die(crew, victim, n, state)) return;
      crew.terminate(victim);
      crew.beside(crew.respawn(victim));
      n++; victim = -1;
    };
    const more = () => victim >= 0 && crew.fired(victim);
    // How many jobs the victim gets is the host's choice: push on until all the deaths have happened.
    for (let goal = jobs; ;) {
      const stood = await crew.flow({ jobs: goal, each, more });
      if (more()) continue;                      // it fired while flow() was asking
      if (stood === "" && n < deaths && goal < SOAK.CAP_JOBS) { goal = Math.min(goal + 100, SOAK.CAP_JOBS); continue; }
      return { t: crew.tally(), stood, deaths: n, gen: crew.ring().gen, workers: crew.q.workers };
    }
  });

function soakWhy(o, row) {
  const why = whySettled(o.t, o.stood);
  if (why !== "") return why;
  if (o.deaths !== SOAK.DEATHS) return "the deaths did not happen: " + o.deaths + " of " + SOAK.DEATHS + " within " + o.t.jobs + " jobs";
  if (o.t.jobs < SOAK.JOBS) return "only " + o.t.jobs + " jobs";
  if (o.gen !== SOAK.DEATHS + 1 || o.workers !== SOAK.MEMBERS) return "memory " + o.gen + " and " + o.workers + " workers after " + SOAK.DEATHS + " deaths";
  return o.t.reissued < row.floor ? "only " + o.t.reissued + " jobs issued again" : "";
}

async function soaks(lib) {
  for (const [r, row] of ROWS.entries()) {
    const what = "M13 soak " + row.name, o = await soak(what, lib, row, SEED ^ ((r + 1) << 16)), { t } = o, why = soakWhy(o, row);
    log("    " + what + ": deaths=" + o.deaths + " jobs=" + t.jobs + " results=" + t.results + " missing=" + t.missing + " extra runs=" + t.extra +
      " dupes=" + t.dupes + " reissued=" + t.reissued + " wrong=" + t.wrong + "/" + t.wrongReads + " pending=" + t.pending + " held=" + t.held + " why='" + why + "'");
    if (why !== "") throw fail(what + ": " + why);
  }
  // The soak's own oracle: one lost job among 200. Which one it is, is the host's choice.
  const o = await soak("M13 control unknownKept in the soak", (await engine("unknownKept")).lib, ROWS[0], SEED, { deaths: 1, jobs: 200 });
  if (o.t.missing !== 1) throw fail("M13 control unknownKept in the soak: missing " + o.t.missing + ", not 1");
  control("unknownKept in the soak", whySettled(o.t, o.stood).replace("job " + o.t.lost + " ", "job N "), "job N missing");
}

// ---------------------------------------------------------------------------
// Retention, both ends in this thread.
// ---------------------------------------------------------------------------
const LAYOUT = Object.freeze({ capacity: 8, words: 1024, type: "i32" });
const GEO = R.geometry(LAYOUT.capacity, LAYOUT.words, LAYOUT.type), OWN_BYTES = LAYOUT.capacity * GEO.stride;   // the slots alone: main's copy
const JOB = new Int32Array(LAYOUT.words).fill(7);

/**
 * Until the returned function is called: shared(buffer) for each SharedArrayBuffer of the queue's size that is made,
 * own(buffer) for each ArrayBuffer of the size of main's copy, sent(buffer) for the memory as a worker gets it (the mock
 * clones a message, so that is an object of its own). Nothing here keeps one of them.
 */
function watchBuffers({ shared, own = () => {}, sent }) {
  const S = SharedArrayBuffer, A = ArrayBuffer, clone = structuredClone;
  const face = (T, bytes, seen) => new Proxy(T, { construct(_, args) {
    const b = new T(...args);
    if (b.byteLength === bytes) seen(b);
    return b;
  } });
  globalThis.SharedArrayBuffer = face(S, GEO.bytes, shared);
  globalThis.ArrayBuffer = face(A, OWN_BYTES, own);
  globalThis.structuredClone = function (...args) {
    const m = clone(...args);
    if (m && m.t === "lw:mq:gen") sent(m.d.sab);
    return m;
  };
  return () => { globalThis.SharedArrayBuffer = S; globalThis.ArrayBuffer = A; globalThis.structuredClone = clone; };
}

/** A worker over the mock. body: the source of its function(ctx, layout); it posts "res" with a ticket that is done. */
function mockWorker(lib, q, body) {
  // eslint-disable-next-line no-new-func
  const h = lib.defineWorker(new Function("ctx", "var layout = " + JSON.stringify(LAYOUT) + ";\n" + body));
  h.on("res", (t) => { q.settle(t); });
  return h;
}
// Takes and finishes jobs as long as it lives.
const STAYS = "var e = ctx.mpmc(layout, { onJob: function (v, o, n, t) { ctx.post(\"res\", t); } }); e.watch();";
// Takes one job when it is told to, and never finishes it. "leave" ends its queue end, not the worker.
const HOLDS = "var e = ctx.mpmc(layout, { onJob: function () { return true; } }); ctx.on(\"take\", function () { if (e.drain(1) === 1) ctx.post(\"took\", 1); });" +
  " ctx.on(\"leave\", function () { e.dispose(); });";

/** Loses a worker that holds a job: `h` joins, claims a job, `end` ends it, and the job is settled by another worker. */
async function loseOne(q, h, took, end) {
  const n = took.n, r = q.reissued, w = q.workers;
  h.spawn();
  q.join(h);
  await until(() => q.workers === w + 1, "the worker is attached");
  h.post("take");                    // before the push: the other worker is woken in a later task
  if (q.push(JOB, 0) !== 0) throw fail("push() was refused");
  await until(() => took.n === n + 1, "it has the job");
  end();
  await until(() => q.pending === 0, "the other worker has done the job");
  if (q.reissued !== r + 1) throw fail("reissued + " + (q.reissued - r) + " for a lost worker, not + 1");
}
const counter = (h) => { const took = { n: 0 }; h.on("took", () => { took.n++; }); return took; };

/** `cycles` deaths beside one worker that stays. The memories that are left, of main and of the workers. pin: keep this one. */
async function generations(lib, cycles, pin = -1) {
  const { tracker, leaks } = makeTracker(), pinned = [];
  let current = [], made = 0, tracked = 0;
  // The memory in use is main's by right. It is tracked when the next one is made.
  const off = watchBuffers({
    shared: (b) => {
      for (const x of current) { tracker.track(x, NOOP_CLEANUP, "memory"); tracked++; }
      current = [b];
      if (made++ === pin) pinned.push(b);
    },
    sent: (b) => { current.push(b); },
  });
  let q, stays, dies, left, reports;
  try {
    q = lib.mpmc(LAYOUT);
    stays = mockWorker(lib, q, STAYS); dies = mockWorker(lib, q, HOLDS);
    const took = counter(dies);
    stays.spawn(); q.join(stays);
    await until(() => q.workers === 1, "the worker that stays is attached");
    for (let i = 0; i < cycles; i++) await loseOne(q, dies, took, () => dies.terminate());
    await settleAll();
    left = tracker.size(); reports = leaks.length;
    // Each memory: main's object, and one per worker.
    if (made !== cycles + 1 || tracked !== 3 * cycles) throw fail(made + " memories and " + tracked + " objects tracked in " + cycles + " deaths");
    if (q.push(JOB, 0) !== 0) throw fail("the queue takes no job any more");
    await until(() => q.pending === 0, "the queue still works");
  } finally {
    off();
    if (q) q.dispose();
    for (const h of [stays, dies]) if (h) h.destroy();
  }
  // Read after everything above: the pinned one was alive all the time.
  if (pinned.length !== (pin < 0 ? 0 : 1)) throw fail("pinned " + pinned.length);
  // The tracker reports an object that was collected and never untracked: here that is the good end, one report each.
  if (reports + left !== tracked) throw fail(reports + " objects collected and " + left + " left, of " + tracked);
  return left === 0 ? "" : left + " of " + tracked + " objects of old memories left";
}

// Two edits of the worker's end. `ends` lives as long as the worker's ctx.
const WORKER_KEEPS_OLD = [["i32 = h; gen = g; wid = w;", "(ends.old || (ends.old = [])).push(i32); i32 = h; gen = g; wid = w;"]];
const WORKER_KEEPS_LAST = [["over = true; watching = false; full = false;\n    i32 = null; pv = null;", "over = true; watching = false; full = false;"]];

/** The queue's buffers that are alive: "1 shared, 1 own, 1 at a worker". */
function eyes() {
  const t = [makeTracker().tracker, makeTracker().tracker, makeTracker().tracker], see = (i, tag) => (b) => { t[i].track(b, NOOP_CLEANUP, tag); };
  const off = watchBuffers({ shared: see(0, "shared"), own: see(1, "own"), sent: see(2, "sent") });
  return { off, say: async () => { await settleAll(); return t[0].size() + " shared, " + t[1].size() + " own, " + t[2].size() + " at a worker"; } };
}

const SETUPS = Object.freeze({
  "a joined worker": async () => {},
  "after a recovery": async (q, h, took) => { await loseOne(q, h, took, () => h.terminate()); },
  "a joined worker that left": async (q, h, took) => { await loseOne(q, h, took, () => h.post("leave")); },
});

/** What is left of the queue's buffers after dispose(), when the caller keeps everything it has. */
async function disposed(lib, setup) {
  const eye = eyes();
  let q, stays, other;
  try {
    try {
      q = lib.mpmc(LAYOUT);
      stays = mockWorker(lib, q, STAYS); other = mockWorker(lib, q, HOLDS);
      const took = counter(other);
      stays.spawn(); q.join(stays);
      await until(() => q.workers === 1, "the worker is attached");
      if (q.push(JOB, 0) !== 0) throw fail("push() was refused");
      await until(() => q.pending === 0, "the first job is done");
      await SETUPS[setup](q, other, took);
    } finally { eye.off(); }
    const before = await eye.say();
    if (before !== "1 shared, 1 own, 1 at a worker") throw fail("before dispose(): " + before + ", not one of each");
    q.dispose();
    const after = await eye.say();
    // The caller's things, used after the reading: they were alive.
    if (q.push(JOB, 0) !== 4 || q.workers !== 0) throw fail("the queue is not over");
    return after === "0 shared, 0 own, 0 at a worker" ? "" : after;
  } finally {
    if (q) q.dispose();
    for (const h of [stays, other]) if (h) h.destroy();
  }
}

async function retentions(lib) {
  const why = await generations(lib, CYCLES);
  log("    M13 kept: " + CYCLES + " deaths why='" + why + "'");
  if (why !== "") throw fail("M13 kept: " + why);
  control("one pinned memory", await generations(lib, CTRL_CYCLES, 17), "1 of " + 3 * CTRL_CYCLES + " objects of old memories left");
  try {
    control("oldMemoryKept", await generations((await engine("oldMemoryKept")).lib, CTRL_CYCLES), CTRL_CYCLES + " of " + 3 * CTRL_CYCLES + " objects of old memories left");
  } finally { delete globalThis.__mqKept; }
  control("workerKeepsOld", await generations((await engine(WORKER_KEEPS_OLD)).lib, CTRL_CYCLES), CTRL_CYCLES + " of " + 3 * CTRL_CYCLES + " objects of old memories left");

  for (const setup of Object.keys(SETUPS)) {
    const left = await disposed(lib, setup);
    log("    M13 dispose, " + setup + ": why='" + left + "'");
    if (left !== "") throw fail("M13 dispose, " + setup + ": " + left);
  }
  for (const [id, want] of [["retainAfterDispose", "1 shared, 1 own"], ["retainSab", "1 shared, 0 own"], ["retainI32", "1 shared, 0 own"],
    ["retainPv", "1 shared, 0 own"], ["retainMineI", "0 shared, 1 own"], ["retainMine", "0 shared, 1 own"]]) {
    control(id, await disposed((await engine(id)).lib, "a joined worker"), want + ", 0 at a worker");
  }
  control("workerKeepsLast", await disposed((await engine(WORKER_KEEPS_LAST)).lib, "a joined worker"), "0 shared, 0 own, 1 at a worker");
}

export async function m13Tier() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") {
    throw fail("M13: no SharedArrayBuffer / Atomics.waitAsync (fail closed)");
  }
  if (typeof globalThis.gc !== "function") throw fail("M13: needs node --expose-gc (fail closed)");
  checkAnchors();
  const { lib } = await engine();
  conform(lib);
  log("    M13 seed " + SEED + ", layout ok");
  await points(lib);
  await soaks(lib);
  await retentions(lib);
}

runAlone(import.meta, "M13", m13Tier, { gc: true });
