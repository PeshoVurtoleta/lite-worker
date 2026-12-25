// test/torture/mq-fallback.mjs -- M14, mpmc() without shared memory (mode "transfer"), all its
// rules at once on real threads. Main keeps a ledger of its own (ticket -> job, job -> the end
// that has it, end -> places wanted and filled) and compares the queue with it after EVERY
// message, push(), settle() and loss. MF judges a run at its end; the unit tests hold each rule alone.
//
// By hand: node test/torture/mq-fallback.mjs
//
//   load A   capacity 2, 8 workers, inflight 2, 10,000 jobs of 1 i32.
//   load B   capacity 1,024, 8 workers, inflight 1, 20,000 jobs of 1 to 4 i32.
//   load C   capacity 1,024, 2 workers, inflight 600 (more places than slots), 20,000 jobs of 1 to 3 f64.
//   load D   capacity 4,096, 3 ends that call drain(1 to 3) in a loop, inflight 3, 20,000 jobs of 1 to 16 i32.
//            All four: jobs are posted in the order they were pushed, each runs once, push() is
//            FULL exactly jobs - capacity times.
//   throws   capacity 32, 4 workers, inflight 3, 1,200 jobs. post() throws before it delivers: on main
//            every 7th job and every other gen, in each worker the 1st, 6th, 11th ... want, stop, done
//            and back; the same method is called again. A terminate() with every 60th settled job, on
//            the worker with the most unsettled ones. Every 40th run frees its place and stops the
//            end by unwatch(); it watches again when main answers.
//   limit    capacity 64, 3 workers, inflight 4, maxReissues 1, 1,200 jobs; the same with 0 and 300 jobs.
//            Every 100th job ends its thread as it starts, and every 97th other run leaves by dispose().
//            takeExhausted() gives exactly the jobs that a cost model of the test's own gives up: a
//            terminate() costs, a dispose() does not. One half of them is settled at once, the other at the end.
//   hand     capacity 32, 2 workers that watch and an end that said it wants jobs and then does nothing,
//            inflight 4, 12 rounds of 100 jobs. Each round exactly 4 jobs stay with it. Then it calls,
//            in turn, drain(), unwatch(), or dispose() and a new end: 4 run, come back, or are posted again.
//
// After each event: push() is FULL exactly when `capacity` jobs are unsettled; `pending` is the
// ledger's number and `held` is 0; no post is over an end's free places or has a wrong payload; no end
// has more open jobs than places, by the worker's own count; no job waits beside a free place; no job
// comes back from an end that wants jobs. At rest: no job missing or settled twice, `reissued` is the
// number of jobs the lost ends had, no more extra runs than that, every place free, every worker there.
//
// The first broken rule ends the run and is its verdict. No verdict comes from a clock: pings go
// round all the time, a worker answers when it has no open job, and a run is at rest after a full round
// in which main saw no message of the queue. A clock only ends a run that hangs (a FAIL). Payload,
// length and turn of a job follow from its number, so there is no seed.
//
// Controls, edits of Worker.js, each with its exact reason:
//   fullOneEarly         one slot too few: push() 1 with 15 unsettled;
//   underInflight        an end gets one job less than it has places: a job waits beside a free place;
//   overInflight         one more: over inflight;
//   lastFirst            the last job goes first: posted out of order;
//   payloadShift         the payload of the next slot: wrong payload;
//   lengthShift          onJob gets a length one too large: wrong payload in the worker;
//   otherTicket          onJob gets the ticket of a neighbour slot: the result of another job;
//   asyncDoneAtOnce      a job that goes on after onJob frees its place at once: over inflight in the worker;
//   settledCounts        a settled job still counts: pending 16, not 15;
//   heldOne              `held` is 1: held 1;
//   postThrowLoses       a job whose post() threw does not wait again: a job waits beside a free place;
//   postThrowKeepsPlace  its place stays filled: the same;
//   doneDebtLost, backDebtLost, wantFlagFirst
//                        the worker forgets what it owed when its post() throws: jobs missing;
//   givenReissued, exhaustOnce
//                        a job over its limit goes out again, or only the first is told: given up, not reported;
//   leaveCounts          a dispose() costs too: given up without cause;
//   unwatchKeeps         unwatch() tells main nothing: jobs missing;
//   backUnlessWatching   an end that is not watched sends its jobs back: handed back while it wants jobs.
// models() runs every leg of the verdict at rest on literals.
//
// Pins, which no control reaches on a thread: the legs of why() behind "jobs missing" (on literals only),
// and the worker's second look at a payload, after its asynchronous part. A second settle() of one job,
// which "jobs settled twice" needs, comes on threads only in some runs of `limit`.
//
// What it cannot see:
//   - which end gets a job (unit test a10Random), and speed;
//   - in load A and load C, a job that waits: every accepted job fits a place;
//   - a post() that delivers and then throws (out of contract); hello, join and left posts that
//     throw; passNoRetry (unit test);
//   - how many jobs drain(max) runs, and what main keeps of an end that has left (unit tests);
//   - `dupes` outside the load rows; the order in which an end runs its jobs; a `done` for more than one
//     place (none comes);
//   - the order in which the jobs of a lost end are posted again, and what done() does with a ticket that the
//     end does not hold (unit tests); a thread that ends while main still knows two ends of it (none does);
//   - a real crash (an exit is process.exit()), a browser, the stack limit.

import { readFileSync, realpathSync } from "node:fs";
import { Worker as NodeWorker, isMainThread } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { splice, importText } from "./parity-trace.mjs";
import { spawnOn } from "./mpmc-fallback.mjs";

const WORKER_PATH = fileURLToPath(import.meta.resolve("../../Worker.js"));
const THREAD_ENTRY = fileURLToPath(import.meta.resolve("./thread-entry.mjs"));

const log = (s) => process.stderr.write(s + "\n");
const fail = (msg) => new Error(msg);

const POST_BACK = "ctx.post(\"lw:mq:back\", { id: id, k: k, w: wid, t: back.t }); back = null;";
const POST_DONE = "ctx.post(\"lw:mq:done\", { id: id, k: k, w: wid, n: n });";
const POST_WANT = "ctx.post(\"lw:mq:want\", { id: id, k: k, w: wid, n: inflight });";
const EDITS = Object.freeze({
  fullOneEarly: ["let first = 0, npool = CAP;", "let first = 0, npool = CAP - 1;"],
  underInflight: ["m.out >= m.n ||", "m.out >= m.n - 1 ||"],
  overInflight: ["m.out >= m.n ||", "m.out > m.n ||"],
  lastFirst: ["const s = next[CAP], t = cur[s]", "const s = prev[CAP], t = cur[s]"],
  payloadShift: ["n = head[s * SW + 1], o = s * PE + P0;", "n = head[s * SW + 1], o = ((s + 1) & low) * PE + P0;"],
  lengthShift: ["views[i] = d.p; lens[i] = d.n;", "views[i] = d.p; lens[i] = d.n + 1;"],
  otherTicket: ["tix[i] = d.t; views[i] = d.p;", "tix[i] = d.t ^ 1; views[i] = d.p;"],
  asyncDoneAtOnce: ["if (tix[i] !== t || r === true) return;", "if (tix[i] !== t) return; if (r === true) r = undefined;"],
  settledCounts: ["at[s] = 0; cur[s] = -1; count--;", "at[s] = 0; cur[s] = -1;"],
  heldOne: ["get held() { return 0; }", "get held() { return 1; }"],
  postThrowLoses: ["if (cur[s] === t && head[s * SW] === w) {", "if (false) {"],
  postThrowKeepsPlace: ["if (sent && to.out > 0) to.out--;", ""],
  doneDebtLost: ["var n = freed; " + POST_DONE + " freed -= n;", "var n = freed; freed = 0; " + POST_DONE],
  backDebtLost: [POST_BACK, "var b = back; back = null; " + POST_BACK.replace("back.t", "b.t").replace(" back = null;", "")],
  wantFlagFirst: [POST_WANT + " asked = true;", "asked = true; " + POST_WANT],
  givenReissued: ["{ at[s] = 3; some = true; continue; }", "{ }"],
  exhaustOnce: ["at[s] = 4; return cur[s];", "at[s] = 4; some = false; return cur[s];"],
  leaveCounts: ["if (killed && most !== undefined) {", "if (most !== undefined) {"],
  unwatchKeeps: ["if (xfer) { wanting = false; flush(); return; }", "if (xfer) { wanting = false; return; }"],
  backUnlessWatching: ["else if (!wanting && box.length !== 0) back = box.shift();", "else if (!(wanting && watching) && box.length !== 0) back = box.shift();"],
});
/** Worker.js as it is, or with one edit. */
function engine(id) {
  const text = readFileSync(WORKER_PATH, "utf8");
  return importText(id === undefined ? text : splice(text, ...EDITS[id]));
}

// ---------------------------------------------------------------------------
// The jobs. All of this follows from the number j; main and the workers run the same text.
// ---------------------------------------------------------------------------
/** Word k of job j: never 0, no two the same. Word 0 names the job. */
function wordOf(j, k, f64) { return k === 0 ? j + 1 : f64 ? j + 1 + k / 16 : -((j + 1) * 16 + k); }
/** 1 to `words`. */
function lengthOf(j, words) { return 1 + (j * 7 + (j >> 3)) % words; }
/** 0: over when onJob returns. 1: in a later task. */
function turnOf(j) { return (j ^ (j >> 3)) & 1; }
/** This job ends its thread. */
function isPoison(j) { return j % 100 === 5; }

// Words of the counters all threads share: runs in all, poison runs, jobs run by drain() of the parked end,
// posts that threw per type, runs per worker, runs per job.
const RUNS = 0, POISONED = 1, DRAINED = 2, THREW = 3, BY = 7, JOB = 15;
const TYPES = Object.freeze(["want", "stop", "done", "back"]);   // of the posts that throw in a worker

/** Serialized: the user code of a worker. */
function member(ctx) {
  var cfg = null, ctl = null, me = null, words = 0, f64 = false, wordOf, lengthOf, turnOf, isPoison;
  var busy = 0, stopped = [];                      // what has begun here and is not over; ends after unwatch(), until main answers
  var waits = [];                                  // `slow`: jobs that go on when main has answered
  var turns = 0, looked = -1;                      // the loop of drain(): its turns, what the last one returned

  // Every 5th post of each type throws, from the first one on, and delivers nothing.
  var post = ctx.post, nth = {}, BROKEN = "this post() threw";
  function broken(type, d, list) {
    var i = cfg.TYPES.indexOf(type.slice(6));
    if (type.slice(0, 6) === "lw:mq:" && i >= 0) {
      nth[type] = (nth[type] || 0) + 1;
      if (nth[type] % 5 === 1) { Atomics.add(ctl, cfg.THREW + i, 1); throw new Error(BROKEN); }
    }
    return post.call(ctx, type, d, list);
  }
  /** The caller's part of the contract: call the same method again. */
  function again(f) {
    for (;;) { try { f(); return; } catch (x) { if (x.message !== BROKEN) throw x; } }
  }

  function open() {
    var gone = false, has = 0;                     // has: jobs of this end that are not over, by this code's own count
    function leave() { if (!gone) { gone = true; end.dispose(); open(); } }
    var end = ctx.mpmc(cfg.layout, { inflight: cfg.inflight, onJob: function (v, o, n, t) {
      var j = v[o] - 1, known = Number.isInteger(j) && j >= 0 && j < cfg.jobs;
      function good() {
        if (!known || n !== lengthOf(j, words)) return false;
        for (var k = 0; k < n; k++) if (v[o + k] !== wordOf(j, k, f64)) return false;
        return true;
      }
      var bad = !good(), over = ++has > cfg.inflight;
      function send() { ctx.post("res", { t: t, j: j, bad: bad, over: over }); }
      if (known) Atomics.add(ctl, cfg.JOB + j, 1);
      if (known && cfg.poison && isPoison(j)) {
        Atomics.add(ctl, cfg.POISONED, 1);
        process.exit(0);
        for (;;);                                  // it takes effect at a loop edge or a call
      }
      Atomics.add(ctl, cfg.BY + cfg.i, 1);
      var run = Atomics.add(ctl, cfg.RUNS, 1) + 1;
      if (cfg.leaves !== 0 && run % cfg.leaves === 0) {
        if ((run / cfg.leaves) & 1) { leave(); return true; }   // inside onJob, and this job is dropped
        busy++;
        setImmediate(function () { busy--; leave(); });
      }
      if (cfg.pauses !== 0 && run % cfg.pauses === 0) {
        // Its place is free just before the stop, so main sends a job that finds the end stopped.
        has--;
        again(function () { end.done(t); });
        send();
        again(function () { end.unwatch(); });
        stopped.push(end);
        busy++;
        ctx.post("stopped", null);
        return true;
      }
      if (turnOf(j) === 0) { has--; send(); return undefined; }
      busy++;
      (cfg.slow ? afterEcho : setImmediate)(function () {
        if (!good()) bad = true;
        if (j & 2) send();
        has--;
        again(function () { end.done(t); });
        if (!(j & 2)) send();
        busy--;
      });
      return true;
    } });
    me = end;
    if (cfg.role === "watch") again(function () { if (!end.watch()) throw new Error("watch() returned false"); });
  }
  // Main has answered, so it has read, and acted on, all that onJob and the engine posted before.
  function afterEcho(f) { waits.push(f); setImmediate(function () { ctx.post("echo", null); }); }
  function loop() { looked = me.drain(1 + turns++ % 3); setImmediate(loop); }

  ctx.on("go", function (d) {
    cfg = d; ctl = d.ctl; words = d.layout.words; f64 = d.layout.type === "f64";
    var fs = new Function("return [" + d.fns.join(",") + "]")();
    wordOf = fs[0]; lengthOf = fs[1]; turnOf = fs[2]; isPoison = fs[3];
    if (d.throws) ctx.post = broken;
    open();
    if (d.role === "loop") loop();
  });
  // Behind every job that main posted before it heard of the stop.
  ctx.on("goOn", function () { var end = stopped.shift(); again(function () { end.watch(); }); busy--; });
  ctx.on("echo", function () { waits.shift()(); });
  // The parked end: say that it wants jobs; then, when it has them, one of the three.
  ctx.on("arm", function () { Atomics.add(ctl, cfg.DRAINED, me.drain()); });
  ctx.on("act", function (kind) {
    if (kind === "drain") Atomics.add(ctl, cfg.DRAINED, me.drain());
    else if (kind === "unwatch") me.unwatch();
    else { me.dispose(); open(); }
  });
  // At least one task later: a pass that was queued before the ping is over by then.
  ctx.on("ping", function (n) {
    looked = -1;
    setImmediate(function step() {
      if (busy > 0 || (cfg.role === "loop" && looked !== 0)) setImmediate(step); else ctx.post("pong", n);
    });
  });
}
const FNS = Object.freeze([wordOf, lengthOf, turnOf, isPoison].map(String));

// ---------------------------------------------------------------------------
// One run.
// ---------------------------------------------------------------------------
const LIMIT_MS = 30000;                            // the most a run may take
const MAIN_JOB = 7, MAIN_GEN = 2;                  // main's posts that throw: every 7th job, every other gen
const NEW = 0, OPEN = 1, GIVEN = 2, SETTLED = 3;   // a job: not pushed, unsettled, given up, settled
const ACTS = Object.freeze(["drain", "unwatch", "dispose"]);

/**
 * One run, until it is at rest or a rule is broken. Resolves to the tally; rejects when it is not over in LIMIT_MS or a worker fails.
 * c: { row, cap, words, type, workers, inflight, jobs }, and what the row does: most (maxReissues), mainThrows, workerThrows,
 * kills (a terminate() with every nth settled job), pauses, leaves (with every nth run), poison, loop, rounds (a parked end is added),
 * slow (a job of turn 1 goes on until main has answered a message that was posted after onJob returned).
 * The ledger's listeners are on the handle before join(), so it knows a message before the engine acts on it.
 */
async function run(what, lib, c) {
  const { cap, jobs, most } = c, members = c.workers + (c.rounds ? 1 : 0), parked = c.rounds ? c.workers : -1;
  const layout = { capacity: cap, words: c.words, type: c.type }, f64 = c.type === "f64";
  const ctl = new Int32Array(new SharedArrayBuffer((JOB + jobs) * 4));
  const q = lib.mpmc(layout, most === undefined ? { mode: "transfer" } : { mode: "transfer", maxReissues: most });
  const t = { row: c.row, jobs, cap, configured: members, inflight: c.inflight, rounds: c.rounds ?? 0, broken: "", mode: q.mode, settled: 0, missing: 0, twice: 0,
    lost: 0, reissued: 0, extra: 0, dupes: 0, places: 0, workers: 0, full: 0, notOnce: 0, ran: 0, deaths: 0, kills: c.kills ?? 0,
    poison: 0, poisonGiven: 0, poisonRuns: 0, given: 0, left: 0, kept: 0, drained: 0, backs: 0, posts: 0, threw: { job: 0, gen: 0, want: 0, stop: 0, done: 0, back: 0 } };
  const hs = [], stops = [];

  // The ledger. ends: worker id -> { i, k, want, n, out, jobs }, jobs = the unsettled ones it has.
  const jobOf = new Map(), ends = new Map(), state = new Uint8Array(jobs), holder = new Int32Array(jobs), cost = new Int32Array(jobs), ticketOf = new Int32Array(jobs);
  let unsettled = 0, posted = 0, given = 0;        // given: of the unsettled ones, those given up
  const untold = new Set();                        // given up, and takeExhausted() has not said so yet
  let atOnce = false, late = [];                   // given up: settle the next one at once? those for the end
  let threw = false;                               // a post() threw since the last push(), message or loss, so a job may wait until the next one
  const src = f64 ? new Float64Array(c.words) : new Int32Array(c.words);
  let next = 0, target = c.rounds ? 0 : jobs, pushing = -1, started = c.row !== "load", gens = 0, due = 0, moved = 0, over = false;
  let round = 0, seenAt = 0, waiting = new Set(), stage = 0, limit = null, finish, stop;
  const ended = new Promise((ok, no) => { finish = ok; stop = no; });
  const guard = (f) => (...a) => { if (over) return; try { f(...a); } catch (e) { stop(e); } };
  /** The first broken rule is the verdict. It is written down, not thrown: the engine would catch it. */
  const broken = (text) => { if (t.broken === "") { t.broken = text; over = true; finish(); } };

  const ask = () => { round++; seenAt = moved; waiting = new Set(hs.keys()); for (const h of hs) h.post("ping", round); };

  // After every event.
  const check = () => {
    if (over) return;
    for (let ticket; (ticket = q.takeExhausted()) !== -1;) {
      const j = jobOf.get(ticket);
      if (!untold.delete(j)) { broken("given up without cause"); return; }
      t.given++;
      if (isPoison(j)) t.poisonGiven++;
      late.push([j, atOnce = !atOnce]);
    }
    if (untold.size !== 0) broken("given up, not reported");
    else if (q.pending !== unsettled) broken("pending " + q.pending + ", not " + unsettled);
    else if (q.held !== 0) broken("held " + q.held);
    else if (!threw && unsettled - posted - given > 0) {
      ends.forEach((e) => { if (e.want && e.out < e.n) broken("a job waits beside a free place"); });
    }
  };
  /** settle(), and what the ledger says to it. */
  const settle = (j) => {
    if (!q.settle(ticketOf[j])) return false;
    if (state[j] === SETTLED) { t.twice++; return true; }
    if (holder[j] !== 0) { ends.get(holder[j]).jobs.delete(j); holder[j] = 0; posted--; }
    if (state[j] === GIVEN) given--;
    state[j] = SETTLED; unsettled--; t.settled++;
    check();
    return true;
  };
  /** The given-up jobs whose turn it is: all of them, or those to be settled at once. */
  const settleGiven = (all) => {
    const now = late.filter((x) => all || x[1]);
    late = late.filter((x) => !now.includes(x));
    for (const [j] of now) if (state[j] === GIVEN) settle(j);   // one that has left its end can still send a result
  };
  const fill = () => {
    while (!over && started && next < target) {
      const j = next, n = lengthOf(j, c.words);
      for (let k = 0; k < n; k++) src[k] = wordOf(j, k, f64);
      threw = false; pushing = j;
      const r = q.push(src, 0, n);
      pushing = -1;
      if ((r !== 0 && r !== 1) || (r === 1) !== (unsettled === cap)) { broken("push() " + r + " with " + unsettled + " unsettled"); return; }
      if (r === 1) { t.full++; check(); return; }
      jobOf.set(q.ticket, j); ticketOf[j] = q.ticket;
      state[j] = OPEN; unsettled++; next++;
      check();
    }
  };

  /** The end w is gone. Only a terminate() costs its jobs one of their reissues. */
  const lose = (w, killed) => {
    const e = ends.get(w);
    ends.delete(w);
    e.jobs.forEach((j) => {
      holder[j] = 0; posted--;
      if (killed && most !== undefined && cost[j]++ >= most) { state[j] = GIVEN; given++; untold.add(j); } else t.lost++;
    });
  };
  const boot = (i) => {
    spawnOn(hs[i], (source) => thread(i, source));
    q.join(hs[i]);
    hs[i].post("go", { ctl, i, jobs, layout, inflight: c.inflight, role: i === parked ? "parked" : c.loop ? "loop" : "watch", poison: !!c.poison, leaves: c.leaves ?? 0,
      pauses: c.pauses ?? 0, throws: !!c.workerThrows, slow: !!c.slow, fns: FNS, TYPES, RUNS, POISONED, DRAINED, THREW, BY, JOB });
    if (waiting.has(i)) hs[i].post("ping", round);   // the one before took the question with it
  };
  const again = (i) => {
    moved++; t.deaths++; threw = false;
    ends.forEach((e, w) => { if (e.i === i) lose(w, true); });
    hs[i].terminate();
    check();
    settleGiven(false);
    boot(i);
    check();
    fill();
  };
  const thread = (i, source) => {
    const w = new NodeWorker(THREAD_ENTRY, { workerData: { source } });
    const me = { onmessage: null, dead: false,
      postMessage(m, list) { w.postMessage(m, list); },
      terminate() { me.dead = true; stops.push(w.terminate()); } };
    w.on("message", guard((data) => {
      if (me.onmessage === null) return;
      me.onmessage({ data });
      check();
      if (!started && ends.size === members && [...ends.values()].every((e) => e.want)) { started = true; fill(); }
    }));
    w.on("error", guard((e) => { throw fail(what + ": worker " + i + " failed: " + e.message); }));
    w.on("exit", guard(() => {
      if (me.dead) return;
      if (!c.poison) throw fail(what + ": worker " + i + " exited");
      again(i);
    }));
    return me;
  };

  const result = (d) => {
    if (d.bad) { broken("wrong payload in the worker"); return; }
    if (d.over) { broken("over inflight in the worker"); return; }
    if (jobOf.get(d.t) !== d.j) { broken("the result of another job"); return; }
    if (!settle(d.j)) return;
    if (c.kills && t.settled % c.kills === 0 && t.settled < jobs) due++;
    if (due > 0) {
      let max = 0, victim = -1;
      for (let k = 0; k < members; k++) {          // from another one each time, or one of them would get every tie
        const i = (t.deaths + k) % members;
        let n = 0;
        ends.forEach((e) => { if (e.i === i) n += e.jobs.size; });
        if (n > max) { max = n; victim = i; }
      }
      if (victim >= 0) { due--; again(victim); }
    }
    fill();
  };

  const rest = () => {
    if (late.length !== 0) { settleGiven(true); fill(); ask(); return; }
    if (!c.rounds) { finish(); return; }
    const r = Math.floor(stage / 3), part = stage++ % 3;
    if (part !== 2 && unsettled !== 0) { finish(); return; }   // jobs missing
    if (part === 0) {
      if (r === c.rounds) { finish(); return; }
      hs[parked].post("arm", null);
    } else if (part === 1) { target += jobs / c.rounds; fill(); }
    else {
      let has = 0;
      ends.forEach((e) => { if (e.i === parked) has += e.jobs.size; });
      if (has === c.inflight && q.pending === c.inflight) t.kept++;
      hs[parked].post("act", ACTS[r % 3]);
    }
    ask();
  };

  /** The posts of main on handle i, before the engine's reach the worker. */
  const wrap = (i, h) => {
    const real = h.post;
    h.post = (type, d, list) => {
      if (over || !type.startsWith("lw:mq:")) { real.call(h, type, d, list); return; }
      moved++;
      if (type === "lw:mq:gen") {
        if (c.mainThrows && next < jobs && ++gens % MAIN_GEN === 1) { t.threw.gen++; throw fail("this post() threw"); }   // a push() is still to come, and tries again
        ends.set(d.w, { i, k: d.k, want: false, n: 0, out: 0, jobs: new Set() });
      } else if (type === "lw:mq:job") {
        if (!jobOf.has(d.t) && pushing >= 0) { jobOf.set(d.t, pushing); ticketOf[pushing] = d.t; }   // inside its own push()
        const j = jobOf.get(d.t), e = ends.get(d.w), nth = t.posts++;
        if (c.row === "load" && j !== nth) { broken("posted out of order"); return; }
        let right = j !== undefined && d.n === lengthOf(j, c.words) && d.p.length === d.n && d.p.constructor === src.constructor;
        for (let k = 0; right && k < d.n; k++) right = d.p[k] === wordOf(j, k, f64);
        if (!right) { broken("wrong payload"); return; }
        if (e === undefined || !e.want || e.out >= e.n) { broken("over inflight"); return; }
        if (c.mainThrows && t.posts % MAIN_JOB === 0) { t.threw.job++; threw = true; throw fail("this post() threw"); }
        e.out++; e.jobs.add(j); holder[j] = d.w; posted++;
      }
      real.call(h, type, d, list);
    };
  };
  const listen = (i, h) => {
    const on = (type, f) => {
      h.on("lw:mq:" + type, guard((d) => { moved++; threw = false; const e = ends.get(d.w); if (e !== undefined) f(e, d); }));
    };
    on("hello", () => {}); on("no", () => {});
    on("want", (e, d) => { e.want = true; e.n = d.n; });
    on("stop", (e) => { e.want = false; });
    on("done", (e, d) => { e.out -= d.n; });
    on("back", (e, d) => {
      if (e.want) { broken("handed back while it wants jobs"); return; }
      t.backs++; e.out--;
      const j = jobOf.get(d.t);
      if (e.jobs.delete(j)) { holder[j] = 0; posted--; }
    });
    h.on("lw:mq:left", guard((d) => { moved++; threw = false; ends.forEach((e, w) => { if (e.i === i && e.k === d.k) { t.left++; lose(w, false); } }); }));
    h.on("error", (e) => { stop(fail(what + ": worker " + i + " failed: " + e.message)); });
    h.on("res", guard(result));
    h.on("echo", guard(() => { h.post("echo", null); }));
    h.on("stopped", guard(() => { h.post("goOn", null); }));
    h.on("pong", guard((n) => {
      if (n !== round || !waiting.delete(i) || waiting.size !== 0) return;
      if (moved === seenAt) rest(); else ask();
    }));
  };

  try {
    limit = setTimeout(() => { stop(fail(what + ": not over in " + LIMIT_MS + " ms, " + t.settled + " of " + jobs + " settled (FAIL timeout)")); }, LIMIT_MS);
    for (let i = 0; i < members; i++) {
      const h = lib.defineWorker(member);
      hs.push(h);
      wrap(i, h); listen(i, h);
      boot(i);
    }
    ask();
    fill();
    await ended;
    for (let j = 0; j < jobs; j++) {
      const runs = ctl[JOB + j];
      if (state[j] !== SETTLED) t.missing++;
      if (runs !== 1) t.notOnce++;
      if (runs > 1) t.extra += runs - 1;
      if (c.poison && isPoison(j)) t.poison++;
    }
    for (let i = 0; i < members; i++) if (ctl[BY + i] !== 0) t.ran++;
    TYPES.forEach((type, i) => { t.threw[type] = ctl[THREW + i]; });
    ends.forEach((e) => { t.places += Math.abs(e.out); });
    t.poisonRuns = ctl[POISONED]; t.drained = ctl[DRAINED];
    t.reissued = q.reissued; t.dupes = q.dupes; t.workers = q.workers;
    return t;
  } finally {
    over = true;
    clearTimeout(limit);
    try { q.dispose(); } finally {
      for (const h of hs) h.destroy();
      await Promise.all(stops);
    }
  }
}

/** "" or the first thing that is wrong with a run. */
function why(t) {
  if (t.broken !== "") return t.broken;
  if (t.mode !== "transfer") return "mode " + t.mode;
  if (t.missing !== 0) return "jobs missing";
  if (t.twice !== 0) return "jobs settled twice";
  if (t.reissued !== t.lost) return "reissued " + t.reissued + ", not " + t.lost;
  if (t.extra > t.reissued) return "extra runs " + t.extra + " > " + t.reissued;
  if (t.places !== 0) return "places " + t.places;
  if (t.workers !== t.configured) return "workers " + t.workers + ", not " + t.configured;
  if (t.row === "load") {
    if (t.full !== t.jobs - t.cap) return "FULL " + t.full + " times, not " + (t.jobs - t.cap);
    if (t.reissued !== 0) return "reissued " + t.reissued + " with no loss";
    if (t.dupes !== 0) return "dupes " + t.dupes;
    if (t.notOnce !== 0) return t.notOnce + " jobs did not run once";
    const least = Math.min(t.configured, t.cap);
    if (t.ran < least) return t.ran + " workers ran jobs, not " + least;
  } else if (t.row === "throws") {
    const deaths = Math.floor((t.jobs - 1) / t.kills);
    if (t.deaths !== deaths) return "deaths " + t.deaths + ", not " + deaths;
    for (const type of Object.keys(t.threw)) if (t.threw[type] === 0) return "no " + type + " post threw";
  } else if (t.row === "limit") {
    if (t.poisonGiven !== t.poison) return "given up " + t.poisonGiven + " of " + t.poison;
    if (t.deaths !== t.poisonRuns) return "deaths " + t.deaths + ", not " + t.poisonRuns;
    if (t.left === 0) return "no end left by dispose()";
  } else {
    const all = t.rounds / ACTS.length * t.inflight;
    if (t.kept !== t.rounds) return "kept its jobs in " + t.kept + " of " + t.rounds + " rounds";
    if (t.drained !== all) return "drain() ran " + t.drained + ", not " + all;
    if (t.backs !== all) return "backs " + t.backs + ", not " + all;
    if (t.reissued !== all) return "reissued " + t.reissued + ", not " + all;
  }
  return "";
}
const say = (t) => "jobs=" + t.jobs + " missing=" + t.missing + " twice=" + t.twice + " reissued=" + t.reissued + "/" + t.lost + " extra runs=" + t.extra +
  " dupes=" + t.dupes + " places=" + t.places + " workers=" + t.workers + (
  t.row === "load" ? " FULL=" + t.full + " not once=" + t.notOnce + " ran=" + t.ran :
  t.row === "throws" ? " deaths=" + t.deaths + " backs=" + t.backs + " threw " + Object.entries(t.threw).map(([k, n]) => k + "=" + n).join(" ") :
  t.row === "limit" ? " deaths=" + t.deaths + "/" + t.poisonRuns + " left=" + t.left + " given up=" + t.given + " poison=" + t.poisonGiven + "/" + t.poison :
  " kept=" + t.kept + "/" + t.rounds + " drained=" + t.drained + " backs=" + t.backs);

/** Every leg of why(), on literals. */
function models() {
  const G = { broken: "", mode: "transfer", missing: 0, twice: 0, lost: 0, reissued: 0, extra: 0, places: 0, configured: 3, workers: 3 };
  const L = { ...G, row: "load", jobs: 100, cap: 2, full: 98, dupes: 0, notOnce: 0, ran: 2 };
  const T = { ...G, row: "throws", jobs: 1200, kills: 60, deaths: 19, threw: { job: 1, gen: 1, want: 1, stop: 1, done: 1, back: 1 }, lost: 9, reissued: 9, extra: 9 };
  const M = { ...G, row: "limit", poison: 12, poisonGiven: 12, deaths: 24, poisonRuns: 24, left: 1, lost: 9, reissued: 9 };
  const H = { ...G, row: "hand", rounds: 12, inflight: 4, kept: 12, drained: 16, backs: 16, lost: 16, reissued: 16 };
  const rows = [
    [L, ""], [T, ""], [M, ""], [H, ""],
    [{ ...L, broken: "held 1", missing: 1 }, "held 1"],
    [{ ...L, mode: "shared" }, "mode shared"],
    [{ ...L, missing: 1 }, "jobs missing"],
    [{ ...L, twice: 1 }, "jobs settled twice"],
    [{ ...T, reissued: 10 }, "reissued 10, not 9"],
    [{ ...T, extra: 10 }, "extra runs 10 > 9"],
    [{ ...T, places: 1 }, "places 1"],
    [{ ...T, workers: 2 }, "workers 2, not 3"],
    [{ ...L, full: 97 }, "FULL 97 times, not 98"], [{ ...L, full: 99 }, "FULL 99 times, not 98"],
    [{ ...L, lost: 1, reissued: 1 }, "reissued 1 with no loss"],
    [{ ...L, dupes: 1 }, "dupes 1"],
    [{ ...L, notOnce: 1 }, "1 jobs did not run once"],
    [{ ...L, ran: 1 }, "1 workers ran jobs, not 2"], [{ ...L, cap: 4, full: 96 }, "2 workers ran jobs, not 3"],
    [{ ...T, deaths: 18 }, "deaths 18, not 19"], [{ ...T, deaths: 20 }, "deaths 20, not 19"],
    ...Object.keys(T.threw).map((type) => [{ ...T, threw: { ...T.threw, [type]: 0 } }, "no " + type + " post threw"]),
    [{ ...M, poisonGiven: 11 }, "given up 11 of 12"],
    [{ ...M, deaths: 23 }, "deaths 23, not 24"],
    [{ ...M, left: 0 }, "no end left by dispose()"],
    [{ ...H, kept: 11 }, "kept its jobs in 11 of 12 rounds"],
    [{ ...H, drained: 15 }, "drain() ran 15, not 16"],
    [{ ...H, backs: 17 }, "backs 17, not 16"],
    [{ ...H, lost: 15, reissued: 15 }, "reissued 15, not 16"],
  ];
  const bad = rows.map(([t, want]) => [why(t), want]).filter(([got, want]) => got !== want).map(([got, want]) => "'" + got + "' is not '" + want + "'");
  log("    M14 models: " + rows.length + " rows, bad=" + bad.length);
  if (bad.length !== 0) throw fail("M14 models: " + bad.join("; "));
}

// ---------------------------------------------------------------------------
// The rows and the controls.
// ---------------------------------------------------------------------------
const THROWS = Object.freeze({ row: "throws", cap: 32, words: 4, type: "i32", workers: 4, inflight: 3, jobs: 1200 });
const LIMIT = Object.freeze({ row: "limit", cap: 64, words: 4, type: "i32", workers: 3, inflight: 4, jobs: 1200 });
const HAND = Object.freeze({ row: "hand", cap: 32, words: 4, type: "i32", workers: 2, inflight: 4, jobs: 1200, rounds: 12 });
const ROWS = Object.freeze({
  "load A": { row: "load", cap: 2, words: 1, type: "i32", workers: 8, inflight: 2, jobs: 10000 },
  "load B": { row: "load", cap: 1024, words: 4, type: "i32", workers: 8, inflight: 1, jobs: 20000 },
  "load C": { row: "load", cap: 1024, words: 3, type: "f64", workers: 2, inflight: 600, jobs: 20000 },
  "load D": { row: "load", cap: 4096, words: 16, type: "i32", workers: 3, inflight: 3, jobs: 20000, loop: true },
  throws: { ...THROWS, mainThrows: true, workerThrows: true, kills: 60, pauses: 40 },
  "limit 1": { ...LIMIT, most: 1, poison: true, leaves: 97 },
  "limit 0": { ...LIMIT, most: 0, poison: true, leaves: 97, jobs: 300 },
  hand: HAND,
});
const FEW = Object.freeze({ workers: 2, jobs: 300 });
const C_LOAD = { row: "load", cap: 16, words: 4, type: "i32", inflight: 2, ...FEW };
// A place freed too early is filled before the answer comes, so the job behind it always finds the first one open.
const C_SLOW = { ...C_LOAD, inflight: 1, slow: true };
const C_MAIN = { ...THROWS, ...FEW, mainThrows: true }, C_WORKER = { ...THROWS, ...FEW, workerThrows: true, pauses: 40 };
const C_POISON = { ...LIMIT, ...FEW, most: 0, poison: true }, C_LEAVE = { ...LIMIT, ...FEW, most: 0, leaves: 40 };
const FREE_PLACE = "a job waits beside a free place", MISSING = "jobs missing", UNTOLD = "given up, not reported";
const CONTROLS = Object.freeze([
  ["fullOneEarly", C_LOAD, "push() 1 with 15 unsettled"],
  ["underInflight", C_LOAD, FREE_PLACE],
  ["overInflight", C_LOAD, "over inflight"],
  ["lastFirst", C_LOAD, "posted out of order"],
  ["payloadShift", C_LOAD, "wrong payload"],
  ["lengthShift", C_LOAD, "wrong payload in the worker"],
  ["otherTicket", C_LOAD, "the result of another job"],
  ["asyncDoneAtOnce", C_SLOW, "over inflight in the worker"],
  ["settledCounts", C_LOAD, "pending 16, not 15"],
  ["heldOne", C_LOAD, "held 1"],
  ["postThrowLoses", C_MAIN, FREE_PLACE],
  ["postThrowKeepsPlace", C_MAIN, FREE_PLACE],
  ["doneDebtLost", C_WORKER, MISSING],
  ["backDebtLost", C_WORKER, MISSING],
  ["wantFlagFirst", C_WORKER, MISSING],
  ["givenReissued", C_POISON, UNTOLD],
  ["exhaustOnce", C_POISON, UNTOLD],
  ["leaveCounts", C_LEAVE, "given up without cause"],
  ["unwatchKeeps", HAND, MISSING],
  ["backUnlessWatching", HAND, "handed back while it wants jobs"],
]);

export async function m14Tier() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") {
    throw fail("M14: no SharedArrayBuffer / Atomics.waitAsync: the test's counters and watch() need them (fail closed)");
  }
  models();
  const lib = await engine();
  for (const [name, c] of Object.entries(ROWS)) {
    const t0 = Date.now(), t = await run("M14 " + name, lib, c), got = why(t);
    log("    M14 " + name + ": " + say(t) + " (" + (Date.now() - t0) + " ms) why='" + got + "'");
    if (got !== "") throw fail("M14 " + name + ": " + got);
  }
  for (const [id, c, want] of CONTROLS) {
    const t = await run("M14 control " + id, await engine(id), c), got = why(t);
    log("    M14 control " + id + ": '" + got + "' (settled " + t.settled + " of " + t.jobs + ")");
    if (got !== want) throw fail("M14 control " + id + ": " + (got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'"));
  }
}

// Standalone run.
if (isMainThread && process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  const t0 = Date.now();
  try {
    await m14Tier();
    log("  M14 ok (" + (Date.now() - t0) + " ms)");
    process.exit(0);
  } catch (e) {
    log("  M14 FAIL: " + e.message);
    process.exit(1);
  }
}
