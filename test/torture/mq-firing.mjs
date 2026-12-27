// test/torture/mq-firing.mjs -- control C5-r for mb-firing.mjs: the racy claim of mpmc() on real threads. mb-firing.mjs
// starts the processes, judges and counts; here are the builds, the run in a process, the verdict on its report and
// the self-check. Run it with `mb-firing.mjs --control C5-r` (its header has the command and the exit codes).
//
// Main's real mpmc() queue and 4 workers, capacity 4, one job each at a time. The mutant is mq-lib.mjs
// ANCHORS.claimLoadStore: a worker claims by a load and a store instead of one CAS, so two workers can take one job.
//
// Fired = a job was executed twice. The executions are counted in shared memory by the job's own number, never by
// settle(), which hides the second one. A run ends at its first double run: the claim position can have gone back by
// then, and workers can spin on a cell that is not theirs any more. So `ops` of a row is what main had pushed.
//
// A run that stands still (no push and no result for 40 looks and 2 s) with no double run is INVALID, also when a job was
// never executed: a lost job is only known by waiting, and a host that stops the threads looks the same. On the correct
// build such a row can be a lost job: read it. Two exceptions, on the mutant only: "retired", its signal "stuck: ...",
// when the memory proves that the racy claim jammed the ring (ruled 2026-12-25). It is the state that C1-r has, with the
// same counting: not a fire, not an error, and the set is then REPORTED. The proof: after the threads have ended there is
// a job at DEQ (DEQ is not ENQ), and its cell is not published (its seq is not DEQ + 1). A CAS claim cannot leave that:
// put() has published every position below ENQ before push() returns, only the worker whose claim moved DEQ past a
// position changes its cell again, and a CAS never moves DEQ back. So a stopped host and a lost wake leave the cell at DEQ
// published, and a job that was claimed and never run leaves DEQ at ENQ or a published cell: all three stay INVALID.
//
// "late" is the other way in which the racy claim ends a run early (6 rows of these shapes in the first hosted night): also
// "retired", also on the mutant only. Two workers claim one ticket; the first one runs its job, main settles it and uses the
// slot and the cell again; only then the second one goes on. (1) It gives the cell back a second time, with the seq of its
// old position, and wipes what the cell says now: main is told "full" and the workers "empty", for ever. (2) It runs the
// ticket once more, and the slot has another payload by then: that of a job which main could not push (a refused push()
// leaves its payload in the slot), or half of two (a wrong payload). So no job is counted twice, though a ticket ran twice.
// The proof has two parts. Every execution that is not of the job its ticket was given to must be the second one of that
// ticket: that job ran with it as well, by the workers' results. A ticket is in the ring once and a CAS gives it to one
// worker, so a CAS claim cannot leave that (a worker that runs a finished job again can, but then the correct build is red
// too). And why the run stopped must be known: the ring is empty (DEQ is ENQ), every job ran and is settled, and the seq of
// the cell there is ENQ - 4, - 8, ... In a sound ring that cell says ENQ, or ENQ - 3 while its last worker still has it. Or
// a job that was not pushed yet ran twice, by two such workers, and that ended the run. The first part alone lets a run be
// "fired" or "stuck" beside it, by their own rules. c5Late() makes the state by hand.
//
// Not the Crew of mq-lib.mjs: it puts a shim around every Atomics call, also between the load and the store of the
// claim, and a rate through it would be the rate of the shim. Here the workers have the plain Atomics. The self-check
// does use the Crew, for the one order that it holds by hand (tier M11, "two claims").
//
// Which build ran: every worker hashes the text it evaluates. The parent knows that hash from its own import of each
// build, and has looked for the claim in it.
//
// What it cannot see: how often two workers were at the claim together ("0 fired" proves nothing); the rate in warm code
// (the first double run comes at the start, see `ops` of the rows); main's own claim in seal(), its CAS on DEQ, and every
// other step of a recovery (no worker is lost here, and dispose() finds an empty ring); which job an execution with a
// wrong payload was (counted apart: INVALID, unless a double run or a proven jam says more); a jam of the racy claim without
// the proof of "stuck" or of "late" (it stays INVALID), so also a late run whose first run had a wrong payload too; the
// claims of drain(), of a worker with inflight above 1 and of a job that ends later by done(); positions near 2^30 (M11);
// mode "transfer", which has no claim; whether a job that ran twice was claimed twice; a browser.

import { Worker as NodeWorker, isMainThread, parentPort, threadId, workerData } from "node:worker_threads";
import { readFileSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { fileURLToPath, pathToFileURL } from "node:url";
import { join } from "node:path";
import { installSelfShim } from "./harness.mjs";
import { splice } from "./parity-trace.mjs";
import { ANCHORS, C, POS, R, leftOn, withCrew } from "./mq-lib.mjs";

const SELF = fileURLToPath(import.meta.url);
export const MEMBERS = 4, LAYOUT = Object.freeze({ capacity: 4, words: 4, type: "i32" });
const TICK_MS = 50, STILL_MS = 2000, ASK_MS = 100, UP_MS = 15000, BYE_MS = 1000;
const TWICE = 0, WRONG = 16, CTL_BYTES = 128;                               // ctl words: a job ran twice; bad payloads
// The results of one worker: how far main has read, how far it has written, its executions, then the ring of results.
const READ = 0, WROTE = 32, RUNS = 64, REC = 96, RING = 1024;
const ROUNDS = 8;
export const FORCED = Object.freeze({ members: 2, ops: ROUNDS });             // what c5Forced() runs
const LATE = Object.freeze({ members: 2, ops: 2 * LAYOUT.capacity + 1 });     // what c5Late() runs
const ODD_MAX = 100;                                                         // odd executions in a report

// The claim of the worker's end, as it is and as the mutant has it.
const [[CLAIM, RACY]] = ANCHORS.claimLoadStore;
// Three broken builds of the self-check: every job is executed twice; the job 7 is claimed and never executed; one word of
// the job 7 is wrong.
const [[RUN_JOB, RUN_TWICE]] = ANCHORS.runsTwice;
const JOB_7 = "if (views[i][(t & mask) * PE + P0] === 7) ", RUN_NOT_7 = JOB_7 + "{ ok = true; return; } " + RUN_JOB;
const RUN_TORN = JOB_7 + "views[i][(t & mask) * PE + P0 + 3] ^= 1; " + RUN_JOB;

const sha256 = (text) => createHash("sha256").update(text).digest("hex");
const immediate = () => new Promise((r) => setImmediate(r));
const tick = () => new Promise((r) => setTimeout(r, TICK_MS));
const heap = () => { globalThis.gc(); return process.memoryUsage().heapUsed; };
/** Word k of job j: the first is the job's number. */
const word = (j, k, seed) => (k === 0 ? j : Math.imul(j + 1, 0x9E3779B1) ^ Math.imul(k, 0x5a5a5a5b) ^ seed);
/** Is a wait of `limit` ms over? Looks count beside the time, so a suspended process does not count as waiting. */
const waitedOut = (looks, ms, limit) => looks >= limit / TICK_MS && ms >= limit;
/** A result (ticket t, job j, -1: a wrong payload) that is not of the job main gave that ticket to. */
const isForeign = (ticketOf, t, j) => j < 0 || ticketOf[j] !== t;
/**
 * The odd executions ([ticket, job, -1: a wrong payload]) with the job that main gave the ticket to (of, -1: to none) and how
 * often that job ran with it (own).
 */
const explain = (odd, ticketOf, own) => odd.slice(0, ODD_MAX).map(([t, j]) => {
  const of = ticketOf.lastIndexOf(t);
  return { t, j, of, own: of < 0 ? 0 : own[of] };
});

// ---------------------------------------------------------------------------
// The worker: user code that goes through defineWorker(), so only its argument, `self` and worker globals.
// ---------------------------------------------------------------------------
function fireJob(ctx) {
  var lab = self.lab, cfg = lab.cfg, runs = lab.runs, ctl = lab.ctl, out = lab.out, at = lab.at;
  function onJob(v, o, n, t) {
    var j = v[o], good = n === cfg.layout.words && j >= 0 && j < cfg.ops;
    for (var k = 1; good && k < n; k++) good = v[o + k] === lab.word(j, k, cfg.seed);
    out[at.RUNS]++;
    if (!good) Atomics.add(ctl, at.WRONG, 1);
    else if (Atomics.add(runs, j, 1) !== 0) Atomics.store(ctl, at.TWICE, 1);
    var p = out[at.WROTE], b = at.REC + (p & (at.RING - 1)) * 2;
    if (p - Atomics.load(out, at.READ) === at.RING) throw new Error("the results of a worker are not read");
    out[b] = t; out[b + 1] = good ? j : -1;
    Atomics.store(out, at.WROTE, p + 1);
  }
  var q = ctx.mpmc(cfg.layout, { onJob: onJob });
  ctx.on("c5:up", function () { ctx.post("c5:up", { tid: lab.tid, sha: lab.sha, up: q.attached && q.watch() }); });
  // disposed: main has called dispose(), so nothing may be attached here. Else only stop, so that the counts stand still.
  ctx.on("c5:bye", function (disposed) {
    if (!disposed) q.unwatch();
    ctx.post("c5:bye", { held: disposed ? (q.attached ? 1 : 0) + (q.watching ? 1 : 0) : null });
  });
}

if (!isMainThread && workerData && workerData.mode === "c5") {
  const { cfg, source, runs, ctl, out } = workerData, self = installSelfShim(parentPort, {});
  self.lab = { cfg, runs, ctl, out, word, tid: threadId, sha: sha256(source),
    at: { TWICE, WRONG, READ, WROTE, RUNS, REC, RING } };
  // eslint-disable-next-line no-new-func
  new Function("self", source)(self);
}

/** This file, for the provenance row: mb-firing.mjs hashes only itself. */
export const c5Sha = () => sha256(readFileSync(SELF));

// ---------------------------------------------------------------------------
// The builds (parent).
// ---------------------------------------------------------------------------
const sourceOf = async (path) => (await import(pathToFileURL(path).href)).defineWorker(fireJob)._source;

/**
 * Worker.js as it is, the racy claim, and the three builds of the self-check. sha: of the file; far: of the workers' text;
 * fault: true for the racy claim only.
 */
export async function c5Builds(text, dir) {
  const make = async (name, build, claim) => {
    const path = join(dir, name + ".mjs");
    writeFileSync(path, build);
    const source = await sourceOf(path), other = claim === CLAIM ? RACY : CLAIM;
    if (!source.includes(claim) || source.includes(other)) {
      throw new Error("the workers of build " + name + " have the wrong claim");
    }
    return { path, sha: sha256(build), far: sha256(source), claim, members: MEMBERS, fault: claim === RACY };
  };
  const correct = await make("engine", text, CLAIM), mutant = await make("mutant", splice(text, CLAIM, RACY), RACY);
  const twice = await make("twice", splice(text, RUN_JOB, RUN_TWICE), CLAIM);
  const lost = await make("lost", splice(text, RUN_JOB, RUN_NOT_7), CLAIM);
  const torn = await make("torn", splice(text, RUN_JOB, RUN_TORN), CLAIM);
  if (new Set([correct, mutant, twice, lost, torn].map((b) => b.far)).size !== 5) {
    throw new Error("two builds give the workers the same text");
  }
  return { anchors: 1, name: "claim by load + store", correct, mutant, twice, lost, torn };
}

// ---------------------------------------------------------------------------
// One run (child).
// ---------------------------------------------------------------------------
/** The executions per job: counts[j], of the `pushed` jobs. beyond: executions of a job that was not pushed yet. */
export function tallyRuns(counts, pushed) {
  const t = { once: 0, twice: 0, never: 0, extra: 0, beyond: 0, first: -1, most: 0 };
  for (let j = 0; j < counts.length; j++) {
    const n = counts[j];
    if (j >= pushed) t.beyond += n;
    else if (n === 0) t.never++;
    else if (n === 1) t.once++;
    else { t.twice++; t.extra += n - 1; if (t.first < 0) { t.first = j; t.most = n; } }
  }
  return t;
}

/** A thread as mpmc() wants it: post() and on(). `_h` is for leftOn(). */
function transport(thread) {
  const _h = new Map();
  thread.on("message", (m) => { const s = _h.get(m.t); if (s) for (const f of [...s]) f(m.d); });
  return {
    _h, sab: null,
    on(type, f) { if (!_h.has(type)) _h.set(type, new Set()); _h.get(type).add(f); return () => _h.get(type).delete(f); },
    post(type, d, transfer) {
      if (type === "lw:mq:gen") this.sab = d.sab;
      thread.postMessage({ t: type, i: 0, d }, transfer || []);
    },
  };
}

/** The report of one run. capMs: the whole run, from the first push. */
export async function c5Child({ ops, seed, path }, capMs) {
  const text = readFileSync(path, "utf8"), { mpmc, defineWorker } = await import(pathToFileURL(path).href);
  const source = defineWorker(fireJob)._source, { capacity, words } = LAYOUT;
  const runs = new Int32Array(new SharedArrayBuffer(4 * ops)), ctl = new Int32Array(new SharedArrayBuffer(CTL_BYTES));
  const threads = [], ends = [], outs = [], up = [], bye = [], gone = [];
  const q = mpmc(LAYOUT, { mode: "shared" }), ticketOf = new Int32Array(ops).fill(-1), src = new Int32Array(words);
  const own = new Int32Array(ops), odd = [];     // per job its results with its own ticket; the results that are not of that kind
  let err = null;
  const check = () => { if (err !== null) throw err; };
  const all = async (list, ms) => {
    const t0 = performance.now(), here = () => list.filter((x) => x !== undefined).length;
    for (let looks = 0; here() < MEMBERS && !waitedOut(looks, performance.now() - t0, ms);) {
      check();
      if (performance.now() - t0 < ASK_MS) await immediate(); else { looks++; await tick(); }
    }
  };
  try {
    for (let w = 0; w < MEMBERS; w++) {
      const out = new Int32Array(new SharedArrayBuffer(4 * (REC + 2 * RING)));
      const t = new NodeWorker(SELF, { workerData: { mode: "c5", cfg: { layout: LAYOUT, ops, seed }, source, runs, ctl, out } });
      threads.push(t); outs.push(out);
      t.on("error", (e) => { err = e; });
      gone.push(new Promise((r) => t.on("exit", r)));
      const end = transport(t);
      ends.push(end);
      end.on("error", (d) => { err = new Error("worker " + w + ": " + d.message); });     // a throw of a handler
      end.on("c5:up", (d) => { up[w] = d; });
      end.on("c5:bye", (d) => { bye[w] = d; });
      q.join(end);
    }
    for (const t0 = performance.now(); q.workers !== MEMBERS; await immediate()) {
      check();
      if (performance.now() - t0 > UP_MS) throw new Error("only " + q.workers + " workers joined in " + UP_MS + " ms");
    }
    // The memory went to each worker before this question, so its answer comes with the memory attached.
    for (const end of ends) end.post("c5:up", null);
    await all(up, UP_MS);
    if (up.filter((x) => x && x.up === true).length !== MEMBERS) throw new Error("not every worker is up");

    const before = heap(), t0 = performance.now();
    let pushed = 0, filled = -1, results = 0, settled = 0, iter = 0;
    let last = -1, since = t0, looks = 0, cap = false, still = false;
    const push = () => {
      while (pushed < ops) {
        if (filled !== pushed) { for (let k = 0; k < words; k++) src[k] = word(pushed, k, seed); filled = pushed; }
        const r = q.push(src, 0);
        if (r === 1) return;
        if (r !== 0) throw new Error("push() gave " + r);
        ticketOf[pushed++] = q.ticket;
      }
    };
    const read = () => {
      for (let w = 0; w < MEMBERS; w++) {
        const out = outs[w], to = Atomics.load(out, WROTE);
        let p = out[READ];
        for (; p !== to; p++) {
          const b = REC + (p & (RING - 1)) * 2, t = out[b], j = out[b + 1];
          results++;
          if (isForeign(ticketOf, t, j)) odd.push([t, j]); else own[j]++;
          if (q.settle(t)) settled++;
        }
        Atomics.store(out, READ, p);
      }
    };
    for (;;) {
      if (Atomics.load(ctl, TWICE) !== 0) break;
      push();
      read();
      if (pushed === ops && settled === ops && q.pending === 0 && q.held === 0) break;
      if ((++iter & 4095) !== 0) continue;
      await immediate();
      check();
      const now = performance.now(), at = pushed + results;
      if (now - t0 > capMs) { cap = true; break; }
      if (at !== last) { last = at; since = now; looks = 0; continue; }
      if (now - since < ASK_MS) continue;
      if (waitedOut(looks, now - since, STILL_MS)) { still = true; break; }
      looks++;                         // the tick frees a core for the workers
      await tick();
    }
    const ms = performance.now() - t0, kept = heap() - before, { pending, held: slots, dupes } = q;
    const h = new Int32Array(ends[0].sab);
    // Main's dispose() claims what is left in the ring. After a racy claim DEQ can be behind the cells, and main would spin
    // in there for ever. So dispose() is called, and judged, only when the run came to its end with an empty ring.
    const disposed = settled === ops && Atomics.load(h, R.DEQ) === Atomics.load(h, R.ENQ);
    if (disposed) q.dispose();
    // A worker that spins in claim() never answers. A run at the cap is INVALID anyway.
    if (!cap) {
      for (const end of ends) end.post("c5:bye", disposed);
      await all(bye, BYE_MS);
    }
    for (const t of threads) t.terminate();
    await Promise.all(gone);
    if (disposed) check();   // an error that came with the last answers
    // Only now nobody can move them any more. The results that main had not read yet; seq: of the cell at DEQ.
    read();
    const enq = Atomics.load(h, R.ENQ), deq = Atomics.load(h, R.DEQ), seq = Atomics.load(h, R.CELLS + 2 * (deq & (capacity - 1)));
    const left = disposed ? ends.map(leftOn).find((s) => s !== "") ?? "" : null;   // the test's own listeners do not count
    const far = up.map((x, w) => ({ tid: x.tid, sha: x.sha, runs: outs[w][RUNS],
      quiet: bye[w] !== undefined, held: bye[w] ? bye[w].held : null }));
    return { cap, still, ms: +ms.toFixed(2), kept, left, main: { tid: threadId, sha: sha256(text) }, far, pushed, enq, deq, seq,
      settled, pending, slots, dupes, foreign: odd.length, odd: explain(odd, ticketOf, own),
      read: own.reduce((a, b) => a + b, 0) + odd.length, wrong: ctl[WRONG], ...tallyRuns(runs, pushed) };
  } finally {
    for (const t of threads) t.terminate();
  }
}

// ---------------------------------------------------------------------------
// The verdict on a report. want: a build of c5Builds() and `ops`. All the checks before "stands still" hold for "stuck" too.
// ---------------------------------------------------------------------------
/** Is every execution that is not of its ticket's job, at least one, the second one of a ticket? The header says the rest. */
const secondRuns = (r) => r.odd.length > 0 && r.odd.length === r.foreign && r.odd.every((x) => x.own > 0) &&
  r.odd.filter((x) => x.j < 0).length === r.wrong && r.odd.filter((x) => x.j === r.pushed).length === r.beyond;
/** An empty ring whose next cell was given back with the seq of an older position. */
const wiped = (r) => {
  const behind = (r.enq - r.seq) & POS;
  return r.deq === r.enq && behind !== 0 && behind <= r.enq - LAYOUT.capacity && behind % LAYOUT.capacity === 0;
};
export function c5Judge(r, want, bad) {
  const execs = r.far.map((x) => x.runs), sum = execs.reduce((a, b) => a + b, 0);
  const silent = r.far.filter((x) => !x.quiet).length, tids = new Set([r.main, ...r.far].map((x) => x.tid));
  if (r.far.length !== want.members || tids.size !== want.members + 1) return bad("thread count");
  if (r.main.sha !== want.sha) return bad("wrong sha");
  if (!r.far.every((x) => x.sha === want.far)) return bad("wrong sha of the workers' text");
  // Each worker's own count against the count per job. One that did not stop when asked can have been ended between the two.
  const counted = r.once + r.twice + r.extra + r.beyond + r.wrong;
  if (counted > sum || sum - counted > silent) return bad("executions " + execs.join("+") + ", counted by job " + counted);
  if (r.read > sum || sum - r.read > silent) return bad("executions " + execs.join("+") + ", results read " + r.read);
  const late = want.fault === true && secondRuns(r);
  if (r.enq !== r.pushed || r.pushed > want.ops || (r.beyond !== 0 && !late)) {
    return bad("op count " + r.pushed + " of " + want.ops + ", ENQ " + r.enq + ", " + r.beyond + " executions beyond it");
  }
  const row = (state, signal) => ({ state, fired: state === "fired", signal, ops: r.pushed, ms: r.ms, kept: r.kept });
  if (r.twice > 0) {                 // nothing is asked of its end
    return row("fired", "job " + r.first + " ran " + r.most + " times, extra runs " + r.extra + ", runs " + execs.join("+"));
  }
  const at = "pushed " + r.pushed + ", settled " + r.settled + ", never ran " + r.never + ", ran twice 0, wrong payloads " +
    r.wrong + ", DEQ " + r.deq + ", ENQ " + r.enq + ", seq " + r.seq;
  const again = () => "late: " + at + ", of jobs not pushed " + r.beyond + ", tickets run again " +
    r.odd.map((x) => x.t + " (job " + x.of + ")").join(" ");
  if (r.still) {
    // The header says why a CAS claim cannot leave this.
    if (want.fault === true && r.deq !== r.enq && r.seq !== ((r.deq + 1) & POS)) return row("retired", "stuck: " + at);
    if (late && wiped(r) && r.never === 0 && r.settled === r.pushed) return row("retired", again());
    return bad("stands still: " + at);
  }
  if (r.beyond > 1) return row("retired", again());      // and late: the job after the last one ran twice, which ends a run
  if (r.wrong !== 0 || r.foreign !== 0) {
    return bad(r.wrong + " wrong payloads, " + r.foreign + " wrong results:" +
      r.odd.slice(0, 3).map((x) => " ticket of job " + x.of + " (ran " + x.own + " times) as job " + x.j).join(","));
  }
  if (r.pushed !== want.ops || r.once !== want.ops || r.settled !== want.ops) {
    return bad("op count " + r.pushed + ", ran once " + r.once + ", settled " + r.settled);
  }
  if (r.pending !== 0 || r.slots !== 0 || r.dupes !== 0) {
    return bad("pending " + r.pending + ", held " + r.slots + ", dupes " + r.dupes + " at the end");
  }
  if (r.deq !== r.enq || r.left === null) return bad("DEQ " + r.deq + ", ENQ " + r.enq + " at the end, not disposed");
  if (silent !== 0) return bad(silent + " workers gave no answer after dispose()");
  if (r.left !== "") return bad(r.left);
  const held = r.far.reduce((s, x) => s + x.held, 0);
  if (held !== 0) return bad(held + " ends still attached or watching after dispose()");
  if (execs.some((n) => n === 0)) return bad("a worker ran no job: " + execs.join("+"));
  return row("clean", "runs " + execs.join("+"));
}

// ---------------------------------------------------------------------------
// The self-check: the parts that only C5-r has.
// ---------------------------------------------------------------------------
/**
 * The scripted order (tier M11, "two claims") on a build: one of two members is held after its look at the cell, before its
 * claim, and the other one takes the job; they change places each round. The report has the shape of c5Child()'s, for the
 * same tally and the same judge.
 */
export async function c5Forced({ path, far: want, claim }) {
  const lib = await import(pathToFileURL(path).href);
  return withCrew("two claims", { lib, members: FORCED.members, watch: false, jobs: ROUNDS }, async (crew) => {
    for (let j = 0; j < ROUNDS; j++) {
      if (crew.push() !== 0) throw new Error("push() of job " + j + " was refused");
      const late = j & 1, first = 1 - late;
      crew.arm(late, { on: "cell.load", when: "after", do: "pause" });
      crew.post(late, "drain", 1);
      await crew.paused(late);
      if (await crew.cmd(first, "drain", 1) !== 1) throw new Error("member " + first + " did not get job " + j);
      crew.go(late);
      await crew.rest();
      crew.drain();
    }
    const t = crew.tally(), text = crew.members.map((m) => m.h._source);
    // The crew's workers run other user code, so their text has another hash: the claim in it says which build it is.
    const far = crew.members.map((m, i) => ({ tid: i + 1, runs: m.thread.ctl[C.RUNS], quiet: true, held: 0,
      sha: text[i].includes(claim) ? want : sha256(text[i]) }));
    return { cap: false, still: false, ms: 0, kept: 0, left: "", main: { tid: 0, sha: sha256(readFileSync(path, "utf8")) }, far,
      pushed: t.jobs, enq: crew.ring().enq, deq: crew.ring().deq, seq: null, settled: crew.done,
      pending: t.pending, slots: t.held, dupes: t.dupes, foreign: t.wrong, odd: [], read: crew.results,
      wrong: t.wrongReads,
      ...tallyRuns(crew.runs.subarray(0, ROUNDS), t.jobs) };
  });
}

/**
 * The late claimer by hand, on a build: member 1 is held after its look at the cell of job 0, member 0 takes and ends that job.
 * If member 1 gets it too, it is held before it gives the cell back; the jobs 1 to 7 go once round the ring by member 0; then
 * member 1 gives the cell back, main's next push() is refused, and member 1 runs its ticket. With a CAS member 1 finds the ring
 * empty, and the last job is its own. The report has the shape of c5Child()'s; still: at rest, and push() says "full".
 */
async function c5Late({ path, far: want, claim }) {
  const lib = await import(pathToFileURL(path).href), jobs = LATE.ops;
  return withCrew("a late claimer", { lib, members: LATE.members, watch: false, jobs }, async (crew) => {
    const own = new Int32Array(jobs), odd = [], take = crew.take;
    crew.take = (t, j, bad) => {
      const job = bad === 0 ? j : -1;
      if (isForeign(crew.ticketOf, t, job)) odd.push([t, job]); else own[job]++;
      take.call(crew, t, j, bad);
    };
    const next = async (member) => {
      if (crew.push() !== 0) throw new Error("push() of job " + crew.next + " was refused");
      if (member === 0 && await crew.cmd(0, "drain", 1) !== 1) throw new Error("member 0 did not get job " + (crew.next - 1));
      crew.drain();
    };
    crew.arm(1, { on: "cell.load", when: "after", do: "pause" });
    crew.arm(1, { on: "cell.store", do: "pause", slot: 1 });
    crew.push();
    crew.post(1, "drain", 1);
    await crew.paused(1);
    if (await crew.cmd(0, "drain", 1) !== 1) throw new Error("member 0 did not get job 0");
    crew.drain();
    crew.go(1);
    await crew.rest();
    const both = crew.isHeld(1);
    while (crew.next < jobs - 1) await next(0);
    if (both) {
      crew.arm(1, { on: "cell.store", when: "after", do: "pause" });
      crew.go(1);
      await crew.paused(1);
      if (crew.push() !== 1) throw new Error("push() found room in a wiped cell");
      crew.go(1);
    } else {
      crew.disarm(1, 1);
      await next(1);
      if (await crew.cmd(1, "drain", 1) !== 1) throw new Error("member 1 did not get the last job");
    }
    await crew.rest();
    crew.drain();
    const still = both && crew.push() === 1, t = crew.tally(), { deq, enq } = crew.ring();
    const text = crew.members.map((m) => m.h._source);
    const far = crew.members.map((m, i) => ({ tid: i + 1, runs: m.thread.ctl[C.RUNS], quiet: true, held: 0,
      sha: text[i].includes(claim) ? want : sha256(text[i]) }));
    return { cap: false, still, ms: 0, kept: 0, left: "", main: { tid: 0, sha: sha256(readFileSync(path, "utf8")) }, far,
      pushed: t.jobs, enq, deq, seq: Atomics.load(crew.mem(), R.CELLS + 2 * (deq & (LAYOUT.capacity - 1))), settled: crew.done,
      pending: t.pending, slots: t.held, dupes: t.dupes, foreign: odd.length, odd: explain(odd, crew.ticketOf, own),
      read: crew.results, wrong: t.wrongReads, ...tallyRuns(crew.runs.subarray(0, jobs), t.jobs) };
  });
}

/**
 * must(what, result, state, signal): throws unless they agree. judge(report, want): mb-firing's judge.
 * run(build, ops): one process.
 */
export async function c5SelfCheck({ must, judge, run, B }) {
  const same = (what, x, y) => { if (x !== y) throw new Error("self-check C5-r " + what + ": " + x + ", not " + y); };
  // Jobs 0 to 5 of 7 were pushed: once, 3 times, never, once, twice, once; and job 6 ran before its push.
  same("tally", JSON.stringify(tallyRuns(Int32Array.of(1, 3, 0, 1, 2, 1, 1), 6)),
    '{"once":3,"twice":2,"never":1,"extra":3,"beyond":1,"first":1,"most":3}');
  // Time without looks, looks without time, both.
  same("wait", [waitedOut(39, 60000, 2000), waitedOut(9999, 1999, 2000), waitedOut(40, 2000, 2000)].join(), "false,false,true");
  // Job 1 has ticket 9: its result, that of another ticket, a wrong payload.
  const foreign = [[9, 1], [5, 1], [9, -1]].map(([t, j]) => isForeign(Int32Array.of(5, 9), t, j));
  same("ticket of a result", foreign.join(), "false,true,true");
  // Ticket 9 was job 1's, and it ran as itself twice; ticket 5 was job 0's, which did not; ticket 7 was given to no job.
  same("second runs", JSON.stringify(explain([[9, 2], [5, -1], [7, 1]], Int32Array.of(5, 9, -1), Int32Array.of(0, 2, 0))),
    '[{"t":9,"j":2,"of":1,"own":2},{"t":5,"j":-1,"of":0,"own":0},{"t":7,"j":1,"of":-1,"own":0}]');
  // Only the racy claim can be excused.
  same("fault", [B.correct, B.mutant, B.twice, B.lost, B.torn].map((b) => b.fault).join(), "false,true,false,false,false");
  // What the worker says of its end, over an end that is still attached and watching.
  const heard = new Map(), says = [], q = { attached: true, watching: true, unwatch() { says.push("unwatch"); } };
  const ctx = { mpmc: () => q, on: (type, f) => heard.set(type, f), post: (type, d) => says.push(d.held) };
  // eslint-disable-next-line no-new-func
  new Function("self", "ctx", "(" + fireJob.toString() + ")(ctx);")({ lab: { cfg: {}, at: {} } }, ctx);
  heard.get("c5:bye")(true);
  heard.get("c5:bye")(false);
  same("end of a worker", JSON.stringify(says), '[2,"unwatch",null]');

  // Canned reports. As they are: a clean run of 1000 jobs by 4 workers.
  const want = { sha: "s", far: "f", members: 4, ops: 1000 };
  const canned = (what, state, signal, { far = [{}, {}, {}, {}], fault = false, ...o }) => {
    const ends = far.map((x, i) => ({ tid: i + 1, sha: "f", runs: 250, quiet: true, held: 0, ...x }));
    const report = { cap: false, still: false, ms: 0, kept: 0, left: "", main: { tid: 0, sha: "s" }, far: ends,
      pushed: 1000, enq: 1000, deq: 1000, seq: 1000, settled: 1000, pending: 0, slots: 0, dupes: 0, foreign: 0, odd: [],
      read: ends.reduce((a, x) => a + x.runs, 0), wrong: 0,
      once: 1000, twice: 0, never: 0, extra: 0, beyond: 0, first: -1, most: 0, ...o };
    must("canned C5-r " + what, judge(report, { ...want, fault }), state, signal);
  };
  const runs = (...n) => n.map((x) => ({ runs: x }));
  // 100 of the 1000 jobs were pushed when job 97 ran twice; 2 were still in the ring.
  const early = { pushed: 100, enq: 100, settled: 97, once: 97, twice: 1, never: 2, extra: 1, first: 97, most: 2,
    pending: 3, slots: 1, deq: 98, left: null };
  const said = "job 97 ran 2 times, extra runs 1, runs ";
  canned("clean", "clean", "runs 250+250+250+250", {});
  canned("a double run, ended early", "fired", said + "25+25+25+24", { ...early, far: runs(25, 25, 25, 24) });
  canned("a double run, and it stands still", "fired", said + "25+25+25+24",
    { ...early, still: true, far: runs(25, 25, 25, 24) });
  canned("a double run, one worker ended in a job", "fired", said + "25+25+25+25",
    { ...early, far: [...runs(25, 25, 25), { runs: 25, quiet: false, held: null }] });
  canned("a double run in a full count", "fired", "job 5 ran 2 times, extra runs 1, runs 251+250+250+250",
    { far: runs(251, 250, 250, 250), once: 999, twice: 1, extra: 1, first: 5, most: 2, dupes: 1 });
  // Two of 100 jobs are in the ring and nobody takes them: the cell at DEQ is published.
  const quiet = { still: true, pushed: 100, enq: 100, deq: 98, seq: 99, settled: 98, once: 98, never: 2, pending: 2, left: null,
    far: runs(25, 25, 24, 24) };
  const at = "pushed 100, settled 98, never ran 2, ran twice 0, wrong payloads 0, DEQ 98, ENQ 100, seq ";
  canned("stands still, a job never ran", "INVALID", "stands still: " + at + "99", quiet);
  canned("stands still, every job ran", "INVALID",
    "stands still: pushed 100, settled 98, never ran 0, ran twice 0, wrong payloads 0, DEQ 100, ENQ 100, seq 100",
    { ...quiet, deq: 100, seq: 100, once: 100, never: 0, far: runs(25, 25, 25, 25) });
  // The jam of the racy claim: the claim position is at a cell that is in use again (102), or that was wiped (98). Then the
  // same report without one of the conditions at a time.
  const jam = { ...quiet, fault: true, seq: 102 };
  canned("stuck", "retired", "stuck: " + at + "102", jam);
  canned("stuck, the cell wiped", "retired", "stuck: " + at + "98", { ...jam, seq: 98 });
  canned("stuck, two workers silent, a wrong payload", "retired",
    "stuck: pushed 100, settled 98, never ran 2, ran twice 0, wrong payloads 1, DEQ 98, ENQ 100, seq 102",
    { ...jam, wrong: 1, far: [...runs(26, 25), ...runs(25, 24).map((x) => ({ ...x, quiet: false, held: null }))] });
  canned("stuck, the correct build", "INVALID", "stands still: " + at + "102", { ...jam, fault: false });
  canned("stuck, a published cell at DEQ", "INVALID", "stands still: " + at + "99", { ...jam, seq: 99 });
  canned("stuck, a published cell at DEQ, at the wrap", "INVALID",
    "stands still: " + at.replace("DEQ 98", "DEQ 1073741823") + "0", { ...jam, deq: POS, seq: 0 });
  canned("stuck, no job in the ring", "INVALID", "stands still: " + at.replace("DEQ 98", "DEQ 100") + "102",
    { ...jam, deq: 100 });
  canned("stuck, at the cap", "INVALID", undefined, { ...jam, cap: true });
  canned("stuck, but it did not stand still", "INVALID", "op count 100, ran once 98, settled 98", { ...jam, still: false });
  canned("stuck, 3 threads", "INVALID", "thread count", { ...jam, far: [...runs(25, 25, 24), { runs: 24, tid: 3 }] });
  canned("stuck, wrong sha of main", "INVALID", "wrong sha", { ...jam, main: { tid: 0, sha: "x" } });
  canned("stuck, wrong sha of one worker", "INVALID", "wrong sha of the workers' text",
    { ...jam, far: [...runs(25, 25, 24), { runs: 24, sha: "x" }] });
  canned("stuck, ENQ is not what was pushed", "INVALID", "op count 100 of 1000, ENQ 101, 0 executions beyond it",
    { ...jam, enq: 101 });
  canned("stuck, a job ran before its push", "INVALID", "op count 100 of 1000, ENQ 100, 1 executions beyond it",
    { ...jam, beyond: 1, far: runs(25, 25, 25, 24) });
  canned("stuck, an execution that no job shows", "INVALID", "executions 25+25+25+24, counted by job 98",
    { ...jam, far: runs(25, 25, 25, 24) });
  canned("stuck, and a double run", "fired", "job 5 ran 2 times, extra runs 1, runs 25+25+25+24",
    { ...jam, once: 97, twice: 1, extra: 1, first: 5, most: 2, far: runs(25, 25, 25, 24) });
  // The late claimer, after two real runs. A local one (2026-12-27): ticket 10, of job 11, ran once more and found the payload
  // of job 39, that push() had left there. The hosted one with wrong payloads, its tickets made up: two ran once more and
  // found half of two payloads.
  const second = (t, j, of, own = 1) => ({ t, j, of, own });
  const late = { still: true, fault: true, pushed: 39, enq: 39, deq: 39, seq: 15, settled: 39, once: 39, never: 0, beyond: 1,
    foreign: 1, odd: [second(10, 39, 11)], left: null, far: runs(10, 10, 10, 10) };
  const torn = { ...late, pushed: 562, enq: 562, deq: 562, seq: 558, settled: 562, once: 562, beyond: 0, wrong: 2, foreign: 2,
    odd: [second(554, -1, 554), second(557, -1, 557)], far: runs(141, 141, 141, 141) };
  const lateAt = "pushed 39, settled 39, never ran 0, ran twice 0, wrong payloads 0, DEQ 39, ENQ 39, seq ";
  const tornAt = "pushed 562, settled 562, never ran 0, ran twice 0, wrong payloads 2, DEQ 562, ENQ 562, seq 558";
  const op39 = (n) => "op count 39 of 1000, ENQ 39, " + n + " executions beyond it";
  canned("late", "retired", "late: " + lateAt + "15, of jobs not pushed 1, tickets run again 10 (job 11)", late);
  canned("late, wrong payloads", "retired",
    "late: " + tornAt + ", of jobs not pushed 0, tickets run again 554 (job 554) 557 (job 557)", torn);
  // The same without one part of the proof at a time.
  canned("late, the correct build", "INVALID", op39(1), { ...late, fault: false });
  canned("late, wrong payloads, the correct build", "INVALID", "stands still: " + tornAt, { ...torn, fault: false });
  canned("late, the ticket was given to no job", "INVALID", op39(1), { ...late, odd: [second(10, 39, -1, 0)] });
  canned("late, its job did not run", "INVALID", op39(1), { ...late, odd: [second(10, 39, 11, 0)] });
  canned("late, one of two is not a second run", "INVALID", "stands still: " + tornAt,
    { ...torn, odd: [torn.odd[0], second(557, -1, 557, 0)] });
  canned("late, more odd results than the report has", "INVALID", op39(1), { ...late, foreign: 2 });
  canned("late, a wrong payload that no result shows", "INVALID", "stands still: " + tornAt,
    { ...torn, foreign: 1, odd: [torn.odd[0]] });
  canned("late, an execution beyond that no result shows", "INVALID", op39(2), { ...late, beyond: 2, far: runs(11, 10, 10, 10) });
  canned("late, no ticket ran twice", "INVALID", "stands still: " + lateAt + "15",
    { ...late, beyond: 0, foreign: 0, odd: [], far: runs(10, 10, 10, 9) });
  for (const [what, seq] of [["the cell is free", 39], ["the cell is with its worker", 36], ["a seq between two positions", 14],
    ["a seq of another cell", 17], ["a seq that nobody gave back", 3], ["a seq ahead", 43]]) {
    canned("late, " + what, "INVALID", "stands still: " + lateAt + seq, { ...late, seq });
  }
  canned("late, wrong payloads, the cell is free", "INVALID", "stands still: " + tornAt.replace("seq 558", "seq 562"),
    { ...torn, seq: 562 });
  canned("late, wrong payloads, but it did not stand still", "INVALID", "2 wrong payloads, 2 wrong results: " +
    "ticket of job 554 (ran 1 times) as job -1, ticket of job 557 (ran 1 times) as job -1", { ...torn, still: false });
  canned("late, ENQ is not what was pushed", "INVALID", "op count 39 of 1000, ENQ 40, 1 executions beyond it",
    { ...late, enq: 40, deq: 40, seq: 16 });
  canned("late, more wrong payloads in the results than were counted", "INVALID",
    "stands still: " + tornAt.replace("payloads 2", "payloads 1"),
    { ...torn, wrong: 1, far: runs(141, 141, 141, 140), read: 563 });
  canned("late, more executions beyond in the results than were counted", "INVALID", op39(1),
    { ...late, foreign: 2, odd: [second(10, 39, 11), second(12, 39, 9)] });
  canned("late, a full report and one odd result more", "INVALID", "stands still: " + tornAt.replace("payloads 2", "payloads 100"),
    { ...torn, wrong: ODD_MAX, foreign: ODD_MAX + 1, odd: Array(ODD_MAX).fill(second(554, -1, 554)),
      far: runs(166, 166, 165, 165) });
  canned("late, two results missing and one worker silent", "INVALID", "executions 10+10+10+10, results read 38",
    { ...late, read: 38, far: [...runs(10, 10, 10), { runs: 10, quiet: false, held: null }] });
  canned("late, a job in the ring", "INVALID", "stands still: " + lateAt.replace("DEQ 39", "DEQ 34") + "35",
    { ...late, deq: 34, seq: 35 });
  canned("late, a job never ran", "INVALID", "stands still: " + lateAt.replace("ran 0, ran", "ran 1, ran") + "15",
    { ...late, once: 38, never: 1, far: runs(10, 10, 10, 9) });
  canned("late, one not settled", "INVALID", "stands still: " + lateAt.replace("settled 39", "settled 38") + "15",
    { ...late, settled: 38, pending: 1 });
  canned("late, at the cap", "INVALID", undefined, { ...late, cap: true });
  canned("late, but it did not stand still", "INVALID",
    "0 wrong payloads, 1 wrong results: ticket of job 11 (ran 1 times) as job 39",
    { ...late, still: false });
  // The job after the last one ran twice, by two late claimers, and that ended the run.
  const pair = { ...late, still: false, seq: 39, beyond: 2, foreign: 2, odd: [second(10, 39, 11), second(12, 39, 9)],
    far: runs(11, 10, 10, 10) };
  canned("late, twice", "retired",
    "late: " + lateAt + "39, of jobs not pushed 2, tickets run again 10 (job 11) 12 (job 9)", pair);
  canned("late, twice, the correct build", "INVALID", op39(2), { ...pair, fault: false });
  canned("late, twice, but not the job after the last one", "INVALID", op39(2),
    { ...pair, odd: [second(10, 39, 11), second(12, 40, 9)] });
  // Beside another sign of the racy claim. The canned report "stuck, a job ran before its push" has no proof.
  const beside = { ...early, beyond: 1, foreign: 1, odd: [second(10, 100, 11)], far: runs(25, 25, 25, 25) };
  canned("late, and a double run", "fired", said + "25+25+25+25", { ...beside, fault: true });
  canned("late, and a double run, the correct build", "INVALID", "op count 100 of 1000, ENQ 100, 1 executions beyond it", beside);
  canned("late, and stuck", "retired", "stuck: " + at + "102",
    { ...jam, beyond: 1, foreign: 1, odd: [second(10, 100, 11)], far: runs(25, 25, 25, 24) });
  canned("the cap", "INVALID", undefined, { cap: true });
  canned("short", "INVALID", "op count 900, ran once 900, settled 900",
    { pushed: 900, enq: 900, settled: 900, once: 900, far: runs(225, 225, 225, 225) });
  canned("a job never ran", "INVALID", "op count 1000, ran once 999, settled 1000",
    { once: 999, never: 1, far: runs(249, 250, 250, 250) });
  canned("one not settled", "INVALID", "op count 1000, ran once 1000, settled 999", { settled: 999, pending: 1 });
  canned("pushed more than ENQ says", "INVALID", "op count 100 of 1000, ENQ 99, 0 executions beyond it",
    { ...early, enq: 99, far: runs(25, 25, 25, 24) });
  canned("a job ran before its push", "INVALID", "op count 100 of 1000, ENQ 100, 1 executions beyond it",
    { ...early, beyond: 1, far: runs(25, 25, 25, 25) });
  canned("wrong sha of main", "INVALID", "wrong sha", { main: { tid: 0, sha: "x" } });
  canned("wrong sha of one worker", "INVALID", "wrong sha of the workers' text", { far: [{}, {}, { sha: "x" }, {}] });
  canned("3 threads", "INVALID", "thread count", { far: [{}, {}, {}, { tid: 3 }] });
  canned("3 workers", "INVALID", "thread count", { far: [{}, {}, {}] });
  canned("an empty queue whose DEQ went back", "INVALID", "DEQ 997, ENQ 1000 at the end, not disposed", { deq: 997, left: null });
  canned("dispose() was not called", "INVALID", "DEQ 1000, ENQ 1000 at the end, not disposed", { left: null });
  canned("a listener left", "INVALID", "1 listeners left", { left: "1 listeners left" });
  canned("an end still attached", "INVALID", "1 ends still attached or watching after dispose()",
    { far: [{}, { held: 1 }, {}, {}] });
  canned("no answer after dispose()", "INVALID", "1 workers gave no answer after dispose()",
    { far: [{}, { quiet: false, held: null }, {}, {}] });
  canned("a double run that no job shows", "INVALID", "executions 251+250+250+250, counted by job 1000",
    { far: runs(251, 250, 250, 250), dupes: 1 });
  canned("a result that main did not read", "INVALID", "executions 250+250+250+250, results read 999", { read: 999 });
  canned("a result too many", "INVALID", "executions 250+250+250+250, results read 1001", { read: 1001 });
  canned("one worker does it all", "INVALID", "a worker ran no job: 1000+0+0+0", { far: runs(1000, 0, 0, 0) });
  canned("a duplicate result", "INVALID", "pending 0, held 0, dupes 1 at the end", { dupes: 1 });
  canned("a slot still held", "INVALID", "pending 0, held 1, dupes 0 at the end", { slots: 1 });
  canned("a job still pending", "INVALID", "pending 1, held 0, dupes 0 at the end", { pending: 1 });
  canned("a wrong payload", "INVALID", "1 wrong payloads, 0 wrong results:", { wrong: 1, once: 999, never: 1 });
  canned("a wrong result", "INVALID", "0 wrong payloads, 1 wrong results: ticket of job 5 (ran 1 times) as job 6",
    { foreign: 1, odd: [second(5, 6, 5)] });

  // The same state in real memory: ticket 0, of job 0, ran once more with the payload of job 8. The CAS does not leave it.
  const byHand = await c5Late(B.mutant), hand = { ...B.mutant, ...LATE };
  must("C5-r late, by hand", judge(byHand, hand), "retired", "late: pushed 8, settled 8, never ran 0, ran twice 0, wrong " +
    "payloads 0, DEQ 8, ENQ 8, seq 4, of jobs not pushed 1, tickets run again 0 (job 0)");
  must("C5-r late, by hand, judged as the correct build", judge(byHand, { ...hand, fault: false }), "INVALID",
    "op count 8 of 9, ENQ 8, 1 executions beyond it");
  must("C5-r late, by hand, the correct build", judge(await c5Late(B.correct), { ...B.correct, ...LATE }), "clean", "runs 8+1");

  // Real processes: the counts must see a job that runs twice and one that never runs, whatever the claim does.
  // The lost job is judged as the mutant's: a job that was claimed and never run must not pass as the jam of the racy claim.
  const twice = await run(B.twice, 1000), lost = await run({ ...B.lost, fault: true }, 1000);
  must("C5-r every job twice", twice, "fired");
  if (!(twice.ops < 1000)) {
    throw new Error("self-check C5-r every job twice: " + twice.ops + " jobs pushed, it did not end at its first double run");
  }
  must("C5-r a job claimed and not executed", lost, "INVALID",
    "stands still: pushed 1000, settled 999, never ran 1, ran twice 0, wrong payloads 0, DEQ 1000, ENQ 1000, seq 1000");
  must("C5-r one word of a job is wrong", await run(B.torn, 1000), "INVALID",
    "1 wrong payloads, 1 wrong results: ticket of job 7 (ran 0 times) as job -1");
}
