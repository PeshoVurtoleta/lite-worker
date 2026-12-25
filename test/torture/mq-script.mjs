// test/torture/mq-script.mjs -- M12, mpmc() in scripted orders: one interleaving per row, on
// real threads (mq-lib.mjs). A soak like M11 meets these orders by luck or never; here a
// thread is held, or ends, at one exact step of the engine.
//
// `npm run torture` does not run this tier yet. By hand: node test/torture/mq-script.mjs
//
// Every row ends in a text: "" on the engine, and the exact text below on each control (an
// edit of Worker.js, mq-lib.mjs ANCHORS). A row first proves that its order was reached (the
// words of the ring say so, need() below); when it was not, the tier fails, a control too.
//
//   dead window    a worker ends between its claim and its OWNER store. The job is in no
//                  ring and has no owner: it runs once, on the other worker.
//                    unknownKept        job 0 missing
//   live window    a worker is only held there, while main recovers. The job goes out
//                  again: 2 executions, settled once, 1 duplicate (accepted: twice is
//                  allowed, never is not).
//                    noDedupe           job 0 settled twice
//                    unknownKept        1 execution, 0 re-issued, 0 dupes: the pin has teeth
//   mark moves     the same worker then claims the copy of the job it still runs: it runs
//                  nothing, takes no second place, and its mark goes to the new memory.
//                    markFirst          main waits for that mark for ever (held 1)
//   leave          dispose() inside a handler whose result main has settled, and main pushes
//                  before it hears that the worker has left. No mark was written, so push()
//                  is FULL and the handler's view stays as it is.
//                    leaveMarks         the slot is used again under the handler
//   late reader    a handler goes on reading after its result was settled: push() is FULL
//                  while `held` is 1, until done().
//                    freeAtSettle       the slot is used again under the handler
//   sealed table   the same over a recovery: the job is kept, main writes nothing into the
//                  old table. After settle() the slot is used again at once, in the new
//                  memory; the late mark goes to the old one, not onto the new job.
//                    markWriteSealed    the old table changed
//   own record     a handler writes into its view, and its worker is terminated. The copy of the job comes from main's
//                  own record.
//                    reissueFromShared  the copy has what the handler wrote
//   taken back     three jobs lie in the ring, in slots 2, 3, 0, when the worker of a fourth dies: they come first, in
//                  their order, the fourth behind them, and only that one counts as issued again.
//                    sealTakesOne       two of the three count as issued again too
//   same slot      a worker still runs a job that main has kept and settled, and claims the next job of that slot. A
//                  place is found by its ticket: both run, each mark goes to its own memory.
//                    keyBySlot          the second job never runs
//                    doneBySlot         done() marks the first job instead
//   two deaths     two terminate() in one task, and the results of both dead workers reach
//                  settle() late, one before the copy's result and one behind it. The new
//                  ring has both jobs in order; each is settled once.
//                    noDedupe           job 0 settled twice
//   ticket wrap    capacity 65,536: 65,535 slots stay taken, the last one is used 16,384
//                  times and once more, by real jobs. Every ticket is in [0, 2^30), and none
//                  comes back earlier. A late duplicate gives false before the wrap, over it,
//                  and 16,383 uses later.
//                  Exactly 16,384 uses later the old ticket settles the new job: pinned, the
//                  accepted limit of a ticket.
//                    counterNotMasked   a ticket past 2^30
//   passed on      a worker that was woken but has stopped watching hands the wake on; main
//                  bumps EPOCH between its load and its CAS. The CAS fails, the notify must
//                  go out all the same.
//                    payOnlyIfCasWon    the third worker sleeps beside the job
//   main's bump    the same, the other way round: the worker's bump comes between main's load and CAS in push().
//                    putNotifyOnlyIfWon the third worker sleeps beside the job
//   look, push     a worker has looked at the ring for the last time and does not wait yet: main pushes.
//                    waitersAfterLook   it sleeps beside the job
//   sleep, publish  a worker falls asleep right before main publishes.
//                    mainLooksFirst     it sleeps beside the job
//   lost bump      the same worker, held there while main bumps twice; the other one is
//                  about to wait on the value between the two.
//                    bumpLoadStore      EPOCH goes back, and it sleeps beside the job
//   sealed sleep   main seals the memory, by a recovery and by dispose(); between its load
//                  of EPOCH and its CAS a worker bumps, and is terminated before its notify.
//                  Nobody may be left asleep on the old memory.
//                    sealNotifyOnlyIfWon  2 sleepers are left, for ever
//   debt in job    a wake lands on a worker that has a job to deliver again; that handler
//                  calls unwatch() and keeps the thread. The wake is passed on at unwatch(),
//                  so the look comes before the handler ends. The host has a part in this
//                  order: a set-up that missed it (by its calls) is made again, 5 at most.
//                    unwatchKeepsDebt   the other worker sleeps beside the job for as long
//                                       as the handler runs
//
// Pins that no control reaches: the order in the ring after two deaths, the value of every
// ticket, the late mark in the old memory.
//
// No order found: payNoBump, a worker that hands its wake on without moving EPOCH. A seeded
// scheduler over the engine's text ran 6,919,424 orders of it and stranded no job; the same
// search does strand payOnlyIfCasWon and bumpLoadStore. By reading, main has bumped for every
// job that a sleeper could miss. It is in no control table. unwatchKeepsDebt was not reached
// either with everybody at rest, only by the row above, inside a running handler.
//
// What it cannot see:
//   - any order that is not written here: one order per row is no search (M11 is a soak);
//   - a step between two plain writes, and weak memory orders (mq-entry.mjs);
//   - for `sealed table`: no reader of the old OWNER words is left, so a write there harms
//     nobody today. The row holds the rule, not a harm;
//   - in `sealed sleep`, a worker that lives on: its own notify wakes one sleeper, which may
//     wake the next one. Run by hand, the control then left 1 sleeper after a recovery and
//     none after dispose(), so only the death shows both;
//   - in `debt in job`, a handler that does not call unwatch(). The engine keeps the wake
//     until that handler returns, and the job lies beside the sleeper for so long;
//   - how long a pass keeps its thread, and STATE stored behind the bump of seal(): engines with these faults pass all
//     three tiers. The unit tests have them. A load + store in push()'s bump turns `main's bump` red, but only because
//     the row finds no CAS there: no row shows its harm;
//   - two deaths that one recovery covers: each terminate() here runs its own;
//   - the wrap of any slot but one, and of a ring of another capacity.

import {
  SEED, R, log, fail, controlWhy, engine, checkAnchors, conform, withCrew, whyOnce, whySettled, runAlone, immediate, LIMIT_MS,
} from "./mq-lib.mjs";

/** The order of a row was not reached: neither the engine nor a control may pass or fail by that. */
const need = (ok, what) => { if (!ok) throw fail("the script did not get there: " + what); };
const differs = (what, got, want) => (JSON.stringify(got) === JSON.stringify(want) ? "" : what + " " + JSON.stringify(got) + ", not " + JSON.stringify(want));

/** A member whose terminate() is one whole recovery on main's stack, and costs no job its worker. */
async function joinIdle(crew) {
  const idle = crew.idle();
  idle.up();
  await crew.until(() => crew.q.workers === crew.members.length + 1, "the idle member is attached");
  return idle;
}
const pushed = (crew, n = 1) => { for (let i = 0; i < n; i++) need(crew.push() === 0, "push() of job " + crew.next); };
/** Members fall asleep one by one: the order of the sleepers is the order of the list. */
async function sleepers(crew, list) {
  for (const i of list) { need(await crew.cmd(i, "watch") === true, "member " + i + " watches"); await crew.rest(); }
  need(crew.ring().waiters === list.length, crew.ring().waiters + " sleepers");
}
/** The execution of job j that member i still has open reads its view once more. */
async function reads(crew, i, j) {
  const r = await crew.cmd(i, "read", crew.ticketOf[j]);
  return r.good ? "" : "the view of job " + j + " changed under its handler: it reads job " + r.words[0];
}
/** Member i takes all that is in the ring, then everybody rests and the lanes are read. */
async function clear(crew, i) {
  await crew.cmd(i, "drain");
  await crew.rest();
  crew.drain();
}

// ---------------------------------------------------------------------------
// Between the claim and the OWNER store.
// ---------------------------------------------------------------------------
/** Claimed, and nobody is written down for it. */
const inWindow = (crew, j) => { const r = crew.ring(); need(r.deq === r.enq && crew.owner(crew.ticketOf[j]) === 0, "job " + j + " is claimed without an owner"); };

const deadWindow = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  pushed(crew);
  crew.arm(0, { on: "claim", when: "after", do: "exit" });
  crew.post(0, "drain");
  await crew.exited(0);
  inWindow(crew, 0);
  crew.terminate(0);
  await clear(crew, 1);
  const t = crew.tally();
  return whyOnce(t) || differs("members, re-issued", [crew.ranBy(0), t.reissued], [2, 1]);
});

const liveWindow = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  const idle = await joinIdle(crew);
  pushed(crew);
  crew.arm(0, { on: "claim", when: "after", do: "pause" });
  crew.post(0, "drain");
  await crew.paused(0);
  inWindow(crew, 0);
  idle.down();
  await crew.cmd(1, "drain");
  crew.go(0);
  await crew.rest();
  crew.drain();
  const t = crew.tally();
  return whySettled(t) || differs("executions, settled, dupes, re-issued", [crew.runsOf(0), crew.done, t.dupes, t.reissued], [2, 1, 1, 1]);
});

const markMoves = (what, lib) => withCrew(what, { lib, members: 1, inflight: 2, jobs: 1, watch: false, mode: "stay" }, async (crew) => {
  const idle = await joinIdle(crew);
  pushed(crew);
  const tk = crew.ticketOf[0];
  crew.arm(0, { on: "claim", when: "after", do: "pause" });
  crew.post(0, "drain", 1);
  await crew.paused(0);
  inWindow(crew, 0);
  idle.down();
  crew.go(0);
  const [s] = await crew.rest();
  need(s.open.length === 1 && crew.ring().gen === 2 && crew.ring().jobs[0] === tk, "the copy is in the new ring, the job runs");
  need(crew.owner(tk, 1) === 1 && crew.owner(tk, 2) === 0, "only the old memory has the owner");
  if (await crew.cmd(0, "drain") !== 0) return "the copy ran on the worker that holds the job";
  need(crew.ring().jobs.length === 0 && crew.owner(tk, 2) === 1, "it has claimed the copy");
  await crew.cmd(0, "finish", tk);
  await crew.rest();
  crew.drain();
  return whyOnce(crew.tally()) || differs("OWNER old, new", [crew.owner(tk, 1), crew.owner(tk, 2)], [1, -1]);
});

// ---------------------------------------------------------------------------
// A handler that still reads.
// ---------------------------------------------------------------------------
const leave = (what, lib) => withCrew(what, { lib, members: 2, capacity: 2, jobs: 3, watch: false }, async (crew) => {
  crew.mode(0, "send");
  pushed(crew, 2);
  crew.arm(0, { on: "job.result", when: "after", do: "dispose" });
  crew.arm(0, { on: "job.result", when: "after", do: "pause", slot: 1 });
  crew.post(0, "drain", 1);
  crew.pausedNow(0);                       // no turn of main's event loop: `left` is not heard
  need(crew.fired(0) && crew.left(0) === 0, "member 0 has left, main has not heard it");
  need(crew.drain() === 1 && crew.settled[0] === 1, "job 0 is settled");
  const code = crew.push();
  crew.go(0);
  await crew.until(() => crew.left(0) === 1, "main hears that member 0 left");
  await crew.rest();
  const why = await reads(crew, 0, 0) || differs("push() while the handler runs", code, 1);
  if (why !== "") return why;
  pushed(crew);
  await clear(crew, 1);
  return await reads(crew, 0, 0) || whyOnce(crew.tally());
});

const lateReader = (what, lib) => withCrew(what, { lib, members: 2, capacity: 2, jobs: 3, watch: false }, async (crew) => {
  crew.mode(0, "send");
  pushed(crew, 2);
  need(await crew.cmd(0, "drain", 1) === 1, "member 0 runs job 0");
  await crew.rest();
  need(crew.drain() === 1 && crew.settled[0] === 1, "job 0 is settled");
  const code = crew.push(), held = crew.q.held;
  const why = await reads(crew, 0, 0) || differs("push(), held while the handler runs", [code, held], [1, 1]);
  if (why !== "") return why;
  await crew.cmd(0, "done", crew.ticketOf[0]);
  if (crew.q.held !== 0) return "held " + crew.q.held + " after done()";
  pushed(crew);
  await clear(crew, 1);
  return whyOnce(crew.tally());
});

const sealedTable = (what, lib) => withCrew(what, { lib, members: 2, capacity: 2, jobs: 3, watch: false }, async (crew) => {
  const idle = await joinIdle(crew), TW = crew.geo.T >> 2, SW = crew.geo.stride >> 2;
  crew.mode(0, "stay");
  pushed(crew);
  need(await crew.cmd(0, "drain", 1) === 1, "member 0 runs job 0");
  await crew.rest();
  const tk = crew.ticketOf[0], old = crew.mem(1).slice(TW);
  const written = () => {
    const now = crew.mem(1).subarray(TW), i = old.findIndex((x, at) => now[at] !== x);
    return i < 0 ? "" : "the sealed table changed: word " + (i % SW) + " of slot " + ((i / SW) | 0) + " is " + now[i] + ", it was " + old[i];
  };
  idle.down();
  await crew.rest();
  need(crew.ring().gen === 2 && crew.ring().jobs.length === 0 && crew.owner(tk, 2) === 1, "job 0 is kept in the new memory");
  if (written() !== "") return written();
  await crew.cmd(0, "send", tk);
  await crew.rest();
  need(crew.drain() === 1 && crew.settled[0] === 1, "job 0 is settled");
  if (crew.q.held !== 0) return "held " + crew.q.held + " for a job that nobody marks in this memory";
  pushed(crew, 2);
  need((crew.ticketOf[2] & 1) === (tk & 1), "job 2 has the slot of job 0");
  const why = await reads(crew, 0, 0) || written();
  if (why !== "") return why;
  await crew.cmd(0, "done", tk);
  await crew.rest();
  const at = differs("OWNER old, new after the late mark", [crew.owner(tk, 1), crew.owner(tk, 2)], [-1, 0]);
  if (at !== "") return at;
  await clear(crew, 1);
  return whyOnce(crew.tally());
});

/** A handler writes into its view, and its worker dies: the copy comes from main's own record, not from that memory. */
const ownRecord = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  crew.mode(0, "write");
  pushed(crew);
  need(await crew.cmd(0, "drain", 1) === 1 && !(await crew.cmd(0, "read")).good, "member 0 has written into its view");
  crew.terminate(0);
  await clear(crew, 1);
  const t = crew.tally();
  return whySettled(t) || differs("executions, re-issued", [crew.runsOf(0), t.reissued], [2, 1]);
});

/** Three jobs lie in the ring, in slots 2, 3, 0, when the worker of job 1 dies: taken back in order, job 1 behind them, and only that one counts as issued again. */
const takenBack = (what, lib) => withCrew(what, { lib, members: 2, jobs: 5, watch: false }, async (crew) => {
  crew.mode(1, "stay");
  pushed(crew, 2);
  need(await crew.cmd(0, "drain", 1) === 1 && await crew.cmd(1, "drain", 1) === 1, "member 0 has done job 0, member 1 runs job 1");
  await crew.rest();
  need(crew.drain() === 1 && crew.q.held === 0, "the slot of job 0 is free");
  pushed(crew, 3);
  crew.terminate(1);
  const why = differs("ring, re-issued", [crew.ring().jobs, crew.q.reissued], [[2, 3, 4, 1].map((j) => crew.ticketOf[j]), 1]);
  if (why !== "") return why;
  await clear(crew, 0);
  return whySettled(crew.tally()) || differs("executions", [0, 1, 2, 3, 4].map((j) => crew.runsOf(j)), [1, 2, 1, 1, 1]);
});

/** A worker still runs a job that main has kept and settled; the slot has its next job, and the same worker claims that. */
const sameSlot = (what, lib) => withCrew(what, { lib, members: 1, capacity: 2, inflight: 2, jobs: 3, watch: false, mode: "stay" }, async (crew) => {
  const idle = await joinIdle(crew);
  pushed(crew);
  need(await crew.cmd(0, "drain", 1) === 1, "member 0 runs job 0");
  await crew.rest();
  idle.down();
  await crew.rest();
  const tk = crew.ticketOf[0];
  await crew.cmd(0, "send", tk);
  await crew.rest();
  need(crew.drain() === 1 && crew.settled[0] === 1, "job 0 is settled");
  pushed(crew, 2);
  need((crew.ticketOf[2] & 1) === (tk & 1), "job 2 has the slot of job 0");
  crew.mode(0, "finish");
  await crew.cmd(0, "drain", 1);                         // job 1
  crew.mode(0, "stay");
  if (await crew.cmd(0, "drain", 1) !== 1) return "job 2 did not run beside job 0";
  await crew.cmd(0, "finish", crew.ticketOf[2]);
  const at = differs("OWNER old, new", [crew.owner(tk, 1), crew.owner(crew.ticketOf[2], 2)], [1, -1]);
  if (at !== "") return at;
  await crew.cmd(0, "done", tk);
  await crew.rest();
  crew.drain();
  return whyOnce(crew.tally());
});

// ---------------------------------------------------------------------------
// Two deaths in one task.
// ---------------------------------------------------------------------------
const twoDeaths = (what, lib) => withCrew(what, { lib, members: 3, jobs: 2, watch: false }, async (crew) => {
  const late = [];
  pushed(crew, 2);
  for (const i of [0, 1]) { crew.mode(i, "send"); need(await crew.cmd(i, "drain", 1) === 1, "member " + i + " runs job " + i); }
  await crew.rest();
  crew.take = (...result) => { late.push(result); };   // the caller reads the lanes, and settles later
  crew.terminate(0); crew.terminate(1);
  delete crew.take;
  need(late.length === 2 && crew.done === 0, "both results are read, none is settled");
  const r = crew.ring(), ring = differs("generation, ring, re-issued", [r.gen, r.jobs, crew.q.reissued], [3, [crew.ticketOf[0], crew.ticketOf[1]], 2]);
  if (ring !== "") return ring;
  crew.take(...late[0]);
  await clear(crew, 2);
  crew.take(...late[1]);
  const t = crew.tally();
  return whySettled(t) || differs("executions, settled, dupes", [crew.runsOf(0), crew.runsOf(1), crew.done, t.dupes], [2, 2, 2, 2]);
});

// ---------------------------------------------------------------------------
// The use counter of a slot goes round.
// ---------------------------------------------------------------------------
const WRAP = Object.freeze({ CAP: 65536, USES: 16384, HOLDERS: 4 });

const ticketWrap = (what, lib) => withCrew(what, { lib, members: WRAP.HOLDERS + 1, capacity: WRAP.CAP, words: 2, inflight: WRAP.CAP / WRAP.HOLDERS,
  jobs: WRAP.CAP + WRAP.USES, watch: false, mode: "stay" }, async (crew) => {
  const { CAP, USES, HOLDERS } = WRAP, runner = HOLDERS, q = crew.q, share = CAP / HOLDERS, first = CAP - 1;
  // Four holders: a claim looks through the places that are taken, so one would be slow.
  pushed(crew, first);
  const took = await Promise.all([0, 1, 2, 3].map((i) => crew.cmd(i, "drain", i === 0 ? share - 1 : share)));
  need(took.reduce((a, b) => a + b) === first && q.pending === first, "all slots but one are taken");
  crew.mode(runner, "finish");
  await crew.cmd(runner, "watch");

  let dupes = 0;
  /** A late duplicate, while the slot has a job that is not settled. */
  const late = (ticket, when) => (q.settle(ticket) === false && q.dupes === ++dupes ? "" : "a late duplicate " + when + " settled the new job");
  for (let u = 0; u <= USES; u++) {
    if (crew.push() !== 0) return "push() refused use " + u + " of the last slot";
    const j = first + u, t = crew.ticketOf[j];
    if (!(t >= 0 && t < 2 ** 30)) return "ticket " + t + " of use " + u + " is not in [0, 2^30)";
    // No ticket comes back earlier than the counter allows, and each one is of the last slot.
    const next = differs("the ticket of use " + u, t, (u % USES) * CAP + CAP - 1);
    if (next !== "") return next;
    let why = "";
    if (u === 1) why = late(crew.ticketOf[j - 1], "before the wrap");
    if (u === USES) {
      why = late(crew.ticketOf[j - 1], "over the wrap") || late(crew.ticketOf[first + 1], "of 16,383 uses ago");
      // The limit: this could be the late duplicate of use 0. The job's own result is the duplicate then.
      if (why === "" && q.settle(crew.ticketOf[first]) !== true) why = "the ticket of 16,384 uses ago did not settle the new job (the pinned limit moved)";
      if (why === "") dupes++;
    }
    if (why !== "") return why;
    // Main does not go back to its event loop for each job.
    const lane = crew.members[runner].lane, end = Date.now() + LIMIT_MS, n = crew.results;
    for (let spin = 1; crew.results === n || q.held !== 0; spin++) {
      lane.drain();
      if ((spin & 1023) === 0) { await immediate(); crew.check("use " + u); if (Date.now() > end) throw fail("use " + u + " did not end (FAIL timeout)"); }
    }
    if ((u & 255) === 0) { await immediate(); crew.check("use " + u); }
  }
  await crew.rest();
  let once = 0;
  for (let u = 0; u <= USES; u++) if (crew.runsOf(first + u) === 1 && crew.settled[first + u] === (u === USES ? 0 : 1)) once++;
  return differs("uses that ran and settled once, wrong results, dupes, pending, held", [once, crew.wrong, q.dupes, q.pending, q.held], [USES + 1, 0, dupes, first, 0]);
});

// ---------------------------------------------------------------------------
// Wakes. The judge: a job in the ring, a free worker that watches and sleeps, all at rest.
// ---------------------------------------------------------------------------
/** Member 0, the first sleeper, has stopped watching. A push wakes it; it is held in the hand-on, at `at`. */
async function holdHandOn(crew, at) {
  await crew.cmd(0, "unwatch");
  crew.arm(0, at);
  const e = crew.ring().epoch;
  pushed(crew);
  await crew.paused(0);
  await crew.rest();
  need(crew.ring().epoch === e + 1 && crew.ring().jobs.length === 1, "main has bumped once, the job is in the ring");
  return e + 1;
}
/** What the members still run is finished; then the counts. */
async function finishAll(crew) {
  for (const s of await crew.rest()) if (s !== null) for (const t of s.open) await crew.cmd(s.member, "finish", t);
  await crew.rest();
  crew.drain();
  return whyOnce(crew.tally());
}

const passedOn = (what, lib) => withCrew(what, { lib, members: 3, jobs: 2, watch: false, mode: "stay" }, async (crew) => {
  await sleepers(crew, [0, 1, 2]);
  const e = await holdHandOn(crew, { on: "epoch.load", when: "after", do: "pause" });
  pushed(crew);                                          // main's bump; its one wake goes to member 1
  const s = await crew.rest();
  need(crew.ring().epoch === e + 1 && s[1].open[0] === crew.ticketOf[0], "member 1 runs job 0, EPOCH has moved under member 0");
  need(crew.ring().jobs[0] === crew.ticketOf[1] && crew.ring().waiters === 1, "job 1 is in the ring, member 2 sleeps");
  crew.go(0);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

const lostBump = (what, lib) => withCrew(what, { lib, members: 2, jobs: 3, watch: false }, async (crew) => {
  await sleepers(crew, [0, 1]);
  const e = await holdHandOn(crew, { on: "epoch.load", when: "after", do: "pause" });
  crew.arm(1, { on: "epoch.wait", do: "pause" });
  pushed(crew);
  await crew.paused(1);                                  // both jobs are done, it has read e + 1 and seen an empty ring
  need(crew.ring().epoch === e + 1 && crew.ring().jobs.length === 0 && crew.ring().waiters === 1, "member 1 is about to wait on the second value");
  pushed(crew);
  need(crew.ring().epoch === e + 2, "main has bumped for the third job");
  crew.go(0);
  await crew.rest();
  crew.go(1);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

/** passed on, the other way round: member 0's bump wins between main's load and CAS in push(). */
const mainsBump = (what, lib) => withCrew(what, { lib, members: 3, jobs: 2, watch: false, mode: "stay" }, async (crew) => {
  await sleepers(crew, [0, 1, 2]);
  const e = await holdHandOn(crew, { on: "epoch.load", do: "pause" });
  crew.inside({ on: "epoch.cas" }, () => {
    crew.arm(0, { on: "epoch.cas", when: "after", do: "pause" });
    crew.go(0);
    crew.pausedNow(0);
  }, () => pushed(crew));
  need(crew.ring().epoch === e + 1, "member 0's bump won, main's did not");
  crew.go(0);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

/** The worker has looked at the ring for the last time and does not wait yet: main pushes. */
const lookThenPush = (what, lib) => withCrew(what, { lib, members: 1, jobs: 1, watch: false }, async (crew) => {
  crew.arm(0, { on: "cell.load", when: "after", n: 2, do: "pause" });   // claim() has the first look
  crew.post(0, "watch");
  await crew.paused(0);
  pushed(crew);
  crew.go(0);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

/** Main is about to publish; the worker looks and falls asleep; main goes on. */
const sleepThenPublish = (what, lib) => withCrew(what, { lib, members: 1, jobs: 1, watch: false }, async (crew) => {
  crew.arm(0, { on: "epoch.wait", when: "after", do: "pause" });
  crew.inside({ on: "cell.store" }, () => { crew.post(0, "watch"); crew.pausedNow(0); }, () => pushed(crew));
  crew.go(0);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

const sealedSleep = (how) => (what, lib) => withCrew(what, { lib, members: 3, jobs: 1, watch: false }, async (crew) => {
  const idle = await joinIdle(crew);
  await sleepers(crew, [0, 1, 2]);
  const e = await holdHandOn(crew, { on: "epoch.load", do: "pause" });
  let at = -1;                                           // EPOCH before main's CAS: those it wakes bump again
  crew.inside({ on: "epoch.cas" }, () => {
    crew.arm(0, { on: "epoch.cas", when: "after", do: "pause" });
    crew.go(0);
    crew.pausedNow(0);
    at = crew.ring(1).epoch;
  }, how === "dispose" ? () => crew.q.dispose() : () => idle.down());
  need(at === e + 1 && crew.ring(1).state === 1, "member 0's bump won, main's did not");
  // Member 0 is held all the while. The others first end what they do: a second recovery beside their claim could
  // find the job in the window without an owner, and send it out again (the row "live window").
  await crew.rest();
  crew.terminate(0);                                     // its notify never comes
  const s = await crew.rest(), left = Atomics.notify(crew.mem(1), R.EPOCH);
  if (left !== 0) return left + " sleepers left on the sealed memory";
  if (how === "dispose") return differs("attached", s.map((x) => x !== null && x.attached), [false, false, false]);
  return crew.besideWhy(s) || await finishAll(crew);
});

/** One set-up of the row below: its text, or null when the host did not make the order. */
const debtOnce = (what, lib) => withCrew(what, { lib, members: 2, jobs: 2, watch: false }, async (crew) => {
  await sleepers(crew, [1, 0]);
  // Member 1 is woken for job 0, and held. Member 0 takes the job by hand, and its handler throws: a command
  // that fails inside the job. Its wait stays.
  crew.arm(1, { on: "waiters.sub", do: "pause" });
  pushed(crew);
  await crew.paused(1);
  crew.arm(0, { on: "job.run", when: "after", do: "read", arg: 0x3fffffff });
  let threw = "";
  try { await crew.cmd(0, "drain", 1); } catch (x) { threw = x.message; }
  need(threw.endsWith("has no open job with ticket 1073741823"), "the handler of job 0 throws (" + threw + ")");
  crew.go(1);
  await crew.rest();
  need(crew.ring().waiters === 2 && crew.ring().jobs.length === 0, "member 1 sleeps again, behind member 0");
  // Member 0 is held with two waits outstanding, its own first: that one calls watch(). Then the wake for job 1.
  // Both end in one task, so watch() has run when the engine takes the wake, and its pass delivers job 0 again.
  crew.arm(0, { on: "cmd.step", do: "pause" });
  crew.post(0, "watchOn");
  await crew.paused(0);
  crew.wakeWatch(0);
  pushed(crew);
  need(crew.ring().waiters === 2 && crew.ring().jobs.length === 1, "job 1 is in the ring, its wake is on the way");
  const calls = () => ["waiters.sub", "waiters.load", "epoch.notify", "job.run"].map((on) => crew.count(0, on)), before = calls();
  const since = () => calls().map((n, i) => n - before[i]);
  crew.arm(0, { on: "job.run", when: "after", do: "pause" });
  crew.go(0);
  await crew.paused(0);
  // By the calls alone: the wake was taken (sub) and not yet handed on (load, notify) when the handler began.
  if (JSON.stringify(since()) !== "[1,0,0,1]") return null;
  need(crew.runsOf(0) === 2 && crew.runsOf(1) === 0, "job 0 runs again");
  // The same step goes on: unwatch() inside the handler, which then keeps its thread.
  crew.arm(0, { on: "job.run", when: "after", do: "unwatch", slot: 1 });
  crew.arm(0, { on: "job.run", when: "after", do: "pause", slot: 2 });
  crew.go(0);
  await crew.paused(0);
  need(crew.fired(0, 1) && crew.fired(0, 2), "unwatch() was called in the handler");
  // Handed on: job 1 runs, wait for that. Not handed on: nothing is on its way, and rest() shows it.
  if (since()[2] === 1) await crew.until(() => crew.runsOf(1) === 1, "job 1 runs beside the handler");
  const why = crew.besideWhy(await crew.rest());
  need(crew.isHeld(0), "the handler still runs");
  crew.go(0);
  await crew.rest();
  crew.drain();
  return why || differs("executions, member of job 1, settled, dupes, held", [crew.runsOf(0), crew.runsOf(1), crew.ranBy(1), crew.done, crew.q.dupes, crew.q.held], [2, 1, 2, 2, 0, 0]);
});

const SETUPS = 5;
/** That two waits end in one task, in the order of their notifies, is the host's doing, not the engine's. */
async function debtInJob(what, lib) {
  for (let n = 1; n <= SETUPS; n++) {
    const why = await debtOnce(what, lib);
    if (why !== null) { if (n > 1) log("      " + what + ": set-up " + n); return why; }
  }
  return need(false, "the host never ended both waits in one task, in " + SETUPS + " set-ups");
}

// ---------------------------------------------------------------------------
// The rows: name, script, control -> its exact text.
// ---------------------------------------------------------------------------
const REUSED = "the view of job 0 changed under its handler: it reads job 2";
const ROWS = Object.freeze([
  ["dead window", deadWindow, { unknownKept: "job 0 missing" }],
  ["live window", liveWindow, { noDedupe: "job 0 settled twice", unknownKept: "executions, settled, dupes, re-issued [1,1,0,0], not [2,1,1,1]" }],
  ["mark moves", markMoves, { markFirst: "pending 0, held 1 at the end" }],
  ["leave", leave, { leaveMarks: REUSED }],
  ["late reader", lateReader, { freeAtSettle: REUSED }],
  ["sealed table", sealedTable, { markWriteSealed: "the sealed table changed: word 0 of slot 0 is -1, it was 1" }],
  ["own record", ownRecord, { reissueFromShared: "1 of 1 results with a wrong payload" }],
  ["taken back", takenBack, { sealTakesOne: "ring, re-issued [[2,4,1,3],3], not [[2,3,4,1],1]" }],
  ["same slot", sameSlot, { keyBySlot: "job 2 did not run beside job 0", doneBySlot: "OWNER old, new [-1,1], not [1,-1]" }],
  ["two deaths", twoDeaths, { noDedupe: "job 0 settled twice" }],
  ["passed on", passedOn, { payOnlyIfCasWon: "member 2 sleeps beside the job" }],
  ["main's bump", mainsBump, { putNotifyOnlyIfWon: "member 2 sleeps beside the job" }],
  ["look, push", lookThenPush, { waitersAfterLook: "member 0 sleeps beside the job" }],
  ["sleep, publish", sleepThenPublish, { mainLooksFirst: "member 0 sleeps beside the job" }],
  ["lost bump", lostBump, { bumpLoadStore: "member 1 sleeps beside the job" }],
  ["sealed sleep, recovery", sealedSleep("recovery"), { sealNotifyOnlyIfWon: "2 sleepers left on the sealed memory" }],
  ["sealed sleep, dispose()", sealedSleep("dispose"), { sealNotifyOnlyIfWon: "2 sleepers left on the sealed memory" }],
  ["debt in job", debtInJob, { unwatchKeepsDebt: "member 1 sleeps beside the job" }],
  ["ticket wrap", ticketWrap, { counterNotMasked: "ticket 1073807359 of use 16384 is not in [0, 2^30)" }],
]);

export async function m12Tier() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") {
    throw fail("M12: no SharedArrayBuffer / Atomics.waitAsync (fail closed)");
  }
  checkAnchors();
  const { lib } = await engine();
  conform(lib);
  log("    M12 seed " + SEED + ", layout ok");
  for (const [name, script, controls] of ROWS) {
    const why = await script("M12 " + name, lib);
    log("    M12 " + name + ": why='" + why + "'");
    if (why !== "") throw fail("M12 " + name + ": " + why);
    for (const [id, want] of Object.entries(controls)) {
      const got = await script("M12 " + name + ", control " + id, (await engine(id)).lib), bad = controlWhy(got, want);
      log("      control " + id + ": '" + got + "'");
      if (bad !== "") throw fail("M12 " + name + ", control " + id + ": " + bad);
    }
  }
}

runAlone(import.meta, "M12", m12Tier);
