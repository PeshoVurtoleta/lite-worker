// test/torture/mq-script.mjs -- M12, mpmc() in scripted orders: one interleaving per row, on
// real threads (mq-lib.mjs). A soak like M11 meets these orders by luck or never; here a
// thread is held, or ends, at one exact step of the engine.
//
// Alone: node test/torture/mq-script.mjs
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
//   busy sleeper   two workers sleep, and the thread of the first one stands still at its wake. A push() has to
//                  reach the other one all the same: the job runs there meanwhile.
//                    wakeOne            the other worker sleeps beside the job
//   unwatched      the first sleeper has stopped watching: its wait is still there, but it takes no job.
//                    wakeOne            the other worker sleeps beside the job
//   delivered again  a worker has a job to deliver again, and that handler keeps its thread. The next job runs on the
//                  other worker meanwhile.
//                    wakeOne            the other worker sleeps beside the job for as long as the handler runs
//   look, push     a worker has looked at the ring for the last time and does not wait yet: main pushes.
//                    waitersAfterLook   it sleeps beside the job
//                    putNoBump          the same: EPOCH has to move, a notify alone finds nobody
//   sleep, publish  a worker falls asleep right before main publishes.
//                    mainLooksFirst     it sleeps beside the job
//   sleep, bump    a worker falls asleep behind the publish and main's look at WAITERS, right before the bump.
//                    putNotifyFirst     it sleeps beside the job
//   sealed sleep   three workers sleep, the thread of the first one stands still at its wake. Main seals the memory, by
//                  a recovery and by dispose(). Nobody may be left asleep on the old memory.
//                    sealWakesOne       2 sleepers are left, for ever
//
// Pins that no control reaches: the order in the ring after two deaths, the value of every
// ticket, the late mark in the old memory.
//
// The orders of one push() and one worker that falls asleep are the three rows "look, push", "sleep, publish" and
// "sleep, bump": it comes to its wait behind the bump, before the publish, or between the two. Every sleeper is woken, so none of
// them depends on what another worker does with its wake, and there is no row for more than one that falls asleep.
//
// What it cannot see:
//   - any order that is not written here: one order per row is no search (M11 is a soak);
//   - a step between two plain writes, and weak memory orders (mq-entry.mjs);
//   - for `sealed table`: no reader of the old OWNER words is left, so a write there harms
//     nobody today. The row holds the rule, not a harm;
//   - a bump that is no CAS, or a notify that goes out only when the CAS won: only main moves EPOCH, so there is no
//     order in which it matters. Engines with these pass, and nothing here holds the CAS;
//   - how long a pass keeps its thread; and in seal() a STATE stored behind the bump, or no bump at all: engines with
//     these faults pass all rows. The unit tests have them;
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
/** What the members still run is finished; then the counts. */
async function finishAll(crew) {
  for (const s of await crew.rest()) if (s !== null) for (const t of s.open) await crew.cmd(s.member, "finish", t);
  await crew.rest();
  crew.drain();
  return whyOnce(crew.tally());
}

/** The first sleeper is held at its wake: its thread is busy, as with work of its own. */
const busySleeper = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  await sleepers(crew, [0, 1]);
  crew.arm(0, { on: "waiters.sub", do: "pause" });
  pushed(crew);
  await crew.paused(0);
  const why = crew.besideWhy(await crew.rest()) || differs("executions, member while member 0 is held", [crew.runsOf(0), crew.ranBy(0)], [1, 2]);
  need(crew.isHeld(0), "member 0 is held all the while");
  crew.go(0);
  return why || await finishAll(crew);
});

/** The first sleeper has stopped watching: it wakes, and looks at nothing. */
const unwatched = (what, lib) => withCrew(what, { lib, members: 2, jobs: 1, watch: false }, async (crew) => {
  await sleepers(crew, [0, 1]);
  await crew.cmd(0, "unwatch");
  need(crew.ring().waiters === 2, "the wait of member 0 is still there");
  pushed(crew);
  return crew.besideWhy(await crew.rest()) || differs("member of job 0", crew.ranBy(0), 2) || await finishAll(crew);
});

/** Member 0 takes a job by hand while main is between its publish and its wake, and the handler throws. Then the next job. */
const deliveredAgain = (what, lib) => withCrew(what, { lib, members: 2, jobs: 2, watch: false }, async (crew) => {
  await sleepers(crew, [1, 0]);
  let end = null;
  crew.inside({ on: "cell.store", when: "after" }, () => {
    // A command that fails inside the job: the handler throws, the job is to be delivered again. The next command holds
    // the thread, with two waits outstanding: the engine's, and its own, which calls watch().
    crew.arm(0, { on: "job.run", when: "after", do: "read", arg: 0x3fffffff });
    crew.arm(0, { on: "cmd.step", do: "pause", slot: 1 });
    end = crew.cmd(0, "drain", 1).then(() => "nothing", (x) => x.message);
    crew.post(0, "watchOn");
    crew.pausedNow(0);
  }, () => pushed(crew));
  const threw = await end;
  need(threw.endsWith("has no open job with ticket 1073741823"), "the handler of job 0 throws (" + threw + ")");
  await crew.rest();
  need(crew.isHeld(0) && crew.ring().waiters === 2 && crew.ring().jobs.length === 0, "member 1 has looked and sleeps again, member 0 is held");
  crew.wakeWatch(0);
  pushed(crew);
  crew.arm(0, { on: "job.run", when: "after", do: "pause" });
  crew.go(0);
  await crew.paused(0);                                  // in whatever order its waits end, job 0 comes first
  need(crew.runsOf(0) === 2 && crew.ranBy(0) === 1, "job 0 runs again on member 0");
  const why = crew.besideWhy(await crew.rest());
  need(crew.isHeld(0), "the handler still runs");
  crew.go(0);
  await crew.rest();
  crew.drain();
  return why || differs("executions, member of job 1, settled, dupes, held", [crew.runsOf(0), crew.runsOf(1), crew.ranBy(1), crew.done, crew.q.dupes, crew.q.held], [2, 1, 2, 2, 0, 0]);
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

/** Main has published and seen the worker in WAITERS; the worker falls asleep; main bumps and notifies. */
const sleepThenBump = (what, lib) => withCrew(what, { lib, members: 1, jobs: 1, watch: false }, async (crew) => {
  crew.arm(0, { on: "epoch.wait", do: "pause" });
  crew.post(0, "watch");
  await crew.paused(0);
  let at = null;
  crew.inside({ on: "epoch.load", when: "after" }, () => {
    crew.arm(0, { on: "epoch.wait", when: "after", do: "pause" });
    crew.go(0);
    crew.pausedNow(0);
    at = crew.ring();
  }, () => pushed(crew));
  need(at.epoch === 0 && at.waiters === 1 && at.jobs.length === 1, "it waits on the old value, the job is in the ring");
  crew.go(0);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

const sealedSleep = (how) => (what, lib) => withCrew(what, { lib, members: 3, jobs: 1, watch: false }, async (crew) => {
  const idle = await joinIdle(crew);
  await sleepers(crew, [0, 1, 2]);
  crew.arm(0, { on: "waiters.sub", do: "pause" });
  if (how === "dispose") crew.q.dispose(); else idle.down();
  need(crew.ring(1).state === 1, "the memory is sealed");
  await crew.paused(0);
  await crew.rest();
  const left = Atomics.notify(crew.mem(1), R.EPOCH);
  if (left !== 0) return left + " sleepers left on the sealed memory";
  need(crew.isHeld(0), "member 0 is held all the while");
  crew.go(0);
  const s = await crew.rest(), old = crew.ring(1).waiters;
  if (how === "dispose") return differs("attached, WAITERS", [s.map((x) => x.attached), old], [[false, false, false], 0]);
  const at = differs("WAITERS old, new", [old, crew.ring(2).waiters], [0, 3]);
  if (at !== "") return at;
  pushed(crew);
  return crew.besideWhy(await crew.rest()) || await finishAll(crew);
});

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
  ["busy sleeper", busySleeper, { wakeOne: "member 1 sleeps beside the job" }],
  ["unwatched", unwatched, { wakeOne: "member 1 sleeps beside the job" }],
  ["delivered again", deliveredAgain, { wakeOne: "member 1 sleeps beside the job" }],
  ["look, push", lookThenPush, { waitersAfterLook: "member 0 sleeps beside the job", putNoBump: "member 0 sleeps beside the job" }],
  ["sleep, publish", sleepThenPublish, { mainLooksFirst: "member 0 sleeps beside the job" }],
  ["sleep, bump", sleepThenBump, { putNotifyFirst: "member 0 sleeps beside the job" }],
  ["sealed sleep, recovery", sealedSleep("recovery"), { sealWakesOne: "2 sleepers left on the sealed memory" }],
  ["sealed sleep, dispose()", sealedSleep("dispose"), { sealWakesOne: "2 sleepers left on the sealed memory" }],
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
