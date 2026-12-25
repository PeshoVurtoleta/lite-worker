// test/torture/mq-race.mjs -- M11, mpmc() under a race: many claims at once, and main's
// take-back against the claims. Worker.js by its text, real threads through mq-lib.mjs.
//
// `npm run torture` does not run this tier yet. By hand: node test/torture/mq-race.mjs
//
//   layout   the mirror that every seed and every probe stands on, against real queues.
//   L6       main pushes to 4 threads, capacity 4, 30,000 jobs from each of 3 ring starts:
//            0, 2^29 - 15,000 (the sign bit of the 30-bit comparison) and 2^30 - 15,000
//            (positions and seqs wrap). Each job ran exactly once, is settled once, no
//            duplicate, no wrong payload, nothing pending or held. DEQ and ENQ end exactly
//            30,000 positions further, so the point was crossed. Floors: every worker ran
//            jobs, push() was FULL at least once.
//   fire     20,000 jobs, capacity 8, inflight 2, 4 threads claim while main recovers again
//            and again: a fifth member that holds no job is terminated and joined again.
//            None missing, none settled twice, and no more extra executions than
//            `reissued` (a job whose claim was not written down yet may run twice). Floors:
//            100 recoveries, and 20 that began with an unclaimed job in the ring.
//   script   one order each, 8 rounds: member 0 is held right after its look at the cell,
//            before its claim, and member 1 takes the job; and main's seal() is stopped at
//            the same step while member 0 takes the job. 1 execution each time.
//
// Controls, edits of Worker.js (mq-lib.mjs ANCHORS), each with its exact reason:
//   claimLoadStore   the worker claims by load + store: ran 2 times in 8 of 8 rounds;
//   sealLoadStore    main takes back by load + store: the same. The rule of `fire` (no more
//                    extra executions than `reissued`) fails on both too: 8, and 0 re-issued;
//   compareInt32     the worker's comparison without the 30-bit wrap: all is well from 0 and
//                    from 2^29 - 200, and from 2^30 - 200 it stands still at DEQ 2^30 - 1;
//   payloadShift     onJob gets the next slot: every result is wrong;
//   runsTwice        onJob is called twice per job: every job ran 2 times, while settle()
//                    alone shows only duplicates.
// And of the crew itself: a thread that leaves, and one whose engine throws, end the run.
//
// Pins, which no control reaches: dupes 0 where every job ran once, DEQ / ENQ at the end,
// the four floors, the generation after `fire`. Reasons of the oracle that only controls of
// M12 and M13 reach: a job settled twice, a job missing.
//
// What it cannot see:
//   - a claim race that this host's timing never makes: L6 is a soak, and an engine with
//     a rare race may pass it. The scripted orders are the proof for the two CAS on DEQ;
//   - a race between two producers: main is the only one, its CAS on ENQ cannot fail;
//   - a seq that is stored without the wrap: the 30-bit comparison takes it all the same (unit tests);
//   - a recovery that issues jobs again which it could have taken back: `fire` allows it (M12, `taken back`);
//   - weak memory orders that this processor and this engine do not show;
//   - in `fire`, a worker that dies: its member that goes holds no job (M13 has the deaths),
//     and it is in process, so nothing of its own races with the recovery;
//   - EPOCH and the ticket near their limits (the unit tests have EPOCH, M12 the ticket);
//   - main's comparison without the wrap: main would spin on a cell for ever, and no timer
//     of its own thread could end that.

import {
  SEED, log, fail, controlWhy, engine, checkAnchors, conform, withCrew, whyOnce, whySettled, runAlone, C, POS,
} from "./mq-lib.mjs";

const L6 = Object.freeze({ JOBS: 30000, CAP: 4, MEMBERS: 4, STARTS: Object.freeze([0, 2 ** 29 - 15000, 2 ** 30 - 15000]) });
const FIRE = Object.freeze({ JOBS: 20000, CAP: 8, MEMBERS: 4, INFLIGHT: 2, GAP: 40, RECOVERIES: 100, UNCLAIMED: 20 });
const CTRL = Object.freeze({ JOBS: 400, MEMBERS: 2 });
const ROUNDS = 8;

const line = (t) => "jobs=" + t.jobs + " results=" + t.results + " missing=" + t.missing + " extra runs=" + t.extra + " dupes=" + t.dupes +
  " wrong=" + t.wrong + "/" + t.wrongReads + " pending=" + t.pending + " held=" + t.held + " reissued=" + t.reissued + " FULL=" + t.full;

function control(id, got, want) {
  const why = controlWhy(got, want);
  log("    M11 control " + id + ": '" + got + "'");
  if (why !== "") throw fail("M11 control " + id + ": " + why);
}

// ---------------------------------------------------------------------------
// L6: a soak from one ring start.
// ---------------------------------------------------------------------------
/** { t, stood, runs, ring }: the counts, what flow() said, the executions per member, the ring at the end. */
function soak(what, lib, start, { jobs, members, mode = "mixed" }) {
  return withCrew(what, { lib, members, capacity: L6.CAP, jobs, mode }, async (crew) => {
    await crew.rest();
    crew.seed(start);
    const stood = await crew.flow({ jobs });
    return { t: crew.tally(), stood, runs: crew.threads.map((x) => x.ctl[C.RUNS]), ring: crew.ring() };
  });
}

function soakWhy({ t, stood, runs, ring }, start, jobs) {
  const why = whyOnce(t, stood);
  if (why !== "") return why;
  const end = (start + jobs) & POS;
  if (t.jobs !== jobs || ring.deq !== end || ring.enq !== end) return "DEQ " + ring.deq + ", ENQ " + ring.enq + " after " + t.jobs + " jobs, not " + end;
  if (runs.some((n) => n === 0)) return "a worker ran no job (" + runs.join(", ") + ")";
  return t.full === 0 ? "push() was never FULL" : "";
}

async function l6(lib) {
  for (const start of L6.STARTS) {
    const o = await soak("M11 L6 from " + start, lib, start, { jobs: L6.JOBS, members: L6.MEMBERS }), why = soakWhy(o, start, L6.JOBS);
    log("    M11 L6 from " + start + ": " + line(o.t) + " runs=" + o.runs.join("+") + " DEQ=" + o.ring.deq + " why='" + why + "'");
    if (why !== "") throw fail("M11 L6 from " + start + ": " + why);
  }
}

async function l6Controls() {
  const { JOBS: jobs, MEMBERS: members } = CTRL;
  const run = async (id, start, mode) => soak("M11 control " + id, (await engine(id)).lib, start, { jobs, members, mode });

  for (const start of [0, 2 ** 29 - jobs / 2]) {
    const o = await run("compareInt32", start), why = soakWhy(o, start, jobs);
    if (why !== "") throw fail("M11 control compareInt32 from " + start + ": '" + why + "', where the comparison does not matter");
  }
  const far = 2 ** 30 - jobs / 2, o = await run("compareInt32", far);
  control("compareInt32 from " + far, soakWhy(o, far, jobs), "stands still: 4 unclaimed at DEQ 1073741823, 4 pending, 0 held, everybody at rest");

  control("payloadShift", soakWhy(await run("payloadShift", 0), 0, jobs), jobs + " of " + jobs + " results with a wrong payload");

  const two = await run("runsTwice", 0, "finish");
  control("runsTwice", soakWhy(two, 0, jobs), "job 0 ran 2 times");
  if (two.t.extra !== jobs || two.t.missing !== 0) throw fail("M11 control runsTwice: " + two.t.extra + " extra runs of " + jobs + ", missing " + two.t.missing);
}

// ---------------------------------------------------------------------------
// Main takes back while four workers claim.
// ---------------------------------------------------------------------------
async function fire(lib) {
  const { JOBS: jobs, CAP: capacity, MEMBERS: members, INFLIGHT: inflight, GAP } = FIRE;
  const o = await withCrew("M11 fire", { lib, members, capacity, inflight, jobs, mode: "mixed" }, async (crew) => {
    const fifth = crew.idle();
    let recoveries = 0, unclaimed = 0, last = 0;
    fifth.up();
    // Right after flow() has filled the queue: the workers it woke are on their way to the ring.
    const stood = await crew.flow({ jobs, each: () => {
      if (crew.done - last < GAP || crew.q.pending === 0 || crew.q.workers !== members + 1) return;
      last = crew.done;
      while (crew.next < jobs && crew.push() === 0);
      if (crew.ring().jobs.length > 0) unclaimed++;
      fifth.down(); recoveries++;
      fifth.up();
    } });
    return { t: crew.tally(), stood, recoveries, unclaimed, gen: crew.ring().gen };
  });
  let why = whySettled(o.t, o.stood);
  if (why === "" && o.recoveries < FIRE.RECOVERIES) why = "only " + o.recoveries + " recoveries";
  if (why === "" && o.unclaimed < FIRE.UNCLAIMED) why = "only " + o.unclaimed + " recoveries with an unclaimed job";
  if (why === "" && o.gen !== o.recoveries + 1) why = "generation " + o.gen + " after " + o.recoveries + " recoveries";
  log("    M11 fire: " + line(o.t) + " recoveries=" + o.recoveries + " with unclaimed=" + o.unclaimed + " why='" + why + "'");
  if (why !== "") throw fail("M11 fire: " + why);
}

// ---------------------------------------------------------------------------
// The two scripted orders.
// ---------------------------------------------------------------------------
/** Two workers, one job: member 0 has seen the job in its cell and is held there; member 1 takes it. */
const twoClaims = (what, lib) => withCrew(what, { lib, members: 2, watch: false, jobs: ROUNDS }, async (crew) => {
  for (let j = 0; j < ROUNDS; j++) {
    if (crew.push() !== 0) throw fail("push() of job " + j + " was refused");
    crew.arm(0, { on: "cell.load", when: "after", do: "pause" });
    crew.post(0, "drain", 1);
    await crew.paused(0);
    if (await crew.cmd(1, "drain", 1) !== 1) throw fail("member 1 did not get job " + j);
    crew.go(0);
    await crew.rest();
    crew.drain();
  }
  return crew.tally();
});

/** Main's seal() has seen the job in its cell; before its claim, member 0 takes the job. Then member 1 looks. */
const takeBack = (what, lib) => withCrew(what, { lib, members: 2, watch: false, jobs: ROUNDS }, async (crew) => {
  const fifth = crew.idle();
  for (let j = 0; j < ROUNDS; j++) {
    fifth.up();
    await crew.until(() => crew.q.workers === 3, "the fifth member is attached");
    if (crew.push() !== 0) throw fail("push() of job " + j + " was refused");
    crew.arm(0, { on: "deq.cas", do: "pause" });
    crew.post(0, "drain", 1);
    await crew.paused(0);
    crew.inside({ on: "cell.load", when: "after" }, () => {
      crew.arm(0, { on: "owner.take", when: "after", do: "pause" });
      crew.go(0);
      crew.pausedNow(0);
    }, () => fifth.down());
    crew.go(0);
    await crew.cmd(1, "drain", 1);
    await crew.rest();
    crew.drain();
  }
  return crew.tally();
});

async function scripts(lib) {
  for (const [what, script, id] of [["two claims", twoClaims, "claimLoadStore"], ["claim against take-back", takeBack, "sealLoadStore"]]) {
    const t = await script("M11 " + what, lib), why = whyOnce(t) || (t.reissued !== 0 ? "reissued " + t.reissued : "");
    log("    M11 " + what + ": " + line(t) + " why='" + why + "'");
    if (why !== "") throw fail("M11 " + what + ": " + why);
    const bad = await script("M11 control " + id, (await engine(id)).lib);
    control(id, whyOnce(bad), "job 0 ran 2 times");
    if (bad.extra !== ROUNDS) throw fail("M11 control " + id + ": ran 2 times in " + bad.extra + " of " + ROUNDS + " rounds");
    // The rule of `fire`, which lets a re-issued job run twice, must see it too.
    control(id + " by the rule of fire", whySettled(bad), ROUNDS + " extra executions, 0 re-issued");
  }
}

// ---------------------------------------------------------------------------
// The crew: a thread that ends or throws must end the run.
// ---------------------------------------------------------------------------
async function crewControls(lib) {
  const thrown = async (p) => { try { await p; } catch (e) { return e.message; } return ""; };
  control("a thread leaves", await thrown(withCrew("M11", { lib }, async (crew) => {
    crew.post(0, "close");
    await crew.flow({ jobs: 1000, more: () => true });
  })), "M11: flow: member 0: exited early (code 0)");
  const { lib: broken } = await engine([["if (n === inflight) return 3;", "throw new Error(\"thrown in a pass\");"]]);
  control("the engine throws", await thrown(withCrew("M11", { lib: broken, watch: false }, async (crew) => {
    crew.post(0, "watch");
    await crew.flow({ jobs: 1000, more: () => true });
  })), "M11: flow: member 0: error: thrown in a pass");
}

export async function m11Tier() {
  if (typeof SharedArrayBuffer === "undefined" || typeof Atomics === "undefined" || typeof Atomics.waitAsync !== "function") {
    throw fail("M11: no SharedArrayBuffer / Atomics.waitAsync (fail closed)");
  }
  checkAnchors();
  const { lib } = await engine();
  conform(lib);
  log("    M11 seed " + SEED + ", layout ok");
  await crewControls(lib);
  await scripts(lib);
  await l6(lib);
  await l6Controls();
  await fire(lib);
}

runAlone(import.meta, "M11", m11Tier);
