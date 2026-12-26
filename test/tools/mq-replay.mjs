// test/tools/mq-replay.mjs -- walks the model of mpmc() without shared memory and the text of Worker.js side by side.
//
//   node test/tools/mq-replay.mjs                      the table: the engine as it is, the floors, the broken ones
//                                --seed N              walks other than the pinned ones (the broken ones keep theirs)
//                                --walks N             so many of them; the floors hold only from the default number on
//                                --control <name>      one broken engine or model alone; with --seed and --walks, those walks
//                                --engine <file>       another text of Worker.js
//                                --trace               print the steps of every walk (for --walks 1)
// Exit 0: all as pinned. 1: a walk differs, a floor is not reached, a broken one is not red by the clause pinned for it, or
// a text has changed where this file cuts it ("source drifted: ..."). 2: usage.
// `npm run model` starts it after the two models. No test does. It writes no file.
// Walk n of seed S is walk 0 of seed S + n. So take seeds that lie further apart than the number of walks.
//
// WHAT IT IS. mq-model-fallback.mjs proves things about a model. This ties that model to the engine. A walk takes a random
// preset and random steps of the model, up to 90. For each step the real ends in Worker.js get the call or the message that
// the step stands for. Then the messages that are under way, and what can be seen of both, must agree: see CLAUSES. The
// model is the text of mq-model-fallback.mjs beside this file, the worker's end is made from its own text as in a worker.
// Everything runs in one thread, on buses that hold each message until a step delivers it.
//
// WHAT IT DOES NOT SHOW. Random walks, not all of them: 0 differ means that these walks found no difference. It asks whether
// the two agree, not whether they are right; the verdicts are the model's. What the model leaves out is not here either (see
// WHERE IT DIFFERS FROM THE ENGINE in that file): FULL, tickets that come round, the stack limit, dispose() of main, a join()
// that fails, `no`, `end`, options that do not match, two queues. A slot is never used twice: 4 slots, 3 jobs at most. And:
//   - Mode "shared" (test/torture/mq-orders.mjs), real threads, real postMessage() and its cost, code of the user that runs
//     inside a post(). A message is copied when it is posted, as a worker would get it.
//   - onJob returns true or throws, and done() comes later. It never returns undefined, never calls into the engine, and never
//     throws after its result went out.
//   - What drain() and watch() return, and the counters dupes, reissued and held.
//   - A worker's own memory once its thread is over. What main posts to it is still compared.
//   - Several post() calls that throw in one step: up to six in a row at a worker's end, where no job can start between
//     them. With a job in the box and a free place only one throws, and at main never more than one in a step.
//   - A second give-up of one end in a walk: it needs ten posts that throw, and a walk has at most MOST_FAILS = 8.
//   - The posts of hello and join() never throw. That of `left` does only in walks with no new end behind it: the model has
//     no main that sees two ends in one thread.
//   - A post() of done that throws: the engine tries again by itself only if its last pass found no free place. Both are
//     allowed here, so a retry that is lost after done() is not seen. After a message, a watch() or a throw of onJob it must try again: clause `again`.
//   - "Main tries again at its next call" is done by a message from an end that main does not know. push(), join() and a
//     terminate() try again too, and are walked only as the steps that they are.
//   - The workers join in the order of their numbers, and only the kinds and orders in KINDS are drawn.
//   - That each side compares the worker id in a message with its own. In the order of a real channel a wrong one never comes.
//   - Two calls of a user in one task: after each step the microtasks run out, so nothing ever comes between a call and the pass
//     it queued.
//   - push() is always given offset 0 and a length.
//   - watch() of an end that watches already.
//   - What main makes of a done for more than one place: 6 in the pinned walks, and none of them shows it.
//   - What stays in memory: members of ends that left, listeners of a terminated handle.
//   - A step that the engine allows and the model does not offer is not tried.
//   - The step "never drains again" is a thing that a user does not do, so it is not walked.

import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

const SEED = 20261226, WALKS = 50000;
const CONTROL_WALKS = 5000;                 // a broken one must be red within so many
const MOST_STEPS = 90;                      // of a walk
const IDLE_STEPS = 6;                       // a walk ends after so many steps in a row with nothing to choose but drain()
const SHOWN = 3;                            // walks that differ and are printed, then it stops
const TICKS = 8;                            // microtasks after a step: the passes one behind the other, and some to spare
const MOST_FAILS = 8;                       // post() calls that throw, in a walk that has any

const MODEL = "mq-model-fallback.mjs", ENGINE = "Worker.js";

// What is compared after each step. On one side always the model, or a value that this file made up before the engine saw it.
// On the other what the engine did: a message it posted, a value it returned, a call of onJob, an error that came out.
const CLAUSES = {
  up: "the messages from an end that main has not got yet",
  down: "the messages to an end that it has not got yet",
  id: "the worker id in each message: a new one for each end, and the one main gave it",
  runs: "which jobs onJob was called for in this step, by which worker, in which order, in the call or in a pass",
  payload: "what onJob finds in its view: what was pushed under that ticket",
  watching: "`watching` of the end",
  attached: "`attached` of the end",
  pending: "`pending` of the queue: jobs pushed and not settled",
  workers: "`workers` of the queue: ends that were posted an id",
  push: "what push() returns: 0, there is always a free slot",
  settle: "what settle() returns: true once for each job",
  givenUp: "the tickets that takeExhausted() returns",
  again: "after a post() that threw in a pass, the end tries again by itself, and gives up at the fourth pass in a row",
  call: "the error that comes out of a call: that of post(), that of onJob, or none",
  pass: "the errors that come out of passes: one for each throw of onJob in a pass, one for each pass that gives up, and no other",
  step: "each step of the model has exactly one counterpart here",
  model: "the model finds no fault of its own on the way",
};

// Broken on purpose: each must be red, and by the clause named here. { file, old, now } changes a text, variant is one of the
// model's own. A model that is broken must be seen too, or the tool compares the model with itself.
const CONTROLS = {
  noStop: { clause: "up", what: "unwatch() and a throw do not say stop", file: ENGINE,
    old: 'ctx.post("lw:mq:stop", { id: id, k: k, w: wid }); asked = false;', now: "asked = false;" },
  doneTwice: { clause: "up", what: "a done is said twice when a job still waits in the box", file: ENGINE,
    old: "freed -= n;", now: 'freed -= n; if (n === 1 && box.length === 1) ctx.post("lw:mq:done", { id: id, k: k, w: wid, n: 1 });' },
  wantLost: { clause: "up", what: "a drain() whose want threw is taken to have asked", file: ENGINE,
    old: "if (!asked) wanting = false; throw x;", now: "throw x;" },
  lastJoined: { clause: "down", what: "among equals the end that joined last gets the job", file: ENGINE,
    old: "m.out >= to.out", now: "m.out > to.out" },
  keepPlace: { clause: "down", what: "a job whose post() threw keeps the place counted for it", file: ENGINE,
    old: "if (sent && to.out > 0) to.out--;", now: "" },
  leftCounts: { clause: "givenUp", what: "a leave counts against maxReissues", file: ENGINE,
    old: '      forget(m, false);\n      if (type === "left")', now: '      forget(m, true);\n      if (type === "left")' },
  idOfEnd: { clause: "id", what: "main gives the number of the end as its worker id", file: ENGINE,
    old: "ks[i] = { k: d.k, w: w, on: 0, want: false, n: 0, out: 0, end: 0 };", now: "ks[i] = { k: d.k, w: d.k, on: 0, want: false, n: 0, out: 0, end: 0 };" },
  doneWrongId: { clause: "id", what: "done carries the number of the end for the worker id", file: ENGINE,
    old: 'ctx.post("lw:mq:done", { id: id, k: k, w: wid, n: n });', now: 'ctx.post("lw:mq:done", { id: id, k: k, w: k, n: n });' },
  newestFirst: { clause: "runs", what: "the job that came last starts first", file: ENGINE,
    old: "var d = box.shift();", now: "var d = box.pop();" },
  inMessage: { clause: "runs", what: "a job runs inside the message that brings it", file: ENGINE,
    old: "try { flush(); } catch (x) { /* that pass tries again */ }", now: "try { flush(); } catch (x) { } if (watching && nheld === 0) pass();" },
  firstPayload: { clause: "payload", what: "each job is posted with the payload of slot 0", file: ENGINE,
    old: "p[k] = body[o + k];", now: "p[k] = body[P0 + k];" },
  stillWatching: { clause: "watching", what: "unwatch() leaves `watching` as it was", file: ENGINE,
    old: "unwatch: function () { watching = false; pay(); },", now: "unwatch: function () { pay(); }," },
  stillAttached: { clause: "attached", what: "an end that left goes on as attached", file: ENGINE,
    old: "    i32 = null; pv = null;\n    box = []; back = null; wanting = false;", now: "    pv = null;\n    box = []; back = null; wanting = false;" },
  stillPending: { clause: "pending", what: "settle() does not count the job off", file: ENGINE,
    old: "at[s] = 0; cur[s] = -1; count--;", now: "at[s] = 0; cur[s] = -1;" },
  countedEarly: { clause: "workers", what: "an end counts before its id was posted", file: ENGINE,
    old: "if (m.on !== 0 && m.w !== 0 && !e.gone) n++;", now: "if (m.w !== 0 && !e.gone) n++;" },
  twoSlots: { clause: "push", what: "a push() takes two slots", file: ENGINE,
    old: "first = (first + 1) & low; npool--;", now: "first = (first + 1) & low; npool -= 2;" },
  settledTwice: { clause: "settle", what: "settle() takes the second result too", file: ENGINE,
    old: "if (cur[s] !== t || t < 0) { dupes++; return false; }", now: "if (cur[s] !== t || t < 0) { dupes++; return true; }" },
  givenSilent: { clause: "givenUp", what: "a job that is given up is not reported", file: ENGINE,
    old: "some = true; continue;", now: "continue;" },
  idNoRetry: { clause: "again", what: "no pass is queued when the id comes", file: ENGINE,
    old: '      queue();\n      // i32 only says "attached" now.', now: '      // i32 only says "attached" now.' },
  throwNoRetry: { clause: "again", what: "no pass is queued when a post() throws after onJob threw", file: ENGINE,
    old: "catch (x) { queue(); }", now: "catch (x) { }" },
  passNoRetry: { clause: "again", what: "a pass whose post() threw is not made again", file: ENGINE,
    old: "        queue();\n      }\n      while (watching", now: "      }\n      while (watching" },
  noLimit: { clause: "up", what: "a pass whose post() threw is made again for ever", file: ENGINE,
    old: "if (++tries === 4) {", now: "if (++tries < 0) {" },
  neverSetBack: { clause: "again", what: "the count of the passes that failed is never set back", file: ENGINE,
    old: "else flush(); tries = 0; }", now: "else flush(); }" },
  gaveUpSilent: { clause: "pass", what: "the error of the fourth pass is kept", file: ENGINE,
    old: "watching = false; wanting = false; throw x; }\n        queue();", now: "watching = false; wanting = false; return; }\n        queue();" },
  gaveUpWatches: { clause: "watching", what: "the fourth pass throws its error elsewhere, and the end goes on watching", file: ENGINE,
    old: "watching = false; wanting = false; throw x; }\n        queue();", now: "wanting = false; now.then(function () { throw x; }); return; }\n        queue();" },
  gaveUpWants: { clause: "up", what: "an end that has given up does not say stop", file: ENGINE,
    old: "watching = false; wanting = false; throw x; }\n        queue();", now: "watching = false; throw x; }\n        queue();" },
  unwatchSilent: { clause: "call", what: "unwatch() keeps the error of post() to itself", file: ENGINE,
    old: "if (xfer) { wanting = false; flush(); return; }", now: "if (xfer) { wanting = false; try { flush(); } catch (x) { } return; }" },
  doneThrows: { clause: "call", what: "done() throws though nothing is wrong", file: ENGINE,
    old: "      if (xfer) flush();\n    },",
    now: "      if (xfer) { flush(); if (ticket >= 0 && nheld === 0) throw new Error('not due'); }\n    }," },
  passSilent: { clause: "pass", what: "the error of onJob does not leave the pass", file: ENGINE,
    old: "if (!turning) pass();", now: "try { if (!turning) pass(); } catch (x) { }" },
  modelTries: { clause: "again", what: "the model gives up one pass too early", file: MODEL,
    old: "const TRIES = 4;", now: "const TRIES = 3;" },
  modelPlace: { clause: "down", what: "the model: a job that comes back does not free its place", file: MODEL, variant: "backKeepsPlace" },
  modelTwice: { clause: "model", what: "the model: settle() takes the second result too", file: MODEL, variant: "noDedupe" },
  modelWord: { clause: "step", what: "the model calls a step by another name", file: MODEL,
    old: "`${name} unwatch()`", now: "`${name} stops`" },
};

// The least that the pinned walks must have done, about half of what they do. All but `step ...` and `never drains again ...`
// is counted where the engine did it: in a post() that it called, in onJob, or from what a call returned. "step ...": how often
// this file made the call or gave the message.
const FLOORS = {
  "step push": 50000, "step nextCall": 12800, "step heardGivenUp": 3300, "step settle": 37000, "step mainGets": 200000,
  "step terminate": 10000, "step terminateLost": 1400, "step ends": 10000, "step hearsEnd": 10000, "step getsId": 56000,
  "step getsJob": 50000, "step saysAgain": 4100, "step drain": 170000, "step drain1": 1500, "step result": 39000, "step done": 38000,
  "step unwatch": 16000, "step watch": 11000, "step dispose": 18000, "step newEnd": 9900, "step starts": 33000, "step throws": 9000,
  "main posts join": 49000, "main posts gen": 58000, "main posts job": 53000,
  "end posts hello": 68000, "end posts want": 63000, "end posts stop": 22000, "end posts done": 36000, "end posts left": 18000,
  "end posts back": 4400,
  "new ends": 9900,
  "jobs run by w": 28000, "jobs run in a pass": 40000, "jobs run by h": 9100, "jobs run by x": 12000,
  "jobs run in a drain() by h": 9100, "jobs run in a drain() by x": 680,
  "onJob throws in a pass": 7400, "onJob throws in a drain()": 1600,
  "post() throws, main": 22000, "post() throws, end": 30000,
  "ends try again by themselves": 9000, "passes that fail": 10000, "passes that give up": 1200,
  deaths: 22000,
  "jobs given up": 3400,
  "settle() says true": 38000, "settle() says false": 2200,
  "never drains again, not taken": 460000,
};

// --- the two texts, opened up --------------------------------------------------
// Each anchor must be there exactly once. Without `now` it is only a name that the text put in by another anchor uses.
const ANCHORS = [
  { file: MODEL, name: "the call of main()", old: "process.exitCode = main(process.argv.slice(2));", now: "export { explore, PRESETS, VARIANTS, WORD, RUNS, THREW };" },
  // The steps are listed, not walked.
  { file: MODEL, name: "step()", old: "  function step(name, change, harm = false) {",
    now: "  let offered = [];\n  function step(name, change) { offered.push({ name, change }); }\n  function walkedStep(name, change, harm = false) {" },
  // A job can be with two ends of one thread.
  { file: MODEL, name: "the step of done()", old: "`${name} is done with job ${p.job}`", now: "`${name} is done with job ${p.job} of end ${p.end}`" },
  // explore() returns its parts and walks nothing.
  { file: MODEL, name: "the row of explore()", old: '  const row = { verdict: "PASS", kind: "", text: "", trace: [] };', now: `  return {
    newState,
    steps(at) {
      s = at; offered = [];
      stepMain();
      for (let i = 0; i < s.workers.length; i++) stepWorker(i);
      return offered;
    },
    // The state after a step whose post number \`failing\` throws (-1: none), and how many post() calls it made.
    apply(at, change, failing) {
      const n = copy(at);
      posts = 0; refuse = failing;
      change(n);
      const equal = copy(n);
      normalize(equal);
      n.workers.forEach((w, i) => { w.again = equal.workers[i].again; });
      return { state: n, posts };
    },
  };
  const row = { verdict: "PASS", kind: "", text: "", trace: [] };` },
  { file: MODEL, name: "explore()", old: "\nfunction explore(presetName, variant) {" },
  { file: MODEL, name: "newState()", old: "  const newState = (ranks) => ({" },
  { file: MODEL, name: "copy()", old: "  const copy = (s) => ({" },
  { file: MODEL, name: "posts and refuse", old: "  let posts = 0, refuse = -1;" },
  { file: MODEL, name: "stepMain()", old: "  function stepMain() {" },
  { file: MODEL, name: "stepWorker()", old: "  function stepWorker(i) {" },
  { file: MODEL, name: "normalize()", old: "  function normalize(n) {" },
  { file: MODEL, name: "the state of the walk", old: "  let here = -1, s = null;" },
  { file: ENGINE, name: "mpmc()", old: "\nexport function mpmc(layout, options) {" },
  { file: ENGINE, name: "mpmcShape()", old: "\nfunction mpmcShape(layout, options, keys) {" },
  { file: ENGINE, name: "makeMpmcWorker()", old: "\nfunction makeMpmcWorker(ctx, layout, options, shape) {",
    now: "\nexport { makeMpmcWorker, mpmcShape };\nfunction makeMpmcWorker(ctx, layout, options, shape) {" },
];

const timesIn = (text, part) => text.split(part).length - 1;
// A line for each anchor that is not there exactly once, those of the broken ones included.
function drifted(texts) {
  const lines = [];
  const look = (file, name, part) => {
    const n = timesIn(texts[file], part);
    if (n !== 1) lines.push(`source drifted: ${name} (${file}), found ${n} times`);
  };
  for (const a of ANCHORS) look(a.file, a.name, a.old);
  for (const [name, c] of Object.entries(CONTROLS)) look(c.file, "control " + name, c.variant ? `\n  ${c.variant}: "` : c.old);
  return lines;
}
const load = (text) => import("data:text/javascript;base64," + Buffer.from(text).toString("base64"));
// The model and the engine, one of them broken if a control is given.
async function build(texts, control = null) {
  const now = { ...texts };
  if (control !== null && !control.variant) now[control.file] = now[control.file].replace(control.old, () => control.now);
  for (const a of ANCHORS) if (a.now !== undefined) now[a.file] = now[a.file].replace(a.old, () => a.now);
  const model = await load(now[MODEL]), lib = await load(now[ENGINE]);
  // As in a worker: from the text of the two functions alone.
  const alone = (fn) => new Function("return (" + fn.toString() + ");")();
  const shape = alone(lib.mpmcShape), makeEnd = alone(lib.makeMpmcWorker);
  return { model, variant: control?.variant ?? "", mpmc: lib.mpmc, makeEnd: (ctx, layout, options) => makeEnd(ctx, layout, options, shape) };
}

// --- the steps -------------------------------------------------------------------
// name: what the model calls it. does: the same with the engine. Then, where it is so:
//   end      it happens in the worker's end
//   user     it is a call of the user, who gets the error of a post()
//   queues   the engine has queued a pass by then, so after a post() that threw it tries again by itself
//   runs     onJob may be called
//   harm     not in the first steps of a walk, see drawHabits()
//   clause, answer: what the call must return, by the model: from the state before the step and the one after it
const has = (set, job) => (set >> job & 1) === 1;
const STEPS = {
  push: { name: /^main pushes job (?<job>\d)$/, does: (real, at) => real.push(at.job), clause: "push", answer: () => 0 },
  nextCall: { name: /^main tries again at its next call$/, does: (real) => { real.nextCall(); } },
  heardGivenUp: { name: /^the caller hears that job (?<job>\d) is given up, and settles it$/, does: (real, at) => real.settle(at.job),
    clause: "settle", answer: (was, is, job) => !has(was.told, job) && has(is.told, job) },
  settle: { name: /^main reads the result of job (?<job>\d) from W(?<w>\d)[whx]$/, does: (real, at) => real.settle(at.job),
    clause: "settle", answer: (was, is, job) => !has(was.told, job) && has(is.told, job) },
  mainGets: { name: /^main gets (hello|left|want|stop|done|back job \d) from W(?<w>\d)[whx]$/, does: (real, at) => { real.mainGets(at.w); } },
  terminate: { name: /^main terminates W(?<w>\d)[whx]$/, harm: true, does: (real, at) => { real.terminate(at.w); } },
  terminateLost: { name: /^main terminates W(?<w>\d)[whx], its results are lost$/, harm: true, does: (real, at) => { real.terminate(at.w); } },
  // The thread is gone: nothing calls its end any more. Main learns of it by the next one.
  ends: { name: /^W(?<w>\d)[whx] ends by itself$/, harm: true, does: () => {} },
  hearsEnd: { name: /^main hears that W(?<w>\d)[whx] has ended$/, does: (real, at) => { real.terminate(at.w); } },
  getsId: { name: /^W(?<w>\d)[whx] gets id \d$/, end: true, queues: true, does: (real, at) => { real.endGets(at.w); } },
  getsJob: { name: /^W(?<w>\d)[whx] gets job \d$/, end: true, queues: true, runs: true, does: (real, at) => { real.endGets(at.w); } },
  // The call that threw is made again. done() of a ticket that nobody holds posts what is owed.
  saysAgain: { name: /^W(?<w>\d)[whx] tries again to say what is unsaid$/, end: true, user: true, does: (real, at) => { real.end(at.w).done(-1); } },
  drain: { name: /^W(?<w>\d)[whx] drain\(\)$/, end: true, user: true, runs: true, does: (real, at) => { real.drain(at.w); } },
  drain1: { name: /^W(?<w>\d)[whx] drain\(1\)$/, end: true, user: true, runs: true, does: (real, at) => { real.drain(at.w, 1); } },
  // The results are messages of the user's own. The engine does not see them.
  result: { name: /^W(?<w>\d)[whx] sends the result of job \d$/, does: () => {} },
  done: { name: /^W(?<w>\d)[whx] is done with job (?<job>\d) of end (?<end>\d)$/, end: true, user: true, does: (real, at) => { real.done(at.w, at.job, at.end); } },
  unwatch: { name: /^W(?<w>\d)[whx] unwatch\(\)$/, harm: true, end: true, user: true, does: (real, at) => { real.end(at.w).unwatch(); } },
  watch: { name: /^W(?<w>\d)[whx] watch\(\)$/, end: true, user: true, queues: true, runs: true, does: (real, at) => { real.end(at.w).watch(); } },
  dispose: { name: /^W(?<w>\d)[whx] dispose\(\)$/, harm: true, end: true, user: true, does: (real, at) => { real.end(at.w).dispose(); } },
  newEnd: { name: /^W(?<w>\d)[whx] makes a new end$/, end: true, user: true, does: (real, at) => { real.newEnd(at.w); } },
};
// These are not chosen: the engine does them by itself inside a step, and the model has to follow.
const FOLLOWED = {
  starts: { name: /^W(?<w>\d)[whx] starts job (?<job>\d)$/ },
  throws: { name: /^W(?<w>\d)[whx] throws in job (?<job>\d)$/ },
};
const SILENT = { name: /^W(?<w>\d)[whx] never drains again$/ };     // nobody calls anything: never taken
for (const [kind, step] of Object.entries({ ...STEPS, ...FOLLOWED, SILENT })) step.kind = kind;
const EVERY_STEP = [...Object.values(STEPS), ...Object.values(FOLLOWED), SILENT];

// The counterpart of a step of the model: { step, at }, or null when there is none, or more than one.
const counterparts = new Map();
function counterpart(name) {
  if (counterparts.has(name)) return counterparts.get(name);
  const fits = EVERY_STEP.filter((step) => step.name.test(name));
  let found = null;
  if (fits.length === 1) {
    const at = {};
    for (const [key, digit] of Object.entries(name.match(fits[0].name).groups ?? {})) at[key] = Number(digit);
    found = { step: fits[0], at };
  }
  counterparts.set(name, found);
  return found;
}

// --- the real ends ---------------------------------------------------------------
const BOOM = new Error("the error of onJob"), NO_POST = new Error("the error of post()");
const strays = [];                          // errors that came out of a pass: rejections that nobody handles
process.on("unhandledRejection", (x) => { strays.push(x); });

const count = (counts, name) => { counts[name] = (counts[name] ?? 0) + 1; };

// A queue and its workers, on buses. `fault` is told what is wrong, `counts` what was done.
function makeReal(engine, cfg, habits, fault, counts) {
  const layout = { capacity: 4, words: 2, type: habits.type };
  const queue = engine.mpmc(layout, cfg.maxReissues < 0 ? { mode: "transfer" } : { mode: "transfer", maxReissues: cfg.maxReissues });
  const tickets = [], jobOf = new Map(), payloads = [];
  // This step: the posts tried, which of them throws, and so many behind it; how many did; whether onJob throws, and which
  // post after that one; what it did.
  let tried = 0, failAt = -1, failMore = 0, fell = 0, throwNext = false, failLater = -1, inCall = false;
  let ran = [], threw = -1;

  function makeBus(side, out) {
    const listeners = new Map();
    return {
      post(type, d) {
        const word = type.slice("lw:mq:".length);
        const n = tried++;
        if (failAt >= 0 && n >= failAt && n <= failAt + failMore) { fell++; count(counts, `post() throws, ${side}`); throw NO_POST; }
        out.push({ word, d: structuredClone(d), seen: false });
        count(counts, `${side} posts ${word}`);
        if (word === "hello" && d.k > 1) count(counts, "new ends");
      },
      on(type, fn) {
        if (!listeners.has(type)) listeners.set(type, new Set());
        listeners.get(type).add(fn);
        return () => { listeners.get(type).delete(fn); };
      },
      give(m) { for (const fn of [...(listeners.get("lw:mq:" + m.word) ?? [])]) fn(m.d); },
      hears: (word) => (listeners.get("lw:mq:" + word)?.size ?? 0) > 0,
    };
  }
  const workers = [...cfg.workers].map((kind) => {
    const down = [], up = [];
    return { kind, down, up, handle: makeBus("main", down), ctx: makeBus("end", up), ends: [] };
  });

  function onJob(w, view, offset, length, ticket) {
    const i = workers.indexOf(w), job = jobOf.get(ticket);
    ran.push(`W${i} job${job}${inCall ? " in the call" : ""}`);
    count(counts, `jobs run by ${w.kind}`);
    count(counts, inCall ? `jobs run in a drain() by ${w.kind}` : "jobs run in a pass");
    const found = Array.from(view.slice(offset, offset + length)).join(" "), pushed = payloads[job]?.join(" ");
    if (found !== pushed) fault("payload", `W${i} job${job}: pushed "${pushed}", onJob finds "${found}"`);
    if (!throwNext) return true;
    throwNext = false; threw = job;
    if (failLater >= 0) failAt = tried + failLater;
    count(counts, inCall ? "onJob throws in a drain()" : "onJob throws in a pass");
    throw BOOM;
  }
  function newEnd(i) {
    const w = workers[i];
    const end = engine.makeEnd(w.ctx, layout, {
      inflight: cfg.inflight, wake: w.kind === "h" ? "manual" : "auto",
      onJob: (view, offset, length, ticket) => onJob(w, view, offset, length, ticket),
    });
    w.ends.push(end);
    if (w.kind !== "h") end.watch();
  }
  // join() is a message to the worker. An end that is there already answers it with a second hello.
  for (const w of workers) queue.join(w.handle);
  workers.forEach((w, i) => {
    const join = w.down.shift();
    if (cfg.hellos === 1) w.ctx.give(join);
    newEnd(i);
    if (cfg.hellos === 2) w.ctx.give(join);
  });

  return {
    queue, workers, jobOf, newEnd,
    end: (i) => workers[i].ends[workers[i].ends.length - 1],
    // What the next step is to go through.
    prepare(failing, more, throws, failingLater) {
      tried = 0; fell = 0; failAt = failing; failMore = more; throwNext = throws; failLater = failingLater; ran = []; threw = -1;
    },
    // Calls the engine. { value } or { error }.
    call(fn) {
      inCall = true;
      try { return { value: fn(), error: null }; } catch (error) { return { value: undefined, error }; } finally { inCall = false; }
    },
    stepOver() { throwNext = false; failAt = -1; },
    get ran() { return ran; },
    get threw() { return threw; },
    get fell() { return fell; },
    get triedAgain() { return fell > 0 && tried > failAt + fell; },
    push(job) {
      const scale = habits.type === "f64" ? 1.5 : 1;
      payloads[job] = [(job + 1) * 100 * scale, -job * scale].slice(0, 1 + job % 2).map((x) => x + 0);
      const said = queue.push(payloads[job], 0, payloads[job].length);
      if (said === 0) { tickets[job] = queue.ticket; jobOf.set(queue.ticket, job); }
      return said;
    },
    settle(job) {
      const first = queue.settle(tickets[job]);
      count(counts, first ? "settle() says true" : "settle() says false");
      return first;
    },
    takeExhausted() {
      const jobs = [];
      for (let t = queue.takeExhausted(); t !== -1 && jobs.length <= tickets.length; t = queue.takeExhausted()) {
        jobs.push(jobOf.get(t));
        count(counts, "jobs given up");
      }
      return jobs;
    },
    mainGets(i) { workers[i].handle.give(workers[i].up.shift()); },
    endGets(i) { workers[i].ctx.give(workers[i].down.shift()); },
    // The queue is told as WorkerHandle.terminate() tells it. What the worker had posted is lost.
    terminate(i) {
      const w = workers[i], registry = w.handle.__lwMq;
      w.up.length = 0;
      registry.get(0)();
      if (!registry.has(0)) count(counts, "deaths");
    },
    nextCall() {
      const w = workers.find((x) => x.handle.hears("want"));
      if (w !== undefined) w.handle.give({ word: "want", d: { id: 0, k: 99 } });
    },
    drain(i, max) { this.end(i).drain(max); },
    done(i, job, end) { workers[i].ends[end - 1].done(tickets[job]); },
  };
}

// --- a walk ----------------------------------------------------------------------
// Numbers from 0 to n - 1, always the same ones for the same start (xorshift32 behind a mix of the start).
function generator(start) {
  let z = start >>> 0;
  z = Math.imul(z ^ z >>> 16, 0x45d9f3b) >>> 0;
  z = Math.imul(z ^ z >>> 16, 0x45d9f3b) >>> 0;
  z = (z ^ z >>> 16) >>> 0 || 1;
  return (n) => { z ^= z << 13; z >>>= 0; z ^= z >>> 17; z ^= z << 5; z >>>= 0; return z % n; };
}
const KINDS = ["w", "h", "x", "ww", "hw", "wh", "hh", "xw", "hx", "www", "hww", "xhw"];
function drawPreset(rnd) {
  const cfg = {
    workers: KINDS[rnd(KINDS.length)], jobs: 1 + rnd(3), inflight: 1 + rnd(2), kills: rnd(3), leaves: rnd(3), rejoins: rnd(3),
    unwatches: rnd(3), throws: rnd(3), fails: rnd(2) * MOST_FAILS, maxReissues: rnd(3) - 1, rewatch: rnd(2), hellos: 1,
  };
  // The model has two hellos for a new end too. The engine says the second one only in answer to join().
  if (cfg.rejoins === 0) cfg.hellos += rnd(2);
  return cfg;
}
// What the model does not know of. calm: so many steps go by before the first harm, or most ends would be over before they had a
// job. slow: main reads results late, so more of them come twice. polls: takeExhausted() after each step, not only when a job was
// given up.
const drawHabits = (rnd) => ({ calm: rnd(40), slow: rnd(2) === 1, polls: rnd(2) === 1, type: rnd(2) === 1 ? "f64" : "i32" });

// The number that a message is about, by its word. In the engine a job is a ticket.
const OF_END = ["hello", "left", "gen"], OF_JOB = ["back", "job"];
function engineWord({ word, d }, jobOf) {
  if (OF_JOB.includes(word)) return word + jobOf.get(d.t);
  if (OF_END.includes(word)) return word + d.k;
  return word === "done" ? word + d.n : word;
}
function modelWord(m, WORD) {
  const word = WORD[m.type] === "id" ? "gen" : WORD[m.type];
  return OF_JOB.includes(word) || OF_END.includes(word) || word === "done" ? word + m.about : word;
}

// One walk. null, or { clause, text, preset, steps }.
async function walk(built, start, counts, trace) {
  const { PRESETS, WORD, RUNS, THREW, explore } = built.model;
  const rnd = generator(start), cfg = drawPreset(rnd), habits = drawHabits(rnd), steps = [];
  let found = null;
  // The first one counts.
  function fault(clause, text) {
    if (!Object.hasOwn(CLAUSES, clause)) throw new Error("no such clause: " + clause);
    if (found === null) found = { clause, text, preset: { ...cfg, ...habits }, steps };
  }
  PRESETS.replay = cfg;
  const model = explore("replay", built.variant);
  let s = model.newState([...cfg.workers].map((_, i) => i));
  const real = makeReal(built, cfg, habits, fault, counts);
  const idOf = new Map();                   // the engine's worker id -> the worker and the id that the model gave it
  let passThrows = 0, gaveUp = 0, reported = 0, idle = 0, began = [], drains = false;
  await ticks();

  // The model takes a step, and what it starts is written down. False: it found a fault.
  function advance(change, failing, i) {
    const was = s;
    let after;
    try { after = model.apply(was, change, failing); } catch (x) {
      if (x.kind === undefined) throw x;
      fault("model", `${x.kind}: ${x.text}`);
      return false;
    }
    s = after.state;
    if (after.posts > failing && failing >= 0) s.fails++;
    if (i >= 0) began.push(...startedIn(was.workers[i], s.workers[i]).map((job) => `W${i} job${job}${drains ? " in the call" : ""}`));
    return true;
  }
  // How many post() calls the step makes. A fault that the model finds here it finds again when the step is taken.
  function postsOf(change) {
    try { return model.apply(s, change, -1).posts; } catch (x) { return 0; }
  }
  // The one that threw before starts again first, then those in the box.
  function startedIn(was, is) {
    const jobs = [];
    for (const p of is.places) {
      if (p.phase !== RUNS || p.end !== is.end) continue;
      const old = was.places.find((o) => o.job === p.job && o.end === p.end);
      if (old === undefined || old.phase === THREW) jobs.push(p.job);
    }
    return jobs.sort((a, b) => was.box.indexOf(a) - was.box.indexOf(b));
  }
  // A step that the engine has made by itself.
  function follow(step, i, job, failing = -1) {
    for (const { name, change } of model.steps(s)) {
      const c = counterpart(name);
      if (c === null || c.step !== step || c.at.w !== i || (job >= 0 && c.at.job !== job)) continue;
      steps.push(`  . ${name}${failing >= 0 ? ` (post ${failing + 1} throws)` : ""}`);
      if (Object.hasOwn(FOLLOWED, step.kind)) count(counts.steps, step.kind);
      return advance(change, failing, i);
    }
    return false;
  }
  // A post() threw in end i. If the engine has tried again, so does the model; if not, it is a step of its own later.
  // Each one that threw behind the first is a pass that failed.
  function followRetry(i, must) {
    for (let n = 1; n < real.fell; n++) {
      if (!s.workers[i].again) { fault("again", `W${i}: ${real.fell - 1} passes failed, the model gives up after ${n - 1}`); return; }
      count(counts, "passes that fail");
      if (!follow(STEPS.saysAgain, i, -1, 0)) return;
      if (!s.workers[i].again) { gaveUp++; count(counts, "passes that give up"); }
    }
    if (!s.workers[i].again) return;
    if (real.triedAgain) { count(counts, "ends try again by themselves"); follow(STEPS.saysAgain, i, -1); }
    else if (must) fault("again", `W${i}: a post() threw, and the end does not try again`);
  }
  // The pass has run by now. The model starts the same jobs one by one, and throws where onJob threw.
  function followPass(i, failLater) {
    let threw = real.threw;
    for (;;) {
      const w = s.workers[i];
      if (threw >= 0 && w.places.some((p) => p.job === threw && p.phase === RUNS && p.end === w.end)) {
        const fails = s.fails;
        if (!follow(FOLLOWED.throws, i, threw, failLater)) return;
        if (s.fails > fails) followRetry(i, true);
        threw = -1;
      } else if (!follow(FOLLOWED.starts, i, -1)) return;
    }
  }

  const mayStart = (w) => w.watching && w.box.length > 0 && w.places.filter((p) => p.end === w.end).length < cfg.inflight;
  function compareWorker(i) {
    const m = s.workers[i], w = real.workers[i], end = real.end(i);
    for (const [clause, wants, got] of [["up", m.up, w.up], ["down", m.down, w.down]]) {
      const modelSays = wants.map((x) => modelWord(x, WORD)).join(" "), engineSays = got.map((x) => engineWord(x, real.jobOf)).join(" ");
      if (modelSays !== engineSays) { fault(clause, `W${i} ${clause}: model "${modelSays}", engine "${engineSays}"`); continue; }
      got.forEach((x, n) => { compareId(i, x, wants[n].id); });
    }
    if (m.run !== 1) return;                // the thread is over: nobody can ask its end
    if (end.watching !== m.watching) fault("watching", `W${i} watching: model ${m.watching}, engine ${end.watching}`);
    if (end.attached !== (m.id !== 0)) fault("attached", `W${i} attached: model ${m.id !== 0}, engine ${end.attached}`);
  }
  // The model counts the ids per worker, the engine over all of them. The message that gives an id ties the two together.
  function compareId(i, m, id) {
    if (m.word === "hello" || m.word === "left") return;
    const its = `id ${id} of W${i}`;
    if (m.word === "gen" && !m.seen) {
      m.seen = true;
      if (idOf.has(m.d.w)) fault("id", `W${i} gets the worker id ${m.d.w}, which is ${idOf.get(m.d.w)} already`);
      else idOf.set(m.d.w, its);
    }
    if (idOf.get(m.d.w) !== its) fault("id", `W${i} ${m.word} with the worker id ${m.d.w}: that is ${idOf.get(m.d.w) ?? "nobody's"}, not ${its}`);
  }
  function compareQueue() {
    let open = 0, members = 0;
    for (let job = 0; job < cfg.jobs; job++) if (has(s.open, job)) open++;
    for (const w of s.workers) if (w.given !== 0 && w.on) members++;
    if (real.queue.pending !== open) fault("pending", `pending: model ${open}, engine ${real.queue.pending}`);
    if (real.queue.workers !== members) fault("workers", `workers: model ${members}, engine ${real.queue.workers}`);
  }
  function compareGivenUp(state) {
    const wants = [];
    for (let job = 0; job < cfg.jobs; job++) if (has(state.givenUp & ~reported, job)) wants.push(job);
    reported |= state.givenUp;
    const got = real.takeExhausted();
    if (got.join(" ") !== wants.join(" ")) fault("givenUp", `given up: model "${wants.join(" ")}", engine "${got.join(" ")}"`);
  }

  // The steps to choose from, or null: one has no counterpart.
  function choices() {
    const all = [];
    for (const { name, change } of model.steps(s)) {
      const c = counterpart(name);
      if (c === null) { fault("step", `no engine step for "${name}"`); return null; }
      if (Object.hasOwn(STEPS, c.step.kind)) all.push({ name, change, step: c.step, at: c.at });
      else if (c.step === SILENT) count(counts, "never drains again, not taken");
    }
    // A drain() is nearly always possible, and most of them do nothing. When there is nothing else left, a few of them are enough.
    idle = all.every((c) => c.step === STEPS.drain) ? idle + 1 : 0;
    if (idle > IDLE_STEPS) return [];
    const drains = rnd(4) === 0, reads = !habits.slow || rnd(8) === 0, harms = steps.length >= habits.calm;
    const rather = all.filter((c) => (drains || c.step !== STEPS.drain) && (reads || c.step !== STEPS.settle) && (harms || c.step.harm !== true));
    return rather.length > 0 ? rather : all;
  }

  async function takeStep(list) {
    let { name, change, step, at } = list[rnd(list.length)];
    const throws = step.runs === true && s.throws < cfg.throws && rnd(3) === 0;
    // After a throw a drain() ends, so the model must not start more than that job.
    const one = throws && step === STEPS.drain ? list.find((c) => c.step === STEPS.drain1 && c.at.w === at.w) : undefined;
    if (one !== undefined) ({ name, change, step, at } = one);
    let failing = -1, failLater = -1, more = 0;   // which post() of the step throws; which one after a throw of onJob; how many behind it
    if (s.fails < cfg.fails && rnd(3) === 0) {
      if (throws) failLater = rnd(2);
      else if (step !== STEPS.dispose || cfg.rejoins === 0) {
        const posts = postsOf(change);
        if (posts > 0) failing = rnd(posts);
      }
      if (step.end === true && rnd(2) === 0) more = Math.min(rnd(6), cfg.fails - s.fails - 1);
    }
    steps.push(name + (failing >= 0 ? ` (post ${failing + 1} throws)` : "") + (throws ? " (onJob throws, if it is called)" : ""));

    if (step === STEPS.heardGivenUp) compareGivenUp(s);
    const was = s, i = step.end === true ? at.w : -1;
    began = []; drains = step === STEPS.drain || step === STEPS.drain1;
    if (!advance(change, failing, i)) return;
    if (i >= 0 && !throws && mayStart(s.workers[i])) more = 0;
    // The caller makes his call again: that is no pass, and does not count as one.
    if (step === STEPS.saysAgain && failing >= 0) s.workers[i].tries = 0;
    real.prepare(failing, more, throws, failLater);
    const { value, error } = real.call(() => step.does(real, at));
    count(counts.steps, step.kind);
    const threwInCall = real.threw >= 0;
    await ticks();
    if (real.threw >= 0 && !threwInCall) passThrows++;

    if (step.answer !== undefined && error === null) {
      const wants = step.answer(was, s, at.job);
      if (value !== wants) fault(step.clause, `${step.clause}() of job ${at.job}: model ${wants}, engine ${value}`);
    }
    drains = false;
    if (i >= 0) {
      if (failing >= 0) followRetry(i, step.queues === true);
      followPass(i, failLater);
    }
    real.stepOver();
    const jobs = [began.join(", "), real.ran.join(", ")];
    if (jobs[0] !== jobs[1]) fault("runs", `started: model "${jobs[0]}", engine "${jobs[1]}"`);
    real.workers.forEach((_, n) => { compareWorker(n); });
    compareQueue();
    if (habits.polls) compareGivenUp(s);
    let wants = null;
    if (threwInCall) wants = BOOM; else if (failing >= 0 && step.user === true) wants = NO_POST;
    if (error !== wants) fault("call", `comes out of the call: ${wants?.message ?? "nothing"} expected, engine: ${error?.message ?? "nothing"}`);
  }

  for (let n = 0; n < MOST_STEPS && found === null; n++) {
    const list = choices();
    if (list === null || list.length === 0) break;
    await takeStep(list);
  }
  if (found === null) compareGivenUp(s);
  // Node reports the rejections of a walk once its microtasks are over.
  await new Promise((over) => { setImmediate(over); });
  const other = strays.find((x) => x !== BOOM && x !== NO_POST), ofPost = strays.filter((x) => x === NO_POST).length;
  if (other !== undefined) fault("pass", `comes out of a pass: ${other?.message ?? other}`);
  if (ofPost !== gaveUp) fault("pass", `${gaveUp} passes gave up, and ${ofPost} errors of post() came out`);
  if (strays.length - ofPost !== passThrows) fault("pass", `onJob threw in ${passThrows} passes, and ${strays.length - ofPost} errors came out`);
  strays.length = 0;
  count(counts, "walks");
  if (trace) { console.log(`     ${JSON.stringify({ ...cfg, ...habits })}`); for (const step of steps) console.log("       " + step); }
  return found;
}
async function ticks() { for (let n = 0; n < TICKS; n++) await null; }

// --- the table -------------------------------------------------------------------
const newCounts = () => ({ steps: {} });
const seconds = (t0) => ((Date.now() - t0) / 1000).toFixed(1) + " s";

function tell(found, start, how) {
  console.log(`FAIL a walk differs, clause ${found.clause}: ${found.text}`);
  console.log(`       ${JSON.stringify(found.preset)}`);
  for (const step of found.steps) console.log("       " + step);
  console.log(`       again: node test/tools/mq-replay.mjs --seed ${start} --walks 1 --trace${how}`);
}
// The engine as it is. The number of walks that differ, and what was done.
async function runWalks(built, seed, walks, trace, how) {
  const counts = newCounts();
  let bad = 0;
  for (let n = 0; n < walks && bad < SHOWN; n++) {
    const start = seed + n, found = await walk(built, start, counts, trace);
    if (found === null) continue;
    bad++;
    tell(found, start, how);
  }
  return { bad, counts };
}
// True: red by the clause pinned for it.
async function runControl(texts, name, seed, walks, trace) {
  const control = CONTROLS[name], built = await build(texts, control), counts = newCounts(), title = `${name} (${control.what})`;
  for (let n = 0; n < walks; n++) {
    const found = await walk(built, seed + n, counts, trace);
    if (found === null) continue;
    const good = found.clause === control.clause;
    console.log(`${good ? "ok  " : "FAIL"} ${title}: red by ${found.clause} at walk ${n + 1}, step ${found.steps.length}: ${found.text}`);
    if (!good) console.log(`       pinned: ${control.clause}`);
    return good;
  }
  console.log(`FAIL ${title}: not red in ${walks} walks, pinned: ${control.clause}`);
  return false;
}
// The counts by one name each: "step drain", "main posts job", ...
function flat(counts) {
  const all = {};
  for (const kind of Object.keys({ ...STEPS, ...FOLLOWED })) all["step " + kind] = counts.steps[kind] ?? 0;
  for (const [name, n] of Object.entries(counts)) if (name !== "steps" && name !== "walks") all[name] = n;
  return all;
}
function checkFloors(counts) {
  const all = flat(counts), low = [];
  for (const [name, floor] of Object.entries(FLOORS)) if (!((all[name] ?? 0) >= floor && floor > 0)) low.push(`${name}: ${all[name] ?? 0}, floor ${floor}`);
  for (const name of Object.keys(all)) if (!Object.hasOwn(FLOORS, name)) low.push(`${name}: ${all[name]}, no floor`);
  for (const line of low) console.log(`FAIL too little was done: ${line}`);
  console.log(`${low.length === 0 ? "ok  " : "FAIL"} floors: ${Object.entries(all).map(([name, n]) => `${name} ${n}/${FLOORS[name] ?? "-"}`).join(", ")}`);
  return low.length === 0;
}

function usage(why) {
  console.error(`mq-replay: ${why}
usage: node test/tools/mq-replay.mjs [--seed N] [--walks N] [--control <name>] [--engine <file>] [--trace]
controls: ${Object.keys(CONTROLS).join(" ")}`);
  return 2;
}
async function main(args) {
  const given = new Map();
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (!["--seed", "--walks", "--control", "--engine", "--trace"].includes(a)) return usage("unknown argument " + a);
    if (given.has(a)) return usage(a + " twice");
    given.set(a, a === "--trace" ? "" : args[++i]);
    if (given.get(a) === undefined) return usage(a + " needs a value");
  }
  const number = (name, least, otherwise) => {
    if (!given.has(name)) return otherwise;
    const text = given.get(name), n = Number(text);
    return /^\d+$/.test(text) && n >= least && n <= 0x7FFFFFFF ? n : NaN;
  };
  const only = given.get("--control") ?? null, trace = given.has("--trace");
  const seed = number("--seed", 0, SEED), walks = number("--walks", 1, only === null ? WALKS : CONTROL_WALKS);
  if (Number.isNaN(seed) || Number.isNaN(walks)) return usage("--seed and --walks need a whole number, --walks at least 1");
  if (seed + walks - 1 > 0x7FFFFFFF) return usage("--seed and --walks need a whole number, and N of --seed + N of --walks - 1 at most 2147483647");
  if (only !== null && !Object.hasOwn(CONTROLS, only)) return usage("unknown control " + only);

  const engineFile = given.has("--engine") ? pathToFileURL(given.get("--engine")) : new URL("../../Worker.js", import.meta.url);
  const texts = {};
  try { texts[ENGINE] = readFileSync(engineFile, "utf8"); } catch (x) { return usage("cannot read the engine: " + x.message); }
  texts[MODEL] = readFileSync(new URL(MODEL, import.meta.url), "utf8");
  const lines = drifted(texts);
  if (lines.length > 0) { for (const line of lines) console.log(line); return 1; }

  if (only !== null) return await runControl(texts, only, seed, walks, trace) ? 0 : 1;
  const t0 = Date.now(), sha = createHash("sha256").update(texts[ENGINE]).digest("hex").slice(0, 8);
  const { bad, counts } = await runWalks(await build(texts), seed, walks, trace, given.has("--engine") ? ` --engine ${given.get("--engine")}` : "");
  console.log(`${bad === 0 ? "ok  " : "FAIL"} ${ENGINE} ${sha} and the model: ${counts.walks} walks from seed ${seed}, ${bad} differ, ${seconds(t0)}`);
  let red = bad;
  if (walks < WALKS) console.log(`floors not looked at: they are for ${WALKS} walks or more`);
  else if (!checkFloors(counts)) red++;
  for (const name of Object.keys(CONTROLS)) if (!await runControl(texts, name, SEED, CONTROL_WALKS, false)) red++;
  // A clause that no control needs could be missing, and nobody would know.
  for (const clause of Object.keys(CLAUSES)) {
    if (!Object.values(CONTROLS).some((c) => c.clause === clause)) { red++; console.log(`FAIL no control is red by ${clause}`); }
  }
  console.log(`${red === 0 ? "GREEN" : "RED"} mq-replay: ${counts.walks} walks, ${Object.keys(CONTROLS).length} controls, ${red} bad, ${seconds(t0)}`);
  return red === 0 ? 0 : 1;
}

try { process.exitCode = await main(process.argv.slice(2)); } catch (x) {
  // The stack names the texts by their data: URLs, which are very long.
  console.error("mq-replay stopped: " + String(x?.stack ?? x).replace(/data:text\/javascript;base64,[\w+/=]+/g, "<text>"));
  process.exitCode = 1;
}
