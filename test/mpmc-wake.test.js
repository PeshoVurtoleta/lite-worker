// test/mpmc-wake.test.js -- a push() of mpmc() beside a worker whose thread is blocked, on real threads: another worker
// that sleeps runs the job while the first one is still blocked. main cannot know which sleeper has a free thread, so it
// wakes all of them. Every row is run on Worker.js and, further down, on engines that wake fewer.
//
// No row goes by time alone. The blocked thread stays in Atomics.wait() until the test lets it go, the worker that runs
// the job writes down who was blocked at that moment, and the queue's own words show the set-up. Only a job that does not
// start is found by a limit, and then the test asks the engine's wait list who is still asleep beside it.
// Not seen here: browsers, the weak order of memory, what a wake costs, an end without shared memory (it has no sleeper).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Worker as Thread } from "node:worker_threads";

const SRC = readFileSync(new URL("../Worker.js", import.meta.url), "utf8");
const T = { timeout: 120000 };
const LONG = 20000, SHORT = 1000;          // ms: until a job that does not start is called red: Worker.js, a broken engine
const DEQ = 0, ENQ = 32, EPOCH = 64, WAITERS = 96;   // words of the queue's memory
const LAYOUT = { capacity: 4, words: 1 };

// --- real threads behind defineWorker() ------------------------------------------

// What a browser gives defineWorker(): Blob, URL.createObjectURL and Worker. Each thread is kept, with what went wrong in it.
const texts = new Map(), threads = [];
globalThis.Blob = function (parts) { this.text = parts.join(""); };
URL.createObjectURL = (b) => { const u = "text:" + texts.size; texts.set(u, b.text); return u; };
URL.revokeObjectURL = () => {};
const SHIM = "const PORT = require('node:worker_threads').parentPort;" +
  "globalThis.self = { onmessage: null, postMessage: (d, t) => PORT.postMessage(d, t || []), close: () => process.exit() };" +
  "PORT.on('message', (data) => { if (self.onmessage) self.onmessage({ data }); });\n";
globalThis.Worker = class {
  constructor(url) {
    this.wrong = []; this.ending = false; threads.push(this);
    this.thread = new Thread(SHIM + texts.get(url), { eval: true });
    this.thread.on("message", (data) => { if (this.onmessage) this.onmessage({ data }); });
    this.thread.on("error", (e) => { this.wrong.push("error: " + e.message); });
    this.gone = new Promise((r) => { this.thread.on("exit", (c) => { if (!this.ending) this.wrong.push("exit " + c); r(); }); });
  }
  postMessage(d, t) { this.thread.postMessage(d, t); }
  terminate() { this.ending = true; this.thread.terminate(); }
};

const load = (text) => import("data:text/javascript;base64," + Buffer.from(text, "utf8").toString("base64"));
const nap = (ms) => new Promise((r) => setTimeout(r, ms));
async function till(pred, ms) {
  for (const end = performance.now() + ms; !pred();) { if (performance.now() > end) return false; await nap(1); }
  return true;
}
const reached = async (pred, what) => { assert.ok(await till(pred, LONG), "set-up not reached: " + what); };

// --- the worker --------------------------------------------------------------------

// Words of the flags that all threads of a row share; i a worker, j a job.
//   i: 0 free, 1 blocked, 2 let go   4 + i: let it go   8 + i: waits on EPOCH that it has begun
//   12: a worker is ready for job 1   13: job 1 is in   16 + j: runs of job j   24 + j: by whom, i + 1   32 + j: who was blocked then, a bit each
function body(ctx) {
  let F = null, q = null, me = -1, blocksIn = -1;
  const block = () => { Atomics.store(F, me, 1); Atomics.wait(F, 4 + me, 0); Atomics.store(F, me, 2); };
  const real = Atomics.waitAsync;
  Atomics.waitAsync = function (a, i, ...rest) {
    const r = real.call(Atomics, a, i, ...rest);
    if (r.async && i === 64) Atomics.add(F, 8 + me, 1);
    return r;
  };
  const readyForJob1 = () => { Atomics.store(F, 12, 1); while (Atomics.load(F, 13) === 0); };
  ctx.on("start", (d) => {
    F = new Int32Array(d.flags); me = d.me; blocksIn = d.blocksIn;
    q = ctx.mpmc(d.layout, { inflight: d.inflight, onJob(view, offset, length, ticket) {
      const j = view[offset];
      let blocked = 0;
      for (let i = 0; i < 4; i++) if (Atomics.load(F, i) === 1) blocked |= 1 << i;
      Atomics.store(F, 32 + j, blocked); Atomics.store(F, 24 + j, me + 1); Atomics.add(F, 16 + j, 1);
      ctx.post("ran", ticket);
      if (j === blocksIn) block();
    } });
  });
  ctx.on("watch", () => { q.watch(); });
  ctx.on("block", block);
  // Job 1 comes while this thread is busy in here, so the wait of this end is still outstanding when it takes the job.
  ctx.on("drain", () => { readyForJob1(); q.drain(1); });
  ctx.on("again", (unwatch) => { if (unwatch) q.unwatch(); q.watch(); readyForJob1(); });   // the pass of that watch() comes behind this
}

// --- a row ---------------------------------------------------------------------------

// n workers in one queue; none watches yet. blocksIn: the job whose handler blocks.
async function open(M, n, { inflight = 1, blocksIn = -1 } = {}) {
  const F = new Int32Array(new SharedArrayBuffer(160)), q = M.mpmc(LAYOUT), at = threads.length;
  const x = { F, q, n, i32: null, handles: [], threads: null };
  for (let i = 0; i < n; i++) {
    const h = M.defineWorker(body);
    x.handles.push(h);
    h.spawn();
    const post = h.post.bind(h);
    h.post = (type, d, t) => { if (type === "lw:mq:gen") x.i32 = new Int32Array(d.sab); return post(type, d, t); };
    h.on("ran", (ticket) => { q.settle(ticket); });
    q.join(h);
    h.post("start", { flags: F.buffer, me: i, blocksIn, inflight, layout: LAYOUT });
  }
  x.threads = threads.slice(at);
  x.word = (w) => Atomics.load(x.i32, w);
  x.flag = (w) => Atomics.load(F, w);
  x.say = (i, type, d) => x.handles[i].post(type, d);
  x.free = (i) => { Atomics.store(F, 4 + i, 1); Atomics.notify(F, 4 + i); };
  await reached(() => q.workers === n, "every worker has the memory");
  return x;
}
async function close(x) {
  x.q.dispose();
  x.handles.forEach((h) => h.destroy());
  await Promise.all(x.threads.map((t) => t.gone));
}
// The workers go to sleep one after the other, so the first in `order` is the older sleeper.
async function asleep(x, order) {
  for (let k = 0; k < order.length; k++) {
    x.say(order[k], "watch");
    await reached(() => x.flag(8 + order[k]) === 1, "worker " + order[k] + " has begun its wait");
    assert.equal(x.word(WAITERS), k + 1, "set-up not reached: WAITERS after worker " + order[k]);
  }
}
async function blocked(x, i) {
  x.say(i, "block");
  await reached(() => x.flag(i) === 1, "worker " + i + " is blocked");
}
// push() of job j: worker `by` runs it, with the workers in `held` blocked at that moment.
async function runsBeside(x, j, by, held, limit) {
  assert.equal(x.q.push([j], 0), 0, "push of job " + j);
  if (!(await till(() => x.flag(16 + j) > 0, limit))) {
    const left = Atomics.notify(x.i32, EPOCH);
    assert.fail("the job did not start while the first worker was blocked (" + left + " still asleep beside it)");
  }
  assert.equal(x.flag(32 + j), held.reduce((m, i) => m | 1 << i, 0), "who was blocked when job " + j + " started");
  assert.equal(x.flag(24 + j), by + 1, "the worker that ran job " + j);
}
// All is over: every job settled, each ran once, nothing went out again, no thread had an error.
async function over(x, jobs) {
  assert.ok(await till(() => x.q.pending === 0, LONG), "every job is settled");
  assert.deepEqual([x.q.reissued, x.q.dupes], [0, 0], "reissued, dupes");
  assert.deepEqual(jobs.map((j) => x.flag(16 + j)), jobs.map(() => 1), "each job ran once");
  assert.deepEqual(x.threads.map((t) => t.wrong), x.threads.map(() => []), "no error in a thread");
}
const row = (n, options, run) => async (M, limit) => {
  const x = await open(M, n, options);
  try { await run(x, limit); } finally { await close(x); }
};

// Worker 0 sleeps first, then its thread blocks in work of its own; one push().
const onePush = (inflight) => row(2, { inflight }, async (x, limit) => {
  await asleep(x, [0, 1]);
  await blocked(x, 0);
  assert.deepEqual([x.word(DEQ), x.word(ENQ), x.word(EPOCH), x.word(WAITERS)], [0, 0, 0, 2], "set-up: both asleep, nobody was woken yet");
  await runsBeside(x, 1, 1, [0], limit);
  x.free(0);
  await over(x, [1]);
  assert.ok(await till(() => x.flag(8) === 2 && x.flag(9) === 2, LONG), "both sleep again");
  assert.equal(x.word(WAITERS), 2, "WAITERS after it");
});
// Worker 1 is the older sleeper and busy when job 1 is pushed, so worker 0, which sleeps too, takes job 1 by `how` and its
// handler blocks. Worker 1 finds the ring empty and sleeps again. Then job 2. On an engine that wakes one, the wait that
// worker 0 began before is still in the wait list then, in front of worker 1's; on Worker.js the push of job 1 has ended it.
const besideItsWait = (how, arg) => row(2, { blocksIn: 1 }, async (x, limit) => {
  await asleep(x, [1, 0]);
  await blocked(x, 1);
  x.say(0, how, arg);
  await reached(() => x.flag(12) === 1, "worker 0 is ready for job 1");
  assert.equal(x.word(WAITERS), 2, "set-up: both waits are outstanding");
  assert.equal(x.q.push([1], 0), 0, "push of job 1");
  Atomics.store(x.F, 13, 1);
  await reached(() => x.flag(0) === 1 && x.flag(17) === 1 && x.flag(25) === 1, "worker 0 is blocked in the handler of job 1");
  x.free(1);
  await reached(() => x.flag(9) === 2, "worker 1 sleeps again");
  assert.deepEqual([x.word(DEQ), x.word(ENQ), x.word(WAITERS), x.flag(8)], [1, 1, 2, 1], "set-up: the ring is empty, worker 0 is in its first wait, worker 1 behind it");
  await runsBeside(x, 2, 1, [0], limit);
  x.free(0);
  await over(x, [1, 2]);
});

const ROWS = {
  "a one push(), inflight 1": onePush(1),
  "a one push(), inflight 2": onePush(2),
  "b the first worker never answers": row(2, {}, async (x, limit) => {
    await asleep(x, [0, 1]);
    await blocked(x, 0);
    await runsBeside(x, 1, 1, [0], limit);
    await over(x, [1]);
    await runsBeside(x, 2, 1, [0], limit);
    await over(x, [1, 2]);
    assert.equal(x.flag(0), 1, "the first worker is still blocked");
    x.handles[0].terminate();
    assert.equal(x.q.workers, 1, "terminate(): one worker is left");
    await runsBeside(x, 3, 1, [0], limit);
    await over(x, [1, 2, 3]);
  }),
  "c a drain() by hand beside its own wait": besideItsWait("drain"),
  "d a second watch() beside its own wait": besideItsWait("again", false),
  "d unwatch() and watch() beside its own wait": besideItsWait("again", true),
  "e three workers, the first two blocked": row(3, {}, async (x, limit) => {
    await asleep(x, [0, 1, 2]);
    await blocked(x, 0); await blocked(x, 1);
    assert.deepEqual([x.word(EPOCH), x.word(WAITERS)], [0, 3], "set-up: all asleep, nobody was woken yet");
    await runsBeside(x, 1, 2, [0, 1], limit);
    x.free(0); x.free(1);
    await over(x, [1]);
  }),
};

const LIVE = await load(SRC);
for (const name of Object.keys(ROWS)) test(name, T, () => ROWS[name](LIVE, LONG));

// ===========================================================================
// MUTANTS: the notify of push(), waking fewer. red: how many are still asleep beside the job, for each row that has to be
// red. green: rows that such an engine passes.
// ===========================================================================
const NOTIFY = "Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n      Atomics.notify(h, 64);\n    }\n    return true;";
const names = Object.keys(ROWS), of = (letter) => names.filter((n) => n.startsWith(letter + " "));
const MUTANTS = [
  { id: "wake one", to: "Atomics.notify(h, 64, 1);", red: { a: 1, b: 1, c: 1, d: 1, e: 2 }, green: [] },
  { id: "wake two", to: "Atomics.notify(h, 64, 2);", red: { e: 1 }, green: ["a", "b", "c", "d"] },
  { id: "wake all only when older jobs wait", to: "if (Atomics.load(h, 0) !== p) Atomics.notify(h, 64); else Atomics.notify(h, 64, 1);", red: { a: 1 }, green: [] },
];
for (const m of MUTANTS) {
  test("mutant: " + m.id, T, async () => {
    assert.equal(SRC.split(NOTIFY).length, 2, "the anchor occurs once in Worker.js");
    const M = await load(SRC.replace(NOTIFY, () => NOTIFY.replace("Atomics.notify(h, 64);", () => m.to)));
    const jobs = [];
    for (const letter of Object.keys(m.red)) for (const name of of(letter)) {
      jobs.push(ROWS[name](M, SHORT).then(() => { throw new Error(m.id + " stayed green in " + name); }, (e) => {
        assert.equal(e.message, "the job did not start while the first worker was blocked (" + m.red[letter] + " still asleep beside it)", name + " is red for another reason");
      }));
    }
    for (const letter of m.green) for (const name of of(letter)) jobs.push(ROWS[name](M, LONG));
    const bad = (await Promise.allSettled(jobs)).filter((r) => r.status === "rejected").map((r) => r.reason.message);
    assert.deepEqual(bad, [], m.id);
  });
}
