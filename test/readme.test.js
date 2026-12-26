// test/readme.test.js -- the README's quick start is run as it is printed there, and test/types/readme.ts holds the same text.
// Gates LEDGER F19 V18 (a round must not copy the buffer), V27 (snapshot answers more than once) and the copy that
// `npm run check` compiles (V29). README-3 to README-10 do the same for mpmc, on real worker threads (test/types/readme-jobs.ts has
// its copy). The Worker of README-2 runs the serialized source in-process and TRANSFERS what is listed, as a
// real postMessage does, so a buffer left behind by a copy keeps its bytes and is seen. It is not a browser.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Worker as Thread } from "node:worker_threads";

const read = (p) => readFileSync(new URL(p, import.meta.url), "utf8");
const quick = [...read("../README.md").matchAll(/```js\n([\s\S]*?)```/g)].map((m) => m[1]).filter((b) => b.includes("// per-frame: transfer a buffer in"));

test("README-1. test/types/readme.ts holds the quick start as the README prints it", () => {
  assert.equal(quick.length, 1, "one quick start in the README");
  assert.ok(read("./types/readme.ts").includes(quick[0].trimEnd()), "the copy differs: copy the README's block into test/types/readme.ts");
});

test("README-2. the quick start runs: 4 rounds leave no bytes behind, and snapshot answers twice with the worker's state", async () => {
  const sources = new Map(), real = { Blob: globalThis.Blob, Worker: globalThis.Worker, make: URL.createObjectURL, revoke: URL.revokeObjectURL };
  let urlN = 0;
  globalThis.Blob = class { constructor(parts) { this.src = parts.join(""); } };
  URL.createObjectURL = (b) => { const u = "blob:readme/" + ++urlN; sources.set(u, b.src); return u; };
  URL.revokeObjectURL = (u) => { sources.delete(u); };
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = null; this.dead = false;
      const pass = (to, d, t) => { const c = structuredClone(d, { transfer: t || [] }); queueMicrotask(() => { if (!this.dead && to.onmessage) to.onmessage({ data: c }); }); };
      this.self = { onmessage: null, close() {}, postMessage: (d, t) => pass(this, d, t) };
      this.postMessage = (d, t) => pass(this.self, d, t);
      new Function("self", sources.get(url))(this.self);
    }
    terminate() { this.dead = true; }
  };
  try {
    const { defineWorker } = await import("../Worker.js");
    // Each anchor must be in the README once: a rewritten quick start fails here, it does not pass unseen.
    let src = quick[0];
    const put = (a, b) => { assert.equal(src.split(a).length, 2, "anchor not found once: " + a); src = src.replace(a, () => b); };
    put('import { defineWorker } from "@zakkster/lite-worker";', "");
    put("  let state = new Float64Array(1024);", "  let state = new Float64Array(1024); state[3] = 7;");
    put("    ctx.send(f);", '    ctx.send(f); ctx.post("left", (buf.buffer || buf).byteLength);');
    put("sim.onRaw((buf) => { /* draw from buf, then send it back next frame */ });",
      'sim.on("error", (e) => out.errors.push(e.message)); sim.on("left", (n) => out.left.push(n)); sim.onRaw((buf) => { out.got.push(buf.byteLength); out.drawn.push(new Float64Array(buf.buffer)[5]); buf.fill(0); if (out.got.length < 4) sim.send(out.got.length === 2 ? buf.buffer : buf); });');
    put("sim.terminate();", 'out.snaps = [snap, await sim.call("snapshot", null, { timeout: 2000 })]; await out.until(() => out.left.length === 4); sim.terminate();');
    const until = async (cond) => { const t0 = Date.now(); while (!cond() && Date.now() - t0 < 3000) await new Promise((r) => setImmediate(r)); };
    const out = { left: [], got: [], drawn: [], errors: [], snaps: [], until };
    const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor;
    await new AsyncFunction("defineWorker", "out", src)(defineWorker, out);
    assert.deepEqual(out.got, [8192, 8192, 8192, 8192], "4 frames came back whole");
    assert.deepEqual(out.left, [0, 0, 0, 0], "bytes left behind in the worker, per round (8192 = the frame was copied)");
    assert.deepEqual(out.drawn, new Array(4).fill(Math.sin(5)), "each frame was filled by the worker");
    assert.deepEqual(out.snaps.map((s) => [s.length, s[3]]), [[1024, 7], [1024, 7]], "both snapshots hold the state");
    assert.deepEqual(out.errors, [], "no handler threw");
  } finally {
    globalThis.Blob = real.Blob; globalThis.Worker = real.Worker; URL.createObjectURL = real.make; URL.revokeObjectURL = real.revoke;
  }
});

// ---- mpmc: the quick start and the replacement of a worker, on real threads ----

const jobBlocks = [...read("../README.md").matchAll(/```js\n([\s\S]*?)```/g)].map((m) => m[1]).filter((b) => /\bmpmc\(\{|takeExhausted\(\)/.test(b));

// test/types/readme-jobs.ts has the types that strict TypeScript asks for, and nothing else.
const TYPED = [
  ["import { defineWorker, mailbox, mpmc, type MailboxConsumer, type MailboxView, type WorkerContext, type WorkerHandle } from", "import { defineWorker, mailbox, mpmc } from"],
  ["type Job = { numbers: number[]; resolve: (sum: number) => void; reject: (e: Error) => void };\ntype Member = { handle: WorkerHandle; results: MailboxConsumer };\n\n", ""],
  ["function jobWorker(ctx: WorkerContext) {", "function jobWorker(ctx) {"],
  ["function again(ticket: number) {", "function again(ticket) {"],
  ["const todo: Job[] = [];  ", "const todo = [];  "],
  ["const running = new Map<number, Job>();  ", "const running = new Map();  "],
  ["function onResult(view: MailboxView, offset: number) {", "function onResult(view, offset) {"],
  ["running.get(ticket)!.resolve(", "running.get(ticket).resolve("],
  ["function start(member: Member) {", "function start(member) {"],
  [".map((): Member => ({ handle: defineWorker(jobWorker), results: null! }));", ".map(() => ({ handle: defineWorker(jobWorker), results: null }));"],
  ["running.set(queue.ticket, todo.shift()!);", "running.set(queue.ticket, todo.shift());"],
  ["function sum(numbers: number[]): Promise<number> {", "function sum(numbers) {"],
  ["function replace(member: Member) {", "function replace(member) {"],
  ["running.get(t)!.reject(", "running.get(t).reject("],
];

test("README-3. test/types/readme-jobs.ts holds the two mpmc blocks as the README prints them, plus types", () => {
  assert.equal(jobBlocks.length, 2, "the quick start and replace() in the README");
  let ts = read("./types/readme-jobs.ts");
  for (const [typed, plain] of TYPED) {
    assert.equal(ts.split(typed).length, 2, "not in readme-jobs.ts once: " + typed);
    ts = ts.replace(typed, () => plain);
  }
  for (const b of jobBlocks) assert.ok(ts.includes(b.trimEnd()), "the copy differs: copy the README's block into test/types/readme-jobs.ts and add the types of TYPED");
});

// Runs both blocks as printed: 4 real worker threads, 1 + 64 jobs. The first worker that meets the job 5 tells the page and never
// returns, and the page calls the README's replace() for it. `isolated` false: a plain page, so messages on both lanes and the queue.
// `edits`: [text, other text], each in the README once. waitMs: how long to wait for the
// new worker to join. Returns what a user would see.
async function runJobs(isolated, edits = [], waitMs = 5000) {
  const real = { Blob: globalThis.Blob, Worker: globalThis.Worker, make: URL.createObjectURL, revoke: URL.revokeObjectURL };
  const coi = Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated");
  const sources = new Map(), once = new Int32Array(new SharedArrayBuffer(12)), out = { errors: [] };
  let urlN = 0, live = true;
  const until = async (cond, ms) => { const t0 = Date.now(); while (!cond() && Date.now() - t0 < ms) await new Promise((r) => setTimeout(r, 2)); return cond(); };
  // What a page would report as an uncaught error. The frame loop is the page's own, so no page can run on in another one's test.
  const attempt = (f) => { try { f(); return true; } catch (e) { out.errors.push(e.message); return false; } };
  const raf = (f) => { setTimeout(() => { if (live && !attempt(f)) raf(f); }, 1); };
  const prelude = 'const { parentPort, workerData } = require("node:worker_threads"); globalThis.once = workerData; globalThis.crossOriginIsolated = ' + isolated + ";" +
    "globalThis.self = { onmessage: null, close() { process.exit(); }, postMessage(d, t) { parentPort.postMessage(d, t); } };" +
    'parentPort.on("message", (d) => { if (self.onmessage) self.onmessage({ data: d }); });\n';
  globalThis.crossOriginIsolated = isolated;
  globalThis.Blob = class { constructor(parts) { this.src = parts.join(""); } };
  URL.createObjectURL = (b) => { const u = "blob:readme-jobs/" + ++urlN; sources.set(u, b.src); return u; };
  URL.revokeObjectURL = (u) => { sources.delete(u); };
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = null;
      this.thread = new Thread(prelude + sources.get(url), { eval: true, workerData: once });
      this.thread.on("message", (d) => { if (this.onmessage) attempt(() => this.onmessage({ data: d })); });
      this.thread.on("error", (e) => { out.errors.push("in a worker: " + e.message); });
    }
    postMessage(d, t) { this.thread.postMessage(d, t); }
    terminate() { this.onmessage = null; this.thread.terminate(); }
  };
  let page = null;
  try {
    const { defineWorker, mailbox, mpmc } = await import("../Worker.js");
    let src = jobBlocks.join("\n");
    const put = ([a, b]) => { assert.equal(src.split(a).length, 2, "anchor not found once: " + a); src = src.replace(a, () => b); };
    put(['import { defineWorker, mailbox, mpmc } from "@zakkster/lite-worker";', ""]);
    put(["      let sum = 0;", '      if (view[offset] === 5 && Atomics.exchange(once, 0, 1) === 0) { ctx.post("hangs"); for (;;); }\n      if (view[offset] === 1000) {\n        if (Atomics.add(once, 1, 1) === 3) Atomics.notify(once, 1);\n        for (let n; (n = Atomics.load(once, 1)) < 4;) if (Atomics.wait(once, 1, n, 4000) === "timed-out") return;\n      }\n      let sum = 0;']);
    edits.forEach(put);
    src = src.replace("const total = await sum(", () => "const total = sum(");
    page = new Function("defineWorker", "mailbox", "mpmc", "requestAnimationFrame", src + "\nreturn { queue, members, running, todo, total, sum, replace };")(defineWorker, mailbox, mpmc, raf);
    const { queue, members } = page;
    out.replaced = 0;
    members.forEach((m) => m.handle.on("hangs", () => { out.replaced++; page.replace(m); }));
    const jobs = Array.from({ length: 64 }, (_, i) => Array.from({ length: 1 + i % 4 }, (_, k) => i + k * 100));
    out.want = [6, ...jobs.map((j) => j.reduce((a, b) => a + b))];
    out.got = new Array(65).fill("nothing");
    [page.total, ...jobs.map(page.sum)].forEach((p, i) => p.then((v) => { out.got[i] = v; }, (e) => { out.got[i] = e.message; }));
    await until(() => out.errors.length > 0 || !out.got.includes("nothing"), 20000);
    await until(() => out.errors.length > 0 || (queue.held === 0 && queue.workers === 4), waitMs);
    // 4 jobs, and none ends before 4 workers have one each: so the new one takes a job and answers it.
    out.late = 0;
    for (let i = 0; i < 4; i++) page.sum([1000]).then((v) => { if (v === 1000) out.late++; }, () => {});
    await until(() => out.errors.length > 0 || (out.late === 4 && queue.held === 0), waitMs);
    Object.assign(out, { full: once[2], mode: queue.mode, pending: queue.pending, held: queue.held, workers: queue.workers, reissued: queue.reissued, dupes: queue.dupes, left: page.todo.length + page.running.size });
    return out;
  } finally {
    live = false;
    if (page) { page.queue.dispose(); page.members.forEach((m) => m.handle.destroy()); }
    globalThis.Blob = real.Blob; globalThis.Worker = real.Worker; URL.createObjectURL = real.make; URL.revokeObjectURL = real.revoke;
    if (coi) Object.defineProperty(globalThis, "crossOriginIsolated", coi); else delete globalThis.crossOriginIsolated;
  }
}

for (const [isolated, mode] of [[true, "shared"], [false, "transfer"]]) {
  test("README-4. mpmc, mode " + mode + ": 65 jobs, one worker hangs and is replaced, each job answers once with its own sum", async () => {
    const o = await runJobs(isolated);
    assert.deepEqual(o.errors, [], "nothing threw");
    assert.deepEqual(o.got, o.want, "every sum");
    assert.deepEqual([o.mode, o.replaced, o.pending, o.held, o.workers, o.left], [mode, 1, 0, 0, 4, 0], "mode, replaced, pending, held, workers, jobs left over");
    assert.ok(o.reissued >= 1, "the job of the lost worker was issued again");
    assert.equal(o.late, 4, "the new worker answers too");
  });

  test("README-5. mpmc, mode " + mode + ": a job that is given up is rejected by replace(), and the others answer", async () => {
    const o = await runJobs(isolated, [["{ maxReissues: 2 }", "{ maxReissues: 0 }"]]);
    assert.deepEqual(o.errors, []);
    assert.equal(o.got[6], "this job lost its worker too often", "job 5");
    // In "transfer" a job that was posted and not started counts too; inflight is 1 here, so there is none.
    assert.deepEqual(o.got.filter((_, i) => i !== 6), o.want.filter((_, i) => i !== 6));
    assert.deepEqual([o.pending, o.held, o.workers, o.left], [0, 0, 4, 0]);
  });

  test("README-6. mpmc, mode " + mode + ": the runs above fail without the check of settle(), and without the second join()", async () => {
    const twice = ["onRecord: onResult", "onRecord: (v, o) => { onResult(v, o); if (v[o + 1] === 6) onResult(v, o); }"];
    const a = await runJobs(isolated, [twice]);
    assert.deepEqual([a.errors, a.dupes >= 1], [[], true], "a result that comes twice is harmless");
    const b = await runJobs(isolated, [twice, ["  if (!queue.settle(ticket)) return;  ", "  queue.settle(ticket);  "]]);
    assert.match(b.errors.join(), /undefined/, "without the check the second result finds no job");
    const c = await runJobs(isolated, [["  start(member);                          // spawn()", "  { const j = queue.join; queue.join = () => {}; start(member); queue.join = j; }   // spawn()"]], 300);
    assert.deepEqual([c.replaced, c.workers], [1, 3], "without join() the new worker never pulls");
  });
}

for (const [isolated, mode] of [[true, "shared"], [false, "transfer"]]) {
  test("README-7. mpmc, mode " + mode + ": the lines for a full result lane, and for a worker without Atomics.waitAsync, run too", async () => {
    // A result lane of 1: a second result finds it full until the next frame, so again() and done() have work.
    const small = [["ctx.mailbox({ capacity: 64,", "ctx.mailbox({ capacity: 1,"], ["member.handle.mailbox({ capacity: 64,", "member.handle.mailbox({ capacity: 1,"],
      ["      setTimeout(again, 1, ticket);", "      Atomics.add(once, 2, 1); setTimeout(again, 1, ticket);"]];
    const byHand = ["  if (!jobs.watch())", "  Atomics.waitAsync = undefined;\n  if (!jobs.watch())"];
    for (const edits of [small, [byHand], [...small, byHand]]) {
      const o = await runJobs(isolated, edits);
      assert.deepEqual(o.errors, []);
      assert.deepEqual(o.got, o.want, "every sum");
      assert.deepEqual([o.pending, o.held, o.workers, o.left], [0, 0, 4, 0]);
      if (edits === small) assert.ok(o.full > 0, "a result found its lane full");
    }
  });
}

test("README-8. mpmc: a job that is too long is rejected, and the others answer", async () => {
  const o = await runJobs(true, [["const total = await sum([1, 2, 3]);", "const tooLong = sum([1, 2, 3, 4, 5]).then(() => 0, (e) => (e instanceof RangeError ? 6 : 0)), total = sum([1, 2, 3]).then((v) => tooLong.then((w) => v + w - 6));"]]);
  assert.deepEqual([o.errors, o.got, o.left], [[], o.want, 0]);
});

test("README-9. the credit for the ring, and the license notice, are where they have to be", () => {
  const link = "https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue";
  for (const f of ["Worker.js", "README.md", "llms.txt", "CHANGELOG.md"]) {
    const t = read("../" + f);
    assert.ok(t.includes("Dmitry Vyukov") && t.includes(link), f + " names Dmitry Vyukov and links his page");
  }
  const words = (t) => t.replace(/^ \* ?/gm, "").split(/\s+/).join(" ");
  const cut = (t) => { const a = t.indexOf("Copyright (c) 2010-2011 Dmitry Vyukov"), e = "expressed or implied, of Dmitry Vyukov."; assert.ok(a !== -1 && t.indexOf(e, a) !== -1); return t.slice(a, t.indexOf(e, a) + e.length); };
  assert.equal(cut(words(read("../README.md"))), cut(words(read("../Worker.js"))), "the notice, word for word");
});

test("README-10. the documented capacity of mpmc() is the engine's: 2 to 65,536", async () => {
  const section = (f, a, b) => { const t = read("../" + f), i = t.indexOf(a), j = t.indexOf(b, i); assert.ok(i !== -1 && j !== -1, f); return t.slice(i, j); };
  assert.match(section("README.md", "\n## mpmc", "\n## adoptCanvas"), /`capacity` \| required \| [^|]*a power of two, 2 to 65,536/);
  assert.match(section("llms.txt", "\n## mpmc", "\n## adoptCanvas"), /capacity \(unsettled jobs, a power of two, 2 to 65,536\)/);
  assert.match(section("Worker.d.ts", "interface MpmcLayout", "words: number"), /a power of two in \[2, 65536\]/);
  const { mpmc } = await import("../Worker.js");
  for (const mode of ["shared", "transfer"]) {
    for (const capacity of [2, 65536]) { const q = mpmc({ capacity, words: 1 }, { mode }); assert.equal(q.pending, 0); q.dispose(); }
    for (const capacity of [1, 131072]) assert.throws(() => mpmc({ capacity, words: 1 }, { mode }), /capacity/);
  }
});
