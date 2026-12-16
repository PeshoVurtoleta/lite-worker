// Checks of the arms of ringbuf.js and sabcom, without side.mjs: a small driver of its own on real worker threads, and the
// producers' corners on one thread.   node bench/compare/checks/arms.mjs --libs <abs>
import assert from "node:assert/strict";
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { MessageChannel, Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { cellById } from "../../mailbox-ab/cells.mjs";
import { ARMS, loadArm } from "../arms/index.mjs";
import { loadLib } from "../libs.mjs";

const RECORDS = 50000, BURST = 1024, IDLE_MS = 300, STALL_MS = 10000;
const MINE = ["rb", "rb-batch", "sab", "sab-batch", "sab-sync", "sab-sync-batch"];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function envOf(dir, lib, module, post, onmessage) {
  const env = { dir, libs: { [lib]: module }, stallMs: STALL_MS, turns: 0, now: () => performance.now(), port: { post, onmessage } };
  env.turn = (fn) => { env.turns++; setImmediate(fn); };
  return env;
}
async function until(cond, what) {
  for (const t = performance.now(); !cond(); await sleep(1)) if (performance.now() - t > STALL_MS) throw new Error("stuck: " + what);
}

// ctl: 0 the consumer is ready, 1 sent + 1, 2 the consumer has finished.
async function produce(env, cell, arm, ctl, cfg) {
  const end = arm.producer(env, cell), n = cell.n;
  await until(() => end.ready() && Atomics.load(ctl, 0) === 1, "ready, producer");
  await sleep(IDLE_MS);                   // longer than sabcom's read timeout: an empty channel is not the end
  let id = 0, held = false, refused = 0, promises = 0;
  while (id < RECORDS) {
    for (let left = Math.min(BURST, RECORDS - id); left > 0; left--) {
      if (!held) for (let i = 0; i < n; i++) end.buf[end.off + i] = id;
      held = false;
      const got = id === cfg.drop ? true : end.push(n);
      if (got instanceof Promise) { assert.equal(end.awaited, true, "a promise from an end that is not awaited"); promises++; assert.equal(await got, undefined); }
      else if (got === false) { held = true; refused++; break; } else assert.equal(got, true);
      id++;
    }
    const flushed = end.flush ? end.flush() : undefined;
    if (flushed instanceof Promise) { assert.equal(end.awaited, true, "a promise from an end that is not awaited"); await flushed; }
    await (cell.load === "paced" ? sleep(1) : new Promise(setImmediate));
  }
  if (end.finish) await end.finish();
  Atomics.store(ctl, 1, id + 1);
  await until(() => Atomics.load(ctl, 2) === 1, "the consumer's end");
  return { end, seen: { refused, promises, awaited: end.awaited === true } };
}
async function consume(env, cell, arm, ctl) {
  const n = cell.n;
  let next = 0, bad = "";
  const end = arm.consumer(env, cell, (view, off, len) => {
    for (let i = 0; i < n; i++) if (view[off + i] !== next && bad === "") bad = "record " + next + ", word " + i + " is " + view[off + i];
    if (len !== undefined && len !== n && bad === "") bad = "record " + next + " has the length " + len;
    next++;
  });
  await until(() => end.ready(), "ready, consumer");
  let ticking = cell.load === "paced";
  if (ticking) { const tick = () => { if (!ticking) return; if (end.tick) end.tick(); setTimeout(tick, 4); }; tick(); }
  Atomics.store(ctl, 0, 1);
  let total = 0;
  await until(() => (total = Atomics.load(ctl, 1) - 1) >= 0, "the producer's end");
  await until(() => next >= total || bad !== "", "records").catch(() => { bad = "delivered " + next + " of " + total; });
  await sleep(30);                        // nothing may come after the end
  ticking = false;
  Atomics.store(ctl, 2, 1);
  return { end, seen: { delivered: next, total, bad, tick: typeof end.tick === "function" } };
}
// A loop that goes on after dispose() would take turns, or keep the worker alive.
async function side(cfg, main, env, ctl) {
  const arm = await loadArm(cfg.arm), cell = cellById(cfg.cell);
  assert.ok(arm.supports(cell));
  const { end, seen } = await ((cfg.dir === "mw") === main ? produce : consume)(env, cell, arm, ctl, cfg);
  end.dispose();
  await sleep(40);
  const t = env.turns;
  await sleep(20);
  if (env.turns !== t) throw new Error("the end still runs after dispose()");
  return seen;
}

if (!isMainThread) {
  const { cfg, ctl, out } = workerData, arm = await loadArm(cfg.arm);
  const env = envOf(cfg.dir, arm.lib, await loadLib(cfg.libs, arm.lib), (m, t) => parentPort.postMessage(m, t), (fn) => parentPort.on("message", fn));
  let said;
  try { said = await side(cfg, false, env, new Int32Array(ctl)); } catch (e) { said = { error: String(e.stack || e) }; }
  out.postMessage(said);
  out.close(); parentPort.close();        // and then the thread must end by itself
} else {
  const at = process.argv.indexOf("--libs"), DIR = at < 0 ? undefined : process.argv[at + 1];
  let failed = 0;
  const check = async (name, fn) => {
    try { const said = await fn(); process.stdout.write("ok    " + name + (said ? " -- " + said : "") + "\n"); }
    catch (e) { failed++; process.stdout.write("FAIL  " + name + " -- " + e.message + "\n"); }
  };
  async function pair(cfg) {
    const ctl = new SharedArrayBuffer(12), { port1, port2 } = new MessageChannel(), arm = await loadArm(cfg.arm);
    const worker = new Worker(new URL(import.meta.url), { workerData: { cfg: { ...cfg, libs: DIR }, ctl, out: port2 }, transferList: [port2] });
    const died = new Promise((_, no) => worker.on("error", no)), ended = new Promise((yes) => worker.on("exit", yes));
    try {
      const other = new Promise((yes) => port1.once("message", yes));
      const env = envOf(cfg.dir, arm.lib, await loadLib(DIR, arm.lib), (m, t) => worker.postMessage(m, t), (fn) => worker.on("message", fn));
      const [mine, theirs] = await Promise.race([Promise.all([side(cfg, true, env, new Int32Array(ctl)), other]), died]);
      if (theirs.error) throw new Error("worker: " + theirs.error);
      const code = await Promise.race([ended, sleep(2000).then(() => "still alive")]);
      assert.equal(code, 0, "the worker did not end by itself: " + code);
      return cfg.dir === "mw" ? { p: mine, c: theirs } : { p: theirs, c: mine };
    } finally { port1.close(); await worker.terminate(); }
  }

  await check("registry: every arm loads under its name, in the agreed order", async () => {
    assert.deepEqual(Object.keys(ARMS), ["mb-shared", "mb-shared-aa", "mb-shared-slow", "mb-transfer", "pm-clone", "pm-batch", "idle", ...MINE]);
    for (const name of Object.keys(ARMS)) {
      const arm = await loadArm(name);
      assert.ok(arm.supports(cellById("FR"))); assert.equal(arm.supports(cellById("F1")), name !== "idle");
      assert.deepEqual(arm.dirs || ["mw", "wm"], name.startsWith("sab-sync") ? ["mw"] : ["mw", "wm"]); assert.equal(arm.nodeOnly, name.startsWith("sab-sync"));
      if (MINE.includes(name)) assert.ok(arm.bounded && arm.transport === "raw" && !arm.supports(cellById("S64-4K-full")));
    }
    await assert.rejects(loadArm("toString"), /unknown arm/);
  });
  for (const arm of MINE) for (const cell of ["F1", "FR"]) for (const dir of (await loadArm(arm)).dirs || ["mw", "wm"]) {
    await check("moves " + RECORDS + " records in order: " + arm + " " + cell + " " + dir, async () => {
      const { p, c } = await pair({ arm, cell, dir, drop: -1 });
      assert.equal(c.bad, ""); assert.deepEqual([c.total, c.delivered], [RECORDS, RECORDS]);
      const sab = arm.startsWith("sab"), awaits = (arm === "sab" || arm === "sab-batch") && dir === "mw";
      assert.equal(p.awaited, awaits); assert.equal(c.tick, !sab && cell === "FR");
      assert.equal(p.promises, awaits ? (arm === "sab" ? RECORDS : cell === "F1" ? Math.floor(RECORDS / 256) : p.promises) : 0);
      if (sab) assert.equal(p.refused, 0);
    });
  }
  for (const arm of MINE) await check("control: one record left out is seen, " + arm, async () => {
    const { c } = await pair({ arm, cell: "F1", dir: "mw", drop: 500 }).catch((e) => { throw new Error("the driver broke: " + e.message); });
    assert.match(c.bad, /^record 500, word 0 is /);
  });

  // Both ends of a ring on one thread, the port in between as two functions.
  const RB = await loadLib(DIR, "ringbuf");
  async function ringPair(name, module = RB) {
    const arm = await loadArm(name), cell = { ...cellById("F1"), load: "paced" };      // paced: the consumer pops when tick() says so
    let toMain = null, toWorker = null;
    const main = envOf("mw", "ringbuf", module, (m) => toWorker(m), (fn) => { toMain = fn; });
    const worker = envOf("mw", "ringbuf", module, (m) => toMain(m), (fn) => { toWorker = fn; });
    const got = [], p = arm.producer(main, cell);
    const c = arm.consumer(worker, cell, (view, off, len) => { assert.equal(len, 4); got.push(view[off]); for (let i = 1; i < 4; i++) assert.equal(view[off + i], view[off]); });
    assert.equal(c.ready(), true); assert.equal(p.ready(), true);
    let id = 0, held = false;
    const offer = () => { if (!held) p.buf.fill(id, p.off, p.off + 4); const ok = p.push(4); held = !ok; if (ok) id++; return ok; };
    const inOrder = (n) => { assert.equal(got.length, n); for (let i = 0; i < n; i++) assert.equal(got[i], i); };
    return { p, c, main, offer, inOrder, taken: () => id };
  }
  await check("rb: a full ring says false, takes whole records only, loses none", async () => {
    const t = await ringPair("rb");
    for (let round = 1; round <= 9; round++) {                 // 4097 words in the ring: a record crosses its end in every round
      while (t.offer());
      assert.equal(t.taken(), round * 1024);
      for (let i = 0; i < 3; i++) assert.equal(t.offer(), false);
      t.c.tick(); t.inOrder(round * 1024);
    }
    for (const part of [1, 2, 3]) {
      const torn = await ringPair("rb", { RingBuffer: class extends RB.RingBuffer { push() { return part; } } });
      assert.throws(() => torn.offer(), new RegExp("took " + part + " of the 4"));
    }
  });
  await check("rb-batch: a batch that fits in part is finished next, and finish() leaves the refused record out", async () => {
    const t = await ringPair("rb-batch");
    for (let i = 0; i < 100; i++) assert.equal(t.offer(), true);
    t.c.tick(); t.inOrder(0);             // not a whole batch yet
    t.p.flush(); t.p.flush(); t.c.tick(); t.inOrder(100);
    for (let i = 0; i < 100; i++) t.offer();
    t.p.flush();
    while (t.offer());                    // 100 + 3 x 256 are in, 156 of the next 256 fit
    assert.equal(t.taken(), 100 + 100 + 4 * 256 - 1);
    const at = [t.p.buf, t.p.off];
    assert.equal(t.offer(), false); t.p.flush(); assert.deepEqual([t.p.buf, t.p.off], at);
    let done = false;
    const end = t.p.finish().then(() => { done = true; });
    await sleep(10); assert.equal(done, false);
    t.c.tick(); t.inOrder(200 + 4 * 256 - 100);
    await end; t.c.tick(); t.inOrder(t.taken());
  });
  await check("rb-batch: after a partial push the next offer sends the rest once", async () => {
    const t = await ringPair("rb-batch");
    for (let round = 0; round < 50; round++) { while (t.offer()); if (round % 3 === 0) t.p.flush(); t.c.tick(); }
    while (t.taken() % 256 !== 7) if (!t.offer()) t.c.tick();
    await t.p.finish(); t.c.tick(); t.inOrder(t.taken());
    assert.ok(t.taken() > 50 * 1000);
  });
  await check("rb-batch: finish() gives up when nobody reads", async () => {
    const t = await ringPair("rb-batch");
    while (t.offer());
    t.main.stallMs = 30;
    await assert.rejects(t.p.finish(), /no progress for 30 ms/);
  });
  await check("sabcom: how many messages 512 records make, and how long each is", async () => {
    for (const name of MINE.filter((x) => x.startsWith("sab"))) for (const dir of (await loadArm(name)).dirs) {
      const sizes = [], note = (d) => { sizes.push(d.length); };
      let toWorker = null;
      const env = { dir, port: { post() { toWorker(new SharedArrayBuffer(16)); }, onmessage(fn) { toWorker = fn; } }, libs: { sabcom: { createBuffer: () => null, open: () => ({ writeSync: note, async write(d) { note(d); } }) } } };
      const end = (await loadArm(name)).producer(env, cellById("F1"));
      end.ready();
      for (let i = 0; i < 512; i++) await end.push(4);
      assert.deepEqual(sizes, name.endsWith("-batch") ? [4096, 4096] : Array(512).fill(16), name + " " + dir);
    }
  });
  // The consumer of sab against a channel that follows a script: a number is a message of one record, a text is an error. The channel has only
  // the read of that thread: readSync() on the worker (mw), read() on the main thread (wm). -> how long each read was allowed to wait, the
  // reads in each turn of the event loop, the ids, and the error that ended it.
  async function play(dir, script) {
    const sab = new SharedArrayBuffer(65536), view = new Int32Array(sab), queue = [], out = { waits: [], turns: [], got: [], error: "" };
    const next = (o) => {
      assert.ok(out.waits.length < script.length, "read again after the end");
      const x = script[out.waits.length];
      out.waits.push(o.timeout); out.turns[out.turns.length - 1]++;
      if (typeof x === "string") throw new Error(x);
      view.fill(x, 8, 12); return new Uint8Array(sab, 32, 16);
    };
    const channel = dir === "mw" ? { readSync: next, close() {} } : { async read(o) { return next(o); }, close() {} };
    let toWorker = null;
    const env = { dir, turn: (fn) => queue.push(fn), port: { post() { toWorker(sab); }, onmessage(fn) { toWorker = fn; } }, libs: { sabcom: { createBuffer: () => sab, open: () => channel } } };
    const c = (await loadArm("sab")).consumer(env, cellById("F1"), (words, off) => out.got.push(words[off]));
    c.ready(); assert.equal(c.ready(), true);
    while (queue.length !== 0) {
      out.turns.push(0);
      try { const r = queue.shift()(); if (r instanceof Promise) r.catch((e) => { out.error = e.message; }); } catch (e) { out.error = e.message; }
      await new Promise(setImmediate);      // a read that never waits is through before this
    }
    return out;
  }
  const GONE = "Peer channel is closed";
  for (const dir of ["mw", "wm"]) {
    await check("sab " + dir + ": a short wait until the first message, the long one after it; a message behind the first 'closed' is read, the second ends it", async () => {
      assert.deepEqual(await play(dir, ["Read timeout", "Read timeout", 0, "Read timeout", 1, GONE, 2, 3, GONE]), { waits: [20, 20, 20, 250, 250, 250, 250, 250, 250], turns: [1, 1, 2, 2, 3], got: [0, 1, 2, 3], error: "" });
      assert.deepEqual((await play(dir, ["Channel is closed", "Channel is closed"])).waits, [20, 20]);
    });
    await check("sab " + dir + ": 1024 messages in a turn of the event loop, then the next turn", async () => {
      const ids = Array.from({ length: 2500 }, (_, i) => i), { turns, got, error } = await play(dir, [...ids, GONE, GONE]);
      assert.deepEqual([turns, got, error], [[1024, 1024, 453, 1], ids, ""]);
    });
    await check("sab " + dir + ": a message that was lost half-way and an unknown error are no end", async () => {
      for (const text of ["Read timeout waiting for segment", "Peer channel closed while receiving message", "Invalid descriptor"]) assert.deepEqual(await play(dir, [0, text]), { waits: [20, 250], turns: [2], got: [0], error: text });
    });
  }
  await check("an arm without its library, or with a changed copy of it, does not run", async () => {
    const tmp = mkdtempSync(join(tmpdir(), "compare-arms-"));
    try {
      for (const [name, file] of [["ringbuf", "dist/index.mjs"], ["sabcom", "build/index.js"]]) {
        cpSync(join(DIR, name), join(tmp, name), { recursive: true });
        const b = readFileSync(join(tmp, name, file));
        b[b.length - 2] ^= 1; writeFileSync(join(tmp, name, file), b);
        await assert.rejects(loadLib(tmp, name), /^Error: refused: [^]*npm pack/);
      }
    } finally { rmSync(tmp, { recursive: true }); }
    for (const name of MINE) { const arm = await loadArm(name); assert.throws(() => arm.producer({ dir: "mw", port: {} }, cellById("F1")), /env\.libs\.\w+ is missing/); }
  });
  process.stdout.write(failed === 0 ? "checks/arms.mjs: all passed\n" : "checks/arms.mjs: " + failed + " FAILED\n");
  process.exit(failed === 0 ? 0 : 1);     // after a failure an end may still run here
}
