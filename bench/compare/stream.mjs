// Scenarios 3, 4 and 5 (PREREG.md), main -> worker, none of them timed: 3 the consumer stalls, 4 the worker ends mid-stream, 5 a page without COOP / COEP.
// The ends are the arm files of mailbox-ab and arms/; here is what both platforms do around them. consume() and stalled() know no platform: stall-child.mjs
// runs them in Node. The second half of the file is the page's: scenes.mjs takes `scenes`, a worker loads this file with "?worker" or through laneWorker().
//
// Every word of a record is its id. The consumer marks the id in `marks`, one byte per id and worker, after it has handled the record, and counts in `ctl`. Both
// are shared memory, so the count of a worker that was killed is known; in scenario 5 there is none, they are the worker's own and it answers "count" on a port.
// What a library does (a loss, a refusal, an error of its own) is a result. A throw out of here = the harness failed, or it cannot tell.
import { PACE_MS, PACE_RECORDS, cellById, orderOf } from "../mailbox-ab/cells.mjs";
import { SCENE_ARMS, loadArm } from "./arms/index.mjs";

const STREAM = ["mb-shared", "mb-transfer", "pm-clone", "rb", "sab", "comlink"];
const BY_CALL = ["comlink", "lw-call"];   // scenario 5: 100 calls instead of 1,000 records
export const SET = {
  3: { cell: "F1", stallMs: 6000, most: 1000000, burst: 1024 },                        // longer than sabcom's own timeout of 5 s
  4: { cell: "FR", total: 40000, endAt: 20000, quietMs: 3000 },                        // 1,000 records every 4 ms
  5: { cell: "F1", records: 1000, calls: 100, limitMs: 10000 }
};
const GIVE_UP_MS = 7000;                  // without progress; longer than sabcom's 5 s, so its error comes first
const START_MS = 15000;                   // for a worker to load and both ends to be ready
const SETTLE_MS = 100;                    // for messages that are on their way
const SAMPLE_MS = 100;
const ENOUGH = 16 * 1024 * 1024;          // what the control that keeps one object per record must show
const WARMUP = -1, PROBE = -2;            // ids of two records that are in no count
const AT = 500;                           // the record a defect sits on; cfg.at: another one, for checks/stream.mjs

const COUNT = 0, LAST = 1, MIXED = 2, TWICE = 3, DAMAGED = 4, BLOCK = 5, STALLED = 6, CLOSED = 7;   // LAST: the highest id that came, plus 1
export const CTL_WORDS = 8;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const textOf = (e) => String((e && e.message) || e);
// What the library threw, marked: scenario 4 makes a result of it, and of nothing else that is thrown.
const ofLibrary = (text, message = text) => Object.assign(new Error(message), { library: text });
function lib(fn) { try { return fn(); } catch (e) { throw ofLibrary(textOf(e)); } }
const num = (n) => String(n).replace(/\B(?=(\d{3})+$)/g, ",");

// lw-call: handle.call() and ctx.on(), for scenario 5.
const LW_CALL = {
  name: "lw-call", transport: "lite",
  consumer(env, cell, onRecord) {
    env.lite.on("record", (view) => { onRecord(view, 0, view.length); return view[0]; });
    return { ready: () => true, dispose() {} };
  },
  producer(env, cell) {
    const buf = new Int32Array(cell.n);
    return { buf, off: 0, awaited: true, ready: () => true, push: () => env.lite.call("record", buf), dispose() {} };
  }
};
export const armOf = async (name) => (name === "lw-call" ? LW_CALL : loadArm(name, SCENE_ARMS));
// libs: { module, dir }, as in mailbox-ab. The package's files are checked each time, in each thread.
export async function libsOf(arm, libs) { return arm.lib ? { [arm.lib]: await (await import(libs.module)).loadLib(libs.dir, arm.lib) } : null; }

async function until(cond, ms, what) {
  for (const t = performance.now(); !cond(); await sleep(5)) if (performance.now() - t > ms) throw new Error("no progress for " + ms + " ms: " + what);
}

// --- defects, for the controls and checks/stream.mjs -----------------------------------------------------
// On the producer's end: "drop", "drop-all", "keep"; "timeout": one write fails after 5 s, as sabcom's do; "mute": one answer never comes. Between the library and
// the consumer's count: "lose", "repeat", "swap", "damage", "throw"; "harness": the count itself throws. "silent": the worker does nothing; "no-script" (page): its file is not there.
function breakProducer(fault, end, turn, at = AT) {
  const push = end.push;
  if (fault === "drop") end.push = function (n) { return this.buf[this.off] === AT ? true : push.call(this, n); };
  if (fault === "drop-all") end.push = () => true;
  if (fault === "mute") end.push = function (n) { const got = push.call(this, n); return this.buf[this.off] === at ? new Promise(() => {}) : got; };
  if (fault === "timeout") {
    let once = false;
    end.push = function (n) {
      if (once || this.buf[this.off] !== at) return push.call(this, n);
      once = true;
      return new Promise((resolve, reject) => { setTimeout(() => reject(new Error("Write timeout waiting for channel space")), 5000); });
    };
  }
  if (fault === "keep") {                 // a queue of its user's: nothing is refused any more, and every record in it is an object
    const kept = [];
    end.push = function (n) {
      if (kept.length === 0 && push.call(this, n)) return true;
      kept.push({ id: this.buf[this.off], at: kept.length });
      return true;
    };
    end.finish = async function () {
      for (let i = 0, t = performance.now(); i < kept.length;) {
        this.buf.fill(kept[i].id, this.off, this.off + 4);
        if (push.call(this, 4)) { i++; t = performance.now(); continue; }
        if (performance.now() - t > GIVE_UP_MS) throw new Error("no progress for " + GIVE_UP_MS + " ms: the kept records do not go out");
        await new Promise(turn);
      }
    };
  }
  return end;
}
function breakConsumer(fault, at, deliver) {
  let held = null;
  if (fault === "lose") return (view, off, len) => { if (view[off] !== at) deliver(view, off, len); };
  if (fault === "repeat") return (view, off, len) => { const again = view[off] === at; deliver(view, off, len); if (again) deliver(view, off, len); };
  if (fault === "damage") return (view, off, len) => { if (view[off] !== at) { deliver(view, off, len); return; } const bad = view.slice(off, off + 4); bad[3] ^= 64; deliver(bad, 0, len); };
  if (fault === "throw") return (view, off, len) => { if (view[off] === at) throw new Error("thrown at " + at); deliver(view, off, len); };
  if (fault === "swap") return (view, off, len) => {
    if (view[off] === at) { held = view.slice(off, off + 4); return; }
    deliver(view, off, len);
    if (held !== null) { deliver(held, 0, len); held = null; }
  };
  return deliver;
}

// --- the consumer's end, in the worker -------------------------------------------------------------------
// host: { env, ctl, marks, ready(), close() }. cfg.closeAt: the thread closes itself when the library has handed over that many records.
export function consume(cfg, arm, { env, ctl, marks, ready, close, broken = () => {} }) {
  const own = (fn) => (view, off, len) => { try { fn(view, off, len); } catch (e) { broken(e); throw e; } };
  const cell = cellById(SET[cfg.scenario].cell), n = cell.n;
  let last = -1, arrived = 0;
  const deliver = breakConsumer(cfg.fault, cfg.at || AT, own((view, off, len) => {
    const id = view[off];
    if (cfg.fault === "harness" && id === (cfg.at || AT)) throw new Error("a fault of the harness at " + id);
    let whole = id >= 0 && id < marks.length && (len === undefined || len === n);
    for (let i = 1; i < n; i++) if (view[off + i] !== id) whole = false;
    if (!whole) { Atomics.add(ctl, DAMAGED, 1); return; }
    if (Atomics.add(marks, id, 1) !== 0) { Atomics.add(ctl, TWICE, 1); return; }
    Atomics.add(ctl, COUNT, 1);
    if (id < last) Atomics.store(ctl, MIXED, 1); else { last = id; Atomics.store(ctl, LAST, id + 1); }
  }));
  function stall() {
    const t = performance.now();
    Atomics.store(ctl, BLOCK, 1);
    Atomics.wait(ctl, BLOCK, 1, 5 * SET[3].stallMs);                                   // stalled() ends it; the limit is for a main thread that is gone
    Atomics.store(ctl, STALLED, Math.round(performance.now() - t));
  }
  const end = arm.consumer(env, cell, (view, off, len) => {
    if (view[off] === WARMUP) { setTimeout(stall, SETTLE_MS); return; }                // a turn of its own, after the library has answered
    if (view[off] === PROBE) return;
    deliver(view, off, len);
    if (++arrived === cfg.closeAt) { Atomics.store(ctl, CLOSED, 1); close(); }
  });
  const tick = () => { end.tick(); setTimeout(tick, PACE_MS); };                       // the application's own loop, as in FR
  (function look() {
    if (!end.ready()) { setTimeout(look, 5); return; }
    ready();
    if (typeof end.tick === "function") tick();
  })();
}

// --- the producer's end, on the main thread --------------------------------------------------------------
const CODES = ["OK", "FULL", "SLAB_EXHAUSTED", "SLOT_TOO_SMALL", "RETIRED", "REJECTED"];
// Offers one record. true: taken; false: no room; { told, text }: what else the library says; or a promise of one of them.
function ask(end, id) {
  end.buf.fill(id, end.off, end.off + 4);
  let got;
  try { got = end.push(4); } catch (e) {
    const m = /^push returned (\d)$/.exec(textOf(e));                                  // the arm file throws for every code but OK and FULL
    if (m === null) throw ofLibrary(textOf(e));
    return { told: "return value", text: "push() returned " + m[1] + " (mailbox." + CODES[m[1]] + ")" };
  }
  if (typeof got !== "object") return got !== false;
  return got.then(() => true, (e) => ({ told: "rejected promise", text: textOf(e) }));
}
// first: how many were taken before the first refusal, and how it was said; sign: the first thing said that is not "no room"; late: taken after `over`.
const sender = (end) => ({ end, taken: 0, pending: 0, late: 0, first: null, how: null, sign: null, refused: false, over: false });
// Offers records until `to` are taken or one is not. The next call offers that one again.
async function offer(s, to) {
  s.refused = false;
  while (s.taken < to && !s.over) {
    let got = ask(s.end, s.taken);
    if (typeof got.then === "function") {
      s.pending = 1;
      got = await got;
      s.pending = 0;
      if (s.over) { if (got === true) s.late++; return; }
    }
    if (got === true) { s.taken++; continue; }
    if (s.first === null) { s.first = s.taken; s.how = got === false ? { told: "return value", text: null } : got; }
    if (got !== false && s.sign === null) s.sign = got;
    s.refused = true;
    return;
  }
}

// Scenario 3. link: { ctl, env, ready() }; ready() is false until the consumer's end is, and throws when the worker has failed. sample(): null, or
// { rss, heap, external } in bytes. The worker blocks itself after one record that is not counted: by then every arm has run once and its window is open.
export async function stalled(cfg, arm, { ctl, env, ready }, sample) {
  const { stallMs, most, burst, cell } = SET[3], end = arm.producer(env, cellById(cell));
  await until(() => ready() && end.ready(), START_MS, "the two ends never got ready");
  for (const t = performance.now(); ;) {
    let got = ask(end, WARMUP);
    if (typeof got.then === "function") {                                              // a worker that is gone never answers
      const asked = got;
      got = null;
      asked.then((x) => { got = x; });
      await until(() => { ready(); return got !== null; }, START_MS, "the first record was never answered");
    }
    if (got === true) break;
    if (got !== false) throw new Error("the first record was not taken: " + got.text);
    if (performance.now() - t > START_MS) throw new Error("no progress for " + START_MS + " ms: the first record was never taken");
    await sleep(PACE_MS);
  }
  await until(() => { ready(); return Atomics.load(ctl, BLOCK) === 1; }, START_MS, "the worker was never blocked");
  await sleep(SETTLE_MS);
  const s = sender(breakProducer(cfg.fault, end, env.turn, cfg.at)), before = sample(), top = { ...before };
  const look = () => { const now = sample(); for (const k in top) if (now[k] > top[k]) top[k] = now[k]; };
  const watch = setInterval(look, SAMPLE_MS);
  const loop = (async () => {
    while (!s.over && s.taken < most) {
      await offer(s, Math.min(most, s.taken + burst));
      if (s.refused) await sleep(PACE_MS); else await new Promise(env.turn);
    }
  })();
  const broken = new Promise((resolve, reject) => { loop.catch(reject); });
  let taken = 0, pending = 0;
  try { await Promise.race([sleep(stallMs), broken]); } finally {
    clearInterval(watch);
    look();
    s.over = true;
    ({ taken, pending } = s);
    Atomics.store(ctl, BLOCK, 2);         // after an error too: Chromium ends a blocked worker only about 2 s after terminate()
    Atomics.notify(ctl, BLOCK);
  }
  await Promise.race([loop, sleep(GIVE_UP_MS)]);                                       // a call that was open can still be answered, or never
  if (typeof end.finish === "function") await end.finish();
  // By the highest id, not by count: one lost record must not cost 7 s.
  const want = taken + s.late;
  for (let seen = -1, t = performance.now(); Atomics.load(ctl, LAST) < want; await sleep(5)) {
    ready();
    const n = Atomics.load(ctl, COUNT);
    if (n !== seen) { seen = n; t = performance.now(); }
    if (performance.now() - t > GIVE_UP_MS) break;
  }
  await sleep(3 * SETTLE_MS);             // a repeated one would come now
  ready();
  end.dispose();
  if (Atomics.load(ctl, STALLED) < stallMs) throw new Error("the worker was blocked for " + Atomics.load(ctl, STALLED) + " ms, not " + stallMs);
  const mem = before === null ? null : { rss: top.rss - before.rss, heap: top.heap - before.heap, external: top.external - before.external };
  return {
    firstRefusal: s.first, told: s.how === null ? "not told" : s.how.told, error: s.how === null ? null : s.how.text, taken, pending,
    delivered: Atomics.load(ctl, COUNT), inOrder: Atomics.load(ctl, MIXED) === 0, twice: Atomics.load(ctl, TWICE), damaged: Atomics.load(ctl, DAMAGED), stallMs: Atomics.load(ctl, STALLED), mem
  };
}

// ------------------------------------------------------------------------------------- from here on: the page ---
function makeTurn() {                     // one turn of the event loop = one message to oneself
  const { port1, port2 } = new MessageChannel(), fns = [];
  port1.onmessage = () => { fns.shift()(); };
  return (fn) => { fns.push(fn); port2.postMessage(0); };
}
// postMessage as its user calls it: no second argument where there is nothing to transfer.
const rawPort = (target) => ({
  post: (msg, transfer) => { if (transfer === undefined) target.postMessage(msg); else target.postMessage(msg, transfer); },
  onmessage: (fn) => { target.onmessage = (ev) => fn(ev.data); },
  endpoint: target
});
const envOf = (libs, lite, port) => ({ dir: "mw", libs, lite, port, stallMs: GIVE_UP_MS, now: () => performance.now(), turn: makeTurn() });

// msg: { cfg, part: null | { ctl, marks }, out, libs }. out: { loaded }, { ready }, { error: text } or { count } go to main, "again" and "count" come from there.
export async function workerSide({ cfg, part, out, libs }, ctx) {
  if (cfg.fault === "silent") return;
  const fail = (e) => out.postMessage({ error: textOf(e) });
  self.addEventListener("error", (ev) => { ev.preventDefault(); fail(ev.error || ev.message); });
  self.addEventListener("unhandledrejection", (ev) => { ev.preventDefault(); fail(ev.reason); });
  let arm, env;
  try { arm = await armOf(cfg.arm); env = envOf(await libsOf(arm, libs), ctx, ctx === null ? rawPort(self) : null); } catch (e) { fail(e); return; }
  const { ctl, marks } = part || { ctl: new Int32Array(CTL_WORDS), marks: new Uint8Array(SET[5].records) };
  function build() {
    try { consume(cfg, arm, { env, ctl, marks, ready: () => out.postMessage({ ready: true }), close: () => self.close(), broken: (e) => out.postMessage({ harness: textOf(e) }) }); } catch (e) { fail(e); }
  }
  out.onmessage = (ev) => { if (ev.data === "again") build(); else out.postMessage({ count: { n: ctl[COUNT], inOrder: ctl[MIXED] === 0, twice: ctl[TWICE], damaged: ctl[DAMAGED] } }); };
  out.postMessage({ loaded: true });      // an error after this is the library's
  build();
}
if (import.meta.url.endsWith("?worker")) {
  self.onmessage = (ev) => { self.onmessage = null; workerSide(ev.data, null); };
}
// Serialized by defineWorker(): nothing from this module exists in it.
function laneWorker(ctx) {
  ctx.on("bench:run", function (msg) {
    import(msg.side).then(function (m) { return m.workerSide(msg, ctx); })
      .catch(function (e) { msg.out.postMessage({ error: String((e && e.message) || e) }); });
  });
}

// What every worker of one run needs. Its thread is ended on every path: the cleanup is there before the first one is started.
async function kitOf(cfg, env) {
  const arm = await armOf(cfg.arm), kit = { cfg, env, arm, libs: await libsOf(arm, env.libs), handle: null, link: null };
  if (arm.transport === "lite") {
    const { defineWorker, mailbox } = await import(env.engine);
    if (mailbox.OK !== 0 || mailbox.FULL !== 1 || mailbox.RETIRED !== 4 || mailbox.REJECTED !== 5) throw new Error("the codes of mailbox are not the ones this file names");
    kit.handle = defineWorker(laneWorker);
    kit.handle.on("error", (e) => kit.link.fail(e, true));
  }
  env.onCleanup(() => { if (kit.link !== null) { kit.link.end(); kit.link.out.close(); } if (kit.handle !== null) kit.handle.destroy(); });
  return kit;
}
// Starts a worker. With lite-worker it is always the same handle: after terminate() it can spawn() again.
function connect(kit, part) {
  const { port1, port2 } = new MessageChannel(), { cfg, env, arm, libs, handle } = kit;
  const link = { out: port1, loaded: false, ready: false, error: null, harness: null, told: false, count: null, buffer: null, lane: null, env: null, end: null };
  // event: it came to the main thread by itself. After the worker has closed itself that is how the producer is told, and no error.
  link.fail = (e, event) => { if (link.error === null) { link.error = textOf(e); link.told = event === true && part !== null && Atomics.load(part.ctl, CLOSED) === 1; } };
  const msg = { cfg, part, out: port2, libs: env.libs, side: new URL("./stream.mjs", import.meta.url).href };
  port1.onmessage = (ev) => { if (ev.data.error !== undefined) link.fail(ev.data.error); else Object.assign(link, ev.data); };
  kit.link = link;
  if (handle !== null) {
    link.end = () => { handle.terminate(); };
    handle.spawn();
    handle.post("bench:run", msg, [port2]);
    link.env = envOf(libs, { mailbox: (layout, options) => (link.lane = handle.mailbox(layout, options)), call: (type, data) => handle.call(type, data) }, null);
    return link;
  }
  const worker = new Worker(new URL(cfg.fault === "no-script" ? "./no-such-file.mjs" : "./stream.mjs?worker", import.meta.url), { type: "module" });
  link.end = () => { worker.terminate(); };
  worker.onerror = (ev) => link.fail(ev.message || "the worker's script did not load", true);
  worker.onmessageerror = () => link.fail("a message could not be read", true);
  worker.postMessage(msg, [port2]);
  const port = rawPort(worker), post = port.post;
  port.post = (m, transfer) => { if (typeof SharedArrayBuffer === "function" && m instanceof SharedArrayBuffer) link.buffer = m; post(m, transfer); };   // rb and sab: the channel
  link.env = envOf(libs, null, port);
  return link;
}
async function loaded(link) {
  await until(() => link.loaded || link.error !== null, START_MS, "the worker never started");
  if (!link.loaded) throw new Error("the worker did not start: " + link.error);
}
function alive(link) { if (link.error !== null) throw ofLibrary(link.error, "the worker failed: " + link.error); return link.ready; }

const newPart = (records) => ({ ctl: new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)), marks: new Uint8Array(new SharedArrayBuffer(records)) });

async function frame3(cfg, env) {
  const kit = await kitOf(cfg, env), part = newPart(SET[3].most), link = connect(kit, part);
  await loaded(link);
  env.progress("the worker is blocked for " + SET[3].stallMs / 1000 + " s");
  return stalled(cfg, kit.arm, { ctl: part.ctl, env: link.env, ready: () => alive(link) }, () => null);
}

// Scenario 4. What is left of a channel of ringbuf.js or sabcom is its buffer: the new end is built on that one, where the arm would ask the library for another.
function onOld(libs, buffer) {
  if (libs.sabcom) return { sabcom: { ...libs.sabcom, createBuffer: () => buffer } };
  return { ringbuf: { RingBuffer: class extends libs.ringbuf.RingBuffer { static getStorageForCapacity() { return buffer; } } } };
}
// The ids of what was taken, each counted once: first + second + lost === taken. A damaged record has no id that can be trusted, so its own is lost too.
export function tally(taken, one, two) {
  let first = 0, second = 0, lost = 0, twice = 0;
  for (let id = 0; id < taken; id++) {
    const a = Atomics.load(one, id), b = Atomics.load(two, id);
    if (a !== 0) first++; else if (b !== 0) second++; else lost++;
    if (a + b > 1) twice++;
  }
  return { first, second, lost, twice };
}
async function frame4(cfg, env) {
  const { total, endAt, quietMs } = SET[4], cell = cellById(SET[4].cell), kit = await kitOf(cfg, env), parts = [newPart(total), newPart(total)];
  const sum = (word) => Atomics.load(parts[0].ctl, word) + Atomics.load(parts[1].ctl, word), seen = () => sum(COUNT) + sum(TWICE) + sum(DAMAGED);
  const s = sender(null), closed = () => Atomics.load(parts[0].ctl, CLOSED) === 1, NEVER = "the two ends never got ready";
  let link = connect(kit, parts[0]), when = cfg.way === "a" || cfg.way === "b" ? "before the worker's end" : "with a worker that lives";
  await loaded(link);
  const build = (libs) => lib(() => breakProducer(cfg.fault, kit.arm.producer({ ...link.env, libs }, cell), link.env.turn, cfg.at)), both = (end) => () => alive(link) && lib(() => end.ready());
  // Throws what the library has said and nobody threw: an error in the worker or on the handle, a push that was not taken and not for want of room.
  function check() {
    if (link.error !== null && !link.told) throw ofLibrary(link.error);
    if (s.sign !== null && !closed()) throw ofLibrary(s.sign.text);
  }

  // 1,000 more records are due every 4 ms. true: `to` are taken; false: nothing was taken or delivered for 7 s.
  async function run(to) {
    let stop = false;
    const pump = async () => {
      for (let due = s.taken; s.taken < to && !s.over;) {
        due = Math.min(due + PACE_RECORDS, to);
        await offer(s, due);
        check();
        if (s.taken < to) await sleep(PACE_MS);
      }
      return true;
    };
    const watch = async () => {
      for (let n = -1, t = performance.now(); !stop; await sleep(20)) {
        check();
        const now = s.taken + seen();
        if (now !== n) { n = now; t = performance.now(); }
        if (performance.now() - t > GIVE_UP_MS) return false;
      }
      return false;
    };
    try { return await Promise.race([pump(), watch()]); } finally { stop = true; }
  }
  async function quiet() {
    s.over = true;
    for (let n = -1, t = performance.now(); performance.now() - t < quietMs; await sleep(20)) if (seen() !== n) { n = seen(); t = performance.now(); }
  }

  let again = "not tried", againText = null, told = null, error = null;
  async function whole() {
    s.end = build(kit.libs);
    await until(both(s.end), START_MS, NEVER);
    if (cfg.way !== "a") {
      if (cfg.way === "b") env.progress("close() in the worker at record " + num(endAt));
      await run(total);
      if (cfg.way === "b" && !closed()) throw new Error("the worker never closed itself: it got " + seen() + " records");
      return;
    }
    env.progress("terminate() after " + num(endAt) + " records");
    if (!(await run(endAt))) throw new Error("no progress for " + GIVE_UP_MS + " ms after " + s.taken + " records, before the worker's end");
    const old = link.buffer;
    link.end();
    when = "after the worker's end";
    // One more record on the old channel, in no count: does the producer's end say that the worker is gone? Nobody waits for the answer.
    const said = ask(s.end, PROBE), note = (x) => { if (typeof x === "object" && told === null) told = x; };
    if (typeof said.then === "function") said.then(note); else note(said);
    link.out.close();
    link = connect(kit, parts[1]);
    await loaded(link);
    when = "after the new worker's start";
    again = "new channel";
    let end = null;
    if (old !== null) {
      end = build(onOld(kit.libs, old));
      try {
        await until(both(end), START_MS, NEVER);
        if (link.buffer !== old) throw new Error("the old buffer was not handed on");
        again = "yes";
      } catch (e) {
        if (e.library === undefined) throw e;
        againText = "the old buffer in the new worker: " + e.library;
        end.dispose();
        end = null;
        link.error = null;
        link.ready = false;
        link.out.postMessage("again");
      }
    }
    if (end === null) { end = build(kit.libs); await until(both(end), START_MS, NEVER); }
    s.end = end;
    await run(total);
  }
  try { await whole(); await quiet(); check(); } catch (e) {
    s.over = true;
    if (e.library === undefined) throw e;
    error = { when, text: e.library };
    await quiet();
  }
  if (link.harness !== null) throw new Error("the harness failed in the worker: " + link.harness);

  const taken = s.taken + s.late, { first, second, lost, twice } = tally(taken, parts[0].marks, parts[1].marks);
  let left = null;
  if (again === "yes" && second === 0) again = "no";
  if (cfg.way === "b" && error === null) {
    told = s.sign || (link.told ? { told: "event", text: link.error } : null);
    // Not told, but not nothing either: a full lane and an open call look the same with a worker that is only slow.
    left = s.refused ? "only \"no room\", from " + num(taken) + " taken on" : s.pending === 1 ? "one call is open and stays open" + (Atomics.load(parts[0].marks, taken) === 0 ? "" : "; the worker has handled its record") : null;
  }
  return { taken, first, second, lost, twice, damaged: sum(DAMAGED), inOrder: sum(MIXED) === 0, told: told === null ? "not told" : told.told, toldText: told === null ? left : told.text, again, againText, error };
}

// Scenario 5. Whatever the library says after its files have loaded is the result; the producer's end comes first, so its error is the one quoted.
async function frame5(cfg, env) {
  const { records, calls, limitMs, cell } = SET[5], asked = BY_CALL.includes(cfg.arm) ? calls : records, kit = await kitOf(cfg, env), link = connect(kit, null);
  await loaded(link);
  const t0 = performance.now(), late = () => performance.now() - t0 > limitMs;
  let s = null, error = null, sent = false;
  const say = (verdict) => {
    const unanswered = s === null ? 0 : s.pending;                                     // a call or a write whose promise is still open
    if (s !== null) s.over = true;
    const mode = link.lane === null ? null : link.lane.mode, there = link.count || { n: 0, inOrder: true, twice: 0, damaged: 0 };
    return { verdict, error, moved: there.n, asked, unanswered, twice: there.twice, damaged: there.damaged, inOrder: there.inOrder, mode: mode === "shared" || mode === "transfer" ? mode : null };
  };
  async function send() {
    while (!(link.ready && s.end.ready())) { if (s.over) return; await sleep(5); }
    while (s.taken < asked && !s.over) {
      await offer(s, asked);
      if (s.sign !== null) throw new Error(s.sign.text);
      if (s.refused) await sleep(PACE_MS);
    }
    if (s.over) return;
    if (typeof s.end.finish === "function") await s.end.finish();
    sent = true;
  }
  try { s = sender(breakProducer(cfg.fault, kit.arm.producer(link.env, cellById(cell)), link.env.turn, cfg.at)); } catch (e) { error = textOf(e); return say("refuses"); }
  send().catch((e) => { if (error === null) error = textOf(e); });
  async function count() {
    const last = link.count;              // it stays if no newer one comes in time
    link.out.postMessage("count");
    while (link.count === last && link.error === null && !late()) await sleep(5);
    return link.count !== null && link.count.n >= asked;
  }
  for (;;) {
    const there = await count();
    if (error === null) error = link.error;
    if (error !== null) { await sleep(SETTLE_MS); if (link.harness !== null) throw new Error("the harness failed in the worker: " + link.harness); return say("refuses"); }
    if (there && sent) break;
    if (late()) return say("breaks");
    await sleep(20);
  }
  await sleep(3 * SETTLE_MS);             // a repeated one would come now
  await count();
  return say(link.count !== null && link.count.n === asked && link.count.inOrder && link.count.twice === 0 && link.count.damaged === 0 ? "works" : "breaks");
}

// --- the plans and the controls --------------------------------------------------------------------------
const CONTROLS = {
  3: [{ control: "drop-500", arm: "mb-shared", fault: "drop" }, { control: "keep-objects", arm: "mb-shared", fault: "keep" }],
  4: [{ control: "pm-drop", arm: "pm-clone", way: "b", fault: "lose" }, { control: "living", arm: "mb-shared" }, { control: "living-drop", arm: "mb-shared", fault: "drop" }],
  5: [{ control: "drop-all", arm: "pm-clone", fault: "drop-all" }]
};
const ARMS = { 3: STREAM, 4: STREAM, 5: ["mb-auto", ...STREAM, "lw-call"] };
const withClose = (cfg) => (cfg.way === "b" ? { ...cfg, closeAt: SET[4].endAt } : cfg);

function planOf(scenario, { smoke, arms, reps, isolated }) {
  for (const x of arms || []) if (!ARMS[scenario].includes(x)) throw new Error("arms: no '" + x + "' here (one of " + ARMS[scenario].join(", ") + ")");
  const own = arms === null ? ARMS[scenario] : ARMS[scenario].filter((a) => arms.includes(a)), rounds = reps === null ? (smoke ? 1 : 3) : reps;
  const ways = scenario === 4 ? ["a", "b"] : scenario === 5 ? [isolated ? "headers" : "plain"] : [null], runs = [];
  for (let rep = 0; rep < rounds; rep++) for (const arm of orderOf(own, rep)) for (const way of ways) runs.push(withClose({ scenario, arm, way, rep }));
  // The controls run whatever `arms` says. pm-drop is compared with pm-clone (b), so a plan without that arm gets one run of it.
  if (scenario === 4 && !own.includes("pm-clone")) runs.push(withClose({ scenario, arm: "pm-clone", way: "b", rep: 0 }));
  const controls = CONTROLS[scenario].filter((c) => c.control !== "keep-objects" || typeof document === "undefined").map((c) => withClose({ scenario, way: scenario === 5 ? ways[0] : null, rep: 0, ...c }));
  return { runs, controls, settings: { reps: rounds, arms: own, ...SET[scenario], cell: cellById(SET[scenario].cell), giveUpMs: GIVE_UP_MS } };
}

function judge(cfg, r, rows) {
  const no = (reason) => ({ caught: false, reason });
  if (r === null) return no(rows[rows.length - 1].reasons.map((x) => x.text).join("; "));
  if (cfg.control === "drop-500") {
    return { caught: r.taken - r.delivered === 1 && r.pending === 0 && r.twice === 0 && r.damaged === 0 && r.inOrder, reason: num(r.delivered) + " delivered of " + num(r.taken) + " taken, " + r.twice + " twice" + (r.inOrder ? "" : ", out of order") };
  }
  if (cfg.control === "keep-objects") {
    const heap = r.mem.heap + r.mem.external, mb = (n) => (n / 1048576).toFixed(1) + " MB";
    return { caught: heap >= ENOUGH && r.mem.rss >= ENOUGH && r.delivered === r.taken, reason: "heap and external grew by " + mb(heap) + ", RSS by " + mb(r.mem.rss) + " (needs " + mb(ENOUGH) + " each); " + num(r.delivered) + " delivered of " + num(r.taken) };
  }
  if (cfg.control === "drop-all") return { caught: r.verdict === "breaks" && r.moved === 0, reason: r.verdict + ", " + r.moved + " of " + num(r.asked) + " arrived" };
  const text = num(r.lost) + " lost of " + num(r.taken) + " taken, " + r.twice + " twice" + (r.error === null ? "" : ", " + r.error.when + ": " + r.error.text), whole = r.taken === SET[4].total && r.twice === 0 && r.damaged === 0 && r.inOrder && r.error === null;
  if (cfg.control === "living") return { caught: whole && r.lost === 0, reason: text };
  if (cfg.control === "living-drop") return { caught: whole && r.lost === 1, reason: text };
  const same = rows.filter((x) => x.type === "run" && x.arm === cfg.arm && x.way === cfg.way && x.valid && x.result.error === null).map((x) => x.result.lost);
  if (same.length === 0) return null;
  return { caught: whole && same.every((n) => n + 1 === r.lost), reason: text + "; without the drop " + [...new Set(same)].map(num).join(", ") };
}

const FRAMES = { 3: frame3, 4: frame4, 5: frame5 }, LIMITS = { 3: 150000, 4: 120000, 5: 60000 };
export const scenes = {};
for (const s of [3, 4, 5]) scenes[s] = { plan: (opts) => planOf(s, opts), frame: FRAMES[s], judge, timeoutMs: () => LIMITS[s] };
