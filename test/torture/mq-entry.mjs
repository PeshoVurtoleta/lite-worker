// test/torture/mq-entry.mjs -- the worker thread of the mpmc() tiers M11 to M13, and what
// both sides of it share: the control words, the word classes, the Atomics shim, the job
// payload and the worker's own code (crewWorker). mq-lib.mjs has main's side (Crew).
//
// The thread evaluates the source that defineWorker() built, UNCHANGED, as
// new Function("self", "Atomics", source): `self` is the bridge of harness.mjs plus
// self.lab, `Atomics` is a shim. Every call of the shim reaches the real Atomics with the
// same arguments. In between it names the word that was touched (a class, below), counts
// it, and at the nth match of an armed trigger, before or after the real call, it ends the
// thread, holds it, or runs one command. So a death or a pause sits at one exact step of
// the engine, and the engine's text has no hook in it.
//
// How a word is recognized: the queue's memory by its byteLength (Crew refuses a layout
// whose size another SharedArrayBuffer of the test has), the index by the layout of
// mpmc-rig.mjs, written from the contract. A job's three own steps are Atomics calls too:
// its count in the test's SharedArrayBuffer (job.run), a count before its result (job.mid)
// and the TAIL store of the result lane (job.result). So is the end of the command watchOn
// (cmd.step), where a member can be held with no engine code on its stack.
//
// What it cannot see: a plain write (LENGTH, payload, the ticket in a cell) has no class,
// so nothing can stop between two of them; and an engine step that uses no Atomics call.
// A thread that is held blocks in Atomics.wait: it runs no message and no promise job, as
// a thread that the host does not schedule. Between two threads that both run, the order
// is the host's.

import { isMainThread, parentPort, workerData } from "node:worker_threads";
import { installSelfShim, xorshift32 } from "./harness.mjs";
import * as R from "../tools/mpmc-rig.mjs";

// ---------------------------------------------------------------------------
// Word classes. "claim" is a CAS on DEQ that won, so it has no "before": use deq.cas.
// cell.*: the seq word of a cell. owner.*: a store by its sign. job.* and cmd.* are the test's.
// ---------------------------------------------------------------------------
export const CLASSES = Object.freeze([
  "deq.load", "deq.cas", "claim", "deq.store", "enq.load", "enq.cas",
  "cell.load", "cell.store",
  "owner.load", "owner.take", "owner.mark", "owner.zero",
  "epoch.load", "epoch.cas", "epoch.store", "epoch.notify", "epoch.wait",
  "waiters.load", "waiters.add", "waiters.sub", "state.load", "state.store",
  "job.run", "job.mid", "job.result", "cmd.step",
]);
const K = Object.freeze(Object.fromEntries(CLASSES.map((name, i) => [name, i])));

// Control words of one thread (an Int32Array of its own per thread, so a thread that is
// still ending never writes into its successor's).
export const CTL_WORDS = 257;   // odd, so its size is never that of a queue or a lane
export const C = Object.freeze({
  PAUSED: 0,    // the trigger slot + 1 that holds the thread, 0: none. Main stores 0 and notifies
  EXIT: 1,      // 1: a trigger is ending this thread (stored before the exit)
  RUNS: 2,      // executions of the job handler
  WRONG: 3,     // payload checks that failed (before or after the async step)
  MID: 4,       // checks after the async step
  MODE: 5,      // an index in MODES, read when a job starts
  CALLS: 6,     // Atomics calls on the queue's memory
  SENT: 7,      // results pushed
  OPEN: 8,      // executions that are not over
  WATCH: 9,     // the word of the command watchOn: main stores 1 and notifies
  STEP: 10,     // watchOn commands that have come to their end
  TRIG: 16,     // TRIG_N triggers of TRIG_W words
  COUNT: 64,    // one count per class
});
export const TRIG_N = 4, TRIG_W = 10;
export const T = Object.freeze({ ON: 0, CLS: 1, N: 2, AFTER: 3, DO: 4, ARG: 5, GEN: 6, OPEN: 7, SEEN: 8, FIRED: 9 });
export const DO_EXIT = 1, DO_PAUSE = 2, DO_CMD = 10;   // DO_CMD + an index in CMDS
export const EXIT_CODE = 9;

// The handler of a job, chosen per member.
//   finish  the result, then return undefined: the engine marks the job
//   async   0 to 3 turns of the event loop, the second payload check, the result, done()
//   mixed   finish, and every 8th job async
//   stay    return true, no result: the commands read / send / done / finish go on with it
//   send    the result, then stay
//   write   overwrite the view, then stay
export const MODES = Object.freeze(["finish", "async", "mixed", "stay", "send", "write"]);

// What a member does on request: Crew.cmd(), Crew.post(), or a trigger's `run`.
export const CMDS = Object.freeze(["open", "watch", "unwatch", "drain", "dispose", "read", "send", "done", "finish", "state", "close", "watchOn"]);

/** Word k of job j. k = 0 is the job's number; a slot that was never written fails word 1. */
export function word(j, k, type) {
  if (k === 0) return j;
  return type === "f64" ? j + k / 8 + 0.0625 : Math.imul(j + 1, 0x01000193) ^ Math.imul(k, 0x5a5a5a5b);
}

// ---------------------------------------------------------------------------
// The shim.
// ---------------------------------------------------------------------------
/** The class of a call `kind` on Int32 word i of the queue's memory, or -1. v: the value stored. */
function classOf(kind, i, v, cap, TW, SW) {
  switch (i) {
    case R.DEQ: return kind === "load" ? K["deq.load"] : kind === "compareExchange" ? K["deq.cas"] : kind === "store" ? K["deq.store"] : -1;
    case R.ENQ: return kind === "load" ? K["enq.load"] : kind === "compareExchange" ? K["enq.cas"] : -1;
    case R.EPOCH: return kind === "load" ? K["epoch.load"] : kind === "compareExchange" ? K["epoch.cas"] : kind === "store" ? K["epoch.store"]
      : kind === "notify" ? K["epoch.notify"] : kind === "waitAsync" ? K["epoch.wait"] : -1;
    case R.WAITERS: return kind === "load" ? K["waiters.load"] : kind === "add" ? K["waiters.add"] : kind === "sub" ? K["waiters.sub"] : -1;
    case R.STATE: return kind === "load" ? K["state.load"] : kind === "store" ? K["state.store"] : -1;
  }
  if (i >= R.CELLS && i < R.CELLS + 2 * cap) return (i & 1) !== 0 ? -1 : kind === "load" ? K["cell.load"] : kind === "store" ? K["cell.store"] : -1;
  if (i >= TW && (i - TW) % SW === 0) {
    return kind === "load" ? K["owner.load"] : kind !== "store" ? -1 : v > 0 ? K["owner.take"] : v < 0 ? K["owner.mark"] : K["owner.zero"];
  }
  return -1;
}

const KINDS = ["load", "store", "add", "sub", "compareExchange", "notify", "waitAsync"];

/**
 * The functions of `real` (an object with the Atomics functions), each of which calls
 * hit(class, after, array) before and after the real call. layout: { capacity, words, type }.
 * own(kind, array, i): the class of a call on any other memory, or -1. touch(): once per call
 * on the queue's memory.
 */
export function shimAtomics(real, layout, hit, own, touch) {
  const g = R.geometry(layout.capacity, layout.words, layout.type), TW = g.T >> 2, SW = g.stride >> 2;
  const out = {};
  for (const name of Object.getOwnPropertyNames(Atomics)) {
    const f = real[name];
    if (typeof f !== "function") continue;
    if (!KINDS.includes(name)) { out[name] = (...a) => f.apply(Atomics, a); continue; }
    out[name] = function (h, i, a, b) {
      const n = arguments.length;
      const mine = h.buffer.byteLength === g.bytes;
      const cls = mine ? classOf(name, i, a, layout.capacity, TW, SW) : own(name, h, i);
      if (mine) touch();
      if (cls >= 0) hit(cls, 0, h);
      const r = n === 2 ? f.call(Atomics, h, i) : n === 3 ? f.call(Atomics, h, i, a) : f.call(Atomics, h, i, a, b);
      if (cls >= 0) {
        hit(cls, 1, h);
        if (cls === K["deq.cas"] && r === a) hit(K["claim"], 1, h);
      }
      return r;
    };
  }
  return out;
}

export const classIndex = (name) => {
  const i = CLASSES.indexOf(name);
  if (i < 0) throw new Error("mq: no word class '" + name + "' (" + CLASSES.join(", ") + ")");
  return i;
};

// ---------------------------------------------------------------------------
// The user code of a member. It goes through defineWorker(), so it is serialized: only
// its argument, `self`, `Atomics` (the shim) and worker globals. It runs one or more
// queue ends in turn and one result lane; a result is { ticket, job, bad, member }.
// ---------------------------------------------------------------------------
export function crewWorker(ctx) {
  var lab = self.lab, cfg = lab.cfg, ctl = lab.ctl, runs = lab.runs, C = lab.C;
  var q = null, opened = [], rec = new Int32Array(4);
  // Made first: main's consumer may be there already, or comes later.
  var lane = ctx.mailbox({ capacity: cfg.laneCap, words: 4, type: "i32" }, { role: "producer", id: cfg.laneId, mode: "shared" });

  function good(e) {
    if (e.n !== cfg.layout.words || !(e.j >= 0 && e.j < cfg.jobs && (e.j | 0) === e.j)) return false;
    for (var k = 0; k < e.n; k++) if (e.v[e.o + k] !== lab.word(e.j, k, cfg.layout.type)) return false;
    return true;
  }
  function check(e) { if (!good(e) && !e.bad) { e.bad = true; ctl[C.WRONG]++; } }
  function mid(e) { check(e); Atomics.add(ctl, C.MID, 1); }
  function send(e) {
    rec[0] = e.t; rec[1] = e.j; rec[2] = e.bad ? 1 : 0; rec[3] = cfg.member;
    var r = lane.push(rec, 0);
    if (r === 0) ctl[C.SENT]++;
    else if (r !== 4) throw new Error("mq: the result lane refused a result (code " + r + ")");   // 4: main has ended the lane
  }
  function shut(e) {
    var i = opened.indexOf(e);
    if (i >= 0) { opened.splice(i, 1); ctl[C.OPEN] = opened.length; }
  }
  function over(e) { shut(e); e.q.done(e.t); }

  function onJob(v, o, n, t) {
    var e = { q: q, t: t, v: v, o: o, n: n, j: v[o], bad: false }, mode = lab.MODES[Atomics.load(ctl, C.MODE)];
    opened.push(e); ctl[C.OPEN] = opened.length;
    ctl[C.RUNS]++;
    check(e);
    // Out of range (a wrong payload): counted in the word behind the last job.
    var at = e.j >= 0 && e.j < cfg.jobs ? e.j | 0 : cfg.jobs;
    Atomics.or(runs, cfg.jobs + 1 + at, 1 << cfg.member);
    Atomics.add(runs, at, 1);                       // job.run
    if (mode === "mixed") mode = (e.j & 7) === 0 ? "async" : "finish";
    if (mode === "async") {
      var turns = (lab.rnd() * 4) | 0;
      (function step() {
        if (turns-- > 0) { setImmediate(step); return; }
        mid(e); send(e); over(e);
      })();
      return true;
    }
    if (mode === "finish") { mid(e); send(e); shut(e); return undefined; }
    if (mode === "send") { mid(e); send(e); }
    if (mode === "write") for (var k = 0; k < n; k++) v[o + k] = -99;
    return true;
  }

  function find(t) {                                 // the newest open execution, or the one of ticket t
    for (var i = opened.length - 1; i >= 0; i--) if (t === undefined || opened[i].t === t) return opened[i];
    throw new Error("mq: member " + cfg.member + " has no open job" + (t === undefined ? "" : " with ticket " + t));
  }
  var cmds = {
    // A new end of the queue, as soon as main has taken the result lane.
    open: function () {
      return new Promise(function (ok, no) {
        (function look() {
          if (!lane.attached) { setImmediate(look); return; }
          try {
            q = ctx.mpmc(cfg.layout, { id: cfg.id, inflight: cfg.inflight, onJob: onJob });
            if (cfg.watch) q.watch();
            ok(true);
          } catch (e) { no(e); }
        })();
      });
    },
    watch: function () { return q.watch(); },
    unwatch: function () { q.unwatch(); return true; },
    // watch() out of a wait of the user's own, on another word than the engine's (Crew.wakeWatch()).
    watchOn: function () {
      Atomics.store(ctl, C.WATCH, 0);
      Atomics.waitAsync(ctl, C.WATCH, 0).value.then(function () { q.watch(); });
      Atomics.add(ctl, C.STEP, 1);                  // cmd.step
      return true;
    },
    drain: function (max) { return q.drain(max); },
    dispose: function () { q.dispose(); return true; },
    read: function (t) {
      var e = find(t), out = [];
      for (var k = 0; k < cfg.layout.words; k++) out.push(e.v[e.o + k]);
      return { ticket: e.t, job: e.j, words: out, good: good(e) };
    },
    send: function (t) { var e = find(t); send(e); return e.t; },
    done: function (t) { var e = find(t); over(e); return e.t; },
    finish: function (t) { var e = find(t); mid(e); send(e); over(e); return e.t; },
    state: function () {
      return { member: cfg.member, open: opened.map(function (e) { return e.t; }), attached: q !== null && q.attached, watching: q !== null && q.watching };
    },
    close: function () { ctx.close(); return true; }   // the thread leaves, and nobody expects it
  };
  lab.cmd = function (name, arg) { return cmds[name](arg === null ? undefined : arg); };
  ctx.on("mq:cmd", function (d) { return lab.cmd(d.c, d.a); });
  // The answer to a ping comes after 64 turns of this thread's event loop: a notify that was
  // sent before the ping has started its pass by then (mb-wake.mjs has that measurement).
  ctx.on("mq:ping", function (d, reply) {
    var turns = 64;
    (function step() { if (turns-- > 0) setImmediate(step); else reply(cmds.state()); })();
  });
}

// ---------------------------------------------------------------------------
// The thread.
// ---------------------------------------------------------------------------
if (!isMainThread && workerData && workerData.mode === "mq") {
  const { cfg, source } = workerData, ctl = new Int32Array(workerData.ctl), runs = new Int32Array(workerData.runs);
  const lab = { cfg, ctl, runs, C, MODES, word, rnd: xorshift32(cfg.seed), cmd: null };
  let inside = false;                         // a trigger's own command is running: its calls are not judged

  const fire = (b, k) => {
    const what = ctl[b + T.DO];
    ctl[b + T.FIRED]++;
    if (what === DO_EXIT) {
      Atomics.store(ctl, C.EXIT, 1);
      process.exit(EXIT_CODE);
      for (;;);                               // the end takes effect at a loop edge or a call: no step of the engine follows
    }
    if (what === DO_PAUSE) {
      Atomics.store(ctl, C.PAUSED, k + 1);
      Atomics.notify(ctl, C.PAUSED);
      while (Atomics.load(ctl, C.PAUSED) === k + 1) Atomics.wait(ctl, C.PAUSED, k + 1);
      return;
    }
    inside = true;
    const arg = ctl[b + T.ARG];
    try { lab.cmd(CMDS[what - DO_CMD], arg === -1 ? undefined : arg); } finally { inside = false; }
  };
  const hit = (cls, after, h) => {
    if (after === 0 || cls === K["claim"]) ctl[C.COUNT + cls]++;
    if (inside) return;
    for (let k = 0; k < TRIG_N; k++) {
      const b = C.TRIG + k * TRIG_W;
      if (Atomics.load(ctl, b + T.ON) !== 1 || ctl[b + T.CLS] !== cls || ctl[b + T.AFTER] !== after) continue;
      if (ctl[b + T.GEN] !== 0 && Atomics.load(h, R.GEN) !== ctl[b + T.GEN]) continue;
      if (ctl[C.OPEN] < ctl[b + T.OPEN]) continue;
      if (++ctl[b + T.SEEN] < ctl[b + T.N]) continue;
      if (Atomics.compareExchange(ctl, b + T.ON, 1, 0) === 1) fire(b, k);
    }
  };
  const own = (kind, h, i) => {
    if (h.buffer === runs.buffer) return kind === "add" ? K["job.run"] : -1;
    if (h.buffer === ctl.buffer) return kind !== "add" ? -1 : i === C.MID ? K["job.mid"] : i === C.STEP ? K["cmd.step"] : -1;
    return kind === "store" && i === 32 && h.buffer.byteLength === cfg.laneBytes ? K["job.result"] : -1;
  };
  const shim = shimAtomics(Atomics, cfg.layout, hit, own, () => { ctl[C.CALLS]++; });

  const selfObj = installSelfShim(parentPort, {});
  selfObj.lab = lab;
  // eslint-disable-next-line no-new-func
  new Function("self", "Atomics", source)(selfObj, shim);
}
