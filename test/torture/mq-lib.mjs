// test/torture/mq-lib.mjs -- main's side of the mpmc() tiers M11 to M13: the layout check,
// the engine and its broken variants, a crew of real worker threads, and the runner of a
// tier that is started by hand. Nothing runs on import. The thread is mq-entry.mjs.
//
//   conform(lib)      the memory of a real queue equals the layout of mpmc-rig.mjs, which is
//                     written from the contract: every seed, probe and word class below
//                     stands on it. Its control has one wrong offset.
//   engine(edits)     { lib, text }: Worker.js with the edits spliced in, as a module.
//   ANCHORS           the edits of every control of the three tiers. checkAnchors() comes
//                     first in each tier: an anchor that does not occur exactly once is
//                     "source drifted", and a control that changes nothing fails.
//   Crew, withCrew()  main's real queue and real WorkerHandles, one per member, over
//                     node:worker_threads, one result lane (a mailbox) per member.
//   runAlone()        node test/torture/<tier>.mjs: exit 0 only when the tier ended green.
//
// The oracle counts EXECUTIONS, in memory of the test: settle() hides a job that ran twice.
// tally() reads the counts, whyOnce() / whySettled() say what is wrong with them, "" = OK.
//
// What it cannot see: a browser's Worker (Thread below is its face over node); a hang of
// main inside one engine call (a ring that main spins on), which no timer of the same
// thread can end; and the order of two threads that both run: only a held thread is certain.

import { Worker as NodeWorker, isMainThread } from "node:worker_threads";
import { readFileSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { syncPair } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import { until, LIMIT_MS } from "./mb-entry.mjs";
import * as L from "./mb-layout.mjs";
import * as R from "../tools/mpmc-rig.mjs";
import {
  C, T, CTL_WORDS, TRIG_N, TRIG_W, DO_EXIT, DO_PAUSE, DO_CMD, MODES, CMDS, CLASSES, classIndex, word, shimAtomics, crewWorker,
} from "./mq-entry.mjs";

export { until, LIMIT_MS, R, word, CLASSES, C };

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const ENTRY = fileURLToPath(import.meta.resolve("./mq-entry.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));
export const POS = 0x3fffffff;             // positions are below 2^30

export const log = (s) => process.stderr.write(s + "\n");
export const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
export const immediate = () => new Promise((r) => setImmediate(r));

export function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

/** "" when a control failed with exactly the reason it must fail with. */
export function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

// ---------------------------------------------------------------------------
// The engine and its broken variants.
// ---------------------------------------------------------------------------
const CLAIM_CAS = "var q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);\n      if (q !== p) { p = q; continue; }";
const SEAL_CAS = "const q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);\n      if (q !== p) { p = q; continue; }";
const RUN_JOB = "r = onJob(views[i], (t & mask) * PE + P0, lens[i], t);";
const PAY = "var e = Atomics.load(h, 64);\n    Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n    Atomics.notify(h, 64, 1);";
const PUT = "const e = Atomics.load(h, 64);\n      Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n      Atomics.notify(h, 64, 1);";
const DROP_ALL = "sab = null; i32 = null; pv = null; mineI = null; mine = null;";
const keeps = (name) => [[DROP_ALL, DROP_ALL.replace(new RegExp("(^| )" + name + " = null;"), "")]];

/** Control -> [anchor, replacement] pairs, spliced one after the other. */
export const ANCHORS = Object.freeze({
  // M11
  claimLoadStore: [[CLAIM_CAS, "Atomics.store(h, 0, (p + 1) & 0x3FFFFFFF);"]],
  sealLoadStore: [[SEAL_CAS, "Atomics.store(h, 0, (p + 1) & 0x3FFFFFFF);"]],
  // Both looks of the worker at the ring; main's stay, or main would spin on a cell for ever.
  compareInt32: [["d = ((Atomics.load(h, c) - p - 1) << 2) >> 2;\n      if (d < 0) return -1;", "d = (Atomics.load(h, c) - p - 1) | 0;\n      if (d < 0) return -1;"],
    ["if (((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) << 2) >> 2 < 0) {", "if (((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) | 0) < 0) {"]],
  payloadShift: [[RUN_JOB, "r = onJob(views[i], ((t + 1) & mask) * PE + P0, lens[i], t);"]],
  runsTwice: [[RUN_JOB, "onJob(views[i], (t & mask) * PE + P0, lens[i], t); " + RUN_JOB]],
  // M12 (unknownKept: M13 too)
  unknownKept: [["if (alive.has(w)) {", "if (w === 0 || alive.has(w)) {"]],
  markFirst: [["if (tix[j] === t) { marks[j] = h; who[j] = who[i]; drop(i); return true; }", "if (tix[j] === t) { drop(i); return true; }"]],
  leaveMarks: [["if (tix[i] !== -1) drop(i);", "if (tix[i] !== -1) finish(i);"]],
  freeAtSettle: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0) waits[nheld++] = s;", "if (false) waits[nheld++] = s;"]],
  markWriteSealed: [["h[TW + a] = owner;", "h[TW + a] = owner;\n      i32[TW + a] = -1;"]],
  noDedupe: [["if (cur[s] !== ticket) { dupes++; return false; }", "if (cur[s] !== ticket) { dupes++; return true; }"]],
  counterNotMasked: [["use[s] = (use[s] + 1) & useMask;", "use[s] = use[s] + 1;"]],
  bumpLoadStore: [[PAY, PAY.replace("compareExchange(h, 64, e,", "store(h, 64,")]],
  reissueFromShared: [["v[o + k] = mine[o + k];", "v[o + k] = pv[o + k];"]],
  sealTakesOne: [["p = (p + 1) & 0x3FFFFFFF;\n    }\n    rouse(h);", "break;\n    }\n    rouse(h);"]],
  keyBySlot: [["if (tix[j] === t) { marks[j]", "if ((tix[j] & mask) === (t & mask)) { marks[j]"]],
  doneBySlot: [["if (tix[i] !== ticket) continue;", "if ((tix[i] & mask) !== (ticket & mask)) continue;"]],
  putNotifyOnlyIfWon: [[PUT, PUT.replace("Atomics.compareExchange", "if (Atomics.compareExchange").replace("0x3FFFFFFF);\n      ", "0x3FFFFFFF) === e) ")]],
  waitersAfterLook: [["Atomics.add(h, 96, 1);\n    try {", "var up = 0;\n    try {"], ["var q = Atomics.waitAsync(h, 64, e);", "Atomics.add(h, 96, 1); up = 1;\n          var q = Atomics.waitAsync(h, 64, e);"],
    ["} catch (x) { Atomics.sub(h, 96, 1); watching = false; throw x; }\n    Atomics.sub(h, 96, 1);", "} catch (x) { Atomics.sub(h, 96, up); watching = false; throw x; }\n    Atomics.sub(h, 96, up);"]],
  mainLooksFirst: [["h[c + 1] = cur[s];\n      Atomics.store(h, c,", "h[c + 1] = cur[s];\n      var asleep = Atomics.load(h, 96);\n      Atomics.store(h, c,"], ["if (Atomics.load(h, 96) !== 0) {\n      const e", "if (asleep !== 0) {\n      const e"]],
  payOnlyIfCasWon: [[PAY, "var e = Atomics.load(h, 64);\n    if (Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF) === e) Atomics.notify(h, 64, 1);"]],
  payNoBump: [[PAY, "Atomics.notify(h, 64, 1);"]],
  unwatchKeepsDebt: [["unwatch: function () { watching = false; pay(); }", "unwatch: function () { watching = false; }"]],
  redeliveryKeepsDebt: [["} else pay();", "}"]],
  sealNotifyOnlyIfWon: [["Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF);\n    Atomics.notify(h, 64);",
    "if (Atomics.compareExchange(h, 64, e, (e + 1) & 0x3FFFFFFF) === e) Atomics.notify(h, 64);"]],
  // M13
  leaveSilent: [["try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }", "try { }"]],
  noReissue: [["enter(s); p.again++;", "carry(s, 0); p.inRing[s] = 1;"]],
  oldMemoryKept: [["gen = f.gen; sab = f.sab;", "(globalThis.__mqKept || (globalThis.__mqKept = [])).push(sab);\n    gen = f.gen; sab = f.sab;"]],
  retainAfterDispose: [[DROP_ALL, ""]],
  // Each of the five alone keeps a buffer: the first three the shared one, the last two main's own.
  retainSab: keeps("sab"), retainI32: keeps("i32"), retainPv: keeps("pv"), retainMineI: keeps("mineI"), retainMine: keeps("mine"),
});

let liveText = null;
/** Worker.js as it was at the first call: one text for the whole process. */
export const live = () => (liveText === null ? (liveText = readFileSync(WORKER_JS, "utf8")) : liveText);

/** Worker.js with `edits` (a name in ANCHORS, or [anchor, replacement] pairs), as a module. [] = as it is. */
export async function engine(edits = []) {
  const list = typeof edits === "string" ? ANCHORS[edits] : edits;
  if (list === undefined) throw fail("mq: no control '" + edits + "' in ANCHORS");
  const text = list.reduce((t, [anchor, to]) => splice(t, anchor, to), live());
  return { lib: await importText(text), text };
}

export function checkAnchors() {
  for (const [name, list] of Object.entries(ANCHORS)) {
    let text;
    try { text = list.reduce((t, [anchor, to]) => splice(t, anchor, to), live()); } catch (e) { throw fail("mq: control " + name + ": " + e.message); }
    if (text === live()) throw fail("mq: control " + name + " equals the live text (decorative)");
  }
}

// ---------------------------------------------------------------------------
// The layout mirror against a real queue.
// ---------------------------------------------------------------------------
/** "" when a queue of `lib` has its words where `mirror` (a geometry()) says. */
export function conformWhy(lib, layout, mirror = R.geometry(layout.capacity, layout.words, layout.type)) {
  const { capacity: cap, words, type } = layout, what = type + " " + cap + " x " + words + ": ";
  const [a, b] = syncPair(true), q = lib.mpmc(layout), w = R.scriptWorker(b, layout);
  try {
    q.join(a);
    if (w.sab === null) return what + "no memory came";
    const h = new Int32Array(w.sab), v = type === "f64" ? new Float64Array(w.sab) : h, src = type === "f64" ? new Float64Array(words) : new Int32Array(words);
    const differs = (name, got, want) => (got === want ? "" : what + name + " " + got + " != " + want);
    let why = differs("bytes", w.sab.byteLength, mirror.bytes) || differs("CAP", h[R.CAP], cap) || differs("WORDS", h[R.WORDS], words) ||
      differs("TYPE", h[R.TYPE], type === "f64" ? 1 : 0) || differs("GEN", h[R.GEN], 1) || differs("STATE", h[R.STATE], 0);
    for (let p = 0; p < cap && why === ""; p++) why = differs("seq of cell " + p, h[R.CELLS + 2 * p], p);
    // Fill it: every cell, slot and word gets a value of its own.
    for (let j = 0; j < cap && why === ""; j++) {
      for (let k = 0; k < words; k++) src[k] = word(j + 1, k, type);
      why = differs("push", q.push(src, 0), 0) || differs("ticket", q.ticket, j) || differs("ENQ", h[R.ENQ], j + 1) ||
        differs("seq of cell " + j, h[R.CELLS + 2 * j], j + 1) || differs("ticket in cell " + j, h[R.CELLS + 2 * j + 1], j);
    }
    for (let s = 0; s < cap && why === ""; s++) {
      const at = mirror.T + s * mirror.stride;
      why = differs("OWNER of slot " + s, h[at / 4], 0) || differs("LENGTH of slot " + s, h[at / 4 + 1], words);
      for (let k = 0; k < words && why === ""; k++) why = differs("slot " + s + " word " + k, v[(at + 8) / mirror.elt + k], word(s + 1, k, type));
    }
    // The other two moving words: a mark at the mirror's OWNER gives the slot back, STATE is 1 after dispose().
    if (why === "") {
      q.settle(0);
      const held = q.held;
      Atomics.store(h, mirror.T / 4, -1);
      why = differs("held before the mark", held, 1) || differs("held after the mark", q.held, 0);
    }
    q.dispose();
    return why || differs("STATE after dispose()", h[R.STATE], 1);
  } finally { q.dispose(); w.off(); }
}

/** i32 and f64, odd and even words, two capacities; then the control: a table one slot header (8 B) further on. */
export function conform(lib) {
  for (const type of ["i32", "f64"]) for (const words of [3, 4]) for (const capacity of [2, 64]) {
    const why = conformWhy(lib, { capacity, words, type });
    if (why !== "") throw fail("mq layout: " + why);
  }
  const layout = { capacity: 2, words: 3, type: "i32" }, g = R.geometry(2, 3, "i32");
  const bad = controlWhy(conformWhy(lib, layout, { ...g, T: g.T + 8 }), "i32 2 x 3: OWNER of slot 0 " + word(1, 0) + " != 0");
  if (bad !== "") throw fail("mq layout control, the table 8 bytes further on: " + bad);
}

// ---------------------------------------------------------------------------
// A real thread behind the browser's Worker face.
// ---------------------------------------------------------------------------
class Thread {
  constructor(crew, cfg, source) {
    this.onmessage = null; this.onerror = null; this.onmessageerror = null;
    this.member = cfg.member; this.ended = false;      // ended: main has terminated it
    this.exitCode = null; this.error = null; this.left = 0;
    const sab = new SharedArrayBuffer(CTL_WORDS * 4);
    this.ctl = new Int32Array(sab);
    this.ctl[C.MODE] = crew.modeOf[cfg.member];
    this.crew = crew;
    this.node = new NodeWorker(ENTRY, { workerData: { mode: "mq", cfg, source, ctl: sab, runs: crew.runs.buffer } });
    this.node.on("message", (m) => {
      if (m && m.t === "lw:mq:left") this.left++;
      // The runtime posts a throw of a handler as "error".
      if (m && m.t === "error") this._broke(new Error(m.d.message));
      if (this.onmessage) this.onmessage({ data: m });
    });
    this.node.on("messageerror", (e) => { this._broke(e); if (this.onmessageerror) this.onmessageerror({ type: "messageerror" }); });
    this.node.on("error", (e) => { this._broke(e); if (this.onerror) this.onerror({ type: "error", message: e.message, error: e }); });
    this.gone = new Promise((r) => this.node.on("exit", (code) => { this.exitCode = code; r(code); }));
  }
  /** The first error counts, and none that comes out of a thread main has terminated. */
  _broke(e) { if (this.error === null && !this.ended) this.error = e; }
  postMessage(m, transfer) {
    if (m.t === "lw:mq:gen") this.crew.mems[m.d.g] = m.d.sab;
    this.node.postMessage(m, transfer);
  }
  terminate() { this.ended = true; this.node.terminate(); }
  get why() {
    if (this.error !== null) return "member " + this.member + ": error: " + (this.error.message || String(this.error));
    if (this.exitCode === null || this.ended || this.ctl[C.EXIT] === 1) return "";
    return "member " + this.member + ": exited early (code " + this.exitCode + ")";
  }
}

// ---------------------------------------------------------------------------
// The crew.
// ---------------------------------------------------------------------------
const LANE_ID = 7, ASK_MS = 200;

/**
 * Main's real queue and `members` real workers, numbered from 0. Options, with their defaults:
 * lib (needed), members 1, capacity 4, words 4, type "i32", inflight 1, jobs 1000 (the most that push()
 * will number), mode "finish" (MODES), watch true (an opened end watches), maxReissues (none), id 0,
 * laneCap 1024 (results that main may leave unread). See withCrew() for the way to use it.
 */
export class Crew {
  constructor(opts) {
    const o = { members: 1, capacity: 4, words: 4, type: "i32", inflight: 1, jobs: 1000, mode: "finish", watch: true, id: 0, laneCap: 1024, ...opts };
    if (!o.lib) throw fail("mq: a crew needs lib");
    if (o.words < 2) throw fail("mq: a job needs 2 words (its number, and one that tells an unwritten slot)");
    this.o = o;
    this.layout = { capacity: o.capacity, words: o.words, type: o.type };
    this.geo = R.geometry(o.capacity, o.words, o.type);
    this.laneBytes = L.stride(o.laneCap, 4, "i32");
    // Executions per job, then the members that ran it (bits). The size of a queue or a lane is a multiple of 128
    // bytes, that of this one and of the control words never is: only the lane's can be the queue's.
    const pad = (o.jobs + 1) % 16 === 0 ? 1 : 0;
    this.runs = new Int32Array(new SharedArrayBuffer(8 * (o.jobs + 1) + 4 * pad));
    if (this.laneBytes === this.geo.bytes) throw fail("mq: the queue has " + this.geo.bytes + " bytes, as a result lane: take another laneCap");
    this.q = o.lib.mpmc(this.layout, { id: o.id, mode: "shared", ...(o.maxReissues === undefined ? {} : { maxReissues: o.maxReissues }) });
    this.src = o.type === "f64" ? new Float64Array(o.words) : new Int32Array(o.words);
    this.mems = [];                 // generation -> its SharedArrayBuffer, as posted to a member
    this.modeOf = new Int32Array(o.members).fill(Crew.modeIndex(o.mode));
    this.threads = [];              // every thread there was
    this.members = [];
    this.idles = [];
    for (let i = 0; i < o.members; i++) this.members.push({ h: o.lib.defineWorker(crewWorker), thread: null, lane: null });
    // The oracle's side of main.
    this.next = 0;                  // the number of the next job
    this.want = new Map();          // ticket -> job
    this.ticketOf = new Int32Array(o.jobs).fill(-1);
    this.settled = new Uint8Array(o.jobs);
    this.done = 0; this.results = 0; this.wrong = 0; this.full = 0;
    this.later = 0; this.broken = null; this.disposed = false;
  }
  static modeIndex(mode) {
    const i = MODES.indexOf(mode);
    if (i < 0) throw fail("mq: no mode '" + mode + "' (" + MODES.join(", ") + ")");
    return i;
  }

  // --- threads ------------------------------------------------------------
  /** Throws when a thread had an error or ended without a trigger, terminate() or close(). */
  check(where) {
    if (this.broken !== null) throw this.broken;
    for (const t of this.threads) if (t.why !== "") throw fail(where + ": " + t.why);
  }
  until(pred, where) { return until(pred, where, (w) => this.check(w)); }
  ctl(i) {
    const t = this.members[i].thread;
    if (t === null) throw fail("mq: member " + i + " has no thread");
    return t.ctl;
  }

  /** A new thread for member i and its result lane. The queue does not know it yet: see join(). */
  spawn(i) {
    const m = this.members[i], mock = globalThis.Worker, o = this.o, crew = this;
    if (m.thread !== null) throw fail("mq: member " + i + " has a thread already");
    const cfg = { member: i, layout: this.layout, id: o.id, inflight: o.inflight, watch: o.watch, jobs: o.jobs,
      laneCap: o.laneCap, laneId: LANE_ID, laneBytes: this.laneBytes, seed: SEED ^ ((i + 1) << 20) ^ (this.threads.length + 1) };
    globalThis.Worker = function () { m.thread = new Thread(crew, cfg, m.h._source); crew.threads.push(m.thread); return m.thread; };
    try { m.h.spawn(); } finally { globalThis.Worker = mock; }
    m.lane = m.h.mailbox({ capacity: o.laneCap, words: 4, type: "i32" }, { role: "consumer", id: LANE_ID, mode: "shared", wake: "manual",
      onRecord: (v, at) => { this.take(v[at], v[at + 1], v[at + 2]); } });
  }
  /** q.join() of member i, then its queue end is opened. Ready when this resolves: main counts it, it has the memory. */
  async join(i) {
    this.q.join(this.members[i].h);
    await this.cmd(i, "open");
    // Main heard the hello before that answer, and its gen message is ahead of this question.
    const s = await this.cmd(i, "state");
    if (!s.attached) throw fail("mq: member " + i + " was not given the memory");
  }
  async start() {
    for (let i = 0; i < this.members.length; i++) this.spawn(i);
    for (let i = 0; i < this.members.length; i++) await this.join(i);   // in turn: worker ids 1, 2, ...
  }
  async respawn(i) { this.spawn(i); await this.join(i); }
  /**
   * h.terminate() of member i, whether its thread runs, is held or has ended. Its lane is drained before
   * (drain: false: not), and is then over: a result that comes later is lost, as for any caller.
   */
  terminate(i, { drain = true } = {}) {
    const m = this.members[i];
    if (m.thread === null) throw fail("mq: member " + i + " has no thread");
    if (drain) m.lane.drain();
    m.h.terminate();
    m.lane.dispose();
    m.lane = null; m.thread = null;
  }
  /**
   * One more member that never takes a job: a real WorkerHandle over the in-process mock of harness.mjs, whose end
   * does not watch. up() spawns and joins it: q.workers counts it a few microtasks later. down() is its terminate(),
   * so a whole recovery on main's stack, with no thread to wait for. up() and down() can go on in turn for ever.
   */
  idle() {
    const src = "ctx.mpmc(" + JSON.stringify(this.layout) + ", { id: " + this.o.id + ", onJob: function () { throw new Error(\"mq: the idle member ran a job\"); } });";
    // eslint-disable-next-line no-new-func
    const h = this.o.lib.defineWorker(new Function("ctx", src)), q = this.q;
    this.idles.push(h);
    return { h, up() { h.spawn(); q.join(h); }, down() { h.terminate(); } };
  }
  /** Has the thread of member i ended by itself (a trigger's exit)? */
  gone(i) { return this.members[i].thread !== null && this.members[i].thread.exitCode !== null; }
  /** Main has heard lw:mq:left of member i's thread this many times. */
  left(i) { return this.members[i].thread.left; }
  exited(i) { return this.until(() => this.gone(i), "member " + i + " ends"); }
  /** Goes on beside the caller. Its failure comes out of the next check(); flow() waits for it. */
  beside(promise) {
    this.later++;
    promise.then(() => { this.later--; }, (e) => { this.later--; if (this.broken === null) this.broken = e; });
  }

  // --- commands -----------------------------------------------------------
  /** Runs one of CMDS on member i and returns its value. The member must be able to answer. */
  async cmd(i, name, arg) {
    if (!CMDS.includes(name)) throw fail("mq: no command '" + name + "' (" + CMDS.join(", ") + ")");
    if (this.ctl(i)[C.PAUSED] !== 0) throw fail("mq: member " + i + " is held, it cannot answer '" + name + "' (post() it, then go())");
    let end = null;
    this.members[i].h.call("mq:cmd", { c: name, a: arg === undefined ? null : arg }).then((v) => { end = { v }; }, (e) => { end = { e }; });
    await this.until(() => end !== null, "member " + i + " answers '" + name + "'");
    if (end.e !== undefined) throw fail("member " + i + ", " + name + ": " + end.e.message);
    return end.v;
  }
  /** The same without an answer: for a command that a trigger holds or ends, and for a member that is held. */
  post(i, name, arg) {
    if (!CMDS.includes(name)) throw fail("mq: no command '" + name + "' (" + CMDS.join(", ") + ")");
    this.members[i].h.post("mq:cmd", { c: name, a: arg === undefined ? null : arg });
  }
  /** The handler mode of member i, from its next job on (also of its next threads). */
  mode(i, mode) {
    this.modeOf[i] = Crew.modeIndex(mode);
    if (this.members[i].thread !== null) Atomics.store(this.ctl(i), C.MODE, this.modeOf[i]);
  }

  /** End the wait of member i's command watchOn: it calls watch(). It works while the member is held. */
  wakeWatch(i) {
    const c = this.ctl(i);
    Atomics.store(c, C.WATCH, 1);
    if (Atomics.notify(c, C.WATCH) !== 1) throw fail("mq: member " + i + " has no watchOn outstanding");
  }

  // --- triggers -----------------------------------------------------------
  /**
   * Arm trigger `slot` (0 to 3) of member i: at the nth match from now on of the class `on` (CLASSES), "before" or
   * "after" the call, do "exit", "pause", or a command of CMDS with `arg` (an integer). gen: only on the memory of
   * that generation. open: only while at least that many executions are not over. It fires once. It works while the
   * member runs, sleeps or is held: only shared memory is written.
   */
  arm(i, { on, when = "before", n = 1, do: what, arg = -1, gen = 0, open = 0, slot = 0 }) {
    const c = this.ctl(i), b = C.TRIG + slot * TRIG_W, cls = classIndex(on);
    if (when !== "before" && when !== "after") throw fail("mq: when must be 'before' or 'after'");
    if (on === "claim" && when === "before") throw fail("mq: a CAS that won has no 'before': use deq.cas");
    if (gen !== 0 && /^(job|cmd)\./.test(on)) throw fail("mq: " + on + " has no generation");
    if (!(slot >= 0 && slot < TRIG_N) || !(n >= 1)) throw fail("mq: slot must be 0 to " + (TRIG_N - 1) + ", n at least 1");
    if (what !== "exit" && what !== "pause" && !CMDS.includes(what)) throw fail("mq: do must be 'exit', 'pause' or one of " + CMDS.join(", "));
    if (Atomics.load(c, b + T.ON) !== 0) throw fail("mq: trigger " + slot + " of member " + i + " is still armed (disarm() it)");
    c[b + T.CLS] = cls; c[b + T.N] = n; c[b + T.AFTER] = when === "after" ? 1 : 0; c[b + T.ARG] = arg; c[b + T.GEN] = gen; c[b + T.OPEN] = open;
    c[b + T.DO] = what === "exit" ? DO_EXIT : what === "pause" ? DO_PAUSE : DO_CMD + CMDS.indexOf(what);
    c[b + T.SEEN] = 0; c[b + T.FIRED] = 0;
    Atomics.store(c, b + T.ON, 1);
  }
  /** True when it had not fired. */
  disarm(i, slot = 0) { return Atomics.compareExchange(this.ctl(i), C.TRIG + slot * TRIG_W + T.ON, 1, 0) === 1; }
  fired(i, slot = 0) { return Atomics.load(this.ctl(i), C.TRIG + slot * TRIG_W + T.FIRED) !== 0; }
  /** Calls of one class by member i's thread so far. */
  count(i, on) { return this.ctl(i)[C.COUNT + classIndex(on)]; }
  isHeld(i) { return Atomics.load(this.ctl(i), C.PAUSED) !== 0; }
  /** Until a trigger holds member i. */
  paused(i) { return this.until(() => this.isHeld(i), "member " + i + " is held"); }
  /** The same, blocking main: for the inside of one of main's own calls. */
  pausedNow(i) {
    const c = this.ctl(i), end = Date.now() + LIMIT_MS;
    while (Atomics.load(c, C.PAUSED) === 0) {
      if (Date.now() > end) throw fail("mq: member " + i + " was not held within 30 s (FAIL timeout)");
      Atomics.wait(c, C.PAUSED, 0, 100);
    }
  }
  /** Let a held member go on. Arm its next trigger before this. */
  go(i) {
    const c = this.ctl(i);
    if (Atomics.exchange(c, C.PAUSED, 0) === 0) throw fail("mq: member " + i + " is not held");
    Atomics.notify(c, C.PAUSED);
  }

  /**
   * body() with a hook inside main's own Atomics calls: during() runs once, at the nth match of the class `on` in the
   * calls main makes on the queue's memory (put(), seal(), rouse(), reap(), ...). Both are synchronous. Returns body()'s
   * value; throws when the hook did not run. Calls made by during() are not counted.
   */
  inside({ on, when = "before", n = 1 }, during, body) {
    const cls = classIndex(on), after = when === "after" ? 1 : 0, real = {};
    if (/^(job|cmd)\./.test(on)) throw fail("mq: main has no " + on);
    if (on === "claim" && after === 0) throw fail("mq: a CAS that won has no 'before': use deq.cas");
    for (const name of Object.getOwnPropertyNames(Atomics)) if (typeof Atomics[name] === "function") real[name] = Atomics[name];
    let seen = 0, busy = false, ran = false, bad = null;
    const hit = (c, a) => {
      if (busy || ran || c !== cls || a !== after || ++seen < n) return;
      busy = true; ran = true;
      try { during(); } catch (e) { bad = e; throw e; } finally { busy = false; }
    };
    Object.assign(Atomics, shimAtomics(real, this.layout, hit, () => -1, () => {}));
    let v;
    try { v = body(); } finally { Object.assign(Atomics, real); }
    if (bad !== null) throw bad;                 // terminate() keeps a throw of a recovery to itself
    if (!ran) throw fail("mq: main made " + seen + " calls of " + on + ", the hook wanted " + n);
    return v;
  }

  // --- jobs and results ----------------------------------------------------
  /** Push the next job. The code of push(). */
  push() {
    const j = this.next, { words, type, jobs } = this.o;
    if (j >= jobs) throw fail("mq: more than " + jobs + " jobs (raise `jobs`)");
    for (let k = 0; k < words; k++) this.src[k] = word(j, k, type);
    const r = this.q.push(this.src, 0);
    if (r === 0) { const t = this.q.ticket; this.want.set(t, j); this.ticketOf[j] = t; this.next++; } else if (r === 1) this.full++;
    return r;
  }
  /** One result: settle it, and compare its job with the one the ticket was given for. */
  take(t, j, bad) {
    const mine = this.want.get(t);
    this.results++;
    if (bad !== 0 || mine !== j) this.wrong++;
    if (this.q.settle(t) && mine !== undefined && this.settled[mine]++ === 0) this.done++;
  }
  /** Read every member's lane. The number of results. */
  drain() {
    const n = this.results;
    for (const m of this.members) if (m.lane !== null) m.lane.drain();
    return this.results - n;
  }
  runsOf(j) { return Atomics.load(this.runs, j); }
  /** The members that ran job j, as bits. */
  ranBy(j) { return Atomics.load(this.runs, this.o.jobs + 1 + j); }

  /**
   * Push and drain until all of `jobs` are settled, nothing is held or pending, and nothing goes on beside.
   * each() runs once per turn of the loop, after the drain; more() = false adds nothing, true keeps it going.
   * Returns "" or, when nothing can change any more, "stands still: ...": no push, no result and no settle
   * for 200 ms only ASKS; the answer comes from rest(), then the lanes, the ring and push() once more.
   */
  async flow({ jobs, each = null, more = null }) {
    let mark = -1, since = Date.now();
    for (;;) {
      while (this.next < jobs) { const r = this.push(); if (r === 1) break; if (r !== 0) throw fail("mq: push() gave " + r); }
      this.drain();
      if (each !== null) each();
      this.check("flow");
      const idle = this.later === 0 && !(more !== null && more());
      if (this.next >= jobs && this.done >= this.next && this.q.pending === 0 && this.q.held === 0 && idle) return "";
      const now = this.next + this.results;
      if (now !== mark || !idle) { mark = now; since = Date.now(); }
      else if (Date.now() - since > ASK_MS) {
        await this.rest();
        if (this.drain() === 0 && (this.next >= jobs || this.push() === 1) && this.next + this.results === mark) {
          const r = this.ring();
          return "stands still: " + r.jobs.length + " unclaimed at DEQ " + r.deq + ", " + this.q.pending + " pending, " + this.q.held + " held, everybody at rest";
        }
        since = Date.now();
      }
      await immediate();
    }
  }

  // --- at rest ----------------------------------------------------------------
  /**
   * Until nothing moves: every member that can answer has answered a ping that was sent after the call, in two rounds,
   * and no member made a call on the queue's memory, ran a job or sent a result between them. An answer comes after 64
   * turns of the member's event loop. A held thread rests by itself, one that has ended too. Returns the answers
   * ({ member, open: [tickets], attached, watching }), null for a member that cannot answer.
   * It does not drain the lanes.
   */
  async rest() {
    let last = "";
    for (let round = 0; round < 1000; round++) {
      const states = await Promise.all(this.members.map((m, i) => this.ping(i)));
      this.check("rest");
      const now = JSON.stringify(this.members.map((m) => (m.thread === null ? null
        : [this.threads.indexOf(m.thread), m.thread.exitCode, C.PAUSED, C.CALLS, C.RUNS, C.SENT, C.OPEN].map((k, i) => (i < 2 ? k : Atomics.load(m.thread.ctl, k))))));
      if (now === last) return states;
      last = now;
    }
    throw fail("mq: the crew never came to rest (1000 rounds of pings)");
  }
  async ping(i) {
    const m = this.members[i], t = m.thread;
    if (t === null || t.exitCode !== null || Atomics.load(t.ctl, C.PAUSED) !== 0) return null;
    let end = null;
    m.h.call("mq:ping", null).then((v) => { end = { v }; }, (e) => { end = { v: null, e }; });
    await this.until(() => end !== null || t.exitCode !== null || Atomics.load(t.ctl, C.PAUSED) !== 0, "member " + i + " answers a ping");
    if (end !== null && end.e !== undefined && t === m.thread) throw fail("member " + i + ", ping: " + end.e.message);
    return end === null ? null : end.v;
  }

  // --- the memory ---------------------------------------------------------------
  /** The memory of generation g (the latest one that a member was sent), as an Int32Array. */
  mem(g = this.mems.length - 1) {
    if (!this.mems[g]) throw fail("mq: no member has been sent generation " + g);
    return new Int32Array(this.mems[g]);
  }
  /** The header words and the unclaimed tickets, in order. */
  ring(g) {
    const h = this.mem(g), mask = this.o.capacity - 1, deq = Atomics.load(h, R.DEQ), jobs = [];
    for (let p = deq; jobs.length <= mask; p = (p + 1) & POS) {
      const c = R.CELLS + 2 * (p & mask);
      if (Atomics.load(h, c) !== ((p + 1) & POS)) break;
      jobs.push(h[c + 1]);
    }
    return { gen: h[R.GEN], deq, enq: Atomics.load(h, R.ENQ), epoch: Atomics.load(h, R.EPOCH), waiters: Atomics.load(h, R.WAITERS), state: Atomics.load(h, R.STATE), jobs };
  }
  /** OWNER of the slot of `ticket`: the worker id, minus it once the job is marked, 0 before a claim is written down. */
  owner(ticket, g) { return Atomics.load(this.mem(g), (this.geo.T + (ticket & (this.o.capacity - 1)) * this.geo.stride) >> 2); }
  /** Start the ring at `pos`: before the first push, everybody at rest. */
  seed(pos) {
    const h = this.mem(), cap = this.o.capacity;
    if (this.next !== 0 || h[R.GEN] !== 1) throw fail("mq: seed() is for a queue that has had no job");
    for (let i = 0; i < cap; i++) { const p = (pos + i) & POS; Atomics.store(h, R.CELLS + 2 * (p & (cap - 1)), p); }
    Atomics.store(h, R.DEQ, pos); Atomics.store(h, R.ENQ, pos);
  }
  /** After rest(), with its answers: "" unless a job lies in the ring while a watching member with a free place sleeps. */
  besideWhy(states) {
    const r = this.ring(), free = states.filter((s) => s !== null && s.attached && s.watching && s.open.length < this.o.inflight);
    return r.jobs.length > 0 && free.length > 0 ? "member " + free[0].member + " sleeps beside the job" : "";
  }

  // --- the verdict ----------------------------------------------------------------
  /** The counts, over the jobs pushed so far. */
  tally() {
    const t = { jobs: this.next, results: this.results, wrong: this.wrong, wrongReads: 0, extra: 0, missing: 0, twice: -1, most: 0, resettled: -1, lost: -1,
      dupes: this.q.dupes, pending: this.q.pending, held: this.q.held, reissued: this.q.reissued, full: this.full };
    for (const th of this.threads) t.wrongReads += th.ctl[C.WRONG];
    for (let j = 0; j < this.next; j++) {
      const n = this.runsOf(j);
      if (n > 1) { t.extra += n - 1; if (t.twice < 0) { t.twice = j; t.most = n; } }
      if (this.settled[j] > 1 && t.resettled < 0) t.resettled = j;
      if (this.settled[j] === 0) { t.missing++; if (t.lost < 0) t.lost = j; }
    }
    return t;
  }

  // --- the end ----------------------------------------------------------------------
  /** Ends everything, whatever state it is in. "" or what was left on a handle. */
  async close() {
    let why = "";
    const go = (what, f) => { try { f(); } catch (e) { if (why === "") why = what + " threw: " + e.message; } };
    go("dispose()", () => this.q.dispose());
    for (const [i, m] of this.members.entries()) {
      if (m.lane !== null) go("dispose() of a lane", () => m.lane.dispose());
      const left = leftOn(m.h);
      if (left !== "" && why === "") why = "member " + i + ": " + left;
      go("terminate()", () => m.h.destroy());
    }
    for (const h of this.idles) {
      const left = leftOn(h);
      if (left !== "" && why === "") why = "the idle member: " + left;
      go("terminate()", () => h.destroy());
    }
    for (const t of this.threads) t.terminate();
    for (const t of this.threads) await t.gone;
    return why;
  }
}

/** "" when no lane, queue or listener of theirs is on a handle. */
export function leftOn(h) {
  let listeners = 0;
  for (const [type, s] of h._h) if (type.startsWith("lw:mb:") || type.startsWith("lw:mq:")) listeners += s.size;
  const lanes = h.__lwMb ? h.__lwMb.producer.size + h.__lwMb.consumer.size : 0, queues = h.__lwMq ? h.__lwMq.size : 0;
  return listeners + lanes + queues === 0 ? "" : listeners + " listeners, " + lanes + " lane ids and " + queues + " queue ids left on the handle";
}

/**
 * body(crew) with a started crew (start: false: with none of its threads made). The crew is closed whatever
 * happens; what body threw comes first, then a thread's error, then what close() found. Returns body's value.
 */
export async function withCrew(what, opts, body) {
  const crew = new Crew(opts);
  let v;
  try {
    if (opts.start !== false) await crew.start();
    v = await body(crew);
    crew.check("at the end");
  } catch (e) {
    await crew.close();
    if (!(e instanceof Error)) throw fail(what + ": " + String(e));
    e.message = what + ": " + e.message; e.seed = SEED;
    throw e;
  }
  const why = await crew.close();
  if (why !== "") throw fail(what + ": close(): " + why);
  return v;
}

/** "" when no job has a wrong payload or was settled twice, and every one is settled. `stood`: what flow() returned. */
export function whySettled(t, stood = "") {
  if (t.wrong !== 0) return t.wrong + " of " + t.results + " results with a wrong payload";
  if (t.wrongReads !== 0) return t.wrongReads + " executions read a wrong payload";
  if (t.resettled >= 0) return "job " + t.resettled + " settled twice";
  if (stood !== "" && !stood.startsWith("stands still: 0 ")) return stood;
  if (t.missing !== 0) return "job " + t.lost + " missing";
  if (stood !== "") return stood;
  if (t.pending !== 0 || t.held !== 0) return "pending " + t.pending + ", held " + t.held + " at the end";
  return t.extra > t.reissued ? t.extra + " extra executions, " + t.reissued + " re-issued" : "";
}
/** The same, and every job ran exactly once. */
export function whyOnce(t, stood = "") {
  if (t.wrong === 0 && t.wrongReads === 0 && t.twice >= 0) return "job " + t.twice + " ran " + t.most + " times";
  return whySettled(t, stood) || (t.dupes !== 0 ? "dupes " + t.dupes : "");
}

// ---------------------------------------------------------------------------
// A tier started by hand.
// ---------------------------------------------------------------------------
/**
 * When the file of `meta` (import.meta) is what node was started with: runs `tier`, prints "  <name> ok" or
 * "  <name> FAIL: <text>" and exits 0 / 1. gc: true asks for --expose-gc. Not 0 either when the tier never ends: the
 * event loop runs empty before it does, it takes longer than limitMs, something throws where nobody waits, or
 * something still keeps the process alive 5 s after it.
 */
export function runAlone(meta, name, tier, { gc = false, limitMs = 600000 } = {}) {
  if (!isMainThread || !process.argv[1] || realpathSync(process.argv[1]) !== realpathSync(fileURLToPath(meta.url))) return;
  let over = false;
  const red = (text) => { if (over) return; over = true; process.exitCode = 1; log("  " + name + " FAIL: " + text); };
  const bad = (e) => { red((e && e.message) || String(e)); log("    replay: TORTURE_SEED=" + SEED); process.exit(1); };
  process.exitCode = 1;
  process.on("unhandledRejection", bad);
  process.on("uncaughtException", bad);
  process.on("exit", () => { if (!over) { red("it never ended (nothing left to wait for)"); process.exitCode = 1; } });
  if (gc && typeof globalThis.gc !== "function") { red("needs node --expose-gc"); return; }
  setTimeout(() => bad(new Error("not over after " + limitMs + " ms")), limitMs).unref();
  Promise.resolve().then(tier).then(() => {
    setTimeout(() => { over = false; bad(new Error("something keeps the process alive after the tier")); }, 5000).unref();
    log("  " + name + " ok");
    over = true; process.exitCode = 0;
  }, bad);
}
