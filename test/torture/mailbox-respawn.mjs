// test/torture/mailbox-respawn.mjs -- the mailbox tier where one WorkerHandle
// gets a new thread, and the lanes keep their ids (decisions/0003 T-01).
// Registered by test/torture.mjs after M5:
//
//   M7  L7: ONE handle, three real threads in turn, one lane each way with the
//       same two ids every time. 16,000 records each way per thread under the
//       oracle (the record stream's seed has the generation in it, so a record
//       of another generation is a mismatch), then 5 records left in the ring and
//       an end: g1 terminate(), g2 the worker disposes its ends and leaves (one
//       bye), g3 destroy(). After each end, and again while the next thread runs,
//       a record is written by hand into the old SAB: the sealed consumer must
//       not see it, and an old push() is RETIRED. What the old thread had posted
//       is handed to its Worker object once more, and a late error event and a
//       late messageerror event after it: no handler may run. The handle's own on() and onRaw() handlers stay
//       over terminate(), and destroy() removes them.
//       Then retention: 4096 spawn / push / drain / terminate() cycles on one
//       handle, in process, over the real serialized runtime.
//
// Why the late messages matter: every thread has a fresh transport, so its
// producer is gen 1 each time, and a record's own gen is not compared. Only
// terminate() clearing w.onmessage keeps a dead thread's messages out of the
// next one's lanes. Main's producer does count up (1, 2, 3).
//
// The unit tests hold these rules on one thread and are not repeated here: B3b
// A1 (push() after terminate() at every gate), A2 (a sealed drain posts no ack),
// A2' (a late TAIL store on a sealed lane), A4 (retention over terminate(),
// unique ids), PR-1 A2 and B3b-2 BY8 (a stale ack / bye of an older gen), BY13
// (a remount on a mock handle). Tier MO has the orders of a replaced end, M4 the
// retention over dispose(), M5 the death of a producer thread.
//
// What M7 cannot see: a message the host delivers after terminate() by itself
// (late() makes that call, at a time the test picks), and a browser's Worker:
// ThreadWorker is its face over node:worker_threads. The old thread is idle or
// gone when its handle is terminated, so a push() racing terminate() is not here
// (MO has those orders). The fallback is not here either: every record rides the SAB.
// Nor is a lane of the worker's side that stays held: the retention sees main's
// lanes, a consumer by its onRecord and SAB, a producer by the offer it posted, and
// the lw:mb listeners. retire() drops the M2W SAB, so that one shows only a
// producer that was never retired. Nor is the spawn() that a destroyed handle refuses.
// Pins, which no control or known mutant reaches: a push() after the end moves no
// TAIL, the exit code 0 of g2, push() / TAIL / STATE of the older lanes while the next thread
// runs, no record on the fallback; in the retention the lane ids, the live
// workers, the findings, the warnings, and collected === tracked (size 0 implies
// it); the worker's producer at gen 1; the content of the old drain's REST records;
// and the listeners left after dispose() in withHandle.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own exact reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker } from "node:worker_threads";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { defineWorker, mailbox } from "../../Worker.js";
import { mockRegistry, settleAll, makeTracker, NOOP_CLEANUP, xorshift32 } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import * as L from "./mb-layout.mjs";
import {
  CTL, CTL_WORDS, SALT, L7, l7Key, l7Mixed, producerState, consumerState, drainOne, until,
} from "./mb-entry.mjs";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const MB_ENTRY = fileURLToPath(import.meta.resolve("./mb-entry.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const CODE = Object.keys(mailbox);   // outcome names, by value
const LIVE = { defineWorker, mailbox };

// SPLICE anchors, each exactly once in Worker.js.
const A_ONMSG = "w.onmessage = null;";
const A_ONERR = "w.onerror = null;";
const A_ONMSGERR = "w.onmessageerror = null;";
const A_CLEAR = "this._h.clear();";
const A_RAW = "this._raw.clear();";
const A_COPY = "hc[32] = Atomics.load(i32, 32);";
const A_RETIRE = "hold.producer.forEach(function (f) { if (f !== null) f(); });";
const T_RETIRE = "hold.producer.forEach(function (f) { if (f !== null) { (hold.kept ||= []).push(f); f(); } });";
const A_SEALOFF = "else i32 = hc;\n    }\n    offAll(os, orr, null, null, false);";

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

/** "" when a control failed with exactly the reason it must fail with. */
function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

/** Worker.js with one anchor replaced, as a module. */
async function mutant(anchor, to) {
  const text = readFileSync(WORKER_JS, "utf8"), m = splice(text, anchor, to);   // 0 or 2+ occurrences: "source drifted"
  if (m === text) throw fail("M7: the mutant equals the live text (decorative)");
  return importText(m);
}

// ---------------------------------------------------------------------------
// Plumbing, exported: a real WorkerHandle over real threads.
// ---------------------------------------------------------------------------
/**
 * The browser Worker face over a node:worker_threads Worker that runs
 * mb-entry.mjs with `data`. `wire` has every message both ways, in order:
 * { to: "main" | "worker", t, d } with d a shallow copy (the sender may clear
 * its own object later; the SAB in it is the same one). Set expectExit before
 * the thread may end.
 */
export class ThreadWorker {
  constructor(data) {
    this.onmessage = null; this.onerror = null; this.onmessageerror = null;
    this.wire = []; this.exitCode = null; this.error = null; this.expectExit = false;
    const sab = new SharedArrayBuffer(CTL_WORDS * 4);
    this.ctl = new Int32Array(sab);
    this.node = new NodeWorker(MB_ENTRY, { workerData: { ...data, seed: SEED, ctl: sab } });
    this.node.on("message", (m) => { this._tap("main", m); if (this.onmessage) this.onmessage({ data: m }); });
    this.node.on("messageerror", (e) => { this.error = e; if (this.onmessageerror) this.onmessageerror({ type: "messageerror" }); });
    this.node.on("error", (e) => { this.error = e; if (this.onerror) this.onerror({ type: "error", message: e.message, error: e }); });
    this.node.on("exit", (code) => { this.exitCode = code; });
  }
  _tap(to, m) { this.wire.push({ to, t: m.t, d: m.d !== null && typeof m.d === "object" ? { ...m.d } : m.d }); }
  postMessage(m, transfer) { this._tap("worker", m); this.node.postMessage(m, transfer); }
  terminate() { this.node.terminate(); }
  /** Hand a message to the handler as a queued event would; did one run? */
  late(m) {
    if (!this.onmessage) return false;
    this.onmessage({ data: m });
    return true;
  }
  /** The same for an error event. */
  lateError() {
    if (!this.onerror) return false;
    const error = new Error("M7: a late error");
    this.onerror({ type: "error", message: error.message, error });
    return true;
  }
  /** The same for a message that could not be read. */
  lateMessageError() {
    if (!this.onmessageerror) return false;
    this.onmessageerror({ type: "messageerror" });
    return true;
  }
  /** The wire's messages of one type in one direction, for one lane id. */
  sent(to, t, id) { return this.wire.filter((m) => m.to === to && m.t === t && m.d.id === id); }
}

/** lw:mb:* listeners and registry entries on a handle. */
export function heldOn(h) {
  let listeners = 0;
  for (const [type, s] of h._h) if (type.startsWith("lw:mb:")) listeners += s.size;
  const m = h.__lwMb;
  return { listeners, entries: m ? m.producer.size + m.consumer.size : 0 };
}

/**
 * Runs body(run) with a real handle of `lib`. run.spawn(data) is h.spawn() with
 * a ThreadWorker under it; run.until() fails at once when the latest thread had
 * an error or left before its expectExit. Whatever happens, every thread is
 * terminated and awaited and every lane in run.lanes is disposed.
 */
export async function withHandle(what, lib, body) {
  const run = { h: lib.defineWorker(() => {}), threads: [], lanes: [] };
  run.check = (where) => {
    const w = run.threads[run.threads.length - 1];
    if (w.error) throw fail(where + ": worker error: " + w.error.message);
    if (w.exitCode !== null && !w.expectExit) throw fail(where + ": worker exited early");
  };
  run.until = (pred, where) => until(pred, where, run.check);
  run.spawn = (data) => {
    const mock = globalThis.Worker, n = run.threads.length;
    globalThis.Worker = function () { const w = new ThreadWorker(data); run.threads.push(w); return w; };
    try { run.h.spawn(); } finally { globalThis.Worker = mock; }
    if (run.threads.length !== n + 1) throw fail(what + ": spawn() made " + (run.threads.length - n) + " threads, not 1");
    return run.threads[n];
  };
  let thrown = false, disposeThrew = false, disposeErr = null;
  try {
    await body(run);
  } catch (e) {
    thrown = true;
    e.seed = SEED;
    throw e;
  } finally {
    for (const w of run.threads) await w.node.terminate();
    // Each lane on its own: a throw neither hides the body's error nor skips the others.
    for (const lane of run.lanes) {
      try { lane.dispose(); } catch (e) { if (!disposeThrew) { disposeThrew = true; disposeErr = e; } }
    }
  }
  if (disposeThrew && !thrown) throw fail(what + ": dispose() threw: " + (disposeErr instanceof Error ? disposeErr.message : String(disposeErr)));
  const { listeners, entries } = heldOn(run.h);
  if (listeners + entries !== 0) throw fail(what + ": " + listeners + " listeners and " + entries + " lane ids left on the handle after dispose()");
}

// ---------------------------------------------------------------------------
// M7 a -- L7: three threads, three ends.
// ---------------------------------------------------------------------------
const RAW = Float64Array.of(-1.25, -2.25, -3.25);

/** One record by hand into a W2M SAB at TAIL, and the TAIL store. */
function rawRecord(sab) {
  const { CAP, W } = L7, h = L.hdr(sab), pos = Atomics.load(h, L.TAIL);
  new Float64Array(sab, L.PAYLOAD, CAP * W).set(RAW, L.elemOf(pos, CAP, W));
  Atomics.store(h, L.TAIL, (pos + 1) | 0);
}

/**
 * "" when no message of the old threads can reach a handler: each lw:mb:*
 * message they had posted, one made-up record, then an error event and a
 * messageerror event. All of them are handed over; the reason names the first that got through.
 */
function lateWhy(olds) {
  let why = "";
  for (const { g, w } of olds) {
    const posted = w.wire.filter((m) => m.to === "main" && String(m.t).startsWith("lw:mb:"));
    for (const t of ["lw:mb:hello", "lw:mb:sab", "lw:mb:ack"]) {
      if (!posted.some((m) => m.t === t)) throw fail("M7: g" + g + " never posted " + t + " (nothing to hand over)");
    }
    for (const m of [...posted, { t: "lw:mb:rec", d: { id: L7.W2M.id, gen: 1, v: RAW.slice() } }]) {
      if (w.late({ t: m.t, i: 0, d: m.d }) && why === "") why = "a late " + m.t + " of g" + g + " ran a handler";
    }
    if (w.lateError() && why === "") why = "a late error event of g" + g + " ran a handler";
    if (w.lateMessageError() && why === "") why = "a late messageerror event of g" + g + " ran a handler";
  }
  return why;
}

/** "" when the lanes of an older generation stay shut: one more record by hand, a drain(), a push(). */
function oldLanesWhy({ C, P, m2w, w2m }) {
  const tail = Atomics.load(L.hdr(m2w), L.TAIL);
  rawRecord(w2m);
  const n = C.lane.drain(), r = P.lane.push(P.stage, 0);
  if (n !== 0) return "drain() " + n + " != 0";
  if (r !== mailbox.RETIRED) return "push() " + CODE[r] + ", not RETIRED";
  if (Atomics.load(L.hdr(m2w), L.TAIL) !== tail) return "the push moved TAIL";
  const state = [m2w, w2m].map((s) => Atomics.load(L.hdr(s), L.STATE)).join();
  return state === "1,1" ? "" : "STATE " + state + " != 1,1";
}

/** "" when the thread left and said what `end` must. Known once it has exited. */
function wireWhy(end, x) {
  const byes = end === "bye" ? "to main " + L7.M2W.id + ":" + x.g : "";
  if (x.byes !== byes) return "byes [" + x.byes + "] != [" + byes + "]";
  return end === "bye" && x.exitCode !== 0 ? "exit code " + x.exitCode + " != 0" : "";
}

/** "" when main's lanes ended the way `end` must. */
function lanesWhy(end, x) {
  if (end === "bye" && x.early !== mailbox.RETIRED) return "the push after the bye, with " + x.room + " slots free, gave " + CODE[x.early] + ", not RETIRED";
  if (x.late !== mailbox.RETIRED) return "the push after the end gave " + CODE[x.late] + ", not RETIRED";
  if (x.moved !== 0) return "a push after the end moved TAIL by " + x.moved;
  if (x.state !== "1,1") return "STATE " + x.state + " != 1,1";
  if (x.drains !== L7.REST + ",0") return "the old drain() gave " + x.drains + ", not " + L7.REST + ",0";
  if (x.delivered !== x.accepted || x.mismatches !== 0) return "accepted " + x.accepted + ", delivered " + x.delivered + ", mismatches " + x.mismatches;
  if (x.listeners + x.entries !== 0) {
    return x.listeners + " listeners and " + x.entries + " lane ids left on the handle";
  }
  const kept = end === "destroy" ? "0,0" : "1,1";
  return x.kept === kept ? "" : "on() / onRaw() handlers left " + x.kept + ", not " + kept;
}

/**
 * One handle, one thread per entry of `ends`. Returns the trace of each end.
 * With `soft` (an array) the verdicts of lanesWhy() and lateWhy() are collected
 * there and the run goes on, for the controls that have to fail further on.
 */
async function l7Run(lib, ends, soft) {
  const { CAP, W, N, REST, M2W, W2M } = L7, traces = [];
  const judge = (where, why) => {
    if (why === "") return;
    if (!soft) throw fail(where + ": " + why);
    soft.push(why);
  };
  await withHandle("M7", lib, async (run) => {
    const { h } = run, olds = [], K = () => {};
    h.on("t:kept", K);      // the handle's own handlers: only destroy() removes them
    h.onRaw(K);
    for (let j = 0; j < ends.length; j++) {
      const g = j + 1, end = ends[j], tag = "M7 g" + g;
      const must = (what, got, want) => { if (got !== want) throw fail(tag + ": " + what + " " + got + " != " + want); };
      const w = run.spawn({ mode: "run", lane: "L7", end, g }), { ctl } = w;
      const P = producerState(lib.mailbox(h, { capacity: CAP, words: W, type: M2W.type }, { role: "producer", mode: "shared", id: M2W.id }),
        l7Key(SEED, M2W.id, g), W, M2W.type);
      run.lanes.push(P.lane);
      const C = consumerState(l7Key(SEED, W2M.id, g), W, W2M.type);
      C.lane = lib.mailbox(h, { capacity: CAP, words: W, type: W2M.type }, { role: "consumer", mode: "shared", id: W2M.id, onRecord: C.onRecord });
      run.lanes.push(C.lane);
      // The new lanes listen and have seen nothing yet: the worst time for an old message.
      judge(tag + " start", lateWhy(olds));
      await run.until(() => P.lane.attached && C.lane.attached && Atomics.load(ctl, CTL.W_STAGE) >= 1, tag + " attach");
      const offer = (to, id) => {
        const m = w.sent(to, "lw:mb:sab", id)[0];
        if (m === undefined) throw fail(tag + ": no lw:mb:sab of lane " + id + " went to " + to);
        return m.d;
      };
      const out = offer("worker", M2W.id), inn = offer("main", W2M.id);
      must("gen of main's producer", out.gen, g);
      must("gen of the worker's producer", inn.gen, 1);

      let probed = 0;
      await l7Mixed({ P, C, op: xorshift32(SEED ^ SALT.L7_OP ^ (2 * g + 1)), what: tag + " mixed", check: run.check, half: () => {
        for (const o of olds) {
          const why = oldLanesWhy(o);
          if (why !== "") throw fail(tag + " while it runs, the lanes of g" + o.g + ": " + why);
          probed++;
        }
      } });
      must("older generations probed", probed, j);
      Atomics.store(ctl, CTL.M_STAGE, 1);
      Atomics.notify(ctl, CTL.M_STAGE);
      await run.until(() => Atomics.load(ctl, CTL.W_STAGE) >= 2, tag + " rest");
      const hOut = L.hdr(out.sab), hIn = L.hdr(inn.sab), at = (i) => Atomics.load(ctl, i);
      must("M2W accepted", P.accepted, N);
      must("M2W delivered", at(CTL.DELIVERED), N);
      must("M2W mismatches", at(CTL.MISMATCH), 0);
      must("M2W records left", (Atomics.load(hOut, L.TAIL) - Atomics.load(hOut, L.HEAD)) | 0, 0);
      must("W2M accepted", at(CTL.ACCEPTED), N + REST);
      must("W2M records left", (Atomics.load(hIn, L.TAIL) - Atomics.load(hIn, L.HEAD)) | 0, REST);
      must("fallback records", w.sent("main", "lw:mb:rec", W2M.id).length + w.sent("worker", "lw:mb:rec", M2W.id).length, 0);

      // The end.
      const left = async () => {
        await run.until(() => w.exitCode !== null, tag + " exit");   // every message it had posted is here by now
        x.exitCode = w.exitCode;
        x.byes = w.wire.filter((m) => m.t === "lw:mb:bye").map((m) => "to " + m.to + " " + m.d.id + ":" + m.d.gen).join();
        const why = wireWhy(end, x);
        if (why !== "") throw fail(tag + " " + end + ": " + why);
      };
      const x = { g, early: -1, accepted: at(CTL.ACCEPTED) }, tail = Atomics.load(hOut, L.TAIL);
      w.expectExit = true;
      if (end === "bye") {
        Atomics.store(ctl, CTL.M_STAGE, 2);
        Atomics.notify(ctl, CTL.M_STAGE);
        await left();
        x.room = CAP - (Atomics.load(hOut, L.TAIL) - Atomics.load(hOut, L.HEAD));
        x.early = P.lane.push(P.stage, 0);
      }
      if (end === "destroy") h.destroy(); else h.terminate();   // nothing yields from here to the last drain
      x.late = P.lane.push(P.stage, 0);
      x.moved = (Atomics.load(hOut, L.TAIL) - tail) | 0;
      x.state = Atomics.load(hOut, L.STATE) + "," + Atomics.load(hIn, L.STATE);
      rawRecord(inn.sab);
      x.drains = drainOne(C) + "," + drainOne(C);
      x.delivered = C.delivered; x.mismatches = C.mismatches;
      Object.assign(x, heldOn(h));
      x.kept = (h._h.get("t:kept")?.size ?? 0) + "," + h._raw.size;
      judge(tag + " " + end, lanesWhy(end, x));
      await left();
      traces.push(x);
      olds.push({ g, w, P, C, m2w: out.sab, w2m: inn.sab });
      if (!soft) {
        log("    M7 g" + g + " " + end + ": M2W accepted=" + P.accepted + " FULL=" + P.full + " drains=" + at(CTL.DRAINS) +
          " | W2M accepted=" + x.accepted + " FULL=" + at(CTL.FULL) + " delivered=" + x.delivered + " drains=" + C.drains +
          " | older generations probed=" + probed + " | byes [" + x.byes + "] push before / after the end " +
          (x.early < 0 ? "-" : CODE[x.early]) + " / " + CODE[x.late] + ", old drains " + x.drains + ", exit code " + x.exitCode);
      }
    }
    judge("M7 after the last end", lateWhy(olds));
  });
  return traces;
}

/** Runs fn(); returns the message it failed with, "" when it did not. */
async function reasonOf(fn) {
  try { await fn(); } catch (e) { return e.message; }
  return "";
}

async function l7Tier() {
  const tr = await l7Run(LIVE, L7.ENDS, null);
  const control = (what, got, want) => {
    log("    M7 control " + what + ": " + got);
    const why = controlWhy(got, want);
    if (why !== "") throw fail("M7 control " + what + ": " + why);
  };
  control("g1 judged as bye", wireWhy("bye", tr[0]), "byes [] != [to main 71:1]");
  control("g2 judged as terminate", wireWhy("terminate", tr[1]), "byes [to main 71:2] != []");

  // terminate() keeps w.onmessage: g1's messages run the handler, and the
  // made-up record is the first one g2's consumer delivers.
  const keeps = await mutant(A_ONMSG, "");
  let soft = [];
  const late = await reasonOf(() => l7Run(keeps, ["terminate", "bye"], soft));
  control("C-late, the hand-over", soft.join("; "), "a late lw:mb:hello of g1 ran a handler");
  control("C-late, the next generation", late, "M7 g2 mixed lane 72: record 0 is not the generator's");

  // seal() keeps the SAB header instead of a copy: the record written after the
  // end is delivered, at once and again while the next thread runs.
  const alias = await mutant(A_COPY, "hc = i32; " + A_COPY);
  control("C-seal, at the end", await reasonOf(() => l7Run(alias, ["terminate"], null)), "M7 g1 terminate: the old drain() gave 6,0, not 5,0");
  soft = [];
  const again = await reasonOf(() => l7Run(alias, ["terminate", "bye"], soft));
  control("C-seal, the end let through", soft.join("; "), "the old drain() gave 6,0, not 5,0");
  control("C-seal, while g2 runs", again, "M7 g2 while it runs, the lanes of g1: drain() 1 != 0");

  // terminate() keeps w.onerror: a late error event of g1 runs the handler.
  const keepsErr = await mutant(A_ONERR, "");
  control("C-late, an error event", await reasonOf(() => l7Run(keepsErr, ["terminate"], null)),
    "M7 after the last end: a late error event of g1 ran a handler");
  // The same for w.onmessageerror, with the two handlers before it cleared.
  const keepsMsgErr = await mutant(A_ONMSGERR, "");
  control("C-late, a messageerror event", await reasonOf(() => l7Run(keepsMsgErr, ["terminate"], null)),
    "M7 after the last end: a late messageerror event of g1 ran a handler");
  // destroy() keeps the on() handlers, then the onRaw() ones.
  const keepsOn = await mutant(A_CLEAR, "");
  control("C-destroy", await reasonOf(() => l7Run(keepsOn, ["destroy"], null)),
    "M7 g1 destroy: on() / onRaw() handlers left 1,0, not 0,0");
  const keepsRaw = await mutant(A_RAW, "");
  control("C-destroy, onRaw()", await reasonOf(() => l7Run(keepsRaw, ["destroy"], null)),
    "M7 g1 destroy: on() / onRaw() handlers left 0,1, not 0,0");
}

// ---------------------------------------------------------------------------
// M7 b -- retention: the same two ids, one handle, one spawn() per cycle, on the
// in-process Worker of harness.mjs. Tracked is what main's lanes hold: the
// consumer's onRecord function, the two SABs as main has them, and the offer, the
// message object a producer keeps for as long as it lives. What this sees: main's
// consumers (onRecord and SAB), main's producers (the offer; retire() drops the
// SAB, so the M2W SAB shows only one that was never retired) and the lw:mb listeners.
// ---------------------------------------------------------------------------
const CYCLES = 4096, CONTROL_CYCLES = 64, PER_CYCLE = 4;

/** The worker body. It is serialized: it can use nothing from this module. */
function retainWorker(ctx) {
  let got = -1;
  const c = ctx.mailbox({ capacity: 4, words: 1, type: "i32" }, { role: "consumer", mode: "shared", id: 71, onRecord: (v, off) => { got = v[off]; } });
  const p = ctx.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "producer", mode: "shared", id: 72 });
  ctx.on("t:go", () => {
    const n = c.drain();
    ctx.post("t:done", { n, got, r: p.push([got + 0.5], 0) });
  });
}

/**
 * One cycle in its own function, which returns nothing: a suspended loop frame
 * would hold the last lane. `pin` keeps both of main's lanes.
 */
async function retainCycle(lib, S, i, pin) {
  const { h } = S;
  const onRecord = (v, off) => { S.got = v[off]; };
  S.cycle = i;
  S.track(onRecord, "onRecord");
  S.out = false; S.inn = false; S.done = null;
  h.spawn();
  const p = lib.mailbox(h, { capacity: 4, words: 1, type: "i32" }, { role: "producer", mode: "shared", id: 71 });
  const c = lib.mailbox(h, { capacity: 4, words: 1, type: "f64" }, { role: "consumer", mode: "shared", id: 72, onRecord });
  for (let k = 0; k < 100 && !(p.attached && c.attached); k++) await null;
  if (p.push([i], 0) !== mailbox.OK) throw fail("M7 retention cycle " + i + ": push not OK");
  h.post("t:go");
  for (let k = 0; k < 100 && S.done === null; k++) await null;
  const d = S.done, n = c.drain();
  if (d === null || d.n !== 1 || d.got !== i || d.r !== mailbox.OK || n !== 1 || S.got !== i + 0.5) {
    throw fail("M7 retention cycle " + i + ": worker " + JSON.stringify(d) + ", main drained " + n + " and got " + S.got);
  }
  S.delivered += d.n + n;
  h.terminate();
  if (pin) S.keep.push(c, p);
}

async function retainRun(lib, cycles, pin) {
  const { tracker, leaks, warns } = makeTracker(), workers = mockRegistry.liveWorkers();
  const h = lib.defineWorker(retainWorker);
  const S = { h, keep: [], cycle: 0, tags: new Set(), tracked: 0, delivered: 0, got: 0, out: false, inn: false, done: null, track: null };
  S.track = (o, what) => { const tag = what + " " + S.cycle; S.tags.add(tag); S.tracked++; tracker.track(o, NOOP_CLEANUP, tag); };
  // Each SAB and the offer once: an offer can be repeated, and it is the same object each time. A
  // producer drops its SAB when it retires, not its offer: a retired one that stays held shows by it.
  const post = h.post;
  h.post = (t, d, tr) => {
    if (t === "lw:mb:sab" && !S.out) { S.out = true; S.track(d.sab, "M2W sab"); S.track(d, "M2W offer"); }
    post.call(h, t, d, tr);
  };
  const off = h.on("lw:mb:sab", (m) => { if (!S.inn) { S.inn = true; S.track(m.sab, "W2M sab"); } });
  h.on("t:done", (d) => { S.done = d; });
  for (let i = 0; i < cycles; i++) await retainCycle(lib, S, i, pin && i === 0);
  off();
  await settleAll();
  // Nothing is untracked, so the tracker reports each object once, when it is collected. What is left is held.
  for (const r of leaks) S.tags.delete(r.slice(r.indexOf(":") + 1));
  return { cycles, tracked: S.tracked, delivered: S.delivered, size: tracker.size(), collected: leaks.length, held: [...S.tags],
    findings: tracker.audit().length, warnings: warns.length, ...heldOn(h), workers: mockRegistry.liveWorkers() - workers, pinned: S.keep.length };
}

/** "" when every cycle ran whole and left nothing. */
function retainWhy(r) {
  if (r.tracked !== PER_CYCLE * r.cycles) return "tracked " + r.tracked + " != " + PER_CYCLE * r.cycles;
  if (r.delivered !== 2 * r.cycles) return "delivered " + r.delivered + " != " + 2 * r.cycles;
  if (r.size !== 0) return r.size + " of " + r.tracked + " tracked objects still held (" + r.held.slice(0, 4).join(", ") + ")";
  if (r.listeners !== 0) return r.listeners + " lw:mb listeners left";
  if (r.entries !== 0) return r.entries + " lane ids left";
  if (r.workers !== 0) return r.workers + " workers still live";
  if (r.collected !== r.tracked) return "collected " + r.collected + " != " + r.tracked;
  return r.findings + r.warnings === 0 ? "" : r.findings + " findings, " + r.warnings + " warnings";
}

async function retentionTier() {
  const show = (what, r) => log("    M7 " + what + ": cycles=" + r.cycles + " tracked=" + r.tracked + " delivered=" + r.delivered +
    " size=" + r.size + " collected=" + r.collected + " findings=" + r.findings + " warnings=" + r.warnings +
    " listeners=" + r.listeners + " lane ids=" + r.entries + " live workers=" + r.workers);
  const r = await retainRun(LIVE, CYCLES, false), why = retainWhy(r);
  show("retention", r);
  if (why !== "") throw fail("M7 retention: " + why);
  const control = (what, x, want) => {
    const bad = controlWhy(retainWhy(x), want);
    if (bad !== "") throw fail("M7 retention control " + what + ": " + bad);
    log("    M7 retention control " + what + ": " + retainWhy(x));
  };
  // The kept consumer holds its onRecord function and its SAB, the kept producer its offer, and nothing else stays.
  const pinned = await retainRun(LIVE, CONTROL_CYCLES, true);
  show("retention control pinned", pinned);
  control("both lanes kept", pinned, "3 of 256 tracked objects still held (onRecord 0, M2W offer 0, W2M sab 0)");
  // retireLanes() keeps every producer it retired: the offer of each one stays, its SAB does not.
  const keepsP = await retainRun(await mutant(A_RETIRE, T_RETIRE), CONTROL_CYCLES, false);
  show("retention control retireLanes", keepsP);
  control("retireLanes() keeps the producers", keepsP,
    "64 of 256 tracked objects still held (M2W offer 0, M2W offer 1, M2W offer 2, M2W offer 3)");
  // seal() without its offAll(): the two listeners of each consumer stay, and hold the same two objects.
  const noOff = await retainRun(await mutant(A_SEALOFF, "else i32 = hc;\n    }"), CONTROL_CYCLES, false);
  show("retention control sealNoOff", noOff);
  control("seal() keeps its listeners", noOff,
    "128 of 256 tracked objects still held (onRecord 0, W2M sab 0, onRecord 1, W2M sab 1)");
  control("seal() keeps its listeners, the size let through", { ...noOff, size: 0 }, "128 lw:mb listeners left");
}

export async function m7Tier() {
  if (!SAB_OK) throw fail("M7: no SharedArrayBuffer/Atomics (fail closed)");
  await l7Tier();
  await retentionTier();
}
