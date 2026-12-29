// test/torture/mb-wake.mjs -- the mailbox wake-up tier (decisions/0003 T-02 row L10,
// B6b). Registered by test/torture.mjs after M9; also its own worker entry
// (workerData.mode "wake").
//
//   M10 L10 on one thread: R = 100 bursts of 1000 records (CAP 1024, so no FULL) on a
//       lane started 50,500 records before the wrap, so that burst 51 crosses it and the
//       consumer sleeps on both sides of it. All of it, controls included, at both edges
//       (mb-entry.mjs EDGES): 2^31 on a lane kept on 32-bit positions, as with an end up
//       to 1.7.0, and 2^30 on a lane of two new ends. In the turn of each burst,
//       after its last push, one raw notify(TAIL, 1) must wake nobody (wakeOk). Three
//       paths, each under the exact record oracle:
//       watched   watch(), push(): R + 1 waitAsync calls, R waiters woken by push();
//       manual    wake "manual", drain() on setImmediate: watch() is false, 0 waitAsync
//                 calls, ARMED 0 at every reading;
//       slab      watch(), pushSlab(): as watched.
//       Controls (R = 4), SPLICE mutants of the live Worker.js text, each judged by
//       l10Why() and held to its exact reason: noNotify and noNotifySlab (the notify
//       line of push() / pushSlab() removed), oneRecPerWake (a pass ends after one
//       record), shift (onRecord gets the next slot; watched and manual). Cross-judge:
//       the watched run judged as manual, and the manual run as watched.
//       C10-s, a hand-made writer of one record on a lane with a real consumer:
//       stale     loads ARMED before the consumer arms, and notifies by that value: the
//                 probe wakes 1; without a probe 0 of 1 is delivered after 64 turns, and
//                 a notify by the test then delivers it;
//       reload    loads ARMED after its TAIL store: 0, and 1 of 1;
//       early     loads ARMED before its TAIL store, but after the consumer armed: 0,
//                 and 1 of 1 (the old value is the fault, not the order alone).
//       L10 on two threads (CAP 64), WP: a worker produces, main consumes (f64); WC: a
//       worker consumes, main produces (i32). Two phases on one lane:
//       held      20 rounds. The consumer, asleep, blocks its own thread; the producer
//                 pushes 64 OK and 1 FULL and probes. Nobody can arm in between, so the
//                 probe must wake nobody. Then the consumer's thread goes on.
//       free      2000 bursts of 1 to 128 records, a FULL retried. The consumer is only
//                 ever woken. After each burst the producer spins until HEAD is TAIL, so
//                 the next push lands near the arming. When HEAD stands still for 100 ms
//                 it asks (a message) and pushes nothing until the answer: the consumer
//                 runs 64 turns of its own event loop, then reads the lane. Nothing
//                 unread: a slow host, go on. Unread and a waiter asleep: "lost wake".
//                 Unread and no waiter: "stuck pass". The 100 ms only starts a question.
//                 The question is asked 20 times without need (every 100th burst), and
//                 once the callback of a record waits for it.
//       Controls, both variants, which ask after 1 ms: noNotify (held: the probe wakes 1 in
//       4 of 4 rounds; free: lost wake at burst 1), deafWake (a wake runs no pass; free:
//       stuck pass at burst 1), shift (onRecord gets the next slot; free: every record
//       fails the oracle), and a throw on the worker's side of the engine, which must come
//       out as its own text.
//       After every run that does not throw, controls included: 0 waiters once the
//       consumer is disposed, and both __lwMb registries empty. After every thread run,
//       the throws included: the worker's thread ended and main's registry empty.
//
// Pins: clauses that no control of this tier reaches. Drop any one of them and M10
// stays green (each was dropped once, 2026-12-15):
//   - l10Why(): "after 64 turns with no delivery"; the count of woken waiters (wakeOk
//     fails first); the value of watch(); ARMED on the manual path (the call count fails
//     first); delivered != R x 1000 (only a push() that refuses a record gets there);
//     the wrap (a check of this test's own start position); the rest after dispose();
//   - C10-s: the compare of the delivered record, the rescue (the notify wakes 1, then 1
//     of 1), and the rest after dispose();
//   - heldWhy(): "after 64 turns with no delivery"; the 64 OK + 1 FULL per round;
//   - freeWhy(): the record whose callback waits for an ask, and the floor of 21 asks
//     (checks of this test's own questions); the delivered total; the floor of waitAsync
//     calls;
//   - threads: the rest after dispose(), the end of the worker's thread and main's ids.
//
// What it cannot see:
//   - on one thread, a race between push() and the arming: no push runs inside arm()
//     (test/mailbox.test.js "B5b A2" and tier MO have that window). An engine that loads
//     ARMED, or notifies, before its TAIL store (C10-r) passes there: the consumer is
//     asleep before the first push of every burst;
//   - in the held phase, any race between push() and the arming, by construction;
//   - in the free phase, a lost wake that a later push of the same burst heals, and a race
//     that the schedule never hits. Measured, 5 runs per variant (2026-12-15, Node v26.8.2,
//     darwin arm64, a busy host): C10-r's ARMED load before the TAIL store was caught in 0
//     of 10 runs, an ARMED stored after the wait ("B5b A2", armLate) in 10 of 10;
//   - on two threads, pushSlab(): both variants run push() only;
//   - on the manual path wakeOk proves nothing: nobody arms, so the probe has nobody to
//     wake. The gates there are the oracle, the 0 calls and ARMED 0;
//   - the oracle and the waitAsync count alone pass noNotify: the probe wakes the
//     consumer it finds asleep. wakeOk sees it, and so does the count of woken waiters;
//   - the rest of the wait machine: unwatch(), terminate(), a producer that ends under a
//     sleeping consumer, a producer that is replaced (adopt()), the task that follows an
//     at-once wake (defer()), fallback records, an onRecord or post() that throws, and
//     whether dispose() sends its bye (dropped here): test/mailbox.test.js, "B5b" tests;
//   - allocation and retention per message (test/mailbox.test.js "B5b A12").
//
// The probe changes what it reads (it wakes the waiter), so l10Why() judges it first.
// Waits for a delivery are counted in turns of the consumer's event loop, not in ms: a
// notify, by its own thread or by the other one, was followed by the pass within 1 turn in
// 25,000 of 25,000 rounds (2026-12-15, Node v26.8.2, darwin arm64); the limit is 64. The 30 s
// limits are FAIL timeouts, never a measurement.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { mailbox } from "../../Worker.js";
import { syncPair, xorshift32, nodeThreadTransport } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import * as L from "./mb-layout.mjs";
import { oracleOk, wakeOk } from "./mailbox.mjs";
import {
  LIMIT_MS, EDGES, seedEdge, wrapWhy, rawWord, until, producerState, consumerState, pushOne, drainOne,
  slabProducerState, slabConsumerState, pushSlabOne,
} from "./mb-entry.mjs";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const SELF = fileURLToPath(import.meta.resolve("./mb-wake.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const WAIT_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined" && typeof Atomics.waitAsync === "function";
const immediate = () => new Promise((r) => setImmediate(r));

// L10. WORDS / SLOT_WORDS: the slab path's layout. KEY, KEY_S: salts, the lane number in hex.
const L10 = Object.freeze({ ID: 19, CAP: 1024, W: 3, TYPE: "i32", BURST: 1000, R: 100, R_CTRL: 4,
  WORDS: 1, SLOT_WORDS: 4, KEY: 0x6d620a02, KEY_S: 0x6d620a12 });
const C10S = Object.freeze({ ID: 20, CAP: 8, W: 3, TYPE: "i32" });
const TURNS = 64;

// SPLICE anchors, each exactly once in Worker.js.
const A_NOTIFY = "if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);";
const A_NOTIFY_S = "if (Atomics.load(i32, 72) !== 0) { Atomics.notify(i32, 32, 1); }";
const A_BREAK = "if (pv === null) break;";
const A_RECORD = "onRecord(v, (h & mask) * w);";
const A_WAKE = "if (watching) { if (own) defer(); else pass(); }";

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

// ---------------------------------------------------------------------------
// L10, one thread: R bursts on one path, over any mailbox factory (live or spliced).
// ---------------------------------------------------------------------------
/** path: "watched", "manual" or "slab"; old: an edge's. The caller judges the result with l10Why(). */
export async function oneThread(mb, path, R, old) {
  const { ID, CAP, W, TYPE, BURST, WORDS, SLOT_WORDS, KEY, KEY_S } = L10;
  const slab = path === "slab", manual = path === "manual";
  const [pt, ct] = syncPair(true);
  if (old) L.oldRange(ct);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });   // the tap
  const layout = slab ? { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS } : { capacity: CAP, words: W, type: TYPE };
  const prod = mb(pt, layout, { role: "producer", mode: "shared", id: ID });
  const P = slab ? slabProducerState(prod, SEED ^ KEY_S, WORDS, SLOT_WORDS, TYPE) : producerState(prod, SEED ^ KEY, W, TYPE);
  const C = slab ? slabConsumerState(SEED ^ KEY_S, WORDS, SLOT_WORDS, TYPE) : consumerState(SEED ^ KEY, W, TYPE);
  const pushRec = slab ? pushSlabOne : pushOne;
  C.lane = mb(ct, layout, { role: "consumer", mode: "shared", id: ID, onRecord: C.onRecord, ...(manual ? { wake: "manual" } : {}) });
  if (!C.lane.attached || sab === null) throw fail("M10 " + path + ": the lane never attached / the SAB was not tapped");
  const h = L.hdr(sab), start = 2 ** (old ? 31 : 30) - (R / 2) * BURST - BURST / 2;
  seedEdge(h, { start, old }, "M10 " + path);   // both sides idle

  const o = { path, R, start, old, watch: false, calls: 0, woken: 0, probed: 0, stranded: 0, armedSeen: 0, stuck: "",
    accepted: 0, full: 0, delivered: 0, mismatches: 0, firstBad: -1, tail: 0, waiters: 0, ids: 0 };
  const realNotify = Atomics.notify, realWait = Atomics.waitAsync;
  // true once every accepted record is delivered and the consumer sleeps again; false after TURNS turns with no delivery.
  const asleep = async () => {
    let seen = C.seen;
    for (let k = 0; k < TURNS && C.seen <= P.accepted;) {
      if (C.seen === P.accepted && Atomics.load(h, L.ARMED) === 1) return true;
      await immediate();
      if (C.seen === seen) k++; else { seen = C.seen; k = 0; }
    }
    return false;
  };
  const readArmed = () => { if (Atomics.load(h, L.ARMED) !== 0) o.armedSeen++; };
  Atomics.waitAsync = function (...a) { o.calls++; return realWait.apply(Atomics, a); };
  Atomics.notify = function (ta, ix, n) {
    const r = realNotify.call(Atomics, ta, ix, n);
    if (ta.buffer === sab && ix === L.TAIL) o.woken += r;
    return r;
  };
  try {
    o.watch = C.lane.watch();
    let ok = manual || await asleep();
    for (let b = 1; b <= R && ok; b++) {
      for (let k = 0; k < BURST; k++) pushRec(P);
      const r = realNotify.call(Atomics, h, L.TAIL, 1);       // the probe, in the burst's own turn
      o.probed += r;
      if (!wakeOk(r)) o.stranded++;
      if (manual) {
        readArmed();
        await immediate();
        drainOne(C);
        readArmed();
      } else ok = await asleep();
      if (!ok) o.stuck = "burst " + b + ": ";
    }
    if (!ok) o.stuck += "seen " + C.seen + " of " + P.accepted + ", ARMED " + Atomics.load(h, L.ARMED) + " after " + TURNS + " turns with no delivery";
  } finally {
    Atomics.waitAsync = realWait;
    Atomics.notify = realNotify;
    o.tail = Atomics.load(h, L.TAIL);
    o.waiters = endBoth(ct, C.lane, P.lane, h);
  }
  o.accepted = P.accepted; o.full = P.full;
  o.delivered = C.seen; o.mismatches = C.mismatches; o.firstBad = C.firstBad;
  o.ids = idsOf(pt, ct);
  return o;
}

/**
 * Dispose the consumer, count the waiters it left, then dispose the producer. The
 * consumer's bye is dropped: the producer it ends notifies at TAIL too, and that
 * would hide a consumer whose dispose() leaves its own waiter asleep.
 */
function endBoth(ct, cons, prod, h) {
  ct.post = () => {};
  cons.dispose();
  const n = Atomics.notify(h, L.TAIL, Infinity);
  prod.dispose();
  return n;
}

const idsOf = (pt, ct) => pt.__lwMb.producer.size + pt.__lwMb.consumer.size + ct.__lwMb.producer.size + ct.__lwMb.consumer.size;

/** "" or what a run left behind after dispose(); asked of the controls too. */
const restWhy = (o) => o.waiters + o.ids === 0 ? "" : "after dispose(): " + o.waiters + " waiters, __lwMb holds " + o.ids + " ids";

/** "" or the first L10 clause that fails; `as`: the path to judge the run as. */
export function l10Why(o, as = o.path) {
  const manual = as === "manual", calls = manual ? 0 : o.R + 1, woken = manual ? 0 : o.R, n = o.R * L10.BURST, wrap = wrapWhy(o.tail, o);
  if (!wakeOk(o.probed)) return "wakeOk: the probe woke a waiter after " + o.stranded + " of " + o.R + " bursts";
  if (o.stuck !== "") return o.stuck;
  if (o.calls !== calls) return "calls " + o.calls + " != " + calls;
  if (o.woken !== woken) return "woken " + o.woken + " != " + woken;
  if (o.watch === manual) return "watch() returned " + o.watch;
  if (manual && o.armedSeen !== 0) return "ARMED nonzero at " + o.armedSeen + " readings";
  if (!oracleOk(o.accepted, o.delivered, o.mismatches)) {
    return "oracle accepted=" + o.accepted + " delivered=" + o.delivered + " mismatches=" + o.mismatches + " first bad record " + o.firstBad;
  }
  if (o.delivered !== n) return "delivered " + o.delivered + " != " + n;
  if (wrap !== "") return wrap;
  return restWhy(o);
}

export const l10Line = (o) => "bursts=" + o.R + " calls=" + o.calls + " woken=" + o.woken + " probe sum=" + o.probed + " watch()=" + o.watch +
  (o.path === "manual" ? " ARMED nonzero=" + o.armedSeen : "") + " accepted=" + o.accepted + " FULL=" + o.full + " delivered=" + o.delivered +
  " mismatches=" + o.mismatches + " TAIL=" + o.tail + " waiters=" + o.waiters + " __lwMb=" + o.ids;

// ---------------------------------------------------------------------------
// C10-s: one raw record by a hand-made writer, the consumer real and watched.
// ---------------------------------------------------------------------------
/**
 * kind: "stale", "reload" or "early" (file comment). probe true: leg A, the probe in
 * the publishing turn. probe false: leg B, TURNS turns and no probe, then the count,
 * then (when nothing came) one rescue notify and TURNS turns more.
 */
export async function c10s(kind, probe) {
  const { ID, CAP, W, TYPE } = C10S;
  const [pt, ct] = syncPair(true);
  let sab = null, seen = 0, bad = 0;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });   // the tap
  const layout = { capacity: CAP, words: W, type: TYPE };
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared", id: ID });   // offers the SAB, never pushes
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", id: ID, onRecord: (v, off) => {
    seen++;
    for (let k = 0; k < W; k++) if (v[off + k] !== rawWord(k)) { bad++; break; }
  } });
  if (!cons.attached || sab === null) throw fail("M10 C10-s: the lane never attached / the SAB was not tapped");
  const h = L.hdr(sab), pv = new Int32Array(sab, L.PAYLOAD, CAP * W), o = { kind, armed: -1, probed: -1, delivered: -1, rescue: -1, after: -1, bad: 0, waiters: 0, ids: 0 };
  const turns = async () => { for (let k = 0; k < TURNS; k++) await immediate(); };
  try {
    if (kind === "stale") o.armed = Atomics.load(h, L.ARMED);
    if (!cons.watch()) throw fail("M10 C10-s: watch() returned false");
    for (let k = 0; Atomics.load(h, L.ARMED) !== 1; k++) {
      if (k === TURNS) throw fail("M10 C10-s: the consumer did not arm in " + TURNS + " turns");
      await immediate();
    }
    if (kind === "early") o.armed = Atomics.load(h, L.ARMED);
    const t = Atomics.load(h, L.TAIL), e = L.elemOf(t, CAP, W);
    for (let k = 0; k < W; k++) pv[e + k] = rawWord(k);
    Atomics.store(h, L.TAIL, (t + 1) | 0);
    if (kind === "reload") o.armed = Atomics.load(h, L.ARMED);
    if (o.armed !== 0) Atomics.notify(h, L.TAIL, 1);
    if (probe) o.probed = Atomics.notify(h, L.TAIL, 1);
    else {
      await turns();
      o.delivered = seen;
      if (seen === 0) {
        o.rescue = Atomics.notify(h, L.TAIL, 1);
        await turns();
        o.after = seen;
      }
    }
  } finally {
    o.waiters = endBoth(ct, cons, prod, h);
  }
  o.bad = bad;
  o.ids = idsOf(pt, ct);
  return o;
}

/** "" or the first C10-s clause that fails, leg A (`a`) or leg B (`b`). */
const c10sWhyA = (a) => wakeOk(a.probed) ? "" : "wakeOk: the probe woke " + a.probed;
const c10sWhyB = (b) => b.delivered === 1 ? "" : "delivered " + b.delivered + " of 1 after " + TURNS + " turns";

async function c10sStep(kind, armed, wantA, wantB) {
  const a = await c10s(kind, true), b = await c10s(kind, false), wa = c10sWhyA(a), wb = c10sWhyB(b), tag = "M10 C10-s " + kind;
  log("    " + tag + ": ARMED read=" + a.armed + "/" + b.armed + " | A probe=" + a.probed + " why='" + wa + "' | B delivered=" + b.delivered +
    " why='" + wb + "' rescue=" + (b.rescue < 0 ? "none" : b.rescue + ", then " + b.after + " of 1"));
  if (a.armed !== armed || b.armed !== armed) throw fail(tag + ": the writer read ARMED " + a.armed + " / " + b.armed + " != " + armed);
  if (wa !== wantA) throw fail(tag + " leg A: why '" + wa + "' != '" + wantA + "'" + (wa === "" ? " (decorative)" : ""));
  if (wb !== wantB) throw fail(tag + " leg B: why '" + wb + "' != '" + wantB + "'" + (wb === "" ? " (decorative)" : ""));
  if (wantB !== "" && (b.rescue !== 1 || b.after !== 1)) throw fail(tag + " leg B: the rescue notify woke " + b.rescue + ", then " + b.after + " of 1 != 1, 1 of 1");
  for (const o of [a, b]) {
    if (o.bad !== 0) throw fail(tag + ": the delivered record is not the one written");   // leg B only: leg A ends before a delivery
    if (restWhy(o) !== "") throw fail(tag + ": " + restWhy(o));
  }
}

// ---------------------------------------------------------------------------
// M10.
// ---------------------------------------------------------------------------
function mutate(text, anchor, to, id) {
  const m = splice(text, anchor, to);      // 0 or 2+ occurrences: "source drifted"
  if (m === text) throw fail("M10 " + id + ": the mutant equals the live text (decorative)");
  return m;
}

export async function m10Tier() {
  if (!WAIT_OK) throw fail("M10: no SharedArrayBuffer / Atomics.waitAsync (fail closed)");
  const { R, R_CTRL, BURST } = L10;
  for (const { name, old } of EDGES) {
    const runs = {};
    for (const path of ["watched", "manual", "slab"]) {
      const o = runs[path] = await oneThread(mailbox, path, R, old), why = l10Why(o), tag = "M10 L10 " + path + " " + name;
      log("    " + tag + ": " + l10Line(o) + " why='" + why + "'");
      if (why !== "") throw fail(tag + ": " + why);
    }
    for (const [path, as, want] of [["watched", "manual", "calls " + (R + 1) + " != 0"], ["manual", "watched", "calls 0 != " + (R + 1)]]) {
      const why = l10Why(runs[path], as), tag = "M10 cross-judge " + path + " " + name + " as " + as;
      log("    " + tag + ": why='" + why + "'");
      if (why !== want) throw fail(tag + ": why '" + why + "' != '" + want + "'" + (why === "" ? " (decorative)" : ""));
    }
  }

  // Controls. Spliced after the live runs, so a broken engine is judged by the gate, not by an anchor.
  const text = readFileSync(WORKER_JS, "utf8"), n = R_CTRL * BURST;
  const control = async (id, anchor, to, path, want, also) => {
    const mb = (await importText(mutate(text, anchor, to, id))).mailbox;
    for (const { name, old } of EDGES) {
      const o = await oneThread(mb, path, R_CTRL, old), why = l10Why(o), tag = "M10 control " + id + " " + path + " " + name;
      log("    " + tag + ": " + l10Line(o) + " why='" + why + "'");
      if (why !== want) throw fail(tag + ": why '" + why + "' != '" + want + "'" + (why === "" ? " (decorative)" : ""));
      if (also && !also(o)) throw fail(tag + ": " + l10Line(o) + " (want calls " + (R_CTRL + 1) + ", woken 0, " + n + " delivered intact)");
      if (restWhy(o) !== "") throw fail(tag + ": " + restWhy(o));
    }
  };
  // Without the notify every burst leaves the consumer asleep, and the probe then wakes it: nothing is missing at the end.
  const asleepW = "wakeOk: the probe woke a waiter after " + R_CTRL + " of " + R_CTRL + " bursts";
  const rescued = (o) => o.calls === R_CTRL + 1 && o.woken === 0 && o.probed === R_CTRL && o.stuck === "" && o.delivered === n && oracleOk(o.accepted, o.delivered, o.mismatches);
  await control("noNotify", A_NOTIFY, "", "watched", asleepW, rescued);
  await control("noNotifySlab", A_NOTIFY_S, "", "slab", asleepW, rescued);
  await control("oneRecPerWake", A_BREAK, "if (pv === null || watching) break;", "watched", "calls " + (n + 1) + " != " + (R_CTRL + 1));
  const shifted = "oracle accepted=" + n + " delivered=" + n + " mismatches=" + n + " first bad record 0";
  for (const path of ["watched", "manual"]) await control("shift", A_RECORD, "onRecord(v, ((h + 1) & mask) * w);", path, shifted);

  await c10sStep("stale", 0, "wakeOk: the probe woke 1", "delivered 0 of 1 after " + TURNS + " turns");
  await c10sStep("reload", 1, "", "");
  await c10sStep("early", 1, "", "");
  await threadLegs(text);
}

// ---------------------------------------------------------------------------
// L10 on two threads. consumerSide() and producerSide() run on either thread; the
// stage words belong to the role, not to the thread.
// ---------------------------------------------------------------------------
const L10T = Object.freeze({ ID: 21, CAP: 64, W: 3, H: 20, H_CTRL: 4, B: 2000, MAX: 128, ASK_EVERY: 100, HOLD_BURST: 50,
  TRIGGER_MS: 100, TRIGGER_CTRL_MS: 1, OP: 0x6d620a01, KEY: 0x6d620a03 });
const TYPES = Object.freeze({ WP: "f64", WC: "i32" });

// ctl words (Int32Array on its own SAB).
const C_STAGE = 0;     // consumer: r asleep and blocked for held round r, H + 1 asleep before the free phase, C_STUCK, C_DONE
const P_STAGE = 1;     // producer: r held round r pushed and probed
const ERR = 2;         // length of the worker's error text, 0 none
const HOLD_AT = 3;     // the record whose callback waits for an ask (-1 none), and
const HOLD_ASK = 4;    // the number of asks before it
const ASKS = 5, ANS = 6;                                        // asks so far (producer), answers so far (consumer)
const A_HEAD = 7, A_TAIL = 8, A_WAITERS = 9;                    // the last answer
const TEXT = 16, TEXT_MAX = 400;
const C_STUCK = 0x7ffe, C_DONE = 0x7fff;

function signal(ctl, idx, v) {
  Atomics.store(ctl, idx, v);
  Atomics.notify(ctl, idx);
}

/** Worker side: leave the error's text in ctl, where main finds it even while it blocks, and wake main. */
function putErr(ctl, e) {
  if (Atomics.load(ctl, ERR) !== 0) return;
  const s = (String((e && e.message) || e) || "no text").slice(0, TEXT_MAX);
  for (let k = 0; k < s.length; k++) Atomics.store(ctl, TEXT + k, s.charCodeAt(k));
  Atomics.store(ctl, ERR, s.length);
  for (let k = 0; k < TEXT; k++) Atomics.notify(ctl, k);
}

/** Main side: throw the worker's own text, if it left one. */
function errCheck(ctl) {
  const n = Atomics.load(ctl, ERR);
  if (n === 0) return;
  let s = "";
  for (let k = 0; k < n; k++) s += String.fromCharCode(Atomics.load(ctl, TEXT + k));
  throw fail("M10 worker: " + s);
}

/** Block this thread until ctl[idx] >= atLeast and return the word; -1 after 30 s. */
function blockOn(ctl, idx, atLeast) {
  const deadline = Date.now() + LIMIT_MS;
  for (;;) {
    const v = Atomics.load(ctl, idx);
    if (v >= atLeast) return v;
    errCheck(ctl);
    if (Date.now() > deadline) return -1;
    Atomics.wait(ctl, idx, v, 250);
  }
}

function mustReach(ctl, idx, atLeast, what) {
  const v = blockOn(ctl, idx, atLeast);
  if (v < 0) throw fail("M10 " + what + ": no progress for 30 s (FAIL timeout)");
  return v;
}

const sizeOf = (t) => t.__lwMb ? t.__lwMb.producer.size + t.__lwMb.consumer.size : 0;

async function consumerSide(t, ctl, cfg, mb, check) {
  const { ID, CAP, W, KEY } = L10T, type = TYPES[cfg.variant], post = t.post;
  const C = consumerState(SEED ^ KEY, W, type), o = { calls: 0, stuck: "", hold: 0, waiters: 0 };
  let sab = null, h = null, stop = null;
  const stopped = new Promise((r) => { stop = r; });
  t.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });   // the tap
  t.on("w:stop", stop);
  t.on("w:ask", async (n) => {
    for (let k = 0; k < TURNS; k++) await immediate();
    const head = Atomics.load(h, L.HEAD), tail = Atomics.load(h, L.TAIL);
    Atomics.store(ctl, A_HEAD, head);
    Atomics.store(ctl, A_TAIL, tail);
    Atomics.store(ctl, A_WAITERS, head === tail ? 0 : Atomics.notify(h, L.TAIL, Infinity));   // it wakes them: only when records are unread
    signal(ctl, ANS, n);
  });
  // The record HOLD_AT: its callback returns only after an ask that came later than the push before it.
  const holdHere = () => { o.hold = blockOn(ctl, ASKS, Atomics.load(ctl, HOLD_ASK) + 1) < 0 ? 2 : 1; };
  const realWait = Atomics.waitAsync;
  Atomics.waitAsync = function (...a) { o.calls++; return realWait.apply(Atomics, a); };
  let watchdog = null;
  try {
    C.lane = mb(t, { capacity: CAP, words: W, type }, { role: "consumer", mode: "shared", id: ID, onRecord: (v, off) => {
      if (C.seen === Atomics.load(ctl, HOLD_AT)) holdHere();
      C.onRecord(v, off);
    } });
    await until(() => C.lane.attached && sab !== null, "M10 consumer attach", check);
    h = L.hdr(sab);
    if (!C.lane.watch()) throw fail("M10 " + cfg.variant + ": watch() returned false");
    // true once `n` records are delivered and the consumer sleeps; false after TURNS turns with no delivery.
    const asleep = async (n) => {
      let seen = C.seen;
      for (let k = 0; k < TURNS && C.seen <= n;) {
        if (C.seen === n && Atomics.load(h, L.ARMED) === 1) return true;
        await immediate();
        if (C.seen === seen) k++; else { seen = C.seen; k = 0; }
      }
      o.stuck = "held: seen " + C.seen + " of " + n + ", ARMED " + Atomics.load(h, L.ARMED) + " after " + TURNS + " turns with no delivery";
      return false;
    };
    let ok = true;
    for (let r = 1; r <= cfg.H && ok; r++) {
      ok = await asleep((r - 1) * CAP);
      if (!ok) break;
      signal(ctl, C_STAGE, r);             // the same turn as the look at ARMED
      mustReach(ctl, P_STAGE, r, cfg.variant + " held round " + r);
    }
    if (ok) ok = await asleep(cfg.H * CAP);
    signal(ctl, C_STAGE, ok ? cfg.H + 1 : C_STUCK);

    // Free: nothing here looks at the lane until the producer says stop. The watchdog looks at the other thread only.
    if (check) {
      let asks = -1, seen = -1, last = Date.now();
      watchdog = setInterval(() => {
        const a = Atomics.load(ctl, ASKS), now = Date.now();
        if (a !== asks || C.seen !== seen) { asks = a; seen = C.seen; last = now; }
        else if (now - last > 2 * LIMIT_MS) stop("M10 " + cfg.variant + ": the producer gave no sign for 60 s (FAIL timeout)");
      }, 1000);
      check.gone = stop;
    }
    const why = await stopped;
    if (check) check("M10 " + cfg.variant + " free phase");
    if (typeof why === "string") throw fail(why);
  } finally {
    clearInterval(watchdog);
    Atomics.waitAsync = realWait;
    if (C.lane !== null) {
      t.post = () => {};                   // the bye is dropped, as in endBoth()
      C.lane.dispose();
      t.post = post;
      if (h !== null) o.waiters = Atomics.notify(h, L.TAIL, Infinity);
    }
  }
  signal(ctl, C_STAGE, C_DONE);
  return { ...o, delivered: C.seen, mismatches: C.mismatches, firstBad: C.firstBad, cIds: sizeOf(t) };
}

async function producerSide(t, ctl, cfg, mb, check) {
  const { ID, CAP, W, KEY, OP, MAX, ASK_EVERY, HOLD_BURST } = L10T, type = TYPES[cfg.variant], post = t.post;
  const o = { probed: 0, stranded: 0, heldOk: 0, heldFull: 0, bursts: 0, planned: 0, asks: 0, verdict: "" };
  let sab = null, lane = null;
  t.post = (k, d, x) => { if (k === "lw:mb:sab" && d.sab !== null) sab = d.sab; return post(k, d, x); };   // the tap
  try {
    lane = mb(t, { capacity: CAP, words: W, type }, { role: "producer", mode: "shared", id: ID });
    const P = producerState(lane, SEED ^ KEY, W, type);
    await until(() => lane.attached && sab !== null, "M10 producer attach", check);
    t.post = post;
    const h = L.hdr(sab);

    let ok = true;
    for (let r = 1; r <= cfg.H && ok; r++) {
      ok = mustReach(ctl, C_STAGE, r, cfg.variant + " held round " + r + ", consumer asleep") < C_STUCK;
      if (!ok) break;
      for (let k = 0; k <= CAP; k++) pushOne(P);
      const n = Atomics.notify(h, L.TAIL, 1);
      o.probed += n;
      if (!wakeOk(n)) o.stranded++;
      signal(ctl, P_STAGE, r);
    }
    o.heldOk = P.accepted; o.heldFull = P.full;
    if (ok) ok = mustReach(ctl, C_STAGE, cfg.H + 1, cfg.variant + " free phase, consumer asleep") < C_STUCK;

    // One question to the consumer's thread. true: everything is delivered, go on.
    const ask = () => {
      const n = ++o.asks;
      signal(ctl, ASKS, n);
      post("w:ask", n);
      if (blockOn(ctl, ANS, n) < 0) throw fail("M10 " + cfg.variant + " burst " + o.bursts + ": no answer to ask " + n + " in 30 s (FAIL timeout)");
      const unread = (Atomics.load(ctl, A_TAIL) - Atomics.load(ctl, A_HEAD)) | 0, waiters = Atomics.load(ctl, A_WAITERS);
      if (unread === 0) return true;
      o.verdict = (waiters > 0 ? "lost wake" : "stuck pass") + " at burst " + o.bursts + ": " + unread + " unread, " + waiters + " waiters";
      return false;
    };
    // Spin until at most `max` records are unread; ask when HEAD stands still for cfg.trigger ms.
    const spinTo = (max) => {
      const tail = Atomics.load(h, L.TAIL);
      let head = Atomics.load(h, L.HEAD), since = 0;
      for (let n = 1; ; n++) {
        const now = Atomics.load(h, L.HEAD);
        if (((tail - now) | 0) <= max) return true;
        if (now !== head) { head = now; since = 0; }
        if ((n & 1023) !== 0) continue;
        errCheck(ctl);
        const ms = performance.now();
        if (since === 0) since = ms;
        else if (ms - since >= cfg.trigger) { if (!ask()) return false; since = 0; }
      }
    };
    const op = xorshift32(SEED ^ OP);
    for (let b = 1; b <= cfg.B && ok; b++) {
      const len = 1 + ((op() * MAX) | 0);
      o.bursts = b; o.planned += len;
      if (b === HOLD_BURST) { Atomics.store(ctl, HOLD_ASK, o.asks); Atomics.store(ctl, HOLD_AT, P.accepted); }
      for (let k = len; k > 0 && ok;) {
        if (pushOne(P) === mailbox.OK) k--;
        else ok = spinTo(CAP - 1);
      }
      if (ok) ok = b % ASK_EVERY === 0 ? ask() : spinTo(0);
    }
    post("w:stop", 0);
    // The consumer goes first: this end's dispose() notifies at TAIL too.
    mustReach(ctl, C_STAGE, C_DONE, cfg.variant + " end, consumer disposed");
    o.accepted = P.accepted; o.full = P.full - o.heldFull;
  } finally {
    t.post = post;
    if (lane !== null) lane.dispose();
  }
  o.pIds = sizeOf(t);
  return o;
}

/**
 * One run: a fresh worker, the other end on main. cfg: variant "WP" / "WC", H, B,
 * trigger (ms), text (a Worker.js text for both ends, null: the live one). `ended` and
 * `left` (the ids main's end still holds) are read after the worker is gone, and are
 * put on the error too when the run throws.
 */
export async function threadRun(cfg) {
  const ctlSab = new SharedArrayBuffer((TEXT + TEXT_MAX) * 4), ctl = new Int32Array(ctlSab);
  Atomics.store(ctl, HOLD_AT, -1);
  const mb = cfg.text === null ? mailbox : (await importText(cfg.text)).mailbox;
  const worker = new NodeWorker(SELF, { workerData: { mode: "wake", cfg, ctl: ctlSab } });
  let err = null, exited = false, end = null;
  const check = (what) => {
    errCheck(ctl);
    if (err) throw fail(what + ": worker error: " + (err && err.message));
    if (exited) throw fail(what + ": worker exited early");
  };
  check.gone = null;                       // wakes a consumer on main that waits for the producer's stop
  worker.on("error", (e) => { err = e; if (check.gone) check.gone(0); });
  worker.on("exit", () => { exited = true; if (check.gone) check.gone(0); });
  const t = nodeThreadTransport(worker);
  t.on("w:end", (m) => { end = m; });
  let out = null;
  try {
    const mine = await (cfg.variant === "WP" ? consumerSide : producerSide)(t, ctl, cfg, mb, check);
    await until(() => end !== null, "M10 " + cfg.variant + " worker tallies", check);
    out = { variant: cfg.variant, H: cfg.H, B: cfg.B, ...mine, ...end };
    out.ids = out.cIds + out.pIds;
    return out;
  } catch (e) {
    out = e;
    throw e;
  } finally {
    await worker.terminate();
    out.ended = exited;
    out.left = sizeOf(t);
  }
}

/** "" or what a thread run left behind, a run that threw included. */
const leftWhy = (o) => !o.ended ? "the worker's thread did not end" : o.left !== 0 ? "main's end still holds " + o.left + " ids" : "";

/** "" or the first clause of the held phase that fails. */
export function heldWhy(o) {
  if (!wakeOk(o.probed)) return "wakeOk: the probe woke a waiter after " + o.stranded + " of " + o.H + " held rounds";
  if (o.stuck !== "") return o.stuck;
  if (o.heldOk !== o.H * L10T.CAP || o.heldFull !== o.H) return "held: OK " + o.heldOk + " + FULL " + o.heldFull + " != " + o.H * L10T.CAP + " + " + o.H;
  return "";
}

/** "" or the first clause of the free phase that fails. Floors, not counts: how often a pass finds new records is the schedule's. */
export function freeWhy(o) {
  const asks = ((o.B / L10T.ASK_EVERY) | 0) + 1, calls = 1 + o.H + o.B, n = o.H * L10T.CAP + o.planned;
  if (o.verdict !== "") return o.verdict;
  if (o.hold !== 1) return "the record of burst " + L10T.HOLD_BURST + (o.hold === 0 ? " never waited for an ask" : " waited 30 s for an ask (FAIL timeout)");
  if (o.asks < asks) return "asks " + o.asks + " < " + asks;
  if (!oracleOk(o.accepted, o.delivered, o.mismatches)) {
    return "oracle accepted=" + o.accepted + " delivered=" + o.delivered + " mismatches=" + o.mismatches + " first bad record " + o.firstBad;
  }
  if (o.bursts !== o.B || o.delivered !== n) return "delivered " + o.delivered + " != " + n + " after " + o.bursts + " bursts";
  if (o.calls < calls) return "calls " + o.calls + " < " + calls;   // a pass serves one burst at most and arms once at least
  return "";
}

export const threadWhy = (o) => heldWhy(o) || freeWhy(o) || restWhy(o) || leftWhy(o);

export const threadLine = (o) => "held rounds=" + o.H + " OK=" + o.heldOk + " FULL=" + o.heldFull + " probe sum=" + o.probed +
  " | free bursts=" + o.bursts + " FULL=" + o.full + " asks=" + o.asks + " | accepted=" + o.accepted + " delivered=" + o.delivered +
  " mismatches=" + o.mismatches + " calls=" + o.calls + " waiters=" + o.waiters + " __lwMb=" + o.ids;

/** The thread legs and their controls. `trigger`: the ms of standstill before an ask, in the live runs. */
export async function threadLegs(text, trigger = L10T.TRIGGER_MS) {
  const { H, H_CTRL, B, MAX, CAP, OP, TRIGGER_CTRL_MS } = L10T, variants = ["WP", "WC"];
  for (const variant of variants) {
    const o = await threadRun({ variant, H, B, trigger, text: null }), why = threadWhy(o);
    log("    M10 L10 " + variant + ": " + threadLine(o) + " why='" + why + "'");
    if (why !== "") throw fail("M10 L10 " + variant + ": " + why);
  }

  const first = Math.min(CAP, 1 + ((xorshift32(SEED ^ OP)() * MAX) | 0));   // what burst 1 leaves unread
  const noNotify = mutate(text, A_NOTIFY, "", "noNotify"), deafWake = mutate(text, A_WAKE, "", "deafWake"),
    shift = mutate(text, A_RECORD, "onRecord(v, ((h + 1) & mask) * w);", "shift");
  for (const [id, mutant, h, wantHeld, wantText] of [
    ["noNotify", noNotify, H_CTRL, "wakeOk: the probe woke a waiter after " + H_CTRL + " of " + H_CTRL + " held rounds", "lost wake at burst 1: " + first + " unread, 1 waiters"],
    ["deafWake", deafWake, 0, "", "stuck pass at burst 1: " + first + " unread, 0 waiters"],
    ["shift", shift, 0, "", ""],           // no text here: it must fail the oracle on every record, and their number comes from the run
  ]) {
    for (const variant of variants) {
      const o = await threadRun({ variant, H: h, B, trigger: TRIGGER_CTRL_MS, text: mutant }), held = heldWhy(o), free = freeWhy(o), tag = "M10 control " + id + " " + variant;
      log("    " + tag + ": " + threadLine(o) + " held='" + held + "' free='" + free + "'");
      const n = o.planned, wantFree = wantText || "oracle accepted=" + n + " delivered=" + n + " mismatches=" + n + " first bad record 0";
      if (held !== wantHeld) throw fail(tag + ": held '" + held + "' != '" + wantHeld + "'" + (held === "" ? " (decorative)" : ""));
      if (free !== wantFree) throw fail(tag + ": free '" + free + "' != '" + wantFree + "'" + (free === "" ? " (decorative)" : ""));
      const left = restWhy(o) || leftWhy(o);
      if (left !== "") throw fail(tag + ": " + left);
    }
  }

  // A throw in the engine on the worker: in push() (WP), in a pass that nobody awaits (WC).
  for (const [variant, anchor, to] of [["WP", A_NOTIFY, "throw new Error(\"thrown in push\");"], ["WC", A_RECORD, "throw new Error(\"thrown in a pass\");"]]) {
    const tag = "M10 control worker throw " + variant, want = "M10 worker: " + (variant === "WP" ? "thrown in push" : "thrown in a pass");
    let got = "no throw", left = "";
    try { await threadRun({ variant, H: H_CTRL, B, trigger: TRIGGER_CTRL_MS, text: mutate(text, anchor, to, "worker throw") }); } catch (e) { got = String(e && e.message); left = leftWhy(e); }
    log("    " + tag + ": '" + got + "' thread and ids: " + (left || "gone"));
    if (got !== want) throw fail(tag + ": '" + got + "' != '" + want + "'");
    if (left !== "") throw fail(tag + ": " + left);
  }
}

// ---------------------------------------------------------------------------
// Worker side of one run.
// ---------------------------------------------------------------------------
if (!isMainThread && workerData && workerData.mode === "wake") {
  const ctl = new Int32Array(workerData.ctl), cfg = workerData.cfg, t = nodeThreadTransport(parentPort), post = t.post;
  // A pass runs from a wake, so its throw is nobody's to catch: it arrives here. Main may be blocked: the text goes into ctl.
  const die = (e) => { putErr(ctl, e); post("w:stop", 0); };
  process.on("uncaughtException", die);
  process.on("exit", () => { putErr(ctl, "the worker exited early"); });
  try {
    const mb = cfg.text === null ? mailbox : (await importText(cfg.text)).mailbox;
    post("w:end", await (cfg.variant === "WP" ? producerSide : consumerSide)(t, ctl, cfg, mb, null));
  } catch (e) {
    die(e);
  }
}
