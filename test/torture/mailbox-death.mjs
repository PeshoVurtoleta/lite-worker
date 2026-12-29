// test/torture/mailbox-death.mjs -- the mailbox tiers where an end dies or the
// SAB is refused (decisions/0003 T-01, B4). Registered by test/torture.mjs after
// M4 and before MC:
//
//   M5  L5: a worker producer pushes K records, writes one more by hand up to a
//       chosen point and exits. d1 = half the words, d2 = all of them, d3 = the
//       TAIL store too. Main drains only after the exit: K, K and K + 1 records.
//       The rows are K = 0, 1 and 7, and K = 7 wrapped at each edge of mb-entry.mjs
//       EDGES: 2^31 on 32-bit positions, as with an end up to 1.7.0, and 2^30.
//       d4 is the slab lane L5S (pushSlab): the hand-written record has its fixed
//       words, its length element and its slot words, and no TAIL store: K
//       records. Main checks all three before its first drain (an injector that
//       writes nothing fails); the control is the late TAIL store ("delivered
//       K+1 != K"), and that trace judged as d3s (d3 on the slab) is clean.
//       M5 proves the consumer and the commit point. It cannot see a push() that
//       publishes early, because the worker does the last write itself; the unit
//       test "push order: copy before TAIL store" covers that.
//       d4 cannot see a pushSlab() that publishes early either (the worker writes
//       record K + 1 by hand); test/mailbox-slab-copy.test.js "B5a A4 control:
//       publishFirst" and tier MO control sPublishFirst (row sSteady2) cover that.
//       At K = 0, d4 cannot tell a wrong ring stride from the right one (position
//       0 is element 0 for any stride); K = 1 catches it (reviewer mutant
//       sharedRingStride).
//       d3w is d3 under a watched consumer (L5W) on a real WorkerHandle: the
//       worker dies between push()'s TAIL store and its notify. The consumer
//       sleeps on at K (0, 1, 7, 7 wrapped at each edge) with ARMED 1 and the
//       record in its slot; nothing reports the death. That is a known state, not
//       a fault, and an engine that wakes by itself within the 64 turns after the exit trips
//       "known state (watched, dead producer)" on purpose. Then drain() gives the
//       record and keeps watching, or h.terminate() delivers it and ends the watch.
//       Controls, 23: each of the 10 cases judged as d3 while it sleeps and as d2 at
//       the end (20 times one condition, the count line of l5Why(): they test the
//       judge). Three have a cause of their own, in the producer or the engine: d3n
//       (the worker makes the notify and then dies: 2 != 1, so it is the missing
//       notify that keeps the lane asleep, not the death); and SPLICE sealNeither at
//       each edge (terminate() wakes nobody: 7 != 8). Pins with no control of
//       their own: HEAD, TAIL, ARMED, watching, STATE, the waiter count, the 1,0
//       of two drain() calls and the content of records 0 .. K - 1.
//       What d3w cannot see: a pushSlab() notify (a fixed lane only), a race
//       between the raw TAIL store and arm() (the consumer is at rest first), a
//       thread killed by the host rather than by process.exit(), an engine that
//       wakes by a timer later than those turns (a 20 ms poll passes), and whether
//       terminate() delivers from the private header copy or from the live SAB
//       (test/mailbox.test.js B3b A2' holds that).
//       test/mailbox.test.js B5b A11 has the same death at K = 5 of 8, not wrapped,
//       by counts only, with the same sealNeither control. New here: K = 0, 1,
//       CAP - 1 and a lane wrapped at each edge, the content of every record,
//       HEAD / TAIL / STATE, a rest counted in turns, and d3n.
//       M5 covers both directions. Reverse (L5R): main's producer on a real
//       WorkerHandle fills a ring of CAP 8, and the worker's consumer calls
//       process.exit(0) inside onRecord of record j, before drain() stores HEAD:
//       j = 0, 3, CAP - 1, j = 3 on a lane wrapped at each edge, on the fallback,
//       and with no refill before terminate(). After the exit: j + 1 callbacks, HEAD at
//       start + j (the record in flight is not counted; on the fallback no ack
//       at all), STATE 0, no bye. Until terminate() push() gives OK j times
//       (fallback: none), then FULL, still FULL three event-loop turns later: a
//       dead thread stores nothing, so that is the known state, not a fault.
//       These checks before terminate() pin a known state (decisions/0002, out
//       of scope list; the decisions/0003 B3b-1 note). An engine that ends the
//       lane by itself (STATE 1, or RETIRED from the first of those pushes on) trips them on
//       purpose, with "known-state pin moved: ..." and what to update.
//       After h.terminate() push() is RETIRED, TAIL unmoved, STATE 1, no lane id
//       left. Controls: the worker exits after drain() returned (HEAD at
//       start + CAP), and SPLICE noHook (terminate() without retireLanes: FULL).
//       What the reverse cannot see: a thread killed by the host (terminate()
//       from main, a crash) rather than process.exit() inside the callback; a
//       death inside a slab record (B5); a full() that never reads STATE (a dead
//       thread never stores STATE 1: B3b A3 and its control fullAlways1 hold
//       that); and a browser's Worker (ThreadWorker of mailbox-respawn.mjs is its
//       face over node:worker_threads). Pins, which no control or known mutant
//       reaches: the callback count, the acks, STATE 0 and no bye before
//       terminate(), the OK count before terminate() (the HEAD rule and the
//       wrapped fill catch its known mutants first), FULL after three turns, a
//       push() after terminate() moves no TAIL, the exit code and the record
//       compare. "No lane id left" is a backup check: withHandle() fails first
//       when a lane id stays on the handle.
//   M8  L8: the fallback under load, 3 runs x 4 lanes, with the window oracle on
//       every push; then 23 lanes whose consumers run in a real worker, 21 of
//       their offers altered on the wire: refused (one fault per why 1 to 5;
//       SLOTS and SLOT_BYTES share why 1 with byteLength and are left to B3a
//       A3), attached (the twins, untouched), C8 (a plain ArrayBuffer), and the
//       C11 must-fail models, and a gen that is no gen (0 and -1, in the SAB
//       word and in msg.gen: nak why 5 on the wire, neither end attached).
//
// The unit tests hold the same rules on one thread and are not repeated here:
// B3a A1 (window), A2 (FBN), A3 (why order, STATE 1, latch), A4 (REJECTED, never
// FULL forever), A7g (nak after the ack), A7k (the nak drops the SAB), A7p
// (transfer after any nak). New here: the producer's own offer altered in
// flight and cloned to a real thread, with the nak and the credit coming back
// under the oracle, and a real worker exit.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own exact reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { readFileSync } from "node:fs";
import { defineWorker, mailbox } from "../../Worker.js";
import { nodeThreadTransport } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import { withHandle, heldOn } from "./mailbox-respawn.mjs";
import { oracleOk, floorOk } from "./mailbox.mjs";
import * as L from "./mb-layout.mjs";
import {
  CTL, CTL_WORDS, W_DONE, SALT, L5, L5R, L5S, L8, L8R, EDGES, seedEdge, wrapWhy, rawWord,
  makeGen, slabGen, sameRecord, producerState, pushOne, until, windowBad, nak6Why, l8Side,
} from "./mb-entry.mjs";

const MB_ENTRY = fileURLToPath(import.meta.resolve("./mb-entry.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));
const LIVE = { defineWorker, mailbox };
// SPLICE anchor, exactly once in Worker.js: terminate() retires the lanes.
const A_RETIRE = "if (this.__lwMb !== undefined) retireLanes(this.__lwMb);";
// The same for seal(): terminate() wakes the sleeping waiter and queues the last pass.
const A_SEAL = "    if (disposed || sealed) return;\n    settle();\n    poke();\n";

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const CODE = Object.keys(mailbox);   // outcome names, by value

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

/** "" when a control failed with exactly the reason it must fail with. */
function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

// ---------------------------------------------------------------------------
// Plumbing: one mb-entry worker per run. Whatever happens in `body`, the worker
// is terminated and every lane main built is disposed; then no transport may
// still hold a lane id.
// ---------------------------------------------------------------------------
function spawn(data) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4);
  const worker = new NodeWorker(MB_ENTRY, { workerData: { ...data, seed: SEED, ctl: ctlSab } });
  const run = { worker, transport: nodeThreadTransport(worker), ctl: new Int32Array(ctlSab),
    lanes: [], ports: [], exitCode: null, expectExit: false, check: null };
  let err = null;
  worker.on("error", (e) => { err = e; });
  worker.on("exit", (code) => { run.exitCode = code; });
  run.ports.push(run.transport);
  run.check = (what) => {
    if (err) throw fail(what + ": worker error: " + err.message);
    if (run.exitCode !== null && !run.expectExit) throw fail(what + ": worker exited early");
  };
  return run;
}

const waitUntil = (run, pred, what) => until(pred, what, run.check);

/** Runs body on one worker; returns the lane ids main's transports still hold after dispose() (0, else it throws). */
async function withRun(what, data, body) {
  const run = spawn(data);
  let left = 0;
  try {
    await body(run);
  } catch (e) {
    e.seed = SEED;
    throw e;
  } finally {
    await run.worker.terminate();
    for (const lane of run.lanes) lane.dispose();
  }
  for (const { __lwMb: m } of run.ports) {
    const n = m ? m.producer.size + m.consumer.size : 0;
    left += n;
    if (n !== 0) throw fail(what + ": a transport still holds a lane id after dispose()");
  }
  return left;
}

// ---------------------------------------------------------------------------
// M5 -- L5: the producer thread dies inside a record.
// ---------------------------------------------------------------------------
const RAW = Int32Array.from({ length: L5.W }, (_, i) => rawWord(i));
// d4: the record the L5S worker writes by hand (mb-entry.mjs runL5S).
const RAW_S = Object.freeze({ fixed: Int32Array.from({ length: L5S.WORDS }, (_, i) => rawWord(i)), len: L5S.SLOT_WORDS,
  slot: Int32Array.from({ length: L5S.SLOT_WORDS }, (_, j) => rawWord(0x100 + j)) });
const isSlab = (variant) => variant === "d4" || variant === "d3s";

/** Is a the record b? Fixed: the W words. Slab ({ fixed, len, slot }): the fixed words, the length, then len slot words. */
function sameL5(slab, a, b) {
  if (!slab) return sameRecord(a, 0, b, L5.W, L5.TYPE);
  const { WORDS, TYPE } = L5S;
  return sameRecord(a.fixed, 0, b.fixed, WORDS, TYPE) && a.len === b.len && sameRecord(a.slot, 0, b.slot, a.len, TYPE);
}

/**
 * Did a consumer deliver what `variant` published? exp[0 .. K] come from the
 * generator. d3s is d3 on the slab lane: the judge of the d4 control's trace.
 */
function l5Why(variant, K, got, exp, raw) {
  const slab = isSlab(variant), want = variant === "d3" || variant === "d3s" ? K + 1 : K;
  if (sameL5(slab, raw, exp[K])) return "the raw record equals the generator's record " + K;
  if (got.length !== want) return "delivered " + got.length + " != " + want;
  for (let i = 0; i < K; i++) {
    if (!sameL5(slab, got[i], exp[i])) return "record " + i + " is not the generator's";
  }
  if (want > K && !sameL5(slab, got[K], raw)) return "record " + K + " is not the raw record";
  return "";
}

// A row that starts at 0, and the name of a wrapped one in a tag.
const AT_0 = Object.freeze({ name: "", start: 0, old: false });
const wrapped = (edge) => edge.start === 0 ? "" : " wrapped at " + edge.name;
/** The K column of a line: the rows from 0, then the wrapped ones. */
const colK = (c) => [...c.KS, ...EDGES.map((edge) => c.WRAP_K + "(" + edge.name + ")")].join("/");

/** One worker, one death. Returns [delivered after it, controls failed, lane ids left after dispose()]. */
async function l5Case(variant, K, edge) {
  const slab = variant === "d4", { ID, CAP, TYPE } = slab ? L5S : L5, d3 = variant === "d3";
  const { W } = L5, { WORDS, SLOT_WORDS } = L5S, { start, old } = edge;
  const tag = "M5 " + variant + " K=" + K + wrapped(edge);
  const must = (what, got, want) => { if (got !== want) throw fail(tag + ": " + what + " " + got + " != " + want); };
  let delivered = -1, failed = 0;
  const left = await withRun(tag, { mode: "inject", lane: "L5", variant, k: K, old }, async (run) => {
    const { transport: t, ctl } = run, got = [];
    let sab = null, recs = 0;
    t.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });
    t.on("lw:mb:rec", () => { recs++; });
    const lane = slab
      ? mailbox(t, { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS }, { role: "consumer", mode: "shared", id: ID,
        onRecord: (v, off, len, m, mo) => { got.push({ fixed: m.slice(mo, mo + WORDS), len, slot: v.slice(off, off + len) }); } })
      : mailbox(t, { capacity: CAP, words: W, type: TYPE },
        { role: "consumer", mode: "shared", id: ID, onRecord: (v, off) => { got.push(v.slice(off, off + W)); } });
    run.lanes.push(lane);
    await waitUntil(run, () => lane.attached && Atomics.load(ctl, CTL.W_STAGE) >= 1, tag + " attach");
    const h = L.hdr(sab);
    if (start !== 0) seedEdge(h, edge, tag);   // both sides idle: the worker waits on M_STAGE
    run.expectExit = true;
    Atomics.store(ctl, CTL.M_STAGE, 1);
    Atomics.notify(ctl, CTL.M_STAGE);
    await waitUntil(run, () => run.exitCode !== null, tag + " exit");

    // Before the first drain. The W_STAGE load makes the raw words visible.
    const pos = L.step(start, K, old), tail = d3 ? L.step(pos, 1, old) : pos;
    must("exit code", run.exitCode, 0);
    must("W_STAGE", Atomics.load(ctl, CTL.W_STAGE), W_DONE);
    must("accepted", Atomics.load(ctl, CTL.ACCEPTED), K);
    must("FULL", Atomics.load(ctl, CTL.FULL), 0);
    must("fallback records", recs, 0);
    must("FBN", Atomics.load(h, L.FBN), 0);
    must("STATE", Atomics.load(h, L.STATE), 0);
    must("HEAD", Atomics.load(h, L.HEAD), start);
    must("TAIL", Atomics.load(h, L.TAIL), tail);
    if (start !== 0 && wrapWhy(tail, edge) !== "") throw fail(tag + ": " + wrapWhy(tail, edge));
    let exp, raw;
    if (slab) {
      // Every word pushSlab() writes, each checked on its own: the ring words, the length element, the slot.
      const e = L.elemOf(pos, CAP, WORDS + 1), ring = new Int32Array(sab, L.PAYLOAD, CAP * (WORDS + 1));
      const s = L.slotOf(pos, CAP, SLOT_WORDS), sv = new Int32Array(sab, L.slabAt(CAP, WORDS, TYPE), CAP * SLOT_WORDS);
      must("raw words in the ring record", ring.slice(e, e + WORDS).join(), RAW_S.fixed.join());
      must("length element", ring[e + WORDS], RAW_S.len);
      must("raw words in the slab slot", sv.slice(s, s + SLOT_WORDS).join(), RAW_S.slot.join());
      const gen = slabGen(SEED ^ SALT.L5S_KEY, WORDS, SLOT_WORDS, TYPE);
      exp = Array.from({ length: K + 1 }, () => {
        const r = { fixed: new Float64Array(WORDS), len: 0, slot: new Float64Array(SLOT_WORDS) };
        r.len = gen.fill(r.fixed, r.slot);
        return r;
      });
      raw = RAW_S;
    } else {
      const e = L.elemOf(pos, CAP, W), slot = new Int32Array(sab, L.PAYLOAD, CAP * W).slice(e, e + W);
      must("raw words in the slot", slot.join(), [...RAW].map((v, i) => (variant === "d1" && i >= W / 2 ? 0 : v)).join());
      const gen = makeGen(SEED ^ SALT.L5_KEY, W, TYPE);
      exp = Array.from({ length: K + 1 }, () => { const r = new Float64Array(W); gen.fill(r); return r; });
      raw = RAW;
    }
    const judge = (v) => l5Why(v, K, got, exp, raw);
    const n = lane.drain(), why = judge(variant);
    if (why !== "") throw fail(tag + ": " + why);
    must("drain() count", n, got.length);
    must("second drain", lane.drain(), 0);
    delivered = n;

    // Controls, on the same lane. d1 / d2 / d4: main makes the TAIL store the worker
    // never made. d2 (d4) then reads as a clean d3 (d3s), so that store was all it lacked.
    const control = (what, v, want) => {
      const bad = controlWhy(judge(v), want);
      if (bad !== "") throw fail(tag + " control (" + what + "): " + bad);
      failed++;
    };
    const late = "delivered " + (K + 1) + " != " + K;
    if (d3) control("judged as d2", "d2", late);
    else {
      Atomics.store(h, L.TAIL, L.step(pos, 1, old));
      must("drain after the late TAIL store", lane.drain(), 1);
      control("late TAIL store", variant, late);
      if (variant === "d1") control("judged as d3", "d3", "record " + K + " is not the raw record");
      else if (slab) must("the trace judged as d3s", judge("d3s"), "");
      else must("the trace judged as d3", judge("d3"), "");
    }
    lane.dispose();
    must("STATE after dispose()", Atomics.load(h, L.STATE), 1);
    must("drain after dispose()", lane.drain(), 0);
  });
  return [delivered, failed, left];
}

// ---------------------------------------------------------------------------
// M5 watched -- L5W: the producer thread dies between its TAIL store and its
// notify, and main's consumer sleeps in watch().
// ---------------------------------------------------------------------------
// The waits count turns of this thread's event loop, not ms: the wake they wait for
// is a task of this thread. The line m5Watched() prints the last turn on which a record
// or ARMED had changed; a late wake that finds nothing changes neither and is not in it.
const L5W_TURNS = 64;
const L5W_ENDS = ["drain()", "terminate()"];
const L5W_CASES = [...L5.KS.map((K) => ({ K, edge: AT_0 })), ...EDGES.map((edge) => ({ K: L5.WRAP_K, edge }))];

/** "" when the lane sleeps on the raw record: K delivered and nothing has moved. Positions are relative to the start. */
function l5wAsleepWhy(x) {
  const why = x.judge("d2"), { K, s } = x;
  if (why !== "") return why;
  if (s.head !== K) return "HEAD start + " + s.head + " != start + " + K;
  if (s.tail !== K + 1) return "TAIL start + " + s.tail + " != start + " + (K + 1);
  if (s.armed !== 1) return "ARMED " + s.armed + " != 1";
  return s.watching ? "" : "the watch ended by itself";
}

/** "" when `end` delivered the raw record and left the lane as it must: drain() a watched one, terminate() a retired one. */
function l5wEndWhy(x) {
  const why = x.judge("d3"), { e } = x, drain = x.end === "drain()";
  if (why !== "") return why;
  if (drain && e.n !== "1,0") return "drain() twice gave " + e.n + ", not 1,0";
  if (e.watching !== drain) return "watching " + e.watching + " after " + x.end;
  if (e.state !== (drain ? 0 : 1)) return "STATE " + e.state + " after " + x.end;
  return e.waiters === (drain ? 1 : 0) ? "" : e.waiters + " waiters after " + x.end;
}

/**
 * One handle, one thread, one death under a watched consumer. `asleep` judges the
 * lane before `end` and `after` judges it behind it; returns the trace.
 */
async function l5wCase(lib, { variant, K, edge, end }, asleep, after) {
  const { ID, CAP, W, TYPE } = L5, { start, old } = edge;
  const tag = "M5 " + variant + " K=" + K + wrapped(edge) + " " + end;
  const must = (what, got, want) => { if (got !== want) throw fail(tag + ": " + what + " " + got + " != " + want); };
  const got = [], x = { K, end, judge: null, s: null, e: null, last: 0 };
  await withHandle(tag, lib, async (run) => {
    const { h } = run, w = run.spawn({ mode: "inject", lane: "L5", variant, k: K, old }), { ctl } = w;
    const lane = lib.mailbox(h, { capacity: CAP, words: W, type: TYPE },
      { role: "consumer", mode: "shared", id: ID, onRecord: (v, off) => { got.push(v.slice(off, off + W)); } });
    run.lanes.push(lane);
    await run.until(() => lane.attached && Atomics.load(ctl, CTL.W_STAGE) >= 1, tag + " attach");
    const sab = w.sent("main", "lw:mb:sab", ID)[0].d.sab, hd = L.hdr(sab);
    const go = (v) => { Atomics.store(ctl, CTL.M_STAGE, v); Atomics.notify(ctl, CTL.M_STAGE); };
    // n turns; x.last keeps the number of the last one on which a record or ARMED had changed.
    const turns = async (n) => {
      for (let i = 1, seen = got.length, armed = Atomics.load(hd, L.ARMED); i <= n; i++) {
        await turn();
        const a = Atomics.load(hd, L.ARMED);
        if (got.length !== seen || a !== armed) { seen = got.length; armed = a; x.last = Math.max(x.last, i); }
      }
    };
    if (start !== 0) seedEdge(hd, edge, tag);   // both sides idle: the worker waits on M_STAGE
    must("watch()", lane.watch(), true);
    await run.until(() => Atomics.load(hd, L.ARMED) === 1, tag + " arm");
    go(1);
    await run.until(() => Atomics.load(ctl, CTL.W_STAGE) >= 2, tag + " pushes");
    // At rest BEFORE the raw record: the wake of push K may still be queued here, and
    // its pass would read TAIL late and deliver the raw record with no notify at all.
    await turns(L5W_TURNS);
    must("delivered at rest", got.length, K);
    must("ARMED at rest", Atomics.load(hd, L.ARMED), 1);
    w.expectExit = true;
    go(2);
    await run.until(() => w.exitCode !== null, tag + " exit");
    await turns(L5W_TURNS);

    must("exit code", w.exitCode, 0);
    must("W_STAGE", Atomics.load(ctl, CTL.W_STAGE), W_DONE);
    must("accepted", Atomics.load(ctl, CTL.ACCEPTED), K);
    must("FULL", Atomics.load(ctl, CTL.FULL), 0);
    const tail = Atomics.load(hd, L.TAIL), at = L.elemOf(L.step(start, K, old), CAP, W);
    if (start !== 0 && wrapWhy(tail, edge) !== "") throw fail(tag + ": " + wrapWhy(tail, edge));
    must("raw words in the slot", new Int32Array(sab, L.PAYLOAD, CAP * W).slice(at, at + W).join(), RAW.join());
    const gen = makeGen(SEED ^ SALT.L5_KEY, W, TYPE);
    const exp = Array.from({ length: K + 1 }, () => { const r = new Float64Array(W); gen.fill(r); return r; });
    x.judge = (v) => l5Why(v, K, got, exp, RAW);
    x.s = { n: got.length, head: L.dist(Atomics.load(hd, L.HEAD), start, old), tail: L.dist(tail, start, old),
      armed: Atomics.load(hd, L.ARMED), watching: lane.watching };
    asleep(tag, x);

    const n = end === "drain()" ? lane.drain() + "," + lane.drain() : "";
    if (end === "terminate()") h.terminate();
    await turns(2);
    x.e = { n, got: got.length, watching: lane.watching, state: Atomics.load(hd, L.STATE), waiters: 0 };
    x.e.waiters = Atomics.notify(hd, L.TAIL, Infinity);   // last: the count wakes whoever it counts
    after(tag, x);
  });
  return x;
}

/** The watched cases, each ended both ways, then d3n and sealNeither. */
async function m5Watched() {
  const xs = [];
  let failed = 0;
  const control = (tag, what, got, want) => {
    const bad = controlWhy(got, want);
    if (bad !== "") throw fail(tag + " control (" + what + "): " + bad);
    failed++;
  };
  const known = (tag, x) => {
    const why = l5wAsleepWhy(x);
    if (why !== "") throw fail(tag + ": known state (watched, dead producer) moved: " + why);
    control(tag, "judged as d3", x.judge("d3"), "delivered " + x.K + " != " + (x.K + 1));
  };
  const ended = (tag, x) => {
    const why = l5wEndWhy(x);
    if (why !== "") throw fail(tag + ": " + why);
    control(tag, "judged as d2", x.judge("d2"), "delivered " + (x.K + 1) + " != " + x.K);
  };
  for (const end of L5W_ENDS) {
    for (const c of L5W_CASES) xs.push(await l5wCase(LIVE, { ...c, variant: "d3w", end }, known, ended));
  }
  // The worker makes the notify: the same death, and the record arrives by itself.
  xs.push(await l5wCase(LIVE, { variant: "d3n", K: 1, edge: AT_0, end: "drain()" }, (tag, x) => {
    const got = l5wAsleepWhy(x), clean = x.judge("d3");
    log("    M5 watched control d3n: " + got);
    control(tag, "d3n", got, "delivered 2 != 1");
    if (clean !== "") throw fail(tag + ": the trace judged as d3: " + clean);
  }, () => {}));
  // seal() without settle() and poke(): terminate() leaves the record behind and the waiter asleep.
  const lib = await spliced(A_SEAL, A_SEAL.slice(0, A_SEAL.indexOf("\n") + 1));
  for (const edge of EDGES) xs.push(await l5wCase(lib, { variant: "d3w", K: L5.WRAP_K, edge, end: "terminate()" }, (tag, x) => {
    const why = l5wAsleepWhy(x);
    if (why !== "") throw fail(tag + " sealNeither: " + why + ", must sleep as the live engine does");
  }, (tag, x) => {
    const got = l5wEndWhy(x);
    log("    M5 watched control sealNeither: " + got + ", waiters " + x.e.waiters);
    control(tag, "sealNeither", got, "delivered 7 != 8");
    if (x.e.waiters !== 1) throw fail(tag + " sealNeither: " + x.e.waiters + " waiters != 1");
  }));
  const live = L5W_ENDS.length * L5W_CASES.length, want = 2 * live + 1 + EDGES.length;   // two each, d3n, sealNeither
  const col = (end, f) => xs.slice(0, live).filter((x) => x.end === end).map(f).join("/");
  log("    M5 d3w: K=" + colK(L5) + " " + L5W_ENDS.map((end) => "asleep=" + col(end, (x) => x.s.n) +
    " after " + end + "=" + col(end, (x) => x.e.got)).join(" ") + " controls failed=" + failed + "/" + want + " last change on turn " +
    Math.max(...xs.map((x) => x.last)) + " of " + L5W_TURNS);
  if (failed !== want) throw fail("M5 d3w: " + failed + " controls failed, not " + want);
}

// ---------------------------------------------------------------------------
// M5 reverse -- L5R: the consumer thread dies inside a record.
// ---------------------------------------------------------------------------
const L5R_CASES = [
  ...L5R.JS.map((j) => ({ name: "j=" + j, j, edge: AT_0, lmode: "shared", refill: true })),
  ...EDGES.map((edge) => ({ name: "j=" + L5R.J + wrapped(edge), j: L5R.J, edge, lmode: "shared", refill: true })),
  { name: "j=" + L5R.J + " fallback", j: L5R.J, edge: AT_0, lmode: "transfer", refill: true },
  { name: "j=" + L5R.J + " room", j: L5R.J, edge: AT_0, lmode: "shared", refill: false },
];
const turn = () => new Promise((r) => setImmediate(r));
const PIN_MOVED = "known-state pin moved: the engine now ends a dead consumer's lane; " +
  "update decisions/0002 (out of scope list), the decisions/0003 B3b-1 note and this pin";
const names = (rs) => rs.map((r) => CODE[r]).join();

/** Worker.js with one anchor replaced, as a module. */
async function spliced(anchor, to) {
  const text = readFileSync(WORKER_JS, "utf8"), m = splice(text, anchor, to);   // 0 or 2+ occurrences: "source drifted"
  if (m === text) throw fail("M5: the mutant equals the live text (decorative)");
  return importText(m);
}

/**
 * "" when main's producer saw what a consumer thread that died inside record j
 * leaves: x is the trace of l5rCase(). Positions are relative to the start.
 */
function l5rWhy(x) {
  const sab = x.lmode !== "transfer", acks = sab ? "0" : "";
  if (x.calls !== x.j + 1) return "callbacks " + x.calls + " != " + (x.j + 1);
  if (sab && x.head !== x.j) return "HEAD start + " + x.head + " != start + " + x.j;
  if (x.acks !== acks) return "acks [" + x.acks + "] != [" + acks + "]";
  // A pin of a known state: the lane ended before terminate() is not a fault, it is a change to record.
  if ((sab && x.state === 1) || (x.refill && x.before === "RETIRED")) return PIN_MOVED;
  if (sab && x.state !== 0) return "STATE " + x.state + " != 0 before terminate()";
  if (x.byes !== 0) return x.byes + " byes on the wire";
  if (x.refill) {
    const want = Array(sab ? x.j : 0).fill("OK").concat("FULL").join();
    if (x.before !== want) return "pushes before terminate() " + x.before + " != " + want;
    if (x.turns !== "FULL,FULL,FULL") return "pushes on the next three turns " + x.turns + " != FULL,FULL,FULL";
  }
  if (x.after !== mailbox.RETIRED) return "the push after terminate() gave " + CODE[x.after] + ", not RETIRED";
  if (x.moved !== 0) return "the push after terminate() moved TAIL by " + x.moved;
  if (sab && x.stateAfter !== 1) return "STATE after terminate() " + x.stateAfter + " != 1";
  return x.entries === 0 ? "" : x.entries + " lane ids left on the handle";
}

/** One handle, one thread, one death. Returns the trace; the caller judges it. */
async function l5rCase(lib, c) {
  const { ID, CAP, W, TYPE } = L5R, { j, edge, lmode, refill, variant } = c, { start, old } = edge, sab = lmode !== "transfer";
  const tag = "M5 reverse " + c.name + (variant === "exit" ? "" : " " + variant);
  const must = (what, got, want) => { if (got !== want) throw fail(tag + ": " + what + " " + got + " != " + want); };
  const x = { j, lmode, refill };
  await withHandle(tag, lib, async (run) => {
    const { h } = run, w = run.spawn({ mode: "inject", lane: "L5R", variant, j, lmode, old }), { ctl } = w;
    const P = producerState(lib.mailbox(h, { capacity: CAP, words: W, type: TYPE }, { role: "producer", mode: lmode, id: ID }),
      SEED ^ SALT.L5R_KEY, W, TYPE);
    run.lanes.push(P.lane);
    // Shared: the attaching ack. Fallback: the nak why 6, after the hello that opened the window.
    await run.until(() => Atomics.load(ctl, CTL.W_STAGE) >= 1 && (sab ? P.lane.attached : w.sent("main", "lw:mb:nak", ID).length > 0), tag + " answer");
    const hd = sab ? L.hdr(w.sent("worker", "lw:mb:sab", ID)[0].d.sab) : null;
    if (start !== 0) seedEdge(hd, edge, tag);   // both sides idle: the worker waits on M_STAGE
    for (let k = 0; k <= CAP && pushOne(P) === mailbox.OK; k++);
    must("fill OK+FULL", P.accepted + "+" + P.full, CAP + "+1");
    const wrap = start === 0 ? "" : wrapWhy(Atomics.load(hd, L.TAIL), edge);
    if (wrap !== "") throw fail(tag + ": " + wrap);
    w.expectExit = true;
    Atomics.store(ctl, CTL.M_STAGE, 1);
    Atomics.notify(ctl, CTL.M_STAGE);
    await run.until(() => w.exitCode !== null, tag + " exit");   // every message it had posted is here by now

    must("exit code", w.exitCode, 0);
    must("mismatches", Atomics.load(ctl, CTL.MISMATCH), 0);
    must("W_STAGE", Atomics.load(ctl, CTL.W_STAGE), variant === "after" ? W_DONE : 1);
    x.calls = Atomics.load(ctl, CTL.DELIVERED);
    x.head = sab ? L.dist(Atomics.load(hd, L.HEAD), start, old) : null;
    x.state = sab ? Atomics.load(hd, L.STATE) : null;
    x.acks = w.sent("main", "lw:mb:ack", ID).map((m) => m.d.delivered).join();
    x.byes = w.wire.filter((m) => m.t === "lw:mb:bye").length;
    if (refill) {
      const rs = [];
      for (let k = 0; k <= CAP; k++) { const r = P.lane.push(P.stage, 0); rs.push(r); if (r !== mailbox.OK) break; }
      x.before = names(rs);
      rs.length = 0;
      for (let k = 0; k < 3; k++) { await turn(); rs.push(P.lane.push(P.stage, 0)); }
      x.turns = names(rs);
    }
    const tail = sab ? Atomics.load(hd, L.TAIL) : 0;
    h.terminate();
    x.after = P.lane.push(P.stage, 0);
    x.moved = sab ? L.dist(Atomics.load(hd, L.TAIL), tail, old) : 0;
    x.stateAfter = sab ? Atomics.load(hd, L.STATE) : null;
    x.entries = heldOn(h).entries;
  });
  return x;
}

/** The reverse direction: the cases, then the two controls, each with its exact reason. */
export async function m5Reverse() {
  const { CAP, J } = L5R, xs = [];
  for (const c of L5R_CASES) {
    const x = await l5rCase(LIVE, { ...c, variant: "exit" }), why = l5rWhy(x);
    if (why !== "") throw fail("M5 reverse " + c.name + ": " + why);
    xs.push(x);
  }
  const col = (f) => xs.map(f).join("/");
  log("    M5 reverse exit: j=" + L5R_CASES.map((c) => c.name.slice(2)).join("/") + " callbacks=" + col((x) => x.calls) +
    " HEAD=start" + col((x) => (x.head === null ? "-" : "+" + x.head)) + " OK before terminate()=" + col((x) => (x.refill ? x.before.split("OK").length - 1 : "-")) +
    " after=" + col((x) => CODE[x.after]) + " byes=" + col((x) => x.byes));
  let failed = 0;
  const control = (what, x, want) => {
    const got = l5rWhy(x), bad = controlWhy(got, want);
    log("    M5 reverse control " + what + ": " + got);
    if (bad !== "") throw fail("M5 reverse control " + what + ": " + bad);
    failed++;
  };
  // The worker leaves after drain() returned: HEAD went on to the end of the ring.
  control("after", await l5rCase(LIVE, { name: "j=" + (CAP - 1), j: CAP - 1, edge: AT_0, lmode: "shared", refill: true, variant: "after" }),
    "HEAD start + " + CAP + " != start + " + (CAP - 1));
  // terminate() without retireLanes: nothing ends the lane, the ring stays full.
  control("noHook", await l5rCase(await spliced(A_RETIRE, ""), { name: "j=" + J, j: J, edge: AT_0, lmode: "shared", refill: true, variant: "exit" }),
    "the push after terminate() gave FULL, not RETIRED");
  if (failed !== 2) throw fail("M5 reverse: " + failed + " controls failed, not 2");
}

export async function m5Tier() {
  if (!SAB_OK) throw fail("M5: no SharedArrayBuffer/Atomics (fail closed)");
  for (const [variant, want] of [["d1", 10], ["d2", 5], ["d3", 5], ["d4", 5]]) {
    const r = [], C = variant === "d4" ? L5S : L5;
    for (const K of C.KS) r.push(await l5Case(variant, K, AT_0));
    for (const edge of EDGES) r.push(await l5Case(variant, C.WRAP_K, edge));
    const n = r.map((x) => x[0]), failed = r.reduce((s, x) => s + x[1], 0);
    // d4 also prints what withRun() measured: the lane ids main's transport still held after dispose().
    // It can only print 0: withRun() throws first on any nonzero count. It records that the check ran;
    // it cannot show a leak.
    log("    M5 " + variant + ": K=" + colK(C) + " delivered=" + n.join("/") + " controls failed=" + failed + "/" + want +
      (variant === "d4" ? " slab lane ids left=" + r.map((x) => x[2]).join("/") : ""));
    if (failed !== want) throw fail("M5 " + variant + ": " + failed + " controls failed, not " + want);
  }
  await m5Watched();
  await m5Reverse();
}

// ---------------------------------------------------------------------------
// M8 a / b -- L8: mode "transfer", and "auto" without isolation on one side or
// on both. All 12 lanes must settle on the fallback and lose nothing.
// ---------------------------------------------------------------------------
const L8_RUNS = [
  { name: "transfer", lmode: "transfer", main: true, worker: true },
  { name: "auto-worker", lmode: "auto", main: true, worker: false },   // W2M: no SAB to offer; M2W: a SAB it cannot read
  { name: "auto-both", lmode: "auto", main: false, worker: false },
];

async function l8Run({ name, lmode, main, worker }) {
  const { N } = L8;
  await withRun("M8 " + name, { mode: "run", lane: "L8", lmode, iso: worker }, async (run) => {
    const { transport: t, ctl, lanes, check } = run;
    let far = null;
    t.on("t:rows", (d) => { far = d; });
    const near = await l8Side({ t, ctl, me: CTL.M_STAGE, peer: CTL.W_STAGE, prods: L8.M2W, cons: L8.W2M,
      lmode, iso: main, seed: SEED, lanes, check: (what) => check("M8 " + name + " " + what) });
    await waitUntil(run, () => far !== null, "M8 " + name + " worker rows");
    const rows = [...near.tx, ...far.tx], want = L8.M2W.length + L8.W2M.length;
    if (rows.length !== want) throw fail("M8 " + name + ": " + rows.length + " lanes judged, not " + want);
    for (const p of rows) {
      const c = [...near.rx, ...far.rx].find((r) => r.id === p.id), m2w = near.tx.includes(p);
      const tag = "M8 " + name + " lane " + p.id + " (" + p.type + ")";
      log("    " + tag + ": accepted=" + p.accepted + " FULL=" + p.full + " delivered=" + c.delivered + " mismatches=" + c.mismatches +
        " prologue=" + p.pro + " windowBad=" + p.bad + " drains=" + c.drains + " naks=[" + p.naks + "] SAB offers=" + p.sabs);
      if (!oracleOk(p.accepted, c.delivered, c.mismatches) || c.delivered !== N) {
        throw fail(tag + ": oracle accepted=" + p.accepted + " delivered=" + c.delivered + " mismatches=" + c.mismatches + " (want " + N + ")");
      }
      if (p.bad !== 0) throw fail(tag + ": " + p.bad + " pushes broke FULL <=> CAP records un-acked");
      if (!floorOk([c.drains], [p.accepted, p.full])) throw fail(tag + ": coverage floor drains=" + c.drains + " (>= 1000) FULL=" + p.full + " (>= 1)");
      const why = nak6Why(p.naks, p.attached || c.attached);
      if (why !== "") throw fail(tag + ": " + why);
      if (p.mode !== "transfer" || c.mode !== "transfer") throw fail(tag + ": modes " + p.mode + " / " + c.mode + " != transfer");
      if ((p.sabs > 0) !== (name === "auto-worker" && m2w)) throw fail(tag + ": " + p.sabs + " offers carried a SAB");
    }
  });
}

// ---------------------------------------------------------------------------
// M8 c -- 23 producers on main, their consumers in one worker, each offer but
// the twins' (and for some cases also a record or a reply) altered by the
// case's port.
// ---------------------------------------------------------------------------
/** A fault on the offer: one header word set, or the buffer swapped for a copy of the header. */
const word = (ix, v) => (m) => { Atomics.store(L.hdr(m.sab), ix, v(m)); return m.sab; };
const swapTo = (Buf, extra) => (m) => {
  const b = new Buf(m.sab.byteLength + extra);
  L.hdr(b).set(L.hdr(m.sab));
  return b;
};
const badCap = word(L.CAP, () => 2 * L8R.CAP);
// GEN 0 and -1 are not generations at all: the consumer naks why 5 and changes nothing. The SAB word and msg.gen agree, so only the
// gen check itself can refuse them. The nak carries that gen, so the producer ignores it: neither end attaches.
const genAt = (g) => word(L.GEN, () => g);

// One fault per why 1 to 5. SLOTS and SLOT_BYTES (also why 1) are not here: B3a A3.
const FIELDS = [
  { what: "byteLength", why: 1, offer: swapTo(SharedArrayBuffer, 128) },
  { what: "CAP", why: 2, offer: badCap },
  { what: "W", why: 3, offer: word(L.W, () => L8R.W + 1) },
  { what: "TYPE", why: 4, offer: word(L.TYPE, () => L.typeCode("f64")) },
  { what: "GEN", why: 5, offer: word(L.GEN, (m) => m.gen + 1) },
];
// `rec(i, m, kept)` returns the messages to send for fallback record i.
const CASES = [
  ...FIELDS.map((f, i) => ({ id: 20 + i, mode: "auto", kind: "refused", ...f })),
  ...FIELDS.map((f, i) => ({ id: 25 + i, mode: "shared", kind: "refused", ...f })),
  { id: 30, mode: "auto", kind: "twin", what: "held records", rec: (i, m, kept) => { kept.push(m); return []; } },
  { id: 31, mode: "shared", kind: "twin", what: "untouched" },
  { id: 32, mode: "auto", kind: "refused", what: "C8", why: 6, offer: swapTo(ArrayBuffer, 0) },
  { id: 33, mode: "shared", kind: "refused", what: "C8", why: 6, offer: swapTo(ArrayBuffer, 0) },
  { id: 34, mode: "auto", kind: "c8sab", what: "C8 control", offer: swapTo(SharedArrayBuffer, 0) },
  { id: 35, mode: "auto", kind: "optimist", what: "C11", offer: badCap },
  { id: 36, mode: "auto", kind: "model", what: "C11-nak", offer: badCap, lose: "lw:mb:nak" },
  { id: 37, mode: "auto", kind: "model", what: "C11-ack", offer: badCap, lose: "lw:mb:ack" },
  { id: 38, mode: "auto", kind: "credit", what: "C11-credit", offer: badCap },
  { id: 39, mode: "auto", kind: "model", what: "C11-rec", offer: badCap, rec: (i, m) => (i === 5 ? [] : [m]) },
  { id: 40, mode: "auto", kind: "model", what: "C11-swap", offer: badCap,
    rec: (i, m, kept) => { if (i === 5) { kept.push(m); return []; } return i === 6 ? [m, kept.pop()] : [m]; } },
  { id: 41, mode: "auto", kind: "gen", what: "GEN 0", gen: 0, offer: genAt(0) },
  { id: 42, mode: "auto", kind: "gen", what: "GEN -1", gen: -1, offer: genAt(-1) },
];

/**
 * The transport one case's producer sees: the real one, for its id only, with
 * the case's faults. Acks and naks wait in `held` until release(), so the first
 * pushes are sent before the verdict. `acked` and `naks` are what the wire
 * carried, also when the producer never gets it; nakIdx is the push count when
 * the nak reached the producer, -1 if it never did.
 */
function casePort(t, c, codes) {
  const fns = {}, held = [], kept = [];
  let sent = null, released = false;
  const take = (type, m) => {
    const nak = type === "lw:mb:nak";
    if (nak) port.naks.push(m.why); else port.acked = m.delivered;
    if (c.lose === type || !fns[type]) return;
    if (nak) port.nakIdx = codes.length;
    fns[type](m);
  };
  const port = {
    hello: false, held, sab: null, recs: 0, acked: 0, naks: [], nakIdx: -1, swapped: false,
    on(type, fn) { fns[type] = fn; return () => { delete fns[type]; }; },
    post(type, m) {
      if (type === "lw:mb:sab") {
        // Re-posted on hello: the same altered buffer again, in a fresh message
        // (the producer keeps its own message object).
        if (sent === null) { port.sab = m.sab; sent = c.offer ? c.offer(m) : m.sab; port.swapped = sent !== m.sab; }
        t.post(type, { id: m.id, gen: c.gen === undefined ? m.gen : c.gen, sab: sent });
      } else {
        for (const x of c.rec ? c.rec(port.recs, m, kept) : [m]) t.post(type, x);
        port.recs++;
      }
    },
    reply(type, m) { fns[type](m); },
    release() { released = true; for (const [type, m] of held.splice(0)) take(type, m); },
    sendKept() { for (const m of kept.splice(0)) t.post("lw:mb:rec", m); },
  };
  t.on("lw:mb:hello", (m) => { if (m.id === c.id) { port.hello = true; if (fns["lw:mb:hello"]) fns["lw:mb:hello"](m); } });
  for (const type of ["lw:mb:ack", "lw:mb:nak"]) {
    t.on(type, (m) => { if (m.id === c.id) { if (released) take(type, m); else held.push([type, m]); } });
  }
  return port;
}

/** The C11 producer: it offers a SAB, writes to it at once and never reads a reply. */
function optimist(port, id) {
  const { CAP, W, TYPE } = L8R, sab = new SharedArrayBuffer(L.stride(CAP, W, TYPE)), h = L.hdr(sab);
  const pv = new Int32Array(sab, L.PAYLOAD, CAP * W);
  for (const [ix, v] of [[L.GEN, 1], [L.CAP, CAP], [L.W, W], [L.TYPE, L.typeCode(TYPE)]]) Atomics.store(h, ix, v);
  port.post("lw:mb:sab", { id, gen: 1, sab });
  return {
    push(src, off) {
      const tail = Atomics.load(h, L.TAIL);
      if (((tail - Atomics.load(h, L.HEAD)) | 0) === CAP) return mailbox.FULL;
      for (let k = 0; k < W; k++) pv[L.elemOf(tail, CAP, W) + k] = src[off + k];
      Atomics.store(h, L.TAIL, (tail + 1) | 0);
      return mailbox.OK;
    },
    dispose() {},
  };
}

function makeCase(run, c) {
  const { CAP, W, TYPE } = L8R, codes = [], port = casePort(run.transport, c, codes);
  run.ports.push(port);
  const lane = c.kind === "optimist" ? optimist(port, c.id)
    : mailbox(port, { capacity: CAP, words: W, type: TYPE }, { role: "producer", mode: c.mode, id: c.id });
  run.lanes.push(lane);
  return { c, port, lane, codes, inFlight: [], P: producerState(lane, SEED ^ SALT.L8R_KEY ^ c.id, W, TYPE), marks: 0, tally: null };
}

/** pushOne() for a lane that may also answer REJECTED. */
function casePush(X) {
  const { P, codes, inFlight, port } = X;
  if (!P.staged) { P.gen.fill(P.stage); P.staged = true; }
  inFlight.push(P.accepted - port.acked);
  const r = P.lane.push(P.stage, 0);
  codes.push(r);
  if (r === mailbox.OK) { P.accepted++; P.staged = false; }
  return r;
}

/** One drain in the worker. Its ack comes before its tally: a lost record is a wrong count, not a timeout. */
async function mark(run, X) {
  const n = ++X.marks;
  run.transport.post("t:mark", { id: X.c.id, n });
  await waitUntil(run, () => X.tally !== null && X.tally.n === n, "M8 case " + X.c.id + " mark " + n);
  return X.tally.drained;
}

/** Plays one case; returns "" or the reason it left its script. */
async function playCase(run, X) {
  const { CAP, PRE, ROUNDS } = L8R, { c, port } = X, what = "M8 case " + c.id;
  const fill = () => { for (let k = 0; k <= CAP && casePush(X) === mailbox.OK; k++); };
  // A gen that is no gen is refused without a trace: a mark after the hello proves the worker handled the offers (the naks are held).
  if (c.kind === "gen") { await waitUntil(run, () => port.hello, what + " hello"); await mark(run, X); }
  else await waitUntil(run, () => port.hello && port.held.length > 0, what + " verdict");
  if (c.kind === "optimist") {
    for (let k = 0; k < 3 * CAP; k++) casePush(X);
    port.release();
    await mark(run, X);
    return "";
  }
  for (let k = 0; k < PRE; k++) {
    if (casePush(X) !== mailbox.OK) return "push " + k + " before the verdict returned " + CODE[X.codes[k]];
  }
  if (c.kind === "c8sab") { await mark(run, X); return ""; }   // the copy is not the producer's SAB: stop here
  port.release();
  if (c.kind === "refused" && c.mode === "shared") {
    for (let k = 0; k < 4; k++) casePush(X);
    await mark(run, X);
    return "";
  }
  if (c.kind === "credit") {
    fill();
    port.reply("lw:mb:ack", { id: c.id, gen: 1, delivered: 1, attached: false });   // nothing was drained
    casePush(X);
    return "";
  }
  for (let r = 0; r < ROUNDS; r++) {
    fill();
    const n = await mark(run, X);
    if (r === 0 && c.id === 30) {
      // FBN says 3, none has arrived: the 8 SAB records must wait for them.
      const tail = Atomics.load(L.hdr(port.sab), L.TAIL);
      if (n !== 0 || tail !== CAP) return "drained " + n + " with the fallback records held, TAIL " + tail + " (want 0, " + CAP + ")";
      port.sendKept();
      const m = await mark(run, X);
      if (m !== PRE + CAP) return "drained " + m + " after the held records arrived, not " + (PRE + CAP);
    }
  }
  casePush(X);
  await mark(run, X);
  return "";
}

/**
 * The refused handshake, by the producer's trace: the nak reached it; after it a
 * "shared" lane only answers REJECTED, an "auto" lane never does and is FULL
 * only while CAP records are un-acked; and nothing accepted was lost.
 */
function handshakeWhy({ mode, cap, codes, inFlight, nakIdx, delivered }) {
  if (nakIdx < 0) return "no nak reached the producer";
  if (nakIdx >= codes.length) return "no push after the nak";
  for (let i = nakIdx; i < codes.length; i++) {
    const rej = codes[i] === mailbox.REJECTED;
    if (mode === "shared" ? !rej : rej || windowBad(codes[i], inFlight[i], cap)) {
      return CODE[codes[i]] + " at push " + i + " with " + inFlight[i] + " of " + cap + " in flight";
    }
  }
  const accepted = codes.filter((r) => r === mailbox.OK).length;
  return accepted === delivered ? "" : "accepted " + accepted + " != delivered " + delivered;
}

/** C8: a buffer that is not a SharedArrayBuffer must be refused, why 6, whatever its header says. */
function c8Why(mode, attached, naks) {
  return mode === "transfer" && attached === false && naks.join() === "6" ? ""
    : "consumer mode " + mode + ", attached " + attached + ", naks [" + naks.join() + "]";
}

const traceOf = (X) => ({ mode: X.c.mode, cap: L8R.CAP, codes: X.codes, inFlight: X.inFlight, nakIdx: X.port.nakIdx,
  delivered: X.tally === null ? 0 : X.tally.delivered });
/** accepted / FULL / REJECTED / delivered */
const counts = (X) => [mailbox.OK, mailbox.FULL, mailbox.REJECTED].map((v) => X.codes.filter((r) => r === v).length)
  .concat(traceOf(X).delivered).join("/");

/**
 * "" when a GEN 0 / -1 case did what it must: the consumer naks why 5 on the wire (every offer of the producer, the constructor's and
 * the hello's: it remembers nothing of a refused gen), the producer ignores the nak (its gen differs), neither end attached, and the
 * counts of case 24 (the same fault with a valid msg.gen).
 */
function genWhy(X) {
  const { port, P, lane, tally } = X;
  if (port.naks.length === 0 || port.naks.some((w) => w !== 5)) return "naks [" + port.naks + "] are not all 5 (at least one)";
  if (lane.attached !== false || tally.attached !== false) return "attached " + lane.attached + " / " + tally.attached + " != false / false";
  if (!oracleOk(P.accepted, tally.delivered, tally.mismatches)) {
    return "oracle accepted=" + P.accepted + " delivered=" + tally.delivered + " mismatches=" + tally.mismatches;
  }
  return counts(X) === "25/3/0/25" ? "" : "OK/FULL/REJECTED/delivered " + counts(X) + " != 25/3/0/25";
}

/** "" when a refused case or a twin did exactly what it must. */
function caseWhy(X) {
  const { c, port, P, lane, tally } = X, twin = c.kind === "twin";
  if (c.kind === "gen") return genWhy(X);
  const want = twin ? "28/3/0/28" : c.mode === "auto" ? "25/3/0/25" : "3/0/4/3";
  if (port.naks.join() !== (twin ? "" : String(c.why))) return "naks [" + port.naks + "] != [" + (twin ? "" : c.why) + "]";
  const why = twin ? "" : handshakeWhy(traceOf(X));
  if (why !== "") return why;
  if (!oracleOk(P.accepted, tally.delivered, tally.mismatches)) {
    return "oracle accepted=" + P.accepted + " delivered=" + tally.delivered + " mismatches=" + tally.mismatches;
  }
  if (counts(X) !== want) return "OK/FULL/REJECTED/delivered " + counts(X) + " != " + want;
  const ends = [lane.mode, lane.attached, tally.mode, tally.attached].join();
  const wantEnds = twin ? "shared,true,shared,true" : (c.mode === "auto" ? "transfer" : "shared") + ",false,transfer,false";
  if (ends !== wantEnds) return "producer / consumer mode, attached " + ends + " != " + wantEnds;
  if (twin) {
    const fbn = Atomics.load(L.hdr(port.sab), L.FBN);
    return port.recs === L8R.PRE && fbn === L8R.PRE ? "" : "recs " + port.recs + " FBN " + fbn + " != " + L8R.PRE;
  }
  return c.why === 6 ? c8Why(tally.mode, tally.attached, port.naks) : "";
}

async function l8Refused() {
  const bad = [];
  await withRun("M8 cases", { mode: "run", lane: "L8R", cases: CASES.map(({ id, mode }) => ({ id, mode })) }, async (run) => {
    // Same synchronous block as the spawn: a hello that finds no producer is lost.
    const all = CASES.map((c) => makeCase(run, c)), by = (id) => all.find((X) => X.c.id === id);
    run.transport.on("t:tally", (d) => { by(d.id).tally = d; });
    for (const X of all) {
      const { c } = X;
      let why = await playCase(run, X);
      if (why === "" && (c.kind === "refused" || c.kind === "twin" || c.kind === "gen")) why = caseWhy(X);
      if (why !== "") bad.push("case " + c.id + " " + c.mode + " " + c.what + ": " + why);
    }
    log("    M8 cases (OK/FULL/REJECTED/delivered, naks): " + all.filter((X) => X.c.kind === "refused" || X.c.kind === "twin" || X.c.kind === "gen")
      .map((X) => X.c.id + " " + X.c.what + " " + counts(X) + " [" + X.port.naks + "]").join(", "));
    if (bad.length !== 0) return;   // the controls below reuse these traces

    const control = (id, what, got, want) => {
      const why = controlWhy(got, want);
      log("    M8 control " + id + " " + what + ": " + got);
      if (why !== "") bad.push("control " + id + " " + what + ": " + why);
    };
    const hs = (id, over) => handshakeWhy({ ...traceOf(by(id)), ...over });
    const oracle = (id) => {
      const { P, tally: y } = by(id);
      return oracleOk(P.accepted, y.delivered, y.mismatches) ? "" : P.accepted + "/" + y.delivered + "/" + y.mismatches;
    };
    const clean = (id, what, got) => { if (got !== "") bad.push("control " + id + " " + what + ": " + got + ", must be clean"); };
    const s34 = by(34);
    clean(34, "C8 control swap", s34.port.swapped ? "" : "the offer still carried the producer's own SAB");
    control(34, "C8 on a real SAB", c8Why(s34.tally.mode, s34.tally.attached, s34.port.naks), "consumer mode shared, attached true, naks []");
    control(35, "C11", hs(35), "no nak reached the producer");
    control(35, "C11 with the nak placed at push 8", hs(35, { nakIdx: 8 }), "accepted 8 != delivered 0");
    clean(35, "C11 counts", counts(by(35)) === "8/16/0/0" ? "" : counts(by(35)));
    control(36, "C11-nak", hs(36), "no nak reached the producer");
    clean(36, "C11-nak oracle", oracle(36));
    clean(36, "C11-nak on the wire", by(36).port.naks.join() === "2" ? "" : "naks [" + by(36).port.naks + "] != [2]");
    control(37, "C11-ack", hs(37), "FULL at push 9 with 0 of 8 in flight");
    control(38, "C11-credit", hs(38), "OK at push 9 with 8 of 8 in flight");
    control(39, "C11-rec", hs(39), "accepted 23 != delivered 22");
    // Two records swapped: only the mismatch leg of the oracle can see it.
    control(40, "C11-swap", oracle(40), "25/25/2");
    clean(40, "C11-swap handshake", hs(40));
    // The same traces judged by the other rule.
    control(25, "judged as auto", hs(25, { mode: "auto" }), "REJECTED at push 3 with 3 of 8 in flight");
    control(20, "judged as shared", hs(20, { mode: "shared" }), "OK at push 3 with 3 of 8 in flight");
    control(21, "judged by the nak-why-6 check", nak6Why(by(21).port.naks, by(21).lane.attached), "naks [2] != [6]");
    control(30, "judged by the nak-why-6 check", nak6Why(by(30).port.naks, by(30).lane.attached), "the lane attached");
  });
  if (bad.length !== 0) throw fail("M8: " + bad.join("; "));
}

export async function m8Tier() {
  if (!SAB_OK) throw fail("M8: no SharedArrayBuffer/Atomics (fail closed)");
  const iso = () => Object.getOwnPropertyDescriptor(globalThis, "crossOriginIsolated"), before = iso();
  for (const r of L8_RUNS) await l8Run(r);
  await l8Refused();
  if (!isDeepStrictEqual(iso(), before)) throw fail("M8: crossOriginIsolated on main was not restored");
}
