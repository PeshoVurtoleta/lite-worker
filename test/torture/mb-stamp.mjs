// test/torture/mb-stamp.mjs -- the mailbox stamp tier (decisions/0003 T-02 row L6,
// B6a). Registered by test/torture.mjs after M5; also its own worker entry
// (workerData.mode "stamp").
//
//   M6  L6 contended: one slab lane (id 18, CAP 32, words 2, slotWords 16, i32),
//       a producer on a real worker thread, main the consumer. Record k carries k
//       in every fixed word and every payload word, and its length is 1 + k % 16.
//       Every onRecord call checks that stamp against the record's position in
//       the stream (all words equal, and equal to the id the order says).
//       A: N records free-running, the stamp checked in every callback.
//       B (hold): the worker fills the ring to FULL; inside the callback of the
//         first record main stores HOLD and waits (Atomics.wait) for the
//         worker's one push after HOLD, then checks that record's stamp. Its
//         slot is still held: the push must be FULL (code 1).
//       C (seal): the worker fills the ring to FULL; main seals the lane as
//         terminate() does (t.__lwMb.consumer, each entry called); the worker
//         makes 4 attempts (each must be RETIRED, 4), then main drains the
//         sealed lane (the 32 records published before the seal).
//       Then both ends are disposed and both __lwMb registries must be empty.
//       The same run on a twin of the Worker.js text (N 2,048) must pass, and on
//       two SPLICE mutants of it (consumer on main only; the worker runs the
//       real Worker.js) must fail: headFirst (HEAD stored before onRecord: the
//       held slot is free, the hold push is OK and overwrites it) and sealFrees
//       (the seal moves the SAB's HEAD up to TAIL: the 4 attempts are OK and
//       overwrite the first sealed records, record N + 32 carries id N + 64).
//       Two more controls run on the live engine (N 2,048), and their worker
//       throws: "thrown in A" (after N / 2 records) and "thrown in B" (after HOLD,
//       before its push). Each must fail with the worker's own error.
//
// What it cannot see:
//   - a fault that leaves every word of a record equal to its id: the stamp is
//     one value per record, so a stale copy of the same record passes;
//   - the order of words inside a record (all of them carry the same value);
//   - in phase A, a fault the scheduling never exposes: a free-running pair
//     interleaves differently on every run, so only B and C are deterministic;
//   - f64 lanes, words other than 2, slots other than 16, positions near the
//     Int32 wrap (L3s has the wrap), the fallback (mode "shared" only);
//   - why a lane closed: one that closes by itself in A or B still prints the
//     30 s text;
//   - in the phase-A allocation reading (reported, not judged): garbage the
//     window does not see between its two heap reads, and the worker's isolate.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { PerformanceObserver } from "node:perf_hooks";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import v8 from "node:v8";
import { mailbox } from "../../Worker.js";
import { nodeThreadTransport } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import { LIMIT_MS, SALT, L6S, slabProducerState, pushSlabOne, until } from "./mb-entry.mjs";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const SELF = fileURLToPath(import.meta.resolve("./mb-stamp.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const immediate = () => new Promise((r) => setImmediate(r));

const { ID, CAP, WORDS, SLOT_WORDS, TYPE } = L6S;
const SHAPE = Object.freeze({ capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS });
const W_DONE = 0x7fff;
const A_WINDOWS = 8;                     // phase A is read in 8 equal windows (allocation report)

// SPLICE anchors: test/mailbox-slab.test.js MUT.headFirst / MUT.sealFrees, each exactly once.
const A_HEAD = "      onRecord(sl, q * slotW, ln, v, r);";
const T_HEAD = "      Atomics.store(hv, 0, (pos + 1) | 0); onRecord(sl, q * slotW, ln, v, r);";
const A_SEAL = "      hc[65] = 1;\n";
const T_SEAL = "      hc[65] = 1; Atomics.store(i32, 0, hc[32]);\n";

// ctl words (Int32Array on its own SAB). W_* written by the worker only, M_* by main only.
const CTL_WORDS = 24;
const W_STAGE = 0;     // 1 attached, 2 A done, 3 B full, 4 hold push done, 5 C full, W_DONE seal attempts + dispose done
const M_STAGE = 1;     // 1 go A, 2 go B fill, 3 HOLD (main is inside onRecord), 4 go C fill, 5 sealed
const ERR = 2;         // 1 the worker threw, 2 phase A stopped on a code other than OK / FULL
const HOLD_CODE = 3;   // the code of the push after HOLD
const SEAL = 4;        // 4 words: the codes of the 4 attempts after the seal
const FULL_A = 8, OTHER_A = 9, FULL_PRE = 10, OTHER_PRE = 11;   // after A; before the seal attempts
const ACCEPTED = 12, FULL = 13, OTHER = 14, W_SIZE = 15;        // at the end (W_SIZE: worker __lwMb after dispose)

// Main's per-run counters (Int32Array: the callback writes no JS number field).
const SEEN = 0, BAD = 1, FIRST_E = 2, FIRST_X = 3, FIRST_LEN = 4, FIRST_KIND = 5, HOLD_AT = 6, HELD_BAD = 7,
  M_HOLD_CODE = 8, HOLD_WAIT = 9, DRAINED = 10;
const CNT_WORDS = 12;

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

function signal(ctl, idx, v) {
  Atomics.store(ctl, idx, v);
  Atomics.notify(ctl, idx);
}

/** Worker side: block until ctl[idx] >= atLeast; 30 s with no progress throws. */
function waitWord(ctl, idx, atLeast, what) {
  const deadline = Date.now() + LIMIT_MS;
  for (;;) {
    const v = Atomics.load(ctl, idx);
    if (v >= atLeast) return;
    if (Date.now() > deadline) throw new Error("mb-stamp " + what + ": no progress for 30 s (FAIL timeout)");
    Atomics.wait(ctl, idx, v, 250);
  }
}

// ---------------------------------------------------------------------------
// The stamp. Record k: every fixed and payload word k, length 1 + k % 16.
// ---------------------------------------------------------------------------
const stampLen = (k) => 1 + (k & 15);

/** Producer generator for slabProducerState: record k is stamped k. */
function stampGen() {
  let r = 0;
  return {
    fill(fixed, slot) {
      const len = stampLen(r);
      for (let k = 0; k < WORDS; k++) fixed[k] = r;
      for (let j = 0; j < len; j++) slot[j] = r;
      r++;
      return len;
    },
    get count() { return r; },
  };
}

/** Cold: the first fault is kept; every fault is counted. */
function stampFault(cnt, e, x, kind, len) {
  if (cnt[BAD] === 0) { cnt[FIRST_E] = e; cnt[FIRST_X] = x; cnt[FIRST_KIND] = kind; cnt[FIRST_LEN] = len; }
  cnt[BAD]++;
  if (e === cnt[HOLD_AT]) cnt[HELD_BAD] = 1;
}

/**
 * Cold, once per run, inside the callback of record HOLD_AT: tell the worker
 * (M_STAGE 3), then wait on this thread for its one push (W_STAGE 4).
 */
function holdHere(cnt, ctl) {
  signal(ctl, M_STAGE, 3);
  const deadline = Date.now() + LIMIT_MS;
  for (;;) {
    const v = Atomics.load(ctl, W_STAGE);
    if (v >= 4) break;
    if (Atomics.load(ctl, ERR) !== 0 || Date.now() > deadline) { cnt[HOLD_WAIT] = 2; return; }
    Atomics.wait(ctl, W_STAGE, v, 250);
  }
  cnt[HOLD_WAIT] = 1;
  cnt[M_HOLD_CODE] = Atomics.load(ctl, HOLD_CODE);
}

/**
 * The consumer's onRecord: one closure per run, counters in an Int32Array, no
 * allocation per record. Record e is the SEEN-th delivered; at HOLD_AT the hold
 * runs first, so the stamp is read after the worker's push.
 */
function makeStamp(cnt, ctl) {
  return (v, off, len, m, mo) => {
    const e = cnt[SEEN];
    if (e === cnt[HOLD_AT]) holdHere(cnt, ctl);
    let x = e, kind = 0;
    for (let k = 0; k < WORDS; k++) {
      if (m[mo + k] !== e) { x = m[mo + k]; kind = 2; break; }
    }
    if (kind === 0) {
      for (let j = 0; j < len; j++) {
        if (v[off + j] !== e) { x = v[off + j]; kind = 2; break; }
      }
    }
    if (kind === 0 && len !== stampLen(e)) kind = 1;
    if (kind !== 0) stampFault(cnt, e, x, kind, len);
    cnt[SEEN] = e + 1;
  };
}

/**
 * Drain until `end` records were seen, on this thread, without yielding. The
 * idle path checks the worker's ERR word, the lane and the deadline once every
 * 65,536 empty drains. Returns false on any of them.
 */
function drainSync(lane, cnt, end, ctl, dl) {
  let idle = 0;
  while (cnt[SEEN] < end) {
    const r = lane.drain();
    cnt[DRAINED] += r;
    if (r === 0 && (++idle & 0xffff) === 0) {
      if (Atomics.load(ctl, ERR) !== 0 || !lane.attached || Date.now() > dl[0]) return false;
    }
  }
  return true;
}

const newSpaceUsed = () => {
  for (const s of v8.getHeapSpaceStatistics()) if (s.space_name === "new_space") return s.space_used_size;
  return -1;
};

// ---------------------------------------------------------------------------
// One run: a fresh worker producer, main the consumer built by `mb` (live,
// twin or a mutant). opts.keep (B3 probe only): a callback that keeps one
// object per record, to show the phase-A reading can see an allocation.
// opts.boom: "A" or "B", the phase in which the worker throws (controls).
// ---------------------------------------------------------------------------
export async function stampRun(mb, n, opts = {}) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4), ctl = new Int32Array(ctlSab);
  const worker = new NodeWorker(SELF, { workerData: { mode: "stamp", n, seed: SEED, ctl: ctlSab, boom: opts.boom } });
  let err = null, exited = false;
  worker.on("error", (e) => { err = e; });
  worker.on("exit", () => { exited = true; });
  const check = (what) => {
    if (err) throw fail(what + ": worker error: " + (err && err.message));
    if (exited) throw fail(what + ": worker exited early");
  };
  const waitUntil = async (pred, what) => {
    const deadline = Date.now() + LIMIT_MS;
    while (!pred()) {
      check(what);
      if (Date.now() > deadline) throw fail(what + ": no progress for 30 s (FAIL timeout)");
      await immediate();
    }
    check(what);
  };
  // ERR 1: the worker threw, and its 'error' event needs a turn of this thread's loop to arrive.
  const thrown = async (what) => { if (Atomics.load(ctl, ERR) === 1) await waitUntil(() => err !== null, what); };
  const t = nodeThreadTransport(worker);
  const cnt = new Int32Array(CNT_WORDS), dl = new Float64Array(1);
  cnt[FIRST_E] = -1; cnt[HOLD_AT] = n; cnt[M_HOLD_CODE] = -1;
  const stamp = makeStamp(cnt, ctl), sink = [];
  const onRecord = opts.keep ? (v, off, len, m, mo) => { sink.push({ off }); stamp(v, off, len, m, mo); } : stamp;
  const win = new Float64Array(A_WINDOWS), gcWin = new Int32Array(A_WINDOWS), tw = new Float64Array(2 * A_WINDOWS);
  const gcAt = [];
  const obs = new PerformanceObserver((list) => { for (const e of list.getEntries()) gcAt.push(e.startTime); });
  let lane = null;
  try {
    lane = mb(t, SHAPE, { role: "consumer", mode: "shared", id: ID, onRecord });
    await waitUntil(() => lane.attached && Atomics.load(ctl, W_STAGE) >= 1, "M6 attach");

    // A: free-running, read in A_WINDOWS windows of n / A_WINDOWS records.
    if (typeof globalThis.gc === "function") globalThis.gc();
    obs.observe({ entryTypes: ["gc"] });
    let floor = Infinity;
    for (let i = 0; i < 3; i++) { const a = newSpaceUsed(), b = newSpaceUsed(); if (b - a < floor) floor = b - a; }
    dl[0] = Date.now() + LIMIT_MS;
    signal(ctl, M_STAGE, 1);
    for (let w = 0; w < A_WINDOWS; w++) {
      tw[2 * w] = performance.now();
      const s0 = newSpaceUsed();
      const ok = drainSync(lane, cnt, ((w + 1) * n / A_WINDOWS) | 0, ctl, dl);
      const s1 = newSpaceUsed();
      tw[2 * w + 1] = performance.now();
      win[w] = s1 - s0 - floor;
      if (!ok) {
        await thrown("M6 phase A");
        check("M6 phase A");
        throw fail("M6 phase A: seen " + cnt[SEEN] + " of " + n + (Atomics.load(ctl, ERR) === 2
          ? ": the worker stopped on a code other than OK / FULL" : " in 30 s (FAIL timeout)"));
      }
    }
    await waitUntil(() => Atomics.load(ctl, W_STAGE) >= 2, "M6 phase A end");
    for (let k = 0; k < 4; k++) await immediate();
    obs.disconnect();
    for (const at of gcAt) for (let w = 0; w < A_WINDOWS; w++) if (at >= tw[2 * w] && at <= tw[2 * w + 1]) gcWin[w]++;

    // B: the worker fills the ring; main holds the first record's slot.
    signal(ctl, M_STAGE, 2);
    await waitUntil(() => Atomics.load(ctl, W_STAGE) >= 3, "M6 phase B fill");
    dl[0] = Date.now() + LIMIT_MS;
    const okB = drainSync(lane, cnt, n + CAP, ctl, dl);
    await thrown("M6 phase B");            // okB or not: all 32 records are in before the worker throws
    if (!okB) {
      check("M6 phase B");
      throw fail("M6 phase B: seen " + cnt[SEEN] + " of " + (n + CAP) + " in 30 s (FAIL timeout)");
    }

    // C: the worker fills the ring; main seals it as terminate() does; 4 attempts; main drains.
    signal(ctl, M_STAGE, 4);
    await waitUntil(() => Atomics.load(ctl, W_STAGE) >= 5, "M6 phase C fill");
    t.__lwMb.consumer.forEach((f) => f && f());
    signal(ctl, M_STAGE, 5);
    await waitUntil(() => Atomics.load(ctl, W_STAGE) === W_DONE, "M6 phase C seal");
    for (let k = 0; k < 4; k++) { const r = lane.drain(); cnt[DRAINED] += r; if (r === 0) break; }
    lane.dispose();
    lane = null;
    return {
      n, accepted: Atomics.load(ctl, ACCEPTED), delivered: cnt[SEEN], drained: cnt[DRAINED],
      bad: cnt[BAD], firstE: cnt[FIRST_E], firstX: cnt[FIRST_X], firstKind: cnt[FIRST_KIND], firstLen: cnt[FIRST_LEN],
      heldBad: cnt[HELD_BAD], holdWait: cnt[HOLD_WAIT], holdCode: cnt[M_HOLD_CODE],
      seal: [0, 1, 2, 3].map((i) => Atomics.load(ctl, SEAL + i)),
      fullA: Atomics.load(ctl, FULL_A), otherA: Atomics.load(ctl, OTHER_A),
      fullBC: Atomics.load(ctl, FULL_PRE) - Atomics.load(ctl, FULL_A), otherPre: Atomics.load(ctl, OTHER_PRE),
      full: Atomics.load(ctl, FULL), other: Atomics.load(ctl, OTHER),
      wSize: Atomics.load(ctl, W_SIZE), mSize: t.__lwMb.producer.size + t.__lwMb.consumer.size,
      alloc: Array.from(win), gcWin: Array.from(gcWin), floor, kept: sink.length,
    };
  } finally {
    obs.disconnect();
    if (lane !== null) { try { lane.dispose(); } catch { /* the run already failed */ } }
    await worker.terminate();
  }
}

/** "" or the first L6 clause that fails (PLAN-A SPEC L6 order, then the counts). */
export function l6Why(o) {
  if (o.bad !== 0) {
    return o.firstKind === 1
      ? "stamp: record " + o.firstE + " has length " + o.firstLen + " != " + stampLen(o.firstE)
      : "stamp: record " + o.firstE + " carries id " + o.firstX;
  }
  if (o.holdWait !== 1) return "hold: the worker's push after HOLD never came (30 s)";
  if (o.holdCode !== 1) return "hold: code " + o.holdCode + " != 1 (FULL)";
  if (o.seal.some((c) => c !== 4)) return "seal: codes " + o.seal.join(",") + " != 4,4,4,4";
  if (o.accepted !== o.delivered || o.drained !== o.delivered) {
    return "oracle accepted=" + o.accepted + " delivered=" + o.delivered + " drain() total=" + o.drained;
  }
  if (o.delivered !== o.n + 2 * CAP) return "delivered " + o.delivered + " != " + (o.n + 2 * CAP);
  if (o.fullBC !== 3) return "FULL in B and C " + o.fullBC + " != 3";
  if (o.otherA !== 0 || o.otherPre !== 0) return "pushSlab returned a code other than OK / FULL " + o.otherPre + " times before the seal";
  if (o.wSize + o.mSize !== 0) return "__lwMb holds " + o.wSize + " ids on the worker, " + o.mSize + " on main after dispose()";
  return "";
}

const allocText = (o) => "phase A new-space B per " + ((o.n / A_WINDOWS) | 0) + "-record window=" + o.alloc.join(",") +
  " (floor " + o.floor + ", gc in window " + o.gcWin.join(",") + ")";

export const l6Line = (o) => "n=" + o.n + " accepted=" + o.accepted + " delivered=" + o.delivered +
  " stamp faults=" + o.bad + " held record " + (o.heldBad ? "bad" : "ok") + " hold code=" + o.holdCode +
  " seal codes=" + o.seal.join(",") + " FULL A=" + o.fullA + " B+C=" + o.fullBC + " other=" + o.other +
  " __lwMb=" + o.wSize + "+" + o.mSize;

function mutate(text, anchor, to, id) {
  const m = splice(text, anchor, to);      // 0 or 2+ occurrences: "source drifted"
  if (m === text) throw fail("M6 " + id + ": the mutant equals the live text (decorative)");
  return m;
}

export async function m6Tier() {
  if (!SAB_OK) throw fail("M6: no SharedArrayBuffer/Atomics (fail closed)");
  const o = await stampRun(mailbox, L6S.N), why = l6Why(o);
  log("    M6 L6 stamp: " + l6Line(o) + " why='" + why + "' | " + allocText(o));
  if (why !== "") throw fail("M6 L6: " + why);

  // Controls: the consumer on main is the twin / mutant; the worker runs the real Worker.js.
  // Spliced after the live run, so a broken engine is judged by the gate, not by an anchor.
  const text = readFileSync(WORKER_JS, "utf8");
  const hfText = mutate(text, A_HEAD, T_HEAD, "headFirst");
  const sfText = mutate(text, A_SEAL, T_SEAL, "sealFrees");
  const twin = (await importText(text)).mailbox;
  const tw = await stampRun(twin, L6S.N_CTRL), twWhy = l6Why(tw);
  log("    M6 twin: " + l6Line(tw) + " why='" + twWhy + "'");
  if (twWhy !== "") throw fail("M6 twin: " + twWhy);

  const hf = await stampRun((await importText(hfText)).mailbox, L6S.N_CTRL), hfWhy = l6Why(hf);
  log("    M6 control headFirst: " + l6Line(hf) + " why='" + hfWhy + "'");
  // Its first fault may land in phase A (scheduling): judged on "fails on the stamp" plus the
  // deterministic hold fault (the held record is bad and the hold push was accepted).
  if (!hfWhy.startsWith("stamp: record ") || hf.heldBad !== 1 || hf.holdCode !== 0) {
    throw fail("M6 control headFirst: why '" + hfWhy + "' held record " + (hf.heldBad ? "bad" : "ok") + " hold code " + hf.holdCode +
      " (want a stamp fault, the held record bad, hold code 0)" + (hfWhy === "" ? " (decorative)" : ""));
  }

  const sf = await stampRun((await importText(sfText)).mailbox, L6S.N_CTRL), sfWhy = l6Why(sf);
  const sfWant = "stamp: record " + (L6S.N_CTRL + CAP) + " carries id " + (L6S.N_CTRL + 2 * CAP);
  log("    M6 control sealFrees: " + l6Line(sf) + " why='" + sfWhy + "'");
  if (sfWhy !== sfWant || sf.seal.some((c) => c !== 0)) {
    throw fail("M6 control sealFrees: why '" + sfWhy + "' seal codes " + sf.seal.join(",") + " (want '" + sfWant + "', 0,0,0,0)" +
      (sfWhy === "" ? " (decorative)" : ""));
  }
  for (const [name, r] of [["twin", tw], ["headFirst", hf], ["sealFrees", sf]]) {
    if (r.wSize + r.mSize !== 0) throw fail("M6 " + name + ": __lwMb holds " + r.wSize + " ids on the worker, " + r.mSize + " on main after dispose()");
  }

  // A worker that throws while main drains: its own error, not the 30 s text and not a later phase.
  for (const x of ["A", "B"]) {
    const want = "M6 phase " + x + ": worker error: mb-stamp: thrown in " + x;
    let got = "";
    try { await stampRun(mailbox, L6S.N_CTRL, { boom: x }); } catch (e) { got = e.message; }
    log("    M6 control thrown in " + x + ": why='" + got + "'");
    if (got !== want) {
      throw fail("M6 control thrown in " + x + ": why '" + got + "' (want '" + want + "')" +
        (got === "" ? " (decorative)" : ""));
    }
  }
}

// ---------------------------------------------------------------------------
// Worker side: the producer of one run.
// ---------------------------------------------------------------------------
async function stampWorker(ctl, seed, n, boom) {
  const t = nodeThreadTransport(parentPort);
  const P = slabProducerState(mailbox(t, SHAPE, { role: "producer", mode: "shared", id: ID }),
    seed ^ SALT.L6S_KEY, WORDS, SLOT_WORDS, TYPE, stampGen());
  await until(() => P.lane.attached, "mb-stamp attach");
  signal(ctl, W_STAGE, 1);
  waitWord(ctl, M_STAGE, 1, "go A");
  // A: n records, a FULL retried at once; any other code stops the phase.
  const deadline = Date.now() + LIMIT_MS, stop = boom === "A" ? n >> 1 : n;
  let spins = 0;
  while (P.accepted < stop) {
    const r = pushSlabOne(P);
    if (r === mailbox.OK) continue;
    if (r !== mailbox.FULL) { signal(ctl, ERR, 2); break; }   // main stops waiting for the rest of A
    if ((++spins & 0xffff) === 0 && Date.now() > deadline) throw new Error("mb-stamp phase A: no progress for 30 s (FAIL timeout)");
  }
  if (boom === "A") throw new Error("mb-stamp: thrown in A");
  Atomics.store(ctl, FULL_A, P.full);
  Atomics.store(ctl, OTHER_A, P.tooSmall + P.exhausted + P.other);
  signal(ctl, W_STAGE, 2);
  // B: push until the first code that is not OK, bounded at CAP + 1 attempts.
  waitWord(ctl, M_STAGE, 2, "go B");
  for (let k = 0; k <= CAP && pushSlabOne(P) === mailbox.OK; k++);
  signal(ctl, W_STAGE, 3);
  waitWord(ctl, M_STAGE, 3, "HOLD");
  if (boom === "B") throw new Error("mb-stamp: thrown in B");
  Atomics.store(ctl, HOLD_CODE, pushSlabOne(P));
  signal(ctl, W_STAGE, 4);
  // C: fill again, then the 4 attempts after the seal, with no turn of the event loop between.
  waitWord(ctl, M_STAGE, 4, "go C");
  for (let k = 0; k <= CAP && pushSlabOne(P) === mailbox.OK; k++);
  Atomics.store(ctl, FULL_PRE, P.full);
  Atomics.store(ctl, OTHER_PRE, P.tooSmall + P.exhausted + P.other);
  signal(ctl, W_STAGE, 5);
  waitWord(ctl, M_STAGE, 5, "seal");
  for (let i = 0; i < 4; i++) Atomics.store(ctl, SEAL + i, pushSlabOne(P));
  Atomics.store(ctl, ACCEPTED, P.accepted);
  Atomics.store(ctl, FULL, P.full);
  Atomics.store(ctl, OTHER, P.tooSmall + P.exhausted + P.other);
  P.lane.dispose();
  Atomics.store(ctl, W_SIZE, t.__lwMb.producer.size + t.__lwMb.consumer.size);
  signal(ctl, W_STAGE, W_DONE);
}

if (!isMainThread && workerData && workerData.mode === "stamp") {
  const ctl = new Int32Array(workerData.ctl);
  try {
    await stampWorker(ctl, workerData.seed | 0, workerData.n | 0, workerData.boom);
  } catch (e) {
    signal(ctl, ERR, 1);
    Atomics.notify(ctl, W_STAGE);          // main may wait there (holdHere) and reads ERR when it wakes
    // Surface as the worker's 'error' event on the main thread (a FAIL there).
    process.nextTick(() => { throw e; });
  }
}
