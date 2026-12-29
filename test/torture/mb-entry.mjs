// test/torture/mb-entry.mjs -- the mailbox torture's worker entry AND the
// record generator both sides share (decisions/0003 T-01, plan B2 D3/D4).
//
// Imported by mailbox.mjs, mailbox-death.mjs, mailbox-respawn.mjs and mailbox-fan.mjs on the main
// thread for its exports (the ctl word map, the generator, the compare, the lane constants);
// run as a node:worker_threads entry with workerData { mode, lane, seed, ctl }
// it drives the worker side of a lane through the REAL `mailbox` export of
// Worker.js over nodeThreadTransport(parentPort):
//   mode "run"     L1, L3, L3S (the slab wrap); L2 (one of four workers); L7 (one of three threads in turn on one WorkerHandle);
//                  L8 (the fallback, l8Side on both threads); L8R (the consumers of the refused-offer cases)
//   mode "inject"  L5 (K pushes, a raw half-done write, then process.exit; variant d4: the same on the
//                  slab lane L5S, by pushSlab; variants d3w / d3n: the raw record goes in once main's
//                  watched consumer is at rest, without / with the notify); L5R (a consumer on main's
//                  producer of a real WorkerHandle that calls process.exit inside onRecord of record j)
//
// Lockstep: `ctl` is a test-side Int32Array(CTL_WORDS) on its own SAB. The
// worker blocks in Atomics.wait on M_STAGE (L7 yields in its mixed phase, L8 polls and L8R only answers
// messages: both need the event loop); the main thread never blocks (it polls
// W_STAGE with setImmediate). Both sides fail after 30 s with no progress (L8R:
// main alone): that is a FAIL timeout, never a measurement.

import { parentPort, workerData, threadId } from "node:worker_threads";
import { mailbox } from "../../Worker.js";
import { xorshift32, nodeThreadTransport } from "./harness.mjs";
import * as L from "./mb-layout.mjs";

export const LIMIT_MS = 30000;

// ctl word map. W_* are written by the worker only, M_* by the main thread only.
// The tallies are the worker's per-lane counts, slot +0 / +1 for its two lanes
// (L1: producers ids 3 / 4 and consumers ids 1 / 2; L3, L7: slot +0 only). L2 has one
// ctl per worker and uses the two stages only; its tallies go in one t:rows.
export const CTL_WORDS = 16;
export const CTL = Object.freeze({
  W_STAGE: 0,     // worker progress: 1 ready, 2 prologue done (L1) / 1 + round (L3), DONE at the end;
                  // L2: 1 attached, 2 its ring is full, 3 its producer is at N; L7: 1 attached, 2 REST published;
                  // L5R: 1 the offer is answered, DONE after a drain() that returned (variant "after");
                  // L5 d3w / d3n: 1 attached, 2 the K pushes are made
  M_STAGE: 1,     // main progress: 1 prologue done (L1) / positions set (L3), then 1 + round (L3);
                  // L2: 1 all 8 rings are full, 2 main's producer for this worker is at N;
                  // L7: 1 N records drained, 2 (end "bye") dispose both ends and leave; L5R: 1 the ring is full;
                  // L5 d3w / d3n: 1 the watch is armed, 2 the consumer is at rest
  PRO_OK: 2,      // producer prologue OK count
  PRO_FULL: 4,    // producer prologue FULL count
  FULL: 6,        // producer FULL total (prologue included)
  DELIVERED: 8,   // consumer delivered total (L5R: onRecord calls, stored before an exit inside one)
  MISMATCH: 10,   // consumer mismatches
  DRAINS: 12,     // consumer drain() calls
  ACCEPTED: 14,   // producer OK total (prologue included)
});
export const W_DONE = 0x7fff;

// Salts (decisions/0003 Q7: the lane number in hex). L3 has no op stream.
export const SALT = Object.freeze({
  L1_OP: 0x6d620101, L1_KEY: 0x6d620102,
  L2_OP: 0x6d620201, L2_KEY: 0x6d620202,
  L3_KEY: 0x6d620302,
  L4_OP: 0x6d620401, L4_KEY: 0x6d620402,
  L5_KEY: 0x6d620502, L5R_KEY: 0x6d620503,
  L7_OP: 0x6d620701, L7_KEY: 0x6d620702,
  L8_OP: 0x6d620801, L8_KEY: 0x6d620802, L8R_KEY: 0x6d620803,
  // Slab lanes (B6a): the lane number in hex, then 1 for the slab.
  L3S_KEY: 0x6d620312, L4S_OP: 0x6d620411, L4S_KEY: 0x6d620412, L5S_KEY: 0x6d620512, L6S_KEY: 0x6d620612,
});

// L1: 4 lanes, ids 1 / 2 main -> worker, 3 / 4 worker -> main.
export const L1 = Object.freeze({
  CAP: 32, W: 3, N: 100000,
  M2W: Object.freeze([Object.freeze({ id: 1, type: "i32" }), Object.freeze({ id: 2, type: "f64" })]),
  W2M: Object.freeze([Object.freeze({ id: 3, type: "i32" }), Object.freeze({ id: 4, type: "f64" })]),
});
// L2: 4 workers, 8 lanes. Worker w owns W2M[w] (it produces) and M2W[w] (it
// consumes). A drain takes at most CAP records, so N / CAP = 1000 drains is the
// minimum whatever the interleaving.
export const L2 = Object.freeze({
  CAP: 16, W: 3, N: 16000,
  W2M: Object.freeze([Object.freeze({ id: 41, type: "i32" }), Object.freeze({ id: 42, type: "f64" }),
    Object.freeze({ id: 43, type: "i32" }), Object.freeze({ id: 44, type: "f64" })]),
  M2W: Object.freeze([Object.freeze({ id: 45, type: "f64" }), Object.freeze({ id: 46, type: "i32" }),
    Object.freeze({ id: 47, type: "f64" }), Object.freeze({ id: 48, type: "i32" })]),
});
/** The generator seed of lane `id`: both ends and the controls take it from here. */
export const l2Key = (seed, id) => seed ^ SALT.L2_KEY ^ id;
// The two edges of the wrapped rows, each start 4 records before its wrap. `old`: the lane
// runs on 32-bit positions, as one with an end up to 1.7.0 (mb-layout.mjs oldRange()), and
// 2^31 - 1 is followed by -2^31. Else both ends are new and 2^30 - 1 is followed by 0.
export const EDGES = Object.freeze([
  Object.freeze({ name: "2^31", start: 0x7ffffffc, old: true }),
  Object.freeze({ name: "2^30", start: 0x3ffffffc, old: false }),
]);
/** Both sides idle: HEAD = TAIL = start, once word 71 says that the lane wraps where this edge is. */
export function seedEdge(h, { start, old }, what) {
  if (L.newRange(h) === old) throw new Error(what + ": the ends agreed on " + (old ? 30 : 32) + "-bit positions, this row needs " + (old ? 32 : 30));
  L.setPositions(h, start);
}
/** "" when TAIL passed the wrap of its edge since `start`. */
export const wrapWhy = (tail, { start, old }) => L.crossed(tail, start, old) ? "" : "TAIL " + tail + " never " + (old ? "went negative" : "wrapped at 2^30");
// L3: worker producer id 5 started at HEAD = TAIL = the start of an edge, ROUNDS x (CAP + 1) pushes.
export const L3 = Object.freeze({ ID: 5, CAP: 8, W: 2, TYPE: "i32", ROUNDS: 4 });
// L5: worker producer id 6 pushes K records, half-writes one more and exits.
export const L5 = Object.freeze({ ID: 6, CAP: 8, W: 4, TYPE: "i32", KS: Object.freeze([0, 1, 7]), WRAP_K: 7 });
// L5R: main's producer id 15 fills the ring; the worker's consumer exits inside onRecord of record j.
export const L5R = Object.freeze({ ID: 15, CAP: 8, W: 4, TYPE: "i32", JS: Object.freeze([0, 3, 7]), J: 3 });
// Slab lanes (B6a, decisions/0003 T-02). WORDS is the layout's `words` (the
// length is the record's last word, mb-layout.mjs), SLOT_WORDS its `slotWords`.
// L3S: worker producer id 17 started at HEAD = TAIL = the start of an edge, ROUNDS x (pushSlab until FULL, main drains).
export const L3S = Object.freeze({ ID: 17, CAP: 8, WORDS: 2, SLOT_WORDS: 3, TYPE: "f64", ROUNDS: 4 });
// L5S: worker producer id 16 pushes K records by pushSlab, writes one more by hand (d4) and exits.
export const L5S = Object.freeze({ ID: 16, CAP: 8, WORDS: 3, SLOT_WORDS: 5, TYPE: "i32", KS: Object.freeze([0, 1, 7]), WRAP_K: 7 });
// L6S: the stamp lane, id 18; N records in phase A, N_CTRL on a control's mutant.
export const L6S = Object.freeze({ ID: 18, CAP: 32, WORDS: 2, SLOT_WORDS: 16, TYPE: "i32", N: 32768, N_CTRL: 2048 });
/** Word i of the record the L5 worker writes by hand, past push(). */
export const rawWord = (i) => 0x5a5a0000 + i;
// L7: one lane each way, the same two ids for every thread of the handle. REST records stay undrained at the end.
export const L7 = Object.freeze({
  CAP: 16, W: 3, N: 16000, REST: 5, ENDS: Object.freeze(["terminate", "bye", "destroy"]),
  M2W: Object.freeze({ id: 71, type: "i32" }), W2M: Object.freeze({ id: 72, type: "f64" }),
});
/** The generator seed of lane `id` in generation g: a record of another generation is a mismatch. */
export const l7Key = (seed, id, g) => seed ^ SALT.L7_KEY ^ id ^ (g << 8);
// L8: 4 lanes on the fallback. A drain takes at most CAP records, so N / CAP =
// 1000 drains is the minimum whatever the interleaving.
export const L8 = Object.freeze({
  CAP: 16, W: 3, N: 16000,
  M2W: Object.freeze([Object.freeze({ id: 11, type: "i32" }), Object.freeze({ id: 12, type: "f64" })]),
  W2M: Object.freeze([Object.freeze({ id: 13, type: "i32" }), Object.freeze({ id: 14, type: "f64" })]),
});
// L8R: one producer on main per refused-offer case, PRE pushes before the verdict.
export const L8R = Object.freeze({ CAP: 8, W: 3, TYPE: "i32", PRE: 3, ROUNDS: 3 });

// Word 0 of every 97th record cycles a special. f64 compares with Object.is
// (NaN by Number.isNaN only: payload bits may canonicalise). i32 lanes push
// raw doubles and compare against v | 0 (the lane stores ToInt32).
export const SPECIAL_EVERY = 97;
export const F64_SPECIALS = Object.freeze([-0, Infinity, -Infinity, 2 ** 53, 5e-324, NaN]);
export const I32_SPECIALS = Object.freeze([2 ** 31, -(2 ** 31) - 1, 2 ** 32 - 1, 1.5, -1.5, NaN, Infinity]);

/**
 * The record stream of one lane: xorshift32(s), two draws per word -> a double
 * in (-2^32, 2^32) with a fraction. fill(dst) writes the next record into a
 * Float64Array and advances; the producer refills only after an OK, so a FULL
 * push never advances the stream.
 */
export function makeGen(s, w, type) {
  const next = xorshift32(s);
  const spec = type === "f64" ? F64_SPECIALS : I32_SPECIALS;
  let r = 0;
  return {
    fill(dst) {
      for (let k = 0; k < w; k++) dst[k] = (next() - 0.5) * 8589934592 + next();
      if (r % SPECIAL_EVERY === 0) dst[0] = spec[((r / SPECIAL_EVERY) | 0) % spec.length];
      r++;
    },
    get count() { return r; },
  };
}

/** Does view[off .. off + w) carry the expected record `exp`? */
export function sameRecord(view, off, exp, w, type) {
  for (let k = 0; k < w; k++) {
    const got = view[off + k], want = exp[k];
    if (type === "f64") {
      if (Number.isNaN(want) ? !Number.isNaN(got) : !Object.is(got, want)) return false;
    } else if (got !== (want | 0)) {
      return false;
    }
  }
  return true;
}

/** Producer-side state over a lane built by any mailbox factory (live or spliced). */
export function producerState(lane, s, w, type) {
  return { lane, gen: makeGen(s, w, type), stage: new Float64Array(w), staged: false, pushes: 0, accepted: 0, full: 0 };
}

/** One push of the staged record; returns the outcome. Only OK / FULL are expected here. */
export function pushOne(P) {
  if (!P.staged) { P.gen.fill(P.stage); P.staged = true; }
  const r = P.lane.push(P.stage, 0);
  P.pushes++;
  if (r === mailbox.OK) { P.accepted++; P.staged = false; }
  else if (r === mailbox.FULL) P.full++;
  else throw new Error("mailbox torture: push returned " + r + " (expected OK or FULL) at push " + P.pushes);
  return r;
}

/** Consumer-side state; build the lane with { onRecord: C.onRecord }, then set C.lane. */
export function consumerState(s, w, type) {
  const gen = makeGen(s, w, type), exp = new Float64Array(w);
  const C = { lane: null, seen: 0, delivered: 0, mismatches: 0, firstBad: -1, drains: 0, onRecord: null };
  C.onRecord = (view, off) => {
    gen.fill(exp);
    if (!sameRecord(view, off, exp, w, type)) {
      if (C.mismatches === 0) C.firstBad = C.seen;
      C.mismatches++;
    }
    C.seen++;
  };
  return C;
}

/**
 * The record stream of a slab lane: makeGen's draws for the `words` fixed words
 * (word 0 of every 97th record a special), then the length, an integer in
 * [0, slotWords], then that many payload words. fill(fixed, slot) writes the next
 * record into two Float64Arrays, advances and returns the length.
 */
export function slabGen(s, words, slotWords, type) {
  const next = xorshift32(s);
  const spec = type === "f64" ? F64_SPECIALS : I32_SPECIALS;
  let r = 0;
  return {
    fill(fixed, slot) {
      for (let k = 0; k < words; k++) fixed[k] = (next() - 0.5) * 8589934592 + next();
      if (words > 0 && r % SPECIAL_EVERY === 0) fixed[0] = spec[((r / SPECIAL_EVERY) | 0) % spec.length];
      const len = (next() * (slotWords + 1)) | 0;
      for (let k = 0; k < len; k++) slot[k] = (next() - 0.5) * 8589934592 + next();
      r++;
      return len;
    },
    get count() { return r; },
  };
}

/**
 * Producer-side state of a slab lane. `gen` is any { fill(fixed, slot) -> len }
 * (default slabGen(s, ...)); every pushSlab() outcome has its own count.
 */
export function slabProducerState(lane, s, words, slotWords, type, gen) {
  return {
    lane, gen: gen || slabGen(s, words, slotWords, type),
    fixed: new Float64Array(words), slot: new Float64Array(slotWords), len: 0, staged: false,
    pushes: 0, accepted: 0, full: 0, exhausted: 0, tooSmall: 0, other: 0, lastOther: -1,
  };
}

/**
 * One pushSlab() of the staged record: the generator's length, or `len` when it
 * is >= 0 (a bad length keeps the record staged). Never throws on a code: OK
 * unstages, every code is counted (other: RETIRED, REJECTED, anything else).
 */
export function pushSlabOne(P, len = -1) {
  if (!P.staged) { P.len = P.gen.fill(P.fixed, P.slot); P.staged = true; }
  const r = P.lane.pushSlab(P.slot, 0, len < 0 ? P.len : len, P.fixed, 0);
  P.pushes++;
  if (r === mailbox.OK) { P.accepted++; P.staged = false; }
  else if (r === mailbox.FULL) P.full++;
  else if (r === mailbox.SLAB_EXHAUSTED) P.exhausted++;
  else if (r === mailbox.SLOT_TOO_SMALL) P.tooSmall++;
  else { P.other++; P.lastOther = r; }
  return r;
}

/**
 * Consumer-side state of a slab lane; build the lane with { onRecord: C.onRecord },
 * then set C.lane, and drain with drainOne(C). A record is a mismatch when its
 * fixed words, its length or its payload is not the generator's (each counted).
 */
export function slabConsumerState(s, words, slotWords, type) {
  const gen = slabGen(s, words, slotWords, type), fixed = new Float64Array(words), slot = new Float64Array(slotWords);
  const C = { lane: null, seen: 0, delivered: 0, mismatches: 0, firstBad: -1, drains: 0,
    badFixed: 0, badLen: 0, badSlot: 0, onRecord: null };
  C.onRecord = (v, off, len, m, mo) => {
    const want = gen.fill(fixed, slot);
    let bad = 0;
    if (!sameRecord(m, mo, fixed, words, type)) { C.badFixed++; bad = 1; }
    if (len !== want) { C.badLen++; bad = 1; }
    else if (!sameRecord(v, off, slot, len, type)) { C.badSlot++; bad = 1; }
    if (bad !== 0) {
      if (C.mismatches === 0) C.firstBad = C.seen;
      C.mismatches++;
    }
    C.seen++;
  };
  return C;
}

export function drainOne(C) {
  const seen0 = C.seen;
  const n = C.lane.drain();
  C.drains++;
  C.delivered += n;
  if (C.seen - seen0 !== n) C.mismatches++;   // drain() count != onRecord calls
  return n;
}

const immediate = () => new Promise((r) => setImmediate(r));

/** Poll `pred` with the event loop running; `check` throws when the other side is gone. */
export async function until(pred, what, check) {
  const deadline = Date.now() + LIMIT_MS;
  while (!pred()) {
    if (check) check(what);
    if (Date.now() > deadline) throw new Error(what + ": no progress for 30 s (FAIL timeout)");
    await immediate();
  }
  if (check) check(what);
}

// ---------------------------------------------------------------------------
// L2, fan-in / fan-out: what main, the 4 workers and the controls share.
// ---------------------------------------------------------------------------
/** The producer end of an L2 lane, its records drawn from `key`. */
export function l2Tx(t, { id, type }, key) {
  const { CAP, W } = L2;
  const P = producerState(mailbox(t, { capacity: CAP, words: W, type }, { role: "producer", mode: "shared", id }), key, W, type);
  P.pro = "";      // the prologue, OK + FULL
  return P;
}

/** The consumer end of an L2 lane, its expected records drawn from `key`. */
export function l2Rx(t, { id, type }, key) {
  const { CAP, W } = L2, C = consumerState(key, W, type);
  C.first = -1;    // what the first drain() returned
  C.lane = mailbox(t, { capacity: CAP, words: W, type }, { role: "consumer", mode: "shared", id, onRecord: C.onRecord });
  return C;
}

/** "" or what is wrong with a consumer. `finished`: its producer was at N before the last drain(). */
export function l2Why(C, finished) {
  if (C.mismatches !== 0) return C.firstBad < 0 ? "drain() count != onRecord calls" : "record " + C.firstBad + " is not the generator's";
  return finished && C.delivered !== L2.N ? "delivered " + C.delivered + " != " + L2.N + " after the producer's last push" : "";
}

/** One drain(), judged at once: a lost record is a reason here, not a timeout. */
export function l2Take(C, finished) {
  const n = drainOne(C);
  if (C.drains === 1) C.first = n;
  const why = l2Why(C, finished);
  if (why !== "") throw new Error("L2 lane " + C.lane.id + ": " + why);
  return n;
}

/** Prologue: CAP + 1 pushes into a ring nobody drains yet. */
export function l2Fill(P) {
  for (let k = 0; k <= L2.CAP; k++) pushOne(P);
  P.pro = P.accepted + "+" + P.full;
  if (P.pro !== L2.CAP + "+1") throw new Error("L2 lane " + P.lane.id + ": prologue " + P.pro + " != " + L2.CAP + "+1");
}

/** 1 to CAP pushes, up to the first FULL or record N; returns how many were OK. */
export function l2Burst(P, op) {
  const len = 1 + ((op() * L2.CAP) | 0);
  let n = 0;
  while (n < len && P.accepted < L2.N && pushOne(P) === mailbox.OK) n++;
  return n;
}

/**
 * One pass over one side's lanes: a burst per producer and a drain per consumer
 * not yet at N. done(j) runs when producer j gets there; finished(j) says if the
 * producer behind consumer j is there, and is asked BEFORE the drain. Returns the
 * records moved, or -1 when every lane was at N already.
 */
export function l2Pass(tx, rx, op, done, finished) {
  let n = 0, busy = false;
  for (let j = 0; j < tx.length; j++) {
    if (tx[j].accepted >= L2.N) continue;
    busy = true;
    n += l2Burst(tx[j], op);
    if (tx[j].accepted >= L2.N) done(j);
  }
  for (let j = 0; j < rx.length; j++) {
    if (rx[j].delivered >= L2.N) continue;
    busy = true;
    const fin = finished(j);
    n += l2Take(rx[j], fin);
  }
  return busy ? n : -1;
}

/** Returns stall(n): call it with the records moved so far; it throws after 30 s without a change. */
export function stallGuard(what) {
  let seen = 0, last = Date.now();
  return (n) => {
    const now = Date.now();
    if (n !== seen) { seen = n; last = now; }
    else if (now - last > LIMIT_MS) throw new Error(what + ": no progress for 30 s (FAIL timeout)");
  };
}

/** The tallies of the two lane ends this thread owns, stamped with its threadId. */
export function l2Halves(P, C) {
  return [
    { id: P.lane.id, side: "tx", thread: threadId, accepted: P.accepted, full: P.full, pushes: P.pushes, pro: P.pro },
    { id: C.lane.id, side: "rx", thread: threadId, delivered: C.delivered, mismatches: C.mismatches, drains: C.drains, first: C.first },
  ];
}

// ---------------------------------------------------------------------------
// L7, one handle and three threads in turn: both sides run l7Mixed().
// ---------------------------------------------------------------------------
/**
 * N records out on P and N in on C, every drain() judged at once. half() runs
 * once, when half of the records are in and the other side is still at work.
 */
export async function l7Mixed({ P, C, op, what, check, half }) {
  const { CAP, N } = L7, stall = stallGuard(what);
  for (let iter = 1; P.accepted < N || C.delivered < N; iter++) {
    for (let k = 1 + ((op() * CAP) | 0); k > 0 && P.accepted < N && pushOne(P) === mailbox.OK; k--);
    if (C.delivered < N) {
      drainOne(C);
      const why = l2Why(C, false);
      if (why !== "") throw new Error(what + " lane " + C.lane.id + ": " + why);
    }
    if (half && C.delivered >= N / 2) { half(); half = null; }
    if ((iter & 63) === 0) {
      if (check) check(what);
      stall(P.accepted + C.delivered);
      await immediate();
    }
  }
}

// ---------------------------------------------------------------------------
// L8, the fallback under load: both threads run l8Side().
// ---------------------------------------------------------------------------
/**
 * Run fn with crossOriginIsolated false on this thread. Node has no such global,
 * and mailbox() reads it once, synchronously, so fn must be synchronous.
 */
export function withoutIsolation(fn) {
  const k = "crossOriginIsolated", d = Object.getOwnPropertyDescriptor(globalThis, k);
  Object.defineProperty(globalThis, k, { value: false, configurable: true, writable: true });
  try { return fn(); } finally { if (d) Object.defineProperty(globalThis, k, d); else delete globalThis[k]; }
}

/** Window oracle of a fallback lane: FULL exactly when CAP records are un-acked. */
export const windowBad = (code, inFlight, cap) => (code === mailbox.FULL) !== (inFlight === cap);

/** "" when the producer got exactly one nak, why 6, and never attached. */
export function nak6Why(naks, attached) {
  return attached ? "the lane attached" : naks.join() === "6" ? "" : "naks [" + naks.join() + "] != [6]";
}

/**
 * One side of L8. `prods` / `cons` are this side's lanes, `me` / `peer` the two
 * stage words of ctl. Every lane goes into `lanes` for the caller to dispose.
 * The tap reads the wire, not the lane: the offers sent, the naks, the last ack.
 */
export async function l8Side({ t, ctl, me, peer, prods, cons, lmode, iso, seed, lanes, check }) {
  const { CAP, W, N } = L8;
  const tx = prods.map(({ id, type }) => ({ id, type, P: null, acked: 0, attached: false, naks: [], sabs: 0, bad: 0, pro: "" }));
  const of = (m) => tx.find((x) => x.id === m.id);
  const post = t.post;
  t.post = function (type, d, tr) {
    if (type === "lw:mb:sab" && d.sab) of(d).sabs++;
    post.call(t, type, d, tr);
  };
  try {
    t.on("lw:mb:ack", (m) => { const x = of(m); if (x) { x.acked = m.delivered; if (m.attached) x.attached = true; } });
    t.on("lw:mb:nak", (m) => { const x = of(m); if (x) x.naks.push(m.why); });
    const make = (id, type, o) => {
      const build = () => mailbox(t, { capacity: CAP, words: W, type }, { ...o, mode: lmode, id });
      const lane = iso ? build() : withoutIsolation(build);
      lanes.push(lane);
      return lane;
    };
    const rx = cons.map(({ id, type }) => {
      const C = consumerState(seed ^ SALT.L8_KEY ^ id, W, type);
      C.lane = make(id, type, { role: "consumer", onRecord: C.onRecord });
      return C;
    });
    for (const x of tx) x.P = producerState(make(x.id, x.type, { role: "producer" }), seed ^ SALT.L8_KEY ^ x.id, W, x.type);
    const stage = (n) => { signal(ctl, me, n); return until(() => Atomics.load(ctl, peer) >= n, "L8 stage " + n, check); };
    const push = (x) => {
      const inFlight = x.P.accepted - x.acked, r = pushOne(x.P);
      if (windowBad(r, inFlight, CAP)) x.bad++;
      return r;
    };

    await until(() => tx.every((x) => x.naks.length > 0 || x.attached), "L8 verdicts", check);
    for (const x of tx) {
      const why = nak6Why(x.naks, x.attached);
      if (why !== "") throw new Error("L8 lane " + x.id + " verdict: " + why);
    }
    await stage(1);
    // Prologue: no side drains before both are done, so the window must shut at
    // CAP and stay shut while the event loop runs.
    for (const x of tx) {
      for (let k = 0; k <= CAP; k++) push(x);
      for (let k = 0; k < 3; k++) { await immediate(); push(x); }
      x.pro = x.P.accepted + "+" + x.P.full;
      if (x.pro !== CAP + "+4") throw new Error("L8 lane " + x.id + " prologue: OK+FULL " + x.pro + " != " + CAP + "+4");
    }
    await stage(2);

    // Mixed phase: L1's op shape. Records and acks are messages, so every
    // iteration yields.
    const op = xorshift32(seed ^ SALT.L8_OP);
    let progress = 0, lastProgress = 0, last = Date.now();
    for (;;) {
      let busy = false;
      for (const x of tx) {
        if (x.P.accepted >= N) continue;
        busy = true;
        const len = 1 + ((op() * CAP) | 0);
        for (let k = 0; k < len && x.P.accepted < N && push(x) === mailbox.OK; k++) progress++;
        // Stop here: an overfilled consumer fails closed, and that would only show
        // as a timeout.
        if (x.bad !== 0) throw new Error("L8 lane " + x.id + ": " + x.bad + " of " + x.P.pushes + " pushes broke FULL <=> CAP records un-acked");
      }
      for (const C of rx) {
        if (C.delivered >= N) continue;
        busy = true;
        progress += drainOne(C);
      }
      if (!busy) break;
      if (check) check("L8 mixed");
      const now = Date.now();
      if (progress !== lastProgress) { lastProgress = progress; last = now; }
      else if (now - last > LIMIT_MS) throw new Error("L8 mixed: no progress for 30 s (FAIL timeout)");
      await immediate();
    }
    return {
      tx: tx.map(({ id, type, P, naks, sabs, bad, pro }) => ({ id, type, naks, sabs, bad, pro,
        accepted: P.accepted, full: P.full, mode: P.lane.mode, attached: P.lane.attached })),
      rx: rx.map((C) => ({ id: C.lane.id, delivered: C.delivered, mismatches: C.mismatches, drains: C.drains,
        mode: C.lane.mode, attached: C.lane.attached })),
    };
  } finally {
    t.post = post;
  }
}

// ---------------------------------------------------------------------------
// Worker side. Everything below runs only under a workerData.mode.
// ---------------------------------------------------------------------------

function waitWord(ctl, idx, atLeast, what) {
  const deadline = Date.now() + LIMIT_MS;
  for (;;) {
    const v = Atomics.load(ctl, idx);
    if (v >= atLeast) return;
    if (Date.now() > deadline) throw new Error("mb-entry " + what + ": no progress for 30 s (FAIL timeout)");
    Atomics.wait(ctl, idx, v, 250);
  }
}

function signal(ctl, idx, v) {
  Atomics.store(ctl, idx, v);
  Atomics.notify(ctl, idx);
}

async function runL1(ctl, seed) {
  const { CAP, W, N } = L1;
  const t = nodeThreadTransport(parentPort);
  const cons = L1.M2W.map(({ id, type }) => {
    const C = consumerState(seed ^ SALT.L1_KEY ^ id, W, type);
    C.lane = mailbox(t, { capacity: CAP, words: W, type }, { role: "consumer", mode: "shared", id, onRecord: C.onRecord });
    return C;
  });
  const prods = L1.W2M.map(({ id, type }) =>
    producerState(mailbox(t, { capacity: CAP, words: W, type }, { role: "producer", mode: "shared", id }),
      seed ^ SALT.L1_KEY ^ id, W, type));
  // The consumers attach when main's lw:mb:sab arrives, the producers when
  // main's attached lw:mb:ack arrives (until then they ride the fallback):
  // yield the event loop.
  const deadline = Date.now() + LIMIT_MS;
  while (!cons[0].lane.attached || !cons[1].lane.attached || !prods[0].lane.attached || !prods[1].lane.attached) {
    if (Date.now() > deadline) throw new Error("mb-entry L1: lanes never attached in 30 s (FAIL timeout)");
    await immediate();
  }
  signal(ctl, CTL.W_STAGE, 1);

  // Prologue: each worker producer pushes until FULL before main may drain it.
  for (let j = 0; j < 2; j++) {
    const P = prods[j];
    for (let k = 0; k <= CAP && pushOne(P) === mailbox.OK; k++);
    Atomics.store(ctl, CTL.PRO_OK + j, P.accepted);
    Atomics.store(ctl, CTL.PRO_FULL + j, P.full);
  }
  signal(ctl, CTL.W_STAGE, 2);
  waitWord(ctl, CTL.M_STAGE, 1, "L1 prologue");

  // Mixed phase: bursts of 1..CAP per producer lane, one drain per consumer lane.
  const op = xorshift32(seed ^ SALT.L1_OP);
  let progress = 0, lastProgress = 0, last = Date.now(), iter = 0;
  for (;;) {
    let busy = false;
    for (let j = 0; j < 2; j++) {
      const P = prods[j];
      if (P.accepted >= N) continue;
      busy = true;
      const len = 1 + ((op() * CAP) | 0);
      for (let k = 0; k < len && P.accepted < N; k++) {
        if (pushOne(P) !== mailbox.OK) break;
        progress++;
      }
    }
    for (let j = 0; j < 2; j++) {
      const C = cons[j];
      if (C.delivered >= N) continue;
      busy = true;
      progress += drainOne(C);
    }
    if (!busy) break;
    if ((++iter & 4095) === 0) {
      const now = Date.now();
      if (progress !== lastProgress) { lastProgress = progress; last = now; }
      else if (now - last > LIMIT_MS) throw new Error("mb-entry L1: no progress for 30 s (FAIL timeout)");
    }
  }
  for (let j = 0; j < 2; j++) {
    Atomics.store(ctl, CTL.FULL + j, prods[j].full);
    Atomics.store(ctl, CTL.ACCEPTED + j, prods[j].accepted);
    Atomics.store(ctl, CTL.DELIVERED + j, cons[j].delivered);
    Atomics.store(ctl, CTL.MISMATCH + j, cons[j].mismatches);
    Atomics.store(ctl, CTL.DRAINS + j, Math.min(cons[j].drains, 0x7fffffff));
  }
  signal(ctl, CTL.W_STAGE, W_DONE);
}

/** L2, worker w: it fills its own lane, then produces on it and consumes main's. */
async function runL2(ctl, seed, w) {
  const t = nodeThreadTransport(parentPort), out = L2.W2M[w], inn = L2.M2W[w];
  const P = l2Tx(t, out, l2Key(seed, out.id)), C = l2Rx(t, inn, l2Key(seed, inn.id));
  await until(() => P.lane.attached && C.lane.attached, "mb-entry L2 attach");
  signal(ctl, CTL.W_STAGE, 1);
  l2Fill(P);
  signal(ctl, CTL.W_STAGE, 2);
  waitWord(ctl, CTL.M_STAGE, 1, "L2 prologue");

  const op = xorshift32(seed ^ SALT.L2_OP ^ (w + 1)), stall = stallGuard("mb-entry L2 mixed");
  const tx = [P], rx = [C];
  const done = () => signal(ctl, CTL.W_STAGE, 3), finished = () => Atomics.load(ctl, CTL.M_STAGE) >= 2;
  let moved = 0, iter = 0;
  for (let n; (n = l2Pass(tx, rx, op, done, finished)) >= 0;) {
    moved += n;
    if ((++iter & 4095) === 0) stall(moved);
  }
  l2Take(C, true);   // throws unless it delivers nothing
  t.post("t:rows", { halves: l2Halves(P, C) });
}

async function runL3(ctl, seed) {
  const { ID, CAP, W, TYPE, ROUNDS } = L3;
  const t = nodeThreadTransport(parentPort);
  const P = producerState(mailbox(t, { capacity: CAP, words: W, type: TYPE }, { role: "producer", mode: "shared", id: ID }),
    seed ^ SALT.L3_KEY, W, TYPE);
  // The producer pushes on the SAB only after main's attached lw:mb:ack.
  const deadline = Date.now() + LIMIT_MS;
  while (!P.lane.attached) {
    if (Date.now() > deadline) throw new Error("mb-entry L3: producer never attached in 30 s (FAIL timeout)");
    await immediate();
  }
  signal(ctl, CTL.W_STAGE, 1);
  // Main attaches, taps the SAB and writes HEAD = TAIL = START while we wait.
  waitWord(ctl, CTL.M_STAGE, 1, "L3 positions");
  for (let r = 1; r <= ROUNDS; r++) {
    // Push until FULL, bounded at CAP + 1 attempts (a broken FULL check cannot spin).
    for (let k = 0; k <= CAP && pushOne(P) === mailbox.OK; k++);
    Atomics.store(ctl, CTL.ACCEPTED, P.accepted);
    Atomics.store(ctl, CTL.FULL, P.full);
    signal(ctl, CTL.W_STAGE, 1 + r);
    waitWord(ctl, CTL.M_STAGE, 1 + r, "L3 round " + r);
  }
  signal(ctl, CTL.W_STAGE, W_DONE);
}

/**
 * L3S: L3 on a slab lane. Rounds as runL3, pushSlab until FULL. After the last
 * round main reads TAIL / HEAD, then M_STAGE 1 + ROUNDS: this producer is
 * disposed and its transport's __lwMb size goes to FULL + 1. ACCEPTED + 1 counts
 * the codes other than OK / FULL.
 */
async function runL3S(ctl, seed) {
  const { ID, CAP, WORDS, SLOT_WORDS, TYPE, ROUNDS } = L3S;
  const t = nodeThreadTransport(parentPort);
  const P = slabProducerState(mailbox(t, { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS },
    { role: "producer", mode: "shared", id: ID }), seed ^ SALT.L3S_KEY, WORDS, SLOT_WORDS, TYPE);
  await until(() => P.lane.attached, "mb-entry L3S attach");
  signal(ctl, CTL.W_STAGE, 1);
  waitWord(ctl, CTL.M_STAGE, 1, "L3S positions");
  for (let r = 1; r <= ROUNDS; r++) {
    // Until the first code that is not OK, bounded at CAP + 1 attempts.
    for (let k = 0; k <= CAP && pushSlabOne(P) === mailbox.OK; k++);
    Atomics.store(ctl, CTL.ACCEPTED, P.accepted);
    Atomics.store(ctl, CTL.FULL, P.full);
    Atomics.store(ctl, CTL.ACCEPTED + 1, P.tooSmall + P.exhausted + P.other);
    signal(ctl, CTL.W_STAGE, 1 + r);
    waitWord(ctl, CTL.M_STAGE, 1 + r, "L3S round " + r);
  }
  P.lane.dispose();
  Atomics.store(ctl, CTL.FULL + 1, t.__lwMb.producer.size + t.__lwMb.consumer.size);
  signal(ctl, CTL.W_STAGE, W_DONE);
}

/** This thread's end of an L5 lane. workerData.old: its lanes stay on 32-bit positions. */
function l5Transport() {
  const t = nodeThreadTransport(parentPort);
  return workerData.old ? L.oldRange(t) : t;
}

/**
 * L5: K real pushes, then one record written past push(), then a real exit. d4 is
 * the slab lane: runL5S. d3w and d3n are d3 under a watched consumer: the raw
 * record waits until main says that consumer is at rest (M_STAGE 2). d3w dies
 * between push()'s TAIL store and its notify; d3n (a control) makes the ARMED
 * load and the notify too.
 */
async function runL5(ctl, seed, variant, k) {
  if (variant === "d4") return runL5S(ctl, seed, k);
  const watched = variant === "d3w" || variant === "d3n";
  if (variant !== "d1" && variant !== "d2" && variant !== "d3" && !watched) throw new Error("mb-entry L5: unknown variant '" + variant + "' (known: d1, d2, d3, d4, d3w, d3n)");
  const { ID, CAP, W, TYPE } = L5;
  const t = l5Transport(), post = t.post;
  let sab = null;
  t.post = (type, d, tr) => { if (type === "lw:mb:sab") sab = d.sab; post(type, d, tr); };
  const P = producerState(mailbox(t, { capacity: CAP, words: W, type: TYPE }, { role: "producer", mode: "shared", id: ID }),
    seed ^ SALT.L5_KEY, W, TYPE);
  await until(() => P.lane.attached, "mb-entry L5 attach");
  signal(ctl, CTL.W_STAGE, 1);
  waitWord(ctl, CTL.M_STAGE, 1, "L5 positions");
  for (let i = 0; i < k; i++) {
    if (pushOne(P) !== mailbox.OK) throw new Error("mb-entry L5: push " + i + " of " + k + " not OK");
  }
  Atomics.store(ctl, CTL.ACCEPTED, P.accepted);
  Atomics.store(ctl, CTL.FULL, P.full);
  if (watched) {
    signal(ctl, CTL.W_STAGE, 2);
    waitWord(ctl, CTL.M_STAGE, 2, "L5 rest");
  }
  // push() up to the point of death: d1 half the words, d2 all of them, d3 the
  // TAIL store too.
  const h = L.hdr(sab), pos = Atomics.load(h, L.TAIL), e = L.elemOf(pos, CAP, W);
  const pv = new Int32Array(sab, L.PAYLOAD, CAP * W);
  for (let i = 0; i < (variant === "d1" ? W / 2 : W); i++) pv[e + i] = rawWord(i);
  if (variant === "d3" || watched) Atomics.store(h, L.TAIL, (pos + 1) | 0);
  if (variant === "d3n" && Atomics.load(h, L.ARMED) !== 0) Atomics.notify(h, L.TAIL, 1);
  signal(ctl, CTL.W_STAGE, W_DONE);
  process.exit(0);
}

/**
 * L5 d4 (L5S, decisions/0003 T-03): K real pushSlab() calls, then record K + 1
 * written by hand, everything pushSlab() writes but the TAIL store: the fixed
 * words rawWord(i) of its ring record, its length element = SLOT_WORDS, and its
 * slot words rawWord(0x100 + j). Then a real exit.
 */
async function runL5S(ctl, seed, k) {
  const { ID, CAP, WORDS, SLOT_WORDS, TYPE } = L5S;
  const t = l5Transport(), post = t.post;
  let sab = null;
  t.post = (type, d, tr) => { if (type === "lw:mb:sab") sab = d.sab; post(type, d, tr); };
  const P = slabProducerState(mailbox(t, { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS },
    { role: "producer", mode: "shared", id: ID }), seed ^ SALT.L5S_KEY, WORDS, SLOT_WORDS, TYPE);
  await until(() => P.lane.attached, "mb-entry L5S attach");
  signal(ctl, CTL.W_STAGE, 1);
  waitWord(ctl, CTL.M_STAGE, 1, "L5S positions");
  for (let i = 0; i < k; i++) {
    const r = pushSlabOne(P);
    if (r !== mailbox.OK) throw new Error("mb-entry L5S: pushSlab " + i + " of " + k + " returned " + r + ", not OK");
  }
  Atomics.store(ctl, CTL.ACCEPTED, P.accepted);
  Atomics.store(ctl, CTL.FULL, P.full);
  const h = L.hdr(sab), pos = Atomics.load(h, L.TAIL), r = L.elemOf(pos, CAP, WORDS + 1), e = L.slotOf(pos, CAP, SLOT_WORDS);
  const pv = new Int32Array(sab, L.PAYLOAD, CAP * (WORDS + 1));
  const sv = new Int32Array(sab, L.slabAt(CAP, WORDS, TYPE), CAP * SLOT_WORDS);
  for (let i = 0; i < WORDS; i++) pv[r + i] = rawWord(i);
  pv[r + WORDS] = SLOT_WORDS;
  for (let j = 0; j < SLOT_WORDS; j++) sv[e + j] = rawWord(0x100 + j);
  signal(ctl, CTL.W_STAGE, W_DONE);
  process.exit(0);
}

/**
 * L5R: a consumer that dies inside a record. Main fills the ring (CAP records)
 * while this thread waits; then one drain(). "exit": process.exit(0) inside
 * onRecord of record j, after the count is in ctl and before drain() stores
 * HEAD. "after": the drain() returns, then the exit. On the fallback the drain
 * starts only once all CAP records are here: one pass, so no ack goes out.
 */
async function runL5R(ctl, seed, variant, j, lmode) {
  if (variant !== "exit" && variant !== "after") throw new Error("mb-entry L5R: unknown variant '" + variant + "'");
  const { ID, CAP, W, TYPE } = L5R;
  const t = l5Transport(), C = consumerState(seed ^ SALT.L5R_KEY, W, TYPE);
  let offers = 0, recs = 0;
  const onRecord = (v, off) => {
    C.onRecord(v, off);
    Atomics.store(ctl, CTL.MISMATCH, C.mismatches);
    Atomics.store(ctl, CTL.DELIVERED, C.seen);
    if (variant === "exit" && C.seen === j + 1) process.exit(0);
  };
  C.lane = mailbox(t, { capacity: CAP, words: W, type: TYPE }, { role: "consumer", mode: lmode, id: ID, onRecord });
  // Installed after the lane's own listeners: when they count, the lane has handled the message.
  t.on("lw:mb:sab", (m) => { if (m && m.id === ID) offers++; });
  t.on("lw:mb:rec", (m) => { if (m && m.id === ID) recs++; });
  await until(() => (lmode === "transfer" ? offers > 0 : C.lane.attached), "mb-entry L5R answer");
  signal(ctl, CTL.W_STAGE, 1);
  waitWord(ctl, CTL.M_STAGE, 1, "L5R fill");
  await until(() => lmode !== "transfer" || recs === CAP, "mb-entry L5R records");
  const n = C.lane.drain();
  if (variant === "exit") throw new Error("mb-entry L5R: drain() returned " + n + ": the exit in record " + j + " did not stop the thread");
  signal(ctl, CTL.W_STAGE, W_DONE);
  process.exit(0);
}

/** L7, generation g: N records each way, then REST more that main leaves in the ring, then `end`. */
async function runL7(ctl, seed, end, g) {
  if (!L7.ENDS.includes(end)) throw new Error("mb-entry L7: unknown end '" + end + "'");
  const { CAP, W, REST, M2W, W2M } = L7, what = "mb-entry L7 g" + g;
  const t = nodeThreadTransport(parentPort);
  const C = consumerState(l7Key(seed, M2W.id, g), W, M2W.type);
  C.lane = mailbox(t, { capacity: CAP, words: W, type: M2W.type }, { role: "consumer", mode: "shared", id: M2W.id, onRecord: C.onRecord });
  const P = producerState(mailbox(t, { capacity: CAP, words: W, type: W2M.type }, { role: "producer", mode: "shared", id: W2M.id }),
    l7Key(seed, W2M.id, g), W, W2M.type);
  await until(() => C.lane.attached && P.lane.attached, what + " attach");
  signal(ctl, CTL.W_STAGE, 1);
  await l7Mixed({ P, C, op: xorshift32(seed ^ SALT.L7_OP ^ (2 * g)), what: what + " mixed" });
  waitWord(ctl, CTL.M_STAGE, 1, "L7 g" + g + " mixed");   // main has drained its N
  for (let i = 0; i < REST; i++) {
    if (pushOne(P) !== mailbox.OK) throw new Error(what + ": push " + i + " of " + REST + " into an empty ring not OK");
  }
  Atomics.store(ctl, CTL.ACCEPTED, P.accepted);
  Atomics.store(ctl, CTL.FULL, P.full);
  Atomics.store(ctl, CTL.DELIVERED, C.delivered);
  Atomics.store(ctl, CTL.MISMATCH, C.mismatches);
  Atomics.store(ctl, CTL.DRAINS, C.drains);
  signal(ctl, CTL.W_STAGE, 2);
  if (end !== "bye") return;   // the port's listener keeps this thread up until terminate()
  waitWord(ctl, CTL.M_STAGE, 2, "L7 g" + g + " end");
  C.lane.dispose();
  P.lane.dispose();
  parentPort.close();
}

async function runL8(ctl, seed, lmode, iso) {
  const t = nodeThreadTransport(parentPort);
  const rows = await l8Side({ t, ctl, me: CTL.W_STAGE, peer: CTL.M_STAGE, prods: L8.W2M, cons: L8.M2W, lmode, iso, seed, lanes: [] });
  t.post("t:rows", rows);
}

/** L8R: one consumer per case. Each t:mark drains its lane once and is answered by one t:tally. */
function runL8R(seed, cases) {
  const { CAP, W, TYPE } = L8R;
  const t = nodeThreadTransport(parentPort), byId = new Map();
  for (const { id, mode } of cases) {
    const C = consumerState(seed ^ SALT.L8R_KEY ^ id, W, TYPE);
    C.lane = mailbox(t, { capacity: CAP, words: W, type: TYPE }, { role: "consumer", mode, id, onRecord: C.onRecord });
    byId.set(id, C);
  }
  t.on("t:mark", ({ id, n }) => {
    const C = byId.get(id), drained = drainOne(C);
    t.post("t:tally", { id, n, drained, delivered: C.delivered, mismatches: C.mismatches, mode: C.lane.mode, attached: C.lane.attached });
  });
}

if (workerData?.mode === "run" || workerData?.mode === "inject") {
  const { mode, lane, seed, ctl } = workerData;
  const i32 = new Int32Array(ctl);
  try {
    if (mode === "inject" && lane === "L5") await runL5(i32, seed | 0, workerData.variant, workerData.k);
    else if (mode === "inject" && lane === "L5R") await runL5R(i32, seed | 0, workerData.variant, workerData.j, workerData.lmode);
    else if (mode === "run" && lane === "L1") await runL1(i32, seed | 0);
    else if (mode === "run" && lane === "L2") await runL2(i32, seed | 0, workerData.w);
    else if (mode === "run" && lane === "L3") await runL3(i32, seed | 0);
    else if (mode === "run" && lane === "L3S") await runL3S(i32, seed | 0);
    else if (mode === "run" && lane === "L7") await runL7(i32, seed | 0, workerData.end, workerData.g);
    else if (mode === "run" && lane === "L8") await runL8(i32, seed | 0, workerData.lmode, workerData.iso);
    else if (mode === "run" && lane === "L8R") runL8R(seed | 0, workerData.cases);
    else throw new Error("mb-entry: unknown lane '" + lane + "' in mode '" + mode + "' (known: run L1, L2, L3, L3S, L7, L8, L8R; inject L5, L5R)");
  } catch (e) {
    // Surface as the worker's 'error' event on the main thread (a FAIL there).
    process.nextTick(() => { throw e; });
  }
}
