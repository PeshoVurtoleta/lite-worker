// test/torture/mailbox.mjs -- the mailbox torture tiers (decisions/0003 T-01,
// M3 plan B2). Registered by test/torture.mjs after MP:
//
//   M1  L1 uncontended: main + 1 real worker, 4 SPSC lanes (i32 / f64, both
//       directions), 100,000 records per lane, exact per-record oracle.
//   M3  layout conformance of mb-layout.mjs against live lanes, four fixed and
//       four slab, then L3 wrap:
//       a worker producer started at HEAD = TAIL = 4 records before the wrap
//       runs 4 x CAP records across it; then L3s, the same on a slab lane by
//       pushSlab (f64, words 2, slotWords 3), and its control noWrap (start 0:
//       the wrap check must fail). Each at both edges (mb-entry.mjs EDGES): at
//       2^31 on a lane kept on 32-bit positions, as with an end up to 1.7.0
//       (TAIL ends negative), and at 2^30 on a lane of two new ends.
//   M4  L4 slow consumer: single thread, CAP accepted then FULL, 100,000 mixed
//       ops, FULL accounting, RETIRED after dispose, the pin "no `slots` option",
//       and two retention passes, fixed and slab, each with a pinned-lane control;
//       then L4s, 100,000 mixed ops on a slab lane with bad lengths among them.
//   MC  controls: SPLICE mutants of the live Worker.js text (C3 wrap compare,
//       C3c the check against the HEAD copy made a signed `=== cap`, each at both
//       edges; C4 FULL return removed; on L4s: noLenSab pushSlab's length check
//       removed, full2 its FULL returned as SLAB_EXHAUSTED), each against its
//       unmutated twin. A control that does not fail its predicate is decorative
//       and FAILs the tier.
//
// The predicates below are shared by the tiers AND the controls (the
// torture.mjs shared-predicate convention), so a control exercises the exact
// check the tier relies on. Every tier runs a fixed op count; the 30 s
// no-progress limit is a FAIL timeout, not a measurement.

import { Worker as NodeWorker } from "node:worker_threads";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { mailbox } from "../../Worker.js";
import { syncPair, xorshift32, settleAll, makeTracker, NOOP_CLEANUP, nodeThreadTransport } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";
import * as L from "./mb-layout.mjs";
import {
  CTL, CTL_WORDS, W_DONE, LIMIT_MS, SALT, L1, L3, L3S, EDGES, seedEdge, wrapWhy,
  producerState, consumerState, pushOne, drainOne,
  slabProducerState, slabConsumerState, pushSlabOne,
} from "./mb-entry.mjs";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const MB_ENTRY = fileURLToPath(import.meta.resolve("./mb-entry.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const immediate = () => new Promise((r) => setImmediate(r));

// SPLICE anchors (decisions/0003 B1 note), each exactly once in Worker.js.
const A_FULL = "if (d >= cap) return full(d);";
const A_WRAP = "((t - h) & pmask | (t | h) & ~pmask) >>> 0";
const A_CACHE = "if (((t - i32[34]) >>> 0) >= cap) {";
// Slab lane anchors (B6a): pushSlab's SAB length check, and its FULL return.
const A_LEN_SAB = "        if ((len >>> 0) !== len || len > slotW) return 3;\n        var at";
const A_GAP = "if (gap >= cap) return full(gap);";

// ---------------------------------------------------------------------------
// Shared predicates.
// ---------------------------------------------------------------------------
/** Exact SPSC oracle: every accepted record delivered once, in order, intact. */
export const oracleOk = (accepted, delivered, mismatches) => accepted === delivered && mismatches === 0;
/** FULL accounting: every attempt is OK or FULL, and every OK is delivered. */
export const fullAcctOk = (accepted, full, attempted, delivered) => accepted + full === attempted && accepted === delivered;
/** Q7 coverage floor: every op kind >= 1000 per run, every outcome >= 1. */
export const floorOk = (ops, outcomes) => ops.every((n) => n >= 1000) && outcomes.every((n) => n >= 1);
/** No stranded waiter (L10): `stranded` is what a raw notify at TAIL woke in the turn of the last push, summed over the bursts. */
export const wakeOk = (stranded) => stranded === 0;

function fail(msg, op) {
  const e = new Error(msg);
  e.seed = SEED;
  if (op !== undefined) e.op = op;
  return e;
}

// ---------------------------------------------------------------------------
// Real-thread plumbing: one mb-entry worker, its transport, a ctl SAB, and a
// FAIL on the worker's 'error' / 'exit' or on 30 s without progress.
// ---------------------------------------------------------------------------
function spawnEntry(lane) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4);
  const ctl = new Int32Array(ctlSab);
  const worker = new NodeWorker(MB_ENTRY, { workerData: { mode: "run", lane, seed: SEED, ctl: ctlSab } });
  let err = null, exited = false;
  worker.on("error", (e) => { err = e; });
  worker.on("exit", () => { exited = true; });
  const transport = nodeThreadTransport(worker);
  const check = (what) => {
    if (err) throw fail(lane + " " + what + ": worker error: " + (err && err.message));
    if (exited) throw fail(lane + " " + what + ": worker exited early");
  };
  return { worker, transport, ctl, check };
}

async function waitUntil(run, pred, what) {
  const deadline = Date.now() + LIMIT_MS;
  while (!pred()) {
    run.check(what);
    if (Date.now() > deadline) throw fail(what + ": no progress for 30 s (FAIL timeout)");
    await immediate();
  }
  run.check(what);
}

function signal(ctl, idx, v) {
  Atomics.store(ctl, idx, v);
  Atomics.notify(ctl, idx);
}

// ---------------------------------------------------------------------------
// M1 -- L1 uncontended, main + 1 worker, 4 lanes.
// ---------------------------------------------------------------------------
export async function m1Tier() {
  if (!SAB_OK) throw fail("M1: no SharedArrayBuffer/Atomics (fail closed)");
  const { CAP, W, N } = L1;
  const run = spawnEntry("L1");
  const { worker, transport: t, ctl } = run;
  try {
    const prods = L1.M2W.map(({ id, type }) =>
      producerState(mailbox(t, { capacity: CAP, words: W, type }, { role: "producer", mode: "shared", id }),
        SEED ^ SALT.L1_KEY ^ id, W, type));
    const cons = L1.W2M.map(({ id, type }) => {
      const C = consumerState(SEED ^ SALT.L1_KEY ^ id, W, type);
      C.lane = mailbox(t, { capacity: CAP, words: W, type }, { role: "consumer", mode: "shared", id, onRecord: C.onRecord });
      return C;
    });
    await waitUntil(run, () => cons[0].lane.attached && cons[1].lane.attached &&
      prods[0].lane.attached && prods[1].lane.attached && Atomics.load(ctl, CTL.W_STAGE) >= 1, "M1 attach");

    // Prologue: main's producers push until FULL; the worker may drain only after.
    const proOk = [0, 0], proFull = [0, 0];
    for (let j = 0; j < 2; j++) {
      const P = prods[j];
      for (let k = 0; k <= CAP && pushOne(P) === mailbox.OK; k++);
      proOk[j] = P.accepted; proFull[j] = P.full;
    }
    signal(ctl, CTL.M_STAGE, 1);
    await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) >= 2, "M1 worker prologue");

    // Mixed phase: the same op stream shape as the worker side.
    const op = xorshift32(SEED ^ SALT.L1_OP);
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
      if ((++iter & 63) === 0) {
        run.check("M1 mixed");
        const now = Date.now();
        if (progress !== lastProgress) { lastProgress = progress; last = now; }
        else if (now - last > LIMIT_MS) throw fail("M1 mixed: no progress for 30 s (FAIL timeout)", iter);
        await immediate();
      }
    }
    await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) === W_DONE, "M1 worker tallies");

    // Per lane: [id, type, accepted, full, pushes, proOk, proFull, delivered, mismatches, drains].
    const rows = [];
    for (let j = 0; j < 2; j++) {
      const P = prods[j], wd = Atomics.load(ctl, CTL.DELIVERED + j);
      rows.push([L1.M2W[j].id, L1.M2W[j].type, P.accepted, P.full, P.pushes, proOk[j], proFull[j],
        wd, Atomics.load(ctl, CTL.MISMATCH + j), Atomics.load(ctl, CTL.DRAINS + j)]);
    }
    for (let j = 0; j < 2; j++) {
      const C = cons[j], acc = Atomics.load(ctl, CTL.ACCEPTED + j), full = Atomics.load(ctl, CTL.FULL + j);
      rows.push([L1.W2M[j].id, L1.W2M[j].type, acc, full, acc + full,
        Atomics.load(ctl, CTL.PRO_OK + j), Atomics.load(ctl, CTL.PRO_FULL + j),
        C.delivered, C.mismatches, C.drains]);
    }
    for (const [id, type, acc, full, pushes, pOk, pFull, del, mis, drains] of rows) {
      log("    M1 lane " + id + " " + type + ": delivered=" + del + " accepted=" + acc + " FULL=" + full +
        " pushes=" + pushes + " prologue=" + pOk + "+" + pFull + " mismatches=" + mis + " drains=" + drains);
      const tag = "M1 lane " + id + " (" + type + ")";
      if (pOk !== CAP || pFull !== 1) throw fail(tag + ": prologue " + pOk + " OK + " + pFull + " FULL != " + CAP + " + 1");
      if (del !== N) throw fail(tag + ": delivered " + del + " != " + N);
      if (!oracleOk(acc, del, mis)) throw fail(tag + ": oracle accepted=" + acc + " delivered=" + del + " mismatches=" + mis);
      if (pushes < N) throw fail(tag + ": pushes " + pushes + " < " + N);
      if (!floorOk([drains], [acc, full])) throw fail(tag + ": coverage floor drains=" + drains + " (>= 1000) OK=" + acc + " FULL=" + full + " (>= 1)");
    }
    for (const C of cons) {
      if (C.mismatches !== 0) log("    M1 first mismatching record on main: " + C.firstBad);
    }
    for (const P of prods) P.lane.dispose();
    for (const C of cons) C.lane.dispose();
  } finally {
    await worker.terminate();
  }
}

// ---------------------------------------------------------------------------
// M3 -- mb-layout conformance against live lanes, then L3 wrap (real thread).
// ---------------------------------------------------------------------------
/** ARMED by what it does: 0 -> no notify; 1 -> one push, one notify at TAIL. */
function armedStep(tag, sab, h, prod, cons, src) {
  const realNotify = Atomics.notify, calls = [];
  const one = (what) => {
    const r = prod.push(src, 0), n = cons.drain();
    if (r !== mailbox.OK || n !== 1) throw fail(tag + ": " + what + ": push returned " + r + ", drain " + n + " != 0/1");
  };
  Atomics.notify = function (ta, ix, n) { calls.push([ta.buffer, ix]); return realNotify.call(Atomics, ta, ix, n); };
  try {
    one("unarmed");
    if (calls.length !== 0) throw fail(tag + ": " + calls.length + " notifies before arming != 0");
    Atomics.store(h, L.ARMED, 1);
    one("armed");
    if (calls.length !== 1) throw fail(tag + ": ARMED (word " + L.ARMED + ") = 1, one push: " + calls.length + " notifies != 1");
    if (calls[0][0] !== sab || calls[0][1] !== L.TAIL) throw fail(tag + ": ARMED notify at index " + calls[0][1] + " (this SAB: " + (calls[0][0] === sab) + ") != TAIL " + L.TAIL);
  } finally {
    Atomics.notify = realNotify;
    Atomics.store(h, L.ARMED, 0);
  }
}

/**
 * HEADC by what it does: at FULL and after a full drain the copy is still the
 * old HEAD, CAP behind; the next push finds no free slot in it, re-reads HEAD
 * and stores it. FBN, in the same line, stays 0.
 */
function headcStep(tag, cap, h, prod, cons, src) {
  for (let k = 0; k < cap; k++) {
    const r = prod.push(src, 0);
    if (r !== mailbox.OK) throw fail(tag + ": fill push " + k + " returned " + r);
  }
  const r = prod.push(src, 0), n = cons.drain();
  if (r !== mailbox.FULL || n !== cap) throw fail(tag + ": push " + cap + " returned " + r + ", drain " + n + " != FULL/" + cap);
  const head = Atomics.load(h, L.HEAD), old = Atomics.load(h, L.HEADC);
  if (old !== head - cap) throw fail(tag + ": HEADC (word " + L.HEADC + ") = " + old + " after FULL and a drain != the old HEAD " + (head - cap));
  if (prod.push(src, 0) !== mailbox.OK) throw fail(tag + ": push after FULL and a drain not OK");
  const copy = Atomics.load(h, L.HEADC), fbn = Atomics.load(h, L.FBN);
  if (copy !== head) throw fail(tag + ": HEADC (word " + L.HEADC + ") = " + copy + " after the re-read != HEAD " + head);
  if (fbn !== 0) throw fail(tag + ": FBN (word " + L.FBN + ") = " + fbn + " != 0 after the HEAD re-read");
  if (cons.drain() !== 1) throw fail(tag + ": the record after the re-read was not delivered");
}

function conformance(cap, w, type) {
  const tag = "M3 conformance (" + cap + "," + w + "," + type + ")";
  const [pt, ct] = syncPair(true);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === 0) sab = m.sab; });
  const layout = { capacity: cap, words: w, type };
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared" });
  const offs = [];
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", onRecord: (v, off) => { offs.push(off); } });
  if (!cons.attached || sab === null) throw fail(tag + ": the lane never attached / the SAB was not tapped");
  const want = L.stride(cap, w, type);
  if (prod.byteLength !== want || cons.byteLength !== want || sab.byteLength !== want) {
    throw fail(tag + ": byteLength prod=" + prod.byteLength + " cons=" + cons.byteLength + " sab=" + sab.byteLength + " != stride " + want);
  }
  const h = L.hdr(sab);
  const cold = [[L.GEN, 1, "GEN"], [L.STATE, 0, "STATE"], [L.CAP, cap, "CAP"], [L.W, w, "W"],
    [L.TYPE, L.typeCode(type), "TYPE"], [L.SLOTS, 0, "SLOTS"], [L.SLOT_BYTES, 0, "SLOT_BYTES"],
    [L.FBN, 0, "FBN"], [L.HEAD, 0, "HEAD"], [L.TAIL, 0, "TAIL"], [L.HEADC, 0, "HEADC"], [L.POS_BITS, 3, "POS_BITS"], [L.ARMED, 0, "ARMED"]];
  for (const [ix, v, name] of cold) {
    const got = Atomics.load(h, ix);
    if (got !== v) throw fail(tag + ": " + name + " (word " + ix + ") = " + got + " != " + v);
  }
  const pv = type === "f64" ? new Float64Array(sab, L.PAYLOAD, cap * w) : new Int32Array(sab, L.PAYLOAD, cap * w);
  const src = type === "f64" ? new Float64Array(w) : new Int32Array(w);
  const stepAt = (pos, base) => {
    for (let k = 0; k < w; k++) src[k] = base + k;
    const r = prod.push(src, 0);
    if (r !== mailbox.OK) throw fail(tag + ": push at position " + pos + " returned " + r);
    const tail = Atomics.load(h, L.TAIL), head = Atomics.load(h, L.HEAD);
    if (tail !== pos + 1 || head !== pos) throw fail(tag + ": after a push at " + pos + " TAIL=" + tail + " HEAD=" + head + " != " + (pos + 1) + "/" + pos);
    const e = L.elemOf(pos, cap, w);
    for (let k = 0; k < w; k++) {
      if (pv[e + k] !== base + k) throw fail(tag + ": record at position " + pos + " not at element " + e + " (+" + k + ": " + pv[e + k] + " != " + (base + k) + ")");
    }
    const n = cons.drain(), hd = Atomics.load(h, L.HEAD);
    if (n !== 1 || hd !== pos + 1) throw fail(tag + ": drain delivered " + n + " HEAD=" + hd + " != 1/" + (pos + 1));
    if (offs[offs.length - 1] !== e) throw fail(tag + ": onRecord offset " + offs[offs.length - 1] + " != elemOf " + e);
  };
  stepAt(0, 1000);
  L.setPositions(h, 5);
  stepAt(5, 2000);
  armedStep(tag, sab, h, prod, cons, src);
  headcStep(tag, cap, h, prod, cons, src);
  prod.dispose();
  if (Atomics.load(h, L.STATE) !== 1) throw fail(tag + ": STATE " + Atomics.load(h, L.STATE) + " != 1 after producer dispose()");
  cons.dispose();
  return want;
}

/**
 * The same for a slab lane: the strides and words 67, 69 and 70, then one record with a
 * full slot and one shorter, read back through views this file places by the formula, and
 * the five arguments of onRecord.
 */
function slabConformance(cap, words, type, slotWords) {
  const tag = "M3 slab conformance (" + cap + "," + words + "," + type + "," + slotWords + ")";
  const [pt, ct] = syncPair(true);
  let sab = null, got = null;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === 0) sab = m.sab; });
  const layout = { capacity: cap, words, type, slotWords };
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared" });
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", onRecord: (...a) => { got = a; } });
  if (!cons.attached || sab === null) throw fail(tag + ": the lane never attached / the SAB was not tapped");
  const want = L.slabStride(cap, words, type, slotWords), at = L.slabAt(cap, words, type), w = words + 1;
  if (prod.byteLength !== want || cons.byteLength !== want || sab.byteLength !== want) {
    throw fail(tag + ": byteLength prod=" + prod.byteLength + " cons=" + cons.byteLength + " sab=" + sab.byteLength + " != stride " + want);
  }
  for (const [end, x] of [["producer", prod], ["consumer", cons]]) {
    if (x.words !== words || x.slotWords !== slotWords) throw fail(tag + ": the " + end + " reports words=" + x.words + " slotWords=" + x.slotWords);
  }
  const h = L.hdr(sab);
  for (const [ix, v, name] of [[L.GEN, 1, "GEN"], [L.STATE, 0, "STATE"], [L.CAP, cap, "CAP"], [L.W, w, "W"],
    [L.TYPE, L.typeCode(type), "TYPE"], [L.SLOTS, cap, "SLOTS"], [L.SLOT_BYTES, L.slotBytes(type, slotWords), "SLOT_BYTES"],
    [L.FBN, 0, "FBN"], [L.HEAD, 0, "HEAD"], [L.TAIL, 0, "TAIL"], [L.HEADC, 0, "HEADC"], [L.POS_BITS, 3, "POS_BITS"], [L.ARMED, 0, "ARMED"]]) {
    const is = Atomics.load(h, ix);
    if (is !== v) throw fail(tag + ": " + name + " (word " + ix + ") = " + is + " != " + v);
  }
  const A = type === "f64" ? Float64Array : Int32Array;
  const pv = new A(sab, L.PAYLOAD, cap * w), sv = new A(sab, at, cap * slotWords);
  const fixed = new A(words), src = new A(slotWords);
  const stepAt = (pos, base, len) => {
    for (let k = 0; k < words; k++) fixed[k] = base + k;
    for (let k = 0; k < slotWords; k++) src[k] = base + 500 + k;
    const r = prod.pushSlab(src, 0, len, fixed, 0);
    if (r !== mailbox.OK) throw fail(tag + ": pushSlab at position " + pos + " returned " + r);
    const tail = Atomics.load(h, L.TAIL), head = Atomics.load(h, L.HEAD);
    if (tail !== pos + 1 || head !== pos) throw fail(tag + ": after a push at " + pos + " TAIL=" + tail + " HEAD=" + head + " != " + (pos + 1) + "/" + pos);
    const e = L.elemOf(pos, cap, w), s = L.slotOf(pos, cap, slotWords);
    for (let k = 0; k < words; k++) {
      if (pv[e + k] !== base + k) throw fail(tag + ": word " + k + " of the record at " + pos + " not at element " + (e + k) + ": " + pv[e + k] + " != " + (base + k));
    }
    if (pv[e + words] !== len) throw fail(tag + ": the length of the record at " + pos + " not at element " + (e + words) + ": " + pv[e + words] + " != " + len);
    for (let k = 0; k < len; k++) {
      if (sv[s + k] !== src[k]) throw fail(tag + ": slot word " + k + " of the record at " + pos + " not at element " + (s + k) + ": " + sv[s + k] + " != " + src[k]);
    }
    got = null;
    const n = cons.drain(), hd = Atomics.load(h, L.HEAD);
    if (n !== 1 || hd !== pos + 1 || got === null) throw fail(tag + ": drain delivered " + n + " HEAD=" + hd + " != 1/" + (pos + 1));
    const [v, off, ln, m, mo] = got;
    if (v.buffer !== sab || v.byteOffset !== at || off !== s || ln !== len) {
      throw fail(tag + ": onRecord slot view at byte " + v.byteOffset + " (this SAB: " + (v.buffer === sab) + "), offset " + off + ", length " + ln + " != " + at + ", " + s + ", " + len);
    }
    if (m.buffer !== sab || m.byteOffset !== L.PAYLOAD || mo !== e) {
      throw fail(tag + ": onRecord record view at byte " + m.byteOffset + " (this SAB: " + (m.buffer === sab) + "), offset " + mo + " != " + L.PAYLOAD + ", " + e);
    }
  };
  stepAt(0, 1000, slotWords);
  L.setPositions(h, 5);
  stepAt(5, 2000, slotWords >> 1);
  stepAt(6, 3000, slotWords);
  prod.dispose();
  if (Atomics.load(h, L.STATE) !== 1) throw fail(tag + ": STATE " + Atomics.load(h, L.STATE) + " != 1 after producer dispose()");
  cons.dispose();
  return want;
}

export async function m3Tier() {
  if (!SAB_OK) throw fail("M3: no SharedArrayBuffer/Atomics (fail closed)");
  const strides = [conformance(1, 1, "i32"), conformance(8, 3, "i32"), conformance(32, 3, "f64"), conformance(64, 5, "f64")];
  log("    M3 conformance strides=" + strides.join("/"));
  if (strides.join("/") !== "640/640/1280/3072") throw fail("M3: strides " + strides.join("/") + " != 640/640/1280/3072");
  const slabs = [slabConformance(1, 0, "i32", 1), slabConformance(8, 1, "i32", 3), slabConformance(32, 3, "f64", 7), slabConformance(64, 5, "i32", 32)];
  log("    M3 slab conformance strides=" + slabs.join("/"));
  if (slabs.join("/") !== "896/896/3456/10368") throw fail("M3: slab strides " + slabs.join("/") + " != 896/896/3456/10368");

  for (const edge of EDGES) await l3Case(edge);

  // L3s: the same wrap on a slab lane (worker producer id 17), then noWrap: start 0
  // passes every clause but the wrap, so the gate's last word must be that one.
  for (const edge of EDGES) {
    const s = await l3sRun(edge), sw = l3sWhy(s);
    log("    M3 L3s slab wrap: " + l3sLine(s) + " why='" + sw + "'");
    if (sw !== "") throw fail("M3 L3s " + edge.name + ": " + sw);
    const c = await l3sRun({ ...edge, start: 0 }), cw = l3sWhy(c);
    const want = "TAIL " + L3S.ROUNDS * L3S.CAP + (edge.old ? " never went negative" : " never wrapped at 2^30");
    log("    M3 L3s control noWrap: " + l3sLine(c) + " why='" + cw + "'");
    if (cw !== want) throw fail("M3 L3s control noWrap " + edge.name + ": why '" + cw + "' != '" + want + "'" + (cw === "" ? " (decorative)" : ""));
  }
}

/** L3 at one edge: worker producer id 5; main is the consumer and owns the start state. */
async function l3Case(edge) {
  const { ID, CAP, W, TYPE, ROUNDS } = L3, tag = "M3 L3 " + edge.name;
  const run = spawnEntry("L3");
  const { worker, transport: t, ctl } = run;
  if (edge.old) L.oldRange(t);
  try {
    let sab = null;
    t.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });   // the tap
    const C = consumerState(SEED ^ SALT.L3_KEY, W, TYPE);
    C.lane = mailbox(t, { capacity: CAP, words: W, type: TYPE }, { role: "consumer", mode: "shared", id: ID, onRecord: C.onRecord });
    await waitUntil(run, () => C.lane.attached && sab !== null && Atomics.load(ctl, CTL.W_STAGE) >= 1, tag + " attach");
    const h = L.hdr(sab);
    seedEdge(h, edge, tag);                // both sides idle: the worker waits on M_STAGE
    signal(ctl, CTL.M_STAGE, 1);
    for (let r = 1; r <= ROUNDS; r++) {
      await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) >= 1 + r, tag + " round " + r);
      const n = drainOne(C);
      if (n !== CAP) throw fail(tag + " round " + r + ": drained " + n + " != " + CAP, r);
      signal(ctl, CTL.M_STAGE, 1 + r);
    }
    await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) === W_DONE, tag + " done");
    const acc = Atomics.load(ctl, CTL.ACCEPTED), full = Atomics.load(ctl, CTL.FULL);
    const tail = Atomics.load(h, L.TAIL), head = Atomics.load(h, L.HEAD), endPos = L.step(edge.start, ROUNDS * CAP, edge.old);
    log("    M3 L3 wrap: start=" + edge.start + " accepted=" + acc + " FULL=" + full + " delivered=" + C.delivered +
      " mismatches=" + C.mismatches + " TAIL=" + tail + " HEAD=" + head);
    if (!oracleOk(acc, C.delivered, C.mismatches)) throw fail(tag + ": oracle accepted=" + acc + " delivered=" + C.delivered + " mismatches=" + C.mismatches);
    if (C.delivered !== ROUNDS * CAP) throw fail(tag + ": delivered " + C.delivered + " != " + ROUNDS * CAP);
    if (full !== ROUNDS) throw fail(tag + ": FULL " + full + " != " + ROUNDS);
    if (tail !== endPos || head !== endPos) throw fail(tag + ": TAIL=" + tail + " HEAD=" + head + " != " + endPos);
    const why = wrapWhy(tail, edge);
    if (why !== "") throw fail(tag + ": " + why);
    C.lane.dispose();
  } finally {
    await worker.terminate();
  }
}

/**
 * L3s, one run: a fresh mb-entry worker producer (lane "L3S"), main the consumer
 * at HEAD = TAIL = edge.start. TAIL / HEAD are read after the last drain while the
 * worker waits; __lwMb sizes after both ends are disposed.
 */
async function l3sRun(edge) {
  const { ID, CAP, WORDS, SLOT_WORDS, TYPE, ROUNDS } = L3S;
  const run = spawnEntry("L3S");
  const { worker, transport: t, ctl } = run;
  if (edge.old) L.oldRange(t);
  try {
    let sab = null;
    t.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });   // the tap
    const C = slabConsumerState(SEED ^ SALT.L3S_KEY, WORDS, SLOT_WORDS, TYPE);
    C.lane = mailbox(t, { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS },
      { role: "consumer", mode: "shared", id: ID, onRecord: C.onRecord });
    await waitUntil(run, () => C.lane.attached && sab !== null && Atomics.load(ctl, CTL.W_STAGE) >= 1, "M3 L3s attach");
    const h = L.hdr(sab);
    seedEdge(h, edge, "M3 L3s");           // both sides idle: the worker waits on M_STAGE
    signal(ctl, CTL.M_STAGE, 1);
    let tail = 0, head = 0;
    for (let r = 1; r <= ROUNDS; r++) {
      await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) >= 1 + r, "M3 L3s round " + r);
      drainOne(C);
      if (r === ROUNDS) { tail = Atomics.load(h, L.TAIL); head = Atomics.load(h, L.HEAD); }
      signal(ctl, CTL.M_STAGE, 1 + r);
    }
    await waitUntil(run, () => Atomics.load(ctl, CTL.W_STAGE) === W_DONE, "M3 L3s done");
    C.lane.dispose();
    return { start: edge.start, old: edge.old, accepted: Atomics.load(ctl, CTL.ACCEPTED), full: Atomics.load(ctl, CTL.FULL),
      other: Atomics.load(ctl, CTL.ACCEPTED + 1), wSize: Atomics.load(ctl, CTL.FULL + 1),
      mSize: t.__lwMb.producer.size + t.__lwMb.consumer.size,
      delivered: C.delivered, mismatches: C.mismatches, badFixed: C.badFixed, badLen: C.badLen, badSlot: C.badSlot,
      tail, head };
  } finally {
    await worker.terminate();
  }
}

const l3sLine = (o) => "start=" + o.start + " accepted=" + o.accepted + " FULL=" + o.full + " other=" + o.other +
  " delivered=" + o.delivered + " mismatches=" + o.mismatches + " TAIL=" + o.tail + " HEAD=" + o.head +
  " __lwMb=" + o.wSize + "+" + o.mSize;

/** "" or the first L3s clause that fails. */
export function l3sWhy(o) {
  const { CAP, ROUNDS } = L3S, n = ROUNDS * CAP, end = L.step(o.start, n, o.old), wrap = wrapWhy(o.tail, o);
  if (o.other !== 0) return "pushSlab returned a code other than OK / FULL " + o.other + " times";
  if (!oracleOk(o.accepted, o.delivered, o.mismatches)) {
    return "oracle accepted=" + o.accepted + " delivered=" + o.delivered + " mismatches=" + o.mismatches +
      " (fixed " + o.badFixed + ", length " + o.badLen + ", payload " + o.badSlot + ")";
  }
  if (o.delivered !== n) return "delivered " + o.delivered + " != " + n;
  if (o.full !== ROUNDS) return "FULL " + o.full + " != " + ROUNDS;
  if (o.tail !== end || o.head !== end) return "TAIL=" + o.tail + " HEAD=" + o.head + " != " + end;
  if (wrap !== "") return wrap;
  if (o.wSize + o.mSize !== 0) return "__lwMb holds " + o.wSize + " ids on the worker, " + o.mSize + " on main after dispose()";
  return "";
}

// ---------------------------------------------------------------------------
// L4 / C3 / C3c schedules over any mailbox factory (live, spliced, or twin text).
// ---------------------------------------------------------------------------
const L4 = Object.freeze({ CAP: 16, W: 2, TYPE: "i32", OPS: 100000, CYCLES: 512 });

function l4Lane(mb) {
  const [pt, ct] = syncPair(true);
  const layout = { capacity: L4.CAP, words: L4.W, type: L4.TYPE };
  const P = producerState(mb(pt, layout, { role: "producer", mode: "shared" }), SEED ^ SALT.L4_KEY, L4.W, L4.TYPE);
  const C = consumerState(SEED ^ SALT.L4_KEY, L4.W, L4.TYPE);
  C.lane = mb(ct, layout, { role: "consumer", mode: "shared", onRecord: C.onRecord });
  if (!C.lane.attached) throw fail("L4: the lane never attached");
  return { P, C, pt, ct };
}

/** L4 prologue: CAP + 1 pushes into an undrained lane, then one drain. */
function l4Prologue(P, C) {
  for (let k = 0; k <= L4.CAP; k++) pushOne(P);
  drainOne(C);
  return { accepted: P.accepted, full: P.full, attempted: P.pushes, delivered: C.delivered, mismatches: C.mismatches };
}

/** C3 / C3c / L3 single-thread at one edge: `rounds` x (CAP + 1 pushes, drain). */
function wrapRounds(mb, rounds, edge) {
  const { ID, CAP, W, TYPE } = L3;
  const [pt, ct] = syncPair(true);
  if (edge.old) L.oldRange(ct);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === ID) sab = m.sab; });
  const layout = { capacity: CAP, words: W, type: TYPE };
  const P = producerState(mb(pt, layout, { role: "producer", mode: "shared", id: ID }), SEED ^ SALT.L3_KEY, W, TYPE);
  const C = consumerState(SEED ^ SALT.L3_KEY, W, TYPE);
  C.lane = mb(ct, layout, { role: "consumer", mode: "shared", id: ID, onRecord: C.onRecord });
  if (!C.lane.attached || sab === null) throw fail("C3 / C3c: the lane never attached");
  const h = L.hdr(sab);
  seedEdge(h, edge, "C3 / C3c");
  for (let r = 0; r < rounds; r++) {
    for (let k = 0; k <= CAP; k++) pushOne(P);
    drainOne(C);
  }
  const out = { accepted: P.accepted, full: P.full, attempted: P.pushes, delivered: C.delivered,
    mismatches: C.mismatches, tail: Atomics.load(h, L.TAIL), head: Atomics.load(h, L.HEAD) };
  P.lane.dispose(); C.lane.dispose();
  return out;
}

// ---------------------------------------------------------------------------
// M4 -- L4 slow consumer, single thread.
// ---------------------------------------------------------------------------
// Track at creation, untrack after dispose() (the MP convention): size() 0
// proves every lane was released, the WeakRefs prove every lane was collected.
// With `pin`, the producer is kept alive and never released (the control).
function retentionCycle(tracker, refs, i, pin) {
  const [pt, ct] = syncPair(true);
  const layout = { capacity: L4.CAP, words: L4.W, type: L4.TYPE };
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared", id: 7 });
  let sum = 0;
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", id: 7, onRecord: (v, off) => { sum += v[off]; } });
  const recs = [prod, cons, pt, ct].map((o) => { refs.push(new WeakRef(o)); return tracker.track(o, NOOP_CLEANUP, "mb-lane"); });
  const src = new Int32Array(L4.W);
  src[0] = i;
  if (prod.push(src, 0) !== mailbox.OK) throw fail("M4 retention cycle " + i + ": push not OK");
  if (cons.drain() !== 1 || sum !== i) throw fail("M4 retention cycle " + i + ": drain did not deliver the record");
  prod.dispose(); cons.dispose();
  const sizes = pt.__lwMb.producer.size + pt.__lwMb.consumer.size + ct.__lwMb.producer.size + ct.__lwMb.consumer.size;
  if (sizes !== 0) throw fail("M4 retention cycle " + i + ": __lwMb Sets hold " + sizes + " ids after dispose()");
  for (let k = pin ? 1 : 0; k < 4; k++) tracker.untrack(recs[k]);
  if (pin) pin.push(prod);
}

/** The same for a slab lane, its SAB included. With `pin`, the producer is kept alive. */
function slabRetentionCycle(tracker, refs, i, pin) {
  const [pt, ct] = syncPair(true);
  const layout = { capacity: L4.CAP, words: 1, type: L4.TYPE, slotWords: 3 };
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared", id: 7 });
  let sum = 0, sab = null;
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", id: 7, onRecord: (v, off, len, m, at) => {
    sab = v.buffer;
    sum += m[at] + v[off + len - 1];
  } });
  const src = new Int32Array([0, 0, 1]), fixed = new Int32Array([i]);
  if (prod.pushSlab(src, 0, 3, fixed, 0) !== mailbox.OK) throw fail("M4 slab retention cycle " + i + ": push not OK");
  if (cons.drain() !== 1 || sum !== i + 1 || !(sab instanceof SharedArrayBuffer)) throw fail("M4 slab retention cycle " + i + ": drain did not deliver the record");
  const recs = [prod, cons, pt, ct, sab].map((o) => { refs.push(new WeakRef(o)); return tracker.track(o, NOOP_CLEANUP, "mb-slab-lane"); });
  prod.dispose(); cons.dispose();
  const sizes = pt.__lwMb.producer.size + pt.__lwMb.consumer.size + ct.__lwMb.producer.size + ct.__lwMb.consumer.size;
  if (sizes !== 0) throw fail("M4 slab retention cycle " + i + ": __lwMb Sets hold " + sizes + " ids after dispose()");
  for (let k = pin ? 1 : 0; k < recs.length; k++) tracker.untrack(recs[k]);
  if (pin) pin.push(prod);
}

/** 512 slab cycles collect to 0; one pinned producer must not. */
async function slabRetention() {
  const { tracker, leaks, warns } = makeTracker(), refs = [];
  for (let i = 0; i < L4.CYCLES; i++) slabRetentionCycle(tracker, refs, i, null);
  await settleAll();
  const alive = refs.filter((w) => w.deref() !== undefined).length, size = tracker.size(), findings = tracker.audit();
  const ctrl = makeTracker(), pin = [], pinRefs = [];
  slabRetentionCycle(ctrl.tracker, pinRefs, -1, pin);
  await settleAll();
  const pinned = ctrl.tracker.size(), pinAlive = pinRefs.filter((w) => w.deref() !== undefined).length;
  pin.length = 0;
  log("    M4 slab retention: cycles=" + L4.CYCLES + " tracked=" + refs.length + " alive=" + alive + " size=" + size +
    " findings=" + findings.length + " leaks=" + leaks.length + " warnings=" + warns.length + " | pinned control size=" + pinned + " alive=" + pinAlive);
  if (alive !== 0 || size !== 0) throw fail("M4 slab retention: " + alive + " of " + refs.length + " tracked objects survived gc, tracker.size() " + size);
  if (findings.length + leaks.length + warns.length !== 0) {
    throw fail("M4 slab retention: " + findings.length + " findings, leaks: " + leaks.join(", ") + ", warnings: " + warns.join(", "));
  }
  if (pinned < 1 || pinAlive < 1) throw fail("M4 slab retention control: pinned size=" + pinned + " alive=" + pinAlive + " -- the retention gate cannot fail (decorative)");
}

export async function m4Tier() {
  if (!SAB_OK) throw fail("M4: no SharedArrayBuffer/Atomics (fail closed)");
  const { P, C } = l4Lane(mailbox);
  const pro = l4Prologue(P, C);
  log("    M4 prologue: OK=" + pro.accepted + " FULL=" + pro.full + " delivered=" + pro.delivered + " mismatches=" + pro.mismatches);
  if (pro.accepted !== L4.CAP || pro.full !== 1 || pro.delivered !== L4.CAP || pro.mismatches !== 0) {
    throw fail("M4 prologue: " + pro.accepted + " OK + " + pro.full + " FULL, delivered " + pro.delivered + " (want " + L4.CAP + " + 1, " + L4.CAP + ")");
  }

  const op = xorshift32(SEED ^ SALT.L4_OP);
  for (let i = 0; i < L4.OPS; i++) {
    if (op() < 0.9) pushOne(P); else drainOne(C);
  }
  drainOne(C);
  P.lane.dispose();
  const r = P.lane.push(P.stage, 0);
  const retired = r === mailbox.RETIRED ? 1 : 0;
  log("    M4 L4: ops=" + L4.OPS + " pushes=" + P.pushes + " OK=" + P.accepted + " FULL=" + P.full +
    " drains=" + C.drains + " delivered=" + C.delivered + " mismatches=" + C.mismatches + " RETIRED=" + retired);
  if (!fullAcctOk(P.accepted, P.full, P.pushes, C.delivered)) {
    throw fail("M4: FULL accounting OK=" + P.accepted + " + FULL=" + P.full + " vs pushes=" + P.pushes + ", delivered=" + C.delivered);
  }
  if (!oracleOk(P.accepted, C.delivered, C.mismatches)) throw fail("M4: oracle accepted=" + P.accepted + " delivered=" + C.delivered + " mismatches=" + C.mismatches);
  if (!floorOk([P.pushes, C.drains], [P.accepted, P.full, retired])) {
    throw fail("M4: coverage floor pushes=" + P.pushes + " drains=" + C.drains + " OK=" + P.accepted + " FULL=" + P.full + " RETIRED=" + retired);
  }
  if (retired !== 1) throw fail("M4: push after dispose() returned " + r + " != RETIRED (" + mailbox.RETIRED + ")");
  C.lane.dispose();

  // Pin: no slots option (Q-S1 a). A slab lane has CAP slots, so `slots` is an
  // unknown layout key, with and without `slotWords`.
  for (const more of [{}, { slotWords: 4 }]) {
    let msg = "";
    try {
      mailbox(syncPair(true)[0], { capacity: L4.CAP, words: L4.W, type: L4.TYPE, slots: 4, ...more }, { role: "producer", mode: "shared" });
    } catch (e) { msg = String(e && e.message); }
    if (!msg.includes("layout has unknown key 'slots'")) throw fail("M4 no slots option (Q-S1 a): got '" + msg + "'");
  }

  // Retention: 512 create / push / drain / dispose cycles collect to 0.
  const { tracker, leaks, warns } = makeTracker();
  const refs = [];
  for (let i = 0; i < L4.CYCLES; i++) retentionCycle(tracker, refs, i, null);
  await settleAll();
  const alive = refs.filter((w) => w.deref() !== undefined).length;
  const size = tracker.size();
  const findings = tracker.audit();
  // Pinned-lane control: one producer kept alive MUST stay tracked.
  const ctrl = makeTracker();
  const pin = [], pinRefs = [];
  retentionCycle(ctrl.tracker, pinRefs, -1, pin);
  await settleAll();
  const pinned = ctrl.tracker.size();
  const pinAlive = pinRefs.filter((w) => w.deref() !== undefined).length;
  pin.length = 0;
  log("    M4 retention: cycles=" + L4.CYCLES + " tracked=" + refs.length + " alive=" + alive + " size=" + size +
    " findings=" + findings.length + " leaks=" + leaks.length + " warnings=" + warns.length + " | pinned control size=" + pinned + " alive=" + pinAlive);
  if (alive !== 0) throw fail("M4 retention: " + alive + " of " + refs.length + " tracked objects survived gc");
  if (size !== 0) throw fail("M4 retention: tracker.size() " + size + " != 0 after " + L4.CYCLES + " cycles");
  if (findings.length !== 0) throw fail("M4 retention: " + findings.length + " leak findings");
  if (leaks.length !== 0) throw fail("M4 retention: leaks: " + leaks.join(", "));
  if (warns.length !== 0) throw fail("M4 retention: tracker warnings: " + warns.join(", "));
  if (pinned < 1 || pinAlive < 1) throw fail("M4 retention control: pinned size=" + pinned + " alive=" + pinAlive + " -- the retention gate cannot fail (decorative)");
  await slabRetention();

  // L4s: the slab lane's slow consumer, bad lengths among the pushes.
  const s = l4sRun(mailbox), why = l4sWhy(s);
  log("    M4 L4s: " + l4sLine(s) + " why='" + why + "'");
  if (why !== "") throw fail("M4 L4s: " + why);
}

// ---------------------------------------------------------------------------
// L4s -- L4 on a slab lane, over any mailbox factory (live or spliced).
// ---------------------------------------------------------------------------
const L4S = Object.freeze({ CAP: 8, WORDS: 1, SLOT_WORDS: 4, TYPE: "i32", OPS: 100000 });

/**
 * One thread, OPS ops: 0.80 pushSlab of the staged record (its length 0 ..
 * SLOT_WORDS), 0.05 the same record with a length SLOT_WORDS + 1 .. + 3 (must be
 * SLOT_TOO_SMALL and stay staged), 0.15 drain; then one last drain.
 */
function l4sRun(mb) {
  const { CAP, WORDS, SLOT_WORDS, TYPE, OPS } = L4S;
  const [pt, ct] = syncPair(true);
  const layout = { capacity: CAP, words: WORDS, type: TYPE, slotWords: SLOT_WORDS };
  const P = slabProducerState(mb(pt, layout, { role: "producer", mode: "shared" }), SEED ^ SALT.L4S_KEY, WORDS, SLOT_WORDS, TYPE);
  const C = slabConsumerState(SEED ^ SALT.L4S_KEY, WORDS, SLOT_WORDS, TYPE);
  C.lane = mb(ct, layout, { role: "consumer", mode: "shared", onRecord: C.onRecord });
  if (!C.lane.attached) throw fail("L4s: the lane never attached");
  const op = xorshift32(SEED ^ SALT.L4S_OP);
  let goodTries = 0, badTries = 0;
  for (let i = 0; i < OPS; i++) {
    const x = op();
    if (x < 0.80) { goodTries++; pushSlabOne(P); }
    else if (x < 0.85) { badTries++; pushSlabOne(P, SLOT_WORDS + 1 + ((op() * 3) | 0)); }
    else drainOne(C);
  }
  drainOne(C);
  P.lane.dispose(); C.lane.dispose();
  return { pushes: P.pushes, goodTries, badTries, accepted: P.accepted, full: P.full, exhausted: P.exhausted,
    tooSmall: P.tooSmall, other: P.other, lastOther: P.lastOther, delivered: C.delivered, drains: C.drains,
    mismatches: C.mismatches, badFixed: C.badFixed, badLen: C.badLen, badSlot: C.badSlot };
}

const l4sLine = (o) => "ops=" + L4S.OPS + " pushes=" + o.pushes + " (good " + o.goodTries + ", bad " + o.badTries + ") OK=" + o.accepted +
  " FULL=" + o.full + " SLAB_EXHAUSTED=" + o.exhausted + " SLOT_TOO_SMALL=" + o.tooSmall + " other=" + o.other +
  " drains=" + o.drains + " delivered=" + o.delivered + " mismatches=" + o.mismatches;

/** "" or the first L4s clause that fails (PLAN-A order: the controls name their clause). */
export function l4sWhy(o) {
  if (o.exhausted !== 0) return "SLAB_EXHAUSTED returned " + o.exhausted + " times";
  if (o.tooSmall === 0) return "SLOT_TOO_SMALL 0 times";
  if (o.tooSmall !== o.badTries) return "SLOT_TOO_SMALL " + o.tooSmall + " times != " + o.badTries + " bad lengths";
  if (o.other !== 0) return "another code (last " + o.lastOther + ") returned " + o.other + " times";
  if (!fullAcctOk(o.accepted, o.full, o.pushes - o.tooSmall, o.delivered)) {
    return "FULL accounting OK=" + o.accepted + " + FULL=" + o.full + " vs pushes=" + o.pushes + " - SLOT_TOO_SMALL=" + o.tooSmall +
      ", delivered=" + o.delivered;
  }
  if (o.mismatches !== 0) return "mismatches " + o.mismatches + " (fixed " + o.badFixed + ", length " + o.badLen + ", payload " + o.badSlot + ")";
  if (!floorOk([o.goodTries, o.badTries, o.drains], [o.accepted, o.full, o.tooSmall])) {
    return "coverage floor good=" + o.goodTries + " bad=" + o.badTries + " drains=" + o.drains + " (>= 1000) OK=" + o.accepted +
      " FULL=" + o.full + " SLOT_TOO_SMALL=" + o.tooSmall + " (>= 1)";
  }
  return "";
}

// ---------------------------------------------------------------------------
// MC -- SPLICE controls on the live Worker.js text, each with its twin.
// ---------------------------------------------------------------------------
function mutate(text, anchor, to, id) {
  const m = splice(text, anchor, to);      // 0 or 2+ occurrences: "source drifted"
  if (m === text) throw fail("MC " + id + ": the mutant equals the live text (decorative)");
  return m;
}

/** C3 / C3c, at each edge: one wrapped round on the mutant MUST fail oracleOk; the twin runs L3's rounds clean. */
function wrapControl(id, mutant, twin) {
  for (const edge of EDGES) {
    const m = wrapRounds(mutant, 1, edge), t = wrapRounds(twin, L3.ROUNDS, edge), tag = "MC " + id + " " + edge.name;
    log("    " + tag + " mutant: accepted=" + m.accepted + " FULL=" + m.full + " delivered=" + m.delivered + " mismatches=" + m.mismatches +
      " TAIL=" + m.tail + " HEAD=" + m.head + " | twin: accepted=" + t.accepted + " FULL=" + t.full +
      " delivered=" + t.delivered + " mismatches=" + t.mismatches + " TAIL=" + t.tail + " HEAD=" + t.head);
    if (oracleOk(m.accepted, m.delivered, m.mismatches)) throw fail(tag + ": the mutant passed oracleOk (decorative)");
    const end = L.step(edge.start, L3.ROUNDS * L3.CAP, edge.old);
    if (!oracleOk(t.accepted, t.delivered, t.mismatches) || t.delivered !== L3.ROUNDS * L3.CAP || t.full !== L3.ROUNDS ||
        t.tail !== end || t.head !== end) {
      throw fail(tag + " twin: accepted=" + t.accepted + " delivered=" + t.delivered + " FULL=" + t.full + " TAIL=" + t.tail + " (want " + (L3.ROUNDS * L3.CAP) + "/" + L3.ROUNDS + "/" + end + ")");
    }
  }
}

export async function mcTier() {
  if (!SAB_OK) throw fail("MC: no SharedArrayBuffer/Atomics (fail closed)");
  const text = readFileSync(WORKER_JS, "utf8");
  const c3Text = mutate(text, A_WRAP, "(t < h + cap ? 0 : cap)", "C3");
  if (!c3Text.includes("var h = Atomics.load(i32, 0), d = (t < h + cap ? 0 : cap);")) throw fail("MC C3: the splice did not land in the HEAD re-read");
  const c3cText = mutate(text, A_CACHE, "if (((t - i32[34]) | 0) === cap) {", "C3c");
  const c4Text = mutate(text, A_FULL, ";", "C4");
  const twin = (await importText(text)).mailbox;
  const c3 = (await importText(c3Text)).mailbox;
  const c3c = (await importText(c3cText)).mailbox;
  const c4 = (await importText(c4Text)).mailbox;

  // C3: the distance to the re-read HEAD made a plain `<`. Push 4 wraps TAIL, to
  // -2^31 or to 0. Push 1 re-reads HEAD (the copy is still 0). Up to push 8 there
  // is room: at 2^31 by the copy, at 2^30 pushes 5 to 8 re-read HEAD, since the
  // copy's distance is not masked. Push 9 must be FULL, the mutant accepts it.
  wrapControl("C3", c3, twin);

  // C3c: the check against the HEAD copy made a signed `=== cap`. At either
  // start the copy is still 0, so no push of the round matches CAP, HEAD is never
  // re-read and push 9 overwrites an unread record.
  wrapControl("C3c", c3c, twin);

  // C4: the FULL return removed, then the L4 prologue.
  const mk = l4Lane(c4), tk = l4Lane(twin);
  const m4 = l4Prologue(mk.P, mk.C), t4 = l4Prologue(tk.P, tk.C);
  mk.P.lane.dispose(); mk.C.lane.dispose(); tk.P.lane.dispose(); tk.C.lane.dispose();
  log("    MC C4 mutant: (accepted, FULL, attempted, delivered)=(" + m4.accepted + "," + m4.full + "," + m4.attempted + "," + m4.delivered +
    ") | twin: (" + t4.accepted + "," + t4.full + "," + t4.attempted + "," + t4.delivered + ")");
  if (fullAcctOk(m4.accepted, m4.full, m4.attempted, m4.delivered)) throw fail("MC C4: the FULL-removed mutant passed fullAcctOk (decorative)");
  if (floorOk([], [m4.full])) throw fail("MC C4: the FULL-removed mutant passed the FULL floor (decorative)");
  if (!fullAcctOk(t4.accepted, t4.full, t4.attempted, t4.delivered) || !floorOk([], [t4.full]) ||
      t4.accepted !== L4.CAP || t4.full !== 1 || t4.delivered !== L4.CAP || t4.mismatches !== 0) {
    throw fail("MC C4 twin: (" + t4.accepted + "," + t4.full + "," + t4.attempted + "," + t4.delivered + ") != (16,1,17,16)");
  }

  // L4s controls, against the twin's own L4s run (the same op stream).
  // noLenSab: pushSlab's length check on the SAB path removed: a bad length is
  // accepted, so the gate must stop at its clause 2. full2: the FULL return made
  // SLAB_EXHAUSTED (2), nothing else changes, so clause 1 must count exactly the
  // twin's FULLs.
  const noLen = (await importText(mutate(text, A_LEN_SAB, "        var at", "noLenSab"))).mailbox;
  const full2 = (await importText(mutate(text, A_GAP, "if (gap >= cap) return 2;", "full2"))).mailbox;
  const ts = l4sRun(twin), tw = l4sWhy(ts);
  if (tw !== "") throw fail("MC L4s twin: " + tw);
  const sControl = (id, mb, want) => {
    let why;
    try { why = l4sWhy(l4sRun(mb)); } catch (e) { why = "threw: " + (e && e.message); }
    log("    MC L4s " + id + " mutant: why='" + why + "' | twin: why='' FULL=" + ts.full + " SLOT_TOO_SMALL=" + ts.tooSmall + " OK=" + ts.accepted);
    if (why !== want) throw fail("MC L4s " + id + ": why '" + why + "' != '" + want + "'" + (why === "" ? " (decorative)" : ""));
  };
  sControl("noLenSab", noLen, "SLOT_TOO_SMALL 0 times");
  sControl("full2", full2, "SLAB_EXHAUSTED returned " + ts.full + " times");
}
