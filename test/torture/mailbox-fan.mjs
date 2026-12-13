// test/torture/mailbox-fan.mjs -- the mailbox fan-in / fan-out tier and the two
// MODEL controls (decisions/0003 T-01, L2, C1-s, C2-s). Registered by
// test/torture.mjs after M8 and before MC:
//
//   M2  L2: main + 4 real workers, 8 SPSC lanes on 8 SABs: 4 workers produce to
//       main (ids 41 to 44), main produces to 4 workers (45 to 48), 16,000
//       records per lane. Nothing is drained until all 8 rings are full. Every
//       drain() is judged at once against the lane's own generator.
//       Then, in process: the cross-wire control (each producer draws the other
//       lane's records), C1-s (two writers on one lane) and C2-s (a writer that
//       stores TAIL before the payload), each with its twin.
//
// What this tier cannot see:
//   - two lanes in one SAB, or false sharing: the engine places one lane per SAB;
//   - push()'s own publish order: the C2-s writer is a model. The unit test "push
//     order: copy before TAIL store" covers push();
//   - the id filter between lanes of one direction on one transport: M1 has two,
//     here each transport carries one lane each way;
//   - overlap after the prologue. Checked is only that after all 4 workers said
//     their ring is full, one more push to each of main's 4 rings is FULL; main,
//     the only consumer of the workers' rings, has not drained by then;
//   - a capacity or record width shared between lanes: every L2 lane is CAP 16, W 3.
//
// A predicate returns a reason, "" = OK. A control must fail its predicate with
// its own exact reason; one that passes is decorative and FAILs the tier.

import { Worker as NodeWorker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { mailbox } from "../../Worker.js";
import { syncPair, xorshift32, nodeThreadTransport } from "./harness.mjs";
import { oracleOk, floorOk } from "./mailbox.mjs";
import * as L from "./mb-layout.mjs";
import {
  CTL, CTL_WORDS, SALT, L2, l2Key, makeGen, sameRecord, consumerState, drainOne, pushOne, until,
  l2Tx, l2Rx, l2Why, l2Take, l2Fill, l2Pass, l2Halves, stallGuard,
} from "./mb-entry.mjs";

const MB_ENTRY = fileURLToPath(import.meta.resolve("./mb-entry.mjs"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const immediate = () => new Promise((r) => setImmediate(r));

// Written here, not derived from L2: a lane or a worker missing there must show.
const ISOLATES = 5;
const IDS = [41, 42, 43, 44, 45, 46, 47, 48];
const CONTROLS = 16;

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

/** "" when a control failed with exactly the reason it must fail with. */
function controlWhy(got, want) {
  return got === want ? "" : got === "" ? "passed its predicate (decorative)" : "failed with '" + got + "', not '" + want + "'";
}

function must(what, got, want) {
  if (got !== want) throw fail("M2 " + what + ": '" + got + "' != '" + want + "'");
}

/** The lane ids a transport still holds; a transport no lane ever used is an error. */
function idsOn(port) {
  if (!port.__lwMb) throw fail("M2: a transport has no lane registry");
  return port.__lwMb.producer.size + port.__lwMb.consumer.size;
}
const idsHeld = (ports) => ports.reduce((n, p) => n + idsOn(p), 0);

// ---------------------------------------------------------------------------
// The judges, over the 16 halves (two per lane) the 5 threads report.
// ---------------------------------------------------------------------------
function fanWhy(halves) {
  const threads = new Set(halves.map((h) => h.thread)).size;
  if (threads !== ISOLATES) return threads + " isolates, not " + ISOLATES;
  for (const h of halves) if (!IDS.includes(h.id)) return "lane " + h.id + " is not one of " + IDS.join();
  for (const id of IDS) {
    const [tx, rx] = ["tx", "rx"].map((side) => halves.filter((h) => h.id === id && h.side === side));
    if (tx.length !== 1 || rx.length !== 1) return "lane " + id + ": " + tx.length + " producer and " + rx.length + " consumer tallies, not 1 and 1";
    if (tx[0].thread === rx[0].thread) return "lane " + id + ": both ends on one thread";
  }
  return "";
}

function laneWhy(tx, rx) {
  if (rx.first !== L2.CAP) return "first drain " + rx.first + " != " + L2.CAP;
  if (!oracleOk(tx.accepted, rx.delivered, rx.mismatches) || rx.delivered !== L2.N) {
    return "oracle accepted=" + tx.accepted + " delivered=" + rx.delivered + " mismatches=" + rx.mismatches + " (want " + L2.N + ")";
  }
  return floorOk([tx.pushes, rx.drains], [tx.accepted, tx.full]) ? ""
    : "coverage floor pushes=" + tx.pushes + " drains=" + rx.drains + " (>= 1000) OK=" + tx.accepted + " FULL=" + tx.full + " (>= 1)";
}

const halfOf = (halves, id, side) => halves.find((h) => h.id === id && h.side === side);

function judge(halves) {
  const fan = fanWhy(halves);
  if (fan !== "") return fan;
  for (const id of IDS) {
    const why = laneWhy(halfOf(halves, id, "tx"), halfOf(halves, id, "rx"));
    if (why !== "") return "lane " + id + ": " + why;
  }
  return "";
}

// ---------------------------------------------------------------------------
// L2, the real run.
// ---------------------------------------------------------------------------
/** Worker w and main's two lane ends to it. */
function spawn(w) {
  const ctlSab = new SharedArrayBuffer(CTL_WORDS * 4);
  const worker = new NodeWorker(MB_ENTRY, { workerData: { mode: "run", lane: "L2", w, seed: SEED, ctl: ctlSab } });
  const run = { worker, transport: nodeThreadTransport(worker), ctl: new Int32Array(ctlSab),
    P: null, C: null, rows: null, err: null, exitCode: null };
  worker.on("error", (e) => { run.err = e; });
  worker.on("exit", (code) => { run.exitCode = code; });
  run.transport.on("t:rows", (d) => { run.rows = d; });
  return run;
}

/** Returns the halves of all 5 threads. When it returns or throws, every worker it started has exited and every lane is disposed. */
async function fanRun() {
  const runs = [];
  const check = (what) => {
    runs.forEach((r, w) => {
      if (r.err) throw fail(what + ": worker " + w + " error: " + r.err.message);
      if (r.exitCode !== null) throw fail(what + ": worker " + w + " exited early");
    });
  };
  const stageAt = (r, n) => Atomics.load(r.ctl, CTL.W_STAGE) >= n;
  const tell = (r, n) => { Atomics.store(r.ctl, CTL.M_STAGE, n); Atomics.notify(r.ctl, CTL.M_STAGE); };
  let halves;
  try {
    for (let w = 0; w < L2.W2M.length; w++) runs.push(spawn(w));
    runs.forEach((r, w) => {
      const out = L2.M2W[w], inn = L2.W2M[w];
      r.P = l2Tx(r.transport, out, l2Key(SEED, out.id));
      r.C = l2Rx(r.transport, inn, l2Key(SEED, inn.id));
    });
    await until(() => runs.every((r) => r.P.lane.attached && r.C.lane.attached && stageAt(r, 1)), "M2 attach", check);

    // No side drains before all 8 rings are full. Once the 4 workers say theirs
    // are, main's 4 must still be: a worker that drained early would make room.
    // Main has not drained yet, and nobody else can empty the workers' rings.
    const tx = runs.map((r) => r.P), rx = runs.map((r) => r.C);
    for (const P of tx) l2Fill(P);
    await until(() => runs.every((r) => stageAt(r, 2)), "M2 prologue", check);
    for (const P of tx) must("lane " + P.lane.id + ", push with all 8 rings full", pushOne(P), mailbox.FULL);
    for (const r of runs) tell(r, 1);

    const op = xorshift32(SEED ^ SALT.L2_OP), stall = stallGuard("M2 mixed");
    const done = (j) => tell(runs[j], 2), finished = (j) => stageAt(runs[j], 3);
    let moved = 0, iter = 0;
    for (let n; (n = l2Pass(tx, rx, op, done, finished)) >= 0;) {
      moved += n;
      if ((++iter & 63) !== 0) continue;
      check("M2 mixed");
      stall(moved);
      await immediate();
    }
    for (const C of rx) l2Take(C, true);   // throws unless it delivers nothing
    await until(() => runs.every((r) => r.rows !== null), "M2 worker rows", check);
    halves = runs.flatMap((r) => [...l2Halves(r.P, r.C), ...r.rows.halves]);
    must("lane ids on main's transports before dispose()", idsHeld(runs.map((r) => r.transport)), 2 * runs.length);
  } catch (e) {
    e.seed = SEED;
    throw e;
  } finally {
    for (const r of runs) await r.worker.terminate();
    for (const r of runs) {
      if (r.P !== null) r.P.lane.dispose();
      if (r.C !== null) r.C.lane.dispose();
    }
  }
  const exits = runs.filter((r) => r.exitCode !== null).length, held = idsHeld(runs.map((r) => r.transport));
  log("    M2 workers=" + runs.length + " rows=" + runs.filter((r) => r.rows !== null).length + " exited=" + exits + " lane ids held=" + held);
  must("workers exited", exits, runs.length);
  must("lane ids after dispose()", held, 0);
  return halves;
}

// ---------------------------------------------------------------------------
// Cross-wire: lanes 41 and 43 in process. With `swap` each producer draws the
// other lane's records, so each consumer gets CAP good records of the wrong lane.
// ---------------------------------------------------------------------------
function crossWire(swap, ports) {
  const specs = [L2.W2M[0], L2.W2M[2]];
  return specs.map((spec, j) => {
    const [pt, ct] = syncPair(true), from = swap ? specs[1 - j] : spec;
    ports.push(pt, ct);
    const P = l2Tx(pt, spec, l2Key(SEED, from.id)), C = l2Rx(ct, spec, l2Key(SEED, spec.id));
    if (!P.lane.attached || !C.lane.attached) throw fail("M2 cross-wire: lane " + spec.id + " is not attached");
    l2Fill(P);
    drainOne(C);
    const out = { id: spec.id, why: l2Why(C, false), late: l2Why(C, true),
      counts: [P.accepted, P.full, C.delivered, C.mismatches].join("/") };
    P.lane.dispose(); C.lane.dispose();
    return out;
  });
}

// ---------------------------------------------------------------------------
// C1-s / C2-s: a real producer makes the offer, the test writes to its SAB by
// hand in a scripted order, and the real consumer drains.
// ---------------------------------------------------------------------------
const MODEL = Object.freeze({ CAP: 8, W: 3, TYPE: "i32" });
// L load TAIL, W write the record, S store TAIL; D is one drain().
const C1 = Object.freeze({ ID: 49, RACED: "1L 2L 1W 2W 1S 2S", SERIAL: "1L 1W 1S 2L 2W 2S" });
const C2 = Object.freeze({ ID: 50, RACED: "S D W", SERIAL: "W S D", RECORDS: 4, AT: 2, SENTINEL: 0x5e170000 });

function modelLane(id, onRecord, ports) {
  const { CAP, W, TYPE } = MODEL, layout = { capacity: CAP, words: W, type: TYPE }, [pt, ct] = syncPair(true);
  ports.push(pt, ct);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { if (m && m.id === id) sab = m.sab; });   // the tap
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared", id });
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", id, onRecord });
  if (!prod.attached || !cons.attached) throw fail("M2 model lane " + id + " is not attached");
  if (sab === null) throw fail("M2 model lane " + id + ": the SAB was not tapped");
  return { cons, h: L.hdr(sab), pv: new Int32Array(sab, L.PAYLOAD, CAP * W),
    dispose() { prod.dispose(); cons.dispose(); } };
}

/** C1-s: two writers on one SPSC lane, one record each per round, round 1 in `order`. */
function c1Model(order, ports) {
  const { CAP, W } = MODEL;
  const stamp = (p, n) => l2Key(SEED, C1.ID) ^ (p << 16) ^ n;   // record = [writer, counter, stamp]
  const ws = [1, 2].map((p) => ({ p, tail: 0, accepted: 0, seen: [], mismatches: 0 }));
  const M = modelLane(C1.ID, (v, off) => {
    const w = ws.find((x) => x.p === v[off]), n = v[off + 1];
    if (w === undefined) throw fail("M2 C1-s: a record from no writer");
    if (v[off + 2] !== stamp(w.p, n) || n <= (w.seen.at(-1) ?? -1)) w.mismatches++;
    w.seen.push(n);
  }, ports);
  const step = { L: (w) => { w.tail = Atomics.load(M.h, L.TAIL); },
    W: (w) => { M.pv.set([w.p, w.accepted, stamp(w.p, w.accepted)], L.elemOf(w.tail, CAP, W)); },
    S: (w) => { Atomics.store(M.h, L.TAIL, (w.tail + 1) | 0); w.accepted++; } };
  const drains = [];
  let gap = -1;
  [C1.SERIAL, order, C1.SERIAL].forEach((steps, r) => {
    for (const s of steps.split(" ")) step[s[1]](ws[s[0] - 1]);
    if (r === 1) gap = ws[1].tail - ws[0].tail;
    drains.push(M.cons.drain());
  });
  const tail = Atomics.load(M.h, L.TAIL);
  M.dispose();
  const why = ws.filter((w) => !oracleOk(w.accepted, w.seen.length, w.mismatches)).map((w) => {
    const missing = Array.from({ length: w.accepted }, (_, n) => n).filter((n) => !w.seen.includes(n));
    return "P" + w.p + " accepted " + w.accepted + " delivered " + w.seen.length + " mismatches " + w.mismatches + " missing [" + missing + "]";
  }).join("; ");
  return { why, shape: "TAIL loads " + gap + " apart, drains " + drains.join("/") + ", TAIL " + tail };
}

/** C2-s: one writer, 4 records, record 2 in `order`. Every slot holds a sentinel first. */
function c2Model(order, ports) {
  const { CAP, W, TYPE } = MODEL, key = l2Key(SEED, C2.ID), C = consumerState(key, W, TYPE), got = [];
  const M = modelLane(C2.ID, (v, off) => { got.push(v.slice(off, off + W)); C.onRecord(v, off); }, ports);
  const sentinel = Int32Array.from({ length: CAP * W }, (_, i) => C2.SENTINEL + i);
  M.pv.set(sentinel);
  C.lane = M.cons;
  const gen = makeGen(key, W, TYPE), exp = [];
  for (let r = 0; r < C2.RECORDS; r++) {
    const rec = new Float64Array(W), pos = Atomics.load(M.h, L.TAIL), e = L.elemOf(pos, CAP, W);
    gen.fill(rec);
    exp.push(rec);
    if (sameRecord(sentinel, e, rec, W, TYPE)) throw fail("M2 C2-s: the sentinel equals the generator's record " + r);
    for (const s of (r === C2.AT ? order : C2.SERIAL).split(" ")) {
      if (s === "W") M.pv.set(rec, e);
      else if (s === "S") Atomics.store(M.h, L.TAIL, (pos + 1) | 0);
      else drainOne(C);
    }
  }
  // Counted before the extra drain below.
  const counts = [C.seen, C.delivered, C.mismatches].join("/"), bad = C.firstBad;
  let why = "";
  if (!oracleOk(exp.length, C.delivered, C.mismatches)) {
    const e = L.elemOf(bad, CAP, W), isSentinel = bad >= 0 && sameRecord(got[bad], 0, sentinel.subarray(e, e + W), W, TYPE);
    why = "record " + bad + (isSentinel ? " is the sentinel, accepted " + exp.length + " delivered " + C.delivered + " mismatches " + C.mismatches
      : " is not the generator's");
  }
  const landed = sameRecord(M.pv, L.elemOf(C2.AT, CAP, W), exp[C2.AT], W, TYPE), extra = M.cons.drain();
  M.dispose();
  return { why, shape: "seen/delivered/mismatches " + counts + ", record in its slot " + landed + ", extra drain " + extra };
}

// ---------------------------------------------------------------------------
export async function m2Tier() {
  if (!SAB_OK) throw fail("M2: no SharedArrayBuffer/Atomics (fail closed)");
  const halves = await fanRun();
  for (const id of IDS) {
    const tx = halfOf(halves, id, "tx"), rx = halfOf(halves, id, "rx");
    if (!tx || !rx) continue;   // judge() below names it
    log("    M2 lane " + id + " thread " + tx.thread + " -> " + rx.thread + ": accepted=" + tx.accepted + " FULL=" + tx.full +
      " pushes=" + tx.pushes + " prologue=" + tx.pro + " delivered=" + rx.delivered + " mismatches=" + rx.mismatches +
      " drains=" + rx.drains + " first drain=" + rx.first);
  }
  const why = judge(halves);
  if (why !== "") throw fail("M2: " + why);

  let failed = 0;
  const control = (what, got, want) => {
    const bad = controlWhy(got, want);
    if (bad !== "") throw fail("M2 control " + what + ": " + bad);
    log("    M2 control " + what + ": " + got);
    failed++;
  };

  // The real halves with one thing changed.
  const edit = (id, side, over) => halves.map((h) => (h.id === id && h.side === side ? { ...h, ...over } : h));
  const threadOf = (id) => halfOf(halves, id, "tx").thread;   // 41 to 44: workers 0 to 3
  control("half dropped", judge(halves.filter((h) => !(h.id === 44 && h.side === "rx"))), "lane 44: 1 producer and 0 consumer tallies, not 1 and 1");
  control("two workers on one thread", judge(halves.map((h) => (h.thread === threadOf(44) ? { ...h, thread: threadOf(43) } : h))), "4 isolates, not 5");
  control("both ends on one thread", judge(edit(41, "rx", { thread: threadOf(41) })), "lane 41: both ends on one thread");
  control("unknown lane", judge(edit(41, "rx", { id: 51 })), "lane 51 is not one of 41,42,43,44,45,46,47,48");
  control("short first drain", judge(edit(45, "rx", { first: 15 })), "lane 45: first drain 15 != 16");
  control("one record short", judge(edit(46, "rx", { delivered: 15999 })), "lane 46: oracle accepted=16000 delivered=15999 mismatches=0 (want 16000)");
  control("one record wrong", judge(edit(46, "rx", { mismatches: 1 })), "lane 46: oracle accepted=16000 delivered=16000 mismatches=1 (want 16000)");
  control("both ends one short", judge(halves.map((h) => (h.id !== 46 ? h : h.side === "tx" ? { ...h, accepted: 15999 } : { ...h, delivered: 15999 }))), "lane 46: oracle accepted=15999 delivered=15999 mismatches=0 (want 16000)");
  const rx48 = halfOf(halves, 48, "rx"), tx48 = halfOf(halves, 48, "tx");
  control("never FULL", judge(edit(48, "tx", { full: 0 })), "lane 48: coverage floor pushes=" + tx48.pushes + " drains=" + rx48.drains + " (>= 1000) OK=16000 FULL=0 (>= 1)");
  const tx47 = halfOf(halves, 47, "tx");
  control("drains under the floor", judge(edit(47, "rx", { drains: 999 })),
    "lane 47: coverage floor pushes=" + tx47.pushes + " drains=999 (>= 1000) OK=16000 FULL=" + tx47.full + " (>= 1)");

  const ports = [];
  for (const x of crossWire(true, ports)) {
    control("cross-wire lane " + x.id, x.why, "record 0 is not the generator's");
    must("cross-wire lane " + x.id, x.counts, "16/1/16/16");
  }
  for (const x of crossWire(false, ports)) {
    must("cross-wire twin lane " + x.id, x.why, "");
    must("cross-wire twin lane " + x.id, x.counts, "16/1/16/0");
    control("cross-wire twin lane " + x.id + " judged as finished", x.late, "delivered 16 != 16000 after the producer's last push");
  }

  const c1 = c1Model(C1.RACED, ports), c1t = c1Model(C1.SERIAL, ports);
  control("C1-s", c1.why, "P1 accepted 3 delivered 2 mismatches 0 missing [1]");
  must("C1-s", c1.shape, "TAIL loads 0 apart, drains 2/1/2, TAIL 5");
  must("C1-s twin", c1t.why, "");
  must("C1-s twin", c1t.shape, "TAIL loads 1 apart, drains 2/2/2, TAIL 6");

  const c2 = c2Model(C2.RACED, ports), c2t = c2Model(C2.SERIAL, ports);
  control("C2-s", c2.why, "record 2 is the sentinel, accepted 4 delivered 4 mismatches 1");
  must("C2-s", c2.shape, "seen/delivered/mismatches 4/4/1, record in its slot true, extra drain 0");
  must("C2-s twin", c2t.why, "");
  must("C2-s twin", c2t.shape, "seen/delivered/mismatches 4/4/0, record in its slot true, extra drain 0");

  const held = idsHeld(ports);
  log("    M2 controls failed=" + failed + "/" + CONTROLS + " in-process lane ids held=" + held);
  must("controls that failed", failed, CONTROLS);
  must("in-process lane ids after dispose()", held, 0);
}
