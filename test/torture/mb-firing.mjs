// test/torture/mb-firing.mjs -- the G4 firing-rate runner (decisions/0003 T-06).
// NOT part of `npm run torture`. Run it under the host lock:
//
//   node --expose-gc test/torture/mb-firing.mjs --control C1-r|C2-r [--runs 100] [--ops 300000] [--out file]
//
//   C1-r  two writer workers push into one lane; the correct twin gives each its own.
//   C2-r  SPLICE: push() stores TAIL before it copies the record; one writer worker.
//
// Run the N = 100 set in a private copy: every child also imports the tree's own Worker.js
// (through mailbox.mjs), so an edit there during the set reaches it.
//
// Each run is a fresh process, mutant i then correct i. stdout is JSON lines: `prov`,
// one row per run, `summary`. stderr: the self-check, one line per INVALID row with its reason,
// and last the summary line nightly.yml reads. Exit 0 = measured, 0 INVALID, whatever fired or
// retired; 1 = self-check, drift or runner error; 2 = at least one INVALID; 64 = usage or a
// refused id.
//
// "retired" is a C1-r mutant run in which push() saw a TAIL it cannot trust and ended the lane
// (code 4) before a record was lost. Not a fault and not a fire: the set is then REPORTED. The
// same report on the correct build is INVALID.
//
// "0 fired" speaks only of this window on this host: how much the writers overlap is not
// measured. selfCheck() runs first and proves that the fault and the detector both work.
//
// Three roles in one file: the parent, `--child <json>`, and a writer worker with
// workerData.mode "fire" ("run" and "inject" belong to mb-entry.mjs, imported here).

import { Worker as NodeWorker, isMainThread, parentPort, threadId, workerData } from "node:worker_threads";
import { closeSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync, writeSync } from "node:fs";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { fileURLToPath, pathToFileURL } from "node:url";
import { cpus, loadavg, release, tmpdir } from "node:os";
import { join } from "node:path";
import { syncPair } from "./harness.mjs";
import { splice } from "./parity-trace.mjs";
import { oracleOk } from "./mailbox.mjs";
import * as L from "./mb-layout.mjs";

const SELF = fileURLToPath(import.meta.url);
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));
const CAP = 16, W = 3, LAYOUT = Object.freeze({ capacity: CAP, words: W, type: "i32" });
const CAP_MS = 20000, KILL_MS = 30000, HANG_MS = 1500, G4_RUNS = 100, G4_OPS = 300000;
const SENTINEL = 0x5e170000, GOLDEN = 0x9E3779B1;
const REFUSED = { "C6-r": "is void for an SPSC slab lane (no free bits), kept for M5", "C10-r": "needs waitAsync (B5b)" };
const READY = 0, GO = 1, DONE = 2, RELEASE = 3;   // ctl words

const COPY = "for (var k = 0; k < w; k++) pv[b + k] = src[off + k];";
const STORE = "Atomics.store(i32, 32, (t + 1) | 0);";
const C2_ANCHOR = COPY + "\n        " + STORE, C2_MUTANT = STORE + "\n        " + COPY;

const sha256 = (text) => createHash("sha256").update(text).digest("hex");
const immediate = () => new Promise((r) => setImmediate(r));
const log = (s) => process.stderr.write(s + "\n");
const heap = () => { globalThis.gc(); return process.memoryUsage().heapUsed; };
const load = async (path) => ({ sha: sha256(readFileSync(path)), mailbox: (await import(pathToFileURL(path).href)).mailbox });

// ---------------------------------------------------------------------------
// The two controls: what a writer pushes and what the consumer counts.
// ---------------------------------------------------------------------------
const c1Key = (seed) => seed | 0x40000000;                  // a zeroed slot never decodes
const c2Stamp = (seed, p) => Math.imul(p + 1, GOLDEN) ^ seed;   // one value per position

const SPEC = {
  "C1-r": {
    writers: 2,
    fill(src, w, n, seed) { src[0] = w; src[1] = n; src[2] = c1Key(seed) ^ (n * 2 + w); },
    sink(ops, seed) {
      const key = c1Key(seed), seen = new Uint8Array(ops), unique = new Int32Array(2), dup = new Int32Array(2);
      let delivered = 0, torn = 0, foreign = 0;
      return {
        onRecord(v, off) {
          const w = v[off], n = v[off + 1], rec = v[off + 2] ^ key;
          delivered++;
          if ((w !== 0 && w !== 1) || n < 0 || n * 2 >= ops || rec < 0 || rec >= ops) foreign++;
          else if (rec !== n * 2 + w) torn++;
          else if (seen[rec] !== 0) dup[w]++;
          else { seen[rec] = 1; unique[w]++; }
        },
        tally: () => ({ delivered, foreign, torn, unique: [...unique], dup: [...dup] }),
      };
    },
  },
  "C2-r": {
    writers: 1,
    fill(src, w, n, seed) { const s = c2Stamp(seed, n); for (let k = 0; k < W; k++) src[k] = s; },
    sink(ops, seed) {
      let p = 0, stale = 0, torn = 0, foreign = 0, first = -1;
      return {
        onRecord(v, off) {
          const now = c2Stamp(seed, p), was = p < CAP ? SENTINEL + p : c2Stamp(seed, p - CAP);
          let old = 0, other = 0;
          for (let k = 0; k < W; k++) { const x = v[off + k]; if (x === was) old++; else if (x !== now) other++; }
          if (other !== 0) foreign++;
          else if (old !== 0) { if (old === W) stale++; else torn++; if (first < 0) first = p; }
          p++;
        },
        tally: () => ({ delivered: p, foreign, stale, torn, first }),
      };
    },
  },
};
/** The C1-r fault: both writers on lane 0. */
const laneOf = (fault, w) => (fault ? 0 : w);

// ---------------------------------------------------------------------------
// Lanes.
// ---------------------------------------------------------------------------
const idsOn = ({ __lwMb: m }) => m.producer.size + m.consumer.size;

/** A real attached lane on this thread, its SAB tapped, slot i filled with SENTINEL + i. */
function openLane(mailbox, id, onRecord, seed) {
  const [pt, ct] = syncPair(true);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(pt, LAYOUT, { role: "producer", mode: "shared", id });
  const cons = mailbox(ct, LAYOUT, { role: "consumer", mode: "shared", id, onRecord });
  if (!prod.attached || !cons.attached || sab === null) throw new Error("lane " + id + " is not attached");
  const pv = new Int32Array(sab, L.PAYLOAD, CAP * W);
  for (let i = 0; i < CAP; i++) {
    for (let p = 0; p < CAP; p++) if (SENTINEL + i === c2Stamp(seed, p)) throw new Error("sentinel " + i + " equals stamp " + p);
    pv.fill(SENTINEL + i, i * W, i * W + W);
  }
  return { sab, cons, close() { prod.dispose(); cons.dispose(); return idsOn(pt) + idsOn(ct); } };
}

/** A real producer of the build under test over an existing SAB: the constructor gets `sab`, a stub peer acks. */
function writerLane(mailbox, sab, id) {
  const real = globalThis.SharedArrayBuffer, fake = function () { return sab; };
  fake.prototype = real.prototype;
  const [pt, peer] = syncPair(true);
  peer.on("lw:mb:sab", (m) => { if (m.sab === sab) peer.post("lw:mb:ack", { id, gen: m.gen, delivered: 0, attached: true }); });
  globalThis.SharedArrayBuffer = fake;
  let lane;
  try { lane = mailbox(pt, LAYOUT, { role: "producer", mode: "shared", id }); } finally { globalThis.SharedArrayBuffer = real; }
  if (!lane.attached) throw new Error("writer on lane " + id + " is not attached");
  return { lane, close() { lane.dispose(); return idsOn(pt); } };
}

async function fireWorker({ id, ops, seed, path, w, lane: laneId, sab, ctl }) {
  const { sha, mailbox } = await load(path), { writers, fill } = SPEC[id], per = ops / writers;
  const { lane, close } = writerLane(mailbox, sab, laneId), src = new Int32Array(W);
  Atomics.add(ctl, READY, 1);
  Atomics.wait(ctl, GO, 0);
  let n = 0, code = 0;
  while (n < per) {
    fill(src, w, n, seed);
    do { code = lane.push(src, 0); } while (code === 1);
    if (code !== 0) break;
    n++;
  }
  Atomics.add(ctl, DONE, 1);
  Atomics.wait(ctl, RELEASE, 0);      // dispose() retires the SAB: not while the other writer runs
  parentPort.postMessage({ tid: threadId, sha, lane: lane.id, accepted: n, code, held: close() });
}

/** One run in its own process; prints one report line. */
async function fireChild(cfg) {
  if (cfg.self === "silent") return;
  if (cfg.self === "crash") throw new Error("self-check crash");
  if (cfg.self === "hang") Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  const { id, ops, seed, path, fault } = cfg, { writers, sink } = SPEC[id];
  const { sha, mailbox } = await load(path), S = sink(ops, seed), ctl = new Int32Array(new SharedArrayBuffer(16));
  const lanes = [], threads = [], far = [];
  for (let i = 0; i < writers; i++) lanes.push(openLane(mailbox, i, S.onRecord, seed));
  let err = null;
  const gone = [];
  try {
    for (let w = 0; w < writers; w++) {
      const lane = laneOf(fault, w);
      const t = new NodeWorker(SELF, { workerData: { mode: "fire", id, ops, seed, path, w, lane, sab: lanes[lane].sab, ctl } });
      threads.push(t);
      t.on("error", (e) => { err = e; });
      t.on("message", (m) => { far[w] = m; });
      gone.push(new Promise((r) => t.on("exit", r)));
    }
    while (Atomics.load(ctl, READY) < writers) { if (err) throw err; await immediate(); }
    const before = heap(), t0 = performance.now();
    Atomics.store(ctl, GO, 1);
    Atomics.notify(ctl, GO);
    let drained = 0, iter = 0, cap = false;
    for (;;) {
      const done = Atomics.load(ctl, DONE) === writers;     // before the drain: the last drain sees every record
      for (let i = 0; i < writers; i++) if (lanes[i].cons.attached) drained += lanes[i].cons.drain();
      if (done) break;
      if ((++iter & 4095) !== 0) continue;
      await immediate();
      if (err) throw err;
      if (performance.now() - t0 > CAP_MS) { cap = true; break; }
    }
    const ms = performance.now() - t0, kept = heap() - before;
    if (cap) for (const t of threads) t.terminate();
    Atomics.store(ctl, RELEASE, 1);
    Atomics.notify(ctl, RELEASE);
    await Promise.all(gone);
    if (err) throw err;
    const held = lanes.reduce((s, l) => s + l.close(), 0);
    console.log(JSON.stringify({ cap, ms: +ms.toFixed(2), kept, held, drained, main: { tid: threadId, sha }, far, ...S.tally() }));
  } finally {
    for (const t of threads) t.terminate();
  }
}

// ---------------------------------------------------------------------------
// The judge: one child's result against what it was asked to run.
// ---------------------------------------------------------------------------
function judge(id, got, want) {
  const bad = (why) => ({ state: "INVALID", fired: null, signal: why, ops: null, ms: null, kept: null });
  if (got.signal !== null) return bad("signal " + got.signal);
  if (got.code !== 0) return bad("exit " + got.code);
  if (got.lines.length !== 1) return bad(got.lines.length + " report lines");
  let r;
  try { r = JSON.parse(got.lines[0]); } catch { return bad("unreadable report line"); }
  if (r.cap !== false) return bad("cap: not done in " + CAP_MS + " ms");
  const all = [r.main, ...r.far], acc = r.far.map((x) => x.accepted), stop = r.far.map((x) => x.code).join("/");
  if (new Set(all.map((x) => x.tid)).size !== want.lanes.length + 1) return bad("thread count");
  if (!all.every((x) => x.sha === want.sha)) return bad("wrong sha");
  if (r.far.map((x) => x.lane).join() !== want.lanes.join()) return bad("wrong lanes");
  const held = r.far.reduce((s, x) => s + x.held, r.held);
  if (held !== 0) return bad(held + " lane ids held after dispose()");
  if (r.foreign !== 0) return bad(r.foreign + " foreign records");
  if (r.drained !== r.delivered) return bad("drain() count " + r.drained + " != onRecord calls " + r.delivered);
  const ops = acc.reduce((a, b) => a + b, 0);
  let fired, signal;
  if (id === "C1-r") {
    const sum = (a) => a.reduce((s, x) => s + x, 0);
    fired = !acc.every((a, w) => oracleOk(a, r.unique[w], r.dup[w]));
    signal = "missing " + (ops - sum(r.unique)) + " dup " + sum(r.dup) + " torn " + r.torn + " stop " + stop;
    const ended = r.far.every((x) => (x.code === 0 ? x.accepted === want.ops / 2 : x.code === 4 && x.accepted < want.ops / 2));
    const early = r.far.some((x) => x.code === 4);
    if (want.fault === true && ended && early && !fired && r.delivered === ops) {
      return { state: "retired", fired: false, signal: "accepted " + acc.join("+") + ", " + signal, ops, ms: r.ms, kept: r.kept };
    }
    if (!ended || (early && !fired)) return bad("op count " + acc.join("+") + ", " + signal);
    if (!fired && r.delivered !== ops) return bad("delivered " + r.delivered + " of " + ops + ", " + signal);
  } else {
    fired = r.stale + r.torn > 0;
    signal = "stale " + r.stale + " torn " + r.torn + " first " + r.first;
    if (ops !== want.ops || r.delivered !== want.ops) return bad("op count " + ops + ", delivered " + r.delivered + ", stop " + stop);
  }
  return { state: fired ? "fired" : "clean", fired, signal, ops, ms: r.ms, kept: r.kept };
}

const count = (rows, build, state) => rows.filter((r) => r.build === build && r.state === state).length;
const per = (rows, b) => ({ fired: count(rows, b, "fired"), retired: count(rows, b, "retired"), clean: count(rows, b, "clean"),
  invalid: count(rows, b, "INVALID") });
const invalidLine = (x) => "  INVALID " + x.build + " run " + x.run + " seed " + x.seed + ": " + x.signal;
/** The last stderr line. nightly.yml greps ", correct fired 0/100, INVALID 0 -- ": keep those words together. */
const lastLine = (id, m, c, N, text) => "mb-firing " + id + ": mutant fired " + m.fired + "/" + N + ", retired " + m.retired +
  ", correct fired " + c.fired + "/" + N + ", INVALID " + (m.invalid + c.invalid) + " -- " + text;
/** A retired row is not a fire: it blocks DETERMINISTIC. */
function verdict(rows, N, ops) {
  if (N !== G4_RUNS || ops !== G4_OPS) return "TRIAL, no classification";
  return count(rows, "mutant", "fired") === N && count(rows, "correct", "clean") === N && rows.length === 2 * N
    ? "DETERMINISTIC" : "REPORTED, the -s twin gates";
}

// ---------------------------------------------------------------------------
// The parent: builds, children, self-check, provenance.
// ---------------------------------------------------------------------------
let live = null;   // the running child: one at a time

function runChild(cfg, limit = KILL_MS) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["--expose-gc", SELF, "--child", JSON.stringify(cfg)],
      { stdio: ["ignore", "pipe", cfg.self ? "ignore" : "inherit"] });
    live = child;
    const timer = setTimeout(() => child.kill("SIGKILL"), limit);
    let out = "";
    child.stdout.on("data", (d) => { out += d; });
    child.on("error", reject);
    child.on("close", (code, signal) => {
      clearTimeout(timer);
      live = null;
      resolve({ code, signal, lines: out.split("\n").filter((s) => s !== "") });
    });
  });
}

/** Write the builds into `dir`; per variant its path, sha, fault flag and writer lanes. */
function builds(id, dir) {
  const text = readFileSync(WORKER_JS, "utf8"), engine = { path: join(dir, "engine.mjs"), sha: sha256(text), fault: false };
  writeFileSync(engine.path, text);
  if (id === "C1-r") {
    return { anchors: null, name: "2 writers, 1 lane", correct: { ...engine, lanes: [0, 1] }, mutant: { ...engine, fault: true, lanes: [0, 0] } };
  }
  const cut = splice(text, C2_ANCHOR, C2_MUTANT);     // any other count: "source drifted"
  if (cut === text) throw new Error("the mutant equals the engine");
  const mutant = { path: join(dir, "mutant.mjs"), sha: sha256(cut), fault: false, lanes: [0] };
  writeFileSync(mutant.path, cut);
  return { anchors: 1, name: "TAIL store before the copy", correct: { ...engine, lanes: [0] }, mutant };
}

/** The fault by hand on one thread: a src getter acts inside push(). */
async function forced(id, v, seed) {
  const { mailbox, sha } = await load(v.path), { writers, sink, fill } = SPEC[id], c1 = id === "C1-r";
  const ops = c1 ? 2 : 19, S = sink(ops, seed), lanes = [], ws = [], buf = new Int32Array(W), other = new Int32Array(W);
  for (let i = 0; i < writers; i++) lanes.push(openLane(mailbox, i, S.onRecord, seed));
  for (let w = 0; w < writers; w++) ws.push({ ...writerLane(mailbox, lanes[laneOf(v.fault, w)].sab, laneOf(v.fault, w)), accepted: 0, code: 0 });
  let drained = 0, p = 0;
  const drain = () => { for (const l of lanes) drained += l.cons.drain(); };
  const push = (w, src) => { const x = ws[w]; while ((x.code = x.lane.push(src, 0)) === 1) drain(); if (x.code === 0) x.accepted++; };
  const act = (k) => {
    if (c1) { if (k === 0) { fill(other, 1, 0, seed); push(1, other); } }
    else if (k === 0 ? p === 0 || p === 17 : k === 1 && p === 18) drain();
  };
  const src = {};
  for (let k = 0; k < W; k++) Object.defineProperty(src, k, { get() { act(k); return buf[k]; } });
  for (; p < ops / writers; p++) { fill(buf, 0, p, seed); push(0, src); }
  drain();
  const far = ws.map((x, w) => ({ tid: w + 1, sha, lane: x.lane.id, accepted: x.accepted, code: x.code, held: x.close() }));
  const held = lanes.reduce((s, l) => s + l.close(), 0);
  const line = JSON.stringify({ cap: false, ms: 0, kept: 0, held, drained, main: { tid: 0, sha }, far, ...S.tally() });
  return judge(id, { code: 0, signal: null, lines: [line] }, { sha: v.sha, lanes: v.lanes, fault: v.fault, ops });
}

async function selfCheck(id, B, ops, seed) {
  const must = (what, j, state, signal) => {
    if (j.state !== state || (signal !== undefined && j.signal !== signal)) {
      throw new Error("self-check " + what + ": " + j.state + " '" + j.signal + "', not " + state + (signal === undefined ? "" : " '" + signal + "'"));
    }
    const f = state === "INVALID" ? null : state === "fired";
    if (j.fired !== f) throw new Error("self-check " + what + ": " + state + " with fired " + j.fired + ", not " + f);
    log("  self-check " + what + ": " + j.state + " (" + j.signal + ")");
  };
  const c1 = id === "C1-r", { correct, mutant } = B;
  must("forced mutant", await forced(id, mutant, seed), "fired", c1 ? "missing 1 dup 0 torn 0 stop 0/0" : "stale 2 torn 1 first 0");
  must("forced correct", await forced(id, correct, seed), "clean", c1 ? "missing 0 dup 0 torn 0 stop 0/0" : "stale 0 torn 0 first -1");

  const s1 = SPEC["C1-r"].sink(4, 0), K = c1Key(0), v = Int32Array.of(0, 0, K, 0, 0, K, 0, 1, K, 9, 0, K);    // ok, dup, torn, foreign
  for (let off = 0; off < v.length; off += W) s1.onRecord(v, off);
  const got1 = JSON.stringify(s1.tally()), want1 = '{"delivered":4,"foreign":1,"torn":1,"unique":[1,0],"dup":[1,0]}';
  if (got1 !== want1) throw new Error("self-check C1-r sink: " + got1 + ", not " + want1);
  // Canned reports for the judge, whatever the control.
  const w = (tid, o) => ({ tid, sha: "s", lane: 0, accepted: 500, code: 0, held: 0, ...o });
  const canned = (what, want, signal, { ctl = "C1-r", fault = false, a, b, code = 0, n = 1, ...o }) => {
    const line = JSON.stringify({ cap: false, ms: 0, kept: 0, held: 0, drained: 1000, delivered: 1000, foreign: 0, torn: 0,
      unique: [500, 500], dup: [0, 0], main: { tid: 0, sha: "s" }, far: [w(1, a), w(2, b)], ...o });
    const j = judge(ctl, { code, signal: null, lines: Array(n).fill(line) }, { sha: "s", lanes: [0, 0], fault, ops: 1000 });
    must("canned " + what, j, want, signal);
  };
  const four = { accepted: 400, code: 4 }, left = (n) => ({ drained: n, delivered: n });
  canned("clean", "clean", "missing 0 dup 0 torn 0 stop 0/0", {});
  canned("dup", "fired", "missing 0 dup 1 torn 0 stop 0/0", { dup: [1, 0], drained: 1001, delivered: 1001 });
  canned("torn, nothing lost", "INVALID", "delivered 1001 of 1000, missing 0 dup 0 torn 1 stop 0/0", { torn: 1, drained: 1001, delivered: 1001 });
  canned("foreign", "INVALID", "1 foreign records", { foreign: 1 });
  canned("two lines", "INVALID", "2 report lines", { n: 2 });
  canned("exit 1", "INVALID", "exit 1", { code: 1 });
  canned("wrong sha", "INVALID", "wrong sha", { b: { sha: "x" } });
  canned("short", "INVALID", "op count 400+500, missing 1 dup 0 torn 0 stop 0/0", { a: { accepted: 400 }, unique: [399, 500] });
  canned("short, stop 4", "fired", "missing 1 dup 0 torn 0 stop 4/0", { a: four, unique: [399, 500] });
  // Nothing lost: "retired" on the fault variant only, and only when every count agrees.
  const kept = { a: four, unique: [400, 500], ...left(900) };
  const both = { a: four, b: { accepted: 0, code: 4 }, unique: [400, 0], ...left(400) };
  canned("short, stop 4, nothing lost, fault variant", "retired", "accepted 400+500, missing 0 dup 0 torn 0 stop 4/0",
    { fault: true, ...kept });
  canned("both stop 4, nothing lost, fault variant", "retired", "accepted 400+0, missing 0 dup 0 torn 0 stop 4/4",
    { fault: true, ...both });
  canned("short, stop 4, nothing lost, correct variant", "INVALID", "op count 400+500, missing 0 dup 0 torn 0 stop 4/0", kept);
  canned("both stop 4, nothing lost, correct variant", "INVALID", "op count 400+0, missing 0 dup 0 torn 0 stop 4/4", both);
  canned("clean, fault variant", "clean", "missing 0 dup 0 torn 0 stop 0/0", { fault: true });
  canned("short, stop 0, nothing lost, fault variant", "INVALID", "op count 400+500, missing 0 dup 0 torn 0 stop 0/0",
    { fault: true, ...kept, a: { accepted: 400 } });
  canned("stop 4 beside a short stop 0, fault variant", "INVALID", "op count 400+300, missing 0 dup 0 torn 0 stop 4/0",
    { fault: true, a: four, b: { accepted: 300 }, unique: [400, 300], ...left(700) });
  canned("stop 4, delivered one more, fault variant", "INVALID", "op count 400+500, missing 0 dup 0 torn 1 stop 4/0",
    { fault: true, ...kept, torn: 1, ...left(901) });
  canned("short, stop 3, nothing lost, fault variant", "INVALID", "op count 400+500, missing 0 dup 0 torn 0 stop 3/0",
    { fault: true, ...kept, a: { accepted: 400, code: 3 } });
  canned("stop 4 beside stop 3, fault variant", "INVALID", "op count 400+300, missing 0 dup 0 torn 0 stop 4/3",
    { fault: true, a: four, b: { accepted: 300, code: 3 }, unique: [400, 300], ...left(700) });
  canned("stop 4, one lost and one twice, fault variant", "fired", "missing 1 dup 1 torn 0 stop 4/0",
    { fault: true, ...kept, unique: [399, 500], dup: [1, 0] });
  canned("C2-r short", "INVALID", "op count 900, delivered 1000, stop 4/0", { ctl: "C2-r", a: four, stale: 1, first: 0 });
  const set = (n, odd, twin = "clean") => Array.from({ length: 2 * n }, (_, i) => (i % 2 ? { build: "correct", state: i === 1 ? twin : "clean" } : { build: "mutant", state: i === 0 ? odd : "fired" }));
  for (const [n, odd, want, twin, at = G4_OPS] of [[2, "fired", "TRIAL"],
    [G4_RUNS, "fired", "TRIAL", "clean", G4_OPS - 2], [G4_RUNS, "fired", "REPORTED", "fired"], [G4_RUNS, "fired", "REPORTED", "INVALID"],
    [G4_RUNS, "fired", "DETERMINISTIC"], [G4_RUNS, "clean", "REPORTED"], [G4_RUNS, "INVALID", "REPORTED"],
    [G4_RUNS, "retired", "REPORTED"]]) {
    const got = verdict(set(n, odd, twin), n, at);
    if (!got.startsWith(want)) throw new Error("self-check canned verdict N=" + n + " ops=" + at + " mutant " + odd + ", correct " + (twin ?? "clean") + ": '" + got + "', not " + want);
  }
  for (const [odd, twin, want] of [["retired", "clean", "mutant fired 99/100, retired 1, correct fired 0/100, INVALID 0"],
    ["retired", "fired", "mutant fired 99/100, retired 1, correct fired 1/100, INVALID 0"],
    ["INVALID", "INVALID", "mutant fired 99/100, retired 0, correct fired 0/100, INVALID 2"]]) {
    const some = set(G4_RUNS, odd, twin);
    const line = lastLine(id, per(some, "mutant"), per(some, "correct"), G4_RUNS, verdict(some, G4_RUNS, G4_OPS));
    const wantLine = "mb-firing " + id + ": " + want + " -- REPORTED, the -s twin gates";
    if (line !== wantLine) throw new Error("self-check canned summary: '" + line + "', not '" + wantLine + "'");
  }

  for (const [self, limit, why] of [["silent", KILL_MS, "0 report lines"], ["crash", KILL_MS, "exit 1"], ["hang", HANG_MS, "signal SIGKILL"]]) {
    must(self, judge(id, await runChild({ self }, limit), { ...correct, ops }), "INVALID", why);
  }
  must("swap", await oneRun(id, correct, ops, seed), "clean");     // the correct variant in the mutant's slot
}

const oneRun = async (id, v, ops, seed) => judge(id, await runChild({ id, ops, seed, path: v.path, fault: v.fault }), { ...v, ops });

const ask = (cmd, args) => { try { return execFileSync(cmd, args, { encoding: "utf8", env: { ...process.env, LC_ALL: "C" } }).trim() || "unknown"; } catch { return "unknown"; } };
function hostNow() {
  const ps = ask("ps", ["-Ao", "pid=,pcpu=,comm="]);
  const busy = ps === "unknown" ? ps : ps.split("\n").map((s) => s.trim().split(/\s+/))
    .filter(([pid, pct, ...c]) => c.join(" ").split("/").pop() === "node" && +pct >= 10 && +pid !== process.pid).map(([pid, pct]) => pid + " " + pct + "%");
  return { date: new Date().toISOString(), load: loadavg().map((x) => +x.toFixed(2)), busyNodes: busy };
}

function usage(why) { log("mb-firing: " + why + "\nusage: --control C1-r|C2-r [--runs 1..100] [--ops even 1000..300000] [--out file]"); return 64; }

async function cli(argv) {
  const o = { "--control": null, "--runs": String(G4_RUNS), "--ops": String(G4_OPS), "--out": null };
  for (let i = 0; i < argv.length; i += 2) {
    if (!Object.hasOwn(o, argv[i]) || argv[i + 1] === undefined) return usage("unknown or empty flag '" + argv[i] + "'");
    o[argv[i]] = argv[i + 1];
  }
  const id = o["--control"], int = (s) => (/^\d+$/.test(s) ? +s : NaN), N = int(o["--runs"]), ops = int(o["--ops"]);
  if (id !== null && Object.hasOwn(REFUSED, id)) return usage(id + " " + REFUSED[id]);
  if (id === null || !Object.hasOwn(SPEC, id)) return usage("unknown control '" + id + "'");
  if (!(N >= 1 && N <= 100)) return usage("--runs " + o["--runs"]);
  if (!(ops >= 1000 && ops <= 300000 && ops % 2 === 0)) return usage("--ops " + o["--ops"]);
  let fd = null;
  if (o["--out"] !== null) { try { fd = openSync(o["--out"], "wx"); } catch (e) { return usage("--out: " + e.message); } }
  const emit = (x) => { const s = JSON.stringify(x) + "\n"; process.stdout.write(s); if (fd !== null) writeSync(fd, s); };
  const base = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
  const dir = mkdtempSync(join(tmpdir(), "mb-firing-")), clean = () => rmSync(dir, { recursive: true, force: true });
  const stop = (code) => { if (live) live.kill("SIGKILL"); clean(); process.exit(code); };
  for (const [s, code] of [["SIGINT", 130], ["SIGTERM", 143], ["SIGHUP", 129]]) process.once(s, () => stop(code));
  process.stdout.once("error", (e) => { log("mb-firing: stdout: " + e.message); stop(1); });     // a closed pipe (`| head`)
  const start = hostNow(), rows = [];
  try {
    const B = builds(id, dir);
    emit({ type: "prov", control: id, ...start, host: cpus()[0]?.model ?? "unknown", cores: cpus().length || "unknown",
      cacheLine: process.platform === "darwin" ? ask("sysctl", ["-n", "hw.cachelinesize"]) : ask("getconf", ["LEVEL1_DCACHE_LINESIZE"]),
      os: process.platform + " " + release() + " " + process.arch, node: process.version, v8: process.versions.v8,
      lock: process.env.QUIET_LOCK_HOST ?? "unknown", lockWhy: process.env.QUIET_LOCK_WHY ?? "unknown",
      runner: sha256(readFileSync(SELF)), engine: B.correct.sha, mutant: B.mutant.sha, mutantName: B.name, anchors: B.anchors,
      seed: base, seedFormula: "(seed + Math.imul(run, 0x9E3779B1)) | 0", N, ops, CAP, W });
    await selfCheck(id, B, ops, base);
    for (let run = 0; run < N; run++) {
      const seed = (base + Math.imul(run, GOLDEN)) | 0;
      for (const build of ["mutant", "correct"]) {
        const { state, fired, signal, ops: done, ms, kept } = await oneRun(id, B[build], ops, seed);
        rows.push({ run, build, state, fired, signal, ops: done, ms, seed, kept });
        emit(rows.at(-1));
        if (state === "INVALID") log(invalidLine(rows.at(-1)));
      }
    }
  } finally {
    clean();
  }
  const mutant = per(rows, "mutant"), correct = per(rows, "correct"), text = verdict(rows, N, ops);
  const invalid = mutant.invalid + correct.invalid + correct.retired;   // judge() never retires the correct build
  const left = { dirs: existsSync(dir) ? 1 : 0 };
  emit({ type: "summary", control: id, N, ops, mutant, correct, verdict: text, left, end: hostNow() });
  if (fd !== null) closeSync(fd);
  log(lastLine(id, mutant, correct, N, text));
  return left.dirs !== 0 ? 1 : invalid > 0 ? 2 : 0;
}

if (!isMainThread) await fireWorker(workerData);
else if (process.argv[2] === "--child") await fireChild(JSON.parse(process.argv[3]));
else {
  try { process.exitCode = await cli(process.argv.slice(2)); } catch (e) { log("mb-firing: " + e.message); process.exitCode = 1; }
}
