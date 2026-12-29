// test/torture/mb-firing.mjs -- the G4 firing-rate runner (decisions/0003 T-06).
// NOT part of `npm run torture`. Run it under the host lock:
//
//   node --expose-gc test/torture/mb-firing.mjs --control C1-r|C2-r|C10-r|C5-r [--runs 100] [--ops 300000] [--out file]
//
//   C1-r  two writer workers push into one lane; the correct twin gives each its own.
//   C2-r  SPLICE: push() stores TAIL before it copies the record; one writer worker.
//   C10-r SPLICE: push() loads ARMED above the copy and reuses it for the notify; one writer
//         worker, bursts of 1000 gated by an ack word, a consumer that only watch() wakes.
//   C5-r  SPLICE, mpmc(): a worker claims by load and store instead of a CAS; main pushes to 4 workers, capacity 4.
//         mq-firing.mjs has the run, the verdict, and what it cannot see. A run ends at its first fire.
//
// C10-r has its own lane shape, CAP 1 and W 1024. At CAP 1 every record can strand: the next
// push() is FULL and returns before its own notify, so it cannot heal the lost wake. The wide
// record makes the copy long enough for the consumer to arm inside it. Fired = records left at
// the 2 s deadline, then one notify finds a waiter asleep and they all arrive. A run ends at its
// first fire. At CAP 1 the ack gate decides nothing: FULL already gates every record.
//
// What C10-r cannot see: how often the race was entered ("0 fired" proves nothing); the rate at
// W 3 or at CAP >= 2, where a later push heals the lost wake; a late wake that still arrives;
// pushSlab()'s own notify line; a consumer in a worker; the consumer's STATE check
// (test/mailbox.test.js, B5b A2 docOrder); a producer that dies before its notify (B5b A11).
// Two other order faults of the consumer do show, as the correct build firing: ARMED stored after
// the wait, and no second look at TAIL.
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
// same report on the correct build is INVALID. A C5-r mutant run has the same state, its signal
// "stuck: ..." or "late: ...", when the memory proves that its racy claim ended the run before a job ran twice (mq-firing.mjs).
// The last line then says how many of each.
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
import { FORCED as C5_FORCED, LAYOUT as C5_LAYOUT, c5Builds, c5Child, c5Forced, c5Judge, c5SelfCheck, c5Sha } from "./mq-firing.mjs";
import * as L from "./mb-layout.mjs";

const SELF = fileURLToPath(import.meta.url);
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));
const CAP = 16, W = 3, LAYOUT = Object.freeze({ capacity: CAP, words: W, type: "i32" });
const CAP_MS = 20000, KILL_MS = 30000, HANG_MS = 1500, G4_RUNS = 100, G4_OPS = 300000;
const SENTINEL = 0x5e170000, GOLDEN = 0x9E3779B1;
const REFUSED = { "C6-r": "is void: a slab lane has no free bits, and mpmc() has no bitmap (its free slots are a list private to main)" };
const READY = 0, GO = 1, DONE = 2, RELEASE = 3, ACK = 4, STOP = 5, CTL_BYTES = 64;   // ctl words
const BURST = 1000, TICK_MS = 50, STILL_TICKS = 40, DEADLINE_MS = 2000;              // C10-r

const COPY = "for (var k = 0; k < w; k++) pv[b + k] = src[off + k];";
const STORE = "Atomics.store(i32, 32, (t + 1) & pmask);";
const C2_ANCHOR = COPY + "\n        " + STORE, C2_MUTANT = STORE + "\n        " + COPY;
const NOTIFY = "if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);";
const C10_ANCHOR = C2_ANCHOR + "\n        " + NOTIFY;
const C10_MUTANT = "var seen = Atomics.load(i32, 72);\n        " + C2_ANCHOR + "\n        if (seen !== 0) Atomics.notify(i32, 32, 1);";

const sha256 = (text) => createHash("sha256").update(text).digest("hex");
const immediate = () => new Promise((r) => setImmediate(r));
const tick = () => new Promise((r) => setTimeout(r, TICK_MS));
const log = (s) => process.stderr.write(s + "\n");
const heap = () => { globalThis.gc(); return process.memoryUsage().heapUsed; };
const load = async (path) => ({ sha: sha256(readFileSync(path)), mailbox: (await import(pathToFileURL(path).href)).mailbox });

// ---------------------------------------------------------------------------
// The controls: what a writer pushes and what the consumer counts.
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
  "C10-r": {
    writers: 1,
    layout: Object.freeze({ capacity: 1, words: 1024, type: "i32" }),
    fill(src, w, n, seed) { src.fill(c2Stamp(seed, n)); },
    sink(ops, seed, ctl) {
      const words = SPEC["C10-r"].layout.words;
      let p = 0, foreign = 0;
      return {
        onRecord(v, off) {
          const now = c2Stamp(seed, p);
          let other = 0;
          for (let k = 0; k < words; k++) if (v[off + k] !== now) other++;
          if (other !== 0) foreign++;
          p++;
          if (p % BURST === 0 || p === ops) Atomics.store(ctl, ACK, p);
        },
        seen: () => p,
        tally: () => ({ delivered: p, foreign }),
      };
    },
  },
  "C5-r": { layout: C5_LAYOUT },      // all the rest is in mq-firing.mjs
};
const layoutOf = (id) => SPEC[id].layout ?? LAYOUT;
/** The C1-r fault: both writers on lane 0. */
const laneOf = (fault, w) => (fault ? 0 : w);

// ---------------------------------------------------------------------------
// Lanes.
// ---------------------------------------------------------------------------
const idsOn = ({ __lwMb: m }) => m.producer.size + m.consumer.size;

/** A real attached lane on this thread, its SAB tapped, slot i filled with SENTINEL + i. */
function openLane(mailbox, id, onRecord, seed, layout = LAYOUT) {
  const { capacity: cap, words } = layout;
  const [pt, ct] = syncPair(true);
  let sab = null;
  ct.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(pt, layout, { role: "producer", mode: "shared", id });
  const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", id, onRecord });
  if (!prod.attached || !cons.attached || sab === null) throw new Error("lane " + id + " is not attached");
  const pv = new Int32Array(sab, L.PAYLOAD, cap * words);
  for (let i = 0; i < cap; i++) {
    for (let p = 0; p < cap; p++) if (SENTINEL + i === c2Stamp(seed, p)) throw new Error("sentinel " + i + " equals stamp " + p);
    pv.fill(SENTINEL + i, i * words, i * words + words);
  }
  return { sab, cons, close() { prod.dispose(); cons.dispose(); return idsOn(pt) + idsOn(ct); } };
}

/** A real producer of the build under test over an existing SAB: the constructor gets `sab`, a stub peer acks. */
function writerLane(mailbox, sab, id, layout = LAYOUT) {
  const real = globalThis.SharedArrayBuffer, fake = function () { return sab; };
  fake.prototype = real.prototype;
  const [pt, peer] = syncPair(true);
  peer.on("lw:mb:sab", (m) => { if (m.sab === sab) peer.post("lw:mb:ack", { id, gen: m.gen, delivered: 0, attached: true }); });
  globalThis.SharedArrayBuffer = fake;
  let lane;
  try { lane = mailbox(pt, layout, { role: "producer", mode: "shared", id }); } finally { globalThis.SharedArrayBuffer = real; }
  if (!lane.attached) throw new Error("writer on lane " + id + " is not attached");
  return { lane, close() { lane.dispose(); return idsOn(pt); } };
}

/** C10-r's writer: bursts of BURST records, the next one only after ACK says that this one is delivered. */
function burstLoop(lane, src, ops, seed, ctl) {
  const { fill } = SPEC["C10-r"];
  let n = 0, code = 0;
  while (n < ops && Atomics.load(ctl, STOP) === 0) {
    fill(src, 0, n, seed);
    do { code = lane.push(src, 0); } while (code === 1 && Atomics.load(ctl, STOP) === 0);
    if (code !== 0) break;
    n++;
    if (n % BURST === 0 || n === ops) while (Atomics.load(ctl, ACK) !== n && Atomics.load(ctl, STOP) === 0);
  }
  return { n, code };
}

async function fireWorker({ id, ops, seed, path, w, lane: laneId, sab, ctl }) {
  const { sha, mailbox } = await load(path), { writers, fill } = SPEC[id], per = ops / writers;
  const { lane, close } = writerLane(mailbox, sab, laneId, layoutOf(id)), src = new Int32Array(layoutOf(id).words);
  Atomics.add(ctl, READY, 1);
  Atomics.wait(ctl, GO, 0);
  let n = 0, code = 0;
  if (id === "C10-r") ({ n, code } = burstLoop(lane, src, ops, seed, ctl));
  else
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

/**
 * C10-r's main thread, after watch(): timers only. It never drains and never calls watch() again:
 * either would deliver a stranded record. Ends when the writer is DONE and all it published is
 * here (wake null), or at the deadline: no delivery for STILL_TICKS ticks in a row and
 * DEADLINE_MS, with a record waiting (looked at only on the deadline tick). Ticks are counted so
 * that a suspended process does not count as waiting. Then the writer is stopped first: once it
 * is DONE every push() has returned, its notify included, so on the engine no waiter can still
 * sleep beside an unread record. woke is what the one rescue notify found (-1: nothing was left
 * to rescue).
 */
async function watchRun(lane, ctl, S, t0, check) {
  const h = L.hdr(lane.sab), tail = () => Atomics.load(h, L.TAIL);
  let last = S.seen(), still = 0, since = performance.now();
  for (;;) {
    await tick();
    check();
    const done = Atomics.load(ctl, DONE) === 1, at = S.seen(), now = performance.now();
    if (done && at === tail()) return { cap: false, wake: null };
    if (now - t0 > CAP_MS) return { cap: true, wake: null };
    if (at !== last) { last = at; still = 0; since = now; continue; }
    if (++still >= STILL_TICKS && now - since >= DEADLINE_MS && at < tail()) break;
  }
  Atomics.store(ctl, STOP, 1);
  for (const t1 = performance.now(); Atomics.load(ctl, DONE) !== 1; check()) {
    if (performance.now() - t1 > DEADLINE_MS) throw new Error("the writer is not done " + DEADLINE_MS + " ms after STOP");
    await tick();
  }
  const m = tail(), at = S.seen(), woke = at < m ? Atomics.notify(h, L.TAIL, 1) : -1;
  for (last = at, still = 0; S.seen() !== m && still < STILL_TICKS;) {
    await tick();
    if (S.seen() === last) still++; else { last = S.seen(); still = 0; }
  }
  return { cap: false, wake: { at, m, woke, after: S.seen() } };
}

/** One run in its own process; prints one report line. */
async function fireChild(cfg) {
  if (cfg.self === "silent") return;
  if (cfg.self === "crash") throw new Error("self-check crash");
  if (cfg.self === "hang") Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  if (cfg.id === "C5-r") { console.log(JSON.stringify(await c5Child(cfg, CAP_MS))); return; }
  const { id, ops, seed, path, fault } = cfg, { writers, sink } = SPEC[id];
  const { sha, mailbox } = await load(path), ctl = new Int32Array(new SharedArrayBuffer(CTL_BYTES)), S = sink(ops, seed, ctl);
  const lanes = [], threads = [], far = [];
  for (let i = 0; i < writers; i++) lanes.push(openLane(mailbox, i, S.onRecord, seed, layoutOf(id)));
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
    let drained = 0, iter = 0, cap = false, wake;        // wake: C10-r only, else not in the report
    if (id === "C10-r") {
      if (!lanes[0].cons.watch()) throw new Error("watch() is false");
      ({ cap, wake } = await watchRun(lanes[0], ctl, S, t0, () => { if (err) throw err; }));
      drained = Atomics.load(L.hdr(lanes[0].sab), L.HEAD);
    } else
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
    console.log(JSON.stringify({ cap, ms: +ms.toFixed(2), kept, held, drained, main: { tid: threadId, sha }, far, wake, ...S.tally() }));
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
  if (id === "C5-r") return c5Judge(r, want, bad);
  const all = [r.main, ...r.far], acc = r.far.map((x) => x.accepted), stop = r.far.map((x) => x.code).join("/");
  if (new Set(all.map((x) => x.tid)).size !== want.lanes.length + 1) return bad("thread count");
  if (!all.every((x) => x.sha === want.sha)) return bad("wrong sha");
  if (r.far.map((x) => x.lane).join() !== want.lanes.join()) return bad("wrong lanes");
  const held = r.far.reduce((s, x) => s + x.held, r.held);
  if (held !== 0) return bad(held + " lane ids held after dispose()");
  if (r.foreign !== 0) return bad(r.foreign + " foreign records");
  if (r.drained !== r.delivered) return bad((id === "C10-r" ? "HEAD " : "drain() count ") + r.drained + " != onRecord calls " + r.delivered);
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
  } else if (id === "C10-r") {
    const k = r.wake, short = "op count " + ops + ", delivered " + r.delivered + ", stop " + stop;
    fired = k !== null;
    signal = fired ? "delivered " + k.at + " of " + k.m + ", rescue " + k.woke + ", then " + k.after : "no rescue";
    if (!fired) {
      if (ops !== want.ops || r.delivered !== want.ops || stop !== "0") return bad(short);
    } else {
      // Judged against m, what was published, not against --ops: the run ends at its first fire.
      if (k.at === k.m) return bad("late: " + signal);
      if (k.woke !== 1) return bad("no waiter asleep: " + signal);
      if (k.after !== k.m) return bad("not delivered after the rescue: " + signal);
      if (ops !== k.m || r.delivered !== k.m || (stop !== "0" && stop !== "1")) return bad(short + ", " + signal);
    }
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
/** The retired rows of C5-r by the first word of their signal: " (late 6, stuck 3)"; "" for the other controls. */
const kindsOf = (rows) => {
  const n = {};
  for (const r of rows) if (r.state === "retired") { const k = /^(late|stuck): /.exec(r.signal); if (k) n[k[1]] = (n[k[1]] ?? 0) + 1; }
  return Object.keys(n).length === 0 ? "" : " (" + Object.keys(n).sort().map((k) => k + " " + n[k]).join(", ") + ")";
};
/** The last stderr line. nightly.yml greps ", correct fired 0/100, INVALID 0 -- ": keep those words together. */
const lastLine = (id, m, c, N, text, kinds = "") => "mb-firing " + id + ": mutant fired " + m.fired + "/" + N + ", retired " + m.retired + kinds +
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
async function builds(id, dir) {
  const text = readFileSync(WORKER_JS, "utf8");
  if (id === "C5-r") return c5Builds(text, dir);
  const engine = { path: join(dir, "engine.mjs"), sha: sha256(text), fault: false };
  writeFileSync(engine.path, text);
  if (id === "C1-r") {
    return { anchors: null, name: "2 writers, 1 lane", correct: { ...engine, lanes: [0, 1] }, mutant: { ...engine, fault: true, lanes: [0, 0] } };
  }
  const c10 = id === "C10-r";
  const cut = c10 ? splice(text, C10_ANCHOR, C10_MUTANT) : splice(text, C2_ANCHOR, C2_MUTANT);     // any other count: "source drifted"
  if (cut === text) throw new Error("the mutant equals the engine");
  const mutant = { path: join(dir, "mutant.mjs"), sha: sha256(cut), fault: false, lanes: [0] };
  writeFileSync(mutant.path, cut);
  return { anchors: 1, name: c10 ? "ARMED load before the copy, reused" : "TAIL store before the copy", correct: { ...engine, lanes: [0] }, mutant };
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

/** C10-r by hand on one thread: the consumer's real pass arms inside push()'s copy of record 1. */
async function forcedWake(id, v, seed) {
  const { mailbox, sha } = await load(v.path), { sink, fill } = SPEC[id], layout = layoutOf(id), ops = 2;
  const ctl = new Int32Array(new SharedArrayBuffer(CTL_BYTES)), S = sink(ops, seed, ctl), buf = new Int32Array(layout.words);
  const lane = openLane(mailbox, 0, S.onRecord, seed, layout), x = writerLane(mailbox, lane.sab, 0, layout);
  let accepted = 0, code = 0;
  const push = (src) => { code = x.lane.push(src, 0); if (code === 0) accepted++; };
  fill(buf, 0, 0, seed);
  push(buf);
  lane.cons.drain();
  fill(buf, 0, 1, seed);
  // watch() queues its first pass with one then(): run that callback at once instead.
  const then = Promise.prototype.then;
  const armNow = () => {
    Promise.prototype.then = function (fn) { Promise.prototype.then = then; fn(); };
    try { if (!lane.cons.watch()) throw new Error("watch() is false"); } finally { Promise.prototype.then = then; }
  };
  push(Object.defineProperty(Array.from(buf), 0, { get() { armNow(); return buf[0]; } }));
  Atomics.store(ctl, DONE, 1);
  const { cap, wake } = await watchRun(lane, ctl, S, performance.now(), () => {});
  const far = [{ tid: 1, sha, lane: x.lane.id, accepted, code, held: x.close() }], drained = Atomics.load(L.hdr(lane.sab), L.HEAD);
  const line = JSON.stringify({ cap, ms: 0, kept: 0, held: lane.close(), drained, main: { tid: 0, sha }, far, wake, ...S.tally() });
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
  const read = (report, want) => judge(id, { code: 0, signal: null, lines: [JSON.stringify(report)] }, want);
  const claims = async (_, v) => read(await c5Forced(v), { ...v, ...C5_FORCED });
  const { correct, mutant } = B, force = id === "C10-r" ? forcedWake : id === "C5-r" ? claims : forced;
  const [faulty, sound] = { "C1-r": ["missing 1 dup 0 torn 0 stop 0/0", "missing 0 dup 0 torn 0 stop 0/0"],
    "C2-r": ["stale 2 torn 1 first 0", "stale 0 torn 0 first -1"],
    "C10-r": ["delivered 1 of 2, rescue 1, then 2", "no rescue"],
    "C5-r": ["job 0 ran 2 times, extra runs 8, runs 8+8", "runs 4+4"] }[id];
  must("forced mutant", await force(id, mutant, seed), "fired", faulty);
  must("forced correct", await force(id, correct, seed), "clean", sound);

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
  if (id === "C10-r") {
    const row = (what, want, signal, n, wake, o) => {
      const line = JSON.stringify({ cap: false, ms: 0, kept: 0, held: 0, drained: n, delivered: n, foreign: 0, main: { tid: 0, sha: "s" },
        far: [w(1, { accepted: n, ...o })], wake });
      must("canned C10-r " + what, judge(id, { code: 0, signal: null, lines: [line] }, { sha: "s", lanes: [0], fault: false, ops: 1000 }), want, signal);
    };
    const ack = new Int32Array(8), s10 = SPEC[id].sink(4, 0, ack), rec = new Int32Array(layoutOf(id).words);    // ok, last word wrong, stale, ok
    for (const [n, k, x] of [[0, 0, 0], [1, rec.length - 1, 1], [1, 0, 0], [3, 0, 0]]) { rec.fill(c2Stamp(0, n)); rec[k] ^= x; s10.onRecord(rec, 0); }
    const got10 = JSON.stringify({ ...s10.tally(), ack: ack[ACK] }), want10 = '{"delivered":4,"foreign":2,"ack":4}';
    if (got10 !== want10) throw new Error("self-check C10-r sink: " + got10 + ", not " + want10);
    const full = { code: 1 }, at = (o) => ({ at: 899, m: 900, woke: 1, after: 900, ...o });
    row("clean", "clean", "no rescue", 1000, null);
    row("fired at 900 of 1000 ops", "fired", "delivered 899 of 900, rescue 1, then 900", 900, at(), full);
    row("late", "INVALID", "late: delivered 900 of 900, rescue -1, then 900", 900, at({ at: 900, woke: -1 }), full);
    row("no waiter, then delivered", "INVALID", "no waiter asleep: delivered 899 of 900, rescue 0, then 900", 900, at({ woke: 0 }), full);
    row("not delivered after", "INVALID", "not delivered after the rescue: delivered 899 of 900, rescue 1, then 899", 899, at({ after: 899 }),
      { ...full, accepted: 900 });
    row("one accepted too many", "INVALID", "op count 901, delivered 900, stop 1, delivered 899 of 900, rescue 1, then 900", 900, at(),
      { ...full, accepted: 901 });
    row("rescued, stop 4", "INVALID", "op count 900, delivered 900, stop 4, delivered 899 of 900, rescue 1, then 900", 900, at(), { code: 4 });
    row("clean but short", "INVALID", "op count 900, delivered 900, stop 0", 900, null);
  }
  if (id === "C5-r") await c5SelfCheck({ must, judge: read, run: (v, n) => oneRun(id, v, n, seed), B });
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

  const kinds = kindsOf([["late: x", "retired"], ["stuck: x", "retired"], ["late: y", "retired"], ["late: z", "INVALID"],
    ["accepted 1+2, x", "retired"]].map(([signal, state]) => ({ state, signal })));
  const kindLine = lastLine(id, { fired: 96, retired: 4, invalid: 0 }, { fired: 0, invalid: 0 }, G4_RUNS, "x", kinds);
  if (!kindLine.endsWith(": mutant fired 96/100, retired 4 (late 2, stuck 1), correct fired 0/100, INVALID 0 -- x") ||
    kindsOf([{ state: "fired", signal: "x" }]) !== "") throw new Error("self-check canned kinds: '" + kindLine + "'");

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

function usage(why) { log("mb-firing: " + why + "\nusage: --control C1-r|C2-r|C10-r|C5-r [--runs 1..100] [--ops even 1000..300000] [--out file]"); return 64; }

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
    const B = await builds(id, dir);
    emit({ type: "prov", control: id, ...start, host: cpus()[0]?.model ?? "unknown", cores: cpus().length || "unknown",
      cacheLine: process.platform === "darwin" ? ask("sysctl", ["-n", "hw.cachelinesize"]) : ask("getconf", ["LEVEL1_DCACHE_LINESIZE"]),
      os: process.platform + " " + release() + " " + process.arch, node: process.version, v8: process.versions.v8,
      lock: process.env.QUIET_LOCK_HOST ?? "unknown", lockWhy: process.env.QUIET_LOCK_WHY ?? "unknown",
      runner: sha256(readFileSync(SELF)), ...(id === "C5-r" ? { part: c5Sha() } : {}),
      engine: B.correct.sha, mutant: B.mutant.sha, mutantName: B.name, anchors: B.anchors,
      seed: base, seedFormula: "(seed + Math.imul(run, 0x9E3779B1)) | 0", N, ops,
      CAP: layoutOf(id).capacity, W: layoutOf(id).words });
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
  log(lastLine(id, mutant, correct, N, text, kindsOf(rows)));
  return left.dirs !== 0 ? 1 : invalid > 0 ? 2 : 0;
}

if (!isMainThread) await fireWorker(workerData);
else if (process.argv[2] === "--child") await fireChild(JSON.parse(process.argv[3]));
else {
  try { process.exitCode = await cli(process.argv.slice(2)); } catch (e) { log("mb-firing: " + e.message); process.exitCode = 1; }
}
