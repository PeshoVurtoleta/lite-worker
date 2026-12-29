// test/torture.mjs -- node --expose-gc test/torture.mjs
//
// The lite-worker torture suite. Runs thirty-one tiers in order; prints exactly
// "ok" to stdout on success (exit 0) and a diagnostic + exit 1 on any failure.
// Tier progress and the gate summary go to stderr so stdout stays clean.
// Two child processes take the readings that need V8 flags (this file, entry mode
// "retention" or "gc"). The retention readings of T3, T6, T9, M9, MF and M15 are taken with
// no JIT; T3 starts that child, and their lines appear there. T6 starts the other one, for T6 GC
// and for the GC lanes of M9 and M15, and their lines appear under T6.
//
// Tiers: T0 (channel laws), T1 (degenerate layouts), T2 (lifecycle abuse), T3
// (real-thread seqlock, W1), T4 (adversarial backpressure, W2), T5 (differential
// fuzz, W1), T6 (zero-retention gate, and T6 GC: no collection in 4,000,000 frames of the
// shared mode), T7 (soak + conservation + leak), T8 (lite-gl LAYOUT conformance, W2), T9
// (controls), MP (behavioural parity of the live Worker.js against the frozen 1.4.0 copy +
// its golden trace, with its own in-process dropped++ mutant control and a retention pass -- see
// torture/parity-trace.mjs), then the mailbox tiers (decisions/0003, see
// torture/mailbox.mjs): M1 (L1 uncontended, main + 1 real worker, 4 lanes),
// M3 (mb-layout conformance + L3 wrap at 2^31 and 2^30), M4 (L4 slow consumer, FULL
// accounting, retention), M5 (L5, both directions: a producer thread that exits
// mid-record, and a consumer thread that exits inside onRecord), M6 (L6: every
// record of a slab lane stamped and checked in its callback, a producer on a real
// thread, then a held slot and a sealed lane, with the headFirst / sealFrees SPLICE
// controls on main's consumer; torture/mb-stamp.mjs), M7 (L7:
// three real threads in turn on one WorkerHandle with the same lane ids, then 4096
// spawn / terminate cycles that must leave no consumer, SAB or lw:mb listener
// behind; torture/mailbox-respawn.mjs) and
// M8 (L8: the fallback under load, offers refused by a real consumer thread, the
// C8 / C11 controls) -- M5 and M8 are in torture/mailbox-death.mjs --, FT (frameChannel
// readInto() against a real producer thread, with two builds that must tear on arm64,
// one of them on every CPU; torture/frame-tear.mjs), M2 (L2 fan-in /
// fan-out, main + 4 real workers, 8 lanes, and the C1-s / C2-s MODEL controls;
// torture/mailbox-fan.mjs), M9 (L9: retention in main + 4 workers on a fixed and a
// slab lane with C9 / C9w, in the retention child; GC events counted in main + 1 worker, in
// the gc child; torture/mailbox-alloc.mjs), M10 (L10: bursts into a consumer that wakes by
// watch(), into one that drains by itself, and into a watched slab lane, on one thread;
// then a worker producer and a worker consumer under watch(); no burst may leave a
// waiter asleep; with C10-s; torture/mb-wake.mjs), M11 (mpmc() under a race: main and 4 real
// threads over every wrap of the ring, recoveries against the claims, the two CAS on DEQ in
// scripted orders; torture/mq-race.mjs), M12 (mpmc() in scripted orders: a real thread is held,
// or ends, at one exact step of a job, a recovery or a wake-up; torture/mq-script.mjs), M13 (the
// deaths of mpmc(): a worker lost at every step of a job, 7 soaks of 12 deaths, and nothing of
// an old memory left after a recovery or dispose(); torture/mq-death.mjs), MF (mpmc() without
// shared memory: what a job leaves behind on main and on the worker's end, in the retention
// child; 64 queues from join to dispose(); 4 real threads that exit, are terminated, leave or stop, each job settled
// once; with eight controls; torture/mpmc-fallback.mjs), M14 (mpmc() without shared memory, all
// its rules at once: a ledger on main is compared with the queue after every message, on real
// threads, with posts that throw, workers that leave or die and jobs given up;
// torture/mq-fallback.mjs), M15 (mpmc() on shared memory: retention in main + 4 workers, in the
// retention child, and no collection in 4,000,000 jobs or calls, in the gc child, each with
// controls; torture/mq-alloc.mjs), MC (the
// C3 / C3c / C4 SPLICE controls with their twins), MO (the thread-order checker:
// two threads stepped through every order of their atomic calls and posts, up to a
// bound on forced switches, posts that throw included, with its own controls;
// torture/mb-orders.mjs, `npm run orders` for the long rows) and MQO (every order of small mpmc()
// scenarios, recovery included, by a walk over a rewritten copy of its text, with its own
// controls; torture/mq-orders.mjs, its --long for the long rows).
// No pending placeholders remain.
//
// Every gate ships a T9 control that MUST report failure; a gate that cannot
// fail is decorative (W-01 was the limiting case -- a gate that never ran).

import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { Worker as NodeWorker } from "node:worker_threads";
import { PerformanceObserver, constants as perfConstants } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import { measureOps, VERSION as PROFILER } from "@zakkster/lite-gc-profiler";
import { defineWorker, frameChannel } from "../Worker.js";
import {
  mockRegistry,
  syncPair,
  pair,
  xorshift32,
  settle,
  retention,
  jitWhy,
  pinWhy,
  passed,
  makeTracker,
  NOOP_CLEANUP,
  nodeThreadTransport,
} from "./torture/harness.mjs";
import { mpTier, splice, importText } from "./torture/parity-trace.mjs";
import { m1Tier, m3Tier, m4Tier, mcTier } from "./torture/mailbox.mjs";
import { m5Tier, m8Tier } from "./torture/mailbox-death.mjs";
import { m6Tier } from "./torture/mb-stamp.mjs";
import { m7Tier } from "./torture/mailbox-respawn.mjs";
import { ftTier } from "./torture/frame-tear.mjs";
import { m2Tier } from "./torture/mailbox-fan.mjs";
import { m9Retention, m9Models, m9Gc, t6Gc } from "./torture/mailbox-alloc.mjs";
import { m10Tier } from "./torture/mb-wake.mjs";
import { m11Tier } from "./torture/mq-race.mjs";
import { m12Tier } from "./torture/mq-script.mjs";
import { m13Tier } from "./torture/mq-death.mjs";
import { moTier } from "./torture/mb-orders.mjs";
import { mqoTier } from "./torture/mq-orders.mjs";
import { mfRetention, mfTier } from "./torture/mpmc-fallback.mjs";
import { m14Tier } from "./torture/mq-fallback.mjs";
import { m15Retention, m15Models, m15Gc } from "./torture/mq-alloc.mjs";

// harness.mjs shadows the global URL with a Blob-URL mock, so resolve the entry
// path via import.meta.resolve rather than `new URL(...)`.
const THREAD_ENTRY = fileURLToPath(import.meta.resolve("./torture/thread-entry.mjs"));
const SELF = fileURLToPath(import.meta.url);

const log = (s) => process.stderr.write(s + "\n");

const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";
const LEAK_CYCLES = 4096;

// T6's reading, shared by its real-thread copy in T3 and two controls in T9. The window is long on purpose: a kept Set
// allocates only when it grows, so a short window can read near 0 (LEDGER D9).
const T6_WINDOW = { ops: 100000, warmup: 2000, stabilize: true };
// No limit on collections here, nor in any other measureOps() gate: maxMajorsPerKOp reads a summary that is taken before
// the gc entries arrive, so it always read 0 and could not fail (an op that calls gc() passed it). And V8 runs a major
// collection when it wants to: where an op allocates, its number is only reported (MF). Where nothing is allocated, it is judged (T6 GC).
const T6_LIMITS = { maxBytesPerOp: 8 };
const perOp = (b) => (b === null ? "n/a" : b.toFixed(2));   // null: no reading, which is not 0

// Gate metrics collected by T6/T7 for the summary line. Its gc numbers are T6 GC's.
const metrics = {
  leakSize: 0, findings: 0, warnings: 0,
  bytesPerOp: null,                            // until T6 has passed
};

// Shared gate predicates -- used by the real tiers AND by the T9 controls, so
// the control exercises the exact check the tier relies on.
const boundedOk = (inFlight, count) => inFlight <= count;
const conservationOk = (free, count) => free === count;
// Transferable-ring conservation at rest: every one of the `count` distinct
// buffers is either free to write or held by the consumer as display -- none
// leaked, none duplicated. Used by the T4 tier AND the T9 leaking-pool control.
const poolConservedOk = (free, held, count) => free + held === count;
// Consumer telemetry parity: the transfer-ring `received` counter must equal the
// frames delivered to onFrame AND the frames the producer sent -- one arrival per
// hop, none lost, duplicated, or miscounted. Used by the T4 tier AND the T9
// stubbed-telemetry control.
const receivedOk = (received, delivered, sent) => received === delivered && delivered === sent;
// A leak that T6's gate must catch: only "fail" is caught. "inconclusive" is not a failing control.
const caught = (rep) => rep.verdict === "fail";

function fail(msg, op) {
  const e = new Error(msg);
  e.seed = SEED;
  if (op !== undefined) e.op = op;
  return e;
}

// ---------------------------------------------------------------------------
// The children, each this file in an entry mode (childMain(), at the end). "retention": every retention() reading
// of this suite, with no JIT (why: retention(), harness.mjs); T3's T6 leg starts it. "gc": T6 GC and the GC lanes of M9
// and M15, with the JIT on and the new space pinned (why: mailbox-alloc.mjs); T6 starts it. The parent starts each one
// once, proves that its report is complete, and each tier then throws its own gate's reason.
// ---------------------------------------------------------------------------
const CHILD_MS = 240000;
// What each child must report. Literals of their own, so that a gate missing in a child's registry is seen.
const GATES = [
  ["T3 T6-real shared", "pass"],
  ["T6 transfer", "pass"],
  ["T6 shared", "pass"],
  ["U2 moved shared", "pass"],
  ["U2 past 2^31 shared", "pass"],
  ["T9 read", "fail"],
  ["T9 Set", "fail"],
  ["T9 12 B/op", "fail"],
  ["M9 L9", "30+2"],
  ["MF kept", "3+3"],
  ["M15 L9", "10+5"],
];
// `under` = the tier that starts it. Every child has --expose-gc too.
const CHILDREN = {
  retention: { under: "T3", flags: ["--no-opt", "--no-maglev", "--no-sparkplug"], gates: GATES },
  gc: { under: "T6", flags: ["--max-semi-space-size=1"], gates: [["T6 GC", "2+4"], ["M9 GC", "18+4"], ["M15 GC", "10+4"]] },
  none: { under: "T9", flags: [], gates: [] },   // T9's control: no such entry mode, so the child must exit 1
};

/** Why a spawnSync() result is not a complete report of `gates`; "" = it is. A gate's own reason is for its tier. */
function childWhy(r, gates) {
  if (r.error?.code === "ETIMEDOUT") return "not done in " + CHILD_MS / 1000 + " s (FAIL timeout)";
  if (r.error) return "spawn error " + r.error.code;
  if (r.signal !== null) return "died by " + r.signal;
  if (r.status !== 0) return "exit " + r.status;
  if (r.stdout === "") return "no report";
  let rep = null;
  try { rep = JSON.parse(r.stdout); } catch { /* the next line says it */ }
  if (!Array.isArray(rep?.gates)) return "not a JSON report: " + r.stdout.slice(0, 60);
  if (rep.seed !== SEED) return "seed " + rep.seed + ", not " + SEED;
  const missing = gates.filter(([name]) => !rep.gates.some((g) => g.name === name)).map(([name]) => name);
  if (missing.length !== 0 || rep.gates.length !== gates.length) {
    return rep.gates.length + " of " + gates.length + " gates reported, missing " + (missing.join(", ") || "none");
  }
  for (const [name, want] of gates) {
    const g = rep.gates.find((x) => x.name === name);
    if (g.why === "" && g.got !== want) return name + " reported '" + g.got + "', not '" + want + "'";
  }
  return "";
}

function runChild(mode) {
  if (process.argv[2] !== undefined) throw fail(mode + " child: not started, this process is a child (no recursion)");
  const { under, flags, gates: want } = CHILDREN[mode], t0 = Date.now();
  const r = spawnSync(process.execPath, ["--expose-gc", ...flags, SELF, mode],
    { stdio: ["ignore", "pipe", "inherit"], encoding: "utf8", timeout: CHILD_MS, killSignal: "SIGKILL" });
  const why = childWhy(r, want);
  if (why !== "") throw fail(mode + " child: " + why);
  const { gates } = JSON.parse(r.stdout);
  log("    " + under + " " + mode + " child: " + gates.length + " of " + want.length + " gates reported in " +
    ((Date.now() - t0) / 1000).toFixed(1) + " s");
  return gates;
}

const reports = {};   // by mode
/** One gate of a child, by name; the first call of a mode runs that child. Throws the gate's own reason. */
function gate(name, mode = "retention") {
  reports[mode] ??= runChild(mode);
  const g = reports[mode].find((x) => x.name === name);
  g.asked = true;
  if (g.why !== "") throw fail(g.why);
  return g;
}

// ---------------------------------------------------------------------------
// T0 -- channel laws: latest-wins, bounded, pool conservation.
// ---------------------------------------------------------------------------
async function t0() {
  // Latest-wins: N produces, M<N reads -> the consumer holds the newest, and
  // every superseded-unread frame is counted as dropped.
  {
    const [pt, ct] = syncPair(false);
    const count = 2, N = 64;
    const prod = frameChannel(pt, 4, { role: "producer", capacity: 4, count });
    const cons = frameChannel(ct, 4, { role: "consumer", capacity: 4, count });
    let v = 0;
    const fill = (f) => { f[0] = v; };
    for (let i = 1; i <= N; i++) { v = i; prod.produce(fill); }
    const got = cons.read();
    if (!got || got[0] !== N) throw fail("T0 latest-wins: consumer did not hold the newest frame (" + (got && got[0]) + " != " + N + ")");
    if (cons.dropped !== N - 1) throw fail("T0 latest-wins: dropped=" + cons.dropped + " != " + (N - 1));
    prod.dispose(); cons.dispose();
  }

  // Bounded + conservation: with synchronous delivery in-flight is 0 at rest,
  // so after the first frame arrives the consumer holds exactly one buffer and
  // free == count-1 forever -- free never exceeds count, the pool never grows.
  for (const count of [2, 3, 8]) {
    const [pt, ct] = syncPair(false);
    const prod = frameChannel(pt, 2, { role: "producer", capacity: 8, count });
    const cons = frameChannel(ct, 2, { role: "consumer", capacity: 8, count });
    let v = 0;
    const fill = (f) => { f[0] = v; };
    for (let i = 0; i < 2000; i++) {
      v = i; prod.produce(fill);
      if (!boundedOk(prod.free, count)) throw fail("T0 bounded: free=" + prod.free + " > count=" + count, i);
      if (prod.free !== count - 1) throw fail("T0 conservation: free=" + prod.free + " != count-1 (" + (count - 1) + ")", i);
      if ((i & 7) === 0) cons.read();
    }
    prod.dispose(); cons.dispose();
    if (prod.free !== 0) throw fail("T0: dispose did not zero free (" + prod.free + ")");
  }

  // Mode-parity: shared mode drops in place but still counts dropped, and
  // latest-wins holds identically.
  if (SAB_OK) {
    const [pt, ct] = syncPair(true);
    const count = 4;
    const prod = frameChannel(pt, 8, { role: "producer", capacity: 4, count });
    const cons = frameChannel(ct, 8, { role: "consumer", capacity: 4, count });
    if (prod.mode !== "shared" || cons.mode !== "shared") throw fail("T0 parity: shared negotiation failed");
    let v = 0;
    const fill = (f) => { f[0] = v; };
    // Seed lastFrame with one read; shared mode counts drops as the FRAMES delta
    // between consecutive reads, so a read must precede the burst.
    v = 1; prod.produce(fill); cons.read();
    for (let i = 2; i <= 300; i++) { v = i; prod.produce(fill); }
    const got = cons.read();
    if (!got || got[0] !== 300) throw fail("T0 parity: shared consumer not latest (" + (got && got[0]) + ")");
    if (cons.dropped <= 0) throw fail("T0 parity: shared mode did not count drops");
    if (prod.free !== count) throw fail("T0 parity: shared producer free != count");
    prod.dispose(); cons.dispose();
  }
}

// ---------------------------------------------------------------------------
// T1 -- degenerate layouts and payloads. Pin the actual answer: a throw is a
// valid contract, silent garbage is not.
// ---------------------------------------------------------------------------
async function t1() {
  const throwsSync = (fn, match) => {
    try { fn(); return false; }
    catch (e) { return match ? String(e.message).includes(match) : true; }
  };
  const [pt] = syncPair(false);
  const [tt] = syncPair(true);
  const P = (layout, opts) => frameChannel(pt, layout, Object.assign({ role: "producer" }, opts));
  const PT = (layout, opts) => frameChannel(tt, layout, Object.assign({ role: "producer" }, opts));

  // stride edge cases
  if (!throwsSync(() => P(0, { capacity: 4 }), "stride")) throw fail("T1: stride 0 did not throw");
  if (!throwsSync(() => P(-1, { capacity: 4 }), "stride")) throw fail("T1: stride -1 did not throw");
  if (!throwsSync(() => P(NaN, { capacity: 4 }), "stride")) throw fail("T1: stride NaN did not throw");
  // stride 1.5 truncates via |0 to 1 -- documented, no throw
  {
    const p = P(1.5, { capacity: 4 });
    if (p.stride !== 1) throw fail("T1: stride 1.5 did not truncate to 1 (" + p.stride + ")");
    p.dispose();
  }

  // capacity edge cases
  if (!throwsSync(() => P(8, { capacity: 0 }), "capacity")) throw fail("T1: capacity 0 did not throw");
  if (!throwsSync(() => P(8, { capacity: -1 }), "capacity")) throw fail("T1: capacity -1 did not throw");
  if (!throwsSync(() => P(8, { capacity: NaN }), "capacity")) throw fail("T1: capacity NaN did not throw");
  if (!throwsSync(() => P(8, {}), "capacity")) throw fail("T1: missing capacity did not throw");

  // count clamps to a minimum of 2
  for (const c of [0, 1, -3]) {
    const p = P(4, { capacity: 4, count: c });
    if (p.count !== 2) throw fail("T1: count " + c + " did not clamp to 2 (" + p.count + ")");
    p.dispose();
  }

  // mode edge cases
  if (!throwsSync(() => P(4, { capacity: 4, mode: "nope" }), "mode")) throw fail("T1: unknown mode did not throw");

  // {bytes} edge cases
  if (!throwsSync(() => P({ bytes: 0 }), "byte")) throw fail("T1: {bytes:0} did not throw");
  if (!throwsSync(() => P({ bytes: -4 }), "byte")) throw fail("T1: {bytes:-4} did not throw");
  {
    // {bytes:7} -- odd, non-multiple-of-4: a byte channel uses Uint8Array views,
    // which need no alignment, so it is valid and byteLength is exactly 7.
    const p = P({ bytes: 7 });
    if (p.kind !== "bytes" || p.byteLength !== 7) throw fail("T1: {bytes:7} mis-shaped (kind=" + p.kind + " len=" + p.byteLength + ")");
    p.dispose();
  }
  if (SAB_OK) {
    // Non-multiple-of-4 bytes in shared mode: the Int32 header is aligned at 0;
    // slot views are Uint8Array, so odd slot offsets are still legal.
    const p = PT({ bytes: 6 }, { mode: "shared" });
    if (p.mode !== "shared" || p.byteLength !== 6) throw fail("T1: shared {bytes:6} mis-shaped (mode=" + p.mode + " len=" + p.byteLength + ")");
    p.dispose();
  }

  // garbage layout
  if (!throwsSync(() => P("nope", {}))) throw fail("T1: garbage layout did not throw");
  if (!throwsSync(() => P(4, { capacity: 4, role: undefined }), "role")) throw fail("T1: missing role did not throw");
}

// ---------------------------------------------------------------------------
// T2 -- lifecycle abuse. Every out-of-band call is a no-op or a reject, never a
// crash; 4096 spawn/destroy cycles retain zero Blob URLs and zero live workers.
// ---------------------------------------------------------------------------
async function t2() {
  const rejects = async (fn, match) => {
    try { await fn(); return false; } catch (e) { return match ? String(e.message).includes(match) : true; }
  };
  const noop = (fn) => { try { fn(); return true; } catch { return false; } };

  // before spawn
  {
    const h = defineWorker((ctx) => { ctx.on("x", () => {}); });
    if (!noop(() => h.send(new Uint8Array([1])))) throw fail("T2: send before spawn threw");
    if (!noop(() => h.post("x", 1))) throw fail("T2: post before spawn threw");
    if (!(await rejects(() => h.call("x"), "spawn"))) throw fail("T2: call before spawn did not reject");
    h.destroy();
  }

  // after terminate (handle stays re-spawnable)
  {
    const h = defineWorker((ctx) => { ctx.on("x", () => {}); }).spawn();
    h.terminate();
    if (!noop(() => h.send(new Uint8Array([1])))) throw fail("T2: send after terminate threw");
    if (!noop(() => h.post("x", 1))) throw fail("T2: post after terminate threw");
    if (!(await rejects(() => h.call("x"), "spawn"))) throw fail("T2: call after terminate did not reject");
    if (!noop(() => h.terminate())) throw fail("T2: double terminate threw");
    h.spawn();
    if (!h.spawned) throw fail("T2: respawn after terminate failed");
    h.destroy();
  }

  // after destroy (idempotent)
  {
    const h = defineWorker((ctx) => { ctx.on("x", () => {}); }).spawn();
    h.destroy();
    if (!noop(() => h.destroy())) throw fail("T2: double destroy threw");
    if (!noop(() => h.send(new Uint8Array([1])))) throw fail("T2: send after destroy threw");
    if (!noop(() => h.post("x", 1))) throw fail("T2: post after destroy threw");
    if (!(await rejects(() => h.call("x"), "destroyed"))) throw fail("T2: call after destroy did not reject");
  }

  // call in-flight across terminate rejects
  {
    const h = defineWorker((ctx) => { ctx.on("hang", () => undefined); }).spawn();
    const p = h.call("hang");
    const r = rejects(() => p, "terminated");
    h.terminate();
    if (!(await r)) throw fail("T2: in-flight call across terminate did not reject");
    h.destroy();
  }

  // 4096 spawn/terminate/destroy cycles -- no retained URLs, no live workers.
  for (let i = 0; i < LEAK_CYCLES; i++) {
    const h = defineWorker((ctx) => { ctx.on("noop", () => {}); });
    h.spawn();
    h.terminate();
    h.destroy();
    if (mockRegistry.liveUrls() !== 0) throw fail("T2: Blob URL retained mid-cycle (" + mockRegistry.liveUrls() + ")", i);
  }
  if (mockRegistry.liveWorkers() !== 0) throw fail("T2: " + mockRegistry.liveWorkers() + " workers left alive after " + LEAK_CYCLES + " cycles");
  if (mockRegistry.liveUrls() !== 0) throw fail("T2: " + mockRegistry.liveUrls() + " Blob URLs retained after " + LEAK_CYCLES + " cycles");
}

// ---------------------------------------------------------------------------
// Real-thread scaffolding for T3/T5/T6-real. These tiers spin an ACTUAL
// node:worker_threads Worker running lite-worker's serialized WORKER_RUNTIME +
// makeFrameChannel UNCHANGED (via defineWorker()._source, the real serializer)
// over installSelfShim -- so the seqlock is exercised against a real writer on a
// second OS thread, not an in-process mock (W-04/W-05).
// ---------------------------------------------------------------------------

// The real, unmodified serialized worker source for a producer body.
function realSource(producerFn) { return defineWorker(producerFn)._source; }

// Pump the event loop until pred() is truthy or the timeout elapses. setImmediate
// yields so worker.on("message") deliveries (the SAB handshake, acks) can land.
function waitFor(pred, timeoutMs, label) {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      if (pred()) return resolve();
      if (Date.now() - start > timeoutMs) return reject(fail(label + ": timed out after " + timeoutMs + "ms"));
      setImmediate(tick);
    };
    tick();
  });
}

// Spin a real worker running `source`, wire a main-side transport, and build a
// shared-mode consumer over it. Returns handles; caller drives + must terminate.
function spawnRealConsumer(source, layout, count) {
  const worker = new NodeWorker(THREAD_ENTRY, { workerData: { source } });
  let werr = null;
  worker.on("error", (e) => { werr = e; });
  const transport = nodeThreadTransport(worker);
  const cons = frameChannel(transport, layout, { role: "consumer", mode: "shared", count });
  return { worker, transport, cons, err: () => werr };
}

// --- t3Producer: hostile writer. Publishes as fast as it can, forever; every
// lane of every frame carries the same monotonically-increasing id, so a torn
// read is detectable as a lane that disagrees with lane 0. Main terminates it.
function t3Producer(ctx) {
  ctx.on("go", function (cfg) {
    var chan = ctx.frameChannel(
      { stride: cfg.stride, capacity: cfg.capacity },
      { role: "producer", mode: "shared", count: cfg.count }
    );
    var lanes = cfg.stride * cfg.capacity;
    var id = 0;
    var fill = function (view) {
      var v = id % 16777216;           // stay exact in Float32 (< 2^24)
      for (var k = 0; k < lanes; k++) view[k] = v;
    };
    for (;;) { id++; chan.produce(fill); }
  });
}

// --- t5Producer: lockstep. Publishes exactly the value main asks for and acks,
// so at read time the "newest published" oracle is known precisely.
function t5Producer(ctx) {
  var chan = null, lanes = 0, pv = 0;
  var fill = function (view) { for (var k = 0; k < lanes; k++) view[k] = pv; };
  ctx.on("init", function (cfg) {
    chan = ctx.frameChannel(
      { stride: cfg.stride, capacity: cfg.capacity },
      { role: "producer", mode: "shared", count: cfg.count }
    );
    lanes = cfg.stride * cfg.capacity;
    ctx.post("ready", 1);
  });
  ctx.on("prod", function (d) { pv = d.v; chan.produce(fill); ctx.post("ack", d.n); });
}

// --- transferProducer: real transferable-ring producer for the T6-real check.
// Floods the ring; the consumer recycles buffers back. Paced on the microtask
// queue so recycles are processed (the pool bounds it to `count` in flight).
function transferProducer(ctx) {
  ctx.on("go", function (cfg) {
    var chan = ctx.frameChannel(
      { stride: cfg.stride, capacity: cfg.capacity },
      { role: "producer", mode: "transfer", count: cfg.count }
    );
    var id = 0;
    var fill = function (view) { view[0] = id; };
    var pump = function () {
      while (chan.produce(fill)) { id++; }
      setTimeout(pump, 0);
    };
    pump();
  });
}

// Run a hostile-writer session: hammer read()/readInto() against `source` for up
// to `target` ops (or the wall-clock deadline). Returns { ops, snaps, bad, torn }
// where `bad` counts readInto snapshots whose lanes disagreed (a leaked tear).
async function runHostile(source, cfg, target, timeoutMs) {
  const lanes = cfg.stride * cfg.capacity;
  const layout = { stride: cfg.stride, capacity: cfg.capacity };
  const { worker, transport, cons, err } = spawnRealConsumer(source, layout, cfg.count);
  transport.post("go", { stride: cfg.stride, capacity: cfg.capacity, count: cfg.count });
  try {
    await waitFor(() => cons.shared || err(), 8000, "runHostile shared handshake");
  } catch (e) { await worker.terminate(); throw e; }
  if (err()) { await worker.terminate(); throw err(); }
  if (!cons.shared) { await worker.terminate(); throw fail("consumer never negotiated shared mode over the real thread"); }

  const dst = new Float32Array(lanes);
  const deadline = Date.now() + timeoutMs;
  let ops = 0, bad = 0, snaps = 0;
  while (ops < target) {
    if (cons.readInto(dst)) {
      snaps++;
      const v0 = dst[0];
      for (let k = 1; k < lanes; k++) { if (dst[k] !== v0) { bad++; break; } }
    }
    cons.read(); // live-view fast path; also drives torn on an odd SEQ
    ops++;
    if ((ops & 8191) === 0 && Date.now() > deadline) break;
  }
  const torn = cons.torn;
  cons.dispose();
  await worker.terminate();
  return { ops, snaps, bad, torn };
}

// ---------------------------------------------------------------------------
// T3 -- REAL two-thread SAB seqlock under a hostile writer (W-04/W-05). Proves
// readInto never leaks a torn frame, that torn > 0 under a genuine race (the
// metamorphic opposite of W-05's always-zero), the W-06 live-view boundary
// (light), and that the consumer read path retains ~0 over a real transfer.
// ---------------------------------------------------------------------------

// T6 over the real thread (shared mode), in the retention child: once the SAB is attached the consumer read path is
// fully synchronous (Atomics on shared memory, no messaging), so measureOps CAN gate it -- and the data genuinely
// crosses an OS thread. A hostile producer keeps flooding on its own core during the measurement.
async function t3Real() {
  const cfg = { stride: 8, capacity: 256, count: 2 };
  const layout = { stride: cfg.stride, capacity: cfg.capacity };
  const { worker, transport, cons, err } = spawnRealConsumer(realSource(t3Producer), layout, cfg.count);
  try {
    transport.post("go", cfg);
    await waitFor(() => cons.shared || err(), 8000, "T3 T6-real shared handshake");
    if (err()) throw err();
    if (!cons.shared) throw fail("T3 T6-real shared: consumer never negotiated shared mode over the real thread");
    const dst = new Float32Array(cfg.stride * cfg.capacity);
    const roundTrip = () => { cons.read(); cons.readInto(dst); };
    const { m, rep, n } = retention(roundTrip, T6_WINDOW, T6_LIMITS);
    log("    T3 T6-real(shared): " + perOp(m.bytesPerOp) + " B/op over a real thread, verdict=" + rep.verdict + " n=" + n);
    if (!passed(rep)) throw fail("T3 T6-real shared: retention gate " + rep.verdict + " over a real thread (n=" + n + ")");
    return { m, rep };
  } finally {
    cons.dispose();
    await worker.terminate();
  }
}

async function t3() {
  if (!SAB_OK) throw fail("T3: SharedArrayBuffer unavailable -- cannot prove the seqlock");

  const cfg = { stride: 8, capacity: 64, count: 2 };
  const r = await runHostile(realSource(t3Producer), cfg, 1e6, 25000);
  log("    T3 hostile: ops=" + r.ops + " readInto-snaps=" + r.snaps + " torn=" + r.torn + " torn-frames-leaked=" + r.bad);
  if (r.ops < 1e6) log("    T3 NOTE: hostile ops capped at " + r.ops + " by wall-clock (target 1e6)");
  if (r.bad !== 0) throw fail("T3: readInto leaked " + r.bad + " torn frame(s) across a real thread -- the seqlock is BROKEN");
  if (r.torn <= 0) throw fail("T3: torn stayed 0 under a genuine race -- seqlock accounting is suspect, investigate Worker.js");

  // W-06 (light): read()'s live view is coherent for exactly count-1 publishes
  // and is overwritten on the count-th. Single-threaded shared; the full pinning
  // (both modes, by name, with docs) is W2's scope -- this is just a boundary
  // spot-check while the shared path is warm.
  {
    const [pt, ct] = syncPair(true);
    const prod = frameChannel(pt, { stride: 4, capacity: 1 }, { role: "producer", mode: "shared", count: 2 });
    const cons = frameChannel(ct, { stride: 4, capacity: 1 }, { role: "consumer", mode: "shared", count: 2 });
    if (cons.mode !== "shared") throw fail("T3 W-06: shared negotiation failed");
    prod.produce((f) => { f[0] = 100; });
    const held = cons.read();                 // live view over slots[PUB]
    const v0 = held[0];
    prod.produce((f) => { f[0] = 200; });      // count-1 = 1 publish: still coherent
    const afterOne = held[0];
    prod.produce((f) => { f[0] = 300; });      // count-th publish: reuses the held slot
    const afterTwo = held[0];
    prod.dispose(); cons.dispose();
    if (v0 !== 100) throw fail("T3 W-06: initial live view = " + v0 + " != 100");
    if (afterOne !== 100) throw fail("T3 W-06: live view not coherent for count-1 publishes (" + afterOne + " != 100)");
    if (afterTwo !== 300) throw fail("T3 W-06: live view not overwritten on the count-th publish (" + afterTwo + " != 300)");
  }

  // T6 over the real thread (shared mode): t3Real(). This starts the retention child, so the lines of every gate in it
  // (T6, T9, M9 too) are printed here.
  gate("T3 T6-real shared");

  // T6 over the real thread (transfer mode): a real ArrayBuffer transfer per
  // frame. This is inherently ASYNC (postMessage both ways) and does NOT fit
  // measureOps's synchronous op model, so -- per the harness rule -- it is gated
  // with a heap delta across a fixed transfer count after settle(), not a faked
  // measureOps number. A real per-frame RETENTION would be 100+ B/op; the
  // transient view header is GC'd, so the post-settle delta must be near zero.
  {
    const tcfg = { stride: 8, capacity: 256, count: 3 };
    const worker = new NodeWorker(THREAD_ENTRY, { workerData: { source: realSource(transferProducer) } });
    let werr = null;
    worker.on("error", (e) => { werr = e; });
    const transport = nodeThreadTransport(worker);
    let received = 0;
    const cons = frameChannel(transport, { stride: tcfg.stride, capacity: tcfg.capacity }, {
      role: "consumer", mode: "transfer", count: tcfg.count, onFrame: () => { received++; }
    });
    transport.post("go", tcfg);
    try {
      await waitFor(() => received > 2000 || werr, 15000, "T3 T6-real transfer warmup");
    } catch (e) { await worker.terminate(); throw e; }
    if (werr) { await worker.terminate(); throw werr; }
    await settle();
    const base = process.memoryUsage().heapUsed;
    const start = received;
    const N = 20000;
    try {
      await waitFor(() => (received - start) >= N || werr, 20000, "T3 T6-real transfer soak");
    } catch (e) { await worker.terminate(); throw e; }
    const moved = received - start;
    await settle();
    const delta = process.memoryUsage().heapUsed - base;
    cons.dispose();
    await worker.terminate();
    if (werr) throw werr;
    if (cons.byteLength !== tcfg.stride * tcfg.capacity * 4) throw fail("T3 T6-real transfer: consumer byteLength drifted");
    log("    T3 T6-real(transfer): " + moved + " real transfers, heap delta " + (delta / 1024).toFixed(1) + " KiB (" + (delta / moved).toFixed(1) + " B/transfer, coarse)");
    if (delta > 1024 * 1024) throw fail("T3 T6-real transfer: heap grew " + (delta / 1024).toFixed(0) + " KiB over " + moved + " real transfers -- retention, not noise");
  }
}

// ---------------------------------------------------------------------------
// T5 -- differential fuzz across a REAL thread vs a plain oracle modelling the
// newest value published. Lockstep produce (acked) so the oracle is exact; mixed
// produce/read/readInto ops; every read must equal the oracle's newest (drops
// allowed). On divergence: TORTURE_SEED + op index for replay.
// ---------------------------------------------------------------------------
async function t5() {
  if (!SAB_OK) throw fail("T5: SharedArrayBuffer unavailable -- cannot fuzz the shared channel");

  const cfg = { stride: 8, capacity: 16, count: 2 };
  const lanes = cfg.stride * cfg.capacity;
  const { worker, transport, cons, err } = spawnRealConsumer(realSource(t5Producer), { stride: cfg.stride, capacity: cfg.capacity }, cfg.count);

  let ackResolve = null;
  transport.on("ack", () => { if (ackResolve) { const r = ackResolve; ackResolve = null; r(); } });
  let ready = false;
  transport.on("ready", () => { ready = true; });

  transport.post("init", cfg);
  try {
    await waitFor(() => (ready && cons.shared) || err(), 8000, "T5 init/handshake");
  } catch (e) { await worker.terminate(); throw e; }
  if (err()) { await worker.terminate(); throw err(); }
  if (!cons.shared) { await worker.terminate(); throw fail("T5: consumer never negotiated shared over the real thread"); }

  const rand = xorshift32(SEED ^ 0x5a5a5a5a);
  const dst = new Float32Array(lanes);
  let newest = -1, produces = 0, reads = 0, n = 0;
  const OPS = 100000;
  const deadline = Date.now() + 30000;

  const produce = (v) => new Promise((res) => { ackResolve = res; transport.post("prod", { v, n: ++n }); });

  let i = 0;
  try {
    for (; i < OPS; i++) {
      const roll = rand();
      if (newest < 0 || roll < 0.5) {
        const v = (i % 16000000) + 1;        // exact in Float32, always > 0
        await produce(v);
        if (err()) throw err();
        newest = v;
        produces++;
      } else if (roll < 0.75) {
        if (cons.readInto(dst)) {
          reads++;
          for (let k = 0; k < lanes; k++) {
            if (dst[k] !== newest) throw fail("T5 readInto: lane " + k + "=" + dst[k] + " != oracle newest " + newest, i);
          }
        }
      } else {
        const view = cons.read();
        if (view) {
          reads++;
          for (let k = 0; k < lanes; k++) {
            if (view[k] !== newest) throw fail("T5 read: lane " + k + "=" + view[k] + " != oracle newest " + newest, i);
          }
        }
      }
      if ((i & 8191) === 0 && Date.now() > deadline) break;
    }
  } finally {
    cons.dispose();
    await worker.terminate();
  }
  log("    T5: ops=" + i + " produces=" + produces + " reads=" + reads);
  if (i < OPS) log("    T5 NOTE: fuzz ops capped at " + i + " by wall-clock (target " + OPS + ")");
  if (produces === 0 || reads === 0) throw fail("T5: degenerate op mix (produces=" + produces + " reads=" + reads + ")");
}

// ---------------------------------------------------------------------------
// T6 -- zero-retention gate, both modes, plus the structural pool invariance a
// heap gate cannot substitute for. Both readings are taken in the retention child.
// T6 GC, in the gc child: the shared mode allocates nothing (torture/mailbox-alloc.mjs).
// What it cannot see: the code judged for retention is the interpreter's, and what a frame
// of the transfer mode allocates and drops (it makes a new view on each side, by design).
// ---------------------------------------------------------------------------
function t6Run(typed, mode) {
  const [pt, ct] = syncPair(typed);
  const stride = 8, capacity = 256, count = 2;
  const prod = frameChannel(pt, { stride, capacity }, { role: "producer", mode, count });
  const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode, count });
  if (prod.mode !== mode) throw fail("T6: producer negotiated " + prod.mode + " not " + mode);
  const bytesBefore = prod.byteLength;
  let v = 0;
  const fill = (f) => { f[0] = v; };
  const roundTrip = () => { v++; prod.produce(fill); cons.read(); };
  const { m, rep, n } = retention(roundTrip, T6_WINDOW, T6_LIMITS);
  log("    T6 " + mode + ": " + perOp(m.bytesPerOp) + " B/op, verdict=" + rep.verdict + " n=" + n);
  if (!passed(rep)) {
    throw fail("T6 " + mode + ": retention gate " + rep.verdict + " (bytesPerOp=" + perOp(m.bytesPerOp) + ", n=" + n + ")");
  }
  // Structural invariants no heap gate can see.
  if (prod.byteLength !== bytesBefore) throw fail("T6 " + mode + ": pool byteLength grew (" + prod.byteLength + " != " + bytesBefore + ")");
  if (prod.free > prod.count) throw fail("T6 " + mode + ": free " + prod.free + " exceeded count " + prod.count);
  prod.dispose(); cons.dispose();
  return { m, rep };
}

// U2 (A8, A9): a consumer that has gone over to a second producer. Over a synchronous typed pair, shared mode: producer 1 publishes
// and ends (its dispose() is the bye), producer 2 is built, and the consumer's offer handling moves it. Throws unless the consumer
// really reads producer 2 (an engine without the move fails here, as a failed gate, not as a green one).
// `seed`: FRAMES of producer 2's memory before the consumer attaches to it (this listener is called before the consumer's).
const U2_LAYOUT = { stride: 8, capacity: 16 };
const U2_PAST = 2147483632;                           // 2^31 - 16: W8-E1, the counter wraps to negative after 16 frames
function u2Moved(seed = 0) {
  const [pt, ct] = syncPair(true);
  let first = null;                                   // the first memory, weakly: A9 asks whether it is collected
  let second = false;
  const offFirst = ct.on("lw:fc:sab", (m) => {
    if (!m || !m.sab) return;
    if (first === null) first = new WeakRef(m.sab);
    if (second) new Int32Array(m.sab, 0, 4)[2] = seed;
  });
  const p1 = frameChannel(pt, U2_LAYOUT, { role: "producer", mode: "shared", count: 2 });
  const cons = frameChannel(ct, U2_LAYOUT, { role: "consumer", mode: "shared", count: 2 });
  p1.produce((f) => { f[0] = 1; });
  if (cons.read()[0] !== 1) throw fail("U2: the consumer does not read producer 1");
  p1.dispose();
  second = true;
  const p2 = frameChannel(pt, U2_LAYOUT, { role: "producer", mode: "shared", count: 2 });
  offFirst();
  p2.produce((f) => { f[0] = 2; });
  if (cons.read()[0] !== 2) throw fail("U2: after producer 1 ended and producer 2 was built, the consumer reads " + cons.read()[0] + ", not 2 (no move)");
  return { p2, cons, first };
}
// A8, byte half (in the retention child): T6's limit holds after a move. The GC half is u2Gc() below: a synchronous
// measureOps window delivers no gc entries (they arrive on a later turn), so it cannot count a minor or a major.
function t6Moved(name, seed) {
  const { p2, cons } = u2Moved(seed);
  const dst = new Float32Array(U2_LAYOUT.stride * U2_LAYOUT.capacity);
  let v = 2, seen = 0;
  const fill = (f) => { f[0] = v; };
  const op = () => { v++; p2.produce(fill); if (cons.hasNew) seen++; cons.read(); cons.readInto(dst); };
  const win = { ops: 1000000, warmup: 2000, stabilize: true };
  const { m, rep, n } = retention(op, win, T6_LIMITS);
  log("    " + name + ": " + perOp(m.bytesPerOp) + " B/op, verdict=" + rep.verdict + " n=" + n + ", published " + p2.published);
  if (!passed(rep)) throw fail(name + ": retention gate " + rep.verdict + " (bytesPerOp=" + perOp(m.bytesPerOp) + ", n=" + n + ")");
  // Every op published one frame and read it: hasNew each time, and the counters go on past 2^31, unsigned, with nothing dropped.
  if (seen !== v - 2) throw fail(name + ": hasNew true in " + seen + " of " + (v - 2) + " ops");
  const want = seed + v - 1;
  if (p2.published !== want || cons.received !== want || cons.lastFrame !== want || cons.dropped !== 0) {
    throw fail(name + ": published " + p2.published + ", received " + cons.received + ", lastFrame " + cons.lastFrame + ", not " + want + "; dropped " + cons.dropped + ", not 0");
  }
  p2.dispose(); cons.dispose();
  return { m, rep };
}

async function t6() {
  log("    T6: read in the retention child, its lines are under T3");
  const g = gate("T6 transfer");
  metrics.bytesPerOp = g.bytesPerOp;
  gate("T6 shared");
  gate("T6 GC", "gc");
  gate("U2 moved shared");   // A8
  gate("U2 past 2^31 shared");   // W8-E1
}

// A8, GC half: 4,000,000 x produce + hasNew + read + readInto after a move (at 1,000,000 one boxed number per read() still read minor 0), in chunks with a turn between them so that the
// observer's gc entries arrive: minor 0, major 0. Its control: an op that allocates one object must read minor > 0.
// A turn of the event loop WITHOUT settle(): settle() forces a gc, which is a major entry of its own.
const u2turn = () => new Promise((r) => setTimeout(r, 5));
async function u2GcCount(op, total, chunk, force) {
  let minor = 0, major = 0;
  globalThis.gc(); await u2turn(); await u2turn();           // the garbage of the tiers before this one is not the op's
  const obs = new PerformanceObserver((l) => {
    for (const e of l.getEntries()) { const k = e.detail ? e.detail.kind : e.kind; if (k === perfConstants.NODE_PERFORMANCE_GC_MINOR) minor++; else if (k === perfConstants.NODE_PERFORMANCE_GC_MAJOR) major++; }
  });
  obs.observe({ entryTypes: ["gc"] });
  try {
    for (let i = 0; i < total; i += chunk) { for (let k = 0; k < chunk; k++) op(); if (force) globalThis.gc(); await u2turn(); }
    await u2turn(); await u2turn();
  } finally { obs.disconnect(); }
  return { minor, major };
}
async function u2GcRow(seed) {
  const { p2, cons } = u2Moved(seed);
  const dst = new Float32Array(U2_LAYOUT.stride * U2_LAYOUT.capacity);
  let v = 2;
  const fill = (f) => { f[0] = v; };
  const op = () => { v++; p2.produce(fill); cons.hasNew; cons.read(); cons.readInto(dst); };
  for (let i = 0; i < 20000; i++) op();                      // warm up first, the JIT compiles here
  await u2turn();
  const r = await u2GcCount(op, 4000000, 50000), want = seed + v - 1;
  if (p2.published !== want || cons.received !== want) throw fail("U2 A8: published " + p2.published + ", received " + cons.received + ", not " + want);
  p2.dispose(); cons.dispose();
  return r;
}
async function u2Gc() {
  let v = 2, kept = null;
  const r = await u2GcRow(0), past = await u2GcRow(U2_PAST);
  const ctl = await u2GcCount(() => { kept = { a: v, b: [v] }; }, 1000000, 50000);
  log("    U2 A8: 4,000,000 ops after a move: minor=" + r.minor + " major=" + r.major + " | past 2^31: minor=" + past.minor + " major=" + past.major +
    " | control (one object per op): minor=" + ctl.minor + " major=" + ctl.major);
  // Control for major: one forced gc() inside an observed window must read major >= 1 (settle() is not used between
  // chunks because it calls gc() itself: a major entry of its own, 22 of them, in the op's window and the control's).
  const forced = await u2GcCount(() => {}, 1, 1, true);
  if (forced.major < 1) throw fail("U2 A8: control decorative -- a forced gc() read major " + forced.major);
  if (ctl.minor === 0) throw fail("U2 A8: control decorative -- an allocating op read minor 0 (" + (kept && 1) + ")");
  if (r.minor !== 0 || r.major !== 0) throw fail("U2 A8: GC ran: minor " + r.minor + ", major " + r.major);
  if (past.minor !== 0 || past.major !== 0) throw fail("U2 A8 past 2^31: GC ran: minor " + past.minor + ", major " + past.major);
}

// U2 (A9): 64 cycles of attach, move, dispose with the consumers HELD (alive until the end): the lite-leak tracker is empty
// after the disposals, and every first memory is collected after its move (the consumer let go of it).
const U2_CYCLES = 64;
const u2AllCollected = (refs) => refs.length === U2_CYCLES && refs.every((r) => r.deref() === undefined);
async function u2Cycles() {
  if (typeof globalThis.gc !== "function") throw fail("U2 A9: needs --expose-gc (fail closed)");
  const { tracker, leaks } = makeTracker();
  const held = [], recs = [], firsts = [], strong = [];
  for (let i = 0; i < U2_CYCLES; i++) {
    const { p2, cons, first } = u2Moved();
    held.push(p2, cons); firsts.push(first);
    recs.push(tracker.track(cons, NOOP_CLEANUP, "channel"));
  }
  await settle(); await settle(); globalThis.gc(); await settle();
  const alive = firsts.filter((r) => r.deref() !== undefined).length;
  if (!u2AllCollected(firsts)) throw fail("U2 A9: " + alive + " of " + U2_CYCLES + " first memories alive after the move, the consumers held");
  // Control: a first memory that something still holds MUST read as alive.
  const kept = u2Moved(); strong.push(kept.first.deref());
  globalThis.gc(); await settle();
  if (u2AllCollected([kept.first].concat(firsts.slice(1)))) throw fail("U2 A9: control decorative -- a held memory read as collected");
  kept.p2.dispose(); kept.cons.dispose();
  for (let i = 0; i < held.length; i += 2) { held[i].dispose(); held[i + 1].dispose(); }
  for (const r of recs) tracker.untrack(r);
  await settle(); await settle();
  if (tracker.size() !== 0) throw fail("U2 A9: tracker.size() " + tracker.size() + " after " + U2_CYCLES + " cycles");
  if (tracker.audit().length !== 0) throw fail("U2 A9: " + tracker.audit().length + " findings");
  if (leaks.length !== 0) throw fail("U2 A9: leaks " + leaks.join(", "));
  log("    U2 A9: " + U2_CYCLES + " cycles, first memories collected, tracker 0");
}

// W8-E1: 64 switches with every end HELD. An "auto" producer and consumer share a memory; a "transfer" consumer refuses it, so the
// producer goes to the ring and the first consumer follows: both must let go of the memory. Frame 1 is sent again: both read it.
// The counts of collected memories are judged by u2AllCollected(), and by three SPLICE controls of the live text: each must leave all 64 alive.
const E1_PINS = [
  ["own", "own = hdr = slots = sab = meta = args = null;", "hdr = slots = sab = meta = args = null;"],              // the producer keeps it
  ["args", "own = hdr = slots = sab = meta = args = null;", "own = hdr = slots = sab = meta = null;"],              // its argument list for fill() does (LEDGER F42)
  ["sab", "hdr = null; slots = null; sab = null;\n    }\n    received++;", "hdr = null; slots = null;\n    }\n    received++;"],   // the consumer does
];
function e1Switch(channel) {
  const [pt, ct] = syncPair(true);
  for (const t of [pt, ct]) { const send = t.send; t.send = (b) => send.call(t, structuredClone(b, { transfer: [b] })); }   // as in the F23 chain
  let first = null;
  const offFirst = ct.on("lw:fc:sab", (m) => { if (m && m.sab && first === null) first = new WeakRef(m.sab); });
  const end = (t, role, mode) => channel(t, U2_LAYOUT, { role, mode, count: 2 });
  const prod = end(pt, "producer", "auto"), c1 = end(ct, "consumer", "auto");
  offFirst();
  prod.produce((f) => { f[0] = 1; });
  if (c1.mode !== "shared" || c1.read()[0] !== 1) throw fail("W8-E1 switch: the auto pair is not on shared memory (mode " + c1.mode + ")");
  const c2 = end(ct, "consumer", "transfer");
  const got = [prod.mode, c1.mode, c2.mode, c1.hasNew && c1.read()[0], c2.hasNew && c2.read()[0], prod.free].join();
  if (got !== "transfer,transfer,transfer,1,1,1") throw fail("W8-E1 switch: modes, frames read and free are " + got + ", not transfer,transfer,transfer,1,1,1");
  return { prod, c1, c2, first };
}
async function e1Cycles() {
  if (typeof globalThis.gc !== "function") throw fail("W8-E1 switch: needs --expose-gc (fail closed)");
  const { tracker, leaks } = makeTracker();
  const run = async (channel) => {
    const held = [], firsts = [];
    for (let i = 0; i < U2_CYCLES; i++) { const { first, ...ends } = e1Switch(channel); held.push(ends); firsts.push(first); }
    await settle(); await settle(); globalThis.gc(); await settle();
    return { held, firsts, alive: firsts.filter((r) => r.deref() !== undefined).length };
  };
  const live = await run(frameChannel);
  if (!u2AllCollected(live.firsts)) throw fail("W8-E1 switch: " + live.alive + " of " + U2_CYCLES + " shared memories alive after the switch, the ends held");
  const recs = [];
  for (const h of live.held) for (const x of [h.prod, h.c1, h.c2]) recs.push(tracker.track(x, NOOP_CLEANUP, "channel"));
  live.held.forEach(({ prod, c1, c2 }, i) => {           // also what keeps the ends alive until here
    const ok = prod.produce((f) => { f[0] = 2; }), got = [ok, c1.read()[0], c2.read()[0], prod.published].join();
    if (got !== "true,2,2,2" || !poolConservedOk(prod.free, 1, 2)) throw fail("W8-E1 switch: pair " + i + " after the switch: " + got + ", free " + prod.free, i);
    prod.dispose(); c1.dispose(); c2.dispose();
  });
  for (const r of recs) tracker.untrack(r);
  await settle(); await settle();
  if (tracker.size() !== 0) throw fail("W8-E1 switch: tracker.size() " + tracker.size() + " after " + U2_CYCLES + " cycles");
  if (tracker.audit().length !== 0) throw fail("W8-E1 switch: " + tracker.audit().length + " findings");
  if (leaks.length !== 0) throw fail("W8-E1 switch: leaks " + leaks.join(", "));
  // Spliced after the live run, so a broken engine is judged by the gate, not by an anchor.
  const text = readFileSync(fileURLToPath(import.meta.resolve("../Worker.js")), "utf8"), ctl = [];
  for (const [name, anchor, to] of E1_PINS) {
    const { alive, held } = await run((await importText(splice(text, anchor, to))).frameChannel);
    if (alive !== U2_CYCLES) throw fail("W8-E1 switch: control decorative -- with `" + name + "` kept, " + alive + " of " + held.length + " memories read as alive");
    for (const { prod, c1, c2 } of held) { prod.dispose(); c1.dispose(); c2.dispose(); }
    ctl.push(name + " kept: " + alive + " alive");
  }
  log("    W8-E1 switch: " + U2_CYCLES + " cycles, shared memories collected, tracker 0 | controls: " + ctl.join(", "));
}

// F23: 4096 ring consumers in a chain over one producer, each built while the one before it lives; then the old one is disposed.
// Even cycles send 2 frames that both read: the survivor holds the last one, nothing is lost. Odd cycles send none: the frame the
// old one holds goes with it, and the producer builds exactly one buffer. After each cycle free + held === count.
// syncPair() hands a buffer over without detaching it; a real transport detaches, so send() is wrapped in a transfer here.
// What it cannot see: an allocation that is made and dropped. It counts ArrayBuffers and what stays alive.
// Nor how a detached frame is answered, nor a hello that is not needed: W8-F23-4 and -5 hold those.
const W8_SAMPLE = 64;
const w8AllCollected = (refs) => refs.length === W8_SAMPLE && refs.every((r) => r.deref() === undefined);
async function w8Chain() {
  if (typeof globalThis.gc !== "function") throw fail("F23 chain: needs --expose-gc (fail closed)");
  const { tracker, leaks } = makeTracker();
  const count = 2, refs = [], strong = [];
  const [pt, ct] = syncPair(true);
  for (const t of [pt, ct]) { const send = t.send; t.send = (b) => send.call(t, structuredClone(b, { transfer: [b] })); }
  const prod = frameChannel(pt, U2_LAYOUT, { role: "producer", mode: "transfer", count });
  const build = () => frameChannel(ct, U2_LAYOUT, { role: "consumer", mode: "transfer", count });
  let v = 0, built = 0, i = 0;
  const fill = (f) => { f[0] = v; };
  const put = () => {
    v++;
    let ok = false;
    try { ok = prod.produce(fill); } catch (e) { throw fail("F23 chain: cycle " + i + ": produce() threw: " + e.message, i); }
    if (ok !== true) throw fail("F23 chain: cycle " + i + ": no free buffer", i);
  };
  const sees = (c, who) => { const r = c.read(); if (r === null || r[0] !== v) throw fail("F23 chain: cycle " + i + ": the " + who + " consumer does not read frame " + v, i); };
  const Native = globalThis.ArrayBuffer;
  globalThis.ArrayBuffer = new Proxy(Native, { construct(T, args) { built++; return new T(...args); } });
  try {
    let c1 = build(), rec1 = tracker.track(c1, NOOP_CLEANUP, "channel");
    for (; i < LEAK_CYCLES; i++) {
      const c2 = build(), rec2 = tracker.track(c2, NOOP_CLEANUP, "channel");
      if ((i & 1) === 0) for (let k = 0; k < 2; k++) { put(); sees(c1, "old"); sees(c2, "new"); }
      c1.dispose(); tracker.untrack(rec1);
      if (i % (LEAK_CYCLES / W8_SAMPLE) === 0) refs.push(new WeakRef(c1));
      put(); sees(c2, "new");
      if (!poolConservedOk(prod.free, 1, count)) throw fail("F23 chain: cycle " + i + ": free(" + prod.free + ")+held(1) != count(" + count + ")", i);
      c1 = c2; rec1 = rec2;
    }
    c1.dispose(); tracker.untrack(rec1);
  } finally { globalThis.ArrayBuffer = Native; }
  prod.dispose();
  if (built !== LEAK_CYCLES / 2) throw fail("F23 chain: the engine built " + built + " ArrayBuffers after construction, expected " + LEAK_CYCLES / 2);
  await settle(); await settle(); globalThis.gc(); await settle();
  const alive = refs.filter((r) => r.deref() !== undefined).length;
  if (!w8AllCollected(refs)) throw fail("F23 chain: " + alive + " of " + refs.length + " sampled disposed consumers alive");
  // Control: a disposed consumer that something still holds MUST read as alive.
  strong.push(build()); strong[0].dispose();
  const kept = new WeakRef(strong[0]);
  globalThis.gc(); await settle();
  if (w8AllCollected([kept].concat(refs.slice(1)))) throw fail("F23 chain: control decorative -- a held consumer read as collected");
  if (strong[0].read() !== null) throw fail("F23 chain: a disposed consumer reads a frame");   // it also keeps `strong` in use until here
  if (tracker.size() !== 0) throw fail("F23 chain: tracker.size() " + tracker.size() + " after " + LEAK_CYCLES + " cycles");
  if (tracker.audit().length !== 0) throw fail("F23 chain: " + tracker.audit().length + " findings");
  if (leaks.length !== 0) throw fail("F23 chain: leaks " + leaks.join(", "));
  log("    F23 chain: " + LEAK_CYCLES + " cycles, " + built + " buffers rebuilt, " + refs.length + " sampled consumers collected, tracker 0");
}

// ---------------------------------------------------------------------------
// T7 -- soak: the pool conservation invariant across 4096 build-up/tear-down
// cycles, and a lite-leak retention proof that spawned handles are collected.
// ---------------------------------------------------------------------------
async function t7() {
  // Conservation across fresh channels: a fresh producer has free==count and a
  // fresh consumer reads null; dispose zeroes free.
  const count = 3;
  for (let i = 0; i < LEAK_CYCLES; i++) {
    const [pt, ct] = syncPair(false);
    const prod = frameChannel(pt, 4, { role: "producer", capacity: 8, count });
    const cons = frameChannel(ct, 4, { role: "consumer", capacity: 8, count });
    if (!conservationOk(prod.free, count)) throw fail("T7: fresh producer free=" + prod.free + " != count=" + count, i);
    if (cons.read() !== null) throw fail("T7: fresh consumer did not read null", i);
    let v = 0;
    const fill = (f) => { f[0] = v; };
    for (let k = 0; k < 8; k++) { v = k; prod.produce(fill); cons.read(); }
    prod.dispose(); cons.dispose();
    if (prod.free !== 0) throw fail("T7: dispose did not zero free", i);
  }

  // Retention: churn 4096 spawn/destroy cycles through the lite-leak tracker.
  // destroy() is the explicit release, mirrored by untrack() (which cancels the
  // FR without running cleanup), so a properly torn-down handle is not a leak:
  // size returns to 0 and nothing reaches the FR leak path. The tag is a string
  // constant and the cleanup captures nothing (held-value contract). The
  // substantive lite-worker retention proof is the mock registry below -- if
  // destroy() left a Worker or Blob URL alive, those counts stay non-zero.
  const { tracker, leaks, warns } = makeTracker();
  for (let i = 0; i < LEAK_CYCLES; i++) {
    const h = defineWorker((ctx) => { ctx.on("noop", () => {}); });
    h.spawn();
    h.terminate();
    h.destroy();
    const rec = tracker.track(h, NOOP_CLEANUP, "handle");
    tracker.untrack(rec);
  }
  await settle();
  await settle();
  const live = tracker.size();
  const findings = tracker.audit();
  metrics.leakSize = live;
  metrics.findings = findings.length;
  metrics.warnings = warns.length;
  if (live !== 0) throw fail("T7: " + live + " handles still tracked after " + LEAK_CYCLES + " cycles");
  if (findings.length !== 0) throw fail("T7: " + findings.length + " leak findings");
  if (leaks.length !== 0) throw fail("T7: " + leaks.length + " leaks: " + leaks.join(", "));
  if (mockRegistry.liveWorkers() !== 0) throw fail("T7: " + mockRegistry.liveWorkers() + " workers left alive");
  if (mockRegistry.liveUrls() !== 0) throw fail("T7: " + mockRegistry.liveUrls() + " Blob URLs retained");
  await u2Cycles();   // U2 A9
  await e1Cycles();   // W8-E1
  await w8Chain();    // F23
  await u2Gc();       // U2 A8, GC half
}

// ---------------------------------------------------------------------------
// T9 -- controls: each gate above, deliberately broken, MUST be caught. If a
// control is not detected, the gate is decorative and the suite fails.
// The three controls of T6's gate are read in the retention child, as T6 is.
// ---------------------------------------------------------------------------

// T6 control: a read path that RETAINS a fresh allocation each op must fail
// the same maxBytesPerOp:8 gate under stabilize (retained, not transient).
function t9Read() {
  const [pt, ct] = syncPair(false);
  const prod = frameChannel(pt, { stride: 8, capacity: 256 }, { role: "producer", mode: "transfer" });
  const cons = frameChannel(ct, { stride: 8, capacity: 256 }, { role: "consumer", mode: "transfer" });
  const sink = [];
  let v = 0;
  const fill = (f) => { f[0] = v; };
  const badRoundTrip = () => { v++; prod.produce(fill); cons.read(); sink.push(new Float32Array(16)); };
  const { m, rep, n } = retention(badRoundTrip, { ops: 2000, warmup: 500, stabilize: true }, T6_LIMITS);
  sink.length = 0;
  prod.dispose(); cons.dispose();
  log("    T9 T6 read control: " + perOp(m.bytesPerOp) + " B/op, verdict=" + rep.verdict + " n=" + n);
  if (!caught(rep)) throw fail("T9: the allocating-read control must fail the T6 gate, its verdict is " + rep.verdict + " (decorative)");
  return { m, rep };
}

// T6 control, the small leak: one Set entry kept per op, on T6's own window. A
// Set allocates only when it grows, so over a short window it can read near 0.
function t9Set() {
  const [pt, ct] = syncPair(false);
  const prod = frameChannel(pt, { stride: 8, capacity: 256 }, { role: "producer", mode: "transfer" });
  const cons = frameChannel(ct, { stride: 8, capacity: 256 }, { role: "consumer", mode: "transfer" });
  const kept = new Set();
  let v = 0;
  const fill = (f) => { f[0] = v; };
  const { m, rep, n } = retention(() => { v++; prod.produce(fill); cons.read(); kept.add(v); }, T6_WINDOW, T6_LIMITS);
  const entries = kept.size;
  kept.clear();
  prod.dispose(); cons.dispose();
  log("    T9 T6 Set control: " + perOp(m.bytesPerOp) + " B/op, " + entries + " entries kept, verdict=" + rep.verdict + " n=" + n);
  if (entries < n * T6_WINDOW.ops) throw fail("T9: the Set control kept " + entries + " entries, fewer than its ops");
  if (!caught(rep)) throw fail("T9: the Set control must fail the T6 gate, its verdict is " + rep.verdict + " (decorative)");
  return { m, rep };
}

// T6 control, near the limit: 3 boxed doubles kept per 4 ops, 12 B/op on Node, on T6's own window. The array is full
// size before the first reading and generic, so that only the doubles count.
function t9Twelve() {
  const [pt, ct] = syncPair(false);
  const prod = frameChannel(pt, { stride: 8, capacity: 256 }, { role: "producer", mode: "transfer" });
  const cons = frameChannel(ct, { stride: 8, capacity: 256 }, { role: "consumer", mode: "transfer" });
  const perReading = (T6_WINDOW.warmup + T6_WINDOW.ops) * 3 / 4;
  const held = new Array(3 * perReading).fill(null);   // 3 readings at most
  let v = 0, boxes = 0;
  const fill = (f) => { f[0] = v; };
  const op = (i) => { v++; prod.produce(fill); cons.read(); if ((i & 3) !== 3) held[boxes++] = v + 0.5; };
  const { m, rep, n } = retention(op, T6_WINDOW, T6_LIMITS);
  const full = held.length;
  held.length = 0;
  prod.dispose(); cons.dispose();
  log("    T9 T6 12 B/op control: " + perOp(m.bytesPerOp) + " B/op, " + boxes + " doubles kept, verdict=" + rep.verdict +
    " n=" + n);
  if (boxes !== n * perReading || full !== 3 * perReading) {
    throw fail("T9: the 12 B/op control kept " + boxes + " doubles in " + full + " slots, not " + n * perReading +
      " in " + 3 * perReading);
  }
  if (!caught(rep)) throw fail("T9: the 12 B/op control must fail the T6 gate, its verdict is " + rep.verdict + " (decorative)");
  return { m, rep };
}

async function t9() {
  // The read-again rule of retention(), on canned readings that the real checkOps judges: the verdict, the number of
  // readings, the reading returned, one reset before each, and what caught() and passed() make of the report.
  {
    const base = measureOps(() => {}, { ops: 1000 });
    const R = {
      pass: { ...base, bytesPerOp: 0, bracketInverted: false },
      fail: { ...base, bytesPerOp: 12, bracketInverted: false },
      shrunk: { ...base, bytesPerOp: null, bracketInverted: true },
      none: { ...base, bytesPerOp: null, bracketInverted: false },   // no number, for another reason
    };
    const rows = [
      [["shrunk", "pass"], "pass", 2],
      [["shrunk", "fail"], "fail", 2],
      [["fail", "pass"], "fail", 1],
      [["pass", "fail"], "pass", 1],
      [["shrunk", "shrunk", "shrunk", "pass"], "inconclusive", 3],
      [["none", "pass"], "inconclusive", 1],
    ];
    const bad = [];
    let ran = 0;
    for (const [seq, verdict, count] of rows) {
      let reads = 0, trace = "";
      const { m, rep, n } = retention(null, null, T6_LIMITS, () => { trace += "r"; },
        () => { trace += "m"; return R[seq[Math.min(reads++, seq.length - 1)]]; });
      ran++;
      const got = rep.verdict + " n=" + n + " " + trace + (m === R[seq[n - 1]] ? "" : " (not the judged reading)") +
        (caught(rep) ? " caught" : "") + (passed(rep) ? " passed" : "");
      const want = verdict + " n=" + count + " " + "rm".repeat(count) + (verdict === "fail" ? " caught" : "") +
        (verdict === "pass" ? " passed" : "");
      if (got !== want) bad.push("[" + seq.join() + "] gave '" + got + "', not '" + want + "'");
    }
    log("    T9 read-again rule: " + ran + " of 6 rows ran on lite-gc-profiler " + PROFILER + ", bad=" + bad.length);
    if (bad.length !== 0) throw fail("T9: the read-again rule: " + bad.join("; "));
    if (ran !== 6) throw fail("T9: the read-again rule: " + ran + " rows ran, not 6");
  }

  // The checks around the two children, on literals: the flags each one wants, and every leg of childWhy() for each.
  {
    const flags = ["--expose-gc", "--no-opt", "--no-maglev", "--no-sparkplug"];
    const without = (flag) => jitWhy(flags.filter((f) => f !== flag));
    const rows = [
      [jitWhy(flags), ""],
      [without("--no-opt"), "--no-opt is not in process.execArgv"],
      [without("--no-maglev"), "--no-maglev is not in process.execArgv"],
      [without("--no-sparkplug"), "--no-sparkplug is not in process.execArgv"],
      [pinWhy(["--expose-gc", "--max-semi-space-size=1"]), ""],
      [pinWhy(["--expose-gc"]), "--max-semi-space-size=1 is not in process.execArgv"],
      [pinWhy(["--expose-gc", "--max-semi-space-size=16"]), "--max-semi-space-size=1 is not in process.execArgv"],
    ];
    for (const [mode, name, short, long, empty] of [
      ["retention", "T6 shared", "10 of 11 gates reported, missing T6 shared", "12 of 11 gates reported, missing none",
        "T6 shared reported '', not 'pass'"],
      ["gc", "M9 GC", "2 of 3 gates reported, missing M9 GC", "4 of 3 gates reported, missing none",
        "M9 GC reported '', not '18+4'"],
    ]) {
      const { gates } = CHILDREN[mode], why = (r) => childWhy(r, gates);
      const all = gates.map(([g, got]) => ({ name: g, got, why: "" }));
      const exit = (list, seed = SEED) => ({ signal: null, status: 0, stdout: JSON.stringify({ seed, gates: list }) });
      const one = (patch) => exit(all.map((g) => (g.name === name ? { ...g, ...patch } : g)));
      rows.push(
        [why(exit(all)), ""],
        [why({ error: { code: "ETIMEDOUT" }, signal: "SIGKILL", status: null, stdout: "" }),
          "not done in 240 s (FAIL timeout)"],
        [why({ error: { code: "ENOENT" }, signal: null, status: null, stdout: null }), "spawn error ENOENT"],
        [why({ signal: "SIGKILL", status: null, stdout: "" }), "died by SIGKILL"],
        [why({ ...exit(all), status: 9 }), "exit 9"],
        [why({ ...exit(all), stdout: "" }), "no report"],
        [why({ ...exit(all), stdout: "ok\n" }), "not a JSON report: ok\n"],
        [why({ ...exit(all), stdout: "null" }), "not a JSON report: null"],
        [why(exit(all, SEED + 1)), "seed " + (SEED + 1) + ", not " + SEED],
        [why(exit(all.filter((g) => g.name !== name))), short],
        [why(exit([...all, all[0]])), long],
        [why(one({ got: "" })), empty],
        [why(one({ got: "", why: "x" })), ""],   // it has a reason: its tier throws it
      );
    }
    // The wiring: runChild() throws what childWhy() says of a real child, and gate() throws the gate's reason.
    const reasonOf = (f) => { try { f(); return ""; } catch (e) { return e.message; } };
    reports.canned = [{ name: "x", got: "", why: "its reason" }];
    rows.push([reasonOf(() => runChild("none")), "none child: exit 1"], [reasonOf(() => gate("x", "canned")), "its reason"]);
    const bad = rows.filter(([got, want]) => got !== want).map(([got, want]) => "'" + got + "' is not '" + want + "'");
    log("    T9 child checks: " + rows.length + " of 35 rows ran, bad=" + bad.length);
    if (bad.length !== 0) throw fail("T9: the child checks: " + bad.join("; "));
    if (rows.length !== 35) throw fail("T9: the child checks: " + rows.length + " rows ran, not 35");
  }

  // T6 controls: t9Read(), t9Set(), t9Twelve().
  log("    T9 T6 controls: read in the retention child, their lines are under T3");
  for (const name of ["T9 read", "T9 Set", "T9 12 B/op"]) gate(name);

  // T0 control: a channel that QUEUES instead of dropping breaks the bounded
  // invariant (in-flight <= count). The real frameChannel cannot exhibit this
  // (it drops via `produce() -> false`), so a genuine queueing channel would
  // mean duplicating makeFrameChannel; instead we drive the SAME boundedOk
  // predicate the T0 tier uses with a modeled unbounded backlog.
  {
    const count = 3;
    let inFlight = 0;
    for (let i = 0; i < count + 5; i++) inFlight++; // queued, never drained
    if (boundedOk(inFlight, count)) throw fail("T9: queueing control passed the T0 bounded check (decorative)");
  }

  // T7 control: a pool that leaks one buffer per hop breaks conservation (free
  // never returns to count). As above, a real leaking pool would require a
  // broken makeFrameChannel, so we drive the SAME conservationOk predicate the
  // T7 tier uses with a modeled leaked buffer.
  {
    const count = 4;
    let free = count;
    free -= 1; // leaked, never returned to the pool
    if (conservationOk(free, count)) throw fail("T9: leaking-pool control passed the T7 conservation check (decorative)");
  }

  // T7 retention control: a handle pinned in a live array cannot be collected,
  // so the tracker's size must NOT return to 0 -- proving the retention gate is
  // able to fail, not just able to pass.
  {
    const { tracker } = makeTracker();
    const retained = [];
    const h = defineWorker((ctx) => { ctx.on("noop", () => {}); });
    h.spawn(); h.terminate(); h.destroy();
    retained.push(h);                       // strong ref: defeats collection
    tracker.track(h, NOOP_CLEANUP, "pinned");
    await settle();
    await settle();
    const live = tracker.size();
    retained.length = 0;
    if (live === 0) throw fail("T9: retention control was collected -- the leak gate cannot fail (decorative)");
  }

  // T3/T5 seqlock control: take the REAL serialized producer and STRIP the two
  // odd/even SEQ bumps, then run it as a hostile writer on a real thread. With
  // SEQ frozen even, readInto's re-check always "passes", so torn frames reach
  // the caller -- which the all-lanes-equal predicate (the exact gate T3/T5 rely
  // on) MUST catch. If the stripped seqlock never tears a snapshot, the tear
  // gate is decorative, the way W-01's gate that never ran was.
  if (SAB_OK) {
    const good = realSource(t3Producer);
    const stripped = good.split("Atomics.add(hdr, SEQ, 1);").join("");
    if (stripped === good) throw fail("T9: could not strip the SEQ bumps -- source drifted, update the control");
    const cfg = { stride: 8, capacity: 128, count: 2 };
    const r = await runHostile(stripped, cfg, 300000, 20000);
    log("    T9 seqlock-control: ops=" + r.ops + " readInto-snaps=" + r.snaps + " torn-frames-caught=" + r.bad);
    if (r.bad === 0) throw fail("T9: stripped-seqlock producer never tore a readInto snapshot -- the tear gate is decorative");
  }

  // T4 conservation control: model a pool that leaks one buffer per hop -- free +
  // held never returns to count. This drives the SAME poolConservedOk predicate
  // the T4 tier relies on; if a leak still satisfied it, the conservation gate
  // would be decorative. (A genuinely leaking pool would need a broken
  // makeFrameChannel, so -- as with the T0/T7 controls -- we drive the predicate.)
  {
    const count = 4;
    let held = 1, free = count - 1; // consumer holds one as display, rest free
    free -= 1;                      // one buffer leaked, never recycled
    if (poolConservedOk(free, held, count)) throw fail("T9: leaking-pool control passed the T4 conservation check (decorative)");
  }

  // T4 received-parity control: the consumer's `received` counter must track every
  // arrival. A stubbed/frozen `received` (a fixed value that never counts a hop --
  // exactly what reverting the onRaw `received++` produces) MUST fail the SAME
  // receivedOk predicate the T4 tier relies on. If a frozen counter still satisfied
  // it, the telemetry-parity gate would be decorative. (A genuinely miscounting
  // consumer would need a broken onRaw, so -- as with the T0/T7 controls -- we
  // drive the predicate directly.)
  {
    const delivered = 8, sent = 8;
    const stubbedReceived = 0;   // frozen at 0: never counts an arrival
    if (receivedOk(stubbedReceived, delivered, sent)) throw fail("T9: stubbed `received` passed the T4 telemetry-parity check (decorative)");
  }

  // W-10 spoofed-handshake control: `lw:fc:*` is reserved, but the typed plane is
  // shared, so a spoofed lw:fc:sab could carry a plain ArrayBuffer with a matching
  // byteLength/count. It MUST be rejected -- the consumer stays on the ring. The
  // positive half posts a REAL SharedArrayBuffer through the identical path to
  // prove the attach mechanism is live, so the negative half proves the guard is
  // the only thing blocking the spoof. Remove the W-10 guard and this exits 1.
  if (SAB_OK) {
    const stride = 8, capacity = 16, count = 2;
    const bl = capacity * stride * 4;
    const meta = (sab) => ({ sab, stride, capacity, kind: "f32", count, byteLength: bl });

    // Positive: a real SAB with matching layout DOES attach (attach path is live).
    {
      const [pt, ct] = syncPair(true);
      const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode: "auto", count });
      if (cons.mode !== "transfer") throw fail("T9 spoof: consumer did not start on the ring (mode=" + cons.mode + ")");
      pt.post("lw:fc:sab", meta(new SharedArrayBuffer(16 + count * bl)));
      if (cons.mode !== "shared") throw fail("T9 spoof-control: a real SharedArrayBuffer handshake did not attach -- the attach path is broken, the negative control is meaningless");
      cons.dispose();
    }

    // Negative: a spoofed plain ArrayBuffer with matching byteLength/count MUST be
    // rejected by the W-10 guard; the consumer stays on the ring.
    {
      const [pt, ct] = syncPair(true);
      const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode: "auto", count });
      pt.post("lw:fc:sab", meta(new ArrayBuffer(16 + count * bl)));
      if (cons.mode !== "transfer") throw fail("T9 spoof-control: a plain ArrayBuffer handshake attached (mode=" + cons.mode + ") -- the W-10 fail-closed guard is missing/decorative");
      if (cons.shared) throw fail("T9 spoof-control: spoofed handshake set shared=true");
      cons.dispose();
    }
  }
}

// ---------------------------------------------------------------------------
// T4 -- adversarial backpressure (W2). Producer:consumer speed ratios, bursty
// pacing, count 2/3/8, a fill that throws (pool stays intact), and dispose
// mid-flight from each side. After each: conservation holds and every produce
// tick is accounted as either a sent frame or a source drop. Runs over the
// in-process loopback ring (like T0/T2) -- no real thread needed; the async
// `pair()` transport gives genuine in-flight buffers so produce() can drop at
// source, which the synchronous ring cannot exhibit (it recycles in lockstep).
// ---------------------------------------------------------------------------
async function t4() {
  const drain = () => new Promise((r) => setTimeout(r, 0));
  const rand = xorshift32(SEED ^ 0x744b7000);

  // (1) Conservation + tick accounting across speed ratios x counts, over the
  // async ring. Every sent buffer is delivered exactly once (delivered === sent),
  // and at rest free + held === count.
  const ratios = [
    { name: "1:1", prod: 1, read: 1 },
    { name: "1000:1", prod: 1000, read: 1 },
    { name: "1:1000", prod: 1, read: 1000 },
  ];
  for (const count of [2, 3, 8]) {
    for (const ratio of ratios) {
      const [pt, ct] = pair();
      const prod = frameChannel(pt, { stride: 8, capacity: 16 }, { role: "producer", mode: "transfer", count });
      let delivered = 0;
      const cons = frameChannel(ct, { stride: 8, capacity: 16 }, {
        role: "consumer", mode: "transfer", count, onFrame: () => { delivered++; }
      });
      let v = 0;
      const fill = (f) => { f[0] = v; };
      let ticks = 0, sent = 0, sourceDropped = 0;
      for (let r = 0; r < 8; r++) {
        for (let p = 0; p < ratio.prod; p++) {
          v++; ticks++;
          if (prod.produce(fill)) sent++; else sourceDropped++;
          if (prod.free > count) throw fail("T4 bounded: free=" + prod.free + " > count=" + count + " [" + ratio.name + "]", ticks);
          if (prod.free < 0) throw fail("T4: negative free " + prod.free, ticks);
        }
        await drain();
        for (let c = 0; c < ratio.read; c++) cons.read();
        await drain();
      }
      await drain();
      if (sent + sourceDropped !== ticks) throw fail("T4 accounting: sent(" + sent + ")+dropped(" + sourceDropped + ") != ticks(" + ticks + ") [" + ratio.name + " count=" + count + "]");
      if (!receivedOk(cons.received, delivered, sent)) throw fail("T4: received(" + cons.received + ")/delivered(" + delivered + ")/sent(" + sent + ") disagree -- a frame was lost, duplicated, or miscounted on the wire [" + ratio.name + " count=" + count + "]");
      if (ratio.prod > count && sourceDropped === 0) throw fail("T4: burst " + ratio.name + " count=" + count + " never dropped at source -- backpressure not exercised (decorative)");
      const held = cons.read() !== null ? 1 : 0;
      if (!poolConservedOk(prod.free, held, count)) throw fail("T4 conservation: free(" + prod.free + ")+held(" + held + ") != count(" + count + ") [" + ratio.name + "]");
      prod.dispose(); cons.dispose();
      if (prod.free !== 0) throw fail("T4: dispose did not zero producer free (" + prod.free + ") [" + ratio.name + "]");
    }
  }

  // (2) Bursty random pacing: random-size produce bursts, random read counts,
  // random drain points. Conservation + accounting must survive the chaos.
  {
    const count = 3;
    const [pt, ct] = pair();
    const prod = frameChannel(pt, { stride: 8, capacity: 8 }, { role: "producer", mode: "transfer", count });
    let delivered = 0;
    const cons = frameChannel(ct, { stride: 8, capacity: 8 }, {
      role: "consumer", mode: "transfer", count, onFrame: () => { delivered++; }
    });
    let v = 0;
    const fill = (f) => { f[0] = v; };
    let ticks = 0, sent = 0, sourceDropped = 0;
    for (let r = 0; r < 64; r++) {
      const burst = 1 + ((rand() * 20) | 0);
      for (let p = 0; p < burst; p++) { v++; ticks++; if (prod.produce(fill)) sent++; else sourceDropped++; }
      if (prod.free > count) throw fail("T4 bursty bounded: free=" + prod.free + " > count=" + count, ticks);
      if (rand() < 0.5) await drain();
      const reads = (rand() * 5) | 0;
      for (let c = 0; c < reads; c++) cons.read();
      if (rand() < 0.5) await drain();
    }
    await drain();
    if (sent + sourceDropped !== ticks) throw fail("T4 bursty accounting: " + sent + "+" + sourceDropped + " != " + ticks);
    if (delivered !== sent) throw fail("T4 bursty: delivered(" + delivered + ") != sent(" + sent + ")");
    const held = cons.read() !== null ? 1 : 0;
    if (!poolConservedOk(prod.free, held, count)) throw fail("T4 bursty conservation: free(" + prod.free + ")+held(" + held + ") != count(" + count + ")");
    prod.dispose(); cons.dispose();
  }

  // (3) A fill that throws: the buffer returns to `free`, the pool stays intact,
  // and a subsequent normal produce still works. Synchronous ring for determinism.
  for (const count of [2, 3, 8]) {
    const [pt, ct] = syncPair(false);
    const prod = frameChannel(pt, { stride: 8, capacity: 4 }, { role: "producer", mode: "transfer", count });
    const cons = frameChannel(ct, { stride: 8, capacity: 4 }, { role: "consumer", mode: "transfer", count });
    if (prod.free !== count) throw fail("T4 throw: fresh free " + prod.free + " != count " + count);
    let threw = false;
    try { prod.produce(() => { throw new Error("boom"); }); }
    catch (e) { threw = e.message === "boom"; }
    if (!threw) throw fail("T4 throw: throwing fill did not propagate");
    if (prod.free !== count) throw fail("T4 throw: pool not intact after throw (free=" + prod.free + " != count=" + count + ")");
    let v = 0;
    if (!prod.produce((f) => { f[0] = ++v; })) throw fail("T4 throw: normal produce failed after a throwing fill (count=" + count + ")");
    if (!cons.read()) throw fail("T4 throw: consumer read null after a good produce");
    prod.dispose(); cons.dispose();
  }

  // (4) Dispose mid-flight from each side: buffers on the wire when dispose lands
  // must not crash the drain, and the disposed side is inert afterwards.
  {
    const count = 4;
    const [pt, ct] = pair();
    const prod = frameChannel(pt, { stride: 8, capacity: 8 }, { role: "producer", mode: "transfer", count });
    const cons = frameChannel(ct, { stride: 8, capacity: 8 }, { role: "consumer", mode: "transfer", count });
    let v = 0;
    const fill = (f) => { f[0] = ++v; };
    for (let p = 0; p < count; p++) prod.produce(fill);  // fill the wire, undrained
    prod.dispose();                                      // dispose mid-flight
    await drain();                                       // deliveries land post-dispose
    if (prod.free !== 0) throw fail("T4 dispose(prod): free not zeroed (" + prod.free + ")");
    if (prod.produce(fill)) throw fail("T4 dispose(prod): produce succeeded after dispose");
    cons.dispose();
  }
  {
    const count = 4;
    const [pt, ct] = pair();
    const prod = frameChannel(pt, { stride: 8, capacity: 8 }, { role: "producer", mode: "transfer", count });
    const cons = frameChannel(ct, { stride: 8, capacity: 8 }, { role: "consumer", mode: "transfer", count });
    let v = 0;
    const fill = (f) => { f[0] = ++v; };
    for (let p = 0; p < count; p++) prod.produce(fill);
    cons.dispose();                                      // dispose mid-flight
    await drain();
    if (cons.read() !== null) throw fail("T4 dispose(cons): read non-null after dispose");
    prod.dispose();
  }

  // (5) Shared-mode backpressure parity: the writer never starves (produce always
  // true) yet drops are still counted, and conservation is free === count.
  if (SAB_OK) {
    for (const count of [2, 3, 8]) {
      const [pt, ct] = syncPair(true);
      const prod = frameChannel(pt, { stride: 8, capacity: 16 }, { role: "producer", mode: "shared", count });
      const cons = frameChannel(ct, { stride: 8, capacity: 16 }, { role: "consumer", mode: "shared", count });
      if (prod.mode !== "shared" || cons.mode !== "shared") throw fail("T4 shared: negotiation failed (count=" + count + ")");
      let v = 0;
      const fill = (f) => { f[0] = ++v; };
      let ticks = 0, sent = 0;
      prod.produce(fill); cons.read();                  // seed lastFrame for drop accounting
      for (let i = 0; i < 5000; i++) {
        ticks++; if (prod.produce(fill)) sent++;
        if ((i & 63) === 0) cons.read();
      }
      if (sent !== ticks) throw fail("T4 shared: writer starved (sent " + sent + " != ticks " + ticks + ", count=" + count + ")");
      if (prod.free !== count) throw fail("T4 shared conservation: free(" + prod.free + ") != count(" + count + ")");
      cons.read();
      if (cons.dropped <= 0) throw fail("T4 shared: no drops counted under a 64:1 read ratio (count=" + count + ")");
      prod.dispose(); cons.dispose();
    }
  }
}

// ---------------------------------------------------------------------------
// T8 -- cross-package LAYOUT stride conformance (W2). lite-gl instance layouts
// have a fixed float stride per primitive; a frame channel must carry them with
// `i * stride` indexing intact across the boundary. There is NO lite-gl runtime
// dependency (zero deps), so the strides are local constants that MIRROR lite-gl.
// Asserts view.length === capacity * stride, that per-instance indexing survives
// the hop unmodified, and that a projected field round-trips bit-for-bit in BOTH
// transfer and shared mode.
// ---------------------------------------------------------------------------
async function t8() {
  // Mirrors lite-gl LAYOUT: POINT packs 8 floats/instance, QUAD and LINE 9.
  const POINT = 8, QUAD = 9, LINE = 9;
  if (LINE !== QUAD) throw fail("T8: LINE/QUAD stride constants drifted");
  const capacity = 64;
  // A float with a full mantissa, so a truncated/reinterpreted lane is caught.
  const probe = Math.fround(Math.PI);
  const bitsOf = (x) => { const a = new Float32Array(1); a[0] = x; return new Uint32Array(a.buffer)[0]; };
  const probeBits = bitsOf(probe);

  const check = (stride, typed, mode) => {
    const [pt, ct] = syncPair(typed);
    const prod = frameChannel(pt, { stride, capacity }, { role: "producer", mode, count: 3 });
    const cons = frameChannel(ct, { stride, capacity }, { role: "consumer", mode, count: 3 });
    if (prod.mode !== mode || cons.mode !== mode) throw fail("T8: negotiated " + prod.mode + "/" + cons.mode + " not " + mode + " (stride " + stride + ")");
    if (prod.stride !== stride) throw fail("T8: stride drifted (" + prod.stride + " != " + stride + ")");
    if (prod.capacity !== capacity) throw fail("T8: capacity drifted (" + prod.capacity + " != " + capacity + ")");
    if (prod.byteLength !== capacity * stride * 4) throw fail("T8: byteLength " + prod.byteLength + " != capacity*stride*4 (" + (capacity * stride * 4) + ")");

    // Fill every lane with its own flat index (< 2^24, exact in f32) and pin the
    // producer-side view length to capacity * stride.
    let producerViewLen = -1;
    prod.produce((view) => {
      producerViewLen = view.length;
      for (let i = 0; i < capacity; i++) {
        for (let f = 0; f < stride; f++) view[i * stride + f] = i * stride + f;
      }
    });
    if (producerViewLen !== capacity * stride) throw fail("T8: producer view.length " + producerViewLen + " != capacity*stride " + (capacity * stride) + " (mode " + mode + ")");

    const got = cons.read();
    if (!got) throw fail("T8: consumer read null (mode " + mode + ")");
    if (got.length !== capacity * stride) throw fail("T8: consumer view.length " + got.length + " != capacity*stride " + (capacity * stride) + " (mode " + mode + ")");
    for (let i = 0; i < capacity; i++) {
      for (let f = 0; f < stride; f++) {
        const want = i * stride + f;
        if (got[i * stride + f] !== want) throw fail("T8: lane [" + i + "*" + stride + "+" + f + "]=" + got[i * stride + f] + " != " + want + " (mode " + mode + ")", i);
      }
    }

    // Projected instance field round-trips bit-for-bit: zero the frame, set one
    // field of one instance, and compare the raw f32 bits after the hop.
    const inst = 7, field = 3;
    prod.produce((view) => { for (let k = 0; k < view.length; k++) view[k] = 0; view[inst * stride + field] = probe; });
    const got2 = cons.read();
    if (!got2) throw fail("T8: consumer read null on the projection frame (mode " + mode + ")");
    if (bitsOf(got2[inst * stride + field]) !== probeBits) throw fail("T8: projected field bits " + bitsOf(got2[inst * stride + field]) + " != " + probeBits + " (mode " + mode + ")");

    prod.dispose(); cons.dispose();
  };

  check(POINT, false, "transfer");
  check(QUAD, false, "transfer");
  if (SAB_OK) { check(POINT, true, "shared"); check(QUAD, true, "shared"); }
}

// M9: L9 in the retention child, the models here, the GC lane in the gc child.
async function m9() {
  log("    M9 L9: read in the retention child, its lines are under T3");
  gate("M9 L9");
  await m9Models();
  log("    M9 GC: read in the gc child, its lines are under T6");
  gate("M9 GC", "gc");
}

// MF: what a job keeps in the retention child, the rest here.
async function mf() {
  log("    MF kept: read in the retention child, its lines are under T3");
  gate("MF kept");
  await mfTier();
}

// M15: what a job keeps in the retention child, the models here, what it collects in the gc child.
async function m15() {
  log("    M15 L9: read in the retention child, its lines are under T3");
  gate("M15 L9");
  m15Models();
  log("    M15 GC: read in the gc child, its lines are under T6");
  gate("M15 GC", "gc");
}

// ---------------------------------------------------------------------------
// Entry modes "retention" and "gc"; any other is an error. A gate that throws gives its reason and the next one runs;
// the exit code is 0 either way, because the report says it. A gate returns { m, rep }, a GC lane { got, gc },
// or the count of its reports.
// ---------------------------------------------------------------------------
async function childMain(mode) {
  const runs = {
    retention: [
      ["T3 T6-real shared", t3Real],
      ["T6 transfer", () => t6Run(false, "transfer")],
      ["T6 shared", () => t6Run(true, "shared")],
      ["U2 moved shared", () => t6Moved("U2 moved shared", 0)],
      ["U2 past 2^31 shared", () => t6Moved("U2 past 2^31 shared", U2_PAST)],
      ["T9 read", t9Read],
      ["T9 Set", t9Set],
      ["T9 12 B/op", t9Twelve],
      ["M9 L9", m9Retention],
      ["MF kept", mfRetention],
      ["M15 L9", m15Retention],
    ],
    gc: [["T6 GC", t6Gc], ["M9 GC", m9Gc], ["M15 GC", m15Gc]],
  };
  if (!Object.hasOwn(runs, mode)) {          // one line, no trace: T9 asks for it on every run
    log("    child: unknown entry mode '" + mode + "'");
    process.exit(1);
  }
  const gates = [];
  for (const [name, run] of runs[mode]) {
    const g = { name, got: "", why: "", bytesPerOp: null, gc: null };
    try {
      const r = await run();
      if (typeof r === "string") g.got = r;
      else if (r?.gc) Object.assign(g, r);
      else if (r) Object.assign(g, { got: r.rep.verdict, bytesPerOp: r.m.bytesPerOp });
    } catch (e) {
      g.why = e.message || "threw " + e;
      g.gc = e.gc ?? null;
    }
    gates.push(g);
  }
  const report = JSON.stringify({ seed: SEED, gates }) + "\n";
  await new Promise(() => { process.stdout.write(report, () => process.exit(0)); });
}

// ---------------------------------------------------------------------------
// Tier registry. Placeholder tiers carry `pending` (the owning session) instead
// of a `run` -- they are named and present but claim no coverage, so they never
// print "ok".
// ---------------------------------------------------------------------------
const TIERS = [
  { name: "T0", run: t0 },
  { name: "T1", run: t1 },
  { name: "T2", run: t2 },
  { name: "T3", run: t3 },
  { name: "T4", run: t4 },
  { name: "T5", run: t5 },
  { name: "T6", run: t6 },
  { name: "T7", run: t7 },
  { name: "T8", run: t8 },
  { name: "T9", run: t9 },
  { name: "MP", run: mpTier },
  { name: "M1", run: m1Tier },
  { name: "M3", run: m3Tier },
  { name: "M4", run: m4Tier },
  { name: "M5", run: m5Tier },
  { name: "M6", run: m6Tier },
  { name: "M7", run: m7Tier },
  { name: "M8", run: m8Tier },
  { name: "FT", run: ftTier },
  { name: "M2", run: m2Tier },
  { name: "M9", run: m9 },
  { name: "M10", run: m10Tier },
  { name: "M11", run: m11Tier },
  { name: "M12", run: m12Tier },
  { name: "M13", run: m13Tier },
  { name: "MF", run: mf },
  { name: "M14", run: m14Tier },
  { name: "M15", run: m15 },
  { name: "MC", run: mcTier },
  { name: "MO", run: moTier },
  { name: "MQO", run: mqoTier },
];

if (process.argv[2] !== undefined) await childMain(process.argv[2]);   // it exits

let failed = false;
for (const tier of TIERS) {
  if (tier.pending) {
    log("  " + tier.name + " pending -- " + tier.pending);
    continue;
  }
  try {
    await tier.run();
    log("  " + tier.name + " ok");
  } catch (e) {
    log("  " + tier.name + " FAIL: " + e.message);
    if (e.seed !== undefined) log("    replay: TORTURE_SEED=" + e.seed + (e.op !== undefined ? " (op " + e.op + ")" : ""));
    failed = true;
    break;
  }
}

// A gate that no tier asked for has not passed, and its reason would be lost.
if (!failed) {
  const left = Object.entries(CHILDREN).flatMap(([mode, { gates }]) => gates.map(([name]) => name)
    .filter((name) => !reports[mode]?.find((g) => g.name === name)?.asked).map((name) => mode + " " + name));
  if (left.length !== 0) { log("  FAIL: no tier asked for " + left.join(", ")); failed = true; }
}

// The gc numbers: the clean rows of T6 GC, also when they are why it failed; "n/a" when it was not read.
const t6Read = reports.gc?.find((g) => g.name === "T6 GC")?.gc;
log(
  "GATE leak=size " + metrics.leakSize + "/0 findings=" + metrics.findings +
  " warnings=" + metrics.warnings +
  " | gc major=" + (t6Read?.major ?? "n/a") + " minor=" + (t6Read?.minor ?? "n/a") +
  " maxMs=" + perOp(t6Read?.maxMs ?? null) +
  " | alloc=" + perOp(metrics.bytesPerOp) + " B/op"
);

// Exit via the write callback so the "ok" byte is flushed to a pipe before the
// process tears down -- process.exit() alone races the async stdout drain now
// that real worker threads make stdout buffered.
if (failed) {
  process.exitCode = 1;
  process.stderr.write("", () => process.exit(1));
} else {
  process.stdout.write("ok\n", () => process.exit(0));
}
