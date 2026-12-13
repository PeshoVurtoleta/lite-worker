// test/torture/frame-tear.mjs -- the FT tier: readInto() against a real producer
// thread, on ARM (Part 1 of the w3c fix unit). Registered by test/torture.mjs
// after M8 as { name: "FT", run: ftTier }.
//
// Why a tier: the seqlock in readInto() copies a slot that the producer may be
// refilling, then re-checks SEQ. By ARM's rules the re-check can be satisfied
// before the copy's loads, so a torn frame is returned as good. The consumer's
// own store to a private word (`Atomics.store(fence, 0, 0)`, H3 in plan-P1)
// sits between the copy and the re-check and orders them. Nothing in the JS
// spec says so; only this tier sees it.
//
// One Worker.js text, three builds (data: URLs, no temp files), each against a
// producer thread running that build's own serialized source:
//   oldText  the live text with the H3 store removed. Must tear on arm64
//            ("decorative" if it never does: the tier would prove nothing).
//            Elsewhere a miss is logged "not provable here", never proof.
//   live     the text as it is. A torn frame is a FAIL; fewer than 1.4M good
//            reads is a FAIL ("not enough reads": at the 10-per-million rate
//            P(0 tears in N reads) = exp(-N / 100,000), so 1.4M gives 8e-7).
//            Fewer than 1.4M DIFFERENT frames is a FAIL too: a producer that
//            died or stopped leaves one good frame in place, and re-reading it
//            gives any number of good reads that cannot tear. The thread's
//            "error" event cannot say so: it is not delivered while the
//            synchronous read loop runs.
//   noCheck  the SEQ re-check replaced by `if (true) {`. Must tear on every CPU:
//            the copy races the fill whatever the memory model.
// Frames: stride 4, capacity 4 (16 floats), count 2, shared, no pause, every
// float of frame n = n % 2^24. A frame whose floats disagree is a torn frame.
// Then A4: 64 attach / dispose cycles with the consumers still held; the 64
// fence SABs (256 bytes each) must all be collected (WeakRef + lite-leak).
//
// Expected values come from plan-P1 (A4, A5), not from a run. There is no PRNG:
// the producer's ids are a counter and the only noise is thread timing.
//
// Standalone: node --expose-gc test/torture/frame-tear.mjs   (fails closed
// without gc).

import { readFileSync, realpathSync } from "node:fs";
import { Worker as NodeWorker } from "node:worker_threads";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { arch } from "node:process";
import { nodeThreadTransport, syncPair, settle, makeTracker, NOOP_CLEANUP } from "./harness.mjs";
import { splice, importText } from "./parity-trace.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
const WORKER_PATH = join(HERE, "..", "..", "Worker.js");
const THREAD_ENTRY = fileURLToPath(import.meta.resolve("./thread-entry.mjs"));

const log = (s) => process.stderr.write(s + "\n");
const SEED = process.env.TORTURE_SEED ? (parseInt(process.env.TORTURE_SEED, 10) | 0) : 0x1a2b3c4d;
const SAB_OK = typeof SharedArrayBuffer !== "undefined" && typeof Atomics !== "undefined";

function fail(msg) {
  const e = new Error(msg);
  e.seed = SEED;
  return e;
}

// The text the tier matches: the fence store and the SEQ re-check (comment C3
// in Worker.js says so). Whitespace is exact on purpose.
const STORE = "        Atomics.store(fence, 0, 0);\n";
const CHECK = "        if (Atomics.load(hdr, SEQ) === s0) {";
const PAIR = STORE + CHECK;
const NO_CHECK = STORE + "        if (true) {";
const STORE_TOKEN = "Atomics.store(fence, 0, 0);";

const CFG = { stride: 4, capacity: 4, count: 2 };
const LANES = CFG.stride * CFG.capacity;
const MIN_LIVE_GOOD = 1.4e6;
const LIVE_GOOD = 1e7;
const CAP_MS = 20000;
const A4_CYCLES = 64;
const FENCE_BYTES = 256;

// --- the producer thread: no pause, every lane of frame n carries n % 2^24.
function ftProducer(ctx) {
  ctx.on("go", function (cfg) {
    var chan = ctx.frameChannel(
      { stride: cfg.stride, capacity: cfg.capacity },
      { role: "producer", mode: "shared", count: cfg.count }
    );
    var lanes = cfg.stride * cfg.capacity;
    var id = 0;
    var fill = function (view) {
      var v = id % 16777216;
      for (var k = 0; k < lanes; k++) view[k] = v;
    };
    for (;;) { id++; chan.produce(fill); }
  });
}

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

// out = [reads, good, torn, goodAtFirstTear (-1 = none), ms, fresh]; fresh = good
// reads whose frame differs from the one before. A new function per cell (unique comment) so the loop stays monomorphic.
let loopN = 0;
function makeLoop() {
  // eslint-disable-next-line no-new-func
  return new Function("cons", "dst", "maxGood", "stopOnTear", "capMs", "out",
    "/* ft-loop " + (++loopN) + " */\n" +
    "var lanes = dst.length, reads = 0, good = 0, torn = 0, first = -1, fresh = 0, prev = -1, t0 = Date.now(), deadline = t0 + capMs;\n" +
    "for (;;) {\n" +
    "  reads++;\n" +
    "  if (cons.readInto(dst)) {\n" +
    "    good++;\n" +
    "    var v = dst[0];\n" +
    "    if (v !== prev) { fresh++; prev = v; }\n" +
    "    for (var k = 1; k < lanes; k++) { if (dst[k] !== v) { torn++; if (first < 0) first = good; break; } }\n" +
    "    if (good >= maxGood || (stopOnTear && torn > 0)) break;\n" +
    "  }\n" +
    "  if ((reads & 8191) === 0 && Date.now() > deadline) break;\n" +
    "}\n" +
    "out[0] = reads; out[1] = good; out[2] = torn; out[3] = first; out[4] = Date.now() - t0; out[5] = fresh;\n");
}

/** One build, one real producer thread. Returns { reads, good, torn, first, ms, fresh, src }. */
async function runBuild(text, maxGood, stopOnTear) {
  const mod = await importText(text);
  const src = mod.defineWorker(ftProducer)._source;
  const worker = new NodeWorker(THREAD_ENTRY, { workerData: { source: src } });
  let werr = null;
  worker.on("error", (e) => { werr = e; });
  const transport = nodeThreadTransport(worker);
  const cons = mod.frameChannel(transport, { stride: CFG.stride, capacity: CFG.capacity },
    { role: "consumer", mode: "shared", count: CFG.count });
  try {
    transport.post("go", CFG);
    await waitFor(() => cons.shared || werr, 8000, "FT handshake");
    if (werr) throw fail("FT: producer thread error: " + werr.message);
    if (!cons.shared) throw fail("FT: the consumer never negotiated shared mode");
    const dst = new Float32Array(LANES), out = new Float64Array(6);
    makeLoop()(cons, dst, maxGood, stopOnTear, CAP_MS, out);
    if (werr) throw fail("FT: producer thread error: " + werr.message);
    return { reads: out[0], good: out[1], torn: out[2], first: out[3], ms: out[4], fresh: out[5], src };
  } finally {
    cons.dispose();
    await worker.terminate();
  }
}

// --- A4: the fence is released by dispose(). Consumers stay referenced, so a
// fence that dispose() does not null out is still reachable through the closure.
async function a4(liveText) {
  const mod = await importText(liveText);
  const Real = globalThis.SharedArrayBuffer;
  const sizes = new Map(), fences = [];
  const { tracker } = makeTracker();
  class SpySAB extends Real {
    constructor(n, o) {
      super(n, o);
      sizes.set(n, (sizes.get(n) || 0) + 1);
      if (n === FENCE_BYTES) { fences.push(new WeakRef(this)); tracker.track(this, NOOP_CLEANUP, "ft-fence"); }
    }
  }
  const held = [];
  globalThis.SharedArrayBuffer = SpySAB;
  try {
    for (let i = 0; i < A4_CYCLES; i++) {
      const [pt, ct] = syncPair(true);
      const prod = mod.frameChannel(pt, { stride: CFG.stride, capacity: CFG.capacity }, { role: "producer", mode: "shared", count: CFG.count });
      const cons = mod.frameChannel(ct, { stride: CFG.stride, capacity: CFG.capacity }, { role: "consumer", mode: "shared", count: CFG.count });
      if (!cons.shared) throw fail("FT A4: cycle " + i + " did not attach in shared mode");
      prod.dispose(); cons.dispose();
      held.push(cons);
    }
  } finally {
    globalThis.SharedArrayBuffer = Real;
  }
  await settle(); await settle(); await settle();
  const seen = sizes.get(FENCE_BYTES) || 0;
  const alive = fences.filter((w) => w.deref() !== undefined).length;
  const size = tracker.size();
  const why = [];
  if (seen !== A4_CYCLES) why.push("A4: " + seen + " fences seen, not " + A4_CYCLES);
  if (alive !== 0) why.push("A4: " + alive + " of " + fences.length + " fences still alive after dispose() (fence = null missing?)");
  if (size !== 0) why.push("A4: tracker.size() " + size + " != 0");
  log("    FT A4: cycles=" + A4_CYCLES + " held=" + held.length + " fences seen=" + seen + " alive=" + alive + " tracker.size()=" + size);
  return why;
}

/** Resolves to "" or to the "not provable here (<arch>)" note; throws on any failure. */
export async function ftTier() {
  if (!SAB_OK) throw fail("FT: no SharedArrayBuffer/Atomics (fail closed)");
  if (typeof globalThis.gc !== "function") throw fail("FT: run with --expose-gc (fail closed)");
  const liveText = readFileSync(WORKER_PATH, "utf8");
  let oldText, noCheckText;
  try {
    oldText = splice(liveText, PAIR, CHECK);
    noCheckText = splice(liveText, PAIR, NO_CHECK);
  } catch (e) {
    throw fail("FT: " + e.message + " (Worker.js no longer holds the fence store above the SEQ re-check; update frame-tear.mjs on purpose)");
  }
  const onArm = arch === "arm64";
  const problems = [];
  const builds = [
    { name: "oldText", text: oldText, maxGood: onArm ? 2e7 : 2e6, stop: true, store: false },
    { name: "live", text: liveText, maxGood: LIVE_GOOD, stop: false, store: true },   // FT-LIVE
    { name: "noCheck", text: noCheckText, maxGood: 2e7, stop: true, store: true },
  ];
  const r = {};
  let unproven = "";
  for (const b of builds) {
    const x = await runBuild(b.text, b.maxGood, b.stop);
    r[b.name] = x;
    // H3 present / absent in what the child thread really ran.
    const has = x.src.includes(STORE_TOKEN);
    if (has !== b.store) problems.push(b.name + ": the thread source " + (has ? "has" : "lacks") + " the fence store, expected " + (b.store ? "present" : "absent"));
    if (b.name === "noCheck" && x.src.includes(CHECK)) problems.push("noCheck: the thread source still has the SEQ re-check");
    log("    FT " + b.name + ": reads=" + x.reads + " good=" + x.good + " fresh=" + x.fresh + " torn=" + x.torn +
      " first tear at good read " + (x.first < 0 ? "none" : x.first) + " ms=" + x.ms + " arch=" + arch);
    if (b.name === "oldText" && x.torn === 0) {
      if (onArm) problems.push("oldText: 0 torn frames in " + x.good + " good reads on arm64: the tier is decorative");
      else { unproven = "not provable here (" + arch + ")"; log("    FT oldText: " + unproven); }
    }
    if (b.name === "live") {
      if (x.torn >= 1) problems.push("live: torn frame: " + x.torn + " torn frame(s) returned as good in " + x.good + " good reads");
      if (x.good < MIN_LIVE_GOOD) problems.push("live: not enough reads: " + x.good + " good reads < " + MIN_LIVE_GOOD);
      if (x.fresh < MIN_LIVE_GOOD) problems.push("live: only " + x.fresh + " different frames read");
    }
    if (b.name === "noCheck" && x.torn === 0) problems.push("noCheck: 0 torn frames in " + x.good + " good reads: the re-check control is decorative");
  }
  for (const w of await a4(liveText)) problems.push(w);
  log("    FT last: live good=" + r.live.good + " torn=" + r.live.torn + "; oldText first tear at " +
    (r.oldText.first < 0 ? "none" : r.oldText.first) + "; noCheck first tear at " + (r.noCheck.first < 0 ? "none" : r.noCheck.first) +
    (unproven ? "; " + unproven : ""));
  if (problems.length !== 0) throw fail("FT: " + problems.join("; "));
  return unproven;
}

// Standalone run.
if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const t0 = Date.now();
  try {
    const note = await ftTier();
    log("  FT ok (" + (Date.now() - t0) + " ms)" + (note ? "; " + note : ""));
    process.exit(0);
  } catch (e) {
    log("  FT FAIL: " + e.message);
    log("    replay: TORTURE_SEED=" + e.seed);
    process.exit(1);
  }
}
