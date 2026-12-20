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
//   live     the text as it is. Stops at 10M good reads or at 20 s; below the
//            floor (1.4M good reads of 1.4M different frames) it goes on, to
//            90 s at the most: a hosted x64 runner once gave 616,457 good
//            reads in 20 s. A torn frame is a FAIL; fewer than 1.4M good reads
//            is a FAIL ("not enough reads": at the 10-per-million rate
//            P(0 tears in N reads) = exp(-N / 100,000), so 1.4M gives 8e-7).
//            Fewer than 1.4M DIFFERENT frames is a FAIL too: a producer that
//            died or stopped leaves one good frame in place, and re-reading it
//            gives any number of good reads that cannot tear. The thread's
//            "error" event cannot say so: it is not delivered while the
//            synchronous read loop runs. Such a run costs the whole 90 s.
//   noCheck  the SEQ re-check replaced by `if (true) {`. Must tear on every CPU:
//            the copy races the fill whatever the memory model.
// oldText and noCheck stop at their first tear or at 20 s. noCheck also stops at 20M good reads, oldText off arm64
// at 2M. On arm64 only the clock ends an oldText that does not tear: on a loaded host the first tear can come late,
// and a limit of 20M reads then said "decorative" with no fault.
// Before them, with no thread: loopControls() runs the same loop and the same
// judge over a stub consumer and a stub clock (slow, dead, dying and fast
// producers, one late tear, a reader that gets nothing) and compares the stop and the exact verdicts. It
// sees the rule, not the threads, the real clock or the engine.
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
import { nodeThreadTransport, syncPair, settleAll, makeTracker, NOOP_CLEANUP } from "./harness.mjs";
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
const HARD_MS = 90000;
// When a build's read loop stops: at the first tear (stopOnTear); at maxGood good reads or past softMs, but neither
// before `floor` different frames; past hardMs whatever was read.
const LIVE_LIM = Object.freeze({ maxGood: LIVE_GOOD, floor: MIN_LIVE_GOOD, softMs: CAP_MS, hardMs: HARD_MS, stopOnTear: false });
const tearLim = (maxGood) => ({ maxGood, floor: 0, softMs: CAP_MS, hardMs: CAP_MS, stopOnTear: true });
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
// reads whose frame differs from the one before, so fresh <= good and the floor is asked of fresh alone. `now` is
// Date.now, or a control's clock; it is read once in 8,192 reads. A new function per cell (unique comment) so the loop stays monomorphic.
let loopN = 0;
function makeLoop() {
  // eslint-disable-next-line no-new-func
  return new Function("cons", "dst", "lim", "now", "out",
    "/* ft-loop " + (++loopN) + " */\n" +
    "var maxGood = lim.maxGood, floor = lim.floor, softMs = lim.softMs, hardMs = lim.hardMs, stopOnTear = lim.stopOnTear;\n" +
    "var lanes = dst.length, reads = 0, good = 0, torn = 0, first = -1, fresh = 0, prev = -1, t = 0, t0 = now();\n" +
    "for (;;) {\n" +
    "  reads++;\n" +
    "  if (cons.readInto(dst)) {\n" +
    "    good++;\n" +
    "    var v = dst[0];\n" +
    "    if (v !== prev) { fresh++; prev = v; }\n" +
    "    for (var k = 1; k < lanes; k++) { if (dst[k] !== v) { torn++; if (first < 0) first = good; break; } }\n" +
    "    if ((good >= maxGood && fresh >= floor) || (stopOnTear && torn > 0)) break;\n" +
    "  }\n" +
    "  if ((reads & 8191) === 0) { t = now() - t0; if (t > hardMs || (t > softMs && fresh >= floor)) break; }\n" +
    "}\n" +
    "out[0] = reads; out[1] = good; out[2] = torn; out[3] = first; out[4] = now() - t0; out[5] = fresh;\n");
}

/** The live verdicts: a list of problems, [] = good. The real run and the controls are judged here. */
function judgeLive(x) {
  const why = [];
  if (x.torn >= 1) why.push("live: torn frame: " + x.torn + " torn frame(s) returned as good in " + x.good + " good reads");
  if (x.good < MIN_LIVE_GOOD) why.push("live: not enough reads: " + x.good + " good reads < " + MIN_LIVE_GOOD);
  if (x.fresh < MIN_LIVE_GOOD) why.push("live: only " + x.fresh + " different frames read");
  return why;
}

// --- the controls of the stop rule and the judge. Read r (from 1) comes at r * msPerRead on the stub's clock and is
// good, unless the row says `refused`. It brings the next frame, but every `again`-th read (0 = none) and all reads
// after frame `last` bring the one before; read `tearAt` has one wrong float, in the last lane. Expected values by
// hand: a stop by the clock is the first multiple of 8,192 reads past the limit.
const CONTROLS = [
  // 640,000 reads in 20 s, as slow as the host that gave 616,457. 1.4M different frames = 1,680,000 reads (52.5 s).
  { name: "a slow producer", msPerRead: 1 / 32, again: 6, lim: LIVE_LIM, reads: 1687552, want: [] },
  // Both lines, as that host printed them: good reads below the floor are different frames below it too.
  { name: "b slow producer, 20 s cap", msPerRead: 1 / 32, again: 6, lim: { ...LIVE_LIM, hardMs: CAP_MS }, reads: 647168,
    want: ["live: not enough reads: 647168 good reads < 1400000", "live: only 539307 different frames read"] },
  // 1/128: past LIVE_GOOD good reads before 90 s, so it also shows that many re-reads do not end the run.
  { name: "c dead producer", msPerRead: 1 / 128, last: 1, lim: LIVE_LIM, reads: 11526144, want: ["live: only 1 different frames read"] },
  // One frame short of the floor.
  { name: "d producer that dies", msPerRead: 1 / 32, last: 1399999, lim: LIVE_LIM, reads: 2883584, want: ["live: only 1399999 different frames read"] },
  // In the last 8,192 reads, on a re-read frame (1,687,548 is a multiple of 6): late and repeated frames are checked too.
  { name: "e a tear at 53 s", msPerRead: 1 / 32, again: 6, tearAt: 1687548, lim: LIVE_LIM, reads: 1687552,
    want: ["live: torn frame: 1 torn frame(s) returned as good in 1687552 good reads"] },
  { name: "f fast producer", msPerRead: 1 / 1024, lim: LIVE_LIM, reads: 10000000, want: [] },
  { name: "f2 over the floor at 20 s", msPerRead: 1 / 128, lim: LIVE_LIM, reads: 2564096, want: [] },
  // The clock is asked on refused reads too: without that a starved reader never ends.
  { name: "g every read refused", msPerRead: 1 / 32, refused: true, lim: LIVE_LIM, reads: 2883584,
    want: ["live: not enough reads: 0 good reads < 1400000", "live: only 0 different frames read"] },
];

function loopControls() {
  const t0 = Date.now(), why = [], dst = new Float32Array(LANES), out = new Float64Array(6);
  for (const c of CONTROLS) {
    const again = c.again || 0, last = c.last || Infinity, tearAt = c.tearAt || 0;
    let r = 0, id = 0;
    const cons = {
      readInto(d) {
        if (++r > 2 * c.reads) throw fail("control " + c.name + ": still reading at read " + r + ", expected to stop at " + c.reads);
        if (c.refused) return false;
        if (id < last && (again === 0 || r % again !== 0)) id++;
        for (let k = 0; k < LANES; k++) d[k] = id;
        if (r === tearAt) d[LANES - 1] = id - 1;
        return true;
      },
    };
    const clock = () => r * c.msPerRead;
    try { makeLoop()(cons, dst, c.lim, clock, out); } catch (e) { why.push(e.message); continue; }
    const got = judgeLive({ good: out[1], torn: out[2], fresh: out[5] });
    if (out[0] !== c.reads) why.push("control " + c.name + ": stopped at read " + out[0] + " (" + Math.round(out[4]) + " ms), expected " + c.reads);
    if (JSON.stringify(got) !== JSON.stringify(c.want)) why.push("control " + c.name + ": verdicts " + JSON.stringify(got) + ", expected " + JSON.stringify(c.want));
  }
  log("    FT controls: " + CONTROLS.length + " run, " + why.length + " wrong, ms=" + (Date.now() - t0));
  return why;
}

/** One build, one real producer thread. Returns { reads, good, torn, first, ms, fresh, src }. */
async function runBuild(text, lim) {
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
    makeLoop()(cons, dst, lim, Date.now, out);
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
  await settleAll();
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
  // A wrong control means a wrong stop rule or judge: no live verdict would count, so end here.
  const wrong = loopControls();
  if (wrong.length !== 0) throw fail("FT: " + wrong.join("; "));
  const onArm = arch === "arm64";
  const problems = [];
  const builds = [
    { name: "oldText", text: oldText, lim: tearLim(onArm ? Infinity : 2e6), store: false },
    { name: "live", text: liveText, lim: LIVE_LIM, store: true },   // FT-LIVE
    { name: "noCheck", text: noCheckText, lim: tearLim(2e7), store: true },
  ];
  const r = {};
  let unproven = "";
  for (const b of builds) {
    const x = await runBuild(b.text, b.lim);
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
    if (b.name === "live") for (const w of judgeLive(x)) problems.push(w);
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
