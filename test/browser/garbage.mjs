// garbage.mjs -- does a mailbox() lane leave garbage where its positions cross 2^30? run.mjs imports it for the rows and measureRow(),
// the page imports it for ready() and measure().
//
// Chromium's small integers have 31 bits, so a number from 2^30 on is an object of its own on the heap; Node's have 32 and it cannot
// see this. The positions of a lane whose ends are both newer than 1.7.0 stay below 2^30, so its push(), pushSlab() and drain() should
// make none. Each row seeds an empty lane 1,100,000 records before 2^30, warms up with 100,000 records and then counts, in a trace,
// the collections while 2,000,000 more go through: half of them before 2^30 and half after it. New space is 1 MB (JS_FLAGS), so
// a number a record cannot hide in it.
//
// A row is { name, file, slab, object, bits, end, min, max }: `file` is the engine, `bits` what word 71 of the lane must say (3: both
// ends agreed on the wrap at 2^30, 0: they did not), `end` where the lane must stand after the last record, so that a lane that never
// crossed cannot pass; min and max are the limits on minor collections. Three rows must collect: they show that the trace sees
// a number a record on either kind of lane, and an object a record on the engine as it is. The limits come from ten runs of each row
// on Chromium 151 (December 2026, macOS on arm64): 0, 0, 57, 57 and 31 collections in the order below, every time.

const WARM = 100000, N = 2000000, START = 0x40000000 - 1100000, CAPACITY = 1024, WORDS = 4, SLOT = 8;
const WRAPPED = 1000000, NOT_WRAPPED = 1074741824;   // START + WARM + N, wrapped at 2^30 or not

export const JS_FLAGS = "--js-flags=--min-semi-space-size=1 --max-semi-space-size=1";

/** For splice(): the producer offers no wrap at 2^30, so the lane runs as one with an end of 1.7.0 does. */
export const UNFIXED = { from: "Atomics.store(i32, 71, 1);", to: "Atomics.store(i32, 71, 0);" };

const live = { file: "/engine.js", bits: 3, end: WRAPPED }, unfixed = { file: "/unfixed.js", bits: 0, end: NOT_WRAPPED };
export const garbageRows = [
  { name: "fixed records", ...live, slab: false, object: false, min: 0, max: 2 },
  { name: "slab records", ...live, slab: true, object: false, min: 0, max: 2 },
  { name: "no wrap at 2^30, fixed records", ...unfixed, slab: false, object: false, min: 10, max: Infinity },
  { name: "no wrap at 2^30, slab records", ...unfixed, slab: true, object: false, min: 10, max: Infinity },
  { name: "an object a record, fixed records", ...live, slab: false, object: true, min: 10, max: Infinity }
];

// ---------------------------------------------------------------- in the page

let lane = null, sum = 0;
const src = new Int32Array(SLOT), meta = new Int32Array(WORDS), box = { o: null };

// No position is kept in a variable here: past 2^30 it would be garbage of the harness.
function run(n) {
  const { p, c, slab, object } = lane;
  let got = 0;
  if (slab) for (let i = 0; i < n; i++) { if (p.pushSlab(src, 0, SLOT, meta, 0) !== 0) throw new Error("pushSlab() refused a record"); got += c.drain(); }
  else if (object) for (let i = 0; i < n; i++) { if (p.push(src, 0) !== 0) throw new Error("push() refused a record"); got += c.drain(); box.o = { i }; }
  else for (let i = 0; i < n; i++) { if (p.push(src, 0) !== 0) throw new Error("push() refused a record"); got += c.drain(); }
  if (got !== n) throw new Error("drain() gave " + got + " of " + n + " records");
}

/** Both ends on this thread, over a transport that delivers inside post(); seeded and warm. Returns word 71. */
export async function ready({ file, slab, object }) {
  const { mailbox } = await import(file), on = new Map();
  let sab = null;
  const t = {
    post(k, d) { if (k === "lw:mb:sab" && d.sab) sab = d.sab; for (const f of [...(on.get(k) || [])]) f(d); },
    on(k, f) { if (!on.has(k)) on.set(k, new Set()); on.get(k).add(f); return () => on.get(k).delete(f); }
  };
  const layout = slab ? { capacity: CAPACITY, words: WORDS, slotWords: SLOT } : { capacity: CAPACITY, words: WORDS };
  const c = mailbox(t, layout, { role: "consumer", mode: "shared", wake: "manual", onRecord(view, off) { sum = (sum + view[off]) & 0xFFFF; } });
  const p = mailbox(t, layout, { role: "producer", mode: "shared" });
  if (!p.attached || !c.attached || p.mode !== "shared") throw new Error("the lane is not on shared memory");
  const h = new Int32Array(sab, 0, 96);
  h[0] = h[32] = h[34] = START;             // HEAD, TAIL and the producer's copy of HEAD
  if (p.pending !== 0 || c.pending !== 0) throw new Error("the seeded lane is not empty");
  lane = { p, c, h, slab, object };
  run(WARM);
  return h[71];
}

/** The measured records, between two marks in the trace. Returns HEAD and TAIL. */
export function measure() {
  performance.mark("lw-begin");
  run(N);
  performance.mark("lw-end");
  return [lane.h[0], lane.h[32]];
}

// ---------------------------------------------------------------- in Node

// The collections on the page's thread between the two marks. null: a mark is not there exactly once.
function collections(trace) {
  const all = JSON.parse(trace.toString("utf8")).traceEvents, begin = all.filter((e) => e.name === "lw-begin"), end = all.filter((e) => e.name === "lw-end");
  if (begin.length !== 1 || end.length !== 1) return null;
  const { pid, tid, ts } = begin[0];
  const count = (name) => all.filter((e) => e.name === name && e.ph !== "E" && e.pid === pid && e.tid === tid && e.ts >= ts && e.ts <= end[0].ts).length;
  return { minor: count("MinorGC"), major: count("MajorGC") };
}

/** One row in a page of its own, alone in a Chromium started with JS_FLAGS. Returns { problems, notes, hung }. */
export async function measureRow(browser, url, row, hangMs) {
  const context = await browser.newContext(), p = await context.newPage(), problems = [];
  p.on("pageerror", (e) => problems.push("page error: " + (e && e.message || e)));
  p.on("crash", () => problems.push("the page crashed"));
  let timer = 0;
  const hang = new Promise((r) => { timer = setTimeout(r, hangMs, "hang"); });
  const work = (async () => {
    await p.goto(url);
    const bits = await p.evaluate(async (row) => (await import("/garbage.mjs")).ready(row), { file: row.file, slab: row.slab, object: row.object });
    await browser.startTracing(p, { categories: ["-*", "devtools.timeline", "blink.user_timing"] });
    let at, trace;
    try { at = await p.evaluate(async () => (await import("/garbage.mjs")).measure()); } finally { trace = await browser.stopTracing(); }
    return { bits, at, gc: collections(trace) };
  })();
  let r;
  try { r = await Promise.race([work, hang]); } catch (e) { r = String(e && e.message || e).split("\n")[0]; }
  clearTimeout(timer);
  if (r === "hang") { work.catch(() => {}); return { problems: [...problems, "no end after " + hangMs + " ms (hang)"], notes: [], hung: true }; }
  await context.close();
  if (typeof r !== "object" || r === null) return { problems: [...problems, "no result: " + r], notes: [] };
  if (r.bits !== row.bits) problems.push("word 71 of the lane is " + r.bits + ", not " + row.bits);
  if (r.at[0] !== row.end || r.at[1] !== row.end) problems.push("the lane ends at HEAD " + r.at[0] + ", TAIL " + r.at[1] + ", not at " + row.end);
  if (r.gc === null) return { problems: [...problems, "the trace does not have each of the two marks once"], notes: [] };
  const due = row.min > 0 ? "at least " + row.min : "at most " + row.max;
  if (!(r.gc.minor >= row.min && r.gc.minor <= row.max)) problems.push(r.gc.minor + " minor collections, " + due + " are due");
  return { problems, notes: [r.gc.minor + " minor and " + r.gc.major + " major collections in " + N + " records"] };
}
