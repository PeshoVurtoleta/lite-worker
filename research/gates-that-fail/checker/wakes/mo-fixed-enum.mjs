// mo-fixed-enum.mjs <checkout>: the order counts of tier MO's fixed texts, found without walk().
//
//   A  the reviewer's enumerator (rvw-mo/enum.mjs): real threads, its own option rules (a cost
//      per switch, sorted options), one step at a time, no RUSH. B5b (C17): it also offers a
//      wake ("Cw") when the consumer has one queued, and a task ("Ct") when it has one.
//   B  a model with no threads at all: each operation is the list of its parks, by hand.
//      FIXED by the table MODEL; FIXED_W (the watched text) by modelW(): word 32, the
//      sleepers, the wakes, the promise job of a woken waiter and the task it defers to.
//
// Run it on a private copy; it works on a temporary copy of the two files, with exports added.
// Copied from lanes-w3d/D/mo/mo-fixed-enum.mjs (sha1 57bd1301) and extended for B5b, H3.
import { cpSync, mkdirSync, mkdtempSync, rmSync, appendFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const src = process.argv[2], D = mkdtempSync(join(tmpdir(), "mo-fixed-enum-")), dir = join(D, "test/torture");
mkdirSync(dir, { recursive: true });
for (const f of ["mb-orders.mjs", "mb-orders-thread.mjs"]) cpSync(join(src, "test/torture", f), join(dir, f));
appendFileSync(join(dir, "mb-orders.mjs"), "\nexport { open, close, begin, go, plan, walk, traceOf, FIXED, FIXED_ROW, FIXED_ORDERS, FIXED_W, FIXED_W_ROW, FIXED_W_ORDERS };\n");
const O = await import(pathToFileURL(join(dir, "mb-orders.mjs")).href), T = await import(pathToFileURL(join(dir, "mb-orders-thread.mjs")).href);

// --- A ---
function one(run, row, bound, prefix) {
  const { ctl } = run;
  O.begin(run, row, false);
  const at = [T.IDLE, T.IDLE], left = [Array.from(row.p), Array.from(row.c)], trace = [], alts = [];
  let last = -1, forced = 0, thrown = 0;
  ctl[T.LIVE] = 1;
  while (ctl[T.ERR] === 0) {
    const opts = [];
    for (let t = 0; t < 2; t++) {
      const cost = last !== -1 && t !== last && at[last] !== T.IDLE ? 1 : 0, who = "PC"[t];
      if (forced + cost > bound) continue;
      if (at[t] === T.IDLE) {
        if (left[t].length > 0) opts.push([who + left[t][0], t, T.RUN + T.OPS.indexOf(left[t][0]), cost]);
        if (Atomics.load(ctl, T.INBOX + t) > 0) opts.push([who + "m", t, T.DELIVER, cost]);
        if (Atomics.load(ctl, T.WAKES + t) > 0) opts.push([who + "w", t, T.WAKE, cost]);
        if (t === 1 && Atomics.load(ctl, T.TASKS) > 0) opts.push([who + "t", t, T.TASK, cost]);
      } else {
        opts.push([who + ".", t, T.STEP, cost]);
        if (at[t] === T.POST && thrown < row.throws) {
          opts.push([who + "!", t, T.BEFORE, cost]);
          if (T.KINDS[ctl[T.KIND + t]] !== "rec") opts.push([who + "?", t, T.AFTER, cost]);
        }
      }
    }
    if (opts.length === 0) break;
    opts.sort((a, b) => (a[0] < b[0] ? -1 : 1));
    let k = 0;
    if (trace.length < prefix.length) { k = opts.findIndex((o) => o[0] === prefix[trace.length]); if (k < 0) throw new Error("prefix lost"); }
    else for (let j = 1; j < opts.length; j++) alts.push([...trace, opts[j][0]]);
    const [tok, t, c, cost] = opts[k];
    trace.push(tok); forced += cost;
    if (c >= T.RUN) left[t].shift();
    if (c === T.BEFORE || c === T.AFTER) thrown++;
    at[t] = O.go(run, t, c);
    last = t;
  }
  ctl[T.LIVE] = 0;
  if (ctl[T.ERR] !== 0) throw new Error("an error in the fixed text");
  return { trace: trace.join(" "), alts };
}
function enumA(run, row, b) {
  const mine = new Set(), stack = [[]];
  while (stack.length) { const o = one(run, row, b, stack.pop()); if (mine.has(o.trace)) throw new Error("dup"); mine.add(o.trace); for (const a of o.alts) stack.push(a); }
  return mine;
}

// --- B ---
// Parks, by hand: push() posts rec, then a store parks before and after it. drain() loads,
// then posts ack. dispose() posts bye from a microtask: no other park. A delivered rec or bye
// makes one load, a delivered ack nothing.
const MODEL = { P: ["rec", ".", "."], D: [".", "ack"], X: ["bye"], rec: ["."], ack: [], bye: ["."] };
function model(row, bound) {
  const out = new Set();
  const visit = (s, trace) => {
    let any = false;
    const next = (t, tok, f) => {
      const cost = s.last >= 0 && s.last !== t && s.run[s.last] !== null ? 1 : 0;
      if (s.forced + cost > bound) return;
      any = true;
      const n = { last: t, forced: s.forced + cost, thrown: s.thrown, run: [...s.run], left: [...s.left], box: [[...s.box[0]], [...s.box[1]]] };
      f(n);
      if (n.run[t] !== null && n.run[t].length === 0) n.run[t] = null;      // no park left: it returned
      visit(n, [...trace, "PC"[t] + tok]);
    };
    for (let t = 0; t < 2; t++) {
      const r = s.run[t];
      if (r === null) {
        if (s.left[t] !== "") next(t, s.left[t][0], (n) => { n.run[t] = MODEL[s.left[t][0]]; n.left[t] = s.left[t].slice(1); });
        if (s.box[t].length > 0) next(t, "m", (n) => { n.run[t] = MODEL[n.box[t].shift()]; });
        continue;
      }
      const post = r[0] !== ".";
      next(t, ".", (n) => { if (post) n.box[1 - t].push(r[0]); n.run[t] = r.slice(1); });
      if (!post || s.thrown >= row.throws) continue;
      next(t, "!", (n) => { n.thrown++; n.run[t] = null; });
      if (r[0] !== "rec") next(t, "?", (n) => { n.thrown++; n.box[1 - t].push(r[0]); n.run[t] = null; });
    }
    if (!any) { const k = trace.join(" "); if (out.has(k)) throw new Error("dup " + k); out.add(k); }
  };
  visit({ last: -1, forced: 0, thrown: 0, run: [null, null], left: [row.p, row.c], box: [[], []] }, []);
  return out;
}

// The watched text FIXED_W, by hand. An operation is a list of parks; the grant of a park runs
// `fx`: the atomic call there and the plain code up to the next park. `pre` runs at the start
// token, up to the first park. When the plain code of an operation is done, the promise jobs it
// resolved run, inside the same operation (the thread waits with setImmediate on a watched row),
// each with its own parks. Model state: word 32 (w32), what the consumer's arm() loaded (x),
// sleepers asleep (sleep), notified but not yet run (woken), the flag `own`, tasks queued.
// A notify() moves min(1, sleep); on the producer it is always a wake event (Cw); on the
// consumer with the wake at once it resolves the sleeper inside the call, else a wake event too.
const NONE = () => {};
const WOKE = { pre: NONE, acts: [{ tok: ".", fx: (n) => { if (n.own) { n.own = false; n.tasks++; } } }] };
const notify = (t) => (n) => {
  const k = Math.min(1, n.sleep);
  n.sleep -= k;
  if (t === 1 && n.atOnce) for (let j = 0; j < k; j++) n.jobs.push(WOKE);
  else n.woken += k;
};
const W_OPS = {
  // push(): post rec, store 32 (two parks), notify, load.
  PP: { pre: NONE, acts: [{ tok: "rec", fx: (n) => n.box[1].push("rec") }, { tok: ".", fx: (n) => { n.w32 = ++n.val; } }, { tok: ".", fx: NONE },
    { tok: ".", fx: notify(0) }, { tok: ".", fx: NONE }] },
  // watch(): arm() loads 32, then waitAsync compares and sleeps.
  CW: { pre: NONE, acts: [{ tok: ".", fx: (n) => { n.x = n.w32; } }, { tok: ".", fx: (n) => { if (n.w32 === n.x) n.sleep++; } }] },
  // drain(): own = true, arm(), notify itself.
  CD: { pre: (n) => { n.own = true; }, acts: [{ tok: ".", fx: (n) => { n.x = n.w32; } }, { tok: ".", fx: (n) => { if (n.w32 === n.x) n.sleep++; } },
    { tok: ".", fx: notify(1) }] },
  Cm: { pre: (n) => { if (n.box[1].shift() !== "rec") throw new Error("model: not a rec"); }, acts: [{ tok: ".", fx: NONE }] },
  Cw: { pre: (n) => { n.woken--; n.jobs.push(WOKE); }, acts: [] },
  Ct: { pre: (n) => { n.tasks--; }, acts: [{ tok: ".", fx: NONE }] },
};
function modelW(row, bound) {
  if (row.throws !== 0) throw new Error("modelW: no throws");
  const out = new Set();
  const copy = (s) => ({ ...s, run: s.run.map((r) => (r === null ? null : [...r])), left: [...s.left], box: [[...s.box[0]], [...s.box[1]]], jobs: [...s.jobs] });
  // The plain code is done: run the next job, or return.
  const settle = (n, t) => {
    while (n.run[t] !== null && n.run[t].length === 0) {
      if (t === 1 && n.jobs.length > 0) { const j = n.jobs.shift(); j.pre(n); n.run[t] = [...j.acts]; } else n.run[t] = null;
    }
  };
  const visit = (s, trace) => {
    let any = false;
    const next = (t, tok, f) => {
      const cost = s.last >= 0 && s.last !== t && s.run[s.last] !== null ? 1 : 0;
      if (s.forced + cost > bound) return;
      any = true;
      const n = copy(s);
      n.last = t; n.forced = s.forced + cost;
      f(n);
      settle(n, t);
      visit(n, [...trace, "PC"[t] + tok]);
    };
    const start = (op) => (n) => { const o = W_OPS[op]; o.pre(n); n.run[op[0] === "P" ? 0 : 1] = [...o.acts]; };
    for (let t = 0; t < 2; t++) {
      const r = s.run[t];
      if (r === null) {
        if (s.left[t] !== "") next(t, s.left[t][0], (n) => { start("PC"[t] + s.left[t][0])(n); n.left[t] = s.left[t].slice(1); });
        if (s.box[t].length > 0) next(t, "m", start("PC"[t] + "m"));
        if (t === 1 && s.woken > 0) next(t, "w", start("Cw"));
        if (t === 1 && s.tasks > 0) next(t, "t", start("Ct"));
        continue;
      }
      next(t, ".", (n) => { const a = n.run[t].shift(); a.fx(n); });
    }
    if (!any) { const k = trace.join(" "); if (out.has(k)) throw new Error("dup " + k); out.add(k); }
  };
  // The setup, whole: PM CM ~ makes word 32 0; CW then leaves one sleeper.
  const sleep0 = / CW$/.test(row.setup) ? 1 : 0;
  visit({ last: -1, forced: 0, run: [null, null], left: [row.p, row.c], box: [[], []], jobs: [], w32: 0, val: 0, x: 0, sleep: sleep0, woken: 0, own: false,
    tasks: 0, atOnce: row.atOnce }, []);
  return out;
}

const same = (a, b) => a.size === b.size && [...a].every((k) => b.has(k));
let wrong = 0;
const report = (name, mine, m, constant, theirs) => {
  const ok = mine.size === constant && same(mine, m) && same(mine, theirs);
  if (!ok) wrong++;
  console.log(name, "| enumerator", mine.size, "| model", m.size, same(mine, m) ? "same set" : "DIFFERS",
    "| constant", constant, mine.size === constant ? "equal" : "DIFFERS", "| walk()", theirs.size, same(mine, theirs) ? "same set" : "DIFFERS");
  if (!same(mine, theirs) && process.env.ENUM_SHOW) {
    const only = (a, b) => [...a].filter((k) => !b.has(k));
    for (const k of only(mine, theirs).slice(0, 3)) console.log("   enumerator only:", k);
    for (const k of only(theirs, mine).slice(0, 3)) console.log("   walk() only:", k);
  }
};
const walkSet = (run, row, b) => { const s = new Set(); O.walk(run, row, b, 1e7, (o) => { s.add(O.traceOf(o)); return false; }); return s; };
let run = await O.open(O.FIXED);
try {
  for (const [p, c, b, constant] of O.FIXED_ORDERS) {
    const row = O.plan({ ...O.FIXED_ROW, p, c });
    report(p + "/" + c + " bound " + b, enumA(run, row, b), model(row, b), constant, walkSet(run, row, b));
  }
} finally { await O.close(run); }
run = await O.open(O.FIXED_W);
try {
  for (const [name, setup, p, c, b, once, constant] of O.FIXED_W_ORDERS) {
    const row = O.plan({ ...O.FIXED_W_ROW, setup, p, c }, once);
    O.begin(run, row, true);       // the setup must reach the row's start
    report(name + " " + p + "/" + c + " bound " + b + (once ? " at once" : ""), enumA(run, row, b), modelW(row, b), constant, walkSet(run, row, b));
  }
} finally { await O.close(run); rmSync(D, { recursive: true, force: true }); }
console.log(wrong === 0 ? "ok" : wrong + " rows WRONG");
process.exitCode = wrong === 0 ? 0 : 1;
