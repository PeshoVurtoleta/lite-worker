// step-alloc.mjs: bytes allocated per step() of the canvas loop (makeCanvasControl), a frozen build against a new one.
//   node step-alloc.mjs <base.js> <new.js>
// COUNTS: the growth of new_space + new_large_object_space over 200,000 calls of step(), per window; the reading of a cell is the MEDIAN of windows
//   1 to 9 (window 0 is printed and dropped; the timer lane is steady from window 3 on). One child process per cell. The semi space (min and max) is 128 MB, so nothing is collected inside a
//   window; a window with any collection fails the run. Two lanes: raf (step gets a timestamp) and timer (step reads the clock).
// GATE: new <= base + 0.5 B/step, in both lanes.
// TRUST: (1) A/A: base against a byte copy of itself in another file, twice in every run, |copy - base| <= 0.5 in both lanes; (2) base with one small
//   object planted per step must be REJECTED by the same gate, and read >= 16 B/step more; (3) a frame callback that allocates must add >= 16 B/step.
// CANNOT SEE: an allocation that V8 pretenures or puts straight into old, code, map or large-object space ("all" beside a reading is the growth of ALL spaces,
//   not gated: sweeping in another space lowers it); a cost under 0.5 B/step, or in fewer than half of the windows; anything outside step(), schedule()
//   and the callback; what the engine allocates for a real frame or timer (both are stubs here); time.
// EXIT: 0 VERDICT HELD. 1 VERDICT FAIL, the new build allocates more. 2 VERDICT FAIL, the probe itself is not to be believed (A/A, a control, a collection, a child).
//   64 usage. Why the median and not the minimum: LEDGER D40.
import { spawnSync } from "node:child_process"; import { readFileSync, writeFileSync, mkdtempSync, rmSync } from "node:fs"; import { createHash } from "node:crypto";
import { getHeapSpaceStatistics } from "node:v8"; import { PerformanceObserver } from "node:perf_hooks"; import { tmpdir } from "node:os"; import { join } from "node:path";
import { fileURLToPath } from "node:url";
const N = 200000, WINDOWS = 10, MARGIN = 0.5, SMALL = 16, FLAGS = ["--expose-gc", "--min-semi-space-size=128", "--max-semi-space-size=128"];
const NEW = ["new_space", "new_large_object_space"];
const self = fileURLToPath(import.meta.url);
const cut = (src) => {   // the source of makeCanvasControl: [from, to]
  const a = src.indexOf("function makeCanvasControl("), b = src.indexOf("\n}\n", a) + 2;
  if (a < 0 || b < 2) throw new Error("no makeCanvasControl"); return [a, b];
};
if (process.argv[2] === "child") {
  const [, , , file, mode, kind] = process.argv, src = readFileSync(file, "utf8");
  const make = (0, eval)("(" + src.slice(...cut(src)) + ")");
  let next = null, scheduled = 0;
  if (mode === "raf") { globalThis.requestAnimationFrame = (f) => { next = f; scheduled++; return 1; }; globalThis.cancelAnimationFrame = () => {}; }
  const realTimeout = globalThis.setTimeout;
  if (mode === "timer") globalThis.setTimeout = (f) => { next = f; scheduled++; return 1; };
  const on = new Map(), ctx = { on: (t, f) => { on.set(t, f); return () => on.delete(t); } };
  const acc = new Float64Array(2), ts = new Float64Array(1), keep = new Array(1024).fill(null); let j = 0;
  const cb = kind === "alloc" ? (dt) => { acc[0] += dt; acc[1]++; keep[j++ & 1023] = { dt }; } : (dt) => { acc[0] += dt; acc[1]++; };
  make(ctx, (c, ctl) => ctl.frame(cb), {}, {}, (e) => { throw e; });
  on.get("lw:canvas")({ canvas: { width: 0, height: 0 }, w: 10, h: 10, dpr: 1, visible: true, hold: false });
  on.get("lw:canvas:vis")({ visible: true });
  ts[0] = performance.now() + 1000;
  const run = (n) => { for (let i = 0; i < n; i++) { ts[0] += 16.625; next(ts[0]); } };
  const used = (out) => { out[0] = out[1] = 0; for (const s of getHeapSpaceStatistics()) { out[1] += s.space_used_size; if (NEW.includes(s.space_name)) out[0] += s.space_used_size; } };
  if (getHeapSpaceStatistics().filter((s) => NEW.includes(s.space_name)).length !== NEW.length) throw new Error("this V8 names its new spaces otherwise");
  let major = 0, minor = 0; const tally = (l) => { for (const e of l.getEntries()) { if (e.detail.kind === 1) minor++; else major++; } };
  const po = new PerformanceObserver(tally); po.observe({ entryTypes: ["gc"] });
  const tick = () => new Promise((r) => realTimeout(r, 20));
  const u0 = new Float64Array(2), u1 = new Float64Array(2), per = [], all = []; let badMajor = 0, badMinor = 0;
  run(N); run(N);
  for (let w = 0; w < WINDOWS; w++) {
    gc(); await tick(); tally({ getEntries: () => po.takeRecords() }); major = minor = 0;
    used(u0); run(N); used(u1);
    await tick(); badMajor += major; badMinor += minor; per.push(+((u1[0] - u0[0]) / N).toFixed(3)); all.push(+((u1[1] - u0[1]) / N).toFixed(3));
  }
  console.log(JSON.stringify({ per, all, major: badMajor, minor: badMinor, frames: acc[1], scheduled }));
  process.exit(0);
}
if (process.argv.length !== 4) { console.error("usage: node step-alloc.mjs <base.js> <new.js>"); process.exit(64); }
const files = process.argv.slice(2, 4), srcs = files.map((f) => readFileSync(f, "utf8")), sha = srcs.map((s) => createHash("sha256").update(s).digest("hex").slice(0, 8));
console.log("node " + process.version + " " + FLAGS.join(" ") + ", " + N + " steps per window, " + WINDOWS + " windows, base " + sha[0] + " new " + sha[1]);
let probe = 0, red = 0;
const no = (what) => { probe++; console.log("PROBE FAIL " + what); };
const dir = mkdtempSync(join(tmpdir(), "step-alloc-")); process.on("exit", () => rmSync(dir, { recursive: true, force: true }));
const copy = join(dir, "copy.js"), planted = join(dir, "planted.js");
writeFileSync(copy, srcs[0]);
{ // base with one object per step, kept on the global so that V8 cannot drop it
  const [a, b] = cut(srcs[0]), parts = srcs[0].slice(a, b).split("    loopFn(dt);\n    schedule();\n");
  if (parts.length !== 2) { console.log("VERDICT FAIL probe: the line to plant at is there " + (parts.length - 1) + " times, want 1"); process.exit(2); }
  writeFileSync(planted, srcs[0].slice(0, a) + parts.join("    globalThis.planted = { n: 1 };\n    loopFn(dt);\n    schedule();\n") + srcs[0].slice(b));
}
const median = (x) => [...x].sort((p, q) => p - q)[x.length >> 1];   // of an odd number of windows
const cell = (name, file, mode, kind) => {
  const p = spawnSync(process.execPath, [...FLAGS, self, "child", file, mode, kind], { encoding: "utf8", timeout: 60000 });
  if (p.status !== 0) { no(mode + " " + name + ": child " + (p.signal || p.status) + " " + p.stderr); return NaN; }
  const r = JSON.parse(p.stdout), m = median(r.per.slice(1));
  if (r.major || r.minor) no(mode + " " + name + ": collected inside a window, major " + r.major + " minor " + r.minor);
  if (r.frames !== N * (WINDOWS + 2) || r.scheduled !== r.frames + 1) no(mode + " " + name + ": ran " + r.frames + " frames, scheduled " + r.scheduled);
  console.log(mode.padEnd(6) + name.padEnd(16) + "B/step median " + m.toFixed(3) + "  windows " + JSON.stringify(r.per) + "  all " + JSON.stringify(r.all));
  return m;
};
const gate = (base, x) => x <= base + MARGIN;   // NaN: false
for (const mode of ["raf", "timer"]) {
  const base = cell("base", files[0], mode, "plain"), next = cell("new", files[1], mode, "plain");
  const ok = gate(base, next); if (!ok) red++;
  console.log("GATE " + mode + ": new " + next + " <= base " + base + " + " + MARGIN + ": " + ok);
  for (const k of [1, 2]) {
    const a = cell("A/A " + k + " base", files[0], mode, "plain"), c = cell("A/A " + k + " copy", copy, mode, "plain"), same = Math.abs(c - a) <= MARGIN;
    console.log("A/A " + k + " " + mode + ": |copy " + c + " - base " + a + "| <= " + MARGIN + ": " + same); if (!same) no("A/A " + k + " " + mode);
  }
  const p = cell("base planted", planted, mode, "plain"), caught = !gate(base, p) && p - base >= SMALL;
  console.log("CONTROL " + mode + ": one object planted per step adds " + (p - base).toFixed(3) + " B/step, rejected (and >= " + SMALL + "): " + caught); if (!caught) no("planted control " + mode);
  for (const [i, plain] of [[0, base], [1, next]]) {
    const x = cell((i ? "new" : "base") + " cb alloc", files[i], mode, "alloc") - plain, k = x >= SMALL;
    console.log("CONTROL " + mode + " " + sha[i] + ": a callback that allocates adds " + x.toFixed(3) + " B/step (>= " + SMALL + "): " + k); if (!k) no("callback control " + mode + " " + sha[i]);
  }
}
console.log(probe ? "VERDICT FAIL probe " + probe + (red ? ", gate " + red : "") : red ? "VERDICT FAIL gate " + red : "VERDICT HELD");
process.exitCode = probe ? 2 : red ? 1 : 0;
