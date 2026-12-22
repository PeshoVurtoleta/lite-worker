// step-alloc.mjs: bytes allocated per step() of the canvas loop, frozen build against a new one.
// node step-alloc.mjs <base.js> <new.js>   One child process per build, mode and callback; the semi space (min and max) is 128 MB, so nothing is collected
// inside a window; a window with any collection fails the run. Counts only, no timing.
import { spawnSync } from "node:child_process"; import { readFileSync } from "node:fs"; import { createHash } from "node:crypto";
import { getHeapSpaceStatistics } from "node:v8"; import { PerformanceObserver } from "node:perf_hooks";
const N = 200000, WINDOWS = 6, FLAGS = ["--expose-gc", "--min-semi-space-size=128", "--max-semi-space-size=128"];
const self = new URL(import.meta.url).pathname;
if (process.argv[2] === "child") {
  const [, , , file, mode, kind] = process.argv, src = readFileSync(file, "utf8");
  const a = src.indexOf("function makeCanvasControl("), b = src.indexOf("\n}\n", a) + 2;
  const make = (0, eval)("(" + src.slice(a, b) + ")");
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
  const used = () => getHeapSpaceStatistics().reduce((s, x) => s + x.space_used_size, 0);
  let major = 0, minor = 0; const tally = (l) => { for (const e of l.getEntries()) { if (e.detail.kind === 1) minor++; else major++; } };
  const po = new PerformanceObserver(tally); po.observe({ entryTypes: ["gc"] });
  const tick = () => new Promise((r) => realTimeout(r, 20));
  run(N); run(N); const per = []; let badMajor = 0, badMinor = 0;
  for (let w = 0; w < WINDOWS; w++) {
    gc(); await tick(); tally({ getEntries: () => po.takeRecords() }); major = minor = 0;
    const u = used(); run(N); const d = used() - u;
    await tick(); badMajor += major; badMinor += minor; per.push(+(d / N).toFixed(3));
  }
  const cap = getHeapSpaceStatistics().find((x) => x.space_name === "new_space").space_size;
  console.log(JSON.stringify({ per, major: badMajor, minor: badMinor, frames: acc[1], scheduled, newSpaceMB: cap / 1048576 }));
  process.exit(0);
}
const files = process.argv.slice(2, 4), sha = files.map((f) => createHash("sha256").update(readFileSync(f)).digest("hex").slice(0, 8));
console.log("node " + process.version + " " + FLAGS.join(" ") + ", " + N + " steps per window, " + WINDOWS + " windows, base " + sha[0] + " new " + sha[1]);
let bad = 0; const min = {};
for (const mode of ["raf", "timer"]) for (const kind of ["plain", "alloc"]) files.forEach((f, i) => {
  const p = spawnSync(process.execPath, [...FLAGS, self, "child", f, mode, kind], { encoding: "utf8" });
  if (p.status !== 0) { bad++; console.log("CHILD FAILED " + p.stderr); return; }
  const r = JSON.parse(p.stdout), m = Math.min(...r.per); min[mode + kind + i] = m;
  const ran = r.frames === N * (WINDOWS + 2) && r.scheduled === r.frames + 1;
  if (r.major || r.minor || !ran) bad++;
  console.log([mode, kind, sha[i], "B/step min", m, "max", Math.max(...r.per), "windows", JSON.stringify(r.per), "major", r.major, "minor", r.minor, "frames", r.frames, "new space MB", r.newSpaceMB].join(" "));
});
for (const mode of ["raf", "timer"]) {
  const b = min[mode + "plain0"], h = min[mode + "plain1"], ok = h <= b + 0.5; if (!ok) bad++;
  console.log("GATE " + mode + ": new " + h + " <= base " + b + " + 0.5: " + ok);
  for (const i of [0, 1]) { const x = min[mode + "alloc" + i] - min[mode + "plain" + i], k = x >= 16; if (!k) bad++; console.log("CONTROL " + mode + " " + sha[i] + ": callback that allocates adds " + x.toFixed(3) + " B/step (>= 16): " + k); }
}
console.log(bad ? "VERDICT FAIL " + bad : "VERDICT HELD"); process.exit(bad ? 1 : 0);
