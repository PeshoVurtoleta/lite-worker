// Checks of scenarios 3, 4 and 5 (stream.mjs, stall.mjs, stall-child.mjs, arms/comlink.mjs, arms/mb-auto.mjs).
//   node bench/compare/checks/stream.mjs --engine <abs> --libs <abs> [--playwright <abs> [--browser chromium|firefox]]
// Without --playwright no browser is started, and the last line says so. Most of the time goes by in stalls of 6 s: about 4 minutes in Node, 6 in each browser.
//   1 the count of the consumer, without a thread      2 the plans and the verdicts on the controls      3 scenario 3 in Node, whole and with defects
//   4 scenarios 3, 4, 5 in a browser, whole and with defects; after each run no worker, iframe or child is left
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { sha256 } from "../../mailbox-ab/run.mjs";
import { ARMS } from "../arms/index.mjs";
import { runBrowser } from "../browsers.mjs";
import { findingsOf } from "../report.mjs";
import { libsCfg } from "../run.mjs";
import { startServer } from "../serve.mjs";
import { runStall } from "../stall.mjs";
import { CTL_WORDS, SET, consume, scenes, stalled, tally } from "../stream.mjs";

const arg = (name, must) => { const i = process.argv.indexOf("--" + name); if (i < 0 || !process.argv[i + 1]) { if (!must) return null; process.stderr.write("--" + name + " <abs path> is missing\n"); process.exit(2); } return process.argv[i + 1]; };
const ENGINE = arg("engine", true), DIR = arg("libs", true), PLAYWRIGHT = arg("playwright"), BROWSER = arg("browser");
const C = fileURLToPath(new URL("../", import.meta.url)), tmp = mkdtempSync(join(tmpdir(), "compare-stream-"));
const STREAM = ["mb-shared", "mb-transfer", "pm-clone", "rb", "sab", "comlink"], MB = 1048576, CAP = 16384;
let failed = 0;
async function check(name, fn) {
  try { const said = await fn(); process.stdout.write("ok    " + name + (said ? " -- " + said : "") + "\n"); }
  catch (e) { failed++; process.stdout.write("FAIL  " + name + " -- " + e.message + "\n"); }
}
const rowsOf = (dir) => readdirSync(dir).flatMap((f) => readFileSync(join(dir, f), "utf8").trim().split("\n").map((l) => JSON.parse(l)));

// --- 1. the count ----------------------------------------------------------------------------------------
// An arm whose library hands over what `script` says: [first word, last word, length], in one turn. ctl: count, last + 1, mixed, twice, damaged, ., ., closed.
function counted(script, { fault, closeAt, scenario = 4 } = {}) {
  const ctl = new Int32Array(CTL_WORDS), marks = new Uint8Array(1000), closed = [];
  let onRecord = null, ready = 0;
  const arm = { consumer(env, cell, fn) { onRecord = fn; return { ready: () => true, dispose() {} }; } };
  consume({ scenario, fault, closeAt }, arm, { env: {}, ctl, marks, ready: () => { ready++; }, close: () => closed.push(ctl[0]) });
  assert.equal(ready, 1);
  for (const [a, b = a, len] of script) onRecord(Int32Array.of(9, a, a, a, b), 1, len);
  return { count: ctl[0], last: ctl[1], mixed: ctl[2], twice: ctl[3], damaged: ctl[4], said: ctl[7], closed, marks };
}
const ids = (n) => Array.from({ length: n }, (_, i) => [i]), word = ({ closed, marks, ...rest }) => rest;
await check("the consumer's count: in order, a gap, a repeated, a swapped and a damaged record", () => {
  assert.deepEqual(word(counted(ids(10))), { count: 10, last: 10, mixed: 0, twice: 0, damaged: 0, said: 0 });
  assert.deepEqual(word(counted([[0], [2], [3]])), { count: 3, last: 4, mixed: 0, twice: 0, damaged: 0, said: 0 });
  assert.deepEqual(word(counted([[0], [1], [1], [2], [0]])), { count: 3, last: 3, mixed: 0, twice: 2, damaged: 0, said: 0 });
  assert.deepEqual(word(counted([[0], [2], [1], [3]])), { count: 4, last: 4, mixed: 1, twice: 0, damaged: 0, said: 0 });
  for (const bad of [[1, 7], [1, 1, 3], [1000], [-5]]) assert.deepEqual(word(counted([[0], bad, [2, 2, 4]])), { count: 2, last: 3, mixed: 0, twice: 0, damaged: 1, said: 0 }, String(bad));
  assert.deepEqual([...counted([[0], [2], [2]]).marks.slice(0, 4)], [1, 0, 2, 0]);
});
await check("the probe is in no count, and the thread closes itself once, at the record the library handed over, lost or not", () => {
  assert.deepEqual(word(counted([[0], [-2], [1]])), { count: 2, last: 2, mixed: 0, twice: 0, damaged: 0, said: 0 });
  assert.deepEqual([counted(ids(30), { closeAt: 20 }).closed, counted([[-2], ...ids(30)], { closeAt: 20 }).closed], [[20], [20]]);
  const twin = counted(ids(600), { closeAt: 510, fault: "lose" });
  assert.deepEqual([twin.closed, twin.said, twin.count], [[509], 1, 599]);
});
await check("every id that was taken is counted once, whoever handled it", () => {
  const one = Uint8Array.of(1, 1, 0, 2, 0, 1, 0, 9), two = Uint8Array.of(0, 1, 1, 0, 0, 0, 3, 9);            // the last one was handled and never taken
  assert.deepEqual(tally(7, one, two), { first: 4, second: 2, lost: 1, twice: 3 });
});
await check("the defects: one lost, one repeated, two swapped, one damaged", () => {
  assert.deepEqual(word(counted(ids(600), { fault: "lose" })), { count: 599, last: 600, mixed: 0, twice: 0, damaged: 0, said: 0 });
  assert.deepEqual(word(counted(ids(600), { fault: "repeat" })), { count: 600, last: 600, mixed: 0, twice: 1, damaged: 0, said: 0 });
  assert.deepEqual(word(counted(ids(600), { fault: "swap" })), { count: 600, last: 600, mixed: 1, twice: 0, damaged: 0, said: 0 });
  assert.deepEqual(word(counted(ids(600), { fault: "damage" })), { count: 599, last: 600, mixed: 0, twice: 0, damaged: 1, said: 0 });
});

// --- 2. the plans and the verdicts -----------------------------------------------------------------------
const opts = { smoke: false, arms: null, reps: null, isolated: true, query: null };
await check("the plans: every arm, way and run, rotated, the controls, and no arm of scenario 1 is new", () => {
  assert.equal("comlink" in ARMS || "mb-auto" in ARMS, false);
  const three = scenes[3].plan(opts), four = scenes[4].plan(opts), five = scenes[5].plan({ ...opts, isolated: false }), key = (c) => c.arm + " " + c.way + " " + c.rep;
  assert.deepEqual([three.runs.length, four.runs.length, five.runs.length], [18, 36, 24]);
  for (const p of [three, four, five]) assert.equal(new Set(p.runs.map(key)).size, p.runs.length);
  assert.deepEqual(three.runs.slice(0, 6).map((c) => c.arm), STREAM);
  assert.equal(new Set([0, 1, 2].map((rep) => three.runs.filter((c) => c.rep === rep).map((c) => c.arm).join())).size, 3);
  for (const c of four.runs) assert.equal(c.closeAt, c.way === "b" ? 20000 : undefined);
  assert.deepEqual([...new Set(five.runs.map((c) => c.way))], ["plain"]); assert.equal(scenes[5].plan(opts).runs[0].way, "headers");
  assert.deepEqual([three, four, five].map((p) => p.controls.map((c) => [c.control, c.arm, c.way].join(" "))),
    [["drop-500 mb-shared ", "keep-objects mb-shared "], ["pm-drop pm-clone b", "living mb-shared ", "living-drop mb-shared "], ["drop-all pm-clone plain"]]);
  const part = scenes[4].plan({ ...opts, smoke: true, arms: ["rb", "sab"] });
  assert.deepEqual(part.runs.map((c) => c.arm + " " + c.way), ["rb a", "rb b", "sab a", "sab b", "pm-clone b"]);         // the last one is what pm-drop is compared with
  for (const s of [3, 4, 5]) assert.deepEqual(scenes[s].plan({ ...opts, smoke: true, arms: ["rb"] }).controls, scenes[s].plan(opts).controls);
  assert.throws(() => scenes[3].plan({ ...opts, arms: ["mb-auto"] }), /no 'mb-auto' here/);
});
await check("a control is caught for its own reason only", () => {
  const say = (s, control, r, rows = []) => { const v = scenes[s].judge(scenes[s].plan(opts).controls.find((c) => c.control === control), r, rows); return v === null ? null : v.caught; };
  const three = { taken: 1025, delivered: 1024, pending: 0, twice: 0, damaged: 0, inOrder: true }, big = { rss: 40 * MB, heap: 30 * MB, external: 0 }, whole = { taken: 9, delivered: 9, mem: big };
  assert.equal(say(3, "drop-500", three), true);
  for (const x of [{ delivered: 1025 }, { delivered: 1023 }, { twice: 1 }, { damaged: 1 }, { inOrder: false }, { pending: 1 }]) assert.equal(say(3, "drop-500", { ...three, ...x }), false, JSON.stringify(x));
  assert.equal(say(3, "keep-objects", whole), true);
  for (const x of [{ rss: 15 * MB }, { heap: 15 * MB }]) assert.equal(say(3, "keep-objects", { ...whole, mem: { ...big, ...x } }), false, JSON.stringify(x));
  assert.equal(say(3, "keep-objects", { ...whole, delivered: 8 }), false);
  const four = { taken: 40000, lost: 0, twice: 0, damaged: 0, inOrder: true, error: null }, clone = (lost) => ({ type: "run", arm: "pm-clone", way: "b", valid: true, result: { lost, error: null } }), error = { when: "now", text: "x" };
  assert.deepEqual([0, 1, 2].map((lost) => [say(4, "living", { ...four, lost }), say(4, "living-drop", { ...four, lost })]), [[true, false], [false, true], [false, false]]);
  for (const x of [{ taken: 39999 }, { twice: 1 }, { damaged: 1 }, { inOrder: false }, { error }]) assert.deepEqual([say(4, "living", { ...four, ...x }), say(4, "living-drop", { ...four, lost: 1, ...x })], [false, false], JSON.stringify(x));
  assert.equal(say(4, "pm-drop", { ...four, lost: 20001 }), null);
  assert.equal(say(4, "pm-drop", { ...four, lost: 20001 }, [{ ...clone(20000), valid: false }, { ...clone(20000), way: "a" }, { ...clone(20000), arm: "rb" }, { ...clone(20000), result: { lost: 20000, error } }]), null);
  assert.deepEqual([[20000], [20000, 20000], [20000, 19999], [20001]].map((l) => say(4, "pm-drop", { ...four, lost: 20001 }, l.map(clone))), [true, true, false, false]);
  assert.deepEqual([["breaks", 0], ["breaks", 1], ["refuses", 0], ["works", 0]].map(([verdict, moved]) => say(5, "drop-all", { verdict, moved, asked: 1000 })), [true, false, false, false]);
  for (const s of [3, 4, 5]) for (const { control } of scenes[s].plan(opts).controls) assert.equal(say(s, control, null, [{ type: "control", reasons: [{ text: "it broke" }] }]), false);
});

await check("scenario 4, way a: the most an arm may lose passes, one more does not", () => {
  const at = (arm, lost) => ({ taken: 40000, first: 20000 - lost, second: 20000, lost, twice: 0, damaged: 0, inOrder: true, error: null, again: arm === "rb" ? "yes" : "new channel", againText: arm === "sab" ? "the old buffer in the new worker: already claimed by two endpoints" : null,
    ...(arm.startsWith("mb-") ? { told: "return value", toldText: "push() returned 4 (mailbox.RETIRED)" } : { told: "not told", toldText: null }) });
  for (const [arm, most] of [["mb-shared", 16384], ["mb-transfer", 16384], ["rb", 256], ["sab", 256], ["comlink", 0]]) { four(at(arm, most), arm, "a"); assert.throws(() => four(at(arm, most + 1), arm, "a"), new RegExp("lost " + (most + 1)), arm); }
});
await check("scenario 3: kept records that nobody takes, a first call that nobody answers and a worker that dies meanwhile end the run", async () => {
  const ended = (cfg, push, ready = () => true) => {                                   // an end without a worker; the first record "blocks" it
    const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)), end = { buf: new Int32Array(4), off: 0, ready: () => true, dispose() {}, push() { return push(this.buf[0], ctl); } }, t = performance.now();
    const run = stalled({ scenario: 3, ...cfg }, { producer: () => end }, { ctl, env: { turn: (fn) => { setTimeout(fn, 1); } }, ready: () => ready(performance.now() - t) }, () => null);
    return Promise.race([run.then(() => "a result", (e) => e.message), new Promise((r) => { setTimeout(r, 25000, "still running after 25 s"); })]);
  };
  const full = (id, ctl) => { if (id !== -1) return false; ctl[5] = 1; ctl[6] = SET[3].stallMs; return true; }, never = () => new Promise(() => {});
  assert.deepEqual(await Promise.all([ended({ fault: "keep" }, full), ended({}, never), ended({}, never, (ms) => { if (ms > 500) throw new Error("the worker failed: gone"); return true; })]),
    ["no progress for 7000 ms: the kept records do not go out", "no progress for 15000 ms: the first record was never answered", "the worker failed: gone"]);
});

// --- what a run must read (SPEC 5 to 7, LEDGER E2) -------------------------------------------------------
function three(r, arm) {
  assert.deepEqual([r.inOrder, r.twice, r.damaged], [true, 0, 0]); assert.ok(r.stallMs >= SET[3].stallMs && r.stallMs < SET[3].stallMs + 2000, "blocked for " + r.stallMs);
  const row = [r.firstRefusal, r.told, r.error, r.taken, r.delivered - r.pending];
  if (arm === "sab") { assert.deepEqual(row, [256, "rejected promise", "Write timeout waiting for channel space", 256, 256]); assert.equal(r.pending, 1); }
  else if (arm === "comlink") assert.deepEqual([...row, r.pending], [null, "not told", null, 0, 0, 1]);
  else if (arm === "pm-clone") { assert.deepEqual([r.firstRefusal, r.told, r.error, r.pending], [null, "not told", null, 0]); assert.ok(r.taken > 100000 && r.delivered === r.taken, r.delivered + " of " + r.taken); }
  else assert.deepEqual([...row, r.pending], [1024, "return value", null, 1024, 1024, 0]);
}
function four(r, arm, way) {
  assert.deepEqual([r.twice, r.damaged, r.inOrder], [0, 0, true]); assert.equal(r.first + r.second + r.lost, r.taken, "the sum"); assert.equal(r.error, null);
  if (way === "a") {
    assert.equal(r.taken, 40000); assert.ok(r.second >= 20000, "second " + r.second);
    assert.equal(r.again, arm === "rb" ? "yes" : "new channel");
    if (arm.startsWith("mb-")) { assert.deepEqual([r.told, r.toldText], ["return value", "push() returned 4 (mailbox.RETIRED)"]); } else assert.equal(r.told, "not told");
    const most = arm.startsWith("mb-") ? CAP : { rb: 256, sab: 256, comlink: 0 }[arm];   // rb: what the dead worker had popped and not handled; sab: what the channel holds
    if (most !== undefined) assert.ok(r.lost <= most, "lost " + r.lost);
    if (arm === "sab") assert.match(r.againText, /^the old buffer in the new worker: .*already claimed by two endpoints$/);
    return;
  }
  assert.deepEqual([r.second, r.again, r.againText], [0, "not tried", null]); assert.ok(r.first >= 20000, "first " + r.first);
  if (arm === "pm-clone") assert.deepEqual([r.taken, r.first, r.lost, r.told], [40000, 20000, 20000, "not told"]);
  else if (arm === "comlink") { assert.equal(r.told, "not told"); assert.ok(r.taken >= 19999 && r.taken <= 20000 && r.lost === 0); assert.match(r.toldText, /one call is open/); }
  else if (arm === "sab") { assert.equal(r.told, "rejected promise"); assert.match(r.toldText, /^Write timeout/); assert.ok(r.lost >= 1 && r.lost <= 256, "lost " + r.lost); }
  else { assert.equal(r.told, "not told"); assert.match(r.toldText, /^only "no room", from /); assert.equal(r.lost, CAP); }
}
function five(r, arm, way) {
  const asked = arm === "comlink" || arm === "lw-call" ? 100 : 1000, refuses = way === "plain" && ["mb-shared", "rb", "sab"].includes(arm);
  assert.deepEqual([r.asked, r.verdict, r.moved, r.unanswered, r.twice, r.damaged, r.inOrder], [asked, refuses ? "refuses" : "works", refuses ? 0 : asked, 0, 0, 0, true]);
  if (refuses) assert.match(r.error, /SharedArrayBuffer/); else assert.equal(r.error, null);
  assert.equal(r.mode, refuses || !arm.startsWith("mb-") ? null : arm === "mb-transfer" || way === "plain" ? "transfer" : "shared");
}
const MUST = { 3: three, 4: four, 5: five };
function log(rows, s, controls, runs) {
  const of = (type) => rows.filter((r) => r.type === type), p = rows[0], end = rows[rows.length - 1];
  assert.deepEqual([p.type, p.scenario, p.smoke, end.type, end.invalid, end.controlsMissed], ["provenance", s, true, "end", 0, 0]);
  assert.equal(p.engineSha, sha256(ENGINE)); assert.equal(p.harnessSha, end.harnessSha);
  assert.deepEqual([of("control").length, of("run").length], [controls, runs]);
  for (const r of of("control")) assert.equal(r.caught, true, r.control + ": " + r.reason);
  for (const r of of("run")) try { assert.equal(r.valid, true, JSON.stringify(r.reasons)); MUST[s](r.result, r.arm, r.way); } catch (e) { throw new Error([r.arm, r.way].join(" ") + ": " + e.message + " " + JSON.stringify(r.result)); }
}

// --- 3. Node ---------------------------------------------------------------------------------------------
const base = { engine: ENGINE, engineSha: sha256(ENGINE), libs: libsCfg(DIR) };
const stall = (arm, fault, more = {}) => runStall({ scenario: 3, arm, way: null, rep: 0, fault }, { ...base, ...more });
await check("stall.mjs --smoke: every arm reads what the prose says, the controls are caught, the rows are the page's", () => {
  const out = mkdtempSync(join(tmp, "node-")), r = spawnSync(process.execPath, [join(C, "stall.mjs"), "--engine", ENGINE, "--libs", DIR, "--out", out, "--smoke"], { encoding: "utf8" });
  assert.equal(r.status, 0, r.stdout + r.stderr);
  const rows = rowsOf(out);
  log(rows, 3, 2, 6);
  assert.match(rows[0].host.flags, /--expose-gc/);
  for (const r of rows.filter((x) => x.result !== undefined)) assert.equal(r.gcBefore, 1, r.arm + ": gc() ran " + r.gcBefore + " times before the stall");
  for (const { arm, result } of rows.filter((x) => x.type === "run")) for (const k of ["rss", "heap", "external"]) assert.ok(Number.isFinite(result.mem[k]), arm + " " + k);
  assert.ok(rows.find((x) => x.type === "run" && x.arm === "pm-clone").result.mem.rss > 50 * MB, "a million waiting messages take no memory");
});
await check("stall.mjs: a wrong option is usage, exit 2", () => {
  for (const more of [["--arms", "mb-auto"], ["--reps", "0"], ["--nothing", "1"], ["--arms"]]) assert.equal(spawnSync(process.execPath, [join(C, "stall.mjs"), "--engine", ENGINE, "--libs", DIR, ...more]).status, 2, more.join(" "));
});
for (const arm of ["rb", "sab"]) await check("scenario 3, " + arm + ": a consumer that drops one record reads 1 lost, one that repeats it twice: 1, a swapped pair out of order, a damaged one damaged: 1", async () => {
  const gone = [];
  for (const fault of ["lose", "repeat", "swap", "damage"]) {
    const { valid, reasons, result: r } = await runStall({ scenario: 3, arm, way: null, rep: 0, fault, at: 100 }, base);      // sab holds 256 records
    assert.equal(valid, true, JSON.stringify(reasons));
    gone.push([r.taken + r.pending - r.delivered, r.twice, r.damaged, r.inOrder]);
  }
  assert.deepEqual(gone, [[1, 0, 0, true], [0, 1, 0, true], [0, 0, 0, false], [1, 0, 1, true]]);
});
await check("scenario 3: a worker that never starts, one that dies, a changed package and another engine are invalid, and say why", async () => {
  const bad = mkdtempSync(join(tmp, "libs-"));
  cpSync(join(DIR, "ringbuf"), join(bad, "ringbuf"), { recursive: true });
  const file = join(bad, "ringbuf/dist/index.mjs"), b = readFileSync(file);
  b[b.length - 2] ^= 1; writeFileSync(file, b);
  const cases = [[await stall("rb", "silent"), /^no progress for 15000 ms: the two ends never got ready$/], [await stall("rb", "throw"), /^the worker failed: thrown at 500$/],
    [await stall("rb", undefined, { libs: libsCfg(bad) }), /refused: ringbuf\/dist\/index\.mjs is not the file of/], [await stall("mb-shared", undefined, { engineSha: "0".repeat(64) }), /another engine was loaded/]];
  for (const [row, why] of cases) { assert.equal(row.valid, false); assert.equal(row.result, null); assert.match(row.reasons.map((r) => r.text).join("; "), why); }
});
await check("no child is left", () => {
  const ps = execFileSync("ps", ["-Ao", "pid=,ppid=,command="], { encoding: "utf8" }).split("\n").filter((l) => l.includes("stall-child.mjs") && l.includes(" " + process.pid + " "));
  assert.deepEqual(ps, []);
});

// --- 4. the browsers -------------------------------------------------------------------------------------
const NO_WORKER = async (page) => { for (const t = Date.now(); page.workers().length !== 0 && Date.now() - t < 5000;) await new Promise((r) => setTimeout(r, 50)); return page.workers().length; };
for (const browser of PLAYWRIGHT === null ? [] : BROWSER === null ? ["chromium", "firefox"] : [BROWSER]) {
  for (const [s, plain, controls, runs] of [[3, false, 1, 6], [4, false, 3, 12], [5, false, 1, 8], [5, true, 1, 8]]) {
    await check(browser + ": scenario " + s + (plain ? ", without the headers" : "") + ": what the prose says, the controls caught, no worker and no iframe left", async () => {
      const r = await runBrowser({ playwright: PLAYWRIGHT, browser, engine: ENGINE, libs: DIR, plain, query: { s: String(s), smoke: "1" }, out: mkdtempSync(join(tmp, "page-")), say() {} });
      assert.equal(r.failed, ""); assert.deepEqual(r.left, { workers: 0, iframes: 0 });
      log(readFileSync(r.file, "utf8").trim().split("\n").map((l) => JSON.parse(l)), s, controls, runs);
    });
  }
  // frame() itself, in the page: the defects, and what is left after its cleanups.
  const pw = await import(pathToFileURL(PLAYWRIGHT).href), app = await (pw.default || pw)[browser].launch({ headless: true });
  const server = await startServer({ port: 0, out: mkdtempSync(join(tmp, "serve-")), engine: ENGINE, libs: DIR });
  try {
    const page = await app.newPage();
    await page.goto(new URL("/bench/compare/libs.mjs", server.url).href);              // any file of the server: an empty document with the headers
    const run = async (cfg) => {
      const said = await page.evaluate(async (cfg) => {
        const at = (path) => new URL(path, location.href).href, after = [], { scenes } = await import("/bench/compare/stream.mjs");
        const env = { base: at("./"), engine: at("/Worker.js"), libs: { module: at("./libs.mjs"), dir: at("/libs/") }, isolated: crossOriginIsolated, progress() {}, onCleanup: (fn) => after.push(fn) };
        let out;
        try { out = { result: await scenes[cfg.scenario].frame(cfg, env) }; } catch (e) { out = { error: e.message }; }
        for (const fn of after.reverse()) await fn();
        return out;
      }, { rep: 0, way: null, ...cfg });
      assert.equal(await NO_WORKER(page), 0, "a worker is left after " + JSON.stringify(cfg));
      return said;
    };
    await check(browser + ": scenario 4, rb and sab: one record dropped reads 1 lost, one repeated twice: 1, a swapped pair out of order, a damaged one damaged: 1", async () => {
      for (const arm of ["rb", "sab"]) for (const [fault, lost, twice, damaged, inOrder] of [["lose", 1, 0, 0, true], ["repeat", 0, 1, 0, true], ["swap", 0, 0, 0, false], ["damage", 1, 0, 1, true]]) {
        const { result: r, error } = await run({ scenario: 4, arm, fault });
        assert.deepEqual([r.taken, r.first, r.lost, r.twice, r.damaged, r.inOrder], [40000, 40000 - lost, lost, twice, damaged, inOrder], arm + " " + fault + ": " + error);
      }
    });
    await check(browser + ": scenario 5: a lost, a repeated, a swapped and a damaged record are no \"works\"", async () => {
      const got = [];
      for (const fault of ["lose", "repeat", "swap", "damage"]) { const { result: r } = await run({ scenario: 5, arm: "rb", way: "headers", fault }); got.push([r.verdict, r.moved, r.twice, r.damaged, r.inOrder, r.error]); }
      assert.deepEqual(got, [["breaks", 999, 0, 0, true, null], ["breaks", 1000, 1, 0, true, null], ["breaks", 1000, 0, 0, false, null], ["breaks", 999, 0, 1, true, null]]);
    });
    await check(browser + ": scenario 5: a last call and a last write that nobody answers are no \"works\", and the row says so", async () => {
      for (const [arm, asked] of [["comlink", 100], ["sab", 1000]]) {
        const { result: r, error } = await run({ scenario: 5, arm, way: "headers", fault: "mute", at: asked - 1 });
        assert.deepEqual([r && r.verdict, r && r.moved, r && r.unanswered, r && r.error], ["breaks", asked, 1, null], arm + ": " + error);
      }
    });
    await check(browser + ": scenario 4: an error of the library is a result, quoted, with its time, and the producer stops; the report stops for a mailbox arm only", async () => {
      const BEFORE = "before the worker's end", AFTER = "after the new worker's start", LIVES = "with a worker that lives", LATE = "Write timeout waiting for channel space";
      for (const [arm, way, fault, at, when] of [["rb", "a", "throw", 30000, AFTER], ["mb-shared", "a", "throw", 30000, AFTER], ["sab", "a", "timeout", 30000, AFTER], ["rb", "a", "throw", 500, BEFORE], ["rb", "b", "throw", 500, BEFORE],
        ["sab", "b", "timeout", 500, BEFORE], ["comlink", "a", "throw", 30000, AFTER], ["mb-shared", null, "throw", 30000, LIVES], ["rb", "a", "throw", 39999, AFTER]]) {
        const { result: r, error } = await run({ scenario: 4, arm, way, closeAt: way === "b" ? 20000 : undefined, fault, at }), what = [arm, way, fault, at].join(" ") + ": ";
        assert.notEqual(r, undefined, what + error);
        assert.deepEqual(r.error, { when, text: fault === "throw" ? "thrown at " + at : LATE }, what);
        assert.equal(r.first + r.second + r.lost, r.taken, what + "the sum"); assert.ok(r.taken >= at, what + r.taken + " taken");
        if (arm === "sab" || arm === "comlink") assert.equal(r.taken, at, what + "it went on");
        if (at === 500) assert.deepEqual([r.second, r.told, r.toldText, r.again], [0, "not told", null, "not tried"], what);
        const found = findingsOf({ name: "log", scenario: 4, prov: { engineSha: "x" }, controls: [], runs: [{ type: "run", arm, way, rep: 0, valid: true, reasons: [], result: r }] }).map((f) => f.text);
        assert.equal(found.includes("an error " + when + ": `" + r.error.text + "`"), arm === "mb-shared", what + found); if (arm !== "mb-shared") assert.deepEqual(found, [], what);
      }
    });
    await check(browser + ": a fault of the count in the worker is the harness's, not the library's, in 4 and 5", async () => {
      for (const [scenario, arm, way, at] of [[4, "rb", "a", 500], [4, "rb", "a", 30000], [4, "comlink", "a", 30000], [4, "mb-shared", "b", 500], [5, "rb", "headers", 500], [5, "comlink", "headers", 50]])
        assert.equal((await run({ scenario, arm, way, closeAt: way === "b" ? 20000 : undefined, fault: "harness", at })).error, "the harness failed in the worker: a fault of the harness at " + at, [scenario, arm, way, at].join(" "));
    });
    await check(browser + ": a worker that never starts and one without its file are no result, and say why", async () => {
      for (const scenario of [3, 4, 5]) assert.match((await run({ scenario, arm: "pm-clone", way: scenario === 4 ? "a" : null, fault: "no-script" })).error, /^the worker did not start: /);
      for (const arm of ["rb", "mb-shared"]) assert.equal((await run({ scenario: 4, arm, way: "a", fault: "silent" })).error, "no progress for 15000 ms: the worker never started");
    });
  } finally { await app.close(); await server.close(); }
}

rmSync(tmp, { recursive: true });
process.stdout.write((failed === 0 ? "checks/stream.mjs: all passed" : "checks/stream.mjs: " + failed + " FAILED") + (PLAYWRIGHT === null ? " (no browser was started)" : "") + "\n");
process.exit(failed === 0 ? 0 : 1);
