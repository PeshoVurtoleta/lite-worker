// Checks of scenario 1 and of the two servers.
//   node bench/compare/checks/ab.mjs --engine <abs> --libs <abs> [--playwright <abs> [--browser chromium|firefox]]
// Without --playwright no browser is started, and the last line says so.
//   1 the awaited loop of side.mjs against the plain one, without a thread      2 a package that is missing, changed or another one
//   3 a smoke run: every arm, both directions, the controls, the report         4 the commands, the files, the two servers      5 the page
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import v8 from "node:v8";
import { ALLOC_FLOOR, DIRS, SMOKE_MS, cellById } from "../../mailbox-ab/cells.mjs";
import { CONTROLS, PAGE_CONTROLS, judgeControl, wrapControl } from "../../mailbox-ab/controls.mjs";
import { analyse, leaveOut, markdown, readLog } from "../../mailbox-ab/report.mjs";
import { runChild, sha256 } from "../../mailbox-ab/run.mjs";
import { CTL_WORDS, runProducer, sumOf } from "../../mailbox-ab/side.mjs";
import { ARMS, loadArm } from "../arms/index.mjs";
import { runBrowser } from "../browsers.mjs";
import { LIBS, loadLib } from "../libs.mjs";
import { REGISTRY, harnessFiles, harnessSha, libsCfg } from "../run.mjs";
import { startServer } from "../serve.mjs";

const arg = (name, must) => { const i = process.argv.indexOf("--" + name); if (i < 0 || !process.argv[i + 1]) { if (!must) return null; process.stderr.write("--" + name + " <abs path> is missing\n"); process.exit(2); } return process.argv[i + 1]; };
const ENGINE = arg("engine", true), DIR = arg("libs", true), PLAYWRIGHT = arg("playwright"), BROWSER = arg("browser");
const C = fileURLToPath(new URL("../", import.meta.url)), tmp = mkdtempSync(join(tmpdir(), "compare-ab-"));
let failed = 0;
async function check(name, fn) {
  try { const said = await fn(); process.stdout.write("ok    " + name + (said ? " -- " + said : "") + "\n"); }
  catch (e) { failed++; process.stdout.write("FAIL  " + name + " -- " + e.message + "\n"); }
}
// A copy of the packages in which one byte of one file is another.
function changed(file) {
  const to = mkdtempSync(join(tmp, "libs-"));
  for (const name of Object.keys(LIBS)) cpSync(join(DIR, name), join(to, name), { recursive: true });
  const b = readFileSync(join(to, file)); b[b.length - 2] ^= 1; writeFileSync(join(to, file), b);
  return to;
}

// --- 1. the awaited loop ---------------------------------------------------------------------------------
// One producer without a thread, on a clock that moves 1 ms each time it is read, so a run is the same every time.
const tick = () => new Promise((r) => setImmediate(r));
async function drive(cell, awaited, { later = "never", slow = 0, refuse = 97, push = null, flush = true, finish = null } = {}) {
  const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)).fill(1), buf = new Int32Array(cell.n + 1), seen = [];      // the other side has started and finished
  let clock = 0, calls = 0, open = false, again = false;
  const settle = async (value, turns) => { open = true; if (later !== "turn") turns = 0; for (await null; turns > 0; turns--) await tick(); open = false; return value; };
  const end = {
    buf, off: 1, ready: () => true, dispose() { seen.push("dispose"); },
    push(n) {
      assert.equal(open, false, "called while a promise is open"); assert.equal(n, cell.n);
      if (again) { assert.equal(buf[2], -9, "a refused record was written again"); buf[2] = buf[1]; again = false; }
      for (let i = 2; i <= n; i++) assert.equal(buf[i], buf[1]);
      calls++;
      again = calls % refuse === 0;
      seen.push((again ? "no " : "") + buf[1]);
      if (again) buf[2] = -9;
      if (push !== null) return push(calls);
      return later === "never" ? !again : settle(again ? false : undefined, calls % 97 === 0 ? 1 : 0);
    }
  };
  if (flush) end.flush = function () { assert.equal(open, false, "flush while a promise is open"); seen.push("flush"); if (flush !== true) return flush(); return later === "never" ? undefined : settle(undefined, 3); };
  if (finish !== null) end.finish = () => finish(seen, ctl);
  if (awaited) end.awaited = true;
  const env = { ctl, ms: 150, stallMs: 1000, burn: null, slow, now: () => { assert.equal(open, false, "the clock is read while a promise is open"); return ++clock; }, shift: () => 0, turn: setImmediate, meter: { start() {}, async stop() { return null; } } };
  const p = await runProducer(env, cell, { bounded: true, slow: slow !== 0, producer: () => end });
  return { ...p, stamps: [...p.stamps], seen, announced: ctl[3] - 1 };
}
for (const id of ["F1", "FR"]) await check("awaited loop, " + id + ": the same records, refusals, stamps, turns and burns as the plain loop, one promise at a time", async () => {
  const cell = cellById(id), plain = await drive(cell, false, { slow: 3 });
  assert.ok(plain.sent > 5000 && plain.refused > 100 && plain.turns > 5 && plain.stamps.length > 10 && plain.waste !== 0, JSON.stringify({ ...plain, seen: 0, stamps: 0 }));
  assert.equal(plain.announced, plain.sent);
  for (const later of ["never", "microtask", "turn"]) assert.deepEqual(await drive(cell, true, { slow: 3, later }), plain, later);
  return plain.sent + " records, " + plain.refused + " refusals";
});
await check("awaited loop: what is no promise is not awaited", async () => {
  let turned = 0, most = 0, at = -1;
  await drive(cellById("F1"), true, { refuse: 1e9, push: (k) => { if (at !== turned) { at = turned; most = 0; queueMicrotask(() => { turned++; }); } most++; return true; } });
  assert.equal(most, 1024, "a burst was cut after " + most + " records");
});
await check("awaited loop: a promise of push() or flush() that rejects ends the run with its error; so does finish()", async () => {
  const gone = async () => { await tick(); throw new Error("gone"); };
  for (const id of ["F1", "FR"]) await assert.rejects(drive(cellById(id), true, { refuse: 1e9, push: (k) => (k === 600 ? gone() : undefined) }), /^Error: gone$/);
  await assert.rejects(drive(cellById("F1"), true, { flush: gone }), /^Error: gone$/);
  await assert.rejects(drive(cellById("F1"), true, { finish: gone }), /^Error: gone$/); await assert.rejects(drive(cellById("F1"), false, { finish: gone }), /^Error: gone$/);
});
await check("finish(): once, after the last record, awaited before the end is announced, in both loops", async () => {
  for (const awaited of [false, true]) for (const id of ["F1", "FR"]) {
    const p = await drive(cellById(id), awaited, { finish: async (seen, ctl) => { seen.push("finish"); await tick(); assert.equal(ctl[3], 1, "announced too early"); seen.push("finished"); } });
    assert.deepEqual(p.seen.slice(-4), ["flush", "finish", "finished", "dispose"]); assert.equal(p.seen.filter((x) => x === "finish").length, 1); assert.equal(p.announced, p.sent);
  }
});
await check("only sab and sab-batch on the main thread take the awaited loop", async () => {
  const port = { post() {}, onmessage() {} }, libs = { ringbuf: { RingBuffer: class { static getStorageForCapacity() { return null; } } }, sabcom: { createBuffer: () => null, open: () => null } }, took = [];
  for (const name of Object.keys(ARMS)) {
    const arm = await loadArm(name);
    if (arm.transport !== "raw") continue;
    for (const dir of DIRS) if (arm.producer({ dir, port, libs }, cellById("F1")).awaited) took.push(name + " " + dir);
  }
  assert.deepEqual(took, ["sab mw", "sab-batch mw"]);
});

// --- 2. the packages -------------------------------------------------------------------------------------
const engineSha = sha256(ENGINE);
const base = { cell: "F1", dir: "mw", arm: "mb-shared", ms: SMOKE_MS, engine: ENGINE, engineSha, registry: REGISTRY, libs: libsCfg(DIR), round: 0 };
await check("a child that would load another file than the table says is invalid, and so is one without the packages", async () => {
  for (const [arm, file] of [["rb", "ringbuf/dist/index.mjs"], ["sab", "sabcom/build/index.js"], ["rb-batch", "ringbuf/package.json"]]) for (const dir of DIRS) {
    const row = await runChild({ ...base, arm, dir, libs: libsCfg(changed(file)) });
    assert.equal(row.valid, false); assert.equal(row.reasons.length, 1); assert.ok(row.reasons[0].text.startsWith("crash: refused: " + file + " is not the file of"), row.reasons[0].text); assert.equal(row.libSha, undefined);
  }
  const other = await runChild({ ...base, arm: "rb", libSha: "0".repeat(64) }), none = await runChild({ ...base, arm: "rb", libs: undefined });
  assert.equal(other.valid, false); assert.match(other.reasons[0].text, /^crash: another ringbuf was loaded: 7e7d18cf, expected 00000000$/);
  assert.equal(none.valid, false); assert.match(none.reasons[0].text, /^crash: arm rb needs the package ringbuf/);
  const broken = await runChild({ ...base, libs: libsCfg(changed("sabcom/build/index.js")) });      // the mailbox arm needs none of them
  assert.equal(broken.valid, true, JSON.stringify(broken.reasons)); assert.equal("libSha" in broken, false);
});
for (const arm of ["rb", "sab"]) await check("control: one record dropped around " + arm + " is caught as lost, both directions", async () => {
  for (const dir of DIRS) {
    const row = await runChild({ ...base, arm, dir, control: "drop-one" }), v = judgeControl("drop-one", row, null);
    assert.equal(v.caught, true, dir + ": " + v.reason); assert.equal(v.reason, "lost 1");
  }
});
// The registry of this folder with something around each arm. ?gap=<file>: every side writes down, on the clock of the host, when it was made,
// when its CPU window began and ended, when its last record was handled, and when the producer stopped sending. ?late: a reader of sabcom gets
// each message one read late, so the "closed" comes while one is still missing.
const around = join(tmp, "around.mjs");
writeFileSync(around, `import { writeFileSync } from "node:fs";
import { ARMS, loadArm as load } from ${JSON.stringify(REGISTRY)};
export { ARMS };
const query = new URL(import.meta.url).searchParams, gap = query.get("gap");
function marks(env, side) {
  const t = { made: Date.now(), go: 0, stop: 0, last: 0 }, { start, stop } = env.meter;
  env.meter = { start() { t.go = Date.now(); start(); }, stop() { t.stop = Date.now(); writeFileSync(gap + side, JSON.stringify(t)); return stop(); } };
  return t;
}
function late(lib) {
  return { ...lib, open(sab) {
    const ch = lib.open(sab);
    let held = null;
    const next = (bytes) => { const out = held; held = bytes.slice(); return out; };
    return { ...ch, readSync(o) { return held === null ? (next(ch.readSync(o)), next(ch.readSync(o))) : next(ch.readSync(o)); },
      async read(o) { if (held === null) next(await ch.read(o)); return next(await ch.read(o)); } };
  } };
}
// A write that timed out says whether the ring was empty then: only that is the wake-up sabcom can lose. A full one is a reader that stopped.
function told(lib) {
  return { ...lib, open(sab) {
    const ch = lib.open(sab), w = new Int32Array(sab), other = 5 + (((sab.byteLength - 20) >> 1) >> 2);
    const why = (e) => { if (e.message.startsWith("Write timeout") && w[5] === w[6] && w[other] === w[other + 1]) e.message += ", ring empty"; throw e; };
    return { ...ch, writeSync(d) { try { ch.writeSync(d); } catch (e) { why(e); } }, write: (d) => ch.write(d).catch(why) };
  } };
}
export async function loadArm(name) {
  const arm = await load(name);
  if (gap === null) return { ...arm, consumer: (env, cell, fn) => arm.consumer({ ...env, libs: { sabcom: late(env.libs.sabcom) } }, cell, fn) };
  return { ...arm,
    producer(env, cell) { if (name.startsWith("sab")) env.libs = { sabcom: told(env.libs.sabcom) }; const t = marks(env, "p"), end = arm.producer(env, cell), finish = end.finish; end.finish = function () { t.last = Date.now(); return finish && finish.call(this); }; return end; },
    consumer(env, cell, fn) { const t = marks(env, "c"); return arm.consumer(env, cell, (view, off, len) => { fn(view, off, len); t.last = Date.now(); }); }
  };
}
`);
const aroundUrl = (query) => pathToFileURL(around).href + "?" + query;
// PREREG P3 (a). Start: from the moment both ends exist to go. End: from the last record, sent or handled, to the end of the CPU window. The least of
// three tries, because a busy host only adds to it. A healthy arm needs a few turns and timers; a reader that sits out a 250 ms wait needs more.
const GAP_MS = 120;
await check("no arm waits before go or after the last record: each gap is under " + GAP_MS + " ms, every arm, cell and direction", async () => {
  const most = { start: [0, ""], end: [0, ""] }, over = [], missed = [];
  let n = 0;
  for (const cell of ["F1", "FR"]) for (const arm of Object.keys(ARMS)) for (const dir of (await loadArm(arm)).dirs || DIRS) {
    if (!(await loadArm(arm)).supports(cellById(cell))) continue;
    const best = { start: Infinity, end: Infinity }, what = arm + " " + cell + " " + dir;
    for (let i = 0; i < 3 && !(best.start < GAP_MS && best.end < GAP_MS); i++) {
      const file = join(tmp, "gap-"), row = await runChild({ ...base, cell, dir, arm, registry: aroundUrl("gap=" + encodeURIComponent(file)) });
      // The wake-up that sabcom's writer can miss (arms/sabcom.mjs): named, and a try without a result. Three of them fail.
      if (!row.valid && arm.startsWith("sab") && row.reasons[0].text === "crash: Write timeout waiting for channel space, ring empty") { missed.push(what); continue; }
      assert.ok(row.valid, what + ": " + JSON.stringify(row.reasons));
      const [p, c] = ["p", "c"].map((side) => JSON.parse(readFileSync(file + side, "utf8")));
      best.start = Math.min(best.start, p.go - Math.max(p.made, c.made)); best.end = Math.min(best.end, p.stop - Math.max(p.last, c.last));
      rmSync(file + "p"); rmSync(file + "c");
    }
    for (const k of ["start", "end"]) { assert.ok(best[k] >= 0, what); if (best[k] > most[k][0]) most[k] = [best[k], what]; if (best[k] >= GAP_MS) over.push(what + ", " + k + ": " + best[k] + " ms"); }
    n++;
  }
  assert.deepEqual(over, []); assert.equal(n, 46);
  return n + " runs; the longest start " + most.start.join(" ms, ") + "; the longest end " + most.end.join(" ms, ") + (missed.length ? "; a missed wake-up of sabcom in " + missed.join(", ") : "");
});
await check("sabcom: a 'closed' before the last record is an invalid run, not a shorter one", async () => {
  for (const [arm, dir] of [["sab", "mw"], ["sab", "wm"], ["sab-batch", "mw"], ["sab-batch", "wm"], ["sab-sync", "mw"], ["sab-sync-batch", "mw"]]) {
    const row = await runChild({ ...base, arm, dir, cell: "FR", stallMs: 500, registry: aroundUrl("late") });
    assert.equal(row.valid, false, arm + " " + dir); assert.deepEqual(row.reasons.map((r) => r.kind), ["timeout"]); assert.ok(row.delivered > 0 && row.delivered < row.sent, arm + " " + dir);
  }
});
// Not in a run: there the loop of side.mjs and the event loop allocate megabytes of their own before V8 has warmed up, with any arm.
await check("rb, warm, on one thread: 4 million records in and out allocate under 0.5 MB; with one object per record they do not", async () => {
  const cell = { ...cellById("F1"), load: "paced" }, libs = { ringbuf: await loadLib(DIR, "ringbuf") };      // paced: the consumer pops when tick() says so
  async function bytes(arm) {
    let toMain = null, toWorker = null, next = 0;
    const p = arm.producer({ dir: "mw", libs, port: { post: (m) => toWorker(m), onmessage: (fn) => { toMain = fn; } } }, cell);
    const c = arm.consumer({ dir: "mw", libs, port: { post: (m) => toMain(m), onmessage: (fn) => { toWorker = fn; } } }, cell, (view, off) => { if (view[off] === next) next++; });
    assert.ok(c.ready() && p.ready());
    const move = (to) => { for (let id = next; id < to; id = next) { for (; id < to; id++) { p.buf.fill(id); if (!p.push(4)) break; } c.tick(); } };
    move(2e6); await tick();
    const a = v8.getHeapStatistics().total_allocated_bytes;
    move(6e6);
    const out = v8.getHeapStatistics().total_allocated_bytes - a;
    assert.equal(next, 6e6); return out;
  }
  const arm = await loadArm("rb"), own = await bytes(arm), control = await bytes(wrapControl("alloc-per-record", arm));
  assert.ok(control > 4e6 * 16, "the control allocated only " + control); assert.ok(own < ALLOC_FLOOR, own + " bytes");
  return own + " bytes; the control " + control;
});

// --- 3. a smoke run --------------------------------------------------------------------------------------
// What a log of a whole smoke run must hold. Node has sab-sync and sab-sync-batch too, main -> worker only: 46 rows, a page 42.
function assertSmoke(text, controls) {
  const log = readLog(text, "smoke"), a = analyse([log], true), md = markdown(a), p = log.prov;
  const sync = p.host.kind === "node" ? ["sab-sync", "sab-sync-batch"] : [], sabs = ["sab", "sab-batch", ...sync];
  assert.deepEqual(a.left, []); assert.deepEqual(a.invalid, []); assert.deepEqual(a.engineFindings, []);
  assert.equal(log.runs.length, 42 + 2 * sync.length); assert.deepEqual(log.controls.map((c) => c.caught), Array(10).fill(true)); assert.deepEqual(log.controls.map((c) => c.control), [...controls, ...controls]);
  assert.deepEqual(p.plan.map((x) => [x.cell, x.dir, x.arms.length]), [["F1", "mw", 10 + sync.length], ["F1", "wm", 10], ["FR", "mw", 11 + sync.length], ["FR", "wm", 11]]);
  for (const x of p.plan) assert.deepEqual(x.arms.filter((arm) => arm.startsWith("sab")), x.dir === "mw" ? sabs : ["sab", "sab-batch"]);
  assert.equal(p.engineSha, engineSha); assert.equal(p.harnessSha, harnessSha().sha); assert.equal(p.full, false); assert.equal(p.smoke, true);
  assert.deepEqual(p.libs, Object.fromEntries([["ringbuf", ["rb", "rb-batch"]], ["sabcom", sabs]].map(([name, arms]) => {
    const { npm, version, licence, entry, files } = LIBS[name];
    return [name, { npm, version, licence, file: name + "/" + entry, sha256: files[entry], arms }];
  })));
  for (const r of log.runs) {
    const what = r.cell + " " + r.dir + " " + r.arm, lib = Object.values(p.libs).find((l) => l.arms.includes(r.arm));
    assert.ok(r.valid && r.delivered === r.sent, what); if (r.arm === "idle") assert.equal(r.sent, 0); else assert.ok(r.sent > 0 && r.rate > 0, what);
    assert.equal(r.sum, sumOf(cellById(r.cell), r.sent), what); assert.equal(r.libSha, lib && lib.sha256, what);
    assert.equal(r.engineSha, /^mb-|^idle$/.test(r.arm) ? engineSha : null, what);
    if (r.cell === "FR" && r.arm.startsWith("sab")) assert.equal(r.sent, r.due, what);
  }
  assert.ok(md.includes("Packages: ringbuf.js 0.4.0 (7e7d18cf; rb, rb-batch), sabcom 0.1.232 (c6689a59; " + sabs.join(", ") + ").\n"));
  for (const arm of ["rb", "rb-batch", ...sabs]) assert.match(md, new RegExp("^\\| " + arm + " \\| ", "m"));
  assert.ok(md.includes("| comlink | not its job (it makes calls) |")); assert.doesNotMatch(md, /NaN|undefined/);
  assert.match(leaveOut({ ...log, runs: log.runs.map((r) => (r.arm === "rb" && r.dir === "mw" ? { ...r, libSha: "f".repeat(64) } : r)) }, true).join(), /void: 2 rows ran on another package than the first line names \(rb: ffffffff\)/);
  assert.match(leaveOut({ ...log, runs: log.runs.map((r) => (r.arm === "sab" ? { ...r, libSha: undefined } : r)) }, true).join(), /void: 4 rows ran on another package/);
  const one = log.runs.find((r) => r.arm === "sab-sync");
  if (one !== undefined) {                // a plan without one direction is whole; a row less, or one in that direction, is not
    assert.match(leaveOut({ ...log, runs: log.runs.filter((r) => r !== one) }, true).join(), /^incomplete: 1 runs missing, 0 unexpected/);
    assert.match(leaveOut({ ...log, runs: [...log.runs, { ...one, dir: "wm" }] }, true).join(), /^incomplete: 0 runs missing, 1 unexpected/);
  }
  return log;
}
const node = (file, args) => spawnSync(process.execPath, [join(C, file), ...args], { encoding: "utf8", maxBuffer: 1 << 26 });
await check("run.mjs --smoke: 46 valid rows, 10 of 10 controls, each package by version and sha, read by the report", () => {
  const out = join(tmp, "smoke"), r = node("run.mjs", ["--engine", ENGINE, "--libs", DIR, "--smoke", "--out", out]);
  assert.equal(r.status, 0, r.stdout + r.stderr);
  const log = assertSmoke(readFileSync(join(out, readdirSync(out)[0]), "utf8"), CONTROLS);
  return log.runs.length + " rows, " + log.controls.length + " controls";
});

// --- 4. the commands, the files, the servers -------------------------------------------------------------
await check("run, serve, browsers: without --engine or --libs, or with a changed package: exit 2, and how to fetch", () => {
  const bad = changed("ringbuf/dist/index.mjs"), pw = ["--playwright", ENGINE, "--browser", "firefox"];          // any file will do: usage comes first
  for (const [file, more] of [["run.mjs", []], ["serve.mjs", []], ["browsers.mjs", pw]]) {
    const ask = (...args) => { const r = node(file, [...args, ...more]); assert.equal(r.status, 2, file + " " + args + ": " + r.status + r.stdout); assert.equal(r.stdout, ""); return r.stderr; };
    assert.match(ask(), /--engine is missing/); assert.match(ask("--engine", "Worker.js", "--libs", DIR), /--engine must be the absolute path/); assert.match(ask("--engine", ENGINE, "--libs", "libs"), /--libs must be the absolute path/);
    assert.match(ask("--engine", ENGINE), /--libs is missing[^]*npm pack ringbuf\.js@0\.4\.0[^]*npm pack sabcom@0\.1\.232/);
    assert.match(ask("--engine", ENGINE, "--libs", bad), /ringbuf\/dist\/index\.mjs is not the file of ringbuf\.js 0\.4\.0[^]*npm pack ringbuf\.js@0\.4\.0/);
    assert.match(ask("--cell", "F1"), /unknown option --cell/); assert.match(ask("--out"), /--out needs a value/);
  }
  for (const args of [["--cells", "F2"], ["--arms", "comlink"], ["--rounds", "0"], ["--arms", "sab-sync", "--dirs", "wm"]]) assert.equal(node("run.mjs", ["--engine", ENGINE, "--libs", DIR, ...args]).status, 2, args.join(" "));
});
await check("files: ASCII, and nothing from node: where a page loads it; the harness sha covers both folders", () => {
  for (const f of harnessFiles()) {
    const text = readFileSync(join(C, f), "utf8");
    assert.ok(!/[^\x00-\x7f]/.test(text), f + " is not ASCII");
    if (f.startsWith("arms") || f === "libs.mjs" || f === "page.html") assert.ok(!/from "node:|\bprocess\.|\bsetImmediate\(/.test(text), f + " needs Node");
  }
  const { files } = harnessSha();
  for (const f of ["compare/arms/sabcom.mjs", "compare/page.html", "compare/checks/ab.mjs", "mailbox-ab/side.mjs", "mailbox-ab/arms/mailbox.mjs"]) assert.ok(files.includes(f), f);
});
await check("servers: both folders, the engine and the files of the table, nothing else; COOP and COEP on the first port only", async () => {
  const lines = [], s = await startServer({ port: 0, out: join(tmp, "served"), engine: ENGINE, libs: DIR, onLine: (row, id) => lines.push(id) });
  const ask = (port, path, o = {}) => new Promise((resolve, reject) => {
    const q = request({ host: "127.0.0.1", port, path, method: o.method || "GET", headers: { host: "127.0.0.1:" + port, ...o.headers }, setHost: false }, (res) => {
      const parts = []; res.on("data", (d) => parts.push(d)).on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(parts) }));
    });
    q.on("error", reject); q.end(o.body);
  });
  try {
    assert.ok(s.url.endsWith(":" + s.port + "/bench/compare/page.html") && s.plain.url.endsWith(":" + s.plain.port + "/bench/compare/page.html") && s.port !== s.plain.port);
    const good = { "/Worker.js": ENGINE, "/bench/compare/page.html": join(C, "page.html"), "/bench/compare/arms/ringbuf.mjs": join(C, "arms/ringbuf.mjs"), "/bench/mailbox-ab/side.mjs": join(C, "../mailbox-ab/side.mjs") };
    for (const [name, lib] of Object.entries(LIBS)) for (const file of Object.keys(lib.files)) good["/libs/" + name + "/" + file] = join(DIR, name, file);
    const bad = ["/", "/package.json", "/README.md", "/libs", "/libs/", "/libs/ringbuf", "/libs/ringbuf/README.md", "/libs/ringbuf/dist/index.js", "/libs/ringbuf/../ringbuf/dist/index.mjs", "/libs/../Worker.js", "/libs/ringbuf/dist/index%2emjs", "/libs//ringbuf/dist/index.mjs",
      "/libs/constructor/name", "/bench/", "/bench/compare/", "/bench/compare/../../package.json", "/bench/compare/..%2f..%2fpackage.json", "/bench/compare/../mailbox-ab/side.mjs", "/bench/mailbox-ab/../compare/page.html", "/bench/size/worker-size.mjs", "/etc/passwd", "//etc/passwd", "/.git/config"];
    for (const [port, isolated] of [[s.port, true], [s.plain.port, false]]) {
      const all = [];
      for (const [path, file] of Object.entries(good)) { const r = await ask(port, path); assert.equal(r.status, 200, path); assert.ok(r.body.equals(readFileSync(file)), path); all.push(r); }
      for (const path of bad) { const r = await ask(port, path); assert.equal(r.status, 404, path + ": " + r.status); all.push(r); }
      const other = { host: "127.0.0.1:" + (isolated ? s.plain.port : s.port) };                  // each answers to its own name only
      all.push(await ask(port, "/Worker.js", { headers: other }), await ask(port, "/result?id=x", { method: "POST", body: "{}", headers: { origin: "http://" + other.host } }));
      assert.deepEqual(all.slice(-2).map((r) => r.status), [403, 403]);
      const said = await ask(port, "/result?id=" + (isolated ? "a" : "b"), { method: "POST", body: "{}", headers: { origin: "http://127.0.0.1:" + port } }), host = await ask(port, "/host");
      assert.equal(said.status, 200); all.push(said, host);
      const f = JSON.parse(host.body); assert.equal(f.harnessSha, harnessSha().sha); assert.equal(f.engineSha, engineSha); assert.equal(f.libs.sabcom.sha256, LIBS.sabcom.files["build/index.js"]); assert.deepEqual(f.notItsJob, { comlink: "it makes calls" });
      for (const r of all) {
        assert.equal(r.headers["cross-origin-opener-policy"], isolated ? "same-origin" : undefined); assert.equal(r.headers["cross-origin-embedder-policy"], isolated ? "require-corp" : undefined);
        assert.equal(r.headers["cache-control"], "no-store"); assert.equal(r.headers["access-control-allow-origin"], undefined);
      }
    }
    assert.deepEqual(lines, ["a", "b"]); assert.deepEqual(readdirSync(join(tmp, "served")).sort(), ["run-a.jsonl", "run-b.jsonl"]);
    return Object.keys(good).length + " paths served, " + bad.length + " refused, on each port";
  } finally { await s.close(); }
});

// --- 5. the page -----------------------------------------------------------------------------------------
async function inBrowser(browser) {
  const go = async (query, more = {}) => {
    const said = [], rows = [];
    const r = await runBrowser({ playwright: PLAYWRIGHT, browser, engine: ENGINE, libs: DIR, out: mkdtempSync(join(tmp, "out-")), query, say: (t) => said.push(t), ...more, onRow: (row) => rows.push(row) });
    assert.deepEqual(r.left, { workers: 0, iframes: 0 }); assert.doesNotMatch(said.join("\n"), /page error/);
    return { ...r, rows, said: said.join("\n") };
  };
  const scenes = (status, body) => (page) => page.route("**/scenes.mjs", (route) => route.fulfill({ status, contentType: "text/javascript", body, headers: { "Cross-Origin-Resource-Policy": "same-origin" } }));
  await check(browser + ": scenario 1, a smoke run: 42 valid rows, 10 of 10 controls, no worker and no iframe left", async () => {
    const r = await go({ s: "1", smoke: "1" });
    assert.equal(r.failed, "", r.said); assert.equal(r.end.invalid, 0, r.said); assert.equal(r.end.controlsMissed, 0, r.said);
    const log = assertSmoke(readFileSync(r.file, "utf8"), PAGE_CONTROLS);
    return r.version + ", " + log.runs.length + " rows, " + log.controls.length + " controls";
  });
  await check(browser + ": a package that is not the one of the table: its arm is invalid, the others are not", async () => {
    const r = await go({ smoke: "1", cells: "F1", arms: "pm-clone,rb,sab" }, {
      setup: (page) => page.context().route("**/libs/sabcom/build/index.js", async (route) => { const res = await route.fetch(); await route.fulfill({ response: res, body: await res.text() + " " }); })
    });
    assert.equal(r.failed, "", r.said);
    for (const row of r.rows.filter((x) => x.type === "run")) {
      assert.equal(row.valid, row.arm !== "sab", row.arm + " " + row.dir + ": " + JSON.stringify(row.reasons));
      if (row.arm === "sab") assert.match(row.reasons[0].text, /^crash: refused: sabcom\/build\/index\.js is not the file of sabcom 0\.1\.232/);
    }
    assert.equal(r.end.invalid, 2);
  });
  await check(browser + ": scenarios 2 to 5 go to scenes.mjs, on both ports; without that file the page says so", async () => {
    assert.match((await go({ s: "3" }, { setup: scenes(404, "") })).failed, /^scenario 3 is not here yet/);
    const stub = "export async function start(o) { const row = { type: 'end', invalid: 0, controlsMissed: 0, ...o, isolated: self.crossOriginIsolated, shared: typeof SharedArrayBuffer }; await fetch('/result?id=stub', { method: 'POST', body: JSON.stringify(row) }); }";
    for (const plain of [false, true]) {
      const { end } = await go({ s: "5", runs: "3" }, { plain, setup: scenes(200, stub) });
      assert.deepEqual([end.s, end.search, end.isolated, end.shared], [5, "runs=3&auto=1", !plain, plain ? "undefined" : "function"]);
    }
    assert.match((await go({ s: "2" }, { setup: scenes(200, "export function start() { throw new Error('boom'); }") })).failed, /^boom$/);
  });
  await check(browser + ": no such scenario, a cell this page has not, and scenario 1 without COOP / COEP are refused", async () => {
    for (const s of ["6", "0", "", "toString"]) assert.match((await go({ s })).failed, /no such scenario/);
    assert.match((await go({ cells: "F2" })).failed, /cells: no 'F2' here \(one of F1, FR\)/); for (const arms of ["pm-transfer", "sab-sync", "sab-sync-batch"]) assert.ok((await go({ arms })).failed.startsWith("arms: no '" + arms + "' here"));
    const r = await go({ smoke: "1" }, { plain: true }); assert.match(r.failed, /not cross-origin isolated/); assert.equal(r.rows.length, 1);
  });
}
if (PLAYWRIGHT !== null) for (const browser of BROWSER === null ? ["chromium", "firefox"] : [BROWSER]) await inBrowser(browser);

rmSync(tmp, { recursive: true });
process.stdout.write((failed === 0 ? "checks/ab.mjs: all passed" : "checks/ab.mjs: " + failed + " FAILED") + (PLAYWRIGHT === null ? " (no browser: --playwright was not given)" : "") + "\n");
process.exit(failed === 0 ? 0 : 1);
