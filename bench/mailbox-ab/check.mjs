// Checks of the harness itself. By hand, not in npm test.
//   node check.mjs                                                  Node, the report, the server: about 1 minute
//   node check.mjs --playwright <abs path> [--browser firefox]      only part 5, in both browsers or in one: about 2.5 minutes each
//   1 each control fails for its own reason, both directions      3 every arm delivers in every cell it supports
//   2 report.mjs on small hand-written logs                       4 failure paths: no hang, no orphan, a reason
//   5 the same three in a real browser, and what the page refuses  6 the server gives out nothing else
//   7 what an arm and the shared body write and send, without a thread
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { ARMS, loadArm } from "./arms/index.mjs";
import { CELLS, DIRS, SLOW, SMOKE_MS, T_MS, cellById, orderOf } from "./cells.mjs";
import { CONTROLS, PAGE_CONTROLS, judgeControl } from "./controls.mjs";
import { analyse, leaveOut, markdown, median, readLog } from "./report.mjs";
import { runBrowser } from "./browsers.mjs";
import { startServer } from "./serve.mjs";
import { CTL_WORDS, runConsumer, runProducer, sumOf, summarize } from "./side.mjs";
import { ENGINE, harnessSha, nodeLacks, runChild, runControls, sha256 } from "./run.mjs";

const HERE = fileURLToPath(new URL(".", import.meta.url));
const lacks = nodeLacks();
if (lacks !== "") { console.error("check.mjs: Node " + process.version + " lacks " + lacks); process.exit(2); }

const argv = process.argv.slice(2), given = { "--playwright": null, "--browser": null };
for (let i = 0; i < argv.length; i += 2) {
  if (!(argv[i] in given) || !argv[i + 1]) { console.error("usage: node check.mjs [--playwright <abs path to index.mjs> [--browser chromium|firefox]]"); process.exit(2); }
  given[argv[i]] = argv[i + 1];
}
const playwright = given["--playwright"];
if ((playwright !== null && !isAbsolute(playwright)) || (playwright === null && given["--browser"] !== null)) { console.error("check.mjs: --playwright must be an absolute path"); process.exit(2); }

let passed = 0, failed = 0;
async function check(name, fn) {
  try { const note = await fn(); passed++; console.log("ok    " + name + (note ? "  (" + note + ")" : "")); }
  catch (e) { failed++; console.log("FAIL  " + name + "\n      " + String(e.message).split("\n").join("\n      ")); }
}

function finish() {
  console.log((failed === 0 ? "PASS " : "FAIL ") + passed + " passed, " + failed + " failed");
  process.exit(failed === 0 ? 0 : 1);
}

// --- 5. a real browser -----------------------------------------------------------------------------------
if (playwright !== null) {
  const tmp = mkdtempSync(join(tmpdir(), "mailbox-ab-check-"));
  for (const browser of given["--browser"] ? [given["--browser"]] : ["chromium", "firefox"]) await inBrowser(browser, tmp);
  rmSync(tmp, { recursive: true });
  finish();
}
async function inBrowser(browser, tmp) {
  // Runs the page; rows = the lines of type "run". ROUND is true in the rounds and false in the controls.
  const ROUND = "typeof parent !== 'undefined' && parent !== self && JSON.parse(parent.mailboxAbHost.cfg).round !== null";
  const go = async (query, more = {}) => {
    const rows = [], said = [], at = [], out = mkdtempSync(join(tmp, "out-"));
    const r = await runBrowser({
      playwright, browser, out, query: { smoke: "1", ...query }, say: (t) => said.push(t), ...more,
      onRow(row, page) {
        if (row.type === "run") rows.push(row);
        if (row.type !== "failed") at.push({ workers: page.workers().length, iframes: page.frames().length - 1 });
        if (more.onRow) more.onRow(row, page);
      }
    });
    return { ...r, rows, said: said.join("\n"), at };
  };
  const engineWith = (name, from, to) => {
    const text = readFileSync(ENGINE, "utf8"), file = join(tmp, name + ".js");
    assert.equal(text.split(from).length, 2, "the engine has changed: " + from);
    writeFileSync(file, text.replace(from, () => to));
    return file;
  };
  const clean = (r) => { assert.equal(r.failed, "", r.failed + "\n" + r.said); assert.deepEqual(r.left, { workers: 0, iframes: 0 }); };
  const kinds = (r) => r.rows.map((x) => x.reasons.map((y) => y.kind).join());

  await check(browser + ": every arm delivers in every cell, both directions; the five controls are caught; the report reads the log", async () => {
    const r = await go({});
    clean(r);
    assert.equal(r.end.invalid, 0, r.said); assert.equal(r.end.controlsMissed, 0, r.said);
    const log = readLog(readFileSync(r.file, "utf8"), "x"), a = analyse([log], true);
    assert.match(markdown(a), /\| longest pause of the producer, worst round \| \d+\.\d ms/);
    assert.deepEqual(a.left, []); assert.equal(a.groups.length, 1); assert.equal(a.groups[0].cells.length, 16);
    assert.equal(log.controls.length, 10); assert.match(log.prov.host.version, /^\d+\./); assert.ok(log.prov.quiet && log.prov.load.length === 3);
    const blocked = log.controls.filter((c) => c.control === "block-main-thread");
    assert.equal(blocked.length, 2); for (const c of blocked) assert.ok(c.frames.count >= 1 && c.frames.longest >= 119, JSON.stringify(c.frames));
    const burn = log.prov.settings.burn;                                   // C12: the page picked its browser's table
    assert.equal(burn.table, browser); for (const id of log.prov.settings.cells.map((c) => c.id)) assert.equal(burn.slow[id], SLOW[browser][id]);
    let far = 0, wide = 0;
    for (const row of r.rows) {
      assert.ok(row.valid && row.delivered === row.sent && row.frames.longest > 0 && (row.arm === "idle" ? row.sent === 0 : row.rate > 0), JSON.stringify(row));
      assertRow(row);
      assert.equal(row.engineSha, isMailbox(row.arm) ? log.prov.engineSha : null);
      assert.notEqual(row.clock.worker, null);
      far = Math.max(far, Math.abs(row.clock.worker), Math.abs(row.clock.page)); wide = Math.max(wide, row.clock.width);
    }
    assert.ok(far < 1, "the clocks differ by " + far + " ms");
    return r.version + ", " + r.rows.length + " runs, clocks within " + far.toFixed(3) + " ms (read to " + wide.toFixed(3) + " ms)";
  });
  await check(browser + ": a long-frame meter that counts nothing is a control not caught (C13)", async () => {
    const r = await go({ cells: "F1", dirs: "mw", arms: "pm-clone" }, {
      setup: (page) => page.route("**/browser-side.mjs", async (route) => {
        const res = await route.fetch(), text = await res.text(), from = "if (gap > LONG_MS) count++;";
        assert.equal(text.split(from).length, 2);
        await route.fulfill({ response: res, body: text.replace(from, "") });
      })
    });
    clean(r); assert.equal(r.end.controlsMissed, 1, r.said); assert.match(r.said, /block-main-thread +mw +NOT CAUGHT/);
  });
  await check(browser + ": a lane that takes nothing after its 20,000th record is \"stuck\" and nothing else, both directions (C19)", async () => {
    const r = await go({ cells: "F1", arms: "mb-shared" }, {
      setup: (page) => page.route("**/controls.mjs", async (route) => {      // the page runs it like its own five
        const res = await route.fetch(), text = await res.text(), from = "\"block-main-thread\"];";
        assert.equal(text.split(from).length, 2);
        await route.fulfill({ response: res, body: text.replace(from, "\"block-main-thread\", \"stick\"];") });
      })
    });
    clean(r); assert.equal(r.end.invalid, 0, r.said); assert.equal(r.end.controlsMissed, 0, r.said);
    const rows = readLog(readFileSync(r.file, "utf8"), "x").controls.filter((c) => c.control === "stick");
    assert.deepEqual(rows.map((c) => c.dir), DIRS); for (const row of rows) assertStuck(row);
    return rows[0].reason;
  });
  await check(browser + ": slow= gives other burns, the log says so, and the run is partial", async () => {
    const r = await go({ cells: "F1", dirs: "mw", arms: "mb-shared-slow", slow: "F1:7" });
    clean(r); const { prov } = readLog(readFileSync(r.file, "utf8"), "x");
    assert.equal(prov.settings.burn.slow.F1, 7); assert.match(prov.settings.burn.table, /by hand/); assert.equal(prov.full, false);
    assert.equal(r.rows[0].producerWaste, burnt(7, r.rows[0].sent));
    assert.match((await go({ cells: "F1", slow: "SC:7" })).failed, /slow: 'SC:7' is not/);
  });
  await check(browser + ": 60 runs of one arm leave no worker, iframe or document behind", async () => {
    let session = null;
    const documents = [];
    const count = async () => {
      if (browser !== "chromium") return;
      await session.send("HeapProfiler.collectGarbage");
      documents.push((await session.send("Performance.getMetrics")).metrics.find((m) => m.name === "Documents").value);
    };
    let last = null;
    const r = await go({ cells: "F1", dirs: "mw", rounds: "60", arms: "mb-shared,pm-transfer", ms: "20" }, {
      setup: async (page) => { if (browser === "chromium") { session = await page.context().newCDPSession(page); await session.send("Performance.enable"); } },
      onRow: (row) => { if (row.type === "run" && (row.round === 0 || row.round === 59)) last = count(); }
    });
    await last;
    clean(r); assert.equal(r.rows.length, 120); assert.equal(r.end.invalid, 0, r.said);
    const most = r.at.reduce((n, x) => Math.max(n, x.workers + x.iframes), 0);
    assert.ok(most <= 1, "alive between two runs: " + most);               // the event of the last worker's end may still be on its way
    if (documents.length > 1) assert.ok(documents.at(-1) <= documents[0] + 2, "documents: " + documents);
    return "alive between runs, at most " + most + "; documents " + (documents.length ? documents[0] + " then " + documents.at(-1) : "not counted here");
  });
  await check(browser + ": an engine that throws is a crash of the mailbox arm only", async () => {
    const engine = engineWith("throws", "export function mailbox(transport, layout, options) {", "export function mailbox(transport, layout, options) {\n  if (" + ROUND + ") throw new Error('no lane');");
    const r = await go({ cells: "F1", arms: "mb-shared,pm-clone" }, { engine });
    clean(r); assert.equal(r.end.controlsMissed, 0); assert.equal(r.end.invalid, 2);
    for (const row of r.rows) assert.equal(row.reasons.map((x) => x.text).join(), row.arm === "mb-shared" ? "crash: no lane" : "");
  });
  await check(browser + ": a worker that is gone, in either direction, is a timeout", async () => {
    const r = await go({ cells: "F1", arms: "mb-shared,pm-clone", stall: "700", ms: "600" }, {
      setup: (page) => page.addInitScript("if (" + ROUND + ") { const W = Worker; window.Worker = class extends W { constructor(...a) { super(...a); setTimeout(() => this.terminate(), 300); } }; }")
    });
    clean(r); assert.equal(r.end.controlsMissed, 0); assert.deepEqual(kinds(r), ["timeout", "timeout", "timeout", "timeout"], r.said);
    return r.rows[0].reasons[0].text;
  });
  await check(browser + ": a worker that hangs is a timeout, and is gone afterwards", async () => {
    const engine = engineWith("hangs", "return WORKER_RUNTIME + frame +", "return WORKER_RUNTIME + (" + ROUND + " ? 'setTimeout(function () { for (;;); }, 300);' : '') + frame +");
    const r = await go({ cells: "F1", arms: "mb-shared", stall: "700", ms: "600" }, { engine });
    clean(r); assert.deepEqual(kinds(r), ["timeout", "timeout"], r.said);
    for (const x of r.at) assert.equal(x.workers, 0, "a worker was alive when the next run could start");
  });
  await check(browser + ": a page whose main thread hangs is given up", async () => {
    const engine = engineWith("stuck", "export function mailbox(transport, layout, options) {", "export function mailbox(transport, layout, options) {\n  if (" + ROUND + ") for (;;);");
    const r = await go({ cells: "F1", dirs: "mw", arms: "mb-shared" }, { engine, silenceMs: 6000 });
    assert.equal(r.end, null); assert.match(r.failed, /no line for 6000 ms/);
  });
  await check(browser + ": a hidden tab does not start, and a run during which it was hidden is no result", async () => {
    const hide = (on) => "Object.defineProperty(document, 'hidden', { configurable: true, get: () => " + on + " }); document.dispatchEvent(new Event('visibilitychange'));";
    const a = await go({ cells: "F1" }, { setup: (page) => page.addInitScript("if (parent === self) { " + hide(true) + " }") });
    assert.match(a.failed, /^the tab is hidden/); assert.equal(a.rows.length, 0);
    const b = await go({ cells: "F1", dirs: "mw", arms: "pm-clone,pm-transfer" }, {
      setup: (page) => page.addInitScript("if (parent !== self && JSON.parse(parent.mailboxAbHost.cfg).arm === 'pm-clone') parent.eval(" + JSON.stringify(hide(true) + " setTimeout(() => { " + hide(false) + " }, 30);") + ");")
    });
    clean(b); assert.deepEqual(b.rows.map((x) => [x.arm, x.reasons.map((y) => y.kind).join()]), [["pm-clone", "hidden"], ["pm-transfer", ""]]); assert.equal(b.end.hidden, 1);
    assert.match(leaveOut(readLog(readFileSync(b.file, "utf8"), "x"), false).join(), /the tab was hidden/);
    // Hidden between two runs only: no row is marked, the run as a whole is left out (C13).
    const c = await go({ cells: "F1", dirs: "mw", arms: "pm-clone,pm-transfer" }, {
      setup: (page) => page.addInitScript("if (parent === self) { let n = 0; const add = Element.prototype.append; HTMLBodyElement.prototype.append = function (x) { add.call(this, x); if (x.tagName === 'IFRAME' && ++n === 2) { const gone = x.remove.bind(x); x.remove = () => { gone(); setTimeout(() => { " + hide(true) + " " + hide(false) + " }, 0); }; } }; }")
    });
    clean(c); assert.equal(c.end.hidden, 0); assert.equal(c.end.invalid, 0); assert.equal(c.end.hides, 1);
    assert.match(leaveOut(readLog(readFileSync(c.file, "utf8"), "x"), false).join(), /the tab was hidden/);
  });
  await check(browser + ": by hand: serve.mjs, nothing before the click on Run, the box holds what the file holds", async () => {
    const out = mkdtempSync(join(tmp, "hand-")), pw = await import(pathToFileURL(playwright).href);
    const child = spawn(process.execPath, [join(HERE, "serve.mjs"), "--port", "18377", "--out", out], { stdio: ["ignore", "pipe", "inherit"] });
    const app = await (pw.default || pw)[browser].launch({ headless: true });
    try {
      const url = await new Promise((resolve, reject) => {
        let text = "";
        child.on("exit", () => reject(new Error("serve.mjs ended")));
        child.stdout.on("data", (d) => { text += d; const m = /^open +(\S+)$/m.exec(text); if (m) resolve(m[1]); });
      });
      const page = await app.newPage();
      await page.goto(url + "?smoke=1&cells=F1&dirs=mw");
      await page.locator("#run:enabled").waitFor();
      await new Promise((r) => setTimeout(r, 1000));
      assert.deepEqual(readdirSync(out), []); assert.equal(page.frames().length, 1); assert.equal(await page.locator("#copy").isDisabled(), true);
      await page.locator("#run").click();
      await page.locator("#copy:enabled").waitFor({ timeout: 30000 });
      const files = readdirSync(out);
      assert.equal(files.length, 1);
      const text = readFileSync(join(out, files[0]), "utf8"), log = readLog(text, "x");
      assert.equal(await page.locator("#log").inputValue(), text); assert.equal(log.end.invalid, 0); assert.equal(log.runs.length, 7);
      return "the page calls itself " + log.prov.host.name + " " + log.prov.host.version;
    } finally { await app.close(); child.removeAllListeners("exit"); child.kill("SIGTERM"); }
  });
  await check(browser + ": a page without COOP / COEP and a wrong option are refused", async () => {
    const a = await go({ cells: "F1" }, {
      setup: (page) => page.route("**/page.html*", async (route) => {
        const res = await route.fetch(), headers = { ...res.headers() };
        delete headers["cross-origin-opener-policy"]; delete headers["cross-origin-embedder-policy"];
        await route.fulfill({ response: res, headers });
      })
    });
    assert.match(a.failed, /not cross-origin isolated/); assert.equal(a.rows.length, 0);
    assert.match((await go({ cell: "F1" })).failed, /unknown option 'cell'/); assert.match((await go({ cells: "S64-4K-8" })).failed, /no 'S64-4K-8' here/);
  });
}

// --- 2. hand-written logs --------------------------------------------------------------------------------
const FLAT = { id: "F1", load: "flat" }, FR = { id: "FR", load: "paced" }, SLAB = { id: "S64-4K-8", load: "flat" };
const FULL = { id: "S64-4K-full", load: "flat" }, LIGHT = { id: "S64-4K-full-light", load: "flat" };
const SHARED = ["mb-shared", "mb-shared-aa", "mb-shared-slow"];
let serial = 0;
function isMailbox(arm) { return arm.startsWith("mb-") || arm === "idle"; }
// The sink of `times` burns of `slow` iterations, as side.mjs works it out: it shows how many records were followed by a burn.
function burnt(slow, times) {
  let x = 0;
  for (let k = 0; k < times; k++) for (let i = slow; i > 0; i--) x = (Math.imul(x ^ i, 1540483477) + 1) | 0;
  return x;
}
// What every valid row must show, on any host: every word written, and a burn on the producer in the slow control only.
function assertRow(row) {
  const cell = cellById(row.cell), what = row.cell + " " + row.dir + " " + row.arm;
  assert.equal(row.sum, sumOf(cell, row.sent), what + ": the sum of every word");
  assert.ok(Number.isFinite(row.tailMs), what + ": no tailMs");
  if (cell.load === "paced") assert.equal(row.pauseMs, null, what); else assert.ok(row.pauseMs > 0 && row.pauseMs >= row.tailMs, what + ": pauseMs " + row.pauseMs);
  if (row.arm === "mb-shared-slow") { assert.ok(row.producerWaste, what + ": no burn on the producer"); if (cell.burn === 0) assert.equal(row.producerWaste, row.waste, what); }
  else assert.equal(row.producerWaste, 0, what + ": a burn on the producer");
  assert.ok(!("libSha" in row), what + ": no arm here needs a package");
}
// A run of the control "stick": 20,000 records taken and delivered, no more, and one reason.
function assertStuck(row) {
  assert.deepEqual(row.reasons.map((r) => r.kind), ["stuck"], JSON.stringify(row.reasons)); assert.equal(row.valid, false);
  assert.equal(row.sent, 20000); assert.equal(row.delivered, 20000); assert.ok(row.refused > 0); assert.equal(judgeControl("stick", row).caught, true);
}

// spec: { cell, rounds, rate: { arm: ratio or [ratio per round] }, cpu: same, edit(row), prov, busy, controls, end }
function handLog(spec = {}) {
  const cell = spec.cell || FLAT, rounds = spec.rounds || 3, rate = { "mb-shared": 1, "mb-shared-aa": 1, "mb-shared-slow": 0.6, "pm-clone": 0.5, ...spec.rate };
  const cpu = { "mb-shared-slow": 1.5, "pm-clone": 3, ...spec.cpu }, arms = Object.keys(rate), id = "log" + (++serial);
  const at = (v, r) => (v === undefined ? 1 : Array.isArray(v) ? v[r] : v);
  const lines = [{
    type: "provenance", version: 1, id, date: "2026-01-01", smoke: false, full: true, quiet: "quiet", quietWhy: "QUIET", load: [1, 1, 1], head: "0000000", engineSha: "e1", harnessSha: "h1",
    host: { kind: "node", name: "Node", version: "v0" }, machine: { cpu: "cpu", os: "os" },
    settings: { rounds, ms: 300, dirs: ["mw"], cells: [cell], arms, burn: { table: "node", slow: {} } }, plan: [{ cell: cell.id, dir: "mw", arms }], ...spec.prov
  }];
  for (const control of spec.controls || CONTROLS) lines.push({ type: "control", control, dir: "mw", arm: "mb-shared", valid: false, engineSha: lines[0].engineSha, caught: spec.missed !== control, reason: "x" });
  for (let round = 0; round < rounds; round++) {
    lines.push({ type: "round", round, load: [1, 1, 1], busy: spec.busy === round ? ["node pid 1 50%"] : [] });
    for (const arm of arms) {
      const row = {
        type: "run", cell: cell.id, dir: "mw", arm, round, valid: true, reasons: [], sent: 1e6, delivered: 1e6, due: cell === FR ? 1e6 : null,
        onTime: cell === FR && arm !== "idle" ? [999936, 1e6] : null, engineSha: isMailbox(arm) ? lines[0].engineSha : null, refused: 10, backlog: 1024, pauseMs: cell === FR ? null : 3,
        rate: 1e7 * at(rate[arm], round), cpu: { processUs: 1e5 * at(cpu[arm], round), producerUs: 5e4 * at(cpu[arm], round), consumerUs: 5e4 * at(cpu[arm], round) },
        gc: { producer: { minor: 0, major: 0, incremental: 0, weakcb: 0 }, consumer: { minor: arm === "pm-clone" ? 9 : 0, major: 0, incremental: 0, weakcb: 0 } },
        alloc: { producer: 1e5, consumer: arm === "pm-clone" ? 2e8 : 1e5 }, mem: { growth: 1 << 20 }
      };
      if (spec.edit) spec.edit(row);
      lines.push(row);
    }
  }
  if (spec.end !== false) lines.push({ type: "end", load: [1, 1, 1], busy: [], hides: 0, harnessSha: lines[0].harnessSha, ...spec.endWith });
  return readLog(lines.map((l) => JSON.stringify(l)).join("\n") + "\n", id);
}
// The same for several cells and both directions.
function wideLog(cells) {
  const log = handLog();
  Object.assign(log.prov.settings, { dirs: DIRS, cells }); log.prov.plan = []; log.runs = [];
  log.controls = DIRS.flatMap((dir) => log.controls.map((c) => ({ ...c, dir })));
  for (const cell of cells) for (const dir of DIRS) {
    const one = handLog({ cell });
    log.prov.plan.push({ ...one.prov.plan[0], dir }); log.runs.push(...one.runs.map((r) => ({ ...r, dir })));
  }
  return log;
}
const three = (a, b = {}, c = {}) => [handLog(a), handLog(b), handLog(c)];
const metric = (a, key, group = 0) => a.groups[group].cells[0].metrics.find((m) => m.key === key);
const spoil = (arm, round, kind) => (r) => { if (r.arm === arm && r.round === round) { r.valid = false; r.reasons = [{ kind, text: kind + " 1" }]; } };

await check("report: three clean runs give a reading, CPU mirrored, medians of runs as a range", () => {
  const a = analyse(three({ rate: { "pm-batch": 2 }, cpu: { "pm-batch": 0.5 } }, { rate: { "pm-batch": 2.5, "pm-clone": 0.4 }, cpu: { "pm-batch": 0.5 } }, { rate: { "pm-batch": 2.2 }, cpu: { "pm-batch": 0.5 } }));
  assert.equal(a.groups.length, 1); assert.equal(a.groups[0].complete, true); assert.equal(a.left.length, 0);
  const rate = metric(a, "rate"), cpu = metric(a, "cpuProcess");
  assert.equal(rate.arms["pm-clone"].reading, "mailbox ahead"); assert.equal(rate.arms["pm-batch"].reading, "postMessage ahead");
  assert.equal(cpu.arms["pm-clone"].reading, "mailbox ahead"); assert.equal(cpu.arms["pm-batch"].reading, "postMessage ahead");
  assert.equal(rate.arms["pm-clone"].text, "4.00M .. 5.00M");
  const md = markdown(a);
  assert.match(md, /\| pm-clone \| 4\.00M \.\. 5\.00M \| 0\.40 \.\. 0\.50 \| mailbox ahead \|/);
  assert.doesNotMatch(md, /INCOMPLETE|NOT A RESULT|STOP/);
});
await check("report: the ratio is the median of the per-round ratios, not the ratio of the medians", () => {
  const spec = { rate: { "mb-shared": [1, 2, 4], "mb-shared-aa": [1, 2, 4], "mb-shared-slow": [0.6, 1.2, 2.4], "pm-clone": [3, 1, 2] } };
  const v = metric(analyse([handLog(spec)]), "rate").arms["pm-clone"];
  assert.deepEqual(v.ratios, [0.5]); assert.deepEqual(v.medians, [2e7]);
  assert.equal(median([4, 1, 3, 2]), 2.5);
});
await check("report: A/A out of band in one run of three, that metric only", () => {
  const a = analyse(three({}, { rate: { "mb-shared-aa": 1.12 } }));
  assert.equal(metric(a, "rate").noResult, "A/A 1.12 in run 2");
  assert.ok(metric(a, "rate").arms["pm-clone"].noResult); assert.equal(metric(a, "cpuProcess").noResult, "");
  assert.match(markdown(a), /\*\*records\/s\*\* \(primary\): no result \(A\/A 1\.12 in run 2\)/);
  assert.equal(metric(analyse(three({ rate: { "mb-shared-aa": 1.1 } }, { rate: { "mb-shared-aa": 0.9 } })), "rate").noResult, "");
});
await check("report: a slow control that is not slower, per metric", () => {
  const a = analyse(three({}, {}, { rate: { "mb-shared-slow": 0.95 } }));
  assert.match(metric(a, "rate").noResult, /^slow control 0\.95 in run 3/); assert.equal(metric(a, "cpuProcess").noResult, "");
  assert.match(metric(analyse(three({ rate: { "mb-shared-slow": 0.9 } })), "rate").noResult, /^slow control 0\.9 /);
  const b = analyse(three({ cpu: { "mb-shared-slow": 1.05 } }));
  assert.match(metric(b, "cpuProcess").noResult, /^slow control 1\.05/); assert.equal(metric(b, "rate").noResult, "");
});
await check("report: one invalid round takes the arm out, and only the arm", () => {
  const a = analyse(three({}, { rate: { "pm-batch": 2 }, edit: spoil("pm-clone", 1, "timeout") }));
  assert.equal(a.groups.length, 2, "another plan is another table");
  const b = analyse(three({}, { edit: spoil("pm-clone", 1, "timeout") }));
  assert.equal(metric(b, "rate").arms["pm-clone"].noResult, "timeout 1 (run 2, round 2)"); assert.equal(metric(b, "rate").noResult, "");
  assert.equal(b.engineFindings.length, 0); assert.match(markdown(b), /Invalid runs/);
});
await check("report: a loss on a mailbox arm is an engine finding; without mb-shared there is no result", () => {
  const a = analyse(three({ edit: spoil("mb-shared", 0, "lost") }));
  assert.equal(a.engineFindings.length, 1); assert.match(markdown(a), /STOP, AN ENGINE FINDING/);
  for (const m of a.groups[0].cells[0].metrics) {
    if (m.ratio) assert.match(m.noResult, /^mb-shared: lost 1/);
    else { assert.equal(m.noResult, ""); assert.match(m.arms["mb-shared"].noResult, /^lost 1/); assert.ok(m.arms["pm-clone"].text); }
  }
  assert.match(metric(analyse(three({ edit: spoil("mb-shared-aa", 0, "crash") })), "rate").noResult, /^no A\/A copy: crash 1/);
  assert.match(metric(analyse(three({ edit: spoil("mb-shared-slow", 0, "crash") })), "rate").noResult, /^no slow control: crash 1/);
});
await check("report: a PRELIMINARY run is left out by name and does not count towards three", () => {
  for (const bad of [{ prov: { quiet: "preliminary", quietWhy: "load1 9" } }, { prov: { quiet: "unknown", quietWhy: "-" } }, { busy: 1 }, { endWith: { busy: ["node pid 1 50%"] } }, { endWith: { busy: undefined } }]) {
    const logs = three({}, bad), a = analyse(logs);
    assert.equal(a.groups[0].runs.length, 2); assert.equal(a.groups[0].complete, false);
    assert.equal(a.left[0].log, logs[1].name); assert.match(a.left[0].why.join(), /PRELIMINARY/);
    assert.match(markdown(a), /INCOMPLETE: 2 of at least 3/);
  }
});
await check("report: readings at and across the thresholds", () => {
  const read = (...xs) => metric(analyse(xs.map((x) => handLog({ rate: { "pm-clone": x } }))), "rate").arms["pm-clone"].reading;
  assert.equal(read(0.85, 0.88, 0.93), "no clear difference"); assert.equal(read(0.85, 0.88, 0.89), "mailbox ahead");
  assert.equal(read(0.85, 0.88, 0.9), "no clear difference"); assert.equal(read(1.11, 1.3, 1.2), "postMessage ahead");
  assert.equal(read(1.1, 1.3, 1.2), "no clear difference"); assert.equal(read(0.5, 2, 1), "no clear difference");
});
await check("report: void, unfinished, incomplete, smoke, partial and repeated logs are left out", () => {
  const why = (spec) => leaveOut(handLog(spec), false).join("; ");
  assert.equal(why({}), "");
  for (const c of CONTROLS) assert.match(why({ missed: c }), new RegExp("void: control " + c + " mw was not caught"));
  assert.match(why({ controls: CONTROLS.slice(1) }), /void: control drop-one mw was not run once/);
  assert.match(why({ end: false }), /not finished/); assert.match(why({ endWith: { harnessSha: "h9" } }), /harness changed/);
  assert.match(why({ edit: (r) => { if (r.round === 2) r.round = 1; } }), /incomplete: 4 runs missing, 4 unexpected/);
  assert.match(why({ prov: { smoke: true } }), /a smoke run/); assert.match(why({ prov: { full: false } }), /not a full run/);
  assert.deepEqual(leaveOut(handLog({ prov: { smoke: true, quiet: "unknown" } }), true), []);
  assert.match(leaveOut(handLog({ missed: "drop-one" }), true).join(), /void/);
  assert.match(leaveOut(readLog("{\"type\":\"run\"}\n", "x"), false).join(), /unreadable/);
  const one = handLog(), a = analyse([one, one]);
  assert.equal(a.groups[0].runs.length, 1); assert.deepEqual(a.left[0].why, ["given twice"]);
  assert.equal(analyse([handLog({ prov: { smoke: true } })]).groups.length, 0);
});
await check("report: engines, harnesses and hosts are never pooled", () => {
  const chromium = { kind: "browser", name: "Chromium", version: "1" };
  assert.equal(analyse([handLog(), handLog({ prov: { engineSha: "e2" } }), handLog({ prov: { harnessSha: "h2" } })]).groups.length, 3);
  const edit = (r) => { delete r.cpu; delete r.gc; delete r.alloc; delete r.mem; r.frames = { count: 2, longest: 80 }; };
  const a = analyse([handLog(), handLog({ prov: { host: chromium }, controls: PAGE_CONTROLS, edit })]);
  assert.equal(a.groups.length, 2); assert.equal(metric(a, "longFrames", 1).arms["pm-clone"].text, "2 .. 2");
  assert.equal(metric(a, "longFrames", 1).arms["pm-clone"].ratios, null); assert.equal(metric(a, "rate", 1).arms["pm-clone"].reading, "mailbox ahead");
  const fr = (more) => analyse([handLog({ cell: FR, prov: { host: chromium }, controls: PAGE_CONTROLS, edit, ...more })]);
  const b = fr({}), md = markdown(b);
  assert.equal(b.groups[0].cells[0].primary, "longFrames"); assert.match(md, /\| long frames per run \(primary\) \| 2 \.\. 2 \| 2 \.\. 2 \| 2 \.\. 2 \|/);
  assert.match(md, /\| pm-clone \| [^|]+ \| kept up \|/); assert.doesNotMatch(md, /Ratio to mb-shared/);
  assert.match(fr({ endWith: { harnessSha: "h9" } }).left[0].why.join(), /harness changed/);
  for (const hides of [1, undefined]) assert.match(fr({ endWith: { hides } }).left[0].why.join(), /the tab was hidden during the run/);
  assert.match(fr({ controls: CONTROLS.slice(0, 4) }).left[0].why.join(), /control block-main-thread mw was not run once/);
});
await check("report: a mailbox arm that dies or is killed is a STOP, and the exit code says so (review 7)", () => {
  const spec = { edit: spoil("mb-transfer", 1, "crash"), rate: { "mb-transfer": 1 } }, a = analyse(three(spec));
  assert.equal(a.engineFindings.length, 1); assert.match(markdown(a), /STOP, AN ENGINE FINDING/);
  assert.equal(analyse(three({ edit: spoil("pm-clone", 1, "crash") })).engineFindings.length, 0);
  const dir = mkdtempSync(join(tmpdir(), "mailbox-ab-check-")), exit = (s, name) => {
    const log = handLog(s), lines = [log.prov, ...log.controls, ...log.rounds, ...log.runs, log.end].map((l) => JSON.stringify(l)).join("\n") + "\n";
    writeFileSync(join(dir, name), lines);
    return spawnSync(process.execPath, [join(HERE, "report.mjs"), join(dir, name)], { encoding: "utf8" }).status;
  };
  assert.equal(exit({}, "good"), 0); assert.equal(exit(spec, "stop"), 1);
  // C19: a lane that sticks, the same. The window arm is bounded too, but it is no mailbox.
  const stuck = { edit: spoil("mb-shared", 1, "stuck") }, b = analyse(three(stuck));
  assert.deepEqual(b.engineFindings.map((x) => x.kinds), [["stuck"]]); assert.match(markdown(b), /STOP, AN ENGINE FINDING: [^\n]*stuck/); assert.equal(exit(stuck, "stuck"), 1);
  const raw = { rate: { "pm-clone-window": 1 }, edit: spoil("pm-clone-window", 1, "stuck") }, c = analyse(three(raw, raw, raw));
  assert.equal(c.engineFindings.length, 0); assert.match(metric(c, "rate").arms["pm-clone-window"].noResult, /^stuck 1/); assert.equal(exit(raw, "raw"), 0);
  rmSync(dir, { recursive: true });
});
await check("report: a row of another engine than the provenance names voids the run", () => {
  const why = (edit) => leaveOut(handLog({ edit }), false).join();
  assert.match(why((r) => { if (r.arm === "mb-shared" && r.round === 1) r.engineSha = "e2"; }), /void: 1 rows ran on another engine than e1 \(e2\)/);
  assert.match(why((r) => { if (r.arm === "mb-shared" && r.round === 1) r.engineSha = null; }), /void: 1 rows/);
  const idle = (sha) => leaveOut(handLog({ cell: FR, rate: { idle: 1 }, edit: (r) => { if (r.arm === "idle" && r.round === 1) r.engineSha = sha; } }), false).join();
  assert.equal(idle("e1"), ""); assert.match(idle("e2"), /^void: 1 rows ran on another engine than e1 \(e2\)$/); assert.match(idle(null), /^void: 1 rows/);
});
await check("report: a \"-light\" table stands directly after its full one, direction by direction (C16)", () => {
  const log = wideLog([FLAT, FULL, LIGHT, SLAB]);
  const titles = (x) => [...markdown(analyse([x])).matchAll(/^### (\S+), (\S+) -> /gm)].map((m) => m[1] + " " + m[2]);
  assert.deepEqual(titles(log), ["F1 main", "F1 worker", "S64-4K-full main", "S64-4K-full-light main", "S64-4K-full worker", "S64-4K-full-light worker", "S64-4K-8 main", "S64-4K-8 worker"]);
  assert.deepEqual(CELLS.filter((c) => c.id.endsWith("-light")).map((c) => { const { id, step, ...rest } = c, full = cellById(id.slice(0, -6)), { id: ignored, step: every, ...same } = full; assert.deepEqual(rest, same); return [id, step, every, c.browser]; }),
    [["S64-4K-full-light", 16, 1, true], ["S64-16K-full-light", 16, 1, true], ["S1024-4K-full-light", 16, 1, false], ["S1024-16K-full-light", 16, 1, false]]);
});
await check("report: a log with a full cell and no \"-light\" twin, or the other way round, is left out, per direction; --smoke takes it (C16)", () => {
  const why = (cells, loose = false) => leaveOut(wideLog(cells), loose);
  assert.deepEqual(why([FLAT, FULL, LIGHT, SLAB]), []);
  assert.deepEqual(why([FLAT, FULL, SLAB]), DIRS.map((d) => "S64-4K-full " + d + " without S64-4K-full-light: the two are published together"));
  assert.deepEqual(why([FLAT, LIGHT]), DIRS.map((d) => "S64-4K-full-light " + d + " without S64-4K-full: the two are published together"));
  assert.deepEqual(why([FLAT, FULL], true), []); assert.deepEqual(why([LIGHT], true), []);
  const log = wideLog([FULL, LIGHT]), gone = (x) => !(x.cell === LIGHT.id && x.dir === "wm");
  log.prov.plan = log.prov.plan.filter(gone); log.runs = log.runs.filter(gone);
  assert.deepEqual(leaveOut(log, false), ["S64-4K-full wm without S64-4K-full-light: the two are published together"]);
  assert.match(markdown(analyse([log])), /No table[^]*S64-4K-full wm without S64-4K-full-light/);
});
await check("report: a small ratio is not printed as 0.00 (review 8)", () => {
  const md = markdown(analyse(three({ rate: { "pm-clone": 0.0042 } }, { rate: { "pm-clone": 0.0042 } }, { rate: { "pm-clone": 0.0042 } })));
  assert.match(md, /\| 0\.0042 \.\. 0\.0042 \| mailbox ahead \|/); assert.doesNotMatch(md, /\| 0\.00 /);
});
await check("report: what the numbers cannot say stands beside the tables (C14)", () => {
  const md = markdown(analyse(three()));
  for (const x of [/That favours postMessage/, /keeps trying again on FULL/, /only valid inside the callback/, /In the "-light" cells 15 of 16 words [^\n]*not checked/, /can depend on how much of a record the consumer reads[^\n]*never one alone/, /Writing the payload, and in the "-full" cells reading it, is a large part/,
    /pm-clone-window's producer polls for acknowledgements; its user would wake on them\. In Firefox this understates the arm\./, /Long frames of bounded arms include the harness's retry loop\./, /runs dry/, /pulled towards 1/]) assert.match(md, x);
});
await check("report: FR, the idle row: CPU per record due, in no ratio, and it decides nothing (C11)", () => {
  const edit = (r) => { if (r.arm === "idle") { r.sent = r.delivered = r.refused = r.backlog = 0; r.rate = null; r.cpu.processUs = 4e4; } };
  const a = analyse(three({ cell: FR, rate: { idle: 1 }, edit }, { cell: FR, rate: { idle: 1 }, edit }, { cell: FR, rate: { idle: 1 }, edit })), md = markdown(a);
  const v = metric(a, "cpuProcess").arms.idle;
  assert.equal(metric(a, "cpuProcess").noResult, ""); assert.equal(v.text, "40.0 ns .. 40.0 ns"); assert.equal(v.ratios, null); assert.equal(v.reading, "");
  assert.match(md, /\| idle \| 40\.0 ns \.\. 40\.0 ns \| none: it sends nothing; per record due \|/); assert.doesNotMatch(md, /NaN|Infinity/);
});
await check("report: FR, an arm under 95% of the records due has no CPU ratio", () => {
  const behind = (arm, share) => ({ cell: FR, edit: (r) => { if (r.arm === arm && r.round === 0) { r.onTime = [1e6 * share - 100, 1e6 * share]; } } });
  const a = analyse(three(behind("pm-clone", 0.94), { cell: FR }, { cell: FR })), v = metric(a, "cpuProcess").arms["pm-clone"];
  assert.equal(v.ratios, null); assert.match(v.note, /^did not keep up \(94%/); assert.equal(a.groups[0].cells[0].primary, "cpuProcess");
  assert.match(markdown(a), /none: did not keep up \(94%/);
  assert.notEqual(metric(analyse(three(behind("pm-clone", 0.96), { cell: FR }, { cell: FR })), "cpuProcess").arms["pm-clone"].ratios, null);
  assert.match(metric(analyse([handLog(behind("mb-shared-aa", 0.9))]), "cpuProcess").noResult, /A\/A copy did not keep up/);
});
await check("report: FR, all delivered but late is not \"kept up\"; what the stamps cannot tell is neither (C10)", () => {
  const read = (onTime) => metric(analyse(three({ cell: FR, edit: (r) => { if (r.arm === "pm-clone" && r.round === 1) r.onTime = onTime; } }, { cell: FR }, { cell: FR })), "cpuProcess").arms["pm-clone"];
  assert.match(read([600000, 600255]).note, /^did not keep up \(60%/);                  // delivered = sent = due all the same
  assert.match(read([949999, 949999]).note, /^did not keep up \(94\.9%/); assert.equal(read([950000, 950255]).note, "");
  const open = read([949800, 950055]);                                                   // 95% is inside the grain
  assert.match(open.note, /^may or may not have kept up \(94\.9% to 95%/); assert.equal(open.ratios, null);
  assert.match(read(undefined).note, /^may or may not/);
});
await check("report: bytes under 0.5 MB per run read \"below what the counter can see\", never 0", () => {
  const a = analyse(three()), m = metric(a, "alloc-consumer");
  assert.equal(m.noResult, ""); assert.equal(m.arms["mb-shared"].text, "below what the counter can see");
  assert.equal(m.arms["pm-clone"].text, "200.0 B .. 200.0 B"); assert.equal(m.arms["pm-clone"].ratios, null);
});
await check("report: only records/s and whole-process CPU carry a ratio, a reading and rules 2 and 3 (C3)", () => {
  const edit = (r) => {                   // the A/A copy far away, the slow control no slower, in everything else
    r.cpu.producerUs = r.cpu.consumerUs = 4e4;
    if (r.arm === "mb-shared-aa") { r.cpu.producerUs = 9e4; r.gc.consumer.minor = 3; r.alloc.consumer = 1e7; r.refused = 99; r.backlog = 9; r.mem.growth = 1 << 24; }
  };
  const a = analyse(three({ edit }, { edit }, { edit })), md = markdown(a), metrics = a.groups[0].cells[0].metrics;
  assert.deepEqual(metrics.filter((m) => m.ratio).map((m) => m.key), ["rate", "cpuProcess"]);
  for (const m of metrics) {
    assert.equal(m.noResult, "", m.key);
    for (const x of Object.keys(m.arms)) {
      assert.ok(m.arms[x].text, m.key + " " + x);
      if (!m.ratio) { assert.equal(m.arms[x].ratios, null); assert.equal(m.arms[x].reading, ""); }
    }
  }
  assert.match(md, /\| Metric, no ratio \| mb-shared \| mb-shared-aa \(A\/A copy\) \| pm-clone \|/);
  assert.match(md, /\| CPU per record, producer thread \| 40\.0 ns \.\. 40\.0 ns \| 90\.0 ns \.\. 90\.0 ns \| 40\.0 ns \.\. 40\.0 ns \|/);
  assert.doesNotMatch(md, /\(x |no result/);
});
await check("report: FR publishes kept up or not, never a ratio of records/s (C4)", () => {
  const rate = { "mb-shared-aa": 1.3, "mb-shared-slow": 1, "pm-clone": 0.8 };     // would be no result in any other cell
  const edit = (r) => { if (r.arm === "pm-clone" && r.round === 1) r.onTime = [949700, 949900]; };
  const a = analyse(three({ cell: FR, rate }, { cell: FR, rate, edit }, { cell: FR, rate })), m = metric(a, "rate"), md = markdown(a);
  assert.equal(m.noResult, ""); assert.equal(m.ratio, false); assert.equal(m.aa, null); assert.equal(m.slow, null);
  for (const x of Object.keys(m.arms)) assert.equal(m.arms[x].ratios, null);
  assert.equal(m.arms["mb-shared"].reading, "kept up"); assert.equal(m.arms["pm-clone"].reading, "did not keep up (94.9% of the records due were there in time)");
  assert.match(md, /\*\*records\/s\*\* -- A\/A copy kept up, slow control kept up/); assert.match(md, /\| Arm \| records\/s \| At the offered rate \|/);
  assert.match(md, /\| pm-clone \| [^|]+ \| did not keep up \(94\.9%/);
  assert.equal(metric(a, "cpuProcess").ratio, true); assert.notEqual(metric(a, "cpuProcess").arms["mb-shared-slow"].ratios, null);
});
await check("report: the longest pause of the producer is a plain range on Node and in browsers, not in FR, and decides nothing (C21)", () => {
  const edit = (r) => { if (r.arm === "pm-clone") r.pauseMs = 240; }, frames = (r) => { edit(r); r.frames = { count: 0, longest: 9 }; };
  const page = { prov: { host: { kind: "browser", name: "Chromium", version: "1" } }, controls: PAGE_CONTROLS, edit: frames };
  for (const spec of [{ edit }, page]) {
    const a = analyse([handLog(spec)]), m = metric(a, "pause"), md = markdown(a);
    assert.equal(m.arms["pm-clone"].text, "240.0 ms .. 240.0 ms"); assert.equal(m.arms["pm-clone"].ratios, null); assert.equal(m.arms["pm-clone"].reading, ""); assert.equal(m.ratio, false);
    assert.equal(metric(a, "rate").arms["pm-clone"].reading, "mailbox ahead");
    assert.match(md, /\| longest pause of the producer, worst round \| 3\.0 ms \.\. 3\.0 ms \| 3\.0 ms \.\. 3\.0 ms \| 240\.0 ms \.\. 240\.0 ms \|/);
    const b = analyse([handLog({ ...spec, cell: FR })]);
    assert.equal(metric(b, "pause"), undefined); assert.doesNotMatch(markdown(b), /\| longest pause/);
  }
  const pause = (ms) => (r) => { r.pauseMs = ms !== 2 && r.arm === "mb-shared" && r.round === 1 ? ms : 2; };      // one round of one run
  const c = analyse(three({ edit: pause(2) }, { edit: pause(200) }, { edit: pause(2) })), v = metric(c, "pause").arms;
  assert.equal(v["mb-shared"].text, "2.0 ms .. 200.0 ms"); assert.equal(v["mb-shared-aa"].text, "2.0 ms .. 2.0 ms");
  assert.match(markdown(c), /\| longest pause of the producer, worst round \| 2\.0 ms \.\. 200\.0 ms \|/); assert.match(markdown(c), /For an unbounded arm it includes the time after its cap\./);
  const pad = handLog({ cell: SLAB, rate: { "mb-shared-pad": 1.2 }, edit: (r) => { if (r.arm === "mb-shared-pad") r.pauseMs = 240; } });      // "for every arm": two have no column
  assert.match(markdown(analyse([pad])), /worst round, arms without a column: mb-shared-slow 3\.0 ms \.\. 3\.0 ms, mb-shared-pad 240\.0 ms \.\. 240\.0 ms\n/);
  for (const none of [null, undefined]) assert.equal(metric(analyse([handLog({ edit: (r) => { r.pauseMs = none; } })]), "pause").arms["mb-shared"].text, "not known .. not known");
});
await check("report: P4 needs 1.15 in every run and A/A inside 0.95 to 1.05", () => {
  const p4 = (...specs) => analyse(specs.map((rate) => handLog({ cell: SLAB, rate }))).groups[0].cells[0].p4.verdict;
  const pad = (x, aa = 1) => ({ "mb-shared-pad": x, "mb-shared-aa": aa });
  assert.equal(p4(pad(1.2), pad(1.15), pad(1.3)), "matters"); assert.equal(p4(pad(1.2), pad(1.14), pad(1.3)), "does not matter");
  assert.match(p4(pad(1.2), pad(1.2, 1.07), pad(1.3)), /^no result \(A\/A 1\.07 in run 2, outside 0\.95/);
  assert.match(p4(pad(1.2), pad(1.2, 1.2), pad(1.3)), /^no result \(A\/A 1\.2 in run 2\)/);
  const line = /"-light" cells have no row here: mb-shared-pad does not run in them/;
  assert.match(markdown(analyse([handLog({ cell: SLAB, rate: pad(1.2) })])), line); assert.doesNotMatch(markdown(analyse([handLog({ cell: SLAB })])), line);
});

await check("report: a log of another harness: the reading names the arm, who is not in the plan has a row, a row of another package voids the run", () => {
  const lib = { npm: "toy", version: "1.2.3", sha256: "ab".repeat(32), arms: ["toy", "toy-slower"] }, set = (r) => { if (lib.arms.includes(r.arm)) r.libSha = lib.sha256; };
  const of = (edit = set, more = {}) => handLog({ rate: { toy: 2, "toy-slower": 0.5, "pm-batch": 2 }, edit, prov: { libs: { toy: lib }, notItsJob: { caller: "it makes calls" } }, ...more });
  const a = analyse([of(), of(), of()]), rate = metric(a, "rate").arms, md = markdown(a);
  assert.deepEqual(["toy", "toy-slower", "pm-batch", "pm-clone"].map((x) => rate[x].reading), ["toy ahead", "mailbox ahead", "postMessage ahead", "mailbox ahead"]);
  assert.match(md, /Packages: toy 1\.2\.3 \(abababab; toy, toy-slower\)\./); assert.equal(md.split("| caller | not its job (it makes calls) |  |  |\n").length, 3);      // records/s and CPU
  assert.match(markdown(analyse([of(set, { cell: FR })])), /\| caller \| not its job \(it makes calls\) \|  \|\n/);
  const why = (sha, arm) => leaveOut(of((r) => { set(r); if (r.arm === arm && r.round === 1) r.libSha = sha; }), true).join();
  assert.equal(why(lib.sha256, "toy"), ""); assert.match(why("cd".repeat(32), "toy"), /^void: 1 rows ran on another package than the first line names \(toy: cdcdcdcd\)$/);
  assert.match(why(undefined, "toy"), /^void: 1 rows/); assert.match(why(lib.sha256, "pm-clone"), /^void: 1 rows/);
  assert.doesNotMatch(markdown(analyse(three())), /Packages|not its job/);
});

// --- the files, the order --------------------------------------------------------------------------------
await check("files: ASCII only; what a browser loads imports nothing from node:", () => {
  for (const f of harnessSha().files) {
    const text = readFileSync(join(HERE, f), "utf8");
    assert.ok(!/[^\x00-\x7f]/.test(text), f + " is not ASCII");
    if (f.startsWith("arms") || f === "side.mjs" || f === "cells.mjs" || f === "controls.mjs" || f === "browser-side.mjs" || f === "page.html") {
      assert.ok(!/from "(?!\.)|import\("(?!\.)|\bprocess\.|\bsetImmediate\(/.test(text), f + " needs Node");
    }
  }
});
await check("order: rotated by one per round, every second round reversed", () => {
  assert.deepEqual(orderOf(["a", "b", "c"], 0), ["a", "b", "c"]); assert.deepEqual(orderOf(["a", "b", "c"], 1), ["a", "c", "b"]);
  assert.deepEqual(orderOf(["a", "b", "c"], 2), ["c", "a", "b"]);
});

// --- 7. the arms and the shared body, without a thread ---------------------------------------------------
await check("every word of a record is written, in every cell; a refused one is not written twice (C9)", async () => {
  for (const cell of CELLS) {
    const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)).fill(1);             // the other side has started and finished
    const buf = new (cell.type === "f64" ? Float64Array : Int32Array)(cell.n + 2).fill(-5);
    let id = 0, calls = 0, again = false;
    const push = () => {
      const bad = buf.subarray(1, cell.n + 1).findIndex((x, i) => x !== (again && i === 1 ? -9 : id));
      assert.equal(bad, -1, cell.id + " record " + id + ": word " + bad + " is " + buf[bad + 1]); assert.ok(buf[0] === -5 && buf[cell.n + 1] === -5);
      again = ++calls % 3 === 0;
      if (again) { buf[2] = -9; return false; }            // if the harness writes it again, the mark is gone
      id++;
      return true;
    };
    const env = { ctl, ms: 30, stallMs: 1000, burn: null, slow: 0, now: () => performance.now(), shift: () => 0, turn: setImmediate, meter: { start() {}, async stop() { return null; } } };
    const p = await runProducer(env, cell, { bounded: true, slow: false, producer: () => ({ buf, off: 1, ready: () => true, push, dispose() {} }) });
    assert.ok(p.sent === id && id > 3 && p.refused > 0, cell.id); assert.equal(p.bounded, true); assert.equal(p.ms, 30);
  }
});
await check("a damaged middle word of a full-size record is caught where every word is read; in \"-light\" it is not, and that is declared (C16, C14 d)", async () => {
  const total = 40;
  for (const cell of CELLS) {
    // `word` of record 7 is damaged; -1 = none. A consumer's end without a thread: the records come in one later turn.
    const read = async (word) => {
      const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)).fill(1), buf = new (cell.type === "f64" ? Float64Array : Int32Array)(cell.n);
      ctl[3] = total + 1;                                                                  // SENT, see side.mjs
      const env = { ctl, ms: 30, stallMs: 1000, burn: 0, slow: 0, now: () => performance.now(), shift: () => 0, frame: (fn) => setTimeout(fn, 4), meter: { start() {}, async stop() { return null; } } };
      const consumer = (e, c, onRecord) => {
        setImmediate(() => { for (let id = 0; id < total; id++) { buf.fill(id); if (id === 7 && word >= 0) buf[word] ^= 64; onRecord(buf, 0, cell.n); } });
        return { ready: () => true, dispose() {} };
      };
      const r = await runConsumer(env, cell, { slow: false, consumer });
      assert.equal(r.delivered, total);
      return { kinds: r.reasons.map((x) => x.kind).join(), sum: r.sum };
    };
    const light = cell.id.endsWith("-light"), ids = total * (total - 1) / 2, middle = cell.n / 2 - 1;       // not one of the words "-light" reads
    assert.equal((await read(middle)).kinds, light ? "" : "total", cell.id + ", word " + middle);
    assert.deepEqual(await read(-1), { kinds: "", sum: ids * (light ? cell.n / 16 : cell.n) }, cell.id);
    if (light) assert.equal((await read(cell.n / 2)).kinds, "total", cell.id + ", word " + cell.n / 2);
  }
  assert.equal(CELLS.filter((c) => c.id.endsWith("-light")).length, 4);
});
await check("the producer's go and stamps are on the clock both sides share, and \"in time\" counts from that go", async () => {
  const cell = cellById("FR"), shift = 5000, buf = new Int32Array(cell.n), ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)).fill(1);
  const env = { ctl, ms: 30, stallMs: 1000, burn: null, slow: 0, now: () => performance.now(), shift: () => shift, turn: setImmediate, meter: { start() {}, async stop() { return null; } } };
  const t0 = performance.now(), p = await runProducer(env, cell, { bounded: true, slow: false, producer: () => ({ buf, off: 0, ready: () => true, push: () => true, dispose() {} }) }), t1 = performance.now();
  assert.ok(p.go >= t0 + shift && p.go <= t1 + shift, "go " + p.go + " is not in " + [t0 + shift, t1 + shift]); assert.ok(p.stamps[0] >= p.go && p.stamps.at(-1) <= t1 + shift);
  const at = (late) => summarize(cell, p, { reasons: [], delivered: p.sent, sum: 0, waste: 0, stamps: p.stamps.map((x) => x + late) }).onTime[0] / p.due;
  assert.ok(at(0) >= 0.95, "in time: " + at(0)); assert.equal(at(200), 0);
});
await check("stuck: a bounded flat-out arm whose last stamp is over 50 ms before the end, or over half of a T under 100 ms (C19)", () => {
  // 40 stamps, half a ms apart, the last one `tail` ms before go + T; null = none. The consumer's come 1 ms later.
  const run = (T, tail, more = {}, id = "F1") => {
    const cell = cellById(id), go = 1000, stamps = Float64Array.from({ length: tail === null ? 0 : 40 }, (_, i) => go + T - tail - (39 - i) / 2), sent = tail === null ? cell.grain - 1 : 40 * cell.grain;
    const p = { sent, idle: false, bounded: true, go, ms: T, due: null, refused: 9, turns: 9, stop: "time", sendMs: T, waste: 0, stampsFull: false, stamps, ...more };
    const r = summarize(cell, p, { reasons: [], delivered: p.sent, sum: 0, waste: 0, stamps: stamps.map((x) => x + 1) });
    assert.equal(r.valid, r.reasons.length === 0);
    return [r.reasons.map((x) => x.kind).join(), r.tailMs === null ? null : Number(r.tailMs.toFixed(6))];
  };
  for (const id of ["F1", "S1024-16K-full", "SC"]) for (const [T, most] of [[300, 50], [100, 50], [99, 49.5], [60, 30]]) {
    const over = Number((most + 0.01).toFixed(6)), under = Number((most - 0.01).toFixed(6));
    assert.deepEqual(run(T, under, {}, id), ["", under]); assert.deepEqual(run(T, most, {}, id), ["", most]); assert.deepEqual(run(T, over, {}, id), ["stuck", over]);
  }
  assert.deepEqual(run(300, -0.1), ["", -0.1]);
  for (const T of [300, 60]) {
    assert.deepEqual(run(T, null), ["stuck", T]); assert.deepEqual(run(T, null, { sent: 0 }), ["empty,stuck", T]);
    assert.deepEqual(run(T, T - 1, { bounded: false }), ["", T - 1]);                      // it stopped by its cap
    assert.deepEqual(run(T, T - 1, { due: 1000 }, "FR"), ["", T - 1]);                     // rule 5 judges it
    assert.deepEqual(run(T, null, { idle: true, sent: 0, due: 1000 }, "FR"), ["", T]); assert.deepEqual(run(T, null, { idle: true, sent: 0 }), ["", T]);
    assert.deepEqual(run(T, T - 1, { stampsFull: true }), ["stamps", null]);               // the last stamp is not the last record
  }
  // The end is go + T, not the moment the producer's last turn was over; a number that is not one is "stuck", not valid.
  for (const sendMs of [100, 340]) { assert.deepEqual(run(300, 50, { sendMs }), ["", 50]); assert.deepEqual(run(300, 51, { sendMs }), ["stuck", 51]); }
  for (const more of [{ go: NaN }, { ms: NaN }, { stamps: Float64Array.of(1001, NaN) }]) assert.deepEqual(run(300, 1, more), ["stuck", NaN]);
  const judge = (...kinds) => judgeControl("stick", { valid: kinds.length === 0, reasons: kinds.map((kind) => ({ kind, text: kind })) }).caught;
  assert.equal(judge("stuck"), true); for (const other of [[], ["timeout"], ["short"], ["stuck", "timeout"], ["empty", "stuck"], ["stuck", "stuck"]]) assert.equal(judge(...other), false, other.join());
});
await check("every arm that can refuse says bounded: true, no other does (C19)", async () => {
  const bounded = [];
  for (const name of Object.keys(ARMS)) { const b = (await loadArm(name)).bounded; assert.equal(typeof b, "boolean", name); if (b) bounded.push(name); }
  assert.deepEqual(bounded.sort(), ["idle", "mb-shared", "mb-shared-aa", "mb-shared-pad", "mb-shared-slow", "mb-transfer", "pm-clone-window"]);
});
await check("pauseMs: the longest time without a stamp from go to go + T, wherever it sits; null in FR and when the array was full (C21)", () => {
  const go = 1000, every = (from, to) => Array.from({ length: to - from + 1 }, (_, i) => from + i);          // one stamp per ms, ms after go
  const run = (at, more = {}, id = "F1") => {
    const stamps = Float64Array.from(at, (x) => go + x), cell = cellById(id);
    const p = { sent: 9999, idle: false, bounded: true, go, ms: 300, due: null, refused: 0, turns: 9, stop: "time", sendMs: 300, waste: 0, stampsFull: false, stamps, ...more };
    const r = summarize(cell, p, { reasons: [], delivered: p.sent, sum: 0, waste: 0, stamps: Float64Array.from(every(1, 40), (x) => go + x) });
    return [r.pauseMs, r.reasons.map((x) => x.kind).join()];
  };
  assert.deepEqual(run(every(1, 300)), [1, ""]);
  assert.deepEqual(run(every(100, 300)), [100, ""]);                                         // from go to the first
  assert.deepEqual(run([...every(1, 50), ...every(180, 300)]), [130, ""]);                   // between two
  assert.deepEqual(run(every(1, 260), { sendMs: 340 }), [40, ""]); assert.deepEqual(run(every(1, 220)), [80, "stuck"]);      // from the last to go + T
  assert.deepEqual(run([...every(1, 250), 340]), [50, ""]);                                  // what is after go + T does not count
  assert.deepEqual(run([]), [300, "stuck"]); assert.deepEqual(run(every(1, 20), { bounded: false }), [280, ""]);
  assert.deepEqual(run(every(1, 300), { go: NaN }), [NaN, "stuck"]);
  assert.deepEqual(run(every(1, 220), { due: 9999 }, "FR"), [null, ""]); assert.deepEqual(run(every(1, 220), { stampsFull: true }), [null, "stamps"]);
});
const fakePort = () => { const port = { sent: [], got: null, post(msg, transfer) { port.sent.push({ msg, transfer }); }, onmessage(fn) { port.got = fn; } }; return port; };
await check("pm-batch: 256 records or 16 full ones per message, a length before each slab record, fresh memory, no copy of a full batch (C8)", async () => {
  const arm = await loadArm("pm-batch");
  for (const cell of CELLS) {
    assert.ok(arm.supports(cell), "not in " + cell.id);
    const port = fakePort(), end = arm.producer({ port }, cell), per = cell.n > 64 ? 16 : 256, head = cell.slotWords === 0 ? 0 : 1, built = new Set();
    const send = (from, to) => { for (let id = from; id < to; id++) { built.add(end.buf); end.buf.fill(id, end.off, end.off + cell.n); assert.equal(end.push(cell.n), true); } };
    send(0, 2 * per + 3);
    assert.equal(port.sent.length, 2, cell.id);
    end.flush(); end.flush();
    assert.deepEqual(port.sent.map((x) => x.msg.length), [per, per, 3].map((k) => k * (cell.n + head)), cell.id);
    for (const { msg, transfer } of port.sent) { assert.equal(transfer.length, 1); assert.equal(transfer[0], msg.buffer); assert.equal(msg.byteLength, msg.buffer.byteLength); }
    assert.ok(built.has(port.sent[0].msg) && built.has(port.sent[1].msg) && port.sent[0].msg !== port.sent[1].msg, cell.id + ": a full batch was copied");
    let id = 0;
    const to = fakePort();
    arm.consumer({ port: to }, cell, (view, off, len) => {
      assert.equal(len, cell.n); for (let i = 0; i < len; i++) if (view[off + i] !== id) assert.fail(cell.id + " record " + id + " word " + i);
      id++;
    });
    for (const { msg } of port.sent) to.got(msg);
    assert.equal(id, 2 * per + 3);
  }
});
await check("pm-clone-window: at most 64 under way, refused like a FULL lane, 32 more after each acknowledgement; full-size slab cells only (C9)", async () => {
  const arm = await loadArm("pm-clone-window");
  assert.deepEqual(CELLS.filter((c) => arm.supports(c)).map((c) => c.id), ["S64-4K-full", "S64-16K-full", "S1024-4K-full", "S1024-16K-full"].flatMap((id) => [id, id + "-light"]));
  assert.equal(arm.bounded, true);
  const cell = cellById("S64-4K-full"), port = fakePort(), end = arm.producer({ port }, cell), to = fakePort();
  const fill = () => { let n = 0; while (end.push(cell.n)) n++; assert.equal(end.push(cell.n), false); return n; };
  let seen = 0;
  arm.consumer({ port: to }, cell, () => { seen++; });
  assert.equal(fill(), 64); assert.equal(port.sent.length, 64);
  for (let i = 0; i < 31; i++) to.got(port.sent[i].msg);
  assert.equal(to.sent.length, 0); to.got(port.sent[31].msg); assert.equal(to.sent.length, 1); assert.equal(seen, 32);
  port.got(to.sent[0].msg); assert.equal(fill(), 32);
});

// --- 4. failure paths ------------------------------------------------------------------------------------
const tmp = mkdtempSync(join(tmpdir(), "mailbox-ab-check-"));
const gone = (pid) => { try { process.kill(pid, 0); return false; } catch (e) { return e.code === "ESRCH"; } };
const base = { cell: "F1", dir: "mw", arm: "mb-shared", ms: SMOKE_MS, engine: ENGINE, round: 0 };
async function broken(name, source, opts, want) {
  const script = join(tmp, name + ".mjs");
  writeFileSync(script, source);
  const row = await runChild(base, { script, ...opts });
  assert.equal(row.valid, false); assert.match(row.reasons[0].text, want); assert.equal(row.type, "run"); assert.equal(row.round, 0);
  assert.ok(gone(row.pid), "pid " + row.pid + " is still there");
  return row.reasons[0].text.replace(/\s+/g, " ").slice(0, 70);
}
await check("child crashes", () => broken("crash", "throw new Error('boom');", {}, /ended with code 1: [\s\S]*boom/));
await check("child is killed by a signal", () => broken("signal", "process.kill(process.pid, 'SIGKILL');", {}, /ended with SIGKILL/));
await check("child prints nothing", () => broken("silent", "", {}, /printed no result/));
await check("child prints something else", () => broken("other", "console.log('{}');", {}, /printed something else/));
await check("child hangs: killed by its pid after the silence limit", () => broken("hang", "for (;;);", { silenceMs: 1500 }, /silent for 1500 ms and was killed/));
await check("child hangs after it printed its result: the result counts, the child is gone", async () => {
  const script = join(tmp, "late.mjs");
  writeFileSync(script, "import { writeSync } from 'node:fs'; writeSync(1, JSON.stringify({ valid: true, reasons: [], mark: 7 }) + '\\n'); for (;;);");
  const row = await runChild(base, { script, silenceMs: 5000 });
  assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.equal(row.mark, 7); assert.ok(row.wallMs < 4000); assert.ok(gone(row.pid));
});
await check("engine throws, in either thread", async () => {
  const engine = join(tmp, "engine.mjs");
  writeFileSync(engine, "export function mailbox() { throw new Error('no lane'); }\nmailbox.OK = 0; mailbox.FULL = 1;\n");
  const row = await runChild({ ...base, engine });
  assert.equal(row.valid, false); assert.match(row.reasons[0].text, /crash: no lane/); assert.ok(gone(row.pid));
});
await check("an engine that takes nothing: the run is \"empty\" (and \"stuck\" from go on), and that is a STOP with exit code 1, for a mailbox arm only", async () => {
  const engine = join(tmp, "full.mjs"), rows = [];
  writeFileSync(engine, "export function mailbox() { return { attached: true, push: () => 1, pushSlab: () => 1, watch: () => true, dispose() {} }; }\nmailbox.OK = 0; mailbox.FULL = 1;\n");
  for (const dir of DIRS) {
    const row = await runChild({ ...base, dir, engine });
    assert.deepEqual(row.reasons.map((r) => r.kind), ["empty", "stuck"], JSON.stringify(row.reasons)); assert.equal(row.valid, false); rows.push(row);
  }
  const as = (arm) => handLog({ edit: (r) => { if (r.arm === arm && r.round === 1) { r.valid = false; r.reasons = rows[0].reasons.filter((x) => x.kind === "empty"); } } });
  const log = as("mb-shared"), a = analyse([log]);
  assert.deepEqual(a.engineFindings.map((x) => x.kinds), [["empty"]]);                     // alone, without "stuck" beside it
  assert.equal(a.engineFindings.length, 1); assert.match(markdown(a), /STOP, AN ENGINE FINDING: [^\n]*took none/); assert.equal(analyse([as("pm-clone")]).engineFindings.length, 0);
  const file = join(tmp, "empty.jsonl");
  writeFileSync(file, [log.prov, ...log.controls, ...log.rounds, ...log.runs, log.end].map((l) => JSON.stringify(l)).join("\n") + "\n");
  assert.equal(spawnSync(process.execPath, [join(HERE, "report.mjs"), file], { encoding: "utf8" }).status, 1);
});
await check("another engine than the provenance says", async () => {
  const row = await runChild({ ...base, engineSha: "0".repeat(64) });
  assert.equal(row.valid, false); assert.equal(row.reasons[0].kind, "engine");
});
await check("another registry: its arm runs, with the package it names; another package, or none, is a crash; nothing changes without the option", async () => {
  const at = (f) => pathToFileURL(join(HERE, f)).href, registry = join(tmp, "registry.mjs"), module = join(tmp, "libs.mjs"), sha = "ab".repeat(32);
  writeFileSync(registry, "import { arms } from " + JSON.stringify(at("arms/pm-clone.mjs")) + ";\nconst own = arms['pm-clone'];\nconst seen = (env) => { if (env.libs.toy.dir !== '/toys') throw new Error('no toy'); };\n" +
    "export const ARMS = { toy: 0 };\nexport async function loadArm(name) { return { ...own, name, lib: 'toy', producer: (env, cell) => { seen(env); return own.producer(env, cell); }, consumer: (env, cell, fn) => { seen(env); return own.consumer(env, cell, fn); } }; }\n");
  writeFileSync(module, "export const LIBS = { toy: { entry: 'toy.js', files: { 'toy.js': '" + sha + "' } } };\nexport async function loadLib(dir, name) { return { dir, name }; }\n");
  const cfg = { ...base, arm: "toy", registry: pathToFileURL(registry).href, libs: { module: pathToFileURL(module).href, dir: "/toys" } };
  for (const dir of DIRS) { const row = await runChild({ ...cfg, dir, libSha: sha }); assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.equal(row.libSha, sha); }
  const text = async (more) => { const row = await runChild({ ...cfg, ...more }); assert.equal(row.valid, false); return row.reasons[0].text; };
  assert.match(await text({ libSha: "cd".repeat(32) }), /^crash: another toy was loaded: abababab, expected cdcdcdcd/); assert.match(await text({ libs: undefined }), /^crash: arm toy needs the package toy, and no libs were given/);
  assert.match(await text({ registry: undefined }), /^crash: unknown arm 'toy'/);
});
await check("records stop coming: the run ends by its timeout", async () => {
  for (const dir of DIRS) {
    const row = await runChild({ ...base, dir, control: "stall", stallMs: 500 });
    assert.deepEqual(row.reasons.map((r) => r.kind), ["timeout"], JSON.stringify(row.reasons)); assert.ok(gone(row.pid));
  }
});
await check("a lane that takes nothing after its 20,000th record is \"stuck\" and nothing else, both directions (C19)", async () => {
  let text = "";
  // A transfer lane needs about 40 ms for its first 20,000 records: at T = 60 what is left is no tail over the limit.
  for (const [arm, ms] of [["mb-shared", SMOKE_MS], ["mb-shared", T_MS], ["mb-transfer", T_MS]]) for (const dir of DIRS) {
    const row = await runChild({ ...base, dir, arm, ms, control: "stick" });
    assertStuck(row); assert.ok(gone(row.pid)); text = row.reasons[0].text;
  }
  return text;
});
await check("a lane that stands still from its 20,000th record to 0.8 T is valid with a high rate, and its row shows the pause (C21)", async () => {
  const said = [];
  for (const dir of DIRS) {
    const row = await runChild({ ...base, dir, ms: T_MS, control: "stand-still" });
    assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.ok(row.delivered > 20000 && row.delivered === row.sent);
    assert.ok(row.pauseMs > 0.7 * T_MS && row.pauseMs < 0.9 * T_MS, dir + ": pauseMs " + row.pauseMs);
    said.push(dir + " pause " + row.pauseMs.toFixed(1) + " ms, rate / (delivered / T) " + (row.rate * T_MS / 1000 / row.delivered).toFixed(1));
  }
  return said.join("; ");
});
await check("a consumer thread that is busy for seconds with a backlog is no timeout", async () => {
  const row = await runChild({ ...base, cell: "SC", dir: "wm", arm: "pm-batch", stallMs: 500, burn: 4 * cellById("SC").burn });
  assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.ok(row.wallMs > 5500, "too quick to show it: " + row.wallMs + " ms");
});
await check("SC: an unbounded arm stops at 1,048,576 records and says so; no other cell and no bounded arm has that stop (C5)", async () => {
  assert.deepEqual(CELLS.filter((c) => c.recordCap !== 0).map((c) => [c.id, c.recordCap]), [["SC", 1048576]]);
  for (const dir of DIRS) {
    const row = await runChild({ ...base, cell: "SC", dir, arm: "pm-batch", burn: 0 });
    assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.equal(row.stop, "records"); assert.equal(row.sent, 1048576); assert.equal(row.delivered, 1048576);
    const more = await runChild({ ...base, dir, arm: "pm-batch" });
    assert.equal(more.stop, "time"); assert.ok(more.sent > 1048576, "F1 sent only " + more.sent);
    const lane = await runChild({ ...base, cell: "SC", dir, ms: 120, burn: 0 });
    assert.equal(lane.stop, "time"); assert.ok(lane.sent > 1048576, "mb-shared sent only " + lane.sent);
  }
});
await check("the slow control burns on both threads, once per accepted record; no other arm's producer does (C12)", async () => {
  for (const dir of DIRS) {
    const row = await runChild({ ...base, dir, arm: "mb-shared-slow", slow: 5 });
    assert.equal(row.valid, true, JSON.stringify(row.reasons)); assert.ok(row.refused > 0, "no refusal, so a burn after one would not show");
    assert.equal(row.waste, burnt(5, row.sent)); assert.equal(row.producerWaste, burnt(5, row.sent));
    for (const arm of ["mb-shared", "mb-shared-aa", "pm-clone"]) { const r = await runChild({ ...base, dir, arm, slow: 5 }); assert.equal(r.producerWaste, 0, arm); assert.equal(r.waste, 0, arm); }
  }
  for (const [table, all] of [["node", CELLS], ["chromium", CELLS.filter((c) => c.browser)], ["firefox", CELLS.filter((c) => c.browser)]]) assert.deepEqual(Object.keys(SLOW[table]), all.map((c) => c.id), table);
});
await check("FR: an unbounded arm that delivers everything, but late, did not keep up (C10)", async () => {
  for (const dir of DIRS) {
    const row = await runChild({ ...base, cell: "FR", dir, arm: "pm-batch", burn: 20000 }), good = await runChild({ ...base, cell: "FR", dir, arm: "pm-batch" });
    for (const r of [row, good]) { assert.equal(r.valid, true, JSON.stringify(r.reasons)); assert.equal(r.delivered, r.due); }
    assert.ok(row.onTime[1] < 0.95 * row.due, "in time: " + row.onTime + " of " + row.due); assert.ok(good.onTime[0] >= 0.95 * good.due, "in time: " + good.onTime + " of " + good.due);
  }
});
await check("run.mjs: exit 2 on bad usage and on a Node without the byte counter", () => {
  const run = (args, flags = []) => spawnSync(process.execPath, [...flags, join(HERE, "run.mjs"), ...args], { encoding: "utf8" });
  for (const args of [["--cell", "F1"], ["--cells", "F9"], ["--rounds", "0"], ["--ms"], ["--engine", "Worker.js"], ["x"]]) assert.equal(run(args).status, 2, args.join(" "));
  const old = "data:text/javascript," + encodeURIComponent("import v8 from 'node:v8'; const g = v8.getHeapStatistics; v8.getHeapStatistics = () => { const s = { ...g() }; delete s.total_allocated_bytes; return s; };");
  const r = run(["--smoke"], ["--import", old]);
  assert.equal(r.status, 2); assert.match(r.stderr, /lacks v8\.getHeapStatistics\(\)\.total_allocated_bytes/);
});

// --- 6. the server ---------------------------------------------------------------------------------------
await check("server: the harness files and Worker.js by their exact names, nothing else, no encoded way around it", async () => {
  const out = join(tmp, "served"), lines = [], s = await startServer({ port: 0, out, onLine: (row) => lines.push(row) });
  const host = "127.0.0.1:" + s.port;
  const ask = (path, o = {}) => new Promise((resolve, reject) => {        // node:http sends the path as it is given
    const q = request({ host: "127.0.0.1", port: s.port, path, method: o.method || "GET", headers: { host, ...o.headers }, setHost: false }, (res) => {
      let text = "";
      res.setEncoding("utf8").on("data", (d) => { text += d; }).on("end", () => resolve({ status: res.statusCode, headers: res.headers, text }));
    });
    q.on("error", reject);
    q.end(o.body);
  });
  try {
    assert.equal(s.address, "127.0.0.1");
    const B = "/bench/mailbox-ab/", all = [];
    for (const f of [B + "page.html", B + "page.html?frame", B + "browser-side.mjs?worker", B + "arms/index.mjs", "/Worker.js"]) {
      const r = await ask(f);
      assert.equal(r.status, 200, f); all.push(r);
    }
    assert.equal(all[4].text, readFileSync(ENGINE, "utf8")); assert.match(all[2].headers["content-type"], /^text\/javascript/);
    const bad = ["/", "/package.json", "/README.md", "/worker.js", "/Worker.js/", "/Worker.js%00", "//Worker.js", "/./Worker.js", B, B + "arms", B + "arms/", "/bench/mailbox-ab", "/bench/mailbox-ab.html",
      B + "../../package.json", B + "../../Worker.js", B + "arms/../page.html", B + "%2e%2e/%2e%2e/package.json", B + "..%2f..%2fpackage.json", B + "%2E%2E%2F%2E%2E%2Fpackage.json",
      B + "..%5c..%5cpackage.json", B + "..\\..\\package.json", B + "%252e%252e/%252e%252e/package.json", B + "....//....//package.json", B + "/etc/passwd", B + "%2fetc%2fpasswd", "/etc/passwd",
      "//etc/passwd", "/..%c0%af..%c0%afetc/passwd", B + "page.html%00.mjs", B + "page%2ehtml", "/%62ench/mailbox-ab/page.html", B + "..;/..;/package.json", "/.git/config", "/.handoff/NEXT.md",
      "http://" + host + "/package.json", "http://" + host + B + "../../package.json", "/result?id=x", "*"];
    for (const f of bad) { const r = await ask(f); assert.equal(r.status, 404, f + ": " + r.status); assert.match(r.text, /^not here/); all.push(r); }
    all.push(await ask("/Worker.js", { method: "PUT" }), await ask("/Worker.js", { headers: { host: "evil.example" } }), await ask("/Worker.js", { headers: { host: "localhost:" + s.port } }));
    assert.deepEqual(all.slice(-3).map((r) => r.status), [405, 403, 403]);
    const line = (path, body, headers = {}) => ask(path, { method: "POST", body, headers });
    assert.equal((await line("/result?id=a-1", '{"type":"run"}')).status, 200); assert.equal((await line("/result?id=a-1", '{"type":"end"}', { origin: "http://" + host })).status, 200);
    assert.equal(readFileSync(join(out, "run-a-1.jsonl"), "utf8"), '{"type":"run"}\n{"type":"end"}\n');
    for (const p of ["/result", "/result?id=", "/result?id=../x", "/result?id=%2e%2e%2fx", "/result?id=a/b", "/result?id=a&id=b", "/other?id=a"]) { const r = await line(p, "{}"); assert.equal(r.status, 404, p); all.push(r); }
    for (const origin of ["http://evil.example", "null"]) { const r = await line("/result?id=a-1", "{}", { origin }); assert.equal(r.status, 403); all.push(r); }
    for (const body of ["", "x", "1", "null", "{" + " ".repeat(1 << 20) + "}"]) { const r = await line("/result?id=a-1", body); assert.equal(r.status, 400); all.push(r); }
    assert.equal(lines.length, 2);
    const facts = JSON.parse((await ask("/host")).text);
    assert.equal(facts.engineSha, sha256(ENGINE)); assert.equal(facts.harnessSha, harnessSha().sha); assert.ok(Array.isArray(facts.busy));
    for (const r of all) {
      assert.equal(r.headers["cross-origin-opener-policy"], "same-origin"); assert.equal(r.headers["cross-origin-embedder-policy"], "require-corp");
      assert.equal(r.headers["cache-control"], "no-store"); assert.equal(r.headers["access-control-allow-origin"], undefined);
    }
    return bad.length + " paths refused";
  } finally { await s.close(); }
});
await check("server: another harness gives its own files, headers, page and facts, and only those are used", async () => {
  const s = await startServer({ port: 0, out: join(tmp, "own"), files: (path) => (path === "/a.mjs" ? join(HERE, "cells.mjs") : null), headers: { "X-Own": "1" }, page: "/own.html", facts: () => ({ own: 7 }) });
  try {
    assert.equal(s.url, "http://127.0.0.1:" + s.port + "/own.html");
    const get = (path) => fetch("http://127.0.0.1:" + s.port + path), a = await get("/a.mjs");
    assert.equal(await a.text(), readFileSync(join(HERE, "cells.mjs"), "utf8")); assert.equal(a.headers.get("x-own"), "1"); assert.equal(a.headers.get("cross-origin-opener-policy"), null);
    for (const path of ["/Worker.js", "/bench/mailbox-ab/page.html", "/own.html"]) { const r = await get(path); assert.equal(r.status, 404, path); assert.match(await r.text(), /the page is http:\/\/127\.0\.0\.1:\d+\/own\.html/); }
    const { busy, ...facts } = await (await get("/host")).json(); assert.ok(Array.isArray(busy)); assert.deepEqual(facts, { own: 7, awake: "none", browser: null });
  } finally { await s.close(); }
});
rmSync(tmp, { recursive: true });

// --- 1. the controls -------------------------------------------------------------------------------------
const engineSha = sha256(ENGINE);
const controls = await runControls(DIRS, { ms: SMOKE_MS, engine: ENGINE, engineSha }, (r) => { if (r.type === "control-reference") assert.equal(r.valid, true, JSON.stringify(r.reasons)); });
for (const c of controls) await check("control " + c.control + " " + c.dir + " is caught", () => { assert.equal(c.caught, true, c.reason); return c.reason; });

// --- 3. every arm, every cell, both directions -----------------------------------------------------------
for (const cell of CELLS) {
  await check("delivers: " + cell.id, async () => {
    const names = [];
    for (const name of Object.keys(ARMS)) {
      if (!(await loadArm(name)).supports(cell)) continue;
      names.push(name);
      for (const dir of DIRS) {
        const row = await runChild({ ...base, cell: cell.id, dir, arm: name, engineSha });
        assert.equal(row.valid, true, name + " " + dir + ": " + JSON.stringify(row.reasons));
        if (name === "idle") assert.ok(row.sent === 0 && row.delivered === 0 && row.rate === null && row.due > 0 && row.turns > 3, JSON.stringify(row));
        else assert.ok(row.delivered === row.sent && row.sent > 0 && row.rate > 0, name + " " + dir);
        if (name === "pm-clone-window") assert.ok(row.refused > 0 && row.backlog <= 64 + cell.grain, "backlog " + row.backlog);
        assertRow(row);
        assert.equal(row.engineSha, isMailbox(name) ? engineSha : null);
      }
    }
    assert.equal(names.includes("mb-shared-pad"), cell.slotWords !== 0 && !cell.id.endsWith("-light"), "mb-shared-pad (C16)");
    for (const name of ["pm-batch", ...(cell.load === "paced" ? ["idle"] : [])]) assert.ok(names.includes(name), "no " + name + " here");
    return names.join(", ");
  });
}

finish();
