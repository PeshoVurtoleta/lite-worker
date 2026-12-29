// run.mjs -- `npm run browser`: rows.mjs in headless Chromium and Firefox, on a cross-origin isolated page and on a plain one.
//
// The four pairs of browser and page run side by side, each row in a page of its own; beside the rows go the controls
// (controls.mjs: a spliced engine on which a row must fail, for its own reason). After them come the garbage rows (garbage.mjs), one
// after the other in a Chromium of their own. Correctness and counts of collections only, nothing is timed.
// exit 0: every row ran and held, and every control failed as it should. exit 1: everything else, so also a browser that
// is missing, a page error, a page that is isolated when it should not be (or the reverse), a row that is missing or
// checked nothing, a control that is missing, a hang, a splice whose text is no longer in Worker.js exactly once,
// a trace that sees no garbage where there is some.
// Seen with canvas: an adopted canvas and its control in the worker (loops, listeners, visibility, errors, teardown); a hidden
// tab only as the page says it (document.hidden and a visibilitychange event, set by the row).
// Seen with mpmc(): "auto" on both pages and "transfer" by name, three workers or fewer, watch() and drain() by hand, terminate() and a
// new worker on the same handle, a worker that runs on after terminate() (a rule in Chromium; in Firefox it mostly stops at once, so
// that is a note there and the control for it does not run), tickets on both sides of their wrap.
// Seen by the garbage rows: that push(), pushSlab() and drain() of a mailbox() lane leave no garbage while its positions cross 2^30, where
// a small integer of Chromium ends (Node's ends at 2^31, so no test there can see it). They add about 1 s. They do not see: a lane
// whose ends are on two threads, watch(), a full lane, type "f64", less than about 1.5 bytes a record (a number in one record of eight),
// Firefox (no row: this counts V8's collections in Chromium's trace).
// Not seen here: Safari, a window on a screen, a tab the browser itself hides, what is drawn on a canvas, how fast anything
// is; a mailbox consumer that comes after its producer (so not the switch from messages to shared memory), mailbox ends that
// differ, a mailbox end replaced while the other stays, onFrame, hasNew and the counters, whether a frame is moved or copied,
// what the old one of two consumers reads; two threads that meet inside one push() or one frame copy other than by chance (test/torture.mjs does that);
// with mpmc(): dispose() or a refusal of a worker's end, a throw of onJob, maxReissues, a recovery that fails, a second queue on a handle,
// type "f64", push() codes 3 and 4, a worker lost between two steps of taking a job, a page that is slow to answer, which waiting job an
// end gets, main's count of an end's places after `done` and `back`, a wake that is handed on (test/torture/mq-*.mjs and
// test/mpmc-*.test.js have those that can be made on purpose).
//
//   LW_PLAYWRIGHT  absolute path of another playwright-core index.mjs (its browsers must be installed)
//   LW_ENGINE      another Worker.js, to show on an old build that a row fails there
//   LW_HANG_MS     the limit for one row, default 240000: a guard against a hang, not a budget

import http from "node:http";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { rows } from "./rows.mjs";
import { controls, judge, splice } from "./controls.mjs";
import { garbageRows, measureRow, JS_FLAGS, UNFIXED } from "./garbage.mjs";

// By hand, so that a row that drops out of rows.mjs or garbage.mjs, or a control that drops out of controls.mjs, is seen.
const ROWS = { isolated: 30, plain: 28 }, CONTROLS = { chromium: { isolated: 72, plain: 60 }, firefox: { isolated: 71, plain: 60 } };
const GARBAGE = 5;
const BROWSERS = ["chromium", "firefox"], PAGES = ["isolated", "plain"];
const ISOLATION = { "Cross-Origin-Opener-Policy": "same-origin", "Cross-Origin-Embedder-Policy": "require-corp" };

let failures = 0;
const fail = (what) => { failures++; return "FAIL " + what; };
const here = (item, page) => item.on === "both" || item.on === page;

const hangMs = Number(process.env.LW_HANG_MS || 240000);
const engine = readFileSync(process.env.LW_ENGINE ? resolve(process.env.LW_ENGINE) : new URL("../../Worker.js", import.meta.url), "utf8");
console.log("engine " + createHash("sha256").update(engine).digest("hex").slice(0, 8) + (process.env.LW_ENGINE ? " (LW_ENGINE)" : "") + ", node " + process.version);

if (new Set(rows.map((r) => r.name)).size !== rows.length) console.log(fail("two rows have one name"));

const files = new Map([["/rows.mjs", readFileSync(new URL("rows.mjs", import.meta.url))], ["/engine.js", engine]]);
files.set("/garbage.mjs", readFileSync(new URL("garbage.mjs", import.meta.url)));
controls.forEach((c, i) => {
  const text = splice(engine, c);
  if (text === null) console.log(fail("source drifted: control \"" + c.name + "\" (" + c.row + ") does not find its text exactly once in the engine"));
  else files.set("/control-" + i + ".js", text);
  if (!rows.some((r) => r.name === c.row)) console.log(fail("control \"" + c.name + "\" names no row: " + c.row));
});

const unfixed = splice(engine, UNFIXED);
if (unfixed === null) console.log(fail("source drifted: the garbage rows without a wrap at 2^30 do not find their text exactly once in the engine"));
else files.set("/unfixed.js", unfixed);
if (new Set(garbageRows.map((r) => r.name)).size !== garbageRows.length) console.log(fail("two garbage rows have one name"));

function serve(headers) {
  const server = http.createServer((q, s) => {
    const js = files.get(q.url), known = js !== undefined || q.url === "/";
    s.writeHead(known ? 200 : 404, { ...headers, "Cache-Control": "no-store", "Content-Type": js !== undefined ? "text/javascript" : "text/html" });
    s.end(js !== undefined ? js : known ? "<!doctype html><title>lite-worker</title><body></body>" : "");
  });
  return new Promise((ok, no) => { server.on("error", no); server.listen(0, "127.0.0.1", () => ok(server)); });
}

// One row on one engine, in a page of its own. Returns { problems, notes, hung }.
async function runRow(context, name, url, page, row, file) {
  const p = await context.newPage(), outside = [];
  p.on("pageerror", (e) => outside.push("page error: " + (e && e.message || e)));
  p.on("crash", () => outside.push("the page crashed"));
  let timer = 0;
  const hang = new Promise((r) => { timer = setTimeout(r, hangMs, "hang"); });
  const work = p.goto(url).then(() => p.evaluate(async ([row, at, browser]) => (await import("/rows.mjs")).runRow(row, at, browser), [row.name, file, name]));
  let r;
  try { r = await Promise.race([work, hang]); } catch (e) { r = String(e && e.message || e).split("\n")[0]; }
  clearTimeout(timer);
  if (r === "hang") { work.catch(() => {}); return { problems: [...outside, "no end after " + hangMs + " ms (hang)"], notes: [], hung: true }; }
  await p.close();
  if (typeof r !== "object" || r === null) return { problems: [...outside, "no result: " + r], notes: [] };
  if (r.name !== row.name) outside.push("another row came back: " + r.name);
  if (r.isolated !== (page === "isolated")) outside.push("crossOriginIsolated is " + r.isolated + " on the " + page + " page");
  if (r.checks === 0 && r.problems.length === 0) outside.push("the row checked nothing");
  return { problems: [...outside, ...r.problems], notes: r.notes };
}

// Equal problems on one line, with their number.
function shown(problems) {
  const n = new Map();
  for (const x of problems) n.set(x, (n.get(x) || 0) + 1);
  return [...n].map(([x, times]) => "       " + x + (times > 1 ? " (" + times + " times)" : ""));
}

// One browser, one kind of page. The lines come out together, at the end.
async function lane(browser, name, page, url) {
  const context = await browser.newContext(), lines = [], mine = rows.filter((r) => here(r, page));
  const tests = controls.filter((c) => here(c, page) && (!c.browsers || c.browsers.includes(name)));
  let ran = 0, held = 0;
  const allRows = async () => {
    for (const row of mine) {
      const r = await runRow(context, name, url, page, row, "/engine.js");
      ran++;
      lines.push(r.problems.length ? fail(row.name) : "ok   " + row.name, ...shown(r.problems), ...r.notes.map((x) => "     . " + x));
      if (r.hung) return;                   // what a stuck page leaves behind can stop the next one too
    }
  };
  const allControls = async () => {
    for (const c of tests) {
      const file = "/control-" + controls.indexOf(c) + ".js";
      if (!files.has(file)) continue;       // reported above
      const r = await runRow(context, name, url, page, { name: c.row }, file), wrong = judge(c, r.problems);
      if (wrong) lines.push(fail("control \"" + c.name + "\" (" + c.row + "): " + wrong)); else held++;
      if (r.hung) return;
    }
  };
  await Promise.all([allRows(), allControls()]);
  if (ran !== ROWS[page]) lines.push(fail(ran + " rows ran, " + ROWS[page] + " are due"));
  if (held !== CONTROLS[name][page]) lines.push(fail(held + " controls failed as they should, " + CONTROLS[name][page] + " are due"));
  lines.push("controls: " + held + " of " + tests.length + " failed as they should");
  console.log("\n== " + name + " " + browser.version() + ", " + page + " page\n" + lines.join("\n"));
}

// The rows of garbage.mjs, one after the other in a Chromium that runs nothing else.
async function garbage(browser, url) {
  const lines = [];
  let ran = 0;
  for (const row of garbageRows) {
    if (!files.has(row.file)) continue;     // reported above
    const r = await measureRow(browser, url, row, hangMs);
    ran++;
    lines.push(r.problems.length ? fail(row.name) : "ok   " + row.name, ...shown(r.problems), ...r.notes.map((x) => "     . " + x));
    if (r.hung) break;
  }
  if (ran !== GARBAGE) lines.push(fail(ran + " garbage rows ran, " + GARBAGE + " are due"));
  console.log("\n== chromium " + browser.version() + ", isolated page, garbage past 2^30 records on a mailbox lane\n" + lines.join("\n"));
}

const open = [], servers = {};
try {
  if (!(hangMs > 0)) throw new Error("LW_HANG_MS is not a number of ms: " + process.env.LW_HANG_MS);
  const playwright = await import(process.env.LW_PLAYWRIGHT ? pathToFileURL(resolve(process.env.LW_PLAYWRIGHT)).href : "playwright-core");
  servers.isolated = await serve(ISOLATION); servers.plain = await serve({});
  await Promise.all(BROWSERS.map(async (name) => {
    try {
      const browser = await playwright[name].launch({ headless: true });
      open.push(browser);
      await Promise.all(PAGES.map((page) => lane(browser, name, page, "http://127.0.0.1:" + servers[page].address().port + "/")));
    } catch (e) { console.log("\n" + fail(name + ": " + (e && e.message || e))); }
  }));
  const alone = await playwright.chromium.launch({ headless: true, args: [JS_FLAGS] });
  open.push(alone);
  await garbage(alone, "http://127.0.0.1:" + servers.isolated.address().port + "/");
} catch (e) {
  console.log(fail(String(e && e.message || e)));
} finally {
  // A browser with a stuck page may not close by itself: exit() below ends it.
  await Promise.race([Promise.all(open.map((b) => b.close().catch(() => {}))), new Promise((r) => setTimeout(r, 15000))]);
  for (const s of Object.values(servers)) { s.closeAllConnections(); s.close(); }
}
console.log("\n" + (failures ? "FAILED: " + failures : "PASSED: every row held, every control failed as it should"));
process.exit(failures ? 1 : 0);
