// Checks of scenario 2 and of the page of scenarios 2 to 5.
//   node bench/compare/checks/calls.mjs --engine <abs> --libs <abs> [--playwright <abs> [--browser chromium|firefox]]
// Without --playwright no browser is started, and the last line says so.
//   1 the line counter, the snippets, the judge of the control      2 scenes.mjs with a scenario made for this check: what throws, hangs, is hidden
//   3 scenario 2: a smoke run, a reply that is wrong, missing or an error, a package or an engine that is another one      4 the query
import assert from "node:assert/strict";
import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { orderOf } from "../../mailbox-ab/cells.mjs";
import { sha256 } from "../../mailbox-ab/run.mjs";
import { runBrowser } from "../browsers.mjs";
import { ARMS, BURN, EVERY_MS, countLines, linesOf, scenes, summary } from "../calls.mjs";
import { LIBS } from "../libs.mjs";
import { harnessSha } from "../run.mjs";

const arg = (name, must) => { const i = process.argv.indexOf("--" + name); if (i < 0 || !process.argv[i + 1]) { if (!must) return null; process.stderr.write("--" + name + " <abs path> is missing\n"); process.exit(2); } return process.argv[i + 1]; };
const ENGINE = arg("engine", true), DIR = arg("libs", true), PLAYWRIGHT = arg("playwright"), BROWSER = arg("browser");
const C = fileURLToPath(new URL("../", import.meta.url)), tmp = mkdtempSync(join(tmpdir(), "compare-calls-"));
let failed = 0;
async function check(name, fn) {
  try { const said = await fn(); process.stdout.write("ok    " + name + (said ? " -- " + said : "") + "\n"); }
  catch (e) { failed++; process.stdout.write("FAIL  " + name + " -- " + e.message + "\n"); }
}
const textsOf = (row) => row.reasons.map((r) => r.text);
const snippet = async (path) => readFileSync(join(C, "snippets", path), "utf8");

// --- 1. without a browser --------------------------------------------------------------------------------
await check("the line counter: blank lines and comments are none, a comment sign in a string is code", () => {
  const cases = [
    ["", 0], ["\n\n  \n", 0], ["a();", 1], ["a();\n", 1], ["// a\n  // b\na(); // c\n", 1], ["/* a\n b\n*/\na();\n", 1], ["/* a */ b();\n", 1], ["a(); /* b\n c */ d();\n", 2], ["/* a\n\n*/ // b\n", 0],
    ["const u = \"https://x\"; /* a\n*/\n", 1], ["f('//');\nf(\"/*\");\ng();\n", 3], ["const s = \"a\\\" // b\"; // c\n/* d */\n", 1], ["const t = `// a\n\n/* b`;\nc();\n", 3], ["}\n", 1], ["a = b / c; // d\n/**/\n", 1]
  ];
  for (const [text, want] of cases) assert.equal(countLines(text), want, JSON.stringify(text));
  const file = "// README: \"a\"\nimport { a } from \"/a.js\"; // b\n\n/* c\n   d(); */\nconst url = \"http://x/*y*/\";\n  \nexport function f() {\n  return a(url); /* e */\n}\n";
  assert.equal(countLines(file), 5);
  return cases.length + 1 + " texts";
});
await check("the snippets: one folder per arm and control, nothing else in them; the counter agrees with a plain count", async () => {
  assert.deepEqual(readdirSync(join(C, "snippets")).sort(), [...ARMS.filter((a) => a !== "lw-call-aa"), "lw-call-wrong"].sort());
  const said = [];
  for (const arm of ARMS) {
    const folder = arm === "lw-call-aa" ? "lw-call" : arm, files = readdirSync(join(C, "snippets", folder)).sort(), plain = {};
    assert.ok(files.join() === "page.mjs" || files.join() === "page.mjs,worker.mjs", folder + ": " + files);
    for (const f of files) {
      const text = await snippet(folder + "/" + f);
      plain[f] = text.split("\n").filter((l) => l.trim() !== "" && !l.trim().startsWith("//")).length;                // comments here have lines of their own
      assert.doesNotMatch(text, /performance|compareHost|snippets|setTimeout|cfg\b/, folder + "/" + f + " has harness code");
    }
    const lines = await linesOf(arm, snippet), main = plain["page.mjs"], worker = plain["worker.mjs"] || 0;
    assert.deepEqual(lines, { main, worker, total: main + worker }, arm);
    said.push(arm + " " + lines.total);
  }
  assert.equal((await linesOf("comlink", snippet)).worker, 3);                             // import, the handler, expose: a handler of one expression is one line, as in lw-call
  return said.join(", ");
});
await check("the summary of a run: the middle of what came after the warm-up, the 95th percentile and not the maximum", () => {
  const up = Array.from({ length: 20 }, (_, i) => i + 1);
  for (const [times, warmup, want] of [
    [[5, 1, 3], 0, { median: 3, p95: 5, samples: 3 }], [[10, 1, 2, 9], 0, { median: 5.5, p95: 10, samples: 4 }], [[7], 0, { median: 7, p95: 7, samples: 1 }],                    // 9 and 10: by number, not as text
    [[...up.slice(0, 19).reverse(), 1000], 0, { median: 10.5, p95: 19, samples: 20 }],                                                                                         // one outlier in 20 is above the 95th
    [[900, 800, 700, ...up, 21], 3, { median: 11, p95: 20, samples: 21 }], [[0, 0, 0, 0, 4, 6], 4, { median: 5, p95: 6, samples: 2 }]                                           // a slow and a fast warm-up
  ]) { const given = [...times]; assert.deepEqual(summary(Float64Array.from(times), warmup), want); assert.deepEqual(summary(times, warmup), want); assert.deepEqual(times, given); }
});
await check("the control: caught for the wrong reply of its own call, for nothing else", () => {
  const judge = (valid, text) => scenes[2].judge({}, null, [{ valid: true, reasons: [] }, { valid, reasons: text ? [{ text }] : [] }]).caught;
  assert.equal(judge(false, "call 55 of 60: wrong reply 12, expected 11"), true);
  for (const text of ["call 54 of 60: wrong reply 12, expected 11", "call 55 of 60: wrong reply undefined, expected 11", "call 55 of 60: wrong reply 10, expected 11", "call 55 of 60: no reply after 8000 ms", "no result after 60000 ms", "refused: x", "call 55 of 60: wrong reply 12, expected 11; the tab was hidden"])
    assert.equal(judge(false, text), false, text);
  assert.equal(judge(true, ""), false);
});

// --- 2. the page, with a scenario of its own -------------------------------------------------------------
// Served in the place of calls.mjs. Every run starts a worker and says at its end, to the page, that its cleanup ran.
const STUB = `
const forever = () => new Promise(() => {});
export const scenes = { 2: {
  options: ["mine"],
  plan(o) {
    const r = (arm, control) => ({ scenario: 2, arm, way: arm === "good" ? "a" : null, rep: 0, ...(control ? { control } : {}) });
    const arms = ["good", "throws", "hangs", "rejects", "rejects and hangs", "errs", "nothing", "bad cleanup", "hung cleanup", "hidden", "last"];
    return { runs: arms.map((a) => r(a)), controls: [r("good", "at-once"), r("good", "later"), r("good", "never"), r("throws", "broken-judge"), r("hidden", "hidden")], settings: { ...o, query: String(o.query) } };
  },
  timeoutMs: (cfg) => cfg.arm === "hangs" ? 1500 : 20000,
  judge(cfg, result, rows) {
    const own = rows[rows.length - 1];
    if (own.control !== cfg.control) return { caught: false, reason: "the last row is another one" };
    if (cfg.control === "at-once") return { caught: result.arm === "good", reason: "rows " + rows.length };
    if (cfg.control === "never") return null;
    if (cfg.control === "broken-judge") return { caught: result.arm === "x", reason: "" };
    if (cfg.control === "hidden") return { caught: true, reason: "must not be asked" };
    const last = rows.find((r) => r.arm === "last");
    return last ? { caught: true, reason: "rows " + rows.length } : null;
  },
  async frame(cfg, env) {
    const page = window.parent, worker = new Worker(URL.createObjectURL(new Blob(["onmessage = (e) => postMessage(e.data)"])));
    const cleaned = page.cleaned = page.cleaned || [];
    env.onCleanup(() => { worker.terminate(); cleaned.push(cfg.arm); });
    env.onCleanup(() => { cleaned.push("first " + cfg.arm); });
    await new Promise((resolve) => { worker.onmessage = resolve; worker.postMessage(1); });
    env.progress("hello");
    const result = { arm: cfg.arm, cleaned: cleaned.slice(), iframes: page.document.querySelectorAll("iframe").length, now: page.document.getElementById("now").textContent, env: { ...env, onCleanup: 0 } };
    if (cfg.arm === "throws") throw new Error("thrown by the frame");
    if (cfg.arm === "hangs") await forever();
    if (cfg.arm.startsWith("rejects")) Promise.reject(new Error("nobody took this"));
    if (cfg.arm === "rejects and hangs") await forever();
    if (cfg.arm === "errs") { setTimeout(() => { throw new Error("from a timer"); }, 20); await forever(); }
    if (cfg.arm === "nothing") return undefined;
    if (cfg.arm === "bad cleanup") env.onCleanup(() => { throw new Error("cannot end it"); });
    if (cfg.arm === "hung cleanup") env.onCleanup(forever);
    if (cfg.arm === "hidden") {
      Object.defineProperty(page.document, "hidden", { configurable: true, get: () => true });
      page.document.dispatchEvent(new Event("visibilitychange"));
      delete page.document.hidden;
    }
    return result;
  }
} };`;
const BAD = {                             // arm -> the reasons of its row, as a whole
  "throws": ["thrown by the frame"], "hangs": ["no result after 1500 ms"], "rejects": ["unhandled rejection: nobody took this"], "rejects and hangs": ["unhandled rejection: nobody took this"],
  "errs": ["from a timer"], "nothing": ["the scenario gave no result"], "bad cleanup": ["cleanup: cannot end it"], "hidden": ["the tab was hidden"]
};

async function inBrowser(browser) {
  const go = async (query, more = {}) => {
    const said = [], rows = [];
    const r = await runBrowser({ playwright: PLAYWRIGHT, browser, engine: ENGINE, libs: DIR, out: mkdtempSync(join(tmp, "out-")), query: { s: "2", ...query }, say: (t) => said.push(t), ...more, onRow: (row) => rows.push(row) });
    assert.deepEqual(r.left, { workers: 0, iframes: 0 }, said.join("\n"));
    return { ...r, rows, runs: rows.filter((x) => x.type === "run"), controls: rows.filter((x) => x.type === "control"), said: said.join("\n") };
  };
  // Other text for files of this folder: { "calls.mjs": text }
  const serve = (files) => async (page) => {
    for (const [file, body] of Object.entries(files)) await page.context().route("**" + (file.startsWith("/") ? file : "/compare/" + file), (route) => route.fulfill({ status: body === null ? 404 : 200, contentType: "text/javascript", body: body || "", headers: { "Cross-Origin-Resource-Policy": "same-origin" } }));
  };

  await check(browser + ": a run that throws, hangs, rejects, errs or is hidden is invalid for its own reason, the next one goes on, nothing is left", async () => {
    const r = await go({ mine: "7" }, { setup: serve({ "calls.mjs": STUB }) });
    assert.equal(r.failed, "", r.said);
    assert.deepEqual(r.runs.map((x) => x.arm), ["good", ...Object.keys(BAD).slice(0, 7), "hung cleanup", "hidden", "last"]);
    for (const row of r.runs) {
      if (row.arm === "hung cleanup") assert.match(textsOf(row).join("|"), /^cleanup: not over after 5000 ms/);
      else assert.deepEqual(textsOf(row), BAD[row.arm] || [], row.arm);
      assert.equal(row.valid, row.arm === "good" || row.arm === "last", row.arm); assert.equal(row.result !== null, row.valid, row.arm);
      assert.deepEqual([row.scenario, row.way, row.rep], [2, row.arm === "good" ? "a" : null, 0]);
    }
    const { cleaned, iframes, now, env } = r.runs.at(-1).result;
    assert.equal(iframes, 1); assert.match(now, /^15 \/ 16 {2}last: hello$/);
    const order = ["good", "good", "good", "throws", "hidden", ...r.runs.slice(0, -1).map((x) => x.arm)];           // controls first; each run's cleanups, last one first
    assert.deepEqual(cleaned, order.flatMap((a) => ["first " + a, a]));
    assert.ok(env.base.endsWith("/bench/compare/") && env.engine.endsWith("/Worker.js") && env.libs.dir.endsWith("/libs/") && env.libs.module.endsWith("/bench/compare/libs.mjs") && env.isolated === true);
    for (const url of [env.base, env.engine, env.libs.dir, env.libs.module]) assert.match(url, /^http:\/\/127\.0\.0\.1:\d+\//);

    const verdicts = Object.fromEntries(r.controls.map((x) => [x.control, [x.caught, x.reason]]));
    assert.deepEqual(verdicts["at-once"], [true, "rows 1"]); assert.deepEqual(verdicts.later, [true, "rows 16"]); assert.deepEqual(verdicts.never, [false, "no verdict, not even after the last run"]);
    assert.equal(verdicts["broken-judge"][0], false); assert.match(verdicts["broken-judge"][1], /^judge: /); assert.deepEqual(verdicts.hidden, [false, "the tab was hidden"]);
    assert.deepEqual([r.end.invalid, r.end.controlsMissed], [9, 3]);

    const [first] = r.rows, log = readFileSync(r.file, "utf8").trim().split("\n").map((l) => JSON.parse(l));
    assert.deepEqual(log, r.rows); assert.equal(r.rows.at(-1).type, "end");
    assert.deepEqual([first.type, first.version, first.scenario, first.smoke, first.full, first.isolated, first.host.kind, first.host.version], ["provenance", 1, 2, false, false, true, "browser", r.version]);
    assert.equal(first.engineSha, sha256(ENGINE)); assert.equal(first.harnessSha, harnessSha().sha); assert.ok(first.harnessFiles.includes("compare/snippets/comlink/worker.mjs"));
    assert.deepEqual([first.plan.controls.length, first.plan.runs.length], [5, 11]); assert.deepEqual(first.settings, { smoke: false, arms: null, reps: null, isolated: true, query: "mine=7&auto=1" });
    for (const [name, lib] of Object.entries(LIBS)) assert.deepEqual([first.libs[name].version, first.libs[name].sha256], [lib.version, lib.files[lib.entry]]);
    return r.runs.length + " runs, " + r.controls.length + " controls";
  });

  // --- 3. scenario 2 ---
  await check(browser + ": scenario 2, a smoke run of 2 rounds: every run valid, in the order of the plan, the control caught", async () => {
    const r = await go({ smoke: "1", reps: "2" });
    assert.equal(r.failed, "", r.said); assert.doesNotMatch(r.said, /page error/); assert.deepEqual([r.end.invalid, r.end.controlsMissed], [0, 0], r.said);
    assert.deepEqual(r.runs.map((x) => x.rep + " " + x.arm), [0, 1].flatMap((rep) => orderOf(ARMS, rep).map((a) => rep + " " + a)));
    assert.equal(r.controls.length, 1); assert.deepEqual([r.controls[0].control, r.controls[0].caught, r.controls[0].valid], ["wrong-answer", true, false]); assert.match(r.controls[0].reason, /^call 55 of 60: wrong reply /);
    for (const row of r.runs) {
      const { median, p95, samples, lines, setupMs } = row.result;
      assert.ok(row.wallMs >= 59 * EVERY_MS, row.arm + ": 60 calls in " + row.wallMs + " ms");
      assert.equal(samples, 50); assert.ok(median > 0 && p95 >= median && setupMs > 0, row.arm); assert.deepEqual(lines, await linesOf(row.arm, snippet), row.arm);
    }
    const { calls, warmup, everyMs, burn, burnByHand } = r.rows[0].settings;
    assert.deepEqual([calls, warmup, everyMs, burn, burnByHand], [60, 10, 5, BURN, false]); assert.ok(r.rows[0].plan.runs.every((x) => x.burn === BURN));
    assert.equal((await go({ smoke: "1", arms: "sab-call" })).end.invalid, 0);               // last of all: its worker waits in Atomics.wait(), and go() wants it gone
    return r.runs.length + " runs";
  });
  // The burn here is far above the table's, so the noise of a busy host does not cross the line from either side. How near the real burn is to 1.25 is the report's business.
  await check(browser + ": a handler that burns much reads much slower, the A/A copy does not", async () => {
    const r = await go({ smoke: "1", reps: "3", slow: "400000", arms: "lw-call,lw-call-aa,lw-call-slow" }), best = {};
    assert.deepEqual([r.failed, r.end.invalid], ["", 0], r.said);
    for (const { arm, result } of r.runs) best[arm] = Math.min(best[arm] || Infinity, result.median);
    const aa = best["lw-call-aa"] / best["lw-call"], slow = best["lw-call-slow"] / best["lw-call"];
    assert.ok(aa < 4 && aa > 0.25, "A/A " + aa.toFixed(2)); assert.ok(slow > 4, "slow " + slow.toFixed(2));
    assert.equal(r.rows[0].settings.burnByHand, true); assert.equal(r.rows[0].full, false);
  });
  await check(browser + ": a wrong, a missing and a failed reply, and a worker that does not load: invalid, named, the other arms are not", async () => {
    const page = (body) => "export const worker = { terminate() {} }; let n = 0; export const sum = async (a, b, c, d) => { n++; " + body + " return a + b + c + d; };";
    const r = await go({ smoke: "1", arms: "lw-call,lw-call-slow,comlink,pm-call,sab-call" }, {
      setup: serve({
        "snippets/lw-call-slow/page.mjs": page("if (n === 3) return String(a + b + c + d);"), "snippets/comlink/page.mjs": page("if (n === 12) throw new Error('the library says no');"),
        "snippets/pm-call/page.mjs": page("if (n === 20) await new Promise(() => {});"), "snippets/sab-call/page.mjs": "export const worker = new Worker('/not-here.mjs', { type: 'module' }); export const sum = () => new Promise(() => {});"
      })
    });
    const told = Object.fromEntries(r.runs.map((x) => [x.arm, textsOf(x)]));
    assert.deepEqual(told["lw-call"], []); assert.equal(told["lw-call-slow"].length, 1); assert.match(told["lw-call-slow"][0], /^call 3 of 60: wrong reply (\d+), expected \1$/);             // "5" is not 5
    assert.deepEqual(told.comlink, ["call 12 of 60: the library says no"]); assert.deepEqual(told["pm-call"], ["call 20 of 60: no reply after 8000 ms"]); assert.match(told["sab-call"].join(), /^the worker failed: /);
    assert.deepEqual([r.end.invalid, r.end.controlsMissed], [4, 0]);
  });
  await check(browser + ": a package with one changed byte: its arm gives no valid row, the others do", async () => {
    const libs = mkdtempSync(join(tmp, "libs-"));
    for (const name of Object.keys(LIBS)) cpSync(join(DIR, name), join(libs, name), { recursive: true });
    for (const name of ["comlink", "sabcom"]) { const f = join(libs, name, LIBS[name].entry), b = readFileSync(f); b[b.length - 2] ^= 1; writeFileSync(f, b); }
    const r = await go({ smoke: "1", arms: "lw-call,comlink,pm-call,sab-call" }, { libs });
    for (const row of r.runs) {
      const lib = { "comlink": "comlink", "sab-call": "sabcom" }[row.arm];
      assert.equal(row.valid, lib === undefined, row.arm);
      if (lib) { assert.ok(textsOf(row)[0].startsWith("refused: " + lib + "/" + LIBS[lib].entry + " is not the file of "), textsOf(row)[0]); assert.notEqual(r.rows[0].libs[lib].sha256, LIBS[lib].files[LIBS[lib].entry]); }
    }
    assert.equal(r.end.invalid, 2);
  });
  await check(browser + ": another engine than the one of the first line: no valid row, and the control is not caught", async () => {
    const r = await go({ smoke: "1", arms: "lw-call,pm-call" }, { setup: serve({ "/Worker.js": readFileSync(ENGINE, "utf8") + "\n" }) });
    for (const row of [...r.runs, ...r.controls]) { assert.equal(row.valid, false); assert.match(textsOf(row)[0], /^another engine was loaded: [0-9a-f]{8}$/); }
    assert.deepEqual([r.end.invalid, r.end.controlsMissed], [2, 1]);
  });

  // --- 4. the query ---
  await check(browser + ": an unknown option, arm or number, a missing file and a page without COOP / COEP are refused", async () => {
    const no = async (query, text, more) => { const r = await go(query, more); assert.match(r.failed, text); assert.equal(r.rows.length, 1); };
    await no({ rounds: "3" }, /^unknown option 'rounds' \(one of smoke, auto, arms, reps, slow\)$/); await no({ smoke: "yes" }, /^smoke can only be 1$/); await no({ reps: "0" }, /^reps must be an integer >= 1$/);
    await no({ arms: "lw-call,rb" }, /^arms: no 'rb' here/); await no({ slow: "1e3" }, /^slow must be /); await no({ frame: "1" }, /^this is the inside of one run/);
    await no({}, /not cross-origin isolated/, { plain: true }); await no({}, /^scenario 2 is not here yet: there is no calls\.mjs$/, { setup: serve({ "calls.mjs": null }) });
    await no({ s: "4" }, /^stream\.mjs has no scenario 4$/, { setup: serve({ "stream.mjs": "export const scenes = {};" }) });
  });
}
if (PLAYWRIGHT !== null) for (const browser of BROWSER === null ? ["chromium", "firefox"] : [BROWSER]) await inBrowser(browser);

rmSync(tmp, { recursive: true });
process.stdout.write((failed === 0 ? "checks/calls.mjs: all passed" : "checks/calls.mjs: " + failed + " FAILED") + (PLAYWRIGHT === null ? " (no browser: --playwright was not given)" : "") + "\n");
process.exit(failed === 0 ? 0 : 1);
