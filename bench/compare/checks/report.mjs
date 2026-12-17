// Checks of report.mjs on small logs written by hand: each rule has a log that breaks it and one that keeps it, and the expected text is fixed here.
//   node bench/compare/checks/report.mjs (no options)
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { LIBS } from "../libs.mjs";
import { analyse, markdown, quote } from "../report.mjs";

const REPORT = fileURLToPath(new URL("../report.mjs", import.meta.url)), AB = fileURLToPath(new URL("../../mailbox-ab/report.mjs", import.meta.url));
const E1 = "a".repeat(64), E2 = "b".repeat(64), H1 = "c".repeat(64), H2 = "d".repeat(64);
let passed = 0, failed = 0, serial = 0;
function check(name, fn) {
  try { fn(); passed++; console.log("ok    " + name); } catch (e) { failed++; console.log("FAIL  " + name + "\n      " + String(e.message).split("\n").join("\n      ")); }
}

// --- logs by hand ----------------------------------------------------------------------------------------
const CTL = { 2: ["wrong-answer"], 3: ["drop-500", "keep-objects"], 4: ["pm-drop", "living", "living-drop"], 5: ["drop-all"] };
const NODE = { kind: "node", name: "Node", version: "v26" }, PAGE = { kind: "browser", name: "Firefox", version: "153.0" };
const bad = (text) => ({ valid: false, reasons: [{ text }], result: null });
// runs: [arm, way, result or bad()]; the rep counts up per arm and way. more: fields of the first line; end: of the last one, null = none; controls: the rows.
function log(s, runs, { more = {}, end = {}, controls = CTL[s], edit = (rows) => rows, name = "log" + (++serial) } = {}) {
  const reps = {}, rows = runs.map(([arm, way, r]) => {
    const k = arm + " " + way, rep = reps[k] = k in reps ? reps[k] + 1 : 0, ok = r.valid !== false;
    return { type: "run", scenario: s, arm, way, rep, valid: ok, reasons: ok ? [] : r.reasons, result: ok ? r : null };
  });
  const ctl = controls.map((c) => ({ type: "control", scenario: s, control: c, arm: "x", way: null, rep: 0, caught: true, reason: "as it must", valid: true, reasons: [], result: {} }));
  const pick = ({ scenario, arm, way, rep, control }) => ({ scenario, arm, way, rep, ...(control ? { control } : {}) });
  const first = {
    type: "provenance", version: 1, scenario: s, id: "id-" + name, date: "2026-12-17T00:00:00.000Z", smoke: false, full: true, isolated: true, host: s === 3 ? NODE : PAGE, machine: { cpu: "M4", os: "Darwin" },
    load: [1.25, 1, 1], busy: [], quiet: "quiet", quietWhy: "why", head: "0123456789", engineSha: E1, harnessSha: H1, settings: {}, plan: { runs: rows.map(pick), controls: ctl.map(pick) }, ...more
  };
  const last = end === null ? [] : [{ type: "end", date: "", invalid: rows.filter((r) => !r.valid).length, controlsMissed: 0, wallMs: 1, busy: [], harnessSha: first.harnessSha, ...end }];
  return { name, text: edit([first, ...ctl, ...rows, ...last]).map((x) => (typeof x === "string" ? x : JSON.stringify(x))).join("\n") + "\n" };
}
const thrice = (make) => [0, 1, 2].map(make);
const show = (logs, loose = false) => markdown(analyse(logs, loose));
const lineOf = (text, start) => text.split("\n").filter((l) => l.startsWith(start));
const same = (text, start, want) => assert.deepEqual(lineOf(text, start), [].concat(want));
const has = (text, part) => assert.ok(text.includes(part), "missing: " + part + "\nin:\n" + text);
const x2 = (x) => x.toFixed(2);
const hasNot = (text, part) => assert.ok(!text.includes(part), "there, and must not be: " + part);

// Scenario 2, one round per entry of ms: { arm: [ms of round 0, ...] }.
const call = (median, samples = 250) => ({ median, p95: median * 2, samples, lines: { main: 5, worker: 3, total: 8 }, setupMs: 1 });
const CALLS = { "lw-call": [0.100], "lw-call-aa": [0.100], "lw-call-slow": [0.200], "comlink": [0.100], "pm-call": [0.100], "sab-call": [0.100] };
const calls = (ms = {}, o = {}) => log(2, Object.entries({ ...CALLS, ...ms }).flatMap(([arm, xs]) => xs.map((x) => [arm, null, typeof x === "number" ? call(x) : x])), o);
const stall = (x = {}) => ({ firstRefusal: 1024, told: "return value", error: null, taken: 1024, pending: 0, delivered: 1024, inOrder: true, twice: 0, damaged: 0, stallMs: 6000, mem: { rss: 1048576, heap: 0, external: 2097152 }, ...x });
const ended = (x = {}) => ({ taken: 40000, first: 20000, second: 20000, lost: 0, twice: 0, damaged: 0, inOrder: true, told: "not told", toldText: null, again: "yes", againText: null, error: null, ...x });
const moved = (x = {}) => ({ verdict: "works", error: null, moved: 1000, asked: 1000, unanswered: 0, twice: 0, damaged: 0, inOrder: true, mode: null, ...x });
const REFUSED = { verdict: "refuses", error: "SharedArrayBuffer is not defined", moved: 0 };
const three = (arm, way, r) => [[arm, way, r], [arm, way, r], [arm, way, r]];
// Scenario 1, one cell and one round, as small as mailbox-ab's report takes it. It counts with --smoke only. arms: { arm: kind of its one reason }.
const steady = (name, { arms = { rb: "other", sab: "other" }, more = {}, edit = (rows) => rows } = {}) => {
  const first = {
    type: "provenance", id: name, smoke: true, full: false, date: "d", host: PAGE, machine: { cpu: "M4", os: "Darwin" }, engineSha: E1, harnessSha: H1, head: "0123456789", load: [1, 1, 1], quiet: "quiet", quietWhy: "",
    settings: { rounds: 1, ms: 60, dirs: [], cells: [{ id: "FR", load: "paced" }] }, plan: [{ cell: "FR", dir: "mw", arms: Object.keys(arms) }], libs: {}, notItsJob: { comlink: "it makes calls" }, ...more
  };
  const rows = Object.entries(arms).map(([arm, kind]) => ({ type: "run", cell: "FR", dir: "mw", round: 0, arm, valid: false, reasons: [{ kind, text: "by hand" }] }));
  return { name, text: edit([first, { type: "control-reference" }, { type: "round", round: 0, busy: [] }, ...rows, { type: "end", harnessSha: first.harnessSha, load: [1, 1, 1], busy: [], hides: 0 }]).map((x) => JSON.stringify(x)).join("\n") + "\n" };
};

// --- scenario 2 ------------------------------------------------------------------------------------------
check("2: run medians, ratios round by round within a run, p95, lines of code; a range over the runs", () => {
  // Run 1: lw-call 0.1 0.2 0.4 -> 0.2; comlink 0.1 0.5 0.1 -> 0.1, ratios 1, 2.5, 0.25 -> 1. The ratio of the two medians would be 0.5.
  const one = (f) => calls({ "lw-call": [0.1 * f, 0.2 * f, 0.4 * f], "lw-call-aa": [0.1 * f, 0.2 * f, 0.4 * f], "lw-call-slow": [0.2 * f, 0.4 * f, 0.8 * f], "comlink": [0.1 * f, 0.5 * f, 0.1 * f], "pm-call": [0.05 * f, 0.1 * f, 0.2 * f], "sab-call": [2 * f, 2 * f, 2 * f] });
  const t = show([one(1), one(2), one(4)]);
  same(t, "| lw-call |", "| lw-call | 200 us .. 800 us | 400 us .. 1.60 ms | 1 | the reference | 5 + 3 = 8 |");
  same(t, "| comlink |", "| comlink | 100 us .. 400 us | 200 us .. 800 us | 1.00 .. 1.00 | no clear difference | 5 + 3 = 8 |");
  same(t, "| sab-call |", "| sab-call | 2.00 ms .. 8.00 ms | 4.00 ms .. 16.0 ms | 10.00 .. 10.00 | lw-call ahead | 5 + 3 = 8 |");
  has(t, "Rounds in each run: 3. Each range is the lowest and highest run value. A/A copy 1.00 .. 1.00, slow control 2.00 .. 2.00");
  hasNot(t, "| lw-call-aa |"); hasNot(t, "| lw-call-slow |"); hasNot(t, "NOT A RESULT"); hasNot(t, "Logs left out");
});
check("2: a competitor that wins stands in the same table, in the same words", () => {
  const t = show(thrice(() => calls({ "comlink": [0.050], "pm-call": [0.200], "sab-call": [0.090] }))), at = (s) => t.indexOf(s);
  same(t, "| comlink |", "| comlink | 50.0 us .. 50.0 us | 100 us .. 100 us | 0.50 .. 0.50 | comlink ahead | 5 + 3 = 8 |");
  same(t, "| pm-call |", "| pm-call | 200 us .. 200 us | 400 us .. 400 us | 2.00 .. 2.00 | lw-call ahead | 5 + 3 = 8 |");
  same(t, "| sab-call |", "| sab-call | 90.0 us .. 90.0 us | 180 us .. 180 us | 0.90 .. 0.90 | no clear difference | 5 + 3 = 8 |");
  assert.ok(!t.slice(at("| lw-call |"), at("| pm-call |")).includes("\n\n"), "one table");
});
check("2: one run inside the band, and nobody is ahead", () => {
  same(show([calls({ comlink: [0.05] }), calls({ comlink: [0.05] }), calls({ comlink: [0.081] })]), "| comlink |", "| comlink | 50.0 us .. 81.0 us | 100 us .. 162 us | 0.50 .. 0.81 | no clear difference | 5 + 3 = 8 |");
  same(show([calls({ comlink: [0.2] }), calls({ comlink: [0.2] }), calls({ comlink: [0.12] })]), "| comlink |", "| comlink | 120 us .. 200 us | 240 us .. 400 us | 1.20 .. 2.00 | no clear difference | 5 + 3 = 8 |");
  for (const x of [0.8, 1.25]) has(show(thrice(() => calls({ "lw-call": [1], "lw-call-aa": [x], "lw-call-slow": [2], comlink: [x] }))), "| " + x2(x) + " .. " + x2(x) + " | no clear difference |");       // the band's ends are inside
});
check("2: the A/A copy outside 0.80 to 1.25 in one run, and the host has no table; at 0.81 and 1.24 it has", () => {
  for (const [aa, said] of [[0.126, "1.26"], [0.079, "0.79"]]) {
    const t = show([calls(), calls({ "lw-call-aa": [aa] }), calls()]);
    has(t, "**No result on this host: A/A " + said + " in run 2, outside 0.80 to 1.25.**"); hasNot(t, "| comlink |"); has(t, "**Nothing counts in scenario 2.**");
  }
  same(show([calls(), calls({ "lw-call-aa": [0.124] }), calls({ "lw-call-aa": [0.081] })]), "| pm-call |", "| pm-call | 100 us .. 100 us | 200 us .. 200 us | 1.00 .. 1.00 | no clear difference | 5 + 3 = 8 |");
});
check("2: the slow control not above 1.25 in one run, and the host has no table; at 1.26 it has", () => {
  const t = show([calls(), calls(), calls({ "lw-call-slow": [0.124] })]);
  has(t, "**No result on this host: slow control 1.24 in run 3, not above 1.25: a slowdown would not be seen.**"); hasNot(t, "| comlink |");
  has(show(thrice(() => calls({ "lw-call": [1], "lw-call-aa": [1], "lw-call-slow": [1.25] }))), "slow control 1.25 in run 1, not above 1.25");
  assert.equal(lineOf(show(thrice(() => calls({ "lw-call-slow": [0.126] }))), "| comlink |").length, 1);
});
check("2: one wrong reply, or a call that is missing, and that arm has no result; the others have", () => {
  const t = show([calls(), calls({ comlink: [0.1, bad("wrong reply: 11, not 10")], "lw-call": [0.1, 0.1], "lw-call-aa": [0.1, 0.1], "lw-call-slow": [0.2, 0.2], "pm-call": [0.1, 0.1], "sab-call": [0.1, call(0.1, 249)] }), calls()]);
  same(t, "| comlink |", "| comlink | no result (wrong reply: 11, not 10 (run 2, round 2)) | no result | no result | no result | no result |");
  same(t, "| sab-call |", "| sab-call | no result (249 of 250 calls were counted (run 2, round 2)) | no result | no result | no result | no result |");
  same(t, "| pm-call |", "| pm-call | 100 us .. 100 us | 200 us .. 200 us | 1.00 .. 1.00 | no clear difference | 5 + 3 = 8 |");
  has(t, "- log" + (serial - 1) + " (scenario 2): comlink run 2: wrong reply: 11, not 10");
  has(show(thrice(() => calls({ "lw-call": [bad("no reply")] }))), "**No result on this host: lw-call: no reply (run 1, round 1).**");
});
check("2: the two that make no calls say so, in the same table", () => {
  const t = show(thrice(() => calls()));
  same(t, "| ringbuf.js |", "| ringbuf.js | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |");
  same(t, "| the mailbox |", "| the mailbox | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |");
});
check("2: a smoke, partial, noisy or busy log is left out by name; fewer than 3 full runs too; --smoke shows them, headed", () => {
  const three = () => thrice(() => calls()), say = (more, end) => { const l = calls({}, { more, end }); return [show([...three(), l]), l]; };
  for (const [more, end, why] of [[{ smoke: true, full: false }, {}, "a smoke run"], [{ full: false }, {}, "not a full run"], [{ quiet: "preliminary", quietWhy: "load1 9" }, {}, "PRELIMINARY: host preliminary (load1 9)"],
    [{}, { busy: ["pid 7 50%"] }, "PRELIMINARY: another busy node (pid 7 50%)"], [{}, { busy: undefined }, "PRELIMINARY: another busy node (not recorded)"]]) {
    const [t, l] = say(more, end);
    has(t, "- " + l.name + " (scenario 2): " + why + "\n"); hasNot(t, "| " + l.name + " |");
  }
  const two = [calls(), calls()], t = show(two);
  for (const l of two) has(t, "- " + l.name + " (scenario 2): only 2 of at least 3 full runs of Firefox 153.0\n");
  has(t, "**No table: no run counts.**"); has(t, "**Nothing counts in scenario 2.**");
  const s = show([calls({}, { more: { smoke: true, full: false, quiet: "busy" } })], true);
  assert.ok(s.startsWith("**NOT A RESULT: made with --smoke, to check the harness.**\n")); assert.equal(lineOf(s, "| comlink |").length, 1);
});
check("2: two hosts are two tables; so are two versions, processors, systems or settings", () => {
  const other = { ...PAGE, name: "Chromium" }, t = show([...thrice(() => calls()), ...thrice(() => calls({ comlink: [0.05] }, { more: { host: other } }))]);
  for (const more of [{ host: { ...PAGE, version: "154.0" } }, { machine: { cpu: "M1", os: "Darwin" } }, { machine: { cpu: "M4", os: "Linux" } }, { settings: { burn: 7 } }])
    assert.equal(lineOf(show([...thrice(() => calls()), ...thrice(() => calls({}, { more }))]), "| comlink |").length, 2, JSON.stringify(more));
  assert.deepEqual(lineOf(t, "## "), ["## Firefox 153.0, M4, Darwin", "## Chromium 153.0, M4, Darwin"]);
  assert.deepEqual(lineOf(t, "| comlink |").map((l) => l.split(" | ")[4]), ["no clear difference", "comlink ahead"]);
});

// --- what no log may be ----------------------------------------------------------------------------------
check("a control that was not caught, or not run, and the log is left out by name; keep-objects is asked for in Node only", () => {
  const not = (rows) => rows.map((r) => (r.control === "drop-500" ? { ...r, caught: false, reason: "read 0 lost" } : r)), runs = three("rb", null, stall());
  const a = log(3, runs, { edit: not, end: { controlsMissed: 1 } }), b = log(3, runs, { controls: ["drop-500"] }), c = log(3, runs, { edit: not }), page = log(3, runs, { controls: ["drop-500"], more: { host: PAGE } });
  const t = show([a, b, c, page]);
  has(t, "- " + a.name + " (scenario 3): void: control drop-500 was not caught (read 0 lost)\n"); has(t, "- " + b.name + " (scenario 3): void: control keep-objects was not run\n");
  has(t, "- " + c.name + " (scenario 3): void: its end line counts 0 controls that were not caught; void: control drop-500 was not caught (read 0 lost)\n");
  hasNot(t, "- " + page.name); assert.deepEqual(lineOf(t, "## "), ["## Firefox 153.0, M4, Darwin"]);
  for (const [s, names] of Object.entries(CTL)) for (const x of names) has(show([log(Number(s), [], { controls: names.filter((y) => y !== x) })]), "void: control " + x + " was not run");
});
check("another engine or another harness than the others is left out by name; as many of each, and nobody counts", () => {
  const runs = three("rb", null, stall()), good = [log(3, runs), log(3, runs)], engine = log(3, runs, { more: { engineSha: E2 } }), harness = log(3, runs, { more: { harnessSha: H2 } }), t = show([engine, harness, ...good]);
  has(t, "- " + engine.name + " (scenario 3): engine bbbbbbbb, harness cccccccc: the others have engine aaaaaaaa, harness cccccccc\n");
  has(t, "- " + harness.name + " (scenario 3): engine aaaaaaaa, harness dddddddd: the others have engine aaaaaaaa, harness cccccccc\n");
  same(t, "| rb |", "| rb | 6 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |");
  const tie = analyse([engine, good[0]], false);
  assert.equal(tie.left.length, 2); assert.deepEqual(tie.empty, [3]); has(markdown(tie), "engine bbbbbbbb, harness cccccccc: as many logs have another one; give the logs of one build");
});
check("no JSON, an unknown type, no end line, no first line, a line after the end, a log twice, a missing or repeated run: each is named", () => {
  const runs = three("rb", null, stall()), ok = log(3, runs), at = (i, x) => (rows) => [...rows.slice(0, i), x, ...rows.slice(i)];
  for (const [l, why] of [
    [log(3, runs, { edit: at(3, "{ not json") }), "unreadable: line 4 is not JSON"], [log(3, runs, { edit: at(3, { type: "note" }) }), "unreadable: line 4 has an unknown type: \"note\""],
    [log(3, runs, { edit: at(3, { type: "round" }) }), "unreadable: line 4 has an unknown type: \"round\""], [log(3, runs, { end: null }), "not finished: no end line"],
    [log(3, runs, { edit: (rows) => [...rows, rows[3]] }), "unreadable: line 8 comes after the end line"], [log(3, runs, { edit: (rows) => rows.filter((r) => r.rep !== 2) }), "incomplete: 1 runs missing, 0 unexpected or repeated"],
    [log(3, runs, { edit: (rows) => at(4, rows[4])(rows) }), "incomplete: 0 runs missing, 1 unexpected or repeated"], [log(3, runs, { end: { harnessSha: H2 } }), "void: the harness changed during the run"],
    [log(3, runs, { end: { harnessSha: undefined } }), "void: its end line names no harness"], [log(3, runs, { end: { engineSha: E2 } }), "void: 1 lines name another engine than aaaaaaaa"],
    [log(3, runs, { edit: (rows) => rows.map((r, i) => (i === 4 ? { ...r, engineSha: E2 } : r)) }), "void: 1 lines name another engine than aaaaaaaa"],
    [log(3, runs, { edit: (rows) => rows.map((r, i) => (i === 4 ? { ...r, scenario: 4 } : r)) }), "incomplete: 0 runs missing, 1 unexpected or repeated"],
    [log(3, runs, { end: { invalid: 1 } }), "void: its end line counts 1 invalid runs, its rows 0"],
    [log(3, [...runs, ["sab", null, stall({ taken: null })]]), "unreadable: the result of sab run 1 has no usable taken"]
  ]) {
    const t = show([ok, l]);
    has(t, "- " + l.name + " (scenario 3): " + why + "\n"); same(t, "| rb |", "| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |");
  }
  has(show([ok, ok]), "- " + ok.name + " (scenario 3): given twice\n");
  const t = show([ok, { name: "size.json", text: "{\"type\":\"size\"}\n" }, { name: "void", text: "" }, log(3, [], { name: "nine", more: { scenario: 9 } })]);
  has(t, "- size.json: unreadable: the first line is not the provenance\n"); has(t, "- void: unreadable: empty\n"); has(t, "- nine (scenario 9): no such scenario: 9\n");
});

// --- scenarios 3 to 5 ------------------------------------------------------------------------------------
check("3: ranges over the runs, an error as it came, memory in Node only, not run, too few runs; a noisy host and a partial log count", () => {
  const sab = (x) => ["sab", null, stall({ firstRefusal: 256, told: "rejected promise", error: "Write | `timeout`\nafter 5 s", taken: x, delivered: x })], pm = (n, mb) => ["pm-clone", null, stall({ firstRefusal: null, told: "not told", taken: n, delivered: n, mem: { rss: mb * 1048576, heap: 0, external: 0 } })];
  const com = ["comlink", null, stall({ firstRefusal: null, told: "not told", taken: 0, pending: 1, delivered: 1 })];
  const t = show([log(3, [sab(256), sab(300), sab(257), pm(900000, 90), pm(1000000, 100), pm(950000, 95.5), com, com, com, ["rb", null, stall()], ["rb", null, stall()]], { more: { quiet: "busy", full: false } })]);
  same(t, "| sab |", "| sab | 3 | 256 | rejected promise: ``Write \\| `timeout` after 5 s`` | 256 .. 300 | 0 | 256 .. 300 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |");
  same(t, "| pm-clone |", "| pm-clone | 3 | never refused | not told | 900,000 .. 1,000,000 | 0 | 900,000 .. 1,000,000 | 0 | 0 | 0 | yes | 90.0 MB .. 100.0 MB | under 8 MB | under 8 MB |");
  same(t, "| comlink |", "| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |");
  same(t, "| rb |", "| rb | 2 | no result (2 of at least 3 runs)" + " | no result".repeat(11) + " |"); same(t, "| mb-transfer |", "| mb-transfer | 0" + " | not run".repeat(12) + " |");
  has(t, "| 1.25 | busy |"); has(t, "Counts, not timings: the host need not be quiet.");
  const page = show([log(3, three("rb", null, stall({ mem: null })), { more: { host: PAGE } })]);
  same(page, "| rb |", "| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |"); hasNot(page, "Growth of RSS");
});
check("3: runs that differ say in how many; a smoke log is left out", () => {
  const l = log(3, [["sab", null, stall({ firstRefusal: 10, taken: 10, delivered: 8, damaged: 2, inOrder: false })], ["sab", null, stall({ firstRefusal: null, told: "not told" })], ["sab", null, stall()]]);
  same(show([l]), "| sab |", "| sab | 3 | 10 .. 1,024 in 2 of 3 runs; never refused in 1 | return value in 2 of 3 runs; not told in 1 of 3 runs | 10 .. 1,024 | 0 | 8 .. 1,024 | 0 .. 2 | 0 | 0 .. 2 | no in 1 of 3 runs; yes in 2 of 3 runs | under 8 MB | under 8 MB | under 8 MB |");
  const s = log(3, three("rb", null, stall()), { more: { smoke: true, full: false } });
  has(show([s]), "- " + s.name + " (scenario 3): a smoke run\n"); has(show([s], true), "NOT A RESULT"); assert.equal(lineOf(show([s], true), "| rb | 3 |").length, 1);
});
check("4: a row per way, what told the producer and what the channel said, quoted", () => {
  const t = show([log(4, [...three("comlink", "a", ended({ told: "event", toldText: "error", again: "new channel", againText: null })), ...three("rb", "b", ended({ second: 0, taken: 36384, lost: 16384, again: "no", againText: "full" }))])]);
  same(t, "| comlink | a", "| comlink | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | event: `error` | new channel | none |");
  same(t, "| rb | b", "| rb | b: close(), no new worker | 3 | 36,384 | 20,000 | 0 | 16,384 | 0 | 0 | yes | not told | no: `full` | none |");
  same(t, "| comlink | b", "| comlink | b: close(), no new worker | 0" + " | not run".repeat(10) + " |");
  has(t, "up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix. CAP is 16,384 here");
  const odd = show([log(4, three("sab", "b", ended({ first: 19990, lost: 10, damaged: 3, inOrder: false, twice: 2, again: "not tried" })))]);
  same(odd, "| sab | b", "| sab | b: close(), no new worker | 3 | 40,000 | 19,990 | 20,000 | 10 | 2 | 3 | no | not told | not tried | none |");
  const late = (text, when = "after the new worker's start") => ["sab", "a", ended({ taken: 30000, second: 10000, error: { when, text } })];
  const l = log(4, [late("Write | timeout"), late("Write | timeout"), late("Write | timeout")]), x = analyse([l], false);
  same(markdown(x), "| sab | a", "| sab | a: terminate(), a new worker | 3 | 30,000 | 20,000 | 10,000 | 0 | 0 | 0 | yes | not told | yes | after the new worker's start: `Write \\| timeout` |");
  assert.deepEqual([x.left, x.invalid, x.stop], [[], [], false]);
  for (const error of [{ text: "x" }, { when: "", text: "x" }, { when: "now" }, "x"]) has(show([log(4, [["rb", "a", ended({ error })]])], true), "unreadable: the result of rb a run 1 has no usable error");
});
check("3: a growth of memory below 8 MB is no number in the table, at 8 MB it is; --json keeps it", () => {
  const of = (...mb) => log(3, mb.map((x) => ["rb", null, stall({ mem: { rss: x * 1048576, heap: 0, external: 0 } })])), cell = (l) => lineOf(show([l]), "| rb |")[0].split(" | ")[11];
  assert.deepEqual([of(1, 2, 7.99), of(1, 2, 8), of(8, 8, 8), of(9, 8, 250)].map(cell), ["under 8 MB", "under 8 MB .. 8.0 MB", "8.0 MB", "8.0 MB .. 250.0 MB"]);
  assert.deepEqual(analyse([of(1, 2, 3)], false).scenes[3][0].cells.find((c) => c.arm === "rb").results.map((r) => r.mem.rss), [1048576, 2097152, 3145728]);
});
const PLAIN = { more: { isolated: false } };
check("5: \"works\" needs every run; a refusal is quoted", () => {
  const heads = (arm) => three(arm, "headers", moved()), odd = moved({ verdict: "breaks", moved: 7 });
  const t = show([log(5, [...heads("pm-clone"), ...heads("rb"), ...heads("comlink"), ...heads("mb-auto")]), log(5, [...three("rb", "plain", moved(REFUSED)), ["pm-clone", "plain", moved()], ["pm-clone", "plain", odd], ["pm-clone", "plain", moved()], ...three("mb-auto", "plain", moved({ mode: "transfer" })), ...three("comlink", "plain", moved({ moved: 100, asked: 100 })).slice(1)], PLAIN)]);
  same(t, "| rb |", ["| rb | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |", "| rb | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `SharedArrayBuffer is not defined` |"]);
  same(t, "| pm-clone | without", "| pm-clone | without them | 3 | works in 2 of 3 runs; breaks in 1 of 3 runs | 1,000 of 1,000 in 2 of 3 runs; 7 of 1,000 in 1 of 3 runs | 0 | 0 | yes | does not say | none |");
  same(t, "| mb-auto | without", "| mb-auto | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |");
  same(t, "| comlink | without", "| comlink | without them | 2 | no result (2 of at least 3 runs)" + " | no result".repeat(6) + " |");
  const broken = show([log(5, heads("sab")), log(5, three("sab", "plain", moved({ verdict: "breaks", moved: 997, twice: 2, damaged: 3, inOrder: false })), PLAIN)]);
  same(broken, "| sab | without", "| sab | without them | 3 | breaks | 997 of 1,000 | 2 | 3 | no | does not say | none |");
  const open = show([log(5, heads("comlink")), log(5, three("comlink", "plain", moved({ verdict: "breaks", unanswered: 1 })), PLAIN)]);
  same(open, "| comlink | without", "| comlink | without them | 3 | breaks | 1,000 of 1,000, 1 not answered | 0 | 0 | yes | does not say | none |");
});
check("5: with the headers everybody works, or the log is void; without that control the plain page has no verdict; way and page must agree", () => {
  const breaks = log(5, [...three("rb", "headers", moved()), ["sab", "headers", moved({ verdict: "breaks", moved: 3 })]]), plain = () => log(5, three("rb", "plain", moved(REFUSED)), PLAIN), t = show([breaks, plain()]);
  has(t, "- " + breaks.name + " (scenario 5): void: with the headers sab breaks\n");
  same(t, "| rb | without", "| rb | without them | 3 | no result (with the headers, its control: not run)" + " | no result".repeat(6) + " |");
  const wrong = log(5, three("rb", "plain", moved()));
  has(show([wrong]), "- " + wrong.name + " (scenario 5): void: rb plain on a page whose crossOriginIsolated was true");
});
check("3 to 5: a valid row that contradicts itself, or lacks a field of this harness, voids its log; the same row without the fault counts", () => {
  for (const [s, way, r, why] of [
    [5, "headers", moved({ moved: 400 }), "works with 400 of 1,000 arrived, 0 damaged, in order"], [5, "plain", moved({ verdict: "breaks" }), "breaks with 1,000 of 1,000 arrived, 0 damaged, in order"],
    [5, "headers", moved({ damaged: 2 }), "works with 1,000 of 1,000 arrived, 2 damaged, in order"], [5, "headers", moved({ inOrder: false }), "works with 1,000 of 1,000 arrived, 0 damaged, out of order"],
    [5, "plain", moved({ ...REFUSED, error: null }), "refuses without an error"], [5, "plain", moved({ verdict: "breaks", moved: 3, error: "x" }), "breaks with an error: x"],
    [4, "a", ended({ first: 10000, second: 5000 }), "10,000 + 5,000 delivered and 0 lost are not the 40,000 taken"], [4, "b", ended({ lost: 1 }), "20,000 + 20,000 delivered and 1 lost are not the 40,000 taken"],
    [5, "plain", moved({ unanswered: 1 }), "works with 1,000 of 1,000 arrived, 0 damaged, 1 not answered, in order"], [4, "a", ended({ first: 20002, twice: 2 }), "20,002 + 20,000 delivered and 0 lost are not the 40,000 taken"], [5, "headers", moved({ twice: 1 }), "works with 1,000 of 1,000 arrived, 0 damaged, 1 twice, in order"],
    [3, null, stall({ firstRefusal: null }), "first refusal null, and the producer was told: return value"], [3, null, stall({ told: "not told" }), "first refusal 1024, and the producer was told: not told"],
    [3, null, stall({ firstRefusal: 1025 }), "refused after 1,025 records, and 1,024 taken"]
  ]) {
    const l = log(s, [["rb", way, r]], way === "plain" ? PLAIN : {}), t = show([l], true);
    has(t, "- " + l.name + " (scenario " + s + "): void: the result of rb" + (way === null ? "" : " " + way) + " run 1 contradicts itself: " + why + "\n"); has(t, "**Nothing counts in scenario " + s + ".**");
  }
  for (const [s, way, r] of [[5, "plain", moved({ verdict: "breaks", damaged: 1 })], [5, "plain", moved({ verdict: "breaks", inOrder: false })], [5, "plain", moved({ verdict: "breaks", moved: 999 })], [5, "plain", moved(REFUSED)], [5, "plain", moved({ verdict: "breaks", twice: 1 })], [5, "plain", moved({ verdict: "breaks", unanswered: 1 })], [5, "plain", moved({ twice: undefined })],
    [4, "a", ended({ twice: 2 })], [4, "a", ended({ second: 19999, lost: 1 })]]) assert.deepEqual(analyse([log(s, [["rb", way, r]], way === "plain" ? PLAIN : {})], true).left, [], JSON.stringify(r));
  for (const [s, way, make, ...more] of [[3, null, stall], [4, "a", ended, "error"], [5, "headers", moved, "unanswered"]]) for (const k of ["damaged", "inOrder", ...more]) {
    const l = log(s, three("rb", way, make({ [k]: undefined })));
    has(show([l]), "- " + l.name + " (scenario " + s + "): void: an older harness: no " + ["damaged", "inOrder", ...more].join(" or no ") + " in 3 results\n");
  }
});
check("3 to 5: a run that the harness spoiled is named and does not count", () => {
  const l = log(4, [...three("rb", "a", ended()), ["rb", "a", bad("no result after 60000 ms")], ["sab", "a", ended()], ["sab", "a", ended()], ["sab", "a", bad("crash")]]), t = show([l]);
  assert.equal(lineOf(t, "| rb | a: terminate(), a new worker | 3 | 40,000 |").length, 1); assert.equal(lineOf(t, "| sab | a: terminate(), a new worker | 2 | no result (2 of at least 3 runs) |").length, 1);
  has(t, "- " + l.name + " (scenario 4): rb a run 4: no result after 60000 ms\n"); hasNot(t, "STOP");
});

// --- STOP ------------------------------------------------------------------------------------------------
check("STOP: a mailbox arm that repeats, damages, reorders or loses, or has no result; not what ledger E2 allows, not a competitor, not a refusal", () => {
  const stop = (s, arm, way, r, o) => { const l = log(s, three(arm, way, r), o), a = analyse([l], false); return [a.stop, a.findings.length === 0 ? "" : a.findings[0].text, markdown(a)]; };
  for (const [s, arm, way, r, text] of [
    [3, "mb-shared", null, stall({ twice: 1 }), "1 records delivered twice"], [3, "mb-transfer", null, stall({ inOrder: false }), "records out of order"], [3, "mb-shared", null, stall({ delivered: 1023 }), "1 records taken and never delivered"],
    [3, "mb-shared", null, stall({ delivered: 1025 }), "1,025 records delivered, 1,024 taken"], [4, "mb-shared", "a", ended({ damaged: 2 }), "2 records damaged"], [3, "mb-shared", null, stall({ damaged: 1 }), "1 records damaged"], [5, "mb-auto", "headers", moved({ verdict: "breaks", damaged: 1 }), "1 records damaged"],
    [4, "mb-shared", "b", ended({ inOrder: false }), "records out of order"], [5, "mb-transfer", "plain", moved({ verdict: "breaks", inOrder: false }), "records out of order"], [4, "mb-transfer", "a", ended({ twice: 3 }), "3 records delivered twice"],
    [4, "mb-shared", "b", ended({ second: 0, first: 23615, lost: 16385 }), "16,385 records lost, more than CAP = 16,384"], [5, "mb-auto", "headers", moved({ moved: 1001 }), "1,001 records delivered of 1,000"],
    [5, "mb-auto", "headers", moved({ verdict: "breaks", moved: 999 }), "1 of 1,000 records never arrived, and no error"],
    [4, "mb-shared", "a", ended({ error: { when: "after the new worker's start", text: "thrown" } }), "an error after the new worker's start: `thrown`"], [4, "mb-transfer", "b", ended({ error: { when: "before the worker's end", text: "x" } }), "an error before the worker's end: `x`"],
    [5, "mb-auto", "plain", moved({ verdict: "breaks", twice: 1 }), "1 records delivered twice"], [5, "mb-auto", "plain", moved({ verdict: "breaks" }), "breaks, and the row does not say why"],
    ...[[3, "mb-shared", null], [4, "mb-transfer", "b"], [5, "mb-auto", "plain"]].map((x) => [...x, bad("no result after 60000 ms"), "no result: no result after 60000 ms (a mailbox run without a result is an engine finding until it is shown to be the harness's fault)"])
  ]) {
    const [on, said, t] = stop(s, arm, way, r);
    assert.equal(on, true, text); assert.equal(said, text); assert.ok(t.startsWith("**STOP, AN ENGINE FINDING: "), t.slice(0, 200));
    assert.equal(stop(s, "rb", way, r)[0], false, "a competitor: " + text);
  }
  for (const [s, way, r, o] of [[3, null, stall()], [4, "b", ended({ second: 0, first: 23616, lost: 16384 })], [5, "plain", moved(REFUSED), PLAIN]]) { const [on, , t] = stop(s, "mb-shared", way, r, o); assert.equal(on, false); hasNot(t, "STOP"); }
  // A hidden tab shows that the harness was at fault: named, and no finding. Any other text stays one.
  for (const [text, on] of [["the tab was hidden", false], ["the tab was hiddenX", true]]) {
    const x = analyse([log(4, [...three("mb-shared", "a", ended()), ["mb-shared", "a", bad(text)]])], false), t = markdown(x);
    assert.equal(x.stop, on, text); has(t, text); (on ? has : hasNot)(t, "STOP"); has(t, "Way a: the mailbox is drained every 4 ms, so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring.");
  }
});
check("STOP: a control on a mailbox arm, whose worker does not end; one record is dropped there on purpose", () => {
  const of = (s, control, result, more = {}) => analyse([log(s, three("rb", s === 4 ? "a" : null, s === 4 ? ended() : stall()), { edit: (rows) => rows.map((r) => (r.control === control ? { ...r, arm: "mb-shared", result, ...more } : r)) })], false).findings.map((f) => f.spot + ": " + f.text);
  assert.deepEqual(of(4, "living", ended({ lost: 1, second: 19999 })), ["control living, mb-shared: 1 records lost, and the worker did not end"]); assert.deepEqual(of(4, "living", ended()), []);
  assert.deepEqual(of(4, "living", ended({ error: { when: "with a worker that lives", text: "thrown" } })), ["control living, mb-shared: an error with a worker that lives: `thrown`"]);
  assert.deepEqual(of(4, "living-drop", ended({ lost: 1, second: 19999 })), []); assert.deepEqual(of(4, "living-drop", ended({ lost: 2, second: 19998 })), ["control living-drop, mb-shared: 2 records lost, and the worker did not end"]);
  assert.deepEqual(of(3, "drop-500", stall({ delivered: 1023 })), []); assert.deepEqual(of(3, "drop-500", stall({ delivered: 1022 })), ["control drop-500, mb-shared: 2 records taken and never delivered"]);
  assert.deepEqual(of(3, "keep-objects", null, bad("silent")).map((t) => t.slice(0, 50)), ["control keep-objects, mb-shared: no result: silent"]);
  assert.deepEqual(analyse([calls({ "lw-call": [bad("x")] })], false).findings, []);
});
check("STOP is said of a log that is left out too", () => {
  const a = analyse([log(4, three("mb-shared", "a", ended({ twice: 1 })), { more: { smoke: true } })], false);
  assert.equal(a.stop, true); assert.equal(a.left.length, 1); has(markdown(a), "- scenario 4, mb-shared a, run 1: 1 records delivered twice (log");
});

// --- the sentences, the command, scenario 1 --------------------------------------------------------------
check("the sentences that stand below the tables; E2 stands in every line that says lossless", () => {
  const t = show([...thrice(() => calls()), log(3, three("rb", null, stall())), log(4, three("rb", "a", ended())), log(5, three("rb", "headers", moved()))]);
  has(t, "rb's consumer polls: its CPU per record includes empty polls"); has(t, "a known possible cause is a wake-up that sabcom 0.1.232 can lose"); has(t, "a reader that stopped gives the same text");
  has(t, "Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, lite-worker an ESM one only"); has(t, "node bench/compare/size.mjs");
  has(t, "The producer's own loop is in every number: an arm that refuses every record reads the same growth as mb-shared and rb, an open call almost none. Small values are not a library's and do not compare; memory allocated before the stall is not counted."); has(t, "more than sabcom's default timeout of 5 s");
  has(t, "rests on one record, offered after terminate()"); has(t, "A damaged record counts as lost as well"); hasNot(t, "first two");
  assert.ok(/lossless/i.test(t)); for (const l of t.split("\n").filter((x) => /lossless/i.test(x))) has(l, "2 x CAP around a switch to messages, can be accepted and never delivered");
  for (const l of t.split("\n")) if (l.startsWith("|") && !l.startsWith("|-")) assert.ok(l.split(/(?<!\\)\|/).slice(1, -1).every((c) => c.trim() !== ""), "an empty cell: " + l);
  assert.equal(quote("`a"), "`` `a ``"); assert.equal(quote(""), "(an empty text)");
});
check("one engine and one harness in the whole report, scenario 1 included, both ways", () => {
  const runs = three("rb", null, stall()), b = { more: { engineSha: E2 } }, h = { more: { harnessSha: H2 } }, at = (a) => a.left.map((l) => l.log + ": " + l.why.join("; ")), groups = (a) => [a.one.groups.length, a.scenes[3].length];
  for (const [other, said] of [[b, "engine bbbbbbbb, harness cccccccc"], [h, "engine aaaaaaaa, harness dddddddd"]]) {
    const few = analyse([steady("ab", other), log(3, runs, { name: "s3" }), log(3, runs, { name: "s3-2" })], true);
    assert.deepEqual(at(few), ["ab: " + said + ": the others have engine aaaaaaaa, harness cccccccc"]); assert.deepEqual(groups(few), [0, 1]); assert.deepEqual(few.empty, [1]); has(markdown(few), "- ab (scenario 1): " + said);
    const most = analyse([steady("ab", other), steady("ab-2", other), log(3, runs, { name: "s3" })], true);
    assert.deepEqual(at(most), ["s3: engine aaaaaaaa, harness cccccccc: the others have " + said]); assert.deepEqual(groups(most), [1, 0]); assert.deepEqual(most.empty, [3]);
    const tie = analyse([steady("ab", other), log(3, runs)], true);
    assert.equal(tie.left.length, 2); assert.deepEqual(tie.empty, [1, 3]);
  }
  const all = analyse([steady("ab"), log(3, runs)], true); assert.deepEqual([all.left, all.empty], [[], []]);
  const again = analyse([steady("ab", b), steady("ab", b), log(3, runs)], true);                                                        // one log, one vote
  assert.deepEqual(at(again).sort()[0], "ab: engine bbbbbbbb, harness cccccccc: as many logs have another one; give the logs of one build"); assert.ok(at(again).includes("ab: given twice")); assert.deepEqual(again.empty, [1, 3]);
  const smoke = analyse([steady("ab", b), steady("ab-2", b), log(3, runs)], false); assert.deepEqual(smoke.empty, [1]); assert.equal(smoke.one.left.length, 2);             // what does not count has no vote
  const lost = analyse([steady("ab", { ...b, arms: { "mb-shared": "lost" } }), log(3, runs), log(3, runs)], true);
  assert.equal(lost.stop, true); assert.equal(lost.one.groups.length, 0); has(markdown(lost), "**STOP, AN ENGINE FINDING: a mailbox arm lost or damaged records"); has(markdown(lost), "- ab: FR mw mb-shared round 1: by hand");
  has(show([{ name: "half", text: "{\"type\":\"provenance\"}\n" }]), "- half (scenario 1): unreadable: not a log of scenario 1 (");
});
check("README.md names each package with the version and the sha512 of libs.mjs, and carries the sentences", () => {
  const t = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  for (const [name, lib] of Object.entries(LIBS)) { has(t, "| `" + lib.npm + "@" + lib.version + "` |"); has(t, "`" + lib.sha512 + "` | `<libs>/" + name + "` |"); }
  has(t, "18 to 30 MB per run"); has(t, "2 x CAP around a switch to messages, can be accepted and never delivered"); has(t, "lite-worker an ESM one only"); hasNot(t, ".handoff");
  hasNot(t, "Every command takes `--smoke`"); hasNot(t, "first two");
  for (const x of ["so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring", "The producer's own loop is in every number: an arm that refuses every record reads the same growth as mb-shared and rb, an open call almost none. Small values are not a library's and do not compare; memory allocated before the stall is not counted.", "rests on one record, offered after `terminate()`", "A damaged record counts as lost as well"]) has(t.replace(/\n/g, " "), x);
  has(t, "more than CAP in 4"); has(t, "a mailbox run without a result is an engine finding until it is shown to be the harness's fault");
});
const tmp = mkdtempSync(join(tmpdir(), "compare-report-"));
try {
  const run = (script, args) => spawnSync(process.execPath, [script, ...args], { encoding: "utf8" });
  const save = (l) => { const f = join(tmp, l.name + ".jsonl"); writeFileSync(f, l.text); return f; };
  check("exit 0 with a table, 1 when nothing counts in a scenario, 1 with STOP, 2 for usage; --json", () => {
    const good = save(log(4, three("rb", "a", ended()))), few = save(log(5, [["rb", "headers", moved()]])), aa = thrice(() => save(calls({ "lw-call-aa": [0.13] }))), stop = save(log(4, three("mb-shared", "a", ended({ damaged: 1 }))));
    assert.equal(run(REPORT, [good]).status, 0); const j = run(REPORT, [good, "--json"]); assert.equal(j.status, 0); assert.equal(JSON.parse(j.stdout).scenes[4].length, 1);
    const none = run(REPORT, [good, few]); assert.equal(none.status, 1); has(none.stdout, "**Nothing counts in scenario 5.**"); assert.equal(run(REPORT, [few, "--smoke"]).status, 0);
    const s = run(REPORT, [stop]); assert.equal(s.status, 1); has(s.stdout, "**STOP, "); assert.equal(run(REPORT, [save({ name: "junk", text: "junk" })]).status, 1);
    const out = run(REPORT, aa); assert.equal(out.status, 1); has(out.stdout, "**No result on this host: A/A 1.3 in run 1"); assert.equal(run(REPORT, thrice(() => save(calls()))).status, 0);
    for (const args of [[], [good, "--no"], [join(tmp, "not-there")]]) assert.equal(run(REPORT, args).status, 2);
  });
  check("1: the part of scenario 1 is mailbox-ab's report byte for byte; the sentences follow; a row it would skip is named", () => {
    const f = save(steady("ab")), g = save(steady("ab-odd", { edit: (rows) => [...rows.slice(0, 3), { type: "what" }, ...rows.slice(3)] }));
    for (const args of [[f, "--smoke"], [f]]) {
      const theirs = run(AB, args), ours = run(REPORT, args), at = "# 1. A steady stream of small records\n\n";
      assert.equal(ours.status, theirs.status); assert.ok(theirs.stdout.length > 100);
      assert.equal(ours.stdout.slice(ours.stdout.indexOf(at) + at.length).slice(0, theirs.stdout.length), theirs.stdout);
      has(ours.stdout, "A mailbox lane has no batch push"); has(ours.stdout, "a browser's main thread can only use sab and sab-batch");
    }
    has(run(REPORT, [f, "--smoke"]).stdout, "not its job (it makes calls)");
    const odd = run(REPORT, [f, g, "--smoke"]); has(odd.stdout, "- ab-odd.jsonl (scenario 1): unreadable: line 4 has an unknown type: \"what\"\n");
  });
} finally { rmSync(tmp, { recursive: true, force: true }); }

console.log((failed === 0 ? "PASS " : "FAIL ") + passed + " passed, " + failed + " failed");
process.exit(failed === 0 ? 0 : 1);
