// Raw logs in, tables out, for the scenarios of this folder. Every number printed comes from the logs given; a log, a run or a
// cell that does not count is named with its reason.
//
//   node bench/compare/report.mjs <log.jsonl ...> [--json] [--smoke]
//
// Scenario 1 goes through the report of bench/mailbox-ab, unchanged. Scenario 2 is timed: quiet, full runs only, at least 3 per host.
// Scenarios 3 to 5 are counts: any host, at least 3 runs per arm and way. Scenario 6 has no log: size.mjs prints its own table.
// --smoke also takes what does not count for a smoke, partial or PRELIMINARY log or too few runs; the output then says that it is no result.
// One engine and one harness in the whole report, scenario 1 included: those of most logs.
// Exit: 0 tables were made; 1 nothing counts in a scenario that was given, or STOP: a mailbox arm failed or gave no result; 2 usage.
import { readFileSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { analyse as analyseAb, leaveOut as leaveOutAb, markdown as markdownAb, median, readLog as readAb } from "../mailbox-ab/report.mjs";

const RUNS = 3, REF = "lw-call", AA = "lw-call-aa", SLOW = "lw-call-slow";
const LOW = 0.80, HIGH = 1.25;             // scenario 2: the A/A copy stays inside, the slow control above; a reading needs the whole range outside
const CALLS = 250;                         // scenario 2: 300 calls less 50 of warm-up, per round
export const E2_LOSS = 16384;              // scenario 4: up to CAP accepted records per path can be lost when a consumer ends abruptly (ledger E2); an arm of a fixed mode has one path
const NO_RESULT = "a mailbox run without a result is an engine finding until it is shown to be the harness's fault";
const MAILBOX = ["mb-shared", "mb-transfer"], STREAM = [...MAILBOX, "pm-clone", "rb", "sab", "comlink"];

const isNum = Number.isFinite, isCount = (x) => Number.isInteger(x) && x >= 0, isText = (x) => x === null || typeof x === "string", isBool = (x) => typeof x === "boolean";
const isObject = (x) => x !== null && typeof x === "object" && !Array.isArray(x), oneOf = (...xs) => (x) => xs.includes(x);
// Per scenario: title, the arms that get a row even if nobody ran them, the ways, the controls a log must have, and what a result holds.
const SCENES = {
  2: {
    title: "One occasional call with a reply", arms: [REF, AA, SLOW, "comlink", "pm-call", "sab-call"], ways: [null], controls: () => ["wrong-answer"],
    shape: { median: isNum, p95: isNum, samples: isCount, lines: (x) => isObject(x) && isCount(x.main) && isCount(x.worker) && x.total === x.main + x.worker }
  },
  3: {                                     // the growth of memory is read in Node only, so the control that keeps every record is too
    title: "The consumer stalls, the producer does not", arms: STREAM, ways: [null], controls: (p) => (p.host.kind === "node" ? ["drop-500", "keep-objects"] : ["drop-500"]),
    shape: {
      firstRefusal: (x) => x === null || isCount(x), told: oneOf("return value", "rejected promise", "not told"), error: isText, taken: isCount, pending: isCount, delivered: isCount,
      inOrder: isBool, twice: isCount, damaged: isCount, mem: (x) => x === null || (isObject(x) && isNum(x.rss) && isNum(x.heap) && isNum(x.external))
    }
  },
  4: {
    title: "The worker ends mid-stream", arms: STREAM, ways: ["a", "b"], controls: () => ["pm-drop", "living", "living-drop"],
    shape: {
      taken: isCount, first: isCount, second: isCount, lost: isCount, twice: isCount, damaged: isCount, inOrder: isBool, told: oneOf("not told", "return value", "rejected promise", "event"), toldText: isText,
      error: (x) => x === null || (isObject(x) && typeof x.when === "string" && x.when !== "" && typeof x.text === "string"),
      again: oneOf("yes", "no", "new channel", "not tried"), againText: isText
    }
  },
  5: {
    title: "A page without COOP and COEP", arms: ["mb-auto", ...STREAM, REF], ways: ["headers", "plain"], controls: () => ["drop-all"],
    shape: { verdict: oneOf("works", "refuses", "breaks"), error: isText, moved: isCount, asked: isCount, unanswered: isCount, twice: (x) => x === undefined || isCount(x), damaged: isCount, inOrder: isBool, mode: oneOf(null, "shared", "transfer") }
  }
};
const NEWER = { 3: ["damaged", "inOrder"], 4: ["damaged", "inOrder", "error"], 5: ["damaged", "inOrder", "unanswered"] };   // a row without one of them is an older harness's
const NOT_ITS_JOB = { 2: { "ringbuf.js": "it moves records, it makes no calls", "the mailbox": "it moves records, it makes no calls" } };

const onMailbox = (arm) => String(arm).startsWith("mb-");
const wayOf = (x) => (x.way === undefined ? null : x.way);
const spotOf = (x) => x.arm + (wayOf(x) === null ? "" : " " + x.way);
const reasonText = (row) => (Array.isArray(row.reasons) ? row.reasons.map((r) => r.text).join("; ") : "") || "invalid";
const isRunRow = (r) => r.type === "run" && r.valid === true;

// --- one log of scenario 2 to 5 --------------------------------------------------------------------------
export function readLog(text, name) {
  const log = { name, scenario: null, prov: null, controls: [], runs: [], end: null, broken: "" };
  const lines = text.split("\n").filter((l) => l.trim() !== "");
  for (let i = 0; i < lines.length && log.broken === ""; i++) {
    const no = (why) => { log.broken = "line " + (i + 1) + " " + why; };
    let x;
    try { x = JSON.parse(lines[i]); } catch { no("is not JSON"); break; }
    if (!isObject(x)) no("is not an object");
    else if (i === 0) {
      if (x.type !== "provenance") { log.broken = "the first line is not the provenance"; break; }
      log.prov = x;
      log.scenario = x.scenario === undefined ? 1 : x.scenario;              // a page's log of scenario 1 is mailbox-ab's and has no such field
    } else if (log.end !== null) no("comes after the end line");
    else if (x.type === "control") log.controls.push(x);
    else if (x.type === "run") log.runs.push(x);
    else if (x.type === "end") log.end = x;
    else if (log.scenario !== 1 || !["round", "control-reference"].includes(x.type)) no("has an unknown type: " + JSON.stringify(x.type));
  }
  if (log.prov === null && log.broken === "") log.broken = "empty";
  return log;
}

// What in a valid row cannot all be true; "" = nothing. The harness that wrote it is at fault, whatever the arm did.
function contradiction(s, x) {
  if (s === 3) {
    if ((x.firstRefusal === null) !== (x.told === "not told")) return "first refusal " + x.firstRefusal + ", and the producer was told: " + x.told;
    if (x.firstRefusal > x.taken) return "refused after " + comma(x.firstRefusal) + " records, and " + comma(x.taken) + " taken";
  }
  if (s === 4) {                                                                         // each id counts once; twice is extra
    if (x.first + x.second + x.lost !== x.taken) return comma(x.first) + " + " + comma(x.second) + " delivered and " + comma(x.lost) + " lost are not the " + comma(x.taken) + " taken";
  }
  if (s === 5) {
    if ((x.verdict === "refuses") !== (x.error !== null)) return x.verdict + (x.error === null ? " without an error" : " with an error: " + x.error);
    if (x.verdict !== "refuses" && (x.verdict === "works") !== arrivedWell(x)) return x.verdict + " with " + comma(x.moved) + " of " + comma(x.asked) + " arrived, " + comma(x.damaged) + " damaged, " + (x.twice > 0 ? comma(x.twice) + " twice, " : "") + (x.unanswered > 0 ? comma(x.unanswered) + " not answered, " : "") + (x.inOrder ? "in order" : "out of order");
  }
  return "";
}
const arrivedWell = (x) => x.moved === x.asked && !(x.damaged > 0) && x.inOrder !== false && !(x.twice > 0) && !(x.unanswered > 0);      // a row of 5 may lack twice

// Why a log does not count; [] = it does. loose = --smoke.
export function leaveOut(log, loose) {
  if (log.broken !== "") return ["unreadable: " + log.broken];
  const p = log.prov, scene = SCENES[log.scenario], why = [];
  const lacks = ["id", "engineSha", "harnessSha"].filter((k) => typeof p[k] !== "string" || p[k] === "").concat(["host", "machine", "plan"].filter((k) => !isObject(p[k])));
  if (lacks.length !== 0) return ["unreadable: the first line lacks " + lacks.join(", ")];
  if (!Array.isArray(p.plan.runs) || !Array.isArray(p.plan.controls)) return ["unreadable: the plan in the first line has no runs or no controls"];
  if (log.end === null) why.push("not finished: no end line");
  else {
    if (!log.end.harnessSha) why.push("void: its end line names no harness");
    else if (log.end.harnessSha !== p.harnessSha) why.push("void: the harness changed during the run");
    const bad = log.runs.filter((r) => r.valid !== true).length;
    if (log.end.invalid !== bad) why.push("void: its end line counts " + log.end.invalid + " invalid runs, its rows " + bad);
    if (log.end.controlsMissed !== log.controls.filter((c) => c.caught !== true).length) why.push("void: its end line counts " + log.end.controlsMissed + " controls that were not caught");
  }
  const other = [...log.controls, ...log.runs, log.end || {}].filter((r) => r.engineSha && r.engineSha !== p.engineSha);
  if (other.length !== 0) why.push("void: " + other.length + " lines name another engine than " + p.engineSha.slice(0, 8));
  for (const [what, plan, rows] of [["runs", p.plan.runs, log.runs], ["controls", p.plan.controls, log.controls]]) {
    const key = (x) => JSON.stringify([what === "controls" ? x.control : "", x.arm, wayOf(x), x.rep === undefined ? null : x.rep]);
    const want = new Set(plan.map(key)), got = new Set();
    let odd = 0;
    for (const r of rows) { const k = key(r); if (!want.has(k) || got.has(k) || r.scenario !== log.scenario) odd++; got.add(k); }
    const missing = [...want].filter((k) => !got.has(k)).length;
    if (missing !== 0 || odd !== 0) why.push("incomplete: " + missing + " " + what + " missing, " + odd + " unexpected or repeated");
  }
  for (const name of scene.controls(p)) if (!log.controls.some((c) => c.control === name)) why.push("void: control " + name + " was not run");
  for (const c of log.controls) if (c.caught !== true) why.push("void: control " + c.control + " was not caught (" + (c.reason || reasonText(c)) + ")");
  const old = log.scenario === 2 ? [] : log.runs.filter((r) => r.valid === true && isObject(r.result) && NEWER[log.scenario].some((k) => r.result[k] === undefined));
  if (old.length !== 0) why.push("void: an older harness: no " + NEWER[log.scenario].join(" or no ") + " in " + old.length + " results");
  for (const r of log.runs) {
    if (r.valid !== true || old.includes(r)) continue;                                   // an invalid one is named below the tables
    const wrong = Object.keys(scene.shape).filter((k) => !isObject(r.result) || !scene.shape[k](r.result[k]));
    if (wrong.length !== 0) { why.push("unreadable: the result of " + spotOf(r) + " run " + (r.rep + 1) + " has no usable " + wrong.join(", ")); continue; }
    const odd = contradiction(log.scenario, r.result);
    if (odd !== "") { why.push("void: the result of " + spotOf(r) + " run " + (r.rep + 1) + " contradicts itself: " + odd); continue; }
    if (log.scenario !== 5) continue;
    if ((r.way === "headers") !== (p.isolated === true)) why.push("void: " + spotOf(r) + " on a page whose crossOriginIsolated was " + p.isolated);
    // The control of scenario 5: with the two headers everybody works, or the harness is at fault.
    else if (r.way === "headers" && r.result.verdict !== "works") why.push("void: with the headers " + r.arm + " " + r.result.verdict + (r.result.error === null ? "" : ": " + r.result.error));
  }
  if (loose) return why;
  if (p.smoke) why.push("a smoke run");
  else if (log.scenario === 2 && !p.full) why.push("not a full run");
  if (log.scenario === 2) {                                                              // the only timed one
    if (p.quiet !== "quiet") why.push("PRELIMINARY: host " + p.quiet + " (" + p.quietWhy + ")");
    const busy = [p, log.end || {}].flatMap((x) => (Array.isArray(x.busy) ? x.busy : ["not recorded"]));
    if (busy.length !== 0) why.push("PRELIMINARY: another busy node (" + busy[0] + ")");
  }
  return why;
}

// A mailbox arm that fails, in any log given, one that is left out included: a finding about the engine, not about the harness.
// Ledger E2 allows a loss in scenario 4 only, where the worker ends. The controls are looked at too: what they drop on purpose is one record.
export function findingsOf(log) {
  if (![3, 4, 5].includes(log.scenario)) return [];
  const out = [];
  for (const r of [...log.runs, ...log.controls]) {
    const x = r.result, dropped = r.control === "drop-500" || r.control === "living-drop" ? 1 : 0;
    if (!onMailbox(r.arm)) continue;
    const say = (text) => out.push({ log: log.name, scenario: log.scenario, spot: (r.control ? "control " + r.control + ", " : "") + spotOf(r), rep: r.rep, engineSha: log.prov.engineSha, text });
    if (r.valid !== true && !r.reasons.some((x) => x.text === "the tab was hidden")) say("no result: " + reasonText(r) + " (" + NO_RESULT + ")");
    if (!isObject(x)) continue;
    if (x.twice > 0) say(comma(x.twice) + " records delivered twice");
    if (x.damaged > 0) say(comma(x.damaged) + " records damaged");
    if (x.inOrder === false) say("records out of order");
    if (log.scenario === 4 && isObject(x.error)) say("an error " + x.error.when + ": " + quote(String(x.error.text)));
    if (log.scenario === 5 && x.moved > x.asked) say(comma(x.moved) + " records delivered of " + comma(x.asked));
    if (log.scenario === 3 && x.delivered > x.taken + x.pending) say(comma(x.delivered) + " records delivered, " + comma(x.taken) + " taken");
    if (r.valid !== true) continue;                                                      // what is missing there can be the harness's fault
    if (log.scenario === 3 && x.delivered < x.taken - dropped) say(comma(x.taken - x.delivered) + " records taken and never delivered");
    if (log.scenario === 5 && x.verdict !== "refuses" && x.moved < x.asked) say(comma(x.asked - x.moved) + " of " + comma(x.asked) + " records never arrived, and no error");
    if (log.scenario === 5 && x.verdict === "breaks" && arrivedWell(x)) say("breaks, and the row does not say why");
    if (log.scenario === 4 && r.control && x.lost > dropped) say(comma(x.lost) + " records lost, and the worker did not end");
    if (log.scenario === 4 && !r.control && x.lost > E2_LOSS) say(comma(x.lost) + " records lost, more than CAP = " + comma(E2_LOSS));
  }
  return out;
}

// --- all logs --------------------------------------------------------------------------------------------
// logs: [{ name, text }]
export function analyse(logs, loose) {
  const left = [], invalid = [], findings = [], ids = new Set(), given = new Set(), abOut = [];
  let ab = [];
  let counted = [];
  for (const { name, text } of logs) {
    const log = readLog(text, name), drop = (why) => left.push({ log: name, scenario: log.scenario, why });
    if (log.prov === null) { drop(["unreadable: " + log.broken]); continue; }
    if (log.scenario !== 1 && !SCENES[log.scenario]) { drop(["no such scenario: " + JSON.stringify(log.scenario)]); continue; }
    given.add(log.scenario);
    if (log.scenario === 1) {                                                            // mailbox-ab names everything but a row it does not know
      if (log.broken.includes("unknown type")) { drop(["unreadable: " + log.broken]); continue; }
      const own = readAb(text, name);
      let why;
      try { why = leaveOutAb(own, loose); } catch (e) { drop(["unreadable: not a log of scenario 1 (" + e.message + ")"]); continue; }
      if (why.length !== 0) ab.push(own);                                                // mailbox-ab's report names it
      else if (ids.has(own.prov.id)) { drop(["given twice"]); abOut.push(own); }
      else { ab.push(own); counted.push({ name, scenario: 1, prov: own.prov, own }); }   // it has a vote below
      ids.add(own.prov.id);
      continue;
    }
    for (const r of log.runs) if (r.valid !== true) invalid.push({ log: name, scenario: log.scenario, spot: spotOf(r), rep: r.rep, reason: reasonText(r) });
    findings.push(...findingsOf(log));
    const why = leaveOut(log, loose);
    if (ids.has(log.prov.id)) why.push("given twice");
    ids.add(log.prov.id);
    if (why.length !== 0) drop(why); else counted.push(log);
  }
  // One engine and one harness in a report: those of most logs. A tie names nobody, so nobody counts.
  const build = (l) => l.prov.engineSha + " " + l.prov.harnessSha, votes = new Map();
  for (const l of counted) votes.set(build(l), (votes.get(build(l)) || 0) + 1);
  const most = Math.max(...votes.values()), top = [...votes.keys()].filter((k) => votes.get(k) === most);
  const short = (k) => "engine " + k.slice(0, 8) + ", harness " + k.split(" ")[1].slice(0, 8);
  const out = (l, why) => { left.push({ log: l.name, scenario: l.scenario, why: [why] }); if (l.own) abOut.push(l.own); return false; };
  counted = counted.filter((l) => (top.length > 1 ? out(l, short(build(l)) + ": as many logs have another one; give the logs of one build")
    : build(l) === top[0] || out(l, short(build(l)) + ": the others have " + short(top[0]))));
  ab = ab.filter((l) => !abOut.includes(l));

  const scenes = {};
  for (const s of Object.keys(SCENES).map(Number)) {
    if (!given.has(s)) continue;
    const groups = new Map();
    for (const l of counted) {
      if (l.scenario !== s) continue;
      const h = l.prov.host, m = l.prov.machine, key = JSON.stringify([h.kind, h.name, h.version, m.cpu, m.os, l.prov.smoke === true, s === 2 ? l.prov.settings : null]);
      groups.set(key, [...(groups.get(key) || []), l]);
    }
    let all = [...groups.values()];
    if (s === 2 && !loose) {
      all = all.filter((g) => g.length >= RUNS || void g.forEach((l) => out(l, "only " + g.length + " of at least " + RUNS + " full runs of " + l.prov.host.name + " " + l.prov.host.version)));
    }
    scenes[s] = all.map((g) => ({
      host: g[0].prov.host, machine: g[0].prov.machine, engineSha: g[0].prov.engineSha, harnessSha: g[0].prov.harnessSha,
      logs: g.map((l) => ({ log: l.name, date: l.prov.date, head: l.prov.head, load: l.prov.load, quiet: l.prov.quiet })),
      ...(s === 2 ? analyseCalls(g, loose) : analyseCounts(s, g, loose))
    }));
  }
  const one = given.has(1) ? analyseAb(ab, loose) : null;
  if (abOut.length !== 0) {                                                              // left out, but a mailbox arm that failed there is a finding all the same
    const more = analyseAb(abOut, loose);
    one.invalid.push(...more.invalid);
    one.engineFindings.push(...more.engineFindings);
  }
  const empty = [...given].sort().filter((s) => (s === 1 ? one.groups.length === 0 : !scenes[s].some((g) => g.counts)));
  return { loose, left, invalid, findings, one, scenes, empty, stop: findings.length !== 0 || (one !== null && one.engineFindings.length !== 0), given: [...given].sort() };
}

// Scenario 2. A run = one log: its value is the median of its rounds, its ratio the median of the ratios round by round.
function analyseCalls(logs, loose) {
  const names = [...new Set([...SCENES[2].arms, ...logs.flatMap((l) => l.runs.map((r) => r.arm))])], arms = {}, rows = {};
  for (const a of names) {
    rows[a] = logs.map((l) => l.runs.filter((r) => r.arm === a).sort((x, y) => x.rep - y.rep));
    arms[a] = { noResult: rows[a].some((r) => r.length === 0) ? "not run" : "" };
    rows[a].forEach((run, i) => {
      for (const r of run) {
        const no = r.valid !== true ? reasonText(r) : !loose && r.result.samples !== CALLS ? r.result.samples + " of " + CALLS + " calls were counted" : "";
        if (no !== "" && arms[a].noResult === "") arms[a].noResult = no + " (run " + (i + 1) + ", round " + (r.rep + 1) + ")";
      }
    });
  }
  const run = (a, get) => rows[a].map((r) => median(r.map((x) => get(x.result))));
  const ratios = (a) => rows[a].map((r, i) => median(r.map((x, j) => x.result.median / rows[REF][i][j].result.median)));
  const not = [];
  for (const [a, what] of [[REF, REF], [AA, "the A/A copy"], [SLOW, "the slow control"]]) if (arms[a].noResult !== "") not.push(what + ": " + arms[a].noResult);
  let aa = null, slow = null;
  if (not.length === 0) {
    aa = ratios(AA);
    slow = ratios(SLOW);
    const i = aa.findIndex((x) => !(x >= LOW && x <= HIGH)), j = slow.findIndex((x) => !(x > HIGH));
    if (i >= 0) not.push("A/A " + exact(aa[i]) + " in run " + (i + 1) + ", outside 0.80 to 1.25");
    if (j >= 0) not.push("slow control " + exact(slow[j]) + " in run " + (j + 1) + ", not above 1.25: a slowdown would not be seen");
  }
  if (not.length === 0) for (const a of names) {
    if (arms[a].noResult !== "") continue;
    const rs = ratios(a), lines = rows[a].flat().map((x) => x.result.lines);
    Object.assign(arms[a], {
      medians: run(a, (x) => x.median), p95: run(a, (x) => x.p95), ratios: rs, lines: [...new Set(lines.map((x) => x.main + " + " + x.worker + " = " + x.total))],
      reading: a === REF ? "" : rs.every((x) => x < LOW) ? a + " ahead" : rs.every((x) => x > HIGH) ? REF + " ahead" : "no clear difference"
    });
  }
  return { rounds: Math.max(...rows[REF].map((r) => r.length)), noResult: not.join("; "), aa, slow, arms, counts: not.length === 0 };
}

// Scenarios 3 to 5: a run = one row. results: those that count; noResult: why there is none.
function analyseCounts(s, logs, loose) {
  const { arms, ways } = SCENES[s], need = loose ? 1 : RUNS, all = logs.flatMap((l) => l.runs), cells = [];
  for (const arm of new Set([...arms, ...all.map((r) => r.arm)])) {
    for (const way of new Set([...ways, ...all.filter((r) => r.arm === arm).map(wayOf)])) {
      const here = all.filter((r) => r.arm === arm && wayOf(r) === way), good = here.filter(isRunRow).map((r) => r.result), cell = { arm, way, results: good, noResult: "" };
      if (here.length === 0) cell.noResult = "not run";
      else if (good.length < need) cell.noResult = "no result (" + good.length + " of at least " + need + " runs)";
      cells.push(cell);
    }
  }
  if (s === 5 && !loose) for (const c of cells) {                                        // no control, no verdict
    const ctl = cells.find((x) => x.arm === c.arm && x.way === "headers");
    if (c.way === "plain" && c.noResult === "" && ctl.noResult !== "") c.noResult = "no result (with the headers, its control: " + ctl.noResult + ")";
  }
  return { cells, counts: cells.some((c) => c.noResult === "") };
}

// --- markdown --------------------------------------------------------------------------------------------
const row = (cells) => "| " + cells.join(" | ") + " |";
const table = (head, rows) => [row(head), "|" + head.map(() => "---|").join(""), ...rows.map(row), ""].join("\n");
function comma(n) { return String(n).replace(/\B(?=(\d{3})+$)/g, ","); }
const msText = (x) => (x < 1 ? (x * 1000).toPrecision(3) + " us" : x.toPrecision(3) + " ms"), mbText = (x) => (x / 1048576).toFixed(1) + " MB";
const SMALL = 8 * 1048576;                 // a growth below it is the harness's own loop as much as a library's
const x2 = (x) => x.toFixed(2), exact = (x) => String(Number(x.toFixed(4)));            // exact: beside a threshold
const range = (xs, text) => text(Math.min(...xs)) + " .. " + text(Math.max(...xs));
const span = (xs, text) => (Math.min(...xs) === Math.max(...xs) ? text(xs[0]) : range(xs, text));   // one number = the same in every run
const grown = (xs) => (Math.max(...xs) < SMALL ? "under 8 MB" : span(xs, (x) => (x < SMALL ? "under 8 MB" : mbText(x))));
// A library's text as it came, as code: only a line break and a "|" cannot stand in a cell.
export function quote(text) {
  const t = text.replace(/\r?\n/g, " ").replace(/\|/g, "\\|"), ticks = "`".repeat(Math.max(0, ...(t.match(/`+/g) || []).map((x) => x.length)) + 1);
  return t.trim() === "" ? "(an empty text)" : ticks + (/^`|`$/.test(t) ? " " + t + " " : t) + ticks;
}
// The same in every run: the text. Else each text with its number of runs.
function each(results, text) {
  const n = new Map();
  for (const r of results) n.set(text(r), (n.get(text(r)) || 0) + 1);
  return n.size === 1 ? [...n.keys()][0] : [...n].map(([t, k]) => t + " in " + k + " of " + results.length + " runs").join("; ");
}
const withText = (said, text) => said + (text === null ? "" : ": " + quote(text));
const LIVE = "\"Lossless\" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix.";
const POLLS = "ringbuf.js has no wake-up, so rb's consumer polls: its CPU per record includes empty polls, and its user pays them while nothing arrives.";
const LOST_WAKE = "Where sabcom's error is a \"Write timeout\": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.";
const NO_JOB = "A scenario that is not what a library is made for is no defeat of that library.";
const NOTES = {
  1: [POLLS, "A mailbox lane has no batch push: rb-batch and sab-batch have no counterpart on it.", LOST_WAKE,
    "In FR rb's consumer pops in the application's own 4 ms loop, as the mailbox drains there; sabcom's consumer wakes by itself in both cells, as its API does.",
    "sab-sync and sab-sync-batch call writeSync() on the main thread. Node allows that; a browser's main thread can only use sab and sab-batch.",
    "Bytes per record contain the harness's own loop and V8's warm-up, in every arm.", LIVE, NO_JOB],
  2: ["The ratio is to lw-call within a run: the median of the ratios round by round. \"ahead\" needs every run outside 0.80 to 1.25, the band the A/A copy must stay in.",
    "Lines of code: page + worker, without blank and comment lines, imports included, in the files the run used. With one file for both threads all of them count for the page.", "One call at a time, one every 5 ms: this says nothing about many calls at once.", LOST_WAKE, NO_JOB],
  3: ["The worker is blocked for 6 s and then reads on. A single number: the same in every run; else the lowest and the highest.",
    "comlink awaits one call per record. Such a call is never refused: it stays pending, and nobody is told.",
    "\"never refused\": nothing holds the producer back, and what it sent waits in memory.", "The 6 s are more than sabcom's default timeout of 5 s, so that its own way of telling the producer is seen.",
    "Memory: the highest sample of the main thread's loop during the stall less the one before it. The producer's own loop is in every number: an arm that refuses every record reads the same growth as mb-shared and rb, an open call almost none. Small values are not a library's and do not compare; memory allocated before the stall is not counted. So a growth below 8 MB reads \"under 8 MB\"; the numbers are in the log and in --json.", POLLS, LOST_WAKE, LIVE, NO_JOB],
  4: ["Way a: the owner calls terminate() and starts a new worker at once. Way b: the worker calls close() on itself and tells nobody; no new one is started.",
    "Way a: the mailbox is drained every 4 ms, so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring. postMessage, sabcom and Comlink wake by themselves.",
    "Way a: whether the producer is told rests on one record, offered after terminate().",
    "Error: what a library's own call threw or rejected with, or its worker threw, before the worker's end or after the new worker's start. The producer stops there and nothing is run again; on a mailbox arm it is a finding about the engine.",
    "Lost: taken and never delivered, counted by record id. An id that both workers got counts for the first, and as twice. A damaged record counts as lost as well, because its id cannot be trusted. A ring in shared memory keeps its read position there, so a new worker can read on.",
    LIVE + " CAP is 16,384 here, and mb-shared and mb-transfer never switch: one path, so more than CAP lost would be a finding.", "The producer's end of a lane cannot know that a thread has died without teardown; \"not told\" is said of every arm alike.", POLLS, LOST_WAKE, NO_JOB],
  5: ["works: everything arrived, whole, once and in order, and every call and write was answered, in every run. refuses: an error, quoted. breaks: no error, and not everything went like that within 10 s.",
    "mb-auto is lite-worker's default; mb-shared insists on shared memory, mb-transfer never uses it. lw-call and comlink make 100 calls, the others move 1,000 records.", LOST_WAKE, LIVE, NO_JOB]
};
const COST = "Cost to adopt has no log: `node bench/compare/size.mjs --engine <abs> --libs <abs> --esbuild <abs>` prints its table. Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, " +
  "lite-worker an ESM one only; the sizes are of the ESM build of each.";
const WAY = { a: "a: terminate(), a new worker", b: "b: close(), no new worker", headers: "with the headers", plain: "without them" };

const HEADS = {
  3: ["Taken before the first refusal", "How the producer was told", "Taken during the stall", "Still pending", "Delivered", "Taken, never delivered", "Twice", "Damaged", "In order"],
  4: ["Taken", "Delivered by the first worker", "by the second", "Lost", "Twice", "Damaged", "In order", "What told the producer", "The same channel again", "Error"],
  5: ["Result", "Arrived", "Twice", "Damaged", "In order", "lite-worker's mode", "Error"]
};
const MEMORY = ["Growth of RSS", "V8 heap", "external"];
const order = (rs) => each(rs, (r) => (r.inOrder ? "yes" : "no"));
const CELLS = {
  3: (rs, node) => {
    const n = (get) => span(rs.map(get), comma), refused = rs.filter((r) => r.firstRefusal !== null).map((r) => r.firstRefusal), never = rs.length - refused.length;
    const first = never === rs.length ? "never refused" : never === 0 ? span(refused, comma) : span(refused, comma) + " in " + refused.length + " of " + rs.length + " runs; never refused in " + never;
    const mem = (k) => (rs.some((r) => r.mem === null) ? "not measured" : grown(rs.map((r) => r.mem[k])));
    return [first, each(rs, (r) => withText(r.told, r.error)), n((r) => r.taken), n((r) => r.pending), n((r) => r.delivered), n((r) => Math.max(0, r.taken - r.delivered)), n((r) => r.twice),
      n((r) => r.damaged), order(rs), ...(node ? [mem("rss"), mem("heap"), mem("external")] : [])];
  },
  4: (rs) => [...["taken", "first", "second", "lost", "twice", "damaged"].map((k) => span(rs.map((r) => r[k]), comma)), order(rs), each(rs, (r) => withText(r.told, r.toldText)), each(rs, (r) => withText(r.again, r.againText)), each(rs, (r) => (r.error === null ? "none" : r.error.when + ": " + quote(r.error.text)))],
  5: (rs) => [each(rs, (r) => r.verdict), each(rs, (r) => comma(r.moved) + " of " + comma(r.asked) + (r.unanswered > 0 ? ", " + comma(r.unanswered) + " not answered" : "")), each(rs, (r) => (r.twice === undefined ? "not recorded" : comma(r.twice))), span(rs.map((r) => r.damaged), comma), order(rs), each(rs, (r) => r.mode || "does not say"), each(rs, (r) => (r.error === null ? "none" : quote(r.error)))]
};

function callsText(g) {
  if (g.noResult !== "") return "**No result on this host: " + g.noResult + ".**\n";
  const shown = Object.keys(g.arms).filter((a) => a !== AA && a !== SLOW), rest = (text) => [text, text, text, text];
  return "Rounds in each run: " + g.rounds + ". Each range is the lowest and highest run value. A/A copy " + range(g.aa, x2) + ", slow control " + range(g.slow, x2) + "\n\n" +
    table(["Arm", "Median, call to reply", "95th percentile", "Ratio to lw-call", "Reading", "Lines of code"], [
      ...shown.map((a) => {
        const v = g.arms[a];
        if (v.noResult !== "") return [a, v.noResult === "not run" ? v.noResult : "no result (" + v.noResult + ")", ...rest(v.noResult === "not run" ? "not run" : "no result")];
        return [a, range(v.medians, msText), range(v.p95, msText), a === REF ? "1" : range(v.ratios, x2), a === REF ? "the reference" : v.reading, v.lines.join(" or ")];
      }),
      ...Object.entries(NOT_ITS_JOB[2]).map(([who, why]) => [who, "not its job (" + why + ")", ...rest("not its job")])
    ]);
}

function countsText(s, g) {
  const node = s === 3 && g.host.kind === "node", head = [...HEADS[s], ...(node ? MEMORY : [])], byWay = SCENES[s].ways[0] !== null;
  return table(["Arm", ...(byWay ? [s === 4 ? "Way" : "Page"] : []), "Runs", ...head], g.cells.map((c) => [
    c.arm, ...(byWay ? [WAY[c.way] || String(c.way)] : []), c.results.length,
    ...(c.noResult === "" ? CELLS[s](c.results, node) : [c.noResult, ...head.slice(1).map(() => (c.noResult === "not run" ? "not run" : "no result"))])
  ]));
}

export function markdown(a) {
  const out = [], list = (xs) => xs.map((x) => "- " + x).join("\n") + "\n";
  if (a.loose) out.push("**NOT A RESULT: made with --smoke, to check the harness.**\n");
  if (a.findings.length !== 0) {
    out.push("**STOP, AN ENGINE FINDING: a mailbox arm lost more than it may, repeated, damaged or reordered records, gave an error, or gave no result.**\n\n" +
      list(a.findings.map((f) => "scenario " + f.scenario + ", " + f.spot + ", run " + (f.rep + 1) + ": " + f.text + " (" + f.log + ", engine " + String(f.engineSha).slice(0, 8) + ")")));
  }
  for (const s of a.given) {
    if (s === 1) out.push("# 1. A steady stream of small records\n", markdownAb(a.one));
    else {
      out.push("# " + s + ". " + SCENES[s].title + "\n");
      for (const g of a.scenes[s]) {
        out.push("## " + g.host.name + " " + g.host.version + ", " + g.machine.cpu + ", " + g.machine.os + "\n");
        out.push("Engine " + g.engineSha.slice(0, 8) + ", harness " + g.harnessSha.slice(0, 8) + (s === 2 ? "." : ". Counts, not timings: the host need not be quiet.") + "\n");
        out.push(table(["Run", "Log", "Started", "HEAD", "load1", "Host"], g.logs.map((l, i) => [s === 2 ? i + 1 : "log " + (i + 1), l.log, l.date || "not recorded",
          String(l.head || "unknown").slice(0, 7), Array.isArray(l.load) ? l.load[0].toFixed(2) : "not recorded", l.quiet || "unknown"])));
        out.push(s === 2 ? callsText(g) : countsText(s, g));
      }
      if (a.scenes[s].length === 0) out.push("**No table: no run counts.**\n");
    }
    out.push("Read with the tables of scenario " + s + ":\n\n" + list(NOTES[s]));
  }
  out.push("# 6. Cost to adopt\n", COST + "\n");
  const at = (x) => x.log + (x.scenario === null ? "" : " (scenario " + x.scenario + ")");
  if (a.left.length !== 0) out.push("# Logs left out\n\n" + list(a.left.map((l) => at(l) + ": " + l.why.join("; "))));
  if (a.invalid.length !== 0) out.push("# Invalid runs of scenarios 2 to 5, in all logs given\n\n" + list(a.invalid.map((x) => at(x) + ": " + x.spot + " run " + (x.rep + 1) + ": " + x.reason)));
  if (a.given.length === 0) out.push("**No table: no log could be used.**\n");
  else if (a.empty.length !== 0) out.push("**Nothing counts in scenario " + a.empty.join(", ") + ".**\n");
  return out.join("\n");
}

function main(argv) {
  const files = [], opt = { json: false, smoke: false }, usage = "usage: node bench/compare/report.mjs <log.jsonl ...> [--json] [--smoke]\n";
  for (const a of argv) {
    if (a === "--json" || a === "--smoke") opt[a.slice(2)] = true;
    else if (a.startsWith("--")) { process.stderr.write("report.mjs: unknown option " + a + "\n" + usage); return 2; }
    else files.push(a);
  }
  if (files.length === 0) { process.stderr.write(usage); return 2; }
  const logs = [];
  for (const f of files) {
    try { logs.push({ name: f.split("/").pop(), text: readFileSync(f, "utf8") }); } catch (e) { process.stderr.write("report.mjs: " + e.message + "\n"); return 2; }
  }
  const a = analyse(logs, opt.smoke);
  process.stdout.write((opt.json ? JSON.stringify(a, null, 1) : markdown(a)) + "\n");
  return a.stop || a.given.length === 0 || a.empty.length !== 0 ? 1 : 0;
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) process.exitCode = main(process.argv.slice(2));
