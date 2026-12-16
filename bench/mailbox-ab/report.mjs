// Raw logs in, tables out: the rules of PREREG ("Statistic", "What counts as no result", "P4") and nothing
// else. Every number printed comes from the logs given; a run that is left out is named with its reason.
//
//   node report.mjs <run.jsonl ...> [--json] [--smoke]
//
// --smoke also takes smoke, partial and PRELIMINARY logs; the output then says that it is no result.
// Exit: 0 a table was made; 1 no run could be used, or STOP: a mailbox arm failed; 2 usage.
import { readFileSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { ALLOC_FLOOR, CELLS, DIR_NAME } from "./cells.mjs";
import { CONTROLS, PAGE_CONTROLS } from "./controls.mjs";

const REF = "mb-shared", AA = "mb-shared-aa", SLOW = "mb-shared-slow", PAD = "mb-shared-pad", IDLE = "idle", LIGHT = "-light";
const onMailbox = (arm) => arm.startsWith("mb-") || arm === IDLE;
// A log of another harness (bench/compare) also has, in its first line, libs: { <name>: { npm, version, sha256, arms } }, the packages its
// arms need, and notItsJob: { <name>: why }, who is not in the plan because the cells are not what it is for.
const LOW = 0.90, HIGH = 1.10, KEPT_UP = 0.95, RUNS = 3;
const P4_FASTER = 1.15, P4_LOW = 0.95, P4_HIGH = 1.05;

// --- metrics: get(row) -> number. slow = where the slow control must land; only records/s and the CPU of the whole
// process have it, and only they carry rules 2 and 3, a ratio and a reading (PREREG C3). more = higher is better. flat = not in FR.
// worst = a run's value is the largest of its rounds, not the median.
// The idle arm has no records: what it costs is spread over the records that were due (C11).
const records = (r) => (r.arm === IDLE ? r.due : r.delivered);
const per = (us) => (r) => us(r) * 1000 / records(r);
const perM = (n) => (r) => n(r) * 1e6 / records(r);
const PAUSE = {                            // C21; a log of an older harness has no such field
  key: "pause", name: "longest pause of the producer, worst round", flat: true, worst: true, get: (r) => (Number.isFinite(r.pauseMs) ? r.pauseMs : NaN),
  text: (x) => (Number.isFinite(x) ? x.toFixed(1) + " ms" : "not known")
};
const NODE_METRICS = [
  { key: "rate", name: "records/s", get: (r) => r.rate, more: true, slow: "below", text: rateText },
  { key: "cpuProcess", name: "CPU per record, whole process", get: per((r) => r.cpu.processUs), slow: "above", cpu: true, text: nsText },
  { key: "cpuProducer", name: "CPU per record, producer thread", get: per((r) => r.cpu.producerUs), cpu: true, text: nsText },
  { key: "cpuConsumer", name: "CPU per record, consumer thread", get: per((r) => r.cpu.consumerUs), cpu: true, text: nsText }
];
for (const side of ["producer", "consumer"]) {
  for (const kind of ["minor", "major", "incremental", "weakcb"]) {
    NODE_METRICS.push({ key: "gc-" + side + "-" + kind, name: "GC events per million records, " + side + ", " + kind, get: perM((r) => r.gc[side][kind]), text: countText });
  }
  NODE_METRICS.push({
    key: "alloc-" + side, name: "bytes allocated per record, " + side, get: (r) => r.alloc[side] / records(r),
    floor: (r) => ALLOC_FLOOR / records(r), text: (x) => x.toFixed(1) + " B"
  });
}
NODE_METRICS.push(
  { key: "refused", name: "refusals per run", get: (r) => r.refused, text: countText },
  { key: "backlog", name: "largest backlog, records", get: (r) => r.backlog, text: countText },
  { key: "memory", name: "growth of peak memory", get: (r) => r.mem.growth / 1048576, text: (x) => x.toFixed(1) + " MB" },
  PAUSE
);
const BROWSER_METRICS = [
  NODE_METRICS[0],
  { key: "longFrames", name: "long frames per run", get: (r) => r.frames.count, text: countText },
  { key: "longestFrame", name: "longest frame gap", get: (r) => r.frames.longest, text: (x) => x.toFixed(1) + " ms" },
  PAUSE
];
function rateText(x) { return x >= 1e6 ? (x / 1e6).toPrecision(3) + "M" : x >= 1e3 ? (x / 1e3).toPrecision(3) + "K" : x.toPrecision(3); }
function nsText(x) { return x >= 1000 ? (x / 1000).toPrecision(3) + " us" : x.toPrecision(3) + " ns"; }
function countText(x) { return Number.isInteger(x) ? String(x) : x >= 100 ? String(Math.round(x)) : x.toPrecision(3); }
const x2 = (x) => (!Number.isFinite(x) ? String(x) : x > 0 && x < 0.1 ? x.toPrecision(2) : x.toFixed(2));
const exact = (x) => (Number.isFinite(x) ? String(Number(x.toFixed(4))) : String(x));   // beside a threshold
const range = (xs, text) => text(Math.min(...xs)) + " .. " + text(Math.max(...xs));

export function median(xs) {
  const s = [...xs].sort((a, b) => a - b), m = s.length >> 1;
  return s.length === 0 ? NaN : s.length % 2 === 1 ? s[m] : s[m - 1] === s[m] ? s[m] : (s[m - 1] + s[m]) / 2;
}
// 0 against 0 is the same; anything against 0 is not.
const ratioOf = (a, b) => (b === 0 ? (a === 0 ? 1 : Infinity) : a / b);
const outside = (x, lo, hi) => !(x >= lo && x <= hi);
const reasonText = (row) => row.reasons.map((r) => r.text).join("; ") || "invalid";

// --- one log ---------------------------------------------------------------------------------------------
export function readLog(text, name) {
  const log = { name, prov: null, controls: [], rounds: [], runs: [], end: null, broken: "" };
  const lines = text.split("\n").filter((l) => l.trim() !== "");
  for (let i = 0; i < lines.length; i++) {
    let x;
    try { x = JSON.parse(lines[i]); } catch { log.broken = "line " + (i + 1) + " is not JSON"; break; }
    if (i === 0) {
      if (x.type !== "provenance") { log.broken = "the first line is not the provenance"; break; }
      log.prov = x;
    } else if (x.type === "control") log.controls.push(x);
    else if (x.type === "round") log.rounds.push(x);
    else if (x.type === "run") log.runs.push(x);
    else if (x.type === "end") log.end = x;
  }
  if (log.prov === null && log.broken === "") log.broken = "empty";
  return log;
}

// Why this run does not count; [] = it does. loose = --smoke.
export function leaveOut(log, loose) {
  if (log.broken !== "") return ["unreadable: " + log.broken];
  const p = log.prov, why = [];
  if (log.end === null) why.push("not finished: no end line");
  else if (log.end.harnessSha !== p.harnessSha) why.push("void: the harness changed during the run");
  // A row of another engine than the one the first line names; a valid mailbox row that names none is not proven either.
  const other = [...log.controls, ...log.runs].filter((r) => (r.engineSha ? r.engineSha !== p.engineSha : r.valid && onMailbox(r.arm)));
  if (other.length !== 0) why.push("void: " + other.length + " rows ran on another engine than " + String(p.engineSha).slice(0, 8) + " (" + String(other[0].engineSha).slice(0, 8) + ")");
  const libs = Object.values(p.libs || {}), libOf = (r) => libs.find((l) => l.arms.includes(r.arm));      // the same for the package of an arm
  const strange = [...log.controls, ...log.runs].filter((r) => { const l = libOf(r); return r.libSha ? !l || r.libSha !== l.sha256 : r.valid && l !== undefined; });
  if (strange.length !== 0) why.push("void: " + strange.length + " rows ran on another package than the first line names (" + strange[0].arm + ": " + String(strange[0].libSha).slice(0, 8) + ")");
  const want = new Set(), got = new Set();
  for (const c of p.plan) for (const a of c.arms) for (let r = 0; r < p.settings.rounds; r++) want.add(c.cell + " " + c.dir + " " + a + " round " + r);
  let odd = 0;
  for (const r of log.runs) {
    const k = r.cell + " " + r.dir + " " + r.arm + " round " + r.round;
    if (!want.has(k) || got.has(k)) odd++;
    got.add(k);
  }
  if (got.size - odd < want.size || odd !== 0) why.push("incomplete: " + [...want].filter((k) => !got.has(k)).length + " runs missing, " + odd + " unexpected or repeated");
  const need = p.host.kind === "node" ? CONTROLS : PAGE_CONTROLS;                        // rule 4
  for (const dir of p.settings.dirs) {
    for (const name of need) {
      const c = log.controls.filter((x) => x.control === name && x.dir === dir);
      if (c.length !== 1) why.push("void: control " + name + " " + dir + " was not run once");
      else if (c[0].caught !== true) why.push("void: control " + name + " " + dir + " was not caught (" + c[0].reason + ")");
    }
  }
  if (loose) return why;
  for (const s of p.plan) {                                                              // C16: the two are published together
    const twin = s.cell.endsWith(LIGHT) ? s.cell.slice(0, -LIGHT.length) : s.cell + LIGHT;
    if (CELLS.some((c) => c.id === twin) && !p.plan.some((x) => x.cell === twin && x.dir === s.dir)) why.push(s.cell + " " + s.dir + " without " + twin + ": the two are published together");
  }
  if (p.smoke) why.push("a smoke run");
  else if (!p.full) why.push("not a full run");
  if (p.quiet !== "quiet") why.push("PRELIMINARY: host " + p.quiet + " (" + p.quietWhy + ")");
  const isBusy = (x) => !Array.isArray(x.busy) || x.busy.length !== 0, what = (x) => (Array.isArray(x.busy) ? x.busy[0] : "not recorded");
  const busy = log.rounds.filter(isBusy);
  if (busy.length !== 0) why.push("PRELIMINARY: another busy node in round " + busy.map((r) => r.round + 1).join(", ") + " (" + what(busy[0]) + ")");
  if (log.end !== null && isBusy(log.end)) why.push("PRELIMINARY: another busy node at the end (" + what(log.end) + ")");
  // C13: hidden at any moment, between two runs too. A log that does not say so is not proven.
  if (p.host.kind !== "node" && ((log.end !== null && log.end.hides !== 0) || log.runs.some((r) => r.reasons.some((x) => x.kind === "hidden")))) why.push("the tab was hidden during the run");
  if (log.rounds.length !== p.settings.rounds) why.push("PRELIMINARY: the busy-node check ran in " + log.rounds.length + " of " + p.settings.rounds + " rounds");
  return why;
}

// --- one cell and direction over the runs that count -----------------------------------------------------
function analyseCell(runs, spot, metrics, primaryKey, paced) {
  const rows = runs.map((log) => {
    const by = {};
    for (const a of spot.arms) by[a] = log.runs.filter((r) => r.cell === spot.cell && r.dir === spot.dir && r.arm === a).sort((x, y) => x.round - y.round);
    return by;
  });
  // Rule 1: one bad run anywhere, and the arm has no result here.
  const bad = {}, behind = {};                                                          // behind[arm]: { sure, share, text }
  for (const a of spot.arms) {
    for (let i = 0; i < runs.length; i++) {
      for (const r of rows[i][a]) {
        if (!r.valid) { if (!bad[a]) bad[a] = reasonText(r) + " (run " + (i + 1) + ", round " + (r.round + 1) + ")"; continue; }
        if (!r.due || a === IDLE) continue;                                             // rule 5, by time (C10)
        // [at least, at most] records in time. 95% inside that gap is neither a pass nor a fail: the stamps cannot tell.
        const [lo, hi] = Array.isArray(r.onTime) ? r.onTime.map((x) => x / r.due) : [0, 1];
        if (lo >= KEPT_UP) continue;
        const sure = hi < KEPT_UP, pct = (x) => Math.floor(x * 1000) / 10 + "%", old = behind[a];
        if (old && (old.sure !== sure ? old.sure : old.share <= hi)) continue;   // the worst one is named
        behind[a] = { sure, share: hi, text: sure ? "did not keep up (" + pct(hi) + " of the records due were there in time)"
          : "may or may not have kept up (" + pct(lo) + " to " + pct(hi) + " of the records due were there in time)" };
      }
    }
  }
  const out = { cell: spot.cell, dir: spot.dir, primary: primaryKey, invalid: bad, behind, metrics: [], p4: null };

  for (const m of metrics) {
    if (m.flat && paced) continue;
    const usable = (a) => spot.arms.includes(a) && !bad[a];
    const values = (a) => rows.map((by) => (m.worst ? Math.max(...by[a].map(m.get)) : median(by[a].map(m.get))));
    const below = (a) => m.floor ? rows.map((by) => median(by[a].map(m.get)) < median(by[a].map(m.floor))) : rows.map(() => false);
    const ratios = (a) => rows.map((by) => median(by[a].map((r, i) => ratioOf(m.get(r), m.get(by[REF][i])))));
    const pace = paced && m.key === "rate";                                             // C4: the rate is the offered one
    const ratio = m.slow !== undefined && !pace;
    const res = { key: m.key, name: m.name, ratio, pace, noResult: "", aa: null, slow: null, arms: {} };
    out.metrics.push(res);

    if (ratio) {
      const why = (a) => (bad[a] ? bad[a] : "not run");
      const late = (a) => m.cpu === true && behind[a] !== undefined;
      if (!usable(REF)) res.noResult = bad[REF] ? "mb-shared: " + bad[REF] : "mb-shared was not run";
      else {
        if (late(REF)) res.noResult = "mb-shared " + behind[REF].text;
        else if (!usable(AA)) res.noResult = "no A/A copy: " + why(AA);                 // rule 2
        else if (late(AA)) res.noResult = "the A/A copy " + behind[AA].text;
        else {
          res.aa = ratios(AA);
          const i = res.aa.findIndex((x) => outside(x, LOW, HIGH));
          if (i >= 0) res.noResult = "A/A " + exact(res.aa[i]) + " in run " + (i + 1);
        }
        let no = "";                                                                    // rule 3
        if (!usable(SLOW)) no = "no slow control: " + why(SLOW);
        else if (late(SLOW)) no = "the slow control " + behind[SLOW].text;
        else {
          res.slow = ratios(SLOW);
          const i = res.slow.findIndex((x) => !(m.slow === "below" ? x < LOW : x > HIGH));
          if (i >= 0) no = "slow control " + exact(res.slow[i]) + " in run " + (i + 1) + ": a slowdown would not be seen";
        }
        if (no !== "") res.noResult += (res.noResult ? "; " : "") + no;
      }
    }

    for (const a of spot.arms) {
      if (bad[a]) { res.arms[a] = { noResult: bad[a] }; continue; }
      if (res.noResult !== "") { res.arms[a] = { noResult: res.noResult }; continue; }
      if (a === IDLE && m.key === "rate") { res.arms[a] = { text: "no records", medians: [], ratios: null, reading: "", note: "" }; continue; }
      const v = { medians: values(a), below: below(a), ratios: null, reading: "", note: "" };
      const share = behind[a] === undefined ? "" : behind[a].text;
      res.arms[a] = v;
      v.text = v.below.every(Boolean) ? "below what the counter can see"
        : v.below.some(Boolean) ? "below what the counter can see .. " + m.text(Math.max(...v.medians)) : range(v.medians, m.text);
      if (pace) { v.reading = share || "kept up"; continue; }
      if (m.cpu && share !== "") { v.note = share; continue; }
      if (a === IDLE) { if (ratio) v.note = "it sends nothing; per record due"; continue; }     // C11: never in a ratio
      if (!ratio || a === REF) continue;
      const rs = ratios(a);
      if (!rs.every(Number.isFinite)) { v.note = "mb-shared: 0"; continue; }
      v.ratios = rs;
      v.reading = reading(a, Math.min(...rs), Math.max(...rs), m.more);
    }
  }

  if (spot.arms.includes(PAD)) {                                                        // P4
    const rate = out.metrics.find((m) => m.key === "rate"), pad = rate.arms[PAD];
    const aa = rate.aa === null ? -1 : rate.aa.findIndex((x) => outside(x, P4_LOW, P4_HIGH));
    if (pad.noResult) out.p4 = { ratios: null, verdict: "no result (" + pad.noResult + ")" };
    else if (aa >= 0) out.p4 = { ratios: pad.ratios, verdict: "no result (A/A " + exact(rate.aa[aa]) + " in run " + (aa + 1) + ", outside 0.95 to 1.05)" };
    else out.p4 = { ratios: pad.ratios, verdict: pad.ratios.every((x) => x >= P4_FASTER) ? "matters" : "does not matter" };
  }
  return out;
}

function reading(arm, lo, hi, more) {
  const mailbox = arm.startsWith("mb-") ? REF : "mailbox", other = arm.startsWith("pm-") ? "postMessage" : arm;
  if (hi < LOW) return (more ? mailbox : other) + " ahead";
  if (lo > HIGH) return (more ? other : mailbox) + " ahead";
  return "no clear difference";
}

// The cells in the order of the tables: a "-light" one directly after its full one, direction by direction (C16).
function inOrder(plan) {
  const lightOf = (s) => plan.filter((x) => x.cell === s.cell + LIGHT && x.dir === s.dir);
  const after = new Set(plan.flatMap(lightOf));
  return plan.filter((s) => !after.has(s)).flatMap((s) => [s, ...lightOf(s)]);
}

// --- all logs --------------------------------------------------------------------------------------------
export function analyse(logs, loose) {
  const left = [], groups = new Map(), invalid = [], ids = new Set();
  for (const log of logs) {
    for (const r of log.runs) if (!r.valid) invalid.push({ log: log.name, cell: r.cell, dir: r.dir, arm: r.arm, round: r.round, reason: reasonText(r), kinds: r.reasons.map((x) => x.kind) });
    const why = leaveOut(log, loose);
    if (log.prov !== null) {
      if (ids.has(log.prov.id)) why.push("given twice");
      ids.add(log.prov.id);
    }
    if (why.length !== 0) { left.push({ log: log.name, why }); continue; }
    const p = log.prov;
    const key = JSON.stringify([p.host.kind, p.host.name, p.host.version, p.machine, p.engineSha, p.harnessSha, p.settings, p.plan, p.libs, p.notItsJob]);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(log);
  }
  const bad = new Set(["lost", "repeated", "reordered", "damaged", "late", "count", "total", "timeout", "crash", "empty", "stuck"]);   // a lane that takes nothing, sticks, stops delivering or dies included
  return {
    loose, left, invalid, engineFindings: invalid.filter((x) => onMailbox(x.arm) && x.kinds.some((k) => bad.has(k))),
    groups: [...groups.values()].map((runs) => {
      const p = runs[0].prov, metrics = p.host.kind === "node" ? NODE_METRICS : BROWSER_METRICS;
      return {
        host: p.host, machine: p.machine, engineSha: p.engineSha, harnessSha: p.harnessSha, libs: p.libs || {}, notItsJob: p.notItsJob || {}, settings: { rounds: p.settings.rounds, ms: p.settings.ms, burn: p.settings.burn },
        complete: runs.length >= RUNS, runs: runs.map((l) => ({ log: l.name, date: l.prov.date, head: l.prov.head, load: [l.prov.load[0], l.end.load[0]], quiet: l.prov.quiet })),
        cells: inOrder(p.plan).map((spot) => {
          const paced = p.settings.cells.find((c) => c.id === spot.cell).load === "paced";
          return analyseCell(runs, spot, metrics, !paced ? "rate" : p.host.kind === "node" ? "cpuProcess" : "longFrames", paced);
        })
      };
    })
  };
}

// --- markdown --------------------------------------------------------------------------------------------
const row = (cells) => "| " + cells.join(" | ") + " |";
const table = (head, rows) => [row(head), "|" + head.map(() => "---|").join(""), ...rows.map(row), ""].join("\n");
// C2, C11, C14, C16: what the numbers cannot say by themselves; printed in every report.
const NOTES = [
  "An unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped. That favours postMessage.",
  "In SC an unbounded producer has stopped long before the end, while a mailbox producer keeps trying again on FULL; its CPU includes that.",
  "A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy that a postMessage consumer does not pay for.",
  "The winner on full-size records can depend on how much of a record the consumer reads: every word in a \"-full\" cell, 1 word of 16 (one per 64 bytes) in the \"-full-light\" cell after it. Quote the two together, never one alone.",
  "In the \"-light\" cells 15 of 16 words of a record are written but not checked.",
  "Writing the payload, and in the \"-full\" cells reading it, is a large part of the cost of a full-size record, for every arm.",
  "pm-clone-window's producer polls for acknowledgements; its user would wake on them. In Firefox this understates the arm.",
  "Long frames of bounded arms include the harness's retry loop.",
  "records/s of a flat-out shared lane depends on how often its consumer runs dry: a slightly slower consumer can make the lane faster.",
  "The longest pause of the producer is the largest of a run's rounds, not their median. For an unbounded arm it includes the time after its cap.",
  "FR: a part of the CPU per record is the two 4 ms loops, which the idle row shows. Nothing is subtracted, so the ratios there are pulled towards 1."
];
const hidden = (a) => a === AA || a === SLOW || a === PAD;        // they are controls, or P4's

export function markdown(a) {
  const out = [];
  if (a.loose) out.push("**NOT A RESULT: made with --smoke, to check the harness.**\n");
  if (a.engineFindings.length !== 0) out.push("**STOP, AN ENGINE FINDING: a mailbox arm lost or damaged records, took none, got stuck, stopped delivering, or died.**\n");
  for (const g of a.groups) {
    out.push("## " + g.host.name + " " + g.host.version + ", " + g.machine.cpu + ", " + g.machine.os + "\n");
    out.push("Engine " + g.engineSha.slice(0, 8) + ", harness " + g.harnessSha.slice(0, 8) + ", " + "runs: " + g.runs.length + ", rounds in each: " + g.settings.rounds +
      ", " + g.settings.ms + " ms of sending, burn table " + (g.settings.burn ? g.settings.burn.table : "not recorded") + ". Each range is the lowest and highest run median.\n");
    const libs = Object.values(g.libs);
    if (libs.length !== 0) out.push("Packages: " + libs.map((l) => l.npm + " " + l.version + " (" + l.sha256.slice(0, 8) + "; " + l.arms.join(", ") + ")").join(", ") + ".\n");
    out.push("Read with the tables:\n\n" + NOTES.map((x) => "- " + x).join("\n") + "\n");
    if (!g.complete && !a.loose) out.push("**INCOMPLETE: " + g.runs.length + " of at least " + RUNS + " full runs. Not for publication.**\n");
    out.push(table(["Run", "Log", "Started", "HEAD", "load1 start, end", "Host"], g.runs.map((r, i) => [i + 1, r.log, r.date, r.head.slice(0, 7), r.load.map((x) => x.toFixed(2)).join(", "), r.quiet])));
    for (const c of g.cells) {
      out.push("### " + c.cell + ", " + DIR_NAME[c.dir] + "\n");
      const arms = Object.keys(c.metrics[0].arms), shown = arms.filter((x) => !hidden(x));
      const primary = (m) => (m.key === c.primary ? " (primary)" : "");
      const first = c.metrics.filter((m) => m.ratio || m.pace).sort((x, y) => (y.key === c.primary) - (x.key === c.primary));
      for (const m of first) {
        const label = "**" + m.name + "**" + primary(m);
        if (m.noResult) { out.push(label + ": no result (" + m.noResult + ")\n"); continue; }
        const ctl = [];
        if (m.aa) ctl.push("A/A copy " + range(m.aa, x2));
        if (m.slow) ctl.push("slow control " + range(m.slow, x2));
        if (m.pace) for (const x of [AA, SLOW]) if (arms.includes(x)) ctl.push((x === AA ? "A/A copy " : "slow control ") + (m.arms[x].reading || "no result (" + m.arms[x].noResult + ")"));
        out.push(label + (ctl.length ? " -- " + ctl.join(", ") : "") + "\n");
        const line = (x) => {
          const v = m.arms[x];
          if (v.noResult) return m.pace ? [x, "no result (" + v.noResult + ")", ""] : [x, "no result (" + v.noResult + ")", "", ""];
          return m.pace ? [x, v.text, v.reading] : [x, v.text, v.ratios ? range(v.ratios, x2) : v.note ? "none: " + v.note : "", v.reading];
        };
        out.push(table(m.pace ? ["Arm", m.name, "At the offered rate"] : ["Arm", m.name, "Ratio to mb-shared", "Reading"], [...shown.filter((x) => !m.pace || x !== IDLE).map(line),
          ...Object.entries(g.notItsJob).map(([x, why]) => [x, "not its job (" + why + ")", "", ""].slice(0, m.pace ? 3 : 4))]));
      }
      // Plain ranges, no ratio and no reading; the A/A copy stands beside mb-shared to show the spread (C3).
      const wide = shown.flatMap((x) => (x === REF && arms.includes(AA) ? [REF, AA] : [x]));
      out.push(table(["Metric, no ratio", ...wide.map((x) => (x === AA ? AA + " (A/A copy)" : x))], c.metrics.filter((m) => !first.includes(m)).map((m) =>
        [m.name + primary(m), ...wide.map((x) => { const v = m.arms[x]; return v.noResult ? "no result (" + v.noResult + ")" : v.text + (v.note ? " (" + v.note + ")" : ""); })])));
      const pause = c.metrics.find((m) => m.key === "pause"), rest = arms.filter((x) => x === SLOW || x === PAD);
      if (pause && rest.length !== 0) out.push(PAUSE.name + ", arms without a column: " + rest.map((x) => x + " " + (pause.arms[x].noResult ? "no result" : pause.arms[x].text)).join(", ") + "\n");
    }
    const p4 = g.cells.filter((c) => c.p4 !== null);
    if (p4.length !== 0) {
      out.push("### P4: a slot of a power of two against the same slot + 128 bytes\n");
      out.push(table(["Cell", "Direction", "mb-shared-pad / mb-shared, records/s", "Verdict"], p4.map((c) => [c.cell, DIR_NAME[c.dir], c.p4.ratios ? range(c.p4.ratios, x2) : "", c.p4.verdict])));
      out.push("The \"-light\" cells have no row here: " + PAD + " does not run in them.\n");
    }
  }
  if (a.groups.length === 0) out.push("**No table: no run counts.**\n");
  if (a.left.length !== 0) out.push("## Runs left out\n\n" + a.left.map((l) => "- " + l.log + ": " + l.why.join("; ")).join("\n") + "\n");
  if (a.invalid.length !== 0) out.push("## Invalid runs, in all logs given\n\n" + a.invalid.map((x) => "- " + x.log + ": " + x.cell + " " + x.dir + " " + x.arm + " round " + (x.round + 1) + ": " + x.reason).join("\n") + "\n");
  return out.join("\n");
}

function main(argv) {
  const files = [], opt = { json: false, smoke: false };
  for (const a of argv) {
    if (a === "--json" || a === "--smoke") opt[a.slice(2)] = true;
    else if (a.startsWith("--")) { process.stderr.write("report.mjs: unknown option " + a + "\n"); return 2; }
    else files.push(a);
  }
  if (files.length === 0) { process.stderr.write("usage: node report.mjs <run.jsonl ...> [--json] [--smoke]\n"); return 2; }
  const logs = [];
  for (const f of files) {
    try { logs.push(readLog(readFileSync(f, "utf8"), f.split("/").pop())); } catch (e) { process.stderr.write("report.mjs: " + e.message + "\n"); return 2; }
  }
  const a = analyse(logs, opt.smoke);
  process.stdout.write((opt.json ? JSON.stringify(a, null, 1) : markdown(a)) + "\n");
  return a.groups.length === 0 || a.engineFindings.length !== 0 ? 1 : 0;
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) process.exitCode = main(process.argv.slice(2));
