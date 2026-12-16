// The one command: the five controls, then the rounds, each run in a fresh process. Writes
// <out>/run-<stamp>.jsonl, flushed line by line: provenance, controls, rounds and runs, "end".
//
//   node run.mjs [--engine <abs path>] [--rounds 7] [--cells F1,SC] [--arms ...] [--dirs mw,wm] [--ms 300]
//                [--out <dir>] [--smoke]
//
// Exit: 0 done; 1 a control was not caught, or a run was invalid; 2 usage, or a Node that cannot measure.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync } from "node:fs";
import { cpus, loadavg, release, tmpdir, totalmem, type as osType, arch } from "node:os";
import { isAbsolute, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import v8 from "node:v8";
import { ARMS, loadArm } from "./arms/index.mjs";
import { CELLS, DIRS, ROUNDS, SMOKE_MS, T_MS, burnsOf, cellById, orderOf } from "./cells.mjs";
import { CONTROLS, judgeControl } from "./controls.mjs";

const HERE = fileURLToPath(new URL(".", import.meta.url));
const CHILD = join(HERE, "node-child.mjs");
const BUSY_PCT = 10;
const SILENCE_MS = 60000;                 // a child writes a "." every 5 s while it is alive

export const ENGINE = fileURLToPath(new URL("../../Worker.js", import.meta.url));
export const sha256 = (file) => createHash("sha256").update(readFileSync(file)).digest("hex");

// The files of the harness, relative to this one. A symbolic link is not a file here.
export function harnessFiles() {
  return readdirSync(HERE, { recursive: true, withFileTypes: true }).filter((f) => f.isFile())
    .map((f) => relative(HERE, join(f.parentPath, f.name))).sort();
}
export function harnessSha() {
  const files = harnessFiles();
  const h = createHash("sha256");
  for (const f of files) h.update(f + "\n" + sha256(join(HERE, f)) + "\n");
  return { sha: h.digest("hex"), files };
}

// What this Node lacks for the measurement; "" = nothing.
export function nodeLacks() {
  const lacks = [];
  if (!("total_allocated_bytes" in v8.getHeapStatistics())) lacks.push("v8.getHeapStatistics().total_allocated_bytes");
  if (typeof process.threadCpuUsage !== "function") lacks.push("process.threadCpuUsage()");
  if (typeof Atomics.waitAsync !== "function") lacks.push("Atomics.waitAsync");
  return lacks.join(", ");
}

// The part of a log's first line that does not depend on what runs the records: Node here, a browser in serve.mjs.
export function hostFacts(engine) {
  let head = "unknown";
  try { head = execFileSync("git", ["-C", HERE, "rev-parse", "HEAD"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim(); } catch { /* not a checkout */ }
  const harness = harnessSha();
  return {
    machine: { cpu: cpus()[0].model, cores: cpus().length, memory: totalmem(), os: osType() + " " + release(), arch: arch() },
    load: loadavg(), quiet: process.env.QUIET_LOCK_HOST || "unknown", quietWhy: process.env.QUIET_LOCK_WHY || "not started by quiet-lock",
    head, engine, engineSha: sha256(engine), harnessSha: harness.sha, harnessFiles: harness.files
  };
}

// A sleeping Mac reads as a timeout (LEDGER D10). Ends with this process.
export function stayAwake() {
  if (process.platform !== "darwin") return "none";
  const c = spawn("caffeinate", ["-i", "-w", String(process.pid)], { stdio: "ignore" });
  c.on("error", () => {});
  c.unref();
  return c.pid === undefined ? "none" : "caffeinate -i";
}

// --- one child -------------------------------------------------------------------------------------------
let live = null;
process.on("exit", () => { if (live !== null) live.kill("SIGKILL"); });

// Always resolves with a row. Kills only the process it started.
export function runChild(cfg, opts = {}) {
  return new Promise((resolve) => {
    const env = { ...process.env };
    delete env.NODE_OPTIONS;              // the children run on Node's defaults, new space included
    const child = spawn(process.execPath, [opts.script || CHILD, JSON.stringify(cfg)], { env, stdio: ["ignore", "pipe", "pipe"] });
    live = child;
    let out = "", err = "", timer = 0, killed = "", settled = false;
    const t0 = performance.now();
    const alive = () => {
      clearTimeout(timer);
      timer = setTimeout(() => { killed = "the child was silent for " + (opts.silenceMs || SILENCE_MS) + " ms and was killed"; child.kill("SIGKILL"); },
        opts.silenceMs || SILENCE_MS);
    };
    const done = (code, signal) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (live === child) live = null;
      const head = { type: cfg.control ? "control" : "run", cell: cfg.cell, dir: cfg.dir, arm: cfg.arm, round: cfg.round === undefined ? null : cfg.round };
      if (cfg.control) head.control = cfg.control;
      const fail = (text) => ({ ...head, valid: false, reasons: [{ kind: "crash", text }], engineSha: null });
      const tail = err.replace(/^\.+/, "").trim().slice(-400);
      let row = null;
      if (out.endsWith("\n")) {
        try { row = JSON.parse(out); } catch { /* named below */ }
        if (row === null || typeof row !== "object" || typeof row.valid !== "boolean" || !Array.isArray(row.reasons)) row = fail("the child printed something else: " + out.slice(0, 200));
      } else if (killed !== "") row = fail(killed);
      else if (code !== 0) row = fail("the child ended with " + (signal || "code " + code) + (tail ? ": " + tail : ""));
      else row = fail("the child printed no result" + (out ? ": " + out.slice(0, 200) : ""));
      if (cfg.engineSha && row.engineSha && row.engineSha !== cfg.engineSha) {
        row.valid = false;
        row.reasons.push({ kind: "engine", text: "another engine was loaded: " + row.engineSha.slice(0, 8) });
      }
      row.pid = child.pid;
      row.wallMs = Math.round(performance.now() - t0);
      resolve(row);
    };
    // The line is the result: the child is not needed after it, and is not left to end by itself. On Node 26.8.2 a
    // process.exit() with a worker alive hangs now and then (about 1 in 40 in S64-16K-full, pm-transfer): the
    // platform's shutdown waits for a V8 thread that waits for a GC on the main thread.
    child.stdout.on("data", (d) => { out += d; alive(); if (out.endsWith("\n")) child.kill("SIGKILL"); });
    child.stderr.on("data", (d) => { err = (err + d).slice(-4000); alive(); });
    child.on("error", (e) => { err += e.message; done(1, null); });
    child.on("close", done);
    alive();
  });
}

// The five controls against mb-shared in cell F1, in each direction. -> [{ ...row, caught, reason }]
export async function runControls(dirs, base, log) {
  const rows = [];
  for (const dir of dirs) {
    const cfg = { ...base, cell: "F1", dir, arm: "mb-shared" };
    const ref = { ...(await runChild(cfg)), type: "control-reference" };
    log(ref);
    for (const control of CONTROLS) {
      const row = await runChild({ ...cfg, control });
      Object.assign(row, judgeControl(control, row, ref));
      rows.push(row);
      log(row);
    }
  }
  return rows;
}

// Other node processes at BUSY_PCT or more: not this process, its ancestors or its descendants.
export function busyNodes() {
  let text;
  try { text = execFileSync("ps", ["-Ao", "pid=,ppid=,pcpu=,comm="], { encoding: "utf8" }); } catch { return ["ps failed"]; }
  const procs = new Map();
  for (const line of text.split("\n")) {
    const m = /^\s*(\d+)\s+(\d+)\s+([\d.,]+)\s+(.+)$/.exec(line);
    if (m) procs.set(Number(m[1]), { ppid: Number(m[2]), pct: Number(m[3].replace(",", ".")), name: m[4].trim().split("/").pop() });
  }
  const ours = new Set();
  for (let p = process.pid; p > 1 && procs.has(p) && !ours.has(p); p = procs.get(p).ppid) ours.add(p);
  const below = (pid) => {
    const seen = new Set();
    for (let p = pid; p > 1 && procs.has(p) && !seen.has(p); p = procs.get(p).ppid) { if (p === process.pid) return true; seen.add(p); }
    return false;
  };
  const hits = [];
  for (const [pid, p] of procs) {
    if (p.name === "node" && p.pct >= BUSY_PCT && !ours.has(pid) && !below(pid)) hits.push("node pid " + pid + " " + p.pct + "%");
  }
  return hits;
}

// --- the command -----------------------------------------------------------------------------------------
function usage(msg) {
  process.stderr.write("run.mjs: " + msg + "\nusage: node run.mjs [--engine <abs path>] [--rounds 7] [--cells F1,SC] [--arms mb-shared,...] [--dirs mw,wm] [--ms 300] [--out <dir>] [--smoke]\n");
  process.exit(2);
}

function parse(argv) {
  const o = { engine: ENGINE, rounds: null, cells: null, arms: null, dirs: null, ms: null, out: null, smoke: false };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].slice(2);
    if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i]);
    if (key === "smoke") { o.smoke = true; continue; }
    const v = argv[++i];
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i - 1] + " needs a value");
    o[key] = v;
  }
  const list = (key, all) => {
    if (o[key] === null) return all;
    const want = o[key].split(",");
    for (const x of want) if (!all.includes(x)) usage("--" + key + ": no '" + x + "' (one of " + all.join(", ") + ")");
    return all.filter((x) => want.includes(x));
  };
  const whole = (key, def, min) => {
    if (o[key] === null) return def;
    const n = Number(o[key]);
    if (!Number.isInteger(n) || n < min) usage("--" + key + " must be an integer >= " + min);
    return n;
  };
  o.cells = list("cells", CELLS.map((c) => c.id));
  o.arms = list("arms", Object.keys(ARMS));
  o.dirs = list("dirs", DIRS);
  o.rounds = whole("rounds", o.smoke ? 1 : ROUNDS, 1);
  o.ms = whole("ms", o.smoke ? SMOKE_MS : T_MS, 20);
  if (!isAbsolute(o.engine)) usage("--engine must be an absolute path");
  if (!existsSync(o.engine)) usage("--engine: no such file " + o.engine);
  return o;
}

async function main() {
  const o = parse(process.argv.slice(2));
  const lacks = nodeLacks();
  if (lacks !== "") usage("Node " + process.version + " (" + process.execPath + ") lacks " + lacks + "; use a Node that has it");

  const arms = {};
  for (const name of Object.keys(ARMS)) arms[name] = await loadArm(name);
  const plan = [];
  for (const cell of CELLS) {
    if (!o.cells.includes(cell.id)) continue;
    const names = o.arms.filter((a) => arms[a].supports(cell));
    for (const dir of o.dirs) plan.push({ cell: cell.id, dir, arms: names });
  }
  const perRound = plan.reduce((n, p) => n + p.arms.length, 0);
  if (perRound === 0) usage("no arm supports these cells");
  const children = perRound * o.rounds + o.dirs.length * (CONTROLS.length + 1);
  const full = !o.smoke && o.rounds === ROUNDS && o.ms === T_MS && o.cells.length === CELLS.length &&
    o.dirs.length === DIRS.length && o.arms.length === Object.keys(ARMS).length;

  if (o.out === null) o.out = mkdtempSync(join(tmpdir(), "mailbox-ab-"));
  else mkdirSync(o.out, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, "-"), file = join(o.out, "run-" + stamp + ".jsonl");
  const log = (x) => appendFileSync(file, JSON.stringify(x) + "\n");

  const awake = stayAwake();
  for (const s of ["SIGINT", "SIGTERM", "SIGHUP"]) process.on(s, () => { process.stderr.write("\n" + s + ": stopped, the log has no end line\n"); process.exit(1); });

  const facts = hostFacts(o.engine), engineSha = facts.engineSha, burn = burnsOf("node", o.cells);
  log({
    type: "provenance", version: 1, id: stamp + "-" + process.pid, date: new Date().toISOString(), smoke: o.smoke, full,
    host: { kind: "node", name: "Node", version: process.version, v8: process.versions.v8, exec: process.execPath, flags: "none" },
    ...facts, awake,
    settings: { rounds: o.rounds, ms: o.ms, dirs: o.dirs, cells: CELLS.filter((c) => o.cells.includes(c.id)), arms: o.arms, burn },
    plan, order: Array.from({ length: o.rounds }, (_, r) => orderOf(o.arms, r))
  });

  let estimate = children * (o.ms + CHILD_MS);
  for (const p of plan) {
    const cell = cellById(p.cell);
    for (const a of p.arms) {
      if (arms[a].bounded || cell.load !== "flat") continue;
      const sent = Math.min(o.ms * (SENT_PER_MS[a] || 0), cell.recordCap || Infinity);
      estimate += o.rounds * (o.ms * 0.5 + sent * cell.burn * BURN_MS);
    }
  }
  estimate /= 60000;
  console.log("log     " + file);
  console.log("engine  " + engineSha.slice(0, 8) + "  " + o.engine);
  console.log("plan    " + children + " processes, about " + (estimate < 1 ? "1 minute or less" : Math.ceil(estimate) + " minutes") +
    (full ? "" : o.smoke ? " (SMOKE: not for publication)" : " (PARTIAL: not for publication)"));

  const t0 = performance.now(), base = { ms: o.ms, engine: o.engine, engineSha };
  let invalid = 0, missed = 0;
  for (const c of await runControls(o.dirs, base, log)) {
    if (!c.caught) missed++;
    console.log("control " + c.control.padEnd(18) + c.dir + "  " + (c.caught ? "caught" : "NOT CAUGHT, this run is void") + ": " + c.reason);
  }
  for (let round = 0; round < o.rounds; round++) {
    const busy = busyNodes();
    log({ type: "round", round, load: loadavg(), busy });
    console.log("round   " + (round + 1) + "/" + o.rounds + "  load1 " + loadavg()[0].toFixed(2) + (busy.length ? "  PRELIMINARY, busy: " + busy.join(", ") : ""));
    for (const p of plan) {
      for (const arm of orderOf(p.arms, round)) {
        const row = await runChild({ ...base, slow: burn.slow[p.cell], cell: p.cell, dir: p.dir, arm, round });
        log(row);
        if (!row.valid) {
          invalid++;
          console.log("INVALID " + p.cell + " " + p.dir + " " + arm + ": " + row.reasons.map((r) => r.text).join("; "));
        }
      }
    }
  }
  const busy = busyNodes();
  log({ type: "end", date: new Date().toISOString(), load: loadavg(), busy, wallMs: Math.round(performance.now() - t0), invalid, controlsMissed: missed, harnessSha: harnessSha().sha });
  console.log("done    " + ((performance.now() - t0) / 60000).toFixed(1) + " minutes, " + invalid + " invalid, " + missed + " controls not caught");
  process.exit(invalid === 0 && missed === 0 ? 0 : 1);
}

// For the estimate only, from smoke runs on the host of PREREG: what a process takes beyond its sending time, what
// an unbounded arm sends per ms (up to the cell's record cap), one iteration of burn. In SC such an arm's backlog takes longer than T.
const CHILD_MS = 100, SENT_PER_MS = { "pm-clone": 2500, "pm-transfer": 1300, "pm-batch": 57000 }, BURN_MS = 1.15e-6;

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main();
