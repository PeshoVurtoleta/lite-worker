// Scenario 1 (PREREG.md) in Node: a steady stream of small records, the mailbox and postMessage arms of bench/mailbox-ab beside
// ringbuf.js and sabcom. The child, the controls, the log and its rules are those of mailbox-ab; only the registry is another one.
//
//   node bench/compare/run.mjs --engine <abs path of Worker.js> --libs <abs folder> [--rounds 7] [--cells F1,FR] [--arms mb-shared,rb,...]
//                              [--dirs mw,wm] [--ms 300] [--out <dir>] [--smoke]
//
// --engine and --libs have no default: what was measured is always named. Read a log with bench/mailbox-ab/report.mjs.
// Exit: 0 done; 1 a control was not caught, or a run was invalid; 2 usage, a package that is missing or changed, or a Node that cannot measure.
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, realpathSync } from "node:fs";
import { loadavg, tmpdir } from "node:os";
import { isAbsolute, join, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { CELLS, DIRS, ROUNDS, SMOKE_MS, T_MS, burnsOf, cellById, orderOf } from "../mailbox-ab/cells.mjs";
import { CONTROLS } from "../mailbox-ab/controls.mjs";
import { busyNodes, harnessFiles as abFiles, hostFacts, nodeLacks, runChild, runControls, sha256, stayAwake } from "../mailbox-ab/run.mjs";
import { ARMS, loadArm } from "./arms/index.mjs";
import { LIBS, checkLibs, fetchText } from "./libs.mjs";

const HERE = fileURLToPath(new URL(".", import.meta.url)), AB = fileURLToPath(new URL("../mailbox-ab/", import.meta.url));
export const CELL_IDS = ["F1", "FR"];
export const NOT_ITS_JOB = { comlink: "it makes calls" };      // a row in scenario 1's tables, never a run
const RUN_MS = 450;                       // for the estimate only: what a process takes beyond its sending time

// What a child, or a page, needs to run the arms of this folder: spread it into its cfg. A page passes addresses of its server.
export const REGISTRY = pathToFileURL(join(HERE, "arms/index.mjs")).href;
export const libsCfg = (dir) => ({ module: pathToFileURL(join(HERE, "libs.mjs")).href, dir });

// --- provenance ------------------------------------------------------------------------------------------
// The files of this folder. A symbolic link is not a file here, as in mailbox-ab.
export function harnessFiles() {
  return readdirSync(HERE, { recursive: true, withFileTypes: true }).filter((f) => f.isFile())
    .map((f) => relative(HERE, join(f.parentPath, f.name))).sort();
}
// One sha over both folders: the arms and the bodies of the runs are in mailbox-ab.
export function harnessSha() {
  const files = [], h = createHash("sha256");
  for (const [name, dir, own] of [["compare/", HERE, harnessFiles()], ["mailbox-ab/", AB, abFiles()]]) {
    for (const f of own) { files.push(name + f); h.update(name + f + "\n" + sha256(join(dir, f)) + "\n"); }
  }
  return { sha: h.digest("hex"), files };
}

const USERS = {}, PAGE_USERS = {};        // package -> the arms of scenario 1 that need it, in Node and in a page
for (const name of Object.keys(ARMS)) {
  const { lib, nodeOnly } = await loadArm(name);
  if (!lib) continue;
  (USERS[lib] = USERS[lib] || []).push(name);
  if (!nodeOnly) (PAGE_USERS[lib] = PAGE_USERS[lib] || []).push(name);
}

// hostFacts() of mailbox-ab, with the sha of both folders and the packages as they are on this disk now. Without `users`, for a page.
export function facts(engine, libsDir, users = PAGE_USERS) {
  const harness = harnessSha(), libs = {};
  for (const [name, arms] of Object.entries(users)) {
    const { npm, version, licence, entry } = LIBS[name];
    libs[name] = { npm, version, licence, file: name + "/" + entry, sha256: sha256(join(libsDir, name, entry)), arms };
  }
  return { ...hostFacts(engine), harnessSha: harness.sha, harnessFiles: harness.files, libs, notItsJob: NOT_ITS_JOB };
}

// --- options that run.mjs, serve.mjs and browsers.mjs share ----------------------------------------------
// What is wrong with --engine and --libs; "" = nothing. A package in `names` that is missing or changed is named, with how to fetch it.
export async function lacksInput(engine, libsDir, names = Object.keys(LIBS)) {
  if (engine === null) return "--engine is missing: the absolute path of the Worker.js to measure";
  if (!isAbsolute(engine) || !existsSync(engine)) return "--engine must be the absolute path of a file";
  if (libsDir === null) return "--libs is missing: the absolute folder with the packages. They are not in this repository.\n" + names.map(fetchText).join("\n");
  if (!isAbsolute(libsDir) || !existsSync(libsDir)) return "--libs must be the absolute path of a folder";
  for (const name of names) {
    const problems = await checkLibs(libsDir, [name]);
    if (problems.length !== 0) return problems.join("\n") + "\n" + fetchText(name);
  }
  return "";
}

// --- the command -----------------------------------------------------------------------------------------
function usage(msg) {
  process.stderr.write("run.mjs: " + msg + "\nusage: node run.mjs --engine <abs path> --libs <abs folder> [--rounds 7] [--cells F1,FR] [--arms mb-shared,rb,...] [--dirs mw,wm] [--ms 300] [--out <dir>] [--smoke]\n");
  process.exit(2);
}

function parse(argv) {
  const o = { engine: null, libs: null, rounds: null, cells: null, arms: null, dirs: null, ms: null, out: null, smoke: false };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].slice(2);
    if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i]);
    if (key === "smoke") { o.smoke = true; continue; }
    const v = argv[++i];
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i - 1] + " needs a value");
    o[key] = v;
  }
  const list = (key, all) => {
    const want = o[key] === null ? all : o[key].split(",");
    for (const x of want) if (!all.includes(x)) usage("--" + key + ": no '" + x + "' (one of " + all.join(", ") + ")");
    return all.filter((x) => want.includes(x));
  };
  const whole = (key, def, min) => {
    const n = o[key] === null ? def : Number(o[key]);
    if (!Number.isInteger(n) || n < min) usage("--" + key + " must be an integer >= " + min);
    return n;
  };
  o.cells = list("cells", CELL_IDS);
  o.arms = list("arms", Object.keys(ARMS));
  o.dirs = list("dirs", DIRS);
  o.rounds = whole("rounds", o.smoke ? 1 : ROUNDS, 1);
  o.ms = whole("ms", o.smoke ? SMOKE_MS : T_MS, 20);
  return o;
}

async function main() {
  const o = parse(process.argv.slice(2)), lacks = nodeLacks();
  if (lacks !== "") usage("Node " + process.version + " (" + process.execPath + ") lacks " + lacks + "; use a Node that has it");
  const wrong = await lacksInput(o.engine, o.libs, Object.keys(USERS));
  if (wrong !== "") usage(wrong);

  const arms = {}, plan = [];
  for (const name of o.arms) arms[name] = await loadArm(name);
  for (const id of o.cells) {
    const names = o.arms.filter((a) => arms[a].supports(cellById(id)));
    for (const dir of o.dirs) {
      const here = names.filter((a) => !arms[a].dirs || arms[a].dirs.includes(dir));
      if (here.length !== 0) plan.push({ cell: id, dir, arms: here });
    }
  }
  const perRound = plan.reduce((n, p) => n + p.arms.length, 0);
  if (perRound === 0) usage("no arm supports these cells and directions");
  const children = perRound * o.rounds + o.dirs.length * (CONTROLS.length + 1);
  const full = !o.smoke && o.rounds === ROUNDS && o.ms === T_MS && o.cells.length === CELL_IDS.length && o.dirs.length === DIRS.length && o.arms.length === Object.keys(ARMS).length;

  if (o.out === null) o.out = mkdtempSync(join(tmpdir(), "compare-"));
  else mkdirSync(o.out, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, "-"), file = join(o.out, "run-" + stamp + ".jsonl");
  const log = (x) => appendFileSync(file, JSON.stringify(x) + "\n");
  const awake = stayAwake();
  for (const s of ["SIGINT", "SIGTERM", "SIGHUP"]) process.on(s, () => { process.stderr.write("\n" + s + ": stopped, the log has no end line\n"); process.exit(1); });

  const known = facts(o.engine, o.libs, USERS), burn = burnsOf("node", o.cells);
  log({
    type: "provenance", version: 1, scenario: 1, id: stamp + "-" + process.pid, date: new Date().toISOString(), smoke: o.smoke, full,
    host: { kind: "node", name: "Node", version: process.version, v8: process.versions.v8, exec: process.execPath, flags: "none" },
    ...known, awake,
    settings: { rounds: o.rounds, ms: o.ms, dirs: o.dirs, cells: CELLS.filter((c) => o.cells.includes(c.id)), arms: o.arms, burn },
    plan, order: Array.from({ length: o.rounds }, (_, r) => orderOf(o.arms, r))
  });
  console.log("log     " + file);
  console.log("engine  " + known.engineSha.slice(0, 8) + "  " + o.engine);
  for (const l of Object.values(known.libs)) console.log("package " + l.sha256.slice(0, 8) + "  " + l.npm + " " + l.version);
  console.log("plan    " + children + " processes, about " + Math.ceil(children * (o.ms + RUN_MS) / 60000) + " minutes or less" +
    (full ? "" : o.smoke ? " (SMOKE: not for publication)" : " (PARTIAL: not for publication)"));

  const t0 = performance.now(), base = { ms: o.ms, engine: o.engine, engineSha: known.engineSha, registry: REGISTRY, libs: libsCfg(o.libs) };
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
        const lib = arms[arm].lib;
        const row = await runChild({ ...base, slow: burn.slow[p.cell], cell: p.cell, dir: p.dir, arm, round, ...(lib ? { libSha: known.libs[lib].sha256 } : {}) });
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

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main();
