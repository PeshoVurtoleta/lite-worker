// Scenario 3 (PREREG.md) in Node: the worker's thread is blocked for 6 s, the producer goes on. Not a timing; here, and not in a page, with the growth of memory.
// The producer's own loop is in every number: an arm that refuses every record reads the same growth as mb-shared and rb, an open call almost none.
// Small values are not a library's and do not compare; memory allocated before the stall is not counted.
// The controls run first, then each arm --reps times, each run in a fresh process (stall-child.mjs). Writes <out>/run-<stamp>.jsonl, the rows as scenes.mjs.
//
//   node bench/compare/stall.mjs --engine <abs path of Worker.js> --libs <abs folder> [--reps 3] [--arms mb-shared,rb,...] [--out <dir>] [--smoke]
//
// Exit: 0 done; 1 a control was not caught, or a run was invalid; 2 usage, or a package that is missing or changed.
import { appendFileSync, mkdirSync, mkdtempSync, realpathSync } from "node:fs";
import { loadavg, tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { busyNodes, runChild, stayAwake } from "../mailbox-ab/run.mjs";
import { facts, harnessSha, lacksInput, libsCfg } from "./run.mjs";
import { armOf, scenes } from "./stream.mjs";

const SCRIPT = fileURLToPath(new URL("./stall-child.mjs", import.meta.url)), SCENE = scenes[3];

// cfg: one of the plan. base: { engine, engineSha, libs: { module, dir } }. -> a row without its verdict
export async function runStall(cfg, base) {
  const r = await runChild({ ...base, ...cfg }, { script: SCRIPT });
  return {
    type: cfg.control ? "control" : "run", scenario: 3, ...(cfg.control ? { control: cfg.control } : {}), arm: cfg.arm, way: cfg.way, rep: cfg.rep,
    valid: r.valid, reasons: r.reasons.map(({ text }) => ({ text })), result: r.valid ? r.result : null, gcBefore: r.gcBefore, engineSha: r.engineSha, pid: r.pid, wallMs: r.wallMs
  };
}

async function main(argv) {
  const usage = (msg) => { process.stderr.write("stall.mjs: " + msg + "\nusage: node stall.mjs --engine <abs path> --libs <abs folder> [--reps 3] [--arms mb-shared,rb,...] [--out <dir>] [--smoke]\n"); process.exit(2); };
  const o = { engine: null, libs: null, reps: null, arms: null, out: null, smoke: false };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].slice(2);
    if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i]);
    if (key === "smoke") { o.smoke = true; continue; }
    const v = argv[++i];
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i - 1] + " needs a value");
    o[key] = v;
  }
  const reps = o.reps === null ? null : Number(o.reps), full = !o.smoke && reps === null && o.arms === null;
  if (reps !== null && (!Number.isInteger(reps) || reps < 1)) usage("--reps must be an integer >= 1");
  let plan;
  try { plan = SCENE.plan({ smoke: o.smoke, arms: o.arms === null ? null : o.arms.split(","), reps, isolated: false, query: null }); } catch (e) { usage("--" + e.message); }
  const wrong = await lacksInput(o.engine, o.libs);
  if (wrong !== "") usage(wrong);

  if (o.out === null) o.out = mkdtempSync(join(tmpdir(), "compare-"));
  else mkdirSync(o.out, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, "-"), file = join(o.out, "run-" + stamp + "-s3-Node.jsonl"), log = (x) => appendFileSync(file, JSON.stringify(x) + "\n");
  const awake = stayAwake(), users = {};
  for (const s of ["SIGINT", "SIGTERM", "SIGHUP"]) process.on(s, () => { process.stderr.write("\n" + s + ": stopped, the log has no end line\n"); process.exit(1); });
  for (const arm of plan.settings.arms) { const { lib } = await armOf(arm); if (lib) (users[lib] = users[lib] || []).push(arm); }
  const { notItsJob, ...known } = facts(o.engine, o.libs, users);                      // notItsJob is scenario 1's
  log({
    type: "provenance", version: 1, scenario: 3, id: stamp + "-" + process.pid, date: new Date().toISOString(), smoke: o.smoke, full, isolated: null,
    host: { kind: "node", name: "Node", version: process.version, v8: process.versions.v8, exec: process.execPath, flags: "none; each child sets --expose-gc by itself and calls gc() once, before the sample at the start of the stall" },
    ...known, busy: busyNodes(), awake, settings: plan.settings, plan: { controls: plan.controls, runs: plan.runs }
  });
  console.log("log     " + file + "\nengine  " + known.engineSha.slice(0, 8) + "  " + o.engine + "\nplan    " + plan.controls.length + " controls, " + plan.runs.length + " runs" +
    (full ? "" : o.smoke ? " (SMOKE: not for publication)" : " (PARTIAL: not for publication)"));

  const t0 = performance.now(), base = { engine: o.engine, engineSha: known.engineSha, libs: libsCfg(o.libs) }, rows = [];
  let invalid = 0, missed = 0;
  for (const cfg of plan.controls) {
    const row = await runStall(cfg, base);
    rows.push(row);
    const { caught, reason } = SCENE.judge(cfg, row.result, rows);
    if (!caught) missed++;
    log({ ...row, caught, reason });
    console.log("control " + cfg.control.padEnd(18) + cfg.arm + "  " + (caught ? "caught" : "NOT CAUGHT, this log is void") + ": " + reason);
  }
  for (const cfg of plan.runs) {
    const row = await runStall(cfg, base);
    log(row);
    if (!row.valid) { invalid++; console.log("INVALID " + cfg.arm + ": " + row.reasons.map((r) => r.text).join("; ")); }
  }
  log({ type: "end", date: new Date().toISOString(), load: loadavg(), busy: busyNodes(), wallMs: Math.round(performance.now() - t0), invalid, controlsMissed: missed, harnessSha: harnessSha().sha });
  console.log("done    " + invalid + " invalid, " + missed + " controls not caught");
  process.exit(invalid === 0 && missed === 0 ? 0 : 1);
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
