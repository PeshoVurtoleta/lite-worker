// test/tools/import-audit.mjs -- run via `npm run import-audit` (repo only, not shipped).
//
// Checks the package.json `sideEffects: false` claim: importing Worker.js must
// not change globals, prototypes, env, listeners or builtin exports, nor leave
// a handle open. The audit itself is import-audit.sh of the exact-pinned
// devDependency @zakkster/lite-utils; this script only locates it, runs it on
// Worker.js and on a must-fail control, and fails closed:
//   exit 0  Worker.js CLEAN and the control DIRTY, naming the injected global
//   exit 1  Worker.js DIRTY (and the control DIRTY)
//   exit 2  everything else: wrong or missing lite-utils, NO-VERDICT, a control
//           that is not caught, an unsupported node (the tool takes 24 / 26 / 27)
// The control is a temp copy of Worker.js plus one global write, on every run.
// SIGINT, SIGTERM and SIGHUP end the audit that is running, remove that copy and
// exit 2. The audit runs beside the event loop for that reason: under spawnSync a
// signal kills this process before any `finally`, and a handler would have to wait
// for the audit to end. A SIGKILL still leaves the copy in the temp dir.

import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const NAME = "@zakkster/lite-utils", VERSION = "1.5.2";
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
// Read here only: no module resolution, so a hoisted copy never satisfies it.
const DIR = join(ROOT, "node_modules", "@zakkster", "lite-utils");
const KEY = "__lwImportAuditControl" + process.pid;

let running = null;               // the audit's bash
let stopped = "";                 // the first signal that came
function stop(sig) {
  if (stopped === "") stopped = sig;
  if (running !== null) running.kill("SIGTERM");   // the tool's own trap ends its runs and removes its temp dir
}

// Runs the tool on `file` to its end: { status, signal, error, stdout, stderr }.
function runTool(file) {
  return new Promise((done) => {
    const r = { status: null, signal: null, error: null, stdout: "", stderr: "" };
    const c = running = spawn("bash", [join(DIR, "import-audit.sh"), "--node", process.execPath, file],
      { stdio: ["ignore", "pipe", "pipe"] });
    let hard;                     // a descendant can hold the pipes when bash is gone: then no "close" comes by itself
    const limit = setTimeout(() => {
      r.error = new Error("no end within 120 s"); c.kill("SIGTERM");
      hard = setTimeout(() => { c.kill("SIGKILL"); c.stdout.destroy(); c.stderr.destroy(); }, 5000);
    }, 120000);
    const end = () => { clearTimeout(limit); clearTimeout(hard); running = null; done(r); };
    c.stdout.setEncoding("utf8").on("data", (s) => { r.stdout += s; });
    c.stderr.setEncoding("utf8").on("data", (s) => { r.stderr += s; });
    c.on("error", (e) => { r.error = e; if (c.pid === undefined) end(); });   // bash did not start: no "close" is promised
    c.on("close", (status, signal) => { r.status = status; r.signal = signal; end(); });
  });
}

// One audit of `file`: prints the tool's report, returns { verdict, lines }.
// CLEAN / DIRTY need the exit code AND the last stdout line to agree.
async function audit(label, file) {
  const r = await runTool(file);
  if (stopped !== "") throw new Error("interrupted (" + stopped + ")");
  const out = r.stdout, err = r.stderr;
  console.log("--- " + label + ": " + file);
  if (out) console.log(out.replace(/\n$/, ""));
  if (err) console.log(err.replace(/\n$/, ""));
  const lines = out.replace(/\n$/, "").split("\n");
  const last = lines[lines.length - 1];
  let verdict = "NO-VERDICT";
  if (r.error === null && r.signal === null) {
    if (r.status === 0 && last === "VERDICT CLEAN") verdict = "CLEAN";
    else if (r.status === 1 && last === "VERDICT DIRTY") verdict = "DIRTY";
  }
  if (verdict === "NO-VERDICT") {
    console.log("(exit " + r.status + ", signal " + r.signal + (r.error !== null ? ", " + r.error.message : "") + ")");
  }
  return { verdict, lines };
}

async function main() {
  if (process.argv.length > 2) throw new Error("takes no arguments, got " + process.argv.slice(2).join(" "));
  const meta = JSON.parse(readFileSync(join(DIR, "package.json"), "utf8"));
  if (meta.name !== NAME || meta.version !== VERSION) {
    throw new Error("found " + meta.name + "@" + meta.version + " at " + DIR + ", want exactly " + NAME + "@" + VERSION);
  }
  const src = join(ROOT, "Worker.js");
  const real = (await audit("Worker.js", src)).verdict;

  let caught = false;
  const tmp = mkdtempSync(join(tmpdir(), "lw-import-audit-"));
  try {
    const copy = join(tmp, "Worker.mjs");
    writeFileSync(copy, readFileSync(src, "utf8") + "\nglobalThis." + KEY + " = 1;\n");
    const c = await audit("control (one added global write)", copy);
    // A finding line only: "  G added <key> x<n>", never the report's other text.
    caught = c.verdict === "DIRTY" && c.lines.some((l) => /^ +G /.test(l) && l.split(/\s+/).includes(KEY));
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }

  console.log("import-audit: Worker.js " + real + " | control " + (caught ? "DIRTY (caught)" : "NOT CAUGHT"));
  return !caught || real === "NO-VERDICT" ? 2 : real === "CLEAN" ? 0 : 1;
}

process.exitCode = 2;             // until a verdict says otherwise
for (const sig of ["SIGINT", "SIGTERM", "SIGHUP"]) process.on(sig, stop);
try {
  process.exitCode = await main();
} catch (e) {
  console.error("import-audit: NO-VERDICT: " + (e && e.message));
}
