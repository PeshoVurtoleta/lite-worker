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

import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const NAME = "@zakkster/lite-utils", VERSION = "1.5.2";
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
// Read here only: no module resolution, so a hoisted copy never satisfies it.
const DIR = join(ROOT, "node_modules", "@zakkster", "lite-utils");
const KEY = "__lwImportAuditControl" + process.pid;

// One audit of `file`: prints the tool's report, returns { verdict, lines }.
// CLEAN / DIRTY need the exit code AND the last stdout line to agree.
function audit(label, file) {
  const r = spawnSync("bash", [join(DIR, "import-audit.sh"), "--node", process.execPath, file],
    { encoding: "utf8", timeout: 120000 });
  const out = r.stdout || "", err = r.stderr || "";
  console.log("--- " + label + ": " + file);
  if (out) console.log(out.replace(/\n$/, ""));
  if (err) console.log(err.replace(/\n$/, ""));
  const lines = out.replace(/\n$/, "").split("\n");
  const last = lines[lines.length - 1];
  let verdict = "NO-VERDICT";
  if (!r.error && r.signal === null) {
    if (r.status === 0 && last === "VERDICT CLEAN") verdict = "CLEAN";
    else if (r.status === 1 && last === "VERDICT DIRTY") verdict = "DIRTY";
  }
  if (verdict === "NO-VERDICT") {
    console.log("(exit " + r.status + ", signal " + r.signal + (r.error ? ", " + r.error.message : "") + ")");
  }
  return { verdict, lines };
}

function main() {
  if (process.argv.length > 2) throw new Error("takes no arguments, got " + process.argv.slice(2).join(" "));
  const meta = JSON.parse(readFileSync(join(DIR, "package.json"), "utf8"));
  if (meta.name !== NAME || meta.version !== VERSION) {
    throw new Error("found " + meta.name + "@" + meta.version + " at " + DIR + ", want exactly " + NAME + "@" + VERSION);
  }
  const src = join(ROOT, "Worker.js");
  const real = audit("Worker.js", src).verdict;

  let caught = false;
  const tmp = mkdtempSync(join(tmpdir(), "lw-import-audit-"));
  try {
    const copy = join(tmp, "Worker.mjs");
    writeFileSync(copy, readFileSync(src, "utf8") + "\nglobalThis." + KEY + " = 1;\n");
    const c = audit("control (one added global write)", copy);
    // A finding line only: "  G added <key> x<n>", never the report's other text.
    caught = c.verdict === "DIRTY" && c.lines.some((l) => /^ +G /.test(l) && l.split(/\s+/).includes(KEY));
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }

  console.log("import-audit: Worker.js " + real + " | control " + (caught ? "DIRTY (caught)" : "NOT CAUGHT"));
  return !caught || real === "NO-VERDICT" ? 2 : real === "CLEAN" ? 0 : 1;
}

process.exitCode = 2;             // until a verdict says otherwise
try {
  process.exitCode = main();
} catch (e) {
  console.error("import-audit: NO-VERDICT: " + (e && e.message));
}
