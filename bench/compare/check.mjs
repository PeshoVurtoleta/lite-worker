// Checks of this harness: runs every file of checks/, each in a process of its own. By hand, not in npm test.
//
//   node bench/compare/check.mjs --engine <abs path of Worker.js> --libs <abs folder> --esbuild <abs path of esbuild/lib/main.js>
//                                [--playwright <abs path to playwright-core/index.mjs> [--browser chromium|firefox]] [--only ab,arms]
//
// The text "node bench/compare/checks/<name>.mjs ..." at the top of a check says what it takes: an option outside [ ] is one it
// cannot do without. A check that was not run is named and is no pass. Exit: 0 all passed; 1 one failed or was not run; 2 usage.
import { spawnSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import { fileURLToPath } from "node:url";

const LIMIT_MS = 20 * 60000;             // for one file of checks/, with both browsers; then it is ended and counts as failed
const DIR = fileURLToPath(new URL("./checks/", import.meta.url));
const given = { engine: null, libs: null, esbuild: null, playwright: null, browser: null, only: null };
const usage = (msg) => { process.stderr.write("check.mjs: " + msg + "\nusage: node check.mjs --engine <abs path> --libs <abs folder> --esbuild <abs path> [--playwright <abs path> [--browser chromium|firefox]] [--only ab,arms]\n"); process.exit(2); };
const argv = process.argv.slice(2), names = readdirSync(DIR).filter((f) => f.endsWith(".mjs")).map((f) => f.slice(0, -4)).sort();
for (let i = 0; i < argv.length; i += 2) {
  const key = argv[i].slice(2), v = argv[i + 1];
  if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(given, key)) usage("unknown option " + argv[i]);
  if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i] + " needs a value");
  if (key !== "browser" && key !== "only" && !isAbsolute(v)) usage(argv[i] + " must be an absolute path");
  given[key] = v;
}
const only = given.only === null ? names : given.only.split(",");
for (const x of only) if (!names.includes(x)) usage("--only: no '" + x + "' (one of " + names.join(", ") + ")");

let failed = 0, missing = 0;
for (const name of only) {
  const line = new RegExp("^//.*\\bnode bench/compare/checks/" + name + "\\.mjs (.*)$", "m").exec(readFileSync(join(DIR, name + ".mjs"), "utf8"));
  if (line === null) { failed++; console.log("FAIL    " + name + ": it does not say which options it takes"); continue; }
  const all = [...line[1].matchAll(/--([a-z]+)/g)].map((m) => m[1]), must = [...line[1].replace(/\[.*\]/, "").matchAll(/--([a-z]+)/g)].map((m) => m[1]);
  const lacks = must.filter((k) => !given[k]);
  if (lacks.length !== 0) { missing++; console.log("NOT RUN " + name + ": it needs --" + lacks.join(" and --")); continue; }
  console.log("---     " + name);
  const r = spawnSync(process.execPath, [join(DIR, name + ".mjs"), ...all.filter((k) => given[k]).flatMap((k) => ["--" + k, given[k]])], { stdio: "inherit", timeout: LIMIT_MS, killSignal: "SIGKILL" });
  if (r.status !== 0) { failed++; console.log("FAIL    " + name + ": " + (r.error ? r.error.message : r.signal || "exit " + r.status)); }
}
console.log((failed + missing === 0 ? "PASS " : "FAIL ") + (only.length - failed - missing) + " passed, " + failed + " failed, " + missing + " not run" + (given.only === null ? "" : " (only " + given.only + ")"));
process.exit(failed + missing === 0 ? 0 : 1);
