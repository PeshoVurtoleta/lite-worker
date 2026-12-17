// The same page as by hand, driven headless by a playwright-core that is already on this machine: runBrowser() of bench/mailbox-ab.
//
//   node bench/compare/browsers.mjs --playwright <abs path to playwright-core/index.mjs> --browser chromium|firefox
//                                   --engine <abs path of Worker.js> --libs <abs folder> [--s 1] [--plain] [--out <dir>] [--smoke]
//                                   [--cells F1,FR] [--arms ...] [--dirs mw,wm] [--rounds 5] [--ms 300] [--slow F1:40]   (scenario 1)
//                                   [--arms ...] [--reps n]   (scenarios 2 to 5)
//
// --s: the scenario, 1 to 5. --plain: the page without COOP / COEP.
// Exit: 0 done; 1 a control was not caught, a run was invalid, or the browser did not finish; 2 usage.
import { existsSync, realpathSync } from "node:fs";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { runBrowser as run } from "../mailbox-ab/browsers.mjs";
import { lacksInput } from "./run.mjs";
import { site } from "./serve.mjs";

// What runBrowser() of mailbox-ab takes, and libs (the folder) and plain. query.s: the scenario, 1 without it. The same result.
export function runBrowser({ engine, libs, plain = false, ...more }) {
  return run({ ...more, engine, serve: site({ engine, libs, isolated: !plain }) });
}

async function main(argv) {
  const usage = (msg) => {
    process.stderr.write("browsers.mjs: " + msg + "\nusage: node browsers.mjs --playwright <abs path to index.mjs> --browser chromium|firefox --engine <abs path> --libs <abs folder> [--s 1] [--plain] [--out <dir>] [--smoke]\n" +
      "       scenario 1 also: [--cells F1,FR] [--arms ...] [--dirs mw,wm] [--rounds 5] [--ms 300] [--slow F1:40]\n       scenarios 2 to 5: [--arms ...] [--reps n]\n");
    process.exit(2);
  };
  const o = { playwright: null, browser: null, engine: null, libs: null, out: null }, query = {};
  let plain = false;
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].slice(2);
    if (argv[i] === "--smoke") { query.smoke = "1"; continue; }
    if (argv[i] === "--plain") { plain = true; continue; }
    const own = Object.prototype.hasOwnProperty.call(o, key);
    if (!argv[i].startsWith("--") || (!own && !["s", "cells", "arms", "dirs", "rounds", "ms", "slow", "reps"].includes(key))) usage("unknown option " + argv[i]);
    const v = argv[++i];
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i - 1] + " needs a value");
    (own ? o : query)[key] = v;
  }
  if (o.playwright === null || !isAbsolute(o.playwright) || !existsSync(o.playwright)) usage("--playwright must be the absolute path of a file");
  if (o.browser !== "chromium" && o.browser !== "firefox") usage("--browser must be chromium or firefox");
  const wrong = await lacksInput(o.engine, o.libs);
  if (wrong !== "") usage(wrong);
  const r = await runBrowser({ ...o, plain, query });
  console.log("log     " + r.file + "\nleft    " + r.left.workers + " workers, " + r.left.iframes + " iframes");
  if (r.failed) console.log("STOPPED " + r.failed);
  process.exit(r.end !== null && r.end.invalid === 0 && r.end.controlsMissed === 0 ? 0 : 1);
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
