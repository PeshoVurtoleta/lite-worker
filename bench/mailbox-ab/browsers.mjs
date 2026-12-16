// The same page as by hand, driven headless by a playwright-core that is already on this machine.
//
//   node browsers.mjs --playwright <abs path to playwright-core/index.mjs> --browser chromium|firefox
//                     [--cells F1,SC] [--arms ...] [--dirs mw,wm] [--rounds 5] [--ms 300] [--engine <abs path>] [--out <dir>] [--smoke]
//                     [--slow F1:40,SC:950]   (calibration: a partial run with other burns than the table's)
//
// Exit: 0 done; 1 a control was not caught, a run was invalid, or the browser did not finish; 2 usage.
import { existsSync, realpathSync } from "node:fs";
import { isAbsolute } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { ENGINE, stayAwake } from "./run.mjs";
import { startServer } from "./serve.mjs";

const NAMES = { chromium: "Chromium (Playwright)", firefox: "Firefox (Playwright)" };
const SILENCE_MS = 300000;                // no line for this long: give up

// query: the page's own options. serve: what startServer() takes besides, for another harness: files, headers, page, facts.
// setup(page) before it loads, onRow(row, page) after each line of the log (check.mjs).
// -> { end, failed, version, file, left: { workers, iframes } }. The page is never polled: its log lines say how far it is.
export async function runBrowser({ playwright, browser, query = {}, engine = ENGINE, out = null, say = console.log, setup = null, onRow = null, silenceMs = SILENCE_MS, serve = {} }) {
  const pw = await import(pathToFileURL(playwright).href), type = (pw.default || pw)[browser] || pw[browser];
  if (!type) throw new Error("this playwright has no " + browser);
  const app = await type.launch({ headless: true });
  let server = null, timer = 0;
  try {
    const version = app.version(), page = await (await app.newContext({ viewport: { width: 1000, height: 700 } })).newPage();
    let finish, id = "";
    const over = new Promise((resolve) => { finish = resolve; });
    const alive = () => { clearTimeout(timer); timer = setTimeout(() => finish({ failed: "no line for " + silenceMs + " ms" }), silenceMs); };
    server = await startServer({
      ...serve, port: 0, out, engine, awake: stayAwake(), browser: { name: NAMES[browser], version, headless: true },
      onLine(row, name) {
        alive();
        if (onRow !== null) onRow(row, page);
        if (row.type === "failed") { finish({ failed: row.text }); return; }
        id = name;
        if (row.type === "end") finish({ end: row });
      }
    });
    say("browser " + NAMES[browser] + " " + version + ", headless\nlogs    " + server.out);
    page.on("console", (m) => { if (!m.text().startsWith("STOPPED")) say(m.text()); });
    page.on("pageerror", (e) => say("page error: " + e.message));
    page.on("crash", () => finish({ failed: "the page crashed" }));
    app.on("disconnected", () => finish({ failed: "the browser is gone" }));
    if (setup !== null) await setup(page);
    alive();
    await page.goto(server.url + "?" + new URLSearchParams({ ...query, auto: "1" }));
    const result = await over;
    await new Promise((r) => setTimeout(r, 300));          // the browser reports the end of a worker a little later
    const left = { workers: page.workers().length, iframes: page.frames().length - 1 };
    return { end: null, failed: "", version, file: id === "" ? null : server.out + "/run-" + id + ".jsonl", left, ...result };
  } finally {
    clearTimeout(timer);
    await app.close().catch(() => {});
    if (server !== null) await server.close();
  }
}

async function main(argv) {
  const usage = (msg) => {
    process.stderr.write("browsers.mjs: " + msg + "\nusage: node browsers.mjs --playwright <abs path to index.mjs> --browser chromium|firefox [--cells F1,SC] [--arms ...] [--dirs mw,wm] [--rounds 5] [--ms 300] [--slow F1:40,SC:950] [--engine <abs path>] [--out <dir>] [--smoke]\n");
    process.exit(2);
  };
  const o = { playwright: null, browser: null, engine: ENGINE, out: null }, query = {};
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].slice(2);
    if (argv[i] === "--smoke") { query.smoke = "1"; continue; }
    const own = Object.prototype.hasOwnProperty.call(o, key);
    if (!argv[i].startsWith("--") || (!own && !["cells", "arms", "dirs", "rounds", "ms", "slow"].includes(key))) usage("unknown option " + argv[i]);
    const v = argv[++i];
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i - 1] + " needs a value");
    (own ? o : query)[key] = v;
  }
  if (o.playwright === null || !isAbsolute(o.playwright) || !existsSync(o.playwright)) usage("--playwright must be the absolute path of a file");
  if (!Object.prototype.hasOwnProperty.call(NAMES, o.browser)) usage("--browser must be chromium or firefox");
  if (!isAbsolute(o.engine) || !existsSync(o.engine)) usage("--engine must be the absolute path of a file");
  const r = await runBrowser({ ...o, query });
  console.log("log     " + r.file + "\nleft    " + r.left.workers + " workers, " + r.left.iframes + " iframes");
  if (r.failed) console.log("STOPPED " + r.failed);
  process.exit(r.end !== null && r.end.invalid === 0 && r.end.controlsMissed === 0 ? 0 : 1);
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
