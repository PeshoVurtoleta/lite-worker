// Serves the page of this folder twice on 127.0.0.1, with the server of bench/mailbox-ab: on one port with COOP / COEP, on the next one
// without them (scenario 5). Both write the logs that the page sends back into one folder.
//
//   node bench/compare/serve.mjs --engine <abs path of Worker.js> --libs <abs folder> [--port 8378] [--out <dir>]
//
// GET  the files of bench/compare/ and bench/mailbox-ab/ by their exact names, /Worker.js (the engine), and /libs/<name>/<file> for the
//      files in the table of libs.mjs. Nothing else on this disk.
// GET  /host, POST /result?id=<id>: as in mailbox-ab; /host also names the packages
import { realpathSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { harnessFiles as abFiles, stayAwake } from "../mailbox-ab/run.mjs";
import { startServer as start } from "../mailbox-ab/serve.mjs";
import { LIBS } from "./libs.mjs";
import { facts, harnessFiles, lacksInput } from "./run.mjs";

export const PORT = 8378;                 // the one after it is the page without the headers
const PAGE = "/bench/compare/page.html";
const FOLDERS = [["/bench/compare/", fileURLToPath(new URL(".", import.meta.url)), harnessFiles], ["/bench/mailbox-ab/", fileURLToPath(new URL("../mailbox-ab/", import.meta.url)), abFiles]];
const PLAIN = { "Cross-Origin-Resource-Policy": "same-origin", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" };
const ISOLATED = { "Cross-Origin-Opener-Policy": "same-origin", "Cross-Origin-Embedder-Policy": "require-corp", ...PLAIN };

// What startServer() of mailbox-ab takes to serve this folder. isolated: false = without COOP / COEP.
export function site({ engine, libs, isolated = true }) {
  // As there: a path is compared as it came, undecoded, with the names that exist.
  function files(path) {
    if (path === "/Worker.js") return engine;
    for (const [at, dir, names] of FOLDERS) if (path.startsWith(at)) return names().includes(path.slice(at.length)) ? join(dir, path.slice(at.length)) : null;
    for (const [name, lib] of Object.entries(LIBS)) for (const file of Object.keys(lib.files)) if (path === "/libs/" + name + "/" + file) return join(libs, name, file);
    return null;
  }
  return { files, headers: isolated ? ISOLATED : PLAIN, page: PAGE, facts: () => facts(engine, libs) };
}

// Both pages. port 0 = any two free ones. -> { url, port, out, plain: { url, port }, close() }
export async function startServer({ port = PORT, out = null, engine, libs, browser = null, awake = "none", onLine = null }) {
  const common = { engine, browser, awake, onLine };
  const a = await start({ ...common, ...site({ engine, libs }), port, out });
  let b;
  try { b = await start({ ...common, ...site({ engine, libs, isolated: false }), port: port === 0 ? 0 : port + 1, out: a.out }); } catch (e) { await a.close(); throw e; }
  return { url: a.url, port: a.port, out: a.out, plain: { url: b.url, port: b.port }, close: () => Promise.all([a.close(), b.close()]) };
}

async function main(argv) {
  const o = { port: PORT, out: null, engine: null, libs: null };
  const usage = (msg) => { process.stderr.write("serve.mjs: " + msg + "\nusage: node serve.mjs --engine <abs path> --libs <abs folder> [--port " + PORT + "] [--out <dir>]\n"); process.exit(2); };
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i].slice(2), v = argv[i + 1];
    if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i]);
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i] + " needs a value");
    o[key] = key === "port" ? Number(v) : v;
  }
  if (!Number.isInteger(o.port) || o.port < 1 || o.port > 65534) usage("--port must be 1 to 65534");
  const wrong = await lacksInput(o.engine, o.libs);
  if (wrong !== "") usage(wrong);
  let s;
  try { s = await startServer({ ...o, awake: stayAwake(), onLine: (row) => { if (row.type === "end" || row.type === "failed") console.log(row.type === "end" ? "done    " + row.invalid + " invalid, " + row.controlsMissed + " controls not caught" : "STOPPED " + row.text); } }); }
  catch (e) { usage(e.code === "EADDRINUSE" ? "port " + o.port + " or " + (o.port + 1) + " is taken, give another with --port" : e.message); }
  console.log("open    " + s.url + "?s=1     (s = the scenario, 1 to 5)\nplain   " + s.plain.url + "?s=5     (no COOP, no COEP)\nlogs    " + s.out +
    "\nhost    " + (process.env.QUIET_LOCK_HOST || "unknown: not started by quiet-lock, so no timed log of this server can count") + "\nstop    Ctrl-C, after the page says done");
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
