// Serves the page with COOP / COEP on 127.0.0.1 and writes the log it sends back.
//
//   node serve.mjs [--port 8377] [--out <dir>] [--engine <abs path>]
//
// GET  the files of bench/mailbox-ab/ by their exact names, and /Worker.js (the engine). Nothing else on this disk.
// GET  /host            what the first line of a log needs and a page cannot know: machine, load, shas, busy node processes
// POST /result?id=<id>  one line of JSON, appended to <out>/run-<id>.jsonl
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { fileURLToPath } from "node:url";
import { ENGINE, busyNodes, harnessFiles, hostFacts, stayAwake } from "./run.mjs";

export const PORT = 8377;
const HERE = fileURLToPath(new URL(".", import.meta.url));
const DIR = "/bench/mailbox-ab/", PAGE = DIR + "page.html";
const TYPES = { mjs: "text/javascript", js: "text/javascript", html: "text/html; charset=utf-8", md: "text/plain" };
const MAX_LINE = 1 << 20;
const HEADERS = {
  "Cross-Origin-Opener-Policy": "same-origin", "Cross-Origin-Embedder-Policy": "require-corp", "Cross-Origin-Resource-Policy": "same-origin",
  "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"
};

// path -> the file it stands for, or null. The path is compared as it came, undecoded, with the names that exist: a path
// with "..", "%", "\" or "//" is no name in that list, and a symbolic link is not in it either.
function fileOf(path, engine) {
  if (path === "/Worker.js") return engine;
  if (!path.startsWith(DIR)) return null;
  const name = path.slice(DIR.length);
  return harnessFiles().includes(name) ? join(HERE, name) : null;
}

// browser: { name, version, headless } when the caller knows it better than the page. onLine(row) after each line.
// Another harness (bench/compare) gives its own: files(path) -> the absolute path of a file or null, for a path as it came, undecoded;
// headers, sent with every answer; page, the path of its page; facts() -> what /host says besides busy, awake and browser.
// -> { url, port, out, address, close() }
export async function startServer({ port = PORT, out = null, engine = ENGINE, browser = null, awake = "none", onLine = null,
  files = (path) => fileOf(path, engine), headers = HEADERS, page = PAGE, facts = () => hostFacts(engine) } = {}) {
  if (out === null) out = mkdtempSync(join(tmpdir(), "mailbox-ab-"));
  else mkdirSync(out, { recursive: true });
  let origin = "";

  function get(path, res) {
    if (path === "/host") return send(res, 200, "application/json", JSON.stringify({ ...facts(), busy: busyNodes(), awake, browser }));
    const file = files(path);
    if (file === null) return send(res, 404, "text/plain", "not here; the page is " + origin + page + "\n");
    send(res, 200, TYPES[file.slice(file.lastIndexOf(".") + 1)] || "application/octet-stream", readFileSync(file));
  }
  function post(path, req, res) {
    const m = /^\/result\?id=([A-Za-z0-9-]{1,80})$/.exec(path);
    if (m === null) return send(res, 404, "text/plain", "POST /result?id=<id>\n");
    if (req.headers.origin !== undefined && req.headers.origin !== origin) return send(res, 403, "text/plain", "another origin\n");
    const parts = [];
    let size = 0;
    req.on("data", (d) => { size += d.length; if (size <= MAX_LINE) parts.push(d); });
    req.on("end", () => {
      let row = null;
      try { row = JSON.parse(Buffer.concat(parts).toString("utf8")); } catch { /* refused below */ }
      if (size > MAX_LINE || row === null || typeof row !== "object") return send(res, 400, "text/plain", "one JSON object, at most 1 MiB\n");
      if (row.type !== "failed") appendFileSync(join(out, "run-" + m[1] + ".jsonl"), JSON.stringify(row) + "\n");
      send(res, 200, "text/plain", "ok\n");
      if (onLine !== null) onLine(row, m[1]);
    });
  }
  function send(res, status, type, body) { res.writeHead(status, { ...headers, "Content-Type": type }); res.end(body); }

  const server = createServer((req, res) => {
    try {
      // Another name for this address would be another site's page (DNS rebinding).
      if ("http://" + req.headers.host !== origin) return send(res, 403, "text/plain", "open " + origin + page + "\n");
      if (req.method === "POST") return post(req.url, req, res);
      if (req.method !== "GET") return send(res, 405, "text/plain", "GET or POST\n");
      const at = req.url.indexOf("?");
      get(at < 0 ? req.url : req.url.slice(0, at), res);
    } catch (e) { if (res.headersSent) res.destroy(); else send(res, 500, "text/plain", "error\n"); process.stderr.write("serve.mjs: " + e.message + "\n"); }
  });
  await new Promise((resolve, reject) => { server.once("error", reject); server.listen(port, "127.0.0.1", resolve); });
  port = server.address().port;
  origin = "http://127.0.0.1:" + port;
  return { url: origin + page, port, out, address: server.address().address, close: () => new Promise((r) => { server.close(r); server.closeAllConnections(); }) };
}

async function main(argv) {
  const o = { port: PORT, out: null, engine: ENGINE };
  const usage = (msg) => { process.stderr.write("serve.mjs: " + msg + "\nusage: node serve.mjs [--port " + PORT + "] [--out <dir>] [--engine <abs path>]\n"); process.exit(2); };
  for (let i = 0; i < argv.length; i += 2) {
    const key = argv[i].slice(2), v = argv[i + 1];
    if (!argv[i].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i]);
    if (v === undefined || v === "" || v.startsWith("--")) usage(argv[i] + " needs a value");
    o[key] = key === "port" ? Number(v) : v;
  }
  if (!Number.isInteger(o.port) || o.port < 1 || o.port > 65535) usage("--port must be 1 to 65535");
  if (!isAbsolute(o.engine) || !existsSync(o.engine)) usage("--engine must be the absolute path of a file");
  let s;
  try { s = await startServer({ ...o, awake: stayAwake(), onLine: (row) => { if (row.type === "end" || row.type === "failed") console.log(row.type === "end" ? "done    " + row.invalid + " invalid, " + row.controlsMissed + " controls not caught" : "STOPPED " + row.text); } }); }
  catch (e) { usage(e.code === "EADDRINUSE" ? "port " + o.port + " is taken, give another with --port" : e.message); }
  console.log("open    " + s.url + "\nlogs    " + s.out + "\nhost    " + (process.env.QUIET_LOCK_HOST || "unknown: not started by quiet-lock, so no log of this server can count") +
    "\nstop    Ctrl-C, after the page says done");
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
