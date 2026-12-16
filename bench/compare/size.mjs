// Scenario 6 (PREREG.md, P1): what it costs to adopt each library. Not a timing.
//
//   node bench/compare/size.mjs --engine <abs path of Worker.js> --libs <abs folder> --esbuild <abs path of esbuild/lib/main.js> [--json]
//
// Two sizes per library, all by one esbuild with the same settings: the whole module, and only the exports the scenarios use,
// imported by name, as an application's bundler does it. Each minified, then also gzipped (Node's zlib, level 9).
// esbuild keeps licence comments by default, so a user ships them and they count here; the column "licence" is their share of the
// minified bytes. Runtime dependencies come from each package.json. What has to be set up is a table by hand: each entry names its
// source, and the program looks the line up and stops when it is not there. esbuild is no dependency: its path is given.
// Exit codes: 0 done, 1 refused or failed, 2 usage.
import { createHash } from "node:crypto";
import { readFileSync, realpathSync } from "node:fs";
import { dirname, isAbsolute, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gzipSync } from "node:zlib";
import { LIBS, checkLibs, fetchText } from "./libs.mjs";

const ROOT = fileURLToPath(new URL("../../", import.meta.url));
const sha256 = (data) => createHash("sha256").update(data).digest("hex");

// lib "lite-worker" = the engine. The uses are the ones of the scenarios; lite-worker has two because an application takes one or the other.
export const USES = [
  { lib: "lite-worker", names: ["mailbox"] },
  { lib: "lite-worker", names: ["defineWorker"] },
  { lib: "comlink", names: ["wrap", "expose"] },
  { lib: "ringbuf", names: ["RingBuffer"] },
  { lib: "sabcom", names: ["createBuffer", "open"] }
];

// quote: a piece of one line of `file` (in the package; for lite-worker, in this repository). null: the text is silent, and `text` says so.
const COOP = "Cross-Origin-Opener-Policy: same-origin";
export const SETUP = [
  { lib: "lite-worker", what: "headers", text: "none; COOP and COEP for the shared-memory path, without them records go as messages", file: "README.md", quote: "**Fallback.** Without it, each record is one message" },
  { lib: "lite-worker", what: "worker file", text: "none: the worker is a function, which cannot use anything around it", file: "README.md", quote: "there is no separate worker file and no build step" },
  { lib: "lite-worker", what: "receiving", text: "a callback: watch() wakes by itself, or drain() in the application's own loop", file: "README.md", quote: "call `drain()` from your own loop" },
  { lib: "comlink", what: "headers", text: "none: its README asks for none", file: "README.md", quote: null },
  { lib: "comlink", what: "worker file", text: "yes", file: "README.md", quote: "const worker = new Worker(\"worker.js\");" },
  { lib: "comlink", what: "receiving", text: "nothing: the worker's functions are called", file: "README.md", quote: "Comlink.expose(obj);" },
  { lib: "ringbuf", what: "headers", text: "COOP and COEP", file: "README.md", quote: COOP },
  { lib: "ringbuf", what: "worker file", text: "the application's own; the library starts none and does not hand the buffer over", file: "README.md", quote: null },
  { lib: "ringbuf", what: "receiving", text: "a polling loop: pop() returns at once and nothing wakes the reader", file: "dist/index.d.ts", quote: "Returns the number of elements read from the queue" },
  { lib: "sabcom", what: "headers", text: "COOP and COEP", file: "README.md", quote: COOP },
  { lib: "sabcom", what: "worker file", text: "the application's own, and it hands the buffer over", file: "README.md", quote: "Create worker threads (you create them" },
  { lib: "sabcom", what: "receiving", text: "a loop of read() or readSync(), which wait, with a timeout to catch", file: "README.md", quote: "timeout?: number; // milliseconds, default: 5000" }
];

// One bundle. names: null = every export the module has.
export async function measure(esbuild, file, names) {
  const what = names === null ? "*" : "{ " + names.join(", ") + " }";
  const build = async (legalComments) => {
    const out = await esbuild.build({
      stdin: { contents: "export " + what + " from " + JSON.stringify(file) + ";", resolveDir: dirname(file), loader: "js" },
      bundle: true, minify: true, format: "esm", platform: "browser", write: false, logLevel: "silent",
      tsconfigRaw: "{}",                  // Comlink's package has a tsconfig.json of its own: the same settings for everybody
      legalComments
    });
    return Buffer.from(out.outputFiles[0].contents);
  };
  const code = await build("eof"), bare = await build("none");       // "eof" is esbuild's default for a bundle
  return { min: code.length, gzip: gzipSync(code, { level: 9 }).length, licence: code.length - bare.length, code: code.toString("utf8") };
}

function setupOf(entry, dir) {
  const { lib, what, text, file, quote } = entry;
  if (quote === null) return { lib, what, text, source: file + " says nothing about it", quote };
  const lines = readFileSync(join(dir, file), "utf8").split("\n"), at = lines.findIndex((l) => l.includes(quote));
  if (at < 0) throw new Error(lib + "/" + file + " has no line with: " + quote);
  return { lib, what, text, source: file + ":" + (at + 1), quote };
}

export async function sizes({ engine, libs, esbuild: path }) {
  for (const name of Object.keys(LIBS)) {
    const problems = await checkLibs(libs, [name]);
    if (problems.length !== 0) throw new Error("refused: " + problems.join("; ") + "\n" + fetchText(name));
  }
  const loaded = await import(pathToFileURL(path).href), esbuild = loaded.default || loaded;
  const source = readFileSync(engine, "utf8"), version = /^export const VERSION = "([^"]+)";$/m.exec(source);
  if (version === null) throw new Error("no VERSION in " + engine);
  const places = { "lite-worker": { dir: ROOT, file: engine, version: version[1], sha256: sha256(source) } };
  for (const [name, lib] of Object.entries(LIBS)) {
    const dir = join(libs, name);
    places[name] = { dir, file: join(dir, lib.entry), version: lib.version, sha256: lib.files[lib.entry] };
  }
  const rows = [];
  async function row(lib, names) {
    const place = places[lib], m = await measure(esbuild, place.file, names);
    rows.push({ lib, part: names === null ? "whole module" : names.join(" + "), min: m.min, gzip: m.gzip, licence: m.licence });
  }
  for (const lib of Object.keys(places)) {
    await row(lib, null);
    for (const use of USES) if (use.lib === lib) await row(lib, use.names);
  }
  const packages = Object.entries(places).map(([lib, p]) => {
    const pkg = JSON.parse(readFileSync(join(p.dir, "package.json"), "utf8"));
    const list = (o) => Object.entries(o || {}).map(([n, v]) => n + "@" + v);
    return { lib, name: pkg.name, version: p.version, licence: pkg.license, sha256: p.sha256, dependencies: list(pkg.dependencies), peerDependencies: list(pkg.peerDependencies) };
  });
  return {
    type: "size", scenario: 6, node: process.version, zlib: process.versions.zlib, esbuild: { version: esbuild.version, path }, engine, libs,
    packages, rows, setup: SETUP.map((s) => setupOf(s, places[s.lib].dir))
  };
}

export function textOf(r) {
  const deps = (p) => (p.dependencies.length === 0 ? "0" : p.dependencies.join(" ")) + (p.peerDependencies.length === 0 ? "" : " (peer: " + p.peerDependencies.join(" ") + ")");
  const out = ["esbuild " + r.esbuild.version + ", Node " + r.node + ", zlib " + r.zlib + ", gzip level 9. Bytes.", "",
    "| Library | What is imported | min | min + gzip | licence comments in min |", "|---|---|---:|---:|---:|"];
  for (const x of r.rows) out.push("| " + [x.lib, x.part, x.min, x.gzip, x.licence].join(" | ") + " |");
  out.push("", "Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, lite-worker an ESM one only. The sizes are of the ESM build of each.");
  out.push("", "| Library | Version | Licence | Runtime dependencies | sha256 of the module |", "|---|---|---|---|---|");
  for (const p of r.packages) out.push("| " + [p.lib, p.version, p.licence, deps(p), p.sha256].join(" | ") + " |");
  out.push("", "| Library | To set up | | Source |", "|---|---|---|---|");
  for (const s of r.setup) out.push("| " + [s.lib, s.what, s.text, s.source].join(" | ") + " |");
  return out.join("\n") + "\n";
}

async function main(argv) {
  const o = { engine: null, libs: null, esbuild: null };
  let json = false;
  const usage = (msg) => {
    process.stderr.write("size.mjs: " + msg + "\nusage: node bench/compare/size.mjs --engine <abs path of Worker.js> --libs <abs folder> --esbuild <abs path of esbuild/lib/main.js> [--json]\n" +
      Object.keys(LIBS).map(fetchText).join("\n") + "\n");
    process.exit(2);
  };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--json") { json = true; continue; }
    const key = argv[i].slice(2), v = argv[++i];
    if (!argv[i - 1].startsWith("--") || !Object.prototype.hasOwnProperty.call(o, key)) usage("unknown option " + argv[i - 1]);
    if (v === undefined || !isAbsolute(v)) usage("--" + key + " needs an absolute path");
    o[key] = v;
  }
  for (const key of Object.keys(o)) if (o[key] === null) usage("--" + key + " is missing");
  try {
    const r = await sizes(o);
    process.stdout.write(json ? JSON.stringify(r) + "\n" : textOf(r));
  } catch (e) { process.stderr.write("size.mjs: " + e.message + "\n"); process.exitCode = 1; }
}
if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main(process.argv.slice(2));
