// Checks of size.mjs and of the sha table in libs.mjs, on copies in a temporary folder.
//   node bench/compare/checks/size.mjs --engine <abs> --libs <abs> --esbuild <abs>
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { cpSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gunzipSync, gzipSync } from "node:zlib";
import { LIBS, checkLibs, loadLib } from "../libs.mjs";
import { SETUP, USES, measure } from "../size.mjs";

const arg = (name) => { const i = process.argv.indexOf("--" + name); if (i < 0 || !process.argv[i + 1]) { process.stderr.write("--" + name + " <abs path> is missing\n"); process.exit(2); } return process.argv[i + 1]; };
const ENGINE = arg("engine"), DIR = arg("libs"), ESBUILD = arg("esbuild");
const SIZE = fileURLToPath(new URL("../size.mjs", import.meta.url));
const sha256 = (d) => createHash("sha256").update(d).digest("hex");
let failed = 0;
async function check(name, fn) {
  try { const said = await fn(); process.stdout.write("ok    " + name + (said ? " -- " + said : "") + "\n"); }
  catch (e) { failed++; process.stdout.write("FAIL  " + name + " -- " + e.message + "\n"); }
}
const run = (libs, ...more) => spawnSync(process.execPath, [SIZE, "--engine", ENGINE, "--libs", libs, "--esbuild", ESBUILD, ...more], { encoding: "utf8" });
const loaded = await import(pathToFileURL(ESBUILD).href), esbuild = loaded.default || loaded;
const tmp = realpathSync(mkdtempSync(join(tmpdir(), "compare-size-")));
const fresh = () => { const to = mkdtempSync(join(tmp, "libs-")); cpSync(DIR, to, { recursive: true }); return to; };
function flip(file) { const b = readFileSync(file); b[b.length >> 1] ^= 1; writeFileSync(file, b); }

try {
  await check("libs: the folder is the one of the table", async () => {
    assert.deepEqual(await checkLibs(DIR), []);
    for (const [name, lib] of Object.entries(LIBS)) {
      const pkg = JSON.parse(readFileSync(join(DIR, name, "package.json"), "utf8"));
      assert.deepEqual([pkg.name, pkg.version, pkg.license], [lib.npm, lib.version, lib.licence]);
      assert.equal(Buffer.from(lib.sha512, "base64").length, 64);
    }
  });
  await check("libs: one changed byte in any file is refused, by name", async () => {
    let n = 0;
    for (const [name, lib] of Object.entries(LIBS)) for (const file of Object.keys(lib.files)) {
      const libs = fresh();
      flip(join(libs, name, file));
      const problems = await checkLibs(libs);
      assert.equal(problems.length, 1); assert.ok(problems[0].startsWith(name + "/" + file + " is not the file of"), problems[0]);
      await assert.rejects(loadLib(libs, name), (e) => e.message.startsWith("refused: ") && e.message.includes("npm pack " + lib.npm + "@" + lib.version));
      n++;
    }
    return n + " files";
  });
  await check("libs: a missing file, a wrong name, a relative folder and no folder are refused", async () => {
    const libs = fresh();
    rmSync(join(libs, "sabcom/build/index.js"));
    await assert.rejects(loadLib(libs, "sabcom"), /cannot be read: ENOENT[^]*npm pack sabcom@0\.1\.232/);
    await assert.rejects(loadLib(libs, "constructor"), /unknown library/); await assert.rejects(loadLib(DIR, "comlink", "dist/umd/comlink.js"), /not in the table/);
    await assert.rejects(checkLibs("libs"), /absolute path/); await assert.rejects(loadLib(undefined, "ringbuf"), /--libs[^]*npm pack ringbuf\.js@0\.4\.0/);
  });
  await check("libs: the same check over http, as a page does it", async () => {
    const libs = fresh();
    const server = createServer((req, res) => { try { res.end(readFileSync(join(libs, req.url))); } catch { res.statusCode = 404; res.end(); } });
    await new Promise((r) => server.listen(0, "127.0.0.1", r));
    try {
      const at = "http://127.0.0.1:" + server.address().port + "/";
      assert.deepEqual(await checkLibs(at), []);
      flip(join(libs, "ringbuf/dist/index.mjs")); rmSync(join(libs, "comlink/package.json"));
      const problems = await checkLibs(at);
      assert.equal(problems.length, 2); assert.match(problems[0], /^comlink\/package\.json cannot be read: HTTP 404/); assert.match(problems[1], /^ringbuf\/dist\/index\.mjs is not the file/);
    } finally { server.closeAllConnections(); server.close(); }
  });
  await check("libs: no static import, so a page can load the file", () => {
    assert.doesNotMatch(readFileSync(new URL("../libs.mjs", import.meta.url), "utf8"), /^\s*(import|export)\b[^\n]*\bfrom\b/m);
  });

  const first = run(DIR, "--json"), r = first.status === 0 ? JSON.parse(first.stdout) : null;
  await check("size: the same bytes twice, every row there", () => {
    assert.equal(first.status, 0, first.stderr);
    assert.equal(run(DIR, "--json").stdout, first.stdout);
    assert.deepEqual(r.rows.map((x) => x.lib + ": " + x.part), ["lite-worker: whole module", "lite-worker: mailbox", "lite-worker: defineWorker", "comlink: whole module", "comlink: wrap + expose",
      "ringbuf: whole module", "ringbuf: RingBuffer", "sabcom: whole module", "sabcom: createBuffer + open"]);
    for (const x of r.rows) assert.ok(x.gzip > 100 && x.gzip < x.min && x.licence >= 0 && x.licence < x.min, JSON.stringify(x));
    for (const x of r.rows) assert.ok(x.min <= r.rows.find((y) => y.lib === x.lib && y.part === "whole module").min, x.lib);
    assert.equal(r.packages[0].sha256, sha256(readFileSync(ENGINE))); assert.equal(r.esbuild.version, esbuild.version);
    assert.equal(r.setup.length, SETUP.length);
    const table = run(DIR).stdout;
    for (const x of r.rows) assert.ok(table.includes("| " + [x.lib, x.part, x.min, x.gzip, x.licence].join(" | ") + " |"), x.part);
  });
  await check("size: each bundle runs and exports what was asked for", async () => {
    for (const { lib, names } of USES) {
      const file = lib === "lite-worker" ? ENGINE : join(DIR, lib, LIBS[lib].entry);
      for (const want of [names, null]) {
        const m = await measure(esbuild, file, want), row = r.rows.find((x) => x.lib === lib && x.part === (want === null ? "whole module" : want.join(" + ")));
        assert.equal(Buffer.byteLength(m.code), row.min); assert.equal(gunzipSync(gzipSync(m.code, { level: 9 })).toString(), m.code);
        const out = join(tmp, "bundle-" + lib + "-" + (want === null ? "all" : want.join("-")) + ".mjs");
        writeFileSync(out, m.code);
        const all = Object.keys(await import(pathToFileURL(file).href)).filter((k) => k !== "default");
        assert.deepEqual(Object.keys(await import(pathToFileURL(out).href)).sort(), (want === null ? all : want).slice().sort(), lib);
      }
    }
  });
  await check("size: an export nobody imports adds to the whole module only", async () => {
    const file = join(tmp, "toy.js"), used = "export const a = (x) => x + 1;\n";
    writeFileSync(file, used);
    const before = [await measure(esbuild, file, null), await measure(esbuild, file, ["a"])];
    writeFileSync(file, used + "/** @license toy */\nexport const b = (x) => \"" + "0123456789".repeat(20) + "\" + x;\n");
    const after = [await measure(esbuild, file, null), await measure(esbuild, file, ["a"])];
    assert.ok(after[0].min - after[0].licence >= before[0].min + 200); assert.equal(after[1].min - after[1].licence, before[1].min); assert.ok(after[0].licence > 10);
  });
  await check("size: one changed byte in a library stops it, and so does a missing option", () => {
    const libs = fresh();
    flip(join(libs, "ringbuf/dist/index.mjs"));
    const bad = run(libs);
    assert.equal(bad.status, 1); assert.equal(bad.stdout, ""); assert.match(bad.stderr, /refused: ringbuf\/dist\/index\.mjs[^]*npm pack ringbuf\.js@0\.4\.0/);
    const none = spawnSync(process.execPath, [SIZE, "--engine", ENGINE], { encoding: "utf8" });
    assert.equal(none.status, 2); assert.match(none.stderr, /--libs is missing[^]*npm pack/);
  });
} finally { rmSync(tmp, { recursive: true }); }
process.stdout.write(failed === 0 ? "checks/size.mjs: all passed\n" : "checks/size.mjs: " + failed + " FAILED\n");
process.exitCode = failed === 0 ? 0 : 1;
