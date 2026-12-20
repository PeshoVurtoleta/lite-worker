// test/readme.test.js -- the README's quick start is run as it is printed there, and test/types/readme.ts holds the same text.
// Gates LEDGER F19 V18 (a round must not copy the buffer), V27 (snapshot answers more than once) and the copy that
// `npm run check` compiles (V29). The Worker below runs the serialized source in-process and TRANSFERS what is listed, as a
// real postMessage does, so a buffer left behind by a copy keeps its bytes and is seen. It is not a browser.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const read = (p) => readFileSync(new URL(p, import.meta.url), "utf8");
const quick = [...read("../README.md").matchAll(/```js\n([\s\S]*?)```/g)].map((m) => m[1]).filter((b) => b.includes("// per-frame: transfer a buffer in"));

test("README-1. test/types/readme.ts holds the quick start as the README prints it", () => {
  assert.equal(quick.length, 1, "one quick start in the README");
  assert.ok(read("./types/readme.ts").includes(quick[0].trimEnd()), "the copy differs: copy the README's block into test/types/readme.ts");
});

test("README-2. the quick start runs: 4 rounds leave no bytes behind, and snapshot answers twice with the worker's state", async () => {
  const sources = new Map(), real = { Blob: globalThis.Blob, Worker: globalThis.Worker, make: URL.createObjectURL, revoke: URL.revokeObjectURL };
  let urlN = 0;
  globalThis.Blob = class { constructor(parts) { this.src = parts.join(""); } };
  URL.createObjectURL = (b) => { const u = "blob:readme/" + ++urlN; sources.set(u, b.src); return u; };
  URL.revokeObjectURL = (u) => { sources.delete(u); };
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = null; this.dead = false;
      const pass = (to, d, t) => { const c = structuredClone(d, { transfer: t || [] }); queueMicrotask(() => { if (!this.dead && to.onmessage) to.onmessage({ data: c }); }); };
      this.self = { onmessage: null, close() {}, postMessage: (d, t) => pass(this, d, t) };
      this.postMessage = (d, t) => pass(this.self, d, t);
      new Function("self", sources.get(url))(this.self);
    }
    terminate() { this.dead = true; }
  };
  try {
    const { defineWorker } = await import("../Worker.js");
    // Each anchor must be in the README once: a rewritten quick start fails here, it does not pass unseen.
    let src = quick[0];
    const put = (a, b) => { assert.equal(src.split(a).length, 2, "anchor not found once: " + a); src = src.replace(a, () => b); };
    put('import { defineWorker } from "@zakkster/lite-worker";', "");
    put("  let state = new Float64Array(1024);", "  let state = new Float64Array(1024); state[3] = 7;");
    put("    ctx.send(f);", '    ctx.send(f); ctx.post("left", (buf.buffer || buf).byteLength);');
    put("sim.onRaw((buf) => { /* draw from buf, then send it back next frame */ });",
      'sim.on("error", (e) => out.errors.push(e.message)); sim.on("left", (n) => out.left.push(n)); sim.onRaw((buf) => { out.got.push(buf.byteLength); out.drawn.push(new Float64Array(buf.buffer)[5]); buf.fill(0); if (out.got.length < 4) sim.send(out.got.length === 2 ? buf.buffer : buf); });');
    put("sim.terminate();", 'out.snaps = [snap, await sim.call("snapshot", null, { timeout: 2000 })]; await out.until(() => out.left.length === 4); sim.terminate();');
    const until = async (cond) => { const t0 = Date.now(); while (!cond() && Date.now() - t0 < 3000) await new Promise((r) => setImmediate(r)); };
    const out = { left: [], got: [], drawn: [], errors: [], snaps: [], until };
    const AsyncFunction = Object.getPrototypeOf(async () => {}).constructor;
    await new AsyncFunction("defineWorker", "out", src)(defineWorker, out);
    assert.deepEqual(out.got, [8192, 8192, 8192, 8192], "4 frames came back whole");
    assert.deepEqual(out.left, [0, 0, 0, 0], "bytes left behind in the worker, per round (8192 = the frame was copied)");
    assert.deepEqual(out.drawn, new Array(4).fill(Math.sin(5)), "each frame was filled by the worker");
    assert.deepEqual(out.snaps.map((s) => [s.length, s[3]]), [[1024, 7], [1024, 7]], "both snapshots hold the state");
    assert.deepEqual(out.errors, [], "no handler threw");
  } finally {
    globalThis.Blob = real.Blob; globalThis.Worker = real.Worker; URL.createObjectURL = real.make; URL.revokeObjectURL = real.revoke;
  }
});
