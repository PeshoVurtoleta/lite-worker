// test/handlers-child.mjs -- child process for the C68 test in handlers.test.js.
// Not a test by itself (it is not listed in `npm test`; run bare it only prints usage).
//
//   node [--unhandled-rejections=none] test/handlers-child.mjs <engine> <mode>
//
// <engine> is the ABSOLUTE path of the Worker.js build to run. A REAL worker thread (node:worker_threads)
// runs the serialized worker source: this same file is the thread's entry (see the isMainThread branch).
// Modes:
//   post   post() handlers that reject (async throw) or throw synchronously, then a timer that throws.
//          Prints one JSON line: { rej, syn, tim } each { errors, onError }.
//   rej    the "rej" handler only (used without the flag, to show what the flag changes).
// Exit codes: 0 done, 2 bad usage.
//
// WHAT THIS MODELS: a browser. In a browser a rejected promise in a worker raises "unhandledrejection"
// on the worker's global, not "error" on the Worker object, so onError never hears of it. Node ends a
// worker thread on an unhandled rejection (and then does raise "error" on the Worker object), so the
// child runs with --unhandled-rejections=none to get the browser's behaviour. What it cannot see: a
// real browser (no browser is run here), and the uncaught-error path of a worker that a browser reports
// through onerror -- only the control (a throw in a timer) stands for that.

import { Worker as NodeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { pathToFileURL, fileURLToPath } from "node:url";

if (!isMainThread) {
  // The worker thread: the serialized source runs unchanged with a `self` over parentPort.
  const self = {
    onmessage: null,
    postMessage: (d, t) => parentPort.postMessage(d, t),
    close: () => process.exit(0)
  };
  parentPort.on("message", (d) => { if (self.onmessage) self.onmessage({ data: d }); });
  new Function("self", workerData.source)(self);
} else {
  const [, , ENGINE, MODE] = process.argv;
  if (!ENGINE || !MODE) { console.log("usage: handlers-child.mjs <absolute engine path> <post|rej>"); process.exit(0); }
  if (MODE !== "post" && MODE !== "rej") { console.log("unknown mode " + MODE); process.exit(2); }

  const NativeURL = globalThis.URL;
  const sources = new Map();
  let urlN = 0;
  globalThis.Blob = class { constructor(parts) { this.s = parts.join(""); } };
  globalThis.URL = class extends NativeURL {
    static createObjectURL(b) { const u = "blob:handlers/" + ++urlN; sources.set(u, b.s); return u; }
    static revokeObjectURL(u) { sources.delete(u); }
  };
  const SELF = fileURLToPath(import.meta.url);
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = this.onerror = this.onmessageerror = null;
      this.n = new NodeWorker(SELF, { workerData: { source: sources.get(url) } });
      this.n.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
      this.n.on("error", (e) => { if (this.onerror) this.onerror({ type: "error", message: e && e.message, error: e }); });
    }
    postMessage(d, t) { this.n.postMessage(d, t); }
    terminate() { this.n.terminate(); }
  };

  const { defineWorker } = await import(pathToFileURL(ENGINE).href);
  // wait for a condition, not for a fixed time; false when it did not come within ms
  const until = async (cond, ms) => {
    const t0 = Date.now();
    while (!cond()) { if (Date.now() - t0 > ms) return false; await new Promise((r) => setTimeout(r, 5)); }
    return true;
  };

  const run = async (type, expectError) => {
    const rec = { errors: [], keys: [], onError: [] };
    const h = defineWorker((ctx) => {
      ctx.on("rej", async () => { throw new Error("R"); });
      ctx.on("syn", () => { throw new Error("S"); });
      ctx.on("tim", () => { setTimeout(() => { throw new Error("T"); }, 0); });
      ctx.on("echo", (d) => d);
    }, { onError: (e) => rec.onError.push(e.message) }).spawn();
    h.on("error", (d) => { rec.errors.push(d.message); rec.keys.push(Object.keys(d).join()); });
    await h.call("echo", 0).catch(() => {});             // the thread is up
    h.post(type, 1);
    rec.came = await until(() => rec.errors.length > 0 || rec.onError.length > 0, 5000);
    // Barrier: a reply that comes after the handler ran proves the worker is alive and has handled
    // everything posted before it; a thread that ended would reject this call instead.
    rec.alive = await h.call("echo", 1, { timeout: 2000 }).then((v) => v === 1, () => false);
    // A worker 'error' event of a thread that died is delivered as a macrotask: give the loop turns,
    // three round trips. With a dead thread each of them runs into its timeout instead.
    for (let i = 0; i < 3; i++) await h.call("echo", 2, { timeout: 500 }).catch(() => {});
    h.destroy();
    return rec;
  };

  const out = {};
  if (MODE === "post") {
    out.rej = await run("rej");
    out.syn = await run("syn");
    out.tim = await run("tim");
  } else {
    out.rej = await run("rej");
  }
  console.log(JSON.stringify(out));
  process.exit(0);
}
