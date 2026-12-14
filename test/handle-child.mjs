// test/handle-child.mjs -- child process for the handle tests in Worker.test.js.
// Not a test by itself (it is not listed in `npm test`; run bare it only prints usage).
//
//   node [--unhandled-rejections=none | --expose-gc] test/handle-child.mjs <mode> <engine> [control]
//
// <engine> is the ABSOLUTE path of the Worker.js build to run (never source on stdin: LEDGER D7),
// so the same child runs on any build. Modes:
//   exit    (A2)  a real thread: a failing call() with timeout 60000, no terminate() / destroy()
//                 before the verdict. The process must end by itself; the parent kills it at 10 s.
//   reply   (A9b) a real thread: a handler returns a function; prints how that call() ended and
//                 that the worker still answers the next one.
//   reject  (A6)  async post() handlers that reject, under --unhandled-rejections=none.
//                 Prints one JSON line.
//   alloc   (A12) 4,000,000 calls of post(), send() and the worker's ctx.send(), GC events counted
//                 per window (--expose-gc). [control] = freshPost | freshSend | freshXfer builds a
//                 must-fail control; an anchor that does not match exactly once exits 3.
// Exit codes: 0 done, 2 bad usage, 3 a control did not apply.

import { Worker as NodeWorker } from "node:worker_threads";
import { PerformanceObserver, constants } from "node:perf_hooks";
import { pathToFileURL, fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const [, , MODE, ENGINE, CONTROL] = process.argv;
if (!MODE || !ENGINE) { console.log("usage: handle-child.mjs <exit|reply|reject|alloc> <absolute engine path> [control]"); process.exit(0); }

const NativeURL = globalThis.URL;
const sources = new Map();
let urlN = 0;
globalThis.Blob = class { constructor(parts) { this.s = parts.join(""); } };
globalThis.URL = class extends NativeURL {
  static createObjectURL(b) { const u = "blob:child/" + ++urlN; sources.set(u, b.s); return u; }
  static revokeObjectURL(u) { sources.delete(u); }
};

const load = () => import(pathToFileURL(ENGINE).href);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const turns = async () => { for (let i = 0; i < 3; i++) await new Promise((r) => setImmediate(r)); };

if (MODE === "exit" || MODE === "reply") {
  // A Worker shim over a real thread; the thread runs the serialized source via thread-entry.mjs.
  const ENTRY = join(dirname(fileURLToPath(import.meta.url)), "torture", "thread-entry.mjs");
  globalThis.Worker = class {
    constructor(url) {
      this.n = new NodeWorker(ENTRY, { workerData: { source: sources.get(url) } });
      this.n.on("message", (d) => { if (this.onmessage) this.onmessage({ data: d }); });
    }
    postMessage(d, t) { this.n.postMessage(d, t); }
    terminate() { this.n.terminate(); }
  };
  const { defineWorker } = await load();
  const h = defineWorker((ctx) => { ctx.on("echo", (d) => d); ctx.on("fn", () => () => 1); }).spawn();
  await h.call("echo", 1);
  if (MODE === "reply") {
    let name = "resolved?";
    await h.call("fn", null, { timeout: 5000 }).catch((e) => { name = e.name; });
    console.log(name + " | next call " + await h.call("echo", 2, { timeout: 5000 }).catch((e) => e.message));
    process.exit(0);
  }
  h._worker.n.unref(); // the thread no longer keeps the process alive; nothing else may either
  let line = "resolved?";
  await h.call("echo", () => 1, { timeout: 60000 }).catch((e) => { line = e.name + " pending " + h._pending.size; });
  console.log(line);
  // No terminate() / destroy() here: they would clear the timer and hide the leak.
} else if (MODE === "reject") {
  globalThis.Worker = class {
    constructor(url) {
      this.onmessage = this.onerror = this.onmessageerror = null;
      this.self = { onmessage: null, close() {}, postMessage: (d) => { const c = structuredClone(d); queueMicrotask(() => { if (this.onmessage) this.onmessage({ data: c }); }); } };
      new Function("self", sources.get(url))(this.self);
    }
    postMessage(d) { const c = structuredClone(d); queueMicrotask(() => { if (this.self.onmessage) this.self.onmessage({ data: c }); }); }
    terminate() {}
  };
  const { defineWorker } = await load();
  const G = globalThis.__g = { handler: 0, then: 0, rejected: null };
  const h = defineWorker((ctx) => {
    ctx.on("rej", async () => { throw new Error("R"); });
    ctx.on("res", async () => 1);
    ctx.on("thenable", () => { __g.handler++; return { then() { __g.then++; } }; });
    ctx.on("sync", () => { throw new Error("S"); });
    // a Promise subclass with its own then(): calling it would start work post() leaves alone today
    ctx.on("lazy", () => {
      class L extends Promise { constructor(f) { super((r) => r()); this.f = f; } then(a, b) { __g.then++; return new Promise(this.f).then(a, b); } }
      return new L((_, j) => j(new Error("LAZY ran")));
    });
    ctx.on("handled", () => { const p = Promise.reject(new Error("H")); p.catch(() => {}); return p; });
    ctx.on("getter", async () => { throw (__g.rejected = { get message() { throw new Error("from the getter"); } }); });
  }).spawn();
  let errors = [], unhandled = [];
  const reasonText = (e) => { if (e === G.rejected) return "SAME"; try { return String(e && e.message); } catch { return "unprintable"; } };
  process.on("unhandledRejection", (e) => { unhandled.push(reasonText(e)); });
  h.on("error", (d) => errors.push(d.message));
  const res = {};
  for (const t of ["rej", "res", "thenable", "sync", "lazy", "handled", "getter"]) {
    errors = []; unhandled = []; G.handler = 0; G.then = 0;
    h.post(t, 1); await turns();
    res[t] = { errors, unhandled, handler: G.handler, then: G.then };
  }
  console.log(JSON.stringify(res));
  process.exit(0);
} else if (MODE === "alloc") {
  const N = 4e6;
  const { defineWorker } = await load();
  if (typeof globalThis.gc !== "function") { console.log("run with --expose-gc"); process.exit(2); }
  const C = { minor: 0, major: 0, other: 0 };
  const obs = new PerformanceObserver((l) => {
    for (const e of l.getEntries()) {
      const k = e.detail.kind;
      C[k === constants.NODE_PERFORMANCE_GC_MINOR ? "minor" : k === constants.NODE_PERFORMANCE_GC_MAJOR ? "major" : "other"]++;
    }
  });
  // One window: warm up, force a GC, let its event arrive, then count only the N calls.
  const win = async (f) => {
    f(20000); globalThis.gc(); await wait(50); await wait(50);
    C.minor = C.major = C.other = 0; obs.observe({ entryTypes: ["gc"] });
    f(N); await wait(50); await wait(50);
    obs.disconnect(); return { minor: C.minor, major: C.major, other: C.other };
  };
  const stub = { a: null, b: null, postMessage(d, t) { this.a = d; this.b = t; } }; // keeps its arguments
  const ab = new ArrayBuffer(8), payload = { x: 1 };
  const out = {};

  const hp = defineWorker(() => {}); hp._worker = stub;
  if (CONTROL === "freshPost") Object.defineProperty(hp, "_tx", { get() { return { t: "", i: 0, d: null }; } });
  out.post = await win((n) => { for (let i = 0; i < n; i++) hp.post("x", payload); });

  const hs = defineWorker(() => {}); hs._worker = stub;
  if (CONTROL === "freshSend") Object.defineProperty(hs, "_t1", { get() { return [null]; } });
  out.send = await win((n) => { for (let i = 0; i < n; i++) hs.send(ab); });

  let src = defineWorker((ctx) => { globalThis.__ctx = ctx; })._source;
  if (CONTROL === "freshXfer") {
    const anchor = "function __xfer(buf, transfer) {";
    if (src.split(anchor).length !== 2) { console.log("control anchor does not match exactly once"); process.exit(3); }
    src = src.replace(anchor, anchor + " if (transfer === undefined && buf instanceof ArrayBuffer) return [buf];");
  }
  const self = { a: null, b: null, onmessage: null, postMessage(d, t) { this.a = d; this.b = t; }, close() {} };
  new Function("self", src)(self);
  const ctx = globalThis.__ctx;
  out.ctxSend = await win((n) => { for (let i = 0; i < n; i++) ctx.send(ab); });
  console.log(JSON.stringify(out));
  process.exit(0);
} else {
  console.log("unknown mode " + MODE); process.exit(2);
}
// exit mode ends here WITHOUT process.exit(): the process must end by itself.
