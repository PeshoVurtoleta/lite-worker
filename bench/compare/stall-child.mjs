// Scenario 3 in Node: one run, this process and one worker_threads Worker, one arm. Started by stall.mjs; prints one JSON line, { valid, reasons, result, gcBefore, engineSha },
// whatever happens, and a "." on stderr every 5 s (mailbox-ab's runChild kills a silent child). The run itself is stalled() and consume() of stream.mjs.
//
//   node stall-child.mjs '{"scenario":3,"arm":"rb","engine":"/abs/Worker.js","libs":{"module":"file:///abs/libs.mjs","dir":"/abs/libs"}}'
import { createHash } from "node:crypto";
import { readFileSync, writeSync } from "node:fs";
import { PerformanceObserver, constants } from "node:perf_hooks";
import { pathToFileURL } from "node:url";
import v8 from "node:v8";
import vm from "node:vm";
import { MessageChannel, Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { CTL_WORDS, SET, armOf, consume, libsOf, stalled, textOf } from "./stream.mjs";

// The envelope and the dispatch of a WorkerHandle / ctx, over a worker_threads port, as in mailbox-ab/node-child.mjs: Node has no platform Worker.
function liteTransport(port, mailbox) {
  const typed = new Map(), tx = { t: "", i: 0, d: null }, none = [];
  port.on("message", (msg) => {
    if (msg === null || typeof msg !== "object" || msg.t === undefined) return;
    const set = typed.get(msg.t);
    if (set) set.forEach((fn) => fn(msg.d));
  });
  return {
    __lwMb: undefined,
    on(type, fn) {
      let set = typed.get(type);
      if (!set) { set = new Set(); typed.set(type, set); }
      set.add(fn);
      return () => { set.delete(fn); };
    },
    post(type, data, transfer) {
      tx.t = type; tx.d = data === undefined ? null : data;
      try { port.postMessage(tx, transfer || none); } finally { tx.d = null; }
    },
    mailbox(layout, options) { return mailbox(this, layout, options); }
  };
}

// port: the Worker (main thread) or parentPort.
async function envOf(cfg, arm, port) {
  const env = { dir: "mw", lite: null, port: null, libs: await libsOf(arm, cfg.libs), stallMs: 7000, now: () => performance.now(), turn: (fn) => { setImmediate(fn); } };
  if (arm.transport === "lite") {
    const { mailbox } = await import(pathToFileURL(cfg.engine).href);
    if (mailbox.OK !== 0 || mailbox.FULL !== 1) throw new Error("mailbox.OK / FULL are not 0 / 1");
    env.lite = liteTransport(port, mailbox);
    return env;
  }
  env.port = { post: (msg, transfer) => port.postMessage(msg, transfer), onmessage: (fn) => port.on("message", fn), endpoint: null };
  if (arm.lib === "comlink") env.port.endpoint = (await (await import(cfg.libs.module)).loadLib(cfg.libs.dir, "comlink", "dist/esm/node-adapter.mjs")).default(port);
  return env;
}

async function main(cfg) {
  let printed = false;
  function print(more) {
    if (printed) return;
    printed = true;
    const line = JSON.stringify(more) + "\n";
    for (let at = 0; at < line.length;) at += writeSync(1, line.slice(at));
    process.exit(0);
  }
  let engineSha = null;
  const crash = (e) => print({ valid: false, reasons: [{ text: textOf(e) }], result: null, engineSha });
  process.on("uncaughtException", crash);
  process.on("unhandledRejection", crash);
  const parent = process.ppid;
  setInterval(() => { if (process.ppid !== parent) process.exit(1); writeSync(2, "."); }, 5000).unref();

  // gc() for the sample before the stall, without a flag on the command line.
  v8.setFlagsFromString("--expose-gc");
  const gc = vm.runInNewContext("gc"), { NODE_PERFORMANCE_GC_MAJOR: MAJOR, NODE_PERFORMANCE_GC_FLAGS_FORCED: FORCED } = constants;
  let first = true, sampled = 0, gcBefore = 0;                                         // the forced major collections, as V8 reports them, up to the first sample
  const seen = new PerformanceObserver((list) => { for (const e of list.getEntries()) if (e.detail.kind === MAJOR && (e.detail.flags & FORCED) !== 0 && e.startTime < sampled) gcBefore++; });
  function sample() {
    if (first) { first = false; seen.observe({ entryTypes: ["gc"] }); gc(); sampled = performance.now(); setTimeout(() => seen.disconnect(), 50); }
    const { rss, heapUsed, external } = process.memoryUsage();
    return { rss, heap: heapUsed, external };
  }
  try {
    const arm = await armOf(cfg.arm);
    if (arm.transport === "lite") engineSha = createHash("sha256").update(readFileSync(cfg.engine)).digest("hex");
    const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)), marks = new Uint8Array(new SharedArrayBuffer(SET[3].most)), { port1, port2 } = new MessageChannel();
    let ready = false, failed = null;
    marks.fill(0);                        // its pages are there before the first sample
    const worker = new Worker(new URL(import.meta.url), { workerData: { cfg, ctl, marks, out: port2 }, transferList: [port2] });
    worker.on("error", (e) => { failed = textOf(e); });
    worker.on("exit", (code) => { if (failed === null) failed = "it exited early, code " + code; });
    port1.on("message", () => { ready = true; });
    const env = await envOf(cfg, arm, worker);
    const result = await stalled(cfg, arm, { ctl, env, ready: () => { if (failed !== null) throw new Error("the worker failed: " + failed); return ready; } }, sample);
    if (gcBefore === 0) throw new Error("no gc() ran before the stall");
    print({ valid: true, reasons: [], result, gcBefore, engineSha });
  } catch (e) { crash(e); }
}

if (isMainThread) await main(JSON.parse(process.argv[2]));
else {
  const { cfg, ctl, marks, out } = workerData;
  setInterval(() => {}, 1 << 30);         // a sleeping consumer does not keep its thread alive, and an early exit is a crash
  if (cfg.fault !== "silent") {
    const arm = await armOf(cfg.arm);
    consume(cfg, arm, { env: await envOf(cfg, arm, parentPort), ctl, marks, ready: () => out.postMessage("ready"), close() {} });
  }
}
