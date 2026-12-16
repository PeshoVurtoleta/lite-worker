// One run: this process and one worker_threads Worker, one arm. Prints one JSON line on stdout, whatever
// happens, and a "." on stderr every 5 s while its main thread turns or records arrive (run.mjs kills a silent child).
//
//   node node-child.mjs '{"cell":"F1","dir":"mw","arm":"mb-shared","ms":300,"engine":"/abs/Worker.js"}'
//
// Optional keys: control (controls.mjs), stallMs, slow (else the Node table's), burn (instead of the cell's), round;
// registry, libs, libSha: arms from another folder, and the packages they need (loadArm() in side.mjs). The row of such an arm has a libSha.
import { createHash } from "node:crypto";
import { readFileSync, writeSync } from "node:fs";
import { PerformanceObserver, constants, performance } from "node:perf_hooks";
import { pathToFileURL } from "node:url";
import v8 from "node:v8";
import { MessageChannel, Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { DIRS, PACE_MS, SLOW, STALL_MS, cellById } from "./cells.mjs";
import { wrapControl } from "./controls.mjs";
import { CTL_WORDS, SEEN, loadArm, runConsumer, runProducer, summarize } from "./side.mjs";

const tick = () => new Promise((r) => setTimeout(r, 5));
const allocated = () => v8.getHeapStatistics().total_allocated_bytes;

// From go to finish on this isolate; `whole` = also the process (the main thread asks for it).
function makeMeter(whole) {
  const gc = { minor: 0, major: 0, incremental: 0, weakcb: 0 };
  const KIND = {
    [constants.NODE_PERFORMANCE_GC_MINOR]: "minor", [constants.NODE_PERFORMANCE_GC_MAJOR]: "major",
    [constants.NODE_PERFORMANCE_GC_INCREMENTAL]: "incremental", [constants.NODE_PERFORMANCE_GC_WEAKCB]: "weakcb"
  };
  const count = (list) => { for (const e of list) gc[KIND[e.detail.kind]]++; };
  const obs = new PerformanceObserver((list) => count(list.getEntries()));
  let rss = 0, maxRss = 0, cpu = null, thread = null, bytes = 0;
  return {
    start() {
      obs.observe({ entryTypes: ["gc"] });
      if (whole) {
        rss = process.memoryUsage.rss();
        maxRss = process.resourceUsage().maxRSS * 1024;      // libuv gives KB, on macOS too
        cpu = process.cpuUsage();
      }
      thread = process.threadCpuUsage();
      bytes = allocated();
    },
    async stop() {
      const out = { alloc: allocated() - bytes };
      const t = process.threadCpuUsage(thread);
      out.threadUs = t.user + t.system;
      if (whole) {
        const c = process.cpuUsage(cpu), end = process.resourceUsage().maxRSS * 1024;
        out.processUs = c.user + c.system;
        out.mem = { rssGo: rss, maxRssGo: maxRss, maxRssEnd: end, growth: Math.max(0, end - rss) };
      }
      await tick();                       // GC entries arrive in a later turn
      count(obs.takeRecords());
      obs.disconnect();
      out.gc = gc;
      return out;
    }
  };
}

// performance.now() has another origin in each thread; hrtime has one per process.
function clockShift(base) {
  let best = Infinity, shift = 0;
  for (let i = 0; i < 20; i++) {
    const a = process.hrtime.bigint(), t = performance.now(), b = process.hrtime.bigint();
    const width = Number(b - a);
    if (width < best) { best = width; shift = Number((a + b) / 2n - base) / 1e6 - t; }
  }
  return shift;
}

// The envelope and the dispatch of a WorkerHandle / ctx, over a worker_threads port.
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

// Run this thread's end. port: the Worker (main thread) or parentPort.
async function side(cfg, port, ctl, base, whole) {
  const cell = cellById(cfg.cell);
  if (cell === null) throw new Error("unknown cell '" + cfg.cell + "'");
  if (!DIRS.includes(cfg.dir)) throw new Error("unknown direction '" + cfg.dir + "'");
  const loaded = await loadArm(cfg.arm, cfg);
  let arm = loaded.arm;
  if (!arm.supports(cell)) throw new Error("arm " + cfg.arm + " does not support cell " + cfg.cell);
  if (cfg.control) arm = wrapControl(cfg.control, arm);
  const env = {
    dir: cfg.dir, ms: cfg.ms, stallMs: cfg.stallMs || STALL_MS, burn: cfg.burn === undefined ? null : cfg.burn,
    slow: cfg.slow === undefined ? SLOW.node[cell.id] : cfg.slow,
    ctl: new Int32Array(ctl), lite: null, port: null, libs: loaded.libs,
    now: () => performance.now(), shift: () => clockShift(base),
    turn: setImmediate, frame: (fn) => setTimeout(fn, PACE_MS),
    meter: makeMeter(whole)
  };
  let engineSha = null;
  if (arm.transport === "lite") {
    engineSha = createHash("sha256").update(readFileSync(cfg.engine)).digest("hex");
    const { mailbox } = await import(pathToFileURL(cfg.engine).href);
    if (mailbox.OK !== 0 || mailbox.FULL !== 1) throw new Error("mailbox.OK / FULL are not 0 / 1");
    env.lite = liteTransport(port, mailbox);
  } else {
    env.port = { post: (msg, transfer) => port.postMessage(msg, transfer), onmessage: (fn) => port.on("message", fn) };
  }
  const producing = (cfg.dir === "mw") === whole;
  const result = await (producing ? runProducer : runConsumer)(env, cell, arm);
  return { result, engineSha, libSha: loaded.libSha };
}

function main(cfg) {
  const row = { type: cfg.control ? "control" : "run", cell: cfg.cell, dir: cfg.dir, arm: cfg.arm, round: cfg.round === undefined ? null : cfg.round };
  if (cfg.control) row.control = cfg.control;
  let printed = false;
  function print(more) {
    if (printed) return;
    printed = true;
    const line = JSON.stringify(Object.assign(row, more)) + "\n";
    for (let at = 0; at < line.length;) at += writeSync(1, line.slice(at));
    process.exit(0);
  }
  const crash = (e) => {
    const text = String((e && e.message) || e);
    const kind = text.startsWith("no progress") ? "timeout" : "crash";
    print({ valid: false, reasons: [{ kind, text: kind === "crash" ? "crash: " + text : text }], engineSha: null });
  };
  process.on("uncaughtException", crash);
  process.on("unhandledRejection", crash);
  const parent = process.ppid;
  setInterval(() => {
    if (process.ppid !== parent) process.exit(1);            // run.mjs is gone
    writeSync(2, ".");
  }, 5000).unref();

  const ctl = new SharedArrayBuffer(CTL_WORDS * 4), base = process.hrtime.bigint();
  const { port1, port2 } = new MessageChannel();             // results: never on the port that is measured
  const worker = new Worker(new URL(import.meta.url), { workerData: { cfg, ctl, base, out: port2 }, transferList: [port2] });
  worker.on("error", crash);
  worker.on("exit", (code) => crash(new Error("the worker exited early, code " + code)));
  const other = new Promise((resolve) => port1.once("message", resolve));
  Promise.all([side(cfg, worker, ctl, base, true), other]).then(([mine, theirs]) => {
    const p = cfg.dir === "mw" ? mine : theirs, c = cfg.dir === "mw" ? theirs : mine;
    const pm = p.result.meter, cm = c.result.meter, whole = mine.result.meter;
    const out = summarize(cellById(cfg.cell), p.result, c.result);
    if (p.engineSha !== c.engineSha) {
      out.valid = false;
      out.reasons.push({ kind: "engine", text: "the two threads loaded different engines" });
    }
    out.engineSha = p.engineSha;
    if (mine.libSha !== null) out.libSha = mine.libSha;      // each thread has checked its own
    out.cpu = { processUs: whole.processUs, producerUs: pm.threadUs, consumerUs: cm.threadUs };
    out.gc = { producer: pm.gc, consumer: cm.gc };
    out.alloc = { producer: pm.alloc, consumer: cm.alloc };
    out.mem = whole.mem;
    print(out);
  }).catch(crash);
}

if (isMainThread) {
  main(JSON.parse(process.argv[2]));
} else {
  const { cfg, ctl, base, out } = workerData;
  // Beats for a main thread that is busy with a backlog. It also keeps this thread until the main one ends the
  // process: an early exit is a crash.
  const seen = new Int32Array(ctl);
  let last = 0;
  setInterval(() => { const n = Atomics.load(seen, SEEN); if (n !== last) { last = n; writeSync(2, "."); } }, 5000);
  out.postMessage(await side(cfg, parentPort, ctl, base, false));
}
