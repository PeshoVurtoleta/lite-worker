// time.mjs [K] [ms]: readInto(), base (81ce2778) against new (B1). REPORTED only. count 2, shared, real threads.
// Fresh process per cell and round, ABBA over the rounds. The timed loop does no tear check.
import { Worker, isMainThread, workerData, parentPort } from "node:worker_threads";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { loadavg, cpus } from "node:os";
import { fileURLToPath } from "node:url";
const SELF = fileURLToPath(import.meta.url);
function shim(port) {
  const subs = new Map(), raw = new Set();
  port.on("message", (m) => { if (m && m.__t) { for (const f of subs.get(m.__t) || []) f(m.d); } else for (const f of raw) f(m); });
  return { post: (t, d) => port.postMessage({ __t: t, d }), on: (t, f) => { if (!subs.has(t)) subs.set(t, new Set()); subs.get(t).add(f); return () => subs.get(t).delete(f); },
    send: (b) => port.postMessage(b, [b]), onRaw: (f) => { raw.add(f); return () => raw.delete(f); } };
}
if (!isMainThread) {
  const { lanes, pause, stop, build } = workerData;
  const { frameChannel } = await import(`./b/${build}.js`);
  const p = frameChannel(shim(parentPort), 1, { role: "producer", capacity: lanes, count: 2, mode: "shared" });
  const s = new Int32Array(stop); let n = 1, sink = 0;
  const fill = (v) => { for (let i = 0; i < v.length; i++) v[i] = n; };
  p.produce(fill);
  setTimeout(() => {
    if (pause === "idle") Atomics.wait(s, 0, 0);
    else while (Atomics.load(s, 0) === 0) for (let k = 0; k < 200; k++) { p.produce(fill); n = n === 8000000 ? 1 : n + 1; for (let q = 0; q < pause; q++) sink = (sink + q) | 0; }
    s[1] = sink; process.exit(0);
  }, 50);
} else if (process.argv[2] === "cell") {
  const [build, lanes, pause, ms] = [process.argv[3], +process.argv[4], process.argv[5] === "idle" ? "idle" : +process.argv[5], +process.argv[6]];
  const { frameChannel } = await import(`./b/${build}.js`);
  const stop = new SharedArrayBuffer(8), w = new Worker(SELF, { workerData: { lanes, pause, stop, build } });
  const c = frameChannel(shim(w), 1, { role: "consumer", capacity: lanes, count: 2, mode: "shared" });
  const dst = new Float32Array(lanes);
  while (!c.shared || !c.hasNew) await new Promise((r) => setTimeout(r, 2));
  await new Promise((r) => setTimeout(r, 80));
  const run = (lim) => { let ok = 0, no = 0; const t = performance.now(); let el = 0; while ((el = performance.now() - t) < lim) for (let k = 0; k < 200; k++) { if (c.readInto(dst)) ok++; else no++; } return { ok, no, el }; };
  run(100);
  const r = run(ms);
  Atomics.store(new Int32Array(stop), 0, 1); Atomics.notify(new Int32Array(stop), 0); await new Promise((e) => w.once("exit", e));
  console.log(JSON.stringify(r));
} else {
  const K = +process.argv[2] || 9, MS = +process.argv[3] || 500;
  const sha = (f) => createHash("sha256").update(readFileSync(new URL(`./b/${f}.js`, import.meta.url))).digest("hex").slice(0, 8);
  console.log(new Date().toISOString(), "| host", cpus()[0].model, cpus().length, "cores", process.arch, "| node", process.version, "| load1 start", loadavg()[0].toFixed(2), "|", process.env.QUIET_LOCK_HOST || "host state unknown");
  console.log(`base ${sha("base")} new ${sha("new")} | K ${K} rounds, ${MS} ms per cell after 100 ms warm-up, ABBA, fresh process per cell`);
  const cells = []; for (const lanes of [16, 64, 512, 4096]) for (const pause of [0, 300, "idle"]) cells.push({ lanes, pause, base: [], new: [] });
  for (let k = 0; k < K; k++) for (const c of cells) for (const b of k % 2 ? ["new", "base"] : ["base", "new"])
    c[b].push(JSON.parse(execFileSync(process.execPath, [SELF, "cell", b, String(c.lanes), String(c.pause), String(MS)], { encoding: "utf8" })));
  const sorted = (a) => [...a].sort((x, y) => x - y), med = (a) => sorted(a)[a.length >> 1];
  const rng = (a, d) => { const s = sorted(a); return `${med(a).toFixed(d)} [${s[0].toFixed(d)}..${s[s.length - 1].toFixed(d)}]`; };
  console.log("load1 end", loadavg()[0].toFixed(2), "\nmedian [min..max] over the rounds; good = M good reads/s; false = % of calls; ns = per call, false ones included; ratio = median of per-round new/base ns");
  for (const c of cells) {
    for (const b of ["base", "new"]) console.log(String(c.lanes).padStart(4), "pause", String(c.pause).padStart(4), b.padEnd(4), "good", rng(c[b].map((r) => r.ok / r.el / 1000), 2), "| false%", rng(c[b].map((r) => 100 * r.no / (r.ok + r.no)), 2), "| ns", rng(c[b].map((r) => r.el * 1e6 / (r.ok + r.no)), 1));
    console.log("      ratio", rng(c.new.map((r, i) => (r.el / (r.ok + r.no)) / (c.base[i].el / (c.base[i].ok + c.base[i].no))), 2), "| good ratio", rng(c.new.map((r, i) => (r.ok / r.el) / (c.base[i].ok / c.base[i].el)), 2));
  }
}
