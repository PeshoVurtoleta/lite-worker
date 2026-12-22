import { Worker, isMainThread, workerData, parentPort } from "node:worker_threads";
import { readFileSync, writeFileSync } from "node:fs";
const dir = new URL("./", import.meta.url);
const src = readFileSync(new URL("head-626e4413.mjs", dir), "utf8");
const A = "if (Atomics.load(hdr, SEQ) === s0) {";
if (src.split(A).length !== 2) throw new Error("anchor");
const builds = {
  shipped: src,
  noCheck: src.replace(A, "if (true) {"),
  fence: src.replace(A, "if ((Atomics.store(globalThis.__priv, 0, 0), Atomics.load(hdr, SEQ)) === s0) {"),
};
for (const k in builds) if (isMainThread) writeFileSync(new URL(`build-${k}.mjs`, dir), builds[k]);
function shim(port) {
  const subs = new Map(), raw = new Set();
  port.on("message", m => { if (m && m.__t) { for (const f of subs.get(m.__t) || []) f(m.d); } else for (const f of raw) f(m); });
  return {
    post: (t, d) => port.postMessage({ __t: t, d }),
    on: (t, f) => { if (!subs.has(t)) subs.set(t, new Set()); subs.get(t).add(f); return () => subs.get(t).delete(f); },
    send: b => port.postMessage(b, [b]), onRaw: f => { raw.add(f); return () => raw.delete(f); },
  };
}
if (!isMainThread) {
  const { lanes, count, pause, stop } = workerData;
  const { frameChannel } = await import("./build-shipped.mjs");
  const p = frameChannel(shim(parentPort), 1, { role: "producer", capacity: lanes, count, mode: "shared" });
  const s = new Int32Array(stop); let n = 1, sink = 0;
  const fill = v => { for (let i = 0; i < v.length; i++) v[i] = n; };
  setTimeout(() => {
    while (Atomics.load(s, 0) === 0) for (let k = 0; k < 200; k++) { p.produce(fill); n = n === 8000000 ? 1 : n + 1; for (let q = 0; q < pause; q++) sink = (sink + q) | 0; }
    s[1] = sink; process.exit(0);
  }, 50);
} else {
  globalThis.__priv = new Int32Array(new SharedArrayBuffer(256));
  console.log(new Date().toISOString(), process.version, process.arch);
  const MS = +process.argv[2] || 1500;
  for (const name of ["shipped", "fence", "noCheck"]) for (const count of [2, 3]) for (const lanes of [16, 64, 512, 4096]) for (const pause of [0, 300]) {
    const { frameChannel } = await import(`./build-${name}.mjs`);
    const stop = new SharedArrayBuffer(8), w = new Worker(new URL(import.meta.url), { workerData: { lanes, count, pause, stop } });
    const c = frameChannel(shim(w), 1, { role: "consumer", capacity: lanes, count });
    const dst = new Float32Array(lanes); let ok = 0, torn = 0, no = 0, ex = "";
    while (!c.hasNew) await new Promise(r => setTimeout(r, 2));
    const t = performance.now();
    while (performance.now() - t < MS) for (let k = 0; k < 200; k++) {
      if (!c.readInto(dst)) { no++; continue; }
      ok++; const a = dst[0]; let bad = 0; for (let i = 1; i < lanes; i++) if (dst[i] !== a) { bad = i; break; }
      if (bad) { torn++; if (!ex) ex = `[0]=${a} [${bad}]=${dst[bad]} last=${dst[lanes - 1]}`; }
    }
    Atomics.store(new Int32Array(stop), 0, 1); await new Promise(r => w.once("exit", r));
    console.log(name.padEnd(8), "count", count, "lanes", String(lanes).padStart(4), "pause", String(pause).padStart(3), "mode", c.mode, "ok", ok, "false", no, "TORN", torn, ex);
  }
}
