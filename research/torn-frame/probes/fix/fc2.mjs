// fc2.mjs <ms> <rounds>: torn frames and good reads/s, interleaved builds. Adapted from research/resources-2026-12-13/fc.mjs.
import { Worker, isMainThread, workerData, parentPort } from "node:worker_threads";
import { readFileSync, writeFileSync } from "node:fs";
const dir = new URL("./", import.meta.url);
if (isMainThread) {
  const src = readFileSync(new URL("../Worker-base-81ce2778.js", dir), "utf8");
  const rep = (s, a, b) => { if (s.split(a).length !== 2) throw new Error("anchor " + a); return s.replace(a, () => b); };
  const fen = (n) => rep(rep(rep(src, "  var torn = 0;  ", "  var fence = null;\n  var torn = 0;  "), "      attachShared(m.sab);\n", `      attachShared(m.sab);\n      fence = new Int32Array(new SharedArrayBuffer(${n}));\n`),
    "        if (Atomics.load(hdr, SEQ) === s0) {", "        Atomics.store(fence, 0, 0);\n        if (Atomics.load(hdr, SEQ) === s0) {");
  const B = { base: src, base2: src, f4: fen(4), f256: fen(256), noCheck: rep(src, "if (Atomics.load(hdr, SEQ) === s0) {", "if (true) {") };
  for (const k in B) writeFileSync(new URL(`b-${k}.mjs`, dir), B[k]);
}
function shim(port) {
  const subs = new Map(), raw = new Set();
  port.on("message", (m) => { if (m && m.__t) { for (const f of subs.get(m.__t) || []) f(m.d); } else for (const f of raw) f(m); });
  return { post: (t, d) => port.postMessage({ __t: t, d }), on: (t, f) => { if (!subs.has(t)) subs.set(t, new Set()); subs.get(t).add(f); return () => subs.get(t).delete(f); },
    send: (b) => port.postMessage(b, [b]), onRaw: (f) => { raw.add(f); return () => raw.delete(f); } };
}
if (!isMainThread) {
  const { lanes, count, pause, stop, build } = workerData;
  const { frameChannel } = await import(`./b-${build}.mjs`);
  const p = frameChannel(shim(parentPort), 1, { role: "producer", capacity: lanes, count, mode: "shared" });
  const s = new Int32Array(stop); let n = 1, sink = 0;
  const fill = (v) => { for (let i = 0; i < v.length; i++) v[i] = n; };
  setTimeout(() => { while (Atomics.load(s, 0) === 0) for (let k = 0; k < 200; k++) { p.produce(fill); n = n === 8000000 ? 1 : n + 1; for (let q = 0; q < pause; q++) sink = (sink + q) | 0; } s[1] = sink; process.exit(0); }, 50);
} else {
  const { loadavg } = await import("node:os");
  console.log(new Date().toISOString(), process.version, process.arch, "load", loadavg()[0].toFixed(2), process.env.QUIET_LOCK_HOST);
  const MS = +process.argv[2] || 1000, K = +process.argv[3] || 3, sum = {};
  for (let r = 0; r < K; r++) for (const [lanes, pause] of [[16, 0], [16, 300], [64, 0], [4096, 0]]) for (const build of ["base", "f4", "f256", "base2", "noCheck"]) {
    const { frameChannel } = await import(`./b-${build}.mjs`);
    const stop = new SharedArrayBuffer(8), w = new Worker(new URL(import.meta.url), { workerData: { lanes, count: 2, pause, stop, build } });
    const c = frameChannel(shim(w), 1, { role: "consumer", capacity: lanes, count: 2 });
    const dst = new Float32Array(lanes); let ok = 0, torn = 0, no = 0;
    while (!c.hasNew) await new Promise((r) => setTimeout(r, 2));
    const t = performance.now();
    while (performance.now() - t < MS) for (let k = 0; k < 200; k++) {
      if (!c.readInto(dst)) { no++; continue; }
      ok++; const a = dst[0]; for (let i = 1; i < lanes; i++) if (dst[i] !== a) { torn++; break; }
    }
    const el = performance.now() - t;
    Atomics.store(new Int32Array(stop), 0, 1); await new Promise((r) => w.once("exit", r));
    const key = `${String(lanes).padStart(4)} pause ${String(pause).padStart(3)} ${build}`, z = sum[key] ||= { rate: [], torn: 0, ok: 0, no: 0 };
    z.rate.push(+(ok / el / 1000).toFixed(2)); z.torn += torn; z.ok += ok; z.no += no;
  }
  for (const k in sum) console.log(k.padEnd(24), "Mgood/s", sum[k].rate.join(" "), "good", sum[k].ok, "false", sum[k].no, "TORN", sum[k].torn);
}
