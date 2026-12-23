import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import os from "node:os";
const NAMES = ["base", "cache", "armed", "cacheArmed", "batchAll", "batch32", "all32"];
function tp(port) {
  const L = new Map();
  port.on("message", (m) => { if (Array.isArray(m)) for (const f of [...(L.get(m[0]) || [])]) f(m[1]); });
  return { post: (t, d) => port.postMessage([t, d]), on: (t, f) => { if (!L.has(t)) L.set(t, new Set()); L.get(t).add(f); return () => L.get(t).delete(f); } };
}
const tick = () => new Promise((r) => setTimeout(r, 1));
async function consumer() {
  const { name, N, W, CAP, type, work } = workerData, { mailbox } = await import("./v-" + name + ".mjs");
  let want = 0, bad = 0, drains = 0, spin = 0;
  const mb = mailbox(tp(parentPort), { capacity: CAP, words: W, type }, { role: "consumer", mode: "shared", onRecord(v, o) {
    if (v[o] !== want) bad++; want = (want + 1) | 0; for (let i = 0; i < work; i++) spin = (spin * 31 + i) | 0; } });
  while (!mb.attached) await tick();
  while (want < N) if (mb.drain() > 0) drains++;
  parentPort.postMessage({ done: 1, bad, drains, spin });
}
async function once(name, N, W, CAP, type, work) {
  const { mailbox } = await import("./v-" + name + ".mjs");
  const wk = new Worker(new URL(import.meta.url), { workerData: { name, N, W, CAP, type, work } });
  const end = new Promise((r, j) => { wk.on("message", (m) => { if (m && m.done) r(m); }); wk.on("error", j); });
  const mb = mailbox(tp(wk), { capacity: CAP, words: W, type }, { role: "producer", mode: "shared" });
  while (!mb.attached) await tick();
  await new Promise((r) => setTimeout(r, 5));
  const src = type === "f64" ? new Float64Array(W) : new Int32Array(W); let full = 0;
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < N; i++) { src[0] = i; while (mb.push(src, 0) !== 0) full++; }
  const tp1 = process.hrtime.bigint(), m = await end, t1 = process.hrtime.bigint();
  mb.dispose(); await wk.terminate();
  if (m.bad) throw new Error(name + " oracle: " + m.bad + " bad");
  return { ns: Number(t1 - t0) / N, full: full / N, drain: N / m.drains };
}
if (!isMainThread) await consumer();
else {
  const med = (a) => a.slice().sort((x, y) => x - y)[a.length >> 1], K = 9, N = 2000000;
  console.log("node", process.version, os.cpus()[0].model, "load", os.loadavg().map((x) => x.toFixed(2)).join(" "), new Date().toISOString(), "K", K, "N", N);
  for (const [W, CAP, work] of [[4, 1024, 0], [4, 1024, 20], [16, 1024, 0], [4, 64, 0]]) {
    const R = {}; for (const n of NAMES) R[n] = [];
    for (const n of NAMES) await once(n, 200000, W, CAP, "i32", work);
    for (let k = 0; k < K; k++) for (let j = 0; j < NAMES.length; j++) { const n = NAMES[(j + k) % NAMES.length]; R[n].push(await once(n, N, W, CAP, "i32", work)); }
    console.log("W", W, "CAP", CAP, "consumer work", work);
    for (const n of NAMES) console.log("  " + n.padEnd(11), "ns/rec med", med(R[n].map((r) => r.ns)).toFixed(1), "min", Math.min(...R[n].map((r) => r.ns)).toFixed(1), "max", Math.max(...R[n].map((r) => r.ns)).toFixed(1),
      "| vs base med ratio", med(R[n].map((r, k) => r.ns / R.base[k].ns)).toFixed(2), "| FULL/rec", med(R[n].map((r) => r.full)).toFixed(2), "| rec/drain", med(R[n].map((r) => r.drain)).toFixed(1));
  }
  console.log("load end", os.loadavg().map((x) => x.toFixed(2)).join(" "));
}
