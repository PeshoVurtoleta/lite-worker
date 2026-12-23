// W1 protocol (scripted + real threads) and W2 behaviour (starvation, process exit). Argument: variant list or "starve" / "exit".
import { Worker, isMainThread, workerData, parentPort, MessageChannel } from "node:worker_threads";
import "./gen-watch.mjs";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const portTr = (port, seen) => { const subs = new Map(); port.on("message", (m) => { if (seen && m.d.sab) seen(m.d.sab); for (const f of [...(subs.get(m.t) ?? [])]) f(m.d); }); return { post(t, d) { port.postMessage({ t, d }); }, on(t, f) { let s = subs.get(t); if (!s) subs.set(t, s = new Set()); s.add(f); return () => s.delete(f); } }; };
const wire = () => { const A = new Map(), B = new Map(); const mk = (me, peer) => ({ post(t, d) { const s = peer.get(t); if (s) for (const f of [...s]) f(d); }, on(t, f) { let s = me.get(t); if (!s) me.set(t, s = new Set()); s.add(f); return () => s.delete(f); } }); return [mk(A, B), mk(B, A)]; };
const CAP = 64, lay = { capacity: CAP, words: 2 };
if (!isMainThread) {
  const o = workerData, { mailbox } = await import(`./builds/watch-${o.v}.mjs`), src = new Int32Array(2), tick = () => new Promise((r) => setImmediate(r));
  if (o.job === "retire") {                               // push k records and dispose as soon as the consumer is armed
    for (let i = 0; i < o.N; i++) { const h = new Int32Array(o.sabs[i], 0, 96); while (Atomics.load(h, 72) === 0 && Atomics.load(h, 80) === 0);
      for (let z = i % 40; z > 0; z--) Atomics.load(h, 80);
      const k = i % 3; for (let j = 0; j < k; j++) Atomics.store(h, 32, Atomics.load(h, 32) + 1);
      if (Atomics.load(h, 72) !== 0 && k) Atomics.notify(h, 32, 1);
      Atomics.store(h, 65, 1); if (o.v !== "noNotify") Atomics.notify(h, 32, 1); Atomics.store(h, 81, 1); }
    parentPort.postMessage("done"); await sleep(1000); process.exit(0);
  }
  const p = mailbox(portTr(o.port), lay, { role: "producer" }); let x = 7; const ctl = new Int32Array(o.ctl);
  if (!o.early) while (!p.attached) await tick();
  const t0 = performance.now();
  for (let i = 1; i <= o.N; i++) { src[0] = i; src[1] = ~i; let r, n = 0; while ((r = p.push(src, 0)) !== 0) { if (r !== 1 || ctl[0]) { o.port.close(); parentPort.postMessage({ sent: i - 1, code: r }); process.exit(0); } if (!p.attached || (++n & 4095) === 0) await tick(); }
    if (o.early && i % 5 === 0) await tick();
    if (!o.flat) { x = Math.imul(x, 1103515245) + 12345 | 0; if ((x >>> 16 & 63) === 0) { const e = performance.now() + (x >>> 24) / 2000; while (performance.now() < e); } } }
  parentPort.postMessage({ sent: o.N, ms: performance.now() - t0 }); if (o.end === "dispose") p.dispose(); await sleep(300); process.exit(0);
}
const start = async (v, N, opt = {}) => { const { mailbox } = await import(`./builds/watch-${v}.mjs`), { port1, port2 } = new MessageChannel(), ctl = new SharedArrayBuffer(4); let sab = null, want = 1, bad = 0;
  const tr = portTr(port1, (s) => { sab = s; }), w = new Worker(new URL(import.meta.url), { workerData: { v, N, port: port2, ctl, ...opt }, transferList: [port2] }); let msg = null; w.on("message", (m) => { msg = m; });
  const c = mailbox(tr, lay, { role: "consumer", onRecord(a, o) { if (a[o] !== want || a[o + 1] !== ~want) bad++; want++; opt.onRec?.(want - 1, c, tr); } });
  return { c, w, tr, ctl: new Int32Array(ctl), port: port1, get got() { return want - 1; }, get bad() { return bad; }, get sab() { return sab; }, get msg() { return msg; } }; };
let fails = 0; const ck = (v, n, ok, info) => { if (!ok) fails++; console.log(ok ? "ok  " : "FAIL", v.padEnd(8), n + ":", info); };
const stranded = (h) => Atomics.notify(h, 32, Infinity);
async function scripted(v) {
  const { mailbox } = await import(`./builds/watch-${v}.mjs`);
  const lane = (onRecord) => { const [a, b] = wire(); let sab; const pt = { ...a, post(t, d) { if (d.sab) sab = d.sab; a.post(t, d); } }; const c = mailbox(b, lay, { role: "consumer", mode: "shared", onRecord }), p = mailbox(pt, lay, { role: "producer", mode: "shared" }); return { c, p, b, h: new Int32Array(sab, 0, 96) }; };
  const s = new Int32Array(2), out = {}; const T = async (n, f) => { globalThis.__hook = null; out[n] = await f(); globalThis.__hook = null; };
  const hk = (at, f) => { let n = 0; globalThis.__hook = (w) => { if (w === at && n++ === 0) f(); }; };   // hook() is read at construction
  await T("retire before waitAsync", async () => { let l; hk("beforeWait", () => l.p.dispose()); l = lane(() => {}); l.c.watch(); await sleep(5); return [l.c.watching, stranded(l.h)].join(); });
  await T("push + retire before waitAsync", async () => { let l, g = 0; hk("beforeWait", () => { l.p.push(s, 0); l.p.dispose(); }); l = lane(() => { g++; }); l.c.watch(); await sleep(5); return [l.c.watching, stranded(l.h), g].join(); });
  await T("push around waitAsync", async () => { let l, g = 0; hk(v === "armLate" ? "afterWait" : "beforeWait", () => l.p.push(s, 0)); l = lane(() => { g++; }); l.c.watch(); await sleep(5); const r = g; l.c.dispose(); return r; });
  await T("unwatch + watch in one tick", async () => { const l = lane(() => {}); l.c.watch(); l.c.unwatch(); l.c.watch(); await sleep(5); const a0 = globalThis.__arms, n = stranded(l.h); await sleep(5); l.c.dispose(); return n; });
  await T("dispose while armed", async () => { const l = lane(() => {}); l.c.watch(); l.c.dispose(); await sleep(5); return stranded(l.h); });
  await T("unwatch, push, drain by hand", async () => { let g = 0; const l = lane(() => { g++; }); l.c.watch(); l.c.unwatch(); l.p.push(s, 0); await sleep(5); const a = g; l.c.drain(); return [a, g, stranded(l.h)].join(); });
  await T("drain by hand while armed", async () => { let g = 0; const l = lane(() => { g++; }); l.c.watch(); l.p.push(s, 0); l.c.drain(); const a = g; await sleep(5); l.p.push(s, 0); await sleep(5); const r = [a, g, l.c.watching].join(); l.c.dispose(); return r; });
  await T("onRecord throws", async () => { let g = 0, un = 0; const f = (e) => { un++; }; process.on("unhandledRejection", f); const l = lane(() => { if (g++ === 0) throw new Error("boom"); }); l.c.watch(); l.p.push(s, 0); await sleep(5); const a = [l.c.watching, un, stranded(l.h)]; a.push(l.c.drain()); await sleep(5); process.off("unhandledRejection", f); return a.join(); });
  await T("watch() inside onRecord", async () => { let g = 0; const l = lane(() => { g++; l.c.watch(); }); l.p.push(s, 0); l.c.drain(); await sleep(5); l.p.push(s, 0); await sleep(5); const r = [g, l.c.watching].join(); l.c.dispose(); return r; });
  await T("terminate() while armed, 3 published", async () => { let g = 0; const l = lane(() => { g++; }); l.c.watch(); for (let i = 0; i < 3; i++) l.p.push(s, 0); l.b.__lwMb.consumer.forEach((f) => f()); const at = g; await sleep(5); return [at, g, l.c.watching, stranded(l.h)].join(); });
  await T("transfer mode, watched", async () => { const [a, b] = wire(); let g = 0; const c = mailbox(b, lay, { role: "consumer", mode: "transfer", onRecord() { g++; } }), p = mailbox(a, lay, { role: "producer", mode: "transfer" }); const r = c.watch(); for (let i = 0; i < 200; i++) { if (p.push(s, 0) !== 0) g += 1000; if (i % 8 === 7) await null, await null; } await sleep(1); return [r, g].join(); });
  await T("terminate() on a watched transfer lane", async () => { const [a, b] = wire(); let g = 0; const c = mailbox(b, lay, { role: "consumer", mode: "transfer", onRecord() { g++; } }), p = mailbox(a, lay, { role: "producer", mode: "transfer" }); c.watch(); p.push(s, 0); b.__lwMb.consumer.forEach((f) => f()); const at = [g, c.watching]; await sleep(3); return [...at, g, c.watching].join(); });
  await T("dispose with 3 fallback records in flight", async () => { const [a, b] = wire(), q = []; let g = 0, sab; const pt = { ...a, post(t, d) { if (d.sab) sab = d.sab; if (t === "lw:mb:rec") q.push(d); else a.post(t, d); } }, bt = { ...b, post(t, d) { if (t === "lw:mb:ack" && d.attached && !hold.length) { hold.push(d); b.post(t, { ...d, attached: false }); return; } b.post(t, d); } }, hold = []; const c = mailbox(bt, lay, { role: "consumer", mode: "shared", onRecord() { g++; } }), p = mailbox(pt, lay, { role: "producer", mode: "shared" }); c.watch(); await sleep(2); for (let i = 0; i < 3; i++) if (p.push(s, 0) !== 0) g += 100; p.dispose(); await sleep(3); const at = [g, c.watching]; for (const d of q) { a.post("lw:mb:rec", d); await sleep(1); } await sleep(3); return [...at, g, c.watching].join(); });
  await T("no waitAsync: watch() false, drain() works", async () => { const k = Atomics.waitAsync; Atomics.waitAsync = undefined; let g = 0; const l = lane(() => { g++; }); const r = l.c.watch(); l.p.push(s, 0); await sleep(3); const a = g; l.c.drain(); Atomics.waitAsync = k; return [r, l.c.watching, a, g, l.h[72]].join(); });
  return out;
}
const WANT = { "retire before waitAsync": "false,0", "push + retire before waitAsync": "false,0,1", "push around waitAsync": 1, "unwatch + watch in one tick": 1, "dispose while armed": 0, "unwatch, push, drain by hand": "0,1,0", "drain by hand while armed": "1,2,true", "onRecord throws": "false,1,0,1", "watch() inside onRecord": "2,true", "terminate() while armed, 3 published": "0,3,false,0", "transfer mode, watched": "true,200", "no waitAsync: watch() false, drain() works": "false,false,0,1,0", "terminate() on a watched transfer lane": "0,true,1,false", "dispose with 3 fallback records in flight": "0,true,3,false" };
const arg = process.argv[2];
if (arg === "correct") {
  for (const v of ["new", "timer", "docOrder", "noNotify", "armLate", "noCount", "syncRec", "stopEarly"]) { const o = await scripted(v); for (const k in WANT) { const ok = o[k] === WANT[k]; if (v === "new") ck(v, k, ok, `${o[k]} (want ${WANT[k]})`); else if (!ok) console.log("differs", v.padEnd(8), k + ":", o[k], `(want ${WANT[k]})`); } }
  for (const early of [false, true]) for (const end of ["dispose", "none"]) { const N = early ? 20000 : 200000, a0 = globalThis.__arms | 0, r = await start("new", N, { early, end }); r.c.watch(); const t = performance.now(); while (r.got < N && performance.now() - t < 30000) await sleep(5); await sleep(20);
    const h = new Int32Array(r.sab, 0, 96); ck("new", `threads, ${early ? "from the first push (fallback -> SAB)" : "attached"}, end ${end}`, r.got === N && r.bad === 0 && r.c.watching === (end === "none"), `got ${r.got}/${N} bad ${r.bad} watching ${r.c.watching} waits ${(globalThis.__arms | 0) - a0}`); r.c.dispose(); await r.w.terminate(); r.port.close(); }
  // terminate() while a producer runs: the sealed rest arrives in one last wake and is a prefix
  { let miss = 0, left = 0, rest = 0; for (let i = 0; i < 40; i++) { const r = await start("new", 1e9, { flat: true }); while (!r.c.attached) await sleep(0); r.c.watch(); await sleep(i % 7); const snap = () => new Int32Array(r.sab, 0, 96); r.tr.__lwMb.consumer.forEach((f) => f()); const g0 = r.got, tail = Atomics.load(snap(), 32); await r.w.terminate(); await sleep(3); rest += r.got - g0; if (r.bad || r.got > tail) miss++; if (r.c.watching || stranded(snap())) left++; r.c.dispose(); r.port.close(); } ck("new", "terminate() under load x40", miss === 0 && left === 0, `not a prefix ${miss}, still watching or stranded ${left}, records delivered by the last wake ${rest}`); }
  // retire aimed at the arming window
  for (const v of ["new", "docOrder", "noNotify"]) { const N = 4000, { mailbox } = await import(`./builds/watch-${v}.mjs`), L = []; for (let i = 0; i < N; i++) { const [a, b] = wire(); let sab, g = 0; const l = {}; const c = mailbox(b, lay, { role: "consumer", mode: "shared", onRecord() { l.g++; } }), p = mailbox({ ...a, post(t, d) { if (d.sab) sab = d.sab; a.post(t, d); } }, lay, { role: "producer", mode: "shared" }); l.g = 0; l.c = c; l.p = p; l.sab = sab; l.h = new Int32Array(sab, 0, 96); L.push(l); }
    const w = new Worker(new URL(import.meta.url), { workerData: { v, job: "retire", N, sabs: L.map((l) => l.sab) } }); await new Promise((r) => w.on("online", r));
    for (const l of L) { l.c.watch(); Atomics.store(l.h, 80, 1); while (Atomics.load(l.h, 81) === 0); } await sleep(100);
    let str = 0, lost = 0; for (const l of L) { if (l.g !== l.h[32]) lost++; if (l.c.watching || stranded(l.h)) str++; } const good = str === 0 && lost === 0; ck(v, `retire in the arming window x${N}` + (v === "new" ? "" : " (control, must fail)"), v === "new" ? good : !good, `still asleep ${str}, lanes with undelivered records ${lost}`); await w.terminate(); }
  console.log("W1 fails", fails);
} else if (arg === "starve") {
  for (const v of ["new", "timer", "syncLoop"]) { const r = await start(v, 1e9, { flat: true }); while (!r.c.attached) await sleep(0); let last = performance.now(), gap = 0, n = 0, imm = 0, go = true; const t0 = last; const iv = setInterval(() => { const x = performance.now(); gap = Math.max(gap, x - last); last = x; n++; }, 1); (function f() { imm++; if (go) setImmediate(f); })();
    r.w.unref(); const hard = setTimeout(() => {}, 0); if (v === "syncLoop") { const k = new Worker(`setTimeout(()=>{Atomics.store(new Int32Array(require('worker_threads').workerData),0,1)},1000)`, { eval: true, workerData: r.ctl.buffer }); await sleep(50); last = performance.now(); gap = 0; }
    r.c.watch(); await sleep(1000); go = false; gap = Math.max(gap, performance.now() - last); clearInterval(iv); console.log(v.padEnd(8), `flat-out producer, ~1 s: records ${r.got} bad ${r.bad}, 1 ms timer ran ${n} times, longest gap ${gap.toFixed(1)} ms, setImmediate turns ${imm}`); r.c.dispose(); Atomics.store(r.ctl, 0, 1); await r.w.terminate(); r.port.close(); }
} else if (arg === "exit") {
  const { mailbox } = await import("./builds/watch-new.mjs"), [a, b] = wire(); const c = mailbox(b, lay, { role: "consumer", mode: "shared", onRecord() {} }); mailbox(a, lay, { role: "producer", mode: "shared" }); console.log("watching", c.watch()); const t = performance.now(); process.on("exit", () => console.log("process left on its own after", (performance.now() - t).toFixed(0), "ms with the consumer still watching:", c.watching));
}
