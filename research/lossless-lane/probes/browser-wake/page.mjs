// The page's test: the order of a self-notify on this thread and in a worker, then the watched lane under a producer that never pauses, then the rate of each task source.
import { order } from "./page-order.mjs";
const out = document.getElementById("out"), say = (s) => { out.textContent += s + "\n"; }, sleep = (ms) => new Promise((r) => setTimeout(r, ms));
say(navigator.userAgent); say("crossOriginIsolated " + crossOriginIsolated + ", waitAsync " + typeof Atomics.waitAsync);
const ask = (d, stop) => new Promise((res, rej) => { const w = new Worker(new URL("./page-worker.mjs", import.meta.url), { type: "module" }); w.onerror = (e) => rej(new Error("worker: " + e.message)); w.onmessage = (e) => { w.terminate(); res(e.data); }; w.postMessage(d); });
async function flat(name) { const { mailbox } = await import("./" + name + ".mjs"), w = new Worker(new URL("./page-worker.mjs", import.meta.url), { type: "module" }), M = new Map(); let done = null, got = 0, bad = 0, runs = 0, gap = 0, frames = 0, fgap = 0, last = 0, flast = 0;
  w.onerror = (e) => { say("worker error: " + e.message); done = { n: got, full: -1 }; }; w.onmessage = (e) => { const m = e.data; if (m.done) { done = m.done; return; } for (const f of [...(M.get(m.t) ?? [])]) f(m.d); };
  const tr = { on(t, f) { let s = M.get(t); if (!s) M.set(t, s = new Set()); s.add(f); return () => s.delete(f); }, post: (t, d) => w.postMessage({ t, d }) }; w.postMessage({ flat: name, ms: 600 });
  await sleep(0); const c = mailbox(tr, { capacity: 1024, words: 2 }, { role: "consumer", mode: "shared", onRecord(v, o) { if (v[o] !== got) bad++; got++; } }); const ok = c.watch();
  const busy = () => got > 0 && done === null, iv = setInterval(() => { const t = performance.now(); if (busy()) { runs++; if (last) gap = Math.max(gap, t - last); } last = t; }, 1); let on = true; const fr = () => { const t = performance.now(); if (busy()) { frames++; if (flast) fgap = Math.max(fgap, t - flast); } flast = t; if (on) requestAnimationFrame(fr); }; requestAnimationFrame(fr);
  const t0 = performance.now(); while ((done === null || got < done.n) && performance.now() - t0 < 5000) await sleep(5); clearInterval(iv); on = false; c.dispose(); w.terminate(); const n = done === null ? -1 : done.n;
  say(name.padEnd(6) + " watch " + ok + " timer runs " + runs + ", longest gap " + gap.toFixed(1) + " ms | frames " + frames + ", longest " + fgap.toFixed(1) + " ms | accepted " + n + ", delivered " + got + ", lost " + (n - got) + ", out of order " + bad); }
const rate = (post) => new Promise((res) => { const t0 = performance.now(); let n = 0; const f = () => { n++; if (performance.now() - t0 < 300) post(f); else res((n / 0.3) | 0); }; post(f); });
try {
  say("\n1. self-notify, 20 times each"); say("page:   " + await order()); say("worker: " + await ask({ order: 1 }));
  say("\n2. producer that never pauses, 600 ms (b-ref = today's plan, c = candidate)"); for (let k = 0; k < 3; k++) for (const b of ["b-ref", "c"]) await flat(b);
  say("\n3. tasks per second"); say("a new MessageChannel each time " + await rate((f) => { const ch = new MessageChannel(); ch.port1.onmessage = () => { ch.port1.close(); f(); }; ch.port2.postMessage(0); })); say("setTimeout(f, 0), nested        " + await rate((f) => setTimeout(f, 0)));
} catch (e) { say("ERROR " + (e && e.stack || e)); }
say("\ndone");
