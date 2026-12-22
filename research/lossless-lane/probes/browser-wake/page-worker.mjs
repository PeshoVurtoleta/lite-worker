import { order } from "./page-order.mjs";
const M = new Map(), tr = { on(t, f) { let s = M.get(t); if (!s) M.set(t, s = new Set()); s.add(f); return () => s.delete(f); }, post: (t, d) => postMessage({ t, d }) };
onmessage = async (e) => { const m = e.data; if (m.order) { postMessage(await order()); return; } if (!m.flat) { for (const f of [...(M.get(m.t) ?? [])]) f(m.d); return; }
  const { mailbox } = await import("./" + m.flat + ".mjs"), p = mailbox(tr, { capacity: 1024, words: 2 }, { role: "producer", mode: "shared" }), v = new Int32Array(2); while (!p.attached) await new Promise((r) => setTimeout(r, 1));
  const end = performance.now() + m.ms; let n = 0, full = 0; while (performance.now() < end) for (let i = 0; i < 64; i++) { v[0] = n; if (p.push(v, 0) === 0) n++; else full++; } postMessage({ done: { n, full } }); };
