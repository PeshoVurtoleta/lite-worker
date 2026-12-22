import { lw, check, done, until } from "../../kit.mjs"; import { note } from "../vlib.mjs";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
for (const same of [true, false]) {
  const h = lw.defineWorker((ctx) => { const P = []; ctx.on("mk", ({ k, cap }) => { P[k] = ctx.frameChannel(1, { role: "producer", capacity: cap }); setInterval(() => P[k].produce((s) => s.fill(k)), 2); }); }).spawn();
  const c1 = h.frameChannel(1, { role: "consumer", capacity: 4 }); h.post("mk", { k: 1, cap: 4 });
  await until(() => { const f = c1.read(); return !!f && f[0] === 1; }, 3000);
  const cap = same ? 4 : 8; h.post("mk", { k: 2, cap }); const c2 = h.frameChannel(1, { role: "consumer", capacity: cap }); await sleep(200);
  const seen = new Set(); for (let i = 0; i < 50; i++) { const f = c1.read(); if (f) seen.add(f[0]); await sleep(2); }
  const g = c2.read(); note({ same, mode: c1.mode, c1: [...seen], c2: g && g[0] });
  check(seen.size === 1 && seen.has(1), (same ? "same size" : "other size") + ": channel 1's consumer reads producer " + [...seen]); if (!same) check(g && g[0] === 2, "c2 reads " + (g && g[0])); h.destroy();
}
done();
