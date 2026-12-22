// scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
// b2.mjs (lane E4, main): planner's P5 and P6, by reading until this runs. VERIFY_ENGINE=<engine>. Real browsers, "new" engine only.
// P5: a callback that disposes and calls onCanvas() again synchronously (capped at 50 calls); early (made before the canvas) and late (made after an await, canvas free).
// P6: a control made while another holds the canvas; main pauses the old adoption; then a second canvas: frames of the waiting control in 300 ms.
import { inBrowsers } from "<suite>/LiteWorker/<private>/audit-w6b/verify/browser.mjs";
await inBrowsers(async (lw, until, sleep) => {
  const out = { sha: [...new Uint8Array(await crypto.subtle.digest("SHA-256", await (await fetch("/new.js")).arrayBuffer()))].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 8) };
  const el = (w = 40) => { const c = document.createElement("canvas"); c.style.width = w + "px"; c.style.height = "20px"; document.body.append(c); return c; };
  const ask = (h, n) => h.call(n, null, { timeout: 1500 }).catch((e) => /timed out/.test(e.message) ? "HUNG" : e.message);
  { const h = lw.defineWorker((ctx) => { let n = 0; const draw = (c, k) => { n++; k.dispose(); if (n < 50) ctx.onCanvas(draw); }; ctx.onCanvas(draw); ctx.on("s", () => n); }).spawn();
    h.adoptCanvas(el(40)); await sleep(150); const a = await ask(h, "s"); h.adoptCanvas(el(90)); await sleep(150); out["P5 early, sync re-register (cap 50)"] = "calls " + a + ", then " + (await ask(h, "s")); h.destroy(); }
  { const h = lw.defineWorker((ctx) => { let n = 0; const draw = (c, k) => { n++; k.dispose(); if (n < 50) ctx.onCanvas(draw); }; ctx.on("go", () => { ctx.onCanvas(draw); }); ctx.on("s", () => n); }).spawn();
    h.adoptCanvas(el(40)); await sleep(100); h.post("go"); await sleep(150); const a = await ask(h, "s"); h.adoptCanvas(el(90)); await sleep(150); out["P5 late on a free canvas, sync re-register (cap 50)"] = "calls " + a + ", then " + (await ask(h, "s")); h.destroy(); }
  { const h = lw.defineWorker((ctx) => { let n = 0, got = 0; ctx.onCanvas(() => {}); ctx.on("go", () => { ctx.onCanvas((c, k) => { got++; k.frame(() => { n++; }); }); }); ctx.on("s", () => got + " cb, " + n + " frames"); }).spawn();
    const a = h.adoptCanvas(el(40)); await sleep(100); h.post("go"); await sleep(100); a.pause(); await sleep(100); const x = await ask(h, "s"); h.adoptCanvas(el(90)); await sleep(300); out["P6 waiting control, old adoption paused, second canvas"] = "before " + x + "; after " + (await ask(h, "s")); h.destroy(); }
  return out;
}, { engines: ["new"] });
process.exit(0);
