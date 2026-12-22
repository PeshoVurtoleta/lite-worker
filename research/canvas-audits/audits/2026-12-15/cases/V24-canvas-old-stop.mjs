// claim: Worker.d.ts:623-624 "Returns a stop function."
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until, sleep) => {
  const c = document.createElement("canvas"); document.body.append(c); const h = lw.defineWorker((ctx) => { let a = 0, b = 0, k = null, s1 = null; ctx.onCanvas((c, ctl) => { k = ctl; s1 = k.frame(() => { a++; }); }); ctx.on("swap", () => { k.frame(() => { b++; }); return 1; }); ctx.on("stop1", () => { s1(); return 1; }); ctx.on("s", () => [a, b]); }).spawn(); h.adoptCanvas(c);
  const run = async () => { const x = await h.call("s"); await sleep(250); const y = await h.call("s"); return [y[0] - x[0], y[1] - x[1]]; }; await sleep(100); await h.call("swap"); const before = await run(); await h.call("stop1"); const after = await run(); h.destroy(); return { before, after };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.before[1] > 0, browser + " control"); check(r.after[1] > 0, browser + ": the first loop's stop function ended the second loop (frames before " + r.before[1] + ", after " + r.after[1] + ")"); } done();
