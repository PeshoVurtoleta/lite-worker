// claim: Worker.d.ts:87-88 "Receive a canvas adopted from the main thread ... The callback runs once" (onCanvas() after one await)
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw) => {
  const go = async (late) => { const c = document.createElement("canvas"); document.body.append(c); const h = lw.defineWorker(late ? async (ctx) => { let n = 0; ctx.on("n", () => n); await new Promise((r) => ctx.on("ready", r)); ctx.onCanvas(() => { n++; }); } : (ctx) => { let n = 0; ctx.on("n", () => n); ctx.onCanvas(() => { n++; }); }).spawn(); h.adoptCanvas(c); h.post("ready"); await h.call("n"); return h.call("n"); };
  return { late: await go(true), control: await go(false) };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.control === 1, browser + " control"); check(r.late === 1, browser + ": onCanvas() called after one await: callback ran " + r.late + " times, no error"); } done();
