// claim: Worker.d.ts:166 "Hand a canvas to the worker ... and keep it in sync" (a second element on a live worker)
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw) => {
  const el = (w) => { const c = document.createElement("canvas"); c.style.width = w + "px"; c.style.height = "20px"; document.body.append(c); return c; };
  const h = lw.defineWorker((ctx) => { let n = 0, first = null; const ctl = ctx.onCanvas((c) => { n++; first = c; }); ctx.on("s", () => ({ n, same: ctl.canvas === first, width: ctl.width, firstWidth: first && first.width })); }).spawn();
  const a = h.adoptCanvas(el(40)); await h.call("s"); a.dispose(); let threw = null; try { h.adoptCanvas(el(80)); } catch (e) { threw = e.name; } return { threw, s: await h.call("s") };
});
for (const { browser, engine, r } of R) if (engine === "new") check(r.threw !== null || r.s.n === 2, browser + ": the second canvas was taken without an error, the callback ran " + r.s.n + " time; ctl.canvas is the drawn one: " + r.s.same); done();
