// claim: Worker.d.ts:623 "The callback receives the delta time in ms."
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until) => {
  const N = 25, first = [], later = [], resumed = []; for (let i = 0; i < N; i++) { const c = document.createElement("canvas"); document.body.append(c); const h = lw.defineWorker((ctx) => { let d = []; let k = null; ctx.onCanvas((c, ctl) => { k = ctl; ctl.frame((dt) => { d.push(dt); }); }); ctx.on("d", () => d.slice()); ctx.on("cycle", () => { k.pause(); d = []; k.resume(); return 1; }); }).spawn(), a = h.adoptCanvas(c); let d = []; const get = async () => { do { await new Promise((r) => setTimeout(r, 5)); d = await h.call("d"); } while (d.length < 4); return d; };
    d = await get(); first.push(d[0]); later.push(...d.slice(1, 4)); await h.call("cycle"); d = await get(); resumed.push(d[0]); h.destroy(); c.remove(); }
  const neg = (x) => x.filter((v) => v < 0).length; return { first: neg(first) + " of " + N, min: Math.min(...first), resumed: neg(resumed) + " of " + N, minResumed: Math.min(...resumed), later: neg(later) + " of " + later.length };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.later.startsWith("0 "), browser + " control: later frames " + r.later); check(r.first.startsWith("0 "), browser + ": first dt below zero in " + r.first + ", lowest " + r.min); check(r.resumed.startsWith("0 "), browser + ": first dt after resume below zero in " + r.resumed + ", lowest " + r.minResumed); } done();
