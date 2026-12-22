// claim: Worker.d.ts:615-618 "Register a resize listener, fired after ... Returns an off function."
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until, sleep) => {
  const c = document.createElement("canvas"); document.body.append(c); const h = lw.defineWorker((ctx) => { const r = [], v = []; ctx.onCanvas((c, k) => { const a = k.onResize(() => { r.push("A"); a(); }); k.onResize(() => r.push("B")); const x = k.onVisibility(() => { v.push("A"); x(); }); k.onVisibility(() => v.push("B")); }); ctx.on("s", () => { const o = [r.join(""), v.join("")]; return o; }); }).spawn(), a = h.adoptCanvas(c);
  await sleep(100); const s = await h.call("s"); a.resize(); a.pause(); const t = await h.call("s"); h.destroy(); return { atAdoption: s, then: t };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.atAdoption[0][1] === "B" || r.atAdoption[0] === "", browser + ": first resize reached " + r.atAdoption[0][0] + " only (log " + r.then[0] + ")"); check(r.atAdoption[1][1] === "B", browser + ": first visibility message reached " + r.atAdoption[1] + " (log " + r.then[1] + ")"); } done();
