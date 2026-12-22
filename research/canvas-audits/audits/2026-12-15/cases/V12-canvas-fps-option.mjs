// claim: README.md:419 "falls back to a timer where it's absent or when you pass an explicit `{ fps }`"; Worker.d.ts:595 (options of onCanvas)
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until, sleep) => {
  const go = async (where) => { const c = document.createElement("canvas"); document.body.append(c); const h = lw.defineWorker((0, eval)("(ctx) => { let n = 0; ctx.onCanvas((c, k) => { k.frame(() => { n++; }" + (where === "frame" ? ", { fps: 5 }" : "") + "); }" + (where === "onCanvas" ? ", { fps: 5 }" : "") + "); ctx.on('n', () => [n, typeof requestAnimationFrame]); }")).spawn(); h.adoptCanvas(c); await h.call("n"); await sleep(1000); const r = await h.call("n"); h.destroy(); return r; };
  return { none: await go("none"), frame: await go("frame"), onCanvas: await go("onCanvas") };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.frame[0] <= 7, browser + " control: " + r.frame); check(r.onCanvas[0] <= 7, browser + ": onCanvas(cb, { fps: 5 }) ran " + r.onCanvas[0] + " frames in 1 s (frame(fn, { fps: 5 }): " + r.frame[0] + ", no option: " + r.none[0] + ")"); } done();
