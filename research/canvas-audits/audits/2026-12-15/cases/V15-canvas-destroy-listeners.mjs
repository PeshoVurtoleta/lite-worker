// claim: README.md:125 "idempotent full teardown"; Worker.d.ts:193 "terminate, drop all handlers"
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until, sleep) => {
  const go = async (dispose) => { const c = document.createElement("canvas"); document.body.append(c); let m = 0; const r0 = c.getBoundingClientRect.bind(c); c.getBoundingClientRect = () => { m++; return r0(); }; const h = lw.defineWorker((ctx) => { ctx.onCanvas(() => { }); ctx.on("x", () => 1); }).spawn(), a = h.adoptCanvas(c); await h.call("x"); await sleep(50); if (dispose) a.dispose(); h.destroy(); const m0 = m; window.dispatchEvent(new Event("resize")); const win = m - m0; c.style.width = "77px"; await sleep(100); return { windowResize: win, observer: m - m0 - win }; };
  return { destroyOnly: await go(false), disposed: await go(true) };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.disposed.windowResize + r.disposed.observer === 0, browser + " control"); check(r.destroyOnly.windowResize + r.destroyOnly.observer === 0, browser + ": after destroy() the element is still measured: " + JSON.stringify(r.destroyOnly)); } done();
