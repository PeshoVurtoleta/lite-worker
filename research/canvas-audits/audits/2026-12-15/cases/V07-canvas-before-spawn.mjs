// claim: README.md:401 "`adoptCanvas` does the transfer and both of those" (adoptCanvas() before spawn())
import { check, done, inBrowsers } from "../browser.mjs";
const R = await inBrowsers(async (lw, until) => {
  const el = () => { const c = document.createElement("canvas"); document.body.append(c); return c; }, mk = () => lw.defineWorker((ctx) => { let n = 0; ctx.onCanvas(() => { n++; }); ctx.on("n", () => n); });
  const a = el(), h = mk(); let threw = null; try { h.adoptCanvas(a); } catch (e) { threw = e.name; } h.spawn(); const n = await h.call("n"); let again = null; try { h.adoptCanvas(a); } catch (e) { again = e.name; }
  const g = mk().spawn(); g.adoptCanvas(el()); return { threw, n, again, control: await g.call("n") };
});
for (const { browser, engine, r } of R) if (engine === "new") { check(r.control === 1, browser + " control"); check(r.threw !== null || r.n === 1, browser + ": no throw, the callback ran " + r.n + " times after spawn(), adopting the element again: " + r.again); } done();
