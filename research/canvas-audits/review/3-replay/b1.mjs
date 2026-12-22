// scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
// b1.mjs: programs that take one canvas after the other in one worker. VERIFY_ENGINE=<engine>. Real browsers. Cell: what each call gives; "HUNG" = h.call() timed out after 1500 ms.
import { inBrowsers } from "<suite>/LiteWorker/<private>/audit-w6b/verify/browser.mjs";
await inBrowsers(async (lw, until, sleep) => {
  const out = { sha: [...new Uint8Array(await crypto.subtle.digest("SHA-256", await (await fetch("/new.js")).arrayBuffer()))].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 8) };
  const el = (w = 40) => { const c = document.createElement("canvas"); c.style.width = w + "px"; c.style.height = "20px"; document.body.append(c); return c; };
  // red / blue pixel of an element as the page shows it
  const px = (e) => { const c = document.createElement("canvas"); c.width = e.clientWidth; c.height = 20; const g = c.getContext("2d"); g.drawImage(e, 0, 0, c.width, 20); const d = g.getImageData(5, 5, 1, 1).data; return d[0] + "/" + d[2]; };
  const ask = (h, n) => h.call(n, null, { timeout: 1500 }).catch((e) => /timed out/.test(e.message) ? "HUNG" : e.message);
  // P1: the next canvas as a promise; two layers in one worker
  { const h = lw.defineWorker((ctx) => { const got = [], next = () => new Promise((r) => ctx.onCanvas((c, k) => { k.dispose(); r(c); }));
      const fill = (c, s) => { const g = c.getContext("2d"); g.fillStyle = s; g.fillRect(0, 0, c.width, c.height); got.push(c.width + s); };
      (async () => { const bg = await next(); fill(bg, "#f00"); const fg = await next(); fill(fg, "#00f"); got.push(bg === fg ? "SAME" : "two"); })();
      ctx.on("s", () => got.join(" ")); }).spawn(); const A = el(40), B = el(90); h.adoptCanvas(A, {}).dispose(); h.adoptCanvas(B).dispose(); await sleep(250); out["P1 await next(), two layers"] = (await ask(h, "s")) + " | A " + px(A) + " B " + px(B); h.destroy(); }
  // P2: a control for each canvas, made after an await
  { const h = lw.defineWorker((ctx) => { let n = 0; const draw = async (c, k) => { n++; k.dispose(); const g = c.getContext("2d"); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); await 0; ctx.onCanvas(draw); }; ctx.onCanvas(draw); ctx.on("s", () => n); }).spawn();
    h.adoptCanvas(el(40)).dispose(); await sleep(100); const a = await ask(h, "s"); h.adoptCanvas(el(90)).dispose(); await sleep(100); out["P2 callback re-registers after await"] = "calls " + a + ", then " + (await ask(h, "s")); h.destroy(); }
  // P3: the same with a timer
  { const h = lw.defineWorker((ctx) => { let n = 0; const draw = (c, k) => { n++; k.dispose(); setTimeout(() => ctx.onCanvas(draw), 0); }; ctx.onCanvas(draw); ctx.on("s", () => n); }).spawn();
    h.adoptCanvas(el(40)).dispose(); await sleep(150); const a = await ask(h, "s"); h.adoptCanvas(el(90)).dispose(); await sleep(150); out["P3 callback re-registers in a timer"] = "calls " + a + ", then " + (await ask(h, "s")); h.destroy(); }
  // P4: main names the scene, then sends its canvas; both stay on the page
  { const h = lw.defineWorker((ctx) => { let cur = null, log = []; ctx.on("scene", (s) => { if (cur) cur.dispose(); cur = ctx.onCanvas((c, k) => { log.push(s + c.width); const d = () => { const g = c.getContext("2d"); g.fillStyle = s; g.fillRect(0, 0, c.width, c.height); }; d(); k.onResize(d); }); }); ctx.on("s", () => log.join(" ")); }).spawn();
    const A = el(40), B = el(90); h.post("scene", "#f00"); h.adoptCanvas(A); await sleep(150); const a = px(A); h.post("scene", "#00f"); h.adoptCanvas(B); await sleep(150); out["P4 scene, canvas, scene, canvas"] = "A " + a + ", then A " + px(A) + " B " + px(B) + " | " + (await ask(h, "s")); h.destroy(); }
  return out;
}, { engines: ["new"] });
process.exit(0);
