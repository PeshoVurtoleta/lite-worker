// scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
// Real browsers, VERIFY_ENGINE=<engine>: a second control beside one that draws in its callback and in onResize.
import { inBrowsers } from "<suite>/LiteWorker/<private>/audit-w6b/verify/browser.mjs";
await inBrowsers(async (lw, until, sleep) => {
  const out = { sha: [...new Uint8Array(await crypto.subtle.digest("SHA-256", await (await fetch("/new.js")).arrayBuffer()))].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 8) };
  const el = (w = 40) => { const c = document.createElement("canvas"); c.style.width = w + "px"; c.style.height = "20px"; document.body.append(c); return c; };
  const body = (half, early2) => `(ctx) => { let c0;
    const draw = () => { if (${half}) c0.width = 20; const g = c0.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); };
    ctx.onCanvas((c, k) => { c0 = c; draw(); k.onResize(draw); });
    if (${early2}) ctx.onCanvas((c, k) => { k.onResize(() => c.getContext("2d").scale(2, 2)); });
    ctx.on("late", () => { ctx.onCanvas(() => {}).onVisibility(() => {}); });
    ctx.on("s", () => { const g = c0.getContext("2d"); return [c0.width, g.getImageData(5, 5, 1, 1).data[0], g.fillStyle, g.getTransform().a].join(" "); }); }`;
  const go = async (half, early2, second) => { const h = lw.defineWorker((0, eval)(body(half, early2))).spawn(), e = el(40), r = [];
    h.adoptCanvas(e); await sleep(150); r.push(await h.call("s")); if (!early2) { await h.call("late"); await sleep(50); r.push(await h.call("s")); }
    e.style.width = "60px"; await sleep(150); r.push(await h.call("s"));
    if (second) { h.adoptCanvas(el(90)); await sleep(150); r.push(await h.call("s")); } h.destroy(); return r; };
  out["late second: start, late, resize"] = await go(false, false, false);
  out["two early: start, resize"] = await go(false, true, false);
  out["own size: start, late, resize"] = await go(true, false, false);
  out["late second, then a second canvas"] = (await go(false, false, true)).slice(-1);
  return out;
}, { engines: ["new"] });
process.exit(0);
