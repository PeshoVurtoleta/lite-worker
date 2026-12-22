// scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
// VERIFY_ENGINE=<engine>: one or two canvas controls on one canvas, real browsers. Cell = width / red pixel / transform a of the canvas in use.
// scale(2,2) is relative on purpose: 2 = the context was reset before the last draw, 4+ = it was not. Steps: start, late, equal (ctl.resize()), 60 (css), 2nd (a second canvas, 90).
import { inBrowsers } from "<suite>/LiteWorker/<private>/audit-w6b/verify/browser.mjs";
await inBrowsers(async (lw, until, sleep) => {
  const out = { sha: [...new Uint8Array(await crypto.subtle.digest("SHA-256", await (await fetch("/new.js")).arrayBuffer()))].map((b) => b.toString(16).padStart(2, "0")).join("").slice(0, 8) };
  const el = (w = 40) => { const c = document.createElement("canvas"); c.style.width = w + "px"; c.style.height = "20px"; document.body.append(c); return c; };
  // kinds: draw (callback + onResize), own (the same, sets its own width 20), once (draws in the callback, disposes), ownonce, look (no drawing), cb (draws in the callback only, stays alive), raw (a user lw:canvas handler that draws, no control), hand (draws, makes look in its callback, disposes)
  const body = (early, late) => `(ctx) => { let cv;
    const mk = { draw: (c, k) => { const d = () => { const g = c.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); }; cv = c; d(); k.onResize(d); },
      own: (c, k) => { const d = () => { c.width = 20; const g = c.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); }; cv = c; d(); k.onResize(d); },
      once: (c, k) => { cv = c; const g = c.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); k.dispose(); },
      ownonce: (c, k) => { cv = c; c.width = 20; const g = c.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); k.dispose(); },
      cb: (c) => { cv = c; const g = c.getContext("2d"); g.scale(2, 2); g.fillStyle = "#f00"; g.fillRect(0, 0, 8, 8); },
      hand: (c, k) => { mk.cb(c); ctx.onCanvas(mk.look); k.dispose(); },
      look: (c, k) => { cv = cv || c; k.onResize(() => {}); k.onVisibility(() => {}); } };
    for (const n of ${JSON.stringify(early)}) if (n === "raw") ctx.on("lw:canvas", (d) => mk.cb(d.canvas)); else ctx.onCanvas(mk[n]);
    ctx.on("late", () => { for (const n of ${JSON.stringify(late)}) ctx.onCanvas(mk[n]); });
    ctx.on("s", () => { if (!cv) return "none"; const g = cv.getContext("2d"); return [cv.width, g.getImageData(5, 5, 1, 1).data[0], g.getTransform().a].join("/"); }); }`;
  const go = async (early, late) => { const h = lw.defineWorker((0, eval)(body(early, late))).spawn(), e = el(40), r = [];
    const st = async (n) => { await sleep(90); r.push(n + " " + await h.call("s")); };
    let a = h.adoptCanvas(e); await st("start"); if (late.length) { await h.call("late"); await st("late"); }
    a.resize(); await st("equal"); e.style.width = "60px"; await st("60"); h.adoptCanvas(el(90)); await st("2nd"); h.destroy(); return r.join(" | "); };
  // the size changes after control 1 is gone, then the late one comes
  const gone = async (kind, lateKind, second) => { const h = lw.defineWorker((0, eval)(body([kind], [lateKind]))).spawn(), e = el(40); h.adoptCanvas(e); await sleep(90); if (second) h.adoptCanvas(el(40)); else e.style.width = "60px"; await sleep(90); await h.call("late"); await sleep(60); const s = await h.call("s"); h.destroy(); return s; };
  const rows = [[["draw"], []], [[], ["draw"]], [["draw"], ["look"]], [["draw"], ["draw"]], [["own"], ["look"]], [["once"], ["look"]], [["once"], ["draw"]], [["ownonce"], ["look"]],
    [["draw", "look"], []], [["look", "draw"], []], [["draw", "draw"], []], [[], ["draw", "look"]], [[], ["look", "draw"]], [["look"], ["draw"]], [["draw", "look"], ["look"]],
    [["cb"], []], [[], ["cb"]], [["raw"], ["look"]], [["hand"], []]];
  for (const [e, l] of rows) out["early " + (e.join("+") || "-") + ", late " + (l.join("+") || "-")] = await go(e, l);
  out["once, 60, late look"] = await gone("once", "look"); out["once, 60, late draw"] = await gone("once", "draw"); out["once, second canvas 40, late draw"] = await gone("once", "draw", true);
  return out;
}, { engines: ["new"] });
process.exit(0);
