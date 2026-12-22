// claim: LEDGER.md:2084 E21 "c176ce31 is worse (the walk never ends if a listener keeps registering" (so on a33c42e0 one walk ends) and Worker.js:1817 "ends when one re-registers" -- listeners that add a listener in one resize walk
import { inBrowsers, check, done } from "../../browser.mjs";
const page = async (lw) => {
  const mk = () => { const c = document.createElement("canvas"); c.style.width = "100px"; c.style.height = "50px"; document.body.appendChild(c); return c; };
  const poll = async (f) => { for (let i = 0; i < 2000; i++) if (await f()) return true; return false; };
  const h = lw.defineWorker((ctx) => {
    const st = { got: 0, msgs: 0, calls: [], chain: 0, vcalls: [], vmsgs: 0, vchain: 0 };
    const A = ctx.onCanvas(() => { st.got++; });
    ctx.on("arm", () => {
      A.onResize(() => { st.msgs++; st.calls[st.msgs] = 0; });       // first: marks each message
      const link = () => () => { st.calls[st.msgs]++; if (st.chain < 30) { st.chain++; A.onResize(link()); } };
      A.onResize(link());
      A.onVisibility(() => { st.vmsgs++; st.vcalls[st.vmsgs] = 0; });
      const vlink = () => () => { st.vcalls[st.vmsgs]++; if (st.vchain < 30) { st.vchain++; A.onVisibility(vlink()); } };
      A.onVisibility(vlink());
      return true;
    });
    ctx.on("st", () => st);
  }).spawn();
  const a = h.adoptCanvas(mk());
  await poll(async () => (await h.call("st")).got >= 1);
  await h.call("arm");
  a.resize(); a.pause();
  await poll(async () => { const s = await h.call("st"); return s.msgs >= 1 && s.vmsgs >= 1; });
  const st = await h.call("st");
  h.terminate();
  return { resize: st.calls[1], vis: st.vcalls[1], chain: st.chain, vchain: st.vchain };
};
const rows = await inBrowsers(page);
for (const { browser, engine, r, errs } of rows) {
  if (engine !== "new") continue;
  check(errs.length === 0, browser + ": page errors " + errs.join(" | "));
  check(r.resize === 1, browser + ": one resize message, one listener at its start: " + r.resize + " calls (chain capped at 30)");
  check(r.vis === 1, browser + ": one visibility message, one listener at its start: " + r.vis + " calls (chain capped at 30)");
}
done();
