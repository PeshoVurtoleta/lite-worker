import { readFileSync } from "node:fs";
const { mailbox } = await import("data:text/javascript;base64," + Buffer.from(readFileSync(0, "utf8")).toString("base64"));
const { settle, makeTracker, NOOP_CLEANUP } = await import(process.argv[process.argv.length - 1]);
const pin = process.argv[process.argv.length - 2] === "pin";
const { tracker: T0 } = makeTracker(), live = {}, fr = new FinalizationRegistry((g) => { if (--live[g] === 0) delete live[g]; }); const tracker = { track(o, c, g) { live[g] = (live[g] || 0) + 1; fr.register(o, g); return T0.track(o, c, g); }, size: () => T0.size() };
const cfg = { capacity: 4, words: 1 }, pinned = [];
const mk = () => { const T = new Map(); return { T, q: [], on(k, f) { (T.get(k) || T.set(k, new Set()).get(k)).add(f); return () => T.get(k).delete(f); } }; };
const to = (X) => { while (X.q.length) { const [k, d] = X.q.shift(); for (const f of [...(X.T.get(k) || [])]) { try { f(d); } catch (e) { if (e.message !== "T") throw e; } } } };
function cycle(mode, k) {
  const a = mk(), b = mk(); let st = 0; const onRecord = () => {};
  a.post = (t, d) => {
    if (t === "lw:mb:sab") { tracker.track(d, NOOP_CLEANUP, "meta-" + mode); if (d.sab) { tracker.track(d.sab, NOOP_CLEANUP, "sab-" + mode); if (pin && pinned.length === 0) pinned.push(d.sab); } }
    b.q.push([t, { ...d }]);
  };
  b.post = (t, d) => { if (st && t !== "lw:mb:hello") { st = 0; throw new Error("T"); } a.q.push([t, { ...d }]); };
  mailbox(a, cfg, { role: "producer", mode }).dispose();
  to(b);
  let c = mailbox(b, cfg, { role: "consumer", mode, onRecord }); const p = mailbox(a, cfg, { role: "producer", mode });
  st = 1; to(b); st = 0; c.dispose(); c = mailbox(b, cfg, { role: "consumer", mode, onRecord });
  for (let i = 0; i < 3; i++) { to(b); to(a); to(b); to(a); p.push([k], 0); to(b); c.drain(); }
  p.dispose(); c.dispose();
  tracker.track(p, NOOP_CLEANUP, "prod-" + mode); tracker.track(c, NOOP_CLEANUP, "cons-" + mode);
  tracker.track(a, NOOP_CLEANUP, "a-" + mode); tracker.track(b, NOOP_CLEANUP, "b-" + mode);
}
for (const mode of ["transfer", "auto", "shared"]) for (let k = 0; k < 64; k++) cycle(mode, k);
const rows = []; for (let k = 0; k < 6; k++) { await settle(); rows.push([tracker.size(), { ...live }]); }
console.log(JSON.stringify(rows));