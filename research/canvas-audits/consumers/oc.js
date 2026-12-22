// oc.js: two consumers of one kept producer on one transport. The same body in Node and in a page. run(env) -> lines[]. Own oracle: the last consumer reads the last value and no produce() was refused.
// order "overlap": c2 is built while c1 lives, k frames, c1.dispose(), 20 frames. "before": c1.dispose(), then c2 in the same turn, k frames, 20 frames. "both": c1 is never disposed.
// cure: after it every consumer is disposed and c3 is built, 20 frames; cure2: the producer is built again too, 20 frames.
export async function run({ fc, pair, turn, errors }) {
  const go = async (n = 4) => { for (let i = 0; i < n; i++) await turn(); }, lines = [];
  for (const mode of ["transfer", "shared"]) for (const order of ["overlap", "before", "both"]) for (const count of [2, 3]) for (const before of [0, 1, 3]) for (const k of [0, 1, 3, 8]) {
    const o = (role) => ({ role, mode, count, capacity: 4 }), w = pair(); errors.length = 0;
    let p = fc(w.a, 1, o("producer")); const c1 = fc(w.b, 1, o("consumer")); await go();
    let refused = 0, thr = 0; const put = (v) => { try { if (p.produce((s) => { s.fill(v); }) === false) { refused++; return; } } catch { thr++; } };
    const rd = (c) => { try { const v = c.read(); return v ? (v.length ? v[0] : "detached") : null; } catch { return "throw"; } };
    const twenty = async (c, base) => { refused = 0; for (let i = 1; i <= 20; i++) { put(base + i); await go(); rd(c); } const v = rd(c); return { v, refused, ok: v === base + 20 && refused === 0 }; };
    for (let i = 1; i <= before; i++) { put(i); await go(); rd(c1); }
    if (order === "before") c1.dispose();
    const c2 = fc(w.b, 1, o("consumer")); await go(); refused = 0;
    for (let i = 0; i < k; i++) { put(50 + i); await go(); if (order !== "before") rd(c1); rd(c2); }
    const r0 = refused; if (order === "overlap") c1.dispose(); await go();
    const a = await twenty(c2, 100), msg = errors[0] || "", unc = errors.length;
    if (order === "both") c1.dispose(); c2.dispose(); const c3 = fc(w.b, 1, o("consumer")); await go(6); const b = await twenty(c3, 200);
    c3.dispose(); p.dispose(); p = fc(w.a, 1, o("producer")); const c4 = fc(w.b, 1, o("consumer")); await go(6); const d = await twenty(c4, 300);
    lines.push({ mode, order, count, before, k, ok: a.ok, reads: a.v, refusedIn: r0, refused: a.refused, uncaught: unc, throws: thr, cure: b.ok, cure2: d.ok, msg }); w.close();
  }
  return lines;
}
export function sum(lines) {
  const out = [];
  for (const mode of ["transfer", "shared"]) for (const order of ["overlap", "before", "both"]) { const s = lines.filter((l) => l.mode === mode && l.order === order), dead = s.filter((l) => !l.ok);
    out.push(mode + " " + order + ": stopped " + dead.length + " of " + s.length + " (" + dead.map((l) => l.count + "/" + l.before + "/" + l.k).join(" ") + "); with an uncaught error " + s.filter((l) => l.uncaught).length
      + ", stopped with none " + dead.filter((l) => !l.uncaught).length + ", produce() threw in " + s.filter((l) => l.throws).length + "; all consumers disposed and one built: works in " + s.filter((l) => l.cure).length + " of " + s.length + ", of the stopped " + dead.filter((l) => l.cure).length
      + "; producer too: " + s.filter((l) => l.cure2).length + " of " + s.length + (dead[0] ? " | " + [...new Set(dead.map((l) => l.msg).filter(Boolean))].join(" / ") : "")); }
  return out;
}
