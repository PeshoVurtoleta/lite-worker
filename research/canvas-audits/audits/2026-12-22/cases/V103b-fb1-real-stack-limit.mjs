// claim: no patched constructor: at the real stack limit, on a transport that delivers inside post(), a channel whose ends both exist gives every frame produce() said true for
import { lw, check, done } from "../../kit.mjs";
// kind "throws": a listener's error leaves post(). kind "reports": it is caught and kept, as EventTarget.dispatchEvent() and a Worker's message event do.
const bus = (reports, errs) => {
  const mk = () => ({ raw: new Set(), typed: new Map() }), A = mk(), B = mk();
  const call = (f, v) => { if (!reports) return f(v); try { f(v); } catch (e) { errs.push(e.name); } };
  const face = (me, to) => ({ send(b) { const c = structuredClone(b, { transfer: [b] }); for (const f of [...to.raw]) call(f, c); }, onRaw(f) { me.raw.add(f); return () => me.raw.delete(f); },
    post(t, d) { for (const f of [...(to.typed.get(t) || [])]) call(f, d === undefined ? null : d); }, on(t, f) { let s = me.typed.get(t); if (!s) me.typed.set(t, s = new Set()); s.add(f); return () => s.delete(f); } });
  return [face(A, B), face(B, A)];
};
const L = { stride: 1, capacity: 4 };
const deep = (k, f) => k > 0 ? deep(k - 1, f) : f();
const limit = () => { let lo = 100, hi = 200000; while (hi - lo > 1) { const m = (lo + hi) >> 1; try { deep(m, () => 0); lo = m; } catch { hi = m; } } return lo; };
for (const reports of [false, true]) for (const last of ["producer", "consumer"]) {
  let tries = 0, bad = 0, threw = 0, first = "";
  for (let round = 0; round < 6; round++) for (let left = 0, K = limit(); left < 4000; left += left < 60 ? 1 : 97) {
    const errs = [], [a, b] = bus(reports, errs), end = { producer: () => lw.frameChannel(a, L, { role: "producer" }), consumer: () => lw.frameChannel(b, L, { role: "consumer" }) };
    const other = last === "producer" ? "consumer" : "producer", ends = { [other]: end[other]() };
    let entered = false; try { ends[last] = deep(K - left, () => { entered = true; return end[last](); }); } catch { if (entered) threw++; continue; }
    tries++; let yes = 0, seen = 0; const d = new Float32Array(4);
    for (let i = 1; i <= 5; i++) { if (ends.producer.produce((v) => v.fill(i))) yes++; if (ends.consumer.readInto(d) && d[0] === i) seen++; }
    if (yes !== seen) { bad++; first ||= "left " + left + " true " + yes + " read " + seen + " " + ends.producer.mode + "/" + ends.consumer.mode + " " + errs; }
  }
  console.log("NOTE", reports ? "reports" : "throws", "last built:", last, { tries, threw, bad, first });
  check(tries > 50, "enough tries: " + tries);
  check(bad === 0, (reports ? "reports" : "throws") + ", " + last + " last: " + bad + " of " + tries + " channels dead; " + first);
}
done();
