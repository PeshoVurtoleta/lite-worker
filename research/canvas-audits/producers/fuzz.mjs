// fuzz.mjs <engine> [n]: deterministic FIFO bus, two ring producers of one size overlap, consumers replaced inside the overlap too, then p1 ends.
// Oracles (own): LIVE = p2's last of 12 frames is read with no throw; WHOLE = at rest p2's WRITABLE free + held === count (short / over counted apart); MAXFREE <= count.
import { pathToFileURL } from "node:url"; import { resolve } from "node:path";
const { bus, val } = await import("./rv/lib.mjs"); const { frameChannel } = await import(pathToFileURL(resolve(process.argv[2])).href);
const N = +(process.argv[3] || 4000); let x = 0x1234567; const rnd = (n) => { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; return (x >>> 0) % n; };
const L = { stride: 1, capacity: 1 }, o = (role, count) => ({ role, mode: "transfer", count });
const put = (p, v) => { try { return p.produce((s) => s.fill(v)); } catch { return "T"; } };
for (const replace of [false, true]) for (const end of ["keep", "new consumer"]) {
  let dead = 0, thrAfter = 0, thrIn = 0, short = 0, over = 0, maxOver = 0, liveFull = 0, first = null;
  for (let r = 0; r < N; r++) { const seed = x, count = 2 + rnd(3), { a, b, pump } = bus(); let c = frameChannel(b, L, o("consumer", count)); const p1 = frameChannel(a, L, o("producer", count)); pump();
    for (let i = rnd(5); i > 0; i--) { put(p1, 1); if (rnd(2)) a.step(); if (rnd(2)) b.step(); }
    const p2 = frameChannel(a, L, o("producer", count));
    for (let i = 4 + rnd(40); i > 0; i--) { const k = rnd(replace ? 11 : 10);
      if (k < 2) { if (put(p1, 2) === "T") thrIn++; } else if (k < 4) { if (put(p2, 3) === "T") thrIn++; } else if (k < 6) a.step(); else if (k < 8) b.step(); else if (k < 10) c.read(); else { c.dispose(); c = frameChannel(b, L, o("consumer", count)); }
      if (p2.free > count) maxOver++; }
    p1.dispose(); if (end === "new consumer") { c.dispose(); c = frameChannel(b, L, o("consumer", count)); }
    let t = 0, last = 0; for (let i = 1; i <= 12; i++) { const q = put(p2, 100 + i); if (q === "T") t++; pump(); last = val(c); if (p2.free > count) maxOver++; }
    if (t) thrAfter++; const isDead = last !== 112; if (isDead) { dead++; if (first === null) first = seed; }
    // at rest: how many frames can p2 send now with nobody answering = its writable pool
    let w = 0; for (let i = 0; i < count + 2; i++) if (put(p2, 9) === true) w++; const tot = w + (c.read() ? 1 : 0); if (tot < count) short++; if (tot > count) over++; if (w === 0) liveFull++; }
  console.log("replace in overlap " + replace + ", " + end + ": " + JSON.stringify({ n: N, dead, thrIn, thrAfter, short, over, freeAboveCount: maxOver, noWritable: liveFull, firstDeadSeed: first })); }
