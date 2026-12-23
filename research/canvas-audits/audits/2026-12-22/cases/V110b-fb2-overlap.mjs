// claim: Worker.d.ts:412 "it goes on at a new producer and takes in the old one's unread frames, a ring frame included": every frame made (true) is read or counted
import { check, done } from "../../kit.mjs";
import { engines, body, LAY } from "../v.mjs";
for (const [name, lw] of await engines()) for (const from of ["transfer", "auto"]) for (const to of ["transfer", "auto"]) for (const k of [0, 1, 2]) {
  const h = lw.defineWorker(body).spawn(), c = h.frameChannel(LAY, { role: "consumer" }), d = new Float32Array(4); let made = 0, read = 0;
  const go = async (p, n = 1) => { made += (await h.call("go", { name: p, k: n })).r.filter(Boolean).length; };
  const look = () => { if (c.hasNew && c.readInto(d)) read++; };
  await h.call("make", { name: "old", mode: from, count: 3 }); await go("old"); look();
  await h.call("make", { name: "next", mode: to, count: 3 });
  if (k) await go("old", k);           // between "build the next" and "dispose the old": README.md:183 allows either order
  await h.call("end", "old"); await h.call("sync", 0);
  await go("next"); look(); await go("next"); look();
  const miss = made - read - c.dropped;
  console.log("NOTE", name, from, "->", to, "late frames", k, { made, read, dropped: c.dropped, miss });
  if (name === "8c37fbbe") check(miss === 0, from + " -> " + to + ", " + k + " late frame(s): made " + made + ", read " + read + ", dropped " + c.dropped + ", not told " + miss);
  h.terminate();
}
done();
