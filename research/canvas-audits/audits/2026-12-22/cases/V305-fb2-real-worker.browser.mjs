// claim: Worker.d.ts:412 "takes in the old one's unread frames, a ring frame included": over a real Worker, a frame the old ring producer makes after the next (shared) one was built is counted
import { check, done } from "../../browser.mjs";
import { pages } from "../b.mjs";
import { body } from "../body.mjs";
const page = async (lw, until, sleep, E) => { const out = []; for (const name in E) for (const from of ["transfer", "auto"]) for (const late of [0, 1]) {
  const h = E[name].defineWorker(body).spawn(), c = h.frameChannel({ stride: 1, capacity: 4 }, { role: "consumer" }), d = new Float32Array(4); let made = 0, read = 0;
  const go = async (p, look) => { if ((await h.call("go", { name: p })).r[0]) made++; if (look && c.hasNew && c.readInto(d)) read++; };
  await h.call("make", { name: "old", mode: from }); await go("old", true); await h.call("make", { name: "next" }); if (late) await go("old", false); await h.call("end", "old"); await h.call("make", { name: "zz", mode: "transfer", count: 2 }); await h.call("end", "zz"); await go("next", true); await go("next", true);
  out.push({ name, from, late, made, read, dropped: c.dropped, untold: made - read - c.dropped, mode: c.mode }); h.destroy(); } return out; };
for (const { browser, r } of await pages(page, {}, {}, "const body = " + body.toString())) for (const x of r) if (x.name === "8c37fbbe") check(x.untold === 0, browser + " " + JSON.stringify(x));
done();
