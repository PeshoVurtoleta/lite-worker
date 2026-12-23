// claim: (the way back for FB-1) after the failed attach, dispose() of the consumer and a new one reads every frame
import { check, done } from "../../kit.mjs";
import { engines, body, LAY, arm, disarm, rounds, uncaught } from "../v.mjs";
for (const [name, lw] of await engines()) for (const fault of ["word", "header", "slot"]) for (const way of ["rebuild", "second beside it"]) {
  const h = lw.defineWorker(body).spawn(); uncaught.length = 0;
  let c = h.frameChannel(LAY, { role: "consumer" }); arm(fault); await h.call("make", { name: "a" }); disarm();
  const lost = await rounds(h, "a", c, 3); let c2;
  if (way === "rebuild") c.dispose(); c2 = h.frameChannel(LAY, { role: "consumer" }); await h.call("go", { name: "a" });
  const r = await rounds(h, "a", c2, 5);
  check(uncaught.length === 1 && lost.seen === 0, name + " " + fault + " setup: errors " + uncaught.length + " seen " + lost.seen);
  check(r.yes === 5 && r.seen === 5, name + " " + fault + " " + way + ": " + JSON.stringify(r));
  if (way !== "rebuild") { const r1 = await rounds(h, "a", c, 5); check(r1.seen === 5, name + " " + fault + " the first one, after the second one's hello: " + JSON.stringify(r1)); }
  h.terminate();
}
done();
