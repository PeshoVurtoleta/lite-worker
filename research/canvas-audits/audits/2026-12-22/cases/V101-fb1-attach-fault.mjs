// claim: README.md:208 "both sides just stay on the ring" / Worker.d.ts:283 "otherwise fall back to the transferable ring transparently": a frame produce() said true for is read
import { check, done } from "../../kit.mjs";
import { engines, body, LAY, arm, disarm, rounds, uncaught } from "../v.mjs";
for (const [name, lw] of await engines()) for (const order of ["producer first", "consumer first"]) for (const fault of ["none", "word", "header", "slot"]) {
  const h = lw.defineWorker(body).spawn(); uncaught.length = 0; let c;
  if (order === "producer first") { await h.call("make", { name: "a" }); arm(fault); c = h.frameChannel(LAY, { role: "consumer" }); await h.call("go", { name: "a" }); }
  else { c = h.frameChannel(LAY, { role: "consumer" }); arm(fault); await h.call("make", { name: "a" }); await h.call("go", { name: "a" }); }
  disarm();
  const r = await rounds(h, "a", c, 20);
  console.log("NOTE", name, order, fault, JSON.stringify(r), "errors", uncaught.length);
  check(fault === "none" ? uncaught.length === 0 : uncaught.length === 1, name + " " + order + " " + fault + ": errors " + uncaught.length);
  if (name === "8c37fbbe") check(r.seen === r.yes, order + ", fault " + fault + ": produce() true " + r.yes + " times, read " + r.seen + " (producer " + r.producer + ", consumer " + r.consumer + ")");
  h.terminate();
}
done();
