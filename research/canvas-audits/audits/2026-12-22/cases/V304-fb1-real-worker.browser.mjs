// claim: README.md:208 "both sides just stay on the ring": a page consumer whose attach fails once (the 256 bytes of SharedArrayBuffer, U1) still gets the frames of its real Worker
import { check, done } from "../../browser.mjs";
import { pages } from "../b.mjs";
import { body } from "../body.mjs";
const page = async (lw, until, sleep, E) => {
  const S = SharedArrayBuffer; let armed = false; window.SharedArrayBuffer = new Proxy(S, { construct(t, a) { if (armed && a[0] === 256) { armed = false; throw new RangeError("Array buffer allocation failed"); } return new t(...a); } });
  const out = [], errs = []; window.addEventListener("error", (e) => { errs.push(e.message); });
  for (const name in E) for (const fault of [false, true]) {
    const h = E[name].defineWorker(body).spawn(), c = h.frameChannel({ stride: 1, capacity: 4 }, { role: "consumer" }), d = new Float32Array(4), e0 = errs.length; armed = fault; await h.call("make", { name: "a" }); armed = false;
    let yes = 0, seen = 0, last; for (let i = 0; i < 20; i++) { last = await h.call("go", { name: "a" }); if (last.r[0]) yes++; if (c.readInto(d) && d[0] === last.n) seen++; }
    const row = { name, fault, yes, seen, producer: last.mode, consumer: c.mode, errors: errs.length - e0 }; c.dispose(); const c2 = h.frameChannel({ stride: 1, capacity: 4 }, { role: "consumer" }); await h.call("go", { name: "a" }); row.rebuilt = c2.readInto(d) && c2.mode; out.push(row); h.destroy();
  }
  return out;
};
for (const { browser, r } of await pages(page, {}, {}, "const body = " + body.toString())) for (const x of r) if (x.name === "8c37fbbe") {
  check(x.errors === (x.fault ? 1 : 0), browser + " errors " + JSON.stringify(x)); check(x.seen === x.yes, browser + (x.fault ? " fault" : " no fault") + ": produce() true " + x.yes + ", read " + x.seen + " " + JSON.stringify(x)); check(x.rebuilt === "shared", browser + " a rebuilt consumer reads: " + x.rebuilt);
}
done();
