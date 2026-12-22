// claim: README.md:130 ctx "Symmetric: `on(type, (data, reply?) => ...)`, `off`" -- a worker whose handler takes itself off and registers again, with no cap, still answers the next call (fable U4: "without end" was read, not run)
import { lw, check, done } from "../../kit.mjs";
const h = lw.defineWorker((ctx) => {
  let n = 0;
  const next = () => { const off = ctx.on("t", () => { off(); n++; next(); }); };
  next();
  ctx.on("ping", () => n);
}).spawn();
h.post("t", 1);
let answer = null, err = null;
try { answer = await h.call("ping", undefined, { timeout: 3000 }); } catch (e) { err = e.message; }
check(err === null && answer === 1, "after ONE message the worker answers a call within 3 s: answer " + answer + ", error " + err);
h.terminate();
done();
