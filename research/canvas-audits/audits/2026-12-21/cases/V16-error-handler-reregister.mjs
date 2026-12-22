// claim: README.md:114 "`options.onError(err)` -- uncaught worker errors (also emitted as the `"error"` event)." -- an "error" handler that takes itself off and registers again: one error, one call (fable U3)
import { lw, until, check, done } from "../../kit.mjs";
const h = lw.defineWorker((ctx) => { ctx.on("boom", () => { setTimeout(() => { throw new Error("uncaught-1"); }, 0); return true; }); }).spawn();
let calls = 0;
const next = () => { const off = h.on("error", () => { off(); calls++; if (calls < 40) next(); }); };
next();
await h.call("boom");
await until(() => calls >= 1, 5000);
check(calls === 1, "one uncaught worker error gave " + calls + " calls of the re-registering error handler (cap 40)");
h.terminate();
done();
