// claim: README.md:123 "`on(type, fn) -> off` / `off(type, fn)` -- typed pushes from the worker." (and :120 onRaw, :130 ctx "Symmetric", :179 a consumer disposed and built again): one message, one call
import { lw, until, check, done, channelPair } from "../../kit.mjs";
const CAP = 40;
// Worker side: a typed handler and a raw handler that each take themselves off and register again inside their call.
const h = lw.defineWorker((ctx) => {
  let wt = 0, wr = 0;
  const nextT = () => { const off = ctx.on("t", () => { off(); wt++; if (wt < 40) nextT(); }); };
  const nextR = () => { const off = ctx.onRaw(() => { off(); wr++; if (wr < 40) nextR(); }); };
  nextT(); nextR();
  ctx.on("count", () => ({ wt, wr }));
  ctx.on("emit", () => { ctx.post("tick", 1); ctx.send(new ArrayBuffer(8)); return true; });
}).spawn();
let mt = 0, mr = 0;
const nextMT = () => { const off = h.on("tick", () => { off(); mt++; if (mt < CAP) nextMT(); }); };
const nextMR = () => { const off = h.onRaw(() => { off(); mr++; if (mr < CAP) nextMR(); }); };
nextMT(); nextMR();
// Two messages of each kind, each in its own turn: the right answer is 2 calls, not 1 and not CAP.
for (let k = 0; k < 2; k++) {
  h.post("t", k); h.send(new ArrayBuffer(8));
  await h.call("emit");
  await until(() => mt >= k + 1 && mr >= k + 1, 5000);
}
const w = await h.call("count");
check(mt === 2, "main on(): 2 messages gave " + mt + " calls");
check(mr === 2, "main onRaw(): 2 buffers gave " + mr + " calls");
check(w.wt === 2, "worker ctx.on(): 2 messages gave " + w.wt + " calls");
check(w.wr === 2, "worker ctx.onRaw(): 2 buffers gave " + w.wr + " calls");
h.destroy();
// A frameChannel consumer that is disposed and built again inside its own onFrame (README.md:179).
{
  const pr = channelPair(); let frames = 0, built = 0, c = null;
  const make = () => { built++; c = lw.frameChannel(pr.b, { bytes: 16 }, { role: "consumer", mode: "transfer", onFrame: () => { frames++; if (frames < CAP) { c.dispose(); make(); } } }); };
  make();
  const p = lw.frameChannel(pr.a, { bytes: 16 }, { role: "producer", mode: "transfer" });
  check(p.produce((v) => { v[0] = 1; }) === true, "produce() refused the first frame");
  await until(() => frames >= 1, 5000);
  check(frames === 1, "consumer rebuilt in onFrame: one frame gave " + frames + " onFrame calls, " + built + " consumers built");
  p.dispose(); c.dispose(); pr.close();
}
done();
