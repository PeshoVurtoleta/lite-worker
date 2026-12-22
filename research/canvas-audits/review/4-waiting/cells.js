
test("R1-A. a waiting control's own listeners stay silent until the next canvas (the replay line's !skip)", () => e2run(async (E) => {
  const R = E.rig(), X = R.X, log = [];
  X.ctx.onCanvas(() => {});
  await e2adopt(R, e4fake(40));
  const w = X.ctx.onCanvas(() => log.push("cb"));
  w.onVisibility((v) => log.push("vis " + v)); w.onResize((a) => log.push("rs " + a));
  await e2flush();
  assert.deepEqual(log, [], "a control made on a taken canvas: no callback and no listener call before the next canvas");
  await e2adopt(R, e4fake(90)); await e2flush();
  assert.deepEqual(log, ["cb", "vis true"], "the next canvas: the callback, then the adoption's visibility");
}));

test("R1-B. retention: a waiting control disposed and kept does not keep the canvas it waited out", () => e2run(async (E) => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc"), settle = () => { gc(); return new Promise((r) => E2_ST(r, 50)); };
  const R = E.rig(), X = R.X, refs = [], held = [];
  X.ctx.on("lw:canvas", (d) => { refs.push(new WeakRef(d.canvas)); });
  held.push(X.ctx.onCanvas(() => {}));
  const one = async () => { await e2adopt(R, e4fake(40)); const w = X.ctx.onCanvas(() => {}); w.dispose(); held.push(w); };
  for (let i = 0; i < 20; i++) await one();
  await settle(); await settle(); await settle();
  let live = 0; for (let i = 0; i < 19; i++) if (refs[i].deref() !== undefined) live++;
  assert.equal(live, 0, "worker canvases among the first 19 still alive: a disposed waiting control keeps the canvas it waited out");
  assert.equal(held.length, 21, "all controls kept to the end");
}));
