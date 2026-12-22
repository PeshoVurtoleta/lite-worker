const { mailbox } = await import(process.argv[2] + "/Worker.js"); const name = process.argv[3];
function rig(sync) { const q = []; const mk = () => ({ t: new Map(), log: [], o: null, on(k, f) { (this.t.get(k) || this.t.set(k, new Set()).get(k)).add(f); return () => this.t.get(k).delete(f); },
  post(k, d) { this.log.push([k, d]); const go = () => { for (const f of [...(this.o.t.get(k) || [])]) f(d); }; if (sync) go(); else q.push(go); } });
  const a = mk(), b = mk(); a.o = b; b.o = a; return { a, b, pump() { while (q.length) q.shift()(); } }; }
const L = { capacity: 8, words: 1 }, one = (n) => new Int32Array([n]);
const acks = (t) => t.log.filter((x) => x[0] === "lw:mb:ack").length;
function run(label, f) { let r; try { r = f(); } catch (e) { r = "THROW " + e.message; } console.log(name.padEnd(12), label.padEnd(34), JSON.stringify(r)); }
run("no seal, transfer, 4 records", () => { const { a, b } = rig(true), got = []; const c = mailbox(b, L, { role: "consumer", mode: "transfer", onRecord: (v, o) => got.push(v[o]) }); const p = mailbox(a, L, { role: "producer", mode: "transfer" });
  for (let i = 1; i <= 4; i++) p.push(one(i), 0); const k = acks(b); return { drains: [c.drain(), c.drain()], got, acks: acks(b) - k }; });
run("seal at rec 1 of 4, transfer", () => { const { a, b } = rig(true), got = []; let c; c = mailbox(b, L, { role: "consumer", mode: "transfer", onRecord: (v, o) => { got.push(v[o]); if (got.length === 1) c._seal(); } }); const p = mailbox(a, L, { role: "producer", mode: "transfer" });
  for (let i = 1; i <= 4; i++) p.push(one(i), 0); const k = acks(b); return { drains: [c.drain(), c.drain(), c.drain(), c.drain(), c.drain()], got, acks: acks(b) - k }; });
run("seal in fbDrain, attached, 2 fb + 3", () => { const R = rig(false), got = []; let c; const p = mailbox(R.a, L, { role: "producer", mode: "shared" }); c = mailbox(R.b, L, { role: "consumer", mode: "shared", onRecord: (v, o) => { got.push(v[o]); if (got.length === 1) c._seal(); } });
  const hello = R.b.log.length; for (const f of [...(R.a.t.get("lw:mb:hello") || [])]) f({ id: 0 }); const r = [p.push(one(1), 0), p.push(one(2), 0)]; R.pump(); for (let i = 3; i <= 5; i++) r.push(p.push(one(i), 0));
  return { push: r, attached: p.attached, drains: [c.drain(), c.drain(), c.drain(), c.drain()], got }; });
run("seal at SAB rec 2 of 5 + late TAIL", () => { const { a, b } = rig(true), got = []; let c, sab; b.on("lw:mb:sab", (m) => { sab = m.sab; }); c = mailbox(b, L, { role: "consumer", mode: "shared", onRecord: (v, o) => { got.push(v[o]); if (got.length === 2) { c._seal(); Atomics.store(new Int32Array(sab), 32, 6); } } }); const p = mailbox(a, L, { role: "producer", mode: "shared" });
  for (let i = 1; i <= 5; i++) p.push(one(i), 0); return { drains: [c.drain(), c.drain(), c.drain()], got }; });
for (const mode of ["transfer", "shared"]) run("seal + dispose in one onRecord, " + mode, () => { const { a, b } = rig(true), got = []; let c; c = mailbox(b, L, { role: "consumer", mode, onRecord: (v, o) => { got.push(v[o]); if (got.length === 1) { c._seal(); c.dispose(); } } }); const p = mailbox(a, L, { role: "producer", mode });
  for (let i = 1; i <= 3; i++) p.push(one(i), 0); return { drains: [c.drain(), c.drain()], got, attached: c.attached }; });
