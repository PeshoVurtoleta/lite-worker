// bench/lite/mailbox/driver.mjs -- staged suite-run driver for mailbox push() / drain().
//
// suite-run copies this file beside each Worker.js version it compares, so the
// import below is './Worker.js' (it does not resolve from this directory).
// Same-thread producer + consumer on the SAB ring over a synchronous transport
// pair. Fixed counts, no timers, no randomness, no output: every run is the
// same work. No function here may be named push or drain (the tools select the
// mailbox's by those names).

import { mailbox } from "./Worker.js";

const CAP = 64, WORDS = 4, ROUNDS = 4000;

// A typed-plane transport pair; delivery is a direct call.
function syncPair() {
  const mk = () => ({
    _t: new Map(), other: null,
    on(type, fn) { let s = this._t.get(type); if (!s) { s = new Set(); this._t.set(type, s); } s.add(fn); return () => s.delete(fn); },
    post(type, data) { const s = this.other._t.get(type); if (s) s.forEach((f) => f(data)); }
  });
  const a = mk(), b = mk(); a.other = b; b.other = a;
  return [a, b];
}

let seen = 0;
function onRecord(view, off) {
  if (view[off] !== seen || view[off + 1] !== ~seen || view[off + 2] !== (seen & 1023) || view[off + 3] !== 7) {
    throw new Error("record " + seen + " out of order or torn: " + view.slice(off, off + WORDS));
  }
  seen++;
}

function expect(what, got, want) {
  if (got !== want) throw new Error(what + " returned " + got + ", want " + want);
}

const [pt, ct] = syncPair();
const layout = { capacity: CAP, words: WORDS, type: "i32" };
const prod = mailbox(pt, layout, { role: "producer", mode: "shared" });
const cons = mailbox(ct, layout, { role: "consumer", mode: "shared", onRecord });
if (!prod.attached || !cons.attached) throw new Error("the lane did not attach to the SAB");

// One round: fill to CAP, one refused push (FULL), a full drain, an empty drain.
const rec = new Int32Array(WORDS);
rec[3] = 7;
let sent = 0;
function round() {
  for (let i = 0; i <= CAP; i++) {
    rec[0] = sent; rec[1] = ~sent; rec[2] = sent & 1023;
    expect("push", prod.push(rec, 0), i < CAP ? mailbox.OK : mailbox.FULL);
    if (i < CAP) sent++;
  }
  expect("drain", cons.drain(), CAP);
  expect("empty drain", cons.drain(), 0);
}
for (let r = 0; r < ROUNDS; r++) round();

expect("records delivered", seen, CAP * ROUNDS);
prod.dispose(); cons.dispose();
