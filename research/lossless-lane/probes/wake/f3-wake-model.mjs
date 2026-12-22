// Exhaustive interleaving check of the PART 5 wake protocols (seq-cst steps, N pushes, 1 consumer).
// A state where the consumer sleeps, the producer is done and records remain = a lost wake.
const N = 3;
// producer steps per push; returns next pc, or 'done-push'
const forms = {
  // the old text, emptiness read BEFORE the publish (the tail that push() already loaded)
  oldBefore: { p: [s => { s.seen = s.tail; }, s => { s.was = s.seen === s.head; s.head++; }, s => { if (s.was) wake(s); }], arm: false },
  // PART 5 as corrected: publish, then load ARMED
  armedAfter: { p: [s => { s.head++; }, s => { s.was = s.armed === 1; }, s => { if (s.was) wake(s); }], arm: true },
  // control: ARMED loaded BEFORE the publish
  armedBefore: { p: [s => { s.was = s.armed === 1; }, s => { s.head++; }, s => { if (s.was) wake(s); }], arm: true },
  // control: consumer sleeps without the value check (wait on a stale decision)
  noRecheck: { p: [s => { s.head++; }, s => { s.was = s.armed === 1; }, s => { if (s.was) wake(s); }], arm: true, blind: true },
};
function wake(s) { if (s.asleep) { s.asleep = false; s.cpc = 3; } }
function consumer(s, f) {          // one step; false = cannot step
  if (s.asleep || s.tail === N) return false;
  if (s.cpc === 0) { if (s.head !== s.tail) s.tail++; else s.cpc = f.arm ? 1 : 2; }
  else if (s.cpc === 1) { s.armed = 1; s.cpc = 2; }
  else if (s.cpc === 2) { if (f.blind || s.head === s.tail) s.asleep = true; else s.cpc = 3; }  // Atomics.wait(HEAD, tail)
  else { if (f.arm) s.armed = 0; s.cpc = 0; }
  return true;
}
let bad = 0;
for (const [name, f] of Object.entries(forms)) {
  const seen = new Set(), stack = [{ head: 0, tail: 0, armed: 0, asleep: false, cpc: 0, ppc: 0, n: 0, seen: 0, was: false }];
  let lost = 0, ok = 0;
  while (stack.length) {
    const s = stack.pop(), k = JSON.stringify(s);
    if (seen.has(k)) continue; seen.add(k);
    let moved = false;
    if (s.n < N) { const t = { ...s }; f.p[t.ppc](t); if (++t.ppc === f.p.length) { t.ppc = 0; t.n++; } stack.push(t); moved = true; }
    const c = { ...s }; if (consumer(c, f)) { stack.push(c); moved = true; }
    if (!moved) { if (s.tail === N) ok++; else lost++; }
  }
  const want = name === 'armedAfter' ? 'safe' : 'loses';
  const got = lost ? 'loses' : 'safe';
  if (got !== want || (want === 'safe' && !ok)) bad++;
  console.log(`${name.padEnd(12)} states=${seen.size} endOk=${ok} endLost=${lost} -> ${got} (expected ${want})`);
}
process.exit(bad ? 1 : 0);
