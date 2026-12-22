// Independent probe: the wake / retire / stop protocol exactly as LANE-B-M4-M5-RESEARCH.md words it
// (Q-W1, Q-W2, Q-W3, section 5.1), scripted interleavings + a real-thread firing count.
import { Worker, isMainThread, workerData } from "node:worker_threads";
const HEAD = 0, TAIL = 32, STATE = 65, ARMED = 72;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
if (!isMainThread) {
  const { sab, N, S } = workerData, a = new Int32Array(sab);
  for (let k = 0; k < N; k++) {              // retire lane k as soon as its consumer is armed (doc Q-W3 lines)
    const b = k * S;
    while (Atomics.load(a, b + ARMED) === 0);
    Atomics.store(a, b + STATE, 1);
    if (Atomics.load(a, b + ARMED) !== 0) Atomics.notify(a, b + TAIL, 1);
    Atomics.store(a, b + 100, 1);
  }
  process.exit(0);
}
// variant: "doc" literal; "fix" = register waitAsync first, then re-check STATE, then re-drain; epoch per watch().
function consumer(i32, hooks, variant) {
  let watching = false, pending = false, epoch = 0, delivered = 0;
  const drain = () => { let h = Atomics.load(i32, HEAD); const e = Atomics.load(i32, TAIL); while (h !== e) { delivered++; h = (h + 1) | 0; Atomics.store(i32, HEAD, h); } return h; };
  const onWake = (ep) => {
    if (variant === "fix" && ep !== epoch) return;
    pending = false; if (!watching) return;
    Atomics.store(i32, ARMED, 0); step();
  };
  function step() {
    for (;;) {
      const h = drain();
      Atomics.store(i32, ARMED, 1);
      if (Atomics.load(i32, TAIL) !== h) { Atomics.store(i32, ARMED, 0); continue; }
      hooks.tailChecked?.();
      if (variant === "doc") {
        if (Atomics.load(i32, STATE) !== 0) { Atomics.store(i32, ARMED, 0); watching = false; return; }
        hooks.stateChecked?.();
        const q = Atomics.waitAsync(i32, TAIL, h);
        if (!q.async) { Atomics.store(i32, ARMED, 0); continue; }
        pending = true; const ep = epoch; q.value.then(() => onWake(ep)); return;
      }
      hooks.stateChecked?.();
      const q = Atomics.waitAsync(i32, TAIL, h);
      if (!q.async) { Atomics.store(i32, ARMED, 0); continue; }
      pending = true; const ep = epoch; q.value.then(() => onWake(ep));
      if (Atomics.load(i32, STATE) !== 0) { epoch++; watching = false; Atomics.store(i32, ARMED, 0); Atomics.notify(i32, TAIL, 1); pending = false; drain(); }
      return;
    }
  }
  return {
    watch() { if (watching) throw new Error("already watching"); watching = true; if (variant === "fix") epoch++; step(); },
    stop() { watching = false; Atomics.store(i32, ARMED, 0); if (pending) { Atomics.notify(i32, TAIL, 1); if (variant === "fix") pending = false; } },
    get watching() { return watching; }, get delivered() { return delivered; },
  };
}
const mk = () => new Int32Array(new SharedArrayBuffer(512));
const push = (a) => { Atomics.store(a, TAIL, (a[TAIL] + 1) | 0); if (Atomics.load(a, ARMED) !== 0) Atomics.notify(a, TAIL, 1); };
const retire = (a) => { Atomics.store(a, STATE, 1); if (Atomics.load(a, ARMED) !== 0) Atomics.notify(a, TAIL, 1); };
for (const v of ["doc", "fix"]) {
  { const a = mk(); let f = 0; const c = consumer(a, { stateChecked() { if (!f++) retire(a); } }, v); c.watch(); await sleep(50);
    console.log(v, "Q-W3a retire between STATE check and waitAsync: watching", c.watching, "stranded waiters", Atomics.notify(a, TAIL, Infinity)); }
  { const a = mk(); let f = 0; const c = consumer(a, { tailChecked() { if (!f++) { push(a); retire(a); } } }, v); c.watch(); await sleep(50);
    console.log(v, "Q-W3b push+retire between TAIL check and STATE check: watching", c.watching, "published", a[TAIL], "delivered", c.delivered); }
  { const a = mk(); const c = consumer(a, {}, v); c.watch(); c.stop(); c.watch(); await sleep(50);
    console.log(v, "Q-W2 stop() then watch() in one tick: live waiters", Atomics.notify(a, TAIL, Infinity), "(claim: at most 1)"); }
  { const a = mk(); const c = consumer(a, {}, v); c.watch(); push(a); await sleep(20); push(a); await sleep(20); c.stop(); await sleep(20);
    console.log(v, "positive half: delivered", c.delivered, "of 2, stranded after stop", Atomics.notify(a, TAIL, Infinity)); }
}
// real threads: how often does the doc's order strand a waiter on retire?
for (const v of ["doc", "fix"]) {
  const N = 20000, S = 128, sab = new SharedArrayBuffer(N * S * 4), a = new Int32Array(sab);
  const w = new Worker(new URL(import.meta.url), { workerData: { sab, N, S } });
  for (let k = 0; k < N; k++) {
    const l = new Int32Array(sab, k * S * 4, S); consumer(l, {}, v).watch();
    while (Atomics.load(l, 100) === 0);
  }
  await sleep(200); let str = 0;
  for (let k = 0; k < N; k++) if (Atomics.notify(a, k * S + TAIL, Infinity) > 0) str++;
  console.log(v, "real threads: retired lanes", N, "with a consumer left asleep forever:", str); await w.terminate();
}
// MPMC section 5.1: add(count) -> re-check empty & STATE -> waitAsync(enqPos, enqSeen). Vyukov claim first, publish later.
for (const readAt of ["before add", "after add"]) {
  const a = mk(), SEQ = 8; for (let i = 0; i < 8; i++) a[SEQ + i] = i;   // enqPos 0, deqPos 32, count 96, seq 8..15
  const pos = a[0]; Atomics.compareExchange(a, 0, pos, pos + 1);          // P: claim
  let seen = Atomics.load(a, 0);                                          // C: enqSeen
  Atomics.add(a, 96, 1); if (readAt === "after add") seen = Atomics.load(a, 0);
  const dq = Atomics.load(a, 32), empty = Atomics.load(a, SEQ + (dq & 7)) !== dq + 1;   // C: empty re-check
  Atomics.store(a, SEQ + (pos & 7), pos + 1);                             // P: publish
  let woke = -1; if (Atomics.load(a, 96) > 0) woke = Atomics.notify(a, 0, 1);
  const q = empty ? Atomics.waitAsync(a, 0, seen) : null;                 // C: sleep
  let st = "asleep"; q?.value?.then?.(() => { st = "woken"; }); await sleep(50);
  console.log("MPMC 5.1 enqSeen read", readAt + ": empty", empty, "notify woke", woke, "waitAsync async", q?.async, "state", st, "job published", a[SEQ] === 1, "stranded", Atomics.notify(a, 0, Infinity));
}
// Folly-style odd stride: claims "zero false sharing for up to CAP / slotsPer128B concurrent slots", "1 line per op"
for (const [cap, sb, st] of [[64, 24, 7], [64, 32, 5], [64, 32, 9], [1024, 24, 7], [1024, 32, 5], [1024, 32, 9], [4096, 24, 7], [4096, 32, 5], [8, 32, 5]]) {
  const lines = (p) => { const c = Math.imul(p & (cap - 1), st) & (cap - 1); return [Math.floor(c * sb / 128), Math.floor((c * sb + sb - 1) / 128)]; };
  let min = Infinity, strad = 0; const uniq = new Set();
  for (let p = 0; p < cap; p++) { uniq.add(Math.imul(p, st) & (cap - 1)); const [a, b] = lines(p); if (a !== b) strad++;
    for (let d = 1; d < cap && d < min; d++) { const [x, y] = lines(p + d); if (x <= b && y >= a) { min = d; break; } } }
  console.log("stride CAP", cap, "slotB", sb, "STRIDE", st, "bijection", uniq.size === cap, "claimed safe window", Math.floor(cap / Math.floor(128 / sb)), "measured: first shared 128B line at ticket distance", min, "slots crossing a line", strad);
}
process.exit(0);
