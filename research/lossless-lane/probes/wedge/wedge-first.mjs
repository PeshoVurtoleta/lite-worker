import { Worker, isMainThread, workerData } from 'node:worker_threads';
const CAP = 1024, MASK = CAP - 1, HDR = 32;
const q = (sab) => ({ h: new Int32Array(sab, 0, HDR), seq: new Int32Array(sab, HDR * 4, CAP), dat: new Int32Array(sab, (HDR + CAP) * 4, CAP * 2) });
function enqueue({ h, seq, dat }, a, b, dieAfterClaim) {
  let pos = Atomics.load(h, 16);
  for (;;) {
    const cell = pos & MASK, s = Atomics.load(seq, cell), dif = (s - pos) | 0;
    if (dif === 0) {
      if (Atomics.compareExchange(h, 16, pos, (pos + 1) | 0) !== pos) { pos = Atomics.load(h, 16); continue; }
      if (dieAfterClaim) process.exit(0);              // terminated mid-publish
      dat[2 * cell] = a; dat[2 * cell + 1] = b; Atomics.store(seq, cell, (pos + 1) | 0); return true;
    } else if (dif < 0) return false; else pos = Atomics.load(h, 16);
  }
}
function dequeue({ h, seq, dat }, out) {
  const pos = h[0], cell = pos & MASK, s = Atomics.load(seq, cell);
  if (((s - ((pos + 1) | 0)) | 0) !== 0) return false;
  out[0] = dat[2 * cell]; out[1] = dat[2 * cell + 1];
  Atomics.store(seq, cell, (pos + CAP) | 0); Atomics.store(h, 0, (pos + 1) | 0); return true;
}
if (isMainThread) {
  const sab = new SharedArrayBuffer((HDR + CAP * 3) * 4), Q = q(sab);
  for (let i = 0; i < CAP; i++) Q.seq[i] = i;
  const M = 5000;
  const dying = new Worker(new URL(import.meta.url), { workerData: { sab, id: 2, M: 1, die: true } });
  await new Promise((r) => dying.on('exit', r));
  const healthy = new Worker(new URL(import.meta.url), { workerData: { sab, id: 1, M, die: false } });
  const out = new Int32Array(2); let got = 0; const t0 = performance.now();
  while (performance.now() - t0 < 1500) { if (dequeue(Q, out)) got++; }
  console.log(`healthy producer sent up to ${M}; consumer received ${got}; head=${Q.h[0]} tail=${Q.h[16]}; wedged=${got < M}`);
  healthy.terminate(); process.exit(0);
} else {
  const { sab, id, M, die } = workerData, Q = q(sab);
  for (let c = 0; c < M; c++) { while (!enqueue(Q, id, c, die)) {} }
}
