import { Worker, isMainThread, workerData } from "node:worker_threads";
const SEQ = 0, PUB = 64, STOP = 128, PRIV = 192, DATA = 1024;
if (!isMainThread) {
  const a = new Int32Array(workerData);
  let i = 1;
  Atomics.store(a, STOP, 1);
  while (Atomics.load(a, STOP) === 1) {
    for (let k = 0; k < 1000; k++, i++) { Atomics.store(a, SEQ, i); Atomics.load(a, PUB); a[DATA] = i; }
  }
} else {
  const bodies = {
    plain:   (a, n) => { let b = 0, f = 0, l = 0; for (let k = 0; k < n; k++) { const x = a[DATA]; const s = Atomics.load(a, SEQ); if (x > s) b++; if (x !== l) { f++; l = x; } } return [b, f]; },
    atomic:  (a, n) => { let b = 0, f = 0, l = 0; for (let k = 0; k < n; k++) { const x = Atomics.load(a, DATA); const s = Atomics.load(a, SEQ); if (x > s) b++; if (x !== l) { f++; l = x; } } return [b, f]; },
    fence:   (a, n) => { let b = 0, f = 0, l = 0; for (let k = 0; k < n; k++) { const x = a[DATA]; Atomics.store(a, PRIV, 0); const s = Atomics.load(a, SEQ); if (x > s) b++; if (x !== l) { f++; l = x; } } return [b, f]; },
    swapped: (a, n) => { let b = 0, f = 0, l = 0; for (let k = 0; k < n; k++) { const s = Atomics.load(a, SEQ); const x = a[DATA]; if (x > s) b++; if (x !== l) { f++; l = x; } } return [b, f]; },
  };
  console.log(new Date().toISOString(), process.version, process.arch);
  for (const name of ["plain", "atomic", "fence", "swapped"]) {
    const sab = new SharedArrayBuffer(16384), a = new Int32Array(sab);
    const w = new Worker(new URL(import.meta.url), { workerData: sab });
    while (Atomics.load(a, STOP) !== 1) await new Promise(r => setTimeout(r, 1));
    let bad = 0, fresh = 0; const N = 2e6, R = 20;
    for (let r = 0; r < R; r++) { const [b, f] = bodies[name](a, N); bad += b; fresh += f; }
    Atomics.store(a, STOP, 2); await w.terminate();
    console.log(name.padEnd(8), "reads", N * R, "fresh", fresh, "violations", bad);
  }
}
