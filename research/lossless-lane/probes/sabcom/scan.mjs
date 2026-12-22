import { Worker, isMainThread, workerData } from "node:worker_threads";
import { createBuffer, open } from "sabcom";
if (!isMainThread) {
  const { buffer, role, size, writes, out } = workerData, ch = open(buffer);
  if (role === "r") { Atomics.store(out, 3, 1); Atomics.notify(out, 3); for (;;) { try { ch.readSync({ timeout: 1000 }); } catch (e) { if (e.message !== "Read timeout") { out[5]++; if (e.message === "Invalid descriptor") out[6]++; if (out[0] === 0) out[7]++; } } } }
  const d = new Uint8Array(size), c = new Int32Array(buffer, 20, 4);
  Atomics.wait(out, 3, 0);
  for (let i = 0; i < writes; i++) { try { ch.writeSync(d, { timeout: 300 }); } catch (e) { if (!e.message.startsWith("Write timeout")) throw e; out[0]++; if (Atomics.load(c, 0) === Atomics.load(c, 1)) out[1]++; if (out[0] > 50) { out[4] = i; break; } } }
  Atomics.store(out, 2, 1); Atomics.notify(out, 2);
} else {
  for (const [bytes, size, writes] of [[4096, 16, 1e6], [4096, 200, 1e6], [4096, 400, 1e6], [4096, 480, 1e6], [65536, 4000, 1e6], [65536, 16000, 3e5], [65536, 28000, 3e5]]) {
    const buffer = createBuffer(bytes), out = new Int32Array(new SharedArrayBuffer(40));
    // the writer opens first: the first ring is its
    const w = new Worker(new URL(import.meta.url), { workerData: { buffer, role: "w", size, writes, out } });
    await new Promise((r) => setTimeout(r, 100));
    const r = new Worker(new URL(import.meta.url), { workerData: { buffer, role: "r", size, writes, out } });
    await Atomics.waitAsync(out, 2, 0).value;
    console.log(bytes + " buffer, " + size + " per message, " + (out[4] || writes) + " writes: " + out[0] + " timeouts, ring empty at " + out[1] + "; reader errors " + out[5] + " (Invalid descriptor " + out[6] + "), before the first writer timeout " + out[7]);
    await w.terminate(); await r.terminate();
  }
  process.exit(0);
}
