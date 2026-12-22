// npm install sabcom@0.1.232 && node lost-wakeup.mjs            (run with Node 26)
// Part 1 forces the order of events, part 2 forces nothing.
import { Worker, isMainThread, workerData } from "node:worker_threads";
import { createBuffer, open } from "sabcom";

const DATA = new Uint8Array(16);

if (!isMainThread) {
  const ch = open(workerData.buffer), gate = workerData.gate;
  Atomics.store(gate, 0, 1); Atomics.notify(gate, 0);       // ready
  Atomics.wait(gate, 1, 0);                                 // do not read before main says so
  for (;;) {
    try { ch.readSync({ timeout: 2000 }); } catch (e) {
      if (e.message === "Read timeout") continue;
      if (e.message !== "Invalid descriptor") throw e;
      Atomics.add(gate, 2, 1);
    }
  }
}

async function pair(bytes) {
  const buffer = createBuffer(bytes), gate = new Int32Array(new SharedArrayBuffer(12));
  const worker = new Worker(new URL(import.meta.url), { workerData: { buffer, gate } });
  const ch = open(buffer);                                  // main opens first, so it writes into the first ring
  while (Atomics.load(gate, 0) === 0) await new Promise((r) => setTimeout(r, 1));
  // For the report only: the first ring's counters of messages written and read follow the 5 header words.
  const counters = new Int32Array(buffer, 20, 4), waiting = () => Atomics.load(counters, 0) - Atomics.load(counters, 1) | 0;
  return { ch, worker, waiting, gate, go: () => { Atomics.store(gate, 1, 1); Atomics.notify(gate, 1); } };
}

async function forced(hold) {
  const { ch, worker, waiting, go } = await pair(65536), load = Atomics.load;
  for (let i = 0; i < 256; i++) ch.writeSync(DATA);         // 256 messages: the ring is full, nobody has read yet
  // The next write loads the read counter twice: for the free space, then for the value to wait on.
  // The reader gets its turn between the two.
  let loads = 0;
  Atomics.load = (view, i) => {
    if (view.length === 4 && i === 1 && ++loads === 2) {
      go();
      if (hold) while (load(view, 1) !== 256);              // until it has read and acknowledged all of them
    }
    return load(view, i);
  };
  let said = "sent";
  try { ch.writeSync(DATA, { timeout: 2000 }); } catch (e) { said = e.message; }
  Atomics.load = load;
  console.log("forced, " + (hold ? "reader drains between the two loads: " : "reader only starts there (control):  ") + said + "; messages in the ring: " + waiting());
  await worker.terminate();
}

async function free(bytes, size, writes) {
  const { ch, worker, waiting, gate, go } = await pair(bytes), data = new Uint8Array(size);
  go();
  let timeouts = 0, empty = 0;
  for (let i = 0; i < writes; i++) {
    try { ch.writeSync(data, { timeout: 500 }); } catch (e) {
      if (e.message !== "Write timeout waiting for channel space") throw e;
      timeouts++;
      if (waiting() === 0) empty++;
    }
  }
  await new Promise((r) => setTimeout(r, 100));
  console.log("not forced, buffer " + bytes + ", " + writes + " messages of " + size + " bytes: " + timeouts + " write timeouts, ring empty at " + empty + " of them; reader: " + Atomics.load(gate, 2) + " x Invalid descriptor");
  await worker.terminate();
}

await forced(false);
await forced(true);
await free(4096, 400, 2000000);
await free(65536, 16000, 600000);
