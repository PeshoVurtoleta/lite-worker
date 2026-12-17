// README of sabcom, "Complete Example", main.ts: "const buffer = createBuffer(65536)", "const ch = open(buffer)", "await ch.write(...)", "const reply = await ch.read()".
// "Transfer the SharedArrayBuffer between threads (you pass it via `workerData` or `postMessage`)": a browser has postMessage.
import { createBuffer, open } from "/libs/sabcom/build/index.js";

const buffer = createBuffer(65536);
export const worker = new Worker(new URL("worker.mjs", import.meta.url), { type: "module" });
worker.postMessage(buffer);
export const ch = open(buffer);

export async function sum(a, b, c, d) {
  await ch.write(new Uint8Array(Int32Array.of(a, b, c, d).buffer));
  const reply = await ch.read();
  return new Int32Array(reply.buffer, reply.byteOffset, 1)[0];
}
