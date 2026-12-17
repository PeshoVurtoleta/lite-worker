// README of Comlink, "Running a simple function", main.js: import * as Comlink, "const worker = new Worker("worker.js")",
// "const obj = Comlink.wrap(worker)", "await obj.inc()". A module worker, because worker.mjs has an import.
import * as Comlink from "/libs/comlink/dist/esm/comlink.mjs";

export const worker = new Worker(new URL("worker.mjs", import.meta.url), { type: "module" });
const obj = Comlink.wrap(worker);

export function sum(a, b, c, d) {
  return obj.sum(a, b, c, d);
}
