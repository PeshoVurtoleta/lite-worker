// README of lite-worker: "const sim = defineWorker((ctx) => { ... ctx.on(...) })", "sim.spawn()", "const snap = await sim.call("snapshot")",
// and "For a `call`, return a value or a promise". One file: the function runs in the worker.
import { defineWorker } from "/Worker.js";

export const worker = defineWorker((ctx) => {
  ctx.on("sum", ([a, b, c, d]) => a + b + c + d);
});
worker.spawn();

export function sum(a, b, c, d) {
  return worker.call("sum", [a, b, c, d]);
}
