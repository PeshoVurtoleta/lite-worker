// The slow control, no example for anyone: lw-call with a handler that burns. burn(n) sets the turns of its loop.
import { defineWorker } from "/Worker.js";

export const worker = defineWorker((ctx) => {
  let turns = 0, sink = 0;
  ctx.on("burn", (n) => { turns = n; });
  ctx.on("sum", ([a, b, c, d]) => {
    let x = sink;
    for (let i = turns; i > 0; i--) x = (Math.imul(x ^ i, 1540483477) + 1) | 0;
    sink = x;
    return a + b + c + d;
  });
});
worker.spawn();

export function burn(n) {
  worker.post("burn", n);
}

export function sum(a, b, c, d) {
  return worker.call("sum", [a, b, c, d]);
}
