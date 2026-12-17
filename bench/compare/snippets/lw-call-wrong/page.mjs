// The control "wrong-answer", no example for anyone: lw-call with a handler whose 55th answer is too high by 1.
import { defineWorker } from "/Worker.js";

export const worker = defineWorker((ctx) => {
  let n = 0;
  ctx.on("sum", ([a, b, c, d]) => a + b + c + d + (++n === 55 ? 1 : 0));
});
worker.spawn();

export function sum(a, b, c, d) {
  return worker.call("sum", [a, b, c, d]);
}
