// test/types/replies.ts -- handlers of call(): no value, a value, reply() with and without a transfer list, as README
// ("ctx (worker side)") documents them. Compiled by `npm run check`, never run.

import { defineWorker, type Reply } from "@zakkster/lite-worker";

const h = defineWorker((ctx) => {
  const state = new Float32Array(64);

  // No value: the call() resolves with undefined.
  ctx.on("log", (line: string) => { void line; });
  ctx.on("logLater", async (line: string) => { await null; void line; });
  ctx.on("logReturn", () => undefined);

  // A value or a promise: copied.
  ctx.on("state", () => state);
  ctx.on("part", async () => state.subarray(0, 2));

  // reply(): declared, so the call() waits for it. It is typed as optional: a post() gives none.
  ctx.on("copy", (_: unknown, reply) => reply!(state));
  ctx.on("later", (_: unknown, reply) => { setTimeout(() => reply?.(state), 10); });
  ctx.on("move", (n: number, reply?: Reply<Float32Array>) => { const v = new Float32Array(n); reply?.(v, [v.buffer]); });

  // @ts-expect-error the transfer list is an array
  ctx.on("badList", (_: unknown, reply) => { reply!(state, state.buffer); });
  // @ts-expect-error reply() takes the value that its type names
  ctx.on("badValue", (_: unknown, reply?: Reply<number>) => { reply?.("text"); });
});

export const none: Promise<undefined> = h.call<undefined>("log", "x");
export const some: Promise<Float32Array> = h.call<Float32Array>("state", null, { timeout: 100 });
