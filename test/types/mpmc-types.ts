// test/types/mpmc-types.ts -- what the typings of mpmc() refuse. Compiled by `npm run check`, never run.
// The line after a @ts-expect-error comment must not compile: tsc reports the comment itself (TS2578) once it does.
// Each comment says which call it is about; keep the refused call on one line, so that no other error can hide there.

import { defineWorker, mpmc, type MailboxView, type MpmcWorkerOptions } from "@zakkster/lite-worker";

const h = defineWorker(() => {});
const ints = new Int32Array(64);
const q = mpmc({ capacity: 4, words: 2 });

// ---- main's end ----
// @ts-expect-error an unknown layout key
mpmc({ capacity: 4, words: 2, slotWords: 8 });
// @ts-expect-error an unknown option key
mpmc({ capacity: 4, words: 2 }, { maxReissue: 1 });
// @ts-expect-error no such mode
mpmc({ capacity: 4, words: 2 }, { mode: "sab" });
// @ts-expect-error `inflight` belongs to the worker's end
mpmc({ capacity: 4, words: 2 }, { inflight: 2 });
// @ts-expect-error there are no code constants on mpmc
void mpmc.OK;
// @ts-expect-error a handle has no mpmc()
h.mpmc({ capacity: 4, words: 2 });
// @ts-expect-error `ticket` is read-only
q.ticket = 0;
// @ts-expect-error `mode` is never "auto"
if (q.mode === "auto") { /* */ }
// @ts-expect-error push() never returns 2
if (q.push(ints, 0) === 2) { /* */ }
// @ts-expect-error `pending` is null after dispose()
export const n: number = q.pending;
// @ts-expect-error a layout without `capacity`
mpmc({ words: 2 });
// @ts-expect-error a layout without `words`
mpmc({ capacity: 4 });
// @ts-expect-error an unknown element type
mpmc({ capacity: 4, words: 2, type: "u8" });
// @ts-expect-error push() without `offset`
q.push(ints);
// @ts-expect-error push() of null
q.push(null, 0);
// @ts-expect-error settle() of null
q.settle(null);
// @ts-expect-error a write to `held`
q.held = 0;
// @ts-expect-error a write to `mode`
q.mode = "shared";

// ---- the worker's end ----
const f64Opts: MpmcWorkerOptions<"f64"> = { onJob() {} };
async function declared(_view: MailboxView, _offset: number): Promise<void> {}
const declaredArrow = async (): Promise<true> => true;
defineWorker((ctx) => {
  const L = { capacity: 4, words: 2 };
  // @ts-expect-error an async method
  ctx.mpmc(L, { async onJob() {} });
  // @ts-expect-error an async arrow
  ctx.mpmc(L, { onJob: async () => {} });
  // @ts-expect-error an async function declared apart
  ctx.mpmc(L, { onJob: declared });
  // @ts-expect-error an async arrow declared apart
  ctx.mpmc(L, { onJob: declaredArrow });
  // @ts-expect-error onJob returns false
  ctx.mpmc(L, { onJob: () => false });
  // @ts-expect-error onJob returns a number
  ctx.mpmc(L, { onJob: () => 1 });
  // @ts-expect-error an Int32Array view on an f64 queue
  ctx.mpmc({ capacity: 4, words: 2, type: "f64" }, { onJob(view: Int32Array) { void view; } });
  // @ts-expect-error a Float64Array view on an i32 queue
  ctx.mpmc({ capacity: 4, words: 2, type: "i32" }, { onJob(view: Float64Array) { void view; } });
  // @ts-expect-error a Float64Array view on a queue with no `type` (i32)
  ctx.mpmc(L, { onJob(view: Float64Array) { void view; } });
  // @ts-expect-error f64 options on a queue with no `type` (i32)
  ctx.mpmc(L, f64Opts);
  // @ts-expect-error onJob is missing
  ctx.mpmc(L, { inflight: 1 });
  // @ts-expect-error the options are missing
  ctx.mpmc(L);
  // @ts-expect-error an unknown layout key
  ctx.mpmc({ capacity: 4, words: 2, slotWords: 8 }, { onJob() {} });
  // @ts-expect-error an unknown option key
  ctx.mpmc(L, { inFlight: 2, onJob() {} });
  // @ts-expect-error the worker's end has no `mode` option
  ctx.mpmc(L, { mode: "shared", onJob() {} });
  // @ts-expect-error the worker's end has no `mode` property
  void ctx.mpmc(L, { onJob() {} }).mode;
  // @ts-expect-error there are no code constants on ctx.mpmc
  void ctx.mpmc.OK;
  // @ts-expect-error an unknown `wake`
  ctx.mpmc(L, { wake: "poll", onJob() {} });
  // @ts-expect-error `inflight` as a string
  ctx.mpmc(L, { inflight: "2", onJob() {} });
});
