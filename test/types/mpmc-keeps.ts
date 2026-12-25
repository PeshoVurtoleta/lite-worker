// test/types/mpmc-keeps.ts -- correct programs of mpmc(), and every member of its two ends. Compiled by
// `npm run check`, never run. No line here may carry an expected error.

import {
  defineWorker, mpmc,
  type ContextMpmc, type MailboxView, type MpmcLayout, type MpmcOptions, type MpmcQueue, type MpmcWorker, type MpmcWorkerOptions,
} from "@zakkster/lite-worker";

const h = defineWorker(() => {});
const ints = new Int32Array(64), floats = new Float64Array(64);
type Same<A, B> = (<X>() => X extends A ? 1 : 2) extends (<X>() => X extends B ? 1 : 2) ? true : false;
const yes = <_T extends true>(): void => {};

// ---- main's end ----
const q = mpmc({ capacity: 4, words: 2 });
const all: MpmcQueue = mpmc({ capacity: 4, words: 2, type: "f64" }, { mode: "shared", id: 3, maxReissues: 0 });
const auto: MpmcOptions = { mode: "auto" };
mpmc({ capacity: 4, words: 2 }, auto);
mpmc({ capacity: 4, words: 2 }, { mode: "transfer" });
q.join(h);
q.join({ post(_type: string, _data?: unknown) {}, on(_type: string, _fn: (data: any) => void) { return () => {}; } });
const code = q.push(ints, 0);
yes<Same<typeof code, 0 | 1 | 3 | 4>>();
if (all.push(floats, 0, 1) === 3) { /* a length that does not fit */ }
if (q.push([1, 2], 0) === 4) { /* disposed */ }
const took: boolean = q.settle(q.ticket);
if (q.pending === null) { /* disposed */ }
const left: number = q.pending === null ? 0 : q.pending;
const counts: number = q.held + q.dupes + q.reissued + q.workers + q.takeExhausted() + q.ticket;
yes<Same<typeof q.mode, "shared" | "transfer">>();
q.dispose();
void took; void left; void counts;

// ---- the worker's end ----
defineWorker((ctx) => {
  // The view follows `layout.type`.
  ctx.mpmc({ capacity: 4, words: 2 }, { onJob(view) { yes<Same<typeof view, Int32Array>>(); } });
  ctx.mpmc({ capacity: 4, words: 2, type: "i32" }, { onJob(view) { yes<Same<typeof view, Int32Array>>(); } });
  ctx.mpmc({ capacity: 4, words: 2, type: "f64" }, { onJob(view) { yes<Same<typeof view, Float64Array>>(); } });
  ctx.mpmc({ capacity: 4, words: 2 } as MpmcLayout, { onJob(view) { yes<Same<typeof view, MailboxView>>(); } });
  ctx.mpmc({ capacity: 4, words: 2, type: "f64" }, { onJob(view: Float64Array, offset: number, length: number, ticket: number) { void (view[offset]! + length + ticket); } });

  // What onJob may return: nothing, true, or either; fewer parameters are fine.
  const w: MpmcWorker = ctx.mpmc({ capacity: 4, words: 2 }, { id: 3, inflight: 2, wake: "manual", onJob: () => {} });
  ctx.mpmc({ capacity: 4, words: 2 }, { wake: "auto", onJob: () => true });
  ctx.mpmc({ capacity: 4, words: 2 }, { onJob: (view, offset) => (view[offset]! > 0 ? true : undefined) });
  ctx.mpmc({ capacity: 4, words: 2 }, { onJob(view, offset) { if (view[offset]! > 0) return true; return; } });
  function apart(view: MailboxView, offset: number): void { void view[offset]; }
  const later = (_view: MailboxView, _offset: number, _length: number, ticket: number): true => { w.done(ticket); return true; };
  ctx.mpmc({ capacity: 4, words: 2 }, { onJob: apart });
  ctx.mpmc({ capacity: 4, words: 2, type: "f64" }, { onJob: later });

  // Options and layout passed on by a wrapper.
  const wrap = (layout: MpmcLayout, options: MpmcWorkerOptions): MpmcWorker => ctx.mpmc(layout, options);
  const same: ContextMpmc = ctx.mpmc;
  void wrap; void same;

  const flags: boolean = w.attached && w.watching && w.watch();
  const calls: number = w.drain() + w.drain(1);
  w.done(0);
  w.unwatch();
  w.dispose();
  void flags; void calls;
});
