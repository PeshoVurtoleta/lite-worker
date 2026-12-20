// test/types/api-types.ts -- what the typings refuse around WorkerHandle, ctx.onCanvas() and frameChannel(). Compiled by
// `npm run check`, never run. The line after a @ts-expect-error comment must not compile: tsc reports the comment itself
// (TS2578) once it does. Each comment says which call it is about; keep the refused call on one line, so that no other
// error can hide there.

import { defineWorker, frameChannel, type CanvasControl, type FrameChannelOptions, type FrameLayout, type RawTransport } from "@zakkster/lite-worker";
import { WorkerHandle } from "@zakkster/lite-worker";
import * as lw from "@zakkster/lite-worker";

const h: WorkerHandle = defineWorker(() => {});
declare const bus: RawTransport;

// ---- WorkerHandle is a type: the module has no such export (V28) ----
// @ts-expect-error instanceof WorkerHandle
export const test1 = (x: object): boolean => x instanceof WorkerHandle;
// @ts-expect-error WorkerHandle as a value
export const test2 = WorkerHandle;
// @ts-expect-error WorkerHandle as a property of the module
export const test3 = lw.WorkerHandle;
// @ts-expect-error a class that extends WorkerHandle
export class Sub extends WorkerHandle {}

// ---- the control that onCanvas() returns has no canvas yet (V17) ----
defineWorker((ctx) => {
  const ctl = ctx.onCanvas(() => {});
  // @ts-expect-error canvas.width on the returned control
  void ctl.canvas.width;
  // @ts-expect-error the returned canvas as an OffscreenCanvas
  const c: OffscreenCanvas = ctl.canvas; void c;
  // @ts-expect-error the returned control as a CanvasControl, whose canvas is never null
  const whole: CanvasControl = ctl; void whole;
  // @ts-expect-error canvas is read-only on the returned control
  ctl.canvas = null;
});

// ---- a bare stride number needs `capacity` in the options (V40) ----
// @ts-expect-error handle.frameChannel(), consumer, no capacity
h.frameChannel(8, { role: "consumer" });
// @ts-expect-error handle.frameChannel(), producer, no capacity
h.frameChannel(8, { role: "producer" });
// @ts-expect-error frameChannel(), consumer, no capacity
frameChannel(bus, 8, { role: "consumer" });
// @ts-expect-error frameChannel(), producer, no capacity
frameChannel(bus, 8, { role: "producer" });
defineWorker((ctx) => {
  // @ts-expect-error ctx.frameChannel(), consumer, no capacity
  ctx.frameChannel(8, { role: "consumer" });
  // @ts-expect-error ctx.frameChannel(), producer, no capacity
  ctx.frameChannel(8, { role: "producer" });
});
// @ts-expect-error no capacity beside an onFrame without annotations
h.frameChannel(8, { role: "consumer", count: 3, onFrame(view) { void view.length; } });
// @ts-expect-error a stride only known as a number
export const anyStride = (n: number) => h.frameChannel(n, { role: "consumer" });
// @ts-expect-error a stride of a type parameter
export const genericStride = <N extends number>(n: N) => h.frameChannel(n, { role: "consumer" });
const BARE = { role: "consumer", count: 2 } as const;
// @ts-expect-error options in a variable, no capacity
h.frameChannel(8, BARE);

// ---- still refused, as before ----
// @ts-expect-error a misspelt option beside a stride number
h.frameChannel(8, { role: "consumer", capacity: 4, cuont: 3 });
// @ts-expect-error a misspelt option beside a { bytes } layout
h.frameChannel({ bytes: 8 }, { role: "consumer", cuont: 3 });
// @ts-expect-error a misspelt option, frameChannel()
frameChannel(bus, { bytes: 8 }, { role: "producer", cuont: 3 });
// @ts-expect-error an option in the layout
h.frameChannel({ bytes: 8, count: 3 }, { role: "consumer" });
// @ts-expect-error a { stride } layout without capacity
h.frameChannel({ stride: 8 }, { role: "consumer" });
// @ts-expect-error a capacity that is no number
h.frameChannel(8, { role: "consumer", capacity: "4" });
// @ts-expect-error options without role
h.frameChannel(8, { capacity: 4 });
// @ts-expect-error role only known as one of the two
export const anyRole = (l: FrameLayout, o: FrameChannelOptions) => h.frameChannel(l, o);
// @ts-expect-error a layout that is a string
h.frameChannel("8", { role: "consumer", capacity: 4 });
// @ts-expect-error a layout that is null
h.frameChannel(null, { role: "consumer", capacity: 4 });
// @ts-expect-error an onFrame for another array type
h.frameChannel(8, { role: "consumer", capacity: 4, onFrame(view: Int32Array) { void view; } });
