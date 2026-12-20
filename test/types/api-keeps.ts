// test/types/api-keeps.ts -- correct programs around WorkerHandle, ctx.onCanvas() and frameChannel() that compiled with the
// Worker.d.ts of 248426c, and must go on compiling. Compiled by `npm run check`, never run.
// No line here may carry an expected error. Section 7 alone names types that 248426c did not have.

import {
  defineWorker, frameChannel,
  type CanvasControl, type ConsumerFrameChannel, type FrameChannelOptions, type FrameLayout, type ProducerFrameChannel, type RawTransport, type WorkerContext,
} from "@zakkster/lite-worker";
import type { WorkerHandle } from "@zakkster/lite-worker";
import { type WorkerHandle as Handle } from "@zakkster/lite-worker";
import { WorkerHandle as Plain } from "@zakkster/lite-worker";
import type * as lw from "@zakkster/lite-worker";

type Same<A, B> = (<X>() => X extends A ? 1 : 2) extends (<X>() => X extends B ? 1 : 2) ? true : false;
const yes = <_T extends true>(): void => {};
const h = defineWorker(() => {});

// 1. WorkerHandle as a type, in each way to import it, and the calls that return the handle.
let kept: WorkerHandle | null = null;
kept = h.spawn().terminate().spawn();
export const held: { a: Handle; b: Plain; c: lw.WorkerHandle } = { a: h, b: kept, c: h };
export class Engine { readonly sim: WorkerHandle = defineWorker(() => {}).spawn(); stop(): WorkerHandle { return this.sim.terminate(); } }
export interface Named extends WorkerHandle { label: string }
export const chain = (n: Named): Named => n.spawn().terminate();
export const isHandle = (x: unknown): x is WorkerHandle => typeof x === "object" && x !== null && "spawn" in x;
yes<Same<ReturnType<typeof defineWorker>, WorkerHandle>>();

// 2. The canvas is there in the callback, also for a helper that takes a CanvasControl; the returned control does all but draw.
function draw(c: CanvasControl): void { c.canvas.width = c.width; c.frame(() => { c.canvas.getContext("2d"); }); }
defineWorker((ctx) => {
  const ctl = ctx.onCanvas((canvas, control) => { yes<Same<typeof control.canvas, OffscreenCanvas>>(); control.canvas.width = canvas.width; draw(control); }, { fps: 30 });
  const off = ctl.onResize((w, hh, dpr) => { void (w + hh + dpr); }); off();
  ctl.onVisibility((v) => { void v; }); ctl.frame((dt) => { void dt; }, { interval: 33 })();
  ctl.pause(); ctl.resume(); void (ctl.width + ctl.height + ctl.dpr); void ctl.visible;
  if (ctl.canvas) ctl.canvas.width = 2;
  void ctl.canvas?.width; void ctl.canvas!.width;
  ctx.on("stop", () => { ctl.dispose(); });
});

// 3. frameChannel: each layout, each role; `capacity` in the options only where the layout is a number.
h.frameChannel(8, { role: "consumer", capacity: 4 }).read();
h.frameChannel(8, { role: "producer", capacity: 4, count: 3, mode: "transfer" }).produce((view) => { view[0] = 1; });
h.frameChannel({ stride: 8, capacity: 4 }, { role: "consumer", count: 3, mode: "sab" }).read();
h.frameChannel({ stride: 8, capacity: 4 }, { role: "producer" }).produce((view) => { view[0] = 1; });
h.frameChannel({ bytes: 7 }, { role: "consumer" }).read();
h.frameChannel({ bytes: 7 }, { role: "producer" }).produce((view) => { view[0] = 1; });
h.frameChannel({ bytes: 7 }, { role: "consumer", capacity: 4 });
defineWorker((ctx) => {
  ctx.frameChannel(1, { role: "producer", capacity: 4 }); ctx.frameChannel({ bytes: 4 }, { role: "producer" });
  ctx.frameChannel({ stride: 1, capacity: 4 }, { role: "consumer", onFrame(view, buffer) { void (view.length + buffer.byteLength); } });
  frameChannel(ctx, 1, { role: "producer", capacity: 4 });
});

// 4. onFrame with no annotations, before and after the other keys; typed apart; on the export with a transport of one's own.
h.frameChannel(8, { role: "consumer", capacity: 4, onFrame(view, buffer) { yes<Same<typeof view, Float32Array | Uint8Array>>(); yes<Same<typeof buffer, ArrayBuffer>>(); } });
h.frameChannel(8, { role: "consumer", onFrame: (view) => { yes<Same<typeof view, Float32Array | Uint8Array>>(); }, capacity: 4 });
h.frameChannel({ bytes: 7 }, { role: "consumer", onFrame: (view) => { yes<Same<typeof view, Float32Array | Uint8Array>>(); } });
function onFrame(view: Float32Array | Uint8Array): void { void view; }
h.frameChannel(8, { role: "consumer", capacity: 4, onFrame });
const bus: RawTransport = { send() {}, onRaw() { return () => {}; } };
frameChannel(bus, 8, { role: "consumer", capacity: 4, onFrame(view) { yes<Same<typeof view, Float32Array | Uint8Array>>(); } });
frameChannel({ send(_b: ArrayBuffer | ArrayBufferView) {}, onRaw(_f: (b: ArrayBuffer | ArrayBufferView) => void) { return () => {}; } }, { bytes: 8 }, { role: "producer" });

// 5. Layouts and options held in variables: inferred, `as const`, `satisfies`, annotated, `any`, an enum.
const SIZE = { stride: 8, capacity: 64 }, SIZE_C = { stride: 8, capacity: 64 } as const, SIZE_S = { bytes: 64 } satisfies FrameLayout;
const OPT = { role: "consumer" as const, capacity: 64 }, OPT_C = { role: "consumer", capacity: 64 } as const, OPT_S = { role: "consumer", capacity: 64 } satisfies FrameChannelOptions;
const EXTRA = { role: "consumer" as const, capacity: 64, label: "x" };
enum Stride { POINT = 8 }
for (const layout of [SIZE, SIZE_C]) h.frameChannel(layout, { role: "consumer" });
h.frameChannel(SIZE_S, { role: "consumer" }); h.frameChannel(SIZE, OPT); h.frameChannel(8, OPT); h.frameChannel(8, OPT_C); h.frameChannel(8, OPT_S); h.frameChannel(8, EXTRA);
h.frameChannel(Stride.POINT, OPT); h.frameChannel(...([8, OPT_C] as const));
h.frameChannel(JSON.parse("{}"), { role: "consumer" }); h.frameChannel(8, JSON.parse("{}")); frameChannel(h, JSON.parse("{}"), { role: "producer" });
export const anyLayout = (l: FrameLayout): ConsumerFrameChannel => h.frameChannel(l, { role: "consumer" });
export const anyLayoutOut = (l: FrameLayout): ProducerFrameChannel => frameChannel(h, l, { role: "producer" });
export const some = (big: boolean, l: number | { bytes: number }): ConsumerFrameChannel => h.frameChannel(big ? l : { bytes: 16 }, { role: "consumer" });

// 6. Wrappers. Where the options are of the plain type, or `capacity` may be undefined, only the run time sees whether it is set.
export const pass = (n: number, o: FrameChannelOptions & { role: "consumer" }): ConsumerFrameChannel => h.frameChannel(n, o);
export const passOut = (t: RawTransport, n: number, o: FrameChannelOptions & { role: "producer" }): ProducerFrameChannel => frameChannel(t, n, o);
export const passBoth = (l: FrameLayout, o: FrameChannelOptions & { role: "consumer" }): ConsumerFrameChannel => h.frameChannel(l, o);
export const maybe = (n: number, capacity?: number): ConsumerFrameChannel => h.frameChannel(n, { role: "consumer", capacity });
export const spread = (n: number, o: Omit<FrameChannelOptions, "role">): ConsumerFrameChannel => h.frameChannel(n, { ...o, role: "consumer" });
export const genericStride = <N extends number>(n: N, capacity: number): ConsumerFrameChannel => h.frameChannel(n, { role: "consumer", capacity });
export const genericLayout = <L extends FrameLayout>(l: L, o: FrameChannelOptions & { role: "producer" }): ProducerFrameChannel => frameChannel(h, l, o);
export const genericOptions = <O extends FrameChannelOptions & { role: "consumer" }>(o: O): ConsumerFrameChannel => h.frameChannel({ bytes: 8 }, o);
export const args = (...a: Parameters<WorkerHandle["frameChannel"]>): ConsumerFrameChannel => h.frameChannel(...a);
interface Mine extends FrameChannelOptions { role: "producer"; label?: string }
export const own = (o: Mine): ProducerFrameChannel => h.frameChannel(8, o);
export const same: typeof frameChannel = frameChannel;
export const bound = h.frameChannel.bind(h)({ bytes: 8 }, { role: "consumer" });
export const narrow: (l: FrameLayout, o: FrameChannelOptions & { role: "consumer" }) => ConsumerFrameChannel = h.frameChannel;
export const fake = (ch: any): Pick<WorkerHandle, "frameChannel"> => ({ frameChannel: (_l: FrameLayout, _o: FrameChannelOptions) => ch });
export const inWorker = (ctx: WorkerContext, n: number, o: FrameChannelOptions & { role: "producer" }): ProducerFrameChannel => ctx.frameChannel(n, o);
yes<Same<ReturnType<WorkerHandle["frameChannel"]>, ConsumerFrameChannel>>();

// 7. A name for the returned control: a helper that does not need the canvas takes both.
import type { PendingCanvasControl } from "@zakkster/lite-worker";
function idle(c: PendingCanvasControl): void { c.pause(); if (c.canvas) c.canvas.width = 1; }
defineWorker((ctx) => { let c: PendingCanvasControl | null = null; c = ctx.onCanvas((_canvas, control) => { idle(control); }); idle(c); });

// 8. Helpers generic over a layout that is not a bare number: one for each surface and role (each needs the plain overload).
type Obj = { bytes: number } | { stride: number; capacity: number };
export const gen1 = <L extends { bytes: number }>(l: L) => h.frameChannel(l, { role: "consumer" });
export const gen2 = <L extends { stride: number; capacity: number }>(l: L) => h.frameChannel(l, { role: "producer" });
export const gen3 = <L extends Obj>(ctx: WorkerContext, c: { layout: L; count: number }) => ctx.frameChannel(c.layout, { role: "consumer", count: c.count });
export class Gen4<L extends Exclude<FrameLayout, number>> { ch: ProducerFrameChannel; constructor(ctx: WorkerContext, l: L) { this.ch = ctx.frameChannel(l, { role: "producer", count: 3 }); } }
export const gen5 = <L extends Obj>(t: RawTransport, l: L) => frameChannel(t, l, { role: "consumer", onFrame(v) { void v.length; } });
export const gen6 = <L extends Obj>(t: RawTransport, l: L) => frameChannel(t, l, { role: "producer" });
