// test/types/mailbox-types.ts -- what the mailbox typings accept and refuse since the view follows `layout.type` and the
// last two arguments of pushSlab() follow `layout.words`. Compiled by `npm run check`, never run.
// The line after a @ts-expect-error comment must not compile: tsc reports the comment itself (TS2578) once it does.
// Each comment says which call it is about; keep the refused call on one line, so that no other error can hide there.

import {
  defineWorker, mailbox, type MailboxConsumerOptions, type MailboxLayout, type MailboxMeta, type MailboxSlabConsumerOptions, type MailboxSlabProducer, type MailboxView,
} from "@zakkster/lite-worker";

const h = defineWorker(() => {});
const ints = new Int32Array(64);
type Same<A, B> = (<X>() => X extends A ? 1 : 2) extends (<X>() => X extends B ? 1 : 2) ? true : false;
const yes = <_T extends true>(): void => {};

// ---- the view of a fixed lane (V39) ----
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord: (view: Float64Array, offset: number) => { void view[offset]; } });
h.mailbox({ capacity: 4, words: 1, type: "i32" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view) { yes<Same<typeof view, Float64Array>>(); } });
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord(view) { yes<Same<typeof view, Int32Array>>(); } });
h.mailbox({ capacity: 4, words: 1 } as MailboxLayout, { role: "consumer", onRecord(view) { yes<Same<typeof view, MailboxView>>(); } });

// @ts-expect-error an Int32Array callback on an f64 lane
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
// @ts-expect-error the same as an arrow
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord: (view: Int32Array, offset: number) => { void view[offset]; } });
// @ts-expect-error a Float64Array callback on an i32 lane
h.mailbox({ capacity: 4, words: 1, type: "i32" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
// @ts-expect-error a Float64Array callback on a lane with no `type` (i32)
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
// @ts-expect-error a Float64Array callback where `type` is only known as one of the two
h.mailbox({ capacity: 4, words: 1 } as MailboxLayout, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });

// ---- options held apart from the layout ----
const f64Opts: MailboxConsumerOptions<"f64"> = { role: "consumer", onRecord(view, offset) { yes<Same<typeof view, Float64Array>>(); void offset; } };
h.mailbox({ capacity: 4, words: 1, type: "f64" }, f64Opts);
// @ts-expect-error f64 options on a lane with no `type` (i32)
h.mailbox({ capacity: 4, words: 1 }, f64Opts);
const f64Slab: MailboxSlabConsumerOptions<"f64"> = { role: "consumer", onRecord(view) { yes<Same<typeof view, Float64Array>>(); } };
h.mailbox({ capacity: 4, slotWords: 8, type: "f64" }, f64Slab);
// @ts-expect-error f64 options on a slab lane with no `type` (i32)
h.mailbox({ capacity: 4, slotWords: 8 }, f64Slab);
// @ts-expect-error f64 options on an i32 lane
h.mailbox({ capacity: 4, words: 1, type: "i32" }, f64Opts);

// ---- the view and the fixed elements of a slab lane ----
h.mailbox({ capacity: 4, words: 1, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number, length: number, meta: Float64Array, metaOffset: number) { void (view[offset]! + length + meta[metaOffset]!); } });
h.mailbox({ capacity: 4, slotWords: 8 }, { role: "consumer", onRecord(view, _offset, _length, meta) { yes<Same<typeof view, Int32Array>>(); yes<Same<typeof meta, Int32Array>>(); } });
// @ts-expect-error an Int32Array payload on an f64 slab lane
h.mailbox({ capacity: 4, words: 1, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
// @ts-expect-error Int32Array fixed elements on an f64 slab lane
h.mailbox({ capacity: 4, words: 1, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(_view: Float64Array, _offset: number, _length: number, meta: Int32Array) { void meta[0]; } });

// ---- the same on the other two surfaces: mailbox() and ctx.mailbox() ----
mailbox(h, { capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
mailbox(h, { capacity: 4, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
mailbox(h, { capacity: 4, words: 1 }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
mailbox(h, { capacity: 4, slotWords: 8 }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
mailbox(h, { capacity: 4, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 2);
// @ts-expect-error mailbox(): f64 options on a lane with no `type` (i32)
mailbox(h, { capacity: 4, words: 1 }, f64Opts);
// @ts-expect-error mailbox(): f64 options on a slab lane with no `type` (i32)
mailbox(h, { capacity: 4, slotWords: 8 }, f64Slab);
// @ts-expect-error mailbox(): an Int32Array callback on an f64 lane
mailbox(h, { capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
// @ts-expect-error mailbox(): an Int32Array callback on an f64 slab lane
mailbox(h, { capacity: 4, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
// @ts-expect-error mailbox(): pushSlab() without the fixed elements, words 1
mailbox(h, { capacity: 4, words: 1, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 2);
defineWorker((ctx) => {
  ctx.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
  ctx.mailbox({ capacity: 4, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Float64Array, offset: number) { void view[offset]; } });
  ctx.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
  ctx.mailbox({ capacity: 4, slotWords: 8 }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
  ctx.mailbox({ capacity: 4, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 2);
  // @ts-expect-error ctx.mailbox(): f64 options on a lane with no `type` (i32)
  ctx.mailbox({ capacity: 4, words: 1 }, f64Opts);
  // @ts-expect-error ctx.mailbox(): f64 options on a slab lane with no `type` (i32)
  ctx.mailbox({ capacity: 4, slotWords: 8 }, f64Slab);
  // @ts-expect-error ctx.mailbox(): an Int32Array callback on an f64 lane
  ctx.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
  // @ts-expect-error ctx.mailbox(): an Int32Array callback on an f64 slab lane
  ctx.mailbox({ capacity: 4, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view: Int32Array, offset: number) { void view[offset]; } });
  // @ts-expect-error ctx.mailbox(): pushSlab() without the fixed elements, words 1
  ctx.mailbox({ capacity: 4, words: 1, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 2);
});

// ---- pushSlab() and `words` (V37) ----
const one = h.mailbox({ capacity: 4, words: 1, slotWords: 8 }, { role: "producer" });
one.pushSlab(ints, 0, 2, ints, 4);
// @ts-expect-error the fixed elements left out, words 1
one.pushSlab(ints, 0, 2);
// @ts-expect-error `meta` without `metaOffset`
one.pushSlab(ints, 0, 2, ints);
const CONST = { capacity: 64, words: 3, slotWords: 512 } as const;
// @ts-expect-error the fixed elements left out, words 3 from an `as const` layout
h.mailbox(CONST, { role: "producer" }).pushSlab(ints, 0, 2);
const none = h.mailbox({ capacity: 4, slotWords: 8 }, { role: "producer" });
none.pushSlab(ints, 0, 2);
// @ts-expect-error half of the pair on a lane with `words` 0
none.pushSlab(ints, 0, 2, ints);
yes<Same<MailboxMeta<0>, MailboxMeta>>();
export const typed: MailboxSlabProducer<1> = one;

// ---- still refused, as before ----
// @ts-expect-error an unknown layout key
h.mailbox({ capacity: 4, words: 1, stride: 2 }, { role: "consumer", onRecord() {} });
// @ts-expect-error an unknown element type
h.mailbox({ capacity: 4, words: 1, type: "u8" }, { role: "consumer", onRecord() {} });
// @ts-expect-error a fixed lane without `words`
h.mailbox({ capacity: 4 }, { role: "consumer", onRecord() {} });
// @ts-expect-error a consumer without onRecord
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer" });
// @ts-expect-error push() on a slab lane
h.mailbox({ capacity: 4, slotWords: 8 }, { role: "producer" }).push(ints, 0);
