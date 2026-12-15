// test/types/mailbox-keeps.ts -- correct programs that compiled before the mailbox typings followed `layout.type` and
// `layout.words` (the Worker.d.ts of dcc4f35), and must go on compiling. Compiled by `npm run check`, never run.
// No line here may carry an expected error. A new way to write a correct lane goes into this file.

import {
  defineWorker, mailbox,
  type ContextMailbox, type MailboxConsumer, type MailboxConsumerOptions, type MailboxLayout, type MailboxProducer,
  type MailboxSlabConsumerOptions, type MailboxSlabLayout, type MailboxSlabProducer, type MailboxTransport, type MailboxView,
} from "@zakkster/lite-worker";

const h = defineWorker(() => {});
const keep = new Float64Array(64), ints = new Int32Array(64);

// 1. A callback with no types, on each kind of lane, as a method and as an arrow.
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord(view, offset) { const x: number = view[offset]!; void x; } });
h.mailbox({ capacity: 4, words: 1, type: "i32" }, { role: "consumer", onRecord: (view, offset) => { ints.set(view.subarray(offset, offset + 1)); } });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view, offset) { keep.set(view.subarray(offset, offset + 1)); } });
h.mailbox({ capacity: 4, slotWords: 8 }, { role: "consumer", onRecord(view, offset, length) { keep.set(view.subarray(offset, offset + length)); } });
h.mailbox({ capacity: 4, words: 2, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view, offset, length, meta, metaOffset) { keep.set(view.subarray(offset, offset + length)); void meta[metaOffset]; } });

// 2. A callback that takes fewer arguments, or none.
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord() {} });
h.mailbox({ capacity: 4, slotWords: 8, type: "f64" }, { role: "consumer", onRecord(view) { void view.length; } });

// 3. A callback typed with the union, inline and declared apart, on lanes of both types.
function onAny(view: MailboxView, offset: number): void { void view[offset]; }
function onAnySlab(view: MailboxView, offset: number, length: number, meta: MailboxView, metaOffset: number): void { void (view[offset]! + length + meta[metaOffset]!); }
h.mailbox({ capacity: 4, words: 1 }, { role: "consumer", onRecord: onAny });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord: onAny });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: Int32Array | Float64Array, offset: number) { void view[offset]; } });
h.mailbox({ capacity: 4, words: 1, slotWords: 8, type: "f64" }, { role: "consumer", onRecord: onAnySlab });
h.mailbox({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", onRecord(view: ArrayLike<number>, offset: number) { void view[offset]; } });

// 4. Layouts held in a variable: inferred, `as const`, `satisfies`, and annotated.
const FIXED = { capacity: 64, words: 2 };
const F64 = { capacity: 64, words: 2, type: "f64" } as const;
const SAT = { capacity: 64, words: 2, type: "f64" } satisfies MailboxLayout;
const ANNOTATED: MailboxLayout = { capacity: 64, words: 2, type: "f64" };
const SLAB = { capacity: 64, words: 1, slotWords: 512 };
const SLAB0 = { capacity: 64, words: 0, slotWords: 512 };
const SLAB_ANNOTATED: MailboxSlabLayout = { capacity: 64, words: 1, slotWords: 512, type: "f64" };
for (const layout of [FIXED, F64, SAT, ANNOTATED]) h.mailbox(layout, { role: "producer" }).push(ints, 0);
h.mailbox(FIXED, { role: "consumer", onRecord(view, offset) { void view[offset]; } });
h.mailbox(F64, { role: "consumer", onRecord(view, offset) { void view[offset]; } });
h.mailbox(SAT, { role: "consumer", onRecord: onAny });
h.mailbox(ANNOTATED, { role: "consumer", onRecord: onAny });
h.mailbox(ANNOTATED, { role: "consumer", onRecord(view, offset) { const f = view as Float64Array; void f[offset]; } });
h.mailbox(SLAB_ANNOTATED, { role: "consumer", onRecord: onAnySlab });

// A layout that arrives as `any`: in a message (a worker body cannot see a module constant), or from JSON.
defineWorker((ctx) => {
  ctx.mailbox(ANNOTATED, { role: "consumer", onRecord: onAny });
  ctx.mailbox(SLAB_ANNOTATED, { role: "consumer", onRecord: onAnySlab });
  ctx.on("open", (layout: any) => { ctx.mailbox(layout, { role: "consumer", onRecord(view, offset) { const f = view as Float64Array; void f[offset]; } }); });
  ctx.on("open2", (layout: any) => { ctx.mailbox(layout, { role: "consumer", onRecord(view, offset) { if (view instanceof Float64Array) void view.subarray(offset, offset + 1); } }); });
});
h.mailbox(JSON.parse("{}"), { role: "consumer", onRecord(view, offset) { const f = view as Float64Array; void f[offset]; } });
mailbox(h, JSON.parse("{}"), { role: "consumer", onRecord(view, offset) { const f = view as Float64Array; void f[offset]; } });

// 5. Options held in a variable, or built by a function.
const OPTS: MailboxConsumerOptions = { role: "consumer", onRecord: onAny };
const SLAB_OPTS: MailboxSlabConsumerOptions = { role: "consumer", wake: "manual", onRecord: onAnySlab };
h.mailbox(FIXED, OPTS);
h.mailbox(F64, OPTS);
h.mailbox({ capacity: 4, words: 1, type: "f64" }, OPTS);
h.mailbox(SLAB, SLAB_OPTS);
h.mailbox({ capacity: 4, words: 1, slotWords: 8, type: "f64" }, SLAB_OPTS);

// 6. A wrapper that passes layout and options on, and one whose `type` is chosen at run time.
export function lane(t: MailboxTransport, layout: MailboxLayout, options: MailboxConsumerOptions): MailboxConsumer { return mailbox(t, layout, options); }
export function slabLane(t: MailboxTransport, layout: MailboxSlabLayout, options: MailboxSlabConsumerOptions): MailboxConsumer { return mailbox(t, layout, options); }
export function either(type: "i32" | "f64"): MailboxConsumer { return h.mailbox({ capacity: 4, words: 1, type }, { role: "consumer", onRecord: onAny }); }
export function maybe(type?: "i32" | "f64"): MailboxConsumer { return h.mailbox({ capacity: 4, words: 1, type }, { role: "consumer", onRecord: onAny }); }

// 7. pushSlab() with five arguments on every slab lane.
const p0 = h.mailbox({ capacity: 4, slotWords: 8 }, { role: "producer" });
const p00 = h.mailbox({ capacity: 4, words: 0, slotWords: 8 }, { role: "producer" });
const p2 = h.mailbox({ capacity: 4, words: 2, slotWords: 8 }, { role: "producer" });
for (const p of [p0, p00, p2]) p.pushSlab(ints, 0, 3, ints, 4);

// 8. pushSlab() with three arguments: `words` left out, 0, or only known as a number (SLAB0 has 0).
p0.pushSlab(ints, 0, 3);
p00.pushSlab(ints, 0, 3);
h.mailbox(SLAB0, { role: "producer" }).pushSlab(ints, 0, 3);
export function anyWords(words: number): 0 | 1 | 3 | 4 | 5 { return h.mailbox({ capacity: 4, words, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 3); }
export function genericWords<N extends number>(words: N): 0 | 1 | 3 | 4 | 5 { return h.mailbox({ capacity: 4, words, slotWords: 8 }, { role: "producer" }).pushSlab(ints, 0, 3, ints, 4); }

// 9. Ends stored under their plain names, and handed to a function.
const stored: MailboxSlabProducer[] = [p0, p00, p2];
const fixed: MailboxProducer = h.mailbox({ capacity: 4, words: 1 }, { role: "producer" });
export function send(p: MailboxSlabProducer): number { return p.pushSlab(ints, 0, 3, ints, 4); }
send(p0); send(p00); send(p2); void stored; void fixed.push(ints, 0);
let later: MailboxSlabProducer | null = null;
later = h.mailbox({ capacity: 4, words: 2, slotWords: 8 }, { role: "producer" }); void later;

// 10. A hand-written end in a test, and a stand-in for ctx.mailbox.
export const fake: Pick<MailboxSlabProducer, "pushSlab"> = { pushSlab(_s: ArrayLike<number>, _o: number, _l: number, _m?: ArrayLike<number>, _mo?: number) { return 0; } };
export const same: typeof mailbox = mailbox;
defineWorker((ctx) => {
  const mb: ContextMailbox = ctx.mailbox;
  const out = mb({ capacity: 4, words: 1, type: "f64" }, { role: "producer" });
  mb({ capacity: 4, words: 1, type: "f64" }, { role: "consumer", id: 1, onRecord(view, offset) { if (out.push(view, offset) !== mb.OK) return; } });
});
