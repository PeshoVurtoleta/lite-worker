// test/torture/mb-layout.mjs -- the ONLY test-side copy of the mailbox layout.
//
// Mirrors the LAYOUT comment above makeMailbox in Worker.js (decisions/0002
// M-03, decisions/0003 T-01). The torture drives a live lane's SAB through
// these words directly (L3 wrap, the C3 / C3c controls), and M3's conformance
// step checks them against a live lane (the T8 precedent), so a layout change
// fails in one place: HEAD, TAIL, HEADC, ARMED and STATE by what they do, GEN,
// CAP, W, TYPE, SLOTS, SLOT_BYTES and POS_BITS by value; FBN only has to read 0.
//
// A slab lane (`slotWords` >= 1) has one slot per record of the ring. Its record
// is the fixed words and then the length, so W is words + 1. The slab starts where
// a fixed lane with that W would end, and has a 128 B trailing gap of its own. One
// slot is not rounded: SLOT_BYTES is exactly slotWords elements.
//
// Int32 word indices. The three header lines sit 128 B (32 words) apart.

export const HEAD = 0;        // consumer line: next position to read
export const TAIL = 32;       // producer line: next position to write (the publish)
export const FBN = 33;        // fallback record count, stored at the switch to the SAB
export const HEADC = 34;      // the producer's copy of HEAD, re-read when it shows no free slot
export const GEN = 64;        // cold line: generation, 1 at construction
export const STATE = 65;      // 0 live, 1 retired
export const CAP = 66;        // capacity in records (a power of two)
export const W = 67;          // words per record; on a slab lane the length is the last one
export const TYPE = 68;       // 0 i32, 1 f64
export const SLOTS = 69;      // slab slots: CAP on a slab lane (0: no slab)
export const SLOT_BYTES = 70; // bytes per slab slot (0: no slab)
export const POS_BITS = 71;   // bit 0: the producer can wrap at 2^30; bit 1: so can the consumer that attached
export const ARMED = 72;      // nonzero while a consumer waits on TAIL; push() loads it

export const PAYLOAD = 384;   // payload byte offset
export const HDR_WORDS = 96;  // the three 128 B header lines as Int32 words

export const roundUp128 = (x) => (x + 127) & ~127;
export const eltOf = (type) => (type === "f64" ? 8 : 4);
export const typeCode = (type) => (type === "f64" ? 1 : 0);

/** Lane stride in bytes with SLOTS = 0: header, payload, 128 B trailing gap. */
export function stride(cap, w, type) {
  return PAYLOAD + roundUp128(cap * w * eltOf(type)) + 128;
}

/** Bytes of one slab slot: SLOT_BYTES. */
export const slotBytes = (type, slotWords) => slotWords * eltOf(type);

/** Byte offset of slot 0. `words` is the layout's, without the length. */
export const slabAt = (cap, words, type) => stride(cap, words + 1, type);

/** Stride in bytes of a slab lane: a fixed lane of words + 1, the slots, 128 B trailing gap. */
export function slabStride(cap, words, type, slotWords) {
  return slabAt(cap, words, type) + roundUp128(cap * slotBytes(type, slotWords)) + 128;
}

/** The header words of a lane SAB. */
export function hdr(sab) {
  return new Int32Array(sab, 0, HDR_WORDS);
}

/** Payload element index of the record at position `pos`. */
export function elemOf(pos, cap, w) {
  return (pos & (cap - 1)) * w;
}

/** Element index, from slot 0, of the slot of the record at position `pos`. */
export function slotOf(pos, cap, slotWords) {
  return (pos & (cap - 1)) * slotWords;
}

/**
 * Write HEAD then TAIL = pos. Only while both sides are idle (L3, C3, C3c).
 * HEADC is NOT written: the producer's copy keeps its old value (0 on a fresh
 * lane), so a start right before the wrap sits far past a stale copy. push()
 * has to re-read HEAD there; that is what L3 and C3c test. Seeding HEADC here
 * would hide a push() that does not. A lane of two new ends has positions in
 * [0, 2^30) only; after oldRange() it has every Int32.
 */
export function setPositions(i32, pos) {
  Atomics.store(i32, HEAD, pos | 0);
  Atomics.store(i32, TAIL, pos | 0);
}

/**
 * Make every lane of this transport end run on 32-bit positions, as one with an
 * end up to 1.7.0 does: word 71 of each offer reads 0 before the consumer looks
 * at it. Call it on either end, before any mailbox() on that end. The posting
 * end clears the word before the offer goes out, the receiving end in a listener
 * that runs before the mailbox's own. Returns t.
 */
export function oldRange(t) {
  const clear = (d) => { if (d && d.sab) Atomics.store(new Int32Array(d.sab, 0, HDR_WORDS), POS_BITS, 0); };
  const post = t.post;
  t.post = function (type, d, ...rest) {
    if (type === "lw:mb:sab") clear(d);
    return post.call(t, type, d, ...rest);
  };
  if (t.post === post) throw new Error("oldRange: post() of this transport cannot be replaced");
  t.on("lw:mb:sab", clear);
  return t;
}

/** True when both ends agreed on 30-bit positions. Read it before a seed: 71 = 0 means 32 bits. */
export const newRange = (i32) => (Atomics.load(i32, POS_BITS) & 2) !== 0;

/** The position n records after pos (n may be negative). */
export const step = (pos, n, old) => (old ? (pos + n) | 0 : (pos + n) & 0x3FFFFFFF);

/** Records from position `from` to position `to`. */
export const dist = (to, from, old) => (old ? (to - from) | 0 : (to - from) & 0x3FFFFFFF);

/** Did TAIL pass the wrap since it was `start` (> 0, less than one round ago)? */
export const crossed = (tail, start, old) => (old ? tail < 0 : tail >= 0 && tail < start);
