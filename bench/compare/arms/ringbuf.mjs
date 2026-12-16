// ringbuf.js (Paul Adenot): RingBuffer, as the documentation in its index.d.ts describes it. Its README has no usage code
// (PREREG P1). The ring holds as many whole records as the mailbox lane of the same cell.
//   rb        push(record), one at a time; 0 = the ring is full
//   rb-batch  push() of up to 256 records; what did not fit is sent next
// Both pop into one array of 256 records until the ring is empty. Nothing in the library wakes a consumer, so it polls: flat out
// once per turn of the event loop, in FR in the application's own loop, where the mailbox drains too.
import { arrayType } from "../../mailbox-ab/cells.mjs";
import { libOf, onMain, shareBuffer } from "./index.mjs";

const BATCH = 256;

function share(env, cell, main, use) {
  const { RingBuffer } = libOf(env, "ringbuf"), View = arrayType(cell);
  return shareBuffer(env, main, () => RingBuffer.getStorageForCapacity(cell.capacity * cell.n, View), (sab) => use(new RingBuffer(sab, View)));
}

function consumer(env, cell, onRecord) {
  const n = cell.n, out = new (arrayType(cell))(BATCH * n);
  let ring = null, over = false;
  function drain() {
    let got = 0;
    while ((got = ring.pop(out)) !== 0) for (let off = 0; off < got; off += n) onRecord(out, off, n);
  }
  function poll() {
    if (over) return;
    drain();
    env.turn(poll);
  }
  const paced = cell.load === "paced";
  const end = {
    ready: share(env, cell, onMain(env, false), (r) => { ring = r; if (!paced) env.turn(poll); }),
    dispose() { over = true; }
  };
  if (paced) end.tick = drain;
  return end;
}

// Only whole records go in and the consumer takes out all there is, or 256 records, so the free space is always a whole number of
// records and one record fits or does not. A user relies on that and needs no availableWrite() before each push. A number
// between 0 and n would be a torn record: an error, not a refusal.
function one(env, cell) {
  let ring = null;
  const buf = new (arrayType(cell))(cell.n);
  return {
    buf, off: 0,
    ready: share(env, cell, onMain(env, true), (r) => { ring = r; }),
    push(n) {
      const got = ring.push(buf);
      if (got === n) return true;
      if (got === 0) return false;
      throw new Error("ringbuf.js took " + got + " of the " + n + " elements of a record");
    },
    dispose() {}
  };
}

// buf[gone .. off) is accepted and not yet in the ring. The record that fills the batch is taken only when all of it is in the
// ring: until then push() says false and keeps the rest, so nothing is sent twice and nothing is copied to the front.
function batch(env, cell) {
  let ring = null, gone = 0, full = false;
  const size = BATCH * cell.n, buf = new (arrayType(cell))(size);
  function send(to) {                     // true: nothing is left
    gone += ring.push(buf, to - gone, gone);
    return gone === to;
  }
  return {
    buf, off: 0,
    ready: share(env, cell, onMain(env, true), (r) => { ring = r; }),
    push(n) {
      const to = this.off + n;
      if (to < size) { this.off = to; return true; }
      full = !send(to);
      if (full) return false;
      this.off = gone = 0;
      return true;
    },
    // The end of a producer's turn: a part batch goes out, or in FR it would wait for the next 4 ms. Not after a refusal: the
    // ring was full a moment ago, and its user would not try again before the next turn either.
    flush() { if (this.off !== gone && !full && send(this.off)) this.off = gone = 0; },
    // No record comes after this. Records that push() accepted may still wait for room; the refused one is not among them.
    async finish() {
      let left = -1, t = env.now();
      while (this.off !== gone && !send(this.off)) {
        if (gone !== left) { left = gone; t = env.now(); }
        if (env.now() - t > env.stallMs) throw new Error("no progress for " + env.stallMs + " ms: the last batch does not fit into the ring");
        await new Promise((r) => env.turn(r));
      }
      this.off = gone = 0;
    },
    dispose() {}
  };
}

function ringArm(name, producer) {
  return { name, lib: "ringbuf", bounded: true, transport: "raw", slow: false, nodeOnly: false, supports(cell) { return cell.slotWords === 0; }, consumer, producer };
}
export const arms = { "rb": ringArm("rb", one), "rb-batch": ringArm("rb-batch", batch) };
