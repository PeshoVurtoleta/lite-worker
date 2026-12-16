// sabcom (Ivan Zakharchanka): createBuffer(65536) and open(), as its README's examples: the worker uses writeSync() and readSync(),
// the main thread awaits write() and read(); in another example it calls writeSync() there too.
//   sab             one record per message
//   sab-batch       256 records per message; flush() sends a part batch at the end of a producer's turn
//   sab-sync        sab with writeSync() on the main thread, main -> worker only: Node allows it, a page does not (PREREG P3)
//   sab-sync-batch  sab-batch with the same
// A channel holds at most 256 messages each way, whatever the buffer's size. A full one makes writeSync() block and write() wait,
// 5 s at most (the library's default), so these ends never refuse a record: they are bounded, and push() is never false.
// A writer can also miss its wake-up: the library looks at the free space and loads the read counter again to wait on it, and a reader that empties
// the ring between the two wakes nobody any more. Then the write fails after the 5 s, with an empty ring, and the run is invalid: rare, and the
// library's own.
import { libOf, onMain, shareBuffer } from "./index.mjs";

const BUFFER = 65536, BATCH = 256;
const TURN = 1024;                        // messages per turn of the event loop: the harness needs its timers
// How long a read waits (PREREG P2, P3). A blocked worker answers the harness only between two reads, so until the first message has
// arrived the wait is short. After it the limit also applies between two segments of one message, so it is far above the longest pause a
// healthy producer makes; at the end nobody waits for it, because finish() closes the channel and that wakes the reader.
const FIRST = { timeout: 20 }, WAIT = { timeout: 250 };

function open(env, main, use) {
  const lib = libOf(env, "sabcom");
  return shareBuffer(env, main, () => lib.createBuffer(BUFFER), (sab) => use(lib.open(sab), sab));
}

function sabArm(name, batch, sync) {
  return {
    name, lib: "sabcom", bounded: true, transport: "raw", slow: false, nodeOnly: sync, dirs: sync ? ["mw"] : ["mw", "wm"],
    supports(cell) { return cell.slotWords === 0 && cell.type === "i32"; },     // its views are aligned to 4 bytes, not to 8

    consumer(env, cell, onRecord) {
      const main = onMain(env, false), n = cell.n;
      let ch = null, shared = null, all = null, wait = FIRST, closed = false;
      // A read ended without a message. true: read again. The library looks into the ring first and at the peer's "closed" second, and the
      // last message can come between the two, so only the second "closed" says that the ring is empty. Anything else is an error, also
      // "... waiting for segment" and "... while receiving message": the message it had begun is lost then.
      // Records that are missing when the reader stops never arrive, and side.mjs makes the run invalid.
      function again(e) {
        if (e.message === "Read timeout") return true;
        if (e.message !== "Peer channel is closed" && e.message !== "Channel is closed") throw e;
        const first = !closed;
        closed = true;
        return first;
      }
      // A message is a view into the shared buffer, valid until the next call, so one Int32Array over all of it reads every message:
      // what a careful user does. Where a message wraps, the library gives a copy of its own, and that one needs a view.
      function take(bytes) {
        wait = WAIT;
        const mine = bytes.buffer === shared, words = mine ? all : new Int32Array(bytes.buffer);
        const from = mine ? bytes.byteOffset >> 2 : 0, len = bytes.length >> 2;
        if (!batch) onRecord(words, from, len);
        else for (let off = 0; off < len; off += n) onRecord(words, from + off, n);
      }
      function readSync() {
        for (let i = 0; i < TURN; i++) {
          let bytes;
          try { bytes = ch.readSync(wait); } catch (e) { if (again(e)) break; return; }
          take(bytes);
        }
        env.turn(readSync);
      }
      async function read() {
        for (;;) {
          for (let i = 0; i < TURN; i++) {
            let bytes;
            try { bytes = await ch.read(wait); } catch (e) { if (again(e)) break; return; }
            take(bytes);
          }
          await new Promise((r) => env.turn(r));
        }
      }
      // readSync() on the main thread would run in Node and throw in a page: checks/ab.mjs sees it only with --playwright.
      return {
        ready: open(env, main, (channel, sab) => { ch = channel; shared = sab; all = new Int32Array(sab); env.turn(main ? read : readSync); }),
        dispose() { if (ch !== null) ch.close(); }           // ends a loop that still runs: the next reads say "closed"
      };
    },

    producer(env, cell) {
      const main = onMain(env, true), awaited = main && !sync, size = (batch ? BATCH : 1) * cell.n;
      const buf = new Int32Array(size), bytes = new Uint8Array(buf.buffer);
      let ch = null;
      // Both copy into the ring before they are done, and the caller awaits, so one array serves every message.
      const send = awaited ? (data) => ch.write(data) : (data) => { ch.writeSync(data); return true; };
      const end = {
        buf, off: 0, awaited,
        ready: open(env, main, (channel) => { ch = channel; }),
        push: batch
          ? function (n) {
            this.off += n;
            if (this.off < size) return true;
            this.off = 0;
            return send(bytes);
          }
          : function () { return send(bytes); },
        finish() { ch.close(); },         // nothing more comes: wakes the reader, which reads what is left
        dispose() { if (ch !== null) ch.close(); }
      };
      if (batch) end.flush = function () {
        const used = this.off;
        if (used === 0) return undefined;
        this.off = 0;
        return send(bytes.subarray(0, used * 4));
      };
      return end;
    }
  };
}
export const arms = {
  "sab": sabArm("sab", false, false), "sab-batch": sabArm("sab-batch", true, false),
  "sab-sync": sabArm("sab-sync", false, true), "sab-sync-batch": sabArm("sab-sync-batch", true, true)
};
