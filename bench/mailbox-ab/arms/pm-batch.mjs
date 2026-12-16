// Many records in one fresh typed array, filled in place and transferred: 256, or 16 full-size slab records. A slab record
// has its length in the word before it, because records of different sizes are what a slab lane is for.
// flush() sends a part batch as a copy of exactly its size and keeps the big array; side.mjs calls it at the end of
// every pump turn. Flat out a turn is a whole number of batches, so only FR and the last turn send a part.
import { arrayType } from "../cells.mjs";

export const arms = {
  "pm-batch": {
    name: "pm-batch", bounded: false, transport: "raw", slow: false, nodeOnly: false,
    supports() { return true; },

    consumer(env, cell, onRecord) {
      const n = cell.n;
      env.port.onmessage(cell.slotWords === 0
        ? (batch) => { for (let off = 0; off < batch.length; off += n) onRecord(batch, off, n); }
        : (batch) => {
          for (let at = 0; at < batch.length;) {
            const len = batch[at];
            onRecord(batch, at + 1, len);
            at += len + 1;
          }
        });
      return { ready() { return true; }, dispose() {} };
    },

    producer(env, cell) {
      const port = env.port, View = arrayType(cell), head = cell.slotWords === 0 ? 0 : 1;
      const size = (cell.n > 64 ? 16 : 256) * (cell.n + head);
      const end = {
        buf: new View(size), off: head,   // off: where the next record goes, behind its length
        ready() { return true; },
        push: head === 0
          ? function (n) {
            const off = this.off + n;
            if (off < size) this.off = off; else post();
            return true;
          }
          : function (n) {
            const off = this.off;
            this.buf[off - 1] = n;
            if (off + n < size) this.off = off + n + 1; else post();
            return true;
          },
        flush() {
          const used = this.off - head;
          if (used === 0) return;
          const part = this.buf.slice(0, used);
          port.post(part, [part.buffer]);
          this.off = head;
        },
        dispose() {}
      };
      function post() {
        const batch = end.buf;
        port.post(batch, [batch.buffer]);
        end.buf = new View(size);
        end.off = head;
      }
      return end;
    }
  }
};
