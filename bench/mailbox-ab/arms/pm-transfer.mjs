// postMessage(view, [view.buffer]): a fresh typed array per record, filled in place, so nothing is copied.
import { arrayType } from "../cells.mjs";

export const arms = {
  "pm-transfer": {
    name: "pm-transfer", bounded: false, transport: "raw", slow: false, nodeOnly: false,
    supports() { return true; },

    consumer(env, cell, onRecord) {
      env.port.onmessage((view) => { onRecord(view, 0, view.length); });
      return { ready() { return true; }, dispose() {} };
    },

    producer(env, cell) {
      const port = env.port, View = arrayType(cell);
      return {
        buf: new View(cell.n), off: 0,
        ready() { return true; },
        push(n) {
          const view = this.buf;
          port.post(view, [view.buffer]);
          this.buf = new View(n);         // the next record is written here
          return true;
        },
        dispose() {}
      };
    }
  }
};
