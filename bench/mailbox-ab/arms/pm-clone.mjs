// postMessage(view): one reused typed array of exactly the record's size, copied by the structured clone.
import { arrayType } from "../cells.mjs";

export const arms = {
  "pm-clone": {
    name: "pm-clone", bounded: false, transport: "raw", slow: false, nodeOnly: false,
    supports() { return true; },

    consumer(env, cell, onRecord) {
      env.port.onmessage((view) => { onRecord(view, 0, view.length); });
      return { ready() { return true; }, dispose() {} };
    },

    producer(env, cell) {
      const port = env.port;
      const buf = new (arrayType(cell))(cell.n);
      return {
        buf, off: 0,
        ready() { return true; },
        push() { port.post(buf); return true; },
        dispose() {}
      };
    }
  }
};
