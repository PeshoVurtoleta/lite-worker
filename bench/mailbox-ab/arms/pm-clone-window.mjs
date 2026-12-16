// pm-clone with a window, for records big enough that a flood of copies costs more than the waiting: at most 64
// are under way, and the consumer says so after every 32 it has handled. Full-size slab cells only.
import { arrayType } from "../cells.mjs";

const WINDOW = 64, ACK = 32;

export const arms = {
  "pm-clone-window": {
    name: "pm-clone-window", bounded: true, transport: "raw", slow: false, nodeOnly: false,
    supports(cell) { return cell.slotWords !== 0 && cell.n === cell.slotWords; },

    consumer(env, cell, onRecord) {
      const port = env.port;
      let handled = 0;
      port.onmessage((view) => {
        onRecord(view, 0, view.length);
        if (++handled === ACK) { handled = 0; port.post(ACK); }
      });
      return { ready() { return true; }, dispose() {} };
    },

    producer(env, cell) {
      const port = env.port;
      const buf = new (arrayType(cell))(cell.n);
      let open = WINDOW;
      port.onmessage((n) => { open += n; });
      return {
        buf, off: 0,
        ready() { return true; },
        push() {
          if (open === 0) return false;
          open--;
          port.post(buf);
          return true;
        },
        dispose() {}
      };
    }
  }
};
