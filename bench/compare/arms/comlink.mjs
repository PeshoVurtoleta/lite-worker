// Comlink (Google): wrap() on the producer's thread, expose() on the consumer's, as its README shows them. One awaited call per record: a call
// settles when the worker has answered, and nothing in the library bounds or refuses one. Scenarios 3 to 5 only (SCENE_ARMS in index.mjs).
//   env.port.endpoint   what wrap() and expose() take here: the Worker and the worker's own global scope in a page, nodeEndpoint() in Node
import { arrayType } from "../../mailbox-ab/cells.mjs";
import { libOf } from "./index.mjs";

export const arms = {
  "comlink": {
    name: "comlink", lib: "comlink", bounded: true, transport: "raw", slow: false, nodeOnly: false,
    supports(cell) { return cell.slotWords === 0; },

    consumer(env, cell, onRecord) {
      libOf(env, "comlink").expose({ record(view) { onRecord(view, 0, view.length); } }, env.port.endpoint);
      return { ready() { return true; }, dispose() {} };
    },

    producer(env, cell) {
      const { wrap, releaseProxy } = libOf(env, "comlink"), api = wrap(env.port.endpoint), buf = new (arrayType(cell))(cell.n);
      return {
        buf, off: 0, awaited: true,
        ready() { return true; },
        push() { return api.record(buf); },
        dispose() { api[releaseProxy](); }
      };
    }
  }
};
