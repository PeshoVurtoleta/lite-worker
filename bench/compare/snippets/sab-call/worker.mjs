// README of sabcom, "Complete Example", worker.ts: "const ch = open(...)", "const data = ch.readSync()", "ch.writeSync(...)"; here in a loop, one turn per call.
import { open } from "/libs/sabcom/build/index.js";

self.onmessage = (event) => {
  const ch = open(event.data);
  for (;;) {
    const data = ch.readSync();
    const [a, b, c, d] = new Int32Array(data.buffer, data.byteOffset, 4);
    ch.writeSync(new Uint8Array(Int32Array.of(a + b + c + d).buffer));
  }
};
