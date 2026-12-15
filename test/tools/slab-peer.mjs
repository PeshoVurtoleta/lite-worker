// test/tools/slab-peer.mjs -- both ends of the slab lane's copy oracle (test/mailbox-slab-copy.test.js).
//
// Main thread: the seeded maker and checker, and a transport over a worker_threads port.
// Worker thread: started with workerData.slabPeer, this file is the PRODUCER of every cell in workerData.slabPeer.cells, one after
// the other. It loads the engine from workerData.slabPeer.text, so a mutant needs no file: main splices the text and passes it on.
//
// Record number s (0, 1, 2, ...) is a pure function of s: length s % (slotWords + 1), word j = val(f64, s, j), fixed word k =
// val(f64, s, FIXED + k). Both ends compute it, so nothing but the lane carries data, and a lost, doubled or reordered record
// shows as a wrong length or a wrong word. No dependency, also not on test/torture/harness.mjs (lite-leak needs Node 20).

import { isMainThread, parentPort, workerData } from "node:worker_threads";

export const FIXED = 1000;   // fixed word k is val(f64, s, FIXED + k): never the same stream as the payload
export const F64_EDGES = Object.freeze([-0, Infinity, -Infinity, 2 ** 53, 5e-324, NaN, Number.MAX_VALUE, -(2 ** 53)]);
const I32_EDGES = Object.freeze([-2147483648, 2147483647, 0, -1]);

const mix = (a, b) => {
  let h = Math.imul(a ^ 0x9e3779b9, 0x85ebca6b) ^ Math.imul(b + 1, 0xc2b2ae35);
  h ^= h >>> 15;
  h = Math.imul(h, 0x2c1b3c6d);
  return (h ^ (h >>> 13)) | 0;
};
/** Word j of record s. One word in eight is an edge value; an f64 word is a fraction otherwise. */
export const val = (f64, s, j) => {
  const x = mix(s, j);
  if ((x & 7) === 0) return f64 ? F64_EDGES[(x >>> 3) & 7] : I32_EDGES[(x >>> 3) & 3];
  return f64 ? x / 7 : x;
};

/** The number of wrong things in one onRecord() call: the length, every fixed word, every payload word, all by Object.is. */
export function wrongIn(f64, words, slotWords, s, v, o, l, m, mo, edges) {
  let bad = l === s % (slotWords + 1) ? 0 : 1;
  for (let k = 0; k < words; k++) if (!Object.is(m[mo + k], val(f64, s, FIXED + k))) bad++;
  for (let j = 0; j < l; j++) {
    const x = v[o + j];
    if (!Object.is(x, val(f64, s, j))) bad++;
    if (f64 && edges !== undefined) for (let e = 0; e < F64_EDGES.length; e++) if (Object.is(x, F64_EDGES[e])) edges.add(e);
  }
  return bad;
}

/** { on, post } over a MessagePort or a Worker: one port message per post(). */
export function portWire(port) {
  const types = new Map();
  port.on("message", (m) => { if (m && m.t !== undefined) for (const f of [...(types.get(m.t) ?? [])]) f(m.d); });
  return {
    on(t, f) {
      let s = types.get(t);
      if (s === undefined) types.set(t, s = new Set());
      s.add(f);
      return () => s.delete(f);
    },
    post(t, d) { port.postMessage({ t, d }); },
  };
}

/** Import an engine text as a module (Worker.js has no imports). */
export const load = (text) => import("data:text/javascript;base64," + Buffer.from(text, "utf8").toString("base64"));

export const turn = () => new Promise((r) => setImmediate(r));

// ---- the worker thread ----
// { text, cells: [{ id, lay, mode, n }], limitMs, full }. `full` is null or an Int32Array on a SharedArrayBuffer: the producer stores
// id + 1 there when the fallback window is used up and it is not attached yet. Main waits for that with its event loop blocked, so a known
// number of records (CAP) crosses the switch, whatever the host does. Posts "up" and "done" per cell.
async function produce({ text, cells, limitMs, full }) {
  const { mailbox } = await load(text), t = portWire(parentPort), nap = new Int32Array(new SharedArrayBuffer(4));
  for (const { id, lay, mode, n } of cells) {
    const f64 = lay.type === "f64", A = f64 ? Float64Array : Int32Array, words = lay.words ?? 0, sw = lay.slotWords;
    const src = new A(sw + 2), m = new A(words + 1), end = Date.now() + limitMs;
    const p = mailbox(t, lay, { role: "producer", mode, id });
    t.post("up", id);
    let s = 0, onSab = 0, code = 0, nulls = 0;
    while (s < n && Date.now() < end) {
      const l = s % (sw + 1), was = p.attached;
      for (let k = 0; k < words; k++) m[1 + k] = val(f64, s, FIXED + k);
      for (let j = 0; j < l; j++) src[2 + j] = val(f64, s, j);
      const q = p.pushSlab(src, 2, l, m, 1);
      if (q === 0) {
        s++;
        if (was) onSab++;
        if ((s & 1023) === 0 && p.pending === null) nulls++;
      } else if (q === 1) {
        if (was) Atomics.wait(nap, 0, 0, 0.02);
        else {
          if (full !== null && s === lay.capacity) { Atomics.store(full, 0, id + 1); Atomics.notify(full, 0); }
          await turn();
        }
      } else { code = q; break; }
    }
    while (p.pending !== 0 && p.pending !== null && Date.now() < end) await turn();
    t.post("done", { id, accepted: s, onSab, code, nulls, pending: p.pending });
    p.dispose();
  }
}
if (!isMainThread && workerData && workerData.slabPeer) await produce(workerData.slabPeer);
