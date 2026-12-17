// The platform, by hand: every call has an id, and a map keeps what waits for a reply. An error in the worker is not told to the caller here.
export const worker = new Worker(new URL("worker.mjs", import.meta.url), { type: "module" });
const pending = new Map();
let lastId = 0;

worker.onmessage = (event) => {
  const { id, result } = event.data;
  pending.get(id)(result);
  pending.delete(id);
};

export function sum(a, b, c, d) {
  return new Promise((resolve) => {
    const id = ++lastId;
    pending.set(id, resolve);
    worker.postMessage({ id, numbers: [a, b, c, d] });
  });
}
