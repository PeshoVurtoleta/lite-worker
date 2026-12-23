// whose reference keeps the one payload of A13 alive on Node 22: the engine's, or the test's own async frame?
import { test } from "node:test"; import { setFlagsFromString } from "node:v8"; import { runInNewContext } from "node:vm";
globalThis.Blob = class {}; setFlagsFromString("--expose-gc"); const gc = runInNewContext("gc"); const d = (ms) => new Promise((r) => setTimeout(r, ms));
console.log("node " + process.version);
for (const e of ["new", "base", "c_callFin", "c_callCatch", "c_callTimer"]) for (const form of ["asLanded", "helper", "helper+noEngine"]) test(e + " " + form, async () => {
  const { defineWorker } = await import("./eng/" + e + ".mjs"); const h = defineWorker(() => {}); h._worker = { postMessage(m) { structuredClone(m); }, terminate() {} };
  const refs = []; const N = 4096;
  const one = () => { const p = { f() {} }; refs.push(new WeakRef(p)); return h.call("x", p, { timeout: 60000 }).catch(() => {}); };
  if (form === "asLanded") for (let i = 0; i < N; i++) { const p = { f() {} }; refs.push(new WeakRef(p)); await h.call("x", p, { timeout: 60000 }).catch(() => {}); }
  else if (form === "helper") for (let i = 0; i < N; i++) await one();
  else for (let i = 0; i < N; i++) { const p = { f() {} }; refs.push(new WeakRef(p)); await Promise.reject(1).catch(() => {}); } // no engine at all: the frame alone
  for (let k = 0; k < 3; k++) { gc(); await d(50); }
  const alive = refs.map((r, i) => r.deref() !== undefined ? i : -1).filter((i) => i >= 0);
  console.log((e + " " + form).padEnd(28), "pending", h._pending.size, "alive", alive.length, "index", alive.slice(0, 3).join(","), "tx.d", h._tx.d === null ? "null" : "kept"); h.terminate();
});
