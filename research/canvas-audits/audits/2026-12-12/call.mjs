const { defineWorker } = await import(process.argv[2] + "/Worker.js"); const [,, , name, what] = process.argv;
globalThis.Blob = class {}; const U = globalThis.URL; U.createObjectURL = () => "blob:x"; U.revokeObjectURL = () => {};
let reply = false; globalThis.Worker = class { postMessage(m, t) { const c = structuredClone(m, { transfer: t }); if (reply) this.onmessage({ data: { i: c.i, d: "R" } }); } terminate() {} };
const h = defineWorker(() => {}).spawn(), bad = { fn() {} };
if (what === "hold") { const t0 = performance.now(); await h.call("x", bad, { timeout: 2000 }).catch(() => {}); const p = h._pending.size, pin = h._tx.d === bad; process.on("exit", () => console.log(name.padEnd(9), "pending", p, "payload pinned", pin, "event loop held ms", Math.round(performance.now() - t0))); }
else { for (let i = 0; i < 1000; i++) await h.call("x", bad).catch(() => {}); const leak = h._pending.size; h.terminate(); const aft = h._pending.size; const g = defineWorker(() => {}).spawn(); reply = true;
  const r = await Promise.race([g.call("ok", 1), new Promise((r) => setTimeout(() => r("HANG"), 300))]); console.log(name.padEnd(9), "1000 failed calls, no timeout: pending", leak, "after terminate", aft, "| sync reply:", r); process.exit(0); }
