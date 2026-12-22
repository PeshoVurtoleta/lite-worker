// lib.mjs: shared parts of the F24 probes. argv[2] = the engine under test, always.
import { pathToFileURL } from "node:url"; import { resolve } from "node:path"; import { readFileSync } from "node:fs"; import { createHash } from "node:crypto";
export const file = resolve(process.argv[2]); export const src = readFileSync(file, "utf8"); const lines = src.split("\n");
export const sha = (s) => createHash("sha256").update(s).digest("hex").slice(0, 8);
export const { mailbox } = await import(pathToFileURL(file).href);
console.log("engine", sha(src), "node", process.version);
// Where a throw came from: the first engine line in its stack, as source text (line numbers move between builds); "in X" when a built-in or a patch is on top.
Error.stackTraceLimit = 6;
export function site(e) {
  const st = String(e && e.stack).split("\n").filter((l) => /^\s+at /.test(l)); let top = "";
  for (const l of st) { const m = /Worker[^/]*\.js(?:\?[^:]*)?:(\d+):\d+/.exec(l);
    if (m) { const fn = /at (?:Object\.|Array\.)?([\w$.<>]+) \(/.exec(l); return (fn ? fn[1] : "handler") + "{" + lines[m[1] - 1].trim().slice(0, 46) + "}" + top; }
    const b = /at (?:new )?([\w$.<>]+)/.exec(l); if (!top && b) top = " in " + b[1]; }
  return "outside" + top;
}
// A transport pair. queued: FIFO, structuredClone, a message with no listener is lost, a handler's throw is kept (a Worker's uncaught error).
// sync: the handler runs inside post(), on the same object, and its throw comes out of post().
export function bus(kind, errs) {
  const mk = () => ({ m: new Map(), q: [], log: [], on(t, fn) { let s = this.m.get(t); if (!s) this.m.set(t, s = new Set()); s.add(fn); return () => s.delete(fn); },
    n() { let c = 0; for (const s of this.m.values()) c += s.size; return c; },
    post(t, d) { this.log.push([t, d === null ? null : { ...d }]); if (kind === "queued") this.o.q.push([t, structuredClone(d)]); else for (const fn of [...(this.o.m.get(t) || [])]) fn(d); },
    give(x) { for (const fn of [...(this.m.get(x[0]) || [])]) try { fn(x[1]); } catch (e) { errs.push(x[0] + ": " + e.message + " @ " + site(e)); } },
    step() { const x = this.q.shift(); if (!x) return false; this.give(x); return true; } });
  const a = mk(), b = mk(); a.o = b; b.o = a; return { a, b, pump() { while (a.step() | b.step()); } };
}
export const CAP = 4;
export const LAY = (slab, type = "i32") => slab ? { capacity: CAP, words: 1, slotWords: 4, type } : { capacity: CAP, words: 1, type };
export const at = (slab, elt = 4) => ({ hv: 0, pv: 384, sv: slab ? 384 + ((CAP * 2 * elt + 127) & ~127) + 128 : -1 });
export const send = (p, slab, k) => slab ? p.pushSlab([10 * k, 10 * k + 1], 0, 2, [k], 0) : p.push([k], 0);
export const imm = () => new Promise((r) => setImmediate(r));
// Never unbounded: at most `max` turns of the event loop.
export async function turns(done, max) { for (let i = 0; i < max; i++) { if (done()) return i; await imm(); } return max; }
// The last errors that nobody caught: a watched pass throws into a promise.
export const loose = []; process.on("unhandledRejection", (e) => loose.push(e.message + " @ " + site(e)));
export function table(name, rows) {   // rows: [outcome, label]; one line per distinct outcome
  const m = new Map(); for (const [o, l] of rows) { if (!m.has(o)) m.set(o, []); m.get(o).push(l); }
  console.log(`== ${name}: ${rows.length} cases, ${m.size} outcomes`);
  for (const [o, ls] of [...m].sort((x, y) => y[1].length - x[1].length)) console.log(`  ${String(ls.length).padStart(4)}  ${o}\n        ${[...new Set(ls)].slice(0, 60).join("; ")}`);
}
// Run fn with d frames of `at` left before the stack limit (the sweep of lanes-w8/A/qa/slabview.mjs).
export function nearLimit(d, pad, fn) {
  let left = d, res = "not run"; const P = new Array(pad).fill(0);
  const at = (...r) => { let ok = false; try { at(...r); ok = true; } catch (e) { if (!(e instanceof RangeError)) throw e; } if (!ok && left >= 0 && left-- === 0) { try { fn(); res = null; } catch (e) { res = e; } } else if (!ok) throw new RangeError("up"); };
  try { at(...P); } catch { /* up */ } return res;
}
