// limit-e1.mjs <path to Worker.js> -- limit E1: a read position (HEAD) or write position (TAIL) that some other code
// overwrites with a wrong value is not noticed when the wrong value is still inside the valid range [TAIL - CAP, TAIL].
// Untimed, deterministic. Both ends in one process on a transport that delivers at once.
// The last case is the control: a value outside the range must retire the lane (push() returns 4, RETIRED).
import { pathToFileURL } from "node:url"; import { resolve } from "node:path"; import { readFileSync } from "node:fs"; import { createHash } from "node:crypto";
const file = resolve(process.argv[2]), { mailbox } = await import(pathToFileURL(file).href);
console.log("engine", createHash("sha256").update(readFileSync(file)).digest("hex").slice(0, 8), "node", process.version);
const HEAD = 0, TAIL = 32, STATE = 65;                         // Int32 indexes in the lane's header
function pair() {                                              // two ends, a post() on one calls the other's listeners
  const end = () => ({ on(t, f) { (this.l[t] ||= new Set()).add(f); return () => this.l[t].delete(f); }, l: {} });
  const a = end(), b = end();
  a.post = (t, m) => { for (const f of [...(b.l[t] || [])]) f(m); }; b.post = (t, m) => { for (const f of [...(a.l[t] || [])]) f(m); };
  a.isolated = b.isolated = true; return [a, b];
}
function lane() {
  const [a, b] = pair(), layout = { capacity: 4, words: 1 }, got = []; let sab = null;
  b.on("lw:mb:sab", (m) => { sab = m.sab; });
  const prod = mailbox(a, layout, { role: "producer", mode: "shared" });
  const cons = mailbox(b, layout, { role: "consumer", mode: "shared", onRecord: (v, o) => { got.push(v[o]); } });
  return { prod, cons, got, h: new Int32Array(sab, 0, 96) };
}
const push = (x, ...vs) => vs.map((v) => x.prod.push([v], 0)).join();
const end = (x) => "codes " + x.codes + " | STATE " + x.h[STATE] + " | drain " + x.cons.drain() + " | delivered " + x.got.join();
{ const x = lane(); x.codes = push(x, 7, 8); x.h[HEAD] = 2; x.codes += " then " + push(x, 10, 11, 12, 13);
  console.log("HEAD 0 -> 2 with 7, 8 unread, then push 10..13:", end(x)); }
{ const x = lane(); x.codes = push(x, 1, 2, 3); x.h[TAIL] = 1; x.codes += " then " + push(x, 9);
  console.log("TAIL 3 -> 1 with 1, 2, 3 unread, then push 9:", end(x)); }
{ const x = lane(); x.codes = push(x, 0, 1, 2, 3); x.h[HEAD] = -1; x.codes += " then " + push(x, 9);
  console.log("control, HEAD 0 -> -1 on a full lane (out of range), then push 9:", "codes " + x.codes + " | STATE " + x.h[STATE]); }
