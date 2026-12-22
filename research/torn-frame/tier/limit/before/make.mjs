// make.mjs <copy of head> <copy of base>: writes the probe variants. Every splice: one match or abort.
import { readFileSync, writeFileSync } from "node:fs";
const [, , H, B] = process.argv;
const head = readFileSync(H + "/test/torture/frame-tear.mjs", "utf8"), base = readFileSync(B + "/test/torture/frame-tear.mjs", "utf8");
const sp = (s, ...prs) => { for (const [a, b] of prs) { const n = s.split(a).length - 1; if (n !== 1) throw new Error(n + " x " + a); s = s.replace(a, () => b); } return s; };
// --- mutants of the stop rule, the loop and the judge: run only the controls
const X = "\nexport { loopControls };\n", TAIL = head.indexOf("// Standalone run."), lib = head.slice(0, TAIL);
const CLK = "  if ((reads & 8191) === 0) { t = now() - t0; if (t > hardMs || (t > softMs && fresh >= floor)) break; }";
const M = {
  "r00-none": [],
  "r01-soft-floor-on-good": [["(t > softMs && fresh >= floor)", "(t > softMs && good >= floor)"]],
  "r02-full-floor-on-good": [["(good >= maxGood && fresh >= floor)", "(good >= maxGood && good >= floor)"]],
  "r03-judge-fresh-600k": [["if (x.fresh < MIN_LIVE_GOOD) why", "if (x.fresh < 600000) why"]],
  "r04-judge-good-700k": [["if (x.good < MIN_LIVE_GOOD) why", "if (x.good < 700000) why"]],
  "r05-judge-torn-gt1": [["if (x.torn >= 1) why", "if (x.torn > 1) why"]],
  "r06-clock-only-on-good-reads": [["fresh >= floor) || (stopOnTear && torn > 0)) break;\\n\" +\n    \"  }\\n\" +\n", "fresh >= floor) || (stopOnTear && torn > 0)) break;\\n\" +\n"], [CLK + "\\n", CLK + " }\\n"]],
  "r07-refused-counted-good": [["    \"  if (cons.readInto(dst)) {\\n\" +\n    \"    good++;", "    \"  good++; if (cons.readInto(dst)) {\\n\" +\n    \"    "]],
  "r08-return-value-ignored": [["if (cons.readInto(dst)) {\\n", "cons.readInto(dst); if (true) {\\n"]],
  "r09-no-t0": [["t = now() - t0; if", "t = now(); if"]],
  "r10-full-gt": [["(good >= maxGood &&", "(good > maxGood &&"]],
  "r11-mask-4095": [["reads & 8191", "reads & 4095"]],
  "r12-tear-resets-on-late": [["if (torn > 0", "if (torn > 0"]].slice(1),
  "r13-tear-only-lane1": [["for (var k = 1; k < lanes; k++)", "for (var k = 1; k < 2; k++)"]],
  "r14-tear-ignored-after-20s": [["{ torn++; if", "{ if (now() - t0 <= softMs) torn++; if"]],
  "r15-tear-ignored-past-1.4M": [["{ torn++; if", "{ if (fresh < floor) torn++; if"]],
  "r16-no-stop-on-tear": [["(stopOnTear && torn > 0)", "false"]],
  "r17-tearLim-no-stop": [["hardMs: CAP_MS, stopOnTear: true", "hardMs: CAP_MS, stopOnTear: false"]],
  "r18-hard-60s": [["const HARD_MS = 90000", "const HARD_MS = 60000"]],
  "r19-tear-only-if-fresh": [["if (v !== prev) { fresh++; prev = v; }\\n\" +\n    \"    for", "var nw = v !== prev; if (nw) { fresh++; prev = v; }\\n\" +\n    \"    if (nw) for"]],
};
for (const [n, p] of Object.entries(M)) writeFileSync(H + "/test/torture/fx-" + n + ".mjs", sp(lib, ...p) + X);
// --- the same with the proposed control d: the producer dies one frame below the floor
for (const n of ["r00-none", "r03-judge-fresh-600k"]) writeFileSync(H + "/test/torture/fx-D-" + n + ".mjs", sp(lib, ["last: 500000,", "last: 1399999,"], ["live: only 500000 different", "live: only 1399999 different"], ...M[n]) + X);
// --- and with a control of refused reads: one good read in 64, then none at all
const G1 = [["        r++;\n", "        r++; if (c.only && r % c.only !== 0) return false;\n"],
  ["  { name: \"f fast producer\"", "  { name: \"g every read refused\", msPerRead: 1 / 32, only: 1e9, lim: LIVE_LIM, reads: 2883584, want: [\"live: not enough reads: 0 good reads < 1400000\", \"live: only 0 different frames read\"] },\n  { name: \"f fast producer\""]];
for (const n of ["r00-none", "r06-clock-only-on-good-reads", "r07-refused-counted-good", "r08-return-value-ignored"]) writeFileSync(H + "/test/torture/fx-G-" + n + ".mjs", sp(lib, ...G1, ...M[n]) + X);
// --- oldText only, as each tier runs it; first tear of one build per process
const only = (s) => sp(s, ["  for (const b of builds) {", "  for (const b of builds) { if (b.name !== 'oldText') continue;"], ["  for (const w of await a4(liveText)) problems.push(w);", "  return '';"]);
writeFileSync(H + "/test/torture/fx-old.mjs", only(head)); writeFileSync(B + "/test/torture/fx-old.mjs", only(base));
// --- tears: oldText, every tear recorded, no stop: positions of all tears in `cap` good reads or `ms`
const loop = `
const mk = (i) => new Function("cons", "dst", "cap", "ms", "pos", "out", "/* tears " + i + " */ var n = dst.length, reads = 0, good = 0, torn = 0, t0 = Date.now(), fresh = 0, prev = -1;" +
  "for (;;) { reads++; if (cons.readInto(dst)) { good++; var v = dst[0]; if (v !== prev) { fresh++; prev = v; } for (var k = 1; k < n; k++) { if (dst[k] !== v) { if (torn < pos.length) pos[torn] = good; torn++; break; } } if (good >= cap) break; }" +
  " if ((reads & 8191) === 0 && Date.now() - t0 > ms) break; } out[0] = reads; out[1] = good; out[2] = torn; out[3] = Date.now() - t0; out[4] = fresh;");
export async function tears(tag, builds, cap, ms, first) {
  const text = splice(readFileSync(WORKER_PATH, "utf8"), PAIR, CHECK);
  for (let i = 0; i < builds; i++) {
    const mod = await importText(text), worker = new NodeWorker(THREAD_ENTRY, { workerData: { source: mod.defineWorker(ftProducer)._source } });
    const tr = nodeThreadTransport(worker), cons = mod.frameChannel(tr, { stride: CFG.stride, capacity: CFG.capacity }, { role: "consumer", mode: "shared", count: CFG.count });
    tr.post("go", CFG); await waitFor(() => cons.shared, 8000, "handshake");
    const pos = new Float64Array(first ? 1 : 100000), out = new Float64Array(5), dst = new Float32Array(LANES);
    mk(i)(cons, dst, cap, ms, pos, out);
    cons.dispose(); await worker.terminate();
    const p = Array.from(pos.subarray(0, Math.min(out[2], pos.length))); let gap = 0, last = 0; for (const x of p) { gap = Math.max(gap, x - last); last = x; } gap = Math.max(gap, out[1] - last);
    console.log(JSON.stringify({ tag, i, reads: out[0], good: out[1], torn: out[2], ms: out[3], fresh: out[4], first: p[0] ?? -1, maxGap: gap }));
  }
}
`;
writeFileSync(H + "/test/torture/fx-tears.mjs", lib + loop + "\nconst a = process.argv; await tears(a[2], +a[3], +a[4], +a[5], false); process.exit(0);\n");
console.log("made", Object.keys(M).length, "mutants");
