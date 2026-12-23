// Interleaved timing: every round runs every variant once, order rotated. Fresh process per sample.
import { execFileSync } from "node:child_process"; import { writeFileSync } from "node:fs"; import { loadavg } from "node:os"; import { join } from "node:path";
const [D, OUT] = process.argv.slice(2), K = 20, KL = 16;
const groups = [
  { g: "mailbox TF (default tiers)", f: "time-mb.mjs", v: ["var", "varAA", "const", "tdzonly", "blockonly", "flat", "CONTROL"], k: K, flags: [] },
  { g: "mailbox Maglev top (--no-turbofan)", f: "time-mb.mjs", v: ["var", "varAA", "const"], k: KL, flags: ["--no-turbofan"], n: 1500 },
  { g: "mailbox Sparkplug top (--no-turbofan --no-maglev)", f: "time-mb.mjs", v: ["var", "varAA", "const"], k: KL, flags: ["--no-turbofan", "--no-maglev", "--always-sparkplug"], n: 300 },
  { g: "post() stub worker", f: "time-post.mjs", v: ["var", "varAA", "hvar"], k: K, flags: [] },
  { g: "micro cases", f: "time-cases.mjs", v: ["cases-var", "cases-varAA", "cases-let"], k: K, flags: [] },
  { g: "module: const constants, mutable var vs let", f: "time-mut.mjs", v: ["mut-var", "mut-AA", "mut-let"], k: K, flags: [] },
];
const med = (a) => { const s = [...a].sort((x, y) => x - y); return (s[(s.length - 1) >> 1] + s[s.length >> 1]) / 2; };
const raw = {}; const L = (s) => console.log(s);
L("host " + process.env.QUIET_LOCK_WHY + " | load now " + loadavg().map((x) => x.toFixed(2)).join(" ") + " | node " + process.version + " | " + new Date().toISOString());
for (const G of groups) {
  const R = {}; for (const v of G.v) R[v] = [];
  for (let r = 0; r < G.k; r++) for (let i = 0; i < G.v.length; i++) {
    const v = G.v[(i + r) % G.v.length];
    R[v].push(JSON.parse(execFileSync(process.execPath, [...G.flags, join(D, v, G.f)], { encoding: "utf8", env: { ...process.env, N: String(G.n || 3000) } })));
  }
  raw[G.g] = R; L("\n== " + G.g + " rounds=" + G.k + " base=" + G.v[0] + " load1=" + loadavg()[0].toFixed(2));
  for (const m of Object.keys(R[G.v[0]][0])) for (const v of G.v) {
    const a = R[v].map((x) => x[m]), b = R[G.v[0]].map((x) => x[m]), q = a.map((x, i) => x / b[i]).sort((x, y) => x - y);
    L(m.padEnd(11) + v.padEnd(13) + "median " + med(a).toFixed(3) + " ns  range " + Math.min(...a).toFixed(3) + ".." + Math.max(...a).toFixed(3) +
      "  paired ratio median " + med(q).toFixed(3) + " [" + q[Math.floor(q.length * 0.1)].toFixed(3) + ".." + q[Math.ceil(q.length * 0.9) - 1].toFixed(3) + "] slower " + q.filter((x) => x > 1).length + "/" + q.length);
  }
  writeFileSync(OUT, JSON.stringify(raw));
}
L("end load " + loadavg().map((x) => x.toFixed(2)).join(" "));
