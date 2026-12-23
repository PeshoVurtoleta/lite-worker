// the reviewer's mutants (review2/work/make.mjs) on the fixed live text: mut.mjs <copy>
import { readFileSync, writeFileSync } from "node:fs"; import { spawn } from "node:child_process";
const H = process.argv[2], src = readFileSync(process.argv[3], "utf8"), head = readFileSync(H + "/test/torture/frame-tear.mjs", "utf8"), lib = head.slice(0, head.indexOf("// Standalone run.")) + "\nexport { loopControls };\n";
const sp = (s, ...prs) => { for (const [a, b] of prs) { const n = s.split(a).length - 1; if (n !== 1) throw new Error(n + " x " + a); s = s.replace(a, () => b); } return s; };
const M = new Function(src.slice(src.indexOf("const CLK"), src.indexOf("for (const [n, p] of Object.entries(M))")) + "return M;")();
const q = Object.keys(M).filter((n) => !n.startsWith("r12")), res = {};
const one = async () => { for (let n; (n = q.shift());) { const f = H + "/test/torture/fx-" + n + ".mjs"; writeFileSync(f, sp(lib, ...M[n]));
  res[n] = await new Promise((ok) => { const c = spawn(process.execPath, ["--expose-gc", "--input-type=module", "-e", "const { loopControls } = await import(" + JSON.stringify(f) + "); const w = loopControls(); console.log(w.length ? 'caught: ' + w.map((x) => x.slice(0, 60)).join(' | ') : 'SURVIVED');"]); let o = ""; c.stdout.on("data", (d) => { o += d; }); const t = setTimeout(() => c.kill("SIGKILL"), 40000); c.on("close", (rc) => { clearTimeout(t); ok(o.trim() || "no output rc " + rc); }); }); } };
await Promise.all([one(), one(), one(), one(), one(), one()]);
for (const n of Object.keys(res).sort()) console.log(n + "  " + res[n]);
