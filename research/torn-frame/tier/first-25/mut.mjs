// mut.mjs <file> <from> <to> : count-checked single replacement (escapes: \n)
import { readFileSync, writeFileSync } from "node:fs";
const [f, a, b] = process.argv.slice(2).map((s, i) => i ? s.replace(/\\n/g, "\n") : s);
const t = readFileSync(f, "utf8"); const n = t.split(a).length - 1;
if (n !== 1) { console.error("mut: anchor x" + n); process.exit(2); }
writeFileSync(f, t.replace(a, () => b));
