import { readFileSync, writeFileSync } from "node:fs";
const [, , H, B] = process.argv;
const sp = (s, a, b) => { if (s.split(a).length !== 2) throw new Error(a); return s.replace(a, () => b); };
let t = readFileSync(H + "/test/torture/fx-tears.mjs", "utf8");
t = sp(t, "torn++; break; } } if (good >= cap) break; }", "torn++; break; } } if (good >= cap || torn > 0) break; }");
writeFileSync(H + "/test/torture/fx-first.mjs", t);
for (const D of [H, B]) {
  let s = readFileSync(D + "/test/torture/frame-tear.mjs", "utf8");
  s = sp(s, "  for (const b of builds) {", "  for (const b of builds) { if (b.name === 'noCheck') continue;");
  s = sp(s, "  for (const w of await a4(liveText)) problems.push(w);", "  if (problems.length) throw fail(problems.join('; ')); return '';");
  writeFileSync(D + "/test/torture/fx-live.mjs", s);
}
