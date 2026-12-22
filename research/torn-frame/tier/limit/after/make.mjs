// cuts three drivers from the tier's own text: fx-old (only the oldText build, the real limit and judge), fx-bg (load: a pair that never stops), fx-mut (oldText = the live text: never tears)
import { readFileSync, writeFileSync } from "node:fs";
const T = process.argv[2] + "/test/torture/", src = readFileSync(T + "frame-tear.mjs", "utf8");
const sp = (s, a, b) => { const n = s.split(a).length - 1; if (n !== 1) throw new Error(n + " x " + a); return s.replace(a, () => b); };
const only1 = (s) => sp(sp(s, "for (const b of builds) {", "for (const b of builds.slice(0, 1)) {"), "  for (const w of await a4(liveText)) problems.push(w);\n", "  if (problems.length !== 0) throw fail(\"FT: \" + problems.join(\"; \"));\n  return \"\";\n");
writeFileSync(T + "fx-old.mjs", only1(src));
writeFileSync(T + "fx-mut.mjs", sp(only1(src), "{ name: \"oldText\", text: oldText,", "{ name: \"oldText\", text: liveText,"));
writeFileSync(T + "fx-bg.mjs", src.slice(0, src.indexOf("// Standalone run.")) + "\nconst t = readFileSync(WORKER_PATH, \"utf8\");\nawait runBuild(splice(t, PAIR, CHECK), { maxGood: Infinity, floor: 0, softMs: 9e5, hardMs: 9e5, stopOnTear: false });\n");
