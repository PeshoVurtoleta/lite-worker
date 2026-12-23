import { readFileSync, writeFileSync } from "node:fs";
const D = new URL("./", import.meta.url), S = readFileSync(new URL("base.mjs", D), "utf8");
function sub(s, a, b) { if (s.split(a).length !== 2) throw new Error("count " + (s.split(a).length - 1) + ": " + a); return s.replace(a, () => b); }
const cache = (s) => sub(sub(s, "    var gate = -1;\n", "    var gate = -1, ch = 0;\n"),
  "var t = i32[32], h = Atomics.load(i32, 0);\n        if (((t - h) | 0) === cap) return 1;",
  "var t = i32[32];\n        if (((t - ch) | 0) === cap) { ch = Atomics.load(i32, 0); if (((t - ch) | 0) === cap) return 1; }");
const LOOP = `        while (h !== end) {
          onRecord(v, (h & mask) * w);
          h = (h + 1) | 0;
          Atomics.store(hv, 0, h);
          c++;
          if (pv === null) break;       // disposed from inside the callback
        }`;
const batch = (k) => (s) => sub(s, LOOP, `        try {
          while (h !== end) {
            onRecord(v, (h & mask) * w);
            h = (h + 1) | 0;
            ${k ? `if ((h & ${k - 1}) === 0) Atomics.store(hv, 0, h);` : ""}
            c++;
            if (pv === null) break;
          }
        } finally { Atomics.store(hv, 0, h); }`);
// ARMED moved off HEAD's line to a spare word of the cold line (no consumer writes it in this build)
const armed = (s) => sub(s, "if (Atomics.load(i32, 1) !== 0)", "if (Atomics.load(i32, 72) !== 0)");
const V = { base: S, cache: cache(S), armed: armed(S), cacheArmed: armed(cache(S)), batchAll: batch(0)(S), batch32: batch(32)(S), all32: batch(32)(armed(cache(S))) };
for (const k in V) writeFileSync(new URL("v-" + k + ".mjs", D), V[k]);
console.log(Object.keys(V).join(" "));
