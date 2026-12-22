// oc-node.mjs <engine.js>...
import { resolve, basename } from "node:path"; import { readFileSync, writeFileSync } from "node:fs"; import { createHash } from "node:crypto"; import { loadavg } from "node:os"; import { spawnSync } from "node:child_process"; import { fileURLToPath } from "node:url";
const self = fileURLToPath(import.meta.url), eng = process.argv.slice(2);
if (eng.length > 1) { for (const e of eng) process.stdout.write(spawnSync(process.execPath, [self, e], { encoding: "utf8" }).stdout); process.exit(0); }
const f = resolve(eng[0]); process.env.AUDIT_ENGINE = f; const { lw, channelPair, turn } = await import("../../../../audit-w6b/kit.mjs"), { run, sum } = await import("./oc.js");
const errors = []; process.on("uncaughtException", (e) => errors.push(String(e.message).slice(0, 80)));
const lines = await run({ fc: lw.frameChannel, pair: channelPair, turn, errors }), sha = createHash("sha256").update(readFileSync(f)).digest("hex").slice(0, 8);
console.log("== node " + process.version + " engine " + basename(f) + " " + sha + ", " + new Date().toISOString() + ", load " + loadavg()[0].toFixed(2) + "\n" + sum(lines).join("\n")); writeFileSync(new URL("./out/node-" + sha + ".jsonl", import.meta.url), lines.map((l) => JSON.stringify(l)).join("\n") + "\n"); process.exit(0);
