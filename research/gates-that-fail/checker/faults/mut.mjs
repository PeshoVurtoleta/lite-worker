// mut.mjs <workdir> <ids csv | all> [jobs]: each mutant in its own copy of the two files, tier run, exit code.
import { cpSync, readFileSync, writeFileSync, mkdirSync, rmSync, symlinkSync, readdirSync } from "node:fs";
import { spawn } from "node:child_process";
import { tmpdir } from "node:os";
const [W, pickIds, jobs] = process.argv.slice(2);
const C = "test/torture/mb-orders.mjs", H = "test/torture/mb-orders-thread.mjs";
export const M = {
  clean: [],
  K1_noDeliverWhileOps: [[C, "if (ctl[T.INBOX + t] > 0) enabled.push([t, T.DELIVER]);", "if (ctl[T.INBOX + t] > 0 && next[t] >= scripts[t].length) enabled.push([t, T.DELIVER]);"]],
  K2_deliverOnlyWhenOtherIdle: [[C, "if (ctl[T.INBOX + t] > 0) enabled.push([t, T.DELIVER]);", "if (ctl[T.INBOX + t] > 0 && (at[1 - t] === T.IDLE || next[t] >= scripts[t].length)) enabled.push([t, T.DELIVER]);"]],
  K3_everySwitchForced: [[C, "if (t !== last && at[last] !== T.IDLE) forced++;", "if (t !== last) forced++;"]],
  K4_boundMinus1: [[C, "if (t === last && forced >= bound) break;", "if (t === last && forced + 1 >= bound) break;"]],
  K5_neverForceAwayFromP: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || t === 0)) break;"]],
  K5b_neverForceAwayFromC: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || t === 1)) break;"]],
  K6_forcedNotReset: [[C, "let last = 0, forced = 0;", "let last = 0;"], [C, "function runOrder(run,", "let forced = 0;\nfunction runOrder(run,"]],
  K7_cappedIsExhausted: [[C, "const exhausted = (r) => !r.capped && !r.stopped;", "const exhausted = (r) => !r.stopped;"]],
  K8_fullUnreachable: [[C, 'return code === row.end ? "" : code === 1 ? "full" : "closed";', 'return code === row.end ? "" : code === 1 ? "" : "closed";']],
  K9_closedUnreachable: [[C, 'return code === row.end ? "" : code === 1 ? "full" : "closed";', 'return code === row.end ? "" : code === 1 ? "full" : "";']],
  K10_noAckAfter: [[C, "return rec ? [T.BEFORE] : [T.BEFORE, T.AFTER];", 'return rec || kind === "ack" ? [T.BEFORE] : [T.BEFORE, T.AFTER];']],
  K11_armsOnlyAtLastZeroForced: [[C, "if (at[t] === T.POST && sites.length < row.throws) {", "if (at[t] === T.POST && forced === 0 && sites.length < row.throws) {"]],
  K12_lifo: [[H, "const m = receiveMessageOnPort(port);", "for (let x; (x = receiveMessageOnPort(port)) !== undefined;) held.push(x);\n        const m = held.pop();"], [H, "const subs = new Map();", "const subs = new Map(), held = [];"]],
  K13_noParkAfterWrite: [[H, "const r = R.store(a, i, v); point(); return r;", "const r = R.store(a, i, v); return r;"]],
  K14_noParkBeforeLoad: [[H, "shim.load = (a, i) => { point(); return R.load(a, i); };", "shim.load = (a, i) => R.load(a, i);"]],
  K15_noParkBeforeStore: [[H, "shim.store = (a, i, v) => { point(); const r", "shim.store = (a, i, v) => { const r"]],
  K17_tripNotSticky: [[H, "const e = new Error(text); note(e); throw e;", "const e = new Error(text); throw e;"]],
  K18_threwDropped: [[C, 'if (ctl[T.ERR] !== 0) return "threw";', ""]],
  K19_nak7ExemptWide: [[C, 'sites.some((s) => s.startsWith("nak7 ") && s.endsWith(" before"))', "sites.length > 0"]],
  K22_anyPushOk: [[C, 'return code === row.end ? "" : code === 1 ? "full" : "closed";', 'const cs = [1, 2, 3].map((b) => ctl[T.PUSH_AT + 3 * (n - b) + 1]); return cs.includes(row.end) ? "" : code === 1 ? "full" : "closed";']],
  K23_dfsDropsLastOf3: [[C, "at[at.length - 1] + 1 >= n[n.length - 1])", "at[at.length - 1] + 1 >= (n[n.length - 1] > 2 ? n[n.length - 1] - 1 : n[n.length - 1]))"]],
  K24_forceOnlyEvenDepth: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || (path.length & 1) === 1)) break;"]],
  K25_lostDropped: [[C, 'if (row.end === 0 && got.length !== accepted.length) return "lost";', ""]],
  K26_orderDropped: [[C, 'if (got.length > accepted.length || got.some((v, k) => v !== accepted[k])) return "order";', ""]],
  K27_payloadDropped: [[C, 'if (ctl[T.TORN] !== 0) return "payload";', ""]],
  K29_replayIgnored: [[C, "replay(run, row, trace).verdict);", "control.want);"]],
  K30_sawDropped: [[C, "if (!r.saw && src.bound === undefined)", "if (false)"]],
  K33_rushSkipsPost: [[H, "if (live) { ctl[KIND + t]", "if (live && !rush) { ctl[KIND + t]"]],
  K36_walkStopsAt6000: [[C, "if (r.orders >= orderCap) { r.capped = true; return r; }", "if (r.orders >= orderCap) { r.capped = true; return r; }\n    if (r.orders >= 6000) return r;"]],
  K37_everyOtherSubtreeAfter6000: [[C, "    at[at.length - 1]++;\n", "    at[at.length - 1]++;\n    if (r.orders > 6000) while (n.length > 1 && (n.length & 1)) { n.pop(); at.pop(); where.pop(); }\n"]],
  K38_redOrderDropped: [[C, 'if (got.some((v, k) => !accepted.includes(v) || (k > 0 && v <= got[k - 1]))) return "order";', ""]],
  K39_redCleanPasses: [[C, "if (row.red && r.bad === 0) {", "if (false) {"]],
  K40_noFinalePushes: [[C, "for (let k = 0; k < 3; k++) { whole(run, 0, PUSH); flush(run); drain3(); }", ""]],
  K41_sitesUnknownIgnored: [[C, "if (unknown.length > 0) return", "if (false) return"]],
  K42_injectedSwallowsAll: [[H, "const wasInjected = (e) => e !== null && typeof e === \"object\" && e.message === INJECTED;", "const wasInjected = (e) => true;"]],
  K43_budgetTwoToOne: [[C, "throws: row.throws || 0", "throws: Math.min(1, row.throws || 0)"]],
  N1a_noForceAfterDepth40: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || path.length > 40)) break;"]],
  N1b_noForceAfterDepth24: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || path.length > 24)) break;"]],
  N2_silentStopAt20000: [[C, "if (r.orders >= orderCap) { r.capped = true; return r; }", "if (r.orders >= orderCap) { r.capped = true; return r; }\n    if (r.orders >= 20000) return r;"]],
  N3_noDeliverBeforeX: [[C, "if (ctl[T.INBOX + t] > 0) enabled.push([t, T.DELIVER]);", "if (ctl[T.INBOX + t] > 0 && scripts[t][next[t]] !== T.RUN + 2) enabled.push([t, T.DELIVER]);"]],
  N4_noForceFromPost: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || at[t] === T.POST)) break;"]],
  N5_noForceWhenBothInside: [[C, "if (t === last && forced >= bound) break;", "if (t === last && (forced >= bound || at[1 - t] !== T.IDLE)) break;"]],
  N6_choice2RunsChoice1: [[C, "const [t, c] = enabled[k];", "const [t, c] = enabled[k === 2 ? 1 : k];"]],
  N6b_lastChoiceRunsFirst: [[C, "const [t, c] = enabled[k];", "const [t, c] = enabled[path.length > 0 && k === enabled.length - 1 ? 0 : k];"]],
  N8_startDropped: [[C, "if (state !== row.start) throw", "if (false) throw"]],
  N9_twiceDropped: [[C, "if (r2.orders !== r.orders || r2.steps !== r.steps || tally(r2) !== tally(r)) {", "if (false) {"]],
  N10_replayCallDropped: [[C, "  await checkReplays(mutant, control, row, found.values(), src);\n", ""]],
  N11_rushOnFirstChoice: [[C, "if (!each && enabled.length === 1 && at[t] === T.IN_OP) {", "if (!each && k === 0 && at[t] === T.IN_OP) {"]],
  N12_exhaustedAlways: [[C, "const exhausted = (r) => !r.capped && !r.stopped;", "const exhausted = (r) => true;"]],
  N13_nakArmsUnforcedOnly: [[C, "if (at[t] === T.POST && sites.length < row.throws) {", 'if (at[t] === T.POST && sites.length < row.throws && (T.KINDS[ctl[T.KIND + t]] !== "nak" || forced === 0)) {']],
  N14_fixedCountIgnored: [[C, "if (got.some((r, k) => !exhausted(r) || r.orders !== FIXED_ORDERS[k][3])) {", "if (got.some((r) => !exhausted(r))) {"]],
};
const run1 = (id) => new Promise((done) => {
  const d = W + "/m/" + id, tmp = W + "/t/" + id;
  rmSync(d, { recursive: true, force: true }); mkdirSync(d + "/test", { recursive: true }); mkdirSync(tmp, { recursive: true });
  cpSync(W + "/clean/Worker.js", d + "/Worker.js"); cpSync(W + "/clean/package.json", d + "/package.json");
  cpSync(W + "/clean/test/torture", d + "/test/torture", { recursive: true });
  for (const [f, a, b] of M[id]) {
    const s = readFileSync(d + "/" + f, "utf8"); const n = s.split(a).length - 1;
    if (n !== 1) return done(id + " ANCHOR " + n + ": " + a);
    writeFileSync(d + "/" + f, s.replace(a, () => b));
  }
  const p = spawn(process.execPath, ["test/torture/mb-orders.mjs"], { cwd: d, env: { ...process.env, TMPDIR: tmp } });
  let err = "", t0 = Date.now(), slow = false;
  const k = setTimeout(() => { slow = true; p.kill("SIGKILL"); }, 100000);
  p.stderr.on("data", (x) => { err += x; });
  p.on("close", (code) => {
    clearTimeout(k);
    writeFileSync(W + "/out-" + id + ".log", err);
    const bad = err.split("\n").find((l) => /FAIL|: \d+ of/.test(l)) || "";
    done(id.padEnd(30) + (slow ? "TIMEOUT " : code === 0 ? "SURVIVED" : "caught  ") + " rc " + code + " " + ((Date.now() - t0) / 1000).toFixed(0) + "s dirs " + readdirSync(tmp).length + " " + bad.slice(0, 190));
  });
});
const ids = pickIds === "all" ? Object.keys(M) : pickIds.split(",");
let i = 0;
await Promise.all(Array.from({ length: +(jobs || 4) }, async () => { while (i < ids.length) { const id = ids[i++]; console.log(await run1(id)); } }));
