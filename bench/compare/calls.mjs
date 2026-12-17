// Scenario 2 (PREREG.md): one occasional call with a reply. Main calls the worker: four numbers go, their sum comes back, one call at a time.
// What a user writes is in snippets/<arm>/: page.mjs exports sum(a, b, c, d) and worker (it has terminate()), sab-call ch too, worker.mjs is the other thread's file
// where the library needs one. The page runs these files, and countLines() counts the same ones. Loads in Node too, for the counter.
import { orderOf } from "../mailbox-ab/cells.mjs";

export const ARMS = ["lw-call", "lw-call-aa", "lw-call-slow", "comlink", "pm-call", "sab-call"];
export const NOT_THEIR_JOB = { ringbuf: "it moves records in one direction", mailbox: "it moves records in one direction" };
// Turns of the slow control's loop per call, the same in every browser, by calibration in Chromium and Firefox. Aim: 1.5 to 3 times lw-call's median.
export const BURN = 20000;
export const EVERY_MS = 5;                // one call in this time; the next one waits for the reply
const CALLS = { full: 300, smoke: 60 }, WARMUP = { full: 50, smoke: 10 }, REPS = { full: 5, smoke: 1 };
const SILENT_MS = 8000;                   // a reply that does not come; longer than sabcom's own 5 s, so its error comes first
const LIMIT_MS = 60000;
const WRONG_AT = 55;                      // the call that snippets/lw-call-wrong answers wrong: after the warm-up, in a smoke run too

const SNIPPETS = {
  "lw-call": { files: ["page.mjs"] }, "lw-call-slow": { files: ["page.mjs"] }, "lw-call-wrong": { files: ["page.mjs"] },
  "comlink": { files: ["page.mjs", "worker.mjs"], lib: "comlink" }, "pm-call": { files: ["page.mjs", "worker.mjs"] }, "sab-call": { files: ["page.mjs", "worker.mjs"], lib: "sabcom" }
};
const folderOf = (cfg) => cfg.control === "wrong-answer" ? "lw-call-wrong" : cfg.arm === "lw-call-aa" ? "lw-call" : cfg.arm;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const textOf = (e) => String((e && e.message) || e);

// --- lines of user code ----------------------------------------------------------------------------------
// Lines with something on them besides blanks and comments. It knows strings and templates, so a "//" in one is code; it does not
// know regular expressions or a template inside ${ } of another one: no snippet has any.
export function countLines(text) {
  let lines = 0, code = false, quote = "", block = false;
  for (let i = 0; i <= text.length; i++) {
    const c = text[i], two = text.slice(i, i + 2);
    if (c === undefined || c === "\n") { if (code) lines++; code = false; if (quote !== "`") quote = ""; continue; }
    if (block) { if (two === "*/") { block = false; i++; } continue; }
    if (quote === "" && two === "/*") { block = true; i++; continue; }
    if (quote === "" && two === "//") { while (i + 1 < text.length && text[i + 1] !== "\n") i++; continue; }
    if (!/\s/.test(c)) code = true;
    if (quote !== "") { if (c === "\\" && text[i + 1] !== "\n") i++; else if (c === quote) quote = ""; } else if (c === "\"" || c === "'" || c === "`") quote = c;
  }
  return lines;
}
// read(path) -> the text of a file of snippets/. A library with one file for both threads has all of its lines in `main`.
export async function linesOf(arm, read) {
  const folder = folderOf({ arm }), n = { main: 0, worker: 0, total: 0 };
  for (const file of SNIPPETS[folder].files) n[file === "page.mjs" ? "main" : "worker"] = countLines(await read(folder + "/" + file));
  n.total = n.main + n.worker;
  return n;
}

// --- the scenario ----------------------------------------------------------------------------------------
function plan({ smoke, arms, reps, query }) {
  const size = smoke ? "smoke" : "full", slow = query.get("slow");
  for (const x of arms || []) if (!ARMS.includes(x)) throw new Error("arms: no '" + x + "' here (one of " + ARMS.join(", ") + ")");
  if (slow !== null && !/^[1-9]\d{0,8}$/.test(slow)) throw new Error("slow must be the turns of the loop, an integer >= 1");
  const own = arms === null ? ARMS : ARMS.filter((a) => arms.includes(a)), burn = slow === null ? BURN : Number(slow), rounds = reps === null ? REPS[size] : reps;
  const base = { scenario: 2, way: null, calls: CALLS[size], warmup: WARMUP[size], burn }, runs = [];
  for (let rep = 0; rep < rounds; rep++) for (const arm of orderOf(own, rep)) runs.push({ ...base, arm, rep });
  return {
    runs, controls: [{ ...base, arm: "lw-call", rep: 0, control: "wrong-answer" }],
    settings: { reps: rounds, arms: own, calls: base.calls, warmup: base.warmup, everyMs: EVERY_MS, silentMs: SILENT_MS, burn, burnByHand: slow !== null, notTheirJob: NOT_THEIR_JOB }
  };
}

// times: one entry per call, in ms, in the order of the calls; the first `warmup` of them are in no number.
export function summary(times, warmup) {
  const sorted = Float64Array.from(times.slice(warmup)).sort(), n = sorted.length;
  return { median: (sorted[(n - 1) >> 1] + sorted[n >> 1]) / 2, p95: sorted[Math.ceil(n * 0.95) - 1], samples: n };
}

async function frame(cfg, env) {
  const folder = folderOf(cfg), { lib } = SNIPPETS[folder], at = env.base + "snippets/";
  if (lib) {
    const problems = await (await import(env.libs.module)).checkLibs(env.libs.dir, [lib]);
    if (problems.length !== 0) throw new Error("refused: " + problems.join("; "));
  }
  const lines = await linesOf(cfg.control ? folder : cfg.arm, async (path) => {
    const res = await fetch(at + path);
    if (!res.ok) throw new Error("GET " + path + ": " + res.status);
    return res.text();
  });

  const t0 = performance.now(), { sum, worker, burn, ch } = await import(at + folder + "/page.mjs");
  // sabcom's README closes the channel first. It wakes the worker: Chromium ends one that waits in Atomics.wait() only about 2 s after terminate().
  env.onCleanup(() => { if (ch) ch.close(); worker.terminate(); });
  if (burn) burn(cfg.burn);
  let fail, call = 0, setupMs = 0;
  const broken = new Promise((resolve, reject) => { fail = reject; });
  // A user's snippet has no ear for this. lite-worker's handle has no such event: there the call rejects.
  if (worker instanceof Worker) worker.addEventListener("error", (ev) => fail(new Error("the worker failed: " + (ev.message || "its script did not load"))));

  const times = new Float64Array(cfg.calls);
  async function all() {
    let started = -EVERY_MS;
    for (let i = 0; i < cfg.calls; i++) {
      await sleep(Math.max(0, started + EVERY_MS - performance.now()));
      const a = i, b = -3 * i, c = 1000003 * i, d = 1073741823 - i, want = a + b + c + d;
      let got;
      call = i + 1;
      started = performance.now();
      try { got = await sum(a, b, c, d); } catch (e) { throw new Error("call " + call + " of " + cfg.calls + ": " + textOf(e)); }
      times[i] = performance.now() - started;
      if (i === 0) setupMs = performance.now() - t0;
      if (got !== want) throw new Error("call " + call + " of " + cfg.calls + ": wrong reply " + String(got) + ", expected " + want);
    }
  }
  let seen = -1, since = 0;
  const timer = setInterval(() => {
    const now = performance.now();
    if (call !== seen) { seen = call; since = now; } else if (now - since > SILENT_MS) fail(new Error("call " + call + " of " + cfg.calls + ": no reply after " + SILENT_MS + " ms"));
  }, 1000);
  try { await Promise.race([all(), broken]); } finally { clearInterval(timer); }
  return { ...summary(times, cfg.warmup), lines, setupMs };
}

// The wrong answer of that call and nothing else: a run that failed for another reason has not shown that replies are checked.
function judge(cfg, result, rows) {
  const { valid, reasons } = rows[rows.length - 1], text = reasons.map((r) => r.text).join("; ");
  if (valid) return { caught: false, reason: "call " + WRONG_AT + " was answered wrong, and the run was taken as valid" };
  const m = /^call (\d+) of \d+: wrong reply (-?\d+), expected (-?\d+)$/.exec(text);
  return { caught: m !== null && Number(m[1]) === WRONG_AT && Number(m[2]) === Number(m[3]) + 1, reason: text };
}

export const scenes = { 2: { plan, frame, judge, timeoutMs: () => LIMIT_MS, options: ["slow"] } };
