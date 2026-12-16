// The browser's part of the bench. Four contexts load this file:
//   the page        startPage(): controls, rounds, the long-frame meter, the log
//   an iframe       startFrame(): one run, the main-thread end; a fresh one per run
//   a raw worker    this file + "?worker": a plain module Worker with its native onmessage (postMessage arms)
//   a lane worker   laneWorker() in defineWorker(), import()s this file and calls workerSide() (mailbox arms)
// The run itself is side.mjs, the same body as in Node.
import { BROWSER_ROUNDS, CELLS, DIRS, PACE_MS, SMOKE_MS, STALL_MS, T_MS, browserTable, burnsOf, cellById, orderOf } from "./cells.mjs";
import { BLOCK_MS, PAGE_CONTROLS, judgeControl, wrapControl } from "./controls.mjs";
import { CTL_WORDS, SEEN, loadArm, registryOf, runConsumer, runProducer, summarize } from "./side.mjs";

const LONG_MS = 50;                       // a longer gap between two frames is a long frame
const PAUSE_MS = 50;                      // between runs, the same for every arm
const AFTER_BAD_MS = 4000;                // after a timeout or a crash: Chromium ends a worker that hangs only about 2 s after terminate()
const BLOCK_AT_MS = 10;                   // after go: where the long-frame control blocks, inside the shortest run
const PINGS = 40;                         // of the clock check, before go
const RUN_MS = 70, BURN_MS = 1.15e-6, SENT_PER_MS = 2500;   // for the estimate only, from smoke runs

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const textOf = (e) => String((e && e.message) || e);

// ---------------------------------------------------------------- one side, in an iframe or in a worker ---
async function runSide(cfg, ctl, onMain, transport, meter) {
  const loaded = await loadArm(cfg.arm, cfg);
  let arm = loaded.arm;
  if (cfg.control === "block-main-thread" && onMain) meter = blocking(meter);
  if (cfg.control) arm = wrapControl(cfg.control, arm);
  // One turn of the event loop = one message to oneself.
  const turns = new MessageChannel();
  let next = null;
  turns.port1.onmessage = () => { const fn = next; next = null; fn(); };
  const env = {
    dir: cfg.dir, ms: cfg.ms, stallMs: cfg.stallMs, burn: null, slow: cfg.slow, ctl, lite: transport.lite, port: transport.port, libs: loaded.libs,
    now: () => performance.now(), shift: () => performance.timeOrigin - cfg.origin,   // the shared clock is the page's
    turn: (fn) => { next = fn; turns.port2.postMessage(0); },
    frame: onMain ? (fn) => { requestAnimationFrame(fn); } : (fn) => { setTimeout(fn, PACE_MS); },
    meter
  };
  try { return { libSha: loaded.libSha, ...await ((cfg.dir === "mw") === onMain ? runProducer : runConsumer)(env, cellById(cfg.cell), arm) }; } finally { turns.port1.close(); }
}

function blocking(meter) {
  const block = () => { const t = performance.now(); while (performance.now() - t < BLOCK_MS); };
  return { start() { meter.start(); setTimeout(block, BLOCK_AT_MS); }, stop() { return meter.stop(); } };
}

// postMessage as its user calls it: no second argument where there is nothing to transfer.
function rawPort(target) {
  return {
    post: (msg, transfer) => { if (transfer === undefined) target.postMessage(msg); else target.postMessage(msg, transfer); },
    onmessage: (fn) => { target.onmessage = (ev) => fn(ev.data); }
  };
}

// Clock check: both threads spin for well under 1 ms, before the ends are built. words: [ping, pong], then one double.
function answerClock(sab, origin) {
  const w = new Int32Array(sab), t = new Float64Array(sab), limit = performance.now() + 500;
  for (let k = 1; k <= PINGS; k++) {
    while (Atomics.load(w, 0) < k) if (performance.now() > limit) return;
    t[1] = performance.now() + (performance.timeOrigin - origin);
    Atomics.store(w, 1, k);
  }
}
function checkClock(sab, host, origin) {
  const w = new Int32Array(sab), t = new Float64Array(sab), common = () => performance.now() + (performance.timeOrigin - origin);
  const out = { page: 0, worker: null, width: Infinity }, limit = performance.now() + 500;
  const a0 = host.now(), m0 = common(), b0 = host.now();
  out.page = m0 - (a0 + b0) / 2;          // the iframe against the page, same thread
  for (let k = 1; k <= PINGS; k++) {
    const a = common();
    Atomics.store(w, 0, k);
    while (Atomics.load(w, 1) !== k) if (performance.now() > limit) return out;
    const b = common();
    if (b - a < out.width) { out.width = b - a; out.worker = t[1] - (a + b) / 2; }
  }
  return out;
}

// msg: { cfg, ctl, clock, out }. out carries the result, so it never travels on the port that is measured.
export async function workerSide(msg, lite) {
  const { cfg, ctl, clock, out } = msg;
  const fail = (e) => out.postMessage({ error: textOf(e) });
  self.addEventListener("unhandledrejection", (ev) => fail(ev.reason));
  try {
    const transport = { lite, port: lite === null ? rawPort(self) : null };
    out.postMessage({ here: true });
    answerClock(clock, cfg.origin);
    const result = await runSide(cfg, ctl, false, transport, { start() {}, async stop() { return null; } });
    out.postMessage({ result }, [result.stamps.buffer]);
  } catch (e) { fail(e); }
}
if (import.meta.url.endsWith("?worker")) {
  self.onmessage = (ev) => { self.onmessage = null; workerSide(ev.data, null); };
}

// Serialized by defineWorker(): nothing from this module exists in it.
function laneWorker(ctx) {
  ctx.on("bench:run", function (msg) {
    import(msg.side).then(function (m) { return m.workerSide(msg, ctx); })
      .catch(function (e) { msg.out.postMessage({ error: String((e && e.message) || e) }); });
  });
}

// ------------------------------------------------------------------------------------------- the iframe ---
// The page leaves its half in window.mailboxAbHost: { cfg, now, meter, progress, done }. Only strings and numbers go
// back, so nothing of the page holds on to this realm after the iframe is gone.
export async function startFrame() {
  const host = window.parent.mailboxAbHost, cfg = JSON.parse(host.cfg);
  const row = { type: cfg.control ? "control" : "run", cell: cfg.cell, dir: cfg.dir, arm: cfg.arm, round: cfg.round };
  if (cfg.control) row.control = cfg.control;
  let stop = () => {}, engineSha = null;
  let fail;
  const broken = new Promise((resolve, reject) => { fail = (e) => reject(e instanceof Error ? e : new Error(textOf(e))); });
  broken.catch(() => {});
  window.addEventListener("error", (ev) => fail(ev.error || ev.message));
  window.addEventListener("unhandledrejection", (ev) => fail(ev.reason));

  async function run() {
    const ctl = new Int32Array(new SharedArrayBuffer(CTL_WORDS * 4)), clock = new SharedArrayBuffer(16);
    host.progress = () => Atomics.load(ctl, SEEN);
    const lite = (await (await registryOf(cfg)).loadArm(cfg.arm)).transport === "lite", { port1, port2 } = new MessageChannel();
    let onHere, onResult;
    const here = new Promise((r) => { onHere = r; }), theirs = new Promise((r) => { onResult = r; });
    port1.onmessage = (ev) => {
      if (ev.data.here) onHere();
      else if (ev.data.error !== undefined) fail(new Error(ev.data.error));
      else onResult(ev.data.result);
    };
    const msg = { cfg, ctl, clock, out: port2, side: new URL("./browser-side.mjs", import.meta.url).href };
    const transport = { lite: null, port: null };
    if (lite) {
      const bytes = await (await fetch(cfg.engine)).arrayBuffer(), hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
      engineSha = Array.from(hash, (b) => b.toString(16).padStart(2, "0")).join("");
      const { defineWorker, mailbox } = await import(cfg.engine);
      if (mailbox.OK !== 0 || mailbox.FULL !== 1) throw new Error("mailbox.OK / FULL are not 0 / 1");
      const handle = defineWorker(laneWorker, { onError: fail }).spawn();
      stop = () => handle.destroy();
      handle.on("error", (e) => fail(e));
      handle.post("bench:run", msg, [port2]);
      transport.lite = handle;
    } else {
      const worker = new Worker(new URL("./browser-side.mjs?worker", import.meta.url), { type: "module" });
      stop = () => worker.terminate();
      worker.onerror = (ev) => fail(new Error(ev.message || "the worker's script did not load"));
      worker.onmessageerror = () => fail(new Error("a message could not be read"));
      worker.postMessage(msg, [port2]);
      transport.port = rawPort(worker);
    }
    await within(here, "the worker never started", "");
    const clocks = checkClock(clock, host, cfg.origin);
    const mine = await runSide(cfg, ctl, true, transport, host.meter);
    const other = await within(theirs, "the worker never gave its result", (mine.reasons || []).map((r) => "; " + r.text).join(""));
    const [p, c] = cfg.dir === "mw" ? [mine, other] : [other, mine];
    return { ...summarize(cellById(cfg.cell), p, c), frames: mine.meter, clock: clocks, ...(mine.libSha === null ? {} : { libSha: mine.libSha }) };   // each thread has checked its own
  }
  function within(promise, what, more) {
    let timer = 0;
    const late = new Promise((resolve, reject) => {
      timer = setTimeout(() => reject(new Error("no progress for " + cfg.stallMs + " ms: " + what + more)), cfg.stallMs);
    });
    return Promise.race([promise, late]).finally(() => clearTimeout(timer));
  }

  try { Object.assign(row, await Promise.race([run(), broken])); } catch (e) {
    const text = textOf(e), kind = text.startsWith("no progress") ? "timeout" : "crash";
    Object.assign(row, { valid: false, reasons: [{ kind, text: kind === "crash" ? "crash: " + text : text }] });
  }
  row.engineSha = engineSha;
  try { stop(); } catch (e) { row.valid = false; row.reasons.push({ kind: "crash", text: "crash at the end: " + textOf(e) }); }
  host.done(JSON.stringify(row));
}

// --------------------------------------------------------------------------------------------- the page ---
// Gaps between requestAnimationFrame callbacks of the page, from go to the first callback after the finish.
function makeMeter() {
  let id = 0, prev = 0, count = 0, longest = 0, timer = 0, closing = null;
  function frame() {
    const t = performance.now(), gap = t - prev;
    prev = t;
    if (gap > LONG_MS) count++;
    if (gap > longest) longest = gap;
    if (closing === null) { id = requestAnimationFrame(frame); return; }
    const end = closing;
    cancel();
    end({ count, longest });
  }
  function cancel() { cancelAnimationFrame(id); clearTimeout(timer); closing = null; }
  return {
    start() { cancel(); count = 0; longest = 0; prev = performance.now(); id = requestAnimationFrame(frame); },
    stop() { return new Promise((resolve) => { closing = resolve; timer = setTimeout(frame, 1000); }); },   // a hidden tab has no frames
    cancel
  };
}

const meter = makeMeter();
let wasHidden = false, hides = 0;         // during this run; how often since the program started

// One run in an iframe of its own. Always resolves with a row; the iframe and its worker are gone by then.
function runOne(cfg) {
  return new Promise((resolve) => {
    const t0 = performance.now(), iframe = document.createElement("iframe"), limit = 2 * cfg.stallMs + 20000;
    let seen = -1, moved = t0, over = false;
    const end = (text) => {
      if (over) return;
      over = true;
      clearInterval(watch);
      setTimeout(() => {                  // not inside a call from the iframe
        meter.cancel();
        window.mailboxAbHost = null;
        iframe.remove();
        const row = JSON.parse(text);
        if (wasHidden || document.hidden) { row.valid = false; row.reasons.push({ kind: "hidden", text: "the tab was hidden" }); }
        if (row.engineSha && row.engineSha !== cfg.engineSha) {
          row.valid = false;
          row.reasons.push({ kind: "engine", text: "another engine was loaded: " + row.engineSha.slice(0, 8) });
        }
        row.wallMs = Math.round(performance.now() - t0);
        resolve(row);
      }, 0);
    };
    // For an iframe that never speaks; a run that only stalls ends by its own timeouts long before.
    const watch = setInterval(() => {
      const n = host.progress === null ? -1 : host.progress(), t = performance.now();
      if (n !== seen) { seen = n; moved = t; }
      if (t - moved > limit) {
        end(JSON.stringify({
          type: cfg.control ? "control" : "run", cell: cfg.cell, dir: cfg.dir, arm: cfg.arm, round: cfg.round, control: cfg.control,
          valid: false, reasons: [{ kind: "crash", text: "the iframe was silent for " + limit + " ms and was removed" }], engineSha: null
        }));
      }
    }, 1000);
    const host = { cfg: JSON.stringify(cfg), now: () => performance.now(), meter, progress: null, done: end };
    wasHidden = document.hidden;
    window.mailboxAbHost = host;
    iframe.src = "page.html?frame";
    document.body.append(iframe);         // in view: an iframe that is not gets no animation frames
  });
}

// The query: what run.mjs takes, plus auto=1, stall=<ms> and slow=F1:40,SC:950 (calibration: other burns than the table's). An unknown key or value is an error.
// all: the ids of the cells this page has; registry: the arms.
function parseQuery(search, all, registry) {
  const o = { cells: null, arms: null, dirs: null, rounds: null, ms: null, stall: null, slow: null, smoke: false, auto: false };
  for (const [key, v] of new URLSearchParams(search)) {
    if (!Object.prototype.hasOwnProperty.call(o, key)) throw new Error("unknown option '" + key + "' (one of " + Object.keys(o).join(", ") + ")");
    if (key === "smoke" || key === "auto") { if (v !== "1") throw new Error(key + " can only be 1"); o[key] = true; } else o[key] = v;
  }
  const list = (key, all) => {
    const want = o[key] === null ? all : o[key].split(",");
    for (const x of want) if (!all.includes(x)) throw new Error(key + ": no '" + x + "' here (one of " + all.join(", ") + ")");
    return all.filter((x) => want.includes(x));
  };
  const whole = (key, def, min) => {
    const n = o[key] === null ? def : Number(o[key]);
    if (!Number.isInteger(n) || n < min) throw new Error(key + " must be an integer >= " + min);
    return n;
  };
  const cells = CELLS.filter((c) => c.browser && (all === null || all.includes(c.id))).map((c) => c.id), arms = Object.keys(registry.ARMS).filter((a) => a !== "mb-shared-pad");
  const out = {
    cells: list("cells", cells), arms: list("arms", arms), dirs: list("dirs", DIRS), rounds: whole("rounds", o.smoke ? 1 : BROWSER_ROUNDS, 1),
    ms: whole("ms", o.smoke ? SMOKE_MS : T_MS, 20), stall: whole("stall", STALL_MS, 100), slow: {}, smoke: o.smoke, auto: o.auto, full: false
  };
  for (const pair of o.slow === null ? [] : o.slow.split(",")) {
    const m = /^([^:]+):(\d{1,7})$/.exec(pair);
    if (m === null || !out.cells.includes(m[1])) throw new Error("slow: '" + pair + "' is not <cell of this run>:<iterations>");
    out.slow[m[1]] = Number(m[2]);
  }
  out.full = !o.smoke && o.slow === null && out.rounds === BROWSER_ROUNDS && out.ms === T_MS && out.stall === STALL_MS &&
    out.cells.length === cells.length && out.arms.length === arms.length && out.dirs.length === DIRS.length;
  return out;
}

async function browserName(given) {
  const ua = navigator.userAgent;
  if (given !== null) return { ...given, userAgent: ua };
  if (navigator.userAgentData && navigator.userAgentData.getHighEntropyValues) {
    const { fullVersionList } = await navigator.userAgentData.getHighEntropyValues(["fullVersionList"]);
    const own = (fullVersionList || []).filter((b) => !/not.?a.?brand/i.test(b.brand));
    const b = own.find((x) => x.brand !== "Chromium") || own[0];
    if (b) return { name: b.brand, version: b.version, headless: false, userAgent: ua };
  }
  for (const [name, re] of [["Firefox", /Firefox\/([\d.]+)/], ["Edge", /Edg\/([\d.]+)/], ["Chrome", /Chrome\/([\d.]+)/], ["Safari", /Version\/([\d.]+).*Safari\//]]) {
    const m = re.exec(ua);
    if (m) return { name, version: m[1], headless: false, userAgent: ua };
  }
  return { name: "unknown", version: ua, headless: false, userAgent: ua };
}

async function hostState() {
  const r = await fetch("/host");
  if (!r.ok) throw new Error("GET /host: " + r.status);
  return r.json();
}

// What keeps a run from starting here; "" = nothing.
function refuse() {
  if (!window.isSecureContext) return "not a secure context: open the page at the http://127.0.0.1 address that serve.mjs prints";
  if (!window.crossOriginIsolated) return "the page is not cross-origin isolated, so there is no shared memory: open it through serve.mjs, which sends COOP and COEP";
  if (document.hidden) return "the tab is hidden: bring it to the front";
  return "";
}

// The whole program: controls, rounds, end. emit(line object) keeps one line of the log.
async function program(o, browser, ui, { registry, libs }) {
  const first = await hostState(), date = new Date().toISOString(), t0 = performance.now();
  const id = date.replace(/[:.]/g, "-") + "-" + browser.name.replace(/[^A-Za-z0-9]/g, "");
  let saved = true;
  const emit = async (x) => {
    const text = JSON.stringify(x);
    ui.line(text);
    try {
      const r = await fetch("/result?id=" + id, { method: "POST", body: text });
      if (!r.ok) throw new Error(String(r.status));
    } catch (e) { if (saved) { saved = false; ui.say("NOT SAVED by the server (" + textOf(e) + "): copy the text below"); } }
  };
  const arms = {}, plan = [], { loadArm: armOf } = await registryOf({ registry });
  for (const name of o.arms) arms[name] = await armOf(name);
  for (const id of o.cells) {
    const names = o.arms.filter((a) => arms[a].supports(cellById(id)));
    for (const dir of o.dirs) plan.push({ cell: id, dir, arms: names });
  }
  const controls = PAGE_CONTROLS, burn = burnsOf(browserTable(browser.name), o.cells);
  if (Object.keys(o.slow).length !== 0) { burn.table += ", with other values by hand"; Object.assign(burn.slow, o.slow); }
  const perRound = plan.reduce((n, p) => n + p.arms.length, 0), total = perRound * o.rounds + o.dirs.length * (controls.length + 1);
  if (perRound === 0) throw new Error("no arm supports these cells");
  let estimate = total * (o.ms + RUN_MS + PAUSE_MS);
  for (const p of plan) {
    const cell = cellById(p.cell);
    for (const a of p.arms) if (!arms[a].bounded && cell.load === "flat") estimate += o.rounds * (o.ms * 0.3 + Math.min(o.ms * SENT_PER_MS, cell.recordCap || Infinity) * cell.burn * BURN_MS);
  }

  let lock = null;
  try { lock = await navigator.wakeLock.request("screen"); } catch { /* not there, or not allowed */ }
  const { browser: ignored, busy, ...facts } = first;
  await emit({
    type: "provenance", version: 1, id, date, smoke: o.smoke, full: o.full, host: { kind: "browser", ...browser }, ...facts,
    awake: first.awake + (lock === null ? "" : ", screen wake lock"), frameMs: LONG_MS, stallMs: o.stall,
    settings: { rounds: o.rounds, ms: o.ms, dirs: o.dirs, cells: CELLS.filter((c) => o.cells.includes(c.id)), arms: o.arms, burn },
    plan, order: Array.from({ length: o.rounds }, (_, r) => orderOf(o.arms, r))
  });
  ui.say("engine  " + first.engineSha.slice(0, 8) + "  " + first.engine);
  ui.say("plan    " + total + " runs, about " + (estimate < 60000 ? "1 minute or less" : Math.ceil(estimate / 60000) + " minutes") +
    (o.full ? "" : o.smoke ? " (SMOKE: not for publication)" : " (PARTIAL: not for publication)"));

  const base = { ms: o.ms, stallMs: o.stall, engine: new URL("/Worker.js", location.href).href, engineSha: first.engineSha, origin: performance.timeOrigin };
  if (registry !== null) Object.assign(base, { registry, libs });
  hides = 0;
  let done = 0, invalid = 0, missed = 0, hidden = 0;
  async function one(cfg) {
    while (document.hidden) { ui.progress(done, total, "PAUSED: the tab is hidden, bring it to the front"); await sleep(500); }
    ui.progress(done, total, cfg.cell + " " + cfg.dir + " " + (cfg.control || cfg.arm));
    const lib = arms[cfg.arm] && arms[cfg.arm].lib;                // what the server says it gives out, against what the two threads load
    const row = await runOne({ ...base, ...cfg, ...(lib ? { libSha: first.libs[lib].sha256 } : {}) });
    done++;
    if (row.reasons.some((r) => r.kind === "hidden")) hidden++;
    await sleep(row.reasons.some((r) => r.kind === "timeout" || r.kind === "crash") ? AFTER_BAD_MS : PAUSE_MS);
    return row;
  }
  for (const dir of o.dirs) {
    const cfg = { cell: "F1", dir, arm: "mb-shared", round: null, slow: 0 }, ref = await one(cfg);
    await emit({ ...ref, type: "control-reference" });
    for (const control of controls) {
      // The block is longer than a short T: with the consumer on this thread its lane would be "stuck", and rightly (C19). So it gets a full one.
      const ms = control === "block-main-thread" ? Math.max(o.ms, T_MS) : o.ms;
      const row = await one({ ...cfg, control, ms }), verdict = judgeControl(control, row, ref);
      if (!verdict.caught) missed++;
      await emit({ ...row, ...verdict });
      ui.say("control " + control.padEnd(18) + dir + "  " + (verdict.caught ? "caught" : "NOT CAUGHT, this run is void") + ": " + verdict.reason);
    }
  }
  for (let round = 0; round < o.rounds; round++) {
    const now = await hostState();
    await emit({ type: "round", round, load: now.load, busy: now.busy });
    ui.say("round   " + (round + 1) + "/" + o.rounds + "  load1 " + now.load[0].toFixed(2) + (now.busy.length ? "  PRELIMINARY, busy: " + now.busy.join(", ") : ""));
    for (const p of plan) {
      for (const arm of orderOf(p.arms, round)) {
        const row = await one({ cell: p.cell, dir: p.dir, arm, round, slow: burn.slow[p.cell] });
        await emit(row);
        if (!row.valid) {
          invalid++;
          ui.say("INVALID " + p.cell + " " + p.dir + " " + arm + ": " + row.reasons.map((r) => r.text).join("; "));
        }
      }
    }
  }
  const last = await hostState(), wallMs = Math.round(performance.now() - t0);
  if (lock !== null) lock.release().catch(() => {});
  ui.progress(done, total, "done");
  ui.say("done    " + (wallMs / 60000).toFixed(1) + " minutes, " + invalid + " invalid, " + missed + " controls not caught, " + hidden + " runs with a hidden tab");
  await emit({ type: "end", date: new Date().toISOString(), load: last.load, busy: last.busy, wallMs, invalid, controlsMissed: missed, hidden, hides, harnessSha: last.harnessSha, engineSha: last.engineSha });
}

// Another page gives its own: registry (an address, see registryOf()), libs (see loadArm()), cells (a list of ids), search (the query without
// what is that page's own). Its server's /host then has `libs: { <arm.lib>: { sha256 } }`.
export async function startPage({ registry = null, libs = null, cells = null, search = location.search } = {}) {
  document.body.append(document.getElementById("ui").content.cloneNode(true));
  const $ = (id) => document.getElementById(id);
  const $run = $("run"), $copy = $("copy"), $state = $("state"), $now = $("now"), $bar = $("bar"), $said = $("said"), $log = $("log");
  const lines = [];
  const ui = {
    line(text) { lines.push(text); },
    say(text) { $said.textContent += text + "\n"; console.log(text); },
    progress(n, of, text) { $bar.max = of; $bar.value = n; $now.textContent = n + " / " + of + "  " + text; }
  };
  document.addEventListener("visibilitychange", () => { if (document.hidden) { wasHidden = true; hides++; } });
  $copy.addEventListener("click", () => {
    $log.select();
    navigator.clipboard.writeText($log.value).then(() => { $copy.textContent = "Copied"; }, () => { document.execCommand("copy"); });
  });
  // Never silent: a refusal or a failure is shown, and told to the server.
  const failed = (text) => { ui.say("STOPPED " + text); fetch("/result?id=failed", { method: "POST", body: JSON.stringify({ type: "failed", text }) }).catch(() => {}); };

  let o, browser;
  try {
    o = parseQuery(search, cells, await registryOf({ registry }));
    browser = await browserName((await hostState()).browser);
  } catch (e) { failed(textOf(e)); return; }
  $state.textContent = browser.name + " " + browser.version + ", crossOriginIsolated: " + window.crossOriginIsolated;
  const go = async () => {
    const why = refuse();
    if (why !== "") { failed(why); return; }
    $run.disabled = true;
    try { await program(o, browser, ui, { registry, libs }); } catch (e) { failed(textOf(e)); }
    $log.value = lines.join("\n") + "\n";      // once, at the end: text of this size is work for the main thread
    $copy.disabled = false;
  };
  $run.disabled = false;
  $run.addEventListener("click", go);
  if (o.auto) go();
}
