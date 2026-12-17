// The page of scenarios 2 to 5. page.html?s=N calls start(); one run = a fresh iframe (page.html?s=N&frame=1), removed when the run is over.
// The controls run first, then the runs in the order of the plan. The log is JSON lines, by POST to serve.mjs and in the box: provenance, control and run rows, end.
// The query: smoke=1, auto=1, arms=a,b, reps=n, and what a scenario names in `options`.
//
// calls.mjs (2) and stream.mjs (3, 4, 5) export `scenes`, an object by scenario number. An entry:
//   plan(opts)                  -> { runs: [cfg], controls: [cfg], settings }; opts = { smoke, arms, reps, isolated, query }; cfg = { scenario, arm, way, rep, control?, ... }, JSON
//   frame(cfg, env)             -> the result, JSON. In the iframe. A throw = the row is invalid, the text is its reason.
//                                  env = { base, engine, libs: { module, dir }, isolated, progress(text), onCleanup(fn) }
//   judge(cfg, result, rows)    -> { caught, reason } for a control. The last of rows is its own row; result is null when that one is invalid.
//                                  null = not yet: it is asked again when every run is done
//   timeoutMs(cfg)              -> after this long the run is given up
//   options                     the keys of the query that plan() reads itself; without it, none
import { LIBS } from "./libs.mjs";

const MODULES = { 2: "calls.mjs", 3: "stream.mjs", 4: "stream.mjs", 5: "stream.mjs" };
const PAUSE_MS = 50;                      // between runs, as in mailbox-ab
const AFTER_BAD_MS = 4000;                // after an invalid one: Chromium ends a worker that hangs only about 2 s after terminate()
const CLEAN_MS = 5000;                    // for the cleanups of one run
const LATE_MS = 20;                       // after the result: the browser tells of a rejection nobody handled some turns later than it happened

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const textOf = (e) => String((e && e.message) || e);
const address = (path) => new URL(path, import.meta.url).href;
const hex = async (bytes) => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)), (b) => b.toString(16).padStart(2, "0")).join("");
async function shaOf(url) {
  const res = await fetch(url, { cache: "no-store" });
  if (!res.ok) throw new Error("GET " + url + ": " + res.status);
  return hex(await res.arrayBuffer());
}
async function sceneOf(s) {
  const { scenes } = await import("./" + MODULES[s]);
  if (!scenes || !scenes[s]) throw new Error(MODULES[s] + " has no scenario " + s);
  return scenes[s];
}

export async function start({ s, search, name = "Scenario " + s }) {
  const query = new URLSearchParams(search);
  if (query.get("frame") === "1") await startFrame(s);
  else await startPage(s, query, name);
}

// ------------------------------------------------------------------------------------------- the iframe ---
// The page leaves its half in window.compareHost: { cfg, engineSha, progress, cleanup, done }. Only strings go back, so nothing of the page holds on to this realm.
async function startFrame(s) {
  const host = window.parent === window ? null : window.parent.compareHost;
  if (!host) throw new Error("this is the inside of one run: open the page without frame=1");
  const cleanups = [], reasons = [];
  let fail, cleaned = null, result = null;
  const broken = new Promise((resolve, reject) => { fail = (e) => reject(e instanceof Error ? e : new Error(textOf(e))); });
  broken.catch(() => {});
  window.addEventListener("error", (ev) => fail(ev.error || ev.message));
  window.addEventListener("unhandledrejection", (ev) => fail(new Error("unhandled rejection: " + textOf(ev.reason))));

  // Last first. -> the texts of what went wrong. The page calls it too, for a run it gives up.
  async function clean() {
    const told = [], late = sleep(CLEAN_MS).then(() => { throw new Error("not over after " + CLEAN_MS + " ms"); });
    late.catch(() => {});
    while (cleanups.length !== 0) {
      const fn = cleanups.pop();
      try { await Promise.race([fn(), late]); } catch (e) { told.push("cleanup: " + textOf(e)); }
    }
    return told;
  }
  const cleanOnce = () => { if (cleaned === null) cleaned = clean(); return cleaned; };
  host.cleanup = async () => JSON.stringify(await cleanOnce());
  const env = {
    base: address("./"), engine: new URL("/Worker.js", location.href).href, libs: { module: address("./libs.mjs"), dir: new URL("/libs/", location.href).href },
    isolated: window.crossOriginIsolated, progress: (text) => host.progress(String(text)),
    onCleanup(fn) { if (cleaned === null) cleanups.push(fn); else fn(); }            // a run that was given up may still start something
  };
  async function run() {
    const sha = await shaOf(env.engine);
    if (sha !== host.engineSha) throw new Error("another engine was loaded: " + sha.slice(0, 8));
    const r = await (await sceneOf(s)).frame(JSON.parse(host.cfg), env);
    if (r === null || typeof r !== "object") throw new Error("the scenario gave no result");
    await sleep(LATE_MS);
    return r;
  }
  try { result = await Promise.race([run(), broken]); } catch (e) { reasons.push(textOf(e)); }
  reasons.push(...await cleanOnce());
  host.done(JSON.stringify({ result, reasons }));
}

// --------------------------------------------------------------------------------------------- the page ---
// One run. Always resolves with { result, reasons, wallMs }; its cleanups have run and the iframe is gone by then.
function runOne(s, cfg, engineSha, limit, progress) {
  return new Promise((resolve) => {
    const t0 = performance.now(), iframe = document.createElement("iframe");
    let over = false, hidden = document.hidden;
    const onHide = () => { if (document.hidden) hidden = true; };
    function end({ result, reasons }) {
      window.compareHost = null;
      iframe.remove();
      document.removeEventListener("visibilitychange", onHide);
      if (hidden) reasons.push("the tab was hidden");
      resolve({ result: reasons.length === 0 ? result : null, reasons: reasons.map((text) => ({ text })), hidden, wallMs: Math.round(performance.now() - t0) });
    }
    const timer = setTimeout(async () => {
      if (over) return;
      over = true;
      const told = host.cleanup === null ? [] : JSON.parse(await host.cleanup());
      end({ result: null, reasons: ["no result after " + limit + " ms", ...told] });
    }, limit);
    const host = {
      cfg: JSON.stringify(cfg), engineSha, progress, cleanup: null,
      done(text) {
        if (over) return;
        over = true;
        clearTimeout(timer);
        setTimeout(() => end(JSON.parse(text)), 0);                                  // not inside a call from the iframe
      }
    };
    document.addEventListener("visibilitychange", onHide);
    window.compareHost = host;
    iframe.src = "page.html?s=" + s + "&frame=1";
    document.body.append(iframe);
  });
}

function parse(query, own) {
  const o = { smoke: false, auto: false, arms: null, reps: null, full: true };
  for (const [key, v] of query) {
    if (key === "smoke" || key === "auto") { if (v !== "1") throw new Error(key + " can only be 1"); o[key] = true; }
    else if (key === "arms") o.arms = v.split(",");
    else if (key === "reps") { o.reps = Number(v); if (!Number.isInteger(o.reps) || o.reps < 1) throw new Error("reps must be an integer >= 1"); }
    else if (!own.includes(key)) throw new Error("unknown option '" + key + "' (one of " + ["smoke", "auto", "arms", "reps", ...own].join(", ") + ")");
    if (key !== "auto") o.full = false;
  }
  return o;
}

async function browserName(given) {
  const ua = navigator.userAgent;
  if (given !== null) return { ...given, userAgent: ua };
  if (navigator.userAgentData && navigator.userAgentData.getHighEntropyValues) {
    const { fullVersionList } = await navigator.userAgentData.getHighEntropyValues(["fullVersionList"]);
    const own = (fullVersionList || []).filter((b) => !/not.?a.?brand/i.test(b.brand)), b = own.find((x) => x.brand !== "Chromium") || own[0];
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

// The packages as this server gives them out now. A run refuses a changed one by itself (libs.mjs).
async function libsHere() {
  const out = {};
  for (const [name, lib] of Object.entries(LIBS)) {
    const file = name + "/" + lib.entry;
    out[name] = { npm: lib.npm, version: lib.version, licence: lib.licence, file, sha256: await shaOf("/libs/" + file) };
  }
  return out;
}

// What keeps a run from starting here; "" = nothing. Scenario 5 is also for the port without the headers.
function refuse(s) {
  if (!window.isSecureContext) return "not a secure context: open the page at the http://127.0.0.1 address that serve.mjs prints";
  if (s !== 5 && !window.crossOriginIsolated) return "the page is not cross-origin isolated, so there is no shared memory: open the first address that serve.mjs prints";
  if (document.hidden) return "the tab is hidden: bring it to the front";
  return "";
}

async function program(s, scene, o, { runs, controls, settings }, browser, ui) {
  const t0 = performance.now(), date = new Date().toISOString(), isolated = window.crossOriginIsolated;
  const id = date.replace(/[:.]/g, "-") + "-s" + s + (isolated ? "-" : "-plain-") + browser.name.replace(/[^A-Za-z0-9]/g, "");
  let saved = true;
  const emit = async (x) => {
    const text = JSON.stringify(x);
    ui.line(text);
    try {
      const r = await fetch("/result?id=" + id, { method: "POST", body: text });
      if (!r.ok) throw new Error(String(r.status));
    } catch (e) { if (saved) { saved = false; ui.say("NOT SAVED by the server (" + textOf(e) + "): copy the text below"); } }
  };
  const { browser: ignored, notItsJob, ...facts } = await hostState();               // notItsJob is scenario 1's
  let lock = null;
  try { lock = await navigator.wakeLock.request("screen"); } catch { /* not there, or not allowed */ }
  await emit({
    type: "provenance", version: 1, scenario: s, id, date, smoke: o.smoke, full: o.full, isolated, host: { kind: "browser", ...browser }, ...facts,
    libs: await libsHere(), awake: facts.awake + (lock === null ? "" : ", screen wake lock"), settings, plan: { controls, runs }
  });
  const total = controls.length + runs.length;
  ui.say("engine  " + facts.engineSha.slice(0, 8) + "  " + facts.engine);
  ui.say("plan    " + controls.length + " controls, " + runs.length + " runs" + (o.full ? "" : o.smoke ? " (SMOKE: not for publication)" : " (PARTIAL: not for publication)"));

  const rows = [], later = [];
  let done = 0, invalid = 0, missed = 0;
  async function one(cfg) {
    const what = [cfg.control, cfg.arm, cfg.way].filter(Boolean).join(" ");
    while (document.hidden) { ui.progress(done, total, "PAUSED: the tab is hidden, bring it to the front"); await sleep(500); }
    ui.progress(done, total, what);
    const r = await runOne(s, cfg, facts.engineSha, scene.timeoutMs(cfg), (text) => ui.progress(done, total, what + ": " + text));
    done++;
    const row = {
      type: cfg.control ? "control" : "run", scenario: s, ...(cfg.control ? { control: cfg.control } : {}), arm: cfg.arm, way: cfg.way, rep: cfg.rep,
      valid: r.reasons.length === 0, reasons: r.reasons, result: r.result, wallMs: r.wallMs
    };
    rows.push(row);
    await sleep(row.valid || r.hidden ? PAUSE_MS : AFTER_BAD_MS);
    return { row, hidden: r.hidden };
  }
  function verdictOf(cfg, row, hidden, at) {
    if (hidden) return { caught: false, reason: "the tab was hidden" };
    try {
      const v = scene.judge(cfg, row.result, at);
      return v === null ? null : { caught: v.caught === true, reason: String(v.reason) };
    } catch (e) { return { caught: false, reason: "judge: " + textOf(e) }; }
  }
  async function told(row, verdict) {
    if (!verdict.caught) missed++;
    await emit({ ...row, ...verdict });
    ui.say("control " + row.control.padEnd(18) + row.arm + (row.way === null ? "" : " " + row.way) + "  " + (verdict.caught ? "caught" : "NOT CAUGHT, this log is void") + ": " + verdict.reason);
  }
  for (const cfg of controls) {
    const { row, hidden } = await one(cfg), verdict = verdictOf(cfg, row, hidden, rows);
    if (verdict === null) later.push({ cfg, row }); else await told(row, verdict);
  }
  for (const cfg of runs) {
    const { row } = await one(cfg);
    await emit(row);
    if (!row.valid) { invalid++; ui.say("INVALID " + row.arm + (row.way === null ? "" : " " + row.way) + ": " + row.reasons.map((r) => r.text).join("; ")); }
  }
  for (const { cfg, row } of later) {
    const others = rows.filter((r) => r !== row);
    await told(row, verdictOf(cfg, row, false, [...others, row]) || { caught: false, reason: "no verdict, not even after the last run" });
  }
  const last = await hostState(), wallMs = Math.round(performance.now() - t0);
  if (lock !== null) lock.release().catch(() => {});
  ui.progress(done, total, "done");
  ui.say("done    " + invalid + " invalid, " + missed + " controls not caught");
  await emit({ type: "end", date: new Date().toISOString(), load: last.load, busy: last.busy, wallMs, invalid, controlsMissed: missed, harnessSha: last.harnessSha, engineSha: last.engineSha });
}

async function startPage(s, query, name) {
  document.body.append(document.getElementById("ui").content.cloneNode(true));
  const $ = (id) => document.getElementById(id);
  const $run = $("run"), $copy = $("copy"), $state = $("state"), $now = $("now"), $bar = $("bar"), $said = $("said"), $log = $("log"), lines = [];
  const ui = {
    line(text) { lines.push(text); },
    say(text) { $said.textContent += text + "\n"; console.log(text); },
    progress(n, of, text) { $bar.max = of; $bar.value = n; $now.textContent = n + " / " + of + "  " + text; }
  };
  $("scenario").textContent = name;
  $copy.addEventListener("click", () => {
    $log.select();
    navigator.clipboard.writeText($log.value).then(() => { $copy.textContent = "Copied"; }, () => { document.execCommand("copy"); });
  });
  // Never silent: a refusal or a failure is shown, and told to the server.
  const failed = (text) => { ui.say("STOPPED " + text); fetch("/result?id=failed", { method: "POST", body: JSON.stringify({ type: "failed", text }) }).catch(() => {}); };

  let scene, o, plan, browser;
  try {
    if ((await fetch("./" + MODULES[s])).status === 404) throw new Error("scenario " + s + " is not here yet: there is no " + MODULES[s]);
    const why = refuse(s);
    if (why !== "") throw new Error(why);
    scene = await sceneOf(s);
    o = parse(query, scene.options || []);
    browser = await browserName((await hostState()).browser);
    plan = await scene.plan({ smoke: o.smoke, arms: o.arms, reps: o.reps, isolated: window.crossOriginIsolated, query });
    if (plan.runs.length === 0) throw new Error("nothing to run");
  } catch (e) { failed(textOf(e)); return; }
  $state.textContent = browser.name + " " + browser.version + ", crossOriginIsolated: " + window.crossOriginIsolated;
  const go = async () => {
    const why = refuse(s);
    if (why !== "") { failed(why); return; }
    $run.disabled = true;
    try { await program(s, scene, o, plan, browser, ui); } catch (e) { failed(textOf(e)); }
    $log.value = lines.join("\n") + "\n";
    $copy.disabled = false;
  };
  $run.disabled = false;
  $run.addEventListener("click", go);
  if (o.auto) go();
}
